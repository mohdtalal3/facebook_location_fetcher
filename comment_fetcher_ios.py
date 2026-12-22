"""Comment fetcher (iOS): reads the comments of the queued posts the way the
Facebook iOS app does, with a mobile access token instead of the logged-out web.

Same queue and saving as comment_fetcher.py (scraped_posts.status, the same
brand rotation, the same save_post_result), so both can run at the same time
and share the posts. Differences:

  * accounts: only mobile_accounts with purpose = 'comments' (the likes
    fetcher takes the ones with purpose = 'likes'). One worker per account,
    each through its own proxy, exactly like likes_fetcher_mobile.py.
  * graph.facebook.com/graphql, query FBIREFeedbackTopLevelCommentAtConnectionQuery
    with the app's "show all comments" setting: up to 500 top-level comments in
    one request (about 2.4 KB each), and every author has a numeric id.
  * replies are off for now (--replies adds the first level of replies: one
    more request for every comment that has replies; replies to replies are
    never read).

    python3 comment_fetcher_ios.py                  # continuous
    python3 comment_fetcher_ios.py --once           # stop when no post is left
    python3 comment_fetcher_ios.py --limit 20       # only 20 posts, then exit
    python3 comment_fetcher_ios.py --accounts 1     # use only the first account
    python3 comment_fetcher_ios.py --retry-failed   # try failed posts again first
    python3 comment_fetcher_ios.py --saved-only     # only posts with a saved feedback id (no web lookup)
    python3 comment_fetcher_ios.py --replies        # also read the replies

Choosing the accounts:
    python3 mobile_login.py --set-purpose comments --usernames name1,name2
    python3 mobile_login.py --import-accounts file.txt --purpose comments

A post is saved when all its comments were read (nothing is saved for a post
that is stopped halfway). A post with no comments is done. A post whose
feedback cannot be read counts as a failed try (3 tries, then failed).
Run only ONE copy: the accounts are tied to their proxies.
"""
import argparse
import base64
import json
import os
import random
import sys
import threading
import time
from types import SimpleNamespace

import psycopg2
import requests

import author_db
import likes_fetcher
import likes_scraper
import proxy_guard
import run_log
import usage
from author_pipeline import _aggregate
from fb_location_filler_cookie import LoggedOut, RateLimited
from likes_fetcher_mobile import (HTTP_TRIES, PAGE_BREAK, PAGE_BREAK_EVERY, PAGE_DELAY,
                                  POST_DELAY, RATE_LIMIT_PAUSE, REST_TIME, RUN_BEFORE_REST,
                                  TOKEN_EXPIRED, RATE_LIMITED, URL, USER_AGENT, NoFeedback,
                                  ProxyDead, _proxy_url, token_tag)

FRIENDLY = "FBIREFeedbackTopLevelCommentAtConnectionQuery"
CLIENT_DOC_ID = "17704151183265632993686107630"      # the iOS app's id of that query
PAGE_SIZE = 500                      # top-level comments per request (the server may return fewer)
REPLY_PAGE_SIZE = 100                # replies of one comment per request
EMPTY_TRIES = 3                      # an empty / non-JSON answer is tried this many times, then the account stops
EMPTY_WAIT = 5                       # seconds before the 2nd try, twice that before the 3rd
MAX_PAGES = 40                       # safety: pages of one post (20,000 comments)
GENDER = {"MALE": "male", "FEMALE": "female"}        # NEUTER / UNKNOWN are not saved
OWNER = f"{author_db.VM_NAME}:ios"   # claimed_by of our posts: comment_fetcher.py never puts them back
LOCK_KEY = 726005                    # advisory lock: one iOS comment fetcher at a time
VARIABLES = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                        "comment_ios_variables.json")))


class AccountBlocked(LoggedOut):
    """Facebook answers this account with nothing usable: checkpoint or block."""
    hint = "Open the account in a browser (through its own proxy) and clear the checkpoint, then restart."


def _nodes(text):
    """The reply is one JSON object, or several (one per line) when Facebook
    sends the rest later. Returns the objects that parse."""
    out = []
    for line in text.split("\n"):
        line = line.strip()
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except ValueError:
                pass
    return out


def _decode_id(value):
    try:
        return base64.b64decode(value + "==").decode()
    except Exception:
        return ""


def parse(text):
    """(comments, page_info, errors, has_feedback) of one reply.

    comments: {comment id: merged node}. Facebook sends a comment in pieces
    (the reply token and the author come separately), which are joined by id."""
    comments, pages, errors = {}, [], []
    state = {"feedback": False}

    def walk(o):
        if isinstance(o, dict):
            if "page_info" in o and isinstance(o["page_info"], dict) and "end_cursor" in o["page_info"]:
                pages.append(o["page_info"])
            if o.get("__typename") == "Feedback" or "fetch__Feedback" in o:
                state["feedback"] = True
            cid = o.get("id")
            if isinstance(cid, str) and _decode_id(cid).startswith("comment:"):
                have = comments.setdefault(cid, {})
                for k, v in o.items():
                    if isinstance(v, dict) and isinstance(have.get(k), dict):
                        have[k].update(v)
                    elif v is not None or k not in have:
                        have[k] = v
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    for obj in _nodes(text):
        if obj.get("error"):
            errors.append(obj["error"])
        errors.extend(obj.get("errors") or [])
        walk(obj.get("data") or {})
    return comments, (pages[-1] if pages else {}), errors, state["feedback"]


def compact(node):
    """What is kept of a comment, or None if it has no author id."""
    author = node.get("author") or {}
    if not author.get("id"):
        return None
    feedback = node.get("feedback") or {}
    return {"id": node["id"], "depth": node.get("depth"),
            "author_id": str(author["id"]), "author": author.get("name"),
            "gender": GENDER.get(author.get("gender")), "author_url": author.get("url"),
            "created_time": node.get("created_time"),
            "feedback_id": feedback.get("id"),
            "reply_count": (feedback.get("repliesCount") or {}).get("count") or 0,
            "token": (node.get("expansion_info") or {}).get("expansion_token")}


class IosComments:
    """One token (and its own proxy). top_level() / replies() return one page."""

    def __init__(self, token, proxy=None):
        self.token = token
        self.session = requests.Session()
        self.session.trust_env = False  # only the proxy we set below
        self.session._own_proxy = True  # this account's own static proxy: not counted, not the shared one
        if proxy:
            self.session.proxies = {"http": proxy, "https": proxy}

    def _post(self, variables):
        data = {"method": "post", "pretty": "false", "format": "json",
                "server_timestamps": "true", "locale": "en_GB",
                "fb_api_req_friendly_name": FRIENDLY, "client_doc_id": CLIENT_DOC_ID,
                "fb_api_client_context": '{"is_background":"0"}',
                "variables": json.dumps(variables)}
        headers = {"User-Agent": USER_AGENT, "x-fb-friendly-name": FRIENDLY,
                   "x-graphql-client-library": "pando", "x-fb-http-engine": "Tigon/Liger",
                   "Content-Type": "application/x-www-form-urlencoded",
                   "Authorization": f"OAuth {self.token}"}
        last = None
        for n in range(HTTP_TRIES):
            try:
                r = self.session.post(URL, data=data, headers=headers, timeout=60)
                if r.status_code == 407:
                    raise ProxyDead("this account's proxy answered 407 (finished or wrong login)")
                if r.status_code < 500:
                    return r
                last = f"HTTP {r.status_code}"
            except requests.RequestException as e:
                if proxy_guard.is_407(e):
                    raise ProxyDead("this account's proxy answered 407 (finished or wrong login)")
                last = type(e).__name__
            time.sleep(2 * (n + 1))
        raise RuntimeError(f"graph.facebook.com not reachable ({last})")

    def _read(self, variables):
        """(comments, page_info) of one request, or the right exception."""
        for n in range(EMPTY_TRIES):
            r = self._post(variables)
            if r.content and _nodes(r.text):
                break
            if n < EMPTY_TRIES - 1:  # retry a few times, then give up on the account
                time.sleep(EMPTY_WAIT * (n + 1))
        else:
            # An empty or non-JSON answer to a request that normally works is not
            # a rate limit (Facebook sends a proper error code for that): the
            # account is checkpointed or blocked, so this account stops.
            raise AccountBlocked(f"HTTP {r.status_code}, {'empty' if not r.content else 'not JSON'} "
                                 f"answer {EMPTY_TRIES} times in a row")
        comments, info, errors, has_feedback = parse(r.text)
        for err in errors:
            code = err.get("code") if isinstance(err, dict) else None
            msg = str((err.get("message") if isinstance(err, dict) else err) or err)[:120]
            if code in TOKEN_EXPIRED:
                raise LoggedOut(f"token refused ({code}): {msg}")
            if code in RATE_LIMITED or "rate limit" in msg.lower() or "too many" in msg.lower():
                raise RateLimited(msg)
        if not has_feedback and not comments:
            if errors:
                msg = errors[0].get("message") if isinstance(errors[0], dict) else errors[0]
                raise RuntimeError(f"Facebook error: {str(msg)[:120]}")
            raise NoFeedback("no feedback for this post")
        return comments, info

    def top_level(self, target, cursor):
        """([comment, ...] of depth 0, next cursor or None)."""
        variables = dict(VARIABLES["top_level"], targetID=target, commentsPagination_first=PAGE_SIZE)
        if cursor:
            variables["commentsPagination_after_cursor"] = cursor
        comments, info = self._read(variables)
        page = [c for c in map(compact, comments.values()) if c and c["depth"] == 0]
        return page, (info.get("end_cursor") if info.get("has_next_page") else None)

    def replies(self, comment, cursor):
        """([reply, ...] of depth 1, next cursor or None) of one comment."""
        variables = dict(VARIABLES["replies"], targetID=comment["feedback_id"],
                         replies_expansion_token=comment["token"],
                         repliesPagination_first=REPLY_PAGE_SIZE)
        if cursor:
            variables["repliesPagination_after_cursor"] = cursor
        comments, info = self._read(variables)
        page = [c for c in map(compact, comments.values()) if c and c["depth"] == 1]
        return page, (info.get("end_cursor") if info.get("has_next_page") else None)


class CommentWorker(likes_fetcher.Worker):
    """likes_fetcher.Worker (brand batches, pauses, rests, daily cap, failures)
    on the comment queue, reading with the iOS app's comment query."""

    page_delay = PAGE_DELAY
    post_delay = POST_DELAY
    rate_limit_pause = RATE_LIMIT_PAUSE
    run_before_rest = RUN_BEFORE_REST
    rest_time = REST_TIME
    unit = "comments"

    def __init__(self, token, run, once, proxy=None, replies=False, saved_only=False):
        super().__init__(SimpleNamespace(tag=token_tag(token)), run, once)
        self.token, self.proxy, self.replies = token, proxy, replies
        self.saved_only = saved_only  # only posts with a saved feedback id: no web lookup

    # the comment queue (scraped_posts.status), as comment_fetcher.py uses it
    def pending_brands(self):
        return author_db.pending_brands(self.saved_only)

    def claim_posts(self, brand, count):
        rows = author_db.claim_brand_posts(brand, count, owner=OWNER, at_least_sources=False,
                                       saved_only=self.saved_only)
        return [(post_id, source_id) for post_id, _type, source_id in rows]

    def release_post(self, post_id):
        author_db.release_post(post_id)

    def fail_post(self, post_id):
        author_db.fail_post(post_id)

    def ask(self, call, *args):
        """One request; a rate limit waits here and tries the same request again."""
        while not self.run.stop.is_set():
            try:
                self.usage.add()
                return call(*args)
            except RateLimited:
                self.rate_limit_wait()
        return None

    def read_replies(self, client, comments):
        """Adds comment["replies"] (first level only) to the comments that have
        some. Returns False if stopped before the end."""
        for c in comments:
            if not c["reply_count"] or not c["token"] or not c["feedback_id"]:
                continue
            found, cursor = {}, None
            for _ in range(MAX_PAGES):
                self.pause()
                try:
                    got = self.ask(client.replies, c, cursor)
                except NoFeedback:
                    break
                if got is None:
                    return False
                page, cursor = got
                found.update((r["id"], r) for r in page)
                if not cursor or not page:
                    break
            c["replies"] = list(found.values())
        return True

    def read_post(self, client, post_id, source_id):
        """All comments of one post, saved when complete. Returns the number
        of comments, or None if stopped before the end (nothing saved)."""
        target = author_db.post_feedback_id(post_id)  # saved by post_fetcher: no lookup
        saved = bool(target)
        if not target and self.saved_only:
            raise NoFeedback("no usable saved feedback id (--saved-only)")
        if not target:
            target = likes_scraper.feedback_id(post_id, source_id)  # the web lookup
        found, cursor, pages = {}, None, 0
        while pages < MAX_PAGES:
            try:
                got = self.ask(client.top_level, target, cursor)
            except NoFeedback:
                if not saved or cursor or self.saved_only:  # the saved id gave nothing: ask the web lookup once
                    raise
                target, saved = likes_scraper.feedback_id(post_id, source_id), False
                continue
            if got is None:
                return None
            page, cursor = got
            pages += 1
            found.update((c["id"], c) for c in page)
            if not cursor or not page:
                break
            if pages % PAGE_BREAK_EVERY == 0:
                self.run.stop.wait(random.uniform(*PAGE_BREAK))
            self.pause()
        comments = list(found.values())
        if self.replies and not self.read_replies(client, comments):
            return None
        author_db.save_post_result(post_id, _aggregate(comments), source_id)
        total = len(comments) + sum(len(c.get("replies", ())) for c in comments)
        with self.run.lock:
            self.run.people += total
        return total

    def work(self):
        run_log.set_source("comment_ios", self.tag)  # logs/comment_ios_<tag>.log
        try:
            self.loop(IosComments(self.token, self.proxy))
        finally:  # posts taken but never started go back to the others
            self.drop_queue()


def load_accounts():
    """[{"token", "proxy"}, ...] of the mobile_accounts flagged 'comments'."""
    seen = {}
    for a in author_db.active_mobile_accounts("comments"):
        seen.setdefault(a["token"], _proxy_url(a["proxy"]))
    return [{"token": t, "proxy": p} for t, p in seen.items()]


def only_one_copy():
    """Hold a database lock for as long as this process lives."""
    conn = psycopg2.connect(author_db.DB_CONNECTION, connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        if not cur.fetchone()[0]:
            sys.exit("Another iOS comment fetcher is already running.")
    return conn


def main():
    ap = argparse.ArgumentParser(description="Save the comments of the queued posts (iOS app API)")
    ap.add_argument("--once", action="store_true", help="stop when no post is left")
    ap.add_argument("--limit", type=int, help="only this many posts")
    ap.add_argument("--accounts", type=int, help="use only the first N accounts")
    ap.add_argument("--retry-failed", action="store_true", help="retry failed posts")
    ap.add_argument("--saved-only", action="store_true",
                    help="only posts that already have a saved feedback id (no web lookup, no shared proxy)")
    ap.add_argument("--replies", action="store_true",
                    help="also read the replies of every comment (first level only)")
    args = ap.parse_args()

    run_log.set_source("comment_ios", "fetcher")
    usage.install("comment_fetcher_ios")  # the web feedback-id lookup only, see IosComments
    proxy_guard.install()
    accounts = load_accounts()[:args.accounts]
    if not accounts:
        raise SystemExit("No account for comments: flag some with\n"
                          "  python3 mobile_login.py --set-purpose comments --usernames name1,name2\n"
                          "(they need a token: mobile_login.py --db logs them in)")
    lock = only_one_copy()  # noqa: F841 - must stay referenced
    returned = author_db.requeue_own_processing(include_unowned=False, owner=OWNER)
    if returned:
        likes_fetcher.say("-", f"{returned} unfinished posts from last time are pending again")
    if args.retry_failed:
        likes_fetcher.say("-", f"{author_db.requeue_posts(author_db.FAILED)} failed posts will be retried")
    likes_fetcher.say("-", f"started with {len(accounts)} account(s): "
                           f"{', '.join(token_tag(a['token']) for a in accounts)}"
                           f"{', with replies' if args.replies else ''}"
                           f"{', saved feedback ids only' if args.saved_only else ''}. Ctrl+C to stop.")

    run = likes_fetcher.Run(args.limit)
    threads = [threading.Thread(target=CommentWorker(a["token"], run, args.once, a["proxy"],
                                                      args.replies, args.saved_only).work, daemon=True)
               for a in accounts]
    try:
        for t in threads:
            t.start()
        while any(t.is_alive() for t in threads):
            for t in threads:
                t.join(timeout=1)
    except KeyboardInterrupt:
        print("\nstopping...", flush=True)
        run.stop.set()
        for t in threads:
            t.join(timeout=40)
    try:  # anything still ours and unfinished goes back for the others
        author_db.requeue_own_processing(include_unowned=False, owner=OWNER)
    except Exception as e:
        likes_fetcher.say("-", f"could not give the unfinished posts back ({e})")
    likes_fetcher.say("-", f"finished: {run.posts} posts, {run.people:,} comments saved")
    usage.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
