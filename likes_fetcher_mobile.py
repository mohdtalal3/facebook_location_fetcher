"""Likes fetcher (mobile): reads who reacted to the scraped posts the way the
Facebook iOS app does, with a mobile access token instead of cookies.

Same job, queue and saving as likes_fetcher.py (same scraped_posts.like_status,
same brand rotation: an account takes 5 posts of one brand, then the next brand
in line). Differences:

  * one worker per TOKEN (FB_IOS_TOKENS in .env, comma separated), not per cookie account
  * graph.facebook.com/graphql, query FBAllReactorsOfContentQuery, 50 people per
    request (the web list gives 10), and the gender comes with every person
  * works for PAGE posts too, which the web list shows empty
  * each account's own proxy (saved in mobile_accounts by mobile_login.py) is
    reused automatically, so its likes requests go out the same way its login
    did; tokens loaded from .env instead have no proxy (direct from this machine)

    python3 likes_fetcher_mobile.py                  # continuous
    python3 likes_fetcher_mobile.py --once           # stop when no post is left
    python3 likes_fetcher_mobile.py --limit 20       # only 20 posts, then exit
    python3 likes_fetcher_mobile.py --tokens 1       # use only the first token
    python3 likes_fetcher_mobile.py --retry-failed   # try failed posts again first
    python3 likes_fetcher_mobile.py --saved-only    # only posts with a saved feedback id (no web lookup)
    python3 likes_fetcher_mobile.py --requeue        # also give back posts left "processing"

A post's list is saved when it is complete. A post whose feedback cannot be read
(node empty) counts as a failed try, a post with nobody on it is done.
Do not start --requeue while likes_fetcher.py is running.
"""
import argparse
import hashlib
import json
import os
import random
import sys
import threading
import time
from types import SimpleNamespace

import psycopg2
import requests
from dotenv import load_dotenv

import author_db
import likes_fetcher
import likes_scraper
import proxy_guard
import run_log
import usage
from author_pipeline import _split_name
from fb_location_filler_cookie import LoggedOut, RateLimited

load_dotenv()

URL = "https://graph.facebook.com/graphql"
FRIENDLY = "FBAllReactorsOfContentQuery"
CLIENT_DOC_ID = "39426633576984768001269789545"   # the iOS app's id of that query
USER_AGENT = ("Mozilla/5.0 (iPhone; CPU iPhone OS 27_2_1 like Mac OS X) AppleWebKit/605.1.15 "
              "(KHTML, like Gecko) Mobile/24B156 [FBAN/FBIOS;FBAV/520.0.0.38.101;FBBV/756351453;"
              "FBDV/iPhone17,2;FBMD/iPhone;FBSN/iOS;FBSV/27.2.1;FBSS/3;FBID/phone;FBLC/en_GB;"
              "FBOP/5;FBRV/0]")
PAGE_SIZE = 50
TOKEN_EXPIRED = {190, 102, 463, 467}                 # OAuthException: login / session is gone
RATE_LIMITED = {4, 17, 32, 341, 368, 613, 80004}     # Facebook's "slow down" codes
HTTP_TRIES = 4                                       # network / 5xx tries of one request
PAGE_DELAY = (3, 6)                  # seconds between two pages of one post
PAGE_BREAK_EVERY = 5                 # after every 5th page of a post ...
PAGE_BREAK = (9, 11)                 # ... stop this many seconds
POST_DELAY = (7, 14)                 # seconds between two posts
RATE_LIMIT_PAUSE = (50 * 60, 60 * 60)  # an account that hit the limit waits 50-60 min
RUN_BEFORE_REST = (30 * 60, 40 * 60)   # work 30-40 min ...
REST_TIME = (15 * 60, 20 * 60)         # ... then cool down 15-20 min
LOCK_KEY = 726004                                    # advisory lock: one mobile fetcher at a time
GENDER = {"MALE": "male", "FEMALE": "female"}        # NEUTER / UNKNOWN are not saved


class NoFeedback(Exception):
    """Facebook gave no feedback node for this post (not readable by this token)."""


def _proxy_url(raw):
    """host:port:user:pass (mobile_accounts.proxy) -> http://user:pass@host:port."""
    if not raw:
        return None
    parts = raw.split(":")
    if len(parts) == 4:
        host, port, user, pwd = parts
        return f"http://{user}:{pwd}@{host}:{port}"
    if len(parts) == 2:
        return f"http://{parts[0]}:{parts[1]}"
    return None


def load_accounts():
    """[{"token", "proxy"}, ...]. .env (FB_IOS_TOKENS) first, with no proxy;
    falls back to mobile_accounts in the DB (minted by mobile_login.py --db),
    each with its own bound proxy, when .env has none."""
    raw = os.getenv("FB_IOS_TOKENS") or os.getenv("FB_IOS_TOKEN") or ""
    tokens = [t.strip() for t in raw.replace("\n", ",").split(",") if t.strip()]
    if tokens:
        return [{"token": t, "proxy": None} for t in dict.fromkeys(tokens)]
    seen = {}
    for a in author_db.active_mobile_accounts():
        seen.setdefault(a["token"], _proxy_url(a["proxy"]))
    return [{"token": t, "proxy": p} for t, p in seen.items()]


def load_tokens():
    """Back-compat: just the tokens, no proxy info."""
    return [a["token"] for a in load_accounts()]


def token_tag(token):
    """A short name for logs and files that does not reveal the token."""
    return "m" + hashlib.sha1(token.encode()).hexdigest()[:6]


class ProxyDead(LoggedOut):
    """An account's own proxy answered 407: that account stops (the others go on)."""
    hint = "Fix or replace its proxy in mobile_accounts, then restart."


class Mobile:
    """One token. page() returns one page of the reaction list."""

    def __init__(self, token, proxy=None):
        self.token = token
        self.session = requests.Session()
        self.session.trust_env = False  # only the proxy we set below, whatever the environment says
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
                r = self.session.post(URL, data=data, headers=headers, timeout=30)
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

    def page(self, target, cursor):
        """([{"author_id", "author", "gender"}], next cursor or None)."""
        variables = {"target_id": target, "scale": 3, "include_workplace_fields": "false",
                     "count": PAGE_SIZE, "is_pando": True}
        if cursor:
            variables["afterCursor"] = cursor
        r = self._post(variables)
        try:
            body = r.json()
        except ValueError:
            raise RuntimeError(f"HTTP {r.status_code}, not JSON")
        err = body.get("error") or (body.get("errors") or [None])[0]
        if err:
            code = err.get("code") if isinstance(err, dict) else None
            msg = str((err.get("message") if isinstance(err, dict) else err) or err)[:120]
            if code in TOKEN_EXPIRED:
                raise LoggedOut(f"token refused ({code}): {msg}")
            if code in RATE_LIMITED or "rate limit" in msg.lower() or "too many" in msg.lower():
                raise RateLimited(msg)
            raise RuntimeError(f"Facebook error {code}: {msg}")
        node = (body.get("data") or {}).get("node")
        if not node:
            raise NoFeedback("no feedback for this post")
        reactors = node.get("reactors") or {}
        people = []
        for edge in reactors.get("edges") or []:
            user = edge.get("node") or {}
            if user.get("id"):
                people.append({"author_id": str(user["id"]), "author": user.get("name"),
                               "gender": GENDER.get(user.get("gender"))})
        info = reactors.get("page_info") or {}
        nxt = info.get("end_cursor") if info.get("has_next_page") else None
        return people, nxt


def _row(p):
    first, last = _split_name(p["author"])
    return {"user_id": p["author_id"], "first_name": first, "last_name": last,
            "profile_url": None, "gender": p["gender"]}


class MobileWorker(likes_fetcher.Worker):
    """likes_fetcher.Worker with a token instead of a cookie account: same brand
    batches, pauses, rests, daily cap and failure handling; only the reading differs."""

    page_delay = PAGE_DELAY
    post_delay = POST_DELAY
    rate_limit_pause = RATE_LIMIT_PAUSE
    run_before_rest = RUN_BEFORE_REST
    rest_time = REST_TIME

    def __init__(self, token, run, once, proxy=None, saved_only=False):
        super().__init__(SimpleNamespace(tag=token_tag(token)), run, once)
        self.token = token
        self.proxy = proxy
        self.saved_only = saved_only  # only posts with a saved feedback id: no web lookup

    def read_post(self, client, post_id, source_id):
        """The whole list of one post, saved when complete. Returns the number
        of people, or None if stopped before the end (nothing saved)."""
        target = author_db.post_feedback_id(post_id)  # saved by post_fetcher: no lookup
        saved = bool(target)
        if not target and self.saved_only:
            raise NoFeedback("no usable saved feedback id (--saved-only)")
        if not target:
            target = likes_scraper.feedback_id(post_id, source_id)  # the web lookup
        found, cursor, pages = {}, None, 0
        while not self.run.stop.is_set():
            try:
                self.usage.add()
                page, cursor = client.page(target, cursor)
            except RateLimited:  # wait here, so the pages read are not lost
                self.rate_limit_wait()
                continue
            except NoFeedback:
                if not saved or cursor or self.saved_only:  # the saved id gave nothing: ask the web lookup once
                    raise
                target, saved = likes_scraper.feedback_id(post_id, source_id), False
                continue
            pages += 1
            before = len(found)
            for p in page:
                found.setdefault(p["author_id"], p)
            if not cursor or not page:
                author_db.save_post_likes(post_id, source_id, [_row(p) for p in found.values()])
                with self.run.lock:
                    self.run.people += len(found)
                return len(found)
            if len(found) // 500 > before // 500:
                likes_fetcher.say(self.tag, f"  {post_id}: {len(found):,} people so far")
            if pages % PAGE_BREAK_EVERY == 0:
                self.run.stop.wait(random.uniform(*PAGE_BREAK))
            self.pause()
        return None

    def work(self):
        run_log.set_source("likes_mobile", self.tag)  # logs/likes_mobile_<tag>.log
        try:
            self.loop(Mobile(self.token, self.proxy))
        finally:  # posts taken but never started go back to the others
            self.drop_queue()


def only_one_copy():
    """Hold a database lock for as long as this process lives."""
    conn = psycopg2.connect(author_db.DB_CONNECTION, connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        if not cur.fetchone()[0]:
            sys.exit("Another mobile likes fetcher is already running.")
    return conn


def main():
    ap = argparse.ArgumentParser(description="Save who reacted to the scraped posts (iOS app API)")
    ap.add_argument("--once", action="store_true", help="stop when no post is left")
    ap.add_argument("--limit", type=int, help="only this many posts")
    ap.add_argument("--tokens", type=int, help="use only the first N tokens")
    ap.add_argument("--retry-failed", action="store_true", help="retry failed posts")
    ap.add_argument("--saved-only", action="store_true",
                    help="only posts that already have a saved feedback id (no web lookup, no shared proxy)")
    ap.add_argument("--requeue", action="store_true",
                    help="give posts left 'processing' back first (not while likes_fetcher.py runs)")
    args = ap.parse_args()

    run_log.set_source("likes_mobile", "fetcher")
    usage.install("likes_fetcher_mobile")  # the web feedback-id lookup only, see Mobile
    proxy_guard.install()
    accounts = load_accounts()[:args.tokens]
    if not accounts:
        raise SystemExit("No token: put FB_IOS_TOKENS=<token>[,<token>...] in .env, "
                          "or log in accounts with mobile_login.py --db")
    lock = only_one_copy()  # noqa: F841 - must stay referenced
    if args.requeue:
        returned = author_db.requeue_like_posts()
        if returned:
            likes_fetcher.say("-", f"{returned} unfinished posts from last time are pending again")
    if args.retry_failed:
        likes_fetcher.say("-", f"{author_db.requeue_like_posts(author_db.FAILED)} failed posts will be retried")
    likes_fetcher.say("-", f"started with {len(accounts)} token(s): "
                           f"{', '.join(token_tag(a['token']) for a in accounts)}"
                           f"{', saved feedback ids only' if args.saved_only else ''}. Ctrl+C to stop.")

    run = likes_fetcher.Run(args.limit)
    threads = [threading.Thread(target=MobileWorker(a["token"], run, args.once, a["proxy"], args.saved_only).work,
                                 daemon=True)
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
    likes_fetcher.say("-", f"finished: {run.posts} posts, {run.people:,} people saved")
    usage.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
