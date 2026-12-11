"""Likes (reactions) scraper. Run by hand it only prints; likes_fetcher.py saves.

The same job as comment_scraper.py, for the people who reacted to a post.
What Facebook gives without cookies (tested Dec 2026):

    tooltip  the hover preview: up to ~19 people per reaction type  <- used
    dialog   the popup's first page: 10 people, cannot be paged     <- used
    list     the full "who reacted" list: refused (code 1675002)

So a post gives at most about 19 x 7 reaction types. Small posts come out
complete, big ones only partly. Reaction replies carry no gender.

With --cookies the full list is read as a logged-in account instead, 10 people
per request, using the first account of fb_accounts.txt and its own proxy.

    python3 likes_scraper.py <post url | pfbid | post id> [--source <group/page id>]
    python3 likes_scraper.py <post> --cookies    # full list, logged in
    python3 likes_scraper.py <post> --probe      # what each query answers
"""
import argparse
import base64
import json
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import throttle

from comment_scraper import (BASE_HEADERS, GRAPHQL, PROXIES, build_story_id,
                             comments_payload, fb_json, find_story_id, retry_request)

LIST_DOC_ID = "29771866012403077"     # CometUFIReactionsDialogTabContentRefetchQuery
DIALOG_DOC_ID = "28949165141359436"   # CometUFIReactionsDialogQuery
TOOLTIP_DOC_ID = "26417294487963485"  # CometUFIReactionIconTooltipContentQuery

PAGE_DELAY = (2, 4)  # seconds between two pages when logged in

REACTIONS = {
    "LIKE": "1635855486666999",
    "LOVE": "1678524932434102",
    "CARE": "613557422527858",
    "HAHA": "115940658764963",
    "WOW": "478547315650144",
    "SAD": "908563459236466",
    "ANGRY": "444813342392137",
}


class Refused(Exception):
    """Facebook did not answer this query (normally: not allowed logged out)."""


def _post_key(post):
    """(post id or pfbid, group/page id or None) from an id or a post url."""
    source = re.search(r"facebook\.com/(?:groups/)?(\d+)/", post)
    m = (re.search(r"(pfbid[A-Za-z0-9]+)", post)
         or re.search(r"(?:posts|permalink|videos|reel)/(\d+)", post)
         or re.search(r"(?:story_fbid|fbid)=(\d+)", post))
    return (m.group(1) if m else post.strip()), (source.group(1) if source else None)


def _encode(key):
    return base64.b64encode(f"feedback:{key}".encode()).decode()


def feedback_id(post, source_id=None):
    """The post's reaction id. A pfbid can be used as it is; a numeric post id
    is refused, so its real id is read from the same query that loads comments.
    source_id helps when the guessed storyID gets nothing."""
    key, from_url = _post_key(post)
    if key.startswith("pfbid"):
        return _encode(key)
    source_id = source_id or from_url

    def story_feedback(story_id):
        headers = {**BASE_HEADERS, "x-fb-friendly-name": "CometSinglePostDialogContentQuery"}
        r = retry_request(GRAPHQL, headers, comments_payload(story_id), PROXIES)
        node = (fb_json(r.text).get("data") or {}).get("node_v2") or {}
        story = ((node.get("comet_sections") or {}).get("content") or {}).get("story") or {}
        return (story.get("feedback") or {}).get("id")

    found = story_feedback(build_story_id(key))
    if not found and source_id:
        story_id = find_story_id(source_id, key)
        found = story_feedback(story_id) if story_id else None
    if not found:
        raise Refused(f"could not read the post {key[:30]}")
    return found


def _query(name, doc_id, variables):
    """One logged-out GraphQL call. Returns the reply's "data"."""
    headers = {**BASE_HEADERS, "x-fb-friendly-name": name}
    payload = {
        "av": "0", "__user": "0", "__a": "1", "__comet_req": "15",
        "fb_api_caller_class": "RelayModern",
        "fb_api_req_friendly_name": name,
        "server_timestamps": "true",
        "doc_id": doc_id,
        "variables": json.dumps(variables),
    }
    j = fb_json(retry_request(GRAPHQL, headers, payload, PROXIES).text)
    errors = j.get("errors") or ([j] if j.get("error") else [])
    if errors and not j.get("data"):
        e = errors[0]
        raise Refused(f"{e.get('code') or e.get('error')}: "
                      f"{e.get('message') or e.get('errorSummary')}")
    return j.get("data") or {}


def _liker(node, reaction):
    """Same author fields as comment_scraper. Reaction replies carry no gender."""
    return {"author_id": node.get("id"), "author": node.get("name"),
            "author_url": node.get("profile_url") or node.get("url"),
            "gender": node.get("gender"), "reaction": reaction}


def _parse_reactors(data):
    """(likers, next cursor or None) from a list / dialog reply."""
    block = (data.get("node") or {}).get("reactors")
    if block is None:
        raise Refused("reply has no reactor list")
    likers = [_liker(edge.get("node") or {},
                     (edge.get("feedback_reaction_info") or {}).get("reaction_type"))
              for edge in block.get("edges") or []]
    page = block.get("page_info") or {}
    return likers, page.get("end_cursor") if page.get("has_next_page") else None


def _list_variables(target, cursor):
    return {"count": 10, "cursor": cursor, "feedbackTargetID": target, "id": target,
            "nameQuery": None, "reactionID": None, "scale": 2}


def fetch_list(target, max_pages=500):
    """Every liker, page by page."""
    likers, cursor = [], None
    for _ in range(max_pages):
        data = _query("CometUFIReactionsDialogTabContentRefetchQuery", LIST_DOC_ID,
                      _list_variables(target, cursor))
        page, cursor = _parse_reactors(data)
        likers.extend(page)
        if not cursor or not page:
            break
    return likers


# error codes that mean "your tokens or session are no good"
SESSION_ERRORS = {1357001, 1357004, 1675002}


class LoggedIn:
    """GraphQL as one account of fb_accounts.txt, through that account's proxy."""

    def __init__(self, account):
        self.account = account
        self.refresh()

    def refresh(self):
        """Read the request tokens from the account's home page."""
        html, _ = self.account.get("https://www.facebook.com/")  # raises if logged out
        dtsg = re.search(r'"DTSGInitialData",\[\],\{"token":"([^"]+)"', html)
        lsd = re.search(r'"LSD",\[\],\{"token":"([^"]+)"', html)
        if not dtsg or not lsd:
            raise Refused("no request tokens on the account's home page")
        self.dtsg, self.lsd = dtsg.group(1), lsd.group(1)

    def _post(self, name, doc_id, variables):
        data = {"av": self.account.user_id, "__user": self.account.user_id,
                "__a": "1", "__comet_req": "15", "fb_dtsg": self.dtsg, "lsd": self.lsd,
                "jazoest": "2" + str(sum(map(ord, self.dtsg))),
                "fb_api_caller_class": "RelayModern", "fb_api_req_friendly_name": name,
                "server_timestamps": "true", "doc_id": doc_id,
                "variables": json.dumps(variables)}
        headers = {"x-fb-friendly-name": name, "x-fb-lsd": self.lsd, "x-asbd-id": "359341",
                   "origin": "https://www.facebook.com", "referer": "https://www.facebook.com/",
                   "sec-fetch-site": "same-origin", "sec-fetch-mode": "cors",
                   "sec-fetch-dest": "empty", "accept": "*/*"}
        for attempt in (1, 2, 3):  # only network / proxy errors are retried
            try:
                return self.account.session.post(GRAPHQL, data=data, headers=headers, timeout=30)
            except Exception:
                if attempt == 3:
                    raise
                time.sleep(3 * attempt)

    def query(self, name, doc_id, variables, retried=False):
        from fb_location_filler_cookie import LoggedOut, RateLimited
        r = self._post(name, doc_id, variables)
        if throttle.is_rate_limited(r.text, r.status_code):
            raise RateLimited()
        if "/login" in str(r.url) or "/checkpoint" in str(r.url):
            raise LoggedOut("sent to the login / checkpoint page")
        try:
            j = fb_json(r.text)
        except ValueError:
            raise Refused(f"HTTP {r.status_code}, not a GraphQL reply")
        errors = j.get("errors") or ([j] if j.get("error") else [])
        if errors and not (j.get("data") or {}).get("node"):
            e = errors[0]
            code = e.get("code") or e.get("error")
            if code in SESSION_ERRORS:
                if retried:
                    raise LoggedOut(f"session refused (code {code})")
                self.refresh()
                return self.query(name, doc_id, variables, retried=True)
            raise Refused(f"{code}: {e.get('message') or e.get('errorSummary')}")
        return j.get("data") or {}

    def page(self, target, cursor):
        """One page of the full list: (likers, next cursor or None)."""
        return _parse_reactors(self.query(
            "CometUFIReactionsDialogTabContentRefetchQuery", LIST_DOC_ID,
            _list_variables(target, cursor)))


def fetch_list_logged_in(login, target, max_pages=500, say=print):
    """Every liker as a logged-in account, paced. Returns (likers, finished).
    Whatever was already read is kept if Facebook refuses a later page."""
    found, cursor = {}, None
    for page_no in range(1, max_pages + 1):
        try:
            page, cursor = login.page(target, cursor)
        except Exception as e:
            say(f"  stopped at page {page_no}: {type(e).__name__} - {str(e)[:100]}")
            return list(found.values()), False
        for liker in page:
            if liker["author_id"]:
                found.setdefault(liker["author_id"], liker)
        say(f"  page {page_no}: {len(page)} people ({len(found)} so far)")
        if not cursor or not page:
            return list(found.values()), True
        time.sleep(random.uniform(*PAGE_DELAY))
    return list(found.values()), False


def fetch_dialog(target):
    """The popup's first page. Returns (likers, next cursor)."""
    return _parse_reactors(_query("CometUFIReactionsDialogQuery", DIALOG_DOC_ID, {
        "feedbackTargetID": target, "reactionID": None, "scale": 2}))


def fetch_tooltip(target, reaction):
    """The hover preview of one reaction type.
    Returns (likers, how many reacted that way, all reactions on the post)."""
    data = _query("CometUFIReactionIconTooltipContentQuery", TOOLTIP_DOC_ID, {
        "feedbackTargetID": target, "reactionID": REACTIONS[reaction]})
    fb = data.get("feedback")
    if not fb:
        raise Refused("reply has no feedback")
    block = fb.get("reactors") or {}
    return ([_liker(n, reaction) for n in block.get("nodes") or []],
            block.get("count") or 0,
            (fb.get("total_reaction_count") or {}).get("count") or 0)


def fetch_likers(post, source_id=None):
    """All likers obtainable logged out. Returns (likers, info) with
    info = {"total": reactions on the post, "types": {reaction: count}}."""
    target = feedback_id(post, source_id)
    found, wanted = {}, list(REACTIONS)

    def add(likers):
        for liker in likers:
            if liker["author_id"]:
                known = found.setdefault(liker["author_id"], liker)
                known["author_url"] = known["author_url"] or liker["author_url"]

    # the popup says which reaction types the post has (fewer calls), and its
    # people come with a profile link
    try:
        data = _query("CometUFIReactionsDialogQuery", DIALOG_DOC_ID, {
            "feedbackTargetID": target, "reactionID": None, "scale": 2})
        add(_parse_reactors(data)[0])
        summary = (data["node"].get("top_reactions") or {}).get("summary") or []
        ids = {(s.get("reaction") or {}).get("id") for s in summary if s.get("reaction_count")}
        wanted = [name for name, rid in REACTIONS.items() if rid in ids] or wanted
    except Refused:
        pass

    with ThreadPoolExecutor(max_workers=len(wanted)) as pool:
        replies = list(pool.map(lambda name: fetch_tooltip(target, name), wanted))
    types, total = {}, 0
    for name, (likers, count, total_here) in zip(wanted, replies):
        add(likers)
        total = max(total, total_here)
        if count:
            types[name] = count
    return list(found.values()), {"total": total, "types": types}


def probe(post, source_id=None):
    """Print what each query answers, without cookies."""
    target = feedback_id(post, source_id)
    for name, call in (("list", lambda: fetch_list(target, max_pages=2)),
                       ("dialog", lambda: fetch_dialog(target)[0]),
                       ("tooltip LIKE", lambda: fetch_tooltip(target, "LIKE")[0])):
        try:
            likers = call()
            print(f"  {name:13}: OK, {len(likers)} likers")
        except Exception as e:
            print(f"  {name:13}: {type(e).__name__} - {str(e)[:100]}")


def main():
    ap = argparse.ArgumentParser(description="Who reacted to a post")
    ap.add_argument("post", help="post url, pfbid or numeric post id")
    ap.add_argument("--source", help="group/page id of a numeric post id")
    ap.add_argument("--probe", action="store_true", help="what each query answers")
    ap.add_argument("--cookies", action="store_true", help="full list, logged in")
    ap.add_argument("--max-pages", type=int, default=500, help="with --cookies")
    args = ap.parse_args()
    if args.probe:
        probe(args.post, args.source)
        return
    if args.cookies:
        from fb_location_filler_cookie import load_accounts
        accounts = load_accounts()
        if not accounts:
            sys.exit("No usable account in fb_accounts.txt")
        target = feedback_id(args.post, args.source)  # logged out, spares the account
        likers, finished = fetch_list_logged_in(LoggedIn(accounts[0]), target, args.max_pages)
        summary = f"{len(likers)} likers (account ...{accounts[0].tag}, " \
                  f"{'end of list' if finished else 'NOT finished'})"
    else:
        likers, info = fetch_likers(args.post, args.source)
        summary = f"{len(likers)} likers of {info['total']} reactions  {info['types']}"
    for liker in likers:
        print(f"{liker['author_id']:>20}  {liker['reaction'] or '-':6} "
              f"{liker['author']}  {liker['author_url'] or ''}")
    print("\n" + summary)


if __name__ == "__main__":
    main()
