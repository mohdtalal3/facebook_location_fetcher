"""Cookie location filler (logged in, no browser).

Does the AdsPower filler's job with plain requests: each Facebook account is a
cookie plus its own proxy, and works through the profiles the logged-out
filler could not finish:

    pfbid rows    -> www.facebook.com/<pfbid> redirects to the real profile
                     -> numeric id + location
    numeric rows  -> the ones that hit the login wall (status pending)
                     -> profile page -> location

Accounts are read from fb_accounts.txt (git-ignored), one per line:

    http://user:pass@host:port | c_user=...; xs=...; datr=...; fr=...

One worker per account. All take the next profile from a shared queue, save
BATCH_SIZE results in one go, pause, and rest now and then. An account that
is logged out or checkpointed stops; its profile goes back on the queue.

    python3 fb_location_filler_cookie.py                  # continuous
    python3 fb_location_filler_cookie.py --once           # single pass
    python3 fb_location_filler_cookie.py --limit 100      # only the first 100
    python3 fb_location_filler_cookie.py --retry-failed   # also pfbid_failed rows
    python3 fb_location_filler_cookie.py --test <id|pfbid> ...  # print, save nothing
"""
import argparse
import json
import os
import queue
import random
import re
import threading
import time

from curl_cffi import requests as creq
from dotenv import load_dotenv

load_dotenv()

import author_db
import run_log
import usage
import throttle
from ads_power_filler import _push  # same saving rules as the AdsPower filler
from fb_location import (BROWSER_HEADERS, PFBID_REDIRECT_RE, norm_profile_url,
                         profile_url_from_html,
                         _extract_fields as _fb_extract_fields)

ACCOUNTS_FILE = os.getenv("FB_ACCOUNTS_FILE") or os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "fb_accounts.txt")
IMPERSONATE = "chrome124"  # desktop Chrome: FB rejects mobile fingerprints here

BATCH_SIZE = 50                       # results an account saves in one go
PROFILE_DELAY = (2, 4)                # seconds between two profiles
BATCH_PAUSE = (10, 20)                # seconds after each batch
RUN_BEFORE_REST = (30 * 60, 40 * 60)  # work this long ...
REST_TIME = (5 * 60, 10 * 60)         # ... then rest this long
RATE_LIMIT_PAUSE = 10 * 60            # one account, after a rate-limit reply
TRIES = 3                             # attempts per page on a network / proxy error
RETRY_WAIT = 3                        # seconds before the 2nd try, twice that before the 3rd
MAX_FAILS = 5                         # failed profiles in a row that stop an account
PASS_INTERVAL = 60                    # seconds between passes

# "Lives in ..." / "From ..." row on a logged-in profile page
DETAIL_RE = re.compile(
    r'"item_subtitle":\{"text":\{"text":"((?:[^"\\]|\\.)*)"'
    r'(?:(?!"item_subtitle").){0,1500}?"feature_surface":"(current_city|hometown)"', re.S)


class LoggedOut(Exception):
    """The page was not served to our account: cookie dead or checkpoint."""


class RateLimited(Exception):
    pass


# ---------------- accounts ----------------

class Account:
    def __init__(self, proxy, cookie):
        cookies = dict(p.strip().split("=", 1) for p in cookie.split(";") if "=" in p)
        self.user_id = cookies.get("c_user", "")
        if not self.user_id or "xs" not in cookies:
            raise ValueError("cookie needs at least c_user and xs")
        self.tag = self.user_id[-6:]
        self.session = creq.Session(impersonate=IMPERSONATE,
                                    proxies={"http": proxy, "https": proxy})
        for name, value in cookies.items():
            self.session.cookies.set(name, value, domain=".facebook.com")

    def get(self, url):
        """One page as this account. Returns (html, final_url)."""
        for attempt in range(1, TRIES + 1):
            try:  # only network / proxy errors are retried here
                r = self.session.get(url, timeout=30,
                                     headers={"Accept-Language": BROWSER_HEADERS["Accept-Language"]})
                break
            except Exception:
                if attempt == TRIES:
                    raise
                time.sleep(RETRY_WAIT * attempt)
        final = str(r.url)
        if throttle.is_rate_limited(r.text, r.status_code):
            raise RateLimited()
        if "/login" in final or "/checkpoint" in final:
            raise LoggedOut("sent to the login / checkpoint page")
        # FB names the viewer in every page; logged out it is "0". Without this
        # check a dead cookie would save everyone as "no location".
        if f'"USER_ID":"{self.user_id}"' not in r.text:
            raise LoggedOut("page was not served as this account")
        return r.text, final


def _proxy_url(text):
    """Accepts http://user:pass@host:port, user:pass@host:port or host:port:user:pass."""
    if "://" in text:
        return text
    parts = text.split(":")
    if "@" not in text and len(parts) == 4:
        host, port, user, password = parts
        return f"http://{user}:{password}@{host}:{port}"
    return f"http://{text}"


def load_accounts():
    if not os.path.exists(ACCOUNTS_FILE):
        raise SystemExit(f"Accounts file not found: {ACCOUNTS_FILE}\n"
                         "One account per line:  proxy | cookie")
    accounts = []
    with open(ACCOUNTS_FILE, encoding="utf-8") as f:
        for n, line in enumerate(f, 1):
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            proxy, sep, cookie = line.partition("|")
            # no proxy = skipped: never use an account from the server's own IP
            if not sep or not proxy.strip():
                print(f"accounts line {n}: need 'proxy | cookie' - skipped")
                continue
            try:
                accounts.append(Account(_proxy_url(proxy.strip()), cookie.strip()))
            except ValueError as e:
                print(f"accounts line {n}: {e} - skipped")
    return accounts


# ---------------- lookups ----------------

def _fields(html):
    """Location from the profile's own "Personal details" rows only."""
    fields = {}
    for value, ftype in DETAIL_RE.findall(html):
        try:
            value = json.loads(f'"{value}"')  # \u00e9, \/ and friends
        except ValueError:
            pass
        fields.setdefault(ftype, re.sub(r"^(Lives in|Moved to|From)\s+", "", value))
    return fields


def _numeric_id(html, url, viewer):
    m = PFBID_REDIRECT_RE.search(url)
    if m:
        return m.group(1) or m.group(2)
    for pattern in (r"fb://profile/(\d+)", r'"userID":"(\d+)"'):
        for found in re.findall(pattern, html):
            if found not in (viewer, "0"):  # never our own account
                return found
    return None


def lookup(account, kind, key):
    """One profile, one request. FB serves two www render variants; the
    location sits in structured item_subtitle rows in one and as plain
    "Lives in / From X" text in the other - DETAIL_RE catches the first,
    fb_location's full chain (FIELD_RE + generic scan) the second. Same
    page, so no second request is ever needed. Returns
    (kind, key, numeric, fields, profile_url)."""
    if kind == "pfbid":
        html, url = account.get(f"https://www.facebook.com/{key}")
        numeric = _numeric_id(html, url, account.user_id)
        if not numeric:
            return kind, key, None, {}, None
    else:
        html, url = account.get(f"https://www.facebook.com/profile.php?id={key}")
        numeric = None
    fields = _fields(html) or _fb_extract_fields(html)
    profile_url = norm_profile_url(url) or profile_url_from_html(html)
    return kind, key, numeric, fields, profile_url


# ---------------- queue and workers ----------------

def build_work_list(retry_failed=False, walled=False):
    """pfbids first (they still need a numeric id), then login-wall numerics.
    Rows already answered as no_location are not looked up again."""
    statuses = ["pending", "pfbid_failed"] if retry_failed else ["pending"]
    numeric_status = "pending"
    if walled:  # only what the logged-out filler could not open
        statuses, numeric_status = ["login_wall"], "login_wall"
    work = [("pfbid", r[0]) for r in author_db.fetch_all(
        "SELECT user_id FROM authors WHERE user_id LIKE 'pfbid%%' "
        "AND (location IS NULL OR location = '') AND status = ANY(%s) "
        "ORDER BY comment_count DESC", (statuses,))]
    work += [("numeric", r[0]) for r in author_db.fetch_all(
        "SELECT user_id FROM authors WHERE user_id NOT LIKE 'pfbid%%' "
        "AND (location IS NULL OR location = '') AND status = %s "
        "ORDER BY comment_count DESC", (numeric_status,))]
    return work


def _say(tag, msg):
    print(f"[{tag}] {msg}" if tag else msg, flush=True)
    run_log.log(msg)


def _took(seconds):
    minutes, secs = divmod(int(round(seconds)), 60)
    return f"{minutes}m {secs:02d}s" if minutes else f"{secs}s"


def _worker(account, q, stats, lock, stop, dead):
    tag = account.tag
    run_log.set_source("cookie", tag)  # logs/cookie_<last 6 of c_user>.log
    buffer, got, fails = [], {"location": 0, "none": 0, "resolved": 0}, 0
    next_rest = time.time() + random.uniform(*RUN_BEFORE_REST)
    started = time.time()  # of the current batch
    try:
        while not stop.is_set():
            try:
                item = q.get_nowait()
            except queue.Empty:
                break
            try:
                result = lookup(account, *item)
            except LoggedOut as e:
                q.put(item)
                dead.add(account.user_id)
                _say(tag, f"🚫 account stopped: {e}. Update its cookie in fb_accounts.txt")
                break
            except RateLimited:
                q.put(item)
                _say(tag, f"🛑 rate limited - waiting {RATE_LIMIT_PAUSE // 60} min")
                stop.wait(RATE_LIMIT_PAUSE)
                continue
            except Exception as e:  # network/proxy: not saved, next pass retries
                fails += 1
                _say(tag, f"⚠️ {item[1][:20]}: {run_log.mask(e)[:80]}")
                if fails >= MAX_FAILS:
                    _say(tag, f"❌ {fails} errors in a row - stopping this account (check its proxy)")
                    break
                stop.wait(random.uniform(*PROFILE_DELAY))
                continue
            fails = 0
            buffer.append(result)
            numeric, fields = result[2], result[3]
            got["resolved"] += bool(numeric)
            got["location" if fields else "none"] += 1

            if len(buffer) >= BATCH_SIZE:
                fetched = time.time()
                if _push(buffer, q, tag):
                    now = time.time()
                    with lock:
                        stats["done"] += len(buffer)
                        done = stats["done"]
                    _say(tag, f"  📦 batch saved: {got['location']} location, {got['none']} none, "
                              f"{got['resolved']} pfbid resolved ({done:,} of {stats['total']:,} done)")
                    _say(tag, f"  ⏱️ batch took {_took(now - started)}: lookups {_took(fetched - started)} "
                              f"({(fetched - started) / len(buffer):.1f}s each), save {_took(now - fetched)}")
                buffer, got = [], {"location": 0, "none": 0, "resolved": 0}
                if time.time() >= next_rest:
                    secs = random.uniform(*REST_TIME)
                    _say(tag, f"  😴 resting {secs / 60:.1f} min")
                    stop.wait(secs)
                    next_rest = time.time() + random.uniform(*RUN_BEFORE_REST)
                else:
                    stop.wait(random.uniform(*BATCH_PAUSE))
                started = time.time()  # pauses and rests are not counted
            else:
                stop.wait(random.uniform(*PROFILE_DELAY))
    finally:
        if buffer and _push(buffer, q, tag):  # whatever is left (also on Ctrl+C)
            with lock:
                stats["done"] += len(buffer)
            _say(tag, f"  📦 last {len(buffer)} saved")


def run_pass(accounts, stop, dead, limit=None, retry_failed=False, walled=False):
    """One pass over the waiting profiles. Returns how many were waiting."""
    work = build_work_list(retry_failed, walled)[:limit]
    if not work:
        return 0
    q = queue.Queue()
    for item in work:
        q.put(item)
    stats, lock = {"done": 0, "total": len(work)}, threading.Lock()
    pfbids = sum(1 for kind, _ in work if kind == "pfbid")
    _say(None, f"🍪 Cookie filler: {len(work):,} profiles waiting ({pfbids:,} pfbid), "
               f"{len(accounts)} account(s)")
    threads = [threading.Thread(target=_worker, args=(a, q, stats, lock, stop, dead), daemon=True)
               for a in accounts]
    try:
        for t in threads:
            t.start()
        while any(t.is_alive() for t in threads):
            for t in threads:
                t.join(timeout=1)
    except KeyboardInterrupt:
        print("\n⏹️ stopping - saving what is done...")
        stop.set()
        for t in threads:
            t.join(timeout=60)
    _say(None, f"🍪 Pass finished: {stats['done']:,} of {len(work):,} saved")
    return len(work)


def main():
    ap = argparse.ArgumentParser(description="Location filler using logged-in cookies")
    ap.add_argument("--once", action="store_true", help="single pass")
    ap.add_argument("--limit", type=int, help="only the first N profiles")
    ap.add_argument("--retry-failed", action="store_true", help="also retry pfbid_failed rows")
    ap.add_argument("--walled", action="store_true",
                    help="only profiles the logged-out filler found login-walled")
    ap.add_argument("--test", nargs="+", metavar="ID", help="look up and print, save nothing")
    args = ap.parse_args()

    usage.install("location_filler_cookie")
    accounts = load_accounts()
    if not accounts:
        raise SystemExit(f"No usable account in {ACCOUNTS_FILE}")

    if args.test:
        for item in args.test:
            m = re.search(r"pfbid[A-Za-z0-9]+", item)
            kind, key = ("pfbid", m.group(0)) if m else ("numeric", item)
            try:
                _, _, numeric, fields, url = lookup(accounts[0], kind, key)
                print(f"{key[:25]}: id={numeric or (key if kind == 'numeric' else None)} "
                      f"location={fields or 'NOT FOUND'} url={url}")
            except Exception as e:
                print(f"{key[:25]}: {type(e).__name__} {run_log.mask(e)[:100]}")
        return

    stop, dead = threading.Event(), set()
    while not stop.is_set():
        alive = [a for a in accounts if a.user_id not in dead]
        if not alive:
            raise SystemExit("All accounts are logged out - update fb_accounts.txt")
        run_pass(alive, stop, dead, args.limit, args.retry_failed, args.walled)
        if args.once or args.limit:
            break
        try:
            stop.wait(PASS_INTERVAL)
        except KeyboardInterrupt:
            break


if __name__ == "__main__":
    main()
