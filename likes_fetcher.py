"""Likes fetcher: reads who reacted to the scraped posts and saves them.

One worker per account of fb_accounts.txt, each through its own proxy. A
worker takes a small batch (BRAND_BATCH = 5, oldest first) of ONE brand, reads
the full list of people who reacted to each post (10 per request) and saves a
post when its list is complete. A post that is stopped halfway is read again
from the start. When a worker is done with its batch it gets the next brand in
line: the brand with the fewest workers on it, then the one served longest ago,
so every brand gets a turn and a brand with huge posts (ALDI) cannot hold all
accounts. When only one brand is left, all accounts work on it.

    python3 likes_fetcher.py                  # continuous
    python3 likes_fetcher.py --once           # stop when no post is left
    python3 likes_fetcher.py --limit 20       # only 20 posts, then exit
    python3 likes_fetcher.py --accounts 2     # use only the first 2 accounts
    python3 likes_fetcher.py --retry-failed   # try failed posts again first

Each account sends at most DAILY_CAP (100,000, or LIKES_DAILY_CAP in .env) requests
a day, counted per local date in likes_usage/; after a rate limit it waits 7-10 minutes.

Run only ONE copy, and do not run the cookie location filler on the same
accounts at the same time.

Saved apart from comments: authors.like_count and author_sources.likes
(comments stay in comment_count / sightings). The posts are the ones in
scraped_posts, with their own like_status.
New people already have a numeric id; location_filler.py skips those for now.
"""
import argparse
import json
import os
import random
import re
import sys
import threading
import time
from datetime import date, datetime, timedelta

import psycopg2

import author_db
import likes_scraper
import run_log
import usage
from author_pipeline import _split_name
from fb_location import norm_profile_url
from fb_location_filler_cookie import (MAX_FAILS, REST_TIME,
                                       RUN_BEFORE_REST, LoggedOut, RateLimited,
                                       load_accounts)

RATE_LIMIT_PAUSE = (7 * 60, 10 * 60)  # seconds one account waits after a rate-limit reply
DAILY_CAP = int(os.getenv("LIKES_DAILY_CAP", 100_000))  # requests/account/day (local date)
USAGE_DIR = "likes_usage"             # per account: how many requests today (survives a restart)
PAGE_DELAY = likes_scraper.PAGE_DELAY  # seconds between two pages of one post
POST_DELAY = (5, 10)                   # seconds between two posts
BRAND_BATCH = 5                        # posts an account takes (of one brand) at a time
EMPTY_WAIT = 60                        # seconds before looking for new posts again
LOCK_KEY = 726002                      # advisory lock: one likes fetcher at a time


def say(tag, msg):
    print(f"{time.strftime('%H:%M:%S')} | {tag} | {msg}", flush=True)
    run_log.log(msg)


def _row(liker):
    first, last = _split_name(liker["author"])
    return {"user_id": liker["author_id"], "first_name": first, "last_name": last,
            "profile_url": norm_profile_url(liker["author_url"])}


class Usage:
    """How many requests one account sent today. Kept in a small file, so a
    restart does not give the account a fresh day."""

    def __init__(self, tag):
        self.path = os.path.join(USAGE_DIR, re.sub(r"[^A-Za-z0-9_.-]", "_", str(tag)) + ".json")
        self.lock = threading.Lock()

    def _read(self):
        try:
            with open(self.path) as f:
                data = json.load(f)
            if data.get("date") == date.today().isoformat():
                return int(data.get("requests", 0))
        except (OSError, ValueError):
            pass
        return 0  # no file, unreadable, or an earlier day

    def today(self):
        with self.lock:
            return self._read()

    def add(self, n=1):
        with self.lock:
            total = self._read() + n
            os.makedirs(USAGE_DIR, exist_ok=True)
            tmp = f"{self.path}.tmp"
            with open(tmp, "w") as f:
                json.dump({"date": date.today().isoformat(), "requests": total}, f)
            os.replace(tmp, self.path)
            return total


def seconds_until_tomorrow():
    """Until the next local midnight, plus up to 10 min so accounts do not all start at once."""
    now = datetime.now()
    midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return (midnight - now).total_seconds() + random.uniform(0, 600)


class Run:
    """What the workers share."""

    def __init__(self, limit):
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.left = limit  # posts still to take, None = no limit
        self.posts = self.people = 0
        self.active = {}   # brand -> accounts working on it now
        self.served = {}   # brand -> when it last got a batch

    def choose(self, brands):
        """The brand that needs an account most: fewest accounts on it, then
        served longest ago. Marks it as taken."""
        with self.lock:
            brand = min(brands, key=lambda b: (self.active.get(b, 0), self.served.get(b, 0)))
            self.active[brand] = self.active.get(brand, 0) + 1
            self.served[brand] = time.time()
            return brand

    def leave(self, brand):
        with self.lock:
            self.active[brand] = max(0, self.active.get(brand, 0) - 1)

    def take(self):
        with self.lock:
            if self.left is None:
                return True
            if self.left <= 0:
                return False
            self.left -= 1
            return True


class Worker:
    page_delay = PAGE_DELAY            # seconds between two pages of one post
    post_delay = POST_DELAY            # seconds between two posts
    rate_limit_pause = RATE_LIMIT_PAUSE  # seconds one account waits after a rate-limit reply
    run_before_rest = RUN_BEFORE_REST  # work this long ...
    rest_time = REST_TIME              # ... then rest this long
    unit = "people"                    # what a post's result is called in the messages

    # The queue: a subclass (comment_fetcher_ios.py) works on other posts and
    # changes only these four. Posts are (post_id, source_id, ...).
    saved_only = False                 # True: only posts that already have a feedback id

    def pending_brands(self):
        return author_db.pending_like_brands(self.saved_only)

    def claim_posts(self, brand, count):
        return author_db.claim_like_brand_posts(brand, count, self.saved_only)

    def release_post(self, post_id):
        author_db.release_like_post(post_id)

    def fail_post(self, post_id):
        author_db.fail_like_post(post_id)

    def __init__(self, account, run, once):
        self.account, self.run, self.once = account, run, once
        self.tag = account.tag
        self.queue = []  # posts taken from the database, not read yet
        self.brand = None  # the brand of that batch
        self.usage = Usage(self.tag)
        self.next_rest = time.time() + random.uniform(*self.run_before_rest)

    def pause(self, delay=None):
        """Between two requests (pages: PAGE_DELAY, posts: POST_DELAY); now and
        then a longer rest."""
        if time.time() >= self.next_rest:
            secs = random.uniform(*self.rest_time)
            say(self.tag, f"😴 resting {secs / 60:.1f} min")
            self.run.stop.wait(secs)
            self.next_rest = time.time() + random.uniform(*self.run_before_rest)
        else:
            self.run.stop.wait(random.uniform(*(delay or self.page_delay)))

    def rate_limit_wait(self):
        secs = random.uniform(*self.rate_limit_pause)
        say(self.tag, f"🛑 rate limited - waiting {secs / 60:.1f} min")
        self.run.stop.wait(secs)

    def rest_for_cap(self):
        """Today's requests are used up: give the queued posts back to the other
        accounts and rest until tomorrow. Returns False in a one-off run (--once /
        --limit), where this account is simply done."""
        used = self.usage.today()
        self.drop_queue()
        if self.once or self.run.left is not None:
            say(self.tag, f"🌙 daily cap reached ({used:,} requests) - this account is done for today")
            return False
        secs = seconds_until_tomorrow()
        say(self.tag, f"🌙 daily cap reached ({used:,} of {DAILY_CAP:,} requests) - "
                      f"resting until tomorrow ({secs / 3600:.1f} h)")
        self.run.stop.wait(secs)
        return True

    def read_post(self, login, post_id, source_id):
        """The whole list of one post, saved when complete. Returns the number
        of people, or None if stopped before the end (nothing saved)."""
        target = likes_scraper.feedback_id(post_id, source_id)  # logged out
        found, cursor = {}, None
        while not self.run.stop.is_set():
            try:
                self.usage.add()
                page, cursor = login.page(target, cursor)
            except RateLimited:  # wait here, so the pages read are not lost
                self.rate_limit_wait()
                continue
            before = len(found)
            for p in page:
                if p["author_id"] and p["author_id"].isdigit():
                    found.setdefault(p["author_id"], p)
            if not cursor or not page:
                author_db.save_post_likes(post_id, source_id, [_row(p) for p in found.values()])
                with self.run.lock:
                    self.run.people += len(found)
                return len(found)
            if len(found) // 100 > before // 100:
                say(self.tag, f"  {post_id}: {len(found):,} people so far")
            self.pause()
        return None

    def work(self):
        run_log.set_source("likes", self.tag)  # logs/likes_<last 6 of c_user>.log
        try:
            login = likes_scraper.LoggedIn(self.account)
        except Exception as e:
            say(self.tag, f"🚫 account not usable: {run_log.mask(e)[:100]}")
            return
        try:
            self.loop(login)
        finally:  # posts taken but never started go back to the others
            self.drop_queue()

    def drop_queue(self):
        """Give the posts of the batch that were not started back."""
        for post in self.queue:
            try:
                self.release_post(post[0])
            except Exception as e:
                run_log.log(f"could not release {post[0]}: {e}")
        self.queue = []
        self.end_batch()

    def end_batch(self):
        if self.brand is not None:
            self.run.leave(self.brand)
            self.brand = None

    def next_batch(self):
        """BRAND_BATCH oldest posts of the brand that needs an account most."""
        tried = set()
        while True:
            brands = [b for b in self.pending_brands() if b not in tried]
            if not brands:
                return []
            brand = self.run.choose(brands)
            posts = self.claim_posts(brand, BRAND_BATCH)
            if posts:
                self.brand = brand
                say(self.tag, f"▶ {brand or '(no brand)'}: {len(posts)} posts")
                return posts
            self.run.leave(brand)
            tried.add(brand)

    def loop(self, login):
        fails = 0
        while not self.run.stop.is_set():
            if self.usage.today() >= DAILY_CAP:
                if not self.rest_for_cap():
                    break
                continue
            if not self.run.take():
                break
            post = None
            try:
                if not self.queue:
                    self.end_batch()
                    self.queue = self.next_batch()
                if not self.queue:
                    if self.once or self.run.left is not None:
                        break
                    self.run.stop.wait(EMPTY_WAIT)
                    continue
                post = self.queue.pop(0)
                people = self.read_post(login, *post)
                if people is None:
                    self.release_post(post[0])
                    break
                fails = 0
                with self.run.lock:
                    self.run.posts += 1
                say(self.tag, f"✓ post {post[0]}: {people:,} {self.unit}")
                self.pause(self.post_delay)
            except LoggedOut as e:
                self._release(post)
                say(self.tag, f"🚫 account stopped: {e}. {getattr(e, 'hint', 'Update its cookie in fb_accounts.txt')}")
                break
            except RateLimited:  # on the account's first page, before a post
                self._release(post)
                self.rate_limit_wait()
            except Exception as e:
                fails += 1
                say(self.tag, f"⚠️ post {post[0] if post else '?'}: {run_log.mask(e)[:100]}")
                if post:
                    try:
                        self.fail_post(post[0])
                    except Exception as db_error:
                        run_log.log(f"could not record the failure: {db_error}")
                if fails >= MAX_FAILS:
                    say(self.tag, f"❌ {fails} posts failed in a row - stopping this account")
                    break
                self.pause(self.post_delay)

    def _release(self, post):
        if post:
            self.release_post(post[0])


def only_one_copy():
    """Hold a database lock for as long as this process lives."""
    conn = psycopg2.connect(author_db.DB_CONNECTION, connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        if not cur.fetchone()[0]:
            sys.exit("Another likes fetcher is already running.")
    return conn


def main():
    ap = argparse.ArgumentParser(description="Save who reacted to the scraped posts")
    ap.add_argument("--once", action="store_true", help="stop when no post is left")
    ap.add_argument("--limit", type=int, help="only this many posts")
    ap.add_argument("--accounts", type=int, help="use only the first N accounts")
    ap.add_argument("--retry-failed", action="store_true", help="retry failed posts")
    args = ap.parse_args()

    run_log.set_source("likes", "fetcher")
    usage.install("likes_fetcher")
    accounts = load_accounts()[:args.accounts]
    if not accounts:
        raise SystemExit("No usable account in fb_accounts.txt")
    lock = only_one_copy()  # noqa: F841 - must stay referenced
    returned = author_db.requeue_like_posts()
    if returned:
        say("-", f"{returned} unfinished posts from last time are pending again")
    if args.retry_failed:
        say("-", f"{author_db.requeue_like_posts(author_db.FAILED)} failed posts will be retried")
    say("-", f"started with {len(accounts)} account(s). Ctrl+C to stop.")

    run = Run(args.limit)
    threads = [threading.Thread(target=Worker(a, run, args.once).work, daemon=True)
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
    say("-", f"finished: {run.posts} posts, {run.people:,} people saved")
    usage.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
