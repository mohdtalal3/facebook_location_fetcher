"""Comment fetcher: works off the posts queued by the post fetcher.

    python comment_fetcher.py                 # runs until Ctrl+C
    python comment_fetcher.py --workers 30    # posts at once in total (default 60)
    python comment_fetcher.py --once          # exit when nothing is pending
    python comment_fetcher.py --retry-failed  # try failed posts again first

All brands run at once and share the workers evenly; inside a brand every
source gets a turn (old to new).
Run only ONE copy per machine; use --workers to go faster. Several machines
(VMs) can run it at the same time: they share the queue, each is named by VM_NAME
in .env (default: the machine name) and must have a different name. Per-source details go to
logs/<type>_<source id>.log, the terminal shows progress.
"""
import argparse
import os
import sys
import time
import threading
import traceback
import zlib
from collections import deque

import psycopg2

import author_db
import proxy_guard
import run_log
import usage
from author_pipeline import _aggregate, fetch_comments_for_post

WORKERS = 60           # posts worked on at once, shared by all brands that have posts
REFILL_AT = 2          # a brand takes its next batch when this few posts are left
BRAND_BATCH = 10       # posts a brand takes at once: one from each of its sources first
CHECK_GAP = 10         # seconds between looks for brands that have new posts
ERROR_SLEEP = 10       # seconds before retrying after an error
PROGRESS_EVERY = 30    # seconds between progress lines
LOCK_KEY = 726001      # advisory lock: one comment fetcher per VM (VMs share the queue)
STUCK_AFTER = 60       # minutes after which a post still 'processing' is put back
STUCK_CHECK = 600      # seconds between two looks for such posts


def say(msg):
    print(f"{time.strftime('%H:%M:%S')} | {msg}", flush=True)


GAVE_UP = -1  # process() result: the post is marked failed


def process(post_id, post_type, source_id):
    """Fetch and save one post. Returns the number of comments, None if the
    attempt failed (the post is retried later), or GAVE_UP if it failed for good."""
    run_log.set_source(post_type, source_id or "unknown")
    try:
        comments, post_info = fetch_comments_for_post(post_id, source_id=source_id)
        if post_info is None:
            # Facebook sent no post at all (blocked or removed), which is
            # not the same as a post that simply has no comments
            raise RuntimeError("no post data in Facebook's response")
        counts = _aggregate(comments)
        author_db.save_post_result(post_id, counts, source_id)
        total = sum(v["count"] for v in counts.values())
        run_log.log(f"  ✓ Post {post_id}: {total} comments from {len(counts)} authors")
        return total
    except Exception as e:
        run_log.log(f"  ❌ Error fetching comments for {post_id}: {e}\n{traceback.format_exc()}")
        try:
            status = author_db.fail_post(post_id)
            if status == author_db.FAILED:
                say(f"post {post_id} failed {author_db.MAX_ATTEMPTS} times - giving up: {e}")
                return GAVE_UP
        except Exception as db_error:
            # stays 'processing'; the next start puts it back to pending
            run_log.log(f"  ❌ Could not record the failure: {db_error}")
        return None


def only_one_copy():
    """Hold a database lock for as long as this process lives."""
    conn = psycopg2.connect(author_db.DB_CONNECTION, connect_timeout=15)
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s, %s)",
                    (LOCK_KEY, zlib.crc32(author_db.VM_NAME.encode()) & 0x7FFFFFFF))
        if not cur.fetchone()[0]:
            sys.exit(f"A comment fetcher is already running on '{author_db.VM_NAME}'. Use "
                     f"--workers on that one instead of starting a second copy.")
    return conn


def run(workers, once=False):
    """One shared pool of `workers` threads for all brands. Each worker takes
    its next post from the brand that has the fewest posts in flight, so the
    pool is split evenly between the brands that have posts, and brands with
    nothing pending leave their share to the others."""
    stats = {"done": 0, "failed": 0, "comments": 0}
    lock = threading.Lock()
    buffers = {}    # brand -> claimed posts waiting for a worker
    in_flight = {}  # brand -> posts being worked on right now

    def worker():
        while True:
            with lock:
                ready = [b for b, q in buffers.items() if q]
                if ready:
                    brand = min(ready, key=lambda b: in_flight.get(b, 0))
                    post = buffers[brand].popleft()
                    in_flight[brand] = in_flight.get(brand, 0) + 1
            if not ready:
                time.sleep(0.5)
                continue
            result = process(*post)
            with lock:
                in_flight[brand] -= 1
                if result == GAVE_UP:
                    stats["failed"] += 1
                elif result is not None:  # None = failed once, retried later
                    stats["done"] += 1
                    stats["comments"] += result

    for _ in range(workers):
        threading.Thread(target=worker, daemon=True).start()

    known, empty = [], set()  # brands with pending posts / brands just found empty
    last_report = 0.0
    next_check = 0.0
    next_stuck = time.time() + STUCK_CHECK
    while True:
        try:
            if time.time() >= next_stuck:  # a VM that died leaves posts 'processing'
                back = author_db.requeue_stuck(STUCK_AFTER)
                if back:
                    say(f"{back} posts were stuck for over {STUCK_AFTER} min - pending again")
                next_stuck = time.time() + STUCK_CHECK
            if time.time() >= next_check:
                known, empty = author_db.pending_brands(), set()
                next_check = time.time() + CHECK_GAP
            for brand in known:
                with lock:
                    low = len(buffers.get(brand, ())) <= REFILL_AT
                if brand in empty or not low:
                    continue
                batch = author_db.claim_brand_posts(brand, BRAND_BATCH)
                if batch:
                    with lock:
                        buffers.setdefault(brand, deque()).extend(batch)
                else:
                    empty.add(brand)

            with lock:
                busy = sum(1 for b in set(buffers) | set(in_flight)
                           if buffers.get(b) or in_flight.get(b))
            if once and busy == 0 and all(b in empty for b in known):
                break

            if time.time() - last_report >= PROGRESS_EVERY:
                say(f"{stats['done']} posts done, {stats['comments']} comments, "
                    f"{stats['failed']} failed, {author_db.queue_size()} waiting, "
                    f"{busy} brands active")
                last_report = time.time()
            time.sleep(1)
        except Exception as e:
            say(f"error: {e} - retrying in {ERROR_SLEEP}s")
            run_log.log(traceback.format_exc())
            time.sleep(ERROR_SLEEP)

    say(f"finished: {stats['done']} posts done, {stats['comments']} comments, "
        f"{author_db.queue_size(author_db.FAILED)} posts marked failed")


def main():
    parser = argparse.ArgumentParser(description="Fetch comments for queued posts")
    parser.add_argument("--workers", type=int, default=WORKERS,
                        help=f"posts processed at once, shared by all brands (default {WORKERS})")
    parser.add_argument("--once", action="store_true", help="exit when nothing is pending")
    parser.add_argument("--retry-failed", action="store_true", help="retry failed posts")
    args = parser.parse_args()

    run_log.set_source("comment", "fetcher")
    usage.install("comment_fetcher")
    proxy_guard.install()
    lock = only_one_copy()  # noqa: F841 - must stay referenced
    returned = author_db.requeue_own_processing()
    if returned:
        say(f"{returned} unfinished posts from last time are pending again")
    if args.retry_failed:
        say(f"{author_db.requeue_posts(author_db.FAILED)} failed posts will be retried")
    say(f"[{author_db.VM_NAME}] started: all brands at once, {args.workers} workers shared, {author_db.queue_size()} posts waiting. "
        f"Ctrl+C to stop.")

    try:
        run(max(1, args.workers), once=args.once)
    except KeyboardInterrupt:
        # don't wait for the running requests: each post is saved all-or-nothing.
        # Give our unfinished posts back now, so another VM can take them at once
        try:
            back = author_db.requeue_own_processing(include_unowned=False)
            say(f"stopped. {back} unfinished posts are pending again for the other VMs.")
        except Exception as e:
            say(f"stopped. Could not give the unfinished posts back ({e}); they become "
                f"pending on the next start, or after {STUCK_AFTER} min on another VM.")
        sys.stdout.flush()
        usage.flush()
        os._exit(0)


if __name__ == "__main__":
    main()
