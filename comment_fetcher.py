"""Comment fetcher: works off the posts queued by the post fetcher.

    python comment_fetcher.py                 # runs until Ctrl+C
    python comment_fetcher.py --workers 20    # more posts at once
    python comment_fetcher.py --once          # exit when nothing is pending
    python comment_fetcher.py --retry-failed  # try failed posts again first

Run only ONE copy; use --workers to go faster. Per-source details go to
logs/<type>_<source id>.log, the terminal shows progress.
"""
import argparse
import os
import sys
import time
import traceback
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

import psycopg2

import author_db
import run_log
from author_pipeline import COMMENT_WORKERS, _aggregate, fetch_comments_for_post

BATCH_SIZE = 100       # posts taken from the database at once, kept in memory
CHECK_GAP = 10         # at least this many seconds between two takes
EMPTY_WAIT = 60        # seconds before looking again when nothing was pending
ERROR_SLEEP = 10       # seconds before retrying after an error
PROGRESS_EVERY = 30    # seconds between progress lines
FAILS_IN_A_ROW = 20    # this many failures in a row = proxy/block problem
FAIL_PAUSE = 120       # seconds to cool down then
LOCK_KEY = 726001      # advisory lock: one comment fetcher at a time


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
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        if not cur.fetchone()[0]:
            sys.exit("Another comment fetcher is already running. Use --workers "
                     "on that one instead of starting a second copy.")
    return conn


def run(workers, once=False):
    done = failed = comments = fails_in_a_row = 0
    last_report = time.time()
    idle = False
    next_check = 0.0
    buffer = deque()  # claimed posts waiting for a free worker
    in_flight = set()
    pool = ThreadPoolExecutor(max_workers=workers)

    while True:
        try:
            # refill only when the batch is used up and a worker has nothing to do
            drained = not buffer and len(in_flight) < workers
            if drained and (time.time() >= next_check or (once and not in_flight)):
                buffer.extend(author_db.claim_posts(BATCH_SIZE))
                next_check = time.time() + (CHECK_GAP if buffer else EMPTY_WAIT)
            while buffer and len(in_flight) < workers:
                in_flight.add(pool.submit(process, *buffer.popleft()))

            if not in_flight:
                if not idle:
                    say(f"nothing pending ({done} done, {failed} failed)"
                        + ("" if once else " - waiting for new posts"))
                    idle = True
                if once:
                    break
                time.sleep(max(0.0, next_check - time.time()))
                continue
            idle = False

            finished, in_flight = wait(in_flight, timeout=1, return_when=FIRST_COMPLETED)
            for future in finished:
                result = future.result()
                if result is None or result == GAVE_UP:
                    fails_in_a_row += 1
                    if result == GAVE_UP:
                        failed += 1
                else:
                    done += 1
                    comments += result
                    fails_in_a_row = 0

            if time.time() - last_report >= PROGRESS_EVERY:
                say(f"{done} posts done, {comments} comments, {failed} failed, "
                    f"{author_db.queue_size() + len(buffer)} waiting")
                last_report = time.time()

            if fails_in_a_row >= FAILS_IN_A_ROW:
                say(f"{fails_in_a_row} failures in a row - pausing {FAIL_PAUSE}s "
                    f"(check the proxy / logs)")
                time.sleep(FAIL_PAUSE)
                fails_in_a_row = 0
        except Exception as e:
            say(f"error: {e} - retrying in {ERROR_SLEEP}s")
            run_log.log(traceback.format_exc())
            time.sleep(ERROR_SLEEP)

    pool.shutdown()
    say(f"finished: {done} posts done, {comments} comments, "
        f"{author_db.queue_size(author_db.FAILED)} posts marked failed")


def main():
    parser = argparse.ArgumentParser(description="Fetch comments for queued posts")
    parser.add_argument("--workers", type=int, default=COMMENT_WORKERS,
                        help=f"posts processed at once (default {COMMENT_WORKERS})")
    parser.add_argument("--once", action="store_true", help="exit when nothing is pending")
    parser.add_argument("--retry-failed", action="store_true", help="retry failed posts")
    args = parser.parse_args()

    run_log.set_source("comment", "fetcher")
    lock = only_one_copy()  # noqa: F841 - must stay referenced
    returned = author_db.requeue_posts(author_db.PROCESSING)
    if returned:
        say(f"{returned} unfinished posts from last time are pending again")
    if args.retry_failed:
        say(f"{author_db.requeue_posts(author_db.FAILED)} failed posts will be retried")
    say(f"started with {args.workers} workers, {author_db.queue_size()} posts waiting. "
        f"Ctrl+C to stop.")

    try:
        run(max(1, args.workers), once=args.once)
    except KeyboardInterrupt:
        # don't wait for the running requests: each post is saved all-or-nothing
        say("stopped. Unfinished posts become pending again on the next start.")
        os._exit(0)


if __name__ == "__main__":
    main()
