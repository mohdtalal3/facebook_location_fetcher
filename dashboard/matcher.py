"""Match numeric author IDs against the client's two UID lists.

The lists stay files on this server (one numeric ID per line, never in git):
01 = fb_matched_uids.txt, 02 = fb_email_uids.txt.
authors.matched (01) and authors.matched2 (02): NULL = not checked yet,
TRUE = on the list, FALSE = not. Only profiles missing a result are read, so
each profile is checked once per list. pfbid rows are picked up after they
are converted to numeric IDs.

app.py runs this every 30 minutes. By hand:
    python3 matcher.py              check the new profiles now
    python3 matcher.py --recheck    new list file: check everyone again
"""
import os
import sys
import threading
import time
from array import array
from bisect import bisect_left
from datetime import datetime
from itertools import islice
from operator import gt

import db  # noqa: F401  (sets the path and patches author_db for this process)
import author_db

MATCH_FILE = os.getenv("MATCH_FILE") or os.path.join(db.PARENT_DIR, "fb_matched_uids.txt")
MATCH_FILE_2 = os.getenv("MATCH_FILE_2") or os.path.join(db.PARENT_DIR, "fb_email_uids.txt")
EVERY = 30 * 60   # seconds between rounds
BATCH = 5000      # profiles per database transaction

# must be the same condition as idx_authors_unchecked2 (setup_cron.py)
UNCHECKED = "(matched IS NULL OR matched2 IS NULL) AND LEFT(user_id, 5) <> 'pfbid'"

state = {"error": None, "last_run": None}  # shown on the Matches page
_cache = {}  # file path -> (mtime, sorted array)


def load_ids(path=MATCH_FILE):
    """A list as a sorted array (8 bytes per ID). Reloaded if the file changes."""
    mtime = os.path.getmtime(path)
    hit = _cache.get(path)
    if hit is None or hit[0] != mtime:
        with open(path, "rb") as f:
            ids = array("q", map(int, filter(bytes.strip, f)))
        if any(map(gt, ids, islice(ids, 1, None))):
            ids = array("q", sorted(ids))
        hit = _cache[path] = (mtime, ids)
    return hit[1]


def on_list(ids, user_id):
    if not user_id.isdecimal() or len(user_id) > 18:
        return False
    n = int(user_id)
    i = bisect_left(ids, n)
    return i < len(ids) and ids[i] == n


def _check_batch(ids1, ids2):
    def work(cur):
        # SKIP LOCKED: never wait on (or deadlock with) a scraper's write;
        # a skipped row is picked up next round
        cur.execute(f"SELECT user_id, matched IS NULL FROM authors WHERE {UNCHECKED} "
                    "LIMIT %s FOR UPDATE SKIP LOCKED", (BATCH,))
        rows = cur.fetchall()
        if not rows:
            return 0, 0, 0, 0
        users = [r[0] for r in rows]
        new = {r[0] for r in rows if r[1]}  # never checked against list 01 before
        hits1 = [u for u in users if on_list(ids1, u)]
        hits2 = [u for u in users if on_list(ids2, u)]
        # a result already saved for list 01 is kept
        cur.execute("UPDATE authors SET matched = COALESCE(matched, user_id = ANY(%s)), "
                    "matched2 = (user_id = ANY(%s)) WHERE user_id = ANY(%s)",
                    (hits1, hits2, users))
        n1 = sum(1 for u in hits1 if u in new)
        cur.execute("INSERT INTO match_log (run_at, checked, matched, matched2) "
                    "VALUES (%s, %s, %s, %s)",
                    (datetime.now().isoformat(timespec="seconds"), len(new), n1, len(hits2)))
        return len(users), n1, len(new), len(hits2)
    return author_db._transaction(work)


def run_once():
    """Check every unchecked numeric profile. Returns (checked, matched 01, matched 02)."""
    ids1, ids2 = load_ids(MATCH_FILE), load_ids(MATCH_FILE_2)
    checked = matched = matched2 = 0
    while True:
        n, hits, new, hits2 = _check_batch(ids1, ids2)
        checked += new
        matched += hits
        matched2 += hits2
        if n < BATCH:
            return checked, matched, matched2
        time.sleep(0.2)  # let page loads use the shared connection


def recheck():
    """Forget every result, so the next round checks all profiles again."""
    def work(cur):
        cur.execute("SET LOCAL statement_timeout = '10min'")
        cur.execute("UPDATE authors SET matched = NULL, matched2 = NULL "
                    "WHERE matched IS NOT NULL OR matched2 IS NOT NULL")
        cur.execute("DELETE FROM match_log")
    author_db._transaction(work)


def _round():
    try:
        checked, matched, matched2 = run_once()
        state.update(error=None, last_run=datetime.now().strftime("%d %b %H:%M"))
        print(f"matching: checked {checked:,} new profiles, {matched:,} on list 01, {matched2:,} on list 02")
    except FileNotFoundError:
        state["error"] = f"List file not found on this server: {MATCH_FILE} or {MATCH_FILE_2}"
        print(f"matching: {state['error']}")
    except Exception as e:  # tried again next round
        state["error"] = str(e)[:200]
        print(f"matching failed: {state['error']}")


def _loop():
    while True:
        _round()
        time.sleep(EVERY)


def start():
    threading.Thread(target=_loop, daemon=True).start()


if __name__ == "__main__":
    if "--recheck" in sys.argv:
        recheck()
        print("cleared all match results")
    _round()
    sys.exit(1 if state["error"] else 0)
