"""Match numeric author IDs against the client's UID list.

The list stays a file on this server (one numeric ID per line, never in git).
authors.matched: NULL = not checked yet, TRUE = on the list, FALSE = not.
Only unchecked numeric IDs are read, so each profile is checked once. pfbid
rows are picked up after they are converted to numeric IDs.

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
EVERY = 30 * 60   # seconds between rounds
BATCH = 5000      # profiles per database transaction

# must be the same condition as idx_authors_unchecked (setup_cron.py)
UNCHECKED = "matched IS NULL AND LEFT(user_id, 5) <> 'pfbid'"

state = {"error": None, "last_run": None}  # shown on the Matches page
_ids, _ids_mtime = None, None


def load_ids():
    """The list as a sorted array (8 bytes per ID). Reloaded if the file changes."""
    global _ids, _ids_mtime
    mtime = os.path.getmtime(MATCH_FILE)
    if _ids is None or mtime != _ids_mtime:
        with open(MATCH_FILE, "rb") as f:
            ids = array("q", map(int, filter(bytes.strip, f)))
        if any(map(gt, ids, islice(ids, 1, None))):
            ids = array("q", sorted(ids))
        _ids, _ids_mtime = ids, mtime
    return _ids


def on_list(ids, user_id):
    if not user_id.isdecimal() or len(user_id) > 18:
        return False
    n = int(user_id)
    i = bisect_left(ids, n)
    return i < len(ids) and ids[i] == n


def _check_batch(ids):
    def work(cur):
        # SKIP LOCKED: never wait on (or deadlock with) a scraper's write;
        # a skipped row is picked up next round
        cur.execute(f"SELECT user_id FROM authors WHERE {UNCHECKED} "
                    "LIMIT %s FOR UPDATE SKIP LOCKED", (BATCH,))
        users = [r[0] for r in cur.fetchall()]
        if not users:
            return 0, 0
        hits = [u for u in users if on_list(ids, u)]
        cur.execute("UPDATE authors SET matched = (user_id = ANY(%s)) "
                    "WHERE user_id = ANY(%s)", (hits, users))
        cur.execute("INSERT INTO match_log (run_at, checked, matched) VALUES (%s, %s, %s)",
                    (datetime.now().isoformat(timespec="seconds"), len(users), len(hits)))
        return len(users), len(hits)
    return author_db._transaction(work)


def run_once():
    """Check every unchecked numeric profile. Returns (checked, matched)."""
    ids = load_ids()
    checked = matched = 0
    while True:
        n, hits = _check_batch(ids)
        checked += n
        matched += hits
        if n < BATCH:
            return checked, matched
        time.sleep(0.2)  # let page loads use the shared connection


def recheck():
    """Forget every result, so the next round checks all profiles again."""
    def work(cur):
        cur.execute("SET LOCAL statement_timeout = '10min'")
        cur.execute("UPDATE authors SET matched = NULL WHERE matched IS NOT NULL")
        cur.execute("DELETE FROM match_log")
    author_db._transaction(work)


def _round():
    try:
        checked, matched = run_once()
        state.update(error=None, last_run=datetime.now().strftime("%d %b %H:%M"))
        print(f"matching: checked {checked:,} new profiles, {matched:,} on the list")
    except FileNotFoundError:
        state["error"] = f"List file not found on this server: {MATCH_FILE}"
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
