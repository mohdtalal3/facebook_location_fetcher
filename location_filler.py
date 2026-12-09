"""Background location filler (logged out).

The scraping pipeline saves authors (counts, names, gender) WITHOUT doing
any location lookups - that keeps scraping fast. This module works through
the numeric authors that were never looked up (location IS NULL):

    one request each: the mobile profile page
      location found -> done (+ the profile link)
      login wall     -> stays 'pending' for the AdsPower filler (logged in)
      nothing        -> no_location

pfbid rows are NOT touched here (a logged-out lookup mostly fails on them);
the AdsPower filler (ads_power_filler.py) resolves them logged in.

Like the AdsPower filler: FILL_WORKERS workers, each takes the next waiting
profile from a shared queue, looks it up one by one, saves its BATCH_SIZE
results in ONE database transaction, then pauses BATCH_PAUSE seconds.

Location states:
    NULL  - never attempted (filler will pick it up)
    ''    - attempted (no location, or login wall)
    text  - found

Run automatically as a daemon thread from the GUI/CLI, or standalone:
    python3 location_filler.py          # continuous
    python3 location_filler.py --once   # single pass
"""
import queue
import random
import threading
import time

from fb_location import LoginWall, get_location_mobile
import author_db
import run_log

FILL_WORKERS = 10      # parallel workers, one lookup each at a time
BATCH_SIZE = 50        # profiles a worker saves in one go
BATCH_PAUSE = (10, 20) # seconds a worker waits after each batch
PASS_INTERVAL = 20     # seconds between passes

_stop = threading.Event()


def _say(tag, msg):
    """Console line AND the filler's log file (logs/filler_locations.log)."""
    print(f"[{tag}] {msg}" if tag else msg, flush=True)
    run_log.log(msg)


def _lookup(uid):
    """One profile. Returns (outcome, location, profile_url) with outcome
    "found", "none" (no location) or "login" (needs the logged-in filler)."""
    try:
        res = get_location_mobile(uid)
    except LoginWall:
        return "login", "", None
    except Exception:
        return "none", "", None
    loc = res.get("current_city") or res.get("hometown") or ""
    return ("found" if loc else "none"), loc, res.get("profile_url")


def _push(buffer, tag, stats, lock):
    """Save one worker's batch in one transaction. On failure the profiles
    keep location NULL, so the next pass tries them again."""
    if not buffer:
        return
    try:
        author_db.save_lookups(buffer)
    except Exception as e:
        _say(tag, f"⚠️ DB write failed ({str(e)[:60]}) - {len(buffer)} profiles retried next pass")
        return
    got = {"found": 0, "none": 0, "login": 0}
    for _, outcome, _, _ in buffer:
        got[outcome] += 1
    with lock:
        for k, v in got.items():
            stats[k] += v
        stats["batches"] += 1
        done = stats["found"] + stats["none"] + stats["login"]
    _say(tag, f"  📦 batch saved: {got['found']} location, {got['none']} none, "
              f"{got['login']} need login ({done:,} of {stats['total']:,} done)")


def _worker(q, tag, stats, lock):
    run_log.set_source("filler", "locations")  # this thread's log file
    buffer = []
    try:
        while not _stop.is_set():
            try:
                uid = q.get_nowait()
            except queue.Empty:
                break
            outcome, loc, url = _lookup(uid)
            buffer.append((uid, outcome, loc, url))
            if len(buffer) >= BATCH_SIZE:
                _push(buffer, tag, stats, lock)
                buffer = []
                if not q.empty():
                    secs = random.uniform(*BATCH_PAUSE)
                    _say(tag, f"  ⏸️ batch pause {secs:.0f}s")
                    _stop.wait(secs)
    finally:
        _push(buffer, tag, stats, lock)  # whatever is left (also on Ctrl+C)


def fill_pending():
    """One pass over every numeric author without a location. Returns the count."""
    numerics = author_db.authors_pending_numeric()
    if not numerics:
        return 0
    run_log.set_source("filler", "locations")
    q = queue.Queue()
    for uid in numerics:
        q.put(uid)
    stats = {"found": 0, "none": 0, "login": 0, "batches": 0, "total": len(numerics)}
    lock = threading.Lock()
    _say(None, f"🧰 Location filler: {len(numerics):,} numeric profiles waiting, "
               f"{FILL_WORKERS} workers, batches of {BATCH_SIZE}")
    threads = [threading.Thread(target=_worker, args=(q, f"w{i + 1}", stats, lock),
                                daemon=True, name=f"filler-{i + 1}")
               for i in range(FILL_WORKERS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    _say(None, f"🧰 Pass finished: {stats['found']:,} location, {stats['none']:,} none, "
               f"{stats['login']:,} need login")
    return len(numerics)


def start_background(interval=PASS_INTERVAL):
    """Start the daemon filler thread (runs until the process exits)."""
    def loop():
        run_log.set_source("filler", "locations")
        while not _stop.is_set():
            try:
                fill_pending()
            except Exception as e:
                _say(None, f"🧰 Filler error: {e}")
            _stop.wait(interval)

    t = threading.Thread(target=loop, daemon=True, name="location-filler")
    t.start()
    return t


def stop():
    _stop.set()


if __name__ == "__main__":
    import sys
    if "--once" in sys.argv:
        fill_pending()
    else:
        print("Running location filler continuously (Ctrl+C to stop)...")
        start_background(interval=5)
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            stop()
