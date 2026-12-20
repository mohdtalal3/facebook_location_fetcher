"""Background location filler (logged out).

The scraping pipeline saves authors (counts, names, gender) WITHOUT doing
any location lookups - that keeps scraping fast. This module works through
the pfbid authors that were never looked up (location IS NULL):

    pfbid   - m.facebook.com gives the numeric id, even for walled profiles

Numeric ids are SKIPPED for now (INCLUDE_NUMERIC = False): the client wants
numeric ids first. Set it to True to also look up their location (one request:
the mobile profile page).

      location found -> done (+ the profile link)
      nothing public -> no_location
      login wall     -> login_wall (the numeric id is still saved)

Walled profiles can be done later, logged in:
    python3 fb_location_filler_cookie.py --walled
A network error saves nothing, so the profile is tried again next pass.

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
    python3 location_filler.py --limit 500   # only the first 500, then exit
"""
import queue
import random
import threading
import time

from fb_location import LoginWall, get_location_mobile, pfbid_lookup
import author_db
import run_log

INCLUDE_NUMERIC = False  # True = also look up the location of numeric ids
FILL_WORKERS = 30      # parallel workers, one lookup each at a time
BATCH_SIZE = 50        # profiles a worker saves in one go
BATCH_PAUSE = (10, 20) # seconds a worker waits after each batch
PASS_INTERVAL = 20     # seconds between passes

_stop = threading.Event()


def _say(tag, msg):
    """Console line AND the filler's log file (logs/filler_locations.log)."""
    print(f"[{tag}] {msg}" if tag else msg, flush=True)
    run_log.log(msg)


def _lookup(uid):
    """One profile. Returns (uid, outcome, location, profile_url, numeric_id)
    with outcome "found", "none" (no location) or "login" (walled), or None if
    the request failed (nothing is saved)."""
    pfbid = uid.startswith("pfbid")
    for attempt in (1, 2):
        try:
            res = pfbid_lookup(uid) if pfbid else get_location_mobile(uid)
        except LoginWall:
            return uid, "login", "", None, None
        except Exception as e:
            if attempt == 2:
                run_log.log(f"⚠️ {uid[:25]}: {run_log.mask(e)[:80]}")
                return None
            continue
        # a pfbid sent to login with no id: try once more from a fresh IP
        if not (pfbid and not res["id"] and attempt == 1):
            break
    loc = res.get("current_city") or res.get("hometown") or ""
    outcome = "found" if loc else "login" if res.get("walled") else "none"
    return uid, outcome, loc, res.get("profile_url"), res["id"] if pfbid else None


def _push(buffer, tag, stats, lock):
    """Save one worker's batch. On failure the profiles keep location NULL,
    so the next pass tries them again."""
    if not buffer:
        return
    status = {"found": "done", "none": "no_location", "login": "login_wall"}
    numerics = [r[:4] for r in buffer if not r[0].startswith("pfbid")]
    pfbids = [(uid, num, loc, status[o], url) for uid, o, loc, url, num in buffer
              if uid.startswith("pfbid")]
    try:
        author_db.save_lookups(numerics)
        author_db.save_pfbids(pfbids)
    except Exception as e:
        _say(tag, f"⚠️ DB write failed ({str(e)[:60]}) - {len(buffer)} profiles retried next pass")
        return
    got = {"found": 0, "none": 0, "login": 0}
    for row in buffer:
        got[row[1]] += 1
    resolved = sum(1 for r in pfbids if r[1])
    with lock:
        for k, v in got.items():
            stats[k] += v
        stats["resolved"] += resolved
        done = stats["found"] + stats["none"] + stats["login"]
    _say(tag, f"  📦 batch saved: {got['found']} location, {got['none']} none, "
              f"{got['login']} login wall, {resolved} pfbid resolved "
              f"({done:,} of {stats['total']:,} done)")


def _worker(q, tag, stats, lock):
    run_log.set_source("filler", "locations")  # this thread's log file
    buffer = []
    try:
        while not _stop.is_set():
            try:
                uid = q.get_nowait()
            except queue.Empty:
                break
            row = _lookup(uid)
            if row:
                buffer.append(row)
            if len(buffer) >= BATCH_SIZE:
                _push(buffer, tag, stats, lock)
                buffer = []
                if not q.empty():
                    secs = random.uniform(*BATCH_PAUSE)
                    _say(tag, f"  ⏸️ batch pause {secs:.0f}s")
                    _stop.wait(secs)
    finally:
        _push(buffer, tag, stats, lock)  # whatever is left (also on Ctrl+C)


def fill_pending(limit=None):
    """One pass over every pfbid author without a location, then numeric ones
    if INCLUDE_NUMERIC (only the first `limit` if given). Returns the count."""
    numerics = author_db.authors_pending_numeric() if INCLUDE_NUMERIC else []
    pfbids = author_db.authors_pending_pfbids()
    waiting = (pfbids + numerics)[:limit]
    if not waiting:
        return 0
    run_log.set_source("filler", "locations")
    q = queue.Queue()
    for uid in waiting:
        q.put(uid)
    stats = {"found": 0, "none": 0, "login": 0, "resolved": 0, "total": len(waiting)}
    lock = threading.Lock()
    _say(None, f"🧰 Location filler: {len(pfbids):,} pfbid and {len(numerics):,} numeric profiles waiting, "
               f"doing {len(waiting):,}, "
               f"{FILL_WORKERS} workers, batches of {BATCH_SIZE}")
    threads = [threading.Thread(target=_worker, args=(q, f"w{i + 1}", stats, lock),
                                daemon=True, name=f"filler-{i + 1}")
               for i in range(FILL_WORKERS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    _say(None, f"🧰 Pass finished: {stats['found']:,} location, {stats['none']:,} none, "
               f"{stats['login']:,} login wall, {stats['resolved']:,} pfbid resolved")
    return len(waiting)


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
    import usage
    usage.install("location_filler")
    import proxy_guard
    proxy_guard.install()
    if "--limit" in sys.argv:
        fill_pending(int(sys.argv[sys.argv.index("--limit") + 1]))
    elif "--once" in sys.argv:
        fill_pending()
    else:
        print("Running location filler continuously (Ctrl+C to stop)...")
        start_background(interval=5)
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            stop()
