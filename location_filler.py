"""Background location filler.

The scraping pipeline saves authors (counts, names, gender) WITHOUT doing
any location lookups - that keeps scraping fast. This module runs as a
daemon thread that constantly works through the DB:

    numeric rows with location IS NULL -> mobile profile page (one request)
      found      -> done
      login wall -> stays 'pending' for the AdsPower filler (logged in)
      nothing    -> no_location

pfbid rows are NOT touched here (a logged-out lookup mostly fails on them);
the AdsPower filler (ads_power_filler.py) resolves them logged in.

Location states:
    NULL  - never attempted (filler will pick it up)
    ''    - attempted and failed (not retried automatically)
    text  - found

Run automatically as a daemon thread from the GUI/CLI, or standalone:
    python3 location_filler.py          # continuous
    python3 location_filler.py --once   # single pass
"""
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from fb_location import LoginWall, get_location_mobile
import author_db
import run_log

FILL_WORKERS = 10      # parallel lookups
BATCH_SIZE = 50        # profiles per batch
BATCH_PAUSE = (10, 20) # seconds to wait after each batch
PASS_INTERVAL = 20     # seconds between passes

_stop = threading.Event()


def _fill_numeric(uid):
    run_log.set_source("filler", "locations")  # route this worker's logs
    try:
        res = get_location_mobile(uid)
        loc = res.get("current_city") or res.get("hometown") or ""
    except LoginWall:
        author_db.mark_needs_login(uid)
        return
    except Exception:
        loc = ""
    author_db.set_location(uid, loc)
    if loc:
        run_log.log(f"🧰 Location set for {uid}: {loc}")


def fill_pending():
    """One pass over every numeric author without a location. Returns the count."""
    numerics = author_db.authors_pending_numeric()
    if not numerics:
        return 0
    run_log.log(f"🧰 Location filler: {len(numerics)} numeric row(s) pending")
    with ThreadPoolExecutor(max_workers=FILL_WORKERS) as pool:
        for i in range(0, len(numerics), BATCH_SIZE):
            list(pool.map(_fill_numeric, numerics[i:i + BATCH_SIZE]))
            if i + BATCH_SIZE < len(numerics):
                if _stop.wait(random.uniform(*BATCH_PAUSE)):
                    break  # stopped during the pause
    return len(numerics)


def start_background(interval=PASS_INTERVAL):
    """Start the daemon filler thread (runs until the process exits)."""
    def loop():
        run_log.set_source("filler", "locations")
        while not _stop.is_set():
            try:
                fill_pending()
            except Exception as e:
                run_log.log(f"🧰 Filler error: {e}")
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
