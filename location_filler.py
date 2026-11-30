"""Background location filler.

The scraping pipeline saves authors (counts, names, gender) WITHOUT doing
any location lookups - that keeps scraping fast. This module runs as a
daemon thread that constantly works through the DB:

    1. pfbid-keyed rows   -> resolve to numeric id via m.facebook.com
                             (merges the row into its numeric id, picks up
                             the location from the same page when present)
    2. numeric rows with location IS NULL -> desktop /about lookup

Location states:
    NULL  - never attempted (filler will pick it up)
    ''    - attempted and failed (not retried automatically)
    text  - found

Run automatically as a daemon thread from the GUI/CLI, or standalone:
    python3 location_filler.py          # continuous
    python3 location_filler.py --once   # single pass
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from fb_location import get_location_about, resolve_pfbid
import author_db
import run_log

FILL_WORKERS = 5       # parallel lookups within a pass
PASS_INTERVAL = 20     # seconds between passes

_stop = threading.Event()


def _resolve_pfbid_row(pfbid):
    run_log.set_source("filler", "locations")  # route this worker's logs

    # Already know this pfbid's numeric id? Merge directly, zero requests.
    known = author_db.get_numeric_for(pfbid)
    if known:
        author_db.merge_author(pfbid, known)
        run_log.log(f"🧰 Mapped {pfbid[:25]}... -> {known} (no request needed)")
        return

    # single attempt - no retries; failures are marked '' and never rechecked
    try:
        res = resolve_pfbid(pfbid)
        numeric = res.get("id")
        loc = res.get("current_city") or res.get("hometown") or ""
        if numeric and numeric != pfbid:
            author_db.save_mapping(pfbid, numeric)   # remember forever
            author_db.merge_author(pfbid, numeric, loc or None)
            extra = f" | {loc}" if loc else ""
            run_log.log(f"🧰 Resolved {pfbid[:25]}... -> {numeric}{extra}")
        else:
            # page rendered but no numeric id anywhere - keep pfbid key
            author_db.set_location(pfbid, loc)
    except Exception:
        author_db.set_location(pfbid, "")
        run_log.log(f"🧰 pfbid resolve failed: {pfbid[:25]}...")


def _fill_numeric(uid):
    run_log.set_source("filler", "locations")  # route this worker's logs
    try:
        res = get_location_about(uid)
        loc = res.get("current_city") or res.get("hometown") or ""
    except Exception:
        loc = ""
    author_db.set_location(uid, loc)
    if loc:
        run_log.log(f"🧰 Location set for {uid}: {loc}")


def fill_pending():
    """One pass over everything pending. Returns number of rows handled."""
    pfbids = author_db.authors_pending_pfbids()
    numerics = author_db.authors_pending_numeric()
    if not pfbids and not numerics:
        return 0
    run_log.log(f"🧰 Location filler: {len(pfbids)} pfbid row(s), "
                f"{len(numerics)} numeric row(s) pending")
    with ThreadPoolExecutor(max_workers=FILL_WORKERS) as pool:
        list(pool.map(_resolve_pfbid_row, pfbids))
        list(pool.map(_fill_numeric, numerics))
    return len(pfbids) + len(numerics)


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
