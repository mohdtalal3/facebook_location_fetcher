"""Quick test of the group / page feed scrapers: sources fetched in PARALLEL.

Reads posts only - nothing is written to the database and no resume cursor is
saved. Prints how many posts each source gave, how long it took and how many
times Facebook rate limited the feed.

    python3 test_feeds.py                       # 2 groups + 2 pages from the database
    python3 test_feeds.py --posts 20 --seconds 180
    python3 test_feeds.py --groups 1256170321999488 668881464321714 --pages 100044625150365
    python3 test_feeds.py --one-per-brand       # every brand at once, one source each
    python3 test_feeds.py --no-wait             # (default) rate limit = no pause
    python3 test_feeds.py --wait 2              # pause 2 min after a rate limit, like before

Uses the same proxy mode as the app without cookies (rotating proxy), the
DOC_GROUP / DOC_PAGE ids from .env and the current headers.
"""
import argparse
import contextlib
import io
import os
import sys
import threading
import time

from dotenv import load_dotenv

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
load_dotenv(os.path.join(HERE, ".env"))

import author_db  # noqa: E402
import group_post_scraper_v2 as groups  # noqa: E402
import post_scraper as pages  # noqa: E402
import proxy_utils  # noqa: E402
import run_log  # noqa: E402
import throttle  # noqa: E402


def pick_sources(brand, want_groups, want_pages):
    """Sources from the database when none were given."""
    rows = author_db.fetch_all(
        "SELECT type, source_id FROM sources WHERE brand ILIKE %s ORDER BY source_id",
        (brand,))
    g = [r[1] for r in rows if r[0] == "group"][:want_groups]
    p = [r[1] for r in rows if r[0] == "page"][:want_pages]
    return g, p


def one_per_brand():
    """One source for every brand; brands that have both kinds alternate
    between a group and a page, so both scrapers are used."""
    rows = author_db.fetch_all(
        "SELECT brand, type, source_id FROM sources "
        "WHERE brand IS NOT NULL AND brand <> '' ORDER BY brand, source_id")
    by_brand = {}
    for brand, kind, source_id in rows:
        by_brand.setdefault(brand, {}).setdefault(kind, []).append(source_id)
    picked, prefer_page = [], True
    for brand, kinds in by_brand.items():
        if "group" in kinds and "page" in kinds:
            kind, prefer_page = ("page" if prefer_page else "group"), not prefer_page
        else:
            kind = "page" if "page" in kinds else "group"
        picked.append((brand, kind, kinds[kind][0]))
    return picked


def main():
    ap = argparse.ArgumentParser(description="Parallel test of the feed scrapers")
    ap.add_argument("--groups", nargs="*", help="group ids (default: 2 from the database)")
    ap.add_argument("--pages", nargs="*", help="page ids (default: 2 from the database)")
    ap.add_argument("--one-per-brand", action="store_true",
                    help="one source of EVERY brand, all at once")
    ap.add_argument("--brand", default="ALDI", help="brand to take sources from")
    ap.add_argument("--posts", type=int, default=50, help="posts per source")
    ap.add_argument("--seconds", type=int, default=600, help="stop the test after this long")
    ap.add_argument("--wait", type=float, default=0,
                    help="minutes to pause after a rate limit (default 0 = none)")
    args = ap.parse_args()

    group_ids, page_ids = args.groups, args.pages
    labels = {}
    if args.one_per_brand:
        picked = one_per_brand()
        group_ids = [s for _, k, s in picked if k == "group"]
        page_ids = [s for _, k, s in picked if k == "page"]
        labels = {s: b for b, _, s in picked}
    elif group_ids is None or page_ids is None:
        db_groups, db_pages = pick_sources(args.brand, 2, 2)
        group_ids = db_groups if group_ids is None else group_ids
        page_ids = db_pages if page_ids is None else page_ids
    group_doc = os.getenv("DOC_GROUP", "").strip()
    page_doc = os.getenv("DOC_PAGE", "").strip()
    if not group_doc or not page_doc:
        sys.exit("DOC_GROUP / DOC_PAGE are missing in .env")

    with contextlib.redirect_stdout(io.StringIO()):  # the proxy mode prints a banner
        proxies = proxy_utils.select_proxy(False)
    groups.PROXIES = pages.PROXIES = proxies
    throttle.PAUSE_MINUTES["feed"] = args.wait

    hits = []  # when each rate limit happened
    real_log = run_log.log

    def log(message, *a, **k):
        if "RATE LIMIT hit" in str(message):
            hits.append(time.time())
        return real_log(message, *a, **k)
    run_log.log = log

    jobs = ([(f"group {i} {labels.get(i, '')}".strip(), groups.fetch_posts,
              {"group_id": i, "doc_id": group_doc}) for i in group_ids]
            + [(f"page  {i} {labels.get(i, '')}".strip(), pages.fetch_posts,
                {"user_id": i, "doc_id": page_doc}) for i in page_ids])
    if not jobs:
        sys.exit("No sources - give --groups / --pages or check the brand")

    got = {name: [] for name, _, _ in jobs}
    seconds = {}
    errors = {}
    started = time.time()

    def run(name, fetch, kwargs):
        begin = time.time()
        try:
            fetch(limit=args.posts, batch_size=10, cursor_out={},
                  on_batch_complete=lambda batch, total, limit: got[name].extend(batch),
                  **kwargs)
        except Exception as e:  # noqa: BLE001 - show it, keep the others going
            errors[name] = repr(e)[:100]
        seconds[name] = time.time() - begin

    print(f"{len(jobs)} sources in parallel, up to {args.posts} posts each, "
          f"rate-limit pause {args.wait:g} min, stops after {args.seconds}s", flush=True)
    threads = [threading.Thread(target=run, args=job, daemon=True) for job in jobs]
    for t in threads:
        t.start()
    while time.time() - started < args.seconds and any(t.is_alive() for t in threads):
        time.sleep(2)

    total_time = time.time() - started
    print(f"\nran {total_time:.0f}s" + ("  (cut off by --seconds)" if any(t.is_alive() for t in threads) else ""))
    for name in got:
        done = f"{seconds[name]:.0f}s" if name in seconds else "still running"
        print(f"  {name}: {len(got[name]):>3} posts  ({done})" + (f"  ERROR {errors[name]}" if name in errors else ""))
    total = sum(len(v) for v in got.values())
    print(f"  total: {total} posts, {total / total_time * 60:.0f} per minute")
    print(f"  rate limits: {len(hits)}"
          + (f" (at seconds {[int(h - started) for h in hits[:12]]})" if hits else ""))
    sys.stdout.flush()
    os._exit(0)  # threads may still be inside a request


if __name__ == "__main__":
    main()
