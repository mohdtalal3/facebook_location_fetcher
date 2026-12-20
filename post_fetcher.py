"""Post fetcher: reads group/page feeds and queues posts in the database.

It does NOT fetch comments - run comment_fetcher.py in a separate terminal
for that. Used by the desktop app (facebook_ui.py) and from the terminal:

    python post_fetcher.py                    # every saved brand
    python post_fetcher.py --brand Aldi       # one brand
    python post_fetcher.py --count 50         # stop each source after 50 posts
    python post_fetcher.py --resume           # continue from the saved cursors
    python post_fetcher.py --max-hours 2      # stop after 2 hours

Pacing: every brand runs at the same time, in its own thread. Inside a brand the
sources go one after another: a turn reads a few posts (about 2 feed pages) of
one source, saves them, waits SOURCE_PAUSE seconds, then the brand's next
source. A brand repeats its sources until every one of them is finished.
"""
import os
import threading
import time
import traceback
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import author_db
import cursor_store
import proxy_guard
import run_log
import usage
from group_post_scraper_v2 import fetch_posts as fetch_group_posts
from post_scraper import fetch_posts as fetch_page_posts
from main import extract_group_id_from_url, extract_user_id_from_url

POSTS_PER_TURN = 5   # a turn ends after the feed page that reaches this many (3 per page)
SOURCE_PAUSE = 10    # seconds a brand waits after each source's turn
ROUNDS_LOG = os.path.join("logs", "rounds.log")  # one overview for all sources


def _rounds_log(line):
    os.makedirs(os.path.dirname(ROUNDS_LOG), exist_ok=True)
    with open(ROUNDS_LOG, "a", encoding="utf-8") as f:
        f.write(f"{time.strftime('%Y-%m-%d %H:%M:%S')} | {line}\n")


def _is_group(url):
    return "/groups/" in url or "group" in url.lower()


def _resolve(links, cookies, group_doc_id, page_doc_id, resume, log):
    """links: [(brand, url, known_source_id_or_None)] -> source dicts."""
    sources = []
    for idx, (brand, url, source_id) in enumerate(links, 1):
        group = _is_group(url)
        if not source_id:
            extract = extract_group_id_from_url if group else extract_user_id_from_url
            source_id = extract(url, cookies=cookies)
            if not source_id:
                log(f"[Source {idx}] ❌ Could not extract ID from {url}")
                continue
            author_db.set_saved_source_id(url, source_id)  # no-op for unsaved links
        sources.append({"idx": idx, "id": source_id, "brand": brand, "url": url,
                        "type": "group_post" if group else "page_post",
                        "doc_id": group_doc_id if group else page_doc_id,
                        "resume_next": resume, "fetched": 0, "errors": 0})
        log(f"[Source {idx}] ✅ {brand or 'no brand'}: {'group' if group else 'page'} {source_id}")
    # register the sources (and their brands) before any of their posts are queued
    author_db.upsert_sources([(s["id"], "group" if s["type"] == "group_post" else "page",
                               None, s["url"], s["brand"]) for s in sources])
    return sources


def _fetch_turn(src, min_comments, deadline, log):
    """Fetch the next few posts of one source. Nothing is saved here.
    Returns (posts, next_cursor, rate_limited), or None on error."""
    run_log.set_source(src["type"], src["id"])
    cursor_out = {}
    try:
        kwargs = {"batch_size": POSTS_PER_TURN, "resume": src["resume_next"],
                  "deadline": deadline, "doc_id": src["doc_id"], "cursor_out": cursor_out}
        if src["type"] == "group_post":
            posts = fetch_group_posts(POSTS_PER_TURN, min_comments, group_id=src["id"], **kwargs)
        else:
            posts = fetch_page_posts(POSTS_PER_TURN, min_comments, user_id=src["id"], **kwargs)
    except Exception as e:
        log(f"[Source {src['idx']}] ❌ Fetch error: {e}")
        run_log.log(f"❌ Fetch error: {e}\n{traceback.format_exc()}")
        return None
    return posts, cursor_out.get("cursor"), bool(cursor_out.get("rate_limited"))


def _save_wave(wave, results, log):
    """Save all the wave's posts in one insert, THEN move the feed cursors, so
    a crash or database error never skips posts.
    Returns {source_id: new posts}, None on failure."""
    rows = [(p.get("post_id"), src["type"], src["id"], p.get("feedback_id"))
            for src, result in zip(wave, results) if result for p in result[0]]
    try:
        new = author_db.queue_posts(rows)
    except Exception as e:
        log(f"❌ Could not save {len(rows)} posts, will fetch them again: {e}")
        run_log.log(f"❌ Save error: {e}\n{traceback.format_exc()}")
        return None
    for src, result in zip(wave, results):
        if result and result[1]:
            kind = "group" if src["type"] == "group_post" else "page"
            cursor_store.save_cursor(kind, src["id"], result[1])
    return new


def _pause(seconds, deadline, log):
    if deadline:
        seconds = min(seconds, max(0, deadline - time.time()))
    log(f"⏸️ Pausing {seconds:.0f}s" if seconds < 90 else f"⏸️ Pausing {seconds / 60:.1f} min")
    time.sleep(seconds)


def _round_total(number, totals, log, note=""):
    line = (f"ROUND {number} TOTAL{note}: {totals['sources']} sources, fetched {totals['fetched']}, "
            f"new {totals['new']}, already known {totals['fetched'] - totals['new']}, "
            f"failed {totals['failed']}")
    _rounds_log(line)
    log(f"📊 {line}")


def _brand_worker(brand, sources, count, min_comments, deadline, totals, lock, log):
    """One brand's sources, one after another, again and again until each is
    finished. Runs in its own thread next to the other brands."""
    pending, round_no = list(sources), 1
    queued = 0
    while pending:
        still = []
        for src in pending:
            if deadline and time.time() > deadline:
                return queued, True
            result = _fetch_turn(src, min_comments, deadline, log)
            new = _save_wave([src], [result], log) if result is not None else None
            name = f"{src['brand'] or '-'} | {src['url']}"
            with lock:
                totals["sources"] += 1
                if result is None or new is None:
                    totals["failed"] += 1
                    _rounds_log(f"{name} | {'FETCH FAILED' if result is None else 'NOT SAVED'}")
                else:
                    fetched, added = len(result[0]), new.get(str(src["id"]), 0)
                    totals.update(fetched=fetched, new=added)
                    totals[(brand, "fetched")] += fetched
                    totals[(brand, "new")] += added
                    totals[(brand, "turns")] += 1
                    _rounds_log(f"{name} | fetched {fetched} | new {added} | known {fetched - added}")
                    kind = "group" if src["type"] == "group_post" else "page"
                    log(f"🏷️ {brand} | {kind} {src['url'].replace('https://www.facebook.com/', '').replace('groups/', '')} | "
                        f"fetched {fetched} | new {added} | already known {fetched - added} | "
                        f"source total {src['fetched'] + fetched}")
            if result is not None and new is not None and result[2] and not result[0]:
                # rate limited the whole turn: not an error and not finished - the
                # source simply comes round again on the brand's next pass
                log(f"[Source {src['idx']}] ⏭️ Rate limited - skipped for now, tried again next turn")
                still.append(src)
                _pause(SOURCE_PAUSE, deadline, log)
                continue
            if result is None or new is None:
                src["errors"] += 1
                if src["errors"] >= 3:
                    log(f"[Source {src['idx']}] ❌ Dropped after 3 errors in a row")
                    continue
            else:
                queued += sum(new.values())
                src["errors"] = 0
                src["resume_next"] = True  # cursor saved - later turns resume
                src["fetched"] += len(result[0])
                if count > 0 and src["fetched"] >= count:
                    log(f"[Source {src['idx']}] ✓ Got {src['fetched']} posts - source complete")
                    continue
                if not result[0]:
                    log(f"[Source {src['idx']}] ✅ Feed exhausted - source complete")
                    continue
            still.append(src)
            _pause(SOURCE_PAUSE, deadline, log)
        pending, round_no = still, round_no + 1
    return queued, False


def run(links, count=0, min_comments=0, resume=False, max_hours=0,
        cookies=None, group_doc_id=None, page_doc_id=None, log=print):
    """Queue posts from every link. All brands run at the same time; one
    brand's sources go one after another. count = posts per source (0 = until
    the feed ends). Returns a summary string."""
    deadline = time.time() + max_hours * 3600 if max_hours > 0 else None
    if deadline:
        log(f"⏱️ Time limit: {max_hours} h for all sources")

    sources = _resolve(links, cookies, group_doc_id, page_doc_id, resume, log)
    by_brand = {}
    for src in sources:
        by_brand.setdefault(src["brand"] or "-", []).append(src)
    _rounds_log(f"===== Run started: {len(sources)} sources, {len(by_brand)} brand(s) at once =====")
    log(f"🏷️ {len(by_brand)} brand(s) fetching at the same time: {', '.join(by_brand)}")

    totals, lock = Counter(), threading.Lock()
    queued, time_up = 0, False
    if by_brand:
        with ThreadPoolExecutor(max_workers=len(by_brand)) as pool:
            futures = [pool.submit(_brand_worker, brand, srcs, count, min_comments,
                                   deadline, totals, lock, log)
                       for brand, srcs in by_brand.items()]
            for f in futures:
                got, stopped = f.result()
                queued += got
                time_up = time_up or stopped
    _round_total(1, totals, log, " (all turns)")
    for brand in by_brand:
        got, new = totals[(brand, "fetched")], totals[(brand, "new")]
        log(f"   {brand}: {len(by_brand[brand])} sources, fetched {got}, new {new}, "
            f"already known {got - new}")
    return (f"{queued} new posts queued from {len(sources)} source(s)"
            + (" - TIME LIMIT REACHED" if time_up else ""))


def main():
    import argparse
    import contextlib
    import io
    import sys

    from dotenv import load_dotenv

    import group_post_scraper_v2
    import post_scraper
    from proxy_utils import select_proxy

    load_dotenv(".env")
    parser = argparse.ArgumentParser(description="Queue posts from the saved brands' groups and pages")
    parser.add_argument("--brand", help="only this brand (default: all saved brands)")
    parser.add_argument("--count", type=int, default=0,
                        help="posts per source, 0 = until its feed ends (default 0)")
    parser.add_argument("--min-comments", type=int, default=0, help="skip posts with fewer comments")
    parser.add_argument("--resume", action="store_true", help="continue from the saved cursors")
    parser.add_argument("--max-hours", type=float, default=0, help="stop after this many hours (0 = no limit)")
    args = parser.parse_args()

    group_doc = os.getenv("DOC_GROUP", "").strip()
    page_doc = os.getenv("DOC_PAGE", "").strip()
    if not group_doc or not page_doc:
        sys.exit("DOC_GROUP and DOC_PAGE are missing in .env")

    links = author_db.saved_links(args.brand) if args.brand else author_db.saved_links()
    if args.brand and not links:  # same name, any capitalisation
        links = [r for r in author_db.saved_links() if (r[0] or "").lower() == args.brand.lower()]
    if not links:
        sys.exit("No saved links" + (f" for brand '{args.brand}'" if args.brand else "")
                 + " - add them in the app first")

    with contextlib.redirect_stdout(io.StringIO()):  # the proxy mode prints a banner
        proxies = select_proxy(False)
    group_post_scraper_v2.PROXIES = post_scraper.PROXIES = proxies

    def log(message):
        print(f"{time.strftime('%H:%M:%S')} | {run_log.mask(str(message))}", flush=True)

    run_log.set_source("post", "fetcher")
    usage.install("post_fetcher")
    proxy_guard.install()
    log(f"{len(links)} links, {'resuming' if args.resume else 'from the newest posts'}, "
        f"{args.count or 'all'} posts per source. Ctrl+C to stop.")
    try:
        summary = run(links, count=args.count, min_comments=args.min_comments,
                      resume=args.resume, max_hours=args.max_hours, cookies=None,
                      group_doc_id=group_doc, page_doc_id=page_doc, log=log)
    except KeyboardInterrupt:
        log("stopped. Cursors of finished turns are saved.")
        sys.stdout.flush()
        usage.flush()
        os._exit(0)
    log(summary)


if __name__ == "__main__":
    main()
