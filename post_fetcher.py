"""Post fetcher: reads group/page feeds and queues posts in the database.

It does NOT fetch comments - run comment_fetcher.py in a separate terminal
for that. Used by the desktop app (facebook_ui.py).

Pacing: sources are worked 3 at a time and their posts saved together, then a
short pause; a longer pause after each full round.
Rounds repeat until every source is finished.
"""
import os
import random
import time
import traceback
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import author_db
import cursor_store
import run_log
from group_post_scraper_v2 import fetch_posts as fetch_group_posts
from post_scraper import fetch_posts as fetch_page_posts
import group_post_scraper_v2
from main import extract_group_id_from_url, extract_user_id_from_url

WAVE_SIZE = 3        # sources fetching feeds in parallel
POSTS_PER_TURN = 5   # a turn ends after the feed page that reaches this many
WAVE_PAUSE = (30, 60)        # seconds, after each wave
ROUND_PAUSE = (60, 120)      # seconds, after each full round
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
        # register the source (and its brand) before any of its posts are queued
        author_db.upsert_source(source_id, "group" if group else "page", None,
                                url=url, brand=brand)
        if group:
            group_post_scraper_v2.HEADERS["referer"] = f"https://www.facebook.com/groups/{source_id}/"
        sources.append({"idx": idx, "id": source_id, "brand": brand, "url": url,
                        "type": "group_post" if group else "page_post",
                        "doc_id": group_doc_id if group else page_doc_id,
                        "resume_next": resume, "fetched": 0, "errors": 0})
        log(f"[Source {idx}] ✅ {brand or 'no brand'}: {'group' if group else 'page'} {source_id}")
    return sources


def _fetch_turn(src, min_comments, deadline, log):
    """Fetch the next few posts of one source. Nothing is saved here.
    Returns (posts, next_cursor), or None on error."""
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
    return posts, cursor_out.get("cursor")


def _save_wave(wave, results, log):
    """Save all the wave's posts in one insert, THEN move the feed cursors, so
    a crash or database error never skips posts.
    Returns {source_id: new posts}, None on failure."""
    rows = [(p.get("post_id"), src["type"], src["id"])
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
    total = sum(new.values())
    log(f"📥 Saved {len(rows)} posts: {total} new, {len(rows) - total} already known")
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


def run(links, count=0, min_comments=0, resume=False, max_hours=0,
        cookies=None, group_doc_id=None, page_doc_id=None, log=print):
    """Queue posts from every link. count = posts per source (0 = until the
    feed ends). Returns a summary string."""
    deadline = time.time() + max_hours * 3600 if max_hours > 0 else None
    if deadline:
        log(f"⏱️ Time limit: {max_hours} h for all sources")

    sources = _resolve(links, cookies, group_doc_id, page_doc_id, resume, log)
    queued = 0
    round_no, totals = 1, Counter()
    _rounds_log(f"===== Run started: {len(sources)} sources =====")
    this_round, next_round = list(sources), []
    time_up = False
    while this_round:
        if deadline and time.time() > deadline:
            time_up = True
            break

        wave, this_round = this_round[:WAVE_SIZE], this_round[WAVE_SIZE:]
        log(f"🌊 Sources {[s['idx'] for s in wave]} fetching posts...")
        with ThreadPoolExecutor(max_workers=len(wave)) as pool:
            results = list(pool.map(
                lambda s: _fetch_turn(s, min_comments, deadline, log), wave))

        new = _save_wave(wave, results, log)
        queued += sum(new.values()) if new is not None else 0

        for src, result in zip(wave, results):
            name = f"{src['brand'] or '-'} | {src['url']}"
            totals["sources"] += 1
            if result is None or new is None:
                totals["failed"] += 1
                _rounds_log(f"{name} | {'FETCH FAILED' if result is None else 'NOT SAVED'}")
                continue
            fetched, added = len(result[0]), new.get(str(src["id"]), 0)
            totals.update(fetched=fetched, new=added)
            _rounds_log(f"{name} | fetched {fetched} | new {added} | known {fetched - added}")

        for src, result in zip(wave, results):
            if result is None or new is None:
                src["errors"] += 1
                if src["errors"] >= 3:
                    log(f"[Source {src['idx']}] ❌ Dropped after 3 errors in a row")
                    continue
            else:
                src["errors"] = 0
                src["resume_next"] = True  # cursor saved - later turns resume
                src["fetched"] += len(result[0])
                if count > 0 and src["fetched"] >= count:
                    log(f"[Source {src['idx']}] ✓ Got {src['fetched']} posts - source complete")
                    continue
                if not result[0]:
                    log(f"[Source {src['idx']}] ✅ Feed exhausted - source complete")
                    continue
            next_round.append(src)

        round_over = not this_round
        if round_over:
            _round_total(round_no, totals, log)
            round_no, totals = round_no + 1, Counter()
            this_round, next_round = next_round, []
        if not this_round:
            break  # everything finished, nothing to wait for
        _pause(random.uniform(*(ROUND_PAUSE if round_over else WAVE_PAUSE)), deadline, log)

    if totals:
        _round_total(round_no, totals, log, " (stopped before the end)")
    return (f"{queued} new posts queued from {len(sources)} source(s)"
            + (" - TIME LIMIT REACHED" if time_up else ""))
