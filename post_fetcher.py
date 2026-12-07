"""Post fetcher: reads group/page feeds and queues posts in the database.

It does NOT fetch comments - run comment_fetcher.py in a separate terminal
for that. Used by the desktop app (facebook_ui.py).

Pacing: sources are worked 3 at a time and their posts saved together, then a
short pause; a longer pause after every 10 sources and after each full round.
Rounds repeat until every source is finished.
"""
import random
import time
import traceback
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
SOURCES_PER_BREAK = 10       # longer pause once this many sources were fetched
BREAK_PAUSE = (120, 180)     # seconds, after those
ROUND_PAUSE = (180, 300)     # seconds, after each full round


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
    a crash or database error never skips posts. Returns the number of new posts, None on failure."""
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
    log(f"📥 Saved {len(rows)} posts: {new} new, {len(rows) - new} already known")
    return new


def _pause(seconds, deadline, log):
    if deadline:
        seconds = min(seconds, max(0, deadline - time.time()))
    log(f"⏸️ Pausing {seconds:.0f}s" if seconds < 90 else f"⏸️ Pausing {seconds / 60:.1f} min")
    time.sleep(seconds)


def run(links, count=0, min_comments=0, resume=False, max_hours=0,
        cookies=None, group_doc_id=None, page_doc_id=None, log=print):
    """Queue posts from every link. count = posts per source (0 = until the
    feed ends). Returns a summary string."""
    deadline = time.time() + max_hours * 3600 if max_hours > 0 else None
    if deadline:
        log(f"⏱️ Time limit: {max_hours} h for all sources")

    sources = _resolve(links, cookies, group_doc_id, page_doc_id, resume, log)
    queued = 0
    since_break = 0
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
        queued += new or 0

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

        since_break += len(wave)
        round_over = not this_round
        if round_over:
            this_round, next_round = next_round, []
        if not this_round:
            break  # everything finished, nothing to wait for
        if round_over:
            since_break = 0
            _pause(random.uniform(*ROUND_PAUSE), deadline, log)
        elif since_break >= SOURCES_PER_BREAK:
            since_break = 0
            _pause(random.uniform(*BREAK_PAUSE), deadline, log)
        else:
            _pause(random.uniform(*WAVE_PAUSE), deadline, log)

    return (f"{queued} new posts queued from {len(sources)} source(s)"
            + (" - TIME LIMIT REACHED" if time_up else ""))
