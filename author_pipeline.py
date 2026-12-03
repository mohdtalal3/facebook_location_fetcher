"""Batch pipeline (Option 1): fetch comments for a batch of posts, aggregate
unique authors (user_id, first/last name, gender, comment count), enrich NEW
authors with their public profile location, and upsert everything into SQLite.

Full comment text is NOT saved anywhere - comments are only scraped to count
author activity.
"""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

from comment_scraper import fetch_comments, fetch_replies
from fb_location import get_location_about, resolve_pfbid
import author_db
import run_log

COMMENT_WORKERS = 15  # parallel posts whose comments are fetched at once
LOCATION_WORKERS = 10  # parallel /about lookups for new authors


def fetch_comments_for_post(post_id, cookies=None, enrich_authors=False):
    """Fetch all comments and replies for a given post_id."""
    import base64

    feedback_id = base64.b64encode(f"feedback:{post_id}".encode()).decode()
    run_log.log(f"  Fetching comments for post {post_id}...")

    all_data = []
    comments, post_info = fetch_comments(feedback_id, cookies=cookies)

    for c in comments:
        c["replies"] = fetch_replies(c, cookies=cookies)
        all_data.append({k: v for k, v in c.items() if not k.startswith("_")})

    if enrich_authors and all_data:
        try:
            from author_enrich import enrich_comments_with_authors
            enrich_comments_with_authors(all_data, cookies=cookies)
        except ImportError:
            pass

    run_log.log(f"  ✓ Found {len(all_data)} comments")
    return all_data, post_info


def _split_name(name):
    if not name:
        return None, None
    parts = name.strip().split(None, 1)
    return parts[0], (parts[1] if len(parts) > 1 else None)


def _count_author(counts, author_id, author_name, gender, created_time=None):
    if not author_id:
        return
    info = counts[author_id]
    if info["count"] == 0:  # first sighting in this batch
        first, last = _split_name(author_name)
        info["first_name"] = first
        info["last_name"] = last
        info["gender"] = (gender or "").lower() or None
    info["count"] += 1
    # track the LATEST comment date seen for this author
    if created_time:
        ts = int(created_time)
        if ts > info.get("last_comment_ts", 0):
            info["last_comment_ts"] = ts


def _save_counts(counts, cookies=None):
    """Save author counts to the DB without any location work.

    pfbid keys with a REMEMBERED numeric mapping are re-keyed instantly
    (no request, no pending row). Unknown pfbids are saved as pending
    rows for the background filler, which also fills the mapping.
    """
    counts = dict(counts)
    for uid in [u for u in counts if str(u).startswith("pfbid")]:
        numeric = author_db.get_numeric_for(uid)
        if numeric:
            info = counts.pop(uid)
            if numeric in counts:
                counts[numeric]["count"] += info["count"]
            else:
                counts[numeric] = info
    author_db.upsert_author_counts(counts)
    return counts


def _aggregate(comments):
    """Count authors (comments + replies) from a list of fetched comments,
    tracking each author's latest comment timestamp."""
    counts = defaultdict(lambda: {"first_name": None, "last_name": None, "gender": None,
                                  "count": 0, "last_comment_ts": 0})
    for c in comments:
        _count_author(counts, c.get("author_id"), c.get("author"), c.get("gender"), c.get("created_time"))
        for r in c.get("replies", []):
            _count_author(counts, r.get("author_id"), r.get("author"), r.get("gender"), r.get("created_time"))
    return counts


def record_authors(comments, cookies=None):
    """Aggregate + save authors from an already-fetched comment list."""
    counts = _aggregate(comments)
    if not counts:
        run_log.log("  (no authors found)")
        return
    saved = _save_counts(counts, cookies)
    run_log.log(f"  ✅ {len(saved)} unique authors saved to {author_db.DB_PATH} "
                f"(locations filled by background thread)")


def _process_single_post(post, post_type, cookies):
    """Fetch + count one post's comments. Returns a counts dict (thread-safe:
    only reads the DB and returns local data)."""
    post_id = post.get("post_id")
    if not post_id:
        run_log.log("  ⚠️ Skipping post with no ID")
        return {}

    if author_db.is_post_scraped(post_id):
        run_log.log(f"  ⏭️ Post {post_id} already in DB, skipping")
        return {}

    try:
        comments, _ = fetch_comments_for_post(post_id, cookies=cookies)
    except Exception as e:
        run_log.log(f"  ❌ Error fetching comments for {post_id}: {e}")
        return {}

    counts = _aggregate(comments)
    author_db.mark_post_scraped(post_id, post_type)
    total = sum(v["count"] for v in counts.values())
    run_log.log(f"  ✓ Post {post_id}: {total} comments from {len(counts)} authors")
    return counts


def process_single_post_saved(post, post_type, cookies=None, source_id=None, source_name=None, brand=None, source_url=None):
    """Fetch one post's comments, count authors, save to DB immediately.

    Used by the parallel multi-group consumer pool, where each post is
    processed independently (no batch aggregation needed since location
    lookups happen in the background filler).

    source_id/source_name: the group/page this post came from - recorded
    in the source-tracking tables when provided. brand: optional client
    brand tag for per-brand exports."""
    counts = _process_single_post(post, post_type, cookies)
    if counts:
        author_db.upsert_author_counts(counts)
        if source_id:
            author_db.upsert_source(source_id, post_type.replace("_post", ""), source_name,
                                    url=source_url, brand=brand)
            author_db.record_author_sources(counts, source_id)
    return counts


def process_post_batch(batch_posts, post_type, cookies=None, source_id=None, source_name=None, brand=None):
    """Process one batch of posts: fetch comments (COMMENT_WORKERS posts in
    parallel), count authors, save to DB.

    Designed to be used as the on_batch_complete callback of
    post_scraper.fetch_posts / group_post_scraper_v2.fetch_posts.
    """
    run_log.log(f"\n{'='*60}\n📦 Processing batch of {len(batch_posts)} posts "
          f"({COMMENT_WORKERS} parallel workers)\n{'='*60}")

    merged = {}
    with ThreadPoolExecutor(max_workers=COMMENT_WORKERS) as pool:
        results = pool.map(lambda p: _process_single_post(p, post_type, cookies), batch_posts)
        for counts in results:
            for uid, info in counts.items():
                if uid in merged:
                    merged[uid]["count"] += info["count"]
                else:
                    merged[uid] = dict(info)

    if not merged:
        run_log.log("\n📦 Batch complete (no new authors)")
        return

    saved = _save_counts(merged, cookies)

    if source_id:
        author_db.upsert_source(source_id, post_type.replace("_post", ""), source_name,
                                brand=brand)
        author_db.record_author_sources(merged, source_id)

    total_comments = sum(v["count"] for v in saved.values())
    run_log.log(f"\n✅ Batch done: {len(saved)} unique authors, {total_comments} comments. "
          f"Total authors in DB: {author_db.author_count()}")
