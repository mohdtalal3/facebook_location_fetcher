"""Queries for the client dashboard.

Reuses the scraper's author_db layer (same .env, same auto-healing
connection). The only thing the dashboard writes is the list matching
(matcher.py); everything here only reads.
"""
import os
import sys

DASH_DIR = os.path.dirname(os.path.abspath(__file__))
PARENT_DIR = os.path.dirname(DASH_DIR)
if PARENT_DIR not in sys.path:
    sys.path.insert(0, PARENT_DIR)

import author_db  # noqa: E402

# The dashboard never applies DDL (setup_cron.py does, run by hand). author_db re-runs
# schema.sql on every reconnect, and its ALTER TABLE statements take an
# ACCESS EXCLUSIVE lock on authors - against live scraper writes that
# stalls every query on the table. Skip schema init in this process.
author_db._init_schema = lambda: None

# Summary tables (brand_summary, source_summary) are kept fresh by
# pg_cron - job 'refresh-brand-summary' every 30 min, set up by
# setup_cron.py. The dashboard only READS them; there is no Python
# refresh path.


def _q(sql, params=None):
    # Run the SELECT and end its transaction immediately (psycopg2 keeps
    # one open after any statement - an idle-in-transaction session on a
    # shared database is bad hygiene and can hold back vacuum).
    with author_db._lock:
        rows = author_db.fetch_all(sql, params)
        if author_db._conn is not None:
            try:
                author_db._conn.commit()
            except Exception:
                pass
        return rows


def brand_stats():
    """Per-brand rows from brand_summary (kept fresh by pg_cron)."""
    rows = _q("""SELECT brand, authors, done, pending, no_location,
                        pfbid_failed, numeric_ids, sources, comments, likes
                 FROM brand_summary ORDER BY authors DESC""")
    return [{"brand": r[0], "authors": r[1], "done": r[2], "pending": r[3],
             "no_location": r[4], "pfbid_failed": r[5], "numeric_ids": r[6],
             "sources": r[7], "comments": r[8], "likes": r[9]} for r in rows]


def summarize(rows):
    """Totals across brand_summary rows (the selected brand, or all)."""
    return {
        "total": sum(r["authors"] for r in rows),
        "done": sum(r["done"] for r in rows),
        "pending": sum(r["pending"] for r in rows),
        "no_location": sum(r["no_location"] for r in rows),
        "pfbid_failed": sum(r["pfbid_failed"] for r in rows),
        "numeric_ids": sum(r["numeric_ids"] for r in rows),
        "comments": sum(r["comments"] for r in rows),
        "likes": sum(r["likes"] for r in rows),
    }


def brand_list():
    return [r[0] for r in _q(
        "SELECT DISTINCT LOWER(brand) FROM sources "
        "WHERE brand IS NOT NULL AND brand <> '' ORDER BY LOWER(brand)")]


def recent_sources(limit=None, brand=None):
    """All sources by author volume, from source_summary (precomputed)."""
    rows = _q("SELECT source_id, url, type, brand, authors FROM source_summary "
              "ORDER BY authors DESC")
    out = [r for r in rows if not brand or (r[3] or "").lower() == brand]
    return out[:limit] if limit else out


def new_authors(days, brand=None):
    """Distinct authors first seen within the last N days (first_seen is ISO text)."""
    from datetime import date, timedelta
    cutoff = (date.today() - timedelta(days=days)).isoformat()
    sql = ("SELECT COUNT(DISTINCT x.user_id) FROM author_sources x "
           "JOIN sources s ON s.source_id = x.source_id WHERE x.first_seen >= %s")
    params = [cutoff]
    if brand:
        sql += " AND LOWER(s.brand) = %s"
        params.append(brand)
    return _q(sql, params)[0][0]


SRC_URL_SQL = ("COALESCE(NULLIF(s.url, ''), CASE WHEN s.type = 'group' "
               "THEN 'https://www.facebook.com/groups/' || s.source_id "
               "ELSE 'https://www.facebook.com/' || s.source_id END)")


def export_count(brand=None):
    """Rows the export will contain (all numeric-ID authors, any status)."""
    if brand:
        return brand_export_count(brand)
    return _q("SELECT COUNT(*) FROM authors a WHERE LEFT(a.user_id, 5) <> 'pfbid'")[0][0]


def export_chunks(brand=None, chunk=10000):
    """Export population in pages, so 500k+ rows never sit in memory:
    all numeric-ID authors (pending included, no pfbids), ordered by
    comment_count DESC, user_id. Keyset pagination (no OFFSET scans).
    Yields (rows, sources_map, brands_map) per page; source URLs are
    fetched only for the user_ids on that page."""
    last = None  # (comment_count, user_id) of the previous page
    while True:
        where = ["LEFT(a.user_id, 5) <> 'pfbid'"]
        params = []
        if brand:
            where.append("a.user_id IN (SELECT x.user_id FROM author_sources x "
                         "JOIN sources s ON s.source_id = x.source_id "
                         "WHERE LOWER(s.brand) = %s)")
            params.append(brand)
        if last:
            where.append("(a.comment_count < %s OR "
                         "(a.comment_count = %s AND a.user_id > %s))")
            params += [last[0], last[0], last[1]]
        rows = _q(
            "SELECT a.user_id, a.first_name, a.last_name, a.gender, a.location, "
            "a.status, a.last_comment_date, a.comment_count, a.updated_at, a.like_count "
            "FROM authors a WHERE " + " AND ".join(where) +
            " ORDER BY a.comment_count DESC, a.user_id LIMIT %s",
            params + [chunk])
        if not rows:
            return
        squery = ("SELECT x.user_id, " + SRC_URL_SQL + ", s.brand "
                  "FROM author_sources x JOIN sources s ON s.source_id = x.source_id "
                  "WHERE x.user_id = ANY(%s)")
        sparams = [[r[0] for r in rows]]
        if brand:
            squery += " AND LOWER(s.brand) = %s"
            sparams.append(brand)
        sources_map, brands_map = {}, {}
        for uid, url, sbrand in _q(squery, sparams):
            sources_map.setdefault(uid, []).append(url)
            if sbrand:
                brands_map.setdefault(uid, set()).add(sbrand)
        yield rows, sources_map, brands_map
        if len(rows) < chunk:
            return
        last = (rows[-1][7], rows[-1][0])


def brand_export_count(brand):
    """Export row count for a brand (all its numeric IDs), from brand_summary."""
    rows = _q("SELECT numeric_ids FROM brand_summary WHERE brand = %s", (brand,))
    return rows[0][0] if rows else 0


def export_counts(brands):
    """{brand: export rows} for the Export page - one cheap summary read."""
    got = dict(_q("SELECT brand, numeric_ids FROM brand_summary"))
    return {b: got.get(b, 0) for b in brands}


def usage_rows(days):
    """[(vm, day, tool, bytes_down, bytes_up, requests)] for the last `days` days
    (1 = today only). Empty until a fetcher has saved its first usage."""
    try:
        return _q("SELECT vm, day, tool, bytes_down, bytes_up, requests FROM vm_usage "
                  "WHERE day > CURRENT_DATE - %s ORDER BY day DESC, vm, tool", (days,))
    except Exception:
        return []


def match_brands():
    """Per-brand match counts from brand_summary."""
    rows = _q("SELECT brand, numeric_ids, checked, matched, matched2 FROM brand_summary "
              "ORDER BY matched DESC")
    return [{"brand": r[0], "numeric_ids": r[1], "checked": r[2], "matched": r[3],
             "matched2": r[4]}
            for r in rows]


def match_sources(brand=None):
    """Sources ranked by matches, from source_summary."""
    rows = _q("SELECT url, brand, checked, matched, matched2 FROM source_summary "
              "WHERE checked > 0 ORDER BY matched DESC, checked")
    return [r for r in rows if not brand or (r[1] or "").lower() == brand]


def match_totals():
    """(checked, matched 01, matched 02) over all authors, each counted once."""
    return _q("SELECT COALESCE(SUM(checked), 0), COALESCE(SUM(matched), 0), "
              "COALESCE(SUM(matched2), 0) FROM match_log")[0]
