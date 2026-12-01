"""Supabase/Postgres storage for scraped Facebook authors.

All VMs share ONE central database (connection string in .env:
DB_CONNECTION=postgresql://...). Same function signatures as the
previous SQLite layer - the rest of the pipeline is unchanged.

Dialect notes (SQLite -> Postgres):
    GLOB 'pfbid*'              -> LIKE 'pfbid%'
    INSERT OR IGNORE/REPLACE   -> ON CONFLICT DO NOTHING/UPDATE
    MAX(a, b) scalar           -> GREATEST(a, b)
    PRAGMA migrations          -> CREATE TABLE IF NOT EXISTS + ADD COLUMN IF NOT EXISTS
"""
import os
import threading
import time
from datetime import datetime

from dotenv import load_dotenv
load_dotenv()

import psycopg2
import psycopg2.extras

DB_CONNECTION = os.getenv("DB_CONNECTION", "").strip()

_conn = None
_last_use = 0.0
_lock = threading.RLock()


def _connect():
    global _conn
    if not DB_CONNECTION:
        raise RuntimeError(
            "DB_CONNECTION missing in .env - cannot reach Supabase/Postgres")
    _conn = psycopg2.connect(DB_CONNECTION, connect_timeout=15)


def _get_conn():
    """Shared connection; pings and reconnects if it went stale (VM sleep)."""
    global _conn, _last_use
    with _lock:
        if _conn is not None and time.time() - _last_use > 60:
            try:
                cur = _conn.cursor()
                cur.execute("SELECT 1")
                cur.close()
            except Exception:
                try:
                    _conn.close()
                except Exception:
                    pass
                _conn = None
        if _conn is None:
            _connect()
            _init_schema()
        _last_use = time.time()
        return _conn


def _init_schema():
    with _conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS authors (
                user_id       TEXT PRIMARY KEY,
                first_name    TEXT,
                last_name     TEXT,
                gender        TEXT,
                location      TEXT,
                status        TEXT,
                last_comment_date TEXT,
                comment_count INTEGER NOT NULL DEFAULT 0,
                updated_at    TEXT
            );
            CREATE TABLE IF NOT EXISTS scraped_posts (
                post_id    TEXT PRIMARY KEY,
                post_type  TEXT,
                scraped_at TEXT
            );
            CREATE TABLE IF NOT EXISTS pfbid_map (
                pfbid      TEXT PRIMARY KEY,
                numeric_id TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sources (
                source_id TEXT PRIMARY KEY,
                type      TEXT,
                name      TEXT,
                url       TEXT,
                brand     TEXT
            );
            CREATE TABLE IF NOT EXISTS author_sources (
                user_id    TEXT,
                source_id  TEXT,
                first_seen TEXT,
                last_seen  TEXT,
                sightings  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (user_id, source_id)
            );
            CREATE TABLE IF NOT EXISTS cursors (
                source_type TEXT,
                source_id   TEXT,
                cursor      TEXT,
                PRIMARY KEY (source_type, source_id)
            );
            CREATE INDEX IF NOT EXISTS idx_authors_pending_location
                ON authors(user_id) WHERE location IS NULL;
            CREATE INDEX IF NOT EXISTS idx_author_sources_source
                ON author_sources(source_id);
            CREATE INDEX IF NOT EXISTS idx_sources_brand
                ON sources(brand);
        """)
        # columns for pre-existing partial tables
        cur.execute("ALTER TABLE authors ADD COLUMN IF NOT EXISTS status TEXT")
        cur.execute("ALTER TABLE authors ADD COLUMN IF NOT EXISTS last_comment_date TEXT")
        cur.execute("ALTER TABLE sources ADD COLUMN IF NOT EXISTS brand TEXT")
        _conn.commit()


def fetch_all(sql, params=None):
    """Helper for other modules (stats/export): run a SELECT, return rows."""
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        if params:
            cur.execute(sql, params)
        else:
            cur.execute(sql)  # no params: literal % (LIKE patterns) stay untouched
        rows = cur.fetchall()
        cur.close()
        return rows


def execute(sql, params=None):
    """Helper for other modules: run a write statement and commit."""
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        if params:
            cur.execute(sql, params)
        else:
            cur.execute(sql)
        cur.close()
        conn.commit()


def author_count():
    return fetch_all("SELECT COUNT(*) FROM authors")[0][0]


def known_user_ids():
    return {r[0] for r in fetch_all("SELECT user_id FROM authors")}


def authors_pending_pfbids():
    """Author ids still stored under a pfbid key AND never attempted."""
    return [r[0] for r in fetch_all(
        "SELECT user_id FROM authors WHERE user_id LIKE 'pfbid%' AND location IS NULL")]


def authors_pending_numeric():
    """Numeric-id authors whose location was never looked up (NULL = pending;
    empty string = attempted before and failed, not retried)."""
    return [r[0] for r in fetch_all(
        "SELECT user_id FROM authors "
        "WHERE location IS NULL AND user_id NOT LIKE 'pfbid%'")]


def set_location(user_id, location):
    """Store a lookup outcome and update status accordingly:
    found -> done | nothing on a pfbid row -> pfbid_failed | nothing on a
    numeric row -> no_location (final).

    A pfbid that FAILS resolution keeps no source-tracking rows - they
    would stay pfbid-keyed forever and are useless (the CSV only exports
    numeric IDs). Resolved pfbids keep theirs (migrated to numeric)."""
    if location:
        status = "done"
    elif str(user_id).startswith("pfbid"):
        status = "pfbid_failed"
    else:
        status = "no_location"
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        cur.execute(
            "UPDATE authors SET location = %s, status = %s, updated_at = %s WHERE user_id = %s",
            (location, status, datetime.now().isoformat(timespec="seconds"), user_id),
        )
        if status == "pfbid_failed":
            cur.execute("DELETE FROM author_sources WHERE user_id = %s", (user_id,))
        cur.close()
        conn.commit()


def get_numeric_for(pfbid):
    """Return the remembered numeric id for a pfbid, or None."""
    rows = fetch_all("SELECT numeric_id FROM pfbid_map WHERE pfbid = %s", (pfbid,))
    return rows[0][0] if rows else None


def save_mapping(pfbid, numeric_id):
    """Remember a successful pfbid -> numeric conversion forever."""
    execute(
        "INSERT INTO pfbid_map (pfbid, numeric_id) VALUES (%s, %s) "
        "ON CONFLICT (pfbid) DO UPDATE SET numeric_id = EXCLUDED.numeric_id",
        (pfbid, numeric_id),
    )


def upsert_source(source_id, source_type, name=None, url=None, brand=None):
    """Register/update a scraped group or page. brand tags the source with
    a client brand (e.g. 'aldi', 'tj') for per-brand exports."""
    execute(
        """
        INSERT INTO sources (source_id, type, name, url, brand) VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (source_id) DO UPDATE SET
            type  = COALESCE(NULLIF(EXCLUDED.type,  ''), sources.type),
            name  = COALESCE(NULLIF(EXCLUDED.name,  ''), sources.name),
            url   = COALESCE(NULLIF(EXCLUDED.url,   ''), sources.url),
            brand = COALESCE(NULLIF(EXCLUDED.brand, ''), sources.brand)
        """,
        (str(source_id), source_type, name, url, brand),
    )


def record_author_sources(counts, source_id):
    """Record that each author in `counts` was seen in `source_id`.
    counts: {user_id: {..., "count": n}} - n = comments in this batch."""
    now = datetime.now().isoformat(timespec="seconds")
    rows = [(uid, str(source_id), now, now, info.get("count", 0))
            for uid, info in counts.items()]
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        psycopg2.extras.execute_values(cur, """
            INSERT INTO author_sources (user_id, source_id, first_seen, last_seen, sightings)
            VALUES %s
            ON CONFLICT (user_id, source_id) DO UPDATE SET
                last_seen = EXCLUDED.last_seen,
                sightings = author_sources.sightings + EXCLUDED.sightings
        """, rows)
        cur.close()
        conn.commit()


def _migrate_author_sources(cur, old_id, new_id):
    """Re-key author_sources rows from a resolved pfbid to its numeric id.
    If a numeric-keyed row already exists for the same source, the sightings
    are added and the earliest first_seen kept."""
    cur.execute(
        "SELECT source_id, sightings, first_seen, last_seen FROM author_sources WHERE user_id = %s",
        (old_id,),
    )
    rows = cur.fetchall()
    for source_id, sightings, first_seen, last_seen in rows:
        cur.execute(
            "SELECT sightings, first_seen FROM author_sources WHERE user_id = %s AND source_id = %s",
            (new_id, source_id),
        )
        existing = cur.fetchone()
        if existing:
            cur.execute(
                "UPDATE author_sources SET sightings = sightings + %s, "
                "first_seen = LEAST(first_seen, %s), last_seen = GREATEST(last_seen, %s) "
                "WHERE user_id = %s AND source_id = %s",
                (sightings, first_seen, last_seen, new_id, source_id),
            )
            cur.execute(
                "DELETE FROM author_sources WHERE user_id = %s AND source_id = %s",
                (old_id, source_id),
            )
        else:
            cur.execute(
                "UPDATE author_sources SET user_id = %s WHERE user_id = %s AND source_id = %s",
                (new_id, old_id, source_id),
            )


def merge_author(old_id, new_id, location=None):
    """Move old row's count into new_id's row (created if needed), coalescing
    name/gender/location, then delete the old row. Used when a pfbid key is
    resolved to its numeric id."""
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT first_name, last_name, gender, comment_count, last_comment_date "
            "FROM authors WHERE user_id = %s",
            (old_id,),
        )
        old = cur.fetchone()
        if not old:
            # no authors row, but junction rows may still need re-keying
            _migrate_author_sources(cur, old_id, new_id)
            conn.commit()
            cur.close()
            return
        cur.execute(
            """
            INSERT INTO authors (user_id, first_name, last_name, gender, location, status,
                                 last_comment_date, comment_count, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (user_id) DO UPDATE SET
                comment_count = comment_count + EXCLUDED.comment_count,
                first_name = COALESCE(authors.first_name, EXCLUDED.first_name),
                last_name  = COALESCE(authors.last_name,  EXCLUDED.last_name),
                gender     = COALESCE(authors.gender,     EXCLUDED.gender),
                location   = COALESCE(NULLIF(EXCLUDED.location, ''), authors.location),
                status     = CASE WHEN EXCLUDED.location IS NOT NULL AND EXCLUDED.location != ''
                                      THEN 'done' ELSE status END,
                last_comment_date = GREATEST(authors.last_comment_date, EXCLUDED.last_comment_date),
                updated_at = EXCLUDED.updated_at
            """,
            (new_id, old[0], old[1], old[2], location,
             "done" if location else "pending", old[4], old[3],
             datetime.now().isoformat(timespec="seconds")),
        )
        _migrate_author_sources(cur, old_id, new_id)
        cur.execute("DELETE FROM authors WHERE user_id = %s", (old_id,))
        cur.close()
        conn.commit()


def upsert_author_counts(counts, locations=None):
    """Insert/update authors from one processed batch.

    counts:    {user_id: {"first_name", "last_name", "gender", "count",
                          "last_comment_ts"}}
    locations: optional {user_id: location} for authors looked up in this run

    Comment counts accumulate across batches and runs. Existing name/gender/
    location values are kept unless the new value fills a gap. New rows
    start with status 'pending'; existing statuses are never downgraded.
    """
    now = datetime.now().isoformat(timespec="seconds")
    rows = []
    for uid, info in counts.items():
        location = (locations or {}).get(uid)
        last_ts = info.get("last_comment_ts") or 0
        last_date = (datetime.fromtimestamp(last_ts).isoformat(timespec="seconds")
                     if last_ts else None)
        rows.append((uid, info.get("first_name"), info.get("last_name"),
                     info.get("gender"), location, last_date,
                     info.get("count", 0), now))
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        psycopg2.extras.execute_values(cur, """
            INSERT INTO authors (user_id, first_name, last_name, gender, location,
                                 last_comment_date, comment_count, updated_at, status)
            VALUES %s
            ON CONFLICT (user_id) DO UPDATE SET
                comment_count = authors.comment_count + EXCLUDED.comment_count,
                first_name = COALESCE(authors.first_name, EXCLUDED.first_name),
                last_name  = COALESCE(authors.last_name,  EXCLUDED.last_name),
                gender     = COALESCE(authors.gender,     EXCLUDED.gender),
                location   = COALESCE(NULLIF(EXCLUDED.location, ''), authors.location),
                last_comment_date = GREATEST(authors.last_comment_date, EXCLUDED.last_comment_date),
                updated_at = EXCLUDED.updated_at
        """, rows,
            template="(%s, %s, %s, %s, %s, %s, %s, %s, 'pending')")
        cur.close()
        conn.commit()


def is_post_scraped(post_id):
    rows = fetch_all("SELECT 1 FROM scraped_posts WHERE post_id = %s", (str(post_id),))
    return len(rows) > 0


def mark_post_scraped(post_id, post_type):
    execute(
        "INSERT INTO scraped_posts (post_id, post_type, scraped_at) VALUES (%s, %s, %s) "
        "ON CONFLICT (post_id) DO NOTHING",
        (str(post_id), post_type, datetime.now().isoformat(timespec="seconds")),
    )
