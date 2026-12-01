"""SQLite storage for comment authors scraped from Facebook posts.

Tables:
    authors        - one row per unique commenter (by user id)
    scraped_posts  - post ids already processed (dedup across runs)
"""
import sqlite3
import threading
from datetime import datetime

DB_PATH = "fb_authors.db"

_conn = None
_lock = threading.Lock()


def _get_conn():
    global _conn
    if _conn is None:
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.execute("PRAGMA journal_mode=WAL")
        _conn.execute("""
            CREATE TABLE IF NOT EXISTS authors (
                user_id       TEXT PRIMARY KEY,
                first_name    TEXT,
                last_name     TEXT,
                gender        TEXT,
                location      TEXT,
                status        TEXT,
                comment_count INTEGER NOT NULL DEFAULT 0,
                updated_at    TEXT
            )
        """)
        # Migration for DBs created before the status column existed
        cols = [r[1] for r in _conn.execute("PRAGMA table_info(authors)")]
        if "status" not in cols:
            _conn.execute("ALTER TABLE authors ADD COLUMN status TEXT")
            _conn.execute("""
                UPDATE authors SET status = CASE
                    WHEN location IS NOT NULL AND location != '' THEN 'done'
                    WHEN user_id GLOB 'pfbid*' AND location = '' THEN 'pfbid_failed'
                    WHEN location = '' THEN 'no_location'
                    ELSE 'pending'
                END
            """)
        if "last_comment_date" not in cols:
            _conn.execute("ALTER TABLE authors ADD COLUMN last_comment_date TEXT")
        _conn.execute("""
            CREATE TABLE IF NOT EXISTS scraped_posts (
                post_id    TEXT PRIMARY KEY,
                post_type  TEXT,
                scraped_at TEXT
            )
        """)
        # Persistent pfbid -> numeric id memory: once a pfbid is resolved,
        # repeat sightings map instantly without any request
        _conn.execute("""
            CREATE TABLE IF NOT EXISTS pfbid_map (
                pfbid      TEXT PRIMARY KEY,
                numeric_id TEXT NOT NULL
            )
        """)
        # Source tracking: which group/page each author came from
        _conn.execute("""
            CREATE TABLE IF NOT EXISTS sources (
                source_id TEXT PRIMARY KEY,
                type      TEXT,
                name      TEXT,
                url       TEXT,
                brand     TEXT
            )
        """)
        # Migration: add brand column to pre-existing sources tables
        scols = [r[1] for r in _conn.execute("PRAGMA table_info(sources)")]
        if "brand" not in scols:
            _conn.execute("ALTER TABLE sources ADD COLUMN brand TEXT")
        _conn.execute("""
            CREATE TABLE IF NOT EXISTS author_sources (
                user_id    TEXT,
                source_id  TEXT,
                first_seen TEXT,
                last_seen  TEXT,
                sightings  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (user_id, source_id)
            )
        """)
        # Partial index: the location filler polls "location IS NULL" every
        # few seconds - without this that's a full table scan per poll.
        _conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_authors_pending_location
            ON authors(user_id) WHERE location IS NULL
        """)
        _conn.commit()
    return _conn


def is_post_scraped(post_id):
    with _lock:
        row = _get_conn().execute(
            "SELECT 1 FROM scraped_posts WHERE post_id = ?", (str(post_id),)
        ).fetchone()
    return row is not None


def mark_post_scraped(post_id, post_type):
    with _lock:
        _get_conn().execute(
            "INSERT OR IGNORE INTO scraped_posts (post_id, post_type, scraped_at) VALUES (?, ?, ?)",
            (str(post_id), post_type, datetime.now().isoformat(timespec="seconds")),
        )
        _get_conn().commit()


def author_count():
    with _lock:
        return _get_conn().execute("SELECT COUNT(*) FROM authors").fetchone()[0]


def known_user_ids():
    with _lock:
        return {r[0] for r in _get_conn().execute("SELECT user_id FROM authors")}


def authors_pending_pfbids():
    """Author ids still stored under a pfbid key AND never attempted
    (location IS NULL). Failed attempts ('') and resolved-but-unkeyed rows
    (location set) are left alone. GLOB (case-sensitive prefix) so SQLite
    can use the primary-key index."""
    with _lock:
        return [r[0] for r in _get_conn().execute(
            "SELECT user_id FROM authors "
            "WHERE user_id GLOB 'pfbid*' AND location IS NULL")]


def authors_pending_numeric():
    """Numeric-id authors whose location was never looked up (NULL = pending;
    empty string = attempted before and failed, not retried).
    Uses the partial index on location IS NULL."""
    with _lock:
        return [r[0] for r in _get_conn().execute(
            "SELECT user_id FROM authors "
            "WHERE location IS NULL AND user_id NOT GLOB 'pfbid*'")]


def get_numeric_for(pfbid):
    """Return the remembered numeric id for a pfbid, or None."""
    with _lock:
        row = _get_conn().execute(
            "SELECT numeric_id FROM pfbid_map WHERE pfbid = ?", (pfbid,)
        ).fetchone()
    return row[0] if row else None


def upsert_source(source_id, source_type, name=None, url=None, brand=None):
    """Register/update a scraped group or page. brand tags the source with
    a client brand (e.g. 'aldi', 'tj') for per-brand exports."""
    with _lock:
        _get_conn().execute(
            """
            INSERT INTO sources (source_id, type, name, url, brand) VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(source_id) DO UPDATE SET
                type  = COALESCE(NULLIF(excluded.type,  ''), sources.type),
                name  = COALESCE(NULLIF(excluded.name,  ''), sources.name),
                url   = COALESCE(NULLIF(excluded.url,   ''), sources.url),
                brand = COALESCE(NULLIF(excluded.brand, ''), sources.brand)
            """,
            (str(source_id), source_type, name, url, brand),
        )
        _get_conn().commit()


def record_author_sources(counts, source_id):
    """Record that each author in `counts` was seen in `source_id`.
    counts: {user_id: {..., "count": n}} - n = comments in this batch."""
    now = datetime.now().isoformat(timespec="seconds")
    with _lock:
        for uid, info in counts.items():
            _get_conn().execute(
                """
                INSERT INTO author_sources (user_id, source_id, first_seen, last_seen, sightings)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(user_id, source_id) DO UPDATE SET
                    last_seen = excluded.last_seen,
                    sightings = sightings + excluded.sightings
                """,
                (uid, str(source_id), now, now, info.get("count", 0)),
            )
        _get_conn().commit()


def save_mapping(pfbid, numeric_id):
    """Remember a successful pfbid -> numeric conversion forever."""
    with _lock:
        _get_conn().execute(
            "INSERT OR REPLACE INTO pfbid_map (pfbid, numeric_id) VALUES (?, ?)",
            (pfbid, numeric_id),
        )
        _get_conn().commit()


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
        _get_conn().execute(
            "UPDATE authors SET location = ?, status = ?, updated_at = ? WHERE user_id = ?",
            (location, status, datetime.now().isoformat(timespec="seconds"), user_id),
        )
        if status == "pfbid_failed":
            _get_conn().execute(
                "DELETE FROM author_sources WHERE user_id = ?", (user_id,)
            )
        _get_conn().commit()


def _migrate_author_sources(conn, old_id, new_id):
    """Re-key author_sources rows from a resolved pfbid to its numeric id.
    If a numeric-keyed row already exists for the same source, the sightings
    are added and the earliest first_seen kept."""
    rows = conn.execute(
        "SELECT source_id, sightings, first_seen, last_seen FROM author_sources WHERE user_id = ?",
        (old_id,),
    ).fetchall()
    for source_id, sightings, first_seen, last_seen in rows:
        existing = conn.execute(
            "SELECT sightings, first_seen FROM author_sources WHERE user_id = ? AND source_id = ?",
            (new_id, source_id),
        ).fetchone()
        if existing:
            conn.execute(
                "UPDATE author_sources SET sightings = sightings + ?, "
                "first_seen = MIN(first_seen, ?), last_seen = MAX(last_seen, ?) "
                "WHERE user_id = ? AND source_id = ?",
                (sightings, first_seen, last_seen, new_id, source_id),
            )
            conn.execute(
                "DELETE FROM author_sources WHERE user_id = ? AND source_id = ?",
                (old_id, source_id),
            )
        else:
            conn.execute(
                "UPDATE author_sources SET user_id = ? WHERE user_id = ? AND source_id = ?",
                (new_id, old_id, source_id),
            )


def merge_author(old_id, new_id, location=None):
    """Move old row's count into new_id's row (created if needed), coalescing
    name/gender/location, then delete the old row. Used when a pfbid key is
    resolved to its numeric id."""
    with _lock:
        conn = _get_conn()
        old = conn.execute(
            "SELECT first_name, last_name, gender, comment_count, last_comment_date FROM authors WHERE user_id = ?",
            (old_id,),
        ).fetchone()
        if not old:
            # no authors row, but junction rows may still need re-keying
            _migrate_author_sources(conn, old_id, new_id)
            return
        conn.execute(
            """
            INSERT INTO authors (user_id, first_name, last_name, gender, location, status,
                                 last_comment_date, comment_count, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                comment_count = comment_count + excluded.comment_count,
                first_name = COALESCE(authors.first_name, excluded.first_name),
                last_name  = COALESCE(authors.last_name,  excluded.last_name),
                gender     = COALESCE(authors.gender,     excluded.gender),
                location   = COALESCE(NULLIF(excluded.location, ''), authors.location),
                status     = CASE WHEN excluded.location IS NOT NULL AND excluded.location != ''
                                      THEN 'done' ELSE authors.status END,
                last_comment_date = MAX(authors.last_comment_date, excluded.last_comment_date),
                updated_at = excluded.updated_at
            """,
            (new_id, old[0], old[1], old[2], location,
             "done" if location else "pending", old[4], old[3],
             datetime.now().isoformat(timespec="seconds")),
        )
        _migrate_author_sources(conn, old_id, new_id)
        conn.execute("DELETE FROM authors WHERE user_id = ?", (old_id,))
        conn.commit()


def upsert_author_counts(counts, locations=None):
    """Insert/update authors from one processed batch.

    counts:    {user_id: {"first_name", "last_name", "gender", "count"}}
    locations: optional {user_id: location} for authors looked up in this run
               (empty string = lookup attempted but failed)

    Comment counts accumulate across batches and runs. Existing name/gender/
    location values are kept unless the new value fills a gap.
    """
    now = datetime.now().isoformat(timespec="seconds")
    with _lock:
        for uid, info in counts.items():
            location = (locations or {}).get(uid)
            # latest comment date: ISO string (lexicographic MAX works),
            # converted from the unix timestamp tracked in the pipeline
            last_ts = info.get("last_comment_ts") or 0
            last_date = (datetime.fromtimestamp(last_ts).isoformat(timespec="seconds")
                         if last_ts else None)
            _get_conn().execute(
                """
                INSERT INTO authors (user_id, first_name, last_name, gender, location, status,
                                     last_comment_date, comment_count, updated_at)
                VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    comment_count = comment_count + excluded.comment_count,
                    first_name = COALESCE(authors.first_name, excluded.first_name),
                    last_name  = COALESCE(authors.last_name,  excluded.last_name),
                    gender     = COALESCE(authors.gender,     excluded.gender),
                    location   = COALESCE(NULLIF(excluded.location, ''), authors.location),
                    last_comment_date = MAX(authors.last_comment_date, excluded.last_comment_date),
                    updated_at = excluded.updated_at
                """,
                (
                    uid,
                    info.get("first_name"),
                    info.get("last_name"),
                    info.get("gender"),
                    location,
                    last_date,
                    info.get("count", 0),
                    now,
                ),
            )
        _get_conn().commit()
