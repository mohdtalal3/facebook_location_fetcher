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
import base64
import hashlib
import os
import socket
import threading
import time
from collections import Counter
from datetime import datetime

from dotenv import load_dotenv
load_dotenv()

import psycopg2
import psycopg2.errors
import psycopg2.extras

DB_CONNECTION = os.getenv("DB_CONNECTION", "").strip()
# names this machine in scraped_posts.claimed_by, so several VMs can share the comment queue
VM_NAME = os.getenv("VM_NAME", "").strip() or socket.gethostname()

_conn = None
_last_use = 0.0
_defer = False  # True = skip commits (batch mode); commit_now() flushes
_lock = threading.RLock()


def set_defer_commits(flag):
    """Batch mode: writes skip their commits; call commit_now() to flush."""
    global _defer
    _defer = flag


def commit_now():
    """Flush the deferred batch (one commit for everything since defer started)."""
    global _defer
    with _lock:
        if _conn is not None:
            _conn.commit()
        _defer = False


def _connect():
    global _conn
    if not DB_CONNECTION:
        raise RuntimeError(
            "DB_CONNECTION missing in .env - cannot reach Supabase/Postgres")
    _conn = psycopg2.connect(DB_CONNECTION, connect_timeout=15)


def _reset_conn():
    """Drop the shared connection (next call reconnects)."""
    global _conn
    with _lock:
        try:
            _conn.rollback()
        except Exception:
            pass
        try:
            _conn.close()
        except Exception:
            pass
        _conn = None


def _get_conn():
    """Shared connection with auto-heal:
    - aborted transactions (a failed statement poisons the connection)
      are rolled back automatically
    - stale connections (VM sleep) are pinged and reconnected
    - dead connections are replaced"""
    global _conn, _last_use
    with _lock:
        if _conn is not None:
            try:
                st = _conn.get_transaction_status()
                if st == psycopg2.extensions.TRANSACTION_STATUS_INERROR:
                    _conn.rollback()  # heal aborted transaction
                if st == psycopg2.extensions.TRANSACTION_STATUS_UNKNOWN:
                    raise RuntimeError("dead connection")
                if time.time() - _last_use > 60:
                    cur = _conn.cursor()
                    cur.execute("SELECT 1")
                    cur.close()
            except Exception:
                _reset_conn()
        if _conn is None:
            _connect()
            _init_schema()
        _last_use = time.time()
        return _conn


def _retryable(fn):
    """Retry a DB operation once on connection-level failures (dead/stale
    connection): reconnect, then run again. Application errors (constraint
    violations etc.) are NOT retried - they roll back and raise."""
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
            import run_log
            run_log.log(f"🗄️ DB connection lost ({str(e)[:60]}) - reconnecting and retrying once")
            _reset_conn()
            return fn(*args, **kwargs)
    wrapper.__name__ = fn.__name__
    return wrapper


def _init_schema():
    """Apply schema.sql only when the file changed since it was last applied.
    Running it on every start is slow and its ALTER TABLEs lock live tables."""
    schema_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "schema.sql")
    with open(schema_path, encoding="utf-8") as f:
        sql = f.read()
    version = hashlib.sha256(sql.encode()).hexdigest()
    with _conn.cursor() as cur:
        try:
            cur.execute("SELECT hash FROM schema_version")
            applied = cur.fetchone()
        except psycopg2.errors.UndefinedTable:
            _conn.rollback()
            applied = None
        if not applied or applied[0] != version:
            cur.execute(sql)
            cur.execute("CREATE TABLE IF NOT EXISTS schema_version (hash TEXT)")
            cur.execute("DELETE FROM schema_version")
            cur.execute("INSERT INTO schema_version (hash) VALUES (%s)", (version,))
    _conn.commit()


@_retryable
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
        if not _defer:
            conn.commit()  # don't sit "idle in transaction" holding locks
        return rows


@_retryable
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
        if not _defer:
            conn.commit()


@_retryable
def author_count():
    return fetch_all("SELECT COUNT(*) FROM authors")[0][0]


@_retryable
def known_user_ids():
    return {r[0] for r in fetch_all("SELECT user_id FROM authors")}


@_retryable
def authors_pending_pfbids(limit=None):
    """Pfbid authors never looked up (location IS NULL), most active first."""
    return [r[0] for r in fetch_all(
        "SELECT user_id FROM authors WHERE user_id LIKE 'pfbid%%' AND location IS NULL "
        "ORDER BY comment_count DESC LIMIT %s", (limit,))]


@_retryable
def authors_pending_numeric():
    """Numeric-id authors whose location was never looked up (NULL = pending;
    empty string = attempted before and failed, not retried)."""
    return [r[0] for r in fetch_all(
        "SELECT user_id FROM authors "
        "WHERE location IS NULL AND user_id NOT LIKE 'pfbid%'")]


@_retryable
def set_location(user_id, location):
    """Store a lookup outcome and update status accordingly:
    found -> done | nothing on a pfbid row -> pfbid_failed | nothing on a
    numeric row -> no_location (final).

    A pfbid that FAILS resolution KEEPS its source-tracking rows, so a later
    retry (AdsPower) that resolves it still carries the brand link over
    (re-keyed to the numeric id). The CSV only exports numeric IDs, so the
    kept rows never reach an export until it is resolved."""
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
        cur.close()
        if not _defer:
            conn.commit()


@_retryable
def save_lookups(rows):
    """Save a batch of logged-out lookups in ONE transaction.
    rows: [(user_id, outcome, location, profile_url)] where outcome is
      "found"  -> location, status done
      "none"   -> location '', status no_location (final)
      "login"  -> location '', status login_wall: only readable logged in
                  (fb_location_filler_cookie.py --walled)
    A profile link is only ever added, never blanked."""
    if not rows:
        return
    now = _now()
    status = {"found": "done", "none": "no_location", "login": "login_wall"}
    values = sorted((u, loc or "", status[o], url or "", now) for u, o, loc, url in rows)

    def work(cur):
        # lock in the same (byte) order the scrapers use, so we never deadlock
        cur.execute("SELECT user_id FROM authors WHERE user_id = ANY(%s) "
                    'ORDER BY user_id COLLATE "C" FOR UPDATE', ([v[0] for v in values],))
        psycopg2.extras.execute_values(cur, """
            UPDATE authors a SET location = v.location,
                   status = v.status,
                   profile_url = COALESCE(NULLIF(v.url, ''), a.profile_url),
                   updated_at = v.now
            FROM (VALUES %s) AS v(user_id, location, status, url, now)
            WHERE a.user_id = v.user_id""", values)
    _transaction(work)


@_retryable
def save_pfbids(rows):
    """Save a batch of logged-out pfbid lookups in ONE transaction.
    rows: [(pfbid, numeric_id or None, location, status, profile_url)]
    With a numeric id the pfbid row is moved into the numeric row (counts and
    sources added up). A location already saved there is never erased."""
    if not rows:
        return
    now = _now()
    unknown = [r[0] for r in rows if not r[1]]
    found = [(p, n, loc or "", st, url or "") for p, n, loc, st, url in rows if n]

    def work(cur):
        keys = sorted({r[0] for r in rows} | {r[1] for r in found})
        cur.execute("SELECT user_id FROM authors WHERE user_id = ANY(%s) "
                    'ORDER BY user_id COLLATE "C" FOR UPDATE', (keys,))
        if unknown:  # no id given: the pfbid row itself waits for a login
            cur.execute("UPDATE authors SET location = '', status = 'login_wall', "
                        "updated_at = %s WHERE user_id = ANY(%s)", (now, unknown))
        if not found:
            return
        psycopg2.extras.execute_values(cur,
            "INSERT INTO pfbid_map (pfbid, numeric_id) VALUES %s "
            "ON CONFLICT (pfbid) DO UPDATE SET numeric_id = EXCLUDED.numeric_id",
            [(r[0], r[1]) for r in found])
        values = ",".join(cur.mogrify("(%s,%s,%s,%s,%s)", r).decode() for r in found)
        v = f"(VALUES {values}) AS v(pfbid, numeric_id, location, status, url)"
        # the first statement takes a parameter, so a literal % must be doubled
        v_escaped = v.replace("%", "%%")
        # GROUP BY: two pfbids of one person can land in the same batch
        cur.execute(f"""
            INSERT INTO authors (user_id, first_name, last_name, gender, location, status,
                                 last_comment_date, comment_count, updated_at, profile_url)
            SELECT v.numeric_id, MAX(o.first_name), MAX(o.last_name), MAX(o.gender),
                   MAX(v.location),
                   CASE WHEN MAX(v.location) <> '' THEN 'done' ELSE MIN(v.status) END,
                   MAX(o.last_comment_date), SUM(o.comment_count), %s,
                   COALESCE(NULLIF(MAX(v.url), ''), MAX(o.profile_url))
            FROM {v_escaped} JOIN authors o ON o.user_id = v.pfbid
            GROUP BY v.numeric_id
            ON CONFLICT (user_id) DO UPDATE SET
                comment_count = authors.comment_count + EXCLUDED.comment_count,
                first_name = COALESCE(authors.first_name, EXCLUDED.first_name),
                last_name  = COALESCE(authors.last_name,  EXCLUDED.last_name),
                gender     = COALESCE(authors.gender,     EXCLUDED.gender),
                location   = COALESCE(NULLIF(authors.location, ''), EXCLUDED.location),
                status     = CASE
                    WHEN COALESCE(authors.location, '') <> '' THEN authors.status
                    WHEN EXCLUDED.location <> '' THEN 'done'
                    WHEN authors.status = 'no_location' THEN authors.status
                    ELSE EXCLUDED.status END,
                last_comment_date = GREATEST(authors.last_comment_date, EXCLUDED.last_comment_date),
                profile_url = COALESCE(EXCLUDED.profile_url, authors.profile_url),
                updated_at = EXCLUDED.updated_at""", (now,))
        cur.execute(f"""
            INSERT INTO author_sources (user_id, source_id, first_seen, last_seen,
                                        sightings, interaction)
            SELECT v.numeric_id, s.source_id, MIN(s.first_seen), MAX(s.last_seen),
                   SUM(s.sightings), MAX(s.interaction)
            FROM {v} JOIN author_sources s ON s.user_id = v.pfbid
            GROUP BY v.numeric_id, s.source_id
            ON CONFLICT (user_id, source_id) DO UPDATE SET
                first_seen = LEAST(author_sources.first_seen, EXCLUDED.first_seen),
                last_seen  = GREATEST(author_sources.last_seen, EXCLUDED.last_seen),
                sightings  = author_sources.sightings + EXCLUDED.sightings""")
        pfbids = [r[0] for r in found]
        cur.execute("DELETE FROM author_sources WHERE user_id = ANY(%s)", (pfbids,))
        cur.execute("DELETE FROM authors WHERE user_id = ANY(%s)", (pfbids,))
    _transaction(work)


@_retryable
def set_profile_url(user_id, profile_url):
    """Store the profile link Facebook resolved to (e.g. facebook.com/tammykolden).
    Never overwrites an existing url with an empty one."""
    if not profile_url:
        return
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        cur.execute("UPDATE authors SET profile_url = %s WHERE user_id = %s",
                    (profile_url, user_id))
        cur.close()
        if not _defer:
            conn.commit()


@_retryable
def get_numeric_for(pfbid):
    """Return the remembered numeric id for a pfbid, or None."""
    rows = fetch_all("SELECT numeric_id FROM pfbid_map WHERE pfbid = %s", (pfbid,))
    return rows[0][0] if rows else None


@_retryable
def save_mapping(pfbid, numeric_id):
    """Remember a successful pfbid -> numeric conversion forever."""
    execute(
        "INSERT INTO pfbid_map (pfbid, numeric_id) VALUES (%s, %s) "
        "ON CONFLICT (pfbid) DO UPDATE SET numeric_id = EXCLUDED.numeric_id",
        (pfbid, numeric_id),
    )


@_retryable
def upsert_sources(rows):
    """upsert_source for many at once, in one round trip.
    rows: [(source_id, source_type, name, url, brand)]"""
    unique = {str(r[0]): (str(r[0]),) + tuple(r[1:]) for r in rows}  # one row per id
    if not unique:
        return
    _transaction(lambda cur: psycopg2.extras.execute_values(cur, """
        INSERT INTO sources (source_id, type, name, url, brand) VALUES %s
        ON CONFLICT (source_id) DO UPDATE SET
            type  = COALESCE(NULLIF(EXCLUDED.type,  ''), sources.type),
            name  = COALESCE(NULLIF(EXCLUDED.name,  ''), sources.name),
            url   = COALESCE(NULLIF(EXCLUDED.url,   ''), sources.url),
            brand = COALESCE(NULLIF(EXCLUDED.brand, ''), sources.brand)""",
        [unique[k] for k in sorted(unique)]))


@_retryable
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


_AUTHOR_SOURCES_SQL = """
    INSERT INTO author_sources (user_id, source_id, first_seen, last_seen, sightings, interaction)
    VALUES %s
    ON CONFLICT (user_id, source_id) DO UPDATE SET
        last_seen = EXCLUDED.last_seen,
        sightings = author_sources.sightings + EXCLUDED.sightings
"""


def _write_author_sources(cur, counts, source_id, interaction=1):
    now = datetime.now().isoformat(timespec="seconds")
    rows = [(uid, str(source_id), now, now, info.get("count", 0), interaction)
            for uid, info in sorted(counts.items())]
    psycopg2.extras.execute_values(cur, _AUTHOR_SOURCES_SQL, rows)


@_retryable
def record_author_sources(counts, source_id, interaction=1):
    """Record that each author in `counts` was seen in `source_id`.
    counts: {user_id: {..., "count": n}} - n = comments in this batch.
    interaction: 1 = comment, 0 = like (likes need the PK swap, see schema.sql)."""
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        _write_author_sources(cur, counts, source_id, interaction)
        cur.close()
        if not _defer:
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


@_retryable
def merge_author(old_id, new_id, location=None):
    """Move old row's count into new_id's row (created if needed), coalescing
    name/gender/location, then delete the old row. Used when a pfbid key is
    resolved to its numeric id."""
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        cur.execute(
            "SELECT first_name, last_name, gender, comment_count, last_comment_date, profile_url "
            "FROM authors WHERE user_id = %s",
            (old_id,),
        )
        old = cur.fetchone()
        if not old:
            # no authors row, but junction rows may still need re-keying
            _migrate_author_sources(cur, old_id, new_id)
            if not _defer:
                conn.commit()
            cur.close()
            return
        cur.execute(
            """
            INSERT INTO authors (user_id, first_name, last_name, gender, location, status,
                                 last_comment_date, comment_count, updated_at, profile_url)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (user_id) DO UPDATE SET
                comment_count = authors.comment_count + EXCLUDED.comment_count,
                first_name = COALESCE(authors.first_name, EXCLUDED.first_name),
                last_name  = COALESCE(authors.last_name,  EXCLUDED.last_name),
                gender     = COALESCE(authors.gender,     EXCLUDED.gender),
                location   = COALESCE(NULLIF(EXCLUDED.location, ''), authors.location),
                status     = CASE WHEN EXCLUDED.location IS NOT NULL AND EXCLUDED.location != ''
                                      THEN 'done' ELSE authors.status END,
                last_comment_date = GREATEST(authors.last_comment_date, EXCLUDED.last_comment_date),
                profile_url = COALESCE(authors.profile_url, EXCLUDED.profile_url),
                updated_at = EXCLUDED.updated_at
            """,
            (new_id, old[0], old[1], old[2], location,
             "done" if location else "pending", old[4], old[3],
             datetime.now().isoformat(timespec="seconds"), old[5]),
        )
        _migrate_author_sources(cur, old_id, new_id)
        cur.execute("DELETE FROM authors WHERE user_id = %s", (old_id,))
        cur.close()
        if not _defer:
            conn.commit()


def _write_author_counts(cur, counts, locations=None):
    now = datetime.now().isoformat(timespec="seconds")
    rows = []
    for uid, info in sorted(counts.items()):  # fixed order avoids deadlocks
        location = (locations or {}).get(uid)
        last_ts = info.get("last_comment_ts") or 0
        last_date = (datetime.fromtimestamp(last_ts).isoformat(timespec="seconds")
                     if last_ts else None)
        rows.append((uid, info.get("first_name"), info.get("last_name"),
                     info.get("gender"), location, last_date,
                     info.get("count", 0), now, info.get("profile_url")))
    psycopg2.extras.execute_values(cur, """
        INSERT INTO authors (user_id, first_name, last_name, gender, location,
                             last_comment_date, comment_count, updated_at, profile_url, status)
        VALUES %s
        ON CONFLICT (user_id) DO UPDATE SET
            comment_count = authors.comment_count + EXCLUDED.comment_count,
            first_name = COALESCE(authors.first_name, EXCLUDED.first_name),
            last_name  = COALESCE(authors.last_name,  EXCLUDED.last_name),
            gender     = COALESCE(authors.gender,     EXCLUDED.gender),
            location   = COALESCE(NULLIF(EXCLUDED.location, ''), authors.location),
            last_comment_date = GREATEST(authors.last_comment_date, EXCLUDED.last_comment_date),
            profile_url = COALESCE(authors.profile_url, EXCLUDED.profile_url),
            updated_at = EXCLUDED.updated_at
    """, rows,
        template="(%s, %s, %s, %s, %s, %s, %s, %s, %s, 'pending')")


@_retryable
def upsert_author_counts(counts, locations=None):
    """Insert/update authors from one processed batch.

    counts:    {user_id: {"first_name", "last_name", "gender", "count",
                          "last_comment_ts"}}
    locations: optional {user_id: location} for authors looked up in this run

    Comment counts accumulate across batches and runs. Existing name/gender/
    location values are kept unless the new value fills a gap. New rows
    start with status 'pending'; existing statuses are never downgraded.
    """
    with _lock:
        conn = _get_conn()
        cur = conn.cursor()
        _write_author_counts(cur, counts, locations)
        cur.close()
        if not _defer:
            conn.commit()


@_retryable
def is_post_scraped(post_id, interaction=1):
    """interaction: 1 = comments scraped, 0 = likes scraped."""
    rows = fetch_all("SELECT 1 FROM scraped_posts WHERE post_id = %s AND interaction = %s",
                     (str(post_id), interaction))
    return len(rows) > 0


@_retryable
def mark_post_scraped(post_id, post_type, source_id=None, interaction=1):
    """Record a scraped post with the source it came from (NULL if unknown)
    and the interaction kind (1 comments, 0 likes). An existing row only
    gains a source_id, nothing else changes."""
    execute(
        "INSERT INTO scraped_posts (post_id, post_type, source_id, interaction, scraped_at) "
        "VALUES (%s, %s, %s, %s, %s) "
        "ON CONFLICT (post_id) DO UPDATE SET "
        "source_id = COALESCE(scraped_posts.source_id, EXCLUDED.source_id)",
        (str(post_id), post_type, str(source_id) if source_id else None, interaction,
         datetime.now().isoformat(timespec="seconds")),
    )


# ---------------------------------------------------------------------------
# Post queue: the post fetcher adds posts, comment_fetcher.py works them off.
# scraped_posts.status: 0 pending, 1 processing, 2 done, 3 failed
# ---------------------------------------------------------------------------
PENDING, PROCESSING, DONE, FAILED = 0, 1, 2, 3
MAX_ATTEMPTS = 3


def _now():
    return datetime.now().isoformat(timespec="seconds")


def _transaction(work):
    """Run work(cursor) as one all-or-nothing transaction."""
    with _lock:
        conn = _get_conn()
        try:
            with conn.cursor() as cur:
                result = work(cur)
            conn.commit()
            return result
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise


def _proxy_stopped():
    import proxy_guard
    return proxy_guard.is_tripped()


def _valid_feedback_id(value):
    """The id if it is a real feedback id (base64 of "feedback:..."), else None -
    a wrong value saved here would send likes to the wrong post."""
    try:
        if value and base64.b64decode(value, validate=True).startswith(b"feedback:"):
            return value
    except Exception:
        pass
    return None


@_retryable
def queue_posts(posts):
    """Add [(post_id, post_type, source_id[, feedback_id])] as pending in one
    insert. Known posts (any status) keep everything except a missing
    feedback_id, which is filled in. Returns {source_id: new posts}."""
    unique = {}
    for p in posts:
        if p[0]:
            unique[str(p[0])] = (p[1], str(p[2]), _valid_feedback_id(p[3] if len(p) > 3 else None))
    rows = [(p, t, s, 1, PENDING, _now(), f) for p, (t, s, f) in unique.items()]
    if not rows:
        return {}

    def work(cur):
        inserted = psycopg2.extras.execute_values(
            cur,
            "INSERT INTO scraped_posts (post_id, post_type, source_id, interaction, status, "
            "scraped_at, feedback_id) VALUES %s ON CONFLICT (post_id) DO NOTHING RETURNING source_id",
            rows, fetch=True)
        known = sorted((r[0], r[6]) for r in rows if r[6])  # fixed order avoids deadlocks
        if known:
            psycopg2.extras.execute_values(
                cur,
                "UPDATE scraped_posts p SET feedback_id = v.fid FROM (VALUES %s) AS v(post_id, fid) "
                "WHERE p.post_id = v.post_id AND p.feedback_id IS NULL",
                known)
        return Counter(r[0] for r in inserted)
    return _transaction(work)


@_retryable
def post_feedback_id(post_id):
    """The saved feedback id of a post, or None (not saved yet)."""
    rows = fetch_all("SELECT feedback_id FROM scraped_posts WHERE post_id = %s", (str(post_id),))
    return _valid_feedback_id(rows[0][0]) if rows else None


@_retryable
def claim_posts(limit):
    """Take up to `limit` of the oldest pending posts and mark them processing.
    Returns [(post_id, post_type, source_id)]."""
    def work(cur):
        cur.execute(
            "UPDATE scraped_posts SET status = %s WHERE post_id IN ("
            "  SELECT post_id FROM scraped_posts WHERE status = %s AND interaction = 1 "
            "  ORDER BY scraped_at LIMIT %s FOR UPDATE SKIP LOCKED) "
            "RETURNING post_id, post_type, source_id",
            (PROCESSING, PENDING, limit))
        return cur.fetchall()
    return _transaction(work)


@_retryable
def pending_brands(saved_only=False):
    """Brands that have comment posts waiting ('' = posts without a brand).
    saved_only: count only posts that already have a feedback id."""
    def work(cur):
        cur.execute(
            "SELECT DISTINCT COALESCE(LOWER(s.brand), '') FROM scraped_posts p "
            "LEFT JOIN sources s ON s.source_id = p.source_id "
            "WHERE p.status = %s AND p.interaction = 1"
            + (" AND p.feedback_id IS NOT NULL" if saved_only else ""), (PENDING,))
        return [r[0] for r in cur.fetchall()]
    return _transaction(work)


@_retryable
def claim_brand_posts(brand, limit, owner=None, at_least_sources=True, saved_only=False):
    """Take pending posts of one brand and mark them processing: the oldest
    post of every source first, then the second oldest of every source, and so
    on (old to new inside a source). Takes at least `limit` posts and never
    fewer than the number of the brand's sources, so every source gets a turn
    in each batch. Returns [(post_id, post_type, source_id)].
    owner: the name written in claimed_by (default VM_NAME); the iOS comment
    fetcher uses its own, so the two fetchers never put back each other's posts.
    at_least_sources=False takes exactly `limit` posts (still one per source first).
    saved_only=True takes only posts that already have a feedback id."""
    owner = owner or VM_NAME

    def work(cur):
        # claims of one brand take turns across VMs, so two VMs never fight over
        # the same top rows (the loser would get nothing)
        cur.execute("SELECT pg_advisory_xact_lock(726003, hashtext(%s))", (brand,))
        cur.execute(
            "WITH t AS ("
            "  SELECT p.post_id, p.scraped_at, "
            "         ROW_NUMBER() OVER (PARTITION BY p.source_id ORDER BY p.scraped_at) AS rn, "
            "         p.source_id "
            "  FROM scraped_posts p LEFT JOIN sources s ON s.source_id = p.source_id "
            "  WHERE p.status = %s AND p.interaction = 1 "
            "    AND COALESCE(LOWER(s.brand), '') = %s"
            + (" AND p.feedback_id IS NOT NULL" if saved_only else "") + ") "
            "UPDATE scraped_posts SET status = %s, claimed_by = %s, claimed_at = now() "
            "WHERE status = %s AND post_id IN ("
            "  SELECT post_id FROM t ORDER BY rn, scraped_at "
            "  LIMIT " + ("GREATEST(%s, (SELECT COUNT(DISTINCT source_id) FROM t))" if at_least_sources
                         else "%s") + ") "
            "RETURNING post_id, post_type, source_id",
            (PENDING, brand, PROCESSING, owner, PENDING, limit))
        return cur.fetchall()
    return _transaction(work)


@_retryable
def requeue_own_processing(include_unowned=True, owner=None):
    """Put back the posts THIS machine had taken and not finished. Another VM's
    posts are left alone. At start (include_unowned=True) posts with no owner
    count as ours: they are from before VMs were named. When stopping with
    Ctrl+C, only the posts that carry our name are given back.
    owner: another name than VM_NAME (the iOS comment fetcher's own)."""
    owner = owner or VM_NAME

    def work(cur):
        cur.execute("UPDATE scraped_posts SET status = %s, claimed_by = NULL, claimed_at = NULL "
                    "WHERE status = %s AND interaction = 1 AND "
                    "(claimed_by = %s OR (%s AND claimed_by IS NULL))",
                    (PENDING, PROCESSING, owner, include_unowned))
        return cur.rowcount
    return _transaction(work)


@_retryable
def release_post(post_id):
    """Give a comment post back untouched (account stopped, Ctrl+C)."""
    _transaction(lambda cur: cur.execute(
        "UPDATE scraped_posts SET status = %s, claimed_by = NULL, claimed_at = NULL "
        "WHERE post_id = %s AND status = %s", (PENDING, str(post_id), PROCESSING)))


@_retryable
def requeue_stuck(minutes=60):
    """Put back posts that have been 'processing' for too long, whoever took them
    (a VM that died). Uses the database clock, so VMs in other time zones agree."""
    def work(cur):
        cur.execute("UPDATE scraped_posts SET status = %s, claimed_by = NULL, claimed_at = NULL "
                    "WHERE status = %s AND interaction = 1 AND claimed_at IS NOT NULL "
                    "AND claimed_at < now() - make_interval(mins => %s)",
                    (PENDING, PROCESSING, minutes))
        return cur.rowcount
    return _transaction(work)


@_retryable
def requeue_posts(status=PROCESSING):
    """Put processing (after a stop/crash) or failed posts back to pending."""
    def work(cur):
        cur.execute("UPDATE scraped_posts SET status = %s, attempts = 0 WHERE status = %s",
                    (PENDING, status))
        return cur.rowcount
    return _transaction(work)


@_retryable
def fail_post(post_id):
    """Count a failed attempt: back of the pending queue, or failed after
    MAX_ATTEMPTS. Returns the new status."""
    if _proxy_stopped():  # the proxy is finished: not the post's fault
        execute("UPDATE scraped_posts SET status = %s WHERE post_id = %s AND status = %s",
                (PENDING, str(post_id), PROCESSING))
        return PENDING

    def work(cur):
        cur.execute(
            "UPDATE scraped_posts SET attempts = attempts + 1, scraped_at = %s, "
            "status = CASE WHEN attempts + 1 >= %s THEN %s ELSE %s END "
            "WHERE post_id = %s AND status = %s RETURNING status",
            (_now(), MAX_ATTEMPTS, FAILED, PENDING, str(post_id), PROCESSING))
        row = cur.fetchone()
        return row[0] if row else None
    return _transaction(work)


@_retryable
def save_post_result(post_id, counts, source_id):
    """Save one post's authors AND mark it done in a single transaction, so a
    crash or retry can never count the same post twice.
    Returns False if the post was already done."""
    def work(cur):
        cur.execute(
            "UPDATE scraped_posts SET status = %s, scraped_at = %s "
            "WHERE post_id = %s AND status <> %s",
            (DONE, _now(), str(post_id), DONE))
        if cur.rowcount == 0:
            return False
        if not counts:
            return True
        # pfbids already resolved earlier are counted under their numeric id
        merged = {uid: dict(info) for uid, info in counts.items()}
        pfbids = [u for u in merged if str(u).startswith("pfbid")]
        if pfbids:
            cur.execute("SELECT pfbid, numeric_id FROM pfbid_map WHERE pfbid = ANY(%s)", (pfbids,))
            for pfbid, numeric in cur.fetchall():
                info = merged.pop(pfbid)
                if numeric in merged:
                    merged[numeric]["count"] += info["count"]
                    merged[numeric]["profile_url"] = (merged[numeric].get("profile_url")
                                                      or info.get("profile_url"))
                else:
                    merged[numeric] = info
        _write_author_counts(cur, merged)
        if source_id:
            _write_author_sources(cur, merged, source_id)
        return True
    return _transaction(work)


@_retryable
def queue_size(status=PENDING):
    return fetch_all("SELECT COUNT(*) FROM scraped_posts WHERE status = %s", (status,))[0][0]


# ---------------------------------------------------------------------------
# Likes (likes_fetcher.py): the same posts as comments, with their own status
# ---------------------------------------------------------------------------
@_retryable
def claim_like_posts(count):
    """Take up to `count` of the oldest posts whose likes were not read yet
    (retries last) and mark them processing, in one query.
    Returns [(post_id, source_id)]."""
    def work(cur):
        cur.execute(
            "UPDATE scraped_posts SET like_status = %s WHERE post_id IN ("
            "  SELECT post_id FROM scraped_posts "
            "  WHERE like_status = 0 AND source_id IS NOT NULL "
            "  ORDER BY like_attempts, scraped_at ASC LIMIT %s FOR UPDATE SKIP LOCKED) "
            "RETURNING post_id, source_id, scraped_at, like_attempts", (PROCESSING, count))
        rows = sorted(cur.fetchall(), key=lambda r: (r[3], r[2]))  # keep the order
        return [(r[0], r[1]) for r in rows]
    return _transaction(work)


@_retryable
def pending_like_brands(saved_only=False):
    """Brands that still have posts whose likes were not read ('' = posts without a brand).
    saved_only: count only posts that already have a feedback id."""
    def work(cur):
        cur.execute(
            "SELECT DISTINCT COALESCE(LOWER(s.brand), '') FROM scraped_posts p "
            "LEFT JOIN sources s ON s.source_id = p.source_id "
            "WHERE p.like_status = 0 AND p.source_id IS NOT NULL"
            + (" AND p.feedback_id IS NOT NULL" if saved_only else ""))
        return [r[0] for r in cur.fetchall()]
    return _transaction(work)


@_retryable
def claim_like_brand_posts(brand, count, saved_only=False):
    """Take the `count` oldest posts of ONE brand whose likes were not read yet
    (retries last) and mark them processing. Returns [(post_id, source_id)].
    saved_only=True takes only posts that already have a feedback id."""
    def work(cur):
        cur.execute(
            "UPDATE scraped_posts SET like_status = %s WHERE post_id IN ("
            "  SELECT p.post_id FROM scraped_posts p "
            "  LEFT JOIN sources s ON s.source_id = p.source_id "
            "  WHERE p.like_status = 0 AND p.source_id IS NOT NULL "
            "    AND COALESCE(LOWER(s.brand), '') = %s "
            + ("    AND p.feedback_id IS NOT NULL " if saved_only else "") +
            "  ORDER BY p.like_attempts, p.scraped_at ASC LIMIT %s "
            "  FOR UPDATE OF p SKIP LOCKED) "
            "RETURNING post_id, source_id, scraped_at, like_attempts", (PROCESSING, brand, count))
        rows = sorted(cur.fetchall(), key=lambda r: (r[3], r[2]))  # keep the order
        return [(r[0], r[1]) for r in rows]
    return _transaction(work)


@_retryable
def save_post_likes(post_id, source_id, likers):
    """Save a post's likers AND mark its likes done in ONE transaction, so a
    crash or retry never counts anyone twice.
    likers: [{"user_id", "first_name", "last_name", "profile_url", "gender" (optional)}]"""
    now = _now()
    likers = sorted(likers, key=lambda p: p["user_id"])  # same lock order as comments

    def work(cur):
        cur.execute(
            "UPDATE scraped_posts SET like_status = %s WHERE post_id = %s AND like_status <> %s",
            (DONE, post_id, DONE))
        if cur.rowcount == 0 or not likers:
            return
        psycopg2.extras.execute_values(cur, """
            INSERT INTO authors (user_id, first_name, last_name, profile_url,
                                 updated_at, gender, status, comment_count, like_count)
            VALUES %s
            ON CONFLICT (user_id) DO UPDATE SET
                like_count = authors.like_count + 1,
                first_name = COALESCE(authors.first_name, EXCLUDED.first_name),
                last_name  = COALESCE(authors.last_name,  EXCLUDED.last_name),
                profile_url = COALESCE(authors.profile_url, EXCLUDED.profile_url),
                gender = COALESCE(authors.gender, EXCLUDED.gender),
                updated_at = EXCLUDED.updated_at""",
            [(p["user_id"], p["first_name"], p["last_name"], p["profile_url"], now,
              p.get("gender"))
             for p in likers],
            template="(%s, %s, %s, %s, %s, %s, 'pending', 0, 1)")
        psycopg2.extras.execute_values(cur, """
            INSERT INTO author_sources (user_id, source_id, first_seen, last_seen,
                                        sightings, interaction, likes)
            VALUES %s
            ON CONFLICT (user_id, source_id) DO UPDATE SET
                last_seen = EXCLUDED.last_seen,
                likes = author_sources.likes + 1""",
            [(p["user_id"], str(source_id), now, now) for p in likers],
            template="(%s, %s, %s, %s, 0, 0, 1)")
    _transaction(work)


@_retryable
def release_like_post(post_id):
    """Give a post back untouched (account stopped, Ctrl+C)."""
    _transaction(lambda cur: cur.execute(
        "UPDATE scraped_posts SET like_status = %s WHERE post_id = %s AND like_status = %s",
        (PENDING, post_id, PROCESSING)))


@_retryable
def fail_like_post(post_id):
    """Count a failed attempt: try again later, or failed after MAX_ATTEMPTS."""
    if _proxy_stopped():  # the proxy is finished: not the post's fault
        release_like_post(post_id)
        return
    _transaction(lambda cur: cur.execute(
        "UPDATE scraped_posts SET like_attempts = like_attempts + 1, "
        "like_status = CASE WHEN like_attempts + 1 >= %s THEN %s ELSE %s END "
        "WHERE post_id = %s AND like_status = %s",
        (MAX_ATTEMPTS, FAILED, PENDING, post_id, PROCESSING)))


@_retryable
def requeue_like_posts(status=PROCESSING):
    """Put processing (after a stop/crash) or failed likes back to pending."""
    def work(cur):
        cur.execute("UPDATE scraped_posts SET like_status = %s, like_attempts = 0 "
                    "WHERE like_status = %s", (PENDING, status))
        return cur.rowcount
    return _transaction(work)


# ---------------------------------------------------------------------------
# Saved brands and their group/page links (used by the desktop app)
# ---------------------------------------------------------------------------
@_retryable
def saved_links(brand=None):
    """[(brand, url, source_id)], one brand or all of them."""
    sql = "SELECT brand, url, source_id FROM saved_links "
    if brand:
        return fetch_all(sql + "WHERE brand = %s ORDER BY position", (brand,))
    return fetch_all(sql + "ORDER BY brand, position")


@_retryable
def save_brand_links(brand, urls):
    """Replace a brand's saved links (empty list removes the brand)."""
    urls = list(dict.fromkeys(u.strip() for u in urls if u.strip()))

    def work(cur):
        cur.execute("SELECT url, source_id FROM saved_links WHERE brand = %s", (brand,))
        known = dict(cur.fetchall())
        cur.execute("DELETE FROM saved_links WHERE brand = %s", (brand,))
        for i, url in enumerate(urls):
            cur.execute("INSERT INTO saved_links (brand, url, source_id, position) "
                        "VALUES (%s, %s, %s, %s)", (brand, url, known.get(url), i))
        return len(urls)
    return _transaction(work)


@_retryable
def set_saved_source_id(url, source_id):
    execute("UPDATE saved_links SET source_id = %s WHERE url = %s", (str(source_id), url))


# ---------------------------------------------------------------------------
# Mobile accounts (mobile_login.py / likes_fetcher_mobile.py)
# ---------------------------------------------------------------------------
MOBILE_PURPOSES = ("likes", "comments")


@_retryable
def upsert_mobile_account(username, password, fakey=None, proxy=None, purpose=None):
    """Add or update an account's login credentials (token/device untouched).
    purpose: 'likes' or 'comments'. A new account without one is 'likes'; an
    existing account keeps its purpose unless one is given."""
    if purpose is not None and purpose not in MOBILE_PURPOSES:
        raise ValueError(f"purpose must be one of {MOBILE_PURPOSES}")
    execute(
        "INSERT INTO mobile_accounts (username, password, fakey, proxy, purpose) "
        "VALUES (%s, %s, %s, %s, COALESCE(%s, 'likes')) "
        "ON CONFLICT (username) DO UPDATE SET password = EXCLUDED.password, "
        "fakey = EXCLUDED.fakey, proxy = EXCLUDED.proxy, "
        "purpose = COALESCE(%s, mobile_accounts.purpose)",
        (username, password, fakey, proxy, purpose, purpose))


@_retryable
def set_mobile_purpose(usernames, purpose):
    """Give accounts a new purpose ('likes' or 'comments'). Returns how many
    accounts changed. Their token, proxy and device stay as they are."""
    if purpose not in MOBILE_PURPOSES:
        raise ValueError(f"purpose must be one of {MOBILE_PURPOSES}")
    def work(cur):
        cur.execute("UPDATE mobile_accounts SET purpose = %s WHERE username = ANY(%s) "
                    "AND purpose <> %s", (purpose, list(usernames), purpose))
        return cur.rowcount
    return _transaction(work)


@_retryable
def mobile_accounts(need_login_only=False):
    """[{username, password, fakey, proxy, device, token, uid}, ...].
    need_login_only=True skips accounts that already have a token."""
    sql = ("SELECT username, password, fakey, proxy, device, token, uid, purpose FROM mobile_accounts")
    if need_login_only:
        sql += " WHERE token IS NULL"
    rows = fetch_all(sql + " ORDER BY username")
    cols = ("username", "password", "fakey", "proxy", "device", "token", "uid", "purpose")
    return [dict(zip(cols, r)) for r in rows]


@_retryable
def save_mobile_login(username, token, uid, device):
    """A successful login: token + the device identity used (reused next time)."""
    execute(
        "UPDATE mobile_accounts SET token = %s, uid = %s, device = %s, "
        "token_minted_at = NOW(), last_attempt_at = NOW(), last_error = NULL WHERE username = %s",
        (token, str(uid) if uid else None, psycopg2.extras.Json(device), username))


@_retryable
def save_mobile_login_failure(username, error):
    execute(
        "UPDATE mobile_accounts SET last_attempt_at = NOW(), last_error = %s WHERE username = %s",
        (str(error)[:500], username))


@_retryable
def active_mobile_tokens():
    """Tokens ready for likes_fetcher_mobile.py to use."""
    rows = fetch_all("SELECT token FROM mobile_accounts WHERE token IS NOT NULL")
    return [r[0] for r in rows]


def active_mobile_accounts(purpose="likes"):
    """[{username, token, proxy}, ...] of one purpose ('likes' or 'comments') -
    each account's own bound proxy, so requests go out the same way its login
    did (not this machine's IP)."""
    rows = fetch_all("SELECT username, token, proxy FROM mobile_accounts "
                     "WHERE token IS NOT NULL AND purpose = %s ORDER BY username", (purpose,))
    return [{"username": r[0], "token": r[1], "proxy": r[2]} for r in rows]