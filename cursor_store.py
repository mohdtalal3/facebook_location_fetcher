"""Pagination cursor storage - now in the central Supabase/Postgres DB,
so cursors are shared across all VMs (per source_type + source_id)."""
import author_db


def save_cursor(kind, key, cursor):
    author_db.execute(
        """
        INSERT INTO cursors (source_type, source_id, cursor) VALUES (%s, %s, %s)
        ON CONFLICT (source_type, source_id) DO UPDATE SET cursor = EXCLUDED.cursor
        """,
        (kind, str(key), cursor),
    )


def load_cursor(kind, key):
    rows = author_db.fetch_all(
        "SELECT cursor FROM cursors WHERE source_type = %s AND source_id = %s",
        (kind, str(key)),
    )
    return rows[0][0] if rows else None


def clear_cursor(kind, key):
    author_db.execute(
        "DELETE FROM cursors WHERE source_type = %s AND source_id = %s",
        (kind, str(key)),
    )
