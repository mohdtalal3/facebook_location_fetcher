"""One-time migration: push existing SQLite data into Supabase/Postgres.

Run this ONCE on the machine that has the SQLite file (e.g. the server):

    python3 migrate_to_supabase.py [path/to/fb_authors.db]

Reads: authors, sources, author_sources, scraped_posts, pfbid_map, cursors
Writes: the same tables in the central Supabase database.
Existing rows in Supabase are kept (counts are NOT double-added - rows are
inserted only if missing, or overwritten with the SQLite values).
"""
import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import author_db


def main():
    db_path = sys.argv[1] if len(sys.argv) > 1 else "fb_authors.db"
    if not os.path.exists(db_path):
        print(f"SQLite file not found: {db_path}")
        return

    lite = sqlite3.connect(db_path)
    lite.row_factory = sqlite3.Row

    def cols(table):
        return [r[1] for r in lite.execute(f"PRAGMA table_info({table})")]

    def rows_of(table, wanted):
        have = cols(table)
        use = [c for c in wanted if c in have]
        out = []
        for r in lite.execute(f"SELECT {', '.join(use)} FROM {table}"):
            d = dict(zip(use, r))
            out.append(tuple(d.get(c) for c in wanted))
        return out

    total = 0

    # authors
    wanted = ["user_id", "first_name", "last_name", "gender", "location",
              "status", "last_comment_date", "comment_count", "updated_at"]
    rows = rows_of("authors", wanted)
    with author_db._lock:
        conn = author_db._get_conn()
        cur = conn.cursor()
        from psycopg2.extras import execute_values
        execute_values(cur, """
            INSERT INTO authors (user_id, first_name, last_name, gender, location,
                                 status, last_comment_date, comment_count, updated_at)
            VALUES %s
            ON CONFLICT (user_id) DO UPDATE SET
                first_name = COALESCE(EXCLUDED.first_name, authors.first_name),
                last_name  = COALESCE(EXCLUDED.last_name,  authors.last_name),
                gender     = COALESCE(EXCLUDED.gender,     authors.gender),
                location   = COALESCE(EXCLUDED.location,   authors.location),
                status     = COALESCE(EXCLUDED.status,     authors.status),
                last_comment_date = COALESCE(EXCLUDED.last_comment_date, authors.last_comment_date),
                comment_count = EXCLUDED.comment_count,
                updated_at = EXCLUDED.updated_at
        """, rows)
        conn.commit()
    total += len(rows)
    print(f"authors: {len(rows)}")

    # sources
    rows = rows_of("sources", ["source_id", "type", "name", "url", "brand"])
    with author_db._lock:
        conn = author_db._get_conn()
        cur = conn.cursor()
        from psycopg2.extras import execute_values
        execute_values(cur, """
            INSERT INTO sources (source_id, type, name, url, brand) VALUES %s
            ON CONFLICT (source_id) DO UPDATE SET
                type = COALESCE(EXCLUDED.type, sources.type),
                name = COALESCE(EXCLUDED.name, sources.name),
                url  = COALESCE(EXCLUDED.url,  sources.url),
                brand = COALESCE(EXCLUDED.brand, sources.brand)
        """, rows)
        conn.commit()
    total += len(rows)
    print(f"sources: {len(rows)}")

    # author_sources
    rows = rows_of("author_sources", ["user_id", "source_id", "first_seen",
                                      "last_seen", "sightings"])
    with author_db._lock:
        conn = author_db._get_conn()
        cur = conn.cursor()
        from psycopg2.extras import execute_values
        execute_values(cur, """
            INSERT INTO author_sources (user_id, source_id, first_seen, last_seen, sightings)
            VALUES %s
            ON CONFLICT (user_id, source_id) DO UPDATE SET
                first_seen = LEAST(first_seen, EXCLUDED.first_seen),
                last_seen  = GREATEST(last_seen, EXCLUDED.last_seen),
                sightings  = author_sources.sightings + EXCLUDED.sightings
        """, rows)
        conn.commit()
    total += len(rows)
    print(f"author_sources: {len(rows)}")

    # scraped_posts
    rows = rows_of("scraped_posts", ["post_id", "post_type", "scraped_at"])
    with author_db._lock:
        conn = author_db._get_conn()
        cur = conn.cursor()
        from psycopg2.extras import execute_values
        execute_values(cur, """
            INSERT INTO scraped_posts (post_id, post_type, scraped_at) VALUES %s
            ON CONFLICT (post_id) DO NOTHING
        """, rows)
        conn.commit()
    total += len(rows)
    print(f"scraped_posts: {len(rows)}")

    # pfbid_map
    rows = rows_of("pfbid_map", ["pfbid", "numeric_id"])
    with author_db._lock:
        conn = author_db._get_conn()
        cur = conn.cursor()
        from psycopg2.extras import execute_values
        execute_values(cur, """
            INSERT INTO pfbid_map (pfbid, numeric_id) VALUES %s
            ON CONFLICT (pfbid) DO UPDATE SET numeric_id = EXCLUDED.numeric_id
        """, rows)
        conn.commit()
    total += len(rows)
    print(f"pfbid_map: {len(rows)}")

    # cursors (SQLite file may or may not have a cursors table)
    if "cursors" in [r[0] for r in lite.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")]:
        rows = rows_of("cursors", ["source_type", "source_id", "cursor"])
        with author_db._lock:
            conn = author_db._get_conn()
            cur = conn.cursor()
            from psycopg2.extras import execute_values
            execute_values(cur, """
                INSERT INTO cursors (source_type, source_id, cursor) VALUES %s
                ON CONFLICT (source_type, source_id) DO UPDATE SET cursor = EXCLUDED.cursor
            """, rows)
            conn.commit()
        total += len(rows)
        print(f"cursors: {len(rows)}")

    print(f"\nMigration complete: {total} rows pushed to Supabase.")


if __name__ == "__main__":
    main()
