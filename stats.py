"""Quick stats for the Supabase/Postgres author database.

Usage:
    python3 stats.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import author_db


def main():
    q = lambda sql: author_db.fetch_all(sql)[0][0]

    total = q("SELECT COUNT(*) FROM authors")
    located = q("SELECT COUNT(*) FROM authors WHERE location IS NOT NULL AND location != ''")
    numeric = q("SELECT COUNT(*) FROM authors WHERE user_id NOT LIKE 'pfbid%'")
    failed = q("SELECT COUNT(*) FROM authors WHERE location = ''")
    pfbid = q("SELECT COUNT(*) FROM authors WHERE user_id LIKE 'pfbid%'")
    pending = q("SELECT COUNT(*) FROM authors WHERE location IS NULL")

    print("=" * 40)
    print("  Total with location      :", f"{located:>9,}")
    print("  Total with numeric ID    :", f"{numeric:>9,}")
    print("  Total with no location   :", f"{failed:>9,}")
    print("  Total still pfbid        :", f"{pfbid:>9,}")
    print("  Total pending            :", f"{pending:>9,}")
    print("=" * 40)
    print(f"  (all authors: {total:,})")


if __name__ == "__main__":
    main()
