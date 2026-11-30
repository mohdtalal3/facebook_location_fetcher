"""Quick stats for fb_authors.db.

Usage:
    python3 stats.py
"""
import os
import sqlite3

DB_PATH = "fb_authors.db"


def main():
    if not os.path.exists(DB_PATH):
        print(f"No database found ({DB_PATH}) - run the scraper first.")
        return

    conn = sqlite3.connect(DB_PATH)
    q = lambda sql: conn.execute(sql).fetchone()[0]

    total = q("SELECT COUNT(*) FROM authors")
    located = q("SELECT COUNT(*) FROM authors WHERE location IS NOT NULL AND location != ''")
    numeric = q("SELECT COUNT(*) FROM authors WHERE user_id NOT GLOB 'pfbid*'")
    failed = q("SELECT COUNT(*) FROM authors WHERE location = ''")
    pfbid = q("SELECT COUNT(*) FROM authors WHERE user_id GLOB 'pfbid*'")
    pending = q("SELECT COUNT(*) FROM authors WHERE location IS NULL")

    print("=" * 40)
    print("  Total with location      :", f"{located:>9,}")
    print("  Total with numeric ID    :", f"{numeric:>9,}")
    print("  Total failed             :", f"{failed:>9,}")
    print("  Total still pfbid        :", f"{pfbid:>9,}")
    print("  Total pending            :", f"{pending:>9,}")
    print("=" * 40)
    print(f"  (all authors: {total:,})")


if __name__ == "__main__":
    main()
