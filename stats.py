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
    pending = q("SELECT COUNT(*) FROM authors WHERE location IS NULL")
    failed = q("SELECT COUNT(*) FROM authors WHERE location = ''")
    pfbid_total = q("SELECT COUNT(*) FROM authors WHERE user_id GLOB 'pfbid*'")
    pfbid_pending = q("SELECT COUNT(*) FROM authors WHERE user_id GLOB 'pfbid*' AND location IS NULL")
    pfbid_failed = q("SELECT COUNT(*) FROM authors WHERE user_id GLOB 'pfbid*' AND location = ''")
    posts = q("SELECT COUNT(*) FROM scraped_posts")
    comments = q("SELECT COALESCE(SUM(comment_count), 0) FROM authors")

    print("=" * 52)
    print("  fb_authors.db stats")
    print("=" * 52)
    print(f"  Total authors              : {total:>10,}")
    print(f"  With location              : {located:>10,}  ({located * 100 // max(total, 1)}%)")
    print(f"  Pending (NULL)             : {pending:>10,}")
    print(f"  Failed ('')                : {failed:>10,}")
    print(f"  Posts scraped              : {posts:>10,}")
    print(f"  Total comments             : {comments:>10,}")
    print("-" * 52)
    print(f"  ID conversion (pfbid -> numeric):")
    print(f"    Still pfbid-keyed        : {pfbid_total:>10,}")
    print(f"      - waiting for filler   : {pfbid_pending:>10,}")
    print(f"      - tried, failed        : {pfbid_failed:>10,}")
    print(f"    Converted to numeric     : {total - pfbid_total:>10,}")
    print("=" * 52)

    if located:
        print("\nTop locations:")
        for loc, n in conn.execute(
            "SELECT location, COUNT(*) FROM authors "
            "WHERE location IS NOT NULL AND location != '' "
            "GROUP BY location ORDER BY COUNT(*) DESC LIMIT 10"
        ):
            print(f"  {n:>4}  {loc}")


if __name__ == "__main__":
    main()
