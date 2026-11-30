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
    numeric_failed = failed - pfbid_failed
    numeric_located = q("SELECT COUNT(*) FROM authors WHERE user_id NOT GLOB 'pfbid*' AND location IS NOT NULL AND location != ''")
    pfbid_located = q("SELECT COUNT(*) FROM authors WHERE user_id GLOB 'pfbid*' AND location IS NOT NULL AND location != ''")
    posts = q("SELECT COUNT(*) FROM scraped_posts")
    comments = q("SELECT COALESCE(SUM(comment_count), 0) FROM authors")

    print("=" * 62)
    print("  fb_authors.db stats")
    print("=" * 62)
    print(f"  Total authors              : {total:>10,}")
    print(f"  Posts scraped              : {posts:>10,}")
    print(f"  Total comments             : {comments:>10,}")
    print("-" * 62)
    print("  LOCATION STATUS")
    print(f"  Total with location        : {located:>10,}   <- found, done")
    print(f"  Checked, no location       : {failed:>10,}   <- tried once, nothing public, split:")
    print(f"      - numeric ID (converted): {numeric_failed:>9,}   <- permanent ID, final state")
    print(f"      - still pfbid-keyed    : {pfbid_failed:>10,}   <- login wall; reset to retry (TIP below)")
    print(f"  Not checked yet (NULL)     : {pending:>10,}   <- filler queue")
    print(f"  Location coverage          : {located * 100 // max(total, 1):>9}%   <- of all authors")
    print("-" * 62)
    print("  ID CONVERSION (pfbid -> real numeric ID)")
    print(f"    Converted to numeric     : {total - pfbid_total:>10,}   <- permanent ID, done")
    print(f"      - with location        : {numeric_located:>10,}   <- converted AND located")
    print(f"    Still pfbid-keyed        : {pfbid_total:>10,}   <- not converted yet, split:")
    print(f"      - with location        : {pfbid_located:>10,}   <- located but key still pfbid")
    print(f"      - waiting (never tried): {pfbid_pending:>10,}   <- filler will convert these")
    print(f"      - tried, failed        : {pfbid_failed:>10,}   <- login wall; reset to retry (see below)")
    print("=" * 62)
    print("  TIP: retry failed pfbid conversions after throttle fixes:")
    print("       sqlite3 fb_authors.db \"UPDATE authors SET location = NULL")
    print("         WHERE location = '' AND user_id GLOB 'pfbid*';\"")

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
