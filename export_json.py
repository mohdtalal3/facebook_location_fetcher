"""Export fb_authors.db to JSON.

Usage:
    python3 export_json.py                  -> fb_authors.json
    python3 export_json.py myfile.json      -> myfile.json
    python3 export_json.py --located        -> only authors that have a location
"""
import json
import os
import sqlite3
import sys

DB_PATH = "fb_authors.db"


def main():
    if not os.path.exists(DB_PATH):
        print(f"No database found ({DB_PATH}) - run the scraper first.")
        return

    out_path = "fb_authors.json"
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if args:
        out_path = args[0]
    only_located = "--located" in sys.argv

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row

    sql = ("SELECT user_id, first_name, last_name, gender, location, "
           "comment_count, updated_at FROM authors")
    if only_located:
        sql += " WHERE location IS NOT NULL AND location != ''"
    sql += " ORDER BY comment_count DESC, user_id"

    rows = [dict(r) for r in conn.execute(sql)]

    data = {
        "exported_at": __import__("datetime").datetime.now().isoformat(timespec="seconds"),
        "total_authors": len(rows),
        "authors": rows,
    }

    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    located = sum(1 for r in rows if r["location"])
    print(f"Exported {len(rows):,} authors -> {out_path}")
    print(f"  with location: {located:,}")
    print(f"  sorted by comment count (highest first)")


if __name__ == "__main__":
    main()
