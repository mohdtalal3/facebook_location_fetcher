"""Export numeric-ID authors from fb_authors.db to CSV.

Only FINAL rows: numeric-ID authors whose location check is done
(found or confirmed nothing). Pending rows (NULL = filler hasn't
checked yet) and pfbid-keyed rows are excluded.

Usage:
    python3 export_csv.py                -> fb_authors.csv
    python3 export_csv.py myfile.csv     -> myfile.csv
"""
import csv
import os
import sqlite3
import sys

DB_PATH = "fb_authors.db"


def main():
    if not os.path.exists(DB_PATH):
        print(f"No database found ({DB_PATH}) - run the scraper first.")
        return

    out_path = "fb_authors.csv"
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    if args:
        out_path = args[0]

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row

    rows = conn.execute(
        "SELECT user_id, first_name, last_name, gender, location, status, "
        "last_comment_date, comment_count, updated_at FROM authors "
        "WHERE user_id NOT GLOB 'pfbid*' AND location IS NOT NULL "
        "ORDER BY comment_count DESC, user_id"
    ).fetchall()

    # sources per author: "Name (type ID); Name (type ID)"
    sources_map = {}
    for uid, name, stype, sid in conn.execute(
        "SELECT a.user_id, s.name, s.type, s.source_id FROM author_sources a "
        "JOIN sources s ON s.source_id = a.source_id"
    ):
        label = name or stype or "unknown"
        sources_map.setdefault(uid, []).append(f"{label} ({stype} {sid})")

    with open(out_path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["user_id", "first_name", "last_name", "gender",
                    "location", "status", "last_comment_date",
                    "comment_count", "sources", "updated_at"])
        for r in rows:
            w.writerow([r["user_id"], r["first_name"], r["last_name"],
                        r["gender"], r["location"] or "", r["status"] or "",
                        r["last_comment_date"] or "", r["comment_count"],
                        "; ".join(sources_map.get(r["user_id"], [])),
                        r["updated_at"]])

    located = sum(1 for r in rows if r["location"])
    print(f"Exported {len(rows):,} final numeric-ID authors -> {out_path}")
    print(f"  with location    : {located:,}")
    print(f"  without location : {len(rows) - located:,}")
    print(f"  (pending rows excluded - they're still in the filler queue)")
    print("  sorted by comment count (highest first)")


if __name__ == "__main__":
    main()
