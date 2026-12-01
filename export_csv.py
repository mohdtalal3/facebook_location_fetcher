"""Export numeric-ID authors from fb_authors.db to CSV.

Only FINAL rows: numeric-ID authors whose location check is done
(found or confirmed nothing). Pending rows (NULL = filler hasn't
checked yet) and pfbid-keyed rows are excluded.

Usage:
    python3 export_csv.py                     -> fb_authors.csv (all brands)
    python3 export_csv.py --brand aldi        -> only authors from 'aldi' sources
    python3 export_csv.py myfile.csv --brand tj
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
    brand = None
    if "--brand" in sys.argv:
        idx = sys.argv.index("--brand")
        if idx + 1 < len(sys.argv):
            brand = sys.argv[idx + 1].strip().lower()

    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row

    # brand filter: authors that have at least one author_sources row in a
    # source tagged with this brand
    brand_join = ""
    brand_params = []
    if brand:
        brand_join = (
            " AND user_id IN (SELECT a.user_id FROM author_sources a "
            "JOIN sources s ON s.source_id = a.source_id WHERE LOWER(s.brand) = ?)"
        )
        brand_params = [brand]

    rows = conn.execute(
        "SELECT user_id, first_name, last_name, gender, location, status, "
        "last_comment_date, comment_count, updated_at FROM authors "
        "WHERE user_id NOT GLOB 'pfbid*' AND location IS NOT NULL "
        + brand_join +
        " ORDER BY comment_count DESC, user_id",
        brand_params,
    ).fetchall()

    # sources per author: "Name (type ID); Name (type ID)" (+ brand filter)
    sources_map = {}
    squery = ("SELECT a.user_id, s.name, s.type, s.source_id, s.brand "
              "FROM author_sources a JOIN sources s ON s.source_id = a.source_id")
    sparams = []
    if brand:
        squery += " WHERE LOWER(s.brand) = ?"
        sparams = [brand]
    for uid, name, stype, sid, sbrand in conn.execute(squery, sparams):
        label = name or stype or "unknown"
        src = f"{label} ({stype} {sid})"
        if sbrand:
            src += f" [{sbrand}]"
        sources_map.setdefault(uid, []).append(src)

    with open(out_path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["user_id", "first_name", "last_name", "gender", "brand",
                    "location", "status", "last_comment_date",
                    "comment_count", "sources", "updated_at"])
        for r in rows:
            srcs = sources_map.get(r["user_id"], [])
            # per-brand runs: the brand column is simply the exported brand
            brands = brand if brand else ", ".join(
                sorted({s.split("[")[-1].rstrip("]") for s in srcs if "[" in s}))
            w.writerow([r["user_id"], r["first_name"], r["last_name"],
                        r["gender"], brands, r["location"] or "",
                        r["status"] or "", r["last_comment_date"] or "",
                        r["comment_count"], "; ".join(srcs), r["updated_at"]])

    located = sum(1 for r in rows if r["location"])
    print(f"Exported {len(rows):,} final numeric-ID authors -> {out_path}"
          + (f" (brand: {brand})" if brand else ""))
    print(f"  with location    : {located:,}")
    print(f"  without location : {len(rows) - located:,}")
    print(f"  (pending rows excluded - they're still in the filler queue)")
    print("  sorted by comment count (highest first)")

    located = sum(1 for r in rows if r["location"])
    print(f"Exported {len(rows):,} final numeric-ID authors -> {out_path}")
    print(f"  with location    : {located:,}")
    print(f"  without location : {len(rows) - located:,}")
    print(f"  (pending rows excluded - they're still in the filler queue)")
    print("  sorted by comment count (highest first)")


if __name__ == "__main__":
    main()
