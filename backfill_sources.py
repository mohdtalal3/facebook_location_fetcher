"""Backfill the sources table from data.txt (ALDI + TJ sections).

Run ON THE SERVER (which reaches Supabase):
    python backfill_sources.py

- Parses data.txt: "ALDI:" section -> brand 'aldi', "TJ" section -> brand 'Trader Joe'
- Extracts source_id per URL (numeric direct; vanity URLs via the 3-attempt
  page fetch through the rotating proxy)
- Upserts into sources: source_id, type, url, brand (name left NULL)
- Existing rows are updated with the correct url/brand (idempotent)
"""
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dotenv import load_dotenv
load_dotenv()

import author_db
from main import extract_group_id_from_url, extract_user_id_from_url


def parse_data_txt(path="data.txt"):
    """-> list of (url, brand)"""
    out = []
    brand = None
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if not line:
            continue
        low = line.lower()
        if low.startswith("aldi"):
            brand = "aldi"
            continue
        if low == "tj" or "trader joe" in low:
            brand = "Trader Joe"
            continue
        if line.startswith("http") and brand:
            out.append((line, brand))
    return out


def main():
    items = parse_data_txt()
    print(f"data.txt: {len(items)} URLs")
    done = 0
    for url, brand in items:
        is_group = "/groups/" in url
        if is_group:
            sid = extract_group_id_from_url(url)
            stype = "group"
        else:
            sid = extract_user_id_from_url(url)
            stype = "page"
        if not sid:
            print(f"  ❌ {url} -> no ID (skipped)")
            continue
        author_db.upsert_source(sid, stype, name=None, url=url, brand=brand)
        done += 1
        print(f"  ✅ {sid:>16} {stype:>5} [{brand}] {url}")
    print(f"\nDone: {done}/{len(items)} sources upserted.")


if __name__ == "__main__":
    main()
