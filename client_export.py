"""Convert scraped post JSON(s) into the client's flat person format.

Usage:
    python3 client_export.py <post_json_or_folder> [more...] [output.json]

Output record format:
    {"comment", "user_id", "first_name", "last_name", "location"}

One record per unique person (numeric user ids first). location combines
current city + hometown: "Woodstock Georgia, Columbus Ohio".
"""
import json
import os
import sys


def split_name(full_name):
    if not full_name:
        return None, None
    parts = str(full_name).strip().split(" ", 1)
    return parts[0], (parts[1] if len(parts) > 1 else None)


def person_record(text, author):
    first, last = split_name(author.get("author"))
    # combine current city + hometown: "Woodstock Georgia, Columbus Ohio"
    loc_parts = [p for p in (author.get("author_location"), author.get("author_hometown")) if p]
    location = ", ".join(loc_parts) if loc_parts else None
    uid = int(author["author_id"]) if str(author.get("author_id") or "").isdigit() else author.get("author_id")
    return {
        "comment": text or "",
        "user_id": uid,
        "first_name": first,
        "last_name": last,
        "location": location,
    }


def convert(post_json):
    records = []
    seen_users = set()
    for c in post_json.get("comments", []):
        if c.get("author_id"):
            uid = str(c["author_id"])
            if uid not in seen_users:
                seen_users.add(uid)
                records.append(person_record(c.get("text"), c))
        for r in c.get("replies") or []:
            if r.get("author_id"):
                uid = str(r["author_id"])
                if uid not in seen_users:
                    seen_users.add(uid)
                    records.append(person_record(r.get("text"), r))
    return records


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a.strip()]
    if not args:
        print("Usage: python3 client_export.py <post_json_or_folder> [more...] [output.json]")
        sys.exit(1)

    # last arg is the output file if it doesn't exist as an input
    out = None
    srcs = []
    for a in args:
        if (a.endswith("_client.json") or not os.path.exists(a)) and len(args) > 1 and a == args[-1]:
            out = a
        else:
            srcs.append(a)
    if out is None and len(srcs) > 1:
        out = "client_merged.json"

    # expand folders into post JSONs (skip client exports)
    files = []
    for s in srcs:
        if os.path.isdir(s):
            for root, _, names in os.walk(s):
                files += [os.path.join(root, n) for n in sorted(names)
                          if n.endswith(".json") and not n.endswith("_client.json")]
        elif s.endswith(".json"):
            files.append(s)
        else:
            print(f"⚠️  Skipping non-JSON input: {s}")

    if not files:
        print("No post JSON files found.")
        sys.exit(1)

    records = []
    seen_users = set()
    for f in files:
        with open(f, encoding="utf-8") as fh:
            post_json = json.load(fh)
        for rec in convert(post_json):
            uid = str(rec["user_id"])
            if uid not in seen_users:
                seen_users.add(uid)
                records.append(rec)

    # numeric user ids first (real profile ids), pfbid-string ids after
    records.sort(key=lambda r: 0 if isinstance(r["user_id"], int) else 1)

    with open(out, "w", encoding="utf-8") as fh:
        json.dump(records, fh, ensure_ascii=False, indent=2)

    print(f"✅ {len(records)} unique records from {len(files)} post(s) -> {out}")
