"""Persist feed pagination cursors so scraping can resume where it left off.

Cursors are stored per source in cursors.json:
    {"group": {"<group_id>": "<cursor>"}, "page": {"<page_id>": "<cursor>"}}

Flow: after each fetched page the cursor is saved; when the feed is
exhausted the cursor is cleared. Passing resume=True to fetch_posts
continues from the last saved cursor.
"""
import json
import os

CURSORS_FILE = "cursors.json"


def _load():
    if os.path.exists(CURSORS_FILE):
        try:
            with open(CURSORS_FILE) as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def _write(data):
    with open(CURSORS_FILE, "w") as f:
        json.dump(data, f, indent=2)


def save_cursor(kind, key, cursor):
    data = _load()
    data.setdefault(kind, {})[str(key)] = cursor
    _write(data)


def load_cursor(kind, key):
    return _load().get(kind, {}).get(str(key))


def clear_cursor(kind, key):
    data = _load()
    if str(key) in data.get(kind, {}):
        data[kind].pop(str(key), None)
        _write(data)
