"""Pagination cursor storage - LOCAL per-VM file (cursors.json).

Each VM tracks its own scraping position. Cursors are intentionally NOT
stored in the central Supabase DB - every VM manages its own rotation.
"""
import json
import os
import threading

CURSORS_FILE = "cursors.json"
_lock = threading.Lock()  # all brands save at the same time


def _load():
    if os.path.exists(CURSORS_FILE):
        try:
            with open(CURSORS_FILE) as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def _write(data):
    # write a temp file and swap it in, so a reader never sees a half-written file
    tmp = f"{CURSORS_FILE}.tmp.{threading.get_ident()}"
    with open(tmp, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, CURSORS_FILE)


def save_cursor(kind, key, cursor):
    with _lock:
        data = _load()
        data.setdefault(kind, {})[str(key)] = cursor
        _write(data)


def load_cursor(kind, key):
    return _load().get(kind, {}).get(str(key))


def clear_cursor(kind, key):
    with _lock:
        data = _load()
        if str(key) in data.get(kind, {}):
            data[kind].pop(str(key), None)
            _write(data)
