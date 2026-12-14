"""Pagination cursor storage - LOCAL per-machine files, one per group/page.

    cursors/group_<id>.txt
    cursors/page_<id>.txt

Every source has its own file, so all brands can save at the same time
without touching each other. Each file is written to a temp name and swapped
in, so a reader never sees a half-written cursor. Cursors are intentionally
NOT stored in the central database - every machine manages its own rotation.

An old cursors.json (one big file) is moved into this folder on first use.
"""
import json
import os
import re
import threading

CURSORS_DIR = "cursors"
LEGACY_FILE = "cursors.json"

_migrate_lock = threading.Lock()
_migrated = False


def _path(kind, key):
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{kind}_{key}")
    return os.path.join(CURSORS_DIR, f"{name}.txt")


def _write(path, text):
    os.makedirs(CURSORS_DIR, exist_ok=True)
    tmp = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp, "w") as f:
        f.write(text)
    os.replace(tmp, path)


def _migrate():
    """Once per run: split the old cursors.json into one file per source."""
    global _migrated
    if _migrated:
        return
    with _migrate_lock:
        if _migrated:
            return
        if os.path.exists(LEGACY_FILE):
            try:
                with open(LEGACY_FILE) as f:
                    old = json.load(f)
                for kind, items in old.items():
                    for key, cursor in items.items():
                        path = _path(kind, key)
                        if cursor and not os.path.exists(path):  # never overwrite a newer one
                            _write(path, str(cursor))
                os.replace(LEGACY_FILE, LEGACY_FILE + ".migrated")
            except Exception:
                pass  # unreadable old file: leave it, start those sources from the top
        _migrated = True


def save_cursor(kind, key, cursor):
    _migrate()
    _write(_path(kind, key), str(cursor))


def load_cursor(kind, key):
    _migrate()
    try:
        with open(_path(kind, key)) as f:
            return f.read().strip() or None
    except FileNotFoundError:
        return None


def clear_cursor(kind, key):
    _migrate()
    try:
        os.remove(_path(kind, key))
    except FileNotFoundError:
        pass
