"""Per-source run logging.

Each group / page gets its own log file under logs/:
    logs/group_<group_id>.log
    logs/page_<page_id>.log

Every log() line goes to the console AND is appended to the current
source's file with a timestamp. Call set_source() when processing of a
new group/page starts.
"""
import logging
import os
import threading

logger = logging.getLogger("fb_scraper")
logger.setLevel(logging.INFO)
logger.propagate = False

if not logger.handlers:
    _console = logging.StreamHandler()
    _console.setFormatter(logging.Formatter("%(message)s"))
    logger.addHandler(_console)

_lock = threading.Lock()
_file_handler = None


def set_source(kind, key):
    """Route logging to logs/<kind>_<key>.log from now on."""
    global _file_handler
    with _lock:
        if _file_handler is not None:
            logger.removeHandler(_file_handler)
            _file_handler.close()
        os.makedirs("logs", exist_ok=True)
        path = os.path.join("logs", f"{kind}_{key}.log")
        _file_handler = logging.FileHandler(path)
        _file_handler.setFormatter(
            logging.Formatter("%(asctime)s | %(message)s", "%Y-%m-%d %H:%M:%S")
        )
        logger.addHandler(_file_handler)


def log(msg):
    logger.info(msg)
