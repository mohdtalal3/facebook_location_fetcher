"""Per-source run logging (thread-aware).

Each group / page gets its own log file under logs/:
    logs/group_<group_id>.log
    logs/page_<page_id>.log

The current source is THREAD-LOCAL, so parallel producers/consumers can
each log to their own group's file. Every log() line goes to the console
AND is appended to the calling thread's source file with a timestamp.
"""
import logging
import os
import sys
import threading

# Windows consoles default to cp1252 and raise UnicodeEncodeError on
# emoji/box-drawing characters - force UTF-8 with safe fallback
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

_tls = threading.local()
_loggers = {}
_loggers_lock = threading.Lock()


def _logger_for(path):
    with _loggers_lock:
        lg = _loggers.get(path)
        if lg is None:
            lg = logging.getLogger(f"fb_scraper.{path}")
            lg.setLevel(logging.INFO)
            lg.propagate = False
            if not lg.handlers:
                fh = logging.FileHandler(path, encoding="utf-8", errors="replace")
                fh.setFormatter(
                    logging.Formatter("%(asctime)s | %(message)s", "%Y-%m-%d %H:%M:%S")
                )
                lg.addHandler(fh)
            _loggers[path] = lg
        return lg


def set_source(kind, key):
    """Route THIS thread's logging to logs/<kind>_<key>.log."""
    os.makedirs("logs", exist_ok=True)
    path = os.path.join("logs", f"{kind}_{key}.log")
    _tls.path = path
    _tls.logger = _logger_for(path)


def log(msg):
    print(msg)
    lg = getattr(_tls, "logger", None)
    if lg is not None:
        lg.info(msg)
