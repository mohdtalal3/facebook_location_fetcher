"""Global rate-limit circuit breaker.

When ANY request detects Facebook's rate limit ("Rate limit exceeded" /
code 1675004 / HTTP 429), trigger() pauses ALL scraping threads - post
producers, comment workers, location filler - for a backoff window
(default 10 minutes). Threads call wait_if_paused() before requests and
sleep until the window expires.

This turns rate-limit hits into self-healing pauses instead of dead runs.
"""
import threading
import time

import run_log

_lock = threading.Lock()
_pause_until = 0.0          # epoch seconds; 0 = no pause
_logged_until = 0.0         # only log the trigger once per window

RATE_LIMIT_MINUTES = 10


def is_rate_limited(text, status_code=None):
    """True when the response is Facebook's rate-limit reply."""
    if status_code == 429:
        return True
    if not text:
        return False
    return "Rate limit exceeded" in text or "1675004" in text


def trigger(minutes=RATE_LIMIT_MINUTES):
    """Pause everything for `minutes`. Safe to call from any thread;
    the longest window wins."""
    global _pause_until, _logged_until
    with _lock:
        new_until = time.time() + minutes * 60
        if new_until > _pause_until:
            _pause_until = new_until
        if _logged_until != _pause_until:
            _logged_until = _pause_until
            run_log.log(f"🛑 RATE LIMIT hit - pausing ALL scraping for {minutes} minutes "
                        f"(post fetching, comment scraping, location filler)")


def wait_if_paused():
    """Block while a rate-limit pause is active. Call before requests."""
    tls = threading.local()
    my = getattr(wait_if_paused, "_tls", None)
    while True:
        with _lock:
            until = _pause_until
        remaining = until - time.time()
        if remaining <= 0:
            return
        if my is None:
            my = threading.local()
            wait_if_paused._tls = my
        if getattr(my, "last_until", 0) != until:
            run_log.log(f"⏳ Rate-limit pause active - waiting "
                        f"{int(remaining) // 60}m {int(remaining) % 60}s before next request")
            my.last_until = until
        time.sleep(min(remaining, 5))
