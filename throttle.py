"""Per-stream rate-limit circuit breaker.

Facebook rate limits per endpoint stream, not globally - empirically,
comment requests keep succeeding while the feed endpoint is throttled.
So each stream pauses independently:

    "feed"      - group/page feed pagination (all groups share it)
    "comments"  - comment + reply requests (all groups share it)
    "locations" - pfbid resolution + /about lookups

When a stream's request detects a rate limit, only THAT stream pauses
(default 10 minutes); the other streams keep working.
"""
import threading
import time

import run_log

_lock = threading.Lock()
_pauses = {}                # channel -> epoch seconds pause ends
_logged = {}                # channel -> last logged window (log once per window)

RATE_LIMIT_MINUTES = 2
PAUSE_MINUTES = {"feed": 0, "comments": 0}  # per stream; 0 = no waiting, just send the next request


def is_rate_limited(text, status_code=None):
    """True when the response is Facebook's rate-limit reply."""
    if status_code == 429:
        return True
    if not text:
        return False
    return "Rate limit exceeded" in text or "1675004" in text


def trigger(channel, minutes=None):
    """Pause one stream for `minutes`. Safe from any thread; the longest
    window wins."""
    if minutes is None:
        minutes = PAUSE_MINUTES.get(channel, RATE_LIMIT_MINUTES)
    with _lock:
        new_until = time.time() + minutes * 60
        if new_until > _pauses.get(channel, 0):
            _pauses[channel] = new_until
        if _logged.get(channel) != _pauses[channel]:
            _logged[channel] = _pauses[channel]
            run_log.log(f"🛑 RATE LIMIT hit on [{channel}] - pausing that stream "
                        f"for {minutes} minutes (other streams keep running)")


def wait_if_paused(channel):
    """Block while THIS stream's pause is active. Call before requests."""
    my = threading.local()
    while True:
        with _lock:
            until = _pauses.get(channel, 0)
        remaining = until - time.time()
        if remaining <= 0:
            return
        if getattr(my, "last_until", 0) != until:
            run_log.log(f"⏳ [{channel}] rate-limit pause - waiting "
                        f"{int(remaining) // 60}m {int(remaining) % 60}s before next request")
            my.last_until = until
        time.sleep(min(remaining, 5))
