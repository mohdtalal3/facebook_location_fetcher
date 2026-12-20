"""Bandwidth per VM: bytes our requests send and receive, saved to vm_usage.

install("comment_fetcher") at the start of a script's main() counts every
requests / curl_cffi call the process makes (all threads). Every FLUSH_EVERY
seconds the counts are ADDED to the row (this VM, today, this script) in one
atomic UPDATE, so many threads, many terminals and many VMs never overwrite
each other. Scripts that end with os._exit must call usage.flush() first.

Not counted: browser traffic (AdsPower), the database, and sessions marked
`_own_proxy = True` (likes_fetcher_mobile's iOS API calls, which use each
account's own static proxy; only its web feedback-id lookup is counted). Sizes are bytes on the wire without TLS overhead.
"""
import atexit
import threading

import author_db

FLUSH_EVERY = 600  # seconds

_lock = threading.Lock()
_pending = [0, 0, 0]  # bytes down, bytes up, requests
_tool = None


def _add(down, up):
    with _lock:
        _pending[0] += down
        _pending[1] += up
        _pending[2] += 1


def _headers_size(headers):
    try:
        return sum(len(k) + len(v) + 4 for k, v in headers.items())
    except Exception:
        return 0


def _patch_requests():
    import requests
    original = requests.Session.send

    def send(self, request, **kwargs):
        resp = original(self, request, **kwargs)
        if getattr(self, "_own_proxy", False):  # an account's own static proxy: not counted
            return resp
        try:
            body = request.body
            up = _headers_size(request.headers) + (len(body) if body else 0)
            raw = getattr(resp.raw, "_fp_bytes_read", None)  # bytes before decompression
            down = _headers_size(resp.headers) + (raw if raw else len(resp.content or b""))
            _add(down, up)
        except Exception:
            pass
        return resp
    requests.Session.send = send


def _patch_curl_cffi():
    from curl_cffi import requests as creq
    original = creq.Session.request

    def request(self, *args, **kwargs):
        resp = original(self, *args, **kwargs)
        try:
            down = resp.response_size or len(resp.content or b"")
            _add(down, resp.request_size + resp.upload_size)
        except Exception:
            pass
        return resp
    creq.Session.request = request


def flush():
    """Add what was counted since the last flush to the database."""
    if not _tool:
        return
    with _lock:
        down, up, count = _pending
        _pending[:] = [0, 0, 0]
    if not count:
        return
    try:
        author_db._transaction(lambda cur: cur.execute("""
            INSERT INTO vm_usage (vm, day, tool, bytes_down, bytes_up, requests)
            VALUES (%s, CURRENT_DATE, %s, %s, %s, %s)
            ON CONFLICT (vm, day, tool) DO UPDATE SET
                bytes_down = vm_usage.bytes_down + EXCLUDED.bytes_down,
                bytes_up   = vm_usage.bytes_up   + EXCLUDED.bytes_up,
                requests   = vm_usage.requests   + EXCLUDED.requests,
                updated_at = now()""", (author_db.VM_NAME, _tool, down, up, count)))
    except Exception:
        with _lock:  # keep the counts for the next try
            _pending[0] += down
            _pending[1] += up
            _pending[2] += count


def _loop():
    stop = threading.Event()
    while not stop.wait(FLUSH_EVERY):
        flush()


def install(tool):
    global _tool
    if _tool:
        return
    _tool = tool
    _patch_requests()
    _patch_curl_cffi()
    threading.Thread(target=_loop, daemon=True, name="usage-flush").start()
    atexit.register(flush)
