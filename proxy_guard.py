"""Stop the whole process when the shared proxy answers 407.

407 (Proxy Authentication Required) means the proxy is finished or its login is
wrong, so every further request would fail and burn attempts. install() watches
every requests / curl_cffi call; on the first 407 it stops all workers the same
way Ctrl+C does (the script gives its unfinished work back), and exits for sure
after FORCE_EXIT_AFTER seconds. Sessions marked `_own_proxy = True` (an account's
own static proxy) are left alone.
"""
import _thread
import os
import threading

import run_log

FORCE_EXIT_AFTER = 60  # seconds the script gets to stop cleanly

_tripped = threading.Event()


class ProxyStopped(RuntimeError):
    """The shared proxy answered 407; nothing is sent any more."""


def is_tripped():
    return _tripped.is_set()


def is_407(text):
    text = str(text).lower()
    return "407" in text and any(k in text for k in ("proxy", "tunnel", "connect"))


def _force_exit():
    try:
        import usage
        usage.flush()
    except Exception:
        pass
    os._exit(3)


def trip(reason):
    if _tripped.is_set():
        return
    _tripped.set()
    msg = ("🛑 the proxy answered 407 (Proxy Authentication Required): it is finished or its "
           f"login is wrong. Stopping all workers. ({str(reason)[:120]})")
    print(msg, flush=True)
    try:
        run_log.log(msg)
    except Exception:
        pass
    timer = threading.Timer(FORCE_EXIT_AFTER, _force_exit)
    timer.daemon = True
    timer.start()
    _thread.interrupt_main()


def _patch_requests():
    import requests
    original = requests.Session.send

    def send(self, request, **kwargs):
        if getattr(self, "_own_proxy", False):
            return original(self, request, **kwargs)
        if _tripped.is_set():
            raise ProxyStopped("stopped: the proxy answered 407")
        try:
            resp = original(self, request, **kwargs)
        except Exception as e:
            if is_407(e):
                trip(e)
            raise
        if resp.status_code == 407:
            trip("HTTP 407")
        return resp
    requests.Session.send = send


def _patch_curl_cffi():
    from curl_cffi import requests as creq
    original = creq.Session.request

    def request(self, *args, **kwargs):
        if getattr(self, "_own_proxy", False):
            return original(self, *args, **kwargs)
        if _tripped.is_set():
            raise ProxyStopped("stopped: the proxy answered 407")
        try:
            resp = original(self, *args, **kwargs)
        except Exception as e:
            if is_407(e):
                trip(e)
            raise
        if resp.status_code == 407:
            trip("HTTP 407")
        return resp
    creq.Session.request = request


def install():
    if getattr(install, "done", False):
        return
    install.done = True
    _patch_requests()
    _patch_curl_cffi()
