import os
import random
import requests
from dotenv import load_dotenv
from run_log import mask

load_dotenv()

STATIC_PORT_MIN = 10000
STATIC_PORT_MAX = 10000


def _replace_trailing_port(proxy_url: str, port: int) -> str:
    """Replace only the last :port part of a proxy URL if present."""
    head, sep, tail = proxy_url.rpartition(':')
    if not sep or not tail.isdigit():
        return proxy_url
    return f"{head}:{port}"


def _build_proxy_dict(proxy_url: str):
    return {'http': proxy_url, 'https': proxy_url}


def rotate_static_proxy():
    """
    Pick a brand-new random static port and return a fresh proxy dict.
    Call this whenever a static proxy appears blocked or unreachable.
    Returns None if STATIC_PROXY (or fallback PROXY) is not configured.
    """
    proxy_base = os.getenv('STATIC_PROXY', '').strip() or os.getenv('PROXY', '').strip()
    if not proxy_base:
        return None

    port = random.randint(STATIC_PORT_MIN, STATIC_PORT_MAX)
    proxy_url = _replace_trailing_port(proxy_base, port)
    print(f"  🔁 Static proxy rotated → new port {port}  ({mask(proxy_url)})")
    return _build_proxy_dict(proxy_url)


def refresh_proxy(current=None):
    """
    Called after a failed request. Returns a fresh proxy dict, or None to
    keep the current one.

    - Rotating proxy: the gateway already assigns a new IP per request, so
      there is nothing to rotate - just retry with the same URL.
    - Static proxy: rotate the port.
    """
    rotating = os.getenv('ROTATING_PROXY', '').strip() or os.getenv('PROXY', '').strip()
    cur = current.get('http') if isinstance(current, dict) else None

    if cur is None:
        return None  # no proxy in use, nothing to rotate

    if rotating and cur == rotating:
        print("  🔄 Rotating proxy: gateway assigns a fresh IP per request — just retrying")
        return None

    return rotate_static_proxy()


def is_proxy_infra_error(exc=None, status_code=None) -> bool:
    """
    True when the *proxy itself* is broken / unreachable / rejected the conn.
    HTTP 407 = proxy auth required (credentials wrong or expired)
    ProxyError / tunnel / connection refused = proxy host down or port dead
    """
    if status_code == 407:
        return True
    if exc is not None:
        if isinstance(exc, (requests.exceptions.ProxyError,
                            requests.exceptions.ConnectionError)):
            return True
        msg = str(exc).lower()
        if any(k in msg for k in ('proxy', '407', 'tunnel', 'connection refused',
                                   'cannot connect to proxy', 'eof occurred')):
            return True
    return False


def is_ip_blocked(status_code=None, response_text=None) -> bool:
    """
    True when Facebook itself rejected the request due to the outgoing IP.
    403 = IP banned / geo-blocked
    429 = rate-limited / too many requests from this IP
    503 = service unavailable (often a soft IP block or overload)
    Facebook sometimes also returns 200 with a checkpoint/login-wall body.
    """
    if status_code in (403, 429, 503):
        return True
    if response_text:
        txt = response_text[:500].lower()
        if any(k in txt for k in ('checkpoint', 'login_required',
                                   'you must log in', 'blocked')):
            return True
    return False


# Keep old name as alias so callers we haven't updated yet still work
is_proxy_error = is_proxy_infra_error


def select_proxy(has_cookies: bool):
    """
    Return a requests-compatible proxy dict, choosing the mode based on
    whether a cookie session is active.

    has_cookies=True  → static proxy from STATIC_PROXY (country can already be
                        embedded in username, e.g. __cr.fr), used as-is first.
                        Port is changed later only if retry logic rotates proxy.
    has_cookies=False → rotating proxy from ROTATING_PROXY as-is.

    Backward compatibility:
    - If ROTATING_PROXY is missing, falls back to PROXY for rotating mode.
    - If STATIC_PROXY is missing, falls back to PROXY for static mode.
    """
    rotating_proxy = os.getenv('ROTATING_PROXY', '').strip() or os.getenv('PROXY', '').strip()
    static_proxy = os.getenv('STATIC_PROXY', '').strip() or os.getenv('PROXY', '').strip()

    if has_cookies:
        if not static_proxy:
            print("⚠️  No STATIC_PROXY configured — requests will be made without a proxy")
            return None

        proxy_url = static_proxy
        print("🔒 Proxy mode : STATIC  (cookie-based session, fixed IP)")
        print("   Initial port: using STATIC_PROXY as configured")
        print(f"   Proxy URL   : {mask(proxy_url)}")
        return _build_proxy_dict(proxy_url)

    if not rotating_proxy:
        print("⚠️  No PROXY configured — requests will be made without a proxy")
        return None

    print("🔄 Proxy mode : ROTATING  (no cookies, rotating IP per request)")
    print(f"   Proxy URL   : {mask(rotating_proxy)}")
    return _build_proxy_dict(rotating_proxy)


# Headers of a browser's own background (XHR) request to Facebook, copied from
# a real Chrome 158 logged-out feed request (HAR). Used with
# default_headers=False, because curl_cffi's defaults are those of opening a
# PAGE (sec-fetch-mode navigate, accept text/html, upgrade-insecure-requests ...).
XHR_HEADERS = {
    "accept": "*/*",
    "accept-language": "en-US,en;q=0.9",
    "content-type": "application/x-www-form-urlencoded",
    "origin": "https://www.facebook.com",
    "priority": "u=1, i",
    "sec-ch-prefers-color-scheme": "dark",
    "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
    "sec-ch-ua-full-version-list": ('"Chromium";v="158.0.8127.88", "Not.A/Brand";v="24.0.0.0", '
                                    '"Google Chrome";v="158.0.8127.88"'),
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-model": '""',
    "sec-ch-ua-platform": '"macOS"',
    "sec-ch-ua-platform-version": '"15.0.0"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "user-agent": ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"),
    "x-asbd-id": "359341",
}
