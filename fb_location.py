"""
Facebook profile location lookup by user ID (or username).

Analyzed from www.facebook.com.har (logged-out visit to a profile's /about page):
the location data ("Lives in ...", "From ...") is embedded directly in the HTML
of https://www.facebook.com/<id>/about as Relay/GraphQL normalization JSON:

    "text":"Lives in Karachi, Pakistan"},"field_type":"current_city",...
    "text":"From Karachi, Pakistan"},"field_type":"hometown",...

No tokens or cookies needed. A proxy can be set via .env:
    SCRAPPER_PROXY=http://user:pass@host:port

Usage:
    python fb_location.py 799828081              # single lookup
    python fb_location.py arsalan.shamsi --json  # machine-readable output
    python fb_location.py --file ids.txt         # async batch, 20 at a time
    python fb_location.py --file ids.txt -c 10 -o results.csv
"""

import argparse
import csv
import json
import os
import re
import sys
import threading
from urllib.parse import urljoin

from curl_cffi import requests as curl_requests

# impersonation targets (curl_cffi): paired with our User-Agents
IMPERSONATE_DESKTOP = "chrome116"   # desktop Chrome — matches BROWSER_HEADERS
IMPERSONATE_MOBILE = "safari15_5"   # Safari — closest match to our iPhone UA
from dotenv import load_dotenv

load_dotenv()

DESKTOP_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# Full browser-like header set — required, otherwise FB returns a 400 error page
BROWSER_HEADERS = {
    "User-Agent": DESKTOP_UA,
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
}

# "text":"Lives in Karachi, Pakistan"},"field_type":"current_city"
FIELD_RE = re.compile(
    r'"text":"((?:[^"\\]|\\.)*)"\s*}\s*,\s*"field_type":"(current_city|hometown)"'
)
# escaped variant inside HTML script blobs: \"text\":\"...\"},\"field_type\":\"...\"
FIELD_RE_ESCAPED = re.compile(
    r'\\"text\\":\\"((?:[^"\\]|\\.)*)\\"\\s*}\\s*,\\s*\\"field_type\\":\\"(current_city|hometown)\\"'
)

# m.facebook.com renders location server-side (www loads it client-side):
#   aria-label="Location,   Stow, Ohio"   (About > Personal details row)
#   aria-label="Stow, OH"                 (profile header line)
MOBILE_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 "
    "(KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
)
MOBILE_LOCATION_RE = re.compile(r'aria-label="(?:Location|Current [Cc]ity|Current [Tt]own),\s*([^"]+)"')
MOBILE_HOMETOWN_RE = re.compile(r'aria-label="Hometown,\s*([^"]+)"')
MOBILE_HEADER_CITY_RE = re.compile(r'aria-label="\s*([A-Za-z .\'-]+,\s*[A-Za-z .\'()-]+)"')
# the Personal-details row renders the city as a styled span
MOBILE_SPAN_LOCATION_RE = re.compile(
    r'white-space:pre-wrap;overflow-wrap:break-word">([A-Za-z .\'-]+,\s*[A-Za-z .\'()-]+)</span>'
)

# stub pages redirect via JS: window.location.replace("...&hpir=1...")
JS_REDIRECT_RE = re.compile(r'window\.location\.replace\("((?:[^"\\]|\\.)*)"\)')

# generic fallback: ANY Facebook location phrasing followed by a place-like
# value, anywhere in the page - catches render variants the specific
# attribute regexes miss. "Lives in/Current city/Moved to" -> current_city;
# "From/Hometown/Home town" -> hometown.
_PLACE = r"[A-Z][A-Za-z .'\u2019()-]+(?:,\s*[A-Z][A-Za-z .'\u2019()-]+)*"
GENERIC_LOCATION_RE = re.compile(
    r'(?:Lives in|Moved to|Current [Cc]ity|Hometown|Home [Tt]own|From)'
    r'(?:[:>\s"]+|,\s*)(' + _PLACE + r')'
)

# numeric id from the mobile redirect URL:
#   https://m.facebook.com/p/Sue-Nelson-61569914051064/?...
#   https://m.facebook.com/profile.php?id=61569914051064
PFBID_REDIRECT_RE = re.compile(r'/(?:p/[^/?]*-(\d+)(?:/|\?|$)|profile\.php\?id=(\d+))')

# Proxy from .env: SCRAPPER_PROXY=http://user:pass@host:port
_proxy_url = os.getenv("ROTATING_PROXY", "").strip()
PROXIES = {"http://": _proxy_url, "https://": _proxy_url} if _proxy_url else None
REQUESTS_PROXIES = {"http": _proxy_url, "https": _proxy_url} if _proxy_url else None


def _clean(s: str) -> str:
    return s.replace("\\/", "/").replace('\\"', '"').replace("\\\\", "\\")


def _generic_location_scan(text: str) -> dict:
    """Last-resort scan: find ANY 'keyword + place' phrasing anywhere in the
    page (Lives in / From / Current city / Hometown / Moved to) and classify
    it. Catches render variants the specific attribute regexes miss."""
    fields = {}
    for m in GENERIC_LOCATION_RE.finditer(text):
        value = re.sub(r"\s+", " ", m.group(1)).strip()
        keyword = m.group(0)[: m.start(1) - m.start(0)].lower()
        if "from" in keyword or "hometown" in keyword or "home town" in keyword:
            fields.setdefault("hometown", value)
        else:
            fields.setdefault("current_city", value)
        if "current_city" in fields and "hometown" in fields:
            break
    return fields


def _extract_fields(text: str) -> dict:
    """Pull current_city / hometown records out of the /about page HTML."""
    fields = {}
    for pattern in (FIELD_RE, FIELD_RE_ESCAPED):
        for value, ftype in pattern.findall(text):
            fields.setdefault(ftype, _clean(value))
        if fields:
            break
    if not fields:
        fields = {k: v for k, v in _generic_location_scan(text).items()
                  if _looks_like_place(v)}
    return fields


def about_url(user_id: str) -> str:
    if user_id.isdigit():
        return f"https://www.facebook.com/profile.php?id={user_id}&sk=about"
    return f"https://www.facebook.com/{user_id}/about"


def mobile_url(user_id: str) -> str:
    if user_id.isdigit():
        return f"https://m.facebook.com/profile.php?id={user_id}"
    return f"https://m.facebook.com/{user_id}"


def _looks_like_place(value: str) -> bool:
    """Reject UI strings that happen to contain a comma ('Get the full
    experience, Keep exploring in the app'). No length or comma limits -
    the UI-verb word list does the filtering."""
    v = re.sub(r"\s+", " ", value).strip()
    if not v:
        return False
    lv = v.lower()
    if lv.startswith(("hometown,", "social media,")):  # other rows' labels
        return False
    bad = ("see ", "get ", "keep ", "explore", "click", "tap ", "join ",
           "learn", "sign ", "log ", "the app", "people are", "what ",
           "about", "listing", "loving", "talking", "http", "www")
    return not any(b in lv for b in bad)


def _extract_mobile_fields(html: str) -> dict:
    """Pull the location from a full m.facebook.com profile page."""
    fields = {}
    m = MOBILE_LOCATION_RE.search(html)
    if m:
        fields["current_city"] = re.sub(r"\s+", " ", m.group(1)).strip()
    m = MOBILE_HOMETOWN_RE.search(html)
    if m:
        fields["hometown"] = re.sub(r"\s+", " ", m.group(1)).strip()
    if "current_city" not in fields:
        # bare aria-label variant ("  Saginaw, Michigan") or the styled
        # span in the Personal-details row - full state names allowed,
        # UI strings rejected
        m = MOBILE_HEADER_CITY_RE.search(html) or MOBILE_SPAN_LOCATION_RE.search(html)
        if m and _looks_like_place(m.group(1)):
            fields["current_city"] = re.sub(r"\s+", " ", m.group(1)).strip()
    if not fields:
        fields = {k: v for k, v in _generic_location_scan(html).items()
                  if _looks_like_place(v)}
    return fields


def resolve_pfbid(pfbid: str, cookies: dict | None = None) -> dict:
    """Resolve a pfbid author id to its numeric user id + location in ONE
    logged-out request to m.facebook.com: the redirect URL contains the
    numeric id, the page contains the location."""
    r = _mobile_get(f"https://m.facebook.com/{pfbid}", cookies=cookies)
    r.raise_for_status()

    numeric = None
    m = PFBID_REDIRECT_RE.search(r.url)
    if m:
        numeric = m.group(1) or m.group(2)
    if not numeric:
        # fb://profile/<id> app-link meta tag (present even when the
        # redirect keeps a pfbid URL), then userID as fallback
        m2 = (re.search(r'fb://profile/(\d+)', r.text)
              or re.search(r'"userID":"(\d+)"', r.text))
        if m2:
            numeric = m2.group(1)

    fields = _extract_mobile_fields(r.text)
    if not numeric and not fields:
        raise ValueError(
            f"Could not resolve pfbid {pfbid[:25]}... "
            f"(no numeric id or location in response)"
        )
    return {"id": numeric or pfbid, "status": "ok", **fields}


def _get_with_rate_limit(url, headers, cookies=None, attempts=2, impersonate=None):
    """GET that respects the location stream's rate-limit pause: waits before
    the request; if the response is a rate-limit reply, triggers the pause
    for the location stream and retries once after it clears.

    Uses curl_cffi browser impersonation (defeats TLS fingerprint detection)."""
    import throttle
    for attempt in range(attempts):
        throttle.wait_if_paused("locations")
        r = curl_requests.get(url, headers=headers, cookies=cookies,
                              proxies=REQUESTS_PROXIES, timeout=30,
                              impersonate=impersonate)
        if throttle.is_rate_limited(r.text, r.status_code):
            throttle.trigger("locations")
            if attempt < attempts - 1:
                continue
        return r
    return r


def _get_full(url, headers, cookies=None, max_hops=2, impersonate=None):
    """GET that waits for the FULL page: if the response is a JS-redirect
    stub (window.location.replace), follows it until real content arrives.
    Works for both desktop and mobile responses."""
    r = _get_with_rate_limit(url, headers=headers, cookies=cookies,
                             impersonate=impersonate)
    for _ in range(max_hops):
        m = JS_REDIRECT_RE.search(r.text)
        if not m:
            break
        target = m.group(1).replace("\\/", "/").replace("\\", "")
        r2 = _get_with_rate_limit(target, headers=headers, cookies=cookies,
                                  impersonate=impersonate)
        if len(r2.text) > len(r.text):
            r = r2
        else:
            break
    return r


def _mobile_get(url, cookies=None):
    """GET a mobile page: full-redirect aware + retries degraded renders
    (Facebook intermittently serves 10-50KB stripped pages to datacenter
    IPs; a full render is 250KB+). Degraded pages are retried on fresh
    rotating IPs - they are a transient server state, not a verdict."""
    MH = {**BROWSER_HEADERS, "User-Agent": MOBILE_UA}
    r = _get_full(url, headers=MH, cookies=cookies,
                  impersonate=IMPERSONATE_MOBILE)
    for _ in range(2):
        if len(r.text) >= 100_000:
            break
        r2 = _get_full(url, headers=MH, cookies=cookies,
                       impersonate=IMPERSONATE_MOBILE)
        if len(r2.text) > len(r.text):
            r = r2
        if len(r.text) >= 100_000:
            break
    return r


def get_location_about(user_id: str, cookies: dict | None = None) -> dict:
    """Numeric-ID lookup: desktop /about first (full-redirect aware); if it
    has nothing, fall back to the mobile profile page (which renders
    locations desktop doesn't)."""
    r = _get_full(
        about_url(user_id),
        headers=BROWSER_HEADERS,
        cookies=cookies,
        impersonate=IMPERSONATE_DESKTOP,
    )
    r.raise_for_status()
    fields = _extract_fields(r.text)

    if not fields:
        r2 = _mobile_get(mobile_url(user_id), cookies=cookies)
        r2.raise_for_status()
        fields = _extract_mobile_fields(r2.text)

    if not fields:
        raise ValueError(
            f"No location fields found for {user_id!r} "
            f"(profile may be private or have no public location)"
        )
    return {"id": user_id, "status": "ok", **fields}


_NOT_PROFILE = {"login", "checkpoint", "recover", "help", "policies", "privacy",
                "watch", "groups", "pages", "marketplace", "gaming", "reel", "share"}
_TAB_SUFFIX = re.compile(r'/(about\w*|friends\w*|photos\w*|videos|posts|mentions|reels|following)$')


def norm_profile_url(u):
    """Clean a URL the browser landed on into a plain profile link
    (https://www.facebook.com/tammykolden), or None if it is not a
    profile (login wall, pfbid, generic page)."""
    if not u:
        return None
    u = re.sub(r'^view-source:', '', u.strip()).replace("\\/", "/")
    m = re.match(r'https?://(?:www\.|m\.|web\.|mbasic\.)?facebook\.com(/[^?#]*)?(?:\?([^#]*))?', u)
    if not m:
        return None
    path = (m.group(1) or "").rstrip("/")
    query = m.group(2) or ""
    path = _TAB_SUFFIX.sub("", path)
    if path == "/profile.php":
        pid = re.search(r'(?:^|&)id=(\d+)', query)
        return f"https://www.facebook.com/profile.php?id={pid.group(1)}" if pid else None
    if not path or "pfbid" in path:
        return None
    if path.lstrip("/").split("/")[0] in _NOT_PROFILE:
        return None
    return "https://www.facebook.com" + path


_CANONICAL_RE = re.compile(r'<link rel="canonical" href="([^"]+)"')


def profile_url_from_html(html):
    """The profile's own link from a page's canonical tag, e.g.
    https://www.facebook.com/tammykolden (or profile.php?id=... when the
    profile has no username). None if the page names no profile."""
    m = _CANONICAL_RE.search(html)
    return norm_profile_url(m.group(1).replace("&amp;", "&")) if m else None


class LoginWall(Exception):
    """Facebook sent a logged-out visitor to the login page: this profile
    can only be read logged in (the AdsPower filler does that)."""


def get_location_mobile(user_id: str) -> dict:
    """Numeric-ID lookup with ONE request: the mobile profile page.
    Returns {"id", "profile_url", ...location fields}; the location fields are
    missing when the page loaded but shows none. Raises LoginWall if the
    request is sent to the login page. (On 40 sampled profiles the desktop
    /about page never found a location the mobile page missed.)"""
    r = _mobile_get(mobile_url(user_id))
    r.raise_for_status()
    if "/login" in r.url:
        raise LoginWall(user_id)
    return {"id": user_id, "profile_url": profile_url_from_html(r.text),
            **_extract_mobile_fields(r.text)}


# logged out, m.facebook.com names a walled profile's numeric id in a "refresh"
# header: fb://profile/?id=NNN
_APP_LINK_RE = re.compile(r"fb://profile/(?:\?id=)?(\d+)")


def pfbid_lookup(pfbid: str) -> dict:
    """Logged-out pfbid lookup. Returns {"id": numeric or None, "walled": bool,
    "profile_url", ...location fields}.
      walled profile -> only the numeric id (from the refresh header)
      open profile   -> numeric id, location and profile link
      id None        -> sent to the login page without telling who it is
    Raises on network / blocked replies, so nothing wrong gets saved."""
    url = f"https://m.facebook.com/{pfbid}?_rdc=1&_rdr"
    for _ in range(4):  # an open profile redirects once or twice first
        r = curl_requests.get(url, impersonate="safari_ios", proxies=REQUESTS_PROXIES,
                              allow_redirects=False, timeout=20)
        m = _APP_LINK_RE.search(r.headers.get("refresh", ""))
        if m:
            return {"id": m.group(1), "walled": True, "profile_url": None}
        target = r.headers.get("location", "")
        if "/login" in target:
            return {"id": None, "walled": True, "profile_url": None}
        if target:
            url = urljoin(url, target)
            continue
        m = _APP_LINK_RE.search(r.text)
        if r.status_code != 200 or not m:
            raise RuntimeError(f"unexpected reply (HTTP {r.status_code})")
        found = {"id": m.group(1), "walled": False,
                 "profile_url": profile_url_from_html(r.text), **_extract_mobile_fields(r.text)}
        if not found["profile_url"]:  # the profile's own page names its link
            try:
                page = get_location_mobile(found["id"])
                found = {**page, **found, "profile_url": page.get("profile_url")}
            except Exception:
                pass  # we already have the id and location
        return found
    raise RuntimeError("too many redirects")


def run_batch(ids: list[str], concurrency: int, output: str | None):
    """
    Batch mode with up to `concurrency` parallel requests.

    Note: implemented with a requests thread pool instead of asyncio/httpx —
    Facebook login-walls httpx's TLS fingerprint even with identical headers,
    while the requests client works.
    """
    from concurrent.futures import ThreadPoolExecutor

    results: list[dict] = []
    done = 0
    total = len(ids)
    lock = threading.Lock()

    def worker(uid: str) -> dict:
        nonlocal done
        try:
            res = get_location_about(uid)
        except Exception as e:
            res = {"id": uid, "status": "error", "error": str(e)}
        with lock:
            done += 1
            loc = res.get("current_city") or res.get("hometown") or res.get("error", "?")
            print(f"[{done}/{total}] {uid}: {loc}", flush=True)
        return res

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        results = list(pool.map(worker, ids))

    if output:
        if output.endswith(".json"):
            with open(output, "w") as f:
                json.dump(results, f, indent=2, ensure_ascii=False)
        else:
            with open(output, "w", newline="") as f:
                w = csv.DictWriter(
                    f, fieldnames=["id", "status", "current_city", "hometown", "error"]
                )
                w.writeheader()
                w.writerows(results)
        print(f"\nsaved {len(results)} results -> {output}")

    ok = sum(1 for r in results if r["status"] == "ok")
    print(f"\ndone: {ok} ok, {len(results) - ok} failed")


def main():
    ap = argparse.ArgumentParser(description="Get a Facebook profile's location by user ID")
    ap.add_argument("user_id", nargs="?", help="numeric user ID or username")
    ap.add_argument("--file", help="text file with one user ID per line (async batch)")
    ap.add_argument("-c", "--concurrency", type=int, default=20,
                    help="max parallel requests in batch mode (default 20)")
    ap.add_argument("-o", "--output", help="save batch results to .csv or .json")
    ap.add_argument("--json", action="store_true", help="output JSON (single mode)")
    args = ap.parse_args()

    if args.file:
        with open(args.file) as f:
            ids = [line.strip() for line in f if line.strip() and not line.startswith("#")]
        if not ids:
            print("error: no IDs in file", file=sys.stderr)
            sys.exit(1)
        run_batch(ids, args.concurrency, args.output)
        return

    if not args.user_id:
        ap.error("provide a user_id or --file")

    try:
        result = get_location_about(args.user_id)
    except Exception as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)

    if args.json:
        print(json.dumps(result, indent=2, ensure_ascii=False))
    else:
        print(f"User ID     : {result['id']}")
        if "current_city" in result:
            print(f"Current city: {result['current_city']}")
        if "hometown" in result:
            print(f"Hometown    : {result['hometown']}")


if __name__ == "__main__":
    main()
