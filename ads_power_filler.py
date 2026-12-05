"""AdsPower browser location filler (logged-in Tier 2).

Processes authors the logged-out filler couldn't resolve - using AdsPower
anti-detect browser profiles with Facebook accounts logged in:

    - pfbid-keyed authors  -> m.facebook.com/<pfbid> (logged in redirects to
                              the real profile) -> numeric id + location
    - numeric authors      -> www /about page -> location
    - updates Supabase: merge_author + save_mapping / set_location

Setup (.env, optional - defaults shown):
    ADSPOWER_API_BASE=http://local.adspower.net:50325
    ADSPOWER_PROFILES=id1,id2,id3     # empty = auto-discover all profiles
    ADSPOWER_WAIT=2                   # seconds between batches of tabs
    ADSPOWER_TABS=1                   # pages opened/loaded at once

Usage:
    python ads_power_filler.py            # continuous
    python ads_power_filler.py --once     # single pass over the residual
    python ads_power_filler.py --limit 500
"""
import os
import re
import sys
import time
import json
import random

import requests
from dotenv import load_dotenv

load_dotenv()  # load .env (ADS_POWER, PROFILE, DB_CONNECTION, ...)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import author_db
import run_log
from fb_location import (_extract_mobile_fields, _extract_fields,
                         PFBID_REDIRECT_RE)

API_BASE = os.getenv("ADSPOWER_API_BASE", "http://local.adspower.net:50325")
API_KEY = os.getenv("ADS_POWER", "").strip()  # your .env key (optional)
WAIT = float(os.getenv("ADSPOWER_WAIT", "2"))
PROFILES_ENV = os.getenv("ADSPOWER_PROFILES", "").strip() or os.getenv("PROFILE", "").strip()

TABS = max(1, int(os.getenv("ADSPOWER_TABS", "1")))  # pages loaded at once
LOAD_TIMEOUT = 25  # max seconds to wait for a batch of tabs to finish loading
PAGE_LOAD_WAIT = 0  # DEBUG: no render wait (user debugging)
BATCH_SIZE = 50     # DB writes are deferred and flushed together

# Rest schedule (anti-ban pacing). A "batch" = BATCH_SIZE authors saved.
BATCH_PAUSE = (10, 15)        # seconds, random, after every batch
LONG_PAUSE_EVERY = 10         # batches ...
LONG_PAUSE = 5 * 60           # ... then rest this many seconds
HOURLY_REST_AFTER = 3 * 3600  # after this much running time ...
HOURLY_REST = (10 * 60, 15 * 60)  # ... rest a random 10-15 minutes


# ---------------- AdsPower local API ----------------

def _api(path, **params):
    if API_KEY:
        params["api_key"] = API_KEY
    r = requests.get(f"{API_BASE}{path}", params=params, timeout=30)
    return r.json()


def list_profiles():
    """All AdsPower profile ids (paginated)."""
    ids = []
    page = 1
    while True:
        j = _api("/api/v1/user/list", page=page, page_size=100)
        if j.get("code") != 0:
            break
        lst = (j.get("data") or {}).get("list") or []
        if not lst:
            break
        ids.extend(p["user_id"] for p in lst)
        if len(lst) < 100:
            break
        page += 1
    return ids


def start_browser(user_id):
    j = _api("/api/v1/browser/start", user_id=user_id)
    if j.get("code") != 0:
        raise RuntimeError(f"AdsPower start failed: {j.get('msg')}")
    return j["data"]


def stop_browser(user_id):
    try:
        _api("/api/v1/browser/stop", user_id=user_id)
    except Exception:
        pass


def connect_selenium(start_data):
    from selenium import webdriver
    from selenium.webdriver.chrome.service import Service
    opts = webdriver.ChromeOptions()
    ws = start_data.get("ws") or {}
    addr = ws.get("selenium") or (start_data.get("debug_port") or "")
    if addr and ":" not in addr:
        addr = f"127.0.0.1:{addr}"
    opts.add_experimental_option("debuggerAddress", addr)
    # get() returns immediately so several tabs can load at the same time
    opts.set_capability("pageLoadStrategy", "none")
    webdriver_path = start_data.get("webdriver")
    service = Service(executable_path=webdriver_path) if webdriver_path else Service()
    return webdriver.Chrome(service=service, options=opts)


def _raw_source(driver):
    # view-source pages wrap the source in <pre>; textContent unescapes it
    try:
        from selenium.webdriver.common.by import By
        pre = driver.find_element(By.TAG_NAME, "pre")
        txt = pre.get_attribute("textContent")
        if txt and len(txt) > 500:
            return txt
    except Exception:
        pass
    return driver.page_source


# ---------------- parallel tab loading ----------------

def _tab_ready(driver):
    try:
        if driver.execute_script("return document.readyState") == "complete":
            return True
    except Exception:
        pass
    try:  # view-source may block scripts - fall back to the <pre> body
        from selenium.webdriver.common.by import By
        pre = driver.find_element(By.TAG_NAME, "pre")
        return len(pre.get_attribute("textContent") or "") > 500
    except Exception:
        return False


def open_tabs(driver, n):
    """Make sure the browser has exactly n tabs; return their handles."""
    while len(driver.window_handles) < n:
        driver.switch_to.new_window("tab")
    return driver.window_handles[:n]


def load_pages(driver, handles, urls):
    """Start every url loading in its own tab at once, then collect
    (html, final_url) per tab. Tabs that time out return (None, None)."""
    for h, u in zip(handles, urls):
        driver.switch_to.window(h)
        driver.get(u)
    out = {}
    deadline = time.time() + LOAD_TIMEOUT
    while len(out) < len(urls) and time.time() < deadline:
        for i, h in enumerate(handles[:len(urls)]):
            if i in out:
                continue
            driver.switch_to.window(h)
            if _tab_ready(driver):
                out[i] = (_raw_source(driver), driver.current_url)
        if len(out) < len(urls):
            time.sleep(0.3)
    return [out.get(i, (None, None)) for i in range(len(urls))]


# ---------------- lookups through the logged-in browser ----------------

_NOT_PROFILE = {"login", "checkpoint", "recover", "help", "policies", "privacy",
                "watch", "groups", "pages", "marketplace", "gaming", "reel", "share"}
_TAB_SUFFIX = re.compile(r'/(about\w*|friends\w*|photos\w*|videos|posts|mentions|reels|following)$')


def _norm_profile_url(u):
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


def _parse_pfbid(html, url):
    """Logged-in m.facebook.com/<pfbid>: redirect gives the numeric id,
    the page gives the location."""
    numeric = None
    m = PFBID_REDIRECT_RE.search(url or "")
    if m:
        numeric = m.group(1) or m.group(2)
    if not numeric:
        m2 = (re.search(r'fb://profile/(\d+)', html)
              or re.search(r'"userID":"(\d+)"', html))
        if m2:
            numeric = m2.group(1)
    return numeric, _extract_mobile_fields(html)


def lookup_batch(driver, handles, items):
    """items = [(kind, key)] (len <= len(handles)). Loads them all at once.
    Returns [(kind, key, numeric, fields, profile_url)] aligned with items; a None
    entry is None for a tab that timed out (retried on the next run)."""
    urls = []
    for kind, key in items:
        if kind == "pfbid":
            urls.append(f"view-source:https://m.facebook.com/{key}")
        else:
            urls.append(f"view-source:https://www.facebook.com/profile.php?id={key}&sk=about")
    pages = load_pages(driver, handles, urls)

    results = [None] * len(items)
    for i, ((kind, key), (html, url)) in enumerate(zip(items, pages)):
        if html is None:
            continue  # timed out - left for the next pass
        if kind == "pfbid":
            numeric, fields = _parse_pfbid(html, url)
            results[i] = (kind, key, numeric, fields, _norm_profile_url(url))
        else:
            # logged-in desktop /about shows the full profile - no mobile
            # fallback (empty fields -> final no_location)
            results[i] = (kind, key, None, _extract_fields(html), _norm_profile_url(url))
    return results


def lookup_pfbid(driver, pfbid):
    r = lookup_batch(driver, open_tabs(driver, 1), [("pfbid", pfbid)])[0]
    return (r[2], r[3], r[4]) if r else (None, None, None)


def lookup_numeric(driver, uid):
    r = lookup_batch(driver, open_tabs(driver, 1), [("numeric", uid)])[0]
    return (r[3], r[4]) if r else (None, None)


# ---------------- DB updates ----------------

def save_result(kind, key, numeric, fields, profile_url=None):
    loc = (fields.get("current_city") or fields.get("hometown") or "") if fields else ""
    if kind == "pfbid":
        if numeric:
            author_db.save_mapping(key, numeric)
            author_db.merge_author(key, numeric, loc or None)
            if not loc:
                # the logged-in browser saw the FULL profile - no location
                # is the final answer (no further lookup can find one)
                author_db.set_location(numeric, "")
            if profile_url:
                author_db.set_profile_url(numeric, profile_url)
            run_log.log(f"🌐 Resolved {key[:25]}... -> {numeric}" + (f" | {loc}" if loc else ""))
        else:
            author_db.set_location(key, loc)  # loc may be '' -> pfbid_failed
            if not loc:
                run_log.log(f"🌐 {key[:25]}... -> no numeric id, no location")
    else:
        author_db.set_location(key, loc)
        if profile_url:
            author_db.set_profile_url(key, profile_url)
        if loc:
            run_log.log(f"🌐 Location set for {key}: {loc}")


# ---------------- main ----------------

def build_work_list():
    """Everything the logged-out path couldn't finish: pfbid-keyed rows
    (pending or failed) + numeric rows (pending or no_location)."""
    work = []
    for (uid,) in author_db.fetch_all(
            "SELECT user_id FROM authors WHERE user_id LIKE 'pfbid%' "
            "AND (location IS NULL OR location = '') ORDER BY comment_count DESC"):
        work.append(("pfbid", uid))
    for (uid,) in author_db.fetch_all(
            "SELECT user_id FROM authors WHERE user_id NOT LIKE 'pfbid%' "
            "AND (location IS NULL OR location = '') ORDER BY comment_count DESC"):
        work.append(("numeric", uid))
    return work


def _rest_between_batches(batches):
    secs = random.uniform(*BATCH_PAUSE)
    print(f"  ⏸️ batch pause {secs:.0f}s")
    time.sleep(secs)
    if batches % LONG_PAUSE_EVERY == 0:
        print(f"  😴 {batches} batches done - resting {LONG_PAUSE // 60} min")
        time.sleep(LONG_PAUSE)


def run(limit=None, once=False):
    profiles = [p.strip() for p in PROFILES_ENV.split(",") if p.strip()]
    if not profiles:
        profiles = list_profiles()
    if not profiles:
        print("No AdsPower profiles found - is AdsPower running with the local API on?")
        return

    work = build_work_list()
    if limit:
        work = work[:limit]
    print(f"AdsPower filler: {len(work)} authors to process, "
          f"{len(profiles)} browser profile(s) rotating")

    driver = None
    handles = []
    current_profile = None
    done = 0
    batch_count = 0
    chunk_no = 0
    batches = 0
    last_rest = time.time()

    try:
        for start in range(0, len(work), TABS):
            chunk = work[start:start + TABS]
            # rotate profiles per chunk
            profile = profiles[chunk_no % len(profiles)]
            chunk_no += 1
            if profile != current_profile:
                if current_profile:
                    stop_browser(current_profile)
                print(f"🌐 Starting AdsPower profile {profile}...")
                start_data = start_browser(profile)
                if driver:
                    try:
                        driver.quit()
                    except Exception:
                        pass
                driver = connect_selenium(start_data)
                current_profile = profile
                handles = open_tabs(driver, TABS)
                time.sleep(2)

            # lookups run in parallel tabs; DB writes deferred + batched
            try:
                results = lookup_batch(driver, handles, chunk)
                author_db.set_defer_commits(True)
                for res in results:
                    if res is None:
                        continue  # timed out - retried on the next run
                    kind, key, numeric, fields, purl = res
                    save_result(kind, key, numeric, fields, purl)
                    batch_count += 1
                author_db.set_defer_commits(False)
            except KeyboardInterrupt:
                raise
            except Exception as e:
                author_db.set_defer_commits(False)
                author_db.commit_now()  # flush what we have so far
                run_log.log(f"⚠️ chunk of {len(chunk)} failed, skipped: {str(e)[:60]}")

            done += len(chunk)
            if batch_count >= BATCH_SIZE:
                author_db.commit_now()  # ONE commit for the whole batch
                batch_count = 0
                batches += 1
                print(f"  💾 flushed batch {batches} to DB ({done} processed)")
                _rest_between_batches(batches)
                if time.time() - last_rest >= HOURLY_REST_AFTER:
                    secs = random.uniform(*HOURLY_REST)
                    print(f"  😴 running for {HOURLY_REST_AFTER // 3600}h - resting {secs / 60:.1f} min")
                    time.sleep(secs)
                    last_rest = time.time()
            time.sleep(WAIT + random.uniform(0, 1))  # pace per chunk
    except KeyboardInterrupt:
        print("\n⏹️ interrupted - flushing partial results...")
    finally:
        author_db.set_defer_commits(False)
        author_db.commit_now()  # flush whatever remains ("send what we have")
        if driver:
            try:
                driver.quit()
            except Exception:
                pass
        if current_profile:
            stop_browser(current_profile)

    print(f"\nDone: {done} authors processed this run.")
    if not once:
        print("(continuous mode would restart the pass - use --once or Ctrl+C)")


def test_single_id(author_id):
    """Test lookup for ONE author id (pfbid or numeric) with the AdsPower browser."""
    profiles = [p.strip() for p in PROFILES_ENV.split(",") if p.strip()]
    if not profiles:
        profiles = list_profiles()
    if not profiles:
        print("No AdsPower profiles found - is AdsPower running with the local API on?")
        return
    profile = profiles[0]
    kind = "pfbid" if author_id.startswith("pfbid") else "numeric"
    print(f"Testing {kind}: {author_id} with AdsPower profile {profile}...")

    start_data = start_browser(profile)
    driver = connect_selenium(start_data)
    try:
        if kind == "pfbid":
            numeric, fields, purl = lookup_pfbid(driver, author_id)
            print(f"  numeric id : {numeric}")
            print(f"  profile url: {purl}")
            print(f"  location   : {fields or 'NOT FOUND'}")
            save_result("pfbid", author_id, numeric, fields, purl)
        else:
            fields, purl = lookup_numeric(driver, author_id)
            print(f"  profile url: {purl}")
            print(f"  location   : {fields or 'NOT FOUND'}")
            save_result("numeric", author_id, None, fields, purl)
    finally:
        try:
            driver.quit()
        except Exception:
            pass
        stop_browser(profile)


def main():
    if "--id" in sys.argv:
        idx = sys.argv.index("--id")
        if idx + 1 < len(sys.argv):
            test_single_id(sys.argv[idx + 1].strip())
            return
    once = "--once" in sys.argv
    limit = None
    if "--limit" in sys.argv:
        idx = sys.argv.index("--limit")
        if idx + 1 < len(sys.argv):
            limit = int(sys.argv[idx + 1])
    run(limit=limit, once=once)
    if not once:
        print("Pass complete. Run again for newly added authors, or schedule this script.")


if __name__ == "__main__":
    main()
