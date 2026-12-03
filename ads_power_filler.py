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
    ADSPOWER_WAIT=2                   # seconds between profile visits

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

PAGE_LOAD_WAIT = 3  # seconds for the browser to render after driver.get
BATCH_SIZE = 50     # DB writes are deferred and flushed together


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


# ---------------- lookups through the logged-in browser ----------------

def lookup_pfbid(driver, pfbid):
    """Logged-in m.facebook.com/<pfbid>: redirect gives the numeric id,
    the page gives the location."""
    driver.get(f"view-source:https://m.facebook.com/{pfbid}")
    time.sleep(PAGE_LOAD_WAIT)
    html = _raw_source(driver)
    url = driver.current_url

    numeric = None
    m = PFBID_REDIRECT_RE.search(url)
    if m:
        numeric = m.group(1) or m.group(2)
    if not numeric:
        m2 = (re.search(r'fb://profile/(\d+)', html)
              or re.search(r'"userID":"(\d+)"', html))
        if m2:
            numeric = m2.group(1)

    fields = _extract_mobile_fields(html)
    return numeric, fields


def lookup_numeric(driver, uid):
    """Logged-in www /about page -> location (richest source)."""
    driver.get(f"view-source:https://www.facebook.com/profile.php?id={uid}&sk=about")
    time.sleep(PAGE_LOAD_WAIT)
    fields = _extract_fields(_raw_source(driver))
    if not fields:
        # mobile fallback
        driver.get(f"view-source:https://m.facebook.com/profile.php?id={uid}")
        time.sleep(PAGE_LOAD_WAIT)
        fields = _extract_mobile_fields(_raw_source(driver))
    return fields


# ---------------- DB updates ----------------

def save_result(kind, key, numeric, fields):
    loc = (fields.get("current_city") or fields.get("hometown") or "") if fields else ""
    if kind == "pfbid":
        if numeric:
            author_db.save_mapping(key, numeric)
            author_db.merge_author(key, numeric, loc or None)
            if not loc:
                # the logged-in browser saw the FULL profile - no location
                # is the final answer (no further lookup can find one)
                author_db.set_location(numeric, "")
            run_log.log(f"🌐 Resolved {key[:25]}... -> {numeric}" + (f" | {loc}" if loc else ""))
        else:
            author_db.set_location(key, loc)  # loc may be '' -> pfbid_failed
            if not loc:
                run_log.log(f"🌐 {key[:25]}... -> no numeric id, no location")
    else:
        author_db.set_location(key, loc)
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
    current_profile = None
    done = 0
    batch_count = 0

    try:
        for kind, key in work:
            # rotate profiles
            profile = profiles[done % len(profiles)]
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
                time.sleep(2)

            # lookup + DB update (writes deferred - flushed in batches)
            try:
                if kind == "pfbid":
                    numeric, fields = lookup_pfbid(driver, key)
                    author_db.set_defer_commits(True)
                    save_result("pfbid", key, numeric, fields)
                    author_db.set_defer_commits(False)
                else:
                    fields = lookup_numeric(driver, key)
                    author_db.set_defer_commits(True)
                    save_result("numeric", key, None, fields)
                    author_db.set_defer_commits(False)
                batch_count += 1
            except KeyboardInterrupt:
                raise
            except Exception as e:
                author_db.set_defer_commits(False)
                author_db.commit_now()  # flush what we have so far
                run_log.log(f"⚠️ {key[:25]}... lookup failed, skipped: {str(e)[:60]}")

            done += 1
            if batch_count >= BATCH_SIZE:
                author_db.commit_now()  # ONE commit for the whole batch
                batch_count = 0
                print(f"  💾 flushed batch of {BATCH_SIZE} to DB")
            time.sleep(WAIT + random.uniform(0, 1))  # pace: 2s + jitter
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
            numeric, fields = lookup_pfbid(driver, author_id)
            print(f"  numeric id : {numeric}")
            print(f"  location   : {fields or 'NOT FOUND'}")
            save_result("pfbid", author_id, numeric, fields)
        else:
            fields = lookup_numeric(driver, author_id)
            print(f"  location   : {fields or 'NOT FOUND'}")
            save_result("numeric", author_id, None, fields)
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
