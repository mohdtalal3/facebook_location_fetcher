"""AdsPower browser location filler (logged-in Tier 2).

Processes authors the logged-out filler couldn't resolve - using AdsPower
anti-detect browser profiles with Facebook accounts logged in:

    - pfbid-keyed authors  -> www.facebook.com/<pfbid> (logged in redirects to
                              the real profile) -> numeric id + location
    - numeric authors      -> www /about page -> location
    - updates Supabase: merge_author + save_mapping / set_location

Setup (.env, optional - defaults shown):
    ADSPOWER_API_BASE=http://local.adspower.net:50325
    ADSPOWER_PROFILES=id1,id2,id3     # one Chrome per profile, all run in parallel
                                      # (empty = auto-discover all profiles)
    ADSPOWER_WAIT=2                   # seconds between batches of tabs
    ADSPOWER_TABS=1                   # pages opened/loaded at once

Usage:
    python ads_power_filler.py            # continuous
    python ads_power_filler.py --once     # single pass over the residual
    python ads_power_filler.py --limit 500
    python ads_power_filler.py --profiles 3   # use only the first 3 profiles
"""
import os
import re
import sys
import time
import json
import random
import queue
import threading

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
BATCH_SIZE = 50     # authors a profile saves, then it pushes them to the DB and pauses
PROFILE_START_GAP = (30, 40)  # random seconds between launching each profile's browser

# Rest schedule (anti-ban pacing). A "batch" = BATCH_SIZE authors saved.
BATCH_PAUSE = (10, 15)            # seconds, random, after every batch
RUN_BEFORE_REST = (30 * 60, 40 * 60)  # run a random 30-40 min, then ...
REST_TIME = (5 * 60, 10 * 60)         # ... close Chrome for a random 5-10 min, relaunch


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
    """Logged-in www.facebook.com/<pfbid>: redirect gives the numeric id,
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


WALL_STRIKES = 5  # consecutive login/pfbid-looking final URLs => browser is logged out


def _wall_flags(kind, url):
    """(skip, wall) from the FINAL browser URL (the redirect has already
    happened). Logged in, a pfbid redirects to the real profile; logged out
    it stays on the pfbid URL or lands on login/checkpoint.
    wall = url has 'pfbid' or 'login'/'checkpoint' -> one strike.
    skip = do not save: a login page, or a numeric author that fell back
    to a pfbid URL (saving would wrongly mark it no_location)."""
    u = (url or "").lower()
    login = "login" in u or "checkpoint" in u
    pfbid = "pfbid" in u
    return login or (pfbid and kind == "numeric"), login or pfbid


def lookup_batch(driver, handles, items):
    """items = [(kind, key)] (len <= len(handles)). Loads them all at once.
    Returns [(kind, key, numeric, fields, profile_url, wall, skip)] aligned with
    items. wall = looks logged out (counts a strike); skip = login page, do
    not save. An entry is None for a tab that timed out (retried next run)."""
    urls = []
    for kind, key in items:
        if kind == "pfbid":
            urls.append(f"view-source:https://www.facebook.com/{key}")
        else:
            urls.append(f"view-source:https://www.facebook.com/profile.php?id={key}&sk=about")
    pages = load_pages(driver, handles, urls)

    results = [None] * len(items)
    for i, ((kind, key), (html, url)) in enumerate(zip(items, pages)):
        if html is None:
            continue  # timed out - left for the next pass
        if kind == "pfbid":
            numeric, fields = _parse_pfbid(html, url)
            skip, wall = _wall_flags(kind, url)
            results[i] = (kind, key, numeric, fields, _norm_profile_url(url), wall, skip)
        else:
            # logged-in desktop /about shows the full profile - no mobile
            # fallback (empty fields -> final no_location)
            skip, wall = _wall_flags(kind, url)
            results[i] = (kind, key, None, _extract_fields(html), _norm_profile_url(url), wall, skip)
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
    (pending or failed), then numeric rows - those that hit the login wall
    (status pending) first, then the no_location retries."""
    work = []
    for (uid,) in author_db.fetch_all(
            "SELECT user_id FROM authors WHERE user_id LIKE 'pfbid%' "
            "AND (location IS NULL OR location = '') ORDER BY comment_count DESC"):
        work.append(("pfbid", uid))
    for (uid,) in author_db.fetch_all(
            "SELECT user_id FROM authors WHERE user_id NOT LIKE 'pfbid%' "
            "AND (location IS NULL OR location = '') "
            "ORDER BY (status = 'pending') DESC, comment_count DESC"):
        work.append(("numeric", uid))
    return work


def _say(tag, msg):
    """Console line (tagged with the profile) AND the profile's own log file
    (logs/adspower_<profile>.log - this thread was routed there in _worker)."""
    print(f"[{tag}] {msg}")
    run_log.log(msg)


def _push(buffer, q, tag):
    """Write one profile's buffered results in ONE short transaction: take
    the DB lock, write them all, commit, release. Nothing is held open while
    the browser works, and a failure only affects this profile's batch (its
    authors go back on the queue)."""
    if not buffer:
        return True
    with author_db._lock:
        author_db.set_defer_commits(True)
        try:
            for r in buffer:
                save_result(*r)
            author_db.commit_now()  # one commit; also turns defer off
            return True
        except Exception as e:
            author_db.set_defer_commits(False)
            try:
                author_db._conn.rollback()
            except Exception:
                pass
            _say(tag, f"⚠️ DB write failed ({str(e)[:60]}) - batch of "
                  f"{len(buffer)} goes back on the queue")
            for r in buffer:
                q.put((r[0], r[1]))
            return False


def _rest_between_batches(stop, tag):
    secs = random.uniform(*BATCH_PAUSE)
    _say(tag, f"  ⏸️ batch pause {secs:.0f}s")
    stop.wait(secs)


def _worker(profile, q, stats, stats_lock, stop):
    """One AdsPower profile = one Chrome = one Facebook account. Pulls
    chunks of authors from the shared queue until it is empty. Has its own
    pacing/rest schedule so every account looks like a separate person."""
    tag = str(profile)[-6:]
    run_log.set_source("adspower", profile)  # logs/adspower_<profile>.log
    driver = None
    buffer = []
    try:
        _say(tag, f"🌐 starting AdsPower profile {profile}...")
        driver = connect_selenium(start_browser(profile))
        handles = open_tabs(driver, TABS)
        stop.wait(2)
        batches = fails = strikes = mine = 0
        next_rest = time.time() + random.uniform(*RUN_BEFORE_REST)
        while not stop.is_set():
            chunk = []
            while len(chunk) < TABS:
                try:
                    chunk.append(q.get_nowait())
                except queue.Empty:
                    break
            if not chunk:
                break
            try:
                for res in lookup_batch(driver, handles, chunk):
                    if res is None:
                        run_log.log(f"⏱️ page load timed out ({LOAD_TIMEOUT}s) - left for the next run")
                        continue  # timed out - left for the next run
                    kind, key, numeric, fields, purl, wall, skip = res
                    strikes = strikes + 1 if wall else 0
                    if skip:
                        _say(tag, f"🔒 login page for {key[:25]} - not saved")
                    else:
                        buffer.append((kind, key, numeric, fields, purl))  # kept until the batch is full
                fails = 0
                if strikes >= WALL_STRIKES:
                    _say(tag, f"🚫 {strikes} login/pfbid pages in a row - browser looks "
                              f"logged out, stopping this profile")
                    break
            except Exception as e:
                fails += 1
                run_log.log(f"⚠️ [{tag}] chunk of {len(chunk)} failed: {str(e)[:60]}")
                if fails >= 3:  # browser dead / account blocked: give the work back
                    for item in chunk:
                        q.put(item)
                    _say(tag, f"❌ 3 failures in a row - stopping this profile")
                    break
                for item in chunk:
                    q.put(item)
            with stats_lock:
                if fails == 0:
                    mine += len(chunk)
                stats["done"] += len(chunk) if fails == 0 else 0
                done_now = stats["done"]
            if len(buffer) >= BATCH_SIZE:
                batches += 1
                if _push(buffer, q, tag):  # this profile's 50 -> DB, then pause
                    _say(tag, f"  📦 batch {batches} pushed ({mine} from this profile, {done_now} across all profiles)")
                buffer = []
                _rest_between_batches(stop, tag)
                if time.time() >= next_rest and not stop.is_set() and not q.empty():
                    secs = random.uniform(*REST_TIME)
                    _say(tag, f"  😴 time to rest - closing Chrome for {secs / 60:.1f} min")
                    try:
                        driver.quit()
                    except Exception:
                        pass
                    driver = None
                    stop_browser(profile)
                    stop.wait(secs)
                    if stop.is_set():
                        break
                    _say(tag, f"🌐 relaunching AdsPower profile {profile}...")
                    driver = connect_selenium(start_browser(profile))
                    handles = open_tabs(driver, TABS)
                    stop.wait(2)
                    next_rest = time.time() + random.uniform(*RUN_BEFORE_REST)
            stop.wait(WAIT + random.uniform(0, 1))  # pace per chunk
    except Exception as e:
        _say(tag, f"❌ profile stopped: {str(e)[:100]}")
    finally:
        _push(buffer, q, tag)  # whatever is left (also on Ctrl+C / early stop)
        if driver:
            try:
                driver.quit()
            except Exception:
                pass
        stop_browser(profile)
        _say(tag, f"🏁 closed")


def run(limit=None, once=False, max_profiles=None):
    profiles = [p.strip() for p in PROFILES_ENV.split(",") if p.strip()]
    if not profiles:
        profiles = list_profiles()
    if max_profiles:
        profiles = profiles[:max_profiles]
    if not profiles:
        print("No AdsPower profiles found - is AdsPower running with the local API on?")
        return

    work = build_work_list()
    if limit:
        work = work[:limit]
    q = queue.Queue()
    for item in work:
        q.put(item)
    total = len(work)
    print(f"AdsPower filler: {total} authors to process, "
          f"{len(profiles)} browser profile(s) running in parallel")

    stats, stats_lock, stop = {"done": 0}, threading.Lock(), threading.Event()
    threads = []
    try:
        for i, profile in enumerate(profiles):
            if i:  # stagger browser starts, so accounts don't all appear at once
                gap = random.uniform(*PROFILE_START_GAP)
                print(f"⏳ next browser ({profile}) starts in {gap:.0f}s", flush=True)
                stop.wait(gap)
            t = threading.Thread(target=_worker, name=f"adspower-{profile}",
                                 args=(profile, q, stats, stats_lock, stop), daemon=True)
            t.start()
            threads.append(t)
        while any(t.is_alive() for t in threads):
            for t in threads:
                t.join(timeout=1)
    except KeyboardInterrupt:
        print("\n⏹️ interrupted - closing browsers...")
        stop.set()
        for t in threads:
            t.join(timeout=60)

    print(f"\nDone: {stats['done']} of {total} authors processed this run "
          f"({q.qsize()} left for the next run).")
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
    max_profiles = None
    if "--profiles" in sys.argv:
        idx = sys.argv.index("--profiles")
        if idx + 1 < len(sys.argv):
            max_profiles = int(sys.argv[idx + 1])
    run(limit=limit, once=once, max_profiles=max_profiles)
    if not once:
        print("Pass complete. Run again for newly added authors, or schedule this script.")


if __name__ == "__main__":
    main()
