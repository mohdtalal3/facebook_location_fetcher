# CONTEXT MAP — Facebook Author Location Scraper

> Give this file to a new session. It points to everything + contains the
> knowledge that exists nowhere else in the code.

## HOW TO USE THIS FILE

- Start: read the FILE MAP below → open the pointed files for details
- Database structure → `schema.sql` (the source of truth for tables/indexes)
- Secrets/connections → `.env` (gitignored, never commit)
- This file also contains DECISIONS and GOTCHAS that are written nowhere else

## PROJECT IN ONE LINE

Scrapes Facebook group/page posts + comments → builds a Supabase (Postgres)
database of comment AUTHORS (numeric FB id, name, gender, location, status,
last comment date, comment count, source origin) → per-brand CSV exports
for the client. Multi-VM: different VMs scrape different brands (aldi, tj,
costco...) into ONE central database.

## FILE MAP (what to read for what)

| file | read it for |
|---|---|
| `schema.sql` | **DB structure source of truth**: all tables, columns, indexes. Applied on connect only when the file changed (hash in table schema_version) |
| `author_db.py` | ALL database functions (Postgres/Supabase via psycopg2). Same signatures as the old SQLite layer. Auto-heal: aborted tx rollback, stale ping, dead reconnect, @_retryable on every op |
| `author_pipeline.py` | Comment → author processing: `_aggregate` (counts + max created_time), `process_post_batch` (batch, main.py CLI menu only). COMMENT_WORKERS=30 |
| `post_fetcher.py` | Reads feeds and QUEUES posts (no comments). Waves of 3 sources saved in ONE insert, cursors saved after it; 10-20s pause per wave, 1-2 min after each round. Overview in logs/rounds.log. Called by the GUI |
| `comment_fetcher.py` | Terminal script that works off the queue: `--workers N`, `--once`, `--retry-failed`. One copy only (advisory lock) |
| `comment_scraper.py` | GraphQL comment/reply fetching + parsing (`collect_comments`, `fetch_replies`). Extracts author id/name/gender, created_time. `retry_request`: proxy rotation + "comments" throttle stream |
| `group_post_scraper_v2.py` | Group feed pagination. `fetch_posts(limit, min_comments, batch_size, on_batch_complete, resume, max_hours, deadline, group_id)`. Null-node guards. Reels INCLUDED |
| `post_scraper.py` | Page feed pagination. Same signature + `user_id` param |
| `fb_location.py` | Location lookups: curl_cffi impersonation (chrome116/safari15_5), desktop /about + mobile fallback, JS-redirect following, degraded-render retries, generic keyword scan. All extraction regexes live here |
| `location_filler.py` | Logged-out filler (Tier 1): NUMERIC authors only (pfbids are left to ads_power_filler.py), 10 workers like AdsPower: each takes the next ID from a shared queue, saves 50 results in ONE transaction (author_db.save_lookups, also stores the profile link from the page's canonical tag), then pauses 10-20s; 20s between passes. Standalone: `python location_filler.py` |
| `ads_power_filler.py` | **Logged-in browser filler (Tier 2)**: AdsPower local API → Selenium (view-source navigation) → resolves EVERYTHING logged-out couldn't. Flags: --id, --limit, --once |
| `throttle.py` | Per-stream rate-limit pauses: feed / comments / locations (2 min, independent) |
| `facebook_ui.py` | GUI. Saved brands + links, "Fetch Posts" (queues only, via post_fetcher). Simple Post tab |
| `main.py` | CLI menu + `extract_group_id/user_id/post_id_from_url` (3-attempt retry each) |
| `cursor_store.py` | Pagination cursors — LOCAL per-VM file `cursors.json` (NOT in Supabase, by design) |
| `run_log.py` | Per-source log files (logs/group_<id>.log etc.), thread-local, file-only |
| `proxy_utils.py` | Proxy config: rotating (dataimpulse) / static (cookie mode). `refresh_proxy` |
| `export_csv.py` | REMOVED — replaced by the client dashboard (dashboard/), which serves the same per-brand CSV export |
| `stats.py` | 5-line DB stats |
| `migrate_to_supabase.py` | ONE-TIME SQLite → Supabase data migration |
| `single_post_image.py` | Simple-post image fetch (used by Simple Post tab) |
| `data.txt` | User's notes: ALDI brand URLs (13 groups + 2 pages) |
| `.agents/skills/` | Installed Supabase skills (gitignored): postgres best practices + platform guide |

## DATABASE (Supabase — session pooler)

Connection: `.env` → `DB_CONNECTION` (session pooler string — direct
db.<ref>.supabase.co is IPv6-only and does NOT resolve; pooler required).
One persistent connection per process, auto-healed (see author_db).

### Tables (full DDL in schema.sql)

```
authors:        user_id (PK, numeric after conversion), first_name, last_name,
                gender, location, status, last_comment_date, comment_count, updated_at,
                profile_url (resolved link e.g. facebook.com/tammykolden; AdsPower filler only, NULL for older rows)
sources:        source_id (PK), type (group/page), name, url, brand
author_sources: (user_id, source_id) PK, first_seen, last_seen, sightings,
                interaction (1=comment, 0=like; PK gets interaction when the likes
                scraper ships - swap with scrapers paused, see schema.sql)
saved_links:    (brand, url) PK, source_id (cached), position   ← brands/links saved in the GUI
scraped_posts: post_id (PK), post_type, source_id, interaction, status, attempts, scraped_at
                status 0=pending 1=processing 2=done 3=failed (3 attempts). Default 2.
                ← dedup AND the comment queue. source_id = group/page the post
                  came from (NULL for posts scraped before Dec 2026 - backfill
                  from per-source logs done: ALDI 7,480 + Trader Joe 10,985 = all rows
                  as of 7 Dec 2026). interaction 1=comments 0=likes
pfbid_map:      pfbid (PK) → numeric_id                  ← repeat sightings = 0 requests
brand_summary:  brand (PK), authors, done, pending, no_location,
                pfbid_failed, numeric_ids, sources, comments   ← status-based counts
source_summary: source_id (PK), name, type, brand, authors
                ← precomputed for the dashboard. Refreshed ONLY by pg_cron
                  (job 'refresh-brand-summary', every 30 min, function
                  refresh_brand_summary(), setup: dashboard/setup_cron.py,
                  idempotent — creates tables, schedules, backfills once).
                  Function raises its own statement_timeout to 10min
                  (2min default too tight at 1M+ rows). No Python
                  refresh path — the dashboard only READS these tables
```

Indexes: PKs everywhere + partial `idx_authors_pending_location (WHERE location IS NULL)`
+ `idx_author_sources_source` + `idx_sources_brand`.

### authors.status (lifecycle)
- `pending`      → never checked (filler queue)
- `done`         → location found
- `no_location`  → checked, numeric ID, nothing public — FINAL, never retried
- `pfbid_failed` → resolution login-walled — retryable (reset: set location=NULL)

### location column states
- NULL = never attempted → filler picks up
- ''   = attempted, nothing found → never retried
- text = found

### Two count columns (both needed)
- `authors.comment_count` = TOTAL lifetime activity (CSV sort key, client-facing)
- `author_sources.sightings` = per-source breakdown
- Failed pfbids keep BOTH the count and their junction rows (so a later AdsPower retry keeps the brand link). Authors whose rows were deleted before this change (~28.6k) stay unlinked

## KEY FLOWS

### Scraping (two processes on one VM)
```
GUI "Fetch Posts" -> post_fetcher.run
  waves of 3 sources -> one insert (status 0) -> THEN feed cursors saved
  10-20s per wave; 1-2 min between rounds; no backlog limit
python comment_fetcher.py
  claims 100 pending at a time (-> 1) into memory, 30 workers; >=10s between claims, 60s when empty, save_post_result = authors + source links
  + status 2 in ONE transaction (never double counts)
  error or no post data in the reply -> back of queue; 3 attempts -> 3 (failed)
  on start: all status 1 -> 0 (why only one copy may run)
  comments are fetched logged-out (GUI cookies are not passed to it)
```

### Location filling (two tiers)
```
Tier 1: location_filler.py — logged-out, free, no account risk
        → pending NUMERIC authors only (pfbids are not touched); ONE request: the mobile
          profile page. Login wall → status stays 'pending' + location '' (parked for Tier 2)
Tier 2: ads_power_filler.py — AdsPower + Selenium, LOGGED-IN account
        → ALL pfbids first (pending + pfbid_failed), then numeric no_location retries
        → view-source navigation (raw HTML, no render)
        → paced: 2s + jitter per visit
```

### pfbid → numeric conversion
```
pfbid row → resolved (mobile redirect gives numeric id; location if present)
  → authors row re-keyed to numeric (pfbid row deleted)
  → author_sources junction rows re-keyed (sightings merged)
  → pfbid_map saves mapping (repeat sightings = 0 requests)
Failed → status pfbid_failed, junction rows KEPT (a retry that resolves it re-keys them)
```

## .ENV VARIABLES (gitignored — never commit)

```
DB_CONNECTION        Supabase session pooler string (postgresql://postgres.<ref>:pw@aws-0-<region>.pooler.supabase.com:5432/postgres)
ROTATING_PROXY       dataimpulse rotating proxy (no country pin)
STATIC_PROXY         static proxy (cookie mode only; country pin as needed)
SUPABASE_URL/KEYS    REST client creds (NOT used by the data layer — raw Postgres is)
ADS_POWER            AdsPower API key (browser filler)
PROFILE              AdsPower profile id (browser filler)
ADSPOWER_API_BASE    http://local.adspower.net:50325
ADSPOWER_WAIT        seconds between batches of tabs (default 2)
ADSPOWER_TABS        pages loaded in parallel tabs per batch (default 1 = one at a time)
```

## COMMANDS

```
python facebook_ui.py                 GUI (fetches posts into the queue)
python comment_fetcher.py              fetches comments for queued posts
python location_filler.py             logged-out filler (continuous; --once = single pass)
python ads_power_filler.py            logged-in browser filler (continuous)
python ads_power_filler.py --id <id>  test ONE author (pfbid or numeric)
python ads_power_filler.py --limit 50 --once   (ADSPOWER_TABS=N = pages loaded at once, default 1)
python export_csv.py --brand aldi     REMOVED — use the dashboard Exports page
python stats.py                       5-line DB stats
python migrate_to_supabase.py fb_authors.db   one-time SQLite migration
```

## DECISIONS & GOTCHAS (written nowhere else)

1. A source's turn ends after the feed page that reaches 5 posts (usually 6) - never
   stop mid-page, the cursor skips the whole page; 30 comment workers.
   Log messages go through run_log.mask, which hides user:password in URLs
2. Reels/videos INCLUDED (no skip) — client request
3. Comment text NEVER saved — only counts + author identity
4. Counts accumulate across runs; scraped_posts dedup prevents inflation
5. last_comment_date = FB's created_time, GREATEST() so it never regresses
6. Failed pfbids: authors row STAYS (prevents re-lookup) and junction rows STAY too (changed Dec 2026 - they used to be deleted, which left resolved authors with no brand link)
7. Cursors: LOCAL per-VM — each VM tracks its own rotation (user decision)
8. Empty feed page = NO cursor exists (FB protocol: cursor lives in the response)
   → stop; resume retries from the last good cursor
9. Null-node responses: guarded with `.get('node') or {}` in BOTH scrapers —
   cursor still captured from page_info, pagination continues
10. Rate limits: per-stream 2-min pauses (feed/comments/locations INDEPENDENT —
    comments kept working while feed was throttled, observed in logs)
11. ID extraction (group/page/post): 3 attempts, 3s delays — mandatory for flow
12. curl_cffi impersonation fixed TLS-fingerprint degraded renders
    (was 2/5-3/5 success, now 5/5)
13. Generic keyword scan = final extraction fallback (Lives in/From/Current city/
    Hometown/Moved to + place) — no false positives on 6 known no-location profiles
14. view-source: navigation in ads_power_filler = lighter raw-source lookups
    (user's idea); source text unescaped from the <pre> wrapper
15. Filler split from GUI: runs as an independent process (user decision)
16. Supabase API client NOT used for the data layer — raw Postgres because:
    atomic count accumulation (API read-modify-write = race conditions between
    VMs), bulk upserts (1 statement vs 150 HTTP calls), DDL, joins, transactions
17. Session pooler (not transaction pooler): few long-lived connections fit
    session mode; switch = port 5432 → 6543 if ever scaling to many VMs
18. HAR files contain session cookies — gitignored, never commit
19. psycopg2 gotcha: never pass empty-tuple params with literal % in SQL
    (LIKE 'fresh_p%' breaks interpolation) — helpers skip params when None
20. Postgres ON CONFLICT: qualify existing-row refs with the table name
    (authors.col) — unqualified refs are AmbiguousColumn errors.
    BIT US Dec 2026: merge_author had THREE bare refs (comment_count,
    status in CASE, and the count) — silent since the empty-DB days
    (DO UPDATE never ran), exploded after the 37k migration landed
    (every repeat author hit the conflict path → 42702 error storm,
    merges silently lost). Fixed + conflict-path verified with a
    rolled-back test. migrate_to_supabase.py author_sources upsert
    had the same bug (LEAST/GREATEST bare refs) — also fixed.
    RESTART any running filler/scraper VM after pulling this fix.

## KNOWN LIMITATIONS

- Logged-out lookups hit login walls / degraded renders (IP-reputation flakiness)
  → Tier 2 (AdsPower) covers the residual; user is building this path
- last_comment_date = latest comment on SCRAPED posts only (not all of FB)
- Likers: logged-out tooltip = preview only (~6-10 names, pfbid ids);
  full list is login-gated (needs fresh cookies)
- Sharers: available logged-out via tooltip (doc 9843821265734688) — NOT yet integrated
- Supabase free tier: 500MB — Pro ($25/mo, 8GB) needed for 1M+ authors per brand
- Old SQLite rows (pre-feature) have NULL last_comment_date/status — they
  backfill when authors are re-encountered in new scrapes

## SUPABASE GRAPHQL ENDPOINTS (reference)

- Reaction tooltip (likers preview, logged-out OK): doc 26417294487963485
  variables: {feedbackTargetID: base64("feedback:<pfbid>"), reactionID: "1678524932434102"}
- Shares tooltip (sharers w/ NUMERIC ids, logged-out OK): doc 9843821265734688
  variables: {feedbackTargetID: base64("feedback:<pfbid>")}
- Full likers dialog (COOKIES REQUIRED — fresh session): doc 29771866012403077
  variables: {count: 10, cursor, feedbackTargetID, id, nameQuery: null,
              reactionID: null, scale: 2}
- Logged-out reactor dialog → "Unauthorized logged out query" (code 1675002) — hard block
- Rate limit reply: {"errors":[{"message":"Rate limit exceeded","code":1675004}]}
- Logged-out GraphQL block: code 1675002 "Unauthorized logged out query"

## CURRENT STATE (as of this file's writing)

- Supabase layer: LIVE and verified (schema, round-trip, accumulation, statuses,
  brand export, cursors, auto-heal — all tested green)
- Local SQLite: deleted (was test data). Real 37k-row SQLite lives on the
  server — run migrate_to_supabase.py THERE once
- ads_power_filler.py: built, needs live testing on the AdsPower VM (--id test)
- Server DB was emptied by user request — fresh start for branded scraping
- Migration HAS since run: 35.8k authors + 14 sources live in Supabase
- Client UID matching (Dec 2026): TWO lists, 01 = fb_matched_uids.txt (authors.matched) and
  02 = fb_email_uids.txt (authors.matched2, MATCH_FILE_2; subset of 01); both in the project
  root of the DASHBOARD server (or MATCH_FILE in .env), git-ignored, personal
  data. dashboard/matcher.py runs inside app.py every 30 min, reads only
  unchecked numeric IDs and sets authors.matched (NULL = unchecked); runs are
  logged in match_log. brand_summary/source_summary carry checked + matched
  (pg_cron). Columns come from setup_cron.py, NOT schema.sql: run it once
  after changes. New list: `python3 matcher.py --recheck`. This is the only
  thing the dashboard writes. Page: /matches.
- Client dashboard: dashboard/ folder (Flask, read-only, password-gated).
  Run `python3 app.py` there → localhost:5001. Reuses author_db but skips
  schema init (its ALTER TABLE locks stall against live scraper writes)
  and commits after every SELECT (no idle-in-transaction sessions).
  Brand-first flow: login → /select-brand → session['brand'] scopes every
  page (Overview stats, Matches, Exports). Overview reads ONLY the
  brand_summary + source_summary tables, refreshed solely by pg_cron
  every 30 min. Page loads never scan authors/author_sources.
  Top locations card removed (noisy extraction output, user request)

## Cookie filler (fb_location_filler_cookie.py)

Logged-in filler without a browser. Accounts in fb_accounts.txt (git-ignored),
one per line `proxy | cookie`; one worker per account; an account without a
proxy is skipped. Queue: pfbid pending first, then login-wall numerics
(status pending). One request per profile: the www profile page, location read
from the "Personal details" rows (feature_surface current_city / hometown);
/about no longer carries them. Saves with the AdsPower filler's rules. A page
not served as the account (dead cookie) stops that account and saves nothing.

## Logged-out pfbid resolving (location_filler.py, Dec 2026)

fb_location.pfbid_lookup: m.facebook.com/<pfbid> with safari_ios, redirects
followed by hand. A walled profile answers with a "refresh" header
fb://profile/?id=N (numeric id only); an open one redirects to the full page
(id + location). Status login_wall = only readable logged in; run those with
`fb_location_filler_cookie.py --walled`. author_db.save_pfbids merges into the
numeric row and never erases a saved location. Comment author links are saved
in authors.profile_url when Facebook sends a non-pfbid one.
