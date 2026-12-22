# CONTEXT MAP — Facebook Author Location Scraper

> Give this file to a new session. It points to everything + contains the
> knowledge that exists nowhere else in the code.

## HOW TO USE THIS FILE

- Start: read the FILE MAP below → open the pointed files for details
- Database structure → `schema.sql` + `dashboard/setup_cron.py`
- Secrets/connections → `.env` (gitignored, never commit)
- This file also contains DECISIONS and GOTCHAS that are written nowhere else

## PROJECT IN ONE LINE

Scrapes Facebook group/page posts + comments → builds a Postgres database of
comment AUTHORS (numeric FB id, name, gender, location, status, last comment
date, comment count, source origin) → per-brand CSV exports and UID-list match
rates for the client. Several machines write into ONE central database.

**Client priority (Dec 2026): resolve the NUMERIC ID. Location is a bonus.**
A login-walled profile does not need a location or profile link.

## WHERE THINGS RUN

- Database: self-hosted Supabase (Openship), see DATABASE below
- Linux server (`/root/facebook_location_fetcher`): the dashboard
- Windows machine: the fillers
- Mac: development (`python3`)
- Each machine has its own `.env`, `cursors/` folder (one file per source) and logs

## FILE MAP (what to read for what)

| file | read it for |
|---|---|
| `schema.sql` | Core tables/indexes. Applied on connect only when the file changed (hash in table schema_version) |
| `author_db.py` | ALL database functions (psycopg2). One shared connection, auto-heal (rollback, stale ping, reconnect), @_retryable |
| `author_pipeline.py` | Comments → author counts (`_aggregate`, keeps the author's profile link). COMMENT_WORKERS=30 |
| `post_fetcher.py` | Reads feeds and QUEUES posts (no comments). All brands run at once (one thread each); inside a brand the sources go one after another: ~5 posts (2 feed pages) per turn, saved, then a 10 s pause (`SOURCE_PAUSE`), next source, repeated until each feed ends. Feed rate limits: no pause (`throttle.PAUSE_MINUTES`), a source gives up after 15 in a row (`MAX_RATE_LIMIT_RETRIES`). Overview in logs/rounds.log. Called by the GUI |
| `comment_fetcher.py` | Works off the post queue: one shared pool of 60 workers (`--workers N`) split evenly between the brands that have posts (a worker takes its next post from the brand with the fewest in flight, so empty brands free their share). Inside a brand every source gets a turn (oldest post of each source first, old to new). **Several VMs can run it at once** and share the queue: each claim records `claimed_by` (= `VM_NAME` in `.env`, default the machine name; names must differ) and `claimed_at`; claims of one brand take turns (advisory lock), a start only puts back its OWN unfinished posts, posts stuck >60 min (a dead VM) are put back by whoever runs. One copy per VM (advisory lock). `--once`, `--retry-failed` |
| `comment_scraper.py` | GraphQL comment/reply fetching + parsing; `find_story_id` (see gotchas). `retry_request`: proxy rotation + "comments" throttle stream |
| `group_post_scraper_v2.py` | Group feed pagination. Null-node guards. Reels INCLUDED |
| `post_scraper.py` | Page feed pagination |
| `likes_scraper.py` | Who reacted to a post. By hand it only prints; `--cookies` = full list |
| `likes_fetcher.py` | **Saves likers**: one worker per account of fb_accounts.txt, posts = scraped_posts (like_status). An account takes 5 oldest posts of ONE brand (`BRAND_BATCH`), then the next brand in line (fewest accounts on it, then served longest ago), so no brand (ALDI) holds all accounts; with one brand left, all accounts work on it. Per account: at most 10,000 requests per local day (`DAILY_CAP`, counted in `likes_usage/`, survives restarts; checked between posts, then the account rests until tomorrow and its queued posts go back to the others); after a rate limit it waits 7-10 min (`RATE_LIMIT_PAUSE`) |
| `fb_location.py` | Lookups: `pfbid_lookup` + `get_location_mobile` (logged out), extraction regexes, `norm_profile_url` |
| `location_filler.py` | **Logged-out filler** (main one): pfbids only for now |
| `fb_location_filler_cookie.py` | **Logged-in filler without a browser** (account cookies + proxies) |
| `ads_power_filler.py` | **Logged-in browser filler** (AdsPower + Selenium). Its save rules (`_push`) are also used by the cookie filler |
| `dashboard/` | Flask client dashboard: `app.py`, `db.py` (queries), `matcher.py` (UID lists), `setup_cron.py` (summary tables) |
| `throttle.py` | Per-stream rate-limit pauses: feed / comments / locations (2 min, independent) |
| `facebook_ui.py` | Desktop GUI. Saved brands + links, "All brands", "Fetch Posts" (queues only). Simple Post tab |
| `main.py` | CLI menu + `extract_group_id/user_id/post_id_from_url` |
| `cursor_store.py` | Pagination cursors — LOCAL per-machine `cursors/` folder, one file per group/page (not in the DB, by design); an old `cursors.json` is split into it on first run |
| `run_log.py` | Log files, thread-local; `mask` hides user:password in URLs |
| `proxy_utils.py` | Rotating proxy / static proxy (GUI cookie mode) |
| `stats.py` | Quick DB counts |
| `single_post_image.py` | Image fetch for the Simple Post tab |
| `mobile_login.py` | **Mints iOS-app access tokens** by reverse-engineered login (see MOBILE LOGIN below). `--import-accounts <file>`, `--db` / `--db --all`, or standalone `--username/--password/--fakey` |
| `likes_fetcher_mobile.py` | **Saves likers via the iOS app API** (reads page posts too, which the cookie-based `likes_fetcher.py`/web API cannot). One worker per token from `mobile_accounts` (DB) or `FB_IOS_TOKENS` (.env), each through its own bound proxy. Same brand rotation, pacing and daily cap as `likes_fetcher.py` |
| `comment_fetcher_ios.py` | **Saves comments via the iOS app API** (query `FBIREFeedbackTopLevelCommentAtConnectionQuery` with the "show all comments" `intent`, variables in `comment_ios_variables.json`): up to 500 top-level comments per request, numeric author id on every comment. Same queue/saving as `comment_fetcher.py` (shares `scraped_posts.status`; claims under `claimed_by = <VM>:ios`, so the two never put back each other's posts). One worker per `mobile_accounts` row with `purpose='comments'`, each through its own proxy; pacing/rests/rate-limit waits as likes_fetcher_mobile. Replies off by default (`--replies` = first level only). An empty 200 answer = throttled account (waits like a rate limit). Numeric post ids need the saved `feedback_id` or the web lookup (iOS refuses `feedback:<numeric id>`) |
| `ios_likes_test.py` | Quick check: is a token (DB or .env) still good? Prints total likes on a test post |
| `extras/` | Old/unrelated files moved out of the way (reverse-engineering captures, one-time migration scripts, stale credential files). Gitignored - nothing here is tracked |

Moved to `extras/` (see above): `migrate_to_supabase.py` (old one-time SQLite →
Postgres migration, already done), `data.txt` (brand group/page URLs - the GUI
uses the `saved_links` table, not this file).

## DATABASE (self-hosted Supabase on Openship, moved Dec 2026)

Connection: `.env` → `DB_CONNECTION`, a direct Postgres connection (user
`postgres`, port 5432, no pooler, NO SSL). Postgres 17, max_connections 100.
Raw Postgres only — the Supabase API client is not used.

### Tables

```
authors:        user_id (PK: numeric id, or pfbid until resolved), first_name,
                last_name, gender, location, status, last_comment_date,
                comment_count, updated_at, profile_url,
                matched / matched2 (setup_cron.py)
sources:        source_id (PK), type (group/page), name, url, brand
author_sources: (user_id, source_id) PK, first_seen, last_seen, sightings,
                interaction (1=comment, 0=like)
saved_links:    (brand, url) PK, source_id (cached), position
scraped_posts:  post_id (PK), post_type, source_id, interaction, status,
                attempts, scraped_at,    ← dedup AND the comment queue
                like_status, like_attempts   ← likes_fetcher.py
                feedback_id  ← saved by post_fetcher (the id the likes API needs); likes_fetcher_mobile
                uses it, else falls back to the web lookup (likes_scraper.feedback_id)
                status 0=pending 1=processing 2=done 3=failed (3 attempts)
pfbid_map:      pfbid (PK) → numeric_id  ← repeat sightings = 0 requests
brand_summary / source_summary: precomputed dashboard numbers
match_log:      one row per matching batch
vm_usage:       (vm, day, tool) PK, bytes_down, bytes_up, requests  ← usage.py: bandwidth per VM,
                added every 10 min (atomic +=). likes_fetcher_mobile counts only its web feedback-id
                lookup (iOS API calls use each account's own proxy and are skipped); not counted: AdsPower
proxy_guard.py: comment_fetcher / post_fetcher / location_filler / likes_fetcher_mobile stop ALL workers
                (like Ctrl+C, forced after 60 s) when the shared proxy answers 407 = finished or bad login;
                posts failed meanwhile go back untouched. A 407 on a mobile account's own proxy stops only that account
mobile_accounts: username (PK), password, fakey, proxy, device (jsonb),
                token, uid, token_minted_at, last_attempt_at, last_error
                ← mobile_login.py / likes_fetcher_mobile.py
                purpose: 'likes' (likes_fetcher_mobile) or 'comments' (comment_fetcher_ios), default 'likes';
                set with `mobile_login.py --set-purpose comments --usernames a,b` or `--import-accounts f --purpose comments`
```

`brand_summary`, `source_summary`, `match_log`, the matched columns and
`refresh_brand_summary()` come from `dashboard/setup_cron.py`, NOT only
schema.sql. Run it by hand once after changing it (safe to re-run). pg_cron
runs the refresh every 30 min.

### authors.status
- `pending`      → never checked, or (older numeric rows) walled and waiting for a login
- `done`         → location found
- `no_location`  → checked, nothing public
- `login_wall`   → only readable logged in (logged-out filler)
- `pfbid_failed` → a logged-in filler could not resolve the pfbid

### location column
- NULL = never tried → the logged-out filler picks it up
- ''   = tried, nothing found
- text = found

### Comments and likes are counted apart
- `authors.comment_count` (CSV sort key) / `authors.like_count`
- `author_sources.sightings` (comments) / `author_sources.likes` per source
- A person can have both; likers-only have comment_count 0
- Unresolved pfbids KEEP their rows, so a later resolve keeps the brand link

## KEY FLOWS

### Scraping
```
GUI "Fetch Posts" -> post_fetcher.run
  waves of 3 sources -> one insert (status 0) -> THEN feed cursors saved
python comment_fetcher.py
  claims 100 pending posts, 30 workers; authors + source links + status 2 saved
  in ONE transaction (never double counts)
  error or no post data -> back of queue; 3 attempts -> failed
  on start: status 1 -> 0 (why only one copy may run)
  comments are fetched logged out
```

The comment author's profile link is saved in `authors.profile_url` when
Facebook sends a non-pfbid one.

### likes_fetcher.py (logged in, accounts + proxies from fb_accounts.txt)
```
one post per account at a time, oldest first (scraped_posts.like_status 0)
post's reaction id read logged out, then the full list, 10 people per request
(Facebook caps it at 10), 2-4s between pages, rest 5-10 min every 30-40 min
a post is saved when its list is complete, in ONE transaction (never double
counts); stopped halfway = read again from the start
--once, --limit N posts, --accounts N, --retry-failed. One copy only
```
Likers come with numeric id and profile link, no gender, no reaction time and
no location (location_filler.py skips numeric ids for now). Do not run it together with the
cookie filler on the same accounts.

Logged out (`likes_scraper.py` without --cookies) only gives ~19 people per
reaction type, mostly pfbid; the full list is refused (code 1675002). Some pages
show reaction counts but no names even logged in.

Gender of a login-walled profile cannot be read logged out (open profiles have
`"gender"` on the www profile page). Guessing from first name against known
authors tested 99.4% correct on 84% of people - NOT built.

### Mobile login + likes_fetcher_mobile.py (iOS app API, reverse-engineered)

Why this exists: the cookie-based web scraper (`likes_scraper.py`/`likes_fetcher.py`)
returns an EMPTY reactor list for PAGE posts (confirmed: posts with a "done,
0 likers" status genuinely have hundreds of reactors when read the way the
real iOS app reads them). The iOS app's own GraphQL API
(`FBAllReactorsOfContentQuery`, 50 people/page incl. gender, works for both
group AND page posts) needs a per-ACCOUNT `Authorization: OAuth <user token>`
header, not cookies - so getting that token means logging in as the iOS app
does, which Facebook does not document and actively obfuscates.

**mobile_login.py** reverse-engineers that login byte-for-byte (confirmed
empirically against real accounts, not from assumption):
```
password field: "#PWD_WILDE:2:<unix_ts>:<base64 payload>"
  payload = version(1) + key_id(1) + iv(12) + rsa_len(2, LE) + rsa(key_len)
            + gcm_tag(16) + gcm_ciphertext
  AES-256-GCM encrypts the password (associated_data = the timestamp string)
  RSA-PKCS1v15 (NOT OAEP) encrypts the AES key
  the RSA public key is NOT embedded in the app - fetched live per login from
  graph.facebook.com/pwd_key_fetch (cached per device_id for its seconds_to_live)
every pre-login graph.facebook.com call needs the app-level header
  Authorization: OAuth 6628568379|c1e620fa708a1d5696fb991c1bde5662
login: FBBloksActionRootQuery-com.bloks.www.bloks.caa.login.async.send_login_request
2FA (if needed): the context is rendered through
  com.bloks.www.two_step_verification.entrypoint first (FBBloksAppRootQuery,
  its own client_doc_id - calling verify_code.async directly on some accounts'
  contexts crashes with a generic field_exception), THEN
  com.bloks.www.two_step_verification.verify_code.async with the TOTP code
flow_source ("two_factor_login", "pre_authentication", ...) VARIES per account
  and must be echoed back exactly as the login step sent it, not assumed
```
Device identity (`device_id`, `machine_id`, `cloud_trust_token`,
`secure_family_device_id`, `waterfall_id`) is generated once per account and
SAVED (`mobile_accounts.device`, jsonb) - reused on every later login so it
keeps looking like the same phone. **Never switch an account between no-proxy
and a proxy, or between two different proxies, across logins** - a login from
a new/unrecognized network the account hasn't used before reads as suspicious
and can trigger a checkpoint on an otherwise-healthy account (seen live).

```
python3 mobile_login.py --import-accounts accounts.txt   # pasted blocks -> mobile_accounts, no login
python3 mobile_login.py --db                              # logs in every account with no token yet
python3 mobile_login.py --db --all                        # also re-logs in accounts that already have one
```
Accounts file: blank-line-separated `name=/username=/password=/fakey=/proxy=`
blocks (`proxy` = `host:port:user:pass`, one proxy per account - bind it from
the very first login and never change it). 8s pacing between accounts
(`--delay`) to avoid the throttling seen from rapid repeat logins on one
account. A failed login (`LoginFailed`) or crash is recorded in
`mobile_accounts.last_error`/`last_attempt_at`, not retried automatically.

**likes_fetcher_mobile.py** then reads: `load_accounts()` prefers `.env`
(`FB_IOS_TOKENS`, comma separated, no proxy) and falls back to
`mobile_accounts` in the DB (each with its own bound proxy) when `.env` is
empty. One `MobileWorker` per account/token, reusing `likes_fetcher.py`'s
`Worker.loop()` as-is (same brand batches/pauses/daily cap/MAX_FAILS - see
FILE MAP). Tokens are loaded ONCE at process start; a token minted later
(or a dead one refreshed via `mobile_login.py --db`) only takes effect on the
NEXT run, not inside an already-running process. A token that comes back
expired/invalidated (codes in `TOKEN_EXPIRED`) is treated as `LoggedOut`:
that one worker releases its queue and stops for the rest of the run, same as
a dead cookie does in `likes_fetcher.py` - no auto re-login mid-run.

Server hard-caps `FBAllReactorsOfContentQuery` at 50 people per page
(confirmed: asking for `count=100`/`200` silently still returns 50) - `PAGE_SIZE
= 50` is already at the real ceiling, not a tunable choice.

### location_filler.py (logged out)
```
pfbids only (comment_count desc); numerics are skipped while
INCLUDE_NUMERIC = False. No cap; --limit N, --once
30 workers, each saves 50 results in one transaction, then pauses 10-20s
2 attempts per profile; a network error saves nothing (retried next pass)

pfbid   -> pfbid_lookup: m.facebook.com/<pfbid>?_rdc=1&_rdr, safari_ios,
           redirects followed by hand
             walled: "refresh: fb://profile/?id=N" header -> numeric id only
             open:   redirects to the full page -> id + location + link
             sent to login without an id: retried once, then login_wall
numeric -> get_location_mobile: the mobile profile page

location -> done | nothing public -> no_location | walled -> login_wall
```
`author_db.save_pfbids` moves the pfbid row into the numeric row (counts and
sources added, pfbid_map saved) and never erases a saved location.

### fb_location_filler_cookie.py (logged in, no browser)
```
fb_accounts.txt (gitignored), one account per line:  proxy | cookie
one worker per account; an account without a proxy is skipped
queue: pfbid pending first, then numeric pending
  --walled        only login_wall rows
  --retry-failed  also pfbid_failed pfbids
  --once, --limit N
  --test <id|pfbid>  print only, save nothing
one request per profile: the www profile page, location from the
"Personal details" rows
2-4s between profiles, 10-20s per batch of 50, rest 5-10 min every 30-40 min
3 tries on network errors; 5 failed profiles in a row stop the account;
login/checkpoint/"not served as this account" stops it at once
rate limited -> that account waits 10 min
```

### ads_power_filler.py (logged in, browser)
```
all pfbids with no location, then numerics (pending first, then retries)
view-source navigation; one Chrome per AdsPower profile
--once, --limit N, --profiles N, --id <id> (tests one AND saves it)
```

### Dashboard
```
cd dashboard && python3 app.py        (port 5010, or DASHBOARD_PORT)
login (DASHBOARD_PASSWORD) -> pick a brand -> Overview, Matches, Exports
```
- Overview and Matches read the summary tables (up to 30 min old)
- Overview: Total authors, Numeric ID (resolved %), Pending (pfbid still waiting),
  Not resolved (pfbid with status pfbid_failed or login_wall), With location
- Export: all numeric-ID authors, any status; over 50,000 rows → zip of CSV parts
- The dashboard never applies schema changes (they would lock live tables)

### Client UID matching
- Two lists, one numeric ID per line, in the project root of the dashboard
  server (personal data, gitignored): 01 = `fb_matched_uids.txt`
  (`MATCH_FILE`), 02 = `fb_email_uids.txt` (`MATCH_FILE_2`, a subset of 01)
- `matcher.py` runs inside app.py every 30 min, checks only unchecked numeric
  IDs against both lists, sets `authors.matched` / `matched2`
- New list file: `python3 matcher.py --recheck`

## .ENV VARIABLES (gitignored — never commit)

```
DB_CONNECTION         postgresql://postgres:<password>@<host>:5432/postgres
ROTATING_PROXY        rotating proxy (scraping + logged-out lookups)
STATIC_PROXY          static proxy (GUI cookie mode only)
DOC_GROUP, DOC_PAGE   feed query doc ids (GUI refuses to fetch without them)
DASHBOARD_PASSWORD, DASHBOARD_PORT, DASHBOARD_SECRET_KEY
MATCH_FILE, MATCH_FILE_2   optional list paths
FB_ACCOUNTS_FILE      optional, default fb_accounts.txt
ADS_POWER             AdsPower API key
ADSPOWER_PROFILES     profile ids, comma separated (or PROFILE; empty = all)
ADSPOWER_API_BASE, ADSPOWER_WAIT, ADSPOWER_TABS
FB_IOS_TOKENS         optional, comma separated iOS tokens (likes_fetcher_mobile.py,
                      ios_likes_test.py); empty = read mobile_accounts from the DB instead
```

## COMMANDS

```
python3 facebook_ui.py                   GUI (queues posts)
python3 post_fetcher.py                  queue posts from the saved brands (--brand, --count, --resume, --max-hours)
python3 comment_fetcher.py               comments for queued posts
python3 likes_fetcher.py                 likers of scraped posts (uses accounts)
python3 location_filler.py               logged-out filler (continuous; --once, --limit 500)
python3 fb_location_filler_cookie.py     logged-in filler, cookies (--walled for login_wall rows)
python3 ads_power_filler.py              logged-in filler, AdsPower
python3 dashboard/setup_cron.py          create/update summary tables + cron job
python3 stats.py                         quick DB counts
```

Logs in `logs/`: `rounds.log`, `<type>_<source id>.log`, `filler_locations.log`, `likes_<last 6 of c_user>.log`,
`cookie_<last 6 of c_user>.log`, `adspower_<profile>.log`.

## DECISIONS & GOTCHAS (written nowhere else)

1. A source's turn ends after the feed page that reaches 5 posts - never stop
   mid-page, the cursor skips the whole page
2. Reels/videos INCLUDED — client request
3. Comment text NEVER saved — only counts + author identity
4. Counts accumulate across runs; scraped_posts dedup prevents inflation
5. last_comment_date = FB's created_time, GREATEST() so it never regresses
6. Story ID for comments is `S:_I<owner>:<post_id>:<number>`. The scraper
   guesses number = post_id; for some posts (events, picture updates, reels)
   that returns nothing, so `find_story_id` reads the real one from the post page
7. mbasic.facebook.com is useless (always login). Logged-in m.facebook.com
   returns a JavaScript shell with no data — logged-in lookups use www
8. Logged in, the location is on the main profile page ("Personal details"),
   not on /about
9. Empty feed page = NO cursor → stop; resume retries from the last good cursor
10. Null nodes: guarded with `.get('node') or {}` in both feed scrapers
11. Rate limits pause per stream (feed/comments/locations are independent)
12. curl_cffi browser impersonation is required (TLS fingerprint)
13. Raw Postgres, not the Supabase API: atomic count accumulation across
    machines, bulk upserts, transactions
14. Concurrent writers lock author rows in the same order (user_id COLLATE "C")
15. psycopg2: never pass empty-tuple params with a literal % in SQL
16. ON CONFLICT: qualify existing-row columns with the table name
    (`authors.col`), otherwise AmbiguousColumn
17. HAR files contain session cookies — gitignored, never commit. Same for
    `fb_accounts*.txt`, the UID lists and `exports/`

## KNOWN ISSUES / OPEN ITEMS

- `ads_power_filler.save_result` writes location '' on a numeric row after a
  merge with no location, which can erase a saved one (the cookie filler uses
  it too). `save_pfbids` does not have this problem
- Older walled numeric rows still have status `pending` (not `login_wall`), so
  `--walled` skips them; the plain cookie run includes them
- Some old junk location values remain ("Social media, …", "Lives in …")
- About 30k authors have no brand source, so per-brand numbers do not add up to
  all authors
- Database server: port 5432 is open without SSL — restrict it by firewall
  (Docker bypasses ufw) and enable backups in Openship
- last_comment_date = latest comment on SCRAPED posts only
- Sharers are not scraped
- A post's likes are read once; reactions added later are not picked up

## FACEBOOK GRAPHQL REFERENCE (reactions used by likes_scraper.py; shares not)

- Reaction tooltip (likers preview ~6-10, logged out OK): doc 26417294487963485
  variables: {feedbackTargetID: base64("feedback:<pfbid>"), reactionID: "1678524932434102"}
- Shares tooltip (sharers with NUMERIC ids, logged out OK): doc 9843821265734688
  variables: {feedbackTargetID: base64("feedback:<pfbid>")}
- Full likers dialog (COOKIES REQUIRED): doc 29771866012403077
  variables: {count: 10, cursor, feedbackTargetID, id, nameQuery: null,
              reactionID: null, scale: 2}
- Rate limit reply: {"errors":[{"message":"Rate limit exceeded","code":1675004}]}
- Logged-out block: code 1675002 "Unauthorized logged out query"
