-- Supabase/Postgres schema for the Facebook author scraper.
-- Applied automatically by author_db._init_schema() on first connect.

CREATE TABLE IF NOT EXISTS authors (
    user_id       TEXT PRIMARY KEY,
    first_name    TEXT,
    last_name     TEXT,
    gender        TEXT,
    location      TEXT,
    status        TEXT,
    last_comment_date TEXT,
    comment_count INTEGER NOT NULL DEFAULT 0,
    updated_at    TEXT
);

CREATE TABLE IF NOT EXISTS scraped_posts (
    post_id     TEXT PRIMARY KEY,
    post_type   TEXT,
    source_id   TEXT,                       -- group/page the post came from (NULL = unknown/old)
    interaction SMALLINT NOT NULL DEFAULT 1, -- 1 = comments scraped, 0 = likes scraped
    status      SMALLINT NOT NULL DEFAULT 2, -- 0 pending, 1 processing, 2 done, 3 failed
    attempts    SMALLINT NOT NULL DEFAULT 0, -- failed comment fetches
    scraped_at  TEXT
);

CREATE TABLE IF NOT EXISTS pfbid_map (
    pfbid      TEXT PRIMARY KEY,
    numeric_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sources (
    source_id TEXT PRIMARY KEY,
    type      TEXT,
    name      TEXT,
    url       TEXT,
    brand     TEXT
);

-- brands and links saved in the desktop app, read by the post fetcher
CREATE TABLE IF NOT EXISTS saved_links (
    brand     TEXT NOT NULL,
    url       TEXT NOT NULL,
    source_id TEXT,               -- resolved group/page id (cached)
    position  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (brand, url)
);

CREATE TABLE IF NOT EXISTS author_sources (
    user_id    TEXT,
    source_id  TEXT,
    first_seen TEXT,
    last_seen  TEXT,
    sightings  INTEGER NOT NULL DEFAULT 0,
    interaction SMALLINT NOT NULL DEFAULT 1, -- 1 = comment, 0 = like
    PRIMARY KEY (user_id, source_id)
    -- NOTE: when the likes scraper ships, both PKs become (.., interaction)
    -- (scraped_posts: (post_id, interaction); this table: (user_id, source_id,
    -- interaction)) and the ON CONFLICT targets in author_db follow. Done with
    -- the scrapers paused - an old-code ON CONFLICT would fail after the swap.
);

CREATE INDEX IF NOT EXISTS idx_authors_pending_location
    ON authors(user_id) WHERE location IS NULL;

CREATE INDEX IF NOT EXISTS idx_author_sources_source
    ON author_sources(source_id);

CREATE INDEX IF NOT EXISTS idx_sources_brand
    ON sources(brand);

-- columns for pre-existing partial tables (safe on fresh databases too)
ALTER TABLE authors ADD COLUMN IF NOT EXISTS status TEXT;
ALTER TABLE authors ADD COLUMN IF NOT EXISTS last_comment_date TEXT;
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS source_id TEXT;
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS interaction SMALLINT NOT NULL DEFAULT 1;
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS status SMALLINT NOT NULL DEFAULT 2;
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS attempts SMALLINT NOT NULL DEFAULT 0;
-- which comment fetcher (VM) took a post, and when: several VMs share one queue
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS claimed_by TEXT;
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ;
-- the post's feedback id (what the likes API needs), saved by post_fetcher so likes need no lookup
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS feedback_id TEXT;
-- only unfinished rows are indexed, so the queue stays fast and small
CREATE INDEX IF NOT EXISTS idx_scraped_posts_queue
    ON scraped_posts(status, scraped_at) WHERE status <> 2;
ALTER TABLE author_sources ADD COLUMN IF NOT EXISTS interaction SMALLINT NOT NULL DEFAULT 1;
CREATE INDEX IF NOT EXISTS idx_scraped_posts_source ON scraped_posts(source_id);
ALTER TABLE authors ADD COLUMN IF NOT EXISTS profile_url TEXT;  -- resolved link, e.g. facebook.com/tammykolden
ALTER TABLE sources ADD COLUMN IF NOT EXISTS brand TEXT;

-- precomputed per-brand aggregates for the client dashboard
-- (refreshed by pg_cron job 'refresh-brand-summary' every 30 min,
-- so page loads never scan the full authors/author_sources tables)
CREATE TABLE IF NOT EXISTS brand_summary (
    brand        TEXT PRIMARY KEY,
    authors      INTEGER NOT NULL DEFAULT 0,
    done         INTEGER NOT NULL DEFAULT 0,
    pending      INTEGER NOT NULL DEFAULT 0,
    no_location  INTEGER NOT NULL DEFAULT 0,
    pfbid_failed INTEGER NOT NULL DEFAULT 0,
    sources      INTEGER NOT NULL DEFAULT 0,
    comments     BIGINT  NOT NULL DEFAULT 0,
    refreshed_at TEXT
);
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS likes BIGINT NOT NULL DEFAULT 0;

-- per-source author counts for the dashboard Sources card
-- (same refresh cycle as brand_summary)
CREATE TABLE IF NOT EXISTS source_summary (
    source_id    TEXT PRIMARY KEY,
    name         TEXT,
    type         TEXT,
    brand        TEXT,
    authors      INTEGER NOT NULL DEFAULT 0,
    refreshed_at TEXT
);

-- ---- likes (likes_fetcher.py) ----
-- Comments and likes are counted apart, so a person can be either or both:
--   authors.comment_count > 0  commented     authors.like_count > 0  reacted
--   author_sources.sightings = comments      author_sources.likes = posts reacted to
ALTER TABLE authors ADD COLUMN IF NOT EXISTS like_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE author_sources ADD COLUMN IF NOT EXISTS likes INTEGER NOT NULL DEFAULT 0;
-- which posts have had their likes read (same numbers as status)
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS like_status SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE scraped_posts ADD COLUMN IF NOT EXISTS like_attempts SMALLINT NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_scraped_posts_likes
    ON scraped_posts(like_attempts, scraped_at DESC) WHERE like_status = 0;

-- ---- mobile accounts (mobile_login.py / likes_fetcher_mobile.py) ----
-- Login credentials + minted iOS-app tokens for the accounts used to read
-- reactors on page posts (the web scraper can't). device_id/machine_id are
-- kept so repeat logins for the same account reuse the same simulated phone.
CREATE TABLE IF NOT EXISTS mobile_accounts (
    username      TEXT PRIMARY KEY,
    password      TEXT NOT NULL,
    fakey         TEXT,                 -- base32 TOTP secret
    proxy         TEXT,                 -- host:port:user:pass
    device        JSONB,                -- device_id/machine_id/etc, set on first login
    token         TEXT,
    uid           TEXT,
    token_minted_at TIMESTAMPTZ,
    last_attempt_at TIMESTAMPTZ,
    last_error    TEXT
);

-- what an account is used for: 'likes' (likes_fetcher_mobile.py) or 'comments'
-- (comment_fetcher_ios.py). Existing accounts become 'likes'.
ALTER TABLE mobile_accounts ADD COLUMN IF NOT EXISTS purpose TEXT NOT NULL DEFAULT 'likes';

-- ---- bandwidth per VM (usage.py): bytes our scrapers send/receive, per day ----
CREATE TABLE IF NOT EXISTS vm_usage (
    vm         TEXT NOT NULL,
    day        DATE NOT NULL,
    tool       TEXT NOT NULL,
    bytes_down BIGINT NOT NULL DEFAULT 0,
    bytes_up   BIGINT NOT NULL DEFAULT 0,
    requests   BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (vm, day, tool)
);
