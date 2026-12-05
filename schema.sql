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
    post_id    TEXT PRIMARY KEY,
    post_type  TEXT,
    scraped_at TEXT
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

CREATE TABLE IF NOT EXISTS author_sources (
    user_id    TEXT,
    source_id  TEXT,
    first_seen TEXT,
    last_seen  TEXT,
    sightings  INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (user_id, source_id)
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
