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

CREATE TABLE IF NOT EXISTS cursors (
    source_type TEXT,
    source_id   TEXT,
    cursor      TEXT,
    PRIMARY KEY (source_type, source_id)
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
ALTER TABLE sources ADD COLUMN IF NOT EXISTS brand TEXT;
