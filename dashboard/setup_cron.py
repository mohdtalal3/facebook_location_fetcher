"""One-time setup: schedule the brand/source summary refresh with pg_cron.

Creates refresh_brand_summary() in the database and schedules it every
15 minutes. Safe to re-run (idempotent). The dashboard keeps its own
Python refresh as a fallback if the cron job stops running.

Run:  python3 setup_cron.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import db  # noqa: E402  (loads .env, patches author_db for this process)
import author_db  # noqa: E402

FUNCTION_SQL = """
CREATE TABLE IF NOT EXISTS brand_summary (
    brand        TEXT PRIMARY KEY,
    authors      INTEGER NOT NULL DEFAULT 0,
    done         INTEGER NOT NULL DEFAULT 0,
    pending      INTEGER NOT NULL DEFAULT 0,
    no_location  INTEGER NOT NULL DEFAULT 0,
    pfbid_failed INTEGER NOT NULL DEFAULT 0,
    numeric_ids  INTEGER NOT NULL DEFAULT 0,
    sources      INTEGER NOT NULL DEFAULT 0,
    comments     BIGINT  NOT NULL DEFAULT 0,
    refreshed_at TEXT
);

-- migrate older brand_summary (located -> status-based columns)
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS done INTEGER NOT NULL DEFAULT 0;
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS no_location INTEGER NOT NULL DEFAULT 0;
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS pfbid_failed INTEGER NOT NULL DEFAULT 0;
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS numeric_ids INTEGER NOT NULL DEFAULT 0;
ALTER TABLE brand_summary DROP COLUMN IF EXISTS exportable;
ALTER TABLE brand_summary DROP COLUMN IF EXISTS located;
CREATE TABLE IF NOT EXISTS source_summary (
    source_id    TEXT PRIMARY KEY,
    name         TEXT,
    url          TEXT,
    type         TEXT,
    brand        TEXT,
    authors      INTEGER NOT NULL DEFAULT 0,
    refreshed_at TEXT
);
ALTER TABLE source_summary ADD COLUMN IF NOT EXISTS url TEXT;

-- client UID list matching (matcher.py): NULL = not checked yet
ALTER TABLE authors ADD COLUMN IF NOT EXISTS matched BOOLEAN;
ALTER TABLE authors ADD COLUMN IF NOT EXISTS matched2 BOOLEAN;
DROP INDEX IF EXISTS idx_authors_unchecked;
CREATE INDEX IF NOT EXISTS idx_authors_unchecked2 ON authors (user_id)
    WHERE (matched IS NULL OR matched2 IS NULL) AND LEFT(user_id, 5) <> 'pfbid';
CREATE TABLE IF NOT EXISTS match_log (
    run_at  TEXT NOT NULL,
    checked INTEGER NOT NULL,
    matched INTEGER NOT NULL
);
ALTER TABLE match_log ADD COLUMN IF NOT EXISTS matched2 INTEGER NOT NULL DEFAULT 0;
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS likes BIGINT NOT NULL DEFAULT 0;
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS checked INTEGER NOT NULL DEFAULT 0;
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS matched INTEGER NOT NULL DEFAULT 0;
ALTER TABLE brand_summary ADD COLUMN IF NOT EXISTS matched2 INTEGER NOT NULL DEFAULT 0;
ALTER TABLE source_summary ADD COLUMN IF NOT EXISTS checked INTEGER NOT NULL DEFAULT 0;
ALTER TABLE source_summary ADD COLUMN IF NOT EXISTS matched INTEGER NOT NULL DEFAULT 0;
ALTER TABLE source_summary ADD COLUMN IF NOT EXISTS matched2 INTEGER NOT NULL DEFAULT 0;

CREATE OR REPLACE FUNCTION refresh_brand_summary()
RETURNS void LANGUAGE plpgsql
SECURITY DEFINER SET search_path = public
AS $fn$
BEGIN
    -- the 2-min default statement timeout is too tight for this job at
    -- 1M+ rows; only this function gets the raised limit
    SET LOCAL statement_timeout = '10min';

    DELETE FROM source_summary;
    INSERT INTO source_summary (source_id, name, url, type, brand, authors, refreshed_at,
                                checked, matched, matched2)
    SELECT s.source_id, s.name,
           COALESCE(NULLIF(s.url, ''), CASE WHEN s.type = 'group'
               THEN 'https://www.facebook.com/groups/' || s.source_id
               ELSE 'https://www.facebook.com/' || s.source_id END),
           s.type, s.brand, COUNT(a.user_id),
           to_char(now(), 'YYYY-MM-DD"T"HH24:MI:SS'),
           COUNT(au.matched), COUNT(*) FILTER (WHERE au.matched),
           COUNT(*) FILTER (WHERE au.matched2)
    FROM sources s
    LEFT JOIN author_sources a ON a.source_id = s.source_id
    LEFT JOIN authors au ON au.user_id = a.user_id
    GROUP BY s.source_id, s.name, s.type, s.brand;

    DELETE FROM brand_summary;
    INSERT INTO brand_summary
        (brand, authors, done, pending, no_location, pfbid_failed, numeric_ids, sources, comments, likes, refreshed_at,
         checked, matched, matched2)
    SELECT b.brand, COUNT(*),
           COUNT(*) FILTER (WHERE au.status = 'done'),
           COUNT(*) FILTER (WHERE au.user_id LIKE 'pfbid%'
                              AND au.status NOT IN ('pfbid_failed', 'login_wall')),
           COUNT(*) FILTER (WHERE au.status = 'no_location'),
           COUNT(*) FILTER (WHERE au.user_id LIKE 'pfbid%'
                              AND au.status IN ('pfbid_failed', 'login_wall')),
           COUNT(*) FILTER (WHERE au.user_id NOT LIKE 'pfbid%'),
           (SELECT COUNT(*) FROM sources s2 WHERE LOWER(s2.brand) = b.brand),
           COALESCE(SUM(au.comment_count), 0),
           COALESCE(SUM(au.like_count), 0),
           to_char(now(), 'YYYY-MM-DD"T"HH24:MI:SS'),
           COUNT(au.matched), COUNT(*) FILTER (WHERE au.matched),
           COUNT(*) FILTER (WHERE au.matched2)
    FROM authors au
    JOIN (
        SELECT DISTINCT x.user_id, LOWER(s.brand) AS brand
        FROM author_sources x
        JOIN sources s ON s.source_id = x.source_id
        WHERE s.brand IS NOT NULL AND s.brand <> ''
    ) b ON b.user_id = au.user_id
    GROUP BY b.brand;
END $fn$;
"""

JOB_NAME = "refresh-brand-summary"
SCHEDULE = "*/30 * * * *"  # every 30 minutes


def main():
    author_db.execute(FUNCTION_SQL)
    print("function refresh_brand_summary() created")

    # pg_cron must be enabled on the project (Database > Extensions).
    try:
        author_db.execute("CREATE EXTENSION IF NOT EXISTS pg_cron")
        print("pg_cron extension: enabled")
    except Exception as e:
        print("pg_cron extension: NOT enabled - enable it in the Supabase "
              "dashboard (Database > Extensions) and re-run this script")
        print(f"  ({str(e)[:120]})")
        return

    # idempotent schedule: replace any existing job with the same name
    author_db.execute(
        "SELECT cron.unschedule(%s) WHERE EXISTS "
        "(SELECT 1 FROM cron.job WHERE jobname = %s)", (JOB_NAME, JOB_NAME))
    author_db.execute("SELECT cron.schedule(%s, %s, %s)",
                      (JOB_NAME, SCHEDULE, "SELECT refresh_brand_summary()"))
    jobs = author_db.fetch_all("SELECT jobid, schedule, command FROM cron.job")
    print(f"scheduled: {JOB_NAME} @ {SCHEDULE}")
    for j in jobs:
        print(f"  cron.job #{j[0]} {j[1]} -> {j[2]}")

    # backfill once so the tables are populated immediately
    author_db.execute("SELECT refresh_brand_summary()")
    print("backfill run complete")


if __name__ == "__main__":
    main()
