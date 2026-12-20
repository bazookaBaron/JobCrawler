-- pgpipe schema — compact, Redis-free job crawler storage.
-- Idempotent: safe to run on every `jobs migrate`. All objects live in a
-- dedicated schema (default "crawler") so they never collide with the
-- webapp tables that share this Supabase database.
--
-- The schema name is injected by src/pgpipe/db.py as {{SCHEMA}} (an
-- asyncpg-safe identifier). Do not hard-code it here.

CREATE SCHEMA IF NOT EXISTS {{SCHEMA}};

-- --- companies (from data/companies.csv) ----------------------------------
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.company (
    slug         text PRIMARY KEY,
    name         text NOT NULL,
    website      text,
    industry     smallint,
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- company_type: hand-curated classification from data/companies.csv (see
-- src/pgpipe/csv_sync.py). 'unknown' is a safe default the downstream
-- (webapp) weighting can treat as low-priority-but-not-excluded.
ALTER TABLE {{SCHEMA}}.company
    ADD COLUMN IF NOT EXISTS company_type text NOT NULL DEFAULT 'unknown'
    CHECK (company_type IN ('product', 'startup', 'service', 'unknown'));

-- Logo / domain for the webapp (company logos). logo_url / icon_url come from
-- data/companies.csv (csv_sync); domain is derived from website (csv_sync) or the
-- board's custom host (board_import). Idempotent ALTERs: `jobs migrate` is the
-- migration mechanism for this schema, so existing databases pick these up.
ALTER TABLE {{SCHEMA}}.company ADD COLUMN IF NOT EXISTS logo_url text;
ALTER TABLE {{SCHEMA}}.company ADD COLUMN IF NOT EXISTS icon_url text;
ALTER TABLE {{SCHEMA}}.company ADD COLUMN IF NOT EXISTS domain   text;
-- Last attempt of `jobs enrich-domains`; failures are retried after 14 days.
ALTER TABLE {{SCHEMA}}.company ADD COLUMN IF NOT EXISTS domain_checked_at timestamptz;

-- --- boards (from data/boards.csv) --------------------------------------
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.job_board (
    board_slug            text PRIMARY KEY,
    company_slug          text NOT NULL REFERENCES {{SCHEMA}}.company(slug) ON DELETE CASCADE,
    board_url             text NOT NULL,
    monitor_type          text NOT NULL,
    monitor_config        jsonb NOT NULL DEFAULT '{}'::jsonb,
    is_enabled            boolean NOT NULL DEFAULT true,
    last_attempt_at       timestamptz,
    last_success_at       timestamptz,
    last_error            text,
    consecutive_failures  int NOT NULL DEFAULT 0,
    last_job_count        int,
    updated_at            timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS job_board_company_idx ON {{SCHEMA}}.job_board(company_slug);

-- where a board row came from: 'csv' (data/boards.csv, owned by `jobs sync`,
-- which disables csv boards that vanish from the file) or e.g. 'autoapply'
-- (`jobs import-boards`; `jobs sync` never touches those).
ALTER TABLE {{SCHEMA}}.job_board
    ADD COLUMN IF NOT EXISTS origin text NOT NULL DEFAULT 'csv';

-- Per-country count of in-window tech postings the board's last successful
-- crawl yielded, e.g. {"US": 12, "EU": 3} (written by ingest.crawl_board).
-- The queue claims boards that yield an under-target country first
-- (queue.boost_order); NULL = never crawled since this column existed.
ALTER TABLE {{SCHEMA}}.job_board
    ADD COLUMN IF NOT EXISTS country_yield jsonb;

-- --- work queue (Postgres replaces Upstash Redis) ----------------------
-- One row per board per crawl cycle. Claimed with
--   SELECT ... FOR UPDATE SKIP LOCKED
-- so multiple workers (even multiple concurrent Actions runs) never double
-- process a board. Stale 'claimed' rows are reset at the start of each run.
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.crawl_queue (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    board_slug    text NOT NULL REFERENCES {{SCHEMA}}.job_board(board_slug) ON DELETE CASCADE,
    company_slug  text NOT NULL,
    status        text NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'claimed', 'done', 'error')),
    attempts      int NOT NULL DEFAULT 0,
    enqueued_at   timestamptz NOT NULL DEFAULT now(),
    claimed_at    timestamptz,
    claimed_by    text,
    finished_at   timestamptz,
    last_error    text
);
-- at most one live (pending/claimed) task per board
CREATE UNIQUE INDEX IF NOT EXISTS crawl_queue_live_board_uniq
    ON {{SCHEMA}}.crawl_queue(board_slug)
    WHERE status IN ('pending', 'claimed');
CREATE INDEX IF NOT EXISTS crawl_queue_pending_idx
    ON {{SCHEMA}}.crawl_queue(id) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS crawl_queue_claimed_idx
    ON {{SCHEMA}}.crawl_queue(claimed_at) WHERE status = 'claimed';

-- --- job postings (compact — NO description body) ---------------------
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.job_posting (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    company_slug    text NOT NULL REFERENCES {{SCHEMA}}.company(slug) ON DELETE CASCADE,
    board_slug      text REFERENCES {{SCHEMA}}.job_board(board_slug) ON DELETE SET NULL,
    source          text NOT NULL,               -- monitor type, e.g. 'greenhouse'
    external_id     text,                        -- provider-stable id / source_identity
    url             text NOT NULL,               -- apply / canonical posting URL
    title           text,                        -- primary (first) title
    titles          jsonb NOT NULL DEFAULT '[]'::jsonb,   -- all localized titles
    location        text,                        -- primary location string
    locations       jsonb NOT NULL DEFAULT '[]'::jsonb,   -- all location strings
    location_type   text,                        -- remote | hybrid | onsite | null
    employment_type text,                        -- full_time | part_time | contract | intern | ...
    department      text,
    date_posted     text,                        -- provider-reported, as given (may be null)
    first_seen_at   timestamptz NOT NULL DEFAULT now(),
    last_seen_at    timestamptz NOT NULL DEFAULT now(),
    status          text NOT NULL DEFAULT 'open' -- open | closed
                    CHECK (status IN ('open', 'closed')),
    UNIQUE (company_slug, url)
);
CREATE INDEX IF NOT EXISTS job_posting_company_idx   ON {{SCHEMA}}.job_posting(company_slug);
CREATE INDEX IF NOT EXISTS job_posting_board_idx     ON {{SCHEMA}}.job_posting(board_slug);
CREATE INDEX IF NOT EXISTS job_posting_status_idx    ON {{SCHEMA}}.job_posting(status);
-- No index on last_seen_at: it is bumped on every re-crawl, and an index on it
-- made every such UPDATE a non-HOT update (new index entries in all ~16 indexes,
-- 0.04% HOT, 120 MB table for 7k rows). Its only readers are the daily
-- retention passes, which seq-scan a few thousand rows anyway. fillfactor 80
-- leaves room on each page so those updates stay HOT (same page, no index writes).
DROP INDEX IF EXISTS {{SCHEMA}}.job_posting_last_seen_idx;
ALTER TABLE {{SCHEMA}}.job_posting SET (fillfactor = 80);
-- Composite (company_slug, first_seen_at) index — also serves the webapp's
-- "new postings per subscribed company since watermark" notification query
-- (a simple inequality on first_seen_at uses this fine regardless of the
-- DESC sort direction), so no separate ASC variant is added.
CREATE INDEX IF NOT EXISTS job_posting_first_seen_idx
    ON {{SCHEMA}}.job_posting(company_slug, first_seen_at DESC);
-- job_posting_ext_idx (company_slug, external_id) was never scanned: nothing
-- looks postings up by external_id (the upsert key is (company_slug, url)).
DROP INDEX IF EXISTS {{SCHEMA}}.job_posting_ext_idx;

-- seniority bucket derived from the title at ingest (src/pgpipe/seniority.py):
-- intern | junior | mid | senior | staff | principal | unknown
ALTER TABLE {{SCHEMA}}.job_posting
    ADD COLUMN IF NOT EXISTS seniority text NOT NULL DEFAULT 'unknown';
CREATE INDEX IF NOT EXISTS job_posting_seniority_idx ON {{SCHEMA}}.job_posting(seniority);

-- country bucket derived offline (no geocoding API) from location/locations
-- at ingest (src/pgpipe/country.py): 'US' | 'IN' | 'EU' (Europe: EU-27 + UK,
-- CH, NO, IS). Anything else ('other') is dropped at ingest and never stored.
ALTER TABLE {{SCHEMA}}.job_posting
    ADD COLUMN IF NOT EXISTS country text
    CHECK (country IS NULL OR country IN ('US', 'IN', 'EU'));
-- Migration (2026-12, US/IN/EU pool): older databases carry the inline check
-- ('US','IN','other'). Replace it with a named one allowing 'EU' and no
-- longer 'other'; legacy 'other' rows are deleted first (they were never
-- shown — the webapp filters on country). Runs once: guarded on the new name.
DO $country_chk$
DECLARE r record;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = '{{SCHEMA}}.job_posting'::regclass
          AND conname = 'job_posting_country_chk'
    ) THEN
        DELETE FROM {{SCHEMA}}.job_posting
        WHERE country IS NOT NULL AND country NOT IN ('US', 'IN', 'EU');
        FOR r IN
            SELECT conname FROM pg_constraint
            WHERE conrelid = '{{SCHEMA}}.job_posting'::regclass
              AND contype = 'c'
              AND pg_get_constraintdef(oid) ILIKE '%country%'
        LOOP
            EXECUTE format('ALTER TABLE {{SCHEMA}}.job_posting DROP CONSTRAINT %I', r.conname);
        END LOOP;
        ALTER TABLE {{SCHEMA}}.job_posting ADD CONSTRAINT job_posting_country_chk
            CHECK (country IS NULL OR country IN ('US', 'IN', 'EU'));
    END IF;
END
$country_chk$;
-- The webapp filters `WHERE country IN (...)` on every jobs-board request;
-- partial index on the open set keeps that fast.
CREATE INDEX IF NOT EXISTS job_posting_country_idx
    ON {{SCHEMA}}.job_posting(country) WHERE status = 'open';

-- Real posting timestamp, parsed offline from the raw provider `date_posted`
-- string at ingest (src/pgpipe/posted_at.py; dateutil handles the mixed
-- ISO-8601 / RFC-2822 formats different ATSs return). Deliberately distinct
-- from first_seen_at: first_seen_at is "when WE discovered this row" (used
-- for storage retention/cleanup), posted_at is "when the job was actually
-- posted" (used by the webapp's 24h freshness gate) — a listing we only just
-- crawled for the first time can still be weeks old. Falls back to now() at
-- insert time (COALESCE in the upsert) when the source gives no date at all,
-- and never regresses to null on a later crawl pass that omits it. UNLIKE
-- country, this DOES need a backfill for pre-existing rows: date_posted text
-- for currently-open postings goes back to 2019, so 1-day churn alone won't
-- correct it — run `jobs backfill-posted-at` once after this migration.
ALTER TABLE {{SCHEMA}}.job_posting
    ADD COLUMN IF NOT EXISTS posted_at timestamptz;
CREATE INDEX IF NOT EXISTS job_posting_posted_at_idx
    ON {{SCHEMA}}.job_posting(posted_at DESC, id DESC) WHERE status = 'open';

-- Role mix classifier output (src/pgpipe/role_classify.py), set at ingest:
-- role_family 'tech' (tech-only pool; 'product' only when PRODUCT_SHARE > 0,
-- 'other' rows are dropped); role_category is
-- the finer chart label (Software engineering, Data / ML / AI, ...).
ALTER TABLE {{SCHEMA}}.job_posting ADD COLUMN IF NOT EXISTS role_family text;
ALTER TABLE {{SCHEMA}}.job_posting ADD COLUMN IF NOT EXISTS role_category text;
CREATE INDEX IF NOT EXISTS job_posting_role_family_idx
    ON {{SCHEMA}}.job_posting(role_family, country);

-- --- simple full-text search over title + company (no description) ----
ALTER TABLE {{SCHEMA}}.job_posting
    ADD COLUMN IF NOT EXISTS search_tsv tsvector
    GENERATED ALWAYS AS (
        to_tsvector('english',
            coalesce(title, '') || ' ' || coalesce(company_slug, '') || ' ' ||
            coalesce(department, '') || ' ' || coalesce(location, ''))
    ) STORED;
CREATE INDEX IF NOT EXISTS job_posting_search_idx
    ON {{SCHEMA}}.job_posting USING gin (search_tsv);

-- --- webapp read-path indexes --------------------------------------
-- The Vloombox app (frontend/server.js, /api/jobs*) reads this table with:
--   WHERE status='open' AND posted_at >= <cutoff> ORDER BY posted_at DESC, id DESC
--   (first_seen_at is still used for the SEO "content freshness" signal on
--   /jobs/company/:slug — that's crawl activity, not posting age, so it kept
--   its own index below rather than switching to posted_at)
--   distinct `source` over the open set                (source facet)
--   company_slug / location / title  ILIKE '%...%'      (filters + /api/jobs/facets)
-- The crawler's own writes don't need these; they're purely for the reader.
-- Wrapped in a DO block so `jobs migrate` can't abort if pg_trgm's opclass
-- isn't on this connection's search_path (Supabase installs it in `extensions`).
-- The always-safe partial btree indexes still get created in that case; run the
-- *_trgm_idx statements once from the Supabase SQL editor if the NOTICE fires.
DO $webapp_idx$
BEGIN
    CREATE EXTENSION IF NOT EXISTS pg_trgm;

    EXECUTE $q$
        CREATE INDEX IF NOT EXISTS job_posting_open_recent_idx
            ON {{SCHEMA}}.job_posting (first_seen_at DESC, id DESC)
            WHERE status = 'open'
    $q$;
    EXECUTE $q$
        CREATE INDEX IF NOT EXISTS job_posting_open_source_idx
            ON {{SCHEMA}}.job_posting (source)
            WHERE status = 'open' AND source IS NOT NULL
    $q$;

    BEGIN
        EXECUTE $q$ CREATE INDEX IF NOT EXISTS job_posting_company_trgm_idx
            ON {{SCHEMA}}.job_posting USING gin (company_slug gin_trgm_ops) $q$;
        EXECUTE $q$ CREATE INDEX IF NOT EXISTS job_posting_location_trgm_idx
            ON {{SCHEMA}}.job_posting USING gin (location gin_trgm_ops) $q$;
        EXECUTE $q$ CREATE INDEX IF NOT EXISTS job_posting_title_trgm_idx
            ON {{SCHEMA}}.job_posting USING gin (title gin_trgm_ops) $q$;
    EXCEPTION WHEN undefined_object OR undefined_function THEN
        RAISE NOTICE 'pg_trgm opclass not on search_path — create job_posting_*_trgm_idx manually in the Supabase SQL editor';
    END;
END
$webapp_idx$;

-- --- run log (one row per `jobs run`) --------------------------------
CREATE TABLE IF NOT EXISTS {{SCHEMA}}.crawl_run (
    id             bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    started_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    boards_total   int,
    boards_ok      int,
    boards_failed  int,
    postings_upserted int,
    postings_closed   int,
    postings_pruned   int,
    notes          text
);

-- --- analytics RPC (webapp analytics tab) --------------------------------
-- One JSON object, all counts over status='open'. Called by the webapp as
--   supabaseAdmin.schema('crawler').rpc('jobs_analytics')
-- (the 'crawler' schema must be in Supabase -> Settings -> API -> Exposed schemas).
CREATE OR REPLACE FUNCTION {{SCHEMA}}.jobs_analytics()
RETURNS json
LANGUAGE sql
STABLE
AS $fn$
WITH j AS (
    SELECT company_slug, source, seniority, location_type, first_seen_at
    FROM {{SCHEMA}}.job_posting
    WHERE status = 'open'
),
tot AS (
    SELECT count(*)::int AS total,
           count(DISTINCT company_slug)::int AS companies_with_jobs
    FROM j
),
sen AS (
    SELECT b.bucket, b.ord, coalesce(c.n, 0)::int AS count
    FROM (VALUES ('intern',1),('junior',2),('mid',3),('senior',4),
                 ('staff',5),('principal',6),('unknown',7)) AS b(bucket, ord)
    LEFT JOIN (
        SELECT coalesce(seniority, 'unknown') AS bucket, count(*) AS n
        FROM j GROUP BY 1
    ) c ON c.bucket = b.bucket
),
wt AS (
    SELECT b.type, b.ord, coalesce(c.n, 0)::int AS count
    FROM (VALUES ('remote',1),('hybrid',2),('onsite',3),('unspecified',4)) AS b(type, ord)
    LEFT JOIN (
        SELECT coalesce(location_type, 'unspecified') AS type, count(*) AS n
        FROM j GROUP BY 1
    ) c ON c.type = b.type
),
src AS (
    SELECT source, count(*)::int AS count
    FROM j GROUP BY source
),
tc AS (
    SELECT j.company_slug AS slug, co.name, count(*)::int AS count
    FROM j
    LEFT JOIN {{SCHEMA}}.company co ON co.slug = j.company_slug
    GROUP BY j.company_slug, co.name
    ORDER BY count(*) DESC, j.company_slug
    LIMIT 12
),
pbd AS (
    SELECT g.d::date AS day, coalesce(c.n, 0)::int AS count
    FROM generate_series(current_date - 20, current_date, interval '1 day') AS g(d)
    LEFT JOIN (
        SELECT first_seen_at::date AS day, count(*) AS n FROM j GROUP BY 1
    ) c ON c.day = g.d::date
)
SELECT json_build_object(
    'total', (SELECT total FROM tot),
    'companies_with_jobs', (SELECT companies_with_jobs FROM tot),
    'by_seniority', (
        SELECT coalesce(json_agg(
            json_build_object('bucket', bucket, 'count', count) ORDER BY ord
        ), '[]'::json) FROM sen
    ),
    'by_work_type', (
        SELECT coalesce(json_agg(
            json_build_object('type', type, 'count', count) ORDER BY ord
        ), '[]'::json) FROM wt
    ),
    'by_source', (
        SELECT coalesce(json_agg(
            json_build_object('source', source, 'count', count)
            ORDER BY count DESC, source
        ), '[]'::json) FROM src
    ),
    'top_companies', (
        SELECT coalesce(json_agg(
            json_build_object('slug', slug, 'name', name, 'count', count)
            ORDER BY count DESC, slug
        ), '[]'::json) FROM tc
    ),
    'posted_by_day', (
        SELECT coalesce(json_agg(
            json_build_object('day', to_char(day, 'YYYY-MM-DD'), 'count', count)
            ORDER BY day
        ), '[]'::json) FROM pbd
    ),
    'mid_share_pct', (
        SELECT coalesce(
            round(100.0 * (SELECT count FROM sen WHERE bucket = 'mid')
                  / nullif((SELECT total FROM tot), 0), 1),
            0
        )
    )
);
$fn$;

-- --- market snapshot RPC (daily analytics capture) -----------------------
-- One JSON object, single pass over job_posting (+ a join to company for
-- by_company_type / top_companies). Called by `jobs snapshot-market`
-- (src/pgpipe/cli.py) from the cleanup-stale-jobs workflow, BEFORE the
-- hard-delete step — at 1-day retention this table is the only surviving
-- record of a day's activity once the source rows churn out.
CREATE OR REPLACE FUNCTION {{SCHEMA}}.compute_market_snapshot()
RETURNS json
LANGUAGE sql
STABLE
AS $fn$
WITH open_jobs AS (
    SELECT id, seniority, location_type, country, company_slug
    FROM {{SCHEMA}}.job_posting
    WHERE status = 'open'
),
totals AS (
    SELECT
        (SELECT count(*) FROM {{SCHEMA}}.job_posting WHERE status = 'open') AS total_open,
        -- posted_at (real posting date), NOT first_seen_at (our discovery
        -- time) — at 1-day retention, first_seen_at is within 24h for
        -- virtually every row in the table by construction, which would make
        -- this metric almost always equal total_open and useless as a
        -- distinct "hiring velocity" signal.
        (SELECT count(*) FROM {{SCHEMA}}.job_posting
            WHERE posted_at > now() - interval '24 hours') AS new_postings,
        (SELECT count(*) FROM {{SCHEMA}}.job_posting
            WHERE status = 'closed' AND last_seen_at > now() - interval '24 hours'
        ) AS closed_postings
),
sen AS (
    SELECT coalesce(seniority, 'unknown') AS bucket, count(*) AS n
    FROM open_jobs GROUP BY 1
),
wt AS (
    SELECT coalesce(location_type, 'unspecified') AS type, count(*) AS n
    FROM open_jobs GROUP BY 1
),
ctry AS (
    SELECT coalesce(country, 'other') AS country, count(*) AS n
    FROM open_jobs GROUP BY 1
),
ctype AS (
    SELECT coalesce(co.company_type, 'unknown') AS company_type, count(*) AS n
    FROM open_jobs oj
    LEFT JOIN {{SCHEMA}}.company co ON co.slug = oj.company_slug
    GROUP BY 1
),
top_co AS (
    SELECT coalesce(co.name, jp.company_slug) AS company, count(*) AS new_postings
    FROM {{SCHEMA}}.job_posting jp
    LEFT JOIN {{SCHEMA}}.company co ON co.slug = jp.company_slug
    WHERE jp.posted_at > now() - interval '24 hours'
    GROUP BY coalesce(co.name, jp.company_slug)
    ORDER BY count(*) DESC, company
    LIMIT 10
)
SELECT json_build_object(
    'total_open', (SELECT total_open FROM totals),
    'new_postings', (SELECT new_postings FROM totals),
    'closed_postings', (SELECT closed_postings FROM totals),
    'by_seniority', (SELECT coalesce(json_object_agg(bucket, n), '{}'::json) FROM sen),
    'by_work_type', (SELECT coalesce(json_object_agg(type, n), '{}'::json) FROM wt),
    'by_country', (SELECT coalesce(json_object_agg(country, n), '{}'::json) FROM ctry),
    'by_company_type', (SELECT coalesce(json_object_agg(company_type, n), '{}'::json) FROM ctype),
    'top_companies', (
        SELECT coalesce(json_agg(
            json_build_object('company', company, 'new_postings', new_postings)
        ), '[]'::json) FROM top_co
    )
);
$fn$;

-- --- market snapshot table (public schema — separate webapp workstream
-- reads this; the crawler owns creating + writing it) ---------------------
CREATE TABLE IF NOT EXISTS public.jobs_market_snapshot_daily (
    snapshot_date     date PRIMARY KEY,
    total_open        bigint NOT NULL,
    new_postings      bigint NOT NULL,
    closed_postings   bigint NOT NULL,
    by_seniority      jsonb NOT NULL DEFAULT '{}',
    by_work_type      jsonb NOT NULL DEFAULT '{}',
    by_country        jsonb NOT NULL DEFAULT '{}',
    by_company_type   jsonb NOT NULL DEFAULT '{}',
    top_companies     jsonb NOT NULL DEFAULT '[]',
    created_at        timestamptz NOT NULL DEFAULT now()
);
-- Read-only for the webapp. RLS is enabled (every other public.* table in
-- this project has it on) with a public SELECT policy since snapshot
-- aggregates carry no sensitive/per-user data; writes only ever happen from
-- `jobs snapshot-market` using the service_role connection, which bypasses RLS.
ALTER TABLE public.jobs_market_snapshot_daily ENABLE ROW LEVEL SECURITY;
DO $snapshot_policy$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public' AND tablename = 'jobs_market_snapshot_daily'
          AND policyname = 'jobs_market_snapshot_daily_public_read'
    ) THEN
        CREATE POLICY jobs_market_snapshot_daily_public_read
            ON public.jobs_market_snapshot_daily FOR SELECT
            USING (true);
    END IF;
END
$snapshot_policy$;
GRANT SELECT ON public.jobs_market_snapshot_daily TO anon, authenticated, service_role;

-- --- API access -----------------------------------------------------
-- The webapp reads this schema ONLY through its Express server, which uses
-- the Supabase service_role key. Grant that role read-only access. (The
-- browser never queries these tables directly, so anon/authenticated get
-- nothing and no RLS is needed here.)
GRANT USAGE ON SCHEMA {{SCHEMA}} TO service_role;
GRANT SELECT ON ALL TABLES IN SCHEMA {{SCHEMA}} TO service_role;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA {{SCHEMA}} TO service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA {{SCHEMA}} GRANT SELECT ON TABLES TO service_role;
ALTER DEFAULT PRIVILEGES IN SCHEMA {{SCHEMA}} GRANT EXECUTE ON FUNCTIONS TO service_role;

-- --- daily breakdown (additive): one row set per snapshot_date at grain
-- (country x role_bucket x seniority x company_type) with open + new-today
-- counts. Idempotent per date: `jobs snapshot-market` deletes the date's rows
-- and re-inserts them in one transaction. role_bucket is a title-keyword
-- bucket (the crawler has no other role-family classifier).
CREATE TABLE IF NOT EXISTS public.jobs_market_snapshot_breakdown_daily (
    snapshot_date  date   NOT NULL,
    country        text   NOT NULL,
    role_bucket    text   NOT NULL,
    seniority      text   NOT NULL,
    company_type   text   NOT NULL,
    open_count     bigint NOT NULL,
    new_today      bigint NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (snapshot_date, country, role_bucket, seniority, company_type)
);
ALTER TABLE public.jobs_market_snapshot_breakdown_daily ENABLE ROW LEVEL SECURITY;
DO $bd_policy$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_policies
        WHERE schemaname = 'public' AND tablename = 'jobs_market_snapshot_breakdown_daily'
          AND policyname = 'jobs_market_snapshot_breakdown_daily_public_read'
    ) THEN
        CREATE POLICY jobs_market_snapshot_breakdown_daily_public_read
            ON public.jobs_market_snapshot_breakdown_daily FOR SELECT
            USING (true);
    END IF;
END
$bd_policy$;
GRANT SELECT ON public.jobs_market_snapshot_breakdown_daily TO anon, authenticated, service_role;
