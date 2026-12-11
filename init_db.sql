-- ==========================================================
-- Data Portal - TimescaleDB
-- ==========================================================

-- === Extensions ===
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
CREATE EXTENSION IF NOT EXISTS btree_gin;
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS btree_gist;

-- ==========================================================
-- 0) Schema Definition
-- ==========================================================
CREATE SCHEMA IF NOT EXISTS data_portal;
SET search_path TO data_portal, public;

-- ==========================================================
-- 1) Utility Function: updated_at Trigger
-- ==========================================================
CREATE OR REPLACE FUNCTION data_portal.update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = NOW();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- ==========================================================
-- 2) Domain / Category Hierarchy
-- ==========================================================
CREATE TABLE data_portal.domain_category (
  id SERIAL PRIMARY KEY,
  domain TEXT NOT NULL,
  subdomain TEXT,
  category TEXT,
  subcategory TEXT,
  aggregation_level TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE(domain, subdomain, category, subcategory, aggregation_level)
);

CREATE TRIGGER trg_domain_category_updated_at
BEFORE UPDATE ON data_portal.domain_category
FOR EACH ROW
EXECUTE FUNCTION data_portal.update_updated_at_column();

-- ==========================================================
-- 3) Time Series Metadata
-- ==========================================================
CREATE TABLE data_portal.time_series (
  series_id SERIAL PRIMARY KEY,
  name TEXT UNIQUE NOT NULL,
  description TEXT,
  display_text TEXT,                     -- Friendly per-series description (additive; populated by series_display_text.sql)
  api_endpoint TEXT,
  frequency INTERVAL,
  aggregation_level_name TEXT,
  unit TEXT,
  update_frequency TEXT,
  ts_timezone TEXT,
  imputation_policy TEXT,
  domain_category_id INTEGER REFERENCES data_portal.domain_category(id),
  unique_id TEXT UNIQUE NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TRIGGER trg_time_series_updated_at
BEFORE UPDATE ON data_portal.time_series
FOR EACH ROW
EXECUTE FUNCTION data_portal.update_updated_at_column();

-- ==========================================================
-- 4) Operational Time Series Data
-- ==========================================================
CREATE TABLE data_portal.time_series_data (
  series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
  ts TIMESTAMPTZ NOT NULL,
  value DOUBLE PRECISION NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ,
  PRIMARY KEY(series_id, ts)
);

SELECT create_hypertable('data_portal.time_series_data', 'ts', 'series_id', 4, 
                         chunk_time_interval => INTERVAL '1 day', if_not_exists => TRUE);

SELECT add_retention_policy('data_portal.time_series_data', INTERVAL '5 years', if_not_exists => TRUE);

CREATE TRIGGER trg_time_series_data_updated_at
BEFORE UPDATE ON data_portal.time_series_data
FOR EACH ROW
EXECUTE FUNCTION data_portal.update_updated_at_column();

-- ==========================================================
-- 5) Historical Time Series Data (SCD Type 2)
-- ==========================================================
CREATE TABLE data_portal.time_series_data_scd2 (
  sk BIGSERIAL,
  series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
  ts TIMESTAMPTZ NOT NULL,
  value DOUBLE PRECISION,  -- NULL allowed for gap markers
  quality_code SMALLINT NOT NULL DEFAULT 0,  -- 0 = Original, 1 = Imputed
  valid_from TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  valid_to TIMESTAMPTZ,
  valid_during TSTZRANGE NOT NULL GENERATED ALWAYS AS (tstzrange(valid_from, valid_to, '[)')) STORED,
  is_current BOOLEAN NOT NULL DEFAULT TRUE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ,
  PRIMARY KEY (sk, valid_from)
);

COMMENT ON COLUMN data_portal.time_series_data_scd2.quality_code IS 
'Data quality flag: 0 = Original (raw data), 1 = Imputed (interpolated/filled). NULL values with quality_code=1 indicate gaps too large for interpolation.';

CREATE UNIQUE INDEX uq_tsd2_current ON data_portal.time_series_data_scd2(series_id, ts, valid_from) WHERE is_current = TRUE;

-- idx for PIT-Queries (GiST Range)
CREATE INDEX idx_tsd2_valid_during
  ON data_portal.time_series_data_scd2 USING GIST(series_id, ts, valid_during);

-- Hypertable over valid_from
SELECT create_hypertable(
  'data_portal.time_series_data_scd2',
  'valid_from',
  chunk_time_interval => INTERVAL '1 month',
  if_not_exists => TRUE
);

-- Compression & Policy
ALTER TABLE data_portal.time_series_data_scd2 SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'series_id',
  timescaledb.compress_orderby = 'valid_from DESC'
);
SELECT add_compression_policy('data_portal.time_series_data_scd2', INTERVAL '120 days', if_not_exists => TRUE);

CREATE TRIGGER trg_tsd2_updated_at
BEFORE UPDATE ON data_portal.time_series_data_scd2
FOR EACH ROW
EXECUTE FUNCTION data_portal.update_updated_at_column();

-- ==========================================================
-- 6) Function: Point-in-time Query
-- ==========================================================
CREATE OR REPLACE FUNCTION data_portal.f_time_series_data_at_time(
  at_time TIMESTAMPTZ,
  p_series_id INTEGER DEFAULT NULL
)
RETURNS TABLE(
  series_id INTEGER,
  ts TIMESTAMPTZ,
  value DOUBLE PRECISION,
  quality_code SMALLINT,
  valid_from TIMESTAMPTZ,
  valid_to TIMESTAMPTZ
) AS $$
BEGIN
  RETURN QUERY
  SELECT
      scd.series_id,
      scd.ts,
      scd.value,
      scd.quality_code,
      scd.valid_from,
      scd.valid_to
  FROM data_portal.time_series_data_scd2 scd
  WHERE scd.valid_during @> at_time
    AND (p_series_id IS NULL OR scd.series_id = p_series_id);
END;
$$ LANGUAGE plpgsql STABLE;

-- ==========================================================
-- API Portal - Schemas
-- ==========================================================

-- === Schema: auth ===
CREATE SCHEMA IF NOT EXISTS auth;

CREATE TABLE auth.organizations (
    id SERIAL PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE auth.users (
    id SERIAL PRIMARY KEY,
    username TEXT UNIQUE NOT NULL,
    email TEXT UNIQUE,
    organization_id INTEGER REFERENCES auth.organizations(id),
    user_type TEXT DEFAULT 'external', -- 'external' or 'internal'
    created_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX idx_users_organization ON auth.users(organization_id);

CREATE TABLE auth.api_keys (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES auth.users(id) ON DELETE CASCADE,
    key_hash TEXT NOT NULL UNIQUE,
    description TEXT,
    is_active BOOLEAN DEFAULT true,
    created_at TIMESTAMPTZ DEFAULT now(),
    last_used TIMESTAMPTZ
);
CREATE INDEX idx_api_keys_user_id ON auth.api_keys(user_id);

-- === Schema: models ===
CREATE SCHEMA IF NOT EXISTS models;

CREATE TABLE models.model_info (
    id SERIAL PRIMARY KEY,
    user_id INTEGER REFERENCES auth.users(id) ON DELETE CASCADE,
    organization_id INTEGER REFERENCES auth.organizations(id),
    name TEXT NOT NULL,
    readable_id TEXT UNIQUE,
    model_type TEXT,
    model_family TEXT,
    model_size INTEGER, -- in millions
    hosting TEXT,
    architecture TEXT,
    pretraining_data TEXT,
    publishing_date DATE,
    -- Optional discovery / provenance metadata.
    -- All nullable; api-portal applies an idempotent ALTER TABLE patch on
    -- startup so existing dev DBs pick these up without an init rerun.
    paper_url TEXT,
    repo_url TEXT,
    website_url TEXT,
    description TEXT,
    arxiv_id TEXT,
    parameters JSONB,
    created_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (user_id, name)
);
CREATE INDEX idx_model_info_organization ON models.model_info(organization_id);

-- === Schema: challenges ===
CREATE SCHEMA IF NOT EXISTS challenges;

-- ==========================================================
-- Challenge Definitions (from YAML configuration)
-- ==========================================================
CREATE TABLE challenges.definitions (
    id SERIAL PRIMARY KEY,
    schedule_id TEXT UNIQUE NOT NULL,     -- YAML id: "smard_dam_challenge_24h_15min"
    name TEXT NOT NULL,                    -- Human readable name
    description TEXT,
    display_text TEXT,                     -- Long-form challenge description (additive; populated by challenge_display_text.sql)
    domains TEXT[],                        -- Domain filters for time series selection
    subdomains TEXT[],                     -- Subdomain filters
    categories TEXT[],                     -- Categories filters
    subcategories TEXT[],                  -- Subcategories filters
    context_length INTEGER NOT NULL,
    horizon INTERVAL NOT NULL,
    frequency INTERVAL NOT NULL,
    cron_schedule TEXT,                    -- Cron expression: "0 14 * * *"
    n_time_series INTEGER NOT NULL,        -- Target number of time series to include
    registration_duration INTERVAL,        -- Duration of registration window
    evaluation_delay INTERVAL DEFAULT '0 hours',
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    run_on_startup BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now()
);

COMMENT ON TABLE challenges.definitions IS 
'Challenge definitions/templates from YAML configuration. Each represents a recurring challenge type.';

COMMENT ON COLUMN challenges.definitions.schedule_id IS 
'Unique identifier matching the YAML schedule id (e.g., smard_dam_challenge_24h_15min)';

COMMENT ON COLUMN challenges.definitions.domains IS 
'List of domains to filter time series by (e.g., ["Smard", "Fingrid"])';

COMMENT ON COLUMN challenges.definitions.subdomains IS 
'List of subdomains to filter time series by';

COMMENT ON COLUMN challenges.definitions.categories IS 
'List of categories to filter time series by';

COMMENT ON COLUMN challenges.definitions.subcategories IS 
'List of subcategories to filter time series by';

COMMENT ON COLUMN challenges.definitions.is_active IS 
'When FALSE, scheduler skips this challenge. Historical rounds remain accessible.';

COMMENT ON COLUMN challenges.definitions.frequency IS 
'Target frequency for this challenge (e.g., 15 minutes, 1 hour). Determines which aggregation view to use.';

-- ==========================================================
-- Challenge Definition Series (SCD Type 2)
-- ==========================================================
CREATE TABLE challenges.definition_series_scd2 (
    sk BIGSERIAL PRIMARY KEY,
    definition_id INTEGER NOT NULL REFERENCES challenges.definitions(id) ON DELETE CASCADE,
    series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
    is_required BOOLEAN NOT NULL DEFAULT TRUE,  -- Required series vs optional pool
    is_excluded BOOLEAN NOT NULL DEFAULT FALSE, -- Exclude from rankings/ELO
    valid_from TIMESTAMPTZ NOT NULL DEFAULT now(),
    valid_to TIMESTAMPTZ,                       -- NULL = currently active
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Ensure only one current assignment per definition + series
CREATE UNIQUE INDEX uq_def_series_current 
ON challenges.definition_series_scd2(definition_id, series_id) 
WHERE is_current = TRUE;

CREATE INDEX idx_def_series_definition ON challenges.definition_series_scd2(definition_id);
CREATE INDEX idx_def_series_series ON challenges.definition_series_scd2(series_id);

-- Partial index for fast NOT EXISTS lookups filtering excluded series
CREATE INDEX IF NOT EXISTS idx_def_series_excluded 
ON challenges.definition_series_scd2(definition_id, series_id) 
WHERE is_excluded = TRUE;

COMMENT ON TABLE challenges.definition_series_scd2 IS 
'SCD Type 2 table tracking which time series are assigned to each challenge definition over time.
When a series is added or removed, the previous record is closed (valid_to set, is_current=FALSE) 
and a new record is created.';

COMMENT ON COLUMN challenges.definition_series_scd2.is_required IS 
'TRUE = required series that must be included. FALSE = part of optional random selection pool.';

COMMENT ON COLUMN challenges.definition_series_scd2.is_excluded IS 
'When TRUE, this series is excluded from all rankings and ELO calculations, 
even for historical rounds. Use this to mark series with unsuitable data.';

-- ==========================================================
-- Challenge Rounds (individual instances of challenge definitions)
-- ==========================================================
CREATE TABLE challenges.rounds (
    id SERIAL PRIMARY KEY,
    definition_id INTEGER REFERENCES challenges.definitions(id) ON DELETE CASCADE,
    name TEXT UNIQUE NOT NULL,             -- Generated: "definition description - timestamp"
    description TEXT,
    context_length INTEGER NOT NULL,
    horizon INTERVAL NOT NULL,
    frequency INTERVAL,
    registration_start TIMESTAMPTZ, -- registration_start is basis for scheduling and basis for registration_end, start_time, end_time. When filtering, grouping, etc., always take registration_start as basis.
    registration_end TIMESTAMPTZ,
    start_time TIMESTAMPTZ,
    end_time TIMESTAMPTZ,
    is_cancelled BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMPTZ DEFAULT now(),
    updated_at TIMESTAMPTZ DEFAULT now()
);

COMMENT ON TABLE challenges.rounds IS 
'Individual challenge round instances. Each row represents one execution of a challenge_definition.';

COMMENT ON COLUMN challenges.rounds.definition_id IS 
'Links to the parent challenge definition.';

COMMENT ON COLUMN challenges.rounds.is_cancelled IS 
'Manual override flag. When TRUE, the round is cancelled regardless of timestamps.';

COMMENT ON COLUMN challenges.rounds.context_length IS 
'Number of historical data points to use as context for forecasting';

CREATE INDEX idx_rounds_definition ON challenges.rounds(definition_id);
CREATE INDEX idx_rounds_cancelled ON challenges.rounds(is_cancelled) WHERE is_cancelled = TRUE;
CREATE INDEX idx_rounds_time_range ON challenges.rounds(registration_start, registration_end, end_time);

-- ==========================================================
-- Challenge Participants
-- ==========================================================
CREATE TABLE challenges.participants (
    id SERIAL PRIMARY KEY,
    round_id INTEGER REFERENCES challenges.rounds(id) ON DELETE CASCADE,
    model_id INTEGER REFERENCES models.model_info(id) ON DELETE CASCADE,
    registered_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (round_id, model_id)
);

CREATE INDEX idx_participants_round ON challenges.participants(round_id);

-- ==========================================================
-- Challenge Context Data
-- ==========================================================
CREATE TABLE challenges.context_data (
    id BIGSERIAL,
    round_id INTEGER REFERENCES challenges.rounds(id) ON DELETE CASCADE,
    series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
    ts TIMESTAMPTZ NOT NULL,
    value DOUBLE PRECISION,
    metadata JSONB,
    PRIMARY KEY (id, ts),
    UNIQUE (round_id, series_id, ts)
);
SELECT create_hypertable('challenges.context_data', 'ts', if_not_exists => TRUE);
CREATE INDEX idx_context_round_series ON challenges.context_data(round_id, series_id);

-- ==========================================================
-- Challenge Series Pseudo (anonymized series names per round)
-- ==========================================================
CREATE TABLE challenges.series_pseudo (
  id SERIAL PRIMARY KEY,
  round_id INTEGER REFERENCES challenges.rounds(id) ON DELETE CASCADE,
  series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
  challenge_series_name TEXT NOT NULL,
  min_ts TIMESTAMPTZ,
  max_ts TIMESTAMPTZ,
  value_avg DOUBLE PRECISION,
  value_std DOUBLE PRECISION,
  created_at TIMESTAMPTZ DEFAULT now(),
  UNIQUE (round_id, series_id)
);

COMMENT ON COLUMN challenges.series_pseudo.min_ts IS 
'First timestamp in the context data for this series';

COMMENT ON COLUMN challenges.series_pseudo.max_ts IS 
'Last timestamp in the context data for this series';

COMMENT ON COLUMN challenges.series_pseudo.value_avg IS 
'Average value of the context data for this series';

COMMENT ON COLUMN challenges.series_pseudo.value_std IS 
'Standard deviation of the context data for this series';

CREATE INDEX idx_series_pseudo_round ON challenges.series_pseudo(round_id);

-- === Schema: forecasts ===
CREATE SCHEMA IF NOT EXISTS forecasts;

CREATE TABLE forecasts.forecasts (
    id BIGSERIAL,
    round_id INTEGER REFERENCES challenges.rounds(id) ON DELETE CASCADE,
    model_id INTEGER REFERENCES models.model_info(id) ON DELETE CASCADE,
    series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
    ts TIMESTAMPTZ NOT NULL,
    predicted_value DOUBLE PRECISION NOT NULL,
    probabilistic_values JSONB,
    created_at TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (id, ts),
    UNIQUE (round_id, model_id, series_id, ts)
);
SELECT create_hypertable('forecasts.forecasts', 'ts', if_not_exists => TRUE);

-- Compression configuration for forecasts.forecasts
-- Segmenting by round_id, model_id, series_id keeps time series queries fast
-- Ordering by ts DESC optimizes for recent data access patterns
ALTER TABLE forecasts.forecasts SET (
  timescaledb.compress,
  timescaledb.compress_segmentby = 'round_id, model_id, series_id',
  timescaledb.compress_orderby = 'ts DESC'
);

-- Compressed by forecasts.compress_scored_forecast_chunks (below), once a chunk's rounds are scored.

CREATE INDEX idx_forecasts_round ON forecasts.forecasts(round_id);

CREATE TABLE forecasts.scores (
    id SERIAL PRIMARY KEY,
    round_id INTEGER REFERENCES challenges.rounds(id) ON DELETE CASCADE,
    model_id INTEGER REFERENCES models.model_info(id) ON DELETE CASCADE,
    series_id INTEGER REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
    mase DOUBLE PRECISION,
    rmse DOUBLE PRECISION,
    -- Probabilistic evaluation (Scaled Quantile Loss). Scaled by the same
    -- flat-naive MAE denominator as MASE, so sql_score and mase are directly comparable.
    sql_score DOUBLE PRECISION,          -- overall SQL (mean over quantile levels); NULL when undefined
    sql_per_quantile JSONB,              -- {"0.1": <scaled loss>, …} per-level breakdown
    has_quantiles BOOLEAN,               -- did the model submit real quantiles (vs point-only degenerate)?
    quantile_levels_count INTEGER,       -- number of distinct quantile levels actually submitted (0 = point-only)
    quantile_crossing_count INTEGER,     -- timestamps whose quantiles were repaired (isotonic sort) at scoring
    forecast_count INTEGER DEFAULT 0,
    actual_count INTEGER DEFAULT 0,
    evaluated_count INTEGER DEFAULT 0,
    data_coverage DOUBLE PRECISION DEFAULT 0,
    final_evaluation BOOLEAN DEFAULT FALSE,
    evaluation_status TEXT DEFAULT 'pending',
    error_message TEXT,
    calculated_at TIMESTAMPTZ DEFAULT now(),
    UNIQUE (round_id, model_id, series_id)
);
CREATE INDEX idx_scores_round ON forecasts.scores(round_id);

-- ==========================================================
-- Forecast scores: MASE scaled on the forecast context.
-- Keep in sync with scripts/migrations/2026_forecast_scores.sql.
-- ==========================================================

CREATE TABLE forecasts.series_scale (
    round_id INTEGER NOT NULL REFERENCES challenges.rounds(id) ON DELETE CASCADE,
    series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
    m SMALLINT NOT NULL,
    scale DOUBLE PRECISION,
    last_value DOUBLE PRECISION,
    n_points INTEGER NOT NULL,
    n_pairs INTEGER NOT NULL,
    context_start TIMESTAMPTZ,
    context_end TIMESTAMPTZ,
    source TEXT NOT NULL CHECK (source IN ('context_data', 'scd2_as_of_round_creation')),
    computed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (round_id, series_id)
);

CREATE TABLE forecasts.forecast_scores (
    round_id INTEGER NOT NULL REFERENCES challenges.rounds(id) ON DELETE CASCADE,
    model_id INTEGER NOT NULL REFERENCES models.model_info(id) ON DELETE CASCADE,
    series_id INTEGER NOT NULL REFERENCES data_portal.time_series(series_id) ON DELETE CASCADE,
    mae DOUBLE PRECISION CHECK (mae IS NULL OR (mae >= 0 AND mae < 'Infinity'::float8)),
    rmse DOUBLE PRECISION CHECK (rmse IS NULL OR (rmse >= 0 AND rmse < 'Infinity'::float8)),
    naive_mae DOUBLE PRECISION CHECK (naive_mae IS NULL OR (naive_mae >= 0 AND naive_mae < 'Infinity'::float8)),
    n_points INTEGER,
    scale DOUBLE PRECISION,
    mase DOUBLE PRECISION CHECK (mase IS NULL OR (mase >= 0 AND mase < 'Infinity'::float8)),
    sql_score DOUBLE PRECISION CHECK (sql_score IS NULL OR (sql_score >= 0 AND sql_score < 'Infinity'::float8)),
    sql_per_quantile JSONB,
    has_quantiles BOOLEAN,
    quantile_levels_count INTEGER,
    quantile_crossing_count INTEGER,
    forecast_count INTEGER,
    data_coverage DOUBLE PRECISION,
    final_evaluation BOOLEAN NOT NULL DEFAULT FALSE,
    evaluation_status TEXT NOT NULL,
    error_message TEXT,
    method TEXT NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (round_id, model_id, series_id)
);

-- ==========================================================
-- Forecast compression: only chunks whose rounds are fully scored.
-- Keep in sync with scripts/migrations/2026_forecast_compression.sql.
-- ==========================================================

CREATE OR REPLACE FUNCTION forecasts.round_scoring_final(p_round_id INTEGER)
RETURNS BOOLEAN
LANGUAGE sql STABLE
AS $$
    SELECT COALESCE((SELECT r.is_cancelled FROM challenges.rounds r WHERE r.id = p_round_id), FALSE)
        OR (
            EXISTS (SELECT 1 FROM forecasts.scores s WHERE s.round_id = p_round_id)
            AND NOT EXISTS (
                SELECT 1 FROM forecasts.scores s
                WHERE s.round_id = p_round_id AND NOT COALESCE(s.final_evaluation, FALSE)
            )
            AND EXISTS (SELECT 1 FROM forecasts.forecast_scores f WHERE f.round_id = p_round_id)
            AND NOT EXISTS (
                SELECT 1 FROM forecasts.forecast_scores f
                WHERE f.round_id = p_round_id AND NOT f.final_evaluation
            )
        );
$$;

-- config: min_age (interval, default 7 days) - only chunks ending at least this long ago;
--         max_chunks (int, default 5) - chunks compressed per run;
--         dry_run (bool, default false) - report only.
CREATE OR REPLACE PROCEDURE forecasts.compress_scored_forecast_chunks(job_id INTEGER, config JSONB)
LANGUAGE plpgsql
AS $$
DECLARE
    v_min_age    INTERVAL := COALESCE((config ->> 'min_age')::INTERVAL, INTERVAL '7 days');
    v_max_chunks INTEGER  := COALESCE((config ->> 'max_chunks')::INTEGER, 5);
    v_dry_run    BOOLEAN  := COALESCE((config ->> 'dry_run')::BOOLEAN, FALSE);
    v_chunk      RECORD;
    v_rounds     INTEGER[];
    v_blocking   INTEGER[];
    v_done       INTEGER := 0;
    v_skipped    INTEGER := 0;
BEGIN
    FOR v_chunk IN
        SELECT format('%I.%I', c.chunk_schema, c.chunk_name)::REGCLASS AS chunk,
               c.range_start, c.range_end
        FROM timescaledb_information.chunks c
        WHERE c.hypertable_schema = 'forecasts'
          AND c.hypertable_name = 'forecasts'
          AND NOT c.is_compressed
          AND c.range_end < now() - v_min_age
        ORDER BY c.range_start
    LOOP
        EXIT WHEN v_done >= v_max_chunks;

        -- Distinct round ids in the chunk, one index probe per round.
        EXECUTE format(
            'WITH RECURSIVE ids AS ('
            '  SELECT min(round_id) AS id FROM %1$s'
            '  UNION ALL'
            '  SELECT (SELECT min(round_id) FROM %1$s WHERE round_id > ids.id) FROM ids WHERE ids.id IS NOT NULL'
            ') SELECT array_agg(id) FROM ids WHERE id IS NOT NULL',
            v_chunk.chunk)
        INTO v_rounds;

        SELECT array_agg(id ORDER BY id) INTO v_blocking
        FROM unnest(COALESCE(v_rounds, '{}')) AS id
        WHERE NOT forecasts.round_scoring_final(id);

        IF v_blocking IS NOT NULL THEN
            v_skipped := v_skipped + 1;
            RAISE NOTICE 'skip % [%, %): % of % rounds not final, first: %',
                v_chunk.chunk, v_chunk.range_start, v_chunk.range_end,
                cardinality(v_blocking), cardinality(v_rounds), v_blocking[1:10];
            CONTINUE;
        END IF;

        IF v_dry_run THEN
            RAISE NOTICE 'would compress % [%, %): % rounds, all final',
                v_chunk.chunk, v_chunk.range_start, v_chunk.range_end, COALESCE(cardinality(v_rounds), 0);
        ELSE
            PERFORM compress_chunk(v_chunk.chunk, if_not_compressed => TRUE);
            RAISE LOG 'compressed % [%, %)', v_chunk.chunk, v_chunk.range_start, v_chunk.range_end;
            COMMIT;
        END IF;
        v_done := v_done + 1;
    END LOOP;

    RAISE NOTICE '% chunk(s) %, % skipped', v_done,
        CASE WHEN v_dry_run THEN 'compressible' ELSE 'compressed' END, v_skipped;
END;
$$;

SELECT add_job('forecasts.compress_scored_forecast_chunks', INTERVAL '1 day',
               config => '{"min_age": "7 days", "max_chunks": 5}');

-- ==========================================================
-- View: Challenge Round Status (computed from timestamps)
-- ==========================================================
CREATE OR REPLACE VIEW challenges.v_rounds_with_status AS
SELECT
    cr.*,
    cd.schedule_id AS definition_schedule_id,
    cd.name AS definition_name,
    cd.domains AS definition_domains,
    cd.subdomains AS definition_subdomains,
    cd.categories AS definition_categories,
    cd.subcategories AS definition_subcategories,
    -- Computed status from timestamps (pure computation, no override)
    CASE
        WHEN NOW() >= cr.registration_start AND NOW() <= cr.registration_end THEN 'registration'
        WHEN NOW() > cr.registration_end AND NOW() <= cr.end_time THEN 'active'
        WHEN NOW() > cr.end_time THEN 'completed'
        ELSE 'undefined'
    END AS computed_status,
    -- Effective status: respects is_cancelled override
    CASE
        WHEN cr.is_cancelled THEN 'cancelled'
        WHEN NOW() >= cr.registration_start AND NOW() <= cr.registration_end THEN 'registration'
        WHEN NOW() > cr.registration_end AND NOW() <= cr.end_time THEN 'active'
        WHEN NOW() > cr.end_time THEN 'completed'
        ELSE 'undefined'
    END AS status
FROM challenges.rounds cr
LEFT JOIN challenges.definitions cd ON cr.definition_id = cd.id;

-- ==========================================================
-- View: Challenge Context Data Range
-- ==========================================================
CREATE OR REPLACE VIEW challenges.v_context_data_range AS 
SELECT DISTINCT
    round_id,
    series_id,
    MIN(ts) OVER (PARTITION BY round_id, series_id) AS min_ts,
    MAX(ts) OVER (PARTITION BY round_id, series_id) AS max_ts,
    FIRST_VALUE(value) OVER (
        PARTITION BY round_id, series_id
        ORDER BY ts DESC
    ) AS latest_value
FROM challenges.context_data;

-- ==========================================================
-- View: Challenge Rounds with Metadata (for participant filtering)
-- ==========================================================
CREATE OR REPLACE VIEW challenges.v_rounds_with_metadata AS
SELECT
    cr.id as round_id,
    cr.name,
    cr.description,
    cr.definition_id,
    cd.schedule_id AS definition_schedule_id,
    cd.name AS definition_name,
    cd.domains,
    cd.subdomains,
    cd.categories as definition_categories,
    cd.subcategories as definition_subcategories,
    cr.registration_start,
    cr.registration_end,
    cr.start_time,
    cr.end_time,
    cr.context_length,
    cr.horizon,
    cr.frequency,
    cr.is_cancelled,
    -- Effective status: computed from timestamps, respecting is_cancelled override
    CASE
        WHEN cr.is_cancelled THEN 'cancelled'
        WHEN NOW() >= cr.registration_start AND NOW() <= cr.registration_end THEN 'registration'
        WHEN NOW() > cr.registration_end AND NOW() <= cr.end_time THEN 'active'
        WHEN NOW() > cr.end_time THEN 'completed'
        ELSE 'undefined'
    END AS status,
    -- Pure computed status (for backwards compatibility)
    CASE
        WHEN NOW() >= cr.registration_start AND NOW() <= cr.registration_end THEN 'registration'
        WHEN NOW() > cr.registration_end AND NOW() <= cr.end_time THEN 'active'
        WHEN NOW() > cr.end_time THEN 'completed'
        ELSE 'undefined'
    END AS computed_status,
    cr.created_at,
    cr.updated_at,
    -- Time series statistics
    COUNT(DISTINCT csp.series_id) as n_time_series,
    -- Aggregated domain information (arrays)
    ARRAY_AGG(DISTINCT dc.category ORDER BY dc.category) 
        FILTER (WHERE dc.category IS NOT NULL) AS categories,
    ARRAY_AGG(DISTINCT dc.subcategory ORDER BY dc.subcategory) 
        FILTER (WHERE dc.subcategory IS NOT NULL) AS subcategories,
    -- Model & Forecast Counts (subqueries for performance)
    (SELECT COUNT(DISTINCT f.model_id) 
     FROM forecasts.forecasts f 
     WHERE f.round_id = cr.id) AS model_count,
    (SELECT COUNT(*) 
     FROM forecasts.forecasts f 
     WHERE f.round_id = cr.id) AS forecast_count
FROM challenges.rounds cr
LEFT JOIN challenges.definitions cd ON cr.definition_id = cd.id
LEFT JOIN challenges.series_pseudo csp ON csp.round_id = cr.id
LEFT JOIN data_portal.time_series ts ON ts.series_id = csp.series_id
LEFT JOIN data_portal.domain_category dc ON ts.domain_category_id = dc.id
GROUP BY 
    cr.id, cr.name, cr.description, cr.definition_id, cd.schedule_id, cd.name, cd.domains, cd.subdomains, cd.categories, cd.subcategories,
    cr.registration_start, cr.registration_end, cr.start_time, cr.end_time, 
    cr.context_length, cr.horizon, cr.frequency, cr.is_cancelled, cr.created_at, cr.updated_at;

COMMENT ON VIEW challenges.v_rounds_with_metadata IS 
'Challenge rounds with aggregated metadata for participant-facing filtering.
The status column is computed dynamically from timestamps, respecting is_cancelled override.
Includes definition info, round timing, and aggregated domain/category data from time series.';

-- ==========================================================
-- View: Active Challenge Definitions
-- ==========================================================
CREATE OR REPLACE VIEW challenges.v_active_definitions AS
SELECT *
FROM challenges.definitions
WHERE is_active = TRUE;

COMMENT ON VIEW challenges.v_active_definitions IS 
'View returning only active challenge definitions, mirroring the table structure 1:1.';

-- ==========================================================
-- 7) View: Data Availability Check
-- ==========================================================
CREATE OR REPLACE VIEW data_portal.v_data_availability AS
SELECT 
    ts.series_id,
    ts.name,
    ts.frequency,
    ts.unique_id,
    dc.domain,
    dc.category,
    dc.subcategory,
    latest.last_data_timestamp,
    NOW() as current_timestamp,
    CASE 
        WHEN ts.frequency = '1 hour' THEN NOW() - INTERVAL '6 hours'
        WHEN ts.frequency = '1 day' THEN NOW() - INTERVAL '2 days'
        WHEN ts.frequency = '15 minutes' THEN NOW() - INTERVAL '6 hours'
        ELSE NOW() - INTERVAL '2 days'
    END as expected_threshold,
    CASE 
        WHEN latest.last_data_timestamp >= CASE 
            WHEN ts.frequency = '1 hour' THEN NOW() - INTERVAL '12 hours'
            WHEN ts.frequency = '1 day' THEN NOW() - INTERVAL '2 days'
            WHEN ts.frequency = '15 minutes' THEN NOW() - INTERVAL '6 hours'
            ELSE NOW() - INTERVAL '2 days'
        END THEN TRUE
        ELSE FALSE
    END as has_recent_data
FROM data_portal.time_series ts
LEFT JOIN data_portal.domain_category dc ON ts.domain_category_id = dc.id
LEFT JOIN LATERAL (
    SELECT tsd.ts AS last_data_timestamp
    FROM data_portal.time_series_data tsd
    WHERE tsd.series_id = ts.series_id
    ORDER BY tsd.ts DESC
    LIMIT 1
) latest ON TRUE;

COMMENT ON VIEW data_portal.v_data_availability IS 
'Checks if time series have recent data based on their configured frequency:
- 1 hour: data within last 6 hours
- 1 day: data within last 2 days
- 15 minutes: data within last 6 hours
- default: data within last 2 days';

-- ==========================================================
-- 8) View: Ranking Base (for enhanced model rankings)
-- ==========================================================
CREATE OR REPLACE VIEW forecasts.v_ranking_base AS
SELECT
    cs.round_id,
    cs.model_id,
    cs.series_id,
    cs.mase,
    cs.rmse,
    cs.final_evaluation,
    cs.calculated_at,
    -- Round Info
    cr.name AS round_name,
    cr.horizon,
    cr.end_time AS round_end_time,
    cr.start_time AS round_start_time,
    cr.definition_id,
    cd.name AS definition_name,
    cd.domains AS definition_domains,
    -- Model Info
    mi.name AS model_name,
    u.username,
    -- Time Series Info
    ts.name AS series_name,
    ts.frequency,
    ts.unique_id,
    -- Domain Info
    dc.domain,
    dc.category,
    dc.subcategory,
    -- Probabilistic evaluation. Appended at the end so CREATE OR REPLACE VIEW
    -- can add them on live DBs without dropping dependents (e.g. forecasts.v_model_series_mase).
    cs.sql_score,
    cs.has_quantiles
FROM forecasts.scores cs
JOIN challenges.rounds cr ON cr.id = cs.round_id
LEFT JOIN challenges.v_active_definitions cd ON cr.definition_id = cd.id
JOIN models.model_info mi ON mi.id = cs.model_id
JOIN auth.users u ON u.id = mi.user_id
JOIN data_portal.time_series ts ON ts.series_id = cs.series_id
LEFT JOIN data_portal.domain_category dc ON ts.domain_category_id = dc.id
WHERE cs.mase IS NOT NULL
  AND cs.mase != 'NaN'
  AND cs.mase != 'Infinity'
  AND cs.mase != '-Infinity'
  AND cs.final_evaluation
  AND cr.is_cancelled = FALSE
  -- Exclude series marked as excluded in definition_series_scd2
  AND NOT EXISTS (
      SELECT 1 FROM challenges.definition_series_scd2 ds
      WHERE ds.definition_id = cr.definition_id
        AND ds.series_id = cs.series_id
        AND ds.is_excluded = TRUE
  );
COMMENT ON VIEW forecasts.v_ranking_base IS
'Base view for model rankings with all filter dimensions.
Filters out invalid MASE values (NULL, NaN, Infinity), excluded series, and cancelled rounds.';

-- ==========================================================
-- 9) Indexes for Ranking Performance
-- ==========================================================

-- Index for challenge_scores lookup
CREATE INDEX IF NOT EXISTS idx_scores_lookup 
ON forecasts.scores(round_id, model_id, series_id) 
WHERE mase IS NOT NULL;

-- Index for time-based filtering on challenge rounds
CREATE INDEX IF NOT EXISTS idx_rounds_end_time 
ON challenges.rounds(end_time) 
WHERE end_time IS NOT NULL;

-- Index for domain/frequency filtering
CREATE INDEX IF NOT EXISTS idx_time_series_domain_category 
ON data_portal.time_series(domain_category_id, frequency);

-- Index for domain category lookup
CREATE INDEX IF NOT EXISTS idx_domain_category_lookup 
ON data_portal.domain_category(domain, category, subcategory);

-- Index for model_info user lookup
CREATE INDEX IF NOT EXISTS idx_model_info_user 
ON models.model_info(user_id);

-- Index for challenge_series_pseudo
CREATE INDEX IF NOT EXISTS idx_series_pseudo_series
ON challenges.series_pseudo(series_id);

CREATE INDEX idx_forecasts_round_model 
ON forecasts.forecasts(round_id, model_id);

-- Composite index for round + series queries (used by dashboard get_series_forecasts)
CREATE INDEX IF NOT EXISTS idx_forecasts_round_series 
ON forecasts.forecasts(round_id, series_id);

CREATE INDEX IF NOT EXISTS idx_forecasts_series_id ON forecasts.forecasts(series_id);
CREATE INDEX IF NOT EXISTS idx_scores_series_id ON forecasts.scores(series_id);
CREATE INDEX IF NOT EXISTS idx_context_data_series_id ON challenges.context_data(series_id);

-- Composite index for series_pseudo lookups by round + series
CREATE INDEX IF NOT EXISTS idx_series_pseudo_round_series 
ON challenges.series_pseudo(round_id, series_id);

-- Index for model-based filtering on forecasts (critical for deletions and model queries)
CREATE INDEX IF NOT EXISTS idx_forecasts_model_id 
ON forecasts.forecasts(model_id);

-- Index for model-based filtering on scores
CREATE INDEX IF NOT EXISTS idx_scores_model_id 
ON forecasts.scores(model_id);

-- Index for model-based filtering on participants
CREATE INDEX IF NOT EXISTS idx_participants_model_id 
ON challenges.participants(model_id);

-- Index for efficient "latest data per series" lookups (used by v_data_availability)
CREATE INDEX IF NOT EXISTS idx_time_series_data_series_ts_desc 
ON data_portal.time_series_data(series_id, ts DESC);


-- ==========================================================
-- 10) Continuous Aggregates for Multi-Granularity Time Series
-- ==========================================================
--
-- A NOTE ON `end_offset` AND FUTURE-DATED DATA (backend-87) — read before changing either.
--
-- A continuous aggregate cannot return a bucket newer than its materialization watermark
-- unless real-time aggregation is on, and `end_offset` holds that watermark at ~now. So the
-- view's `max(ts)` can never exceed ~now, however far ahead the raw data actually extends.
-- That matters because a challenge round's forecast window is derived from exactly that value
-- (`start_time = max_ts + frequency`, in ChallengeService._prepare_context_data). For a source
-- that publishes ahead of delivery — SMARD day-ahead prices are public from ~12:45 CET on D-1
-- — the window therefore opened inside data that was already public, and definitions 1 and 4
-- were a lookup rather than a forecast from 2026-04-28.
--
-- The obvious fix is `timescaledb.materialized_only = false`. It is NOT set here because it
-- cannot be applied on the dev database, and dev is where changes are validated.
--
-- On dev, TimescaleDB intercepts no DDL at all: `ALTER MATERIALIZED VIEW` fails with "is not a
-- materialized view" (a cagg is relkind 'v', so that syntax only works when TimescaleDB
-- rewrites it), while `ALTER VIEW` and even `CREATE MATERIALIZED VIEW ... WITH
-- (timescaledb.continuous, ...)` fail with "unrecognized parameter namespace timescaledb" —
-- from psql, as superuser and owner. Ruled out: client, licence (`timescale`, not apache),
-- ownership, and extension version (2.24.0 on disk and installed). Dev's cagg refresh policies
-- have never run either, which is the same fault from the other side. Consequence worth
-- knowing: **this file cannot currently be run against the dev database** — the three
-- CREATE MATERIALIZED VIEW statements below would fail.
--
-- Prod is healthy (refresh policies have run 50k+ times), so the option would very likely be
-- accepted there. It is still left unset, because a setting that only works on prod cannot be
-- verified before it reaches prod.
--
-- Instead the *read* does the union that real-time aggregation would have done — see
-- `_read_aggregate_with_live_tail` in
-- api-portal/app/database/data_portal/time_series_repository.py. It is correct whether or not
-- real-time aggregation is ever enabled (the two branches are split at the watermark, so they
-- are disjoint either way). If a future TimescaleDB does accept the ALTER, enabling it is a
-- safe simplification, not a behaviour change.
--
-- `end_offset` below is therefore kept as-is: it still stops a filling bucket being
-- materialised, which is useful. What must no longer depend on it is the visibility of future
-- rows.

-- Quarter-hourly aggregation (15 minutes)
-- Contains all series with frequency <= 15 minutes
CREATE MATERIALIZED VIEW IF NOT EXISTS data_portal.time_series_15min
WITH (timescaledb.continuous) AS
SELECT 
    series_id,
    time_bucket('15 minutes', ts) AS ts,
    AVG(value) AS value,
    COUNT(*) AS sample_count,
    MIN(value) AS min_value,
    MAX(value) AS max_value
FROM data_portal.time_series_data
GROUP BY series_id, time_bucket('15 minutes', ts)
WITH NO DATA;

-- Refresh policy: Every 5 minutes, looks back 1 day
SELECT add_continuous_aggregate_policy('data_portal.time_series_15min',
    start_offset => INTERVAL '1 day',
    end_offset => INTERVAL '15 minutes',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists => TRUE
);

-- Compression after 14 days
ALTER MATERIALIZED VIEW data_portal.time_series_15min SET (
    timescaledb.compress = true
);
SELECT add_compression_policy('data_portal.time_series_15min', 
    compress_after => INTERVAL '14 days',
    if_not_exists => TRUE);

-- ----------------------------------------------------------
-- Hourly aggregation (1 hour)
-- Contains all series with frequency <= 1 hour
CREATE MATERIALIZED VIEW IF NOT EXISTS data_portal.time_series_1h
WITH (timescaledb.continuous) AS
SELECT 
    series_id,
    time_bucket('1 hour', ts) AS ts,
    AVG(value) AS value,
    COUNT(*) AS sample_count,
    MIN(value) AS min_value,
    MAX(value) AS max_value
FROM data_portal.time_series_data
GROUP BY series_id, time_bucket('1 hour', ts)
WITH NO DATA;

-- Refresh policy: Every 15 minutes, looks back 2 days
SELECT add_continuous_aggregate_policy('data_portal.time_series_1h',
    start_offset => INTERVAL '2 days',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '15 minutes',
    if_not_exists => TRUE
);

-- Compression after 30 days
ALTER MATERIALIZED VIEW data_portal.time_series_1h SET (
    timescaledb.compress = true
);
SELECT add_compression_policy('data_portal.time_series_1h', 
    compress_after => INTERVAL '30 days',
    if_not_exists => TRUE);

-- ----------------------------------------------------------
-- Daily aggregation (1 day)
-- Contains all series with frequency <= 1 day
CREATE MATERIALIZED VIEW IF NOT EXISTS data_portal.time_series_1d
WITH (timescaledb.continuous) AS
SELECT 
    series_id,
    time_bucket('1 day', ts) AS ts,
    AVG(value) AS value,
    COUNT(*) AS sample_count,
    MIN(value) AS min_value,
    MAX(value) AS max_value
FROM data_portal.time_series_data
GROUP BY series_id, time_bucket('1 day', ts)
WITH NO DATA;

-- Refresh policy: Every hour, looks back 7 days
SELECT add_continuous_aggregate_policy('data_portal.time_series_1d',
    start_offset => INTERVAL '7 days',
    end_offset => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists => TRUE
);

-- Compression after 90 days
ALTER MATERIALIZED VIEW data_portal.time_series_1d SET (
    timescaledb.compress = true
);
SELECT add_compression_policy('data_portal.time_series_1d', 
    compress_after => INTERVAL '90 days',
    if_not_exists => TRUE);

COMMENT ON MATERIALIZED VIEW data_portal.time_series_15min IS 
'Continuous aggregate for 15-minute data. Aggregates all time series with frequency <= 15 minutes.';

COMMENT ON MATERIALIZED VIEW data_portal.time_series_1h IS 
'Continuous aggregate for hourly data. Aggregates all time series with frequency <= 1 hour.';

COMMENT ON MATERIALIZED VIEW data_portal.time_series_1d IS 
'Continuous aggregate for daily data. Aggregates all time series with frequency <= 1 day.';

-- ==========================================================
-- 11) Daily Rankings System (Bootstrapped ELO Snapshots)
-- ==========================================================

-- Daily Rankings Table (Fact Table)
-- Stores daily ELO snapshots per model, scoped by type
CREATE TABLE IF NOT EXISTS forecasts.daily_rankings (
    id SERIAL PRIMARY KEY,
    calculation_date DATE NOT NULL,
    model_id INTEGER NOT NULL REFERENCES models.model_info(id) ON DELETE CASCADE,
    
    -- Scope: defines WHAT this ranking applies to
    -- 'global' = platform-wide ranking across all challenges
    -- 'definition' = per challenge definition ranking (scope_id = definition_id)
    -- 'frequency_horizon' = grouped by frequency+horizon (scope_id = e.g. '00:15:00_1 day')
    scope_type TEXT NOT NULL CHECK (scope_type IN ('global', 'definition', 'frequency_horizon')),
    scope_id TEXT,  -- NULL for global, definition_id as string, or "frequency_horizon" key

    -- Which score the ELO ranking is computed from.
    -- 'mase' = point ranking (default, backwards compatible); 'sql' = probabilistic ranking.
    metric TEXT NOT NULL DEFAULT 'mase' CHECK (metric IN ('mase', 'sql')),

    -- ELO Results from Bootstrapping
    elo_rating_median DOUBLE PRECISION NOT NULL,
    elo_ci_lower DOUBLE PRECISION,
    elo_ci_upper DOUBLE PRECISION,
    
    -- Metadata
    matches_played INTEGER DEFAULT 0,
    rank_position INTEGER,
    n_bootstraps INTEGER DEFAULT 500,
    calculation_duration_ms INTEGER,
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    -- Cumulative MASE/RMSE snapshot (computed at calculation time)
    avg_mase DOUBLE PRECISION,
    mase_std DOUBLE PRECISION,
    avg_rmse DOUBLE PRECISION,
    -- Cumulative SQL snapshot
    avg_sql DOUBLE PRECISION,
    sql_std DOUBLE PRECISION,
    evaluated_count INTEGER DEFAULT 0
);

-- Unique constraint: one row per model per scope per metric per day
CREATE UNIQUE INDEX IF NOT EXISTS idx_daily_rankings_unique
ON forecasts.daily_rankings(
    calculation_date,
    model_id,
    scope_type,
    COALESCE(scope_id, ''),
    metric
);

-- Rank positions are unique within one leaderboard (date, scope, metric);
-- a duplicate means a recompute left stale rows behind
CREATE UNIQUE INDEX IF NOT EXISTS idx_daily_rankings_rank_unique
ON forecasts.daily_rankings(
    calculation_date,
    scope_type,
    COALESCE(scope_id, ''),
    metric,
    rank_position
);

-- Indexes for fast lookups
CREATE INDEX IF NOT EXISTS idx_daily_rankings_date ON forecasts.daily_rankings(calculation_date);
CREATE INDEX IF NOT EXISTS idx_daily_rankings_model ON forecasts.daily_rankings(model_id);
CREATE INDEX IF NOT EXISTS idx_daily_rankings_scope ON forecasts.daily_rankings(scope_type, scope_id);
CREATE INDEX IF NOT EXISTS idx_daily_rankings_score_desc ON forecasts.daily_rankings(elo_rating_median DESC);

COMMENT ON TABLE forecasts.daily_rankings IS 
'Daily ELO ranking snapshots. Each row represents a model''s ELO score for a specific date and scope.
Scopes: global (all challenges), definition (per challenge definition), frequency_horizon (grouped by frequency+horizon).
Uses full historical data (no time-window truncation) for maximum statistical robustness.';

COMMENT ON COLUMN forecasts.daily_rankings.calculation_date IS 
'The date this snapshot was calculated. Used for trajectory visualization over time.';

COMMENT ON COLUMN forecasts.daily_rankings.scope_type IS 
'Type of ranking scope: global, definition, or frequency_horizon.';

COMMENT ON COLUMN forecasts.daily_rankings.scope_id IS 
'Scope identifier. NULL for global, definition_id for definition, or "frequency::horizon" for frequency_horizon.';

COMMENT ON COLUMN forecasts.daily_rankings.elo_rating_median IS 
'Median ELO rating from N bootstrap iterations. Higher is better. Base rating is 1000.';

-- View: Daily Rankings Leaderboard with model and definition info
CREATE OR REPLACE VIEW forecasts.v_daily_rankings_leaderboard AS
SELECT 
    dr.id,
    dr.calculation_date,
    dr.elo_rating_median,
    dr.elo_ci_lower,
    dr.elo_ci_upper,
    dr.matches_played,
    dr.rank_position,
    dr.n_bootstraps,
    dr.calculation_duration_ms,
    dr.calculated_at,
    dr.scope_type,
    dr.scope_id,
    dr.metric,
    -- Pre-computed MASE/RMSE from snapshot
    dr.avg_mase,
    dr.mase_std,
    dr.avg_rmse,
    -- Pre-computed SQL from snapshot
    dr.avg_sql,
    dr.sql_std,
    dr.evaluated_count,
    -- Flag for most recent ranking in this scope+metric
    (dr.calculation_date = MAX(dr.calculation_date) OVER (PARTITION BY dr.scope_type, dr.scope_id, dr.metric)) AS is_latest,
    -- Model info
    mi.id as model_id,
    mi.name as model_name,
    mi.readable_id,
    mi.model_family,
    mi.model_type,
    mi.architecture,
    mi.model_size, 
    -- User info
    u.username,
    o.name as organization_name,
    -- Definition info (only for scope_type='definition')
    CASE WHEN dr.scope_type = 'definition' THEN cd.id END as definition_id,
    CASE WHEN dr.scope_type = 'definition' THEN cd.name END as definition_name,
    CASE WHEN dr.scope_type = 'definition' THEN cd.schedule_id END as definition_schedule_id
FROM forecasts.daily_rankings dr
JOIN models.model_info mi ON dr.model_id = mi.id
JOIN auth.users u ON mi.user_id = u.id
LEFT JOIN auth.organizations o ON mi.organization_id = o.id
LEFT JOIN challenges.definitions cd ON dr.scope_type = 'definition' AND dr.scope_id = cd.id::text
ORDER BY dr.calculation_date DESC, dr.scope_type, dr.scope_id NULLS FIRST, dr.elo_rating_median DESC;

COMMENT ON VIEW forecasts.v_daily_rankings_leaderboard IS 
'Leaderboard view combining daily rankings with model metadata.
Includes pre-computed avg_mase, mase_std, avg_rmse from snapshot.
Includes is_latest flag to easily filter for the most recent ranking per scope.';

-- Arena Score: one row per date, scope, metric and model.
-- Keep in sync with scripts/migrations/2026_daily_arena_scores.sql.
CREATE TABLE IF NOT EXISTS forecasts.daily_arena_scores (
    calculation_date DATE NOT NULL,
    scope_type TEXT NOT NULL CHECK (scope_type IN ('global', 'definition', 'frequency_horizon')),
    scope_id TEXT,                          -- NULL for global
    metric TEXT NOT NULL CHECK (metric IN ('point', 'probabilistic')),
    model_id INTEGER NOT NULL REFERENCES models.model_info(id) ON DELETE CASCADE,
    score DOUBLE PRECISION,                 -- NULL for a model outside the fitted group
    ci_lower DOUBLE PRECISION,
    ci_upper DOUBLE PRECISION,
    rank_best INTEGER,                      -- NULL unless ranked
    rank_worst INTEGER,
    provisional BOOLEAN NOT NULL,
    low_coverage BOOLEAN NOT NULL,
    unranked_disconnected BOOLEAN NOT NULL,
    coverage DOUBLE PRECISION,
    tasks_played INTEGER NOT NULL,
    rounds_played INTEGER NOT NULL,
    weeks_played INTEGER NOT NULL,
    mase_30d DOUBLE PRECISION,              -- NULL below 80 % participation
    participation_30d DOUBLE PRECISION,
    sql_30d DOUBLE PRECISION,
    sql_participation_30d DOUBLE PRECISION,
    tasks_30d INTEGER,
    method JSONB NOT NULL,
    calculated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_daily_arena_scores_unique
ON forecasts.daily_arena_scores (calculation_date, scope_type, COALESCE(scope_id, ''), metric, model_id);

CREATE INDEX IF NOT EXISTS idx_daily_arena_scores_model
ON forecasts.daily_arena_scores (model_id, metric, calculation_date);

-- Weekly 30-day MASE per scope and model, refreshed by the Arena Score job.
-- Keep in sync with scripts/migrations/2026_weekly_mase_30d.sql.
CREATE MATERIALIZED VIEW IF NOT EXISTS forecasts.weekly_mase_30d AS
WITH scored AS (
    SELECT f.round_id, f.series_id, f.model_id, r.definition_id,
           d.frequency::text AS frequency, d.horizon::text AS horizon,
           (r.end_time AT TIME ZONE 'UTC')::date AS end_day,
           f.mase
    FROM forecasts.forecast_scores f
    JOIN challenges.rounds r ON r.id = f.round_id
    JOIN challenges.definitions d ON d.id = r.definition_id
    WHERE f.final_evaluation
      AND f.evaluation_status IN ('complete', 'partial')
      AND f.mase IS NOT NULL
      AND f.method = 'hk2006_context_daily'
      AND NOT COALESCE(r.is_cancelled, FALSE)
      AND r.end_time >= TIMESTAMPTZ '2024-12-07 00:00:00+00'
      AND NOT EXISTS (
          SELECT 1 FROM challenges.definition_series_scd2 ds
          WHERE ds.definition_id = r.definition_id
            AND ds.series_id = f.series_id
            AND ds.is_excluded
      )
),
field AS (
    SELECT round_id, series_id, avg(ln(mase)) AS field_log
    FROM scored
    WHERE mase > 0
    GROUP BY round_id, series_id
),
day_model AS (
    SELECT s.end_day, s.definition_id, s.model_id,
           count(*) AS tasks,
           count(*) FILTER (WHERE s.mase > 0) AS mase_positive,
           sum(ln(s.mase)) FILTER (WHERE s.mase > 0) AS mase_log_sum,
           sum(ln(s.mase) - fl.field_log) FILTER (WHERE s.mase > 0) AS rel_log_sum
    FROM scored s
    LEFT JOIN field fl ON fl.round_id = s.round_id AND fl.series_id = s.series_id
    GROUP BY s.end_day, s.definition_id, s.model_id
),
day_definition AS (
    SELECT end_day, definition_id, frequency, horizon,
           count(DISTINCT (round_id, series_id)) AS tasks
    FROM scored
    GROUP BY end_day, definition_id, frequency, horizon
),
scope_map AS (
    SELECT DISTINCT definition_id, 'global'::text AS scope_type, NULL::text AS scope_id
    FROM day_definition
    UNION
    SELECT DISTINCT definition_id, 'definition', definition_id::text
    FROM day_definition
    UNION
    SELECT DISTINCT definition_id, 'frequency_horizon', frequency || '::' || horizon
    FROM day_definition
    WHERE frequency IS NOT NULL AND horizon IS NOT NULL
),
weeks AS (
    SELECT w::date AS week
    FROM generate_series(
        TIMESTAMP '2025-01-06',
        date_trunc('week', now() AT TIME ZONE 'UTC'),
        INTERVAL '7 days'
    ) AS w
),
scope_week AS (
    SELECT w.week, m.scope_type, m.scope_id, sum(dd.tasks) AS scope_tasks
    FROM weeks w
    JOIN day_definition dd ON dd.end_day >= w.week - 30 AND dd.end_day < w.week
    JOIN scope_map m ON m.definition_id = dd.definition_id
    GROUP BY w.week, m.scope_type, m.scope_id
),
model_week AS (
    SELECT w.week, m.scope_type, m.scope_id, dm.model_id,
           sum(dm.tasks) AS tasks,
           sum(dm.mase_positive) AS mase_positive,
           sum(dm.mase_log_sum) AS mase_log_sum,
           sum(dm.rel_log_sum) AS rel_log_sum
    FROM weeks w
    JOIN day_model dm ON dm.end_day >= w.week - 30 AND dm.end_day < w.week
    JOIN scope_map m ON m.definition_id = dm.definition_id
    GROUP BY w.week, m.scope_type, m.scope_id, dm.model_id
)
SELECT mw.week, mw.scope_type, mw.scope_id, mw.model_id,
       CASE WHEN 5 * mw.tasks >= 4 * sw.scope_tasks AND mw.mase_positive > 0
            THEN exp(mw.mase_log_sum / mw.mase_positive) END AS mase_30d,
       CASE WHEN 5 * mw.tasks >= 4 * sw.scope_tasks AND mw.mase_positive > 0
            THEN exp(mw.rel_log_sum / mw.mase_positive) END AS mase_rel_30d,
       mw.tasks::double precision / sw.scope_tasks AS participation_30d,
       mw.tasks::integer AS tasks_30d,
       sw.scope_tasks::integer AS scope_tasks
FROM model_week mw
JOIN scope_week sw
  ON sw.week = mw.week
 AND sw.scope_type = mw.scope_type
 AND sw.scope_id IS NOT DISTINCT FROM mw.scope_id;

CREATE UNIQUE INDEX IF NOT EXISTS idx_weekly_mase_30d_unique
ON forecasts.weekly_mase_30d (week, scope_type, scope_id, model_id) NULLS NOT DISTINCT;

CREATE INDEX IF NOT EXISTS idx_weekly_mase_30d_scope
ON forecasts.weekly_mase_30d (scope_type, scope_id, week);

-- ==========================================================
-- 12) Round-Level Model Scores & Latest Rankings System
-- ==========================================================

-- Materialized View: Round Model Scores
-- Aggregates raw scores by round (based on round registration_start) and scope.
-- Stores SUMS to allow cumulative calculations in the final view.
-- Granularity: per-round (= per-day since rounds occur once daily)
CREATE MATERIALIZED VIEW IF NOT EXISTS forecasts.round_model_scores AS
-- Global Scope
SELECT
    r.id as round_id,
    r.registration_start::date as round_date,
    s.model_id,
    'global' as scope_type,
    CAST(NULL AS TEXT) as scope_id,
    SUM(s.mase) as sum_mase,
    SUM(s.mase * s.mase) as sum_mase_sq,
    SUM(s.rmse) as sum_rmse,
    SUM(s.sql_score) as sum_sql,
    SUM(s.sql_score * s.sql_score) as sum_sql_sq,
    COUNT(s.sql_score) as num_sql,
    COUNT(*) as num_scores
FROM forecasts.scores s
JOIN challenges.rounds r ON s.round_id = r.id
WHERE s.mase IS NOT NULL
  AND s.mase != 'NaN'::double precision
  AND s.mase != 'Infinity'::double precision
  AND s.mase != '-Infinity'::double precision
  AND s.final_evaluation = TRUE
  AND r.is_cancelled = FALSE
  -- Exclude series marked as excluded in definition_series_scd2
  AND NOT EXISTS (
      SELECT 1 FROM challenges.definition_series_scd2 ds
      WHERE ds.definition_id = r.definition_id
        AND ds.series_id = s.series_id
        AND ds.is_excluded = TRUE
  )
GROUP BY r.id, r.registration_start::date, s.model_id

UNION ALL

-- Definition Scope
SELECT
    r.id as round_id,
    r.registration_start::date as round_date,
    s.model_id,
    'definition' as scope_type,
    CAST(r.definition_id AS TEXT) as scope_id,
    SUM(s.mase) as sum_mase,
    SUM(s.mase * s.mase) as sum_mase_sq,
    SUM(s.rmse) as sum_rmse,
    SUM(s.sql_score) as sum_sql,
    SUM(s.sql_score * s.sql_score) as sum_sql_sq,
    COUNT(s.sql_score) as num_sql,
    COUNT(*) as num_scores
FROM forecasts.scores s
JOIN challenges.rounds r ON s.round_id = r.id
WHERE s.mase IS NOT NULL
  AND s.mase != 'NaN'::double precision
  AND s.mase != 'Infinity'::double precision
  AND s.mase != '-Infinity'::double precision
  AND s.final_evaluation = TRUE
  AND r.is_cancelled = FALSE
  AND NOT EXISTS (
      SELECT 1 FROM challenges.definition_series_scd2 ds
      WHERE ds.definition_id = r.definition_id
        AND ds.series_id = s.series_id
        AND ds.is_excluded = TRUE
  )
GROUP BY r.id, r.registration_start::date, s.model_id, r.definition_id

UNION ALL

-- Frequency+Horizon Scope
SELECT
    r.id as round_id,
    r.registration_start::date as round_date,
    s.model_id,
    'frequency_horizon' as scope_type,
    CONCAT(d.frequency::text, '::', d.horizon::text) as scope_id,
    SUM(s.mase) as sum_mase,
    SUM(s.mase * s.mase) as sum_mase_sq,
    SUM(s.rmse) as sum_rmse,
    SUM(s.sql_score) as sum_sql,
    SUM(s.sql_score * s.sql_score) as sum_sql_sq,
    COUNT(s.sql_score) as num_sql,
    COUNT(*) as num_scores
FROM forecasts.scores s
JOIN challenges.rounds r ON s.round_id = r.id
JOIN challenges.definitions d ON r.definition_id = d.id
WHERE s.mase IS NOT NULL
  AND s.mase != 'NaN'::double precision
  AND s.mase != 'Infinity'::double precision
  AND s.mase != '-Infinity'::double precision
  AND s.final_evaluation = TRUE
  AND r.is_cancelled = FALSE
  AND NOT EXISTS (
      SELECT 1 FROM challenges.definition_series_scd2 ds
      WHERE ds.definition_id = r.definition_id
        AND ds.series_id = s.series_id
        AND ds.is_excluded = TRUE
  )
GROUP BY r.id, r.registration_start::date, s.model_id, d.frequency, d.horizon;

CREATE INDEX IF NOT EXISTS idx_round_scores_unique
ON forecasts.round_model_scores(round_id, model_id, scope_type);

-- Additional indexes for query performance
CREATE INDEX IF NOT EXISTS idx_round_scores_date ON forecasts.round_model_scores(round_date);
CREATE INDEX IF NOT EXISTS idx_round_scores_model ON forecasts.round_model_scores(model_id);
CREATE INDEX IF NOT EXISTS idx_round_scores_scope ON forecasts.round_model_scores(scope_type, scope_id);

COMMENT ON MATERIALIZED VIEW forecasts.round_model_scores IS
'Round-level aggregated model scores. Stores per-round MASE/RMSE sums for computing
cumulative metrics up to any calculation_date. Granularity is per-round (= per-day).
Filters: final_evaluation=TRUE, excludes problematic series, excludes invalid MASE values, excludes cancelled rounds.';

-- Refresh Procedure for Round Scores
-- TimescaleDB user-defined actions must accept (job_id INT, config JSONB)
DROP PROCEDURE IF EXISTS forecasts.refresh_round_scores();
CREATE OR REPLACE PROCEDURE forecasts.refresh_round_scores(job_id INT, config JSONB)
LANGUAGE plpgsql AS $$
BEGIN
    REFRESH MATERIALIZED VIEW forecasts.round_model_scores;
END;
$$;

-- Schedule the refresh job (every 1 hour)
SELECT add_job('forecasts.refresh_round_scores', '1 hour');


-- View: Monthly and Latest Rankings (simplified - uses pre-computed snapshots)
CREATE OR REPLACE VIEW forecasts.v_monthly_and_latest_rankings AS
SELECT 
    dr.*,
    -- Date flags for filtering
    (dr.calculation_date = (date_trunc('month', dr.calculation_date) + interval '1 month - 1 day')::date) as is_month_end
FROM forecasts.v_daily_rankings_leaderboard dr
WHERE 
    dr.is_latest = TRUE 
    OR (dr.calculation_date = (date_trunc('month', dr.calculation_date) + interval '1 month - 1 day')::date);

COMMENT ON VIEW forecasts.v_monthly_and_latest_rankings IS 
'Rankings filtered for "Latest" (most recent) and "End of Month" snapshots.
MASE/RMSE are pre-computed at ELO calculation time (no on-the-fly computation).
Much faster than the previous CTE-based approach.';

-- ==========================================================
-- Final message
-- ==========================================================
DO $$
BEGIN
  RAISE NOTICE '=== Data Portal schema initialized successfully ===';
END $$;
