-- Compression of forecasts.forecasts, limited to chunks whose rounds are fully scored.
-- A chunk is compressed only when every round with a forecast in it is final in both
-- forecasts.scores and forecasts.forecast_scores (or cancelled, where nothing is scored).
-- Replaces the plain age-based compression policy on forecasts.forecasts.
-- Idempotent; run as the schema owner, outside a transaction block. Definition matches init_db.sql.
--
-- Dry run, compresses nothing and lists each candidate chunk with its blocking rounds:
--   CALL forecasts.compress_scored_forecast_chunks(NULL, '{"dry_run": true, "max_chunks": 1000}');
-- One chunk by hand:
--   CALL forecasts.compress_scored_forecast_chunks(NULL, '{"max_chunks": 1}');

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

SELECT remove_compression_policy('forecasts.forecasts', if_exists => TRUE);

-- Daily, created paused: start it with alter_job(<id>, scheduled => true) once a manual run checked out.
SELECT add_job('forecasts.compress_scored_forecast_chunks', INTERVAL '1 day',
               config => '{"min_age": "7 days", "max_chunks": 5}', scheduled => FALSE)
WHERE NOT EXISTS (
    SELECT 1 FROM timescaledb_information.jobs
    WHERE proc_schema = 'forecasts' AND proc_name = 'compress_scored_forecast_chunks'
);
