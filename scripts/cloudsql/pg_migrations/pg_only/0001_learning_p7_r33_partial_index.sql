-- ============================================================================
-- Card #979 (cloudsql-migration): P7 R33 Cohort & Pool Coverage Partial Index
--
-- Scope: PostgreSQL 16 (Cloud SQL) ONLY. D1 schema/SQL are intentionally
-- untouched per Card #979 SPEC (D1 retired on 2026-01-09; Q4 learning/
-- directory stays strictly 1:1 paired with worker/domain-migrations/learning).
--
-- Why this partial index works (and why `role = 'pool'` is OMITTED):
--   1. `P7_R33_COHORT_SQL` and `P7_POOL_COVERAGE_SQL` deduplicate per
--      `(prediction_date, stock_id)` by `ORDER BY generated_at DESC, id DESC`
--      BEFORE filtering `role = 'pool'`. Putting `role = 'pool'` in the
--      partial predicate would exclude non-pool superseding rows and prevent
--      the planner from using the index (Card #979 SPEC warning).
--   2. `position('r33-roster-isotonic-v1' in forecast_data) > 0` +
--      `forecast_data IS JSON OBJECT` are IMMUTABLE in PG16 and never throw on
--      malformed JSON, empty string, or NULL during INSERT/UPDATE.
--   3. Covering `INCLUDE (...)` columns allow `P7_R33_COHORT_DATES_PG_SQL`
--      to discover candidate dates + `MIN(verification_label_end_date)` via
--      a pure Index-Only Scan (~1-5 ms, zero TOAST detoasts), while
--      `P7_R33_COHORT_BY_DATE_PG_SQL` + `P7_POOL_COVERAGE_PG_SQL` index-scan
--      only the 1-5 non-overlapping candidate dates needed (~48-58 ms/date on
--      local PG16 single-thread; ~0.3-0.9s on Cloud SQL 2 vCPU vs 20.7s before).
--
-- Execution policy (M1-c via Auth Proxy as table owner / admin):
--   - Fresh loads / reloads of `learning` AUTOMATICALLY install this index via
--     `build_pg_ddl.py` (`20_indexes.sql`) and verify `indisvalid = true` via
--     `pg_catalog_diff.py` (`PG_ONLY_INDEXES["learning"]`).
--   - For zero-downtime online application on an already-loaded Cloud SQL
--     instance, run this file OUTSIDE a transaction block (`autocommit=True` /
--     `psql` without `-1`) because `CREATE INDEX CONCURRENTLY` cannot run in a
--     transaction.
--   - Step 1 checks `pg_index.indisvalid` and drops any leftover INVALID index
--     from a previously interrupted `CREATE INDEX CONCURRENTLY` attempt so
--     `IF NOT EXISTS` never silently skips a broken index (CR r1 suggestion #2).
--   - Step 3 verifies `indisvalid = true` after creation (fails closed if invalid).
--   - Contains zero project IDs, SA emails, or host identifiers.
-- ============================================================================

-- Step 1: Drop any leftover INVALID index from an aborted CONCURRENTLY build.
DO $$
BEGIN
  IF EXISTS (
    SELECT 1
    FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = 'learning'
      AND c.relname = 'idx_pred_p7_r33_valid_pg'
      AND NOT i.indisvalid
  ) THEN
    EXECUTE 'DROP INDEX learning.idx_pred_p7_r33_valid_pg';
  END IF;
END $$;

-- Step 2: Online non-blocking creation (idempotent when valid index already exists).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pred_p7_r33_valid_pg
  ON learning.predictions (
    prediction_date DESC,
    stock_id,
    generated_at DESC NULLS LAST,
    id DESC
  )
  INCLUDE (
    verified_at,
    actual_return_pct,
    verification_label_known_date,
    verification_label_end_date,
    verification_label_schema_version
  )
  WHERE model_name = 'ensemble'
    AND position('r33-roster-isotonic-v1' in forecast_data) > 0
    AND forecast_data IS JSON OBJECT;

-- Step 3: Readback verify `indisvalid = true` (fail closed if build left an invalid index).
DO $$
DECLARE
  v_valid boolean;
BEGIN
  SELECT i.indisvalid
    INTO v_valid
    FROM pg_catalog.pg_index i
    JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
   WHERE n.nspname = 'learning'
     AND c.relname = 'idx_pred_p7_r33_valid_pg';
  IF v_valid IS DISTINCT FROM true THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg missing or indisvalid=%', v_valid;
  END IF;
END $$;
