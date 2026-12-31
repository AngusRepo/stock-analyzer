-- pg-migrate: kind=additive
-- pg-migrate: tx=off
-- pg-migrate: runner=manual_psql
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
--     `build_pg_ddl.py` (`20_indexes.sql`) and verify its full definition
--     (columns, sort direction, INCLUDE, WHERE predicate, and `indisvalid`) via
--     `pg_catalog_diff.py` (`PG_ONLY_INDEXES["learning"]`).
--   - For zero-downtime online application on an already-loaded Cloud SQL
--     instance, run ONLY via:
--       psql -v ON_ERROR_STOP=1 -f scripts/cloudsql/pg_migrations/pg_only/0001_learning_p7_r33_partial_index.sql
--     (Do NOT pass `-1` / `--single-transaction` and do NOT submit the entire
--     multi-statement file in one client call, because PostgreSQL wraps
--     multi-statement batches in an implicit transaction where
--     `CREATE INDEX CONCURRENTLY` cannot execute.)
--   - Step 1 checks `pg_index.indisvalid` and drops any leftover INVALID index
--     from a previously interrupted `CREATE INDEX CONCURRENTLY` attempt so
--     `IF NOT EXISTS` never silently skips a broken index.
--   - Step 3 readback-verifies `indisvalid = true`, table, non-unique, exact key
--     columns + ASC/DESC/NULLS direction (`indoption`), exact `INCLUDE` columns,
--     and exact `WHERE` predicate (`indpred`) — failing closed if a same-named
--     index has the wrong definition (CR r2 F3).
--   - Contains zero project IDs, SA emails, or host identifiers.
-- ============================================================================

-- Step 1: Drop any leftover INVALID index from an aborted CONCURRENTLY build.
-- DROP INDEX needs ACCESS EXCLUSIVE; give up after 5 s instead of queueing readers behind it.
SET lock_timeout = '5s';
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

RESET lock_timeout;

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

-- Step 3: Readback verify `indisvalid = true` AND full index definition (CR r2 F3).
DO $$
DECLARE
  v_table text;
  v_unique boolean;
  v_valid boolean;
  v_key_cols text[];
  v_key_opts int2[];
  v_inc_cols text[];
  v_pred text;
  v_def text;
  v_expected_pred constant text :=
    '((model_name = ''ensemble''::text) AND (POSITION((''r33-roster-isotonic-v1''::text) IN (forecast_data)) > 0) AND (forecast_data IS JSON OBJECT))';
  v_expected_def constant text :=
    'CREATE INDEX idx_pred_p7_r33_valid_pg ON learning.predictions USING btree '
    '(prediction_date DESC, stock_id, generated_at DESC NULLS LAST, id DESC) '
    'INCLUDE (verified_at, actual_return_pct, verification_label_known_date, '
    'verification_label_end_date, verification_label_schema_version) '
    'WHERE ((model_name = ''ensemble''::text) AND (POSITION((''r33-roster-isotonic-v1''::text) IN (forecast_data)) > 0) AND (forecast_data IS JSON OBJECT))';
BEGIN
  SELECT
    tc.relname,
    i.indisunique,
    i.indisvalid,
    ARRAY(
      SELECT a.attname::text
      FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
      LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
      WHERE k.ord <= i.indnkeyatts
      ORDER BY k.ord
    ),
    ARRAY(
      SELECT o.opt
      FROM unnest(i.indoption::int2[]) WITH ORDINALITY AS o(opt, ord)
      WHERE o.ord <= i.indnkeyatts
      ORDER BY o.ord
    ),
    ARRAY(
      SELECT a.attname::text
      FROM unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
      LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
      WHERE k.ord > i.indnkeyatts
      ORDER BY k.ord
    ),
    pg_catalog.pg_get_expr(i.indpred, i.indrelid),
    pg_catalog.pg_get_indexdef(i.indexrelid)
  INTO v_table, v_unique, v_valid, v_key_cols, v_key_opts, v_inc_cols, v_pred, v_def
  FROM pg_catalog.pg_index i
  JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid
  JOIN pg_catalog.pg_class tc ON tc.oid = i.indrelid
  JOIN pg_catalog.pg_namespace n ON n.oid = ic.relnamespace
  WHERE n.nspname = 'learning'
    AND ic.relname = 'idx_pred_p7_r33_valid_pg';

  IF v_valid IS DISTINCT FROM true THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg missing or indisvalid=%', v_valid;
  END IF;
  IF v_table IS DISTINCT FROM 'predictions' OR v_unique IS DISTINCT FROM false THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg wrong table=% or unique=%', v_table, v_unique;
  END IF;
  IF v_key_cols IS DISTINCT FROM ARRAY['prediction_date', 'stock_id', 'generated_at', 'id']::text[] THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg key_cols mismatch: got %', v_key_cols;
  END IF;
  -- PG indoption bitmasks: 3=DESC NULLS FIRST, 0=ASC NULLS LAST, 1=DESC NULLS LAST
  IF v_key_opts IS DISTINCT FROM ARRAY[3, 0, 1, 3]::int2[] THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg sort/nulls direction mismatch: got %', v_key_opts;
  END IF;
  IF v_inc_cols IS DISTINCT FROM ARRAY[
    'verified_at',
    'actual_return_pct',
    'verification_label_known_date',
    'verification_label_end_date',
    'verification_label_schema_version'
  ]::text[] THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg INCLUDE cols mismatch: got %', v_inc_cols;
  END IF;
  IF v_pred IS DISTINCT FROM v_expected_pred THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg WHERE predicate mismatch: got %', v_pred;
  END IF;
  -- Whole definition: also catches a non-default opclass, collation or access method.
  IF v_def IS DISTINCT FROM v_expected_def THEN
    RAISE EXCEPTION 'idx_pred_p7_r33_valid_pg definition mismatch: got %', v_def;
  END IF;
END $$;
