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
--   - MUST run OUTSIDE a transaction block (`autocommit=True` / `psql -c`)
--     because `CREATE INDEX CONCURRENTLY` cannot execute inside a transaction.
--   - 100% idempotent (`IF NOT EXISTS`); safe for zero-downtime online apply.
--   - Contains zero project IDs, SA emails, or host identifiers.
-- ============================================================================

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
