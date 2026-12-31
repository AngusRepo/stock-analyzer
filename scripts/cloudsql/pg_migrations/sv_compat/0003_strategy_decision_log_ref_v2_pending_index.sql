-- pg-migrate: kind=additive
-- pg-migrate: tx=off
-- Card #798 PR-C (SPEC v2 §3 G4): restore partial index `idx_strategy_decision_log_ref_v2_pending`.
-- Lives in sv_compat/ (PG-only, no D1 pair): D1 learning/0069 is already covered by the formal schema bundle
-- and listed in PR #975 `exempt.json`; a second learning/0069 file here would fail `pg_migrate.py check-ci`.
-- 0002 is taken by `0002_add_sqlite_json_patch.sql` (PR #944 / #937 / #945).
-- Predicate matches `worker/src/lib/auditJsonArchive.ts` PG candidate/probe query (PR #936).
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_strategy_decision_log_ref_v2_pending
  ON learning.strategy_decision_log (date, decision_id)
  WHERE coalesce(context_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
    AND coalesce(evidence_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
    AND (sv_compat.json_type(context_json) = 'object'
      OR sv_compat.json_type(evidence_json) = 'object');
