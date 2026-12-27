-- pg-migrate: kind=additive
-- pg-migrate: tx=off
-- Card #798 PR-C (SPEC v2 §3 G4): Restore partial index `idx_strategy_decision_log_ref_v2_pending`
-- Paired with worker/domain-migrations/learning/0069_oof_hits_and_audit_json_pending_indexes.sql
-- Predicate matches `worker/src/lib/auditJsonArchive.ts` PG candidate/probe query verbatim:
-- `sv_compat.json_type(x)` already validates jsonb internally (returning NULL on invalid JSON).
CREATE INDEX CONCURRENTLY IF NOT EXISTS "idx_strategy_decision_log_ref_v2_pending"
  ON "learning"."strategy_decision_log" ("date", "decision_id")
  WHERE coalesce(context_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
    AND coalesce(evidence_json, '') NOT ILIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
    AND (sv_compat.json_type(context_json) = 'object'
      OR sv_compat.json_type(evidence_json) = 'object');
