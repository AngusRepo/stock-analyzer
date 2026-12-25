-- Bind OPB independent replay run receipts to the live OPB context_identity fingerprint
-- (board#824 PR-1). Existing rows written before this migration default to '' and never
-- satisfy a live 64-hex context_identity lookup, so a fingerprint change (weekend
-- new-grant or allocator source deploy) re-dispatches replay for the same business date.
-- Additive; existing rows keep ''. Rollback: older readers ignore the extra column.
ALTER TABLE l4_opb_arm_replay_runs_v1 ADD COLUMN context_identity TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_runs_v1_context_finished
  ON l4_opb_arm_replay_runs_v1(business_date, context_identity, finished_at);
