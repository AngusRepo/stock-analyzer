-- pg-migrate: kind=additive
-- pg-migrate: tx=on
-- Paired with worker/domain-migrations/learning/0088_l4_opb_arm_replay_runs_context_identity.sql
-- Additive column and composite index binding OPB independent replay run receipts to context_identity.
ALTER TABLE "learning"."l4_opb_arm_replay_runs_v1"
  ADD COLUMN IF NOT EXISTS "context_identity" TEXT NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS "idx_l4_opb_arm_replay_runs_v1_context_finished"
  ON "learning"."l4_opb_arm_replay_runs_v1" ("business_date", "context_identity", "finished_at");
