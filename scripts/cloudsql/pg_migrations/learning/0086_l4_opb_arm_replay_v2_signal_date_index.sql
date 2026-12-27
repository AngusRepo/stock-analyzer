-- pg-migrate: kind=additive
-- pg-migrate: tx=on
-- Paired with worker/domain-migrations/learning/0086_l4_opb_arm_replay_v2_signal_date_index.sql
-- Additive ASC index for benchmark/diagnostic latest-context lookup on learning.l4_opb_arm_replay_v2
CREATE INDEX IF NOT EXISTS "idx_l4_opb_arm_replay_v2_signal_date"
  ON "learning"."l4_opb_arm_replay_v2" ("signal_date", "context_identity");
