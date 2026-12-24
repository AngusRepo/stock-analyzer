-- Paired with worker/domain-migrations/learning/0085_l4_opb_arm_replay_v3.sql
-- L4 OPB v3 execution-aware arm replay ledger (session pieces, O4).
CREATE SEQUENCE IF NOT EXISTS "learning"."l4_opb_arm_replay_v3_legacy_rowid_seq";

CREATE TABLE IF NOT EXISTS "learning"."l4_opb_arm_replay_v3" (
  "context_identity" TEXT NOT NULL,
  "signal_date" TEXT NOT NULL,
  "arm_digest" TEXT NOT NULL,
  "session_offset" BIGINT NOT NULL,
  "arm_id" TEXT NOT NULL,
  "schema_version" TEXT NOT NULL,
  "reward_semantic" TEXT NOT NULL,
  "row_kind" TEXT NOT NULL,
  "status" TEXT NOT NULL,
  "known_date" TEXT NOT NULL,
  "arm_piece" DOUBLE PRECISION NOT NULL,
  "base_piece" DOUBLE PRECISION NOT NULL,
  "market_piece" DOUBLE PRECISION NOT NULL,
  "arm_exposure" DOUBLE PRECISION NOT NULL,
  "base_exposure" DOUBLE PRECISION NOT NULL,
  "arm_exec_exposure" DOUBLE PRECISION NOT NULL,
  "base_exec_exposure" DOUBLE PRECISION NOT NULL,
  "exit_window" BIGINT NOT NULL,
  "exec_identical" BIGINT NOT NULL,
  "delta" DOUBLE PRECISION NOT NULL,
  "effective_digest" TEXT NOT NULL,
  "weights_json" TEXT NOT NULL,
  "current_json" TEXT NOT NULL,
  "execution_json" TEXT NOT NULL,
  "bars_digest" TEXT NOT NULL,
  "gate_params_digest" TEXT NOT NULL,
  "gate_source_digest" TEXT NOT NULL,
  "exit_params_digest" TEXT NOT NULL,
  "exit_source_digest" TEXT NOT NULL,
  "params_source" TEXT NOT NULL,
  "score_source" TEXT NOT NULL,
  "snapshot_id" TEXT NOT NULL,
  "plan_id" TEXT NOT NULL,
  "replay_plan_id" TEXT NOT NULL,
  "consistency" TEXT NOT NULL,
  "payload_checksum" TEXT NOT NULL,
  "materialized_at" TEXT NOT NULL,
  "legacy_rowid" BIGINT NOT NULL DEFAULT nextval('"learning"."l4_opb_arm_replay_v3_legacy_rowid_seq"'),
  CONSTRAINT "l4_opb_arm_replay_v3_arm_piece_not_nan" CHECK ("arm_piece" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_base_piece_not_nan" CHECK ("base_piece" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_market_piece_not_nan" CHECK ("market_piece" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_arm_exposure_not_nan" CHECK ("arm_exposure" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_base_exposure_not_nan" CHECK ("base_exposure" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_arm_exec_exposure_not_nan" CHECK ("arm_exec_exposure" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_base_exec_exposure_not_nan" CHECK ("base_exec_exposure" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_delta_not_nan" CHECK ("delta" <> 'NaN'::float8),
  CONSTRAINT "l4_opb_arm_replay_v3_pkey" PRIMARY KEY ("context_identity", "signal_date", "arm_digest", "session_offset"),
  CONSTRAINT "l4_opb_arm_replay_v3_chk1" CHECK (length(context_identity)=64),
  CONSTRAINT "l4_opb_arm_replay_v3_chk2" CHECK (length(arm_digest)=64),
  CONSTRAINT "l4_opb_arm_replay_v3_chk3" CHECK (session_offset BETWEEN 1 AND 20),
  CONSTRAINT "l4_opb_arm_replay_v3_chk4" CHECK (schema_version='l4-opb-arm-replay-v3'),
  CONSTRAINT "l4_opb_arm_replay_v3_chk5" CHECK (reward_semantic='execution_aware_exposure_normalized_market_neutral_daily_v1'),
  CONSTRAINT "l4_opb_arm_replay_v3_chk6" CHECK (row_kind IN ('live_context','counterfactual_inert','cutover_warm_start')),
  CONSTRAINT "l4_opb_arm_replay_v3_chk7" CHECK (status IN ('complete','no_exposure','inert','solve_failed','exec_unavailable')),
  CONSTRAINT "l4_opb_arm_replay_v3_chk8" CHECK (known_date>signal_date),
  CONSTRAINT "l4_opb_arm_replay_v3_chk9" CHECK (arm_exposure>=0),
  CONSTRAINT "l4_opb_arm_replay_v3_chk10" CHECK (base_exposure>=0),
  CONSTRAINT "l4_opb_arm_replay_v3_chk11" CHECK (arm_exec_exposure>=0),
  CONSTRAINT "l4_opb_arm_replay_v3_chk12" CHECK (base_exec_exposure>=0),
  CONSTRAINT "l4_opb_arm_replay_v3_chk13" CHECK (exit_window BETWEEN 1 AND 20),
  CONSTRAINT "l4_opb_arm_replay_v3_chk14" CHECK (exec_identical IN (0,1)),
  CONSTRAINT "l4_opb_arm_replay_v3_chk15" CHECK (length(effective_digest)=64),
  CONSTRAINT "l4_opb_arm_replay_v3_chk16" CHECK (params_source IN ('worker_daily_snapshot','booking_time_kv')),
  CONSTRAINT "l4_opb_arm_replay_v3_chk17" CHECK (score_source IN ('serving','fold_oof')),
  CONSTRAINT "l4_opb_arm_replay_v3_chk18" CHECK (length(payload_checksum)=64),
  CONSTRAINT "l4_opb_arm_replay_v3_chk19" CHECK (session_offset <= exit_window)
);

ALTER SEQUENCE "learning"."l4_opb_arm_replay_v3_legacy_rowid_seq"
  OWNED BY "learning"."l4_opb_arm_replay_v3"."legacy_rowid";

CREATE UNIQUE INDEX IF NOT EXISTS "l4_opb_arm_replay_v3_legacy_rowid_uidx"
  ON "learning"."l4_opb_arm_replay_v3" ("legacy_rowid");

CREATE INDEX IF NOT EXISTS "idx_l4_opb_arm_replay_v3_known"
  ON "learning"."l4_opb_arm_replay_v3" ("context_identity", "known_date");

CREATE INDEX IF NOT EXISTS "idx_l4_opb_arm_replay_v3_signal_date"
  ON "learning"."l4_opb_arm_replay_v3" ("signal_date", "context_identity");

-- Trigger: learning.l4_opb_arm_replay_v3.l4_opb_arm_replay_v3_no_update (BEFORE UPDATE)
CREATE OR REPLACE FUNCTION "learning"."trgfn_l4_opb_arm_replay_v3_no_update"()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = learning, pg_temp
AS $trg$
BEGIN
  RAISE EXCEPTION USING ERRCODE = 'P0001', MESSAGE = 'l4_opb_arm_replay_v3_immutable';
  RETURN NEW;
END;
$trg$;

DROP TRIGGER IF EXISTS "l4_opb_arm_replay_v3_no_update" ON "learning"."l4_opb_arm_replay_v3";
CREATE TRIGGER "l4_opb_arm_replay_v3_no_update"
  BEFORE UPDATE ON "learning"."l4_opb_arm_replay_v3"
  FOR EACH ROW
  EXECUTE FUNCTION "learning"."trgfn_l4_opb_arm_replay_v3_no_update"();
