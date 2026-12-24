-- L4 OPB v3 execution-aware arm replay ledger (session pieces, O4). Research
-- evidence only: the formal plan reads it (known_date <= signal_date) to choose
-- an arm; it never writes Paper accounts or targets. Additive; insert-or-verify.
--
-- One row per (context, signal day, arm, session of the PIT exit window 1..H,
-- where H = PIT exit.swingMaxHoldSessions + 1, bounded by 20). Each session
-- replays the Worker TS entry gate and intraday minute-by-minute exit rules
-- (E1-E5, E7) on shioaji-research minute kbars, with own-book tranche re-solves
-- on s_2..s_H and terminal mark (including sell_cost) on s_H.
-- delta remains planned-exposure normalized: arm_piece * base_exposure /
-- arm_exposure - base_piece, preserving unfilled / early-exit cash drag.
-- exec_identical=1 only when both the S-day book and cumulative execution path
-- through session_offset match base.
CREATE TABLE IF NOT EXISTS l4_opb_arm_replay_v3 (
  context_identity TEXT NOT NULL CHECK(length(context_identity)=64),
  signal_date TEXT NOT NULL,
  arm_digest TEXT NOT NULL CHECK(length(arm_digest)=64),
  session_offset INTEGER NOT NULL CHECK(session_offset BETWEEN 1 AND 20),
  arm_id TEXT NOT NULL,
  schema_version TEXT NOT NULL CHECK(schema_version='l4-opb-arm-replay-v3'),
  reward_semantic TEXT NOT NULL CHECK(reward_semantic='execution_aware_exposure_normalized_market_neutral_daily_v1'),
  row_kind TEXT NOT NULL CHECK(row_kind IN ('live_context','counterfactual_inert','cutover_warm_start')),
  status TEXT NOT NULL CHECK(status IN ('complete','no_exposure','inert','solve_failed','exec_unavailable')),
  known_date TEXT NOT NULL CHECK(known_date>signal_date),
  arm_piece REAL NOT NULL,
  base_piece REAL NOT NULL,
  market_piece REAL NOT NULL,
  arm_exposure REAL NOT NULL CHECK(arm_exposure>=0),
  base_exposure REAL NOT NULL CHECK(base_exposure>=0),
  arm_exec_exposure REAL NOT NULL CHECK(arm_exec_exposure>=0),
  base_exec_exposure REAL NOT NULL CHECK(base_exec_exposure>=0),
  exit_window INTEGER NOT NULL CHECK(exit_window BETWEEN 1 AND 20),
  exec_identical INTEGER NOT NULL CHECK(exec_identical IN (0,1)),
  delta REAL NOT NULL,
  effective_digest TEXT NOT NULL CHECK(length(effective_digest)=64),
  weights_json TEXT NOT NULL,
  current_json TEXT NOT NULL,
  execution_json TEXT NOT NULL,
  bars_digest TEXT NOT NULL,
  gate_params_digest TEXT NOT NULL,
  gate_source_digest TEXT NOT NULL,
  exit_params_digest TEXT NOT NULL,
  exit_source_digest TEXT NOT NULL,
  params_source TEXT NOT NULL CHECK(params_source IN ('worker_daily_snapshot','booking_time_kv')),
  score_source TEXT NOT NULL CHECK(score_source IN ('serving','fold_oof')),
  snapshot_id TEXT NOT NULL,
  plan_id TEXT NOT NULL,
  replay_plan_id TEXT NOT NULL,
  consistency TEXT NOT NULL,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum)=64),
  materialized_at TEXT NOT NULL,
  CHECK(session_offset <= exit_window),
  PRIMARY KEY(context_identity, signal_date, arm_digest, session_offset)
);
CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_v3_known
  ON l4_opb_arm_replay_v3(context_identity, known_date);
CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_v3_signal_date
  ON l4_opb_arm_replay_v3(signal_date, context_identity);
CREATE TRIGGER IF NOT EXISTS l4_opb_arm_replay_v3_no_update
BEFORE UPDATE ON l4_opb_arm_replay_v3
BEGIN SELECT RAISE(ABORT,'l4_opb_arm_replay_v3_immutable'); END;
