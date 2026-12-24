-- Daily point-in-time snapshot of effective paper execution parameters (gate + exit)
-- for OPB v3 execution-aware replay (board#765). Written once per trade_date on the
-- first intraday tick via insert-or-verify; immutable after creation.
CREATE TABLE IF NOT EXISTS paper_execution_params_daily_v1 (
  trade_date TEXT PRIMARY KEY,
  schema_version TEXT NOT NULL CHECK(schema_version='paper-execution-params-daily-v1'),
  gate_params_json TEXT NOT NULL,
  exit_params_json TEXT NOT NULL,
  gate_params_digest TEXT NOT NULL CHECK(length(gate_params_digest)=64),
  gate_source_digest TEXT NOT NULL CHECK(length(gate_source_digest)=64),
  exit_params_digest TEXT NOT NULL CHECK(length(exit_params_digest)=64),
  exit_source_digest TEXT NOT NULL CHECK(length(exit_source_digest)=64),
  raw_config_json TEXT NOT NULL,
  risk_params_json TEXT NOT NULL,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum)=64),
  recorded_at TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS paper_execution_params_daily_v1_no_update
BEFORE UPDATE ON paper_execution_params_daily_v1
BEGIN SELECT RAISE(ABORT,'paper_execution_params_daily_v1_immutable'); END;
