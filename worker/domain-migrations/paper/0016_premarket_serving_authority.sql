-- Card #200 Phase A (learning-write-failure-plan-continuity): paper migration 0016.
-- Authoritative premarket serving tables on Paper D1 so daily trading publication
-- does not depend on Learning D1 writes or reads (Wei AQ-1 Option A', AQ-3).
-- PostgreSQL-compatible DDL: no WITHOUT ROWID, STRICT, AUTOINCREMENT, or SQLite-only pragmas.

CREATE TABLE IF NOT EXISTS allocation_context_manifests_v1 (
  snapshot_id TEXT PRIMARY KEY,
  signal_date TEXT NOT NULL,
  source_run_id TEXT NOT NULL,
  snapshot_kind TEXT NOT NULL CHECK(snapshot_kind = 'allocation_context'),
  manifest_checksum TEXT NOT NULL,
  cold_locator TEXT NOT NULL,
  payload_bytes INTEGER NOT NULL CHECK(payload_bytes > 0),
  part_count INTEGER NOT NULL CHECK(part_count > 0),
  prospective INTEGER NOT NULL CHECK(prospective IN (0, 1)),
  frozen_at TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_allocation_context_manifests_signal_date
  ON allocation_context_manifests_v1(signal_date, source_run_id);

CREATE TABLE IF NOT EXISTS premarket_serving_predictions_v1 (
  prediction_date TEXT NOT NULL,
  stock_id INTEGER NOT NULL,
  producer_run_id TEXT NOT NULL,
  model_name TEXT NOT NULL DEFAULT 'ensemble',
  entry_price REAL,
  stop_loss REAL,
  target1 REAL,
  target2 REAL,
  forecast_data TEXT NOT NULL,
  execution_checksum TEXT,
  generated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (prediction_date, stock_id)
);

CREATE INDEX IF NOT EXISTS idx_premarket_serving_predictions_run
  ON premarket_serving_predictions_v1(prediction_date, producer_run_id, stock_id);

CREATE INDEX IF NOT EXISTS idx_premarket_serving_predictions_exec
  ON premarket_serving_predictions_v1(prediction_date, execution_checksum, stock_id);
