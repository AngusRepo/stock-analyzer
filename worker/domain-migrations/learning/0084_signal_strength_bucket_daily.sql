-- Board #221 (OBS-SIGBUCKET): daily signal strength bucket summary for R33 ensemble predictions.
-- Uses CREATE TABLE IF NOT EXISTS only (no DROP+CREATE).
CREATE TABLE IF NOT EXISTS signal_strength_bucket_daily_v1 (
  prediction_date TEXT NOT NULL,
  bucket_scheme   TEXT NOT NULL,
  bucket          TEXT NOT NULL,
  n_rows          INTEGER NOT NULL,
  n_matured       INTEGER NOT NULL,
  sum_ehat_over_cost REAL,
  sum_net_return  REAL,
  sum_net_return_sq REAL,
  sum_excess_return REAL,
  sum_excess_return_sq REAL,
  day_rows        INTEGER NOT NULL,
  round_trip_cost REAL,
  label_schema_version TEXT,
  computed_at     TEXT NOT NULL,
  PRIMARY KEY (prediction_date, bucket_scheme, bucket)
);
