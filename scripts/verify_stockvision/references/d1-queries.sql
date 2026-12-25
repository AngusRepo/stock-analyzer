-- Pre-approved read-only D1 queries for scripts/verify_stockvision/readback.py (#630 D2 #5, #206 #9).
-- Every query MUST be preceded by `EXPLAIN QUERY PLAN` at runtime and MUST NOT contain `SCAN`.
-- All five queries below are verified against worker/domain-schemas/{learning,paper,ops}.sql.

-- name: learning_route_calibration_latest
-- db: stockvision-learning-db
-- check: d1
-- expected_explain: SEARCH strategy_route_calibration_runs_v1 USING INDEX idx_strategy_route_calibration_runs_v1_date (as_of_date>?)
SELECT run_id, as_of_date, status, candidate_route_version, created_at
FROM strategy_route_calibration_runs_v1
WHERE as_of_date >= '2000-01-01'
ORDER BY as_of_date DESC
LIMIT 1;

-- name: paper_daily_snapshot_latest
-- db: stockvision-paper-db
-- check: d1
-- expected_explain: SEARCH paper_daily_snapshots USING INDEX idx_paper_snapshots (account_id=? AND date>?)
SELECT account_id, date, total_value, cash, pnl_pct
FROM paper_daily_snapshots
WHERE account_id = 1 AND date >= '2000-01-01'
ORDER BY date DESC
LIMIT 1;

-- name: ops_screener_funnel_latest
-- db: stockvision-ops-db
-- check: d1
-- expected_explain: SEARCH screener_funnel_runs USING INDEX idx_screener_funnel_runs_date (date>?)
SELECT run_id, date, status, created_at
FROM screener_funnel_runs
WHERE date >= '2000-01-01'
ORDER BY date DESC, created_at DESC
LIMIT 1;

-- name: ops_pipeline_execution_status
-- db: stockvision-ops-db
-- check: ensemble_coverage
-- expected_explain: SEARCH pipeline_stage_runs USING INDEX sqlite_autoindex_pipeline_stage_runs_1 (business_date=? AND stage=?)
SELECT status, last_error
FROM pipeline_stage_runs
WHERE business_date = '{{target_date}}' AND stage = 'pipeline_execution'
LIMIT 1;

-- name: learning_predictions_model_counts
-- db: stockvision-learning-db
-- check: ensemble_coverage
-- expected_explain: SEARCH predictions USING COVERING INDEX idx_pred_date_model_stock (prediction_date=?)
SELECT model_name, COUNT(*) AS row_count
FROM predictions
WHERE prediction_date = '{{target_date}}'
GROUP BY model_name;
