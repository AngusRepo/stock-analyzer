-- Legacy snapshot (above sync marker) plus objects synced from domain-migrations/learning. Sync-block objects: run `node scripts/build-domain-schemas.mjs` after migrations; legacy-section drift: move object into sync block or add to domain-schema-known-drift.json with reason and followup.
CREATE TABLE IF NOT EXISTS predictions (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id           INTEGER NOT NULL,
  model_name         TEXT NOT NULL,
  generated_at       TEXT NOT NULL DEFAULT (datetime('now')),
  prediction_date    TEXT,
  horizon            INTEGER DEFAULT 30,
  rmse               REAL, mape REAL, direction_accuracy REAL,
  best_model         INTEGER DEFAULT 0,
  forecast_data      TEXT,
  entry_price        REAL, stop_loss REAL,
  target1            REAL, target2 REAL,
  trade_signal       TEXT DEFAULT 'hold' CHECK(trade_signal IN ('buy','sell','hold')),

  predicted_direction TEXT,
  predicted_price     REAL,
  actual_direction    TEXT,
  actual_price        REAL,
  direction_correct   INTEGER,
  price_error_pct     REAL,
  verified_at         TEXT,

  market_risk_level   TEXT,
  market_risk_score   INTEGER,

  feature_version     TEXT,

  actual_return_pct   REAL,
  trade_outcome       TEXT,
  trade_pnl_pct       REAL,
  trade_pnl_r         REAL,
  max_favorable_pct   REAL,
  max_adverse_pct     REAL,
  verification_label_schema_version TEXT,
  verification_label_entry_price REAL,
  verification_label_end_date TEXT,
  verification_label_known_date TEXT,
  created_at         TEXT NOT NULL DEFAULT (datetime('now')),
  signal_raw         TEXT
);

CREATE INDEX IF NOT EXISTS idx_pred_stock    ON predictions(stock_id, model_name);

-- L-2: totals of archived predictions rows, written with each exact delete (migration 0073).
CREATE TABLE IF NOT EXISTS prediction_cold_stats_v1 (
  stock_id INTEGER NOT NULL,
  model_name TEXT NOT NULL,
  d_total INTEGER NOT NULL DEFAULT 0,
  d_correct INTEGER NOT NULL DEFAULT 0,
  d_err_sum REAL,
  d_err_n INTEGER NOT NULL DEFAULT 0,
  d_low_total INTEGER NOT NULL DEFAULT 0,
  d_low_correct INTEGER NOT NULL DEFAULT 0,
  d_high_total INTEGER NOT NULL DEFAULT 0,
  d_high_correct INTEGER NOT NULL DEFAULT 0,
  d_win_sum REAL,
  d_win_n INTEGER NOT NULL DEFAULT 0,
  d_loss_sum REAL,
  d_loss_n INTEGER NOT NULL DEFAULT 0,
  d_pnl_sum REAL,
  d_pnl_n INTEGER NOT NULL DEFAULT 0,
  d_r_sum REAL,
  d_r_n INTEGER NOT NULL DEFAULT 0,
  d_gross_profit REAL,
  d_gross_loss REAL,
  d_hit_target INTEGER NOT NULL DEFAULT 0,
  d_hit_stop INTEGER NOT NULL DEFAULT 0,
  t_total INTEGER NOT NULL DEFAULT 0,
  t_wins INTEGER NOT NULL DEFAULT 0,
  t_losses INTEGER NOT NULL DEFAULT 0,
  t_pnl_sum REAL,
  t_win_sum REAL,
  t_loss_sum REAL,
  t_max REAL,
  t_min REAL,
  t_gross_profit REAL,
  t_gross_loss REAL,
  t_r_sum REAL,
  t_r_n INTEGER NOT NULL DEFAULT 0,
  t_hit_t1 INTEGER NOT NULL DEFAULT 0,
  t_hit_t2 INTEGER NOT NULL DEFAULT 0,
  t_hit_stop INTEGER NOT NULL DEFAULT 0,
  t_expired INTEGER NOT NULL DEFAULT 0,
  t_mfe_sum REAL,
  t_mfe_n INTEGER NOT NULL DEFAULT 0,
  t_mae_sum REAL,
  t_mae_n INTEGER NOT NULL DEFAULT 0,
  label_v4_violations INTEGER NOT NULL DEFAULT 0,
  archived_rows INTEGER NOT NULL DEFAULT 0 CHECK(archived_rows >= 0),
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(stock_id, model_name)
);

CREATE INDEX IF NOT EXISTS idx_pred_verify   ON predictions(stock_id, verified_at);

CREATE INDEX IF NOT EXISTS idx_pred_unverify ON predictions(stock_id, direction_correct) WHERE direction_correct IS NULL;

CREATE TABLE IF NOT EXISTS s12_replay_trade_outcomes (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  symbol                TEXT NOT NULL,
  market                TEXT,
  signal_date           TEXT,
  trade_date            TEXT NOT NULL,
  assessment_state      TEXT,
  setup_id              TEXT,
  entry_ms              INTEGER,
  exit_ms               INTEGER,
  entry_price           REAL,
  stop_price            REAL,
  target1_price         REAL,
  target2_price         REAL,
  target3_price         REAL,
  exit_price            REAL,
  pnl_pct               REAL,
  trade_pnl_r           REAL,
  max_favorable_pct     REAL,
  max_adverse_pct       REAL,
  bars_to_exit          INTEGER,
  exit_reason           TEXT,
  sample_eligible       INTEGER NOT NULL DEFAULT 0,
  source                TEXT NOT NULL DEFAULT 's12_intraday_structure_replay_v1',
  detail_json           TEXT,
  created_at            TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(symbol, trade_date, setup_id)
);

CREATE INDEX IF NOT EXISTS idx_s12_replay_trade_outcomes_date
  ON s12_replay_trade_outcomes(trade_date DESC, sample_eligible, symbol);

CREATE INDEX IF NOT EXISTS idx_s12_replay_trade_outcomes_signal_date
  ON s12_replay_trade_outcomes(signal_date DESC, sample_eligible, symbol);

CREATE UNIQUE INDEX IF NOT EXISTS idx_s12_replay_trade_outcomes_signal_setup_v2
  ON s12_replay_trade_outcomes(symbol, signal_date, setup_id)
  WHERE signal_date IS NOT NULL;

CREATE TABLE IF NOT EXISTS s12_structure_snapshots (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  trade_date            TEXT NOT NULL,
  symbol                TEXT NOT NULL,
  source                TEXT NOT NULL DEFAULT 's12_intraday_structure_v1',
  side                  TEXT,
  state                 TEXT,
  ready                 INTEGER NOT NULL DEFAULT 0,
  invalidated           INTEGER NOT NULL DEFAULT 0,
  setup_id              TEXT,
  entry_price           REAL,
  chase_ceiling         REAL,
  structure_stop        REAL,
  target1_price         REAL,
  target2_price         REAL,
  target3_price         REAL,
  target4_price         REAL,
  demand_zone_low       REAL,
  demand_zone_high      REAL,
  supply_zone_low       REAL,
  supply_zone_high      REAL,
  detail                TEXT,
  entry_context_json    TEXT,
  exit_plan_json        TEXT,
  raw_json              TEXT,
  pending_run_id        TEXT,
  created_at            TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at            TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(trade_date, symbol, source)
);

CREATE INDEX IF NOT EXISTS idx_s12_structure_snapshots_date_symbol
  ON s12_structure_snapshots(trade_date DESC, symbol);

CREATE TABLE IF NOT EXISTS s12_tw_calibration_runs (
  run_id               TEXT PRIMARY KEY,
  run_date             TEXT NOT NULL,
  cadence              TEXT NOT NULL,
  status               TEXT NOT NULL,
  scopes_seen          INTEGER NOT NULL DEFAULT 0,
  artifacts_written    INTEGER NOT NULL DEFAULT 0,
  summary_json         TEXT NOT NULL,
  created_at           TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS s12_tw_calibration_artifacts (
  artifact_id          TEXT PRIMARY KEY,
  run_id               TEXT NOT NULL,
  status               TEXT NOT NULL,
  cadence              TEXT NOT NULL,
  market_segment       TEXT NOT NULL,
  entry_cohort        TEXT NOT NULL DEFAULT 'legacy_mixed',
  alpha_bucket         TEXT,
  entry_time_bucket    TEXT,
  policy_json          TEXT NOT NULL,
  exit_json            TEXT NOT NULL,
  validation_start     TEXT NOT NULL,
  validation_end       TEXT NOT NULL,
  sample_count         INTEGER NOT NULL,
  date_count           INTEGER NOT NULL,
  metrics_json         TEXT NOT NULL,
  created_at           TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  approved_at          TEXT,
  superseded_at        TEXT
);

CREATE INDEX IF NOT EXISTS idx_s12_tw_calibration_active
  ON s12_tw_calibration_artifacts(
    status,
    superseded_at,
    market_segment,
    alpha_bucket,
    entry_time_bucket,
    approved_at DESC
  );

CREATE TABLE IF NOT EXISTS state_space_shadow_results (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  run_date TEXT NOT NULL,
  run_id TEXT NOT NULL DEFAULT '',
  source TEXT NOT NULL DEFAULT 'modal_state_space_shadow',
  model_name TEXT NOT NULL,
  symbol TEXT NOT NULL,
  stock_id INTEGER,
  horizon INTEGER,
  forecast_pct REAL,
  up_prob REAL,
  confidence REAL,
  direction TEXT,
  model_version TEXT,
  n_used INTEGER,
  degraded INTEGER NOT NULL DEFAULT 0,
  fallback_reason TEXT,
  error TEXT,
  diagnostics_json TEXT,
  overlay_json TEXT NOT NULL,
  callback_json TEXT,
  function_call_id TEXT,
  elapsed_s REAL,
  created_at TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(run_date, run_id, model_name, symbol)
);

CREATE INDEX IF NOT EXISTS idx_state_space_shadow_run
  ON state_space_shadow_results(run_date, run_id);

CREATE INDEX IF NOT EXISTS idx_state_space_shadow_model_symbol
  ON state_space_shadow_results(model_name, symbol, run_date);

CREATE INDEX IF NOT EXISTS idx_state_space_shadow_errors
  ON state_space_shadow_results(run_date, model_name, error, fallback_reason);

CREATE TABLE IF NOT EXISTS model_accuracy (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id     INTEGER NOT NULL,
  model_name   TEXT NOT NULL,
  period       TEXT NOT NULL DEFAULT 'all',
  total_count  INTEGER NOT NULL DEFAULT 0,
  correct_count INTEGER NOT NULL DEFAULT 0,
  accuracy     REAL NOT NULL DEFAULT 0.5,
  avg_price_error REAL,
  last_updated TEXT NOT NULL DEFAULT (datetime('now')),

  accuracy_in_low_risk    REAL,
  accuracy_in_high_risk   REAL,
  count_low_risk          INTEGER DEFAULT 0,
  count_high_risk         INTEGER DEFAULT 0,

  avg_win_pct       REAL,
  avg_loss_pct      REAL,
  profit_factor     REAL,
  avg_trade_pnl     REAL,
  avg_trade_pnl_r   REAL,
  hit_target_rate   REAL,
  hit_stop_rate     REAL,
  expectancy        REAL,
  UNIQUE(stock_id, model_name, period)
);

CREATE INDEX IF NOT EXISTS idx_model_acc ON model_accuracy(stock_id, model_name);

CREATE TABLE IF NOT EXISTS stock_memories (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id   INTEGER NOT NULL,
  memory_type TEXT NOT NULL,
  content    TEXT NOT NULL,
  confidence REAL DEFAULT 0.5,
  sample_count INTEGER DEFAULT 1,
  created_at TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_memories_stock ON stock_memories(stock_id, memory_type);

CREATE TABLE IF NOT EXISTS trade_performance (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id     INTEGER NOT NULL,
  model_name   TEXT NOT NULL,
  period       TEXT NOT NULL DEFAULT 'all',

  total_trades    INTEGER DEFAULT 0,
  win_trades      INTEGER DEFAULT 0,
  loss_trades     INTEGER DEFAULT 0,

  total_pnl_pct   REAL,
  avg_win_pct     REAL,
  avg_loss_pct    REAL,
  max_win_pct     REAL,
  max_loss_pct    REAL,
  profit_factor   REAL,
  expectancy      REAL,

  avg_pnl_r       REAL,

  hit_target1_count INTEGER DEFAULT 0,
  hit_target2_count INTEGER DEFAULT 0,
  hit_stop_count    INTEGER DEFAULT 0,
  expired_count     INTEGER DEFAULT 0,

  avg_mfe         REAL,
  avg_mae         REAL,
  last_updated    TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, model_name, period)
);

CREATE INDEX IF NOT EXISTS idx_trade_perf ON trade_performance(stock_id, model_name);

CREATE TABLE IF NOT EXISTS strategy_route_backfill_eligibility_v1 (
  signal_date TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  route_version TEXT,
  affinity_version TEXT,
  status TEXT NOT NULL CHECK(status IN ('eligible', 'unavailable', 'pending_maturity')),
  reference_rows INTEGER NOT NULL,
  mature_label_rows INTEGER NOT NULL,
  matrix_rows INTEGER NOT NULL,
  evaluable_matrix_rows INTEGER NOT NULL,
  matched_matrix_rows INTEGER NOT NULL DEFAULT 0,
  threshold_margin_rows INTEGER NOT NULL,
  challenger_affinity_rows INTEGER NOT NULL,
  challenger_route_rows INTEGER NOT NULL,
  blocker_json TEXT NOT NULL,
  audited_as_of_date TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, producer_run_id)
);

CREATE INDEX IF NOT EXISTS idx_strategy_route_backfill_eligibility_v1_status
  ON strategy_route_backfill_eligibility_v1(status, signal_date);

CREATE INDEX IF NOT EXISTS idx_strategy_route_backfill_eligibility_v1_semantic
  ON strategy_route_backfill_eligibility_v1(
    route_version,
    affinity_version,
    status,
    signal_date
  );

CREATE TABLE IF NOT EXISTS dataset_snapshots (
  snapshot_id     TEXT PRIMARY KEY,
  kind            TEXT NOT NULL,
  business_date   TEXT NOT NULL,
  market_segment  TEXT,
  schema_version  TEXT NOT NULL,
  row_count       INTEGER NOT NULL DEFAULT 0,
  checksum        TEXT NOT NULL,
  primary_store   TEXT NOT NULL CHECK(primary_store IN ('d1','gcs','r2')),
  access_tier     TEXT NOT NULL CHECK(access_tier IN ('serving','compute','report','preview','archive')),
  gcs_uri         TEXT,
  r2_key          TEXT,
  producer_run_id TEXT NOT NULL,
  status          TEXT NOT NULL DEFAULT 'ready' CHECK(status IN ('pending','ready','failed','expired')),
  metadata_json   TEXT,
  created_at      TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at      TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dataset_snapshots_kind_date
  ON dataset_snapshots(kind, business_date DESC, status);

CREATE INDEX IF NOT EXISTS idx_dataset_snapshots_access_date
  ON dataset_snapshots(access_tier, business_date DESC, primary_store);

CREATE INDEX IF NOT EXISTS idx_dataset_snapshots_run
  ON dataset_snapshots(producer_run_id, kind);

CREATE TABLE IF NOT EXISTS model_artifact_registry (
  artifact_id                 TEXT NOT NULL PRIMARY KEY CHECK(length(trim(artifact_id)) > 0),
  model_name                  TEXT NOT NULL,
  version                     TEXT NOT NULL,
  candidate_type              TEXT NOT NULL CHECK(candidate_type IN ('monthly_release','weekly_drift','oof_full_fit_release','manual_hotfix','model_family_shadow','research_benchmark','timesfm_l175_l2_feature_release','l4_alpha_ev_refresh','allocator_ev_fusion_refresh','opb_arm_prior_refresh','unknown')),
  state                       TEXT NOT NULL CHECK(state IN (
    'registered',
    'registration_failed',
    'offline_failed',
    'offline_passed_weak',
    'offline_passed',
    'offline_strong_pass',
    'candidate_selected',
    'shadowing',
    'live_gate_passed',
    'approval_required',
    'approved',
    'production',
    'rejected',
    'archived'
  )),
  artifact_path               TEXT,
  metadata_path               TEXT,
  training_run_id             TEXT,
  training_manifest_path      TEXT,
  trained_from_snapshot       TEXT,
  evaluation_baseline_version TEXT,
  final_compared_to           TEXT,
  feature_policy_version      TEXT,
  checksum                    TEXT,
  source_run_date             TEXT,
  is_monthly                  INTEGER NOT NULL DEFAULT 0,
  offline_gate_status         TEXT NOT NULL DEFAULT 'not_evaluated',
  offline_gate_decision       TEXT NOT NULL DEFAULT 'PENDING',
  offline_gate_failed_gates   TEXT NOT NULL DEFAULT '[]',
  offline_evidence_json       TEXT NOT NULL DEFAULT '{}',
  live_gate_status            TEXT NOT NULL DEFAULT 'not_started',
  live_evidence_json          TEXT NOT NULL DEFAULT '{}',
  promotion_decision          TEXT NOT NULL DEFAULT 'not_evaluated',
  approval_state              TEXT NOT NULL DEFAULT 'not_required',
  created_at                  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at                  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_model_artifact_registry_model_state
  ON model_artifact_registry(model_name, state, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_model_artifact_registry_candidate_type
  ON model_artifact_registry(candidate_type, state, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_model_artifact_registry_run
  ON model_artifact_registry(training_run_id, source_run_date);

CREATE INDEX IF NOT EXISTS idx_model_artifact_registry_identity_v3
  ON model_artifact_registry(model_name, version, candidate_type, updated_at DESC);

CREATE TABLE IF NOT EXISTS model_champion_history (
  event_id       TEXT PRIMARY KEY,
  model_name     TEXT NOT NULL,
  version        TEXT NOT NULL,
  artifact_id    TEXT,
  effective_at   TEXT NOT NULL,
  retired_at     TEXT,
  source         TEXT NOT NULL CHECK(source = 'model_champion_history'),
  evidence_grade TEXT NOT NULL CHECK(evidence_grade IN ('exact','bounded','unknown')),
  evidence_json  TEXT NOT NULL DEFAULT '{}',
  created_at     TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(model_name, version, effective_at)
);

CREATE INDEX IF NOT EXISTS idx_model_champion_history_asof
  ON model_champion_history(model_name, effective_at, retired_at);

CREATE TABLE IF NOT EXISTS model_champion_pointers (
  model_name                  TEXT PRIMARY KEY,
  champion_version            TEXT NOT NULL,
  champion_artifact_id        TEXT,
  rollback_version            TEXT,
  rollback_artifact_id        TEXT,
  promoted_at                 TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  promotion_reason            TEXT,
  promotion_evidence_json     TEXT NOT NULL DEFAULT '{}',
  updated_at                  TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_model_champion_pointers_updated
  ON model_champion_pointers(updated_at DESC);

CREATE TABLE IF NOT EXISTS active8_ensemble_artifacts_v1 (
  artifact_id TEXT PRIMARY KEY CHECK(length(trim(artifact_id)) > 0),
  cohort_id TEXT NOT NULL CHECK(length(trim(cohort_id)) > 0),
  training_run_id TEXT NOT NULL CHECK(length(trim(training_run_id)) > 0),
  knowledge_cutoff_date TEXT NOT NULL CHECK(length(knowledge_cutoff_date) = 10),
  schema_version TEXT NOT NULL CHECK(schema_version = 'active8-oof-ensemble-serving-artifact-v1'),
  payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
  payload_checksum TEXT NOT NULL UNIQUE CHECK(length(payload_checksum) = 64),
  base_artifact_set_checksum TEXT NOT NULL CHECK(length(base_artifact_set_checksum) = 64),
  validation_decision TEXT NOT NULL CHECK(validation_decision IN ('PASS','FAIL')),
  validation_json TEXT NOT NULL CHECK(json_valid(validation_json)),
  archive_uri TEXT NOT NULL CHECK(length(trim(archive_uri)) > 0),
  state TEXT NOT NULL CHECK(state IN ('candidate','production','rejected','archived')),
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect IN (0,1)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK((state = 'production' AND production_effect = 1) OR (state != 'production' AND production_effect = 0))
);

CREATE INDEX IF NOT EXISTS idx_active8_ensemble_artifacts_state
  ON active8_ensemble_artifacts_v1(state, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_active8_ensemble_artifacts_run
  ON active8_ensemble_artifacts_v1(training_run_id, knowledge_cutoff_date DESC);

-- 0072: a cohort may hold more than one R33 object (same-cohort recalibration).
CREATE INDEX IF NOT EXISTS idx_active8_ensemble_artifacts_cohort
  ON active8_ensemble_artifacts_v1(cohort_id, created_at);

CREATE TABLE IF NOT EXISTS active8_ensemble_validation_attempts_v1 (
  attempt_id TEXT PRIMARY KEY CHECK(length(trim(attempt_id)) > 0),
  cohort_id TEXT NOT NULL CHECK(length(trim(cohort_id)) > 0),
  training_run_id TEXT NOT NULL CHECK(length(trim(training_run_id)) > 0),
  knowledge_cutoff_date TEXT NOT NULL CHECK(length(knowledge_cutoff_date) = 10),
  schema_version TEXT NOT NULL CHECK(schema_version = 'active8-oof-ensemble-validation-attempt-v1'),
  source_manifest_checksum TEXT NOT NULL CHECK(length(source_manifest_checksum) = 64),
  observation_artifact_set_checksum TEXT NOT NULL CHECK(length(observation_artifact_set_checksum) = 64),
  validation_decision TEXT NOT NULL CHECK(validation_decision = 'FAIL'),
  validation_json TEXT NOT NULL CHECK(json_valid(validation_json)),
  receipt_json TEXT NOT NULL CHECK(json_valid(receipt_json)),
  receipt_checksum TEXT NOT NULL UNIQUE CHECK(length(receipt_checksum) = 64),
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect = 0),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_active8_ensemble_validation_attempts_cohort
  ON active8_ensemble_validation_attempts_v1(cohort_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_active8_ensemble_validation_attempts_run
  ON active8_ensemble_validation_attempts_v1(training_run_id, knowledge_cutoff_date DESC);

CREATE TABLE IF NOT EXISTS active8_ensemble_pointer_v1 (
  singleton_id INTEGER PRIMARY KEY CHECK(singleton_id = 1),
  artifact_id TEXT NOT NULL,
  cohort_id TEXT NOT NULL,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum) = 64),
  base_artifact_set_checksum TEXT NOT NULL CHECK(length(base_artifact_set_checksum) = 64),
  promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  promotion_reason TEXT NOT NULL,
  promotion_evidence_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(promotion_evidence_json)),
  FOREIGN KEY(artifact_id) REFERENCES active8_ensemble_artifacts_v1(artifact_id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS expected_return_artifact_payloads (
  artifact_id TEXT NOT NULL PRIMARY KEY CHECK(length(trim(artifact_id)) > 0),
  model_name TEXT NOT NULL CHECK(model_name IN ('l4_alpha_ev','allocator_ev_fusion')),
  model_version TEXT NOT NULL,
  serving_mode TEXT NOT NULL CHECK(serving_mode IN ('alpha','abstention_baseline')),
  artifact_json TEXT NOT NULL CHECK(json_valid(artifact_json)),
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum) = 64),
  source_artifact_path TEXT,
  source_artifact_checksum TEXT,
  source_cohort_id TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY(artifact_id) REFERENCES model_artifact_registry(artifact_id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_expected_return_artifact_payloads_owner
  ON expected_return_artifact_payloads(model_name, serving_mode, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_expected_return_artifact_payloads_version
  ON expected_return_artifact_payloads(model_name, model_version, updated_at DESC);

CREATE TABLE IF NOT EXISTS allocator_ev_feature_snapshots (
  snapshot_date               TEXT NOT NULL,
  stock_id                    INTEGER NOT NULL,
  symbol                      TEXT NOT NULL,
  forecast_data               TEXT,
  score                       REAL,
  score_components            TEXT,
  alpha_context               TEXT,
  alpha_allocation            TEXT NOT NULL,
  market_heat_expected_return REAL,
  market_segment              TEXT,
  recommendation_lane         TEXT,
  snapshot_source             TEXT NOT NULL DEFAULT 'allocator_ev_asof_backfill_v2',
  l4_model_version            TEXT,
  s12_source                  TEXT,
  as_of_guard                 TEXT NOT NULL,
  source_recommendation_date  TEXT,
  lineage_cohort_id           TEXT,
  generation_mode             TEXT NOT NULL DEFAULT 'native',
  model_set_signature         TEXT,
  target_semantic_version     TEXT,
  generated_at                TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (snapshot_date, stock_id, snapshot_source)
);

CREATE INDEX IF NOT EXISTS idx_allocator_ev_snapshots_date
  ON allocator_ev_feature_snapshots(snapshot_date, generated_at DESC);

CREATE INDEX IF NOT EXISTS idx_allocator_ev_snapshots_symbol
  ON allocator_ev_feature_snapshots(symbol, snapshot_date DESC);

CREATE TABLE IF NOT EXISTS allocator_ev_snapshot_runs (
  run_id TEXT PRIMARY KEY,
  snapshot_date TEXT NOT NULL,
  snapshot_source TEXT NOT NULL,
  as_of_guard TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('writing','ready','failed')),
  expected_rows INTEGER NOT NULL DEFAULT 0,
  staged_rows INTEGER NOT NULL DEFAULT 0,
  published_rows INTEGER NOT NULL DEFAULT 0,
  native_lineage_rows INTEGER NOT NULL DEFAULT 0,
  reconstructed_lineage_rows INTEGER NOT NULL DEFAULT 0,
  rejected_lineage_rows INTEGER NOT NULL DEFAULT 0,
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  published_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_allocator_ev_snapshot_runs_date_status
  ON allocator_ev_snapshot_runs(snapshot_date DESC, snapshot_source, status, updated_at DESC);

CREATE TABLE IF NOT EXISTS allocator_ev_feature_snapshot_staging (
  run_id TEXT NOT NULL,
  snapshot_date TEXT NOT NULL,
  stock_id INTEGER NOT NULL,
  symbol TEXT NOT NULL,
  forecast_data TEXT,
  score REAL,
  score_components TEXT,
  alpha_context TEXT,
  alpha_allocation TEXT NOT NULL,
  market_heat_expected_return REAL,
  market_segment TEXT,
  recommendation_lane TEXT,
  snapshot_source TEXT NOT NULL,
  l4_model_version TEXT,
  s12_source TEXT,
  as_of_guard TEXT NOT NULL,
  source_recommendation_date TEXT,
  lineage_cohort_id TEXT,
  generation_mode TEXT NOT NULL DEFAULT 'native',
  model_set_signature TEXT,
  target_semantic_version TEXT,
  generated_at TEXT NOT NULL,
  PRIMARY KEY (run_id, stock_id),
  FOREIGN KEY (run_id) REFERENCES allocator_ev_snapshot_runs(run_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_allocator_ev_snapshot_staging_run
  ON allocator_ev_feature_snapshot_staging(run_id, snapshot_date, stock_id);

CREATE TABLE IF NOT EXISTS active8_oof_cohorts (
  cohort_id TEXT PRIMARY KEY,
  generation_mode TEXT NOT NULL CHECK(generation_mode = 'purged_oof'),
  status TEXT NOT NULL CHECK(status IN ('building','ready','failed','retired')),
  target_semantic_version TEXT NOT NULL,
  score_semantic_version TEXT NOT NULL,
  model_set_signature TEXT NOT NULL,
  expected_models INTEGER NOT NULL DEFAULT 8,
  expected_folds INTEGER NOT NULL,
  completed_folds INTEGER NOT NULL DEFAULT 0,
  prediction_rows INTEGER NOT NULL DEFAULT 0,
  prediction_dates INTEGER NOT NULL DEFAULT 0,
  artifact_manifest_path TEXT,
  artifact_manifest_checksum TEXT,
  prediction_storage_mode TEXT NOT NULL DEFAULT 'd1_full_v1',
  parent_cohort_id TEXT,
  parent_manifest_checksum TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  ready_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS active8_oof_fold_artifacts (
  cohort_id TEXT NOT NULL,
  fold_id TEXT NOT NULL,
  source_cohort_id TEXT NOT NULL,
  source_manifest_checksum TEXT NOT NULL,
  model_name TEXT NOT NULL,
  artifact_path TEXT NOT NULL,
  artifact_checksum TEXT NOT NULL,
  artifact_rows INTEGER NOT NULL DEFAULT 0,
  prediction_dates INTEGER NOT NULL DEFAULT 0,
  train_start TEXT NOT NULL,
  train_end TEXT NOT NULL,
  test_start TEXT NOT NULL,
  test_end TEXT NOT NULL,
  target_semantic_version TEXT NOT NULL,
  score_semantic_version TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (cohort_id, fold_id, model_name),
  FOREIGN KEY (cohort_id) REFERENCES active8_oof_cohorts(cohort_id) ON DELETE RESTRICT,
  CHECK(length(artifact_checksum) = 64),
  CHECK(length(source_manifest_checksum) = 64),
  CHECK(train_end < test_start)
);

CREATE INDEX IF NOT EXISTS idx_active8_oof_fold_artifacts_source
  ON active8_oof_fold_artifacts(source_cohort_id, fold_id, model_name);

CREATE TABLE IF NOT EXISTS active8_oof_materialized_artifacts (
  cohort_id TEXT NOT NULL,
  artifact_kind TEXT NOT NULL CHECK(artifact_kind IN ('allocator_ev_snapshots','l4_predictions')),
  artifact_path TEXT NOT NULL,
  artifact_checksum TEXT NOT NULL,
  format_version TEXT NOT NULL CHECK(format_version = 'active8-oof-materialized-jsonl-gzip-v1'),
  row_count INTEGER NOT NULL CHECK(row_count >= 0),
  date_count INTEGER NOT NULL CHECK(date_count >= 0),
  min_date TEXT,
  max_date TEXT,
  compressed_bytes INTEGER NOT NULL CHECK(compressed_bytes >= 0),
  uncompressed_bytes INTEGER NOT NULL CHECK(uncompressed_bytes >= 0),
  source_manifest_checksum TEXT NOT NULL,
  eligibility_policy_version TEXT NOT NULL DEFAULT 'legacy-unversioned',
  date_set_checksum TEXT,
  replacement_reason TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (cohort_id, artifact_kind),
  FOREIGN KEY (cohort_id) REFERENCES active8_oof_cohorts(cohort_id) ON DELETE RESTRICT,
  CHECK(length(artifact_checksum) = 64),
  CHECK(length(source_manifest_checksum) = 64),
  CHECK(min_date IS NULL OR max_date IS NULL OR min_date <= max_date)
);

CREATE INDEX IF NOT EXISTS idx_active8_oof_materialized_artifacts_checksum
  ON active8_oof_materialized_artifacts(artifact_checksum);

CREATE TABLE IF NOT EXISTS active8_oof_materialized_artifact_history (
  cohort_id TEXT NOT NULL,
  artifact_kind TEXT NOT NULL CHECK(artifact_kind IN ('allocator_ev_snapshots','l4_predictions')),
  artifact_path TEXT NOT NULL,
  artifact_checksum TEXT NOT NULL,
  format_version TEXT NOT NULL CHECK(format_version = 'active8-oof-materialized-jsonl-gzip-v1'),
  row_count INTEGER NOT NULL CHECK(row_count >= 0),
  date_count INTEGER NOT NULL CHECK(date_count >= 0),
  min_date TEXT,
  max_date TEXT,
  compressed_bytes INTEGER NOT NULL CHECK(compressed_bytes >= 0),
  uncompressed_bytes INTEGER NOT NULL CHECK(uncompressed_bytes >= 0),
  source_manifest_checksum TEXT NOT NULL,
  eligibility_policy_version TEXT NOT NULL,
  date_set_checksum TEXT,
  replaced_by_checksum TEXT NOT NULL,
  replacement_reason TEXT NOT NULL,
  archived_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (cohort_id, artifact_kind, artifact_checksum),
  CHECK(length(artifact_checksum) = 64),
  CHECK(length(source_manifest_checksum) = 64),
  CHECK(length(replaced_by_checksum) = 64),
  CHECK(date_set_checksum IS NULL OR length(date_set_checksum) = 64)
);

CREATE INDEX IF NOT EXISTS idx_oof_materialized_history_replacement
  ON active8_oof_materialized_artifact_history(cohort_id, artifact_kind, replaced_by_checksum);

CREATE TABLE IF NOT EXISTS active8_oof_predictions (
  cohort_id TEXT NOT NULL,
  fold_id TEXT NOT NULL,
  prediction_date TEXT NOT NULL,
  stock_id INTEGER,
  symbol TEXT NOT NULL,
  market_segment TEXT NOT NULL,
  model_name TEXT NOT NULL,
  raw_score REAL NOT NULL,
  rank_score REAL NOT NULL CHECK(rank_score >= 0.0 AND rank_score <= 1.0),
  target_return REAL NOT NULL,
  label_known_date TEXT NOT NULL,
  artifact_version TEXT NOT NULL,
  artifact_checksum TEXT NOT NULL,
  train_start TEXT NOT NULL,
  train_end TEXT NOT NULL,
  test_start TEXT NOT NULL,
  test_end TEXT NOT NULL,
  target_semantic_version TEXT NOT NULL,
  score_semantic_version TEXT NOT NULL,
  generated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (cohort_id, fold_id, prediction_date, symbol, market_segment, model_name),
  FOREIGN KEY (cohort_id) REFERENCES active8_oof_cohorts(cohort_id) ON DELETE RESTRICT,
  CHECK(label_known_date > prediction_date)
);

CREATE INDEX IF NOT EXISTS idx_active8_oof_predictions_cohort_date
  ON active8_oof_predictions(cohort_id, prediction_date, model_name);

CREATE TABLE IF NOT EXISTS allocator_ev_oof_snapshots (
  cohort_id TEXT NOT NULL,
  fold_id TEXT NOT NULL,
  snapshot_date TEXT NOT NULL,
  stock_id INTEGER,
  symbol TEXT NOT NULL,
  market_segment TEXT NOT NULL,
  forecast_data TEXT NOT NULL,
  score REAL,
  score_components TEXT,
  alpha_context TEXT,
  alpha_allocation TEXT NOT NULL,
  market_heat_expected_return REAL,
  recommendation_lane TEXT,
  l4_model_version TEXT,
  s12_source TEXT,
  s12_asof_date TEXT NOT NULL,
  label_known_date TEXT NOT NULL,
  model_set_signature TEXT NOT NULL,
  target_semantic_version TEXT NOT NULL,
  generation_mode TEXT NOT NULL CHECK(generation_mode = 'purged_oof'),
  source_manifest_checksum TEXT NOT NULL,
  generated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (cohort_id, fold_id, snapshot_date, symbol, market_segment),
  FOREIGN KEY (cohort_id) REFERENCES active8_oof_cohorts(cohort_id) ON DELETE RESTRICT,
  CHECK(s12_asof_date <= snapshot_date),
  CHECK(label_known_date > snapshot_date)
);

CREATE INDEX IF NOT EXISTS idx_allocator_ev_oof_snapshots_cohort_date
  ON allocator_ev_oof_snapshots(cohort_id, snapshot_date);

CREATE TABLE IF NOT EXISTS l4_oof_predictions (
  cohort_id TEXT NOT NULL,
  fold_id TEXT NOT NULL,
  prediction_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  market_segment TEXT NOT NULL,
  expected_return REAL NOT NULL,
  prediction_json TEXT NOT NULL,
  trained_until TEXT NOT NULL,
  model_version TEXT NOT NULL,
  eligible_for_efficacy INTEGER NOT NULL CHECK(eligible_for_efficacy IN (0, 1)),
  generated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (cohort_id, fold_id, prediction_date, symbol, market_segment),
  FOREIGN KEY (cohort_id) REFERENCES active8_oof_cohorts(cohort_id) ON DELETE RESTRICT,
  CHECK(trained_until < prediction_date)
);

CREATE INDEX IF NOT EXISTS idx_l4_oof_predictions_cohort_date
  ON l4_oof_predictions(cohort_id, prediction_date);

CREATE TABLE IF NOT EXISTS active8_oof_date_eligibility (
  cohort_id TEXT NOT NULL,
  prediction_date TEXT NOT NULL,
  evidence_scope TEXT NOT NULL CHECK(evidence_scope IN ('active8_oof','snapshot','l4','fusion')),
  eligibility_status TEXT NOT NULL CHECK(eligibility_status IN ('legal','illegal','pending')),
  reason_code TEXT NOT NULL,
  evidence_schema_version TEXT NOT NULL,
  source_manifest_checksum TEXT,
  evidence_artifact_path TEXT,
  evidence_artifact_checksum TEXT,
  assessed_knowledge_cutoff TEXT NOT NULL,
  assessed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(cohort_id, prediction_date, evidence_scope)
);

CREATE INDEX IF NOT EXISTS idx_active8_oof_date_eligibility_status
  ON active8_oof_date_eligibility(evidence_scope, eligibility_status, prediction_date, cohort_id);

CREATE TABLE IF NOT EXISTS active8_oof_retention_ledger (
  cohort_id TEXT PRIMARY KEY,
  legality_state TEXT NOT NULL CHECK(legality_state IN ('legal','mixed','illegal','pending')),
  retention_action TEXT NOT NULL CHECK(retention_action IN ('retain_hot','archive_required','archive_only','delete_hot')),
  status TEXT NOT NULL CHECK(status IN ('planned','blocked','archived','verified','deleted','error')),
  d1_prediction_rows INTEGER NOT NULL DEFAULT 0,
  d1_snapshot_rows INTEGER NOT NULL DEFAULT 0,
  d1_l4_rows INTEGER NOT NULL DEFAULT 0,
  hard_reference_count INTEGER NOT NULL DEFAULT 0,
  archive_store TEXT CHECK(archive_store IN ('r2','gcs')),
  archive_path TEXT,
  archive_checksum TEXT,
  archive_row_count INTEGER,
  archive_verified_at TEXT,
  blocker_reason TEXT,
  planned_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_active8_oof_retention_action_status
  ON active8_oof_retention_ledger(retention_action, status, hard_reference_count);

CREATE TABLE IF NOT EXISTS strategy_spec_registry (
  strategy_id              TEXT NOT NULL,
  version                  TEXT NOT NULL,
  name                     TEXT NOT NULL,
  status                   TEXT NOT NULL CHECK(status IN ('research','shadow','candidate','active','retired')),
  owner                    TEXT NOT NULL DEFAULT 'strategy',
  alpha_bucket             TEXT NOT NULL,
  family_id                TEXT NOT NULL DEFAULT 'TREND_RECLAIM_CONTINUATION',
  variant_id               TEXT NOT NULL DEFAULT '',
  owner_type               TEXT NOT NULL DEFAULT 'strategy',
  promotion_status         TEXT NOT NULL DEFAULT 'production',
  supported_regimes_json   TEXT NOT NULL DEFAULT '[]',
  thesis                   TEXT NOT NULL,
  thresholds_json          TEXT NOT NULL DEFAULT '{}',
  candidate_policy_json    TEXT NOT NULL DEFAULT '{}',
  risk_notes_json          TEXT NOT NULL DEFAULT '[]',
  source_refs_json         TEXT NOT NULL DEFAULT '[]',
  created_by               TEXT NOT NULL DEFAULT 'p5_strategy_governance',
  created_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(strategy_id, version)
);

CREATE INDEX IF NOT EXISTS idx_strategy_spec_registry_status
  ON strategy_spec_registry(status, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_spec_registry_bucket
  ON strategy_spec_registry(alpha_bucket, status);

CREATE INDEX IF NOT EXISTS idx_strategy_spec_registry_family
  ON strategy_spec_registry(family_id, status);

CREATE TABLE IF NOT EXISTS strategy_decision_log (
  decision_id              TEXT PRIMARY KEY,
  date                     TEXT NOT NULL,
  symbol                   TEXT NOT NULL,
  name                     TEXT,
  strategy_id              TEXT NOT NULL,
  strategy_version         TEXT NOT NULL,
  strategy_status          TEXT NOT NULL,
  alpha_bucket             TEXT NOT NULL,
  matched                  INTEGER NOT NULL DEFAULT 0,
  match_score              REAL,
  reason_code              TEXT NOT NULL,
  context_json             TEXT NOT NULL DEFAULT '{}',
  evidence_json            TEXT NOT NULL DEFAULT '{}',
  created_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  context_id               TEXT,
  evidence_artifact_id     TEXT,
  evaluable                INTEGER NOT NULL DEFAULT 0 CHECK(evaluable IN (0, 1)),
  evaluability_status      TEXT NOT NULL DEFAULT 'UNKNOWN_LEGACY'
    CHECK(evaluability_status IN (
      'EVALUABLE','NOT_APPLICABLE_PHASE','NOT_APPLICABLE_OWNER','PENDING_AVAILABILITY',
      'MISSING_SOURCE','STALE_SOURCE','SOURCE_ERROR','INVALID_SPEC','PIT_VIOLATION','UNKNOWN_LEGACY'
    )),
  unavailable_reason       TEXT,
  evaluation_contract_version TEXT NOT NULL DEFAULT 'strategy-evaluation-legacy-unverified',
  UNIQUE(date, symbol, strategy_id, strategy_version)
);

CREATE INDEX IF NOT EXISTS idx_strategy_decision_log_date
  ON strategy_decision_log(date DESC, strategy_id, matched);

CREATE TABLE IF NOT EXISTS selection_reference_snapshots_v1 (
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  stock_id INTEGER,
  name TEXT,
  market_segment TEXT,
  sector TEXT,
  hard_gate_passed INTEGER NOT NULL CHECK(hard_gate_passed IN (0, 1)),
  hard_gate_reason TEXT NOT NULL,
  feature_available INTEGER NOT NULL CHECK(feature_available IN (0, 1)),
  feature_rejection_reason TEXT,
  strategy_labeled INTEGER NOT NULL CHECK(strategy_labeled IN (0, 1)),
  strategy_selected INTEGER NOT NULL CHECK(strategy_selected IN (0, 1)),
  ml_selected INTEGER NOT NULL DEFAULT 0 CHECK(ml_selected IN (0, 1)),
  l4_selected INTEGER NOT NULL DEFAULT 0 CHECK(l4_selected IN (0, 1)),
  ev_owner_available INTEGER NOT NULL DEFAULT 0 CHECK(ev_owner_available IN (0, 1)),
  final_signal TEXT,
  selection_stage TEXT NOT NULL,
  rejection_reason TEXT,
  selection_propensity REAL,
  score_v2 REAL,
  score_components TEXT,
  allocation_selected INTEGER NOT NULL DEFAULT 0 CHECK(allocation_selected IN (0, 1)),
  ml_evaluated INTEGER NOT NULL DEFAULT 0 CHECK(ml_evaluated IN (0, 1)),
  l4_feature_available INTEGER NOT NULL DEFAULT 0 CHECK(l4_feature_available IN (0, 1)),
  l4_production_eligible INTEGER NOT NULL DEFAULT 0 CHECK(l4_production_eligible IN (0, 1)),
  fusion_feature_available INTEGER NOT NULL DEFAULT 0 CHECK(fusion_feature_available IN (0, 1)),
  primary_expected_return_available INTEGER NOT NULL DEFAULT 0 CHECK(primary_expected_return_available IN (0, 1)),
  pending_buy_eligible INTEGER NOT NULL DEFAULT 0 CHECK(pending_buy_eligible IN (0, 1)),
  pending_buy_candidate INTEGER NOT NULL DEFAULT 0 CHECK(pending_buy_candidate IN (0, 1)),
  selection_chain_contract_version TEXT,
  selection_chain_receipt_json TEXT,
  decision_evidence_reconciled_at TEXT,
  strategy_labeler_version TEXT,
  strategy_affinity_version TEXT,
  strategy_router_version TEXT,
  strategy_router_score REAL,
  strategy_challenger_affinity_version TEXT,
  strategy_challenger_route_version TEXT,
  strategy_challenger_route_score REAL,
  strategy_registry_checksum TEXT NOT NULL,
  feature_contract_version TEXT NOT NULL,
  evidence_artifact_id TEXT,
  reference_source TEXT NOT NULL DEFAULT 'native' CHECK(reference_source IN ('native', 'historical_reconstruction')),
  strategy_matrix_status TEXT NOT NULL DEFAULT 'ready' CHECK(strategy_matrix_status IN ('ready', 'unavailable')),
  reconstruction_reason TEXT,
  source_artifact_checksum TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, symbol, producer_run_id)
);

CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_date
  ON selection_reference_snapshots_v1(signal_date, hard_gate_passed, strategy_selected);

CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_chain_stage
  ON selection_reference_snapshots_v1(signal_date, selection_stage, pending_buy_candidate);

CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_contract_date
  ON selection_reference_snapshots_v1(feature_contract_version, signal_date, symbol, producer_run_id);

CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_symbol
  ON selection_reference_snapshots_v1(symbol, signal_date DESC);

CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_date_stock_identity
  ON selection_reference_snapshots_v1(signal_date, hard_gate_passed, stock_id);

CREATE INDEX IF NOT EXISTS idx_selection_reference_route_challenger_v1
  ON selection_reference_snapshots_v1(signal_date, strategy_challenger_route_version, strategy_challenger_route_score);

-- Producer-wide lookups that must not be confined to one signal_date (learning migration 0067).
CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_producer_run
  ON selection_reference_snapshots_v1(producer_run_id);

CREATE TABLE IF NOT EXISTS selection_reference_repair_runs_v1 (
  signal_date TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('writing', 'ready', 'failed')),
  expected_rows INTEGER NOT NULL,
  persisted_rows INTEGER NOT NULL DEFAULT 0,
  source_artifact_id TEXT NOT NULL,
  source_artifact_checksum TEXT NOT NULL,
  source_artifact_schema TEXT NOT NULL,
  strategy_matrix_status TEXT NOT NULL CHECK(strategy_matrix_status IN ('ready', 'unavailable')),
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, producer_run_id)
);

CREATE TABLE IF NOT EXISTS selection_reference_identity_repair_runs_v1 (
  run_id TEXT PRIMARY KEY,
  start_date TEXT NOT NULL,
  end_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('running', 'success', 'error')),
  expected_rows INTEGER NOT NULL,
  missing_before INTEGER NOT NULL,
  repaired_rows INTEGER NOT NULL DEFAULT 0,
  missing_after INTEGER,
  last_error TEXT,
  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  completed_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_selection_reference_identity_repair_runs_v1_dates
  ON selection_reference_identity_repair_runs_v1(start_date, end_date, status);

CREATE TABLE IF NOT EXISTS strategy_label_matrix_v4 (
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  strategy_status TEXT NOT NULL,
  alpha_bucket TEXT NOT NULL,
  family_id TEXT NOT NULL,
  production_owner INTEGER NOT NULL CHECK(production_owner IN (0, 1)),
  strategy_hit INTEGER NOT NULL CHECK(strategy_hit IN (0, 1)),
  pre_regime_setup_hit INTEGER NOT NULL DEFAULT 0 CHECK(pre_regime_setup_hit IN (0, 1)),
  regime_eligible INTEGER NOT NULL DEFAULT 1 CHECK(regime_eligible IN (0, 1)),
  formal_veto_reason TEXT,
  counterfactual_affinity REAL NOT NULL DEFAULT 0,
  counterfactual_production_effect INTEGER NOT NULL DEFAULT 0 CHECK(counterfactual_production_effect = 0),
  evaluable INTEGER NOT NULL DEFAULT 0 CHECK(evaluable IN (0, 1)),
  evaluability_status TEXT NOT NULL DEFAULT 'UNKNOWN_LEGACY'
    CHECK(evaluability_status IN (
      'EVALUABLE','NOT_APPLICABLE_PHASE','NOT_APPLICABLE_OWNER','PENDING_AVAILABILITY',
      'MISSING_SOURCE','STALE_SOURCE','SOURCE_ERROR','INVALID_SPEC','PIT_VIOLATION','UNKNOWN_LEGACY'
    )),
  unavailable_reason TEXT,
  weak_label REAL NOT NULL,
  affinity REAL NOT NULL,
  affinity_version TEXT,
  match_strength REAL NOT NULL DEFAULT 0,
  threshold_margin REAL NOT NULL DEFAULT 0,
  affinity_evidence_count INTEGER NOT NULL DEFAULT 0,
  position_weight REAL NOT NULL,
  challenger_affinity REAL NOT NULL DEFAULT 0,
  challenger_affinity_version TEXT,
  challenger_position_weight REAL NOT NULL DEFAULT 0,
  overlap REAL NOT NULL,
  label_reason TEXT,
  labeler_version TEXT NOT NULL,
  strategy_registry_checksum TEXT NOT NULL,
  reference_contract_version TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, symbol, producer_run_id, strategy_id, strategy_version)
);

CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_evaluable
  ON strategy_label_matrix_v4(signal_date, strategy_id, evaluable, strategy_hit);

CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_symbol
  ON strategy_label_matrix_v4(symbol, signal_date DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_challenger_v2
  ON strategy_label_matrix_v4(signal_date, challenger_affinity_version, strategy_id, evaluable, challenger_affinity);

CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_profile_evidence
  ON strategy_label_matrix_v4(strategy_id, strategy_version, strategy_hit, evaluable);

-- Hit cells only, covering the mature OOF returns seek (learning migration 0069).
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_oof_hits
  ON strategy_label_matrix_v4(signal_date, strategy_id, producer_run_id, reference_contract_version, labeler_version, symbol,
    evaluable, strategy_hit, counterfactual_production_effect)
  WHERE evaluable=1 AND strategy_hit=1 AND counterfactual_production_effect=0;

CREATE TABLE IF NOT EXISTS strategy_label_matrix_runs_v4 (
  producer_run_id TEXT PRIMARY KEY,
  signal_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('writing', 'ready', 'failed')),
  reference_candidate_count INTEGER NOT NULL,
  strategy_count INTEGER NOT NULL,
  expected_cell_count INTEGER NOT NULL,
  persisted_cell_count INTEGER NOT NULL DEFAULT 0,
  strategy_registry_checksum TEXT NOT NULL,
  labeler_version TEXT NOT NULL,
  reference_contract_version TEXT NOT NULL,
  evidence_artifact_id TEXT,
  payload_checksum TEXT,
  promotion_attempt_id TEXT,
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  summary_version TEXT,
  summary_matrix_rows INTEGER,
  summary_contract_rows INTEGER,
  summary_evaluable_rows INTEGER,
  summary_matched_rows INTEGER,
  summary_threshold_evidence_rows INTEGER,
  summary_challenger_projection_rows INTEGER,
  summary_projected_threshold_rows INTEGER
);

CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_runs_v4_date
  ON strategy_label_matrix_runs_v4(signal_date, status, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_runs_v4_payload
  ON strategy_label_matrix_runs_v4(producer_run_id, status, payload_checksum);

CREATE TABLE IF NOT EXISTS selection_evidence_staging_runs_v1 (
  producer_run_id TEXT PRIMARY KEY,
  attempt_id TEXT NOT NULL UNIQUE,
  signal_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('writing', 'validated', 'promoted', 'failed')),
  expected_reference_count INTEGER NOT NULL,
  expected_strategy_count INTEGER NOT NULL,
  expected_cell_count INTEGER NOT NULL,
  staged_reference_count INTEGER NOT NULL DEFAULT 0,
  staged_cell_count INTEGER NOT NULL DEFAULT 0,
  strategy_registry_checksum TEXT NOT NULL,
  labeler_version TEXT NOT NULL,
  reference_contract_version TEXT NOT NULL,
  evidence_artifact_id TEXT NOT NULL,
  payload_checksum TEXT NOT NULL,
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_selection_evidence_staging_runs_v1_status
  ON selection_evidence_staging_runs_v1(status, updated_at);

CREATE TABLE IF NOT EXISTS selection_reference_snapshots_staging_v1 (
  attempt_id TEXT NOT NULL,
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  stock_id INTEGER NOT NULL,
  name TEXT,
  market_segment TEXT,
  sector TEXT,
  hard_gate_passed INTEGER NOT NULL CHECK(hard_gate_passed IN (0, 1)),
  hard_gate_reason TEXT NOT NULL,
  feature_available INTEGER NOT NULL CHECK(feature_available IN (0, 1)),
  feature_rejection_reason TEXT,
  strategy_labeled INTEGER NOT NULL CHECK(strategy_labeled IN (0, 1)),
  strategy_selected INTEGER NOT NULL CHECK(strategy_selected IN (0, 1)),
  ml_selected INTEGER NOT NULL DEFAULT 0 CHECK(ml_selected IN (0, 1)),
  l4_selected INTEGER NOT NULL DEFAULT 0 CHECK(l4_selected IN (0, 1)),
  ev_owner_available INTEGER NOT NULL DEFAULT 0 CHECK(ev_owner_available IN (0, 1)),
  final_signal TEXT,
  selection_stage TEXT NOT NULL,
  rejection_reason TEXT,
  selection_propensity REAL,
  score_v2 REAL,
  score_components TEXT,
  allocation_selected INTEGER NOT NULL DEFAULT 0 CHECK(allocation_selected IN (0, 1)),
  decision_evidence_reconciled_at TEXT,
  strategy_labeler_version TEXT NOT NULL,
  strategy_affinity_version TEXT,
  strategy_router_version TEXT,
  strategy_router_score REAL,
  strategy_challenger_affinity_version TEXT,
  strategy_challenger_route_version TEXT,
  strategy_challenger_route_score REAL,
  strategy_registry_checksum TEXT NOT NULL,
  feature_contract_version TEXT NOT NULL,
  evidence_artifact_id TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(attempt_id, signal_date, symbol, producer_run_id)
);

CREATE INDEX IF NOT EXISTS idx_selection_reference_staging_v1_attempt
  ON selection_reference_snapshots_staging_v1(attempt_id, producer_run_id, signal_date);

CREATE TABLE IF NOT EXISTS strategy_label_matrix_staging_v4 (
  attempt_id TEXT NOT NULL,
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  strategy_status TEXT NOT NULL,
  alpha_bucket TEXT NOT NULL,
  family_id TEXT NOT NULL,
  production_owner INTEGER NOT NULL CHECK(production_owner IN (0, 1)),
  strategy_hit INTEGER NOT NULL CHECK(strategy_hit IN (0, 1)),
  pre_regime_setup_hit INTEGER NOT NULL DEFAULT 0 CHECK(pre_regime_setup_hit IN (0, 1)),
  regime_eligible INTEGER NOT NULL DEFAULT 1 CHECK(regime_eligible IN (0, 1)),
  formal_veto_reason TEXT,
  counterfactual_affinity REAL NOT NULL DEFAULT 0,
  counterfactual_production_effect INTEGER NOT NULL DEFAULT 0 CHECK(counterfactual_production_effect = 0),
  weak_label REAL NOT NULL,
  affinity REAL NOT NULL,
  affinity_version TEXT,
  match_strength REAL NOT NULL,
  threshold_margin REAL NOT NULL,
  affinity_evidence_count INTEGER NOT NULL,
  position_weight REAL NOT NULL,
  challenger_affinity REAL NOT NULL,
  challenger_affinity_version TEXT,
  challenger_position_weight REAL NOT NULL,
  overlap REAL NOT NULL,
  evaluable INTEGER NOT NULL CHECK(evaluable IN (0, 1)),
  evaluability_status TEXT NOT NULL,
  unavailable_reason TEXT,
  label_reason TEXT,
  labeler_version TEXT NOT NULL,
  strategy_registry_checksum TEXT NOT NULL,
  reference_contract_version TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(attempt_id, signal_date, symbol, producer_run_id, strategy_id, strategy_version)
);

CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_staging_v4_attempt
  ON strategy_label_matrix_staging_v4(attempt_id, producer_run_id, signal_date);

CREATE TABLE IF NOT EXISTS strategy_reward_ledger (
  reward_id                TEXT PRIMARY KEY,
  strategy_id              TEXT NOT NULL,
  strategy_version         TEXT NOT NULL,
  strategy_status          TEXT NOT NULL,
  alpha_bucket             TEXT NOT NULL,
  date_start               TEXT,
  date_end                 TEXT,
  horizon_days             INTEGER NOT NULL DEFAULT 5,
  samples                  INTEGER NOT NULL DEFAULT 0,
  hit_rate                 REAL,
  avg_return_pct           REAL,
  reward_sum               REAL,
  max_drawdown_pct         REAL,
  coverage                 REAL,
  market_segment           TEXT DEFAULT 'all',
  regime                   TEXT DEFAULT 'all',
  selection_contract_version TEXT,
  evidence_json            TEXT NOT NULL DEFAULT '{}',
  refresh_run_id           TEXT,
  updated_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(strategy_id, strategy_version, horizon_days, market_segment, regime)
);

CREATE INDEX IF NOT EXISTS idx_strategy_reward_ledger_strategy
  ON strategy_reward_ledger(strategy_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_reward_ledger_status
  ON strategy_reward_ledger(strategy_status, samples DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_reward_ledger_refresh
  ON strategy_reward_ledger(refresh_run_id, date_end);

CREATE INDEX IF NOT EXISTS idx_strategy_reward_ledger_contract
  ON strategy_reward_ledger(selection_contract_version, strategy_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS strategy_learning_daily_stats (
  date TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  decisions INTEGER NOT NULL DEFAULT 0,
  evaluable_decisions INTEGER NOT NULL DEFAULT 0,
  unavailable_decisions INTEGER NOT NULL DEFAULT 0,
  matched INTEGER NOT NULL DEFAULT 0,
  reward_samples INTEGER NOT NULL DEFAULT 0,
  reward_hits INTEGER NOT NULL DEFAULT 0,
  reward_sum REAL NOT NULL DEFAULT 0,
  date_portfolio_return REAL,
  reward_refresh_run_id TEXT,
  decision_contract_version TEXT,
  reward_contract_version TEXT,
  projection_version TEXT NOT NULL DEFAULT 'strategy-learning-daily-v1',
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(date, strategy_id, strategy_version)
);

CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_strategy_date
  ON strategy_learning_daily_stats(strategy_id, strategy_version, date DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_date
  ON strategy_learning_daily_stats(date DESC, strategy_id);

CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_decision_contract
  ON strategy_learning_daily_stats(decision_contract_version, date DESC, strategy_id);

CREATE INDEX IF NOT EXISTS idx_strategy_learning_daily_stats_reward_contract
  ON strategy_learning_daily_stats(reward_contract_version, date DESC, strategy_id);

CREATE TABLE IF NOT EXISTS strategy_learning_head (
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  lifetime_decisions INTEGER NOT NULL DEFAULT 0,
  lifetime_evaluable_decisions INTEGER NOT NULL DEFAULT 0,
  lifetime_unavailable_decisions INTEGER NOT NULL DEFAULT 0,
  lifetime_matched INTEGER NOT NULL DEFAULT 0,
  decision_dates INTEGER NOT NULL DEFAULT 0,
  lifetime_reward_samples INTEGER NOT NULL DEFAULT 0,
  lifetime_reward_hits INTEGER NOT NULL DEFAULT 0,
  lifetime_reward_sum REAL NOT NULL DEFAULT 0,
  reward_dates INTEGER NOT NULL DEFAULT 0,
  latest_decision_date TEXT,
  latest_reward_date TEXT,
  projection_version TEXT NOT NULL DEFAULT 'strategy-learning-head-v1',
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(strategy_id, strategy_version)
);

CREATE TABLE IF NOT EXISTS strategy_policy_state (
  policy_id                TEXT PRIMARY KEY,
  version                  TEXT NOT NULL,
  status                   TEXT NOT NULL CHECK(status IN ('shadow','candidate','active','retired')),
  strategy_weights_json    TEXT NOT NULL DEFAULT '{}',
  threshold_deltas_json    TEXT NOT NULL DEFAULT '{}',
  evidence_json            TEXT NOT NULL DEFAULT '{}',
  updated_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS strategy_evidence_gap_dispositions_v1 (
  signal_date TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK(status IN ('excluded_missing_source','revoked')),
  reason TEXT NOT NULL CHECK(length(trim(reason))>0),
  approval_ref TEXT NOT NULL CHECK(length(trim(approval_ref))>0),
  evidence_ref TEXT NOT NULL CHECK(length(trim(evidence_ref))>0),
  evidence_sha256 TEXT NOT NULL CHECK(length(evidence_sha256)=64),
  approved_at TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS strategy_evidence_rebuild_runs_v5 (
  signal_date TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK(status IN ('pending','success','blocked','failed')),
  candidate_count INTEGER NOT NULL DEFAULT 0,
  strategy_count INTEGER NOT NULL DEFAULT 0,
  decision_rows INTEGER NOT NULL DEFAULT 0,
  evaluable_rows INTEGER NOT NULL DEFAULT 0,
  unavailable_rows INTEGER NOT NULL DEFAULT 0,
  matrix_rows INTEGER NOT NULL DEFAULT 0,
  labeler_version TEXT NOT NULL DEFAULT 'strategy-decision-log-pit-reconstruction-v7-revenue-pit-fuse-v1',
  evaluation_contract_version TEXT,
  producer_run_id TEXT,
  source_reference_contract_version TEXT,
  production_policy_id TEXT,
  production_policy_knowledge_cutoff_date TEXT,
  production_policy_checksum TEXT,
  production_policy_source_contract TEXT,
  source_checksum TEXT,
  blocker_reason TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_strategy_evidence_rebuild_v5_status
  ON strategy_evidence_rebuild_runs_v5(status, signal_date);

CREATE INDEX IF NOT EXISTS idx_strategy_evidence_rebuild_v5_producer
  ON strategy_evidence_rebuild_runs_v5(signal_date, producer_run_id, status);

CREATE TABLE IF NOT EXISTS strategy_replacement_decisions_v5 (
  decision_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  as_of_date TEXT NOT NULL,
  family_id TEXT NOT NULL,
  candidate_strategy_id TEXT NOT NULL,
  candidate_strategy_version TEXT NOT NULL,
  replaced_strategy_id TEXT NOT NULL,
  replaced_strategy_version TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('proposed','accepted','rejected')),
  paired_dates INTEGER NOT NULL DEFAULT 0,
  paired_delta_mean REAL,
  paired_delta_lcb90 REAL,
  candidate_absolute_mean REAL,
  candidate_max_drawdown REAL,
  replaced_max_drawdown REAL,
  candidate_turnover REAL,
  replaced_turnover REAL,
  return_correlation REAL,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(run_id, candidate_strategy_id, candidate_strategy_version, replaced_strategy_id, replaced_strategy_version),
  CHECK(json_valid(evidence_json))
);

CREATE INDEX IF NOT EXISTS idx_strategy_replacement_v5_asof
  ON strategy_replacement_decisions_v5(as_of_date DESC, status, family_id);

CREATE TABLE IF NOT EXISTS strategy_replacement_cutover_guards_v5 (
  guard_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  phase TEXT NOT NULL CHECK(phase IN ('pre','post','portfolio_post')),
  precondition_ok INTEGER NOT NULL CHECK(precondition_ok=1),
  evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK(json_valid(evidence_json))
);

CREATE INDEX IF NOT EXISTS idx_strategy_replacement_cutover_guards_v5_run
  ON strategy_replacement_cutover_guards_v5(run_id, phase);

CREATE TABLE IF NOT EXISTS parameter_candidate_registry (
  candidate_id          TEXT PRIMARY KEY,
  source                TEXT NOT NULL,
  config_hash           TEXT,
  sandbox_id            TEXT,
  cadence               TEXT,
  run_id                TEXT,
  status                TEXT NOT NULL CHECK(status IN (
    'NO_CANDIDATE',
    'SHADOW_COLLECTING',
    'VALIDATION_BLOCKED',
    'EVIDENCE_INSUFFICIENT',
    'NOT_PROMOTION_READY',
    'INFRA_BLOCKED',
    'PROMOTION_READY',
    'APPROVAL_REQUIRED',
    'PROD_ACTIVE'
  )),
  metadata_json         TEXT,
  latest_evidence_json  TEXT,
  promotion_packet_id   TEXT,
  created_at            TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at            TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_parameter_candidate_registry_status
  ON parameter_candidate_registry(status, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_parameter_candidate_registry_packet
  ON parameter_candidate_registry(promotion_packet_id);

CREATE TABLE IF NOT EXISTS parameter_candidate_evidence (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  candidate_id          TEXT NOT NULL,
  evidence_type         TEXT NOT NULL,
  decision              TEXT NOT NULL CHECK(decision IN ('PASS','FAIL')),
  evidence_json         TEXT,
  promotion_packet_id   TEXT,
  created_at            TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_parameter_candidate_evidence_candidate
  ON parameter_candidate_evidence(candidate_id, created_at DESC);

CREATE TABLE IF NOT EXISTS parameter_candidate_events (
  id                    INTEGER PRIMARY KEY AUTOINCREMENT,
  candidate_id          TEXT,
  event_type            TEXT NOT NULL,
  detail_json           TEXT,
  created_at            TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_parameter_candidate_events_candidate
  ON parameter_candidate_events(candidate_id, created_at DESC);

CREATE TABLE IF NOT EXISTS entry_model_replay_reports (
  report_id                TEXT PRIMARY KEY,
  version                  TEXT NOT NULL,
  start_date               TEXT NOT NULL,
  end_date                 TEXT NOT NULL,
  loaded_cases             INTEGER NOT NULL DEFAULT 0,
  decision                 TEXT NOT NULL,
  passed                   INTEGER NOT NULL DEFAULT 0,
  failed_gates_json        TEXT NOT NULL DEFAULT '[]',
  summary_json             TEXT NOT NULL DEFAULT '{}',
  promotion_gate_json      TEXT NOT NULL DEFAULT '{}',
  report_json              TEXT NOT NULL DEFAULT '{}',
  created_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_entry_model_replay_reports_date
  ON entry_model_replay_reports(start_date DESC, end_date DESC, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_entry_model_replay_reports_gate
  ON entry_model_replay_reports(passed, decision, created_at DESC);

CREATE TABLE IF NOT EXISTS canonical_selection_labels_v4 (
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  label_schema_version TEXT NOT NULL DEFAULT 'canonical-strategy-selection-label-v4',
  producer_run_id TEXT NOT NULL,
  market_segment TEXT,
  sector TEXT,
  entry_date TEXT NOT NULL,
  exit_date TEXT NOT NULL,
  outcome_known_date TEXT NOT NULL,
  entry_raw_open REAL NOT NULL,
  exit_raw_close REAL NOT NULL,
  entry_adjustment_factor REAL NOT NULL,
  exit_adjustment_factor REAL NOT NULL,
  gross_return REAL NOT NULL,
  transaction_cost_bps REAL NOT NULL,
  absolute_return_net REAL NOT NULL,
  benchmark_return_net REAL NOT NULL,
  benchmark_scope TEXT NOT NULL CHECK(benchmark_scope IN ('sector','market_segment','market')),
  residual_return_net REAL NOT NULL,
  cross_section_rank REAL NOT NULL,
  adjustment_source TEXT NOT NULL,
  reference_contract_version TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, symbol, producer_run_id, label_schema_version),
  CHECK(entry_date > signal_date),
  CHECK(exit_date >= entry_date),
  CHECK(outcome_known_date = exit_date)
);

CREATE INDEX IF NOT EXISTS idx_canonical_selection_labels_v4_known
  ON canonical_selection_labels_v4(outcome_known_date, signal_date);

CREATE INDEX IF NOT EXISTS idx_canonical_selection_labels_v4_symbol
  ON canonical_selection_labels_v4(symbol, signal_date DESC);

CREATE TABLE IF NOT EXISTS canonical_selection_label_rejections_v4 (
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  reason_code TEXT NOT NULL,
  as_of_date TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, symbol, producer_run_id, reason_code)
);

CREATE INDEX IF NOT EXISTS idx_canonical_selection_label_rejections_v4_date
  ON canonical_selection_label_rejections_v4(signal_date, reason_code);

CREATE TABLE IF NOT EXISTS canonical_selection_label_runs_v4 (
  run_id TEXT PRIMARY KEY,
  as_of_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('ready', 'failed')),
  reference_rows INTEGER NOT NULL,
  mature_rows INTEGER NOT NULL,
  pending_rows INTEGER NOT NULL,
  unavailable_rows INTEGER NOT NULL,
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_canonical_selection_label_runs_v4_date
  ON canonical_selection_label_runs_v4(as_of_date, status, created_at DESC);

CREATE TABLE IF NOT EXISTS strategy_marginal_edge_runs_v4 (
  run_id TEXT PRIMARY KEY,
  as_of_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('shadow','promoted','failed')),
  strategy_count INTEGER NOT NULL,
  eligible_strategy_count INTEGER NOT NULL,
  sample_dates INTEGER NOT NULL,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_strategy_marginal_edge_runs_v4_date
  ON strategy_marginal_edge_runs_v4(as_of_date DESC, status, created_at DESC);

CREATE TABLE IF NOT EXISTS strategy_marginal_edge_v4 (
  run_id TEXT NOT NULL,
  as_of_date TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  edge_schema_version TEXT NOT NULL DEFAULT 'strategy-marginal-edge-v4',
  observation_dates INTEGER NOT NULL,
  candidate_observations INTEGER NOT NULL,
  marginal_edge_mean REAL,
  marginal_edge_lcb90 REAL,
  positive_date_rate REAL,
  absolute_hit_return_mean REAL,
  production_eligible INTEGER NOT NULL DEFAULT 0 CHECK(production_eligible IN (0,1)),
  production_weight_raw REAL NOT NULL DEFAULT 0,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, strategy_id, strategy_version),
  FOREIGN KEY(run_id) REFERENCES strategy_marginal_edge_runs_v4(run_id)
);

CREATE INDEX IF NOT EXISTS idx_strategy_marginal_edge_v4_latest
  ON strategy_marginal_edge_v4(as_of_date DESC, production_eligible, strategy_id);

CREATE TABLE IF NOT EXISTS strategy_marginal_edge_dates_v4 (
  run_id TEXT NOT NULL,
  signal_date TEXT NOT NULL,
  candidate_residual_return REAL,
  candidate_absolute_return REAL,
  champion_residual_return REAL,
  champion_absolute_return REAL,
  paired_residual_delta REAL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, signal_date),
  FOREIGN KEY(run_id) REFERENCES strategy_marginal_edge_runs_v4(run_id)
);

CREATE INDEX IF NOT EXISTS idx_strategy_marginal_edge_dates_v4_date
  ON strategy_marginal_edge_dates_v4(signal_date, run_id);

CREATE TABLE IF NOT EXISTS strategy_marginal_edge_head_v4 (
  owner_key TEXT PRIMARY KEY CHECK(owner_key = 'production'),
  run_id TEXT NOT NULL,
  previous_run_id TEXT,
  promoted_at TEXT NOT NULL,
  FOREIGN KEY(run_id) REFERENCES strategy_marginal_edge_runs_v4(run_id)
);

CREATE INDEX IF NOT EXISTS idx_s12_tw_calibration_entry_cohort
  ON s12_tw_calibration_artifacts(
    status, superseded_at, entry_cohort, market_segment, alpha_bucket, entry_time_bucket, approved_at DESC
  );

CREATE TABLE IF NOT EXISTS price_horizon_labels_v1 (
  stock_id INTEGER NOT NULL,
  price_date TEXT NOT NULL,
  entry_date TEXT NOT NULL,
  entry_raw_open REAL NOT NULL,
  entry_adjustment_factor REAL NOT NULL,
  exit_date TEXT NOT NULL,
  exit_raw_close REAL NOT NULL,
  exit_adjustment_factor REAL NOT NULL,
  outcome_known_date TEXT NOT NULL,
  source TEXT NOT NULL,
  projection_version TEXT NOT NULL,
  materialized_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(stock_id, price_date),
  CHECK(entry_date > price_date),
  CHECK(exit_date >= entry_date),
  CHECK(outcome_known_date = exit_date),
  CHECK(entry_raw_open > 0),
  CHECK(exit_raw_close > 0),
  CHECK(entry_adjustment_factor > 0),
  CHECK(exit_adjustment_factor > 0)
);

CREATE INDEX IF NOT EXISTS idx_price_horizon_labels_date ON price_horizon_labels_v1(price_date, stock_id);

CREATE INDEX IF NOT EXISTS idx_price_horizon_labels_outcome ON price_horizon_labels_v1(outcome_known_date, price_date);

CREATE TABLE IF NOT EXISTS price_horizon_label_rejections_v1 (
  stock_id INTEGER NOT NULL,
  price_date TEXT NOT NULL,
  entry_date TEXT NOT NULL,
  exit_date TEXT NOT NULL,
  rejection_reason TEXT NOT NULL,
  source TEXT NOT NULL,
  projection_version TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(stock_id, price_date)
);

CREATE INDEX IF NOT EXISTS idx_price_horizon_rejections_date
  ON price_horizon_label_rejections_v1(price_date, rejection_reason);

CREATE TABLE IF NOT EXISTS strategy_route_calibration_runs_v1 (
  run_id TEXT PRIMARY KEY,
  artifact_version TEXT NOT NULL,
  as_of_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending', 'pending_maturity', 'pass', 'fail', 'promoted')),
  candidate_route_version TEXT NOT NULL,
  route_floor REAL,
  sample_count INTEGER NOT NULL,
  date_count INTEGER NOT NULL,
  train_start_date TEXT,
  train_end_date TEXT,
  oos_start_date TEXT,
  oos_end_date TEXT,
  top_bucket_net_return REAL,
  top_bucket_net_return_lcb90 REAL,
  absolute_spread REAL,
  absolute_spread_lcb90 REAL,
  residual_spread REAL,
  residual_spread_lcb90 REAL,
  incumbent_sample_count INTEGER NOT NULL DEFAULT 0,
  paired_sample_count INTEGER NOT NULL DEFAULT 0,
  paired_date_count INTEGER NOT NULL DEFAULT 0,
  challenger_incumbent_delta REAL,
  challenger_incumbent_delta_lcb90 REAL,
  brier_score REAL,
  climatology_brier_score REAL,
  log_loss REAL,
  gate_json TEXT NOT NULL,
  evidence_artifact_id TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_strategy_route_calibration_runs_v1_date
  ON strategy_route_calibration_runs_v1(as_of_date DESC, status, created_at DESC);

CREATE TABLE IF NOT EXISTS strategy_route_calibration_head_v1 (
  singleton_id INTEGER PRIMARY KEY CHECK(singleton_id = 1),
  run_id TEXT NOT NULL,
  artifact_version TEXT NOT NULL,
  candidate_route_version TEXT NOT NULL,
  route_floor REAL,
  promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK(route_floor IS NOT NULL OR artifact_version='strategy-route-nav-adoption-v1'),
  FOREIGN KEY(run_id) REFERENCES strategy_route_calibration_runs_v1(run_id)
);

CREATE TABLE IF NOT EXISTS strategy_redundancy_artifacts_v1 (
  artifact_id TEXT PRIMARY KEY,
  as_of_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending', 'pending_maturity', 'pass', 'fail')),
  source_contract TEXT NOT NULL,
  strategy_count INTEGER NOT NULL,
  paired_date_count INTEGER NOT NULL,
  oof_max_date TEXT,
  edge_count INTEGER NOT NULL,
  effective_strategy_count REAL,
  graph_json TEXT NOT NULL,
  evidence_artifact_id TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_strategy_redundancy_artifacts_v1_date
  ON strategy_redundancy_artifacts_v1(as_of_date DESC, status, created_at DESC);

CREATE TABLE IF NOT EXISTS expected_return_serving_forward_evaluations (
  evaluation_id TEXT PRIMARY KEY,
  prediction_date TEXT NOT NULL,
  label_known_date TEXT NOT NULL,
  model_name TEXT NOT NULL CHECK(model_name = 'allocator_ev_fusion'),
  artifact_id TEXT NOT NULL,
  model_fingerprint TEXT NOT NULL CHECK(length(model_fingerprint) = 64),
  model_version TEXT NOT NULL,
  sample_count INTEGER NOT NULL CHECK(sample_count >= 0),
  final_corr REAL,
  l4_corr REAL,
  corr_delta REAL,
  final_spread REAL,
  l4_spread REAL,
  spread_delta REAL,
  quality_decision TEXT NOT NULL CHECK(quality_decision IN ('PASS', 'DEGRADED', 'INSUFFICIENT')),
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(artifact_id, model_fingerprint, prediction_date)
);

CREATE INDEX IF NOT EXISTS idx_expected_return_serving_forward_identity_date
  ON expected_return_serving_forward_evaluations(artifact_id, model_fingerprint, prediction_date DESC);

CREATE TABLE IF NOT EXISTS expected_return_forward_guard_state (
  model_name TEXT PRIMARY KEY CHECK(model_name = 'allocator_ev_fusion'),
  artifact_id TEXT NOT NULL,
  model_fingerprint TEXT NOT NULL CHECK(length(model_fingerprint) = 64),
  model_version TEXT NOT NULL,
  state TEXT NOT NULL CHECK(state IN ('monitoring', 'residual_bypass')),
  evaluable_date_count INTEGER NOT NULL DEFAULT 0 CHECK(evaluable_date_count >= 0),
  degraded_streak INTEGER NOT NULL DEFAULT 0 CHECK(degraded_streak >= 0),
  recovery_streak INTEGER NOT NULL DEFAULT 0 CHECK(recovery_streak >= 0),
  last_prediction_date TEXT NOT NULL,
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_expected_return_forward_guard_state_updated
  ON expected_return_forward_guard_state(state, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_model_champion_history_semantic_scan
  ON model_champion_history(model_name, effective_at, event_id);

CREATE TABLE IF NOT EXISTS expected_return_owner_state_v2 (
  owner TEXT PRIMARY KEY CHECK(owner IN ('l4_alpha_ev','allocator_ev_fusion')),
  owner_state TEXT NOT NULL CHECK(owner_state IN ('learned_champion','safe_abstention','no_champion')),
  champion_artifact_id TEXT,
  reason_code TEXT NOT NULL,
  contract_manifest_version TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK(
    (owner_state='learned_champion' AND champion_artifact_id IS NOT NULL)
    OR (owner_state!='learned_champion' AND champion_artifact_id IS NULL)
  )
);

CREATE TABLE IF NOT EXISTS model_health_daily (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  date            TEXT NOT NULL,
  model_name      TEXT NOT NULL,
  accuracy_30d    REAL,
  accuracy_90d    REAL,
  profit_factor   REAL,
  expectancy      REAL,
  lifecycle_status TEXT,
  lifecycle_weight REAL,
  ic_mean         REAL,
  drift_detected  INTEGER DEFAULT 0,
  created_at      TEXT DEFAULT (datetime('now')),
  UNIQUE(date, model_name)
);

CREATE TABLE IF NOT EXISTS model_lifecycle_state (
  id            INTEGER PRIMARY KEY DEFAULT 1,
  state_json    TEXT NOT NULL,
  events_json   TEXT,
  updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS model_lifecycle_events (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  event_date    TEXT NOT NULL,
  model_name    TEXT NOT NULL,
  event_type    TEXT NOT NULL,
  from_status   TEXT,
  to_status     TEXT,
  accuracy_30d  REAL,
  detail        TEXT,
  created_at    TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS persona_opinions (
  date                   TEXT NOT NULL,
  symbol                 TEXT NOT NULL,


  trust_signal           TEXT,
  trust_strength         REAL,
  trust_reason           TEXT,
  trust_is_window_dress  INTEGER DEFAULT 0,


  retail_signal          TEXT,
  retail_strength        REAL,
  retail_reason          TEXT,


  created_at             TEXT DEFAULT (datetime('now')),
  PRIMARY KEY (date, symbol)
);

CREATE TABLE IF NOT EXISTS config_lifecycle_state (
  id                        INTEGER PRIMARY KEY DEFAULT 1,
  state_json                TEXT NOT NULL,
  last_eval_json            TEXT,
  updated_at                TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS config_lifecycle_events (
  id                INTEGER PRIMARY KEY AUTOINCREMENT,
  event_date        TEXT NOT NULL,
  event_type        TEXT NOT NULL,
  challenger_source TEXT,
  champion_hash     TEXT,
  challenger_hash   TEXT,
  sharpe_delta      REAL,
  win_rate_delta    REAL,
  max_dd_delta      REAL,
  detail            TEXT,
  created_at        TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS meta_reward_ledger (
  policy_id TEXT NOT NULL,
  arm_id TEXT NOT NULL,
  context_hash TEXT NOT NULL DEFAULT 'global',
  samples INTEGER NOT NULL DEFAULT 0,
  reward_sum REAL NOT NULL DEFAULT 0,
  reward_mean REAL,
  last_reward_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  evidence_json TEXT,
  PRIMARY KEY (policy_id, arm_id, context_hash)
);

CREATE TABLE IF NOT EXISTS meta_shadow_decisions (
  decision_id TEXT PRIMARY KEY,
  policy_id TEXT NOT NULL,
  business_date TEXT NOT NULL,
  symbol TEXT,
  arm_id TEXT,
  baseline_action TEXT,
  shadow_action TEXT,
  counterfactual_reward REAL,
  context_json TEXT,
  evidence_json TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS strategy_threshold_calibration_runs (
  run_id TEXT PRIMARY KEY,
  run_date TEXT NOT NULL,
  cadence TEXT NOT NULL CHECK(cadence IN ('daily_drift','weekly','monthly','regime_shift')),
  status TEXT NOT NULL CHECK(status IN ('success','partial','skipped','failed')),
  specs_seen INTEGER NOT NULL DEFAULT 0,
  artifacts_written INTEGER NOT NULL DEFAULT 0,
  guardrails_json TEXT NOT NULL DEFAULT '{}',
  summary_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS strategy_threshold_calibration_artifacts (
  artifact_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  target_key TEXT NOT NULL DEFAULT 'featureRefs.weightedScore.min',
  status TEXT NOT NULL CHECK(status IN ('approved','rejected','frozen','rolled_back')),
  cadence TEXT NOT NULL CHECK(cadence IN ('daily_drift','weekly','monthly','regime_shift')),
  base_min REAL NOT NULL,
  previous_min REAL,
  calibrated_min REAL NOT NULL,
  delta REAL NOT NULL,
  validation_start TEXT NOT NULL,
  validation_end TEXT NOT NULL,
  guardrails_json TEXT NOT NULL DEFAULT '{}',
  metrics_json TEXT NOT NULL DEFAULT '{}',
  source_refs_json TEXT NOT NULL DEFAULT '[]',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  approved_at TEXT,
  superseded_at TEXT
);

CREATE TABLE IF NOT EXISTS strategy_evidence_owner_calibration_runs_v1 (
  run_id TEXT PRIMARY KEY,
  artifact_version TEXT NOT NULL,
  knowledge_cutoff_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending_maturity','rejected','approved','promoted')),
  source_metric_definition_version TEXT NOT NULL,
  source_snapshot_count INTEGER NOT NULL,
  source_snapshot_checksum TEXT NOT NULL,
  sample_count INTEGER NOT NULL,
  date_count INTEGER NOT NULL,
  train_dates_json TEXT NOT NULL DEFAULT '[]',
  purge_dates_json TEXT NOT NULL DEFAULT '[]',
  oos_dates_json TEXT NOT NULL DEFAULT '[]',
  baseline_return REAL,
  challenger_return REAL,
  challenger_delta REAL,
  challenger_delta_lcb90 REAL,
  coverage REAL,
  gate_json TEXT NOT NULL DEFAULT '{}',
  artifact_checksum TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK(json_valid(train_dates_json)),
  CHECK(json_valid(purge_dates_json)),
  CHECK(json_valid(oos_dates_json)),
  CHECK(json_valid(gate_json))
);

CREATE TABLE IF NOT EXISTS strategy_evidence_owner_calibration_artifacts_v1 (
  artifact_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  metric_outcome_as_of_date TEXT NOT NULL,
  multi_horizon_score REAL,
  weight_multiplier REAL NOT NULL,
  source_metric_checksum TEXT NOT NULL,
  payload_checksum TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(run_id, strategy_id, strategy_version),
  FOREIGN KEY(run_id) REFERENCES strategy_evidence_owner_calibration_runs_v1(run_id)
);

CREATE TABLE IF NOT EXISTS strategy_evidence_owner_calibration_head_v1 (
  singleton_id INTEGER PRIMARY KEY CHECK(singleton_id = 1),
  run_id TEXT NOT NULL,
  artifact_checksum TEXT NOT NULL,
  knowledge_cutoff_date TEXT NOT NULL,
  promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY(run_id) REFERENCES strategy_evidence_owner_calibration_runs_v1(run_id)
);

CREATE INDEX IF NOT EXISTS idx_strategy_evidence_owner_calibration_runs_date
  ON strategy_evidence_owner_calibration_runs_v1(knowledge_cutoff_date DESC, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_evidence_owner_calibration_artifacts_run
  ON strategy_evidence_owner_calibration_artifacts_v1(run_id, strategy_id, strategy_version);

CREATE TABLE IF NOT EXISTS strategy_candidate_contexts (
  context_id TEXT PRIMARY KEY,
  date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  context_hash TEXT NOT NULL,
  raw_signals_json TEXT NOT NULL DEFAULT '{}',
  current_price REAL,
  industry TEXT,
  artifact_id TEXT NOT NULL,
  r2_key TEXT NOT NULL,
  checksum TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(date, symbol, context_hash)
);

CREATE TABLE IF NOT EXISTS allocator_ev_daily_lifecycle (
  business_date TEXT PRIMARY KEY,
  state TEXT NOT NULL,
  native_lineage_rows INTEGER NOT NULL DEFAULT 0,
  snapshot_run_id TEXT,
  snapshot_rows INTEGER NOT NULL DEFAULT 0,
  replay_rows INTEGER NOT NULL DEFAULT 0,
  replay_maturity_as_of_date TEXT,
  upstream_run_id TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  closed_at TEXT
);

CREATE TABLE IF NOT EXISTS s12_formal_ev_decisions (
  decision_id TEXT PRIMARY KEY,
  observation_date TEXT NOT NULL,
  source_trade_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  structure_snapshot_id INTEGER,
  structure_state TEXT NOT NULL,
  structure_class TEXT NOT NULL CHECK(structure_class IN (
    'execution_ready','setup_waiting','risk_blocked','invalidated','unavailable'
  )),
  s12_ev_status TEXT NOT NULL,
  expected_return_owner TEXT,
  expected_return REAL,
  uncertainty_adjusted_expected_return REAL,
  action TEXT NOT NULL CHECK(action IN ('potential_buy','hold','abstain')),
  reason_code TEXT NOT NULL,
  l4_model_version TEXT,
  fusion_model_version TEXT,
  s12_artifact_id TEXT,
  producer_run_id TEXT NOT NULL,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(observation_date, source_trade_date, symbol, producer_run_id),
  CHECK(json_valid(evidence_json))
);

CREATE INDEX IF NOT EXISTS idx_model_health_date ON model_health_daily(date DESC);

CREATE INDEX IF NOT EXISTS idx_lifecycle_events_date ON model_lifecycle_events(event_date DESC);

CREATE INDEX IF NOT EXISTS idx_persona_opinions_date
  ON persona_opinions(date DESC);

CREATE INDEX IF NOT EXISTS idx_config_lifecycle_events_date ON config_lifecycle_events(event_date DESC);

CREATE INDEX IF NOT EXISTS idx_config_lifecycle_events_type ON config_lifecycle_events(event_type, event_date DESC);

CREATE INDEX IF NOT EXISTS idx_pred_date_model_stock
  ON predictions(prediction_date, model_name, stock_id);

CREATE INDEX IF NOT EXISTS idx_pred_date_stock_model_generated
  ON predictions(prediction_date, stock_id, model_name, generated_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_pred_stock_generated
  ON predictions(stock_id, generated_at DESC);

CREATE INDEX IF NOT EXISTS idx_pred_model_verified_date
  ON predictions(model_name, verified_at, prediction_date);
-- Snapshot export reads resolved predictions by generated_at (learning migration 0074).
CREATE INDEX IF NOT EXISTS idx_pred_verified_generated
  ON predictions(generated_at, direction_correct, verified_at, verification_label_known_date)
  WHERE direction_correct IN (0, 1);

CREATE INDEX IF NOT EXISTS idx_model_acc_period_model
  ON model_accuracy(period, model_name);

CREATE INDEX IF NOT EXISTS idx_meta_reward_ledger_policy
  ON meta_reward_ledger(policy_id, updated_at DESC);

CREATE INDEX IF NOT EXISTS idx_meta_shadow_decisions_policy_date
  ON meta_shadow_decisions(policy_id, business_date DESC, created_at DESC);
-- Pending reward hydration seeks unresolved decisions by business_date (learning migration 0070).
CREATE INDEX IF NOT EXISTS idx_meta_shadow_decisions_pending
  ON meta_shadow_decisions(business_date, decision_id)
  WHERE counterfactual_reward IS NULL;

CREATE INDEX IF NOT EXISTS idx_strategy_threshold_artifacts_latest
  ON strategy_threshold_calibration_artifacts(strategy_id, strategy_version, target_key, status, approved_at DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_threshold_artifacts_run
  ON strategy_threshold_calibration_artifacts(run_id, status);

CREATE INDEX IF NOT EXISTS idx_predictions_verification_label
  ON predictions(verification_label_schema_version, prediction_date, model_name)
  WHERE verified_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_strategy_candidate_contexts_date_symbol
  ON strategy_candidate_contexts(date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_strategy_decision_log_context
  ON strategy_decision_log(context_id);

CREATE INDEX IF NOT EXISTS idx_allocator_ev_daily_lifecycle_state_date
  ON allocator_ev_daily_lifecycle(state, business_date);

CREATE INDEX IF NOT EXISTS idx_s12_formal_ev_decisions_current
  ON s12_formal_ev_decisions(observation_date DESC, action, source_trade_date DESC, symbol);

CREATE INDEX IF NOT EXISTS idx_s12_formal_ev_decisions_symbol
  ON s12_formal_ev_decisions(symbol, observation_date DESC, created_at DESC);

-- Rows audit-json retention still has to process, one index per target predicate (learning migration 0069).
CREATE INDEX IF NOT EXISTS idx_strategy_decision_log_audit_json_pending
  ON strategy_decision_log(date, decision_id)
  WHERE context_id IS NOT NULL
    AND evidence_artifact_id IS NOT NULL
    AND ((LENGTH(COALESCE(context_json, '')) > 1024
          AND COALESCE(context_json, '') NOT LIKE '%"archived_to_r2":true%')
      OR (LENGTH(COALESCE(evidence_json, '')) > 1024
          AND COALESCE(evidence_json, '') NOT LIKE '%"archived_to_r2":true%'));

CREATE INDEX IF NOT EXISTS idx_strategy_decision_log_ref_v2_pending
  ON strategy_decision_log(date, decision_id)
  WHERE COALESCE(context_json, '') NOT LIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
    AND COALESCE(evidence_json, '') NOT LIKE '%"schema_version":"strategy-decision-json-ref-v2"%'
    AND ((CASE WHEN json_valid(context_json) THEN json_type(context_json) END)='object'
      OR (CASE WHEN json_valid(evidence_json) THEN json_type(evidence_json) END)='object');

CREATE TABLE IF NOT EXISTS strategy_route_versioned_evidence_v1 (
  route_version TEXT NOT NULL,
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  route_score REAL NOT NULL CHECK(route_score >= 0 AND route_score <= 100),
  incumbent_route_version TEXT NOT NULL,
  incumbent_route_score REAL,
  strategy_spec_version TEXT NOT NULL,
  evidence_method TEXT NOT NULL CHECK(evidence_method IN (
    'deterministic_paired_pit_replay',
    'production_forward'
  )),
  source_reference_contract TEXT NOT NULL,
  evidence_artifact_id TEXT NOT NULL,
  source_sha TEXT NOT NULL,
  row_checksum TEXT NOT NULL,
  artifact_checksum TEXT NOT NULL,
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect = 0),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(route_version, signal_date, symbol, producer_run_id)
);

CREATE INDEX IF NOT EXISTS idx_strategy_route_versioned_evidence_v1_date
  ON strategy_route_versioned_evidence_v1(route_version, signal_date, producer_run_id);

CREATE INDEX IF NOT EXISTS idx_strategy_route_versioned_evidence_v1_artifact
  ON strategy_route_versioned_evidence_v1(evidence_artifact_id, artifact_checksum);

CREATE TABLE IF NOT EXISTS strategy_evidence_metric_snapshot_runs_v1 (
  snapshot_run_id TEXT PRIMARY KEY,
  outcome_as_of_date TEXT NOT NULL,
  definition_version TEXT NOT NULL,
  source_mode TEXT NOT NULL CHECK(source_mode IN ('authority_bridge','learning_target')),
  materialization_source TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status = 'ready'),
  profile_count INTEGER NOT NULL CHECK(profile_count >= 0),
  observation_count INTEGER NOT NULL CHECK(observation_count >= 0),
  metric_row_count INTEGER NOT NULL CHECK(metric_row_count >= 0),
  ready_row_count INTEGER NOT NULL CHECK(ready_row_count >= 0),
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum) = 64),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(outcome_as_of_date, definition_version, source_mode)
);

CREATE INDEX IF NOT EXISTS idx_strategy_evidence_metric_snapshot_runs_date
  ON strategy_evidence_metric_snapshot_runs_v1(
    outcome_as_of_date DESC, definition_version, source_mode, status
  );

CREATE TABLE IF NOT EXISTS state_space_v2_runs (
  run_id TEXT PRIMARY KEY,
  schema_version TEXT NOT NULL CHECK(schema_version = 'state-space-observation-v2'),
  contract_version TEXT NOT NULL,
  as_of_date TEXT NOT NULL,
  horizon_sessions INTEGER NOT NULL CHECK(horizon_sessions > 0),
  observation_count INTEGER NOT NULL CHECK(observation_count >= 0),
  error_count INTEGER NOT NULL CHECK(error_count >= 0),
  input_evidence_json TEXT NOT NULL,
  errors_json TEXT NOT NULL,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum) = 64),
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect = 0),
  status TEXT NOT NULL DEFAULT 'complete' CHECK(status IN ('complete','blocked')),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_state_space_v2_runs_date
  ON state_space_v2_runs(as_of_date DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS state_space_v2_observations (
  observation_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL REFERENCES state_space_v2_runs(run_id),
  as_of_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  stock_id INTEGER,
  horizon_sessions INTEGER NOT NULL CHECK(horizon_sessions > 0),
  n_used INTEGER NOT NULL CHECK(n_used >= 60),
  observed_price REAL NOT NULL CHECK(observed_price > 0),
  latent_level REAL NOT NULL,
  latent_slope_1d REAL NOT NULL,
  forecast_return REAL NOT NULL,
  forecast_variance REAL NOT NULL CHECK(forecast_variance > 0),
  up_probability REAL NOT NULL CHECK(up_probability >= 0 AND up_probability <= 1),
  innovation_z REAL NOT NULL,
  level_uncertainty REAL NOT NULL CHECK(level_uncertainty >= 0),
  slope_uncertainty REAL NOT NULL CHECK(slope_uncertainty >= 0),
  input_checksum TEXT NOT NULL CHECK(length(input_checksum) = 64),
  observation_checksum TEXT NOT NULL CHECK(length(observation_checksum) = 64),
  sequence_source TEXT NOT NULL,
  parameters_json TEXT NOT NULL,
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect = 0),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(run_id, symbol)
);

CREATE INDEX IF NOT EXISTS idx_state_space_v2_observations_maturity
  ON state_space_v2_observations(as_of_date, horizon_sessions, symbol);

CREATE TABLE IF NOT EXISTS state_space_v2_evaluations (
  evaluation_id TEXT PRIMARY KEY,
  observation_id TEXT NOT NULL UNIQUE REFERENCES state_space_v2_observations(observation_id),
  outcome_date TEXT NOT NULL,
  outcome_price REAL NOT NULL CHECK(outcome_price > 0),
  realized_return REAL NOT NULL,
  direction_correct INTEGER NOT NULL CHECK(direction_correct IN (0,1)),
  squared_error REAL NOT NULL CHECK(squared_error >= 0),
  absolute_error REAL NOT NULL CHECK(absolute_error >= 0),
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect = 0),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_state_space_v2_evaluations_date
  ON state_space_v2_evaluations(outcome_date DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS s12_exit_policy_artifacts_v1 (
  artifact_id TEXT PRIMARY KEY CHECK(length(trim(artifact_id)) > 0),
  schema_version TEXT NOT NULL CHECK(schema_version = 's12-profit-continuation-serving-artifact-v1'),
  contract_version TEXT NOT NULL CHECK(contract_version = 's12-profit-continuation-v1'),
  knowledge_cutoff_date TEXT NOT NULL CHECK(length(knowledge_cutoff_date) = 10),
  validation_start TEXT NOT NULL CHECK(length(validation_start) = 10),
  validation_end TEXT NOT NULL CHECK(length(validation_end) = 10),
  sample_count INTEGER NOT NULL CHECK(sample_count > 0),
  date_count INTEGER NOT NULL CHECK(date_count >= 2),
  scope TEXT NOT NULL CHECK(scope = 'paper_only'),
  real_order_effect INTEGER NOT NULL DEFAULT 0 CHECK(real_order_effect = 0),
  validation_decision TEXT NOT NULL CHECK(validation_decision = 'PASS'),
  payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
  payload_checksum TEXT NOT NULL UNIQUE CHECK(length(payload_checksum) = 64),
  source_receipt_checksum TEXT NOT NULL UNIQUE CHECK(length(source_receipt_checksum) = 64),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS s12_exit_policy_head_v1 (
  singleton_id INTEGER PRIMARY KEY CHECK(singleton_id = 1),
  artifact_id TEXT NOT NULL,
  previous_artifact_id TEXT,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum) = 64),
  promoted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  promotion_reason TEXT NOT NULL,
  promotion_evidence_json TEXT NOT NULL CHECK(json_valid(promotion_evidence_json)),
  FOREIGN KEY(artifact_id) REFERENCES s12_exit_policy_artifacts_v1(artifact_id) ON DELETE RESTRICT,
  FOREIGN KEY(previous_artifact_id) REFERENCES s12_exit_policy_artifacts_v1(artifact_id) ON DELETE RESTRICT
);

CREATE TABLE IF NOT EXISTS s12_exit_policy_promotion_events_v1 (
  event_id TEXT PRIMARY KEY,
  artifact_id TEXT NOT NULL,
  previous_artifact_id TEXT,
  action TEXT NOT NULL CHECK(action IN ('promote','rollback')),
  actor TEXT NOT NULL,
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY(artifact_id) REFERENCES s12_exit_policy_artifacts_v1(artifact_id) ON DELETE RESTRICT
);

CREATE INDEX IF NOT EXISTS idx_s12_exit_policy_events_created
  ON s12_exit_policy_promotion_events_v1(created_at DESC, event_id DESC);

CREATE TABLE IF NOT EXISTS ga_optimizer_shadow_candidates_v1 (
  shadow_id TEXT PRIMARY KEY,
  candidate_registry_id TEXT NOT NULL,
  ga_candidate_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('ACTIVE','QUEUED','RETIRED','REJECTED','PROMOTION_READY')),
  candidate_config_json TEXT NOT NULL CHECK(json_valid(candidate_config_json)),
  candidate_config_checksum TEXT NOT NULL CHECK(candidate_config_checksum GLOB 'sha256:*' AND length(candidate_config_checksum)=71),
  baseline_config_json TEXT NOT NULL CHECK(json_valid(baseline_config_json)),
  baseline_config_checksum TEXT NOT NULL CHECK(baseline_config_checksum GLOB 'sha256:*' AND length(baseline_config_checksum)=71),
  evaluator_version TEXT NOT NULL,
  enrolled_business_date TEXT NOT NULL,
  enrollment_snapshot_id TEXT,
  enrollment_snapshot_checksum TEXT,
  source_run_id TEXT NOT NULL,
  source_cadence TEXT,
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect=0),
  last_evidence_business_date TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(ga_candidate_id, candidate_config_checksum, baseline_config_checksum, enrolled_business_date, source_run_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_ga_optimizer_shadow_one_active_v1
  ON ga_optimizer_shadow_candidates_v1(status)
  WHERE status='ACTIVE';

CREATE INDEX IF NOT EXISTS idx_ga_optimizer_shadow_candidate_status_v1
  ON ga_optimizer_shadow_candidates_v1(status, created_at DESC);

CREATE TABLE IF NOT EXISTS ga_optimizer_shadow_daily_evidence_v1 (
  evidence_id TEXT PRIMARY KEY,
  shadow_id TEXT NOT NULL,
  business_date TEXT NOT NULL,
  snapshot_id TEXT NOT NULL,
  snapshot_checksum TEXT NOT NULL,
  snapshot_business_date TEXT NOT NULL,
  replay_start_date TEXT NOT NULL,
  replay_end_date TEXT NOT NULL,
  candidate_total_return REAL NOT NULL,
  baseline_total_return REAL NOT NULL,
  paired_return_delta REAL NOT NULL,
  candidate_total_trades INTEGER NOT NULL CHECK(candidate_total_trades >= 0),
  baseline_total_trades INTEGER NOT NULL CHECK(baseline_total_trades >= 0),
  candidate_sharpe REAL,
  baseline_sharpe REAL,
  candidate_max_drawdown REAL,
  baseline_max_drawdown REAL,
  walk_forward_pass INTEGER NOT NULL CHECK(walk_forward_pass IN (0,1)),
  gate_decision TEXT NOT NULL CHECK(gate_decision IN ('PASS','FAIL','MISSING')),
  execution_parity_decision TEXT NOT NULL CHECK(execution_parity_decision IN ('PASS','FAIL','MISSING','NOT_APPLICABLE')),
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  evidence_checksum TEXT NOT NULL CHECK(evidence_checksum GLOB 'sha256:*' AND length(evidence_checksum)=71),
  run_id TEXT NOT NULL,
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect=0),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY(shadow_id) REFERENCES ga_optimizer_shadow_candidates_v1(shadow_id),
  UNIQUE(shadow_id, business_date),
  UNIQUE(shadow_id, snapshot_business_date)
);

CREATE INDEX IF NOT EXISTS idx_ga_optimizer_shadow_evidence_date_v1
  ON ga_optimizer_shadow_daily_evidence_v1(shadow_id, business_date DESC);

CREATE TABLE IF NOT EXISTS ga_optimizer_shadow_runs_v1 (
  run_id TEXT PRIMARY KEY,
  shadow_id TEXT,
  business_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('RUNNING','SUCCESS','SKIPPED','ERROR')),
  summary TEXT,
  error TEXT,
  evidence_id TEXT,
  production_effect INTEGER NOT NULL DEFAULT 0 CHECK(production_effect=0),
  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  completed_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_ga_optimizer_shadow_runs_date_v1
  ON ga_optimizer_shadow_runs_v1(business_date DESC, updated_at DESC);

CREATE TABLE IF NOT EXISTS strategy_evidence_metric_snapshot_runs_v2 (
 snapshot_run_id TEXT PRIMARY KEY,
 outcome_as_of_date TEXT NOT NULL,
 definition_version TEXT NOT NULL,
 source_mode TEXT NOT NULL CHECK(source_mode IN ('authority_bridge','learning_target')),
 publication_scope TEXT NOT NULL,
 materialization_source TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status='ready'),
 profile_count INTEGER NOT NULL,
 observation_count INTEGER NOT NULL,
 metric_row_count INTEGER NOT NULL,
 ready_row_count INTEGER NOT NULL,
 payload_checksum TEXT NOT NULL CHECK(length(payload_checksum)=64),
 created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
 UNIQUE(outcome_as_of_date,definition_version,source_mode,publication_scope)
);

CREATE TABLE IF NOT EXISTS strategy_evidence_metric_snapshot_rows_v2 (
 snapshot_run_id TEXT NOT NULL REFERENCES strategy_evidence_metric_snapshot_runs_v2(snapshot_run_id),
 row_index INTEGER NOT NULL,
 row_json TEXT NOT NULL CHECK(json_valid(row_json)),
 PRIMARY KEY(snapshot_run_id,row_index)
);

CREATE TABLE IF NOT EXISTS pit_factor_shadow_daily_v1 (
  signal_date              TEXT NOT NULL,
  symbol                   TEXT NOT NULL,
  industry                 TEXT NOT NULL,
  taxonomy_snapshot_date   TEXT NOT NULL,
  taxonomy_checksum        TEXT NOT NULL,
  residual_momentum_rank   REAL NOT NULL CHECK(residual_momentum_rank BETWEEN 0 AND 1),
  breadth_rank             REAL CHECK(breadth_rank IS NULL OR breadth_rank BETWEEN 0 AND 1),
  flow_diffusion_rank      REAL CHECK(flow_diffusion_rank IS NULL OR flow_diffusion_rank BETWEEN 0 AND 1),
  research_base_score      REAL NOT NULL,
  research_shadow_score    REAL NOT NULL,
  residual_weight          REAL NOT NULL DEFAULT 0.10 CHECK(residual_weight = 0.10),
  primary_horizon_sessions INTEGER NOT NULL DEFAULT 10 CHECK(primary_horizon_sessions = 10),
  decision_effect          TEXT NOT NULL DEFAULT 'none' CHECK(decision_effect = 'none'),
  factor_contract_version  TEXT NOT NULL,
  diagnostics_json         TEXT NOT NULL DEFAULT '{}',
  created_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at               TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, symbol)
);

CREATE INDEX IF NOT EXISTS idx_pit_factor_shadow_daily_v1_score
  ON pit_factor_shadow_daily_v1(signal_date DESC, research_shadow_score DESC);

CREATE INDEX IF NOT EXISTS idx_pit_factor_shadow_daily_v1_industry
  ON pit_factor_shadow_daily_v1(signal_date DESC, industry, residual_momentum_rank DESC);

-- Separate from EV prediction-date maturity. No serving pointer or order ownership.
-- Payloads are chunked to stay below D1's per-value limit. A published manifest
-- is valid only after every immutable part has been read back and hashed.
CREATE TABLE IF NOT EXISTS paired_nav_frozen_parts_v1 (
  snapshot_id TEXT NOT NULL, part_no INTEGER NOT NULL CHECK(part_no >= 0),
  payload_text TEXT NOT NULL, PRIMARY KEY(snapshot_id, part_no)
);
CREATE TABLE IF NOT EXISTS paired_nav_frozen_manifests_v1 (
  snapshot_id TEXT PRIMARY KEY, signal_date TEXT NOT NULL, source_run_id TEXT NOT NULL,
  frozen_at TEXT NOT NULL, payload_checksum TEXT NOT NULL,
  part_count INTEGER NOT NULL CHECK(part_count > 0),
  prospective INTEGER NOT NULL CHECK(prospective IN (0,1)),
  snapshot_kind TEXT NOT NULL CHECK(snapshot_kind IN ('allocation_context','allocation_pair','execution_pair','execution_receipt')),
  parent_snapshot_id TEXT,
  UNIQUE(signal_date, source_run_id, snapshot_kind)
);
CREATE TABLE IF NOT EXISTS paired_nav_daily_journal_v1 (
  pair_id TEXT NOT NULL, session_date TEXT NOT NULL,
  snapshot_id TEXT NOT NULL, previous_checksum TEXT,
  payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
  payload_checksum TEXT NOT NULL, recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(pair_id, session_date), UNIQUE(pair_id, snapshot_id)
);
CREATE INDEX IF NOT EXISTS paired_nav_context_date_v1
  ON paired_nav_frozen_manifests_v1(signal_date, snapshot_kind);
CREATE TRIGGER IF NOT EXISTS paired_nav_parts_no_update_v1 BEFORE UPDATE ON paired_nav_frozen_parts_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_part'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_manifest_no_update_v1 BEFORE UPDATE ON paired_nav_frozen_manifests_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_manifest'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_journal_no_update_v1 BEFORE UPDATE ON paired_nav_daily_journal_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_journal'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_parts_no_delete_v1 BEFORE DELETE ON paired_nav_frozen_parts_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_part'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_manifest_no_delete_v1 BEFORE DELETE ON paired_nav_frozen_manifests_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_manifest'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_journal_no_delete_v1 BEFORE DELETE ON paired_nav_daily_journal_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_journal'); END;

-- SQLite REPLACE can bypass DELETE triggers when recursive_triggers is off.
-- Intercept every conflicting INSERT before conflict resolution. An identical
-- retry is ignored (preserving the first timestamp); different evidence aborts.
CREATE TRIGGER IF NOT EXISTS paired_nav_parts_no_replace_v1 BEFORE INSERT ON paired_nav_frozen_parts_v1
WHEN EXISTS (SELECT 1 FROM paired_nav_frozen_parts_v1 p WHERE p.snapshot_id=NEW.snapshot_id AND p.part_no=NEW.part_no)
BEGIN
  SELECT RAISE(IGNORE) WHERE EXISTS (SELECT 1 FROM paired_nav_frozen_parts_v1 p
    WHERE p.snapshot_id=NEW.snapshot_id AND p.part_no=NEW.part_no AND p.payload_text=NEW.payload_text)
    ;
  SELECT RAISE(ABORT,'paired_nav_immutable_part');
END;
CREATE TRIGGER IF NOT EXISTS paired_nav_manifest_no_replace_v1 BEFORE INSERT ON paired_nav_frozen_manifests_v1
WHEN EXISTS (SELECT 1 FROM paired_nav_frozen_manifests_v1 m WHERE m.snapshot_id=NEW.snapshot_id
  OR (m.signal_date=NEW.signal_date AND m.source_run_id=NEW.source_run_id AND m.snapshot_kind=NEW.snapshot_kind))
BEGIN
  SELECT RAISE(IGNORE) WHERE EXISTS (SELECT 1 FROM paired_nav_frozen_manifests_v1 m
    WHERE m.snapshot_id=NEW.snapshot_id AND m.signal_date=NEW.signal_date
      AND m.source_run_id=NEW.source_run_id AND m.payload_checksum=NEW.payload_checksum
      AND m.part_count=NEW.part_count AND m.prospective=NEW.prospective
      AND m.snapshot_kind=NEW.snapshot_kind AND m.parent_snapshot_id IS NEW.parent_snapshot_id)
    ;
  SELECT RAISE(ABORT,'paired_nav_immutable_manifest');
END;
CREATE TRIGGER IF NOT EXISTS paired_nav_journal_no_replace_v1 BEFORE INSERT ON paired_nav_daily_journal_v1
WHEN EXISTS (SELECT 1 FROM paired_nav_daily_journal_v1 j WHERE j.pair_id=NEW.pair_id
  AND (j.session_date=NEW.session_date OR j.snapshot_id=NEW.snapshot_id))
BEGIN
  SELECT RAISE(IGNORE) WHERE EXISTS (SELECT 1 FROM paired_nav_daily_journal_v1 j
    WHERE j.pair_id=NEW.pair_id AND j.session_date=NEW.session_date AND j.snapshot_id=NEW.snapshot_id
      AND j.previous_checksum IS NEW.previous_checksum AND j.payload_json=NEW.payload_json
      AND j.payload_checksum=NEW.payload_checksum)
    ;
  SELECT RAISE(ABORT,'paired_nav_immutable_journal');
END;

-- Immutable experiment transitions, not promotion authority or accounting gates.
CREATE TABLE IF NOT EXISTS paired_nav_lifecycle_closures_v1 (
  pair_id TEXT PRIMARY KEY,
  root_pair_id TEXT NOT NULL,
  successor_pair_id TEXT NOT NULL CHECK(successor_pair_id<>pair_id),
  successor_snapshot_id TEXT NOT NULL,
  transition_signal_date TEXT NOT NULL,
  final_session_date TEXT NOT NULL CHECK(final_session_date<=transition_signal_date),
  payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
  payload_checksum TEXT NOT NULL,
  recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS paired_nav_lifecycle_root_v1
  ON paired_nav_lifecycle_closures_v1(root_pair_id,transition_signal_date);
CREATE INDEX IF NOT EXISTS paired_nav_lifecycle_successor_v1
  ON paired_nav_lifecycle_closures_v1(successor_snapshot_id);
CREATE TRIGGER IF NOT EXISTS paired_nav_lifecycle_no_update_v1
BEFORE UPDATE ON paired_nav_lifecycle_closures_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_lifecycle'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_lifecycle_no_delete_v1
BEFORE DELETE ON paired_nav_lifecycle_closures_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_lifecycle'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_lifecycle_no_replace_v1
BEFORE INSERT ON paired_nav_lifecycle_closures_v1
WHEN EXISTS (SELECT 1 FROM paired_nav_lifecycle_closures_v1 WHERE pair_id=NEW.pair_id)
BEGIN
  SELECT RAISE(IGNORE) WHERE EXISTS (SELECT 1 FROM paired_nav_lifecycle_closures_v1 p
    WHERE p.pair_id=NEW.pair_id AND p.root_pair_id=NEW.root_pair_id
      AND p.successor_pair_id=NEW.successor_pair_id
      AND p.successor_snapshot_id=NEW.successor_snapshot_id
      AND p.transition_signal_date=NEW.transition_signal_date
      AND p.final_session_date=NEW.final_session_date
      AND p.payload_json=NEW.payload_json AND p.payload_checksum=NEW.payload_checksum)
    ;
  SELECT RAISE(ABORT,'paired_nav_immutable_lifecycle');
END;

-- Publication receipts for the ORIGINAL strategy registry and weight owner.
-- Expired native registrations with no first frame are retained as zero-NAV epochs.
CREATE TABLE IF NOT EXISTS paired_nav_unobserved_pairs_v1 (
  execution_snapshot_id TEXT PRIMARY KEY,
  pair_id TEXT NOT NULL UNIQUE,
  session_date TEXT NOT NULL,
  payload_json TEXT NOT NULL CHECK(json_valid(payload_json)),
  payload_checksum TEXT NOT NULL,
  recorded_at TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS paired_nav_unobserved_no_update_v1
BEFORE UPDATE ON paired_nav_unobserved_pairs_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_unobserved'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_unobserved_no_delete_v1
BEFORE DELETE ON paired_nav_unobserved_pairs_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_unobserved'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_unobserved_no_replace_v1
BEFORE INSERT ON paired_nav_unobserved_pairs_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_unobserved_pairs_v1 WHERE execution_snapshot_id=NEW.execution_snapshot_id OR pair_id=NEW.pair_id)
BEGIN
  SELECT RAISE(IGNORE) WHERE EXISTS(SELECT 1 FROM paired_nav_unobserved_pairs_v1 p
    WHERE p.execution_snapshot_id=NEW.execution_snapshot_id AND p.pair_id=NEW.pair_id
      AND p.session_date=NEW.session_date AND p.payload_json=NEW.payload_json
      AND p.payload_checksum=NEW.payload_checksum);
  SELECT RAISE(ABORT,'paired_nav_immutable_unobserved');
END;

-- Publication receipts for the ORIGINAL strategy registry and weight owner.
-- No model artifacts, new evaluator, or fabricated legacy Edge/V7 statistics.
CREATE TABLE IF NOT EXISTS strategy_atomic_nav_adoptions_v1 (
  artifact_checksum TEXT PRIMARY KEY,
  artifact_id TEXT NOT NULL UNIQUE,
  decision_checksum TEXT NOT NULL,
  policy_checksum TEXT NOT NULL,
  knowledge_cutoff_date TEXT NOT NULL,
  receipt_json TEXT NOT NULL CHECK(json_valid(receipt_json)),
  receipt_checksum TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (STRFTIME('%Y-%m-%dT%H:%M:%fZ','now'))
);
CREATE TRIGGER IF NOT EXISTS strategy_atomic_nav_adoptions_no_update_v1
BEFORE UPDATE ON strategy_atomic_nav_adoptions_v1
BEGIN SELECT RAISE(ABORT,'strategy_atomic_nav_immutable_receipt'); END;
CREATE TRIGGER IF NOT EXISTS strategy_atomic_nav_adoptions_no_delete_v1
BEFORE DELETE ON strategy_atomic_nav_adoptions_v1
BEGIN SELECT RAISE(ABORT,'strategy_atomic_nav_immutable_receipt'); END;
CREATE TRIGGER IF NOT EXISTS strategy_atomic_nav_adoptions_no_replace_v1
BEFORE INSERT ON strategy_atomic_nav_adoptions_v1
WHEN EXISTS(SELECT 1 FROM strategy_atomic_nav_adoptions_v1 WHERE artifact_checksum=NEW.artifact_checksum)
BEGIN SELECT RAISE(ABORT,'strategy_atomic_nav_immutable_receipt'); END;

-- Cold payloads are verified and held for at least 3650 days; original manifests stay immutable.
CREATE TABLE IF NOT EXISTS paired_nav_cold_objects_v1 (
 snapshot_id TEXT PRIMARY KEY, payload_checksum TEXT NOT NULL, object_key TEXT NOT NULL,
 payload_bytes INTEGER NOT NULL CHECK(payload_bytes>0), original_part_count INTEGER NOT NULL CHECK(original_part_count>0),
 view_kind TEXT NOT NULL CHECK(view_kind IN ('full','opb_context_v1','allocation_proof_v1','none')),
 view_checksum TEXT NOT NULL, view_part_count INTEGER NOT NULL CHECK(view_part_count>=0),
 verified_at TEXT NOT NULL, retain_until TEXT NOT NULL,
 CHECK(julianday(retain_until)>=julianday(verified_at)+3650)
);
CREATE TABLE IF NOT EXISTS paired_nav_cold_views_v1 (
 snapshot_id TEXT NOT NULL, part_no INTEGER NOT NULL CHECK(part_no>=0), payload_text TEXT NOT NULL,
 PRIMARY KEY(snapshot_id,part_no)
);
CREATE TABLE IF NOT EXISTS paired_nav_hot_releases_v1 (
 snapshot_id TEXT PRIMARY KEY, payload_checksum TEXT NOT NULL, approval_id TEXT NOT NULL CHECK(length(trim(approval_id))>0),
 recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TRIGGER IF NOT EXISTS paired_nav_cold_objects_v1_no_update BEFORE UPDATE ON paired_nav_cold_objects_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_cold_objects_v1_no_delete BEFORE DELETE ON paired_nav_cold_objects_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_cold_objects_v1_no_replace BEFORE INSERT ON paired_nav_cold_objects_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_cold_objects_v1 p WHERE p.snapshot_id=NEW.snapshot_id)
BEGIN SELECT RAISE(IGNORE) WHERE EXISTS(SELECT 1 FROM paired_nav_cold_objects_v1 p WHERE p.snapshot_id=NEW.snapshot_id AND p.payload_checksum=NEW.payload_checksum AND p.object_key=NEW.object_key AND p.payload_bytes=NEW.payload_bytes AND p.original_part_count=NEW.original_part_count AND p.view_kind=NEW.view_kind AND p.view_checksum=NEW.view_checksum AND p.view_part_count=NEW.view_part_count); SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_cold_views_v1_no_update BEFORE UPDATE ON paired_nav_cold_views_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_cold_views_v1_no_delete BEFORE DELETE ON paired_nav_cold_views_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_cold_views_v1_no_replace BEFORE INSERT ON paired_nav_cold_views_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_cold_views_v1 p WHERE p.snapshot_id=NEW.snapshot_id AND p.part_no=NEW.part_no)
BEGIN SELECT RAISE(IGNORE) WHERE EXISTS(SELECT 1 FROM paired_nav_cold_views_v1 p WHERE p.snapshot_id=NEW.snapshot_id AND p.part_no=NEW.part_no AND p.payload_text=NEW.payload_text); SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_hot_releases_v1_no_update BEFORE UPDATE ON paired_nav_hot_releases_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_hot_releases_v1_no_delete BEFORE DELETE ON paired_nav_hot_releases_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_hot_releases_v1_no_replace BEFORE INSERT ON paired_nav_hot_releases_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_hot_releases_v1 p WHERE p.snapshot_id=NEW.snapshot_id)
BEGIN SELECT RAISE(IGNORE) WHERE EXISTS(SELECT 1 FROM paired_nav_hot_releases_v1 p WHERE p.snapshot_id=NEW.snapshot_id AND p.payload_checksum=NEW.payload_checksum AND p.approval_id=NEW.approval_id); SELECT RAISE(ABORT,'paired_nav_immutable_cold'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_hot_release_proof BEFORE INSERT ON paired_nav_hot_releases_v1
WHEN NOT EXISTS(SELECT 1 FROM paired_nav_cold_objects_v1 c JOIN paired_nav_frozen_manifests_v1 m ON m.snapshot_id=c.snapshot_id
 WHERE c.snapshot_id=NEW.snapshot_id AND c.payload_checksum=NEW.payload_checksum AND m.payload_checksum=c.payload_checksum)
BEGIN SELECT RAISE(ABORT,'paired_nav_hot_release_proof_missing'); END;
DROP TRIGGER IF EXISTS paired_nav_parts_no_delete_v1;
CREATE TRIGGER paired_nav_parts_no_delete_v1 BEFORE DELETE ON paired_nav_frozen_parts_v1
WHEN NOT EXISTS(SELECT 1 FROM paired_nav_hot_releases_v1 r JOIN paired_nav_cold_objects_v1 c ON c.snapshot_id=r.snapshot_id
 JOIN paired_nav_frozen_manifests_v1 m ON m.snapshot_id=c.snapshot_id
 WHERE r.snapshot_id=OLD.snapshot_id AND r.payload_checksum=c.payload_checksum AND c.payload_checksum=m.payload_checksum)
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_part'); END;

CREATE TRIGGER IF NOT EXISTS paired_nav_parts_retired_no_insert BEFORE INSERT ON paired_nav_frozen_parts_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_hot_releases_v1 r WHERE r.snapshot_id=NEW.snapshot_id)
BEGIN SELECT RAISE(ABORT,'paired_nav_hot_copy_retired'); END;

-- Preserve incomplete writes as forensic fragments, never as a valid NAV snapshot.
CREATE TABLE IF NOT EXISTS paired_nav_orphan_archives_v1 (
 snapshot_id TEXT PRIMARY KEY,
 fragment_checksum TEXT NOT NULL CHECK(length(fragment_checksum)=64),
 object_key TEXT NOT NULL,
 object_bytes INTEGER NOT NULL CHECK(object_bytes>0),
 fragment_count INTEGER NOT NULL CHECK(fragment_count>0),
 verified_at TEXT NOT NULL,
 retain_until TEXT NOT NULL,
 approval_id TEXT NOT NULL CHECK(length(trim(approval_id))>0),
 CHECK(julianday(retain_until)>=julianday(verified_at)+3650)
);
CREATE TRIGGER IF NOT EXISTS paired_nav_orphan_archive_no_update BEFORE UPDATE ON paired_nav_orphan_archives_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_orphan_archive'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_orphan_archive_no_delete BEFORE DELETE ON paired_nav_orphan_archives_v1
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_orphan_archive'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_orphan_archive_guard BEFORE INSERT ON paired_nav_orphan_archives_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_frozen_manifests_v1 WHERE snapshot_id=NEW.snapshot_id)
 OR (SELECT COUNT(*) FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=NEW.snapshot_id)<>NEW.fragment_count
 OR COALESCE((SELECT MIN(part_no) FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=NEW.snapshot_id),-1)<>0
 OR COALESCE((SELECT MAX(part_no) FROM paired_nav_frozen_parts_v1 WHERE snapshot_id=NEW.snapshot_id),-1)<>NEW.fragment_count-1
BEGIN SELECT RAISE(ABORT,'paired_nav_orphan_source_changed'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_orphan_archive_no_replace BEFORE INSERT ON paired_nav_orphan_archives_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_orphan_archives_v1 WHERE snapshot_id=NEW.snapshot_id)
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_orphan_archive'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_orphan_retired_no_part BEFORE INSERT ON paired_nav_frozen_parts_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_orphan_archives_v1 WHERE snapshot_id=NEW.snapshot_id)
BEGIN SELECT RAISE(ABORT,'paired_nav_orphan_retired'); END;
CREATE TRIGGER IF NOT EXISTS paired_nav_orphan_retired_no_manifest BEFORE INSERT ON paired_nav_frozen_manifests_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_orphan_archives_v1 WHERE snapshot_id=NEW.snapshot_id)
BEGIN SELECT RAISE(ABORT,'paired_nav_orphan_cannot_become_snapshot'); END;
DROP TRIGGER IF EXISTS paired_nav_parts_no_delete_v1;
CREATE TRIGGER IF NOT EXISTS paired_nav_parts_no_delete_v1 BEFORE DELETE ON paired_nav_frozen_parts_v1
WHEN NOT EXISTS(SELECT 1 FROM paired_nav_hot_releases_v1 r JOIN paired_nav_cold_objects_v1 c ON c.snapshot_id=r.snapshot_id
 JOIN paired_nav_frozen_manifests_v1 m ON m.snapshot_id=c.snapshot_id
 WHERE r.snapshot_id=OLD.snapshot_id AND r.payload_checksum=c.payload_checksum AND c.payload_checksum=m.payload_checksum)
 AND NOT EXISTS(SELECT 1 FROM paired_nav_orphan_archives_v1 a
 WHERE a.snapshot_id=OLD.snapshot_id AND OLD.part_no>=0 AND OLD.part_no<a.fragment_count
 AND NOT EXISTS(SELECT 1 FROM paired_nav_frozen_manifests_v1 m WHERE m.snapshot_id=a.snapshot_id))
BEGIN SELECT RAISE(ABORT,'paired_nav_immutable_part'); END;

-- A receipt is inserted in the SAME source D1 transaction as exact row deletion.
CREATE TABLE IF NOT EXISTS learning_retention_releases_v1 (
 artifact_id TEXT PRIMARY KEY,
 checksum TEXT NOT NULL,
 dataset_id TEXT NOT NULL,
 row_count INTEGER NOT NULL CHECK(row_count > 0 AND row_count <= 250),
 released_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TRIGGER IF NOT EXISTS learning_retention_releases_v1_immutable_update
 BEFORE UPDATE ON learning_retention_releases_v1 BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;
CREATE TRIGGER IF NOT EXISTS learning_retention_releases_v1_immutable_delete
 BEFORE DELETE ON learning_retention_releases_v1 BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;
CREATE TRIGGER IF NOT EXISTS learning_retention_releases_v1_immutable_replace
 BEFORE INSERT ON learning_retention_releases_v1 WHEN EXISTS(SELECT 1 FROM learning_retention_releases_v1 WHERE artifact_id=NEW.artifact_id)
 BEGIN SELECT RAISE(ABORT,'retention_release_immutable'); END;


CREATE INDEX IF NOT EXISTS idx_learning_retention_release_lookup
ON learning_retention_releases_v1(dataset_id,released_at,artifact_id);

-- Paper-stage authority is independent of statistical NAV adoption.
-- Existing active strategy weights stay unchanged; V7 can no longer publish replacements.
SELECT CASE WHEN NOT EXISTS(
  SELECT 1 FROM strategy_route_calibration_head_v1
   WHERE singleton_id=1 AND artifact_version<>'strategy-route-nav-adoption-v1')
THEN 1 ELSE json('legacy_route_head_requires_review') END;
CREATE TABLE IF NOT EXISTS strategy_replacement_authority_v1 (
  singleton_id INTEGER PRIMARY KEY CHECK (singleton_id=1),
  owner TEXT NOT NULL CHECK (owner='original_paired_daily_nav'),
  effective_at TEXT NOT NULL DEFAULT (STRFTIME('%Y-%m-%dT%H:%M:%fZ','now')),
  reason TEXT NOT NULL CHECK (reason='paper_nav_governance_cutover')
);
INSERT OR IGNORE INTO strategy_replacement_authority_v1 (singleton_id,owner,reason)
VALUES (1,'original_paired_daily_nav','paper_nav_governance_cutover');
CREATE TRIGGER IF NOT EXISTS strategy_replacement_authority_no_update_v1
BEFORE UPDATE ON strategy_replacement_authority_v1
BEGIN SELECT RAISE(ABORT,'strategy_replacement_authority_immutable'); END;
CREATE TRIGGER IF NOT EXISTS strategy_replacement_authority_no_delete_v1
BEFORE DELETE ON strategy_replacement_authority_v1
BEGIN SELECT RAISE(ABORT,'strategy_replacement_authority_immutable'); END;
CREATE TRIGGER IF NOT EXISTS strategy_route_nav_only_head_insert_v1
BEFORE INSERT ON strategy_route_calibration_head_v1
WHEN EXISTS(SELECT 1 FROM strategy_replacement_authority_v1 WHERE singleton_id=1)
  AND NEW.artifact_version<>'strategy-route-nav-adoption-v1'
BEGIN SELECT RAISE(ABORT,'strategy_route_nav_only_publication'); END;
CREATE TRIGGER IF NOT EXISTS strategy_route_nav_only_head_update_v1
BEFORE UPDATE ON strategy_route_calibration_head_v1
WHEN EXISTS(SELECT 1 FROM strategy_replacement_authority_v1 WHERE singleton_id=1)
  AND NEW.artifact_version<>'strategy-route-nav-adoption-v1'
BEGIN SELECT RAISE(ABORT,'strategy_route_nav_only_publication'); END;
CREATE TRIGGER IF NOT EXISTS strategy_marginal_edge_nav_only_head_insert_v1
BEFORE INSERT ON strategy_marginal_edge_head_v4
WHEN NEW.owner_key='production'
  AND EXISTS(SELECT 1 FROM strategy_replacement_authority_v1 WHERE singleton_id=1)
BEGIN SELECT RAISE(ABORT,'strategy_marginal_edge_nav_only_publication'); END;
CREATE TRIGGER IF NOT EXISTS strategy_marginal_edge_nav_only_head_update_v1
BEFORE UPDATE ON strategy_marginal_edge_head_v4
WHEN NEW.owner_key='production'
  AND EXISTS(SELECT 1 FROM strategy_replacement_authority_v1 WHERE singleton_id=1)
BEGIN SELECT RAISE(ABORT,'strategy_marginal_edge_nav_only_publication'); END;

-- Immutable activation of one never-started native successor. No historical NAV transfer.
CREATE TABLE IF NOT EXISTS paired_native_prestart_successions_v1 (
 old_snapshot_id TEXT PRIMARY KEY,
 new_snapshot_id TEXT NOT NULL UNIQUE,
 old_pair_id TEXT NOT NULL UNIQUE,
 new_pair_id TEXT NOT NULL UNIQUE,
 payload_json TEXT NOT NULL,
 payload_checksum TEXT NOT NULL,
 recorded_at TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS paired_native_prestart_no_update_v1 BEFORE UPDATE ON paired_native_prestart_successions_v1 BEGIN SELECT RAISE(ABORT,'paired_native_immutable_prestart'); END;
CREATE TRIGGER IF NOT EXISTS paired_native_prestart_no_delete_v1 BEFORE DELETE ON paired_native_prestart_successions_v1 BEGIN SELECT RAISE(ABORT,'paired_native_immutable_prestart'); END;
CREATE TRIGGER IF NOT EXISTS paired_native_prestart_no_replace_v1 BEFORE INSERT ON paired_native_prestart_successions_v1 WHEN EXISTS(SELECT 1 FROM paired_native_prestart_successions_v1 WHERE old_snapshot_id=NEW.old_snapshot_id OR new_snapshot_id=NEW.new_snapshot_id OR old_pair_id=NEW.old_pair_id OR new_pair_id=NEW.new_pair_id) BEGIN
 SELECT CASE WHEN EXISTS(SELECT 1 FROM paired_native_prestart_successions_v1 WHERE old_snapshot_id=NEW.old_snapshot_id AND new_snapshot_id=NEW.new_snapshot_id AND old_pair_id=NEW.old_pair_id AND new_pair_id=NEW.new_pair_id AND payload_json=NEW.payload_json AND payload_checksum=NEW.payload_checksum) THEN RAISE(IGNORE) ELSE RAISE(ABORT,'paired_native_immutable_prestart') END;
END;

-- Compact eligible-replay index: evaluate large JSON predicates on writes, not every reward read.
-- The reward SELECT and its cost/eligibility/known-at rules are unchanged.
CREATE INDEX IF NOT EXISTS idx_s12_replay_reward_evidence_v1
ON s12_replay_trade_outcomes (
  json_extract(detail_json, '$.replay_diagnostics.replay_engine_signature'),
  signal_date,
  pnl_pct,
  date(json_extract(detail_json, '$.replay_diagnostics.outcome_known_date'))
)
WHERE signal_date IS NOT NULL
  AND sample_eligible=1
  AND source='s12_multisession_structure_replay_v3'
  AND pnl_pct IS NOT NULL
  AND json_extract(detail_json, '$.schema_version')='s12-replay-trade-outcome-v3'
  AND json_extract(detail_json, '$.observation_kind')='executed';

-- Derived state is published only with the exact source DELETE + immutable release receipt.
CREATE INDEX IF NOT EXISTS idx_learning_release_dataset_v1
 ON learning_retention_releases_v1(dataset_id,artifact_id,checksum,row_count);
CREATE TABLE IF NOT EXISTS s12_replay_cold_batches_v1 (
 artifact_id TEXT PRIMARY KEY REFERENCES learning_retention_releases_v1(artifact_id) DEFERRABLE INITIALLY DEFERRED,
 source_checksum TEXT NOT NULL,
 row_count INTEGER NOT NULL CHECK(row_count > 0 AND row_count <= 250),
 rows_checksum TEXT NOT NULL,
 projection_artifact_id TEXT NOT NULL UNIQUE,
 projection_key TEXT NOT NULL,
 projection_checksum TEXT NOT NULL,
 projection_bytes INTEGER NOT NULL CHECK(projection_bytes > 0 AND projection_bytes <= 7340032),
 cost_bps REAL NOT NULL CHECK(cost_bps >= 0)
);
CREATE TABLE IF NOT EXISTS s12_replay_cold_identities_v1 (
 id INTEGER PRIMARY KEY,
 artifact_id TEXT NOT NULL REFERENCES s12_replay_cold_batches_v1(artifact_id),
 symbol TEXT NOT NULL,
 signal_date TEXT,
 trade_date TEXT NOT NULL,
 setup_id TEXT,
 row_checksum TEXT NOT NULL,
 producer_checksum TEXT NOT NULL,
 sample_eligible INTEGER NOT NULL,
 source TEXT NOT NULL,
 status_json TEXT NOT NULL CHECK(json_valid(status_json)),
 UNIQUE(symbol,trade_date,setup_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_s12_cold_signal_setup_v1
 ON s12_replay_cold_identities_v1(symbol,signal_date,setup_id) WHERE signal_date IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_s12_cold_identity_artifact_v1 ON s12_replay_cold_identities_v1(artifact_id);
CREATE INDEX IF NOT EXISTS idx_s12_cold_signal_symbol_v1 ON s12_replay_cold_identities_v1(signal_date,symbol);
CREATE TABLE IF NOT EXISTS s12_replay_cold_rewards_v1 (
 artifact_id TEXT NOT NULL REFERENCES s12_replay_cold_batches_v1(artifact_id),
 signal_date TEXT NOT NULL,
 outcome_known_date TEXT NOT NULL,
 engine_signature TEXT NOT NULL,
 samples INTEGER NOT NULL CHECK(samples > 0),
 hits INTEGER NOT NULL CHECK(hits >= 0 AND hits <= samples),
 reward_sum REAL NOT NULL,
 PRIMARY KEY(artifact_id,signal_date,outcome_known_date,engine_signature)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_s12_cold_reward_engine_date_v1
 ON s12_replay_cold_rewards_v1(engine_signature,signal_date,outcome_known_date);
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_batches_v1_immutable_update BEFORE UPDATE ON s12_replay_cold_batches_v1
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_batches_v1_immutable_delete BEFORE DELETE ON s12_replay_cold_batches_v1
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_batches_v1_immutable_replace BEFORE INSERT ON s12_replay_cold_batches_v1
 WHEN EXISTS(SELECT 1 FROM s12_replay_cold_batches_v1 WHERE artifact_id=NEW.artifact_id)
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_identities_v1_immutable_update BEFORE UPDATE ON s12_replay_cold_identities_v1
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_identities_v1_immutable_delete BEFORE DELETE ON s12_replay_cold_identities_v1
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_identities_v1_immutable_replace BEFORE INSERT ON s12_replay_cold_identities_v1
 WHEN EXISTS(SELECT 1 FROM s12_replay_cold_identities_v1 WHERE id=NEW.id)
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_rewards_v1_immutable_update BEFORE UPDATE ON s12_replay_cold_rewards_v1
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_rewards_v1_immutable_delete BEFORE DELETE ON s12_replay_cold_rewards_v1
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_rewards_v1_immutable_replace BEFORE INSERT ON s12_replay_cold_rewards_v1
 WHEN EXISTS(SELECT 1 FROM s12_replay_cold_rewards_v1 WHERE artifact_id=NEW.artifact_id AND signal_date=NEW.signal_date AND outcome_known_date=NEW.outcome_known_date AND engine_signature=NEW.engine_signature)
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_immutable'); END;
-- Per-row identity, not a day-level freeze; NULL setup keys retain SQLite UNIQUE semantics.
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_key_insert_v1 BEFORE INSERT ON s12_replay_trade_outcomes
 WHEN EXISTS(SELECT 1 FROM s12_replay_cold_identities_v1 c
  WHERE c.id=NEW.id OR (c.symbol=NEW.symbol AND c.setup_id=NEW.setup_id
   AND (c.trade_date=NEW.trade_date OR c.signal_date=NEW.signal_date)))
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_archived_key'); END;
-- Per-row identity, not a day-level freeze; NULL setup keys retain SQLite UNIQUE semantics.
CREATE TRIGGER IF NOT EXISTS s12_replay_cold_key_update_v1 BEFORE UPDATE ON s12_replay_trade_outcomes
 WHEN EXISTS(SELECT 1 FROM s12_replay_cold_identities_v1 c
  WHERE c.id=NEW.id OR (c.symbol=NEW.symbol AND c.setup_id=NEW.setup_id
   AND (c.trade_date=NEW.trade_date OR c.signal_date=NEW.signal_date)))
 BEGIN SELECT RAISE(ABORT,'retention_s12_replay_archived_key'); END;

-- Bounded calibration scratch; source tables and cold release authority are unchanged.
CREATE TABLE IF NOT EXISTS s12_calibration_work_v1 (
 run_id TEXT PRIMARY KEY, run_date TEXT NOT NULL, cadence TEXT NOT NULL,
 start_date TEXT NOT NULL, snapshot_at TEXT NOT NULL, contract TEXT NOT NULL,
 phase TEXT NOT NULL CHECK(phase IN ('reading','ready','committed','deferred','expired')),
 revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0), commit_token TEXT NOT NULL,
 cold_upper INTEGER NOT NULL, cold_batches INTEGER NOT NULL, cold_rows INTEGER NOT NULL,
 checkpoint_json TEXT CHECK(checkpoint_json IS NULL OR json_valid(checkpoint_json)),
 retained_rows INTEGER NOT NULL DEFAULT 0 CHECK(retained_rows BETWEEN 0 AND 100000),
 retained_bytes INTEGER NOT NULL DEFAULT 0 CHECK(retained_bytes BETWEEN 0 AND 67108864),
 capture_valid INTEGER NOT NULL CHECK(capture_valid=1),
 scratch_valid INTEGER NOT NULL DEFAULT 1 CHECK(scratch_valid=1),
 updated_at TEXT NOT NULL
);
CREATE TRIGGER IF NOT EXISTS s12_calibration_work_identity_v1 BEFORE UPDATE ON s12_calibration_work_v1
 WHEN NEW.run_id IS NOT OLD.run_id OR NEW.run_date IS NOT OLD.run_date OR NEW.cadence IS NOT OLD.cadence
 OR NEW.start_date IS NOT OLD.start_date OR NEW.snapshot_at IS NOT OLD.snapshot_at OR NEW.contract IS NOT OLD.contract
 OR NEW.cold_upper IS NOT OLD.cold_upper OR NEW.cold_batches IS NOT OLD.cold_batches OR NEW.cold_rows IS NOT OLD.cold_rows
 OR (OLD.phase IN ('committed','deferred','expired') AND NEW.phase<>OLD.phase)
 BEGIN SELECT RAISE(ABORT,'s12_calibration_frozen_identity'); END;
CREATE TRIGGER IF NOT EXISTS s12_calibration_work_no_delete_v1 BEFORE DELETE ON s12_calibration_work_v1
 BEGIN SELECT RAISE(ABORT,'s12_calibration_work_receipt_required'); END;
CREATE TABLE IF NOT EXISTS s12_calibration_work_rows_v1 (
 run_id TEXT NOT NULL REFERENCES s12_calibration_work_v1(run_id), id INTEGER NOT NULL,
 row_json TEXT NOT NULL CHECK(json_valid(row_json)), payload_bytes INTEGER NOT NULL CHECK(payload_bytes BETWEEN 1 AND 32768),
 PRIMARY KEY(run_id,id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS s12_calibration_work_lifecycle_v1 (
 run_id TEXT NOT NULL REFERENCES s12_calibration_work_v1(run_id), business_date TEXT NOT NULL,
 state TEXT NOT NULL, updated_at TEXT, PRIMARY KEY(run_id,business_date)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS s12_calibration_work_censor_v1 (
 run_id TEXT NOT NULL REFERENCES s12_calibration_work_v1(run_id), signal_key TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('complete','pending','recent','stale','missing','ignored')),
 rows INTEGER NOT NULL CHECK(rows>=0), PRIMARY KEY(run_id,signal_key,kind)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS s12_calibration_work_rows_immutable_v1 BEFORE UPDATE ON s12_calibration_work_rows_v1
 BEGIN SELECT RAISE(ABORT,'s12_calibration_frozen_row'); END;
CREATE TRIGGER IF NOT EXISTS s12_calibration_work_lifecycle_immutable_v1 BEFORE UPDATE ON s12_calibration_work_lifecycle_v1
 BEGIN SELECT RAISE(ABORT,'s12_calibration_frozen_lifecycle'); END;

CREATE TABLE IF NOT EXISTS s12_calibration_work_current_v1 (
 canonical_run_id TEXT PRIMARY KEY, work_id TEXT NOT NULL UNIQUE
);

CREATE INDEX IF NOT EXISTS idx_s12_calibration_work_progress_v1 ON s12_calibration_work_v1(phase,updated_at);
-- INSERT OR REPLACE must not bypass immutable UPDATE guards when recursive_triggers is off.
CREATE TRIGGER IF NOT EXISTS s12_calibration_work_no_replace_v1 BEFORE INSERT ON s12_calibration_work_v1
 WHEN EXISTS(SELECT 1 FROM s12_calibration_work_v1 WHERE run_id=NEW.run_id)
 BEGIN SELECT RAISE(ABORT,'s12_calibration_frozen_identity'); END;
CREATE TRIGGER IF NOT EXISTS s12_calibration_work_rows_no_replace_v1 BEFORE INSERT ON s12_calibration_work_rows_v1
 WHEN EXISTS(SELECT 1 FROM s12_calibration_work_rows_v1 WHERE run_id=NEW.run_id AND id=NEW.id)
 BEGIN SELECT RAISE(ABORT,'s12_calibration_frozen_row'); END;
CREATE TRIGGER IF NOT EXISTS s12_calibration_work_lifecycle_no_replace_v1 BEFORE INSERT ON s12_calibration_work_lifecycle_v1
 WHEN EXISTS(SELECT 1 FROM s12_calibration_work_lifecycle_v1 WHERE run_id=NEW.run_id AND business_date=NEW.business_date)
 BEGIN SELECT RAISE(ABORT,'s12_calibration_frozen_lifecycle'); END;

-- Learning 0079 (L-3a): decision_log released-date floor marker and old-date writer guard.
CREATE TRIGGER IF NOT EXISTS learning_release_floor_marker_v1
 BEFORE INSERT ON learning_retention_releases_v1
 WHEN NEW.dataset_id='strategy_decision_log:released_floor'
  AND (NEW.artifact_id NOT GLOB 'released-floor:strategy_decision_log:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'
   OR EXISTS(SELECT 1 FROM learning_retention_releases_v1
     WHERE dataset_id='strategy_decision_log:released_floor' AND artifact_id>=NEW.artifact_id))
 BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;
CREATE TRIGGER IF NOT EXISTS strategy_decision_log_released_date_insert_v1
 BEFORE INSERT ON strategy_decision_log
 WHEN NEW.date < (SELECT substr(MAX(artifact_id),38) FROM learning_retention_releases_v1
   WHERE dataset_id='strategy_decision_log:released_floor')
 BEGIN SELECT RAISE(ABORT,'retention_decision_log_released_date'); END;
CREATE TRIGGER IF NOT EXISTS strategy_decision_log_released_date_update_v1
 BEFORE UPDATE OF date ON strategy_decision_log
 WHEN NEW.date < (SELECT substr(MAX(artifact_id),38) FROM learning_retention_releases_v1
   WHERE dataset_id='strategy_decision_log:released_floor')
 BEGIN SELECT RAISE(ABORT,'retention_decision_log_released_date'); END;

-- Synced from domain-migrations/learning; rewritten by scripts/build-domain-schemas.mjs (do not edit by hand).

CREATE TABLE IF NOT EXISTS strategy_production_policy_history_v1 (
  policy_id TEXT NOT NULL,
  knowledge_cutoff_date TEXT NOT NULL,
  version INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('active')),
  strategy_weights_json TEXT NOT NULL,
  quarantined_strategy_ids_json TEXT NOT NULL DEFAULT '[]',
  candidate_ready_strategy_ids_json TEXT NOT NULL DEFAULT '[]',
  base_weight_source TEXT NOT NULL,
  base_weight_run_id TEXT,
  evidence_json TEXT NOT NULL,
  canonical_payload TEXT NOT NULL,
  checksum TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT (STRFTIME('%Y-%m-%dT%H:%M:%fZ', 'now')),
  PRIMARY KEY(policy_id, knowledge_cutoff_date, checksum)
);

CREATE INDEX IF NOT EXISTS idx_strategy_production_policy_history_v1_cutoff
  ON strategy_production_policy_history_v1(policy_id, status, knowledge_cutoff_date DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS adaptive_meta_policy_decisions (
  decision_id TEXT PRIMARY KEY,
  run_date TEXT NOT NULL,
  candidate_policy_id TEXT,
  method TEXT,
  decision TEXT NOT NULL CHECK(decision IN (
    'reject','observe','promote_canary','promote_active','retain_canary','retain_active','rollback'
  )),
  reason TEXT NOT NULL,
  phase TEXT NOT NULL CHECK(phase IN ('inactive','observing','canary','active','rolled_back')),
  consecutive_passes INTEGER NOT NULL DEFAULT 0,
  previous_policy_id TEXT,
  serving_policy_id TEXT,
  apply_status TEXT NOT NULL CHECK(apply_status IN ('pending_apply','applied','failed')),
  apply_error TEXT,
  failed_checks_json TEXT NOT NULL DEFAULT '[]' CHECK(json_valid(failed_checks_json)),
  evidence_json TEXT NOT NULL DEFAULT '{}' CHECK(json_valid(evidence_json)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_adaptive_meta_policy_decisions_run
  ON adaptive_meta_policy_decisions(run_date DESC, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_adaptive_meta_policy_decisions_status
  ON adaptive_meta_policy_decisions(apply_status, phase, run_date DESC);

CREATE TABLE IF NOT EXISTS active8_oof_freshness_sla (
  decision_key TEXT PRIMARY KEY,
  task TEXT NOT NULL,
  run_id TEXT,
  attempt_id TEXT,
  run_date TEXT,
  cadence TEXT,
  status TEXT NOT NULL CHECK(status IN ('fresh', 'failed', 'missing')),
  reason TEXT NOT NULL,
  expected_max_date TEXT,
  effective_max_date TEXT,
  cohort_id TEXT,
  prep_manifest_checksum TEXT,
  callback_status TEXT NOT NULL,
  observed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_active8_oof_freshness_sla_status_date
  ON active8_oof_freshness_sla(status, run_date, observed_at);

CREATE INDEX IF NOT EXISTS idx_active8_oof_freshness_sla_task_date
  ON active8_oof_freshness_sla(task, run_date, observed_at);

CREATE TABLE IF NOT EXISTS strategy_adaptive_policy_history_v2 (
  policy_id TEXT NOT NULL,
  version TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('shadow','candidate','active','retired')),
  knowledge_cutoff_date TEXT NOT NULL,
  strategy_weights_json TEXT NOT NULL DEFAULT '{}',
  threshold_deltas_json TEXT NOT NULL DEFAULT '{}',
  lifecycle_recommendations_json TEXT NOT NULL DEFAULT '{}',
  evidence_json TEXT NOT NULL DEFAULT '{}',
  state_hash TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (policy_id, knowledge_cutoff_date, state_hash)
);

CREATE INDEX IF NOT EXISTS idx_strategy_adaptive_policy_history_v2_pit
  ON strategy_adaptive_policy_history_v2(policy_id, status, knowledge_cutoff_date DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS active8_oof_forward_extension_coverage (
  cohort_id TEXT NOT NULL,
  extension_manifest_checksum TEXT NOT NULL,
  artifact_kind TEXT NOT NULL CHECK(
    artifact_kind IN ('allocator_ev_snapshots', 'l4_predictions')
  ),
  base_manifest_checksum TEXT NOT NULL,
  extension_manifest_path TEXT NOT NULL,
  knowledge_cutoff_date TEXT NOT NULL,
  min_date TEXT NOT NULL,
  max_date TEXT NOT NULL,
  date_count INTEGER NOT NULL CHECK(date_count >= 0),
  row_count INTEGER NOT NULL CHECK(row_count >= 0),
  date_checksum TEXT NOT NULL,
  coverage_status TEXT NOT NULL CHECK(coverage_status IN ('verified', 'partial')),
  promotion_eligible INTEGER NOT NULL DEFAULT 0 CHECK(promotion_eligible = 0),
  training_dispatched INTEGER NOT NULL DEFAULT 0 CHECK(training_dispatched = 0),
  policy_version TEXT NOT NULL,
  verified_at TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, expected_date_count INTEGER NOT NULL DEFAULT 0 CHECK(expected_date_count >= 0), not_evaluable_date_count INTEGER NOT NULL DEFAULT 0 CHECK(not_evaluable_date_count >= 0), date_eligibility_json TEXT NOT NULL DEFAULT '{}',
  PRIMARY KEY(cohort_id, extension_manifest_checksum, artifact_kind)
);

CREATE INDEX IF NOT EXISTS idx_active8_oof_forward_coverage_freshness
  ON active8_oof_forward_extension_coverage(artifact_kind, coverage_status, max_date DESC, knowledge_cutoff_date);

CREATE TABLE IF NOT EXISTS expected_return_shadow_evaluation_packets (
  evaluation_id TEXT NOT NULL PRIMARY KEY,
  identity_schema_version TEXT NOT NULL CHECK(identity_schema_version IN (
    'expected-return-shadow-evaluation-identity-legacy-v1',
    'expected-return-shadow-evaluation-identity-v2'
  )),
  subject_artifact_checksum TEXT
    CHECK(subject_artifact_checksum IS NULL OR length(subject_artifact_checksum) = 64),
  evaluator_contract_checksum TEXT
    CHECK(evaluator_contract_checksum IS NULL OR length(evaluator_contract_checksum) = 64),
  business_date TEXT NOT NULL,
  cohort_id TEXT NOT NULL,
  base_manifest_checksum TEXT NOT NULL CHECK(length(base_manifest_checksum) = 64),
  extension_manifest_checksum TEXT NOT NULL CHECK(length(extension_manifest_checksum) = 64),
  model_name TEXT NOT NULL CHECK(model_name IN ('l4_alpha_ev','allocator_ev_fusion')),
  model_version TEXT NOT NULL,
  oof_min_date TEXT NOT NULL,
  oof_max_date TEXT NOT NULL,
  oof_date_count INTEGER NOT NULL CHECK(oof_date_count > 0),
  oof_row_count INTEGER NOT NULL CHECK(oof_row_count > 0),
  quality_decision TEXT NOT NULL,
  policy_decision TEXT NOT NULL CHECK(policy_decision = 'shadow_only'),
  validation_packet_json TEXT NOT NULL CHECK(json_valid(validation_packet_json)),
  artifact_path TEXT NOT NULL,
  artifact_checksum TEXT NOT NULL CHECK(length(artifact_checksum) = 64),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_expected_return_shadow_eval_owner_date
  ON expected_return_shadow_evaluation_packets(
    model_name, business_date DESC, oof_max_date DESC, updated_at DESC
  );

CREATE INDEX IF NOT EXISTS idx_expected_return_shadow_eval_cohort
  ON expected_return_shadow_evaluation_packets(
    cohort_id, extension_manifest_checksum, model_name
  );

CREATE INDEX IF NOT EXISTS idx_expected_return_shadow_eval_identity_v2
  ON expected_return_shadow_evaluation_packets(
    model_name, subject_artifact_checksum, evaluator_contract_checksum, artifact_checksum
  );

CREATE TABLE IF NOT EXISTS price_horizon_labels_v2 (
  stock_id INTEGER NOT NULL,
  price_date TEXT NOT NULL,
  horizon_days INTEGER NOT NULL CHECK(horizon_days IN (3,5,10)),
  entry_date TEXT NOT NULL,
  entry_raw_open REAL NOT NULL,
  entry_adjustment_factor REAL NOT NULL,
  exit_date TEXT NOT NULL,
  exit_raw_close REAL NOT NULL,
  exit_adjustment_factor REAL NOT NULL,
  outcome_known_date TEXT NOT NULL,
  source TEXT NOT NULL,
  projection_version TEXT NOT NULL,
  materialized_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(stock_id, price_date, horizon_days),
  CHECK(entry_date > price_date),
  CHECK(exit_date >= entry_date),
  CHECK(outcome_known_date = exit_date),
  CHECK(entry_raw_open > 0), CHECK(exit_raw_close > 0),
  CHECK(entry_adjustment_factor > 0), CHECK(exit_adjustment_factor > 0)
);

CREATE INDEX IF NOT EXISTS idx_price_horizon_labels_v2_known
  ON price_horizon_labels_v2(horizon_days, outcome_known_date, price_date);

CREATE TABLE IF NOT EXISTS price_horizon_label_rejections_v2 (
  stock_id INTEGER NOT NULL,
  price_date TEXT NOT NULL,
  horizon_days INTEGER NOT NULL CHECK(horizon_days IN (3,5,10)),
  entry_date TEXT NOT NULL,
  exit_date TEXT NOT NULL,
  rejection_reason TEXT NOT NULL,
  source TEXT NOT NULL,
  projection_version TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(stock_id, price_date, horizon_days)
);

CREATE INDEX IF NOT EXISTS idx_price_horizon_rejections_v2_date
  ON price_horizon_label_rejections_v2(horizon_days, price_date, rejection_reason);

CREATE TABLE IF NOT EXISTS canonical_selection_outcomes_v1 (
  signal_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
  horizon_days INTEGER NOT NULL CHECK(horizon_days IN (3,5,10)),
  label_schema_version TEXT NOT NULL DEFAULT 'canonical-strategy-selection-outcome-v1',
  market_segment TEXT,
  sector TEXT,
  entry_date TEXT NOT NULL,
  exit_date TEXT NOT NULL,
  outcome_known_date TEXT NOT NULL,
  gross_return REAL NOT NULL,
  transaction_cost_bps REAL NOT NULL,
  absolute_return_net REAL NOT NULL,
  benchmark_return_net REAL NOT NULL,
  benchmark_scope TEXT NOT NULL CHECK(benchmark_scope IN ('sector','market_segment','market')),
  residual_return_net REAL NOT NULL,
  cross_section_rank REAL NOT NULL,
  adjustment_source TEXT NOT NULL,
  reference_contract_version TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(signal_date, symbol, producer_run_id, horizon_days, label_schema_version),
  CHECK(entry_date > signal_date),
  CHECK(exit_date >= entry_date),
  CHECK(outcome_known_date = exit_date)
);

CREATE INDEX IF NOT EXISTS idx_canonical_selection_outcomes_v1_known
  ON canonical_selection_outcomes_v1(horizon_days, outcome_known_date, signal_date);

CREATE INDEX IF NOT EXISTS idx_canonical_selection_outcomes_v1_strategy_join
  ON canonical_selection_outcomes_v1(signal_date, symbol, producer_run_id, horizon_days);

CREATE TABLE IF NOT EXISTS strategy_evidence_metrics_v1 (
  strategy_id TEXT NOT NULL,
  strategy_version TEXT NOT NULL,
  strategy_status TEXT NOT NULL,
  alpha_bucket TEXT NOT NULL,
  primary_horizon_days INTEGER NOT NULL CHECK(primary_horizon_days IN (3,5,10)),
  metric_name TEXT NOT NULL,
  metric_value REAL,
  metric_status TEXT NOT NULL CHECK(metric_status IN (
    'ready','insufficient_samples','dependency_pending','not_available'
  )),
  sample_count INTEGER NOT NULL DEFAULT 0 CHECK(sample_count >= 0),
  mature_dates INTEGER NOT NULL DEFAULT 0 CHECK(mature_dates >= 0),
  date_start TEXT,
  date_end TEXT,
  outcome_as_of_date TEXT NOT NULL,
  definition_version TEXT NOT NULL,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(strategy_id, strategy_version, primary_horizon_days, metric_name, outcome_as_of_date)
);

CREATE INDEX IF NOT EXISTS idx_strategy_evidence_metrics_v1_status
  ON strategy_evidence_metrics_v1(metric_status, metric_name, outcome_as_of_date DESC);

CREATE INDEX IF NOT EXISTS idx_strategy_evidence_metrics_v1_strategy
  ON strategy_evidence_metrics_v1(strategy_id, strategy_version, outcome_as_of_date DESC);

CREATE VIEW IF NOT EXISTS evidence_session_eligibility_v1 AS
SELECT
  prediction_date AS session_date,
  evidence_scope,
  cohort_id AS lineage_id,
  eligibility_status,
  reason_code,
  evidence_schema_version AS contract_version,
  assessed_knowledge_cutoff AS knowledge_cutoff,
  1 AS sample_count,
  'active8_oof_date_eligibility' AS source_table
FROM active8_oof_date_eligibility
UNION ALL
SELECT
  signal_date AS session_date,
  'strategy_route_l1_5' AS evidence_scope,
  producer_run_id AS lineage_id,
  CASE status WHEN 'eligible' THEN 'legal' WHEN 'unavailable' THEN 'illegal' ELSE 'pending' END,
  CASE
    WHEN status='eligible' THEN 'route_contract_complete'
    WHEN status='pending_maturity' THEN 'route_outcome_pending_maturity'
    ELSE COALESCE(json_extract(blocker_json, '$[0]'), 'route_contract_unavailable')
  END,
  'strategy-route-backfill-eligibility-v1' AS contract_version,
  audited_as_of_date AS knowledge_cutoff,
  mature_label_rows AS sample_count,
  'strategy_route_backfill_eligibility_v1' AS source_table
FROM strategy_route_backfill_eligibility_v1
UNION ALL
SELECT
  signal_date AS session_date,
  'strategy_multi_horizon_' || horizon_days AS evidence_scope,
  producer_run_id AS lineage_id,
  'legal' AS eligibility_status,
  'canonical_outcome_known' AS reason_code,
  label_schema_version AS contract_version,
  MAX(outcome_known_date) AS knowledge_cutoff,
  COUNT(*) AS sample_count,
  'canonical_selection_outcomes_v1' AS source_table
FROM canonical_selection_outcomes_v1
GROUP BY signal_date, producer_run_id, horizon_days, label_schema_version;

CREATE VIEW IF NOT EXISTS strategy_evidence_observations_v1 AS
SELECT
  m.rowid AS matrix_row_id,
  m.signal_date,
  m.symbol,
  m.producer_run_id,
  m.strategy_id,
  m.strategy_version,
  m.strategy_status,
  m.alpha_bucket,
  m.affinity AS legacy_binary_affinity,
  m.affinity_version AS legacy_affinity_version,
  CASE
    WHEN m.challenger_affinity_version='strategy-threshold-margin-affinity-v2'
     AND m.affinity_evidence_count>0
    THEN m.challenger_affinity
    ELSE NULL
  END AS evidence_affinity,
  CASE
    WHEN m.challenger_affinity_version='strategy-threshold-margin-affinity-v2'
     AND m.affinity_evidence_count>0
    THEN m.challenger_affinity_version
    ELSE NULL
  END AS evidence_affinity_version,
  m.affinity_evidence_count,
  m.position_weight,
  m.overlap,
  o.horizon_days,
  o.outcome_known_date,
  o.entry_date,
  o.exit_date,
  o.absolute_return_net,
  o.benchmark_return_net,
  o.residual_return_net,
  o.cross_section_rank,
  (
    SELECT a.alpha_context
    FROM allocator_ev_feature_snapshots a
    WHERE a.snapshot_date=m.signal_date AND a.symbol=m.symbol
    ORDER BY a.generated_at DESC
    LIMIT 1
  ) AS alpha_context
FROM strategy_label_matrix_v4 m
JOIN canonical_selection_outcomes_v1 o
  ON o.signal_date=m.signal_date
 AND o.symbol=m.symbol
 AND o.producer_run_id=m.producer_run_id
WHERE m.strategy_hit=1 AND m.evaluable=1;

CREATE TABLE IF NOT EXISTS expected_return_candidate_forward_evaluations (
  evaluation_id TEXT PRIMARY KEY,
  candidate_artifact_id TEXT NOT NULL,
  candidate_artifact_checksum TEXT NOT NULL CHECK(length(candidate_artifact_checksum)=64),
  model_name TEXT NOT NULL CHECK(model_name IN ('l4_alpha_ev','allocator_ev_fusion')),
  model_version TEXT NOT NULL,
  model_fingerprint TEXT NOT NULL CHECK(length(model_fingerprint)=64),
  cohort_id TEXT NOT NULL,
  source_run_date TEXT NOT NULL,
  extension_manifest_checksum TEXT NOT NULL CHECK(length(extension_manifest_checksum)=64),
  prediction_date TEXT NOT NULL CHECK(prediction_date > source_run_date),
  label_known_date TEXT NOT NULL CHECK(label_known_date > prediction_date),
  sample_count INTEGER NOT NULL CHECK(sample_count >= 0),
  prediction_corr REAL,
  baseline_corr REAL,
  corr_delta REAL,
  spread REAL,
  baseline_spread REAL,
  spread_delta REAL,
  top_return REAL,
  quality_decision TEXT NOT NULL CHECK(quality_decision IN ('PASS','DEGRADED','INSUFFICIENT')),
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(candidate_artifact_id, model_fingerprint, prediction_date)
);

CREATE INDEX IF NOT EXISTS idx_expected_return_candidate_forward_identity_date
  ON expected_return_candidate_forward_evaluations(
    candidate_artifact_id, model_fingerprint, prediction_date DESC
  );

CREATE TABLE IF NOT EXISTS expected_return_candidate_preoutcome_evaluations (
  evaluation_id TEXT PRIMARY KEY,
  candidate_artifact_id TEXT NOT NULL,
  candidate_artifact_checksum TEXT NOT NULL CHECK(length(candidate_artifact_checksum)=64),
  model_name TEXT NOT NULL CHECK(model_name IN ('l4_alpha_ev','allocator_ev_fusion')),
  model_version TEXT NOT NULL,
  model_fingerprint TEXT NOT NULL CHECK(length(model_fingerprint)=64),
  cohort_id TEXT NOT NULL,
  source_run_date TEXT NOT NULL,
  artifact_trained_until TEXT NOT NULL,
  selection_semantic_floor_date TEXT NOT NULL,
  extension_manifest_checksum TEXT NOT NULL CHECK(length(extension_manifest_checksum)=64),
  prediction_date TEXT NOT NULL CHECK(
    prediction_date > artifact_trained_until
    AND prediction_date >= selection_semantic_floor_date
  ),
  label_known_date TEXT NOT NULL CHECK(
    label_known_date > prediction_date
    AND label_known_date > source_run_date
  ),
  sample_count INTEGER NOT NULL CHECK(sample_count >= 0),
  prediction_corr REAL,
  baseline_corr REAL,
  corr_delta REAL,
  spread REAL,
  baseline_spread REAL,
  spread_delta REAL,
  top_return REAL,
  quality_decision TEXT NOT NULL CHECK(quality_decision IN ('PASS','DEGRADED','INSUFFICIENT')),
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(candidate_artifact_id, model_fingerprint, prediction_date)
);

CREATE INDEX IF NOT EXISTS idx_expected_return_candidate_preoutcome_identity_date
  ON expected_return_candidate_preoutcome_evaluations(
    candidate_artifact_id, model_fingerprint, prediction_date DESC
  );

CREATE TABLE IF NOT EXISTS ipo_shadow_candidates_v1 (
  candidate_id TEXT PRIMARY KEY, registered_at TEXT NOT NULL,
  model_json TEXT NOT NULL CHECK(json_valid(model_json)), model_checksum TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ipo_shadow_predictions_v1 (
  candidate_id TEXT NOT NULL, signal_date TEXT NOT NULL, stock_id INTEGER NOT NULL,
  symbol TEXT NOT NULL, frozen_at TEXT NOT NULL, input_json TEXT NOT NULL CHECK(json_valid(input_json)),
  input_checksum TEXT NOT NULL, ipo_ev REAL NOT NULL, l4_ev REAL, l4_artifact TEXT,
  PRIMARY KEY(candidate_id,signal_date,stock_id)
);

CREATE TABLE IF NOT EXISTS ipo_shadow_batches_v1 (
  candidate_id TEXT NOT NULL, signal_date TEXT NOT NULL, source_run_id TEXT NOT NULL,
  frozen_at TEXT NOT NULL, row_count INTEGER NOT NULL CHECK(row_count>0), input_checksum TEXT NOT NULL,
  PRIMARY KEY(candidate_id,signal_date)
);

CREATE TABLE IF NOT EXISTS ipo_shadow_daily_evaluations_v1 (
  evaluation_id TEXT PRIMARY KEY, candidate_id TEXT NOT NULL, signal_date TEXT NOT NULL,
  business_date TEXT NOT NULL, evaluator_version TEXT NOT NULL, labels_checksum TEXT NOT NULL,
  metrics_json TEXT NOT NULL CHECK(json_valid(metrics_json)), evaluated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_ipo_shadow_evaluations_date
  ON ipo_shadow_daily_evaluations_v1(candidate_id,signal_date,evaluated_at DESC);

CREATE TRIGGER IF NOT EXISTS ipo_candidate_immutable BEFORE UPDATE ON ipo_shadow_candidates_v1
BEGIN SELECT RAISE(ABORT,'ipo_candidate_immutable'); END;

CREATE TRIGGER IF NOT EXISTS ipo_prediction_immutable BEFORE UPDATE ON ipo_shadow_predictions_v1
BEGIN SELECT RAISE(ABORT,'ipo_prediction_immutable'); END;

CREATE TRIGGER IF NOT EXISTS ipo_batch_immutable BEFORE UPDATE ON ipo_shadow_batches_v1
BEGIN SELECT RAISE(ABORT,'ipo_batch_immutable'); END;

CREATE TRIGGER IF NOT EXISTS ipo_evaluation_immutable BEFORE UPDATE ON ipo_shadow_daily_evaluations_v1
BEGIN SELECT RAISE(ABORT,'ipo_evaluation_immutable'); END;

CREATE TABLE IF NOT EXISTS paired_nav_nominations_v1 (
  pair_id TEXT PRIMARY KEY, hypothesis_checksum TEXT NOT NULL UNIQUE,
  family_id TEXT NOT NULL, family_ordinal INTEGER NOT NULL CHECK(family_ordinal > 0),
  signal_date TEXT NOT NULL, allocation_snapshot_id TEXT NOT NULL,
  payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_checksum TEXT NOT NULL,
  UNIQUE(family_id,family_ordinal)
);

CREATE TABLE IF NOT EXISTS paired_nav_assessment_reservations_v1 (
  pair_id TEXT NOT NULL, session_date TEXT NOT NULL,
  look_ordinal INTEGER NOT NULL CHECK(look_ordinal > 0),
  journal_checksum TEXT NOT NULL,
  payload_json TEXT NOT NULL CHECK(json_valid(payload_json)), payload_checksum TEXT NOT NULL,
  PRIMARY KEY(pair_id,session_date), UNIQUE(pair_id,look_ordinal)
);

CREATE TRIGGER IF NOT EXISTS nav_nomination_no_update_v1 BEFORE UPDATE ON paired_nav_nominations_v1
BEGIN SELECT RAISE(ABORT,'nav_nomination_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_nomination_no_delete_v1 BEFORE DELETE ON paired_nav_nominations_v1
BEGIN SELECT RAISE(ABORT,'nav_nomination_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_nomination_no_replace_v1 BEFORE INSERT ON paired_nav_nominations_v1
WHEN EXISTS (SELECT 1 FROM paired_nav_nominations_v1 n WHERE n.pair_id=NEW.pair_id
  OR n.hypothesis_checksum=NEW.hypothesis_checksum
  OR (n.family_id=NEW.family_id AND n.family_ordinal=NEW.family_ordinal))
BEGIN
  SELECT RAISE(IGNORE) WHERE EXISTS (SELECT 1 FROM paired_nav_nominations_v1 n
    WHERE n.pair_id=NEW.pair_id AND n.hypothesis_checksum=NEW.hypothesis_checksum
      AND n.family_id=NEW.family_id AND n.family_ordinal=NEW.family_ordinal
      AND n.signal_date=NEW.signal_date AND n.allocation_snapshot_id=NEW.allocation_snapshot_id
      AND n.payload_json=NEW.payload_json AND n.payload_checksum=NEW.payload_checksum)
    ;
  SELECT RAISE(ABORT,'nav_nomination_immutable');
END;

CREATE TRIGGER IF NOT EXISTS nav_assessment_no_update_v1 BEFORE UPDATE ON paired_nav_assessment_reservations_v1
BEGIN SELECT RAISE(ABORT,'nav_assessment_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_assessment_no_delete_v1 BEFORE DELETE ON paired_nav_assessment_reservations_v1
BEGIN SELECT RAISE(ABORT,'nav_assessment_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_assessment_no_replace_v1 BEFORE INSERT ON paired_nav_assessment_reservations_v1
WHEN EXISTS (SELECT 1 FROM paired_nav_assessment_reservations_v1 a WHERE a.pair_id=NEW.pair_id
  AND (a.session_date=NEW.session_date OR a.look_ordinal=NEW.look_ordinal))
BEGIN
  SELECT RAISE(IGNORE) WHERE EXISTS (SELECT 1 FROM paired_nav_assessment_reservations_v1 a
    WHERE a.pair_id=NEW.pair_id AND a.session_date=NEW.session_date AND a.look_ordinal=NEW.look_ordinal
      AND a.journal_checksum=NEW.journal_checksum AND a.payload_json=NEW.payload_json
      AND a.payload_checksum=NEW.payload_checksum)
    ;
  SELECT RAISE(ABORT,'nav_assessment_immutable');
END;

CREATE TABLE IF NOT EXISTS paired_nav_review_records_v1 (
  record_id TEXT PRIMARY KEY,
  record_kind TEXT NOT NULL CHECK(record_kind IN ('protocol','reservation','review')),
  protocol_id TEXT NOT NULL, family_id TEXT NOT NULL, review_id TEXT NOT NULL,
  as_of_date TEXT NOT NULL, payload_checksum TEXT NOT NULL,
  part_count INTEGER NOT NULL CHECK(part_count > 0), created_at TEXT NOT NULL,
  CHECK((record_kind='protocol' AND family_id='' AND review_id='')
     OR (record_kind IN ('reservation','review') AND family_id<>'' AND review_id<>'')),
  UNIQUE(protocol_id,family_id,review_id,record_kind)
);

CREATE TABLE IF NOT EXISTS paired_nav_review_parts_v1 (
  record_id TEXT NOT NULL, part_no INTEGER NOT NULL CHECK(part_no >= 0),
  payload_text TEXT NOT NULL, PRIMARY KEY(record_id,part_no)
);

CREATE TRIGGER IF NOT EXISTS nav_review_record_no_update_v1 BEFORE UPDATE ON paired_nav_review_records_v1
BEGIN SELECT RAISE(ABORT,'nav_review_record_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_review_record_no_delete_v1 BEFORE DELETE ON paired_nav_review_records_v1
BEGIN SELECT RAISE(ABORT,'nav_review_record_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_review_record_no_replace_v1 BEFORE INSERT ON paired_nav_review_records_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_review_records_v1 r WHERE r.record_id=NEW.record_id
 OR (r.protocol_id=NEW.protocol_id AND r.family_id=NEW.family_id AND r.review_id=NEW.review_id AND r.record_kind=NEW.record_kind))
BEGIN
 SELECT RAISE(IGNORE) WHERE EXISTS(SELECT 1 FROM paired_nav_review_records_v1 r
  WHERE r.record_id=NEW.record_id AND r.record_kind=NEW.record_kind
  AND r.protocol_id=NEW.protocol_id AND r.family_id=NEW.family_id AND r.review_id=NEW.review_id
  AND r.as_of_date=NEW.as_of_date AND r.payload_checksum=NEW.payload_checksum AND r.part_count=NEW.part_count)
 ;
 SELECT RAISE(ABORT,'nav_review_record_immutable');
END;

CREATE TRIGGER IF NOT EXISTS nav_review_part_no_update_v1 BEFORE UPDATE ON paired_nav_review_parts_v1
BEGIN SELECT RAISE(ABORT,'nav_review_part_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_review_part_no_delete_v1 BEFORE DELETE ON paired_nav_review_parts_v1
BEGIN SELECT RAISE(ABORT,'nav_review_part_immutable'); END;

CREATE TRIGGER IF NOT EXISTS nav_review_part_no_replace_v1 BEFORE INSERT ON paired_nav_review_parts_v1
WHEN EXISTS(SELECT 1 FROM paired_nav_review_parts_v1 p WHERE p.record_id=NEW.record_id AND p.part_no=NEW.part_no)
BEGIN
 SELECT RAISE(IGNORE) WHERE EXISTS(SELECT 1 FROM paired_nav_review_parts_v1 p
  WHERE p.record_id=NEW.record_id AND p.part_no=NEW.part_no AND p.payload_text=NEW.payload_text)
 ;
 SELECT RAISE(ABORT,'nav_review_part_immutable');
END;

CREATE TABLE IF NOT EXISTS rfs_sparse_comparisons_v1 (
  plan_id TEXT PRIMARY KEY,
  schema_version TEXT NOT NULL CHECK(schema_version='rfs-b-sparse-comparison-v1'),
  signal_date TEXT NOT NULL,
  policy_identity TEXT NOT NULL,
  allocation_snapshot_id TEXT NOT NULL,
  observed_at TEXT NOT NULL,
  last_outcome_check_at TEXT,
  status TEXT NOT NULL CHECK(status IN ('collecting','blocked')),
  packet_checksum TEXT NOT NULL CHECK(length(packet_checksum)=64),
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rfs_sparse_observed ON rfs_sparse_comparisons_v1(observed_at);

CREATE TABLE IF NOT EXISTS rfs_sparse_outcomes_v1 (
  plan_id TEXT NOT NULL REFERENCES rfs_sparse_comparisons_v1(plan_id),
  horizon INTEGER NOT NULL CHECK(horizon IN (5,20)),
  entry_date TEXT NOT NULL,
  exit_date TEXT NOT NULL,
  delta REAL NOT NULL,
  incumbent_net REAL NOT NULL,
  challenger_net REAL NOT NULL,
  known_at TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  checksum TEXT NOT NULL,
  PRIMARY KEY(plan_id,horizon)
);

CREATE TABLE IF NOT EXISTS l4_opb_arm_replay_v1 (
  context_identity TEXT NOT NULL CHECK(length(context_identity)=64),
  signal_date TEXT NOT NULL,
  arm_digest TEXT NOT NULL CHECK(length(arm_digest)=64),
  arm_id TEXT NOT NULL,
  schema_version TEXT NOT NULL CHECK(schema_version='l4-opb-arm-replay-v1'),
  known_date TEXT NOT NULL CHECK(known_date>signal_date),
  arm_return REAL NOT NULL,
  base_return REAL NOT NULL,
  delta REAL NOT NULL,
  effective_digest TEXT NOT NULL CHECK(length(effective_digest)=64),
  arm_inert INTEGER NOT NULL CHECK(arm_inert IN (0,1)),
  status TEXT NOT NULL CHECK(status IN ('complete','arm_inert')),
  snapshot_id TEXT NOT NULL,
  plan_id TEXT NOT NULL,
  replay_plan_id TEXT NOT NULL,
  consistency TEXT NOT NULL,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum)=64),
  materialized_at TEXT NOT NULL,
  PRIMARY KEY(context_identity, signal_date, arm_digest)
);

CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_known
  ON l4_opb_arm_replay_v1(context_identity, known_date);

CREATE TRIGGER IF NOT EXISTS l4_opb_arm_replay_no_update_v1
BEFORE UPDATE ON l4_opb_arm_replay_v1
BEGIN SELECT RAISE(ABORT,'l4_opb_arm_replay_immutable'); END;

CREATE INDEX IF NOT EXISTS idx_dataset_snapshots_m3_drainable
  ON dataset_snapshots(business_date)
  WHERE status IN ('ready','failed','expired') AND (
  (+access_tier='report' AND primary_store='r2'
    AND kind LIKE '%!_run!_report' ESCAPE '!')
  OR (+access_tier='serving' AND primary_store='d1'
    AND kind LIKE '%!_hot!_window' ESCAPE '!'));

CREATE INDEX IF NOT EXISTS idx_s12_structure_snapshots_m3_drainable
  ON s12_structure_snapshots(trade_date, source)
  WHERE source NOT IN ('s12_intraday_structure','s12_holding_defense','s12_intraday_structure_v1');

CREATE TRIGGER IF NOT EXISTS trg_active8_ensemble_artifacts_revision_insert
AFTER INSERT ON active8_ensemble_artifacts_v1 BEGIN
  UPDATE data_domain_control_revisions SET revision=revision+1, updated_at=CURRENT_TIMESTAMP WHERE table_name='active8_ensemble_artifacts_v1';
END;

CREATE TRIGGER IF NOT EXISTS trg_active8_ensemble_artifacts_revision_update
AFTER UPDATE ON active8_ensemble_artifacts_v1 BEGIN
  UPDATE data_domain_control_revisions SET revision=revision+1, updated_at=CURRENT_TIMESTAMP WHERE table_name='active8_ensemble_artifacts_v1';
END;

CREATE TRIGGER IF NOT EXISTS trg_active8_ensemble_pointer_revision
AFTER INSERT ON active8_ensemble_pointer_v1 BEGIN
  UPDATE data_domain_control_revisions SET revision=revision+1, updated_at=CURRENT_TIMESTAMP WHERE table_name='active8_ensemble_pointer_v1';
END;

CREATE TRIGGER IF NOT EXISTS trg_active8_ensemble_pointer_revision_update
AFTER UPDATE ON active8_ensemble_pointer_v1 BEGIN
  UPDATE data_domain_control_revisions SET revision=revision+1, updated_at=CURRENT_TIMESTAMP WHERE table_name='active8_ensemble_pointer_v1';
END;

CREATE TRIGGER IF NOT EXISTS trg_active8_ensemble_pointer_revision_delete
AFTER DELETE ON active8_ensemble_pointer_v1 BEGIN
  UPDATE data_domain_control_revisions SET revision=revision+1, updated_at=CURRENT_TIMESTAMP WHERE table_name='active8_ensemble_pointer_v1';
END;

CREATE TABLE IF NOT EXISTS l4_opb_arm_replay_v2 (
  context_identity TEXT NOT NULL CHECK(length(context_identity)=64),
  signal_date TEXT NOT NULL,
  arm_digest TEXT NOT NULL CHECK(length(arm_digest)=64),
  session_offset INTEGER NOT NULL CHECK(session_offset BETWEEN 1 AND 5),
  arm_id TEXT NOT NULL,
  schema_version TEXT NOT NULL CHECK(schema_version='l4-opb-arm-replay-v2'),
  reward_semantic TEXT NOT NULL CHECK(reward_semantic='exposure_normalized_market_neutral_daily_v1'),
  row_kind TEXT NOT NULL CHECK(row_kind IN ('live_context','counterfactual_inert','cutover_warm_start')),
  status TEXT NOT NULL CHECK(status IN ('complete','no_exposure','inert','solve_failed')),
  known_date TEXT NOT NULL CHECK(known_date>signal_date),
  arm_piece REAL NOT NULL,
  base_piece REAL NOT NULL,
  market_piece REAL NOT NULL,
  arm_exposure REAL NOT NULL CHECK(arm_exposure>=0),
  base_exposure REAL NOT NULL CHECK(base_exposure>=0),
  delta REAL NOT NULL,
  effective_digest TEXT NOT NULL CHECK(length(effective_digest)=64),
  weights_json TEXT NOT NULL,
  current_json TEXT NOT NULL,
  score_source TEXT NOT NULL CHECK(score_source IN ('serving','fold_oof')),
  snapshot_id TEXT NOT NULL,
  plan_id TEXT NOT NULL,
  replay_plan_id TEXT NOT NULL,
  consistency TEXT NOT NULL,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum)=64),
  materialized_at TEXT NOT NULL,
  PRIMARY KEY(context_identity, signal_date, arm_digest, session_offset)
);

CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_v2_known
  ON l4_opb_arm_replay_v2(context_identity, known_date);

CREATE TRIGGER IF NOT EXISTS l4_opb_arm_replay_v2_no_update
BEFORE UPDATE ON l4_opb_arm_replay_v2
BEGIN SELECT RAISE(ABORT,'l4_opb_arm_replay_v2_immutable'); END;

CREATE TABLE IF NOT EXISTS l4_opb_arm_replay_verdicts_v1 (
  context_identity TEXT NOT NULL CHECK(length(context_identity)=64),
  signal_date TEXT NOT NULL,
  schema_version TEXT NOT NULL CHECK(schema_version='l4-opb-arm-replay-verdict-v1'),
  status TEXT NOT NULL CHECK(status IN ('no_formal_plan','not_applicable','rejected')),
  reason TEXT NOT NULL,
  snapshot_id TEXT,
  plan_id TEXT,
  detail_json TEXT NOT NULL,
  payload_checksum TEXT NOT NULL CHECK(length(payload_checksum)=64),
  materialized_at TEXT NOT NULL,
  PRIMARY KEY(context_identity, signal_date)
);

CREATE TRIGGER IF NOT EXISTS l4_opb_arm_replay_verdicts_v1_no_update
BEFORE UPDATE ON l4_opb_arm_replay_verdicts_v1
BEGIN SELECT RAISE(ABORT,'l4_opb_arm_replay_verdicts_v1_immutable'); END;

CREATE TABLE IF NOT EXISTS l4_opb_arm_replay_runs_v1 (
  business_date TEXT NOT NULL,
  execution_id TEXT NOT NULL,
  schema_version TEXT NOT NULL CHECK(schema_version='l4-opb-arm-replay-run-v1'),
  status TEXT NOT NULL CHECK(status IN ('ok','failed','skipped')),
  complete INTEGER NOT NULL CHECK(complete IN (0,1)),
  
  progress INTEGER NOT NULL CHECK(progress>=0),
  failed_dates_json TEXT NOT NULL,
  deferred_dates_json TEXT NOT NULL,
  rejected_dates_json TEXT NOT NULL,
  missing_price_dates_json TEXT NOT NULL,
  finished_at TEXT NOT NULL, warm_start_json TEXT NOT NULL DEFAULT '{}',
  PRIMARY KEY(business_date, execution_id)
);

CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_runs_v1_finished
  ON l4_opb_arm_replay_runs_v1(business_date, finished_at);

CREATE TRIGGER IF NOT EXISTS l4_opb_arm_replay_runs_v1_no_update
BEFORE UPDATE ON l4_opb_arm_replay_runs_v1
BEGIN SELECT RAISE(ABORT,'l4_opb_arm_replay_runs_v1_immutable'); END;

CREATE TABLE IF NOT EXISTS l4_opb_arm_replay_retry_v1 (
  context_identity TEXT NOT NULL,
  signal_date TEXT NOT NULL,
  reason TEXT NOT NULL CHECK(reason IN ('missing_price','failed')),
  detail_json TEXT NOT NULL,
  attempts INTEGER NOT NULL CHECK(attempts>=1),
  last_attempt_at TEXT NOT NULL,
  PRIMARY KEY(context_identity, signal_date)
);

CREATE INDEX IF NOT EXISTS idx_l4_opb_arm_replay_retry_v1_attempt
  ON l4_opb_arm_replay_retry_v1(last_attempt_at);

CREATE TABLE IF NOT EXISTS r33_roster_selection_v1 (
  cohort_id TEXT PRIMARY KEY CHECK(length(trim(cohort_id)) > 0),
  manifest_checksum TEXT NOT NULL CHECK(length(manifest_checksum) = 64),
  knowledge_cutoff_date TEXT NOT NULL CHECK(length(knowledge_cutoff_date) = 10),
  schema_version TEXT NOT NULL CHECK(schema_version = 'r33-roster-selection-evidence-v1'),
  status TEXT NOT NULL CHECK(status IN ('selected','fail_closed')),
  selected_json TEXT NOT NULL CHECK(json_valid(selected_json) AND json_type(selected_json) = 'array'),
  evidence_json TEXT NOT NULL CHECK(json_valid(evidence_json)),
  receipt_path TEXT NOT NULL CHECK(length(trim(receipt_path)) > 0),
  receipt_checksum TEXT NOT NULL CHECK(length(receipt_checksum) = 64),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK((status = 'selected') = (json_array_length(selected_json) > 0))
);

CREATE INDEX IF NOT EXISTS idx_r33_roster_selection_latest
  ON r33_roster_selection_v1(knowledge_cutoff_date DESC, created_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_price_horizon_labels_v2_price_date
  ON price_horizon_labels_v2(price_date, stock_id, horizon_days);

CREATE TRIGGER IF NOT EXISTS learning_release_floor_marker_price_horizon_v2
  BEFORE INSERT ON learning_retention_releases_v1
  WHEN NEW.dataset_id='price_horizon_labels_v2:released_floor'
   AND (NEW.artifact_id NOT GLOB 'released-floor:price_horizon_labels_v2:[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'
    OR EXISTS(SELECT 1 FROM learning_retention_releases_v1
      WHERE dataset_id='price_horizon_labels_v2:released_floor' AND artifact_id>=NEW.artifact_id))
  BEGIN SELECT RAISE(ABORT,'retention_date_floor_monotonic'); END;

CREATE TRIGGER IF NOT EXISTS price_horizon_labels_v2_released_date_insert_v1
  BEFORE INSERT ON price_horizon_labels_v2
  WHEN NEW.price_date < (SELECT substr(MAX(artifact_id), -10) FROM learning_retention_releases_v1
    WHERE dataset_id='price_horizon_labels_v2:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_price_horizon_labels_v2_released_date'); END;

CREATE TRIGGER IF NOT EXISTS price_horizon_labels_v2_released_date_update_v1
  BEFORE UPDATE OF price_date ON price_horizon_labels_v2
  WHEN NEW.price_date < (SELECT substr(MAX(artifact_id), -10) FROM learning_retention_releases_v1
    WHERE dataset_id='price_horizon_labels_v2:released_floor')
  BEGIN SELECT RAISE(ABORT,'retention_price_horizon_labels_v2_released_date'); END;

CREATE INDEX IF NOT EXISTS idx_meta_shadow_decisions_settled_date
  ON meta_shadow_decisions(business_date, decision_id)
  WHERE counterfactual_reward IS NOT NULL;

CREATE TABLE IF NOT EXISTS meta_shadow_cold_stats_v1 (
  policy_id TEXT PRIMARY KEY,
  archived_samples INTEGER NOT NULL DEFAULT 0 CHECK(archived_samples >= 0),
  reward_count INTEGER NOT NULL DEFAULT 0 CHECK(reward_count >= 0),
  reward_sum REAL NOT NULL DEFAULT 0,
  latest_decision_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
