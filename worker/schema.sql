-- StockVision Cloudflare D1 Schema
-- Atomic NAV original-registry adoption (Learning migration 0047).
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
-- Converted from MySQL (drizzle/mysql) to SQLite (D1)

CREATE TABLE IF NOT EXISTS users (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  google_id   TEXT NOT NULL UNIQUE,
  email       TEXT NOT NULL UNIQUE,
  name        TEXT,
  avatar      TEXT,
  role        TEXT NOT NULL DEFAULT 'user' CHECK(role IN ('user','admin')),
  -- 'approved' | 'pending' | 'rejected'
  approval_status TEXT NOT NULL DEFAULT 'pending' CHECK(approval_status IN ('approved','pending','rejected')),
  created_at  TEXT NOT NULL DEFAULT (datetime('now')),
  last_login  TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_users_google ON users(google_id);

CREATE TABLE IF NOT EXISTS stocks (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  symbol     TEXT NOT NULL UNIQUE,
  name       TEXT NOT NULL,
  market     TEXT NOT NULL DEFAULT 'TWSE' CHECK(market IN ('TWSE','OTC','US')),
  sector     TEXT,
  in_current_watchlist  INTEGER NOT NULL DEFAULT 1,
  added_at   TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at TEXT NOT NULL DEFAULT (datetime('now')),
  source     TEXT DEFAULT 'manual',
  pinned     INTEGER NOT NULL DEFAULT 0,
  listed_date TEXT,
  delisted_date TEXT,
  delist_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_stocks_symbol ON stocks(symbol);

CREATE TABLE IF NOT EXISTS stock_prices (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id   INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  date       TEXT NOT NULL,
  open       REAL,
  high       REAL,
  low        REAL,
  close      REAL,
  adj_close  REAL,
  volume     INTEGER,
  created_at TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, date)
);
CREATE INDEX IF NOT EXISTS idx_prices_stock_date ON stock_prices(stock_id, date);

CREATE TABLE IF NOT EXISTS technical_indicators (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id     INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  date         TEXT NOT NULL,
  ma5          REAL, ma10 REAL, ma20 REAL, ma60 REAL,
  rsi14        REAL,
  macd         REAL, macd_signal REAL, macd_hist REAL,
  atr14        REAL,
  plus_di14    REAL, minus_di14 REAL, adx14 REAL,
  parabolic_sar REAL,
  cci20        REAL,
  volume_weighted_rsi14 REAL,
  volume_momentum_divergence_13_27_10 REAL,
  squeeze_on REAL,
  squeeze_release REAL,
  squeeze_momentum REAL,
  obv_temperature_60 REAL,
  adaptive_rsi_midline_50 REAL,
  adaptive_rsi_upper_50 REAL,
  adaptive_rsi_lower_50 REAL,
  adaptive_rsi_overbought REAL,
  adaptive_rsi_oversold REAL,
  bb_upper     REAL, bb_mid REAL, bb_lower REAL,
  created_at   TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, date)
);
CREATE INDEX IF NOT EXISTS idx_ti_stock_date ON technical_indicators(stock_id, date);

CREATE TABLE IF NOT EXISTS financials (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id           INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  period             TEXT NOT NULL,
  period_type        TEXT NOT NULL CHECK(period_type IN ('monthly','quarterly','annual')),
  revenue            INTEGER,
  revenue_growth_yoy REAL,
  eps                REAL,
  roe                REAL,
  pe                 REAL,
  pb                 REAL,
  dividend_yield     REAL,
  dividend_per_share REAL,
  book_value_per_share REAL,
  price_at_record    REAL,
  created_at         TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, period)
);
CREATE INDEX IF NOT EXISTS idx_fin_stock_period ON financials(stock_id, period);

CREATE TABLE IF NOT EXISTS canonical_fundamental_features (
  stock_id                    TEXT NOT NULL,
  period                      TEXT NOT NULL,
  market_segment              TEXT,
  report_date                 TEXT,
  available_date              TEXT,
  revenue_growth_yoy          REAL,
  gross_margin                REAL,
  operating_margin            REAL,
  roe                         REAL,
  eps                         REAL,
  pe                          REAL,
  pb                          REAL,
  dividend_yield              REAL,
  revenue                     REAL,
  debt_ratio                  REAL,
  current_ratio               REAL,
  operating_cash_flow         REAL,
  industry_quality_percentile REAL,
  roa                         REAL,
  roa_comprehensive           REAL,
  roe_comprehensive           REAL,
  ebitda                      REAL,
  free_cash_flow              REAL,
  ebitda_margin               REAL,
  pretax_margin               REAL,
  net_margin                  REAL,
  non_operating_income_revenue_ratio REAL,
  berry_ratio                 REAL,
  operating_expense_ratio     REAL,
  sales_expense_ratio         REAL,
  admin_expense_ratio         REAL,
  rd_expense_ratio            REAL,
  cash_flow_ratio             REAL,
  tax_rate                    REAL,
  sales_per_share             REAL,
  operating_income_per_share  REAL,
  comprehensive_income_per_share REAL,
  liabilities_to_equity       REAL,
  equity_to_assets            REAL,
  gross_margin_growth         REAL,
  operating_income_growth     REAL,
  pretax_income_growth        REAL,
  net_income_growth           REAL,
  recurring_income_growth     REAL,
  total_assets_growth         REAL,
  equity_growth               REAL,
  quick_ratio                 REAL,
  interest_expense_ratio      REAL,
  total_asset_turnover        REAL,
  receivables_turnover        REAL,
  inventory_turnover          REAL,
  fixed_asset_turnover        REAL,
  equity_turnover             REAL,
  operating_income            REAL,
  net_income                  REAL,
  financial_cost              REAL,
  operating_expenses          REAL,
  cash_flow_per_share         REAL,
  pretax_income_per_share     REAL,
  property_plant_equipment    REAL,
  working_capital             REAL,
  current_liabilities         REAL,
  operating_cash_flow_statement REAL,
  non_current_assets          REAL,
  cash_and_cash_equivalents_increase_decrease REAL,
  other_payables              REAL,
  capital_amount              REAL,
  common_stock_capital        REAL,
  preferred_stock_capital     REAL,
  total_assets                REAL,
  total_liabilities           REAL,
  equity_parent               REAL,
  source                      TEXT NOT NULL,
  lineage_json                TEXT,
  as_of_date                  TEXT,
  created_at                  TEXT NOT NULL DEFAULT (datetime('now')),
  PRIMARY KEY(stock_id, period, source)
);
CREATE INDEX IF NOT EXISTS idx_canonical_fundamental_symbol_date
  ON canonical_fundamental_features(stock_id, available_date DESC, period DESC);

CREATE TABLE IF NOT EXISTS chip_data (
  id             INTEGER PRIMARY KEY AUTOINCREMENT,
  symbol         TEXT NOT NULL,
  date           TEXT NOT NULL,
  foreign_buy    INTEGER, foreign_sell INTEGER, foreign_net INTEGER,
  trust_buy      INTEGER, trust_sell   INTEGER, trust_net   INTEGER,
  dealer_buy     INTEGER, dealer_sell  INTEGER, dealer_net  INTEGER,
  margin_balance INTEGER,
  short_balance  INTEGER,
  created_at     TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(symbol, date)
);
CREATE INDEX IF NOT EXISTS idx_chip_symbol_date ON chip_data(symbol, date);

CREATE TABLE IF NOT EXISTS news (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id     INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  title        TEXT NOT NULL,
  summary      TEXT,
  url          TEXT,
  source       TEXT,
  sentiment    TEXT DEFAULT 'neutral' CHECK(sentiment IN ('positive','neutral','negative')),
  published_at TEXT NOT NULL,
  created_at   TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, url)
);
CREATE INDEX IF NOT EXISTS idx_news_stock_date ON news(stock_id, published_at);

CREATE TABLE IF NOT EXISTS predictions (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id           INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  model_name         TEXT NOT NULL,
  generated_at       TEXT NOT NULL DEFAULT (datetime('now')),
  prediction_date    TEXT,              -- pipeline business date; do not infer from generated_at
  horizon            INTEGER DEFAULT 30,
  rmse               REAL, mape REAL, direction_accuracy REAL,
  best_model         INTEGER DEFAULT 0,
  forecast_data      TEXT, -- JSON string
  entry_price        REAL, stop_loss REAL,
  target1            REAL, target2 REAL,
  trade_signal       TEXT DEFAULT 'hold' CHECK(trade_signal IN ('buy','sell','hold')),
  -- 預測驗證欄位（收盤後回填）
  predicted_direction TEXT,              -- 預測方向：'up' | 'down' | 'neutral'
  predicted_price     REAL,              -- 預測的 5 日後價格
  actual_direction    TEXT,              -- 實際方向（收盤後驗證）
  actual_price        REAL,              -- 實際 5 日後收盤價
  direction_correct   INTEGER,           -- 1=預測對, 0=預測錯, NULL=待驗證
  price_error_pct     REAL,              -- 預測價格誤差 %
  verified_at         TEXT,              -- 驗證時間
  -- 市況記錄（驗證時回填，供「市況分析」功能使用）
  market_risk_level   TEXT,              -- 預測當時的大盤風險等級 'low'|'medium'|'high'|'extreme'
  market_risk_score   INTEGER,           -- 預測當時的大盤風險分數 0~100
  -- 特徵版本標記（特徵集更新後，舊/新 predictions 分開統計）
  feature_version     TEXT,              -- e.g. "v1" | "v2_market_env" | "v3_catboost"
  -- 交易模擬損益（依建議 entry/stop/target 計算，驗證模型估價品質）
  actual_return_pct   REAL,              -- 5日實際報酬率（不管有沒有入場）
  trade_outcome       TEXT,              -- 'hit_target1'|'hit_stop'|'expired'|'hit_target2'|NULL
  trade_pnl_pct       REAL,              -- 若依建議入場的模擬損益 %（正=獲利，負=虧損）
  trade_pnl_r         REAL,              -- 損益以 R 倍數表示（1R = 1 個停損距離）
  max_favorable_pct   REAL,              -- 持倉期間最大有利波動（MAE/MFE 分析用）
  max_adverse_pct     REAL,              -- 持倉期間最大不利波動
  verification_label_schema_version TEXT,
  verification_label_entry_price REAL,
  verification_label_end_date TEXT,
  verification_label_known_date TEXT,
  created_at         TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_pred_stock    ON predictions(stock_id, model_name);
CREATE INDEX IF NOT EXISTS idx_predictions_business_date ON predictions(prediction_date, stock_id, model_name);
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

-- 個股模型累積準確率（每次驗證後更新，ensemble 用這個當權重）
CREATE TABLE IF NOT EXISTS model_accuracy (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id     INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  model_name   TEXT NOT NULL,
  period       TEXT NOT NULL DEFAULT 'all',  -- 'all' | '30d' | '90d'
  total_count  INTEGER NOT NULL DEFAULT 0,
  correct_count INTEGER NOT NULL DEFAULT 0,
  accuracy     REAL NOT NULL DEFAULT 0.5,    -- correct / total
  avg_price_error REAL,                      -- 平均價格誤差 %
  last_updated TEXT NOT NULL DEFAULT (datetime('now')),
  -- 市況分析欄位（資料量足夠後啟用）
  accuracy_in_low_risk    REAL,   -- 低風險市況準確率
  accuracy_in_high_risk   REAL,   -- 高風險市況準確率
  count_low_risk          INTEGER DEFAULT 0,
  count_high_risk         INTEGER DEFAULT 0,
  -- 盈虧品質指標（比純準確率更重要）
  avg_win_pct       REAL,         -- 預測正確時平均實際報酬 %
  avg_loss_pct      REAL,         -- 預測錯誤時平均實際虧損 %（負數）
  profit_factor     REAL,         -- 毛利 / 毛損，>1 代表策略有正期望值
  avg_trade_pnl     REAL,         -- 依建議入場的平均每筆模擬損益 %
  avg_trade_pnl_r   REAL,         -- 平均每筆損益（R 倍數）
  hit_target_rate   REAL,         -- 達到 target1 的比率
  hit_stop_rate     REAL,         -- 觸碰停損的比率
  expectancy        REAL,         -- 期望值 = (勝率×平均獲利) - (敗率×平均虧損)
  UNIQUE(stock_id, model_name, period)
);
CREATE INDEX IF NOT EXISTS idx_model_acc ON model_accuracy(stock_id, model_name);

-- 個股分析記憶（LLM RAG 用）
CREATE TABLE IF NOT EXISTS stock_memories (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id   INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  memory_type TEXT NOT NULL,  -- 'pattern' | 'signal_result' | 'key_level'
  content    TEXT NOT NULL,   -- 記憶內容
  confidence REAL DEFAULT 0.5, -- 0~1，基於樣本數
  sample_count INTEGER DEFAULT 1,
  created_at TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_memories_stock ON stock_memories(stock_id, memory_type);

CREATE TABLE IF NOT EXISTS watchlist (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id     INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  stock_id    INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  cost_price  REAL,
  shares      REAL,
  note        TEXT,
  created_at  TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at  TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(user_id, stock_id)
);
CREATE INDEX IF NOT EXISTS idx_wl_user_stock ON watchlist(user_id, stock_id);

CREATE TABLE IF NOT EXISTS factor_scores (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id         INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  date             TEXT NOT NULL,
  momentum1m       REAL, momentum3m REAL, momentum6m REAL,
  value_pe         REAL, value_pb REAL, value_dy REAL,
  quality_roe      REAL, quality_growth REAL,
  volatility       REAL, size REAL,
  z_momentum       REAL, z_value REAL, z_quality REAL,
  z_volatility     REAL, z_size REAL,
  composite_score  REAL,
  quantile         INTEGER,
  created_at       TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, date)
);

CREATE TABLE IF NOT EXISTS risk_metrics (
  id                 INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id           INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  period             TEXT NOT NULL DEFAULT '1y',
  sharpe_ratio       REAL, sortino_ratio REAL,
  beta               REAL, max_drawdown REAL,
  var95              REAL, cvar95 REAL,
  annual_return      REAL, annual_volatility REAL,
  calculated_at      TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, period)
);

CREATE TABLE IF NOT EXISTS alert_rules (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id          INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  stock_id         INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  rule_type        TEXT NOT NULL,
  threshold        REAL,
  is_active        INTEGER NOT NULL DEFAULT 1,
  last_triggered   TEXT,
  created_at       TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_alerts_user ON alert_rules(user_id);
CREATE INDEX IF NOT EXISTS idx_alerts_active ON alert_rules(is_active);

-- 大盤風險指標（每日計算）
CREATE TABLE IF NOT EXISTS market_risk (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  date            TEXT NOT NULL UNIQUE,
  -- 恐慌指標
  vix             REAL,              -- CBOE VIX 恐慌指數
  vix_level       TEXT,              -- low/normal/elevated/high/extreme
  -- 台股波動率
  twii_close      REAL,              -- 加權指數收盤
  twii_vol20      REAL,              -- 20日歷史波動率（年化）
  twii_ma20       REAL,              -- 20日均線
  twii_bias       REAL,              -- 乖離率 %
  -- 籌碼訊號
  foreign_consecutive_sell INTEGER, -- 外資連續賣超天數（負數=連續買超）
  foreign_net_5d  REAL,              -- 外資近5日累計買賣超（億）
  margin_ratio    REAL,              -- 融資使用率 %
  -- 跌停異常
  limit_down_count INTEGER,          -- 當日跌停家數
  limit_down_pct   REAL,             -- 跌停家數佔比 %
  -- 綜合風險評分
  risk_score      INTEGER,           -- 0-100，越高越危險
  risk_level      TEXT,              -- green/yellow/orange/red/black
  risk_summary    TEXT,              -- AI 生成的文字說明
  adl_value       REAL,
  adl_trend       TEXT,
  margin_maintenance_rate REAL,
  bull_alignment_count INTEGER,
  bull_alignment_pct REAL,
  calculated_at   TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_market_risk_date ON market_risk(date);


-- 交易模擬績效彙總（供前端儀表板用，每次驗證後更新）
CREATE TABLE IF NOT EXISTS trade_performance (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  stock_id     INTEGER NOT NULL REFERENCES stocks(id) ON DELETE CASCADE,
  model_name   TEXT NOT NULL,
  period       TEXT NOT NULL DEFAULT 'all',  -- 'all' | '30d' | '90d'
  -- 基本計數
  total_trades    INTEGER DEFAULT 0,
  win_trades      INTEGER DEFAULT 0,
  loss_trades     INTEGER DEFAULT 0,
  -- 損益統計
  total_pnl_pct   REAL,   -- 累計模擬損益 %
  avg_win_pct     REAL,   -- 平均獲利 %
  avg_loss_pct    REAL,   -- 平均虧損 %（負數）
  max_win_pct     REAL,   -- 最大單筆獲利 %
  max_loss_pct    REAL,   -- 最大單筆虧損 %
  profit_factor   REAL,   -- 毛利 / 毛損
  expectancy      REAL,   -- 期望值
  -- R 倍數統計
  avg_pnl_r       REAL,   -- 平均損益 R 倍數
  -- 出場分佈
  hit_target1_count INTEGER DEFAULT 0,
  hit_target2_count INTEGER DEFAULT 0,
  hit_stop_count    INTEGER DEFAULT 0,
  expired_count     INTEGER DEFAULT 0,  -- 5天到期未觸碰停損/目標
  -- MAE/MFE
  avg_mfe         REAL,   -- 平均最大有利波動
  avg_mae         REAL,   -- 平均最大不利波動
  last_updated    TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(stock_id, model_name, period)
);
CREATE INDEX IF NOT EXISTS idx_trade_perf ON trade_performance(stock_id, model_name);


-- 系統運行日誌（Cron 成功/失敗記錄，供前端 SystemStatusBar 用）
CREATE TABLE IF NOT EXISTS system_logs (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  level       TEXT NOT NULL DEFAULT 'info',  -- 'info' | 'warn' | 'error'
  cron_name   TEXT NOT NULL,
  message     TEXT NOT NULL,
  meta        TEXT,                          -- JSON 附加資訊
  created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_system_logs ON system_logs(created_at DESC);


-- OBS 統一事件 audit surface（P8 observability contract）
CREATE TABLE IF NOT EXISTS observability_events (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  event_id    TEXT NOT NULL,
  date        TEXT NOT NULL,
  severity    TEXT NOT NULL CHECK(severity IN ('ok','info','warn','error')),
  domain      TEXT NOT NULL,
  source      TEXT NOT NULL,
  status      TEXT NOT NULL,
  title       TEXT NOT NULL,
  summary     TEXT NOT NULL,
  owner       TEXT NOT NULL,
  impact      TEXT,
  next_action TEXT,
  evidence    TEXT,
  created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_observability_events_date ON observability_events(date, severity, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_observability_events_domain ON observability_events(domain, created_at DESC);


-- 聊天對話持久化
CREATE TABLE IF NOT EXISTS chat_sessions (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id     TEXT NOT NULL,
  stock_id    INTEGER REFERENCES stocks(id) ON DELETE CASCADE,
  title       TEXT,                         -- 自動摘要（第一則問題前 30 字）
  created_at  TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at  TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_chat_sessions ON chat_sessions(user_id, stock_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS chat_messages (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id  INTEGER NOT NULL REFERENCES chat_sessions(id) ON DELETE CASCADE,
  role        TEXT NOT NULL CHECK(role IN ('user','assistant')),
  content     TEXT NOT NULL,
  created_at  TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_chat_messages ON chat_messages(session_id, created_at);

-- 警報觸發紀錄（前端 badge 讀取，讓用戶知道有警報發生）
CREATE TABLE IF NOT EXISTS alert_notifications (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  alert_id     INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  stock_symbol TEXT NOT NULL,
  stock_name   TEXT,
  rule_type    TEXT NOT NULL,
  threshold    REAL,
  triggered_price REAL,
  is_read      INTEGER NOT NULL DEFAULT 0,
  created_at   TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_notif_user_read ON alert_notifications(user_id, is_read);

-- ─── Schema Migration：所有欄位已整合進 CREATE TABLE，無需 ALTER ────────────

-- ─── 每日選股推薦 ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS daily_recommendations (
  id           INTEGER PRIMARY KEY AUTOINCREMENT,
  date         TEXT NOT NULL,           -- 推薦日期 YYYY-MM-DD
  stock_id     INTEGER REFERENCES stocks(id) ON DELETE CASCADE,
  symbol       TEXT NOT NULL,
  name         TEXT NOT NULL,
  sector       TEXT,                    -- 所屬族群
  industry     TEXT,
  rank         INTEGER NOT NULL,        -- 當日排名（1=最強）
  score        REAL NOT NULL,           -- 綜合分數 0-100
  signal       TEXT,                    -- ML 訊號：BUY / STRONG_BUY / HOLD
  confidence   REAL,                    -- ML 信心度
  -- 推薦理由（LLM 生成）
  reason       TEXT NOT NULL,           -- 推薦理由（中文，500字內）
  watch_points TEXT,                    -- 需注意的因素（JSON array of strings）
  has_buy_signal INTEGER DEFAULT 0,     -- 是否有買進訊號
  -- 量化依據（快照）
  current_price REAL,
  foreign_net_5d REAL,                  -- 外資近5日累計
  trust_net_5d   REAL,                  -- 投信近5日累計
  rsi14         REAL,
  macd_hist     REAL,
  sector_rank   TEXT,                   -- 族群相對強弱排名
  chip_score    REAL DEFAULT 0,          -- 籌碼分數 (0-40)
  tech_score    REAL DEFAULT 0,          -- 技術分數 (0-30)
  momentum_score REAL DEFAULT 0,         -- Screener 動能/成交量分數 (0-20)
  ml_score      REAL DEFAULT 0,          -- ML 分數 (0-30)
  market_segment TEXT,
  recommendation_lane TEXT DEFAULT 'tradable',
  eligible_for_ml INTEGER DEFAULT 1,
  eligible_for_pending_buy INTEGER DEFAULT 1,
  alpha_context TEXT,
  alpha_allocation TEXT,
  ml_vote_summary TEXT,
  score_components TEXT,
  created_at   TEXT NOT NULL DEFAULT (datetime('now')),
  UNIQUE(date, stock_id)
);
CREATE INDEX IF NOT EXISTS idx_rec_date ON daily_recommendations(date DESC);

-- ─── 族群資金流向 ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS sector_flow (
  id              INTEGER PRIMARY KEY AUTOINCREMENT,
  date            TEXT NOT NULL,
  sector          TEXT NOT NULL,
  foreign_net     REAL,     -- 外資淨買賣（億）
  trust_net       REAL,     -- 投信淨買賣（億）
  total_net       REAL,     -- 合計法人買賣（億）
  turnover_value  REAL,
  turnover_share  REAL,
  turnover_share_delta REAL,
  avg_rsi         REAL,     -- 族群平均 RSI
  avg_momentum_5d REAL,     -- 族群平均5日動能
  stock_count     INTEGER,  -- 族群股票數
  up_count        INTEGER,  -- 上漲家數
  llm_summary     TEXT,     -- LLM 生成的族群分析
  created_at      TEXT NOT NULL DEFAULT (datetime('now')),
  updated_at      TEXT,
  pit_lineage_version TEXT,
  classification TEXT DEFAULT 'industry',
  rs_ratio        REAL,
  rs_momentum     REAL,
  quadrant        TEXT,
  rotation_velocity REAL,
  rotation_acceleration REAL,
  quadrant_age    INTEGER,
  transition_path TEXT,
  rotation_score  REAL,
  rotation_regime TEXT,
  rotation_hysteresis TEXT,
  rotation_window INTEGER,
  taxonomy_snapshot_id TEXT,
  taxonomy_membership_checksum TEXT,
  knowledge_cutoff_date TEXT,
  reconstruction_mode TEXT,
  rrg_tail_json   TEXT,
  UNIQUE(date, sector, classification)
);
CREATE INDEX IF NOT EXISTS idx_sector_flow_date ON sector_flow(date DESC, total_net DESC);
CREATE INDEX IF NOT EXISTS idx_sector_flow_rotation_regime ON sector_flow(date, classification, rotation_regime);
CREATE INDEX IF NOT EXISTS idx_sector_flow_rotation_score ON sector_flow(date, classification, rotation_score DESC);
CREATE INDEX IF NOT EXISTS idx_sector_flow_pit_lineage ON sector_flow(pit_lineage_version, date DESC, updated_at);

CREATE TABLE IF NOT EXISTS sector_taxonomy_membership_snapshots_v1 (
  snapshot_date TEXT NOT NULL,
  snapshot_id TEXT NOT NULL,
  tag_type TEXT NOT NULL,
  tag TEXT NOT NULL,
  symbol TEXT NOT NULL,
  source TEXT NOT NULL,
  source_as_of_date TEXT NOT NULL,
  source_lineage_json TEXT,
  membership_checksum TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(snapshot_date, tag_type, tag, symbol)
);
CREATE INDEX IF NOT EXISTS idx_sector_taxonomy_snapshot_v1_date_type
  ON sector_taxonomy_membership_snapshots_v1(snapshot_date, tag_type, tag);
CREATE INDEX IF NOT EXISTS idx_sector_taxonomy_snapshot_v1_id
  ON sector_taxonomy_membership_snapshots_v1(snapshot_id, membership_checksum);

CREATE TABLE IF NOT EXISTS sector_taxonomy_snapshot_runs_v1 (
  snapshot_date TEXT NOT NULL,
  tag_type TEXT NOT NULL,
  snapshot_id TEXT NOT NULL,
  membership_checksum TEXT NOT NULL,
  expected_row_count INTEGER NOT NULL,
  persisted_row_count INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL CHECK(status IN ('writing', 'ready', 'failed')),
  error_code TEXT,
  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  completed_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(snapshot_date, tag_type)
);
CREATE INDEX IF NOT EXISTS idx_sector_taxonomy_snapshot_runs_v1_status
  ON sector_taxonomy_snapshot_runs_v1(status, snapshot_date, tag_type);
CREATE UNIQUE INDEX IF NOT EXISTS idx_sector_taxonomy_snapshot_runs_v1_id
  ON sector_taxonomy_snapshot_runs_v1(snapshot_id);

CREATE TABLE IF NOT EXISTS sector_flow_pit_rebuild_runs_v1 (
  run_id TEXT PRIMARY KEY,
  signal_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('running', 'pass', 'blocked', 'failed')),
  reconstruction_mode TEXT NOT NULL CHECK(reconstruction_mode IN ('native', 'historical_reconstruction')),
  taxonomy_snapshot_ids_json TEXT NOT NULL,
  membership_checksums_json TEXT NOT NULL,
  rows_written INTEGER NOT NULL DEFAULT 0,
  blocker_json TEXT NOT NULL DEFAULT '[]',
  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  completed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_sector_flow_pit_rebuild_runs_v1_date
  ON sector_flow_pit_rebuild_runs_v1(signal_date, status, started_at DESC);

CREATE TABLE IF NOT EXISTS strategy_route_backfill_eligibility_v1 (
  signal_date TEXT NOT NULL,
  producer_run_id TEXT NOT NULL,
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

CREATE TABLE IF NOT EXISTS screener_funnel_runs (
  run_id          TEXT PRIMARY KEY,
  date            TEXT NOT NULL,
  status          TEXT NOT NULL DEFAULT 'success',
  universe_count  INTEGER DEFAULT 0,
  candidate_count INTEGER DEFAULT 0,
  final_count     INTEGER DEFAULT 0,
  emerging_count  INTEGER DEFAULT 0,
  metadata        TEXT,
  debug_log       TEXT,
  created_at      TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_screener_funnel_runs_date ON screener_funnel_runs(date DESC, created_at DESC);

CREATE TABLE IF NOT EXISTS screener_funnel_items (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  run_id        TEXT NOT NULL,
  date          TEXT NOT NULL,
  symbol        TEXT NOT NULL,
  name          TEXT,
  stage         TEXT NOT NULL,
  decision      TEXT NOT NULL,
  reason_code   TEXT NOT NULL,
  score_before  REAL,
  score_after   REAL,
  rank          INTEGER,
  evidence      TEXT,
  created_at    TEXT NOT NULL DEFAULT (datetime('now')),
  FOREIGN KEY(run_id) REFERENCES screener_funnel_runs(run_id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_screener_funnel_items_run ON screener_funnel_items(run_id, stage, decision);
CREATE INDEX IF NOT EXISTS idx_screener_funnel_items_symbol ON screener_funnel_items(symbol, date DESC);
CREATE INDEX IF NOT EXISTS idx_screener_funnel_items_date_id ON screener_funnel_items(date, id);

CREATE TABLE IF NOT EXISTS pit_residual_funnel_enrichment_runs_v1 (
  business_date TEXT NOT NULL,
  screener_run_id TEXT NOT NULL,
  pipeline_canonical_run_id TEXT NOT NULL,
  source_signal_date TEXT,
  base_stage TEXT,
  base_candidate_count INTEGER NOT NULL DEFAULT 0,
  residual_item_count INTEGER NOT NULL DEFAULT 0,
  decision_effect TEXT NOT NULL DEFAULT 'none' CHECK(decision_effect = 'none'),
  status TEXT NOT NULL CHECK(status IN ('success', 'error')),
  last_error TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  completed_at TEXT,
  PRIMARY KEY(business_date, screener_run_id)
);
CREATE INDEX IF NOT EXISTS idx_pit_residual_funnel_enrichment_latest
  ON pit_residual_funnel_enrichment_runs_v1(business_date DESC, status, updated_at DESC);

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
  candidate_type              TEXT NOT NULL CHECK(candidate_type IN ('monthly_release','weekly_drift','oof_full_fit_release','manual_hotfix','model_family_shadow','research_benchmark','timesfm_l175_l2_feature_release','l4_alpha_ev_refresh','allocator_ev_fusion_refresh','unknown')),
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
CREATE INDEX IF NOT EXISTS idx_strategy_decision_log_symbol
  ON strategy_decision_log(symbol, date DESC);
CREATE INDEX IF NOT EXISTS idx_strategy_decision_log_status
  ON strategy_decision_log(strategy_status, matched, date DESC);

CREATE TABLE IF NOT EXISTS pipeline_stage_runs (
  business_date TEXT NOT NULL,
  stage TEXT NOT NULL,
  canonical_run_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('queued', 'running', 'waiting', 'success', 'error')),
  cursor_key TEXT,
  processed_count INTEGER NOT NULL DEFAULT 0,
  expected_count INTEGER,
  persisted_count INTEGER NOT NULL DEFAULT 0,
  lease_owner TEXT,
  lease_expires_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  queued_at TEXT,
  started_at TEXT,
  completed_at TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(business_date, stage)
);
CREATE INDEX IF NOT EXISTS idx_pipeline_stage_runs_status
  ON pipeline_stage_runs(stage, status, business_date DESC);

CREATE TABLE IF NOT EXISTS strategy_learning_runs (
  business_date TEXT PRIMARY KEY,
  canonical_run_id TEXT NOT NULL,
  producer_run_id TEXT,
  status TEXT NOT NULL CHECK(status IN ('queued', 'running', 'success', 'error')),
  cursor_symbol TEXT,
  expected_candidates INTEGER,
  processed_candidates INTEGER NOT NULL DEFAULT 0,
  strategy_count INTEGER,
  expected_decision_rows INTEGER,
  persisted_decision_rows INTEGER NOT NULL DEFAULT 0,
  lease_owner TEXT,
  lease_expires_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  production_authority_intent INTEGER NOT NULL DEFAULT 0 CHECK(production_authority_intent IN (0, 1)),
  policy_closure_status TEXT NOT NULL DEFAULT 'pending' CHECK(policy_closure_status IN ('pending', 'materialized', 'evidence_only')),
  policy_closure_reason TEXT,
  policy_closure_completed_at TEXT,
  last_error TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  completed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_strategy_learning_runs_status
  ON strategy_learning_runs(status, business_date DESC);
CREATE INDEX IF NOT EXISTS idx_strategy_learning_runs_policy_closure
  ON strategy_learning_runs(business_date DESC, production_authority_intent, policy_closure_status);

CREATE TABLE IF NOT EXISTS maintenance_task_leases (
  lease_group TEXT PRIMARY KEY,
  task_name TEXT NOT NULL,
  owner_id TEXT NOT NULL,
  lease_expires_at TEXT NOT NULL,
  acquired_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  heartbeat_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS legacy_migration_cursors (
  task_name TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK(status IN ('pending', 'running', 'complete', 'error')),
  cursor_date TEXT,
  cursor_key TEXT,
  scanned_rows INTEGER NOT NULL DEFAULT 0,
  archived_rows INTEGER NOT NULL DEFAULT 0,
  last_error TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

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
CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_contract_date
  ON selection_reference_snapshots_v1(feature_contract_version, signal_date, symbol, producer_run_id);
CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_symbol
  ON selection_reference_snapshots_v1(symbol, signal_date DESC);
CREATE INDEX IF NOT EXISTS idx_selection_reference_v1_date_stock_identity
  ON selection_reference_snapshots_v1(signal_date, hard_gate_passed, stock_id);
CREATE INDEX IF NOT EXISTS idx_selection_reference_route_challenger_v1
  ON selection_reference_snapshots_v1(signal_date, strategy_challenger_route_version, strategy_challenger_route_score);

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
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_date
  ON strategy_label_matrix_v4(signal_date, strategy_id, strategy_hit);
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_evaluable
  ON strategy_label_matrix_v4(signal_date, strategy_id, evaluable, strategy_hit);
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_regime_veto
  ON strategy_label_matrix_v4(signal_date, strategy_id, pre_regime_setup_hit, regime_eligible);
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_v4_symbol
  ON strategy_label_matrix_v4(symbol, signal_date DESC);
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_challenger_v1
  ON strategy_label_matrix_v4(signal_date, strategy_id, evaluable, challenger_affinity);
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_challenger_v2
  ON strategy_label_matrix_v4(signal_date, challenger_affinity_version, strategy_id, evaluable, challenger_affinity);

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
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_strategy_label_matrix_runs_v4_date
  ON strategy_label_matrix_runs_v4(signal_date, status, updated_at DESC);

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

CREATE TABLE IF NOT EXISTS scheduler_locks (
  lock_key   TEXT PRIMARY KEY,
  owner      TEXT NOT NULL,
  run_date   TEXT,
  run_id     TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  expires_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_scheduler_locks_owner_date
  ON scheduler_locks(owner, run_date, created_at DESC);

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

-- Multi-LLM Strategy Discovery & Adversarial Audit Lab
-- Research/audit-only control plane. Does not reference production trading tables.

CREATE TABLE IF NOT EXISTS input_snapshots (
  snapshot_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  snapshot_type TEXT NOT NULL CHECK(snapshot_type IN ('FEATURES','STRATEGIES','SYSTEM_PROFILE','RUN_MANIFEST')),
  version TEXT NOT NULL,
  snapshot_hash TEXT NOT NULL,
  r2_key TEXT NOT NULL,
  item_count INTEGER NOT NULL DEFAULT 0,
  schema_version TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(run_id, snapshot_type)
);
CREATE INDEX IF NOT EXISTS idx_input_snapshots_run ON input_snapshots(run_id, snapshot_type);

CREATE TABLE IF NOT EXISTS feature_versions (
  feature_version TEXT PRIMARY KEY,
  source_path TEXT NOT NULL,
  source_hash TEXT NOT NULL,
  snapshot_hash TEXT NOT NULL UNIQUE,
  schema_version TEXT NOT NULL,
  feature_count INTEGER NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS features (
  feature_version TEXT NOT NULL,
  feature_id TEXT NOT NULL,
  name TEXT NOT NULL,
  family TEXT NOT NULL,
  definition TEXT NOT NULL,
  data_source_json TEXT NOT NULL DEFAULT '[]',
  availability_lag TEXT NOT NULL,
  earliest_execution TEXT NOT NULL,
  lookback_days INTEGER,
  metrics_json TEXT NOT NULL DEFAULT '{}',
  governance_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(feature_version, feature_id)
);
CREATE INDEX IF NOT EXISTS idx_features_family ON features(feature_version, family);

CREATE TABLE IF NOT EXISTS strategy_versions (
  strategy_version TEXT PRIMARY KEY,
  source TEXT NOT NULL,
  snapshot_hash TEXT NOT NULL UNIQUE,
  schema_version TEXT NOT NULL,
  strategy_count INTEGER NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS strategies (
  strategy_version TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  version TEXT NOT NULL,
  name TEXT NOT NULL,
  card_json TEXT NOT NULL,
  card_hash TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(strategy_version, strategy_id)
);
CREATE INDEX IF NOT EXISTS idx_strategies_version ON strategies(strategy_version, strategy_id);

CREATE TABLE IF NOT EXISTS analysis_runs (
  run_id TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK(status IN (
    'CREATED','PREFLIGHT','RUNNING','CLOUD_ANALYSIS_COMPLETE','CODEX_HANDOFF_READY',
    'AWAITING_RESULT','RESULT_READY','FAILED_RECOVERABLE','BLOCKED'
  )),
  idempotency_key TEXT NOT NULL UNIQUE,
  workflow_instance_id TEXT,
  workflow_attempt INTEGER NOT NULL DEFAULT 0,
  feature_version TEXT,
  strategy_version TEXT,
  feature_snapshot_hash TEXT,
  strategy_snapshot_hash TEXT,
  system_profile_hash TEXT,
  input_hash TEXT,
  prompt_set_version TEXT NOT NULL,
  schema_set_version TEXT NOT NULL,
  completed_steps INTEGER NOT NULL DEFAULT 0,
  total_steps INTEGER NOT NULL DEFAULT 12,
  current_step TEXT,
  blockers_json TEXT NOT NULL DEFAULT '[]',
  warnings_json TEXT NOT NULL DEFAULT '[]',
  fixture_mode INTEGER NOT NULL DEFAULT 0 CHECK(fixture_mode IN (0,1)),
  error_code TEXT,
  error_detail TEXT,
  heartbeat_at TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_analysis_runs_created_at ON analysis_runs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_analysis_runs_status ON analysis_runs(status, updated_at DESC);

CREATE TABLE IF NOT EXISTS workflow_steps (
  run_id TEXT NOT NULL,
  step_id TEXT NOT NULL,
  attempt INTEGER NOT NULL DEFAULT 1,
  step_name TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('PENDING','RUNNING','COMPLETED','FAILED','SKIPPED_REUSED')),
  input_hash TEXT NOT NULL,
  output_hash TEXT,
  model_role TEXT,
  started_at TEXT,
  ended_at TEXT,
  error_code TEXT,
  error_detail TEXT,
  PRIMARY KEY(run_id, step_id, attempt)
);
CREATE INDEX IF NOT EXISTS idx_workflow_steps_run_step ON workflow_steps(run_id, step_id);

CREATE TABLE IF NOT EXISTS workflow_checkpoints (
  run_id TEXT NOT NULL,
  step_id TEXT NOT NULL,
  input_hash TEXT NOT NULL,
  output_hash TEXT NOT NULL,
  artifact_r2_key TEXT NOT NULL,
  artifact_hash TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('COMPLETED','INVALIDATED')),
  metadata_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, step_id)
);
CREATE INDEX IF NOT EXISTS idx_workflow_checkpoints_status ON workflow_checkpoints(run_id, status);

CREATE TABLE IF NOT EXISTS model_calls (
  call_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  step_id TEXT NOT NULL,
  model_id TEXT NOT NULL,
  role TEXT NOT NULL,
  model_version TEXT NOT NULL,
  prompt_version TEXT NOT NULL,
  schema_version TEXT NOT NULL,
  input_hash TEXT NOT NULL,
  raw_response_r2_key TEXT,
  parsed_response_r2_key TEXT,
  prompt_tokens INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0,
  estimated_neurons INTEGER NOT NULL DEFAULT 0,
  started_at TEXT NOT NULL,
  ended_at TEXT,
  retry_count INTEGER NOT NULL DEFAULT 0,
  repair_count INTEGER NOT NULL DEFAULT 0,
  validation_status TEXT NOT NULL,
  source_type TEXT NOT NULL CHECK(source_type IN ('REAL','FIXTURE')),
  error_code TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_model_calls_run_role ON model_calls(run_id, role);
CREATE INDEX IF NOT EXISTS idx_model_calls_date ON model_calls(started_at, source_type);

CREATE TABLE IF NOT EXISTS feature_clusters (
  run_id TEXT NOT NULL,
  cluster_id TEXT NOT NULL,
  cluster_json TEXT NOT NULL,
  source TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, cluster_id)
);

CREATE TABLE IF NOT EXISTS gap_maps (
  run_id TEXT PRIMARY KEY,
  gap_map_json TEXT NOT NULL,
  artifact_hash TEXT NOT NULL,
  r2_key TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS hypotheses (
  run_id TEXT NOT NULL,
  hypothesis_id TEXT NOT NULL,
  search_mode TEXT NOT NULL,
  parent_strategy_id TEXT,
  source_model TEXT NOT NULL,
  source_type TEXT NOT NULL CHECK(source_type IN ('REAL','FIXTURE')),
  hypothesis_json TEXT NOT NULL,
  hypothesis_hash TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, hypothesis_id)
);
CREATE INDEX IF NOT EXISTS idx_hypotheses_run_mode ON hypotheses(run_id, search_mode);

CREATE TABLE IF NOT EXISTS candidates (
  run_id TEXT NOT NULL,
  candidate_id TEXT NOT NULL,
  search_mode TEXT NOT NULL,
  parent_strategy_id TEXT,
  candidate_hash TEXT NOT NULL,
  candidate_json TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'GENERATED',
  source_model TEXT NOT NULL,
  source_type TEXT NOT NULL CHECK(source_type IN ('REAL','FIXTURE')),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, candidate_id),
  UNIQUE(run_id, candidate_hash)
);
CREATE INDEX IF NOT EXISTS idx_candidates_run_id ON candidates(run_id);

CREATE TABLE IF NOT EXISTS candidate_lineage (
  run_id TEXT NOT NULL,
  candidate_id TEXT NOT NULL,
  parent_strategy_id TEXT,
  mutation_type TEXT,
  search_mode TEXT NOT NULL,
  lineage_json TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, candidate_id)
);

CREATE TABLE IF NOT EXISTS static_validation_results (
  run_id TEXT NOT NULL,
  candidate_id TEXT NOT NULL,
  valid INTEGER NOT NULL CHECK(valid IN (0,1)),
  errors_json TEXT NOT NULL DEFAULT '[]',
  warnings_json TEXT NOT NULL DEFAULT '[]',
  candidate_hash TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, candidate_id)
);

CREATE TABLE IF NOT EXISTS audit_issues (
  run_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  target_type TEXT NOT NULL,
  target_id TEXT NOT NULL,
  target_ids_json TEXT NOT NULL,
  category TEXT NOT NULL,
  severity_if_true TEXT NOT NULL,
  evidence_level TEXT NOT NULL,
  critic_model TEXT NOT NULL,
  critic_confidence REAL NOT NULL,
  cross_exam_status TEXT NOT NULL,
  duplicate_of TEXT,
  issue_json TEXT NOT NULL,
  issue_hash TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, issue_id)
);
CREATE INDEX IF NOT EXISTS idx_audit_issues_run_target ON audit_issues(run_id, target_id);
CREATE INDEX IF NOT EXISTS idx_audit_issues_model ON audit_issues(run_id, critic_model);

CREATE TABLE IF NOT EXISTS cross_examinations (
  run_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  status TEXT NOT NULL,
  examination_json TEXT NOT NULL,
  source_model TEXT NOT NULL,
  source_type TEXT NOT NULL CHECK(source_type IN ('REAL','FIXTURE')),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, issue_id)
);

CREATE TABLE IF NOT EXISTS artifacts (
  artifact_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  artifact_type TEXT NOT NULL,
  r2_key TEXT NOT NULL UNIQUE,
  artifact_hash TEXT NOT NULL,
  content_type TEXT NOT NULL,
  byte_size INTEGER NOT NULL,
  schema_version TEXT,
  metadata_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_artifacts_run_type ON artifacts(run_id, artifact_type);

CREATE TABLE IF NOT EXISTS codex_imports (
  import_id TEXT PRIMARY KEY,
  run_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  result_hash TEXT NOT NULL,
  bundle_hash TEXT NOT NULL,
  validation_status TEXT NOT NULL,
  zip_r2_key TEXT,
  error_json TEXT NOT NULL DEFAULT '[]',
  imported_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(run_id, result_hash),
  UNIQUE(run_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_codex_imports_run_id ON codex_imports(run_id);

CREATE TABLE IF NOT EXISTS strategy_verdicts (
  run_id TEXT NOT NULL,
  strategy_id TEXT NOT NULL,
  verdict TEXT NOT NULL,
  verdict_json TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, strategy_id)
);

CREATE TABLE IF NOT EXISTS candidate_verdicts (
  run_id TEXT NOT NULL,
  candidate_id TEXT NOT NULL,
  verdict TEXT NOT NULL,
  verdict_json TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, candidate_id)
);

CREATE TABLE IF NOT EXISTS issue_verdicts (
  run_id TEXT NOT NULL,
  issue_id TEXT NOT NULL,
  verdict TEXT NOT NULL,
  severity TEXT NOT NULL,
  evidence_level TEXT NOT NULL,
  verdict_json TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, issue_id)
);

CREATE TABLE IF NOT EXISTS model_accuracy (
  run_id TEXT NOT NULL,
  model_id TEXT NOT NULL,
  role TEXT NOT NULL,
  proposed_count INTEGER NOT NULL DEFAULT 0,
  confirmed_count INTEGER NOT NULL DEFAULT 0,
  refuted_count INTEGER NOT NULL DEFAULT 0,
  duplicate_count INTEGER NOT NULL DEFAULT 0,
  unsupported_count INTEGER NOT NULL DEFAULT 0,
  unique_confirmed_count INTEGER NOT NULL DEFAULT 0,
  metrics_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(run_id, model_id, role)
);

-- Durable Shioaji execution lifecycle. Live submit remains disabled until the
-- controller gateway, runtime ownership and explicit approval gates pass.
CREATE TABLE IF NOT EXISTS broker_execution_intents (
  intent_id TEXT PRIMARY KEY,
  idempotency_key TEXT NOT NULL UNIQUE,
  account_id INTEGER NOT NULL,
  trade_date TEXT NOT NULL,
  symbol TEXT NOT NULL,
  side TEXT NOT NULL CHECK(side IN ('buy','sell')),
  status TEXT NOT NULL CHECK(status IN ('RESERVED','REVALIDATED','SUBMITTING','ACKNOWLEDGED','PARTIALLY_FILLED','FILLED','CANCELLED','REJECTED','UNKNOWN','BLOCKED')),
  packet_hash TEXT NOT NULL,
  approval_scope TEXT NOT NULL,
  requested_shares INTEGER NOT NULL,
  limit_price REAL NOT NULL,
  intent_json TEXT NOT NULL,
  packet_json TEXT NOT NULL,
  blocked_reason TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_broker_intents_trade_side ON broker_execution_intents(trade_date, side, status);
CREATE INDEX IF NOT EXISTS idx_broker_intents_symbol ON broker_execution_intents(trade_date, symbol, side);

CREATE TABLE IF NOT EXISTS broker_execution_legs (
  leg_id TEXT PRIMARY KEY,
  intent_id TEXT NOT NULL REFERENCES broker_execution_intents(intent_id),
  leg_key TEXT NOT NULL,
  client_tag TEXT NOT NULL UNIQUE,
  lot_type TEXT NOT NULL CHECK(lot_type IN ('board_lot','odd_lot')),
  requested_shares INTEGER NOT NULL,
  broker_quantity INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('RESERVED','SUBMITTING','ACKNOWLEDGED','PARTIALLY_FILLED','FILLED','CANCELLED','REJECTED','UNKNOWN')),
  broker_order_id TEXT,
  submit_attempts INTEGER NOT NULL DEFAULT 0,
  filled_shares INTEGER NOT NULL DEFAULT 0,
  average_fill_price REAL,
  last_error TEXT,
  claimed_at TEXT,
  acknowledged_at TEXT,
  completed_at TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(intent_id, leg_key),
  UNIQUE(broker_order_id)
);
CREATE INDEX IF NOT EXISTS idx_broker_legs_recovery ON broker_execution_legs(status, updated_at);

CREATE TABLE IF NOT EXISTS broker_execution_events (
  event_id TEXT PRIMARY KEY,
  intent_id TEXT,
  leg_id TEXT,
  broker_order_id TEXT,
  client_tag TEXT,
  event_type TEXT NOT NULL CHECK(event_type IN ('INTENT_RESERVED','LEG_CLAIMED','SUBMIT_ACK','SUBMIT_UNKNOWN','SUBMIT_REJECTED','ORDER_CALLBACK','DEAL_CALLBACK','STATUS_RECONCILIATION','CONNECTION_STATE','RECOVERY')),
  event_status TEXT NOT NULL,
  event_time TEXT NOT NULL,
  exchange_sequence TEXT,
  payload_json TEXT NOT NULL,
  source TEXT NOT NULL,
  received_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  FOREIGN KEY(intent_id) REFERENCES broker_execution_intents(intent_id),
  FOREIGN KEY(leg_id) REFERENCES broker_execution_legs(leg_id)
);
CREATE INDEX IF NOT EXISTS idx_broker_events_order_time ON broker_execution_events(broker_order_id, event_time);
CREATE INDEX IF NOT EXISTS idx_broker_events_client_tag ON broker_execution_events(client_tag, event_time);
CREATE INDEX IF NOT EXISTS idx_broker_events_unmatched ON broker_execution_events(broker_order_id, leg_id);

CREATE TABLE IF NOT EXISTS artifact_hard_references (
  reference_id TEXT PRIMARY KEY,
  artifact_id TEXT NOT NULL,
  owner_type TEXT NOT NULL,
  owner_id TEXT NOT NULL,
  active INTEGER NOT NULL DEFAULT 1 CHECK(active IN (0,1)),
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  released_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(owner_type, owner_id, artifact_id)
);
CREATE INDEX IF NOT EXISTS idx_artifact_hard_references_artifact_active
  ON artifact_hard_references(artifact_id, active);
CREATE INDEX IF NOT EXISTS idx_artifact_hard_references_owner_active
  ON artifact_hard_references(owner_type, owner_id, active);

-- ─────────────────────────────────────────────────────────────────────────────
-- 注意：增量 Schema 變更請使用獨立 migration 檔案執行，不要放在這裡
-- 首次部署：wrangler d1 execute stockvision-db --remote --file=./worker/schema.sql
-- v12 升級：wrangler d1 execute stockvision-db --remote --file=./worker/migration_v12.sql
-- ─────────────────────────────────────────────────────────────────────────────

-- Selection outcomes are independent from trade execution outcomes. Never
-- coalesce these labels with predictions.trade_pnl_pct or legacy v2 rewards.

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

CREATE TABLE IF NOT EXISTS domain_projection_outbox (
  event_id TEXT PRIMARY KEY,
  source_domain TEXT NOT NULL,
  target_domain TEXT NOT NULL,
  aggregate_type TEXT NOT NULL,
  aggregate_id TEXT NOT NULL,
  business_date TEXT,
  payload_json TEXT,
  payload_artifact_id TEXT,
  checksum TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending', 'publishing', 'published', 'error')),
  attempt_count INTEGER NOT NULL DEFAULT 0,
  available_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  published_at TEXT,
  last_error TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_domain_projection_outbox_pending
  ON domain_projection_outbox(status, available_at, source_domain, target_domain);

CREATE TABLE IF NOT EXISTS domain_projection_inbox (
  target_domain TEXT NOT NULL,
  event_id TEXT NOT NULL,
  source_domain TEXT NOT NULL,
  aggregate_type TEXT NOT NULL,
  aggregate_id TEXT NOT NULL,
  checksum TEXT NOT NULL,
  applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(target_domain, event_id)
);

CREATE TABLE IF NOT EXISTS data_domain_cutovers (
  domain TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK(status IN ('legacy', 'shadow', 'read_cutover', 'write_cutover', 'complete', 'rollback')),
  source_binding TEXT NOT NULL DEFAULT 'DB',
  target_binding TEXT,
  source_row_count INTEGER,
  target_row_count INTEGER,
  source_checksum TEXT,
  target_checksum TEXT,
  parity_checked_at TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_domain_writer_epochs (
  domain TEXT PRIMARY KEY,
  epoch INTEGER NOT NULL DEFAULT 0 CHECK(epoch >= 0),
  writer_state TEXT NOT NULL DEFAULT 'open' CHECK(writer_state IN ('open', 'quiescing', 'cutover')),
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_domain_table_writer_epochs (
  domain TEXT NOT NULL,
  table_name TEXT NOT NULL,
  epoch INTEGER NOT NULL DEFAULT 0 CHECK(epoch >= 0),
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(domain, table_name)
);

CREATE TABLE IF NOT EXISTS data_domain_cutover_probe_receipts (
  receipt_id TEXT PRIMARY KEY,
  domain TEXT NOT NULL,
  source_epoch INTEGER NOT NULL CHECK(source_epoch >= 0),
  parity_checked_at TEXT NOT NULL,
  read_write_readback_passed INTEGER NOT NULL CHECK(read_write_readback_passed IN (0, 1)),
  rollback_restore_passed INTEGER NOT NULL CHECK(rollback_restore_passed IN (0, 1)),
  status TEXT NOT NULL CHECK(status IN ('passed', 'failed')),
  checked_at TEXT NOT NULL DEFAULT (STRFTIME('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_data_domain_cutover_probe_latest
  ON data_domain_cutover_probe_receipts(domain, checked_at DESC);

CREATE TABLE IF NOT EXISTS data_domain_cutover_probe_canary (
  probe_id TEXT PRIMARY KEY,
  domain TEXT NOT NULL,
  payload TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT (STRFTIME('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TABLE IF NOT EXISTS data_retention_policies (
  policy_id TEXT PRIMARY KEY, domain TEXT NOT NULL, dataset_pattern TEXT NOT NULL,
  hot_retention_days INTEGER NOT NULL, cold_retention_days INTEGER,
  archive_store TEXT NOT NULL CHECK(archive_store IN ('r2', 'gcs', 'none')),
  action TEXT NOT NULL CHECK(action IN ('archive_scrub', 'archive_delete', 'delete_unreferenced', 'retain')),
  hard_reference_protected INTEGER NOT NULL DEFAULT 1 CHECK(hard_reference_protected IN (0, 1)),
  version INTEGER NOT NULL, status TEXT NOT NULL CHECK(status IN ('draft', 'active', 'retired')),
  approved_reason TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS data_retention_runs (
  run_id TEXT PRIMARY KEY, policy_id TEXT NOT NULL, business_date TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('running', 'success', 'error', 'skipped')),
  scanned_rows INTEGER NOT NULL DEFAULT 0, archived_rows INTEGER NOT NULL DEFAULT 0,
  scrubbed_rows INTEGER NOT NULL DEFAULT 0, deleted_rows INTEGER NOT NULL DEFAULT 0,
  archived_bytes INTEGER NOT NULL DEFAULT 0, last_error TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, completed_at TEXT,
  FOREIGN KEY(policy_id) REFERENCES data_retention_policies(policy_id)
);
CREATE INDEX IF NOT EXISTS idx_data_retention_runs_policy_date
  ON data_retention_runs(policy_id, business_date DESC, status);

CREATE TABLE IF NOT EXISTS storage_capacity_daily (
  observed_date TEXT NOT NULL, domain TEXT NOT NULL, binding_name TEXT NOT NULL,
  used_bytes INTEGER NOT NULL, max_bytes INTEGER NOT NULL, utilization_pct REAL NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('healthy', 'warning', 'drain', 'critical')),
  measurement_source TEXT NOT NULL CHECK(measurement_source = 'd1_result_meta_size_after'),
  observed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(observed_date, domain, binding_name)
);

INSERT OR IGNORE INTO data_retention_policies VALUES
  ('audit_json_r2_v1', 'ops', 'strategy_decision_log,screener_funnel_items,paper_execution_events', 90, 2555, 'r2', 'archive_scrub', 1, 1, 'active', 'Preserve scalar learning/execution rows; move large verified JSON to R2', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('legacy_hot_r2_v1', 'ops', 'obsolete_screener,superseded_pending,null_date_predictions,intraday_manifests,state_space_shadow,staging_orphans', 30, 730, 'r2', 'archive_delete', 1, 1, 'active', 'Only obsolete or superseded cohorts may be deleted after checksum-verified archive', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('canonical_market_hot_v1', 'market', 'canonical_market_and_fundamental_pit', 504, 3650, 'r2', 'archive_delete', 1, 1, 'active', '504-day hot PIT window; active artifact hard references block retirement', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('learning_lineage_v1', 'learning', 'predictions,labels,replay,snapshots,oof', 730, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'Keep two years hot; active/champion hard references block archive deletion; retain ten-year verified cold lineage', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('execution_ledger_v1', 'execution', 'orders,fills,positions,reconciliation,execution_events', 730, 3650, 'r2', 'archive_delete', 1, 1, 'active', 'Keep two years hot and preserve checksum-verified execution evidence for ten years in cold storage', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('research_runs_v1', 'research', 'backtests,optuna,pbo,discovery', 180, 1825, 'r2', 'archive_delete', 1, 1, 'active', 'Bounded research hot store with five-year reproducibility archive', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);

CREATE INDEX IF NOT EXISTS idx_prices_date_stock ON stock_prices(date, stock_id);

CREATE TABLE IF NOT EXISTS market_breadth (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  date TEXT NOT NULL UNIQUE,
  advance_count INTEGER,
  decline_count INTEGER,
  unchanged_count INTEGER,
  advance_ratio REAL,
  bull_alignment_pct REAL,
  new_high_count INTEGER,
  new_low_count INTEGER,
  margin_balance REAL,
  short_balance REAL,
  margin_maintenance REAL,
  sample_size INTEGER,
  limit_down_count INTEGER,
  created_at TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS market_trading_sessions (
  session_date TEXT PRIMARY KEY,
  source TEXT NOT NULL,
  sample_size INTEGER NOT NULL,
  materialized_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK(sample_size > 0)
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

CREATE TABLE IF NOT EXISTS price_horizon_projection_status (
  signal_date TEXT PRIMARY KEY,
  entry_date TEXT NOT NULL,
  exit_date TEXT NOT NULL,
  candidate_count INTEGER NOT NULL,
  materialized_count INTEGER NOT NULL,
  rejected_count INTEGER NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('success', 'incomplete', 'empty')),
  source TEXT NOT NULL,
  projection_version TEXT NOT NULL,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CHECK(candidate_count >= 0),
  CHECK(materialized_count >= 0),
  CHECK(rejected_count >= 0),
  CHECK(materialized_count + rejected_count = candidate_count)
);

CREATE TABLE IF NOT EXISTS price_horizon_projection_runs (
  run_id TEXT PRIMARY KEY,
  start_date TEXT NOT NULL,
  end_date TEXT NOT NULL,
  outcome_as_of_date TEXT NOT NULL,
  eligible_signal_dates INTEGER NOT NULL DEFAULT 0,
  processed_signal_dates INTEGER NOT NULL DEFAULT 0,
  skipped_complete_dates INTEGER NOT NULL DEFAULT 0,
  candidate_count INTEGER NOT NULL DEFAULT 0,
  materialized_count INTEGER NOT NULL DEFAULT 0,
  rejected_count INTEGER NOT NULL DEFAULT 0,
  status TEXT NOT NULL CHECK(status IN ('running', 'success', 'complete_with_rejections', 'error')),
  last_error TEXT,
  started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  completed_at TEXT
);

INSERT OR IGNORE INTO data_retention_policies VALUES
  ('market_sessions_hot_v1', 'market', 'market_trading_sessions', 730, 3650, 'r2', 'retain', 1, 1, 'active', 'Card #874 (#733 HMM v4): retain observed exchange sessions from 2020-05-04 onward in hot D1 while keeping ten-year R2 cold archive', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('price_horizon_learning_v1', 'learning', 'price_horizon_labels_v1,price_horizon_projection_status', 730, NULL, 'r2', 'retain', 1, 1, 'active', 'Executable five-session labels remain protected while referenced by active or champion artifacts', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('price_horizon_rejections_v1', 'learning', 'price_horizon_label_rejections_v1', 90, 730, 'r2', 'archive_delete', 1, 1, 'active', 'Missing price evidence is retained hot for repair and cold for lineage audit', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP),
  ('price_horizon_ops_v1', 'ops', 'price_horizon_projection_runs', 504, 1825, 'r2', 'archive_delete', 1, 1, 'active', 'Projection run summaries remain available for lifecycle and SLA audits', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);

-- Multi-D1 shadow backfill control plane.
CREATE TABLE IF NOT EXISTS data_domain_backfill_cursors (
  domain TEXT NOT NULL,
  table_name TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pending','running','complete','error')),
  cursor_json TEXT,
  rows_copied INTEGER NOT NULL DEFAULT 0,
  last_batch_rows INTEGER NOT NULL DEFAULT 0,
  last_source_checksum TEXT,
  last_target_checksum TEXT,
  error_code TEXT,
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(domain, table_name)
);
CREATE INDEX IF NOT EXISTS idx_data_domain_backfill_status
  ON data_domain_backfill_cursors(status, domain, updated_at);

CREATE TABLE IF NOT EXISTS data_domain_parity_checks (
  check_id TEXT PRIMARY KEY,
  domain TEXT NOT NULL,
  table_name TEXT NOT NULL,
  check_kind TEXT NOT NULL,
  status TEXT NOT NULL CHECK(status IN ('pass','fail','blocked')),
  source_count INTEGER,
  target_count INTEGER,
  source_checksum TEXT,
  target_checksum TEXT,
  evidence_json TEXT NOT NULL DEFAULT '{}',
  checked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_data_domain_parity_latest
  ON data_domain_parity_checks(domain, table_name, checked_at DESC);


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
  residual_spread REAL,
  residual_spread_lcb90 REAL,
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

-- Serving-bound T+5 evidence for the exact Fusion artifact used at decision time.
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

-- Fresh-schema parity for data-domain authority, revision fencing, and
-- bounded expected-return history validation. Keep equivalent to 0107-0109.
-- Every shadow mutation requires an explicit inactive cutover authority row.
-- Missing authority is fail-closed in application code; this migration only
-- seeds absent domains and never advances an existing cutover state.
INSERT INTO data_domain_cutovers(domain, status, source_binding, target_binding)
VALUES
  ('core', 'legacy', 'DB', 'CORE_DB'),
  ('market', 'legacy', 'DB', 'MARKET_DB'),
  ('learning', 'legacy', 'DB', 'LEARNING_DB'),
  ('ops', 'legacy', 'DB', 'OPS_DB'),
  ('execution', 'legacy', 'DB', 'EXECUTION_DB'),
  ('paper', 'legacy', 'DB', 'PAPER_DB'),
  ('research', 'legacy', 'DB', 'RESEARCH_DB')
ON CONFLICT(domain) DO NOTHING;


-- Monotonic mutation epochs for the four Learning control tables in legacy DB.
-- Rolling parity receipts bind these epochs so same-row-count UPDATEs cannot
-- remain hidden behind a completed keyset cursor.
CREATE TABLE IF NOT EXISTS data_domain_control_revisions (
  table_name TEXT PRIMARY KEY CHECK(table_name IN (
    'model_artifact_registry',
    'expected_return_artifact_payloads',
    'model_champion_history',
    'model_champion_pointers'
  )),
  revision INTEGER NOT NULL DEFAULT 0 CHECK(revision >= 0),
  updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO data_domain_control_revisions(table_name, revision)
VALUES
  ('model_artifact_registry', 0),
  ('expected_return_artifact_payloads', 0),
  ('model_champion_history', 0),
  ('model_champion_pointers', 0)
ON CONFLICT(table_name) DO NOTHING;

CREATE TRIGGER IF NOT EXISTS trg_model_artifact_registry_revision_insert
AFTER INSERT ON model_artifact_registry
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_artifact_registry', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_artifact_registry_revision_update
AFTER UPDATE ON model_artifact_registry
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_artifact_registry', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_artifact_registry_revision_delete
AFTER DELETE ON model_artifact_registry
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_artifact_registry', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_expected_return_artifact_payloads_revision_insert
AFTER INSERT ON expected_return_artifact_payloads
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('expected_return_artifact_payloads', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_expected_return_artifact_payloads_revision_update
AFTER UPDATE ON expected_return_artifact_payloads
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('expected_return_artifact_payloads', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_expected_return_artifact_payloads_revision_delete
AFTER DELETE ON expected_return_artifact_payloads
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('expected_return_artifact_payloads', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_champion_history_revision_insert
AFTER INSERT ON model_champion_history
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_champion_history', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_champion_history_revision_update
AFTER UPDATE ON model_champion_history
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_champion_history', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_champion_history_revision_delete
AFTER DELETE ON model_champion_history
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_champion_history', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_champion_pointers_revision_insert
AFTER INSERT ON model_champion_pointers
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_champion_pointers', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_champion_pointers_revision_update
AFTER UPDATE ON model_champion_pointers
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_champion_pointers', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;

CREATE TRIGGER IF NOT EXISTS trg_model_champion_pointers_revision_delete
AFTER DELETE ON model_champion_pointers
BEGIN
  INSERT INTO data_domain_control_revisions(table_name, revision, updated_at)
  VALUES ('model_champion_pointers', 1, CURRENT_TIMESTAMP)
  ON CONFLICT(table_name) DO UPDATE SET
    revision=revision + 1,
    updated_at=CURRENT_TIMESTAMP;
END;


-- Supports bounded keyset pagination for the two-owner expected-return
-- history semantic guard.  event_id is the deterministic tie-breaker used by
-- both interval adjacency and the resumable cursor.
CREATE INDEX IF NOT EXISTS idx_model_champion_history_semantic_scan
  ON model_champion_history(model_name, effective_at, event_id);

CREATE TABLE IF NOT EXISTS canonical_revenue_observations_v2 (
  stock_id TEXT NOT NULL,
  revenue_month TEXT NOT NULL,
  market_segment TEXT,
  revenue REAL,
  previous_month_revenue REAL,
  last_year_month_revenue REAL,
  mom REAL,
  yoy REAL,
  cumulative_revenue REAL,
  last_year_cumulative_revenue REAL,
  previous_comparison_pct REAL,
  source TEXT NOT NULL,
  lineage_json TEXT NOT NULL,
  source_as_of_date TEXT NOT NULL,
  knowledge_time TEXT NOT NULL,
  observation_run_id TEXT NOT NULL,
  payload_checksum TEXT NOT NULL,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY(stock_id, revenue_month, source, payload_checksum),
  CHECK(length(payload_checksum) = 71)
);

CREATE INDEX IF NOT EXISTS idx_revenue_observations_v2_stock_knowledge
  ON canonical_revenue_observations_v2(stock_id, knowledge_time, revenue_month);


-- Expected-return owner state is distinct from learned champion pointers.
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

-- Immutable Market-D1 regime history; KV is current-state cache only.
CREATE TABLE IF NOT EXISTS market_regime_state_history_v1 (
  run_date TEXT PRIMARY KEY,
  schema_version TEXT NOT NULL CHECK(schema_version='market-regime-state-v1'),
  effective_label TEXT NOT NULL CHECK(effective_label IN ('bull_market','bear_market','volatile','sideways')),
  raw_label TEXT NOT NULL CHECK(raw_label IN ('bull_market','bear_market','volatile','sideways')),
  family TEXT NOT NULL CHECK(family IN ('bull','bear','volatile','sideways')),
  source TEXT NOT NULL,
  hmm_state INTEGER NOT NULL,
  regime_index INTEGER NOT NULL,
  state_json TEXT NOT NULL,
  state_checksum TEXT NOT NULL CHECK(length(state_checksum)=64),
  computed_at TEXT NOT NULL,
  persisted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_market_regime_state_history_v1_computed
  ON market_regime_state_history_v1(computed_at DESC, run_date DESC);

-- Prospective PIT residual-momentum challenger replacing the retired sector-rotation shadow.
-- This table has no production scoring, candidate-set, debate, sizing, or order authority.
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

-- Bound cold-history lookup cost by artifact identity instead of scanning all run items.
CREATE INDEX IF NOT EXISTS idx_retention_item_artifact_release
ON data_retention_run_items (
 (CASE WHEN json_valid(evidence_json) THEN json_extract(evidence_json,'$.artifact_id') END),
 status,deleted_rows,completed_at
);
CREATE INDEX IF NOT EXISTS idx_artifact_retention_history
ON run_artifacts(domain,schema_version,artifact_id);
