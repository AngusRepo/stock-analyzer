-- Card #631 PR-1 (d1-retention-batch): ops migration 0031.
-- C-2 / C-7: add hot_window_unit to data_retention_dataset_gates so every policy & dataset
-- explicitly declares 'days' or 'sessions' (code & policy cannot silently disagree).
-- Registers new hot-window policies (paper_process_hot_v1, ops_funnel_hot_v1,
-- market_short_hot_v1, ops_maintenance_v1) and inserts ALL new per-dataset gates as
-- status='draft' / action='archive_only' so deploy itself deletes/scrubs 0 rows.
-- O-4: adds partial index for bounded no-op data_retention_run_items cleanup (30 days).

ALTER TABLE data_retention_dataset_gates
  ADD COLUMN hot_window_unit TEXT NOT NULL DEFAULT 'days'
  CHECK(hot_window_unit IN ('days', 'sessions'));

INSERT OR IGNORE INTO data_retention_policies
  (policy_id, domain, dataset_pattern, hot_retention_days, cold_retention_days,
   archive_store, action, hard_reference_protected, version, status, approved_reason)
VALUES
  ('paper_process_hot_v1', 'paper', 'pending_buy_*|paper_execution_events|paper_decision_attribution|exit_shadow_log',
   90, 3650, 'r2', 'archive_delete', 1, 1, 'active',
   'Card #631 PR-1 (P-2): paper process tables hot-window drain gated per dataset (draft by default)'),
  ('ops_funnel_hot_v1', 'ops', 'screener_funnel_items',
   90, 3650, 'r2', 'archive_delete', 1, 1, 'active',
   'Card #631 PR-1 (O-1): ops screener_funnel_items non-final/non-scoring hot-window drain gated per dataset (draft by default)'),
  ('market_short_hot_v1', 'market', 'canonical_broker_rank_daily|stock_theme_features|theme_signals|sector_flow|sector_flow_stocks|canonical_regime_context_daily|canonical_institutional_amount_daily|canonical_futures_daily',
   90, 3650, 'r2', 'archive_delete', 1, 1, 'active',
   'Card #631 PR-1 (MK-6a): market short-window tables hot-window drain gated per dataset (draft by default)'),
  ('ops_maintenance_v1', 'ops', 'scheduler_execution_tickets_v1|data_retention_run_items_noop',
   45, NULL, 'none', 'delete_unreferenced', 0, 1, 'active',
   'Card #631 PR-1 (O-4, W-8): ops terminal ticket & no-op retention ledger metadata cleanup without cold archive (draft by default)');

-- All new dataset gates start as status='draft', action='archive_only' (0 rows deleted/scrubbed on deploy).
INSERT OR IGNORE INTO data_retention_dataset_gates
  (policy_id, dataset_id, hot_retention_days, hot_window_unit, action, status, approved_reason)
VALUES
  -- P-2: paper process tables (Wei W-3: sessions; W-5: reconciliation & live_execution_shadow retained permanently)
  ('paper_process_hot_v1', 'pending_buy_filter_audit', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 P-2 draft: child-first FK order (1/3) before pending_buy_runs'),
  ('paper_process_hot_v1', 'pending_buy_items', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 P-2 draft: child-first FK order (2/3) before pending_buy_runs'),
  ('paper_process_hot_v1', 'pending_buy_runs', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 P-2 draft: parent (3/3) deleted only when child tables have 0 matching rows'),
  ('paper_process_hot_v1', 'paper_execution_events', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 P-2 draft: non-ledger event whitelist only; ledger events retained permanently (W-5)'),
  ('paper_process_hot_v1', 'paper_decision_attribution', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 P-2 draft: write-only challenger attribution hot window 90 sessions'),
  ('paper_process_hot_v1', 'exit_shadow_log', 180, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 P-2 draft: 180 sessions excluding any symbol currently held in paper_positions'),

  -- O-1: ops funnel non-final/non-scoring items (runs never deleted)
  ('ops_funnel_hot_v1', 'screener_funnel_items', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 O-1 draft: delete non-(final_selection,scoring) items older than 90 sessions; runs retained'),

  -- O-4: ops terminal scheduler tickets (45d) & no-op retention run items (30d); W-8 no cold archive
  ('ops_maintenance_v1', 'scheduler_execution_tickets_v1', 45, 'days', 'archive_only', 'draft',
   'Card #631 PR-1 O-4 draft (W-8 no cold archive): shorten terminal ticket cleanup from 400d to 45d by business_date'),
  ('ops_maintenance_v1', 'data_retention_run_items_noop', 30, 'days', 'archive_only', 'draft',
   'Card #631 PR-1 O-4 draft (W-8/C-6 no cold archive): bounded cleanup of 30d+ no-op retention items and empty no-op runs'),

  -- MK-6a: market short-window tables (90 sessions; W-1 sector_flow_stocks included; W-2 tw_business_indicators 250 sessions)
  ('market_short_hot_v1', 'canonical_broker_rank_daily', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft: 90 sessions with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'stock_theme_features', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft: 90 sessions with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'theme_signals', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft: 90 sessions with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'sector_flow', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft: 90 sessions with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'sector_flow_stocks', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft (W-1): 90 sessions with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'canonical_regime_context_daily', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft: 90 sessions excluding tw_business_indicators (W-2) with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'canonical_regime_context_tw_business_indicators', 250, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft (W-2): tw_business_indicators monthly dataset 250 sessions with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'canonical_institutional_amount_daily', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft: 90 sessions with released-date floor trigger (C-8)'),
  ('market_short_hot_v1', 'canonical_futures_daily', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 MK-6a draft: 90 sessions with released-date floor trigger (C-8)'),

  -- L-5, L-6, LH: learning hot-window datasets
  ('learning_lineage_v1', 'price_horizon_labels_v2', 127, 'days', 'archive_only', 'draft',
   'Card #631 PR-1 L-5 draft: 127 calendar days (120d reader floor + 7d buffer) with released-date floor trigger'),
  ('learning_lineage_v1', 'pit_factor_shadow_daily_v1', 90, 'sessions', 'archive_only', 'draft',
   'Card #631 PR-1 L-6 draft: 90 trading sessions (readers <= 60 sessions)'),
  ('learning_lineage_v1', 'persona_opinions', 120, 'days', 'archive_only', 'draft',
   'Card #631 PR-1 LH draft: 120 calendar days'),
  ('learning_lineage_v1', 'strategy_candidate_contexts', 120, 'days', 'archive_only', 'draft',
   'Card #631 PR-1 LH draft: 120 calendar days excluding contexts referenced by hot strategy_decision_log'),
  ('learning_lineage_v1', 'meta_shadow_decisions', 120, 'days', 'archive_only', 'draft',
   'Card #631 PR-1 LH draft: 120 calendar days settled rows only (counterfactual_reward IS NOT NULL) with atomic cold stats rollup');

-- O-4: partial index for bounded no-op data_retention_run_items cleanup (30d).
CREATE INDEX IF NOT EXISTS idx_retention_run_items_noop_completed
  ON data_retention_run_items(completed_at)
  WHERE deleted_rows=0 AND archived_rows=0 AND scrubbed_rows=0;

-- O-1 (F3): partial index excluding permanently retained final_selection/scoring rows
-- so O-1 candidate & backlog probe scans stay O(eligible) rather than walking 450k+ permanent rows.
CREATE INDEX IF NOT EXISTS idx_screener_funnel_items_drain_eligible
  ON screener_funnel_items(date, id)
  WHERE stage NOT IN ('final_selection','scoring');
