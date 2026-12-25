# StockVision 7-Domain Full SQL Inventory (Reads + Writes)

- Schema version: `stockvision-cloudsql-p0-all-sql-inventory-v1`
- Spec: `output/cloudsql-pg-native-cutover-20261225/SPEC.md`
- Total statements (deduplicated per statement, line-number-independent): **3216** (Reads: **2268**, Writes: **948**, Files: **550**)
- Machine-translatable (`yes`): **2348** (73.0%)
- Manual PG rewrite (`no`): **868**
- Unclassified: **0**

## Breakdown by Domain

| Domain | Reads | Writes | Total | Files | Auto-Draft (`yes`) | Manual (`no`) | Auto % |
|---|---:|---:|---:|---:|---:|---:|---:|
| `learning` | 776 | 302 | 1078 | 249 | 795 | 283 | 73.7% |
| `market` | 428 | 98 | 526 | 141 | 380 | 146 | 72.2% |
| `ops` | 401 | 324 | 725 | 178 | 577 | 148 | 79.6% |
| `core` | 182 | 46 | 228 | 101 | 149 | 79 | 65.4% |
| `paper` | 304 | 131 | 435 | 113 | 374 | 61 | 86.0% |
| `research` | 39 | 19 | 58 | 15 | 45 | 13 | 77.6% |
| `execution` | 14 | 14 | 28 | 5 | 28 | 0 | 100.0% |
| `multi_domain` | 47 | 12 | 59 | 24 | 0 | 59 | 0.0% |
| `system_meta` | 77 | 2 | 79 | 49 | 0 | 79 | 0.0% |

## Top Manual-Rewrite Reasons

| Reason | Count |
|---|---:|
| `dynamic_sql_template` | 622 |
| `sqlite_system_meta` | 59 |
| `table_valued_function_manual_rewrite:json_each` | 32 |
| `function_not_whitelisted` | 22 |
| `multi_domain_shared_sql` | 17 |
| `unsupported_function:json` | 13 |
| `unsupported_datetime_modifier` | 12 |
| `indexed_by_manual_rewrite` | 12 |
| `rowid_reference_manual_rewrite` | 10 |
| `json_extract_table_column_unsupported` | 9 |
| `forbidden_identifier` | 8 |
| `insert_select_missing_identity` | 6 |
| `unexpected_expression_token` | 5 |
| `json_type_manual_rewrite` | 4 |
| `sum_non_bigint_unsupported` | 4 |
| `column_not_whitelisted` | 3 |
| `unsupported_function:json_group_array` | 3 |
| `unsupported_insert_source` | 2 |
| `unexpected_character` | 2 |
| `expected_keyword_select` | 2 |
| `invalid_julianday_arity` | 2 |
| `table_not_in_domain_schema:workers_ai_debate_balances_v2` | 2 |
| `values_column_count_mismatch` | 1 |
| `semicolon_not_allowed` | 1 |
| `expected_identifier` | 1 |

## Pilot Domain Detail: `execution`

| File | Function | Dir | Verb | Tables | Auto-Draft | Reason |
|---|---|---|---|---|---|---|
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_intents` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_intents` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `INSERT INTO` | `broker_execution_intents` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `INSERT INTO` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `INSERT INTO` | `broker_execution_events` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_events` | `yes` | `-` |
| `worker/src/lib/dailyExecutionPaperLineage.ts` | `<module>` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `-` |
| `worker/src/lib/dailyExecutionPaperLineage.ts` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `-` |
| `worker/src/lib/riskAudit.ts` | `<module>` | `write` | `INSERT INTO` | `risk_audit_log` | `yes` | `-` |
| `worker/src/lib/riskAudit.ts` | `<module>` | `write` | `DELETE FROM` | `risk_audit_log` | `yes` | `-` |
| `worker/src/lib/shadowEvidenceClocks.ts` | `rfsClock` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `-` |
| `worker/src/monitoring/evidenceClocks.ts` | `rfsClock` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `-` |

## Pilot Domain Detail: `research`

| File | Function | Dir | Verb | Tables | Auto-Draft | Reason |
|---|---|---|---|---|---|---|
| `ml-controller/graphs/weekly_audit_graph.py` | `generate_weekly_audit` | `read` | `SELECT` | `pbo_results` | `yes` | `-` |
| `ml-controller/graphs/weekly_audit_graph.py` | `generate_weekly_audit` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `-` |
| `ml-controller/routers/backtest.py` | `reconcile_weekly_backtest_research_bundle` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `-` |
| `ml-controller/routers/backtest.py` | `reconcile_weekly_backtest_research_bundle` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `ml-controller/routers/backtest.py` | `reconcile_weekly_backtest_research_bundle` | `read` | `SELECT` | `pbo_results` | `yes` | `-` |
| `ml-controller/scripts/backfill_research_trial_ledger.py` | `sql` | `write` | `INSERT INTO` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `dynamic_sql_template` |
| `ml-controller/services/backtest_result_store.py` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `ml-controller/services/backtest_result_store.py` | `build_replay_backtest_insert` | `write` | `INSERT OR IGNORE INTO` | `backtest_results` | `yes` | `-` |
| `ml-controller/services/backtest_service.py` | `run_full_backtest` | `write` | `INSERT OR REPLACE INTO` | `backtest_results` | `yes` | `-` |
| `ml-controller/services/monte_carlo_service.py` | `run_monte_carlo_mdd` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `-` |
| `ml-controller/services/monte_carlo_service.py` | `run_monte_carlo_mdd` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `ml-controller/services/monte_carlo_service.py` | `run_monte_carlo_mdd` | `write` | `INSERT OR IGNORE INTO` | `monte_carlo_results` | `yes` | `-` |
| `ml-controller/services/pbo_audit_store.py` | `build_pbo_audit_insert` | `write` | `INSERT OR REPLACE INTO` | `pbo_results` | `yes` | `-` |
| `ml-controller/services/pbo_service.py` | `persist_pbo_attempt_receipt` | `read` | `SELECT` | `pbo_attempt_receipts` | `yes` | `-` |
| `ml-controller/services/pbo_service.py` | `persist_pbo_attempt_receipt` | `write` | `INSERT OR IGNORE INTO` | `pbo_attempt_receipts` | `yes` | `-` |
| `ml-controller/services/pbo_service.py` | `run_pbo_analysis` | `read` | `SELECT` | `pbo_results` | `yes` | `-` |
| `ml-controller/services/pbo_service.py` | `run_pbo_analysis` | `read` | `SELECT` | `pbo_results` | `yes` | `-` |
| `ml-controller/services/pbo_service.py` | `run_pbo_analysis` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `ml-controller/services/pbo_service.py` | `run_pbo_analysis` | `write` | `INSERT OR IGNORE INTO` | `pbo_results` | `yes` | `-` |
| `ml-controller/services/promotion_service.py` | `load_latest_gate_inputs` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `-` |
| `ml-controller/services/promotion_service.py` | `load_latest_gate_inputs` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `ml-controller/services/promotion_service.py` | `load_latest_gate_inputs` | `read` | `SELECT` | `pbo_results` | `yes` | `-` |
| `ml-controller/services/research_trial_ledger.py` | `append` | `read` | `SELECT` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `dynamic_sql_template` |
| `ml-controller/services/research_trial_ledger.py` | `append` | `write` | `INSERT INTO` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `dynamic_sql_template` |
| `ml-controller/services/research_trial_ledger.py` | `verified_rows` | `read` | `SELECT` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `read` | `SELECT` | `strategy_mining_candidates` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `UPDATE` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `INSERT OR REPLACE INTO` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `UPDATE` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `UPDATE` | `strategy_backtest_results` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_existing_run_row` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_load_previous_completed_telemetry` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_persist_backtests` | `read` | `SELECT` | `strategy_backtest_results` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_persist_backtests` | `read` | `SELECT` | `strategy_backtest_results` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_persist_backtests` | `write` | `INSERT INTO` | `strategy_backtest_results` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_persist_candidate_similarity` | `write` | `INSERT OR REPLACE INTO` | `strategy_similarity_matrix` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_persist_candidates` | `write` | `INSERT OR REPLACE INTO` | `strategy_mining_candidates` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_persist_promotion_packets` | `write` | `INSERT OR REPLACE INTO` | `strategy_promotion_ledger` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_prior_multiple_testing_runs` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_backtest_results` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_mining_candidates` | `yes` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_promotion_ledger` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_promotion_ledger` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_backtest_results` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `write` | `UPDATE` | `strategy_promotion_ledger` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `write` | `UPDATE` | `strategy_backtest_results` | `no` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `write` | `UPDATE` | `strategy_mining_candidates` | `no` | `dynamic_sql_template` |
| `worker/src/lib/observabilityEvents.ts` | `extractValidationPacketFromBacktestRow` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `worker/src/lib/paperDrawdownCheck.ts` | `<module>` | `read` | `WITH_SELECT` | `monte_carlo_results` | `yes` | `-` |
| `worker/src/lib/paperDrawdownCheck.ts` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `worker/src/lib/strategyPortfolioMetrics.ts` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `pbo_attempt_receipts, pbo_results` | `yes` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `pbo_results` | `yes` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `-` |
