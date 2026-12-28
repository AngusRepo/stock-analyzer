# StockVision 7-Domain Full SQL Inventory (Reads + Writes)

- Schema version: `stockvision-cloudsql-p0-all-sql-inventory-v2`
- Spec: `output/cloudsql-pg-native-cutover-20261225/SPEC.md`
- Total statements (deduplicated per statement, line-number-independent): **3434** (Reads: **2447**, Writes: **987**, Files: **569**)
- Machine-translatable (`yes`): **2433** (70.9%)
- Manual PG rewrite (`no`): **1001**
- PG-native migrated & parity-verified (catalog-matched): **143** (offline tool exempt: **8**, pending: **3283**)
- Allowlisted non-domain SQL (explicit rationale): **33**
- Unclassified: **0**

## Breakdown by Domain

| Domain | Reads | Writes | Total | Files | Auto-Draft (`yes`) | Manual (`no`) | Auto % | PG Verified | PG Pending | Writes Needing Lock |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `learning` | 805 | 296 | 1101 | 249 | 791 | 310 | 71.8% | 0 | 1101 | 54 |
| `market` | 463 | 107 | 570 | 147 | 389 | 181 | 68.2% | 0 | 570 | 15 |
| `ops` | 413 | 327 | 740 | 183 | 572 | 168 | 77.3% | 0 | 740 | 48 |
| `core` | 185 | 51 | 236 | 101 | 157 | 79 | 66.5% | 0 | 236 | 2 |
| `paper` | 326 | 132 | 458 | 116 | 394 | 64 | 86.0% | 0 | 458 | 25 |
| `research` | 32 | 19 | 51 | 15 | 41 | 10 | 80.4% | 50 | 0 | 2 |
| `execution` | 65 | 34 | 99 | 16 | 89 | 10 | 89.9% | 92 | 0 | 3 |
| `multi_domain` | 71 | 19 | 90 | 35 | 0 | 90 | 0.0% | 0 | 90 | 4 |
| `system_meta` | 87 | 2 | 89 | 53 | 0 | 89 | 0.0% | 1 | 88 | 0 |

## Top Manual-Rewrite Reasons

| Reason | Count |
|---|---:|
| `dynamic_sql_template` | 739 |
| `sqlite_system_meta` | 67 |
| `table_valued_function_manual_rewrite:json_each` | 31 |
| `function_not_whitelisted` | 23 |
| `multi_domain_shared_sql` | 17 |
| `unsupported_function:json` | 14 |
| `unsupported_datetime_modifier` | 12 |
| `indexed_by_manual_rewrite` | 10 |
| `json_extract_table_column_unsupported` | 9 |
| `rowid_reference_manual_rewrite` | 9 |
| `forbidden_identifier` | 8 |
| `insert_select_missing_identity` | 7 |
| `json_type_manual_rewrite` | 5 |
| `sum_non_bigint_unsupported` | 5 |
| `unexpected_expression_token` | 5 |
| `column_not_whitelisted` | 3 |
| `unsupported_function:json_group_array` | 3 |
| `forbidden_identifier_prefix:pg_` | 3 |
| `unsupported_insert_source` | 2 |
| `unexpected_character` | 2 |
| `semicolon_not_allowed` | 2 |
| `unexpected_syntax` | 2 |
| `expected_keyword_select` | 2 |
| `invalid_julianday_arity` | 2 |
| `table_not_in_domain_schema:futures_price` | 2 |

## Pilot Domain Detail: `execution`

| File | Function | Dir | Verb | Tables | Auto-Draft | PG Status | Lock | Reason |
|---|---|---|---|---|---|---|---|---|
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_intents` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_intents` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `INSERT INTO` | `broker_execution_intents` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `INSERT INTO` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `INSERT INTO` | `broker_execution_events` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/broker_execution_repository.py` | `<module>` | `write` | `UPDATE` | `broker_execution_events` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/execution_submission_control.py` | `<module>` | `read` | `SELECT` | `live_submission_control_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/execution_submission_control.py` | `<module>` | `read` | `SELECT` | `live_submission_control_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/execution_submission_control.py` | `<module>` | `read` | `SELECT` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/execution_submission_control.py` | `<module>` | `write` | `INSERT INTO` | `live_submission_control_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_submission_control:v1', 0))` | `-` |
| `ml-controller/services/execution_submission_control.py` | `<module>` | `write` | `INSERT INTO` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_alert_state:v1', 0))` | `-` |
| `ml-controller/services/live_account_snapshot.py` | `<module>` | `read` | `SELECT` | `live_account_observations_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_account_snapshot.py` | `<module>` | `write` | `INSERT INTO` | `live_account_observations_v1` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_orders_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_orders_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_orders_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_orders_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_orders_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_orders_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_orders_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `read` | `SELECT` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `write` | `UPDATE` | `live_intake_orders_v1` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `write` | `INSERT INTO` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_alert_state:v1', 0))` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `write` | `DELETE FROM` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_alert_state:v1', 0))` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `write` | `INSERT INTO` | `live_intake_orders_v1` | `no` | `migrated_verified` | `single_row` | `dynamic_sql_template` |
| `ml-controller/services/live_intake.py` | `<module>` | `write` | `DELETE FROM` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_alert_state:v1', 0))` | `-` |
| `ml-controller/services/live_intake.py` | `<module>` | `write` | `DELETE FROM` | `live_intake_alert_state_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_alert_state:v1', 0))` | `-` |
| `ml-controller/services/live_intake_lease.py` | `<module>` | `read` | `SELECT` | `live_intake_lease_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_intake_lease.py` | `<module>` | `write` | `UPDATE` | `live_intake_lease_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_lease:v1', 0))` | `-` |
| `ml-controller/services/live_intake_lease.py` | `<module>` | `write` | `INSERT INTO` | `live_intake_lease_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_lease:v1', 0))` | `-` |
| `ml-controller/services/live_intake_lease.py` | `<module>` | `write` | `UPDATE` | `live_intake_lease_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_lease:v1', 0))` | `-` |
| `ml-controller/services/live_intake_lease.py` | `<module>` | `write` | `UPDATE` | `live_intake_lease_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_intake_lease:v1', 0))` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_daily_snapshots_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_cash_flows_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_cash_flows_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_cash_flows_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_cash_flows_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_cash_flows_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_cash_flows_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `read` | `SELECT` | `live_daily_snapshots_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `write` | `INSERT INTO` | `live_cash_flows_v1, live_daily_snapshots_v1` | `no` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `sum_non_bigint_unsupported` |
| `ml-controller/services/live_ledger.py` | `<module>` | `write` | `INSERT INTO` | `live_cash_flows_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/live_ledger.py` | `<module>` | `write` | `INSERT INTO` | `live_cash_flows_v1, live_daily_snapshots_v1` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/live_ledger.py` | `LiveLedger.list_cash_flows` | `read` | `SELECT` | `live_cash_flows_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `read` | `SELECT` | `broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `read` | `SELECT` | `broker_execution_intents, broker_execution_legs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `write` | `INSERT INTO` | `broker_execution_events` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `write` | `UPDATE` | `broker_execution_legs` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `ml-controller/services/live_position_alignment.py` | `<module>` | `write` | `UPDATE` | `broker_execution_intents` | `yes` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:live_ledger_and_nav:v1', 0))` | `-` |
| `tools/live/live_position_align.py` | `_dry_run_check` | `read` | `SELECT` | `broker_execution_events` | `yes` | `offline_tool_exempt` | `-` | `-` |
| `tools/live/r4_gate_collect.py` | `<module>` | `read` | `SELECT` | `live_account_observations_v1` | `yes` | `offline_tool_exempt` | `-` | `-` |
| `tools/live/r4_gate_collect.py` | `<module>` | `read` | `SELECT` | `live_account_observations_v1` | `yes` | `offline_tool_exempt` | `-` | `-` |
| `tools/live/r4_gate_collect.py` | `<module>` | `read` | `SELECT` | `live_account_observations_v1` | `yes` | `offline_tool_exempt` | `-` | `-` |
| `tools/live/t8_sim_harness.py` | `_event_counts` | `read` | `SELECT` | `broker_execution_events` | `yes` | `offline_tool_exempt` | `-` | `-` |
| `tools/live/t8_sim_harness.py` | `_orders_with` | `read` | `SELECT` | `broker_execution_events` | `yes` | `offline_tool_exempt` | `-` | `-` |
| `tools/live/trial_preflight_check.py` | `collect_live_readonly_snapshot` | `read` | `SELECT` | `live_submission_control_v1` | `yes` | `offline_tool_exempt` | `-` | `-` |
| `worker/src/lib/dailyExecutionPaperLineage.ts` | `<module>` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/lib/dailyExecutionPaperLineage.ts` | `<module>` | `read` | `SELECT` | `broker_execution_events` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/lib/liveIntakeHeartbeat.ts` | `Rule` | `read` | `SELECT` | `live_submission_control_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/lib/liveIntakeHeartbeat.ts` | `Rule` | `read` | `SELECT` | `live_intake_lease_v1` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/lib/riskAudit.ts` | `sendDailyDedupedDiscordAlert` | `write` | `INSERT INTO` | `risk_audit_log` | `yes` | `migrated_verified` | `single_row` | `-` |
| `worker/src/lib/riskAudit.ts` | `sendDailyDedupedDiscordAlert` | `write` | `DELETE FROM` | `risk_audit_log` | `yes` | `migrated_verified` | `single_row` | `-` |
| `worker/src/lib/riskAudit.ts` | `sendDailyDedupedDiscordAlert` | `write` | `INSERT INTO` | `risk_audit_log` | `no` | `migrated_verified` | `pg_advisory_xact_lock(hashtextextended('execution:risk_audit_backfill:' || $1::text, 0))` | `insert_select_missing_identity` |
| `worker/src/lib/shadowEvidenceClocks.ts` | `rfsClock` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/monitoring/evidenceClocks.ts` | `rfsClock` | `read` | `SELECT` | `broker_execution_intents` | `yes` | `migrated_verified` | `-` | `-` |

## Pilot Domain Detail: `research`

| File | Function | Dir | Verb | Tables | Auto-Draft | PG Status | Lock | Reason |
|---|---|---|---|---|---|---|---|---|
| `ml-controller/graphs/weekly_audit_graph.py` | `<module>` | `read` | `SELECT` | `pbo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/graphs/weekly_audit_graph.py` | `<module>` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/routers/backtest.py` | `<module>` | `read` | `SELECT` | `pbo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/routers/backtest.py` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/routers/backtest.py` | `<module>` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/scripts/backfill_research_trial_ledger.py` | `sql` | `write` | `INSERT INTO` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `offline_tool_exempt` | `single_row` | `dynamic_sql_template` |
| `ml-controller/services/backtest_result_store.py` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/backtest_result_store.py` | `<module>` | `write` | `INSERT OR IGNORE INTO` | `backtest_results` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/backtest_service.py` | `<module>` | `write` | `INSERT OR REPLACE INTO` | `backtest_results` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/monte_carlo_service.py` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/monte_carlo_service.py` | `<module>` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/monte_carlo_service.py` | `<module>` | `write` | `INSERT OR IGNORE INTO` | `monte_carlo_results` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/pbo_audit_store.py` | `<module>` | `write` | `INSERT OR REPLACE INTO` | `pbo_results` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/pbo_service.py` | `<module>` | `read` | `SELECT` | `pbo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/pbo_service.py` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/pbo_service.py` | `<module>` | `read` | `SELECT` | `pbo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/pbo_service.py` | `<module>` | `read` | `SELECT` | `pbo_attempt_receipts` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/pbo_service.py` | `<module>` | `write` | `INSERT OR IGNORE INTO` | `pbo_attempt_receipts` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/pbo_service.py` | `<module>` | `write` | `INSERT OR IGNORE INTO` | `pbo_results` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/services/promotion_service.py` | `<module>` | `read` | `SELECT` | `pbo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/promotion_service.py` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/promotion_service.py` | `<module>` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/services/research_trial_ledger.py` | `append` | `read` | `SELECT` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/services/research_trial_ledger.py` | `append` | `write` | `INSERT INTO` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `migrated_verified` | `single_row` | `dynamic_sql_template` |
| `ml-controller/services/research_trial_ledger.py` | `verified_rows` | `read` | `SELECT` | `research_trial_observations_v1, research_trial_runs_v1, research_trial_sources_v1` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `UPDATE` | `strategy_mining_runs` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `INSERT OR REPLACE INTO` | `strategy_mining_candidates` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `INSERT INTO` | `strategy_backtest_results` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `INSERT OR REPLACE INTO` | `strategy_mining_runs` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `INSERT OR REPLACE INTO` | `strategy_promotion_ledger` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `INSERT OR REPLACE INTO` | `strategy_similarity_matrix` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `UPDATE` | `strategy_mining_runs` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `<module>` | `write` | `UPDATE` | `strategy_backtest_results` | `yes` | `migrated_verified` | `single_row` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_existing_run_row` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_load_previous_completed_telemetry` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_persist_backtests` | `read` | `SELECT` | `strategy_backtest_results` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_prior_multiple_testing_runs` | `read` | `SELECT` | `strategy_mining_runs` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_sm_build_supersede_backtests_sql` | `write` | `UPDATE` | `strategy_backtest_results` | `no` | `migrated_verified` | `single_row` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_sm_build_supersede_candidates_sql` | `write` | `UPDATE` | `strategy_mining_candidates` | `no` | `migrated_verified` | `single_row` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_sm_build_supersede_packets_sql` | `write` | `UPDATE` | `strategy_promotion_ledger` | `no` | `migrated_verified` | `single_row` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_mining_candidates` | `yes` | `migrated_verified` | `-` | `-` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_promotion_ledger` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `ml-controller/strategy_mining_job_main.py` | `_supersede_stale_attempt_rows` | `read` | `SELECT` | `strategy_backtest_results` | `no` | `migrated_verified` | `-` | `dynamic_sql_template` |
| `worker/src/lib/observabilityEvents.ts` | `extractValidationPacketFromBacktestRow` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/lib/paperDrawdownCheck.ts` | `<module>` | `read` | `WITH_SELECT` | `monte_carlo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/lib/paperDrawdownCheck.ts` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/lib/strategyPortfolioMetrics.ts` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `pbo_attempt_receipts, pbo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `pbo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `monte_carlo_results` | `yes` | `migrated_verified` | `-` | `-` |
| `worker/src/routes/dashboardReadRoutes.ts` | `<module>` | `read` | `SELECT` | `backtest_results` | `yes` | `migrated_verified` | `-` | `-` |
