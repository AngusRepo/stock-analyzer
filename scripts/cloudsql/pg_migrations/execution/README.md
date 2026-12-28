# Execution Domain PostgreSQL 16 Migrations (Card #980)

Paired 1:1 with `worker/domain-migrations/execution/0005` through `0011`:

| Migration | Tables / Objects | Triggers / Constraints Enforced |
|---|---|---|
| `0005_live_submission_control.sql` | `execution.live_submission_control_v1` | `no_update`, `no_delete` (`live_submission_control_immutable`), `append_only` (`live_submission_control_chain_conflict`), genesis seed row (`sequence=1`, `pause`) |
| `0006_live_account_observations.sql` | `execution.live_account_observations_v1` | `no_update`, `no_delete` (`live_account_observation_immutable`), `no_replace` (`live_account_observation_conflict`), 2 indexes |
| `0007_live_ledger.sql` | `execution.live_cash_flows_v1`, `execution.live_daily_snapshots_v1` | `no_update`, `no_delete` (`live_cash_flow_immutable`, `live_daily_snapshot_immutable`), whole-TWD & YYYY-MM-DD regex checks |
| `0008_live_intake_orders.sql` | `execution.live_intake_orders_v1` | `no_delete`, `conversion_immutable` (`live_intake_order_immutable`), 4 indexes |
| `0009_live_intake_alert_state.sql` | `execution.live_intake_alert_state_v1` | Composite PK `(alert, alert_day, reason)`, writer & length checks |
| `0010_broker_execution_intents_symbol_side_idx.sql` | `idx_broker_execution_intents_symbol_side` | Index seek on `execution.broker_execution_intents (symbol, side)` |
| `0011_live_intake_lease.sql` | `execution.live_intake_lease_v1` | Single-row singleton guard `PRIMARY KEY CHECK (lease_key = 'live_intake_runner')` |

All trigger functions declare `SET search_path = execution, pg_temp` and raise SQLSTATE `P0001` with exact D1 trigger error messages matching `scripts/cloudsql/trigger_error_contract.json`.
