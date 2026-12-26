# SQLite Schema Diff: `execution` (prod@2026-12-19 vs repo@PR-913)

- **Snapshot**: `.claude-scratch/cloudsql-s1/prod_schema_20261219/execution_sqlite_master.json` (captured `2026-12-19T01:41:26Z` / `2026-12-19 09:41:26 TW`, prod capture `rows_read=42`, `objects=36`, `sequences=2`)
- **Repo baseline**: `origin/main` (`d40cdee35`) + PR #909 (`f06a87055`) + PR #912 (`execution/0005`–`0009`) + PR #913 (`execution/0010`) + PR #917 (`execution/0011`)
- **12/19 baseline cross-check**: `repo@8136599b` — identical (**0** diff, 100% parity at capture time)
- **`schema_logical.py --diff --fail-on-diff` exit code**: `0`
- **Exclusions file**: `scripts/cloudsql/s1_exclusions.json`
- **Unclassified objects**: **0**

## Summary Counts

| Metric | Prod (2026-12-19) | Repo (`PR #913`) | Diff / Notes |
|---|---:|---:|---|
| Tables (non-system / total) | 6 / 8 | 13 | +7 repo-only (post-12/19 migrations `0005`–`0009`, `0011`) |
| Indexes | 14 | 22 | +8 repo-only (post-12/19 migrations `0006`–`0008`, `0010`) |
| Triggers | 3 | 15 | +12 repo-only (post-12/19 migrations `0005`–`0008`; 12/12 translate cleanly to PG16) |
| Views | 0 | 0 | 0 diff |
| Common table / index / trigger / trigger-order diffs | — | — | `0 / 0 / 0 / 0` |
| Prod-only objects | 4 | — | `allowed_system=4`, `excluded_by_policy=0`, `needs_sa_decision=0` |
| Repo-only objects | — | 27 | 27 objects from post-12/19 `execution/0005`–`0011` (NOT prod missing) |
| Post-12/19 repo migrations | — | 7 | `0005`–`0009` (PR #912) + `0010` (PR #913, Card #162 / SA 12/26) + `0011` (PR #917, Card #964 W1 `live_intake_lease_v1`) |
| **Unclassified** | — | — | **0** |

## Post-12/19 Repo Migrations (Separated — NOT Prod Missing)

| Migration File | Commit / PR | Schema Impact | Notes |
|---|---|---|---|
| `worker/domain-migrations/execution/0005_live_submission_control.sql` | PR #912 (Card #160 / 832-L1 PR-L1) | **+1 table, +3 triggers** | Append-only hash-chained `live_submission_control_v1` (seeded paused); uses existing `actor` column (CR r1 F5). |
| `worker/domain-migrations/execution/0006_live_account_observations.sql` | PR #912 (Card #161 / 832-L1 PR-L1) | **+1 table, +2 indexes, +3 triggers** | Immutable Live broker observations (`live_account_observations_v1`), incl. `(observed_at)` intraday index (CR r1 F5). |
| `worker/domain-migrations/execution/0007_live_ledger.sql` | PR #912 (Card #161 / #133 / 832-L1 PR-L1) | **+2 tables, +1 index, +4 triggers** | Separate Live ledger (`live_cash_flows_v1` incl. `cash_dividend`, `live_daily_snapshots_v1`), flow-adjusted NAV & drawdown. |
| `worker/domain-migrations/execution/0008_live_intake_orders.sql` | PR #912 (Card #160 / 832-L1 PR-L1) | **+1 table, +4 indexes, +2 triggers** | Immutable D-6 conversion ledger (`live_intake_orders_v1`) with `writer TEXT NOT NULL CHECK(writer = 'live_intake')` (CR r1 F5) and indexes on `(trade_date, status)`, `(status)`, `(symbol)`, `(sent_on)` (CR r2 F3b). |
| `worker/domain-migrations/execution/0009_live_intake_alert_state.sql` | PR #912 (Card #160 / 832-L1 PR-L1) | **+1 table** | Deduplicated ops alert state (`live_intake_alert_state_v1`) with `writer TEXT NOT NULL CHECK(writer = 'live_intake')` (CR r1 F5). |
| `worker/domain-migrations/execution/0010_broker_execution_intents_symbol_side_idx.sql` | PR #913 (Card #162 / SA 12/26) | **+1 index** | Composite index `idx_broker_execution_intents_symbol_side ON broker_execution_intents(symbol, side)` eliminating full-table scan on per-symbol ledger reads. |
| `worker/domain-migrations/execution/0011_live_intake_lease.sql` | PR #917 (Card #964 W1 / SA 12/26) | **+1 table** | Execution-DB distributed 90s lease (`live_intake_lease_v1`) for `POST /live/intake/run` with `writer TEXT NOT NULL CHECK(writer = 'live_intake')`. |

## Prod-Only Objects Disposition

| Type | Object Name | Table | `schema_logical` Class | 處置 (Disposition) | Rationale |
|---|---|---|---|---|---|
| `table` | `_cf_KV` | — | `allowed_system` | **排除** | Cloudflare D1 internal metadata table (`s1_exclusions.json` prefix `_cf_`). |
| `table` | `d1_migrations` | — | `allowed_system` | **排除** | D1 migration bookkeeping table (`s1_exclusions.json`); PG migrations tracked via #74. |
| `table` | `sqlite_sequence` | — | `allowed_system` | **排除** | SQLite AUTOINCREMENT metadata (`s1_exclusions.json`); sequence values consumed by `50_identity_setval.sql` (A10). |
| `index` | `sqlite_autoindex_d1_migrations_1` | `d1_migrations` | `allowed_system` | **排除** | Autoindex belonging to excluded `d1_migrations` (`s1_exclusions.json` prefix `sqlite_autoindex_`). |

## Repo-Only Objects Disposition (Post-12/19 `execution/0005`–`0011`)

| Type | Object Name | Table | Origin | 處置 (Disposition) | Rationale |
|---|---|---|---|---|---|
| `table` | `live_submission_control_v1` | — | Post-12/19 `execution/0005_live_submission_control.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | R17 append-only kill-switch table; M1-c applies `0005`–`0009` on prod D1 before Worker CD and re-captures before X-5. |
| `trigger` | `live_submission_control_v1_no_update` | `live_submission_control_v1` | Post-12/19 `execution/0005_live_submission_control.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE UPDATE` guard (`live_submission_control_immutable`); translates cleanly to PG16. |
| `trigger` | `live_submission_control_v1_no_delete` | `live_submission_control_v1` | Post-12/19 `execution/0005_live_submission_control.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE DELETE` guard (`live_submission_control_immutable`); translates cleanly to PG16. |
| `trigger` | `live_submission_control_v1_append_only` | `live_submission_control_v1` | Post-12/19 `execution/0005_live_submission_control.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Hash-chain sequence `BEFORE INSERT` guard (`live_submission_control_chain_conflict`); translates cleanly to PG16. |
| `table` | `live_account_observations_v1` | — | Post-12/19 `execution/0006_live_account_observations.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | R18 immutable Live broker account observations table. |
| `index` | `idx_live_account_observations_time` | `live_account_observations_v1` | Post-12/19 `execution/0006_live_account_observations.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Composite index `(account_scope, observed_at)`; migrates with parent table. |
| `index` | `idx_live_account_observations_observed_at` | `live_account_observations_v1` | Post-12/19 `execution/0006_live_account_observations.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Intraday query index `(observed_at)` (CR r1 F5); migrates with parent table. |
| `trigger` | `live_account_observations_no_update` | `live_account_observations_v1` | Post-12/19 `execution/0006_live_account_observations.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE UPDATE` guard (`live_account_observation_immutable`); translates cleanly to PG16. |
| `trigger` | `live_account_observations_no_delete` | `live_account_observations_v1` | Post-12/19 `execution/0006_live_account_observations.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE DELETE` guard (`live_account_observation_immutable`); translates cleanly to PG16. |
| `trigger` | `live_account_observations_no_replace` | `live_account_observations_v1` | Post-12/19 `execution/0006_live_account_observations.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Conflict `BEFORE INSERT` guard (`live_account_observation_conflict`); translates cleanly to PG16. |
| `table` | `live_cash_flows_v1` | — | Post-12/19 `execution/0007_live_ledger.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | R18 / NEW-H1g external cash flows ledger table. |
| `index` | `idx_live_cash_flows_date` | `live_cash_flows_v1` | Post-12/19 `execution/0007_live_ledger.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index `(account_scope, flow_date)`; migrates with parent table. |
| `trigger` | `live_cash_flows_v1_no_update` | `live_cash_flows_v1` | Post-12/19 `execution/0007_live_ledger.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE UPDATE` guard (`live_cash_flow_immutable`); translates cleanly to PG16. |
| `trigger` | `live_cash_flows_v1_no_delete` | `live_cash_flows_v1` | Post-12/19 `execution/0007_live_ledger.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE DELETE` guard (`live_cash_flow_immutable`); translates cleanly to PG16. |
| `table` | `live_daily_snapshots_v1` | — | Post-12/19 `execution/0007_live_ledger.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | R18 / NEW-H1g daily flow-adjusted NAV & drawdown snapshot table. |
| `trigger` | `live_daily_snapshots_v1_no_update` | `live_daily_snapshots_v1` | Post-12/19 `execution/0007_live_ledger.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE UPDATE` guard (`live_daily_snapshot_immutable`); translates cleanly to PG16. |
| `trigger` | `live_daily_snapshots_v1_no_delete` | `live_daily_snapshots_v1` | Post-12/19 `execution/0007_live_ledger.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE DELETE` guard (`live_daily_snapshot_immutable`); translates cleanly to PG16. |
| `table` | `live_intake_orders_v1` | — | Post-12/19 `execution/0008_live_intake_orders.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | R21 immutable D-6 conversion ledger table (`writer = 'live_intake'`). |
| `index` | `idx_live_intake_orders_day` | `live_intake_orders_v1` | Post-12/19 `execution/0008_live_intake_orders.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index `(trade_date, status)`; migrates with parent table. |
| `index` | `idx_live_intake_orders_status` | `live_intake_orders_v1` | Post-12/19 `execution/0008_live_intake_orders.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index `(status)` (CR r2 F3b); migrates with parent table. |
| `index` | `idx_live_intake_orders_symbol` | `live_intake_orders_v1` | Post-12/19 `execution/0008_live_intake_orders.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index `(symbol)` (CR r2 F3b); migrates with parent table. |
| `index` | `idx_live_intake_orders_sent_on` | `live_intake_orders_v1` | Post-12/19 `execution/0008_live_intake_orders.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Index `(sent_on)` (CR r2 F3b); migrates with parent table. |
| `trigger` | `live_intake_orders_v1_no_delete` | `live_intake_orders_v1` | Post-12/19 `execution/0008_live_intake_orders.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Immutability `BEFORE DELETE` guard (`live_intake_order_immutable`); translates cleanly to PG16. |
| `trigger` | `live_intake_orders_v1_conversion_immutable` | `live_intake_orders_v1` | Post-12/19 `execution/0008_live_intake_orders.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Conversion & state-machine `BEFORE UPDATE` guard (`live_intake_order_immutable`); translates cleanly to PG16. |
| `table` | `live_intake_alert_state_v1` | — | Post-12/19 `execution/0009_live_intake_alert_state.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | R21 deduplicated alert state table (`writer = 'live_intake'`). |
| `index` | `idx_broker_execution_intents_symbol_side` | `broker_execution_intents` | Post-12/19 `execution/0010_broker_execution_intents_symbol_side_idx.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Composite index `(symbol, side)` on `broker_execution_intents` (SA 12/26); eliminates `SCAN` on per-symbol execution ledger queries. |
| `table` | `live_intake_lease_v1` | — | Post-12/19 `execution/0011_live_intake_lease.sql` | **交 Claude 決定** (`needs_sa_decision` — X-5 re-capture / DDL sync) | Card #964 W1 execution-DB distributed lease table (`writer = 'live_intake'`). |

## Common Table / Index / Trigger / View Diffs

- None (`0` table diffs, `0` index diffs, `0` trigger diffs, `0` trigger order diffs, `0` view diffs). Ready for X-5 with 0 schema blockers.
