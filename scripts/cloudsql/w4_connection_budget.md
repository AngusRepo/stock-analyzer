# StockVision Cloud SQL W4 Connection Budget & Role Privilege Summary (Card #990)

- **SPEC**: `output/cloudsql-wiring-20261227/SPEC.md §5 (Card #990)` + Card #74 §4 (`sv_owner` + 2 CD logins)
- **Instance Tier**: `db-custom-2-8192` (2 vCPU / 8192 MiB RAM, Cloud SQL PostgreSQL 16 Enterprise, `asia-east1`)
- **Inventory Source**: `scripts/cloudsql/all_sql_inventory.json` (`3377` statements, SHA-256 `09bee8a8c3a02b6b...`)

## 1. Cloud SQL `db-custom-2-8192` `max_connections` Formula

Google Cloud SQL for PostgreSQL derives default `max_connections` from instance memory:

| Memory Tier | Default `max_connections` |
|---|---:|
| `< 1.8 GiB` | 25 |
| `1.8–3.7 GiB` | 50 |
| `3.75 GiB` (`db-custom-1-3840`) | 100 |
| **`7.5–8 GiB` (`db-custom-2-8192`, 8,192 MiB)** | **200** |
| `15–16 GiB` | 400 |
| `30–32 GiB` | 500 |

- **Nominal `db_max_connections`**: `200`
- **Cloud SQL System / Superuser Reserve**: `15` (`superuser_reserved_connections=3` + `cloudsqladmin`/`cloudsqlagent`/`cloudsqlreplica` internal slots)
- **Effective Usable Non-System Pool**: `185`
- **W4 Hard Ceiling (`< 70%`)**: `< 140` of nominal `max_connections` (and `< 129` of effective usable pool)

## 2. Per-Role `CONNECTION LIMIT` Allocation

| Role | Owner / Managed By | Category | `CONNECTION LIMIT` | % of 200 | `statement_timeout` | `lock_timeout` | Callers & Sizing Rationale |
|---|---|---|---:|---:|---|---|---|
| `sv_trade` | `card-990` | `runtime_app` | **25** | 12.50% | `5s` | `2s` | stockvision-worker (Hyperdrive Config #1: premarket/intraday trading, paper execution, risk audit, API/dashboard/auth routes) — Premarket/intraday Worker Hyperdrive pool: 10-15 concurrent invocations + burst headroom; B1 trading isolation preserves >=25% headroom over background roles. |
| `sv_worker_bg` | `card-990` | `runtime_app` | **15** | 7.50% | `60s` | `5s` | stockvision-worker (Hyperdrive Config #2: evening chain, scheduled cron orchestrator, queue consumers, strategy-learning, admin config/write routes) — Evening chain + cron/queue fanout <= 10-12 parallel workers + buffer; bounded so background spikes cannot exhaust pool for sv_trade/sv_gateway. |
| `sv_controller` | `card-990` | `runtime_app` | **20** | 10.00% | `120s` | `10s` | ml-controller Cloud Run service (controller IAM identity, psycopg_pool max_size=4/process); 10 Cloud Run Jobs (pipeline IAM identity: pipeline-v2, verify-v2, screener-v2, s12-structure-batch, optuna-research-sweep, weekly-backtest-research, strategy-mining-research, active8-oof-materialize, l4-distribution-refresh, dataset-snapshot-export; each max_size=4/process) — 1 warm ml-controller instance (4) + max 4 overlapping Cloud Run Jobs in evening/weekend windows (4x4=16) = 20; aligned with Stage 0/1 roles.sql & Card #972. Hard PG cap prevents controller burst from starving sv_trade or sv_gateway. |
| `sv_readonly` | `card-990` | `runtime_readonly` | **5** | 2.50% | `10s` | `2s` | stockvision-monitoring Worker (Hyperdrive Config #3: worker/src/monitoring/*, strictly read-only); Grafana dashboards & ad-hoc read-only diagnostics — Low-concurrency monitoring health probes and dashboards; default_transaction_read_only=on + SELECT-only table grants enforce defense-in-depth B2 isolation. |
| `sv_gateway` | `card-990` | `runtime_execution` | **4** | 2.00% | `5s` | `2s` | stockvision-execution-gateway Cloud Run service (execution_gateway IAM identity, max=1, concurrency=1, workers=1) — Singleton persistent gateway (max_instances=1, concurrency=1, 1 uvicorn worker): 1 HTTP submit/shadow + 1 broker event loop + 1 reconcile loop + 1 burst headroom = 4. |
| `sv_m1c_ops` | `card-990` | `ops_tools` | **6** | 3.00% | `300s` | `10s` | M1-c operational backfill, parity verification, and repair scripts (tools/*, scripts/backfill.ts, ml-controller/scripts/*, worker/scripts/*) — Up to 1-2 concurrent M1-c maintenance runs x 2-3 connections; keeps routine data tools off the postgres superuser/admin login. |
| `sv_cd_migrate` | `card-74` | `cd_migrations` | **2** | 1.00% | - | - | GitHub Actions pg-migrate.yml (IAM login, SET ROLE sv_owner; Card #74 §4) — Card #74 §4 fixed cap = 2 (1 advisory-lock migration runner + 1 readback/retry slot). Not created by Card #990. |
| `sv_cd_check` | `card-74` | `cd_migrations` | **2** | 1.00% | - | - | GitHub Actions pg-migrate.yml plan/check (IAM login, SELECT sv_mirror.applied_sql_v1 only; Card #74 §4) — Card #74 §4 fixed cap = 2 for read-only migration ledger verification. Not created by Card #990. |
| `admin_emergency_reserve` | `cloudsql-admin` | `admin_reserve` | **6** | 3.00% | - | - | M1-c admin login (DDL bootstrap, role creation, incident break-glass; never used by CD or apps) — Explicit operator reserve for role/grant application, incident triage, and backup verification (in addition to PG superuser_reserved_connections). |

### Budget Proof (`sum < 70% * db_max_connections`)

```text
Runtime app roles (sv_trade + sv_worker_bg + sv_controller + sv_readonly + sv_gateway) = 69
+ M1-c ops tools (sv_m1c_ops)                                                           = 6
+ Card #74 CD roles (sv_cd_migrate=2 + sv_cd_check=2; sv_owner is NOLOGIN=0)            = 4
+ Admin emergency reserve (M1-c DDL/break-glass)                                        = 6
-----------------------------------------------------------------------------------------
TOTAL BUDGETED CONNECTIONS                                                              = 85
Ratio vs db_max_connections (200)          = 85 / 200 = 42.50%  (< 70.00% PASS; 55 conns below 70% ceiling)
Ratio vs effective usable pool (185)       = 85 / 185 = 45.95%  (< 70.00% PASS)
```

## 3. Cloud Run Jobs Mapping (`sv_controller` = 20 Connections)

All 10 Cloud Run Jobs use `psycopg_pool` capped at `max_size <= 4` per process (SPEC §2.1 & §2.5 #6) and are staggered across schedules in `infra/gcp-scheduler-jobs.json` (at most 4 jobs overlap concurrently = 16 connections + 1 warm `ml-controller` service = 4 connections -> 20 total). Modal (`ml-service`) receives **0 DB connections** (SPEC §2: controller assembles payload/GCS).

| # | Cloud Run Job | Entrypoint | PG Role | Pool Cap / Proc | Peak Window |
|---:|---|---|---|---:|---|
| 1 | `pipeline-v2` | `ml-controller/pipeline_job_main.py` | `sv_controller` | 4 | `evening_chain` |
| 2 | `verify-v2` | `ml-controller/verify_job_main.py` | `sv_controller` | 4 | `postclose_verify` |
| 3 | `screener-v2` | `ml-controller/screener_job_main.py -> worker/src/node-runner/screenerJobMain.ts (localhost Python proxy)` | `sv_controller` | 4 | `evening_chain` |
| 4 | `s12-structure-batch` | `ml-controller/s12_structure_job_main.py -> worker/src/node-runner/s12StructureBatchJobMain.ts (localhost Python proxy)` | `sv_controller` | 4 | `evening_chain` |
| 5 | `optuna-research-sweep` | `ml-controller/optuna_job_main.py` | `sv_controller` | 4 | `weekend_research` |
| 6 | `weekly-backtest-research` | `ml-controller/routers/backtest.py (Cloud Run Job mode)` | `sv_controller` | 4 | `weekend_research` |
| 7 | `strategy-mining-research` | `ml-controller/strategy_mining_job_main.py` | `sv_controller` | 4 | `monthly_saturday` |
| 8 | `active8-oof-materialize` | `ml-controller/oof_materialize_job_main.py` | `sv_controller` | 4 | `monthly_sunday` |
| 9 | `l4-distribution-refresh` | `ml-controller/scripts/l4_distribution_refresh_job.py` | `sv_controller` | 4 | `weekly_calibration` |
| 10 | `dataset-snapshot-export` | `ml-controller/dataset_snapshot_job_main.py` | `sv_controller` | 4 | `postclose_verify` |

## 4. Per-Role Inventory-Derived Grant Summary

| Role | Allowed Schemas | Denied Schemas | Total Objects | Write Tables | Read-Only Objects | Identity Sequences |
|---|---|---|---:|---:|---:|---:|
| `sv_trade` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `research` | `sv_mirror` | 251 | 183 | 68 | 154 |
| `sv_worker_bg` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `research` | `sv_mirror` | 264 | 216 | 48 | 190 |
| `sv_controller` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `research`, `sv_mirror` | *(none)* | 264 | 215 | 49 | 207 |
| `sv_readonly` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `sv_mirror` | `research` | 47 | 0 | 47 | 0 |
| `sv_gateway` | `execution` | `learning`, `market`, `ops`, `core`, `paper`, `research`, `sv_mirror` | 3 | 3 | 0 | 3 |
| `sv_m1c_ops` | `core`, `learning`, `market`, `ops`, `paper`, `research`, `sv_mirror` | `execution` | 105 | 51 | 54 | 36 |

### Execution Gateway (`sv_gateway`) Isolation Verification

- Inspected all **20** Python files copied into `Dockerfile.execution-gateway`.
- Allowed tables: strictly `execution.broker_execution_intents`, `execution.broker_execution_legs`, `execution.broker_execution_events` (`SELECT, INSERT, UPDATE` only — **0 `DELETE`**).
- `paper` schema tables accessed directly by gateway: **0** (gateway receives paper-derived intent via HMAC-signed HTTP packet and never queries or mutates `paper` tables).
- Denied schemas: `paper`, `learning`, `market`, `core`, `ops`, `research`, `sv_mirror` (plus `execution.risk_audit_log`, `execution.execution_retention_releases_v1`, `execution.data_domain_cutover_probe_canary`).

### Production Rollout Boundary

- **PG16 `CONNECTION LIMIT` enforcement note**: PostgreSQL enforces `rolconnlimit` on the authenticated `LOGIN` role at session startup (not on a `NOLOGIN` group role entered via `SET ROLE`). Therefore, when M1-c binds IAM/Hyperdrive `LOGIN` users at cutover, M1-c MUST mirror each role's cap onto the `LOGIN` user(s) (e.g., Hyperdrive trade login = 25, bg login = 15, monitoring login = 5; gateway IAM login = 4; controller + pipeline IAM logins split <= 20, e.g. controller = 8 + pipeline = 12).
- AGY delivers generated SQL, matrix JSON, connection budget, and local PG16 live allow/deny + connection-limit test verification only.
- Formal Cloud SQL execution (`roles_w4.sql`, `grants_w4.sql`, IAM login membership grants) is performed exclusively by M1-c after explicit Wei go.
