# StockVision Cloud SQL W4 Connection Budget & Role Privilege Summary (Card #990)

- **SPEC**: `output/cloudsql-wiring-20261227/SPEC.md §5 & §5.1 (Card #990)` + Card #74 §4 (`sv_owner` + 2 CD logins)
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
| `sv_trade` | `card-990` | `runtime_app` | **40** | 20.00% | `60s` | `5s` | stockvision-worker (Single HYPERDRIVE binding per SPEC §5.1 #1: union of foreground premarket/intraday trading, paper execution, risk audit, API/dashboard/auth routes + background evening chain, cron orchestrator, queue consumers, strategy-learning, admin config/write routes) — Unified stockvision-worker single-Hyperdrive budget (SPEC §5.1 #1): foreground trading (25) + background evening chain/cron/queue fanout (15) merged into sv_trade = 40; statement_timeout=60s & lock_timeout=5s accommodate both cron/evening chain and withDomainTransaction (SPEC §4 #2). |
| `sv_worker_bg` | `card-990` | `runtime_dormant` | **0** | 0.00% | `60s` | `5s` | DORMANT (SPEC §5.1 #1): privileges and 15-connection Worker budget folded into sv_trade; login disabled (NOLOGIN, CONNECTION LIMIT 0, 0 grants) until a future split card. — Dormant placeholder retained as NOLOGIN with CONNECTION LIMIT 0 and 0 grants so Stage 1 / Card #74 references do not break while preventing any login or double-counted connection allocation. |
| `sv_controller` | `card-990` | `runtime_app` | **40** | 20.00% | `120s` | `10s` | ml-controller Cloud Run service (controller IAM identity, psycopg_pool max_size=4/process); 10 Cloud Run Jobs (pipeline IAM identity: pipeline-v2, verify-v2, screener-v2, s12-structure-batch, optuna-research-sweep, weekly-backtest-research, strategy-mining-research, active8-oof-materialize, l4-distribution-refresh, dataset-snapshot-export; each max_size=4/process) — ml-controller max 5 instances (infra/gcp-runtime-scaling.json) x 4 = 20 + max 4 overlapping Cloud Run Jobs x 4 = 16 -> worst case 36, plus 4 headroom = 40. |
| `sv_readonly` | `card-990` | `runtime_readonly` | **5** | 2.50% | `10s` | `2s` | stockvision-monitoring Worker (dedicated read-only Hyperdrive binding: worker/src/monitoring/*, strictly SELECT-only); Grafana dashboards & ad-hoc read-only diagnostics — Low-concurrency monitoring health probes and dashboards; default_transaction_read_only=on + SELECT-only table grants enforce defense-in-depth B2 isolation. |
| `sv_gateway` | `card-990` | `runtime_execution` | **4** | 2.00% | `5s` | `2s` | stockvision-execution-gateway Cloud Run service (execution_gateway IAM identity, max=1, concurrency=1, workers=1) — Singleton persistent gateway (max_instances=1, concurrency=1, 1 uvicorn worker): 1 HTTP submit/shadow + 1 broker event loop + 1 reconcile loop + 1 burst headroom = 4. |
| `sv_m1c_ops` | `card-990` | `ops_tools` | **6** | 3.00% | `300s` | `10s` | M1-c operational backfill, parity verification, R4 gate / trial preflight read-only collection (tools/live/*), and repair scripts (tools/*, scripts/backfill.ts, ml-controller/scripts/*, worker/scripts/*) — Up to 1-2 concurrent M1-c maintenance runs x 2-3 connections; keeps routine data tools off the postgres superuser/admin login. |
| `sv_cd_migrate` | `card-74` | `cd_migrations` | **2** | 1.00% | - | - | GitHub Actions pg-migrate.yml (IAM login, SET ROLE sv_owner; Card #74 §4) — Card #74 §4 fixed cap = 2 (1 advisory-lock migration runner + 1 readback/retry slot). Not created by Card #990. |
| `sv_cd_check` | `card-74` | `cd_migrations` | **2** | 1.00% | - | - | GitHub Actions pg-migrate.yml plan/check (IAM login, SELECT sv_mirror.applied_sql_v1 only; Card #74 §4) — Card #74 §4 fixed cap = 2 for read-only migration ledger verification. Not created by Card #990. |
| `admin_emergency_reserve` | `cloudsql-admin` | `admin_reserve` | **6** | 3.00% | - | - | M1-c admin login (DDL bootstrap, role creation, incident break-glass; never used by CD or apps) — Explicit operator reserve for role/grant application, incident triage, and backup verification (in addition to PG superuser_reserved_connections). |

### Budget Proof (`sum < 70% * db_max_connections`)

```text
Runtime app roles (sv_trade=40 [unified Worker] + sv_worker_bg=0 [dormant] + sv_controller=40 + sv_readonly=5 + sv_gateway=4) = 89
+ M1-c ops tools (sv_m1c_ops)                                                                                                  = 6
+ Card #74 CD roles (sv_cd_migrate=2 + sv_cd_check=2; sv_owner is NOLOGIN=0)                                                   = 4
+ Admin emergency reserve (M1-c DDL/break-glass)                                                                               = 6
-------------------------------------------------------------------------------------------------------------------------------
TOTAL BUDGETED CONNECTIONS                                                                                                     = 105
Ratio vs db_max_connections (200)          = 105 / 200 = 52.50%  (< 70.00% PASS; 35 conns below 70% ceiling)
Ratio vs effective usable pool (185)       = 105 / 185 = 56.76%  (< 70.00% PASS)
```

## 3. Cloud Run Jobs Mapping (`sv_controller` = 40 Connections)

All 10 Cloud Run Jobs use `psycopg_pool` capped at `max_size <= 4` per process (SPEC §2.1 & §2.5 #6) and are staggered across schedules in `infra/gcp-scheduler-jobs.json` (at most 4 jobs overlap concurrently = 16 connections + `ml-controller` max 5 instances = 20 connections -> 36, limit 40). Modal (`ml-service`) receives **0 DB connections** (SPEC §2: controller assembles payload/GCS).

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
| `sv_trade` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `research` | `sv_mirror` | 284 | 218 | 66 | 192 |
| `sv_worker_bg` | *(none)* | `learning`, `market`, `ops`, `core`, `paper`, `research`, `execution`, `sv_mirror` | 0 | 0 | 0 | 0 |
| `sv_controller` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `research`, `sv_mirror` | *(none)* | 297 | 251 | 46 | 243 |
| `sv_readonly` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `sv_mirror` | `research` | 56 | 0 | 56 | 0 |
| `sv_gateway` | `execution` | `learning`, `market`, `ops`, `core`, `paper`, `research`, `sv_mirror` | 3 | 3 | 0 | 3 |
| `sv_m1c_ops` | `core`, `execution`, `learning`, `market`, `ops`, `paper`, `research`, `sv_mirror` | *(none)* | 114 | 51 | 63 | 36 |

### Execution Gateway (`sv_gateway`) Isolation Verification

- Inspected all **20** Python files copied into `Dockerfile.execution-gateway`.
- Allowed tables: strictly `execution.broker_execution_intents`, `execution.broker_execution_legs`, `execution.broker_execution_events` (`SELECT, INSERT, UPDATE` only — **0 `DELETE`**).
- `paper` schema tables accessed directly by gateway: **0** (gateway receives paper-derived intent via HMAC-signed HTTP packet and never queries or mutates `paper` tables).
- Denied schemas: `paper`, `learning`, `market`, `core`, `ops`, `research`, `sv_mirror` (plus `execution.risk_audit_log`, `execution.execution_retention_releases_v1`, `execution.data_domain_cutover_probe_canary`).

### Per-Authenticated-LOGIN-Role Settings (SPEC §5.1 #3)

PostgreSQL applies `CONNECTION LIMIT`, `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`, `default_transaction_read_only`, and `search_path` ONLY on the authenticated `LOGIN` role at session start (NOT via `SET ROLE`). M1-c applies these via `apply_formal_sql.py configure-w4-logins` (or `scripts/cloudsql/login_roles_w4_template.sql`):

| Login Profile | Group Role | Auth Mode | `CONNECTION LIMIT` | `statement_timeout` | `lock_timeout` | `idle_in_tx_timeout` | `read_only` | `search_path` |
|---|---|---|---:|---|---|---|---|---|
| `trade` | `sv_trade` | `hyperdrive_direct_or_member` | **40** | `60s` | `5s` | `60s` | `off` | `sv_compat, pg_catalog` |
| `monitoring_readonly` | `sv_readonly` | `hyperdrive_direct_or_member` | **5** | `10s` | `2s` | `30s` | `on` | `sv_compat, pg_catalog` |
| `controller` | `sv_controller` | `cloud_sql_iam` | **22** | `120s` | `10s` | `60s` | `off` | `sv_compat, pg_catalog` |
| `pipeline` | `sv_controller` | `cloud_sql_iam` | **18** | `120s` | `10s` | `60s` | `off` | `sv_compat, pg_catalog` |
| `gateway` | `sv_gateway` | `cloud_sql_iam` | **4** | `5s` | `2s` | `15s` | `off` | `execution, sv_compat, pg_catalog` |
| `m1c_ops` | `sv_m1c_ops` | `operator_login` | **6** | `300s` | `10s` | `60s` | `off` | `sv_compat, pg_catalog` |

### Production Rollout Boundary (SPEC §5.1 #4)

- **Canonical formal rollout order**: `SHOW max_connections` → `roles_w4.sql` → Card #74 `roles_cd_74.sql` → `grants_w4.sql` → `apply_formal_sql.py configure-w4-logins` (or `login_roles_w4_template.sql`).
- **Stage 1 block after W4**: once `grants_w4.sql` is applied, both `apply_formal_sql.py` and `grants_stage1.sql` refuse to re-run `grants_stage1.sql`.
- **Worker single Hyperdrive binding (SPEC §5.1 #1)**: `sv_trade` holds the union of foreground + background Worker privileges (`CONNECTION LIMIT 40`); `sv_worker_bg` stays dormant (`NOLOGIN`, `CONNECTION LIMIT 0`, 0 grants).
- AGY delivers generated SQL, matrix JSON, connection budget, formal-tool W4 integration, and local PG16 live allow/deny + login-GUC + connection-limit test verification only.
- Formal Cloud SQL execution is performed exclusively by M1-c after explicit Wei go.
