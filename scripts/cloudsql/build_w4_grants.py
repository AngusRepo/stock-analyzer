#!/usr/bin/env python3
"""Card #990 (W4): Inventory-Derived Per-Role Least-Privilege Grants & Connection Budget Generator.

Source SPECs:
  - `output/cloudsql-wiring-20261227/SPEC.md` §5 & §5.1 (W4, 2026-12-27 SA amendment)
  - `output/pg-migrations-cd-74-20261227/SPEC.md` §4 (Card #74 vs Card #990 division of responsibility)

Generates and verifies (`--check`):
  1. `scripts/cloudsql/w4_role_grants_matrix.json` — machine-readable privilege matrix derived from
     `scripts/cloudsql/all_sql_inventory.json`, `tools/live/` read-only SQL (PR #1000 / Card #1021
     R4 gate & trial preflight), PG-native SQL/row-lock scans, trigger side-effect
     analysis, 7-domain PG logical schemas, `pg_mirror_schema.sql`, and `Dockerfile.execution-gateway`.
  2. `scripts/cloudsql/roles_w4.sql` — idempotent Cloud SQL PG16 role DDL (`#972`/`#978` format)
     for all 6 runtime roles (`sv_trade` [unified Worker role], `sv_worker_bg` [dormant, merged
     into `sv_trade`, `CONNECTION LIMIT 0`, NOLOGIN], `sv_controller`, `sv_readonly`,
     `sv_gateway`, `sv_m1c_ops`), preserving existing LOGIN state & Cloud SQL F1 compatibility.
  3. `scripts/cloudsql/grants_w4.sql` — idempotent per-table least-privilege GRANT SQL
     (`#972`/`#978` format). STRICTLY FORBIDS whole-schema `ON ALL TABLES IN SCHEMA` write grants,
     whole-schema `ON ALL SEQUENCES IN SCHEMA` grants, `WITH GRANT OPTION`, and clears default
     privileges for both `current_user` and Card #74's `sv_owner`.
  4. `scripts/cloudsql/login_roles_w4_template.sql` — per-LOGIN-role timeout, read-only,
     `search_path`, and `CONNECTION LIMIT` template for M1-c (`SET ROLE` does not inherit
     `ALTER ROLE ... SET` or `rolconnlimit` in PG16, SPEC §5.1 #3).
  5. `scripts/cloudsql/w4_connection_budget.json` — machine-readable connection budget proving
     `sum(all_role_connection_limits) < 0.70 * db_max_connections` on `db-custom-2-8192`.
  6. `scripts/cloudsql/w4_connection_budget.md` — human-readable connection budget & formula doc.

Canonical formal execution order (SPEC §5.1 #4):
  `SHOW max_connections` -> `roles_w4.sql` -> Card #74 `roles_cd_74.sql` -> `grants_w4.sql`
  -> per-login-role settings (`apply_formal_sql.py configure-w4-logins` / `login_roles_w4_template.sql`).

Division of responsibility (Card #74 §4):
  - Card #74 adds `sv_owner` (NOLOGIN) and 2 CD IAM logins (`sv_cd_migrate`, `sv_cd_check`, 2 conns each).
  - Card #990 defines all 6 runtime roles, their exact per-table privileges, and reserves Card #74's
    4 CD connections + M1-c emergency admin connections in the unified `< 70%` connection budget.

Security & Hygiene Invariants:
  - Zero passwords, DSNs, GCP project IDs, or SA email literals in any output.
  - Zero `ON ALL TABLES IN SCHEMA` write grants, zero `ON ALL SEQUENCES IN SCHEMA` grants,
    zero `WITH GRANT OPTION`, and zero `ALTER DEFAULT PRIVILEGES` grants (incl. `sv_owner`).
  - `sv_worker_bg`: dormant per SPEC §5.1 #1 (merged into `sv_trade`; NOLOGIN, `CONNECTION LIMIT 0`, 0 grants).
  - `sv_readonly`: strictly `SELECT`-only (0 INSERT/UPDATE/DELETE/DDL privileges; `default_transaction_read_only = on`).
  - `sv_gateway`: strictly `SELECT, INSERT, UPDATE` on the 3 `execution.broker_execution_*`
    tables verified from `Dockerfile.execution-gateway` (0 `paper`, 0 `learning`, 0 `market`,
    0 `core`, 0 `ops`, 0 `research`, 0 `sv_mirror`, 0 `execution.risk_audit_log`, 0 `DELETE`).
  - All 6 runtime roles: 0 `CREATE`/`ALTER`/`DROP`/`TRUNCATE`/`TRIGGER`/`REFERENCES`/`CREATEROLE`.
"""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import sys
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import build_pg_ddl as bpd  # noqa: E402
import inventory_all_sql as inv_sql  # noqa: E402
import schema_logical as sl  # noqa: E402
import translate_triggers as tt  # noqa: E402

SCHEMA_VERSION_MATRIX = "stockvision-cloudsql-w4-role-grants-matrix-v2"
SCHEMA_VERSION_BUDGET = "stockvision-cloudsql-w4-connection-budget-v2"
SPEC_REF = "output/cloudsql-wiring-20261227/SPEC.md §5 & §5.1 (Card #990)"

INVENTORY_PATH = SCRIPT_DIR / "all_sql_inventory.json"
PG_MIRROR_SCHEMA_PATH = SCRIPT_DIR / "pg_mirror_schema.sql"
DOCKERFILE_GATEWAY_PATH = REPO_ROOT / "Dockerfile.execution-gateway"

OUT_MATRIX_PATH = SCRIPT_DIR / "w4_role_grants_matrix.json"
OUT_ROLES_SQL_PATH = SCRIPT_DIR / "roles_w4.sql"
OUT_GRANTS_SQL_PATH = SCRIPT_DIR / "grants_w4.sql"
OUT_LOGIN_TEMPLATE_SQL_PATH = SCRIPT_DIR / "login_roles_w4_template.sql"
OUT_BUDGET_JSON_PATH = SCRIPT_DIR / "w4_connection_budget.json"
OUT_BUDGET_MD_PATH = SCRIPT_DIR / "w4_connection_budget.md"

ALL_DOMAIN_SCHEMAS: tuple[str, ...] = tuple(bpd.EXPECTED_DOMAINS)
ALL_DATA_SCHEMAS: tuple[str, ...] = ALL_DOMAIN_SCHEMAS + ("sv_mirror",)
PRIV_ORDER: tuple[str, ...] = ("SELECT", "INSERT", "UPDATE", "DELETE")

# ---------------------------------------------------------------------------
# Cloud SQL PostgreSQL 16 Enterprise (`db-custom-2-8192`) Connection Budget
# ---------------------------------------------------------------------------
# Official Cloud SQL for PostgreSQL memory-tiered default max_connections:
#   < 1.8 GiB -> 25 | 1.8-3.7 GiB -> 50 | 3.75 GiB -> 100 | 7.5-8 GiB -> 200
#   15-16 GiB -> 400 | 30-32 GiB -> 500
# `db-custom-2-8192` = 2 vCPU, 8,192 MiB (8 GiB) RAM => default max_connections = 200.
# Cloud SQL reserves ~15 slots for superuser_reserved_connections (3) + cloudsqladmin /
# cloudsqlagent / cloudsqlreplica / internal health checks => 185 usable non-system slots.
DB_TIER = "db-custom-2-8192"
DB_VCPU = 2
DB_MEMORY_MIB = 8192
DB_MAX_CONNECTIONS = 200
CLOUDSQL_SYSTEM_RESERVED_CONNECTIONS = 15
EFFECTIVE_USABLE_MAX_CONNECTIONS = DB_MAX_CONNECTIONS - CLOUDSQL_SYSTEM_RESERVED_CONNECTIONS
BUDGET_CEILING_RATIO = 0.70

# sv_controller worst case: every ml-controller instance plus every overlapping Job at pool cap
PG_POOL_MAX_PER_PROCESS = 4
MAX_OVERLAPPING_CONTROLLER_JOBS = 4
RUNTIME_SCALING_PATH = REPO_ROOT / "infra" / "gcp-runtime-scaling.json"
ML_CONTROLLER_MAX_INSTANCES = int(
    json.loads(RUNTIME_SCALING_PATH.read_text(encoding="utf-8"))["service_policies"]["ml-controller"]["max"]
)
SV_CONTROLLER_WORST_CASE_CONNECTIONS = PG_POOL_MAX_PER_PROCESS * (
    ML_CONTROLLER_MAX_INSTANCES + MAX_OVERLAPPING_CONTROLLER_JOBS
)

# 10 Cloud Run Jobs deployed under the pipeline runtime identity (all granted `sv_controller`)
CLOUD_RUN_JOBS: tuple[dict[str, Any], ...] = (
    {
        "job_name": "pipeline-v2",
        "entrypoint": "ml-controller/pipeline_job_main.py",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "evening_chain",
    },
    {
        "job_name": "verify-v2",
        "entrypoint": "ml-controller/verify_job_main.py",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "postclose_verify",
    },
    {
        "job_name": "screener-v2",
        "entrypoint": "ml-controller/screener_job_main.py -> worker/src/node-runner/screenerJobMain.ts (localhost Python proxy)",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "evening_chain",
    },
    {
        "job_name": "s12-structure-batch",
        "entrypoint": "ml-controller/s12_structure_job_main.py -> worker/src/node-runner/s12StructureBatchJobMain.ts (localhost Python proxy)",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "evening_chain",
    },
    {
        "job_name": "optuna-research-sweep",
        "entrypoint": "ml-controller/optuna_job_main.py",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "weekend_research",
    },
    {
        "job_name": "weekly-backtest-research",
        "entrypoint": "ml-controller/routers/backtest.py (Cloud Run Job mode)",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "weekend_research",
    },
    {
        "job_name": "strategy-mining-research",
        "entrypoint": "ml-controller/strategy_mining_job_main.py",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "monthly_saturday",
    },
    {
        "job_name": "active8-oof-materialize",
        "entrypoint": "ml-controller/oof_materialize_job_main.py",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "monthly_sunday",
    },
    {
        "job_name": "l4-distribution-refresh",
        "entrypoint": "ml-controller/scripts/l4_distribution_refresh_job.py",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "weekly_calibration",
    },
    {
        "job_name": "dataset-snapshot-export",
        "entrypoint": "ml-controller/dataset_snapshot_job_main.py",
        "pg_role": "sv_controller",
        "pool_max_per_process": 4,
        "peak_overlap_group": "postclose_verify",
    },
)

MANAGED_ROLE_SPECS: tuple[dict[str, Any], ...] = (
    {
        "role": "sv_trade",
        "managed_by": "card-990",
        "category": "runtime_app",
        "status": "active",
        "can_login": False,
        "connection_limit": 40,
        "statement_timeout": "60s",
        "lock_timeout": "5s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "callers": [
            "stockvision-worker (Single HYPERDRIVE binding per SPEC §5.1 #1: union of foreground premarket/intraday trading, paper execution, risk audit, API/dashboard/auth routes + background evening chain, cron orchestrator, queue consumers, strategy-learning, admin config/write routes)"
        ],
        "sizing_rationale": "Unified stockvision-worker single-Hyperdrive budget (SPEC §5.1 #1): foreground trading (25) + background evening chain/cron/queue fanout (15) merged into sv_trade = 40; statement_timeout=60s & lock_timeout=5s accommodate both cron/evening chain and withDomainTransaction (SPEC §4 #2).",
    },
    {
        "role": "sv_worker_bg",
        "managed_by": "card-990",
        "category": "runtime_dormant",
        "status": "dormant",
        "can_login": False,
        "connection_limit": 0,
        "statement_timeout": "60s",
        "lock_timeout": "5s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "callers": [
            "DORMANT (SPEC §5.1 #1): privileges and 15-connection Worker budget folded into sv_trade; login disabled (NOLOGIN, CONNECTION LIMIT 0, 0 grants) until a future split card."
        ],
        "sizing_rationale": "Dormant placeholder retained as NOLOGIN with CONNECTION LIMIT 0 and 0 grants so Stage 1 / Card #74 references do not break while preventing any login or double-counted connection allocation.",
    },
    {
        "role": "sv_controller",
        "managed_by": "card-990",
        "category": "runtime_app",
        "status": "active",
        "can_login": False,
        "connection_limit": 40,
        "statement_timeout": "120s",
        "lock_timeout": "10s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "callers": [
            "ml-controller Cloud Run service (controller IAM identity, psycopg_pool max_size=4/process)",
            "10 Cloud Run Jobs (pipeline IAM identity: pipeline-v2, verify-v2, screener-v2, s12-structure-batch, optuna-research-sweep, weekly-backtest-research, strategy-mining-research, active8-oof-materialize, l4-distribution-refresh, dataset-snapshot-export; each max_size=4/process)",
        ],
        "sizing_rationale": "ml-controller max 5 instances (infra/gcp-runtime-scaling.json) x 4 = 20 + max 4 overlapping Cloud Run Jobs x 4 = 16 -> worst case 36, plus 4 headroom = 40.",
    },
    {
        "role": "sv_readonly",
        "managed_by": "card-990",
        "category": "runtime_readonly",
        "status": "active",
        "can_login": False,
        "connection_limit": 5,
        "statement_timeout": "10s",
        "lock_timeout": "2s",
        "idle_in_transaction_session_timeout": "30s",
        "default_transaction_read_only": "on",
        "search_path": "sv_compat, pg_catalog",
        "callers": [
            "stockvision-monitoring Worker (dedicated read-only Hyperdrive binding: worker/src/monitoring/*, strictly SELECT-only)",
            "Grafana dashboards & ad-hoc read-only diagnostics",
        ],
        "sizing_rationale": "Low-concurrency monitoring health probes and dashboards; default_transaction_read_only=on + SELECT-only table grants enforce defense-in-depth B2 isolation.",
    },
    {
        "role": "sv_gateway",
        "managed_by": "card-990",
        "category": "runtime_execution",
        "status": "active",
        "can_login": False,
        "connection_limit": 4,
        "statement_timeout": "5s",
        "lock_timeout": "2s",
        "idle_in_transaction_session_timeout": "15s",
        "default_transaction_read_only": "off",
        "search_path": "execution, sv_compat, pg_catalog",
        "callers": [
            "stockvision-execution-gateway Cloud Run service (execution_gateway IAM identity, max=1, concurrency=1, workers=1)"
        ],
        "sizing_rationale": "Singleton persistent gateway (max_instances=1, concurrency=1, 1 uvicorn worker): 1 HTTP submit/shadow + 1 broker event loop + 1 reconcile loop + 1 burst headroom = 4.",
    },
    {
        "role": "sv_m1c_ops",
        "managed_by": "card-990",
        "category": "ops_tools",
        "status": "active",
        "can_login": False,
        "connection_limit": 6,
        "statement_timeout": "300s",
        "lock_timeout": "10s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "callers": [
            "M1-c operational backfill, parity verification, R4 gate / trial preflight read-only collection (tools/live/*), and repair scripts (tools/*, scripts/backfill.ts, ml-controller/scripts/*, worker/scripts/*)"
        ],
        "sizing_rationale": "Up to 1-2 concurrent M1-c maintenance runs x 2-3 connections; keeps routine data tools off the postgres superuser/admin login.",
    },
)

DORMANT_ROLE_NAMES: frozenset[str] = frozenset(
    r["role"] for r in MANAGED_ROLE_SPECS if r.get("status") == "dormant"
)
ACTIVE_MANAGED_ROLE_NAMES: tuple[str, ...] = tuple(
    r["role"] for r in MANAGED_ROLE_SPECS if r.get("status") != "dormant"
)

# Per-authenticated-LOGIN-role configuration profiles (SPEC §5.1 #3):
# PostgreSQL enforces `rolconnlimit` and `ALTER ROLE ... SET` GUC values ONLY on the
# authenticated LOGIN role at session start (NOT on a NOLOGIN group entered via `SET ROLE`).
# Single source of truth shared with `apply_formal_sql.py configure-w4-logins` and
# `scripts/cloudsql/login_roles_w4_template.sql`.
LOGIN_ROLE_PROFILES: tuple[dict[str, Any], ...] = (
    {
        "profile": "trade",
        "group_role": "sv_trade",
        "placeholder_var": "trade_login",
        "auth_mode": "hyperdrive_direct_or_member",
        "sa_prefix": None,
        "connection_limit": 40,
        "statement_timeout": "60s",
        "lock_timeout": "5s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "notes": "stockvision-worker single Hyperdrive login (sv_trade directly via worker_path.py, or dedicated member login).",
    },
    {
        "profile": "monitoring_readonly",
        "group_role": "sv_readonly",
        "placeholder_var": "readonly_login",
        "auth_mode": "hyperdrive_direct_or_member",
        "sa_prefix": None,
        "connection_limit": 5,
        "statement_timeout": "10s",
        "lock_timeout": "2s",
        "idle_in_transaction_session_timeout": "30s",
        "default_transaction_read_only": "on",
        "search_path": "sv_compat, pg_catalog",
        "notes": "stockvision-monitoring Worker read-only Hyperdrive login (default_transaction_read_only=on).",
    },
    {
        "profile": "controller",
        "group_role": "sv_controller",
        "placeholder_var": "controller_login",
        "auth_mode": "cloud_sql_iam",
        "sa_prefix": "stockvision-ml-controller",
        "connection_limit": 22,
        "statement_timeout": "120s",
        "lock_timeout": "10s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "notes": "ml-controller Cloud Run service IAM login (max 5 instances x 4 = 20 + 2 headroom; controller 22 + pipeline 18 = 40).",
    },
    {
        "profile": "pipeline",
        "group_role": "sv_controller",
        "placeholder_var": "pipeline_login",
        "auth_mode": "cloud_sql_iam",
        "sa_prefix": "stockvision-pipeline",
        "connection_limit": 18,
        "statement_timeout": "120s",
        "lock_timeout": "10s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "notes": "10 Cloud Run Jobs IAM login (max 4 overlapping Jobs x 4 = 16 + 2 headroom; controller 22 + pipeline 18 = 40).",
    },
    {
        "profile": "gateway",
        "group_role": "sv_gateway",
        "placeholder_var": "gateway_login",
        "auth_mode": "cloud_sql_iam",
        "sa_prefix": "stockvision-execution-gateway",
        "connection_limit": 4,
        "statement_timeout": "5s",
        "lock_timeout": "2s",
        "idle_in_transaction_session_timeout": "15s",
        "default_transaction_read_only": "off",
        "search_path": "execution, sv_compat, pg_catalog",
        "notes": "stockvision-execution-gateway Cloud Run singleton IAM login (strictly 3 execution.broker_execution_* tables).",
    },
    {
        "profile": "m1c_ops",
        "group_role": "sv_m1c_ops",
        "placeholder_var": "m1c_ops_login",
        "auth_mode": "operator_login",
        "sa_prefix": None,
        "connection_limit": 6,
        "statement_timeout": "300s",
        "lock_timeout": "10s",
        "idle_in_transaction_session_timeout": "60s",
        "default_transaction_read_only": "off",
        "search_path": "sv_compat, pg_catalog",
        "notes": "M1-c operational backfill/parity/repair login (keeps routine scripts off postgres admin login).",
    },
)

RESERVED_NON_W4_ROLE_BUDGETS: tuple[dict[str, Any], ...] = (
    {
        "role": "sv_cd_migrate",
        "managed_by": "card-74",
        "category": "cd_migrations",
        "can_login": True,
        "connection_limit": 2,
        "callers": ["GitHub Actions pg-migrate.yml (IAM login, SET ROLE sv_owner; Card #74 §4)"],
        "sizing_rationale": "Card #74 §4 fixed cap = 2 (1 advisory-lock migration runner + 1 readback/retry slot). Not created by Card #990.",
    },
    {
        "role": "sv_cd_check",
        "managed_by": "card-74",
        "category": "cd_migrations",
        "can_login": True,
        "connection_limit": 2,
        "callers": ["GitHub Actions pg-migrate.yml plan/check (IAM login, SELECT sv_mirror.applied_sql_v1 only; Card #74 §4)"],
        "sizing_rationale": "Card #74 §4 fixed cap = 2 for read-only migration ledger verification. Not created by Card #990.",
    },
    {
        "role": "admin_emergency_reserve",
        "managed_by": "cloudsql-admin",
        "category": "admin_reserve",
        "can_login": True,
        "connection_limit": 6,
        "callers": ["M1-c admin login (DDL bootstrap, role creation, incident break-glass; never used by CD or apps)"],
        "sizing_rationale": "Explicit operator reserve for role/grant application, incident triage, and backup verification (in addition to PG superuser_reserved_connections).",
    },
)

MANAGED_ROLE_NAMES: tuple[str, ...] = tuple(r["role"] for r in MANAGED_ROLE_SPECS)

# ---------------------------------------------------------------------------
# Caller -> File Mapping Rules (Inventory-Driven)
# ---------------------------------------------------------------------------
WORKER_TRADE_ENTRYPOINTS: tuple[str, ...] = (
    "worker/src/routes/paper.ts",
    "worker/src/routes/finlabExecutionLoopRoutes.ts",
    "worker/src/routes/auth.ts",
    "worker/src/routes/stocks.ts",
    "worker/src/routes/other.ts",
    "worker/src/routes/dashboardReadRoutes.ts",
    "worker/src/routes/scheduleReadRoutes.ts",
    "worker/src/routes/adminReadRoutes.ts",
    "worker/src/lib/paperWorkerTasks.ts",
    "worker/src/lib/paperEntryTasks.ts",
    "worker/src/lib/paperExitTasks.ts",
    "worker/src/lib/pendingBuyOrchestrator.ts",
    "worker/src/lib/premarketEventChain.ts",
    "worker/src/lib/premarketInfraHaltRebuild.ts",
    "worker/src/lib/workerHealth.ts",
)

WORKER_BG_ENTRYPOINTS: tuple[str, ...] = (
    "worker/src/lib/cronOrchestrator.ts",
    "worker/src/lib/updateOrchestrator.ts",
    "worker/src/lib/indicatorQueueRecovery.ts",
    "worker/src/lib/localMaintenance.ts",
    "worker/src/lib/pipelineOrchestrator.ts",
    "worker/src/lib/mlPipelineTrigger.ts",
    "worker/src/lib/screenerJobTrigger.ts",
    "worker/src/lib/controllerWorkflows.ts",
    "worker/src/routes/adminControlRoutes.ts",
    "worker/src/routes/adminWriteRoutes.ts",
    "worker/src/routes/adminConfigCoreRoutes.ts",
    "worker/src/routes/adminConfigWorkflowRoutes.ts",
    "worker/src/routes/adminConfigLifecycleRoutes.ts",
    "worker/src/routes/adminOptunaRoutes.ts",
    "worker/src/routes/adminParityRoutes.ts",
    "worker/src/routes/adminSimulationRoutes.ts",
    "worker/src/routes/adminTriggerRoutes.ts",
    "worker/src/routes/researchValidationRoutes.ts",
    "worker/src/lib/adminTriggerTaskMap.ts",
    # S12 replay read-only cold/status helpers (not yet wired into index.ts, bg-scoped)
    "worker/src/lib/s12ReplayRewardHistory.ts",
    "worker/src/lib/s12ReplayStatusHistory.ts",
)

NODE_RUNNER_PROXY_ENTRYPOINTS: tuple[str, ...] = (
    "worker/src/node-runner/screenerJobMain.ts",
    "worker/src/node-runner/s12StructureBatchJobMain.ts",
)

# worker/src/lib files imported only by operator CLIs under worker/scripts/ (never bundled into a Worker)
WORKER_SCRIPT_ONLY_LIB_FILES: frozenset[str] = frozenset(
    {
        "worker/src/lib/strategyEvidenceReleasedPendingRecovery.ts",
    }
)

# Sealed offline simulation files (SPEC §2.5 #10: run on local SQLite, never connect to prod PG)
SEALED_OFFLINE_FILES: frozenset[str] = frozenset(
    {
        "worker/src/lib/nativePaperExecutionFrame.ts",
        "worker/src/node-runner/nativePaperJobMain.ts",
        "worker/src/node-runner/atomicPopulationJobMain.ts",
    }
)

# Exclusive execution-ledger tables: ONLY `sv_gateway` may INSERT/UPDATE (0 DELETE anywhere!).
# Non-gateway callers (e.g. retired D1 retention drain/restore helpers, SPEC §8 #4) are blocked
# from writing/deleting these tables in PostgreSQL.
GATEWAY_EXCLUSIVE_WRITE_TABLES: frozenset[tuple[str, str]] = frozenset(
    {
        ("execution", "broker_execution_intents"),
        ("execution", "broker_execution_legs"),
        ("execution", "broker_execution_events"),
    }
)

# Comment-prefixed `--` statements in all_sql_inventory.json verified against repo source:
COMMENT_VERB_OVERRIDES: dict[tuple[str, str], tuple[str, ...]] = {
    ("tools/build_active12_promotion_specs.py", "_insert_sql"): ("SELECT", "INSERT", "UPDATE"),
    ("tools/d1/backfill_momentum_pool_definition.py", "update_sql"): ("SELECT", "UPDATE"),
    ("worker/src/lib/marketScreener.ts", "mergePatch"): ("SELECT",),
}

# `sv_mirror` control-plane tables (from pg_mirror_schema.sql + apply_formal_sql.py / Card #74 §3.5)
SV_MIRROR_TABLES: dict[str, dict[str, Any]] = {
    "applied_flush_v1": {"identity_cols": []},
    "reconcile_queue_v1": {"identity_cols": ["id"]},
    "parity_runs_v1": {"identity_cols": []},
    "applied_sql_v1": {"identity_cols": []},
}

# Explicit per-role `sv_mirror` table grants (inventory covers the 7 D1 domains; sv_mirror is PG-native)
SV_MIRROR_ROLE_GRANTS: dict[str, dict[str, tuple[str, ...]]] = {
    "sv_controller": {
        "applied_flush_v1": ("SELECT", "INSERT", "UPDATE", "DELETE"),
        "reconcile_queue_v1": ("SELECT", "INSERT", "UPDATE", "DELETE"),
        "parity_runs_v1": ("SELECT", "INSERT", "UPDATE", "DELETE"),
        "applied_sql_v1": ("SELECT",),  # Card #74 §3.5 & Card #972: strictly SELECT-only for runtime roles
    },
    "sv_readonly": {
        "applied_flush_v1": ("SELECT",),
        "reconcile_queue_v1": ("SELECT",),
        "parity_runs_v1": ("SELECT",),
        "applied_sql_v1": ("SELECT",),
    },
    "sv_m1c_ops": {
        "applied_flush_v1": ("SELECT",),
        "reconcile_queue_v1": ("SELECT",),
        "parity_runs_v1": ("SELECT",),
        "applied_sql_v1": ("SELECT",),
    },
}

# Card #990 / PR #1000 (Card #1021 R4 gate & trial preflight): read-only tables queried by
# `tools/live/` (`live_db_reader.py`, `r4_gate_collect.py`, `trial_preflight_check.py`) as
# `sv_m1c_ops`. Strictly SELECT-only (ZERO INSERT/UPDATE/DELETE/TRUNCATE).
# `execution.live_account_observations_v1` and `execution.live_submission_control_v1` are
# introduced by PR #993; `grants_w4.sql` wraps them in `IF to_regclass(...) IS NOT NULL`
# whenever absent from the current branch's PG DDL so the SQL applies cleanly before AND after PR #993.
TOOLS_LIVE_READONLY_TABLES: tuple[tuple[str, str], ...] = (
    # paper (6): l4_portfolio_plans_v1 already granted; 5 newly added for R4 collector
    ("paper", "l4_portfolio_plans_v1"),
    ("paper", "paper_daily_snapshots"),
    ("paper", "paper_execution_events"),
    ("paper", "paper_orders"),
    ("paper", "pending_buy_items"),
    ("paper", "pending_buy_runs"),
    # ops (3): already granted; tracked in R4 read-only contract
    ("ops", "ops_chain_stage_state_v1"),
    ("ops", "pipeline_stage_runs"),
    ("ops", "scheduler_execution_tickets_v1"),
    # execution (2): newly added for R4 collector & trial preflight (PR #993 DDL)
    ("execution", "live_account_observations_v1"),
    ("execution", "live_submission_control_v1"),
)

# Exact 7 tables newly added for `tools/live/` R4 read-only queries (all strictly SELECT-only for sv_m1c_ops).
TOOLS_LIVE_READONLY_NEW_TABLES: tuple[tuple[str, str], ...] = (
    ("paper", "paper_daily_snapshots"),
    ("paper", "paper_execution_events"),
    ("paper", "paper_orders"),
    ("paper", "pending_buy_items"),
    ("paper", "pending_buy_runs"),
    ("execution", "live_account_observations_v1"),
    ("execution", "live_submission_control_v1"),
)

# All 10 R4 tables where sv_m1c_ops must hold strictly SELECT-only (the 11th,
# ops.scheduler_execution_tickets_v1, holds pre-existing SELECT+UPDATE from
# ml-controller/scripts/plan_future_scheduler_ticket_repair.py; tools/live/ adds 0 writes).
TOOLS_LIVE_READONLY_STRICT_SELECT_TABLES: frozenset[tuple[str, str]] = frozenset(
    t for t in TOOLS_LIVE_READONLY_TABLES if t != ("ops", "scheduler_execution_tickets_v1")
)

_TS_IMPORT_RE = re.compile(r"""(?:from\s+|import\s*\(\s*|import\s+)['"](\.[^'"]+)['"]""")
_DOCKER_COPY_RE = re.compile(r"^COPY\s+(?:--chown=\S+\s+)?(\S+)\s+", re.MULTILINE)
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Hygiene / forbidden policy patterns
_FORBIDDEN_ALL_TABLES_WRITE_RE = re.compile(
    r"GRANT\s+[^;\n]*(?:\bINSERT\b|\bUPDATE\b|\bDELETE\b|\bALL(?:\s+PRIVILEGES)?\b)[^;\n]*\bON\s+ALL\s+TABLES\s+IN\s+SCHEMA\b",
    re.IGNORECASE,
)
_FORBIDDEN_ALL_SEQS_RE = re.compile(
    r"GRANT\s+[^;\n]*\bON\s+ALL\s+SEQUENCES\s+IN\s+SCHEMA\b",
    re.IGNORECASE,
)
_FORBIDDEN_DEFAULT_PRIV_WRITE_RE = re.compile(
    r"ALTER\s+DEFAULT\s+PRIVILEGES[^;\n]*\bGRANT\b[^;\n]*(?:\bINSERT\b|\bUPDATE\b|\bDELETE\b|\bALL\b)",
    re.IGNORECASE,
)
_FORBIDDEN_RUNTIME_DDL_GRANT_RE = re.compile(
    r"GRANT\s+[^;\n]*(?:\bCREATE\b|\bTRUNCATE\b|\bTRIGGER\b|\bREFERENCES\b)",
    re.IGNORECASE,
)
_FORBIDDEN_SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("gcp_project_id_literal", re.compile(r"\bgen-lang-client-[0-9]+\b", re.IGNORECASE)),
    ("gcp_project_path", re.compile(r"\bprojects/[A-Za-z0-9._-]+\b")),
    (
        "sa_email_literal",
        re.compile(
            r"[A-Za-z0-9._+-]+@[A-Za-z0-9._-]+\.(?:iam\.gserviceaccount\.com|developer\.gserviceaccount\.com)\b",
            re.IGNORECASE,
        ),
    ),
    ("pg_uri_literal", re.compile(r"postgres(?:ql)?://[^\s'\"<>]+", re.IGNORECASE)),
    ("password_literal", re.compile(r"\bPASSWORD\s+'[^']+'", re.IGNORECASE)),
    ("cloudsql_conn_name", re.compile(r"\b[a-z][a-z0-9-]{4,29}:[a-z]+-[a-z0-9-]+:[A-Za-z0-9._-]+\b")),
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _q_ident(ident: str) -> str:
    if not _SAFE_IDENT_RE.match(ident):
        raise ValueError(f"Unsafe SQL identifier: {ident!r}")
    return ident


def _sort_privs(privs: set[str] | list[str] | tuple[str, ...]) -> list[str]:
    s = set(privs)
    return [p for p in PRIV_ORDER if p in s]


def trace_ts_imports(entries: tuple[str, ...] | list[str], *, repo_root: Path = REPO_ROOT) -> set[str]:
    """Deterministically trace relative TypeScript imports starting from entrypoints."""
    visited: set[str] = set()
    queue: list[str] = list(entries)
    while queue:
        cur = queue.pop()
        if cur in visited:
            continue
        p = repo_root / cur
        if not p.is_file():
            continue
        visited.add(cur)
        txt = p.read_text(encoding="utf-8", errors="ignore")
        for m in _TS_IMPORT_RE.finditer(txt):
            rel = m.group(1)
            cand = (p.parent / rel).resolve()
            for suffix in ("", ".ts", "/index.ts"):
                c2 = Path(str(cand) + suffix)
                if c2.is_file():
                    try:
                        r2 = c2.relative_to(repo_root).as_posix()
                    except ValueError:
                        continue
                    if r2 not in visited and not r2.endswith(".test.ts"):
                        queue.append(r2)
                    break
    return visited


def load_gateway_packaged_files(repo_root: Path = REPO_ROOT) -> list[str]:
    """Read exact Python files packaged into Dockerfile.execution-gateway."""
    df_path = repo_root / "Dockerfile.execution-gateway"
    text = df_path.read_text(encoding="utf-8")
    files = sorted(
        {
            m.group(1)
            for m in _DOCKER_COPY_RE.finditer(text)
            if m.group(1).endswith(".py")
        }
    )
    if "ml-controller/execution_gateway_app.py" not in files:
        raise RuntimeError("Dockerfile.execution-gateway missing ml-controller/execution_gateway_app.py")
    if "ml-controller/services/broker_execution_repository.py" not in files:
        raise RuntimeError("Dockerfile.execution-gateway missing ml-controller/services/broker_execution_repository.py")
    return files


def load_domain_schema_catalog(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Extract authoritative 7-domain PG tables, views, identity columns, and sv_compat functions."""
    excl = bpd.load_exclusions()
    domain_tables: dict[str, set[str]] = {}
    domain_views: dict[str, set[str]] = {}
    identity_cols_by_table: dict[tuple[str, str], list[str]] = {}
    table_to_domains: dict[str, set[str]] = {}
    sv_compat_functions: list[str] = []

    for dom in ALL_DOMAIN_SCHEMAS:
        logical = sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=repo_root)
        bundle = bpd.build_domain_ddl_bundle(logical, exclusions=excl)
        tables = {t["name"] for t in logical.get("tables", [])}
        views = {v["name"] for v in logical.get("views", [])}
        domain_tables[dom] = tables
        domain_views[dom] = views
        for t in tables | views:
            table_to_domains.setdefault(t, set()).add(dom)

        # Parse generated 10_tables.sql to find BOTH:
        #   1. IDENTITY columns (`"col" BIGINT GENERATED BY DEFAULT AS IDENTITY`)
        #   2. Owned sequences (`ALTER SEQUENCE "dom"."seq" OWNED BY "dom"."tbl"."col";`, e.g. legacy_rowid)
        cur_table: str | None = None
        for line in bundle["10_tables.sql"].splitlines():
            s_line = line.strip()
            m_tbl = re.match(r'^CREATE TABLE "([^"]+)"\."([^"]+)"\s*\(', s_line)
            if m_tbl:
                cur_table = m_tbl.group(2)
                continue
            if s_line == ");":
                cur_table = None
                continue
            if cur_table and "GENERATED BY DEFAULT AS IDENTITY" in s_line:
                m_col = re.match(r'^"([^"]+)"\s+BIGINT\s+GENERATED BY DEFAULT AS IDENTITY', s_line)
                if m_col:
                    cols = identity_cols_by_table.setdefault((dom, cur_table), [])
                    if m_col.group(1) not in cols:
                        cols.append(m_col.group(1))
            m_owned = re.match(
                r'^ALTER SEQUENCE "([^"]+)"\."([^"]+)" OWNED BY "([^"]+)"\."([^"]+)"\."([^"]+)";$',
                s_line,
            )
            if m_owned:
                o_dom, o_tbl, o_col = m_owned.group(3), m_owned.group(4), m_owned.group(5)
                cols = identity_cols_by_table.setdefault((o_dom, o_tbl), [])
                if o_col not in cols:
                    cols.append(o_col)

        if not sv_compat_functions:
            for line in bundle["00_schema_compat.sql"].splitlines():
                m_fn = re.match(r"^CREATE OR REPLACE FUNCTION\s+(sv_compat\.[A-Za-z0-9_]+\([^)]*\))", line.strip())
                if m_fn:
                    sv_compat_functions.append(m_fn.group(1))

    # Add sv_mirror tables + identity columns
    domain_tables["sv_mirror"] = set(SV_MIRROR_TABLES.keys())
    domain_views["sv_mirror"] = set()
    for tname, meta in SV_MIRROR_TABLES.items():
        if meta["identity_cols"]:
            identity_cols_by_table[("sv_mirror", tname)] = list(meta["identity_cols"])

    return {
        "domain_tables": domain_tables,
        "domain_views": domain_views,
        "identity_cols_by_table": identity_cols_by_table,
        "table_to_domains": table_to_domains,
        "sv_compat_functions": sorted(sv_compat_functions),
    }


# ---------------------------------------------------------------------------
# SQL-text derived privileges (CR r1): the inventory keeps only the leading verb, which hides
# ON CONFLICT DO UPDATE, row locks, LOCK TABLE, data-modifying CTEs, and dynamic table names.
# ---------------------------------------------------------------------------
_SQL_NOISE_RE = re.compile(r"'(?:''|[^'])*'|--[^\n]*|/\*.*?\*/", re.DOTALL)
# `ON CONFLICT(...) {action}`: the action is composed at runtime, so assume it can be DO UPDATE
_UPSERT_RE = re.compile(
    r"\bON\s+CONFLICT\b(?:.*?\bDO\s+UPDATE\b|\s*(?:\([^()]*\))?\s*\$?\{)", re.IGNORECASE | re.DOTALL
)
_WRITE_TARGET_RE = re.compile(
    r"\b(INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|DELETE\s+FROM|(?<!DO\s)(?<!FOR\s)(?<!KEY\s)UPDATE(?:\s+OR\s+\w+)?)"
    r"\s+(?:ONLY\s+)?((?:[A-Za-z_]\w*\.)?[A-Za-z_]\w*)",
    re.IGNORECASE,
)
_PG_TABLE_RE = re.compile(
    r"\b(?:" + "|".join(ALL_DATA_SCHEMAS) + r")\.[a-z_][a-z0-9_]*", re.IGNORECASE
)
_ROW_LOCK_RE = re.compile(r"\bFOR\s+(?:NO\s+KEY\s+UPDATE|UPDATE|KEY\s+SHARE|SHARE)\b", re.IGNORECASE)
_LOCK_TABLE_RE = re.compile(r"^\s*LOCK\s+(?:TABLE\s+)?", re.IGNORECASE)
_DYNAMIC_TABLE_RE = re.compile(
    r"\b(?:FROM|JOIN|INTO|UPDATE)\s+[\"`]?(?:[A-Za-z_]\w*\.)?[\"`]?(?:\$?\{|\$\{)", re.IGNORECASE
)


def _strip_sql_noise(sql: str) -> str:
    return _SQL_NOISE_RE.sub("''", sql).replace('"', "").replace("`", "")


def _write_privs_by_target(sql: str) -> dict[str, set[str]]:
    """Map each literal write target (`table` or `schema.table`) to the write privileges PG16 requires."""
    text = _strip_sql_noise(sql)
    out: dict[str, set[str]] = {}
    matches = list(_WRITE_TARGET_RE.finditer(text))
    for idx, m in enumerate(matches):
        verb = " ".join(m.group(1).upper().split())
        segment = text[m.start(): matches[idx + 1].start() if idx + 1 < len(matches) else len(text)]
        privs = out.setdefault(m.group(2).lower(), set())
        if verb.startswith(("INSERT", "REPLACE")):
            privs.add("INSERT")
            if "REPLACE" in verb or _UPSERT_RE.search(segment):
                privs.add("UPDATE")
        elif verb.startswith("DELETE"):
            privs.add("DELETE")
        else:
            privs.add("UPDATE")
    return out


def _enclosing_level(text: str, pos: int) -> str:
    """Return the text of the parenthesis level containing `pos`, with nested groups removed."""
    depth, start = 0, 0
    for i in range(pos - 1, -1, -1):
        if text[i] == ")":
            depth += 1
        elif text[i] == "(":
            if depth == 0:
                start = i + 1
                break
            depth -= 1
    out, depth = [], 0
    for ch in text[start:pos]:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0:
            out.append(ch)
    return "".join(out)


def pg_native_privs(sql: str) -> dict[tuple[str, str], set[str]]:
    """Privileges PG16 checks for one schema-qualified PG-native statement."""
    text = _strip_sql_noise(sql)
    out: dict[tuple[str, str], set[str]] = {}

    def add(qualified: str, *privs: str) -> None:
        schema, _, table = qualified.lower().partition(".")
        out.setdefault((schema, table), set()).update(privs)

    tables = _PG_TABLE_RE.findall(text)
    if _LOCK_TABLE_RE.match(text):
        # SHARE ROW EXCLUSIVE and stronger need UPDATE, DELETE, or TRUNCATE
        for q in tables:
            add(q, "SELECT", "UPDATE")
        return out
    for q in tables:
        add(q, "SELECT")
    for target, privs in _write_privs_by_target(sql).items():
        if _PG_TABLE_RE.fullmatch(target):
            add(target, *privs)
    for m in _ROW_LOCK_RE.finditer(text):
        # FOR UPDATE / FOR SHARE need UPDATE on the locked tables, even when they are only read
        for q in _PG_TABLE_RE.findall(_enclosing_level(text, m.start())):
            add(q, "UPDATE")
    return out


def scan_source_sql(repo_root: Path = REPO_ROOT) -> tuple[dict[str, str], dict[str, list[str]], dict[str, set[str]]]:
    """Re-run the inventory extractors and keep the SQL text.

    Returns `(d1_sql_by_digest, pg_native_sql_by_file, string_words_by_dynamic_file)`.
    """
    d1_by_digest: dict[str, str] = {}
    pg_by_file: dict[str, list[str]] = {}
    dynamic_words: dict[str, set[str]] = {}
    for root in inv_sql.SCAN_ROOTS:
        root_dir = repo_root / root
        if not root_dir.exists():
            continue
        for fpath in sorted(root_dir.rglob("*")):
            if not fpath.is_file() or fpath.suffix not in (".ts", ".tsx", ".js", ".mjs", ".py"):
                continue
            rel = fpath.relative_to(repo_root).as_posix()
            if inv_sql.EXCLUDED_PATH_RE.search(rel):
                continue
            txt = fpath.read_text(encoding="utf-8-sig")
            extracted = (
                inv_sql._extract_python_sql_literals(txt, rel)
                if fpath.suffix == ".py"
                else inv_sql._extract_ts_sql_literals(txt, rel)
            )
            occ: Counter[tuple[str, str, str]] = Counter()
            is_dynamic = False
            for fn_name, raw_sql in extracted:
                if _DYNAMIC_TABLE_RE.search(raw_sql):
                    is_dynamic = True
                if inv_sql._is_pg_native_sql(raw_sql):
                    pg_by_file.setdefault(rel, []).append(raw_sql)
                    continue
                norm_sql = inv_sql._normalize_sql_whitespace(raw_sql)
                if len(norm_sql) < 12:
                    continue
                direction, verb = inv_sql._determine_direction_and_verb(norm_sql)
                sig = (fn_name, direction, norm_sql)
                digest = _sha256_bytes(
                    f"{rel}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ[sig]}".encode("utf-8")
                )[:16]
                occ[sig] += 1
                d1_by_digest[digest] = norm_sql
            # Row-lock / LOCK TABLE constants do not start with a verb the inventory extractor accepts
            for m in re.finditer(r"(['\"`])\s*(LOCK\s+TABLE\s+[^'\"`]+)\1", txt):
                pg_by_file.setdefault(rel, []).append(m.group(2))
            if is_dynamic:
                dynamic_words[rel] = {w for w in re.findall(r"['\"`]([a-z][a-z0-9_]{3,})['\"`]", txt)}
    return d1_by_digest, pg_by_file, dynamic_words


def scan_tools_live_readonly_tables(
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[tuple[str, str], set[str]], list[str]]:
    """Dynamically scan `tools/live/*.py` for strictly read-only PG-native table SELECTs.

    Returns `(tables_to_source_files, scanned_rel_files)`.
    Strictly read-only: NEVER returns write/lock privileges (`INSERT`/`UPDATE`/`DELETE`/`FOR UPDATE`).
    Skips test files (`test_*.py`) and the local-only SQLite harness (`t8_sim_harness.py`).
    """
    live_dir = repo_root / "tools" / "live"
    if not live_dir.is_dir():
        return {}, []

    tables: dict[tuple[str, str], set[str]] = {}
    scanned_files: list[str] = []
    for fpath in sorted(live_dir.rglob("*.py")):
        if not fpath.is_file():
            continue
        rel = fpath.relative_to(repo_root).as_posix()
        if inv_sql.EXCLUDED_PATH_RE.search(rel) or fpath.name == "t8_sim_harness.py":
            continue
        scanned_files.append(rel)
        txt = fpath.read_text(encoding="utf-8-sig")
        for _fn_name, raw_sql in inv_sql._extract_python_sql_literals(txt, rel):
            norm_sql = inv_sql._normalize_sql_whitespace(raw_sql)
            if len(norm_sql) < 12:
                continue
            direction, _verb = inv_sql._determine_direction_and_verb(norm_sql)
            if direction != "read":
                continue
            if not inv_sql._is_pg_native_sql(raw_sql):
                continue
            priv_map = pg_native_privs(raw_sql)
            if any(privs != {"SELECT"} for privs in priv_map.values()):
                continue
            for schema, tbl in priv_map:
                if schema in ALL_DOMAIN_SCHEMAS:
                    tables.setdefault((schema, tbl), set()).add(rel)
    return tables, scanned_files


def load_trigger_side_effects(repo_root: Path = REPO_ROOT) -> dict[tuple[str, str], list[tuple[str, dict[tuple[str, str], set[str]]]]]:
    """`(schema, table) -> [(event privilege, privileges the invoker needs inside the trigger function)]`."""
    out: dict[tuple[str, str], list[tuple[str, dict[tuple[str, str], set[str]]]]] = {}
    for dom in ALL_DOMAIN_SCHEMAS:
        logical = sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=repo_root)
        ddl_sql = tt.translate_domain_triggers(logical)["sql"]
        fn_bodies = {
            m.group(1).replace('"', "").lower(): m.group(2)
            for m in re.finditer(
                r"CREATE OR REPLACE FUNCTION\s+([^\s(]+)\s*\(\).*?AS\s+\$\w*\$(.*?)\$\w*\$", ddl_sql, re.DOTALL
            )
        }
        for m in re.finditer(
            r"CREATE TRIGGER\s+\S+\s+(?:BEFORE|AFTER)\s+(INSERT|UPDATE|DELETE)\b.*?\bON\s+([^\s]+).*?"
            r"EXECUTE FUNCTION\s+([^\s(]+)\s*\(",
            ddl_sql,
            re.DOTALL,
        ):
            schema, _, table = m.group(2).replace('"', "").lower().partition(".")
            fn = m.group(3).replace('"', "").lower()
            if fn not in fn_bodies:
                raise RuntimeError(f"Trigger function body not found: {fn}")
            needs = pg_native_privs(fn_bodies[fn])
            if needs:
                out.setdefault((schema, table), []).append((m.group(1), needs))
    return out


def _privs_for_statement(stmt: dict[str, Any]) -> tuple[str, ...]:
    verb = (stmt.get("verb") or "").strip().upper()
    if verb in ("SELECT", "WITH_SELECT"):
        return ("SELECT",)
    if verb in ("INSERT INTO", "INSERT OR IGNORE INTO"):
        # SELECT included so INSERT ... RETURNING / ON CONFLICT predicates work in PG16
        return ("SELECT", "INSERT")
    if verb == "INSERT OR REPLACE INTO":
        # SQLite INSERT OR REPLACE translates to PG INSERT ... ON CONFLICT DO UPDATE
        return ("SELECT", "INSERT", "UPDATE")
    if verb == "UPDATE":
        # PG UPDATE ... WHERE requires SELECT + UPDATE
        return ("SELECT", "UPDATE")
    if verb == "DELETE FROM":
        # PG DELETE ... WHERE requires SELECT + DELETE
        return ("SELECT", "DELETE")
    if verb == "SQL_FRAGMENT" and stmt.get("direction") == "read":
        # WHERE / JOIN / EXISTS pieces of a read assembled at runtime
        return ("SELECT",)
    if verb == "PRAGMA":
        return ()
    if verb == "--":
        key = (stmt.get("file", ""), stmt.get("function", ""))
        if key in COMMENT_VERB_OVERRIDES:
            return COMMENT_VERB_OVERRIDES[key]
        raise ValueError(f"Unresolved comment-prefixed SQL verb for {key!r}")
    raise ValueError(f"Unsupported SQL verb in inventory: {verb!r} ({stmt.get('statement_key')})")


def _resolve_statement_targets(
    stmt: dict[str, Any],
    catalog: dict[str, Any],
) -> tuple[list[tuple[str, str]], list[dict[str, Any]]]:
    """Resolve a single inventory statement into concrete `(schema, table_or_view)` pairs."""
    domain = stmt.get("domain", "")
    domains = [d for d in (stmt.get("domains") or []) if d in ALL_DOMAIN_SCHEMAS]
    tables = list(stmt.get("tables") or [])
    if domain == "system_meta" or not tables:
        return [], []

    domain_tables: dict[str, set[str]] = catalog["domain_tables"]
    domain_views: dict[str, set[str]] = catalog["domain_views"]
    table_to_domains: dict[str, set[str]] = catalog["table_to_domains"]

    resolved: list[tuple[str, str]] = []
    skipped: list[dict[str, Any]] = []

    for tbl in tables:
        if tbl == "sqlite_sequence":
            skipped.append(
                {
                    "table": tbl,
                    "domain": domain,
                    "file": stmt["file"],
                    "reason": "sqlite_internal_sequence_replaced_by_pg_identity",
                }
            )
            continue

        if domain in ALL_DOMAIN_SCHEMAS:
            if tbl in domain_tables[domain] or tbl in domain_views[domain]:
                resolved.append((domain, tbl))
            else:
                skipped.append(
                    {
                        "table": tbl,
                        "domain": domain,
                        "file": stmt["file"],
                        "reason": "not_in_pg_logical_schema",
                    }
                )
        elif domain == "multi_domain":
            owning = table_to_domains.get(tbl, set())
            if not owning:
                skipped.append(
                    {
                        "table": tbl,
                        "domain": domain,
                        "file": stmt["file"],
                        "reason": "not_in_any_pg_logical_schema",
                    }
                )
                continue
            # Intersect with statement's declared domains when available (handles probe_canary)
            matched = sorted(owning & set(domains)) if domains else sorted(owning)
            if not matched:
                matched = sorted(owning)
            for dom in matched:
                resolved.append((dom, tbl))
        else:
            skipped.append(
                {
                    "table": tbl,
                    "domain": domain,
                    "file": stmt["file"],
                    "reason": f"unhandled_domain:{domain}",
                }
            )

    return resolved, skipped


def build_role_grants_matrix(
    *,
    repo_root: Path = REPO_ROOT,
    inventory_path: Path = INVENTORY_PATH,
) -> dict[str, Any]:
    """Derive exact per-role, per-schema, per-table privileges directly from all_sql_inventory.json."""
    inv_bytes = inventory_path.read_bytes()
    inv_sha256 = _sha256_bytes(inv_bytes)
    inv = json.loads(inv_bytes.decode("utf-8"))
    stmts: list[dict[str, Any]] = inv["statements"]

    catalog = load_domain_schema_catalog(repo_root=repo_root)
    domain_views: dict[str, set[str]] = catalog["domain_views"]
    identity_cols_by_table: dict[tuple[str, str], list[str]] = catalog["identity_cols_by_table"]

    gateway_files = set(load_gateway_packaged_files(repo_root=repo_root))
    trade_ts_files = trace_ts_imports(WORKER_TRADE_ENTRYPOINTS, repo_root=repo_root)
    bg_ts_files = trace_ts_imports(WORKER_BG_ENTRYPOINTS, repo_root=repo_root)
    # SPEC §5.1 #1 (2026-12-27 SA): Worker uses a single Hyperdrive binding -> sv_trade holds
    # the union of foreground + background Worker privileges; sv_worker_bg stays dormant (0 grants).
    worker_union_ts_files = trade_ts_files | bg_ts_files
    node_runner_ts_files = trace_ts_imports(NODE_RUNNER_PROXY_ENTRYPOINTS, repo_root=repo_root)

    # role -> schema -> table -> set[priv]
    role_privs: dict[str, dict[str, dict[str, set[str]]]] = {
        r: {} for r in MANAGED_ROLE_NAMES
    }
    # role -> schema -> table -> set[source_file]
    role_sources: dict[str, dict[str, dict[str, set[str]]]] = {
        r: {} for r in MANAGED_ROLE_NAMES
    }

    skipped_non_schema: list[dict[str, Any]] = []
    security_exclusions: list[dict[str, Any]] = []
    statement_role_counts: dict[str, int] = {r: 0 for r in MANAGED_ROLE_NAMES}
    unmapped_statements: list[dict[str, Any]] = []
    d1_sql_by_digest, pg_sql_by_file, dynamic_words = scan_source_sql(repo_root=repo_root)

    def _roles_for_file(rel_file: str, rt: str) -> list[str]:
        if rel_file in SEALED_OFFLINE_FILES:
            return []
        if rel_file == "ml-controller/services/broker_execution_repository.py":
            return ["sv_gateway"]
        if rt == "monitoring_worker":
            return ["sv_readonly"]
        if rt == "worker":
            if rel_file.startswith("worker/scripts/") or rel_file in WORKER_SCRIPT_ONLY_LIB_FILES:
                return ["sv_m1c_ops"]
            return [
                role
                for role, files in (
                    ("sv_trade", worker_union_ts_files),
                    ("sv_controller", node_runner_ts_files),
                )
                if rel_file in files
            ]
        if rt in ("node_runner", "controller", "ml_service"):
            return ["sv_controller"]
        if rt == "controller_script":
            return ["sv_controller", "sv_m1c_ops"]
        if rt == "tools_scripts":
            return ["sv_m1c_ops"]
        return []

    def _grant(role: str, schema: str, table: str, privs: tuple[str, ...] | list[str], source_file: str) -> None:
        # Views strictly receive SELECT only (never INSERT/UPDATE/DELETE)
        effective_privs = list(privs)
        if table in domain_views.get(schema, set()):
            effective_privs = ["SELECT"] if "SELECT" in effective_privs or effective_privs else []
        if not effective_privs:
            return
        # Security boundary: execution.broker_execution_* writes are EXCLUSIVELY owned by sv_gateway
        if (schema, table) in GATEWAY_EXCLUSIVE_WRITE_TABLES and role != "sv_gateway":
            blocked = [p for p in effective_privs if p in ("INSERT", "UPDATE", "DELETE")]
            if blocked:
                security_exclusions.append(
                    {
                        "role": role,
                        "schema": schema,
                        "table": table,
                        "blocked_privs": sorted(blocked),
                        "source_file": source_file,
                        "reason": "broker_execution_ledger_writes_exclusive_to_sv_gateway_and_pg_v1_retention_paused_spec_s8_4",
                    }
                )
                effective_privs = [p for p in effective_privs if p == "SELECT"]
                if not effective_privs:
                    return
        role_privs[role].setdefault(schema, {}).setdefault(table, set()).update(effective_privs)
        role_sources[role].setdefault(schema, {}).setdefault(table, set()).add(source_file)

    for stmt in stmts:
        rt = stmt.get("runtime", "")
        rel_file = stmt.get("file", "")
        privs = _privs_for_statement(stmt)
        if not privs:
            continue

        # Determine target roles for this statement
        target_roles: list[str] = []

        if rel_file in SEALED_OFFLINE_FILES:
            # Sealed offline SQLite simulator (SPEC §2.5 #10): never hits prod PG
            continue
        elif rel_file == "ml-controller/services/broker_execution_repository.py":
            # Exclusive to stockvision-execution-gateway (verified from Dockerfile.execution-gateway & grep)
            target_roles.append("sv_gateway")
        elif rt == "monitoring_worker":
            # Strictly read-only monitoring Worker
            if any(p != "SELECT" for p in privs):
                raise RuntimeError(
                    f"SECURITY VIOLATION: monitoring_worker statement has non-SELECT privs {privs}: {stmt}"
                )
            target_roles.append("sv_readonly")
        elif rt == "worker":
            if rel_file.startswith("worker/scripts/") or rel_file in WORKER_SCRIPT_ONLY_LIB_FILES:
                target_roles.append("sv_m1c_ops")
            else:
                matched_worker = False
                if rel_file in worker_union_ts_files:
                    target_roles.append("sv_trade")
                    matched_worker = True
                # Node-runner jobs (screener-v2, s12-structure-batch) proxy through controller Python -> sv_controller
                if rel_file in node_runner_ts_files:
                    target_roles.append("sv_controller")
                    matched_worker = True
                if not matched_worker:
                    unmapped_statements.append(
                        {"statement_key": stmt["statement_key"], "runtime": rt, "file": rel_file}
                    )
        elif rt == "node_runner":
            target_roles.append("sv_controller")
        elif rt == "controller":
            target_roles.append("sv_controller")
        elif rt == "controller_script":
            # Cloud Run Jobs (e.g. l4_distribution_refresh_job.py) run as sv_controller;
            # operator-run backfill/audit scripts under ml-controller/scripts/ run as sv_m1c_ops.
            target_roles.append("sv_controller")
            target_roles.append("sv_m1c_ops")
        elif rt == "ml_service":
            # SPEC §2 line 36: Modal never connects to PG directly; controller assembles payload reads.
            if any(p != "SELECT" for p in privs):
                raise RuntimeError(f"Unexpected write in ml_service runtime: {stmt}")
            target_roles.append("sv_controller")
        elif rt == "tools_scripts":
            target_roles.append("sv_m1c_ops")
        else:
            unmapped_statements.append(
                {"statement_key": stmt["statement_key"], "runtime": rt, "file": rel_file}
            )

        targets, skipped = _resolve_statement_targets(stmt, catalog)
        skipped_non_schema.extend(skipped)

        digest = stmt["statement_key"].rsplit(":", 1)[-1]
        if digest not in d1_sql_by_digest:
            raise RuntimeError(f"Inventory statement text not found in source: {stmt['statement_key']} ({rel_file})")
        literal_targets = _write_privs_by_target(d1_sql_by_digest[digest])
        resolved_names = {tbl for _, tbl in targets}
        target_is_literal = bool(resolved_names & set(literal_targets))
        upsert = _UPSERT_RE.search(_strip_sql_noise(d1_sql_by_digest[digest])) is not None

        for role in target_roles:
            statement_role_counts[role] += 1
            for schema, tbl in targets:
                if target_is_literal:
                    # Write only the real target; source tables of INSERT ... SELECT etc. are SELECT-only
                    stmt_privs = {"SELECT"} | literal_targets.get(tbl, set())
                else:
                    stmt_privs = set(privs) | ({"UPDATE"} if upsert and "INSERT" in privs else set())
                _grant(role, schema, tbl, _sort_privs(stmt_privs), rel_file)

    if unmapped_statements:
        raise RuntimeError(
            f"Found {len(unmapped_statements)} unmapped inventory statements: {unmapped_statements[:5]}"
        )

    # Apply explicit PG-native `sv_mirror` table grants
    conditional_tables: set[tuple[str, str]] = {("sv_mirror", "applied_sql_v1")}
    for role, tbl_map in SV_MIRROR_ROLE_GRANTS.items():
        for tbl, privs in tbl_map.items():
            _grant(role, "sv_mirror", tbl, privs, "scripts/cloudsql/pg_mirror_schema.sql")

    # Apply `tools/live/` read-only SQL grants for `sv_m1c_ops` (PR #1000 / Card #1021 R4 gate &
    # trial preflight): dynamically extracted from `tools/live/*.py` when present in tree, unioned
    # with the explicit PR #1000 registered read-only table manifest. Strictly SELECT-only.
    domain_tables: dict[str, set[str]] = catalog["domain_tables"]
    live_dynamic_tables, live_scanned_files = scan_tools_live_readonly_tables(repo_root=repo_root)
    live_readonly_sources: dict[tuple[str, str], set[str]] = {}
    for pair, srcs in live_dynamic_tables.items():
        live_readonly_sources.setdefault(pair, set()).update(srcs)
    manifest_src = (
        "tools/live/live_db_reader.py"
        if (repo_root / "tools" / "live" / "live_db_reader.py").is_file()
        else "tools/live/live_db_reader.py#pr1000-manifest"
    )
    for pair in TOOLS_LIVE_READONLY_TABLES:
        live_readonly_sources.setdefault(pair, set()).add(manifest_src)
    for (schema, tbl), srcs in sorted(live_readonly_sources.items()):
        if tbl not in domain_tables[schema] | domain_views[schema]:
            conditional_tables.add((schema, tbl))
        for src in sorted(srcs):
            _grant("sv_m1c_ops", schema, tbl, ("SELECT",), src)

    # PG-native statements and row locks (not in the D1 inventory) from the same runtime files
    for rel_file, sqls in sorted(pg_sql_by_file.items()):
        rt = inv_sql._classify_runtime(rel_file)
        file_roles = _roles_for_file(rel_file, rt)
        if not file_roles and rel_file not in SEALED_OFFLINE_FILES:
            raise RuntimeError(
                f"PG-native SQL in {rel_file} maps to no W4 role; add its entrypoint to WORKER_*_ENTRYPOINTS"
            )
        for role in file_roles:
            for sql in sqls:
                for (schema, tbl), need in sorted(pg_native_privs(sql).items()):
                    if schema == "sv_mirror" or tbl not in domain_tables[schema] | domain_views[schema]:
                        continue
                    if role == "sv_readonly" and need != {"SELECT"}:
                        raise RuntimeError(f"SECURITY VIOLATION: monitoring_worker PG write/lock in {rel_file}: {schema}.{tbl}")
                    _grant(role, schema, tbl, _sort_privs(need), rel_file)

    # Dynamic `FROM ${table}` reads: every known table named as a string literal in that file is readable
    for rel_file, words in sorted(dynamic_words.items()):
        for role in _roles_for_file(rel_file, inv_sql._classify_runtime(rel_file)):
            if role in ("sv_gateway", "sv_m1c_ops"):
                continue  # gateway is a fixed 3-table list; operator tools name their tables explicitly
            for word in sorted(words):
                for schema in sorted(catalog["table_to_domains"].get(word, ())):
                    _grant(role, schema, word, ("SELECT",), rel_file)

    # Learning dual-write (`ml-controller/pg_mirror`) replays EVERY learning writer as sv_controller,
    # including Worker-only tables. Its SQL is built at runtime, so no inventory statement names them.
    for tbl in sorted(domain_tables["learning"]):
        _grant("sv_controller", "learning", tbl, PRIV_ORDER, "ml-controller/pg_mirror/apply.py")

    # Trigger functions run as the invoker: the writer also needs the tables its triggers touch
    trigger_effects = load_trigger_side_effects(repo_root=repo_root)
    for role in MANAGED_ROLE_NAMES:
        changed = True
        while changed:
            changed = False
            for (schema, tbl), effects in trigger_effects.items():
                held = role_privs[role].get(schema, {}).get(tbl, set())
                for event, needs in effects:
                    if event not in held:
                        continue
                    for (n_schema, n_tbl), need in needs.items():
                        if need - role_privs[role].get(n_schema, {}).get(n_tbl, set()):
                            _grant(role, n_schema, n_tbl, _sort_privs(need), f"trigger:{schema}.{tbl}")
                            changed = True

    # Verify sv_gateway paper/domain isolation against Dockerfile.execution-gateway
    gateway_inventory_files = sorted(
        {s["file"] for s in stmts if s["file"] in gateway_files}
    )

    # Deduplicate skipped & exclusion lists deterministically
    skipped_dedup = sorted(
        {json.dumps(x, sort_keys=True) for x in skipped_non_schema}
    )
    exclusions_dedup = sorted(
        {json.dumps(x, sort_keys=True) for x in security_exclusions}
    )

    # Build final structured role entries (including exact sequences for INSERT-granted tables)
    roles_output: dict[str, Any] = {}
    for spec in MANAGED_ROLE_SPECS:
        rname = spec["role"]
        schemas_out: dict[str, Any] = {}
        sequences_out: list[dict[str, str]] = []
        total_tables = 0
        write_tables = 0
        read_only_tables = 0

        for schema in sorted(role_privs[rname].keys()):
            tbl_entries: dict[str, Any] = {}
            for tbl in sorted(role_privs[rname][schema].keys()):
                priv_list = _sort_privs(role_privs[rname][schema][tbl])
                is_view = tbl in domain_views.get(schema, set())
                has_write = any(p in ("INSERT", "UPDATE", "DELETE") for p in priv_list)
                total_tables += 1
                if has_write:
                    write_tables += 1
                else:
                    read_only_tables += 1

                id_cols = identity_cols_by_table.get((schema, tbl), [])
                seq_cols: list[str] = []
                if "INSERT" in priv_list and id_cols:
                    for col in sorted(id_cols):
                        seq_cols.append(col)
                        sequences_out.append({"schema": schema, "table": tbl, "column": col})

                tbl_entry: dict[str, Any] = {
                    "object_type": "view" if is_view else "table",
                    "privileges": priv_list,
                    "sequence_columns": seq_cols,
                    "source_file_count": len(role_sources[rname][schema][tbl]),
                }
                if (schema, tbl) in conditional_tables:
                    tbl_entry["conditional_if_exists"] = True
                tbl_entries[tbl] = tbl_entry
            schemas_out[schema] = tbl_entries

        roles_output[rname] = {
            "role": rname,
            "managed_by": spec["managed_by"],
            "category": spec["category"],
            "status": spec.get("status", "active"),
            "can_login": spec["can_login"],
            "connection_limit": spec["connection_limit"],
            "statement_timeout": spec["statement_timeout"],
            "lock_timeout": spec["lock_timeout"],
            "idle_in_transaction_session_timeout": spec["idle_in_transaction_session_timeout"],
            "default_transaction_read_only": spec["default_transaction_read_only"],
            "search_path": spec["search_path"],
            "callers": spec["callers"],
            "sv_compat_execute": rname not in DORMANT_ROLE_NAMES,
            "allowed_schemas": sorted(schemas_out.keys()),
            "denied_schemas": [s for s in ALL_DATA_SCHEMAS if s not in schemas_out],
            "summary": {
                "schema_count": len(schemas_out),
                "total_objects": total_tables,
                "write_tables": write_tables,
                "read_only_objects": read_only_tables,
                "identity_sequences": len(sequences_out),
                "mapped_inventory_statements": statement_role_counts[rname],
            },
            "schemas": schemas_out,
            "sequences": sequences_out,
        }

    # Hard fail-closed assertions on derived matrix
    bg_summary = roles_output["sv_worker_bg"]["summary"]
    if bg_summary["total_objects"] != 0 or bg_summary["identity_sequences"] != 0:
        raise RuntimeError(
            f"SECURITY VIOLATION: dormant sv_worker_bg must hold 0 grants (merged into sv_trade per SPEC §5.1 #1), got {bg_summary}"
        )

    ro_summary = roles_output["sv_readonly"]["summary"]
    if ro_summary["write_tables"] != 0 or ro_summary["identity_sequences"] != 0:
        raise RuntimeError(f"SECURITY VIOLATION: sv_readonly has write privileges: {ro_summary}")

    gw_schemas = roles_output["sv_gateway"]["schemas"]
    if list(gw_schemas.keys()) != ["execution"]:
        raise RuntimeError(f"SECURITY VIOLATION: sv_gateway schemas must be ['execution'], got {list(gw_schemas.keys())}")
    expected_gw_tables = {
        "broker_execution_events": ["SELECT", "INSERT", "UPDATE"],
        "broker_execution_intents": ["SELECT", "INSERT", "UPDATE"],
        "broker_execution_legs": ["SELECT", "INSERT", "UPDATE"],
    }
    actual_gw_tables = {t: meta["privileges"] for t, meta in gw_schemas["execution"].items()}
    if actual_gw_tables != expected_gw_tables:
        raise RuntimeError(
            f"SECURITY VIOLATION: sv_gateway execution grants mismatch: expected={expected_gw_tables}, actual={actual_gw_tables}"
        )

    ctrl_exec = roles_output["sv_controller"]["schemas"].get("execution", {})
    ctrl_exec_writes = {
        t: meta["privileges"]
        for t, meta in ctrl_exec.items()
        if any(p in ("INSERT", "UPDATE", "DELETE") for p in meta["privileges"])
    }
    if ctrl_exec_writes:
        raise RuntimeError(
            f"SECURITY VIOLATION: sv_controller must have zero write grants on execution schema, got {ctrl_exec_writes}"
        )

    # Verify sv_m1c_ops holds SELECT on every tools/live R4 table, strictly SELECT-only on the
    # read-only R4 tables (including the 7 newly added tables), and 0 writes/broker-ledger access on execution.
    m1c_schemas = roles_output["sv_m1c_ops"]["schemas"]
    for schema, tbl in sorted(live_readonly_sources.keys()):
        m1c_privs = m1c_schemas.get(schema, {}).get(tbl, {}).get("privileges", [])
        if "SELECT" not in m1c_privs:
            raise RuntimeError(
                f"POLICY VIOLATION: sv_m1c_ops missing SELECT on tools/live R4 table {schema}.{tbl}"
            )
        if (schema, tbl) in TOOLS_LIVE_READONLY_STRICT_SELECT_TABLES and m1c_privs != ["SELECT"]:
            raise RuntimeError(
                f"SECURITY VIOLATION: sv_m1c_ops must hold strictly SELECT-only on tools/live R4 table "
                f"{schema}.{tbl}, got {m1c_privs}"
            )
    m1c_exec = m1c_schemas.get("execution", {})
    m1c_exec_writes = {
        t: meta["privileges"]
        for t, meta in m1c_exec.items()
        if any(p in ("INSERT", "UPDATE", "DELETE") for p in meta["privileges"])
    }
    if m1c_exec_writes:
        raise RuntimeError(
            f"SECURITY VIOLATION: sv_m1c_ops must have zero write grants on execution schema, got {m1c_exec_writes}"
        )
    m1c_exec_forbidden = sorted(
        t for t in m1c_exec if t in {"broker_execution_intents", "broker_execution_legs", "broker_execution_events", "risk_audit_log"}
    )
    if m1c_exec_forbidden:
        raise RuntimeError(
            f"SECURITY VIOLATION: sv_m1c_ops must not access execution broker/risk tables, got {m1c_exec_forbidden}"
        )

    return {
        "schema_version": SCHEMA_VERSION_MATRIX,
        "spec_ref": SPEC_REF,
        "inventory_source": "scripts/cloudsql/all_sql_inventory.json",
        "inventory_sha256": inv_sha256,
        "inventory_statement_count": len(stmts),
        "tools_live_readonly_audit": {
            "source": "tools/live/ (PR #1000 / Card #1021 R4 gate & trial preflight)",
            "role": "sv_m1c_ops",
            "mode": "SELECT_ONLY",
            "tables": sorted(f"{s}.{t}" for s, t in live_readonly_sources.keys()),
            "newly_added_tables": sorted(f"{s}.{t}" for s, t in TOOLS_LIVE_READONLY_NEW_TABLES),
            "conditional_until_ddl": sorted(
                f"{s}.{t}" for s, t in live_readonly_sources.keys() if (s, t) in conditional_tables
            ),
            "dynamic_scan_files": live_scanned_files,
        },
        "division_of_responsibility": {
            "card_990_w4_managed_roles": list(MANAGED_ROLE_NAMES),
            "card_74_managed_roles": ["sv_owner", "sv_cd_migrate", "sv_cd_check"],
            "modal_ml_service_pg_access": "none (SPEC §2: controller assembles payload/GCS; Modal never connects to PG)",
        },
        "execution_gateway_audit": {
            "dockerfile": "Dockerfile.execution-gateway",
            "packaged_python_files_count": len(gateway_files),
            "inventory_files_in_image": gateway_inventory_files,
            "paper_tables_accessed": [],
            "paper_isolation_evidence": "All 20 packaged Python files in Dockerfile.execution-gateway inspected; only broker_execution_repository.py executes SQL (3 tables in execution schema). finlab_execution_adapter.py explicitly documents never writing paper-trade lifecycle rows; shadow/live services validate HMAC-signed packets without querying paper DB.",
        },
        "cloud_run_jobs": list(CLOUD_RUN_JOBS),
        "sv_compat_functions": catalog["sv_compat_functions"],
        "schema_object_counts": {
            dom: {
                "tables": len(catalog["domain_tables"][dom]),
                "views": len(catalog["domain_views"][dom]),
            }
            for dom in ALL_DATA_SCHEMAS
        },
        "skipped_non_schema_tables": [json.loads(x) for x in skipped_dedup],
        "security_exclusions": [json.loads(x) for x in exclusions_dedup],
        "roles": roles_output,
    }


def render_roles_w4_sql(matrix: dict[str, Any]) -> str:
    """Render idempotent roles_w4.sql in #972/#978 Cloud SQL format."""
    lines: list[str] = [
        "-- ============================================================================",
        "-- Card #990 (W4): Cloud SQL PostgreSQL 16 Least-Privilege Runtime Roles",
        f"-- Source SPEC: {SPEC_REF}",
        f"-- Inventory SHA-256: {matrix['inventory_sha256']}",
        "--",
        "-- Execution policy (#972 / #978 / SPEC §5.1 compatible):",
        "--   - Canonical rollout order (SPEC §5.1 #4):",
        "--       1. SHOW max_connections (verify >= 200)",
        "--       2. scripts/cloudsql/roles_w4.sql (this file)",
        "--       3. scripts/cloudsql/roles_cd_74.sql (Card #74: sv_owner + sv_cd_migrate + sv_cd_check)",
        "--       4. scripts/cloudsql/grants_w4.sql (clears Stage 1 + sv_owner default privs, applies W4)",
        "--       5. Per-login-role limits/timeouts (apply_formal_sql.py configure-w4-logins or",
        "--          scripts/cloudsql/login_roles_w4_template.sql)",
        "--   - 100% idempotent (safe to re-apply in a single transaction).",
        "--   - Contains ZERO passwords, DSNs, GCP project IDs, or SA email literals.",
        "--   - Roles are CREATED NOLOGIN. ALTER ROLE never touches LOGIN/PASSWORD: Card #978",
        "--     `worker_path.py` enables LOGIN on `sv_trade` (and `sv_readonly` if Hyperdrive logs in",
        "--     directly), so a re-run of this file must not lock the production Worker out.",
        "--   - `sv_worker_bg` is DORMANT per SPEC §5.1 #1 (merged into `sv_trade`; NOLOGIN,",
        "--     CONNECTION LIMIT 0, 0 grants).",
        "--   - IAM logins receive membership and run SET ROLE. PostgreSQL applies ALTER ROLE ... SET",
        "--     values and CONNECTION LIMIT ONLY on the authenticated LOGIN role at session start,",
        "--     so M1-c MUST apply scripts/cloudsql/login_roles_w4_template.sql (or run",
        "--     `apply_formal_sql.py configure-w4-logins`) onto every LOGIN user (SPEC §5.1 #3):",
        "--     sv_trade=40, sv_readonly=5 (default_transaction_read_only=on), controller=22 +",
        "--     pipeline=18 (sum=40 <= sv_controller), gateway=4, m1c_ops=6.",
        "--   - Cloud SQL F1 compatibility: CREATE ROLE keeps NOSUPERUSER; ALTER ROLE",
        "--     omits NOSUPERUSER because cloudsqlsuperuser is non-SUPERUSER in PG16.",
        "--   - Card #74 division of responsibility: `sv_owner`, `sv_cd_migrate`, and",
        "--     `sv_cd_check` are created by Card #74 (their 4 connections are reserved",
        "--     in scripts/cloudsql/w4_connection_budget.json).",
        "-- ============================================================================",
        "",
    ]

    for spec in MANAGED_ROLE_SPECS:
        r = _q_ident(spec["role"])
        conn_limit = int(spec["connection_limit"])
        stmt_to = spec["statement_timeout"]
        lock_to = spec["lock_timeout"]
        idle_to = spec["idle_in_transaction_session_timeout"]
        ro = spec["default_transaction_read_only"]
        lines.extend(
            [
                f"-- {r}: {', '.join(spec['callers'])}",
                "DO $$",
                "BEGIN",
                f"  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{r}') THEN",
                f"    CREATE ROLE {r} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT {conn_limit};",
                "  END IF;",
                "END",
                "$$;",
                "",
                f"ALTER ROLE {r} NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT {conn_limit};",
                f"ALTER ROLE {r} SET statement_timeout = '{stmt_to}';",
                f"ALTER ROLE {r} SET lock_timeout = '{lock_to}';",
                f"ALTER ROLE {r} SET idle_in_transaction_session_timeout = '{idle_to}';",
                f"ALTER ROLE {r} SET default_transaction_read_only = {ro};",
                "",
            ]
        )

    lines.extend(
        [
            "-- Readback verification query (strictly read-only):",
            "-- SELECT rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolconnlimit, rolconfig",
            "--   FROM pg_roles",
            "--  WHERE rolname IN ('sv_trade', 'sv_worker_bg', 'sv_controller', 'sv_readonly', 'sv_gateway', 'sv_m1c_ops')",
            "--  ORDER BY rolname;",
            "",
        ]
    )
    return "\n".join(lines)


def render_grants_w4_sql(matrix: dict[str, Any]) -> str:
    """Render idempotent per-table grants_w4.sql in #972/#978/SPEC §5.1 Cloud SQL format."""
    all_roles_sql_arr = ", ".join(f"'{_q_ident(r)}'" for r in MANAGED_ROLE_NAMES)
    active_roles_sql_arr = ", ".join(f"'{_q_ident(r)}'" for r in ACTIVE_MANAGED_ROLE_NAMES)
    all_schemas_sql_arr = ", ".join(f"'{_q_ident(s)}'" for s in ALL_DATA_SCHEMAS)

    lines: list[str] = [
        "-- ============================================================================",
        "-- Card #990 (W4): Inventory-Derived Per-Table Least-Privilege GRANTs",
        f"-- Source SPEC: {SPEC_REF}",
        f"-- Inventory SHA-256: {matrix['inventory_sha256']}",
        "-- GENERATED BY scripts/cloudsql/build_w4_grants.py — DO NOT HAND-EDIT!",
        "--",
        "-- Execution policy (#972 / #978 / SPEC §5.1 compatible):",
        "--   - Canonical rollout order (SPEC §5.1 #4):",
        "--       1. SHOW max_connections -> 2. roles_w4.sql -> 3. roles_cd_74.sql (Card #74)",
        "--       -> 4. grants_w4.sql (this file) -> 5. login_roles_w4_template.sql / configure-w4-logins.",
        "--   - Applied by M1-c as admin (schema/table owner, or member of sv_owner with INHERIT",
        "--     after Card #74 roles_cd_74.sql) AFTER all 7 domain DDLs, sv_compat, and pg_mirror_schema.sql.",
        "--   - Once grants_w4.sql is applied, re-running grants_stage1.sql is FORBIDDEN and blocked",
        "--     by both apply_formal_sql.py and grants_stage1.sql itself.",
        "--   - 100% idempotent (revokes stale/Stage-1 broad grants and clears default privileges",
        "--     for BOTH current_user AND Card #74 sv_owner, then applies exact per-table grants).",
        "--   - ZERO passwords, DSNs, GCP project IDs, SA emails, or hardcoded DB names.",
        "--   - ZERO whole-schema table write grants, ZERO whole-schema sequence grants, ZERO grantable privileges.",
        "--   - `sv_trade`: unified Worker role (single Hyperdrive binding, SPEC §5.1 #1).",
        "--   - `sv_worker_bg`: DORMANT (merged into `sv_trade`; NOLOGIN, CONNECTION LIMIT 0, 0 grants).",
        "--   - `sv_readonly`: strictly SELECT-only across allowed monitoring tables.",
        "--   - `sv_gateway`: strictly SELECT, INSERT, UPDATE on the 3 execution ledger",
        "--     tables (`broker_execution_intents`, `broker_execution_legs`,",
        "--     `broker_execution_events`) + `sv_compat` functions. ZERO access to",
        "--     `paper`, `learning`, `market`, `core`, `ops`, `research`, `sv_mirror`,",
        "--     or `execution.risk_audit_log`.",
        "--   - ALL 6 runtime roles: ZERO CREATE/ALTER/DROP/TRUNCATE/TRIGGER/REFERENCES.",
        "-- ============================================================================",
        "",
        "DO $$",
        "DECLARE",
        "  v_db text := current_database();",
        "  v_owner text := current_user;",
        "  v_def_owners text[] := ARRAY[current_user];",
        "  v_def_owner text;",
        "  v_role text;",
        "  v_schema text;",
        "  v_seq text;",
        "  v_cnt integer := 0;",
        "  v_is_super boolean := false;",
        "BEGIN",
        "  -- 0. Preconditions: verify all 6 W4 runtime roles, required schemas, and sv_owner membership (Card #74)",
        f"  FOREACH v_role IN ARRAY ARRAY[{all_roles_sql_arr}] LOOP",
        "    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = v_role) THEN",
        "      RAISE EXCEPTION 'grants_w4 requires role % (apply scripts/cloudsql/roles_w4.sql first)', v_role;",
        "    END IF;",
        "  END LOOP;",
        "",
        f"  FOREACH v_schema IN ARRAY ARRAY[{all_schemas_sql_arr}, 'sv_compat'] LOOP",
        "    IF NOT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = v_schema) THEN",
        "      RAISE EXCEPTION 'grants_w4 requires schema % (apply domain DDL and pg_mirror_schema.sql first)', v_schema;",
        "    END IF;",
        "  END LOOP;",
        "",
        "  -- Card #74 compatibility (SPEC §5.1 #5): if sv_owner exists, admin MUST be able to manage",
        "  -- sv_owner-owned objects & default privileges (roles_cd_74.sql grants sv_owner to CURRENT_USER).",
        "  IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'sv_owner') THEN",
        "    SELECT rolsuper INTO v_is_super FROM pg_roles WHERE rolname = v_owner;",
        "    IF NOT v_is_super AND v_owner <> 'sv_owner' AND NOT pg_has_role(v_owner, 'sv_owner', 'USAGE') THEN",
        "      RAISE EXCEPTION 'grants_w4: role sv_owner exists (Card #74) but current_user (%) lacks USAGE/INHERIT membership in sv_owner; run scripts/cloudsql/roles_cd_74.sql before grants_w4.sql', v_owner;",
        "    END IF;",
        "    IF v_owner <> 'sv_owner' THEN",
        "      v_def_owners := array_append(v_def_owners, 'sv_owner');",
        "    END IF;",
        "  END IF;",
        "",
        "  -- 1. Database-level least privilege (CONNECT only to the 5 active roles; dormant sv_worker_bg gets 0)",
        "  EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', v_db);",
        f"  FOREACH v_role IN ARRAY ARRAY[{all_roles_sql_arr}] LOOP",
        "    EXECUTE format('REVOKE ALL ON DATABASE %I FROM %I', v_db, v_role);",
        "  END LOOP;",
        f"  FOREACH v_role IN ARRAY ARRAY[{active_roles_sql_arr}] LOOP",
        "    EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', v_db, v_role);",
        "  END LOOP;",
        "",
        "  -- 2. Clean slate: revoke PUBLIC schema creation, revoke all prior grants for all 6 W4 roles,",
        "  --    and clear default privileges for BOTH current_user AND Card #74 sv_owner.",
        "  REVOKE CREATE ON SCHEMA public FROM PUBLIC;",
        "  REVOKE ALL ON SCHEMA sv_compat FROM PUBLIC;",
        f"  FOREACH v_schema IN ARRAY ARRAY[{all_schemas_sql_arr}] LOOP",
        "    EXECUTE format('REVOKE ALL ON SCHEMA %I FROM PUBLIC', v_schema);",
        "    EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM PUBLIC', v_schema);",
        "    EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM PUBLIC', v_schema);",
        "    FOREACH v_def_owner IN ARRAY v_def_owners LOOP",
        "      EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON TABLES FROM PUBLIC', v_def_owner, v_schema);",
        "      EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON SEQUENCES FROM PUBLIC', v_def_owner, v_schema);",
        "    END LOOP;",
        f"    FOREACH v_role IN ARRAY ARRAY[{all_roles_sql_arr}] LOOP",
        "      EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM %I', v_schema, v_role);",
        "      EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM %I', v_schema, v_role);",
        "      EXECUTE format('REVOKE ALL ON SCHEMA %I FROM %I', v_schema, v_role);",
        "      FOREACH v_def_owner IN ARRAY v_def_owners LOOP",
        "        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON TABLES FROM %I', v_def_owner, v_schema, v_role);",
        "        EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I REVOKE ALL ON SEQUENCES FROM %I', v_def_owner, v_schema, v_role);",
        "      END LOOP;",
        "    END LOOP;",
        "  END LOOP;",
        "",
        "  -- 3. sv_compat: strictly USAGE + EXECUTE on compatibility functions for active roles (zero CREATE; dormant sv_worker_bg revoked)",
        f"  FOREACH v_role IN ARRAY ARRAY[{all_roles_sql_arr}] LOOP",
        "    EXECUTE format('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA sv_compat FROM %I', v_role);",
        "    EXECUTE format('REVOKE ALL ON SCHEMA sv_compat FROM %I', v_role);",
        "  END LOOP;",
        f"  FOREACH v_role IN ARRAY ARRAY[{active_roles_sql_arr}] LOOP",
        "    EXECUTE format('GRANT USAGE ON SCHEMA sv_compat TO %I', v_role);",
        "    EXECUTE format('GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA sv_compat TO %I', v_role);",
        "  END LOOP;",
        "",
    ]

    # 4. Per-role schema USAGE + explicit per-table GRANTs + explicit per-sequence GRANTs
    for rname in MANAGED_ROLE_NAMES:
        rmeta = matrix["roles"][rname]
        r_ident = _q_ident(rname)
        schemas = rmeta["schemas"]
        lines.append(
            f"  -- --------------------------------------------------------------------------"
        )
        lines.append(
            f"  -- Role: {r_ident} (schemas={rmeta['summary']['schema_count']}, "
            f"objects={rmeta['summary']['total_objects']}, "
            f"write_tables={rmeta['summary']['write_tables']}, "
            f"sequences={rmeta['summary']['identity_sequences']})"
        )
        lines.append(
            f"  -- --------------------------------------------------------------------------"
        )
        for schema in sorted(schemas.keys()):
            s_ident = _q_ident(schema)
            lines.append(f"  GRANT USAGE ON SCHEMA {s_ident} TO {r_ident};")
            for tbl in sorted(schemas[schema].keys()):
                t_ident = _q_ident(tbl)
                privs_str = ", ".join(schemas[schema][tbl]["privileges"])
                # Conditional tables (e.g. sv_mirror.applied_sql_v1 created on first apply_formal_sql.py run,
                # or execution.live_* tables introduced by PR #993) guard with to_regclass(...) IS NOT NULL
                # so grants_w4.sql applies cleanly before AND immediately grants once DDL lands.
                if schemas[schema][tbl].get("conditional_if_exists") or (
                    schema == "sv_mirror" and tbl == "applied_sql_v1"
                ):
                    lines.append(
                        f"  IF to_regclass('{s_ident}.{t_ident}') IS NOT NULL THEN"
                    )
                    lines.append(
                        f"    GRANT {privs_str} ON TABLE {s_ident}.{t_ident} TO {r_ident};"
                    )
                    lines.append("  END IF;")
                else:
                    lines.append(
                        f"  GRANT {privs_str} ON TABLE {s_ident}.{t_ident} TO {r_ident};"
                    )
        # Explicit per-column identity sequences ONLY for tables where role has INSERT
        for seq in rmeta["sequences"]:
            s_ident = _q_ident(seq["schema"])
            t_ident = _q_ident(seq["table"])
            c_ident = _q_ident(seq["column"])
            lines.append(
                f"  v_seq := pg_get_serial_sequence('{s_ident}.{t_ident}', '{c_ident}');"
            )
            lines.append(
                f"  IF v_seq IS NOT NULL THEN EXECUTE format('GRANT USAGE, SELECT ON SEQUENCE %s TO {r_ident}', v_seq); END IF;"
            )
        lines.append("")

    # 5. Fail-closed runtime security assertions inside the same transaction
    lines.extend(
        [
            "  -- 5. Fail-closed security invariants (abort transaction if any invariant is violated)",
            "  -- 5a. Runtime roles MUST own 0 schemas and 0 tables/views",
            "  SELECT count(*) INTO v_cnt",
            "    FROM pg_namespace n",
            "    JOIN pg_roles r ON r.oid = n.nspowner",
            f"   WHERE r.rolname = ANY(ARRAY[{all_roles_sql_arr}]);",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): runtime role owns % schema(s)', v_cnt;",
            "  END IF;",
            "",
            "  SELECT count(*) INTO v_cnt",
            "    FROM pg_class c",
            "    JOIN pg_roles r ON r.oid = c.relowner",
            f"   WHERE r.rolname = ANY(ARRAY[{all_roles_sql_arr}])",
            "     AND c.relkind IN ('r', 'p', 'v', 'm');",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): runtime role owns % table/view(s)', v_cnt;",
            "  END IF;",
            "",
            "  -- 5b. Runtime roles MUST have 0 CREATE privileges on any schema",
            "  SELECT count(*) INTO v_cnt",
            "    FROM pg_namespace n",
            f"    CROSS JOIN unnest(ARRAY[{all_roles_sql_arr}]) AS r(rolname)",
            f"   WHERE n.nspname = ANY(ARRAY[{all_schemas_sql_arr}, 'sv_compat', 'public'])",
            "     AND has_schema_privilege(r.rolname, n.nspname, 'CREATE');",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): runtime role holds CREATE on % schema(s)', v_cnt;",
            "  END IF;",
            "",
            "  -- 5c. sv_readonly MUST hold 0 INSERT/UPDATE/DELETE/TRUNCATE privileges on any table",
            "  SELECT count(*) INTO v_cnt",
            "    FROM information_schema.role_table_grants",
            "   WHERE grantee = 'sv_readonly'",
            "     AND privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'TRIGGER', 'REFERENCES');",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): sv_readonly holds % write/DDL privilege(s)', v_cnt;",
            "  END IF;",
            "",
            "  -- 5d. sv_gateway MUST hold 0 privileges outside execution.broker_execution_{intents,legs,events}",
            "  SELECT count(*) INTO v_cnt",
            "    FROM information_schema.role_table_grants",
            "   WHERE grantee = 'sv_gateway'",
            "     AND NOT (",
            "       table_schema = 'execution'",
            "       AND table_name IN ('broker_execution_intents', 'broker_execution_legs', 'broker_execution_events')",
            "       AND privilege_type IN ('SELECT', 'INSERT', 'UPDATE')",
            "     );",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): sv_gateway holds % forbidden table privilege(s)', v_cnt;",
            "  END IF;",
            "",
            "  -- 5e. ZERO runtime roles may hold TRUNCATE, TRIGGER, or REFERENCES on any table",
            "  SELECT count(*) INTO v_cnt",
            "    FROM information_schema.role_table_grants",
            f"   WHERE grantee = ANY(ARRAY[{all_roles_sql_arr}])",
            "     AND privilege_type IN ('TRUNCATE', 'TRIGGER', 'REFERENCES');",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): runtime role holds % TRUNCATE/TRIGGER/REFERENCES privilege(s)', v_cnt;",
            "  END IF;",
            "",
            "  -- 5f. Dormant sv_worker_bg MUST stay NOLOGIN, CONNECTION LIMIT 0, and hold 0 table privileges (SPEC §5.1 #1)",
            "  SELECT count(*) INTO v_cnt",
            "    FROM pg_roles",
            "   WHERE rolname = 'sv_worker_bg' AND (rolcanlogin OR rolconnlimit <> 0);",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): dormant sv_worker_bg must be NOLOGIN with CONNECTION LIMIT 0';",
            "  END IF;",
            "  SELECT count(*) INTO v_cnt",
            "    FROM information_schema.role_table_grants",
            "   WHERE grantee = 'sv_worker_bg';",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): dormant sv_worker_bg holds % unexpected table privilege(s)', v_cnt;",
            "  END IF;",
            "",
            "  -- 5g. ZERO residual default table/sequence privileges for PUBLIC or any W4 role (incl. sv_owner, SPEC §5.1 #5)",
            "  SELECT count(*) INTO v_cnt",
            "    FROM pg_default_acl d",
            "    JOIN pg_namespace n ON n.oid = d.defaclnamespace",
            "    CROSS JOIN LATERAL aclexplode(d.defaclacl) AS acl",
            f"   WHERE n.nspname = ANY(ARRAY[{all_schemas_sql_arr}])",
            "     AND d.defaclobjtype IN ('r', 'S')",
            "     AND (",
            "       acl.grantee = 0",
            f"       OR pg_get_userbyid(acl.grantee) = ANY(ARRAY[{all_roles_sql_arr}])",
            "     );",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): % residual default table/sequence privilege(s) found in pg_default_acl (check sv_owner/admin)', v_cnt;",
            "  END IF;",
            "",
            "  -- 5h. ZERO runtime roles may hold grantable table privileges (is_grantable = 'YES')",
            "  SELECT count(*) INTO v_cnt",
            "    FROM information_schema.role_table_grants",
            f"   WHERE grantee = ANY(ARRAY[{all_roles_sql_arr}])",
            "     AND is_grantable = 'YES';",
            "  IF v_cnt > 0 THEN",
            "    RAISE EXCEPTION 'SECURITY VIOLATION (W4): runtime role holds % grantable (is_grantable=YES) privilege(s)', v_cnt;",
            "  END IF;",
            "END",
            "$$;",
            "",
            "-- 6. Explicit search_path hardening (no implicit public write path; sv_compat available)",
            "ALTER ROLE sv_trade SET search_path = sv_compat, pg_catalog;",
            "ALTER ROLE sv_worker_bg SET search_path = sv_compat, pg_catalog;",
            "ALTER ROLE sv_controller SET search_path = sv_compat, pg_catalog;",
            "ALTER ROLE sv_readonly SET search_path = sv_compat, pg_catalog;",
            "ALTER ROLE sv_gateway SET search_path = execution, sv_compat, pg_catalog;",
            "ALTER ROLE sv_m1c_ops SET search_path = sv_compat, pg_catalog;",
            "",
        ]
    )
    return "\n".join(lines)


def render_login_roles_w4_template_sql(matrix: dict[str, Any]) -> str:
    """Render per-LOGIN-role timeout, read-only, search_path & CONNECTION LIMIT template (SPEC §5.1 #3)."""
    lines: list[str] = [
        "-- ============================================================================",
        "-- Card #990 (W4, SPEC §5.1 #3): Per-Authenticated-LOGIN-Role Limits & GUCs",
        f"-- Source SPEC: {SPEC_REF}",
        f"-- Inventory SHA-256: {matrix['inventory_sha256']}",
        "-- GENERATED BY scripts/cloudsql/build_w4_grants.py — DO NOT HAND-EDIT!",
        "--",
        "-- WHY THIS FILE EXISTS (PG16 Behavior — Verified Live in CR r1 #8):",
        "--   PostgreSQL enforces `rolconnlimit` and applies `ALTER ROLE ... SET` GUC",
        "--   values (`statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`,",
        "--   `default_transaction_read_only`, `search_path`) ONLY on the authenticated LOGIN",
        "--   role at session startup — NEVER on a NOLOGIN group role entered via `SET ROLE`.",
        "--",
        "-- EXECUTION POLICY:",
        "--   - Preferred automated path (zero manual copy-paste, secret-redacted):",
        "--       python3 scripts/cloudsql/apply_formal_sql.py configure-w4-logins \\",
        "--         --formal-target --formal-instance stockvision-pg-formal \\",
        "--         --formal-db stockvision --formal-proxy-port <PORT> --execute",
        "--   - Manual psql template path (supply login names via `-v <var>=<login>` at runtime;",
        "--     ZERO GCP project IDs, SA emails, or passwords are committed to this file):",
        "--       psql -v ON_ERROR_STOP=1 \\",
        "--         -v trade_login=sv_trade \\",
        "--         -v readonly_login=sv_readonly \\",
        "--         -v controller_login=<controller-iam-login> \\",
        "--         -v pipeline_login=<pipeline-iam-login> \\",
        "--         -v gateway_login=<gateway-iam-login> \\",
        "--         -v m1c_ops_login=<m1c-ops-login> \\",
        "--         -f scripts/cloudsql/login_roles_w4_template.sql",
        "--   - Canonical rollout order (SPEC §5.1 #4):",
        "--       SHOW max_connections -> roles_w4.sql -> roles_cd_74.sql -> grants_w4.sql -> THIS FILE.",
        "--   - `sv_worker_bg` is DORMANT (SPEC §5.1 #1): DO NOT create or bind any login to `sv_worker_bg`.",
        "--   - Card #74 CD logins (`sv_cd_migrate` cap=2, `sv_cd_check` cap=2 read-only) are configured",
        "--     separately by Card #74 after `roles_cd_74.sql`.",
        "-- ============================================================================",
        "",
        "BEGIN;",
        "",
    ]

    for prof in LOGIN_ROLE_PROFILES:
        var = prof["placeholder_var"]
        grp = _q_ident(prof["group_role"])
        conn_limit = int(prof["connection_limit"])
        stmt_to = prof["statement_timeout"]
        lock_to = prof["lock_timeout"]
        idle_to = prof["idle_in_transaction_session_timeout"]
        ro = prof["default_transaction_read_only"]
        sp = prof["search_path"]
        lines.extend(
            [
                f"-- Profile: {prof['profile']} (group={grp}, auth_mode={prof['auth_mode']}, cap={conn_limit})",
                f"-- {prof['notes']}",
                f"-- Skip GRANT if the login role IS the group role itself (e.g. direct Hyperdrive login as {grp}):",
                # psql never substitutes :'var' inside $$...$$, so hand the name over through a transaction-local setting
                f"SELECT set_config('sv_w4.login', :'{var}', true) AS w4_login_set \\gset",
                "DO $$",
                "DECLARE",
                "  v_login text := current_setting('sv_w4.login');",
                f"  v_group text := '{grp}';",
                "  v_can_login boolean;",
                "BEGIN",
                "  SELECT rolcanlogin INTO v_can_login FROM pg_roles WHERE rolname = v_login;",
                "  IF v_can_login IS NULL THEN",
                "    RAISE EXCEPTION 'W4 login profile %: login role does not exist', v_group;",
                "  END IF;",
                "  IF NOT v_can_login THEN",
                "    RAISE EXCEPTION 'W4 login profile %: login role has rolcanlogin=false', v_group;",
                "  END IF;",
                "  IF v_login <> v_group THEN",
                "    EXECUTE format('GRANT %I TO %I', v_group, v_login);",
                "  END IF;",
                "END",
                "$$;",
                f'ALTER ROLE :"{var}" NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT {conn_limit};',
                f"ALTER ROLE :\"{var}\" SET statement_timeout = '{stmt_to}';",
                f"ALTER ROLE :\"{var}\" SET lock_timeout = '{lock_to}';",
                f"ALTER ROLE :\"{var}\" SET idle_in_transaction_session_timeout = '{idle_to}';",
                f'ALTER ROLE :"{var}" SET default_transaction_read_only = {ro};',
                f'ALTER ROLE :"{var}" SET search_path = {sp};',
                "",
            ]
        )

    lines.extend(
        [
            "-- Fail-closed cap check: controller + pipeline IAM logins MUST NOT exceed sv_controller cap (40)",
            "SELECT set_config('sv_w4.controller', :'controller_login', true) AS w4_login_set \\gset",
            "SELECT set_config('sv_w4.pipeline', :'pipeline_login', true) AS w4_login_set \\gset",
            "SELECT set_config('sv_w4.readonly', :'readonly_login', true) AS w4_login_set \\gset",
            "DO $$",
            "DECLARE",
            "  v_ctrl_sum integer;",
            "  v_ro_cfg text[];",
            "BEGIN",
            "  SELECT COALESCE(SUM(rolconnlimit), 0) INTO v_ctrl_sum",
            "    FROM pg_roles",
            "   WHERE rolname IN (current_setting('sv_w4.controller'), current_setting('sv_w4.pipeline'));",
            "  IF v_ctrl_sum > 40 THEN",
            "    RAISE EXCEPTION 'W4 LOGIN BUDGET VIOLATION: controller + pipeline connection limits (%) > 40', v_ctrl_sum;",
            "  END IF;",
            "  SELECT rolconfig INTO v_ro_cfg FROM pg_roles WHERE rolname = current_setting('sv_w4.readonly');",
            "  IF NOT ('default_transaction_read_only=on' = ANY(COALESCE(v_ro_cfg, ARRAY[]::text[]))) THEN",
            "    RAISE EXCEPTION 'W4 LOGIN SECURITY VIOLATION: readonly_login missing default_transaction_read_only=on';",
            "  END IF;",
            "END",
            "$$;",
            "",
            "COMMIT;",
            "",
            "-- Readback query (run after COMMIT; never paste real SA emails into public tickets):",
            "-- SELECT rolname, rolcanlogin, rolconnlimit, rolconfig",
            "--   FROM pg_roles",
            "--  WHERE rolname IN (:'trade_login', :'readonly_login', :'controller_login', :'pipeline_login', :'gateway_login', :'m1c_ops_login')",
            "--  ORDER BY rolname;",
            "",
        ]
    )
    return "\n".join(lines)


def build_connection_budget() -> dict[str, Any]:
    """Compute exact connection budget across all runtime, CD (#74), and M1-c roles."""
    all_entries: list[dict[str, Any]] = []
    for spec in MANAGED_ROLE_SPECS:
        all_entries.append(
            {
                "role": spec["role"],
                "managed_by": spec["managed_by"],
                "category": spec["category"],
                "status": spec.get("status", "active"),
                "connection_limit": spec["connection_limit"],
                "pct_of_db_max": round(spec["connection_limit"] / DB_MAX_CONNECTIONS * 100.0, 2),
                "statement_timeout": spec["statement_timeout"],
                "lock_timeout": spec["lock_timeout"],
                "idle_in_transaction_session_timeout": spec["idle_in_transaction_session_timeout"],
                "default_transaction_read_only": spec["default_transaction_read_only"],
                "callers": spec["callers"],
                "sizing_rationale": spec["sizing_rationale"],
            }
        )
    for spec in RESERVED_NON_W4_ROLE_BUDGETS:
        all_entries.append(
            {
                "role": spec["role"],
                "managed_by": spec["managed_by"],
                "category": spec["category"],
                "status": "reserved",
                "connection_limit": spec["connection_limit"],
                "pct_of_db_max": round(spec["connection_limit"] / DB_MAX_CONNECTIONS * 100.0, 2),
                "statement_timeout": None,
                "lock_timeout": None,
                "idle_in_transaction_session_timeout": None,
                "default_transaction_read_only": None,
                "callers": spec["callers"],
                "sizing_rationale": spec["sizing_rationale"],
            }
        )

    total_all = sum(e["connection_limit"] for e in all_entries)
    total_w4_managed = sum(e["connection_limit"] for e in all_entries if e["managed_by"] == "card-990")
    total_runtime_apps = sum(
        e["connection_limit"]
        for e in all_entries
        if e["category"] in ("runtime_app", "runtime_readonly", "runtime_execution")
    )
    total_cd_reserved = sum(e["connection_limit"] for e in all_entries if e["managed_by"] == "card-74")
    total_admin_reserved = sum(e["connection_limit"] for e in all_entries if e["category"] == "admin_reserve")

    ratio_db_max = total_all / DB_MAX_CONNECTIONS
    ratio_effective = total_all / EFFECTIVE_USABLE_MAX_CONNECTIONS
    max_allowed_at_ceiling = int(DB_MAX_CONNECTIONS * BUDGET_CEILING_RATIO)

    return {
        "schema_version": SCHEMA_VERSION_BUDGET,
        "spec_ref": SPEC_REF,
        "instance": {
            "engine": "Cloud SQL for PostgreSQL 16 Enterprise",
            "region": "asia-east1",
            "tier": DB_TIER,
            "vcpu": DB_VCPU,
            "memory_mib": DB_MEMORY_MIB,
            "db_max_connections": DB_MAX_CONNECTIONS,
            "max_connections_formula": (
                "Cloud SQL for PostgreSQL memory-tiered default: "
                "<1.8 GiB => 25, 1.8-3.7 GiB => 50, 3.75 GiB => 100, "
                "7.5-8 GiB (db-custom-2-8192 = 8,192 MiB) => 200, "
                "15-16 GiB => 400, 30-32 GiB => 500."
            ),
            "cloudsql_system_reserved_connections": CLOUDSQL_SYSTEM_RESERVED_CONNECTIONS,
            "effective_usable_max_connections": EFFECTIVE_USABLE_MAX_CONNECTIONS,
        },
        "policy": {
            "ceiling_ratio": BUDGET_CEILING_RATIO,
            "ceiling_pct": round(BUDGET_CEILING_RATIO * 100.0, 2),
            "max_allowed_connections_strict_lt": max_allowed_at_ceiling,
        },
        "totals": {
            "runtime_app_roles_connections": total_runtime_apps,
            "w4_managed_roles_connections": total_w4_managed,
            "card_74_cd_reserved_connections": total_cd_reserved,
            "admin_emergency_reserved_connections": total_admin_reserved,
            "total_budgeted_connections": total_all,
            "ratio_of_db_max_connections": round(ratio_db_max, 6),
            "pct_of_db_max_connections": round(ratio_db_max * 100.0, 2),
            "ratio_of_effective_usable_connections": round(ratio_effective, 6),
            "pct_of_effective_usable_connections": round(ratio_effective * 100.0, 2),
            "headroom_below_70pct_ceiling": max_allowed_at_ceiling - total_all,
            "headroom_below_db_max_connections": DB_MAX_CONNECTIONS - total_all,
            "passes_70pct_ceiling": (ratio_db_max < BUDGET_CEILING_RATIO)
            and (ratio_effective < BUDGET_CEILING_RATIO),
        },
        "cloud_run_jobs": list(CLOUD_RUN_JOBS),
        "login_role_profiles": list(LOGIN_ROLE_PROFILES),
        "roles": all_entries,
    }


def render_connection_budget_md(budget: dict[str, Any], matrix: dict[str, Any]) -> str:
    """Render human-readable scripts/cloudsql/w4_connection_budget.md."""
    inst = budget["instance"]
    tot = budget["totals"]
    lines: list[str] = [
        "# StockVision Cloud SQL W4 Connection Budget & Role Privilege Summary (Card #990)",
        "",
        f"- **SPEC**: `{SPEC_REF}` + Card #74 §4 (`sv_owner` + 2 CD logins)",
        f"- **Instance Tier**: `{inst['tier']}` ({inst['vcpu']} vCPU / {inst['memory_mib']} MiB RAM, Cloud SQL PostgreSQL 16 Enterprise, `asia-east1`)",
        f"- **Inventory Source**: `scripts/cloudsql/all_sql_inventory.json` (`{matrix['inventory_statement_count']}` statements, SHA-256 `{matrix['inventory_sha256'][:16]}...`)",
        "",
        "## 1. Cloud SQL `db-custom-2-8192` `max_connections` Formula",
        "",
        "Google Cloud SQL for PostgreSQL derives default `max_connections` from instance memory:",
        "",
        "| Memory Tier | Default `max_connections` |",
        "|---|---:|",
        "| `< 1.8 GiB` | 25 |",
        "| `1.8–3.7 GiB` | 50 |",
        "| `3.75 GiB` (`db-custom-1-3840`) | 100 |",
        "| **`7.5–8 GiB` (`db-custom-2-8192`, 8,192 MiB)** | **200** |",
        "| `15–16 GiB` | 400 |",
        "| `30–32 GiB` | 500 |",
        "",
        f"- **Nominal `db_max_connections`**: `{inst['db_max_connections']}`",
        f"- **Cloud SQL System / Superuser Reserve**: `{inst['cloudsql_system_reserved_connections']}` (`superuser_reserved_connections=3` + `cloudsqladmin`/`cloudsqlagent`/`cloudsqlreplica` internal slots)",
        f"- **Effective Usable Non-System Pool**: `{inst['effective_usable_max_connections']}`",
        f"- **W4 Hard Ceiling (`< 70%`)**: `< {int(inst['db_max_connections'] * 0.70)}` of nominal `max_connections` (and `< {int(inst['effective_usable_max_connections'] * 0.70)}` of effective usable pool)",
        "",
        "## 2. Per-Role `CONNECTION LIMIT` Allocation",
        "",
        "| Role | Owner / Managed By | Category | `CONNECTION LIMIT` | % of 200 | `statement_timeout` | `lock_timeout` | Callers & Sizing Rationale |",
        "|---|---|---|---:|---:|---|---|---|",
    ]
    for entry in budget["roles"]:
        st = f"`{entry['statement_timeout']}`" if entry["statement_timeout"] else "-"
        lt = f"`{entry['lock_timeout']}`" if entry["lock_timeout"] else "-"
        callers = "; ".join(entry["callers"])
        lines.append(
            f"| `{entry['role']}` | `{entry['managed_by']}` | `{entry['category']}` | "
            f"**{entry['connection_limit']}** | {entry['pct_of_db_max']:.2f}% | {st} | {lt} | "
            f"{callers} — {entry['sizing_rationale']} |"
        )

    lines.extend(
        [
            "",
            "### Budget Proof (`sum < 70% * db_max_connections`)",
            "",
            "```text",
            f"Runtime app roles (sv_trade=40 [unified Worker] + sv_worker_bg=0 [dormant] + sv_controller=40 + sv_readonly=5 + sv_gateway=4) = {tot['runtime_app_roles_connections']}",
            f"+ M1-c ops tools (sv_m1c_ops)                                                                                                  = {tot['w4_managed_roles_connections'] - tot['runtime_app_roles_connections']}",
            f"+ Card #74 CD roles (sv_cd_migrate=2 + sv_cd_check=2; sv_owner is NOLOGIN=0)                                                   = {tot['card_74_cd_reserved_connections']}",
            f"+ Admin emergency reserve (M1-c DDL/break-glass)                                                                               = {tot['admin_emergency_reserved_connections']}",
            f"-------------------------------------------------------------------------------------------------------------------------------",
            f"TOTAL BUDGETED CONNECTIONS                                                                                                     = {tot['total_budgeted_connections']}",
            f"Ratio vs db_max_connections (200)          = {tot['total_budgeted_connections']} / 200 = {tot['pct_of_db_max_connections']:.2f}%  (< 70.00% PASS; {tot['headroom_below_70pct_ceiling']} conns below 70% ceiling)",
            f"Ratio vs effective usable pool (185)       = {tot['total_budgeted_connections']} / 185 = {tot['pct_of_effective_usable_connections']:.2f}%  (< 70.00% PASS)",
            "```",
            "",
            "## 3. Cloud Run Jobs Mapping (`sv_controller` = 40 Connections)",
            "",
            "All 10 Cloud Run Jobs use `psycopg_pool` capped at `max_size <= 4` per process (SPEC §2.1 & §2.5 #6) and are staggered across schedules in `infra/gcp-scheduler-jobs.json` (at most 4 jobs overlap concurrently = 16 connections + `ml-controller` max 5 instances = 20 connections -> 36, limit 40). Modal (`ml-service`) receives **0 DB connections** (SPEC §2: controller assembles payload/GCS).",
            "",
            "| # | Cloud Run Job | Entrypoint | PG Role | Pool Cap / Proc | Peak Window |",
            "|---:|---|---|---|---:|---|",
        ]
    )
    for idx, job in enumerate(budget["cloud_run_jobs"], 1):
        lines.append(
            f"| {idx} | `{job['job_name']}` | `{job['entrypoint']}` | `{job['pg_role']}` | {job['pool_max_per_process']} | `{job['peak_overlap_group']}` |"
        )

    lines.extend(
        [
            "",
            "## 4. Per-Role Inventory-Derived Grant Summary",
            "",
            "| Role | Allowed Schemas | Denied Schemas | Total Objects | Write Tables | Read-Only Objects | Identity Sequences |",
            "|---|---|---|---:|---:|---:|---:|",
        ]
    )
    for rname in MANAGED_ROLE_NAMES:
        rm = matrix["roles"][rname]
        s = rm["summary"]
        allowed = ", ".join(f"`{x}`" for x in rm["allowed_schemas"]) or "*(none)*"
        denied = ", ".join(f"`{x}`" for x in rm["denied_schemas"]) or "*(none)*"
        lines.append(
            f"| `{rname}` | {allowed} | {denied} | {s['total_objects']} | {s['write_tables']} | {s['read_only_objects']} | {s['identity_sequences']} |"
        )

    lines.extend(
        [
            "",
            "### Execution Gateway (`sv_gateway`) Isolation Verification",
            "",
            f"- Inspected all **{matrix['execution_gateway_audit']['packaged_python_files_count']}** Python files copied into `Dockerfile.execution-gateway`.",
            "- Allowed tables: strictly `execution.broker_execution_intents`, `execution.broker_execution_legs`, `execution.broker_execution_events` (`SELECT, INSERT, UPDATE` only — **0 `DELETE`**).",
            "- `paper` schema tables accessed directly by gateway: **0** (gateway receives paper-derived intent via HMAC-signed HTTP packet and never queries or mutates `paper` tables).",
            "- Denied schemas: `paper`, `learning`, `market`, `core`, `ops`, `research`, `sv_mirror` (plus `execution.risk_audit_log`, `execution.execution_retention_releases_v1`, `execution.data_domain_cutover_probe_canary`).",
            "",
            "### Per-Authenticated-LOGIN-Role Settings (SPEC §5.1 #3)",
            "",
            "PostgreSQL applies `CONNECTION LIMIT`, `statement_timeout`, `lock_timeout`, `idle_in_transaction_session_timeout`, `default_transaction_read_only`, and `search_path` ONLY on the authenticated `LOGIN` role at session start (NOT via `SET ROLE`). M1-c applies these via `apply_formal_sql.py configure-w4-logins` (or `scripts/cloudsql/login_roles_w4_template.sql`):",
            "",
            "| Login Profile | Group Role | Auth Mode | `CONNECTION LIMIT` | `statement_timeout` | `lock_timeout` | `idle_in_tx_timeout` | `read_only` | `search_path` |",
            "|---|---|---|---:|---|---|---|---|---|",
            *[
                f"| `{p['profile']}` | `{p['group_role']}` | `{p['auth_mode']}` | **{p['connection_limit']}** | `{p['statement_timeout']}` | `{p['lock_timeout']}` | `{p['idle_in_transaction_session_timeout']}` | `{p['default_transaction_read_only']}` | `{p['search_path']}` |"
                for p in LOGIN_ROLE_PROFILES
            ],
            "",
            "### Production Rollout Boundary (SPEC §5.1 #4)",
            "",
            "- **Canonical formal rollout order**: `SHOW max_connections` → `roles_w4.sql` → Card #74 `roles_cd_74.sql` → `grants_w4.sql` → `apply_formal_sql.py configure-w4-logins` (or `login_roles_w4_template.sql`).",
            "- **Stage 1 block after W4**: once `grants_w4.sql` is applied, both `apply_formal_sql.py` and `grants_stage1.sql` refuse to re-run `grants_stage1.sql`.",
            "- **Worker single Hyperdrive binding (SPEC §5.1 #1)**: `sv_trade` holds the union of foreground + background Worker privileges (`CONNECTION LIMIT 40`); `sv_worker_bg` stays dormant (`NOLOGIN`, `CONNECTION LIMIT 0`, 0 grants).",
            "- AGY delivers generated SQL, matrix JSON, connection budget, formal-tool W4 integration, and local PG16 live allow/deny + login-GUC + connection-limit test verification only.",
            "- Formal Cloud SQL execution is performed exclusively by M1-c after explicit Wei go.",
            "",
        ]
    )
    return "\n".join(lines)


def validate_sql_policy(
    grants_sql: str,
    roles_sql: str,
    login_template_sql: str | None = None,
) -> list[str]:
    """Fail-closed static policy & secret hygiene checker on generated W4 SQL."""
    errors: list[str] = []

    if _FORBIDDEN_ALL_TABLES_WRITE_RE.search(grants_sql):
        errors.append("POLICY_VIOLATION: forbidden whole-schema `ON ALL TABLES IN SCHEMA` write grant detected")
    if _FORBIDDEN_ALL_SEQS_RE.search(grants_sql):
        errors.append("POLICY_VIOLATION: forbidden whole-schema `ON ALL SEQUENCES IN SCHEMA` grant detected")
    if _FORBIDDEN_DEFAULT_PRIV_WRITE_RE.search(grants_sql):
        errors.append("POLICY_VIOLATION: forbidden `ALTER DEFAULT PRIVILEGES ... GRANT` write grant detected")
    if re.search(r"\bWITH\s+GRANT\s+OPTION\b", grants_sql, re.IGNORECASE):
        errors.append("POLICY_VIOLATION: forbidden `WITH GRANT OPTION` detected in grants_w4.sql")

    for required_needle, label in (
        ("REVOKE ALL ON ALL TABLES IN SCHEMA %I FROM PUBLIC", "missing PUBLIC table revoke"),
        ("REVOKE ALL ON ALL SEQUENCES IN SCHEMA %I FROM PUBLIC", "missing PUBLIC sequence revoke"),
        ("REVOKE ALL ON TABLES FROM %I", "missing default-privilege table revoke"),
        ("REVOKE ALL ON SEQUENCES FROM %I", "missing default-privilege sequence revoke"),
        ("sv_owner", "missing Card #74 sv_owner default-privilege handling"),
        ("SECURITY VIOLATION (W4): sv_gateway", "missing sv_gateway fail-closed security assertion"),
        ("SECURITY VIOLATION (W4): dormant sv_worker_bg", "missing dormant sv_worker_bg fail-closed assertion"),
        ("pg_default_acl", "missing pg_default_acl fail-closed verification"),
    ):
        if required_needle not in grants_sql:
            errors.append(f"POLICY_VIOLATION: grants_w4.sql {label} ({required_needle!r})")

    # Check every non-comment GRANT line in grants_sql
    for lineno, raw in enumerate(grants_sql.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("--"):
            continue
        if re.match(r"^(?:EXECUTE\s+format\(')?GRANT\b", line, re.IGNORECASE):
            if _FORBIDDEN_RUNTIME_DDL_GRANT_RE.search(line):
                errors.append(f"POLICY_VIOLATION: forbidden DDL/TRUNCATE/TRIGGER/REFERENCES grant at line {lineno}: {line}")
            if re.search(r"\bTO\s+sv_worker_bg\b", line, re.IGNORECASE):
                errors.append(f"POLICY_VIOLATION: dormant sv_worker_bg received grant at line {lineno}: {line}")
            if re.search(r"\bTO\s+sv_readonly\b", line, re.IGNORECASE):
                if re.search(r"\b(INSERT|UPDATE|DELETE|TRUNCATE|CREATE|ALL)\b", line, re.IGNORECASE):
                    errors.append(f"POLICY_VIOLATION: sv_readonly write grant at line {lineno}: {line}")
            if re.search(r"\bTO\s+sv_gateway\b", line, re.IGNORECASE):
                # Allow CONNECT, sv_compat USAGE/EXECUTE, execution USAGE, exact 3 broker_execution tables,
                # or explicit per-table sequence grant derived via pg_get_serial_sequence on those 3 tables
                allowed_gw = (
                    "ON DATABASE" in line
                    or "ON SCHEMA sv_compat" in line
                    or "ON ALL FUNCTIONS IN SCHEMA sv_compat" in line
                    or "ON SCHEMA execution" in line
                    or "ON SEQUENCE %s TO sv_gateway" in line
                    or any(
                        f"ON TABLE execution.{t} " in line
                        for t in (
                            "broker_execution_intents",
                            "broker_execution_legs",
                            "broker_execution_events",
                        )
                    )
                )
                if not allowed_gw or re.search(r"\bDELETE\b", line, re.IGNORECASE):
                    errors.append(f"POLICY_VIOLATION: sv_gateway forbidden grant at line {lineno}: {line}")

            if re.search(r"\bTO\s+sv_m1c_ops\b", line, re.IGNORECASE):
                if re.search(r"\bON\s+TABLE\s+execution\.", line, re.IGNORECASE):
                    if re.search(r"\b(INSERT|UPDATE|DELETE|TRUNCATE|CREATE|ALL)\b", line, re.IGNORECASE):
                        errors.append(f"POLICY_VIOLATION: sv_m1c_ops write grant on execution at line {lineno}: {line}")
                    if any(
                        f"ON TABLE execution.{bad} " in line
                        for bad in (
                            "broker_execution_intents",
                            "broker_execution_legs",
                            "broker_execution_events",
                            "risk_audit_log",
                        )
                    ):
                        errors.append(f"POLICY_VIOLATION: sv_m1c_ops forbidden execution table grant at line {lineno}: {line}")

    # Verify all 11 tools/live R4 read-only tables are granted SELECT to sv_m1c_ops (and strictly SELECT-only for R4-only tables)
    for schema, tbl in TOOLS_LIVE_READONLY_TABLES:
        sel_pat = re.compile(
            rf"^\s*GRANT\s+SELECT(?:,\s*(?:INSERT|UPDATE|DELETE))*\s+ON\s+TABLE\s+{re.escape(schema)}\.{re.escape(tbl)}\s+TO\s+sv_m1c_ops;\s*$",
            re.MULTILINE,
        )
        if not sel_pat.search(grants_sql):
            errors.append(
                f"POLICY_VIOLATION: grants_w4.sql missing sv_m1c_ops SELECT grant for tools/live R4 table {schema}.{tbl}"
            )
        if (schema, tbl) in TOOLS_LIVE_READONLY_STRICT_SELECT_TABLES:
            strict_pat = re.compile(
                rf"^\s*GRANT\s+SELECT\s+ON\s+TABLE\s+{re.escape(schema)}\.{re.escape(tbl)}\s+TO\s+sv_m1c_ops;\s*$",
                re.MULTILINE,
            )
            if not strict_pat.search(grants_sql):
                errors.append(
                    f"POLICY_VIOLATION: grants_w4.sql sv_m1c_ops must hold strictly SELECT-only on tools/live R4 table {schema}.{tbl}"
                )

    # Check roles_sql enforces NOCREATEDB, NOCREATEROLE, NOINHERIT, non-zero timeouts, and never resets LOGIN
    for line in roles_sql.splitlines():
        if line.startswith("ALTER ROLE") and re.search(r"\b(?:NO)?LOGIN\b", line):
            errors.append(f"POLICY_VIOLATION: roles_w4.sql ALTER ROLE must not touch LOGIN state: {line}")

    for role in MANAGED_ROLE_NAMES:
        m = re.search(
            rf"ALTER ROLE {re.escape(role)} NOCREATEDB NOCREATEROLE NOINHERIT CONNECTION LIMIT (\d+);",
            roles_sql,
        )
        if not m:
            errors.append(f"POLICY_VIOLATION: roles_w4.sql missing hardened ALTER ROLE for {role}")
        for guc in ("statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout"):
            if not re.search(rf"ALTER ROLE {re.escape(role)} SET {guc} = '[1-9][0-9]*(ms|s|min)';", roles_sql):
                errors.append(f"POLICY_VIOLATION: roles_w4.sql missing non-zero {guc} for {role}")
    if "ALTER ROLE sv_readonly SET default_transaction_read_only = on;" not in roles_sql:
        errors.append("POLICY_VIOLATION: roles_w4.sql missing default_transaction_read_only = on for sv_readonly")

    if login_template_sql is not None:
        for block in re.findall(r"\$\$(.*?)\$\$", login_template_sql, re.DOTALL):
            if re.search(r":['\"]\w+['\"]", block):
                errors.append("POLICY_VIOLATION: login_roles_w4_template.sql uses a psql variable inside $$...$$ (psql never substitutes it)")
        if "default_transaction_read_only = on" not in login_template_sql:
            errors.append("POLICY_VIOLATION: login_roles_w4_template.sql missing default_transaction_read_only = on")
        for prof in LOGIN_ROLE_PROFILES:
            var = prof["placeholder_var"]
            for guc in ("statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout"):
                if not re.search(
                    rf'ALTER ROLE :"{re.escape(var)}" SET {guc} = \'[1-9][0-9]*(ms|s|min)\';',
                    login_template_sql,
                ):
                    errors.append(f"POLICY_VIOLATION: login_roles_w4_template.sql missing non-zero {guc} for {var}")

    # Secret / hygiene scan on all generated SQL files
    sql_targets: list[tuple[str, str]] = [("grants_w4.sql", grants_sql), ("roles_w4.sql", roles_sql)]
    if login_template_sql is not None:
        sql_targets.append(("login_roles_w4_template.sql", login_template_sql))
    for label, text in sql_targets:
        for pat_name, pat in _FORBIDDEN_SECRET_PATTERNS:
            if pat.search(text):
                errors.append(f"HYGIENE_VIOLATION: {label} matched forbidden pattern {pat_name}")

    return errors


def validate_connection_budget(budget: dict[str, Any], roles_sql: str | None = None) -> list[str]:
    """Enforce `< 70%` connection budget ceiling & consistency with roles_w4.sql."""
    errors: list[str] = []
    inst = budget.get("instance", {})
    db_max = int(inst.get("db_max_connections", 0))
    eff_max = int(inst.get("effective_usable_max_connections", 0))
    ceiling = float(budget.get("policy", {}).get("ceiling_ratio", BUDGET_CEILING_RATIO))
    if db_max <= 0 or eff_max <= 0:
        errors.append("BUDGET_ERROR: invalid db_max_connections or effective_usable_max_connections")
        return errors

    roles = budget.get("roles", [])
    if not roles:
        errors.append("BUDGET_ERROR: roles list is empty")
        return errors

    seen: set[str] = set()
    total = 0
    for entry in roles:
        r = entry.get("role", "")
        lim = int(entry.get("connection_limit", -1))
        is_dormant = (entry.get("status") == "dormant") or (r in DORMANT_ROLE_NAMES)
        if not r or r in seen:
            errors.append(f"BUDGET_ERROR: duplicate or empty role {r!r}")
        seen.add(r)
        if is_dormant:
            if lim != 0:
                errors.append(f"BUDGET_ERROR: dormant role {r!r} must have connection_limit=0, got {lim}")
        elif lim <= 0:
            errors.append(f"BUDGET_ERROR: role {r!r} has non-positive connection_limit={lim}")
        total += lim

    # Verify per-group LOGIN profile caps never exceed their group role cap
    group_limits = {e.get("role", ""): int(e.get("connection_limit", 0)) for e in roles}
    login_sums: dict[str, int] = {}
    for prof in budget.get("login_role_profiles", []):
        grp = str(prof.get("group_role", ""))
        plim = int(prof.get("connection_limit", 0))
        if grp in DORMANT_ROLE_NAMES:
            errors.append(f"BUDGET_ERROR: dormant role {grp!r} must not have a login profile")
        if plim <= 0:
            errors.append(f"BUDGET_ERROR: login profile {prof.get('profile')!r} has non-positive limit={plim}")
        login_sums[grp] = login_sums.get(grp, 0) + plim
    for grp, lsum in sorted(login_sums.items()):
        glim = group_limits.get(grp, 0)
        if lsum > glim:
            errors.append(
                f"BUDGET_LOGIN_OVERFLOW: login profiles for {grp!r} sum={lsum} > group limit={glim}"
            )

    reported_total = int(budget.get("totals", {}).get("total_budgeted_connections", -1))
    if reported_total != total:
        errors.append(
            f"BUDGET_ERROR: totals.total_budgeted_connections ({reported_total}) != computed sum ({total})"
        )

    if total / db_max >= ceiling:
        errors.append(
            f"BUDGET_CEILING_EXCEEDED: total_budgeted_connections={total} / db_max_connections={db_max} "
            f"({total / db_max:.4%}) >= {ceiling:.2%} hard ceiling"
        )
    if total / eff_max >= ceiling:
        errors.append(
            f"BUDGET_EFFECTIVE_CEILING_EXCEEDED: total_budgeted_connections={total} / effective_usable={eff_max} "
            f"({total / eff_max:.4%}) >= {ceiling:.2%} hard ceiling"
        )

    controller_limit = next((int(e["connection_limit"]) for e in roles if e.get("role") == "sv_controller"), 0)
    if controller_limit < SV_CONTROLLER_WORST_CASE_CONNECTIONS:
        errors.append(
            f"BUDGET_CONTROLLER_PEAK: sv_controller limit={controller_limit} < worst case "
            f"{SV_CONTROLLER_WORST_CASE_CONNECTIONS} (instances and Jobs at pool cap)"
        )

    # Verify required CD #74 reservation is present
    for cd_role in ("sv_cd_migrate", "sv_cd_check"):
        if cd_role not in seen:
            errors.append(f"BUDGET_ERROR: missing Card #74 reserved role {cd_role!r}")

    # Cross-check roles_w4.sql CONNECTION LIMITs against budget
    if roles_sql is not None:
        budget_by_role = {e["role"]: int(e["connection_limit"]) for e in roles}
        for r in MANAGED_ROLE_NAMES:
            m = re.search(rf"ALTER ROLE {re.escape(r)} .*?CONNECTION LIMIT (\d+);", roles_sql)
            if not m:
                errors.append(f"BUDGET_MISMATCH: roles_w4.sql missing CONNECTION LIMIT for {r}")
            elif int(m.group(1)) != budget_by_role.get(r):
                errors.append(
                    f"BUDGET_MISMATCH: {r} roles_w4.sql limit={m.group(1)} != budget limit={budget_by_role.get(r)}"
                )

    return errors


def generate_all_artifacts(
    *,
    repo_root: Path = REPO_ROOT,
    inventory_path: Path = INVENTORY_PATH,
) -> dict[Path, str]:
    """Generate all 6 W4 artifacts in memory and validate all policies before returning."""
    matrix = build_role_grants_matrix(repo_root=repo_root, inventory_path=inventory_path)
    roles_sql = render_roles_w4_sql(matrix)
    grants_sql = render_grants_w4_sql(matrix)
    login_template_sql = render_login_roles_w4_template_sql(matrix)
    budget = build_connection_budget()
    budget_md = render_connection_budget_md(budget, matrix)

    policy_errs = validate_sql_policy(grants_sql, roles_sql, login_template_sql=login_template_sql)
    budget_errs = validate_connection_budget(budget, roles_sql=roles_sql)
    all_errs = policy_errs + budget_errs
    if all_errs:
        raise RuntimeError("W4 generation policy validation failed:\n  - " + "\n  - ".join(all_errs))

    matrix_json = json.dumps(matrix, indent=2, sort_keys=True) + "\n"
    budget_json = json.dumps(budget, indent=2, sort_keys=True) + "\n"

    # Hygiene scan on JSON & MD outputs as well
    for label, text in (
        ("w4_role_grants_matrix.json", matrix_json),
        ("w4_connection_budget.json", budget_json),
        ("w4_connection_budget.md", budget_md),
    ):
        for pat_name, pat in _FORBIDDEN_SECRET_PATTERNS:
            if pat.search(text):
                raise RuntimeError(f"HYGIENE_VIOLATION: {label} matched forbidden pattern {pat_name}")

    base = repo_root / "scripts" / "cloudsql"
    return {
        base / "w4_role_grants_matrix.json": matrix_json,
        base / "roles_w4.sql": roles_sql,
        base / "grants_w4.sql": grants_sql,
        base / "login_roles_w4_template.sql": login_template_sql,
        base / "w4_connection_budget.json": budget_json,
        base / "w4_connection_budget.md": budget_md,
    }


def check_artifacts(*, repo_root: Path = REPO_ROOT, inventory_path: Path = INVENTORY_PATH) -> list[str]:
    """Verify all committed W4 files match fresh inventory derivation and pass all policies."""
    expected = generate_all_artifacts(repo_root=repo_root, inventory_path=inventory_path)
    diffs: list[str] = []
    for path, content in expected.items():
        if not path.is_file():
            diffs.append(f"MISSING: {path.relative_to(repo_root)}")
            continue
        actual = path.read_text(encoding="utf-8")
        if actual != content:
            diffs.append(
                f"DRIFT: {path.relative_to(repo_root)} (run `python3 scripts/cloudsql/build_w4_grants.py` to regenerate)"
            )
    # Also run policy validator directly on on-disk SQL (catches manual tampering)
    grants_path = repo_root / "scripts" / "cloudsql" / "grants_w4.sql"
    roles_path = repo_root / "scripts" / "cloudsql" / "roles_w4.sql"
    login_tpl_path = repo_root / "scripts" / "cloudsql" / "login_roles_w4_template.sql"
    budget_path = repo_root / "scripts" / "cloudsql" / "w4_connection_budget.json"
    if grants_path.is_file() and roles_path.is_file():
        diffs.extend(
            validate_sql_policy(
                grants_path.read_text("utf-8"),
                roles_path.read_text("utf-8"),
                login_template_sql=login_tpl_path.read_text("utf-8") if login_tpl_path.is_file() else None,
            )
        )
    if budget_path.is_file() and roles_path.is_file():
        diffs.extend(
            validate_connection_budget(
                json.loads(budget_path.read_text("utf-8")),
                roles_sql=roles_path.read_text("utf-8"),
            )
        )
    return diffs


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Card #990 (W4): Build or verify inventory-derived per-role PG grants & connection budget."
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify committed W4 artifacts match all_sql_inventory.json and pass all security/budget policies (exit 1 on drift).",
    )
    args = parser.parse_args(argv)

    if args.check:
        errors = check_artifacts()
        if errors:
            for err in errors:
                print(f"[W4-CHECK FAIL] {err}", file=sys.stderr)
            return 1
        budget = json.loads(OUT_BUDGET_JSON_PATH.read_text(encoding="utf-8"))
        matrix = json.loads(OUT_MATRIX_PATH.read_text(encoding="utf-8"))
        tot = budget["totals"]
        print(
            f"[W4-CHECK PASS] 6 managed roles verified against all_sql_inventory.json "
            f"({matrix['inventory_statement_count']} stmts); "
            f"budget={tot['total_budgeted_connections']}/{budget['instance']['db_max_connections']} "
            f"({tot['pct_of_db_max_connections']:.2f}% < 70%); 0 policy violations."
        )
        return 0

    artifacts = generate_all_artifacts()
    for path, content in artifacts.items():
        path.write_text(content, encoding="utf-8")
        print(f"[W4-GEN] wrote {path.relative_to(REPO_ROOT)} ({len(content.encode('utf-8'))} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
