#!/usr/bin/env python3
"""X-2 (Card #945): 7-domain writer inventory, per-domain CI ratchets, and split-owner matrix audit.

Extends S1-0 (`scan_learning_writers.py`, Card #784) across all 7 Cloud SQL migration domains
(`learning`, `market`, `ops`, `core`, `paper`, `research`, `execution`) while keeping
`learning_writer_inventory.json` and `scan_learning_writers.py` 100% untouched / byte-for-byte
unchanged (avoiding conflicts with PR #717 / #793 / #784 / #785):

  1. Per-domain static + dynamic writer inventories across all 7 scan roots (`worker/src`,
     `ml-controller`, `ml-service`, `scripts`, `tools`, `shioaji-research`, `worker/scripts`):
       - `learning` delegates directly to `scan_learning_writers.py` (`learning_writer_inventory.json`).
       - `market`, `ops`, `core`, `paper`, `research`, `execution` emit dedicated per-domain files:
         `scripts/cloudsql/<domain>_writer_inventory.json`.
       - Resolves 100% of dynamic SQL write expressions repo-wide (`dynamic_unresolved_count == 0`).
       - Classifies BOTH logical runtimes (`worker`, `monitoring_worker`, `node_runner`, `controller`,
         `ml_service`, `tools_scripts`) AND exact `d1_execution_path` where SQL actually executes
         against D1 (`worker_binding`, `controller_client`, `controller_proxy`, `modal_direct_rest`,
         `modal_direct_rest(fallback)`, `worker_gateway`, `node_runner`, `tools_only`).
  2. Per-domain CI ratchets (`--domain <name> --check` / `--all-domains --check`):
       - Full committed-vs-live inventory equality comparison ignoring ONLY line numbers (catches
         deleted/added static or dynamic writes, tampered `resolved_domain_tables`, flipped
         `writes_domain_db`, cleared `runtimes`/`d1_execution_path`, moved written/unwritten tables,
         cleared `retention_writers`, and `process_table_lists` drift).
       - Source-derived hardcoded table-list verification against `retentionArchiveOnly.ts` +
         `retentionLearningDrainGates.ts`, `auditJsonArchive.ts`, `artifactLifecycle.ts`
         (`SCRUB_TARGETS`), and `finlab_canonical_materializer.py` (AST).
       - Forbidden `.exec(` / `.dump(` on any domain D1 binding in `worker/src` fails.
       - `monitoring_worker` read-only guard on all 7 domain D1 bindings (`readOnlyD1.ts`).
  3. Unique writer & unique reader source audit (SPEC §3.2 #8, Wei 12/20 split-owner rule):
       - Emits `scripts/cloudsql/owner_matrix_<domain>.csv` for all 7 domains (100% of tables in
         `worker/domain-schemas/<domain>.sql`) and `scripts/cloudsql/split_owner_audit_summary.json`.
       - Multi-writer status is determined by `d1_execution_path` (primary production paths);
         tables with >=2 primary execution paths are flagged `writer_owner_status =
         multi_writer_needs_sa_decision` and `unique_writer = CONFLICT_NEEDS_SA_DECISION`
         for Claude SA decision (never auto-picked).
       - Schema-trigger-only tables (e.g. `learning.data_domain_control_revisions`, 17 triggers)
         are explicitly tagged `writer_owner_status = trigger_only`, `unique_writer = SCHEMA_TRIGGER`.
       - Enforces single-source Stage 2 reading (`db:routing:v1:<domain>`, `split_read_allowed=false`).
"""
from __future__ import annotations

import argparse
import ast
import csv
import io
import json
import os
import re
import sqlite3
import sys
import warnings
from collections import Counter, defaultdict, deque
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import scan_learning_writers as slw  # noqa: E402
import schema_logical as sl  # noqa: E402

ALL_DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "ops",
    "core",
    "paper",
    "research",
    "execution",
)
EXTENDED_DOMAINS: tuple[str, ...] = (
    "market",
    "ops",
    "core",
    "paper",
    "research",
    "execution",
)
EXTENDED_SCAN_ROOTS: tuple[str, ...] = (
    *slw.DEFAULT_SCAN_ROOTS,
    "worker/scripts",
)

DOMAIN_INVENTORY_SCHEMA_VERSION = "stockvision-cloudsql-x2-domain-writer-inventory-v1"
SPLIT_OWNER_SUMMARY_SCHEMA_VERSION = "stockvision-cloudsql-x2-split-owner-audit-v1"
X2_SPEC_REF = "output/cloudsql-stage2-3-plan-799-20261221/SPEC.md"

DOMAIN_BINDING_META: dict[str, dict[str, str]] = {
    "learning": {
        "ts_binding": "LEARNING_DB",
        "env_var": "CF_D1_LEARNING_DB_ID",
        "routing_key": "db:routing:v1:learning",
        "inventory_file": "learning_writer_inventory.json",
        "owner_matrix_file": "owner_matrix_learning.csv",
    },
    "market": {
        "ts_binding": "MARKET_DB",
        "env_var": "CF_D1_MARKET_DB_ID",
        "routing_key": "db:routing:v1:market",
        "inventory_file": "market_writer_inventory.json",
        "owner_matrix_file": "owner_matrix_market.csv",
    },
    "ops": {
        "ts_binding": "OPS_DB",
        "env_var": "CF_D1_OPS_DB_ID",
        "routing_key": "db:routing:v1:ops",
        "inventory_file": "ops_writer_inventory.json",
        "owner_matrix_file": "owner_matrix_ops.csv",
    },
    "core": {
        "ts_binding": "CORE_DB",
        "env_var": "CF_D1_CORE_DB_ID",
        "routing_key": "db:routing:v1:core",
        "inventory_file": "core_writer_inventory.json",
        "owner_matrix_file": "owner_matrix_core.csv",
    },
    "paper": {
        "ts_binding": "PAPER_DB",
        "env_var": "CF_D1_PAPER_DB_ID",
        "routing_key": "db:routing:v1:paper",
        "inventory_file": "paper_writer_inventory.json",
        "owner_matrix_file": "owner_matrix_paper.csv",
    },
    "research": {
        "ts_binding": "RESEARCH_DB",
        "env_var": "CF_D1_RESEARCH_DB_ID",
        "routing_key": "db:routing:v1:research",
        "inventory_file": "research_writer_inventory.json",
        "owner_matrix_file": "owner_matrix_research.csv",
    },
    "execution": {
        "ts_binding": "EXECUTION_DB",
        "env_var": "CF_D1_EXECUTION_DB_ID",
        "routing_key": "db:routing:v1:execution",
        "inventory_file": "execution_writer_inventory.json",
        "owner_matrix_file": "owner_matrix_execution.csv",
    },
}

# Allowed D1 execution path enum (CR r1 F1 + CR r2 F1): where SQL is actually sent to Cloudflare D1.
ALLOWED_D1_EXECUTION_PATHS: frozenset[str] = frozenset(
    {
        "worker_binding",
        "controller_client",
        "controller_direct_rest",
        "controller_proxy",
        "modal_direct_rest",
        "modal_direct_rest(fallback)",
        "worker_gateway",
        "node_runner",
        "tools_only",
    }
)
# Primary production D1 execution paths used to determine unique_writer vs multi_writer_needs_sa_decision.
# `modal_direct_rest(fallback)` is an explicit fallback on Path A (controller_proxy) and is always
# preserved in `d1_execution_path`, while `tools_only` represents non-prod manual operator tools.
PRIMARY_D1_EXECUTION_PATHS: frozenset[str] = frozenset(
    {
        "worker_binding",
        "controller_client",
        "controller_direct_rest",
        "controller_proxy",
        "modal_direct_rest",
        "worker_gateway",
        "node_runner",
    }
)

OWNER_MATRIX_COLUMNS: tuple[str, ...] = (
    "domain",
    "table",
    "migration_status",
    "writer_owner_status",
    "unique_writer",
    "d1_execution_path",
    "writer_runtimes",
    "writer_processes",
    "multi_writer_pattern",
    "retention_writer_paths",
    "non_prod_or_retired_writers",
    "reader_runtimes",
    "stage1_read_source",
    "stage2_read_source",
    "split_read_allowed",
    "writer_files",
    "sa_action_required",
)

# Path A: Modal generates SQL and sends via controller `/finlab/backfill/d1/query` & `/d1/batch`
# (`ml-controller/routers/finlab.py:743-753,776-777,1015-1032`), falling back to direct CF REST
# when controller URL is unset (`tools/finlab_v4_remote_backfill.py:435`).
FINLAB_CONTROLLER_PROXY_FILES: frozenset[str] = frozenset(
    {
        "tools/finlab_v4_remote_backfill.py",
        "tools/finlab_macro_context_snapshot.py",
        "tools/finlab_revenue_monthly_release.py",
        "ml-controller/services/finlab_canonical_materializer.py",
    }
)

# Path B (Card #1027): `tools/materialize_external_evidence_once.py` now routes through shared
# `services/d1_domain_client.py` -> `d1_client.py` (PG/D1 via `db:routing:v1:market` & `core`) with
# `with_domain_transaction` + shared `market:external_evidence_items:upsert` advisory lock.
# Executed in TWO production runtimes:
#   1. Daily primary schedule in controller: `ml-controller/routers/external_evidence.py:88`
#      dynamically loads it via `importlib.import_module` (`controller_client`; `Dockerfile:89`).
#   2. Modal backfill follow-up: `ml-service/modal_app.py:5690` (`modal_direct_rest`, fails closed on PG).
EXTERNAL_EVIDENCE_CLIENT_FILES: frozenset[str] = frozenset(
    {
        "tools/materialize_external_evidence_once.py",
    }
)
EXTERNAL_EVIDENCE_DIRECT_REST_FILES: frozenset[str] = frozenset()

# CR r2 F1(b) -> Card #1027: ALL 5 controller services migrated to shared `d1_domain_client` /
# `d1_client` (0 remaining controller direct-REST D1 writers). Any future file adding `/d1/database/`
# + SQL DML will fail `verify_controller_direct_rest_classification` RED!
CONTROLLER_DIRECT_REST_FILES: frozenset[str] = frozenset()

# Path C: Strategy mining runs with `STRATEGY_MINING_D1_WORKER_ONLY="1"` on BOTH Modal
# (`ml-service/modal_strategy_mining_app.py:133`) and Cloud Run (`deploy_ml_controller.sh:1442`),
# routing exclusively through `worker/src/lib/strategyMiningGateway.ts`.
WORKER_GATEWAY_FILES: frozenset[str] = frozenset(
    {
        "ml-controller/strategy_mining_job_main.py",
    }
)

# Exact `(domain, file, verb, table)` static sites that reference a domain table name
# but DO NOT write to production domain D1 (local :memory: SQLite or frozen legacy DB only).
NON_DOMAIN_DB_STATIC_SITES: dict[tuple[str, str, str, str], dict[str, Any]] = {
    (
        "learning",
        file_rel,
        verb,
        table,
    ): {
        "writes_domain_db": False,
        "non_domain_reason": meta["non_learning_reason"],
    }
    for (file_rel, verb, table), meta in slw.NON_LEARNING_DB_STATIC_SITES.items()
} | {
    (
        "core",
        "ml-controller/services/screener_core_replay.py",
        "INSERT INTO",
        "daily_recommendations",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/screener_core_replay.py:1-5,20,66,85)"
        ),
    },
    (
        "core",
        "ml-controller/services/screener_core_replay.py",
        "INSERT INTO",
        "stocks",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/screener_core_replay.py:1-5,66,79)"
        ),
    },
    (
        "market",
        "tools/finlab_rights_adjustment.py",
        "INSERT INTO",
        "canonical_market_daily",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: local replay verification on sqlite3.connect(':memory:') "
            "(tools/finlab_rights_adjustment.py:496,508)"
        ),
    },
    (
        "market",
        "tools/finlab_rights_adjustment.py",
        "INSERT INTO",
        "stock_prices",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: local replay verification on sqlite3.connect(':memory:') "
            "(tools/finlab_rights_adjustment.py:496,510)"
        ),
    },
    (
        "ops",
        "worker/src/lib/legacyHotDataRetirement.ts",
        "UPDATE",
        "data_domain_writer_epochs",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "legacy_db_only: legacyHotDataRetirement.ts operates strictly on frozen legacy DB "
            "(worker/src/lib/legacyHotDataRetirement.ts:30-40,126,145), never OPS_DB"
        ),
    },
    (
        "core",
        "ml-controller/services/native_paper_state.py",
        "UPDATE",
        "stocks",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: PrivatePaperStore operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/native_paper_state.py:1-4,24,42)"
        ),
    },
    (
        "core",
        "ml-controller/services/native_paper_state.py",
        "INSERT INTO",
        "stocks",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: PrivatePaperStore operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/native_paper_state.py:1-4,24,47)"
        ),
    },
    (
        "core",
        "ml-controller/services/native_paper_state.py",
        "DELETE FROM",
        "daily_recommendations",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: PrivatePaperStore operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/native_paper_state.py:1-4,24,74)"
        ),
    },
    (
        "core",
        "ml-controller/services/native_paper_state.py",
        "INSERT INTO",
        "daily_recommendations",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: PrivatePaperStore operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/native_paper_state.py:1-4,24,77)"
        ),
    },
    (
        "paper",
        "ml-controller/services/native_paper_state.py",
        "INSERT OR IGNORE INTO",
        "l4_portfolio_head_v1",
    ): {
        "writes_domain_db": False,
        "non_domain_reason": (
            "local_sqlite_memory_only: PrivatePaperStore operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/native_paper_state.py:1-4,24,112)"
        ),
    },
}

# Retention-class static write sites across the 6 extended domains.
RETENTION_STATIC_SITES_EXTENDED: dict[tuple[str, str, str, str], str] = {
    (
        "market",
        "worker/src/lib/learningReleasedDateFloor.ts",
        "INSERT INTO",
        "market_retention_releases_v1",
    ): "D1 market retention released-date floor marker (market_retention_releases_v1)",
    (
        "ops",
        "worker/src/lib/retentionRunLedger.ts",
        "INSERT INTO",
        "data_retention_runs",
    ): "D1 retention run ledger start/record",
    (
        "ops",
        "worker/src/lib/retentionRunLedger.ts",
        "UPDATE",
        "data_retention_runs",
    ): "D1 retention run ledger finish/status update",
    (
        "ops",
        "worker/src/lib/retentionRunLedger.ts",
        "INSERT INTO",
        "data_retention_run_items",
    ): "D1 retention run item checkpoint",
    (
        "ops",
        "worker/src/lib/retentionRunLedger.ts",
        "INSERT INTO",
        "data_retention_cursors",
    ): "D1 retention cursor checkpoint",
    (
        "ops",
        "worker/src/lib/retentionRunLedger.ts",
        "UPDATE",
        "data_retention_cursors",
    ): "D1 retention cursor update",
    (
        "ops",
        "worker/src/lib/artifactLifecycle.ts",
        "UPDATE",
        "artifact_d1_scrub_queue",
    ): "D1 evidence JSON scrub queue state transition",
    (
        "ops",
        "worker/src/lib/artifactLifecycle.ts",
        "UPDATE",
        "artifact_cleanup_dlq",
    ): "D1 artifact cleanup DLQ state update",
    (
        "ops",
        "ml-controller/scripts/ops_ledger_retention.py",
        "DELETE FROM",
        "data_retention_run_items",
    ): "Ops retention run-item pruning script",
    (
        "ops",
        "ml-controller/scripts/ops_ledger_retention.py",
        "DELETE FROM",
        "data_retention_runs",
    ): "Ops retention run pruning script",
    (
        "ops",
        "worker/src/lib/schedulerExecutionTickets.ts",
        "DELETE FROM",
        "scheduler_execution_tickets_v1",
    ): "Ops O-4 gated scheduler_execution_tickets_v1 retention prune",
}

# Retention exact DELETE tables per domain (verified live against worker/src/lib/retentionArchiveOnly.ts
# + worker/src/lib/retentionLearningDrainGates.ts by `verify_dynamic_table_lists_match_source`).
RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN: dict[str, tuple[str, ...]] = {
    "learning": slw.RETENTION_EXACT_DELETE_LEARNING_TABLES,
    "market": (
        "canonical_broker_rank_daily",
        "canonical_fundamental_features",
        "canonical_futures_daily",
        "canonical_institutional_amount_daily",
        "canonical_regime_context_daily",
        "chip_data",
        "margin_data",
        "market_trading_sessions",
        "sector_flow",
        "sector_flow_stocks",
        "stock_prices",
        "stock_theme_features",
        "technical_indicators",
        "theme_signals",
    ),
    "ops": (
        "price_horizon_projection_runs",
        "screener_funnel_items",
    ),
    "core": (),
    "paper": (
        "exit_shadow_log",
        "paper_decision_attribution",
        "paper_execution_events",
        "pending_buy_filter_audit",
        "pending_buy_items",
        "pending_buy_runs",
    ),
    "research": (
        "analysis_runs",
        "backtest_results",
        "monte_carlo_results",
        "pbo_attempt_receipts",
        "pbo_results",
    ),
    "execution": (
        "broker_execution_events",
        "broker_execution_intents",
        "broker_execution_legs",
    ),
}

# Verified live against AST of `ml-controller/services/finlab_canonical_materializer.py`
# by `verify_dynamic_table_lists_match_source`.
FINLAB_MATERIALIZER_TABLES_BY_DOMAIN: dict[str, tuple[str, ...]] = {
    "market": (
        "canonical_broker_flow_daily",
        "canonical_broker_rank_daily",
        "canonical_chip_daily",
        "canonical_fundamental_features",
        "canonical_futures_daily",
        "canonical_institutional_amount_daily",
        "canonical_lineage_runs",
        "canonical_market_daily",
        "canonical_market_index_daily",
        "canonical_market_summary_daily",
        "canonical_regime_context_daily",
        "canonical_revenue_monthly",
        "canonical_revenue_observations_v2",
        "finlab_source_sessions_v1",
        "finlab_taxonomy_tags",
        "source_quality_metrics",
    ),
    "core": ("stocks",),
    "ops": ("data_source_inventory", "finlab_materialization_manifest"),
}

CONTROL_PLANE_COPY_OPS_TABLES: tuple[str, ...] = (
    "data_domain_backfill_cursors",
    "data_domain_cutover_probe_canary",
    "data_domain_cutover_probe_receipts",
    "data_domain_cutovers",
    "data_domain_parity_checks",
    "data_domain_table_writer_epochs",
    "data_domain_writer_epochs",
    "domain_projection_inbox",
    "domain_projection_outbox",
)

# Exhaustive multi-domain dynamic SQL write resolutions keyed by `(file, verb, expr)`.
# Every dynamic SQL write expression anywhere in the repo (outside `ml-controller/pg_mirror/`
# PG-side SQL) MUST have a verified entry here; otherwise EVERY domain ratchet fails closed.
MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS: dict[tuple[str, str, str], dict[str, Any]] = {
    (
        "worker/src/lib/auditJsonArchive.ts",
        "UPDATE",
        "${target.table}",
    ): {
        "targets_by_domain": {
            "learning": ["strategy_decision_log"],
            "ops": ["screener_funnel_items"],
            "paper": ["paper_execution_events", "pending_buy_filter_audit", "pending_buy_items"],
            "core": ["daily_recommendations"],
        },
        "resolution_category": "retention_audit_json_scrub",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "D1 JSON blob scrub to R2 pointer across AUDIT_JSON_TARGETS",
        "evidence": (
            "worker/src/lib/auditJsonArchive.ts:148-340,784 "
            "(AUDIT_JSON_TARGETS: learning.strategy_decision_log, ops.screener_funnel_items, "
            "paper.paper_execution_events/pending_buy_items/pending_buy_filter_audit, "
            "core.daily_recommendations)"
        ),
    },
    (
        "worker/src/lib/retentionExactRows.ts",
        "DELETE FROM",
        "${table}",
    ): {
        "targets_by_domain": {
            dom: list(tbls)
            for dom, tbls in RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
            if tbls
        },
        "resolution_category": "retention_exact_delete",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Primary D1 hot-window exact retention DELETE engine across gated domain datasets",
        "evidence": (
            "worker/src/lib/retentionExactRows.ts:9-54; worker/src/lib/retentionSourceRelease.ts:63,85; "
            "worker/src/lib/retentionArchiveOnly.ts:146-327; worker/src/lib/retentionLearningDrainGates.ts:77-283"
        ),
    },
    (
        "worker/src/lib/retentionSourceRelease.ts",
        "INSERT INTO",
        "${table}",
    ): {
        "targets_by_domain": {
            dom: [f"{dom}_retention_releases_v1"]
            for dom in ALL_DOMAINS
        },
        "resolution_category": "retention_release_receipt",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "D1 retention release receipt row in <domain>_retention_releases_v1",
        "evidence": (
            "worker/src/lib/retentionSourceRelease.ts:13-17,54,86 "
            "(sourceReleaseTable(domain) === `${domain}_retention_releases_v1` for all 7 domains)"
        ),
    },
    (
        "worker/src/lib/dataDomainShadowBackfill.ts",
        "INSERT INTO",
        "${identifier(table)}",
    ): {
        "targets_by_domain": "__SHADOW_BACKFILL_TABLES__",
        "resolution_category": "retired_shadow_backfill",
        "is_retention": False,
        "is_retired_migration_helper": True,
        "retention_reason": None,
        "evidence": (
            "worker/src/lib/dataDomainShadowBackfill.ts:50-51,185-206; "
            "worker/src/lib/dataDomainRegistry.ts:498-504 (retired migration-era legacy->domain shadow backfill helper)"
        ),
    },
    (
        "worker/src/lib/dataDomainShadowBackfill.ts",
        "DELETE FROM",
        "${identifier(table)}",
    ): {
        "targets_by_domain": "__SHADOW_BACKFILL_TABLES__",
        "resolution_category": "retired_shadow_backfill",
        "is_retention": False,
        "is_retired_migration_helper": True,
        "retention_reason": None,
        "evidence": (
            "worker/src/lib/dataDomainShadowBackfill.ts:50-51,411-430; "
            "worker/src/lib/dataDomainRegistry.ts:498-504 (retired migration-era shadow backfill stale-row prune)"
        ),
    },
    (
        "worker/src/lib/datasetSnapshots.ts",
        "DELETE FROM",
        "${spec.table}",
    ): {
        "targets_by_domain": {},
        "resolution_category": "dry_run_string_only",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": (
            "worker/src/lib/datasetSnapshots.ts:567-568 "
            "(pure dry_run report field `delete_sql`, never executed against any D1 database)"
        ),
    },
    (
        "worker/src/lib/artifactLifecycle.ts",
        "UPDATE",
        "${row.target_table}",
    ): {
        "targets_by_domain": {
            "ops": ["screener_funnel_items", "screener_funnel_runs"],
        },
        "resolution_category": "ops_artifact_scrub",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Ops D1 scrub queue drain (executes strictly on opsDb)",
        "evidence": (
            "worker/src/lib/artifactLifecycle.ts:531-538,544,597-614 "
            "(executes strictly on opsDb; ops tables in SCRUB_TARGETS: screener_funnel_runs, screener_funnel_items)"
        ),
    },
    (
        "worker/src/lib/legacyHotDataRetirement.ts",
        "DELETE FROM",
        "${table}",
    ): {
        "targets_by_domain": {},
        "resolution_category": "legacy_db_only",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Frozen legacy stockvision-db hot-row retirement (never touches any domain DB)",
        "evidence": "worker/src/lib/legacyHotDataRetirement.ts:30-40,78-142 (executes strictly on frozen legacy DB)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "INSERT INTO",
        "${STATE}",
    ): {
        "targets_by_domain": {"ops": ["ops_chain_stage_state_v1"]},
        "resolution_category": "ops_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:41,58 (STATE = 'ops_chain_stage_state_v1')",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "INSERT OR IGNORE INTO",
        "${TRANSITIONS}",
    ): {
        "targets_by_domain": {"ops": ["ops_chain_stage_transitions_v1"]},
        "resolution_category": "ops_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:42,80 (TRANSITIONS = 'ops_chain_stage_transitions_v1')",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "UPDATE",
        "${STATE}",
    ): {
        "targets_by_domain": {"ops": ["ops_chain_stage_state_v1"]},
        "resolution_category": "ops_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:41,83,87,92,94,101 (STATE = 'ops_chain_stage_state_v1')",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "INSERT OR IGNORE INTO",
        "${STATE}",
    ): {
        "targets_by_domain": {"ops": ["ops_chain_stage_state_v1"]},
        "resolution_category": "ops_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:41,103 (STATE = 'ops_chain_stage_state_v1')",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "DELETE FROM",
        "${STATE}",
    ): {
        "targets_by_domain": {"ops": ["ops_chain_stage_state_v1"]},
        "resolution_category": "ops_retention_delete",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Per-chain rolling retention prune on ops_chain_stage_state_v1",
        "evidence": "worker/src/lib/opsChainStageState.ts:41,105-108 (retainState DELETE)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "DELETE FROM",
        "${TRANSITIONS}",
    ): {
        "targets_by_domain": {"ops": ["ops_chain_stage_transitions_v1"]},
        "resolution_category": "ops_retention_delete",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Per-chain rolling retention prune on ops_chain_stage_transitions_v1",
        "evidence": "worker/src/lib/opsChainStageState.ts:42,105-110 (retainTransitions DELETE)",
    },
    (
        "ml-controller/services/oof_hot_archive.py",
        "DELETE FROM",
        "{table}",
    ): {
        "targets_by_domain": {
            "learning": ["active8_oof_predictions", "allocator_ev_oof_snapshots", "l4_oof_predictions"]
        },
        "resolution_category": "learning_retention_delete",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Superseded OOF cohort hot-row deletion after GCS archive verification",
        "evidence": "ml-controller/services/oof_hot_archive.py:20-24,275-294 (ARCHIVE_TABLES)",
    },
    (
        "ml-controller/services/paired_native_prestart.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "targets_by_domain": {"learning": ["paired_native_prestart_successions_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_native_prestart.py:14,257",
    },
    (
        "ml-controller/services/paired_nav_cold.py",
        "INSERT INTO",
        "{TABLE}",
    ): {
        "targets_by_domain": {"learning": ["paired_nav_cold_objects_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Paired NAV cold object receipt written during cold archival",
        "evidence": "ml-controller/services/paired_nav_cold.py:22,446",
    },
    (
        "ml-controller/services/paired_nav_lifecycle.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "targets_by_domain": {"learning": ["paired_nav_lifecycle_closures_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_lifecycle.py:13,192",
    },
    (
        "ml-controller/services/paired_nav_orphan_archive.py",
        "INSERT INTO",
        "{TABLE}",
    ): {
        "targets_by_domain": {"learning": ["paired_nav_orphan_archives_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "Paired NAV orphan archive receipt written before frozen-parts DELETE",
        "evidence": "ml-controller/services/paired_nav_orphan_archive.py:15,63",
    },
    (
        "ml-controller/services/paired_nav_review_store.py",
        "INSERT OR IGNORE INTO",
        "{RECORDS}",
    ): {
        "targets_by_domain": {"learning": ["paired_nav_review_records_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_review_store.py:21,99",
    },
    (
        "ml-controller/services/paired_nav_review_store.py",
        "INSERT OR IGNORE INTO",
        "{PARTS}",
    ): {
        "targets_by_domain": {"learning": ["paired_nav_review_parts_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_review_store.py:22,101",
    },
    (
        "ml-controller/services/paired_nav_unobserved.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "targets_by_domain": {"learning": ["paired_nav_unobserved_pairs_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_unobserved.py:15,84",
    },
    (
        "ml-controller/services/r33_monthly_lifecycle.py",
        "INSERT INTO",
        "{SELECTION_TABLE}",
    ): {
        "targets_by_domain": {"learning": ["r33_roster_selection_v1"]},
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/r33_monthly_lifecycle.py:474,566",
    },
    (
        "ml-controller/scripts/backfill_research_trial_ledger.py",
        "INSERT INTO",
        "{table}",
    ): {
        "targets_by_domain": {
            "research": [
                "research_trial_observations_v1",
                "research_trial_runs_v1",
                "research_trial_sources_v1",
            ]
        },
        "resolution_category": "research_trial_ledger_backfill_tool",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": (
            "ml-controller/scripts/backfill_research_trial_ledger.py:18,112,115 -> "
            "ml-controller/services/research_trial_ledger.py:10-11 (TABLES)"
        ),
    },
    (
        "ml-controller/services/research_trial_ledger.py",
        "INSERT INTO",
        "{table}",
    ): {
        "targets_by_domain": {
            "research": [
                "research_trial_observations_v1",
                "research_trial_runs_v1",
                "research_trial_sources_v1",
            ]
        },
        "resolution_category": "research_trial_ledger",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/research_trial_ledger.py:10-11,51 (TABLES)",
    },
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "INSERT INTO",
        "{table}",
    ): {
        "targets_by_domain": {
            dom: list(tbls)
            for dom, tbls in FINLAB_MATERIALIZER_TABLES_BY_DOMAIN.items()
        },
        "resolution_category": "finlab_canonical_materializer",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": (
            "ml-controller/services/finlab_canonical_materializer.py:2810,3168-3735 "
            "(emits D1 upsert statements for 16 market canonical tables, core.stocks, "
            "and ops.data_source_inventory / ops.finlab_materialization_manifest; "
            "executed via controller_proxy with modal_direct_rest(fallback))"
        ),
    },
    (
        "ml-controller/services/native_paper_bootstrap.py",
        "INSERT INTO",
        "<concat>",
    ): {
        "targets_by_domain": {},
        "resolution_category": "local_sqlite_only",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/native_paper_bootstrap.py:118-132 (private sqlite3.connect(':memory:') only)",
    },
    (
        "ml-controller/services/retention_archive.py",
        "INSERT INTO",
        "{_ident(table)}",
    ): {
        "targets_by_domain": {},
        "resolution_category": "local_sqlite_only",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/retention_archive.py:88,256 (local sqlite3 archive reader/verifier)",
    },
    (
        "tools/finlab_rights_adjustment.py",
        "UPDATE",
        "{table}",
    ): {
        "targets_by_domain": {
            "market": ["canonical_market_daily", "stock_prices"],
        },
        "resolution_category": "market_sql_generator_tool",
        "is_retention": False,
        "is_retired_migration_helper": False,
        "retention_reason": None,
        "evidence": (
            "tools/finlab_rights_adjustment.py:420-450 "
            "(offline SQL file generator for market.canonical_market_daily and market.stock_prices)"
        ),
    },
    (
        "tools/d1/legacy_control_plane_copy.py",
        "DELETE FROM",
        "{table}",
    ): {
        "targets_by_domain": {
            "ops": list(CONTROL_PLANE_COPY_OPS_TABLES),
        },
        "resolution_category": "ops_control_plane_copy_tool",
        "is_retention": False,
        "is_retired_migration_helper": True,
        "retention_reason": None,
        "evidence": (
            "tools/d1/legacy_control_plane_copy.py:40-50,116 "
            "(operator cutover copy tool between frozen legacy DB and OPS_DB for 9 control-plane tables)"
        ),
    },
    (
        "tools/d1/legacy_control_plane_copy.py",
        "INSERT INTO",
        "{table}",
    ): {
        "targets_by_domain": {
            "ops": list(CONTROL_PLANE_COPY_OPS_TABLES),
        },
        "resolution_category": "ops_control_plane_copy_tool",
        "is_retention": False,
        "is_retired_migration_helper": True,
        "retention_reason": None,
        "evidence": (
            "tools/d1/legacy_control_plane_copy.py:40-50,120 "
            "(operator cutover copy tool between frozen legacy DB and OPS_DB for 9 control-plane tables)"
        ),
    },
    (
        "tools/d1/mk4_large_trader_prune.py",
        "DELETE FROM",
        "{TABLE}",
    ): {
        "targets_by_domain": {
            "market": ["canonical_regime_context_daily"],
        },
        "resolution_category": "market_retention_sql_generator_tool",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "MK-4 offline SQL generator for market.canonical_regime_context_daily out-of-scope prune",
        "evidence": "tools/d1/mk4_large_trader_prune.py:929 (TABLE = 'canonical_regime_context_daily')",
    },
    (
        "tools/d1/mk4_large_trader_prune.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "targets_by_domain": {
            "market": ["canonical_regime_context_daily"],
        },
        "resolution_category": "market_retention_sql_generator_tool",
        "is_retention": True,
        "is_retired_migration_helper": False,
        "retention_reason": "MK-4 rollback SQL generator restoring market.canonical_regime_context_daily",
        "evidence": "tools/d1/mk4_large_trader_prune.py:1054 (TABLE = 'canonical_regime_context_daily')",
    },
}

_SQL_READ_TABLE_RE = re.compile(
    r"(?<!\bDELETE\s)\b(?:FROM|JOIN)\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?",
    re.IGNORECASE,
)
_DELETE_FROM_RE = re.compile(r"\bDELETE\s+FROM\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?", re.IGNORECASE)
_TRIGGER_DML_RE = re.compile(
    r"\b(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE,
)


def find_repo_root(start: Path | None = None) -> Path:
    return sl.find_repo_root(start)


def load_domain_schema_info(repo_root: Path, domain: str) -> dict[str, Any]:
    """Extract authoritative logical schema directly from `worker/domain-schemas/<domain>.sql`."""
    if domain not in DOMAIN_BINDING_META:
        raise ValueError(f"Unknown domain: {domain!r} (expected one of {ALL_DOMAINS})")
    schema_sql_path = repo_root / "worker" / "domain-schemas" / f"{domain}.sql"
    if not schema_sql_path.is_file():
        raise FileNotFoundError(f"Missing {domain} domain schema: {schema_sql_path}")
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(schema_sql_path.read_text(encoding="utf-8-sig"))
        logical = sl._extract_logical_from_conn(
            conn,
            domain=domain,
            source="repo:worktree",
            captured_at="static",
        )
    finally:
        conn.close()
    tables_by_name = {t["name"].lower(): t for t in logical["tables"]}
    rowid_alias_tables = {
        name: meta["rowid_alias"]
        for name, meta in tables_by_name.items()
        if meta.get("rowid_alias")
    }
    trigger_writers_by_table: dict[str, list[str]] = defaultdict(list)
    for tr in logical.get("triggers") or []:
        body = str(tr.get("body") or "")
        tr_name = str(tr.get("name") or "")
        for m in _TRIGGER_DML_RE.finditer(body):
            tl = m.group(1).lower()
            if tl in tables_by_name and tr_name not in trigger_writers_by_table[tl]:
                trigger_writers_by_table[tl].append(tr_name)
    for tl in trigger_writers_by_table:
        trigger_writers_by_table[tl].sort()
    return {
        "domain": domain,
        "logical": logical,
        "tables": set(tables_by_name.keys()),
        "tables_by_name": tables_by_name,
        "rowid_alias_tables": rowid_alias_tables,
        "trigger_writers_by_table": dict(trigger_writers_by_table),
    }


def _load_s1_excluded_tables(repo_root: Path) -> set[tuple[str, str]]:
    excl_path = repo_root / "scripts" / "cloudsql" / "s1_exclusions.json"
    if not excl_path.is_file():
        return set()
    data = json.loads(excl_path.read_text(encoding="utf-8"))
    return {
        (str(e["domain"]).lower(), str(e["table"]).lower())
        for e in (data.get("excluded_tables") or [])
    }


def _parse_shadow_backfill_tables_by_domain(
    repo_root: Path,
    domain_tables_map: dict[str, set[str]],
) -> dict[str, list[str]]:
    """Parse `shadow_ready` tables per domain from `worker/src/lib/dataDomainRegistry.ts`."""
    reg_path = repo_root / "worker" / "src" / "lib" / "dataDomainRegistry.ts"
    if not reg_path.is_file():
        return {d: sorted(t) for d, t in domain_tables_map.items()}
    txt = reg_path.read_text(encoding="utf-8-sig")

    cp_match = re.search(r"LEGACY_CONTROL_PLANE_TABLES\s*=\s*new Set\(\[([\s\S]*?)\]\)", txt)
    control_plane = set(re.findall(r"'([a-z0-9_]+)'", cp_match.group(1))) if cp_match else set()

    post_native: dict[str, set[str]] = defaultdict(set)
    pn_block = re.search(r"POST_CUTOVER_NATIVE_TABLES[\s\S]*?=\s*\{([\s\S]*?)\n\}", txt)
    if pn_block:
        for dom_m in re.finditer(r"\b([a-z]+)\s*:\s*new Set\(\[([\s\S]*?)\]\)", pn_block.group(1)):
            post_native[dom_m.group(1)].update(re.findall(r"'([a-z0-9_]+)'", dom_m.group(2)))

    ext_shadow: dict[tuple[str, str], bool] = {}
    for m in re.finditer(
        r"table:\s*'([a-z0-9_]+)'\s*,\s*domain:\s*'([a-z]+)'[\s\S]*?shadow_ready:\s*(true|false)",
        txt,
    ):
        ext_shadow[(m.group(2), m.group(1))] = m.group(3) == "true"

    base_tables: dict[str, set[str]] = defaultdict(set)
    dt_block = re.search(r"const DOMAIN_TABLES[\s\S]*?=\s*\{([\s\S]*?)\n\}", txt)
    if dt_block:
        for dom_m in re.finditer(r"\b([a-z]+)\s*:\s*new Set\(\[([\s\S]*?)\]\)", dt_block.group(1)):
            base_tables[dom_m.group(1)].update(re.findall(r"'([a-z0-9_]+)'", dom_m.group(2)))

    out: dict[str, list[str]] = {}
    for dom, schema_tbls in domain_tables_map.items():
        ready: set[str] = set()
        for t in base_tables.get(dom, set()):
            if t in schema_tbls and t not in control_plane and t not in post_native.get(dom, set()):
                ready.add(t)
        for (ed, et), is_ready in ext_shadow.items():
            if ed == dom and is_ready and et in schema_tbls:
                ready.add(et)
        out[dom] = sorted(ready)
    return out


def verify_dynamic_table_lists_match_source(
    repo_root: Path,
    *,
    domain: str | None = None,
) -> dict[str, Any]:
    """CR r1 F3: parse source files directly and verify all hardcoded dynamic table lists stay in sync.

    Checks:
      1. `worker/src/lib/retentionArchiveOnly.ts` + `worker/src/lib/retentionLearningDrainGates.ts`
         vs `RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN`.
      2. `worker/src/lib/auditJsonArchive.ts` (`AUDIT_JSON_TARGETS`)
         vs `MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS[auditJsonArchive.ts]`.
      3. `worker/src/lib/artifactLifecycle.ts` (`SCRUB_TARGETS`)
         vs `MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS[artifactLifecycle.ts]`.
      4. `ml-controller/services/finlab_canonical_materializer.py` (AST)
         vs `FINLAB_MATERIALIZER_TABLES_BY_DOMAIN`.
    """
    errors: list[str] = []
    checks_run: list[str] = []
    target_domains = [domain] if domain is not None else list(ALL_DOMAINS)

    # Load available domain schemas in `repo_root`.
    avail_schemas: dict[str, set[str]] = {}
    table_to_domain: dict[str, str] = {}
    for dom in ALL_DOMAINS:
        if (repo_root / "worker" / "domain-schemas" / f"{dom}.sql").is_file():
            tbls = load_domain_schema_info(repo_root, dom)["tables"]
            avail_schemas[dom] = tbls
            for t in tbls:
                if t != "data_domain_cutover_probe_canary":
                    table_to_domain[t] = dom

    # 1. retentionArchiveOnly.ts + retentionLearningDrainGates.ts
    ao_path = repo_root / "worker" / "src" / "lib" / "retentionArchiveOnly.ts"
    dg_path = repo_root / "worker" / "src" / "lib" / "retentionLearningDrainGates.ts"
    if ao_path.is_file() and dg_path.is_file():
        checks_run.append("retention_exact_delete")
        ao_src = slw._strip_ts_comments_preserve_newlines(ao_path.read_text(encoding="utf-8-sig"))
        dg_src = slw._strip_ts_comments_preserve_newlines(dg_path.read_text(encoding="utf-8-sig"))
        drain_specs = set(re.findall(r"\bdataset:\s*['\"]([a-z0-9_]+)['\"]", dg_src))

        derived_ret: dict[str, set[str]] = defaultdict(set)
        for tbl in re.findall(r"\bmarketSource\(\s*['\"]([a-z0-9_]+)['\"]", ao_src):
            derived_ret["market"].add(tbl)
        for dom_m, tbl in re.findall(r"\btableSource\(\s*['\"]([a-z]+)['\"]\s*,\s*['\"]([a-z0-9_]+)['\"]", ao_src):
            if dom_m != "legacy":
                derived_ret[dom_m].add(tbl)
        for dom_m, tbl in re.findall(r"\barchiveOnlyTableSource\(\s*['\"]([a-z]+)['\"]\s*,\s*['\"]([a-z0-9_]+)['\"]", ao_src):
            if dom_m == "learning" or (dom_m != "legacy" and tbl in drain_specs):
                derived_ret[dom_m].add(tbl)
        for dom_m, ds, tbl in re.findall(
            r"\barchiveOnlyAliasedTableSource\(\s*['\"]([a-z]+)['\"]\s*,\s*['\"]([a-z0-9_]+)['\"]\s*,\s*['\"]([a-z0-9_]+)['\"]",
            ao_src,
        ):
            if dom_m != "legacy" and ds in drain_specs:
                derived_ret[dom_m].add(tbl)

        for dom in target_domains:
            expected = set(RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.get(dom, ()))
            got = derived_ret.get(dom, set())
            if expected != got:
                errors.append(
                    f"Source drift in RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN[{dom}]: "
                    f"in_source_not_hardcoded={sorted(got - expected)} "
                    f"in_hardcoded_not_source={sorted(expected - got)}"
                )

    # 2. auditJsonArchive.ts (AUDIT_JSON_TARGETS)
    aj_path = repo_root / "worker" / "src" / "lib" / "auditJsonArchive.ts"
    if aj_path.is_file():
        checks_run.append("audit_json_targets")
        aj_src = slw._strip_ts_comments_preserve_newlines(aj_path.read_text(encoding="utf-8-sig"))
        m_aj = re.search(r"const\s+AUDIT_JSON_TARGETS\b[\s\S]*?=\s*\[([\s\S]*?)\n\]", aj_src)
        if not m_aj:
            errors.append("Failed to parse AUDIT_JSON_TARGETS in worker/src/lib/auditJsonArchive.ts")
        else:
            aj_tables = set(re.findall(r"\btable:\s*['\"]([a-z0-9_]+)['\"]", m_aj.group(1)))
            aj_cfg = MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS[
                ("worker/src/lib/auditJsonArchive.ts", "UPDATE", "${target.table}")
            ]["targets_by_domain"]
            for dom in target_domains:
                if dom not in avail_schemas:
                    continue
                got = aj_tables & avail_schemas[dom]
                expected = set(aj_cfg.get(dom, ()))
                if expected != got:
                    errors.append(
                        f"Source drift in AUDIT_JSON_TARGETS[{dom}]: "
                        f"in_source_not_hardcoded={sorted(got - expected)} "
                        f"in_hardcoded_not_source={sorted(expected - got)}"
                    )
            if domain is None and len(avail_schemas) == len(ALL_DOMAINS):
                unknown_aj = sorted(t for t in aj_tables if t not in table_to_domain)
                if unknown_aj:
                    errors.append(f"AUDIT_JSON_TARGETS references unknown table(s): {unknown_aj}")

    # 3. artifactLifecycle.ts (SCRUB_TARGETS)
    al_path = repo_root / "worker" / "src" / "lib" / "artifactLifecycle.ts"
    if al_path.is_file() and ("ops" in target_domains) and ("ops" in avail_schemas):
        checks_run.append("artifact_scrub_targets")
        al_src = slw._strip_ts_comments_preserve_newlines(al_path.read_text(encoding="utf-8-sig"))
        m_sc = re.search(r"const\s+SCRUB_TARGETS\s*=\s*new\s+Set\(\[([\s\S]*?)\]\)", al_src)
        if not m_sc:
            errors.append("Failed to parse SCRUB_TARGETS in worker/src/lib/artifactLifecycle.ts")
        else:
            sc_tables = {
                entry.split(":")[0].lower()
                for entry in re.findall(r"['\"]([a-z0-9_]+:[a-z0-9_]+:[a-z0-9_]+)['\"]", m_sc.group(1))
            }
            got_ops = sc_tables & avail_schemas["ops"]
            expected_ops = set(
                MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS[
                    ("worker/src/lib/artifactLifecycle.ts", "UPDATE", "${row.target_table}")
                ]["targets_by_domain"].get("ops", ())
            )
            if expected_ops != got_ops:
                errors.append(
                    f"Source drift in SCRUB_TARGETS[ops]: "
                    f"in_source_not_hardcoded={sorted(got_ops - expected_ops)} "
                    f"in_hardcoded_not_source={sorted(expected_ops - got_ops)}"
                )

    # 4. finlab_canonical_materializer.py (AST)
    mat_path = repo_root / "ml-controller" / "services" / "finlab_canonical_materializer.py"
    if mat_path.is_file():
        checks_run.append("finlab_canonical_materializer")
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
                mat_tree = ast.parse(mat_path.read_text(encoding="utf-8-sig"), filename=str(mat_path))
        except SyntaxError as exc:
            errors.append(f"Cannot AST-parse finlab_canonical_materializer.py: {exc}")
        else:
            mat_tables: set[str] = set()
            for node in ast.walk(mat_tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                    if node.func.id in {"_row_statements", "_canonical_row_statements", "_upsert_statement"}:
                        if node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
                            mat_tables.add(node.args[0].value.lower())
            for dom in target_domains:
                if dom not in avail_schemas:
                    continue
                got = mat_tables & avail_schemas[dom]
                expected = set(FINLAB_MATERIALIZER_TABLES_BY_DOMAIN.get(dom, ()))
                if expected != got:
                    errors.append(
                        f"Source drift in FINLAB_MATERIALIZER_TABLES_BY_DOMAIN[{dom}]: "
                        f"in_source_not_hardcoded={sorted(got - expected)} "
                        f"in_hardcoded_not_source={sorted(expected - got)}"
                    )
            if domain is None and len(avail_schemas) == len(ALL_DOMAINS):
                unknown_mat = sorted(t for t in mat_tables if t not in table_to_domain)
                if unknown_mat:
                    errors.append(f"finlab_canonical_materializer.py references unknown table(s): {unknown_mat}")

    return {
        "ok": len(errors) == 0,
        "checks_run": checks_run,
        "errors": errors,
    }


def _compute_py_closure_with_relative(
    repo_root: Path,
    entry_rel: str,
    *,
    edges_cache: dict[str, list[Path]] | None = None,
) -> set[str]:
    """Like `slw._compute_py_closure` but also resolves relative `from .mod import ...` imports."""
    entry = repo_root / entry_rel
    if not entry.is_file():
        return set()
    cache = edges_cache if edges_cache is not None else {}
    seen: set[str] = set()
    queue: deque[Path] = deque([entry])
    while queue:
        cur = queue.popleft()
        rel = cur.relative_to(repo_root).as_posix()
        if rel in seen:
            continue
        seen.add(rel)
        if rel in cache:
            neighbors = cache[rel]
        else:
            neighbors = []
            try:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", SyntaxWarning)
                    tree = ast.parse(
                        cur.read_text(encoding="utf-8-sig", errors="replace"),
                        filename=str(cur),
                    )
            except SyntaxError:
                cache[rel] = []
                continue
            seen_edges: set[str] = set()

            def _add_candidate(cand: Path) -> None:
                if cand.is_file():
                    cand_rel = cand.relative_to(repo_root).as_posix()
                    if cand_rel not in seen_edges:
                        seen_edges.add(cand_rel)
                        neighbors.append(cand)

            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        parts = alias.name.split(".")
                        for root_base in (repo_root / "ml-controller", repo_root):
                            for n in (len(parts), len(parts) - 1):
                                if n > 0:
                                    _add_candidate(root_base.joinpath(*parts[:n]).with_suffix(".py"))
                                    _add_candidate(root_base.joinpath(*parts[:n], "__init__.py"))
                elif isinstance(node, ast.ImportFrom):
                    if node.level and node.level > 0:
                        base_dir = cur.parent
                        for _ in range(node.level - 1):
                            base_dir = base_dir.parent
                        sub_parts = (node.module or "").split(".") if node.module else []
                        if sub_parts:
                            _add_candidate(base_dir.joinpath(*sub_parts).with_suffix(".py"))
                            _add_candidate(base_dir.joinpath(*sub_parts, "__init__.py"))
                        for alias in node.names:
                            if alias.name == "*":
                                continue
                            full_parts = [*sub_parts, alias.name]
                            _add_candidate(base_dir.joinpath(*full_parts).with_suffix(".py"))
                            _add_candidate(base_dir.joinpath(*full_parts, "__init__.py"))
                    elif node.module:
                        mods = [node.module, *(f"{node.module}.{a.name}" for a in node.names if a.name != "*")]
                        for mod in mods:
                            parts = mod.split(".")
                            for root_base in (repo_root / "ml-controller", repo_root):
                                for n in (len(parts), len(parts) - 1):
                                    if n > 0:
                                        _add_candidate(root_base.joinpath(*parts[:n]).with_suffix(".py"))
                                        _add_candidate(root_base.joinpath(*parts[:n], "__init__.py"))
            cache[rel] = neighbors
        for nb in neighbors:
            nb_rel = nb.relative_to(repo_root).as_posix()
            if nb_rel not in seen:
                queue.append(nb)
    return seen


def compute_runtime_closures(repo_root: Path) -> dict[str, Any]:
    """Compute TS and Python import/execution closures once and reuse across all 7 domains."""
    worker_cl = slw._compute_ts_closure(repo_root, "worker/src/index.ts")
    monitoring_cl = slw._compute_ts_closure(repo_root, "worker/src/monitoring/index.ts")
    nr_closures = {
        proc_name: slw._compute_ts_closure(repo_root, entry)
        for proc_name, entry in slw.NODE_RUNNER_ENTRYPOINTS.items()
    }
    py_edges_cache: dict[str, list[Path]] = {}
    ctrl_closures = {
        proc_name: _compute_py_closure_with_relative(repo_root, entry, edges_cache=py_edges_cache)
        for proc_name, entry in slw.CONTROLLER_PROCESS_ENTRYPOINTS.items()
    }
    # CR r2 F1(a) / Card #1027: `ml-controller/routers/external_evidence.py:88` dynamically loads
    # `tools.materialize_external_evidence_once` via importlib inside `controller:service`
    # (`Dockerfile:89` copies it into the controller image).
    for rel in sorted(EXTERNAL_EVIDENCE_CLIENT_FILES | EXTERNAL_EVIDENCE_DIRECT_REST_FILES):
        if (repo_root / rel).is_file() and "controller:service" in ctrl_closures:
            ctrl_closures["controller:service"].add(rel)

    # Modal job bridges split into their 3 distinct D1 execution paths (CR r1 F1 + CR r2 F1):
    # - Path A (`modal:finlab_backfill`): SQL built on Modal, sent to controller `/finlab/backfill/d1/*`
    #   (`controller_proxy`), with `modal_direct_rest(fallback)` when controller URL is unset.
    # - Path B (`modal:external_evidence` + `controller:service`): `tools/materialize_external_evidence_once.py`
    #   routes via shared `d1_client` / `client_for_domain` in controller (`controller_client`; PG-routed
    #   with lock) and runs supplemental follow-up in Modal (`modal_direct_rest`; fails closed when PG).
    # - Path C (`modal:strategy_mining`): invokes `ml-controller/strategy_mining_job_main.py` with
    #   `STRATEGY_MINING_D1_WORKER_ONLY="1"` -> Worker `strategyMiningGateway.ts` (`worker_gateway`),
    #   which strictly whitelists only the 6 strategy-mining tables (never monte_carlo/pbo).
    modal_finlab_cl = {
        rel for rel in sorted(FINLAB_CONTROLLER_PROXY_FILES) if (repo_root / rel).is_file()
    }
    modal_ext_ev_cl = {
        rel
        for rel in sorted(EXTERNAL_EVIDENCE_CLIENT_FILES | EXTERNAL_EVIDENCE_DIRECT_REST_FILES)
        if (repo_root / rel).is_file()
    }
    modal_mining_cl = {
        rel for rel in sorted(WORKER_GATEWAY_FILES) if (repo_root / rel).is_file()
    }
    return {
        "worker": worker_cl,
        "monitoring_worker": monitoring_cl,
        "node_runner": nr_closures,
        "controller": ctrl_closures,
        "modal": {
            "modal:finlab_backfill": modal_finlab_cl,
            "modal:external_evidence": modal_ext_ev_cl,
            "modal:strategy_mining": modal_mining_cl,
        },
    }


def _py_file_uses_shared_d1_client_writes(repo_root: Path | None, rel: str) -> bool:
    """Return True if a Python file invokes shared `d1_client`/`d1_domain_client` write calls (AST, ignoring comments)."""
    if repo_root is None:
        return False
    fp = repo_root / rel
    if not fp.is_file():
        return False
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SyntaxWarning)
            tree = ast.parse(fp.read_text(encoding="utf-8-sig", errors="replace"), filename=str(fp))
    except SyntaxError:
        return False
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            fn = node.func
            if isinstance(fn, ast.Name) and fn.id in {"client_for_domain", "DomainD1Client", "client_proxy_for_domain"}:
                return True
            if isinstance(fn, ast.Attribute) and fn.attr in {
                "execute",
                "batch_execute",
                "atomic_batch_execute",
                "_raw_batch_execute",
                "_post",
            }:
                if isinstance(fn.value, ast.Name) and fn.value.id in {"d1_client", "d1_domain_client"}:
                    return True
    return False


def _classify_d1_execution_paths_for_file(
    rel: str,
    closures: dict[str, Any],
    *,
    repo_root: Path | None = None,
) -> list[str]:
    """Return sorted exact D1 execution path(s) for writes in `rel` (CR r1 F1 + CR r2 F1)."""
    # Path A: FinLab backfill -> controller `/finlab/backfill/d1/*` proxy + direct REST fallback.
    if rel in FINLAB_CONTROLLER_PROXY_FILES:
        return ["controller_proxy", "modal_direct_rest(fallback)"]
    # Path B (Card #1027): External evidence -> invoked by BOTH controller `/external-evidence/materialize`
    # (daily primary via importlib -> shared `d1_client`, `controller_client`) and Modal (`modal_direct_rest`).
    if rel in EXTERNAL_EVIDENCE_CLIENT_FILES:
        return ["controller_client", "modal_direct_rest"]
    if rel in EXTERNAL_EVIDENCE_DIRECT_REST_FILES:
        return ["controller_direct_rest", "modal_direct_rest"]
    # Path C: Strategy mining -> Worker `strategyMiningGateway.ts` (enforced on both Modal and Cloud Run).
    if rel in WORKER_GATEWAY_FILES:
        return ["worker_gateway"]
    # CR r2 F1(b): controller services with their own direct `/d1/database/` HTTP client.
    if rel in CONTROLLER_DIRECT_REST_FILES:
        res = ["controller_direct_rest"]
        if _py_file_uses_shared_d1_client_writes(repo_root, rel):
            res.append("controller_client")
        return sorted(res)

    paths: set[str] = set()
    if rel in closures.get("worker", set()):
        paths.add("worker_binding")
    elif rel.startswith("worker/src/") and not rel.startswith(("worker/src/monitoring/", "worker/src/node-runner/")):
        paths.add("worker_binding")

    nr_closures = closures.get("node_runner", {})
    if rel in nr_closures.get("node:screener", set()) or rel in nr_closures.get("node:s12", set()):
        paths.add("node_runner")

    ctrl_closures = closures.get("controller", {})
    # Exclude `controller:strategy-mining-research` when checking controller_client:
    # strategy-mining-research sets STRATEGY_MINING_D1_WORKER_ONLY=1 and its gateway only allows
    # the 6 strategy-mining tables (written inside WORKER_GATEWAY_FILES above).
    in_non_mining_ctrl = any(
        rel in cl for proc, cl in ctrl_closures.items() if proc != "controller:strategy-mining-research"
    )
    if in_non_mining_ctrl or rel.startswith("ml-controller/pg_mirror/"):
        paths.add("controller_client")
    elif rel.startswith(("ml-controller/services/", "ml-controller/routers/", "ml-controller/main.py")):
        paths.add("controller_client")

    if not paths:
        if rel.startswith(("tools/", "scripts/", "ml-controller/scripts/", "worker/scripts/", "shioaji-research/")):
            paths.add("tools_only")
        else:
            paths.add("tools_only")

    result = sorted(paths)
    for p in result:
        if p not in ALLOWED_D1_EXECUTION_PATHS:
            raise ValueError(f"Invalid d1_execution_path {p!r} for {rel}")
    return result


def _classify_runtimes_for_file(rel: str, closures: dict[str, Any]) -> list[str]:
    """Return sorted logical runtime names associated with `rel`."""
    if rel in FINLAB_CONTROLLER_PROXY_FILES:
        # Initiated on Modal, executed by controller `/finlab/backfill/d1/*` (fallback: Modal direct REST).
        return ["controller", "ml_service"]
    if rel in EXTERNAL_EVIDENCE_CLIENT_FILES or rel in EXTERNAL_EVIDENCE_DIRECT_REST_FILES:
        # Daily primary executed in controller (`/external-evidence/materialize` via importlib);
        # secondary caller in Modal (`_write_external_evidence_to_d1`).
        return ["controller", "ml_service"]
    if rel in WORKER_GATEWAY_FILES:
        # Initiated on Modal / Cloud Run alternate job, executed by Worker strategyMiningGateway.ts.
        return ["controller", "ml_service", "worker"]
    if rel in CONTROLLER_DIRECT_REST_FILES:
        return ["controller"]

    runtimes: set[str] = set()
    if rel in closures.get("worker", set()):
        runtimes.add("worker")
    elif rel.startswith("worker/src/") and not rel.startswith(("worker/src/monitoring/", "worker/src/node-runner/")):
        runtimes.add("worker")

    nr_closures = closures.get("node_runner", {})
    if rel in nr_closures.get("node:screener", set()) or rel in nr_closures.get("node:s12", set()):
        runtimes.add("node_runner")

    ctrl_closures = closures.get("controller", {})
    in_non_mining_ctrl = any(
        rel in cl for proc, cl in ctrl_closures.items() if proc != "controller:strategy-mining-research"
    )
    if in_non_mining_ctrl or rel.startswith("ml-controller/pg_mirror/"):
        runtimes.add("controller")
    elif rel.startswith(("ml-controller/services/", "ml-controller/routers/", "ml-controller/main.py")):
        runtimes.add("controller")

    if rel.startswith("ml-service/"):
        runtimes.add("ml_service")

    if not runtimes:
        if rel.startswith(("tools/", "scripts/", "ml-controller/scripts/", "worker/scripts/", "shioaji-research/")):
            runtimes.add("tools_scripts")
        elif rel.startswith("worker/src/monitoring/"):
            runtimes.add("monitoring_worker")
        else:
            runtimes.add("other")

    return sorted(runtimes)


def _resolve_dynamic_entry_for_domain(
    key: tuple[str, str, str],
    domain: str,
    domain_tables: set[str],
    shadow_backfill_tables: dict[str, list[str]],
) -> dict[str, Any] | None:
    meta = MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS.get(key)
    if meta is None:
        return None
    raw_targets = meta["targets_by_domain"]
    if raw_targets == "__SHADOW_BACKFILL_TABLES__":
        resolved = sorted(t for t in shadow_backfill_tables.get(domain, []) if t in domain_tables)
    else:
        resolved = sorted(t for t in raw_targets.get(domain, []) if t in domain_tables)
    writes_domain = len(resolved) > 0
    return {
        "writes_domain_db": writes_domain,
        "resolved_domain_tables": resolved,
        "resolution_category": meta["resolution_category"] if writes_domain else f"other_domain_or_non_prod:{meta['resolution_category']}",
        "is_retention": bool(meta["is_retention"]),
        "is_retired_migration_helper": bool(meta.get("is_retired_migration_helper", False)),
        "retention_reason": meta["retention_reason"],
        "evidence": meta["evidence"],
    }


def _verify_monitoring_worker_read_only(repo_root: Path) -> dict[str, Any]:
    """Verify `worker/src/monitoring/env.ts` wraps all 7 domain D1 bindings with `readOnlyD1`."""
    env_ts = repo_root / "worker" / "src" / "monitoring" / "env.ts"
    ro_ts = repo_root / "worker" / "src" / "monitoring" / "readOnlyD1.ts"
    if not env_ts.is_file() or not ro_ts.is_file():
        return {
            "is_read_only": False,
            "reason": "Missing worker/src/monitoring/env.ts or readOnlyD1.ts",
            "covered_bindings": [],
        }
    env_src = env_ts.read_text(encoding="utf-8-sig")
    ro_src = ro_ts.read_text(encoding="utf-8-sig")
    required_bindings = [meta["ts_binding"] for meta in DOMAIN_BINDING_META.values()]
    d1_list_match = re.search(r"D1_BINDINGS\s*=\s*\[([^\]]+)\]", env_src)
    covered = re.findall(r"'([A-Z_]+)'", d1_list_match.group(1)) if d1_list_match else []
    missing = [b for b in required_bindings if b not in covered]
    wraps_all = "readOnlyD1(db, name, ledger)" in env_src and "assertReadOnlySql" in ro_src
    forbids_exec_dump = "exec() is not allowed" in ro_src and "dump() is not allowed" in ro_src
    ok = not missing and wraps_all and forbids_exec_dump
    return {
        "is_read_only": ok,
        "covered_bindings": covered,
        "missing_bindings": missing,
        "wraps_all_in_readOnlyD1": wraps_all,
        "forbids_exec_dump": forbids_exec_dump,
        "evidence": [
            "worker/src/monitoring/env.ts:50-59 (D1_BINDINGS wraps all 7 domain D1 bindings + legacy DB in readOnlyD1)",
            "worker/src/monitoring/readOnlyD1.ts:66-133 (assertReadOnlySql enforces SELECT/WITH/EXPLAIN only; exec/dump throw ReadOnlyViolation)",
        ],
    }


def _classify_context_extended(rel: str, nr_closures: dict[str, set[str]]) -> str:
    if rel.startswith("worker/scripts/"):
        return "T1"
    return slw._classify_context(rel, nr_closures)


def scan_domain_writers(
    repo_root: Path,
    domain: str,
    *,
    scan_roots: tuple[str, ...] = EXTENDED_SCAN_ROOTS,
    include_closures: bool = True,
    closures: dict[str, Any] | None = None,
    shadow_backfill_tables: dict[str, list[str]] | None = None,
) -> dict[str, Any]:
    """Run static + dynamic writer scan for a single domain.

    For `domain == "learning"`, delegates directly to `scan_learning_writers.scan_learning_writers`
    so the existing S1-0 learning inventory schema and behavior remain 100% unchanged.
    """
    if domain == "learning":
        return slw.scan_learning_writers(
            repo_root,
            scan_roots=slw.DEFAULT_SCAN_ROOTS,
            include_closures=include_closures,
        )
    if domain not in DOMAIN_BINDING_META:
        raise ValueError(f"Unknown domain: {domain!r}")

    schema_info = load_domain_schema_info(repo_root, domain)
    domain_tables: set[str] = schema_info["tables"]
    rowid_alias_tables: dict[str, str] = schema_info["rowid_alias_tables"]

    eff_closures: dict[str, Any] = closures if closures is not None else (
        compute_runtime_closures(repo_root) if include_closures else {}
    )
    nr_closures: dict[str, set[str]] = eff_closures.get("node_runner", {})

    if shadow_backfill_tables is None:
        all_domain_tables = {domain: domain_tables}
        shadow_backfill_tables = _parse_shadow_backfill_tables_by_domain(repo_root, all_domain_tables)

    static_writers: list[dict[str, Any]] = []
    dynamic_writers: list[dict[str, Any]] = []

    for d in scan_roots:
        root_d = repo_root / d
        if not root_d.exists():
            continue
        for base, dirnames, files in os.walk(root_d):
            dirnames[:] = sorted(dn for dn in dirnames if dn not in slw.WALK_SKIP_DIRS)
            for fname in sorted(files):
                p = Path(base) / fname
                rel = p.relative_to(repo_root).as_posix()
                if not fname.endswith(slw.SCAN_EXTENSIONS) or slw.SKIP_PATH_RE.search(rel):
                    continue
                txt = p.read_text(encoding="utf-8-sig", errors="replace")
                for m in slw.STATIC_OR_DYNAMIC_SQL_RE.finditer(txt):
                    verb = re.sub(r"\s+", " ", m.group(1).upper())
                    target = m.group(2)
                    concat_marker = m.group(3)
                    is_concat = concat_marker is not None
                    is_dynamic = is_concat or bool(target and (target.startswith("$") or target.startswith("{")))
                    line = txt.count("\n", 0, m.start()) + 1
                    seg = txt[m.end():m.end() + 180]
                    if verb.startswith("UPDATE"):
                        if is_concat:
                            if not re.search(r"\bSET\b", seg, re.I):
                                continue
                        elif not re.search(
                            r'^\s*["`\]]?(?:\s*\.\s*["`\[]?(?:[A-Za-z_][A-Za-z0-9_]*|\$\{[^}]+\}|\{[^}]+\})["`\]]?)?\s*(?:AS\s+\w+\s+)?SET\b',
                            seg,
                            re.I | re.S,
                        ):
                            continue

                    if is_dynamic:
                        expr = "<concat>" if is_concat else str(target)
                        snippet = slw._extract_statement_snippet(txt, m.start(), m.end())
                        dyn_feats = slw._detect_sql_features(verb, snippet)
                        runtimes = _classify_runtimes_for_file(rel, eff_closures) if include_closures else []
                        exec_paths = (
                            _classify_d1_execution_paths_for_file(rel, eff_closures, repo_root=repo_root)
                            if include_closures
                            else []
                        )
                        key = (rel, verb, expr)
                        res = _resolve_dynamic_entry_for_domain(key, domain, domain_tables, shadow_backfill_tables)
                        if res is None and rel.startswith("ml-controller/pg_mirror/"):
                            dynamic_writers.append(
                                {
                                    "file": rel,
                                    "line": line,
                                    "verb": verb,
                                    "expr": expr,
                                    "context": _classify_context_extended(rel, nr_closures),
                                    "runtimes": runtimes,
                                    "d1_execution_path": exec_paths,
                                    "writes_domain_db": False,
                                    "resolved_domain_tables": [],
                                    "resolution_category": "pg_mirror_pg_side_sql",
                                    "is_retention": False,
                                    "is_retired_migration_helper": False,
                                    "retention_reason": None,
                                    "sql_features": dyn_feats,
                                    "evidence": "ml-controller/pg_mirror/ PG-side mirror SQL (targets PostgreSQL, not D1)",
                                }
                            )
                        elif res is None:
                            dynamic_writers.append(
                                {
                                    "file": rel,
                                    "line": line,
                                    "verb": verb,
                                    "expr": expr,
                                    "context": _classify_context_extended(rel, nr_closures),
                                    "runtimes": runtimes,
                                    "d1_execution_path": exec_paths,
                                    "writes_domain_db": None,
                                    "resolved_domain_tables": [],
                                    "resolution_category": "UNRESOLVED",
                                    "is_retention": False,
                                    "is_retired_migration_helper": False,
                                    "retention_reason": None,
                                    "sql_features": dyn_feats,
                                    "evidence": "UNRESOLVED: new dynamic SQL write must be classified in MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS",
                                }
                            )
                        else:
                            dynamic_writers.append(
                                {
                                    "file": rel,
                                    "line": line,
                                    "verb": verb,
                                    "expr": expr,
                                    "context": _classify_context_extended(rel, nr_closures),
                                    "runtimes": runtimes,
                                    "d1_execution_path": exec_paths,
                                    "writes_domain_db": bool(res["writes_domain_db"]),
                                    "resolved_domain_tables": res["resolved_domain_tables"],
                                    "resolution_category": res["resolution_category"],
                                    "is_retention": bool(res["is_retention"]),
                                    "is_retired_migration_helper": bool(res["is_retired_migration_helper"]),
                                    "retention_reason": res["retention_reason"],
                                    "sql_features": dyn_feats,
                                    "evidence": res["evidence"],
                                }
                            )
                        continue

                    assert target is not None
                    tl = target.lower()
                    if tl not in domain_tables:
                        continue

                    snippet = slw._extract_statement_snippet(txt, m.start(), m.end())
                    feats = slw._detect_sql_features(verb, snippet)
                    is_multi, omits_ra, insert_shape = slw._check_multi_row_insert(
                        verb, tl, snippet, rowid_alias_tables
                    )
                    non_dom = NON_DOMAIN_DB_STATIC_SITES.get((domain, rel, verb, tl))
                    writes_domain_db = True if non_dom is None else bool(non_dom["writes_domain_db"])
                    non_domain_reason = None if non_dom is None else non_dom["non_domain_reason"]

                    ret_reason = RETENTION_STATIC_SITES_EXTENDED.get((domain, rel, verb, tl))
                    is_retention = ret_reason is not None
                    runtimes = _classify_runtimes_for_file(rel, eff_closures) if include_closures else []
                    exec_paths = (
                        _classify_d1_execution_paths_for_file(rel, eff_closures, repo_root=repo_root)
                        if include_closures
                        else []
                    )

                    static_writers.append(
                        {
                            "file": rel,
                            "line": line,
                            "verb": verb,
                            "table": tl,
                            "context": _classify_context_extended(rel, nr_closures),
                            "runtimes": runtimes,
                            "d1_execution_path": exec_paths,
                            "writes_domain_db": writes_domain_db,
                            "non_domain_reason": non_domain_reason,
                            "is_retention": is_retention,
                            "retention_reason": ret_reason,
                            "sql_features": feats,
                            "insert_shape": insert_shape,
                            "is_multi_row_insert": is_multi,
                            "omits_rowid_alias_pk": omits_ra,
                        }
                    )

    static_writers.sort(key=lambda r: (r["file"], r["line"], r["verb"], r["table"]))
    dynamic_writers.sort(key=lambda r: (r["file"], r["line"], r["verb"], r["expr"]))

    file_to_domain_tables: dict[str, set[str]] = defaultdict(set)
    for row in static_writers:
        if row["writes_domain_db"]:
            file_to_domain_tables[row["file"]].add(row["table"])
    for row in dynamic_writers:
        if row["writes_domain_db"]:
            for t in row["resolved_domain_tables"]:
                file_to_domain_tables[row["file"]].add(t)

    process_table_lists: dict[str, dict[str, Any]] = {}
    if include_closures:
        worker_cl = eff_closures.get("worker", set())
        worker_tables = sorted(
            {
                t
                for f, ts in file_to_domain_tables.items()
                if (f in worker_cl or (f.startswith("worker/src/") and not f.startswith(("worker/src/monitoring/", "worker/src/node-runner/"))))
                for t in ts
            }
        )
        process_table_lists["worker"] = {
            "entrypoint": "worker/src/index.ts",
            "runtime": "worker",
            "d1_execution_path": ["worker_binding"],
            "context": "W1",
            "runtime_domain_writes_possible": len(worker_tables) > 0,
            "tables": worker_tables,
        }
        mon_ro = _verify_monitoring_worker_read_only(repo_root)
        process_table_lists["monitoring_worker"] = {
            "entrypoint": "worker/src/monitoring/index.ts",
            "runtime": "monitoring_worker",
            "d1_execution_path": [],
            "context": "W2",
            "runtime_domain_writes_possible": not mon_ro["is_read_only"],
            "runtime_reason": (
                "worker/src/monitoring/env.ts:50-59 wraps all 7 domain bindings in readOnlyD1.ts (SELECT/WITH/EXPLAIN only)"
            ),
            "tables": [],
        }

        for proc_name, entry in slw.NODE_RUNNER_ENTRYPOINTS.items():
            cl = nr_closures.get(proc_name, set())
            static_cl_tables = sorted({t for f in cl for t in file_to_domain_tables.get(f, set())})
            if proc_name == "node:atomic":
                process_table_lists[proc_name] = {
                    "entrypoint": entry,
                    "runtime": "node_runner",
                    "d1_execution_path": [],
                    "context": "W3",
                    "runtime_domain_writes_possible": False,
                    "runtime_reason": (
                        "atomicPopulationJobMain.ts:19-45 binds only read-only OPS_DB with SELECT-only guard "
                        "(throws atomic_population_read_only on any non-SELECT SQL)"
                    ),
                    "tables": [],
                    "static_import_closure_tables": static_cl_tables,
                }
            elif proc_name == "node:native_paper":
                process_table_lists[proc_name] = {
                    "entrypoint": entry,
                    "runtime": "node_runner",
                    "d1_execution_path": [],
                    "context": "SEALED_NATIVE_HOST",
                    "runtime_domain_writes_possible": False,
                    "runtime_reason": (
                        "native_paper_sandbox.py executes strictly inside private sqlite3.connect(':memory:') "
                        "with clean_env stripping all CF/GCP credentials"
                    ),
                    "tables": [],
                    "static_import_closure_tables": static_cl_tables,
                }
            else:
                process_table_lists[proc_name] = {
                    "entrypoint": entry,
                    "runtime": "node_runner",
                    "d1_execution_path": ["node_runner"],
                    "context": "W3",
                    "runtime_domain_writes_possible": len(static_cl_tables) > 0,
                    "tables": static_cl_tables,
                }

        ctrl_closures = eff_closures.get("controller", {})
        for proc_name, entry in slw.CONTROLLER_PROCESS_ENTRYPOINTS.items():
            if proc_name == "controller:strategy-mining-research":
                # Enforced STRATEGY_MINING_D1_WORKER_ONLY="1" (deploy_ml_controller.sh:1442);
                # writes strictly through worker/src/lib/strategyMiningGateway.ts (`worker_gateway`).
                py_tables = sorted(
                    {t for f in WORKER_GATEWAY_FILES for t in file_to_domain_tables.get(f, set())}
                )
                proc_exec_path = ["worker_gateway"]
            else:
                py_cl = ctrl_closures.get(proc_name, set())
                py_writer_files = {f for f in py_cl if file_to_domain_tables.get(f)}
                py_tables = sorted({t for f in py_writer_files for t in file_to_domain_tables[f]})
                if proc_name == "controller:service" and domain == "ops":
                    pg_mirror_files = {
                        f for f, ts in file_to_domain_tables.items()
                        if f.startswith("ml-controller/pg_mirror/") and ts
                    }
                    py_writer_files |= pg_mirror_files
                    py_tables = sorted(
                        set(py_tables) | {t for f in pg_mirror_files for t in file_to_domain_tables[f]}
                    )
                if py_writer_files:
                    derived_paths: set[str] = set()
                    for wf in py_writer_files:
                        for ep in _classify_d1_execution_paths_for_file(wf, eff_closures, repo_root=repo_root):
                            if ep in {"controller_client", "controller_direct_rest"}:
                                derived_paths.add(ep)
                    proc_exec_path = sorted(derived_paths) if derived_paths else ["controller_client"]
                else:
                    proc_exec_path = ["controller_client"]
            entry_rec: dict[str, Any] = {
                "entrypoint": entry,
                "runtime": "controller",
                "d1_execution_path": proc_exec_path,
                "context": "C1" if proc_name == "controller:service" else "C2",
                "runtime_domain_writes_possible": len(py_tables) > 0
                or (
                    proc_name == "controller:screener-v2"
                    and len(process_table_lists["node:screener"]["tables"]) > 0
                )
                or (
                    proc_name == "controller:s12-structure-batch"
                    and len(process_table_lists["node:s12"]["tables"]) > 0
                ),
                "tables": py_tables,
            }
            if proc_name == "controller:screener-v2":
                entry_rec["node_child_process"] = "node:screener"
                entry_rec["node_child_tables"] = process_table_lists["node:screener"]["tables"]
            elif proc_name == "controller:s12-structure-batch":
                entry_rec["node_child_process"] = "node:s12"
                entry_rec["node_child_tables"] = process_table_lists["node:s12"]["tables"]
            process_table_lists[proc_name] = entry_rec

        # Modal runtime processes split by exact D1 execution path (CR r1 F1):
        modal_closures = eff_closures.get("modal", {})
        modal_finlab_tables = sorted(
            {t for f in modal_closures.get("modal:finlab_backfill", set()) for t in file_to_domain_tables.get(f, set())}
        )
        process_table_lists["modal:finlab_backfill"] = {
            "entrypoint": "ml-service/modal_app.py",
            "runtime": "ml_service",
            "d1_execution_path": ["controller_proxy", "modal_direct_rest(fallback)"],
            "context": "MODAL",
            "runtime_domain_writes_possible": len(modal_finlab_tables) > 0,
            "tables": modal_finlab_tables,
        }
        modal_ext_ev_tables = sorted(
            {t for f in modal_closures.get("modal:external_evidence", set()) for t in file_to_domain_tables.get(f, set())}
        )
        process_table_lists["modal:external_evidence"] = {
            "entrypoint": "ml-service/modal_app.py",
            "runtime": "ml_service",
            "d1_execution_path": ["modal_direct_rest"],
            "context": "MODAL",
            "runtime_domain_writes_possible": len(modal_ext_ev_tables) > 0,
            "tables": modal_ext_ev_tables,
        }
        modal_mining_tables = sorted(
            {t for f in modal_closures.get("modal:strategy_mining", set()) for t in file_to_domain_tables.get(f, set())}
        )
        process_table_lists["modal:strategy_mining"] = {
            "entrypoint": "ml-service/modal_strategy_mining_app.py",
            "runtime": "ml_service",
            "d1_execution_path": ["worker_gateway"],
            "context": "MODAL",
            "runtime_domain_writes_possible": len(modal_mining_tables) > 0,
            "tables": modal_mining_tables,
        }

    feature_counts: Counter[str] = Counter()
    for row in static_writers:
        if row["writes_domain_db"]:
            for feat in row["sql_features"]:
                feature_counts[feat] += 1
    for row in dynamic_writers:
        if row["writes_domain_db"]:
            for feat in row.get("sql_features", []):
                feature_counts[feat] += 1

    retention_writers = [
        {
            "kind": "static",
            "file": r["file"],
            "line": r["line"],
            "verb": r["verb"],
            "tables": [r["table"]],
            "reason": r["retention_reason"],
        }
        for r in static_writers
        if r["writes_domain_db"] and r["is_retention"]
    ] + [
        {
            "kind": "dynamic",
            "file": r["file"],
            "line": r["line"],
            "verb": r["verb"],
            "expr": r["expr"],
            "tables": r["resolved_domain_tables"],
            "reason": r["retention_reason"],
        }
        for r in dynamic_writers
        if r["writes_domain_db"] and r["is_retention"]
    ]

    multi_row_rowid_alias_omitted = [
        {
            "file": r["file"],
            "line": r["line"],
            "verb": r["verb"],
            "table": r["table"],
            "rowid_alias_pk": rowid_alias_tables[r["table"]],
            "insert_shape": r["insert_shape"],
        }
        for r in static_writers
        if r["writes_domain_db"] and r["omits_rowid_alias_pk"]
    ]
    multi_row_non_rowid_alias = [
        {
            "file": r["file"],
            "line": r["line"],
            "verb": r["verb"],
            "table": r["table"],
            "insert_shape": r["insert_shape"],
        }
        for r in static_writers
        if r["writes_domain_db"] and r["is_multi_row_insert"] and not r["omits_rowid_alias_pk"]
    ]

    active_static = [r for r in static_writers if r["writes_domain_db"]]
    active_dynamic = [r for r in dynamic_writers if r["writes_domain_db"]]
    written_tables = sorted(
        {r["table"] for r in active_static}
        | {t for r in active_dynamic for t in r["resolved_domain_tables"]}
    )
    unwritten_tables = sorted(domain_tables - set(written_tables))

    return {
        "schema_version": DOMAIN_INVENTORY_SCHEMA_VERSION,
        "domain": domain,
        "spec_ref": X2_SPEC_REF,
        "scan_roots": list(scan_roots),
        "table_count": len(domain_tables),
        "summary": {
            "static_writes_total": len(static_writers),
            "static_writes_domain_db": len(active_static),
            "static_files_domain_db": len({r["file"] for r in active_static}),
            "dynamic_writes_total": len(dynamic_writers),
            "dynamic_writes_domain_db": len(active_dynamic),
            "dynamic_unresolved_count": sum(1 for r in dynamic_writers if r["resolution_category"] == "UNRESOLVED"),
            "written_domain_tables_count": len(written_tables),
            "unwritten_domain_tables_count": len(unwritten_tables),
            "retention_write_sites_count": len(retention_writers),
            "multi_row_idless_rowid_alias_count": len(multi_row_rowid_alias_omitted),
        },
        "sql_feature_summary": dict(sorted(feature_counts.items())),
        "written_domain_tables": written_tables,
        "unwritten_domain_tables": unwritten_tables,
        "static_writers": static_writers,
        "dynamic_writers": dynamic_writers,
        "retention_writers": retention_writers,
        "process_table_lists": process_table_lists,
        "multi_row_idless_inserts": {
            "rowid_alias_tables": dict(sorted(rowid_alias_tables.items())),
            "rowid_alias_multi_row_idless_sites": multi_row_rowid_alias_omitted,
            "non_rowid_alias_multi_row_sites_count": len(multi_row_non_rowid_alias),
            "non_rowid_alias_multi_row_tables": sorted({r["table"] for r in multi_row_non_rowid_alias}),
        },
    }


def scan_forbidden_domain_d1_methods(repo_root: Path, domain: str) -> list[dict[str, Any]]:
    """Forbid `.exec(` and `.dump(` on `<domain>` D1 bindings in `worker/src`."""
    if domain == "learning":
        return slw.scan_forbidden_learning_d1_methods(repo_root)
    if domain not in DOMAIN_BINDING_META:
        raise ValueError(f"Unknown domain: {domain!r}")

    meta = DOMAIN_BINDING_META[domain]
    binding = meta["ts_binding"]
    env_var = meta["env_var"]
    schema_info = load_domain_schema_info(repo_root, domain)
    domain_tables: set[str] = schema_info["tables"]

    direct_binding_re = re.compile(
        rf"(?:\b\w+\.{re.escape(binding)}"
        rf"|\bdatabaseForDataDomain\s*\([^)]*['\"]{re.escape(domain)}['\"][^)]*\)"
        rf"|\bRestD1Database\.fromEnv\s*\(\s*['\"]{re.escape(env_var)}['\"]\s*\)"
        r"|\bdatabaseForTable\s*\([^,]+,\s*['\"]([a-z0-9_]+)['\"][^)]*\)"
        r")\s*(?:\?|!)?\.\s*(exec|dump)\s*\(",
        re.IGNORECASE | re.S,
    )
    assign_re = re.compile(
        r"\b(?:const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*(?::[^=]+)?=\s*"
        r"(?:await\s+)?(?:"
        rf"\w+\.{re.escape(binding)}\b"
        rf"|databaseForDataDomain\s*\([^)]*['\"]{re.escape(domain)}['\"][^)]*\)"
        rf"|RestD1Database\.fromEnv\s*\(\s*['\"]{re.escape(env_var)}['\"]\s*\)"
        r"|databaseForTable\s*\([^,]+,\s*['\"]([a-z0-9_]+)['\"]"
        r")",
        re.S,
    )
    destructure_re = re.compile(
        rf"(?:\b(?:const|let|var)\s*|\(\s*)\{{([^}}]*\b{re.escape(binding)}\b[^}}]*)\}}",
        re.S,
    )
    destructure_binding_re = re.compile(
        rf"\b{re.escape(binding)}\b(?:\s*:\s*([A-Za-z_$][A-Za-z0-9_$]*))?"
    )
    d1_param_re = re.compile(r"\b([A-Za-z_$][A-Za-z0-9_$]*)\s*:\s*D1Database\b")
    regex_var_re = re.compile(
        r"\b(?:const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*(?::\s*RegExp\s*)?=\s*(?:/|new\s+RegExp\b)"
    )
    domain_str_re = re.compile(rf"['\"]{re.escape(domain)}['\"]")
    tables_word_re = (
        re.compile(r"\b(?:" + "|".join(re.escape(t) for t in sorted(domain_tables)) + r")\b")
        if domain_tables
        else None
    )

    violations: list[dict[str, Any]] = []
    worker_src = repo_root / "worker" / "src"
    if not worker_src.exists():
        return violations

    for p in sorted(worker_src.rglob("*.ts")):
        rel = p.relative_to(repo_root).as_posix()
        if slw.SKIP_PATH_RE.search(rel):
            continue
        raw = p.read_text(encoding="utf-8-sig", errors="replace")
        cleaned = slw._strip_ts_comments_preserve_newlines(raw)

        for m in direct_binding_re.finditer(cleaned):
            tbl_arg = m.group(1)
            if tbl_arg and tbl_arg.lower() not in domain_tables:
                continue
            method = m.group(2).lower()
            line = cleaned.count("\n", 0, m.start()) + 1
            violations.append(
                {
                    "domain": domain,
                    "file": rel,
                    "line": line,
                    "method": method,
                    "kind": f"direct_{domain}_binding",
                    "excerpt": re.sub(r"\s+", " ", m.group(0))[:120],
                }
            )

        dom_vars: set[str] = set()
        for m in assign_re.finditer(cleaned):
            tbl_arg = m.group(2)
            if tbl_arg and tbl_arg.lower() not in domain_tables:
                continue
            dom_vars.add(m.group(1))
        for dm in destructure_re.finditer(cleaned):
            bm = destructure_binding_re.search(dm.group(1))
            if bm:
                dom_vars.add(bm.group(1) or binding)

        touches_domain = bool(
            dom_vars
            or binding in cleaned
            or domain_str_re.search(cleaned)
            or (tables_word_re is not None and tables_word_re.search(cleaned))
        )
        if touches_domain:
            regex_vars = {m.group(1) for m in regex_var_re.finditer(cleaned)}
            for m in d1_param_re.finditer(cleaned):
                vname = m.group(1)
                if vname not in regex_vars:
                    dom_vars.add(vname)

        if not dom_vars:
            continue

        var_alt = "|".join(re.escape(v) for v in sorted(dom_vars))
        call_re = re.compile(rf"(?<![.\w$])({var_alt})\s*(?:\?|!)?\.\s*(exec|dump)\s*\(")
        for m in call_re.finditer(cleaned):
            var_name = m.group(1)
            method = m.group(2).lower()
            line = cleaned.count("\n", 0, m.start()) + 1
            violations.append(
                {
                    "domain": domain,
                    "file": rel,
                    "line": line,
                    "method": method,
                    "kind": "aliased_or_typed_d1_binding",
                    "variable": var_name,
                    "excerpt": re.sub(r"\s+", " ", cleaned[max(0, m.start() - 20):m.end() + 40])[:120],
                }
            )

    dedup: dict[tuple[str, int, str], dict[str, Any]] = {}
    for v in violations:
        dedup[(v["file"], v["line"], v["method"])] = v
    return sorted(dedup.values(), key=lambda x: (x["file"], x["line"], x["method"]))


def _strip_line_field(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    stripped = [{k: v for k, v in rec.items() if k != "line"} for rec in records]
    stripped.sort(key=lambda item: json.dumps(item, sort_keys=True, ensure_ascii=False))
    return stripped


def _normalize_inventory_for_ratchet(inv: dict[str, Any]) -> dict[str, Any]:
    """Normalize an extended domain inventory for full equality comparison ignoring ONLY line numbers (CR r1 F2).

    Also ignores `pg_mirror_pg_side_sql` dynamic entries (governed separately by S1-0 pg_mirror ratchet)
    and adjusts `summary.dynamic_writes_total` accordingly so PG-side SQL changes in `ml-controller/pg_mirror/`
    do not cause unrelated churn while every domain field is strictly enforced.
    """
    raw_dyn = inv.get("dynamic_writers") or []
    filtered_dyn = [r for r in raw_dyn if r.get("resolution_category") != "pg_mirror_pg_side_sql"]
    summary = dict(inv.get("summary") or {})
    if "dynamic_writes_total" in summary:
        summary["dynamic_writes_total"] = len(filtered_dyn)

    mri = dict(inv.get("multi_row_idless_inserts") or {})
    if "rowid_alias_multi_row_idless_sites" in mri:
        mri["rowid_alias_multi_row_idless_sites"] = _strip_line_field(
            list(mri.get("rowid_alias_multi_row_idless_sites") or [])
        )

    return {
        "schema_version": inv.get("schema_version"),
        "domain": inv.get("domain"),
        "spec_ref": inv.get("spec_ref"),
        "scan_roots": list(inv.get("scan_roots") or []),
        "table_count": inv.get("table_count"),
        "summary": summary,
        "sql_feature_summary": dict(inv.get("sql_feature_summary") or {}),
        "written_domain_tables": list(inv.get("written_domain_tables") or []),
        "unwritten_domain_tables": list(inv.get("unwritten_domain_tables") or []),
        "static_writers": _strip_line_field(list(inv.get("static_writers") or [])),
        "dynamic_writers": _strip_line_field(filtered_dyn),
        "retention_writers": _strip_line_field(list(inv.get("retention_writers") or [])),
        "process_table_lists": inv.get("process_table_lists") or {},
        "multi_row_idless_inserts": mri,
    }


def check_domain_inventory_ratchet(
    repo_root: Path,
    domain: str,
    inventory_path: Path | None = None,
    *,
    include_closures: bool = True,
    closures: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Verify committed `<domain>_writer_inventory.json` against full live repo scan (ignoring ONLY line numbers)."""
    if domain == "learning":
        return slw.check_inventory_ratchet(
            repo_root,
            inventory_path=inventory_path,
            include_closures=include_closures,
        )
    if domain not in DOMAIN_BINDING_META:
        raise ValueError(f"Unknown domain: {domain!r}")

    ipath = inventory_path or (repo_root / "scripts" / "cloudsql" / DOMAIN_BINDING_META[domain]["inventory_file"])
    if not ipath.is_file():
        return {"ok": False, "domain": domain, "errors": [f"Missing {domain} writer inventory: {ipath}"]}

    committed = json.loads(ipath.read_text(encoding="utf-8"))
    if committed.get("schema_version") != DOMAIN_INVENTORY_SCHEMA_VERSION:
        return {
            "ok": False,
            "domain": domain,
            "errors": [f"Inventory schema_version mismatch for {domain}: {committed.get('schema_version')}"],
        }
    if committed.get("domain") != domain:
        return {
            "ok": False,
            "domain": domain,
            "errors": [f"Inventory domain mismatch: expected {domain}, got {committed.get('domain')}"],
        }

    live = scan_domain_writers(
        repo_root,
        domain,
        include_closures=include_closures,
        closures=closures,
    )
    errors: list[str] = []

    # 1. Explicit high-signal diagnostics for unregistered static/dynamic writers & unresolved dynamic writes.
    live_static = Counter((r["file"], r["verb"], r["table"]) for r in live["static_writers"])
    reg_static = Counter((r["file"], r["verb"], r["table"]) for r in committed.get("static_writers", []))
    for key, live_cnt in sorted(live_static.items()):
        reg_cnt = reg_static.get(key, 0)
        if live_cnt > reg_cnt:
            errors.append(
                f"Unregistered static {domain} writer: file={key[0]} verb={key[1]} table={key[2]} "
                f"(live={live_cnt}, registered={reg_cnt})"
            )

    for row in live["dynamic_writers"]:
        if row["resolution_category"] == "UNRESOLVED":
            errors.append(
                f"Unresolved dynamic SQL write ({domain}): {row['file']}:{row['line']} {row['verb']} {row['expr']}"
            )
    live_dyn_checked = [
        r for r in live["dynamic_writers"] if r["resolution_category"] != "pg_mirror_pg_side_sql"
    ]
    reg_dyn_checked = [
        r for r in committed.get("dynamic_writers", []) if r.get("resolution_category") != "pg_mirror_pg_side_sql"
    ]
    live_dyn = Counter((r["file"], r["verb"], r["expr"]) for r in live_dyn_checked)
    reg_dyn = Counter((r["file"], r["verb"], r["expr"]) for r in reg_dyn_checked)
    for key, live_cnt in sorted(live_dyn.items()):
        reg_cnt = reg_dyn.get(key, 0)
        if live_cnt > reg_cnt:
            errors.append(
                f"Unregistered dynamic SQL write ({domain}): file={key[0]} verb={key[1]} expr={key[2]} "
                f"(live={live_cnt}, registered={reg_cnt})"
            )

    # 2. Live schema table coverage parity.
    schema_tables = load_domain_schema_info(repo_root, domain)["tables"]
    live_written = set(live["written_domain_tables"])
    live_unwritten = set(live["unwritten_domain_tables"])
    if not live_written.isdisjoint(live_unwritten) or (live_written | live_unwritten) != schema_tables:
        errors.append(f"Live table partition mismatch for {domain}")
    committed_tables = set(committed.get("written_domain_tables", [])) | set(
        committed.get("unwritten_domain_tables", [])
    )
    if committed_tables != schema_tables:
        errors.append(
            f"Committed table set drift for {domain}: "
            f"missing={sorted(schema_tables - committed_tables)} extra={sorted(committed_tables - schema_tables)}"
        )

    # 3. Live process_table_lists granular drift diagnostics.
    if include_closures:
        live_ptl = live.get("process_table_lists") or {}
        reg_ptl = committed.get("process_table_lists") or {}
        if not reg_ptl:
            errors.append(f"Committed {domain} inventory missing `process_table_lists`")
        else:
            for proc_name, live_rec in sorted(live_ptl.items()):
                reg_rec = reg_ptl.get(proc_name)
                if not isinstance(reg_rec, dict):
                    errors.append(f"{domain}.process_table_lists missing process `{proc_name}`")
                    continue
                if bool(live_rec.get("runtime_domain_writes_possible")) != bool(
                    reg_rec.get("runtime_domain_writes_possible")
                ):
                    errors.append(
                        f"{domain}.process_table_lists[{proc_name}].runtime_domain_writes_possible drift: "
                        f"live={live_rec.get('runtime_domain_writes_possible')} "
                        f"committed={reg_rec.get('runtime_domain_writes_possible')}"
                    )
                live_tbls_list = list(live_rec.get("tables") or [])
                reg_tbls_list = list(reg_rec.get("tables") or [])
                if len(reg_tbls_list) != len(set(reg_tbls_list)):
                    errors.append(f"{domain}.process_table_lists[{proc_name}].tables contains duplicates")
                live_tbls = set(live_tbls_list)
                reg_tbls = set(reg_tbls_list)
                if live_tbls != reg_tbls:
                    errors.append(
                        f"{domain}.process_table_lists[{proc_name}].tables drift: "
                        f"added={sorted(live_tbls - reg_tbls)} removed={sorted(reg_tbls - live_tbls)}"
                    )
                if "node_child_tables" in live_rec or "node_child_tables" in reg_rec:
                    live_child = set(live_rec.get("node_child_tables") or [])
                    reg_child = set(reg_rec.get("node_child_tables") or [])
                    if live_child != reg_child:
                        errors.append(
                            f"{domain}.process_table_lists[{proc_name}].node_child_tables drift: "
                            f"added={sorted(live_child - reg_child)} removed={sorted(reg_child - live_child)}"
                        )
            extra_committed = sorted(set(reg_ptl.keys()) - set(live_ptl.keys()))
            if extra_committed:
                errors.append(f"{domain}.process_table_lists has stale unknown process(es): {extra_committed}")

    # 4. CR r1 F2: full committed-vs-live inventory equality comparison ignoring ONLY line numbers.
    norm_live = _normalize_inventory_for_ratchet(live)
    norm_comm = _normalize_inventory_for_ratchet(committed)
    for section in (
        "schema_version",
        "domain",
        "spec_ref",
        "scan_roots",
        "table_count",
        "summary",
        "sql_feature_summary",
        "written_domain_tables",
        "unwritten_domain_tables",
        "static_writers",
        "dynamic_writers",
        "retention_writers",
        "process_table_lists",
        "multi_row_idless_inserts",
    ):
        if norm_comm.get(section) != norm_live.get(section):
            errors.append(
                f"Full-inventory ratchet drift in {domain}.{section} "
                f"(committed differs from live scan; only line numbers are ignored)"
            )

    # 5. CR r1 F3: verify hardcoded dynamic table lists still match live source files.
    src_check = verify_dynamic_table_lists_match_source(repo_root, domain=domain)
    errors.extend(src_check["errors"])

    # 5b. CR r2 F1: verify every direct `/d1/database/` writer in ml-controller/ is tagged `controller_direct_rest`.
    cdr_check = verify_controller_direct_rest_classification(repo_root, closures=closures)
    errors.extend(cdr_check["errors"])

    # 6. Forbidden .exec() / .dump() check on this domain's D1 binding.
    exec_dump = scan_forbidden_domain_d1_methods(repo_root, domain)
    for v in exec_dump:
        errors.append(
            f"Forbidden {domain} D1 method `.{v['method']}(`: {v['file']}:{v['line']} ({v['kind']})"
        )

    return {
        "ok": len(errors) == 0,
        "domain": domain,
        "errors": errors,
        "live_static_count": len(live["static_writers"]),
        "registered_static_count": len(committed.get("static_writers", [])),
        "live_dynamic_count": len(live["dynamic_writers"]),
        "registered_dynamic_count": len(committed.get("dynamic_writers", [])),
        "forbidden_exec_dump_count": len(exec_dump),
        "live_inventory": live,
    }


def verify_controller_direct_rest_classification(
    repo_root: Path,
    *,
    closures: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """CR r2 F1 #4: scan `ml-controller/` (and dynamically imported `tools.*` modules) for any
    file that BOTH writes SQL DML AND builds a `/d1/database/` URL directly, and fail closed
    if it is not classified with `controller_direct_rest`."""
    ctrl_dir = repo_root / "ml-controller"
    if not ctrl_dir.is_dir():
        return {"ok": True, "direct_rest_writer_files": [], "errors": []}

    eff_closures = closures if closures is not None else {}
    candidate_rels: set[str] = set()
    importlib_tools_re = re.compile(r"importlib\.import_module\(\s*['\"](tools\.[A-Za-z0-9_.]+)['\"]\s*\)")

    for base, dirnames, files in os.walk(ctrl_dir):
        dirnames[:] = sorted(dn for dn in dirnames if dn not in slw.WALK_SKIP_DIRS)
        for fname in sorted(files):
            if not fname.endswith(".py"):
                continue
            p = Path(base) / fname
            rel = p.relative_to(repo_root).as_posix()
            if slw.SKIP_PATH_RE.search(rel) or rel.startswith("ml-controller/scripts/"):
                continue
            if rel == "ml-controller/services/d1_client.py":
                continue
            candidate_rels.add(rel)
            raw_txt = p.read_text(encoding="utf-8-sig", errors="replace")
            for m in importlib_tools_re.finditer(raw_txt):
                mod_path = repo_root.joinpath(*m.group(1).split(".")).with_suffix(".py")
                if mod_path.is_file():
                    candidate_rels.add(mod_path.relative_to(repo_root).as_posix())

    direct_rest_writers: list[str] = []
    errors: list[str] = []

    for rel in sorted(candidate_rels):
        fp = repo_root / rel
        raw = fp.read_text(encoding="utf-8-sig", errors="replace")
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
                tree = ast.parse(raw, filename=str(fp))
        except SyntaxError:
            continue
        non_doc_strings = [s for _ln, s in slw._ast_non_docstring_strings(tree)]
        has_direct_url = any("/d1/database/" in s for s in non_doc_strings)
        if not has_direct_url:
            continue
        has_dml = False
        for s in non_doc_strings:
            for m in slw.STATIC_OR_DYNAMIC_SQL_RE.finditer(s):
                verb = re.sub(r"\s+", " ", m.group(1).upper())
                if verb.startswith("UPDATE"):
                    seg = s[m.end():m.end() + 180]
                    if not re.search(r"\bSET\b", seg, re.I):
                        continue
                has_dml = True
                break
            if has_dml:
                break
        if not has_dml:
            continue

        direct_rest_writers.append(rel)
        paths = _classify_d1_execution_paths_for_file(rel, eff_closures, repo_root=repo_root)
        if "controller_direct_rest" not in paths:
            errors.append(
                f"CR r2 F1 violation: `{rel}` writes SQL DML and builds `/d1/database/` URL directly "
                f"but is missing `controller_direct_rest` in d1_execution_path (got {paths})"
            )

    return {
        "ok": len(errors) == 0,
        "direct_rest_writer_files": direct_rest_writers,
        "errors": errors,
    }


def scan_all_domain_readers(
    repo_root: Path,
    domain_tables_map: dict[str, set[str]],
    closures: dict[str, Any],
    *,
    scan_roots: tuple[str, ...] = EXTENDED_SCAN_ROOTS,
) -> dict[tuple[str, str], set[str]]:
    """Scan SQL SELECT/FROM/JOIN readers across all 7 domains and classify by runtime.

    Explicitly excludes `DELETE FROM <table>` so pure DELETE sites are not miscounted as readers.
    """
    table_to_domains: dict[str, list[str]] = defaultdict(list)
    for dom, tbls in domain_tables_map.items():
        for t in tbls:
            table_to_domains[t].append(dom)

    worker_cl = closures.get("worker", set())
    monitoring_cl = closures.get("monitoring_worker", set())
    nr_closures = closures.get("node_runner", {})
    ctrl_closures = closures.get("controller", {})
    ctrl_all = set().union(*ctrl_closures.values()) if ctrl_closures else set()
    modal_closures = closures.get("modal", {})
    modal_all = set().union(*modal_closures.values()) if modal_closures else set()

    readers: dict[tuple[str, str], set[str]] = defaultdict(set)

    for d in scan_roots:
        root_d = repo_root / d
        if not root_d.exists():
            continue
        for base, dirnames, files in os.walk(root_d):
            dirnames[:] = sorted(dn for dn in dirnames if dn not in slw.WALK_SKIP_DIRS)
            for fname in sorted(files):
                p = Path(base) / fname
                rel = p.relative_to(repo_root).as_posix()
                if not fname.endswith(slw.SCAN_EXTENSIONS) or slw.SKIP_PATH_RE.search(rel):
                    continue
                txt = p.read_text(encoding="utf-8-sig", errors="replace")
                if fname.endswith((".ts", ".js", ".mjs")):
                    txt = slw._strip_ts_comments_preserve_newlines(txt)
                cleaned = _DELETE_FROM_RE.sub("DELETE_REMOVED ", txt)
                matched_tables: set[str] = set()
                for m in _SQL_READ_TABLE_RE.finditer(cleaned):
                    tl = m.group(1).lower()
                    if tl in table_to_domains:
                        matched_tables.add(tl)
                if not matched_tables:
                    continue

                rts: set[str] = set()
                if rel in worker_cl:
                    rts.add("worker")
                if rel in monitoring_cl or rel.startswith("worker/src/monitoring/"):
                    rts.add("monitoring_worker")
                if (
                    rel in nr_closures.get("node:screener", set())
                    or rel in nr_closures.get("node:s12", set())
                    or rel in nr_closures.get("node:atomic", set())
                ):
                    rts.add("node_runner")
                if rel in ctrl_all or rel.startswith(("ml-controller/services/", "ml-controller/routers/", "ml-controller/pg_mirror/")):
                    rts.add("controller")
                if rel.startswith("ml-service/") or rel in modal_all:
                    rts.add("ml_service")
                if not rts and rel.startswith(("tools/", "scripts/", "ml-controller/scripts/", "worker/scripts/", "shioaji-research/")):
                    rts.add("tools_scripts")

                for tl in matched_tables:
                    for dom in table_to_domains[tl]:
                        readers[(dom, tl)].update(rts)
    return readers


def _classify_multi_writer_pattern(
    primary_paths: set[str],
    business_paths: set[str],
    retention_only_paths: set[str],
) -> str:
    if len(primary_paths) <= 1:
        return "none"
    if len(business_paths) == 1 and retention_only_paths:
        biz = next(iter(business_paths))
        rets = "+".join(sorted(retention_only_paths))
        return f"business({biz})+retention_only({rets})"
    if primary_paths == {"worker_binding", "node_runner"}:
        return "shared_ts_worker_and_node_runner"
    return "cross_path:" + "+".join(sorted(primary_paths))


def build_owner_matrices_and_audit(
    repo_root: Path,
    *,
    closures: dict[str, Any] | None = None,
    inventories: dict[str, dict[str, Any]] | None = None,
    domains: tuple[str, ...] | list[str] | None = None,
) -> tuple[dict[str, list[dict[str, str]]], dict[str, Any]]:
    """Build per-domain `owner_matrix_<domain>.csv` rows and unified split-owner audit summary.

    CR r1 F1 + CR r2 F1: determines unique writer vs multi-writer strictly from `d1_execution_path`
    (primary production D1 execution paths). NEVER arbitrarily picks a winner when a table
    has >=2 primary execution paths (`CONFLICT_NEEDS_SA_DECISION` for Claude SA).
    """
    target_domains = tuple(domains) if domains is not None else ALL_DOMAINS
    eff_closures = closures if closures is not None else compute_runtime_closures(repo_root)
    schema_infos = {dom: load_domain_schema_info(repo_root, dom) for dom in target_domains}
    domain_tables_map = {dom: info["tables"] for dom, info in schema_infos.items()}
    shadow_bf = _parse_shadow_backfill_tables_by_domain(repo_root, domain_tables_map)
    excluded_pairs = _load_s1_excluded_tables(repo_root)
    readers_map = scan_all_domain_readers(repo_root, domain_tables_map, eff_closures)

    invs: dict[str, dict[str, Any]] = dict(inventories or {})
    for dom in target_domains:
        if dom not in invs:
            invs[dom] = scan_domain_writers(
                repo_root,
                dom,
                include_closures=True,
                closures=eff_closures,
                shadow_backfill_tables=shadow_bf,
            )

    matrices: dict[str, list[dict[str, str]]] = {}
    summary_domains: dict[str, Any] = {}
    all_multi_writer_tables: list[dict[str, Any]] = []
    mon_ro = _verify_monitoring_worker_read_only(repo_root)

    for dom in target_domains:
        inv = invs[dom]
        tbls = sorted(domain_tables_map[dom])
        trigger_writers = schema_infos[dom]["trigger_writers_by_table"]
        is_learning = dom == "learning"
        writes_key = "writes_learning_db" if is_learning else "writes_domain_db"
        resolved_key = "resolved_learning_tables" if is_learning else "resolved_domain_tables"

        table_exec_paths: dict[str, set[str]] = defaultdict(set)
        table_primary_paths: dict[str, set[str]] = defaultdict(set)
        table_business_paths: dict[str, set[str]] = defaultdict(set)
        table_retention_paths: dict[str, set[str]] = defaultdict(set)
        table_prod_runtimes: dict[str, set[str]] = defaultdict(set)
        table_non_prod_writers: dict[str, set[str]] = defaultdict(set)
        table_writer_files: dict[str, set[str]] = defaultdict(set)
        table_processes: dict[str, set[str]] = defaultdict(set)

        def _record_write(table_name: str, rel: str, is_ret: bool, is_retired: bool) -> None:
            if is_retired:
                table_non_prod_writers[table_name].add(f"retired_migration_helper:{rel}")
                return
            epaths = _classify_d1_execution_paths_for_file(rel, eff_closures, repo_root=repo_root)
            prim = {p for p in epaths if p in PRIMARY_D1_EXECUTION_PATHS}
            if prim:
                table_exec_paths[table_name].update(epaths)
                table_primary_paths[table_name].update(prim)
                table_writer_files[table_name].add(rel)
                rts = _classify_runtimes_for_file(rel, eff_closures)
                table_prod_runtimes[table_name].update(
                    r for r in rts if r in {"worker", "node_runner", "controller", "ml_service"}
                )
                if is_ret:
                    table_retention_paths[table_name].update(prim)
                else:
                    table_business_paths[table_name].update(prim)
            else:
                table_non_prod_writers[table_name].add(f"tools_only:{rel}")

        for row in inv["static_writers"]:
            if not row.get(writes_key):
                continue
            _record_write(row["table"], row["file"], bool(row.get("is_retention")), False)

        for row in inv["dynamic_writers"]:
            if not row.get(writes_key):
                continue
            is_retired = bool(row.get("is_retired_migration_helper")) or (
                row.get("resolution_category") in {
                    "learning_shadow_backfill",
                    "retired_shadow_backfill",
                    "ops_control_plane_copy_tool",
                }
            )
            for t in row.get(resolved_key, []):
                _record_write(t, row["file"], bool(row.get("is_retention")), is_retired)

        # Map exact processes from process_table_lists
        ptl = inv.get("process_table_lists") or {}
        retired_only_files = {
            "worker/src/lib/dataDomainShadowBackfill.ts",
            "tools/d1/legacy_control_plane_copy.py",
        }
        for proc_name, prec in ptl.items():
            possible_key = "runtime_learning_writes_possible" if is_learning else "runtime_domain_writes_possible"
            if not prec.get(possible_key):
                continue
            proc_paths = set(prec.get("d1_execution_path") or [])
            if not proc_paths:
                # Learning S1-0 process_table_lists doesn't carry d1_execution_path; infer from proc_name
                if proc_name == "worker":
                    proc_paths = {"worker_binding"}
                elif proc_name.startswith("node:"):
                    proc_paths = {"node_runner"}
                elif proc_name == "controller:strategy-mining-research":
                    proc_paths = {"worker_gateway"}
                elif proc_name.startswith("controller:"):
                    proc_paths = {"controller_client"}
            for t in prec.get("tables") or []:
                if t in table_primary_paths and (proc_paths & table_primary_paths[t]):
                    table_processes[t].add(proc_name)

        for t in tbls:
            for p in table_primary_paths[t]:
                if p == "worker_binding" and "worker" not in table_processes[t]:
                    table_processes[t].add("worker")
                elif p in {"controller_client", "controller_direct_rest"} and not any(
                    pr.startswith("controller:") and pr != "controller:strategy-mining-research"
                    for pr in table_processes[t]
                ):
                    table_processes[t].add("controller:service_or_lib")
                elif p == "controller_proxy":
                    table_processes[t].add("controller:finlab_d1_proxy")
                    table_processes[t].add("modal:finlab_backfill")
                elif p == "modal_direct_rest":
                    table_processes[t].add("modal:external_evidence")
                elif p == "worker_gateway":
                    table_processes[t].add("worker:strategy_mining_gateway")
                    table_processes[t].add("modal:strategy_mining")

        rows_out: list[dict[str, str]] = []
        single_cnt = 0
        multi_cnt = 0
        unwritten_cnt = 0
        trigger_only_cnt = 0
        pattern_counts: Counter[str] = Counter()

        for t in tbls:
            is_excl = (dom, t) in excluded_pairs
            mig_status = "excluded_s1" if is_excl else "in_scope"
            prim_paths = sorted(table_primary_paths[t])
            all_paths = sorted(table_exec_paths[t])
            biz_paths = table_business_paths[t]
            ret_only_paths = table_retention_paths[t] - biz_paths
            trigs = trigger_writers.get(t, [])

            non_prod_entries = set(table_non_prod_writers[t])
            if trigs:
                non_prod_entries.add(f"schema_trigger:{len(trigs)}_triggers")

            if len(prim_paths) == 0:
                if trigs:
                    status = "trigger_only"
                    unique_writer = "SCHEMA_TRIGGER"
                    sa_action = "none"
                    trigger_only_cnt += 1
                    pattern = "none"
                else:
                    status = "unwritten"
                    unique_writer = "NONE"
                    sa_action = "none"
                    unwritten_cnt += 1
                    pattern = "none"
                # If only tools_only writes exist, expose `tools_only` in d1_execution_path.
                if not all_paths and any(e.startswith("tools_only:") for e in non_prod_entries):
                    all_paths = ["tools_only"]
            elif len(prim_paths) == 1:
                status = "single_writer"
                unique_writer = prim_paths[0]
                sa_action = "none"
                single_cnt += 1
                pattern = "none"
            else:
                status = "multi_writer_needs_sa_decision"
                unique_writer = "CONFLICT_NEEDS_SA_DECISION"
                sa_action = "claude_sa_resolve_multi_writer"
                multi_cnt += 1
                pattern = _classify_multi_writer_pattern(set(prim_paths), biz_paths, ret_only_paths)
                pattern_counts[pattern] += 1
                all_multi_writer_tables.append(
                    {
                        "domain": dom,
                        "table": t,
                        "d1_execution_path": all_paths,
                        "primary_d1_execution_paths": prim_paths,
                        "business_d1_execution_paths": sorted(biz_paths),
                        "retention_only_d1_execution_paths": sorted(ret_only_paths),
                        "writer_runtimes": sorted(table_prod_runtimes[t]),
                        "writer_processes": sorted(table_processes[t]),
                        "multi_writer_pattern": pattern,
                        "writer_files": sorted(table_writer_files[t] - retired_only_files),
                    }
                )

            reader_rts = sorted(readers_map.get((dom, t), set()))
            rows_out.append(
                {
                    "domain": dom,
                    "table": t,
                    "migration_status": mig_status,
                    "writer_owner_status": status,
                    "unique_writer": unique_writer,
                    "d1_execution_path": ";".join(all_paths),
                    "writer_runtimes": ";".join(sorted(table_prod_runtimes[t])),
                    "writer_processes": ";".join(sorted(table_processes[t])),
                    "multi_writer_pattern": pattern,
                    "retention_writer_paths": ";".join(sorted(table_retention_paths[t])),
                    "non_prod_or_retired_writers": ";".join(sorted(non_prod_entries)),
                    "reader_runtimes": ";".join(reader_rts),
                    "stage1_read_source": "retired_excluded_s1" if is_excl else "d1",
                    "stage2_read_source": (
                        "retired_excluded_s1"
                        if is_excl
                        else f"single_source_via_routing_key:{DOMAIN_BINDING_META[dom]['routing_key']}"
                    ),
                    "split_read_allowed": "false",
                    "writer_files": ";".join(sorted(table_writer_files[t] - retired_only_files)),
                    "sa_action_required": sa_action,
                }
            )

        matrices[dom] = rows_out
        summary_domains[dom] = {
            "total_tables": len(tbls),
            "single_writer_tables": single_cnt,
            "multi_writer_tables": multi_cnt,
            "trigger_only_tables": trigger_only_cnt,
            "unwritten_tables": unwritten_cnt,
            "multi_writer_pattern_counts": dict(sorted(pattern_counts.items())),
            "owner_matrix_csv": f"scripts/cloudsql/{DOMAIN_BINDING_META[dom]['owner_matrix_file']}",
        }

    summary = {
        "schema_version": SPLIT_OWNER_SUMMARY_SCHEMA_VERSION,
        "spec_ref": X2_SPEC_REF,
        "card_ref": "AngusRepo/stockvision-board#945",
        "policy": (
            "Wei 12/20 split-owner rule & CR r1/r2 F1: every table lists its exact d1_execution_path "
            "(worker_binding, controller_client, controller_direct_rest, controller_proxy, modal_direct_rest, "
            "modal_direct_rest(fallback), worker_gateway, node_runner, tools_only). Multi-writer status "
            "is determined by primary d1_execution_path (>=2 -> CONFLICT_NEEDS_SA_DECISION for Claude SA, "
            "never auto-picked); Stage 2 read source is single-source per domain via db:routing:v1:<domain> "
            "(split_read_allowed=false)."
        ),
        "monitoring_worker_read_only_verification": mon_ro,
        "totals": {
            "domains": len(target_domains),
            "total_tables": sum(d["total_tables"] for d in summary_domains.values()),
            "single_writer_tables": sum(d["single_writer_tables"] for d in summary_domains.values()),
            "multi_writer_tables": sum(d["multi_writer_tables"] for d in summary_domains.values()),
            "trigger_only_tables": sum(d["trigger_only_tables"] for d in summary_domains.values()),
            "unwritten_tables": sum(d["unwritten_tables"] for d in summary_domains.values()),
        },
        "domains": summary_domains,
        "multi_writer_tables_for_claude_sa": all_multi_writer_tables,
    }
    return matrices, summary


def render_owner_matrix_csv(rows: list[dict[str, str]]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(OWNER_MATRIX_COLUMNS), lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    return buf.getvalue()


def check_owner_matrix_ratchet(
    repo_root: Path,
    domain: str,
    *,
    csv_path: Path | None = None,
    live_rows: list[dict[str, str]] | None = None,
    closures: dict[str, Any] | None = None,
    live_inventory: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Verify committed `owner_matrix_<domain>.csv` against live recomputed owner matrix & invariants."""
    if domain not in DOMAIN_BINDING_META:
        raise ValueError(f"Unknown domain: {domain!r}")
    cpath = csv_path or (repo_root / "scripts" / "cloudsql" / DOMAIN_BINDING_META[domain]["owner_matrix_file"])
    if not cpath.is_file():
        return {"ok": False, "domain": domain, "errors": [f"Missing owner matrix CSV: {cpath}"]}

    if live_rows is None:
        invs = {domain: live_inventory} if live_inventory is not None else None
        matrices, _ = build_owner_matrices_and_audit(
            repo_root,
            closures=closures,
            inventories=invs,
            domains=(domain,),
        )
        live_rows = matrices[domain]

    errors: list[str] = []
    with cpath.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        if tuple(reader.fieldnames or ()) != OWNER_MATRIX_COLUMNS:
            errors.append(
                f"{cpath.name}: header mismatch expected={OWNER_MATRIX_COLUMNS} got={reader.fieldnames}"
            )
            return {"ok": False, "domain": domain, "errors": errors}
        committed_rows = list(reader)

    schema_tables = load_domain_schema_info(repo_root, domain)["tables"]
    committed_tables = {r["table"] for r in committed_rows}
    if committed_tables != schema_tables:
        errors.append(
            f"{cpath.name}: table set mismatch missing={sorted(schema_tables - committed_tables)} "
            f"extra={sorted(committed_tables - schema_tables)}"
        )

    expected_stage2 = f"single_source_via_routing_key:{DOMAIN_BINDING_META[domain]['routing_key']}"
    for row in committed_rows:
        if row["split_read_allowed"] != "false":
            errors.append(f"{cpath.name}: {row['table']} split_read_allowed must be 'false'")
        if row["migration_status"] == "in_scope" and row["stage2_read_source"] != expected_stage2:
            errors.append(
                f"{cpath.name}: {row['table']} stage2_read_source={row['stage2_read_source']!r} != {expected_stage2!r}"
            )
        rts = [x for x in row["writer_runtimes"].split(";") if x]
        if "monitoring_worker" in rts:
            errors.append(f"{cpath.name}: {row['table']} lists read-only monitoring_worker as writer")
        exec_paths = [x for x in row["d1_execution_path"].split(";") if x]
        invalid_paths = [p for p in exec_paths if p not in ALLOWED_D1_EXECUTION_PATHS]
        if invalid_paths:
            errors.append(f"{cpath.name}: {row['table']} invalid d1_execution_path value(s): {invalid_paths}")
        prim_paths = [p for p in exec_paths if p in PRIMARY_D1_EXECUTION_PATHS]
        if len(prim_paths) >= 2:
            if row["writer_owner_status"] != "multi_writer_needs_sa_decision":
                errors.append(
                    f"{cpath.name}: {row['table']} has {len(prim_paths)} execution paths but status={row['writer_owner_status']}"
                )
            if row["unique_writer"] != "CONFLICT_NEEDS_SA_DECISION":
                errors.append(
                    f"{cpath.name}: {row['table']} multi-writer must NOT pick a winner (got {row['unique_writer']!r})"
                )
        elif len(prim_paths) == 1:
            if row["writer_owner_status"] != "single_writer" or row["unique_writer"] != prim_paths[0]:
                errors.append(f"{cpath.name}: {row['table']} single-writer mismatch")
        else:
            if row["writer_owner_status"] == "trigger_only":
                if row["unique_writer"] != "SCHEMA_TRIGGER":
                    errors.append(f"{cpath.name}: {row['table']} trigger_only must have unique_writer='SCHEMA_TRIGGER'")
            elif row["writer_owner_status"] != "unwritten" or row["unique_writer"] != "NONE":
                errors.append(f"{cpath.name}: {row['table']} unwritten mismatch")

    live_by_tbl = {r["table"]: r for r in live_rows}
    committed_by_tbl = {r["table"]: r for r in committed_rows}
    for tbl in sorted(schema_tables):
        lr = live_by_tbl.get(tbl)
        cr = committed_by_tbl.get(tbl)
        if lr != cr:
            diff_cols = [
                k for k in OWNER_MATRIX_COLUMNS if (lr or {}).get(k) != (cr or {}).get(k)
            ]
            errors.append(f"{cpath.name}: {tbl} drift on columns {diff_cols}")

    return {
        "ok": len(errors) == 0,
        "domain": domain,
        "errors": errors,
        "table_count": len(committed_rows),
        "multi_writer_count": sum(1 for r in committed_rows if r["writer_owner_status"] == "multi_writer_needs_sa_decision"),
    }


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="X-2 (Card #945): 7-domain writer inventory, per-domain ratchets, and split-owner matrix audit"
    )
    p.add_argument("--repo-root", type=Path, default=None, help="Override repo root path")
    p.add_argument(
        "--domain",
        action="append",
        choices=list(ALL_DOMAINS),
        default=[],
        help="Target domain(s); repeat for multiple domains",
    )
    p.add_argument("--all-domains", action="store_true", help="Run across all 7 domains")
    p.add_argument(
        "--write",
        action="store_true",
        help="Write extended domain writer inventory JSON(s) (never overwrites learning_writer_inventory.json)",
    )
    p.add_argument(
        "--write-owner-matrix",
        action="store_true",
        help="Write owner_matrix_<domain>.csv for selected domains and split_owner_audit_summary.json",
    )
    p.add_argument("--check", action="store_true", help="Run per-domain writer + owner-matrix ratchets (exit 1 on failure)")
    p.add_argument("--inventory", type=Path, default=None, help="Override inventory JSON path (single --domain only)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    repo_root = (args.repo_root or find_repo_root()).resolve()

    if args.all_domains:
        domains = list(ALL_DOMAINS)
    elif args.domain:
        domains = list(dict.fromkeys(args.domain))
    else:
        domains = list(ALL_DOMAINS)

    if args.inventory and len(domains) != 1:
        print("FAIL: --inventory can only be used with a single --domain", file=sys.stderr)
        return 2

    closures = compute_runtime_closures(repo_root)
    domain_tables_map = {dom: load_domain_schema_info(repo_root, dom)["tables"] for dom in ALL_DOMAINS}
    shadow_bf = _parse_shadow_backfill_tables_by_domain(repo_root, domain_tables_map)

    scanned_invs: dict[str, dict[str, Any]] = {}
    if args.write:
        for dom in domains:
            if dom == "learning":
                print(
                    "SKIP write for learning: scripts/cloudsql/learning_writer_inventory.json is owned by "
                    "scan_learning_writers.py (Card #945 anti-conflict rule; byte-for-byte preserved)."
                )
                continue
            inv = scan_domain_writers(
                repo_root,
                dom,
                include_closures=True,
                closures=closures,
                shadow_backfill_tables=shadow_bf,
            )
            scanned_invs[dom] = inv
            out_path = args.inventory or (repo_root / "scripts" / "cloudsql" / DOMAIN_BINDING_META[dom]["inventory_file"])
            out_path.write_text(json.dumps(inv, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            s = inv["summary"]
            print(
                f"Wrote {out_path.relative_to(repo_root)} "
                f"(domain={dom}, tables={inv['table_count']}, written={s['written_domain_tables_count']}, "
                f"static={s['static_writes_domain_db']}, dynamic={s['dynamic_writes_domain_db']}, "
                f"unresolved={s['dynamic_unresolved_count']})"
            )

    if args.write_owner_matrix:
        matrices, summary = build_owner_matrices_and_audit(
            repo_root,
            closures=closures,
            inventories=scanned_invs,
        )
        for dom in domains:
            csv_path = repo_root / "scripts" / "cloudsql" / DOMAIN_BINDING_META[dom]["owner_matrix_file"]
            csv_path.write_text(render_owner_matrix_csv(matrices[dom]), encoding="utf-8")
            ds = summary["domains"][dom]
            print(
                f"Wrote {csv_path.relative_to(repo_root)} "
                f"(tables={ds['total_tables']}, single={ds['single_writer_tables']}, "
                f"multi_sa={ds['multi_writer_tables']}, trigger_only={ds['trigger_only_tables']}, "
                f"unwritten={ds['unwritten_tables']})"
            )
        if set(domains) == set(ALL_DOMAINS):
            sum_path = repo_root / "scripts" / "cloudsql" / "split_owner_audit_summary.json"
            sum_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
            t = summary["totals"]
            print(
                f"Wrote {sum_path.relative_to(repo_root)} "
                f"(total_tables={t['total_tables']}, single={t['single_writer_tables']}, "
                f"multi_sa={t['multi_writer_tables']}, trigger_only={t['trigger_only_tables']}, "
                f"unwritten={t['unwritten_tables']})"
            )

    if args.check or (not args.write and not args.write_owner_matrix):
        all_errors: list[str] = []
        live_invs: dict[str, dict[str, Any]] = {}
        for dom in domains:
            res = check_domain_inventory_ratchet(
                repo_root,
                dom,
                inventory_path=args.inventory if len(domains) == 1 else None,
                include_closures=True,
                closures=closures,
            )
            all_errors.extend(res.get("errors", []))
            if "live_inventory" in res:
                live_invs[dom] = res["live_inventory"]

        src_res = verify_dynamic_table_lists_match_source(repo_root)
        all_errors.extend(src_res["errors"])

        cdr_res = verify_controller_direct_rest_classification(repo_root, closures=closures)
        all_errors.extend(cdr_res["errors"])

        matrices, _ = build_owner_matrices_and_audit(
            repo_root,
            closures=closures,
            inventories=live_invs,
        )
        for dom in domains:
            om_res = check_owner_matrix_ratchet(
                repo_root,
                dom,
                live_rows=matrices[dom],
                closures=closures,
            )
            all_errors.extend(om_res.get("errors", []))

        mon_ro = _verify_monitoring_worker_read_only(repo_root)
        if not mon_ro["is_read_only"]:
            all_errors.append(f"monitoring_worker read-only verification failed: {mon_ro}")

        if all_errors:
            for err in all_errors:
                print(f"FAIL: {err}", file=sys.stderr)
            return 1
        print(
            f"OK: X-2 ratchets passed for domains={','.join(domains)} "
            f"(unresolved=0, source_checks={','.join(src_res['checks_run'])}, "
            f"direct_rest_writers={len(cdr_res['direct_rest_writer_files'])}, monitoring_read_only=True)"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
