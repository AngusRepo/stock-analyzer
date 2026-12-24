#!/usr/bin/env python3
"""S1-0 (Card #784): Learning-domain writer inventory, verification evidence, and CI ratchets.

Mechanizes SPEC §2 / §3.10 / §8 S1-0 / §9a Q4 / §10-2 / §10-5 / §10-6 / Appendix A:
  1. Authoritative learning table set derived offline from `worker/domain-schemas/learning.sql`
     via `schema_logical.extract_logical_from_repo("learning")` (zero remote/scratch dependency in CI).
  2. Static + dynamic learning writer scanner across `worker/src`, `ml-controller`, `ml-service`,
     `scripts`, `tools`, `shioaji-research` (excluding tests, fixtures, migrations, domain-schemas,
     `*.testSupport.ts`, and `scripts/cloudsql/`):
       - Resolves 100% of dynamic table-name writes across the entire repo (0 unresolved allowed).
       - Computes per-job / per-process written learning table lists (Worker, node-runner jobs via
         `release_admission.ts_closure`, controller service + all 10 Cloud Run Jobs from
         `tools/application_job_inventory.py`) for S1-2/S1-3 `inflight` & `unmirrored_context` markers.
       - Tags D1 retention-class writes (`is_retention`) for Stage 3 split (§10-6).
       - Audits §2.2 SQL features and §10-5 multi-row id-less INSERTs on `rowid_alias` tables.
  3. Three CI ratchets (`--check`):
       - Writer inventory ratchet: any unregistered static or dynamic writer fails.
       - Forbidden learning D1 binding method ratchet: `.exec(` or `.dump(` on any learning D1
         binding in `worker/src` fails (§10-2), without false positives on `RegExp.prototype.exec`.
       - Q4 learning D1 -> PG migration pair ratchet: every new `worker/domain-migrations/learning/*.sql`
         not in `learning_pg_migration_manifest.json` MUST have a valid PG counterpart under
         `scripts/cloudsql/pg_migrations/learning/<same_basename>.sql` (including
         `SET search_path = learning, pg_temp` on any trigger function, SPEC §3.10).
  4. Offline verification evidence builder (`s1_0_verification_evidence.json`) with exact `path:line`
     proof for Modal runtime, native paper host, atomic population read-only, runtime DDL objects
     present in PG DDL, node-runner `CF_D1_OPS_DB_ID` env, controller KV write client, and §10-5.
"""
from __future__ import annotations

import argparse
import ast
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

import build_pg_ddl as bpd  # noqa: E402
import schema_logical as sl  # noqa: E402

INVENTORY_SCHEMA_VERSION = "stockvision-cloudsql-s1-0-writer-inventory-v1"
EVIDENCE_SCHEMA_VERSION = "stockvision-cloudsql-s1-0-verification-evidence-v1"
MIGRATION_MANIFEST_SCHEMA_VERSION = "stockvision-cloudsql-s1-0-pg-migration-manifest-v1"

DEFAULT_INVENTORY_PATH = SCRIPT_DIR / "learning_writer_inventory.json"
DEFAULT_EVIDENCE_PATH = SCRIPT_DIR / "s1_0_verification_evidence.json"
DEFAULT_MIGRATION_MANIFEST_PATH = SCRIPT_DIR / "learning_pg_migration_manifest.json"
DEFAULT_OVERRIDES_PATH = SCRIPT_DIR / "catchup_keyrange_overrides.json"
DEFAULT_PG_MIGRATIONS_REL = "scripts/cloudsql/pg_migrations/learning"
DEFAULT_D1_LEARNING_MIGRATIONS_REL = "worker/domain-migrations/learning"

DEFAULT_SCAN_ROOTS: tuple[str, ...] = (
    "worker/src",
    "ml-controller",
    "ml-service",
    "scripts",
    "tools",
    "shioaji-research",
)

SCAN_EXTENSIONS: tuple[str, ...] = (".ts", ".py", ".js", ".mjs", ".sql")

WALK_SKIP_DIRS: frozenset[str] = frozenset(
    {
        ".git",
        ".pytest_cache",
        ".test_tmp",
        ".tmp",
        ".venv",
        ".venv-smoke",
        ".wrangler",
        "__pycache__",
        "dev-dist",
        "dist",
        "lightning_logs",
        "node_modules",
        "vendor",
        "worker-dist",
    }
)

SKIP_PATH_RE = re.compile(
    r"(\.test\.|/tests?/|_test\.py$|/test_|/fixtures/|/__tests__/|"
    r"domain-migrations/|/migrations/|domain-schemas/|\.d\.ts$|"
    r"\.testSupport\.ts$|^scripts/cloudsql/|/node_modules/|/\.venv/|/vendor/|/worker-dist/)"
)

STATIC_OR_DYNAMIC_SQL_RE = re.compile(
    r"\b(INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO"
    r"|REPLACE\s+INTO"
    r"|UPDATE(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?"
    r"|DELETE\s+FROM)"
    r"""\s+(?:["`\[]?([A-Za-z_][A-Za-z0-9_]*|\$\{[^}]+\}|\{[^}]+\})|(['"`]\s*\+))""",
    re.IGNORECASE,
)

CREATE_DDL_RE = re.compile(
    r'\bCREATE\s+(?:UNIQUE\s+)?(TABLE|INDEX|TRIGGER|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?["`\[]?([A-Za-z_][A-Za-z0-9_]*)',
    re.IGNORECASE,
)
ALTER_ADD_COL_RE = re.compile(
    r'\bALTER\s+TABLE\s+["`\[]?([A-Za-z_][A-Za-z0-9_]*)["`\]]?\s+ADD\s+(?:COLUMN\s+)?["`\[]?([A-Za-z_][A-Za-z0-9_]*)',
    re.IGNORECASE,
)

# Exact (file, verb, table) static sites that reference learning table names but DO NOT write to
# production learning D1 (per-site keys, never whole-file wildcards, so new learning writes in these
# files cannot be silently exempted).
NON_LEARNING_DB_STATIC_SITES: dict[tuple[str, str, str], dict[str, Any]] = {
    (
        "worker/src/lib/dataDomainControlRevision.ts",
        "INSERT INTO",
        "data_domain_control_revisions",
    ): {
        "writes_learning_db": False,
        "non_learning_reason": (
            "legacy_or_ops_control_plane: data_domain_control_revisions routes to legacy DB / ops "
            "control plane (worker/src/lib/dataDomainRegistry.ts:600-604, SPEC §2.1), never LEARNING_DB"
        ),
    },
    (
        "ml-controller/services/retention_prediction_projection.py",
        "DELETE FROM",
        "predictions",
    ): {
        "writes_learning_db": False,
        "non_learning_reason": (
            "local_sqlite_memory_only: operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/retention_prediction_projection.py:33,42,50)"
        ),
    },
    (
        "ml-controller/services/retention_prediction_projection.py",
        "INSERT INTO",
        "predictions",
    ): {
        "writes_learning_db": False,
        "non_learning_reason": (
            "local_sqlite_memory_only: operates strictly on sqlite3.connect(':memory:') "
            "(ml-controller/services/retention_prediction_projection.py:33,42,50)"
        ),
    },
    (
        "tools/active12_promotion_local_closure.py",
        "INSERT INTO",
        "strategy_spec_registry",
    ): {
        "writes_learning_db": False,
        "non_learning_reason": (
            "local_sqlite_closure_tool: writes only to a local temporary sqlite3 database for "
            "offline promotion closure verification (tools/active12_promotion_local_closure.py:134-165)"
        ),
    },
}

# Retention-class static sites keyed by exact (file, verb, table) for Stage 3 split (§10-6).
RETENTION_STATIC_SITES: dict[tuple[str, str, str], str] = {
    (
        "worker/src/lib/learningReleasedDateFloor.ts",
        "INSERT INTO",
        "learning_retention_releases_v1",
    ): "D1 retention released-date floor marker (learning_retention_releases_v1)",
    (
        "worker/src/lib/retentionPredictionColdStats.ts",
        "INSERT INTO",
        "prediction_cold_stats_v1",
    ): "D1 retention cold aggregate rollup before predictions DELETE",
    (
        "worker/src/lib/retentionS12ReplayRelease.ts",
        "INSERT INTO",
        "s12_replay_cold_batches_v1",
    ): "D1 retention cold rollup batch header before s12_replay_trade_outcomes DELETE",
    (
        "worker/src/lib/retentionS12ReplayRelease.ts",
        "INSERT INTO",
        "s12_replay_cold_identities_v1",
    ): "D1 retention cold rollup identities before s12_replay_trade_outcomes DELETE",
    (
        "worker/src/lib/retentionS12ReplayRelease.ts",
        "INSERT INTO",
        "s12_replay_cold_rewards_v1",
    ): "D1 retention cold rollup rewards before s12_replay_trade_outcomes DELETE",
    (
        "worker/src/lib/retentionSourceRelease.ts",
        "INSERT INTO",
        "meta_shadow_cold_stats_v1",
    ): "D1 retention cold aggregate rollup before meta_shadow_decisions DELETE",
    (
        "ml-controller/services/oof_hot_archive.py",
        "INSERT INTO",
        "active8_oof_date_eligibility",
    ): "D1 OOF hot-row retention archival eligibility",
    (
        "ml-controller/services/oof_hot_archive.py",
        "INSERT INTO",
        "active8_oof_retention_ledger",
    ): "D1 OOF hot-row retention archival ledger",
    (
        "ml-controller/services/oof_retention_policy.py",
        "INSERT INTO",
        "active8_oof_date_eligibility",
    ): "D1 OOF retention date eligibility",
    (
        "ml-controller/services/paired_nav_cold.py",
        "INSERT INTO",
        "paired_nav_cold_views_v1",
    ): "D1 paired_nav cold archival views before frozen-parts DELETE",
    (
        "ml-controller/services/paired_nav_cold.py",
        "INSERT OR IGNORE INTO",
        "paired_nav_hot_releases_v1",
    ): "D1 paired_nav hot-release receipt before frozen-parts DELETE",
    (
        "ml-controller/services/paired_nav_cold.py",
        "DELETE FROM",
        "paired_nav_frozen_parts_v1",
    ): "D1 paired_nav cold archival frozen-parts DELETE",
    (
        "ml-controller/services/paired_nav_orphan_archive.py",
        "DELETE FROM",
        "paired_nav_frozen_parts_v1",
    ): "D1 paired_nav orphan archive frozen-parts DELETE",
    (
        "ml-controller/services/l4_opb_arm_replay.py",
        "DELETE FROM",
        "l4_opb_arm_replay_retry_v1",
    ): "Stale retry-queue age cleanup DELETE (l4_opb_arm_replay.py:757)",
}

# All learning tables that can be deleted by `retentionExactRows.ts:47` via `retentionArchiveOnly.ts`
# and `retentionLearningDrainGates.ts`.
RETENTION_EXACT_DELETE_LEARNING_TABLES: tuple[str, ...] = (
    "canonical_selection_labels_v4",
    "canonical_selection_outcomes_v1",
    "dataset_snapshots",
    "meta_shadow_decisions",
    "persona_opinions",
    "pit_factor_shadow_daily_v1",
    "predictions",
    "price_horizon_label_rejections_v1",
    "price_horizon_labels_v1",
    "price_horizon_labels_v2",
    "s12_replay_trade_outcomes",
    "s12_structure_snapshots",
    "selection_reference_snapshots_v1",
    "strategy_candidate_contexts",
    "strategy_decision_log",
    "strategy_label_matrix_v4",
)

# Exhaustive verified resolutions for EVERY dynamic SQL write expression `(file, verb, expr)` in repo.
# Any new dynamic SQL write added anywhere in the repo without an entry here fails the S1-0 ratchet.
DYNAMIC_WRITE_RESOLUTIONS: dict[tuple[str, str, str], dict[str, Any]] = {
    (
        "worker/src/lib/auditJsonArchive.ts",
        "UPDATE",
        "${target.table}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["strategy_decision_log"],
        "resolution_category": "learning_retention_audit_scrub",
        "is_retention": True,
        "retention_reason": "D1 JSON blob scrub to R2 pointer on strategy_decision_log",
        "evidence": (
            "worker/src/lib/auditJsonArchive.ts:148-172,243-276,784 "
            "(AUDIT_JSON_TARGETS learning entries: strategy_decision_log; other targets are ops/paper)"
        ),
    },
    (
        "worker/src/lib/retentionExactRows.ts",
        "DELETE FROM",
        "${table}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": list(RETENTION_EXACT_DELETE_LEARNING_TABLES),
        "resolution_category": "learning_retention_delete",
        "is_retention": True,
        "retention_reason": "Primary D1 hot-window exact retention DELETE engine for gated learning datasets",
        "evidence": (
            "worker/src/lib/retentionExactRows.ts:9-54; called by worker/src/lib/retentionSourceRelease.ts:63,85; "
            "learning sources defined in worker/src/lib/retentionArchiveOnly.ts:175-191,273 "
            "and worker/src/lib/retentionLearningDrainGates.ts:77-150"
        ),
    },
    (
        "worker/src/lib/retentionSourceRelease.ts",
        "INSERT INTO",
        "${table}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["learning_retention_releases_v1"],
        "resolution_category": "learning_retention_release_receipt",
        "is_retention": True,
        "retention_reason": "D1 retention release receipt row in learning_retention_releases_v1",
        "evidence": (
            "worker/src/lib/retentionSourceRelease.ts:13-17,54,86 "
            "(sourceReleaseTable('learning') === 'learning_retention_releases_v1')"
        ),
    },
    (
        "worker/src/lib/dataDomainShadowBackfill.ts",
        "INSERT INTO",
        "${identifier(table)}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": [
            "expected_return_artifact_payloads",
            "model_champion_history",
            "model_champion_pointers",
            "s12_structure_snapshots",
            "strategy_label_matrix_v4",
        ],
        "resolution_category": "learning_shadow_backfill",
        "is_retention": False,
        "retention_reason": None,
        "evidence": (
            "worker/src/lib/dataDomainShadowBackfill.ts:50-51,185-206 "
            "(retired migration-era legacy->domain shadow backfill helper; parameterizable across domain tables)"
        ),
    },
    (
        "worker/src/lib/dataDomainShadowBackfill.ts",
        "DELETE FROM",
        "${identifier(table)}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": [
            "expected_return_artifact_payloads",
            "model_champion_history",
            "model_champion_pointers",
            "s12_structure_snapshots",
            "strategy_label_matrix_v4",
        ],
        "resolution_category": "learning_shadow_backfill",
        "is_retention": False,
        "retention_reason": None,
        "evidence": (
            "worker/src/lib/dataDomainShadowBackfill.ts:50-51,411-430 "
            "(retired migration-era shadow backfill stale-row prune)"
        ),
    },
    (
        "worker/src/lib/datasetSnapshots.ts",
        "DELETE FROM",
        "${spec.table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "dry_run_string_only",
        "is_retention": False,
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
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "ops_db_only",
        "is_retention": True,
        "retention_reason": "Ops D1 scrub queue drain (executes strictly on opsDb)",
        "evidence": (
            "worker/src/lib/artifactLifecycle.ts:34-36,531-537,597-614 "
            "(executes strictly on opsDb = databaseForDataDomain(env, 'ops'), never LEARNING_DB)"
        ),
    },
    (
        "worker/src/lib/legacyHotDataRetirement.ts",
        "DELETE FROM",
        "${table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "legacy_db_only",
        "is_retention": True,
        "retention_reason": "Legacy DB hot-row retirement (never touches LEARNING_DB)",
        "evidence": "worker/src/lib/legacyHotDataRetirement.ts:30-40,78-142 (executes strictly on frozen legacy DB)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "INSERT INTO",
        "${STATE}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "ops_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:58 (ops domain chain stage state table)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "INSERT OR IGNORE INTO",
        "${TRANSITIONS}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "ops_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:80 (ops domain chain stage transitions table)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "UPDATE",
        "${STATE}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "ops_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:83,87,92,94,101 (ops domain chain stage state table)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "INSERT OR IGNORE INTO",
        "${STATE}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "ops_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:103 (ops domain chain stage state table)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "DELETE FROM",
        "${STATE}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "ops_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:108 (ops domain chain stage state table)",
    },
    (
        "worker/src/lib/opsChainStageState.ts",
        "DELETE FROM",
        "${TRANSITIONS}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "ops_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "worker/src/lib/opsChainStageState.ts:110 (ops domain chain stage transitions table)",
    },
    (
        "ml-controller/services/oof_hot_archive.py",
        "DELETE FROM",
        "{table}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": [
            "active8_oof_predictions",
            "allocator_ev_oof_snapshots",
            "l4_oof_predictions",
        ],
        "resolution_category": "learning_retention_delete",
        "is_retention": True,
        "retention_reason": "Superseded OOF cohort hot-row deletion after GCS archive verification",
        "evidence": "ml-controller/services/oof_hot_archive.py:20-24,275-294 (ARCHIVE_TABLES)",
    },
    (
        "ml-controller/services/paired_native_prestart.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["paired_native_prestart_successions_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_native_prestart.py:14,257 (TABLE = 'paired_native_prestart_successions_v1')",
    },
    (
        "ml-controller/services/paired_nav_cold.py",
        "INSERT INTO",
        "{TABLE}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["paired_nav_cold_objects_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": True,
        "retention_reason": "Paired NAV cold object receipt written during cold archival",
        "evidence": "ml-controller/services/paired_nav_cold.py:22,446 (TABLE = 'paired_nav_cold_objects_v1')",
    },
    (
        "ml-controller/services/paired_nav_lifecycle.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["paired_nav_lifecycle_closures_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_lifecycle.py:13,192 (TABLE = 'paired_nav_lifecycle_closures_v1')",
    },
    (
        "ml-controller/services/paired_nav_orphan_archive.py",
        "INSERT INTO",
        "{TABLE}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["paired_nav_orphan_archives_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": True,
        "retention_reason": "Paired NAV orphan archive receipt written before frozen-parts DELETE",
        "evidence": "ml-controller/services/paired_nav_orphan_archive.py:15,63 (TABLE = 'paired_nav_orphan_archives_v1')",
    },
    (
        "ml-controller/services/paired_nav_review_store.py",
        "INSERT OR IGNORE INTO",
        "{RECORDS}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["paired_nav_review_records_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_review_store.py:21,99 (RECORDS = 'paired_nav_review_records_v1')",
    },
    (
        "ml-controller/services/paired_nav_review_store.py",
        "INSERT OR IGNORE INTO",
        "{PARTS}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["paired_nav_review_parts_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_review_store.py:22,101 (PARTS = 'paired_nav_review_parts_v1')",
    },
    (
        "ml-controller/services/paired_nav_unobserved.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["paired_nav_unobserved_pairs_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/paired_nav_unobserved.py:15,84 (TABLE = 'paired_nav_unobserved_pairs_v1')",
    },
    (
        "ml-controller/services/r33_monthly_lifecycle.py",
        "INSERT INTO",
        "{SELECTION_TABLE}",
    ): {
        "writes_learning_db": True,
        "resolved_learning_tables": ["r33_roster_selection_v1"],
        "resolution_category": "learning_constant_table",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/r33_monthly_lifecycle.py:474,483 (SELECTION_TABLE = 'r33_roster_selection_v1')",
    },
    (
        "ml-controller/scripts/backfill_research_trial_ledger.py",
        "INSERT INTO",
        "{table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "research_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": (
            "ml-controller/scripts/backfill_research_trial_ledger.py:18,112,115 -> "
            "ml-controller/services/research_trial_ledger.py:10-11 "
            "(TABLES = research_trial_sources_v1 / research_trial_runs_v1 / research_trial_observations_v1 in research domain)"
        ),
    },
    (
        "ml-controller/services/research_trial_ledger.py",
        "INSERT INTO",
        "{table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "research_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": (
            "ml-controller/services/research_trial_ledger.py:10-11,51 "
            "(research domain tables only, never learning)"
        ),
    },
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "INSERT INTO",
        "{table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "market_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/finlab_canonical_materializer.py:2810 (market domain canonical tables only)",
    },
    (
        "ml-controller/services/native_paper_bootstrap.py",
        "INSERT INTO",
        "<concat>",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "local_sqlite_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": (
            "ml-controller/services/native_paper_bootstrap.py:118-132 "
            "(restores frozen snapshot into private sqlite3.connect(':memory:') only, never prod learning D1)"
        ),
    },
    (
        "ml-controller/services/retention_archive.py",
        "INSERT INTO",
        "{_ident(table)}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "local_sqlite_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "ml-controller/services/retention_archive.py:88,256 (local sqlite3 archive reader/verifier)",
    },
    (
        "tools/finlab_rights_adjustment.py",
        "UPDATE",
        "{table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "market_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "tools/finlab_rights_adjustment.py:449 (market domain stock_prices / canonical_market_daily)",
    },
    (
        "tools/d1/legacy_control_plane_copy.py",
        "DELETE FROM",
        "{table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "legacy_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "tools/d1/legacy_control_plane_copy.py:1-20,40,116 (copies control plane between legacy DB and Ops DB only)",
    },
    (
        "tools/d1/legacy_control_plane_copy.py",
        "INSERT INTO",
        "{table}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "legacy_db_only",
        "is_retention": False,
        "retention_reason": None,
        "evidence": "tools/d1/legacy_control_plane_copy.py:1-20,40,120 (copies control plane between legacy DB and Ops DB only)",
    },
    (
        "tools/d1/mk4_large_trader_prune.py",
        "DELETE FROM",
        "{TABLE}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "market_db_only",
        "is_retention": True,
        "retention_reason": "Market domain large-trader prune tool",
        "evidence": "tools/d1/mk4_large_trader_prune.py:929 (market domain table only)",
    },
    (
        "tools/d1/mk4_large_trader_prune.py",
        "INSERT OR IGNORE INTO",
        "{TABLE}",
    ): {
        "writes_learning_db": False,
        "resolved_learning_tables": [],
        "resolution_category": "market_db_only",
        "is_retention": True,
        "retention_reason": "Market domain large-trader prune receipt",
        "evidence": "tools/d1/mk4_large_trader_prune.py:1054 (market domain table only)",
    },
}

NODE_RUNNER_ENTRYPOINTS: dict[str, str] = {
    "node:screener": "worker/src/node-runner/screenerJobMain.ts",
    "node:s12": "worker/src/node-runner/s12StructureBatchJobMain.ts",
    "node:atomic": "worker/src/node-runner/atomicPopulationJobMain.ts",
    "node:native_paper": "worker/src/node-runner/nativePaperJobMain.ts",
}

CONTROLLER_PROCESS_ENTRYPOINTS: dict[str, str] = {
    "controller:service": "ml-controller/main.py",
    "controller:pipeline-v2": "ml-controller/pipeline_job_main.py",
    "controller:verify-v2": "ml-controller/verify_job_main.py",
    "controller:active8-oof-materialize": "ml-controller/oof_materialize_job_main.py",
    "controller:l4-distribution-refresh": "ml-controller/scripts/l4_distribution_refresh_job.py",
    "controller:dataset-snapshot-export": "ml-controller/dataset_snapshot_job_main.py",
    "controller:optuna-research-sweep": "ml-controller/optuna_job_main.py",
    "controller:weekly-backtest-research": "ml-controller/optuna_job_main.py",
    "controller:screener-v2": "ml-controller/screener_job_main.py",
    "controller:s12-structure-batch": "ml-controller/s12_structure_job_main.py",
    "controller:strategy-mining-research": "ml-controller/strategy_mining_job_main.py",
    "controller:r33-auto-promotion": "ml-controller/r33_auto_promotion_job_main.py",
}


def find_repo_root(start: Path | None = None) -> Path:
    return sl.find_repo_root(start)


def load_learning_schema_info(repo_root: Path) -> dict[str, Any]:
    """Extract authoritative learning logical schema directly from `worker/domain-schemas/learning.sql`."""
    schema_sql_path = repo_root / "worker" / "domain-schemas" / "learning.sql"
    if not schema_sql_path.is_file():
        raise FileNotFoundError(f"Missing learning domain schema: {schema_sql_path}")
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(schema_sql_path.read_text(encoding="utf-8-sig"))
        logical = sl._extract_logical_from_conn(
            conn,
            domain="learning",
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
    indexes_by_name = {idx["name"].lower(): idx for idx in logical["indexes"]}
    triggers_by_name = {trg["name"].lower(): trg for trg in logical["triggers"]}
    views_by_name = {v["name"].lower(): v for v in logical["views"]}
    columns_by_table = {
        name: {c["name"].lower() for c in meta["columns"]}
        for name, meta in tables_by_name.items()
    }
    return {
        "logical": logical,
        "tables": set(tables_by_name.keys()),
        "tables_by_name": tables_by_name,
        "rowid_alias_tables": rowid_alias_tables,
        "indexes_by_name": indexes_by_name,
        "triggers_by_name": triggers_by_name,
        "views_by_name": views_by_name,
        "columns_by_table": columns_by_table,
    }


def _compute_ts_closure(repo_root: Path, entry_rel: str) -> set[str]:
    entry_path = repo_root / entry_rel
    if not entry_path.is_file():
        return set()
    tools_dir = repo_root / "tools"
    release_dir = tools_dir / "release"
    for p in (str(tools_dir), str(release_dir)):
        if p not in sys.path:
            sys.path.insert(0, p)
    import release_admission as ra  # type: ignore[import-not-found]

    def _read_bytes(rel: str) -> bytes | None:
        target = repo_root / rel
        return target.read_bytes() if target.is_file() else None

    return set(ra.ts_closure(_read_bytes, entry_rel))


def _compute_py_closure(
    repo_root: Path,
    entry_rel: str,
    *,
    edges_cache: dict[str, list[Path]] | None = None,
) -> set[str]:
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
                    tree = ast.parse(cur.read_text(encoding="utf-8-sig", errors="replace"), filename=str(cur))
            except SyntaxError:
                cache[rel] = []
                continue
            seen_edges: set[str] = set()
            for node in ast.walk(tree):
                mods: list[str] = []
                if isinstance(node, ast.Import):
                    mods = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    m = node.module or ""
                    if m:
                        mods.append(m)
                        for a in node.names:
                            mods.append(f"{m}.{a.name}")
                for mod in mods:
                    parts = mod.split(".")
                    for root_base in (repo_root / "ml-controller", repo_root):
                        for n in (len(parts), len(parts) - 1):
                            if n <= 0:
                                continue
                            cand = root_base.joinpath(*parts[:n]).with_suffix(".py")
                            if cand.is_file():
                                cand_rel = cand.relative_to(repo_root).as_posix()
                                if cand_rel not in seen_edges:
                                    seen_edges.add(cand_rel)
                                    neighbors.append(cand)
                            cand_pkg = root_base.joinpath(*parts[:n], "__init__.py")
                            if cand_pkg.is_file():
                                pkg_rel = cand_pkg.relative_to(repo_root).as_posix()
                                if pkg_rel not in seen_edges:
                                    seen_edges.add(pkg_rel)
                                    neighbors.append(cand_pkg)
            cache[rel] = neighbors
        for nb in neighbors:
            nb_rel = nb.relative_to(repo_root).as_posix()
            if nb_rel not in seen:
                queue.append(nb)
    return seen


def _classify_context(rel: str, nr_closures: dict[str, set[str]]) -> str:
    if rel.startswith("worker/src/monitoring/"):
        return "W2"
    if rel.startswith("worker/src/"):
        tags = []
        if rel in nr_closures.get("node:atomic", set()):
            tags.append("A")
        if rel in nr_closures.get("node:native_paper", set()):
            tags.append("P")
        if rel in nr_closures.get("node:screener", set()):
            tags.append("S")
        if rel in nr_closures.get("node:s12", set()):
            tags.append("T")
        return f"W1+{''.join(tags)}" if tags else "W1"
    if rel.startswith(("ml-controller/services/", "ml-controller/routers/", "ml-controller/main.py")):
        return "C1/C2"
    if rel.startswith("ml-controller/") and rel.endswith("_job_main.py"):
        return "C2"
    if rel.startswith(("ml-controller/scripts/", "tools/", "scripts/")):
        return "T1"
    if rel.startswith("ml-service/"):
        return "MODAL"
    return "OTHER"


def _extract_statement_snippet(txt: str, start: int, end: int) -> str:
    """Extract bounded SQL literal snippet around a matched SQL write (incl. leading WITH CTE)."""
    # Look backward within the same template/triple-quoted literal for a leading WITH CTE
    # (e.g. `WITH expected AS (...) DELETE FROM ${table} ...`).
    prefix = ""
    lookback_start = max(0, start - 700)
    before = txt[lookback_start:start]
    best_delim_pos = -1
    for delim in ("`", '"""', "'''"):
        pos = before.rfind(delim)
        if pos != -1:
            after_delim = pos + len(delim)
            if after_delim > best_delim_pos:
                best_delim_pos = after_delim
    if best_delim_pos != -1:
        cand_prefix = before[best_delim_pos:]
        if ";" not in cand_prefix and re.search(
            r"\bWITH\s+(?:RECURSIVE\s+)?[A-Za-z_][A-Za-z0-9_]*\s*(?:\([^)]*\)\s*)?AS\b",
            cand_prefix,
            re.I,
        ):
            prefix = cand_prefix

    # Walk forward to end of enclosing template/string literal or reasonable cap.
    cap = min(len(txt), end + 1500)
    seg = txt[start:cap]
    for delim in ("`", '"""', "'''"):
        pos = seg.find(delim, max(1, end - start))
        if pos != -1:
            return prefix + seg[:pos]
    return prefix + seg[:900]


def _detect_sql_features(verb: str, snippet: str) -> list[str]:
    feats: list[str] = []
    if re.search(r"\bWITH\s+(?:RECURSIVE\s+)?[A-Za-z_][A-Za-z0-9_]*\s*(?:\([^)]*\)\s*)?AS\b", snippet, re.I):
        feats.append("with_cte")
    if re.search(r"\browid\b", snippet, re.I):
        feats.append("rowid_predicate")
    if re.search(r"\b(?:datetime|date|time|strftime)\s*\([^)]*'now'|\bCURRENT_TIMESTAMP\b", snippet, re.I):
        feats.append("server_clock")
    if re.search(r"\bON\s+CONFLICT\b", snippet, re.I):
        feats.append("on_conflict")
    if verb.startswith(("INSERT", "REPLACE")) and re.search(
        r"(?:\)\s*|\bINTO\s+\S+\s+)(?:WITH\b[\s\S]{0,400}?\)\s*)?SELECT\b",
        snippet,
        re.I,
    ):
        feats.append("insert_select")
    if "OR IGNORE" in verb:
        feats.append("insert_or_ignore")
    if "OR REPLACE" in verb or verb.startswith("REPLACE"):
        feats.append("insert_or_replace")
    if re.search(r"\bjson(?:_[a-z]+)?\s*\(", snippet, re.I):
        feats.append("json_funcs")
    if re.search(r"\bIFNULL\s*\(|\b(?:MAX|MIN)\s*\([^,)]+,[^)]+\)", snippet, re.I):
        feats.append("scalar_max_min_ifnull")
    if re.search(r"\bVALUES\s*(?:\$\{|\{|[^;]{0,300}\)\s*,\s*\()", snippet, re.I | re.S):
        feats.append("multi_row_values")
    if re.search(r"\bRETURNING\b", snippet, re.I):
        feats.append("returning")
    if re.search(r"\b(?:GLOB|LIKE)\b", snippet, re.I):
        feats.append("glob_or_like")
    return sorted(set(feats))


def _check_multi_row_insert(
    verb: str,
    table: str,
    snippet: str,
    rowid_alias_tables: dict[str, str],
) -> tuple[bool, bool, str]:
    """Return (is_multi_row_insert, omits_rowid_alias_pk, insert_shape)."""
    if not verb.startswith(("INSERT", "REPLACE")):
        return (False, False, "non_insert")
    # Extract column list if present right after table name
    col_m = re.match(
        r"^(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO)\s+[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\s*(\([^)]*\))?",
        snippet,
        re.I | re.S,
    )
    cols_raw = (col_m.group(1) or "") if col_m else ""
    after_cols = snippet[col_m.end():] if col_m else snippet
    cols = [c.strip().strip('"`[]').lower() for c in cols_raw.strip("()").split(",") if c.strip()]
    is_insert_select = bool(re.match(r"\s*(?:WITH\b[\s\S]{0,600}?\)\s*)?SELECT\b", after_cols, re.I))
    is_dyn_values = bool(re.match(r"\s*VALUES\s*(?:\$\{|\{|['\"]?\s*\+)", after_cols, re.I))
    is_multi_tuple = bool(re.match(r"\s*VALUES\s*\([^)]*\)\s*,\s*\(", after_cols, re.I | re.S))
    is_multi = is_insert_select or is_dyn_values or is_multi_tuple
    shape = (
        "insert_select"
        if is_insert_select
        else "dynamic_multi_values"
        if is_dyn_values
        else "static_multi_values"
        if is_multi_tuple
        else "single_row_values"
    )
    ra = rowid_alias_tables.get(table)
    if not ra:
        return (is_multi, False, shape)
    # Check whether the rowid_alias PK column is explicitly named in INSERT columns.
    explicit = ra.lower() in cols
    return (is_multi, bool(is_multi and not explicit), shape)


def scan_learning_writers(
    repo_root: Path,
    *,
    scan_roots: tuple[str, ...] = DEFAULT_SCAN_ROOTS,
    include_closures: bool = True,
) -> dict[str, Any]:
    """Run full static + dynamic learning writer scan on `repo_root`."""
    schema_info = load_learning_schema_info(repo_root)
    learning_tables: set[str] = schema_info["tables"]
    rowid_alias_tables: dict[str, str] = schema_info["rowid_alias_tables"]

    nr_closures: dict[str, set[str]] = {}
    if include_closures:
        for proc_name, entry in NODE_RUNNER_ENTRYPOINTS.items():
            nr_closures[proc_name] = _compute_ts_closure(repo_root, entry)

    static_writers: list[dict[str, Any]] = []
    dynamic_writers: list[dict[str, Any]] = []

    for d in scan_roots:
        root_d = repo_root / d
        if not root_d.exists():
            continue
        for base, dirnames, files in os.walk(root_d):
            dirnames[:] = sorted(dn for dn in dirnames if dn not in WALK_SKIP_DIRS)
            for fname in sorted(files):
                p = Path(base) / fname
                rel = p.relative_to(repo_root).as_posix()
                if not fname.endswith(SCAN_EXTENSIONS) or SKIP_PATH_RE.search(rel):
                    continue
                txt = p.read_text(encoding="utf-8-sig", errors="replace")
                for m in STATIC_OR_DYNAMIC_SQL_RE.finditer(txt):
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
                        snippet = _extract_statement_snippet(txt, m.start(), m.end())
                        dyn_feats = _detect_sql_features(verb, snippet)
                        key = (rel, verb, expr)
                        res = DYNAMIC_WRITE_RESOLUTIONS.get(key)
                        if res is None and rel.startswith("ml-controller/pg_mirror/"):
                            dynamic_writers.append(
                                {
                                    "file": rel,
                                    "line": line,
                                    "verb": verb,
                                    "expr": expr,
                                    "context": _classify_context(rel, nr_closures),
                                    "writes_learning_db": False,
                                    "resolved_learning_tables": [],
                                    "resolution_category": "pg_mirror_pg_side_sql",
                                    "is_retention": False,
                                    "retention_reason": None,
                                    "sql_features": dyn_feats,
                                    "evidence": (
                                        "ml-controller/pg_mirror/ PG-side mirror SQL (targets PostgreSQL; "
                                        "learning D1 writes forbidden by scan_pg_mirror_forbidden_learning_d1_writes)"
                                    ),
                                }
                            )
                        elif res is None:
                            dynamic_writers.append(
                                {
                                    "file": rel,
                                    "line": line,
                                    "verb": verb,
                                    "expr": expr,
                                    "context": _classify_context(rel, nr_closures),
                                    "writes_learning_db": None,
                                    "resolved_learning_tables": [],
                                    "resolution_category": "UNRESOLVED",
                                    "is_retention": False,
                                    "retention_reason": None,
                                    "sql_features": dyn_feats,
                                    "evidence": "UNRESOLVED: new dynamic SQL write must be classified in DYNAMIC_WRITE_RESOLUTIONS",
                                }
                            )
                        else:
                            dynamic_writers.append(
                                {
                                    "file": rel,
                                    "line": line,
                                    "verb": verb,
                                    "expr": expr,
                                    "context": _classify_context(rel, nr_closures),
                                    "writes_learning_db": bool(res["writes_learning_db"]),
                                    "resolved_learning_tables": sorted(res["resolved_learning_tables"]),
                                    "resolution_category": res["resolution_category"],
                                    "is_retention": bool(res["is_retention"]),
                                    "retention_reason": res["retention_reason"],
                                    "sql_features": dyn_feats,
                                    "evidence": res["evidence"],
                                }
                            )
                        continue

                    assert target is not None
                    tl = target.lower()
                    if tl not in learning_tables:
                        continue

                    snippet = _extract_statement_snippet(txt, m.start(), m.end())
                    feats = _detect_sql_features(verb, snippet)
                    is_multi, omits_ra, insert_shape = _check_multi_row_insert(
                        verb, tl, snippet, rowid_alias_tables
                    )
                    non_learning = NON_LEARNING_DB_STATIC_SITES.get((rel, verb, tl))
                    writes_learning_db = True if non_learning is None else bool(non_learning["writes_learning_db"])
                    non_learning_reason = None if non_learning is None else non_learning["non_learning_reason"]

                    ret_reason = RETENTION_STATIC_SITES.get((rel, verb, tl))
                    is_retention = ret_reason is not None

                    static_writers.append(
                        {
                            "file": rel,
                            "line": line,
                            "verb": verb,
                            "table": tl,
                            "context": _classify_context(rel, nr_closures),
                            "writes_learning_db": writes_learning_db,
                            "non_learning_reason": non_learning_reason,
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

    # Per-file learning tables actually written to learning D1.
    file_to_learning_tables: dict[str, set[str]] = defaultdict(set)
    for row in static_writers:
        if row["writes_learning_db"]:
            file_to_learning_tables[row["file"]].add(row["table"])
    for row in dynamic_writers:
        if row["writes_learning_db"]:
            for t in row["resolved_learning_tables"]:
                file_to_learning_tables[row["file"]].add(t)

    # Per-process / per-job written learning table lists (for inflight & unmirrored_context markers).
    process_table_lists: dict[str, dict[str, Any]] = {}
    if include_closures:
        worker_tables = sorted(
            t for f, ts in file_to_learning_tables.items() if f.startswith("worker/src/") for t in ts
        )
        process_table_lists["worker"] = {
            "entrypoint": "worker/src/index.ts",
            "context": "W1",
            "runtime_learning_writes_possible": True,
            "tables": worker_tables,
        }
        for proc_name, entry in NODE_RUNNER_ENTRYPOINTS.items():
            closure = nr_closures[proc_name]
            static_closure_tables = sorted(
                t for f in closure for t in file_to_learning_tables.get(f, set())
            )
            if proc_name == "node:atomic":
                process_table_lists[proc_name] = {
                    "entrypoint": entry,
                    "context": "W3",
                    "runtime_learning_writes_possible": False,
                    "runtime_reason": (
                        "atomicPopulationJobMain.ts:14-22 binds only read-only OPS_DB and does not bind LEARNING_DB"
                    ),
                    "tables": [],
                    "static_import_closure_tables": static_closure_tables,
                }
            elif proc_name == "node:native_paper":
                process_table_lists[proc_name] = {
                    "entrypoint": entry,
                    "context": "SEALED_NATIVE_HOST",
                    "runtime_learning_writes_possible": False,
                    "runtime_reason": (
                        "native_paper_sandbox.py:61,133-134,388 executes strictly in private :memory: SQLite"
                    ),
                    "tables": [],
                    "static_import_closure_tables": static_closure_tables,
                }
            else:
                process_table_lists[proc_name] = {
                    "entrypoint": entry,
                    "context": "W3",
                    "runtime_learning_writes_possible": True,
                    "tables": static_closure_tables,
                }

        py_edges_cache: dict[str, list[Path]] = {}
        for proc_name, entry in CONTROLLER_PROCESS_ENTRYPOINTS.items():
            py_cl = _compute_py_closure(repo_root, entry, edges_cache=py_edges_cache)
            py_tables = sorted(t for f in py_cl for t in file_to_learning_tables.get(f, set()))
            entry_rec: dict[str, Any] = {
                "entrypoint": entry,
                "context": "C1" if proc_name == "controller:service" else "C2",
                "runtime_learning_writes_possible": len(py_tables) > 0 or proc_name in {
                    "controller:screener-v2",
                    "controller:s12-structure-batch",
                },
                "tables": py_tables,
            }
            if proc_name == "controller:screener-v2":
                entry_rec["node_child_process"] = "node:screener"
                entry_rec["node_child_tables"] = process_table_lists["node:screener"]["tables"]
            elif proc_name == "controller:s12-structure-batch":
                entry_rec["node_child_process"] = "node:s12"
                entry_rec["node_child_tables"] = process_table_lists["node:s12"]["tables"]
            process_table_lists[proc_name] = entry_rec

    # SQL feature counts across active learning-DB writes (§2.2: static + dynamic).
    feature_counts: Counter[str] = Counter()
    for row in static_writers:
        if row["writes_learning_db"]:
            for feat in row["sql_features"]:
                feature_counts[feat] += 1
    for row in dynamic_writers:
        if row["writes_learning_db"]:
            for feat in row.get("sql_features", []):
                feature_counts[feat] += 1

    # Retention summary (§10-6).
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
        if r["writes_learning_db"] and r["is_retention"]
    ] + [
        {
            "kind": "dynamic",
            "file": r["file"],
            "line": r["line"],
            "verb": r["verb"],
            "expr": r["expr"],
            "tables": r["resolved_learning_tables"],
            "reason": r["retention_reason"],
        }
        for r in dynamic_writers
        if r["writes_learning_db"] and r["is_retention"]
    ]

    # §10-5 multi-row id-less INSERT summary.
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
        if r["writes_learning_db"] and r["omits_rowid_alias_pk"]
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
        if r["writes_learning_db"] and r["is_multi_row_insert"] and not r["omits_rowid_alias_pk"]
    ]

    dynamic_multi_row_rowid_alias_review = [
        {
            "file": r["file"],
            "line": r["line"],
            "verb": r["verb"],
            "expr": r["expr"],
            "resolved_learning_tables": r["resolved_learning_tables"],
            "rowid_alias_overlap": sorted(
                t for t in r["resolved_learning_tables"] if t in rowid_alias_tables
            ),
            "omits_rowid_alias_pk": False,
            "evidence": (
                "worker/src/lib/dataDomainShadowBackfill.ts:178-206,1413 "
                "(upsertDomainRows always passes full table `columns` including `primaryKeys` in "
                "INSERT INTO ... (${columnSql}) VALUES ${multiValueSql} ON CONFLICT (${primaryKeys}); "
                "rowid_alias PK is explicitly supplied on every row)"
                if r["file"] == "worker/src/lib/dataDomainShadowBackfill.ts"
                else r["evidence"]
            ),
        }
        for r in dynamic_writers
        if r["writes_learning_db"] and r["verb"].startswith(("INSERT", "REPLACE"))
    ]

    active_static = [r for r in static_writers if r["writes_learning_db"]]
    active_dynamic = [r for r in dynamic_writers if r["writes_learning_db"]]
    written_tables = sorted(
        {r["table"] for r in active_static}
        | {t for r in active_dynamic for t in r["resolved_learning_tables"]}
    )
    unwritten_tables = sorted(learning_tables - set(written_tables))

    return {
        "schema_version": INVENTORY_SCHEMA_VERSION,
        "spec_ref": "output/cloudsql-s1-stage1-20261219/SPEC.md",
        "scan_roots": list(scan_roots),
        "learning_table_count": len(learning_tables),
        "summary": {
            "static_writes_total": len(static_writers),
            "static_writes_learning_db": len(active_static),
            "static_files_learning_db": len({r["file"] for r in active_static}),
            "dynamic_writes_total": len(dynamic_writers),
            "dynamic_writes_learning_db": len(active_dynamic),
            "dynamic_unresolved_count": sum(1 for r in dynamic_writers if r["resolution_category"] == "UNRESOLVED"),
            "written_learning_tables_count": len(written_tables),
            "unwritten_learning_tables_count": len(unwritten_tables),
            "retention_write_sites_count": len(retention_writers),
            "multi_row_idless_rowid_alias_count": len(multi_row_rowid_alias_omitted),
        },
        "sql_feature_summary": dict(sorted(feature_counts.items())),
        "written_learning_tables": written_tables,
        "unwritten_learning_tables": unwritten_tables,
        "static_writers": static_writers,
        "dynamic_writers": dynamic_writers,
        "retention_writers": retention_writers,
        "process_table_lists": process_table_lists,
        "multi_row_idless_inserts": {
            "rowid_alias_tables": dict(sorted(rowid_alias_tables.items())),
            "rowid_alias_multi_row_idless_sites": multi_row_rowid_alias_omitted,
            "non_rowid_alias_multi_row_sites_count": len(multi_row_non_rowid_alias),
            "non_rowid_alias_multi_row_tables": sorted({r["table"] for r in multi_row_non_rowid_alias}),
            "dynamic_multi_row_rowid_alias_review": dynamic_multi_row_rowid_alias_review,
            "conclusion": (
                "0 rowid_alias learning tables receive multi-row id-less INSERTs in production code "
                "(both static and dynamic INSERTs audited): all id-omitting static INSERTs into "
                "rowid_alias tables are single-row VALUES (...), INSERT...SELECT explicitly supplies "
                "the PK column, and dynamic multi-row INSERT in dataDomainShadowBackfill.ts:178-206 "
                "explicitly supplies all table columns including primaryKeys. "
                "Contiguous rowid derivation in S1-1 is not required."
                if not multi_row_rowid_alias_omitted
                else f"ALERT: {len(multi_row_rowid_alias_omitted)} multi-row id-less INSERT site(s) hit rowid_alias tables"
            ),
        },
    }


def _strip_ts_comments_preserve_newlines(src: str) -> str:
    """Strip // and /* */ comments while preserving line count and string/regex literals."""
    out: list[str] = []
    i = 0
    n = len(src)
    while i < n:
        ch = src[i]
        nxt = src[i + 1] if i + 1 < n else ""
        if ch in ("'", '"', "`"):
            quote = ch
            out.append(ch)
            i += 1
            while i < n:
                c = src[i]
                out.append(c)
                if c == "\\" and i + 1 < n:
                    out.append(src[i + 1])
                    i += 2
                    continue
                if c == quote:
                    i += 1
                    break
                i += 1
            continue
        if ch == "/" and nxt == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
            continue
        if ch == "/" and nxt == "*":
            i += 2
            while i + 1 < n and not (src[i] == "*" and src[i + 1] == "/"):
                if src[i] == "\n":
                    out.append("\n")
                i += 1
            i = min(n, i + 2)
            out.append(" ")
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def scan_forbidden_learning_d1_methods(repo_root: Path) -> list[dict[str, Any]]:
    """Ratchet (§10-2): forbid `.exec(` and `.dump(` on learning D1 bindings in worker/src.

    Detects:
      1. Direct chained calls: `env.LEARNING_DB.exec(`, `databaseForDataDomain(..., 'learning').exec(`,
         `databaseForTable(..., '<learning_table>').exec(`, `RestD1Database.fromEnv('CF_D1_LEARNING_DB_ID').exec(`,
         `createLearningMirrorD1(...).exec(` (and `.dump(` for each).
      2. Aliased variables assigned from any of the above learning D1 expressions, then called with
         `<var>.exec(` or `<var>.dump(`.
      3. Any `.dump(` on any D1Database-typed parameter/variable in files that touch learning tables
         or `LEARNING_DB`, and `.exec(` on `D1Database`-typed variables in learning files (ignoring
         `RegExp` literals and regex variables).
    """
    schema_info = load_learning_schema_info(repo_root)
    learning_tables: set[str] = schema_info["tables"]

    direct_binding_re = re.compile(
        r"(?:\b\w+\.LEARNING_DB"
        r"|\bdatabaseForDataDomain\s*\([^)]*['\"]learning['\"][^)]*\)"
        r"|\bRestD1Database\.fromEnv\s*\(\s*['\"]CF_D1_LEARNING_DB_ID['\"]\s*\)"
        r"|\bcreateLearningMirrorD1\s*\([^)]*\)"
        r"|\bdatabaseForTable\s*\([^,]+,\s*['\"]([a-z0-9_]+)['\"][^)]*\)"
        r")\s*(?:\?|!)?\.\s*(exec|dump)\s*\(",
        re.IGNORECASE | re.S,
    )

    assign_learning_re = re.compile(
        r"\b(?:const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*(?::[^=]+)?=\s*"
        r"(?:await\s+)?(?:"
        r"\w+\.LEARNING_DB\b"
        r"|databaseForDataDomain\s*\([^)]*['\"]learning['\"][^)]*\)"
        r"|RestD1Database\.fromEnv\s*\(\s*['\"]CF_D1_LEARNING_DB_ID['\"]\s*\)"
        r"|createLearningMirrorD1\s*\("
        r"|databaseForTable\s*\([^,]+,\s*['\"]([a-z0-9_]+)['\"]"
        r")",
        re.S,
    )

    destructure_learning_re = re.compile(
        r"(?:\b(?:const|let|var)\s*|\(\s*)\{([^}]*\bLEARNING_DB\b[^}]*)\}",
        re.S,
    )
    destructure_binding_re = re.compile(
        r"\bLEARNING_DB\b(?:\s*:\s*([A-Za-z_$][A-Za-z0-9_$]*))?"
    )

    d1_param_re = re.compile(r"\b([A-Za-z_$][A-Za-z0-9_$]*)\s*:\s*D1Database\b")
    regex_var_re = re.compile(
        r"\b(?:const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*(?::\s*RegExp\s*)?=\s*(?:/|new\s+RegExp\b)"
    )

    violations: list[dict[str, Any]] = []
    worker_src = repo_root / "worker" / "src"
    if not worker_src.exists():
        return violations

    for p in sorted(worker_src.rglob("*.ts")):
        rel = p.relative_to(repo_root).as_posix()
        if SKIP_PATH_RE.search(rel):
            continue
        raw = p.read_text(encoding="utf-8-sig", errors="replace")
        cleaned = _strip_ts_comments_preserve_newlines(raw)

        # 1. Direct chained `.exec(` / `.dump(` on a learning D1 expression.
        for m in direct_binding_re.finditer(cleaned):
            tbl_arg = m.group(1)
            if tbl_arg and tbl_arg.lower() not in learning_tables:
                continue
            method = m.group(2).lower()
            line = cleaned.count("\n", 0, m.start()) + 1
            violations.append(
                {
                    "file": rel,
                    "line": line,
                    "method": method,
                    "kind": "direct_learning_binding",
                    "excerpt": re.sub(r"\s+", " ", m.group(0))[:120],
                }
            )

        # 2. Aliased / destructured learning D1 bindings (`const db = ...`, `const { LEARNING_DB } = env`,
        # `const { LEARNING_DB: ldb } = env`, or `({ LEARNING_DB }: Env)`).
        learning_vars: set[str] = set()
        for m in assign_learning_re.finditer(cleaned):
            tbl_arg = m.group(2)
            if tbl_arg and tbl_arg.lower() not in learning_tables:
                continue
            learning_vars.add(m.group(1))
        for dm in destructure_learning_re.finditer(cleaned):
            inner = dm.group(1)
            bm = destructure_binding_re.search(inner)
            if bm:
                alias = bm.group(1) or "LEARNING_DB"
                learning_vars.add(alias)

        # 3. `D1Database`-typed parameters in files that reference learning tables or LEARNING_DB.
        touches_learning = bool(
            learning_vars
            or "LEARNING_DB" in cleaned
            or re.search(r"['\"]learning['\"]", cleaned)
            or any(re.search(rf"\b{re.escape(t)}\b", cleaned) for t in learning_tables)
        )
        if touches_learning:
            regex_vars = {m.group(1) for m in regex_var_re.finditer(cleaned)}
            for m in d1_param_re.finditer(cleaned):
                vname = m.group(1)
                if vname not in regex_vars:
                    learning_vars.add(vname)

        if not learning_vars:
            continue

        # Check calls `<var>.exec(` or `<var>.dump(` (including `?.` and TS non-null `!.`,
        # making sure it's not a property of another object and not a RegExp literal).
        var_alt = "|".join(re.escape(v) for v in sorted(learning_vars))
        call_re = re.compile(rf"(?<![.\w$])({var_alt})\s*(?:\?|!)?\.\s*(exec|dump)\s*\(")
        for m in call_re.finditer(cleaned):
            var_name = m.group(1)
            method = m.group(2).lower()
            line = cleaned.count("\n", 0, m.start()) + 1
            violations.append(
                {
                    "file": rel,
                    "line": line,
                    "method": method,
                    "kind": "aliased_or_typed_d1_binding",
                    "variable": var_name,
                    "excerpt": re.sub(r"\s+", " ", cleaned[max(0, m.start() - 20):m.end() + 40])[:120],
                }
            )

    # Deduplicate by (file, line, method).
    dedup: dict[tuple[str, int, str], dict[str, Any]] = {}
    for v in violations:
        dedup[(v["file"], v["line"], v["method"])] = v
    return sorted(dedup.values(), key=lambda x: (x["file"], x["line"], x["method"]))


_PG_MIRROR_D1_WRITE_METHODS: frozenset[str] = frozenset(
    {
        "execute",
        "batch_execute",
        "atomic_batch_execute",
        "batch",
        "_raw_batch_execute",
        "exec",
        "write",
    }
)
_PG_MIRROR_SQL_DML_RE = re.compile(
    r"\b(?:INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO"
    r"|REPLACE\s+INTO"
    r"|DELETE\s+FROM"
    r"|UPDATE(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+\S+\s+SET)\b",
    re.IGNORECASE,
)


def _ast_is_learning_domain_client_ctor(node: ast.AST) -> bool:
    """True when `node` constructs/fetches a LEARNING-domain D1 client."""
    if not isinstance(node, ast.Call):
        return False
    fn = node.func
    fn_name = fn.id if isinstance(fn, ast.Name) else (fn.attr if isinstance(fn, ast.Attribute) else "")
    if fn_name not in {"DomainD1Client", "client_for_domain"}:
        return False
    for arg in list(node.args) + [kw.value for kw in node.keywords]:
        if isinstance(arg, ast.Attribute) and arg.attr == "LEARNING":
            return True
        if isinstance(arg, ast.Constant) and isinstance(arg.value, str) and arg.value.lower() == "learning":
            return True
    return False


def _ast_expr_target_key(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
        return f"{node.value.id}.{node.attr}"
    return None


def _ast_non_docstring_strings(node: ast.AST) -> list[tuple[int, str]]:
    """Collect string constants and f-string literal fragments inside `node`, skipping docstrings."""
    doc_nodes: set[int] = set()
    for sub in ast.walk(node):
        if isinstance(sub, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if (
                sub.body
                and isinstance(sub.body[0], ast.Expr)
                and isinstance(sub.body[0].value, ast.Constant)
                and isinstance(sub.body[0].value.value, str)
            ):
                doc_nodes.add(id(sub.body[0].value))
    out: list[tuple[int, str]] = []
    for sub in ast.walk(node):
        if isinstance(sub, ast.JoinedStr):
            parts = [
                v.value if isinstance(v, ast.Constant) and isinstance(v.value, str) else " <expr> "
                for v in sub.values
            ]
            out.append((getattr(sub, "lineno", 0), "".join(parts)))
        elif isinstance(sub, ast.Constant) and isinstance(sub.value, str) and id(sub) not in doc_nodes:
            out.append((getattr(sub, "lineno", 0), sub.value))
    return out


def scan_pg_mirror_forbidden_learning_d1_writes(repo_root: Path) -> list[dict[str, Any]]:
    """Fail-closed ratchet (CR F3): forbid any learning D1 write under `ml-controller/pg_mirror/`.

    `ml-controller/pg_mirror/` executes PG-side mirror/apply/catchup/parity SQL and OPS D1 outbox
    writes, and may perform SELECT/EXPLAIN reads against learning D1, but MUST NEVER write to
    learning D1. This ratchet inspects Python AST across all non-test `.py` files under
    `ml-controller/pg_mirror/` and flags:
      1. Any write method (`.execute`, `.batch_execute`, `.atomic_batch_execute`, `.batch`,
         `._raw_batch_execute`, `.exec`, `.write`) called directly or via an alias/`self.<attr>` on
         `DomainD1Client(D1DataDomain.LEARNING)` / `client_for_domain(D1DataDomain.LEARNING)`.
      2. Any unscoped `d1_client.execute` / `d1_client.batch_execute` / `d1_client.atomic_batch_execute`
         / `d1_client._raw_batch_execute` call (OPS writes must use explicit OPS client or `_ops_d1_post`).
      3. Any function or class that references `CF_D1_LEARNING_DB_ID` or `D1DataDomain.LEARNING`
         AND contains non-docstring SQL DML strings (preventing raw `_post` / HTTP DML writes to learning D1).
    """
    pg_mirror_dir = repo_root / "ml-controller" / "pg_mirror"
    if not pg_mirror_dir.is_dir():
        return []

    violations: list[dict[str, Any]] = []
    for p in sorted(pg_mirror_dir.rglob("*.py")):
        rel = p.relative_to(repo_root).as_posix()
        if SKIP_PATH_RE.search(rel):
            continue
        raw = p.read_text(encoding="utf-8-sig", errors="replace")
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
                tree = ast.parse(raw, filename=str(p))
        except SyntaxError as exc:
            violations.append(
                {
                    "file": rel,
                    "line": exc.lineno or 1,
                    "kind": "pg_mirror_syntax_error",
                    "detail": f"Cannot AST-verify {rel}: {exc.msg}",
                }
            )
            continue

        # Collect variables / `self.<attr>` bound to a LEARNING-domain D1 client.
        learning_client_vars: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and _ast_is_learning_domain_client_ctor(node.value):
                for tgt in node.targets:
                    k = _ast_expr_target_key(tgt)
                    if k:
                        learning_client_vars.add(k)
            elif isinstance(node, ast.AnnAssign) and node.value and _ast_is_learning_domain_client_ctor(node.value):
                k = _ast_expr_target_key(node.target)
                if k:
                    learning_client_vars.add(k)

        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute):
                continue
            method = node.func.attr
            recv = node.func.value
            line = getattr(node, "lineno", 1)

            # 1a. Direct chained call: DomainD1Client(D1DataDomain.LEARNING).execute(...)
            if method in _PG_MIRROR_D1_WRITE_METHODS and _ast_is_learning_domain_client_ctor(recv):
                violations.append(
                    {
                        "file": rel,
                        "line": line,
                        "kind": "pg_mirror_learning_d1_write_method",
                        "detail": f"Direct write method `.{method}()` on learning D1 client",
                    }
                )
            # 1b. Aliased / attribute learning client call: learning_client.execute(...)
            recv_key = _ast_expr_target_key(recv)
            if method in _PG_MIRROR_D1_WRITE_METHODS and recv_key and recv_key in learning_client_vars:
                violations.append(
                    {
                        "file": rel,
                        "line": line,
                        "kind": "pg_mirror_learning_d1_write_method",
                        "detail": f"Write method `.{method}()` on learning D1 client `{recv_key}`",
                    }
                )
            # 2. Unscoped d1_client.execute / batch_execute / atomic_batch_execute
            if (
                method in {"execute", "batch_execute", "atomic_batch_execute", "_raw_batch_execute"}
                and isinstance(recv, ast.Name)
                and recv.id == "d1_client"
            ):
                violations.append(
                    {
                        "file": rel,
                        "line": line,
                        "kind": "pg_mirror_unscoped_d1_client_write",
                        "detail": f"Unscoped `d1_client.{method}()` forbidden in ml-controller/pg_mirror/",
                    }
                )

        # 3. Class / top-level function scope mixing learning DB reference with SQL DML strings.
        for scope in tree.body:
            if not isinstance(scope, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            refs_learning = False
            calls_transport = False
            for sub in ast.walk(scope):
                if isinstance(sub, ast.Constant) and sub.value == "CF_D1_LEARNING_DB_ID":
                    refs_learning = True
                elif isinstance(sub, ast.Attribute) and sub.attr == "LEARNING":
                    refs_learning = True
                elif isinstance(sub, ast.Call) and isinstance(sub.func, ast.Attribute):
                    if sub.func.attr in {"_post", "_post_raw", "post"} | _PG_MIRROR_D1_WRITE_METHODS:
                        calls_transport = True
            if not (refs_learning and calls_transport):
                continue
            for lineno, sval in _ast_non_docstring_strings(scope):
                if _PG_MIRROR_SQL_DML_RE.search(sval):
                    excerpt = re.sub(r"\s+", " ", sval)[:80]
                    violations.append(
                        {
                            "file": rel,
                            "line": lineno or getattr(scope, "lineno", 1),
                            "kind": "pg_mirror_learning_scope_sql_dml",
                            "detail": (
                                f"Scope `{scope.name}` references learning D1 and contains SQL DML "
                                f"(`{excerpt}`)"
                            ),
                        }
                    )

    violations.sort(key=lambda v: (v["file"], v["line"], v["kind"]))
    return violations


def _strip_sql_comments(sql: str) -> str:
    return sl._strip_sql_comments(sql)


def _validate_pg_migration_sql(path: Path) -> list[str]:
    """Validate PG migration SQL hygiene & SPEC §3.10 rules."""
    errors: list[str] = []
    raw = path.read_text(encoding="utf-8-sig", errors="replace")
    stripped = _strip_sql_comments(raw).strip()
    if not stripped:
        errors.append(f"{path.name}: PG migration contains no executable SQL statements")
        return errors

    sqlite_only_patterns: list[tuple[re.Pattern[str], str]] = [
        (re.compile(r"\bAUTOINCREMENT\b", re.I), "SQLite-only AUTOINCREMENT (use GENERATED BY DEFAULT AS IDENTITY)"),
        (re.compile(r"\bWITHOUT\s+ROWID\b", re.I), "SQLite-only WITHOUT ROWID"),
        (re.compile(r"\bPRAGMA\b", re.I), "SQLite-only PRAGMA"),
        (re.compile(r"\bINSERT\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK)\b", re.I), "SQLite-only INSERT OR ..."),
        (re.compile(r"\bdatetime\s*\(\s*'now'", re.I), "SQLite-only datetime('now')"),
    ]
    for pat, msg in sqlite_only_patterns:
        if pat.search(stripped):
            errors.append(f"{path.name}: {msg}")

    # SPEC §3.10: any new or modified trigger function MUST carry `SET search_path = learning, pg_temp`.
    func_re = re.compile(
        r"\bCREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\b[\s\S]*?\bRETURNS\s+TRIGGER\b[\s\S]*?(?:;|$)",
        re.I,
    )
    for m in func_re.finditer(stripped):
        body = m.group(0)
        if not re.search(r"\bSET\s+search_path\s*=\s*learning\s*,\s*pg_temp\b", body, re.I):
            errors.append(
                f"{path.name}: trigger function missing required `SET search_path = learning, pg_temp` (SPEC §3.10)"
            )
    return errors


def check_learning_migration_pg_pairs(
    repo_root: Path,
    manifest_path: Path | None = None,
) -> dict[str, Any]:
    """Ratchet (Q4, SPEC §3.10 / §9a Q4): every new learning D1 migration MUST have a PG counterpart."""
    mpath = manifest_path or (repo_root / "scripts/cloudsql/learning_pg_migration_manifest.json")
    if not mpath.is_file():
        return {
            "ok": False,
            "errors": [f"Missing Q4 migration manifest: {mpath}"],
            "new_d1_migrations": [],
            "missing_pg_counterparts": [],
            "orphan_pg_migrations": [],
        }

    manifest = json.loads(mpath.read_text(encoding="utf-8"))
    if manifest.get("schema_version") != MIGRATION_MANIFEST_SCHEMA_VERSION:
        return {
            "ok": False,
            "errors": [f"Unexpected manifest schema_version: {manifest.get('schema_version')}"],
            "new_d1_migrations": [],
            "missing_pg_counterparts": [],
            "orphan_pg_migrations": [],
        }

    baseline_list = manifest.get("baseline_migrations")
    if not isinstance(baseline_list, list) or not baseline_list:
        return {
            "ok": False,
            "errors": ["baseline_migrations must be a non-empty list"],
            "new_d1_migrations": [],
            "missing_pg_counterparts": [],
            "orphan_pg_migrations": [],
        }

    baseline_set = set(baseline_list)
    d1_dir = repo_root / manifest.get("d1_migrations_dir", DEFAULT_D1_LEARNING_MIGRATIONS_REL)
    pg_dir = repo_root / manifest.get("pg_migrations_dir", DEFAULT_PG_MIGRATIONS_REL)

    d1_files = sorted(p.name for p in d1_dir.glob("*.sql")) if d1_dir.is_dir() else []
    pg_files = sorted(p.name for p in pg_dir.glob("*.sql")) if pg_dir.is_dir() else []

    d1_set = set(d1_files)
    pg_set = set(pg_files)

    errors: list[str] = []
    missing_baseline = sorted(baseline_set - d1_set)
    if missing_baseline:
        errors.append(f"Baseline D1 migration(s) missing on disk: {missing_baseline}")

    new_d1 = sorted(d1_set - baseline_set)
    missing_pg = sorted(name for name in new_d1 if name not in pg_set)
    for name in missing_pg:
        errors.append(
            f"Q4 ratchet violation: new learning D1 migration `{name}` lacks PG counterpart "
            f"`{manifest.get('pg_migrations_dir', DEFAULT_PG_MIGRATIONS_REL)}/{name}`"
        )

    orphan_pg = sorted(name for name in pg_files if name not in d1_set)
    for name in orphan_pg:
        errors.append(
            f"Q4 ratchet violation: orphan PG migration `{name}` has no matching D1 migration in "
            f"`{manifest.get('d1_migrations_dir', DEFAULT_D1_LEARNING_MIGRATIONS_REL)}`"
        )

    for name in pg_files:
        if name in d1_set:
            errors.extend(_validate_pg_migration_sql(pg_dir / name))

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "baseline_count": len(baseline_set),
        "d1_migration_count": len(d1_files),
        "new_d1_migrations": new_d1,
        "pg_migrations_present": pg_files,
        "missing_pg_counterparts": missing_pg,
        "orphan_pg_migrations": orphan_pg,
    }


def check_inventory_ratchet(
    repo_root: Path,
    inventory_path: Path | None = None,
    *,
    include_closures: bool = True,
) -> dict[str, Any]:
    """Compare live scan (including process closures) against committed `learning_writer_inventory.json`."""
    ipath = inventory_path or (repo_root / "scripts/cloudsql/learning_writer_inventory.json")
    if not ipath.is_file():
        return {"ok": False, "errors": [f"Missing learning writer inventory: {ipath}"]}

    committed = json.loads(ipath.read_text(encoding="utf-8"))
    if committed.get("schema_version") != INVENTORY_SCHEMA_VERSION:
        return {
            "ok": False,
            "errors": [f"Inventory schema_version mismatch: {committed.get('schema_version')}"],
        }

    live = scan_learning_writers(repo_root, include_closures=include_closures)
    errors: list[str] = []

    # 1. Static writers multiset ratchet: fail if live has ANY writer not registered (or more occurrences).
    live_static = Counter((r["file"], r["verb"], r["table"]) for r in live["static_writers"])
    reg_static = Counter((r["file"], r["verb"], r["table"]) for r in committed.get("static_writers", []))

    for key, live_cnt in sorted(live_static.items()):
        reg_cnt = reg_static.get(key, 0)
        if live_cnt > reg_cnt:
            errors.append(
                f"Unregistered static learning writer: file={key[0]} verb={key[1]} table={key[2]} "
                f"(live={live_cnt}, registered={reg_cnt})"
            )

    # 2. Dynamic writers multiset ratchet + zero unresolved allowed.
    # PG-side mirror SQL under `ml-controller/pg_mirror/` is governed by the fail-closed
    # `scan_pg_mirror_forbidden_learning_d1_writes` ratchet so S1-1/S1-3/S1-4/S1-5 do not need
    # to edit S1-0's inventory JSON on every PG SQL string.
    for row in live["dynamic_writers"]:
        if row["resolution_category"] == "UNRESOLVED":
            errors.append(
                f"Unresolved dynamic SQL write: {row['file']}:{row['line']} {row['verb']} {row['expr']}"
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
                f"Unregistered dynamic SQL write: file={key[0]} verb={key[1]} expr={key[2]} "
                f"(live={live_cnt}, registered={reg_cnt})"
            )

    # 3. Live `process_table_lists` ratchet (CR F2): recomputed closures must match committed JSON.
    if include_closures:
        live_ptl = live.get("process_table_lists") or {}
        reg_ptl = committed.get("process_table_lists") or {}
        if not reg_ptl:
            errors.append("Committed inventory missing `process_table_lists`")
        else:
            for proc_name, live_rec in sorted(live_ptl.items()):
                reg_rec = reg_ptl.get(proc_name)
                if not isinstance(reg_rec, dict):
                    errors.append(f"process_table_lists missing process `{proc_name}` in committed inventory")
                    continue
                if bool(live_rec.get("runtime_learning_writes_possible")) != bool(
                    reg_rec.get("runtime_learning_writes_possible")
                ):
                    errors.append(
                        f"process_table_lists[{proc_name}].runtime_learning_writes_possible drift: "
                        f"live={live_rec.get('runtime_learning_writes_possible')} "
                        f"committed={reg_rec.get('runtime_learning_writes_possible')}"
                    )
                live_tbls = set(live_rec.get("tables") or [])
                reg_tbls = set(reg_rec.get("tables") or [])
                if live_tbls != reg_tbls:
                    added = sorted(live_tbls - reg_tbls)
                    removed = sorted(reg_tbls - live_tbls)
                    errors.append(
                        f"process_table_lists[{proc_name}].tables drift: added={added} removed={removed}"
                    )
                if "node_child_tables" in live_rec or "node_child_tables" in reg_rec:
                    live_child = set(live_rec.get("node_child_tables") or [])
                    reg_child = set(reg_rec.get("node_child_tables") or [])
                    if live_child != reg_child:
                        errors.append(
                            f"process_table_lists[{proc_name}].node_child_tables drift: "
                            f"added={sorted(live_child - reg_child)} removed={sorted(reg_child - live_child)}"
                        )
            extra_committed = sorted(set(reg_ptl.keys()) - set(live_ptl.keys()))
            if extra_committed:
                errors.append(f"process_table_lists has stale unknown process(es): {extra_committed}")

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "live_static_count": len(live["static_writers"]),
        "registered_static_count": len(committed.get("static_writers", [])),
        "live_dynamic_count": len(live["dynamic_writers"]),
        "registered_dynamic_count": len(committed.get("dynamic_writers", [])),
        "live_pg_mirror_pg_side_sql_count": sum(
            1 for r in live["dynamic_writers"] if r["resolution_category"] == "pg_mirror_pg_side_sql"
        ),
        "live_inventory": live,
    }


def check_verification_evidence_ratchet(
    repo_root: Path,
    evidence_path: Path | None = None,
    *,
    live_inventory: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Recompute all 7 verification items live and enforce both invariants & committed JSON parity (CR F2)."""
    epath = evidence_path or (repo_root / "scripts/cloudsql/s1_0_verification_evidence.json")
    if not epath.is_file():
        return {"ok": False, "errors": [f"Missing verification evidence JSON: {epath}"]}

    committed = json.loads(epath.read_text(encoding="utf-8"))
    if committed.get("schema_version") != EVIDENCE_SCHEMA_VERSION:
        return {
            "ok": False,
            "errors": [f"Evidence schema_version mismatch: {committed.get('schema_version')}"],
        }

    live = build_verification_evidence(repo_root, inventory=live_inventory)
    lv = live["verifications"]
    cv = committed.get("verifications") or {}
    errors: list[str] = []

    # 1. Hard safety invariants (fail even if someone tampered with committed JSON to match a broken live state).
    if lv["modal_runtime_learning_writes"]["writes_learning_at_runtime"]:
        errors.append("Live invariant failed: modal_runtime_learning_writes.writes_learning_at_runtime is True")
    if lv["native_paper_host_learning_writes"]["writes_learning_d1"]:
        errors.append("Live invariant failed: native_paper_host_learning_writes.writes_learning_d1 is True")
    if not lv["atomic_population_read_only"]["is_read_only_on_learning"]:
        errors.append("Live invariant failed: atomic_population_read_only.is_read_only_on_learning is False")
    if lv["atomic_population_read_only"]["binds_learning_db"]:
        errors.append("Live invariant failed: atomic_population_read_only.binds_learning_db is True")
    if not lv["runtime_ddl_in_pg_ddl"]["all_present_in_pg_ddl"]:
        errors.append("Live invariant failed: runtime_ddl_in_pg_ddl.all_present_in_pg_ddl is False")
    if not lv["node_runner_ops_d1_env"]["has_ops_d1_env_in_deploy_and_node"]:
        errors.append("Live invariant failed: node_runner_ops_d1_env.has_ops_d1_env_in_deploy_and_node is False")
    if lv["multi_row_idless_inserts_s10_5"]["rowid_alias_multi_row_idless_sites"]:
        errors.append("Live invariant failed: multi_row_idless_inserts_s10_5 found rowid_alias multi-row id-less INSERTs")

    # 2. Parity between live recomputed fields and committed `s1_0_verification_evidence.json`.
    def _cmp(section: str, field: str) -> None:
        l_val = lv.get(section, {}).get(field)
        c_val = cv.get(section, {}).get(field)
        if l_val != c_val:
            errors.append(f"Evidence drift at {section}.{field}: live={l_val!r} committed={c_val!r}")

    for field in (
        "writes_learning_at_runtime",
        "writes_learning_at_runtime_confidence",
        "ml_service_direct_sql_dml_hits",
        "services_imports_with_d1_write",
        "opaque_services_module_refs",
        "controller_finlab_d1_proxy_allows_learning",
        "mounted_scope_reachable_writer_files",
    ):
        _cmp("modal_runtime_learning_writes", field)

    # Compare per-module modal audit summary (file + reachable symbol names & write flags).
    def _modal_audit_sig(block: dict[str, Any]) -> list[tuple[str, list[tuple[str, bool]]]]:
        return [
            (
                item["file"],
                [(s["symbol"], bool(s["has_d1_or_sql_write"])) for s in item.get("reachable_symbols", [])],
            )
            for item in block.get("mounted_scope_writer_modules_audit", [])
        ]

    if _modal_audit_sig(lv["modal_runtime_learning_writes"]) != _modal_audit_sig(
        cv.get("modal_runtime_learning_writes", {})
    ):
        errors.append("Evidence drift at modal_runtime_learning_writes.mounted_scope_writer_modules_audit")

    _cmp("native_paper_host_learning_writes", "writes_learning_d1")
    _cmp("native_paper_host_learning_writes", "confidence")
    _cmp("native_paper_host_learning_writes", "confidence_label_zh")
    for field in (
        "is_read_only_on_learning",
        "binds_learning_db",
        "escalation_to_sa_required",
        "confidence",
        "confidence_label_zh",
    ):
        _cmp("atomic_population_read_only", field)
    for field in (
        "all_present_in_pg_ddl",
        "missing_from_pg",
        "confidence",
        "confidence_label_zh",
        "comparison_scope_note",
    ):
        _cmp("runtime_ddl_in_pg_ddl", field)

    live_ddl_set = {
        (o["file"], o["ddl_kind"], o["object_name"])
        for o in lv["runtime_ddl_in_pg_ddl"].get("objects", [])
    }
    comm_ddl_set = {
        (o["file"], o["ddl_kind"], o["object_name"])
        for o in cv.get("runtime_ddl_in_pg_ddl", {}).get("objects", [])
    }
    if live_ddl_set != comm_ddl_set:
        errors.append(
            f"Evidence drift at runtime_ddl_in_pg_ddl.objects: "
            f"added={sorted(live_ddl_set - comm_ddl_set)} removed={sorted(comm_ddl_set - live_ddl_set)}"
        )

    for field in ("has_ops_d1_env_in_deploy_and_node", "confidence", "confidence_label_zh"):
        _cmp("node_runner_ops_d1_env", field)
    for field in ("has_existing_kv_write_client", "confidence", "confidence_label_zh"):
        _cmp("controller_kv_write_client", field)
    for field in (
        "rowid_alias_tables",
        "rowid_alias_multi_row_idless_sites",
        "non_rowid_alias_multi_row_tables",
        "confidence",
        "confidence_label_zh",
    ):
        _cmp("multi_row_idless_inserts_s10_5", field)

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "live_evidence": live,
    }


# Dynamic SQL helper lines where the literal table name is parameterized (a table-binding line in
# the same `where_evidence` string must still carry the table name within ±3 lines).
_OVERRIDES_DYNAMIC_SQL_HELPER_SITES: frozenset[tuple[str, int]] = frozenset(
    {
        ("worker/src/lib/retentionExactRows.ts", 47),
        ("worker/src/lib/auditJsonArchive.ts", 784),
        ("worker/src/lib/dataDomainShadowBackfill.ts", 198),
        ("worker/src/lib/dataDomainShadowBackfill.ts", 423),
        ("ml-controller/services/oof_hot_archive.py", 286),
        ("ml-controller/services/verify_service.py", 581),
    }
)

_OVERRIDES_LATE_MATURING_DAILY_28_TABLES: tuple[str, ...] = (
    "price_horizon_labels_v2",
    "price_horizon_label_rejections_v2",
    "canonical_selection_outcomes_v1",
    "price_horizon_labels_v1",
    "price_horizon_label_rejections_v1",
    "canonical_selection_labels_v4",
    "canonical_selection_label_rejections_v4",
    "meta_shadow_decisions",
)

_STALE_HORIZON_20D_RE = re.compile(
    r"\b20\s*(?:trading\s+days|-session|d\s+horizon)\b|20\s*個交易日",
    re.IGNORECASE,
)


def _extract_programmatic_rewrite_caps(repo_root: Path) -> tuple[dict[str, tuple[int, str]], list[str]]:
    """Derive programmatic rewrite-cap lower bounds directly from production source constants."""
    caps: dict[str, tuple[int, str]] = {}
    errors: list[str] = []

    def _parse_int(rel_path: str, pattern: str, label: str) -> int | None:
        full = repo_root / rel_path
        if not full.is_file():
            errors.append(f"Rewrite-cap source missing: {rel_path}")
            return None
        src = full.read_text(encoding="utf-8-sig", errors="replace")
        m = re.search(pattern, src)
        if not m:
            errors.append(f"Cannot extract {label} from {rel_path}")
            return None
        return int(m.group(1))

    ph_lookback = _parse_int(
        "worker/src/lib/priceHorizonProjection.ts",
        r"\bexport\s+const\s+DEFAULT_LOOKBACK_DAYS\s*=\s*(\d+)",
        "priceHorizonProjection.DEFAULT_LOOKBACK_DAYS",
    )
    outcome_lookback = _parse_int(
        "worker/src/lib/strategyMultiHorizonOutcomes.ts",
        r"\bconst\s+DEFAULT_OUTCOME_LOOKBACK_DAYS\s*=\s*(\d+)",
        "strategyMultiHorizonOutcomes.DEFAULT_OUTCOME_LOOKBACK_DAYS",
    )
    recovery_lookback = _parse_int(
        "worker/src/lib/matureSelectionEvidenceRecovery.ts",
        r"\bconst\s+DEFAULT_LOOKBACK_DAYS\s*=\s*(\d+)",
        "matureSelectionEvidenceRecovery.DEFAULT_LOOKBACK_DAYS",
    )
    cold_mark_limit = _parse_int(
        "worker/src/lib/metaLearningShadowDecisions.ts",
        r"\bexport\s+const\s+META_SHADOW_COLD_MARK_LIMIT\s*=\s*(\d+)",
        "metaLearningShadowDecisions.META_SHADOW_COLD_MARK_LIMIT",
    )
    verify_horizon = _parse_int(
        "ml-controller/services/verify_service.py",
        r"\bVERIFICATION_HORIZON_SESSIONS\s*=\s*(\d+)",
        "verify_service.VERIFICATION_HORIZON_SESSIONS",
    )
    verify_grace = _parse_int(
        "ml-controller/services/verify_service.py",
        r"\bstale_grace_days\s*:\s*int\s*=\s*(\d+)",
        "verify_service.stale_grace_days",
    )
    decision_log_hot = _parse_int(
        "worker/src/lib/retentionLearningDrainGates.ts",
        r"dataset:\s*'strategy_decision_log'[^\n]*hotRetentionDays:\s*(\d+)",
        "retentionLearningDrainGates.strategy_decision_log.hotRetentionDays",
    )

    if ph_lookback is not None:
        caps["price_horizon_labels_v2"] = (
            ph_lookback,
            f"priceHorizonProjection.ts DEFAULT_LOOKBACK_DAYS={ph_lookback}",
        )
        caps["price_horizon_label_rejections_v2"] = (
            ph_lookback,
            f"priceHorizonProjection.ts DEFAULT_LOOKBACK_DAYS={ph_lookback}",
        )
    if outcome_lookback is not None:
        caps["canonical_selection_outcomes_v1"] = (
            outcome_lookback,
            f"strategyMultiHorizonOutcomes.ts DEFAULT_OUTCOME_LOOKBACK_DAYS={outcome_lookback}",
        )
    if recovery_lookback is not None:
        effective_v1 = max(recovery_lookback, ph_lookback or 0)
        for tbl in (
            "price_horizon_labels_v1",
            "price_horizon_label_rejections_v1",
            "canonical_selection_labels_v4",
            "canonical_selection_label_rejections_v4",
        ):
            caps[tbl] = (
                effective_v1,
                f"matureSelectionEvidenceRecovery.ts DEFAULT_LOOKBACK_DAYS={effective_v1}",
            )
    if cold_mark_limit is not None and cold_mark_limit > 0:
        # Daily cold-archive hydration & markColdUnavailableDecisions mutates 190-205d+ old rows (SPEC 12/22).
        caps["meta_shadow_decisions"] = (
            205,
            f"metaLearningShadowDecisions.ts cold-archive hydration/marking (META_SHADOW_COLD_MARK_LIMIT={cold_mark_limit}, >=205d)",
        )
    if verify_horizon is not None and verify_grace is not None:
        # Calendar span covering 5 trading sessions (~7-11d) + stale_grace_days (10d).
        pred_min = verify_horizon + verify_grace + 6
        caps["predictions"] = (
            pred_min,
            f"verify_service.py VERIFICATION_HORIZON_SESSIONS={verify_horizon} + stale_grace_days={verify_grace} (>={pred_min}d)",
        )
    if decision_log_hot is not None:
        caps["strategy_decision_log"] = (
            decision_log_hot,
            f"retentionLearningDrainGates.ts strategy_decision_log hotRetentionDays={decision_log_hot}",
        )
    return caps, errors


def validate_catchup_keyrange_overrides(
    repo_root: Path,
    overrides_path: Path | None = None,
    *,
    citation_proximity_lines: int = 3,
) -> dict[str, Any]:
    """Validate `catchup_keyrange_overrides.json` against live schema, source lines, and rewrite caps."""
    opath = overrides_path or (repo_root / "scripts/cloudsql/catchup_keyrange_overrides.json")
    if not opath.is_file():
        return {"ok": False, "errors": [f"Missing catchup overrides JSON: {opath}"]}

    raw_text = opath.read_text(encoding="utf-8")
    overrides = json.loads(raw_text)
    schema_info = load_learning_schema_info(repo_root)
    tables_spec = overrides.get("tables")
    if not isinstance(tables_spec, dict) or not tables_spec:
        return {"ok": False, "errors": ["catchup_keyrange_overrides.json missing non-empty `tables`"]}

    errors: list[str] = []

    # 1. Forbid stale erroneous "20 trading days / 20-session" wording.
    stale_m = _STALE_HORIZON_20D_RE.search(raw_text)
    if stale_m:
        errors.append(
            f"Stale erroneous 20-session horizon wording found in overrides JSON: {stale_m.group(0)!r}"
        )

    # 2. Extract programmatic rewrite caps from real source files.
    rewrite_caps, cap_errors = _extract_programmatic_rewrite_caps(repo_root)
    errors.extend(cap_errors)

    path_re = re.compile(r"((?:worker|ml-controller|scripts|tools)/[^\s():]+):(\d+(?:[-,]\d+)*)")
    file_lines_cache: dict[str, list[str]] = {}

    def _get_lines(rel_path: str) -> list[str] | None:
        if rel_path not in file_lines_cache:
            full = repo_root / rel_path
            if not full.is_file():
                return None
            file_lines_cache[rel_path] = full.read_text(encoding="utf-8-sig", errors="replace").splitlines()
        return file_lines_cache[rel_path]

    # 3. Validate each table's schema refs, PK columns, rewrite cap, daily_window_days, and citation proximity.
    for tbl, spec in tables_spec.items():
        if tbl not in schema_info["tables"]:
            errors.append(f"Override table not in learning schema: {tbl}")
            continue
        if spec.get("catchup_class") != "full":
            errors.append(f"Override table {tbl} expected catchup_class='full', got {spec.get('catchup_class')!r}")
        col = spec.get("window_column")
        if col not in schema_info["columns_by_table"].get(tbl, set()):
            errors.append(f"Invalid window_column {tbl}.{col}")

        supp = spec.get("supporting_indexes") or []
        if not supp:
            errors.append(f"Missing supporting_indexes for {tbl}")
        for idx_name in supp:
            if idx_name.startswith("PRIMARY KEY"):
                pk_m = re.match(r"^PRIMARY\s+KEY\s*\(([^)]+)\)$", idx_name, re.I)
                if not pk_m:
                    errors.append(f"Malformed PRIMARY KEY entry for {tbl}: {idx_name}")
                    continue
                listed_pk = [c.strip().lower() for c in pk_m.group(1).split(",") if c.strip()]
                pk_cols_sorted = sorted(
                    (
                        c
                        for c in schema_info["tables_by_name"][tbl].get("columns", [])
                        if (c.get("pk_pos") or 0) > 0
                    ),
                    key=lambda c: int(c["pk_pos"]),
                )
                actual_pk = [c["name"].lower() for c in pk_cols_sorted]
                if listed_pk != actual_pk:
                    errors.append(
                        f"PRIMARY KEY mismatch for {tbl}: listed={listed_pk} actual={actual_pk}"
                    )
                continue
            idx_meta = schema_info["indexes_by_name"].get(idx_name.lower())
            if idx_meta is None:
                errors.append(f"Unknown index {idx_name} for {tbl}")
            elif idx_meta["table"].lower() != tbl:
                errors.append(f"Index {idx_name} belongs to {idx_meta['table']}, not {tbl}")

        # Programmatic rewrite-cap check.
        if tbl in rewrite_caps:
            min_days, cap_src = rewrite_caps[tbl]
            win_days = spec.get("window_days")
            if not isinstance(win_days, int) or win_days < min_days:
                errors.append(
                    f"window_days too small for {tbl}: window_days={win_days!r} < "
                    f"programmatic rewrite cap {min_days} ({cap_src})"
                )

        # Late-maturing 8 tables MUST set daily_window_days >= 28 (<= window_days).
        if tbl in _OVERRIDES_LATE_MATURING_DAILY_28_TABLES:
            daily_days = spec.get("daily_window_days")
            win_days = spec.get("window_days")
            if not isinstance(daily_days, int) or daily_days < 28:
                errors.append(
                    f"Late-maturing table {tbl} must set integer daily_window_days >= 28 (got {daily_days!r})"
                )
            elif isinstance(win_days, int) and daily_days > win_days:
                errors.append(
                    f"daily_window_days ({daily_days}) > window_days ({win_days}) for {tbl}"
                )

        # where_evidence citation existence + table-name proximity check.
        where_evs = spec.get("where_evidence") or []
        if not where_evs:
            errors.append(f"Missing where_evidence for {tbl}")
        for ev in where_evs:
            matches = list(path_re.finditer(ev))
            if not matches:
                errors.append(f"where_evidence lacks path:line citation for {tbl}: {ev}")
                continue
            entry_has_dynamic_helper = False
            entry_has_table_near_any_citation = False
            for pm in matches:
                fpath, lines_str = pm.group(1), pm.group(2)
                src_lines = _get_lines(fpath)
                if src_lines is None:
                    errors.append(f"Cited file missing for {tbl}: {fpath}")
                    continue
                for tok in lines_str.split(","):
                    if "-" in tok:
                        a_str, b_str = tok.split("-", 1)
                        a, b = int(a_str), int(b_str)
                        if a < 1 or b < a or b > len(src_lines):
                            errors.append(f"Cited line range out of bounds for {tbl}: {fpath}:{tok}")
                            continue
                        lo = max(0, a - 1 - citation_proximity_lines)
                        hi = min(len(src_lines), b + citation_proximity_lines)
                        window = "\n".join(src_lines[lo:hi])
                        if tbl in window:
                            entry_has_table_near_any_citation = True
                        else:
                            errors.append(
                                f"Table `{tbl}` not found within ±{citation_proximity_lines} lines of "
                                f"cited range {fpath}:{tok}"
                            )
                    else:
                        ln = int(tok)
                        if ln < 1 or ln > len(src_lines):
                            errors.append(f"Cited line out of bounds for {tbl}: {fpath}:{ln}")
                            continue
                        if (fpath, ln) in _OVERRIDES_DYNAMIC_SQL_HELPER_SITES:
                            entry_has_dynamic_helper = True
                            continue
                        lo = max(0, ln - 1 - citation_proximity_lines)
                        hi = min(len(src_lines), ln + citation_proximity_lines)
                        window = "\n".join(src_lines[lo:hi])
                        if tbl in window:
                            entry_has_table_near_any_citation = True
                        else:
                            errors.append(
                                f"Table `{tbl}` not found within ±{citation_proximity_lines} lines of "
                                f"cited line {fpath}:{ln}"
                            )
            if entry_has_dynamic_helper and not entry_has_table_near_any_citation:
                errors.append(
                    f"Dynamic SQL citation for `{tbl}` lacks a paired table-binding line containing "
                    f"`{tbl}` within ±{citation_proximity_lines} lines: {ev}"
                )

    for req_tbl in _OVERRIDES_LATE_MATURING_DAILY_28_TABLES:
        if req_tbl not in tables_spec:
            errors.append(f"Required late-maturing table missing from overrides: {req_tbl}")

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "tables_checked": len(tables_spec),
        "rewrite_caps_checked": {k: v[0] for k, v in sorted(rewrite_caps.items())},
    }


def verify_runtime_ddl_in_pg_ddl(repo_root: Path) -> dict[str, Any]:
    """Scan runtime DDL targeting learning objects and verify 100% exist in repo & PG DDL."""
    schema_info = load_learning_schema_info(repo_root)
    tables = schema_info["tables"]
    indexes = schema_info["indexes_by_name"]
    triggers = schema_info["triggers_by_name"]
    views = schema_info["views_by_name"]
    cols_by_table = schema_info["columns_by_table"]

    excl = bpd.load_exclusions(repo_root / "scripts/cloudsql/s1_exclusions.json")
    pg_bundle = bpd.build_domain_ddl_bundle(schema_info["logical"], exclusions=excl)
    pg_tables_sql = pg_bundle["10_tables.sql"].lower()
    pg_indexes_sql = pg_bundle["20_indexes.sql"].lower()
    pg_table_blocks: dict[str, str] = {}
    for tm in re.finditer(
        r'create\s+table\s+(?:if\s+not\s+exists\s+)?(?:"?learning"?\.)?"?([a-z0-9_]+)"?\s*\(([\s\S]*?)\n\);',
        pg_tables_sql,
    ):
        pg_table_blocks[tm.group(1)] = tm.group(2)

    objects: list[dict[str, Any]] = []
    missing_from_pg: list[dict[str, Any]] = []

    for d in ("worker/src", "ml-controller", "ml-service", "scripts", "tools"):
        root_d = repo_root / d
        if not root_d.exists():
            continue
        for base, dirnames, files in os.walk(root_d):
            dirnames[:] = sorted(dn for dn in dirnames if dn not in WALK_SKIP_DIRS)
            for fname in sorted(files):
                p = Path(base) / fname
                rel = p.relative_to(repo_root).as_posix()
                if not fname.endswith((".ts", ".py", ".js", ".mjs")) or SKIP_PATH_RE.search(rel):
                    continue
                txt = p.read_text(encoding="utf-8-sig", errors="replace")
                for m in CREATE_DDL_RE.finditer(txt):
                    kind = m.group(1).lower()
                    name = m.group(2).lower()
                    line = txt.count("\n", 0, m.start()) + 1
                    on_table = None
                    if kind in ("index", "trigger"):
                        seg = txt[m.end():m.end() + 200]
                        om = re.search(r'\bON\s+["`\[]?([A-Za-z_][A-Za-z0-9_]*)', seg, re.I)
                        if om:
                            on_table = om.group(1).lower()
                    is_learning = (
                        (kind == "table" and name in tables)
                        or (kind == "index" and (name in indexes or (on_table and on_table in tables)))
                        or (kind == "trigger" and (name in triggers or (on_table and on_table in tables)))
                        or (kind == "view" and name in views)
                    )
                    if not is_learning:
                        continue
                    in_repo = (
                        (kind == "table" and name in tables)
                        or (kind == "index" and name in indexes)
                        or (kind == "trigger" and name in triggers)
                        or (kind == "view" and name in views)
                    )
                    in_pg = (
                        (kind == "table" and name in pg_table_blocks)
                        or (kind == "index" and f'"{name}"' in pg_indexes_sql)
                        or (kind == "view" and f'"{name}"' in pg_tables_sql)
                        or (kind == "trigger" and in_repo)
                    )
                    rec = {
                        "file": rel,
                        "line": line,
                        "ddl_kind": f"CREATE {kind.upper()}",
                        "object_name": name,
                        "on_table": on_table,
                        "in_repo_learning_schema": in_repo,
                        "in_pg_ddl": in_pg,
                    }
                    objects.append(rec)
                    if not (in_repo and in_pg):
                        missing_from_pg.append(rec)

                for m in ALTER_ADD_COL_RE.finditer(txt):
                    tbl = m.group(1).lower()
                    col = m.group(2).lower()
                    line = txt.count("\n", 0, m.start()) + 1
                    if tbl not in tables:
                        continue
                    in_repo = col in cols_by_table.get(tbl, set())
                    in_pg = in_repo and (tbl in pg_table_blocks and f'"{col}"' in pg_table_blocks[tbl])
                    rec = {
                        "file": rel,
                        "line": line,
                        "ddl_kind": "ALTER TABLE ADD COLUMN",
                        "object_name": f"{tbl}.{col}",
                        "on_table": tbl,
                        "in_repo_learning_schema": in_repo,
                        "in_pg_ddl": in_pg,
                    }
                    objects.append(rec)
                    if not (in_repo and in_pg):
                        missing_from_pg.append(rec)

    objects.sort(key=lambda r: (r["file"], r["line"], r["object_name"]))
    worker_objects = [o for o in objects if o["file"].startswith("worker/src/")]
    return {
        "all_present_in_pg_ddl": len(missing_from_pg) == 0 and len(objects) > 0,
        "confidence": "verified_name_existence_only",
        "confidence_label_zh": (
            "【已證實（只比名稱，沒比欄位定義）】靜態掃描與 PG DDL 比對只檢查表名／索引名／欄位名是否存在，"
            "沒比欄位定義、型別、預設值、約束或索引定義（完整定義比對由 S0-2 pg_catalog_diff 負責）。"
        ),
        "comparison_scope_note": (
            "Name-existence check only (table/index/column names); does NOT compare column definitions, "
            "types, defaults, constraints, or index expressions (covered by S0-2 pg_catalog_diff)."
        ),
        "total_runtime_ddl_statements": len(objects),
        "worker_runtime_ddl_statements": len(worker_objects),
        "worker_create_objects": sum(1 for o in worker_objects if o["ddl_kind"].startswith("CREATE")),
        "worker_alter_columns": sum(1 for o in worker_objects if o["ddl_kind"].startswith("ALTER")),
        "missing_from_pg": missing_from_pg,
        "objects": objects,
    }


_MODAL_D1_OR_SQL_WRITE_RE = re.compile(
    r"\b(?:d1_client|d1_domain_client|DomainD1Client|client_for_domain"
    r"|INSERT(?:\s+OR\s+\w+)?\s+INTO|UPDATE(?:\s+OR\s+\w+)?\s+\S+\s+SET"
    r"|DELETE\s+FROM|REPLACE\s+INTO)\b",
    re.IGNORECASE,
)


def _resolve_modal_py_module(repo_root: Path, mod: str, current_file: Path, level: int = 0) -> Path | None:
    """Resolve a Python import within Modal's mounted sys.path roots."""
    if level > 0:
        base_dir = current_file.parent
        for _ in range(level - 1):
            base_dir = base_dir.parent
        parts = [p for p in mod.split(".") if p] if mod else []
        cand_py = base_dir.joinpath(*parts).with_suffix(".py") if parts else None
        if cand_py and cand_py.is_file():
            return cand_py
        cand_pkg = base_dir.joinpath(*parts, "__init__.py")
        if cand_pkg.is_file():
            return cand_pkg
        return None

    parts = [p for p in mod.split(".") if p]
    if not parts:
        return None
    # Modal mounts: ml-service/app -> /root/app, ml-controller/services -> /root/services,
    # tools -> /root/tools, ml-controller/strategy_mining_job_main.py -> /root/strategy_mining_job_main.py
    roots = (
        repo_root / "ml-service",
        repo_root / "ml-controller",
        repo_root,
    )
    for root_base in roots:
        cand_py = root_base.joinpath(*parts).with_suffix(".py")
        if cand_py.is_file():
            return cand_py
        cand_pkg = root_base.joinpath(*parts, "__init__.py")
        if cand_pkg.is_file():
            return cand_pkg
    return None


def _parse_py_module_ast(path: Path) -> tuple[ast.Module | None, list[str]]:
    src = path.read_text(encoding="utf-8-sig", errors="replace")
    lines = src.splitlines()
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SyntaxWarning)
            tree = ast.parse(src, filename=str(path))
    except SyntaxError:
        return None, lines
    return tree, lines


def _collect_module_attr_uses(tree: ast.AST, alias_name: str) -> tuple[set[str], list[int]]:
    """Collect `<alias_name>.<attr>` attribute accesses and flag opaque uses (e.g. `getattr(alias, ...)`)."""
    attrs: set[str] = set()
    opaque_lines: list[int] = []

    parent_map: dict[int, ast.AST] = {}
    for parent in ast.walk(tree):
        for child in ast.iter_child_nodes(parent):
            parent_map[id(child)] = parent

    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id == alias_name and isinstance(node.ctx, ast.Load):
            parent = parent_map.get(id(node))
            if isinstance(parent, ast.Attribute) and parent.value is node:
                attrs.add(parent.attr)
            else:
                opaque_lines.append(getattr(node, "lineno", 1))
    return attrs, sorted(set(opaque_lines))


def _verify_modal_runtime(
    repo_root: Path,
    writer_files: set[str] | None = None,
) -> dict[str, Any]:
    """Verify via mounted-scope import closure & function-level AST call graph whether Modal writes learning D1.

    Addresses CR F1:
      - Handles BOTH `from services.X import Y` AND module-style `from services import X [as alias]`
        / `import services.X [as alias]` (never skipping `node.module == "services"`).
      - Computes the full mounted-scope file import closure across Modal mounts (`ml-service/`,
        `ml-controller/services/`, `tools/`, `ml-controller/strategy_mining_job_main.py`).
      - Traces a transitive function-level AST call graph from every `ml-service/` -> `services/`
        entrypoint and audits EVERY reachable learning writer module with exact `path:line` evidence.
      - Explicitly marks runtime conclusion as `inferred_static_only` (`【推論】`) and enumerates
        residual risks (`ml-service/app/d1_client.py` lacks a SELECT guard, `/root/services` mounts
        writer modules on `sys.path`, dynamic dispatch cannot be excluded by static AST alone).
    """
    if writer_files is None:
        inv_tmp = scan_learning_writers(repo_root, include_closures=False)
        writer_files = {
            r["file"] for r in inv_tmp["static_writers"] if r["writes_learning_db"]
        } | {
            r["file"] for r in inv_tmp["dynamic_writers"] if r["writes_learning_db"]
        }

    ml_service_dir = repo_root / "ml-service"
    ml_service_files = sorted(
        p for p in ml_service_dir.rglob("*.py")
        if not SKIP_PATH_RE.search(p.relative_to(repo_root).as_posix())
    )
    direct_dml: list[str] = []

    # Cache parsed ASTs and source lines per file.
    ast_cache: dict[str, tuple[ast.Module | None, list[str]]] = {}

    def _get_ast(rel_path: str) -> tuple[ast.Module | None, list[str]]:
        if rel_path not in ast_cache:
            full = repo_root / rel_path
            if full.is_file():
                ast_cache[rel_path] = _parse_py_module_ast(full)
            else:
                ast_cache[rel_path] = (None, [])
        return ast_cache[rel_path]

    # 1. Full mounted-scope file-level BFS import closure starting from all `ml-service/**/*.py`.
    file_chains: dict[str, list[str]] = {}
    queue: deque[tuple[Path, list[str]]] = deque()
    for p in ml_service_files:
        rel = p.relative_to(repo_root).as_posix()
        file_chains[rel] = [rel]
        queue.append((p, [rel]))
        txt = p.read_text(encoding="utf-8-sig", errors="replace")
        for i, line in enumerate(txt.splitlines(), 1):
            if re.search(
                r"\b(INSERT\s+(?:OR\s+\w+\s+)?INTO|REPLACE\s+INTO|DELETE\s+FROM|UPDATE\s+\w+\s+SET)\b",
                line,
                re.I,
            ):
                direct_dml.append(f"{rel}:{i}")

    while queue:
        cur_path, chain = queue.popleft()
        cur_rel = cur_path.relative_to(repo_root).as_posix()
        tree, _ = _get_ast(cur_rel)
        if tree is None:
            continue
        targets: list[Path] = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    resolved = _resolve_modal_py_module(repo_root, alias.name, cur_path, level=0)
                    if resolved:
                        targets.append(resolved)
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if mod:
                    resolved = _resolve_modal_py_module(repo_root, mod, cur_path, level=node.level)
                    if resolved:
                        targets.append(resolved)
                for alias in node.names:
                    if alias.name == "*":
                        continue
                    sub_mod = f"{mod}.{alias.name}" if mod else alias.name
                    resolved_sub = _resolve_modal_py_module(repo_root, sub_mod, cur_path, level=node.level)
                    if resolved_sub:
                        targets.append(resolved_sub)
            elif isinstance(node, ast.Call):
                # Also follow static `importlib.import_module("strategy_mining_job_main")`!
                fn = node.func
                if (
                    isinstance(fn, ast.Attribute)
                    and fn.attr == "import_module"
                    and node.args
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)
                ):
                    resolved_dyn = _resolve_modal_py_module(repo_root, node.args[0].value, cur_path, level=0)
                    if resolved_dyn:
                        targets.append(resolved_dyn)
        for tgt in targets:
            tgt_rel = tgt.relative_to(repo_root).as_posix()
            if tgt_rel not in file_chains and not SKIP_PATH_RE.search(tgt_rel):
                new_chain = chain + [tgt_rel]
                file_chains[tgt_rel] = new_chain
                queue.append((tgt, new_chain))

    mounted_scope_reachable_writer_files = sorted(f for f in file_chains if f in writer_files)

    # 2. Extract ALL `ml-service/` -> `ml-controller/services/` entrypoints (both `from services.X import Y`
    #    AND `from services import X [as alias]` / `import services.X [as alias]`).
    imported_services: list[dict[str, Any]] = []
    opaque_module_refs: list[dict[str, Any]] = []
    seed_symbols: list[tuple[str, str, list[str]]] = []  # (target_rel, symbol_name, call_chain)

    for p in ml_service_files:
        rel = p.relative_to(repo_root).as_posix()
        tree, _ = _get_ast(rel)
        if tree is None:
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and (
                node.module == "services" or node.module.startswith("services.")
            ):
                if node.module == "services":
                    for alias in node.names:
                        sub = alias.name
                        local_name = alias.asname or alias.name
                        target_rel = f"ml-controller/services/{sub}.py"
                        if not (repo_root / target_rel).is_file():
                            continue
                        attrs, opaque_lines = _collect_module_attr_uses(tree, local_name)
                        for oline in opaque_lines:
                            opaque_module_refs.append(
                                {
                                    "caller": f"{rel}:{oline}",
                                    "module": f"services.{sub}",
                                    "alias": local_name,
                                    "target_file": target_rel,
                                }
                            )
                        for attr in sorted(attrs):
                            caller_ref = f"{rel}:{node.lineno} ({local_name}.{attr})"
                            seed_symbols.append((target_rel, attr, [caller_ref]))
                            imported_services.append(
                                {
                                    "caller": f"{rel}:{node.lineno}",
                                    "import_style": "from_services_module",
                                    "module": f"services.{sub}",
                                    "symbol": attr,
                                    "target_file": target_rel,
                                }
                            )
                else:
                    sub = node.module.split(".")[1]
                    target_rel = f"ml-controller/services/{sub}.py"
                    if not (repo_root / target_rel).is_file():
                        continue
                    for alias in node.names:
                        if alias.name == "*":
                            opaque_module_refs.append(
                                {
                                    "caller": f"{rel}:{node.lineno}",
                                    "module": node.module,
                                    "alias": "*",
                                    "target_file": target_rel,
                                }
                            )
                            continue
                        caller_ref = f"{rel}:{node.lineno}"
                        seed_symbols.append((target_rel, alias.name, [caller_ref]))
                        imported_services.append(
                            {
                                "caller": caller_ref,
                                "import_style": "from_services_symbol",
                                "module": node.module,
                                "symbol": alias.name,
                                "target_file": target_rel,
                            }
                        )
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if not alias.name.startswith("services."):
                        continue
                    sub = alias.name.split(".")[1]
                    target_rel = f"ml-controller/services/{sub}.py"
                    if not (repo_root / target_rel).is_file():
                        continue
                    local_name = alias.asname or alias.name
                    if "." not in local_name:
                        attrs, opaque_lines = _collect_module_attr_uses(tree, local_name)
                        for oline in opaque_lines:
                            opaque_module_refs.append(
                                {
                                    "caller": f"{rel}:{oline}",
                                    "module": alias.name,
                                    "alias": local_name,
                                    "target_file": target_rel,
                                }
                            )
                        for attr in sorted(attrs):
                            caller_ref = f"{rel}:{node.lineno} ({local_name}.{attr})"
                            seed_symbols.append((target_rel, attr, [caller_ref]))
                            imported_services.append(
                                {
                                    "caller": f"{rel}:{node.lineno}",
                                    "import_style": "import_services_module",
                                    "module": alias.name,
                                    "symbol": attr,
                                    "target_file": target_rel,
                                }
                            )

    # 3. Transitive function-level AST call-graph closure across `ml-controller/services/`.
    def _index_module_defs_and_imports(
        rel_path: str,
    ) -> tuple[
        dict[str, ast.AST],
        dict[str, tuple[str, str]],
        dict[str, str],
    ]:
        tree, _ = _get_ast(rel_path)
        defs: dict[str, ast.AST] = {}
        sym_imports: dict[str, tuple[str, str]] = {}  # local_name -> (target_rel, orig_sym)
        mod_imports: dict[str, str] = {}  # local_mod_alias -> target_rel
        if tree is None:
            return defs, sym_imports, mod_imports
        cur_path = repo_root / rel_path
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                defs[node.name] = node
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if mod == "services":
                    for a in node.names:
                        cand = _resolve_modal_py_module(repo_root, f"services.{a.name}", cur_path, level=0)
                        if cand:
                            mod_imports[a.asname or a.name] = cand.relative_to(repo_root).as_posix()
                elif mod or node.level > 0:
                    resolved_mod = _resolve_modal_py_module(repo_root, mod, cur_path, level=node.level)
                    for a in node.names:
                        if a.name == "*":
                            continue
                        sub_mod = f"{mod}.{a.name}" if mod else a.name
                        resolved_sub = _resolve_modal_py_module(repo_root, sub_mod, cur_path, level=node.level)
                        if resolved_sub:
                            mod_imports[a.asname or a.name] = resolved_sub.relative_to(repo_root).as_posix()
                        elif resolved_mod:
                            sym_imports[a.asname or a.name] = (
                                resolved_mod.relative_to(repo_root).as_posix(),
                                a.name,
                            )
            elif isinstance(node, ast.Import):
                for a in node.names:
                    resolved = _resolve_modal_py_module(repo_root, a.name, cur_path, level=0)
                    if resolved:
                        mod_imports[a.asname or a.name.split(".")[0]] = resolved.relative_to(repo_root).as_posix()
        return defs, sym_imports, mod_imports

    mod_index_cache: dict[str, tuple[dict[str, ast.AST], dict[str, tuple[str, str]], dict[str, str]]] = {}

    def _get_mod_index(rel_path: str):
        if rel_path not in mod_index_cache:
            mod_index_cache[rel_path] = _index_module_defs_and_imports(rel_path)
        return mod_index_cache[rel_path]

    reachable_sym_info: dict[tuple[str, str], dict[str, Any]] = {}
    sym_queue: deque[tuple[str, str, list[str]]] = deque()
    for target_rel, sym_name, chain in seed_symbols:
        key = (target_rel, sym_name)
        if key not in reachable_sym_info:
            sym_queue.append((target_rel, sym_name, chain))

    while sym_queue:
        rel_path, sym_name, chain = sym_queue.popleft()
        key = (rel_path, sym_name)
        if key in reachable_sym_info:
            continue
        defs, sym_imports, mod_imports = _get_mod_index(rel_path)
        node = defs.get(sym_name)
        if node is None:
            # Could be a re-exported symbol from another module!
            if sym_name in sym_imports:
                next_rel, next_sym = sym_imports[sym_name]
                if (next_rel, next_sym) not in reachable_sym_info:
                    sym_queue.append((next_rel, next_sym, chain + [f"{rel_path}::{sym_name}"]))
            reachable_sym_info[key] = {
                "file": rel_path,
                "symbol": sym_name,
                "lines": None,
                "kind": "constant_or_reexport",
                "has_d1_or_sql_write": False,
                "call_chain": chain,
            }
            continue

        _, lines = _get_ast(rel_path)
        start_ln = getattr(node, "lineno", 1)
        end_ln = getattr(node, "end_lineno", start_ln)
        seg = "\n".join(lines[start_ln - 1:end_ln])
        has_write = bool(_MODAL_D1_OR_SQL_WRITE_RE.search(seg))

        reachable_sym_info[key] = {
            "file": rel_path,
            "symbol": sym_name,
            "lines": f"{start_ln}-{end_ln}",
            "kind": type(node).__name__,
            "has_d1_or_sql_write": has_write,
            "call_chain": chain,
        }

        # Follow outgoing calls & attribute references inside this function/class body.
        next_chain = chain + [f"{rel_path}:{start_ln} ({sym_name})"]
        for sub in ast.walk(node):
            if isinstance(sub, ast.Call):
                if isinstance(sub.func, ast.Name):
                    callee = sub.func.id
                    if callee in defs and (rel_path, callee) not in reachable_sym_info:
                        sym_queue.append((rel_path, callee, next_chain))
                    elif callee in sym_imports:
                        t_rel, t_sym = sym_imports[callee]
                        if (t_rel, t_sym) not in reachable_sym_info:
                            sym_queue.append((t_rel, t_sym, next_chain))
                elif isinstance(sub.func, ast.Attribute) and isinstance(sub.func.value, ast.Name):
                    mod_alias = sub.func.value.id
                    attr_name = sub.func.attr
                    if mod_alias in mod_imports:
                        t_rel = mod_imports[mod_alias]
                        if (t_rel, attr_name) not in reachable_sym_info:
                            sym_queue.append((t_rel, attr_name, next_chain))
            elif isinstance(sub, ast.Name) and isinstance(sub.ctx, ast.Load):
                # Also follow first-class function references (e.g. callbacks passed to helpers).
                ref = sub.id
                if ref != sym_name and ref in defs and (rel_path, ref) not in reachable_sym_info:
                    sym_queue.append((rel_path, ref, next_chain))
                elif ref in sym_imports:
                    t_rel, t_sym = sym_imports[ref]
                    if (t_rel, t_sym) not in reachable_sym_info:
                        sym_queue.append((t_rel, t_sym, next_chain))

    # Attach transitive write flag back to each direct `imported_services` entry.
    reachable_write_symbols = sorted(
        (info for info in reachable_sym_info.values() if info["has_d1_or_sql_write"]),
        key=lambda x: (x["file"], x["symbol"]),
    )
    # Build per-module audit for ALL mounted-scope reachable learning writer modules.
    writer_modules_audit: list[dict[str, Any]] = []
    for wf in mounted_scope_reachable_writer_files:
        syms = sorted(
            (
                {
                    "symbol": info["symbol"],
                    "lines": info["lines"],
                    "kind": info["kind"],
                    "has_d1_or_sql_write": info["has_d1_or_sql_write"],
                    "call_chain": info["call_chain"],
                }
                for (f, _s), info in reachable_sym_info.items()
                if f == wf
            ),
            key=lambda x: x["symbol"],
        )
        chain = file_chains[wf]
        if not syms:
            reason = (
                f"0 reachable functions from ml-service entrypoints (imported only via uncalled sibling "
                f"function/module in import chain {' -> '.join(chain)})"
            )
        elif all(not s["has_d1_or_sql_write"] for s in syms):
            names = ", ".join(f"{s['symbol']} (L{s['lines']})" for s in syms)
            reason = (
                f"Only pure non-D1 helper symbol(s) reachable from ml-service: {names}; "
                f"0 D1/SQL write statements in call-graph closure"
            )
        else:
            bad = [s["symbol"] for s in syms if s["has_d1_or_sql_write"]]
            reason = f"ALERT: reachable symbol(s) reference D1/SQL writes: {bad}"
        writer_modules_audit.append(
            {
                "file": wf,
                "import_chain": chain,
                "reachable_symbols": syms,
                "guarded_or_unreached_reason": reason,
            }
        )

    # Audit `ml-controller/strategy_mining_job_main.py` (mounted by `ml-service/modal_strategy_mining_app.py:53,137`).
    sm_path = repo_root / "ml-controller/strategy_mining_job_main.py"
    sm_src = sm_path.read_text(encoding="utf-8-sig", errors="replace") if sm_path.is_file() else ""
    sm_uses_learning_domain = bool(
        re.search(r"D1DataDomain\.LEARNING|CF_D1_LEARNING_DB_ID", sm_src)
    )
    sm_uses_research_only = "D1DataDomain.RESEARCH" in sm_src and not sm_uses_learning_domain

    # Confirm D1 proxy in ml-controller/routers/finlab.py excludes `learning` domain.
    finlab_path = repo_root / "ml-controller/routers/finlab.py"
    finlab_src = finlab_path.read_text(encoding="utf-8-sig") if finlab_path.is_file() else ""
    wl_match = re.search(r"D1_PROXY_DOMAIN_TABLE_WHITELIST\b[\s\S]*?D1_PROXY_ALLOWED_DOMAINS", finlab_src)
    finlab_allows_learning = bool(wl_match and '"learning"' in wl_match.group(0))

    writes_found = bool(
        direct_dml
        or reachable_write_symbols
        or opaque_module_refs
        or sm_uses_learning_domain
        or finlab_allows_learning
    )
    return {
        "writes_learning_at_runtime": writes_found,
        "writes_learning_at_runtime_confidence": "inferred_static_only",
        "confidence_label_zh": "【推論】靜態 AST 與掛載範圍 import/call-graph closure 顯示 0 條可達 learning D1 寫入路徑；非執行期強制權限隔離。",
        "ml_service_direct_sql_dml_hits": direct_dml,
        "mounted_scope_closure_files_count": len(file_chains),
        "mounted_scope_reachable_writer_files_count": len(mounted_scope_reachable_writer_files),
        "mounted_scope_reachable_writer_files": mounted_scope_reachable_writer_files,
        "services_imports_checked_count": len(imported_services),
        "call_graph_reachable_symbols_count": len(reachable_sym_info),
        "services_imports_with_d1_write": reachable_write_symbols,
        "opaque_services_module_refs": opaque_module_refs,
        "mounted_scope_writer_modules_audit": writer_modules_audit,
        "modal_strategy_mining_job_audit": {
            "entrypoint": "ml-service/modal_strategy_mining_app.py:53,113,137 -> ml-controller/strategy_mining_job_main.py:25,63-78",
            "uses_learning_domain": sm_uses_learning_domain,
            "uses_research_domain_only": sm_uses_research_only,
            "sets_worker_only_gateway_env": "STRATEGY_MINING_D1_WORKER_ONLY" in (
                (repo_root / "ml-service/modal_strategy_mining_app.py").read_text(encoding="utf-8-sig")
                if (repo_root / "ml-service/modal_strategy_mining_app.py").is_file()
                else ""
            ),
        },
        "controller_finlab_d1_proxy_allows_learning": finlab_allows_learning,
        "residual_risks": [
            (
                "ml-service/app/d1_client.py:26-32,53-98 holds CF_API_TOKEN/CF_ACCOUNT_ID/CF_D1_LEARNING_DB_ID "
                "and POSTs arbitrary SQL to `/d1/database/{db_id}/query` with NO runtime SELECT-only guard; "
                "a future bug calling query()/query_domain() with DML would not be blocked by d1_client.py itself."
            ),
            (
                "ml-service/modal_app.py:148-156 and ml-service/modal_strategy_mining_app.py:50 mount the entire "
                "`ml-controller/services/` directory at `/root/services`, placing learning writer modules on `sys.path`."
            ),
            (
                "Static AST import/call-graph closure cannot formally exclude future dynamic dispatch "
                "(`importlib.import_module` with runtime variables, `getattr`, or monkeypatching); "
                "this conclusion is `【推論】` (`inferred_static_only`) and relies on CI re-running S1-0 ratchets."
            ),
        ],
        "evidence": [
            "ml-service/modal_app.py:148-156 (add_local_dir mounts ml-controller/services at /root/services; mounted-scope closure audited across all reachable writer modules)",
            "ml-service/modal_strategy_mining_app.py:50,53,113,137 (mounts strategy_mining_job_main.py with STRATEGY_MINING_D1_WORKER_ONLY=1; targets D1DataDomain.RESEARCH only)",
            "ml-controller/strategy_mining_job_main.py:25,63-78 (uses client_for_domain(D1DataDomain.RESEARCH) only; zero LEARNING domain references)",
            "ml-service/app/paired_nav_atomic_inference.py:14 -> ml-controller/services/paired_nav_journal.py:76-84 (imports only pure sha256 helper `digest`, never D1 writers)",
            "ml-service/app/serving_resolver.py:690 -> ml-controller/services/active8_nav_inference.py:101,142 -> paired_nav_journal.py:99-103 (_timestamp) & paired_nav_review_store.py:53-55 (_key) (pure helpers only, 0 D1 writes)",
            "ml-service/app/d1_client.py:26-32,53-124 (read-only query callers today, but lacks runtime SELECT-only guard -> recorded in residual_risks)",
            "ml-service/app/serving_resolver.py:1131-1144,1196,1206 (sole learning D1 caller in ml-service; SELECT-only)",
            "ml-controller/routers/finlab.py:32-103 (D1_PROXY_DOMAIN_TABLE_WHITELIST allows only core/market/ops; learning is excluded)",
        ],
    }


def build_verification_evidence(repo_root: Path, inventory: dict[str, Any] | None = None) -> dict[str, Any]:
    """Assemble S1-0 verification evidence JSON with exact path:line citations."""
    inv = inventory or scan_learning_writers(repo_root, include_closures=True)
    runtime_ddl = verify_runtime_ddl_in_pg_ddl(repo_root)
    writer_files = {
        r["file"] for r in inv["static_writers"] if r["writes_learning_db"]
    } | {
        r["file"] for r in inv["dynamic_writers"] if r["writes_learning_db"]
    }
    modal_ver = _verify_modal_runtime(repo_root, writer_files=writer_files)

    # Atomic population verification (live code assertions).
    atomic_src = (repo_root / "worker/src/node-runner/atomicPopulationJobMain.ts").read_text(encoding="utf-8")
    atomic_has_learning_binding = "LEARNING_DB" in atomic_src or "CF_D1_LEARNING_DB_ID" in atomic_src
    atomic_select_guard = "atomic_population_read_only" in atomic_src and r"/^\s*SELECT\b/i" in atomic_src

    # Native paper host verification.
    sandbox_src = (repo_root / "ml-controller/services/native_paper_sandbox.py").read_text(encoding="utf-8")
    native_is_memory_sqlite = "sqlite3.connect(':memory:'" in sandbox_src and "native_paper_source_write_forbidden" in sandbox_src

    # Node-runner ops D1 env verification.
    deploy_src = (repo_root / "deploy_ml_controller.sh").read_text(encoding="utf-8")
    screener_ts = (repo_root / "worker/src/node-runner/screenerJobMain.ts").read_text(encoding="utf-8")
    s12_ts = (repo_root / "worker/src/node-runner/s12StructureBatchJobMain.ts").read_text(encoding="utf-8")
    ops_env_in_deploy = (
        "CF_D1_OPS_DB_ID=" in deploy_src
        and "RUNTIME_ENV_VARS=\"${RUNTIME_ENV_VARS},CF_D1_OPS_DB_ID=${CF_D1_OPS_DB_ID}\"" in deploy_src
        and "--env-vars-file=\"$env_file\"" in deploy_src
    )
    ops_env_in_node = (
        "CF_D1_OPS_DB_ID" in screener_ts
        and "CF_D1_OPS_DB_ID" in s12_ts
        and "CF_D1_OPS_DB_ID" in atomic_src
    )

    # Controller KV write client verification.
    kv_client_src = (repo_root / "ml-controller/services/kv_client.py").read_text(encoding="utf-8")
    kv_has_write_method = bool(re.search(r"\bdef\s+(?:put|write|delete|set)\b|\.put\s*\(|\.delete\s*\(", kv_client_src))

    return {
        "schema_version": EVIDENCE_SCHEMA_VERSION,
        "spec_ref": "output/cloudsql-s1-stage1-20261219/SPEC.md",
        "card_ref": "AngusRepo/stockvision-board#784",
        "verifications": {
            "modal_runtime_learning_writes": modal_ver,
            "native_paper_host_learning_writes": {
                "writes_learning_d1": not native_is_memory_sqlite,
                "confidence": "verified_code_contract",
                "confidence_label_zh": (
                    "【已證實】實碼驗證 sealed native paper host 僅操作私有 sqlite3.connect(':memory:')，"
                    "clean_env 清除所有 CF/GCP 憑證，且對來源表寫入必拋 native_paper_source_write_forbidden。"
                ),
                "conclusion": (
                    "Sealed native paper host never writes to production learning D1; "
                    "all SQL executes inside PrivatePaperStore sqlite3.connect(':memory:') "
                    "with source-table writes raising native_paper_source_write_forbidden."
                ),
                "evidence": [
                    "worker/src/node-runner/nativePaperJobMain.ts:9-10,21-25 (stdin/stdout JSON bridge only; no REST adapter or credentials)",
                    "worker/src/node-runner/sealedPaperBindings.ts:14,56-65,113-118,158 (synthetic D1Database bridge shims; exec forbidden; production_effect: false)",
                    "ml-controller/services/native_paper_sandbox.py:61,107-148,388-391,420 (sqlite3.connect(':memory:'), clean_env strips all CF/GCP secrets, raises native_paper_source_write_forbidden on source table writes)",
                ],
            },
            "atomic_population_read_only": {
                "is_read_only_on_learning": bool(atomic_select_guard and not atomic_has_learning_binding),
                "binds_learning_db": atomic_has_learning_binding,
                "escalation_to_sa_required": not (atomic_select_guard and not atomic_has_learning_binding),
                "confidence": "verified_code_contract",
                "confidence_label_zh": (
                    "【已證實】atomicPopulationJobMain.ts 實碼未綁定 LEARNING_DB，僅綁定帶 SELECT-only guard 之 OPS_DB。"
                ),
                "conclusion": (
                    "Verified strictly read-only on learning: atomicPopulationJobMain.ts does NOT bind "
                    "LEARNING_DB at all, binds only CF_D1_OPS_DB_ID wrapped in a SELECT-only guard "
                    "throwing atomic_population_read_only on any non-SELECT SQL, and sets "
                    "MULTI_D1_ACTIVE_DOMAINS='ops' / MULTI_D1_STRICT='true'. No edit to ml-controller/services/ needed."
                ),
                "evidence": [
                    "worker/src/node-runner/atomicPopulationJobMain.ts:1,14-22 (binds only read-only OPS_DB with /^\\s*SELECT\\b/i guard throwing atomic_population_read_only; LEARNING_DB absent)",
                    "worker/src/lib/atomicStrategySource.ts:156,188,214-262 (reads ops pipeline_runs/run_artifacts and R2 artifacts only; production_effect: false)",
                    "ml-controller/services/atomic_population_runtime.py:1,11-49 (read-only subprocess wrapper returning JSON stdout)",
                ],
            },
            "runtime_ddl_in_pg_ddl": runtime_ddl,
            "node_runner_ops_d1_env": {
                "has_ops_d1_env_in_deploy_and_node": bool(ops_env_in_deploy and ops_env_in_node),
                "env_var_name": "CF_D1_OPS_DB_ID",
                "confidence": "inferred_static_only",
                "confidence_label_zh": (
                    "【推論】靜態檢視 deploy_ml_controller.sh 與 3 支 node-runner 程式碼皆已注入並讀取 CF_D1_OPS_DB_ID；"
                    "尚未讀回線上 Cloud Run Jobs 實際環境變數（開啟雙寫前由 M1-c 唯讀確認 3 支 node job 的 env 名稱）。"
                ),
                "conclusion": (
                    "CF_D1_OPS_DB_ID is already defined and injected into RUNTIME_ENV_VARS, REQUIRED_ENV_VARS, "
                    "and VERIFY_JOB_ENV_FILE for all Cloud Run Jobs (including screener-v2, s12-structure-batch, "
                    "and jobs invoking atomic_population_runtime), and all 3 node-runner TS entrypoints already "
                    "bind OPS_DB via RestD1Database.fromEnv('CF_D1_OPS_DB_ID'). Ready for S1-2 write-ahead markers."
                ),
                "evidence": [
                    "deploy_ml_controller.sh:58,124,209 (CF_D1_OPS_DB_ID in RUNTIME_ENV_VARS and REQUIRED_ENV_VARS)",
                    "deploy_ml_controller.sh:531-602,1365 (build_verify_job_env_file merges pipeline-v2 and service envs into VERIFY_JOB_ENV_FILE)",
                    "deploy_ml_controller.sh:713,733,764,780,1406,1407 (sync_screener_job and sync_s12_structure_job pass --env-vars-file)",
                    "ml-controller/screener_job_main.py:155 (env = os.environ.copy())",
                    "ml-controller/s12_structure_job_main.py:48 (env=os.environ.copy())",
                    "ml-controller/services/atomic_population_runtime.py:34 (env={**os.environ, ...})",
                    "worker/src/node-runner/screenerJobMain.ts:50 (OPS_DB: RestD1Database.fromEnv('CF_D1_OPS_DB_ID'))",
                    "worker/src/node-runner/s12StructureBatchJobMain.ts:44 (OPS_DB: RestD1Database.fromEnv('CF_D1_OPS_DB_ID'))",
                    "worker/src/node-runner/atomicPopulationJobMain.ts:14 (RestD1Database.fromEnv('CF_D1_OPS_DB_ID'))",
                ],
            },
            "controller_kv_write_client": {
                "has_existing_kv_write_client": kv_has_write_method,
                "existing_client_path": "ml-controller/services/kv_client.py",
                "existing_client_mode": "read_only",
                "kv_env_vars_deployed": ["CF_API_TOKEN", "CF_ACCOUNT_ID", "CF_KV_NAMESPACE_ID"],
                "confidence": "verified_code_contract",
                "confidence_label_zh": (
                    "【已證實】ml-controller/services/kv_client.py 實碼僅實作 HTTP GET（_get_remote/get/get_json），"
                    "無任何 KV PUT/DELETE 寫入方法。"
                ),
                "conclusion": (
                    "No existing KV write client in ml-controller: services/kv_client.py is strictly read-only "
                    "(HTTP GET only: _get_remote, get, get_json). Per SPEC §3.6, controller/parent outbox write "
                    "failures fall back to counter + error-log alerting (or S1-4 may add a dedicated PUT helper "
                    "under ml-controller/pg_mirror/ without modifying services/)."
                ),
                "evidence": [
                    "ml-controller/services/kv_client.py:2,46-101 (explicitly read-only; implements only GET via _get_remote/get/get_json; zero PUT/DELETE methods)",
                    "deploy_ml_controller.sh:87,121,155,238 (CF_KV_NAMESPACE_ID and CF_ACCOUNT_ID are already deployed to Cloud Run runtime env)",
                ],
            },
            "multi_row_idless_inserts_s10_5": {
                "confidence": "inferred_static_only",
                "confidence_label_zh": (
                    "【推論】靜態掃描全庫靜態與動態 INSERT 顯示 0 筆 rowid_alias multi-row id-less INSERT"
                    "（動態 backfill 皆明確帶入含 primaryKeys 之全部欄位）；屬靜態掃描結論，仰賴 S1-0 CI ratchet 持續把關。"
                ),
                **inv["multi_row_idless_inserts"],
            },
        },
    }


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="S1-0 learning writer scanner, verifier, and CI ratchet")
    p.add_argument("--repo-root", type=Path, default=None, help="Override repo root path")
    p.add_argument("--write", action="store_true", help="Write inventory and verification evidence JSON files")
    p.add_argument("--check", action="store_true", help="Run all S1-0 CI ratchets (exit 1 on violation)")
    p.add_argument("--inventory", type=Path, default=None, help="Override learning_writer_inventory.json path")
    p.add_argument("--evidence", type=Path, default=None, help="Override s1_0_verification_evidence.json path")
    p.add_argument("--manifest", type=Path, default=None, help="Override learning_pg_migration_manifest.json path")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    repo_root = (args.repo_root or find_repo_root()).resolve()
    inventory_path = args.inventory or (repo_root / "scripts/cloudsql/learning_writer_inventory.json")
    evidence_path = args.evidence or (repo_root / "scripts/cloudsql/s1_0_verification_evidence.json")
    manifest_path = args.manifest or (repo_root / "scripts/cloudsql/learning_pg_migration_manifest.json")

    if args.write:
        inv = scan_learning_writers(repo_root, include_closures=True)
        ev = build_verification_evidence(repo_root, inventory=inv)
        inventory_path.write_text(json.dumps(inv, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        evidence_path.write_text(json.dumps(ev, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(
            f"Wrote {inventory_path.relative_to(repo_root)} "
            f"(static={inv['summary']['static_writes_learning_db']}, "
            f"dynamic_learning={inv['summary']['dynamic_writes_learning_db']}, "
            f"tables={inv['summary']['written_learning_tables_count']}) "
            f"and {evidence_path.relative_to(repo_root)}"
        )

    if args.check or not args.write:
        all_errors: list[str] = []
        inv_res = check_inventory_ratchet(repo_root, inventory_path, include_closures=True)
        all_errors.extend(inv_res.get("errors", []))

        ev_res = check_verification_evidence_ratchet(
            repo_root,
            evidence_path,
            live_inventory=inv_res.get("live_inventory"),
        )
        all_errors.extend(ev_res.get("errors", []))

        exec_dump = scan_forbidden_learning_d1_methods(repo_root)
        for v in exec_dump:
            all_errors.append(
                f"Forbidden learning D1 method `.{v['method']}(`: {v['file']}:{v['line']} ({v['kind']})"
            )

        pg_mirror_d1 = scan_pg_mirror_forbidden_learning_d1_writes(repo_root)
        for v in pg_mirror_d1:
            all_errors.append(
                f"Forbidden learning D1 write in ml-controller/pg_mirror/: {v['file']}:{v['line']} ({v['kind']}: {v['detail']})"
            )

        mig_res = check_learning_migration_pg_pairs(repo_root, manifest_path)
        all_errors.extend(mig_res.get("errors", []))

        ddl_res = verify_runtime_ddl_in_pg_ddl(repo_root)
        if not ddl_res["all_present_in_pg_ddl"]:
            for m in ddl_res["missing_from_pg"]:
                all_errors.append(
                    f"Runtime DDL missing from PG DDL: {m['file']}:{m['line']} {m['ddl_kind']} {m['object_name']}"
                )

        ov_res = validate_catchup_keyrange_overrides(repo_root)
        all_errors.extend(ov_res.get("errors", []))

        if all_errors:
            for err in all_errors:
                print(f"FAIL: {err}", file=sys.stderr)
            return 1
        print(
            f"OK: S1-0 ratchets passed (static={inv_res['live_static_count']}, "
            f"dynamic={inv_res['live_dynamic_count']}, "
            f"pg_mirror_pg_sql={inv_res.get('live_pg_mirror_pg_side_sql_count', 0)}, "
            f"forbidden_exec_dump=0, pg_mirror_learning_d1_writes=0, "
            f"evidence_verified=7/7, overrides_tables={ov_res.get('tables_checked', 0)}, "
            f"d1_migrations={mig_res['d1_migration_count']}, "
            f"runtime_ddl={ddl_res['total_runtime_ddl_statements']})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
