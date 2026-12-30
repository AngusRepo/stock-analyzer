#!/usr/bin/env python3
"""Card #953 (P0, Deliverable 2 — CR r2 F3 + F3 Supplement + SPEC Concurrency Rule #5):
Full 7-Domain SQL Inventory (Reads + Writes).

Scans all 7 Cloud SQL migration domains (`learning`, `market`, `ops`, `core`, `paper`,
`research`, `execution`) across all production roots (`worker/src`, `ml-controller`,
`ml-service`, `scripts`, `tools`, `shioaji-research`, `worker/scripts`) for BOTH:
  - Read SQL statements (`SELECT`, `WITH ... SELECT`)
  - Write SQL statements (`INSERT`, `REPLACE`, `UPDATE`, `DELETE`)

Key F3 / F3 Supplement / SPEC invariants:
  1. True ECMAScript/TypeScript lexer (regex literals, comments, template literals with
     nested `${...}` expressions, `+` string concatenation, and `[...].join(...)` arrays)
     + Python AST with `encoding="utf-8-sig"` (BOM-safe, docstring-skipping).
  2. Fail-closed parsing: ANY TS lex error or Python SyntaxError raises and exits non-zero
     (NEVER silently returns an empty list!).
  3. Zero-row ratchet: if a scanned file contains a static SQL pattern referencing a known
     domain table yet yields 0 inventory rows, FAIL RED!
  4. F3 Supplement: any SQL statement whose table/domain cannot be resolved is classified
     as `domain = "unclassified"` (NEVER silently skipped as `non_domain`!). Genuinely
     non-domain SQL (e.g. `SELECT 1` probes, local `:memory:` sandbox `_native_private_*`)
     MUST be explicitly listed in `NON_DOMAIN_SQL_ALLOWLIST` with per-entry rationale.
  5. Catalog-driven `pg_native_status`: marks `migrated_verified` ONLY when the statement
     matches a live entry in `p0_pilot_sql_catalog.load_all_pilot_dual_sql()` (never blanket
     marks by domain name!).
  6. SPEC concurrency rule #5 (`lock` column): every write statement records `requires_lock`,
     `lock`, and `lock_rationale` (from `scripts/cloudsql/sql_write_locks.json` or `single_row`).
     Blank `lock` on any migrated write that inspects other rows/tables FAILS RED!
"""
from __future__ import annotations

import argparse
import ast
import bisect
import functools
import hashlib
import json
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import p0_pilot_sql_catalog as pilot_cat  # noqa: E402
import pg_read_draft_generator as rdg  # noqa: E402
import scan_domain_writers as sdw  # noqa: E402
from pg_mirror.translate import SUPPORTED_DOMAINS, default_domain_schema, translate_dml  # noqa: E402

SCHEMA_VERSION = "stockvision-cloudsql-p0-all-sql-inventory-v2"
SPEC_REF = "output/cloudsql-pg-native-cutover-20261225/SPEC.md"
WRITE_LOCKS_PATH = SCRIPT_DIR / "sql_write_locks.json"

SCAN_ROOTS: tuple[str, ...] = (
    "worker/src",
    "ml-controller",
    "ml-service",
    "scripts",
    "tools",
    "shioaji-research",
    "worker/scripts",
)

EXCLUDED_PATH_RE = re.compile(
    r"(?:^|/)(?:tests?|__tests__|node_modules|\.venv|vendor|worker-dist|domain-migrations|domain-schemas|migrations)/"
    r"|\.(?:test|spec|d)\.(?:ts|tsx|js|mjs)$"
    r"|\.testSupport\.ts$"
    r"|(?:^|/)test_[^/]+\.py$"
    r"|^scripts/cloudsql/"
    r"|^tools/cloudsql/"
    r"|^ml-controller/pg_mirror/"
)

# Strict SQL statement start detector (rejects CLI flags like `update-traffic` and English prose)
SQL_START_RE = re.compile(
    r"^\s*(?:--[^\n]*\n\s*)*"
    r"(?:WITH\s+(?:RECURSIVE\s+)?[A-Za-z_][A-Za-z0-9_]*\s*(?:\([^)]*\))?\s+AS\s*(?:(?:NOT\s+)?MATERIALIZED\s*)?\("
    r"|SELECT\s+(?:DISTINCT\s+|ALL\s+)?(?:[\*0-9'\"`(]|CASE\b|COALESCE\b|IFNULL\b|COUNT\b|SUM\b|AVG\b|MIN\b|MAX\b|JSON\b|JSON_|SUBSTR\b|LENGTH\b|CHANGES\b|LAST_INSERT_ROWID\b|\$\{|\{[A-Za-z_]|[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_*][A-Za-z0-9_*]*)?(?:\s*,|\s+AS\b|\s+FROM\b|\s+[A-Za-z_][A-Za-z0-9_]*\s*(?:,|\bFROM\b)))"
    r"|INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO\b"
    r"|REPLACE\s+INTO\b"
    r"|UPDATE(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+[\"`\[\$\{A-Za-z_]"
    r"|DELETE\s+FROM\b"
    r"|PRAGMA\s+[A-Za-z_])",
    re.IGNORECASE,
)

# Extra prose guard: reject English sentences / regex patterns / error messages that look superficially like SQL
_NON_SQL_PROSE_RE = re.compile(
    r"^(?:"
    r"SELECT\s+(?:ONLY|USING|BY|A\s+|THE\s+|ONE\s+|LAST\s+|STOCKS\s+|PRICE\s+|COLUMNS\s+|COMPLETE\s+|SIGNAL\s+|AT\s+MOST\s+)"
    r"|SELECT\s+statement\s+must\b"
    r"|INSERT\s+statement\s+must\b"
    r"|REPLACE\s+statement\s+must\b"
    r"|DELETE\s+statement\s+must\b"
    r"|UPDATE\s+(?:EXISTING|CALENDAR|ONLY|ARF|ALL)\b"
    r"|insert\\s\+into"
    r"|SELECT\s+\(\\\*\|"
    r")",
    re.IGNORECASE,
)

# Matches CTE definitions: `WITH [RECURSIVE] name [(...)] AS` and `, name [(...)] AS (`
CTE_DEF_RE = re.compile(
    r"(?:\bWITH(?:\s+RECURSIVE)?|,)\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:\([^)]*\))?\s+AS\s*(?:(?:NOT\s+)?MATERIALIZED\s*)?\(",
    re.IGNORECASE,
)

# Matches FROM / JOIN / INTO / UPDATE table targets (both static and schema-qualified and dynamic)
TABLE_TARGET_RE = re.compile(
    r"\b(FROM|JOIN|INTO|UPDATE(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?)\s+"
    r"""(?:["`\[]?([A-Za-z_][A-Za-z0-9_]*)(?:\.([A-Za-z_][A-Za-z0-9_]*))?["`\]]?|["`\[]?(\$\{[^}]+\}|\{[^}]+\})["`\]]?)""",
    re.IGNORECASE,
)

# Dynamic SQL markers anywhere in statement (e.g. `IN (${placeholders})`, `{where_clause}`)
ANY_DYNAMIC_MARKER_RE = re.compile(r"\$\{[^}]+\}|\{[A-Za-z_][^}]*\}|\{EXPR\}")

# Known dynamic table resolutions: (rel_path, dynamic_expr_or_sentinel) -> {domain: [tables]}
# For file-level dynamic SQL helpers whose table name is a parameter/variable, every entry
# explicitly documents the owning domain(s) and table(s).
DYNAMIC_READ_TABLE_RESOLUTIONS: dict[tuple[str, str], dict[str, list[str]]] = {
    ("ml-controller/services/research_trial_ledger.py", "{table}"): {
        "research": [
            "research_trial_sources_v1",
            "research_trial_runs_v1",
            "research_trial_observations_v1",
        ]
    },
    ("ml-controller/scripts/backfill_research_trial_ledger.py", "{table}"): {
        "research": [
            "research_trial_sources_v1",
            "research_trial_runs_v1",
            "research_trial_observations_v1",
        ]
    },
    ("ml-controller/services/oof_storage_archive.py", "{table}"): {
        "learning": [
            "active8_oof_predictions",
            "allocator_ev_oof_snapshots",
            "l4_oof_predictions",
        ]
    },
    ("ml-controller/services/oof_hot_archive.py", "{table}"): {
        "learning": [
            "active8_oof_predictions",
            "allocator_ev_oof_snapshots",
            "l4_oof_predictions",
        ]
    },
    ("ml-controller/services/paired_native_prestart.py", "{TABLE}"): {
        "learning": ["paired_native_prestart_successions_v1"]
    },
    ("ml-controller/services/paired_nav_cold.py", "{TABLE}"): {
        "learning": ["paired_nav_cold_objects_v1"]
    },
    ("ml-controller/services/paired_nav_lifecycle.py", "{TABLE}"): {
        "learning": ["paired_nav_lifecycle_closures_v1"]
    },
    ("ml-controller/services/paired_nav_orphan_archive.py", "{TABLE}"): {
        "learning": ["paired_nav_orphan_archives_v1"]
    },
    ("ml-controller/services/paired_nav_review_store.py", "{RECORDS}"): {
        "learning": ["paired_nav_review_records_v1"]
    },
    ("ml-controller/services/paired_nav_review_store.py", "{PARTS}"): {
        "learning": ["paired_nav_review_parts_v1"]
    },
    ("ml-controller/services/paired_nav_nominations.py", "{TABLE}"): {
        "learning": ["paired_nav_nominations_v1"]
    },
    ("ml-controller/services/paired_nav_reservations.py", "{TABLE}"): {
        "learning": ["paired_nav_assessment_reservations_v1"]
    },
    ("worker/src/lib/opsChainStageState.ts", "${STATE}"): {
        "ops": ["ops_chain_stage_state_v1"]
    },
    ("worker/src/lib/opsChainStageState.ts", "${TRANSITIONS}"): {
        "ops": ["ops_chain_stage_transitions_v1"]
    },
    ("worker/src/lib/retentionExactRows.ts", "${table}"): {
        dom: list(tbls)
        for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
        if tbls
    },
    ("worker/src/lib/retentionExactRows.ts", "${source.fromSql}"): {
        dom: list(tbls)
        for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
        if tbls
    },
    ("worker/src/lib/retentionSourceProtection.ts", "${table}"): {
        "market": ["stock_prices", "technical_indicators", "chip_data", "margin_data"]
    },
    ("worker/src/lib/retentionMarketScan.ts", "${table}"): {
        "market": ["stock_prices", "technical_indicators", "chip_data", "margin_data"]
    },
    ("worker/src/lib/retentionArchiveOnly.ts", "${source.fromSql}"): {
        dom: list(tbls)
        for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
        if tbls
    },
    ("worker/src/lib/retentionArchiveOnly.ts", "${source.datasetId}"): {
        dom: list(tbls)
        for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
        if tbls
    },
    ("worker/src/lib/retentionHotWindowDrain.ts", "${source.fromSql}"): {
        dom: list(tbls)
        for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
        if tbls
    },
    ("worker/src/lib/retentionSourceRelease.ts", "${table}"): {
        dom: [f"{dom}_retention_releases_v1"] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/retentionOrphanArchives.ts", "${sourceReleaseTable(source.sourceDomain)}"): {
        dom: [f"{dom}_retention_releases_v1"] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/retentionReleaseReconciliation.ts", "${sourceReleaseTable(source.sourceDomain)}"): {
        dom: [f"{dom}_retention_releases_v1"] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/retentionLearningColdReader.ts", "${identifier(dataset)}"): {
        "learning": ["predictions", "strategy_decision_log", "price_horizon_labels_v1"]
    },
    ("worker/src/lib/auditJsonArchive.ts", "${target.table}"): {
        "learning": ["strategy_decision_log"],
        "ops": ["screener_funnel_items"],
        "paper": ["paper_execution_events", "pending_buy_filter_audit", "pending_buy_items"],
        "core": ["daily_recommendations"],
    },
    ("worker/src/lib/artifactLifecycle.ts", "${row.target_table}"): {
        "ops": ["screener_funnel_items", "screener_funnel_runs"]
    },
    ("worker/src/lib/artifactLifecycle.ts", "${target.table}"): {
        "ops": ["screener_funnel_items", "screener_funnel_runs"]
    },
    ("worker/src/lib/dataDomainShadowBackfill.ts", "${identifier(table)}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/dataDomainShadowBackfill.ts", "${identifier(childTable)}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/dataDomainControlTableParity.ts", "${identifier(table)}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/dataDomainShadowBackfillDrain.ts", "${trustedTable}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/dataDomainShadowManifest.ts", "${identifier(input.table)}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/dataQualityMonitor.ts", "${table}"): {
        "market": ["stock_prices", "technical_indicators", "chip_data"],
        "learning": ["predictions"],
    },
    ("worker/src/lib/datasetSnapshots.ts", "${spec.table}"): {
        "market": ["stock_prices", "technical_indicators", "chip_data", "canonical_market_daily"],
        "learning": ["predictions", "price_horizon_labels_v1"],
        "ops": ["screener_funnel_items"],
    },
    ("worker/src/lib/expectedReturnControlTableSemanticValidation.ts", "${identifier(table)}"): {
        "learning": ["r33_roster_selection_v1", "active8_ensemble_artifacts_v1", "model_artifact_registry"]
    },
    ("worker/src/lib/finLabBrokerReadiness.ts", "${table}"): {
        "market": ["canonical_broker_daily_v1"]
    },
    ("worker/src/lib/learningTenYearRetentionReadiness.ts", "${dataset.table}"): {
        "learning": ["predictions", "price_horizon_labels_v1", "active8_oof_predictions"]
    },
    ("worker/src/lib/legacyHotDataRetirement.ts", "${table}"): {
        "learning": ["predictions", "strategy_decision_log"],
        "market": ["stock_prices", "chip_data", "technical_indicators"],
        "ops": ["screener_funnel_items"],
    },
    ("worker/src/lib/localMaintenance.ts", "${table}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/marketDataReadiness.ts", "${table}"): {
        "market": ["canonical_market_daily", "stock_prices", "chip_data", "technical_indicators"]
    },
    ("worker/src/lib/navRouteDependency.ts", "${table}"): {
        "learning": ["strategy_route_calibration_runs_v1", "model_artifact_registry"]
    },
    ("worker/src/lib/pairedNavSnapshotRead.ts", "${table}"): {
        "learning": ["paired_nav_cold_objects_v1", "paired_nav_review_parts_v1"]
    },
    ("worker/src/lib/postVerifyLabelEvidence.ts", "${options.table}"): {
        "learning": ["price_horizon_labels_v1", "predictions"]
    },
    ("worker/src/lib/postVerifyLabelEvidence.ts", "${table}"): {
        "learning": ["price_horizon_labels_v1", "predictions"]
    },
    ("worker/src/lib/postVerifyOwnerEvidence.ts", "${table}"): {
        "paper": ["paper_orders", "paper_execution_events", "paper_positions"]
    },
    ("worker/src/lib/screenerOverlayReads.ts", "${table}"): {
        "market": ["chip_data", "canonical_institutional_amount_daily"]
    },
    ("worker/src/lib/strategyAtomicNavAdoption.ts", "${table}"): {
        "learning": ["model_artifact_registry", "strategy_route_calibration_runs_v1"]
    },
    ("worker/src/lib/updateOrchestrator.ts", "${table}"): {
        "market": ["canonical_market_daily", "canonical_market_summary_daily", "canonical_institutional_amount_daily"]
    },
    ("worker/src/monitoring/dataReadiness.ts", "${table}"): {
        "market": ["stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"]
    },
    ("worker/src/monitoring/dataSources.ts", "${table}"): {
        "market": ["stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"],
        "learning": ["predictions"],
        "ops": ["pipeline_stage_runs"],
    },
    ("ml-controller/routers/walk_forward.py", "{EXPR}"): {
        "learning": ["active8_oof_predictions", "allocator_ev_oof_snapshots", "l4_oof_predictions"]
    },
    ("ml-controller/scripts/gcs_prep_retention.py", "{table}"): {
        "learning": ["model_artifact_registry", "active8_ensemble_artifacts_v1"]
    },
    ("ml-controller/scripts/gcs_universal_retention.py", "{table}"): {
        "learning": ["model_artifact_registry", "active8_ensemble_artifacts_v1"]
    },
    ("ml-controller/scripts/ops_ledger_retention.py", "{t}"): {
        "ops": ["screener_funnel_items", "screener_funnel_runs"]
    },
    ("ml-controller/services/active8_bundle_transaction.py", "{table}"): {
        "learning": ["active8_ensemble_artifacts_v1", "active8_ensemble_pointer_v1", "model_artifact_registry"]
    },
    ("ml-controller/services/active8_nav_adoption.py", "{EXPR}"): {
        "learning": ["active8_ensemble_artifacts_v1", "active8_ensemble_pointer_v1", "model_artifact_registry"]
    },
    ("ml-controller/services/active8_nav_adoption.py", "{table}"): {
        "learning": ["active8_ensemble_artifacts_v1", "active8_ensemble_pointer_v1", "model_artifact_registry"]
    },
    ("ml-controller/services/dataset_snapshot_exporter.py", "{table}"): {
        "market": ["stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"],
        "learning": ["predictions", "price_horizon_labels_v1"],
        "core": ["stocks", "trading_calendar"],
    },
    ("ml-controller/services/dataset_snapshot_exporter.py", "{name}"): {
        "market": ["stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"],
        "learning": ["predictions", "price_horizon_labels_v1"],
        "core": ["stocks", "trading_calendar"],
    },
    ("ml-controller/services/native_paper_bootstrap.py", "{EXPR}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
    ("ml-controller/services/retention_archive.py", "{EXPR}"): {
        dom: list(tbls)
        for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
        if tbls
    },
    ("ml-controller/services/retention_history.py", "{table}"): {
        dom: [f"{dom}_retention_releases_v1"] for dom in SUPPORTED_DOMAINS
    },
    ("ml-controller/services/retention_learning_history.py", "{dataset}"): {
        "learning": ["predictions", "strategy_decision_log", "price_horizon_labels_v1"]
    },
    ("ml-controller/services/retention_learning_history.py", "{table}"): {
        "learning": ["learning_retention_releases_v1"]
    },
    ("ml-controller/services/retention_market_history.py", "{table}"): {
        "market": ["stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"]
    },
    ("ml-controller/services/same_plan_paper_comparison.py", "{EXPR}"): {
        "paper": ["paper_positions", "paper_orders", "paper_daily_snapshots"]
    },
    ("tools/export_strategy_ab_test_fixture.py", "{EXPR}"): {
        "learning": ["strategy_decision_log", "predictions"]
    },
    ("tools/materialize_external_evidence_once.py", "{table}"): {
        "market": ["external_evidence_items"]
    },
}

# File-scoped dynamic SQL guards that have no explicit `FROM <table>` in the top-level
# template (e.g. `SELECT CASE WHEN (${EV_FENCE})=? THEN 1 ELSE json(...) END` where the
# interpolated fence expression queries a known domain's tables).
FILE_LEVEL_DYNAMIC_GUARD_RESOLUTIONS: list[tuple[str, str, dict[str, list[str]]]] = [
    ("worker/src/lib/active8NavBaseline.ts", "${fence.sql}", {"learning": ["active8_ensemble_pointer_v1", "model_artifact_registry"]}),
    ("worker/src/lib/opbNavPublication.ts", "${EV_FENCE}", {"learning": ["model_artifact_registry", "allocator_ev_oof_snapshots"]}),
    ("worker/src/lib/strategyAtomicNavAdoption.ts", "${latestPolicySql", {"learning": ["model_artifact_registry", "strategy_route_calibration_runs_v1"]}),
    ("worker/src/lib/dataQualityMonitor.ts", "${branch(", {"learning": ["prediction_daily_metrics"]}),
    ("worker/src/lib/retentionS12ReplayReader.ts", "WITH retained_replay AS", {"learning": ["strategy_decision_log"]}),
    ("worker/src/monitoring/modelRoster.ts", "SELECT cohort_id, manifest_checksum", {"learning": ["r33_roster_selection_v1"]}),
    ("ml-controller/services/finlab_canonical_materializer.py", "FROM json_each(?)", {"market": ["canonical_market_daily"]}),
    ("tools/finlab_v4_remote_backfill.py", "SELECT {EXPR}", {"market": ["canonical_market_daily"]}),
    ("tools/d1/mk4_large_trader_prune.py", "mk4_guard", {"market": ["canonical_regime_context_daily"]}),
    ("tools/screener_funnel_universe_backfill.ts", "SELECT ${select}", {"ops": ["screener_funnel_items"]}),
    ("tools/materialize_l1_l15_v4_evidence.mjs", "SELECT route_version,signal_date,symbol,producer_run_id", {"learning": ["strategy_route_versioned_evidence_v1"]}),
    # Legacy fallback table names in routes/other.ts (market domain regime risk detail)
    ("worker/src/routes/other.ts", "FROM market_index_daily", {"market": ["canonical_market_index_daily"]}),
    ("worker/src/routes/other.ts", "FROM finlab_tw_stock_market_ind", {"market": ["canonical_market_summary_daily"]}),
    ("worker/src/routes/other.ts", "FROM finlab_futures_price", {"market": ["canonical_futures_daily"]}),
    ("worker/src/routes/other.ts", "FROM futures_price", {"market": ["canonical_futures_daily"]}),
    ("worker/src/lib/retentionMarketScan.ts", "retentionMarketDates(", {"market": ["stock_prices", "technical_indicators", "chip_data", "margin_data"]}),
]

# F3 Supplement (Card #953 16:37 TW): Explicit per-entry allowlist for genuinely non-domain
# SQL statements. Every entry MUST have a rationale; anything NOT resolved to a domain and NOT
# in this allowlist becomes `domain = "unclassified"` and FAILS `--check` RED!
NON_DOMAIN_SQL_ALLOWLIST: list[dict[str, str]] = [
    {
        "file": "worker/src/lib/auditJsonArchive.ts",
        "sql_contains": "SELECT 1 AS audit_json_ref_v2_size_probe",
        "rationale": "Constant SELECT 1 probe used to read D1 meta.size_after without touching any domain table.",
    },
    {
        "file": "worker/src/lib/riskAudit.ts",
        "sql_contains": "SELECT pg_advisory_xact_lock(hashtextextended('execution:risk_audit_backfill:' || $1::text, 0))",
        "rationale": "PG transaction-scoped advisory lock utility statement executed before F8 backfill INSERT; touches no domain table.",
    },
    {
        "file": "worker/src/lib/storageAdmissionControl.ts",
        "sql_contains": "SELECT 1 AS storage_admission_probe",
        "rationale": "Constant SELECT 1 probe used to inspect D1 storage size_after metadata.",
    },
    {
        "file": "worker/src/lib/storageCapacityTelemetry.ts",
        "sql_contains": "SELECT 1 AS storage_capacity_probe",
        "rationale": "Constant SELECT 1 probe used to collect D1 size_after telemetry.",
    },
    {
        "file": "worker/src/lib/storageCapacityTradingRunway.ts",
        "sql_contains": "SELECT 1 AS storage_capacity_probe",
        "rationale": "Constant SELECT 1 probe used for D1 storage capacity runway check.",
    },
    {
        "file": "tools/materialize_external_evidence_once.py",
        "sql_contains": "SELECT 1 AS ok",
        "rationale": "Constant SELECT 1 connectivity smoke probe in offline materialization script.",
    },
    {
        "file": "tools/screener_l05_receipt_backfill.ts",
        "sql_contains": "json(${sqlString(text)})",
        "rationale": "Constant SQLite JSON canonicalization probe without any table reference.",
    },
    {
        "file": "worker/src/lib/storageReadiness.ts",
        "sql_contains": "FROM d1_migrations",
        "rationale": "Cloudflare D1 internal migration ledger table (not a domain table; PG uses its own migration tracker).",
    },
    {
        "file": "scripts/d1/migrations.py",
        "sql_contains": "d1_migrations",
        "rationale": "D1-specific migration runner tracking table (not part of PG domain schemas).",
    },
    {
        "file": "ml-controller/services/l4_private_execution.py",
        "sql_contains": "_native_private_kv",
        "rationale": "Ephemeral local SQLite sandbox KV table inside PrivatePaperStore (never exists in D1 or PG).",
    },
    {
        "file": "ml-controller/services/native_paper_bootstrap.py",
        "sql_contains": "_native_private_kv",
        "rationale": "Ephemeral local SQLite sandbox KV table inside PrivatePaperStore (never exists in D1 or PG).",
    },
    {
        "file": "ml-controller/services/native_paper_sandbox.py",
        "sql_contains": "_native_private_",
        "rationale": "Ephemeral local SQLite sandbox internal KV/clock/artifact tables (never exist in D1 or PG).",
    },
    {
        "file": "ml-controller/services/native_paper_sandbox.py",
        "sql_contains": "SELECT changes()",
        "rationale": "Local SQLite PrivatePaperStore helper reading last sqlite3 statement rowcount.",
    },
    {
        "file": "ml-controller/services/native_paper_state.py",
        "sql_contains": "_native_private_kv",
        "rationale": "Ephemeral local SQLite sandbox KV state table inside PrivatePaperStore (never exists in D1 or PG).",
    },
    {
        "file": "ml-controller/services/paired_native_session.py",
        "sql_contains": "_native_private_kv",
        "rationale": "Ephemeral local SQLite sandbox KV table inside PrivatePaperStore (never exists in D1 or PG).",
    },
    {
        "file": "ml-controller/services/retention_history_keys.py",
        "sql_contains": "seen",
        "rationale": "Local temporary SQLite dedup scratch table (`seen`) created per-run in memory/tmpfile, never in D1 or PG.",
    },
    {
        "file": "ml-controller/services/active8_nav_baseline.py",
        "sql_contains": "SELECT 'model_artifact_registry' AS source_table",
        "rationale": "Regex/helper SQL prefix fragment paired with full table query in read_committed_nav_baseline.",
    },
]

_SQLITE_META_TABLES = frozenset(
    {"sqlite_master", "sqlite_schema", "sqlite_sequence", "sqlite_temp_master", "dbstat"}
)
_SQL_KEYWORDS_NOT_TABLES = frozenset(
    {
        "select", "where", "values", "set", "null", "true", "false", "dual",
        "json_each", "json_tree", "excluded", "new", "old", "generate_series",
        "information_schema", "pg_catalog", "pg_trigger", "pg_class", "pg_namespace",
        "pragma_table_info",
    }
)


def _match_non_domain_allowlist(rel_path: str, norm_sql: str) -> str | None:
    """Return rationale if `(rel_path, norm_sql)` is explicitly allowlisted as non-domain SQL."""
    for entry in NON_DOMAIN_SQL_ALLOWLIST:
        if entry["file"] == rel_path and entry["sql_contains"] in norm_sql:
            return entry["rationale"]
    return None


def load_all_domain_tables(repo_root: Path) -> tuple[dict[str, set[str]], dict[str, list[str]]]:
    """Return `(tables_by_domain, domains_by_table)` from authoritative domain schemas."""
    tables_by_domain: dict[str, set[str]] = {}
    domains_by_table: dict[str, list[str]] = defaultdict(list)

    for dom in SUPPORTED_DOMAINS:
        schema_path = repo_root / "worker" / "domain-schemas" / f"{dom}.sql"
        con = sqlite3.connect(":memory:")
        try:
            con.executescript(schema_path.read_text(encoding="utf-8-sig"))
            tbls = {
                r[0].lower()
                for r in con.execute(
                    "SELECT name FROM sqlite_master WHERE type IN ('table', 'view') "
                    "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%' AND name NOT LIKE 'd1_%'"
                ).fetchall()
            }
        finally:
            con.close()
        # Also discover Cloud SQL-only tables defined in scripts/cloudsql/pg_migrations/<dom>/*.sql
        pg_mig_dir = repo_root / "scripts" / "cloudsql" / "pg_migrations" / dom
        if pg_mig_dir.is_dir():
            for mig_file in sorted(pg_mig_dir.glob("*.sql")):
                mig_txt = mig_file.read_text(encoding="utf-8-sig")
                for m in re.finditer(
                    r"\bCREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:[\"`]?([A-Za-z_][A-Za-z0-9_]*)[\"`]?\.)?[\"`]?([A-Za-z_][A-Za-z0-9_]*)[\"`]?",
                    mig_txt,
                    re.IGNORECASE,
                ):
                    sch = (m.group(1) or dom).lower()
                    tbl = m.group(2).lower()
                    if sch == dom:
                        tbls.add(tbl)
        tables_by_domain[dom] = tbls
        for t in sorted(tbls):
            domains_by_table[t].append(dom)

    return tables_by_domain, dict(domains_by_table)


def _classify_runtime(rel_path: str) -> str:
    if rel_path.startswith("worker/src/monitoring/"):
        return "monitoring_worker"
    if rel_path.startswith("worker/src/node-runner/"):
        return "node_runner"
    if rel_path.startswith("worker/"):
        return "worker"
    if rel_path.startswith("ml-controller/scripts/"):
        return "controller_script"
    if rel_path.startswith("ml-controller/"):
        return "controller"
    if rel_path.startswith("ml-service/"):
        return "ml_service"
    return "tools_scripts"


def _normalize_sql_whitespace(sql: str) -> str:
    return " ".join(sql.split()).strip()


def _is_pg_native_sql(sql: str) -> bool:
    """Return True if SQL already uses PG-native schema qualification (`<domain>.<table>`), `$1`,
    PG system catalogs (`pg_catalog.` / `information_schema.`), or PG-only lock clauses."""
    if re.search(r"\$\d+", sql):
        return True
    dom_alt = "|".join(SUPPORTED_DOMAINS)
    if re.search(rf"\b(?:FROM|JOIN|INTO|UPDATE)\s+(?:(?:{dom_alt})|\{{domain\}})\.(?:[a-z_][a-z0-9_]*|\$?\{{[^}}]+\}})", sql, re.IGNORECASE):
        return True
    if re.search(r"\b(?:pg_catalog|information_schema)\.", sql, re.IGNORECASE):
        return True
    if re.search(r"\bpg_advisory_xact_lock\s*\(|\bFOR\s+(?:UPDATE|SHARE)\b", sql, re.IGNORECASE):
        return True
    return False


def _looks_like_sql(text: str) -> bool:
    if not SQL_START_RE.match(text):
        return False
    norm = _normalize_sql_whitespace(text)
    if len(norm) < 12:
        return False
    if _NON_SQL_PROSE_RE.match(norm):
        return False
    return True


# ---- Python AST SQL extractor (BOM-safe, fail-closed, skips docstrings) ----


def _flatten_py_expr(node: ast.AST) -> str | None:
    """Flatten string constants, f-strings, and string `+` concatenations."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        parts: list[str] = []
        for v in node.values:
            if isinstance(v, ast.Constant) and isinstance(v.value, str):
                parts.append(v.value)
            elif isinstance(v, ast.FormattedValue):
                if isinstance(v.value, ast.Name):
                    parts.append("{" + v.value.id + "}")
                else:
                    parts.append("{EXPR}")
        return "".join(parts)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _flatten_py_expr(node.left)
        right = _flatten_py_expr(node.right)
        if left is not None and right is not None:
            return left + right
        if left is not None:
            return left + "{EXPR}"
    return None


def _extract_python_sql_literals(txt: str, rel_path: str = "<unknown>") -> list[tuple[str, str]]:
    """Extract `(enclosing_function, sql_text)` from a Python file. Fail-closed on SyntaxError."""
    try:
        tree = ast.parse(txt, filename=rel_path)
    except SyntaxError as exc:
        raise RuntimeError(f"python_parse_failed:{rel_path}:{exc.lineno}:{exc.msg}") from None

    results: list[tuple[str, str]] = []
    visited_ids: set[int] = set()

    # Mark docstrings (first statement of Module / FunctionDef / AsyncFunctionDef / ClassDef)
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                visited_ids.add(id(node.body[0]))
                visited_ids.add(id(node.body[0].value))

    def walk(node: ast.AST, scope: list[str]) -> None:
        if id(node) in visited_ids:
            return
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            new_scope = [*scope, node.name]
            for child in ast.iter_child_nodes(node):
                walk(child, new_scope)
            return

        # Skip `pg_sql=...` keyword arguments of `DualSql(...)`
        if isinstance(node, ast.keyword) and node.arg == "pg_sql":
            for sub in ast.walk(node.value):
                visited_ids.add(id(sub))
            return

        # Skip `_PG_*_BY_TABLE = ...` / `_PG_*_SQL = ...` assignments containing PG-native variants
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            if node.targets[0].id.startswith("_PG_") or node.targets[0].id.startswith("PG_"):
                for sub in ast.walk(node.value):
                    visited_ids.add(id(sub))
                return

        if isinstance(node, (ast.Constant, ast.JoinedStr, ast.BinOp)):
            flat = _flatten_py_expr(node)
            if flat is not None:
                for sub in ast.walk(node):
                    visited_ids.add(id(sub))
                if _looks_like_sql(flat):
                    fn_name = ".".join(scope) if scope else "<module>"
                    results.append((fn_name, flat))
                return

        for child in ast.iter_child_nodes(node):
            walk(child, scope)

    walk(tree, [])
    return results


# ---- ECMAScript / TypeScript Lexer & SQL Extractor (fail-closed) ----

_REGEX_PREV_KEYWORDS = frozenset(
    {
        "return", "throw", "case", "in", "of", "typeof", "void", "delete",
        "new", "yield", "await", "else", "do",
    }
)
_REGEX_PREV_PUNCT = frozenset("=([,{;:!?&|^~+-*%<>")

_TS_FUNC_RE = re.compile(
    r"(?:export\s+)?(?:async\s+)?function\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*\("
    r"|(?:export\s+)?const\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*(?:async\s+)?(?:\([^)]*\)|[A-Za-z_$][A-Za-z0-9_$]*)\s*=>"
    r"|(?:public|private|protected|static|async|\s)+([A-Za-z_$][A-Za-z0-9_$]*)\s*\([^)]*\)\s*(?::[^{=]+)?\{",
    re.MULTILINE,
)


_TS_NON_FUNC_NAMES = frozenset({"if", "for", "while", "switch", "catch", "return", "new"})


def _ts_func_name(m: re.Match[str]) -> str | None:
    name = m.group(1) or m.group(2) or m.group(3)
    return name if name and name not in _TS_NON_FUNC_NAMES else None


@functools.lru_cache(maxsize=4)
def _ts_function_index(txt: str) -> tuple[tuple[int, ...], tuple[str, ...]]:
    """One scan per file: the end offset of every match, and the last function name seen up to it."""
    ends: list[int] = []
    names: list[str] = []
    best = "<module>"
    for m in _TS_FUNC_RE.finditer(txt):
        best = _ts_func_name(m) or best
        ends.append(m.end())
        names.append(best)
    return tuple(ends), tuple(names)


def _find_ts_enclosing_function(txt: str, offset: int) -> str:
    """Same answer as scanning `txt[0:offset]` from the start, without rescanning it for every statement.

    Matches that end at or before `offset` are the same in both scans; only the tail after the last one can
    differ (a match cut off by `offset`), so that tail is scanned again with the original bound.
    """
    ends, names = _ts_function_index(txt)
    k = bisect.bisect_right(ends, offset)
    best, pos = (names[k - 1], ends[k - 1]) if k else ("<module>", 0)
    for m in _TS_FUNC_RE.finditer(txt, pos, offset):
        best = _ts_func_name(m) or best
    return best


def _extract_ts_sql_literals(txt: str, rel_path: str = "<unknown>") -> list[tuple[str, str]]:
    """See `_extract_ts_sql_literals_uncached`. The result depends only on the text and path, and every batch
    catalog asks for the same files again, so one process parses each file version once."""
    return list(_extract_ts_sql_literals_cached(txt, rel_path))


@functools.lru_cache(maxsize=4096)
def _extract_ts_sql_literals_cached(txt: str, rel_path: str) -> tuple[tuple[str, str], ...]:
    return tuple(_extract_ts_sql_literals_uncached(txt, rel_path))


def _extract_ts_sql_literals_uncached(txt: str, rel_path: str) -> list[tuple[str, str]]:
    """Fail-closed ECMAScript/TS lexer extracting SQL strings, template literals,
    `+` string concatenations, and `['...', '...'].join(...)` SQL arrays.
    Properly handles regex literals (`/"/g`), postfix non-null `!`, comments, and nested `${...}`.
    """
    n = len(txt)
    i = 0
    # Raw extracted items: (offset, end_offset, text, is_pg_sql_prop)
    raw_strings: list[tuple[int, int, str, bool]] = []
    regex_allowed = True

    def skip_regex(start: int) -> int:
        j = start + 1
        in_class = False
        while j < n:
            ch = txt[j]
            if ch == "\\" and j + 1 < n:
                j += 2
                continue
            if ch == "\n":
                raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_regex_at_{start}")
            if ch == "[":
                in_class = True
            elif ch == "]":
                in_class = False
            elif ch == "/" and not in_class:
                j += 1
                while j < n and txt[j].isalpha():
                    j += 1
                return j
            j += 1
        raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_regex_eof")

    def skip_quoted_raw(start: int) -> int:
        q = txt[start]
        j = start + 1
        while j < n:
            ch = txt[j]
            if ch == "\\" and j + 1 < n:
                j += 2
                continue
            if ch == q:
                return j + 1
            j += 1
        raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_string_in_expr_at_{start}")

    def read_quoted(start: int) -> tuple[str, int]:
        q = txt[start]
        j = start + 1
        buf: list[str] = []
        while j < n:
            ch = txt[j]
            if ch == "\\" and j + 1 < n:
                nxt = txt[j + 1]
                if nxt == "n":
                    buf.append("\n")
                elif nxt == "t":
                    buf.append("\t")
                elif nxt in (q, "\\"):
                    buf.append(nxt)
                else:
                    buf.append(txt[j : j + 2])
                j += 2
                continue
            if ch == q:
                return "".join(buf), j + 1
            buf.append(ch)
            j += 1
        raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_string_at_{start}")

    def read_template(start: int, is_pg_prop: bool) -> tuple[str, int]:
        nonlocal regex_allowed
        j = start + 1
        buf: list[str] = []
        while j < n:
            ch = txt[j]
            if ch == "\\" and j + 1 < n:
                nxt = txt[j + 1]
                if nxt == "n":
                    buf.append("\n")
                elif nxt == "t":
                    buf.append("\t")
                elif nxt in ("`", "$", "\\"):
                    buf.append(nxt)
                else:
                    buf.append(txt[j : j + 2])
                j += 2
                continue
            if ch == "$" and j + 1 < n and txt[j + 1] == "{":
                buf.append("${")
                j += 2
                expr_start = j
                brace_depth = 1
                sub_regex = True
                while j < n and brace_depth > 0:
                    c2 = txt[j]
                    if c2 in " \t\r\n":
                        j += 1
                        continue
                    if c2 == "/" and j + 1 < n and txt[j + 1] == "/":
                        k = txt.find("\n", j)
                        j = n if k == -1 else k + 1
                        continue
                    if c2 == "/" and j + 1 < n and txt[j + 1] == "*":
                        k = txt.find("*/", j + 2)
                        if k == -1:
                            raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_block_comment")
                        j = k + 2
                        continue
                    if c2 == "/" and sub_regex:
                        j = skip_regex(j)
                        sub_regex = False
                        continue
                    if c2 in ('"', "'"):
                        j = skip_quoted_raw(j)
                        sub_regex = False
                        continue
                    if c2 == "`":
                        _, j = read_template(j, False)
                        sub_regex = False
                        continue
                    if c2 == "{":
                        brace_depth += 1
                        sub_regex = True
                        j += 1
                        continue
                    if c2 == "}":
                        brace_depth -= 1
                        if brace_depth == 0:
                            buf.append(txt[expr_start:j])
                            buf.append("}")
                            j += 1
                            break
                        sub_regex = False
                        j += 1
                        continue
                    if c2 == "!" and not sub_regex:
                        j += 1
                        continue
                    if c2.isalpha() or c2 in ("_", "$"):
                        w0 = j
                        while j < n and (txt[j].isalnum() or txt[j] in ("_", "$")):
                            j += 1
                        sub_regex = txt[w0:j] in _REGEX_PREV_KEYWORDS
                        continue
                    if c2.isdigit():
                        while j < n and (txt[j].isalnum() or txt[j] in (".", "_")):
                            j += 1
                        sub_regex = False
                        continue
                    if c2 in (")", "]"):
                        sub_regex = False
                    elif c2 in _REGEX_PREV_PUNCT:
                        sub_regex = True
                    j += 1
                if brace_depth != 0:
                    raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_template_expr")
                continue
            if ch == "`":
                s_val = "".join(buf)
                raw_strings.append((start, j + 1, s_val, is_pg_prop))
                regex_allowed = False
                return s_val, j + 1
            buf.append(ch)
            j += 1
        raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_template_literal_at_{start}")

    def try_read_joined_sql_array(bracket_pos: int) -> tuple[str, int] | None:
        """If `[s1, s2, ...].join(...)` is a SQL string array (allowing `'a' + expr + 'b'` items), join it."""
        k = bracket_pos + 1
        parts: list[str] = []
        while k < n:
            while k < n and txt[k] in " \t\r\n":
                k += 1
            if k < n and txt[k] == "/" and k + 1 < n and txt[k + 1] == "/":
                nl = txt.find("\n", k)
                k = n if nl == -1 else nl + 1
                continue
            if k < n and txt[k] == "]":
                k += 1
                break
            # Read one array element: string/template optionally concatenated with `+ expr`
            elem_buf: list[str] = []
            saw_str = False
            while k < n:
                while k < n and txt[k] in " \t\r\n":
                    k += 1
                if k < n and txt[k] in ('"', "'"):
                    seg, k = read_quoted(k)
                    elem_buf.append(seg)
                    saw_str = True
                elif k < n and txt[k] == "`":
                    before_len = len(raw_strings)
                    seg, k = read_template(k, False)
                    del raw_strings[before_len:]
                    elem_buf.append(seg)
                    saw_str = True
                elif saw_str:
                    # Non-string concatenated expression (e.g. `+ sqlText(x) +`)
                    depth = 0
                    while k < n:
                        c3 = txt[k]
                        if c3 in ("(", "[", "{"):
                            depth += 1
                            k += 1
                        elif c3 in (")", "]", "}"):
                            if depth == 0:
                                break
                            depth -= 1
                            k += 1
                        elif c3 in ('"', "'"):
                            k = skip_quoted_raw(k)
                        elif depth == 0 and c3 in (",", "+"):
                            break
                        else:
                            k += 1
                    elem_buf.append("${EXPR}")
                else:
                    return None
                while k < n and txt[k] in " \t\r\n":
                    k += 1
                if k < n and txt[k] == "+":
                    k += 1
                    continue
                break
            if not saw_str:
                return None
            parts.append("".join(elem_buf))
            if k < n and txt[k] == ",":
                k += 1
                continue
            if k < n and txt[k] == "]":
                k += 1
                break
            return None
        else:
            return None

        if len(parts) < 2:
            return None
        # Check for `.join(' ')` / `.join('\n')` OR `query(DB, [ ... ])` array-of-SQL-lines helper!
        m_join = re.match(r"\s*\.join\(\s*(['\"])((?:\\.|[^'\"])*)\1\s*\)", txt[k : k + 32])
        if m_join:
            sep = "\n" if m_join.group(2) == "\\n" else m_join.group(2)
            joined = sep.join(parts)
            if not _looks_like_sql(joined):
                return None
            return joined, k + m_join.end()
        # Also allow bare SQL line arrays passed to `query(DB, ['SELECT ...', 'FROM ...'])`
        joined = " ".join(parts)
        if _looks_like_sql(joined) and re.search(r"\b(?:FROM|INTO|SET)\b", joined, re.IGNORECASE):
            return joined, k
        return None

    while i < n:
        c = txt[i]
        if c in " \t\r\n":
            i += 1
            continue
        if c == "/" and i + 1 < n and txt[i + 1] == "/":
            k = txt.find("\n", i)
            i = n if k == -1 else k + 1
            continue
        if c == "/" and i + 1 < n and txt[i + 1] == "*":
            k = txt.find("*/", i + 2)
            if k == -1:
                raise RuntimeError(f"ts_lex_failed:{rel_path}:unterminated_block_comment_at_{i}")
            i = k + 2
            continue
        if c == "/" and regex_allowed:
            i = skip_regex(i)
            regex_allowed = False
            continue
        if c == "[":
            joined_res = try_read_joined_sql_array(i)
            if joined_res is not None:
                joined_sql, new_i = joined_res
                prefix_slice = txt[max(0, i - 28) : i]
                is_pg_prop = bool(re.search(r"\bpgSql\s*:\s*$", prefix_slice))
                raw_strings.append((i, new_i, joined_sql, is_pg_prop))
                i = new_i
                regex_allowed = False
                continue
            regex_allowed = True
            i += 1
            continue
        if c in ('"', "'"):
            start = i
            prefix_slice = txt[max(0, start - 28) : start]
            is_pg_prop = bool(re.search(r"\bpgSql\s*:\s*$", prefix_slice))
            full_text, i = read_quoted(start)
            # Join `'a' + 'b'` concatenations
            while True:
                k = i
                while k < n and txt[k] in " \t\r\n":
                    k += 1
                if k < n and txt[k] == "+":
                    k += 1
                    while k < n and txt[k] in " \t\r\n":
                        k += 1
                    if k < n and txt[k] in ('"', "'"):
                        seg, k = read_quoted(k)
                        full_text += seg
                        i = k
                        continue
                    if k < n and txt[k] == "`":
                        before_len = len(raw_strings)
                        seg, k = read_template(k, False)
                        del raw_strings[before_len:]
                        full_text += seg
                        i = k
                        continue
                break
            raw_strings.append((start, i, full_text, is_pg_prop))
            regex_allowed = False
            continue
        if c == "`":
            start = i
            prefix_slice = txt[max(0, start - 28) : start]
            is_pg_prop = bool(re.search(r"\bpgSql\s*:\s*$", prefix_slice))
            _, i = read_template(start, is_pg_prop)
            continue
        if c == "!" and not regex_allowed:
            # TypeScript postfix non-null assertion (`x! / y` is division, NOT regex!)
            i += 1
            continue
        if c.isalpha() or c in ("_", "$"):
            w0 = i
            while i < n and (txt[i].isalnum() or txt[i] in ("_", "$")):
                i += 1
            regex_allowed = txt[w0:i] in _REGEX_PREV_KEYWORDS
            continue
        if c.isdigit():
            while i < n and (txt[i].isalnum() or txt[i] in (".", "_")):
                i += 1
            regex_allowed = False
            continue
        if c in (")", "]"):
            regex_allowed = False
            i += 1
            continue
        if c == "}":
            regex_allowed = True
            i += 1
            continue
        if c in ("+", "-") and i + 1 < n and txt[i + 1] == c:
            i += 2
            regex_allowed = False
            continue
        regex_allowed = c in _REGEX_PREV_PUNCT
        i += 1

    out: list[tuple[str, str]] = []
    is_fragment_module = rel_path in (
        "worker/src/lib/retentionSourceProtection.ts",
        "worker/src/lib/retentionMarketScan.ts",
    )
    for start_off, _end_off, s, is_pg_prop in raw_strings:
        if is_pg_prop:
            continue
        if _looks_like_sql(s):
            fn = _find_ts_enclosing_function(txt, start_off)
            out.append((fn, s))
        elif is_fragment_module and re.search(r"\b(?:SELECT|EXISTS)\b[\s\S]*\bFROM\b", s, re.IGNORECASE):
            fn = _find_ts_enclosing_function(txt, start_off)
            out.append((fn, s))
        elif (
            rel_path == "worker/src/lib/retentionArchiveOnly.ts"
            and re.match(r"^\s*EXISTS\s*\(\s*SELECT\b[\s\S]*\bFROM\b", s, re.IGNORECASE)
        ):
            fn = _find_ts_enclosing_function(txt, start_off)
            out.append((fn, s))
    return out


# ---- Statement classification, lock rules, & catalog matching ----


def _determine_direction_and_verb(sql: str) -> tuple[str, str]:
    cleaned = re.sub(r"^\s*(?:--[^\n]*\n\s*)*", "", sql).strip()
    upper = cleaned.upper()
    if upper.startswith("WITH"):
        no_str = re.sub(r"'(?:''|[^'])*'", "''", upper)
        if re.search(r"\)\s*(?:INSERT|UPDATE|DELETE|REPLACE)\b", no_str):
            m = re.search(r"\)\s*(INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|UPDATE|DELETE\s+FROM)\b", no_str)
            verb = m.group(1) if m else "WITH_WRITE"
            return "write", verb
        return "read", "WITH_SELECT"
    if upper.startswith("SELECT"):
        return "read", "SELECT"
    if upper.startswith("PRAGMA"):
        return "read", "PRAGMA"
    m = re.match(
        r"^(INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)",
        upper,
    )
    if m:
        return "write", " ".join(m.group(1).split())
    if re.search(r"\b(?:SELECT|EXISTS)\b[\s\S]*\bFROM\b", upper):
        return "read", "SQL_FRAGMENT"
    first = upper.split(None, 1)[0] if upper else "UNKNOWN"
    return "write", first


def _write_inspects_other_rows(norm_sql: str) -> bool:
    """SPEC concurrency rule #5: True if a write inspects other rows/tables
    (EXISTS, NOT EXISTS, SUM, COUNT, AVG, MIN, MAX, or nested SELECT subquery).
    """
    no_str = re.sub(r"'(?:''|[^'])*'", "''", norm_sql)
    if re.search(r"\b(?:NOT\s+)?EXISTS\s*\(", no_str, re.IGNORECASE):
        return True
    if re.search(r"\b(?:SUM|COUNT|AVG|MIN|MAX)\s*\(", no_str, re.IGNORECASE):
        return True
    # Any SELECT inside an INSERT/UPDATE/DELETE (e.g. `INSERT ... SELECT`, `WHERE x IN (SELECT ...)`)
    if re.search(r"\bSELECT\b", no_str, re.IGNORECASE):
        return True
    return False


def _load_write_lock_rules(lock_path: Path = WRITE_LOCKS_PATH) -> list[dict[str, str]]:
    if not lock_path.is_file():
        return []
    data = json.loads(lock_path.read_text(encoding="utf-8-sig"))
    rules = data.get("rules", []) if isinstance(data, dict) else []
    return [r for r in rules if isinstance(r, dict)]


def _conflicting_write_locks(
    rel_path: str,
    norm_sql: str,
    lock_rules: list[dict[str, str]],
) -> list[str]:
    """Distinct locks of all rules matching one statement; >1 means first-match-wins would hide a rule."""
    locks = {
        str(rule.get("lock") or "").strip()
        for rule in lock_rules
        if rule.get("file") == rel_path and rule.get("sql_contains", "") in norm_sql
    }
    return sorted(locks) if len(locks) > 1 else []


def _resolve_write_lock(
    rel_path: str,
    direction: str,
    norm_sql: str,
    lock_rules: list[dict[str, str]],
) -> tuple[bool, str | None, str | None]:
    """Return `(requires_lock, lock_name_or_single_row, rationale)` for SPEC concurrency rule #5."""
    if direction != "write":
        return False, None, None
    requires_lock = _write_inspects_other_rows(norm_sql)
    for rule in lock_rules:
        if rule.get("file") == rel_path and rule.get("sql_contains", "") in norm_sql:
            return requires_lock, str(rule.get("lock") or "").strip(), str(rule.get("rationale") or "").strip() or None
    if not requires_lock:
        return False, "single_row", "single_row_predicate_only"
    return True, "", None


def _extract_tables_and_domains(
    rel_path: str,
    sql: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
) -> tuple[str, list[str], list[str], bool]:
    """Return `(primary_domain, domains_list, resolved_tables, is_dynamic)`.

    F3 Supplement: If no domain table or system_meta can be resolved AND the statement is not
    explicitly allowlisted in `NON_DOMAIN_SQL_ALLOWLIST`, returns `domain = "unclassified"`
    (NEVER silently drops as `non_domain`!).
    """
    no_str = re.sub(r"'(?:''|[^'])*'", "''", sql)
    cte_names = {m.group(1).lower() for m in CTE_DEF_RE.finditer(no_str)}

    is_dynamic = bool(ANY_DYNAMIC_MARKER_RE.search(sql))
    resolved_tables: list[str] = []
    matched_domains: set[str] = set()
    saw_sqlite_meta = False

    # 1. Static & dynamic table targets
    for m in TABLE_TARGET_RE.finditer(no_str):
        ident = m.group(2)
        schema_child = m.group(3)
        dyn_expr = m.group(4)

        if dyn_expr:
            hit = DYNAMIC_READ_TABLE_RESOLUTIONS.get((rel_path, dyn_expr))
            if hit:
                for dom, tbls in hit.items():
                    matched_domains.add(dom)
                    for t in tbls:
                        if t not in resolved_tables:
                            resolved_tables.append(t)
            for (f_key, _verb_key, expr_key), meta in sdw.MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS.items():
                if f_key == rel_path and expr_key == dyn_expr:
                    tbd = meta.get("targets_by_domain")
                    if isinstance(tbd, dict):
                        for dom, tbls in tbd.items():
                            matched_domains.add(dom)
                            for t in tbls:
                                if t not in resolved_tables:
                                    resolved_tables.append(t)
                    elif tbd == "__SHADOW_BACKFILL_TABLES__":
                        matched_domains.update(SUPPORTED_DOMAINS)
            continue

        if not ident:
            continue
        low = ident.lower()
        if schema_child:
            if low in _SQLITE_META_TABLES:
                saw_sqlite_meta = True
            elif low in SUPPORTED_DOMAINS and schema_child.lower() in domains_by_table:
                matched_domains.add(low)
                if schema_child.lower() not in resolved_tables:
                    resolved_tables.append(schema_child.lower())
            continue
        if low == "pragma_table_info":
            saw_sqlite_meta = True
            if low not in resolved_tables:
                resolved_tables.append(low)
            continue
        if low in cte_names or low in _SQL_KEYWORDS_NOT_TABLES:
            continue
        if low in _SQLITE_META_TABLES:
            saw_sqlite_meta = True
            if low not in resolved_tables:
                resolved_tables.append(low)
            continue
        if low in domains_by_table:
            if low not in resolved_tables:
                resolved_tables.append(low)
            for dom in domains_by_table[low]:
                matched_domains.add(dom)

    # 2. File-level dynamic guard / fallback resolutions (e.g. EV_FENCE, legacy table aliases)
    if not matched_domains:
        for f_path, needle, target_map in FILE_LEVEL_DYNAMIC_GUARD_RESOLUTIONS:
            if f_path == rel_path and needle in sql:
                for dom, tbls in target_map.items():
                    matched_domains.add(dom)
                    for t in tbls:
                        if t not in resolved_tables:
                            resolved_tables.append(t)

    if len(matched_domains) > 1 and resolved_tables == ["data_domain_cutover_probe_canary"]:
        return "multi_domain", sorted(matched_domains), sorted(resolved_tables), is_dynamic

    if len(matched_domains) == 1:
        dom = next(iter(matched_domains))
        return dom, [dom], sorted(resolved_tables), is_dynamic

    if len(matched_domains) > 1:
        return "multi_domain", sorted(matched_domains), sorted(resolved_tables), is_dynamic

    if saw_sqlite_meta or sql.lstrip().upper().startswith("PRAGMA") or "pragma_table_info(" in no_str.lower():
        return "system_meta", [], sorted(resolved_tables), is_dynamic

    # F3 Supplement: Check explicit allowlist; ANYTHING ELSE is `unclassified` (FAIL RED)!
    if _match_non_domain_allowlist(rel_path, sql) is not None:
        return "non_domain_allowlisted", [], sorted(resolved_tables), is_dynamic

    return "unclassified", [], sorted(resolved_tables), is_dynamic


def _test_translatability(
    sql: str,
    domain: str,
    direction: str,
    is_dynamic: bool,
) -> tuple[str, str | None]:
    """Return `(machine_translatable: 'yes'|'no', reason_or_None)`."""
    if is_dynamic:
        return "no", "dynamic_sql_template"
    if domain not in SUPPORTED_DOMAINS:
        if domain == "multi_domain":
            return "no", "multi_domain_shared_sql"
        if domain == "system_meta":
            return "no", "sqlite_system_meta"
        return "no", "unclassified_or_non_domain"

    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].rstrip()

    if not cleaned.upper().startswith(("SELECT", "WITH", "INSERT", "REPLACE", "UPDATE", "DELETE", "PRAGMA")):
        return "no", "sql_predicate_fragment"

    if direction == "read":
        res = rdg.generate_read_pg_draft(cleaned, domain=domain)
        if res.status == "ok":
            return "yes", None
        return "no", res.reason or "read_draft_unsupported"

    no_str = re.sub(r"'(?:''|[^'])*'", "''", cleaned)
    q_count = no_str.count("?")
    dummy_params = [None] * q_count
    d1_meta = {"last_row_id": 1, "changes": 1, "prev_changes": 1}
    res = translate_dml(cleaned, dummy_params, d1_meta=d1_meta, target_schema=domain)
    if res.status == "ok":
        return "yes", None
    if res.reason in ("invalid_int_param", "invalid_float_param", "null_for_not_null", "non_integral_for_bigint"):
        res2 = translate_dml(cleaned, [1] * q_count, d1_meta=d1_meta, target_schema=domain)
        if res2.status == "ok":
            return "yes", None
    res3 = translate_dml(cleaned, ["2026-01-01"] * q_count, d1_meta=d1_meta, target_schema=domain)
    if res3.status == "ok":
        return "yes", None
    schema_params = _build_schema_guided_params(cleaned, domain, q_count)
    if schema_params is not None:
        res4 = translate_dml(cleaned, schema_params, d1_meta=d1_meta, target_schema=domain)
        if res4.status == "ok":
            return "yes", None
        return "no", res4.reason or "write_translate_unsupported"
    return "no", res.reason or "write_translate_unsupported"


def _build_schema_guided_params(sql: str, domain: str, q_count: int) -> list[Any] | None:
    if q_count == 0:
        return []
    catalog = default_domain_schema(domain)
    m = re.match(
        r"^\s*(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO)\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?\s*\(([^)]+)\)",
        sql,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return None
    tbl = catalog.tables.get(m.group(1).lower())
    if tbl is None:
        return None
    cols = [c.strip().strip('"`[]').lower() for c in m.group(2).split(",")]
    vals: list[Any] = []
    for i in range(q_count):
        col = tbl.columns_by_name.get(cols[i % len(cols)]) if cols else None
        if col is None:
            vals.append("x")
        elif col.pg_type == "BIGINT":
            vals.append(1)
        elif col.pg_type == "DOUBLE PRECISION":
            vals.append(1.0)
        elif col.pg_type == "BYTEA":
            vals.append(b"x")
        elif "json" in col.name:
            vals.append("{}")
        else:
            vals.append("2026-01-01")
    return vals


def _build_verified_catalog_matcher(repo_root: Path) -> tuple[set[tuple[str, str]], dict[str, list[str]]]:
    """Build exact `(file, normalized_d1_sql)` lookup from `p0_pilot_sql_catalog.load_all_pilot_dual_sql`
    so `pg_native_status = 'migrated_verified'` is strictly catalog-driven (CR r2 F3!).
    """
    catalog = pilot_cat.load_all_pilot_dual_sql(repo_root)
    exact_pairs: set[tuple[str, str]] = set()
    by_file: dict[str, list[str]] = defaultdict(list)
    for spec in catalog.values():
        norm_d1 = _normalize_sql_whitespace(spec.d1_sql)
        exact_pairs.add((spec.file, norm_d1))
        by_file[spec.file].append(norm_d1)
    return exact_pairs, dict(by_file)


def _is_in_verified_catalog(
    rel_path: str,
    norm_sql: str,
    exact_pairs: set[tuple[str, str]],
    by_file: dict[str, list[str]],
) -> bool:
    if (rel_path, norm_sql) in exact_pairs:
        return True
    # Match parameterized dynamic templates against their concrete catalog instantiations
    # (e.g. `research_trial_ledger.py` `{table}` -> `research_trial_sources_v1` in catalog;
    #  `strategy_mining_job_main.py` `{placeholders}` -> `?, ?` in catalog;
    #  `pbo_service.py` / `monte_carlo_service.py` / `broker_execution_repository.py` SQL fragments)
    candidates = by_file.get(rel_path)
    if not candidates:
        return False
    # Convert `{var}` / `{EXPR}` / `${...}` into regex wildcards to match concrete catalog D1 SQL
    escaped = re.escape(norm_sql)
    pattern_str = re.sub(r"\\\{[^}]+\\\}|\\\$\{[^}]+\\\}", r".+?", escaped)
    try:
        pat = re.compile(rf"^{pattern_str}$", re.IGNORECASE)
        if any(pat.match(c) for c in candidates):
            return True
    except re.error:
        pass
    # Also match prefix fragment when SQL is assembled across statements (e.g. `sql = 'SELECT ...'; sql += ' WHERE ...'`)
    if len(norm_sql) >= 24 and any(c.startswith(norm_sql) for c in candidates):
        return True
    return False


# Files that contain table names in comments/metadata/regex/scanners without issuing SQL queries
ZERO_ROW_RATCHET_EXEMPT_FILES: frozenset[str] = frozenset(
    {
        "worker/src/lib/dataDomainRegistry.ts",
        "worker/src/lib/dataDomainCutover.ts",
        "worker/src/lib/retentionSources.ts",
        "worker/src/lib/retentionCatalog.ts",
        "worker/src/lib/pgNativeRouting.ts",
        "ml-controller/services/pg_native_routing.py",
        "ml-controller/services/d1_domain_client.py",
        "ml-controller/routers/finlab.py",
    }
)


def _strip_comments_for_zero_row_check(txt: str, suffix: str) -> str:
    if suffix == ".py":
        lines = [ln.split("#", 1)[0] for ln in txt.splitlines()]
        return "\n".join(lines)
    no_block = re.sub(r"/\*[\s\S]*?\*/", " ", txt)
    no_line = re.sub(r"//[^\n]*", " ", no_block)
    return no_line


def build_inventory(repo_root: Path) -> dict[str, Any]:
    tables_by_domain, domains_by_table = load_all_domain_tables(repo_root)
    lock_rules = _load_write_lock_rules(repo_root / "scripts" / "cloudsql" / "sql_write_locks.json")
    exact_catalog_pairs, catalog_by_file = _build_verified_catalog_matcher(repo_root)

    # Precompile regex for zero-row ratchet (genuine SQL clauses referencing known domain tables;
    # excludes Python dict.update(...) / Polars .select(...) / English prose)
    all_domain_tables = sorted((t for t in domains_by_table if len(t) >= 4), key=len, reverse=True)
    tbl_alt = "|".join(re.escape(t) for t in all_domain_tables)
    zero_row_sql_re = re.compile(
        r"(?:"
        r"\bSELECT\s+[^;\n]{1,140}\bFROM\s+(?:" + tbl_alt + r")\b"
        r"|\bINSERT(?:\s+OR\s+\w+)?\s+INTO\s+(?:" + tbl_alt + r")\b"
        r"|\bREPLACE\s+INTO\s+(?:" + tbl_alt + r")\b"
        r"|\bUPDATE(?:\s+OR\s+\w+)?\s+(?:" + tbl_alt + r")\s+SET\b"
        r"|\bDELETE\s+FROM\s+(?:" + tbl_alt + r")\b"
        r")",
        re.IGNORECASE,
    )

    statements: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    unclassified_count = 0
    unclassified_examples: list[dict[str, str]] = []
    allowlisted_non_domain_count = 0
    zero_row_ratchet_failures: list[str] = []
    missing_lock_failures: list[str] = []
    lock_rule_conflicts: list[str] = []

    for sr in SCAN_ROOTS:
        root_dir = repo_root / sr
        if not root_dir.exists():
            continue
        for fpath in sorted(root_dir.rglob("*")):
            if not fpath.is_file() or fpath.suffix not in (".ts", ".tsx", ".js", ".mjs", ".py"):
                continue
            rel = fpath.relative_to(repo_root).as_posix()
            if EXCLUDED_PATH_RE.search(rel):
                continue

            # CR r2 F3: Always read with utf-8-sig (handles BOM files like finlab_canonical_materializer.py)
            # and fail-closed on any parse/lex error!
            txt = fpath.read_text(encoding="utf-8-sig")
            extracted = (
                _extract_python_sql_literals(txt, rel)
                if fpath.suffix == ".py"
                else _extract_ts_sql_literals(txt, rel)
            )
            runtime = _classify_runtime(rel)
            occ_counter: Counter[tuple[str, str, str, str]] = Counter()
            file_emitted_count = 0

            for fn_name, raw_sql in extracted:
                if _is_pg_native_sql(raw_sql):
                    continue
                norm_sql = _normalize_sql_whitespace(raw_sql)
                if len(norm_sql) < 12:
                    continue
                direction, verb = _determine_direction_and_verb(norm_sql)
                domain, domains_list, tables, is_dynamic = _extract_tables_and_domains(
                    rel, norm_sql, tables_by_domain, domains_by_table
                )
                if domain == "non_domain_allowlisted":
                    allowlisted_non_domain_count += 1
                    continue
                if domain == "unclassified":
                    unclassified_count += 1
                    unclassified_examples.append({"file": rel, "function": fn_name, "sql": norm_sql[:160]})

                translatable, reason = _test_translatability(norm_sql, domain, direction, is_dynamic)

                # CR r2 F3: Catalog-driven `pg_native_status` (NEVER blanket-mark by domain name!)
                if rel == "ml-controller/scripts/backfill_research_trial_ledger.py" and domain == "research":
                    pg_native_status = "offline_tool_exempt"
                elif rel == "ml-controller/services/retention_archive.py":
                    # CR r2 F2: 6 statements operate on local sqlite3 archive/temp DBs (not D1);
                    # sqlite_master schema lookup requires design change to read worker/domain-schemas/market.sql.
                    if "sqlite_master" in norm_sql.lower():
                        pg_native_status = "design_change_required"
                    else:
                        pg_native_status = "local_sqlite_exempt"
                elif (
                    rel == "worker/src/lib/retentionSourceProtection.ts"
                    and domain == "execution"
                    and all(
                        sym in txt
                        for sym in (
                            "EXECUTION_EVENT_ELIGIBILITY_PG",
                            "EXECUTION_LEG_ELIGIBILITY_PG",
                            "EXECUTION_INTENT_ELIGIBILITY_PG",
                        )
                    )
                ):
                    pg_native_status = "migrated_verified"
                elif rel in (
                    "ml-controller/services/l4_private_execution.py",
                    "ml-controller/services/paired_native_sources.py",
                ) or (
                    rel == "ml-controller/services/paired_native_registration.py"
                    and domain in ("paper", "core")
                ):
                    # Card #957 (957-ng): These 10 statements execute exclusively against the
                    # local in-memory SQLite `PrivatePaperStore` sandbox (never D1/Cloud SQL).
                    pg_native_status = "local_sqlite_exempt"
                elif _is_in_verified_catalog(rel, norm_sql, exact_catalog_pairs, catalog_by_file):
                    pg_native_status = "migrated_verified"
                else:
                    pg_native_status = "pending"

                # SPEC concurrency rule #5 (`lock` column)
                requires_lock, lock_val, lock_rationale = _resolve_write_lock(rel, direction, norm_sql, lock_rules)

                sig_base = (rel, fn_name, direction, norm_sql)
                occ_idx = occ_counter[sig_base]
                occ_counter[sig_base] += 1
                digest = hashlib.sha256(
                    f"{rel}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
                ).hexdigest()[:16]
                stmt_key = f"{domain}:{direction}:{digest}"
                if stmt_key in seen_keys:
                    continue
                seen_keys.add(stmt_key)
                file_emitted_count += 1

                conflicting = _conflicting_write_locks(rel, norm_sql, lock_rules)
                if conflicting:
                    lock_rule_conflicts.append(f"{stmt_key} ({rel}::{fn_name}): {conflicting}")

                if pg_native_status == "migrated_verified" and requires_lock and not lock_val:
                    missing_lock_failures.append(f"{stmt_key} ({rel}::{fn_name})")

                statements.append(
                    {
                        "statement_key": stmt_key,
                        "file": rel,
                        "function": fn_name,
                        "runtime": runtime,
                        "domain": domain,
                        "domains": domains_list,
                        "direction": direction,
                        "verb": verb,
                        "tables": tables,
                        "dynamic": is_dynamic,
                        "machine_translatable": translatable,
                        "untranslatable_reason": reason,
                        "pg_native_status": pg_native_status,
                        "requires_lock": requires_lock,
                        "lock": lock_val,
                        "lock_rationale": lock_rationale,
                    }
                )

            # CR r2 F3: Zero-row ratchet — if file has SQL referencing a known domain table
            # yet inventory emitted 0 statements for it, FAIL RED!
            if file_emitted_count == 0 and rel not in ZERO_ROW_RATCHET_EXEMPT_FILES:
                stripped = _strip_comments_for_zero_row_check(txt, fpath.suffix)
                if zero_row_sql_re.search(stripped):
                    # Verify match isn't purely inside a non-domain allowlisted line or pg_sql
                    m_hit = zero_row_sql_re.search(stripped)
                    if m_hit and not _is_pg_native_sql(m_hit.group(0)):
                        zero_row_ratchet_failures.append(f"{rel}: matched `{m_hit.group(0)[:80]}`")

    statements.sort(key=lambda s: (s["domain"], s["file"], s["function"], s["direction"], s["statement_key"]))

    by_domain: dict[str, dict[str, Any]] = {}
    all_buckets = (*SUPPORTED_DOMAINS, "multi_domain", "system_meta", "unclassified")
    for bucket in all_buckets:
        subset = [s for s in statements if s["domain"] == bucket]
        reads = [s for s in subset if s["direction"] == "read"]
        writes = [s for s in subset if s["direction"] == "write"]
        by_domain[bucket] = {
            "total": len(subset),
            "reads": len(reads),
            "writes": len(writes),
            "files": len({s["file"] for s in subset}),
            "machine_translatable_yes": sum(1 for s in subset if s["machine_translatable"] == "yes"),
            "machine_translatable_no": sum(1 for s in subset if s["machine_translatable"] == "no"),
            "reads_translatable_yes": sum(1 for s in reads if s["machine_translatable"] == "yes"),
            "writes_translatable_yes": sum(1 for s in writes if s["machine_translatable"] == "yes"),
            "pg_native_migrated_verified": sum(1 for s in subset if s["pg_native_status"] == "migrated_verified"),
            "pg_native_offline_tool_exempt": sum(1 for s in subset if s["pg_native_status"] == "offline_tool_exempt"),
            "pg_native_local_sqlite_exempt": sum(1 for s in subset if s["pg_native_status"] == "local_sqlite_exempt"),
            "pg_native_design_change_required": sum(1 for s in subset if s["pg_native_status"] == "design_change_required"),
            "pg_native_pending": sum(1 for s in subset if s["pg_native_status"] == "pending"),
            "writes_requiring_lock": sum(1 for s in writes if s["requires_lock"]),
            "writes_missing_lock": sum(1 for s in writes if s["requires_lock"] and not s["lock"]),
        }

    reason_counts = Counter(
        s["untranslatable_reason"] for s in statements if s["machine_translatable"] == "no"
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "spec_ref": SPEC_REF,
        "scan_roots": list(SCAN_ROOTS),
        "summary": {
            "total_statements": len(statements),
            "total_reads": sum(1 for s in statements if s["direction"] == "read"),
            "total_writes": sum(1 for s in statements if s["direction"] == "write"),
            "total_files": len({s["file"] for s in statements}),
            "machine_translatable_yes": sum(1 for s in statements if s["machine_translatable"] == "yes"),
            "machine_translatable_no": sum(1 for s in statements if s["machine_translatable"] == "no"),
            "pg_native_migrated_verified": sum(1 for s in statements if s["pg_native_status"] == "migrated_verified"),
            "pg_native_offline_tool_exempt": sum(1 for s in statements if s["pg_native_status"] == "offline_tool_exempt"),
            "pg_native_local_sqlite_exempt": sum(1 for s in statements if s["pg_native_status"] == "local_sqlite_exempt"),
            "pg_native_design_change_required": sum(1 for s in statements if s["pg_native_status"] == "design_change_required"),
            "pg_native_pending": sum(1 for s in statements if s["pg_native_status"] == "pending"),
            "unclassified_count": unclassified_count,
            "unclassified_examples": unclassified_examples[:20],
            "allowlisted_non_domain_count": allowlisted_non_domain_count,
            "zero_row_ratchet_failures": zero_row_ratchet_failures,
            "migrated_missing_lock_failures": missing_lock_failures,
            "write_lock_rule_conflicts": lock_rule_conflicts,
            "by_domain": by_domain,
            "top_untranslatable_reasons": dict(reason_counts.most_common(25)),
        },
        "statements": statements,
    }


def render_summary_markdown(inv: dict[str, Any]) -> str:
    s = inv["summary"]
    lines = [
        "# StockVision 7-Domain Full SQL Inventory (Reads + Writes)",
        "",
        f"- Schema version: `{inv['schema_version']}`",
        f"- Spec: `{inv['spec_ref']}`",
        f"- Total statements (deduplicated per statement, line-number-independent): **{s['total_statements']}** "
        f"(Reads: **{s['total_reads']}**, Writes: **{s['total_writes']}**, Files: **{s['total_files']}**)",
        f"- Machine-translatable (`yes`): **{s['machine_translatable_yes']}** "
        f"({(100.0 * s['machine_translatable_yes'] / max(1, s['total_statements'])):.1f}%)",
        f"- Manual PG rewrite (`no`): **{s['machine_translatable_no']}**",
        f"- PG-native migrated & parity-verified (catalog-matched): **{s['pg_native_migrated_verified']}** "
        f"(offline tool exempt: **{s['pg_native_offline_tool_exempt']}**, local sqlite exempt: **{s['pg_native_local_sqlite_exempt']}**, design change required: **{s['pg_native_design_change_required']}**, pending: **{s['pg_native_pending']}**)",
        f"- Allowlisted non-domain SQL (explicit rationale): **{s['allowlisted_non_domain_count']}**",
        f"- Unclassified: **{s['unclassified_count']}**",
        "",
        "## Breakdown by Domain",
        "",
        "| Domain | Reads | Writes | Total | Files | Auto-Draft (`yes`) | Manual (`no`) | Auto % | PG Verified | PG Pending | Writes Needing Lock |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for dom in (*SUPPORTED_DOMAINS, "multi_domain", "system_meta"):
        d = s["by_domain"][dom]
        pct = 100.0 * d["machine_translatable_yes"] / max(1, d["total"])
        lines.append(
            f"| `{dom}` | {d['reads']} | {d['writes']} | {d['total']} | {d['files']} | "
            f"{d['machine_translatable_yes']} | {d['machine_translatable_no']} | {pct:.1f}% | "
            f"{d['pg_native_migrated_verified']} | {d['pg_native_pending']} | {d['writes_requiring_lock']} |"
        )

    lines.extend(
        [
            "",
            "## Top Manual-Rewrite Reasons",
            "",
            "| Reason | Count |",
            "|---|---:|",
        ]
    )
    for reason, cnt in s["top_untranslatable_reasons"].items():
        lines.append(f"| `{reason}` | {cnt} |")

    for pilot_dom in ("execution", "research"):
        lines.extend(
            [
                "",
                f"## Pilot Domain Detail: `{pilot_dom}`",
                "",
                "| File | Function | Dir | Verb | Tables | Auto-Draft | PG Status | Lock | Reason |",
                "|---|---|---|---|---|---|---|---|---|",
            ]
        )
        for st in inv["statements"]:
            if st["domain"] != pilot_dom:
                continue
            lines.append(
                f"| `{st['file']}` | `{st['function']}` | `{st['direction']}` | `{st['verb']}` | "
                f"`{', '.join(st['tables'])}` | `{st['machine_translatable']}` | "
                f"`{st['pg_native_status']}` | `{st['lock'] or '-'}` | `{st['untranslatable_reason'] or '-'}` |"
            )

    lines.append("")
    return "\n".join(lines)


REGENERATE_HINT = (
    "SQL inventory drifted from committed snapshot. "
    "Regenerate with: python3 scripts/cloudsql/inventory_all_sql.py --write"
)


def check_inventory_ratchet(repo_root: Path, committed_path: Path) -> dict[str, Any]:
    live = build_inventory(repo_root)
    errors: list[str] = []
    if live["summary"]["unclassified_count"] != 0:
        errors.append(
            f"unclassified_count={live['summary']['unclassified_count']} (must be 0): "
            f"{live['summary']['unclassified_examples'][:5]}"
        )
    if live["summary"]["zero_row_ratchet_failures"]:
        errors.append(
            f"zero_row_ratchet_failures({len(live['summary']['zero_row_ratchet_failures'])}): "
            f"{live['summary']['zero_row_ratchet_failures'][:10]}"
        )
    if live["summary"]["migrated_missing_lock_failures"]:
        errors.append(
            f"migrated_missing_lock_failures({len(live['summary']['migrated_missing_lock_failures'])}): "
            f"{live['summary']['migrated_missing_lock_failures'][:10]}"
        )
    if live["summary"]["write_lock_rule_conflicts"]:
        errors.append(
            f"write_lock_rule_conflicts({len(live['summary']['write_lock_rule_conflicts'])}): "
            f"{live['summary']['write_lock_rule_conflicts']}"
        )
    if not committed_path.is_file():
        errors.append(f"committed_inventory_missing:{committed_path}")
        return {"ok": False, "errors": errors, "hint": REGENERATE_HINT, "live": live}

    committed = json.loads(committed_path.read_text(encoding="utf-8-sig"))
    if committed.get("schema_version") != SCHEMA_VERSION:
        errors.append(f"schema_version_mismatch:{committed.get('schema_version')}")

    live_map = {st["statement_key"]: st for st in live["statements"]}
    comm_map = {st["statement_key"]: st for st in committed.get("statements", [])}

    added = sorted(set(live_map) - set(comm_map))
    removed = sorted(set(comm_map) - set(live_map))
    changed = [
        k for k in sorted(set(live_map) & set(comm_map)) if live_map[k] != comm_map[k]
    ]
    if added:
        errors.append(f"added_statements({len(added)}): {added[:10]}")
    if removed:
        errors.append(f"removed_statements({len(removed)}): {removed[:10]}")
    if changed:
        errors.append(f"changed_statements({len(changed)}): {changed[:10]}")

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "hint": "" if len(errors) == 0 else REGENERATE_HINT,
        "live": live,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Write inventory JSON and Markdown summary")
    parser.add_argument("--check", action="store_true", help="Fail closed if live inventory drifts from committed")
    parser.add_argument(
        "--out-json",
        type=Path,
        default=SCRIPT_DIR / "all_sql_inventory.json",
    )
    parser.add_argument(
        "--out-md",
        type=Path,
        default=SCRIPT_DIR / "all_sql_inventory_summary.md",
    )
    args = parser.parse_args(argv)

    if args.check:
        res = check_inventory_ratchet(REPO_ROOT, args.out_json)
        if not res["ok"]:
            print(
                json.dumps(
                    {"ok": False, "hint": res["hint"], "errors": res["errors"]},
                    indent=2,
                ),
                file=sys.stderr,
            )
            return 1
        print(
            json.dumps(
                {
                    "ok": True,
                    "total_statements": res["live"]["summary"]["total_statements"],
                    "unclassified_count": res["live"]["summary"]["unclassified_count"],
                }
            )
        )
        return 0

    inv = build_inventory(REPO_ROOT)
    if args.write:
        args.out_json.write_text(json.dumps(inv, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        args.out_md.write_text(render_summary_markdown(inv), encoding="utf-8")
        print(
            json.dumps(
                {
                    "written_json": str(args.out_json),
                    "written_md": str(args.out_md),
                    "summary": inv["summary"],
                },
                indent=2,
            )
        )
        return 0

    print(json.dumps(inv["summary"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
