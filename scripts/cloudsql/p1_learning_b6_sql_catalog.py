#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b6`, FINAL `reuse` batch): Single-source,
stdlib-only loader for ALL 146 pending inventory SQL statements (+ secondary dynamic
variants + standalone PG lock SQLs) across the 27 in-scope Batch `954-b6` production files
(10 Controller Python + 1 ML-Service Python + 16 Worker TS; 2 `new-grant` files cleanly
excluded for `954-ng`).

Zero copy-pasted SQL in tests, zero unhashed hand-copied fragments, zero third-party
runtime dependencies (works BOTH with and without `worker/node_modules`):
  1. Live D1 SQL is extracted directly from production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json`.
  2. Live Python PG-native SQL is extracted directly from production `.py` AST/builders.
  3. Live Worker TS PG-native SQL is executed directly from production `.ts` modules via
     Node's built-in `--experimental-transform-types` + `module.registerHooks` (zero
     `worker/node_modules` required!).
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
import shutil
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv  # noqa: E402


B6_PY_FILES: tuple[str, ...] = (
    "ml-controller/routers/optuna.py",
    "ml-controller/services/active8_ensemble_repository.py",
    "ml-controller/services/allocator_forecast_archive.py",
    "ml-controller/services/dataset_snapshots.py",
    "ml-controller/services/expected_return_calibration.py",
    "ml-controller/services/oof_storage_archive.py",
    "ml-controller/services/paired_nav_journal_frontier.py",
    "ml-controller/services/paired_nav_opb_candidate.py",
    "ml-controller/services/r33_roster_selection.py",
    "ml-controller/services/verify_service.py",
    "ml-service/app/serving_resolver.py",
)

# 2 files in batches.json["954-b6"] proved by `tools/release/release.py classify` /
# `ml-controller/services/strategy_nav_source_release.json` to trigger `identity=new-grant`:
#   - `ml-controller/services/active8_nav_adoption.py` (`l3_inference_source_identity`, 12 stmts, 0 writes)
#   - `ml-controller/services/opb_nav_control.py` (`allocator_source_identity`, 3 stmts, 0 writes)
# Deferred cleanly to `954-ng` so this PR stays 100% `identity=reuse`.
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "ml-controller/services/active8_nav_adoption.py",
    "ml-controller/services/opb_nav_control.py",
)

B6_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/allocatorEvDailyLifecycle.ts",
    "worker/src/lib/expectedReturnComparison.ts",
    "worker/src/lib/expectedReturnForwardGuard.ts",
    "worker/src/lib/expectedReturnServingRegistry.ts",
    "worker/src/lib/learningReleasedDateFloor.ts",
    "worker/src/lib/legacyStrategyEvidenceMigration.ts",
    "worker/src/lib/pipelineCandidateVersions.ts",
    "worker/src/lib/postVerifyControllerEvidence.ts",
    "worker/src/lib/postVerifyLabelEvidence.ts",
    "worker/src/lib/retentionS12ReplayReader.ts",
    "worker/src/lib/s12StructureSnapshots.ts",
    "worker/src/lib/s12TwEquityCalibration.ts",
    "worker/src/lib/screenerEvidenceResolver.ts",
    "worker/src/lib/strategyLearningCutoverContinuity.ts",
    "worker/src/lib/strategyRouteBackfillEligibility.ts",
    "worker/src/monitoring/modelRoster.ts",
)

B6_ALL_FILES: tuple[str, ...] = B6_PY_FILES + B6_TS_FILES

B6_PRE_MIGRATED_P0_KEYS: frozenset[str] = frozenset()

# F1 ratchet: ANY non-domain SQL in 954-b6 files must be explicitly allowlisted here.
B6_NON_DOMAIN_ALLOWLIST: tuple[dict[str, str], ...] = ()

# Explicit registry of runtime DDL / PRAGMA / sqlite_master functions in 954-b6 and their
# PG16-native schema-verification counterparts (zero runtime DDL/PRAGMA on PG).
B6_RUNTIME_DDL_AND_PRAGMA_STATEMENTS: dict[str, dict[str, str]] = {
    "ml-controller/services/oof_storage_archive.py::archive_storage_chunk": {
        "d1_mechanism": "SELECT sql FROM sqlite_master WHERE type='table' AND name=? + SELECT name FROM pragma_table_info(?)",
        "pg_counterpart": "inspect_oof_storage_table_ddl_pg + list_oof_storage_table_columns_pg (pg_catalog.pg_class + pg_namespace + pg_attribute excluding legacy_rowid)",
        "pg_sql_symbols": "OOF_STORAGE_TABLE_DDL_PG_SQL,OOF_STORAGE_TABLE_COLUMNS_PG_SQL",
    },
    "worker/src/lib/s12TwEquityCalibration.ts::ensureS12TwCalibrationTables": {
        "d1_mechanism": "runtime CREATE TABLE IF NOT EXISTS (s12_tw_calibration_runs, s12_tw_calibration_artifacts) + CREATE INDEX IF NOT EXISTS (idx_s12_tw_calibration_active)",
        "pg_counterpart": "ensureS12TwCalibrationTablesPg (pg_catalog.pg_class + pg_namespace verification; zero runtime DDL)",
        "pg_sql_symbols": "S12_TW_CALIBRATION_VERIFY_PG_SCHEMA_SQL",
    },
}


@dataclass(frozen=True)
class B6DualSql:
    statement_key: str
    domain: str
    file: str
    function: str
    direction: str
    verb: str
    tables: tuple[str, ...]
    d1_sql: str
    pg_sql: str
    pg_symbol: str
    variant: str = "primary"
    system_meta: bool = False
    domains: tuple[str, ...] = ()


_FILE_INVENTORY_CACHE: dict[
    tuple[str, str, str],
    tuple[dict[str, dict[str, Any]], list[dict[str, str]], list[dict[str, str]]],
] = {}


def _extract_file_d1_inventory_map(
    rel_path: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, str]], list[dict[str, str]]]:
    fpath = repo_root / rel_path
    txt = fpath.read_text(encoding="utf-8-sig")
    cache_key = (str(repo_root.resolve()), rel_path, hashlib.sha256(txt.encode("utf-8")).hexdigest())
    cached = _FILE_INVENTORY_CACHE.get(cache_key)
    if cached is not None:
        return cached
    extracted = (
        inv._extract_python_sql_literals(txt, rel_path)
        if fpath.suffix == ".py"
        else inv._extract_ts_sql_literals(txt, rel_path)
    )
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    out: dict[str, dict[str, Any]] = {}
    allowlisted_non_domain: list[dict[str, str]] = []
    unclassified: list[dict[str, str]] = []
    for fn_name, raw_sql in extracted:
        if inv._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv._determine_direction_and_verb(norm_sql)
        domain, domains_list, tables, is_dynamic = inv._extract_tables_and_domains(
            rel_path, norm_sql, tables_by_domain, domains_by_table
        )
        if domain == "non_domain_allowlisted":
            allowlisted_non_domain.append({"file": rel_path, "function": fn_name, "sql": norm_sql})
            continue
        if domain == "unclassified":
            unclassified.append({"file": rel_path, "function": fn_name, "sql": norm_sql})
            continue
        sig_base = (rel_path, fn_name, direction, norm_sql)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        out[stmt_key] = {
            "statement_key": stmt_key,
            "domain": domain,
            "domains": domains_list,
            "file": rel_path,
            "function": fn_name,
            "direction": direction,
            "verb": verb,
            "tables": tables,
            "dynamic": is_dynamic,
            "raw_sql": raw_sql,
        }
    res = (out, allowlisted_non_domain, unclassified)
    _FILE_INVENTORY_CACHE[cache_key] = res
    return res


def audit_b6_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    """Verify 0 unclassified SQL and 100% allowlisted non-domain SQL across all 27 954-b6 files."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    errors: list[str] = []
    for rel in B6_ALL_FILES:
        _, non_dom, unclass = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for item in unclass:
            errors.append(f"unclassified_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
        for item in non_dom:
            matched = any(
                e["file"] == item["file"] and e["sql_contains"] in item["sql"] and e.get("rationale", "").strip()
                for e in B6_NON_DOMAIN_ALLOWLIST
            )
            if not matched:
                errors.append(f"unallowlisted_non_domain_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
    return errors


# ---------------------------------------------------------------------------
# 1. Pure Python AST extractor for PG SQL constants & builders (zero 3p deps)
# ---------------------------------------------------------------------------

def _extract_py_pg_exports(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Compile and execute ONLY the pure PG-SQL section (constants + builder functions +
    local regex/table helpers) from a production Python file without importing FastAPI/httpx/etc."""
    fpath = repo_root / rel_path
    src = fpath.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(fpath))

    ns: dict[str, Any] = {"__builtins__": __builtins__, "re": re}
    wanted_nodes: list[ast.stmt] = []

    def _is_relevant_name(name: str) -> bool:
        return (
            "PG_SQL" in name
            or "_PG_" in name
            or name.endswith("_COLUMNS")
            or name in {"TABLES", "_identifier"}
            or name.startswith("build_") and name.endswith("_pg_sql")
            or name.startswith("_verify_")
            or name in {"inspect_oof_storage_table_ddl_pg", "list_oof_storage_table_columns_pg"}
        )

    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets = [t.id for t in node.targets if isinstance(t, ast.Name)]
            if any(_is_relevant_name(name) for name in targets):
                wanted_nodes.append(node)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            if _is_relevant_name(node.target.id):
                wanted_nodes.append(node)
        elif isinstance(node, ast.FunctionDef):
            if _is_relevant_name(node.name):
                wanted_nodes.append(node)

    sub_mod = ast.Module(body=wanted_nodes, type_ignores=[])
    ast.fix_missing_locations(sub_mod)
    code = compile(sub_mod, filename=str(fpath), mode="exec")
    exec(code, ns)  # noqa: S102 - executing pure SQL builders parsed directly from repo source
    return {k: v for k, v in ns.items() if not k.startswith("__") and k != "re"}


# ---------------------------------------------------------------------------
# 2. Native Node `--experimental-transform-types` loader for ALL 16 Worker TS
#    modules (zero `worker/node_modules` required!)
# ---------------------------------------------------------------------------

_TS_LOADER_CACHE: dict[str, dict[str, Any]] = {}

_NODE_TS_DRIVER = r"""
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import module from 'node:module';

const ROOT = process.env.B6_REPO_ROOT || process.cwd();

module.registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier.startsWith('.') && context.parentURL) {
      const parentDir = path.dirname(fileURLToPath(context.parentURL));
      const base = path.resolve(parentDir, specifier);
      for (const cand of [base, base + '.ts', base + '.json', path.join(base, 'index.ts')]) {
        if (fs.existsSync(cand) && fs.statSync(cand).isFile()) {
          return { url: pathToFileURL(cand).href, shortCircuit: true };
        }
      }
    }
    return nextResolve(specifier, context);
  },
  load(url, context, nextLoad) {
    if (url.endsWith('.json')) {
      const raw = fs.readFileSync(fileURLToPath(url), 'utf8');
      return { format: 'module', source: `export default ${raw};`, shortCircuit: true };
    }
    return nextLoad(url, context);
  },
});

async function load(rel) {
  return import(pathToFileURL(path.resolve(ROOT, rel)).href);
}

const aedl = await load('worker/src/lib/allocatorEvDailyLifecycle.ts');
const erc = await load('worker/src/lib/expectedReturnComparison.ts');
const erfg = await load('worker/src/lib/expectedReturnForwardGuard.ts');
const ersr = await load('worker/src/lib/expectedReturnServingRegistry.ts');
const lrdf = await load('worker/src/lib/learningReleasedDateFloor.ts');
const lsem = await load('worker/src/lib/legacyStrategyEvidenceMigration.ts');
const pcv = await load('worker/src/lib/pipelineCandidateVersions.ts');
const pvce = await load('worker/src/lib/postVerifyControllerEvidence.ts');
const pvle = await load('worker/src/lib/postVerifyLabelEvidence.ts');
const rsrr = await load('worker/src/lib/retentionS12ReplayReader.ts');
const sss = await load('worker/src/lib/s12StructureSnapshots.ts');
const stc = await load('worker/src/lib/s12TwEquityCalibration.ts');
const ser = await load('worker/src/lib/screenerEvidenceResolver.ts');
const slcc = await load('worker/src/lib/strategyLearningCutoverContinuity.ts');
const srbe = await load('worker/src/lib/strategyRouteBackfillEligibility.ts');
const mr = await load('worker/src/monitoring/modelRoster.ts');
const sre = await load('worker/src/lib/selectionReferenceEvidence.ts');
const slmrs = await load('worker/src/lib/strategyLabelMatrixRunSummary.ts');
const rs12p = await load('worker/src/lib/retentionS12ReplayProjection.ts');

const formalCompat = sre.buildStrategyFormalMatureCompatibilitySql('mr');
const summaryUsable = slmrs.matrixRunSummaryUsableInline('mr', slmrs.MATRIX_RUN_SUMMARY_CHALLENGER_VERSION);
const matureVersions = sre.SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS;

const pvLabelCols = ['stock_id','price_date','entry_date','entry_raw_open','entry_adjustment_factor',
  'exit_date','exit_raw_close','exit_adjustment_factor','outcome_known_date','source','projection_version','materialized_at'];
const pvLabelWhere = 'price_date>=? AND price_date<=? AND source=? AND projection_version=? AND exit_date<=? AND price_date=?';
const pvStatusCols = ['signal_date','entry_date','exit_date','candidate_count','materialized_count','rejected_count',
  'status','source','projection_version','updated_at'];
const pvStatusWhere = 'signal_date>=? AND signal_date<=? AND source=? AND projection_version=? AND exit_date<=?';
const pvHeadsCols = ['logical_run_key','run_id','previous_run_id','promoted_at','updated_at'];
const pvHeadsWhere = "logical_run_key LIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key,10,10)>=? AND substr(logical_run_key,10,10)<=?";
const pvGroupV1Where = 'price_date>=? AND price_date<=? AND source=? AND projection_version=? AND exit_date<=?';
const pvGroupV2Where = 'horizon_days IN (3,5,10) AND outcome_known_date>? AND price_date>=? AND price_date<=? AND source=? AND projection_version=? AND outcome_known_date<=?';

const out = {
  fragments: {
    formalCompatSql: formalCompat.sql,
    formalCompatBinds: formalCompat.binds,
    summaryUsableSql: summaryUsable,
    matureVersions,
    registryStates: mr.REGISTRY_STATES,
    replayProjectedColumns: rs12p.REPLAY_PROJECTED_COLUMNS,
    selectionTable: mr.SELECTION_TABLE,
    expectedReturnOwnerLockKeys: {
      l4_alpha_ev: ersr.expectedReturnServingOwnerLockKeys('l4_alpha_ev'),
      allocator_ev_fusion: ersr.expectedReturnServingOwnerLockKeys('allocator_ev_fusion'),
    },
  },
  sql: {
    // allocatorEvDailyLifecycle.ts
    ALLOCATOR_EV_ACTIVE8_POINTER_AUTHORITY_PG_SQL: aedl.ALLOCATOR_EV_ACTIVE8_POINTER_AUTHORITY_PG_SQL,
    ALLOCATOR_EV_DAILY_RECOMMENDATIONS_AUTHORITY_PG_SQL: aedl.ALLOCATOR_EV_DAILY_RECOMMENDATIONS_AUTHORITY_PG_SQL,
    ALLOCATOR_EV_MATURITY_SNAPSHOT_COVERAGE_PG_SQL: aedl.ALLOCATOR_EV_MATURITY_SNAPSHOT_COVERAGE_PG_SQL,
    ALLOCATOR_EV_MATURITY_INDEXED_OOF_PG_SQL: aedl.ALLOCATOR_EV_MATURITY_INDEXED_OOF_PG_SQL,
    ALLOCATOR_EV_MATURITY_SHADOW_OOF_PG_SQL: aedl.ALLOCATOR_EV_MATURITY_SHADOW_OOF_PG_SQL,
    ALLOCATOR_EV_READ_LIFECYCLE_PG_SQL: aedl.ALLOCATOR_EV_READ_LIFECYCLE_PG_SQL,
    ALLOCATOR_EV_STAGE_AUTHORITY_CHECK_PG_SQL: aedl.ALLOCATOR_EV_STAGE_AUTHORITY_CHECK_PG_SQL,
    ALLOCATOR_EV_RECORD_NO_AUTH_PG_SQL: aedl.buildAllocatorEvLifecycleRecordPgSql(false),
    ALLOCATOR_EV_RECORD_WITH_AUTH_PG_SQL: aedl.buildAllocatorEvLifecycleRecordPgSql(true),
    ALLOCATOR_EV_CANONICAL_RUN_HEAD_PG_SQL: aedl.ALLOCATOR_EV_CANONICAL_RUN_HEAD_PG_SQL,
    ALLOCATOR_EV_SCORE_V2_REFERENCES_PG_SQL: aedl.ALLOCATOR_EV_SCORE_V2_REFERENCES_PG_SQL,
    ALLOCATOR_EV_LATEST_SNAPSHOT_RUN_PG_SQL: aedl.ALLOCATOR_EV_LATEST_SNAPSHOT_RUN_PG_SQL,
    ALLOCATOR_EV_SNAPSHOT_ACTUAL_COUNT_PG_SQL: aedl.ALLOCATOR_EV_SNAPSHOT_ACTUAL_COUNT_PG_SQL,
    ALLOCATOR_EV_RECOMMENDATIONS_WITH_STOCKS_PG_SQL: aedl.ALLOCATOR_EV_RECOMMENDATIONS_WITH_STOCKS_PG_SQL,
    ALLOCATOR_EV_CAUSAL_PREDICTION_STOCKS_PG_SQL: aedl.ALLOCATOR_EV_CAUSAL_PREDICTION_STOCKS_PG_SQL,
    ALLOCATOR_EV_POST_PIPELINE_GAP_CANDIDATES_PG_SQL: aedl.ALLOCATOR_EV_POST_PIPELINE_GAP_CANDIDATES_PG_SQL,
    ALLOCATOR_EV_LIFECYCLE_LOOKUP_2_PG_SQL: aedl.buildAllocatorEvLifecycleLookupByDatesPgSql(2),
    ALLOCATOR_EV_WINDOW_PIPELINE_SUCCESS_PG_SQL: aedl.ALLOCATOR_EV_WINDOW_PIPELINE_SUCCESS_PG_SQL,
    ALLOCATOR_EV_WINDOW_POST_PIPELINE_WAITING_PG_SQL: aedl.ALLOCATOR_EV_WINDOW_POST_PIPELINE_WAITING_PG_SQL,
    ALLOCATOR_EV_WINDOW_LIFECYCLE_STATES_PG_SQL: aedl.ALLOCATOR_EV_WINDOW_LIFECYCLE_STATES_PG_SQL,
    ALLOCATOR_EV_OUTSIDE_NON_TERMINAL_PG_SQL: aedl.buildAllocatorEvLifecycleOutsideNonTerminalPgSql(),
    ALLOCATOR_EV_OUTSIDE_INCOMPLETE_PG_SQL: aedl.buildAllocatorEvPostPipelineOutsideIncompletePgSql(),
    ALLOCATOR_EV_VERIFY_V2_STAGE_PG_SQL: aedl.ALLOCATOR_EV_VERIFY_V2_STAGE_PG_SQL,
    ALLOCATOR_EV_POST_VERIFY_STAGE_STALE_PG_SQL: aedl.ALLOCATOR_EV_POST_VERIFY_STAGE_STALE_PG_SQL,
    ALLOCATOR_EV_STRATEGY_LEARNING_RUN_PG_SQL: aedl.ALLOCATOR_EV_STRATEGY_LEARNING_RUN_PG_SQL,
    ALLOCATOR_EV_POST_PIPELINE_STAGE_PG_SQL: aedl.ALLOCATOR_EV_POST_PIPELINE_STAGE_PG_SQL,

    // expectedReturnComparison.ts
    EXPECTED_RETURN_COMPARISON_FORMAL_POINTER_PG_SQL: erc.EXPECTED_RETURN_COMPARISON_FORMAL_POINTER_PG_SQL,
    EXPECTED_RETURN_COMPARISON_L4_DEPENDENCY_PG_SQL: erc.EXPECTED_RETURN_COMPARISON_L4_DEPENDENCY_PG_SQL,

    // expectedReturnForwardGuard.ts
    EXPECTED_RETURN_FORWARD_GUARD_PG_SQL: erfg.EXPECTED_RETURN_FORWARD_GUARD_PG_SQL,

    // expectedReturnServingRegistry.ts
    EXPECTED_RETURN_OWNER_STATES_PG_SQL: ersr.EXPECTED_RETURN_OWNER_STATES_PG_SQL,
    EXPECTED_RETURN_POINTER_PROJECTIONS_PG_SQL: ersr.EXPECTED_RETURN_POINTER_PROJECTIONS_PG_SQL,
    EXPECTED_RETURN_POINTER_ARTIFACT_ID_PG_SQL: ersr.EXPECTED_RETURN_POINTER_ARTIFACT_ID_PG_SQL,
    EXPECTED_RETURN_COMMIT_RECEIPT_PG_SQL: ersr.EXPECTED_RETURN_COMMIT_RECEIPT_PG_SQL,
    EXPECTED_RETURN_VERIFY_CANDIDATE_PG_SQL: ersr.EXPECTED_RETURN_VERIFY_CANDIDATE_PG_SQL,
    EXPECTED_RETURN_PREVIOUS_POINTER_PG_SQL: ersr.EXPECTED_RETURN_PREVIOUS_POINTER_PG_SQL,
    EXPECTED_RETURN_UPSERT_PAYLOAD_PG_SQL: ersr.EXPECTED_RETURN_UPSERT_PAYLOAD_PG_SQL,
    EXPECTED_RETURN_ARCHIVE_PRIOR_REGISTRY_PG_SQL: ersr.EXPECTED_RETURN_ARCHIVE_PRIOR_REGISTRY_PG_SQL,
    EXPECTED_RETURN_PROMOTE_REGISTRY_PG_SQL: ersr.EXPECTED_RETURN_PROMOTE_REGISTRY_PG_SQL,
    EXPECTED_RETURN_UPSERT_CHAMPION_POINTER_PG_SQL: ersr.EXPECTED_RETURN_UPSERT_CHAMPION_POINTER_PG_SQL,
    EXPECTED_RETURN_UPSERT_OWNER_STATE_PG_SQL: ersr.EXPECTED_RETURN_UPSERT_OWNER_STATE_PG_SQL,
    EXPECTED_RETURN_RETIRE_OPEN_HISTORY_PG_SQL: ersr.EXPECTED_RETURN_RETIRE_OPEN_HISTORY_PG_SQL,
    EXPECTED_RETURN_INSERT_HISTORY_PG_SQL: ersr.EXPECTED_RETURN_INSERT_HISTORY_PG_SQL,
    EXPECTED_RETURN_LIFECYCLE_CANDIDATES_PG_SQL: ersr.EXPECTED_RETURN_LIFECYCLE_CANDIDATES_PG_SQL,
    EXPECTED_RETURN_OOF_BASE_MAX_DATES_PG_SQL: ersr.EXPECTED_RETURN_OOF_BASE_MAX_DATES_PG_SQL,
    EXPECTED_RETURN_OOF_SHADOW_COVERAGE_PG_SQL: ersr.EXPECTED_RETURN_OOF_SHADOW_COVERAGE_PG_SQL,
    EXPECTED_RETURN_RECENT_MARKET_SESSIONS_PG_SQL: ersr.EXPECTED_RETURN_RECENT_MARKET_SESSIONS_PG_SQL,

    // learningReleasedDateFloor.ts
    RAISE_LEARNING_RELEASED_DATE_FLOOR_PG_SQL: lrdf.RAISE_LEARNING_RELEASED_DATE_FLOOR_PG_SQL,
    RAISE_MARKET_RELEASED_DATE_FLOOR_PG_SQL: lrdf.RAISE_MARKET_RELEASED_DATE_FLOOR_PG_SQL,
    LOAD_LEARNING_RELEASED_DATE_FLOOR_PG_SQL: lrdf.LOAD_LEARNING_RELEASED_DATE_FLOOR_PG_SQL,
    LOAD_MARKET_RELEASED_DATE_FLOOR_PG_SQL: lrdf.LOAD_MARKET_RELEASED_DATE_FLOOR_PG_SQL,

    // legacyStrategyEvidenceMigration.ts
    LEGACY_STRATEGY_EVIDENCE_CANDIDATES_PG_SQL: lsem.LEGACY_STRATEGY_EVIDENCE_CANDIDATES_PG_SQL,
    LEGACY_STRATEGY_EVIDENCE_UPDATE_DECISION_PG_SQL: lsem.LEGACY_STRATEGY_EVIDENCE_UPDATE_DECISION_PG_SQL,
    LEGACY_STRATEGY_EVIDENCE_INSERT_CONTEXT_PG_SQL: lsem.LEGACY_STRATEGY_EVIDENCE_INSERT_CONTEXT_PG_SQL,

    // pipelineCandidateVersions.ts
    ACTIVE_ML_ENSEMBLE_VERSION_PG_SQL: pcv.ACTIVE_ML_ENSEMBLE_VERSION_PG_SQL,

    // postVerifyControllerEvidence.ts
    POST_VERIFY_CONTROLLER_REGISTRY_PG_SQL: pvce.POST_VERIFY_CONTROLLER_REGISTRY_PG_SQL,
    POST_VERIFY_CONTROLLER_HISTORY_BY_EVENT_PG_SQL: pvce.buildPostVerifyControllerHistoryPgSql(true),
    POST_VERIFY_CONTROLLER_HISTORY_BY_EFFECTIVE_AT_PG_SQL: pvce.buildPostVerifyControllerHistoryPgSql(false),
    POST_VERIFY_CONTROLLER_ENSEMBLE_PG_SQL: pvce.POST_VERIFY_CONTROLLER_ENSEMBLE_PG_SQL,

    // postVerifyLabelEvidence.ts
    POST_VERIFY_TABLE_PROOF_LABELS_V1_NO_CURSOR_PG_SQL: pvle.buildPostVerifyTableProofPgSql({
      table: 'price_horizon_labels_v1', columns: pvLabelCols, keys: ['stock_id','price_date'], whereD1: pvLabelWhere, hasCursor: false,
    }),
    POST_VERIFY_TABLE_PROOF_LABELS_V1_CURSOR_PG_SQL: pvle.buildPostVerifyTableProofPgSql({
      table: 'price_horizon_labels_v1', columns: pvLabelCols, keys: ['stock_id','price_date'], whereD1: pvLabelWhere, hasCursor: true,
    }),
    POST_VERIFY_TABLE_PROOF_STATUS_V1_PG_SQL: pvle.buildPostVerifyTableProofPgSql({
      table: 'price_horizon_projection_status', columns: pvStatusCols, keys: ['signal_date'], whereD1: pvStatusWhere, hasCursor: false,
    }),
    POST_VERIFY_TABLE_PROOF_HEADS_PG_SQL: pvle.buildPostVerifyTableProofPgSql({
      table: 'canonical_run_heads', columns: pvHeadsCols, keys: ['logical_run_key'], whereD1: pvHeadsWhere, hasCursor: false,
    }),
    POST_VERIFY_TABLE_COUNT_LABELS_V1_PG_SQL: pvle.buildPostVerifyTableCountPgSql('price_horizon_labels_v1', pvLabelWhere),
    POST_VERIFY_TABLE_COUNT_HEADS_PG_SQL: pvle.buildPostVerifyTableCountPgSql('canonical_run_heads', pvHeadsWhere),
    POST_VERIFY_LOAD_PROJECTION_RUN_PG_SQL: pvle.POST_VERIFY_LOAD_PROJECTION_RUN_PG_SQL,
    POST_VERIFY_LOAD_STAGE_PG_SQL: pvle.POST_VERIFY_LOAD_STAGE_PG_SQL,
    POST_VERIFY_GROUP_COUNT_V1_PG_SQL: pvle.buildPostVerifyGroupCountPgSql('price_horizon_labels_v1', ['price_date'], pvGroupV1Where),
    POST_VERIFY_GROUP_COUNT_V2_PG_SQL: pvle.buildPostVerifyGroupCountPgSql('price_horizon_labels_v2', ['price_date','horizon_days'], pvGroupV2Where),
    POST_VERIFY_REFERENCE_GROUPS_PG_SQL: pvle.buildPostVerifyReferenceGroupsPgSql(),
    POST_VERIFY_LABEL_GROUPS_PG_SQL: pvle.buildPostVerifyLabelGroupsPgSql(),
    POST_VERIFY_OUTCOME_GROUPS_PG_SQL: pvle.buildPostVerifyOutcomeGroupsPgSql(),

    // retentionS12ReplayReader.ts
    ARCHIVED_S12_REPLAY_MANIFESTS_NO_EXP_PG_SQL: rsrr.buildArchivedS12ReplayManifestsPgSql(false),
    ARCHIVED_S12_REPLAY_MANIFESTS_WITH_EXP_PG_SQL: rsrr.buildArchivedS12ReplayManifestsPgSql(true),
    ARCHIVED_S12_REPLAY_COMPACT_BATCH_PG_SQL: rsrr.ARCHIVED_S12_REPLAY_COMPACT_BATCH_PG_SQL,
    ARCHIVED_S12_REPLAY_COLD_IDENTITIES_PG_SQL: rsrr.ARCHIVED_S12_REPLAY_COLD_IDENTITIES_PG_SQL,
    ARCHIVED_S12_REPLAY_HOT_CONFLICT_PG_SQL: rsrr.ARCHIVED_S12_REPLAY_HOT_CONFLICT_PG_SQL,
    ARCHIVED_S12_REPLAY_RELEASE_PROOF_PG_SQL: rsrr.ARCHIVED_S12_REPLAY_RELEASE_PROOF_PG_SQL,
    ARCHIVED_S12_REPLAY_LEGACY_AUDIT_PG_SQL: rsrr.ARCHIVED_S12_REPLAY_LEGACY_AUDIT_PG_SQL,
    PROJECT_S12_REPLAY_CHUNK_CALIBRATION_PG_SQL: rsrr.buildProjectS12ReplayChunkPgSql(stc.S12_TW_CALIBRATION_HISTORY_ROWS_PG_SQL),

    // s12StructureSnapshots.ts
    PERSIST_S12_STRUCTURE_SNAPSHOT_PG_SQL: sss.PERSIST_S12_STRUCTURE_SNAPSHOT_PG_SQL,
    PERSIST_S12_UNAVAILABLE_STRUCTURE_SNAPSHOT_PG_SQL: sss.PERSIST_S12_UNAVAILABLE_STRUCTURE_SNAPSHOT_PG_SQL,

    // s12TwEquityCalibration.ts
    S12_TW_CALIBRATION_LIST_ACTIVE_PG_SQL: stc.buildListApprovedS12TwCalibrationArtifactsPgSql(false),
    S12_TW_CALIBRATION_LIST_ALL_PG_SQL: stc.buildListApprovedS12TwCalibrationArtifactsPgSql(true),
    S12_TW_CALIBRATION_HISTORY_GUARD_PG_SQL: stc.S12_TW_CALIBRATION_HISTORY_GUARD_PG_SQL,
    S12_TW_CALIBRATION_HISTORY_ROWS_PG_SQL: stc.S12_TW_CALIBRATION_HISTORY_ROWS_PG_SQL,
    S12_TW_CALIBRATION_LIFECYCLE_CENSORING_PG_SQL: stc.S12_TW_CALIBRATION_LIFECYCLE_CENSORING_PG_SQL,
    S12_TW_CALIBRATION_EVIDENCE_SNAPSHOT_MAX_ID_PG_SQL: stc.S12_TW_CALIBRATION_EVIDENCE_SNAPSHOT_MAX_ID_PG_SQL,
    S12_TW_CALIBRATION_EVIDENCE_PAGE_PG_SQL: stc.S12_TW_CALIBRATION_EVIDENCE_PAGE_PG_SQL,
    S12_TW_CALIBRATION_DELETE_RUN_ARTIFACTS_PG_SQL: stc.S12_TW_CALIBRATION_DELETE_RUN_ARTIFACTS_PG_SQL,
    S12_TW_CALIBRATION_SUPERSEDE_ARTIFACTS_PG_SQL: stc.S12_TW_CALIBRATION_SUPERSEDE_ARTIFACTS_PG_SQL,
    S12_TW_CALIBRATION_UPSERT_ARTIFACT_PG_SQL: stc.S12_TW_CALIBRATION_UPSERT_ARTIFACT_PG_SQL,
    S12_TW_CALIBRATION_UPSERT_RUN_PG_SQL: stc.S12_TW_CALIBRATION_UPSERT_RUN_PG_SQL,
    S12_TW_CALIBRATION_VERIFY_PG_SCHEMA_SQL: stc.S12_TW_CALIBRATION_VERIFY_PG_SCHEMA_SQL,

    // screenerEvidenceResolver.ts
    SCREENER_EVIDENCE_DATASET_SNAPSHOT_MANIFEST_PG_SQL: ser.SCREENER_EVIDENCE_DATASET_SNAPSHOT_MANIFEST_PG_SQL,

    // strategyLearningCutoverContinuity.ts
    CUTOVER_CONTINUITY_CANONICAL_HEADS_PG_SQL: slcc.CUTOVER_CONTINUITY_CANONICAL_HEADS_PG_SQL,
    CUTOVER_CONTINUITY_LEGACY_ROUTE_ROWS_PG_SQL: slcc.CUTOVER_CONTINUITY_LEGACY_ROUTE_ROWS_PG_SQL,
    CUTOVER_CONTINUITY_TARGET_ROUTE_ROWS_PG_SQL: slcc.CUTOVER_CONTINUITY_TARGET_ROUTE_ROWS_PG_SQL,
    CUTOVER_CONTINUITY_REPAIR_ROUTE_ROW_PG_SQL: slcc.CUTOVER_CONTINUITY_REPAIR_ROUTE_ROW_PG_SQL,

    // strategyRouteBackfillEligibility.ts
    STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_AUDIT_PG_SQL: srbe.buildStrategyRouteBackfillEligibilityAuditPgSql(),
    STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_MARK_SUPERSEDED_PG_SQL: srbe.STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_MARK_SUPERSEDED_PG_SQL,
    STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_UPSERT_PG_SQL: srbe.STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_UPSERT_PG_SQL,

    // modelRoster.ts
    MODEL_ROSTER_POINTER_PG_SQL: mr.MODEL_ROSTER_POINTER_PG_SQL,
    MODEL_ROSTER_RUNS_PG_SQL: mr.MODEL_ROSTER_RUNS_PG_SQL,
    MODEL_ROSTER_SELECTION_PG_SQL: mr.MODEL_ROSTER_SELECTION_PG_SQL,
    MODEL_ROSTER_CHAMPIONS_2_PG_SQL: mr.buildModelRosterChampionsPgSql(2),
    MODEL_ROSTER_GATES_2_PG_SQL: mr.buildModelRosterGatesPgSql(2),
  },
  locks: {
    learning_released_floor: {
      timeout: lrdf.LEARNING_RELEASED_FLOOR_LOCK_TIMEOUT_PG_SQL,
      advisory: lrdf.LEARNING_RELEASED_FLOOR_LOCK_PG_SQL,
      guard_share: lrdf.LEARNING_RELEASED_FLOOR_GUARD_SHARE_PG_SQL,
    },
    market_released_floor: {
      timeout: lrdf.LEARNING_RELEASED_FLOOR_LOCK_TIMEOUT_PG_SQL,
      advisory: lrdf.MARKET_RELEASED_FLOOR_LOCK_PG_SQL,
      guard_share: lrdf.MARKET_RELEASED_FLOOR_GUARD_SHARE_PG_SQL,
    },
    legacy_strategy_evidence: {
      timeout: lsem.LEGACY_STRATEGY_EVIDENCE_LOCK_TIMEOUT_PG_SQL,
      advisory: lsem.LEGACY_STRATEGY_EVIDENCE_LOCK_GRID_REPAIR_PG_SQL,
      row_lock: lsem.LEGACY_STRATEGY_EVIDENCE_ROW_LOCK_DECISION_PG_SQL,
    },
    expected_return_serving: {
      timeout: ersr.EXPECTED_RETURN_SERVING_LOCK_TIMEOUT_PG_SQL,
      advisory: ersr.EXPECTED_RETURN_SERVING_LOCK_OWNER_PG_SQL,
      active8_bundle_advisory: ersr.EXPECTED_RETURN_SERVING_LOCK_ACTIVE8_BUNDLE_PG_SQL,
      journal_advisory: ersr.EXPECTED_RETURN_SERVING_LOCK_JOURNAL_PG_SQL,
      active8_pointer_share: ersr.EXPECTED_RETURN_SERVING_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
      champion_pointers_share: ersr.EXPECTED_RETURN_SERVING_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL,
      row_lock_registry: ersr.EXPECTED_RETURN_SERVING_ROW_LOCK_REGISTRY_PG_SQL,
      row_lock_history: ersr.EXPECTED_RETURN_SERVING_ROW_LOCK_HISTORY_PG_SQL,
    },
    allocator_ev_lifecycle: {
      timeout: aedl.ALLOCATOR_EV_LIFECYCLE_LOCK_TIMEOUT_PG_SQL,
      advisory: aedl.ALLOCATOR_EV_LIFECYCLE_LOCK_DATE_PG_SQL,
      guard_share: aedl.ALLOCATOR_EV_LIFECYCLE_GUARD_AUTHORITY_SHARE_PG_SQL,
      row_lock: aedl.ALLOCATOR_EV_LIFECYCLE_ROW_LOCK_PG_SQL,
    },
    strategy_route_backfill_eligibility: {
      timeout: srbe.STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_LOCK_TIMEOUT_PG_SQL,
      advisory: srbe.STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_LOCK_PG_SQL,
      row_lock: srbe.STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_ROW_LOCK_PG_SQL,
    },
    strategy_learning_cutover_continuity: {
      timeout: slcc.CUTOVER_CONTINUITY_LOCK_TIMEOUT_PG_SQL,
      advisory: slcc.CUTOVER_CONTINUITY_LOCK_SELECTION_RUN_PG_SQL,
      row_lock: slcc.CUTOVER_CONTINUITY_ROW_LOCK_SNAPSHOT_PG_SQL,
    },
    s12_tw_calibration: {
      timeout: stc.S12_TW_CALIBRATION_LOCK_TIMEOUT_PG_SQL,
      advisory: stc.S12_TW_CALIBRATION_LOCK_PG_SQL,
      row_lock_run: stc.S12_TW_CALIBRATION_ROW_LOCK_RUN_PG_SQL,
      row_lock_supersede: stc.S12_TW_CALIBRATION_ROW_LOCK_SUPERSEDE_PG_SQL,
    },
  },
};

process.stdout.write(JSON.stringify(out));
"""


def _load_real_ts_exports(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    key = str(repo_root.resolve())
    if key in _TS_LOADER_CACHE:
        return _TS_LOADER_CACHE[key]
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("node_binary_required_for_b6_ts_extraction")
    import os

    env = {**os.environ, "B6_REPO_ROOT": str(repo_root.resolve())}
    proc = subprocess.run(
        [node_bin, "--no-warnings", "--experimental-transform-types", "--input-type=module", "-"],
        input=_NODE_TS_DRIVER,
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"node_ts_loader_failed (rc={proc.returncode}): {proc.stderr[:800]}")
    data = json.loads(proc.stdout)
    _TS_LOADER_CACHE[key] = data
    return data


def _substitute_d1_template(raw_sql: str, replacements: dict[str, str]) -> str:
    out = raw_sql
    for needle, val in replacements.items():
        if needle not in out:
            raise ValueError(f"d1_template_marker_missing:{needle!r} in {raw_sql[:160]!r}")
        out = out.replace(needle, val)
    return out.strip()


def _oof_d1_cost_expr(cols: tuple[str, ...]) -> str:
    return "+".join(
        f'(length(CAST(json_quote("{c}") AS BLOB))+{len(c.encode())+6})' for c in cols
    )


# D1 fragments that production assembles at run time (`where.append`, `${options.where}`, ...). The catalog has to
# spell them out, so every occurrence in the D1 part of the source is compared on every load: changing, adding or
# removing one fails the load instead of testing an outdated D1 sentence. When it fails, update the matching
# `d1_replacements` below first, then this table.
B6_D1_RUNTIME_SOURCES: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("ml-controller/routers/optuna.py", "\\bwhere(?:\\.append\\(| = )(.*)", (
        "[\"sample_eligible = 1\", \"trade_pnl_r IS NOT NULL\"]",
        "\"trade_date >= ?\")",
        "\"trade_date >= date('now', '-180 days')\")",
        "\"trade_date <= ?\")",
    )),
    ("ml-controller/routers/optuna.py", "\\blimit_clause = (.*)", (
        "\"\"",
        "\"WHERE rn <= ?\"",
    )),
    ("ml-controller/services/dataset_snapshots.py", "\\bwhere(?:\\.append\\(| = )(.*)", (
        "[\"kind = ?\", \"access_tier = ?\", \"status = 'ready'\"]",
        "\"business_date = ?\")",
        "\"business_date <= ?\")",
        "\"(market_segment = ? OR market_segment IS NULL)\")",
        "'datetime(created_at) < datetime(?)')",
        "\"json_extract(CASE WHEN json_valid(metadata_json) THEN metadata_json ELSE '{}' END, ?) IS NOT NULL\")",
    )),
    ("ml-controller/services/oof_storage_archive.py", "\\bcost=(.*)", (
        "'+'.join(f'(length(CAST(json_quote({name}) AS BLOB))+{len(name.encode())+4})' for name in names)",
    )),
    ("ml-controller/services/paired_nav_opb_candidate.py", "\\bwhere = (.*)", (
        "\"model_name='opb_arm_prior' AND state NOT IN ('archived','rejected')\"",
    )),
    ("ml-controller/services/verify_service.py", "(?s)\\bcursor_sql = (\"\"\".*?\"\"\"|\"\")", (
        "\"\"",
        "\"\"\" AND ( p.prediction_date > ? OR (p.prediction_date = ? AND COALESCE(p.generated_at, '') > ?) OR (p.prediction_date = ? AND COALESCE(p.generated_at, '') = ? AND p.id > ?) ) \"\"\"",
    )),
    ("ml-controller/services/verify_service.py", "(?s)\\bwhere_base = (\\(.*?\\n +\\)|\"[^\"\\n]*\")", (
        "( \"stock_id=? AND model_name=? AND direction_correct IN (0,1) \" \"AND generated_at >= ?\" )",
        "\"stock_id=? AND model_name=? AND direction_correct IN (0,1)\"",
        "( \"stock_id=? AND model_name=? AND trade_pnl_pct IS NOT NULL \" \"AND generated_at >= ?\" )",
        "( \"stock_id=? AND model_name=? AND trade_pnl_pct IS NOT NULL\" )",
    )),
    ("worker/src/lib/allocatorEvDailyLifecycle.ts", "(?s)const authoritySql = (.*?)\\n  const ", (
        "authority && !splitAuthorityDb ? `EXISTS ( SELECT 1 FROM pipeline_stage_runs authority WHERE authority.business_date=? AND authority.stage=? AND authority.canonical_run_id=? AND (? IS NULL OR ( authority.status='running' AND authority.lease_owner=? AND authority.lease_expires_at >= CURRENT_TIMESTAMP )) )` : '1=1'",
    )),
    ("worker/src/lib/postVerifyLabelEvidence.ts", "(?s)const (?:LABEL_COLUMNS|PAGE_SIZE|RUN_SCOPE) = (.*?)\\n(?=const|function)", (
        "4096",
        "['stock_id','price_date','entry_date','entry_raw_open','entry_adjustment_factor', 'exit_date','exit_raw_close','exit_adjustment_factor','outcome_known_date','source','projection_version','materialized_at']",
        "'run_id=? AND start_date=? AND end_date=? AND outcome_as_of_date=?'",
    )),
    ("worker/src/lib/postVerifyLabelEvidence.ts", "const seek = (.*)", (
        "cursor ? `${options.keys[0]}>=? AND (${options.keys.join(',')}) > (${options.keys.map(()=>'?').join(',')}) AND ` : ''",
    )),
    ("worker/src/lib/postVerifyLabelEvidence.ts", "\\bwhere: ?([`'\\\"$].*?),\\s*(?:binds|$)", (
        "'horizon_days=? AND outcome_known_date>? AND outcome_known_date<=? AND price_date=?'",
        "'horizon_days=? AND price_date=?'",
        "'signal_date=? AND +horizon_days=?'",
        "'signal_date=?'",
        "'price_date=?'",
        "`${options.where} AND ${key.where}`",
        "'signal_date>=? AND signal_date<=? AND source=? AND projection_version=? AND exit_date<=?'",
        "'signal_date>=? AND signal_date<=? AND source=? AND projection_version=?'",
        "`price_date>=? AND price_date<=? AND source=? AND projection_version=? AND ${v===2&&!rejection?'outcome_known_date':'exit_date'}<=?`",
        "''",
        "'horizon_days IN (3,5,10) AND '",
        "'horizon_days IN (3,5,10) AND outcome_known_date>? AND '",
        "\"logical_run_key LIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key,10,10)>=? AND substr(logical_run_key,10,10)<=?\"",
        "'price_date>=? AND price_date<=? AND projection_version=?'",
        "'signal_date>=? AND signal_date<=? AND outcome_known_date<=? AND label_schema_version=?'",
    )),
    ("worker/src/lib/postVerifyLabelEvidence.ts", "(?s)const (?:groupBy|indexed|referenceWhere|mature) ?= ?(.*?)\\n +(?=const|tables)", (
        "v===1?['price_date']:['price_date','horizon_days']",
        "v===1?{where:'',binds:[] as unknown[]}:rejection?{where:'horizon_days IN (3,5,10) AND ',binds:[]} :{where:'horizon_days IN (3,5,10) AND outcome_known_date>? AND ',binds:[startDate]}",
        "referenceScope('')",
        "`l.outcome_known_date<=? AND l.entry_raw_open>0 AND l.entry_adjustment_factor>0 AND l.exit_raw_close>0 AND l.exit_adjustment_factor>0`",
    )),
    ("worker/src/lib/postVerifyLabelEvidence.ts", "(?s)const referenceScope=(.*?)\\n +const", (
        "(alias:string)=>`${alias}signal_date>=? AND ${alias}signal_date<=? AND ${alias}hard_gate_passed=1` +` AND ${alias}feature_contract_version IN (${versions.map(()=>'?').join(',')})`",
    )),
    ("worker/src/lib/retentionS12ReplayReader.ts", "(?s)const cte = (.*?)\\n  const ", (
        "`WITH retained_replay AS (SELECT ${COLUMNS.map(c => `json_extract(j.value,'$.${c}') AS ${c}`).join(',')} FROM json_each(?) j) `",
    )),
)


def audit_b6_d1_runtime_sources(repo_root: Path = REPO_ROOT) -> list[str]:
    errs: list[str] = []
    for rel, pattern, expected in B6_D1_RUNTIME_SOURCES:
        d1_part = (repo_root / rel).read_text(encoding="utf-8-sig").split("Card #954", 1)[0]
        found = tuple(re.sub(r"\s+", " ", hit).strip() for hit in re.findall(pattern, d1_part))
        if found != expected:
            errs.append(f"{rel}: source={list(found)} catalog={list(expected)}")
    return errs


def load_all_b6_dual_sql(repo_root: Path = REPO_ROOT) -> list[B6DualSql]:
    """Load ALL 146 pending inventory statements for Batch `954-b6`."""
    source_errs = audit_b6_d1_runtime_sources(repo_root)
    if source_errs:
        raise RuntimeError(f"D1 run-time SQL changed in production source: {source_errs}")
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    inv_by_file: dict[str, dict[str, dict[str, Any]]] = {}
    for rel in B6_ALL_FILES:
        m, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        inv_by_file[rel] = m

    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in B6_PY_FILES}
    ts_bundle = _load_real_ts_exports(repo_root)
    ts_sql = ts_bundle["sql"]
    frags = ts_bundle["fragments"]

    items: list[B6DualSql] = []

    def add(
        rel: str,
        key: str,
        pg_sql: str,
        pg_symbol: str,
        *,
        d1_replacements: dict[str, str] | None = None,
        d1_override: str | None = None,
        system_meta: bool = False,
        domains: tuple[str, ...] = (),
    ) -> None:
        meta = inv_by_file[rel].get(key)
        if meta is None:
            raise KeyError(f"inventory_statement_key_missing:{rel}:{key}")
        raw = meta["raw_sql"]
        if d1_override is not None:
            d1_sql = d1_override
        elif d1_replacements:
            d1_sql = _substitute_d1_template(raw, d1_replacements)
        else:
            d1_sql = raw.strip()
        items.append(
            B6DualSql(
                statement_key=key,
                domain=meta["domain"],
                file=rel,
                function=meta["function"],
                direction=meta["direction"],
                verb=meta["verb"],
                tables=tuple(meta["tables"]),
                d1_sql=d1_sql,
                pg_sql=pg_sql.strip(),
                pg_symbol=pg_symbol,
                variant="primary",
                system_meta=system_meta,
                domains=domains,
            )
        )

    # 1. ml-controller/routers/optuna.py (7 stmts)
    f = "ml-controller/routers/optuna.py"
    p = py_exports[f]
    add(f, "market:read:fd15b247cc8722bf", p["build_optuna_price_rows_pg_sql"](2, limit_per_stock=True), "build_optuna_price_rows_pg_sql",
        d1_replacements={"{placeholders}": "?,?", "{limit_clause}": "WHERE rn <= ?"})
    add(f, "paper:read:ef1212c6ab8a2eec", p["OPTUNA_PAPER_ORDERS_PG_SQL"], "OPTUNA_PAPER_ORDERS_PG_SQL")
    add(f, "learning:read:20f8486a12486472", p["OPTUNA_PREDICTIONS_PG_SQL"], "OPTUNA_PREDICTIONS_PG_SQL")
    add(f, "paper:read:5fc5ae2f0223ac52", p["OPTUNA_DAILY_PNL_PG_SQL"], "OPTUNA_DAILY_PNL_PG_SQL")
    add(f, "core:read:ba33bd7e092f98b3", p["OPTUNA_TWII_HISTORY_PG_SQL"], "OPTUNA_TWII_HISTORY_PG_SQL")
    add(f, "learning:read:1fe5c958f9cb3d1d", p["OPTUNA_CONFORMAL_PREDICTIONS_PG_SQL"], "OPTUNA_CONFORMAL_PREDICTIONS_PG_SQL")
    add(f, "learning:read:a717de750dfb1630", p["build_optuna_s12_smcvwap_tw_pg_sql"](), "build_optuna_s12_smcvwap_tw_pg_sql",
        d1_replacements={"{EXPR}": "sample_eligible = 1 AND trade_pnl_r IS NOT NULL AND trade_date >= date('now', '-180 days')"})

    # 2. ml-controller/services/active8_ensemble_repository.py (4 stmts)
    f = "ml-controller/services/active8_ensemble_repository.py"
    p = py_exports[f]
    add(f, "learning:write:33995ae46b6921b9", p["ACTIVE8_VALIDATION_ATTEMPT_INSERT_PG_SQL"], "ACTIVE8_VALIDATION_ATTEMPT_INSERT_PG_SQL")
    add(f, "learning:read:926214f7fee3ddfa", p["ACTIVE8_VALIDATION_ATTEMPT_READ_PG_SQL"], "ACTIVE8_VALIDATION_ATTEMPT_READ_PG_SQL")
    add(f, "learning:write:019fa239c4ead829", p["ACTIVE8_ENSEMBLE_CANDIDATE_INSERT_PG_SQL"], "ACTIVE8_ENSEMBLE_CANDIDATE_INSERT_PG_SQL")
    add(f, "learning:read:66a5232d5d543fb0", p["ACTIVE8_ENSEMBLE_CANDIDATE_READ_PG_SQL"], "ACTIVE8_ENSEMBLE_CANDIDATE_READ_PG_SQL")

    # 3. ml-controller/services/allocator_forecast_archive.py (1 stmt)
    f = "ml-controller/services/allocator_forecast_archive.py"
    p = py_exports[f]
    add(f, "learning:read:600a1059701549ab", p["RECONCILE_ALLOCATOR_FORECAST_RUNS_PG_SQL"], "RECONCILE_ALLOCATOR_FORECAST_RUNS_PG_SQL")

    # 4. ml-controller/services/dataset_snapshots.py (2 stmts)
    f = "ml-controller/services/dataset_snapshots.py"
    p = py_exports[f]
    add(f, "learning:read:a6fc1c21c07de34e",
        p["build_latest_dataset_snapshot_pg_sql"](has_as_of_business_date=True, has_market_segment=True, has_available_before=True, required_component_count=1),
        "build_latest_dataset_snapshot_pg_sql",
        d1_replacements={"{EXPR}": "kind = ? AND access_tier = ? AND status = 'ready' AND business_date <= ? AND (market_segment = ? OR market_segment IS NULL) AND datetime(created_at) < datetime(?) AND json_extract(CASE WHEN json_valid(metadata_json) THEN metadata_json ELSE '{}' END, ?) IS NOT NULL"})
    add(f, "learning:write:a7b7de390f6d135e", p["UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL"], "UPSERT_DATASET_SNAPSHOT_MANIFEST_PG_SQL")

    # 5. ml-controller/services/expected_return_calibration.py (1 stmt)
    f = "ml-controller/services/expected_return_calibration.py"
    p = py_exports[f]
    add(f, "learning:read:01fa02bb887bcb2c", p["LOAD_EXPECTED_RETURN_CALIBRATION_PG_SQL"], "LOAD_EXPECTED_RETURN_CALIBRATION_PG_SQL")

    # 6. ml-controller/services/oof_storage_archive.py (10 stmts)
    f = "ml-controller/services/oof_storage_archive.py"
    p = py_exports[f]
    oof_cols = p["_OOF_STORAGE_PG_TABLE_COLUMNS"]["l4_oof_predictions"]
    add(f, "system_meta:read:ffee0b49ca0f091f", p["OOF_STORAGE_TABLE_DDL_PG_SQL"], "OOF_STORAGE_TABLE_DDL_PG_SQL", system_meta=True, domains=("learning",))
    add(f, "system_meta:read:466d837c6b5f352e", p["OOF_STORAGE_TABLE_COLUMNS_PG_SQL"], "OOF_STORAGE_TABLE_COLUMNS_PG_SQL", system_meta=True, domains=("learning",))
    add(f, "learning:read:91a2e003fdfaf758", p["build_oof_storage_chunk_select_pg_sql"]("l4_oof_predictions"), "build_oof_storage_chunk_select_pg_sql",
        d1_replacements={"{table}": "l4_oof_predictions", "{day}": "prediction_date", "{cost}": _oof_d1_cost_expr(oof_cols)})
    add(f, "learning:read:5ecf216e445c217d", p["build_oof_storage_pending_check_pg_sql"]("l4_oof_predictions"), "build_oof_storage_pending_check_pg_sql",
        d1_replacements={"{table}": "l4_oof_predictions", "{day}": "prediction_date"})
    add(f, "learning:read:5bb1d260e397a5b3", p["build_oof_storage_fresh_readback_pg_sql"]("l4_oof_predictions"), "build_oof_storage_fresh_readback_pg_sql",
        d1_replacements={"{table}": "l4_oof_predictions"})
    add(f, "learning:read:1860cf2f13550348", p["build_oof_storage_pending_check_pg_sql"]("l4_oof_predictions"), "build_oof_storage_pending_check_pg_sql",
        d1_replacements={"{table}": "l4_oof_predictions", "{day}": "prediction_date"})
    add(f, "ops:read:604e88b6b6d939f9", p["OOF_STORAGE_POLICY_READ_PG_SQL"], "OOF_STORAGE_POLICY_READ_PG_SQL")
    add(f, "ops:write:31f642422d0c7b01", p["OOF_STORAGE_RUN_INSERT_PG_SQL"], "OOF_STORAGE_RUN_INSERT_PG_SQL")
    add(f, "ops:write:d7b48a042b4a9a6b", p["OOF_STORAGE_RUN_ITEM_INSERT_PG_SQL"], "OOF_STORAGE_RUN_ITEM_INSERT_PG_SQL")
    add(f, "ops:read:6694d00ae6ebbc45", p["OOF_STORAGE_RUN_ITEM_READ_PG_SQL"], "OOF_STORAGE_RUN_ITEM_READ_PG_SQL")

    # 7. ml-controller/services/paired_nav_journal_frontier.py (1 stmt)
    f = "ml-controller/services/paired_nav_journal_frontier.py"
    p = py_exports[f]
    add(f, "learning:read:2f11999bac4a0bd5", p["JOURNAL_FRONTIER_GUARD_PG_SQL"], "JOURNAL_FRONTIER_GUARD_PG_SQL")

    # 8. ml-controller/services/paired_nav_opb_candidate.py (2 stmts)
    f = "ml-controller/services/paired_nav_opb_candidate.py"
    p = py_exports[f]
    opb_where = "model_name='opb_arm_prior' AND state NOT IN ('archived','rejected')"
    add(f, "learning:read:5c4df8d133f6274c", p["SELECT_OPB_CANDIDATES_PAGE_PG_SQL"], "SELECT_OPB_CANDIDATES_PAGE_PG_SQL",
        d1_replacements={"{EXPR}": opb_where})
    add(f, "learning:read:fd0a8ae165e1b52a", p["SELECT_OPB_CANDIDATES_COUNT_PG_SQL"], "SELECT_OPB_CANDIDATES_COUNT_PG_SQL",
        d1_replacements={"{EXPR}": opb_where})

    # 9. ml-controller/services/r33_roster_selection.py (1 stmt)
    f = "ml-controller/services/r33_roster_selection.py"
    p = py_exports[f]
    add(f, "learning:read:7851e5f23da6ce80", p["R33_SERVING_SNAPSHOT_PG_SQL"], "R33_SERVING_SNAPSHOT_PG_SQL")

    # 10. ml-controller/services/verify_service.py (20 stmts)
    f = "ml-controller/services/verify_service.py"
    p = py_exports[f]
    acc_where_all = "stock_id=? AND model_name=? AND direction_correct IN (0,1)"
    tp_where_all = "stock_id=? AND model_name=? AND trade_pnl_pct IS NOT NULL"
    add(f, "core:read:0e20e1e1622dfc59", p["build_verify_stock_metadata_pg_sql"](2), "build_verify_stock_metadata_pg_sql",
        d1_replacements={"{placeholders}": "?,?"})
    add(f, "market:read:8d5c1d4c99bc305d", p["VERIFY_LATEST_PRICE_DATE_PG_SQL"], "VERIFY_LATEST_PRICE_DATE_PG_SQL")
    add(f, "market:read:b0686912faa4ff65", p["VERIFY_MATURE_PREDICTION_DATE_PG_SQL"], "VERIFY_MATURE_PREDICTION_DATE_PG_SQL")
    add(f, "learning:read:f59a7f4013546bed", p["build_verify_load_pending_predictions_pg_sql"](has_cursor=False), "build_verify_load_pending_predictions_pg_sql",
        d1_replacements={"{cursor_sql}": ""})
    add(f, "learning:read:d7281cd94916cc62", p["VERIFY_LOAD_PREDICTIONS_REPAIR_PG_SQL"], "VERIFY_LOAD_PREDICTIONS_REPAIR_PG_SQL")
    add(f, "core:read:c6bf59994b4f94c9", p["MARKET_RISK_ASOF_PG_SQL"], "MARKET_RISK_ASOF_PG_SQL")
    add(f, "market:read:c70d0b0ad6887423", p["VERIFY_LOAD_BARS_FOR_PREDICTION_PG_SQL"], "VERIFY_LOAD_BARS_FOR_PREDICTION_PG_SQL")
    add(f, "market:read:977a9cce1e6afedc", p["build_verify_load_bars_for_predictions_pg_sql"](2), "build_verify_load_bars_for_predictions_pg_sql",
        d1_replacements={"{placeholders}": "?,?"})
    add(f, "learning:write:9ccc3398fb887fa6", p["VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL"], "VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL")
    add(f, "learning:read:e80f22cfdd6866fd", p["VERIFY_MODEL_ACCURACY_GROUPS_PG_SQL"], "VERIFY_MODEL_ACCURACY_GROUPS_PG_SQL")
    add(f, "learning:read:7cbd55f9c14fe89e", p["build_verify_accuracy_overall_pg_sql"](has_since=False), "build_verify_accuracy_overall_pg_sql",
        d1_replacements={"{where_base}": acc_where_all})
    add(f, "learning:read:282086082f97a5f3", p["build_verify_accuracy_low_risk_pg_sql"](has_since=False), "build_verify_accuracy_low_risk_pg_sql",
        d1_replacements={"{where_base}": acc_where_all})
    add(f, "learning:read:144ac8dd7c067e43", p["build_verify_accuracy_high_risk_pg_sql"](has_since=False), "build_verify_accuracy_high_risk_pg_sql",
        d1_replacements={"{where_base}": acc_where_all})
    add(f, "learning:read:e783df4e4c008a65", p["build_verify_accuracy_avg_win_pg_sql"](has_since=False), "build_verify_accuracy_avg_win_pg_sql",
        d1_replacements={"{where_base}": acc_where_all})
    add(f, "learning:read:14bbcf0d817137d3", p["build_verify_accuracy_avg_loss_pg_sql"](has_since=False), "build_verify_accuracy_avg_loss_pg_sql",
        d1_replacements={"{where_base}": acc_where_all})
    add(f, "learning:read:b1629d75868de140", p["build_verify_accuracy_trade_stats_pg_sql"](has_since=False), "build_verify_accuracy_trade_stats_pg_sql",
        d1_replacements={"{where_base}": acc_where_all})
    add(f, "learning:write:2f502b2f08e6b5dc", p["VERIFY_WRITE_MODEL_ACCURACY_PG_SQL"], "VERIFY_WRITE_MODEL_ACCURACY_PG_SQL")
    add(f, "learning:read:60c9469522d064e3", p["VERIFY_TRADE_PERF_GROUPS_PG_SQL"], "VERIFY_TRADE_PERF_GROUPS_PG_SQL")
    add(f, "learning:read:b2b6d4c12748a90c", p["build_verify_trade_perf_stats_pg_sql"](has_since=False), "build_verify_trade_perf_stats_pg_sql",
        d1_replacements={"{where_base}": tp_where_all})
    add(f, "learning:write:288a5be4a2d90bc9", p["VERIFY_WRITE_TRADE_PERFORMANCE_PG_SQL"], "VERIFY_WRITE_TRADE_PERFORMANCE_PG_SQL")

    # 11. ml-service/app/serving_resolver.py (1 stmt)
    f = "ml-service/app/serving_resolver.py"
    p = py_exports[f]
    add(f, "learning:read:8643753449286c38", p["build_serving_resolver_champion_pool_pg_sql"](2), "build_serving_resolver_champion_pool_pg_sql",
        d1_replacements={"{placeholders}": "?, ?"})

    # 12. worker/src/lib/allocatorEvDailyLifecycle.ts (25 stmts)
    f = "worker/src/lib/allocatorEvDailyLifecycle.ts"
    add(f, "learning:read:c6e69961d879ba2e", ts_sql["ALLOCATOR_EV_ACTIVE8_POINTER_AUTHORITY_PG_SQL"], "ALLOCATOR_EV_ACTIVE8_POINTER_AUTHORITY_PG_SQL")
    add(f, "core:read:13c9d03491f6ca19", ts_sql["ALLOCATOR_EV_DAILY_RECOMMENDATIONS_AUTHORITY_PG_SQL"], "ALLOCATOR_EV_DAILY_RECOMMENDATIONS_AUTHORITY_PG_SQL")
    add(f, "learning:read:2dca37cc4c1f07a6", ts_sql["ALLOCATOR_EV_MATURITY_SNAPSHOT_COVERAGE_PG_SQL"], "ALLOCATOR_EV_MATURITY_SNAPSHOT_COVERAGE_PG_SQL")
    add(f, "learning:read:28b3616810f6bc8f", ts_sql["ALLOCATOR_EV_MATURITY_INDEXED_OOF_PG_SQL"], "ALLOCATOR_EV_MATURITY_INDEXED_OOF_PG_SQL")
    add(f, "learning:read:0e586e47da99d902", ts_sql["ALLOCATOR_EV_MATURITY_SHADOW_OOF_PG_SQL"], "ALLOCATOR_EV_MATURITY_SHADOW_OOF_PG_SQL")
    add(f, "learning:read:83284c9b10328754", ts_sql["ALLOCATOR_EV_READ_LIFECYCLE_PG_SQL"], "ALLOCATOR_EV_READ_LIFECYCLE_PG_SQL")
    add(f, "ops:read:4afe4fef033885c9", ts_sql["ALLOCATOR_EV_STAGE_AUTHORITY_CHECK_PG_SQL"], "ALLOCATOR_EV_STAGE_AUTHORITY_CHECK_PG_SQL")
    add(f, "learning:write:4bf4ac9cffe9af58", ts_sql["ALLOCATOR_EV_RECORD_NO_AUTH_PG_SQL"], "buildAllocatorEvLifecycleRecordPgSql",
        d1_replacements={"${authoritySql}": "1=1"})
    add(f, "ops:read:b4457b109cb4bb75", ts_sql["ALLOCATOR_EV_CANONICAL_RUN_HEAD_PG_SQL"], "ALLOCATOR_EV_CANONICAL_RUN_HEAD_PG_SQL")
    add(f, "learning:read:6c0130fd7b5595f8", ts_sql["ALLOCATOR_EV_SCORE_V2_REFERENCES_PG_SQL"], "ALLOCATOR_EV_SCORE_V2_REFERENCES_PG_SQL")
    add(f, "learning:read:2e98e944f9d58a7d", ts_sql["ALLOCATOR_EV_LATEST_SNAPSHOT_RUN_PG_SQL"], "ALLOCATOR_EV_LATEST_SNAPSHOT_RUN_PG_SQL")
    add(f, "learning:read:cdd7d6b58c8a3cf3", ts_sql["ALLOCATOR_EV_SNAPSHOT_ACTUAL_COUNT_PG_SQL"], "ALLOCATOR_EV_SNAPSHOT_ACTUAL_COUNT_PG_SQL")
    add(f, "core:read:26785ede6913af49", ts_sql["ALLOCATOR_EV_RECOMMENDATIONS_WITH_STOCKS_PG_SQL"], "ALLOCATOR_EV_RECOMMENDATIONS_WITH_STOCKS_PG_SQL")
    add(f, "learning:read:fdda09e89954836e", ts_sql["ALLOCATOR_EV_CAUSAL_PREDICTION_STOCKS_PG_SQL"], "ALLOCATOR_EV_CAUSAL_PREDICTION_STOCKS_PG_SQL")
    add(f, "ops:read:210cd857f05cb9a4", ts_sql["ALLOCATOR_EV_POST_PIPELINE_GAP_CANDIDATES_PG_SQL"], "ALLOCATOR_EV_POST_PIPELINE_GAP_CANDIDATES_PG_SQL")
    add(f, "learning:read:ad3e257a67ceb518", ts_sql["ALLOCATOR_EV_LIFECYCLE_LOOKUP_2_PG_SQL"], "buildAllocatorEvLifecycleLookupByDatesPgSql",
        d1_replacements={"${chunk.map(() => '?').join(',')}": "?,?"})
    add(f, "ops:read:8717dcc5c52f6a78", ts_sql["ALLOCATOR_EV_WINDOW_PIPELINE_SUCCESS_PG_SQL"], "ALLOCATOR_EV_WINDOW_PIPELINE_SUCCESS_PG_SQL")
    add(f, "ops:read:2bbe8e255f691ce1", ts_sql["ALLOCATOR_EV_WINDOW_POST_PIPELINE_WAITING_PG_SQL"], "ALLOCATOR_EV_WINDOW_POST_PIPELINE_WAITING_PG_SQL")
    add(f, "learning:read:56225b3dfc5e06a4", ts_sql["ALLOCATOR_EV_WINDOW_LIFECYCLE_STATES_PG_SQL"], "ALLOCATOR_EV_WINDOW_LIFECYCLE_STATES_PG_SQL")
    add(f, "learning:read:79413bb1f2cc68cd", ts_sql["ALLOCATOR_EV_OUTSIDE_NON_TERMINAL_PG_SQL"], "buildAllocatorEvLifecycleOutsideNonTerminalPgSql",
        d1_replacements={"${nonTerminal}": "?,?,?,?,?,?"})
    add(f, "ops:read:163515a6bd6572a5", ts_sql["ALLOCATOR_EV_OUTSIDE_INCOMPLETE_PG_SQL"], "buildAllocatorEvPostPipelineOutsideIncompletePgSql",
        d1_replacements={"${incompleteStages}": "?,?,?,?"})
    add(f, "ops:read:219d1c3441ee9094", ts_sql["ALLOCATOR_EV_VERIFY_V2_STAGE_PG_SQL"], "ALLOCATOR_EV_VERIFY_V2_STAGE_PG_SQL")
    add(f, "ops:read:4726a0cd0b035b2c", ts_sql["ALLOCATOR_EV_POST_VERIFY_STAGE_STALE_PG_SQL"], "ALLOCATOR_EV_POST_VERIFY_STAGE_STALE_PG_SQL")
    add(f, "ops:read:bef3711b781be14a", ts_sql["ALLOCATOR_EV_STRATEGY_LEARNING_RUN_PG_SQL"], "ALLOCATOR_EV_STRATEGY_LEARNING_RUN_PG_SQL")
    add(f, "ops:read:93f696d49464fd00", ts_sql["ALLOCATOR_EV_POST_PIPELINE_STAGE_PG_SQL"], "ALLOCATOR_EV_POST_PIPELINE_STAGE_PG_SQL")

    # 13. worker/src/lib/expectedReturnComparison.ts (2 stmts)
    f = "worker/src/lib/expectedReturnComparison.ts"
    add(f, "learning:read:a60a79a8bf592d15", ts_sql["EXPECTED_RETURN_COMPARISON_FORMAL_POINTER_PG_SQL"], "EXPECTED_RETURN_COMPARISON_FORMAL_POINTER_PG_SQL")
    add(f, "learning:read:68b3a5ce9124b44d", ts_sql["EXPECTED_RETURN_COMPARISON_L4_DEPENDENCY_PG_SQL"], "EXPECTED_RETURN_COMPARISON_L4_DEPENDENCY_PG_SQL")

    # 14. worker/src/lib/expectedReturnForwardGuard.ts (1 stmt)
    f = "worker/src/lib/expectedReturnForwardGuard.ts"
    add(f, "learning:read:86cbc5f674adae7a", ts_sql["EXPECTED_RETURN_FORWARD_GUARD_PG_SQL"], "EXPECTED_RETURN_FORWARD_GUARD_PG_SQL")

    # 15. worker/src/lib/expectedReturnServingRegistry.ts (17 stmts)
    f = "worker/src/lib/expectedReturnServingRegistry.ts"
    add(f, "learning:read:d8fb044d79880240", ts_sql["EXPECTED_RETURN_OWNER_STATES_PG_SQL"], "EXPECTED_RETURN_OWNER_STATES_PG_SQL")
    add(f, "learning:read:c8a2abc7deba668c", ts_sql["EXPECTED_RETURN_POINTER_PROJECTIONS_PG_SQL"], "EXPECTED_RETURN_POINTER_PROJECTIONS_PG_SQL")
    add(f, "learning:read:244a04351d1a7bcd", ts_sql["EXPECTED_RETURN_POINTER_ARTIFACT_ID_PG_SQL"], "EXPECTED_RETURN_POINTER_ARTIFACT_ID_PG_SQL")
    add(f, "learning:read:0178d259719b687d", ts_sql["EXPECTED_RETURN_COMMIT_RECEIPT_PG_SQL"], "EXPECTED_RETURN_COMMIT_RECEIPT_PG_SQL")
    add(f, "learning:read:8b1925fe7d51febb", ts_sql["EXPECTED_RETURN_VERIFY_CANDIDATE_PG_SQL"], "EXPECTED_RETURN_VERIFY_CANDIDATE_PG_SQL")
    add(f, "learning:read:339505fd909b49a0", ts_sql["EXPECTED_RETURN_PREVIOUS_POINTER_PG_SQL"], "EXPECTED_RETURN_PREVIOUS_POINTER_PG_SQL")
    add(f, "learning:write:23b12980c3c39da4", ts_sql["EXPECTED_RETURN_UPSERT_PAYLOAD_PG_SQL"], "EXPECTED_RETURN_UPSERT_PAYLOAD_PG_SQL")
    add(f, "learning:write:1f2e3cb5eb71649f", ts_sql["EXPECTED_RETURN_ARCHIVE_PRIOR_REGISTRY_PG_SQL"], "EXPECTED_RETURN_ARCHIVE_PRIOR_REGISTRY_PG_SQL")
    add(f, "learning:write:1d035904e78028e4", ts_sql["EXPECTED_RETURN_PROMOTE_REGISTRY_PG_SQL"], "EXPECTED_RETURN_PROMOTE_REGISTRY_PG_SQL")
    add(f, "learning:write:86e692da732eceaa", ts_sql["EXPECTED_RETURN_UPSERT_CHAMPION_POINTER_PG_SQL"], "EXPECTED_RETURN_UPSERT_CHAMPION_POINTER_PG_SQL")
    add(f, "learning:write:75ff30f12d333408", ts_sql["EXPECTED_RETURN_UPSERT_OWNER_STATE_PG_SQL"], "EXPECTED_RETURN_UPSERT_OWNER_STATE_PG_SQL")
    add(f, "learning:write:8542c1a34a748146", ts_sql["EXPECTED_RETURN_RETIRE_OPEN_HISTORY_PG_SQL"], "EXPECTED_RETURN_RETIRE_OPEN_HISTORY_PG_SQL")
    add(f, "learning:write:f3da34118495d96a", ts_sql["EXPECTED_RETURN_INSERT_HISTORY_PG_SQL"], "EXPECTED_RETURN_INSERT_HISTORY_PG_SQL")
    add(f, "learning:read:daa7c1824f1bfe67", ts_sql["EXPECTED_RETURN_LIFECYCLE_CANDIDATES_PG_SQL"], "EXPECTED_RETURN_LIFECYCLE_CANDIDATES_PG_SQL")
    add(f, "learning:read:52542fa7162b16de", ts_sql["EXPECTED_RETURN_OOF_BASE_MAX_DATES_PG_SQL"], "EXPECTED_RETURN_OOF_BASE_MAX_DATES_PG_SQL")
    add(f, "learning:read:051496c2f349c81e", ts_sql["EXPECTED_RETURN_OOF_SHADOW_COVERAGE_PG_SQL"], "EXPECTED_RETURN_OOF_SHADOW_COVERAGE_PG_SQL")
    add(f, "market:read:b30c2db6a8413528", ts_sql["EXPECTED_RETURN_RECENT_MARKET_SESSIONS_PG_SQL"], "EXPECTED_RETURN_RECENT_MARKET_SESSIONS_PG_SQL")

    # 16. worker/src/lib/learningReleasedDateFloor.ts (4 stmts)
    f = "worker/src/lib/learningReleasedDateFloor.ts"
    add(f, "learning:write:9979e63037f13140", ts_sql["RAISE_LEARNING_RELEASED_DATE_FLOOR_PG_SQL"], "RAISE_LEARNING_RELEASED_DATE_FLOOR_PG_SQL")
    add(f, "market:write:3ed7977410a55deb", ts_sql["RAISE_MARKET_RELEASED_DATE_FLOOR_PG_SQL"], "RAISE_MARKET_RELEASED_DATE_FLOOR_PG_SQL")
    add(f, "learning:read:58cd0379d7c61d4d", ts_sql["LOAD_LEARNING_RELEASED_DATE_FLOOR_PG_SQL"], "LOAD_LEARNING_RELEASED_DATE_FLOOR_PG_SQL")
    add(f, "market:read:43acae4604e73654", ts_sql["LOAD_MARKET_RELEASED_DATE_FLOOR_PG_SQL"], "LOAD_MARKET_RELEASED_DATE_FLOOR_PG_SQL")

    # 17. worker/src/lib/legacyStrategyEvidenceMigration.ts (3 stmts)
    f = "worker/src/lib/legacyStrategyEvidenceMigration.ts"
    add(f, "learning:read:d5bd702f0b287643", ts_sql["LEGACY_STRATEGY_EVIDENCE_CANDIDATES_PG_SQL"], "LEGACY_STRATEGY_EVIDENCE_CANDIDATES_PG_SQL")
    add(f, "learning:write:6ad4136e4d73eb49", ts_sql["LEGACY_STRATEGY_EVIDENCE_UPDATE_DECISION_PG_SQL"], "LEGACY_STRATEGY_EVIDENCE_UPDATE_DECISION_PG_SQL")
    add(f, "learning:write:e3495545caf450bf", ts_sql["LEGACY_STRATEGY_EVIDENCE_INSERT_CONTEXT_PG_SQL"], "LEGACY_STRATEGY_EVIDENCE_INSERT_CONTEXT_PG_SQL")

    # 18. worker/src/lib/pipelineCandidateVersions.ts (1 stmt)
    f = "worker/src/lib/pipelineCandidateVersions.ts"
    add(f, "learning:read:367df1f8b868660f", ts_sql["ACTIVE_ML_ENSEMBLE_VERSION_PG_SQL"], "ACTIVE_ML_ENSEMBLE_VERSION_PG_SQL")

    # 19. worker/src/lib/postVerifyControllerEvidence.ts (3 stmts)
    f = "worker/src/lib/postVerifyControllerEvidence.ts"
    add(f, "learning:read:1cf12c9f4006914e", ts_sql["POST_VERIFY_CONTROLLER_REGISTRY_PG_SQL"], "POST_VERIFY_CONTROLLER_REGISTRY_PG_SQL")
    add(f, "learning:read:36015b3046511ee0", ts_sql["POST_VERIFY_CONTROLLER_HISTORY_BY_EVENT_PG_SQL"], "buildPostVerifyControllerHistoryPgSql",
        d1_replacements={"${item.promotionEventId ? 'event_id=?' : 'effective_at=?'}": "event_id=?"})
    add(f, "learning:read:c994c1581dfc377a", ts_sql["POST_VERIFY_CONTROLLER_ENSEMBLE_PG_SQL"], "POST_VERIFY_CONTROLLER_ENSEMBLE_PG_SQL")

    # 20. worker/src/lib/postVerifyLabelEvidence.ts (8 stmts)
    f = "worker/src/lib/postVerifyLabelEvidence.ts"
    pv_label_cols = "stock_id,price_date,entry_date,entry_raw_open,entry_adjustment_factor,exit_date,exit_raw_close,exit_adjustment_factor,outcome_known_date,source,projection_version,materialized_at"
    pv_label_where = "price_date>=? AND price_date<=? AND source=? AND projection_version=? AND exit_date<=? AND price_date=?"
    v_placeholders = ",".join("?" for _ in frags["matureVersions"])
    ref_where = f"signal_date>=? AND signal_date<=? AND hard_gate_passed=1 AND feature_contract_version IN ({v_placeholders})"
    ref_where_r = f"r.signal_date>=? AND r.signal_date<=? AND r.hard_gate_passed=1 AND r.feature_contract_version IN ({v_placeholders})"
    mature_expr = "l.outcome_known_date<=? AND l.entry_raw_open>0 AND l.entry_adjustment_factor>0 AND l.exit_raw_close>0 AND l.exit_adjustment_factor>0"
    add(f, "learning:read:817e7e0d54d2cdbf", ts_sql["POST_VERIFY_TABLE_PROOF_LABELS_V1_NO_CURSOR_PG_SQL"], "buildPostVerifyTableProofPgSql",
        d1_replacements={
            "${options.columns.join(',')}": pv_label_cols,
            "${options.table}": "price_horizon_labels_v1",
            "${seek}": "",
            "${options.where}": pv_label_where,
            "${options.keys.join(',')}": "stock_id,price_date",
            "${PAGE_SIZE}": "4096",
        })
    add(f, "learning:read:1016d47417ccdc9f", ts_sql["POST_VERIFY_TABLE_COUNT_LABELS_V1_PG_SQL"], "buildPostVerifyTableCountPgSql",
        d1_replacements={"${options.table}": "price_horizon_labels_v1", "${options.where}": pv_label_where})
    add(f, "ops:read:e9606176e4de45dc", ts_sql["POST_VERIFY_LOAD_PROJECTION_RUN_PG_SQL"], "POST_VERIFY_LOAD_PROJECTION_RUN_PG_SQL",
        d1_replacements={"${RUN_SCOPE}": "run_id=? AND start_date=? AND end_date=? AND outcome_as_of_date=?"})
    add(f, "ops:read:92a803607323021c", ts_sql["POST_VERIFY_LOAD_STAGE_PG_SQL"], "POST_VERIFY_LOAD_STAGE_PG_SQL")
    add(f, "learning:read:37e09a424c3964eb", ts_sql["POST_VERIFY_GROUP_COUNT_V1_PG_SQL"], "buildPostVerifyGroupCountPgSql",
        d1_replacements={
            "${groupBy.join(',')}": "price_date",
            "${table}": "price_horizon_labels_v1",
            "${indexed.where}": "",
            "${window.where}": "price_date>=? AND price_date<=? AND source=? AND projection_version=? AND exit_date<=?",
        })
    add(f, "learning:read:75167f6efe265acb", ts_sql["POST_VERIFY_REFERENCE_GROUPS_PG_SQL"], "buildPostVerifyReferenceGroupsPgSql",
        d1_replacements={"${referenceWhere}": ref_where})
    add(f, "learning:read:8f49ddcae0cfcecd", ts_sql["POST_VERIFY_LABEL_GROUPS_PG_SQL"], "buildPostVerifyLabelGroupsPgSql",
        d1_replacements={"${mature}": mature_expr, "${referenceScope('r.')}": ref_where_r})
    add(f, "learning:read:8d2ed3a07b5917b9", ts_sql["POST_VERIFY_OUTCOME_GROUPS_PG_SQL"], "buildPostVerifyOutcomeGroupsPgSql",
        d1_replacements={"${versions.map(()=>'?').join(',')}": v_placeholders, "${mature}": mature_expr})

    # 21. worker/src/lib/retentionS12ReplayReader.ts (7 stmts)
    f = "worker/src/lib/retentionS12ReplayReader.ts"
    add(f, "ops:read:9b8cd599255a9185", ts_sql["ARCHIVED_S12_REPLAY_MANIFESTS_NO_EXP_PG_SQL"], "buildArchivedS12ReplayManifestsPgSql",
        d1_replacements={"${expectedRelease ? 'AND a.artifact_id=?' : ''}": ""})
    add(f, "learning:read:a4beb1f30063bd33", ts_sql["ARCHIVED_S12_REPLAY_COMPACT_BATCH_PG_SQL"], "ARCHIVED_S12_REPLAY_COMPACT_BATCH_PG_SQL")
    add(f, "learning:read:de32b1f09464ab41", ts_sql["ARCHIVED_S12_REPLAY_COLD_IDENTITIES_PG_SQL"], "ARCHIVED_S12_REPLAY_COLD_IDENTITIES_PG_SQL")
    add(f, "learning:read:90e70400178f5dcb", ts_sql["ARCHIVED_S12_REPLAY_HOT_CONFLICT_PG_SQL"], "ARCHIVED_S12_REPLAY_HOT_CONFLICT_PG_SQL")
    add(f, "learning:read:a7376010fe09a583", ts_sql["ARCHIVED_S12_REPLAY_RELEASE_PROOF_PG_SQL"], "ARCHIVED_S12_REPLAY_RELEASE_PROOF_PG_SQL")
    add(f, "ops:read:5cf98aa300881341", ts_sql["ARCHIVED_S12_REPLAY_LEGACY_AUDIT_PG_SQL"], "ARCHIVED_S12_REPLAY_LEGACY_AUDIT_PG_SQL")
    # Q7: projectS12ReplayChunk combines CTE with consumer SQL (`s12TwEquityCalibration.ts` rows SQL)
    s12_rows_d1 = inv_by_file["worker/src/lib/s12TwEquityCalibration.ts"]["learning:read:f81f3243d92a8c3d"]["raw_sql"].strip()
    cte_cols_d1 = ",".join(f"json_extract(j.value,'$.{c}') AS {c}" for c in frags["replayProjectedColumns"])
    project_d1_full = (
        f"WITH retained_replay AS (SELECT {cte_cols_d1} FROM json_each(?) j) "
        + s12_rows_d1.replace("s12_replay_trade_outcomes", "retained_replay")
    )
    add(f, "learning:read:aa0c7baf2a861481", ts_sql["PROJECT_S12_REPLAY_CHUNK_CALIBRATION_PG_SQL"], "buildProjectS12ReplayChunkPgSql",
        d1_override=project_d1_full)

    # 22. worker/src/lib/s12StructureSnapshots.ts (2 stmts)
    f = "worker/src/lib/s12StructureSnapshots.ts"
    add(f, "learning:write:d9fd01634bc39f3d", ts_sql["PERSIST_S12_STRUCTURE_SNAPSHOT_PG_SQL"], "PERSIST_S12_STRUCTURE_SNAPSHOT_PG_SQL")
    add(f, "learning:write:b22db18dbf054acc", ts_sql["PERSIST_S12_UNAVAILABLE_STRUCTURE_SNAPSHOT_PG_SQL"], "PERSIST_S12_UNAVAILABLE_STRUCTURE_SNAPSHOT_PG_SQL")

    # 23. worker/src/lib/s12TwEquityCalibration.ts (10 stmts)
    f = "worker/src/lib/s12TwEquityCalibration.ts"
    add(f, "learning:read:17aa1f784e36c965", ts_sql["S12_TW_CALIBRATION_LIST_ACTIVE_PG_SQL"], "buildListApprovedS12TwCalibrationArtifactsPgSql",
        d1_replacements={"${options.includeSuperseded ? '' : 'AND superseded_at IS NULL'}": "AND superseded_at IS NULL"})
    add(f, "learning:read:751eebca585189d7", ts_sql["S12_TW_CALIBRATION_HISTORY_GUARD_PG_SQL"], "S12_TW_CALIBRATION_HISTORY_GUARD_PG_SQL")
    add(f, "learning:read:f81f3243d92a8c3d", ts_sql["S12_TW_CALIBRATION_HISTORY_ROWS_PG_SQL"], "S12_TW_CALIBRATION_HISTORY_ROWS_PG_SQL")
    add(f, "learning:read:db8e9c0efd59ca2e", ts_sql["S12_TW_CALIBRATION_LIFECYCLE_CENSORING_PG_SQL"], "S12_TW_CALIBRATION_LIFECYCLE_CENSORING_PG_SQL")
    add(f, "learning:read:5541ea8fa468895f", ts_sql["S12_TW_CALIBRATION_EVIDENCE_SNAPSHOT_MAX_ID_PG_SQL"], "S12_TW_CALIBRATION_EVIDENCE_SNAPSHOT_MAX_ID_PG_SQL")
    add(f, "learning:read:dff354d5fafe2412", ts_sql["S12_TW_CALIBRATION_EVIDENCE_PAGE_PG_SQL"], "S12_TW_CALIBRATION_EVIDENCE_PAGE_PG_SQL")
    add(f, "learning:write:1c7eccd28d6db8e7", ts_sql["S12_TW_CALIBRATION_DELETE_RUN_ARTIFACTS_PG_SQL"], "S12_TW_CALIBRATION_DELETE_RUN_ARTIFACTS_PG_SQL")
    add(f, "learning:write:b934ddc6cf0e3151", ts_sql["S12_TW_CALIBRATION_SUPERSEDE_ARTIFACTS_PG_SQL"], "S12_TW_CALIBRATION_SUPERSEDE_ARTIFACTS_PG_SQL")
    add(f, "learning:write:7084c5bc88715c2b", ts_sql["S12_TW_CALIBRATION_UPSERT_ARTIFACT_PG_SQL"], "S12_TW_CALIBRATION_UPSERT_ARTIFACT_PG_SQL")
    add(f, "learning:write:1db8e0676b14e98d", ts_sql["S12_TW_CALIBRATION_UPSERT_RUN_PG_SQL"], "S12_TW_CALIBRATION_UPSERT_RUN_PG_SQL")

    # 24. worker/src/lib/screenerEvidenceResolver.ts (1 stmt)
    f = "worker/src/lib/screenerEvidenceResolver.ts"
    add(f, "learning:read:1ec19cbf92cd87f6", ts_sql["SCREENER_EVIDENCE_DATASET_SNAPSHOT_MANIFEST_PG_SQL"], "SCREENER_EVIDENCE_DATASET_SNAPSHOT_MANIFEST_PG_SQL")

    # 25. worker/src/lib/strategyLearningCutoverContinuity.ts (4 stmts)
    f = "worker/src/lib/strategyLearningCutoverContinuity.ts"
    add(f, "ops:read:b6fde9cf9c465b77", ts_sql["CUTOVER_CONTINUITY_CANONICAL_HEADS_PG_SQL"], "CUTOVER_CONTINUITY_CANONICAL_HEADS_PG_SQL")
    add(f, "learning:read:b4bdf59fa7657dd6", ts_sql["CUTOVER_CONTINUITY_LEGACY_ROUTE_ROWS_PG_SQL"], "CUTOVER_CONTINUITY_LEGACY_ROUTE_ROWS_PG_SQL")
    add(f, "learning:read:dd05b22d7fdf32c6", ts_sql["CUTOVER_CONTINUITY_TARGET_ROUTE_ROWS_PG_SQL"], "CUTOVER_CONTINUITY_TARGET_ROUTE_ROWS_PG_SQL")
    add(f, "learning:write:00cc01bd139b4c01", ts_sql["CUTOVER_CONTINUITY_REPAIR_ROUTE_ROW_PG_SQL"], "CUTOVER_CONTINUITY_REPAIR_ROUTE_ROW_PG_SQL")

    # 26. worker/src/lib/strategyRouteBackfillEligibility.ts (3 stmts)
    f = "worker/src/lib/strategyRouteBackfillEligibility.ts"
    add(f, "learning:read:1c91ffe9b50cf7e2", ts_sql["STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_AUDIT_PG_SQL"], "buildStrategyRouteBackfillEligibilityAuditPgSql",
        d1_replacements={
            "${ELIGIBILITY_SUMMARY_USABLE}": frags["summaryUsableSql"],
            "${formalMatureCompatibility.sql}": frags["formalCompatSql"],
        })
    add(f, "learning:write:59374cbd579477a2", ts_sql["STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_MARK_SUPERSEDED_PG_SQL"], "STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_MARK_SUPERSEDED_PG_SQL")
    add(f, "learning:write:1dbe00122435b7e6", ts_sql["STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_UPSERT_PG_SQL"], "STRATEGY_ROUTE_BACKFILL_ELIGIBILITY_UPSERT_PG_SQL")

    # 27. worker/src/monitoring/modelRoster.ts (5 stmts)
    f = "worker/src/monitoring/modelRoster.ts"
    mr_src = (repo_root / f).read_text(encoding="utf-8-sig")
    gate_cols_m = re.search(r"const GATE_COLUMNS = `([^`]+)`", mr_src)
    if not gate_cols_m:
        raise RuntimeError("modelRoster_GATE_COLUMNS_missing")
    gate_cols_d1 = gate_cols_m.group(1)
    add(f, "learning:read:f19db3b05c26dddc", ts_sql["MODEL_ROSTER_POINTER_PG_SQL"], "MODEL_ROSTER_POINTER_PG_SQL")
    add(f, "learning:read:9d04c2ba83e13169", ts_sql["MODEL_ROSTER_RUNS_PG_SQL"], "MODEL_ROSTER_RUNS_PG_SQL",
        d1_replacements={"${REGISTRY_STATES.map(() => '?').join(', ')}": ", ".join("?" for _ in frags["registryStates"])})
    add(f, "learning:read:8d7c20a1dbcf0ad5", ts_sql["MODEL_ROSTER_SELECTION_PG_SQL"], "MODEL_ROSTER_SELECTION_PG_SQL",
        d1_replacements={"${SELECTION_TABLE}": frags["selectionTable"]})
    add(f, "learning:read:e89121cb3cdfd89a", ts_sql["MODEL_ROSTER_CHAMPIONS_2_PG_SQL"], "buildModelRosterChampionsPgSql",
        d1_replacements={"${order.models.map(() => '?').join(', ')}": "?, ?"})
    add(f, "learning:read:439dbe3cb8b254f4", ts_sql["MODEL_ROSTER_GATES_2_PG_SQL"], "buildModelRosterGatesPgSql",
        d1_replacements={"${GATE_COLUMNS}": gate_cols_d1, "${runIds.map(() => '?').join(', ')}": "?, ?"})

    return items


def load_b6_secondary_variants(repo_root: Path = REPO_ROOT) -> list[B6DualSql]:
    """Secondary dynamic SQL variants (alternate cursor/date/table/authority branches)
    for thorough live PG16 parity."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    inv_by_file = {
        rel: _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)[0]
        for rel in B6_ALL_FILES
    }
    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in B6_PY_FILES}
    ts_bundle = _load_real_ts_exports(repo_root)
    ts_sql = ts_bundle["sql"]
    variants: list[B6DualSql] = []

    def add_v(
        rel: str,
        base_key: str,
        suffix: str,
        pg_sql: str,
        pg_symbol: str,
        *,
        domain_override: str | None = None,
        d1_replacements: dict[str, str] | None = None,
    ) -> None:
        meta = inv_by_file[rel][base_key]
        raw = meta["raw_sql"]
        d1_sql = _substitute_d1_template(raw, d1_replacements) if d1_replacements else raw.strip()
        variants.append(
            B6DualSql(
                statement_key=f"{base_key}:{suffix}",
                domain=domain_override or meta["domain"],
                file=rel,
                function=meta["function"],
                direction=meta["direction"],
                verb=meta["verb"],
                tables=tuple(meta["tables"]),
                d1_sql=d1_sql,
                pg_sql=pg_sql.strip(),
                pg_symbol=pg_symbol,
                variant=suffix,
            )
        )

    # optuna.py: no limit_per_stock + all parameterized start/end date combinations
    f = "ml-controller/routers/optuna.py"
    p = py_exports[f]
    add_v(f, "market:read:fd15b247cc8722bf", "nolimit", p["build_optuna_price_rows_pg_sql"](2, limit_per_stock=False),
          "build_optuna_price_rows_pg_sql", d1_replacements={"{placeholders}": "?,?", "{limit_clause}": ""})
    add_v(f, "learning:read:a717de750dfb1630", "explicit_dates",
          p["build_optuna_s12_smcvwap_tw_pg_sql"](has_start_date=True, has_end_date=True),
          "build_optuna_s12_smcvwap_tw_pg_sql",
          d1_replacements={"{EXPR}": "sample_eligible = 1 AND trade_pnl_r IS NOT NULL AND trade_date >= ? AND trade_date <= ?"})
    add_v(f, "learning:read:a717de750dfb1630", "start_date_only",
          p["build_optuna_s12_smcvwap_tw_pg_sql"](has_start_date=True, has_end_date=False),
          "build_optuna_s12_smcvwap_tw_pg_sql",
          d1_replacements={"{EXPR}": "sample_eligible = 1 AND trade_pnl_r IS NOT NULL AND trade_date >= ?"})
    add_v(f, "learning:read:a717de750dfb1630", "end_date_only",
          p["build_optuna_s12_smcvwap_tw_pg_sql"](has_start_date=False, has_end_date=True),
          "build_optuna_s12_smcvwap_tw_pg_sql",
          d1_replacements={"{EXPR}": "sample_eligible = 1 AND trade_pnl_r IS NOT NULL AND trade_date >= date('now', '-180 days') AND trade_date <= ?"})

    # dataset_snapshots.py: business_date exact filter
    f = "ml-controller/services/dataset_snapshots.py"
    p = py_exports[f]
    add_v(f, "learning:read:a6fc1c21c07de34e", "exact_date",
          p["build_latest_dataset_snapshot_pg_sql"](has_business_date=True),
          "build_latest_dataset_snapshot_pg_sql",
          d1_replacements={"{EXPR}": "kind = ? AND access_tier = ? AND status = 'ready' AND business_date = ?"})

    # oof_storage_archive.py: active8_oof_predictions & allocator_ev_oof_snapshots (ALL 4 table-templated queries)
    f = "ml-controller/services/oof_storage_archive.py"
    p = py_exports[f]
    for tbl, day in (("active8_oof_predictions", "prediction_date"), ("allocator_ev_oof_snapshots", "snapshot_date")):
        cols = p["_OOF_STORAGE_PG_TABLE_COLUMNS"][tbl]
        add_v(f, "learning:read:91a2e003fdfaf758", tbl, p["build_oof_storage_chunk_select_pg_sql"](tbl),
              "build_oof_storage_chunk_select_pg_sql",
              d1_replacements={"{table}": tbl, "{day}": day, "{cost}": _oof_d1_cost_expr(cols)})
        add_v(f, "learning:read:5ecf216e445c217d", tbl, p["build_oof_storage_pending_check_pg_sql"](tbl),
              "build_oof_storage_pending_check_pg_sql",
              d1_replacements={"{table}": tbl, "{day}": day})
        add_v(f, "learning:read:5bb1d260e397a5b3", tbl, p["build_oof_storage_fresh_readback_pg_sql"](tbl),
              "build_oof_storage_fresh_readback_pg_sql", d1_replacements={"{table}": tbl})
        add_v(f, "learning:read:1860cf2f13550348", tbl, p["build_oof_storage_pending_check_pg_sql"](tbl),
              "build_oof_storage_pending_check_pg_sql",
              d1_replacements={"{table}": tbl, "{day}": day})

    # verify_service.py: cursor pagination + since variants
    f = "ml-controller/services/verify_service.py"
    p = py_exports[f]
    cursor_d1 = (
        "AND ( p.prediction_date > ? OR (p.prediction_date = ? AND COALESCE(p.generated_at, '') > ?) "
        "OR (p.prediction_date = ? AND COALESCE(p.generated_at, '') = ? AND p.id > ?) )"
    )
    add_v(f, "learning:read:f59a7f4013546bed", "with_cursor",
          p["build_verify_load_pending_predictions_pg_sql"](has_cursor=True),
          "build_verify_load_pending_predictions_pg_sql", d1_replacements={"{cursor_sql}": cursor_d1})
    acc_since = "stock_id=? AND model_name=? AND direction_correct IN (0,1) AND generated_at >= ?"
    add_v(f, "learning:read:7cbd55f9c14fe89e", "with_since",
          p["build_verify_accuracy_overall_pg_sql"](has_since=True),
          "build_verify_accuracy_overall_pg_sql", d1_replacements={"{where_base}": acc_since})
    add_v(f, "learning:read:b2b6d4c12748a90c", "with_since",
          p["build_verify_trade_perf_stats_pg_sql"](has_since=True),
          "build_verify_trade_perf_stats_pg_sql",
          d1_replacements={"{where_base}": "stock_id=? AND model_name=? AND trade_pnl_pct IS NOT NULL AND generated_at >= ?"})

    # allocatorEvDailyLifecycle.ts: withAuthority=true (same-DB authority EXISTS variant)
    f = "worker/src/lib/allocatorEvDailyLifecycle.ts"
    auth_d1 = (
        "EXISTS ( SELECT 1 FROM pipeline_stage_runs authority WHERE authority.business_date=? "
        "AND authority.stage=? AND authority.canonical_run_id=? AND (? IS NULL OR ( "
        "authority.status='running' AND authority.lease_owner=? AND authority.lease_expires_at >= CURRENT_TIMESTAMP )) )"
    )
    add_v(f, "learning:write:4bf4ac9cffe9af58", "with_authority",
          ts_sql["ALLOCATOR_EV_RECORD_WITH_AUTH_PG_SQL"], "buildAllocatorEvLifecycleRecordPgSql",
          d1_replacements={"${authoritySql}": auth_d1})

    # postVerifyControllerEvidence.ts: history by effective_at
    f = "worker/src/lib/postVerifyControllerEvidence.ts"
    add_v(f, "learning:read:36015b3046511ee0", "by_effective_at",
          ts_sql["POST_VERIFY_CONTROLLER_HISTORY_BY_EFFECTIVE_AT_PG_SQL"], "buildPostVerifyControllerHistoryPgSql",
          d1_replacements={"${item.promotionEventId ? 'event_id=?' : 'effective_at=?'}": "effective_at=?"})

    # postVerifyLabelEvidence.ts: cursor seek + ops status + ops heads + v2 group count
    f = "worker/src/lib/postVerifyLabelEvidence.ts"
    pv_label_cols = "stock_id,price_date,entry_date,entry_raw_open,entry_adjustment_factor,exit_date,exit_raw_close,exit_adjustment_factor,outcome_known_date,source,projection_version,materialized_at"
    pv_label_where = "price_date>=? AND price_date<=? AND source=? AND projection_version=? AND exit_date<=? AND price_date=?"
    add_v(f, "learning:read:817e7e0d54d2cdbf", "with_cursor",
          ts_sql["POST_VERIFY_TABLE_PROOF_LABELS_V1_CURSOR_PG_SQL"], "buildPostVerifyTableProofPgSql",
          d1_replacements={
              "${options.columns.join(',')}": pv_label_cols,
              "${options.table}": "price_horizon_labels_v1",
              "${seek}": "stock_id>=? AND (stock_id,price_date) > (?,?) AND ",
              "${options.where}": pv_label_where,
              "${options.keys.join(',')}": "stock_id,price_date",
              "${PAGE_SIZE}": "4096",
          })
    add_v(f, "learning:read:817e7e0d54d2cdbf", "ops_heads",
          ts_sql["POST_VERIFY_TABLE_PROOF_HEADS_PG_SQL"], "buildPostVerifyTableProofPgSql",
          domain_override="ops",
          d1_replacements={
              "${options.columns.join(',')}": "logical_run_key,run_id,previous_run_id,promoted_at,updated_at",
              "${options.table}": "canonical_run_heads",
              "${seek}": "",
              "${options.where}": "logical_run_key LIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key,10,10)>=? AND substr(logical_run_key,10,10)<=?",
              "${options.keys.join(',')}": "logical_run_key",
              "${PAGE_SIZE}": "4096",
          })
    add_v(f, "learning:read:37e09a424c3964eb", "v2_labels",
          ts_sql["POST_VERIFY_GROUP_COUNT_V2_PG_SQL"], "buildPostVerifyGroupCountPgSql",
          d1_replacements={
              "${groupBy.join(',')}": "price_date,horizon_days",
              "${table}": "price_horizon_labels_v2",
              "${indexed.where}": "horizon_days IN (3,5,10) AND outcome_known_date>? AND ",
              "${window.where}": "price_date>=? AND price_date<=? AND source=? AND projection_version=? AND outcome_known_date<=?",
          })

    # retentionS12ReplayReader.ts: expectedRelease=true
    f = "worker/src/lib/retentionS12ReplayReader.ts"
    add_v(f, "ops:read:9b8cd599255a9185", "with_expected_release",
          ts_sql["ARCHIVED_S12_REPLAY_MANIFESTS_WITH_EXP_PG_SQL"], "buildArchivedS12ReplayManifestsPgSql",
          d1_replacements={"${expectedRelease ? 'AND a.artifact_id=?' : ''}": "AND a.artifact_id=?"})

    # s12TwEquityCalibration.ts: includeSuperseded=true
    f = "worker/src/lib/s12TwEquityCalibration.ts"
    add_v(f, "learning:read:17aa1f784e36c965", "include_superseded",
          ts_sql["S12_TW_CALIBRATION_LIST_ALL_PG_SQL"], "buildListApprovedS12TwCalibrationArtifactsPgSql",
          d1_replacements={"${options.includeSuperseded ? '' : 'AND superseded_at IS NULL'}": ""})

    return variants


def load_b6_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, dict[str, str]]:
    """Load ALL standalone PG lock / FOR UPDATE / FOR SHARE SQLs directly from production source."""
    ts_locks = dict(_load_real_ts_exports(repo_root)["locks"])
    py_jf = _extract_py_pg_exports("ml-controller/services/paired_nav_journal_frontier.py", repo_root)
    ts_locks["paired_nav_journal_frontier"] = {
        "timeout": py_jf["PAIRED_NAV_JOURNAL_FRONTIER_LOCK_TIMEOUT_PG_SQL"],
        "advisory": py_jf["PAIRED_NAV_JOURNAL_FRONTIER_ADVISORY_LOCK_PG_SQL"],
        "guard_share": py_jf["PAIRED_NAV_JOURNAL_FRONTIER_LOCK_FOR_SHARE_PG_SQL"],
    }
    return ts_locks


def build_b6_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build SPEC #7 SHA-256 lockfile mapping covering every primary + secondary SQL pair + locks."""
    pairs: dict[str, tuple[str, str]] = {}
    for item in [*load_all_b6_dual_sql(repo_root), *load_b6_secondary_variants(repo_root)]:
        pairs[item.statement_key] = (item.d1_sql, item.pg_sql)
    for group, lock_map in sorted(load_b6_lock_sql(repo_root).items()):
        for name, sql in sorted(lock_map.items()):
            pairs[f"lock:{group}:{name}"] = (sql, sql)
    return pairs
