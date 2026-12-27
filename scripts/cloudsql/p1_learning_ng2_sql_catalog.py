#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-ng-2`): Single-source, stdlib-only loader for:
  1. ALL 20 pending `learning` inventory statements across the 6 deferred `new-grant` files:
     - `ml-controller/services/alpha_model_roster.py` (1 stmt)
     - `ml-service/app/alpha_model_roster.py` (1 stmt)
     - `ml-controller/services/paired_nav_l3_dispatch.py` (2 stmts)
     - `ml-controller/services/persona_service.py` (1 stmt)
     - `ml-controller/services/active8_nav_adoption.py` (12 stmts)
     - `ml-controller/services/opb_nav_control.py` (3 stmts + CONTROL_SQL/ev_fence_sql from JSON)
  2. Card #954 closure Item 1: `worker/src/lib/strategyLearning.ts` `loadDecisionGrid`
     missing write locks (`UPDATE selection_reference_snapshots_v1` & `UPDATE strategy_label_matrix_v4`).
  3. Card #954 closure Item 2: unified ascending `learning:*` champion promotion lock order
     across ALL 7 callers (`pairedNavPromotionContext.ts` SSOT, `expectedReturnServingRegistry.ts`,
     `opbNavPublication.ts`, `opbNavRetirement.ts`, `strategyAtomicNavAdoption.ts`,
     `strategyRouteNavAdoption.ts`, `model_artifact_registry.py`, `active8_nav_adoption.py`).

Zero hand-copied dynamic D1/PG WHERE clauses; zero third-party runtime dependencies (works BOTH
with and without `worker/node_modules`):
  - Live D1 SQL is extracted directly from production files using `inventory_all_sql.py` digest
    and verified against `NG2_D1_RUNTIME_SOURCES`.
  - Live Python PG-native SQL is extracted directly from production `.py` AST/builders.
  - Live Worker TS PG-native SQL is loaded directly from production `.ts` modules via Node's
    built-in `--experimental-transform-types` + `module.registerHooks`.
"""
from __future__ import annotations

import ast
import hashlib
import json
import os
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


NG2_DEFERRED_PY_FILES: tuple[str, ...] = (
    "ml-controller/services/alpha_model_roster.py",
    "ml-service/app/alpha_model_roster.py",
    "ml-controller/services/paired_nav_l3_dispatch.py",
    "ml-controller/services/persona_service.py",
    "ml-controller/services/active8_nav_adoption.py",
    "ml-controller/services/opb_nav_control.py",
)

NG2_LOCK_UNIFICATION_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/strategyLearning.ts",
    "worker/src/lib/pairedNavPromotionContext.ts",
    "worker/src/lib/expectedReturnServingRegistry.ts",
    "worker/src/lib/opbNavPublication.ts",
    "worker/src/lib/opbNavRetirement.ts",
    "worker/src/lib/strategyAtomicNavAdoption.ts",
    "worker/src/lib/strategyRouteNavAdoption.ts",
)

NG2_LOCK_UNIFICATION_PY_FILES: tuple[str, ...] = (
    "ml-controller/services/model_artifact_registry.py",
)

NG2_NON_DOMAIN_ALLOWLIST: tuple[dict[str, str], ...] = ()

# Exact runtime-constructed D1 SQL source snippets verified directly against production files
# on every catalog load so mutating ANY dynamic D1 condition in production fails RED immediately.
NG2_D1_RUNTIME_SOURCES: tuple[tuple[str, str, str], ...] = (
    (
        "ml-controller/services/paired_nav_l3_dispatch.py",
        "SELECT * FROM active8_ensemble_artifacts_v1 WHERE state='candidate' ",
        "prepare_candidate_requests candidate ensemble selector",
    ),
    (
        "ml-controller/services/paired_nav_l3_dispatch.py",
        "AND production_effect=0 AND julianday(created_at)<=julianday(?) ",
        "prepare_candidate_requests julianday cutoff",
    ),
    (
        "ml-controller/services/paired_nav_l3_dispatch.py",
        "AND knowledge_cutoff_date<=? ORDER BY created_at,artifact_id",
        "prepare_candidate_requests knowledge cutoff & ordering",
    ),
    (
        "ml-controller/services/paired_nav_l3_dispatch.py",
        "SELECT * FROM model_artifact_registry WHERE artifact_id IN (",
        "prepare_candidate_requests base artifact registry IN lookup",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "f'SELECT * FROM model_artifact_registry WHERE artifact_id IN ({slots})'",
        "load_committed_publication base artifact IN lookup",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "f'SELECT * FROM model_champion_pointers WHERE model_name IN ({slots})'",
        "load_committed_publication model champion pointers IN lookup",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "f'SELECT * FROM {store.PARTS} WHERE record_id=?'",
        "prepare_nav_adoption review parts lookup",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "('paired_nav_frozen_manifests_v1', 'prospective=1 AND signal_date<=?', [business_date])",
        "prepare_nav_adoption frozen manifests population scope",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "('paired_nav_lifecycle_closures_v1', '1=1', [])",
        "prepare_nav_adoption lifecycle closures population scope",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "f'SELECT COUNT(*) AS n FROM {table} WHERE {where}'",
        "prepare_nav_adoption population count query",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "f'SELECT CASE WHEN (SELECT COUNT(*) FROM {table} WHERE {where})=? '",
        "prepare_nav_adoption population guard query",
    ),
    (
        "ml-controller/services/active8_nav_adoption.py",
        "THEN 1 ELSE json('active8_nav_population_changed') END",
        "prepare_nav_adoption population guard abort reason",
    ),
    (
        "ml-controller/services/opb_nav_control.py",
        "WHERE p.model_name IN ('l4_alpha_ev','allocator_ev_fusion') ORDER BY p.model_name",
        "capture_nav_control EV serving mode query",
    ),
    (
        "ml-controller/services/opb_nav_serving_source.json",
        "WHERE m.singleton_id=1 AND a.cohort_id=m.cohort_id AND a.payload_checksum=m.payload_checksum",
        "opb_nav_serving_source.json formal_json join predicate",
    ),
    (
        "ml-controller/services/opb_nav_serving_source.json",
        "WHERE p.model_name='opb_arm_prior'",
        "opb_nav_serving_source.json control_snapshot_sql owner filter",
    ),
    (
        "worker/src/lib/strategyLearning.ts",
        "UPDATE selection_reference_snapshots_v1\n               SET strategy_challenger_affinity_version=?\n             WHERE signal_date=? AND producer_run_id=?",
        "loadDecisionGrid selection_reference_snapshots_v1 challenger version update",
    ),
    (
        "worker/src/lib/strategyLearning.ts",
        "UPDATE strategy_label_matrix_v4\n                 SET production_owner=?",
        "loadDecisionGrid strategy_label_matrix_v4 challenger affinity update",
    ),
)


@dataclass(frozen=True)
class Ng2DualSql:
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


def audit_ng2_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    errors: list[str] = []
    for rel in NG2_DEFERRED_PY_FILES:
        _, non_dom, unclass = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for item in unclass:
            errors.append(f"unclassified_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
        for item in non_dom:
            matched = any(
                e["file"] == item["file"] and e["sql_contains"] in item["sql"] and e.get("rationale", "").strip()
                for e in NG2_NON_DOMAIN_ALLOWLIST
            )
            if not matched:
                errors.append(f"unallowlisted_non_domain_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
    return errors


def audit_ng2_d1_runtime_sources(repo_root: Path = REPO_ROOT) -> list[str]:
    """Fail-closed check ensuring every runtime-assembled D1 SQL clause in production
    files still matches the catalog verbatim."""
    errors: list[str] = []
    for rel, snippet, label in NG2_D1_RUNTIME_SOURCES:
        fpath = repo_root / rel
        if not fpath.exists():
            errors.append(f"missing_source_file:{rel}")
            continue
        txt = fpath.read_text(encoding="utf-8-sig")
        if snippet not in txt:
            errors.append(f"d1_runtime_source_drift:{rel} ({label}): missing {snippet!r}")
    return errors


# ---------------------------------------------------------------------------
# 1. Pure Python AST extractor for PG SQL constants & builders (zero 3p deps)
# ---------------------------------------------------------------------------

def _extract_py_pg_exports(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    fpath = repo_root / rel_path
    src = fpath.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(fpath))

    ns: dict[str, Any] = {"__builtins__": __builtins__, "re": re}
    wanted_nodes: list[ast.stmt] = []

    def _is_relevant_name(name: str) -> bool:
        return (
            "PG_SQL" in name
            or "_PG_" in name
            or name.endswith("_COLS")
            or name.endswith("_SPECS")
            or (name.startswith("build_") and ("_pg_sql" in name or "_unified_lock_plan" in name))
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
    exec(code, ns)  # noqa: S102
    return {k: v for k, v in ns.items() if not k.startswith("__") and k != "re"}


# ---------------------------------------------------------------------------
# 2. Native Node `--experimental-transform-types` loader for Worker TS modules
#    (zero `worker/node_modules` required!)
# ---------------------------------------------------------------------------

_TS_LOADER_CACHE: dict[str, dict[str, Any]] = {}

_NODE_TS_DRIVER = r"""
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import module from 'node:module';

const ROOT = process.env.NG2_REPO_ROOT || process.cwd();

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

const sl = await load('worker/src/lib/strategyLearning.ts');
const pnpc = await load('worker/src/lib/pairedNavPromotionContext.ts');
const ersr = await load('worker/src/lib/expectedReturnServingRegistry.ts');
const onp = await load('worker/src/lib/opbNavPublication.ts');
const onr = await load('worker/src/lib/opbNavRetirement.ts');
const sana = await load('worker/src/lib/strategyAtomicNavAdoption.ts');
const srna = await load('worker/src/lib/strategyRouteNavAdoption.ts');

const out = {
  strategyLearning: {
    STRATEGY_LEARNING_V5_PROJECTION_LOCK_TIMEOUT_PG_SQL: sl.STRATEGY_LEARNING_V5_PROJECTION_LOCK_TIMEOUT_PG_SQL,
    STRATEGY_LEARNING_V5_PROJECTION_LOCK_RUN_PG_SQL: sl.STRATEGY_LEARNING_V5_PROJECTION_LOCK_RUN_PG_SQL,
    STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_HEADER_PG_SQL: sl.STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_HEADER_PG_SQL,
    STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_MATRIX_CELLS_PG_SQL: sl.STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_MATRIX_CELLS_PG_SQL,
    STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_REFERENCES_PG_SQL: sl.STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_REFERENCES_PG_SQL,
    STRATEGY_LEARNING_V5_PROJECTION_UPDATE_MATRIX_CELLS_PG_SQL: sl.STRATEGY_LEARNING_V5_PROJECTION_UPDATE_MATRIX_CELLS_PG_SQL,
    STRATEGY_LEARNING_V5_PROJECTION_UPDATE_REFERENCES_PG_SQL: sl.STRATEGY_LEARNING_V5_PROJECTION_UPDATE_REFERENCES_PG_SQL,
  },
  pairedNavPromotionContext: {
    CHAMPION_PROMOTION_LOCK_TIMEOUT_PG_SQL: pnpc.CHAMPION_PROMOTION_LOCK_TIMEOUT_PG_SQL,
    CHAMPION_PROMOTION_LOCK_ACTIVE8_BUNDLE_PG_SQL: pnpc.CHAMPION_PROMOTION_LOCK_ACTIVE8_BUNDLE_PG_SQL,
    CHAMPION_PROMOTION_LOCK_OWNER_PG_SQL: pnpc.CHAMPION_PROMOTION_LOCK_OWNER_PG_SQL,
    CHAMPION_PROMOTION_LOCK_NAV_ADOPTION_PG_SQL: pnpc.CHAMPION_PROMOTION_LOCK_NAV_ADOPTION_PG_SQL,
    CHAMPION_PROMOTION_LOCK_JOURNAL_PG_SQL: pnpc.CHAMPION_PROMOTION_LOCK_JOURNAL_PG_SQL,
    CHAMPION_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL: pnpc.CHAMPION_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
    CHAMPION_PROMOTION_LOCK_JOURNAL_FOR_SHARE_PG_SQL: pnpc.CHAMPION_PROMOTION_LOCK_JOURNAL_FOR_SHARE_PG_SQL,
    pointerShareSql1: pnpc.buildChampionPromotionLockPointersForSharePgSql(1),
    pointerShareSql2: pnpc.buildChampionPromotionLockPointersForSharePgSql(2),
    pointerShareSql3: pnpc.buildChampionPromotionLockPointersForSharePgSql(3),
    plans: {
      expected_return_l4: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'expected_return_serving', owner: 'l4_alpha_ev', journalPairIds: ['pair-l4'],
      }),
      expected_return_fusion: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'expected_return_serving', owner: 'allocator_ev_fusion', journalPairIds: ['pair-fusion'],
      }),
      opb_nav_publication: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'opb_nav_publication', owner: 'opb_arm_prior', journalPairIds: ['pair-opb'],
      }),
      opb_nav_retirement: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'opb_nav_retirement', owner: 'opb_arm_prior',
      }),
      strategy_atomic_nav_adoption: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'strategy_atomic_nav_adoption', owner: 'atomic_strategy', journalPairIds: ['pair-atomic'],
      }),
      strategy_route_nav_adoption: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'strategy_route_nav_adoption', owner: 'l15_route', journalPairIds: ['pair-route'],
      }),
      active8_bundle_promotion: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'active8_bundle_promotion', owner: 'LightGBM', extraOwners: ['ExtraTrees'], journalPairIds: ['pair-bundle'],
      }),
      model_single_promotion: pnpc.buildUnifiedChampionPromotionLockPlan({
        caller: 'model_single_promotion', owner: 'LightGBM',
      }),
    },
  },
  expectedReturnServingRegistry: {
    timeout: ersr.EXPECTED_RETURN_UNIFIED_LOCK_TIMEOUT_PG_SQL,
    active8_bundle: ersr.EXPECTED_RETURN_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL,
    owner: ersr.EXPECTED_RETURN_UNIFIED_LOCK_OWNER_PG_SQL,
    journal: ersr.EXPECTED_RETURN_UNIFIED_LOCK_JOURNAL_PG_SQL,
    active8_share: ersr.EXPECTED_RETURN_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
    pointers_share: ersr.EXPECTED_RETURN_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL,
    owner_keys_l4: ersr.expectedReturnUnifiedOwnerLockKeys('l4_alpha_ev'),
    owner_keys_fusion: ersr.expectedReturnUnifiedOwnerLockKeys('allocator_ev_fusion'),
  },
  opbNavPublication: {
    timeout: onp.OPB_NAV_PUB_UNIFIED_LOCK_TIMEOUT_PG_SQL,
    active8_bundle: onp.OPB_NAV_PUB_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL,
    owner: onp.OPB_NAV_PUB_UNIFIED_LOCK_OWNER_PG_SQL,
    journal: onp.OPB_NAV_PUB_UNIFIED_LOCK_JOURNAL_PG_SQL,
    active8_share: onp.OPB_NAV_PUB_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
    pointers_share: onp.OPB_NAV_PUB_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL,
    row_lock_registry: onp.OPB_NAV_PUB_UNIFIED_ROW_LOCK_REGISTRY_PG_SQL,
    row_lock_history: onp.OPB_NAV_PUB_UNIFIED_ROW_LOCK_HISTORY_PG_SQL,
    owner_keys: [...onp.OPB_NAV_PUB_UNIFIED_OWNER_LOCK_KEYS],
  },
  opbNavRetirement: {
    timeout: onr.OPB_NAV_RETIREMENT_UNIFIED_LOCK_TIMEOUT_PG_SQL,
    active8_bundle: onr.OPB_NAV_RETIREMENT_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL,
    owner: onr.OPB_NAV_RETIREMENT_UNIFIED_LOCK_OWNER_PG_SQL,
    active8_share: onr.OPB_NAV_RETIREMENT_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
    pointers_share: onr.OPB_NAV_RETIREMENT_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL,
    row_lock_registry: onr.OPB_NAV_RETIREMENT_UNIFIED_ROW_LOCK_REGISTRY_PG_SQL,
    row_lock_history: onr.OPB_NAV_RETIREMENT_UNIFIED_ROW_LOCK_HISTORY_PG_SQL,
    owner_keys: [...onr.OPB_NAV_RETIREMENT_UNIFIED_OWNER_LOCK_KEYS],
  },
  strategyAtomicNavAdoption: {
    timeout: sana.STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_TIMEOUT_PG_SQL,
    active8_bundle: sana.STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL,
    owner: sana.STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_OWNER_PG_SQL,
    nav_adoption: sana.STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_NAV_ADOPTION_PG_SQL,
    journal: sana.STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_JOURNAL_PG_SQL,
    active8_share: sana.STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
    pointers_share: sana.STRATEGY_ATOMIC_NAV_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL,
    row_lock_registry: sana.STRATEGY_ATOMIC_NAV_UNIFIED_ROW_LOCK_REGISTRY_PG_SQL,
    owner_keys: [...sana.STRATEGY_ATOMIC_NAV_UNIFIED_OWNER_LOCK_KEYS],
  },
  strategyRouteNavAdoption: {
    timeout: srna.STRATEGY_ROUTE_NAV_UNIFIED_LOCK_TIMEOUT_PG_SQL,
    active8_bundle: srna.STRATEGY_ROUTE_NAV_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL,
    owner: srna.STRATEGY_ROUTE_NAV_UNIFIED_LOCK_OWNER_PG_SQL,
    nav_adoption: srna.STRATEGY_ROUTE_NAV_UNIFIED_LOCK_NAV_ADOPTION_PG_SQL,
    journal: srna.STRATEGY_ROUTE_NAV_UNIFIED_LOCK_JOURNAL_PG_SQL,
    active8_share: srna.STRATEGY_ROUTE_NAV_UNIFIED_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL,
    pointers_share: srna.STRATEGY_ROUTE_NAV_UNIFIED_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL,
    row_lock_head: srna.STRATEGY_ROUTE_NAV_UNIFIED_ROW_LOCK_HEAD_PG_SQL,
    owner_keys: [...srna.STRATEGY_ROUTE_NAV_UNIFIED_OWNER_LOCK_KEYS],
  },
};

process.stdout.write(JSON.stringify(out));
"""


def _load_real_ts_exports(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    key = str(repo_root.resolve())
    cached = _TS_LOADER_CACHE.get(key)
    if cached is not None:
        return cached
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("node binary is required to load real TS PG-SQL exports")
    env = {**os.environ, "NG2_REPO_ROOT": key}
    proc = subprocess.run(
        [node_bin, "--experimental-transform-types", "--input-type=module", "-e", _NODE_TS_DRIVER],
        cwd=key,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"TS PG-SQL loader failed (exit={proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    data = json.loads(proc.stdout)
    _TS_LOADER_CACHE[key] = data
    return data


def _resolve_d1_in_list(raw_d1: str, count: int) -> str:
    """Resolve dynamic IN-list D1 SQL extracted from production code using real N placeholders."""
    slots = ",".join("?" for _ in range(count))
    if "{slots}" in raw_d1:
        return raw_d1.replace("{slots}", slots)
    # Concatenation pattern in paired_nav_l3_dispatch.py:
    # 'SELECT * FROM model_artifact_registry WHERE artifact_id IN (' + ','.join('?' for _ in ids) + ')'
    if "IN (" in raw_d1 and "IN (?" not in raw_d1:
        return re.sub(r"IN\s*\(\s*[^)]*\)", f"IN ({slots})", raw_d1)
    return raw_d1


def load_all_ng2_dual_sql(repo_root: Path = REPO_ROOT) -> list[Ng2DualSql]:
    """Load ALL 20 primary pending `learning` statements across the 6 deferred `new-grant` files."""
    drift_errs = audit_ng2_d1_runtime_sources(repo_root)
    if drift_errs:
        raise AssertionError(f"NG2 D1 runtime source drift detected: {drift_errs}")

    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in NG2_DEFERRED_PY_FILES}
    d1_maps = {
        rel: _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)[0]
        for rel in NG2_DEFERRED_PY_FILES
    }

    def _entry(
        rel: str,
        key: str,
        pg_sql: str,
        pg_symbol: str,
        *,
        d1_override: str | None = None,
        tables_override: tuple[str, ...] | None = None,
    ) -> Ng2DualSql:
        meta = d1_maps[rel][key]
        return Ng2DualSql(
            statement_key=key,
            domain=meta["domain"],
            file=rel,
            function=meta["function"],
            direction=meta["direction"],
            verb=meta["verb"],
            tables=tables_override if tables_override is not None else tuple(meta["tables"]),
            d1_sql=d1_override if d1_override is not None else meta["raw_sql"],
            pg_sql=pg_sql,
            pg_symbol=pg_symbol,
            variant="primary",
        )

    a8 = py_exports["ml-controller/services/active8_nav_adoption.py"]
    amr_ctl = py_exports["ml-controller/services/alpha_model_roster.py"]
    amr_svc = py_exports["ml-service/app/alpha_model_roster.py"]
    disp = py_exports["ml-controller/services/paired_nav_l3_dispatch.py"]
    pers = py_exports["ml-controller/services/persona_service.py"]
    opb = py_exports["ml-controller/services/opb_nav_control.py"]

    items: list[Ng2DualSql] = [
        # 1. ml-controller/services/alpha_model_roster.py (1)
        _entry(
            "ml-controller/services/alpha_model_roster.py",
            "learning:read:0c347b1e225ead4c",
            amr_ctl["ALPHA_MODEL_ROSTER_PUBLISHED_ORDER_PG_SQL"],
            "ALPHA_MODEL_ROSTER_PUBLISHED_ORDER_PG_SQL",
        ),
        # 2. ml-service/app/alpha_model_roster.py (1)
        _entry(
            "ml-service/app/alpha_model_roster.py",
            "learning:read:6ebd7717cb96f330",
            amr_svc["ALPHA_MODEL_ROSTER_PUBLISHED_ORDER_PG_SQL"],
            "ALPHA_MODEL_ROSTER_PUBLISHED_ORDER_PG_SQL",
        ),
        # 3. ml-controller/services/paired_nav_l3_dispatch.py (2)
        _entry(
            "ml-controller/services/paired_nav_l3_dispatch.py",
            "learning:read:28951e6732557b0f",
            disp["PAIRED_NAV_L3_DISPATCH_CANDIDATE_ENSEMBLES_PG_SQL"],
            "PAIRED_NAV_L3_DISPATCH_CANDIDATE_ENSEMBLES_PG_SQL",
        ),
        _entry(
            "ml-controller/services/paired_nav_l3_dispatch.py",
            "learning:read:14a161ee5c856cd4",
            disp["build_paired_nav_l3_dispatch_base_registry_pg_sql"](2),
            "build_paired_nav_l3_dispatch_base_registry_pg_sql(2)",
            d1_override="SELECT * FROM model_artifact_registry WHERE artifact_id IN (?,?)",
        ),
        # 4. ml-controller/services/persona_service.py (1)
        _entry(
            "ml-controller/services/persona_service.py",
            "learning:write:9572e23fd39c80ef",
            pers["PERSONA_OPINIONS_UPSERT_PG_SQL"],
            "PERSONA_OPINIONS_UPSERT_PG_SQL",
        ),
        # 5. ml-controller/services/active8_nav_adoption.py (12)
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:4fe1d385a3e505cb",
            a8["ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:a7a666d703167389",
            a8["ACTIVE8_NAV_ADOPTION_ENSEMBLE_ARTIFACT_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_ENSEMBLE_ARTIFACT_PG_SQL",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:95ad94add5959d7e",
            a8["build_active8_nav_adoption_base_registry_pg_sql"](2),
            "build_active8_nav_adoption_base_registry_pg_sql(2)",
            d1_override="SELECT * FROM model_artifact_registry WHERE artifact_id IN (?,?)",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:344b6c94a3eaf59c",
            a8["build_active8_nav_adoption_model_pointers_pg_sql"](2),
            "build_active8_nav_adoption_model_pointers_pg_sql(2)",
            d1_override="SELECT * FROM model_champion_pointers WHERE model_name IN (?,?)",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:66909686e3200dca",
            a8["ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:b8629ff587474ef3",
            a8["ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:2f5abfe1a3dbbe35",
            a8["ACTIVE8_NAV_ADOPTION_ENSEMBLE_ARTIFACT_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_ENSEMBLE_ARTIFACT_PG_SQL",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:96e310c411b8e8da",
            a8["ACTIVE8_NAV_ADOPTION_REVIEW_PARTS_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_REVIEW_PARTS_PG_SQL",
            d1_override="SELECT * FROM paired_nav_review_parts_v1 WHERE record_id=?",
            tables_override=("paired_nav_review_parts_v1",),
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:bfd27d2cf59f9e1d",
            a8["build_active8_nav_adoption_population_count_pg_sql"]("paired_nav_frozen_manifests_v1"),
            "build_active8_nav_adoption_population_count_pg_sql('paired_nav_frozen_manifests_v1')",
            d1_override="SELECT COUNT(*) AS n FROM paired_nav_frozen_manifests_v1 WHERE prospective=1 AND signal_date<=?",
            tables_override=("paired_nav_frozen_manifests_v1",),
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:f5281522faf3aa18",
            a8["build_active8_nav_adoption_population_guard_pg_sql"]("paired_nav_frozen_manifests_v1"),
            "build_active8_nav_adoption_population_guard_pg_sql('paired_nav_frozen_manifests_v1')",
            d1_override=(
                "SELECT CASE WHEN (SELECT COUNT(*) FROM paired_nav_frozen_manifests_v1 "
                "WHERE prospective=1 AND signal_date<=?)=? "
                "THEN 1 ELSE json('active8_nav_population_changed') END"
            ),
            tables_override=("paired_nav_frozen_manifests_v1",),
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:dd813e5c31311620",
            a8["ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_ENSEMBLE_POINTER_PG_SQL",
        ),
        _entry(
            "ml-controller/services/active8_nav_adoption.py",
            "learning:read:55adcd332637cbae",
            a8["ACTIVE8_NAV_ADOPTION_ENSEMBLE_ARTIFACT_PG_SQL"],
            "ACTIVE8_NAV_ADOPTION_ENSEMBLE_ARTIFACT_PG_SQL",
        ),
        # 6. ml-controller/services/opb_nav_control.py (3)
        _entry(
            "ml-controller/services/opb_nav_control.py",
            "learning:read:36e17cf724644198",
            opb["OPB_NAV_CONTROL_EV_MODES_PG_SQL"],
            "OPB_NAV_CONTROL_EV_MODES_PG_SQL",
        ),
        _entry(
            "ml-controller/services/opb_nav_control.py",
            "learning:read:6582332439654f72",
            opb["OPB_NAV_CONTROL_ENSEMBLE_POINTER_PG_SQL"],
            "OPB_NAV_CONTROL_ENSEMBLE_POINTER_PG_SQL",
        ),
        _entry(
            "ml-controller/services/opb_nav_control.py",
            "learning:read:1ca84aaf680be4d3",
            opb["OPB_NAV_CONTROL_ENSEMBLE_ARTIFACT_PG_SQL"],
            "OPB_NAV_CONTROL_ENSEMBLE_ARTIFACT_PG_SQL",
        ),
    ]
    return items


def load_ng2_secondary_variants(repo_root: Path = REPO_ROOT) -> list[Ng2DualSql]:
    """Secondary dynamic variants, JSON-loaded CONTROL_SQL/ev_fence_sql, and Card #954 Item 1
    `strategyLearning.ts` `loadDecisionGrid` writes."""
    a8 = _extract_py_pg_exports("ml-controller/services/active8_nav_adoption.py", repo_root)
    opb = _extract_py_pg_exports("ml-controller/services/opb_nav_control.py", repo_root)
    opb_json = json.loads(
        (repo_root / "ml-controller/services/opb_nav_serving_source.json").read_text(encoding="utf-8")
    )
    control_d1_sql = opb_json["control_snapshot_sql"].replace("__EV_FENCE__", opb_json["ev_fence_sql"])
    ev_fence_d1_sql = opb_json["ev_fence_sql"]

    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    sl_d1_map, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/strategyLearning.ts", tables_by_domain, domains_by_table, repo_root
    )
    ts = _load_real_ts_exports(repo_root)["strategyLearning"]

    return [
        Ng2DualSql(
            statement_key="learning:read:bfd27d2cf59f9e1d:closures",
            domain="learning",
            file="ml-controller/services/active8_nav_adoption.py",
            function="prepare_nav_adoption",
            direction="read",
            verb="SELECT",
            tables=("paired_nav_lifecycle_closures_v1",),
            d1_sql="SELECT COUNT(*) AS n FROM paired_nav_lifecycle_closures_v1 WHERE 1=1",
            pg_sql=a8["build_active8_nav_adoption_population_count_pg_sql"]("paired_nav_lifecycle_closures_v1"),
            pg_symbol="build_active8_nav_adoption_population_count_pg_sql('paired_nav_lifecycle_closures_v1')",
            variant="secondary",
        ),
        Ng2DualSql(
            statement_key="learning:read:f5281522faf3aa18:closures",
            domain="learning",
            file="ml-controller/services/active8_nav_adoption.py",
            function="prepare_nav_adoption",
            direction="read",
            verb="SELECT",
            tables=("paired_nav_lifecycle_closures_v1",),
            d1_sql=(
                "SELECT CASE WHEN (SELECT COUNT(*) FROM paired_nav_lifecycle_closures_v1 WHERE 1=1)=? "
                "THEN 1 ELSE json('active8_nav_population_changed') END"
            ),
            pg_sql=a8["build_active8_nav_adoption_population_guard_pg_sql"]("paired_nav_lifecycle_closures_v1"),
            pg_symbol="build_active8_nav_adoption_population_guard_pg_sql('paired_nav_lifecycle_closures_v1')",
            variant="secondary",
        ),
        Ng2DualSql(
            statement_key="learning:read:opb_nav_control_ev_fence_json",
            domain="learning",
            file="ml-controller/services/opb_nav_control.py",
            function="capture_nav_control",
            direction="read",
            verb="SELECT",
            tables=(
                "model_champion_pointers",
                "model_artifact_registry",
                "expected_return_artifact_payloads",
                "expected_return_owner_state_v2",
                "expected_return_forward_guard_state",
            ),
            d1_sql=ev_fence_d1_sql,
            pg_sql=opb["OPB_NAV_CONTROL_EV_FENCE_PG_SQL"],
            pg_symbol="OPB_NAV_CONTROL_EV_FENCE_PG_SQL",
            variant="secondary",
        ),
        Ng2DualSql(
            statement_key="learning:read:opb_nav_control_snapshot_json",
            domain="learning",
            file="ml-controller/services/opb_nav_control.py",
            function="capture_nav_control",
            direction="read",
            verb="SELECT",
            tables=(
                "model_champion_pointers",
                "model_artifact_registry",
                "model_champion_history",
                "active8_ensemble_pointer_v1",
                "active8_ensemble_artifacts_v1",
                "expected_return_artifact_payloads",
                "expected_return_owner_state_v2",
                "expected_return_forward_guard_state",
            ),
            d1_sql=control_d1_sql,
            pg_sql=opb["OPB_NAV_CONTROL_SNAPSHOT_PG_SQL"],
            pg_symbol="OPB_NAV_CONTROL_SNAPSHOT_PG_SQL",
            variant="secondary",
        ),
        # Card #954 closure Item 1: strategyLearning.ts loadDecisionGrid writes
        Ng2DualSql(
            statement_key="learning:write:a9df8884cc9f99c8",
            domain="learning",
            file="worker/src/lib/strategyLearning.ts",
            function="loadDecisionGrid",
            direction="write",
            verb="UPDATE",
            tables=("selection_reference_snapshots_v1",),
            d1_sql=sl_d1_map["learning:write:a9df8884cc9f99c8"]["raw_sql"],
            pg_sql=ts["STRATEGY_LEARNING_V5_PROJECTION_UPDATE_REFERENCES_PG_SQL"],
            pg_symbol="STRATEGY_LEARNING_V5_PROJECTION_UPDATE_REFERENCES_PG_SQL",
            variant="secondary",
        ),
        Ng2DualSql(
            statement_key="learning:write:432a6492c9c358fb",
            domain="learning",
            file="worker/src/lib/strategyLearning.ts",
            function="loadDecisionGrid",
            direction="write",
            verb="UPDATE",
            tables=("strategy_label_matrix_v4",),
            d1_sql=sl_d1_map["learning:write:432a6492c9c358fb"]["raw_sql"],
            pg_sql=ts["STRATEGY_LEARNING_V5_PROJECTION_UPDATE_MATRIX_CELLS_PG_SQL"],
            pg_symbol="STRATEGY_LEARNING_V5_PROJECTION_UPDATE_MATRIX_CELLS_PG_SQL",
            variant="secondary",
        ),
    ]


def load_ng2_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Load real lock SQL constants & unified lock plans from all NG2 Python & TS files."""
    ts = _load_real_ts_exports(repo_root)
    a8 = _extract_py_pg_exports("ml-controller/services/active8_nav_adoption.py", repo_root)
    mar = _extract_py_pg_exports("ml-controller/services/model_artifact_registry.py", repo_root)
    return {
        "strategy_learning_v5_projection": {
            "timeout": ts["strategyLearning"]["STRATEGY_LEARNING_V5_PROJECTION_LOCK_TIMEOUT_PG_SQL"],
            "advisory": ts["strategyLearning"]["STRATEGY_LEARNING_V5_PROJECTION_LOCK_RUN_PG_SQL"],
            "row_lock_header": ts["strategyLearning"]["STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_HEADER_PG_SQL"],
            "row_lock_matrix_cells": ts["strategyLearning"]["STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_MATRIX_CELLS_PG_SQL"],
            "row_lock_references": ts["strategyLearning"]["STRATEGY_LEARNING_V5_PROJECTION_ROW_LOCK_REFERENCES_PG_SQL"],
        },
        "paired_nav_promotion_ssot": ts["pairedNavPromotionContext"],
        "expected_return_serving": ts["expectedReturnServingRegistry"],
        "opb_nav_publication": ts["opbNavPublication"],
        "opb_nav_retirement": ts["opbNavRetirement"],
        "strategy_atomic_nav_adoption": ts["strategyAtomicNavAdoption"],
        "strategy_route_nav_adoption": ts["strategyRouteNavAdoption"],
        "active8_nav_adoption": {
            "timeout": a8["ACTIVE8_NAV_ADOPTION_LOCK_TIMEOUT_PG_SQL"],
            "active8_bundle": a8["ACTIVE8_NAV_ADOPTION_LOCK_BUNDLE_PG_SQL"],
            "owner": a8["ACTIVE8_NAV_ADOPTION_LOCK_OWNER_PG_SQL"],
            "journal": a8["ACTIVE8_NAV_ADOPTION_LOCK_JOURNAL_PG_SQL"],
            "active8_share": a8["ACTIVE8_NAV_ADOPTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL"],
            "review_record_share": a8["ACTIVE8_NAV_ADOPTION_LOCK_REVIEW_RECORD_FOR_SHARE_PG_SQL"],
            "manifests_share": a8["ACTIVE8_NAV_ADOPTION_LOCK_MANIFESTS_FOR_SHARE_PG_SQL"],
            "closures_share": a8["ACTIVE8_NAV_ADOPTION_LOCK_CLOSURES_FOR_SHARE_PG_SQL"],
        },
        "model_artifact_registry": {
            "timeout": mar["MODEL_REGISTRY_UNIFIED_LOCK_TIMEOUT_PG_SQL"],
            "active8_bundle": mar["MODEL_REGISTRY_UNIFIED_LOCK_ACTIVE8_BUNDLE_PG_SQL"],
            "owner": mar["MODEL_REGISTRY_UNIFIED_LOCK_OWNER_PG_SQL"],
            "journal": mar["MODEL_REGISTRY_UNIFIED_LOCK_JOURNAL_PG_SQL"],
            "row_lock_active8_pointer": mar["MODEL_REGISTRY_UNIFIED_ROW_LOCK_ACTIVE8_POINTER_PG_SQL"],
            "row_lock_registry": mar["MODEL_REGISTRY_UNIFIED_ROW_LOCK_REGISTRY_PG_SQL"],
            "row_lock_history": mar["MODEL_REGISTRY_UNIFIED_ROW_LOCK_HISTORY_PG_SQL"],
            "plan_bundle": mar["build_model_registry_unified_lock_plan"](
                model_names=["LightGBM", "ExtraTrees"], journal_pair_ids=["pair-bundle"]
            ),
            "plan_single": mar["build_model_registry_unified_lock_plan"](
                model_names=["LightGBM"]
            ),
        },
    }


def build_ng2_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    items = [*load_all_ng2_dual_sql(repo_root), *load_ng2_secondary_variants(repo_root)]
    entries = {item.statement_key: (item.d1_sql, item.pg_sql) for item in items}
    # Every per-file lock constant / lock plan is pinned too, so a dropped FOR SHARE / FOR UPDATE fails offline.
    for caller, values in load_ng2_lock_sql(repo_root).items():
        for name, value in values.items():
            text = value if isinstance(value, str) else json.dumps(value, sort_keys=True)
            entries[f"lock:{caller}:{name}"] = ("", text)
    return entries
