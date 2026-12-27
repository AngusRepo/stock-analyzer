#!/usr/bin/env python3
"""Card #798 PR-A (G1): Single-source, stdlib-only dual-SQL catalog for all 3 statements
in `worker/src/lib/retentionSourceRelease.ts`.

Zero copy-pasted production SQL, zero third-party runtime dependencies (works BOTH
WITHOUT and WITH `worker/node_modules`):
  1. Live D1 SQL is extracted directly from `worker/src/lib/retentionSourceRelease.ts`
     using `inventory_all_sql.py` statement_key digests so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json`.
  2. Live PG-native SQL constants, builders, and 7-step transaction plans are executed
     directly from `worker/src/lib/retentionSourceRelease.ts` via Node's built-in
     `--experimental-transform-types` + `module.registerHooks`.
"""
from __future__ import annotations

import hashlib
import json
import os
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

TARGET_FILE = "worker/src/lib/retentionSourceRelease.ts"

INV_KEY_META_SHADOW_COLD_STATS = "learning:write:8cc713cc4e183ac9"
INV_KEY_SELECT_RECEIPT = "multi_domain:read:e13ea336a0d9a300"
INV_KEY_INSERT_RECEIPT = "multi_domain:write:7e3f6e3a8141ef7a"

EXPECTED_INVENTORY_KEYS: frozenset[str] = frozenset(
    {
        INV_KEY_META_SHADOW_COLD_STATS,
        INV_KEY_SELECT_RECEIPT,
        INV_KEY_INSERT_RECEIPT,
    }
)

ALL_DOMAINS: tuple[str, ...] = (
    "core",
    "execution",
    "learning",
    "market",
    "ops",
    "paper",
    "research",
)

# 5 domains with Worker PG retention-delete eligibility.
# `core` has zero retention-delete policies; `execution` (`broker_execution_*`) is skipped in PG
# mode and exclusively owned by `sv_gateway` (Card #1011 / W4).
PG_DELETE_ELIGIBLE_DOMAINS: tuple[str, ...] = (
    "learning",
    "market",
    "ops",
    "paper",
    "research",
)

# Representative concrete tables across the 5 PG retention-delete-eligible domains.
DOMAIN_SAMPLE_SPEC: dict[str, dict[str, Any]] = {
    "learning": {
        "datasetId": "meta_shadow_decisions",
        "deleteTable": "meta_shadow_decisions",
        "pgKeyColumn": "legacy_rowid",
        "dateExpression": "meta_shadow_decisions.business_date",
        "eligibilitySql": "meta_shadow_decisions.counterfactual_reward IS NOT NULL",
        "sampleRow": {
            "__cursor_key": 1,
            "__archive_date": "2024-01-02",
            "decision_id": "dec-1",
            "policy_id": "pol-a",
            "business_date": "2024-01-02",
            "counterfactual_reward": 0.5,
            "created_at": "2024-01-02 10:00:00",
        },
    },
    "market": {
        "datasetId": "theme_signals",
        "deleteTable": "theme_signals",
        "pgKeyColumn": "id",
        "dateExpression": "theme_signals.date",
        "eligibilitySql": "1=1",
        "releasedDateFloor": True,
        "sampleRow": {
            "__cursor_key": 1,
            "__archive_date": "2024-01-02",
            "id": 1,
            "date": "2024-01-02",
            "concept": "ai-server",
            "source": "news",
            "score": 0.85,
        },
    },
    "ops": {
        "datasetId": "screener_funnel_items",
        "deleteTable": "screener_funnel_items",
        "pgKeyColumn": "id",
        "dateExpression": "screener_funnel_items.date",
        "eligibilitySql": "1=1",
        "sampleRow": {
            "__cursor_key": 1,
            "__archive_date": "2024-01-02",
            "id": 1,
            "date": "2024-01-02",
            "symbol": "2330",
        },
    },
    "paper": {
        "datasetId": "exit_shadow_log",
        "deleteTable": "exit_shadow_log",
        "pgKeyColumn": "id",
        "dateExpression": "exit_shadow_log.date",
        "eligibilitySql": "1=1",
        "sampleRow": {
            "__cursor_key": 1,
            "__archive_date": "2024-01-02",
            "id": 1,
            "ts": "2024-01-02 09:00:00",
            "date": "2024-01-02",
            "symbol": "2330",
        },
    },
    "research": {
        "datasetId": "backtest_results",
        "deleteTable": "backtest_results",
        "pgKeyColumn": "id",
        "dateExpression": "backtest_results.run_date",
        "eligibilitySql": "1=1",
        "sampleRow": {
            "__cursor_key": 1,
            "__archive_date": "2024-01-02",
            "id": 1,
            "run_date": "2024-01-02",
            "strategy": "momentum",
        },
    },
}


@dataclass(frozen=True)
class RetentionSourceReleaseDualSql:
    statement_key: str
    inventory_key: str
    case_key: str
    domain: str
    file: str
    function: str
    direction: str
    verb: str
    tables: tuple[str, ...]
    pg_symbol: str
    d1_sql: str
    pg_sql: str


_D1_CACHE: dict[tuple[str, str], dict[str, dict[str, Any]]] = {}
_TS_CACHE: dict[tuple[str, str], dict[str, Any]] = {}


def extract_live_d1_statements(repo_root: Path = REPO_ROOT) -> dict[str, dict[str, Any]]:
    """Extract all 3 live D1 statements directly from `worker/src/lib/retentionSourceRelease.ts`."""
    fpath = repo_root / TARGET_FILE
    txt = fpath.read_text(encoding="utf-8-sig")
    digest_key = (str(repo_root.resolve()), hashlib.sha256(txt.encode("utf-8")).hexdigest())
    cached = _D1_CACHE.get(digest_key)
    if cached is not None:
        return cached

    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    extracted = inv._extract_ts_sql_literals(txt, TARGET_FILE)
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    out: dict[str, dict[str, Any]] = {}
    for fn_name, raw_sql in extracted:
        if inv._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv._determine_direction_and_verb(norm_sql)
        domain, domains_list, tables, is_dynamic = inv._extract_tables_and_domains(
            TARGET_FILE, norm_sql, tables_by_domain, domains_by_table
        )
        if domain in {"non_domain_allowlisted", "unclassified"}:
            continue
        sig_base = (TARGET_FILE, fn_name, direction, norm_sql)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{TARGET_FILE}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        out[stmt_key] = {
            "statement_key": stmt_key,
            "domain": domain,
            "domains": domains_list,
            "file": TARGET_FILE,
            "function": fn_name,
            "direction": direction,
            "verb": verb,
            "tables": tuple(tables),
            "dynamic": is_dynamic,
            "raw_sql": raw_sql,
        }
    _D1_CACHE[digest_key] = out
    return out


_NODE_TS_DRIVER = r"""
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import module from 'node:module';

const ROOT = process.env.CARD798_REPO_ROOT || process.cwd();
const SAMPLES = JSON.parse(process.env.CARD798_SAMPLES_JSON || '{}');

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

const mod = await import(pathToFileURL(path.resolve(ROOT, 'worker/src/lib/retentionSourceRelease.ts')).href);

const allDomains = ['core', 'execution', 'learning', 'market', 'ops', 'paper', 'research'];
const deleteDomains = ['learning', 'market', 'ops', 'paper', 'research'];
const selectReceiptByDomain = {};
const atomicDeleteByDomain = {};
const planByDomain = {};

for (const dom of allDomains) {
  selectReceiptByDomain[dom] = mod.buildSelectSourceReleaseReceiptPg(dom);
}
for (const dom of deleteDomains) {
  const spec = SAMPLES[dom];
  const source = {
    datasetId: spec.datasetId,
    sourceDomain: dom,
    fromSql: spec.deleteTable,
    selectSql: `${spec.deleteTable}.*`,
    keyExpression: `${spec.deleteTable}.rowid`,
    dateExpression: spec.dateExpression,
    eligibilitySql: spec.eligibilitySql,
    deleteTable: spec.deleteTable,
    deleteKeyColumn: 'rowid',
    releasedDateFloor: Boolean(spec.releasedDateFloor),
  };
  const rows = [spec.sampleRow];
  const opts = { pgKeyColumn: spec.pgKeyColumn };
  atomicDeleteByDomain[dom] = mod.buildAtomicDeleteAndReleaseReceiptPg(source, rows, opts);
  planByDomain[dom] = mod.buildRetentionSourceReleasePlanPg(source, rows, opts);
}

// Also extract strategy_decision_log floor-enabled learning plan.
const decisionLogSource = {
  datasetId: 'strategy_decision_log',
  sourceDomain: 'learning',
  fromSql: 'strategy_decision_log',
  selectSql: 'strategy_decision_log.*',
  keyExpression: 'strategy_decision_log.rowid',
  dateExpression: 'strategy_decision_log.date',
  eligibilitySql: '1=1',
  deleteTable: 'strategy_decision_log',
  deleteKeyColumn: 'rowid',
  releasedDateFloor: true,
};
const decisionLogPlan = mod.buildRetentionSourceReleasePlanPg(
  decisionLogSource,
  [{
    __cursor_key: 1,
    __archive_date: '2024-01-02',
    decision_id: 'd-1',
    date: '2024-01-02',
    symbol: '2330',
    strategy_id: 's1',
    strategy_version: 'v1',
    strategy_status: 'active',
    alpha_bucket: 'core',
    matched: 1,
    reason_code: 'ok',
  }],
);

const out = {
  txOrder: [...mod.RETENTION_SOURCE_RELEASE_TX_ORDER_PG],
  locks: {
    lockTimeoutSql: mod.RETENTION_SOURCE_RELEASE_LOCK_TIMEOUT_PG_SQL,
    advisoryLockSql: mod.RETENTION_SOURCE_RELEASE_ADVISORY_LOCK_PG_SQL,
    learningFloorLockSql: mod.RETENTION_SOURCE_RELEASE_LEARNING_FLOOR_LOCK_PG_SQL,
    marketFloorLockSql: mod.RETENTION_SOURCE_RELEASE_MARKET_FLOOR_LOCK_PG_SQL,
    metaShadowRowLockSql: mod.RETENTION_META_SHADOW_COLD_STATS_ROW_LOCK_PG_SQL,
    learningFloorGuardShareSql: mod.buildRetentionSourceReleaseFloorGuardSharePg('learning'),
    marketFloorGuardShareSql: mod.buildRetentionSourceReleaseFloorGuardSharePg('market'),
    learningRaiseFloorSql: mod.buildRetentionSourceReleaseRaiseFloorPg('learning'),
    marketRaiseFloorSql: mod.buildRetentionSourceReleaseRaiseFloorPg('market'),
    decisionLogTableLockSql: mod.buildRetentionSourceReleaseTableLockPg('learning', 'strategy_decision_log'),
    themeSignalsTableLockSql: mod.buildRetentionSourceReleaseTableLockPg('market', 'theme_signals'),
  },
  rowLockAllowlist: mod.PG_SOURCE_RELEASE_ROW_LOCK_SQL_BY_TARGET,
  tableLockAllowlist: mod.PG_SOURCE_RELEASE_TABLE_LOCK_SQL_BY_TARGET,
  floorGuardShareAllowlist: mod.PG_SOURCE_RELEASE_FLOOR_GUARD_SHARE_SQL_BY_DOMAIN,
  metaShadowColdStatsUpsertSql: mod.META_SHADOW_COLD_STATS_UPSERT_PG_SQL,
  selectReceiptByDomain,
  atomicDeleteByDomain,
  planByDomain,
  decisionLogPlan,
};

process.stdout.write(JSON.stringify(out));
"""


def extract_live_ts_pg_bundle(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Execute live `worker/src/lib/retentionSourceRelease.ts` via Node built-in TS transform (no node_modules)."""
    fpath = repo_root / TARGET_FILE
    digest_key = (
        str(repo_root.resolve()),
        hashlib.sha256(fpath.read_bytes()).hexdigest(),
    )
    cached = _TS_CACHE.get(digest_key)
    if cached is not None:
        return cached

    env = dict(os.environ)
    env["CARD798_REPO_ROOT"] = str(repo_root.resolve())
    env["CARD798_SAMPLES_JSON"] = json.dumps(DOMAIN_SAMPLE_SPEC)
    proc = subprocess.run(
        ["node", "--experimental-transform-types", "--input-type=module", "-e", _NODE_TS_DRIVER],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Node TS extractor failed (rc={proc.returncode}):\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
        )
    data = json.loads(proc.stdout)
    _TS_CACHE[digest_key] = data
    return data


def build_live_plan_for_source(
    source: dict[str, Any],
    rows: list[dict[str, Any]],
    opts: dict[str, Any] | None = None,
    repo_root: Path = REPO_ROOT,
) -> dict[str, Any]:
    """Invoke live `buildRetentionSourceReleasePlanPg` in `retentionSourceRelease.ts` for arbitrary test rows."""
    driver = r"""
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import module from 'node:module';

const ROOT = process.env.CARD798_REPO_ROOT;
const PAYLOAD = JSON.parse(process.env.CARD798_PAYLOAD_JSON);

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

const mod = await import(pathToFileURL(path.resolve(ROOT, 'worker/src/lib/retentionSourceRelease.ts')).href);
const plan = mod.buildRetentionSourceReleasePlanPg(PAYLOAD.source, PAYLOAD.rows, PAYLOAD.opts || undefined);
process.stdout.write(JSON.stringify(plan));
"""
    env = dict(os.environ)
    env["CARD798_REPO_ROOT"] = str(repo_root.resolve())
    env["CARD798_PAYLOAD_JSON"] = json.dumps({"source": source, "rows": rows, "opts": opts})
    proc = subprocess.run(
        ["node", "--experimental-transform-types", "--input-type=module", "-e", driver],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"buildRetentionSourceReleasePlanPg failed: {proc.stderr or proc.stdout}")
    return json.loads(proc.stdout)


def call_live_lock_builder(
    fn_name: str,
    args: list[Any],
    repo_root: Path = REPO_ROOT,
) -> str:
    """Invoke a live PG lock builder in `retentionSourceRelease.ts` (for fail-closed allowlist tests)."""
    driver = r"""
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import module from 'node:module';

const ROOT = process.env.CARD798_REPO_ROOT;
const PAYLOAD = JSON.parse(process.env.CARD798_PAYLOAD_JSON);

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

const mod = await import(pathToFileURL(path.resolve(ROOT, 'worker/src/lib/retentionSourceRelease.ts')).href);
const out = mod[PAYLOAD.fn](...PAYLOAD.args);
process.stdout.write(JSON.stringify(out));
"""
    env = dict(os.environ)
    env["CARD798_REPO_ROOT"] = str(repo_root.resolve())
    env["CARD798_PAYLOAD_JSON"] = json.dumps({"fn": fn_name, "args": args})
    proc = subprocess.run(
        ["node", "--experimental-transform-types", "--input-type=module", "-e", driver],
        cwd=str(repo_root),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"{fn_name} failed: {proc.stderr or proc.stdout}")
    return json.loads(proc.stdout)


def load_all_retention_source_release_dual_sql(
    repo_root: Path = REPO_ROOT,
) -> dict[str, RetentionSourceReleaseDualSql]:
    """Load all 13 concrete dual-SQL pairs covering 100% of the 3 statements in `retentionSourceRelease.ts`."""
    d1_map = extract_live_d1_statements(repo_root)
    missing = EXPECTED_INVENTORY_KEYS - set(d1_map.keys())
    if missing:
        raise KeyError(f"Missing expected D1 statements in {TARGET_FILE}: {sorted(missing)}")
    ts_bundle = extract_live_ts_pg_bundle(repo_root)

    out: dict[str, RetentionSourceReleaseDualSql] = {}

    # 1. Statement 1: learning:write:8cc713cc4e183ac9 (meta_shadow_cold_stats_v1 rollup)
    m_d1 = d1_map[INV_KEY_META_SHADOW_COLD_STATS]
    out[INV_KEY_META_SHADOW_COLD_STATS] = RetentionSourceReleaseDualSql(
        statement_key=INV_KEY_META_SHADOW_COLD_STATS,
        inventory_key=INV_KEY_META_SHADOW_COLD_STATS,
        case_key=INV_KEY_META_SHADOW_COLD_STATS,
        domain="learning",
        file=TARGET_FILE,
        function=m_d1["function"],
        direction="write",
        verb=m_d1["verb"],
        tables=m_d1["tables"],
        pg_symbol="META_SHADOW_COLD_STATS_UPSERT_PG_SQL",
        d1_sql=m_d1["raw_sql"],
        pg_sql=ts_bundle["metaShadowColdStatsUpsertSql"],
    )

    # 2. Statement 2: multi_domain:read:e13ea336a0d9a300 across all 7 domains
    r_d1 = d1_map[INV_KEY_SELECT_RECEIPT]
    for dom in ALL_DOMAINS:
        tbl = f"{dom}_retention_releases_v1"
        concrete_d1 = r_d1["raw_sql"].replace("${table}", tbl)
        case_key = f"{INV_KEY_SELECT_RECEIPT}:{dom}"
        out[case_key] = RetentionSourceReleaseDualSql(
            statement_key=case_key,
            inventory_key=INV_KEY_SELECT_RECEIPT,
            case_key=case_key,
            domain=dom,
            file=TARGET_FILE,
            function=r_d1["function"],
            direction="read",
            verb=r_d1["verb"],
            tables=(tbl,),
            pg_symbol=f"buildSelectSourceReleaseReceiptPg('{dom}')",
            d1_sql=concrete_d1,
            pg_sql=ts_bundle["selectReceiptByDomain"][dom],
        )

    # 3. Statement 3: multi_domain:write:7e3f6e3a8141ef7a across all 5 PG retention-delete-eligible domains
    w_d1 = d1_map[INV_KEY_INSERT_RECEIPT]
    for dom in PG_DELETE_ELIGIBLE_DOMAINS:
        tbl = f"{dom}_retention_releases_v1"
        concrete_d1 = w_d1["raw_sql"].replace("${table}", tbl)
        case_key = f"{INV_KEY_INSERT_RECEIPT}:{dom}"
        out[case_key] = RetentionSourceReleaseDualSql(
            statement_key=case_key,
            inventory_key=INV_KEY_INSERT_RECEIPT,
            case_key=case_key,
            domain=dom,
            file=TARGET_FILE,
            function=w_d1["function"],
            direction="write",
            verb=w_d1["verb"],
            tables=(tbl, DOMAIN_SAMPLE_SPEC[dom]["deleteTable"]),
            pg_symbol=f"buildAtomicDeleteAndReleaseReceiptPg('{dom}')",
            d1_sql=concrete_d1,
            pg_sql=ts_bundle["atomicDeleteByDomain"][dom]["sql"],
        )

    return out


def load_retention_source_release_locks(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    ts_bundle = extract_live_ts_pg_bundle(repo_root)
    return {
        "tx_order": ts_bundle["txOrder"],
        "locks": ts_bundle["locks"],
        "row_lock_allowlist": ts_bundle["rowLockAllowlist"],
        "table_lock_allowlist": ts_bundle["tableLockAllowlist"],
        "floor_guard_share_allowlist": ts_bundle["floorGuardShareAllowlist"],
        "row_locks_by_domain": {
            dom: ts_bundle["atomicDeleteByDomain"][dom]["rowLockSql"] for dom in PG_DELETE_ELIGIBLE_DOMAINS
        },
        "verify_by_domain": {
            dom: ts_bundle["planByDomain"][dom]["verifySql"] for dom in PG_DELETE_ELIGIBLE_DOMAINS
        },
        "decision_log_plan": ts_bundle["decisionLogPlan"],
    }


def build_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Deterministic `(d1_sql, pg_sql)` lockfile entries covering all 13 pairs + all 55 static lock SQLs."""
    dual = load_all_retention_source_release_dual_sql(repo_root)
    entries: dict[str, tuple[str, str]] = {
        k: (spec.d1_sql, spec.pg_sql) for k, spec in sorted(dual.items())
    }
    lock_info = load_retention_source_release_locks(repo_root)
    for name, pg_sql in sorted(lock_info["locks"].items()):
        entries[f"lock:{name}"] = (f"__contract__:{name}", pg_sql)
    for target, pg_sql in sorted(lock_info["row_lock_allowlist"].items()):
        entries[f"row_lock_allowlist:{target}"] = (f"__contract__:row_lock_allowlist:{target}", pg_sql)
    for target, pg_sql in sorted(lock_info["table_lock_allowlist"].items()):
        entries[f"table_lock_allowlist:{target}"] = (f"__contract__:table_lock_allowlist:{target}", pg_sql)
    for dom, pg_sql in sorted(lock_info["floor_guard_share_allowlist"].items()):
        entries[f"floor_guard_share_allowlist:{dom}"] = (f"__contract__:floor_guard_share_allowlist:{dom}", pg_sql)
    for dom, pg_sql in sorted(lock_info["row_locks_by_domain"].items()):
        entries[f"row_lock:{dom}"] = (f"__contract__:row_lock:{dom}", pg_sql)
    for dom, pg_sql in sorted(lock_info["verify_by_domain"].items()):
        entries[f"verify:{dom}"] = (f"__contract__:verify:{dom}", pg_sql)
    entries["tx_order"] = ("__contract__:tx_order", json.dumps(lock_info["tx_order"]))
    return entries


if __name__ == "__main__":
    dual = load_all_retention_source_release_dual_sql(REPO_ROOT)
    locks = build_sha_lock_entries(REPO_ROOT)
    print(
        json.dumps(
            {
                "dual_sql_pairs": len(dual),
                "inventory_keys": sorted({s.inventory_key for s in dual.values()}),
                "sha_lock_entries": len(locks),
            },
            indent=2,
        )
    )
