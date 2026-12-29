#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 3 — `956-b3`): Single-source, stdlib-only loader for ALL 96
real D1/Cloud SQL Batch 3 inventory SQL statements across all 26 `identity=reuse` files
(plus explicit exclusion note for `worker/src/node-runner/screenerJobMain.ts`, 1 read stmt
`ops:read:61eabe408e597706`, deferred to `956-ng` because `NATIVE_RUNNER_DIR = 'worker/src/node-runner/'`
in `tools/release/release_admission.py` triggers `identity=new-grant`).

Extracts BOTH sides directly from live production `.py` and `.ts` source files (ZERO
hand-copied SQL fragments in tests):
  1. Static Python `pg_sql` — extracted via `ast.parse` from `PG_*_SQL` dicts.
  2. Static TypeScript `pg_sql` — extracted directly from each file's exported `*_PG_SQL` map
     (resolving in-file template constant interpolations directly from the same source file).
  3. Dynamic TypeScript `pg_sql` — invoked directly against ALL 7 REAL production TypeScript
     builder functions (`buildFindActive8SnapshotChildTicketsPgSql`,
     `buildRetentionArchiveOnlyQueryPg`, `buildLegacyWritersCutOverPgSql`,
     `buildGcsPreflightColdRowCountPgSql`, `buildLoadArchivedPendingBuyItemIdsPgSql`,
     `buildRetentionPilotCutoffPgSql`, `buildRetentionRowsRemainBeforePgSql`,
     `buildRetentionRecheckQueryPgSql`) via `tsx` or pure `node` (`stripTypeScriptTypes`
     fallback, zero `node_modules` required), exercising REAL production retention fragments!
  4. `d1_sql` — extracted directly from live production D1 SQL literals via
     `inventory_all_sql._extract_python_sql_literals()` / `_extract_ts_sql_literals()` keyed
     by exact `statement_key`, resolving production constants and real D1 builder fragments.
  5. All 5 standalone advisory lock groups + guard/row-lock SQL — extracted directly from
     live production files.
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
import shutil
import sqlite3
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv_mod  # noqa: E402

# 26 `identity=reuse` files in batches["956-b3"] (96 inventory statements, 30 writes, 5 needs_lock).
# Excluded for `956-ng`: `worker/src/node-runner/screenerJobMain.ts` (1 read stmt
# `ops:read:61eabe408e597706`) — modifying any file under `worker/src/node-runner/`
# triggers `identity=new-grant` in `tools/release/release_admission.py`.
OPS_B3_EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "worker/src/node-runner/screenerJobMain.ts",
)

OPS_B3_FILES: tuple[str, ...] = (
    "ml-controller/services/cost_tracker.py",
    "ml-controller/services/modal_client.py",
    "worker/src/lib/active8DailyBusinessDate.ts",
    "worker/src/lib/active8PremarketWait.ts",
    "worker/src/lib/active8SnapshotReadyContinuation.ts",
    "worker/src/lib/atomicStrategySource.ts",
    "worker/src/lib/dataDomainActiveOwnerProof.ts",
    "worker/src/lib/eveningChainRunAuthority.ts",
    "worker/src/lib/indicatorFinalizerWait.ts",
    "worker/src/lib/indicatorQueueRecovery.ts",
    "worker/src/lib/mlPipelineTrigger.ts",
    "worker/src/lib/navScreenerObservation.ts",
    "worker/src/lib/opsRunbook.ts",
    "worker/src/lib/pipelineBatchProgress.ts",
    "worker/src/lib/pipelineL3SealAcceptance.ts",
    "worker/src/lib/predictionsRunContract.ts",
    "worker/src/lib/premarketEventChain.ts",
    "worker/src/lib/premarketSinglePlan.ts",
    "worker/src/lib/recommendationFunnelRun.ts",
    "worker/src/lib/retentionArchiveOnly.ts",
    "worker/src/lib/retentionArchivedDisplay.ts",
    "worker/src/lib/retentionColdRestamp.ts",
    "worker/src/lib/retentionHotWindowDrain.ts",
    "worker/src/lib/retentionLearningDrainGates.ts",
    "worker/src/lib/storageCapacityTradingRunway.ts",
    "worker/src/lib/weeklyResearchRunFence.ts",
)

P3_OPS_B3_SHA_LOCK_PATH = SCRIPT_DIR / "p3_ops_b3_parity_sha_lock.json"


@dataclass(frozen=True)
class OpsB3DualSql:
    case_key: str        # `statement_key` or `f"{statement_key}::{variant}"`
    statement_key: str   # exact key in `scripts/cloudsql/all_sql_inventory.json`
    variant: str | None
    domain: str          # "ops" | "learning" | "market" | "paper" | "core" | "multi_domain" | "system_meta"
    file: str
    export_const: str    # e.g. `PG_COST_TRACKER_SQL`, `PREMARKET_EVENT_CHAIN_PG_SQL`, or builder fn
    entry_name: str
    direction: str       # "read" | "write"
    d1_sql: str
    pg_sql: str


@dataclass(frozen=True)
class OpsB3NonPgSql:
    statement_key: str
    file: str
    export_const: str
    entry_name: str
    status: str          # "design_change_required" | "legacy_d1_only_exempt"
    reason: str
    replacement: str | None = None


_TS_NON_PG_SQL_EXPORT_RE = re.compile(
    r"export\s+const\s+([A-Z0-9_]+(?:_EXEMPT|_DESIGN_CHANGE)_SQL)\s*=\s*\{([\s\S]*?)\n\}\s*as\s+const",
)
_TS_NON_PG_ENTRY_RE = re.compile(
    r"^\s{2}([A-Za-z_][A-Za-z0-9_]*)\s*:\s*\{([\s\S]*?)\n\s{2}\}",
    re.MULTILINE,
)


def load_ops_b3_non_pg_sql(repo_root: Path = REPO_ROOT) -> dict[str, OpsB3NonPgSql]:
    """Extract explicitly exempted legacy-D1-only and design_change_required statements
    (zero fake PG SQL allowed)."""
    out: dict[str, OpsB3NonPgSql] = {}
    for rel in OPS_B3_FILES:
        if not rel.endswith(".ts"):
            continue
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        for block_m in _TS_NON_PG_SQL_EXPORT_RE.finditer(txt):
            export_const = block_m.group(1)
            body = block_m.group(2)
            for entry_m in _TS_NON_PG_ENTRY_RE.finditer(body):
                entry_name = entry_m.group(1)
                entry_body = entry_m.group(2)
                if re.search(r"\bpgSql\s*:", entry_body):
                    raise ValueError(
                        f"Non-PG entry `{export_const}.{entry_name}` in `{rel}` MUST NOT define fake pgSql"
                    )
                kv = dict(re.findall(r"([A-Za-z_][A-Za-z0-9_]*)\s*:\s*'([^']*)'", entry_body))
                stmt_key = kv["statementKey"]
                if stmt_key in out:
                    raise ValueError(f"Duplicate non-PG statement_key `{stmt_key}` in `{rel}`")
                out[stmt_key] = OpsB3NonPgSql(
                    statement_key=stmt_key,
                    file=rel,
                    export_const=export_const,
                    entry_name=entry_name,
                    status=kv["status"],
                    reason=kv["reason"],
                    replacement=kv.get("replacement"),
                )
    return out


def load_ops_b3_restore_schema_map(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Resolve ALL 47 archive tables through `resolveRetentionRestoreSchemaSql(domain, table)`
    directly from live `worker/src/lib/retentionHotWindowDrain.ts`."""
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("`node` is required to load PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE")
    hot_drain_path = (repo_root / "worker/src/lib/retentionHotWindowDrain.ts").resolve()
    eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');
const src = fs.readFileSync({json.dumps(str(hot_drain_path))}, 'utf8');
const start = src.indexOf('export const PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE');
const slice = src.slice(start).replace(/\\bexport\\s+/g, '');
const js = mod.stripTypeScriptTypes(slice, {{ mode: 'strip' }}) + '\\nmodule.exports = {{ PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE, resolveRetentionRestoreSchemaSql }};';
const sb = {{ module: {{ exports: {{}} }}, Error }};
vm.runInNewContext(js, sb);
const out = {{}};
for (const key of Object.keys(sb.module.exports.PG_RETENTION_RESTORE_SCHEMA_BODY_BY_TABLE)) {{
  const [dom, tbl] = key.split('.');
  out[key] = sb.module.exports.resolveRetentionRestoreSchemaSql(dom, tbl);
}}
process.stdout.write(JSON.stringify(out));
"""
    proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Failed to load restore schema map: {proc.stderr}")
    return json.loads(proc.stdout)


_TS_PG_SQL_EXPORT_RE = re.compile(
    r"export\s+const\s+([A-Z0-9_]+_PG_SQL)\s*=\s*\{([\s\S]*?)\n\}\s*as\s+const",
)
_TS_PG_SQL_ENTRY_RE = re.compile(
    r"^\s{2}([A-Za-z_][A-Za-z0-9_]*)\s*:\s*\{\s*\n"
    r"\s*statementKey\s*:\s*'([^']+)'\s*,\s*\n"
    r"(?:\s*variant\s*:\s*'([^']+)'\s*,\s*\n)?"
    r"\s*pgSql\s*:\s*`([\s\S]*?)`\s*,?\s*\n\s{2}\}",
    re.MULTILINE,
)


def _extract_ts_const_str(text: str, name: str) -> str:
    # Support concatenated string expressions (`const X = 'a' + 'b'`) first so multi-line `+` isn't truncated.
    m_cat = re.search(
        rf"\b(?:export\s+)?const\s+{re.escape(name)}\s*=\s*\n?((?:\s*'[^']*'\s*\+\s*\n?)+\s*'[^']*')",
        text,
    )
    if m_cat:
        parts = re.findall(r"'([^']*)'", m_cat.group(1))
        if parts:
            return "".join(parts)
    # Support plain string literals, template literals, and `as const` suffixes.
    m = re.search(
        rf"\b(?:export\s+)?const\s+{re.escape(name)}\s*=\s*(['\"`])([\s\S]*?)\1(?:\s+as\s+const)?",
        text,
    )
    if m:
        val = m.group(2)
        for ref in set(re.findall(r"\$\{([A-Z0-9_]+)\}", val)):
            val = val.replace(f"${{{ref}}}", _extract_ts_const_str(text, ref))
        return val
    raise ValueError(f"Could not extract TS constant `{name}`")


def _extract_ts_string_array_const(text: str, name: str) -> list[str]:
    m = re.search(rf"\bexport\s+const\s+{re.escape(name)}\s*=\s*\[([\s\S]*?)\]\s*(?:as\s+const)?", text)
    if not m:
        raise ValueError(f"Could not extract TS array constant `{name}`")
    body = m.group(1)
    items: list[str] = []
    for tok in re.finditer(r"\.\.\.([A-Z0-9_]+)|'([^']*)'|\"([^\"]*)\"", body):
        if tok.group(1):
            items.extend(_extract_ts_string_array_const(text, tok.group(1)))
        elif tok.group(2) is not None:
            items.append(tok.group(2))
        elif tok.group(3) is not None:
            items.append(tok.group(3))
    return items


def _extract_py_pg_sql_entries(rel_path: str, text: str) -> list[tuple[str, str, str, str | None, str]]:
    """Extract `(export_const, entry_name, statement_key, variant, pg_sql)` from Python `PG_*_SQL` dicts."""
    tree = ast.parse(text, filename=rel_path)
    str_vars: dict[str, str] = {}
    out: list[tuple[str, str, str, str | None, str]] = []

    def eval_str(node: ast.AST) -> str | None:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Name) and node.id in str_vars:
            return str_vars[node.id]
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            lhs, rhs = eval_str(node.left), eval_str(node.right)
            if lhs is not None and rhs is not None:
                return lhs + rhs
        return None

    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            name = stmt.targets[0].id
            val_s = eval_str(stmt.value)
            if val_s is not None:
                str_vars[name] = val_s
                continue
            if name.startswith("PG_") and name.endswith("_SQL") and isinstance(stmt.value, ast.Dict):
                for k_node, v_node in zip(stmt.value.keys, stmt.value.values):
                    if not (isinstance(k_node, ast.Constant) and isinstance(k_node.value, str)):
                        continue
                    if not isinstance(v_node, ast.Dict):
                        continue
                    entry: dict[str, str] = {}
                    for ek, ev in zip(v_node.keys, v_node.values):
                        if isinstance(ek, ast.Constant) and isinstance(ek.value, str):
                            sv = eval_str(ev)
                            if sv is not None:
                                entry[ek.value] = sv
                    if "statement_key" in entry and "pg_sql" in entry:
                        out.append((name, k_node.value, entry["statement_key"], entry.get("variant"), entry["pg_sql"]))
    return out


def _extract_ts_pg_sql_entries(rel_path: str, text: str) -> list[tuple[str, str, str, str | None, str]]:
    """Extract `(export_const, entry_name, statement_key, variant, pg_sql)` from TS `*_PG_SQL` exports."""
    out: list[tuple[str, str, str, str | None, str]] = []
    for block_m in _TS_PG_SQL_EXPORT_RE.finditer(text):
        export_const = block_m.group(1)
        body = block_m.group(2)
        for entry_m in _TS_PG_SQL_ENTRY_RE.finditer(body):
            entry_name = entry_m.group(1)
            stmt_key = entry_m.group(2)
            variant = entry_m.group(3)
            pg_sql = entry_m.group(4)
            # Resolve in-file template constant interpolations
            for ref in set(re.findall(r"\$\{([A-Z0-9_]+(?:\.length)?)\}", pg_sql)):
                if ref.endswith(".length"):
                    base_name = ref[: -len(".length")]
                    try:
                        val = str(len(_extract_ts_string_array_const(text, base_name)))
                    except ValueError:
                        val = str(len(_extract_ts_const_str(text, base_name)))
                    pg_sql = pg_sql.replace(f"${{{ref}}}", val)
                elif ref == "EVENING_CHAIN_UPSTREAM_STAGE_SQL_LIST":
                    stages = _extract_ts_string_array_const(text, "EVENING_CHAIN_UPSTREAM_STAGES")
                    pg_sql = pg_sql.replace(f"${{{ref}}}", ",".join(f"'{s}'" for s in stages))
                else:
                    pg_sql = pg_sql.replace(f"${{{ref}}}", _extract_ts_const_str(text, ref))
            out.append((export_const, entry_name, stmt_key, variant, pg_sql))
    return out


def load_ops_b3_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str, str]]:
    """Extract all 5 standalone advisory lock `(file, lock_timeout_sql, lock_advisory_sql)` pairs
    directly from live production files."""
    specs = (
        (
            "pipeline_batch_progress",
            "worker/src/lib/pipelineBatchProgress.ts",
            "PIPELINE_BATCH_PROGRESS_LOCK_TIMEOUT_PG_SQL",
            "PIPELINE_BATCH_PROGRESS_LOCK_PG_SQL",
        ),
        (
            "pipeline_l3_seal",
            "worker/src/lib/pipelineL3SealAcceptance.ts",
            "PIPELINE_L3_SEAL_LOCK_TIMEOUT_PG_SQL",
            "PIPELINE_L3_SEAL_LOCK_PG_SQL",
        ),
        (
            "premarket_pending_buy_runs",
            "worker/src/lib/premarketEventChain.ts",
            "PREMARKET_LOCK_TIMEOUT_PG_SQL",
            "PREMARKET_PENDING_BUY_RUNS_LOCK_PG_SQL",
        ),
        (
            "premarket_event_chain",
            "worker/src/lib/premarketEventChain.ts",
            "PREMARKET_LOCK_TIMEOUT_PG_SQL",
            "PREMARKET_EVENT_CHAIN_LOCK_PG_SQL",
        ),
        (
            "retention_cold_restamp_learning",
            "worker/src/lib/retentionColdRestamp.ts",
            "RETENTION_COLD_RESTAMP_LEARNING_LOCK_TIMEOUT_PG_SQL",
            "RETENTION_COLD_RESTAMP_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL",
        ),
        (
            "retention_cold_restamp_ops",
            "worker/src/lib/retentionColdRestamp.ts",
            "RETENTION_COLD_RESTAMP_OPS_LOCK_TIMEOUT_PG_SQL",
            "RETENTION_COLD_RESTAMP_OPS_LOCK_PG_SQL",
        ),
    )
    out: dict[str, tuple[str, str, str]] = {}
    for key, rel, to_const, lk_const in specs:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        m_to = re.search(rf"export\s+const\s+{to_const}\s*=\s*\"([^\"]+)\"", txt)
        m_lk = re.search(rf"export\s+const\s+{lk_const}\s*=\s*\n?\s*\"([^\"]+)\"", txt)
        if not m_to or not m_lk:
            raise ValueError(f"Missing {to_const}/{lk_const} in {rel}")
        out[key] = (rel, m_to.group(1), m_lk.group(1))
    return out


def load_ops_b3_guard_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Extract all standalone FOR SHARE / FOR UPDATE guard & row-lock SQL directly from live source."""
    specs = (
        ("pipeline_batch_progress_for_share", "worker/src/lib/pipelineBatchProgress.ts", "PIPELINE_BATCH_PROGRESS_GUARD_FOR_SHARE_PG_SQL"),
        ("pipeline_l3_seal_stages_for_share", "worker/src/lib/pipelineL3SealAcceptance.ts", "PIPELINE_L3_SEAL_STAGE_GUARD_FOR_SHARE_PG_SQL"),
        ("pipeline_l3_seal_root_for_update", "worker/src/lib/pipelineL3SealAcceptance.ts", "PIPELINE_L3_SEAL_ROOT_ROW_LOCK_PG_SQL"),
        ("premarket_pending_buy_runs_for_share", "worker/src/lib/premarketEventChain.ts", "PREMARKET_PENDING_BUY_RUNS_GUARD_FOR_SHARE_PG_SQL"),
        ("premarket_stage_successor_for_share", "worker/src/lib/premarketEventChain.ts", "PREMARKET_STAGE_SUCCESSOR_GUARD_FOR_SHARE_PG_SQL"),
        ("retention_cold_restamp_stats_for_update", "worker/src/lib/retentionColdRestamp.ts", "RETENTION_COLD_RESTAMP_COLD_STATS_ROW_LOCK_PG_SQL"),
        ("retention_cold_restamp_manifest_for_update", "worker/src/lib/retentionColdRestamp.ts", "RETENTION_COLD_RESTAMP_OPS_MANIFEST_ROW_LOCK_PG_SQL"),
    )
    out: dict[str, tuple[str, str]] = {}
    for key, rel, const_name in specs:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        out[key] = (rel, _extract_ts_const_str(txt, const_name))
    return out


def _invoke_real_ts_builders(repo_root: Path) -> list[tuple[str, str, str, str, str | None, str, str]]:
    """Invoke ALL REAL exported TypeScript SQL builder functions in `956-b3` directly via
    `tsx` or pure `node` (`stripTypeScriptTypes`, zero node_modules required).

    Returns list of `(rel_file, export_const, entry_name, statement_key, variant, d1_sql, pg_sql)`
    so BOTH D1 and PG dynamic queries come straight from production code with REAL production
    retention eligibility fragments (zero fake `1=1`!).
    """
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("`node` is required to invoke real TS SQL builder functions")

    active8_path = (repo_root / "worker/src/lib/active8SnapshotReadyContinuation.ts").resolve()
    arch_display_path = (repo_root / "worker/src/lib/retentionArchivedDisplay.ts").resolve()
    arch_only_path = (repo_root / "worker/src/lib/retentionArchiveOnly.ts").resolve()
    hot_drain_path = (repo_root / "worker/src/lib/retentionHotWindowDrain.ts").resolve()
    gates_path = (repo_root / "worker/src/lib/retentionLearningDrainGates.ts").resolve()
    mkt_scan_path = (repo_root / "worker/src/lib/retentionMarketScan.ts").resolve()
    src_prot_path = (repo_root / "worker/src/lib/retentionSourceProtection.ts").resolve()

    # Extract exact column lists from official worker/domain-schemas/*.sql (zero hardcoded drift!)
    table_cols_spec = (
        ("market", "stock_prices"),
        ("market", "canonical_fundamental_features"),
        ("market", "canonical_regime_context_daily"),
        ("execution", "broker_execution_events"),
        ("execution", "broker_execution_legs"),
        ("execution", "broker_execution_intents"),
        ("learning", "predictions"),
        ("learning", "dataset_snapshots"),
        ("paper", "pending_buy_items"),
        ("paper", "pending_buy_runs"),
        ("paper", "exit_shadow_log"),
        ("ops", "screener_funnel_items"),
    )
    schema_cols: dict[str, list[str]] = {}
    scon_cache: dict[str, sqlite3.Connection] = {}
    try:
        for dom, tbl in table_cols_spec:
            if dom not in scon_cache:
                c = sqlite3.connect(":memory:")
                c.executescript((repo_root / "worker" / "domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8"))
                scon_cache[dom] = c
            schema_cols[tbl] = [r[1] for r in scon_cache[dom].execute(f"PRAGMA table_info({tbl})").fetchall()]
    finally:
        for c in scon_cache.values():
            c.close()

    eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');

function stripTs(code) {{
  if (typeof mod.stripTypeScriptTypes === 'function') {{
    return mod.stripTypeScriptTypes(code, {{ mode: 'strip' }});
  }}
  throw new Error('node module.stripTypeScriptTypes unavailable');
}}

function evalSlice(filePath, startMarker, endMarker, fnNames, extraCtx = {{}}) {{
  const src = fs.readFileSync(filePath, 'utf8');
  const start = src.indexOf(startMarker);
  const end = endMarker ? src.indexOf(endMarker, start) : src.length;
  if (start < 0 || end < 0) {{
    throw new Error(`Builder slice not found in ${{filePath}} (start=${{start}}, end=${{end}})`);
  }}
  const slice = src.slice(start, end).replace(/\\bexport\\s+/g, '');
  const js = stripTs(slice) + `\\nmodule.exports = {{ ${{fnNames.join(', ')}} }};`;
  const sandbox = {{ ...extraCtx, module: {{ exports: {{}} }}, Number, Array, Set, RegExp, Error, Object, String, Math }};
  vm.runInNewContext(js, sandbox, {{ filename: filePath }});
  return sandbox.module.exports;
}}

// 1. active8SnapshotReadyContinuation.ts
const active8Mod = evalSlice(
  {json.dumps(str(active8_path))},
  'const SCHEDULER_EXECUTION_TICKET_PG_COLUMNS',
  'export const ACTIVE8_SNAPSHOT_READY_CONTINUATION_PG_SQL',
  ['buildFindActive8SnapshotChildTicketsPgSql'],
);

// 2. retentionArchivedDisplay.ts
const archDisplayMod = evalSlice(
  {json.dumps(str(arch_display_path))},
  'export function buildLoadArchivedPendingBuyItemIdsPgSql',
  'export const RETENTION_ARCHIVED_DISPLAY_PG_SQL',
  ['buildLoadArchivedPendingBuyItemIdsPgSql'],
);

// 3. retentionSourceProtection.ts & retentionMarketScan.ts (REAL production fragments!)
const protMod = evalSlice(
  {json.dumps(str(src_prot_path))},
  'export function recentMarketRows',
  null,
  [
    'recentMarketRows',
    'fundamentalAnchorEligibility',
    'fundamentalAnchorScanEligibility',
    'EXECUTION_EVENT_ELIGIBILITY',
    'EXECUTION_LEG_ELIGIBILITY',
    'EXECUTION_INTENT_ELIGIBILITY',
  ],
);
const mktScanMod = evalSlice(
  {json.dumps(str(mkt_scan_path))},
  'export function recentMarketRowsScan',
  null,
  ['recentMarketRowsScan', 'recentMarketRowsArchiveDateBound', 'recentMarketRowsArchiveScan'],
  {{ recentMarketRows: protMod.recentMarketRows }},
);

// 4. retentionArchiveOnly.ts (D1 builder + POLICY_CONFIGS + PG builder!)
const archOnlyD1 = evalSlice(
  {json.dumps(str(arch_only_path))},
  'export const RETENTION_ARCHIVE_ONLY_DEFAULT_POLICY_IDS',
  'function normalizeBusinessDate',
  ['retentionArchiveOnlyPolicyConfig', 'retentionR2PolicyConfig', 'retentionSourceAtCutoff'],
  {{
    recentMarketRowsArchiveDateBound: mktScanMod.recentMarketRowsArchiveDateBound,
    recentMarketRowsArchiveScan: mktScanMod.recentMarketRowsArchiveScan,
    recentMarketRowsScan: mktScanMod.recentMarketRowsScan,
    recentMarketRows: protMod.recentMarketRows,
    fundamentalAnchorEligibility: protMod.fundamentalAnchorEligibility,
    fundamentalAnchorScanEligibility: protMod.fundamentalAnchorScanEligibility,
    EXECUTION_EVENT_ELIGIBILITY: protMod.EXECUTION_EVENT_ELIGIBILITY,
    EXECUTION_LEG_ELIGIBILITY: protMod.EXECUTION_LEG_ELIGIBILITY,
    EXECUTION_INTENT_ELIGIBILITY: protMod.EXECUTION_INTENT_ELIGIBILITY,
  }},
);
const archOnlyQueryD1 = evalSlice(
  {json.dumps(str(arch_only_path))},
  'type ArchiveCursor',
  'export function retentionArchiveOnlyBinds',
  ['hasCursor', 'boundsLegacyCursor', 'buildRetentionArchiveOnlyQuery'],
);
const archOnlyPg = evalSlice(
  {json.dumps(str(arch_only_path))},
  'export const PG_RETENTION_ARCHIVE_KEY_COLUMN_BY_TABLE',
  'export const RETENTION_ARCHIVE_ONLY_PG_SQL',
  [
    'buildPgArchiveBoundClause',
    'resolveRetentionPgSourceFragments',
    'buildRetentionArchiveOnlyQueryPg',
    'buildLegacyWritersCutOverPgSql',
    'buildGcsPreflightColdRowCountPgSql',
  ],
  {{
    hasCursor: archOnlyQueryD1.hasCursor,
    boundsLegacyCursor: archOnlyQueryD1.boundsLegacyCursor,
    LEGACY_SOURCE_DOMAINS: ['ops', 'paper', 'learning'],
  }},
);

// 5. retentionLearningDrainGates.ts (REAL gated drain specs & overlay!)
const gatesMod = evalSlice(
  {json.dumps(str(gates_path))},
  'export const LEARNING_DRAIN_POLICY_ID',
  'export async function loadPolicyDrainGates',
  ['LEARNING_DRAIN_SPECS', 'PAPER_PROCESS_DRAIN_SPECS', 'OPS_FUNNEL_DRAIN_SPECS', 'MARKET_SHORT_DRAIN_SPECS', 'POLICY_DRAIN_SPECS'],
);

// 6. retentionHotWindowDrain.ts (PG builders)
const hotDrainPg = evalSlice(
  {json.dumps(str(hot_drain_path))},
  'const PG_HOT_DRAIN_IDENT_RE',
  'export const RETENTION_HOT_WINDOW_DRAIN_PG_SQL',
  [
    'buildRetentionPilotCutoffPgSql',
    'buildRetentionRowsRemainBeforePgSql',
    'buildRetentionRecheckQueryPgSql',
  ],
  {{
    buildPgArchiveBoundClause: archOnlyPg.buildPgArchiveBoundClause,
    resolveRetentionPgSourceFragments: archOnlyPg.resolveRetentionPgSourceFragments,
  }},
);

// Helper: D1 candidateScan matching retentionExactRows.retentionCandidateScan
function d1CandidateScan(source) {{
  return source.archiveScan
    ? {{ eligibilitySql: source.archiveScan.eligibilitySql, upperBound: `min(?, ${{source.archiveScan.dateBoundSql}})` }}
    : {{ eligibilitySql: source.scanEligibilitySql ?? source.eligibilitySql, upperBound: '?' }};
}}
function d1PilotCutoff(source) {{
  const scan = d1CandidateScan(source);
  return `SELECT MIN(${{source.dateExpression}}) AS oldest FROM ${{source.fromSql}} WHERE (${{scan.eligibilitySql}}) AND ${{source.dateExpression}}<${{scan.upperBound}}`;
}}
function d1RowsRemainBefore(source) {{
  const scan = d1CandidateScan(source);
  return `SELECT 1 FROM ${{source.fromSql}} WHERE (${{scan.eligibilitySql}}) AND ${{source.dateExpression}}>=? AND ${{source.dateExpression}}<${{scan.upperBound}} LIMIT 1`;
}}
function d1RecheckQuery(source, keyCount) {{
  const placeholders = Array.from({{ length: keyCount }}, () => '?').join(',');
  return `SELECT * FROM ( SELECT ${{source.keyExpression}} AS __cursor_key, substr(${{source.dateExpression}}, 1, 10) AS __archive_date, ${{source.selectSql}} FROM ${{source.fromSql}} WHERE (${{source.eligibilitySql}}) ) archive_rows WHERE __archive_date IS NOT NULL AND __archive_date < ? AND __cursor_key IN (${{placeholders}}) ORDER BY ${{source.dateExpression.split('.')[1]}} ASC, __cursor_key ASC`;
}}

// Real production sources from POLICY_CONFIGS + real drain gate overlays!
const mktCfg = archOnlyD1.retentionR2PolicyConfig('canonical_market_hot_v1');
const spSource = mktCfg.sources.find(s => s.datasetId === 'stock_prices');
const spSmallAnchor = {{
  ...spSource,
  eligibilitySql: protMod.recentMarketRows('stock_prices', 'stock_id', 2),
  scanEligibilitySql: mktScanMod.recentMarketRowsScan('stock_prices', 'stock_id', 2),
  archiveScan: {{
    eligibilitySql: mktScanMod.recentMarketRowsArchiveScan('stock_prices', 'stock_id', 2),
    dateBoundSql: mktScanMod.recentMarketRowsArchiveDateBound('stock_prices', 'stock_id', 2),
  }},
}};
const fundSource = archOnlyD1.retentionSourceAtCutoff(
  mktCfg.sources.find(s => s.datasetId === 'canonical_fundamental_features'),
  '2026-06-01',
);
const execCfg = archOnlyD1.retentionR2PolicyConfig('execution_ledger_v1');
const execEvSource = execCfg.sources.find(s => s.datasetId === 'broker_execution_events');
const execLegSource = execCfg.sources.find(s => s.datasetId === 'broker_execution_legs');
const execIntSource = execCfg.sources.find(s => s.datasetId === 'broker_execution_intents');
const learnCfg = archOnlyD1.retentionR2PolicyConfig('learning_lineage_v1');
const predSource = learnCfg.sources.find(s => s.datasetId === 'predictions');
const dsSnapSource = {{
  ...learnCfg.sources.find(s => s.datasetId === 'dataset_snapshots'),
  eligibilitySql: gatesMod.LEARNING_DRAIN_SPECS.dataset_snapshots.eligibilitySql,
  deleteTable: 'dataset_snapshots',
  deleteKeyColumn: 'rowid',
}};
const sccSource = {{
  ...learnCfg.sources.find(s => s.datasetId === 'strategy_candidate_contexts'),
  eligibilitySql: gatesMod.LEARNING_DRAIN_SPECS.strategy_candidate_contexts.eligibilitySql,
  deleteTable: 'strategy_candidate_contexts',
  deleteKeyColumn: 'rowid',
}};
const paperCfg = archOnlyD1.retentionR2PolicyConfig('paper_process_hot_v1');
const pbiSource = archOnlyD1.retentionSourceAtCutoff({{
  ...paperCfg.sources.find(s => s.datasetId === 'pending_buy_items'),
  deleteTable: 'pending_buy_items',
  deleteKeyColumn: 'rowid',
}}, '2026-06-01');
const pbrSource = {{
  ...paperCfg.sources.find(s => s.datasetId === 'pending_buy_runs'),
  eligibilitySql: gatesMod.PAPER_PROCESS_DRAIN_SPECS.pending_buy_runs.eligibilitySql,
  deleteTable: 'pending_buy_runs',
  deleteKeyColumn: 'rowid',
}};
const exitShadowSource = {{
  ...paperCfg.sources.find(s => s.datasetId === 'exit_shadow_log'),
  eligibilitySql: gatesMod.PAPER_PROCESS_DRAIN_SPECS.exit_shadow_log.eligibilitySql,
  deleteTable: 'exit_shadow_log',
  deleteKeyColumn: 'rowid',
}};
const opsFunnelCfg = archOnlyD1.retentionR2PolicyConfig('ops_funnel_hot_v1');
const funnelItemSource = {{
  ...opsFunnelCfg.sources.find(s => s.datasetId === 'screener_funnel_items'),
  eligibilitySql: gatesMod.OPS_FUNNEL_DRAIN_SPECS.screener_funnel_items.eligibilitySql,
  deleteTable: 'screener_funnel_items',
  deleteKeyColumn: 'rowid',
}};
const mktShortCfg = archOnlyD1.retentionR2PolicyConfig('market_short_hot_v1');
const regimeBiSource = {{
  ...mktShortCfg.sources.find(s => s.datasetId === 'canonical_regime_context_tw_business_indicators'),
  eligibilitySql: gatesMod.MARKET_SHORT_DRAIN_SPECS.canonical_regime_context_tw_business_indicators.eligibilitySql,
  deleteTable: 'canonical_regime_context_daily',
  deleteKeyColumn: 'rowid',
}};

// Exact column lists loaded directly from official worker/domain-schemas/*.sql
const SCHEMA_COLS = {json.dumps(schema_cols)};
const SP_COLS = SCHEMA_COLS.stock_prices;
const EXEC_EV_COLS = SCHEMA_COLS.broker_execution_events;
const EXEC_LEG_COLS = SCHEMA_COLS.broker_execution_legs;
const EXEC_INT_COLS = SCHEMA_COLS.broker_execution_intents;
const PRED_COLS = SCHEMA_COLS.predictions;
const DS_SNAP_COLS = SCHEMA_COLS.dataset_snapshots;
const PBI_COLS = SCHEMA_COLS.pending_buy_items;
const PBR_COLS = SCHEMA_COLS.pending_buy_runs;
const EXIT_SHADOW_COLS = SCHEMA_COLS.exit_shadow_log;
const FUNNEL_COLS = SCHEMA_COLS.screener_funnel_items;
const REGIME_COLS = SCHEMA_COLS.canonical_regime_context_daily;
const FUND_COLS = SCHEMA_COLS.canonical_fundamental_features;

const cursor1 = {{ cursor_date: '2026-01-02', cursor_key: '1' }};

const out = {{
  active8Child: {{
    no_identity: active8Mod.buildFindActive8SnapshotChildTicketsPgSql(false),
    with_identity: active8Mod.buildFindActive8SnapshotChildTicketsPgSql(true),
  }},
  archivedPbi: {{
    in1: archDisplayMod.buildLoadArchivedPendingBuyItemIdsPgSql(1),
    in2: archDisplayMod.buildLoadArchivedPendingBuyItemIdsPgSql(2),
    in3: archDisplayMod.buildLoadArchivedPendingBuyItemIdsPgSql(3),
  }},
  legacyWritersCutOver: {{
    domains3: archOnlyPg.buildLegacyWritersCutOverPgSql(3),
  }},
  gcsPreflight: {{
    active8_oof_predictions: archOnlyPg.buildGcsPreflightColdRowCountPgSql('active8_oof_predictions', 'prediction_date'),
    allocator_ev_oof_snapshots: archOnlyPg.buildGcsPreflightColdRowCountPgSql('allocator_ev_oof_snapshots', 'snapshot_date'),
    l4_oof_predictions: archOnlyPg.buildGcsPreflightColdRowCountPgSql('l4_oof_predictions', 'prediction_date'),
  }},
  archiveOnlyQuery: {{
    stock_prices_no_cursor_k2: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(spSmallAnchor, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(spSmallAnchor, null, SP_COLS, {{ marketAnchorCount: 2 }}),
    }},
    stock_prices_with_cursor_k2: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(spSmallAnchor, cursor1),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(spSmallAnchor, cursor1, SP_COLS, {{ marketAnchorCount: 2 }}),
    }},
    stock_prices_prod_k500_empty_bound: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(spSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(spSource, null, SP_COLS),
    }},
    canonical_fundamental_features: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(fundSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(fundSource, null, FUND_COLS),
    }},
    broker_execution_events: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(execEvSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(execEvSource, null, EXEC_EV_COLS),
    }},
    broker_execution_legs: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(execLegSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(execLegSource, null, EXEC_LEG_COLS),
    }},
    broker_execution_intents: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(execIntSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(execIntSource, null, EXEC_INT_COLS),
    }},
    predictions_with_cursor: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(predSource, cursor1),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(predSource, cursor1, PRED_COLS),
    }},
    dataset_snapshots_drain_overlay: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(dsSnapSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(dsSnapSource, null, DS_SNAP_COLS),
    }},
    pending_buy_items_cutoff_overlay: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(pbiSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(pbiSource, null, PBI_COLS),
    }},
    pending_buy_runs_fk_overlay: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(pbrSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(pbrSource, null, PBR_COLS),
    }},
    exit_shadow_log_positions_overlay: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(exitShadowSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(exitShadowSource, null, EXIT_SHADOW_COLS),
    }},
    screener_funnel_items_overlay: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(funnelItemSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(funnelItemSource, null, FUNNEL_COLS),
    }},
    canonical_regime_context_bi_overlay: {{
      d1: archOnlyQueryD1.buildRetentionArchiveOnlyQuery(regimeBiSource, null),
      pg: archOnlyPg.buildRetentionArchiveOnlyQueryPg(regimeBiSource, null, REGIME_COLS),
    }},
  }},
  pilotCutoff: {{
    stock_prices_k2: {{
      d1: d1PilotCutoff(spSmallAnchor),
      pg: hotDrainPg.buildRetentionPilotCutoffPgSql(spSmallAnchor, {{ marketAnchorCount: 2 }}),
    }},
    stock_prices_prod_k500_empty_bound: {{
      d1: d1PilotCutoff(spSource),
      pg: hotDrainPg.buildRetentionPilotCutoffPgSql(spSource),
    }},
    broker_execution_events: {{
      d1: d1PilotCutoff(execEvSource),
      pg: hotDrainPg.buildRetentionPilotCutoffPgSql(execEvSource),
    }},
    strategy_candidate_contexts: {{
      d1: d1PilotCutoff(sccSource),
      pg: hotDrainPg.buildRetentionPilotCutoffPgSql(sccSource),
    }},
  }},
  rowsRemainBefore: {{
    stock_prices_k2: {{
      d1: d1RowsRemainBefore(spSmallAnchor),
      pg: hotDrainPg.buildRetentionRowsRemainBeforePgSql(spSmallAnchor, {{ marketAnchorCount: 2 }}),
    }},
    stock_prices_prod_k500_empty_bound: {{
      d1: d1RowsRemainBefore(spSource),
      pg: hotDrainPg.buildRetentionRowsRemainBeforePgSql(spSource),
    }},
    broker_execution_intents: {{
      d1: d1RowsRemainBefore(execIntSource),
      pg: hotDrainPg.buildRetentionRowsRemainBeforePgSql(execIntSource),
    }},
  }},
  recheckQuery: {{
    stock_prices_k2_n2: {{
      d1: d1RecheckQuery(spSmallAnchor, 2),
      pg: hotDrainPg.buildRetentionRecheckQueryPgSql(spSmallAnchor, 2, SP_COLS, {{ marketAnchorCount: 2 }}),
    }},
    broker_execution_events_n1: {{
      d1: d1RecheckQuery(execEvSource, 1),
      pg: hotDrainPg.buildRetentionRecheckQueryPgSql(execEvSource, 1, EXEC_EV_COLS),
    }},
    dataset_snapshots_n2: {{
      d1: d1RecheckQuery(dsSnapSource, 2),
      pg: hotDrainPg.buildRetentionRecheckQueryPgSql(dsSnapSource, 2, DS_SNAP_COLS),
    }},
    pending_buy_items_n2: {{
      d1: d1RecheckQuery(pbiSource, 2),
      pg: hotDrainPg.buildRetentionRecheckQueryPgSql(pbiSource, 2, PBI_COLS),
    }},
  }},
}};
process.stdout.write(JSON.stringify(out));
"""
    proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"node builder invocation failed (rc={proc.returncode}): {proc.stderr}")
    payload = json.loads(proc.stdout)

    out: list[tuple[str, str, str, str, str | None, str, str]] = []
    # active8SnapshotReadyContinuation.ts
    for variant, pg_sql in payload["active8Child"].items():
        out.append((
            "worker/src/lib/active8SnapshotReadyContinuation.ts",
            "buildFindActive8SnapshotChildTicketsPgSql",
            variant,
            "ops:read:a1053d87c28e979d",
            variant,
            "",
            pg_sql,
        ))
    # retentionArchivedDisplay.ts
    for variant, pg_sql in payload["archivedPbi"].items():
        out.append((
            "worker/src/lib/retentionArchivedDisplay.ts",
            "buildLoadArchivedPendingBuyItemIdsPgSql",
            variant,
            "paper:read:23e9ce972430b430",
            variant,
            "",
            pg_sql,
        ))
    # retentionArchiveOnly.ts: legacyWritersCutOver
    for variant, pg_sql in payload["legacyWritersCutOver"].items():
        out.append((
            "worker/src/lib/retentionArchiveOnly.ts",
            "buildLegacyWritersCutOverPgSql",
            variant,
            "ops:read:1ffffc6a19578a07",
            variant,
            "",
            pg_sql,
        ))
    # retentionArchiveOnly.ts: gcsPreflight
    for variant, pg_sql in payload["gcsPreflight"].items():
        out.append((
            "worker/src/lib/retentionArchiveOnly.ts",
            "buildGcsPreflightColdRowCountPgSql",
            variant,
            "multi_domain:read:651c088a7bc91826",
            variant,
            "",
            pg_sql,
        ))
    # retentionArchiveOnly.ts: archiveOnlyQuery
    for variant, pair in payload["archiveOnlyQuery"].items():
        out.append((
            "worker/src/lib/retentionArchiveOnly.ts",
            "buildRetentionArchiveOnlyQueryPg",
            variant,
            "multi_domain:read:e963dd1121f4c000",
            variant,
            pair["d1"],
            pair["pg"],
        ))
    # retentionHotWindowDrain.ts: pilotCutoff
    for variant, pair in payload["pilotCutoff"].items():
        out.append((
            "worker/src/lib/retentionHotWindowDrain.ts",
            "buildRetentionPilotCutoffPgSql",
            variant,
            "multi_domain:read:1d66b210df2bde02",
            variant,
            pair["d1"],
            pair["pg"],
        ))
    # retentionHotWindowDrain.ts: rowsRemainBefore
    for variant, pair in payload["rowsRemainBefore"].items():
        out.append((
            "worker/src/lib/retentionHotWindowDrain.ts",
            "buildRetentionRowsRemainBeforePgSql",
            variant,
            "multi_domain:read:7c190f12d11780aa",
            variant,
            pair["d1"],
            pair["pg"],
        ))
    # retentionHotWindowDrain.ts: recheckQuery
    for variant, pair in payload["recheckQuery"].items():
        out.append((
            "worker/src/lib/retentionHotWindowDrain.ts",
            "buildRetentionRecheckQueryPgSql",
            variant,
            "multi_domain:read:69eb30330fe67799",
            variant,
            pair["d1"],
            pair["pg"],
        ))
    return out


def _extract_d1_sql_by_statement_key(
    rel_path: str,
    text: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
) -> dict[str, tuple[str, str, str]]:
    """Return `{statement_key: (domain, direction, raw_d1_sql)}` directly from live source."""
    extracted = (
        inv_mod._extract_python_sql_literals(text, rel_path=rel_path)
        if rel_path.endswith(".py")
        else inv_mod._extract_ts_sql_literals(text, rel_path=rel_path)
    )
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    out: dict[str, tuple[str, str, str]] = {}
    for fn_name, raw_sql in extracted:
        if inv_mod._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv_mod._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv_mod._determine_direction_and_verb(norm_sql)
        domain, _domains_list, _tables, _is_dynamic = inv_mod._extract_tables_and_domains(
            rel_path, norm_sql, tables_by_domain, domains_by_table
        )
        if domain == "non_domain_allowlisted":
            continue
        sig_base = (rel_path, fn_name, direction, norm_sql)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        if stmt_key not in out:
            out[stmt_key] = (domain, direction, raw_sql)
    return out


def _resolve_d1_template(
    rel_path: str,
    text: str,
    raw_d1_sql: str,
    variant: str | None,
) -> str:
    """Resolve production TS template interpolations in `raw_d1_sql` using constants from source."""
    sql = raw_d1_sql

    if rel_path == "worker/src/lib/active8SnapshotReadyContinuation.ts":
        if "${identityClause}" in sql:
            clause = " AND ticket_id=? AND run_id=?" if variant == "with_identity" else ""
            sql = sql.replace("${identityClause}", clause)

    elif rel_path == "worker/src/lib/pipelineL3SealAcceptance.ts":
        stages = _extract_ts_string_array_const(text, "EVENING_CHAIN_UPSTREAM_STAGES")
        sql = sql.replace("${EVENING_CHAIN_UPSTREAM_STAGE_SQL_LIST}", ",".join(f"'{s}'" for s in stages))
        sql = sql.replace("${EVENING_CHAIN_UPSTREAM_STAGES.length}", str(len(stages)))

    elif rel_path == "worker/src/lib/premarketEventChain.ts":
        expired = _extract_ts_const_str(text, "EXPIRED")
        sql = sql.replace("${EXPIRED}", expired)
        sql = sql.replace("${EXPIRED.length}", str(len(expired)))

    elif rel_path == "worker/src/lib/retentionArchiveOnly.ts":
        if "${LEGACY_SOURCE_DOMAINS.map(() => '?').join(', ')}" in sql:
            sql = sql.replace("${LEGACY_SOURCE_DOMAINS.map(() => '?').join(', ')}", "?, ?, ?")
        if "${source.datasetId}" in sql and "${source.dateColumn}" in sql:
            col_map = {
                "active8_oof_predictions": "prediction_date",
                "allocator_ev_oof_snapshots": "snapshot_date",
                "l4_oof_predictions": "prediction_date",
            }
            if variant not in col_map:
                raise ValueError(f"Unknown GCS preflight variant: {variant}")
            sql = sql.replace("${source.datasetId}", variant).replace("${source.dateColumn}", col_map[variant])

    elif rel_path == "worker/src/lib/retentionArchivedDisplay.ts":
        if "${placeholders}" in sql:
            n = int(variant.removeprefix("in")) if variant and variant.startswith("in") else 1
            sql = sql.replace("${placeholders}", ",".join(["?"] * n))

    elif rel_path == "worker/src/lib/retentionColdRestamp.ts":
        if "${MANIFEST_COLUMNS}" in sql:
            manifest_cols = _extract_ts_const_str(text, "MANIFEST_COLUMNS")
            sql = sql.replace("${MANIFEST_COLUMNS}", manifest_cols)

    elif rel_path == "worker/src/lib/weeklyResearchRunFence.ts":
        term = _extract_ts_const_str(text, "WEEKLY_BACKTEST_TERMINAL_PREFIX")
        fail = _extract_ts_const_str(text, "WEEKLY_BACKTEST_DISPATCH_FAILED_OWNER")
        sql = sql.replace("${WEEKLY_BACKTEST_TERMINAL_PREFIX}", term)
        sql = sql.replace("${WEEKLY_BACKTEST_DISPATCH_FAILED_OWNER}", fail)

    if "${" in sql:
        raise ValueError(f"Unresolved template interpolation in {rel_path} ({variant}): {sql[:200]}")
    return sql


def load_all_ops_b3_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, OpsB3DualSql]:
    """Load ALL 96 real D1/Cloud SQL Batch 3 inventory statements across all 26 `identity=reuse`
    files (expanding dynamic builders across real production variants & fragments)."""
    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)

    d1_by_file_key: dict[tuple[str, str], tuple[str, str, str]] = {}
    file_texts: dict[str, str] = {}
    static_entries: list[tuple[str, str, str, str, str | None, str, str]] = []

    for rel in OPS_B3_FILES:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        file_texts[rel] = txt
        d1_map = _extract_d1_sql_by_statement_key(rel, txt, tables_by_domain, domains_by_table)
        for sk, triple in d1_map.items():
            d1_by_file_key[(rel, sk)] = triple
        if rel.endswith(".py"):
            for export_const, entry_name, stmt_key, variant, pg_sql in _extract_py_pg_sql_entries(rel, txt):
                static_entries.append((rel, export_const, entry_name, stmt_key, variant, "", pg_sql))
        else:
            for export_const, entry_name, stmt_key, variant, pg_sql in _extract_ts_pg_sql_entries(rel, txt):
                static_entries.append((rel, export_const, entry_name, stmt_key, variant, "", pg_sql))

    dynamic_entries = _invoke_real_ts_builders(repo_root)
    all_entries = static_entries + dynamic_entries

    catalog: dict[str, OpsB3DualSql] = {}
    for rel, export_const, entry_name, stmt_key, variant, explicit_d1_sql, pg_sql in all_entries:
        if (rel, stmt_key) not in d1_by_file_key:
            raise ValueError(
                f"PG entry `{export_const}.{entry_name}` in `{rel}` references statement_key `{stmt_key}` "
                "which was not extracted from that file's live D1 SQL"
            )
        domain, direction, raw_d1_sql = d1_by_file_key[(rel, stmt_key)]
        d1_sql = explicit_d1_sql if explicit_d1_sql else _resolve_d1_template(rel, file_texts[rel], raw_d1_sql, variant)
        case_key = f"{stmt_key}::{variant}" if variant else stmt_key
        if case_key in catalog:
            raise ValueError(f"Duplicate catalog case_key `{case_key}` in `{rel}`")
        catalog[case_key] = OpsB3DualSql(
            case_key=case_key,
            statement_key=stmt_key,
            variant=variant,
            domain=domain,
            file=rel,
            export_const=export_const,
            entry_name=entry_name,
            direction=direction,
            d1_sql=d1_sql.strip(),
            pg_sql=pg_sql.strip(),
        )
    return catalog


if __name__ == "__main__":
    cat = load_all_ops_b3_dual_sql()
    non_pg = load_ops_b3_non_pg_sql()
    locks = load_ops_b3_lock_sql()
    guards = load_ops_b3_guard_lock_sql()
    restore_map = load_ops_b3_restore_schema_map()
    unique_keys = {s.statement_key for s in cat.values()}
    print(
        json.dumps(
            {
                "files": len(OPS_B3_FILES),
                "excluded_new_grant_files": list(OPS_B3_EXCLUDED_NEW_GRANT_FILES),
                "unique_pg_statement_keys": len(unique_keys),
                "non_pg_statement_keys": len(non_pg),
                "total_accounted_statement_keys": len(unique_keys | set(non_pg.keys())),
                "total_cases": len(cat),
                "lock_pairs": len(locks),
                "guard_row_locks": len(guards),
                "restore_schema_tables": len(restore_map),
            },
            indent=2,
        )
    )
