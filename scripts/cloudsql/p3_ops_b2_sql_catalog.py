#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 2 — `956-b2`): Single-source, stdlib-only loader for ALL 95
real D1/Cloud SQL Batch 2 inventory SQL statements across 25 D1-backed files (plus 2
explicitly exempted local ephemeral temp-dir `sqlite3` PRAGMA statements in
`retention_history_keys.py` = 97/97 inventory statements across 26 `identity=reuse` files),
plus 1 unindexed explicit-producer branch in `strategyLearningRunState.ts` (96 PG-translated
statements, 103 branch/arity cases total).

Extracts BOTH sides directly from the live production `.py` and `.ts` source files (ZERO
hand-copied SQL fragments in tests):
  1. Static Python `pg_sql` — extracted via `ast.parse` from each module's `PG_*_SQL` dict.
  2. Static TypeScript `pg_sql` — extracted directly from each file's exported `*_PG_SQL` map
     (resolving in-file template interpolations such as `STRATEGY_LEARNING_POLICY_CLOSURE_FENCE_PG_SQL`
     directly from the same production file).
  3. Dynamic TypeScript `pg_sql` — invoked directly against the REAL production TypeScript
     builder functions (`buildReadIndicatorShardsDonePgSql`, `buildLoadMatureCoverageRowsPgSql`,
     `buildEveningChainStageGuardPgSql`, `buildSchedulerFailureTicketsPgSql`,
     `buildD1OverloadPgSql`) via `tsx` or `node` (zero node_modules required for fallback).
  4. `d1_sql` — extracted directly from each production file's live D1 SQL literals via
     `inventory_all_sql._extract_python_sql_literals()` / `_extract_ts_sql_literals()` keyed
     by exact `statement_key`, resolving production template constants and runtime arities
     from the same source files.
  5. All 5 standalone advisory lock pairs (`SET LOCAL lock_timeout = '5s'` +
     `SELECT pg_advisory_xact_lock(...)`) — extracted directly from their production modules.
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

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv_mod  # noqa: E402

OPS_B2_FILES: tuple[str, ...] = (
    "ml-controller/routers/retrain_followup.py",
    "ml-controller/services/modal_app_inventory.py",
    "ml-controller/services/premarket_postclose.py",
    "ml-controller/services/retention_history_keys.py",
    "ml-controller/services/weekly_operations.py",
    "ml-controller/services/workers_ai_debate_budget.py",
    "worker/src/lib/allocatorEvFeatureArchive.ts",
    "worker/src/lib/computeProfileEvents.ts",
    "worker/src/lib/controllerResearchWorkflows.ts",
    "worker/src/lib/dataDomainBackfillRetirementReadiness.ts",
    "worker/src/lib/dataDomainFormalCutover.ts",
    "worker/src/lib/funnelStageStrategyRows.ts",
    "worker/src/lib/indicatorFinalizeLease.ts",
    "worker/src/lib/indicatorShardLedger.ts",
    "worker/src/lib/learningMirrorRecorder.ts",
    "worker/src/lib/legacyMigrationCursor.ts",
    "worker/src/lib/matureSelectionEvidenceRecovery.ts",
    "worker/src/lib/pgMirrorTriggerTasks.ts",
    "worker/src/lib/postcloseResearch.ts",
    "worker/src/lib/premarketReadinessTickets.ts",
    "worker/src/lib/retentionArchiveDailyGuarantee.ts",
    "worker/src/lib/retentionEveningChainGuard.ts",
    "worker/src/lib/schedulerPremarketProgress.ts",
    "worker/src/lib/strategyLearningRunState.ts",
    "worker/src/monitoring/chainSubStages.ts",
    "worker/src/monitoring/schedulerTickets.ts",
)

P3_OPS_B2_SHA_LOCK_PATH = SCRIPT_DIR / "p3_ops_b2_parity_sha_lock.json"

EXTRA_STRATEGY_LEARNING_KEY = (
    "extra:learning:read:strategyLearningRunState.inspectCanonicalStrategyUniverseByProducerRunId"
)


@dataclass(frozen=True)
class OpsB2DualSql:
    case_key: str        # `statement_key` or `f"{statement_key}::{variant}"`
    statement_key: str   # exact key in `scripts/cloudsql/all_sql_inventory.json` (or `extra:...`)
    variant: str | None
    domain: str          # "ops" | "learning" | "market" | "multi_domain" | "system_meta"
    file: str
    export_const: str    # e.g. `PG_RETRAIN_FOLLOWUP_SQL`, `STRATEGY_LEARNING_RUN_STATE_PG_SQL`, or builder fn
    entry_name: str
    direction: str       # "read" | "write"
    d1_sql: str
    pg_sql: str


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
    m = re.search(rf"\b(?:export\s+)?const\s+{re.escape(name)}\s*=\s*(['\"`])([\s\S]*?)\1", text)
    if not m:
        raise ValueError(f"Could not extract TS constant `{name}`")
    return m.group(2)


def _extract_ts_string_array_const(text: str, name: str) -> list[str]:
    m = re.search(rf"\bexport\s+const\s+{re.escape(name)}\s*=\s*\[([\s\S]*?)\]\s*(?:as\s+const)?", text)
    if not m:
        raise ValueError(f"Could not extract TS array constant `{name}`")
    body = m.group(1)
    # Handle spread `...EVENING_CHAIN_UPSTREAM_STAGES`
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
            # Resolve in-file template constant interpolations (e.g. STRATEGY_LEARNING_POLICY_CLOSURE_FENCE_PG_SQL)
            for ref in set(re.findall(r"\$\{([A-Z0-9_]+)\}", pg_sql)):
                pg_sql = pg_sql.replace(f"${{{ref}}}", _extract_ts_const_str(text, ref))
            out.append((export_const, entry_name, stmt_key, variant, pg_sql))
    return out


@dataclass(frozen=True)
class OpsB2ExemptSql:
    statement_key: str
    file: str
    export_const: str
    entry_name: str
    exemption: str
    reason: str


def load_ops_b2_exempt_sql(repo_root: Path = REPO_ROOT) -> dict[str, OpsB2ExemptSql]:
    """Extract explicitly exempted local-only SQLite statements (CR r1 S3: zero fake PG SQL)."""
    out: dict[str, OpsB2ExemptSql] = {}
    for rel in OPS_B2_FILES:
        if not rel.endswith(".py"):
            continue
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        tree = ast.parse(txt, filename=rel)
        for stmt in tree.body:
            if (
                isinstance(stmt, ast.Assign)
                and len(stmt.targets) == 1
                and isinstance(stmt.targets[0], ast.Name)
                and stmt.targets[0].id == "LOCAL_SQLITE_EXEMPT_SQL"
                and isinstance(stmt.value, ast.Dict)
            ):
                for k_node, v_node in zip(stmt.value.keys, stmt.value.values):
                    if not (isinstance(k_node, ast.Constant) and isinstance(k_node.value, str)):
                        continue
                    if not isinstance(v_node, ast.Dict):
                        continue
                    entry: dict[str, str] = {}
                    for ek, ev in zip(v_node.keys, v_node.values):
                        if (
                            isinstance(ek, ast.Constant)
                            and isinstance(ek.value, str)
                            and isinstance(ev, ast.Constant)
                            and isinstance(ev.value, str)
                        ):
                            entry[ek.value] = ev.value
                    if "pg_sql" in entry:
                        raise ValueError(
                            f"Exempt local SQLite entry `{k_node.value}` in `{rel}` MUST NOT define fake pg_sql"
                        )
                    stmt_key = entry["statement_key"]
                    out[stmt_key] = OpsB2ExemptSql(
                        statement_key=stmt_key,
                        file=rel,
                        export_const="LOCAL_SQLITE_EXEMPT_SQL",
                        entry_name=k_node.value,
                        exemption=entry["exemption"],
                        reason=entry["reason"],
                    )
    return out


def load_ops_b2_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str, str]]:
    """Extract all 5 standalone advisory lock `(file, lock_timeout_sql, lock_advisory_sql)` pairs
    directly from their live production files."""
    out: dict[str, tuple[str, str, str]] = {}

    # 1. Python: workers_ai_debate_budget.py
    py_rel = "ml-controller/services/workers_ai_debate_budget.py"
    py_txt = (repo_root / py_rel).read_text(encoding="utf-8-sig")
    tree = ast.parse(py_txt, filename=py_rel)
    py_consts: dict[str, str] = {}
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            if isinstance(stmt.value, ast.Constant) and isinstance(stmt.value.value, str):
                py_consts[stmt.targets[0].id] = stmt.value.value
    out["workers_ai_debate_budget"] = (
        py_rel,
        py_consts["PG_WORKERS_AI_DEBATE_BUDGET_LOCK_TIMEOUT_SQL"],
        py_consts["PG_WORKERS_AI_DEBATE_BUDGET_LOCK_SQL"],
    )

    # 2-5. TypeScript lock pairs
    ts_specs = (
        ("allocator_ev_feature_archive", "worker/src/lib/allocatorEvFeatureArchive.ts",
         "ALLOCATOR_EV_FEATURE_ARCHIVE_LOCK_TIMEOUT_PG_SQL", "ALLOCATOR_EV_FEATURE_ARCHIVE_LOCK_PG_SQL"),
        ("data_domain_formal_cutover", "worker/src/lib/dataDomainFormalCutover.ts",
         "DATA_DOMAIN_FORMAL_CUTOVER_LOCK_TIMEOUT_PG_SQL", "DATA_DOMAIN_FORMAL_CUTOVER_LOCK_PG_SQL"),
        ("premarket_readiness_settle", "worker/src/lib/premarketReadinessTickets.ts",
         "PREMARKET_READINESS_SETTLE_LOCK_TIMEOUT_PG_SQL", "PREMARKET_READINESS_SETTLE_LOCK_PG_SQL"),
        ("strategy_learning_stage", "worker/src/lib/strategyLearningRunState.ts",
         "STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL", "STRATEGY_LEARNING_STAGE_LOCK_PG_SQL"),
    )
    for key, rel, to_const, lk_const in ts_specs:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        m_to = re.search(rf"export\s+const\s+{to_const}\s*=\s*\"([^\"]+)\"", txt)
        m_lk = re.search(rf"export\s+const\s+{lk_const}\s*=\s*\n?\s*\"([^\"]+)\"", txt)
        if not m_to or not m_lk:
            raise ValueError(f"Missing {to_const}/{lk_const} in {rel}")
        out[key] = (rel, m_to.group(1), m_lk.group(1))

    return out


def _invoke_real_ts_builders(repo_root: Path) -> list[tuple[str, str, str, str, str | None, str]]:
    """Invoke ALL 5 REAL exported TypeScript SQL builder functions in `956-b2` directly via
    `tsx` (if installed) or `node` (zero node_modules required)."""
    shard_path = (repo_root / "worker/src/lib/indicatorShardLedger.ts").resolve()
    mature_path = (repo_root / "worker/src/lib/matureSelectionEvidenceRecovery.ts").resolve()
    guard_path = (repo_root / "worker/src/lib/retentionEveningChainGuard.ts").resolve()
    tickets_path = (repo_root / "worker/src/monitoring/schedulerTickets.ts").resolve()
    matrix_summary_path = (repo_root / "worker/src/lib/strategyLabelMatrixRunSummary.ts").resolve()
    l3_seal_path = (repo_root / "worker/src/lib/pipelineL3SealAcceptance.ts").resolve()
    d1_cap_path = (repo_root / "worker/src/lib/d1CapacityErrors.ts").resolve()

    local_tsx = repo_root / "worker/node_modules/.bin/tsx"
    tsx_bin = str(local_tsx) if local_tsx.is_file() else shutil.which("tsx")

    if tsx_bin:
        eval_code = f"""
import {{ buildReadIndicatorShardsDonePgSql }} from {json.dumps(str(shard_path))};
import {{ buildLoadMatureCoverageRowsPgSql }} from {json.dumps(str(mature_path))};
import {{ buildEveningChainStageGuardPgSql }} from {json.dumps(str(guard_path))};
import {{
  buildSchedulerFailureTicketsPgSql,
  buildD1OverloadPgSql,
  NON_SUCCESS_STATUSES,
  FAILURE_TICKET_LIMIT,
  D1_OVERLOAD_MARKERS,
  D1_OVERLOAD_TICKET_LIMIT,
}} from {json.dumps(str(tickets_path))};

const out = {{
  shards: {{
    in1: buildReadIndicatorShardsDonePgSql(1),
    in2: buildReadIndicatorShardsDonePgSql(2),
    in3: buildReadIndicatorShardsDonePgSql(3),
  }},
  mature: {{
    heads1: buildLoadMatureCoverageRowsPgSql(1),
    heads2: buildLoadMatureCoverageRowsPgSql(2),
  }},
  eveningGuard: {{
    stages1: buildEveningChainStageGuardPgSql(1),
    stages5: buildEveningChainStageGuardPgSql(),
  }},
  failures: {{
    statuses1: buildSchedulerFailureTicketsPgSql(1, FAILURE_TICKET_LIMIT),
    statuses6: buildSchedulerFailureTicketsPgSql(NON_SUCCESS_STATUSES.length, FAILURE_TICKET_LIMIT),
  }},
  overload: {{
    dates1: buildD1OverloadPgSql(1, D1_OVERLOAD_MARKERS.length, D1_OVERLOAD_TICKET_LIMIT),
    dates2: buildD1OverloadPgSql(2, D1_OVERLOAD_MARKERS.length, D1_OVERLOAD_TICKET_LIMIT),
    dates11: buildD1OverloadPgSql(11, D1_OVERLOAD_MARKERS.length, D1_OVERLOAD_TICKET_LIMIT),
  }},
}};
process.stdout.write(JSON.stringify(out));
"""
        proc = subprocess.run([tsx_bin, "-e", eval_code], capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"tsx builder invocation failed (rc={proc.returncode}): {proc.stderr}")
        payload = json.loads(proc.stdout)
    else:
        node_bin = shutil.which("node")
        if not node_bin:
            raise RuntimeError("Neither `tsx` nor `node` is available to invoke TS SQL builders")
        # Pure Node fallback (zero node_modules required): evaluate real TS builder slices via node:vm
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
  if (start < 0 || end < 0) throw new Error(`Builder slice not found in ${{filePath}}`);
  const slice = src.slice(start, end).replace(/\\bexport\\s+/g, '');
  const js = stripTs(slice) + `\\nmodule.exports = {{ ${{fnNames.join(', ')}} }};`;
  const sandbox = {{ ...extraCtx, module: {{ exports: {{}} }} }};
  vm.runInNewContext(js, sandbox, {{ filename: filePath }});
  return sandbox.module.exports;
}}

const summaryMod = evalSlice(
  {json.dumps(str(matrix_summary_path))},
  'export const MATRIX_RUN_SUMMARY_SCHEMA',
  'export function matrixRunSummaryRefreshSql',
  ['MATRIX_RUN_SUMMARY_CHALLENGER_VERSION', 'matrixRunSummaryUsableInline'],
);
const MATURE_SUMMARY_USABLE = summaryMod.matrixRunSummaryUsableInline('mr', summaryMod.MATRIX_RUN_SUMMARY_CHALLENGER_VERSION);

const l3Mod = evalSlice(
  {json.dumps(str(l3_seal_path))},
  'export const EVENING_CHAIN_UPSTREAM_STAGES',
  'const EVENING_CHAIN_UPSTREAM_STAGE_SQL_LIST',
  ['EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES'],
);

const d1CapMod = evalSlice(
  {json.dumps(str(d1_cap_path))},
  'export const D1_OVERLOAD_MARKERS',
  'export const D1_CONNECTION_LOST',
  ['D1_OVERLOAD_MARKERS'],
);

const shardMod = evalSlice(
  {json.dumps(str(shard_path))},
  'export function buildReadIndicatorShardsDonePgSql',
  'export const INDICATOR_SHARD_LEDGER_PG_SQL',
  ['buildReadIndicatorShardsDonePgSql'],
);

const matureMod = evalSlice(
  {json.dumps(str(mature_path))},
  'export function buildLoadMatureCoverageRowsPgSql',
  'export const MATURE_SELECTION_EVIDENCE_RECOVERY_PG_SQL',
  ['buildLoadMatureCoverageRowsPgSql'],
  {{ MATURE_SUMMARY_USABLE }},
);

const guardMod = evalSlice(
  {json.dumps(str(guard_path))},
  'export function buildEveningChainStageGuardPgSql',
  'export const RETENTION_EVENING_CHAIN_GUARD_PG_SQL',
  ['buildEveningChainStageGuardPgSql'],
  {{ EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES: l3Mod.EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES }},
);

const ticketsSrc = fs.readFileSync({json.dumps(str(tickets_path))}, 'utf8');
const failureLimit = Number(/export const FAILURE_TICKET_LIMIT = (\\d+)/.exec(ticketsSrc)[1]);
const overloadLimit = Number(/export const D1_OVERLOAD_TICKET_LIMIT = (\\d+)/.exec(ticketsSrc)[1]);
const nonSuccess = evalSlice(
  {json.dumps(str(tickets_path))},
  'export const NON_SUCCESS_STATUSES',
  'const UNSETTLED_STALE_MS',
  ['NON_SUCCESS_STATUSES'],
).NON_SUCCESS_STATUSES;

const ticketsMod = evalSlice(
  {json.dumps(str(tickets_path))},
  'export function buildSchedulerFailureTicketsPgSql',
  'export const SCHEDULER_TICKETS_MONITORING_PG_SQL',
  ['buildSchedulerFailureTicketsPgSql', 'buildD1OverloadPgSql'],
  {{
    NON_SUCCESS_STATUSES: nonSuccess,
    FAILURE_TICKET_LIMIT: failureLimit,
    D1_OVERLOAD_MARKERS: d1CapMod.D1_OVERLOAD_MARKERS,
    D1_OVERLOAD_TICKET_LIMIT: overloadLimit,
  }},
);

const out = {{
  shards: {{
    in1: shardMod.buildReadIndicatorShardsDonePgSql(1),
    in2: shardMod.buildReadIndicatorShardsDonePgSql(2),
    in3: shardMod.buildReadIndicatorShardsDonePgSql(3),
  }},
  mature: {{
    heads1: matureMod.buildLoadMatureCoverageRowsPgSql(1),
    heads2: matureMod.buildLoadMatureCoverageRowsPgSql(2),
  }},
  eveningGuard: {{
    stages1: guardMod.buildEveningChainStageGuardPgSql(1),
    stages5: guardMod.buildEveningChainStageGuardPgSql(),
  }},
  failures: {{
    statuses1: ticketsMod.buildSchedulerFailureTicketsPgSql(1, failureLimit),
    statuses6: ticketsMod.buildSchedulerFailureTicketsPgSql(nonSuccess.length, failureLimit),
  }},
  overload: {{
    dates1: ticketsMod.buildD1OverloadPgSql(1, d1CapMod.D1_OVERLOAD_MARKERS.length, overloadLimit),
    dates2: ticketsMod.buildD1OverloadPgSql(2, d1CapMod.D1_OVERLOAD_MARKERS.length, overloadLimit),
    dates11: ticketsMod.buildD1OverloadPgSql(11, d1CapMod.D1_OVERLOAD_MARKERS.length, overloadLimit),
  }},
}};
process.stdout.write(JSON.stringify(out));
"""
        proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"node builder invocation failed (rc={proc.returncode}): {proc.stderr}")
        payload = json.loads(proc.stdout)

    out: list[tuple[str, str, str, str, str | None, str]] = []
    for variant, sql in payload["shards"].items():
        out.append((
            "worker/src/lib/indicatorShardLedger.ts",
            "buildReadIndicatorShardsDonePgSql",
            variant,
            "ops:read:4bfe1a4231eef369",
            variant,
            sql,
        ))
    for variant, sql in payload["mature"].items():
        out.append((
            "worker/src/lib/matureSelectionEvidenceRecovery.ts",
            "buildLoadMatureCoverageRowsPgSql",
            variant,
            "learning:read:b9db680449f02bf4",
            variant,
            sql,
        ))
    for variant, sql in payload["eveningGuard"].items():
        out.append((
            "worker/src/lib/retentionEveningChainGuard.ts",
            "buildEveningChainStageGuardPgSql",
            variant,
            "ops:read:5743e794712f915b",
            variant,
            sql,
        ))
    for variant, sql in payload["failures"].items():
        out.append((
            "worker/src/monitoring/schedulerTickets.ts",
            "buildSchedulerFailureTicketsPgSql",
            variant,
            "ops:read:ceb85f033c2d2d38",
            variant,
            sql,
        ))
    for variant, sql in payload["overload"].items():
        out.append((
            "worker/src/monitoring/schedulerTickets.ts",
            "buildD1OverloadPgSql",
            variant,
            "ops:read:cf1c9c723e6939b5",
            variant,
            sql,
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

    # Also extract the explicit-producerRunId SQL in strategyLearningRunState.ts (omitted by inventory regex)
    if rel_path == "worker/src/lib/strategyLearningRunState.ts":
        m = re.search(
            r"const row = await db\.prepare\(`(\s*SELECT \? AS producer_run_id[\s\S]*?)`\)",
            text,
        )
        if not m:
            raise ValueError("Could not extract inspectCanonicalStrategyUniverse explicit-producer SQL")
        out[EXTRA_STRATEGY_LEARNING_KEY] = ("learning", "read", m.group(1).strip())

    return out


def _resolve_d1_template(
    repo_root: Path,
    rel_path: str,
    text: str,
    raw_d1_sql: str,
    variant: str | None,
) -> str:
    """Resolve production TS template interpolations in `raw_d1_sql` using constants from source."""
    sql = raw_d1_sql

    if rel_path == "worker/src/lib/allocatorEvFeatureArchive.ts":
        if "${REFERENCE_INDEX}" in sql:
            ref_idx = _extract_ts_const_str(text, "REFERENCE_INDEX")
            sql = sql.replace("${REFERENCE_INDEX}", ref_idx)

    elif rel_path == "worker/src/lib/indicatorShardLedger.ts":
        if "${keys.map(() => '?').join(',')}" in sql:
            n = int(variant.removeprefix("in")) if variant and variant.startswith("in") else 1
            sql = sql.replace("${keys.map(() => '?').join(',')}", ",".join(["?"] * n))

    elif rel_path == "worker/src/lib/matureSelectionEvidenceRecovery.ts":
        if "${targetRows}" in sql:
            n = int(variant.removeprefix("heads")) if variant and variant.startswith("heads") else 1
            sql = sql.replace("${targetRows}", ", ".join(["(?, ?)"] * n))
        if "${MATURE_SUMMARY_USABLE}" in sql:
            sum_txt = (repo_root / "worker/src/lib/strategyLabelMatrixRunSummary.ts").read_text(encoding="utf-8-sig")
            schema_v = _extract_ts_const_str(sum_txt, "MATRIX_RUN_SUMMARY_SCHEMA")
            chal_v = _extract_ts_const_str(sum_txt, "MATRIX_RUN_SUMMARY_CHALLENGER_VERSION")
            usable = (
                f"(mr.status='ready' AND mr.summary_version='{schema_v}|{chal_v}'"
                " AND mr.summary_contract_rows=mr.summary_matrix_rows)"
            )
            sql = sql.replace("${MATURE_SUMMARY_USABLE}", usable)

    elif rel_path == "worker/src/lib/retentionEveningChainGuard.ts":
        if "${EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.map(() => '?').join(', ')}" in sql:
            n = int(variant.removeprefix("stages")) if variant and variant.startswith("stages") else 5
            sql = sql.replace(
                "${EVENING_CHAIN_OVERNIGHT_REQUIRED_STAGES.map(() => '?').join(', ')}",
                ", ".join(["?"] * n),
            )

    elif rel_path == "worker/src/lib/strategyLearningRunState.ts":
        if "${policyClosureFence}" in sql:
            fence = _extract_ts_const_str(text, "policyClosureFence")
            sql = sql.replace("${policyClosureFence}", fence)

    elif rel_path == "worker/src/monitoring/chainSubStages.ts":
        if "${PROGRESS_STAGES.map((stage) => `'${stage}'`).join(', ')}" in sql:
            stages = _extract_ts_string_array_const(text, "PROGRESS_STAGES")
            sql = sql.replace(
                "${PROGRESS_STAGES.map((stage) => `'${stage}'`).join(', ')}",
                ", ".join(f"'{s}'" for s in stages),
            )

    elif rel_path == "worker/src/monitoring/schedulerTickets.ts":
        if "${NON_SUCCESS_STATUSES.map(() => '?').join(', ')}" in sql:
            n = int(variant.removeprefix("statuses")) if variant and variant.startswith("statuses") else 6
            sql = sql.replace("${NON_SUCCESS_STATUSES.map(() => '?').join(', ')}", ", ".join(["?"] * n))
        if "${FAILURE_TICKET_LIMIT}" in sql:
            m_lim = re.search(r"export const FAILURE_TICKET_LIMIT = (\d+)", text)
            assert m_lim is not None
            sql = sql.replace("${FAILURE_TICKET_LIMIT}", m_lim.group(1))
        if "${D1_OVERLOAD_TICKET_LIMIT}" in sql:
            m_lim = re.search(r"export const D1_OVERLOAD_TICKET_LIMIT = (\d+)", text)
            assert m_lim is not None
            sql = sql.replace("${D1_OVERLOAD_TICKET_LIMIT}", m_lim.group(1))
        if "${overloadMatch(" in sql:
            d1_cap_txt = (repo_root / "worker/src/lib/d1CapacityErrors.ts").read_text(encoding="utf-8-sig")
            markers = _extract_ts_string_array_const(d1_cap_txt, "D1_OVERLOAD_MARKERS")
            for col in ("last_error", "last_summary"):
                expr = " OR ".join(f"instr(IFNULL({col}, ''), ?) > 0" for _ in markers)
                sql = sql.replace(f"${{overloadMatch('{col}')}}", expr)
        if "${Array(dates).fill('?').join(', ')}" in sql:
            n = int(variant.removeprefix("dates")) if variant and variant.startswith("dates") else 11
            sql = sql.replace("${Array(dates).fill('?').join(', ')}", ", ".join(["?"] * n))

    if "${" in sql:
        raise ValueError(f"Unresolved template interpolation in {rel_path} ({variant}): {sql[:200]}")
    return sql


def load_all_ops_b2_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, OpsB2DualSql]:
    """Load all 103 `(d1_sql, pg_sql)` cases (95 real D1/Cloud SQL inventory keys + 1 extra
    statement; excludes the 2 explicitly exempted local temp-dir SQLite PRAGMAs in
    `retention_history_keys.py`) directly from production source."""
    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)

    d1_by_file: dict[str, dict[str, tuple[str, str, str]]] = {}
    raw_texts: dict[str, str] = {}
    pg_entries: list[tuple[str, str, str, str, str | None, str]] = []

    for rel in OPS_B2_FILES:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        raw_texts[rel] = txt
        d1_by_file[rel] = _extract_d1_sql_by_statement_key(rel, txt, tables_by_domain, domains_by_table)
        extracted_pg = (
            _extract_py_pg_sql_entries(rel, txt)
            if rel.endswith(".py")
            else _extract_ts_pg_sql_entries(rel, txt)
        )
        for export_const, entry_name, stmt_key, variant, pg_sql in extracted_pg:
            pg_entries.append((rel, export_const, entry_name, stmt_key, variant, pg_sql))

    pg_entries.extend(_invoke_real_ts_builders(repo_root))

    catalog: dict[str, OpsB2DualSql] = {}
    for rel, export_const, entry_name, stmt_key, variant, pg_sql in pg_entries:
        if stmt_key not in d1_by_file[rel]:
            raise KeyError(
                f"PG SQL entry `{export_const}.{entry_name}` references unknown statement_key `{stmt_key}` "
                f"in `{rel}`; known keys: {sorted(d1_by_file[rel].keys())}"
            )
        domain, direction, raw_d1 = d1_by_file[rel][stmt_key]
        d1_sql = _resolve_d1_template(repo_root, rel, raw_texts[rel], raw_d1, variant)
        case_key = f"{stmt_key}::{variant}" if variant else stmt_key
        if case_key in catalog:
            raise ValueError(f"Duplicate case_key `{case_key}` in 956-b2 catalog")
        catalog[case_key] = OpsB2DualSql(
            case_key=case_key,
            statement_key=stmt_key,
            variant=variant,
            domain=domain,
            file=rel,
            export_const=export_const,
            entry_name=entry_name,
            direction=direction,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
        )

    return catalog


if __name__ == "__main__":
    cat = load_all_ops_b2_dual_sql(REPO_ROOT)
    exempt = load_ops_b2_exempt_sql(REPO_ROOT)
    locks = load_ops_b2_lock_sql(REPO_ROOT)
    inv_keys = {s.statement_key for s in cat.values() if not s.statement_key.startswith("extra:")}
    extra_keys = {s.statement_key for s in cat.values() if s.statement_key.startswith("extra:")}
    print(
        json.dumps(
            {
                "files": len(OPS_B2_FILES),
                "cases": len(cat),
                "inventory_verified_statement_keys": len(inv_keys),
                "inventory_exempt_local_sqlite_keys": len(exempt),
                "extra_statement_keys": len(extra_keys),
                "locks": sorted(locks.keys()),
            },
            indent=2,
        )
    )
