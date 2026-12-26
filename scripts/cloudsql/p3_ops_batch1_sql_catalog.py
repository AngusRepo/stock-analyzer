#!/usr/bin/env python3
"""Card #956 (P3 `ops` Phase 1 Batch 1, r2): Single-source, stdlib-only loader for ALL 121
Batch 1 SQL statements (120 `ops` + 1 `multi_domain` in `retentionReleaseReconciliation.ts`,
138 branch/arity variants across 12 `identity=reuse` Worker files).

Extracts BOTH sides directly from the live production `.ts` source files (ZERO copy-pasted
SQL in tests):
  1. Static `pg_sql` — extracted directly from each production file's exported `*_PG_SQL` map.
  2. Dynamic `pg_sql` — invoked directly against the REAL production TypeScript builders
     (`buildUpdateSchedulerExecutionTicketPgSql`, `buildLoadSchedulerExecutionTicketsPgSql`,
     `buildLoadLatestSchedulerRootTicketsPgSql`, `buildReadSourceReleaseReceiptsPgSql`) via
     `tsx` / `node` (CR r1 F3: arities 1, 2, 3 and with/without canonical guard).
  3. `d1_sql` — extracted directly from each production file's live D1 SQL literals via
     `inventory_all_sql._extract_ts_sql_literals()` keyed by exact `statement_key`, resolving
     production template constants and runtime branch/arity variants from the same `.ts` source.
  4. Standalone advisory lock constants (`POST_VERIFY_RECEIPT_LOCK_TIMEOUT_PG_SQL`,
     `POST_VERIFY_RECEIPT_LOCK_PG_SQL`) — extracted directly from `postVerifyTaskCheckpoint.ts`.

Excluded from Batch 1 to preserve 100% `identity=reuse` (tracked for dedicated `new-grant` batch):
  - `worker/src/lib/premarketEvidenceStage.ts` (6 statements; transitive import of `nativePaperJobMain.ts`)
  - `worker/src/lib/artifactExpiry.ts` (10 statements; transitive import of `nativePaperJobMain.ts`)
"""
from __future__ import annotations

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

OPS_BATCH1_FILES: tuple[str, ...] = (
    "worker/src/lib/pipelineStageLease.ts",
    "worker/src/lib/schedulerExecutionTickets.ts",
    "worker/src/lib/opsChainStageState.ts",
    "worker/src/lib/postVerifyTaskCheckpoint.ts",
    "worker/src/lib/screenerRecoveryWatchdog.ts",
    "worker/src/lib/maintenanceLeaseYield.ts",
    "worker/src/lib/finlabCompletionOutbox.ts",
    "worker/src/lib/postScreenerContinuation.ts",
    "worker/src/lib/eveningChainRootClosure.ts",
    "worker/src/lib/maintenanceBacklogDrain.ts",
    "worker/src/lib/retentionReleaseReconciliation.ts",
    "worker/src/lib/retentionRunLedger.ts",
)

OPS_BATCH1_EXCLUDED_NEW_GRANT_FILES: dict[str, str] = {
    "worker/src/lib/premarketEvidenceStage.ts": (
        "native_identity_hit: transitive import of worker/src/node-runner/nativePaperJobMain.ts "
        "(6 ops statements deferred to dedicated new-grant batch)"
    ),
    "worker/src/lib/artifactExpiry.ts": (
        "native_identity_hit: transitive import of worker/src/node-runner/nativePaperJobMain.ts "
        "(10 ops statements deferred to dedicated new-grant batch)"
    ),
}

P3_OPS_BATCH1_SHA_LOCK_PATH = SCRIPT_DIR / "p3_ops_batch1_parity_sha_lock.json"


@dataclass(frozen=True)
class OpsBatch1DualSql:
    case_key: str        # `statement_key` or `f"{statement_key}::{variant}"`
    statement_key: str   # exact key in `scripts/cloudsql/all_sql_inventory.json`
    variant: str | None
    domain: str          # "ops" (or "multi_domain" executed on "ops" schema)
    file: str
    export_const: str    # e.g. `PIPELINE_STAGE_LEASE_PG_SQL` or builder function name
    entry_name: str      # e.g. `claimStage` or `in2_with_guard`
    direction: str       # "read" | "write"
    d1_sql: str
    pg_sql: str


_PG_SQL_EXPORT_RE = re.compile(
    r"export\s+const\s+([A-Z0-9_]+_PG_SQL)\s*=\s*\{([\s\S]*?)\n\}\s*as\s+const",
)
_PG_SQL_ENTRY_RE = re.compile(
    r"^\s{2}([A-Za-z_][A-Za-z0-9_]*)\s*:\s*\{\s*\n"
    r"\s*statementKey\s*:\s*'([^']+)'\s*,\s*\n"
    r"(?:\s*variant\s*:\s*'([^']+)'\s*,\s*\n)?"
    r"\s*pgSql\s*:\s*`([\s\S]*?)`\s*,?\s*\n\s{2}\}",
    re.MULTILINE,
)


def _extract_exported_pg_sql_entries(rel_path: str, text: str) -> list[tuple[str, str, str, str | None, str]]:
    """Return list of `(export_const, entry_name, statement_key, variant, pg_sql)` from `*_PG_SQL`."""
    out: list[tuple[str, str, str, str | None, str]] = []
    for block_m in _PG_SQL_EXPORT_RE.finditer(text):
        export_const = block_m.group(1)
        body = block_m.group(2)
        for entry_m in _PG_SQL_ENTRY_RE.finditer(body):
            entry_name = entry_m.group(1)
            stmt_key = entry_m.group(2)
            variant = entry_m.group(3)
            pg_sql = entry_m.group(4)
            out.append((export_const, entry_name, stmt_key, variant, pg_sql))
    if not out:
        raise ValueError(f"No exported *_PG_SQL entries found in {rel_path}")
    return out


def load_post_verify_receipt_lock_sql(repo_root: Path = REPO_ROOT) -> tuple[str, str]:
    """Extract standalone PG advisory-lock timeout + lock SQL constants directly from `postVerifyTaskCheckpoint.ts`."""
    text = (repo_root / "worker/src/lib/postVerifyTaskCheckpoint.ts").read_text(encoding="utf-8")
    m_to = re.search(
        r"export\s+const\s+POST_VERIFY_RECEIPT_LOCK_TIMEOUT_PG_SQL\s*=\s*\"([^\"]+)\"",
        text,
    )
    m_lk = re.search(
        r"export\s+const\s+POST_VERIFY_RECEIPT_LOCK_PG_SQL\s*=\s*\n?\s*\"([^\"]+)\"",
        text,
    )
    if not m_to or not m_lk:
        raise ValueError("Missing POST_VERIFY_RECEIPT_LOCK_*_PG_SQL exports in postVerifyTaskCheckpoint.ts")
    return m_to.group(1), m_lk.group(1)


def load_strategy_learning_stage_lock_sql(repo_root: Path = REPO_ROOT) -> tuple[str, str]:
    """Extract standalone PG advisory-lock timeout + lock SQL constants directly from `pipelineStageLease.ts`."""
    text = (repo_root / "worker/src/lib/pipelineStageLease.ts").read_text(encoding="utf-8")
    m_to = re.search(
        r"export\s+const\s+STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL\s*=\s*\"([^\"]+)\"",
        text,
    )
    m_lk = re.search(
        r"export\s+const\s+STRATEGY_LEARNING_STAGE_LOCK_PG_SQL\s*=\s*\n?\s*\"([^\"]+)\"",
        text,
    )
    if not m_to or not m_lk:
        raise ValueError("Missing STRATEGY_LEARNING_STAGE_LOCK_*_PG_SQL exports in pipelineStageLease.ts")
    return m_to.group(1), m_lk.group(1)


def load_strategy_learning_reclaim_peer_sql(
    repo_root: Path = REPO_ROOT,
    peer_ref: str = "origin/gemini/card-956-p3-ops-b2",
) -> tuple[str, str, str]:
    """Extract real production `(lock_timeout_sql, lock_advisory_sql, reclaim_pg_sql)` from
    `worker/src/lib/strategyLearningRunState.ts` (local working tree if already merged, else
    from `peer_ref` via `git show`). ZERO hand-written SQL!"""
    rel = "worker/src/lib/strategyLearningRunState.ts"
    local_path = repo_root / rel
    text = local_path.read_text(encoding="utf-8") if local_path.is_file() else ""
    if "STRATEGY_LEARNING_RUN_STATE_PG_SQL" not in text:
        proc = subprocess.run(
            ["git", "show", f"{peer_ref}:{rel}"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode != 0 or "STRATEGY_LEARNING_RUN_STATE_PG_SQL" not in proc.stdout:
            raise RuntimeError(
                f"Unable to load production STRATEGY_LEARNING_RUN_STATE_PG_SQL from local {rel} "
                f"or git ref {peer_ref}: {proc.stderr.strip()}"
            )
        text = proc.stdout

    m_to = re.search(
        r"export\s+const\s+STRATEGY_LEARNING_STAGE_LOCK_TIMEOUT_PG_SQL\s*=\s*\"([^\"]+)\"",
        text,
    )
    m_lk = re.search(
        r"export\s+const\s+STRATEGY_LEARNING_STAGE_LOCK_PG_SQL\s*=\s*\n?\s*\"([^\"]+)\"",
        text,
    )
    if not m_to or not m_lk:
        raise ValueError("Missing STRATEGY_LEARNING_STAGE_LOCK_*_PG_SQL in peer strategyLearningRunState.ts")

    entries = _extract_exported_pg_sql_entries(rel, text)
    reclaim_hits = [pg_sql for _, name, _, _, pg_sql in entries if name == "reclaimStrategyLearningFinalizedLease"]
    if len(reclaim_hits) != 1:
        raise ValueError(
            f"Expected 1 reclaimStrategyLearningFinalizedLease entry in peer {rel}, got {len(reclaim_hits)}"
        )
    return m_to.group(1), m_lk.group(1), reclaim_hits[0]


def _invoke_real_ts_builders(repo_root: Path) -> list[tuple[str, str, str, str, str | None, str]]:
    """Invoke the REAL exported TypeScript SQL builder functions in `schedulerExecutionTickets.ts`
    and `retentionReleaseReconciliation.ts` directly via `tsx` (if installed) or `node`.

    Returns list of `(rel_path, export_const, entry_name, statement_key, variant, pg_sql)`.
    """
    sched_path = (repo_root / "worker/src/lib/schedulerExecutionTickets.ts").resolve()
    recon_path = (repo_root / "worker/src/lib/retentionReleaseReconciliation.ts").resolve()

    local_tsx = repo_root / "worker/node_modules/.bin/tsx"
    tsx_bin = str(local_tsx) if local_tsx.is_file() else shutil.which("tsx")

    if tsx_bin:
        eval_code = f"""
import {{
  buildUpdateSchedulerExecutionTicketPgSql,
  buildLoadSchedulerExecutionTicketsPgSql,
  buildLoadLatestSchedulerRootTicketsPgSql,
}} from {json.dumps(str(sched_path))};
import {{
  buildReadSourceReleaseReceiptsPgSql,
}} from {json.dumps(str(recon_path))};

const out = {{
  update: {{}},
  loadDates: {{}},
  loadLatestRoots: {{}},
  sourceRelease: buildReadSourceReleaseReceiptsPgSql('ops'),
}};
for (const n of [1, 2, 3]) {{
  out.update[`in${{n}}_no_guard`] = buildUpdateSchedulerExecutionTicketPgSql(n, false);
  out.update[`in${{n}}_with_guard`] = buildUpdateSchedulerExecutionTicketPgSql(n, true);
  out.loadDates[`in${{n}}`] = buildLoadSchedulerExecutionTicketsPgSql(n);
  out.loadLatestRoots[`in${{n}}`] = buildLoadLatestSchedulerRootTicketsPgSql(n);
}}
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
        # Execute the REAL production TS builder code directly in Node (no node_modules required)
        eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');

function stripTs(code) {{
  if (typeof mod.stripTypeScriptTypes === 'function') {{
    return mod.stripTypeScriptTypes(code, {{ mode: 'strip' }});
  }}
  return code
    .replace(/function\\s+([A-Za-z0-9_]+)\\s*\\(([^)]*)\\)\\s*:\\s*string\\s*\\{{/g, (_, fn, params) => {{
      const clean = params.replace(/:\\s*[A-Za-z0-9_|\\[\\]<> ]+/g, '');
      return `function ${{fn}}(${{clean}}) {{`;
    }});
}}

function loadBuildersFromSlice(filePath, startMarker, endMarker, fnNames) {{
  const src = fs.readFileSync(filePath, 'utf8');
  const start = src.indexOf(startMarker);
  const end = src.indexOf(endMarker, start);
  if (start < 0 || end < 0) throw new Error(`Builder slice not found in ${{filePath}}`);
  const slice = src.slice(start, end).replace(/\\bexport\\s+/g, '');
  const js = stripTs(slice) + `\\nmodule.exports = {{ ${{fnNames.join(', ')}} }};`;
  const sandbox = {{ module: {{ exports: {{}} }} }};
  vm.runInNewContext(js, sandbox, {{ filename: filePath }});
  return sandbox.module.exports;
}}

const sched = loadBuildersFromSlice(
  {json.dumps(str(sched_path))},
  'export function buildUpdateSchedulerExecutionTicketPgSql',
  'export const SCHEDULER_EXECUTION_TICKETS_PG_SQL',
  [
    'buildUpdateSchedulerExecutionTicketPgSql',
    'buildLoadSchedulerExecutionTicketsPgSql',
    'buildLoadLatestSchedulerRootTicketsPgSql',
  ],
);
const recon = loadBuildersFromSlice(
  {json.dumps(str(recon_path))},
  'const VALID_SOURCE_RELEASE_DOMAINS',
  'export const RETENTION_RELEASE_RECONCILIATION_PG_SQL',
  ['buildReadSourceReleaseReceiptsPgSql'],
);

const out = {{
  update: {{}},
  loadDates: {{}},
  loadLatestRoots: {{}},
  sourceRelease: recon.buildReadSourceReleaseReceiptsPgSql('ops'),
}};
for (const n of [1, 2, 3]) {{
  out.update[`in${{n}}_no_guard`] = sched.buildUpdateSchedulerExecutionTicketPgSql(n, false);
  out.update[`in${{n}}_with_guard`] = sched.buildUpdateSchedulerExecutionTicketPgSql(n, true);
  out.loadDates[`in${{n}}`] = sched.buildLoadSchedulerExecutionTicketsPgSql(n);
  out.loadLatestRoots[`in${{n}}`] = sched.buildLoadLatestSchedulerRootTicketsPgSql(n);
}}
process.stdout.write(JSON.stringify(out));
"""
        proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"node builder invocation failed (rc={proc.returncode}): {proc.stderr}")
        payload = json.loads(proc.stdout)

    out: list[tuple[str, str, str, str, str | None, str]] = []
    for variant, sql in payload["update"].items():
        out.append((
            "worker/src/lib/schedulerExecutionTickets.ts",
            "buildUpdateSchedulerExecutionTicketPgSql",
            variant,
            "ops:write:3c75db42995d4ff1",
            variant,
            sql,
        ))
    for variant, sql in payload["loadDates"].items():
        out.append((
            "worker/src/lib/schedulerExecutionTickets.ts",
            "buildLoadSchedulerExecutionTicketsPgSql",
            variant,
            "ops:read:883713bab3db9be4",
            variant,
            sql,
        ))
    for variant, sql in payload["loadLatestRoots"].items():
        out.append((
            "worker/src/lib/schedulerExecutionTickets.ts",
            "buildLoadLatestSchedulerRootTicketsPgSql",
            variant,
            "ops:read:f91aa1b1cf846722",
            variant,
            sql,
        ))
    out.append((
        "worker/src/lib/retentionReleaseReconciliation.ts",
        "buildReadSourceReleaseReceiptsPgSql",
        "ops",
        "multi_domain:read:ffe4146265d50cba",
        None,
        payload["sourceRelease"],
    ))
    return out


def _extract_const_str(text: str, name: str) -> str:
    m = re.search(rf"\bconst\s+{re.escape(name)}\s*=\s*(['\"`])([\s\S]*?)\1", text)
    if not m:
        raise ValueError(f"Could not extract TS constant `{name}`")
    return m.group(2)


def _extract_ternary_true_branch(text: str, var_name: str) -> str:
    m = re.search(
        rf"\bconst\s+{re.escape(var_name)}\s*=[\s\S]*?\?\s*`([\s\S]*?)`\s*:\s*(?:'[^']*'|\"[^\"]*\"|`[^`]*`)",
        text,
    )
    if not m:
        raise ValueError(f"Could not extract ternary true branch for `{var_name}`")
    return m.group(1)


def _extract_d1_sql_by_statement_key(
    rel_path: str,
    text: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
) -> dict[str, tuple[str, str, str]]:
    """Return `{statement_key: (domain, direction, raw_d1_sql)}` directly from live TS source."""
    extracted = inv_mod._extract_ts_sql_literals(text, rel_path=rel_path)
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
        if domain == "non_domain":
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


def _resolve_d1_template(rel_path: str, text: str, raw_d1_sql: str, variant: str | None) -> str:
    """Resolve production TS template interpolations in `raw_d1_sql` using constants from `text`."""
    sql = raw_d1_sql

    if rel_path == "worker/src/lib/opsChainStageState.ts":
        state_tbl = _extract_const_str(text, "STATE")
        trans_tbl = _extract_const_str(text, "TRANSITIONS")
        carry_fn_m = re.search(r"const\s+carry\s*=\s*\(column:\s*string\)\s*=>\s*`([\s\S]*?)`", text)
        if not carry_fn_m:
            raise ValueError("Could not extract `carry` helper from opsChainStageState.ts")
        carry_tmpl = carry_fn_m.group(1).replace("${STATE}", state_tbl)
        sql = re.sub(
            r"\$\{carry\('([^']+)'\)\}",
            lambda m: carry_tmpl.replace("${column}", m.group(1)),
            sql,
        )
        sql = sql.replace("${STATE}", state_tbl).replace("${TRANSITIONS}", trans_tbl)

    elif rel_path == "worker/src/lib/postVerifyTaskCheckpoint.ts":
        if "${authority}" in sql:
            authority_sql = _extract_const_str(text, "authority")
            sql = sql.replace("${authority}", authority_sql)

    elif rel_path == "worker/src/lib/eveningChainRootClosure.ts":
        if "${PREMARKET_RESUME_WINDOW_EXPIRED}" in sql:
            const_val = _extract_const_str(text, "PREMARKET_RESUME_WINDOW_EXPIRED")
            sql = sql.replace("${PREMARKET_RESUME_WINDOW_EXPIRED}", const_val)

    elif rel_path == "worker/src/lib/retentionReleaseReconciliation.ts":
        if "${sourceReleaseTable(source.sourceDomain)}" in sql:
            sql = sql.replace("${sourceReleaseTable(source.sourceDomain)}", "ops_retention_releases_v1")

    elif rel_path == "worker/src/lib/postScreenerContinuation.ts":
        stage_const = _extract_const_str(text, "PIPELINE_AUTO_REDISPATCH_STAGE")
        if "${PIPELINE_AUTO_REDISPATCH_STAGE}" in sql:
            sql = sql.replace("${PIPELINE_AUTO_REDISPATCH_STAGE}", stage_const)
        if "${transient ?" in sql:
            m = re.search(r"\$\{transient\s*\?\s*`([\s\S]*?)`\s*:\s*''\}", sql)
            if not m:
                raise ValueError("Could not resolve transient ternary in postScreenerContinuation.ts")
            repl = m.group(1).replace("${PIPELINE_AUTO_REDISPATCH_STAGE}", stage_const) if variant == "transient" else ""
            sql = sql[: m.start()] + repl + sql[m.end() :]

    elif rel_path == "worker/src/lib/pipelineStageLease.ts":
        if "${authoritySql}" in sql:
            authority_sql = _extract_const_str(text, "authoritySql")
            sql = sql.replace("${authoritySql}", authority_sql)
        if "${noForeignLiveStrategyLearningSql}" in sql:
            if variant == "post_verify":
                sub = _extract_ternary_true_branch(text, "noForeignLiveStrategyLearningSql")
            else:
                sub = "1=1"
            sql = sql.replace("${noForeignLiveStrategyLearningSql}", sub)
        if "${liveStrategyLearningGuardSql}" in sql:
            if variant == "post_verify":
                all_matches = list(
                    re.finditer(
                        r"\bconst\s+liveStrategyLearningGuardSql\s*=[\s\S]*?\?\s*`([\s\S]*?)`\s*:\s*''",
                        text,
                    )
                )
                if len(all_matches) < 2:
                    raise ValueError("Expected 2 liveStrategyLearningGuardSql definitions in pipelineStageLease.ts")
                sub = all_matches[1].group(1) if "authority.business_date" in sql else all_matches[0].group(1)
            else:
                sub = ""
            sql = sql.replace("${liveStrategyLearningGuardSql}", sub)
        if "${canonicalFenceSql}" in sql:
            sub = "AND canonical_run_id=?" if variant == "fenced" else ""
            sql = sql.replace("${canonicalFenceSql}", sub)

    elif rel_path == "worker/src/lib/schedulerExecutionTickets.ts":
        if "${ABANDONED_RUNNING_ERROR}" in sql:
            sql = sql.replace("${ABANDONED_RUNNING_ERROR}", _extract_const_str(text, "ABANDONED_RUNNING_ERROR"))
        if "${placeholders}" in sql:
            m_arity = re.search(r"in(\d+)", variant or "")
            arity = int(m_arity.group(1)) if m_arity else 2
            sql = sql.replace("${placeholders}", ", ".join(["?"] * arity))
        if "${canonicalGuard}" in sql:
            if variant and variant.endswith("_with_guard"):
                guard = _extract_ternary_true_branch(text, "canonicalGuard")
            else:
                guard = ""
            sql = sql.replace("${canonicalGuard}", guard)
        if "${originClause}" in sql:
            if variant == "with_origin":
                clause = _extract_ternary_true_branch(text, "originClause")
            else:
                clause = ""
            sql = sql.replace("${originClause}", clause)

    if "${" in sql:
        raise ValueError(f"Unresolved TS template interpolation in {rel_path} (variant={variant}): {sql}")
    return sql


def load_all_ops_batch1_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, OpsBatch1DualSql]:
    """Load 100% of Card #956 Batch 1 production D1+PG SQL pairs directly from source."""
    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)
    catalog: dict[str, OpsBatch1DualSql] = {}
    file_texts: dict[str, str] = {}
    d1_maps: dict[str, dict[str, tuple[str, str, str]]] = {}

    for rel_path in OPS_BATCH1_FILES:
        text = (repo_root / rel_path).read_text(encoding="utf-8")
        file_texts[rel_path] = text
        d1_by_key = _extract_d1_sql_by_statement_key(rel_path, text, tables_by_domain, domains_by_table)
        d1_maps[rel_path] = d1_by_key
        pg_entries = _extract_exported_pg_sql_entries(rel_path, text)

        for export_const, entry_name, stmt_key, variant, pg_sql in pg_entries:
            if stmt_key not in d1_by_key:
                raise ValueError(
                    f"PG SQL entry {export_const}.{entry_name} in {rel_path} references unknown statementKey {stmt_key}"
                )
            domain, direction, raw_d1_sql = d1_by_key[stmt_key]
            resolved_d1_sql = _resolve_d1_template(rel_path, text, raw_d1_sql, variant)
            case_key = f"{stmt_key}::{variant}" if variant else stmt_key
            if case_key in catalog:
                raise ValueError(f"Duplicate case_key in Batch 1 catalog: {case_key}")
            catalog[case_key] = OpsBatch1DualSql(
                case_key=case_key,
                statement_key=stmt_key,
                variant=variant,
                domain="ops" if domain == "multi_domain" else domain,
                file=rel_path,
                export_const=export_const,
                entry_name=entry_name,
                direction=direction,
                d1_sql=resolved_d1_sql,
                pg_sql=pg_sql,
            )

    # Real TS builder entries (CR r1 F3 + multi_domain retentionReleaseReconciliation read)
    for rel_path, export_const, entry_name, stmt_key, variant, pg_sql in _invoke_real_ts_builders(repo_root):
        d1_by_key = d1_maps[rel_path]
        if stmt_key not in d1_by_key:
            raise ValueError(
                f"Builder {export_const}.{entry_name} in {rel_path} references unknown statementKey {stmt_key}"
            )
        domain, direction, raw_d1_sql = d1_by_key[stmt_key]
        resolved_d1_sql = _resolve_d1_template(rel_path, file_texts[rel_path], raw_d1_sql, variant)
        case_key = f"{stmt_key}::{variant}" if variant else stmt_key
        if case_key in catalog:
            raise ValueError(f"Duplicate builder case_key in Batch 1 catalog: {case_key}")
        catalog[case_key] = OpsBatch1DualSql(
            case_key=case_key,
            statement_key=stmt_key,
            variant=variant,
            domain="ops" if domain == "multi_domain" else domain,
            file=rel_path,
            export_const=export_const,
            entry_name=entry_name,
            direction=direction,
            d1_sql=resolved_d1_sql,
            pg_sql=pg_sql,
        )

    return catalog


if __name__ == "__main__":
    cat = load_all_ops_batch1_dual_sql()
    unique_keys = {v.statement_key for v in cat.values()}
    lock_to, lock_sql = load_post_verify_receipt_lock_sql()
    print(
        f"Loaded {len(cat)} cases covering {len(unique_keys)} unique statement_keys "
        f"across {len(OPS_BATCH1_FILES)} files; lock=({lock_to!r}, {lock_sql!r})"
    )
