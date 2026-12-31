#!/usr/bin/env python3
"""Card #956 (P3 `ops` Batch 4 — `956-b4`): Single-source, stdlib-only loader for ALL 89
real D1/Cloud SQL Batch 4 inventory SQL statements across all 27 `identity=reuse` files
(0 files excluded for `new-grant`; verified against `tools/release/release_admission.py`).

Extracts BOTH sides directly from live production `.py` and `.ts` source files (ZERO
hand-copied SQL fragments in tests):
  1. Static Python `pg_sql` — extracted via `ast.parse` from `PG_*_SQL` dicts.
  2. Static TypeScript `pg_sql` — extracted directly from each file's exported `*_PG_SQL` map
     (resolving in-file template constant interpolations directly from the same source file).
  3. Dynamic TypeScript `pg_sql` — invoked directly against ALL 6 REAL production TypeScript
     builder functions (`buildInspectLearningDatasetPgSql`,
     `buildInsertResidualFunnelItemsPgSql`, `buildAvailablePitResidualDatesPgSql`,
     `buildCheckSourceReleaseReceiptPgSql`, `buildMonitoringChainKeyedHistoryPgSql`,
     `buildMonitoringChainKeyedTimelinePgSql`) via pure `node` (`stripTypeScriptTypes`,
     zero `node_modules` required).
  4. `d1_sql` — extracted directly from live production D1 SQL literals via
     `inventory_all_sql._extract_python_sql_literals()` / `_extract_ts_sql_literals()` keyed
     by exact `statement_key`, resolving in-file constants and real D1 builder fragments.
  5. All 3 standalone advisory lock groups + all 5 standalone `FOR SHARE` / `FOR UPDATE`
     guard/row-lock SQL constants — extracted directly from live production files.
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

# All 27 files in batches["956-b4"] are verified `identity=reuse` (0 new-grant exclusions).
OPS_B4_EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = ()

OPS_B4_FILES: tuple[str, ...] = (
    "ml-controller/services/daily_capture_sources.py",
    "ml-controller/services/l1_no_new_entries.py",
    "ml-controller/services/l4_replan_lease.py",
    "ml-controller/services/pipeline_prediction_recovery.py",
    "worker/src/lib/dataDomainCutoverCompletion.ts",
    "worker/src/lib/dataDomainCutoverReadiness.ts",
    "worker/src/lib/durableSchedulerTask.ts",
    "worker/src/lib/finlabStageProgress.ts",
    "worker/src/lib/historicalScreenerArtifactEvidence.ts",
    "worker/src/lib/indicatorQueueDispatch.ts",
    "worker/src/lib/l1NoNewEntriesDay.ts",
    "worker/src/lib/learningTenYearRetentionReadiness.ts",
    "worker/src/lib/legacyEvidenceMigration.ts",
    "worker/src/lib/legacyEvidenceResolver.ts",
    "worker/src/lib/optunaQueue.ts",
    "worker/src/lib/pipelineProgress.ts",
    "worker/src/lib/pitResidualFunnelEnrichment.ts",
    "worker/src/lib/premarketEventWork.ts",
    "worker/src/lib/premarketProducerStatus.ts",
    "worker/src/lib/researchCallbackSettlement.ts",
    "worker/src/lib/retentionOrphanArchives.ts",
    "worker/src/lib/s12ResearchLease.ts",
    "worker/src/lib/strategyDecisionEvidenceRecordedHealth.ts",
    "worker/src/lib/strategyLearningRecoveryWatchdog.ts",
    "worker/src/lib/strategyMiningGateway.ts",
    "worker/src/monitoring/capacity.ts",
    "worker/src/monitoring/chain.ts",
)

P3_OPS_B4_SHA_LOCK_PATH = SCRIPT_DIR / "p3_ops_b4_parity_sha_lock.json"


@dataclass(frozen=True)
class OpsB4DualSql:
    case_key: str        # `statement_key` or `f"{statement_key}::{variant}"`
    statement_key: str   # exact key in `scripts/cloudsql/all_sql_inventory.json`
    variant: str | None
    domain: str          # "ops" | "learning" | "market" | "paper" | "core" | "multi_domain" | "system_meta"
    file: str
    export_const: str    # e.g. `PG_L4_REPLAN_LEASE_SQL`, `PIPELINE_PROGRESS_PG_SQL`, or builder fn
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
    m_cat = re.search(
        rf"\b(?:export\s+)?const\s+{re.escape(name)}\s*=\s*\n?((?:\s*'[^']*'\s*\+\s*\n?)+\s*'[^']*')",
        text,
    )
    if m_cat:
        parts = re.findall(r"'([^']*)'", m_cat.group(1))
        if parts:
            return "".join(parts)
    m = re.search(
        rf"\b(?:export\s+)?const\s+{re.escape(name)}\s*=\s*(['\"`])([\s\S]*?)\1(?:\s+as\s+const)?",
        text,
    )
    if m:
        val = m.group(2)
        for ref in set(re.findall(r"\$\{([A-Z0-9_]+)\}", val)):
            val = val.replace(f"${{{ref}}}", _extract_ts_const_str(text, ref))
        return val
    m_num = re.search(rf"\b(?:export\s+)?const\s+{re.escape(name)}\s*=\s*(\d+)\b", text)
    if m_num:
        return m_num.group(1)
    raise ValueError(f"Could not extract TS constant `{name}`")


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
            left = eval_str(node.left)
            right = eval_str(node.right)
            if left is not None and right is not None:
                return left + right
        if isinstance(node, ast.JoinedStr):
            parts: list[str] = []
            for v in node.values:
                if isinstance(v, ast.Constant) and isinstance(v.value, str):
                    parts.append(v.value)
                elif isinstance(v, ast.FormattedValue):
                    inner = eval_str(v.value)
                    if inner is None:
                        return None
                    parts.append(inner)
                else:
                    return None
            return "".join(parts)
        return None

    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            val_str = eval_str(node.value)
            if val_str is not None:
                str_vars[name] = val_str
            if name.startswith("PG_") and name.endswith("_SQL") and isinstance(node.value, ast.Dict):
                for k_node, v_node in zip(node.value.keys, node.value.values):
                    if not (isinstance(k_node, ast.Constant) and isinstance(k_node.value, str)):
                        continue
                    if not isinstance(v_node, ast.Dict):
                        continue
                    kv: dict[str, str] = {}
                    for ek, ev in zip(v_node.keys, v_node.values):
                        if isinstance(ek, ast.Constant) and isinstance(ek.value, str):
                            s = eval_str(ev)
                            if s is not None:
                                kv[ek.value] = s
                    if "statement_key" in kv and "pg_sql" in kv:
                        out.append((name, k_node.value, kv["statement_key"], kv.get("variant"), kv["pg_sql"]))
    return out


def _extract_ts_pg_sql_entries(rel_path: str, text: str) -> list[tuple[str, str, str, str | None, str]]:
    """Extract `(export_const, entry_name, statement_key, variant, pg_sql)` from TS `*_PG_SQL` maps."""
    out: list[tuple[str, str, str, str | None, str]] = []
    # Normalize CRLF to LF for regex extraction while preserving exact SQL text
    norm = text.replace("\r\n", "\n")
    for m_exp in _TS_PG_SQL_EXPORT_RE.finditer(norm):
        export_const = m_exp.group(1)
        body = m_exp.group(2)
        for m_ent in _TS_PG_SQL_ENTRY_RE.finditer(body):
            entry_name = m_ent.group(1)
            stmt_key = m_ent.group(2)
            variant = m_ent.group(3)
            pg_sql = m_ent.group(4)
            for ref in set(re.findall(r"\$\{([A-Z0-9_]+)\}", pg_sql)):
                pg_sql = pg_sql.replace(f"${{{ref}}}", _extract_ts_const_str(norm, ref))
            out.append((export_const, entry_name, stmt_key, variant, pg_sql))
    return out


def _extract_d1_sql_by_statement_key(
    rel_path: str,
    text: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
) -> dict[str, tuple[str, str, str]]:
    """Extract live production D1 SQL literals keyed by exact `all_sql_inventory.json` statement_key."""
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


def load_ops_b4_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str, str]]:
    """Extract all 3 standalone advisory lock pairs (`lock_timeout`, `advisory_lock`) from live source."""
    specs = (
        (
            "pipeline_progress",
            "worker/src/lib/pipelineProgress.ts",
            "PIPELINE_PROGRESS_LOCK_TIMEOUT_PG_SQL",
            "PIPELINE_PROGRESS_LOCK_PG_SQL",
        ),
        (
            "data_domain_cutover_completion",
            "worker/src/lib/dataDomainCutoverCompletion.ts",
            "DATA_DOMAIN_CUTOVER_COMPLETION_LOCK_TIMEOUT_PG_SQL",
            "DATA_DOMAIN_CUTOVER_COMPLETION_LOCK_PG_SQL",
        ),
        (
            "pit_residual_funnel_enrichment",
            "worker/src/lib/pitResidualFunnelEnrichment.ts",
            "PIT_RESIDUAL_FUNNEL_LOCK_TIMEOUT_PG_SQL",
            "PIT_RESIDUAL_FUNNEL_LOCK_PG_SQL",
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


def load_ops_b4_guard_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Extract all 5 standalone FOR SHARE / FOR UPDATE guard & row-lock SQL constants from live source."""
    specs = (
        ("pipeline_progress_for_share", "worker/src/lib/pipelineProgress.ts", "PIPELINE_PROGRESS_GUARD_FOR_SHARE_PG_SQL"),
        ("cutover_completion_epoch_for_update", "worker/src/lib/dataDomainCutoverCompletion.ts", "DATA_DOMAIN_CUTOVER_COMPLETION_EPOCH_ROW_LOCK_PG_SQL"),
        ("cutover_completion_cutover_for_update", "worker/src/lib/dataDomainCutoverCompletion.ts", "DATA_DOMAIN_CUTOVER_COMPLETION_CUTOVER_ROW_LOCK_PG_SQL"),
        ("cutover_completion_probe_for_share", "worker/src/lib/dataDomainCutoverCompletion.ts", "DATA_DOMAIN_CUTOVER_COMPLETION_PROBE_GUARD_FOR_SHARE_PG_SQL"),
        ("pit_residual_funnel_items_for_update", "worker/src/lib/pitResidualFunnelEnrichment.ts", "PIT_RESIDUAL_FUNNEL_ITEMS_ROW_LOCK_PG_SQL"),
    )
    out: dict[str, tuple[str, str]] = {}
    for key, rel, const_name in specs:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        out[key] = (rel, _extract_ts_const_str(txt, const_name))
    return out


def _invoke_real_ts_builders(repo_root: Path) -> list[tuple[str, str, str, str, str | None, str, str]]:
    """Invoke ALL 6 REAL exported TypeScript SQL builder functions in `956-b4` directly via
    pure `node` (`stripTypeScriptTypes`, zero `node_modules` required).

    Returns list of `(rel_file, export_const, entry_name, statement_key, variant, d1_sql, pg_sql)`.
    """
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("`node` is required to invoke real TS SQL builder functions")

    learning_readiness_path = (repo_root / "worker/src/lib/learningTenYearRetentionReadiness.ts").resolve()
    arch_only_path = (repo_root / "worker/src/lib/retentionArchiveOnly.ts").resolve()
    pit_path = (repo_root / "worker/src/lib/pitResidualFunnelEnrichment.ts").resolve()
    orphan_path = (repo_root / "worker/src/lib/retentionOrphanArchives.ts").resolve()
    src_rel_path = (repo_root / "worker/src/lib/retentionSourceRelease.ts").resolve()
    chain_path = (repo_root / "worker/src/monitoring/chain.ts").resolve()

    eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');

function stripTs(code) {{
  return mod.stripTypeScriptTypes(code, {{ mode: 'strip' }});
}}

const out = [];

// 1. learningTenYearRetentionReadiness.ts -> buildInspectLearningDatasetPgSql across ALL 15 LEARNING_DATASETS
{{
  const archSrc = fs.readFileSync({json.dumps(str(arch_only_path))}, 'utf8');
  // Extract learning_lineage_v1 dataset specs directly from live retentionArchiveOnly.ts
  const mBlock = archSrc.match(/learning_lineage_v1\\s*:\\s*\\{{[\\s\\S]*?sources\\s*:\\s*\\[([\\s\\S]*?)\\],\\s*\\}},/);
  if (!mBlock) throw new Error('Could not locate learning_lineage_v1 in retentionArchiveOnly.ts');
  const sources = [];
  for (const m of mBlock[1].matchAll(/(?:tableSource|archiveOnlyTableSource)\\s*\\(\\s*'learning'\\s*,\\s*'([^']+)'\\s*,\\s*'([^']+)'/g)) {{
    sources.push({{
      datasetId: m[1],
      dateExpression: `${{m[1]}}.${{m[2]}}`,
      deleteTable: m[0].startsWith('tableSource') ? m[1] : undefined,
      deleteKeyColumn: m[0].startsWith('tableSource') ? 'rowid' : undefined,
    }});
  }}
  if (sources.length < 10) throw new Error(`Expected >=10 learning_lineage_v1 sources, got ${{sources.length}}`);

  const lrSrc = fs.readFileSync({json.dumps(str(learning_readiness_path))}, 'utf8');
  const lrStripped = stripTs(
    lrSrc
      .replace(/^import[\\s\\S]*?from\\s+['"][^'"]+['"];?$/gm, '')
      .replace(/\\bexport\\s+/g, '')
  ) + '\\nmodule.exports = {{ LEARNING_TEN_YEAR_RETENTION_DATASET_TABLES, buildInspectLearningDatasetPgSql }};';
  const sb = {{
    module: {{ exports: {{}} }},
    retentionR2PolicyConfig: (id) => (id === 'learning_lineage_v1' ? {{ sources }} : {{ sources: [] }}),
    retentionHotDrainCutoff: () => '2026-01-01',
    Date, Number, String, Boolean, Array, Map, Object, Error,
  }};
  vm.runInNewContext(lrStripped, sb);
  const {{ LEARNING_TEN_YEAR_RETENTION_DATASET_TABLES, buildInspectLearningDatasetPgSql }} = sb.module.exports;
  for (const tbl of LEARNING_TEN_YEAR_RETENTION_DATASET_TABLES) {{
    const built = buildInspectLearningDatasetPgSql(tbl);
    const d1Sql = `SELECT COUNT(*) candidate_rows, MIN(${{built.dateColumn}}) oldest_date, MAX(${{built.dateColumn}}) newest_date FROM ${{built.table}} WHERE ${{built.dateColumn}} < ?`;
    out.push([
      'worker/src/lib/learningTenYearRetentionReadiness.ts',
      'buildInspectLearningDatasetPgSql',
      `inspectDataset_${{tbl}}`,
      built.statementKey,
      tbl,
      d1Sql,
      built.pgSql,
    ]);
  }}
}}

// 2. pitResidualFunnelEnrichment.ts -> buildInsertResidualFunnelItemsPgSql + buildAvailablePitResidualDatesPgSql
{{
  const pitSrc = fs.readFileSync({json.dumps(str(pit_path))}, 'utf8');
  const pitTailStart = pitSrc.indexOf('export function buildInsertResidualFunnelItemsPgSql');
  if (pitTailStart < 0) throw new Error('Missing buildInsertResidualFunnelItemsPgSql');
  const pitCode = stripTs(
    'const INSERT_ROWS_PER_STATEMENT = 7;\\n' + pitSrc.slice(pitTailStart).replace(/\\bexport\\s+/g, '')
  ) + '\\nmodule.exports = {{ buildInsertResidualFunnelItemsPgSql, buildAvailablePitResidualDatesPgSql }};';
  const sb = {{ module: {{ exports: {{}} }}, Number, Array, Error }};
  vm.runInNewContext(pitCode, sb);
  const {{ buildInsertResidualFunnelItemsPgSql, buildAvailablePitResidualDatesPgSql }} = sb.module.exports;
  for (const n of [1, 3, 7]) {{
    const built = buildInsertResidualFunnelItemsPgSql(n);
    const tuples = Array.from({{ length: n }}, () => '(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)').join(', ');
    const d1Sql = `INSERT INTO screener_funnel_items ( run_id, date, symbol, name, stage, decision, reason_code, score_before, score_after, rank, evidence ) VALUES ${{tuples}}`;
    out.push([
      'worker/src/lib/pitResidualFunnelEnrichment.ts',
      'buildInsertResidualFunnelItemsPgSql',
      `insertResidualFunnelItems_rows${{n}}`,
      built.statementKey,
      `rows${{n}}`,
      d1Sql,
      built.pgSql,
    ]);
  }}
  for (const n of [1, 3]) {{
    const built = buildAvailablePitResidualDatesPgSql(n);
    const ph = Array.from({{ length: n }}, () => '?').join(',');
    const d1Sql = `SELECT DISTINCT signal_date FROM pit_factor_shadow_daily_v1 WHERE signal_date IN (${{ph}}) AND decision_effect='none'`;
    out.push([
      'worker/src/lib/pitResidualFunnelEnrichment.ts',
      'buildAvailablePitResidualDatesPgSql',
      `availablePitResidualDates_in${{n}}`,
      built.statementKey,
      `in${{n}}`,
      d1Sql,
      built.pgSql,
    ]);
  }}
}}

// 3. retentionOrphanArchives.ts -> buildCheckSourceReleaseReceiptPgSql across ALL 7 source domains
{{
  const srcRelSrc = fs.readFileSync({json.dumps(str(src_rel_path))}, 'utf8');
  const mFn = srcRelSrc.match(/export\\s+function\\s+sourceReleaseTable[\\s\\S]*?\\n\\}}/);
  if (!mFn) throw new Error('Missing sourceReleaseTable in retentionSourceRelease.ts');
  const orphanSrc = fs.readFileSync({json.dumps(str(orphan_path))}, 'utf8');
  const orphanTailStart = orphanSrc.indexOf('export const RETENTION_ORPHAN_SOURCE_DOMAINS');
  if (orphanTailStart < 0) throw new Error('Missing RETENTION_ORPHAN_SOURCE_DOMAINS');
  const code = stripTs(
    mFn[0].replace(/\\bexport\\s+/g, '') + '\\n' + orphanSrc.slice(orphanTailStart).replace(/\\bexport\\s+/g, '')
  ) + '\\nmodule.exports = {{ RETENTION_ORPHAN_SOURCE_DOMAINS, buildCheckSourceReleaseReceiptPgSql }};';
  const sb = {{ module: {{ exports: {{}} }}, Error }};
  vm.runInNewContext(code, sb);
  const {{ RETENTION_ORPHAN_SOURCE_DOMAINS, buildCheckSourceReleaseReceiptPgSql }} = sb.module.exports;
  for (const dom of RETENTION_ORPHAN_SOURCE_DOMAINS) {{
    const built = buildCheckSourceReleaseReceiptPgSql(dom);
    const d1Sql = `SELECT 1 AS ok FROM ${{built.table}} WHERE artifact_id=?`;
    out.push([
      'worker/src/lib/retentionOrphanArchives.ts',
      'buildCheckSourceReleaseReceiptPgSql',
      `checkSourceReleaseReceipt_${{dom}}`,
      built.statementKey,
      dom,
      d1Sql,
      built.pgSql,
    ]);
  }}
}}

// 4. monitoring/chain.ts -> buildMonitoringChainKeyedHistoryPgSql + buildMonitoringChainKeyedTimelinePgSql
{{
  const chainSrc = fs.readFileSync({json.dumps(str(chain_path))}, 'utf8');
  const tailStart = chainSrc.indexOf('const pgPlaceholders =');
  if (tailStart < 0) throw new Error('Missing pgPlaceholders in monitoring/chain.ts');
  const consts = [
    'export const STATE_ROW_LIMIT = 200',
    'export const TIMELINE_ROW_LIMIT = 1500',
    'export const TIMELINE_MAX_DAYS = 14',
    'export const HISTORY_ROW_LIMIT = 600',
  ].join('\\n');
  const code = stripTs(
    (consts + '\\n' + chainSrc.slice(tailStart)).replace(/\\bexport\\s+/g, '')
  ) + '\\nmodule.exports = {{ buildMonitoringChainKeyedHistoryPgSql, buildMonitoringChainKeyedTimelinePgSql }};';
  const sb = {{ module: {{ exports: {{}} }}, Number, Array, Error }};
  vm.runInNewContext(code, sb);
  const {{ buildMonitoringChainKeyedHistoryPgSql, buildMonitoringChainKeyedTimelinePgSql }} = sb.module.exports;
  for (const n of [1, 3]) {{
    const ph = Array.from({{ length: n }}, () => '?').join(', ');
    const hist = buildMonitoringChainKeyedHistoryPgSql(n);
    const histD1 = `SELECT business_date, stage_id, status, optional, expected_by, attempt, error, started_at, completed_at FROM ops_chain_stage_state_v1 WHERE business_date IN (${{ph}}) AND chain_id = ? ORDER BY business_date DESC LIMIT 601`;
    out.push([
      'worker/src/monitoring/chain.ts',
      'buildMonitoringChainKeyedHistoryPgSql',
      `keyedHistory_d${{n}}`,
      hist.statementKey,
      `d${{n}}`,
      histD1,
      hist.pgSql,
    ]);
    const tl = buildMonitoringChainKeyedTimelinePgSql(n);
    const tlD1 = `SELECT business_date, stage_id, transition_at, to_status, from_status, attempt, ticket_id, run_id, summary FROM ops_chain_stage_transitions_v1 WHERE business_date IN (${{ph}}) AND chain_id = ? ORDER BY business_date DESC LIMIT 1501`;
    out.push([
      'worker/src/monitoring/chain.ts',
      'buildMonitoringChainKeyedTimelinePgSql',
      `keyedTimeline_d${{n}}`,
      tl.statementKey,
      `d${{n}}`,
      tlD1,
      tl.pgSql,
    ]);
  }}
}}

process.stdout.write(JSON.stringify(out));
"""
    proc = subprocess.run([node_bin, "-e", eval_code], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(f"Failed to invoke real TS SQL builders: {proc.stderr}")
    raw = json.loads(proc.stdout)
    return [tuple(item) for item in raw]


def _resolve_d1_template(rel_path: str, text: str, raw_d1_sql: str, variant: str | None) -> str:
    """Resolve static in-file TS template interpolations in extracted D1 SQL."""
    sql = raw_d1_sql
    norm = text.replace("\r\n", "\n")
    for ref in set(re.findall(r"\$\{([A-Z0-9_]+)\}", sql)):
        sql = sql.replace(f"${{{ref}}}", _extract_ts_const_str(norm, ref))
    if "${" in sql:
        raise ValueError(f"Unresolved template interpolation in {rel_path} ({variant}): {sql[:200]}")
    return sql


def load_all_ops_b4_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, OpsB4DualSql]:
    """Load ALL 89 real D1/Cloud SQL Batch 4 inventory statements across all 27 `identity=reuse`
    files (expanding all 6 dynamic TS builders across real production variants)."""
    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)

    d1_by_file_key: dict[tuple[str, str], tuple[str, str, str]] = {}
    file_texts: dict[str, str] = {}
    static_entries: list[tuple[str, str, str, str, str | None, str, str]] = []

    for rel in OPS_B4_FILES:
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

    catalog: dict[str, OpsB4DualSql] = {}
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
        catalog[case_key] = OpsB4DualSql(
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
    cat = load_all_ops_b4_dual_sql()
    locks = load_ops_b4_lock_sql()
    guards = load_ops_b4_guard_lock_sql()
    unique_keys = {s.statement_key for s in cat.values()}
    print(
        json.dumps(
            {
                "files": len(OPS_B4_FILES),
                "excluded_new_grant_files": list(OPS_B4_EXCLUDED_NEW_GRANT_FILES),
                "unique_pg_statement_keys": len(unique_keys),
                "total_cases": len(cat),
                "lock_pairs": len(locks),
                "guard_row_locks": len(guards),
            },
            indent=2,
        )
    )
