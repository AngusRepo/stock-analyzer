#!/usr/bin/env python3
"""Card #956 (P3 `ops` Phase 1 `new-grant` Batch — `956-ng`): Single-source, stdlib-only loader
for ALL 77 inventory SQL statements across ALL 12 `956-ng` files (11 files in `batches["956-ng"]`
+ 1 deferred `new-grant` file `worker/src/node-runner/screenerJobMain.ts` from `956-b3` PR #934).

Coverage accounting:
  - 76 D1 / Cloud SQL statements across 11 modified files -> extracted directly from live
    production `.py` and `.ts` source files (expanded to 86 concrete parity cases across all
    dynamic builder branches & schema-scoped system_meta variants).
  - 1 exempt non-D1 local SQLite statement (`system_meta:read:9fa8effba80c46bf` in
    `ml-controller/services/native_paper_sandbox.py`: `PRAGMA foreign_keys=ON` on private
    `sqlite3.connect(':memory:')`) -> tracked in `EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS`,
    NEVER translated to PG, ZERO `_PG_SQL` symbols added.

Real SQL extraction ONLY (zero hand-copied SQL in tests; works WITH or WITHOUT `worker/node_modules`):
  1. Static Python `pg_sql` — extracted via `ast.parse` from `PG_PAIRED_NAV_SCHEMA_SQL`.
  2. Static TypeScript `pg_sql` — extracted directly from each file's exported `*_PG_SQL` map
     (resolving in-file template constant interpolations directly from the same source file).
  3. Dynamic TypeScript `pg_sql` — invoked directly against ALL 4 REAL production TypeScript
     builder functions (`buildRunArtifactIntegrityAuditPgSql`,
     `buildSelectD1EvidenceScrubRowsPgSql`, `buildScrubTargetUpdatePgSql`,
     `buildVerifyDataDomainControlPlanePgSql`) via pure `node` (`module.stripTypeScriptTypes`,
     zero `node_modules` required).
  4. `d1_sql` — extracted directly from live production D1 SQL literals via
     `inventory_all_sql._extract_python_sql_literals()` / `_extract_ts_sql_literals()` keyed
     by exact `statement_key`, resolving in-file constants (`ELIGIBLE`) and real builder params.
  5. All 3 standalone advisory lock pairs + all 5 standalone `FOR UPDATE`/`FOR SHARE`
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

# All 12 files in `956-ng`: 11 manifest files from `batches["956-ng"]` + 1 deferred `new-grant`
# file `worker/src/node-runner/screenerJobMain.ts` from `956-b3` (PR #934).
OPS_NG_FILES: tuple[str, ...] = (
    "ml-controller/services/native_paper_sandbox.py",
    "ml-controller/services/paired_nav_schema.py",
    "worker/src/lib/artifactExpiry.ts",
    "worker/src/lib/artifactLifecycle.ts",
    "worker/src/lib/intradayExecutionLease.ts",
    "worker/src/lib/legacyDatabase.ts",
    "worker/src/lib/maintenanceLease.ts",
    "worker/src/lib/notify.ts",
    "worker/src/lib/premarketEvidenceStage.ts",
    "worker/src/lib/storageCapacityTelemetry.ts",
    "worker/src/lib/storageReadiness.ts",
    "worker/src/node-runner/screenerJobMain.ts",
)

# Local `:memory:` SQLite statement that NEVER targets Cloud SQL / D1 (SPEC Rule #5).
EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS: dict[str, dict[str, str]] = {
    "system_meta:read:9fa8effba80c46bf": {
        "file": "ml-controller/services/native_paper_sandbox.py",
        "sql": "PRAGMA foreign_keys=ON",
        "rationale": (
            "PrivatePaperStore executes against a sealed local sqlite3.connect(':memory:') "
            "capability host (never D1 or Cloud SQL); local SQLite PRAGMA MUST stay untouched "
            "and exempt from PG translation."
        ),
    },
}

P3_OPS_NG_SHA_LOCK_PATH = SCRIPT_DIR / "p3_ops_ng_parity_sha_lock.json"


@dataclass(frozen=True)
class OpsNgDualSql:
    case_key: str        # `statement_key` or `f"{statement_key}::{variant}"`
    statement_key: str   # exact key in `scripts/cloudsql/all_sql_inventory.json`
    variant: str | None
    domain: str          # "ops" | "learning" | "paper" | "multi_domain" | "system_meta"
    file: str
    export_const: str    # e.g. `PG_PAIRED_NAV_SCHEMA_SQL`, `ARTIFACT_LIFECYCLE_PG_SQL`, or builder fn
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


def load_ops_ng_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str, str]]:
    """Extract all 3 standalone advisory lock pairs (`lock_timeout`, `advisory_lock`) from live source."""
    specs = (
        (
            "artifact_lifecycle_hard_ref",
            "worker/src/lib/artifactLifecycle.ts",
            "ARTIFACT_LIFECYCLE_LOCK_TIMEOUT_PG_SQL",
            "ARTIFACT_HARD_REF_LOCK_PG_SQL",
        ),
        (
            "artifact_lifecycle_canonical_head",
            "worker/src/lib/artifactLifecycle.ts",
            "ARTIFACT_LIFECYCLE_LOCK_TIMEOUT_PG_SQL",
            "CANONICAL_RUN_HEAD_LOCK_PG_SQL",
        ),
        (
            "artifact_expiry_hard_ref",
            "worker/src/lib/artifactExpiry.ts",
            "ARTIFACT_EXPIRY_LOCK_TIMEOUT_PG_SQL",
            "ARTIFACT_EXPIRY_LOCK_PG_SQL",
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


def load_ops_ng_guard_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Extract all 5 standalone FOR SHARE / FOR UPDATE guard & row-lock SQL constants from live source."""
    specs = (
        (
            "artifact_lifecycle_hard_ref_owner_for_update",
            "worker/src/lib/artifactLifecycle.ts",
            "ARTIFACT_LIFECYCLE_HARD_REF_OWNER_ROW_LOCK_PG_SQL",
        ),
        (
            "artifact_lifecycle_run_guard_for_share",
            "worker/src/lib/artifactLifecycle.ts",
            "ARTIFACT_LIFECYCLE_RUN_GUARD_FOR_SHARE_PG_SQL",
        ),
        (
            "artifact_lifecycle_artifact_guard_for_share",
            "worker/src/lib/artifactLifecycle.ts",
            "ARTIFACT_LIFECYCLE_ARTIFACT_GUARD_FOR_SHARE_PG_SQL",
        ),
        (
            "artifact_expiry_artifact_for_update",
            "worker/src/lib/artifactExpiry.ts",
            "ARTIFACT_EXPIRY_ARTIFACT_ROW_LOCK_PG_SQL",
        ),
        (
            "artifact_expiry_claim_for_update",
            "worker/src/lib/artifactExpiry.ts",
            "ARTIFACT_EXPIRY_CLAIM_ROW_LOCK_PG_SQL",
        ),
    )
    out: dict[str, tuple[str, str]] = {}
    for key, rel, const_name in specs:
        txt = (repo_root / rel).read_text(encoding="utf-8-sig")
        out[key] = (rel, _extract_ts_const_str(txt, const_name))
    return out


def _invoke_real_ts_builders(repo_root: Path) -> list[tuple[str, str, str, str, str, str, str, str]]:
    """Invoke ALL 4 REAL exported TypeScript SQL builder functions in `956-ng` directly via
    pure `node` (`module.stripTypeScriptTypes`, zero `node_modules` required).

    Returns list of `(rel_file, export_const, entry_name, statement_key, variant, domain, direction, pg_sql)`
    plus resolved `d1_sql` handled by caller against live D1 templates.
    """
    node_bin = shutil.which("node")
    if not node_bin:
        raise RuntimeError("`node` is required to invoke real TS SQL builder functions")

    lifecycle_path = (repo_root / "worker/src/lib/artifactLifecycle.ts").resolve()
    legacy_db_path = (repo_root / "worker/src/lib/legacyDatabase.ts").resolve()

    eval_code = f"""
const fs = require('node:fs');
const vm = require('node:vm');
const mod = require('node:module');

function stripTs(code) {{
  return mod.stripTypeScriptTypes(code, {{ mode: 'strip' }});
}}

const out = [];

// 1. artifactLifecycle.ts -> buildRunArtifactIntegrityAuditPgSql, buildSelectD1EvidenceScrubRowsPgSql, buildScrubTargetUpdatePgSql
{{
  const src = fs.readFileSync({json.dumps(str(lifecycle_path))}, 'utf8').replace(/\\r\\n/g, '\\n');
  const startIdx = src.indexOf('export function buildRunArtifactIntegrityAuditPgSql');
  const endIdx = src.indexOf('export const ARTIFACT_LIFECYCLE_PG_SQL');
  if (startIdx < 0 || endIdx < 0 || endIdx <= startIdx) {{
    throw new Error('Could not locate builder functions in artifactLifecycle.ts');
  }}
  const snippet = stripTs(src.slice(startIdx, endIdx).replace(/\\bexport\\s+/g, ''))
    + '\\nmodule.exports = {{ buildRunArtifactIntegrityAuditPgSql, buildSelectD1EvidenceScrubRowsPgSql, buildScrubTargetUpdatePgSql }};';
  const sb = {{ module: {{ exports: {{}} }}, Error, String, Object }};
  vm.runInNewContext(snippet, sb);
  const {{
    buildRunArtifactIntegrityAuditPgSql,
    buildSelectD1EvidenceScrubRowsPgSql,
    buildScrubTargetUpdatePgSql,
  }} = sb.module.exports;

  // 1a. runArtifactIntegrityAudit (includeBlocked=false, true)
  for (const includeBlocked of [false, true]) {{
    const pgSql = buildRunArtifactIntegrityAuditPgSql(includeBlocked);
    out.push([
      'worker/src/lib/artifactLifecycle.ts',
      'buildRunArtifactIntegrityAuditPgSql',
      includeBlocked ? 'integrityAudit_includeBlocked' : 'integrityAudit_default',
      'ops:read:6b5e42a954790264',
      includeBlocked ? 'include_blocked_true' : 'include_blocked_false',
      'ops',
      'read',
      pgSql,
    ]);
  }}

  // 1b. runD1EvidenceScrub selectRows (failed, pending)
  for (const status of ['failed', 'pending']) {{
    const pgSql = buildSelectD1EvidenceScrubRowsPgSql(status);
    out.push([
      'worker/src/lib/artifactLifecycle.ts',
      'buildSelectD1EvidenceScrubRowsPgSql',
      `selectScrubRows_${{status}}`,
      'ops:read:675e8158b651a9a1',
      status,
      'ops',
      'read',
      pgSql,
    ]);
  }}

  // 1c. runD1EvidenceScrub target UPDATE across all 6 allowlisted SCRUB_TARGETS
  const targets = {json.dumps(load_live_scrub_targets(repo_root))};
  for (const [tbl, pkCol, targetCol] of targets) {{
    const built = buildScrubTargetUpdatePgSql(tbl, pkCol, targetCol);
    out.push([
      'worker/src/lib/artifactLifecycle.ts',
      'buildScrubTargetUpdatePgSql',
      `scrubTarget_${{tbl}}_${{targetCol}}`,
      'ops:write:90e9734ae9cef058',
      `${{tbl}}_${{targetCol}}`,
      built.domain,
      'write',
      built.pgSql,
    ]);
  }}
}}

// 2. legacyDatabase.ts -> buildVerifyDataDomainControlPlanePgSql(7)
{{
  const src = fs.readFileSync({json.dumps(str(legacy_db_path))}, 'utf8').replace(/\\r\\n/g, '\\n');
  const startIdx = src.indexOf('export function buildVerifyDataDomainControlPlanePgSql');
  const endIdx = src.indexOf('export const LEGACY_DATABASE_PG_SQL');
  if (startIdx < 0 || endIdx < 0 || endIdx <= startIdx) {{
    throw new Error('Could not locate buildVerifyDataDomainControlPlanePgSql in legacyDatabase.ts');
  }}
  const snippet = stripTs(src.slice(startIdx, endIdx).replace(/\\bexport\\s+/g, ''))
    + '\\nmodule.exports = {{ buildVerifyDataDomainControlPlanePgSql }};';
  const sb = {{ module: {{ exports: {{}} }}, Math, Number, Array, Error }};
  vm.runInNewContext(snippet, sb);
  const {{ buildVerifyDataDomainControlPlanePgSql }} = sb.module.exports;
  const pgSql = buildVerifyDataDomainControlPlanePgSql({len(load_live_cutover_domains(repo_root))});
  out.push([
    'worker/src/lib/legacyDatabase.ts',
    'buildVerifyDataDomainControlPlanePgSql',
    'verifyControlPlane_7domains',
    'ops:read:d62172d04a33d5d3',
    'domains_7',
    'ops',
    'read',
    pgSql,
  ]);
}}

process.stdout.write(JSON.stringify(out));
"""
    proc = subprocess.run(
        [node_bin, "-e", eval_code],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    rows = json.loads(proc.stdout)
    return [tuple(r) for r in rows]


def _extract_ts_ternary_strs(text: str, name: str) -> tuple[str, str]:
    """Return the `(true, false)` string branches of `const <name> = <cond> ? '...' : '...'` in live D1 source."""
    text = text.split("\n// Card #956", 1)[0]  # the PG builders below this marker reuse the same names
    found = re.findall(
        rf"\bconst\s+{re.escape(name)}\s*=[^?;]*?\?\s*(['\"])(.*?)\1\s*:\s*(['\"])(.*?)\3", text, re.DOTALL
    )
    if len(found) != 1:
        raise ValueError(f"Expected exactly one ternary string constant `{name}`, got {len(found)}")
    return found[0][1], found[0][3]


def _extract_ts_str_list(text: str, name: str) -> list[str]:
    """Return the string members of `const <name> = [...]` / `new Set([...])` in live source."""
    m = re.search(rf"\bconst\s+{re.escape(name)}\s*=\s*(?:new\s+Set\()?\[([^\]]*)\]", text)
    if not m:
        raise ValueError(f"Could not extract TS string list `{name}`")
    return re.findall(r"'([^']+)'", m.group(1))


def load_live_scrub_targets(repo_root: Path = REPO_ROOT) -> list[tuple[str, str, str]]:
    text = (repo_root / "worker/src/lib/artifactLifecycle.ts").read_text(encoding="utf-8-sig")
    return [tuple(key.split(":")) for key in _extract_ts_str_list(text, "SCRUB_TARGETS")]  # type: ignore[misc]


def load_live_cutover_domains(repo_root: Path = REPO_ROOT) -> list[str]:
    text = (repo_root / "worker/src/lib/legacyDatabase.ts").read_text(encoding="utf-8-sig")
    return _extract_ts_str_list(text, "CUTOVER_DOMAINS")


def _resolve_d1_template(rel_path: str, stmt_key: str, variant: str | None, raw_d1: str, text: str) -> str:
    """Resolve in-file D1 SQL template interpolations using ONLY the live production file."""
    d1 = raw_d1
    if rel_path == "worker/src/lib/artifactExpiry.ts" and "${ELIGIBLE}" in d1:
        eligible = _extract_ts_const_str(text, "ELIGIBLE")
        d1 = d1.replace("${ELIGIBLE}", eligible)
    elif rel_path == "worker/src/lib/artifactLifecycle.ts":
        if stmt_key == "ops:read:6b5e42a954790264":
            blocked, default = _extract_ts_ternary_strs(text, "statuses")
            d1 = d1.replace("${statuses}", blocked if variant == "include_blocked_true" else default)
        elif stmt_key == "ops:read:675e8158b651a9a1":
            if variant not in ("failed", "pending"):
                raise ValueError(f"Unknown scrub select variant: {variant!r}")
            branch = 0 if variant == "failed" else 1
            d1 = d1.replace("${dueClause}", _extract_ts_ternary_strs(text, "dueClause")[branch])
            d1 = d1.replace("${orderBy}", _extract_ts_ternary_strs(text, "orderBy")[branch])
        elif stmt_key == "ops:write:90e9734ae9cef058":
            target_map = {
                f"{tbl}_{col}": (tbl, pk_col, col)
                for tbl, pk_col, col in (key.split(":") for key in _extract_ts_str_list(text, "SCRUB_TARGETS"))
            }
            if variant not in target_map:
                raise ValueError(f"Unknown scrub target variant: {variant!r}")
            tbl, pk_col, target_col = target_map[variant]
            d1 = (
                d1.replace("${row.target_table}", tbl)
                .replace("${row.target_column}", target_col)
                .replace("${row.target_pk_column}", pk_col)
            )
    elif rel_path == "worker/src/lib/legacyDatabase.ts" and stmt_key == "ops:read:d62172d04a33d5d3":
        d1 = d1.replace("${placeholders}", ",".join(["?"] * len(_extract_ts_str_list(text, "CUTOVER_DOMAINS"))))
    elif rel_path == "ml-controller/services/paired_nav_schema.py" and stmt_key == "system_meta:read:cdbaa894759588e6":
        if not variant:
            raise ValueError("Missing table variant for PRAGMA table_info({table})")
        d1 = d1.replace("{table}", variant)
    return d1


def load_all_ops_ng_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, OpsNgDualSql]:
    """Load ALL 956-ng `(d1_sql, pg_sql)` pairs directly from live production source files."""
    tables_by_domain, domains_by_table = inv_mod.load_all_domain_tables(repo_root)
    d1_by_file: dict[str, dict[str, tuple[str, str, str]]] = {}
    text_by_file: dict[str, str] = {}
    for rel_path in OPS_NG_FILES:
        txt = (repo_root / rel_path).read_text(encoding="utf-8-sig")
        text_by_file[rel_path] = txt
        d1_by_file[rel_path] = _extract_d1_sql_by_statement_key(
            rel_path, txt, tables_by_domain, domains_by_table
        )

    catalog: dict[str, OpsNgDualSql] = {}

    def _add_case(
        *,
        rel_path: str,
        export_const: str,
        entry_name: str,
        stmt_key: str,
        variant: str | None,
        domain_override: str | None,
        direction_override: str | None,
        pg_sql: str,
    ) -> None:
        if stmt_key not in d1_by_file[rel_path]:
            raise KeyError(
                f"statement_key {stmt_key!r} from {rel_path}:{export_const}.{entry_name} "
                f"not found in extracted D1 literals for {rel_path}"
            )
        d1_domain, d1_direction, raw_d1 = d1_by_file[rel_path][stmt_key]
        d1_sql = _resolve_d1_template(rel_path, stmt_key, variant, raw_d1, text_by_file[rel_path])
        case_key = f"{stmt_key}::{variant}" if variant else stmt_key
        if case_key in catalog:
            raise ValueError(f"Duplicate case_key {case_key!r} in {rel_path}")
        catalog[case_key] = OpsNgDualSql(
            case_key=case_key,
            statement_key=stmt_key,
            variant=variant,
            domain=domain_override or d1_domain,
            file=rel_path,
            export_const=export_const,
            entry_name=entry_name,
            direction=direction_override or d1_direction,
            d1_sql=d1_sql,
            pg_sql=pg_sql,
        )

    # 1. Static Python & TypeScript exports
    for rel_path in OPS_NG_FILES:
        if rel_path == "ml-controller/services/native_paper_sandbox.py":
            continue
        txt = text_by_file[rel_path]
        entries = (
            _extract_py_pg_sql_entries(rel_path, txt)
            if rel_path.endswith(".py")
            else _extract_ts_pg_sql_entries(rel_path, txt)
        )
        for export_const, entry_name, stmt_key, variant, pg_sql in entries:
            # Expand multi-table / multi-domain system_meta catalog checks cleanly
            if rel_path == "ml-controller/services/paired_nav_schema.py" and stmt_key == "system_meta:read:cdbaa894759588e6":
                for tbl in (
                    "paired_nav_frozen_parts_v1",
                    "paired_nav_frozen_manifests_v1",
                    "paired_nav_daily_journal_v1",
                ):
                    _add_case(
                        rel_path=rel_path,
                        export_const=export_const,
                        entry_name=f"{entry_name}_{tbl}",
                        stmt_key=stmt_key,
                        variant=tbl,
                        domain_override="system_meta",
                        direction_override="read",
                        pg_sql=pg_sql,
                    )
            elif rel_path == "worker/src/lib/storageReadiness.ts" and stmt_key == "system_meta:read:414ca9f0db21e58d":
                for dom in ("execution", "paper"):
                    _add_case(
                        rel_path=rel_path,
                        export_const=export_const,
                        entry_name=f"{entry_name}_{dom}",
                        stmt_key=stmt_key,
                        variant=dom,
                        domain_override="system_meta",
                        direction_override="read",
                        pg_sql=pg_sql,
                    )
            else:
                _add_case(
                    rel_path=rel_path,
                    export_const=export_const,
                    entry_name=entry_name,
                    stmt_key=stmt_key,
                    variant=variant,
                    domain_override=None,
                    direction_override=None,
                    pg_sql=pg_sql,
                )

    # 2. Dynamic TypeScript builders invoked directly on live production source
    for rel_path, export_const, entry_name, stmt_key, variant, domain, direction, pg_sql in _invoke_real_ts_builders(repo_root):
        _add_case(
            rel_path=rel_path,
            export_const=export_const,
            entry_name=entry_name,
            stmt_key=stmt_key,
            variant=variant,
            domain_override=domain,
            direction_override=direction,
            pg_sql=pg_sql,
        )

    return catalog


def build_lockfile_pairs(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build the full dict of `(d1_sql, pg_sql)` pairs locked by `p3_ops_ng_parity_sha_lock.json`."""
    catalog = load_all_ops_ng_dual_sql(repo_root)
    pairs: dict[str, tuple[str, str]] = {
        case_key: (spec.d1_sql, spec.pg_sql) for case_key, spec in sorted(catalog.items())
    }
    for lk_name, (_rel, timeout_sql, lock_sql) in sorted(load_ops_ng_lock_sql(repo_root).items()):
        pairs[f"__lock__:{lk_name}:timeout"] = ("", timeout_sql)
        pairs[f"__lock__:{lk_name}:advisory"] = ("", lock_sql)
    for g_name, (_rel, guard_sql) in sorted(load_ops_ng_guard_lock_sql(repo_root).items()):
        pairs[f"__guard__:{g_name}"] = ("", guard_sql)
    return pairs


if __name__ == "__main__":
    cat = load_all_ops_ng_dual_sql()
    locks = load_ops_ng_lock_sql()
    guards = load_ops_ng_guard_lock_sql()
    stmt_keys = {s.statement_key for s in cat.values()}
    print(
        json.dumps(
            {
                "files": len(OPS_NG_FILES),
                "cases": len(cat),
                "unique_translated_statement_keys": len(stmt_keys),
                "exempt_local_sqlite_keys": len(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS),
                "total_accounted_statement_keys": len(stmt_keys) + len(EXEMPT_NON_D1_LOCAL_SQLITE_STATEMENTS),
                "advisory_lock_groups": len(locks),
                "guard_row_locks": len(guards),
                "lockfile_entries": len(build_lockfile_pairs()),
            },
            indent=2,
        )
    )
