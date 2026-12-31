#!/usr/bin/env python3
"""Card #955 Batch `955-b3` (P2 `market+core` Phase 1 Batch 3): Single-source, stdlib-only
loader for ALL migrated `955-b3` (`identity=reuse`) PG-native SQL constants and builders
alongside their untouched production D1 SQL literals (zero copy-pasted SQL in catalog or tests).

Extracts directly from the live production source files:
  1. Every Python module-level `*_PG_SQL` constant and pure `build_*_pg_sql(...)` builder under
     `ml-controller/` via Python `ast.parse` (no third-party runtime imports, no side effects).
  2. Every TypeScript `export const <NAME>_PG_SQL = ...`, `*_PG_SQL_BY_TABLE` map, and
     `export function build*PgSql(...)` builder under `worker/src/` via a deterministic stdlib
     TS string/template/builder evaluator.
  3. Every untouched D1 SQL literal directly from the same 23 production files via
     `inventory_all_sql`'s deterministic extractors, keyed by exact `statement_key` from
     `scripts/cloudsql/all_sql_inventory.json`.

Release-identity (`identity=reuse`) discipline:
  `tools/release/release.py classify --live origin/gemini/card-953-p0-pg-native-cutover`
  and `ml-controller/services/strategy_nav_source_release.json` proved 2 files listed in
  `batches.json["955-b3"]` belong to `l3_inference_source_identity` (`identity=new-grant`):
    - `ml-controller/services/pipeline_persona_context.py` (2 stmts, 0 writes)
    - `ml-controller/services/r33_serving_inputs.py` (2 stmts, 1 write)
  Both files are cleanly excluded in `EXCLUDED_NEW_GRANT_FILES` and deferred to `955-ng` so
  this PR remains 100% `identity=reuse` (matching Batch 1 & Batch 2 precedent).
"""
from __future__ import annotations

import ast
import hashlib
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import inventory_all_sql as inv

REPO_ROOT = Path(__file__).resolve().parents[2]

# 23 `identity=reuse` files from batches.json["955-b3"]
BATCH3_FILES: tuple[str, ...] = (
    "ml-controller/optuna_scripts/optuna_barrier.py",
    "ml-controller/routers/sector_flow.py",
    "ml-controller/services/backtest_engine.py",
    "ml-controller/services/backtest_state.py",
    "ml-controller/services/dataset_snapshot_exporter.py",
    "ml-controller/services/opb_counterfactual_prior.py",
    "ml-controller/services/pit_residual_shadow_service.py",
    "ml-controller/services/sector_service.py",
    "worker/src/lib/auditJsonArchive.ts",
    "worker/src/lib/finLabBrokerReadiness.ts",
    "worker/src/lib/finlabRevenueMonthly.ts",
    "worker/src/lib/indicatorSessionPrerequisite.ts",
    "worker/src/lib/localMaintenance.ts",
    "worker/src/lib/marketScreener.ts",
    "worker/src/lib/newsThemeRiskOverlay.ts",
    "worker/src/lib/pitFactorFlowMap.ts",
    "worker/src/lib/priceHistoryEligibility.ts",
    "worker/src/lib/screenerMarketData.ts",
    "worker/src/lib/screenerOverlayReads.ts",
    "worker/src/lib/storageSteadyState.ts",
    "worker/src/lib/technicalIndicators.ts",
    "worker/src/monitoring/dataReadiness.ts",
    "worker/src/routes/dashboardReadRoutes.ts",
)

# 2 files in batches.json["955-b3"] belonging to `l3_inference_source_identity` (`identity=new-grant`).
# Deferred cleanly to `955-ng` so this PR remains 100% `identity=reuse`.
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "ml-controller/services/pipeline_persona_context.py",
    "ml-controller/services/r33_serving_inputs.py",
)

# Already migrated & SHA-locked in P0 (Card #953 / PR #895)
ALREADY_VERIFIED_P0_STATEMENTS: dict[str, str] = {
    "research:read:07c2a1763363212f": "worker/src/routes/dashboardReadRoutes.ts (research.dashboard.pbo_latest_attempt, P0 verified)",
    "research:read:2df38794a7dab9d0": "worker/src/routes/dashboardReadRoutes.ts (research.dashboard.pbo_latest_result, P0 verified)",
    "research:read:6c897b0042d98c16": "worker/src/routes/dashboardReadRoutes.ts (research.dashboard.mc_latest, P0 verified)",
    "research:read:8c6df74fd8bd9872": "worker/src/routes/dashboardReadRoutes.ts (research.dashboard.backtest_latest, P0 verified)",
}

# Explicit non-1:1-PG statements tracked honestly (NOT counted as parity-verified)
DESIGN_CHANGE_REQUIRED_STATEMENTS: dict[str, dict[str, str]] = {
    "multi_domain:write:ee7ea6e0343c5085": {
        "file": "worker/src/lib/auditJsonArchive.ts",
        "function": "scrubArchivedRows",
        "status": "design_change_required",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "SQLite-only `UPDATE sqlite_sequence SET seq = ...` B-tree page compaction (`rewrite_move_seq` "
            "for `daily_recommendations`). Cloud SQL PG16 has no `sqlite_sequence` catalog table; PG MVCC "
            "reclaims space via VACUUM using in-place CAS scrub without mutating PRIMARY KEY `id`."
        ),
    },
    "multi_domain:read:5e7791e7b49c205e": {
        "file": "worker/src/lib/auditJsonArchive.ts",
        "function": "scrubArchivedRows",
        "status": "design_change_required",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "SQLite-only `SELECT (SELECT seq FROM sqlite_sequence WHERE name=?) AS seq, ...` post-check "
            "for `rewrite_move_seq`; PG16 has no `sqlite_sequence` and uses in-place CAS + VACUUM."
        ),
    },
    "market:write:cd033869041870eb": {
        "file": "worker/src/lib/localMaintenance.ts",
        "function": "failed",
        "status": "design_change_required",
        "owner_card": "Card #955 Phase 2 wiring",
        "reason": (
            "Dead legacy schema-mismatched write in `runWeeklyICAudit`: writes columns "
            "`(feature, ic_mean, ic_std, icir, ic_trend, effective, updated_at)` to `factor_scores`, "
            "whereas `worker/domain-schemas/market.sql` defines `factor_scores(id, stock_id, date, "
            "momentum1m, ...)` — fails in D1 SQLite (swallowed by `.catch(() => {})`) and cannot execute on PG16."
        ),
    },
}


# Non-1:1-PG target-mode variants on shared templates (CR r1 F1):
# `multi_domain:write:a84cbf82f76842d1` (`buildAuditJsonCompareAndSwap`) is 1:1 in-place CAS for all
# 6 standard tables, while its `moveRowid=true` (`strategy_decision_log_ref_v2`) SQLite B-tree
# compaction branch is NOT 1:1 on PG16: PG throws `audit_json_pg_move_rowid_unsupported_use_in_place_cas`
# when `moveRowid: true` is passed and uses in-place CAS + VACUUM instead.
DESIGN_CHANGE_REQUIRED_VARIANTS: dict[str, dict[str, str]] = {
    "learning.audit_json.cas.strategy_decision_log_ref_v2:moveRowid=true": {
        "inventory_key": "multi_domain:write:a84cbf82f76842d1",
        "file": "worker/src/lib/auditJsonArchive.ts",
        "function": "buildAuditJsonCompareAndSwapPgSql",
        "status": "design_change_required",
        "owner_card": "Card #955 Phase 2 wiring (CR r1 F1)",
        "reason": (
            "SQLite-only `rowid = (SELECT MAX(rowid) FROM strategy_decision_log) + 1 + ord` B-tree "
            "compaction (`moveRowid: true`) collides with PG16's `legacy_rowid` IDENTITY unique index "
            "on subsequent inserts. PG16 rejects `moveRowid: true` fail-closed "
            "(`audit_json_pg_move_rowid_unsupported_use_in_place_cas`) and scrubs `strategy_decision_log_ref_v2` "
            "using in-place CAS (`legacy_rowid` untouched) + PostgreSQL VACUUM."
        ),
    },
}


@dataclass(frozen=True)
class Batch3SqlPair:
    statement_id: str
    inventory_key: str
    domain: str
    domains: tuple[str, ...]
    file: str
    pg_symbol: str
    direction: str  # "read" | "write"
    d1_sql: str
    pg_sql: str


# ---------------------------------------------------------------------------
# Deterministic TS string-constant & builder extractor (stdlib-only)
# ---------------------------------------------------------------------------

def _decode_ts_literal(raw: str) -> str:
    q = raw[0]
    inner = raw[1:-1]
    if q == "`":
        return inner.replace("\\`", "`").replace("\\$", "$").replace("\\\\", "\\")
    if q == "'":
        return inner.replace("\\'", "'").replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")
    return inner.replace('\\"', '"').replace("\\'", "'").replace("\\n", "\n").replace("\\\\", "\\")


def _scan_ts_template_end(s: str, start: int) -> int:
    """Given s[start] == '`', return index of the matching closing backtick, handling nested ${...}."""
    i = start + 1
    n = len(s)
    while i < n:
        ch = s[i]
        if ch == "\\":
            i += 2
            continue
        if ch == "`":
            return i
        if ch == "$" and i + 1 < n and s[i + 1] == "{":
            i += 2
            depth = 1
            while i < n and depth > 0:
                c2 = s[i]
                if c2 == "\\":
                    i += 2
                    continue
                if c2 == "`":
                    i = _scan_ts_template_end(s, i) + 1
                    continue
                if c2 in ("'", '"'):
                    q = c2
                    i += 1
                    while i < n:
                        if s[i] == "\\":
                            i += 2
                            continue
                        if s[i] == q:
                            i += 1
                            break
                        i += 1
                    continue
                if c2 == "{":
                    depth += 1
                elif c2 == "}":
                    depth -= 1
                i += 1
            continue
        i += 1
    raise ValueError(f"Unterminated TS template literal near: {s[start:start+40]!r}")


def _substitute_ts_template(text: str, env: dict[str, str]) -> str:
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        if text[i] == "$" and i + 1 < n and text[i + 1] == "{":
            j = i + 2
            depth = 1
            while j < n and depth > 0:
                c = text[j]
                if c == "\\":
                    j += 2
                    continue
                if c == "`":
                    j = _scan_ts_template_end(text, j) + 1
                    continue
                if c in ("'", '"'):
                    q = c
                    j += 1
                    while j < n:
                        if text[j] == "\\":
                            j += 2
                            continue
                        if text[j] == q:
                            j += 1
                            break
                        j += 1
                    continue
                if c == "{":
                    depth += 1
                elif c == "}":
                    depth -= 1
                j += 1
            expr = text[i + 2 : j - 1].strip()
            if expr in env:
                out.append(env[expr])
            else:
                out.append(text[i:j])
            i = j
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def _eval_ts_string_expr(expr: str, env: dict[str, str]) -> str:
    s = expr.strip().rstrip(";").strip()
    m_wrap = re.match(r"^\(\s*\{\s*pgSql\s*:\s*([\s\S]+?)\s*,?\s*\}\s*\)\.pgSql$", s)
    if m_wrap:
        s = m_wrap.group(1).strip()

    parts: list[str] = []
    i = 0
    n = len(s)
    while i < n:
        while i < n and s[i] in " \t\r\n+()":
            i += 1
        if i >= n:
            break
        ch = s[i]
        if ch == "`":
            j = _scan_ts_template_end(s, i)
            decoded = _decode_ts_literal(s[i : j + 1])
            decoded = _substitute_ts_template(decoded, env)
            parts.append(decoded)
            i = j + 1
        elif ch in ("'", '"'):
            j = i + 1
            while j < n:
                if s[j] == "\\":
                    j += 2
                    continue
                if s[j] == ch:
                    break
                j += 1
            if j >= n or s[j] != ch:
                raise ValueError(f"Unterminated TS string literal near: {s[i:i+40]!r}")
            parts.append(_decode_ts_literal(s[i : j + 1]))
            i = j + 1
        else:
            m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", s[i:])
            if not m:
                raise ValueError(f"Unsupported TS string expr token near: {s[i:i+40]!r}")
            ident = m.group(0)
            if ident not in env:
                raise ValueError(f"Unknown TS string constant reference: {ident}")
            parts.append(env[ident])
            i += len(ident)
    return "".join(parts)


_TS_CONST_DECL_RE = re.compile(
    r"^(?:export\s+)?const\s+([A-Z][A-Z0-9_]*(?:_PG_SQL|_SQL|_SCHEMA))\s*=\s*([\s\S]*?)(?=\n\n|\n//|\n/\*\*|\n(?:export\s+)?(?:const|function|type|interface|import)\b|\Z)",
    re.MULTILINE,
)


def extract_ts_pg_constants(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    consts: dict[str, str] = {}
    for m in _TS_CONST_DECL_RE.finditer(text):
        name = m.group(1)
        rhs = m.group(2).strip()
        try:
            consts[name] = _eval_ts_string_expr(rhs, consts)
        except ValueError:
            continue
    return consts


def extract_ts_string_map(rel_path: str, map_name: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Extract `export const MAP = { key: '...' | `...`, ... } as const` directly from TS source."""
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    m = re.search(rf"export\s+const\s+{re.escape(map_name)}[^=]*=\s*\{{([\s\S]*?)\n\}}\s*(?:as\s+const)?", text)
    if not m:
        raise ValueError(f"TS string map {map_name} not found in {rel_path}")
    body = m.group(1)
    out: dict[str, str] = {}
    i = 0
    n = len(body)
    while i < n:
        m_key = re.search(r"([a-z0-9_]+)\s*:\s*", body[i:])
        if not m_key:
            break
        key = m_key.group(1)
        pos = i + m_key.end()
        while pos < n and body[pos] in " \t\r\n":
            pos += 1
        if pos >= n or body[pos] not in ("'", '"', "`"):
            i = pos + 1
            continue
        q = body[pos]
        j = pos + 1
        while j < n:
            if body[j] == "\\":
                j += 2
                continue
            if body[j] == q:
                break
            j += 1
        out[key] = _decode_ts_literal(body[pos : j + 1])
        i = j + 1
    return out


def _extract_ts_function_body(text: str, fn_name: str) -> str:
    m = re.search(rf"(?:export\s+)?function\s+{re.escape(fn_name)}\s*\([^)]*\)[^{{]*\{{", text)
    if not m:
        raise ValueError(f"TS function {fn_name} not found")
    start = m.end()
    depth = 1
    i = start
    n = len(text)
    while i < n and depth > 0:
        ch = text[i]
        if ch == "`":
            i = _scan_ts_template_end(text, i) + 1
            continue
        if ch in ("'", '"'):
            q = ch
            i += 1
            while i < n:
                if text[i] == "\\":
                    i += 2
                    continue
                if text[i] == q:
                    i += 1
                    break
                i += 1
            continue
        if ch == "/" and i + 1 < n and text[i + 1] == "/":
            nl = text.find("\n", i)
            i = n if nl < 0 else nl + 1
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        i += 1
    return text[start : i - 1]


def _eval_ts_return_template(rel_path: str, fn_name: str, env: dict[str, str], repo_root: Path = REPO_ROOT) -> str:
    text = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    body = _extract_ts_function_body(text, fn_name)
    returns = list(re.finditer(r"\breturn\s+", body))
    if not returns:
        raise ValueError(f"No return statement found in {rel_path}:{fn_name}")
    ret_expr = body[returns[-1].end() :].strip()
    return _eval_ts_string_expr(ret_expr, env)


# ---------------------------------------------------------------------------
# Stdlib-only Python AST constant & pure builder extractor (no module import!)
# ---------------------------------------------------------------------------

def extract_py_pg_symbols(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[str, str], dict[str, Any]]:
    src_path = repo_root / rel_path
    src = src_path.read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=str(src_path))
    ns: dict[str, Any] = {}
    consts: dict[str, str] = {}
    funcs: dict[str, Any] = {}

    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if len(targets) != 1 or not isinstance(targets[0], ast.Name):
                continue
            name = targets[0].id
            if not (name.endswith("_PG_SQL") or name.startswith("_PG_") or name.startswith("_CANONICAL_FUNDAMENTAL_FEATURES")):
                continue
            val_node = node.value
            if val_node is None:
                continue
            try:
                val = eval(compile(ast.Expression(val_node), str(src_path), "eval"), {"__builtins__": {}}, ns)  # noqa: S307
            except Exception:
                continue
            ns[name] = val
            if isinstance(val, str):
                consts[name] = val
        elif isinstance(node, ast.FunctionDef) and node.name.startswith("build_") and node.name.endswith("_pg_sql"):
            fn_mod = ast.Module(body=[node], type_ignores=[])
            ast.fix_missing_locations(fn_mod)
            exec(compile(fn_mod, str(src_path), "exec"), {"__builtins__": __builtins__, **ns}, ns)  # noqa: S102
            funcs[node.name] = ns[node.name]
    return consts, funcs


# ---------------------------------------------------------------------------
# Production D1 SQL extractor keyed by exact inventory `statement_key`
# ---------------------------------------------------------------------------

_DOMAIN_TABLES_CACHE: dict[Path, tuple[dict[str, set[str]], dict[str, set[str]]]] = {}


def _extract_file_d1_by_key(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, str]:
    full_path = repo_root / rel_path
    text = full_path.read_text(encoding="utf-8-sig")
    raw_items = (
        inv._extract_python_sql_literals(text, rel_path)
        if rel_path.endswith(".py")
        else inv._extract_ts_sql_literals(text, rel_path)
    )
    resolved_root = repo_root.resolve()
    cached = _DOMAIN_TABLES_CACHE.get(resolved_root)
    if cached is None:
        cached = inv.load_all_domain_tables(repo_root)
        _DOMAIN_TABLES_CACHE[resolved_root] = cached
    tables_by_domain, domains_by_table = cached
    out: dict[str, str] = {}
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    for fn, raw_sql in raw_items:
        if inv._is_pg_native_sql(raw_sql):
            continue
        norm_sql = inv._normalize_sql_whitespace(raw_sql)
        if len(norm_sql) < 12:
            continue
        direction, verb = inv._determine_direction_and_verb(norm_sql)
        domain, _domains_list, _tables, _is_dyn = inv._extract_tables_and_domains(
            rel_path, norm_sql, tables_by_domain, domains_by_table
        )
        if domain == "non_domain_allowlisted":
            continue
        sig_base = (rel_path, fn, direction, norm_sql)
        occ_idx = occ_counter[sig_base]
        occ_counter[sig_base] += 1
        digest = hashlib.sha256(
            f"{rel_path}|{fn}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
        ).hexdigest()[:16]
        stmt_key = f"{domain}:{direction}:{digest}"
        if stmt_key not in out:
            out[stmt_key] = norm_sql
    return out


# ---------------------------------------------------------------------------
# Production TS constant extractors for real fragments & auditJsonArchive targets
# ---------------------------------------------------------------------------

def extract_formal_mature_compatibility_from_source(
    table_alias: str = "mr",
    repo_root: Path = REPO_ROOT,
) -> tuple[str, list[str]]:
    """Extract the REAL production `buildStrategyFormalMatureCompatibilitySql(tableAlias)`
    SQL and bind values directly from `worker/src/lib/selectionReferenceEvidence.ts` (Rule #5:
    NEVER substitute fake `1=1`!).
    """
    src = (repo_root / "worker/src/lib/selectionReferenceEvidence.ts").read_text(encoding="utf-8-sig")
    spec_src = (repo_root / "worker/src/lib/strategySpec.ts").read_text(encoding="utf-8-sig")
    const_vals: dict[str, str] = {}
    for blob in (spec_src, src):
        for m in re.finditer(r"export\s+const\s+([A-Z0-9_]+)\s*=\s*'([^']+)'", blob):
            const_vals[m.group(1)] = m.group(2)
    m_arr = re.search(
        r"export\s+const\s+SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY\s*=\s*\[([\s\S]*?)\]\s*as\s+const",
        src,
    )
    if not m_arr:
        raise ValueError("SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY not found in selectionReferenceEvidence.ts")
    entries: list[tuple[str, list[str]]] = []
    for m_obj in re.finditer(
        r"referenceContractVersion\s*:\s*([A-Z0-9_]+)\s*,\s*labelerVersions\s*:\s*\[([\s\S]*?)\]",
        m_arr.group(1),
    ):
        ref_ver = const_vals[m_obj.group(1)]
        lbl_names = re.findall(r"[A-Z0-9_]+", m_obj.group(2))
        lbl_vers = [const_vals[n] for n in lbl_names]
        entries.append((ref_ver, lbl_vers))
    if not entries:
        raise ValueError("Empty SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY")
    clauses = []
    binds: list[str] = []
    for ref_ver, lbl_vers in entries:
        qmarks = ", ".join("?" for _ in lbl_vers)
        clauses.append(f"({table_alias}.reference_contract_version=? AND {table_alias}.labeler_version IN ({qmarks}))")
        binds.append(ref_ver)
        binds.extend(lbl_vers)
    return f"({' OR '.join(clauses)})", binds


def _extract_raw_fundamental_columns(repo_root: Path = REPO_ROOT) -> list[str]:
    src = (repo_root / "worker/src/lib/marketScreener.ts").read_text(encoding="utf-8-sig")
    m = re.search(r"const\s+RAW_FUNDAMENTAL_FIELDS\s*=\s*\[([\s\S]*?)\]\s*as\s+const", src)
    if not m:
        raise ValueError("RAW_FUNDAMENTAL_FIELDS not found in marketScreener.ts")
    return [col for _field, col in re.findall(r"\[\s*'([^']+)'\s*,\s*'([^']+)'\s*\]", m.group(1))]


def _extract_audit_json_targets(repo_root: Path = REPO_ROOT) -> dict[str, dict[str, Any]]:
    """Parse AUDIT_JSON_TARGETS and related constants directly from `worker/src/lib/auditJsonArchive.ts`."""
    src = (repo_root / "worker/src/lib/auditJsonArchive.ts").read_text(encoding="utf-8-sig")
    consts: dict[str, Any] = {}
    for m in re.finditer(r"(?:export\s+)?const\s+([A-Z0-9_]+)\s*=\s*'([^']+)'", src):
        consts[m.group(1)] = m.group(2)
    for m in re.finditer(r"(?:export\s+)?const\s+([A-Z0-9_]+)\s*=\s*(\d[\d_]*)", src):
        consts[m.group(1)] = int(m.group(2).replace("_", ""))

    def _str_array(name: str) -> list[str]:
        m_a = re.search(rf"(?:export\s+)?const\s+{name}\s*=\s*\[([\s\S]*?)\]\s*as\s+const", src)
        if not m_a:
            raise ValueError(f"{name} not found in auditJsonArchive.ts")
        return re.findall(r"'([^']+)'", m_a.group(1))

    paper_types = _str_array("PAPER_EXECUTION_EVENT_ARCHIVE_TYPES")
    pit_stages = _str_array("PIT_FLOW_MAP_STAGES")

    m_targets = re.search(r"const\s+AUDIT_JSON_TARGETS\s*:\s*AuditJsonTargetConfig\[\]\s*=\s*\[([\s\S]*?)\n\]", src)
    if not m_targets:
        raise ValueError("AUDIT_JSON_TARGETS not found in auditJsonArchive.ts")
    body = m_targets.group(1)

    m_dom = re.search(r"const\s+AUDIT_JSON_PG_DOMAIN_BY_TABLE[^=]*=\s*\{([\s\S]*?)\n\}", src)
    dom_map = dict(re.findall(r"([a-z0-9_]+)\s*:\s*'([a-z]+)'", m_dom.group(1))) if m_dom else {}

    m_cast = re.search(r"const\s+AUDIT_JSON_PG_COL_CAST_BY_TABLE[^=]*=\s*\{([\s\S]*?)\n\}", src)
    cast_map: dict[str, dict[str, str]] = {}
    if m_cast:
        for m_t in re.finditer(r"([a-z0-9_]+)\s*:\s*\{([\s\S]*?)\}", m_cast.group(1)):
            cast_map[m_t.group(1)] = dict(re.findall(r"([a-z0-9_]+)\s*:\s*'([^']+)'", m_t.group(2)))

    targets: dict[str, dict[str, Any]] = {}
    # Split top-level `{ ... }` blocks in AUDIT_JSON_TARGETS
    depth = 0
    start = -1
    for idx, ch in enumerate(body):
        if ch == "{":
            if depth == 0:
                start = idx
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0 and start >= 0:
                block = body[start : idx + 1]
                m_id = re.search(r"\bid\s*:\s*(?:'([^']+)'|([A-Z0-9_]+))", block)
                tid = m_id.group(1) or consts[m_id.group(2)]
                table = re.search(r"\btable\s*:\s*'([^']+)'", block).group(1)
                date_col = re.search(r"\bdateColumn\s*:\s*'([^']+)'", block).group(1)
                key_col = re.search(r"\bkeyColumn\s*:\s*'([^']+)'", block).group(1)
                sel_m = re.search(r"selectedColumns\s*:\s*\[([\s\S]*?)\]", block)
                blob_m = re.search(r"blobColumns\s*:\s*\[([\s\S]*?)\]", block)
                mode_m = re.search(r"\bmode\s*:\s*'([^']+)'", block)
                pend_m = re.search(r"pendingIndexMinBlobBytes\s*:\s*([A-Z0-9_]+|\d+)", block)
                pend_val = None
                if pend_m:
                    raw_p = pend_m.group(1)
                    pend_val = int(raw_p) if raw_p.isdigit() else consts[raw_p]
                targets[tid] = {
                    "id": tid,
                    "table": table,
                    "domain": dom_map[table],
                    "dateColumn": date_col,
                    "keyColumn": key_col,
                    "selectedColumns": re.findall(r"'([^']+)'", sel_m.group(1)),
                    "blobColumns": re.findall(r"'([^']+)'", blob_m.group(1)),
                    "mode": mode_m.group(1) if mode_m else None,
                    "pendingIndexMinBlobBytes": pend_val,
                    "colCasts": cast_map.get(table, {}),
                    "paperTypes": paper_types,
                    "pitStages": pit_stages,
                    "refV2Schema": consts["AUDIT_JSON_REF_V2_SCHEMA"],
                    "minBlobBytesDefault": consts["AUDIT_JSON_ARCHIVE_MIN_BLOB_BYTES"],
                }
                start = -1
    return targets


def _render_audit_json_d1_and_pg(
    target: dict[str, Any],
    kind: str,
    *,
    has_cursor: bool = False,
    move_rowid: bool = False,
    min_blob_bytes: int = 1024,
    repo_root: Path = REPO_ROOT,
) -> tuple[str, str]:
    """Evaluate BOTH the real D1 SQL template AND real PG SQL template directly from
    `worker/src/lib/auditJsonArchive.ts` for a given target & query kind."""
    t = target
    tbl = t["table"]
    dom = t["domain"]
    qualified = f"{dom}.{tbl}"
    date_col = t["dateColumn"]
    key_col = t["keyColumn"]
    sel_cols: list[str] = t["selectedColumns"]
    blob_cols: list[str] = t["blobColumns"]
    mode = t["mode"]
    casts: dict[str, str] = t["colCasts"]
    ref_schema = t["refV2Schema"]

    # --- D1 helpers (mirroring auditJsonArchive.ts verbatim) ---
    def d1_blob_len() -> str:
        return " + ".join(f"LENGTH(COALESCE({c}, ''))" for c in blob_cols)

    def d1_arch_where(thresh: str | int = "?") -> str:
        if mode == "ref_v2_move":
            unmarked = " AND ".join(
                f"COALESCE({c}, '') NOT LIKE '%\"schema_version\":\"{ref_schema}\"%'" for c in blob_cols
            )
            has_obj = " OR ".join(f"(CASE WHEN json_valid({c}) THEN json_type({c}) END)='object'" for c in blob_cols)
            return f"{unmarked} AND ({has_obj})"
        return " OR ".join(
            f"( LENGTH(COALESCE({c}, '')) > {thresh} AND COALESCE({c}, '') NOT LIKE '%\"archived_to_r2\":true%' )"
            for c in blob_cols
        )

    def d1_pend_where() -> str:
        th = t["pendingIndexMinBlobBytes"]
        if mode == "ref_v2_move" or th is None or min_blob_bytes < th:
            return ""
        return f"AND ({d1_arch_where(th)})"

    def d1_elig_where() -> str:
        if t["id"] == "paper_execution_events":
            in_list = ",".join(f"'{x}'" for x in t["paperTypes"])
            return f"paper_execution_events.event_type IN ({in_list})"
        if t["id"] == "strategy_decision_log":
            return "strategy_decision_log.context_id IS NOT NULL AND strategy_decision_log.evidence_artifact_id IS NOT NULL"
        if t["id"] == "canonical_screener_funnel_items":
            stages = ",".join(f"'{s}'" for s in t["pitStages"])
            return (
                f"screener_funnel_items.stage NOT IN ({stages}) AND ("
                "EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.run_id = screener_funnel_items.run_id) "
                "OR screener_funnel_items.run_id = COALESCE((SELECT latest.run_id FROM screener_funnel_runs latest "
                "WHERE latest.date = screener_funnel_items.date AND latest.status = 'success' "
                "ORDER BY latest.created_at DESC LIMIT 1), ''))"
            )
        if t["id"] != "screener_funnel_items":
            return "1=1"
        return (
            "NOT EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.run_id = screener_funnel_items.run_id) "
            "AND screener_funnel_items.run_id <> COALESCE((SELECT latest.run_id FROM screener_funnel_runs latest "
            "WHERE latest.date = screener_funnel_items.date AND latest.status = 'success' "
            "ORDER BY latest.created_at DESC LIMIT 1), '')"
        )

    def d1_cursor() -> str:
        if not has_cursor:
            return ""
        return f"AND {date_col} >= ? AND ({date_col} > ? OR ({date_col} = ? AND {key_col} > ?))"

    # --- PG helpers (extracted directly from auditJsonArchive.ts PG builders — zero drift) ---
    src_text = (repo_root / "worker/src/lib/auditJsonArchive.ts").read_text(encoding="utf-8-sig")
    m_blob_fn = re.search(
        r"function\s+auditJsonBlobLengthExprPg\b[\s\S]*?return\s+target\.blobColumns\.map\(\(column\)\s*=>\s*(`[^`]+`)\)\.join\(' \+ '\)",
        src_text,
    )
    if not m_blob_fn:
        raise ValueError("Unable to extract auditJsonBlobLengthExprPg template from auditJsonArchive.ts")
    pg_blob_tpl = _decode_ts_literal(m_blob_fn.group(1))

    m_arch_fn = re.search(
        r"function\s+auditJsonArchiveableWherePg\b[\s\S]*?const\s+clauses\s*=\s*target\.blobColumns\.map\(\(column,\s*i\)\s*=>\s*\{[\s\S]*?return\s+(`[\s\S]*?`)\s*\}\)",
        src_text,
    )
    if not m_arch_fn:
        raise ValueError("Unable to extract auditJsonArchiveableWherePg clause template from auditJsonArchive.ts")
    pg_arch_clause_tpl = _decode_ts_literal(m_arch_fn.group(1))

    def pg_blob_len() -> str:
        return " + ".join(_substitute_ts_template(pg_blob_tpl, {"column": c}) for c in blob_cols)

    def pg_arch_where(start_idx: int, lit_thresh: int | None = None) -> tuple[str, int]:
        if mode == "ref_v2_move":
            unmarked = " AND ".join(
                f"COALESCE({c}, '') NOT ILIKE '%\"schema_version\":\"{ref_schema}\"%'" for c in blob_cols
            )
            has_obj = " OR ".join(f"sv_compat.json_type({c}) = 'object'" for c in blob_cols)
            return f"{unmarked} AND ({has_obj})", 0
        clauses = []
        for idx, c in enumerate(blob_cols):
            rhs = str(lit_thresh) if lit_thresh is not None else f"${start_idx + idx}"
            clauses.append(_substitute_ts_template(pg_arch_clause_tpl, {"column": c, "rhs": rhs}))
        return " OR ".join(clauses), (0 if lit_thresh is not None else len(blob_cols))

    def pg_pend_where() -> str:
        th = t["pendingIndexMinBlobBytes"]
        if mode == "ref_v2_move" or th is None or min_blob_bytes < th:
            return ""
        sql_w, _ = pg_arch_where(0, th)
        return f"AND ({sql_w})"

    def pg_elig_where() -> str:
        if t["id"] == "paper_execution_events":
            in_list = ",".join(f"'{x}'" for x in t["paperTypes"])
            return f"{qualified}.event_type IN ({in_list})"
        if t["id"] == "strategy_decision_log":
            return f"{qualified}.context_id IS NOT NULL AND {qualified}.evidence_artifact_id IS NOT NULL"
        if t["id"] == "canonical_screener_funnel_items":
            stages = ",".join(f"'{s}'" for s in t["pitStages"])
            return (
                f"{qualified}.stage NOT IN ({stages}) AND ("
                f"EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.run_id = {qualified}.run_id) "
                f"OR {qualified}.run_id = COALESCE((SELECT latest.run_id FROM ops.screener_funnel_runs latest "
                f"WHERE latest.date = {qualified}.date AND latest.status = 'success' "
                "ORDER BY latest.created_at DESC, latest.legacy_rowid ASC LIMIT 1), ''))"
            )
        if t["id"] != "screener_funnel_items":
            return "1=1"
        return (
            f"NOT EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.run_id = {qualified}.run_id) "
            f"AND {qualified}.run_id <> COALESCE((SELECT latest.run_id FROM ops.screener_funnel_runs latest "
            f"WHERE latest.date = {qualified}.date AND latest.status = 'success' "
            "ORDER BY latest.created_at DESC, latest.legacy_rowid ASC LIMIT 1), '')"
        )

    def pg_cursor(start_idx: int) -> tuple[str, int]:
        if not has_cursor:
            return "", 0
        key_cast = casts.get(key_col)
        p_key = f"${start_idx + 3}::{key_cast}" if key_cast else f"${start_idx + 3}"
        return (
            f"AND {date_col} >= ${start_idx} AND ({date_col} > ${start_idx + 1} "
            f"OR ({date_col} = ${start_idx + 2} AND {key_col} > {p_key}))"
        ), 4

    rel = "worker/src/lib/auditJsonArchive.ts"
    d1_map = _extract_file_d1_by_key(rel, repo_root)

    if kind == "candidate":
        d1_tpl = d1_map["multi_domain:read:ea737c6f61c6342c"]
        row_bytes_d1 = "+".join(
            f"(length(CAST(json_quote({tbl}.{c}) AS BLOB))+{len(c) + 4})" for c in sel_cols
        ) + "+64"
        sel_d1 = ",".join(f"{tbl}.{c}" for c in sel_cols)
        rowid_d1 = f"{tbl}.rowid __rowid," if mode == "ref_v2_move" else ""
        d1_sql = _substitute_ts_template(
            d1_tpl,
            {
                "target.keyColumn": key_col,
                "target.dateColumn": date_col,
                "target.table": tbl,
                "retentionEligibilityWhere(target)": d1_elig_where(),
                "archiveableWhere(target)": d1_arch_where(),
                "pendingIndexWhere(target, minBlobBytes)": d1_pend_where(),
                "keyset.sql": d1_cursor(),
                "rowBytes": row_bytes_d1,
                "target.selectedColumns.map(column => `${target.table}.${column}`).join(',')": sel_d1,
                "target.mode === 'ref_v2_move' ? `${target.table}.rowid __rowid,` : ''": rowid_d1,
                "blobLengthExpr(target)": d1_blob_len(),
            },
        )
        arch_pg, arch_n = pg_arch_where(2)
        cur_pg, cur_n = pg_cursor(2 + arch_n)
        lim_p = 2 + arch_n + cur_n
        row_bytes_pg = "+".join(
            f"(octet_length(COALESCE(to_json({qualified}.{c})::text, 'null'))+{len(c) + 4})" for c in sel_cols
        ) + "+64"
        sel_pg = ",".join(f"{qualified}.{c}" for c in sel_cols)
        rowid_pg = f"{qualified}.legacy_rowid AS __rowid," if mode == "ref_v2_move" else ""
        pg_sql = _eval_ts_return_template(
            rel,
            "buildAuditJsonCandidateQueryPgSql",
            {
                "target.keyColumn": key_col,
                "target.dateColumn": date_col,
                "qualified": qualified,
                "auditJsonRetentionEligibilityWherePg(target)": pg_elig_where(),
                "arch.sql": arch_pg,
                "auditJsonPendingIndexWherePg(target, minBlobBytes)": pg_pend_where(),
                "keyset.sql": cur_pg,
                "limitParam": str(lim_p),
                "rowBytes": row_bytes_pg,
                "target.selectedColumns.map((column) => `${qualified}.${column}`).join(',')": sel_pg,
                "target.mode === 'ref_v2_move' ? `${qualified}.legacy_rowid AS __rowid,` : ''": rowid_pg,
                "auditJsonBlobLengthExprPg(target)": pg_blob_len(),
            },
            repo_root,
        )
        return inv._normalize_sql_whitespace(d1_sql), inv._normalize_sql_whitespace(pg_sql)

    if kind == "pending_probe":
        d1_tpl = d1_map["multi_domain:read:08cde20036ab10a6"]
        d1_sql = _substitute_ts_template(
            d1_tpl,
            {
                "target.table": tbl,
                "target.dateColumn": date_col,
                "retentionEligibilityWhere(target)": d1_elig_where(),
                "archiveableWhere(target)": d1_arch_where(),
                "pendingIndexWhere(target, minBlobBytes)": d1_pend_where(),
                "tail.sql": d1_cursor(),
            },
        )
        arch_pg, arch_n = pg_arch_where(2)
        tail_pg, _ = pg_cursor(2 + arch_n)
        pg_sql = _eval_ts_return_template(
            rel,
            "buildAuditJsonPendingProbePgSql",
            {
                "qualified": qualified,
                "target.dateColumn": date_col,
                "auditJsonRetentionEligibilityWherePg(target)": pg_elig_where(),
                "arch.sql": arch_pg,
                "auditJsonPendingIndexWherePg(target, minBlobBytes)": pg_pend_where(),
                "tail.sql": tail_pg,
            },
            repo_root,
        )
        return inv._normalize_sql_whitespace(d1_sql), inv._normalize_sql_whitespace(pg_sql)

    if kind == "retention_plan":
        d1_tpl = d1_map["multi_domain:read:c7c7963cbaff0398"]
        d1_sql = _substitute_ts_template(
            d1_tpl,
            {
                "archiveableWhere(target)": d1_arch_where(),
                "target.dateColumn": date_col,
                "blobLengthExpr(target)": d1_blob_len(),
                "target.table": tbl,
                "retentionEligibilityWhere(target)": d1_elig_where(),
            },
        )
        arch1, n1 = pg_arch_where(1)
        arch2, n2 = pg_arch_where(1 + n1)
        cutoff_p = 1 + n1 + n2
        pg_sql = _eval_ts_return_template(
            rel,
            "buildAuditJsonRetentionPlanPgSql",
            {
                "arch1.sql": arch1,
                "target.dateColumn": date_col,
                "arch2.sql": arch2,
                "auditJsonBlobLengthExprPg(target)": pg_blob_len(),
                "qualified": qualified,
                "cutoffParam": str(cutoff_p),
                "auditJsonRetentionEligibilityWherePg(target)": pg_elig_where(),
            },
            repo_root,
        )
        return inv._normalize_sql_whitespace(d1_sql), inv._normalize_sql_whitespace(pg_sql)

    if kind == "rowid_map":
        d1_tpl = d1_map["multi_domain:read:01837b8889690bc8"]
        d1_sql = _substitute_ts_template(
            d1_tpl,
            {"target.keyColumn": key_col, "target.table": tbl},
        )
        key_cast = casts.get(key_col)
        rowid_col = "id" if key_col == "id" else "legacy_rowid"
        elem_expr = f"elem::{key_cast}" if key_cast else "elem"
        pg_sql = _eval_ts_return_template(
            rel,
            "buildAuditJsonRefV2RowidMapPgSql",
            {
                "target.keyColumn": key_col,
                "rowidCol": rowid_col,
                "qualified": qualified,
                "elemExpr": elem_expr,
            },
            repo_root,
        )
        return inv._normalize_sql_whitespace(d1_sql), inv._normalize_sql_whitespace(pg_sql)

    if kind == "cas":
        d1_tpl = d1_map["multi_domain:write:a84cbf82f76842d1"]
        d1_key_match = f"json_extract(b.value,'$.original.{key_col}') IS {tbl}.{key_col}"
        d1_same = " AND ".join(
            f"json_extract(b.value,'$.original.{c}') IS {tbl}.{c}" for c in sel_cols
        )
        d1_rowid = (
            f"rowid=(SELECT MAX(rowid) FROM {tbl})+1+(SELECT json_extract(b.value,'$.ord') FROM backed_up b WHERE {d1_key_match}),"
            if move_rowid
            else ""
        )
        d1_assign = d1_rowid + ",".join(
            f"{c}=(SELECT json_extract(b.value,'$.pointers.{c}') FROM backed_up b WHERE {d1_key_match})"
            for c in blob_cols
        )
        d1_sql = _substitute_ts_template(
            d1_tpl,
            {
                "target.table": tbl,
                "assignments": d1_assign,
                "target.keyColumn": key_col,
                "includeNullKey ? ` OR ${target.keyColumn} IS NULL` : ''": "",
                "target.dateColumn": date_col,
                "retentionEligibilityWhere(target)": d1_elig_where(),
                "keyMatch": d1_key_match,
                "same": d1_same,
            },
        )

        def _pg_col_expr(alias: str, col: str) -> str:
            c = casts.get(col)
            raw = f"({alias}.value->'original'->>'{col}')"
            return f"{raw}::{c}" if c else raw

        pg_key_match = f"{_pg_col_expr('b', key_col)} IS NOT DISTINCT FROM {qualified}.{key_col}"
        pg_same = " AND ".join(
            f"{_pg_col_expr('b', c)} IS NOT DISTINCT FROM {qualified}.{c}" for c in sel_cols
        )
        # CR r1 F1: PG NEVER mutates `legacy_rowid` (moveRowid=true throws fail-closed in
        # `buildAuditJsonCompareAndSwapPgSql`; PG uses in-place CAS + VACUUM for ref_v2).
        pg_assign = ", ".join(
            f"{c} = (SELECT b.value->'pointers'->>'{c}' FROM backed_up b WHERE {pg_key_match})"
            for c in blob_cols
        )
        key_cast = casts.get(key_col)
        in_key = f"(value->'original'->>'{key_col}')::{key_cast}" if key_cast else f"(value->'original'->>'{key_col}')"
        pg_sql = _eval_ts_return_template(
            rel,
            "buildAuditJsonCompareAndSwapPgSql",
            {
                "qualified": qualified,
                "updatePrefix": f"UPDATE {qualified}",
                "assignments": pg_assign,
                "target.keyColumn": key_col,
                "inKeyExpr": in_key,
                "includeNullKey ? ` OR ${target.keyColumn} IS NULL` : ''": "",
                "target.dateColumn": date_col,
                "auditJsonRetentionEligibilityWherePg(target)": pg_elig_where(),
                "keyMatch": pg_key_match,
                "same": pg_same,
            },
            repo_root,
        )
        return inv._normalize_sql_whitespace(d1_sql), inv._normalize_sql_whitespace(pg_sql)

    raise ValueError(f"Unsupported auditJsonArchive kind: {kind}")


def build_audit_json_row_lock_pg_sql(target_id: str, repo_root: Path = REPO_ROOT) -> str:
    """Extract the standalone `SELECT <pk> ... FOR UPDATE` row-lock SQL from `auditJsonArchive.ts`."""
    targets = _extract_audit_json_targets(repo_root)
    t = targets[target_id]
    tbl = t["table"]
    qualified = f"{t['domain']}.{tbl}"
    key_col = t["keyColumn"]
    key_cast = t["colCasts"].get(key_col)
    key_expr = f"(elem->'original'->>'{key_col}')::{key_cast}" if key_cast else f"(elem->'original'->>'{key_col}')"
    return inv._normalize_sql_whitespace(
        _eval_ts_return_template(
            "worker/src/lib/auditJsonArchive.ts",
            "buildAuditJsonCompareAndSwapRowLockPgSql",
            {"target.keyColumn": key_col, "qualified": qualified, "keyExpr": key_expr},
            repo_root,
        )
    )


# ---------------------------------------------------------------------------
# Master Batch 3 catalog loader
# ---------------------------------------------------------------------------

def load_all_batch3_sql_pairs(repo_root: Path = REPO_ROOT) -> dict[str, Batch3SqlPair]:
    """Load ALL verified `955-b3` (`identity=reuse`) `(d1_sql, pg_sql)` pairs directly from
    production source files (155 verifiable pending inventory keys expanded across dynamic
    templates/tables/modes)."""
    pairs: dict[str, Batch3SqlPair] = {}

    def add(
        sid: str,
        inv_key: str,
        domain: str,
        domains: Iterable[str],
        rel_file: str,
        pg_symbol: str,
        direction: str,
        d1_sql: str,
        pg_sql: str,
        *,
        preserve_d1_newline: bool = False,
    ) -> None:
        if sid in pairs:
            raise ValueError(f"Duplicate Batch 3 statement_id: {sid}")
        if preserve_d1_newline:
            d1_norm = "\n".join(inv._normalize_sql_whitespace(line) for line in d1_sql.splitlines() if line.strip())
        else:
            d1_norm = inv._normalize_sql_whitespace(d1_sql)
        pairs[sid] = Batch3SqlPair(
            statement_id=sid,
            inventory_key=inv_key,
            domain=domain,
            domains=tuple(domains),
            file=rel_file,
            pg_symbol=pg_symbol,
            direction=direction,
            d1_sql=d1_norm,
            pg_sql=inv._normalize_sql_whitespace(pg_sql),
        )

    # =========================================================================
    # 1. ml-controller/optuna_scripts/optuna_barrier.py (2 stmts)
    # =========================================================================
    rel = "ml-controller/optuna_scripts/optuna_barrier.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c, _ = extract_py_pg_symbols(rel, repo_root)
    add(
        "multi.optuna_barrier.top_stocks",
        "multi_domain:read:16aa316d73bd3666",
        "multi_domain",
        ("core", "market"),
        rel,
        "OPTUNA_BARRIER_TOP_STOCKS_PG_SQL",
        "read",
        d1["multi_domain:read:16aa316d73bd3666"],
        pg_c["OPTUNA_BARRIER_TOP_STOCKS_PG_SQL"],
    )
    add(
        "market.optuna_barrier.stock_prices",
        "market:read:98c3cdc863878619",
        "market",
        ("market",),
        rel,
        "OPTUNA_BARRIER_STOCK_PRICES_PG_SQL",
        "read",
        d1["market:read:98c3cdc863878619"],
        pg_c["OPTUNA_BARRIER_STOCK_PRICES_PG_SQL"],
    )

    # =========================================================================
    # 2. ml-controller/routers/sector_flow.py (1 stmt)
    # =========================================================================
    rel = "ml-controller/routers/sector_flow.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c, _ = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.sector_flow_router.previous_session",
        "market:read:c4303dbbe63e1ba0",
        "market",
        ("market",),
        rel,
        "SECTOR_FLOW_PREVIOUS_SESSION_PG_SQL",
        "read",
        d1["market:read:c4303dbbe63e1ba0"],
        pg_c["SECTOR_FLOW_PREVIOUS_SESSION_PG_SQL"],
    )

    # =========================================================================
    # 3. ml-controller/services/backtest_engine.py (8 stmts -> 9 pairs)
    # =========================================================================
    rel = "ml-controller/services/backtest_engine.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c, pg_f = extract_py_pg_symbols(rel, repo_root)
    d1_stocks_tpl = d1["core:read:e212219e2d7e35de"]
    base_where = "(delisted_date IS NULL OR delisted_date >= ?) AND (listed_date IS NULL OR listed_date <= ?)"
    add(
        "core.backtest_engine.load_stocks_all",
        "core:read:e212219e2d7e35de",
        "core",
        ("core",),
        rel,
        "build_backtest_load_stocks_pg_sql(0)",
        "read",
        d1_stocks_tpl.replace("{EXPR}", base_where),
        pg_f["build_backtest_load_stocks_pg_sql"](0),
    )
    add(
        "core.backtest_engine.load_stocks_subset_2",
        "core:read:e212219e2d7e35de",
        "core",
        ("core",),
        rel,
        "build_backtest_load_stocks_pg_sql(2)",
        "read",
        d1_stocks_tpl.replace("{EXPR}", base_where + " AND symbol IN (?,?)"),
        pg_f["build_backtest_load_stocks_pg_sql"](2),
    )
    for sid, key, dom, sym in (
        ("market.backtest_engine.load_prices", "market:read:8a2722568de1e05a", "market", "BACKTEST_LOAD_PRICES_PG_SQL"),
        ("market.backtest_engine.load_indicators", "market:read:d3161480aee99d0e", "market", "BACKTEST_LOAD_INDICATORS_PG_SQL"),
        ("market.backtest_engine.load_chips", "market:read:081c87f797f6888e", "market", "BACKTEST_LOAD_CHIPS_PG_SQL"),
        ("market.backtest_engine.load_canonical_chips", "market:read:940946d4dcc3d5ff", "market", "BACKTEST_LOAD_CANONICAL_CHIPS_PG_SQL"),
        ("market.backtest_engine.load_canonical_broker_flow", "market:read:20534704d8cc7ad9", "market", "BACKTEST_LOAD_CANONICAL_BROKER_FLOW_PG_SQL"),
        ("core.backtest_engine.load_market_risk", "core:read:a3819738022b2247", "core", "BACKTEST_LOAD_MARKET_RISK_PG_SQL"),
        ("learning.backtest_engine.load_ml_predictions", "learning:read:5215c9b1a0a986e3", "learning", "BACKTEST_LOAD_ML_PREDICTIONS_PG_SQL"),
    ):
        add(sid, key, dom, (dom,), rel, sym, "read", d1[key], pg_c[sym])

    # =========================================================================
    # 4. ml-controller/services/backtest_state.py (5 stmts)
    # =========================================================================
    rel = "ml-controller/services/backtest_state.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c, _ = extract_py_pg_symbols(rel, repo_root)
    for sid, key, dom, sym in (
        ("market.backtest_state.regime_observations", "market:read:ea869feaebea2ccf", "market", "BACKTEST_STATE_REGIME_OBSERVATIONS_PG_SQL"),
        ("core.backtest_state.market_risk", "core:read:0433bbf1026e2962", "core", "BACKTEST_STATE_MARKET_RISK_PG_SQL"),
        ("market.backtest_state.market_breadth", "market:read:e4fc35f867f1f450", "market", "BACKTEST_STATE_MARKET_BREADTH_PG_SQL"),
        ("market.backtest_state.us_market", "market:read:87b521cfd3a92e45", "market", "BACKTEST_STATE_US_MARKET_PG_SQL"),
        ("learning.backtest_state.verified_predictions", "learning:read:1db95d1bbe5592c7", "learning", "BACKTEST_STATE_VERIFIED_PREDICTIONS_PG_SQL"),
    ):
        add(sid, key, dom, (dom,), rel, sym, "read", d1[key], pg_c[sym])

    # =========================================================================
    # 5. ml-controller/services/dataset_snapshot_exporter.py (18 stmts -> 30 pairs)
    # =========================================================================
    rel = "ml-controller/services/dataset_snapshot_exporter.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c, pg_f = extract_py_pg_symbols(rel, repo_root)

    first_date_tpl = d1["multi_domain:read:2884436cbe7f89b0"]
    for tbl, col, dom in (
        ("stock_prices", "date", "market"),
        ("technical_indicators", "date", "market"),
        ("chip_data", "date", "market"),
        ("margin_data", "date", "market"),
        ("canonical_broker_flow_daily", "date", "market"),
        ("predictions", "prediction_date", "learning"),
    ):
        add(
            f"{dom}.dataset_snapshot.first_date.{tbl}",
            "multi_domain:read:2884436cbe7f89b0",
            dom,
            (dom,),
            rel,
            f"build_first_date_pg_sql({tbl!r}, {col!r})",
            "read",
            first_date_tpl.replace("{date_column}", col).replace("{table}", tbl),
            pg_f["build_first_date_pg_sql"](tbl, col),
        )

    cold_tpl = d1["multi_domain:read:458b51b2beb7295b"]
    for tbl, dom, col, ob in (
        ("stock_prices", "market", "date", "date, stock_id"),
        ("technical_indicators", "market", "date", "date, stock_id"),
        ("chip_data", "market", "date", "date, symbol"),
        ("margin_data", "market", "date", "date, stock_id"),
        ("predictions", "learning", "prediction_date", "prediction_date, stock_id"),
        ("canonical_fundamental_features", "market", "available_date", "available_date, stock_id, period, source"),
    ):
        add(
            f"{dom}.dataset_snapshot.cold_archive.{tbl}",
            "multi_domain:read:458b51b2beb7295b",
            dom,
            (dom,),
            rel,
            f"build_cold_archive_table_pg_sql({tbl!r})",
            "read",
            cold_tpl.replace("{table}", tbl).replace("{date_column}", col).replace("{EXPR}", ob),
            pg_f["build_cold_archive_table_pg_sql"](tbl),
        )

    small_tpl = d1["multi_domain:read:5e30f241a57fa79d"]
    add(
        "market.dataset_snapshot.small_state.market_breadth",
        "multi_domain:read:5e30f241a57fa79d",
        "market",
        ("market",),
        rel,
        "build_small_state_table_pg_sql('market_breadth')",
        "read",
        small_tpl.replace("{name}", "market_breadth"),
        pg_f["build_small_state_table_pg_sql"]("market_breadth"),
    )

    for sid, key, dom, sym in (
        ("core.dataset_snapshot.active_stocks", "core:read:158319c7f96a0ec3", "core", "ACTIVE_STOCKS_PG_SQL"),
        ("market.dataset_snapshot.prices", "market:read:58f435fc71317709", "market", "SNAPSHOT_PRICES_PG_SQL"),
        ("core.dataset_snapshot.market_risk", "core:read:35c99329986f1e91", "core", "SNAPSHOT_MARKET_RISK_PG_SQL"),
        ("market.dataset_snapshot.monthly_revenue", "market:read:10a5360dbf6a6d00", "market", "SNAPSHOT_MONTHLY_REVENUE_PG_SQL"),
        ("market.dataset_snapshot.canonical_fundamentals_first_date", "market:read:10c8b6b14dd84972", "market", "CANONICAL_FUNDAMENTALS_FIRST_DATE_PG_SQL"),
        ("market.dataset_snapshot.canonical_fundamentals", "market:read:7662b868e58216d4", "market", "CANONICAL_FUNDAMENTALS_PG_SQL"),
        ("market.dataset_snapshot.margin_data", "market:read:696008c7fd97145e", "market", "SNAPSHOT_MARGIN_DATA_PG_SQL"),
        ("market.dataset_snapshot.shareholding", "market:read:1e4ff9c489648673", "market", "SHAREHOLDING_PG_SQL"),
        ("learning.dataset_snapshot.ensemble_signals_range", "learning:read:343d43c31e8cd2b5", "learning", "ENSEMBLE_SIGNALS_PG_SQL"),
        ("learning.dataset_snapshot.ensemble_signals_day", "learning:read:60aaddb8ced7d4f3", "learning", "ENSEMBLE_SIGNALS_DAY_PG_SQL"),
        ("market.dataset_snapshot.indicators", "market:read:234b5b301afd5dc2", "market", "SNAPSHOT_INDICATORS_PG_SQL"),
        ("market.dataset_snapshot.chips", "market:read:3f411346cff47a41", "market", "SNAPSHOT_CHIPS_PG_SQL"),
        ("market.dataset_snapshot.broker_flows", "market:read:8c21a1a191046d68", "market", "SNAPSHOT_BROKER_FLOWS_PG_SQL"),
        ("market.dataset_snapshot.us_market_signals", "market:read:2b321369cb6038fb", "market", "SNAPSHOT_US_MARKET_SIGNALS_PG_SQL"),
        ("paper.dataset_snapshot.paper_corporate_sessions", "paper:read:956f98d8dcb28bce", "paper", "SNAPSHOT_PAPER_CORPORATE_SESSIONS_PG_SQL"),
    ):
        add(sid, key, dom, (dom,), rel, sym, "read", d1[key], pg_c[sym])

    # Windowed variant of canonical_fundamentals (lines 494: sql.replace(...))
    add(
        "market.dataset_snapshot.canonical_fundamentals_window",
        "market:read:7662b868e58216d4",
        "market",
        ("market",),
        rel,
        "CANONICAL_FUNDAMENTALS_WINDOW_PG_SQL",
        "read",
        d1["market:read:7662b868e58216d4"].replace(
            "WHERE available_date <= ?", "WHERE available_date >= ? AND available_date <= ?", 1
        ),
        pg_c["CANONICAL_FUNDAMENTALS_WINDOW_PG_SQL"],
    )

    # =========================================================================
    # 6. ml-controller/services/opb_counterfactual_prior.py (1 stmt)
    # =========================================================================
    rel = "ml-controller/services/opb_counterfactual_prior.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    _, pg_f = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.opb_counterfactual.prices_2",
        "market:read:6c9bc9829b628466",
        "market",
        ("market",),
        rel,
        "build_opb_counterfactual_prices_pg_sql(2)",
        "read",
        d1["market:read:6c9bc9829b628466"].replace("{placeholders}", "?,?"),
        pg_f["build_opb_counterfactual_prices_pg_sql"](2),
    )

    # =========================================================================
    # 7. ml-controller/services/pit_residual_shadow_service.py (3 stmts)
    # =========================================================================
    rel = "ml-controller/services/pit_residual_shadow_service.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c, _ = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.pit_residual.latest_taxonomy_snapshot",
        "market:read:4386820be07de400",
        "market",
        ("market",),
        rel,
        "PIT_RESIDUAL_LATEST_TAXONOMY_SNAPSHOT_PG_SQL",
        "read",
        d1["market:read:4386820be07de400"],
        pg_c["PIT_RESIDUAL_LATEST_TAXONOMY_SNAPSHOT_PG_SQL"],
    )
    add(
        "market.pit_residual.taxonomy_membership",
        "market:read:c85627e129734129",
        "market",
        ("market",),
        rel,
        "PIT_RESIDUAL_TAXONOMY_MEMBERSHIP_PG_SQL",
        "read",
        d1["market:read:c85627e129734129"],
        pg_c["PIT_RESIDUAL_TAXONOMY_MEMBERSHIP_PG_SQL"],
    )
    add(
        "learning.pit_residual.upsert_shadow",
        "learning:write:fcaee0338840c136",
        "learning",
        ("learning",),
        rel,
        "PIT_RESIDUAL_UPSERT_SHADOW_PG_SQL",
        "write",
        d1["learning:write:fcaee0338840c136"],
        pg_c["PIT_RESIDUAL_UPSERT_SHADOW_PG_SQL"],
    )

    # =========================================================================
    # 8. ml-controller/services/sector_service.py (1 stmt)
    # =========================================================================
    rel = "ml-controller/services/sector_service.py"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c, _ = extract_py_pg_symbols(rel, repo_root)
    add(
        "market.sector_service.finlab_industry_mapping",
        "market:read:01b0045347285171",
        "market",
        ("market",),
        rel,
        "SECTOR_SERVICE_FINLAB_INDUSTRY_MAPPING_PG_SQL",
        "read",
        d1["market:read:01b0045347285171"],
        pg_c["SECTOR_SERVICE_FINLAB_INDUSTRY_MAPPING_PG_SQL"],
    )

    # =========================================================================
    # 9. worker/src/lib/auditJsonArchive.ts (5 verifiable pending; 2 sqlite_sequence in DESIGN_CHANGE)
    # =========================================================================
    rel = "worker/src/lib/auditJsonArchive.ts"
    audit_targets = _extract_audit_json_targets(repo_root)
    # Candidate query across all 8 targets (+ cursor variant on strategy_decision_log & ref_v2)
    for tid in (
        "strategy_decision_log",
        "screener_funnel_items",
        "canonical_screener_funnel_items",
        "paper_execution_events",
        "strategy_decision_log_ref_v2",
        "pending_buy_items",
        "pending_buy_filter_audit",
        "daily_recommendations",
    ):
        t = audit_targets[tid]
        dom = t["domain"]
        d1_s, pg_s = _render_audit_json_d1_and_pg(t, "candidate", has_cursor=False, repo_root=repo_root)
        add(
            f"{dom}.audit_json.candidate.{tid}",
            "multi_domain:read:ea737c6f61c6342c",
            dom,
            (dom,),
            rel,
            f"buildAuditJsonCandidateQueryPgSql({tid!r}, false)",
            "read",
            d1_s,
            pg_s,
        )
    # Cursor pagination variant on strategy_decision_log
    t_sdl = audit_targets["strategy_decision_log"]
    d1_s, pg_s = _render_audit_json_d1_and_pg(t_sdl, "candidate", has_cursor=True, repo_root=repo_root)
    add(
        "learning.audit_json.candidate_cursor.strategy_decision_log",
        "multi_domain:read:ea737c6f61c6342c",
        "learning",
        ("learning",),
        rel,
        "buildAuditJsonCandidateQueryPgSql('strategy_decision_log', true)",
        "read",
        d1_s,
        pg_s,
    )
    # Pending probe across representative targets (+ cursor)
    for tid, cur in (
        ("strategy_decision_log", False),
        ("strategy_decision_log", True),
        ("screener_funnel_items", False),
        ("canonical_screener_funnel_items", False),
        ("paper_execution_events", False),
        ("strategy_decision_log_ref_v2", False),
    ):
        t = audit_targets[tid]
        dom = t["domain"]
        suf = "_cursor" if cur else ""
        d1_s, pg_s = _render_audit_json_d1_and_pg(t, "pending_probe", has_cursor=cur, repo_root=repo_root)
        add(
            f"{dom}.audit_json.pending_probe{suf}.{tid}",
            "multi_domain:read:08cde20036ab10a6",
            dom,
            (dom,),
            rel,
            f"buildAuditJsonPendingProbePgSql({tid!r}, {str(cur).lower()})",
            "read",
            d1_s,
            pg_s,
        )
    # Retention plan across all 4 default targets
    for tid in (
        "strategy_decision_log",
        "screener_funnel_items",
        "canonical_screener_funnel_items",
        "paper_execution_events",
    ):
        t = audit_targets[tid]
        dom = t["domain"]
        d1_s, pg_s = _render_audit_json_d1_and_pg(t, "retention_plan", repo_root=repo_root)
        add(
            f"{dom}.audit_json.retention_plan.{tid}",
            "multi_domain:read:c7c7963cbaff0398",
            dom,
            (dom,),
            rel,
            f"buildAuditJsonRetentionPlanPgSql({tid!r})",
            "read",
            d1_s,
            pg_s,
        )
    # refV2RowidMap
    t_ref = audit_targets["strategy_decision_log_ref_v2"]
    d1_s, pg_s = _render_audit_json_d1_and_pg(t_ref, "rowid_map", repo_root=repo_root)
    add(
        "learning.audit_json.ref_v2_rowid_map",
        "multi_domain:read:01837b8889690bc8",
        "learning",
        ("learning",),
        rel,
        "buildAuditJsonRefV2RowidMapPgSql('strategy_decision_log_ref_v2')",
        "read",
        d1_s,
        pg_s,
    )
    # Compare-and-swap writes: in-place CAS across all 7 targets (CR r1 F1: PG NEVER moves
    # `legacy_rowid`; `strategy_decision_log_ref_v2` with `moveRowid: true` is rejected fail-closed
    # and tracked in `DESIGN_CHANGE_REQUIRED_VARIANTS`, while PG scrubs it in-place with moveRowid=false).
    for tid, d1_mv in (
        ("strategy_decision_log", False),
        ("strategy_decision_log_ref_v2", True),
        ("screener_funnel_items", False),
        ("paper_execution_events", False),
        ("pending_buy_items", False),
        ("pending_buy_filter_audit", False),
        ("daily_recommendations", False),
    ):
        t = audit_targets[tid]
        dom = t["domain"]
        d1_s, pg_s = _render_audit_json_d1_and_pg(t, "cas", move_rowid=d1_mv, repo_root=repo_root)
        add(
            f"{dom}.audit_json.cas.{tid}",
            "multi_domain:write:a84cbf82f76842d1",
            dom,
            (dom,),
            rel,
            f"buildAuditJsonCompareAndSwapPgSql({tid!r}, {{moveRowid:false}})",
            "write",
            d1_s,
            pg_s,
        )

    # =========================================================================
    # 10. worker/src/lib/finLabBrokerReadiness.ts (1 stmt -> 2 pairs)
    # =========================================================================
    rel = "worker/src/lib/finLabBrokerReadiness.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_m = extract_ts_string_map(rel, "BROKER_DAILY_READINESS_PG_SQL_BY_TABLE", repo_root)
    d1_tpl = d1["market:read:4ffe1bd046b09214"]
    for tbl in ("canonical_broker_flow_daily", "canonical_broker_rank_daily"):
        add(
            f"market.finlab_broker_readiness.{tbl}",
            "market:read:4ffe1bd046b09214",
            "market",
            ("market",),
            rel,
            f"BROKER_DAILY_READINESS_PG_SQL_BY_TABLE.{tbl}",
            "read",
            d1_tpl.replace("${table}", tbl),
            pg_m[tbl],
        )

    # =========================================================================
    # 11. worker/src/lib/finlabRevenueMonthly.ts (2 stmts)
    # =========================================================================
    rel = "worker/src/lib/finlabRevenueMonthly.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.finlab_revenue_monthly.month_counts",
        "market:read:93a1999cb5103a66",
        "market",
        ("market",),
        rel,
        "REVENUE_MONTH_COUNTS_PG_SQL",
        "read",
        d1["market:read:93a1999cb5103a66"],
        pg_c["REVENUE_MONTH_COUNTS_PG_SQL"],
    )
    add(
        "market.finlab_revenue_monthly.readback",
        "market:read:6ac8f0f68d72cb70",
        "market",
        ("market",),
        rel,
        "REVENUE_READBACK_PG_SQL",
        "read",
        d1["market:read:6ac8f0f68d72cb70"],
        pg_c["REVENUE_READBACK_PG_SQL"],
    )

    # =========================================================================
    # 12. worker/src/lib/indicatorSessionPrerequisite.ts (1 stmt)
    # =========================================================================
    rel = "worker/src/lib/indicatorSessionPrerequisite.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.indicator_session_prereq.upsert",
        "market:write:23ea18622a50939c",
        "market",
        ("market",),
        rel,
        "INDICATOR_SESSION_UPSERT_PG_SQL",
        "write",
        d1["market:write:23ea18622a50939c"],
        pg_c["INDICATOR_SESSION_UPSERT_PG_SQL"],
    )

    # =========================================================================
    # 13. worker/src/lib/localMaintenance.ts (22 verifiable pending -> 24 pairs; 1 factor_scores in DESIGN_CHANGE)
    # =========================================================================
    rel = "worker/src/lib/localMaintenance.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    pg_backup = extract_ts_string_map(rel, "BACKUP_D1_SNAPSHOT_PG_SQL_BY_TABLE", repo_root)

    add(
        "core.local_maint.watchlist_stocks_top",
        "core:read:38b593d6543ab6d5",
        "core",
        ("core",),
        rel,
        "LOCAL_MAINT_WATCHLIST_STOCKS_PG_SQL",
        "read",
        d1["core:read:38b593d6543ab6d5"],
        pg_c["LOCAL_MAINT_WATCHLIST_STOCKS_PG_SQL"],
    )
    add(
        "core.local_maint.watchlist_stocks_shareholding",
        "core:read:d341cb24b1fe2424",
        "core",
        ("core",),
        rel,
        "LOCAL_MAINT_WATCHLIST_STOCKS_PG_SQL",
        "read",
        d1["core:read:d341cb24b1fe2424"],
        pg_c["LOCAL_MAINT_WATCHLIST_STOCKS_PG_SQL"],
    )
    add(
        "market.local_maint.stock_price_counts_2",
        "market:read:9a68aee9d12597c4",
        "market",
        ("market",),
        rel,
        "buildLocalMaintStockPriceCountsPgSql(2)",
        "read",
        d1["market:read:9a68aee9d12597c4"].replace("${marks}", "?,?"),
        _eval_ts_return_template(rel, "buildLocalMaintStockPriceCountsPgSql", {"marks": "$1, $2"}, repo_root),
    )
    for sid, key, dom, direction, sym in (
        ("market.local_maint.ic_audit_prices", "market:read:a47a2ebf48766ce8", "market", "read", "IC_AUDIT_PRICES_PG_SQL"),
        ("market.local_maint.ic_audit_indicators", "market:read:09d28cf8aaecb2da", "market", "read", "IC_AUDIT_INDICATORS_PG_SQL"),
        ("market.local_maint.ic_audit_chips", "market:read:ae09af8b0e256d81", "market", "read", "IC_AUDIT_CHIPS_PG_SQL"),
        ("market.local_maint.drift_check_prices", "market:read:bd8a5e4b31522825", "market", "read", "DRIFT_CHECK_PRICES_PG_SQL"),
        ("market.local_maint.drift_check_indicators", "market:read:168a5030fc6f1d26", "market", "read", "DRIFT_CHECK_INDICATORS_PG_SQL"),
        ("market.local_maint.drift_check_chips", "market:read:0ab5cc7d9724535b", "market", "read", "DRIFT_CHECK_CHIPS_PG_SQL"),
        ("ops.local_maint.ticket_terminal_45d_delete", "ops:write:20db1a89a0bb6dbd", "ops", "write", "O4_TICKET_TERMINAL_45D_PG_SQL"),
        # CR r1 S3 note: `noop_items_select` (ORDER BY completed_at ASC, run_id ASC, dataset_id ASC)
        # and `noop_runs_select` (ORDER BY legacy_rowid ASC) may select a different subset on ties at
        # the same-second / LIMIT batch boundary vs D1's unspecified tie order; weekly cleanup drains
        # all remaining eligible rows on subsequent batches, so SQL is intentionally unchanged.
        ("ops.local_maint.noop_items_select", "ops:read:f7cf8eb0143cd89d", "ops", "read", "O4_NOOP_ITEMS_SELECT_PG_SQL"),
        ("ops.local_maint.noop_item_delete", "ops:write:dd020c734823eae3", "ops", "write", "O4_NOOP_ITEM_DELETE_PG_SQL"),
        ("ops.local_maint.noop_runs_select", "ops:read:e1affd32249efee3", "ops", "read", "O4_NOOP_RUNS_SELECT_PG_SQL"),
        ("ops.local_maint.noop_run_delete", "ops:write:2ea5337f9efc9562", "ops", "write", "O4_NOOP_RUN_DELETE_PG_SQL"),
        ("core.local_maint.cleanup_alert_notifications", "core:write:5bbff8212164d086", "core", "write", "CLEANUP_ALERT_NOTIFICATIONS_PG_SQL"),
        ("market.local_maint.cleanup_intraday_minute_bars", "market:write:5e90e2c4ecbd13ef", "market", "write", "CLEANUP_INTRADAY_MINUTE_BARS_PG_SQL"),
        ("ops.local_maint.ticket_terminal_400d_delete", "ops:write:b87d12df9435a0e8", "ops", "write", "O4_TICKET_TERMINAL_400D_PG_SQL"),
        ("core.local_maint.check_alerts_select", "core:read:ebcc34ad8208f783", "core", "read", "CHECK_ALERTS_SELECT_ACTIVE_PG_SQL"),
        ("core.local_maint.check_alerts_deactivate", "core:write:7208214a7c49c5b6", "core", "write", "CHECK_ALERTS_DEACTIVATE_RULE_PG_SQL"),
        ("core.local_maint.check_alerts_insert_notification", "core:write:ae657a188f8286f0", "core", "write", "CHECK_ALERTS_INSERT_NOTIFICATION_PG_SQL"),
        ("market.local_maint.shareholding_upsert", "market:write:4b811140175aa732", "market", "write", "SHAREHOLDING_UPSERT_PG_SQL"),
    ):
        add(sid, key, dom, (dom,), rel, sym, direction, d1[key], pg_c[sym])

    backup_tpl = d1["multi_domain:read:446f9727e7c5bc9c"]
    for tbl in ("paper_accounts", "paper_positions", "paper_orders"):
        add(
            f"paper.local_maint.backup_{tbl}",
            "multi_domain:read:446f9727e7c5bc9c",
            "paper",
            ("paper",),
            rel,
            f"BACKUP_D1_SNAPSHOT_PG_SQL_BY_TABLE.{tbl}",
            "read",
            backup_tpl.replace("${table}", tbl),
            pg_backup[tbl],
        )

    # =========================================================================
    # 14. worker/src/lib/marketScreener.ts (38 stmts -> 39 pairs)
    # =========================================================================
    rel = "worker/src/lib/marketScreener.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)

    # Static statements
    for sid, key, dom, direction, sym in (
        ("learning.screener.persist_redundancy_artifact", "learning:write:14c512c29e1eb537", "learning", "write", "PERSIST_STRATEGY_REDUNDANCY_ARTIFACT_PG_SQL"),
        ("ops.screener.redundancy_canonical_head", "ops:read:cc1657272895535d", "ops", "read", "STRATEGY_REDUNDANCY_CANONICAL_HEAD_PG_SQL"),
        ("learning.screener.redundancy_matrix_run", "learning:read:36c2d02b60120118", "learning", "read", "STRATEGY_REDUNDANCY_MATRIX_RUN_PG_SQL"),
        ("learning.screener.redundancy_matrix_cells", "learning:read:16b7f3c3079750e3", "learning", "read", "STRATEGY_REDUNDANCY_MATRIX_CELLS_PG_SQL"),
        ("ops.screener.previous_canonical_l15_slate", "ops:read:4b495ac64f61459d", "ops", "read", "PREVIOUS_CANONICAL_L15_SLATE_PG_SQL"),
        ("ops.screener.funnel_runs_upsert_initial", "ops:write:48b7e82f64b7be0d", "ops", "write", "SCREENER_FUNNEL_RUNS_UPSERT_PG_SQL"),
        ("ops.screener.funnel_items_insert", "ops:write:e1244a287b543bd5", "ops", "write", "SCREENER_FUNNEL_ITEMS_INSERT_PG_SQL"),
        ("ops.screener.funnel_runs_upsert_final", "ops:write:9955ea1276a7b572", "ops", "write", "SCREENER_FUNNEL_RUNS_UPSERT_PG_SQL"),
        ("ops.screener.pipeline_runs_mark_ready", "ops:write:248dbab6e820f815", "ops", "write", "SCREENER_PIPELINE_RUNS_MARK_READY_PG_SQL"),
        ("ops.screener.funnel_runs_upsert_error", "ops:write:4a53aa14ec7e834b", "ops", "write", "SCREENER_FUNNEL_RUNS_UPSERT_ERROR_PG_SQL"),
        ("ops.screener.pipeline_runs_mark_failed", "ops:write:f101c0c069a88e27", "ops", "write", "SCREENER_PIPELINE_RUNS_MARK_FAILED_PG_SQL"),
        ("core.screener.prune_seed_delete_all", "core:write:5b289f1502344b8e", "core", "write", "PRUNE_SCREENER_SEED_DELETE_ALL_PG_SQL"),
        ("core.screener.prune_seed_select_symbols", "core:read:1e76c92148192043", "core", "read", "PRUNE_SCREENER_SEED_SELECT_SYMBOLS_PG_SQL"),
        ("core.screener.prune_seed_delete_symbol", "core:write:9333453363de4ff9", "core", "write", "PRUNE_SCREENER_SEED_DELETE_SYMBOL_PG_SQL"),
        ("core.screener.sector_mapping", "core:read:3a130457a729399e", "core", "read", "SCREENER_SECTOR_MAPPING_PG_SQL"),
        ("market.screener.latest_market_breadth", "market:read:2aba785cf81a53fe", "market", "read", "SCREENER_LATEST_MARKET_BREADTH_PG_SQL"),
        ("market.screener.latest_us_sentiment", "market:read:ab2292564f11b521", "market", "read", "SCREENER_LATEST_US_SENTIMENT_PG_SQL"),
        ("core.screener.watchlist_deactivate_all", "core:write:10c73a55907c3cfb", "core", "write", "SCREENER_WATCHLIST_DEACTIVATE_ALL_PG_SQL"),
        ("core.screener.watchlist_select_active", "core:read:d352001052c301d9", "core", "read", "SCREENER_WATCHLIST_SELECT_ACTIVE_PG_SQL"),
        ("core.screener.watchlist_deactivate_symbol", "core:write:22a92141a487a37b", "core", "write", "SCREENER_WATCHLIST_DEACTIVATE_SYMBOL_PG_SQL"),
        ("core.screener.watchlist_upsert_stock", "core:write:5cba7da4ea5c7911", "core", "write", "SCREENER_WATCHLIST_UPSERT_STOCK_PG_SQL"),
        ("market.screener.store_sector_heat", "market:write:f29d04b9463603ab", "market", "write", "SCREENER_STORE_SECTOR_HEAT_PG_SQL"),
        ("market.screener.industry_mapping", "market:read:d45275d6a8894e71", "market", "read", "SCREENER_INDUSTRY_MAPPING_PG_SQL"),
        ("market.screener.market_latest_price_date", "market:read:a1703cf5306490b9", "market", "read", "SCREENER_MARKET_LATEST_PRICE_DATE_PG_SQL"),
        ("market.screener.market_sixth_price_date", "market:read:99ac549591a271b5", "market", "read", "SCREENER_MARKET_SIXTH_PRICE_DATE_PG_SQL"),
        ("market.screener.benchmark_close_pair", "market:read:5c33b435f51018df", "market", "read", "SCREENER_BENCHMARK_CLOSE_PAIR_PG_SQL"),
        ("market.screener.market_pair_returns", "market:read:bded7ac3114e5e2d", "market", "read", "SCREENER_MARKET_PAIR_RETURNS_PG_SQL"),
        ("market.screener.selection_history_insert_ignore", "market:write:de5d5d220cb9a94b", "market", "write", "SCREENER_SELECTION_HISTORY_INSERT_IGNORE_PG_SQL"),
        ("core.screener.factor_ic_recs", "core:read:a25ec307dc9c7fca", "core", "read", "SCREENER_FACTOR_IC_RECS_PG_SQL"),
    ):
        add(sid, key, dom, (dom,), rel, sym, direction, d1[key], pg_c[sym])

    # Dynamic statements in marketScreener.ts
    add(
        "market.screener.selection_history_flags_2",
        "market:read:6f159d620b0d4534",
        "market",
        ("market",),
        rel,
        "buildSelectionHistoryFlagsPgSql(2)",
        "read",
        d1["market:read:6f159d620b0d4534"].replace("${placeholders}", "?,?"),
        _eval_ts_return_template(rel, "buildSelectionHistoryFlagsPgSql", {"placeholders": "$4, $5"}, repo_root),
    )

    # REAL production fragment for matureStrategyOofReturns (Rule #5: NEVER fake 1=1!)
    compat_d1_sql, compat_binds = extract_formal_mature_compatibility_from_source("mr", repo_root)
    idx_counter = [5]

    def _next_pg_param(_m: re.Match[str]) -> str:
        val = f"${idx_counter[0]}"
        idx_counter[0] += 1
        return val

    compat_pg_sql = re.sub(r"\?", _next_pg_param, compat_d1_sql)
    add(
        "learning.screener.mature_strategy_oof_returns",
        "learning:read:1202dddd1f8a458e",
        "learning",
        ("learning",),
        rel,
        "buildMatureStrategyOofReturnsPgSql(convertFormalMatureCompatibilityToPg(real, 5))",
        "read",
        d1["learning:read:1202dddd1f8a458e"].replace("${formalMatureCompatibility.sql}", compat_d1_sql),
        _eval_ts_return_template(
            rel,
            "buildMatureStrategyOofReturnsPgSql",
            {"fragSql": compat_pg_sql, "adjSourceParam": str(5 + len(compat_binds))},
            repo_root,
        ),
    )

    d1_tax = d1["market:read:507832dffeca7073"]
    add(
        "market.screener.top_taxonomy_tags_no_asof",
        "market:read:507832dffeca7073",
        "market",
        ("market",),
        rel,
        "buildTopTaxonomyTagsForSymbolsPgSql(2, false)",
        "read",
        d1_tax.replace("${placeholders}", "?,?").replace("${finlabAsOfClause}", ""),
        _eval_ts_return_template(
            rel,
            "buildTopTaxonomyTagsForSymbolsPgSql",
            {"placeholders": "$1, $2", "finlabAsOfClause": ""},
            repo_root,
        ),
    )
    add(
        "market.screener.top_taxonomy_tags_with_asof",
        "market:read:507832dffeca7073",
        "market",
        ("market",),
        rel,
        "buildTopTaxonomyTagsForSymbolsPgSql(2, true)",
        "read",
        d1_tax.replace("${placeholders}", "?,?").replace("${finlabAsOfClause}", " AND date(as_of_date) <= date(?)"),
        _eval_ts_return_template(
            rel,
            "buildTopTaxonomyTagsForSymbolsPgSql",
            {"placeholders": "$1, $2", "finlabAsOfClause": " AND sv_compat.sqlite_date(as_of_date) <= sv_compat.sqlite_date($3)"},
            repo_root,
        ),
    )

    raw_cols = _extract_raw_fundamental_columns(repo_root)
    canon_cols_str = ", ".join(raw_cols)
    non_null_str = " OR ".join(f"{c} IS NOT NULL" for c in raw_cols)
    add(
        "market.screener.strategy_raw_fundamentals_2",
        "market:read:bd6d49ad700b8d60",
        "market",
        ("market",),
        rel,
        "buildStrategyRawFundamentalFeaturesPgSql(2)",
        "read",
        d1["market:read:bd6d49ad700b8d60"]
        .replace("${canonicalColumns}", canon_cols_str)
        .replace("${placeholders}", "?,?")
        .replace("${nonNullPredicate}", non_null_str),
        _eval_ts_return_template(
            rel,
            "buildStrategyRawFundamentalFeaturesPgSql",
            {
                "canonicalColumns": canon_cols_str,
                "placeholders": "$1, $2",
                "pAvail": "3",
                "pAsOf": "4",
                "pDaily": "5",
                "nonNullPredicate": non_null_str,
            },
            repo_root,
        ),
    )
    add(
        "market.screener.strategy_raw_revenue_monthly_2",
        "market:read:dbd96a6ac17edbaf",
        "market",
        ("market",),
        rel,
        "buildStrategyRawRevenueMonthlyPgSql(2)",
        "read",
        d1["market:read:dbd96a6ac17edbaf"].replace("${placeholders}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildStrategyRawRevenueMonthlyPgSql",
            {"placeholders": "$1, $2", "pEnd1": "3", "pEnd2": "4"},
            repo_root,
        ),
    )
    # Preserve the leading `-- Daily sector evidence...` comment verbatim AND restore the newline
    # between `-- ...` and `SELECT` so SQLite executes the query cleanly in live parity tests while
    # `canonicalize_d1_sql` still matches `worker/src/lib/marketScreener.ts` verbatim at runtime.
    d1_sf_raw = d1["market:read:f1969be691d9cb38"]
    sf_idx = d1_sf_raw.upper().index("SELECT ")
    d1_sf_sql = (
        f"{d1_sf_raw[:sf_idx].rstrip()}\n{d1_sf_raw[sf_idx:]}"
        if sf_idx > 0 and d1_sf_raw.lstrip().startswith("--")
        else d1_sf_raw
    )
    add(
        "market.screener.strategy_raw_sector_flow_2",
        "market:read:f1969be691d9cb38",
        "market",
        ("market",),
        rel,
        "buildStrategyRawSectorFlowPgSql(2)",
        "read",
        d1_sf_sql.replace("${placeholders}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildStrategyRawSectorFlowPgSql",
            {"placeholders": "$1, $2", "pDate": "3"},
            repo_root,
        ),
        preserve_d1_newline=True,
    )
    add(
        "market.screener.recent_price_days_count_2",
        "market:read:39a11f0b7a18fb21",
        "market",
        ("market",),
        rel,
        "buildScreenerRecentPriceDaysCountPgSql(2)",
        "read",
        d1["market:read:39a11f0b7a18fb21"].replace("${ph}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildScreenerRecentPriceDaysCountPgSql",
            {"ph": "$1, $2", "pEnd1": "3", "pEnd2": "4"},
            repo_root,
        ),
    )
    add(
        "core.screener.watchlist_ensure_active_2",
        "core:write:12573fdc446fe1e1",
        "core",
        ("core",),
        rel,
        "buildScreenerWatchlistEnsureActivePgSql(2)",
        "write",
        d1["core:write:12573fdc446fe1e1"].replace("${ph}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildScreenerWatchlistEnsureActivePgSql",
            {"ph": "$1, $2"},
            repo_root,
        ),
    )
    add(
        "market.screener.missing_technical_indicators_2",
        "market:read:6d7b32dc3b3e0038",
        "market",
        ("market",),
        rel,
        "buildScreenerMissingTechnicalIndicatorsPgSql(2)",
        "read",
        d1["market:read:6d7b32dc3b3e0038"].replace("${ph}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildScreenerMissingTechnicalIndicatorsPgSql",
            {"ph": "$1, $2", "pEnd1": "3", "pEnd2": "4"},
            repo_root,
        ),
    )

    # =========================================================================
    # 15. worker/src/lib/newsThemeRiskOverlay.ts (1 stmt)
    # =========================================================================
    rel = "worker/src/lib/newsThemeRiskOverlay.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    add(
        "market.news_theme_risk.external_evidence_2",
        "market:read:29ecdf103154651c",
        "market",
        ("market",),
        rel,
        "buildExternalEvidenceRiskSnapshotPgSql(2)",
        "read",
        d1["market:read:29ecdf103154651c"].replace("${symbolPredicates}", "symbols_json LIKE ? OR symbols_json LIKE ?"),
        _eval_ts_return_template(
            rel,
            "buildExternalEvidenceRiskSnapshotPgSql",
            {"symbolPredicates": "symbols_json ILIKE $7 OR symbols_json ILIKE $8"},
            repo_root,
        ),
    )

    # =========================================================================
    # 16. worker/src/lib/pitFactorFlowMap.ts (4 stmts)
    # =========================================================================
    rel = "worker/src/lib/pitFactorFlowMap.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "ops.pit_factor_flow_map.funnel_points",
        "ops:read:72ee8b030833d14d",
        "ops",
        ("ops",),
        rel,
        "PIT_FACTOR_FUNNEL_POINTS_PG_SQL",
        "read",
        d1["ops:read:72ee8b030833d14d"],
        pg_c["PIT_FACTOR_FUNNEL_POINTS_PG_SQL"],
    )
    add(
        "market.pit_factor_flow_map.taxonomy_membership_2",
        "market:read:f5015359b6bfbf16",
        "market",
        ("market",),
        rel,
        "buildPitFactorTaxonomyMembershipPgSql(2)",
        "read",
        d1["market:read:f5015359b6bfbf16"].replace(
            "${Array.from({ length: dateCount }, () => '(?)').join(',')}",
            "(?),(?)",
        ),
        _eval_ts_return_template(
            rel,
            "buildPitFactorTaxonomyMembershipPgSql",
            {
                "dateValues": "($1::text), ($2::text)",
                "pTag1": "3",
                "pTag2": "4",
                "pTag3": "5",
                "pSymJson": "6",
                "pParent1": "7",
                "pParent2": "8",
            },
            repo_root,
        ),
    )
    add(
        "learning.pit_factor_flow_map.stock_series_2",
        "learning:read:fdbabe76e926b993",
        "learning",
        ("learning",),
        rel,
        "buildPitFactorStockSeriesPgSql(2)",
        "read",
        d1["learning:read:fdbabe76e926b993"].replace("${placeholders}", "?,?"),
        _eval_ts_return_template(rel, "buildPitFactorStockSeriesPgSql", {"placeholders": "$3, $4"}, repo_root),
    )
    add(
        "core.pit_factor_flow_map.stock_names_2",
        "core:read:662b08aa1eb08b45",
        "core",
        ("core",),
        rel,
        "buildPitFactorStockNamesPgSql(2)",
        "read",
        d1["core:read:662b08aa1eb08b45"].replace("${placeholders}", "?,?"),
        _eval_ts_return_template(rel, "buildPitFactorStockNamesPgSql", {"placeholders": "$1, $2"}, repo_root),
    )

    # =========================================================================
    # 17. worker/src/lib/priceHistoryEligibility.ts (2 stmts -> 3 pairs)
    # =========================================================================
    rel = "worker/src/lib/priceHistoryEligibility.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    d1_cnt = d1["market:read:911185f076f7fc18"]
    add(
        "market.price_history_elig.count_chunk_full",
        "market:read:911185f076f7fc18",
        "market",
        ("market",),
        rel,
        "buildPrepPriceHistoryCountChunkPgSql(2, false)",
        "read",
        d1_cnt.replace("${marks}", "?,?").replace("${fromDate ? ' AND date >= ?' : ''}", ""),
        _eval_ts_return_template(
            rel,
            "buildPrepPriceHistoryCountChunkPgSql",
            {"marks": "$1, $2", "runDateParam": "$3", "fromClause": ""},
            repo_root,
        ),
    )
    add(
        "market.price_history_elig.count_chunk_window",
        "market:read:911185f076f7fc18",
        "market",
        ("market",),
        rel,
        "buildPrepPriceHistoryCountChunkPgSql(2, true)",
        "read",
        d1_cnt.replace("${marks}", "?,?").replace("${fromDate ? ' AND date >= ?' : ''}", " AND date >= ?"),
        _eval_ts_return_template(
            rel,
            "buildPrepPriceHistoryCountChunkPgSql",
            {"marks": "$1, $2", "runDateParam": "$3", "fromClause": " AND date >= $4"},
            repo_root,
        ),
    )
    add(
        "market.price_history_elig.recent_session_start",
        "market:read:c456297525ae14c3",
        "market",
        ("market",),
        rel,
        "PREP_RECENT_SESSION_START_PG_SQL",
        "read",
        d1["market:read:c456297525ae14c3"],
        pg_c["PREP_RECENT_SESSION_START_PG_SQL"],
    )

    # =========================================================================
    # 18. worker/src/lib/screenerMarketData.ts (12 stmts)
    # =========================================================================
    rel = "worker/src/lib/screenerMarketData.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    for sid, key, sym in (
        ("market.screener_mkt.canonical_chip_dates", "market:read:4e635daa5a7bc031", "SCREENER_CANONICAL_CHIP_DATES_PG_SQL"),
        ("market.screener_mkt.canonical_chip_full", "market:read:e6586e375890f9cc", "SCREENER_CANONICAL_CHIP_FULL_PG_SQL"),
        ("market.screener_mkt.canonical_chip_compat", "market:read:f95404407e06d53d", "SCREENER_CANONICAL_CHIP_COMPAT_PG_SQL"),
        ("market.screener_mkt.canonical_broker_dates", "market:read:7e502ac335fa929e", "SCREENER_CANONICAL_BROKER_DATES_PG_SQL"),
        ("market.screener_mkt.canonical_broker_rows", "market:read:e406ade0e59219ee", "SCREENER_CANONICAL_BROKER_ROWS_PG_SQL"),
        ("market.screener_mkt.price_date_page", "market:read:1cd525035a64e335", "SCREENER_PRICE_DATE_PAGE_PG_SQL"),
        ("market.screener_mkt.adjusted_gap_bars", "market:read:8efac4d32b06e3c1", "SCREENER_ADJUSTED_GAP_BARS_PG_SQL"),
        ("market.screener_mkt.legacy_chip_dates", "market:read:c64cb1301b278581", "SCREENER_LEGACY_CHIP_DATES_PG_SQL"),
        ("market.screener_mkt.legacy_chip_rows", "market:read:949044001cd687a4", "SCREENER_LEGACY_CHIP_ROWS_PG_SQL"),
    ):
        add(sid, key, "market", ("market",), rel, sym, "read", d1[key], pg_c[sym])

    add(
        "market.screener_mkt.trading_dates_recursive",
        "market:read:b7709353a05dc495",
        "market",
        ("market",),
        rel,
        "buildScreenerTradingDatesPgSql(37)",
        "read",
        d1["market:read:b7709353a05dc495"].replace("${lookbackDays}", "37"),
        _eval_ts_return_template(rel, "buildScreenerTradingDatesPgSql", {"lookbackDays": "37"}, repo_root),
    )
    add(
        "market.screener_mkt.extra_canonical_chips_2x2",
        "market:read:136e8f1aae8756b0",
        "market",
        ("market",),
        rel,
        "buildScreenerExtraCanonicalChipsPgSql(2, 2)",
        "read",
        d1["market:read:136e8f1aae8756b0"].replace("${datePlaceholders}", "?,?").replace("${symPlaceholders}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildScreenerExtraCanonicalChipsPgSql",
            {"datePlaceholders": "$1, $2", "symPlaceholders": "$3, $4"},
            repo_root,
        ),
    )
    add(
        "market.screener_mkt.extra_legacy_chips_2x2",
        "market:read:a2486b69c6a8809f",
        "market",
        ("market",),
        rel,
        "buildScreenerExtraLegacyChipsPgSql(2, 2)",
        "read",
        d1["market:read:a2486b69c6a8809f"].replace("${datePlaceholders}", "?,?").replace("${symPlaceholders}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildScreenerExtraLegacyChipsPgSql",
            {"datePlaceholders": "$1, $2", "symPlaceholders": "$3, $4"},
            repo_root,
        ),
    )

    # =========================================================================
    # 19. worker/src/lib/screenerOverlayReads.ts (2 stmts -> 3 pairs)
    # =========================================================================
    rel = "worker/src/lib/screenerOverlayReads.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_ff = extract_ts_string_map(rel, "SCREENER_FOREIGN_FLOW_PG_SQL_BY_TABLE", repo_root)
    add(
        "market.screener_overlay.news_sentiment_2",
        "market:read:c74aeb8a4a0ea73c",
        "market",
        ("market",),
        rel,
        "buildScreenerNewsSentimentPgSql(2)",
        "read",
        d1["market:read:c74aeb8a4a0ea73c"].replace("${marks}", "?,?"),
        _eval_ts_return_template(
            rel,
            "buildScreenerNewsSentimentPgSql",
            {"marks": "$1, $2", "pStart": "3", "pCutoff1": "4", "pCutoff2": "5"},
            repo_root,
        ),
    )
    d1_ff = d1["market:read:75e82cff345ddd8e"]
    for tbl in ("canonical_chip_daily", "chip_data"):
        add(
            f"market.screener_overlay.foreign_flow.{tbl}",
            "market:read:75e82cff345ddd8e",
            "market",
            ("market",),
            rel,
            f"SCREENER_FOREIGN_FLOW_PG_SQL_BY_TABLE.{tbl}",
            "read",
            d1_ff.replace("${table}", tbl),
            pg_ff[tbl],
        )

    # =========================================================================
    # 20. worker/src/lib/storageSteadyState.ts (1 stmt)
    # =========================================================================
    rel = "worker/src/lib/storageSteadyState.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.storage_steady_state.sessions",
        "market:read:97ca426e7c594dc3",
        "market",
        ("market",),
        rel,
        "STEADY_STATE_SESSIONS_PG_SQL",
        "read",
        d1["market:read:97ca426e7c594dc3"],
        pg_c["STEADY_STATE_SESSIONS_PG_SQL"],
    )

    # =========================================================================
    # 21. worker/src/lib/technicalIndicators.ts (3 stmts)
    # =========================================================================
    rel = "worker/src/lib/technicalIndicators.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    add(
        "market.tech_indicators.recent_prices_as_of",
        "market:read:98fcbfa1f8f56af8",
        "market",
        ("market",),
        rel,
        "INDICATOR_RECENT_PRICES_AS_OF_PG_SQL",
        "read",
        d1["market:read:98fcbfa1f8f56af8"],
        pg_c["INDICATOR_RECENT_PRICES_AS_OF_PG_SQL"],
    )
    add(
        "market.tech_indicators.recent_prices",
        "market:read:c95c6ec9ce4d77f7",
        "market",
        ("market",),
        rel,
        "INDICATOR_RECENT_PRICES_PG_SQL",
        "read",
        d1["market:read:c95c6ec9ce4d77f7"],
        pg_c["INDICATOR_RECENT_PRICES_PG_SQL"],
    )
    add(
        "market.tech_indicators.upsert",
        "market:write:37813ba2a6306050",
        "market",
        ("market",),
        rel,
        "INDICATOR_UPSERT_PG_SQL",
        "write",
        d1["market:write:37813ba2a6306050"],
        pg_c["INDICATOR_UPSERT_PG_SQL"],
    )

    # =========================================================================
    # 22. worker/src/monitoring/dataReadiness.ts (17 stmts -> 28 pairs)
    # =========================================================================
    rel = "worker/src/monitoring/dataReadiness.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    m_rowid = extract_ts_string_map(rel, "DATA_READINESS_ROWID_MARK_PG_SQL_BY_TABLE", repo_root)
    m_latest = extract_ts_string_map(rel, "DATA_READINESS_LATEST_DATE_PG_SQL_BY_TABLE", repo_root)
    m_cnt = extract_ts_string_map(rel, "DATA_READINESS_COUNT_ON_DATE_PG_SQL_BY_TABLE", repo_root)
    m_by_date_max = extract_ts_string_map(rel, "DATA_READINESS_LATEST_BY_DATE_MAX_PG_SQL_BY_TABLE", repo_root)
    m_by_date_stats = extract_ts_string_map(rel, "DATA_READINESS_LATEST_BY_DATE_STATS_PG_SQL_BY_TABLE", repo_root)

    for tbl in ("stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"):
        add(
            f"market.data_readiness.rowid_mark.{tbl}",
            "market:read:dfc93135ac409baa",
            "market",
            ("market",),
            rel,
            f"DATA_READINESS_ROWID_MARK_PG_SQL_BY_TABLE.{tbl}",
            "read",
            d1["market:read:dfc93135ac409baa"].replace("${table}", tbl),
            m_rowid[tbl],
        )
    for tbl in ("stock_prices", "chip_data", "technical_indicators"):
        add(
            f"market.data_readiness.latest_date.{tbl}",
            "market:read:f50e20ae85eeea33",
            "market",
            ("market",),
            rel,
            f"DATA_READINESS_LATEST_DATE_PG_SQL_BY_TABLE.{tbl}",
            "read",
            d1["market:read:f50e20ae85eeea33"].replace("${table}", tbl),
            m_latest[tbl],
        )
        add(
            f"market.data_readiness.count_on_date.{tbl}",
            "market:read:0b5c3f61a1a40582",
            "market",
            ("market",),
            rel,
            f"DATA_READINESS_COUNT_ON_DATE_PG_SQL_BY_TABLE.{tbl}",
            "read",
            d1["market:read:0b5c3f61a1a40582"].replace("${table}", tbl),
            m_cnt[tbl],
        )
    for tbl, day_sess, sym_cnt in (
        ("canonical_market_index_daily", False, 2),
        ("canonical_futures_daily", True, 2),
    ):
        sess_clause = " AND session = 'day'" if day_sess else ""
        add(
            f"market.data_readiness.latest_for_symbol.{tbl}",
            "market:read:7517d6c0df83447d",
            "market",
            ("market",),
            rel,
            f"buildDataReadinessLatestForSymbolPgSql({tbl!r}, {str(day_sess).lower()})",
            "read",
            d1["market:read:7517d6c0df83447d"].replace("${table}", tbl).replace("${session}", sess_clause),
            _eval_ts_return_template(
                rel,
                "buildDataReadinessLatestForSymbolPgSql",
                {"qualified": f"market.{tbl}", "session": sess_clause},
                repo_root,
            ),
        )
        add(
            f"market.data_readiness.count_for_symbols.{tbl}",
            "market:read:46ebdc41145d5200",
            "market",
            ("market",),
            rel,
            f"buildDataReadinessCountForSymbolsPgSql({tbl!r}, {sym_cnt}, {str(day_sess).lower()})",
            "read",
            d1["market:read:46ebdc41145d5200"]
            .replace("${table}", tbl)
            .replace("${symbols.map(() => '?').join(', ')}", "?, ?")
            .replace("${session}", sess_clause),
            _eval_ts_return_template(
                rel,
                "buildDataReadinessCountForSymbolsPgSql",
                {"qualified": f"market.{tbl}", "marks": "$1, $2", "session": sess_clause, "symbolCount + 1": "3"},
                repo_root,
            ),
        )
    # Static market summary columns fragment from source
    dr_src = (repo_root / rel).read_text(encoding="utf-8-sig")
    m_ms_cols = re.search(r"const\s+MARKET_SUMMARY_COLUMNS\s*=\s*`([\s\S]*?)`", dr_src)
    ms_cols = m_ms_cols.group(1) if m_ms_cols else ""
    for tbl, cols_frag in (
        ("canonical_market_summary_daily", ms_cols),
        ("canonical_institutional_amount_daily", ""),
    ):
        add(
            f"market.data_readiness.latest_by_date_max.{tbl}",
            "market:read:a5ebb000603cfe92",
            "market",
            ("market",),
            rel,
            f"DATA_READINESS_LATEST_BY_DATE_MAX_PG_SQL_BY_TABLE.{tbl}",
            "read",
            d1["market:read:a5ebb000603cfe92"].replace("${table}", tbl),
            m_by_date_max[tbl],
        )
        add(
            f"market.data_readiness.latest_by_date_stats.{tbl}",
            "market:read:11094bc6f3ebaa2d",
            "market",
            ("market",),
            rel,
            f"DATA_READINESS_LATEST_BY_DATE_STATS_PG_SQL_BY_TABLE.{tbl}",
            "read",
            d1["market:read:11094bc6f3ebaa2d"].replace("${columns}", cols_frag).replace("${table}", tbl),
            m_by_date_stats[tbl],
        )
    for sid, key, sym in (
        ("market.data_readiness.regime_context_latest", "market:read:d9a9ecb4c5be455e", "DATA_READINESS_REGIME_CONTEXT_LATEST_PG_SQL"),
        ("market.data_readiness.regime_context_count", "market:read:d21bc87108d7f33e", "DATA_READINESS_REGIME_CONTEXT_COUNT_PG_SQL"),
        ("market.data_readiness.listed_otc_hit", "market:read:99a56b6fac13a4d4", "DATA_READINESS_LISTED_OTC_HIT_PG_SQL"),
        ("market.data_readiness.canonical_market_prev_date_walk", "market:read:31871452d9c99cc8", "DATA_READINESS_CANONICAL_MARKET_PREV_DATE_PG_SQL"),
        ("market.data_readiness.canonical_market_max_date", "market:read:a3c77c826514b221", "DATA_READINESS_CANONICAL_MARKET_MAX_DATE_PG_SQL"),
        ("market.data_readiness.canonical_market_prev_date_overview", "market:read:d985f3179e51783a", "DATA_READINESS_CANONICAL_MARKET_PREV_DATE_PG_SQL"),
        ("market.data_readiness.market_overview_stats", "market:read:211c83f6109ccd41", "DATA_READINESS_MARKET_OVERVIEW_STATS_PG_SQL"),
        ("market.data_readiness.gdelt_recent_count", "market:read:6dd25fc63c60dbb9", "DATA_READINESS_GDELT_RECENT_COUNT_PG_SQL"),
        ("market.data_readiness.gdelt_latest_date", "market:read:bfda3b13b74951bb", "DATA_READINESS_GDELT_LATEST_DATE_PG_SQL"),
        ("market.data_readiness.gdelt_quality", "market:read:4436b478a81a0e2b", "DATA_READINESS_GDELT_QUALITY_PG_SQL"),
    ):
        add(sid, key, "market", ("market",), rel, sym, "read", d1[key], pg_c[sym])

    # =========================================================================
    # 23. worker/src/routes/dashboardReadRoutes.ts (5 pending; 4 P0-verified)
    # =========================================================================
    rel = "worker/src/routes/dashboardReadRoutes.ts"
    d1 = _extract_file_d1_by_key(rel, repo_root)
    pg_c = extract_ts_pg_constants(rel, repo_root)
    for sid, key, dom, sym in (
        ("core.dashboard.stock_identity", "core:read:883e7a261ca44676", "core", "DASHBOARD_STOCK_IDENTITY_PG_SQL"),
        ("market.dashboard.stock_prices", "market:read:812ecc48fcb28746", "market", "DASHBOARD_STOCK_PRICES_PG_SQL"),
        ("paper.dashboard.paper_preview_events", "paper:read:60d14f11bab9ea1e", "paper", "DASHBOARD_PAPER_PREVIEW_EVENTS_PG_SQL"),
        ("market.dashboard.sector_flow_by_sector", "market:read:4b4a5bf18acd490e", "market", "DASHBOARD_SECTOR_FLOW_BY_SECTOR_PG_SQL"),
        ("paper.dashboard.decision_logs_by_date", "paper:read:f6e417a9246a454c", "paper", "DASHBOARD_DECISION_LOGS_BY_DATE_PG_SQL"),
    ):
        add(sid, key, dom, (dom,), rel, sym, "read", d1[key], pg_c[sym])

    return pairs
