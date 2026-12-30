#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b3`): Single-source, stdlib-only loader
for ALL 167 pending inventory SQL statements (+ secondary dynamic variants + 29 standalone
PG lock SQLs) across the 27 Batch `954-b3` production files (14 Controller Python + 13 Worker TS).

Zero copy-pasted SQL in tests, zero unhashed hand-copied fragments, zero third-party
runtime dependencies:
  1. Live D1 SQL is extracted directly from production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json` (excluding `strategyPortfolioMetrics.ts`'s
     already-migrated P0 `research:read:397ebbadc5809ba2`).
  2. Every dynamic D1/PG SQL fragment (`_WEEKLY_IC_FORECAST_PATHS`, `_weekly_ic_column`,
     `RUN_COLUMNS`, `TABLE`, `MATRIX_RUN_SUMMARY_SELECT`, `matrixRunSummaryUsable`,
     `matrixRunSummaryUsableInline`, `PREDICTION_COLD_STATS_COLUMNS`, `S12_REWARD_HOT_SQL`,
     `S12_REPLAY_COLD_INTEGRITY_SQL`, `SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY`,
     `validatedAttempt` subqueries, etc.) is extracted directly from production source / AST.
  3. Live PG-native SQL is extracted directly from each production file's exported
     `*_PG_SQL` constants and pure `build*PgSql` / `build_*_pg_sql` builders.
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


B3_PY_FILES: tuple[str, ...] = (
    "ml-controller/routers/model_pool.py",
    "ml-controller/routers/opb_arm_prior.py",
    "ml-controller/services/allocator_ev_fusion_artifact_builder.py",
    "ml-controller/services/ga_production_shadow_service.py",
    "ml-controller/services/l4_oof_lifecycle.py",
    "ml-controller/services/l4_opb_replay_dispatch.py",
    "ml-controller/services/market_structure_validation.py",
    "ml-controller/services/oof_retention_policy.py",
    "ml-controller/services/paired_nav_ev_selection.py",
    "ml-controller/services/paired_nav_l3_daily.py",
    "ml-controller/services/paired_nav_orphan_archive.py",
    "ml-controller/services/pit_daily_sources.py",
    "ml-controller/services/s12_trade_ev_bootstrap.py",
    "ml-controller/services/state_space_overlay_attribution.py",
)

# All 27 files in batches.json["954-b3"] verified `identity=reuse` via release.py classify.
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = ()

B3_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/cadenceReadiness.ts",
    "worker/src/lib/entryModelReplay.ts",
    "worker/src/lib/eveningChainEvidenceClosure.ts",
    "worker/src/lib/historicalEvidenceExclusions.ts",
    "worker/src/lib/pairedNavJournalFrontier.ts",
    "worker/src/lib/pairedNavPromotionEvidence.ts",
    "worker/src/lib/pairedNavReadModel.ts",
    "worker/src/lib/retentionPredictionColdStats.ts",
    "worker/src/lib/s12ReplayRewardHistory.ts",
    "worker/src/lib/selectionReferenceEvidence.ts",
    "worker/src/lib/signalStrengthBuckets.ts",
    "worker/src/lib/strategyEvidenceReleasedPendingRecovery.ts",
    "worker/src/lib/strategyNeutralRelabel.ts",
    "worker/src/lib/strategyPortfolioMetrics.ts",
)

B3_ALL_FILES: tuple[str, ...] = B3_PY_FILES + B3_TS_FILES

# Already migrated & verified in P0 (`research` pilot); excluded from 954-b3's pending set.
B3_PRE_MIGRATED_P0_KEYS: frozenset[str] = frozenset(
    {
        "research:read:397ebbadc5809ba2",  # worker/src/lib/strategyPortfolioMetrics.ts::loadStrategyPortfolioMetricOverrides
    }
)

# All 167 pending 954-b3 statements execute 1:1 on both real SQLite and PG16.
DESIGN_CHANGE_REQUIRED_STATEMENTS: dict[str, dict[str, str]] = {}

# F1 ratchet: ANY non-domain SQL in 954-b3 files must be explicitly allowlisted here.
B3_NON_DOMAIN_ALLOWLIST: tuple[dict[str, str], ...] = ()

# F6: Explicit registry of runtime DDL / PRAGMA schema-ensure functions in 954-b3 and their
# PG16-native schema-verification counterparts (skip runtime DDL on PG; domain DDL owns schema).
B3_RUNTIME_DDL_AND_PRAGMA_STATEMENTS: dict[str, dict[str, str]] = {
    "worker/src/lib/entryModelReplay.ts::ensureEntryModelReplayReportTable": {
        "d1_mechanism": "runtime CREATE TABLE IF NOT EXISTS entry_model_replay_reports + 2 CREATE INDEX IF NOT EXISTS",
        "pg_counterpart": "ensureEntryModelReplayReportTablePg (pg_catalog.pg_class + pg_namespace check for all 3 objects; zero runtime DDL)",
        "pg_sql_symbols": "ENTRY_MODEL_REPLAY_VERIFY_PG_SCHEMA_SQL",
    },
}


@dataclass(frozen=True)
class B3DualSql:
    statement_key: str
    domain: str
    file: str
    function: str
    symbol: str
    direction: str  # "read" | "write"
    d1_sql: str
    pg_sql: str
    dynamic: bool = False
    is_guard_abort: bool = False


# ---------------------------------------------------------------------------
# 1. Exact D1 SQL extractor aligned 1:1 with inventory_all_sql.py
# ---------------------------------------------------------------------------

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


def audit_b3_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    """Verify 0 unclassified SQL and 100% allowlisted non-domain SQL across all 27 954-b3 files."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    errors: list[str] = []
    for rel in B3_ALL_FILES:
        _, non_dom, unclass = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for item in unclass:
            errors.append(f"unclassified_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
        for item in non_dom:
            matched = any(
                e["file"] == item["file"] and e["sql_contains"] in item["sql"] and e.get("rationale", "").strip()
                for e in B3_NON_DOMAIN_ALLOWLIST
            )
            if not matched:
                errors.append(f"unallowlisted_non_domain_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
    return errors


# ---------------------------------------------------------------------------
# 2. Pure Python AST extractor for PG SQL constants & builders (zero 3p deps)
# ---------------------------------------------------------------------------

def _eval_py_expr(node: ast.AST, env: dict[str, Any]) -> Any:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name) and node.id in env:
        return env[node.id]
    if isinstance(node, ast.JoinedStr):
        parts: list[str] = []
        for v in node.values:
            if isinstance(v, ast.Constant):
                parts.append(str(v.value))
            elif isinstance(v, ast.FormattedValue):
                parts.append(str(_eval_py_expr(v.value, env)))
            else:
                raise ValueError(f"Unsupported f-string node: {ast.dump(v)}")
        return "".join(parts)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _eval_py_expr(node.left, env) + _eval_py_expr(node.right, env)
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "strip"
        and not node.args
    ):
        return str(_eval_py_expr(node.func.value, env)).strip()
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "join"
        and len(node.args) == 1
    ):
        sep = str(_eval_py_expr(node.func.value, env))
        items = _eval_py_expr(node.args[0], env)
        return sep.join(str(x) for x in items)
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "frozenset"
        and len(node.args) == 1
    ):
        return frozenset(_eval_py_expr(node.args[0], env))
    if isinstance(node, ast.Set):
        return {_eval_py_expr(elt, env) for elt in node.elts}
    if isinstance(node, ast.Tuple):
        return tuple(_eval_py_expr(elt, env) for elt in node.elts)
    if isinstance(node, ast.List):
        return [_eval_py_expr(elt, env) for elt in node.elts]
    if isinstance(node, (ast.GeneratorExp, ast.ListComp)):
        expr_mod = ast.Expression(body=node)
        ast.fix_missing_locations(expr_mod)
        safe_globals: dict[str, Any] = {
            "__builtins__": {"range": range, "len": len, "enumerate": enumerate, "str": str, "tuple": tuple, "list": list},
            **env,
        }
        return eval(compile(expr_mod, "<ast>", "eval"), safe_globals, {})
    raise ValueError(f"Cannot AST-eval node: {ast.dump(node)}")


def _extract_py_pg_exports(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Extract all `*_PG_SQL` constants, helper constants, and `build_*_pg_sql` pure functions
    from a Python production module using stdlib `ast` only (works without fastapi/ijson/pandas).
    """
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    env: dict[str, Any] = {}
    helper_names = {
        "TABLE",
        "SCHEMA",
        "RUN_COLUMNS",
        "_WEEKLY_IC_FORECAST_PATHS",
        "_WEEKLY_IC_TARGET_COLUMNS",
    }

    def _want_const(name: str) -> bool:
        return (
            name.endswith("_PG_SQL")
            or name.endswith("_PG")
            or "_PG_" in name
            or name.startswith("_PG_")
            or name in helper_names
        )

    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if _want_const(name):
                try:
                    env[name] = _eval_py_expr(node.value, env)
                except ValueError:
                    pass
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            name = node.target.id
            if _want_const(name):
                try:
                    env[name] = _eval_py_expr(node.value, env)
                except ValueError:
                    pass
        elif isinstance(node, ast.FunctionDef) and (
            (node.name.startswith("build_") and node.name.endswith("_pg_sql"))
            or node.name in ("_weekly_ic_column", "_pg_weekly_ic_column")
        ):
            fn_mod = ast.Module(body=[node], type_ignores=[])
            ast.fix_missing_locations(fn_mod)
            exec_ns: dict[str, Any] = dict(env)
            exec(compile(fn_mod, rel_path, "exec"), exec_ns)
            env[node.name] = exec_ns[node.name]
    return env


# ---------------------------------------------------------------------------
# 3. Pure stdlib TypeScript constant & builder extractor
# ---------------------------------------------------------------------------

def _scan_ts_string_literal(src: str, pos: int) -> tuple[str, int]:
    """Scan a TS string literal (`...`, '...', or "...") starting at `pos`."""
    q = src[pos]
    assert q in ("`", "'", '"')
    i = pos + 1
    n = len(src)
    buf: list[str] = []
    depth_stack: list[int] = []
    while i < n:
        ch = src[i]
        if q == "`" and depth_stack:
            if ch == "{":
                depth_stack[-1] += 1
                buf.append(ch)
                i += 1
                continue
            if ch == "}":
                depth_stack[-1] -= 1
                buf.append(ch)
                i += 1
                if depth_stack[-1] == 0:
                    depth_stack.pop()
                continue
            if ch in ("'", '"', "`"):
                sub_q = ch
                buf.append(ch)
                i += 1
                while i < n:
                    sc = src[i]
                    buf.append(sc)
                    if sc == "\\" and i + 1 < n:
                        i += 1
                        buf.append(src[i])
                    elif sc == sub_q:
                        i += 1
                        break
                    i += 1
                continue
            buf.append(ch)
            i += 1
            continue
        if ch == "\\" and i + 1 < n:
            nxt = src[i + 1]
            if q == "`":
                if nxt in ("`", "$", "\\"):
                    buf.append(nxt)
                elif nxt == "n":
                    buf.append("\n")
                else:
                    buf.append("\\" + nxt)
            else:
                if nxt == "n":
                    buf.append("\n")
                elif nxt == "t":
                    buf.append("\t")
                elif nxt in ("'", '"', "\\"):
                    buf.append(nxt)
                else:
                    buf.append("\\" + nxt)
            i += 2
            continue
        if q == "`" and ch == "$" and i + 1 < n and src[i + 1] == "{":
            buf.append("${")
            depth_stack.append(1)
            i += 2
            continue
        if ch == q:
            return "".join(buf), i + 1
        buf.append(ch)
        i += 1
    raise ValueError(f"Unterminated TS string literal at offset {pos}")


def _resolve_ts_template(text: str, env: dict[str, str]) -> str:
    def repl(match: re.Match[str]) -> str:
        expr = match.group(1).strip()
        if expr in env:
            return env[expr]
        return match.group(0)

    prev = None
    cur = text
    for _ in range(8):
        if cur == prev:
            break
        prev = cur
        cur = re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", repl, cur)
    return cur


def _extract_ts_const_strings(src: str, initial_env: dict[str, str] | None = None) -> dict[str, str]:
    consts: dict[str, str] = dict(initial_env or {})
    decl_re = re.compile(
        r"(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)(?:\s*:\s*[^=\n]+)?\s*=\s*",
    )
    for m in decl_re.finditer(src):
        name = m.group(1)
        pos = m.end()
        while pos < len(src) and src[pos] in " \t\r\n":
            pos += 1
        if pos >= len(src) or src[pos] not in ("`", "'", '"'):
            continue
        parts: list[str] = []
        end = pos
        while True:
            lit, end = _scan_ts_string_literal(src, end)
            parts.append(lit)
            rest = src[end:]
            m_trim = re.match(r"\s*\.trim\(\)", rest)
            if m_trim:
                parts[-1] = parts[-1].strip()
                end += m_trim.end()
                rest = src[end:]
            m_plus = re.match(r"\s*\+\s*(?=[`'\"])", rest)
            if m_plus:
                end += m_plus.end()
                continue
            break
        consts[name] = "".join(parts)

    alias_re = re.compile(
        r"(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:;|$)",
        re.M,
    )
    for _ in range(3):
        for m in alias_re.finditer(src):
            lhs, rhs = m.group(1), m.group(2)
            if rhs in consts and lhs not in consts:
                consts[lhs] = consts[rhs]

    for _ in range(4):
        for name in list(consts.keys()):
            consts[name] = _resolve_ts_template(consts[name], consts)

    return consts


def _extract_ts_function_body(src: str, fn_name: str) -> str:
    m = re.search(rf"(?:export\s+)?(?:async\s+)?function\s+{re.escape(fn_name)}\s*\(", src)
    if not m:
        raise ValueError(f"Could not find TS function {fn_name}")
    i = m.end()
    paren_depth = 1
    while i < len(src) and paren_depth > 0:
        if src[i] == "(":
            paren_depth += 1
        elif src[i] == ")":
            paren_depth -= 1
        i += 1
    brace_start = src.find("{", i)
    between = src[i:brace_start]
    if ":" in between and "{" not in between:
        j = brace_start + 1
        d = 1
        while j < len(src) and d > 0:
            if src[j] == "{":
                d += 1
            elif src[j] == "}":
                d -= 1
            j += 1
        k = j
        while k < len(src) and src[k] in " \t\r\n":
            k += 1
        if k < len(src) and src[k] == "{":
            brace_start = k
    i = brace_start + 1
    depth = 1
    n = len(src)
    while i < n and depth > 0:
        ch = src[i]
        if ch in ("`", "'", '"'):
            _, i = _scan_ts_string_literal(src, i)
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            nl = src.find("\n", i)
            i = n if nl == -1 else nl + 1
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "*":
            end = src.find("*/", i + 2)
            i = n if end == -1 else end + 2
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return src[brace_start + 1 : i]
        i += 1
    raise ValueError(f"Unterminated TS function body for {fn_name}")


def _extract_ts_iife_body(src: str, const_name: str) -> str:
    m = re.search(rf"(?:export\s+)?const\s+{re.escape(const_name)}\s*=\s*\(\(\)\s*=>\s*\{{", src)
    if not m:
        raise ValueError(f"Could not find TS IIFE {const_name}")
    i = m.end()
    depth = 1
    n = len(src)
    while i < n and depth > 0:
        ch = src[i]
        if ch in ("`", "'", '"'):
            _, i = _scan_ts_string_literal(src, i)
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            nl = src.find("\n", i)
            i = n if nl == -1 else nl + 1
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "*":
            end = src.find("*/", i + 2)
            i = n if end == -1 else end + 2
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return src[m.end() : i]
        i += 1
    raise ValueError(f"Unterminated TS IIFE {const_name}")


def _extract_last_return_template(fn_body: str) -> str:
    last_val: str | None = None
    for m in re.finditer(r"\breturn\s*(?=`)", fn_body):
        pos = m.end()
        lit, end = _scan_ts_string_literal(fn_body, pos)
        if re.match(r"\s*\.trim\(\)", fn_body[end:]):
            lit = lit.strip()
        last_val = lit
    if last_val is None:
        raise ValueError("Could not locate return template literal in TS function body")
    return last_val


def _extract_prediction_cold_stats_columns(src: str) -> list[tuple[str, str, str]]:
    """Extract `PREDICTION_COLD_STATS_COLUMNS` directly from `retentionPredictionColdStats.ts`."""
    consts = _extract_ts_const_strings(src)
    m = re.search(r"export\s+const\s+PREDICTION_COLD_STATS_COLUMNS[^=]*=\s*\[([\s\S]*?)\]\s*(?:\n\n|\nfunction\b)", src)
    if not m:
        raise ValueError("Could not extract PREDICTION_COLD_STATS_COLUMNS")
    body = m.group(1)
    cols: list[tuple[str, str, str]] = []
    i = 0
    n = len(body)
    while i < n:
        if body[i] == "[":
            # Scan 3 string literals inside [...]
            pos = i + 1
            lits: list[str] = []
            while pos < n and len(lits) < 3:
                if body[pos] in ("'", '"', "`"):
                    val, pos = _scan_ts_string_literal(body, pos)
                    lits.append(_resolve_ts_template(val, consts))
                else:
                    pos += 1
            if len(lits) == 3:
                cols.append((lits[0], lits[1], lits[2]))
            end_br = body.find("]", pos)
            i = (end_br + 1) if end_br != -1 else n
        else:
            i += 1
    if not cols:
        raise ValueError("Parsed 0 columns from PREDICTION_COLD_STATS_COLUMNS")
    return cols


_REAL_TS_RUNTIME_CACHE: dict[tuple[str, str, str], dict[str, str]] = {}


def _find_tsx_bin(repo_root: Path) -> str | None:
    if os.environ.get("CLOUDSQL_B3_DISABLE_TSX") == "1":
        return None
    for cand in (
        repo_root / "worker/node_modules/.bin/tsx",
        REPO_ROOT / "worker/node_modules/.bin/tsx",
    ):
        if cand.exists():
            return str(cand)
    return shutil.which("tsx")


def _load_real_ts_dynamic_sql_via_tsx(repo_root: Path) -> dict[str, str] | None:
    """Execute the REAL production TS modules via `tsx` so F2 dynamic SQLs
    (`predictionColdStatsStatement`, `PREDICTION_COLD_STATS_UPSERT_PG_SQL`,
    `buildStrategyFormalMatureCompatibilitySql`, `buildStrategyFormalMatureCompatibilityPgSql`,
    `buildStrategyRedundancyBackfillDatesSql`, `buildStrategyRedundancyBackfillDatesPgSql`)
    come directly from live TS execution — ZERO Python re-implementation.
    """
    tsx_bin = _find_tsx_bin(repo_root)
    if not tsx_bin:
        return None
    rpcs_path = (repo_root / "worker/src/lib/retentionPredictionColdStats.ts").resolve()
    sre_path = (repo_root / "worker/src/lib/selectionReferenceEvidence.ts").resolve()
    if not rpcs_path.exists() or not sre_path.exists():
        return None
    cache_key = (
        str(repo_root.resolve()),
        hashlib.sha256(rpcs_path.read_bytes()).hexdigest(),
        hashlib.sha256(sre_path.read_bytes()).hexdigest(),
    )
    cached = _REAL_TS_RUNTIME_CACHE.get(cache_key)
    if cached is not None:
        return cached
    script = f"""
import {{ PREDICTION_COLD_STATS_UPSERT_PG_SQL, predictionColdStatsStatement }} from {json.dumps(rpcs_path.as_uri())};
import {{
  buildStrategyFormalMatureCompatibilitySql,
  buildStrategyFormalMatureCompatibilityPgSql,
  buildStrategyRedundancyBackfillDatesSql,
  buildStrategyRedundancyBackfillDatesPgSql,
}} from {json.dumps(sre_path.as_uri())};

let capturedColdD1 = '';
const mockDb = {{
  prepare(sql: string) {{
    capturedColdD1 = sql;
    return {{ bind() {{ return {{}}; }} }};
  }},
}} as any;
predictionColdStatsStatement(mockDb, [{{ __cursor_key: 1 }}]);
const compatD1 = buildStrategyFormalMatureCompatibilitySql('mr');
const compatPg = buildStrategyFormalMatureCompatibilityPgSql('mr', 4);
process.stdout.write(JSON.stringify({{
  cold_stats_d1_sql: capturedColdD1.trim(),
  cold_stats_pg_sql: PREDICTION_COLD_STATS_UPSERT_PG_SQL.trim(),
  formal_mature_compat_d1: compatD1.sql.trim(),
  formal_mature_compat_pg: compatPg.sql.trim(),
  redundancy_backfill_d1_sql: buildStrategyRedundancyBackfillDatesSql(compatD1).trim(),
  redundancy_backfill_pg_sql: buildStrategyRedundancyBackfillDatesPgSql(compatPg).trim(),
}}));
"""
    proc = subprocess.run(
        [tsx_bin, "-e", script],
        cwd=str(repo_root),
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"tsx real-TS extraction failed (exit {proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    result = json.loads(proc.stdout)
    _REAL_TS_RUNTIME_CACHE[cache_key] = result
    return result


def _extract_cold_stats_merge_from_ts_source(rpcs_src: str, rpcs_cols: list[tuple[str, str, str]]) -> tuple[str, str]:
    """Pure-Python source-derived fallback (ONLY when `tsx` is absent in controller-only CI).
    Extracts the ACTUAL template literals from `merge()` and `mergePg()` in
    `retentionPredictionColdStats.ts` so mutating `GREATEST`/`LEAST` or merge expressions in
    TS source IMMEDIATELY changes the extracted SQL.
    """
    d1_body = _extract_ts_function_body(rpcs_src, "merge")
    pg_body = _extract_ts_function_body(rpcs_src, "mergePg")

    def _scan_backticks(body: str) -> list[str]:
        out: list[str] = []
        i = 0
        while i < len(body):
            if body[i] == "`":
                lit, i = _scan_ts_string_literal(body, i)
                out.append(lit)
            else:
                i += 1
        return out

    d1_lits = _scan_backticks(d1_body)
    pg_lits = _scan_backticks(pg_body)
    if len(d1_lits) < 4 or len(pg_lits) < 6:
        raise ValueError(f"Unexpected template literal structure in merge/mergePg: d1={len(d1_lits)} pg={len(pg_lits)}")

    # d1_lits: [count_tmpl, sum_both_tmpl, minmax_both_tmpl, case_tmpl]
    d1_count_t, d1_sum_t, d1_minmax_t, d1_case_t = d1_lits[0], d1_lits[1], d1_lits[2], d1_lits[3]
    # pg_lits: [col_tmpl, count_tmpl, sum_both_tmpl, max_both_tmpl, min_both_tmpl, case_tmpl]
    pg_col_t, pg_count_t, pg_sum_t, pg_max_t, pg_min_t, pg_case_t = (
        pg_lits[0],
        pg_lits[1],
        pg_lits[2],
        pg_lits[3],
        pg_lits[4],
        pg_lits[5],
    )

    d1_rows: list[str] = []
    pg_rows: list[str] = []
    for name, kind, _ in rpcs_cols:
        if kind == "count":
            d1_rows.append(d1_count_t.replace("${name}", name))
        else:
            both_d1 = (d1_sum_t if kind == "sum" else d1_minmax_t).replace("${name}", name).replace("${kind}", kind)
            d1_rows.append(d1_case_t.replace("${name}", name).replace("${both}", both_d1))

        col = pg_col_t.replace("${name}", name)
        if kind == "count":
            pg_rows.append(pg_count_t.replace("${name}", name).replace("${col}", col))
        else:
            if kind == "sum":
                both_pg = pg_sum_t.replace("${name}", name).replace("${col}", col)
            elif kind == "max":
                both_pg = pg_max_t.replace("${name}", name).replace("${col}", col)
            else:
                both_pg = pg_min_t.replace("${name}", name).replace("${col}", col)
            pg_rows.append(pg_case_t.replace("${name}", name).replace("${col}", col).replace("${both}", both_pg))

    return ",\n      ".join(d1_rows), ",\n  ".join(pg_rows)


def _extract_formal_mature_compat_from_ts_source(sre_src: str) -> tuple[str, str, list[int]]:
    """Pure-Python source-derived fallback (ONLY when `tsx` is absent in controller-only CI).
    Extracts the ACTUAL clause templates verbatim from `buildStrategyFormalMatureCompatibilitySql`
    and `buildStrategyFormalMatureCompatibilityPgSql` in `selectionReferenceEvidence.ts`.
    """
    m_compat = re.search(
        r"export\s+const\s+SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY\s*=\s*\[([\s\S]*?)\]\s*as\s+const",
        sre_src,
    )
    if not m_compat:
        raise ValueError("Could not extract SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY")
    pair_counts: list[int] = []
    for entry_m in re.finditer(r"\{([\s\S]*?)\}", m_compat.group(1)):
        m_lv = re.search(r"labelerVersions\s*:\s*\[([\s\S]*?)\]", entry_m.group(1))
        if not m_lv:
            continue
        lv_tokens = [t.strip() for t in m_lv.group(1).split(",") if t.strip()]
        pair_counts.append(len(lv_tokens))
    if not pair_counts:
        raise ValueError("Parsed 0 pairs in SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY")

    def _find_clause_tmpl(fn_name: str) -> str:
        body = _extract_ts_function_body(sre_src, fn_name)
        i = 0
        while i < len(body):
            if body[i] == "`":
                lit, i = _scan_ts_string_literal(body, i)
                if "reference_contract_version" in lit:
                    return lit
            else:
                i += 1
        raise ValueError(f"Could not locate reference_contract_version template in {fn_name}")

    d1_tmpl = _find_clause_tmpl("buildStrategyFormalMatureCompatibilitySql")
    pg_tmpl = _find_clause_tmpl("buildStrategyFormalMatureCompatibilityPgSql")

    d1_clauses: list[str] = []
    pg_clauses: list[str] = []
    pg_idx = 4
    for lv_n in pair_counts:
        d1_lv = ", ".join("?" for _ in range(lv_n))
        d1_clauses.append(
            d1_tmpl.replace("${tableAlias}", "mr").replace("${entry.labelerVersions.map(() => '?').join(', ')}", d1_lv)
        )
        p_rc = f"${pg_idx}"
        pg_idx += 1
        p_lvs = ", ".join(f"${pg_idx + j}" for j in range(lv_n))
        pg_idx += lv_n
        pg_clauses.append(
            pg_tmpl.replace("${tableAlias}", "mr")
            .replace("${pContract}", p_rc)
            .replace("${pLabelers.join(', ')}", p_lvs)
        )
    return "(" + " OR ".join(d1_clauses) + ")", "(" + " OR ".join(pg_clauses) + ")", pair_counts


# ---------------------------------------------------------------------------
# 4. Production source fragment extractor (zero hand-copied fragments)
# ---------------------------------------------------------------------------

def extract_b3_source_fragments(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Extract every dynamic SQL fragment directly from production source / runtime TS / AST."""
    frags: dict[str, Any] = {}
    ts_runtime = _load_real_ts_dynamic_sql_via_tsx(repo_root)
    if ts_runtime is not None:
        frags["ts_runtime"] = ts_runtime

    # 4a. strategyLabelMatrixRunSummary.ts
    ms_src = (repo_root / "worker/src/lib/strategyLabelMatrixRunSummary.ts").read_text(encoding="utf-8-sig")
    ms_consts = _extract_ts_const_strings(ms_src)
    route_src = (repo_root / "worker/src/lib/strategySpec.ts").read_text(encoding="utf-8-sig")
    spec_consts = _extract_ts_const_strings(route_src)
    aff_src = (repo_root / "worker/src/lib/strategyAffinity.ts").read_text(encoding="utf-8-sig") if (repo_root / "worker/src/lib/strategyAffinity.ts").exists() else ""
    aff_consts = _extract_ts_const_strings(aff_src) if aff_src else {}
    # Extract STRATEGY_ROUTE_AFFINITY_VERSION from strategyRouter.ts or eveningChainEvidenceClosure imports
    ec_src = (repo_root / "worker/src/lib/eveningChainEvidenceClosure.ts").read_text(encoding="utf-8-sig")
    m_aff_imp = re.search(r"import\s+\{[^}]*STRATEGY_ROUTE_AFFINITY_VERSION[^}]*\}\s+from\s+'([^']+)'", ec_src)
    route_aff_ver = ms_consts["MATRIX_RUN_SUMMARY_CHALLENGER_VERSION"]
    if m_aff_imp:
        imp_rel = m_aff_imp.group(1)
        imp_path = (repo_root / "worker/src/lib" / f"{imp_rel}.ts").resolve()
        if imp_path.exists():
            imp_consts = _extract_ts_const_strings(imp_path.read_text(encoding="utf-8-sig"))
            route_aff_ver = imp_consts.get("STRATEGY_ROUTE_AFFINITY_VERSION", route_aff_ver)
    summary_schema = ms_consts["MATRIX_RUN_SUMMARY_SCHEMA"]
    summary_version = f"{summary_schema}|{route_aff_ver}"
    # Extract matrixRunSummaryUsable body directly from source
    usable_body = _extract_ts_function_body(ms_src, "matrixRunSummaryUsable")
    usable_lits: list[str] = []
    pos = 0
    while pos < len(usable_body):
        if usable_body[pos] == "`":
            lit, pos = _scan_ts_string_literal(usable_body, pos)
            usable_lits.append(lit)
        else:
            pos += 1
    usable_tmpl = "".join(usable_lits)
    frags["matrix_run_summary.select"] = ms_consts["MATRIX_RUN_SUMMARY_SELECT"]
    frags["matrix_run_summary.usable_mr"] = usable_tmpl.replace("${alias}", "mr")
    frags["matrix_run_summary.usable_inline_mr"] = frags["matrix_run_summary.usable_mr"].replace("?", f"'{summary_version}'")
    frags["matrix_run_summary.version"] = summary_version

    # 4b. model_pool.py
    mp_env = _extract_py_pg_exports("ml-controller/routers/model_pool.py", repo_root)
    frags["model_pool.weekly_ic_forecast_paths"] = mp_env["_WEEKLY_IC_FORECAST_PATHS"]
    frags["model_pool.weekly_ic_target_columns"] = mp_env["_WEEKLY_IC_TARGET_COLUMNS"]
    frags["model_pool.weekly_ic_column_fn"] = mp_env["_weekly_ic_column"]
    frags["model_pool.d1_forecast_columns"] = ",\n                   ".join(
        mp_env["_weekly_ic_column"](
            f"CASE WHEN json_valid(forecast_data) THEN json_extract(forecast_data, '{path}') END",
            alias,
        )
        for alias, path in mp_env["_WEEKLY_IC_FORECAST_PATHS"]
    )
    frags["model_pool.d1_schema_col"] = mp_env["_weekly_ic_column"](
        "verification_label_schema_version", "verification_label_schema_version"
    )

    # 4c. l4_oof_lifecycle.py columns tuple
    oof_src = (repo_root / "ml-controller/services/l4_oof_lifecycle.py").read_text(encoding="utf-8-sig")
    oof_tree = ast.parse(oof_src)
    oof_cols: tuple[str, ...] = ()
    for node in ast.walk(oof_tree):
        if (
            isinstance(node, ast.Assign)
            and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id == "columns"
            and isinstance(node.value, ast.Tuple)
        ):
            vals = tuple(elt.value for elt in node.value.elts if isinstance(elt, ast.Constant) and isinstance(elt.value, str))
            if "cohort_id" in vals and "fold_id" in vals:
                oof_cols = vals
                break
    if not oof_cols:
        raise ValueError("Could not extract fold artifact columns from l4_oof_lifecycle.py")
    frags["l4_oof_lifecycle.fold_columns"] = oof_cols

    # 4d. l4_opb_replay_dispatch.py RUN_COLUMNS
    opb_env = _extract_py_pg_exports("ml-controller/services/l4_opb_replay_dispatch.py", repo_root)
    frags["l4_opb_replay.run_columns"] = opb_env["RUN_COLUMNS"]

    # 4e. paired_nav_orphan_archive.py TABLE and insert columns
    pnoa_src = (repo_root / "ml-controller/services/paired_nav_orphan_archive.py").read_text(encoding="utf-8-sig")
    pnoa_env = _extract_py_pg_exports("ml-controller/services/paired_nav_orphan_archive.py", repo_root)
    frags["paired_nav_orphan.table"] = pnoa_env["TABLE"]
    # Extract insert row keys from `archive_orphan` dict literal
    m_row = re.search(r"row\s*=\s*\{([\s\S]*?)\}", pnoa_src)
    if not m_row:
        raise ValueError("Could not extract archive_orphan row dict from paired_nav_orphan_archive.py")
    pnoa_cols = tuple(re.findall(r"'([a-z_][a-z0-9_]*)'\s*:", m_row.group(1)))
    frags["paired_nav_orphan.insert_columns"] = pnoa_cols

    # 4f. retentionPredictionColdStats.ts — loaded directly from real TS runtime via `tsx`
    #     (with source-derived template fallback ONLY when `tsx` is absent in pure-Python CI).
    rpcs_src = (repo_root / "worker/src/lib/retentionPredictionColdStats.ts").read_text(encoding="utf-8-sig")
    rpcs_cols = _extract_prediction_cold_stats_columns(rpcs_src)
    frags["retention_cold_stats.columns"] = rpcs_cols
    frags["retention_cold_stats.names"] = [c[0] for c in rpcs_cols]
    frags["retention_cold_stats.select_exprs"] = [c[2] for c in rpcs_cols]
    d1_merge_src, pg_merge_src = _extract_cold_stats_merge_from_ts_source(rpcs_src, rpcs_cols)
    frags["retention_cold_stats.d1_merge"] = d1_merge_src
    frags["retention_cold_stats.pg_merge"] = pg_merge_src
    if ts_runtime is not None:
        frags["retention_cold_stats.real_d1_sql"] = ts_runtime["cold_stats_d1_sql"]
        frags["retention_cold_stats.real_pg_sql"] = ts_runtime["cold_stats_pg_sql"]

    # 4g. s12ReplayRewardHistory.ts
    s12_src = (repo_root / "worker/src/lib/s12ReplayRewardHistory.ts").read_text(encoding="utf-8-sig")
    s12_consts = _extract_ts_const_strings(s12_src)
    frags["s12_replay.cold_integrity_d1"] = s12_consts["S12_REPLAY_COLD_INTEGRITY_SQL"]
    frags["s12_replay.reward_hot_d1"] = s12_consts["S12_REWARD_HOT_SQL"]
    frags["s12_replay.cold_integrity_pg"] = s12_consts["S12_REPLAY_COLD_INTEGRITY_PG_SQL"]
    frags["s12_replay.reward_hot_pg"] = s12_consts["S12_REWARD_HOT_PG_SQL"]

    # 4h. selectionReferenceEvidence.ts formal mature compatibility & validatedAttempt fragments
    #     — loaded directly from real TS runtime via `tsx` (with source-derived fallback if `tsx` absent).
    sre_src = (repo_root / "worker/src/lib/selectionReferenceEvidence.ts").read_text(encoding="utf-8-sig")
    compat_d1_src, compat_pg_src, compat_counts = _extract_formal_mature_compat_from_ts_source(sre_src)
    if ts_runtime is not None:
        frags["selection_ref.formal_mature_compat_d1"] = ts_runtime["formal_mature_compat_d1"]
        frags["selection_ref.formal_mature_compat_pg"] = ts_runtime["formal_mature_compat_pg"]
        frags["selection_ref.real_backfill_d1_sql"] = ts_runtime["redundancy_backfill_d1_sql"]
        frags["selection_ref.real_backfill_pg_sql"] = ts_runtime["redundancy_backfill_pg_sql"]
    else:
        frags["selection_ref.formal_mature_compat_d1"] = compat_d1_src
        frags["selection_ref.formal_mature_compat_pg"] = compat_pg_src
    frags["selection_ref.formal_mature_compat_pair_counts"] = compat_counts

    # Extract persist & relabel validatedAttempt subqueries directly from D1 & PG functions
    # In selectionReferenceEvidence.ts, D1 `const validatedAttempt = ...` appears twice: first in persist, second in relabel.
    val_matches = [
        m for m in re.finditer(r"const\s+validatedAttempt\s*=\s*`", sre_src)
    ]
    if len(val_matches) < 2:
        raise ValueError(f"Expected 2 D1 validatedAttempt template literals, found {len(val_matches)}")
    d1_persist_va, _ = _scan_ts_string_literal(sre_src, val_matches[0].end() - 1)
    d1_relabel_va, _ = _scan_ts_string_literal(sre_src, val_matches[1].end() - 1)
    frags["selection_ref.d1_persist_validated_attempt"] = d1_persist_va.strip()
    frags["selection_ref.d1_relabel_validated_attempt"] = d1_relabel_va.strip()

    def _eval_pg_validated_attempt(fn_name: str, start_idx: int) -> str:
        body = _extract_ts_function_body(sre_src, fn_name)
        tmpl = _extract_last_return_template(body)
        sub_env = {f"p{k}": f"${start_idx + k - 1}" for k in range(1, 15)}
        return _resolve_ts_template(tmpl, sub_env).strip()

    frags["selection_ref.pg_persist_va_fn"] = lambda start_idx: _eval_pg_validated_attempt(
        "buildPersistValidatedAttemptSubqueryPgSql", start_idx
    )
    frags["selection_ref.pg_relabel_va_fn"] = lambda start_idx: _eval_pg_validated_attempt(
        "buildRelabelValidatedAttemptSubqueryPgSql", start_idx
    )

    return frags


# ---------------------------------------------------------------------------
# 5. Primary catalog loader: ALL 167 pending inventory statements across 27 files
# ---------------------------------------------------------------------------

def _build_all_pg_sql_resolvers(
    repo_root: Path,
    frags: dict[str, Any],
) -> tuple[dict[str, dict[str, Any]], dict[str, tuple[dict[str, str], str]]]:
    py_envs = {rel: _extract_py_pg_exports(rel, repo_root) for rel in B3_PY_FILES}
    ts_data: dict[str, tuple[dict[str, str], str]] = {}
    for rel in B3_TS_FILES:
        src = (repo_root / rel).read_text(encoding="utf-8-sig")
        init_env: dict[str, str] = {}
        if rel == "worker/src/lib/eveningChainEvidenceClosure.ts":
            init_env["MATRIX_RUN_SUMMARY_SELECT"] = frags["matrix_run_summary.select"]
        elif rel == "worker/src/lib/s12ReplayRewardHistory.ts":
            init_env["S12_REPLAY_COLD_INTEGRITY_PG_SQL"] = frags["s12_replay.cold_integrity_pg"]
            init_env["S12_REWARD_HOT_PG_SQL"] = frags["s12_replay.reward_hot_pg"]
        consts = _extract_ts_const_strings(src, init_env)
        # Resolve IIFE-defined PG constants cleanly from their live source bodies
        if rel == "worker/src/lib/eveningChainEvidenceClosure.ts":
            body1 = _extract_ts_iife_body(src, "EVENING_CHAIN_MATRIX_HEADER_SUMMARY_PG_SQL")
            tmpl1 = _extract_last_return_template(body1)
            usable_pg = frags["matrix_run_summary.usable_mr"].replace("?", "$1")
            consts["EVENING_CHAIN_MATRIX_HEADER_SUMMARY_PG_SQL"] = _resolve_ts_template(
                tmpl1,
                {"usablePg": usable_pg, "MATRIX_RUN_SUMMARY_SELECT": frags["matrix_run_summary.select"]},
            ).strip()
            body2 = _extract_ts_iife_body(src, "EVENING_CHAIN_MATURE_MATRIX_PG_SQL")
            tmpl2 = _extract_last_return_template(body2)
            consts["EVENING_CHAIN_MATURE_MATRIX_PG_SQL"] = _resolve_ts_template(
                tmpl2,
                {"matureSummaryUsable": frags["matrix_run_summary.usable_inline_mr"]},
            ).strip()
        elif rel == "worker/src/lib/retentionPredictionColdStats.ts":
            if "retention_cold_stats.real_pg_sql" in frags:
                consts["PREDICTION_COLD_STATS_UPSERT_PG_SQL"] = frags["retention_cold_stats.real_pg_sql"]
            else:
                body = _extract_ts_iife_body(src, "PREDICTION_COLD_STATS_UPSERT_PG_SQL")
                tmpl = _extract_last_return_template(body)
                tmpl = tmpl.replace("${names.join(', ')}", ", ".join(frags["retention_cold_stats.names"]))
                tmpl = tmpl.replace(
                    "${PREDICTION_COLD_STATS_COLUMNS.map(([, , sql]) => sql).join(', ')}",
                    ", ".join(frags["retention_cold_stats.select_exprs"]),
                )
                tmpl = tmpl.replace(
                    "${PREDICTION_COLD_STATS_COLUMNS.map(([name, kind]) => mergePg(name, kind)).join(',\\n  ')}",
                    frags["retention_cold_stats.pg_merge"],
                )
                consts["PREDICTION_COLD_STATS_UPSERT_PG_SQL"] = _resolve_ts_template(tmpl, consts).strip()
        elif rel == "worker/src/lib/selectionReferenceEvidence.ts":
            consts["PERSIST_VALIDATED_ATTEMPT_PROBE_PG_SQL"] = frags["selection_ref.pg_persist_va_fn"](1)
            consts["RELABEL_VALIDATED_ATTEMPT_PROBE_PG_SQL"] = frags["selection_ref.pg_relabel_va_fn"](1)
            # Resolve `${buildPersistValidatedAttemptSubqueryPgSql(N)}` & `${buildRelabelValidatedAttemptSubqueryPgSql(N)}`
            for cname in list(consts.keys()):
                val = consts[cname]
                val = re.sub(
                    r"\$\{buildPersistValidatedAttemptSubqueryPgSql\((\d+)\)\}",
                    lambda m: frags["selection_ref.pg_persist_va_fn"](int(m.group(1))),
                    val,
                )
                val = re.sub(
                    r"\$\{buildRelabelValidatedAttemptSubqueryPgSql\((\d+)\)\}",
                    lambda m: frags["selection_ref.pg_relabel_va_fn"](int(m.group(1))),
                    val,
                )
                consts[cname] = val
        ts_data[rel] = (consts, src)
    return py_envs, ts_data


def _render_ts_builder(src: str, consts: dict[str, str], fn_name: str, env_overrides: dict[str, str]) -> str:
    body = _extract_ts_function_body(src, fn_name)
    tmpl = _extract_last_return_template(body)
    merged = {**consts, **env_overrides}
    out = tmpl
    for k, v in env_overrides.items():
        out = out.replace(f"${{{k}}}", v)
    return _resolve_ts_template(out, merged).strip()


def load_all_b3_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, B3DualSql]:
    """Load ALL 167 pending Batch `954-b3` inventory statements as `(d1_sql, pg_sql)` pairs."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    frags = extract_b3_source_fragments(repo_root)
    py_envs, ts_data = _build_all_pg_sql_resolvers(repo_root, frags)

    inv_by_file: dict[str, dict[str, dict[str, Any]]] = {}
    for rel in B3_ALL_FILES:
        file_map, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        inv_by_file[rel] = {k: v for k, v in file_map.items() if k not in B3_PRE_MIGRATED_P0_KEYS}

    catalog: dict[str, B3DualSql] = {}

    def add(
        rel: str,
        key: str,
        symbol: str,
        pg_sql: str,
        *,
        d1_sql: str | None = None,
        is_guard_abort: bool = False,
    ) -> None:
        meta = inv_by_file[rel][key]
        raw_d1 = d1_sql if d1_sql is not None else meta["raw_sql"].strip()
        catalog[key] = B3DualSql(
            statement_key=key,
            domain=meta["domain"],
            file=rel,
            function=meta["function"],
            symbol=symbol,
            direction=meta["direction"],
            d1_sql=raw_d1.strip(),
            pg_sql=pg_sql.strip(),
            dynamic=bool(meta["dynamic"]),
            is_guard_abort=is_guard_abort,
        )

    # ------------------------------------------------------------------
    # 1. ml-controller/routers/model_pool.py (8)
    # ------------------------------------------------------------------
    rel = "ml-controller/routers/model_pool.py"
    env = py_envs[rel]
    mp_d1_weekly = (
        inv_by_file[rel]["learning:read:92af68e272502056"]["raw_sql"]
        .replace("{forecast_columns}", frags["model_pool.d1_forecast_columns"])
        .replace("{EXPR}", frags["model_pool.d1_schema_col"], 1)
        .replace("{placeholders}", "?,?")
        .replace("{EXPR}", " AND prediction_date < ?", 1)
        .replace("{upper_filter}", "AND date(prediction_date) <= date(?)")
    )
    add(
        rel,
        "learning:read:92af68e272502056",
        "build_weekly_ic_rows_pg_sql(2, has_upper=True, has_run_date=True)",
        env["build_weekly_ic_rows_pg_sql"](2, has_upper=True, has_run_date=True),
        d1_sql=mp_d1_weekly,
    )
    add(rel, "learning:read:c140628f49d21bb0", "MODEL_POOL_SERVING_VERSION_DATES_PG_SQL", env["MODEL_POOL_SERVING_VERSION_DATES_PG_SQL"])
    add(rel, "learning:read:16c0920b0ff301f1", "MODEL_POOL_REGISTRY_VERSION_ROWS_PG_SQL", env["MODEL_POOL_REGISTRY_VERSION_ROWS_PG_SQL"])
    add(rel, "learning:read:316a49a72d97a324", "MODEL_POOL_OOF_FULL_FIT_RELEASE_ROWS_PG_SQL", env["MODEL_POOL_OOF_FULL_FIT_RELEASE_ROWS_PG_SQL"])
    add(rel, "learning:read:7bd460017756cc4c", "MODEL_POOL_COMMITTED_ACTIVE8_POINTER_PG_SQL", env["MODEL_POOL_COMMITTED_ACTIVE8_POINTER_PG_SQL"])
    add(rel, "learning:read:20c1429e4ffa40a4", "MODEL_POOL_OOF_FULL_FIT_RELEASE_ROWS_PG_SQL", env["MODEL_POOL_OOF_FULL_FIT_RELEASE_ROWS_PG_SQL"])
    add(rel, "learning:read:ce35b7605cf65eeb", "MODEL_POOL_ACTIVE8_POINTER_ARTIFACT_ID_PG_SQL", env["MODEL_POOL_ACTIVE8_POINTER_ARTIFACT_ID_PG_SQL"])
    add(rel, "learning:write:3f326aab6167689b", "MODEL_POOL_DAILY_IC_UPSERT_PG_SQL", env["MODEL_POOL_DAILY_IC_UPSERT_PG_SQL"])

    # ------------------------------------------------------------------
    # 2. ml-controller/routers/opb_arm_prior.py (2)
    # ------------------------------------------------------------------
    rel = "ml-controller/routers/opb_arm_prior.py"
    env = py_envs[rel]
    add(rel, "learning:read:e3715f17be519cb8", "OPB_ARM_PRIOR_READ_RECORD_PG_SQL", env["OPB_ARM_PRIOR_READ_RECORD_PG_SQL"])
    add(rel, "learning:read:7b67f6cfe9de7b23", "OPB_ARM_PRIOR_REUSE_RECORDS_PG_SQL", env["OPB_ARM_PRIOR_REUSE_RECORDS_PG_SQL"])

    # ------------------------------------------------------------------
    # 3. ml-controller/services/allocator_ev_fusion_artifact_builder.py (3)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/allocator_ev_fusion_artifact_builder.py"
    env = py_envs[rel]
    add(rel, "learning:read:089027a03bccf055", "ALLOCATOR_EV_FUSION_OOF_COHORT_PG_SQL", env["ALLOCATOR_EV_FUSION_OOF_COHORT_PG_SQL"])
    add(rel, "learning:read:472bede40fc6a62b", "ALLOCATOR_EV_FUSION_OOF_ARTIFACTS_PG_SQL", env["ALLOCATOR_EV_FUSION_OOF_ARTIFACTS_PG_SQL"])
    add(
        rel,
        "core:read:aafd3108d72dd29e",
        "build_allocator_ev_fusion_stock_sectors_pg_sql(2)",
        env["build_allocator_ev_fusion_stock_sectors_pg_sql"](2),
        d1_sql=inv_by_file[rel]["core:read:aafd3108d72dd29e"]["raw_sql"].replace("{placeholders}", "?,?"),
    )

    # ------------------------------------------------------------------
    # 4. ml-controller/services/ga_production_shadow_service.py (9)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/ga_production_shadow_service.py"
    env = py_envs[rel]
    add(rel, "learning:read:7df507519464f78d", "GA_SHADOW_LOAD_ACTIVE_CANDIDATE_PG_SQL", env["GA_SHADOW_LOAD_ACTIVE_CANDIDATE_PG_SQL"])
    add(rel, "learning:write:8259582ab7109735", "GA_SHADOW_RECORD_RUN_PG_SQL", env["GA_SHADOW_RECORD_RUN_PG_SQL"])
    add(rel, "learning:read:7f39c0874d77a0f9", "GA_SHADOW_SELECT_EXISTING_EVIDENCE_PG_SQL", env["GA_SHADOW_SELECT_EXISTING_EVIDENCE_PG_SQL"])
    add(rel, "learning:read:62b596f160ee8976", "GA_SHADOW_SELECT_PREVIOUS_SNAPSHOT_PG_SQL", env["GA_SHADOW_SELECT_PREVIOUS_SNAPSHOT_PG_SQL"])
    add(rel, "learning:write:48b4deea5e554539", "GA_SHADOW_PERSIST_EVIDENCE_INSERT_PG_SQL", env["GA_SHADOW_PERSIST_EVIDENCE_INSERT_PG_SQL"])
    add(rel, "learning:write:eb5cb27d82315967", "GA_SHADOW_UPDATE_CANDIDATE_PG_SQL", env["GA_SHADOW_UPDATE_CANDIDATE_PG_SQL"])
    add(rel, "learning:write:6a7a51bcbdb1d997", "GA_SHADOW_PERSIST_RUN_SUCCESS_PG_SQL", env["GA_SHADOW_PERSIST_RUN_SUCCESS_PG_SQL"])
    add(rel, "learning:read:47aedb96063eb847", "GA_SHADOW_READBACK_EVIDENCE_CHECKSUM_PG_SQL", env["GA_SHADOW_READBACK_EVIDENCE_CHECKSUM_PG_SQL"])
    add(rel, "learning:read:a3c7b30a3e07016c", "GA_SHADOW_COUNT_EVIDENCE_PG_SQL", env["GA_SHADOW_COUNT_EVIDENCE_PG_SQL"])

    # ------------------------------------------------------------------
    # 5. ml-controller/services/l4_oof_lifecycle.py (11)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/l4_oof_lifecycle.py"
    env = py_envs[rel]
    oof_cols = frags["l4_oof_lifecycle.fold_columns"]
    oof_d1_ins = (
        f"INSERT INTO active8_oof_fold_artifacts({','.join(oof_cols)}) "
        f"VALUES({','.join('?' for _ in oof_cols)}) ON CONFLICT(cohort_id,fold_id,model_name) DO NOTHING"
    )
    add(rel, "learning:read:748729b6c06f491d", "L4_OOF_COHORT_EXISTING_PG_SQL", env["L4_OOF_COHORT_EXISTING_PG_SQL"])
    add(rel, "learning:write:0b788e27e3041ef5", "L4_OOF_COHORT_INSERT_PG_SQL", env["L4_OOF_COHORT_INSERT_PG_SQL"])
    add(rel, "learning:write:af1ddab5fbf37fb6", "L4_OOF_FOLD_ARTIFACTS_INSERT_PG_SQL", env["L4_OOF_FOLD_ARTIFACTS_INSERT_PG_SQL"], d1_sql=oof_d1_ins)
    add(rel, "learning:read:023509c68b7424be", "L4_OOF_FOLD_ARTIFACTS_SELECT_PG_SQL", env["L4_OOF_FOLD_ARTIFACTS_SELECT_PG_SQL"])
    add(rel, "learning:write:923c1b16b4db18ef", "L4_OOF_COHORT_MARK_READY_PG_SQL", env["L4_OOF_COHORT_MARK_READY_PG_SQL"])
    add(rel, "paper:read:b2c093ce4d5e5308", "L4_DAILY_PLAN_HEAD_PG_SQL", env["L4_DAILY_PLAN_HEAD_PG_SQL"])
    add(rel, "paper:read:8508d7895c194c72", "L4_SUPERSEDED_SIGNAL_PLAN_BY_DATE_PG_SQL", env["L4_SUPERSEDED_SIGNAL_PLAN_BY_DATE_PG_SQL"])
    add(rel, "paper:read:ad8a035e73a4a874", "L4_SUPERSEDED_SIGNAL_PLAN_BY_ID_PG_SQL", env["L4_SUPERSEDED_SIGNAL_PLAN_BY_ID_PG_SQL"])
    add(rel, "paper:read:babb2b8d1f9d21df", "L4_VERIFIED_PLAN_BY_ID_PG_SQL", env["L4_VERIFIED_PLAN_BY_ID_PG_SQL"])
    add(rel, "learning:read:11efa0a2d4b9c0b1", "L4_VERIFIED_MANIFEST_BY_ID_PG_SQL", env["L4_VERIFIED_MANIFEST_BY_ID_PG_SQL"])
    add(rel, "ops:read:a88f388dc30e4246", "L4_VERIFIED_PIPELINE_STAGE_RUN_PG_SQL", env["L4_VERIFIED_PIPELINE_STAGE_RUN_PG_SQL"])

    # ------------------------------------------------------------------
    # 6. ml-controller/services/l4_opb_replay_dispatch.py (4)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/l4_opb_replay_dispatch.py"
    env = py_envs[rel]
    full_opb_cols = tuple(frags["l4_opb_replay.run_columns"]) + ("warm_start_json", "context_identity")
    opb_d1_ins = (
        f"INSERT INTO l4_opb_arm_replay_runs_v1({','.join(full_opb_cols)}) "
        f"VALUES({','.join('?' for _ in full_opb_cols)}) ON CONFLICT(business_date,execution_id) DO NOTHING"
    )
    add(rel, "learning:read:8c409b0c7c450d65", "L4_OPB_REPLAY_PRIOR_EXECUTIONS_BY_CONTEXT_PG_SQL", env["L4_OPB_REPLAY_PRIOR_EXECUTIONS_BY_CONTEXT_PG_SQL"])
    add(rel, "learning:read:09b7fe7f0f05fcc5", "L4_OPB_REPLAY_PRIOR_EXECUTIONS_BY_DATE_PG_SQL", env["L4_OPB_REPLAY_PRIOR_EXECUTIONS_BY_DATE_PG_SQL"])
    add(rel, "learning:read:1583eb012e4fe65e", "L4_OPB_REPLAY_PRIOR_EXECUTIONS_BY_DATE_PG_SQL", env["L4_OPB_REPLAY_PRIOR_EXECUTIONS_BY_DATE_PG_SQL"])
    add(
        rel,
        "learning:write:f2fced9659958537",
        "build_opb_replay_run_receipt_insert_pg_sql(13 cols)",
        env["build_opb_replay_run_receipt_insert_pg_sql"](full_opb_cols),
        d1_sql=opb_d1_ins,
    )

    # ------------------------------------------------------------------
    # 7. ml-controller/services/market_structure_validation.py (1)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/market_structure_validation.py"
    env = py_envs[rel]
    add(rel, "learning:read:75cb320a637c8efd", "MARKET_STRUCTURE_LOAD_ROWS_PG_SQL", env["MARKET_STRUCTURE_LOAD_ROWS_PG_SQL"])

    # ------------------------------------------------------------------
    # 8. ml-controller/services/oof_retention_policy.py (4)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/oof_retention_policy.py"
    env = py_envs[rel]
    add(rel, "learning:write:08d9b2b00f184508", "OOF_DATE_ELIGIBILITY_UPSERT_PG_SQL", env["OOF_DATE_ELIGIBILITY_UPSERT_PG_SQL"])
    add(rel, "learning:read:34fdcdf060b05149", "OOF_RETENTION_PLAN_COHORTS_PG_SQL", env["OOF_RETENTION_PLAN_COHORTS_PG_SQL"])
    add(rel, "learning:read:103a16c3bababa98", "OOF_RETENTION_PLAN_ARTIFACTS_PG_SQL", env["OOF_RETENTION_PLAN_ARTIFACTS_PG_SQL"])
    add(rel, "ops:read:9f534fd35a8c1405", "OOF_RETENTION_PLAN_HARD_REFS_PG_SQL", env["OOF_RETENTION_PLAN_HARD_REFS_PG_SQL"])

    # ------------------------------------------------------------------
    # 9. ml-controller/services/paired_nav_ev_selection.py (3)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/paired_nav_ev_selection.py"
    env = py_envs[rel]
    add(rel, "learning:read:f8aaf31aa3e57256", "PAIRED_NAV_EV_PARENT_MANIFEST_PG_SQL", env["PAIRED_NAV_EV_PARENT_MANIFEST_PG_SQL"])
    add(rel, "learning:read:23c2fa740ba8c9f2", "PAIRED_NAV_EV_ALLOCATION_PAIR_MANIFESTS_PG_SQL", env["PAIRED_NAV_EV_ALLOCATION_PAIR_MANIFESTS_PG_SQL"])
    add(rel, "learning:read:50453a6dc4a05baa", "PAIRED_NAV_EV_EXACT_ARTIFACT_PG_SQL", env["PAIRED_NAV_EV_EXACT_ARTIFACT_PG_SQL"])

    # ------------------------------------------------------------------
    # 10. ml-controller/services/paired_nav_l3_daily.py (1)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/paired_nav_l3_daily.py"
    env = py_envs[rel]
    add(rel, "learning:read:e913d4107801f9db", "PAIRED_NAV_L3_ARTIFACT_BY_ID_CHECKSUM_PG_SQL", env["PAIRED_NAV_L3_ARTIFACT_BY_ID_CHECKSUM_PG_SQL"])

    # ------------------------------------------------------------------
    # 11. ml-controller/services/paired_nav_orphan_archive.py (10)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/paired_nav_orphan_archive.py"
    env = py_envs[rel]
    pnoa_tbl = frags["paired_nav_orphan.table"]
    pnoa_cols = frags["paired_nav_orphan.insert_columns"]
    pnoa_d1_sel = f"SELECT * FROM {pnoa_tbl} WHERE snapshot_id=?"
    pnoa_d1_ins = f"INSERT INTO {pnoa_tbl} ({','.join(pnoa_cols)}) VALUES ({','.join('?' for _ in pnoa_cols)})"
    add(rel, "learning:read:c99fe8911769aa11", "PAIRED_NAV_ORPHAN_PARTS_PAGE_PG_SQL", env["PAIRED_NAV_ORPHAN_PARTS_PAGE_PG_SQL"])
    add(rel, "learning:read:d55c5ec667f9fee0", "PAIRED_NAV_ORPHAN_MANIFEST_EXISTS_PG_SQL", env["PAIRED_NAV_ORPHAN_MANIFEST_EXISTS_PG_SQL"])
    add(rel, "learning:read:3ab6e942286a3924", "PAIRED_NAV_ORPHAN_PARTS_INVENTORY_PG_SQL", env["PAIRED_NAV_ORPHAN_PARTS_INVENTORY_PG_SQL"])
    add(rel, "learning:read:e938e13a04791556", "PAIRED_NAV_ORPHAN_SELECT_ARCHIVE_PG_SQL", env["PAIRED_NAV_ORPHAN_SELECT_ARCHIVE_PG_SQL"], d1_sql=pnoa_d1_sel)
    add(rel, "learning:write:2143e23fcf382de5", "PAIRED_NAV_ORPHAN_INSERT_ARCHIVE_PG_SQL", env["PAIRED_NAV_ORPHAN_INSERT_ARCHIVE_PG_SQL"], d1_sql=pnoa_d1_ins)
    add(rel, "learning:read:f1138cd661d0b0ff", "PAIRED_NAV_ORPHAN_SELECT_ARCHIVE_PG_SQL", env["PAIRED_NAV_ORPHAN_SELECT_ARCHIVE_PG_SQL"], d1_sql=pnoa_d1_sel)
    add(rel, "learning:read:52eb24fb02247faf", "PAIRED_NAV_ORPHAN_SELECT_ARCHIVE_PG_SQL", env["PAIRED_NAV_ORPHAN_SELECT_ARCHIVE_PG_SQL"], d1_sql=pnoa_d1_sel)
    add(rel, "learning:read:b022e094dc2844a7", "PAIRED_NAV_ORPHAN_COUNT_ALL_PARTS_PG_SQL", env["PAIRED_NAV_ORPHAN_COUNT_ALL_PARTS_PG_SQL"])
    add(rel, "learning:write:8dd651b55aacf1c0", "PAIRED_NAV_ORPHAN_DELETE_PARTS_RANGE_PG_SQL", env["PAIRED_NAV_ORPHAN_DELETE_PARTS_RANGE_PG_SQL"])
    add(rel, "learning:read:447c3bd2d6b5fabc", "PAIRED_NAV_ORPHAN_COUNT_PARTS_RANGE_PG_SQL", env["PAIRED_NAV_ORPHAN_COUNT_PARTS_RANGE_PG_SQL"])

    # ------------------------------------------------------------------
    # 12. ml-controller/services/pit_daily_sources.py (2)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/pit_daily_sources.py"
    env = py_envs[rel]
    add(rel, "learning:read:b435197fc33372d1", "PIT_DAILY_CANDIDATE_ENSEMBLES_PG_SQL", env["PIT_DAILY_CANDIDATE_ENSEMBLES_PG_SQL"])
    add(
        rel,
        "learning:read:96adc3373fdaae1e",
        "build_pit_daily_registry_metadata_pg_sql(2)",
        env["build_pit_daily_registry_metadata_pg_sql"](2),
        d1_sql="SELECT artifact_id, metadata_path FROM model_artifact_registry WHERE artifact_id IN (?,?)",
    )

    # ------------------------------------------------------------------
    # 13. ml-controller/services/s12_trade_ev_bootstrap.py (4)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/s12_trade_ev_bootstrap.py"
    env = py_envs[rel]
    add(rel, "learning:read:79db5b96ba6f3b4b", "S12_REPLAY_TRADE_PREDICTIONS_PG_SQL", env["S12_REPLAY_TRADE_PREDICTIONS_PG_SQL"])
    add(
        rel,
        "core:read:856384929ebcd793",
        "build_s12_replay_stock_identities_pg_sql(2)",
        env["build_s12_replay_stock_identities_pg_sql"](2),
        d1_sql=inv_by_file[rel]["core:read:856384929ebcd793"]["raw_sql"].replace("{placeholders}", "?,?"),
    )
    add(rel, "learning:read:c54c3db7bfeaa2a9", "S12_DEDICATED_REPLAY_TRADE_OUTCOMES_PG_SQL", env["S12_DEDICATED_REPLAY_TRADE_OUTCOMES_PG_SQL"])
    add(rel, "learning:read:72a7d749a1cff3c3", "S12_STRUCTURE_SNAPSHOTS_PG_SQL", env["S12_STRUCTURE_SNAPSHOTS_PG_SQL"])

    # ------------------------------------------------------------------
    # 14. ml-controller/services/state_space_overlay_attribution.py (1)
    # ------------------------------------------------------------------
    rel = "ml-controller/services/state_space_overlay_attribution.py"
    env = py_envs[rel]
    add(rel, "learning:read:8a7d2c2f50b1e6f9", "MARKOV_SWITCHING_OVERLAY_ROWS_PG_SQL", env["MARKOV_SWITCHING_OVERLAY_ROWS_PG_SQL"])

    # ------------------------------------------------------------------
    # 15. worker/src/lib/cadenceReadiness.ts (1)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/cadenceReadiness.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:08aafcb0fef5b5b9", "ACTIVE8_CADENCE_RECEIPT_PG_SQL", c["ACTIVE8_CADENCE_RECEIPT_PG_SQL"])

    # ------------------------------------------------------------------
    # 16. worker/src/lib/entryModelReplay.ts (4)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/entryModelReplay.ts"
    c, src = ts_data[rel]
    emr_where_d1 = " AND ".join(
        [
            "dr.date >= ?",
            "dr.date <= ?",
            "COALESCE(dr.recommendation_lane, 'tradable') = 'tradable'",
            "dr.eligible_for_pending_buy = 1",
            "dr.symbol IN (?,?)",
            "dr.rank >= ?",
            "dr.rank <= ?",
        ]
    )
    emr_where_pg = " AND ".join(
        [
            "dr.date >= $1",
            "dr.date <= $2",
            "COALESCE(dr.recommendation_lane, 'tradable') = 'tradable'",
            "dr.eligible_for_pending_buy = 1",
            "dr.symbol IN ($3,$4)",
            "dr.rank >= $5",
            "dr.rank <= $6",
        ]
    )
    add(
        rel,
        "core:read:d9a15eb1a112268c",
        "buildEntryModelReplayCasesPgSql({symbolCount:2, hasMinRank:true, hasMaxRank:true})",
        _render_ts_builder(
            src,
            c,
            "buildEntryModelReplayCasesPgSql",
            {"where.join(' AND ')": emr_where_pg, "pLimit": "$7"},
        ),
        d1_sql=inv_by_file[rel]["core:read:d9a15eb1a112268c"]["raw_sql"].replace("${where.join(' AND ')}", emr_where_d1),
    )
    add(
        rel,
        "market:read:acae36d77bdf2022",
        "buildEntryModelReplayPricesPgSql(2, '2026-08-01', '2026-08-15')",
        _render_ts_builder(
            src,
            c,
            "buildEntryModelReplayPricesPgSql",
            {
                "placeholders": "$1,$2",
                "pgDateOffsetExpression(startDate, -140)": "sv_compat.sqlite_date(sv_compat.sqlite_datetime('2026-08-01', '-140 days'))",
                "pgDateOffsetExpression(endDate, 30)": "sv_compat.sqlite_date(sv_compat.sqlite_datetime('2026-08-15', '+30 days'))",
            },
        ),
        d1_sql=inv_by_file[rel]["market:read:acae36d77bdf2022"]["raw_sql"]
        .replace("${stockIds.map(() => '?').join(',')}", "?,?")
        .replace("${dateOffsetExpression(startDate, -140)}", "date('2026-08-01', '-140 days')")
        .replace("${dateOffsetExpression(endDate, 30)}", "date('2026-08-15', '+30 days')"),
    )
    add(rel, "learning:write:3ddf6c736a1fd532", "PERSIST_ENTRY_MODEL_REPLAY_REPORT_PG_SQL", c["PERSIST_ENTRY_MODEL_REPLAY_REPORT_PG_SQL"])
    add(rel, "learning:read:d071c5acc7dc5c42", "GET_LATEST_ENTRY_MODEL_REPLAY_REPORT_PG_SQL", c["GET_LATEST_ENTRY_MODEL_REPLAY_REPORT_PG_SQL"])

    # ------------------------------------------------------------------
    # 17. worker/src/lib/eveningChainEvidenceClosure.ts (13)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/eveningChainEvidenceClosure.ts"
    c, src = ts_data[rel]
    add(rel, "ops:read:820ca46ae7c833ec", "EVENING_CHAIN_FORMAL_CANONICAL_HEADS_PG_SQL", c["EVENING_CHAIN_FORMAL_CANONICAL_HEADS_PG_SQL"])
    add(rel, "market:read:8029d6eecbb6888e", "EVENING_CHAIN_FORMAL_TRADING_SESSIONS_PG_SQL", c["EVENING_CHAIN_FORMAL_TRADING_SESSIONS_PG_SQL"])
    add(
        rel,
        "learning:read:47b246e5ee287d0d",
        "buildFormalFrontierClosurePgSql(2)",
        _render_ts_builder(
            src,
            c,
            "buildFormalFrontierClosurePgSql",
            {
                "values": "($1::text, $2::text), ($3::text, $4::text)",
                "pAff1": "$5",
                "pAff2": "$6",
                "pAff3": "$7",
                "summaryUsable": frags["matrix_run_summary.usable_inline_mr"],
            },
        ),
        d1_sql=inv_by_file[rel]["learning:read:47b246e5ee287d0d"]["raw_sql"]
        .replace("${values}", "(?, ?), (?, ?)")
        .replace("${SUMMARY_USABLE}", frags["matrix_run_summary.usable_inline_mr"]),
    )
    add(rel, "ops:read:ad0c81eacb23c2ce", "EVENING_CHAIN_SIMILARITY_PERSIST_FAILURE_PG_SQL", c["EVENING_CHAIN_SIMILARITY_PERSIST_FAILURE_PG_SQL"])
    add(rel, "learning:read:c4e085650748ec1a", "EVENING_CHAIN_CURRENT_REFERENCE_COUNTS_PG_SQL", c["EVENING_CHAIN_CURRENT_REFERENCE_COUNTS_PG_SQL"])
    add(
        rel,
        "learning:read:252679c41bc783b6",
        "EVENING_CHAIN_MATRIX_HEADER_SUMMARY_PG_SQL",
        c["EVENING_CHAIN_MATRIX_HEADER_SUMMARY_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:read:252679c41bc783b6"]["raw_sql"]
        .replace("${matrixRunSummaryUsable('mr')}", frags["matrix_run_summary.usable_mr"])
        .replace("${MATRIX_RUN_SUMMARY_SELECT}", frags["matrix_run_summary.select"]),
    )
    add(rel, "learning:read:0869c4c8132dc934", "EVENING_CHAIN_MATRIX_CELL_FALLBACK_PG_SQL", c["EVENING_CHAIN_MATRIX_CELL_FALLBACK_PG_SQL"])
    add(rel, "learning:read:354c4b8a14d0035b", "EVENING_CHAIN_SIMILARITY_ARTIFACT_PG_SQL", c["EVENING_CHAIN_SIMILARITY_ARTIFACT_PG_SQL"])
    add(rel, "market:read:c351ee2dcfc2f66b", "EVENING_CHAIN_SECTOR_BREADTH_PG_SQL", c["EVENING_CHAIN_SECTOR_BREADTH_PG_SQL"])
    add(rel, "ops:read:e29b6d6a02dcda43", "EVENING_CHAIN_MATURE_CANONICAL_HEAD_PG_SQL", c["EVENING_CHAIN_MATURE_CANONICAL_HEAD_PG_SQL"])
    add(
        rel,
        "learning:read:2d318161f03022c1",
        "EVENING_CHAIN_MATURE_MATRIX_PG_SQL",
        c["EVENING_CHAIN_MATURE_MATRIX_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:read:2d318161f03022c1"]["raw_sql"].replace(
            "${matureSummaryUsable}", frags["matrix_run_summary.usable_inline_mr"]
        ),
    )
    add(rel, "learning:read:ce98824d4121ba85", "EVENING_CHAIN_MATURE_COVERAGE_PG_SQL", c["EVENING_CHAIN_MATURE_COVERAGE_PG_SQL"])
    add(rel, "ops:read:ae7c6c3fb7330923", "EVENING_CHAIN_MATURE_PROJECTION_STATUS_PG_SQL", c["EVENING_CHAIN_MATURE_PROJECTION_STATUS_PG_SQL"])

    # ------------------------------------------------------------------
    # 18. worker/src/lib/historicalEvidenceExclusions.ts (1)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/historicalEvidenceExclusions.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:a16d84029b31fbf1", "LOAD_HISTORICAL_EVIDENCE_EXCLUSIONS_PG_SQL", c["LOAD_HISTORICAL_EVIDENCE_EXCLUSIONS_PG_SQL"])

    # ------------------------------------------------------------------
    # 19. worker/src/lib/pairedNavJournalFrontier.ts (2)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/pairedNavJournalFrontier.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:a0807141d5b568a9", "VERIFY_NAV_JOURNAL_FRONTIER_PG_SQL", c["VERIFY_NAV_JOURNAL_FRONTIER_PG_SQL"])
    add(
        rel,
        "learning:read:291fa5d8c0d13cc4",
        "NAV_JOURNAL_FRONTIER_GUARD_PG_SQL",
        c["NAV_JOURNAL_FRONTIER_GUARD_PG_SQL"],
        is_guard_abort=True,
    )

    # ------------------------------------------------------------------
    # 20. worker/src/lib/pairedNavPromotionEvidence.ts (4)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/pairedNavPromotionEvidence.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:bc6bc11ce315e806", "PAIRED_NAV_REVIEW_RECORD_PG_SQL", c["PAIRED_NAV_REVIEW_RECORD_PG_SQL"])
    add(rel, "learning:read:dbff13fc45c8a70b", "PAIRED_NAV_REVIEW_PARTS_PG_SQL", c["PAIRED_NAV_REVIEW_PARTS_PG_SQL"])
    add(rel, "learning:read:1cd66049e92beeea", "PAIRED_NAV_REGISTRY_LIVE_EVIDENCE_PG_SQL", c["PAIRED_NAV_REGISTRY_LIVE_EVIDENCE_PG_SQL"])
    add(rel, "learning:read:ef932b066bfa9351", "PAIRED_NAV_FROZEN_MANIFEST_PG_SQL", c["PAIRED_NAV_FROZEN_MANIFEST_PG_SQL"])

    # ------------------------------------------------------------------
    # 21. worker/src/lib/pairedNavReadModel.ts (3)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/pairedNavReadModel.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:33ee7bd45bed637a", "PAIRED_NAV_ALLOCATION_CONTEXTS_PG_SQL", c["PAIRED_NAV_ALLOCATION_CONTEXTS_PG_SQL"])
    add(rel, "learning:read:4e752ba830e9a10e", "PAIRED_NAV_JOURNAL_SUMMARY_PG_SQL", c["PAIRED_NAV_JOURNAL_SUMMARY_PG_SQL"])
    add(rel, "learning:read:5243befab202386f", "PAIRED_NAV_LIFECYCLE_CLOSURES_PG_SQL", c["PAIRED_NAV_LIFECYCLE_CLOSURES_PG_SQL"])

    # ------------------------------------------------------------------
    # 22. worker/src/lib/retentionPredictionColdStats.ts (1)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/retentionPredictionColdStats.ts"
    c, _ = ts_data[rel]
    if "retention_cold_stats.real_d1_sql" in frags:
        rpcs_d1 = frags["retention_cold_stats.real_d1_sql"]
    else:
        rpcs_d1 = (
            inv_by_file[rel]["learning:write:5b6934987ac87ee5"]["raw_sql"]
            .replace("${names.join(', ')}", ", ".join(frags["retention_cold_stats.names"]))
            .replace(
                "${PREDICTION_COLD_STATS_COLUMNS.map(([, , sql]) => sql).join(', ')}",
                ", ".join(frags["retention_cold_stats.select_exprs"]),
            )
            .replace(
                "${PREDICTION_COLD_STATS_COLUMNS.map(([name, kind]) => merge(name, kind)).join(',\\n      ')}",
                frags["retention_cold_stats.d1_merge"],
            )
        )
    add(
        rel,
        "learning:write:5b6934987ac87ee5",
        "PREDICTION_COLD_STATS_UPSERT_PG_SQL",
        c["PREDICTION_COLD_STATS_UPSERT_PG_SQL"],
        d1_sql=rpcs_d1,
    )

    # ------------------------------------------------------------------
    # 23. worker/src/lib/s12ReplayRewardHistory.ts (3)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/s12ReplayRewardHistory.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:7023021f3c8fcc7e", "S12_REWARD_HOT_PG_SQL", c["S12_REWARD_HOT_PG_SQL"])
    add(rel, "learning:read:965b248c14676489", "S12_REPLAY_COLD_INTEGRITY_PG_SQL", c["S12_REPLAY_COLD_INTEGRITY_PG_SQL"])
    add(
        rel,
        "learning:read:4c3fe89c92d035c1",
        "S12_REPLAY_REWARD_DATES_PG_SQL",
        c["S12_REPLAY_REWARD_DATES_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:read:4c3fe89c92d035c1"]["raw_sql"]
        .replace("${S12_REPLAY_COLD_INTEGRITY_SQL}", frags["s12_replay.cold_integrity_d1"])
        .replace("${S12_REWARD_HOT_SQL}", frags["s12_replay.reward_hot_d1"]),
    )

    # ------------------------------------------------------------------
    # 24. worker/src/lib/selectionReferenceEvidence.ts (51)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/selectionReferenceEvidence.ts"
    c, src = ts_data[rel]
    backfill_d1_sql = (
        frags["selection_ref.real_backfill_d1_sql"]
        if "selection_ref.real_backfill_d1_sql" in frags
        else inv_by_file[rel]["learning:read:0a70c23c951a7122"]["raw_sql"].replace(
            "${formalMatureCompatibility.sql}", frags["selection_ref.formal_mature_compat_d1"]
        )
    )
    backfill_pg_sql = (
        frags["selection_ref.real_backfill_pg_sql"]
        if "selection_ref.real_backfill_pg_sql" in frags
        else _render_ts_builder(
            src,
            c,
            "buildStrategyRedundancyBackfillDatesPgSql",
            {"compatSql": frags["selection_ref.formal_mature_compat_pg"]},
        )
    )
    add(
        rel,
        "learning:read:0a70c23c951a7122",
        "buildStrategyRedundancyBackfillDatesPgSql(buildStrategyFormalMatureCompatibilityPgSql('mr', 4))",
        backfill_pg_sql,
        d1_sql=backfill_d1_sql,
    )
    add(
        rel,
        "core:read:5a4338a75608d7f9",
        "buildResolveReferenceStockIdsPgSql(2)",
        _render_ts_builder(src, c, "buildResolveReferenceStockIdsPgSql", {"placeholders": "$1,$2"}),
        d1_sql=inv_by_file[rel]["core:read:5a4338a75608d7f9"]["raw_sql"].replace("${placeholders}", "?,?"),
    )
    add(rel, "learning:read:c15433fcfdf84315", "RECONCILE_SELECTION_REFERENCES_BY_PRODUCER_PG_SQL", c["RECONCILE_SELECTION_REFERENCES_BY_PRODUCER_PG_SQL"])
    add(
        rel,
        "core:read:b46e30af026c4c87",
        "buildReconcileDailyRecommendationsPgSql(2)",
        _render_ts_builder(src, c, "buildReconcileDailyRecommendationsPgSql", {"placeholders": "$2,$3"}),
        d1_sql=inv_by_file[rel]["core:read:b46e30af026c4c87"]["raw_sql"].replace("${placeholders}", "?,?"),
    )
    add(rel, "multi_domain:read:411260aeacbdfecc", "RECONCILE_SELECTION_REFERENCES_LEGACY_JOIN_PG_SQL", c["RECONCILE_SELECTION_REFERENCES_LEGACY_JOIN_PG_SQL"])
    add(rel, "learning:write:01cf460d66f64b00", "RECONCILE_SELECTION_REFERENCE_UPDATE_PG_SQL", c["RECONCILE_SELECTION_REFERENCE_UPDATE_PG_SQL"])
    add(rel, "learning:read:38312d076b7549dc", "SELECTION_READY_REFERENCE_COVERAGE_PG_SQL", c["SELECTION_READY_REFERENCE_COVERAGE_PG_SQL"])
    add(rel, "learning:read:e6526c2bf7a8170f", "STRATEGY_READY_MATRIX_COVERAGE_PG_SQL", c["STRATEGY_READY_MATRIX_COVERAGE_PG_SQL"])
    add(rel, "learning:read:6bc4d1655432f003", "PERSIST_PREVIOUS_ROUTING_ROWS_PG_SQL", c["PERSIST_PREVIOUS_ROUTING_ROWS_PG_SQL"])
    # Persist path
    add(rel, "learning:read:e65950f204289deb", "PERSIST_READ_MATRIX_RUN_PG_SQL", c["PERSIST_READ_MATRIX_RUN_PG_SQL"])
    add(rel, "learning:read:02e5bc4ac8f80553", "PERSIST_VERIFY_REGIME_COVERAGE_PG_SQL", c["PERSIST_VERIFY_REGIME_COVERAGE_PG_SQL"])
    add(rel, "learning:write:b823bab2ee2d1d5a", "PERSIST_ACQUIRE_STAGING_LEASE_PG_SQL", c["PERSIST_ACQUIRE_STAGING_LEASE_PG_SQL"])
    add(rel, "learning:write:0a86f96aafabf334", "PERSIST_CLEANUP_STALE_STAGING_REFS_PG_SQL", c["PERSIST_CLEANUP_STALE_STAGING_REFS_PG_SQL"])
    add(rel, "learning:write:704238d136c2db6c", "PERSIST_CLEANUP_STALE_STAGING_MATRIX_PG_SQL", c["PERSIST_CLEANUP_STALE_STAGING_MATRIX_PG_SQL"])
    add(rel, "learning:write:7bd41ee08d56e700", "STAGING_WRITER_HEARTBEAT_PG_SQL", c["STAGING_WRITER_HEARTBEAT_PG_SQL"])
    add(rel, "learning:write:eced301b3ab74d3d", "PERSIST_STAGE_REFERENCE_INSERT_PG_SQL", c["PERSIST_STAGE_REFERENCE_INSERT_PG_SQL"])
    add(rel, "learning:write:003e06b80e812e66", "STAGE_MATRIX_BULK_INSERT_PG_SQL", c["STAGE_MATRIX_BULK_INSERT_PG_SQL"])
    add(rel, "learning:read:94a77b6aeffaa28e", "PERSIST_STAGING_COVERAGE_COUNTS_PG_SQL", c["PERSIST_STAGING_COVERAGE_COUNTS_PG_SQL"])
    add(rel, "learning:write:103b8234763ea77d", "STAGING_MARK_VALIDATED_PG_SQL", c["STAGING_MARK_VALIDATED_PG_SQL"])
    add(rel, "learning:read:32eb422f028e0d45", "STAGING_READ_RECEIPT_PG_SQL", c["STAGING_READ_RECEIPT_PG_SQL"])
    add(rel, "learning:read:3a9dcda67a45113f", "PERSIST_VALIDATED_ATTEMPT_PROBE_PG_SQL", c["PERSIST_VALIDATED_ATTEMPT_PROBE_PG_SQL"])
    add(
        rel,
        "learning:write:4818c874305e9a6a",
        "PERSIST_CUTOVER_DELETE_MATRIX_PG_SQL",
        c["PERSIST_CUTOVER_DELETE_MATRIX_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:write:4818c874305e9a6a"]["raw_sql"].replace(
            "${validatedAttempt}", frags["selection_ref.d1_persist_validated_attempt"]
        ),
    )
    add(
        rel,
        "learning:write:ba1752849c989250",
        "PERSIST_CUTOVER_DELETE_REFS_PG_SQL",
        c["PERSIST_CUTOVER_DELETE_REFS_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:write:ba1752849c989250"]["raw_sql"].replace(
            "${validatedAttempt}", frags["selection_ref.d1_persist_validated_attempt"]
        ),
    )
    add(rel, "learning:write:0db65616e1f63120", "PERSIST_CUTOVER_INSERT_REFS_PG_SQL", c["PERSIST_CUTOVER_INSERT_REFS_PG_SQL"])
    add(rel, "learning:write:1cac6875e18d5d63", "PERSIST_CUTOVER_INSERT_MATRIX_PG_SQL", c["PERSIST_CUTOVER_INSERT_MATRIX_PG_SQL"])
    add(rel, "learning:write:860e0814e4db2bce", "PERSIST_CUTOVER_UPSERT_RUN_READY_PG_SQL", c["PERSIST_CUTOVER_UPSERT_RUN_READY_PG_SQL"])
    add(rel, "learning:write:6828038d83a6dee3", "PERSIST_CUTOVER_MARK_STAGING_PROMOTED_PG_SQL", c["PERSIST_CUTOVER_MARK_STAGING_PROMOTED_PG_SQL"])
    add(rel, "learning:write:2a31198018b0b999", "CUTOVER_DELETE_PROMOTED_STAGING_MATRIX_PG_SQL", c["CUTOVER_DELETE_PROMOTED_STAGING_MATRIX_PG_SQL"])
    add(rel, "learning:write:58f5ab68d9e58908", "CUTOVER_DELETE_PROMOTED_STAGING_REFS_PG_SQL", c["CUTOVER_DELETE_PROMOTED_STAGING_REFS_PG_SQL"])
    add(rel, "learning:read:2e5bf9dba2c80436", "STAGING_READ_RECEIPT_PG_SQL", c["STAGING_READ_RECEIPT_PG_SQL"])
    add(rel, "learning:write:385723c38a8bf2b6", "PERSIST_MARK_CONCURRENT_IDEMPOTENT_FAILED_PG_SQL", c["PERSIST_MARK_CONCURRENT_IDEMPOTENT_FAILED_PG_SQL"])
    add(rel, "learning:write:5316003d0106b7a9", "PERSIST_DELETE_STAGING_MATRIX_BY_ATTEMPT_PG_SQL", c["PERSIST_DELETE_STAGING_MATRIX_BY_ATTEMPT_PG_SQL"])
    add(rel, "learning:write:5d75199604edb336", "PERSIST_DELETE_STAGING_REFS_BY_ATTEMPT_PG_SQL", c["PERSIST_DELETE_STAGING_REFS_BY_ATTEMPT_PG_SQL"])
    add(rel, "learning:write:5e58c00c63447b88", "STAGING_MARK_FAILED_PG_SQL", c["STAGING_MARK_FAILED_PG_SQL"])
    # Relabel path
    add(rel, "learning:read:04870ca09bb462b5", "RELABEL_READ_MATRIX_RUN_PG_SQL", c["RELABEL_READ_MATRIX_RUN_PG_SQL"])
    add(rel, "learning:write:dc205e10b2fe24a9", "RELABEL_ACQUIRE_STAGING_LEASE_PG_SQL", c["RELABEL_ACQUIRE_STAGING_LEASE_PG_SQL"])
    add(rel, "learning:write:c397e6f87baceb0f", "PERSIST_CLEANUP_STALE_STAGING_MATRIX_PG_SQL", c["PERSIST_CLEANUP_STALE_STAGING_MATRIX_PG_SQL"])
    add(rel, "learning:write:6963270978ccc508", "STAGING_WRITER_HEARTBEAT_PG_SQL", c["STAGING_WRITER_HEARTBEAT_PG_SQL"])
    add(rel, "learning:write:bff0b6ef4fae9141", "STAGE_MATRIX_BULK_INSERT_PG_SQL", c["STAGE_MATRIX_BULK_INSERT_PG_SQL"])
    add(rel, "learning:read:30e1633d86d9b2ac", "RELABEL_STAGING_COVERAGE_COUNTS_PG_SQL", c["RELABEL_STAGING_COVERAGE_COUNTS_PG_SQL"])
    add(rel, "learning:write:c3a97750587f208b", "STAGING_MARK_VALIDATED_PG_SQL", c["STAGING_MARK_VALIDATED_PG_SQL"])
    add(rel, "learning:read:d046a0b9ce608860", "RELABEL_VALIDATED_ATTEMPT_PROBE_PG_SQL", c["RELABEL_VALIDATED_ATTEMPT_PROBE_PG_SQL"])
    add(
        rel,
        "learning:write:68a5f4449211e1a1",
        "RELABEL_CUTOVER_DELETE_MATRIX_PG_SQL",
        c["RELABEL_CUTOVER_DELETE_MATRIX_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:write:68a5f4449211e1a1"]["raw_sql"].replace(
            "${validatedAttempt}", frags["selection_ref.d1_relabel_validated_attempt"]
        ),
    )
    add(rel, "learning:write:b69de55e0ac34c32", "RELABEL_CUTOVER_INSERT_MATRIX_PG_SQL", c["RELABEL_CUTOVER_INSERT_MATRIX_PG_SQL"])
    add(
        rel,
        "learning:write:a8de1d16cd5e1841",
        "RELABEL_CUTOVER_UPDATE_REFS_PG_SQL",
        c["RELABEL_CUTOVER_UPDATE_REFS_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:write:a8de1d16cd5e1841"]["raw_sql"].replace(
            "${validatedAttempt}", frags["selection_ref.d1_relabel_validated_attempt"]
        ),
    )
    add(
        rel,
        "learning:write:edf9dade93cc1716",
        "RELABEL_CUTOVER_UPDATE_MATRIX_RUN_PG_SQL",
        c["RELABEL_CUTOVER_UPDATE_MATRIX_RUN_PG_SQL"],
        d1_sql=inv_by_file[rel]["learning:write:edf9dade93cc1716"]["raw_sql"].replace(
            "${validatedAttempt}", frags["selection_ref.d1_relabel_validated_attempt"]
        ),
    )
    add(rel, "learning:write:2034e4335ea9ac92", "RELABEL_CUTOVER_MARK_STAGING_PROMOTED_PG_SQL", c["RELABEL_CUTOVER_MARK_STAGING_PROMOTED_PG_SQL"])
    add(rel, "learning:write:59ce581eef6924c0", "CUTOVER_DELETE_PROMOTED_STAGING_MATRIX_PG_SQL", c["CUTOVER_DELETE_PROMOTED_STAGING_MATRIX_PG_SQL"])
    add(rel, "learning:read:eb4a48e8894b7167", "STAGING_READ_RECEIPT_PG_SQL", c["STAGING_READ_RECEIPT_PG_SQL"])
    add(rel, "learning:read:fdb62e4172dc313e", "RELABEL_READBACK_REF_CONTRACT_COUNT_PG_SQL", c["RELABEL_READBACK_REF_CONTRACT_COUNT_PG_SQL"])
    add(rel, "learning:write:f346ce16691452be", "STAGING_MARK_FAILED_PG_SQL", c["STAGING_MARK_FAILED_PG_SQL"])

    # ------------------------------------------------------------------
    # 25. worker/src/lib/signalStrengthBuckets.ts (7)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/signalStrengthBuckets.ts"
    c, src = ts_data[rel]
    add(rel, "learning:read:53497d87a610c83d", "READ_ENSEMBLE_PREDICTIONS_FOR_DATE_PG_SQL", c["READ_ENSEMBLE_PREDICTIONS_FOR_DATE_PG_SQL"])
    add(rel, "learning:write:9c729f8c5479eea0", "UPSERT_SIGNAL_STRENGTH_BUCKET_DAILY_PG_SQL", c["UPSERT_SIGNAL_STRENGTH_BUCKET_DAILY_PG_SQL"])
    add(
        rel,
        "learning:read:fa98e2d2a54d984f",
        "buildStoredSummaryForDatesPgSql(2)",
        _render_ts_builder(src, c, "buildStoredSummaryForDatesPgSql", {"placeholders": "$2,$3"}),
        d1_sql=inv_by_file[rel]["learning:read:fa98e2d2a54d984f"]["raw_sql"].replace("${placeholders}", "?,?"),
    )
    add(
        rel,
        "learning:read:31f2bc866bc12fb0",
        "buildPredSummaryForDatesPgSql(2)",
        _render_ts_builder(src, c, "buildPredSummaryForDatesPgSql", {"placeholders": "$2,$3"}),
        d1_sql=inv_by_file[rel]["learning:read:31f2bc866bc12fb0"]["raw_sql"].replace("${placeholders}", "?,?"),
    )
    add(
        rel,
        "learning:read:916507848c023496",
        "buildBackfillDateDiscoveryPgSql(2)",
        _render_ts_builder(src, c, "buildBackfillDateDiscoveryPgSql", {"placeholders": "$1,$2"}),
        d1_sql=inv_by_file[rel]["learning:read:916507848c023496"]["raw_sql"].replace("${placeholders}", "?,?"),
    )
    add(rel, "market:read:400cb9b9ea416754", "RESOLVE_LOOKBACK_SESSION_DATES_PG_SQL", c["RESOLVE_LOOKBACK_SESSION_DATES_PG_SQL"])
    add(rel, "market:read:4ee26aee060a6ea5", "RESOLVE_BACKFILL_CANDIDATE_DATES_PG_SQL", c["RESOLVE_BACKFILL_CANDIDATE_DATES_PG_SQL"])

    # ------------------------------------------------------------------
    # 26. worker/src/lib/strategyNeutralRelabel.ts (14)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/strategyNeutralRelabel.ts"
    c, _ = ts_data[rel]
    add(rel, "market:read:21e8e2abf4486d14", "STRATEGY_NEUTRAL_RELABEL_FLOOR_BUFFER_TRADING_DAYS_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_FLOOR_BUFFER_TRADING_DAYS_PG_SQL"])
    add(rel, "ops:read:108811ebddbecae1", "STRATEGY_NEUTRAL_RELABEL_CANONICAL_PRODUCER_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_CANONICAL_PRODUCER_PG_SQL"])
    add(rel, "learning:read:1ecfde0ba61f33ac", "STRATEGY_NEUTRAL_RELABEL_READY_RUN_HEADER_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_READY_RUN_HEADER_PG_SQL"])
    add(rel, "learning:read:e3003f47631b98d8", "STRATEGY_NEUTRAL_RELABEL_REFERENCE_DELTA_PAGE_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_REFERENCE_DELTA_PAGE_PG_SQL"])
    add(rel, "learning:read:ce49ac8599a93f52", "STRATEGY_NEUTRAL_RELABEL_REFERENCE_SYMBOLS_PAGE_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_REFERENCE_SYMBOLS_PAGE_PG_SQL"])
    add(rel, "learning:read:21e872f20dc9c385", "STRATEGY_NEUTRAL_RELABEL_DISTINCT_STRATEGIES_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_DISTINCT_STRATEGIES_PG_SQL"])
    add(rel, "learning:read:f9d478593d0d3d1b", "STRATEGY_NEUTRAL_RELABEL_REFERENCE_ROWS_PAGE_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_REFERENCE_ROWS_PAGE_PG_SQL"])
    add(rel, "learning:read:ff5d9174a1881d2b", "STRATEGY_NEUTRAL_RELABEL_STREAM_MATRIX_PAGE_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_STREAM_MATRIX_PAGE_PG_SQL"])
    add(rel, "learning:read:f80592014a00f13a", "STRATEGY_NEUTRAL_RELABEL_RESTORE_MATRIX_SUMMARY_PAGE_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_RESTORE_MATRIX_SUMMARY_PAGE_PG_SQL"])
    add(rel, "ops:read:81745bdcfcb53565", "STRATEGY_NEUTRAL_RELABEL_CANONICAL_SCREENER_ARTIFACT_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_CANONICAL_SCREENER_ARTIFACT_PG_SQL"])
    add(rel, "learning:read:82174c1794c63f9a", "STRATEGY_NEUTRAL_RELABEL_SPECS_READONLY_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_SPECS_READONLY_PG_SQL"])
    add(rel, "learning:write:0f85cae7a4ee294a", "STRATEGY_NEUTRAL_RELABEL_MARK_REBUILD_PENDING_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_MARK_REBUILD_PENDING_PG_SQL"])
    add(rel, "learning:write:d4f7c4d235e3ed5b", "STRATEGY_NEUTRAL_RELABEL_UPDATE_DECISION_LOG_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_UPDATE_DECISION_LOG_PG_SQL"])
    add(rel, "learning:write:032bd6121e68a013", "STRATEGY_NEUTRAL_RELABEL_RESTORE_DECISION_LOG_PG_SQL", c["STRATEGY_NEUTRAL_RELABEL_RESTORE_DECISION_LOG_PG_SQL"])

    # ------------------------------------------------------------------
    # 27. worker/src/lib/strategyEvidenceReleasedPendingRecovery.ts (7)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/strategyEvidenceReleasedPendingRecovery.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:f0242a197d43ea3d", "RELEASED_PENDING_RECOVERY_LEDGER_ROW_PG_SQL", c["RELEASED_PENDING_RECOVERY_LEDGER_ROW_PG_SQL"])
    add(rel, "ops:read:fcc94e7b367f84a2", "RELEASED_PENDING_RECOVERY_CANONICAL_HEAD_PG_SQL", c["RELEASED_PENDING_RECOVERY_CANONICAL_HEAD_PG_SQL"])
    add(rel, "learning:read:e951b9a2b4ee813a", "RELEASED_PENDING_RECOVERY_MATRIX_RUN_PG_SQL", c["RELEASED_PENDING_RECOVERY_MATRIX_RUN_PG_SQL"])
    add(rel, "learning:read:ee6c4022abe2158b", "RELEASED_PENDING_RECOVERY_REFERENCE_ROWS_PG_SQL", c["RELEASED_PENDING_RECOVERY_REFERENCE_ROWS_PG_SQL"])
    add(rel, "learning:read:89a0ccbf3591171a", "RELEASED_PENDING_RECOVERY_MATRIX_CELLS_PAGE_PG_SQL", c["RELEASED_PENDING_RECOVERY_MATRIX_CELLS_PAGE_PG_SQL"])
    add(rel, "learning:read:47bd5b0e03387b64", "RELEASED_PENDING_RECOVERY_DAILY_STATS_PG_SQL", c["RELEASED_PENDING_RECOVERY_DAILY_STATS_PG_SQL"])
    add(rel, "learning:read:f6bf32186b47652f", "RELEASED_PENDING_RECOVERY_ACTIVE_POLICY_COUNT_PG_SQL", c["RELEASED_PENDING_RECOVERY_ACTIVE_POLICY_COUNT_PG_SQL"])

    # ------------------------------------------------------------------
    # 28. worker/src/lib/strategyPortfolioMetrics.ts (2 pending; 1 P0 excluded)
    # ------------------------------------------------------------------
    rel = "worker/src/lib/strategyPortfolioMetrics.ts"
    c, _ = ts_data[rel]
    add(rel, "learning:read:8802a8fde590bdc1", "STRATEGY_PORTFOLIO_REWARD_LEDGER_PG_SQL", c["STRATEGY_PORTFOLIO_REWARD_LEDGER_PG_SQL"])
    add(rel, "learning:read:b3b9e8271da44f94", "STRATEGY_PORTFOLIO_DECISION_LOG_PG_SQL", c["STRATEGY_PORTFOLIO_DECISION_LOG_PG_SQL"])

    # Sanity check: 100% of pending inventory keys across all 27 files must be mapped
    expected_keys = {k for fm in inv_by_file.values() for k in fm}
    missing = sorted(expected_keys - set(catalog.keys()))
    extra = sorted(set(catalog.keys()) - expected_keys)
    if missing or extra:
        raise RuntimeError(f"954-b3 catalog mismatch: missing={missing}, extra={extra}")
    return catalog


# ---------------------------------------------------------------------------
# 6. Secondary dynamic variants + runtime schema verification SQL
# ---------------------------------------------------------------------------

def load_b3_secondary_variants(repo_root: Path = REPO_ROOT) -> dict[str, B3DualSql]:
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    frags = extract_b3_source_fragments(repo_root)
    py_envs, ts_data = _build_all_pg_sql_resolvers(repo_root, frags)

    variants: dict[str, B3DualSql] = {}

    # 1-2. model_pool.py weekly_ic_rows without upper/run_date & with upper without run_date
    mp_rel = "ml-controller/routers/model_pool.py"
    mp_inv, _, _ = _extract_file_d1_inventory_map(mp_rel, tables_by_domain, domains_by_table, repo_root)
    mp_raw = mp_inv["learning:read:92af68e272502056"]["raw_sql"]
    mp_env = py_envs[mp_rel]
    variants["learning:variant:model_pool_weekly_ic_open_ended"] = B3DualSql(
        statement_key="learning:variant:model_pool_weekly_ic_open_ended",
        domain="learning",
        file=mp_rel,
        function="_load_weekly_ic_rows",
        symbol="build_weekly_ic_rows_pg_sql(2, has_upper=False, has_run_date=False)",
        direction="read",
        d1_sql=mp_raw
        .replace("{forecast_columns}", frags["model_pool.d1_forecast_columns"])
        .replace("{EXPR}", frags["model_pool.d1_schema_col"], 1)
        .replace("{placeholders}", "?,?")
        .replace("{EXPR}", "", 1)
        .replace("{upper_filter}", "")
        .strip(),
        pg_sql=mp_env["build_weekly_ic_rows_pg_sql"](2, has_upper=False, has_run_date=False).strip(),
        dynamic=True,
    )
    variants["learning:variant:model_pool_weekly_ic_bounded_no_run_date"] = B3DualSql(
        statement_key="learning:variant:model_pool_weekly_ic_bounded_no_run_date",
        domain="learning",
        file=mp_rel,
        function="_load_weekly_ic_rows",
        symbol="build_weekly_ic_rows_pg_sql(3, has_upper=True, has_run_date=False)",
        direction="read",
        d1_sql=mp_raw
        .replace("{forecast_columns}", frags["model_pool.d1_forecast_columns"])
        .replace("{EXPR}", frags["model_pool.d1_schema_col"], 1)
        .replace("{placeholders}", "?,?,?")
        .replace("{EXPR}", " AND prediction_date < ?", 1)
        .replace("{upper_filter}", "")
        .strip(),
        pg_sql=mp_env["build_weekly_ic_rows_pg_sql"](3, has_upper=True, has_run_date=False).strip(),
        dynamic=True,
    )

    # 3-4. l4_opb_replay_dispatch.py legacy 11-col and 12-col receipt inserts
    opb_rel = "ml-controller/services/l4_opb_replay_dispatch.py"
    opb_env = py_envs[opb_rel]
    base_cols = tuple(frags["l4_opb_replay.run_columns"])
    cols_12 = base_cols + ("warm_start_json",)
    variants["learning:variant:l4_opb_replay_receipt_11cols"] = B3DualSql(
        statement_key="learning:variant:l4_opb_replay_receipt_11cols",
        domain="learning",
        file=opb_rel,
        function="write_run_receipt.insert",
        symbol="build_opb_replay_run_receipt_insert_pg_sql(11 cols)",
        direction="write",
        d1_sql=f"INSERT INTO l4_opb_arm_replay_runs_v1({','.join(base_cols)}) VALUES({','.join('?' for _ in base_cols)}) ON CONFLICT(business_date,execution_id) DO NOTHING",
        pg_sql=opb_env["build_opb_replay_run_receipt_insert_pg_sql"](base_cols).strip(),
        dynamic=True,
    )
    variants["learning:variant:l4_opb_replay_receipt_12cols"] = B3DualSql(
        statement_key="learning:variant:l4_opb_replay_receipt_12cols",
        domain="learning",
        file=opb_rel,
        function="write_run_receipt.insert",
        symbol="build_opb_replay_run_receipt_insert_pg_sql(12 cols)",
        direction="write",
        d1_sql=f"INSERT INTO l4_opb_arm_replay_runs_v1({','.join(cols_12)}) VALUES({','.join('?' for _ in cols_12)}) ON CONFLICT(business_date,execution_id) DO NOTHING",
        pg_sql=opb_env["build_opb_replay_run_receipt_insert_pg_sql"](cols_12).strip(),
        dynamic=True,
    )

    # 5. entryModelReplay.ts no-optional-filters cases query
    emr_rel = "worker/src/lib/entryModelReplay.ts"
    emr_inv, _, _ = _extract_file_d1_inventory_map(emr_rel, tables_by_domain, domains_by_table, repo_root)
    emr_c, emr_src = ts_data[emr_rel]
    emr_base_d1 = " AND ".join(
        [
            "dr.date >= ?",
            "dr.date <= ?",
            "COALESCE(dr.recommendation_lane, 'tradable') = 'tradable'",
            "dr.eligible_for_pending_buy = 1",
        ]
    )
    emr_base_pg = " AND ".join(
        [
            "dr.date >= $1",
            "dr.date <= $2",
            "COALESCE(dr.recommendation_lane, 'tradable') = 'tradable'",
            "dr.eligible_for_pending_buy = 1",
        ]
    )
    variants["core:variant:entry_model_replay_cases_unfiltered"] = B3DualSql(
        statement_key="core:variant:entry_model_replay_cases_unfiltered",
        domain="core",
        file=emr_rel,
        function="loadEntryModelReplayCasesFromD1",
        symbol="buildEntryModelReplayCasesPgSql({})",
        direction="read",
        d1_sql=emr_inv["core:read:d9a15eb1a112268c"]["raw_sql"].replace("${where.join(' AND ')}", emr_base_d1).strip(),
        pg_sql=_render_ts_builder(
            emr_src,
            emr_c,
            "buildEntryModelReplayCasesPgSql",
            {"where.join(' AND ')": emr_base_pg, "pLimit": "$3"},
        ),
        dynamic=True,
    )

    # 6. eveningChainEvidenceClosure.ts 3-head frontier closure
    ec_rel = "worker/src/lib/eveningChainEvidenceClosure.ts"
    ec_inv, _, _ = _extract_file_d1_inventory_map(ec_rel, tables_by_domain, domains_by_table, repo_root)
    ec_c, ec_src = ts_data[ec_rel]
    variants["learning:variant:evening_chain_formal_frontier_3heads"] = B3DualSql(
        statement_key="learning:variant:evening_chain_formal_frontier_3heads",
        domain="learning",
        file=ec_rel,
        function="buildFormalFrontierClosureSql",
        symbol="buildFormalFrontierClosurePgSql(3)",
        direction="read",
        d1_sql=ec_inv["learning:read:47b246e5ee287d0d"]["raw_sql"]
        .replace("${values}", "(?, ?), (?, ?), (?, ?)")
        .replace("${SUMMARY_USABLE}", frags["matrix_run_summary.usable_inline_mr"])
        .strip(),
        pg_sql=_render_ts_builder(
            ec_src,
            ec_c,
            "buildFormalFrontierClosurePgSql",
            {
                "values": "($1::text, $2::text), ($3::text, $4::text), ($5::text, $6::text)",
                "pAff1": "$7",
                "pAff2": "$8",
                "pAff3": "$9",
                "summaryUsable": frags["matrix_run_summary.usable_inline_mr"],
            },
        ),
        dynamic=True,
    )

    # 7. entryModelReplay.ts runtime DDL PG schema verifier (system_meta)
    variants["system_meta:variant:entry_model_replay_pg_schema_check"] = B3DualSql(
        statement_key="system_meta:variant:entry_model_replay_pg_schema_check",
        domain="system_meta",
        file=emr_rel,
        function="ensureEntryModelReplayReportTablePg",
        symbol="ENTRY_MODEL_REPLAY_VERIFY_PG_SCHEMA_SQL",
        direction="read",
        d1_sql="SELECT name FROM sqlite_master WHERE type IN ('table', 'index') AND name IN (SELECT value FROM json_each(?))",
        pg_sql=emr_c["ENTRY_MODEL_REPLAY_VERIFY_PG_SCHEMA_SQL"].strip(),
        dynamic=False,
    )

    return variants


# ---------------------------------------------------------------------------
# 7. Standalone PG lock SQLs (7 lock_timeout + 7 advisory + 2 FOR SHARE + 13 FOR UPDATE = 29 exports)
# ---------------------------------------------------------------------------

def load_b3_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Return every standalone PG lock_timeout, advisory-lock, FOR SHARE, and FOR UPDATE SQL in 954-b3."""
    frags = extract_b3_source_fragments(repo_root)
    py_envs, ts_data = _build_all_pg_sql_resolvers(repo_root, frags)

    ga_env = py_envs["ml-controller/services/ga_production_shadow_service.py"]
    oof_env = py_envs["ml-controller/services/l4_oof_lifecycle.py"]
    pnoa_env = py_envs["ml-controller/services/paired_nav_orphan_archive.py"]
    pnjf_c, _ = ts_data["worker/src/lib/pairedNavJournalFrontier.ts"]
    rpcs_c, _ = ts_data["worker/src/lib/retentionPredictionColdStats.ts"]
    sre_c, _ = ts_data["worker/src/lib/selectionReferenceEvidence.ts"]
    snr_c, _ = ts_data["worker/src/lib/strategyNeutralRelabel.ts"]

    return {
        # ga_production_shadow_service.py (3)
        "ga_shadow.lock_timeout": ga_env["GA_SHADOW_LOCK_TIMEOUT_PG_SQL"].strip(),
        "ga_shadow.advisory_lock": ga_env["GA_SHADOW_ADVISORY_LOCK_PG_SQL"].strip(),
        "ga_shadow.row_lock_candidate": ga_env["GA_SHADOW_ROW_LOCK_CANDIDATE_PG_SQL"].strip(),
        # l4_oof_lifecycle.py (3)
        "l4_oof.lock_timeout": oof_env["L4_OOF_LIFECYCLE_LOCK_TIMEOUT_PG_SQL"].strip(),
        "l4_oof.advisory_lock": oof_env["L4_OOF_LIFECYCLE_ADVISORY_LOCK_PG_SQL"].strip(),
        "l4_oof.row_lock_cohort": oof_env["L4_OOF_LIFECYCLE_ROW_LOCK_COHORT_PG_SQL"].strip(),
        # paired_nav_orphan_archive.py (4)
        "paired_nav_orphan.lock_timeout": pnoa_env["PAIRED_NAV_ORPHAN_LOCK_TIMEOUT_PG_SQL"].strip(),
        "paired_nav_orphan.advisory_lock": pnoa_env["PAIRED_NAV_ORPHAN_ADVISORY_LOCK_PG_SQL"].strip(),
        "paired_nav_orphan.guard_archive_for_share": pnoa_env["PAIRED_NAV_ORPHAN_GUARD_ARCHIVE_FOR_SHARE_PG_SQL"].strip(),
        "paired_nav_orphan.row_lock_parts": pnoa_env["PAIRED_NAV_ORPHAN_ROW_LOCK_PARTS_PG_SQL"].strip(),
        # pairedNavJournalFrontier.ts (3)
        "paired_nav_journal.lock_timeout": pnjf_c["PAIRED_NAV_JOURNAL_FRONTIER_LOCK_TIMEOUT_PG_SQL"].strip(),
        "paired_nav_journal.advisory_lock": pnjf_c["PAIRED_NAV_JOURNAL_FRONTIER_ADVISORY_LOCK_PG_SQL"].strip(),
        "paired_nav_journal.lock_for_share": pnjf_c["PAIRED_NAV_JOURNAL_FRONTIER_LOCK_FOR_SHARE_PG_SQL"].strip(),
        # retentionPredictionColdStats.ts (3)
        "retention_cold_stats.lock_timeout": rpcs_c["RETENTION_PREDICTION_COLD_STATS_LOCK_TIMEOUT_PG_SQL"].strip(),
        "retention_cold_stats.advisory_lock": rpcs_c["RETENTION_PREDICTION_COLD_STATS_ADVISORY_LOCK_PG_SQL"].strip(),
        "retention_cold_stats.row_lock": rpcs_c["RETENTION_PREDICTION_COLD_STATS_ROW_LOCK_PG_SQL"].strip(),
        # selectionReferenceEvidence.ts (9)
        "selection_evidence.lock_timeout": sre_c["SELECTION_EVIDENCE_LOCK_TIMEOUT_PG_SQL"].strip(),
        "selection_evidence.advisory_lock": sre_c["SELECTION_EVIDENCE_ADVISORY_LOCK_PG_SQL"].strip(),
        "selection_evidence.row_lock_staging_run": sre_c["SELECTION_EVIDENCE_ROW_LOCK_STAGING_RUN_PG_SQL"].strip(),
        "selection_evidence.row_lock_matrix_run": sre_c["SELECTION_EVIDENCE_ROW_LOCK_MATRIX_RUN_PG_SQL"].strip(),
        "selection_evidence.row_lock_matrix_cells": sre_c["SELECTION_EVIDENCE_ROW_LOCK_MATRIX_CELLS_PG_SQL"].strip(),
        "selection_evidence.row_lock_reference_rows": sre_c["SELECTION_EVIDENCE_ROW_LOCK_REFERENCE_ROWS_PG_SQL"].strip(),
        "selection_evidence.row_lock_staging_refs": sre_c["SELECTION_EVIDENCE_ROW_LOCK_STAGING_REFS_PG_SQL"].strip(),
        "selection_evidence.row_lock_staging_matrix": sre_c["SELECTION_EVIDENCE_ROW_LOCK_STAGING_MATRIX_PG_SQL"].strip(),
        "selection_evidence.row_lock_single_ref": sre_c["SELECTION_EVIDENCE_ROW_LOCK_SINGLE_REF_PG_SQL"].strip(),
        # strategyNeutralRelabel.ts (4)
        "strategy_neutral_relabel.lock_timeout": snr_c["STRATEGY_NEUTRAL_RELABEL_LOCK_TIMEOUT_PG_SQL"].strip(),
        "strategy_neutral_relabel.lock_grid_repair": snr_c["STRATEGY_NEUTRAL_RELABEL_LOCK_GRID_REPAIR_PG_SQL"].strip(),
        "strategy_neutral_relabel.row_lock_decision_log": snr_c["STRATEGY_NEUTRAL_RELABEL_ROW_LOCK_DECISION_LOG_PG_SQL"].strip(),
        "strategy_neutral_relabel.row_lock_rebuild_run": snr_c["STRATEGY_NEUTRAL_RELABEL_ROW_LOCK_REBUILD_RUN_PG_SQL"].strip(),
    }


def build_b3_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build `(d1_sql, pg_sql)` pairs for SPEC #7 SHA-256 lockfile verification."""
    entries: dict[str, tuple[str, str]] = {}
    for k, spec in sorted(load_all_b3_dual_sql(repo_root).items()):
        entries[k] = (spec.d1_sql, spec.pg_sql)
    for k, spec in sorted(load_b3_secondary_variants(repo_root).items()):
        entries[k] = (spec.d1_sql, spec.pg_sql)
    for k, lock_sql in sorted(load_b3_lock_sql(repo_root).items()):
        entries[f"lock:{k}"] = ("-- pg_only_lock --", lock_sql)
    json_patch_mig = repo_root / "scripts/cloudsql/pg_migrations/sv_compat/0002_add_sqlite_json_patch.sql"
    entries["compat:0002_add_sqlite_json_patch"] = (
        "-- sqlite_builtin_json_patch --",
        json_patch_mig.read_text(encoding="utf-8").strip(),
    )
    return entries


if __name__ == "__main__":
    cat = load_all_b3_dual_sql(REPO_ROOT)
    var = load_b3_secondary_variants(REPO_ROOT)
    locks = load_b3_lock_sql(REPO_ROOT)
    errs = audit_b3_non_domain_sql(REPO_ROOT)
    print(
        json.dumps(
            {
                "primary_statements": len(cat),
                "secondary_variants": len(var),
                "lock_statements": len(locks),
                "non_domain_errors": errs,
            },
            indent=2,
        )
    )
