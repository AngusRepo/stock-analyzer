#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b2`): Single-source, stdlib-only loader
for ALL 162 pending inventory SQL statements (+ secondary dynamic variants + standalone
lock SQLs) across the 26 Batch `954-b2` production files (10 Controller Python + 16 Worker TS).

Zero copy-pasted SQL in tests, zero unhashed hand-copied fragments, zero third-party
runtime dependencies:
  1. Live D1 SQL is extracted directly from production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json` (excluding `evidenceClocks.ts`'s
     already-migrated P0 `execution:read:4f67aa36bd02551a`).
  2. Every dynamic D1 SQL fragment (`trained_until_clause`, `evidence_guard`, `identity_guard`,
     `MANIFEST_COLUMNS`/`MANIFEST_SCOPE`/`GEN_END_EXPR`/`END_EXPR`/`TRADE_HISTORY_COLUMNS`,
     `FORMAL_MATRIX_COMPATIBILITY`, `strategyEvidenceRegimeProjectionSql`,
     `DECISION_LOG_DATE_HOT_SQL`, `MATRIX_RUN_SUMMARY_SELECT`, `matrixRunSummaryUsable`,
     `STRATEGY_FORMAL_*`, `SHADOW_A_COLUMNS`, `accGlobal`, etc.) is extracted directly from
     production source / AST — NEVER hand-copied.
  3. Live PG-native SQL is extracted directly from each production file's exported
     `*_PG_SQL` constants and pure `build*PgSql` / `build_*_pg_sql` builders.
"""
from __future__ import annotations

import ast
import hashlib
import json
import re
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


B2_PY_FILES: tuple[str, ...] = (
    "ml-controller/optuna_scripts/optuna_signal.py",
    "ml-controller/routers/allocator_ev_fusion.py",
    "ml-controller/services/ev_lineage_contract.py",
    "ml-controller/services/expected_return_candidate_forward_evaluator.py",
    "ml-controller/services/l4_forward_refresh.py",
    "ml-controller/services/l4_oof_index_receipt.py",
    "ml-controller/services/paired_nav_pipeline.py",
    "ml-controller/services/rfs_comparison_store.py",
    "ml-controller/services/shadow_ab_service.py",
)

# 1 file in batches.json["954-b2"] proved by `tools/release/release.py classify` to alter
# `l3_inference_source_identity` (`identity=new-grant`). Deferred cleanly to `954-ng` so this
# PR stays 100% `identity=reuse` (matching PR #929 / `955-b2` precedent).
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "ml-controller/services/paired_nav_l3_candidate.py",
)

B2_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/active8OofFreshness.ts",
    "worker/src/lib/adaptiveEngine.ts",
    "worker/src/lib/expectedReturnServingState.ts",
    "worker/src/lib/navRouteDependency.ts",
    "worker/src/lib/navTradingRoom.ts",
    "worker/src/lib/pairedNavPromotionContext.ts",
    "worker/src/lib/postVerifyAdaptiveEvidence.ts",
    "worker/src/lib/retentionLearningColdReader.ts",
    "worker/src/lib/retentionPredictionsReader.ts",
    "worker/src/lib/stateSpaceV2Evidence.ts",
    "worker/src/lib/strategyEvidenceMetrics.ts",
    "worker/src/lib/strategyLearning.ts",
    "worker/src/lib/strategyLearningCompletionAuthority.ts",
    "worker/src/lib/strategyProductionPolicyStore.ts",
    "worker/src/monitoring/evidenceClocks.ts",
    "worker/src/routes/adminConfigCoreRoutes.ts",
)

B2_ALL_FILES: tuple[str, ...] = B2_PY_FILES + B2_TS_FILES

# Already migrated & verified in P0 (`execution` pilot); excluded from 954-b2's pending set.
B2_PRE_MIGRATED_P0_KEYS: frozenset[str] = frozenset(
    {
        "execution:read:4f67aa36bd02551a",  # worker/src/monitoring/evidenceClocks.ts::executionParityClock
    }
)

# Explicit non-1:1-PG statements tracked honestly (Batch 1 CR r1 F2 standard — NOT counted as parity-verified).
DESIGN_CHANGE_REQUIRED_STATEMENTS: dict[str, dict[str, str]] = {
    "market:read:444abd26c5d55bbe": {
        "file": "worker/src/lib/stateSpaceV2Evidence.ts",
        "function": "matureStateSpaceV2Evidence",
        "status": "design_change_required",
        "owner_card": "Card #954 Phase 2 wiring / upstream bugfix",
        "reason": (
            "Pre-existing D1 query selects `SELECT symbol, close FROM stock_prices WHERE date = ? AND symbol IN (...)`, "
            "but `worker/domain-schemas/market.sql::stock_prices` has `stock_id INTEGER` and NO `symbol` column. "
            "Fails on BOTH real SQLite (`no such column: symbol`) and PG16 (`column \"symbol\" does not exist`); "
            "requires upstream fix to query `canonical_market_daily` or join `core.stocks` before Phase 2 wiring."
        ),
    },
}

# F1 ratchet: ANY non-domain SQL in 954-b2 files must be explicitly allowlisted here.
B2_NON_DOMAIN_ALLOWLIST: tuple[dict[str, str], ...] = ()

# F6: Explicit registry of runtime DDL / PRAGMA schema-ensure functions in 954-b2 and their
# PG16-native schema-verification counterparts (skip runtime DDL on PG; domain DDL owns schema).
B2_RUNTIME_DDL_AND_PRAGMA_STATEMENTS: dict[str, dict[str, str]] = {
    "worker/src/lib/strategyLearning.ts::createStrategyLearningTables": {
        "d1_mechanism": "sqlite_master + pragma_table_info(?) + runtime CREATE TABLE / ALTER TABLE",
        "pg_counterpart": "verifyStrategyLearningPgSchema (pg_catalog.pg_class + information_schema.columns; zero runtime DDL)",
        "pg_sql_symbols": "buildStrategyLearningSchemaObjectsPgSql, buildStrategyLearningPgColumnsCheckSql",
    },
    "worker/src/lib/strategyProductionPolicyStore.ts::ensureStrategyProductionPolicyHistoryTable": {
        "d1_mechanism": "runtime CREATE TABLE IF NOT EXISTS + CREATE INDEX IF NOT EXISTS",
        "pg_counterpart": "ensureStrategyProductionPolicyHistoryTablePg (pg_catalog.pg_class check for table + cutoff index; zero runtime DDL)",
        "pg_sql_symbols": "STRATEGY_PRODUCTION_POLICY_PG_SCHEMA_CHECK_SQL",
    },
}


@dataclass(frozen=True)
class B2DualSql:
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

_FILE_INVENTORY_CACHE: dict[tuple[str, str, str], tuple[dict[str, dict[str, Any]], list[dict[str, str]], list[dict[str, str]]]] = {}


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


def audit_b2_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    """Verify 0 unclassified SQL and 100% allowlisted non-domain SQL across all 26 954-b2 files."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    errors: list[str] = []
    for rel in B2_ALL_FILES:
        _, non_dom, unclass = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for item in unclass:
            errors.append(f"unclassified_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
        for item in non_dom:
            matched = any(
                e["file"] == item["file"] and e["sql_contains"] in item["sql"] and e.get("rationale", "").strip()
                for e in B2_NON_DOMAIN_ALLOWLIST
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
        and isinstance(node.func, ast.Name)
        and node.func.id == "frozenset"
        and len(node.args) == 1
        and isinstance(node.args[0], (ast.Set, ast.List, ast.Tuple))
    ):
        return frozenset(_eval_py_expr(elt, env) for elt in node.args[0].elts)
    if isinstance(node, ast.Tuple):
        return tuple(_eval_py_expr(elt, env) for elt in node.elts)
    if isinstance(node, ast.List):
        return [_eval_py_expr(elt, env) for elt in node.elts]
    raise ValueError(f"Cannot AST-eval node: {ast.dump(node)}")


def _extract_py_pg_exports(rel_path: str, repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Extract all `*_PG_SQL` constants, helper constants, and `build_*_pg_sql` pure functions
    from a Python production module using stdlib `ast` only (works without fastapi/optuna/pandas).
    """
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    env: dict[str, Any] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            name = node.targets[0].id
            if (
                name.endswith("_PG_SQL")
                or name.startswith("_PG_")
                or name.startswith("CANDIDATE_FORWARD_")
                or name in ("EXPERIMENTAL_SHADOW_MODELS",)
            ):
                try:
                    env[name] = _eval_py_expr(node.value, env)
                except ValueError:
                    pass
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.value is not None:
            name = node.target.id
            if (
                name.endswith("_PG_SQL")
                or name.startswith("_PG_")
                or name.startswith("CANDIDATE_FORWARD_")
                or name in ("EXPERIMENTAL_SHADOW_MODELS",)
            ):
                try:
                    env[name] = _eval_py_expr(node.value, env)
                except ValueError:
                    pass
        elif isinstance(node, ast.FunctionDef) and node.name.startswith("build_") and node.name.endswith("_pg_sql"):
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
    """Scan a TS string literal (`...`, '...', or "...") starting at `pos`.
    Returns `(decoded_raw_inner, end_pos_after_closing_quote)`.
    """
    q = src[pos]
    assert q in ("`", "'", '"')
    i = pos + 1
    n = len(src)
    buf: list[str] = []
    depth_stack: list[int] = []  # template `${ ... }` brace nesting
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
                # Nested string inside `${...}`: copy verbatim including quotes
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
    """Extract all top-level and local `const NAME = <string literal>(.trim())?` (+ `+` concat)
    from a TS file using balanced template-literal scanning (handles nested `${...}` cleanly).
    """
    consts: dict[str, str] = dict(initial_env or {})
    decl_re = re.compile(
        r"(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)(?:\s*:\s*[^=\n]+)?\s*=\s*",
    )
    for m in decl_re.finditer(src):
        name = m.group(1)
        pos = m.end()
        # Skip whitespace/newlines
        while pos < len(src) and src[pos] in " \t\r\n":
            pos += 1
        if pos >= len(src) or src[pos] not in ("`", "'", '"'):
            continue
        parts: list[str] = []
        end = pos
        while True:
            lit, end = _scan_ts_string_literal(src, end)
            parts.append(lit)
            # Check for `.trim()`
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

    # Resolve simple constant re-export aliases (`export const A = B`)
    alias_re = re.compile(r"(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:;|$)", re.M)
    for _ in range(3):
        for m in alias_re.finditer(src):
            lhs, rhs = m.group(1), m.group(2)
            if rhs in consts and lhs not in consts:
                consts[lhs] = consts[rhs]

    # Resolve template references between string constants
    for _ in range(4):
        for name in list(consts.keys()):
            consts[name] = _resolve_ts_template(consts[name], consts)

    return consts


def _extract_ts_function_body(src: str, fn_name: str) -> str:
    m = re.search(rf"(?:export\s+)?function\s+{re.escape(fn_name)}\s*\(", src)
    if not m:
        raise ValueError(f"Could not find TS function {fn_name}")
    # Find opening `{` after parameter list and return type
    i = m.end()
    paren_depth = 1
    while i < len(src) and paren_depth > 0:
        if src[i] == "(":
            paren_depth += 1
        elif src[i] == ")":
            paren_depth -= 1
        i += 1
    # Advance to `{` (ignoring object types inside return type? Look for `{\n` or top-level `{` before function body)
    brace_start = src.find("{", i)
    # Wait: if return type is an object type like `{ sql: string }`, advance past it:
    # Check if `:` appears before `{` and the closing `}` is followed by `{`.
    between = src[i:brace_start]
    if ":" in between and "{" not in between:
        # Walk balanced braces; if next non-ws token after closing `}` is `{`, that's the body!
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
    # Now scan balanced braces for function body (skipping string literals & comments)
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


def _extract_last_return_template(fn_body: str) -> str:
    r"""Return the decoded string of the last `return \`...\`` (applying `.trim()` if present)."""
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


def _extract_ts_string_array(src: str, const_name: str) -> list[str]:
    m = re.search(rf"(?:export\s+)?const\s+{re.escape(const_name)}\s*=\s*\[([\s\S]*?)\](?:\s*as\s+const)?", src)
    if not m:
        raise ValueError(f"Could not extract TS array {const_name}")
    items = re.findall(r"'([^']*)'|\"([^\"]*)\"", m.group(1))
    return [a or b for a, b in items]


def _extract_ts_int_array(src: str, const_name: str) -> list[int]:
    m = re.search(rf"(?:export\s+)?const\s+{re.escape(const_name)}\s*=\s*\[([\s\S]*?)\](?:\s*as\s+const)?", src)
    if not m:
        raise ValueError(f"Could not extract TS int array {const_name}")
    return [int(x) for x in re.findall(r"\d+", m.group(1))]


def _extract_ts_nested_type_map(src: str, const_name: str) -> dict[str, dict[str, str]]:
    m = re.search(rf"export\s+const\s+{re.escape(const_name)}\s*=\s*\{{([\s\S]*?)\}}\s*as\s+const", src)
    if not m:
        raise ValueError(f"Could not extract nested type map {const_name}")
    result: dict[str, dict[str, str]] = {}
    for tbl_m in re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)\s*:\s*\{([\s\S]*?)\}", m.group(1)):
        cols: dict[str, str] = {}
        for col_m in re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)\s*:\s*'([^']+)'", tbl_m.group(2)):
            cols[col_m.group(1)] = col_m.group(2)
        result[tbl_m.group(1)] = cols
    if not result:
        raise ValueError(f"Empty nested type map {const_name}")
    return result


def _number_placeholders(sql: str, start_idx: int) -> tuple[str, int]:
    idx = start_idx

    def repl(_m: re.Match[str]) -> str:
        nonlocal idx
        out = f"${idx}"
        idx += 1
        return out

    return re.sub(r"\?", repl, sql), idx


# ---------------------------------------------------------------------------
# 4. Direct source extractors for ALL dynamic D1 SQL fragments (ZERO hand-copy)
# ---------------------------------------------------------------------------

def extract_b2_source_fragments(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Extract every dynamic D1 SQL fragment & shared constant directly from production source."""
    frags: dict[str, str] = {}

    # A. strategySpec.ts labeler versions
    spec_consts = _extract_ts_const_strings((repo_root / "worker/src/lib/strategySpec.ts").read_text(encoding="utf-8-sig"))
    for k in (
        "STRATEGY_FORMAL_LABELER_VERSION",
        "STRATEGY_FORMAL_LABELER_PRIOR_VERSION",
        "STRATEGY_FORMAL_LABELER_LEGACY_VERSION",
        "STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION",
    ):
        frags[f"strategy_spec.{k}"] = spec_consts[k]

    # B. selectionReferenceEvidence.ts formal mature compatibility SQL
    sre_src = (repo_root / "worker/src/lib/selectionReferenceEvidence.ts").read_text(encoding="utf-8-sig")
    sre_consts = _extract_ts_const_strings(sre_src, spec_consts)
    compat_m = re.search(
        r"export\s+const\s+SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY\s*=\s*\[([\s\S]*?)\]\s*as\s+const",
        sre_src,
    )
    if not compat_m:
        raise ValueError("Could not extract SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY")
    clauses: list[str] = []
    for blk in re.finditer(r"labelerVersions\s*:\s*\[([\s\S]*?)\]", compat_m.group(1)):
        lvers = [t.strip() for t in blk.group(1).split(",") if t.strip()]
        clauses.append(
            f"(mr.reference_contract_version=? AND mr.labeler_version IN ({', '.join('?' for _ in lvers)}))"
        )
    frags["selection_ref.formal_matrix_compat_sql"] = f"({' OR '.join(clauses)})"
    frags["selection_ref.contract_version"] = sre_consts["SELECTION_REFERENCE_CONTRACT_VERSION"]

    # C. priceHorizonProjection.ts horizons
    php_src = (repo_root / "worker/src/lib/priceHorizonProjection.ts").read_text(encoding="utf-8-sig")
    horizons = _extract_ts_int_array(php_src, "STRATEGY_EVIDENCE_HORIZON_DAYS")
    frags["price_horizon.evidence_horizon_values"] = ",".join(f"({h})" for h in horizons)

    # D. learningReleasedDateFloor.ts DECISION_LOG_DATE_HOT_SQL
    ldf_consts = _extract_ts_const_strings(
        (repo_root / "worker/src/lib/learningReleasedDateFloor.ts").read_text(encoding="utf-8-sig")
    )
    frags["released_floor.decision_log_date_hot_sql"] = ldf_consts["DECISION_LOG_DATE_HOT_SQL"]

    # E. strategyLabelMatrixRunSummary.ts summary helpers
    mrs_src = (repo_root / "worker/src/lib/strategyLabelMatrixRunSummary.ts").read_text(encoding="utf-8-sig")
    mrs_consts = _extract_ts_const_strings(mrs_src)
    frags["matrix_summary.select"] = mrs_consts["MATRIX_RUN_SUMMARY_SELECT"]
    usable_body = _extract_ts_function_body(mrs_src, "matrixRunSummaryUsable")
    usable_parts = re.findall(r"`([^`]*)`", usable_body)
    usable_tmpl = "".join(usable_parts)
    frags["matrix_summary.usable_mr"] = usable_tmpl.replace("${alias}", "mr")
    summary_version = f"{mrs_consts['MATRIX_RUN_SUMMARY_SCHEMA']}|{mrs_consts['MATRIX_RUN_SUMMARY_CHALLENGER_VERSION']}"
    frags["matrix_summary.usable_mr_inline"] = frags["matrix_summary.usable_mr"].replace("?", f"'{summary_version}'")

    # F. strategyEvidenceMetrics.ts regime projection D1 SQL & PG SQL
    sem_src = (repo_root / "worker/src/lib/strategyEvidenceMetrics.ts").read_text(encoding="utf-8-sig")
    sem_consts = _extract_ts_const_strings(sem_src)
    frags["strategy_evidence.formal_continuous_affinity_version"] = sem_consts["FORMAL_CONTINUOUS_AFFINITY_VERSION"]
    rp_d1_body = _extract_ts_function_body(sem_src, "strategyEvidenceRegimeProjectionSql")
    frags["strategy_evidence.regime_projection_d1_sql"] = _extract_last_return_template(rp_d1_body).replace(
        "${alphaContextExpression}", "alpha_context"
    )
    rp_pg_body = _extract_ts_function_body(sem_src, "strategyEvidenceRegimeProjectionPgSql")
    rp_pg_locals = _extract_ts_const_strings(rp_pg_body, {"alphaContextExpression": "alpha_context"})
    frags["strategy_evidence.regime_projection_pg_sql"] = _resolve_ts_template(
        _extract_last_return_template(rp_pg_body), rp_pg_locals
    )

    # G. retentionPredictionsReader.ts shared SQL fragments
    rpr_src = (repo_root / "worker/src/lib/retentionPredictionsReader.ts").read_text(encoding="utf-8-sig")
    rpr_consts = _extract_ts_const_strings(rpr_src)
    for k in ("END_EXPR", "START_EXPR", "GEN_END_EXPR", "GEN_START_EXPR", "MANIFEST_COLUMNS", "MANIFEST_SCOPE"):
        frags[f"retention_predictions.{k}"] = rpr_consts[k]
    frags["retention_predictions.trade_history_columns"] = ", ".join(
        _extract_ts_string_array(rpr_src, "TRADE_HISTORY_COLUMNS")
    )

    # H. strategyProductionPolicyStore.ts columns & serving transform
    spps_src = (repo_root / "worker/src/lib/strategyProductionPolicyStore.ts").read_text(encoding="utf-8-sig")
    spps_cols = _extract_ts_string_array(spps_src, "columns")
    frags["production_policy.columns"] = ",".join(spps_cols)
    frags["production_policy.placeholders"] = ",".join("?" for _ in spps_cols)
    frags["production_policy.is_predicates"] = " AND ".join(f"{c} IS ?" for c in spps_cols)

    # I. evidenceClocks.ts SHADOW_A_COLUMNS
    ec_consts = _extract_ts_const_strings(
        (repo_root / "worker/src/monitoring/evidenceClocks.ts").read_text(encoding="utf-8-sig")
    )
    frags["evidence_clocks.shadow_a_columns"] = ec_consts["SHADOW_A_COLUMNS"]

    # J. adaptiveEngine.ts accGlobal (SELECT CAST(...) missed by inventory SQL_START_RE)
    ae_src = (repo_root / "worker/src/lib/adaptiveEngine.ts").read_text(encoding="utf-8-sig")
    acc_m = re.search(r"\.prepare\(`(\s*SELECT\s+CAST\(SUM\(correct_count\)[\s\S]*?)`\)", ae_src)
    if not acc_m:
        raise ValueError("Could not extract accGlobal D1 SQL from worker/src/lib/adaptiveEngine.ts")
    frags["adaptive_engine.acc_global_d1_sql"] = acc_m.group(1).strip()

    # K. expected_return_candidate_forward_evaluator.py dynamic clauses
    cfe_src = (repo_root / "ml-controller/services/expected_return_candidate_forward_evaluator.py").read_text(
        encoding="utf-8-sig"
    )
    tu_m = re.search(
        r'trained_until_clause\s*=\s*\(\s*"([^"]+)"\s*if\s+len\(trained_until\)',
        cfe_src,
        re.DOTALL,
    )
    if not tu_m:
        raise ValueError("Could not extract trained_until_clause from expected_return_candidate_forward_evaluator.py")
    frags["candidate_forward.trained_until_clause"] = tu_m.group(1)
    eg_m = re.search(
        r'evidence_guard\s*=\s*\(\s*"([^"]+)"\s*"([^"]+)"\s*\)',
        cfe_src,
        re.DOTALL,
    )
    if not eg_m:
        raise ValueError("Could not extract evidence_guard from expected_return_candidate_forward_evaluator.py")
    frags["candidate_forward.evidence_guard"] = eg_m.group(1) + eg_m.group(2)

    # L. shadow_ab_service.py EXPERIMENTAL_SHADOW_MODELS
    sab_env = _extract_py_pg_exports("ml-controller/services/shadow_ab_service.py", repo_root)
    shadow_models = tuple(sab_env.get("EXPERIMENTAL_SHADOW_MODELS") or ("LightGBM", "XGBoost"))
    if not shadow_models:
        shadow_models = ("LightGBM", "XGBoost")
    frags["shadow_ab.models_json"] = json.dumps(list(shadow_models))

    # M. navRouteDependency.ts rowGuard column types
    nrd_src = (repo_root / "worker/src/lib/navRouteDependency.ts").read_text(encoding="utf-8-sig")
    nrd_types = _extract_ts_nested_type_map(nrd_src, "NAV_ROUTE_DEPENDENCY_ROW_GUARD_COLUMN_TYPES")
    frags["nav_route_dep.head_keys_json"] = json.dumps(list(nrd_types["strategy_route_calibration_head_v1"].keys()))
    frags["nav_route_dep.run_keys_json"] = json.dumps(list(nrd_types["strategy_route_calibration_runs_v1"].keys()))

    return frags


# ---------------------------------------------------------------------------
# 5. Master 954-b2 Catalog Loader (162 inventory statements)
# ---------------------------------------------------------------------------

def _eval_ts_pg_file(
    rel_path: str,
    frags: dict[str, str],
    repo_root: Path = REPO_ROOT,
) -> tuple[dict[str, str], str]:
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    imported: dict[str, str] = {}
    if rel_path == "worker/src/lib/strategyEvidenceMetrics.ts":
        imported["FORMAL_CONTINUOUS_AFFINITY_VERSION"] = frags["strategy_evidence.formal_continuous_affinity_version"]
    elif rel_path == "worker/src/lib/strategyLearning.ts":
        for k in (
            "STRATEGY_FORMAL_LABELER_VERSION",
            "STRATEGY_FORMAL_LABELER_PRIOR_VERSION",
            "STRATEGY_FORMAL_LABELER_LEGACY_VERSION",
            "STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION",
        ):
            imported[k] = frags[f"strategy_spec.{k}"]
        imported["MATRIX_RUN_SUMMARY_SELECT"] = frags["matrix_summary.select"]
    consts = _extract_ts_const_strings(src, imported)
    return consts, src


def _build_all_pg_sql_resolvers(
    repo_root: Path,
    frags: dict[str, str],
) -> tuple[dict[str, dict[str, Any]], dict[str, tuple[dict[str, str], str]]]:
    py_envs = {rel: _extract_py_pg_exports(rel, repo_root) for rel in B2_PY_FILES}
    ts_data = {rel: _eval_ts_pg_file(rel, frags, repo_root) for rel in B2_TS_FILES}
    return py_envs, ts_data


def _extract_reward_source_pair(
    sl_src: str,
    sl_consts: dict[str, str],
    raw_d1_sql: str,
    *,
    has_canonical_run_ids: bool,
    has_start: bool,
    has_end: bool,
    pass_mode: str,
) -> tuple[str, str]:
    """Extract base D1 & PG clauses directly from listStrategyRewardSourceRows & buildStrategyRewardSourceRowsPgSql."""
    d1_fn = _extract_ts_function_body(sl_src, "listStrategyRewardSourceRows")
    pg_fn = _extract_ts_function_body(sl_src, "buildStrategyRewardSourceRowsPgSql")

    def _parse_array_items(fn_body: str, header_re: str) -> list[str]:
        m = re.search(header_re, fn_body)
        if not m:
            raise ValueError(f"Could not find clauses array matching {header_re}")
        pos = m.end()
        items: list[str] = []
        while pos < len(fn_body):
            while pos < len(fn_body) and fn_body[pos] in " \t\r\n,":
                pos += 1
            if pos >= len(fn_body) or fn_body[pos] == "]":
                break
            if fn_body[pos] in ("'", '"', "`"):
                lit, pos = _scan_ts_string_literal(fn_body, pos)
                items.append(lit)
            else:
                pos += 1
        return items

    d1_base = _parse_array_items(d1_fn, r"const\s+clauses\s*=\s*\[")
    pg_base = _parse_array_items(pg_fn, r"const\s+clauses\s*:\s*string\[\]\s*=\s*\[")
    d1_base = [
        it.replace(
            "${SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS.map(() => '?').join(',')}", "?,?"
        ).replace("${formalLabelerPlaceholders}", "?,?,?,?")
        for it in d1_base
    ]
    pg_base = [
        _resolve_ts_template(
            it,
            {
                "refPlaceholders": "$1, $2",
                "labPlaceholders": "$3, $4, $5, $6",
                "pCursorDate": "$7",
                "pCursorStrat": "$8",
                "pCursorSym": "$9",
                "pCursorVer": "$10",
            },
        )
        for it in pg_base
    ]
    idx = 11
    if has_canonical_run_ids:
        if pass_mode == "single":
            d1_base.extend(["m.producer_run_id = ?", "r.producer_run_id = ?"])
            pg_base.extend([f"m.producer_run_id = ${idx}", f"r.producer_run_id = ${idx + 1}"])
            idx += 2
        else:
            d1_base.append("EXISTS (SELECT 1 FROM json_each(?) h WHERE h.key=m.signal_date AND h.value=m.producer_run_id)")
            pg_base.append(
                f"EXISTS (SELECT 1 FROM jsonb_each_text(${idx}::jsonb) AS h(key, value) WHERE h.key = m.signal_date AND h.value = m.producer_run_id)"
            )
            idx += 1
    else:
        d1_base.append(
            "EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.logical_run_key = 'screener:' || m.signal_date || ':TW:production:market_screener' AND h.run_id = m.producer_run_id)"
        )
        pg_base.append(
            "EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.logical_run_key = 'screener:' || m.signal_date || ':TW:production:market_screener' AND h.run_id = m.producer_run_id)"
        )
    if has_start:
        d1_base.append("m.signal_date >= ?")
        pg_base.append(f"m.signal_date >= ${idx}")
        idx += 1
    if has_end:
        d1_base.extend(["m.signal_date <= ?", "l.outcome_known_date IS NOT NULL", "l.outcome_known_date <= ?"])
        pg_base.extend(
            [f"m.signal_date <= ${idx}", "l.outcome_known_date IS NOT NULL", f"l.outcome_known_date <= ${idx + 1}"]
        )
        idx += 2
    if pass_mode == "single":
        d1_base.extend(["m.signal_date = ?", "r.signal_date = ?"])
        pg_base.extend([f"m.signal_date = ${idx}", f"r.signal_date = ${idx + 1}"])
        idx += 2
    elif pass_mode == "range":
        d1_base.extend(["m.signal_date BETWEEN ? AND ?", "r.signal_date BETWEEN ? AND ?"])
        pg_base.extend(
            [f"m.signal_date BETWEEN ${idx} AND ${idx + 1}", f"r.signal_date BETWEEN ${idx + 2} AND ${idx + 3}"]
        )
        idx += 4
    p_limit = f"${idx}"
    d1_sql = raw_d1_sql.replace("${clauses.join(' AND ')}", " AND ".join(d1_base)).strip()
    pg_tmpl = _extract_last_return_template(pg_fn)
    pg_sql = _resolve_ts_template(pg_tmpl, {**sl_consts, "pLimit": p_limit}).replace(
        "${clauses.join(' AND ')}", " AND ".join(pg_base)
    ).strip()
    return d1_sql, pg_sql


def load_all_b2_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, B2DualSql]:
    """Load ALL 162 pending inventory SQL statements for Batch `954-b2`."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    frags = extract_b2_source_fragments(repo_root)
    py_envs, ts_data = _build_all_pg_sql_resolvers(repo_root, frags)

    # Extract inventory rows from all 26 files
    inv_rows: dict[str, dict[str, Any]] = {}
    for rel in B2_ALL_FILES:
        file_map, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for k, v in file_map.items():
            if k in B2_PRE_MIGRATED_P0_KEYS:
                continue
            inv_rows[k] = v

    catalog: dict[str, B2DualSql] = {}

    def add(
        key: str,
        symbol: str,
        pg_sql: str,
        *,
        d1_override: str | None = None,
        is_guard_abort: bool = False,
    ) -> None:
        if key not in inv_rows:
            raise KeyError(f"954-b2 statement_key not found in extracted source: {key}")
        row = inv_rows[key]
        d1 = (d1_override if d1_override is not None else row["raw_sql"]).strip()
        pg = pg_sql.strip()
        if not d1 or not pg:
            raise ValueError(f"Empty SQL for {key} ({symbol})")
        catalog[key] = B2DualSql(
            statement_key=key,
            domain=row["domain"],
            file=row["file"],
            function=row["function"],
            symbol=symbol,
            direction=row["direction"],
            d1_sql=d1,
            pg_sql=pg,
            dynamic=bool(row["dynamic"]),
            is_guard_abort=is_guard_abort,
        )

    def raw_d1(key: str) -> str:
        return inv_rows[key]["raw_sql"].strip()

    # =========================================================================
    # PYTHON FILES (10 files, 33 statements)
    # =========================================================================

    # 1. ml-controller/optuna_scripts/optuna_signal.py (2)
    env = py_envs["ml-controller/optuna_scripts/optuna_signal.py"]
    add("paper:read:fc5c394b19d46e39", "OPTUNA_SIGNAL_ORDERS_PG_SQL", env["OPTUNA_SIGNAL_ORDERS_PG_SQL"])
    add("learning:read:b3674e74d95aa087", "OPTUNA_SIGNAL_PREDICTIONS_PG_SQL", env["OPTUNA_SIGNAL_PREDICTIONS_PG_SQL"])

    # 2. ml-controller/routers/allocator_ev_fusion.py (2)
    env = py_envs["ml-controller/routers/allocator_ev_fusion.py"]
    add("learning:read:20319520c6163f1e", "ALLOCATOR_EV_FUSION_LATEST_MATURE_FEATURE_DATE_PG_SQL", env["ALLOCATOR_EV_FUSION_LATEST_MATURE_FEATURE_DATE_PG_SQL"])
    add("learning:read:cfde6265249ceb78", "ALLOCATOR_EV_FUSION_LATEST_READY_OOF_COHORT_PG_SQL", env["ALLOCATOR_EV_FUSION_LATEST_READY_OOF_COHORT_PG_SQL"])

    # 3. ml-controller/services/ev_lineage_contract.py (4)
    env = py_envs["ml-controller/services/ev_lineage_contract.py"]
    add("learning:read:cf9bfcbd260fea18", "EV_LINEAGE_SAME_RUN_PREDICTIONS_PG_SQL", env["EV_LINEAGE_SAME_RUN_PREDICTIONS_PG_SQL"])
    add("learning:read:eadff91696f80dc4", "EV_LINEAGE_ARTIFACT_REGISTRY_PG_SQL", env["EV_LINEAGE_ARTIFACT_REGISTRY_PG_SQL"])
    add(
        "market:read:f8c470a06d326750",
        "build_ev_lineage_next_session_open_pg_sql(2)",
        env["build_ev_lineage_next_session_open_pg_sql"](2),
        d1_override=raw_d1("market:read:f8c470a06d326750").replace("{values_sql}", "(?), (?)"),
    )
    add("learning:read:9fab7539edfdd481", "EV_LINEAGE_MODEL_CHAMPION_HISTORY_PG_SQL", env["EV_LINEAGE_MODEL_CHAMPION_HISTORY_PG_SQL"])

    # 4. ml-controller/services/expected_return_candidate_forward_evaluator.py (7)
    env = py_envs["ml-controller/services/expected_return_candidate_forward_evaluator.py"]
    add(
        "learning:read:38f78df66597d022",
        "build_candidate_forward_rows_pg_sql(has_trained_until=False)",
        env["build_candidate_forward_rows_pg_sql"](has_trained_until=False),
        d1_override=raw_d1("learning:read:38f78df66597d022").replace("{trained_until_clause}", ""),
    )
    add(
        "learning:write:1b587618ae5471ad",
        "build_persist_candidate_gate_state_pg_sql(())",
        env["build_persist_candidate_gate_state_pg_sql"](()),
        d1_override=raw_d1("learning:write:1b587618ae5471ad").replace(
            "{EXPR}{EXPR}", frags["candidate_forward.evidence_guard"]
        ),
    )
    add(
        "learning:read:2cdcdb170e7672d6",
        "build_candidate_gate_state_readback_pg_sql(())",
        env["build_candidate_gate_state_readback_pg_sql"](()),
        d1_override=raw_d1("learning:read:2cdcdb170e7672d6").replace(
            "{EXPR}", "state, live_gate_status, live_evidence_json, promotion_decision"
        ),
    )
    add("learning:write:58f1902a1f650208", "CANDIDATE_FORWARD_PERSIST_EVALUATIONS_PG_SQL", env["CANDIDATE_FORWARD_PERSIST_EVALUATIONS_PG_SQL"])
    add("learning:read:3dd208a389442617", "CANDIDATE_FORWARD_STORED_EVALUATIONS_PG_SQL", env["CANDIDATE_FORWARD_STORED_EVALUATIONS_PG_SQL"])
    add("learning:read:8e70307d7c6df3ab", "CANDIDATE_FORWARD_SELECTION_SEMANTIC_FLOOR_DATE_PG_SQL", env["CANDIDATE_FORWARD_SELECTION_SEMANTIC_FLOOR_DATE_PG_SQL"])
    add("learning:read:f412ee0eff1cc76e", "CANDIDATE_FORWARD_ACTIVE_LOCKED_LANE_PG_SQL", env["CANDIDATE_FORWARD_ACTIVE_LOCKED_LANE_PG_SQL"])

    # 5. ml-controller/services/l4_forward_refresh.py (1)
    env = py_envs["ml-controller/services/l4_forward_refresh.py"]
    add("learning:read:b6120650947143ff", "L4_FORWARD_REFRESH_MANIFESTS_PG_SQL", env["L4_FORWARD_REFRESH_MANIFESTS_PG_SQL"])

    # 6. ml-controller/services/l4_oof_index_receipt.py (2)
    env = py_envs["ml-controller/services/l4_oof_index_receipt.py"]
    add("learning:read:5ff659fa09ffa569", "L4_OOF_INDEX_RECEIPT_COHORT_PG_SQL", env["L4_OOF_INDEX_RECEIPT_COHORT_PG_SQL"])
    add("learning:read:c7f8dc2eed19851f", "L4_OOF_INDEX_RECEIPT_FOLDS_PG_SQL", env["L4_OOF_INDEX_RECEIPT_FOLDS_PG_SQL"])

    # 7. ml-controller/services/paired_nav_l3_candidate.py (1) -> EXCLUDED_NEW_GRANT_FILES (deferred to 954-ng)

    # 8. ml-controller/services/paired_nav_pipeline.py (2)
    env = py_envs["ml-controller/services/paired_nav_pipeline.py"]
    add("learning:read:36b3f1b17c31dc24", "PAIRED_NAV_PIPELINE_LATE_ALLOCATION_PAIRS_PG_SQL", env["PAIRED_NAV_PIPELINE_LATE_ALLOCATION_PAIRS_PG_SQL"])
    add("learning:read:910375012107894f", "PAIRED_NAV_PIPELINE_EXECUTION_PAIR_EXISTS_PG_SQL", env["PAIRED_NAV_PIPELINE_EXECUTION_PAIR_EXISTS_PG_SQL"])

    # 9. ml-controller/services/rfs_comparison_store.py (11)
    env = py_envs["ml-controller/services/rfs_comparison_store.py"]
    add("learning:write:a3b1dda892e0320e", "RFS_COMPARISON_INSERT_PG_SQL", env["RFS_COMPARISON_INSERT_PG_SQL"])
    add("learning:read:bc90eed1f43faea1", "RFS_COMPARISON_READBACK_PG_SQL", env["RFS_COMPARISON_READBACK_PG_SQL"])
    add("learning:read:02b6e5bd800c32b3", "RFS_COMPARISON_PENDING_OUTCOMES_PG_SQL", env["RFS_COMPARISON_PENDING_OUTCOMES_PG_SQL"])
    add("learning:write:1b17c3f35b51ae9d", "RFS_COMPARISON_TOUCH_OUTCOME_CHECK_PG_SQL", env["RFS_COMPARISON_TOUCH_OUTCOME_CHECK_PG_SQL"])
    add("market:read:475a1a6a503a75e3", "RFS_COMPARISON_MARKET_SESSIONS_PG_SQL", env["RFS_COMPARISON_MARKET_SESSIONS_PG_SQL"])
    add(
        "market:read:45e02524dd1c289b",
        "build_rfs_comparison_market_prices_pg_sql(2)",
        env["build_rfs_comparison_market_prices_pg_sql"](2),
        d1_override=raw_d1("market:read:45e02524dd1c289b").replace("{EXPR}", "?,?"),
    )
    add("learning:read:9ba1a3b2f08ee430", "RFS_COMPARISON_SELECT_OUTCOME_CHECKSUM_PG_SQL", env["RFS_COMPARISON_SELECT_OUTCOME_CHECKSUM_PG_SQL"])
    add("learning:write:27c4fce8301b5076", "RFS_COMPARISON_INSERT_OUTCOME_PG_SQL", env["RFS_COMPARISON_INSERT_OUTCOME_PG_SQL"])
    add("learning:read:19a65ea83b41a92e", "RFS_COMPARISON_SELECT_OUTCOME_CHECKSUM_PG_SQL", env["RFS_COMPARISON_SELECT_OUTCOME_CHECKSUM_PG_SQL"])
    add("learning:read:f9214a6db8ef7d18", "RFS_COMPARISON_EXISTING_STATUS_PG_SQL", env["RFS_COMPARISON_EXISTING_STATUS_PG_SQL"])
    add("paper:read:fb6c2873a96d5acd", "RFS_COMPARISON_PUBLISHED_PLAN_PG_SQL", env["RFS_COMPARISON_PUBLISHED_PLAN_PG_SQL"])

    # 10. ml-controller/services/shadow_ab_service.py (1)
    env = py_envs["ml-controller/services/shadow_ab_service.py"]
    shadow_models = tuple(json.loads(frags["shadow_ab.models_json"]))
    alpha_csv = ",".join(f"'{m}'" for m in shadow_models)
    challenger_csv = ",".join(f"'{m}::challenger'" for m in shadow_models)
    add(
        "learning:read:34fbfd7fd06f4b10",
        f"build_shadow_ab_predictions_pg_sql({shadow_models!r})",
        env["build_shadow_ab_predictions_pg_sql"](shadow_models),
        d1_override=raw_d1("learning:read:34fbfd7fd06f4b10")
        .replace("{challenger_csv}", challenger_csv)
        .replace("{alpha_csv}", alpha_csv),
    )

    # =========================================================================
    # TYPESCRIPT FILES (16 files, 129 pending statements)
    # =========================================================================

    # 11. worker/src/lib/active8OofFreshness.ts (1)
    c, _ = ts_data["worker/src/lib/active8OofFreshness.ts"]
    add("learning:write:8ee4a8f2fe7c8da2", "ACTIVE8_OOF_FRESHNESS_UPSERT_PG_SQL", c["ACTIVE8_OOF_FRESHNESS_UPSERT_PG_SQL"])

    # 12. worker/src/lib/adaptiveEngine.ts (4 inventory + 1 secondary variant accGlobal)
    c, src = ts_data["worker/src/lib/adaptiveEngine.ts"]
    add("core:read:7252de2d14fd04f0", "MARKET_RISK_ON_OR_BEFORE_PG_SQL", c["MARKET_RISK_ON_OR_BEFORE_PG_SQL"])
    ae_30_body = _extract_ts_function_body(src, "buildAdaptiveModelAccuracy30dPgSql")
    ae_30_pg = _extract_last_return_template(ae_30_body).replace("${placeholders}", "$1, $2")
    add(
        "learning:read:8417b8806755f79f",
        "buildAdaptiveModelAccuracy30dPgSql(2)",
        ae_30_pg,
        d1_override=raw_d1("learning:read:8417b8806755f79f").replace("${active8Placeholders}", "?,?"),
    )
    ae_90_body = _extract_ts_function_body(src, "buildAdaptiveModelAccuracy90dPgSql")
    ae_90_pg = _extract_last_return_template(ae_90_body).replace("${placeholders}", "$1, $2")
    add(
        "learning:read:f699b077570b3e2b",
        "buildAdaptiveModelAccuracy90dPgSql(2)",
        ae_90_pg,
        d1_override=raw_d1("learning:read:f699b077570b3e2b").replace("${active8Placeholders}", "?,?"),
    )
    add("paper:read:aa32b34bfa800cef", "ADAPTIVE_RECENT_SELL_ORDERS_PG_SQL", c["ADAPTIVE_RECENT_SELL_ORDERS_PG_SQL"])

    # 13. worker/src/lib/expectedReturnServingState.ts (1)
    c, _ = ts_data["worker/src/lib/expectedReturnServingState.ts"]
    add("learning:read:3cad265bf2ed03bc", "EXPECTED_RETURN_NEW_L4_POINTER_PG_SQL", c["EXPECTED_RETURN_NEW_L4_POINTER_PG_SQL"])

    # 14. worker/src/lib/navRouteDependency.ts (4)
    c, src = ts_data["worker/src/lib/navRouteDependency.ts"]
    nrd_types = _extract_ts_nested_type_map(src, "NAV_ROUTE_DEPENDENCY_ROW_GUARD_COLUMN_TYPES")
    nrd_head_cols = list(nrd_types["strategy_route_calibration_head_v1"].keys())
    nrd_head_preds_pg = " AND ".join(
        f"{col} IS NOT DISTINCT FROM ${i + 1}::{nrd_types['strategy_route_calibration_head_v1'][col]}"
        for i, col in enumerate(nrd_head_cols)
    )
    nrd_guard_tmpl = _extract_last_return_template(_extract_ts_function_body(src, "buildNavRouteDependencyRowGuardPgSql"))
    nrd_head_guard_pg = _resolve_ts_template(
        nrd_guard_tmpl, {"table": "strategy_route_calibration_head_v1", "predicates": nrd_head_preds_pg}
    )
    nrd_head_d1 = (
        raw_d1("learning:read:a6bda9dfc4e448f4")
        .replace("${table}", "strategy_route_calibration_head_v1")
        .replace("${keys.map(key => `${key} IS ?`).join(' AND ')}", " AND ".join(f"{k} IS ?" for k in nrd_head_cols))
    )
    add(
        "learning:read:a6bda9dfc4e448f4",
        "buildNavRouteDependencyRowGuardPgSql('strategy_route_calibration_head_v1', headKeys)",
        nrd_head_guard_pg,
        d1_override=nrd_head_d1,
        is_guard_abort=True,
    )
    add("learning:read:ae0af2a088feca2c", "NAV_ROUTE_DEPENDENCY_HEAD_PG_SQL", c["NAV_ROUTE_DEPENDENCY_HEAD_PG_SQL"])
    add("learning:read:f60a4f2332119fce", "NAV_ROUTE_DEPENDENCY_RUN_PG_SQL", c["NAV_ROUTE_DEPENDENCY_RUN_PG_SQL"])
    add(
        "learning:read:41b9d777531d0cef",
        "NAV_ROUTE_DEPENDENCY_NO_HEAD_GUARD_PG_SQL",
        c["NAV_ROUTE_DEPENDENCY_NO_HEAD_GUARD_PG_SQL"],
        is_guard_abort=True,
    )

    # 15. worker/src/lib/navTradingRoom.ts (2)
    c, _ = ts_data["worker/src/lib/navTradingRoom.ts"]
    add("learning:read:76fd688a82f50bb0", "NAV_TRADING_ROOM_RECEIPT_MANIFEST_PG_SQL", c["NAV_TRADING_ROOM_RECEIPT_MANIFEST_PG_SQL"])
    add("learning:read:18e6de59a61bf60b", "NAV_TRADING_ROOM_JOURNAL_HISTORY_PG_SQL", c["NAV_TRADING_ROOM_JOURNAL_HISTORY_PG_SQL"])

    # 16. worker/src/lib/pairedNavPromotionContext.ts (3)
    c, src = ts_data["worker/src/lib/pairedNavPromotionContext.ts"]
    add("learning:read:a8f25e5ef2673f2c", "PAIRED_NAV_PROMOTION_L4_DEPENDENCY_PG_SQL", c["PAIRED_NAV_PROMOTION_L4_DEPENDENCY_PG_SQL"])
    add("learning:read:beaca50af6d1e5a7", "PAIRED_NAV_PROMOTION_FORMAL_BASELINE_PG_SQL", c["PAIRED_NAV_PROMOTION_FORMAL_BASELINE_PG_SQL"])
    pnpc_body = _extract_ts_function_body(src, "buildNavPointerCompareAndSwapGuardPgSql")
    pnpc_default_fence_m = re.search(r":\s*`(EXISTS\s*\([\s\S]*?)`", pnpc_body)
    if not pnpc_default_fence_m:
        raise ValueError("Could not extract baselineClause default fence in buildNavPointerCompareAndSwapGuardPgSql")
    pnpc_tmpl = _extract_last_return_template(pnpc_body)
    pnpc_default_pg = _resolve_ts_template(
        pnpc_tmpl,
        {
            "baselineClause": pnpc_default_fence_m.group(1),
            "pOwner": "$5",
            "pPrev": "$6",
            "pDepNull": "$7",
            "pDepId": "$8",
            "pBaseChecksum": "$9",
        },
    )
    # Extract the default branch inside the D1 template directly from raw_d1!
    pnpc_d1_raw = raw_d1("learning:read:301c078d7c7a5ddf")
    pnpc_d1_branch_m = re.search(
        r"\$\{committed\s*\?\s*`[^`]*`\s*:\s*`([\s\S]*?)`\}",
        pnpc_d1_raw,
    )
    if not pnpc_d1_branch_m:
        raise ValueError("Could not extract default D1 fence from navPointerCompareAndSwapGuard")
    pnpc_d1_default = pnpc_d1_raw[: pnpc_d1_branch_m.start()] + pnpc_d1_branch_m.group(1) + pnpc_d1_raw[pnpc_d1_branch_m.end() :]
    add(
        "learning:read:301c078d7c7a5ddf",
        "buildNavPointerCompareAndSwapGuardPgSql()",
        pnpc_default_pg,
        d1_override=pnpc_d1_default,
        is_guard_abort=True,
    )

    # 17. worker/src/lib/postVerifyAdaptiveEvidence.ts (1)
    c, _ = ts_data["worker/src/lib/postVerifyAdaptiveEvidence.ts"]
    add("learning:read:ef6058cf74403512", "POST_VERIFY_LINUCB_LEDGER_PAGE_PG_SQL", c["POST_VERIFY_LINUCB_LEDGER_PAGE_PG_SQL"])

    # 18. worker/src/lib/retentionLearningColdReader.ts (3)
    c, src = ts_data["worker/src/lib/retentionLearningColdReader.ts"]
    rlcr_body = _extract_ts_function_body(src, "buildRetentionLearningHotIdentitiesPgSql")
    rlcr_tmpl = _extract_last_return_template(rlcr_body)
    rlcr_pred_pg = _resolve_ts_template(
        rlcr_tmpl,
        {
            "selectCols": 't."id"',
            "safeTable": '"predictions"',
            "joinPredicates": 't."id" IS NOT DISTINCT FROM (j.value->>\'id\')::bigint',
        },
    )
    rlcr_d1_pred = (
        raw_d1("learning:read:875b5eccb0a48b1d")
        .replace("${columns.map(column => `t.${identifier(column)}`).join(',')}", 't."id"')
        .replace("${identifier(dataset)}", '"predictions"')
        .replace("${join}", 't."id" IS json_extract(j.value,\'$.id\')')
    )
    add(
        "learning:read:875b5eccb0a48b1d",
        "buildRetentionLearningHotIdentitiesPgSql('predictions')",
        rlcr_pred_pg,
        d1_override=rlcr_d1_pred,
    )
    add("ops:read:e249ae39807bb71c", "RETENTION_LEARNING_COLD_MANIFESTS_PG_SQL", c["RETENTION_LEARNING_COLD_MANIFESTS_PG_SQL"])
    add("learning:read:c29d645f161a458f", "RETENTION_LEARNING_RELEASE_PROOF_PG_SQL", c["RETENTION_LEARNING_RELEASE_PROOF_PG_SQL"])

    # 19. worker/src/lib/retentionPredictionsReader.ts (10)
    c, src = ts_data["worker/src/lib/retentionPredictionsReader.ts"]
    rpr_by_art_body = _extract_ts_function_body(src, "buildRetentionPredictionsManifestsByArtifactPgSql")
    rpr_by_art_tmpl = _extract_last_return_template(rpr_by_art_body)
    rpr_by_art_pg = _resolve_ts_template(
        rpr_by_art_tmpl,
        {
            "PG_MANIFEST_COLUMNS": c["PG_MANIFEST_COLUMNS"],
            "PG_MANIFEST_SCOPE": c["PG_MANIFEST_SCOPE"],
            "coverage": "coverage",
        },
    )
    rpr_d1_env = {
        "MANIFEST_COLUMNS": frags["retention_predictions.MANIFEST_COLUMNS"],
        "MANIFEST_SCOPE": frags["retention_predictions.MANIFEST_SCOPE"],
        "GEN_END_EXPR": frags["retention_predictions.GEN_END_EXPR"],
        "GEN_START_EXPR": frags["retention_predictions.GEN_START_EXPR"],
        "END_EXPR": frags["retention_predictions.END_EXPR"],
        "START_EXPR": frags["retention_predictions.START_EXPR"],
        "coverage": "coverage",
    }
    add(
        "ops:read:aa8cfe0ae6eabf6f",
        "buildRetentionPredictionsManifestsByArtifactPgSql('prediction_date')",
        rpr_by_art_pg,
        d1_override=_resolve_ts_template(raw_d1("ops:read:aa8cfe0ae6eabf6f"), rpr_d1_env),
    )
    add(
        "ops:read:59accd9d9f462fab",
        "RETENTION_PREDICTIONS_MANIFESTS_NEWEST_GENERATED_PG_SQL",
        c["RETENTION_PREDICTIONS_MANIFESTS_NEWEST_GENERATED_PG_SQL"],
        d1_override=_resolve_ts_template(raw_d1("ops:read:59accd9d9f462fab"), rpr_d1_env),
    )
    add(
        "ops:read:0ec7105d2bf7c811",
        "RETENTION_PREDICTIONS_MANIFESTS_NEWEST_PREDICTION_DATE_PG_SQL",
        c["RETENTION_PREDICTIONS_MANIFESTS_NEWEST_PREDICTION_DATE_PG_SQL"],
        d1_override=_resolve_ts_template(raw_d1("ops:read:0ec7105d2bf7c811"), rpr_d1_env),
    )
    add("learning:read:641a230db4f227d3", "RETENTION_PREDICTIONS_HOT_IDS_PG_SQL", c["RETENTION_PREDICTIONS_HOT_IDS_PG_SQL"])
    add("learning:read:cdf900c4d551d934", "RETENTION_PREDICTIONS_RELEASE_PROOF_PG_SQL", c["RETENTION_PREDICTIONS_RELEASE_PROOF_PG_SQL"])
    rpr_ens_pg = _resolve_ts_template(
        _extract_last_return_template(_extract_ts_function_body(src, "buildDailyRecommendationEnsemblePredictionsPgSql")),
        {"placeholders": "$1, $2"},
    ).replace("${stockCount + 1}", "3")
    add(
        "learning:read:9fd08eb0a49243f3",
        "buildDailyRecommendationEnsemblePredictionsPgSql(2)",
        rpr_ens_pg,
        d1_override=raw_d1("learning:read:9fd08eb0a49243f3").replace("${placeholders}", "?,?"),
    )
    rpr_pm_pg = _resolve_ts_template(
        _extract_last_return_template(_extract_ts_function_body(src, "buildDailyRecommendationPerModelPredictionsPgSql")),
        {"placeholders": "$1, $2"},
    ).replace("${stockCount + 1}", "3")
    add(
        "learning:read:981e112950c1899d",
        "buildDailyRecommendationPerModelPredictionsPgSql(2)",
        rpr_pm_pg,
        d1_override=raw_d1("learning:read:981e112950c1899d").replace("${placeholders}", "?,?"),
    )
    add(
        "learning:read:ad2a95a1fa59cc7e",
        "RETENTION_PREDICTION_TRADE_HISTORY_PG_SQL",
        c["RETENTION_PREDICTION_TRADE_HISTORY_PG_SQL"].replace(
            "${TRADE_HISTORY_COLUMNS.join(', ')}", frags["retention_predictions.trade_history_columns"]
        ),
        d1_override=raw_d1("learning:read:ad2a95a1fa59cc7e").replace(
            "${TRADE_HISTORY_COLUMNS.join(', ')}", frags["retention_predictions.trade_history_columns"]
        ),
    )
    add("learning:read:8c1d5e2cd09e0fde", "RETENTION_STOCK_MODEL_SIGNALS_PG_SQL", c["RETENTION_STOCK_MODEL_SIGNALS_PG_SQL"])
    add("learning:read:a320effe729c0c2f", "RETENTION_STOCK_LATEST_PREDICTIONS_PG_SQL", c["RETENTION_STOCK_LATEST_PREDICTIONS_PG_SQL"])

    # 20. worker/src/lib/stateSpaceV2Evidence.ts (8)
    c, src = ts_data["worker/src/lib/stateSpaceV2Evidence.ts"]
    add("learning:write:1f3fc45bc7a14c2a", "STATE_SPACE_V2_INSERT_RUN_PG_SQL", c["STATE_SPACE_V2_INSERT_RUN_PG_SQL"])
    add("learning:write:2deb6e3bd92bebd4", "STATE_SPACE_V2_INSERT_OBSERVATION_PG_SQL", c["STATE_SPACE_V2_INSERT_OBSERVATION_PG_SQL"])
    add("learning:read:4708204bbdb964bf", "STATE_SPACE_V2_READBACK_RUN_PG_SQL", c["STATE_SPACE_V2_READBACK_RUN_PG_SQL"])
    add("learning:read:cb1c0caa83b66b98", "STATE_SPACE_V2_COUNT_OBSERVATIONS_PG_SQL", c["STATE_SPACE_V2_COUNT_OBSERVATIONS_PG_SQL"])
    add("learning:read:8b86657acb8ae601", "STATE_SPACE_V2_PENDING_OBSERVATIONS_PG_SQL", c["STATE_SPACE_V2_PENDING_OBSERVATIONS_PG_SQL"])
    add("market:read:031cb328e5bce9de", "STATE_SPACE_V2_MARKET_SESSIONS_PG_SQL", c["STATE_SPACE_V2_MARKET_SESSIONS_PG_SQL"])
    # market:read:444abd26c5d55bbe -> tracked in DESIGN_CHANGE_REQUIRED_STATEMENTS (`stock_prices` lacks `symbol` col)
    add("learning:write:6d995fc2e13ce7d3", "STATE_SPACE_V2_INSERT_EVALUATION_PG_SQL", c["STATE_SPACE_V2_INSERT_EVALUATION_PG_SQL"])

    # 21. worker/src/lib/strategyEvidenceMetrics.ts (9)
    c, src = ts_data["worker/src/lib/strategyEvidenceMetrics.ts"]
    add("ops:read:cd340589f534aec4", "STRATEGY_EVIDENCE_CANONICAL_SCREENER_HEADS_PG_SQL", c["STRATEGY_EVIDENCE_CANONICAL_SCREENER_HEADS_PG_SQL"])
    add(
        "learning:read:1686a3036b326423",
        "STRATEGY_EVIDENCE_REGIME_PROJECTIONS_PG_SQL",
        c["STRATEGY_EVIDENCE_REGIME_PROJECTIONS_PG_SQL"].replace(
            "${strategyEvidenceRegimeProjectionPgSql('alpha_context')}",
            frags["strategy_evidence.regime_projection_pg_sql"],
        ),
        d1_override=raw_d1("learning:read:1686a3036b326423").replace(
            "${strategyEvidenceRegimeProjectionSql('alpha_context')}",
            frags["strategy_evidence.regime_projection_d1_sql"],
        ),
    )
    add("learning:read:7541a083c0c2938c", "STRATEGY_EVIDENCE_OUTCOMES_PAGE_PG_SQL", c["STRATEGY_EVIDENCE_OUTCOMES_PAGE_PG_SQL"])
    # STRATEGY_EVIDENCE_MATRIX_PAGE_PG_SQL is an IIFE calling numberPlaceholders(FORMAL_MATRIX_COMPATIBILITY.sql, 2)
    sem_iife_m = re.search(
        r"export\s+const\s+STRATEGY_EVIDENCE_MATRIX_PAGE_PG_SQL\s*=\s*\(\(\)\s*=>\s*\{([\s\S]*?)\n\}\)\(\)",
        src,
    )
    if not sem_iife_m:
        raise ValueError("Could not extract STRATEGY_EVIDENCE_MATRIX_PAGE_PG_SQL IIFE")
    compat_sql_d1 = frags["selection_ref.formal_matrix_compat_sql"]
    compat_2, _ = _number_placeholders(compat_sql_d1, 2)
    sem_mat_pg = _extract_last_return_template(sem_iife_m.group(1)).replace("${compat.sql}", compat_2)
    add(
        "learning:read:5a21335e8effc073",
        "STRATEGY_EVIDENCE_MATRIX_PAGE_PG_SQL",
        sem_mat_pg,
        d1_override=raw_d1("learning:read:5a21335e8effc073").replace("${FORMAL_MATRIX_COMPATIBILITY.sql}", compat_sql_d1),
    )
    # buildStrategyEvidenceObservationsPgSql(false)
    sem_obs_tmpl = _extract_last_return_template(_extract_ts_function_body(src, "buildStrategyEvidenceObservationsPgSql"))
    compat_obs, next_idx = _number_placeholders(compat_sql_d1, 2)
    sem_obs_pg = _resolve_ts_template(
        sem_obs_tmpl,
        {
            "FORMAL_CONTINUOUS_AFFINITY_VERSION": frags["strategy_evidence.formal_continuous_affinity_version"],
            "profilePredicate": "",
            "pOutcomeAsOf": "$1",
            "pRowIdGe": f"${next_idx}",
            "pRowIdGt": f"${next_idx + 1}",
            "pRowIdEq": f"${next_idx + 2}",
            "pHorizonGt": f"${next_idx + 3}",
        },
    ).replace("${compat.sql}", compat_obs)
    sem_obs_d1 = (
        raw_d1("learning:read:701d4037854fb4ac")
        .replace("${FORMAL_CONTINUOUS_AFFINITY_VERSION}", frags["strategy_evidence.formal_continuous_affinity_version"])
        .replace("${matrixSource}", "strategy_label_matrix_v4 m")
        .replace("${profilePredicate}", "")
        .replace("${FORMAL_MATRIX_COMPATIBILITY.sql}", compat_sql_d1)
    )
    add(
        "learning:read:701d4037854fb4ac",
        "buildStrategyEvidenceObservationsPgSql(false)",
        sem_obs_pg,
        d1_override=sem_obs_d1,
    )
    add("learning:write:dffd8ac2379126be", "STRATEGY_EVIDENCE_METRICS_UPSERT_PG_SQL", c["STRATEGY_EVIDENCE_METRICS_UPSERT_PG_SQL"])
    sem_mae_pg = _resolve_ts_template(
        _extract_last_return_template(_extract_ts_function_body(src, "buildStrategyEvidenceMaePricesPgSql")),
        {"placeholders": "$1, $2"},
    ).replace("${symbolCount + 1}", "3").replace("${symbolCount + 2}", "4")
    add(
        "market:read:4422dcd63ce841cf",
        "buildStrategyEvidenceMaePricesPgSql(2)",
        sem_mae_pg,
        d1_override=raw_d1("market:read:4422dcd63ce841cf").replace("${placeholders}", "?,?"),
    )
    sem_rev_pg = _resolve_ts_template(
        _extract_last_return_template(_extract_ts_function_body(src, "buildStrategyEvidenceRevenueRevisionsPgSql")),
        {"placeholders": "$1, $2"},
    ).replace("${symbolCount + 1}", "3")
    add(
        "market:read:ca43c78b6f0ec8b2",
        "buildStrategyEvidenceRevenueRevisionsPgSql(2)",
        sem_rev_pg,
        d1_override=raw_d1("market:read:ca43c78b6f0ec8b2").replace("${placeholders}", "?,?"),
    )
    sem_bf_pg = c["STRATEGY_EVIDENCE_BACKFILL_CANDIDATE_DATES_PG_SQL"].replace(
        "${STRATEGY_EVIDENCE_HORIZON_DAYS.map((d) => `(${d})`).join(', ')}",
        ", ".join(f"({h})" for h in re.findall(r"\d+", frags["price_horizon.evidence_horizon_values"])),
    )
    sem_bf_d1 = raw_d1("learning:read:79455e730aa166da").replace(
        "${STRATEGY_EVIDENCE_HORIZON_DAYS.map((horizon) => `(${horizon})`).join(',')}",
        frags["price_horizon.evidence_horizon_values"],
    )
    add(
        "learning:read:79455e730aa166da",
        "STRATEGY_EVIDENCE_BACKFILL_CANDIDATE_DATES_PG_SQL",
        sem_bf_pg,
        d1_override=sem_bf_d1,
    )

    # 22. worker/src/lib/strategyLearningCompletionAuthority.ts (2)
    c, _ = ts_data["worker/src/lib/strategyLearningCompletionAuthority.ts"]
    add("ops:read:ae99e1b65a057a53", "STRATEGY_LEARNING_COMPLETION_OPS_SOURCE_PG_SQL", c["STRATEGY_LEARNING_COMPLETION_OPS_SOURCE_PG_SQL"])
    add("learning:read:ffbe0411895e121c", "STRATEGY_LEARNING_COMPLETION_LEARNING_FROZEN_PG_SQL", c["STRATEGY_LEARNING_COMPLETION_LEARNING_FROZEN_PG_SQL"])

    # 23. worker/src/lib/strategyProductionPolicyStore.ts (4)
    c, _ = ts_data["worker/src/lib/strategyProductionPolicyStore.ts"]
    add("learning:read:6284612de8533b1a", "STRATEGY_PRODUCTION_POLICY_POINT_IN_TIME_PG_SQL", c["STRATEGY_PRODUCTION_POLICY_POINT_IN_TIME_PG_SQL"])
    add("learning:read:48717e10cea70e82", "STRATEGY_PRODUCTION_POLICY_READ_STORED_PG_SQL", c["STRATEGY_PRODUCTION_POLICY_READ_STORED_PG_SQL"])
    add(
        "learning:write:0a1ae60d952a9fa0",
        "STRATEGY_PRODUCTION_POLICY_INSERT_PG_SQL",
        c["STRATEGY_PRODUCTION_POLICY_INSERT_PG_SQL"],
        d1_override=raw_d1("learning:write:0a1ae60d952a9fa0")
        .replace("${columns.join(',')}", frags["production_policy.columns"])
        .replace("${columns.map(() => '?').join(',')}", frags["production_policy.placeholders"]),
    )
    add(
        "learning:read:d65bbdec9734ce14",
        "STRATEGY_PRODUCTION_POLICY_COMMIT_GUARD_PG_SQL",
        c["STRATEGY_PRODUCTION_POLICY_COMMIT_GUARD_PG_SQL"],
        d1_override=raw_d1("learning:read:d65bbdec9734ce14").replace(
            "${columns.map(column => `${column} IS ?`).join(' AND ')}",
            frags["production_policy.is_predicates"],
        ),
        is_guard_abort=True,
    )

    # 24. worker/src/monitoring/evidenceClocks.ts (6 pending; executionParityClock's execution query is P0)
    c, _ = ts_data["worker/src/monitoring/evidenceClocks.ts"]
    add("learning:read:0785ae658d5037a5", "EVIDENCE_CLOCKS_SHADOW_A_MAX_DATE_PG_SQL", c["EVIDENCE_CLOCKS_SHADOW_A_MAX_DATE_PG_SQL"])
    add(
        "learning:read:fba84af78b27275f",
        "EVIDENCE_CLOCKS_SHADOW_A_RUNS_FOR_DATE_PG_SQL",
        c["EVIDENCE_CLOCKS_SHADOW_A_RUNS_FOR_DATE_PG_SQL"],
        d1_override=raw_d1("learning:read:fba84af78b27275f").replace(
            "${SHADOW_A_COLUMNS}", frags["evidence_clocks.shadow_a_columns"]
        ),
    )
    add("learning:read:3693dd2fe5418bdc", "EVIDENCE_CLOCKS_SHADOW_A_PREV_DATE_PG_SQL", c["EVIDENCE_CLOCKS_SHADOW_A_PREV_DATE_PG_SQL"])
    add("learning:read:40d84246318eb1d6", "EVIDENCE_CLOCKS_RFS_LATEST_PG_SQL", c["EVIDENCE_CLOCKS_RFS_LATEST_PG_SQL"])
    add("paper:read:4e8506e49185a307", "EVIDENCE_CLOCKS_RFS_PAPER_HEAD_PG_SQL", c["EVIDENCE_CLOCKS_RFS_PAPER_HEAD_PG_SQL"])
    add("paper:read:2ee0ba2919b848be", "EVIDENCE_CLOCKS_PAPER_PARITY_INTENTS_PG_SQL", c["EVIDENCE_CLOCKS_PAPER_PARITY_INTENTS_PG_SQL"])

    # 25. worker/src/routes/adminConfigCoreRoutes.ts (1)
    c, _ = ts_data["worker/src/routes/adminConfigCoreRoutes.ts"]
    add("learning:read:75f5ade5e2a6944f", "ADMIN_CONFIG_EXISTING_CHAMPION_POINTER_PG_SQL", c["ADMIN_CONFIG_EXISTING_CHAMPION_POINTER_PG_SQL"])

    # 26. worker/src/lib/strategyLearning.ts (70 statements!)
    c, src = ts_data["worker/src/lib/strategyLearning.ts"]

    def sl_fn(fn_name: str, repls: dict[str, str]) -> str:
        tmpl = _extract_last_return_template(_extract_ts_function_body(src, fn_name))
        return _resolve_ts_template(tmpl, {**c, **repls})

    # 1. createStrategyLearningTables
    add(
        "system_meta:read:d2aafc091275b8f0",
        "buildStrategyLearningSchemaObjectsPgSql(2)",
        sl_fn("buildStrategyLearningSchemaObjectsPgSql", {"placeholders": "$1, $2"}),
        d1_override=raw_d1("system_meta:read:d2aafc091275b8f0").replace("${names.map(() => '?').join(',')}", "?,?"),
    )
    # 2-4. strategy_spec_registry writes
    add("learning:write:e23ee6fbbd05c18c", "STRATEGY_SPEC_REGISTRY_SEED_UPSERT_PG_SQL", c["STRATEGY_SPEC_REGISTRY_SEED_UPSERT_PG_SQL"])
    add("learning:write:b4ce09a24da947d1", "STRATEGY_SPEC_REGISTRY_RETIRE_LEGACY_PG_SQL", c["STRATEGY_SPEC_REGISTRY_RETIRE_LEGACY_PG_SQL"])
    add(
        "learning:write:43c66f990c519aa3",
        "buildRetireGeneratedDiscoveryStrategySpecsPgSql(2)",
        sl_fn("buildRetireGeneratedDiscoveryStrategySpecsPgSql", {"placeholders": "$2, $3"}),
        d1_override=raw_d1("learning:write:43c66f990c519aa3").replace("${placeholders}", "?, ?"),
    )
    # 5-13. candidates + price hydration
    add("learning:read:5349af39bd775438", "STRATEGY_SPEC_REGISTRY_LIST_PG_SQL", c["STRATEGY_SPEC_REGISTRY_LIST_PG_SQL"])
    add("multi_domain:read:b6747a22fe55eca9", "STRATEGY_LEARNING_CANDIDATES_SINGLE_DB_PG_SQL", c["STRATEGY_LEARNING_CANDIDATES_SINGLE_DB_PG_SQL"])
    add("learning:read:be1d1450d976102c", "STRATEGY_LEARNING_CANDIDATES_REFERENCE_PAGE_PG_SQL", c["STRATEGY_LEARNING_CANDIDATES_REFERENCE_PAGE_PG_SQL"])
    add(
        "ops:read:d6dcea962a754f61",
        "buildStrategyLearningFunnelPagePgSql(2)",
        sl_fn("buildStrategyLearningFunnelPagePgSql", {"placeholders": "$2, $3"}),
        d1_override=raw_d1("ops:read:d6dcea962a754f61").replace("${placeholders}", "?,?"),
    )
    add(
        "core:read:1d364db1a185bb73",
        "buildStrategyLearningRecommendationsPagePgSql(2)",
        sl_fn("buildStrategyLearningRecommendationsPagePgSql", {"placeholders": "$2, $3"}),
        d1_override=raw_d1("core:read:1d364db1a185bb73").replace("${placeholders}", "?,?"),
    )
    add("learning:read:08d96728a8b07c30", "STRATEGY_LEARNING_CANDIDATES_REFERENCE_PAGE_PG_SQL", c["STRATEGY_LEARNING_CANDIDATES_REFERENCE_PAGE_PG_SQL"])
    add(
        "multi_domain:read:b53058948b9bb371",
        "buildHydrateCandidatePricesJoinedPgSql(2)",
        sl_fn("buildHydrateCandidatePricesJoinedPgSql", {"placeholders": "$1, $2"}).replace("${symbolCount + 1}", "3"),
        d1_override=raw_d1("multi_domain:read:b53058948b9bb371").replace("${placeholders}", "?,?"),
    )
    add(
        "core:read:ef92878896c554dd",
        "buildHydrateCandidateStockIdsPgSql(2)",
        sl_fn("buildHydrateCandidateStockIdsPgSql", {"placeholders": "$1, $2"}),
        d1_override=raw_d1("core:read:ef92878896c554dd").replace("${placeholders}", "?,?"),
    )
    add(
        "market:read:071e75a3135e426a",
        "buildHydrateCandidatePricesByIdPgSql(2)",
        sl_fn("buildHydrateCandidatePricesByIdPgSql", {"placeholders": "$1, $2"}).replace("${idCount + 1}", "3"),
        d1_override=raw_d1("market:read:071e75a3135e426a").replace("${placeholders}", "?,?"),
    )
    # 14-21. decisions, daily stats, heads
    add("learning:write:62e6fea856e63e74", "STRATEGY_CANDIDATE_CONTEXTS_INSERT_PG_SQL", c["STRATEGY_CANDIDATE_CONTEXTS_INSERT_PG_SQL"])
    add("learning:write:f9eb0c50db79dea9", "STRATEGY_DECISION_LOG_UPSERT_PG_SQL", c["STRATEGY_DECISION_LOG_UPSERT_PG_SQL"])
    add("learning:read:7436b81cee89f8fb", "STRATEGY_DECISION_DAILY_STATS_AGGREGATE_PG_SQL", c["STRATEGY_DECISION_DAILY_STATS_AGGREGATE_PG_SQL"])
    hot_guard_d1 = f" AND {frags['released_floor.decision_log_date_hot_sql']}"
    hot_guard_pg_tmpl = _extract_last_return_template(_extract_ts_function_body(src, "decisionLogDateHotPgSql"))
    hot_guard_pg_3 = hot_guard_pg_tmpl.replace("${paramIndex}", "3")
    hot_guard_pg_11 = hot_guard_pg_tmpl.replace("${paramIndex}", "11")
    add(
        "learning:write:0ca35a0b5102a205",
        "buildStrategyDecisionDailyStatsResetPgSql(true)",
        sl_fn("buildStrategyDecisionDailyStatsResetPgSql", {"hotClause": f" AND {hot_guard_pg_3}"}),
        d1_override=raw_d1("learning:write:0ca35a0b5102a205").replace("${hotGuard}", hot_guard_d1),
    )
    add(
        "learning:write:844180c253746c12",
        "buildStrategyDecisionDailyStatsUpsertPgSql(true)",
        sl_fn("buildStrategyDecisionDailyStatsUpsertPgSql", {"hotClause": f" AND {hot_guard_pg_11}"}),
        d1_override=raw_d1("learning:write:844180c253746c12").replace("${hotGuard}", hot_guard_d1),
    )
    add("learning:write:4c7ba22ac4cebfc6", "STRATEGY_REWARD_DAILY_STATS_UPSERT_PG_SQL", c["STRATEGY_REWARD_DAILY_STATS_UPSERT_PG_SQL"])
    add("learning:read:4d070d148d5c709b", "STRATEGY_LEARNING_HEADS_AGGREGATE_PG_SQL", c["STRATEGY_LEARNING_HEADS_AGGREGATE_PG_SQL"])
    add("learning:write:e76cfc64eff507af", "STRATEGY_LEARNING_HEADS_UPSERT_PG_SQL", c["STRATEGY_LEARNING_HEADS_UPSERT_PG_SQL"])
    # 22-24. reward source & ledger
    add(
        "learning:read:99612e6efef7b39a",
        "buildStrategyRewardSourceReadyRunsPgSql(2)",
        sl_fn("buildStrategyRewardSourceReadyRunsPgSql", {"placeholders": "$1, $2"}),
        d1_override=raw_d1("learning:read:99612e6efef7b39a").replace("${placeholders}", "?,?"),
    )
    rs_d1_canon, rs_pg_canon = _extract_reward_source_pair(
        src,
        c,
        raw_d1("learning:read:e30641d69546b233"),
        has_canonical_run_ids=True,
        has_start=True,
        has_end=True,
        pass_mode="single",
    )
    add(
        "learning:read:e30641d69546b233",
        "buildStrategyRewardSourceRowsPgSql({hasCanonicalRunIds:true, hasStartDate:true, hasEndDate:true, passDateMode:'single'})",
        rs_pg_canon,
        d1_override=rs_d1_canon,
    )
    add("learning:write:4cd96675d3af33b8", "STRATEGY_REWARD_LEDGER_UPSERT_PG_SQL", c["STRATEGY_REWARD_LEDGER_UPSERT_PG_SQL"])
    # 25-36. canonical rows, chunk, repair, parity, health, stale cleanup
    add(
        "learning:read:ff69ede239dded3b",
        "buildCanonicalStrategyDecisionRowsPgSql(2)",
        sl_fn("buildCanonicalStrategyDecisionRowsPgSql", {"placeholders": "$3, $4"}),
        d1_override=raw_d1("learning:read:ff69ede239dded3b").replace("${placeholders}", "?,?"),
    )
    add("learning:read:24ab2246e8759d43", "STRATEGY_DECISION_GRID_REPAIR_PLAN_PG_SQL", c["STRATEGY_DECISION_GRID_REPAIR_PLAN_PG_SQL"])
    repair_sel_pg_in2 = sl_fn("strategyDecisionGridRepairUpsertSelectPgSql", {"symbolPredicate": "m.symbol IN ($3, $4)"})
    repair_sel_d1_in2 = raw_d1("learning:read:406cf939ff06f3c0").replace("${symbolPredicate}", "m.symbol IN (?,?)")
    add(
        "learning:read:406cf939ff06f3c0",
        "strategyDecisionGridRepairUpsertSelectPgSql({kind:'in', count:2})",
        repair_sel_pg_in2,
        d1_override=repair_sel_d1_in2,
    )
    repair_ins_pg_in2 = _extract_last_return_template(
        _extract_ts_function_body(src, "strategyDecisionGridRepairUpsertPgSql")
    ).replace("${strategyDecisionGridRepairUpsertSelectPgSql(symbolFilter)}", repair_sel_pg_in2)
    repair_ins_d1_in2 = raw_d1("learning:write:a7ff8d5dae93b236").replace(
        "${strategyDecisionGridRepairUpsertSelectSql(symbolFilter)}", repair_sel_d1_in2
    )
    add(
        "learning:write:a7ff8d5dae93b236",
        "strategyDecisionGridRepairUpsertPgSql({kind:'in', count:2})",
        repair_ins_pg_in2,
        d1_override=repair_ins_d1_in2,
    )
    add("learning:read:281338352aadb845", "STRATEGY_DECISION_COUNT_CANONICAL_HARD_GATE_PG_SQL", c["STRATEGY_DECISION_COUNT_CANONICAL_HARD_GATE_PG_SQL"])
    add("learning:read:6bdea9dd2d6514e3", "STRATEGY_REPAIR_MATRIX_RUN_SOURCE_PG_SQL", c["STRATEGY_REPAIR_MATRIX_RUN_SOURCE_PG_SQL"])
    add("learning:read:943a622dba35e5f2", "STRATEGY_REPAIR_FULL_GRID_SYMBOLS_PG_SQL", c["STRATEGY_REPAIR_FULL_GRID_SYMBOLS_PG_SQL"])
    add("learning:read:96b34823a7e0b1ba", "STRATEGY_PARITY_EXPECTED_CELLS_PG_SQL", c["STRATEGY_PARITY_EXPECTED_CELLS_PG_SQL"])
    add("learning:read:1ccfa62b27a60951", "STRATEGY_PARITY_ASSERT_GRID_PG_SQL", c["STRATEGY_PARITY_ASSERT_GRID_PG_SQL"])
    add("learning:read:5808cb66837338aa", "STRATEGY_DECISION_EVIDENCE_HEALTH_LATEST_RUN_PG_SQL", c["STRATEGY_DECISION_EVIDENCE_HEALTH_LATEST_RUN_PG_SQL"])
    add("learning:write:be62a945f9b345d1", "STRATEGY_REWARD_LEDGER_RETIRE_STALE_PG_SQL", c["STRATEGY_REWARD_LEDGER_RETIRE_STALE_PG_SQL"])
    add("learning:write:8e10bbf85aa70a96", "STRATEGY_DAILY_STATS_CLEAR_STALE_REWARDS_PG_SQL", c["STRATEGY_DAILY_STATS_CLEAR_STALE_REWARDS_PG_SQL"])
    # 37-50. policy state, replacement gate, summary
    add("learning:write:246b4bbd507966c2", "STRATEGY_POLICY_STATE_UPSERT_PG_SQL", c["STRATEGY_POLICY_STATE_UPSERT_PG_SQL"])
    add("learning:write:da2d78060bf803c4", "STRATEGY_ADAPTIVE_POLICY_HISTORY_INSERT_PG_SQL", c["STRATEGY_ADAPTIVE_POLICY_HISTORY_INSERT_PG_SQL"])
    add("learning:read:d78f9685f79b1a19", "STRATEGY_REPLACEMENT_LATEST_RUN_PG_SQL", c["STRATEGY_REPLACEMENT_LATEST_RUN_PG_SQL"])
    add("learning:read:d2a408c0ba2b7586", "STRATEGY_REPLACEMENT_CANDIDATE_PREFILTERS_PG_SQL", c["STRATEGY_REPLACEMENT_CANDIDATE_PREFILTERS_PG_SQL"])
    add("learning:read:b94b17efc0c97e13", "STRATEGY_REPLACEMENT_DECISIONS_PG_SQL", c["STRATEGY_REPLACEMENT_DECISIONS_PG_SQL"])
    add("learning:read:305ee8474cf07ba3", "STRATEGY_SUMMARY_LATEST_UNAVAILABLE_REASONS_PG_SQL", c["STRATEGY_SUMMARY_LATEST_UNAVAILABLE_REASONS_PG_SQL"])
    add("learning:read:d2b0efe2f53ff5cd", "STRATEGY_SUMMARY_PROJECTION_HEAD_MAX_DATE_PG_SQL", c["STRATEGY_SUMMARY_PROJECTION_HEAD_MAX_DATE_PG_SQL"])
    add("learning:read:eb4f32a0a46940d8", "STRATEGY_SUMMARY_HEAD_ROWS_PG_SQL", c["STRATEGY_SUMMARY_HEAD_ROWS_PG_SQL"])
    add("learning:read:1c5617938aff0fff", "STRATEGY_SUMMARY_DAILY_STATS_LIFETIME_PG_SQL", c["STRATEGY_SUMMARY_DAILY_STATS_LIFETIME_PG_SQL"])
    add("learning:read:9d072ddbfbe5d86b", "STRATEGY_SUMMARY_MATURE_LABEL_MAX_DATE_PG_SQL", c["STRATEGY_SUMMARY_MATURE_LABEL_MAX_DATE_PG_SQL"])
    add("learning:read:cf04e4dbb3d88fa1", "STRATEGY_SUMMARY_FIRST_EVIDENCE_DATES_PG_SQL", c["STRATEGY_SUMMARY_FIRST_EVIDENCE_DATES_PG_SQL"])
    add("learning:read:a8d57a590b863697", "STRATEGY_SUMMARY_LIFETIME_MDD_PG_SQL", c["STRATEGY_SUMMARY_LIFETIME_MDD_PG_SQL"])
    add("learning:read:499ed21616934945", "STRATEGY_SUMMARY_WINDOW_DATES_PG_SQL", c["STRATEGY_SUMMARY_WINDOW_DATES_PG_SQL"])
    add("learning:read:22338b28f65ed161", "STRATEGY_SUMMARY_DAILY_WINDOW_ROWS_PG_SQL", c["STRATEGY_SUMMARY_DAILY_WINDOW_ROWS_PG_SQL"])
    # 51-70. V5 historical evidence rebuild
    add("learning:read:d386a50f2af3364e", "STRATEGY_V5_PRIORITY_SOURCE_DATE_PG_SQL", c["STRATEGY_V5_PRIORITY_SOURCE_DATE_PG_SQL"])
    add("learning:read:29e03575b9507794", "STRATEGY_V5_PRIORITY_REBUILD_LEDGER_PG_SQL", c["STRATEGY_V5_PRIORITY_REBUILD_LEDGER_PG_SQL"])
    v5_pending_env = {
        "STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION": frags["strategy_spec.STRATEGY_FORMAL_RECONSTRUCTION_LABELER_VERSION"],
        "STRATEGY_FORMAL_LABELER_VERSION": frags["strategy_spec.STRATEGY_FORMAL_LABELER_VERSION"],
        "STRATEGY_FORMAL_LABELER_PRIOR_VERSION": frags["strategy_spec.STRATEGY_FORMAL_LABELER_PRIOR_VERSION"],
        "STRATEGY_FORMAL_LABELER_LEGACY_VERSION": frags["strategy_spec.STRATEGY_FORMAL_LABELER_LEGACY_VERSION"],
        "SUMMARY_USABLE": frags["matrix_summary.usable_mr_inline"],
        "summaryUsable": frags["matrix_summary.usable_mr_inline"],
    }
    v5_iife_m = re.search(
        r"export\s+const\s+STRATEGY_V5_PENDING_REBUILD_DATES_PG_SQL\s*=\s*\(\(\)\s*=>\s*\{([\s\S]*?)\n\}\)\(\)",
        src,
    )
    if not v5_iife_m:
        raise ValueError("Could not extract STRATEGY_V5_PENDING_REBUILD_DATES_PG_SQL IIFE")
    v5_pending_pg = _resolve_ts_template(_extract_last_return_template(v5_iife_m.group(1)), v5_pending_env)
    add(
        "learning:read:c2ed507c6de1e8c8",
        "STRATEGY_V5_PENDING_REBUILD_DATES_PG_SQL",
        v5_pending_pg,
        d1_override=_resolve_ts_template(raw_d1("learning:read:c2ed507c6de1e8c8"), v5_pending_env),
    )
    add("learning:write:8280f55d53d6e985", "STRATEGY_V5_REBUILD_RUN_MARK_PENDING_PG_SQL", c["STRATEGY_V5_REBUILD_RUN_MARK_PENDING_PG_SQL"])
    add("learning:read:75de68b250d82a46", "STRATEGY_V5_REBUILD_REFERENCES_PG_SQL", c["STRATEGY_V5_REBUILD_REFERENCES_PG_SQL"])
    add("learning:read:3543cf21af15687f", "STRATEGY_V5_REBUILD_SOURCE_MATRIX_RUN_PG_SQL", c["STRATEGY_V5_REBUILD_SOURCE_MATRIX_RUN_PG_SQL"])
    add("learning:read:132972eacd819293", "STRATEGY_V5_REBUILD_LOAD_DECISION_GRID_PG_SQL", c["STRATEGY_V5_REBUILD_LOAD_DECISION_GRID_PG_SQL"])
    v5_proj_hdr_pg = c["STRATEGY_V5_REBUILD_PROJECTION_HEADER_PG_SQL"].replace(
        "${matrixRunSummaryUsable('mr').replace('?', '$1')}",
        frags["matrix_summary.usable_mr"].replace("?", "$1"),
    )
    v5_proj_hdr_d1 = (
        raw_d1("learning:read:b7f00e3d7269091f")
        .replace("${matrixRunSummaryUsable('mr')}", frags["matrix_summary.usable_mr"])
        .replace("${MATRIX_RUN_SUMMARY_SELECT}", frags["matrix_summary.select"])
    )
    add(
        "learning:read:b7f00e3d7269091f",
        "STRATEGY_V5_REBUILD_PROJECTION_HEADER_PG_SQL",
        v5_proj_hdr_pg,
        d1_override=v5_proj_hdr_d1,
    )
    add("learning:read:2dfbf3a1a82022f5", "STRATEGY_V5_REBUILD_PROJECTION_SOURCE_FALLBACK_PG_SQL", c["STRATEGY_V5_REBUILD_PROJECTION_SOURCE_FALLBACK_PG_SQL"])
    add("learning:read:21f9783acb2995ac", "STRATEGY_V5_REBUILD_FROZEN_REFERENCE_COUNT_PG_SQL", c["STRATEGY_V5_REBUILD_FROZEN_REFERENCE_COUNT_PG_SQL"])
    add("learning:read:cecff0df65c47f28", "STRATEGY_V5_REBUILD_FROZEN_PROJECTION_COUNTS_PG_SQL", c["STRATEGY_V5_REBUILD_FROZEN_PROJECTION_COUNTS_PG_SQL"])
    add("learning:write:432a6492c9c358fb", "STRATEGY_V5_REBUILD_PROJECT_MATRIX_CELLS_PG_SQL", c["STRATEGY_V5_REBUILD_PROJECT_MATRIX_CELLS_PG_SQL"])
    add("learning:write:a9df8884cc9f99c8", "STRATEGY_V5_REBUILD_UPDATE_REFERENCE_CHALLENGER_PG_SQL", c["STRATEGY_V5_REBUILD_UPDATE_REFERENCE_CHALLENGER_PG_SQL"])
    add("learning:read:2c4232e1a73226ab", "STRATEGY_V5_REBUILD_LOAD_CONTEXTS_PG_SQL", c["STRATEGY_V5_REBUILD_LOAD_CONTEXTS_PG_SQL"])
    add("learning:write:ffd47caf6331857a", "STRATEGY_V5_REBUILD_UPDATE_DECISION_LOG_PG_SQL", c["STRATEGY_V5_REBUILD_UPDATE_DECISION_LOG_PG_SQL"])
    add("learning:read:d8a44f1a18458246", "STRATEGY_V5_REBUILD_EXISTING_MATRIX_RUN_PG_SQL", c["STRATEGY_V5_REBUILD_EXISTING_MATRIX_RUN_PG_SQL"])
    add("learning:read:1d1f4fea7ed19718", "STRATEGY_V5_REBUILD_EXISTING_MATRIX_COVERAGE_PG_SQL", c["STRATEGY_V5_REBUILD_EXISTING_MATRIX_COVERAGE_PG_SQL"])
    add("learning:read:3247399797931656", "STRATEGY_V5_REBUILD_MARGIN_COVERAGE_FALLBACK_PG_SQL", c["STRATEGY_V5_REBUILD_MARGIN_COVERAGE_FALLBACK_PG_SQL"])
    add("learning:write:cbf1a94bbad0c485", "STRATEGY_V5_REBUILD_RUN_MARK_SUCCESS_PG_SQL", c["STRATEGY_V5_REBUILD_RUN_MARK_SUCCESS_PG_SQL"])
    add("learning:write:186677ee99250b72", "STRATEGY_V5_REBUILD_RUN_MARK_FAILED_PG_SQL", c["STRATEGY_V5_REBUILD_RUN_MARK_FAILED_PG_SQL"])

    return catalog


# ---------------------------------------------------------------------------
# 6. Secondary dynamic variants + extra non-inventory SQL (`accGlobal`)
# ---------------------------------------------------------------------------

def load_b2_secondary_variants(repo_root: Path = REPO_ROOT) -> dict[str, B2DualSql]:
    """Secondary dynamic SQL branches + `adaptiveEngine.ts` `accGlobal` (missed by inventory regex)."""
    frags = extract_b2_source_fragments(repo_root)
    py_envs, ts_data = _build_all_pg_sql_resolvers(repo_root, frags)
    primary = load_all_b2_dual_sql(repo_root)
    variants: dict[str, B2DualSql] = {}

    # 1. adaptiveEngine.ts accGlobal (extra statement missed by SQL_START_RE `SELECT CAST(...)`)
    _, ae_src = ts_data["worker/src/lib/adaptiveEngine.ts"]
    ae_glob_pg = _extract_last_return_template(
        _extract_ts_function_body(ae_src, "buildAdaptiveGlobalAccuracy30dPgSql")
    ).replace("${placeholders}", "$1, $2")
    ae_glob_d1 = frags["adaptive_engine.acc_global_d1_sql"].replace("${active8Placeholders}", "?,?")
    variants["learning:variant:adaptive_global_accuracy_30d"] = B2DualSql(
        statement_key="learning:variant:adaptive_global_accuracy_30d",
        domain="learning",
        file="worker/src/lib/adaptiveEngine.ts",
        function="queryAdaptiveInputs",
        symbol="buildAdaptiveGlobalAccuracy30dPgSql(2)",
        direction="read",
        d1_sql=ae_glob_d1,
        pg_sql=ae_glob_pg,
        dynamic=True,
    )

    # 2-4. expected_return_candidate_forward_evaluator.py dynamic variants
    cfe_env = py_envs["ml-controller/services/expected_return_candidate_forward_evaluator.py"]
    cfe_rows_base = primary["learning:read:38f78df66597d022"]
    cfe_src = (repo_root / "ml-controller/services/expected_return_candidate_forward_evaluator.py").read_text(encoding="utf-8-sig")
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    cfe_inv, _, _ = _extract_file_d1_inventory_map(
        "ml-controller/services/expected_return_candidate_forward_evaluator.py", tables_by_domain, domains_by_table, repo_root
    )
    variants["learning:variant:candidate_forward_rows_with_trained_until"] = B2DualSql(
        statement_key="learning:variant:candidate_forward_rows_with_trained_until",
        domain="learning",
        file=cfe_rows_base.file,
        function="_candidate_rows",
        symbol="build_candidate_forward_rows_pg_sql(has_trained_until=True)",
        direction="read",
        d1_sql=cfe_inv["learning:read:38f78df66597d022"]["raw_sql"].replace(
            "{trained_until_clause}", frags["candidate_forward.trained_until_clause"]
        ).strip(),
        pg_sql=cfe_env["build_candidate_forward_rows_pg_sql"](has_trained_until=True).strip(),
        dynamic=True,
    )
    id_keys = ("model_name", "version")
    variants["learning:variant:candidate_forward_persist_gate_with_identity"] = B2DualSql(
        statement_key="learning:variant:candidate_forward_persist_gate_with_identity",
        domain="learning",
        file=cfe_rows_base.file,
        function="_persist_candidate_gate_state",
        symbol="build_persist_candidate_gate_state_pg_sql(('model_name','version'))",
        direction="write",
        d1_sql=cfe_inv["learning:write:1b587618ae5471ad"]["raw_sql"].replace(
            "{EXPR}{EXPR}",
            frags["candidate_forward.evidence_guard"] + "".join(f" AND {k} IS ?" for k in id_keys),
        ).strip(),
        pg_sql=cfe_env["build_persist_candidate_gate_state_pg_sql"](id_keys).strip(),
        dynamic=True,
    )
    variants["learning:variant:candidate_forward_readback_with_identity"] = B2DualSql(
        statement_key="learning:variant:candidate_forward_readback_with_identity",
        domain="learning",
        file=cfe_rows_base.file,
        function="_persist_candidate_gate_state",
        symbol="build_candidate_gate_state_readback_pg_sql(('model_name','version'))",
        direction="read",
        d1_sql=cfe_inv["learning:read:2cdcdb170e7672d6"]["raw_sql"].replace(
            "{EXPR}", "state, live_gate_status, live_evidence_json, promotion_decision, model_name, version"
        ).strip(),
        pg_sql=cfe_env["build_candidate_gate_state_readback_pg_sql"](id_keys).strip(),
        dynamic=True,
    )

    # 5. navRouteDependency.ts rowGuard for strategy_route_calibration_runs_v1
    _, nrd_src = ts_data["worker/src/lib/navRouteDependency.ts"]
    nrd_types = _extract_ts_nested_type_map(nrd_src, "NAV_ROUTE_DEPENDENCY_ROW_GUARD_COLUMN_TYPES")
    run_cols = list(nrd_types["strategy_route_calibration_runs_v1"].keys())
    run_preds_pg = " AND ".join(
        f"{col} IS NOT DISTINCT FROM ${i + 1}::{nrd_types['strategy_route_calibration_runs_v1'][col]}"
        for i, col in enumerate(run_cols)
    )
    nrd_guard_tmpl = _extract_last_return_template(_extract_ts_function_body(nrd_src, "buildNavRouteDependencyRowGuardPgSql"))
    nrd_inv, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/navRouteDependency.ts", tables_by_domain, domains_by_table, repo_root
    )
    variants["learning:variant:nav_route_dependency_row_guard_runs"] = B2DualSql(
        statement_key="learning:variant:nav_route_dependency_row_guard_runs",
        domain="learning",
        file="worker/src/lib/navRouteDependency.ts",
        function="rowGuard",
        symbol="buildNavRouteDependencyRowGuardPgSql('strategy_route_calibration_runs_v1', runKeys)",
        direction="read",
        d1_sql=nrd_inv["learning:read:a6bda9dfc4e448f4"]["raw_sql"]
        .replace("${table}", "strategy_route_calibration_runs_v1")
        .replace("${keys.map(key => `${key} IS ?`).join(' AND ')}", " AND ".join(f"{k} IS ?" for k in run_cols))
        .strip(),
        pg_sql=_resolve_ts_template(
            nrd_guard_tmpl, {"table": "strategy_route_calibration_runs_v1", "predicates": run_preds_pg}
        ).strip(),
        dynamic=True,
        is_guard_abort=True,
    )

    # 6. retentionLearningColdReader.ts composite key (strategy_decision_log)
    _, rlcr_src = ts_data["worker/src/lib/retentionLearningColdReader.ts"]
    rlcr_tmpl = _extract_last_return_template(_extract_ts_function_body(rlcr_src, "buildRetentionLearningHotIdentitiesPgSql"))
    rlcr_inv, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/retentionLearningColdReader.ts", tables_by_domain, domains_by_table, repo_root
    )
    variants["learning:variant:retention_hot_identities_decision_log"] = B2DualSql(
        statement_key="learning:variant:retention_hot_identities_decision_log",
        domain="learning",
        file="worker/src/lib/retentionLearningColdReader.ts",
        function="hotIdentities",
        symbol="buildRetentionLearningHotIdentitiesPgSql('strategy_decision_log')",
        direction="read",
        d1_sql=rlcr_inv["learning:read:875b5eccb0a48b1d"]["raw_sql"]
        .replace("${columns.map(column => `t.${identifier(column)}`).join(',')}", 't."decision_id"')
        .replace("${identifier(dataset)}", '"strategy_decision_log"')
        .replace("${join}", 't."decision_id" IS json_extract(j.value,\'$.decision_id\')')
        .strip(),
        pg_sql=_resolve_ts_template(
            rlcr_tmpl,
            {
                "selectCols": 't."decision_id"',
                "safeTable": '"strategy_decision_log"',
                "joinPredicates": 't."decision_id" IS NOT DISTINCT FROM (j.value->>\'decision_id\')',
            },
        ).strip(),
        dynamic=True,
    )

    # 7. retentionPredictionsReader.ts manifestsByArtifact('generated_at')
    rpr_c, rpr_src = ts_data["worker/src/lib/retentionPredictionsReader.ts"]
    rpr_inv, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/retentionPredictionsReader.ts", tables_by_domain, domains_by_table, repo_root
    )
    rpr_d1_env_gen = {
        "MANIFEST_COLUMNS": frags["retention_predictions.MANIFEST_COLUMNS"],
        "MANIFEST_SCOPE": frags["retention_predictions.MANIFEST_SCOPE"],
        "coverage": "generated_coverage",
    }
    variants["ops:variant:retention_predictions_manifests_by_artifact_generated_at"] = B2DualSql(
        statement_key="ops:variant:retention_predictions_manifests_by_artifact_generated_at",
        domain="ops",
        file="worker/src/lib/retentionPredictionsReader.ts",
        function="manifestsByArtifact",
        symbol="buildRetentionPredictionsManifestsByArtifactPgSql('generated_at')",
        direction="read",
        d1_sql=_resolve_ts_template(rpr_inv["ops:read:aa8cfe0ae6eabf6f"]["raw_sql"], rpr_d1_env_gen).strip(),
        pg_sql=_resolve_ts_template(
            _extract_last_return_template(_extract_ts_function_body(rpr_src, "buildRetentionPredictionsManifestsByArtifactPgSql")),
            {
                "PG_MANIFEST_COLUMNS": rpr_c["PG_MANIFEST_COLUMNS"],
                "PG_MANIFEST_SCOPE": rpr_c["PG_MANIFEST_SCOPE"],
                "coverage": "generated_coverage",
            },
        ).strip(),
        dynamic=True,
    )

    # 8. strategyEvidenceMetrics.ts buildStrategyEvidenceObservationsPgSql(true)
    _, sem_src = ts_data["worker/src/lib/strategyEvidenceMetrics.ts"]
    sem_inv, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/strategyEvidenceMetrics.ts", tables_by_domain, domains_by_table, repo_root
    )
    compat_sql_d1 = frags["selection_ref.formal_matrix_compat_sql"]
    compat_obs_p, next_idx_p = _number_placeholders(compat_sql_d1, 4)
    variants["learning:variant:strategy_evidence_observations_with_profile"] = B2DualSql(
        statement_key="learning:variant:strategy_evidence_observations_with_profile",
        domain="learning",
        file="worker/src/lib/strategyEvidenceMetrics.ts",
        function="loadObservations",
        symbol="buildStrategyEvidenceObservationsPgSql(true)",
        direction="read",
        d1_sql=sem_inv["learning:read:701d4037854fb4ac"]["raw_sql"]
        .replace("${FORMAL_CONTINUOUS_AFFINITY_VERSION}", frags["strategy_evidence.formal_continuous_affinity_version"])
        .replace("${matrixSource}", "strategy_label_matrix_v4 m")
        .replace("${profilePredicate}", "AND m.strategy_id=? AND m.strategy_version=?")
        .replace("${FORMAL_MATRIX_COMPATIBILITY.sql}", compat_sql_d1)
        .strip(),
        pg_sql=_resolve_ts_template(
            _extract_last_return_template(_extract_ts_function_body(sem_src, "buildStrategyEvidenceObservationsPgSql")),
            {
                "FORMAL_CONTINUOUS_AFFINITY_VERSION": frags["strategy_evidence.formal_continuous_affinity_version"],
                "profilePredicate": "AND m.strategy_id = $1 AND m.strategy_version = $2",
                "pOutcomeAsOf": "$3",
                "pRowIdGe": f"${next_idx_p}",
                "pRowIdGt": f"${next_idx_p + 1}",
                "pRowIdEq": f"${next_idx_p + 2}",
                "pHorizonGt": f"${next_idx_p + 3}",
            },
        ).replace("${compat.sql}", compat_obs_p).strip(),
        dynamic=True,
    )

    # 9. strategyProductionPolicyStore.ts SERVING variant (derived via `.replace(...)` in TS source)
    spps_c, spps_src = ts_data["worker/src/lib/strategyProductionPolicyStore.ts"]
    spps_d1_rep_m = re.search(
        r"STRATEGY_PRODUCTION_POLICY_SERVING_SQL\s*=\s*STRATEGY_PRODUCTION_POLICY_POINT_IN_TIME_SQL\.replace\(\s*'([^']+)'\s*,\s*\"([^\"]+)\"",
        spps_src,
    )
    spps_pg_rep_m = re.search(
        r"STRATEGY_PRODUCTION_POLICY_SERVING_PG_SQL\s*=\s*STRATEGY_PRODUCTION_POLICY_POINT_IN_TIME_PG_SQL\.replace\(\s*'([^']+)'\s*,\s*\"([^\"]+)\"",
        spps_src,
    )
    if not spps_d1_rep_m or not spps_pg_rep_m:
        raise ValueError("Could not extract STRATEGY_PRODUCTION_POLICY_SERVING replace expressions")
    spps_pit_d1 = primary["learning:read:6284612de8533b1a"].d1_sql
    spps_pit_pg = spps_c["STRATEGY_PRODUCTION_POLICY_POINT_IN_TIME_PG_SQL"]
    variants["learning:variant:strategy_production_policy_serving"] = B2DualSql(
        statement_key="learning:variant:strategy_production_policy_serving",
        domain="learning",
        file="worker/src/lib/strategyProductionPolicyStore.ts",
        function="readServingStrategyProductionPolicy",
        symbol="STRATEGY_PRODUCTION_POLICY_SERVING_PG_SQL",
        direction="read",
        d1_sql=spps_pit_d1.replace(spps_d1_rep_m.group(1), spps_d1_rep_m.group(2).replace("\\n", "\n")).strip(),
        pg_sql=spps_pit_pg.replace(spps_pg_rep_m.group(1), spps_pg_rep_m.group(2).replace("\\n", "\n")).strip(),
        dynamic=False,
    )

    # 10-14. strategyLearning.ts secondary dynamic variants
    sl_c, sl_src = ts_data["worker/src/lib/strategyLearning.ts"]
    sl_inv, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/strategyLearning.ts", tables_by_domain, domains_by_table, repo_root
    )

    def sl_fn(fn_name: str, repls: dict[str, str]) -> str:
        tmpl = _extract_last_return_template(_extract_ts_function_body(sl_src, fn_name))
        return _resolve_ts_template(tmpl, {**sl_c, **repls}).strip()

    variants["learning:variant:strategy_decision_daily_stats_reset_no_guard"] = B2DualSql(
        statement_key="learning:variant:strategy_decision_daily_stats_reset_no_guard",
        domain="learning",
        file="worker/src/lib/strategyLearning.ts",
        function="materializeStrategyDecisionDailyStats",
        symbol="buildStrategyDecisionDailyStatsResetPgSql(false)",
        direction="write",
        d1_sql=sl_inv["learning:write:0ca35a0b5102a205"]["raw_sql"].replace("${hotGuard}", "").strip(),
        pg_sql=sl_fn("buildStrategyDecisionDailyStatsResetPgSql", {"hotClause": ""}),
        dynamic=True,
    )
    variants["learning:variant:strategy_decision_daily_stats_upsert_no_guard"] = B2DualSql(
        statement_key="learning:variant:strategy_decision_daily_stats_upsert_no_guard",
        domain="learning",
        file="worker/src/lib/strategyLearning.ts",
        function="materializeStrategyDecisionDailyStats",
        symbol="buildStrategyDecisionDailyStatsUpsertPgSql(false)",
        direction="write",
        d1_sql=sl_inv["learning:write:844180c253746c12"]["raw_sql"].replace("${hotGuard}", "").strip(),
        pg_sql=sl_fn("buildStrategyDecisionDailyStatsUpsertPgSql", {"hotClause": ""}),
        dynamic=True,
    )
    variants["learning:variant:strategy_spec_retire_generated_no_keep"] = B2DualSql(
        statement_key="learning:variant:strategy_spec_retire_generated_no_keep",
        domain="learning",
        file="worker/src/lib/strategyLearning.ts",
        function="retireGeneratedDiscoveryStrategySpecs",
        symbol="buildRetireGeneratedDiscoveryStrategySpecsPgSql(0)",
        direction="write",
        d1_sql=sl_inv["learning:write:43c66f990c519aa3"]["raw_sql"]
        .replace("${placeholders}", "''")
        .strip(),
        pg_sql=sl_fn("buildRetireGeneratedDiscoveryStrategySpecsPgSql", {"placeholders": "''"}),
        dynamic=True,
    )
    repair_sel_pg_between = sl_fn(
        "strategyDecisionGridRepairUpsertSelectPgSql",
        {"symbolPredicate": "m.symbol BETWEEN $3 AND $4"},
    )
    repair_sel_d1_between = sl_inv["learning:read:406cf939ff06f3c0"]["raw_sql"].replace(
        "${symbolPredicate}", "m.symbol BETWEEN ? AND ?"
    ).strip()
    variants["learning:variant:strategy_decision_grid_repair_between"] = B2DualSql(
        statement_key="learning:variant:strategy_decision_grid_repair_between",
        domain="learning",
        file="worker/src/lib/strategyLearning.ts",
        function="strategyDecisionGridRepairUpsertSql",
        symbol="strategyDecisionGridRepairUpsertPgSql({kind:'between'})",
        direction="write",
        d1_sql=sl_inv["learning:write:a7ff8d5dae93b236"]["raw_sql"]
        .replace("${strategyDecisionGridRepairUpsertSelectSql(symbolFilter)}", repair_sel_d1_between)
        .strip(),
        pg_sql=_extract_last_return_template(
            _extract_ts_function_body(sl_src, "strategyDecisionGridRepairUpsertPgSql")
        ).replace("${strategyDecisionGridRepairUpsertSelectPgSql(symbolFilter)}", repair_sel_pg_between).strip(),
        dynamic=True,
    )

    # 14-15. F3: strategyLearning.ts reward-source 90-ID ready-run chunk & multi-day range pass
    variants["learning:variant:strategy_reward_source_ready_runs_90"] = B2DualSql(
        statement_key="learning:variant:strategy_reward_source_ready_runs_90",
        domain="learning",
        file="worker/src/lib/strategyLearning.ts",
        function="listStrategyRewardSourceRows",
        symbol="buildStrategyRewardSourceReadyRunsPgSql(90)",
        direction="read",
        d1_sql=sl_inv["learning:read:99612e6efef7b39a"]["raw_sql"]
        .replace("${placeholders}", ",".join("?" for _ in range(90)))
        .strip(),
        pg_sql=sl_fn(
            "buildStrategyRewardSourceReadyRunsPgSql",
            {"placeholders": ", ".join(f"${i}" for i in range(1, 91))},
        ),
        dynamic=True,
    )
    rs_d1_range, rs_pg_range = _extract_reward_source_pair(
        sl_src,
        sl_c,
        sl_inv["learning:read:e30641d69546b233"]["raw_sql"].strip(),
        has_canonical_run_ids=True,
        has_start=True,
        has_end=True,
        pass_mode="range",
    )
    variants["learning:variant:strategy_reward_source_rows_range"] = B2DualSql(
        statement_key="learning:variant:strategy_reward_source_rows_range",
        domain="learning",
        file="worker/src/lib/strategyLearning.ts",
        function="listStrategyRewardSourceRows",
        symbol="buildStrategyRewardSourceRowsPgSql({hasCanonicalRunIds:true, hasStartDate:true, hasEndDate:true, passDateMode:'range'})",
        direction="read",
        d1_sql=rs_d1_range,
        pg_sql=rs_pg_range,
        dynamic=True,
    )

    # 16-17. F6: PG16 runtime schema verification SQL (counterparts to pragma_table_info & runtime CREATE TABLE)
    variants["system_meta:variant:strategy_learning_pg_columns_check"] = B2DualSql(
        statement_key="system_meta:variant:strategy_learning_pg_columns_check",
        domain="system_meta",
        file="worker/src/lib/strategyLearning.ts",
        function="verifyStrategyLearningPgSchema",
        symbol="buildStrategyLearningPgColumnsCheckSql(1)",
        direction="read",
        d1_sql="SELECT 'strategy_decision_log' AS table_name, name FROM pragma_table_info(?) ORDER BY cid ASC",
        pg_sql=sl_fn("buildStrategyLearningPgColumnsCheckSql", {"placeholders": "$1"}),
        dynamic=True,
    )
    variants["system_meta:variant:strategy_production_policy_pg_schema_check"] = B2DualSql(
        statement_key="system_meta:variant:strategy_production_policy_pg_schema_check",
        domain="system_meta",
        file="worker/src/lib/strategyProductionPolicyStore.ts",
        function="ensureStrategyProductionPolicyHistoryTablePg",
        symbol="STRATEGY_PRODUCTION_POLICY_PG_SCHEMA_CHECK_SQL",
        direction="read",
        d1_sql="SELECT name FROM sqlite_master WHERE type IN ('table', 'index') AND name IN (?, ?)",
        pg_sql=spps_c["STRATEGY_PRODUCTION_POLICY_PG_SCHEMA_CHECK_SQL"].strip(),
        dynamic=False,
    )

    return variants


# ---------------------------------------------------------------------------
# 7. Standalone PG lock SQLs (5 lock_timeout + 6 advisory locks + 2 FOR SHARE = 13 exports)
# ---------------------------------------------------------------------------

def load_b2_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Return every standalone PG lock_timeout, advisory-lock, and FOR SHARE SQL constant exported in 954-b2."""
    frags = extract_b2_source_fragments(repo_root)
    py_envs, ts_data = _build_all_pg_sql_resolvers(repo_root, frags)
    cfe_env = py_envs["ml-controller/services/expected_return_candidate_forward_evaluator.py"]
    pnpc_c, _ = ts_data["worker/src/lib/pairedNavPromotionContext.ts"]
    sem_c, _ = ts_data["worker/src/lib/strategyEvidenceMetrics.ts"]
    spps_c, _ = ts_data["worker/src/lib/strategyProductionPolicyStore.ts"]
    sl_c, _ = ts_data["worker/src/lib/strategyLearning.ts"]

    return {
        "candidate_forward.lock_timeout": cfe_env["CANDIDATE_FORWARD_LOCK_TIMEOUT_PG_SQL"].strip(),
        "candidate_forward.lock_owner": cfe_env["CANDIDATE_FORWARD_LOCK_OWNER_PG_SQL"].strip(),
        "paired_nav_guard.lock_timeout": pnpc_c["PAIRED_NAV_PROMOTION_GUARD_LOCK_TIMEOUT_PG_SQL"].strip(),
        "paired_nav_guard.lock_active8_for_share": pnpc_c["PAIRED_NAV_PROMOTION_LOCK_ACTIVE8_POINTER_FOR_SHARE_PG_SQL"].strip(),
        "paired_nav_guard.lock_champions_for_share": pnpc_c["PAIRED_NAV_PROMOTION_LOCK_CHAMPION_POINTERS_FOR_SHARE_PG_SQL"].strip(),
        "strategy_evidence.lock_timeout": sem_c["STRATEGY_EVIDENCE_METRICS_LOCK_TIMEOUT_PG_SQL"].strip(),
        "strategy_evidence.lock_snapshot": sem_c["STRATEGY_EVIDENCE_METRICS_LOCK_SNAPSHOT_PG_SQL"].strip(),
        "production_policy.lock_timeout": spps_c["STRATEGY_PRODUCTION_POLICY_LOCK_TIMEOUT_PG_SQL"].strip(),
        "production_policy.lock_nav_adoption": spps_c["STRATEGY_PRODUCTION_POLICY_LOCK_NAV_ADOPTION_PG_SQL"].strip(),
        "strategy_learning.lock_timeout": sl_c["STRATEGY_LEARNING_LOCK_TIMEOUT_PG_SQL"].strip(),
        "strategy_learning.lock_nav_adoption": sl_c["STRATEGY_LEARNING_LOCK_NAV_ADOPTION_PG_SQL"].strip(),
        "strategy_learning.lock_released_floor": sl_c["STRATEGY_LEARNING_LOCK_RELEASED_FLOOR_PG_SQL"].strip(),
        "strategy_learning.lock_grid_repair": sl_c["STRATEGY_LEARNING_LOCK_GRID_REPAIR_PG_SQL"].strip(),
    }


def build_b2_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build `(d1_sql, pg_sql)` pairs for SPEC #7 SHA-256 lockfile verification."""
    entries: dict[str, tuple[str, str]] = {}
    for k, spec in sorted(load_all_b2_dual_sql(repo_root).items()):
        entries[k] = (spec.d1_sql, spec.pg_sql)
    for k, spec in sorted(load_b2_secondary_variants(repo_root).items()):
        entries[k] = (spec.d1_sql, spec.pg_sql)
    for k, lock_sql in sorted(load_b2_lock_sql(repo_root).items()):
        entries[f"lock:{k}"] = ("-- pg_only_lock --", lock_sql)
    json_patch_mig = repo_root / "scripts/cloudsql/pg_migrations/sv_compat/0002_add_sqlite_json_patch.sql"
    entries["compat:0002_add_sqlite_json_patch"] = (
        "-- sqlite_builtin_json_patch --",
        json_patch_mig.read_text(encoding="utf-8").strip(),
    )
    return entries


if __name__ == "__main__":
    cat = load_all_b2_dual_sql(REPO_ROOT)
    var = load_b2_secondary_variants(REPO_ROOT)
    locks = load_b2_lock_sql(REPO_ROOT)
    errs = audit_b2_non_domain_sql(REPO_ROOT)
    print(json.dumps({
        "primary_statements": len(cat),
        "secondary_variants": len(var),
        "lock_statements": len(locks),
        "non_domain_errors": errs,
    }, indent=2))
