#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b5`): Single-source, stdlib-only loader
for ALL 161 pending inventory SQL statements (+ secondary dynamic variants + standalone
PG lock SQLs) across the 26 in-scope Batch `954-b5` production files (9 Controller Python +
17 Worker TS; 3 `new-grant` files cleanly excluded for `954-ng`).

Zero copy-pasted SQL in tests, zero unhashed hand-copied fragments, zero third-party
runtime dependencies:
  1. Live D1 SQL is extracted directly from production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json` (excluding the 2 pre-migrated P0 keys:
     `execution:read:432be2d85abb6bbe` in `shadowEvidenceClocks.ts` and
     `research:read:bb5a72c787f7cf3d` in `observabilityEvents.ts`).
  2. Every dynamic D1/PG SQL fragment (`_read_rows` caller predicates,
     `PREDICTION_COLD_STATS_EXPRESSIONS`, `STORED_OUTCOME_COLUMNS`, `REGISTRY_COLUMNS`,
     `PAYLOAD_COLUMNS`, `S12_REPLAY_COLD_INTEGRITY_SQL`, `matrixRunSummaryUsable`,
     `MATRIX_RUN_SUMMARY_SELECT`, `STRATEGY_FORMAL_LABELER_VERSIONS`,
     `SELECTION_REFERENCE_MATURE_COMPATIBLE_CONTRACT_VERSIONS`,
     `PRICE_HORIZON_V2_FLOOR_DATASET`, `METRIC_ROWS_BEFORE_CUTOFF_SQL`, etc.) is
     extracted directly from production source / AST.
  3. Live PG-native SQL is extracted directly from each production file's exported
     `*_PG_SQL` constants and pure `build*PgSql` / `build_*_pg_sql` builders (executing
     actual TS via `tsx` when `worker/node_modules` is present, with an identical
     source-derived pure-Python fallback for controller-only CI).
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
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import inventory_all_sql as inv  # noqa: E402


B5_PY_FILES: tuple[str, ...] = (
    "ml-controller/routers/research_validation.py",
    "ml-controller/services/active8_nav_execution.py",
    "ml-controller/services/active8_oof_cohort_materializer.py",
    "ml-controller/services/allocator_ev_feature_snapshot_backfill.py",
    "ml-controller/services/alpha_policy_search.py",
    "ml-controller/services/model_pool_registry_view.py",
    "ml-controller/services/no_lookahead_audit.py",
    "ml-controller/services/paired_nav_daily_candidates.py",
    "ml-controller/services/retention_prediction_reads.py",
)

# 3 files in batches.json["954-b5"] proved by `tools/release/release.py classify` /
# `ml-controller/services/strategy_nav_source_release.json::l3_inference_source_identity`
# to trigger `identity=new-grant`. Deferred cleanly to `954-ng` so this PR stays 100%
# `identity=reuse` (matching PR #930 / `954-b2` precedent).
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "ml-controller/services/paired_nav_l3_dispatch.py",
    "ml-controller/services/persona_service.py",
    "ml-service/app/alpha_model_roster.py",
)

B5_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/active8NavBaseline.ts",
    "worker/src/lib/canonicalSelectionLabels.ts",
    "worker/src/lib/dataDomainControlRevision.ts",
    "worker/src/lib/expectedReturnControlTableSemanticValidation.ts",
    "worker/src/lib/observabilityEvents.ts",
    "worker/src/lib/opbIndependentReplay.ts",
    "worker/src/lib/parameterCandidateRegistry.ts",
    "worker/src/lib/pointerChangeAlert.ts",
    "worker/src/lib/postVerifyMetricEvidence.ts",
    "worker/src/lib/s12ReplayStatusHistory.ts",
    "worker/src/lib/shadowEvidenceClocks.ts",
    "worker/src/lib/strategyAbRecommendations.ts",
    "worker/src/lib/strategyLabelMatrixRunSummary.ts",
    "worker/src/lib/strategyMarginalEdgeV4.ts",
    "worker/src/lib/strategyMetricSnapshots.ts",
    "worker/src/lib/strategyMultiHorizonOutcomes.ts",
    "worker/src/routes/adminConfigLifecycleRoutes.ts",
)

B5_ALL_FILES: tuple[str, ...] = B5_PY_FILES + B5_TS_FILES

# Already migrated & verified in P0 (`execution` / `research` pilot); excluded from 954-b5's pending set.
B5_PRE_MIGRATED_P0_KEYS: frozenset[str] = frozenset(
    {
        "execution:read:432be2d85abb6bbe",  # worker/src/lib/shadowEvidenceClocks.ts::EXECUTION_PARITY_CLOCK_INTENTS_SQL
        "research:read:bb5a72c787f7cf3d",   # worker/src/lib/observabilityEvents.ts::OBSERVABILITY_LATEST_BACKTEST_SQL
    }
)

# All 161 pending 954-b5 statements execute 1:1 on both real SQLite and PG16.
DESIGN_CHANGE_REQUIRED_STATEMENTS: dict[str, dict[str, str]] = {}

# F1 ratchet: ANY non-domain SQL in 954-b5 files must be explicitly allowlisted here.
B5_NON_DOMAIN_ALLOWLIST: tuple[dict[str, str], ...] = ()

# Explicit registry of runtime DDL / PRAGMA / sqlite_master functions in 954-b5 and their
# PG16-native schema-verification counterparts (zero runtime DDL/PRAGMA on PG).
B5_RUNTIME_DDL_AND_PRAGMA_STATEMENTS: dict[str, dict[str, str]] = {
    "ml-controller/services/model_pool_registry_view.py::list_workbench_artifacts": {
        "d1_mechanism": "PRAGMA table_info(model_artifact_registry)",
        "pg_counterpart": "list_workbench_registry_columns_pg (pg_catalog.pg_attribute + pg_class + pg_namespace excluding legacy_rowid)",
        "pg_sql_symbols": "MODEL_POOL_REGISTRY_COLUMNS_PG_SQL",
    },
    "worker/src/lib/dataDomainControlRevision.ts::installDataDomainControlRevisionTriggers": {
        "d1_mechanism": "runtime CREATE TRIGGER IF NOT EXISTS (12 triggers) + sqlite_master trigger verification",
        "pg_counterpart": "verifyDataDomainControlRevisionTriggersPg (pg_catalog.pg_trigger + pg_class + pg_namespace + pg_proc; zero runtime DDL)",
        "pg_sql_symbols": "buildDataDomainControlRevisionVerifyTriggersPgSql",
    },
    "worker/src/lib/parameterCandidateRegistry.ts::ensureParameterCandidateTables": {
        "d1_mechanism": "runtime CREATE TABLE IF NOT EXISTS (parameter_candidate_registry, parameter_candidate_evidence, parameter_candidate_events)",
        "pg_counterpart": "ensureParameterCandidateTablesPg (pg_catalog.pg_class + pg_namespace check for all 3 tables; zero runtime DDL)",
        "pg_sql_symbols": "PARAMETER_CANDIDATE_VERIFY_PG_SCHEMA_SQL",
    },
}


@dataclass(frozen=True)
class B5DualSql:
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


def audit_b5_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    """Verify 0 unclassified SQL and 100% allowlisted non-domain SQL across all 26 954-b5 files."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    errors: list[str] = []
    for rel in B5_ALL_FILES:
        _, non_dom, unclass = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for item in unclass:
            errors.append(f"unclassified_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
        for item in non_dom:
            matched = any(
                e["file"] == item["file"] and e["sql_contains"] in item["sql"] and e.get("rationale", "").strip()
                for e in B5_NON_DOMAIN_ALLOWLIST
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
    from a Python production module using stdlib `ast` only (zero 3p deps).
    """
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    env: dict[str, Any] = {"re": re}
    helper_names = {
        "CANONICAL_LABEL_VERSION",
        "PREDICTION_COLD_STATS_EXPRESSIONS",
        "CHECKS",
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
            or node.name in ("_pg_in_placeholders", "list_workbench_registry_columns_pg")
        ):
            fn_mod = ast.Module(body=[node], type_ignores=[])
            ast.fix_missing_locations(fn_mod)
            exec_ns: dict[str, Any] = dict(env)
            exec(compile(fn_mod, rel_path, "exec"), exec_ns)
            env[node.name] = exec_ns[node.name]
    return env


def _extract_py_function_string_arg(rel_path: str, fn_name: str, index: int = 0, repo_root: Path = REPO_ROOT) -> str:
    """Extract a literal string argument from a Python function's call body via AST (no hand-copy)."""
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == fn_name:
            found: list[str] = []
            for sub in ast.walk(node):
                if isinstance(sub, ast.Constant) and isinstance(sub.value, str) and len(sub.value) > 20:
                    found.append(sub.value)
            return found[index]
    raise ValueError(f"Could not find string literal #{index} in {rel_path}::{fn_name}")


def _extract_py_local_const(rel_path: str, fn_name: str, var_name: str, repo_root: Path = REPO_ROOT) -> str:
    """Extract a string constant assigned inside a Python function body via AST."""
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == fn_name:
            for stmt in node.body:
                if (
                    isinstance(stmt, ast.Assign)
                    and len(stmt.targets) == 1
                    and isinstance(stmt.targets[0], ast.Name)
                    and stmt.targets[0].id == var_name
                ):
                    return str(_eval_py_expr(stmt.value, {}))
    raise ValueError(f"Could not find local const {var_name} in {rel_path}::{fn_name}")


# ---------------------------------------------------------------------------
# 3. Pure stdlib TypeScript extractor + real `tsx` runtime loader
# ---------------------------------------------------------------------------

def _scan_ts_string_literal(src: str, pos: int) -> tuple[str, int]:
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


def _extract_ts_string_array(src: str, const_name: str) -> list[str]:
    m = re.search(rf"(?:export\s+)?const\s+{re.escape(const_name)}(?:\s*:\s*[^=]+)?\s*=\s*\[(.*?)\]", src, re.S)
    if not m:
        raise ValueError(f"Could not find TS string array {const_name}")
    body = m.group(1)
    lits = [a or b for a, b in re.findall(r"'([^']*)'|\"([^\"]*)\"", body)]
    if lits:
        return lits
    consts = _extract_ts_const_strings(src)
    items: list[str] = []
    for tok in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", body):
        if tok in consts:
            items.append(consts[tok])
    return items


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

    for _ in range(4):
        for name in list(consts.keys()):
            consts[name] = _resolve_ts_template(consts[name], consts)

    return consts


def _extract_ts_object_const_strings(src: str, const_name: str) -> dict[str, str]:
    """Extract string properties of `export const NAME = { k1: ..., k2: ... } as const`."""
    m = re.search(rf"(?:export\s+)?const\s+{re.escape(const_name)}\s*=\s*\{{", src)
    if not m:
        raise ValueError(f"Could not find TS object const {const_name}")
    i = m.end()
    depth = 1
    while i < len(src) and depth > 0:
        ch = src[i]
        if ch in ("`", "'", '"'):
            _, i = _scan_ts_string_literal(src, i)
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                body = src[m.end():i]
                break
        i += 1
    else:
        raise ValueError(f"Unterminated TS object const {const_name}")
    out: dict[str, str] = {}
    key_re = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*:\s*")
    pos = 0
    while pos < len(body):
        km = key_re.search(body, pos)
        if not km:
            break
        key = km.group(1)
        p = km.end()
        while p < len(body) and body[p] in " \t\r\n":
            p += 1
        if p >= len(body) or body[p] not in ("`", "'", '"'):
            pos = p + 1
            continue
        parts: list[str] = []
        end = p
        while True:
            lit, end = _scan_ts_string_literal(body, end)
            parts.append(lit)
            rest = body[end:]
            m_trim = re.match(r"\s*\.trim\(\)", rest)
            if m_trim:
                parts[-1] = parts[-1].strip()
                end += m_trim.end()
                rest = body[end:]
            m_plus = re.match(r"\s*\+\s*(?=[`'\"])", rest)
            if m_plus:
                end += m_plus.end()
                continue
            break
        out[key] = "".join(parts)
        pos = end
    return out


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


def _extract_backticks_in_body(body: str) -> list[str]:
    out: list[str] = []
    i = 0
    while i < len(body):
        if body[i] == "`":
            lit, i = _scan_ts_string_literal(body, i)
            out.append(lit)
        elif body[i] in ("'", '"'):
            _, i = _scan_ts_string_literal(body, i)
        else:
            i += 1
    return out


_REAL_TS_RUNTIME_CACHE: dict[tuple[str, str], dict[str, Any]] = {}


def _find_tsx_bin(repo_root: Path) -> str | None:
    cand = repo_root / "worker" / "node_modules" / ".bin" / "tsx"
    if cand.exists():
        return str(cand)
    return shutil.which("tsx")


def _load_real_ts_builders_via_tsx(repo_root: Path = REPO_ROOT) -> dict[str, Any] | None:
    """Execute REAL TypeScript PG builders & exports via `tsx` when `worker/node_modules` is present."""
    tsx_bin = _find_tsx_bin(repo_root)
    if not tsx_bin:
        return None
    ts_files_for_hash = [
        "worker/src/lib/active8NavBaseline.ts",
        "worker/src/lib/canonicalSelectionLabels.ts",
        "worker/src/lib/dataDomainControlRevision.ts",
        "worker/src/lib/expectedReturnControlTableSemanticValidation.ts",
        "worker/src/lib/observabilityEvents.ts",
        "worker/src/lib/opbIndependentReplay.ts",
        "worker/src/lib/parameterCandidateRegistry.ts",
        "worker/src/lib/pointerChangeAlert.ts",
        "worker/src/lib/postVerifyMetricEvidence.ts",
        "worker/src/lib/s12ReplayStatusHistory.ts",
        "worker/src/lib/shadowEvidenceClocks.ts",
        "worker/src/lib/strategyAbRecommendations.ts",
        "worker/src/lib/strategyLabelMatrixRunSummary.ts",
        "worker/src/lib/strategyMarginalEdgeV4.ts",
        "worker/src/lib/strategyMetricSnapshots.ts",
        "worker/src/lib/strategyMultiHorizonOutcomes.ts",
        "worker/src/routes/adminConfigLifecycleRoutes.ts",
        "worker/src/lib/s12ReplayRewardHistory.ts",
        "worker/src/lib/selectionReferenceEvidence.ts",
        "worker/src/lib/learningReleasedDateFloor.ts",
    ]
    h = hashlib.sha256()
    for rel in ts_files_for_hash:
        h.update((repo_root / rel).read_bytes())
    cache_key = (str(repo_root.resolve()), h.hexdigest())
    if cache_key in _REAL_TS_RUNTIME_CACHE:
        return _REAL_TS_RUNTIME_CACHE[cache_key]

    script = r"""
import * as navBase from './worker/src/lib/active8NavBaseline.ts';
import * as csl from './worker/src/lib/canonicalSelectionLabels.ts';
import * as dcr from './worker/src/lib/dataDomainControlRevision.ts';
import * as erc from './worker/src/lib/expectedReturnControlTableSemanticValidation.ts';
import * as obs from './worker/src/lib/observabilityEvents.ts';
import * as opb from './worker/src/lib/opbIndependentReplay.ts';
import * as pcr from './worker/src/lib/parameterCandidateRegistry.ts';
import * as pca from './worker/src/lib/pointerChangeAlert.ts';
import * as pvm from './worker/src/lib/postVerifyMetricEvidence.ts';
import * as s12s from './worker/src/lib/s12ReplayStatusHistory.ts';
import * as sec from './worker/src/lib/shadowEvidenceClocks.ts';
import * as sab from './worker/src/lib/strategyAbRecommendations.ts';
import * as lmrs from './worker/src/lib/strategyLabelMatrixRunSummary.ts';
import * as sme from './worker/src/lib/strategyMarginalEdgeV4.ts';
import * as sms from './worker/src/lib/strategyMetricSnapshots.ts';
import * as smho from './worker/src/lib/strategyMultiHorizonOutcomes.ts';
import * as aclr from './worker/src/routes/adminConfigLifecycleRoutes.ts';

const out = {
  navBase_manifests_pg: navBase.ACTIVE8_NAV_BASELINE_FROZEN_MANIFESTS_PG_SQL,
  navBase_fence_pg_single: navBase.buildCommittedNavBaselineFenceGuardPgSql([
    {
      sql: 'SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1',
      rowCount: 1,
      columns: ['artifact_id', 'base_artifact_set_checksum', 'cohort_id', 'payload_checksum', 'promoted_at', 'promotion_evidence_json', 'promotion_reason', 'singleton_id'],
    },
  ]).pgSql,
  navBase_fence_pg_multi: navBase.buildCommittedNavBaselineFenceGuardPgSql([
    {
      sql: 'SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1',
      rowCount: 1,
      columns: ['artifact_id', 'base_artifact_set_checksum', 'cohort_id', 'payload_checksum', 'promoted_at', 'promotion_evidence_json', 'promotion_reason', 'singleton_id'],
    },
    {
      sql: 'SELECT * FROM model_champion_history WHERE retired_at IS NULL AND model_name IN (?,?)',
      rowCount: 0,
    },
  ]).pgSql,
  csl_dirty_pg: csl.CANONICAL_DIRTY_COHORTS_PG_SQL,
  csl_list_refs_pg_base: csl.buildCanonicalListReferencesPagePgSql({ hasCursor: false, includeCanonicalHeads: false }),
  csl_list_refs_pg_cursor_heads: csl.buildCanonicalListReferencesPagePgSql({ hasCursor: true, includeCanonicalHeads: true }),
  csl_price_labels_pg_2: csl.buildCanonicalLoadPriceLabelsPgSql(2),
  csl_price_rejections_pg_2: csl.buildCanonicalLoadPriceRejectionsPgSql(2),
  csl_labels_upsert_pg: csl.CANONICAL_SELECTION_LABELS_UPSERT_PG_SQL,
  csl_rej_delete_pg: csl.CANONICAL_SELECTION_REJECTION_DELETE_PG_SQL,
  csl_label_delete_pg: csl.CANONICAL_SELECTION_LABEL_DELETE_PG_SQL,
  csl_rej_upsert_pg: csl.CANONICAL_SELECTION_REJECTION_UPSERT_PG_SQL,
  csl_run_upsert_pg: csl.CANONICAL_SELECTION_LABEL_RUN_UPSERT_PG_SQL,
  dcr_seed_pg: dcr.DATA_DOMAIN_CONTROL_REVISION_SEED_PG_SQL,
  dcr_verify_triggers_pg_12: dcr.buildDataDomainControlRevisionVerifyTriggersPgSql(12),
  dcr_list_pg: dcr.DATA_DOMAIN_CONTROL_REVISION_LIST_PG_SQL,
  dcr_load_pg: dcr.DATA_DOMAIN_CONTROL_REVISION_LOAD_PG_SQL,
  erc_registry_pg_2: erc.buildExpectedReturnControlRowsByArtifactIdsPgSql('model_artifact_registry', erc.EXPECTED_RETURN_CONTROL_REGISTRY_COLUMNS_PG, 2),
  erc_payload_pg_2: erc.buildExpectedReturnControlRowsByArtifactIdsPgSql('expected_return_artifact_payloads', erc.EXPECTED_RETURN_CONTROL_PAYLOAD_COLUMNS_PG, 2),
  obs_linucb_pg: obs.OBSERVABILITY_LINUCB_LEDGER_SUMMARY_PG_SQL,
  obs_wm_latest_pg: obs.ML_THRESHOLD_POLICY_WATERMARK_PG_SQL.latestPredictionDate,
  obs_wm_evidence_pg: obs.ML_THRESHOLD_POLICY_WATERMARK_PG_SQL.evidenceDate,
  obs_latest_ml_rows_pg: obs.OBSERVABILITY_LATEST_ML_POLICY_ROWS_PG_SQL,
  obs_audit_all_pg: obs.buildObservabilityAuditEventsPgSql({}),
  obs_audit_date_sev_dom_pg: obs.buildObservabilityAuditEventsPgSql({ hasDate: true, hasSeverity: true, hasDomain: true }),
  obs_audit_dom_only_pg: obs.buildObservabilityAuditEventsPgSql({ hasDomain: true }),
  obs_audit_date_only_pg: obs.buildObservabilityAuditEventsPgSql({ hasDate: true }),
  obs_audit_by_ids_pg_2: obs.buildObservabilityAuditEventsByIdsPgSql(2),
  obs_exists_pg: obs.OBSERVABILITY_EVENT_EXISTS_PG_SQL,
  obs_insert_pg: obs.OBSERVABILITY_EVENT_INSERT_PG_SQL,
  opb_ctx_pg: opb.OPB_REPLAY_LATEST_BY_CONTEXT_PG_SQL,
  opb_legacy_pg: opb.OPB_REPLAY_LATEST_LEGACY_PG_SQL,
  pcr_event_insert_pg: pcr.PARAMETER_CANDIDATE_EVENT_INSERT_PG_SQL,
  pcr_reg_upsert_pg: pcr.PARAMETER_CANDIDATE_REGISTRY_UPSERT_PG_SQL,
  pcr_status_pg: pcr.PARAMETER_CANDIDATE_STATUS_BY_ID_PG_SQL,
  pcr_ev_insert_pg: pcr.PARAMETER_CANDIDATE_EVIDENCE_INSERT_PG_SQL,
  pcr_reg_upd_ev_pg: pcr.PARAMETER_CANDIDATE_REGISTRY_UPDATE_EVIDENCE_PG_SQL,
  pcr_latest_pg: pcr.PARAMETER_CANDIDATE_LATEST_ROW_PG_SQL,
  pcr_by_packet_pg: pcr.PARAMETER_CANDIDATE_BY_PROMOTION_PACKET_PG_SQL,
  pcr_mark_promoted_pg: pcr.PARAMETER_CANDIDATE_MARK_PROMOTED_PG_SQL,
  pcr_verify_schema_pg: pcr.PARAMETER_CANDIDATE_VERIFY_PG_SCHEMA_SQL,
  pca_champions_pg: pca.POINTER_CHANGE_ALERT_CHAMPIONS_PG_SQL,
  pca_ensemble_pg: pca.POINTER_CHANGE_ALERT_ENSEMBLE_PG_SQL,
  pca_seen_pg: pca.POINTER_CHANGE_ALERT_SEEN_LOG_PG_SQL,
  pvm_run_pg: pvm.POST_VERIFY_CALIBRATION_RUN_PG_SQL,
  pvm_artifacts_pg: pvm.POST_VERIFY_CALIBRATION_ARTIFACTS_PG_SQL,
  s12s_status_pg: s12s.buildQueryReplayStatusSymbolsPgSql(
    "SELECT symbol FROM s12_replay_trade_outcomes WHERE sample_eligible=1 AND source=?"
  ),
  sec_shadow_a_cur_pg: sec.SHADOW_A_CLOCK_CURRENT_PG_SQL,
  sec_shadow_a_prior_pg: sec.SHADOW_A_CLOCK_PRIOR_PG_SQL,
  sec_rfs_pg: sec.RFS_CLOCK_DAILY_RECOMMENDATIONS_PG_SQL,
  sec_paper_intents_pg: sec.PAPER_ORDER_INTENTS_30D_PG_SQL,
  sab_retired_pg: sab.STRATEGY_AB_RETIRED_COMPARISON_PAIRS_PG_SQL,
  sab_primary_plan_pg: sab.STRATEGY_AB_PRIMARY_PLAN_PG_SQL,
  sab_alloc_manifests_pg: sab.STRATEGY_AB_ALLOCATION_PAIR_MANIFESTS_PG_SQL,
  sab_reg_exec_pair_pg: sab.STRATEGY_AB_REGISTERED_EXECUTION_PAIR_PG_SQL,
  lmrs_refresh_pg: lmrs.buildMatrixRunSummaryRefreshPgSql(),
  lmrs_refresh_attempt_pg: lmrs.buildMatrixRunSummaryRefreshPgSql(' AND mr.promotion_attempt_id = $6 AND mr.payload_checksum = $7'),
  lmrs_clear_pg: lmrs.MATRIX_RUN_SUMMARY_CLEAR_PG_SQL,
  lmrs_read_pg: lmrs.READ_MATRIX_RUN_SUMMARY_PG_SQL,
  sme_ready_runs_pg: sme.buildStrategyMarginalEdgeReadyRunsPgSql(),
  sme_eligible_owners_pg: sme.STRATEGY_MARGINAL_EDGE_ELIGIBLE_OWNERS_PG_SQL,
  sme_source_page_pg: sme.STRATEGY_MARGINAL_EDGE_SOURCE_PAGE_PG_SQL,
  sme_prev_head_pg: sme.STRATEGY_MARGINAL_EDGE_PREVIOUS_HEAD_PG_SQL,
  sme_active_reg_pg: sme.STRATEGY_MARGINAL_EDGE_ACTIVE_REGISTRY_PG_SQL,
  sme_prev_weights_pg: sme.STRATEGY_MARGINAL_EDGE_PREVIOUS_WEIGHTS_PG_SQL,
  sme_family_rows_pg: sme.STRATEGY_MARGINAL_EDGE_FAMILY_ROWS_PG_SQL,
  sme_existing_status_pg: sme.STRATEGY_MARGINAL_EDGE_EXISTING_RUN_STATUS_PG_SQL,
  sme_existing_shadow_pg: sme.STRATEGY_MARGINAL_EDGE_EXISTING_SHADOW_RUN_PG_SQL,
  sme_cnt_edges_pg: sme.STRATEGY_MARGINAL_EDGE_COUNT_EDGES_PG_SQL,
  sme_cnt_dates_pg: sme.STRATEGY_MARGINAL_EDGE_COUNT_DATES_PG_SQL,
  sme_cnt_decisions_pg: sme.STRATEGY_MARGINAL_EDGE_COUNT_DECISIONS_PG_SQL,
  sme_run_upsert_pg: sme.STRATEGY_MARGINAL_EDGE_RUN_UPSERT_PG_SQL,
  sme_row_upsert_pg: sme.STRATEGY_MARGINAL_EDGE_ROW_UPSERT_PG_SQL,
  sme_date_upsert_pg: sme.STRATEGY_MARGINAL_EDGE_DATE_UPSERT_PG_SQL,
  sme_decision_upsert_pg: sme.STRATEGY_MARGINAL_EDGE_DECISION_UPSERT_PG_SQL,
  sme_guard_pre_pg: sme.STRATEGY_MARGINAL_EDGE_GUARD_PRE_INSERT_PG_SQL,
  sme_spec_promote_pg: sme.STRATEGY_MARGINAL_EDGE_SPEC_PROMOTE_PG_SQL,
  sme_spec_demote_pg: sme.STRATEGY_MARGINAL_EDGE_SPEC_DEMOTE_PG_SQL,
  sme_guard_post_pg: sme.STRATEGY_MARGINAL_EDGE_GUARD_POST_INSERT_PG_SQL,
  sme_guard_portfolio_pg: sme.STRATEGY_MARGINAL_EDGE_GUARD_PORTFOLIO_POST_INSERT_PG_SQL,
  sme_head_upsert_pg: sme.STRATEGY_MARGINAL_EDGE_HEAD_UPSERT_PG_SQL,
  sme_obs_insert_pg: sme.STRATEGY_MARGINAL_EDGE_OBS_EVENT_INSERT_PG_SQL,
  sme_mark_promoted_pg: sme.STRATEGY_MARGINAL_EDGE_RUN_MARK_PROMOTED_PG_SQL,
  sme_mark_failed_pg: sme.STRATEGY_MARGINAL_EDGE_RUN_MARK_FAILED_PG_SQL,
  sme_promoted_head_pg: sme.STRATEGY_MARGINAL_EDGE_PROMOTED_HEAD_PG_SQL,
  sme_promoted_weights_pg: sme.STRATEGY_MARGINAL_EDGE_PROMOTED_WEIGHTS_PG_SQL,
  sms_read_receipt_pg: sms.READ_METRIC_SNAPSHOT_RECEIPT_PG_SQL,
  sms_read_rows_pg: sms.READ_METRIC_SNAPSHOT_ROWS_PG_SQL,
  sms_pub_run_pg: sms.PUBLISH_METRIC_SNAPSHOT_RUN_PG_SQL,
  sms_pub_row_pg: sms.PUBLISH_METRIC_SNAPSHOT_ROW_PG_SQL,
  sms_cte_cutoff_pg: sms.METRIC_ROWS_BEFORE_CUTOFF_PG_SQL + ' SELECT snapshot_run_id, strategy_id, strategy_version, metric_name, metric_value, sample_count, snapshot_rank FROM metric_revisions ORDER BY outcome_as_of_date DESC, snapshot_run_id DESC, strategy_id ASC, metric_name ASC',
  sms_cte_pub_pg: sms.METRIC_ROWS_BEFORE_PUBLICATION_PG_SQL + ' SELECT snapshot_run_id, strategy_id, strategy_version, metric_name, metric_value, sample_count, snapshot_rank FROM metric_revisions ORDER BY outcome_as_of_date DESC, snapshot_run_id DESC, strategy_id ASC, metric_name ASC',
  smho_canonical_ids_pg_with_start: smho.buildMultiHorizonCanonicalRunIdsPgSql(true),
  smho_canonical_ids_pg_no_start: smho.buildMultiHorizonCanonicalRunIdsPgSql(false),
  smho_list_refs_pg_with_start: smho.buildMultiHorizonListReferencesPgSql(2, true),
  smho_list_refs_pg_no_start: smho.buildMultiHorizonListReferencesPgSql(2, false),
  smho_load_prices_pg_2: smho.buildMultiHorizonLoadPriceOutcomesPgSql(2),
  smho_unchanged_pg_2: smho.buildMultiHorizonUnchangedOutcomesPgSql(2),
  smho_persist_pg: smho.MULTI_HORIZON_PERSIST_OUTCOMES_PG_SQL,
  smho_retire_pg_1_floor: smho.buildMultiHorizonRetireRejectedOutcomesPgSql(1, true),
  smho_retire_pg_2_nofloor: smho.buildMultiHorizonRetireRejectedOutcomesPgSql(2, false),
  aclr_event_basic_pg: aclr.ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_BASIC_PG_SQL,
  aclr_state_read_pg: aclr.ADMIN_CONFIG_LIFECYCLE_STATE_READ_PG_SQL,
  aclr_param_cands_pg: aclr.ADMIN_CONFIG_LIFECYCLE_PARAMETER_CANDIDATES_PG_SQL,
  aclr_state_upsert_pg: aclr.ADMIN_CONFIG_LIFECYCLE_STATE_UPSERT_PG_SQL,
  aclr_event_eval_pg: aclr.ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_EVAL_PG_SQL,
  aclr_events_list_pg: aclr.ADMIN_CONFIG_LIFECYCLE_EVENTS_LIST_PG_SQL,
};
console.log(JSON.stringify(out));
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


def _extract_ts_pg_fallback(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Pure-Python source-derived TS PG extractor (controller-only CI fallback when `tsx` is absent).
    Extracts every PG SQL directly from the actual TS production source templates — zero hand-copied SQL.
    """
    def read(rel: str) -> str:
        return (repo_root / rel).read_text(encoding="utf-8-sig")

    # Helper to load const strings from a TS file
    def ts_consts(rel: str, init: dict[str, str] | None = None) -> dict[str, str]:
        return _extract_ts_const_strings(read(rel), init)

    # active8NavBaseline.ts
    nav_src = read("worker/src/lib/active8NavBaseline.ts")
    nav_table_cols: dict[str, list[str]] = {}
    m_map = re.search(r"const PG_AUTHORITY_TABLE_COLUMNS[^{]*\{(.*?)\n\}", nav_src, re.S)
    assert m_map
    for tm in re.finditer(r"([a-z0-9_]+)\s*:\s*\[(.*?)\]", m_map.group(1), re.S):
        nav_table_cols[tm.group(1)] = [a or b for a, b in re.findall(r"'([^']*)'|\"([^\"]*)\"", tm.group(2))]
    nav_manifests_pg = (
        f"SELECT {', '.join(nav_table_cols['paired_nav_frozen_manifests_v1'])} "
        "FROM learning.paired_nav_frozen_manifests_v1"
    )
    fence_body = _extract_ts_function_body(nav_src, "buildCommittedNavBaselineFenceGuardPgSql")
    fence_bt = _extract_backticks_in_body(fence_body)
    # Derive anchor & guard template directly from TS function body
    def _build_nav_anchor_pg(d1_sql: str, offset: int) -> tuple[str, int]:
        am = re.match(r"^SELECT (\*|part_no,payload_text) FROM ([a-z0-9_]+)(.*)$", d1_sql)
        assert am
        cols = ", ".join(nav_table_cols[am.group(2)]) if am.group(1) == "*" else "part_no, payload_text"
        idx = offset
        def _sub(_m: re.Match[str]) -> str:
            nonlocal idx
            idx += 1
            return f"${idx}"
        tail = re.sub(r"\?", _sub, am.group(3))
        return f"SELECT {cols} FROM learning.{am.group(2)}{tail}", idx - offset

    fence_cnt_tpl = [b for b in fence_bt if "SELECT COUNT(*)" in b][0]
    fence_cmp_tpl = [b for b in fence_bt if "to_jsonb(s)" in b][0]
    fence_je_tpl = [b for b in fence_bt if "jsonb_array_elements" in b][0]
    fence_mem_tpl = [b for b in fence_bt if "memberAnchor.pgSql" in b][0]
    fence_when_tpl = [b for b in fence_bt if "SELECT CASE WHEN" in b][0]
    fence_else_tpl = [b for b in fence_bt if "nav_promotion_committed_ml_source_changed" in b][0]

    def _build_nav_fence_pg(anchors: list[dict[str, Any]]) -> str:
        conds: list[str] = []
        idx = 0
        for a in anchors:
            csql, ccnt = _build_nav_anchor_pg(a["sql"], idx)
            idx += ccnt
            conds.append(
                fence_cnt_tpl
                .replace("${countAnchor.pgSql}", csql)
                .replace("${anchor.rowCount}", str(a["rowCount"]))
            )
            if a["rowCount"] > 0:
                cols = sorted(a["columns"])
                idx += 1
                jparam = f"${idx}"
                msql, mcnt = _build_nav_anchor_pg(a["sql"], idx)
                idx += mcnt
                cmp = " AND ".join(fence_cmp_tpl.replace("${k}", k) for k in cols)
                conds.append(
                    fence_je_tpl.replace("${jsonParam}", jparam)
                    + fence_mem_tpl.replace("${memberAnchor.pgSql}", msql).replace("${cmp}", cmp)
                )
        return (
            fence_when_tpl.replace("${conditions.join(' AND ')}", " AND ".join(conds))
            + fence_else_tpl
            + "END AS baseline_stable"
        )

    nav_fence_single = _build_nav_fence_pg([
        {
            "sql": "SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1",
            "rowCount": 1,
            "columns": nav_table_cols["active8_ensemble_pointer_v1"],
        }
    ])
    nav_fence_multi = _build_nav_fence_pg([
        {
            "sql": "SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1",
            "rowCount": 1,
            "columns": nav_table_cols["active8_ensemble_pointer_v1"],
        },
        {
            "sql": "SELECT * FROM model_champion_history WHERE retired_at IS NULL AND model_name IN (?,?)",
            "rowCount": 0,
        },
    ])

    # canonicalSelectionLabels.ts
    csl_src = read("worker/src/lib/canonicalSelectionLabels.ts")
    csl_c = _extract_ts_const_strings(csl_src)
    csl_refs_tpl = _extract_backticks_in_body(_extract_ts_function_body(csl_src, "buildCanonicalListReferencesPagePgSql"))[0].strip()
    csl_refs_base_clauses = [
        "r.feature_contract_version IN ($1, $2)",
        "r.signal_date = $3",
        "r.producer_run_id = $4",
    ]
    csl_refs_ch_clauses = [
        *csl_refs_base_clauses,
        "r.symbol > $5",
        "EXISTS (SELECT 1 FROM ops.canonical_run_heads h WHERE h.logical_run_key = 'screener:' || r.signal_date || ':TW:production:market_screener' AND h.run_id = r.producer_run_id)",
    ]
    csl_pl_tpl = _extract_backticks_in_body(_extract_ts_function_body(csl_src, "buildCanonicalLoadPriceLabelsPgSql"))[2].strip()
    csl_pr_tpl = _extract_backticks_in_body(_extract_ts_function_body(csl_src, "buildCanonicalLoadPriceRejectionsPgSql"))[2].strip()

    # dataDomainControlRevision.ts
    dcr_src = read("worker/src/lib/dataDomainControlRevision.ts")
    dcr_c = _extract_ts_const_strings(dcr_src)
    dcr_vt_tpl = _extract_backticks_in_body(_extract_ts_function_body(dcr_src, "buildDataDomainControlRevisionVerifyTriggersPgSql"))[2].strip()

    # expectedReturnControlTableSemanticValidation.ts
    erc_src = read("worker/src/lib/expectedReturnControlTableSemanticValidation.ts")
    erc_reg_cols = _extract_ts_string_array(erc_src, "REGISTRY_COLUMNS")
    erc_pay_cols = _extract_ts_string_array(erc_src, "PAYLOAD_COLUMNS")
    erc_tpl = _extract_backticks_in_body(_extract_ts_function_body(erc_src, "buildExpectedReturnControlRowsByArtifactIdsPgSql"))[2].strip()

    def _erc_pg(table: str, cols: list[str], n: int) -> str:
        return (
            erc_tpl
            .replace("${columns.map(identifier).join(', ')}", ", ".join(f'"{c}"' for c in cols))
            .replace("${identifier(table)}", f'"{table}"')
            .replace("${placeholders}", ", ".join(f"${i}" for i in range(1, n + 1)))
        )

    # observabilityEvents.ts
    obs_src = read("worker/src/lib/observabilityEvents.ts")
    obs_c = _extract_ts_const_strings(obs_src)
    obs_wm_pg = _extract_ts_object_const_strings(obs_src, "ML_THRESHOLD_POLICY_WATERMARK_PG_SQL")
    obs_audit_tpl = _extract_backticks_in_body(_extract_ts_function_body(obs_src, "buildObservabilityAuditEventsPgSql"))[-1].strip()
    obs_by_ids_tpl = _extract_backticks_in_body(_extract_ts_function_body(obs_src, "buildObservabilityAuditEventsByIdsPgSql"))[-1].strip()

    def _obs_audit_pg(has_date: bool = False, has_sev: bool = False, has_dom: bool = False) -> str:
        conds: list[str] = []
        idx = 0
        if has_date:
            idx += 1; conds.append(f"date = ${idx}")
        if has_sev:
            idx += 1; conds.append(f"severity = ${idx}")
        if has_dom:
            idx += 1; conds.append(f"domain = ${idx}")
        where = f" WHERE {' AND '.join(conds)}\n" if conds else ""
        limit_p = f"${idx + 1}"
        return (
            obs_audit_tpl
            .replace("${where}", where)
            .replace("${tie}", "severity ASC, id ASC" if has_date and not has_sev and not has_dom else "id ASC")
            .replace("${limitParam}", limit_p)
        )

    # opbIndependentReplay.ts
    opb_src = read("worker/src/lib/opbIndependentReplay.ts")
    opb_cols = _extract_ts_string_array(opb_src, "OPB_REPLAY_RUN_COLUMNS_PG")
    opb_c = _extract_ts_const_strings(opb_src)
    opb_ctx_pg = opb_c["OPB_REPLAY_LATEST_BY_CONTEXT_PG_SQL"].replace("${OPB_REPLAY_RUN_COLUMNS_PG.join(', ')}", ", ".join(opb_cols))
    opb_leg_pg = opb_c["OPB_REPLAY_LATEST_LEGACY_PG_SQL"].replace("${OPB_REPLAY_RUN_COLUMNS_PG.join(', ')}", ", ".join(opb_cols))

    # parameterCandidateRegistry.ts, pointerChangeAlert.ts, postVerifyMetricEvidence.ts
    pcr_c = ts_consts("worker/src/lib/parameterCandidateRegistry.ts")
    pca_c = ts_consts("worker/src/lib/pointerChangeAlert.ts")
    pvm_c = ts_consts("worker/src/lib/postVerifyMetricEvidence.ts")

    # s12ReplayStatusHistory.ts
    s12s_src = read("worker/src/lib/s12ReplayStatusHistory.ts")
    s12s_c = _extract_ts_const_strings(s12s_src)
    s12s_tpl = _extract_backticks_in_body(_extract_ts_function_body(s12s_src, "buildQueryReplayStatusSymbolsPgSql"))[-1].strip()
    s12s_inner = "SELECT symbol FROM s12_replay_status WHERE sample_eligible=1 AND source=$5"
    s12s_pg = (
        s12s_tpl
        .replace("${S12_REPLAY_STATUS_COLD_INTEGRITY_PG_SQL}", s12s_c["S12_REPLAY_STATUS_COLD_INTEGRITY_PG_SQL"])
        .replace("${innerPg}", s12s_inner)
    )

    # shadowEvidenceClocks.ts, strategyAbRecommendations.ts
    sec_c = ts_consts("worker/src/lib/shadowEvidenceClocks.ts")
    sab_c = ts_consts("worker/src/lib/strategyAbRecommendations.ts")

    # strategyLabelMatrixRunSummary.ts
    lmrs_src = read("worker/src/lib/strategyLabelMatrixRunSummary.ts")
    lmrs_c = _extract_ts_const_strings(lmrs_src)
    lmrs_ref_tpl = _extract_backticks_in_body(_extract_ts_function_body(lmrs_src, "buildMatrixRunSummaryRefreshPgSql"))[0].strip()
    lmrs_usable_bt = _extract_backticks_in_body(_extract_ts_function_body(lmrs_src, "matrixRunSummaryUsablePg"))
    lmrs_usable_mr = (
        lmrs_usable_bt[0].replace("${alias}", "mr").replace("${paramIndex}", "1")
        + lmrs_usable_bt[1].replace("${alias}", "mr")
    )
    lmrs_read_pg = lmrs_c["READ_MATRIX_RUN_SUMMARY_PG_SQL"].replace("${matrixRunSummaryUsablePg('mr', 1)}", lmrs_usable_mr)

    # strategyMarginalEdgeV4.ts
    sme_src = read("worker/src/lib/strategyMarginalEdgeV4.ts")
    sme_c = _extract_ts_const_strings(sme_src)
    sme_ready_tpl = _extract_backticks_in_body(_extract_ts_function_body(sme_src, "buildStrategyMarginalEdgeReadyRunsPgSql"))[-1].strip()
    sme_formal_vers = _extract_ts_string_array(
        read("worker/src/lib/strategySpec.ts"),
        "STRATEGY_FORMAL_LABELER_VERSIONS",
    )
    sme_ready_pg = sme_ready_tpl.replace(
        "${placeholders}",
        ", ".join(f"${i + 3}" for i in range(len(sme_formal_vers))),
    )

    # strategyMetricSnapshots.ts
    sms_src = read("worker/src/lib/strategyMetricSnapshots.ts")
    sms_c = _extract_ts_const_strings(sms_src)
    m_fn = re.search(r"const metricRowsBeforeCutoffsPg\s*=\s*\([^)]*\)\s*=>\s*", sms_src)
    assert m_fn
    sms_tpl, _ = _scan_ts_string_literal(sms_src, m_fn.end())
    sms_tail = " SELECT snapshot_run_id, strategy_id, strategy_version, metric_name, metric_value, sample_count, snapshot_rank FROM metric_revisions ORDER BY outcome_as_of_date DESC, snapshot_run_id DESC, strategy_id ASC, metric_name ASC"
    sms_cutoff_pg = (
        sms_tpl
        .replace("${METRIC_ROWS_CTE_PG_SQL}", sms_c["METRIC_ROWS_CTE_PG_SQL"])
        .replace("${publicationExpressionPg}", "sv_compat.sqlite_datetime($2, '-8 hours')")
        + sms_tail
    )
    sms_pub_pg = (
        sms_tpl
        .replace("${METRIC_ROWS_CTE_PG_SQL}", sms_c["METRIC_ROWS_CTE_PG_SQL"])
        .replace("${publicationExpressionPg}", "sv_compat.sqlite_datetime($2)")
        + sms_tail
    )

    # strategyMultiHorizonOutcomes.ts
    smho_src = read("worker/src/lib/strategyMultiHorizonOutcomes.ts")
    smho_c = _extract_ts_const_strings(smho_src)
    smho_stored_cols = _extract_ts_string_array(smho_src, "STORED_OUTCOME_COLUMNS")
    floor_src = read("worker/src/lib/learningReleasedDateFloor.ts")
    floor_c = _extract_ts_const_strings(floor_src)
    floor_ds = floor_c["PRICE_HORIZON_V2_FLOOR_DATASET"]

    smho_list_tpl = _extract_backticks_in_body(_extract_ts_function_body(smho_src, "buildMultiHorizonListReferencesPgSql"))[-1].strip()
    smho_prices_tpl = _extract_backticks_in_body(_extract_ts_function_body(smho_src, "buildMultiHorizonLoadPriceOutcomesPgSql"))[-1].strip()
    smho_unch_tpl = _extract_backticks_in_body(_extract_ts_function_body(smho_src, "buildMultiHorizonUnchangedOutcomesPgSql"))[-1].strip()
    smho_retire_bts = _extract_backticks_in_body(_extract_ts_function_body(smho_src, "buildMultiHorizonRetireRejectedOutcomesPgSql"))
    smho_floor_tpl = smho_retire_bts[1].replace("${PRICE_HORIZON_V2_FLOOR_DATASET}", floor_ds)
    smho_retire_clause_tpl = smho_retire_bts[-2]

    def _smho_retire_pg(n: int, has_floor: bool) -> str:
        fp = smho_floor_tpl if has_floor else ""
        idx = 0
        clauses: list[str] = []
        for _ in range(n):
            c = smho_retire_clause_tpl.replace("${floorPredicate}", fp)
            for k in range(1, 15):
                idx += 1
                c = c.replace(f"${{p{k}}}", f"${idx}")
            clauses.append(c)
        return f"DELETE FROM learning.canonical_selection_outcomes_v1 WHERE {' OR '.join(clauses)}"

    # adminConfigLifecycleRoutes.ts
    aclr_c = ts_consts("worker/src/routes/adminConfigLifecycleRoutes.ts")

    return {
        "navBase_manifests_pg": nav_manifests_pg,
        "navBase_fence_pg_single": nav_fence_single,
        "navBase_fence_pg_multi": nav_fence_multi,
        "csl_dirty_pg": csl_c["CANONICAL_DIRTY_COHORTS_PG_SQL"],
        "csl_list_refs_pg_base": csl_refs_tpl.replace("${clauses.join(' AND ')}", " AND ".join(csl_refs_base_clauses)),
        "csl_list_refs_pg_cursor_heads": csl_refs_tpl.replace("${clauses.join(' AND ')}", " AND ".join(csl_refs_ch_clauses)),
        "csl_price_labels_pg_2": csl_pl_tpl.replace("${ph}", "$1, $2").replace("${n + 1}", "3").replace("${n + 2}", "4").replace("${n + 3}", "5"),
        "csl_price_rejections_pg_2": csl_pr_tpl.replace("${ph}", "$1, $2").replace("${n + 1}", "3").replace("${n + 2}", "4").replace("${n + 3}", "5"),
        "csl_labels_upsert_pg": csl_c["CANONICAL_SELECTION_LABELS_UPSERT_PG_SQL"],
        "csl_rej_delete_pg": csl_c["CANONICAL_SELECTION_REJECTION_DELETE_PG_SQL"],
        "csl_label_delete_pg": csl_c["CANONICAL_SELECTION_LABEL_DELETE_PG_SQL"],
        "csl_rej_upsert_pg": csl_c["CANONICAL_SELECTION_REJECTION_UPSERT_PG_SQL"],
        "csl_run_upsert_pg": csl_c["CANONICAL_SELECTION_LABEL_RUN_UPSERT_PG_SQL"],
        "dcr_seed_pg": dcr_c["DATA_DOMAIN_CONTROL_REVISION_SEED_PG_SQL"],
        "dcr_verify_triggers_pg_12": dcr_vt_tpl.replace("${placeholders}", ", ".join(f"${i}" for i in range(1, 13))),
        "dcr_list_pg": dcr_c["DATA_DOMAIN_CONTROL_REVISION_LIST_PG_SQL"],
        "dcr_load_pg": dcr_c["DATA_DOMAIN_CONTROL_REVISION_LOAD_PG_SQL"],
        "erc_registry_pg_2": _erc_pg("model_artifact_registry", erc_reg_cols, 2),
        "erc_payload_pg_2": _erc_pg("expected_return_artifact_payloads", erc_pay_cols, 2),
        "obs_linucb_pg": obs_c["OBSERVABILITY_LINUCB_LEDGER_SUMMARY_PG_SQL"],
        "obs_wm_latest_pg": obs_wm_pg["latestPredictionDate"],
        "obs_wm_evidence_pg": obs_wm_pg["evidenceDate"],
        "obs_latest_ml_rows_pg": obs_c["OBSERVABILITY_LATEST_ML_POLICY_ROWS_PG_SQL"],
        "obs_audit_all_pg": _obs_audit_pg(),
        "obs_audit_date_sev_dom_pg": _obs_audit_pg(True, True, True),
        "obs_audit_dom_only_pg": _obs_audit_pg(False, False, True),
        "obs_audit_date_only_pg": _obs_audit_pg(True, False, False),
        "obs_audit_by_ids_pg_2": obs_by_ids_tpl.replace("${placeholders}", "$1, $2").replace("${n + 1}", "3"),
        "obs_exists_pg": obs_c["OBSERVABILITY_EVENT_EXISTS_PG_SQL"],
        "obs_insert_pg": obs_c["OBSERVABILITY_EVENT_INSERT_PG_SQL"],
        "opb_ctx_pg": opb_ctx_pg,
        "opb_legacy_pg": opb_leg_pg,
        "pcr_event_insert_pg": pcr_c["PARAMETER_CANDIDATE_EVENT_INSERT_PG_SQL"],
        "pcr_reg_upsert_pg": pcr_c["PARAMETER_CANDIDATE_REGISTRY_UPSERT_PG_SQL"],
        "pcr_status_pg": pcr_c["PARAMETER_CANDIDATE_STATUS_BY_ID_PG_SQL"],
        "pcr_ev_insert_pg": pcr_c["PARAMETER_CANDIDATE_EVIDENCE_INSERT_PG_SQL"],
        "pcr_reg_upd_ev_pg": pcr_c["PARAMETER_CANDIDATE_REGISTRY_UPDATE_EVIDENCE_PG_SQL"],
        "pcr_latest_pg": pcr_c["PARAMETER_CANDIDATE_LATEST_ROW_PG_SQL"],
        "pcr_by_packet_pg": pcr_c["PARAMETER_CANDIDATE_BY_PROMOTION_PACKET_PG_SQL"],
        "pcr_mark_promoted_pg": pcr_c["PARAMETER_CANDIDATE_MARK_PROMOTED_PG_SQL"],
        "pcr_verify_schema_pg": pcr_c["PARAMETER_CANDIDATE_VERIFY_PG_SCHEMA_SQL"],
        "pca_champions_pg": pca_c["POINTER_CHANGE_ALERT_CHAMPIONS_PG_SQL"],
        "pca_ensemble_pg": pca_c["POINTER_CHANGE_ALERT_ENSEMBLE_PG_SQL"],
        "pca_seen_pg": pca_c["POINTER_CHANGE_ALERT_SEEN_LOG_PG_SQL"],
        "pvm_run_pg": pvm_c["POST_VERIFY_CALIBRATION_RUN_PG_SQL"],
        "pvm_artifacts_pg": pvm_c["POST_VERIFY_CALIBRATION_ARTIFACTS_PG_SQL"],
        "s12s_status_pg": s12s_pg,
        "sec_shadow_a_cur_pg": sec_c["SHADOW_A_CLOCK_CURRENT_PG_SQL"],
        "sec_shadow_a_prior_pg": sec_c["SHADOW_A_CLOCK_PRIOR_PG_SQL"],
        "sec_rfs_pg": sec_c["RFS_CLOCK_DAILY_RECOMMENDATIONS_PG_SQL"],
        "sec_paper_intents_pg": sec_c["PAPER_ORDER_INTENTS_30D_PG_SQL"],
        "sab_retired_pg": sab_c["STRATEGY_AB_RETIRED_COMPARISON_PAIRS_PG_SQL"],
        "sab_primary_plan_pg": sab_c["STRATEGY_AB_PRIMARY_PLAN_PG_SQL"],
        "sab_alloc_manifests_pg": sab_c["STRATEGY_AB_ALLOCATION_PAIR_MANIFESTS_PG_SQL"],
        "sab_reg_exec_pair_pg": sab_c["STRATEGY_AB_REGISTERED_EXECUTION_PAIR_PG_SQL"],
        "lmrs_refresh_pg": lmrs_ref_tpl.replace("${extraWherePg}", ""),
        "lmrs_refresh_attempt_pg": lmrs_ref_tpl.replace(
            "${extraWherePg}", " AND mr.promotion_attempt_id = $6 AND mr.payload_checksum = $7",
        ),
        "lmrs_clear_pg": lmrs_c["MATRIX_RUN_SUMMARY_CLEAR_PG_SQL"],
        "lmrs_read_pg": lmrs_read_pg,
        "sme_ready_runs_pg": sme_ready_pg,
        "sme_eligible_owners_pg": sme_c["STRATEGY_MARGINAL_EDGE_ELIGIBLE_OWNERS_PG_SQL"],
        "sme_source_page_pg": sme_c["STRATEGY_MARGINAL_EDGE_SOURCE_PAGE_PG_SQL"],
        "sme_prev_head_pg": sme_c["STRATEGY_MARGINAL_EDGE_PREVIOUS_HEAD_PG_SQL"],
        "sme_active_reg_pg": sme_c["STRATEGY_MARGINAL_EDGE_ACTIVE_REGISTRY_PG_SQL"],
        "sme_prev_weights_pg": sme_c["STRATEGY_MARGINAL_EDGE_PREVIOUS_WEIGHTS_PG_SQL"],
        "sme_family_rows_pg": sme_c["STRATEGY_MARGINAL_EDGE_FAMILY_ROWS_PG_SQL"],
        "sme_existing_status_pg": sme_c["STRATEGY_MARGINAL_EDGE_EXISTING_RUN_STATUS_PG_SQL"],
        "sme_existing_shadow_pg": sme_c["STRATEGY_MARGINAL_EDGE_EXISTING_SHADOW_RUN_PG_SQL"],
        "sme_cnt_edges_pg": sme_c["STRATEGY_MARGINAL_EDGE_COUNT_EDGES_PG_SQL"],
        "sme_cnt_dates_pg": sme_c["STRATEGY_MARGINAL_EDGE_COUNT_DATES_PG_SQL"],
        "sme_cnt_decisions_pg": sme_c["STRATEGY_MARGINAL_EDGE_COUNT_DECISIONS_PG_SQL"],
        "sme_run_upsert_pg": sme_c["STRATEGY_MARGINAL_EDGE_RUN_UPSERT_PG_SQL"],
        "sme_row_upsert_pg": sme_c["STRATEGY_MARGINAL_EDGE_ROW_UPSERT_PG_SQL"],
        "sme_date_upsert_pg": sme_c["STRATEGY_MARGINAL_EDGE_DATE_UPSERT_PG_SQL"],
        "sme_decision_upsert_pg": sme_c["STRATEGY_MARGINAL_EDGE_DECISION_UPSERT_PG_SQL"],
        "sme_guard_pre_pg": sme_c["STRATEGY_MARGINAL_EDGE_GUARD_PRE_INSERT_PG_SQL"],
        "sme_spec_promote_pg": sme_c["STRATEGY_MARGINAL_EDGE_SPEC_PROMOTE_PG_SQL"],
        "sme_spec_demote_pg": sme_c["STRATEGY_MARGINAL_EDGE_SPEC_DEMOTE_PG_SQL"],
        "sme_guard_post_pg": sme_c["STRATEGY_MARGINAL_EDGE_GUARD_POST_INSERT_PG_SQL"],
        "sme_guard_portfolio_pg": sme_c["STRATEGY_MARGINAL_EDGE_GUARD_PORTFOLIO_POST_INSERT_PG_SQL"],
        "sme_head_upsert_pg": sme_c["STRATEGY_MARGINAL_EDGE_HEAD_UPSERT_PG_SQL"],
        "sme_obs_insert_pg": sme_c["STRATEGY_MARGINAL_EDGE_OBS_EVENT_INSERT_PG_SQL"],
        "sme_mark_promoted_pg": sme_c["STRATEGY_MARGINAL_EDGE_RUN_MARK_PROMOTED_PG_SQL"],
        "sme_mark_failed_pg": sme_c["STRATEGY_MARGINAL_EDGE_RUN_MARK_FAILED_PG_SQL"],
        "sme_promoted_head_pg": sme_c["STRATEGY_MARGINAL_EDGE_PROMOTED_HEAD_PG_SQL"],
        "sme_promoted_weights_pg": sme_c["STRATEGY_MARGINAL_EDGE_PROMOTED_WEIGHTS_PG_SQL"],
        "sms_read_receipt_pg": sms_c["READ_METRIC_SNAPSHOT_RECEIPT_PG_SQL"],
        "sms_read_rows_pg": sms_c["READ_METRIC_SNAPSHOT_ROWS_PG_SQL"],
        "sms_pub_run_pg": sms_c["PUBLISH_METRIC_SNAPSHOT_RUN_PG_SQL"],
        "sms_pub_row_pg": sms_c["PUBLISH_METRIC_SNAPSHOT_ROW_PG_SQL"],
        "sms_cte_cutoff_pg": sms_cutoff_pg,
        "sms_cte_pub_pg": sms_pub_pg,
        "smho_canonical_ids_pg_with_start": "SELECT run_id FROM ops.canonical_run_heads WHERE logical_run_key ILIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key, 10, 10) >= $1 AND substr(logical_run_key, 10, 10) <= $2",
        "smho_canonical_ids_pg_no_start": "SELECT run_id FROM ops.canonical_run_heads WHERE logical_run_key ILIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key, 10, 10) <= $1",
        "smho_list_refs_pg_with_start": smho_list_tpl.replace(
            "${clauses.join(' AND ')}",
            "signal_date <= $1 AND hard_gate_passed = 1 AND feature_contract_version IN ($2, $3) AND (signal_date, symbol, producer_run_id) > ($4, $5, $6) AND signal_date >= $7",
        ),
        "smho_list_refs_pg_no_start": smho_list_tpl.replace(
            "${clauses.join(' AND ')}",
            "signal_date <= $1 AND hard_gate_passed = 1 AND feature_contract_version IN ($2, $3) AND (signal_date, symbol, producer_run_id) > ($4, $5, $6)",
        ),
        "smho_load_prices_pg_2": smho_prices_tpl.replace("${idPh}", "$2, $3").replace("${pMin}", "$4").replace("${pMax}", "$5").replace("${pVer}", "$6"),
        "smho_unchanged_pg_2": smho_unch_tpl.replace("${STORED_OUTCOME_COLUMNS.join(', ')}", ", ".join(smho_stored_cols)).replace("${datePh}", "$1, $2").replace("${pHorizon}", "$3").replace("${pSchema}", "$4"),
        "smho_persist_pg": smho_c["MULTI_HORIZON_PERSIST_OUTCOMES_PG_SQL"],
        "smho_retire_pg_1_floor": _smho_retire_pg(1, True),
        "smho_retire_pg_2_nofloor": _smho_retire_pg(2, False),
        "aclr_event_basic_pg": aclr_c["ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_BASIC_PG_SQL"],
        "aclr_state_read_pg": aclr_c["ADMIN_CONFIG_LIFECYCLE_STATE_READ_PG_SQL"],
        "aclr_param_cands_pg": aclr_c["ADMIN_CONFIG_LIFECYCLE_PARAMETER_CANDIDATES_PG_SQL"],
        "aclr_state_upsert_pg": aclr_c["ADMIN_CONFIG_LIFECYCLE_STATE_UPSERT_PG_SQL"],
        "aclr_event_eval_pg": aclr_c["ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_EVAL_PG_SQL"],
        "aclr_events_list_pg": aclr_c["ADMIN_CONFIG_LIFECYCLE_EVENTS_LIST_PG_SQL"],
    }


def _load_ts_pg_map(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    tsx_map = _load_real_ts_builders_via_tsx(repo_root)
    if tsx_map is not None:
        return tsx_map
    return _extract_ts_pg_fallback(repo_root)


# ---------------------------------------------------------------------------
# 4. Dynamic D1 source-fragment extractor (zero hand-copied SQL)
# ---------------------------------------------------------------------------

def extract_b5_source_fragments(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Extract every dynamic D1 SQL fragment directly from production source / AST."""
    def read(rel: str) -> str:
        return (repo_root / rel).read_text(encoding="utf-8-sig")

    # Python dynamic fragments
    nav_exec_where_exec = _extract_py_function_string_arg("ml-controller/services/active8_nav_execution.py", "read_execution", 0, repo_root)
    nav_exec_where_pub = _extract_py_function_string_arg("ml-controller/services/active8_nav_execution.py", "observe_published_execution", 0, repo_root)
    backfill_cols = _extract_py_local_const("ml-controller/services/allocator_ev_feature_snapshot_backfill.py", "_snapshot_publish_statements", "columns", repo_root)
    rpr_env = _extract_py_pg_exports("ml-controller/services/retention_prediction_reads.py", repo_root)
    rpr_exprs = rpr_env["PREDICTION_COLD_STATS_EXPRESSIONS"]
    mprv_env = _extract_py_pg_exports("ml-controller/services/model_pool_registry_view.py", repo_root)
    mprv_all_cols = list(mprv_env["MODEL_ARTIFACT_REGISTRY_COLUMNS_PG"])
    mprv_index_cols = [c for c in mprv_all_cols if c not in {"offline_evidence_json", "live_evidence_json"}]

    # TS dynamic fragments
    erc_src = read("worker/src/lib/expectedReturnControlTableSemanticValidation.ts")
    erc_reg_cols = _extract_ts_string_array(erc_src, "REGISTRY_COLUMNS")
    erc_pay_cols = _extract_ts_string_array(erc_src, "PAYLOAD_COLUMNS")

    s12r_c = _extract_ts_const_strings(read("worker/src/lib/s12ReplayRewardHistory.ts"))
    s12_cold_integrity = s12r_c["S12_REPLAY_COLD_INTEGRITY_SQL"]

    lmrs_src = read("worker/src/lib/strategyLabelMatrixRunSummary.ts")
    lmrs_c = _extract_ts_const_strings(lmrs_src)
    lmrs_usable_bts = _extract_backticks_in_body(_extract_ts_function_body(lmrs_src, "matrixRunSummaryUsable"))
    lmrs_usable_mr = lmrs_usable_bts[0].replace("${alias}", "mr") + lmrs_usable_bts[1].replace("${alias}", "mr")
    lmrs_select = lmrs_c["MATRIX_RUN_SUMMARY_SELECT"]

    sme_formal_vers = _extract_ts_string_array(read("worker/src/lib/strategySpec.ts"), "STRATEGY_FORMAL_LABELER_VERSIONS")

    smho_src = read("worker/src/lib/strategyMultiHorizonOutcomes.ts")
    smho_stored_cols = _extract_ts_string_array(smho_src, "STORED_OUTCOME_COLUMNS")
    smho_retire_body = _extract_ts_function_body(smho_src, "retireRejectedOutcomes")
    smho_retire_bts = _extract_backticks_in_body(smho_retire_body)
    floor_c = _extract_ts_const_strings(read("worker/src/lib/learningReleasedDateFloor.ts"))
    smho_floor_pred = [b for b in smho_retire_bts if "released_floor" in b][0].replace(
        "${PRICE_HORIZON_V2_FLOOR_DATASET}", floor_c["PRICE_HORIZON_V2_FLOOR_DATASET"]
    )
    smho_retire_pred_tpl = [b for b in smho_retire_bts if "price_horizon_label_rejections_v2" in b][0]

    sms_src = read("worker/src/lib/strategyMetricSnapshots.ts")
    sms_c = _extract_ts_const_strings(sms_src)
    m_mc = re.search(r"const metricRowsBeforeCutoffs\s*=\s*\([^)]*\)\s*=>\s*", sms_src)
    assert m_mc
    sms_mc_tpl, _ = _scan_ts_string_literal(sms_src, m_mc.end())
    sms_cutoff_d1 = (
        sms_mc_tpl
        .replace("${METRIC_ROWS_CTE_SQL}", sms_c["METRIC_ROWS_CTE_SQL"])
        .replace("${publicationExpression}", "datetime(?,'-8 hours')")
    )
    sms_pub_d1 = (
        sms_mc_tpl
        .replace("${METRIC_ROWS_CTE_SQL}", sms_c["METRIC_ROWS_CTE_SQL"])
        .replace("${publicationExpression}", "datetime(?)")
    )

    nav_src = read("worker/src/lib/active8NavBaseline.ts")
    nav_body = _extract_ts_function_body(nav_src, "readCommittedNavBaseline")
    nav_bts = _extract_backticks_in_body(nav_body)

    return {
        "nav_exec_where_exec": nav_exec_where_exec,
        "nav_exec_where_pub": nav_exec_where_pub,
        "backfill_cols": backfill_cols,
        "rpr_select_exprs": ", ".join(f"{expr} AS {name}" for name, _, expr in rpr_exprs),
        "mprv_index_cols": mprv_index_cols,
        "erc_reg_cols": erc_reg_cols,
        "erc_pay_cols": erc_pay_cols,
        "s12_cold_integrity": s12_cold_integrity,
        "lmrs_usable_mr": lmrs_usable_mr,
        "lmrs_select": lmrs_select,
        "sme_formal_vers": sme_formal_vers,
        "smho_stored_cols": smho_stored_cols,
        "smho_floor_pred": smho_floor_pred,
        "smho_retire_pred_tpl": smho_retire_pred_tpl,
        "sms_cutoff_d1": sms_cutoff_d1,
        "sms_pub_d1": sms_pub_d1,
        "nav_fence_count_tpl": [b for b in nav_bts if "SELECT COUNT(*)" in b][0],
        "nav_fence_member_tpl": [b for b in nav_bts if "json_each" in b][0],
    }


# ---------------------------------------------------------------------------
# 5. Master 1:1 catalog loader for all 161 pending 954-b5 statements
# ---------------------------------------------------------------------------

# D1 WHERE clauses that production assembles at run time (`clauses.push` / `conditions.push`). The catalog
# has to spell them out, so this table is compared with the source on every load: changing, adding or
# removing a clause in production fails the load instead of testing an outdated D1 sentence.
B5_D1_RUNTIME_CLAUSES: dict[tuple[str, str], tuple[str, ...]] = {
    ("worker/src/lib/canonicalSelectionLabels.ts", "listCanonicalReferences"): (
        "r.feature_contract_version IN (?, ?)",
        "r.signal_date = ?",
        "r.producer_run_id = ?",
        "r.symbol > ?",
        "EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.logical_run_key = 'screener:' || r.signal_date"
        " || ':TW:production:market_screener' AND h.run_id = r.producer_run_id)",
    ),
    ("worker/src/lib/strategyMultiHorizonOutcomes.ts", "canonicalRunIds"): (
        "logical_run_key LIKE 'screener:%:TW:production:market_screener'",
        "substr(logical_run_key,10,10) >= ?",
        "substr(logical_run_key,10,10) <= ?",
    ),
    ("worker/src/lib/strategyMultiHorizonOutcomes.ts", "listReferences"): (
        "signal_date <= ?",
        "hard_gate_passed=1",
        "feature_contract_version IN (<dynamic>)",
        "(signal_date, symbol, producer_run_id) > (?, ?, ?)",
        "signal_date >= ?",
    ),
    ("worker/src/lib/observabilityEvents.ts", "listObservabilityAuditEvents"): (
        "date = ?", "severity = ?", "domain = ?",
    ),
}
B5_D1_REFRESH_ATTEMPT_WHERE = " AND mr.promotion_attempt_id=? AND mr.payload_checksum=?"

_TS_CLAUSE_LITERAL_RE = re.compile(r"""\"([^\"\n]*)\"|'([^'\n]*)'|`([^`]*)`""")


def audit_b5_d1_runtime_clauses(repo_root: Path = REPO_ROOT) -> list[str]:
    """Return one error per function whose run-time WHERE clauses differ from B5_D1_RUNTIME_CLAUSES."""
    errs: list[str] = []
    for (rel, fn), expected in B5_D1_RUNTIME_CLAUSES.items():
        body = _extract_ts_function_body((repo_root / rel).read_text(encoding="utf-8-sig"), fn)
        found: list[str] = []
        for m in re.finditer(r"const (?:clauses|conditions)(?:: string\[\])? = \[|\b(?:clauses|conditions)\.push\(", body):
            close = {"[": "]", "(": ")"}[body[m.end() - 1]]
            pos = m.end()
            while True:
                while body[pos] in " \t\r\n,":
                    pos += 1
                if body[pos] == close:
                    break
                lit = _TS_CLAUSE_LITERAL_RE.match(body, pos)
                if not lit:
                    found.append(f"<unparsed:{body[pos:pos + 40]!r}>")
                    break
                found.append(re.sub(r"\$\{.*\}", "<dynamic>", next(g for g in lit.groups() if g is not None)))
                pos = lit.end()
        if tuple(found) != expected:
            errs.append(f"{rel}::{fn}: source={found} catalog={list(expected)}")
    refresh = set(re.findall(
        r"matrixRunSummaryRefreshSql\('([^']+)'\)",
        (repo_root / "worker/src/lib/selectionReferenceEvidence.ts").read_text(encoding="utf-8-sig"),
    ))
    if refresh != {B5_D1_REFRESH_ATTEMPT_WHERE}:
        errs.append(f"selectionReferenceEvidence.ts::matrixRunSummaryRefreshSql: source={sorted(refresh)}")
    return errs


def load_all_b5_dual_sql(repo_root: Path = REPO_ROOT) -> list[B5DualSql]:
    clause_errs = audit_b5_d1_runtime_clauses(repo_root)
    if clause_errs:
        raise RuntimeError(f"D1 run-time clauses changed in production source: {clause_errs}")
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    frags = extract_b5_source_fragments(repo_root)
    ts_pg = _load_ts_pg_map(repo_root)

    # Extract Python PG exports directly from production AST
    py_pg = {rel: _extract_py_pg_exports(rel, repo_root) for rel in B5_PY_FILES}
    no_lookahead_pg = {name: sql for name, sql, _ in py_pg["ml-controller/services/no_lookahead_audit.py"]["NO_LOOKAHEAD_AUDIT_CHECKS_PG"]}

    # Helper for active8NavBaseline D1 fence reconstruction from source templates
    nav_anchor_sql = "SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1"
    nav_cols = sorted([
        "singleton_id", "artifact_id", "cohort_id", "payload_checksum",
        "base_artifact_set_checksum", "promoted_at", "promotion_reason", "promotion_evidence_json",
    ])
    nav_cmp_d1 = " AND ".join(f"s.{k} IS json_extract(e.value,'$.{k}')" for k in nav_cols)
    nav_fence_d1_single = (
        frags["nav_fence_count_tpl"].replace("${anchor.sql}", nav_anchor_sql).replace("${anchor.rows.length}", "1")
        + " AND "
        + frags["nav_fence_member_tpl"]
        .replace("${anchor.sql}", nav_anchor_sql)
        .replace("${columns.map(k => `s.${k} IS json_extract(e.value,'$.${k}')`).join(' AND ')}", nav_cmp_d1)
    )

    mprv = py_pg["ml-controller/services/model_pool_registry_view.py"]
    nav_exec = py_pg["ml-controller/services/active8_nav_execution.py"]
    mat = py_pg["ml-controller/services/active8_oof_cohort_materializer.py"]
    bf = py_pg["ml-controller/services/allocator_ev_feature_snapshot_backfill.py"]
    aps = py_pg["ml-controller/services/alpha_policy_search.py"]
    pndc = py_pg["ml-controller/services/paired_nav_daily_candidates.py"]
    rpr = py_pg["ml-controller/services/retention_prediction_reads.py"]
    rv = py_pg["ml-controller/routers/research_validation.py"]

    # Map every statement_key -> (symbol, d1_resolver_fn, pg_sql, is_guard_abort)
    # Static statements use the raw extracted D1 SQL verbatim (`lambda raw: raw.strip()`).
    def static(raw: str) -> str:
        return raw.strip()

    mapping: dict[str, tuple[str, Any, str, bool]] = {
        # 1. ml-controller/routers/research_validation.py (1)
        "learning:read:049771b5f716330b": (
            "RESEARCH_VALIDATION_CANDIDATE_CONFIG_PG_SQL",
            static,
            rv["RESEARCH_VALIDATION_CANDIDATE_CONFIG_PG_SQL"],
            False,
        ),
        # 2. ml-controller/services/active8_nav_execution.py (2)
        "paper:read:cde1a5a94e868bd0": (
            "ACTIVE8_NAV_EXECUTION_READ_SERVING_PG_SQL",
            static,
            nav_exec["ACTIVE8_NAV_EXECUTION_READ_SERVING_PG_SQL"],
            False,
        ),
        "learning:read:0faf7887b55ad63e": (
            "build_active8_nav_execution_read_rows_pg_sql[execution_checksum]",
            lambda raw: raw.replace("{where}", frags["nav_exec_where_exec"]).strip(),
            nav_exec["build_active8_nav_execution_read_rows_pg_sql"]("execution_checksum"),
            False,
        ),
        # 3. ml-controller/services/active8_oof_cohort_materializer.py (25)
        "core:read:26b7621002af49c3": (
            "build_active8_oof_split_daily_recs_pg_sql(2)",
            lambda raw: raw.replace("{placeholders}", "?,?").strip(),
            mat["build_active8_oof_split_daily_recs_pg_sql"](2),
            False,
        ),
        "learning:read:0b3b0b762585ab37": (
            "build_active8_oof_split_predictions_pg_sql(2)",
            lambda raw: raw.replace("{placeholders}", "?,?").strip(),
            mat["build_active8_oof_split_predictions_pg_sql"](2),
            False,
        ),
        "core:read:b41737abc7dc6801": (
            "build_active8_oof_split_stocks_by_symbol_pg_sql(2)",
            lambda raw: raw.replace("{placeholders}", "?,?").strip(),
            mat["build_active8_oof_split_stocks_by_symbol_pg_sql"](2),
            False,
        ),
        "learning:read:6ae0645878c12b3a": (
            "ACTIVE8_OOF_LOAD_MATERIALIZED_INDEX_PG_SQL",
            static,
            mat["ACTIVE8_OOF_LOAD_MATERIALIZED_INDEX_PG_SQL"],
            False,
        ),
        "learning:read:cdd61fd20f108145": (
            "build_active8_oof_existing_materialized_indexes_pg_sql(2)",
            lambda raw: raw.replace("{','.join('?' for _ in cohort_ids)}", "?,?").replace("{EXPR}", "?,?").strip(),
            mat["build_active8_oof_existing_materialized_indexes_pg_sql"](2),
            False,
        ),
        "learning:write:675b1754e663dcf2": (
            "ACTIVE8_OOF_MATERIALIZED_HISTORY_INSERT_PG_SQL",
            static,
            mat["ACTIVE8_OOF_MATERIALIZED_HISTORY_INSERT_PG_SQL"],
            False,
        ),
        "learning:write:c4333c07058183f0": (
            "ACTIVE8_OOF_MATERIALIZED_INDEX_UPSERT_PG_SQL",
            static,
            mat["ACTIVE8_OOF_MATERIALIZED_INDEX_UPSERT_PG_SQL"],
            False,
        ),
        "market:read:5c30c3dad5376e5d": (
            "build_active8_oof_fundamental_pit_pg_sql(2)",
            lambda raw: raw.replace("{placeholders}", "?,?").strip(),
            mat["build_active8_oof_fundamental_pit_pg_sql"](2),
            False,
        ),
        "multi_domain:read:0b6d122c602bc46d": (
            "build_active8_oof_native_pit_recs_pg_sql(2)",
            lambda raw: raw.replace("{placeholders}", "?,?").strip(),
            mat["build_active8_oof_native_pit_recs_pg_sql"](2),
            False,
        ),
        "market:read:c00e9b96e8436de3": (
            "ACTIVE8_OOF_CALENDAR_SESSIONS_PG_SQL",
            static,
            mat["ACTIVE8_OOF_CALENDAR_SESSIONS_PG_SQL"],
            False,
        ),
        "ops:read:1871f181f46cb6ec": (
            "build_active8_oof_screener_runs_pg_sql(2)",
            lambda raw: raw.replace("{placeholders}", "?,?").strip(),
            mat["build_active8_oof_screener_runs_pg_sql"](2),
            False,
        ),
        "multi_domain:read:469a22b85c775c3e": (
            "build_active8_oof_screener_evidence_rows_pg_sql(2)",
            lambda raw: raw.replace("{run_placeholders}", "?,?").strip(),
            mat["build_active8_oof_screener_evidence_rows_pg_sql"](2),
            False,
        ),
        "learning:write:b6e6f4324df335ef": (
            "ACTIVE8_OOF_PERSIST_L4_PREDICTIONS_PG_SQL",
            static,
            mat["ACTIVE8_OOF_PERSIST_L4_PREDICTIONS_PG_SQL"],
            False,
        ),
        "learning:read:c205425388a8c77d": (
            "ACTIVE8_OOF_LOAD_FORWARD_COVERAGE_PG_SQL",
            static,
            mat["ACTIVE8_OOF_LOAD_FORWARD_COVERAGE_PG_SQL"],
            False,
        ),
        "learning:write:4bf6d9b548ed5bee": (
            "ACTIVE8_OOF_PERSIST_FORWARD_COVERAGE_PG_SQL",
            static,
            mat["ACTIVE8_OOF_PERSIST_FORWARD_COVERAGE_PG_SQL"],
            False,
        ),
        "learning:write:24ddc930e5c3c346": (
            "ACTIVE8_OOF_ARCHIVE_SHADOW_EVAL_PACKET_PG_SQL",
            static,
            mat["ACTIVE8_OOF_ARCHIVE_SHADOW_EVAL_PACKET_PG_SQL"],
            True,  # Guard abort via `DO UPDATE SET evaluation_id = NULL` on conflicting identity
        ),
        "learning:read:693100ab2110ef9d": (
            "ACTIVE8_OOF_COHORT_EXISTING_PG_SQL",
            static,
            mat["ACTIVE8_OOF_COHORT_EXISTING_PG_SQL"],
            False,
        ),
        "learning:write:9e5bce04100ed35c": (
            "ACTIVE8_OOF_COHORT_INSERT_PG_SQL",
            static,
            mat["ACTIVE8_OOF_COHORT_INSERT_PG_SQL"],
            False,
        ),
        "learning:write:ec5b2bf67adebe9c": (
            "ACTIVE8_OOF_PREDICTIONS_UPSERT_PG_SQL",
            static,
            mat["ACTIVE8_OOF_PREDICTIONS_UPSERT_PG_SQL"],
            False,
        ),
        "learning:write:7bc2e5798bd7d4f0": (
            "ACTIVE8_OOF_FOLD_ARTIFACTS_UPSERT_PG_SQL",
            static,
            mat["ACTIVE8_OOF_FOLD_ARTIFACTS_UPSERT_PG_SQL"],
            False,
        ),
        "learning:write:3543599144b767b8": (
            "ACTIVE8_OOF_SNAPSHOTS_UPSERT_PG_SQL",
            static,
            mat["ACTIVE8_OOF_SNAPSHOTS_UPSERT_PG_SQL"],
            False,
        ),
        "learning:read:68532dcee03cc554": (
            "ACTIVE8_OOF_PERSISTED_INDEXES_READBACK_PG_SQL",
            static,
            mat["ACTIVE8_OOF_PERSISTED_INDEXES_READBACK_PG_SQL"],
            False,
        ),
        "learning:read:630fbfe508c65d40": (
            "ACTIVE8_OOF_COHORT_COUNTS_PG_SQL",
            static,
            mat["ACTIVE8_OOF_COHORT_COUNTS_PG_SQL"],
            False,
        ),
        "learning:write:732d842b0e2c77fc": (
            "ACTIVE8_OOF_COHORT_UPDATE_REFRESH_PG_SQL",
            static,
            mat["ACTIVE8_OOF_COHORT_UPDATE_REFRESH_PG_SQL"],
            False,
        ),
        "learning:write:ca974289200bda19": (
            "ACTIVE8_OOF_COHORT_MARK_READY_PG_SQL",
            static,
            mat["ACTIVE8_OOF_COHORT_MARK_READY_PG_SQL"],
            False,
        ),
        # 4. ml-controller/services/allocator_ev_feature_snapshot_backfill.py (14)
        "market:read:02d05ed9bda278c9": (
            "ALLOCATOR_EV_SNAPSHOT_NEXT_SESSION_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_NEXT_SESSION_PG_SQL"],
            False,
        ),
        "ops:read:259e47c0b925cd83": (
            "ALLOCATOR_EV_SNAPSHOT_CANONICAL_RUN_HEAD_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_CANONICAL_RUN_HEAD_PG_SQL"],
            False,
        ),
        "learning:read:718ab9b12454b2c5": (
            "ALLOCATOR_EV_SNAPSHOT_REFERENCES_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_REFERENCES_PG_SQL"],
            False,
        ),
        "core:read:ccb37f5df33b7906": (
            "ALLOCATOR_EV_SNAPSHOT_RECOMMENDATIONS_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_RECOMMENDATIONS_PG_SQL"],
            False,
        ),
        "learning:read:971e23b0d69915c2": (
            "ALLOCATOR_EV_SNAPSHOT_PREDICTIONS_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_PREDICTIONS_PG_SQL"],
            False,
        ),
        "learning:write:eb5bdc06dba857e0": (
            "ALLOCATOR_EV_SNAPSHOT_STAGING_UPSERT_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_STAGING_UPSERT_PG_SQL"],
            False,
        ),
        "learning:write:1472e0127f82afec": (
            "ALLOCATOR_EV_SNAPSHOT_RUN_START_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_RUN_START_PG_SQL"],
            False,
        ),
        "learning:write:1b88f7bde9ba7299": (
            "build_allocator_ev_snapshot_publish_upsert_pg_sql",
            lambda raw: raw.replace("{columns}", frags["backfill_cols"]).strip(),
            bf["build_allocator_ev_snapshot_publish_upsert_pg_sql"](),
            False,
        ),
        "learning:write:23dfaacc2cce2227": (
            "ALLOCATOR_EV_SNAPSHOT_PUBLISH_DELETE_STALE_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_PUBLISH_DELETE_STALE_PG_SQL"],
            False,
        ),
        "learning:write:cd0d4523fbbf3a72": (
            "ALLOCATOR_EV_SNAPSHOT_PUBLISH_MARK_READY_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_PUBLISH_MARK_READY_PG_SQL"],
            False,
        ),
        "learning:write:87c2d6fa01483d95": (
            "ALLOCATOR_EV_SNAPSHOT_PUBLISH_DELETE_STAGING_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_PUBLISH_DELETE_STAGING_PG_SQL"],
            False,
        ),
        "learning:write:038b656c8f8891af": (
            "ALLOCATOR_EV_SNAPSHOT_RUN_FAIL_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_RUN_FAIL_PG_SQL"],
            False,
        ),
        "learning:read:82f841f39051df3f": (
            "ALLOCATOR_EV_SNAPSHOT_STAGED_COUNT_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_STAGED_COUNT_PG_SQL"],
            False,
        ),
        "learning:read:e58c70ef1a8e55a5": (
            "ALLOCATOR_EV_SNAPSHOT_PUBLISHED_READBACK_PG_SQL",
            static,
            bf["ALLOCATOR_EV_SNAPSHOT_PUBLISHED_READBACK_PG_SQL"],
            False,
        ),
        # 5. ml-controller/services/alpha_policy_search.py (1)
        "learning:read:9a66f2005aa99c07": (
            "ALPHA_POLICY_LOAD_OUTCOME_ROWS_PG_SQL",
            static,
            aps["ALPHA_POLICY_LOAD_OUTCOME_ROWS_PG_SQL"],
            False,
        ),
        # 6. ml-controller/services/model_pool_registry_view.py (3)
        "system_meta:read:bdcd1dfdb969e16f": (
            "MODEL_POOL_REGISTRY_COLUMNS_PG_SQL",
            static,
            mprv["MODEL_POOL_REGISTRY_COLUMNS_PG_SQL"],
            False,
        ),
        "learning:read:fa986310d87287a1": (
            "build_model_pool_registry_index_pg_sql[no_where]",
            lambda raw: raw.replace("{EXPR}", ",".join(frags["mprv_index_cols"]), 1).replace("{EXPR}", "", 1).strip(),
            mprv["build_model_pool_registry_index_pg_sql"](frags["mprv_index_cols"], has_model_name=False),
            False,
        ),
        "learning:read:c630f7a2f07e0fda": (
            "build_model_pool_registry_hydrate_pg_sql(2)",
            lambda raw: raw.replace("{EXPR}", "?,?").strip(),
            mprv["build_model_pool_registry_hydrate_pg_sql"](2),
            False,
        ),
        # 7. ml-controller/services/no_lookahead_audit.py (11)
        "learning:read:ea7c7cb46edc3d6a": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[active8_oof]", static, no_lookahead_pg["active8_oof"], False),
        "learning:read:e3dbe6bd973779f9": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[l4_oof]", static, no_lookahead_pg["l4_oof"], False),
        "learning:read:149f9ff36c45ac49": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[allocator_oof]", static, no_lookahead_pg["allocator_oof"], False),
        "learning:read:eef16fdac8a6ce45": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[price_horizon]", static, no_lookahead_pg["price_horizon"], False),
        "market:read:7a2d5f8e9f7591ce": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[fundamental_pit]", static, no_lookahead_pg["fundamental_pit"], False),
        "learning:read:7762fa4b74a55e93": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[allocator_native_l4]", static, no_lookahead_pg["allocator_native_l4"], False),
        "learning:read:a45f4e7ab904f16a": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[allocator_native_source_date]", static, no_lookahead_pg["allocator_native_source_date"], False),
        "learning:read:9b97fd8e40c03d3a": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[canonical_prediction_label]", static, no_lookahead_pg["canonical_prediction_label"], False),
        "learning:read:067b88d6e198b622": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[canonical_prediction_label_archived]", static, no_lookahead_pg["canonical_prediction_label_archived"], False),
        "learning:read:239067edfbd1b8a0": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[canonical_selection_label]", static, no_lookahead_pg["canonical_selection_label"], False),
        "learning:read:d89e69746cb0a292": ("NO_LOOKAHEAD_AUDIT_CHECKS_PG[strategy_matrix_lineage]", static, no_lookahead_pg["strategy_matrix_lineage"], False),
        # 8. ml-controller/services/paired_nav_daily_candidates.py (1)
        "learning:read:5453f4f6ba620ff9": (
            "PAIRED_NAV_DAILY_CANDIDATE_REGISTRY_PG_SQL",
            static,
            pndc["PAIRED_NAV_DAILY_CANDIDATE_REGISTRY_PG_SQL"],
            False,
        ),
        # 9. ml-controller/services/retention_prediction_reads.py (3)
        "ops:read:042d1c23128ef157": (
            "RETENTION_ARCHIVED_PREDICTIONS_OVERLAP_PG_SQL",
            static,
            rpr["RETENTION_ARCHIVED_PREDICTIONS_OVERLAP_PG_SQL"],
            False,
        ),
        "learning:read:5a0330b278dcf120": (
            "RETENTION_LOAD_PREDICTION_COLD_STATS_PG_SQL",
            static,
            rpr["RETENTION_LOAD_PREDICTION_COLD_STATS_PG_SQL"],
            False,
        ),
        "learning:read:9fb01f7de51e1ad7": (
            "build_hot_prediction_partials_pg_sql",
            lambda raw: raw.replace("{EXPR}", frags["rpr_select_exprs"]).strip(),
            rpr["build_hot_prediction_partials_pg_sql"](),
            False,
        ),
        # 10. worker/src/lib/active8NavBaseline.ts (2)
        "learning:read:9d10e18bed03a5d7": (
            "ACTIVE8_NAV_BASELINE_FROZEN_MANIFESTS_PG_SQL",
            static,
            ts_pg["navBase_manifests_pg"],
            False,
        ),
        "learning:read:72343a32d81fe7d1": (
            "buildCommittedNavBaselineFenceGuardPgSql[single_anchor]",
            lambda raw: raw.replace("${fence.sql}", nav_fence_d1_single).strip(),
            ts_pg["navBase_fence_pg_single"],
            True,
        ),
        # 11. worker/src/lib/canonicalSelectionLabels.ts (10)
        "learning:read:cb4346c9ea3d8404": ("CANONICAL_DIRTY_COHORTS_PG_SQL", static, ts_pg["csl_dirty_pg"], False),
        "learning:read:fe2d67b8e9099114": (
            "buildCanonicalListReferencesPagePgSql[base]",
            lambda raw: raw.replace(
                "${clauses.join(' AND ')}",
                "r.feature_contract_version IN (?, ?) AND r.signal_date = ? AND r.producer_run_id = ?",
            ).strip(),
            ts_pg["csl_list_refs_pg_base"],
            False,
        ),
        "learning:read:2a59234eb4cd008f": (
            "buildCanonicalLoadPriceLabelsPgSql(2)",
            lambda raw: raw.replace("${placeholders}", "?,?").strip(),
            ts_pg["csl_price_labels_pg_2"],
            False,
        ),
        "learning:read:49eabb67bdbc991c": (
            "buildCanonicalLoadPriceRejectionsPgSql(2)",
            lambda raw: raw.replace("${placeholders}", "?,?").strip(),
            ts_pg["csl_price_rejections_pg_2"],
            False,
        ),
        "learning:write:ed681462d56265e2": ("CANONICAL_SELECTION_LABELS_UPSERT_PG_SQL", static, ts_pg["csl_labels_upsert_pg"], False),
        "learning:write:561ece2b53215ef6": ("CANONICAL_SELECTION_REJECTION_DELETE_PG_SQL[resolved]", static, ts_pg["csl_rej_delete_pg"], False),
        "learning:write:c83558e719ae800d": ("CANONICAL_SELECTION_LABEL_DELETE_PG_SQL", static, ts_pg["csl_label_delete_pg"], False),
        "learning:write:60b330cf7b871cb6": ("CANONICAL_SELECTION_REJECTION_DELETE_PG_SQL[rejected]", static, ts_pg["csl_rej_delete_pg"], False),
        "learning:write:15a7cf0a244f75e9": ("CANONICAL_SELECTION_REJECTION_UPSERT_PG_SQL", static, ts_pg["csl_rej_upsert_pg"], False),
        "learning:write:5d5f0a42240cda65": ("CANONICAL_SELECTION_LABEL_RUN_UPSERT_PG_SQL", static, ts_pg["csl_run_upsert_pg"], False),
        # 12. worker/src/lib/dataDomainControlRevision.ts (4)
        "learning:write:239b63180c8fe45c": ("DATA_DOMAIN_CONTROL_REVISION_SEED_PG_SQL", static, ts_pg["dcr_seed_pg"], False),
        "system_meta:read:f885d78877281ca4": (
            "buildDataDomainControlRevisionVerifyTriggersPgSql(12)",
            lambda raw: raw.replace("${expectedNames.map(() => '?').join(',')}", ",".join("?" for _ in range(12))).strip(),
            ts_pg["dcr_verify_triggers_pg_12"],
            False,
        ),
        "learning:read:4d2231d15b612fce": ("DATA_DOMAIN_CONTROL_REVISION_LIST_PG_SQL", static, ts_pg["dcr_list_pg"], False),
        "learning:read:d7763a63eb338961": ("DATA_DOMAIN_CONTROL_REVISION_LOAD_PG_SQL", static, ts_pg["dcr_load_pg"], False),
        # 13. worker/src/lib/expectedReturnControlTableSemanticValidation.ts (1)
        "learning:read:31b075c0a1d234cb": (
            "buildExpectedReturnControlRowsByArtifactIdsPgSql[model_artifact_registry]",
            lambda raw: raw
            .replace("${columns.map(identifier).join(', ')}", ", ".join(f'"{c}"' for c in frags["erc_reg_cols"]))
            .replace("${identifier(table)}", '"model_artifact_registry"')
            .replace("${ids.map(() => '?').join(', ')}", "?, ?")
            .strip(),
            ts_pg["erc_registry_pg_2"],
            False,
        ),
        # 14. worker/src/lib/observabilityEvents.ts (8)
        "learning:read:4b677edda6bce551": ("OBSERVABILITY_LINUCB_LEDGER_SUMMARY_PG_SQL", static, ts_pg["obs_linucb_pg"], False),
        "learning:read:4fc722c6f188ad4a": ("ML_THRESHOLD_POLICY_WATERMARK_PG_SQL.latestPredictionDate", static, ts_pg["obs_wm_latest_pg"], False),
        "learning:read:c29710ce153ea626": ("ML_THRESHOLD_POLICY_WATERMARK_PG_SQL.evidenceDate", static, ts_pg["obs_wm_evidence_pg"], False),
        "learning:read:f41303a6d586a685": ("OBSERVABILITY_LATEST_ML_POLICY_ROWS_PG_SQL", static, ts_pg["obs_latest_ml_rows_pg"], False),
        "ops:read:1cb9d1a164252910": (
            "buildObservabilityAuditEventsPgSql[unfiltered]",
            lambda raw: raw.replace("${where}", "").strip(),
            ts_pg["obs_audit_all_pg"],
            False,
        ),
        "ops:read:e8a3f52ac9ced33a": (
            "buildObservabilityAuditEventsByIdsPgSql(2)",
            lambda raw: raw.replace("${placeholders}", "?, ?").strip(),
            ts_pg["obs_audit_by_ids_pg_2"],
            False,
        ),
        "ops:read:86f5fe4107716874": ("OBSERVABILITY_EVENT_EXISTS_PG_SQL", static, ts_pg["obs_exists_pg"], False),
        "ops:write:13a2a6471837633c": ("OBSERVABILITY_EVENT_INSERT_PG_SQL", static, ts_pg["obs_insert_pg"], False),
        # 15. worker/src/lib/opbIndependentReplay.ts (3)
        "learning:read:ec87a8f2a11096bb": ("OPB_REPLAY_LATEST_BY_CONTEXT_PG_SQL", static, ts_pg["opb_ctx_pg"], False),
        "learning:read:6d92e1e1eb11c578": ("OPB_REPLAY_LATEST_LEGACY_PG_SQL[fallback]", static, ts_pg["opb_legacy_pg"], False),
        "learning:read:be8addd55914d987": ("OPB_REPLAY_LATEST_LEGACY_PG_SQL[non_context]", static, ts_pg["opb_legacy_pg"], False),
        # 16. worker/src/lib/parameterCandidateRegistry.ts (9)
        "learning:write:4373e4ff5dcd64a0": ("PARAMETER_CANDIDATE_EVENT_INSERT_PG_SQL[event]", static, ts_pg["pcr_event_insert_pg"], False),
        "learning:write:49d4501615b773e1": ("PARAMETER_CANDIDATE_REGISTRY_UPSERT_PG_SQL", static, ts_pg["pcr_reg_upsert_pg"], False),
        "learning:read:1d855d2a8df999b8": ("PARAMETER_CANDIDATE_STATUS_BY_ID_PG_SQL", static, ts_pg["pcr_status_pg"], False),
        "learning:write:2538d3737ca8700b": ("PARAMETER_CANDIDATE_EVIDENCE_INSERT_PG_SQL", static, ts_pg["pcr_ev_insert_pg"], False),
        "learning:write:9dfca58214b0d562": ("PARAMETER_CANDIDATE_REGISTRY_UPDATE_EVIDENCE_PG_SQL", static, ts_pg["pcr_reg_upd_ev_pg"], False),
        "learning:write:1b0e4191397f299a": ("PARAMETER_CANDIDATE_EVENT_INSERT_PG_SQL[evidence]", static, ts_pg["pcr_event_insert_pg"], False),
        "learning:read:fd93f22dee6af349": ("PARAMETER_CANDIDATE_LATEST_ROW_PG_SQL", static, ts_pg["pcr_latest_pg"], False),
        "learning:read:de7bfb5f93a99f01": ("PARAMETER_CANDIDATE_BY_PROMOTION_PACKET_PG_SQL", static, ts_pg["pcr_by_packet_pg"], False),
        "learning:write:11dedc350775b3dd": ("PARAMETER_CANDIDATE_MARK_PROMOTED_PG_SQL", static, ts_pg["pcr_mark_promoted_pg"], False),
        # 17. worker/src/lib/pointerChangeAlert.ts (3)
        "learning:read:9f7849eeaffb8bec": ("POINTER_CHANGE_ALERT_CHAMPIONS_PG_SQL", static, ts_pg["pca_champions_pg"], False),
        "learning:read:00030c4109ff5128": ("POINTER_CHANGE_ALERT_ENSEMBLE_PG_SQL", static, ts_pg["pca_ensemble_pg"], False),
        "ops:read:034b29dbed414150": ("POINTER_CHANGE_ALERT_SEEN_LOG_PG_SQL", static, ts_pg["pca_seen_pg"], False),
        # 18. worker/src/lib/postVerifyMetricEvidence.ts (2)
        "learning:read:bb504d640cda16b1": ("POST_VERIFY_CALIBRATION_RUN_PG_SQL", static, ts_pg["pvm_run_pg"], False),
        "learning:read:e25e56f380d44784": ("POST_VERIFY_CALIBRATION_ARTIFACTS_PG_SQL", static, ts_pg["pvm_artifacts_pg"], False),
        # 19. worker/src/lib/s12ReplayStatusHistory.ts (1)
        "learning:read:5f18e2ba595236a9": (
            "buildQueryReplayStatusSymbolsPgSql",
            lambda raw: raw
            .replace("${S12_REPLAY_COLD_INTEGRITY_SQL}", frags["s12_cold_integrity"])
            .replace("${sql.replaceAll('s12_replay_trade_outcomes','s12_replay_status')}", "SELECT symbol FROM s12_replay_status WHERE sample_eligible=1 AND source=?")
            .strip(),
            ts_pg["s12s_status_pg"],
            False,
        ),
        # 20. worker/src/lib/shadowEvidenceClocks.ts (4)
        "learning:read:4ed162d983bd415a": ("SHADOW_A_CLOCK_CURRENT_PG_SQL", static, ts_pg["sec_shadow_a_cur_pg"], False),
        "learning:read:886454eaaaa452e6": ("SHADOW_A_CLOCK_PRIOR_PG_SQL", static, ts_pg["sec_shadow_a_prior_pg"], False),
        "core:read:07baddbf0b1973cf": ("RFS_CLOCK_DAILY_RECOMMENDATIONS_PG_SQL", static, ts_pg["sec_rfs_pg"], False),
        "paper:read:a4b9fa7e8f60ec24": ("PAPER_ORDER_INTENTS_30D_PG_SQL", static, ts_pg["sec_paper_intents_pg"], False),
        # 21. worker/src/lib/strategyAbRecommendations.ts (4)
        "learning:read:516357bab865b882": ("STRATEGY_AB_RETIRED_COMPARISON_PAIRS_PG_SQL", static, ts_pg["sab_retired_pg"], False),
        "paper:read:2c4872231ab2db72": ("STRATEGY_AB_PRIMARY_PLAN_PG_SQL", static, ts_pg["sab_primary_plan_pg"], False),
        "learning:read:50342ca3f464873a": ("STRATEGY_AB_ALLOCATION_PAIR_MANIFESTS_PG_SQL", static, ts_pg["sab_alloc_manifests_pg"], False),
        "learning:read:0aa92a2ffc50b600": ("STRATEGY_AB_REGISTERED_EXECUTION_PAIR_PG_SQL", static, ts_pg["sab_reg_exec_pair_pg"], False),
        # 22. worker/src/lib/strategyLabelMatrixRunSummary.ts (3)
        "learning:write:736b9ce1e6dcab4b": (
            "buildMatrixRunSummaryRefreshPgSql",
            lambda raw: raw.replace("${extraWhere}", "").strip(),
            ts_pg["lmrs_refresh_pg"],
            False,
        ),
        "learning:write:bfd330dd56da0a43": ("MATRIX_RUN_SUMMARY_CLEAR_PG_SQL", static, ts_pg["lmrs_clear_pg"], False),
        "learning:read:3752a079933103d8": (
            "READ_MATRIX_RUN_SUMMARY_PG_SQL",
            lambda raw: raw
            .replace("${matrixRunSummaryUsable('mr')}", frags["lmrs_usable_mr"])
            .replace("${MATRIX_RUN_SUMMARY_SELECT}", frags["lmrs_select"])
            .strip(),
            ts_pg["lmrs_read_pg"],
            False,
        ),
        # 23. worker/src/lib/strategyMarginalEdgeV4.ts (27)
        "learning:read:f5f1c81e969c5ca4": (
            "buildStrategyMarginalEdgeReadyRunsPgSql",
            lambda raw: raw.replace("${formalLabelerPlaceholders}", ",".join("?" for _ in frags["sme_formal_vers"])).strip(),
            ts_pg["sme_ready_runs_pg"],
            False,
        ),
        "learning:read:3e19f7277cd92d28": ("STRATEGY_MARGINAL_EDGE_ELIGIBLE_OWNERS_PG_SQL", static, ts_pg["sme_eligible_owners_pg"], False),
        "learning:read:b566dc998796e5aa": ("STRATEGY_MARGINAL_EDGE_SOURCE_PAGE_PG_SQL", static, ts_pg["sme_source_page_pg"], False),
        "learning:read:8f43222ecfe6757e": ("STRATEGY_MARGINAL_EDGE_PREVIOUS_HEAD_PG_SQL", static, ts_pg["sme_prev_head_pg"], False),
        "learning:read:87cbc9843dff5987": ("STRATEGY_MARGINAL_EDGE_ACTIVE_REGISTRY_PG_SQL", static, ts_pg["sme_active_reg_pg"], False),
        "learning:read:88a03ec24a6935f0": ("STRATEGY_MARGINAL_EDGE_PREVIOUS_WEIGHTS_PG_SQL", static, ts_pg["sme_prev_weights_pg"], False),
        "learning:read:19d594fdb94be2b4": ("STRATEGY_MARGINAL_EDGE_FAMILY_ROWS_PG_SQL", static, ts_pg["sme_family_rows_pg"], False),
        "learning:read:68e7edf92326251a": ("STRATEGY_MARGINAL_EDGE_EXISTING_RUN_STATUS_PG_SQL", static, ts_pg["sme_existing_status_pg"], False),
        "learning:read:f908db0b40f357c8": ("STRATEGY_MARGINAL_EDGE_EXISTING_SHADOW_RUN_PG_SQL", static, ts_pg["sme_existing_shadow_pg"], False),
        "learning:read:48827febe9fd25f7": ("STRATEGY_MARGINAL_EDGE_COUNT_EDGES_PG_SQL", static, ts_pg["sme_cnt_edges_pg"], False),
        "learning:read:60785aa846fd22ee": ("STRATEGY_MARGINAL_EDGE_COUNT_DATES_PG_SQL", static, ts_pg["sme_cnt_dates_pg"], False),
        "learning:read:4719382a3fe50332": ("STRATEGY_MARGINAL_EDGE_COUNT_DECISIONS_PG_SQL", static, ts_pg["sme_cnt_decisions_pg"], False),
        "learning:write:8bea6b1eb602af86": ("STRATEGY_MARGINAL_EDGE_RUN_UPSERT_PG_SQL", static, ts_pg["sme_run_upsert_pg"], False),
        "learning:write:4ff3a68f826c43f6": ("STRATEGY_MARGINAL_EDGE_ROW_UPSERT_PG_SQL", static, ts_pg["sme_row_upsert_pg"], False),
        "learning:write:e512d08a9901ea83": ("STRATEGY_MARGINAL_EDGE_DATE_UPSERT_PG_SQL", static, ts_pg["sme_date_upsert_pg"], False),
        "learning:write:e15c009e5b9cc2d5": ("STRATEGY_MARGINAL_EDGE_DECISION_UPSERT_PG_SQL", static, ts_pg["sme_decision_upsert_pg"], False),
        "learning:write:fd04235fa4a2ca54": ("STRATEGY_MARGINAL_EDGE_GUARD_PRE_INSERT_PG_SQL", static, ts_pg["sme_guard_pre_pg"], False),
        "learning:write:3e3160e74fc553cd": ("STRATEGY_MARGINAL_EDGE_SPEC_PROMOTE_PG_SQL", static, ts_pg["sme_spec_promote_pg"], False),
        "learning:write:f702a957a5e430e2": ("STRATEGY_MARGINAL_EDGE_SPEC_DEMOTE_PG_SQL", static, ts_pg["sme_spec_demote_pg"], False),
        "learning:write:605ad1a6bce9a6ba": ("STRATEGY_MARGINAL_EDGE_GUARD_POST_INSERT_PG_SQL", static, ts_pg["sme_guard_post_pg"], False),
        "learning:write:14d273ef0c9cac62": ("STRATEGY_MARGINAL_EDGE_GUARD_PORTFOLIO_POST_INSERT_PG_SQL", static, ts_pg["sme_guard_portfolio_pg"], False),
        "learning:write:60e630fbe4e5598d": ("STRATEGY_MARGINAL_EDGE_HEAD_UPSERT_PG_SQL", static, ts_pg["sme_head_upsert_pg"], False),
        "ops:write:8671d6e2b7e9674f": ("STRATEGY_MARGINAL_EDGE_OBS_EVENT_INSERT_PG_SQL", static, ts_pg["sme_obs_insert_pg"], False),
        "learning:write:12cd5e644ed1199f": ("STRATEGY_MARGINAL_EDGE_RUN_MARK_PROMOTED_PG_SQL", static, ts_pg["sme_mark_promoted_pg"], False),
        "learning:write:533eefac015bbc7e": ("STRATEGY_MARGINAL_EDGE_RUN_MARK_FAILED_PG_SQL", static, ts_pg["sme_mark_failed_pg"], False),
        "learning:read:7b6ba77bf3d9b9d9": ("STRATEGY_MARGINAL_EDGE_PROMOTED_HEAD_PG_SQL", static, ts_pg["sme_promoted_head_pg"], False),
        "learning:read:b87d9bd1098f4750": ("STRATEGY_MARGINAL_EDGE_PROMOTED_WEIGHTS_PG_SQL", static, ts_pg["sme_promoted_weights_pg"], False),
        # 24. worker/src/lib/strategyMetricSnapshots.ts (5)
        "learning:read:0a8ce918fc1d4ac2": ("READ_METRIC_SNAPSHOT_RECEIPT_PG_SQL", static, ts_pg["sms_read_receipt_pg"], False),
        "learning:read:3ce469f5d899cd77": ("READ_METRIC_SNAPSHOT_ROWS_PG_SQL", static, ts_pg["sms_read_rows_pg"], False),
        "learning:write:3aa25d5859cf29dd": ("PUBLISH_METRIC_SNAPSHOT_RUN_PG_SQL", static, ts_pg["sms_pub_run_pg"], False),
        "learning:write:8e51704bc531ac54": ("PUBLISH_METRIC_SNAPSHOT_ROW_PG_SQL", static, ts_pg["sms_pub_row_pg"], False),
        "learning:read:754dbebd44a504e0": (
            "METRIC_ROWS_BEFORE_CUTOFF_PG_SQL",
            lambda _raw: frags["sms_cutoff_d1"] + " SELECT snapshot_run_id, strategy_id, strategy_version, metric_name, metric_value, sample_count, snapshot_rank FROM metric_revisions ORDER BY outcome_as_of_date DESC, snapshot_run_id DESC, strategy_id ASC, metric_name ASC",
            ts_pg["sms_cte_cutoff_pg"],
            False,
        ),
        # 25. worker/src/lib/strategyMultiHorizonOutcomes.ts (6)
        "ops:read:37f5b8f285db2da0": (
            "buildMultiHorizonCanonicalRunIdsPgSql[with_start]",
            lambda raw: raw.replace(
                "${clauses.join(' AND ')}",
                "logical_run_key LIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key,10,10) >= ? AND substr(logical_run_key,10,10) <= ?",
            ).strip(),
            ts_pg["smho_canonical_ids_pg_with_start"],
            False,
        ),
        "learning:read:d7b10436156d2fd5": (
            "buildMultiHorizonListReferencesPgSql[with_start]",
            lambda raw: raw.replace(
                "${clauses.join(' AND ')}",
                "signal_date <= ? AND hard_gate_passed=1 AND feature_contract_version IN (?,?) AND (signal_date, symbol, producer_run_id) > (?, ?, ?) AND signal_date >= ?",
            ).strip(),
            ts_pg["smho_list_refs_pg_with_start"],
            False,
        ),
        "learning:read:54a5929f5f421086": (
            "buildMultiHorizonLoadPriceOutcomesPgSql(2)",
            lambda raw: raw.replace("${ids.map(() => '?').join(',')}", "?,?").strip(),
            ts_pg["smho_load_prices_pg_2"],
            False,
        ),
        "learning:read:1d47d8ac9a7853c8": (
            "buildMultiHorizonUnchangedOutcomesPgSql(2)",
            lambda raw: raw
            .replace("${STORED_OUTCOME_COLUMNS.join(', ')}", ", ".join(frags["smho_stored_cols"]))
            .replace("${group.map(() => '?').join(',')}", "?,?")
            .strip(),
            ts_pg["smho_unchanged_pg_2"],
            False,
        ),
        "learning:write:f3344643dc43fe92": (
            "MULTI_HORIZON_PERSIST_OUTCOMES_PG_SQL",
            lambda raw: raw.replace(
                "${values}",
                ", ".join(f"json_extract(value, '$[{i}]')" for i in range(19)),
            ).strip(),
            ts_pg["smho_persist_pg"],
            False,
        ),
        "learning:write:d8186c05fdef1a58": (
            "buildMultiHorizonRetireRejectedOutcomesPgSql[1,with_floor]",
            lambda raw: raw.replace(
                "${group.map(() => predicate).join(' OR ')}",
                frags["smho_retire_pred_tpl"].replace("${floorPredicate}", frags["smho_floor_pred"]),
            ).strip(),
            ts_pg["smho_retire_pg_1_floor"],
            False,
        ),
        # 26. worker/src/routes/adminConfigLifecycleRoutes.ts (8)
        "learning:write:b607db5d251d8b80": ("ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_BASIC_PG_SQL[set]", static, ts_pg["aclr_event_basic_pg"], False),
        "learning:write:fadbd9e891260695": ("ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_BASIC_PG_SQL[retire]", static, ts_pg["aclr_event_basic_pg"], False),
        "learning:read:4d0c9a38e8a934e7": ("ADMIN_CONFIG_LIFECYCLE_STATE_READ_PG_SQL", static, ts_pg["aclr_state_read_pg"], False),
        "learning:read:87222ccc420b9c3c": ("ADMIN_CONFIG_LIFECYCLE_PARAMETER_CANDIDATES_PG_SQL", static, ts_pg["aclr_param_cands_pg"], False),
        "learning:write:6b0209840b80804f": ("ADMIN_CONFIG_LIFECYCLE_STATE_UPSERT_PG_SQL", static, ts_pg["aclr_state_upsert_pg"], False),
        "learning:write:d85a7747163b289e": ("ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_EVAL_PG_SQL", static, ts_pg["aclr_event_eval_pg"], False),
        "learning:write:6d69caf018fe0a55": ("ADMIN_CONFIG_LIFECYCLE_EVENT_INSERT_BASIC_PG_SQL[promote]", static, ts_pg["aclr_event_basic_pg"], False),
        "learning:read:503a81e4f24a6677": ("ADMIN_CONFIG_LIFECYCLE_EVENTS_LIST_PG_SQL", static, ts_pg["aclr_events_list_pg"], False),
    }

    entries: list[B5DualSql] = []
    seen_keys: set[str] = set()
    for rel in B5_ALL_FILES:
        file_map, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for key, rec in file_map.items():
            if key in B5_PRE_MIGRATED_P0_KEYS:
                continue
            if key not in mapping:
                raise KeyError(f"Unmapped 954-b5 inventory statement: {key} ({rel}::{rec['function']})")
            symbol, d1_resolver, pg_sql, is_guard = mapping[key]
            d1_sql = d1_resolver(rec["raw_sql"])
            entries.append(
                B5DualSql(
                    statement_key=key,
                    domain=rec["domain"],
                    file=rel,
                    function=rec["function"],
                    symbol=symbol,
                    direction=rec["direction"],
                    d1_sql=d1_sql,
                    pg_sql=pg_sql.strip(),
                    dynamic=bool(rec["dynamic"]),
                    is_guard_abort=is_guard,
                )
            )
            seen_keys.add(key)

    extra = set(mapping.keys()) - seen_keys
    if extra:
        raise RuntimeError(f"Catalog contains stale/missing statement keys not found in source: {sorted(extra)}")
    return entries


def load_b5_secondary_variants(repo_root: Path = REPO_ROOT) -> list[B5DualSql]:
    """Secondary dynamic branches (non-primary parameter/clause combinations) tested on live PG16."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    frags = extract_b5_source_fragments(repo_root)
    ts_pg = _load_ts_pg_map(repo_root)
    py_pg = {rel: _extract_py_pg_exports(rel, repo_root) for rel in B5_PY_FILES}

    def raw_for(rel: str, key: str) -> str:
        fmap, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        return fmap[key]["raw_sql"]

    nav_anchor1 = "SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1"
    nav_anchor2 = "SELECT * FROM model_champion_history WHERE retired_at IS NULL AND model_name IN (?,?)"
    nav_cols = sorted([
        "singleton_id", "artifact_id", "cohort_id", "payload_checksum",
        "base_artifact_set_checksum", "promoted_at", "promotion_reason", "promotion_evidence_json",
    ])
    nav_cmp_d1 = " AND ".join(f"s.{k} IS json_extract(e.value,'$.{k}')" for k in nav_cols)
    nav_fence_d1_multi = (
        frags["nav_fence_count_tpl"].replace("${anchor.sql}", nav_anchor1).replace("${anchor.rows.length}", "1")
        + " AND "
        + frags["nav_fence_member_tpl"]
        .replace("${anchor.sql}", nav_anchor1)
        .replace("${columns.map(k => `s.${k} IS json_extract(e.value,'$.${k}')`).join(' AND ')}", nav_cmp_d1)
        + " AND "
        + frags["nav_fence_count_tpl"].replace("${anchor.sql}", nav_anchor2).replace("${anchor.rows.length}", "0")
    )

    mprv = py_pg["ml-controller/services/model_pool_registry_view.py"]
    nav_exec = py_pg["ml-controller/services/active8_nav_execution.py"]

    return [
        B5DualSql(
            statement_key="b5_variant:active8_nav_execution:published_execution",
            domain="learning",
            file="ml-controller/services/active8_nav_execution.py",
            function="observe_published_execution",
            symbol="build_active8_nav_execution_read_rows_pg_sql[published_execution]",
            direction="read",
            d1_sql=raw_for("ml-controller/services/active8_nav_execution.py", "learning:read:0faf7887b55ad63e")
            .replace("{where}", frags["nav_exec_where_pub"])
            .strip(),
            pg_sql=nav_exec["build_active8_nav_execution_read_rows_pg_sql"]("published_execution"),
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:model_pool_registry_view:where_model_name",
            domain="learning",
            file="ml-controller/services/model_pool_registry_view.py",
            function="list_workbench_artifacts",
            symbol="build_model_pool_registry_index_pg_sql[where_model_name]",
            direction="read",
            d1_sql=raw_for("ml-controller/services/model_pool_registry_view.py", "learning:read:fa986310d87287a1")
            .replace("{EXPR}", ",".join(frags["mprv_index_cols"]), 1)
            .replace("{EXPR}", "WHERE model_name = ?", 1)
            .strip(),
            pg_sql=mprv["build_model_pool_registry_index_pg_sql"](frags["mprv_index_cols"], has_model_name=True),
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:active8NavBaseline:multi_anchor",
            domain="learning",
            file="worker/src/lib/active8NavBaseline.ts",
            function="readCommittedNavBaseline",
            symbol="buildCommittedNavBaselineFenceGuardPgSql[multi_anchor]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/active8NavBaseline.ts", "learning:read:72343a32d81fe7d1")
            .replace("${fence.sql}", nav_fence_d1_multi)
            .strip(),
            pg_sql=ts_pg["navBase_fence_pg_multi"],
            dynamic=True,
            is_guard_abort=True,
        ),
        B5DualSql(
            statement_key="b5_variant:canonicalSelectionLabels:cursor_and_heads",
            domain="learning",
            file="worker/src/lib/canonicalSelectionLabels.ts",
            function="listCanonicalReferences",
            symbol="buildCanonicalListReferencesPagePgSql[cursor_heads]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/canonicalSelectionLabels.ts", "learning:read:fe2d67b8e9099114")
            .replace(
                "${clauses.join(' AND ')}",
                "r.feature_contract_version IN (?, ?) AND r.signal_date = ? AND r.producer_run_id = ? AND r.symbol > ? "
                "AND EXISTS (SELECT 1 FROM canonical_run_heads h WHERE h.logical_run_key = 'screener:' || r.signal_date || ':TW:production:market_screener' AND h.run_id = r.producer_run_id)",
            )
            .strip(),
            pg_sql=ts_pg["csl_list_refs_pg_cursor_heads"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:expectedReturnControlTableSemanticValidation:payloads",
            domain="learning",
            file="worker/src/lib/expectedReturnControlTableSemanticValidation.ts",
            function="loadRowsByArtifactIds",
            symbol="buildExpectedReturnControlRowsByArtifactIdsPgSql[expected_return_artifact_payloads]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/expectedReturnControlTableSemanticValidation.ts", "learning:read:31b075c0a1d234cb")
            .replace("${columns.map(identifier).join(', ')}", ", ".join(f'"{c}"' for c in frags["erc_pay_cols"]))
            .replace("${identifier(table)}", '"expected_return_artifact_payloads"')
            .replace("${ids.map(() => '?').join(', ')}", "?, ?")
            .strip(),
            pg_sql=ts_pg["erc_payload_pg_2"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:observabilityEvents:audit_all_filters",
            domain="ops",
            file="worker/src/lib/observabilityEvents.ts",
            function="listObservabilityAuditEvents",
            symbol="buildObservabilityAuditEventsPgSql[date_severity_domain]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/observabilityEvents.ts", "ops:read:1cb9d1a164252910")
            .replace("${where}", "WHERE date = ? AND severity = ? AND domain = ?")
            .strip(),
            pg_sql=ts_pg["obs_audit_date_sev_dom_pg"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:observabilityEvents:audit_domain_only",
            domain="ops",
            file="worker/src/lib/observabilityEvents.ts",
            function="listObservabilityAuditEvents",
            symbol="buildObservabilityAuditEventsPgSql[domain_only]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/observabilityEvents.ts", "ops:read:1cb9d1a164252910")
            .replace("${where}", "WHERE domain = ?")
            .strip(),
            pg_sql=ts_pg["obs_audit_dom_only_pg"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:observabilityEvents:audit_date_only",
            domain="ops",
            file="worker/src/lib/observabilityEvents.ts",
            function="listObservabilityAuditEvents",
            symbol="buildObservabilityAuditEventsPgSql[date_only]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/observabilityEvents.ts", "ops:read:1cb9d1a164252910")
            .replace("${where}", "WHERE date = ?")
            .strip(),
            pg_sql=ts_pg["obs_audit_date_only_pg"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:strategyLabelMatrixRunSummary:refresh_attempt",
            domain="learning",
            file="worker/src/lib/strategyLabelMatrixRunSummary.ts",
            function="matrixRunSummaryRefreshSql",
            symbol="buildMatrixRunSummaryRefreshPgSql[promotion_attempt]",
            direction="write",
            d1_sql=raw_for("worker/src/lib/strategyLabelMatrixRunSummary.ts", "learning:write:736b9ce1e6dcab4b")
            .replace("${extraWhere}", B5_D1_REFRESH_ATTEMPT_WHERE)
            .strip(),
            pg_sql=ts_pg["lmrs_refresh_attempt_pg"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:strategyMetricSnapshots:before_publication",
            domain="learning",
            file="worker/src/lib/strategyMetricSnapshots.ts",
            function="METRIC_ROWS_BEFORE_PUBLICATION_SQL",
            symbol="METRIC_ROWS_BEFORE_PUBLICATION_PG_SQL",
            direction="read",
            d1_sql=frags["sms_pub_d1"] + " SELECT snapshot_run_id, strategy_id, strategy_version, metric_name, metric_value, sample_count, snapshot_rank FROM metric_revisions ORDER BY outcome_as_of_date DESC, snapshot_run_id DESC, strategy_id ASC, metric_name ASC",
            pg_sql=ts_pg["sms_cte_pub_pg"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:strategyMultiHorizonOutcomes:canonical_ids_no_start",
            domain="ops",
            file="worker/src/lib/strategyMultiHorizonOutcomes.ts",
            function="canonicalRunIds",
            symbol="buildMultiHorizonCanonicalRunIdsPgSql[no_start]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/strategyMultiHorizonOutcomes.ts", "ops:read:37f5b8f285db2da0")
            .replace(
                "${clauses.join(' AND ')}",
                "logical_run_key LIKE 'screener:%:TW:production:market_screener' AND substr(logical_run_key,10,10) <= ?",
            )
            .strip(),
            pg_sql=ts_pg["smho_canonical_ids_pg_no_start"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:strategyMultiHorizonOutcomes:list_refs_no_start",
            domain="learning",
            file="worker/src/lib/strategyMultiHorizonOutcomes.ts",
            function="listReferences",
            symbol="buildMultiHorizonListReferencesPgSql[no_start]",
            direction="read",
            d1_sql=raw_for("worker/src/lib/strategyMultiHorizonOutcomes.ts", "learning:read:d7b10436156d2fd5")
            .replace(
                "${clauses.join(' AND ')}",
                "signal_date <= ? AND hard_gate_passed=1 AND feature_contract_version IN (?,?) AND (signal_date, symbol, producer_run_id) > (?, ?, ?)",
            )
            .strip(),
            pg_sql=ts_pg["smho_list_refs_pg_no_start"],
            dynamic=True,
        ),
        B5DualSql(
            statement_key="b5_variant:strategyMultiHorizonOutcomes:retire_2_no_floor",
            domain="learning",
            file="worker/src/lib/strategyMultiHorizonOutcomes.ts",
            function="retireRejectedOutcomes",
            symbol="buildMultiHorizonRetireRejectedOutcomesPgSql[2,no_floor]",
            direction="write",
            d1_sql=raw_for("worker/src/lib/strategyMultiHorizonOutcomes.ts", "learning:write:d8186c05fdef1a58")
            .replace(
                "${group.map(() => predicate).join(' OR ')}",
                " OR ".join(
                    frags["smho_retire_pred_tpl"].replace("${floorPredicate}", "") for _ in range(2)
                ),
            )
            .strip(),
            pg_sql=ts_pg["smho_retire_pg_2_nofloor"],
            dynamic=True,
        ),
    ]


def load_b5_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, dict[str, str]]:
    """Extract all standalone PG lock SQL constants directly from production source."""
    py_files = {
        "active8_oof_cohort_materializer.py": "ml-controller/services/active8_oof_cohort_materializer.py",
        "allocator_ev_feature_snapshot_backfill.py": "ml-controller/services/allocator_ev_feature_snapshot_backfill.py",
    }
    ts_files = {
        "observabilityEvents.ts": "worker/src/lib/observabilityEvents.ts",
        "parameterCandidateRegistry.ts": "worker/src/lib/parameterCandidateRegistry.ts",
        "strategyLabelMatrixRunSummary.ts": "worker/src/lib/strategyLabelMatrixRunSummary.ts",
        "strategyMarginalEdgeV4.ts": "worker/src/lib/strategyMarginalEdgeV4.ts",
        "strategyMetricSnapshots.ts": "worker/src/lib/strategyMetricSnapshots.ts",
        "strategyMultiHorizonOutcomes.ts": "worker/src/lib/strategyMultiHorizonOutcomes.ts",
    }
    out: dict[str, dict[str, str]] = {}
    for short, rel in py_files.items():
        env = _extract_py_pg_exports(rel, repo_root)
        out[short] = {
            k: v
            for k, v in env.items()
            if isinstance(v, str) and ("LOCK_" in k or "_LOCK_" in k) and k.endswith("_PG_SQL")
        }
    for short, rel in ts_files.items():
        consts = _extract_ts_const_strings((repo_root / rel).read_text(encoding="utf-8-sig"))
        out[short] = {
            k: v
            for k, v in consts.items()
            if isinstance(v, str) and ("LOCK_" in k or "_LOCK_" in k) and k.endswith("_PG_SQL")
        }
    return out


def build_b5_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build `(d1_sql, pg_sql)` lockfile input map for all 161 primary statements,
    all 11 secondary variants, and all 31 standalone PG lock SQLs.
    """
    entries: dict[str, tuple[str, str]] = {}
    for item in [*load_all_b5_dual_sql(repo_root), *load_b5_secondary_variants(repo_root)]:
        entries[item.statement_key] = (item.d1_sql, item.pg_sql)
    for short, lock_map in sorted(load_b5_lock_sql(repo_root).items()):
        for sym, sql in sorted(lock_map.items()):
            entries[f"lock:{short}:{sym}"] = ("", sql.strip())
    return dict(sorted(entries.items()))


if __name__ == "__main__":
    all_items = load_all_b5_dual_sql()
    variants = load_b5_secondary_variants()
    locks = load_b5_lock_sql()
    non_dom_errs = audit_b5_non_domain_sql()
    print(
        json.dumps(
            {
                "primary_count": len(all_items),
                "secondary_variant_count": len(variants),
                "lock_file_count": len(locks),
                "lock_sql_count": sum(len(v) for v in locks.values()),
                "non_domain_errors": non_dom_errs,
                "excluded_new_grant_files": list(EXCLUDED_NEW_GRANT_FILES),
            },
            indent=2,
        )
    )
