#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch `954-b4`): Single-source, stdlib-only loader
for ALL 160 active inventory statements (153 1:1 D1/PG parity + 5 PG16 catalog/PRAGMA
schema-reflection replacements + 2 local `:memory:` SQLite exempt) + 2 extra dynamic
production queries + secondary dynamic variants + 21 standalone PG lock SQLs across
the 28 active Batch `954-b4` production files (15 Controller Python + 13 Worker TS).

Excluded for `identity=reuse` (deferred to `954-ng`):
  - `ml-controller/services/alpha_model_roster.py` (1 read; pinned in
    `ml-controller/services/strategy_nav_source_release.json` -> `l3_inference_source_identity`).

Zero copy-pasted SQL in tests, zero unhashed hand-copied fragments, zero third-party
runtime dependencies:
  1. Live D1 SQL is extracted directly from production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json`.
  2. Every dynamic D1/PG SQL fragment (`COL_*`, `SELECTION_TABLE`, `RECORDS`, `PARTS`,
     `ARCHIVE_TABLES`, `DATASETS`, `PRICE_HORIZONS_CTE`, `PREFLIGHT_SUMMARY_USABLE`,
     `FORMAL_MATRIX_COMPATIBILITY`, `METRIC_ROWS_BEFORE_CUTOFF_SQL`, etc.) is extracted
     directly from live production source / AST.
  3. Live PG-native SQL is extracted directly from each production file's exported
     `*_PG_SQL` constants and pure `build_*_pg_sql` / `build*PgSql` builders
     (via `tsx` when `worker/node_modules` is present, with a stdlib TS/AST fallback
     verified identically under `CLOUDSQL_B4_DISABLE_TSX=1`).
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


B4_PY_FILES: tuple[str, ...] = (
    "ml-controller/routers/admin.py",
    "ml-controller/routers/config_pool.py",
    "ml-controller/services/_predictions_schema.py",
    "ml-controller/services/expected_return_serving_forward_guard.py",
    "ml-controller/services/learning_write_outbox.py",
    "ml-controller/services/oof_hot_archive.py",
    "ml-controller/services/paired_native_carry.py",
    "ml-controller/services/paired_nav_candidate_collection.py",
    "ml-controller/services/paired_nav_opb_daily.py",
    "ml-controller/services/paired_nav_review_store.py",
    "ml-controller/services/r33_monthly_lifecycle.py",
    "ml-controller/services/retention_history.py",
    "ml-controller/services/retention_learning_history.py",
    "ml-controller/services/retention_prediction_projection.py",
    "ml-controller/services/strategy_nav_accounting_scope.py",
)

# Excluded because modifying it triggers `new-grant` under `tools/release/release.py classify`:
# pinned in `ml-controller/services/strategy_nav_source_release.json` (`l3_inference_source_identity`).
EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "ml-controller/services/alpha_model_roster.py",
)

B4_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/expectedReturnCandidateEvidence.ts",
    "worker/src/lib/gaProductionShadow.ts",
    "worker/src/lib/historicalSelectionEvidenceRecoveryPreflight.ts",
    "worker/src/lib/pairedNavSnapshotRead.ts",
    "worker/src/lib/pitResidualShadow.ts",
    "worker/src/lib/priceHorizonProjection.ts",
    "worker/src/lib/retentionS12ReplayRelease.ts",
    "worker/src/lib/rfsSparseClock.ts",
    "worker/src/lib/runtimeTeacherEvidence.ts",
    "worker/src/lib/s12ResearchStructureSnapshots.ts",
    "worker/src/lib/selectionReferenceRepair.ts",
    "worker/src/lib/strategyAtomicNavLifecycle.ts",
    "worker/src/lib/strategyEvidenceOwnerCalibration.ts",
)

B4_ALL_FILES: tuple[str, ...] = B4_PY_FILES + B4_TS_FILES

B4_PRE_MIGRATED_P0_KEYS: frozenset[str] = frozenset()

# Non-D1 local `:memory:` SQLite statements (exempt from PG translation — Rule #5).
B4_LOCAL_SQLITE_EXEMPT_STATEMENTS: dict[str, dict[str, str]] = {
    "learning:write:714dc090017337fb": {
        "file": "ml-controller/services/retention_prediction_projection.py",
        "function": "read_latest_prediction_projection.flush",
        "rationale": "Executes `DELETE FROM predictions` against local ephemeral `sqlite3.connect(':memory:')` scratch engine, NOT D1 or Cloud SQL PG.",
    },
    "learning:write:49ba2613f500c31e": {
        "file": "ml-controller/services/retention_prediction_projection.py",
        "function": "read_latest_prediction_projection",
        "rationale": "Executes `INSERT INTO predictions (...) VALUES (...)` against local ephemeral `sqlite3.connect(':memory:')` scratch engine, NOT D1 or Cloud SQL PG.",
    },
}

# Runtime PRAGMA / sqlite_master schema-reflection statements that do not run 1:1 SQLite-vs-PG SQL;
# replaced by explicit PG16 catalog functions tested directly against live PG16.
B4_RUNTIME_DDL_AND_PRAGMA_KEYS: frozenset[str] = frozenset(
    {
        "system_meta:read:a18969aa21d31487",  # paired_nav_review_store.py: PRAGMA table_info({table})
        "system_meta:read:fa1d884ceca66de7",  # paired_nav_review_store.py: PRAGMA index_list({table})
        "system_meta:read:c9934a943db00cc2",  # paired_nav_review_store.py: PRAGMA index_info({name})
        "system_meta:read:3c829c788bebe694",  # paired_nav_review_store.py: SELECT name,sql FROM sqlite_master WHERE type='trigger'
        "system_meta:read:c399739a3095a4ec",  # retention_prediction_projection.py: SELECT sql FROM sqlite_master WHERE type='table' AND name='predictions'
    }
)

B4_RUNTIME_DDL_AND_PRAGMA_STATEMENTS: dict[str, dict[str, str]] = {
    "ml-controller/services/paired_nav_review_store.py::validate_review_store": {
        "d1_mechanism": "PRAGMA table_info / PRAGMA index_list / PRAGMA index_info / SELECT name,sql FROM sqlite_master WHERE type='trigger'",
        "pg_counterpart": "validate_review_store_pg (information_schema.columns + pg_catalog.pg_index + pg_catalog.pg_trigger/pg_proc; zero runtime DDL)",
        "pg_sql_symbols": "PAIRED_NAV_REVIEW_PG_COLUMNS_SQL, PAIRED_NAV_REVIEW_PG_UNIQUE_INDEXES_SQL, PAIRED_NAV_REVIEW_PG_TRIGGERS_SQL",
    },
    "ml-controller/services/retention_prediction_projection.py::read_latest_prediction_projection": {
        "d1_mechanism": "SELECT sql FROM sqlite_master WHERE type='table' AND name='predictions' to seed local :memory: SQLite table",
        "pg_counterpart": "PREDICTIONS_SCHEMA_COLUMNS_PG_SQL (information_schema.columns) + build_sqlite_create_table_from_pg_columns",
        "pg_sql_symbols": "PREDICTIONS_SCHEMA_COLUMNS_PG_SQL",
    },
}

DESIGN_CHANGE_REQUIRED_STATEMENTS: dict[str, dict[str, str]] = {}

# F1 ratchet: ANY non-domain SQL in 954-b4 files must be explicitly allowlisted here.
B4_NON_DOMAIN_ALLOWLIST: tuple[dict[str, str], ...] = ()


@dataclass(frozen=True)
class B4DualSql:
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


def audit_b4_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    """Verify 0 unclassified SQL and 100% allowlisted non-domain SQL across all 28 active 954-b4 files."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    errors: list[str] = []
    for rel in B4_ALL_FILES:
        _, non_dom, unclass = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for item in unclass:
            errors.append(f"unclassified_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
        for item in non_dom:
            matched = any(
                e["file"] == item["file"] and e["sql_contains"] in item["sql"] and e.get("rationale", "").strip()
                for e in B4_NON_DOMAIN_ALLOWLIST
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
    if isinstance(node, ast.Dict):
        return {
            _eval_py_expr(k, env): _eval_py_expr(v, env)
            for k, v in zip(node.keys, node.values)
            if k is not None
        }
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


def _extract_py_pg_exports(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
    initial_env: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Extract all `*_PG_SQL` constants, helper constants, and `build_*_pg_sql` pure functions
    from a Python production module using stdlib `ast` only (zero third-party imports).
    """
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src, filename=rel_path)
    env: dict[str, Any] = dict(initial_env or {})
    helper_names = {
        "RECORDS",
        "PARTS",
        "SELECTION_TABLE",
        "ARCHIVE_TABLES",
        "DATASETS",
        "PRICE_HORIZON_PROJECTION_VERSION",
        "PRICE_HORIZONS_CTE",
        "INSERT_PREDICTIONS_SQL",
        "UPDATE_VERIFY_SQL",
        "INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL",
    }

    def _want_const(name: str) -> bool:
        return (
            name.endswith("_PG_SQL")
            or name.endswith("_PG")
            or "_PG_" in name
            or name.startswith("_PG_")
            or name.startswith("COL_")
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
            or node.name in ("validate_review_store_pg", "build_sqlite_create_table_from_pg_columns")
        ):
            fn_mod = ast.Module(body=[node], type_ignores=[])
            ast.fix_missing_locations(fn_mod)
            def _fallback_ident(name: str) -> str:
                if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                    raise ValueError(f"invalid_sql_identifier:{name}")
                return name
            exec_ns: dict[str, Any] = {"re": re, "_ident": _fallback_ident, **env}
            exec(compile(fn_mod, rel_path, "exec"), exec_ns)
            env[node.name] = exec_ns[node.name]
    return env


# ---------------------------------------------------------------------------
# 3. Pure stdlib TypeScript constant & builder extractor + optional tsx bridge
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
    if brace_start < 0:
        raise ValueError(f"Could not find body for TS function {fn_name}")
    j = brace_start + 1
    depth = 1
    while j < len(src) and depth > 0:
        ch = src[j]
        if ch in ("'", '"', "`"):
            _, j = _scan_ts_string_literal(src, j)
            continue
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        j += 1
    return src[brace_start + 1 : j - 1]


def _extract_ts_return_template(src: str, fn_name: str) -> str:
    body = _extract_ts_function_body(src, fn_name)
    matches = list(re.finditer(r"\breturn\s*(?=[`'\"])", body))
    if not matches:
        raise ValueError(f"Could not find return template in TS function {fn_name}")
    m = matches[-1]
    lit, end = _scan_ts_string_literal(body, m.end())
    if re.match(r"\s*\.trim\(\)", body[end:]):
        lit = lit.strip()
    return lit


def _extract_ts_formal_compat_sql(repo_root: Path) -> tuple[str, str]:
    """Extract live `buildStrategyFormalMatureCompatibilitySql('mr')` D1 + PG SQL directly
    from `worker/src/lib/selectionReferenceEvidence.ts`.
    """
    sre_src = (repo_root / "worker/src/lib/selectionReferenceEvidence.ts").read_text(encoding="utf-8-sig")
    sre_consts = _extract_ts_const_strings(sre_src)
    m = re.search(
        r"export\s+const\s+SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY\b[^=]*=\s*\[(.*?)\]\s+as\s+const",
        sre_src,
        re.S,
    )
    if not m:
        raise ValueError("Could not parse SELECTION_REFERENCE_FORMAL_MATURE_COMPATIBILITY")
    entries_src = m.group(1)
    clauses: list[str] = []
    for obj_m in re.finditer(r"\{(.*?)\}", entries_src, re.S):
        block = obj_m.group(1)
        m_lv = re.search(r"labelerVersions\s*:\s*\[(.*?)\]", block, re.S)
        if not m_lv:
            continue
        items = [tok.strip() for tok in m_lv.group(1).split(",") if tok.strip()]
        q_marks = ", ".join("?" for _ in items)
        clauses.append(f"(mr.reference_contract_version=? AND mr.labeler_version IN ({q_marks}))")
    d1_pred = f"({' OR '.join(clauses)})"
    idx = 5
    pg_pred = re.sub(r"\?", lambda _: f"${(idx_box := [idx])[0]}" if not _bump_ok() else "", d1_pred)
    # Simpler stateful counter:
    counter = [5]

    def _next_param(_m: re.Match[str]) -> str:
        val = f"${counter[0]}"
        counter[0] += 1
        return val

    pg_pred = re.sub(r"\?", _next_param, d1_pred)
    return d1_pred, pg_pred


def _bump_ok() -> bool:
    return False


def _extract_ts_matrix_run_summary_inline(repo_root: Path) -> str:
    """Extract live `matrixRunSummaryUsableInline('mr', MATRIX_RUN_SUMMARY_CHALLENGER_VERSION)`
    directly from `worker/src/lib/strategyLabelMatrixRunSummary.ts`.
    """
    src = (repo_root / "worker/src/lib/strategyLabelMatrixRunSummary.ts").read_text(encoding="utf-8-sig")
    consts = _extract_ts_const_strings(src)
    schema = consts["MATRIX_RUN_SUMMARY_SCHEMA"]
    challenger = consts["MATRIX_RUN_SUMMARY_CHALLENGER_VERSION"]
    version = f"{schema}|{challenger}"
    body = _extract_ts_function_body(src, "matrixRunSummaryUsable")
    # Collect string literal pieces in return expression
    m = re.search(r"\breturn\s*(.*?)(?:\n\s*\}|$)", body, re.S)
    if not m:
        raise ValueError("Could not extract matrixRunSummaryUsable return expression")
    ret_expr = m.group(1)
    pieces: list[str] = []
    pos = 0
    while pos < len(ret_expr):
        if ret_expr[pos] in ("`", "'", '"'):
            lit, pos = _scan_ts_string_literal(ret_expr, pos)
            pieces.append(lit)
        else:
            pos += 1
    template = "".join(pieces).replace("${alias}", "mr")
    return template.replace("?", f"'{version}'", 1)


def _extract_ts_metric_rows_before_cutoff_sql(repo_root: Path) -> str:
    """Extract live `METRIC_ROWS_BEFORE_CUTOFF_SQL` from `worker/src/lib/strategyMetricSnapshots.ts`."""
    src = (repo_root / "worker/src/lib/strategyMetricSnapshots.ts").read_text(encoding="utf-8-sig")
    consts = _extract_ts_const_strings(src)
    cte_sql = consts["METRIC_ROWS_CTE_SQL"]
    m = re.search(r"const\s+metricRowsBeforeCutoffs\s*=\s*\([^)]*\)\s*=>\s*", src)
    if not m:
        raise ValueError("Could not locate metricRowsBeforeCutoffs")
    tpl, _ = _scan_ts_string_literal(src, m.end())
    m_call = re.search(r"export\s+const\s+METRIC_ROWS_BEFORE_CUTOFF_SQL\s*=\s*metricRowsBeforeCutoffs\(", src)
    if not m_call:
        raise ValueError("Could not locate METRIC_ROWS_BEFORE_CUTOFF_SQL")
    pub_expr, _ = _scan_ts_string_literal(src, m_call.end())
    return tpl.replace("${METRIC_ROWS_CTE_SQL}", cte_sql).replace("${publicationExpression}", pub_expr)


def _try_load_ts_exports_via_tsx(repo_root: Path) -> dict[str, Any] | None:
    """When `worker/node_modules/.bin/tsx` exists (and `CLOUDSQL_B4_DISABLE_TSX` is not set),
    execute the REAL TypeScript modules directly via Node/tsx to evaluate every exported
    `*_PG_SQL` constant and pure `build*PgSql(...)` builder.
    """
    if os.environ.get("CLOUDSQL_B4_DISABLE_TSX") == "1":
        return None
    tsx_bin: Path | None = None
    for cand in (
        repo_root / "worker" / "node_modules" / ".bin" / "tsx",
        REPO_ROOT / "worker" / "node_modules" / ".bin" / "tsx",
    ):
        if cand.exists():
            tsx_bin = cand
            break
    if tsx_bin is None:
        return None

    def _u(rel: str) -> str:
        return json.dumps((repo_root / "worker" / "src" / "lib" / rel).resolve().as_uri())

    driver = f"""
import * as erce from {_u('expectedReturnCandidateEvidence.ts')};
import * as gps from {_u('gaProductionShadow.ts')};
import * as hserp from {_u('historicalSelectionEvidenceRecoveryPreflight.ts')};
import * as pnsr from {_u('pairedNavSnapshotRead.ts')};
import * as prs from {_u('pitResidualShadow.ts')};
import * as php from {_u('priceHorizonProjection.ts')};
import * as rsrr from {_u('retentionS12ReplayRelease.ts')};
import * as rsc from {_u('rfsSparseClock.ts')};
import * as rte from {_u('runtimeTeacherEvidence.ts')};
import * as s12 from {_u('s12ResearchStructureSnapshots.ts')};
import * as srr from {_u('selectionReferenceRepair.ts')};
import * as sanl from {_u('strategyAtomicNavLifecycle.ts')};
import * as seoc from {_u('strategyEvidenceOwnerCalibration.ts')};
import * as sms from {_u('strategyMetricSnapshots.ts')};
import * as slmrs from {_u('strategyLabelMatrixRunSummary.ts')};
import * as sre from {_u('selectionReferenceEvidence.ts')};

function pickStrings(mod: Record<string, unknown>): Record<string, string> {{
  const out: Record<string, string> = {{}};
  for (const [k, v] of Object.entries(mod)) {{
    if (typeof v === 'string' && k.endsWith('_PG_SQL')) out[k] = v;
  }}
  return out;
}}

const payload = {{
  strings: {{
    'worker/src/lib/expectedReturnCandidateEvidence.ts': pickStrings(erce),
    'worker/src/lib/gaProductionShadow.ts': pickStrings(gps),
    'worker/src/lib/historicalSelectionEvidenceRecoveryPreflight.ts': pickStrings(hserp),
    'worker/src/lib/pairedNavSnapshotRead.ts': pickStrings(pnsr),
    'worker/src/lib/pitResidualShadow.ts': pickStrings(prs),
    'worker/src/lib/priceHorizonProjection.ts': pickStrings(php),
    'worker/src/lib/retentionS12ReplayRelease.ts': pickStrings(rsrr),
    'worker/src/lib/rfsSparseClock.ts': pickStrings(rsc),
    'worker/src/lib/runtimeTeacherEvidence.ts': pickStrings(rte),
    'worker/src/lib/s12ResearchStructureSnapshots.ts': pickStrings(s12),
    'worker/src/lib/selectionReferenceRepair.ts': pickStrings(srr),
    'worker/src/lib/strategyAtomicNavLifecycle.ts': pickStrings(sanl),
    'worker/src/lib/strategyEvidenceOwnerCalibration.ts': pickStrings(seoc),
  }},
  builders: {{
    'pairedNavSnapshotRead.parts.cold_views': pnsr.buildReadPairedNavSnapshotPartsPgSql('paired_nav_cold_views_v1'),
    'pairedNavSnapshotRead.parts.frozen_parts': pnsr.buildReadPairedNavSnapshotPartsPgSql('paired_nav_frozen_parts_v1'),
    'pitResidualShadow.rows.2': prs.buildLoadPitResidualShadowRowsPgSql(2),
    'priceHorizonProjection.statuses.2': php.buildLoadProjectionStatusesPgSql(2),
    'priceHorizonProjection.upsert_v1.1': php.buildUpsertPriceHorizonLabelsV1PgSql(1),
    'priceHorizonProjection.upsert_v1.2': php.buildUpsertPriceHorizonLabelsV1PgSql(2),
    'priceHorizonProjection.upsert_rej_v1.1': php.buildUpsertPriceHorizonRejectionsV1PgSql(1),
    'priceHorizonProjection.del_res_rej_v1.2': php.buildDeleteResolvedRejectionsV1PgSql(2),
    'priceHorizonProjection.del_rej_lbl_v1.2': php.buildDeleteRejectedLabelsV1PgSql(2),
    'priceHorizonProjection.sessions_d1.4': php.priceHorizonSessionsSql(4),
    'priceHorizonProjection.sessions_pg.4': php.buildPriceHorizonSessionsPgSql(4),
    'priceHorizonProjection.sessions_d1.2': php.priceHorizonSessionsSql(2),
    'priceHorizonProjection.sessions_pg.2': php.buildPriceHorizonSessionsPgSql(2),
    'priceHorizonProjection.upsert_v2.1': php.buildUpsertMultiHorizonLabelsV2PgSql(1),
    'priceHorizonProjection.upsert_v2.2': php.buildUpsertMultiHorizonLabelsV2PgSql(2),
    'priceHorizonProjection.upsert_rej_v2.1': php.buildUpsertMultiHorizonRejectionsV2PgSql(1),
    'priceHorizonProjection.del_res_rej_v2.2': php.buildDeleteResolvedMultiHorizonRejectionsV2PgSql(2),
    'runtimeTeacherEvidence.2_2_true': rte.buildLoadRuntimeTeacherEvidencePgSql(2, 2, true),
    'runtimeTeacherEvidence.2_2_false': rte.buildLoadRuntimeTeacherEvidencePgSql(2, 2, false),
    'selectionReferenceRepair.hist_stocks.2': srr.buildRepairHistoricalStocksPgSql(2),
    'selectionReferenceRepair.id_stocks.2': srr.buildRepairIdentityStocksPgSql(2),
  }},
  fragments: {{
    preflight_summary_usable: slmrs.matrixRunSummaryUsableInline('mr', slmrs.MATRIX_RUN_SUMMARY_CHALLENGER_VERSION),
    formal_matrix_compat_d1: sre.buildStrategyFormalMatureCompatibilitySql('mr').sql,
    metric_rows_before_cutoff_d1: sms.METRIC_ROWS_BEFORE_CUTOFF_SQL,
  }},
}};
console.log(JSON.stringify(payload));
"""
    proc = subprocess.run(
        [str(tsx_bin), "-e", driver],
        cwd=str(repo_root.resolve()),
        capture_output=True,
        text=True,
        timeout=30,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"tsx_extract_failed: {proc.stderr[-1000:]}")
    return json.loads(proc.stdout)


def _load_ts_exports_stdlib(repo_root: Path) -> dict[str, Any]:
    """Stdlib-only TS constant & builder extractor (zero node_modules required)."""
    preflight_summary = _extract_ts_matrix_run_summary_inline(repo_root)
    formal_d1, formal_pg = _extract_ts_formal_compat_sql(repo_root)
    metric_rows_d1 = _extract_ts_metric_rows_before_cutoff_sql(repo_root)

    strings_by_file: dict[str, dict[str, str]] = {}
    for rel in B4_TS_FILES:
        src = (repo_root / rel).read_text(encoding="utf-8-sig")
        init_env: dict[str, str] = {}
        if rel.endswith("historicalSelectionEvidenceRecoveryPreflight.ts"):
            init_env["PREFLIGHT_SUMMARY_USABLE"] = preflight_summary
        consts = _extract_ts_const_strings(src, init_env)
        if rel.endswith("strategyEvidenceOwnerCalibration.ts"):
            for k, v in list(consts.items()):
                if "${formalMatrixCompatibilityPgPredicate(5)}" in v:
                    consts[k] = v.replace("${formalMatrixCompatibilityPgPredicate(5)}", formal_pg)
        strings_by_file[rel] = {k: v for k, v in consts.items() if k.endswith("_PG_SQL")}

    def _pg_values_tuples(row_count: int, cols: int) -> str:
        return ", ".join(
            "(" + ", ".join(f"${r * cols + c + 1}" for c in range(cols)) + ")"
            for r in range(row_count)
        )

    def _pg_in_placeholders(count: int, start: int = 1) -> str:
        return ",".join(f"${i}" for i in range(start, start + count))

    pnsr_src = (repo_root / "worker/src/lib/pairedNavSnapshotRead.ts").read_text(encoding="utf-8-sig")
    pnsr_tpl = _extract_ts_return_template(pnsr_src, "buildReadPairedNavSnapshotPartsPgSql")

    prs_src = (repo_root / "worker/src/lib/pitResidualShadow.ts").read_text(encoding="utf-8-sig")
    prs_tpl = _extract_ts_return_template(prs_src, "buildLoadPitResidualShadowRowsPgSql")

    php_src = (repo_root / "worker/src/lib/priceHorizonProjection.ts").read_text(encoding="utf-8-sig")
    php_consts = _extract_ts_const_strings(php_src)
    pg_now = php_consts["PG_NOW_UTC_EXPR"]

    rte_src = (repo_root / "worker/src/lib/runtimeTeacherEvidence.ts").read_text(encoding="utf-8-sig")
    rte_tpl = _extract_ts_return_template(rte_src, "buildLoadRuntimeTeacherEvidencePgSql")

    srr_src = (repo_root / "worker/src/lib/selectionReferenceRepair.ts").read_text(encoding="utf-8-sig")
    srr_hist_tpl = _extract_ts_return_template(srr_src, "buildRepairHistoricalStocksPgSql")
    srr_id_tpl = _extract_ts_return_template(srr_src, "buildRepairIdentityStocksPgSql")

    def _build_rte(id_cnt: int, model_cnt: int, verified: bool) -> str:
        id_p = _pg_in_placeholders(id_cnt, 1)
        m_p = _pg_in_placeholders(model_cnt, id_cnt + 1)
        r1 = f"${id_cnt + model_cnt + 1}"
        r2 = f"${id_cnt + model_cnt + 2}"
        lb = f"${id_cnt + model_cnt + 3}"
        vc = "\n   AND p.verified_at IS NOT NULL" if verified else ""
        return (
            rte_tpl.replace("${idPlaceholders}", id_p)
            .replace("${modelPlaceholders}", m_p)
            .replace("${pRunDate1}", r1)
            .replace("${pRunDate2}", r2)
            .replace("${pLookback}", lb)
            .replace("${verifiedClause}", vc)
        )

    builders = {
        "pairedNavSnapshotRead.parts.cold_views": pnsr_tpl.replace("${table}", "paired_nav_cold_views_v1"),
        "pairedNavSnapshotRead.parts.frozen_parts": pnsr_tpl.replace("${table}", "paired_nav_frozen_parts_v1"),
        "pitResidualShadow.rows.2": prs_tpl.replace("${placeholders}", _pg_in_placeholders(2, 2)),
        "priceHorizonProjection.statuses.2": _extract_ts_return_template(
            php_src, "buildLoadProjectionStatusesPgSql"
        ).replace("${placeholders}", _pg_in_placeholders(2, 1)),
        "priceHorizonProjection.upsert_v1.1": _extract_ts_return_template(
            php_src, "buildUpsertPriceHorizonLabelsV1PgSql"
        ).replace("${values}", _pg_values_tuples(1, 11)).replace("${PG_NOW_UTC_EXPR}", pg_now),
        "priceHorizonProjection.upsert_v1.2": _extract_ts_return_template(
            php_src, "buildUpsertPriceHorizonLabelsV1PgSql"
        ).replace("${values}", _pg_values_tuples(2, 11)).replace("${PG_NOW_UTC_EXPR}", pg_now),
        "priceHorizonProjection.upsert_rej_v1.1": _extract_ts_return_template(
            php_src, "buildUpsertPriceHorizonRejectionsV1PgSql"
        ).replace("${values}", _pg_values_tuples(1, 7)).replace("${PG_NOW_UTC_EXPR}", pg_now),
        "priceHorizonProjection.del_res_rej_v1.2": _extract_ts_return_template(
            php_src, "buildDeleteResolvedRejectionsV1PgSql"
        ).replace("${placeholders}", _pg_in_placeholders(2, 2)),
        "priceHorizonProjection.del_rej_lbl_v1.2": _extract_ts_return_template(
            php_src, "buildDeleteRejectedLabelsV1PgSql"
        ).replace("${placeholders}", _pg_in_placeholders(2, 2)),
        "priceHorizonProjection.sessions_d1.4": _extract_ts_return_template(
            php_src, "priceHorizonSessionsSql"
        ).replace("${exitOffset}", "4"),
        "priceHorizonProjection.sessions_pg.4": _extract_ts_return_template(
            php_src, "buildPriceHorizonSessionsPgSql"
        ).replace("${exitOffset}", "4"),
        "priceHorizonProjection.sessions_d1.2": _extract_ts_return_template(
            php_src, "priceHorizonSessionsSql"
        ).replace("${exitOffset}", "2"),
        "priceHorizonProjection.sessions_pg.2": _extract_ts_return_template(
            php_src, "buildPriceHorizonSessionsPgSql"
        ).replace("${exitOffset}", "2"),
        "priceHorizonProjection.upsert_v2.1": _extract_ts_return_template(
            php_src, "buildUpsertMultiHorizonLabelsV2PgSql"
        ).replace("${values}", _pg_values_tuples(1, 12)).replace("${PG_NOW_UTC_EXPR}", pg_now),
        "priceHorizonProjection.upsert_v2.2": _extract_ts_return_template(
            php_src, "buildUpsertMultiHorizonLabelsV2PgSql"
        ).replace("${values}", _pg_values_tuples(2, 12)).replace("${PG_NOW_UTC_EXPR}", pg_now),
        "priceHorizonProjection.upsert_rej_v2.1": _extract_ts_return_template(
            php_src, "buildUpsertMultiHorizonRejectionsV2PgSql"
        ).replace("${values}", _pg_values_tuples(1, 8)).replace("${PG_NOW_UTC_EXPR}", pg_now),
        "priceHorizonProjection.del_res_rej_v2.2": _extract_ts_return_template(
            php_src, "buildDeleteResolvedMultiHorizonRejectionsV2PgSql"
        ).replace("${placeholders}", _pg_in_placeholders(2, 3)),
        "runtimeTeacherEvidence.2_2_true": _build_rte(2, 2, True),
        "runtimeTeacherEvidence.2_2_false": _build_rte(2, 2, False),
        "selectionReferenceRepair.hist_stocks.2": srr_hist_tpl.replace("${placeholders}", _pg_in_placeholders(2, 1)),
        "selectionReferenceRepair.id_stocks.2": srr_id_tpl.replace("${placeholders}", _pg_in_placeholders(2, 1)),
    }

    return {
        "strings": strings_by_file,
        "builders": builders,
        "fragments": {
            "preflight_summary_usable": preflight_summary,
            "formal_matrix_compat_d1": formal_d1,
            "metric_rows_before_cutoff_d1": metric_rows_d1,
        },
    }


def _load_ts_exports(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    via_tsx = _try_load_ts_exports_via_tsx(repo_root)
    if via_tsx is not None:
        return via_tsx
    return _load_ts_exports_stdlib(repo_root)


def extract_b4_source_fragments(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Extract live dynamic SQL fragments from production TS & Python sources for mutation tests."""
    ts_data = _load_ts_exports(repo_root)
    ps_env = _extract_py_pg_exports("ml-controller/services/_predictions_schema.py", repo_root)
    php_c = _extract_py_pg_exports("ml-controller/services/price_horizon_projection_contract.py", repo_root)
    rlh_env = _extract_py_pg_exports("ml-controller/services/retention_learning_history.py", repo_root)
    return {
        "predictions_schema.insert_pg": ps_env["INSERT_PREDICTIONS_PG_SQL"],
        "price_horizon_contract.cte_d1": php_c["PRICE_HORIZONS_CTE"],
        "retention_learning.hot_keys_pg": rlh_env["build_retention_learning_hot_keys_pg_sql"](
            "s12_replay_trade_outcomes", ("id",)
        ),
        "preflight.summary_usable": ts_data["fragments"]["preflight_summary_usable"],
        "owner_cal.formal_compat_d1": ts_data["fragments"]["formal_matrix_compat_d1"],
        "owner_cal.date_returns_pg": ts_data["strings"]["worker/src/lib/strategyEvidenceOwnerCalibration.ts"][
            "LOAD_OWNER_CALIBRATION_DATE_RETURNS_PG_SQL"
        ],
        "owner_cal.metric_rows_d1": ts_data["fragments"]["metric_rows_before_cutoff_d1"],
    }


# ---------------------------------------------------------------------------
# 4. Complete 153 inventory + 2 extra production statement catalog
# ---------------------------------------------------------------------------

def _load_py_all(repo_root: Path) -> dict[str, dict[str, Any]]:
    ps_env = _extract_py_pg_exports("ml-controller/services/_predictions_schema.py", repo_root)
    col_env = {k: v for k, v in ps_env.items() if k.startswith("COL_")}
    out: dict[str, dict[str, Any]] = {}
    for rel in B4_PY_FILES:
        init = col_env if rel.endswith("learning_write_outbox.py") else None
        out[rel] = _extract_py_pg_exports(rel, repo_root, initial_env=init)
    return out


def _extract_forward_guard_d1_sql(repo_root: Path) -> str:
    """Extract live `load_serving_forward_rows` D1 SQL by combining `PRICE_HORIZONS_CTE`
    with the actual f-string inside `expected_return_serving_forward_guard.py`.
    """
    php_c = _extract_py_pg_exports("ml-controller/services/price_horizon_projection_contract.py", repo_root)
    cte = php_c["PRICE_HORIZONS_CTE"]
    src = (repo_root / "ml-controller/services/expected_return_serving_forward_guard.py").read_text(encoding="utf-8-sig")
    tree = ast.parse(src)
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name == "load_serving_forward_rows":
            for sub in ast.walk(node):
                if isinstance(sub, ast.JoinedStr):
                    return _eval_py_expr(sub, {"PRICE_HORIZONS_CTE": cte}).strip()
    raise ValueError("Could not extract load_serving_forward_rows D1 SQL")


def _extract_owner_cal_metric_query_d1_sql(repo_root: Path, ts_data: dict[str, Any]) -> str:
    """Extract live `metricQuery` D1 SQL from `worker/src/lib/strategyEvidenceOwnerCalibration.ts`."""
    src = (repo_root / "worker/src/lib/strategyEvidenceOwnerCalibration.ts").read_text(encoding="utf-8-sig")
    m = re.search(r"db\.prepare\(`\$\{METRIC_ROWS_BEFORE_CUTOFF_SQL\}", src)
    if not m:
        raise ValueError("Could not locate METRIC_ROWS_BEFORE_CUTOFF_SQL query in strategyEvidenceOwnerCalibration.ts")
    lit, _ = _scan_ts_string_literal(src, m.start() + len("db.prepare("))
    return lit.replace("${METRIC_ROWS_BEFORE_CUTOFF_SQL}", ts_data["fragments"]["metric_rows_before_cutoff_d1"]).strip()


def load_all_b4_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, B4DualSql]:
    """Load ALL 153 1:1 D1/PG inventory statements + 2 extra dynamic production queries = 155 pairs."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    inv_entries: dict[str, dict[str, Any]] = {}
    for rel in B4_ALL_FILES:
        file_map, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        inv_entries.update(file_map)

    py_exports = _load_py_all(repo_root)
    ts_data = _load_ts_exports(repo_root)
    ts_str = ts_data["strings"]
    ts_bld = ts_data["builders"]
    ts_frag = ts_data["fragments"]

    ps = py_exports["ml-controller/services/_predictions_schema.py"]
    col_env = {k: v for k, v in ps.items() if k.startswith("COL_")}

    def _d1(stmt_key: str) -> str:
        return inv_entries[stmt_key]["raw_sql"].strip()

    def _d1_py_cols(stmt_key: str, extra: dict[str, str] | None = None) -> str:
        sql = _d1(stmt_key)
        env = {**col_env, **(extra or {})}
        for k, v in env.items():
            sql = sql.replace("{" + k + "}", str(v))
        return sql

    out: dict[str, B4DualSql] = {}

    def _add(stmt_key: str, symbol: str, d1_sql: str, pg_sql: str, *, dynamic: bool | None = None) -> None:
        meta = inv_entries[stmt_key]
        out[stmt_key] = B4DualSql(
            statement_key=stmt_key,
            domain=meta["domain"],
            file=meta["file"],
            function=meta["function"],
            symbol=symbol,
            direction=meta["direction"],
            d1_sql=d1_sql.strip(),
            pg_sql=pg_sql.strip(),
            dynamic=meta["dynamic"] if dynamic is None else dynamic,
        )

    # --- 1. ml-controller/routers/admin.py (1) ---
    p = py_exports["ml-controller/routers/admin.py"]
    _add("learning:read:c2714abeee0f8437", "MIGRATION_SAFETY_PREDICTION_ROWS_PG_SQL",
         _d1("learning:read:c2714abeee0f8437"), p["MIGRATION_SAFETY_PREDICTION_ROWS_PG_SQL"])

    # --- 2. ml-controller/routers/config_pool.py (8) ---
    p = py_exports["ml-controller/routers/config_pool.py"]
    _add("learning:read:688ddc075dc9377d", "build_load_parameter_candidate_rows_by_ids_pg_sql(2)",
         _d1("learning:read:688ddc075dc9377d").replace("{placeholders}", "?,?"),
         p["build_load_parameter_candidate_rows_by_ids_pg_sql"](2))
    _add("learning:read:93e53d8d3ef3553b", "LOAD_PARAMETER_CANDIDATE_ROWS_BY_STATUS_PG_SQL",
         _d1("learning:read:93e53d8d3ef3553b"), p["LOAD_PARAMETER_CANDIDATE_ROWS_BY_STATUS_PG_SQL"])
    _add("learning:write:320a7e5e3d78825f", "DELETE_PARAMETER_CANDIDATE_EVIDENCE_PG_SQL",
         _d1("learning:write:320a7e5e3d78825f"), p["DELETE_PARAMETER_CANDIDATE_EVIDENCE_PG_SQL"])
    _add("learning:write:152298c6354016f7", "INSERT_PARAMETER_CANDIDATE_REGISTRY_PG_SQL",
         _d1("learning:write:152298c6354016f7"), p["INSERT_PARAMETER_CANDIDATE_REGISTRY_PG_SQL"])
    _add("learning:write:2b1e7f5073a12746", "INSERT_PARAMETER_CANDIDATE_EVIDENCE_PG_SQL",
         _d1("learning:write:2b1e7f5073a12746"), p["INSERT_PARAMETER_CANDIDATE_EVIDENCE_PG_SQL"])
    _add("learning:write:6629f74844f1e39a", "UPDATE_PARAMETER_CANDIDATE_REGISTRY_PG_SQL",
         _d1("learning:write:6629f74844f1e39a"), p["UPDATE_PARAMETER_CANDIDATE_REGISTRY_PG_SQL"])
    _add("learning:write:cfde748c8a5141ac", "INSERT_PARAMETER_CANDIDATE_EVENT_PG_SQL",
         _d1("learning:write:cfde748c8a5141ac"), p["INSERT_PARAMETER_CANDIDATE_EVENT_PG_SQL"])
    _add("learning:write:92717578a0d3ed61", "RECORD_PARAMETER_CANDIDATE_VALIDATION_RUNNING_PG_SQL",
         _d1("learning:write:92717578a0d3ed61"), p["RECORD_PARAMETER_CANDIDATE_VALIDATION_RUNNING_PG_SQL"])

    # --- 3. ml-controller/services/_predictions_schema.py (2) ---
    _add("learning:write:0b701b75fef01f1b", "INSERT_PREDICTIONS_PG_SQL",
         ps["INSERT_PREDICTIONS_SQL"], ps["INSERT_PREDICTIONS_PG_SQL"])
    _add("learning:write:9a270716a1b85271", "UPDATE_VERIFY_PG_SQL",
         ps["UPDATE_VERIFY_SQL"], ps["UPDATE_VERIFY_PG_SQL"])

    # --- 4. ml-controller/services/expected_return_serving_forward_guard.py (3 + 1 extra) ---
    p = py_exports["ml-controller/services/expected_return_serving_forward_guard.py"]
    _add("learning:read:a0a7ed0adf7c62ed", "LOAD_PREVIOUS_FORWARD_GUARD_STATE_PG_SQL",
         _d1("learning:read:a0a7ed0adf7c62ed"), p["LOAD_PREVIOUS_FORWARD_GUARD_STATE_PG_SQL"])
    _add("learning:write:adb2b2373504af8b", "UPSERT_SERVING_FORWARD_EVALUATION_PG_SQL",
         _d1("learning:write:adb2b2373504af8b"), p["UPSERT_SERVING_FORWARD_EVALUATION_PG_SQL"])
    _add("learning:write:ca2f7728b0439355", "UPSERT_FORWARD_GUARD_STATE_PG_SQL",
         _d1("learning:write:ca2f7728b0439355"), p["UPSERT_FORWARD_GUARD_STATE_PG_SQL"])
    out["extra:learning:read:forward_guard_load_serving_rows"] = B4DualSql(
        statement_key="extra:learning:read:forward_guard_load_serving_rows",
        domain="learning",
        file="ml-controller/services/expected_return_serving_forward_guard.py",
        function="load_serving_forward_rows",
        symbol="LOAD_SERVING_FORWARD_ROWS_PG_SQL",
        direction="read",
        d1_sql=_extract_forward_guard_d1_sql(repo_root),
        pg_sql=p["LOAD_SERVING_FORWARD_ROWS_PG_SQL"],
        dynamic=True,
    )

    # --- 5. ml-controller/services/learning_write_outbox.py (15) ---
    p = py_exports["ml-controller/services/learning_write_outbox.py"]
    _add("learning:write:2c60d3c9cccf9c41", "INSERT_PREDICTION_EXPLICIT_TIMESTAMP_PG_SQL",
         p["INSERT_PREDICTION_EXPLICIT_TIMESTAMP_SQL"], p["INSERT_PREDICTION_EXPLICIT_TIMESTAMP_PG_SQL"])
    _add("learning:write:d9b8a3179ca3e521", "REPLAY_COLD_VIEWS_INSERT_PG_SQL",
         _d1("learning:write:d9b8a3179ca3e521"), p["REPLAY_COLD_VIEWS_INSERT_PG_SQL"])
    _add("learning:read:fadb0e7c68d35fb7", "REPLAY_COLD_VIEWS_READBACK_PG_SQL",
         _d1("learning:read:fadb0e7c68d35fb7"), p["REPLAY_COLD_VIEWS_READBACK_PG_SQL"])
    cold_cols = (
        "snapshot_id,payload_checksum,object_key,payload_bytes,original_part_count,"
        "view_kind,view_checksum,view_part_count,verified_at,retain_until"
    )
    _add("learning:write:3b600f93816cdde3", "REPLAY_COLD_OBJECTS_INSERT_PG_SQL",
         _d1("learning:write:3b600f93816cdde3").replace("{cold_cols}", cold_cols).replace(
             "{EXPR}", ",".join("?" for _ in range(10))
         ),
         p["REPLAY_COLD_OBJECTS_INSERT_PG_SQL"])
    _add("learning:read:09a6008c05391370", "REPLAY_COLD_OBJECTS_READBACK_PG_SQL",
         _d1("learning:read:09a6008c05391370"), p["REPLAY_COLD_OBJECTS_READBACK_PG_SQL"])
    _add("learning:write:c319916b586b92a9", "REPLAY_FROZEN_MANIFEST_INSERT_PG_SQL",
         _d1("learning:write:c319916b586b92a9"), p["REPLAY_FROZEN_MANIFEST_INSERT_PG_SQL"])
    _add("learning:read:dca5f6f0b6002ffe", "REPLAY_FROZEN_MANIFEST_READBACK_PG_SQL",
         _d1("learning:read:dca5f6f0b6002ffe"), p["REPLAY_FROZEN_MANIFEST_READBACK_PG_SQL"])
    _add("learning:write:114a6ee0a663176e", "REPLAY_DAILY_JOURNAL_INSERT_PG_SQL",
         _d1("learning:write:114a6ee0a663176e"), p["REPLAY_DAILY_JOURNAL_INSERT_PG_SQL"])
    _add("learning:read:c2473b2d4f148ced", "REPLAY_DAILY_JOURNAL_READBACK_PG_SQL",
         _d1("learning:read:c2473b2d4f148ced"), p["REPLAY_DAILY_JOURNAL_READBACK_PG_SQL"])
    _add("paper:read:2c29710a6799d6f1", "RESOLVE_PAPER_PREDICTIONS_AUTHORITY_PG_SQL",
         _d1("paper:read:2c29710a6799d6f1"), p["RESOLVE_PAPER_PREDICTIONS_AUTHORITY_PG_SQL"])
    _add("learning:read:fb5b75f908fb759a", "REPLAY_PREDICTIONS_READ_EXISTING_PG_SQL",
         _d1_py_cols("learning:read:fb5b75f908fb759a"), p["REPLAY_PREDICTIONS_READ_EXISTING_PG_SQL"])
    _add("learning:read:ac1bc8518d7fa735", "REPLAY_PREDICTIONS_EXISTING_STOCK_IDS_PG_SQL",
         _d1_py_cols("learning:read:ac1bc8518d7fa735"), p["REPLAY_PREDICTIONS_EXISTING_STOCK_IDS_PG_SQL"])
    _add("learning:write:c00386784ef9343b", "build_replay_predictions_delete_stale_pg_sql(2)",
         _d1_py_cols("learning:write:c00386784ef9343b", {"placeholders": "?,?"}),
         p["build_replay_predictions_delete_stale_pg_sql"](2))
    _add("learning:write:8984244722d023fd", "REPLAY_PREDICTIONS_DELETE_TARGET_PG_SQL",
         _d1_py_cols("learning:write:8984244722d023fd"), p["REPLAY_PREDICTIONS_DELETE_TARGET_PG_SQL"])
    _add("learning:read:bb7f6e6bfd1b7ce4", "REPLAY_PREDICTIONS_READBACK_PG_SQL",
         _d1_py_cols("learning:read:bb7f6e6bfd1b7ce4"), p["REPLAY_PREDICTIONS_READBACK_PG_SQL"])

    # --- 6. ml-controller/services/oof_hot_archive.py (9) ---
    p = py_exports["ml-controller/services/oof_hot_archive.py"]
    _add("learning:read:98f23fcba26275cf", "OOF_ARCHIVE_PREFLIGHT_COHORT_PG_SQL",
         _d1("learning:read:98f23fcba26275cf"), p["OOF_ARCHIVE_PREFLIGHT_COHORT_PG_SQL"])
    _add("learning:read:4561ba21b0834a9a", "OOF_ARCHIVE_PREFLIGHT_ARTIFACTS_PG_SQL",
         _d1("learning:read:4561ba21b0834a9a"), p["OOF_ARCHIVE_PREFLIGHT_ARTIFACTS_PG_SQL"])
    _add("ops:read:00584fe1eadf70af", "OOF_ARCHIVE_PREFLIGHT_HARD_REFS_PG_SQL",
         _d1("ops:read:00584fe1eadf70af"), p["OOF_ARCHIVE_PREFLIGHT_HARD_REFS_PG_SQL"])
    _add("learning:read:02b840f77902c533", "build_oof_archive_read_pg_sql('active8_oof_predictions')",
         _d1("learning:read:02b840f77902c533").replace("{table}", "active8_oof_predictions"),
         p["build_oof_archive_read_pg_sql"]("active8_oof_predictions"))
    _add("learning:read:2a4404e91613bd40", "OOF_ARCHIVE_ELIGIBILITY_DATES_PG_SQL",
         _d1("learning:read:2a4404e91613bd40"), p["OOF_ARCHIVE_ELIGIBILITY_DATES_PG_SQL"])
    _add("learning:write:05db0498e9d45c2c", "OOF_ARCHIVE_ELIGIBILITY_UPSERT_PG_SQL",
         _d1("learning:write:05db0498e9d45c2c"), p["OOF_ARCHIVE_ELIGIBILITY_UPSERT_PG_SQL"])
    _add("learning:write:7d569d7c2b4ec111", "OOF_ARCHIVE_LEDGER_UPSERT_PG_SQL",
         _d1("learning:write:7d569d7c2b4ec111"), p["OOF_ARCHIVE_LEDGER_UPSERT_PG_SQL"])
    _add("learning:write:4906d917fd6402ef", "build_oof_hot_delete_pg_sql('active8_oof_predictions')",
         _d1("learning:write:4906d917fd6402ef").replace("{table}", "active8_oof_predictions"),
         p["build_oof_hot_delete_pg_sql"]("active8_oof_predictions"))
    _add("learning:read:9bed4ab3f8989c23", "build_oof_hot_remaining_count_pg_sql('active8_oof_predictions')",
         _d1("learning:read:9bed4ab3f8989c23").replace("{table}", "active8_oof_predictions"),
         p["build_oof_hot_remaining_count_pg_sql"]("active8_oof_predictions"))

    # --- 7. ml-controller/services/paired_native_carry.py (2) ---
    p = py_exports["ml-controller/services/paired_native_carry.py"]
    _add("learning:read:6817dadb0a31c357", "PAIRED_NATIVE_CARRY_LATEST_JOURNAL_PG_SQL",
         _d1("learning:read:6817dadb0a31c357"), p["PAIRED_NATIVE_CARRY_LATEST_JOURNAL_PG_SQL"])
    _add("learning:read:4b3c8b608a7df979", "PAIRED_NATIVE_CARRY_EXECUTION_PAIR_EXISTS_PG_SQL",
         _d1("learning:read:4b3c8b608a7df979"), p["PAIRED_NATIVE_CARRY_EXECUTION_PAIR_EXISTS_PG_SQL"])

    # --- 8. ml-controller/services/paired_nav_candidate_collection.py (1) ---
    p = py_exports["ml-controller/services/paired_nav_candidate_collection.py"]
    _add("learning:read:dd01cb9b7229b5ef", "PAIRED_NAV_CANDIDATE_EXISTING_MANIFEST_PG_SQL",
         _d1("learning:read:dd01cb9b7229b5ef"), p["PAIRED_NAV_CANDIDATE_EXISTING_MANIFEST_PG_SQL"])

    # --- 9. ml-controller/services/paired_nav_opb_daily.py (1) ---
    p = py_exports["ml-controller/services/paired_nav_opb_daily.py"]
    _add("learning:read:90313f4d222788d1", "PAIRED_NAV_OPB_REGISTRY_BY_ARTIFACT_PG_SQL",
         _d1("learning:read:90313f4d222788d1"), p["PAIRED_NAV_OPB_REGISTRY_BY_ARTIFACT_PG_SQL"])

    # --- 10. ml-controller/services/paired_nav_review_store.py (6; 4 PRAGMA/trigger in B4_RUNTIME_DDL_AND_PRAGMA_KEYS) ---
    p = py_exports["ml-controller/services/paired_nav_review_store.py"]
    rec_tbl, part_tbl = p["RECORDS"], p["PARTS"]
    _add("learning:read:eed4f3833c2bf1ba", "PAIRED_NAV_REVIEW_HEADER_PG_SQL",
         _d1("learning:read:eed4f3833c2bf1ba").replace("{RECORDS}", rec_tbl), p["PAIRED_NAV_REVIEW_HEADER_PG_SQL"])
    _add("learning:read:22f6f33f61fd04cd", "PAIRED_NAV_REVIEW_PARTS_PG_SQL",
         _d1("learning:read:22f6f33f61fd04cd").replace("{PARTS}", part_tbl), p["PAIRED_NAV_REVIEW_PARTS_PG_SQL"])
    _add("learning:write:ba44b295a5194620", "PAIRED_NAV_REVIEW_INSERT_RECORD_PG_SQL",
         _d1("learning:write:ba44b295a5194620").replace("{RECORDS}", rec_tbl), p["PAIRED_NAV_REVIEW_INSERT_RECORD_PG_SQL"])
    _add("learning:write:7af07c14389952d5", "PAIRED_NAV_REVIEW_INSERT_PART_PG_SQL",
         _d1("learning:write:7af07c14389952d5").replace("{PARTS}", part_tbl), p["PAIRED_NAV_REVIEW_INSERT_PART_PG_SQL"])
    _add("learning:read:358d44052dd920f2", "PAIRED_NAV_REVIEW_EXISTING_RESERVATIONS_PG_SQL",
         _d1("learning:read:358d44052dd920f2").replace("{RECORDS}", rec_tbl), p["PAIRED_NAV_REVIEW_EXISTING_RESERVATIONS_PG_SQL"])
    _add("learning:read:3b77755cc212e3ed", "PAIRED_NAV_REVIEW_USAGE_PG_SQL",
         _d1("learning:read:3b77755cc212e3ed").replace("{RECORDS}", rec_tbl), p["PAIRED_NAV_REVIEW_USAGE_PG_SQL"])

    # --- 11. ml-controller/services/r33_monthly_lifecycle.py (2) ---
    p = py_exports["ml-controller/services/r33_monthly_lifecycle.py"]
    sel_tbl = p["SELECTION_TABLE"]
    _add("learning:write:586ea636b45d2074", "R33_SELECTION_EVIDENCE_INSERT_PG_SQL",
         _d1("learning:write:586ea636b45d2074").replace("{SELECTION_TABLE}", sel_tbl), p["R33_SELECTION_EVIDENCE_INSERT_PG_SQL"])
    _add("learning:read:7727e7dd1875b305", "R33_SELECTION_EVIDENCE_READBACK_PG_SQL",
         _d1("learning:read:7727e7dd1875b305").replace("{SELECTION_TABLE}", sel_tbl), p["R33_SELECTION_EVIDENCE_READBACK_PG_SQL"])

    # --- 12. ml-controller/services/retention_history.py (6) ---
    p = py_exports["ml-controller/services/retention_history.py"]
    _add("ops:read:9573fcad30794817", "build_archived_predictions_manifests_pg_sql('coverage')",
         _d1("ops:read:9573fcad30794817").replace("{coverage}", "coverage"),
         p["build_archived_predictions_manifests_pg_sql"]("coverage"))
    _add("learning:read:fbe05875d9e7f1f9", "ARCHIVED_PREDICTIONS_HOT_IDS_PG_SQL",
         _d1("learning:read:fbe05875d9e7f1f9"), p["ARCHIVED_PREDICTIONS_HOT_IDS_PG_SQL"])
    _add("system_meta:read:5af817781b95d7be", "LEARNING_RETENTION_RELEASE_TABLE_EXISTS_PG_SQL",
         _d1("system_meta:read:5af817781b95d7be"), p["LEARNING_RETENTION_RELEASE_TABLE_EXISTS_PG_SQL"])
    _add("learning:read:87e4d3a288f5ac1d", "LEARNING_RETENTION_RELEASE_OK_PG_SQL",
         _d1("learning:read:87e4d3a288f5ac1d"), p["LEARNING_RETENTION_RELEASE_OK_PG_SQL"])
    _add("system_meta:read:6e5e6fde85b041c6", "build_source_release_table_exists_pg_sql('learning')",
         _d1("system_meta:read:6e5e6fde85b041c6"), p["build_source_release_table_exists_pg_sql"]("learning"))
    _add("multi_domain:read:9855e10d00e67e4d", "build_source_release_lookup_pg_sql('learning')",
         _d1("multi_domain:read:9855e10d00e67e4d").replace("{table}", "learning_retention_releases_v1"),
         p["build_source_release_lookup_pg_sql"]("learning"))

    # --- 13. ml-controller/services/retention_learning_history.py (4) ---
    p = py_exports["ml-controller/services/retention_learning_history.py"]
    _add("learning:read:8032b436c6db2a32", "build_retention_learning_hot_keys_pg_sql('s12_replay_trade_outcomes', ('id',))",
         _d1("learning:read:8032b436c6db2a32")
         .replace("{EXPR}", "t.id")
         .replace("{dataset}", "s12_replay_trade_outcomes")
         .replace("{join}", "t.id IS json_extract(j.value,'$.id')"),
         p["build_retention_learning_hot_keys_pg_sql"]("s12_replay_trade_outcomes", ("id",)))
    _add("ops:read:324577e7ceefd1ce", "ARCHIVED_LEARNING_MANIFESTS_PG_SQL",
         _d1("ops:read:324577e7ceefd1ce"), p["ARCHIVED_LEARNING_MANIFESTS_PG_SQL"])
    _add("system_meta:read:78f4b34c008977cc", "LEARNING_RETENTION_RECEIPT_TABLE_EXISTS_PG_SQL",
         _d1("system_meta:read:78f4b34c008977cc"), p["LEARNING_RETENTION_RECEIPT_TABLE_EXISTS_PG_SQL"])
    _add("learning:read:cafc5b1059395d67", "LEARNING_RETENTION_RECEIPT_PRESENT_PG_SQL",
         _d1("learning:read:cafc5b1059395d67").replace("{table}", "learning_retention_releases_v1"),
         p["LEARNING_RETENTION_RECEIPT_PRESENT_PG_SQL"])

    # --- 14. ml-controller/services/retention_prediction_projection.py (0 here: 1 in PRAGMA/DDL + 2 local SQLite exempt) ---

    # --- 15. ml-controller/services/strategy_nav_accounting_scope.py (1) ---
    p = py_exports["ml-controller/services/strategy_nav_accounting_scope.py"]
    _add("learning:read:853b23933dd3b1f7", "STRATEGY_NAV_ACCOUNTING_MANIFEST_PG_SQL",
         _d1("learning:read:853b23933dd3b1f7"), p["STRATEGY_NAV_ACCOUNTING_MANIFEST_PG_SQL"])

    # --- 16. worker/src/lib/expectedReturnCandidateEvidence.ts (1) ---
    t = ts_str["worker/src/lib/expectedReturnCandidateEvidence.ts"]
    _add("learning:read:a0e2e9da715215d6", "LATEST_EXPECTED_RETURN_CANDIDATE_PG_SQL",
         _d1("learning:read:a0e2e9da715215d6"), t["LATEST_EXPECTED_RETURN_CANDIDATE_PG_SQL"])

    # --- 17. worker/src/lib/gaProductionShadow.ts (12) ---
    t = ts_str["worker/src/lib/gaProductionShadow.ts"]
    _add("learning:write:6829dda4b912aebe", "ENROLL_GA_PRODUCTION_SHADOW_CANDIDATE_PG_SQL",
         _d1("learning:write:6829dda4b912aebe"), t["ENROLL_GA_PRODUCTION_SHADOW_CANDIDATE_PG_SQL"])
    _add("learning:read:08262eebc2886324", "READBACK_ENROLLED_GA_SHADOW_CANDIDATE_PG_SQL",
         _d1("learning:read:08262eebc2886324"), t["READBACK_ENROLLED_GA_SHADOW_CANDIDATE_PG_SQL"])
    _add("learning:read:f9a11b679592e459", "LOAD_ACTIVE_GA_SHADOW_CANDIDATE_PG_SQL",
         _d1("learning:read:f9a11b679592e459"), t["LOAD_ACTIVE_GA_SHADOW_CANDIDATE_PG_SQL"])
    _add("learning:read:df57272b3006ca98", "COUNT_GA_SHADOW_EVIDENCE_DATES_PG_SQL",
         _d1("learning:read:df57272b3006ca98"), t["COUNT_GA_SHADOW_EVIDENCE_DATES_PG_SQL"])
    _add("learning:read:73204453f7266912", "LOAD_LATEST_GA_SHADOW_EVIDENCE_PG_SQL",
         _d1("learning:read:73204453f7266912"), t["LOAD_LATEST_GA_SHADOW_EVIDENCE_PG_SQL"])
    _add("learning:read:359284d55bf14793", "LOAD_GA_REGISTRY_BY_RUN_ID_PG_SQL",
         _d1("learning:read:359284d55bf14793"), t["LOAD_GA_REGISTRY_BY_RUN_ID_PG_SQL"])
    _add("learning:read:4c10538c5249df2a", "LOAD_LATEST_GA_REGISTRY_PG_SQL",
         _d1("learning:read:4c10538c5249df2a"), t["LOAD_LATEST_GA_REGISTRY_PG_SQL"])
    _add("learning:read:fc711c80757a11fd", "LOAD_QUEUED_GA_SHADOW_CANDIDATE_PG_SQL",
         _d1("learning:read:fc711c80757a11fd"), t["LOAD_QUEUED_GA_SHADOW_CANDIDATE_PG_SQL"])
    _add("learning:write:9e3d666c5448b786", "ROTATE_GA_SHADOW_MARK_PROMOTION_READY_PG_SQL",
         _d1("learning:write:9e3d666c5448b786"), t["ROTATE_GA_SHADOW_MARK_PROMOTION_READY_PG_SQL"])
    _add("learning:write:d08cf5fb96179e79", "ROTATE_GA_SHADOW_ACTIVATE_QUEUED_PG_SQL",
         _d1("learning:write:d08cf5fb96179e79"), t["ROTATE_GA_SHADOW_ACTIVATE_QUEUED_PG_SQL"])
    _add("learning:write:16ca7a2173902bab", "ROTATE_GA_SHADOW_RETIRE_OTHER_QUEUED_PG_SQL",
         _d1("learning:write:16ca7a2173902bab"), t["ROTATE_GA_SHADOW_RETIRE_OTHER_QUEUED_PG_SQL"])
    _add("learning:write:2f2022a1d41c158c", "MARK_GA_REGISTRY_PROD_ACTIVE_PG_SQL",
         _d1("learning:write:2f2022a1d41c158c"), t["MARK_GA_REGISTRY_PROD_ACTIVE_PG_SQL"])

    # --- 18. worker/src/lib/historicalSelectionEvidenceRecoveryPreflight.ts (1) ---
    t = ts_str["worker/src/lib/historicalSelectionEvidenceRecoveryPreflight.ts"]
    _add("learning:read:e17ad68d524045ed", "AUDIT_HISTORICAL_SELECTION_EVIDENCE_RECOVERY_PREFLIGHT_PG_SQL",
         _d1("learning:read:e17ad68d524045ed").replace("${PREFLIGHT_SUMMARY_USABLE}", ts_frag["preflight_summary_usable"]),
         t["AUDIT_HISTORICAL_SELECTION_EVIDENCE_RECOVERY_PREFLIGHT_PG_SQL"])

    # --- 19. worker/src/lib/pairedNavSnapshotRead.ts (3) ---
    t = ts_str["worker/src/lib/pairedNavSnapshotRead.ts"]
    _add("system_meta:read:8279670972ead405", "PAIRED_NAV_COLD_OBJECTS_TABLE_EXISTS_PG_SQL",
         _d1("system_meta:read:8279670972ead405"), t["PAIRED_NAV_COLD_OBJECTS_TABLE_EXISTS_PG_SQL"])
    _add("learning:read:a1a0ad4ac4a47f9a", "READ_PAIRED_NAV_COLD_OBJECT_PG_SQL",
         _d1("learning:read:a1a0ad4ac4a47f9a"), t["READ_PAIRED_NAV_COLD_OBJECT_PG_SQL"])
    _add("learning:read:ab9980da5ea258e5", "buildReadPairedNavSnapshotPartsPgSql('paired_nav_cold_views_v1')",
         _d1("learning:read:ab9980da5ea258e5").replace("${table}", "paired_nav_cold_views_v1"),
         ts_bld["pairedNavSnapshotRead.parts.cold_views"])

    # --- 20. worker/src/lib/pitResidualShadow.ts (2) ---
    t = ts_str["worker/src/lib/pitResidualShadow.ts"]
    _add("learning:read:6e8881edffe8f359", "LOAD_LATEST_PIT_RESIDUAL_SHADOW_DATE_PG_SQL",
         _d1("learning:read:6e8881edffe8f359"), t["LOAD_LATEST_PIT_RESIDUAL_SHADOW_DATE_PG_SQL"])
    _add("learning:read:a385f3823ea4eb74", "buildLoadPitResidualShadowRowsPgSql(2)",
         _d1("learning:read:a385f3823ea4eb74").replace("${placeholders}", "?,?"),
         ts_bld["pitResidualShadow.rows.2"])

    # --- 21. worker/src/lib/priceHorizonProjection.ts (30) ---
    t = ts_str["worker/src/lib/priceHorizonProjection.ts"]
    _add("ops:read:cbadb16ddedd04d3", "LOAD_PENDING_REBASE_REPAIR_LEDGERS_PG_SQL",
         _d1("ops:read:cbadb16ddedd04d3"), t["LOAD_PENDING_REBASE_REPAIR_LEDGERS_PG_SQL"])
    _add("ops:write:b152d5e8ad18e4f6", "MARK_COMPLETED_REBASE_REPAIR_LEDGER_PG_SQL",
         _d1("ops:write:b152d5e8ad18e4f6"), t["MARK_COMPLETED_REBASE_REPAIR_LEDGER_PG_SQL"])
    _add("market:read:61369e8ecd55ecb2", "LOAD_COMPLETE_MARKET_BREADTH_DATES_PG_SQL",
         _d1("market:read:61369e8ecd55ecb2"), t["LOAD_COMPLETE_MARKET_BREADTH_DATES_PG_SQL"])
    _add("market:read:306e786949780e75", "LOAD_MARKET_BREADTH_PRICE_PAIRS_PG_SQL",
         _d1("market:read:306e786949780e75"), t["LOAD_MARKET_BREADTH_PRICE_PAIRS_PG_SQL"])
    _add("market:write:207256302dc8d05d", "UPSERT_MARKET_BREADTH_PG_SQL",
         _d1("market:write:207256302dc8d05d"), t["UPSERT_MARKET_BREADTH_PG_SQL"])
    _add("ops:read:e77f67dd087b5aac", "buildLoadProjectionStatusesPgSql(2)",
         _d1("ops:read:e77f67dd087b5aac").replace("${placeholders}", "?,?"),
         ts_bld["priceHorizonProjection.statuses.2"])
    _add("market:read:1828f1d09ad7a70f", "LOAD_CANONICAL_PRICE_ROWS_PG_SQL",
         _d1("market:read:1828f1d09ad7a70f"), t["LOAD_CANONICAL_PRICE_ROWS_PG_SQL"])
    _add("learning:read:532cd61dbeb5cf14", "LOAD_CANDIDATE_SIGNAL_DATES_PRIMARY_PG_SQL",
         _d1("learning:read:532cd61dbeb5cf14"), t["LOAD_CANDIDATE_SIGNAL_DATES_PRIMARY_PG_SQL"])
    _add("learning:read:6833961d350b5055", "LOAD_CANDIDATE_SIGNAL_DATES_RETAINED_PG_SQL",
         _d1("learning:read:6833961d350b5055"), t["LOAD_CANDIDATE_SIGNAL_DATES_RETAINED_PG_SQL"])
    _add("learning:read:4672b1f19ed52a10", "LOAD_CANDIDATE_REFERENCE_COVERAGE_PG_SQL",
         _d1("learning:read:4672b1f19ed52a10"), t["LOAD_CANDIDATE_REFERENCE_COVERAGE_PG_SQL"])
    _add("learning:read:95965a86bd82fe41", "LOAD_CANDIDATE_STOCK_IDS_PG_SQL",
         _d1("learning:read:95965a86bd82fe41"), t["LOAD_CANDIDATE_STOCK_IDS_PG_SQL"])
    _add("learning:read:7552592bbd86c5a7", "LOAD_EXISTING_PRICE_HORIZON_LABELS_V1_STOCK_IDS_PG_SQL",
         _d1("learning:read:7552592bbd86c5a7"), t["LOAD_EXISTING_PRICE_HORIZON_LABELS_V1_STOCK_IDS_PG_SQL"])
    _add("learning:read:1e28f91bb094a85e", "LOAD_EXISTING_PRICE_HORIZON_LABELS_V2_STOCK_IDS_PG_SQL",
         _d1("learning:read:1e28f91bb094a85e"), t["LOAD_EXISTING_PRICE_HORIZON_LABELS_V2_STOCK_IDS_PG_SQL"])
    _add("learning:write:590b4abeb868cc51", "buildUpsertPriceHorizonLabelsV1PgSql(1)",
         _d1("learning:write:590b4abeb868cc51").replace("${values}", "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
         ts_bld["priceHorizonProjection.upsert_v1.1"])
    _add("learning:write:2d33361a33d990c0", "buildUpsertPriceHorizonRejectionsV1PgSql(1)",
         _d1("learning:write:2d33361a33d990c0").replace("${values}", "(?, ?, ?, ?, ?, ?, ?)"),
         ts_bld["priceHorizonProjection.upsert_rej_v1.1"])
    _add("learning:write:9a19e283fa6d22eb", "buildDeleteResolvedRejectionsV1PgSql(2)",
         _d1("learning:write:9a19e283fa6d22eb").replace("${placeholders}", "?,?"),
         ts_bld["priceHorizonProjection.del_res_rej_v1.2"])
    _add("learning:write:25702e8f9a16046e", "buildDeleteRejectedLabelsV1PgSql(2)",
         _d1("learning:write:25702e8f9a16046e").replace("${placeholders}", "?,?"),
         ts_bld["priceHorizonProjection.del_rej_lbl_v1.2"])
    _add("market:read:32e20d3daa93a7e4", "buildPriceHorizonSessionsPgSql(4)",
         ts_bld["priceHorizonProjection.sessions_d1.4"],
         ts_bld["priceHorizonProjection.sessions_pg.4"])
    _add("ops:write:495922dea3fba4ea", "SUPERSEDE_STALE_PRICE_HORIZON_RUNS_PG_SQL",
         _d1("ops:write:495922dea3fba4ea"), t["SUPERSEDE_STALE_PRICE_HORIZON_RUNS_PG_SQL"])
    _add("ops:write:da5829b9457f7a85", "INSERT_PRICE_HORIZON_PROJECTION_RUN_PG_SQL",
         _d1("ops:write:da5829b9457f7a85"), t["INSERT_PRICE_HORIZON_PROJECTION_RUN_PG_SQL"])
    _add("market:write:00deeeddae13a63c", "UPSERT_MARKET_TRADING_SESSION_PG_SQL",
         _d1("market:write:00deeeddae13a63c"), t["UPSERT_MARKET_TRADING_SESSION_PG_SQL"])
    _add("ops:write:8f4682664d994ee7", "UPSERT_PRICE_HORIZON_PROJECTION_STATUS_V1_PG_SQL",
         _d1("ops:write:8f4682664d994ee7"), t["UPSERT_PRICE_HORIZON_PROJECTION_STATUS_V1_PG_SQL"])
    _add("ops:write:8977edec42e46021", "COMPLETE_PRICE_HORIZON_PROJECTION_RUN_PG_SQL",
         _d1("ops:write:8977edec42e46021"), t["COMPLETE_PRICE_HORIZON_PROJECTION_RUN_PG_SQL"])
    _add("ops:write:318d33a47b10946c", "FAIL_PRICE_HORIZON_PROJECTION_RUN_PG_SQL",
         _d1("ops:write:318d33a47b10946c"), t["FAIL_PRICE_HORIZON_PROJECTION_RUN_PG_SQL"])
    _add("learning:write:fdd34bd2171d5e34", "buildUpsertMultiHorizonLabelsV2PgSql(1)",
         _d1("learning:write:fdd34bd2171d5e34").replace("${values}", "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"),
         ts_bld["priceHorizonProjection.upsert_v2.1"])
    _add("learning:write:bfb9a59904fae37a", "buildUpsertMultiHorizonRejectionsV2PgSql(1)",
         _d1("learning:write:bfb9a59904fae37a").replace("${values}", "(?, ?, ?, ?, ?, ?, ?, ?)"),
         ts_bld["priceHorizonProjection.upsert_rej_v2.1"])
    _add("learning:write:85bd165f2fee80a6", "buildDeleteResolvedMultiHorizonRejectionsV2PgSql(2)",
         _d1("learning:write:85bd165f2fee80a6").replace("${ids.map(() => '?').join(',')}", "?,?"),
         ts_bld["priceHorizonProjection.del_res_rej_v2.2"])
    _add("learning:write:0063ae18e2cc6e44", "DELETE_REJECTED_MULTI_HORIZON_LABEL_V2_PG_SQL",
         _d1("learning:write:0063ae18e2cc6e44"), t["DELETE_REJECTED_MULTI_HORIZON_LABEL_V2_PG_SQL"])
    _add("ops:read:50a4dd2e95348c8a", "LOAD_MULTI_HORIZON_PROJECTION_STATUS_V2_PG_SQL",
         _d1("ops:read:50a4dd2e95348c8a"), t["LOAD_MULTI_HORIZON_PROJECTION_STATUS_V2_PG_SQL"])
    _add("ops:write:07329832d5224c40", "UPSERT_MULTI_HORIZON_PROJECTION_STATUS_V2_PG_SQL",
         _d1("ops:write:07329832d5224c40"), t["UPSERT_MULTI_HORIZON_PROJECTION_STATUS_V2_PG_SQL"])

    # --- 22. worker/src/lib/retentionS12ReplayRelease.ts (5) ---
    t = ts_str["worker/src/lib/retentionS12ReplayRelease.ts"]
    _add("learning:read:b24ac25b0afdd98d", "ASSERT_SAVED_REPLAY_RELEASE_PG_SQL",
         _d1("learning:read:b24ac25b0afdd98d"), t["ASSERT_SAVED_REPLAY_RELEASE_PG_SQL"])
    _add("learning:write:93491fec33c39eb1", "INSERT_S12_REPLAY_COLD_BATCH_PG_SQL",
         _d1("learning:write:93491fec33c39eb1"), t["INSERT_S12_REPLAY_COLD_BATCH_PG_SQL"])
    _add("learning:write:fe7125a87a6de618", "INSERT_S12_REPLAY_COLD_IDENTITIES_PG_SQL",
         _d1("learning:write:fe7125a87a6de618"), t["INSERT_S12_REPLAY_COLD_IDENTITIES_PG_SQL"])
    _add("learning:write:929ff26124eb6ff3", "INSERT_S12_REPLAY_COLD_REWARDS_PG_SQL",
         _d1("learning:write:929ff26124eb6ff3"), t["INSERT_S12_REPLAY_COLD_REWARDS_PG_SQL"])
    _add("learning:read:7482cbbb7f708d37", "ACKNOWLEDGE_ARCHIVED_REPLAY_RETRY_PG_SQL",
         _d1("learning:read:7482cbbb7f708d37"), t["ACKNOWLEDGE_ARCHIVED_REPLAY_RETRY_PG_SQL"])

    # --- 23. worker/src/lib/rfsSparseClock.ts (4) ---
    t = ts_str["worker/src/lib/rfsSparseClock.ts"]
    rfs_src = (repo_root / "worker/src/lib/rfsSparseClock.ts").read_text(encoding="utf-8-sig")
    rfs_cohort_d1 = _extract_ts_const_strings(rfs_src)["cohort"]
    _add("learning:read:d2b5b32f490dea94", "RFS_SPARSE_LATEST_COMPARISON_PG_SQL",
         _d1("learning:read:d2b5b32f490dea94"), t["RFS_SPARSE_LATEST_COMPARISON_PG_SQL"])
    _add("paper:read:afc858b10d326ff5", "RFS_SPARSE_PAPER_HEAD_PG_SQL",
         _d1("paper:read:afc858b10d326ff5"), t["RFS_SPARSE_PAPER_HEAD_PG_SQL"])
    _add("learning:read:83a3e636d3cc67e4", "RFS_SPARSE_TOTALS_PG_SQL",
         _d1("learning:read:83a3e636d3cc67e4").replace("${cohort}", rfs_cohort_d1),
         t["RFS_SPARSE_TOTALS_PG_SQL"])
    _add("learning:read:6bb5fca2c8ccd66e", "RFS_SPARSE_OUTCOMES_PG_SQL",
         _d1("learning:read:6bb5fca2c8ccd66e").replace("${cohort}", rfs_cohort_d1),
         t["RFS_SPARSE_OUTCOMES_PG_SQL"])

    # --- 24. worker/src/lib/runtimeTeacherEvidence.ts (1) ---
    _add("learning:read:f9bc47db6dbbc539", "buildLoadRuntimeTeacherEvidencePgSql(2, 2, true)",
         _d1("learning:read:f9bc47db6dbbc539")
         .replace("${idPlaceholders}", "?,?")
         .replace("${modelPlaceholders}", "?,?")
         .replace("${verifiedClause}", "AND p.verified_at IS NOT NULL"),
         ts_bld["runtimeTeacherEvidence.2_2_true"])

    # --- 25. worker/src/lib/s12ResearchStructureSnapshots.ts (4) ---
    t = ts_str["worker/src/lib/s12ResearchStructureSnapshots.ts"]
    _add("multi_domain:read:fa31f8b5f5c5cb79", "LOAD_S12_RESEARCH_COHORT_SYMBOLS_BY_DATE_PG_SQL",
         _d1("multi_domain:read:fa31f8b5f5c5cb79"), t["LOAD_S12_RESEARCH_COHORT_SYMBOLS_BY_DATE_PG_SQL"])
    _add("ops:read:aed8695f9b6f5291", "LOAD_S12_RESEARCH_CANONICAL_RUN_HEAD_PG_SQL",
         _d1("ops:read:aed8695f9b6f5291"), t["LOAD_S12_RESEARCH_CANONICAL_RUN_HEAD_PG_SQL"])
    _add("learning:read:980363b68ccfe925", "LOAD_S12_RESEARCH_COHORT_SYMBOLS_FOR_RUN_PG_SQL",
         _d1("learning:read:980363b68ccfe925"), t["LOAD_S12_RESEARCH_COHORT_SYMBOLS_FOR_RUN_PG_SQL"])
    _add("core:read:122879a9a759ad5d", "LOAD_S12_STOCK_MARKET_PG_SQL",
         _d1("core:read:122879a9a759ad5d"), t["LOAD_S12_STOCK_MARKET_PG_SQL"])

    # --- 26. worker/src/lib/selectionReferenceRepair.ts (18) ---
    t = ts_str["worker/src/lib/selectionReferenceRepair.ts"]
    _add("ops:read:ad10c13527f2b8ac", "REPAIR_HISTORICAL_SOURCE_PG_SQL",
         _d1("ops:read:ad10c13527f2b8ac"), t["REPAIR_HISTORICAL_SOURCE_PG_SQL"])
    _add("ops:read:82ed5741c9bf1ef2", "REPAIR_HISTORICAL_COVERAGE_PG_SQL",
         _d1("ops:read:82ed5741c9bf1ef2"), t["REPAIR_HISTORICAL_COVERAGE_PG_SQL"])
    _add("ops:read:c21859344f03cb93", "REPAIR_HISTORICAL_ARCHIVED_ITEMS_PG_SQL",
         _d1("ops:read:c21859344f03cb93"), t["REPAIR_HISTORICAL_ARCHIVED_ITEMS_PG_SQL"])
    _add("learning:read:3d0a172638ecbcad", "REPAIR_HISTORICAL_EXISTING_SNAPSHOTS_PG_SQL",
         _d1("learning:read:3d0a172638ecbcad"), t["REPAIR_HISTORICAL_EXISTING_SNAPSHOTS_PG_SQL"])
    _add("learning:write:ebe8cd24f9bdce02", "REPAIR_HISTORICAL_UPSERT_RUN_WRITING_PG_SQL",
         _d1("learning:write:ebe8cd24f9bdce02"), t["REPAIR_HISTORICAL_UPSERT_RUN_WRITING_PG_SQL"])
    _add("ops:read:600259756ee4ad5c", "REPAIR_HISTORICAL_FUNNEL_PAGE_PG_SQL",
         _d1("ops:read:600259756ee4ad5c"), t["REPAIR_HISTORICAL_FUNNEL_PAGE_PG_SQL"])
    _add("core:read:6b86a928735d8ed5", "buildRepairHistoricalStocksPgSql(2)",
         _d1("core:read:6b86a928735d8ed5").replace("${symbols.map(() => '?').join(',')}", "?,?"),
         ts_bld["selectionReferenceRepair.hist_stocks.2"])
    _add("learning:write:bc5ad16778812d06", "REPAIR_HISTORICAL_INSERT_SNAPSHOT_PG_SQL",
         _d1("learning:write:bc5ad16778812d06"), t["REPAIR_HISTORICAL_INSERT_SNAPSHOT_PG_SQL"])
    _add("learning:read:d77d9e5f11bbec3b", "REPAIR_HISTORICAL_FINAL_COUNT_PG_SQL",
         _d1("learning:read:d77d9e5f11bbec3b"), t["REPAIR_HISTORICAL_FINAL_COUNT_PG_SQL"])
    _add("learning:write:61cfde56d7e3853a", "REPAIR_HISTORICAL_MARK_RUN_READY_PG_SQL",
         _d1("learning:write:61cfde56d7e3853a"), t["REPAIR_HISTORICAL_MARK_RUN_READY_PG_SQL"])
    _add("learning:write:b99f9e4001dea6de", "REPAIR_HISTORICAL_MARK_RUN_FAILED_PG_SQL",
         _d1("learning:write:b99f9e4001dea6de"), t["REPAIR_HISTORICAL_MARK_RUN_FAILED_PG_SQL"])
    _add("learning:read:b862a650fe6d6ab8", "REPAIR_IDENTITY_SNAPSHOT_PAGE_PG_SQL",
         _d1("learning:read:b862a650fe6d6ab8"), t["REPAIR_IDENTITY_SNAPSHOT_PAGE_PG_SQL"])
    _add("core:read:d50c98e3b6514844", "buildRepairIdentityStocksPgSql(2)",
         _d1("core:read:d50c98e3b6514844").replace("${placeholders}", "?,?"),
         ts_bld["selectionReferenceRepair.id_stocks.2"])
    _add("learning:write:501c20e00da20b47", "REPAIR_IDENTITY_INSERT_RUN_PG_SQL",
         _d1("learning:write:501c20e00da20b47"), t["REPAIR_IDENTITY_INSERT_RUN_PG_SQL"])
    _add("learning:write:87448e3bcf5e2ec4", "REPAIR_IDENTITY_UPDATE_STOCK_ID_PG_SQL",
         _d1("learning:write:87448e3bcf5e2ec4"), t["REPAIR_IDENTITY_UPDATE_STOCK_ID_PG_SQL"])
    _add("learning:read:2b18898eada58444", "REPAIR_IDENTITY_COVERAGE_PG_SQL",
         _d1("learning:read:2b18898eada58444"), t["REPAIR_IDENTITY_COVERAGE_PG_SQL"])
    _add("learning:write:e315289268dad305", "REPAIR_IDENTITY_MARK_RUN_SUCCESS_PG_SQL",
         _d1("learning:write:e315289268dad305"), t["REPAIR_IDENTITY_MARK_RUN_SUCCESS_PG_SQL"])
    _add("learning:write:06c798eb7963563f", "REPAIR_IDENTITY_MARK_RUN_ERROR_PG_SQL",
         _d1("learning:write:06c798eb7963563f"), t["REPAIR_IDENTITY_MARK_RUN_ERROR_PG_SQL"])

    # --- 27. worker/src/lib/strategyAtomicNavLifecycle.ts (3) ---
    t = ts_str["worker/src/lib/strategyAtomicNavLifecycle.ts"]
    _add("learning:read:c8b9359673df7b49", "ATOMIC_NAV_CURRENT_FORMAL_POINTER_PG_SQL",
         _d1("learning:read:c8b9359673df7b49"), t["ATOMIC_NAV_CURRENT_FORMAL_POINTER_PG_SQL"])
    _add("learning:read:b49a65fef56cfdf9", "ATOMIC_NAV_ACTIVE_STRATEGY_SPECS_PG_SQL",
         _d1("learning:read:b49a65fef56cfdf9"), t["ATOMIC_NAV_ACTIVE_STRATEGY_SPECS_PG_SQL"])
    _add("learning:read:5294d06a3243f46b", "ATOMIC_NAV_ADOPTION_BY_CHECKSUM_PG_SQL",
         _d1("learning:read:5294d06a3243f46b"), t["ATOMIC_NAV_ADOPTION_BY_CHECKSUM_PG_SQL"])

    # --- 28. worker/src/lib/strategyEvidenceOwnerCalibration.ts (8 + 1 extra) ---
    t = ts_str["worker/src/lib/strategyEvidenceOwnerCalibration.ts"]
    _add("ops:read:e79bfd35a5be92e6", "CANONICAL_RUN_IDS_BEFORE_PG_SQL",
         _d1("ops:read:e79bfd35a5be92e6"), t["CANONICAL_RUN_IDS_BEFORE_PG_SQL"])
    _add("learning:read:8951045a03e318b3", "LOAD_OWNER_CALIBRATION_DATE_RETURNS_PG_SQL",
         _d1("learning:read:8951045a03e318b3").replace(
             "${FORMAL_MATRIX_COMPATIBILITY.sql}", ts_frag["formal_matrix_compat_d1"]
         ),
         t["LOAD_OWNER_CALIBRATION_DATE_RETURNS_PG_SQL"])
    _add("learning:write:01505456fc04b747", "INSERT_OWNER_CALIBRATION_RUN_PG_SQL",
         _d1("learning:write:01505456fc04b747"), t["INSERT_OWNER_CALIBRATION_RUN_PG_SQL"])
    _add("learning:write:14c49d2b22ff7193", "INSERT_OWNER_CALIBRATION_ARTIFACT_PG_SQL",
         _d1("learning:write:14c49d2b22ff7193"), t["INSERT_OWNER_CALIBRATION_ARTIFACT_PG_SQL"])
    _add("learning:write:7265821014bef65f", "UPSERT_OWNER_CALIBRATION_HEAD_PG_SQL",
         _d1("learning:write:7265821014bef65f"), t["UPSERT_OWNER_CALIBRATION_HEAD_PG_SQL"])
    _add("learning:read:ee427ac745caca14", "READBACK_OWNER_CALIBRATION_RUN_PG_SQL",
         _d1("learning:read:ee427ac745caca14"), t["READBACK_OWNER_CALIBRATION_RUN_PG_SQL"])
    _add("learning:read:f03d6b4192c0627f", "LOAD_PROMOTED_OWNER_CALIBRATION_RUNS_BEFORE_PG_SQL",
         _d1("learning:read:f03d6b4192c0627f"), t["LOAD_PROMOTED_OWNER_CALIBRATION_RUNS_BEFORE_PG_SQL"])
    _add("learning:read:6057aba0c1f72fbe", "LOAD_PROMOTED_OWNER_CALIBRATION_ARTIFACTS_PG_SQL",
         _d1("learning:read:6057aba0c1f72fbe"), t["LOAD_PROMOTED_OWNER_CALIBRATION_ARTIFACTS_PG_SQL"])
    out["extra:learning:read:owner_calibration_metric_rows"] = B4DualSql(
        statement_key="extra:learning:read:owner_calibration_metric_rows",
        domain="learning",
        file="worker/src/lib/strategyEvidenceOwnerCalibration.ts",
        function="refreshStrategyEvidenceOwnerCalibration",
        symbol="LOAD_OWNER_CALIBRATION_METRIC_ROWS_PG_SQL",
        direction="read",
        d1_sql=_extract_owner_cal_metric_query_d1_sql(repo_root, ts_data),
        pg_sql=t["LOAD_OWNER_CALIBRATION_METRIC_ROWS_PG_SQL"],
        dynamic=True,
    )

    # Assert 100% accounting of all 160 active inventory keys
    expected_parity_keys = (
        set(inv_entries.keys())
        - set(B4_LOCAL_SQLITE_EXEMPT_STATEMENTS.keys())
        - set(B4_RUNTIME_DDL_AND_PRAGMA_KEYS)
        - set(B4_PRE_MIGRATED_P0_KEYS)
    )
    actual_inv_keys = {k for k in out if not k.startswith("extra:")}
    missing = sorted(expected_parity_keys - actual_inv_keys)
    extra_unexpected = sorted(actual_inv_keys - expected_parity_keys)
    if missing or extra_unexpected:
        raise AssertionError(
            f"954-b4 catalog mismatch: missing={missing[:10]}, unexpected={extra_unexpected[:10]}"
        )
    return out


def load_b4_secondary_variants(repo_root: Path = REPO_ROOT) -> dict[str, B4DualSql]:
    """Secondary dynamic variants covering alternate tables, columns, domains, offsets, and batch sizes."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    inv_entries: dict[str, dict[str, Any]] = {}
    for rel in B4_ALL_FILES:
        file_map, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        inv_entries.update(file_map)

    py_exports = _load_py_all(repo_root)
    ts_data = _load_ts_exports(repo_root)
    ts_bld = ts_data["builders"]

    variants: dict[str, B4DualSql] = {}

    def _d1(stmt_key: str) -> str:
        return inv_entries[stmt_key]["raw_sql"].strip()

    # oof_hot_archive secondary tables (allocator_ev_oof_snapshots, l4_oof_predictions)
    oof = py_exports["ml-controller/services/oof_hot_archive.py"]
    for tbl in ("allocator_ev_oof_snapshots", "l4_oof_predictions"):
        variants[f"oof_hot_archive.read.{tbl}"] = B4DualSql(
            statement_key=f"oof_hot_archive.read.{tbl}",
            domain="learning",
            file="ml-controller/services/oof_hot_archive.py",
            function="_write_table_archive",
            symbol=f"build_oof_archive_read_pg_sql('{tbl}')",
            direction="read",
            d1_sql=_d1("learning:read:02b840f77902c533").replace("{table}", tbl),
            pg_sql=oof["build_oof_archive_read_pg_sql"](tbl),
            dynamic=True,
        )
        variants[f"oof_hot_archive.delete.{tbl}"] = B4DualSql(
            statement_key=f"oof_hot_archive.delete.{tbl}",
            domain="learning",
            file="ml-controller/services/oof_hot_archive.py",
            function="_delete_hot_rows",
            symbol=f"build_oof_hot_delete_pg_sql('{tbl}')",
            direction="write",
            d1_sql=_d1("learning:write:4906d917fd6402ef").replace("{table}", tbl),
            pg_sql=oof["build_oof_hot_delete_pg_sql"](tbl),
            dynamic=True,
        )
        variants[f"oof_hot_archive.remaining.{tbl}"] = B4DualSql(
            statement_key=f"oof_hot_archive.remaining.{tbl}",
            domain="learning",
            file="ml-controller/services/oof_hot_archive.py",
            function="_delete_hot_rows",
            symbol=f"build_oof_hot_remaining_count_pg_sql('{tbl}')",
            direction="read",
            d1_sql=_d1("learning:read:9bed4ab3f8989c23").replace("{table}", tbl),
            pg_sql=oof["build_oof_hot_remaining_count_pg_sql"](tbl),
            dynamic=True,
        )

    # retention_history generated_coverage + alternate domains
    rh = py_exports["ml-controller/services/retention_history.py"]
    variants["retention_history.manifests.generated_coverage"] = B4DualSql(
        statement_key="retention_history.manifests.generated_coverage",
        domain="ops",
        file="ml-controller/services/retention_history.py",
        function="archived_predictions",
        symbol="build_archived_predictions_manifests_pg_sql('generated_coverage')",
        direction="read",
        d1_sql=_d1("ops:read:9573fcad30794817").replace("{coverage}", "generated_coverage"),
        pg_sql=rh["build_archived_predictions_manifests_pg_sql"]("generated_coverage"),
        dynamic=True,
    )
    variants["retention_history.source_release.ops"] = B4DualSql(
        statement_key="retention_history.source_release.ops",
        domain="ops",
        file="ml-controller/services/retention_history.py",
        function="source_release_verified",
        symbol="build_source_release_lookup_pg_sql('ops')",
        direction="read",
        d1_sql=_d1("multi_domain:read:9855e10d00e67e4d").replace("{table}", "ops_retention_releases_v1"),
        pg_sql=rh["build_source_release_lookup_pg_sql"]("ops"),
        dynamic=True,
    )

    # retention_learning_history composite BIGINT+TEXT + multi-TEXT keys
    rlh = py_exports["ml-controller/services/retention_learning_history.py"]
    for ds, cols in (
        ("price_horizon_labels_v2", ("stock_id", "price_date", "horizon_days")),
        ("strategy_decision_log", ("date", "symbol", "strategy_id", "strategy_version")),
    ):
        select_cols = ",".join(f"t.{c}" for c in cols)
        join = " AND ".join(f"t.{c} IS json_extract(j.value,'$.{c}')" for c in cols)
        variants[f"retention_learning_history.hot_keys.{ds}"] = B4DualSql(
            statement_key=f"retention_learning_history.hot_keys.{ds}",
            domain="learning",
            file="ml-controller/services/retention_learning_history.py",
            function="_hot_keys",
            symbol=f"build_retention_learning_hot_keys_pg_sql('{ds}', {cols!r})",
            direction="read",
            d1_sql=_d1("learning:read:8032b436c6db2a32")
            .replace("{EXPR}", select_cols)
            .replace("{dataset}", ds)
            .replace("{join}", join),
            pg_sql=rlh["build_retention_learning_hot_keys_pg_sql"](ds, cols),
            dynamic=True,
        )

    # pairedNavSnapshotRead frozen_parts variant
    variants["pairedNavSnapshotRead.parts.frozen_parts"] = B4DualSql(
        statement_key="pairedNavSnapshotRead.parts.frozen_parts",
        domain="learning",
        file="worker/src/lib/pairedNavSnapshotRead.ts",
        function="readPairedNavSnapshotRaw",
        symbol="buildReadPairedNavSnapshotPartsPgSql('paired_nav_frozen_parts_v1')",
        direction="read",
        d1_sql=_d1("learning:read:ab9980da5ea258e5").replace("${table}", "paired_nav_frozen_parts_v1"),
        pg_sql=ts_bld["pairedNavSnapshotRead.parts.frozen_parts"],
        dynamic=True,
    )

    # runtimeTeacherEvidence verifiedOnly=false variant
    variants["runtimeTeacherEvidence.unverified"] = B4DualSql(
        statement_key="runtimeTeacherEvidence.unverified",
        domain="learning",
        file="worker/src/lib/runtimeTeacherEvidence.ts",
        function="loadRuntimeTeacherEvidence",
        symbol="buildLoadRuntimeTeacherEvidencePgSql(2, 2, false)",
        direction="read",
        d1_sql=_d1("learning:read:f9bc47db6dbbc539")
        .replace("${idPlaceholders}", "?,?")
        .replace("${modelPlaceholders}", "?,?")
        .replace("${verifiedClause}", ""),
        pg_sql=ts_bld["runtimeTeacherEvidence.2_2_false"],
        dynamic=True,
    )

    # priceHorizonProjection multi-row upsert (2 rows) & exitOffset=2 (3-session horizon)
    variants["priceHorizonProjection.upsert_v1.2rows"] = B4DualSql(
        statement_key="priceHorizonProjection.upsert_v1.2rows",
        domain="learning",
        file="worker/src/lib/priceHorizonProjection.ts",
        function="upsertLabels",
        symbol="buildUpsertPriceHorizonLabelsV1PgSql(2)",
        direction="write",
        d1_sql=_d1("learning:write:590b4abeb868cc51").replace(
            "${values}", "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        pg_sql=ts_bld["priceHorizonProjection.upsert_v1.2"],
        dynamic=True,
    )
    variants["priceHorizonProjection.upsert_v2.2rows"] = B4DualSql(
        statement_key="priceHorizonProjection.upsert_v2.2rows",
        domain="learning",
        file="worker/src/lib/priceHorizonProjection.ts",
        function="upsertMultiHorizonLabels",
        symbol="buildUpsertMultiHorizonLabelsV2PgSql(2)",
        direction="write",
        d1_sql=_d1("learning:write:fdd34bd2171d5e34").replace(
            "${values}", "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        pg_sql=ts_bld["priceHorizonProjection.upsert_v2.2"],
        dynamic=True,
    )
    variants["priceHorizonProjection.sessions.offset2"] = B4DualSql(
        statement_key="priceHorizonProjection.sessions.offset2",
        domain="market",
        file="worker/src/lib/priceHorizonProjection.ts",
        function="priceHorizonSessionsSql",
        symbol="buildPriceHorizonSessionsPgSql(2)",
        direction="read",
        d1_sql=ts_bld["priceHorizonProjection.sessions_d1.2"],
        pg_sql=ts_bld["priceHorizonProjection.sessions_pg.2"],
        dynamic=True,
    )

    return variants


def load_b4_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Extract all standalone PG lock SQLs directly from 954-b4 production files."""
    py_exports = _load_py_all(repo_root)
    ts_str = _load_ts_exports(repo_root)["strings"]

    outbox = py_exports["ml-controller/services/learning_write_outbox.py"]
    oof = py_exports["ml-controller/services/oof_hot_archive.py"]
    ga = ts_str["worker/src/lib/gaProductionShadow.ts"]
    s12 = ts_str["worker/src/lib/retentionS12ReplayRelease.ts"]
    srr = ts_str["worker/src/lib/selectionReferenceRepair.ts"]

    return {
        "outbox.lock_timeout": outbox["LEARNING_OUTBOX_LOCK_TIMEOUT_PG_SQL"],
        "outbox.journal_advisory_lock": outbox["LEARNING_OUTBOX_JOURNAL_ADVISORY_LOCK_PG_SQL"],
        "outbox.journal_row_lock": outbox["LEARNING_OUTBOX_JOURNAL_ROW_LOCK_PG_SQL"],
        "outbox.frozen_parts_advisory_lock": outbox["LEARNING_OUTBOX_FROZEN_PARTS_ADVISORY_LOCK_PG_SQL"],
        "outbox.predictions_advisory_lock": outbox["LEARNING_OUTBOX_PREDICTIONS_ADVISORY_LOCK_PG_SQL"],
        "outbox.predictions_row_lock": outbox["LEARNING_OUTBOX_PREDICTIONS_ROW_LOCK_PG_SQL"],
        "oof_hot_archive.lock_timeout": oof["OOF_HOT_ARCHIVE_LOCK_TIMEOUT_PG_SQL"],
        "oof_hot_archive.advisory_lock": oof["OOF_HOT_ARCHIVE_ADVISORY_LOCK_PG_SQL"],
        "oof_hot_archive.guard_ledger_for_share": oof["OOF_HOT_ARCHIVE_GUARD_LEDGER_FOR_SHARE_PG_SQL"],
        "oof_hot_archive.row_lock_active8": oof["build_oof_hot_row_lock_pg_sql"]("active8_oof_predictions"),
        "oof_hot_archive.row_lock_snapshots": oof["build_oof_hot_row_lock_pg_sql"]("allocator_ev_oof_snapshots"),
        "oof_hot_archive.row_lock_l4": oof["build_oof_hot_row_lock_pg_sql"]("l4_oof_predictions"),
        "ga_shadow.lock_timeout": ga["GA_PRODUCTION_SHADOW_LOCK_TIMEOUT_PG_SQL"],
        "ga_shadow.advisory_lock": ga["GA_PRODUCTION_SHADOW_ADVISORY_LOCK_PG_SQL"],
        "ga_shadow.guard_active_for_share": ga["GA_PRODUCTION_SHADOW_GUARD_ACTIVE_FOR_SHARE_PG_SQL"],
        "ga_shadow.row_lock_rotation": ga["GA_PRODUCTION_SHADOW_ROW_LOCK_ROTATION_PG_SQL"],
        "s12_replay_release.lock_timeout": s12["RETENTION_S12_REPLAY_RELEASE_LOCK_TIMEOUT_PG_SQL"],
        "s12_replay_release.advisory_lock": s12["RETENTION_S12_REPLAY_RELEASE_ADVISORY_LOCK_PG_SQL"],
        "s12_replay_release.row_lock": s12["RETENTION_S12_REPLAY_RELEASE_ROW_LOCK_PG_SQL"],
        "sel_ref_repair.lock_timeout": srr["SELECTION_REFERENCE_REPAIR_LOCK_TIMEOUT_PG_SQL"],
        "sel_ref_repair.advisory_lock": srr["SELECTION_REFERENCE_REPAIR_ADVISORY_LOCK_PG_SQL"],
    }


def load_b4_pg_catalog_helpers(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Load real PG16 schema-reflection helpers (`validate_review_store_pg`, `build_sqlite_create_table_from_pg_columns`)."""
    rev = _extract_py_pg_exports("ml-controller/services/paired_nav_review_store.py", repo_root)
    proj = _extract_py_pg_exports("ml-controller/services/retention_prediction_projection.py", repo_root)
    return {
        "validate_review_store_pg": rev["validate_review_store_pg"],
        "review_columns_pg_sql": rev["PAIRED_NAV_REVIEW_PG_COLUMNS_SQL"],
        "review_unique_indexes_pg_sql": rev["PAIRED_NAV_REVIEW_PG_UNIQUE_INDEXES_SQL"],
        "review_triggers_pg_sql": rev["PAIRED_NAV_REVIEW_PG_TRIGGERS_SQL"],
        "predictions_schema_columns_pg_sql": proj["PREDICTIONS_SCHEMA_COLUMNS_PG_SQL"],
        "build_sqlite_create_table_from_pg_columns": proj["build_sqlite_create_table_from_pg_columns"],
    }


def build_b4_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build the complete (d1_sql, pg_sql) dictionary hashed by `p1_learning_b4_parity_sha_lock.json`."""
    entries: dict[str, tuple[str, str]] = {}
    for k, spec in sorted(load_all_b4_dual_sql(repo_root).items()):
        entries[k] = (spec.d1_sql, spec.pg_sql)
    for k, spec in sorted(load_b4_secondary_variants(repo_root).items()):
        entries[f"variant:{k}"] = (spec.d1_sql, spec.pg_sql)
    for k, lock_sql in sorted(load_b4_lock_sql(repo_root).items()):
        entries[f"lock:{k}"] = ("", lock_sql)
    helpers = load_b4_pg_catalog_helpers(repo_root)
    for k in (
        "review_columns_pg_sql",
        "review_unique_indexes_pg_sql",
        "review_triggers_pg_sql",
        "predictions_schema_columns_pg_sql",
    ):
        entries[f"catalog:{k}"] = ("", helpers[k])
    return entries


if __name__ == "__main__":
    cat = load_all_b4_dual_sql(REPO_ROOT)
    var = load_b4_secondary_variants(REPO_ROOT)
    lks = load_b4_lock_sql(REPO_ROOT)
    errs = audit_b4_non_domain_sql(REPO_ROOT)
    print(
        json.dumps(
            {
                "active_files": len(B4_ALL_FILES),
                "excluded_new_grant_files": list(EXCLUDED_NEW_GRANT_FILES),
                "catalog_pairs": len(cat),
                "secondary_variants": len(var),
                "standalone_locks": len(lks),
                "local_sqlite_exempt": len(B4_LOCAL_SQLITE_EXEMPT_STATEMENTS),
                "runtime_pragma_keys": len(B4_RUNTIME_DDL_AND_PRAGMA_KEYS),
                "non_domain_errors": errs,
            },
            indent=2,
        )
    )
    if errs:
        sys.exit(1)
