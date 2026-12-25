#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch 1): Single-source, stdlib-only loader for ALL
133 SQL statements across the 13 pure-learning Batch 1 production files (8 Worker TS +
5 Controller Python).

Zero copy-pasted SQL in tests, zero third-party runtime dependencies:
  1. Live D1 SQL is extracted directly from the production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json`.
  2. Live PG-native SQL is extracted directly from each production file's exported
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


BATCH1_TS_FILES: tuple[str, ...] = (
    "worker/src/lib/strategyEvidenceProfilesRead.ts",
    "worker/src/lib/strategyRouteNavAdoption.ts",
    "worker/src/lib/opbNavRetirement.ts",
    "worker/src/lib/opbNavPublication.ts",
    "worker/src/lib/strategyRouteCalibration.ts",
    "worker/src/lib/expectedReturnPointerSemanticGuard.ts",
    "worker/src/lib/strategyAtomicNavReceipt.ts",
    "worker/src/lib/strategyAtomicNavAdoption.ts",
)

BATCH1_PY_FILES: tuple[str, ...] = (
    "ml-controller/services/active8_nav_baseline.py",
    "ml-controller/services/ev_nav_config_transition.py",
    "ml-controller/services/model_artifact_registry.py",
    "ml-controller/services/paired_nav_sequential_state.py",
    "ml-controller/services/paired_nav_population.py",
)

BATCH1_ALL_FILES: tuple[str, ...] = BATCH1_TS_FILES + BATCH1_PY_FILES

# Explicit identity-exclusion log (verified via tools/release/release.py classify):
# - worker/src/lib/riskChecks/p7Streak.ts -> in nativePaperJobMain.ts TS closure (NATIVE_INPUT)
# - ml-controller/services/active8_nav_adoption.py -> in l3_inference_source_identity (L3)
BATCH1_EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "worker/src/lib/riskChecks/p7Streak.ts",
    "ml-controller/services/active8_nav_adoption.py",
)


@dataclass(frozen=True)
class Batch1DualSql:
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

def _extract_file_d1_inventory_map(
    rel_path: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
    repo_root: Path = REPO_ROOT,
) -> dict[str, dict[str, Any]]:
    fpath = repo_root / rel_path
    txt = fpath.read_text(encoding="utf-8", errors="replace")
    extracted = (
        inv._extract_python_sql_literals(txt)
        if fpath.suffix == ".py"
        else inv._extract_ts_sql_literals(txt)
    )
    occ_counter: Counter[tuple[str, str, str, str]] = Counter()
    out: dict[str, dict[str, Any]] = {}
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
        if domain == "non_domain":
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
    return out


# ---------------------------------------------------------------------------
# 2. Deterministic TS constant & pure builder extractor (stdlib-only)
# ---------------------------------------------------------------------------

_TS_CONST_STR_RE = re.compile(
    r"(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(`(?:\\.|[^`])*`|'(?:\\.|[^'])*'|\"(?:\\.|[^\"])*\")",
    re.DOTALL,
)
_TS_CONST_CALL_RE = re.compile(
    r"export\s+const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_]*)\(([^)]*)\)",
)
_TS_STRING_ARRAY_RE = re.compile(
    r"export\s+const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*\[([\s\S]*?)\]\s*as\s+const",
)
_TS_FN_RETURN_TEMPLATE_RE = re.compile(
    r"(?:export\s+)?function\s+([A-Za-z_][A-Za-z0-9_]*)\s*\([^)]*\)[^{]*\{([\s\S]*?)\n\}",
)


def _decode_ts_literal(raw: str) -> str:
    q = raw[0]
    inner = raw[1:-1]
    if q == "`":
        return inner.replace("\\`", "`").replace("\\$", "$").replace("\\\\", "\\")
    if q == "'":
        return inner.replace("\\'", "'").replace("\\n", "\n").replace("\\\\", "\\")
    return inner.replace('\\"', '"').replace("\\n", "\n").replace("\\\\", "\\")


def _resolve_ts_template(text: str, env: dict[str, str]) -> str:
    def repl(match: re.Match[str]) -> str:
        expr = match.group(1).strip()
        if expr in env:
            return env[expr]
        return match.group(0)

    prev = None
    cur = text
    for _ in range(5):
        if cur == prev:
            break
        prev = cur
        cur = re.sub(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}", repl, cur)
    return cur


def _extract_ts_exports(rel_path: str, repo_root: Path = REPO_ROOT) -> tuple[dict[str, str], dict[str, list[str]], dict[str, str]]:
    src = (repo_root / rel_path).read_text(encoding="utf-8")
    consts: dict[str, str] = {}
    for m in _TS_CONST_STR_RE.finditer(src):
        name = m.group(1)
        val = _decode_ts_literal(m.group(2))
        consts[name] = val

    # Resolve template references between string constants
    for name in list(consts.keys()):
        consts[name] = _resolve_ts_template(consts[name], consts)

    arrays: dict[str, list[str]] = {}
    for m in _TS_STRING_ARRAY_RE.finditer(src):
        items = re.findall(r"'([^']*)'|\"([^\"]*)\"", m.group(2))
        arrays[m.group(1)] = [a or b for a, b in items]

    fn_bodies: dict[str, str] = {}
    for m in _TS_FN_RETURN_TEMPLATE_RE.finditer(src):
        fn_bodies[m.group(1)] = m.group(2)

    # Evaluate exported constants initialized from pure helper functions in the same file
    for m in _TS_CONST_CALL_RE.finditer(src):
        const_name, fn_name, arg_raw = m.group(1), m.group(2), m.group(3).strip()
        if fn_name == "buildExpectedReturnHistoryIntervalPagePgSql" and fn_name in fn_bodies:
            with_cursor = arg_raw == "true"
            body = fn_bodies[fn_name]
            ret_m = re.search(r"return\s*`([\s\S]*?)`", body)
            if not ret_m:
                raise ValueError(f"Could not parse return template of {fn_name} in {rel_path}")
            cursor_m = re.search(r"const\s+cursorPredicate\s*=\s*withCursor\s*\?\s*`([\s\S]*?)`\s*:\s*''", body)
            if not cursor_m:
                raise ValueError(f"Could not parse cursorPredicate of {fn_name} in {rel_path}")
            tmpl = ret_m.group(1)
            local_env = {
                "cursorPredicate": cursor_m.group(1) if with_cursor else "",
                "candLimit": "$5" if with_cursor else "$2",
                "pageLimit": "$6" if with_cursor else "$3",
                "hasMoreLimit": "$7" if with_cursor else "$4",
            }
            consts[const_name] = _resolve_ts_template(tmpl, local_env)

    return consts, arrays, fn_bodies


def _eval_ts_builder_template(fn_body: str, replacements: dict[str, str]) -> str:
    matches = re.findall(r"return\s*`([\s\S]*?)`", fn_body)
    if not matches:
        raise ValueError("Could not locate return template literal in TS builder")
    return _resolve_ts_template(matches[-1], replacements)


# ---------------------------------------------------------------------------
# 3. Stdlib-only Python AST constant & pure builder extractor
# ---------------------------------------------------------------------------

def _eval_py_ast_str(node: ast.AST, env: dict[str, Any]) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.Name):
        val = env.get(node.id)
        return val if isinstance(val, str) else None
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _eval_py_ast_str(node.left, env)
        right = _eval_py_ast_str(node.right, env)
        if left is not None and right is not None:
            return left + right
        return None
    if isinstance(node, ast.JoinedStr):
        parts: list[str] = []
        for piece in node.values:
            if isinstance(piece, ast.Constant) and isinstance(piece.value, str):
                parts.append(piece.value)
            elif isinstance(piece, ast.FormattedValue):
                sub = _eval_py_ast_str(piece.value, env)
                if sub is None:
                    return None
                parts.append(sub)
            else:
                return None
        return "".join(parts)
    return None


def _extract_py_pg_exports(rel_path: str, repo_root: Path = REPO_ROOT) -> tuple[dict[str, str], dict[str, Any]]:
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    tree = ast.parse(src)
    consts: dict[str, str] = {}
    builders: dict[str, Any] = {}

    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            sval = _eval_py_ast_str(stmt.value, consts)
            if sval is not None:
                consts[stmt.targets[0].id] = sval
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
            sval = _eval_py_ast_str(stmt.value, consts)
            if sval is not None:
                consts[stmt.target.id] = sval
        elif isinstance(stmt, ast.FunctionDef) and stmt.name.startswith("build_") and stmt.name.endswith("_pg_sql"):
            # Compile ONLY the pure SQL builder function in a clean stdlib-only namespace
            fn_mod = ast.Module(body=[stmt], type_ignores=[])
            ns: dict[str, Any] = dict(consts)
            exec(compile(fn_mod, rel_path, "exec"), ns)  # noqa: S102
            builders[stmt.name] = ns[stmt.name]

    return consts, builders


# ---------------------------------------------------------------------------
# 4. Exact 1:1 mapping from all 133 inventory statement_keys -> production PG SQL
# ---------------------------------------------------------------------------

def load_all_batch1_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, Batch1DualSql]:
    """Load 100% of all 133 Batch 1 `(d1_sql, pg_sql)` pairs directly from production sources."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)

    d1_by_file: dict[str, dict[str, dict[str, Any]]] = {
        rel: _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for rel in BATCH1_ALL_FILES
    }
    ts_exports = {rel: _extract_ts_exports(rel, repo_root) for rel in BATCH1_TS_FILES}
    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in BATCH1_PY_FILES}

    serving_source = json.loads(
        (repo_root / "ml-controller/services/opb_nav_serving_source.json").read_text(encoding="utf-8")
    )

    catalog: dict[str, Batch1DualSql] = {}

    def add(
        rel: str,
        stmt_key: str,
        symbol: str,
        pg_sql: str,
        *,
        d1_sql_override: str | None = None,
        is_guard_abort: bool = False,
    ) -> None:
        meta = d1_by_file[rel].get(stmt_key)
        if meta is None:
            raise KeyError(f"statement_key {stmt_key} not found in live extraction of {rel}")
        d1_sql = d1_sql_override if d1_sql_override is not None else meta["raw_sql"]
        if stmt_key in catalog:
            raise ValueError(f"Duplicate statement_key in Batch 1 catalog: {stmt_key}")
        if not d1_sql.strip():
            raise ValueError(f"Empty d1_sql for {stmt_key}")
        if not pg_sql.strip():
            raise ValueError(f"Empty pg_sql for {stmt_key}")
        catalog[stmt_key] = Batch1DualSql(
            statement_key=stmt_key,
            domain=meta["domain"],
            file=rel,
            function=meta["function"],
            symbol=symbol,
            direction=meta["direction"],
            d1_sql=d1_sql,
            pg_sql=pg_sql,
            dynamic=bool(meta["dynamic"]),
            is_guard_abort=is_guard_abort,
        )

    # ---- File 1: worker/src/lib/strategyEvidenceProfilesRead.ts (10 stmts) ----
    f = "worker/src/lib/strategyEvidenceProfilesRead.ts"
    c, _, _ = ts_exports[f]
    for sk, sym in (
        ("learning:read:d0584e8b7ac3b434", "OUTCOME_HORIZON_COUNT_PG_SQL"),
        ("learning:read:8618f5dee2d209d0", "OUTCOME_HORIZON_PRESENCE_PROBE_PG_SQL"),
        ("learning:read:5fd07ab784c69cf2", "LATEST_METRIC_V2_RUN_PG_SQL"),
        ("learning:read:ce605210795ca067", "LATEST_METRIC_V2_MAX_DATE_PG_SQL"),
        ("learning:read:4fce8ca43ef9df2a", "LATEST_METRIC_V2_PREV_DATE_PG_SQL"),
        ("learning:read:3bff2627f61188a8", "LATEST_METRIC_V2_RUNS_FOR_DATE_PG_SQL"),
        ("learning:read:ea0181c8e281319d", "LATEST_METRIC_V2_ROWS_PG_SQL"),
        ("learning:read:848508bb2d8e2c2a", "LATEST_METRIC_V1_RUNS_SINCE_PG_SQL"),
        ("learning:read:e68540f69219d555", "LATEST_METRIC_V1_RUNS_ALL_PG_SQL"),
        ("learning:read:8b21f2c63bd815e9", "LATEST_METRIC_V1_ROWS_PG_SQL"),
    ):
        add(f, sk, sym, c[sym])

    # ---- File 2: worker/src/lib/strategyRouteNavAdoption.ts (12 stmts) ----
    f = "worker/src/lib/strategyRouteNavAdoption.ts"
    c, arrs, fns = ts_exports[f]
    reg_cols = arrs["STRATEGY_ROUTE_NAV_REGISTRY_ROW_GUARD_COLUMNS"]
    # Concrete 3-column guard instantiation for parity testing of dynamic template
    sample_guard_cols = reg_cols[:3]
    d1_row_guard = d1_by_file[f]["learning:read:ac81f2daaa8c5e43"]["raw_sql"].replace(
        "${keys.map(key => `${key} IS ?`).join(' AND ')}",
        " AND ".join(f"{k} IS ?" for k in sample_guard_cols),
    )
    pg_row_guard = _eval_ts_builder_template(
        fns["buildStrategyRouteNavGuardRegistryRowPgSql"],
        {"predicates": " AND ".join(f"{k} IS NOT DISTINCT FROM ${i + 1}::TEXT" for i, k in enumerate(sample_guard_cols))},
    )
    for sk, sym, guard in (
        ("learning:read:842cc4dcafbdabbb", "STRATEGY_ROUTE_NAV_HEAD_PG_SQL", False),
        ("learning:read:4786949f7934bf21", "STRATEGY_ROUTE_NAV_ACTIVE_REGISTRY_PG_SQL", False),
        ("learning:read:d7b8bc4801958edd", "STRATEGY_ROUTE_NAV_FORMAL_BASELINE_PG_SQL", False),
        ("learning:read:3fa1301b29e7daf8", "STRATEGY_ROUTE_NAV_RAW_HEAD_RUN_ID_PG_SQL", False),
        ("learning:read:05e61faa8c43aa05", "STRATEGY_ROUTE_NAV_RAW_HEAD_RUN_ID_PG_SQL", False),
        ("learning:read:581971ce5ebf2c3e", "STRATEGY_ROUTE_NAV_RAW_HEAD_RUN_ID_PG_SQL", False),
        ("learning:read:5722f0e3574d2087", "STRATEGY_ROUTE_NAV_RAW_HEAD_RUN_ID_PG_SQL", False),
        ("learning:read:f522372df1d678ef", "STRATEGY_ROUTE_NAV_GUARD_REGISTRY_COUNT_PG_SQL", True),
        ("learning:read:b409dc64288d7c85", "STRATEGY_ROUTE_NAV_GUARD_HEAD_PG_SQL", True),
        ("learning:write:919ceaf938c42cb9", "STRATEGY_ROUTE_NAV_INSERT_RUN_PG_SQL", False),
        ("learning:write:feeaeda7b6ac6c2a", "STRATEGY_ROUTE_NAV_UPSERT_HEAD_PG_SQL", False),
    ):
        add(f, sk, sym, c[sym], is_guard_abort=guard)
    add(
        f,
        "learning:read:ac81f2daaa8c5e43",
        "buildStrategyRouteNavGuardRegistryRowPgSql",
        pg_row_guard,
        d1_sql_override=d1_row_guard,
        is_guard_abort=True,
    )

    # ---- File 3: worker/src/lib/opbNavRetirement.ts (14 stmts) ----
    f = "worker/src/lib/opbNavRetirement.ts"
    c, _, _ = ts_exports[f]
    d1_ctx_guard = (
        d1_by_file[f]["learning:read:9a77aadcb4dfd279"]["raw_sql"]
        .replace("${servingSource.ev_fence_sql}", serving_source["ev_fence_sql"])
        .replace("${LIVE_EV_STATE_SQL}", c["LIVE_EV_STATE_SQL"])
    )
    for sk, sym, guard in (
        ("learning:read:01b804829b767856", "OPB_NAV_RETIREMENT_LIVE_EV_STATE_PG_SQL", False),
        ("learning:read:bed5338bfbf57cbd", "OPB_NAV_RETIREMENT_FALLBACK_HISTORY_PG_SQL", False),
        ("learning:read:4e2c3286b1fce45d", "OPB_NAV_RETIREMENT_LATEST_RECORD_PG_SQL", False),
        ("learning:read:556785d3a2a557fd", "OPB_NAV_RETIREMENT_ORIGINAL_HISTORY_PG_SQL", False),
        ("learning:read:da52b95fb1522909", "OPB_NAV_RETIREMENT_REGISTRY_BY_ID_PG_SQL", False),
        ("learning:read:081280542468ad08", "OPB_NAV_RETIREMENT_HISTORY_BY_EVENT_ID_PG_SQL", False),
        ("learning:read:f399e229aca4db5a", "OPB_NAV_RETIREMENT_POINTER_ARTIFACT_ID_PG_SQL", False),
        ("learning:read:40fa792bf2bb1385", "OPB_NAV_RETIREMENT_HISTORY_BY_EVENT_ID_PG_SQL", False),
        ("learning:read:5ec72f3e99205420", "OPB_NAV_RETIREMENT_GUARD_ANCESTOR_PG_SQL", True),
        ("learning:write:33189a147677baf6", "OPB_NAV_RETIREMENT_CLOSE_HISTORY_PG_SQL", False),
        ("learning:write:06d9f33a88db29ce", "OPB_NAV_RETIREMENT_INSERT_HISTORY_PG_SQL", False),
        ("learning:write:2a940e9780cd0681", "OPB_NAV_RETIREMENT_DEMOTE_REGISTRY_PG_SQL", False),
        ("learning:write:9ae6af3b1875933c", "OPB_NAV_RETIREMENT_DELETE_POINTER_PG_SQL", False),
    ):
        add(f, sk, sym, c[sym], is_guard_abort=guard)
    add(
        f,
        "learning:read:9a77aadcb4dfd279",
        "OPB_NAV_RETIREMENT_GUARD_CONTEXT_PG_SQL",
        c["OPB_NAV_RETIREMENT_GUARD_CONTEXT_PG_SQL"],
        d1_sql_override=d1_ctx_guard,
        is_guard_abort=True,
    )

    # ---- File 4: worker/src/lib/opbNavPublication.ts (13 stmts) ----
    f = "worker/src/lib/opbNavPublication.ts"
    c, _, _ = ts_exports[f]
    for sk, sym, guard in (
        ("learning:read:0c1fb580d1ce62fb", "OPB_NAV_PUB_FORMAL_BASELINE_PG_SQL", False),
        ("learning:read:cd5020e4f2385a2f", "OPB_NAV_PUB_PRIOR_BY_ID_CHECKSUM_PG_SQL", False),
        ("learning:read:b3c65002c4b9f4a4", "OPB_NAV_PUB_POINTER_BY_MODEL_PG_SQL", False),
        ("learning:read:ac0361a38bcb0350", "OPB_NAV_PUB_OPEN_HISTORY_PG_SQL", False),
        ("learning:read:e5f59cc560808edc", "OPB_NAV_PUB_POINTER_BY_MODEL_PG_SQL", False),
        ("learning:read:6becffc4bc2b18b5", "OPB_NAV_PUB_GUARD_CANDIDATE_PG_SQL", True),
        ("learning:write:bf0bf29f1775e13d", "OPB_NAV_PUB_ARCHIVE_PRIOR_PRODUCTION_PG_SQL", False),
        ("learning:write:d4556e994e6deaea", "OPB_NAV_PUB_PROMOTE_ARTIFACT_PG_SQL", False),
        ("learning:write:cf66edf648382413", "OPB_NAV_PUB_UPSERT_POINTER_PG_SQL", False),
        ("learning:write:f879a6f9e6da6102", "OPB_NAV_PUB_RETIRE_OPEN_HISTORY_PG_SQL", False),
        ("learning:write:455d56206e40aae7", "OPB_NAV_PUB_INSERT_HISTORY_PG_SQL", False),
        ("learning:read:9b430c38545d2825", "OPB_NAV_PUB_OPEN_HISTORY_EFFECTIVE_AT_PG_SQL", False),
        ("learning:read:ca65675e261a3618", "OPB_NAV_PUB_CONTROL_MANIFEST_PAGE_PG_SQL", False),
    ):
        add(f, sk, sym, c[sym], is_guard_abort=guard)

    # ---- File 5: worker/src/lib/strategyRouteCalibration.ts (9 stmts) ----
    f = "worker/src/lib/strategyRouteCalibration.ts"
    c, _, _ = ts_exports[f]
    d1_cov = d1_by_file[f]["learning:read:9f4d02d1ca8f5855"]["raw_sql"].replace(
        "${canonicalOwnerClause}", c["canonicalOwnerClause"]
    )
    add(
        f,
        "learning:read:9f4d02d1ca8f5855",
        "STRATEGY_ROUTE_CURRENT_COVERAGE_PG_SQL",
        c["STRATEGY_ROUTE_CURRENT_COVERAGE_PG_SQL"],
        d1_sql_override=d1_cov,
    )
    for sk, sym, guard in (
        ("learning:read:dcd201f7cf83040f", "STRATEGY_ROUTE_OBSERVATIONS_PAGE_PG_SQL", False),
        ("learning:read:5efe28872dae66c6", "STRATEGY_ROUTE_HEAD_META_PG_SQL", False),
        ("learning:write:4c6a0c44b70fa41e", "STRATEGY_ROUTE_UPSERT_RUN_PG_SQL", False),
        ("learning:read:3658933dd8a5a6fb", "STRATEGY_ROUTE_GUARD_NOT_NAV_OWNER_PG_SQL", True),
        ("learning:write:4f4e97caf03f714a", "STRATEGY_ROUTE_UPSERT_HEAD_FROM_RUN_PG_SQL", False),
        ("learning:read:50a2496ed11d000e", "STRATEGY_ROUTE_RUN_STATUS_GATE_PG_SQL", False),
        ("learning:read:d99906c4c271b0f8", "STRATEGY_ROUTE_RUN_STATUS_PG_SQL", False),
        ("learning:read:78ede012270b684d", "STRATEGY_ROUTE_LOAD_PROMOTED_PG_SQL", False),
    ):
        add(f, sk, sym, c[sym], is_guard_abort=guard)

    # ---- File 6: worker/src/lib/expectedReturnPointerSemanticGuard.ts (5 stmts) ----
    f = "worker/src/lib/expectedReturnPointerSemanticGuard.ts"
    c, _, fns = ts_exports[f]
    d1_interval_first = d1_by_file[f]["learning:read:5a5efe782e04fe84"]["raw_sql"].replace("${cursorSql}", "")
    add(
        f,
        "learning:read:5a5efe782e04fe84",
        "EXPECTED_RETURN_HISTORY_INTERVAL_FIRST_PAGE_PG_SQL",
        c["EXPECTED_RETURN_HISTORY_INTERVAL_FIRST_PAGE_PG_SQL"],
        d1_sql_override=d1_interval_first,
    )
    add(f, "learning:read:6ed0949032591381", "EXPECTED_RETURN_POINTERS_PG_SQL", c["EXPECTED_RETURN_POINTERS_PG_SQL"])
    # Dynamic IN (2 items) instantiated directly from TS builders
    d1_reg_in = d1_by_file[f]["learning:read:deb43cdc3c2113b0"]["raw_sql"].replace("${placeholders}", "?, ?")
    pg_reg_in = _eval_ts_builder_template(fns["buildExpectedReturnRegistryByIdsPgSql"], {"placeholders": "$1, $2"})
    add(f, "learning:read:deb43cdc3c2113b0", "buildExpectedReturnRegistryByIdsPgSql", pg_reg_in, d1_sql_override=d1_reg_in)
    d1_pay_in = d1_by_file[f]["learning:read:a3a5f77949028bcc"]["raw_sql"].replace("${placeholders}", "?, ?")
    pg_pay_in = _eval_ts_builder_template(fns["buildExpectedReturnPayloadsByIdsPgSql"], {"placeholders": "$1, $2"})
    add(f, "learning:read:a3a5f77949028bcc", "buildExpectedReturnPayloadsByIdsPgSql", pg_pay_in, d1_sql_override=d1_pay_in)
    # Dynamic OR history references (1 open + 1 retired)
    d1_hist_refs_raw = d1_by_file[f]["learning:read:abfd71467f883666"]["raw_sql"]
    d1_hist_refs = re.sub(
        r"\$\{historyReferences\.map\([\s\S]*?\.join\(' OR '\)\}",
        "(model_name=? AND version=? AND artifact_id=? AND retired_at IS NULL) OR "
        "(model_name=? AND version=? AND artifact_id=? AND retired_at IS NOT NULL)",
        d1_hist_refs_raw,
    )
    pg_hist_refs = _eval_ts_builder_template(
        fns["buildExpectedReturnHistoryByReferencesPgSql"],
        {
            "clauses": (
                "(model_name = $1 AND version = $2 AND artifact_id = $3 AND retired_at IS NULL) OR "
                "(model_name = $4 AND version = $5 AND artifact_id = $6 AND retired_at IS NOT NULL)"
            )
        },
    )
    add(
        f,
        "learning:read:abfd71467f883666",
        "buildExpectedReturnHistoryByReferencesPgSql",
        pg_hist_refs,
        d1_sql_override=d1_hist_refs,
    )

    # ---- File 7: worker/src/lib/strategyAtomicNavReceipt.ts (5 stmts) ----
    f = "worker/src/lib/strategyAtomicNavReceipt.ts"
    c, _, _ = ts_exports[f]
    for sk, sym, guard in (
        ("learning:read:331fa71627c02375", "STRATEGY_ATOMIC_NAV_AUTHORITY_PG_SQL", False),
        ("learning:read:aca7645d48d48b6d", "STRATEGY_ATOMIC_NAV_FIRST_ADOPTION_PG_SQL", False),
        ("learning:read:cf374bdedc69b84d", "STRATEGY_ATOMIC_NAV_LEGACY_PROMOTION_GUARD_PG_SQL", True),
        ("learning:read:505c8a585fe1f664", "STRATEGY_ATOMIC_NAV_POLICY_BY_CHECKSUM_PG_SQL", False),
        ("learning:read:f4266b8b5ca3ab95", "STRATEGY_ATOMIC_NAV_SUPERSESSION_PAGE_PG_SQL", False),
    ):
        add(f, sk, sym, c[sym], is_guard_abort=guard)

    # ---- File 8: worker/src/lib/strategyAtomicNavAdoption.ts (8 stmts) ----
    f = "worker/src/lib/strategyAtomicNavAdoption.ts"
    c, _, _ = ts_exports[f]
    for sk, sym, guard in (
        ("learning:read:3a056d230dafa422", "STRATEGY_ATOMIC_NAV_ACTIVE_REGISTRY_PG_SQL", False),
        ("learning:read:f27d995c2bdecf9e", "STRATEGY_ATOMIC_NAV_LATEST_POLICY_PG_SQL", False),
        ("learning:read:baed01eaf7b6a6db", "STRATEGY_ATOMIC_NAV_RECEIPT_BY_CHECKSUM_PG_SQL", False),
        ("learning:read:34f64b1a73c6733f", "STRATEGY_ATOMIC_NAV_GUARD_REGISTRY_COUNT_PG_SQL", True),
        ("learning:write:a282395bfd5e9b35", "STRATEGY_ATOMIC_NAV_PROMOTE_CANDIDATE_PG_SQL", False),
        ("learning:write:d4bc219441e1552b", "STRATEGY_ATOMIC_NAV_DEMOTE_INCUMBENT_PG_SQL", False),
        ("learning:read:2ecf74105cb02889", "STRATEGY_ATOMIC_NAV_GUARD_ROLES_COMMITTED_PG_SQL", True),
        ("learning:write:6e8f6a568b79a270", "STRATEGY_ATOMIC_NAV_INSERT_ADOPTION_PG_SQL", False),
    ):
        add(f, sk, sym, c[sym], is_guard_abort=guard)

    # ---- File 9: ml-controller/services/active8_nav_baseline.py (6 stmts) ----
    f = "ml-controller/services/active8_nav_baseline.py"
    pc, pb = py_exports[f]
    add(
        f,
        "learning:read:c4d8dbf7784ede1a",
        "build_active8_nav_baseline_registry_by_ids_pg_sql",
        pb["build_active8_nav_baseline_registry_by_ids_pg_sql"](2),
        d1_sql_override=d1_by_file[f]["learning:read:c4d8dbf7784ede1a"]["raw_sql"].replace("{EXPR}", "?,?"),
    )
    add(
        f,
        "learning:read:f66378b36cdf9f2a",
        "build_active8_nav_baseline_pointers_by_models_pg_sql",
        pb["build_active8_nav_baseline_pointers_by_models_pg_sql"](2),
        d1_sql_override=d1_by_file[f]["learning:read:f66378b36cdf9f2a"]["raw_sql"].replace("{EXPR}", "?,?"),
    )
    add(f, "learning:read:bcf8fe60f7070973", "ACTIVE8_NAV_BASELINE_ENSEMBLE_ARTIFACT_PG_SQL", pc["ACTIVE8_NAV_BASELINE_ENSEMBLE_ARTIFACT_PG_SQL"])
    add(f, "learning:read:ca2f9a71003a03e0", "ACTIVE8_NAV_BASELINE_ENSEMBLE_POINTER_PG_SQL", pc["ACTIVE8_NAV_BASELINE_ENSEMBLE_POINTER_PG_SQL"])
    add(
        f,
        "learning:read:7db1c4c90035ac0e",
        "build_active8_nav_baseline_open_history_by_models_pg_sql",
        pb["build_active8_nav_baseline_open_history_by_models_pg_sql"](2),
        d1_sql_override=d1_by_file[f]["learning:read:7db1c4c90035ac0e"]["raw_sql"].replace("{EXPR}", "?,?"),
    )
    add(f, "learning:read:019d6bfe0cf2929c", "ACTIVE8_NAV_BASELINE_ENSEMBLE_POINTER_PG_SQL", pc["ACTIVE8_NAV_BASELINE_ENSEMBLE_POINTER_PG_SQL"])

    # ---- File 10: ml-controller/services/ev_nav_config_transition.py (5 stmts) ----
    f = "ml-controller/services/ev_nav_config_transition.py"
    pc, _ = py_exports[f]
    for sk, sym in (
        ("learning:read:a805d80f3cf949f3", "EV_NAV_TRANSITION_POINTER_PG_SQL"),
        ("learning:read:b527e8d0ab92a95d", "EV_NAV_TRANSITION_REGISTRY_PG_SQL"),
        ("learning:read:a9acfb9ca7842258", "EV_NAV_TRANSITION_PAYLOAD_PG_SQL"),
        ("learning:read:9e995ce29ac2e009", "EV_NAV_TRANSITION_OWNER_STATE_PG_SQL"),
        ("learning:read:3215a09e172a3efa", "EV_NAV_TRANSITION_OPEN_HISTORY_PG_SQL"),
    ):
        add(f, sk, sym, pc[sym])

    # ---- File 11: ml-controller/services/model_artifact_registry.py (25 stmts) ----
    f = "ml-controller/services/model_artifact_registry.py"
    pc, pb = py_exports[f]
    # [01] upsert_artifact_record (mutable ON CONFLICT DO UPDATE variant as canonical; immutable variant also tested live!)
    mar_src = (repo_root / f).read_text(encoding="utf-8")
    mutable_conflict_m = re.search(r"ON CONFLICT\(artifact_id\) DO UPDATE SET[\s\S]*?updated_at = CURRENT_TIMESTAMP", mar_src)
    if not mutable_conflict_m:
        raise ValueError("Could not extract mutable ON CONFLICT clause from model_artifact_registry.py")
    add(
        f,
        "learning:write:156c81c2d5ea1841",
        "MODEL_ARTIFACT_UPSERT_MUTABLE_PG_SQL",
        pc["MODEL_ARTIFACT_UPSERT_MUTABLE_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:write:156c81c2d5ea1841"]["raw_sql"].replace(
            "{conflict_clause}", mutable_conflict_m.group(0)
        ),
    )
    # [02] immutable readback
    imm_cols_m = re.search(r"immutable_columns\s*=\s*\(([\s\S]*?)\)", mar_src)
    if not imm_cols_m:
        raise ValueError("Could not extract immutable_columns from model_artifact_registry.py")
    imm_cols = re.findall(r'"([a-z0-9_]+)"', imm_cols_m.group(1))
    add(
        f,
        "learning:read:6c035e1ab8540918",
        "MODEL_ARTIFACT_IMMUTABLE_READBACK_PG_SQL",
        pc["MODEL_ARTIFACT_IMMUTABLE_READBACK_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:read:6c035e1ab8540918"]["raw_sql"].replace("{EXPR}", ", ".join(imm_cols)),
    )
    # [03] list_artifact_registry (filtered by model_name + state)
    add(
        f,
        "learning:read:b5e00bd52e13cd7f",
        "build_list_artifact_registry_pg_sql",
        pb["build_list_artifact_registry_pg_sql"](has_model_name=True, has_state=True),
        d1_sql_override=d1_by_file[f]["learning:read:b5e00bd52e13cd7f"]["raw_sql"].replace(
            "{sql_where}", "WHERE model_name = ? AND state = ?"
        ),
    )
    # [04] list_artifacts_by_ids (2 items)
    add(
        f,
        "learning:read:01184e299e05f20a",
        "build_list_artifacts_by_ids_pg_sql",
        pb["build_list_artifacts_by_ids_pg_sql"](2),
        d1_sql_override=d1_by_file[f]["learning:read:01184e299e05f20a"]["raw_sql"].replace("{placeholders}", "?, ?"),
    )
    # [05] list_champion_pointers (filtered by model_name)
    add(
        f,
        "learning:read:159ee222d4a1d856",
        "MODEL_CHAMPION_POINTERS_LIST_BY_MODEL_PG_SQL",
        pc["MODEL_CHAMPION_POINTERS_LIST_BY_MODEL_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:read:159ee222d4a1d856"]["raw_sql"].replace("{where}", "WHERE model_name = ?"),
    )
    # [06]..[15] static
    for sk, sym in (
        ("learning:write:3cc802327a92bf80", "MODEL_ARTIFACT_UPDATE_PROMOTION_PG_SQL"),
        ("learning:write:bfde682e0d0d2e49", "MODEL_ARTIFACT_ARCHIVE_PRIOR_CHAMPION_PG_SQL"),
        ("learning:write:0585e539ca473427", "MODEL_CHAMPION_POINTER_UPSERT_PG_SQL"),
        ("learning:write:e3eb4ffbd7eb15e2", "MODEL_CHAMPION_HISTORY_RETIRE_PG_SQL"),
        ("learning:write:ccb86a21b416f0d0", "MODEL_CHAMPION_HISTORY_INSERT_IGNORE_PG_SQL"),
        ("learning:read:5c2ce46d23b46ac6", "ACTIVE8_ENSEMBLE_ARTIFACTS_BY_RUN_PG_SQL"),
        ("learning:read:c9e0674d0c1da5bb", "ACTIVE8_ENSEMBLE_ARTIFACTS_RECENT_PG_SQL"),
        ("learning:read:bb8773b8109bc512", "ACTIVE8_ENSEMBLE_LATEST_VALIDATION_ATTEMPT_PG_SQL"),
        ("learning:read:fca6ef4ec722ed73", "ACTIVE8_ENSEMBLE_SERVING_BUNDLE_PG_SQL"),
        ("learning:read:d0351a5712c1834c", "ACTIVE8_ENSEMBLE_ARTIFACT_BY_IDENTITY_PG_SQL"),
    ):
        add(f, sk, sym, pc[sym])
    # [16]..[25] bundle promotion
    ev_ref_d1 = "(SELECT promotion_evidence_json FROM model_champion_pointers WHERE model_name=?)"
    add(
        f,
        "learning:write:03d71fd5173703d0",
        "ACTIVE8_BUNDLE_UPSERT_POINTER_ANCHOR_PG_SQL",
        pc["ACTIVE8_BUNDLE_UPSERT_POINTER_ANCHOR_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:write:03d71fd5173703d0"]["raw_sql"].replace("{evidence}", "?"),
    )
    add(
        f,
        "learning:write:c8a68c7aa6fdf4c5",
        "ACTIVE8_BUNDLE_INSERT_HISTORY_REF_PG_SQL",
        pc["ACTIVE8_BUNDLE_INSERT_HISTORY_REF_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:write:c8a68c7aa6fdf4c5"]["raw_sql"].replace("{evidence}", ev_ref_d1),
    )
    for sk, sym in (
        ("learning:write:54090af3fdac9685", "ACTIVE8_BUNDLE_ARCHIVE_BASE_ARTIFACT_PG_SQL"),
        ("learning:write:0b9ff0f56cc1baad", "ACTIVE8_BUNDLE_PROMOTE_BASE_ARTIFACT_PG_SQL"),
        ("learning:write:9c212ce2c0699e7f", "ACTIVE8_BUNDLE_RETIRE_HISTORY_PG_SQL"),
    ):
        add(f, sk, sym, pc[sym])
    add(
        f,
        "learning:write:5f467f0b80836f2c",
        "ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL",
        pc["ACTIVE8_BUNDLE_UPSERT_ENSEMBLE_POINTER_REF_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:write:5f467f0b80836f2c"]["raw_sql"].replace("{evidence}", ev_ref_d1),
    )
    add(f, "learning:write:7e4dfdda25cd6a55", "ACTIVE8_BUNDLE_ARCHIVE_PRIOR_ENSEMBLE_PG_SQL", pc["ACTIVE8_BUNDLE_ARCHIVE_PRIOR_ENSEMBLE_PG_SQL"])
    add(f, "learning:write:8b730ded3149c9ab", "ACTIVE8_BUNDLE_PROMOTE_ENSEMBLE_PG_SQL", pc["ACTIVE8_BUNDLE_PROMOTE_ENSEMBLE_PG_SQL"])
    add(
        f,
        "learning:read:4ab02a23c11bd174",
        "build_active8_bundle_base_readback_pg_sql",
        pb["build_active8_bundle_base_readback_pg_sql"](2),
        d1_sql_override=d1_by_file[f]["learning:read:4ab02a23c11bd174"]["raw_sql"].replace("{placeholders}", "?,?"),
    )
    add(f, "learning:read:0f692a491040ed10", "ACTIVE8_BUNDLE_ENSEMBLE_READBACK_PG_SQL", pc["ACTIVE8_BUNDLE_ENSEMBLE_READBACK_PG_SQL"])

    # ---- File 12: ml-controller/services/paired_nav_sequential_state.py (14 stmts) ----
    f = "ml-controller/services/paired_nav_sequential_state.py"
    pc, _ = py_exports[f]
    add(f, "system_meta:read:5c4df9e429216c54", "PAIRED_NAV_SEQ_SCHEMA_TABLES_PG_SQL", pc["PAIRED_NAV_SEQ_SCHEMA_TABLES_PG_SQL"])
    add(
        f,
        "system_meta:read:8efcdc0f6a727a35",
        "PAIRED_NAV_SEQ_SCHEMA_COLUMNS_PG_SQL",
        pc["PAIRED_NAV_SEQ_SCHEMA_COLUMNS_PG_SQL"],
        d1_sql_override=d1_by_file[f]["system_meta:read:8efcdc0f6a727a35"]["raw_sql"].replace("{table}", "paired_nav_nominations_v1"),
    )
    add(
        f,
        "system_meta:read:dd4af0553a364992",
        "PAIRED_NAV_SEQ_SCHEMA_UNIQUE_INDEXES_PG_SQL",
        pc["PAIRED_NAV_SEQ_SCHEMA_UNIQUE_INDEXES_PG_SQL"],
        d1_sql_override=d1_by_file[f]["system_meta:read:dd4af0553a364992"]["raw_sql"].replace("{table}", "paired_nav_nominations_v1"),
    )
    add(
        f,
        "system_meta:read:9d37c1470cb57d04",
        "PAIRED_NAV_SEQ_SCHEMA_INDEX_COLUMNS_PG_SQL",
        pc["PAIRED_NAV_SEQ_SCHEMA_INDEX_COLUMNS_PG_SQL"],
        d1_sql_override=d1_by_file[f]["system_meta:read:9d37c1470cb57d04"]["raw_sql"].replace("{name}", "idx_paired_nav_nominations_family_v1"),
    )
    add(f, "system_meta:read:5ff25474fa5146fc", "PAIRED_NAV_SEQ_SCHEMA_TRIGGERS_PG_SQL", pc["PAIRED_NAV_SEQ_SCHEMA_TRIGGERS_PG_SQL"])
    for sk, sym in (
        ("learning:read:6e58c111ea78b3c4", "PAIRED_NAV_SEQ_NOMINATION_BY_KEY_PG_SQL"),
        ("learning:read:c715785b4ff5df4a", "PAIRED_NAV_SEQ_JOURNAL_EXISTS_PG_SQL"),
        ("learning:read:0c53f23baed1076a", "PAIRED_NAV_SEQ_MAX_FAMILY_ORDINAL_PG_SQL"),
        ("learning:write:01d496080c307a7e", "PAIRED_NAV_SEQ_INSERT_NOMINATION_PG_SQL"),
        ("learning:read:f42fd0f0909afa9c", "PAIRED_NAV_SEQ_NOMINATION_BY_KEY_PG_SQL"),
        ("learning:read:d3bea4a0776d8a98", "PAIRED_NAV_SEQ_LIST_NOMINATIONS_PAGE_PG_SQL"),
        ("learning:read:f7a81fc9944932e7", "PAIRED_NAV_SEQ_LIST_RESERVATIONS_PAGE_PG_SQL"),
        ("learning:write:1bc8b752a2ba747a", "PAIRED_NAV_SEQ_INSERT_RESERVATION_PG_SQL"),
        ("learning:read:04a7d2524c7ceae9", "PAIRED_NAV_SEQ_RESERVATION_BY_KEY_PG_SQL"),
    ):
        add(f, sk, sym, pc[sym])

    # ---- File 13: ml-controller/services/paired_nav_population.py (7 stmts) ----
    f = "ml-controller/services/paired_nav_population.py"
    pc, _ = py_exports[f]
    for sk, sym in (
        ("learning:read:de0c19b20c4ccae1", "PAIRED_NAV_POP_MANIFEST_IDS_PAGE_PG_SQL"),
        ("learning:read:aa308a89b0cf0e42", "PAIRED_NAV_POP_MANIFEST_COUNT_PG_SQL"),
        ("learning:read:fefb3e14f7784415", "PAIRED_NAV_POP_MANIFEST_BY_ID_PG_SQL"),
        ("learning:read:8ee21af79b223311", "PAIRED_NAV_POP_MANIFEST_BY_ID_PG_SQL"),
        ("system_meta:read:5a4a7fb50272e7d3", "PAIRED_NAV_POP_HAS_LIFECYCLE_TABLE_PG_SQL"),
        ("learning:read:88c99f9bf5b7b99a", "PAIRED_NAV_POP_MANIFEST_COUNT_PG_SQL"),
        ("learning:read:6d105ed5de5f097b", "PAIRED_NAV_POP_JOURNAL_COUNT_PG_SQL"),
    ):
        add(f, sk, sym, pc[sym])

    return catalog


def load_batch1_secondary_variants(repo_root: Path = REPO_ROOT) -> dict[str, Batch1DualSql]:
    """Additional PG-native SQL variants for multi-branch dynamic statements (e.g. cursor page,
    immutable upsert, non-anchor evidence reference, unfiltered pointer list)."""
    ts_exports = {rel: _extract_ts_exports(rel, repo_root) for rel in BATCH1_TS_FILES}
    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in BATCH1_PY_FILES}
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    d1_erg = _extract_file_d1_inventory_map(
        "worker/src/lib/expectedReturnPointerSemanticGuard.ts",
        tables_by_domain,
        domains_by_table,
        repo_root,
    )
    d1_mar = _extract_file_d1_inventory_map(
        "ml-controller/services/model_artifact_registry.py",
        tables_by_domain,
        domains_by_table,
        repo_root,
    )

    out: dict[str, Batch1DualSql] = {}

    # Variant 1: expectedReturnPointerSemanticGuard cursor-paginated next page
    f_erg = "worker/src/lib/expectedReturnPointerSemanticGuard.ts"
    c_erg, _, _ = ts_exports[f_erg]
    d1_next = d1_erg["learning:read:5a5efe782e04fe84"]["raw_sql"].replace(
        "${cursorSql}",
        "AND (h.effective_at > ? OR (h.effective_at = ? AND h.event_id > ?))",
    )
    out["variant:expected_return.interval_next_page"] = Batch1DualSql(
        statement_key="variant:expected_return.interval_next_page",
        domain="learning",
        file=f_erg,
        function="loadExpectedReturnHistoryIntervalSummaries",
        symbol="EXPECTED_RETURN_HISTORY_INTERVAL_NEXT_PAGE_PG_SQL",
        direction="read",
        d1_sql=d1_next,
        pg_sql=c_erg["EXPECTED_RETURN_HISTORY_INTERVAL_NEXT_PAGE_PG_SQL"],
        dynamic=True,
    )

    # Variant 2: model_artifact_registry immutable upsert (ON CONFLICT DO NOTHING)
    f_mar = "ml-controller/services/model_artifact_registry.py"
    pc_mar, pb_mar = py_exports[f_mar]
    out["variant:model_artifact_registry.upsert_immutable"] = Batch1DualSql(
        statement_key="variant:model_artifact_registry.upsert_immutable",
        domain="learning",
        file=f_mar,
        function="upsert_artifact_record",
        symbol="MODEL_ARTIFACT_UPSERT_IMMUTABLE_PG_SQL",
        direction="write",
        d1_sql=d1_mar["learning:write:156c81c2d5ea1841"]["raw_sql"].replace(
            "{conflict_clause}", "ON CONFLICT(artifact_id) DO NOTHING"
        ),
        pg_sql=pc_mar["MODEL_ARTIFACT_UPSERT_IMMUTABLE_PG_SQL"],
        dynamic=True,
    )

    # Variant 3: model_artifact_registry unfiltered list_champion_pointers
    out["variant:model_artifact_registry.list_champion_pointers_all"] = Batch1DualSql(
        statement_key="variant:model_artifact_registry.list_champion_pointers_all",
        domain="learning",
        file=f_mar,
        function="list_champion_pointers",
        symbol="MODEL_CHAMPION_POINTERS_LIST_ALL_PG_SQL",
        direction="read",
        d1_sql=d1_mar["learning:read:159ee222d4a1d856"]["raw_sql"].replace("{where}", ""),
        pg_sql=pc_mar["MODEL_CHAMPION_POINTERS_LIST_ALL_PG_SQL"],
        dynamic=True,
    )

    # Variant 4: model_artifact_registry bundle pointer upsert with evidence subquery ref
    ev_ref_d1 = "(SELECT promotion_evidence_json FROM model_champion_pointers WHERE model_name=?)"
    out["variant:model_artifact_registry.bundle_pointer_ref"] = Batch1DualSql(
        statement_key="variant:model_artifact_registry.bundle_pointer_ref",
        domain="learning",
        file=f_mar,
        function="run_active8_ensemble_bundle_promotion_controller",
        symbol="ACTIVE8_BUNDLE_UPSERT_POINTER_REF_PG_SQL",
        direction="write",
        d1_sql=d1_mar["learning:write:03d71fd5173703d0"]["raw_sql"].replace("{evidence}", ev_ref_d1),
        pg_sql=pc_mar["ACTIVE8_BUNDLE_UPSERT_POINTER_REF_PG_SQL"],
        dynamic=True,
    )

    # Variant 5: model_artifact_registry unfiltered list_artifact_registry
    out["variant:model_artifact_registry.list_artifact_registry_all"] = Batch1DualSql(
        statement_key="variant:model_artifact_registry.list_artifact_registry_all",
        domain="learning",
        file=f_mar,
        function="list_artifact_registry",
        symbol="build_list_artifact_registry_pg_sql(all)",
        direction="read",
        d1_sql=d1_mar["learning:read:b5e00bd52e13cd7f"]["raw_sql"].replace("{sql_where}", ""),
        pg_sql=pb_mar["build_list_artifact_registry_pg_sql"](),
        dynamic=True,
    )

    return out
