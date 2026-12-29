#!/usr/bin/env python3
"""Card #954 (P1 learning Phase 1 Batch 1): Single-source, stdlib-only loader for ALL
149 inventory SQL statements + secondary dynamic variants + standalone lock SQLs across
the 13 pure-learning Batch 1 production files (8 Worker TS + 5 Controller Python).

Zero copy-pasted SQL in tests, zero unhashed hand-copied fragments (CR r1 F5), zero
third-party runtime dependencies:
  1. Live D1 SQL is extracted directly from production files using the exact
     `inventory_all_sql.py` statement_key digest so every entry maps 1:1 to
     `scripts/cloudsql/all_sql_inventory.json`.
  2. Every dynamic D1 SQL fragment (`cursorSql`, `historyReferences`, `evidence_reference`,
     `{sql_where}`, `{where}`, `latestPolicySql`, `rowGuard`, `opb_nav_serving_source.json`
     `ev_fence_sql`) is extracted directly from production source / AST (never hand-copied).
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
    "ml-controller/services/r33_switch.py",
)

BATCH1_ALL_FILES: tuple[str, ...] = BATCH1_TS_FILES + BATCH1_PY_FILES

# Explicit identity-exclusion log (verified via tools/release/release.py classify):
# - worker/src/lib/riskChecks/p7Streak.ts -> in nativePaperJobMain.ts TS closure (NATIVE_INPUT)
# - ml-controller/services/active8_nav_adoption.py -> in l3_inference_source_identity (L3)
BATCH1_EXCLUDED_NEW_GRANT_FILES: tuple[str, ...] = (
    "worker/src/lib/riskChecks/p7Streak.ts",
    "ml-controller/services/active8_nav_adoption.py",
)

# CR r1 F1 ratchet: ANY non-domain SQL extracted from the 13 Batch 1 files MUST be explicitly
# listed here with a rationale. Any unlisted non-domain or unclassified SQL fails offline CI RED.
BATCH1_NON_DOMAIN_ALLOWLIST: tuple[dict[str, str], ...] = (
    {
        "file": "ml-controller/services/active8_nav_baseline.py",
        "sql_contains": "SELECT 'model_artifact_registry' AS source_table,",
        "rationale": "String prefix match check (`sql.startswith(...)`) filtering legacy 5-table union snapshots; never executed as a SQL query.",
    },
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
) -> tuple[dict[str, dict[str, Any]], list[dict[str, str]], list[dict[str, str]]]:
    """Return `(inventory_map, allowlisted_non_domain, unclassified)` for `rel_path`."""
    fpath = repo_root / rel_path
    txt = fpath.read_text(encoding="utf-8-sig")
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
    return out, allowlisted_non_domain, unclassified


def audit_batch1_non_domain_sql(repo_root: Path = REPO_ROOT) -> list[str]:
    """CR r1 F1 ratchet: verify 0 unclassified SQL and 100% allowlisted non-domain SQL across Batch 1."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    errors: list[str] = []
    for rel in BATCH1_ALL_FILES:
        _, non_dom, unclass = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        for item in unclass:
            errors.append(f"unclassified_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
        for item in non_dom:
            matched = any(
                e["file"] == item["file"] and e["sql_contains"] in item["sql"] and e.get("rationale", "").strip()
                for e in BATCH1_NON_DOMAIN_ALLOWLIST
            )
            if not matched:
                errors.append(f"unallowlisted_non_domain_sql:{item['file']}::{item['function']}:{item['sql'][:120]}")
    return errors


# ---------------------------------------------------------------------------
# 2. Deterministic TS constant & pure builder extractor (stdlib-only)
# ---------------------------------------------------------------------------

_TS_CONST_STR_RE = re.compile(
    r"(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(`(?:\\.|[^`])*`|'(?:\\.|[^'])*'|\"(?:\\.|[^\"])*\")",
    re.DOTALL,
)
_TS_CONST_ALIAS_RE = re.compile(
    r"(?:export\s+)?const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:;|$)",
    re.MULTILINE,
)
_TS_CONST_CALL_RE = re.compile(
    r"export\s+const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*([A-Za-z_][A-Za-z0-9_]*)\(([^)]*)\)",
)
_TS_STRING_ARRAY_RE = re.compile(
    r"export\s+const\s+([A-Za-z_][A-Za-z0-9_]*)\s*=\s*\[([\s\S]*?)\]\s*as\s+const",
)
_TS_FN_RETURN_TEMPLATE_RE = re.compile(
    r"(?:export\s+)?function\s+([A-Za-z_][A-Za-z0-9_]*)\s*\([\s\S]*?\)[^{]*\{([\s\S]*?)\n\}",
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


def _extract_ts_exports(
    rel_path: str,
    repo_root: Path = REPO_ROOT,
    imported_consts: dict[str, str] | None = None,
) -> tuple[dict[str, str], dict[str, list[str]], dict[str, str]]:
    src = (repo_root / rel_path).read_text(encoding="utf-8-sig")
    consts: dict[str, str] = dict(imported_consts or {})
    for m in _TS_CONST_STR_RE.finditer(src):
        name = m.group(1)
        val = _decode_ts_literal(m.group(2))
        consts[name] = val

    # Resolve simple constant re-export aliases (`export const A = B`)
    for _ in range(3):
        for m in _TS_CONST_ALIAS_RE.finditer(src):
            lhs, rhs = m.group(1), m.group(2)
            if rhs in consts and lhs not in consts:
                consts[lhs] = consts[rhs]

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


def _extract_ts_nested_type_map(src: str, const_name: str) -> dict[str, dict[str, str]]:
    """Parse `export const NAME = { tableA: { col1: 'TEXT', ... }, ... } as const` from TS source."""
    m = re.search(rf"export\s+const\s+{re.escape(const_name)}\s*=\s*\{{([\s\S]*?)\}}\s*as\s+const", src)
    if not m:
        raise ValueError(f"Could not extract nested type map {const_name}")
    body = m.group(1)
    result: dict[str, dict[str, str]] = {}
    for tbl_m in re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)\s*:\s*\{([\s\S]*?)\}", body):
        tname = tbl_m.group(1)
        cols: dict[str, str] = {}
        for col_m in re.finditer(r"([A-Za-z_][A-Za-z0-9_]*)\s*:\s*'([^']+)'", tbl_m.group(2)):
            cols[col_m.group(1)] = col_m.group(2)
        result[tname] = cols
    if not result:
        raise ValueError(f"Empty nested type map {const_name}")
    return result


def _eval_ts_builder_template(fn_body: str, replacements: dict[str, str]) -> str:
    matches = re.findall(r"return\s*`([\s\S]*?)`", fn_body)
    if not matches:
        raise ValueError("Could not locate return template literal in TS builder")
    return _resolve_ts_template(matches[-1], replacements)


# ---------------------------------------------------------------------------
# 3. CR r1 F5: Direct source extractors for ALL dynamic D1 SQL fragments
# ---------------------------------------------------------------------------

def extract_batch1_source_fragments(repo_root: Path = REPO_ROOT) -> dict[str, str]:
    """Extract every dynamic D1 SQL fragment directly from production source (ZERO hand-copied SQL)."""
    fragments: dict[str, str] = {}

    # 1. expectedReturnPointerSemanticGuard.ts: cursorSql + historyReferences predicate
    erg_src = (repo_root / "worker/src/lib/expectedReturnPointerSemanticGuard.ts").read_text(encoding="utf-8-sig")
    cursor_m = re.search(r"const\s+cursorSql\s*=\s*cursor\s*\?\s*`([\s\S]*?)`\s*:\s*''", erg_src)
    if not cursor_m:
        raise ValueError("Could not extract cursorSql from expectedReturnPointerSemanticGuard.ts")
    fragments["expected_return.cursor_sql"] = cursor_m.group(1)

    hist_m = re.search(
        r"historyReferences\.map\(\(reference\)\s*=>\s*`([\s\S]*?)`\)\.join\(' OR '\)",
        erg_src,
    )
    if not hist_m:
        raise ValueError("Could not extract historyReferences predicate template from expectedReturnPointerSemanticGuard.ts")
    fragments["expected_return.history_ref_item_template"] = hist_m.group(1)

    # 2. opb_nav_serving_source.json: ev_fence_sql
    serving_source = json.loads(
        (repo_root / "ml-controller/services/opb_nav_serving_source.json").read_text(encoding="utf-8-sig")
    )
    ev_fence = serving_source.get("ev_fence_sql")
    if not isinstance(ev_fence, str) or not ev_fence.strip():
        raise ValueError("Missing ev_fence_sql in ml-controller/services/opb_nav_serving_source.json")
    fragments["opb_nav.ev_fence_sql"] = ev_fence

    # 3. strategyAtomicNavAdoption.ts: latestPolicySql + rowGuard predicate
    atom_src = (repo_root / "worker/src/lib/strategyAtomicNavAdoption.ts").read_text(encoding="utf-8-sig")
    latest_pol_m = re.search(r"const\s+latestPolicySql\s*=\s*`([\s\S]*?)`", atom_src)
    if not latest_pol_m:
        raise ValueError("Could not extract latestPolicySql from strategyAtomicNavAdoption.ts")
    fragments["strategy_atomic_nav.latest_policy_sql"] = latest_pol_m.group(1)
    row_guard_m = re.search(
        r"function\s+rowGuard\([\s\S]*?db\.prepare\(`([\s\S]*?)`\)",
        atom_src,
    )
    if not row_guard_m:
        raise ValueError("Could not extract rowGuard SQL from strategyAtomicNavAdoption.ts")
    fragments["strategy_atomic_nav.row_guard_template"] = row_guard_m.group(1)

    # 4. model_artifact_registry.py: AST extraction of evidence_reference, list_artifact_registry where clauses,
    #    list_champion_pointers where clause, and upsert_artifact_record conflict clauses
    mar_src = (repo_root / "ml-controller/services/model_artifact_registry.py").read_text(encoding="utf-8-sig")
    mar_tree = ast.parse(mar_src, filename="ml-controller/services/model_artifact_registry.py")
    mar_funcs = {
        node.name: node
        for node in mar_tree.body
        if isinstance(node, ast.FunctionDef)
    }

    # 4a. evidence_reference inside run_active8_ensemble_bundle_promotion_controller
    ev_ref_val: str | None = None
    bundle_fn = mar_funcs.get("run_active8_ensemble_bundle_promotion_controller")
    if bundle_fn is not None:
        for node in ast.walk(bundle_fn):
            if (
                isinstance(node, ast.Assign)
                and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id == "evidence_reference"
                and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
            ):
                ev_ref_val = node.value.value
                break
    if not ev_ref_val:
        raise ValueError("Could not extract evidence_reference from model_artifact_registry.py via AST")
    fragments["model_artifact_registry.evidence_reference"] = ev_ref_val

    # 4b. list_artifact_registry where.append(...) predicates via AST
    list_art_fn = mar_funcs.get("list_artifact_registry")
    where_preds: list[str] = []
    if list_art_fn is not None:
        for node in ast.walk(list_art_fn):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "where"
                and node.func.attr == "append"
                and len(node.args) == 1
                and isinstance(node.args[0], ast.Constant)
                and isinstance(node.args[0].value, str)
            ):
                where_preds.append(node.args[0].value)
    if len(where_preds) < 2:
        raise ValueError(f"Could not extract list_artifact_registry where.append predicates via AST: {where_preds}")
    fragments["model_artifact_registry.list_artifact_registry_where_model_state"] = (
        f"WHERE {where_preds[0]} AND {where_preds[1]}"
    )

    # 4c. list_champion_pointers `where = "WHERE ..."` via AST
    list_ptr_fn = mar_funcs.get("list_champion_pointers")
    ptr_where_val: str | None = None
    if list_ptr_fn is not None:
        for node in ast.walk(list_ptr_fn):
            if (
                isinstance(node, ast.Assign)
                and len(node.targets) == 1
                and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id == "where"
                and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
                and node.value.value.startswith("WHERE ")
            ):
                ptr_where_val = node.value.value
                break
    if not ptr_where_val:
        raise ValueError("Could not extract list_champion_pointers where clause via AST")
    fragments["model_artifact_registry.list_champion_pointers_where"] = ptr_where_val

    # 4d. upsert_artifact_record conflict_clause (mutable & immutable) via AST
    upsert_fn = mar_funcs.get("upsert_artifact_record")
    mutable_cc: str | None = None
    immutable_cc: str | None = None
    if upsert_fn is not None:
        for node in ast.walk(upsert_fn):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                s = node.value.strip()
                if "ON CONFLICT(artifact_id) DO UPDATE SET" in s:
                    mutable_cc = s
                elif s == "ON CONFLICT(artifact_id) DO NOTHING":
                    immutable_cc = s
    if not mutable_cc or not immutable_cc:
        raise ValueError("Could not extract upsert_artifact_record ON CONFLICT clauses via AST")
    fragments["model_artifact_registry.upsert_conflict_mutable"] = mutable_cc
    fragments["model_artifact_registry.upsert_conflict_immutable"] = immutable_cc

    return fragments


# ---------------------------------------------------------------------------
# 4. Stdlib-only Python AST constant & pure builder extractor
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
            fn_mod = ast.Module(body=[stmt], type_ignores=[])
            ns: dict[str, Any] = dict(consts)
            exec(compile(fn_mod, rel_path, "exec"), ns)  # noqa: S102
            builders[stmt.name] = ns[stmt.name]

    return consts, builders


def _load_ts_exports_all(repo_root: Path = REPO_ROOT) -> dict[str, tuple[dict[str, str], dict[str, list[str]], dict[str, str]]]:
    """Load TS exports respecting cross-file imports (`opbNavRetirement.ts` imports from `opbNavPublication.ts`)."""
    out: dict[str, tuple[dict[str, str], dict[str, list[str]], dict[str, str]]] = {}
    pub_rel = "worker/src/lib/opbNavPublication.ts"
    out[pub_rel] = _extract_ts_exports(pub_rel, repo_root)
    pub_consts = out[pub_rel][0]
    for rel in BATCH1_TS_FILES:
        if rel == pub_rel:
            continue
        imported = pub_consts if rel == "worker/src/lib/opbNavRetirement.ts" else None
        out[rel] = _extract_ts_exports(rel, repo_root, imported_consts=imported)
    return out


# ---------------------------------------------------------------------------
# 5. Exact 1:1 mapping from all 149 inventory statement_keys -> production PG SQL
# ---------------------------------------------------------------------------

def load_all_batch1_dual_sql(repo_root: Path = REPO_ROOT) -> dict[str, Batch1DualSql]:
    """Load 100% of all 149 Batch 1 `(d1_sql, pg_sql)` pairs directly from production sources."""
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)

    d1_by_file: dict[str, dict[str, dict[str, Any]]] = {}
    for rel in BATCH1_ALL_FILES:
        m, _, _ = _extract_file_d1_inventory_map(rel, tables_by_domain, domains_by_table, repo_root)
        d1_by_file[rel] = m

    ts_exports = _load_ts_exports_all(repo_root)
    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in BATCH1_PY_FILES}
    frags = extract_batch1_source_fragments(repo_root)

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
        .replace("${servingSource.ev_fence_sql}", frags["opb_nav.ev_fence_sql"])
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

    # ---- File 4: worker/src/lib/opbNavPublication.ts (14 stmts — incl. F1 #1 guard at line 203!) ----
    f = "worker/src/lib/opbNavPublication.ts"
    c, _, _ = ts_exports[f]
    d1_ev_ctx_guard = d1_by_file[f]["learning:read:9c1b0438432adff7"]["raw_sql"].replace(
        "${EV_FENCE}", frags["opb_nav.ev_fence_sql"]
    )
    add(
        f,
        "learning:read:9c1b0438432adff7",
        "OPB_NAV_PUB_GUARD_EV_CONTEXT_PG_SQL",
        c["OPB_NAV_PUB_GUARD_EV_CONTEXT_PG_SQL"],
        d1_sql_override=d1_ev_ctx_guard,
        is_guard_abort=True,
    )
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
    d1_reg_in = d1_by_file[f]["learning:read:deb43cdc3c2113b0"]["raw_sql"].replace("${placeholders}", "?, ?")
    pg_reg_in = _eval_ts_builder_template(fns["buildExpectedReturnRegistryByIdsPgSql"], {"placeholders": "$1, $2"})
    add(f, "learning:read:deb43cdc3c2113b0", "buildExpectedReturnRegistryByIdsPgSql", pg_reg_in, d1_sql_override=d1_reg_in)
    d1_pay_in = d1_by_file[f]["learning:read:a3a5f77949028bcc"]["raw_sql"].replace("${placeholders}", "?, ?")
    pg_pay_in = _eval_ts_builder_template(fns["buildExpectedReturnPayloadsByIdsPgSql"], {"placeholders": "$1, $2"})
    add(f, "learning:read:a3a5f77949028bcc", "buildExpectedReturnPayloadsByIdsPgSql", pg_pay_in, d1_sql_override=d1_pay_in)

    # F5: instantiate historyReferences predicate directly from extracted TS source template!
    hist_item_tmpl = frags["expected_return.history_ref_item_template"]
    d1_hist_open = hist_item_tmpl.replace("${reference.open ? '' : 'NOT '}", "")
    d1_hist_closed = hist_item_tmpl.replace("${reference.open ? '' : 'NOT '}", "NOT ")
    d1_hist_refs_raw = d1_by_file[f]["learning:read:abfd71467f883666"]["raw_sql"]
    d1_hist_refs = re.sub(
        r"\$\{historyReferences\.map\([\s\S]*?\.join\(' OR '\)\}",
        f"{d1_hist_open} OR {d1_hist_closed}",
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

    # ---- File 8: worker/src/lib/strategyAtomicNavAdoption.ts (11 stmts — incl. F1 #3/#4/#5!) ----
    f = "worker/src/lib/strategyAtomicNavAdoption.ts"
    c, _, fns = ts_exports[f]
    atom_src = (repo_root / f).read_text(encoding="utf-8-sig")
    atom_col_types = _extract_ts_nested_type_map(atom_src, "STRATEGY_ATOMIC_NAV_ROW_GUARD_COLUMN_TYPES")
    # F1 #3: rowGuard on strategy_spec_registry (policy_history table also tested via secondary variant!)
    reg_sample_keys = ("strategy_id", "version", "name")
    d1_atom_row_guard = (
        d1_by_file[f]["learning:read:771588db16be5ac5"]["raw_sql"]
        .replace("${table}", "strategy_spec_registry")
        .replace("${keys.map(key => `${key} IS ?`).join(' AND ')}", " AND ".join(f"{k} IS ?" for k in reg_sample_keys))
    )
    pg_atom_row_guard = _eval_ts_builder_template(
        fns["buildStrategyAtomicNavRowGuardPgSql"],
        {
            "table": "strategy_spec_registry",
            "predicates": " AND ".join(
                f"{k} IS NOT DISTINCT FROM ${i + 1}::{atom_col_types['strategy_spec_registry'][k]}"
                for i, k in enumerate(reg_sample_keys)
            ),
        },
    )
    add(
        f,
        "learning:read:771588db16be5ac5",
        "buildStrategyAtomicNavRowGuardPgSql(strategy_spec_registry)",
        pg_atom_row_guard,
        d1_sql_override=d1_atom_row_guard,
        is_guard_abort=True,
    )
    # F1 #4 & #5: latestPolicySql checksum guards (lines 111 & 127) resolved from source latestPolicySql!
    latest_checksum_sql = frags["strategy_atomic_nav.latest_policy_sql"].replace("SELECT *", "SELECT checksum")
    for sk, sym in (
        ("learning:read:88b4d9f169a0d5f9", "STRATEGY_ATOMIC_NAV_GUARD_LATEST_POLICY_PG_SQL"),
        ("learning:read:971d97627a7a1e73", "STRATEGY_ATOMIC_NAV_GUARD_NEW_POLICY_CURRENT_PG_SQL"),
    ):
        d1_pol_guard = d1_by_file[f][sk]["raw_sql"].replace(
            "${latestPolicySql.replace('SELECT *', 'SELECT checksum')}",
            latest_checksum_sql,
        )
        add(f, sk, sym, c[sym], d1_sql_override=d1_pol_guard, is_guard_abort=True)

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

    # ---- File 11: ml-controller/services/model_artifact_registry.py (31 stmts) ----
    f = "ml-controller/services/model_artifact_registry.py"
    pc, pb = py_exports[f]
    mar_src = (repo_root / f).read_text(encoding="utf-8-sig")
    add(
        f,
        "learning:write:156c81c2d5ea1841",
        "MODEL_ARTIFACT_UPSERT_MUTABLE_PG_SQL",
        pc["MODEL_ARTIFACT_UPSERT_MUTABLE_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:write:156c81c2d5ea1841"]["raw_sql"].replace(
            "{conflict_clause}", frags["model_artifact_registry.upsert_conflict_mutable"]
        ),
    )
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
    # F5: extracted directly from list_artifact_registry AST!
    add(
        f,
        "learning:read:b5e00bd52e13cd7f",
        "build_list_artifact_registry_pg_sql",
        pb["build_list_artifact_registry_pg_sql"](has_model_name=True, has_state=True),
        d1_sql_override=d1_by_file[f]["learning:read:b5e00bd52e13cd7f"]["raw_sql"].replace(
            "{sql_where}", frags["model_artifact_registry.list_artifact_registry_where_model_state"]
        ),
    )
    add(
        f,
        "learning:read:01184e299e05f20a",
        "build_list_artifacts_by_ids_pg_sql",
        pb["build_list_artifacts_by_ids_pg_sql"](2),
        d1_sql_override=d1_by_file[f]["learning:read:01184e299e05f20a"]["raw_sql"].replace("{placeholders}", "?, ?"),
    )
    # F5: extracted directly from list_champion_pointers AST!
    add(
        f,
        "learning:read:159ee222d4a1d856",
        "MODEL_CHAMPION_POINTERS_LIST_BY_MODEL_PG_SQL",
        pc["MODEL_CHAMPION_POINTERS_LIST_BY_MODEL_PG_SQL"],
        d1_sql_override=d1_by_file[f]["learning:read:159ee222d4a1d856"]["raw_sql"].replace(
            "{where}", frags["model_artifact_registry.list_champion_pointers_where"]
        ),
    )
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

    # F5: evidence_reference extracted directly via AST (ZERO hand-copied SQL!)
    ev_ref_d1 = frags["model_artifact_registry.evidence_reference"]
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

    # precheck_active8_ensemble_bundle_promotion reads + the `reinstate=True` UPDATEs
    for sk, sym in (
        ("learning:read:24f0bad211332ba7", "ACTIVE8_ENSEMBLE_POINTER_SINGLETON_PG_SQL"),
        ("learning:read:5d0a8cbd6829f661", "ACTIVE8_ENSEMBLE_ARTIFACT_STATE_BY_ID_PG_SQL"),
        ("learning:write:0612d80e6e927126", "ACTIVE8_BUNDLE_REINSTATE_BASE_ARTIFACT_PG_SQL"),
        ("learning:write:26dbdee01bf7f992", "ACTIVE8_BUNDLE_REINSTATE_ENSEMBLE_PG_SQL"),
    ):
        add(f, sk, sym, pc[sym])
    for sk, builder in (
        ("learning:read:c052cdcf806e84ca", "build_model_champion_pointers_by_models_pg_sql"),
        ("learning:read:dca8bdd0b00f7db4", "build_active8_bundle_artifacts_by_ids_pg_sql"),
    ):
        add(f, sk, builder, pb[builder](2), d1_sql_override=d1_by_file[f][sk]["raw_sql"].replace("{placeholders}", "?,?"))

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

    # ---- File 14: ml-controller/services/r33_switch.py (6 stmts) ----
    f = "ml-controller/services/r33_switch.py"
    pc, _ = py_exports[f]
    for sk, sym in (
        ("learning:read:445a9c8013323407", "R33_SWITCH_ENSEMBLE_POINTER_PG_SQL"),
        ("learning:read:c304b44a97926648", "R33_SWITCH_ENSEMBLE_ARTIFACT_BY_ID_PG_SQL"),
        ("learning:read:fb4615e87d9ab5f6", "R33_SWITCH_ENSEMBLE_ARTIFACT_BY_ID_PG_SQL"),
        ("learning:read:3fa62a1a6d995454", "R33_SWITCH_CHAMPION_POINTERS_PG_SQL"),
        ("learning:read:f517af6ba2b9e143", "R33_SWITCH_RELEASE_REGISTRY_PG_SQL"),
        ("learning:write:18e8f942a038ecd0", "R33_SWITCH_DELETE_CANDIDATE_PG_SQL"),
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
    """Additional PG-native SQL variants for multi-branch dynamic statements and reused JSON SQL
    (all extracted directly from production sources — ZERO hand-copied SQL fragments)."""
    ts_exports = _load_ts_exports_all(repo_root)
    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in BATCH1_PY_FILES}
    tables_by_domain, domains_by_table = inv.load_all_domain_tables(repo_root)
    frags = extract_batch1_source_fragments(repo_root)

    d1_erg, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/expectedReturnPointerSemanticGuard.ts",
        tables_by_domain,
        domains_by_table,
        repo_root,
    )
    d1_mar, _, _ = _extract_file_d1_inventory_map(
        "ml-controller/services/model_artifact_registry.py",
        tables_by_domain,
        domains_by_table,
        repo_root,
    )
    d1_atom, _, _ = _extract_file_d1_inventory_map(
        "worker/src/lib/strategyAtomicNavAdoption.ts",
        tables_by_domain,
        domains_by_table,
        repo_root,
    )

    out: dict[str, Batch1DualSql] = {}

    # Variant 1: expectedReturnPointerSemanticGuard cursor-paginated next page (F5: cursorSql from source!)
    f_erg = "worker/src/lib/expectedReturnPointerSemanticGuard.ts"
    c_erg, _, _ = ts_exports[f_erg]
    d1_next = d1_erg["learning:read:5a5efe782e04fe84"]["raw_sql"].replace(
        "${cursorSql}",
        frags["expected_return.cursor_sql"],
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

    # Variant 2: model_artifact_registry immutable upsert (F5: ON CONFLICT DO NOTHING from AST!)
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
            "{conflict_clause}", frags["model_artifact_registry.upsert_conflict_immutable"]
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

    # Variant 4: model_artifact_registry bundle pointer upsert with evidence subquery ref (F5: AST!)
    out["variant:model_artifact_registry.bundle_pointer_ref"] = Batch1DualSql(
        statement_key="variant:model_artifact_registry.bundle_pointer_ref",
        domain="learning",
        file=f_mar,
        function="run_active8_ensemble_bundle_promotion_controller",
        symbol="ACTIVE8_BUNDLE_UPSERT_POINTER_REF_PG_SQL",
        direction="write",
        d1_sql=d1_mar["learning:write:03d71fd5173703d0"]["raw_sql"].replace(
            "{evidence}", frags["model_artifact_registry.evidence_reference"]
        ),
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

    # Variant 6 (F1 #2): opbNavPublication.ts:48, 176, 269 db.prepare(EV_FENCE) reusing shared constant!
    f_pub = "worker/src/lib/opbNavPublication.ts"
    c_pub, _, _ = ts_exports[f_pub]
    out["variant:opb_nav_publication.serving_ev_fence"] = Batch1DualSql(
        statement_key="variant:opb_nav_publication.serving_ev_fence",
        domain="learning",
        file=f_pub,
        function="readOpbComparisonSource|commitOpbNavChampion|projectOpbNavChampion",
        symbol="OPB_NAV_SERVING_EV_FENCE_PG_SQL",
        direction="read",
        d1_sql=frags["opb_nav.ev_fence_sql"],
        pg_sql=c_pub["OPB_NAV_SERVING_EV_FENCE_PG_SQL"],
        dynamic=False,
    )

    # Variant 7 (F1 #3): strategyAtomicNavAdoption.ts rowGuard on strategy_production_policy_history_v1
    # (exercises INTEGER/BIGINT `version` + nullable TEXT `base_weight_run_id`!)
    f_atom = "worker/src/lib/strategyAtomicNavAdoption.ts"
    _, _, fns_atom = ts_exports[f_atom]
    atom_src = (repo_root / f_atom).read_text(encoding="utf-8-sig")
    atom_col_types = _extract_ts_nested_type_map(atom_src, "STRATEGY_ATOMIC_NAV_ROW_GUARD_COLUMN_TYPES")
    pol_keys = ("policy_id", "knowledge_cutoff_date", "version", "base_weight_run_id", "checksum")
    d1_pol_row_guard = (
        d1_atom["learning:read:771588db16be5ac5"]["raw_sql"]
        .replace("${table}", "strategy_production_policy_history_v1")
        .replace("${keys.map(key => `${key} IS ?`).join(' AND ')}", " AND ".join(f"{k} IS ?" for k in pol_keys))
    )
    pg_pol_row_guard = _eval_ts_builder_template(
        fns_atom["buildStrategyAtomicNavRowGuardPgSql"],
        {
            "table": "strategy_production_policy_history_v1",
            "predicates": " AND ".join(
                f"{k} IS NOT DISTINCT FROM ${i + 1}::{atom_col_types['strategy_production_policy_history_v1'][k]}"
                for i, k in enumerate(pol_keys)
            ),
        },
    )
    out["variant:strategy_atomic_nav.row_guard_policy_history"] = Batch1DualSql(
        statement_key="variant:strategy_atomic_nav.row_guard_policy_history",
        domain="learning",
        file=f_atom,
        function="rowGuard",
        symbol="buildStrategyAtomicNavRowGuardPgSql(strategy_production_policy_history_v1)",
        direction="read",
        d1_sql=d1_pol_row_guard,
        pg_sql=pg_pol_row_guard,
        dynamic=True,
        is_guard_abort=True,
    )

    return out


def load_batch1_lock_sql(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Return `{lock_key: (source_file, pg_lock_sql)}` for all standalone SPEC concurrency locks
    and named `SET LOCAL lock_timeout = '5s'` constants."""
    ts_exports = _load_ts_exports_all(repo_root)
    py_exports = {rel: _extract_py_pg_exports(rel, repo_root) for rel in BATCH1_PY_FILES}
    return {
        "lock:opb_nav_publication.timeout": (
            "worker/src/lib/opbNavPublication.ts",
            ts_exports["worker/src/lib/opbNavPublication.ts"][0]["OPB_NAV_LOCK_TIMEOUT_PG_SQL"],
        ),
        "lock:opb_nav_publication.owner": (
            "worker/src/lib/opbNavPublication.ts",
            ts_exports["worker/src/lib/opbNavPublication.ts"][0]["OPB_NAV_OWNER_LOCK_PG_SQL"],
        ),
        "lock:opb_nav_publication.candidate_for_update": (
            "worker/src/lib/opbNavPublication.ts",
            ts_exports["worker/src/lib/opbNavPublication.ts"][0]["OPB_NAV_PUB_LOCK_CANDIDATE_PG_SQL"],
        ),
        "lock:opb_nav_retirement.timeout": (
            "worker/src/lib/opbNavRetirement.ts",
            ts_exports["worker/src/lib/opbNavRetirement.ts"][0]["OPB_NAV_RETIREMENT_LOCK_TIMEOUT_PG_SQL"],
        ),
        "lock:opb_nav_retirement.owner": (
            "worker/src/lib/opbNavRetirement.ts",
            ts_exports["worker/src/lib/opbNavRetirement.ts"][0]["OPB_NAV_RETIREMENT_LOCK_OWNER_PG_SQL"],
        ),
        "lock:strategy_atomic_nav_adoption.timeout": (
            "worker/src/lib/strategyAtomicNavAdoption.ts",
            ts_exports["worker/src/lib/strategyAtomicNavAdoption.ts"][0]["STRATEGY_ATOMIC_NAV_LOCK_TIMEOUT_PG_SQL"],
        ),
        "lock:strategy_atomic_nav_adoption.policy": (
            "worker/src/lib/strategyAtomicNavAdoption.ts",
            ts_exports["worker/src/lib/strategyAtomicNavAdoption.ts"][0]["STRATEGY_ATOMIC_NAV_LOCK_PG_SQL"],
        ),
        "lock:strategy_route_nav_adoption.timeout": (
            "worker/src/lib/strategyRouteNavAdoption.ts",
            ts_exports["worker/src/lib/strategyRouteNavAdoption.ts"][0]["STRATEGY_ROUTE_NAV_LOCK_TIMEOUT_PG_SQL"],
        ),
        "lock:strategy_route_nav_adoption.head": (
            "worker/src/lib/strategyRouteNavAdoption.ts",
            ts_exports["worker/src/lib/strategyRouteNavAdoption.ts"][0]["STRATEGY_ROUTE_NAV_LOCK_HEAD_PG_SQL"],
        ),
        "lock:strategy_route_calibration.timeout": (
            "worker/src/lib/strategyRouteCalibration.ts",
            ts_exports["worker/src/lib/strategyRouteCalibration.ts"][0]["STRATEGY_ROUTE_CALIBRATION_LOCK_TIMEOUT_PG_SQL"],
        ),
        "lock:strategy_route_calibration.head": (
            "worker/src/lib/strategyRouteCalibration.ts",
            ts_exports["worker/src/lib/strategyRouteCalibration.ts"][0]["STRATEGY_ROUTE_CALIBRATION_LOCK_HEAD_PG_SQL"],
        ),
        "lock:paired_nav_sequential_state.timeout": (
            "ml-controller/services/paired_nav_sequential_state.py",
            py_exports["ml-controller/services/paired_nav_sequential_state.py"][0]["PAIRED_NAV_SEQ_LOCK_TIMEOUT_PG_SQL"],
        ),
        "lock:paired_nav_sequential_state.nominations": (
            "ml-controller/services/paired_nav_sequential_state.py",
            py_exports["ml-controller/services/paired_nav_sequential_state.py"][0]["PAIRED_NAV_SEQ_LOCK_NOMINATIONS_PG_SQL"],
        ),
        "lock:paired_nav_sequential_state.assessment_pair": (
            "ml-controller/services/paired_nav_sequential_state.py",
            py_exports["ml-controller/services/paired_nav_sequential_state.py"][0]["PAIRED_NAV_SEQ_LOCK_ASSESSMENT_PAIR_PG_SQL"],
        ),
        "lock:model_artifact_registry.timeout": (
            "ml-controller/services/model_artifact_registry.py",
            py_exports["ml-controller/services/model_artifact_registry.py"][0]["MODEL_PROMOTION_LOCK_TIMEOUT_PG_SQL"],
        ),
        "lock:model_artifact_registry.model_promotion": (
            "ml-controller/services/model_artifact_registry.py",
            py_exports["ml-controller/services/model_artifact_registry.py"][0]["MODEL_PROMOTION_OWNER_LOCK_PG_SQL"],
        ),
        "lock:model_artifact_registry.active8_bundle": (
            "ml-controller/services/model_artifact_registry.py",
            py_exports["ml-controller/services/model_artifact_registry.py"][0]["ACTIVE8_BUNDLE_PROMOTION_LOCK_PG_SQL"],
        ),
    }


def build_batch1_sha_lock_entries(repo_root: Path = REPO_ROOT) -> dict[str, tuple[str, str]]:
    """Build deterministic `(d1_sql, pg_sql)` pairs for SPEC #7 SHA-256 lockfile verification."""
    cat = load_all_batch1_dual_sql(repo_root)
    variants = load_batch1_secondary_variants(repo_root)
    locks = load_batch1_lock_sql(repo_root)
    frags = extract_batch1_source_fragments(repo_root)

    entries: dict[str, tuple[str, str]] = {}
    for sk, spec in {**cat, **variants}.items():
        entries[sk] = (spec.d1_sql, spec.pg_sql)
    for lk, (src_file, pg_sql) in locks.items():
        entries[lk] = (src_file, pg_sql)
    for fk, frag_sql in frags.items():
        entries[f"fragment:{fk}"] = (frag_sql, "")
    return entries
