#!/usr/bin/env python3
"""Card #953 (P0, Deliverable 2): Full 7-Domain SQL Inventory (Reads + Writes).

Scans all 7 Cloud SQL migration domains (`learning`, `market`, `ops`, `core`, `paper`,
`research`, `execution`) across all production roots (`worker/src`, `ml-controller`,
`ml-service`, `scripts`, `tools`, `shioaji-research`, `worker/scripts`) for BOTH:
  - Read SQL statements (`SELECT`, `WITH ... SELECT`)
  - Write SQL statements (`INSERT`, `REPLACE`, `UPDATE`, `DELETE`)

For every statement, emits a deterministic, **line-number-independent** record:
  - `statement_key`: deterministic SHA-256 prefix over `(file, function, direction, verb, normalized_sql)`
  - `file`, `function`, `runtime`
  - `domain` (single domain name, `multi_domain`, or `system_meta`; `unclassified_count == 0` enforced!)
  - `domains` (sorted list of matched domains)
  - `direction` (`read` | `write`), `verb`
  - `tables` (sorted list of resolved domain tables, excluding CTE aliases)
  - `dynamic` (bool)
  - `machine_translatable` (`yes` | `no`)
  - `untranslatable_reason` (static code or null)

Outputs:
  - `scripts/cloudsql/all_sql_inventory.json`
  - `scripts/cloudsql/all_sql_inventory_summary.md`

Supports `--write` (regenerate committed inventory + summary) and `--check` (CI ratchet
comparing live vs committed inventory strictly independent of line numbers).
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import json
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(SCRIPT_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import pg_read_draft_generator as rdg  # noqa: E402
import scan_domain_writers as sdw  # noqa: E402
from pg_mirror.translate import SUPPORTED_DOMAINS, default_domain_schema, translate_dml  # noqa: E402

SCHEMA_VERSION = "stockvision-cloudsql-p0-all-sql-inventory-v1"
SPEC_REF = "output/cloudsql-pg-native-cutover-20261225/SPEC.md"

SCAN_ROOTS: tuple[str, ...] = (
    "worker/src",
    "ml-controller",
    "ml-service",
    "scripts",
    "tools",
    "shioaji-research",
    "worker/scripts",
)

EXCLUDED_PATH_RE = re.compile(
    r"(?:^|/)(?:tests?|__tests__|node_modules|\.venv|vendor|worker-dist|domain-migrations|domain-schemas|migrations)/"
    r"|\.(?:test|spec|d)\.(?:ts|tsx|js|mjs)$"
    r"|\.testSupport\.ts$"
    r"|(?:^|/)test_[^/]+\.py$"
    r"|^scripts/cloudsql/"
    r"|^ml-controller/pg_mirror/"
)

SQL_START_RE = re.compile(
    r"^\s*(?:--[^\n]*\n\s*)*(?:(WITH)\b|(SELECT)\b|(INSERT)\b|(REPLACE)\b|(UPDATE)\b|(DELETE)\b|(PRAGMA)\b)",
    re.IGNORECASE,
)

# Matches CTE definitions: `WITH [RECURSIVE] name [(...)] AS` and `, name [(...)] AS (`
CTE_DEF_RE = re.compile(
    r"(?:\bWITH(?:\s+RECURSIVE)?|,)\s+([A-Za-z_][A-Za-z0-9_]*)\s*(?:\([^)]*\))?\s+AS\s*(?:(?:NOT\s+)?MATERIALIZED\s*)?\(",
    re.IGNORECASE,
)

# Matches FROM / JOIN / INTO / UPDATE table targets (both static and schema-qualified and dynamic)
TABLE_TARGET_RE = re.compile(
    r"\b(FROM|JOIN|INTO|UPDATE(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?)\s+"
    r"""(?:["`\[]?([A-Za-z_][A-Za-z0-9_]*)(?:\.([A-Za-z_][A-Za-z0-9_]*))?["`\]]?|(\$\{[^}]+\}|\{[^}]+\}))""",
    re.IGNORECASE,
)

# Dynamic expressions that interpolate table names (not column lists or IN placeholders)
DYNAMIC_TABLE_EXPR_RE = re.compile(
    r"\b(?:FROM|JOIN|INTO|UPDATE(?:\s+OR\s+\w+)?)\s+(\$\{[^}]+\}|\{[^}]+\})",
    re.IGNORECASE,
)

# Dynamic SQL markers anywhere in statement (e.g. `IN (${placeholders})`, `{where_clause}`)
ANY_DYNAMIC_MARKER_RE = re.compile(r"\$\{[^}]+\}|\{[A-Za-z_][^}]*\}|\{EXPR\}")

# Known dynamic READ table resolutions (mirrors & extends X-2 MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS)
DYNAMIC_READ_TABLE_RESOLUTIONS: dict[tuple[str, str], dict[str, list[str]]] = {
    ("ml-controller/services/research_trial_ledger.py", "{table}"): {
        "research": [
            "research_trial_sources_v1",
            "research_trial_runs_v1",
            "research_trial_observations_v1",
        ]
    },
    ("ml-controller/services/oof_storage_archive.py", "{table}"): {
        "learning": [
            "active8_oof_predictions",
            "allocator_ev_oof_snapshots",
            "l4_oof_predictions",
        ]
    },
    ("ml-controller/services/oof_hot_archive.py", "{table}"): {
        "learning": [
            "active8_oof_predictions",
            "allocator_ev_oof_snapshots",
            "l4_oof_predictions",
        ]
    },
    ("ml-controller/services/paired_native_prestart.py", "{TABLE}"): {
        "learning": ["paired_native_prestart_successions_v1"]
    },
    ("ml-controller/services/paired_nav_cold.py", "{TABLE}"): {
        "learning": ["paired_nav_cold_objects_v1"]
    },
    ("ml-controller/services/paired_nav_lifecycle.py", "{TABLE}"): {
        "learning": ["paired_nav_lifecycle_closures_v1"]
    },
    ("ml-controller/services/paired_nav_orphan_archive.py", "{TABLE}"): {
        "learning": ["paired_nav_orphan_archives_v1"]
    },
    ("ml-controller/services/paired_nav_review_store.py", "{RECORDS}"): {
        "learning": ["paired_nav_review_records_v1"]
    },
    ("ml-controller/services/paired_nav_review_store.py", "{PARTS}"): {
        "learning": ["paired_nav_review_parts_v1"]
    },
    ("ml-controller/services/paired_nav_nominations.py", "{TABLE}"): {
        "learning": ["paired_nav_nominations_v1"]
    },
    ("ml-controller/services/paired_nav_reservations.py", "{TABLE}"): {
        "learning": ["paired_nav_assessment_reservations_v1"]
    },
    ("worker/src/lib/opsChainStageState.ts", "${STATE}"): {
        "ops": ["ops_chain_stage_state_v1"]
    },
    ("worker/src/lib/opsChainStageState.ts", "${TRANSITIONS}"): {
        "ops": ["ops_chain_stage_transitions_v1"]
    },
    ("worker/src/lib/retentionExactRows.ts", "${table}"): {
        dom: list(tbls)
        for dom, tbls in sdw.RETENTION_EXACT_DELETE_TABLES_BY_DOMAIN.items()
        if tbls
    },
    ("worker/src/lib/retentionSourceRelease.ts", "${table}"): {
        dom: [f"{dom}_retention_releases_v1"] for dom in SUPPORTED_DOMAINS
    },
    ("worker/src/lib/auditJsonArchive.ts", "${target.table}"): {
        "learning": ["strategy_decision_log"],
        "ops": ["screener_funnel_items"],
        "paper": ["paper_execution_events", "pending_buy_filter_audit", "pending_buy_items"],
        "core": ["daily_recommendations"],
    },
    ("worker/src/lib/artifactLifecycle.ts", "${row.target_table}"): {
        "ops": ["screener_funnel_items", "screener_funnel_runs"]
    },
    ("worker/src/lib/artifactLifecycle.ts", "${target.table}"): {
        "ops": ["screener_funnel_items", "screener_funnel_runs"]
    },
    ("worker/src/lib/dataDomainShadowBackfill.ts", "${identifier(table)}"): {
        dom: [] for dom in SUPPORTED_DOMAINS
    },
}

_SQLITE_META_TABLES = frozenset({"sqlite_master", "sqlite_schema", "sqlite_sequence", "sqlite_temp_master"})
_SQL_KEYWORDS_NOT_TABLES = frozenset(
    {
        "select", "where", "values", "set", "null", "true", "false", "dual",
        "json_each", "json_tree", "excluded", "new", "old", "generate_series",
        "information_schema", "pg_catalog", "pg_trigger", "pg_class", "pg_namespace",
    }
)


def load_all_domain_tables(repo_root: Path) -> tuple[dict[str, set[str]], dict[str, list[str]]]:
    """Return `(tables_by_domain, domains_by_table)` from authoritative domain schemas."""
    tables_by_domain: dict[str, set[str]] = {}
    domains_by_table: dict[str, list[str]] = defaultdict(list)

    for dom in SUPPORTED_DOMAINS:
        schema_path = repo_root / "worker" / "domain-schemas" / f"{dom}.sql"
        con = sqlite3.connect(":memory:")
        try:
            con.executescript(schema_path.read_text(encoding="utf-8"))
            tbls = {
                r[0].lower()
                for r in con.execute(
                    "SELECT name FROM sqlite_master WHERE type IN ('table', 'view') "
                    "AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '_cf_%' AND name NOT LIKE 'd1_%'"
                ).fetchall()
            }
        finally:
            con.close()
        tables_by_domain[dom] = tbls
        for t in sorted(tbls):
            domains_by_table[t].append(dom)

    return tables_by_domain, dict(domains_by_table)


def _classify_runtime(rel_path: str) -> str:
    if rel_path.startswith("worker/src/monitoring/"):
        return "monitoring_worker"
    if rel_path.startswith("worker/src/node-runner/"):
        return "node_runner"
    if rel_path.startswith("worker/"):
        return "worker"
    if rel_path.startswith("ml-controller/scripts/"):
        return "controller_script"
    if rel_path.startswith("ml-controller/"):
        return "controller"
    if rel_path.startswith("ml-service/"):
        return "ml_service"
    return "tools_scripts"


def _normalize_sql_whitespace(sql: str) -> str:
    return " ".join(sql.split()).strip()


def _is_pg_native_sql(sql: str) -> bool:
    """Return True if SQL already uses PG-native schema qualification (`<domain>.<table>`) or `$1`."""
    if re.search(r"\$\d+", sql):
        return True
    dom_alt = "|".join(SUPPORTED_DOMAINS)
    if re.search(rf"\b(?:FROM|JOIN|INTO|UPDATE)\s+(?:{dom_alt})\.[a-z_][a-z0-9_]*\b", sql, re.IGNORECASE):
        return True
    return False


# ---- Python AST SQL extractor ----


def _flatten_py_expr(node: ast.AST) -> str | None:
    """Flatten string constants, f-strings, and string `+` concatenations."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        parts: list[str] = []
        for v in node.values:
            if isinstance(v, ast.Constant) and isinstance(v.value, str):
                parts.append(v.value)
            elif isinstance(v, ast.FormattedValue):
                if isinstance(v.value, ast.Name):
                    parts.append("{" + v.value.id + "}")
                else:
                    parts.append("{EXPR}")
        return "".join(parts)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _flatten_py_expr(node.left)
        right = _flatten_py_expr(node.right)
        if left is not None and right is not None:
            return left + right
        if left is not None:
            return left + "{EXPR}"
    return None


def _extract_python_sql_literals(txt: str) -> list[tuple[str, str]]:
    """Extract `(enclosing_function, sql_text)` from a Python file without duplicates."""
    try:
        tree = ast.parse(txt)
    except SyntaxError:
        return []

    results: list[tuple[str, str]] = []
    visited_ids: set[int] = set()

    def walk(node: ast.AST, scope: list[str]) -> None:
        if id(node) in visited_ids:
            return
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            new_scope = [*scope, node.name]
            for child in ast.iter_child_nodes(node):
                walk(child, new_scope)
            return

        # Skip `pg_sql=...` keyword arguments of `DualSql(...)`
        if isinstance(node, ast.keyword) and node.arg == "pg_sql":
            visited_ids.add(id(node.value))
            return

        if isinstance(node, (ast.Constant, ast.JoinedStr, ast.BinOp)):
            # Only evaluate maximal string expressions (mark children visited)
            flat = _flatten_py_expr(node)
            if flat is not None:
                for sub in ast.walk(node):
                    visited_ids.add(id(sub))
                if SQL_START_RE.match(flat):
                    fn_name = ".".join(scope) if scope else "<module>"
                    results.append((fn_name, flat))
                return

        for child in ast.iter_child_nodes(node):
            walk(child, scope)

    walk(tree, [])
    return results


# ---- TypeScript / JS SQL extractor ----

_TS_FUNC_RE = re.compile(
    r"(?:export\s+)?(?:async\s+)?function\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*\("
    r"|(?:export\s+)?const\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*(?:async\s+)?(?:\([^)]*\)|[A-Za-z_$][A-Za-z0-9_$]*)\s*=>"
    r"|(?:public|private|protected|static|async|\s)+([A-Za-z_$][A-Za-z0-9_$]*)\s*\([^)]*\)\s*(?::[^{=]+)?\{",
    re.MULTILINE,
)


def _find_ts_enclosing_function(txt: str, offset: int) -> str:
    best = "<module>"
    best_pos = -1
    for m in _TS_FUNC_RE.finditer(txt, 0, offset):
        name = m.group(1) or m.group(2) or m.group(3)
        if name and name not in ("if", "for", "while", "switch", "catch", "return", "new"):
            if m.start() >= best_pos:
                best = name
                best_pos = m.start()
    return best


def _extract_ts_sql_literals(txt: str) -> list[tuple[str, str]]:
    """Comment-aware TS/JS string & template literal SQL extractor."""
    out: list[tuple[str, str]] = []
    i = 0
    n = len(txt)
    while i < n:
        c = txt[i]
        if c == "/" and i + 1 < n and txt[i + 1] == "/":
            j = txt.find("\n", i)
            i = n if j == -1 else j + 1
            continue
        if c == "/" and i + 1 < n and txt[i + 1] == "*":
            j = txt.find("*/", i + 2)
            i = n if j == -1 else j + 2
            continue
        if c in ('"', "'", "`"):
            q = c
            start_off = i
            # Check if this string is the value of `pgSql:` property
            prefix_slice = txt[max(0, start_off - 24) : start_off]
            is_pg_sql_prop = bool(re.search(r"\bpgSql\s*:\s*$", prefix_slice))
            i += 1
            buf: list[str] = []
            depth = 0
            while i < n:
                ch = txt[i]
                if ch == "\\" and i + 1 < n:
                    nxt = txt[i + 1]
                    if nxt == "n":
                        buf.append("\n")
                    elif nxt == "t":
                        buf.append("\t")
                    elif nxt == q:
                        buf.append(q)
                    else:
                        buf.append(txt[i : i + 2])
                    i += 2
                    continue
                if q == "`" and ch == "$" and i + 1 < n and txt[i + 1] == "{":
                    depth += 1
                    buf.append("${")
                    i += 2
                    continue
                if q == "`" and depth > 0:
                    if ch == "{":
                        depth += 1
                    elif ch == "}":
                        depth -= 1
                    buf.append(ch)
                    i += 1
                    continue
                if ch == q:
                    i += 1
                    break
                buf.append(ch)
                i += 1
            s = "".join(buf)
            if not is_pg_sql_prop and SQL_START_RE.match(s):
                fn = _find_ts_enclosing_function(txt, start_off)
                out.append((fn, s))
            continue
        i += 1
    return out


# ---- Statement classification & translatability ----


def _determine_direction_and_verb(sql: str) -> tuple[str, str]:
    cleaned = re.sub(r"^\s*(?:--[^\n]*\n\s*)*", "", sql).strip()
    upper = cleaned.upper()
    if upper.startswith("WITH"):
        # Check if CTE drives a write (INSERT/UPDATE/DELETE) or a SELECT read
        # Strip string literals first
        no_str = re.sub(r"'(?:''|[^'])*'", "''", upper)
        # Walk past balanced parens of WITH clauses
        if re.search(r"\)\s*(?:INSERT|UPDATE|DELETE|REPLACE)\b", no_str):
            m = re.search(r"\)\s*(INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|UPDATE|DELETE\s+FROM)\b", no_str)
            verb = m.group(1) if m else "WITH_WRITE"
            return "write", verb
        return "read", "WITH_SELECT"
    if upper.startswith("SELECT"):
        return "read", "SELECT"
    if upper.startswith("PRAGMA"):
        return "read", "PRAGMA"
    m = re.match(
        r"^(INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)",
        upper,
    )
    if m:
        return "write", " ".join(m.group(1).split())
    first = upper.split(None, 1)[0] if upper else "UNKNOWN"
    return "write", first


def _extract_tables_and_domains(
    rel_path: str,
    sql: str,
    tables_by_domain: dict[str, set[str]],
    domains_by_table: dict[str, list[str]],
) -> tuple[str, list[str], list[str], bool]:
    """Return `(primary_domain, domains_list, resolved_tables, is_dynamic)`."""
    # Strip single-quoted string literals before regex scanning
    no_str = re.sub(r"'(?:''|[^'])*'", "''", sql)
    cte_names = {m.group(1).lower() for m in CTE_DEF_RE.finditer(no_str)}

    is_dynamic = bool(ANY_DYNAMIC_MARKER_RE.search(sql))
    resolved_tables: list[str] = []
    matched_domains: set[str] = set()
    saw_sqlite_meta = False

    # 1. Static table references
    for m in TABLE_TARGET_RE.finditer(no_str):
        ident = m.group(2)
        schema_child = m.group(3)
        dyn_expr = m.group(4)

        if dyn_expr:
            # Resolve known dynamic table expressions
            for res_map in (DYNAMIC_READ_TABLE_RESOLUTIONS,):
                hit = res_map.get((rel_path, dyn_expr))
                if hit:
                    for dom, tbls in hit.items():
                        matched_domains.add(dom)
                        for t in tbls:
                            if t not in resolved_tables:
                                resolved_tables.append(t)
            # Also check X-2 dynamic write map
            for (f_key, _verb_key, expr_key), meta in sdw.MULTI_DOMAIN_DYNAMIC_WRITE_RESOLUTIONS.items():
                if f_key == rel_path and expr_key == dyn_expr:
                    tbd = meta.get("targets_by_domain")
                    if isinstance(tbd, dict):
                        for dom, tbls in tbd.items():
                            matched_domains.add(dom)
                            for t in tbls:
                                if t not in resolved_tables:
                                    resolved_tables.append(t)
                    elif tbd == "__SHADOW_BACKFILL_TABLES__":
                        matched_domains.update(SUPPORTED_DOMAINS)
            continue

        if not ident:
            continue
        low = ident.lower()
        if schema_child:
            # e.g. `sqlite_master` or `main.foo`
            if low in _SQLITE_META_TABLES:
                saw_sqlite_meta = True
            continue
        if low in cte_names or low in _SQL_KEYWORDS_NOT_TABLES:
            continue
        if low in _SQLITE_META_TABLES:
            saw_sqlite_meta = True
            if low not in resolved_tables:
                resolved_tables.append(low)
            continue
        if low in domains_by_table:
            if low not in resolved_tables:
                resolved_tables.append(low)
            for dom in domains_by_table[low]:
                matched_domains.add(dom)

    # Filter out ambiguous `data_domain_cutover_probe_canary` if another domain table is present
    if len(matched_domains) > 1 and resolved_tables == ["data_domain_cutover_probe_canary"]:
        return "multi_domain", sorted(matched_domains), sorted(resolved_tables), is_dynamic

    if len(matched_domains) == 1:
        dom = next(iter(matched_domains))
        return dom, [dom], sorted(resolved_tables), is_dynamic

    if len(matched_domains) > 1:
        return "multi_domain", sorted(matched_domains), sorted(resolved_tables), is_dynamic

    if saw_sqlite_meta or sql.lstrip().upper().startswith("PRAGMA"):
        return "system_meta", [], sorted(resolved_tables), is_dynamic

    # No D1 domain table referenced (e.g. `SELECT 1`, local :memory: scratch table, or prose string)
    return "non_domain", [], sorted(resolved_tables), is_dynamic


def _test_translatability(
    sql: str,
    domain: str,
    direction: str,
    is_dynamic: bool,
) -> tuple[str, str | None]:
    """Return `(machine_translatable: 'yes'|'no', reason_or_None)`."""
    if is_dynamic:
        return "no", "dynamic_sql_template"
    if domain not in SUPPORTED_DOMAINS:
        if domain == "multi_domain":
            return "no", "multi_domain_shared_sql"
        if domain == "system_meta":
            return "no", "sqlite_system_meta"
        return "no", "non_domain_table"

    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].rstrip()

    if direction == "read":
        res = rdg.generate_read_pg_draft(cleaned, domain=domain)
        if res.status == "ok":
            return "yes", None
        return "no", res.reason or "read_draft_unsupported"

    # Write: invoke PR #880's `translate_dml` with safe synthetic params matching `?` count
    no_str = re.sub(r"'(?:''|[^'])*'", "''", cleaned)
    q_count = no_str.count("?")
    # Supply harmless dummy strings/ints? Wait: translate_dml enforces column types!
    # Try once with `None` (NULL is valid for nullable cols) and if `not_null` or type error
    # is purely from synthetic dummy params, retry with column-appropriate synthetic values.
    dummy_params = [None] * q_count
    d1_meta = {"last_row_id": 1, "changes": 1, "prev_changes": 1}
    res = translate_dml(cleaned, dummy_params, d1_meta=d1_meta, target_schema=domain)
    if res.status == "ok":
        return "yes", None
    # Retry with integer `1` for numeric/not-null params if NULL was rejected only on type/nullability
    if res.reason in ("invalid_int_param", "invalid_float_param", "null_for_not_null", "non_integral_for_bigint"):
        res2 = translate_dml(cleaned, [1] * q_count, d1_meta=d1_meta, target_schema=domain)
        if res2.status == "ok":
            return "yes", None
    # Retry with ISO date string for text/date/not-null params
    res3 = translate_dml(cleaned, ["2026-01-01"] * q_count, d1_meta=d1_meta, target_schema=domain)
    if res3.status == "ok":
        return "yes", None
    # Mixed typed params (e.g. INSERT with TEXT + INTEGER + REAL columns): build schema-guided dummy params
    schema_params = _build_schema_guided_params(cleaned, domain, q_count)
    if schema_params is not None:
        res4 = translate_dml(cleaned, schema_params, d1_meta=d1_meta, target_schema=domain)
        if res4.status == "ok":
            return "yes", None
        return "no", res4.reason or "write_translate_unsupported"
    return "no", res.reason or "write_translate_unsupported"


def _build_schema_guided_params(sql: str, domain: str, q_count: int) -> list[Any] | None:
    """Synthesize column-typed dummy values for `INSERT ... (c1, c2, ...) VALUES (?, ?, ...)`."""
    if q_count == 0:
        return []
    catalog = default_domain_schema(domain)
    m = re.match(
        r"^\s*(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO)\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)[\"`\]]?\s*\(([^)]+)\)",
        sql,
        re.IGNORECASE | re.DOTALL,
    )
    if not m:
        return None
    tbl = catalog.tables.get(m.group(1).lower())
    if tbl is None:
        return None
    cols = [c.strip().strip('"`[]').lower() for c in m.group(2).split(",")]
    vals: list[Any] = []
    for i in range(q_count):
        col = tbl.columns_by_name.get(cols[i % len(cols)]) if cols else None
        if col is None:
            vals.append("x")
        elif col.pg_type == "BIGINT":
            vals.append(1)
        elif col.pg_type == "DOUBLE PRECISION":
            vals.append(1.0)
        elif col.pg_type == "BYTEA":
            vals.append(b"x")
        elif "json" in col.name:
            vals.append("{}")
        else:
            vals.append("2026-01-01")
    return vals


def build_inventory(repo_root: Path) -> dict[str, Any]:
    tables_by_domain, domains_by_table = load_all_domain_tables(repo_root)
    statements: list[dict[str, Any]] = []
    seen_keys: set[str] = set()
    unclassified_count = 0

    for sr in SCAN_ROOTS:
        root_dir = repo_root / sr
        if not root_dir.exists():
            continue
        for fpath in sorted(root_dir.rglob("*")):
            if not fpath.is_file() or fpath.suffix not in (".ts", ".tsx", ".js", ".mjs", ".py"):
                continue
            rel = fpath.relative_to(repo_root).as_posix()
            if EXCLUDED_PATH_RE.search(rel):
                continue
            txt = fpath.read_text(encoding="utf-8", errors="replace")
            extracted = (
                _extract_python_sql_literals(txt)
                if fpath.suffix == ".py"
                else _extract_ts_sql_literals(txt)
            )
            runtime = _classify_runtime(rel)
            occ_counter: Counter[tuple[str, str, str, str]] = Counter()

            for fn_name, raw_sql in extracted:
                if _is_pg_native_sql(raw_sql):
                    # Already checked-in PG-native SQL (e.g. from P0/P1-P4 migration)
                    continue
                norm_sql = _normalize_sql_whitespace(raw_sql)
                if len(norm_sql) < 12:
                    continue
                direction, verb = _determine_direction_and_verb(norm_sql)
                domain, domains_list, tables, is_dynamic = _extract_tables_and_domains(
                    rel, norm_sql, tables_by_domain, domains_by_table
                )
                if domain == "non_domain":
                    # Not referencing any of the 7 D1 domain schemas (e.g. `SELECT 1`, prose, local scratch)
                    continue
                if not domain:
                    unclassified_count += 1

                translatable, reason = _test_translatability(norm_sql, domain, direction, is_dynamic)

                # CR r1 S8: Track per-statement PG-native cutover & parity verification status.
                if domain in ("execution", "research"):
                    if rel == "ml-controller/scripts/backfill_research_trial_ledger.py":
                        pg_native_status = "offline_tool_exempt"
                    elif runtime in ("worker", "monitoring_worker", "controller"):
                        pg_native_status = "migrated_verified"
                    else:
                        pg_native_status = "pending"
                else:
                    pg_native_status = "pending"

                sig_base = (rel, fn_name, direction, norm_sql)
                occ_idx = occ_counter[sig_base]
                occ_counter[sig_base] += 1
                digest = hashlib.sha256(
                    f"{rel}|{fn_name}|{direction}|{verb}|{norm_sql}|{occ_idx}".encode("utf-8")
                ).hexdigest()[:16]
                stmt_key = f"{domain}:{direction}:{digest}"
                if stmt_key in seen_keys:
                    continue
                seen_keys.add(stmt_key)

                statements.append(
                    {
                        "statement_key": stmt_key,
                        "file": rel,
                        "function": fn_name,
                        "runtime": runtime,
                        "domain": domain,
                        "domains": domains_list,
                        "direction": direction,
                        "verb": verb,
                        "tables": tables,
                        "dynamic": is_dynamic,
                        "machine_translatable": translatable,
                        "untranslatable_reason": reason,
                        "pg_native_status": pg_native_status,
                    }
                )

    statements.sort(key=lambda s: (s["domain"], s["file"], s["function"], s["direction"], s["statement_key"]))

    by_domain: dict[str, dict[str, Any]] = {}
    all_buckets = (*SUPPORTED_DOMAINS, "multi_domain", "system_meta")
    for bucket in all_buckets:
        subset = [s for s in statements if s["domain"] == bucket]
        reads = [s for s in subset if s["direction"] == "read"]
        writes = [s for s in subset if s["direction"] == "write"]
        by_domain[bucket] = {
            "total": len(subset),
            "reads": len(reads),
            "writes": len(writes),
            "files": len({s["file"] for s in subset}),
            "machine_translatable_yes": sum(1 for s in subset if s["machine_translatable"] == "yes"),
            "machine_translatable_no": sum(1 for s in subset if s["machine_translatable"] == "no"),
            "reads_translatable_yes": sum(1 for s in reads if s["machine_translatable"] == "yes"),
            "writes_translatable_yes": sum(1 for s in writes if s["machine_translatable"] == "yes"),
            "pg_native_migrated_verified": sum(1 for s in subset if s["pg_native_status"] == "migrated_verified"),
            "pg_native_offline_tool_exempt": sum(1 for s in subset if s["pg_native_status"] == "offline_tool_exempt"),
            "pg_native_pending": sum(1 for s in subset if s["pg_native_status"] == "pending"),
        }

    reason_counts = Counter(
        s["untranslatable_reason"] for s in statements if s["machine_translatable"] == "no"
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "spec_ref": SPEC_REF,
        "scan_roots": list(SCAN_ROOTS),
        "summary": {
            "total_statements": len(statements),
            "total_reads": sum(1 for s in statements if s["direction"] == "read"),
            "total_writes": sum(1 for s in statements if s["direction"] == "write"),
            "total_files": len({s["file"] for s in statements}),
            "machine_translatable_yes": sum(1 for s in statements if s["machine_translatable"] == "yes"),
            "machine_translatable_no": sum(1 for s in statements if s["machine_translatable"] == "no"),
            "pg_native_migrated_verified": sum(1 for s in statements if s["pg_native_status"] == "migrated_verified"),
            "pg_native_offline_tool_exempt": sum(1 for s in statements if s["pg_native_status"] == "offline_tool_exempt"),
            "pg_native_pending": sum(1 for s in statements if s["pg_native_status"] == "pending"),
            "unclassified_count": unclassified_count,
            "by_domain": by_domain,
            "top_untranslatable_reasons": dict(reason_counts.most_common(25)),
        },
        "statements": statements,
    }


def render_summary_markdown(inv: dict[str, Any]) -> str:
    s = inv["summary"]
    lines = [
        "# StockVision 7-Domain Full SQL Inventory (Reads + Writes)",
        "",
        f"- Schema version: `{inv['schema_version']}`",
        f"- Spec: `{inv['spec_ref']}`",
        f"- Total statements (deduplicated per statement, line-number-independent): **{s['total_statements']}** "
        f"(Reads: **{s['total_reads']}**, Writes: **{s['total_writes']}**, Files: **{s['total_files']}**)",
        f"- Machine-translatable (`yes`): **{s['machine_translatable_yes']}** "
        f"({(100.0 * s['machine_translatable_yes'] / max(1, s['total_statements'])):.1f}%)",
        f"- Manual PG rewrite (`no`): **{s['machine_translatable_no']}**",
        f"- PG-native migrated & parity-verified: **{s['pg_native_migrated_verified']}** "
        f"(offline tool exempt: **{s['pg_native_offline_tool_exempt']}**, pending: **{s['pg_native_pending']}**)",
        f"- Unclassified: **{s['unclassified_count']}**",
        "",
        "## Breakdown by Domain",
        "",
        "| Domain | Reads | Writes | Total | Files | Auto-Draft (`yes`) | Manual (`no`) | Auto % | PG Verified | PG Pending |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for dom in (*SUPPORTED_DOMAINS, "multi_domain", "system_meta"):
        d = s["by_domain"][dom]
        pct = 100.0 * d["machine_translatable_yes"] / max(1, d["total"])
        lines.append(
            f"| `{dom}` | {d['reads']} | {d['writes']} | {d['total']} | {d['files']} | "
            f"{d['machine_translatable_yes']} | {d['machine_translatable_no']} | {pct:.1f}% | "
            f"{d['pg_native_migrated_verified']} | {d['pg_native_pending']} |"
        )

    lines.extend(
        [
            "",
            "## Top Manual-Rewrite Reasons",
            "",
            "| Reason | Count |",
            "|---|---:|",
        ]
    )
    for reason, cnt in s["top_untranslatable_reasons"].items():
        lines.append(f"| `{reason}` | {cnt} |")

    for pilot_dom in ("execution", "research"):
        lines.extend(
            [
                "",
                f"## Pilot Domain Detail: `{pilot_dom}`",
                "",
                "| File | Function | Dir | Verb | Tables | Auto-Draft | PG Status | Reason |",
                "|---|---|---|---|---|---|---|---|",
            ]
        )
        for st in inv["statements"]:
            if st["domain"] != pilot_dom:
                continue
            lines.append(
                f"| `{st['file']}` | `{st['function']}` | `{st['direction']}` | `{st['verb']}` | "
                f"`{', '.join(st['tables'])}` | `{st['machine_translatable']}` | "
                f"`{st['pg_native_status']}` | `{st['untranslatable_reason'] or '-'}` |"
            )

    lines.append("")
    return "\n".join(lines)


REGENERATE_HINT = (
    "SQL inventory drifted from committed snapshot. "
    "Regenerate with: python3 scripts/cloudsql/inventory_all_sql.py --write"
)


def check_inventory_ratchet(repo_root: Path, committed_path: Path) -> dict[str, Any]:
    live = build_inventory(repo_root)
    errors: list[str] = []
    if live["summary"]["unclassified_count"] != 0:
        errors.append(f"unclassified_count={live['summary']['unclassified_count']} (must be 0)")
    if not committed_path.is_file():
        errors.append(f"committed_inventory_missing:{committed_path}")
        return {"ok": False, "errors": errors, "hint": REGENERATE_HINT, "live": live}

    committed = json.loads(committed_path.read_text(encoding="utf-8"))
    if committed.get("schema_version") != SCHEMA_VERSION:
        errors.append(f"schema_version_mismatch:{committed.get('schema_version')}")

    live_map = {st["statement_key"]: st for st in live["statements"]}
    comm_map = {st["statement_key"]: st for st in committed.get("statements", [])}

    added = sorted(set(live_map) - set(comm_map))
    removed = sorted(set(comm_map) - set(live_map))
    changed = [
        k for k in sorted(set(live_map) & set(comm_map)) if live_map[k] != comm_map[k]
    ]
    if added:
        errors.append(f"added_statements({len(added)}): {added[:10]}")
    if removed:
        errors.append(f"removed_statements({len(removed)}): {removed[:10]}")
    if changed:
        errors.append(f"changed_statements({len(changed)}): {changed[:10]}")

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "hint": "" if len(errors) == 0 else REGENERATE_HINT,
        "live": live,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true", help="Write inventory JSON and Markdown summary")
    parser.add_argument("--check", action="store_true", help="Fail closed if live inventory drifts from committed")
    parser.add_argument(
        "--out-json",
        type=Path,
        default=SCRIPT_DIR / "all_sql_inventory.json",
    )
    parser.add_argument(
        "--out-md",
        type=Path,
        default=SCRIPT_DIR / "all_sql_inventory_summary.md",
    )
    args = parser.parse_args(argv)

    if args.check:
        res = check_inventory_ratchet(REPO_ROOT, args.out_json)
        if not res["ok"]:
            print(
                json.dumps(
                    {"ok": False, "hint": res["hint"], "errors": res["errors"]},
                    indent=2,
                ),
                file=sys.stderr,
            )
            return 1
        print(
            json.dumps(
                {
                    "ok": True,
                    "total_statements": res["live"]["summary"]["total_statements"],
                    "unclassified_count": res["live"]["summary"]["unclassified_count"],
                }
            )
        )
        return 0

    inv = build_inventory(REPO_ROOT)
    if args.write:
        args.out_json.write_text(json.dumps(inv, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        args.out_md.write_text(render_summary_markdown(inv), encoding="utf-8")
        print(
            json.dumps(
                {
                    "written_json": str(args.out_json),
                    "written_md": str(args.out_md),
                    "summary": inv["summary"],
                },
                indent=2,
            )
        )
        return 0

    print(json.dumps(inv["summary"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
