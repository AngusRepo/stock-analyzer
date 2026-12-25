#!/usr/bin/env python3
"""X-3 (Card #946): Build 6-domain golden corpus, live X-2 static coverage measurement, and report.

Extends S1-1 (`build_pg_mirror_corpus.py`, `learning` domain) across the remaining 6 Cloud SQL
migration domains (`market`, `ops`, `core`, `paper`, `research`, `execution`) while keeping
`scripts/cloudsql/pg_mirror_golden_corpus.json` and `scripts/cloudsql/build_pg_mirror_corpus.py`
100% untouched / byte-for-byte unchanged (`learning` zero-regression guarantee).

Design invariants:
  1. Committed golden corpus (`scripts/cloudsql/pg_mirror_6domain_golden_corpus.json`) contains
     ONLY stable deterministic cases (`schema_version`, `domains`, `case_count`, `cases`) — zero
     mutable repo-state counts or source line numbers (CR r3 F4).
  2. Live static coverage (`measure_domain_static_coverage` / `measure_all_6domain_static_coverage`)
     reads strictly from X-2's committed `scripts/cloudsql/<domain>_writer_inventory.json`
     (`static_writers` with `writes_domain_db == True`) and fails closed on missing/malformed
     inventories or missing source files (zero fallback to ad-hoc directory scanning).
  3. Every untranslatable static statement and unextracted dynamic template is assigned an
     explicit, honest conclusion per the `12/25` Wei / SA decision (PR #880 translator serves
     as a draft PG SQL generator for Card `#953`; `row_image` and `catchup_only` cancelled):
     - `manual_pg_rewrite` (「要人寫 PG 版」): formal production runtime write that cannot be
       statically translated -> write native PG SQL directly in Card `#953`
     - `exclude_self_referential_outbox`: `ops.pg_mirror_outbox_v1` / `pg_mirror_outbox_parts_v1`
       Stage 1 mirror outbox tables (never weaken `pg_` prefix; not migrated as business writes)
     - `one_off_tool`: offline `tools_scripts` one-off repair/maintenance script (not formal flow)
     - `retire_dead_sql`: legacy SQL targeting columns removed from canonical schema
     - `not_measured` (「沒量到」): dynamically interpolated SQL templates that static string
       extraction cannot read (listed with `File` + `Function` for Card `#953` handoff)
     - `non_sql_regex_filter`: Python `re.match`/`re.search` regex literal (not an executed write)
  4. CR r2 F1 (line-number independence):
     - Matches X-2 inventory entries to extracted static SQL strictly by `(file, norm_verb, table)`
       in occurrence order — NEVER by line-number proximity (`abs(line_a - line_b) <= 6`), so
       unrelated PRs shifting line numbers never corrupt counts or fail CI.
     - Report tables record `File` + `Function` (no brittle hardcoded line numbers) and are
       generated as a human reference artifact rather than byte-diffed in CI.
"""
from __future__ import annotations

import argparse
import ast
import json
import re
import sqlite3
import sys
import warnings
from collections import Counter
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
SCRIPT_DIR = Path(__file__).resolve().parent
for _p in (str(ML_CONTROLLER_DIR), str(SCRIPT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import build_pg_mirror_corpus as learning_builder  # noqa: E402
from pg_mirror.translate import (  # noqa: E402
    EXTENDED_DOMAINS,
    LearningSchemaCatalog,
    default_domain_schema,
    load_domain_schema,
    normalize_param,
    translate_dml,
)

CORPUS_6DOMAIN_SCHEMA_VERSION = "stockvision-pg-mirror-6domain-corpus-v1"
DEFAULT_6DOMAIN_CORPUS_PATH = SCRIPT_DIR / "pg_mirror_6domain_golden_corpus.json"
DEFAULT_6DOMAIN_REPORT_PATH = SCRIPT_DIR / "x3_6domain_translation_report.md"
PRODUCTION_RUNTIMES: frozenset[str] = frozenset(
    {"worker", "monitoring_worker", "node_runner", "controller", "ml_service"}
)


# ---------------------------------------------------------------------------
# Strict Static SQL Extraction for X-2 Inventories (BOM-safe, no partial concat)
# ---------------------------------------------------------------------------


def _is_pure_str_concat(node: ast.AST) -> bool:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return True
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _is_pure_str_concat(node.left) and _is_pure_str_concat(node.right)
    return False


_TS_FUNC_PAT = re.compile(
    r"^\s*(?:export\s+)?(?:default\s+)?(?:async\s+)?function\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*\("
    r"|^\s*(?:export\s+)?const\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*(?::[^=]+)?=\s*(?:async\s+)?(?:\([^)]*\)|[A-Za-z_$][A-Za-z0-9_$]*)\s*=>"
    r"|^\s*(?:public|private|protected|static|async|\s)*\b([A-Za-z_$][A-Za-z0-9_$]*)\s*\([^;]*\)\s*(?::\s*[^{]+)?\{",
)
_TS_NON_FUNC_KEYWORDS = frozenset({"if", "for", "while", "switch", "catch", "else", "return", "new", "try"})


def _norm_verb(verb: str) -> str:
    return re.sub(r"\s+", " ", (verb or "").strip().upper())


def _build_python_function_spans(path: Path) -> list[tuple[int, int, str]]:
    """Return `(start_line, end_line, qualname)` spans for all Python defs in `path`."""
    try:
        txt = path.read_text(encoding="utf-8-sig", errors="ignore")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SyntaxWarning)
            tree = ast.parse(txt)
    except Exception:
        return []
    spans: list[tuple[int, int, str]] = []

    def visit(node: ast.AST, prefix: str = "") -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                cname = f"{prefix}{child.name}." if prefix else f"{child.name}."
                visit(child, cname)
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                qname = f"{prefix}{child.name}"
                start = getattr(child, "lineno", 0)
                end = getattr(child, "end_lineno", start) or start
                spans.append((start, end, qname))
                visit(child, f"{qname}.")
            else:
                visit(child, prefix)

    visit(tree)
    return spans


def _find_enclosing_function(
    path: Path,
    line_no: int,
    py_span_cache: dict[Path, list[tuple[int, int, str]]],
    file_lines_cache: dict[Path, list[str]],
) -> str:
    """Resolve the enclosing function/method name at `line_no` for Card `#953` handoff."""
    if path.suffix == ".sql":
        return "<sql_script>"
    if path.suffix == ".py":
        spans = py_span_cache.get(path)
        if spans is None:
            spans = _build_python_function_spans(path)
            py_span_cache[path] = spans
        containing = [s for s in spans if s[0] <= line_no <= s[1]]
        if not containing:
            return "<module>"
        # Pick innermost span (smallest range)
        best = min(containing, key=lambda s: (s[1] - s[0], -s[0]))
        return best[2]
    lines = file_lines_cache.get(path)
    if lines is None:
        try:
            lines = path.read_text(encoding="utf-8-sig", errors="ignore").splitlines()
        except Exception:
            lines = []
        file_lines_cache[path] = lines
    idx = min(max(line_no - 1, 0), len(lines) - 1) if lines else -1
    while idx >= 0:
        m = _TS_FUNC_PAT.match(lines[idx])
        if m:
            name = next((g for g in m.groups() if g), None)
            if name and name not in _TS_NON_FUNC_KEYWORDS:
                return name
        idx -= 1
    return "<module>"


def _extract_python_static_sql_strict(
    path: Path, tables: frozenset[str]
) -> tuple[list[dict[str, Any]], int]:
    """Extract pure static SQL DML string literals from a Python file.

    Improvements over S1-1 extractor for the 6 extended domains:
      - Reads with `utf-8-sig` so BOM-prefixed modules (e.g. `finlab_canonical_materializer.py`)
        parse cleanly instead of silently failing AST parse.
      - Excludes string fragments participating in dynamic `BinOp(Add)` SQL builders (e.g.
        `"INSERT INTO ... VALUES (" + ",".join(...)`) and `re.match`/`re.search`/`re.compile`
        regex literals so non-SQL / partial prefixes are classified honestly as dynamic/non-SQL.
    """
    txt = path.read_text(encoding="utf-8-sig", errors="ignore")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SyntaxWarning)
            tree = ast.parse(txt)
    except SyntaxError:
        return [], 0

    excluded_ids: set[int] = set()
    dynamic_count = 0

    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            for child in ast.walk(node):
                if child is not node:
                    excluded_ids.add(id(child))
            joined_preview = "".join(
                v.value for v in node.values if isinstance(v, ast.Constant) and isinstance(v.value, str)
            ).strip()
            vm = learning_builder._VERB_PAT.search(joined_preview)
            if vm and vm.group(2).lower() in tables:
                verb = re.sub(r"\s+", " ", vm.group(1).upper())
                if not verb.startswith("UPDATE") or re.search(r"\bSET\b", joined_preview, re.IGNORECASE):
                    dynamic_count += 1
        elif isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            if not _is_pure_str_concat(node):
                has_sql_prefix = False
                for child in ast.walk(node):
                    if isinstance(child, ast.Constant) and isinstance(child.value, str):
                        excluded_ids.add(id(child))
                        vm = learning_builder._VERB_PAT.search(child.value.strip())
                        if vm and vm.group(2).lower() in tables:
                            has_sql_prefix = True
                if has_sql_prefix:
                    dynamic_count += 1
        elif isinstance(node, ast.Call):
            fn = node.func
            if (
                isinstance(fn, ast.Attribute)
                and fn.attr in ("match", "search", "compile", "sub", "findall", "fullmatch")
                and isinstance(fn.value, ast.Name)
                and fn.value.id == "re"
                and node.args
                and isinstance(node.args[0], ast.Constant)
            ):
                excluded_ids.add(id(node.args[0]))

    static_rows: list[dict[str, Any]] = []
    for node in ast.walk(tree):
        if id(node) in excluded_ids:
            continue
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            s = node.value.strip()
            vm = learning_builder._VERB_PAT.search(s)
            if not vm:
                continue
            tbl = vm.group(2).lower()
            if tbl not in tables:
                continue
            verb = re.sub(r"\s+", " ", vm.group(1).upper())
            if verb.startswith("UPDATE") and not re.search(r"\bSET\b", s, re.IGNORECASE):
                continue
            if re.search(r"\{[A-Za-z_][^}]*\}", s):
                dynamic_count += 1
                continue
            static_rows.append({"line": node.lineno, "verb": verb, "table": tbl, "sql": s})
    return static_rows, dynamic_count


def _extract_sql_file_static_sql(path: Path, tables: frozenset[str]) -> tuple[list[dict[str, Any]], int]:
    """Extract top-level static DML statements from a standalone `.sql` script file."""
    txt = path.read_text(encoding="utf-8-sig", errors="ignore")
    rows: list[dict[str, Any]] = []
    cur_start = 0
    in_str = False
    i = 0
    n = len(txt)
    while i < n:
        ch = txt[i]
        if ch == "'":
            if in_str and i + 1 < n and txt[i + 1] == "'":
                i += 2
                continue
            in_str = not in_str
        elif ch == ";" and not in_str:
            chunk = txt[cur_start:i]
            lines = chunk.splitlines()
            start_line = txt.count("\n", 0, cur_start) + 1
            while lines and (not lines[0].strip() or lines[0].strip().startswith("--")):
                lines.pop(0)
                start_line += 1
            stmt = "\n".join(lines).strip()
            if stmt:
                vm = learning_builder._VERB_PAT.search(stmt)
                if vm and vm.group(2).lower() in tables:
                    verb = re.sub(r"\s+", " ", vm.group(1).upper())
                    rows.append(
                        {"line": start_line, "verb": verb, "table": vm.group(2).lower(), "sql": stmt}
                    )
            cur_start = i + 1
        i += 1
    return rows, 0


def classify_untranslatable_disposition(
    domain: str,
    file_rel: str,
    table: str,
    reason: str,
    sql: str,
    runtimes: list[str] | tuple[str, ...] = (),
) -> tuple[str, str]:
    """Return `(disposition, rationale)` per Card #946 `12/25` SA SPEC amendment.

    Wei rule (`output/cloudsql-same-time-write-20261225/SPEC.md`): formal production writes that
    cannot be translated to PG SQL MUST NOT rely on post-hoc `catchup_only`; they are classified
    as `row_image` (capture modified rows via D1 `RETURNING` and write to PG in the same flush,
    implemented in Card `#952` / `#950`).

    Dispositions:
      - `row_image`: formal production write (runtimes intersects `PRODUCTION_RUNTIMES`)
      - `exclude_self_referential_outbox`: Stage 1 `pg_mirror_outbox*` tables must not self-mirror
      - `one_off_tool`: offline `tools_scripts`-only repair/backfill script (SPEC §10)
      - `retire_dead_sql`: legacy script referencing columns removed from canonical schema
    """
    sql_lower = sql.lower()
    is_prod = bool(set(runtimes) & PRODUCTION_RUNTIMES)

    if domain == "ops" and table in ("pg_mirror_outbox_v1", "pg_mirror_outbox_parts_v1"):
        return (
            "exclude_self_referential_outbox",
            "Stage 1 mirror outbox tables start with forbidden `pg_` security prefix and must NOT be dual-written "
            "(self-referential loop). Exclude in X-4 ops recorder; never weaken `_FORBIDDEN_IDENT_PREFIXES`.",
        )
    if reason == "column_not_whitelisted":
        return (
            "retire_dead_sql",
            "Legacy SQL references column(s) absent from current canonical schema (fails on D1 too; "
            "swallowed or dead script). Retire dead SQL; does not mutate D1/PG.",
        )

    # Identify exact technical blocker for transparent rationale
    if reason == "comment_not_allowed":
        blocker = "Inline SQL `--` comment blocked by §10-4 security lexer"
    elif reason == "forbidden_identifier" and "rowid" in sql_lower:
        blocker = "Uses bare SQLite `rowid` (A10 / S0-4 `rowid_rewrite_plan.md`)"
    elif reason == "unsupported_datetime_modifier":
        if "year" in sql_lower or "month" in sql_lower:
            blocker = "Uses variable-length SQLite modifier (`-1 year`) blocked by F9 parity guard"
        else:
            blocker = "Builds dynamic modifier via string concat `'+' || ? || ' seconds'`"
    elif reason == "unexpected_expression_token" and "<<" in sql:
        blocker = "Uses bitshift `<<` + dynamic modifier concatenation for exponential backoff"
    elif reason == "insert_select_missing_identity":
        blocker = "A10: `INSERT ... SELECT` omitting INTEGER PRIMARY KEY rowid-alias cannot bind single `d1_meta.last_row_id`"
    elif reason == "sum_non_bigint_unsupported":
        blocker = "F10: `SUM(REAL)` (Kahan vs IEEE float summation divergence)"
    elif reason == "param_in_div_mod_unsupported":
        blocker = "F11: bare `?` in `/` division (`MAX(0, avg_cost - ?) / ?`)"
    elif reason == "float_literal_arithmetic_unsupported":
        blocker = "F13: float literal division (`3787.0/31`)"
    elif reason == "changes_outside_receipt_guard":
        blocker = "Uses SQLite `changes()` outside `<domain>_retention_releases_v1` receipt guard"
    elif reason == "table_not_whitelisted" and "workers_ai_debate_balances_v2" in sql_lower:
        blocker = "`INSERT ... SELECT` reads from SQLite `VIEW workers_ai_debate_balances_v2` (aggregating `SUM`/`MAX`)"
    elif reason == "function_not_whitelisted" and "last_insert_rowid" in sql_lower:
        blocker = "Uses SQLite `last_insert_rowid()` inside `INSERT` subquery"
    elif reason in (
        "function_not_whitelisted",
        "invalid_function_arity",
        "json_extract_table_column_unsupported",
    ):
        blocker = (
            "F13 / §10-4: JSON mutation/extraction (`json_set`/`json_remove`/`json_object`/`json_patch`/"
            "`json_extract(col)`/`json_type(col,path)`/`substr`) diverges between SQLite JSON text and PG"
        )
    else:
        blocker = f"Translator failed closed (`{reason}`)"

    if is_prod:
        return (
            "manual_pg_rewrite",
            f"{blocker}. Formal production write -> 要人寫 PG 版（direct native PG SQL rewrite in Card `#953`; "
            "per Wei `12/25` decision, `row_image` & `catchup_only` cancelled）.",
        )
    return (
        "one_off_tool",
        f"{blocker}. Offline `tools_scripts`-only one-off tool (not formal production flow; rewrite to PG SQL only if invoked post-cutover).",
    )


def collect_domain_static_dml_statements(
    repo_root: Path,
    domain: str,
    schema: LearningSchemaCatalog,
    *,
    inventory_path: Path | None = None,
) -> tuple[str, list[dict[str, Any]], int, dict[str, Any]]:
    """Collect pure static DML statements strictly from X-2 `<domain>_writer_inventory.json` (fail-closed)."""
    if domain not in EXTENDED_DOMAINS:
        raise ValueError(f"unsupported_extended_domain: {domain!r}")
    tables = schema.table_names
    effective_inv = (
        inventory_path
        if inventory_path is not None
        else (repo_root / "scripts" / "cloudsql" / f"{domain}_writer_inventory.json")
    )
    if not effective_inv.is_file():
        raise FileNotFoundError(
            f"x2_inventory_missing: {effective_inv} not found (fail-closed; no fallback)"
        )

    inv = json.loads(effective_inv.read_text(encoding="utf-8"))
    if (
        not isinstance(inv, dict)
        or inv.get("domain") != domain
        or not isinstance(inv.get("static_writers"), list)
        or not inv["static_writers"]
    ):
        raise ValueError(
            f"x2_inventory_invalid_schema: {effective_inv} must match domain={domain!r} with non-empty 'static_writers'"
        )
    domain_static_entries = [
        row
        for row in inv["static_writers"]
        if isinstance(row, dict) and row.get("writes_domain_db") is True
    ]
    if not domain_static_entries:
        raise ValueError(
            f"x2_inventory_empty_domain_writers: {effective_inv} has 0 static_writers with writes_domain_db==True"
        )
    inv_dyn = inv.get("dynamic_writers")
    if not isinstance(inv_dyn, list):
        raise ValueError(
            f"x2_inventory_invalid_schema: {effective_inv} missing 'dynamic_writers' list"
        )

    domain_dyn_count = sum(
        1 for r in inv_dyn if isinstance(r, dict) and r.get("writes_domain_db") is True
    )
    inv_meta: dict[str, Any] = {
        "inventory_static_writer_count": len(domain_static_entries),
        "inventory_dynamic_writer_count": len(inv_dyn),
        "inventory_domain_dynamic_writer_count": domain_dyn_count,
    }

    target_files: list[Path] = []
    seen_rel: set[str] = set()
    missing_files: list[str] = []
    for row in domain_static_entries:
        rel = row.get("file")
        if not isinstance(rel, str) or not rel:
            raise ValueError(f"x2_inventory_invalid_entry: missing 'file' in static_writers entry {row!r}")
        if rel in seen_rel:
            continue
        seen_rel.add(rel)
        cand = repo_root / rel
        if not cand.is_file():
            missing_files.append(rel)
        else:
            target_files.append(cand)
    if missing_files:
        raise FileNotFoundError(
            f"x2_inventory_missing_source_files: {missing_files[:5]} (total={len(missing_files)})"
        )
    target_files.sort()

    # CR r2 F1: Match inventory entries to extracted static SQL strictly by `(file, norm_verb, table)`
    # in ascending occurrence order — NEVER by line-number proximity (`abs(line_a - line_b) <= 6`)!
    sw_by_fvt: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    sw_by_ft: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for sw in sorted(domain_static_entries, key=lambda r: (r["file"], int(r.get("line", 0)), str(r.get("table", "")))):
        key_fvt = (sw["file"], _norm_verb(sw.get("verb", "")), str(sw.get("table", "")).lower())
        key_ft = (sw["file"], str(sw.get("table", "")).lower())
        sw_by_fvt.setdefault(key_fvt, []).append(sw)
        sw_by_ft.setdefault(key_ft, []).append(sw)

    py_span_cache: dict[Path, list[tuple[int, int, str]]] = {}
    file_lines_cache: dict[Path, list[str]] = {}

    extracted_items: list[dict[str, Any]] = []
    ext_by_fvt: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    dynamic_templates = 0
    for path in target_files:
        rel = path.relative_to(repo_root).as_posix()
        if path.suffix == ".py":
            rows, dyn = _extract_python_static_sql_strict(path, tables)
        elif path.suffix == ".sql":
            rows, dyn = _extract_sql_file_static_sql(path, tables)
        else:
            rows, dyn = learning_builder._extract_ts_static_sql(path, tables)
        dynamic_templates += dyn
        # Sort by source order within file so occurrence-order pairing is 100% deterministic
        rows.sort(key=lambda r: (int(r["line"]), r["table"], _norm_verb(r["verb"])))
        for item in rows:
            nv = _norm_verb(item["verb"])
            key_fvt = (rel, nv, item["table"])
            occ_idx = len(ext_by_fvt.get(key_fvt, ()))
            cands = sw_by_fvt.get(key_fvt) or sw_by_ft.get((rel, item["table"]), [])
            matched_sw = cands[occ_idx] if occ_idx < len(cands) else (cands[-1] if cands else None)
            func_name = _find_enclosing_function(path, int(item["line"]), py_span_cache, file_lines_cache)
            rec = {
                "file": rel,
                "function": func_name,
                "occurrence_index": occ_idx,
                "runtimes": list(matched_sw.get("runtimes", [])) if matched_sw else [],
                "d1_execution_path": list(matched_sw.get("d1_execution_path", [])) if matched_sw else [],
                **item,
                "verb": nv,
            }
            extracted_items.append(rec)
            ext_by_fvt.setdefault(key_fvt, []).append(rec)

    unextracted: list[dict[str, Any]] = []
    matched_count = 0
    for key_fvt, sw_group in sorted(sw_by_fvt.items()):
        rel, nv, tbl = key_fvt
        ext_group = ext_by_fvt.get(key_fvt, [])
        # PR #880 S1: Pair by exact source line number FIRST so mixed static+dynamic files
        # attribute the exact dynamic function name, then fall back to occurrence-order
        # matching for any line-shifted entries (preserving line-number independence).
        ext_line_counts = Counter(int(e.get("line", 0)) for e in ext_group)
        remaining_sw: list[dict[str, Any]] = []
        matched_exact = 0
        for sw in sw_group:
            ln = int(sw.get("line", 0))
            if ext_line_counts.get(ln, 0) > 0:
                ext_line_counts[ln] -= 1
                matched_exact += 1
            else:
                remaining_sw.append(sw)
        remaining_ext = max(0, len(ext_group) - matched_exact)
        fallback_consumed = min(len(remaining_sw), remaining_ext)
        matched_here = matched_exact + fallback_consumed
        matched_count += matched_here
        path = repo_root / rel
        for occ_idx, sw in enumerate(remaining_sw[fallback_consumed:], start=matched_here):
            ln = int(sw.get("line", 0))
            func_name = _find_enclosing_function(path, ln, py_span_cache, file_lines_cache)
            # Detect non-SQL Python regex filter literals without depending on exact line match
            lines = file_lines_cache.get(path)
            if lines is None:
                try:
                    lines = path.read_text(encoding="utf-8-sig", errors="ignore").splitlines()
                except Exception:
                    lines = []
                file_lines_cache[path] = lines
            is_regex_filter = False
            if path.suffix == ".py":
                pat_re = re.compile(rf"re\.(?:match|search|compile)\([^)]*{re.escape(nv)}\s+{re.escape(tbl)}", re.IGNORECASE)
                if any(pat_re.search(line) for line in lines):
                    is_regex_filter = True
            if is_regex_filter:
                u_reason = "non_sql_regex_pattern"
                u_disp = "non_sql_regex_filter"
            elif domain == "ops" and tbl in ("pg_mirror_outbox_v1", "pg_mirror_outbox_parts_v1"):
                u_reason = "dynamic_interpolated_sql_template"
                u_disp = "exclude_self_referential_outbox"
            else:
                u_reason = "dynamic_interpolated_sql_template"
                u_disp = "not_measured"
            unextracted.append(
                {
                    "file": rel,
                    "function": func_name,
                    "occurrence_index": occ_idx,
                    "verb": nv,
                    "table": tbl,
                    "runtimes": list(sw.get("runtimes", [])),
                    "d1_execution_path": list(sw.get("d1_execution_path", [])),
                    "insert_shape": sw.get("insert_shape"),
                    "reason": u_reason,
                    "disposition": u_disp,
                }
            )
    unextracted.sort(key=lambda x: (x["file"], x["table"], x["verb"], x["occurrence_index"]))
    inv_meta["inventory_extracted_count"] = matched_count
    inv_meta["inventory_unextracted_dynamic_count"] = len(unextracted)
    inv_meta["unextracted_dynamic_fragments"] = unextracted

    return "x2_inventory", extracted_items, dynamic_templates, inv_meta


def measure_domain_static_coverage(
    repo_root: Path,
    domain: str,
    schema: LearningSchemaCatalog | None = None,
    *,
    inventory_path: Path | None = None,
) -> dict[str, Any]:
    """Measure live static translatability strictly over X-2 `<domain>_writer_inventory.json`."""
    cat = schema if schema is not None else default_domain_schema(domain)
    source_mode, extracted_items, dynamic_templates, inv_meta = collect_domain_static_dml_statements(
        repo_root,
        domain,
        cat,
        inventory_path=inventory_path,
    )

    total_static = 0
    translatable = 0
    overrides: list[dict[str, Any]] = []

    for item in extracted_items:
        total_static += 1
        no_str = re.sub(r"'(?:''|[^'])*'", "''", item["sql"])
        nparams = len(re.findall(r"\?\d*", no_str))
        dummy_params = [None] * nparams
        res = translate_dml(
            item["sql"],
            dummy_params,
            d1_meta={"last_row_id": 1, "changes": 1},
            schema=cat,
            target_schema=domain,
        )
        if res.status == "ok":
            translatable += 1
        else:
            reason = res.reason or "unsupported"
            disposition, rationale = classify_untranslatable_disposition(
                domain,
                item["file"],
                item["table"],
                reason,
                item["sql"],
                runtimes=item.get("runtimes", ()),
            )
            overrides.append(
                {
                    "file": item["file"],
                    "function": item.get("function", "<module>"),
                    "occurrence_index": item.get("occurrence_index", 0),
                    "verb": item["verb"],
                    "table": item["table"],
                    "runtimes": list(item.get("runtimes", [])),
                    "reason": reason,
                    "disposition": disposition,
                    "rationale": rationale,
                    "sql_preview": re.sub(r"\s+", " ", item["sql"]).strip()[:180],
                }
            )

    overrides.sort(key=lambda x: (x["file"], x["table"], x["verb"], x["occurrence_index"]))
    rate = round(translatable / total_static, 4) if total_static > 0 else 0.0
    out: dict[str, Any] = {
        "domain": domain,
        "source": source_mode,
        "table_count": len(cat.tables),
        "total_static_statements": total_static,
        "translatable_count": translatable,
        "unsupported_count": len(overrides),
        "translatable_rate": rate,
        "dynamic_template_count": dynamic_templates,
        "overrides": overrides,
    }
    if domain == "ops":
        outbox_cnt = sum(1 for o in overrides if o["disposition"] == "exclude_self_referential_outbox")
        denom_excl = total_static - outbox_cnt
        out["excl_self_referential_outbox_total"] = denom_excl
        out["excl_self_referential_outbox_rate"] = round(translatable / denom_excl, 4) if denom_excl > 0 else 0.0
    out.update(inv_meta)
    return out


def measure_all_6domain_static_coverage(repo_root: Path = REPO_ROOT) -> dict[str, dict[str, Any]]:
    return {
        dom: measure_domain_static_coverage(repo_root, dom, default_domain_schema(dom))
        for dom in EXTENDED_DOMAINS
    }


# ---------------------------------------------------------------------------
# Golden Corpus Construction for All 6 Extended Domains
# ---------------------------------------------------------------------------


def _compute_expected_sqlite_rows_domain(
    domain_sql: str,
    setup_sqlite_sql: list[dict[str, Any]],
    input_sql: str,
    input_params: list[Any],
    d1_meta: dict[str, Any] | None,
    verify_table: str,
    verify_order_by: list[str],
    clock_columns: list[str],
) -> list[dict[str, Any]]:
    return learning_builder._compute_expected_sqlite_rows(
        learning_sql=domain_sql,
        setup_sqlite_sql=setup_sqlite_sql,
        input_sql=input_sql,
        input_params=input_params,
        d1_meta=d1_meta,
        verify_table=verify_table,
        verify_order_by=verify_order_by,
        clock_columns=clock_columns,
    )


def _build_domain_case(
    *,
    domain: str,
    case_id: str,
    category: str,
    description: str,
    input_sql: str,
    input_params: list[Any],
    schema: LearningSchemaCatalog,
    domain_sql: str,
    d1_meta: dict[str, Any] | None = None,
    setup_sqlite_sql: list[dict[str, Any]] | None = None,
    verify_table: str | None = None,
    verify_order_by: list[str] | None = None,
    clock_columns: list[str] | None = None,
    expected_status: str = "ok",
    expected_reason: str | None = None,
) -> dict[str, Any]:
    res = translate_dml(
        input_sql,
        input_params,
        d1_meta=d1_meta,
        schema=schema,
        target_schema=domain,
    )
    if res.status != expected_status:
        raise AssertionError(
            f"[{domain}] Corpus case {case_id!r} expected status={expected_status!r}, "
            f"got {res.status!r} (reason={res.reason!r})"
        )
    if expected_reason is not None and res.reason != expected_reason:
        raise AssertionError(
            f"[{domain}] Corpus case {case_id!r} expected reason={expected_reason!r}, got {res.reason!r}"
        )

    expected_pg_statements = [
        {"sql": s.sql, "params": [learning_builder._encode_json_param(p) for p in s.params]}
        for s in res.statements
    ]
    expected_rows: list[dict[str, Any]] | None = None
    if res.status == "ok" and verify_table:
        expected_rows = _compute_expected_sqlite_rows_domain(
            domain_sql=domain_sql,
            setup_sqlite_sql=setup_sqlite_sql or [],
            input_sql=input_sql,
            input_params=input_params,
            d1_meta=d1_meta,
            verify_table=verify_table,
            verify_order_by=verify_order_by or [],
            clock_columns=clock_columns or [],
        )

    return {
        "id": case_id,
        "domain": domain,
        "category": category,
        "description": description,
        "setup_sqlite_sql": setup_sqlite_sql or [],
        "input_sql": input_sql,
        "input_params": [learning_builder._encode_json_param(p) for p in input_params],
        "d1_meta": d1_meta,
        "expected_status": res.status,
        "expected_reason": res.reason,
        "expected_table": res.table,
        "expected_tables": list(res.tables),
        "expected_read_tables": list(res.read_tables),
        "expected_injected_identity": res.injected_identity,
        "expected_pg_statements": expected_pg_statements,
        "verify_table": verify_table,
        "verify_order_by": verify_order_by or [],
        "clock_columns": clock_columns or [],
        "expected_rows": expected_rows,
    }


def build_6domain_golden_cases(
    repo_root: Path = REPO_ROOT,
    schemas: dict[str, LearningSchemaCatalog] | None = None,
) -> list[dict[str, Any]]:
    """Build comprehensive deterministic golden cases for all 6 extended domains."""
    cats = schemas or {d: load_domain_schema(d) for d in EXTENDED_DOMAINS}
    ddls = {
        d: (repo_root / "worker" / "domain-schemas" / f"{d}.sql").read_text(encoding="utf-8")
        for d in EXTENDED_DOMAINS
    }
    cases: list[dict[str, Any]] = []

    def add(domain: str, **kwargs: Any) -> None:
        cases.append(
            _build_domain_case(
                domain=domain,
                schema=cats[domain],
                domain_sql=ddls[domain],
                **kwargs,
            )
        )

    # =====================================================================
    # 1. MARKET DOMAIN
    # =====================================================================
    add(
        "market",
        case_id="market_stock_prices_a10_identity_upsert",
        category="a10_identity",
        description="market.stock_prices single-row INSERT omitting INTEGER PRIMARY KEY injects d1_meta.last_row_id + ON CONFLICT DO UPDATE",
        input_sql=(
            "INSERT INTO stock_prices (stock_id, date, open, high, low, close, adj_close, volume, avg_price) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(stock_id, date) DO UPDATE SET "
            "open=excluded.open, high=excluded.high, low=excluded.low, close=excluded.close, "
            "adj_close=COALESCE(excluded.adj_close, stock_prices.adj_close), volume=excluded.volume, avg_price=excluded.avg_price"
        ),
        input_params=[2330, "2026-12-20", 1050.0, 1065.0, 1045.0, 1060.0, 1060.0, 25000000, 1057.5],
        d1_meta={"last_row_id": 4201, "changes": 1},
        verify_table="stock_prices",
        verify_order_by=["id"],
        clock_columns=["created_at"],
    )

    add(
        "market",
        case_id="market_canonical_summary_instr_upsert",
        category="domain_dml",
        description="market.canonical_market_summary_daily ON CONFLICT DO UPDATE using INSTR(source, excluded.source) -> STRPOS (ASCII + UTF-8)",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO canonical_market_summary_daily "
                    "(date, market_segment, advance_count, unchanged_count, decline_count, total_volume, total_value, "
                    "source, lineage_json, as_of_date) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": ["2026-12-20", "TWSE", 510.0, 80.0, 410.0, 3200000000.0, 380000000000.0, "twse_mi", '{"v":1}', "2026-12-20"],
            }
        ],
        input_sql=(
            "INSERT INTO canonical_market_summary_daily "
            "(date, market_segment, advance_count, unchanged_count, decline_count, total_volume, total_value, "
            "source, lineage_json, as_of_date) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(date, market_segment) DO UPDATE SET "
            "advance_count=COALESCE(excluded.advance_count, canonical_market_summary_daily.advance_count), "
            "source=CASE WHEN INSTR(canonical_market_summary_daily.source, excluded.source) > 0 "
            "THEN canonical_market_summary_daily.source "
            "ELSE canonical_market_summary_daily.source || ';' || excluded.source END, "
            "lineage_json=excluded.lineage_json, as_of_date=excluded.as_of_date"
        ),
        input_params=["2026-12-20", "TWSE", None, 80.0, 410.0, 3200000000.0, 380000000000.0, "twse_margin", '{"v":2}', "2026-12-20"],
        verify_table="canonical_market_summary_daily",
        verify_order_by=["date", "market_segment"],
        clock_columns=["created_at"],
    )

    add(
        "market",
        case_id="market_stock_profiles_trim_ascii_space_parity",
        category="domain_dml",
        description="market.stock_profiles TRIM(sector) strips ASCII spaces only (preserves tab-only string identically to SQLite)",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO stock_profiles (id, symbol, name, sector, updated_at) VALUES (?, ?, ?, ?, ?)",
                "params": [1, "2330", "TSMC", "  Semiconductor  ", "2026-12-20 00:00:00"],
            },
            {
                "sql": "INSERT INTO stock_profiles (id, symbol, name, sector, updated_at) VALUES (?, ?, ?, ?, ?)",
                "params": [2, "2317", "Hon Hai", "   ", "2026-12-20 00:00:00"],
            },
            {
                "sql": "INSERT INTO stock_profiles (id, symbol, name, sector, updated_at) VALUES (?, ?, ?, ?, ?)",
                "params": [3, "2454", "MediaTek", "\t", "2026-12-20 00:00:00"],
            },
        ],
        input_sql="UPDATE stock_profiles SET sector=NULL WHERE sector IS NOT NULL AND TRIM(sector)<>''",
        input_params=[],
        verify_table="stock_profiles",
        verify_order_by=["id"],
    )

    add(
        "market",
        case_id="market_stock_profiles_trim_2arg_custom_chars",
        category="domain_dml",
        description="market.stock_profiles 2-arg TRIM(name, '_-') -> BTRIM exact parity",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO stock_profiles (id, symbol, name, sector, updated_at) VALUES (?, ?, ?, ?, ?)",
                "params": [1, "2330", "__台積電--", "Semi", "2026-12-20 00:00:00"],
            },
        ],
        input_sql="UPDATE stock_profiles SET name = TRIM(name, '_-') WHERE symbol = ?",
        input_params=["2330"],
        verify_table="stock_profiles",
        verify_order_by=["id"],
    )

    add(
        "market",
        case_id="market_finlab_taxonomy_or_replace_and_delete",
        category="a3_or_replace",
        description="market.finlab_taxonomy_tags INSERT OR REPLACE resets omitted weight=1 default",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO finlab_taxonomy_tags (symbol, tag, tag_type, source, weight, lineage_json, as_of_date, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": ["2330", "Semiconductors", "industry", "finlab.security_categories", 0.5, '{"old":1}', "2026-12-19", "2026-12-19 00:00:00"],
            }
        ],
        input_sql=(
            "INSERT OR REPLACE INTO finlab_taxonomy_tags (symbol, tag, tag_type, source, lineage_json, as_of_date, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        ),
        input_params=["2330", "Semiconductors", "industry", "finlab.security_categories", '{"new":2}', "2026-12-20", "2026-12-20 00:00:00"],
        verify_table="finlab_taxonomy_tags",
        verify_order_by=["symbol", "tag", "tag_type", "source"],
    )

    add(
        "market",
        case_id="market_retention_receipt_changes_guard",
        category="retention_batch_companion",
        description="market_retention_releases_v1 receipt INSERT with changes() guard succeeds when d1_meta.prev_changes matches prior DML changes",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO finlab_taxonomy_tags (symbol, tag, tag_type, source, lineage_json, as_of_date, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": ["2330", "Semi", "industry", "src", "{}", "2026-12-19", "2026-12-19 00:00:00"],
            },
            {
                "sql": "DELETE FROM finlab_taxonomy_tags WHERE symbol = ? AND tag = ? AND tag_type = ? AND source = ?",
                "params": ["2330", "Semi", "industry", "src"],
            },
        ],
        input_sql=(
            "INSERT INTO market_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)"
        ),
        input_params=["art-mkt-2026-12-20", "sha256:" + "a" * 64, "finlab_taxonomy_tags", 1, 1],
        d1_meta={"prev_changes": 1, "changes": 1},
        verify_table="market_retention_releases_v1",
        verify_order_by=["artifact_id"],
        clock_columns=["released_at"],
    )

    # =====================================================================
    # 2. OPS DOMAIN
    # =====================================================================
    add(
        "ops",
        case_id="ops_scheduler_locks_param_datetime_modifier",
        category="a9_clock_tz",
        description="ops.scheduler_locks INSERT ... ON CONFLICT DO UPDATE with validated bound-parameter datetime('now', '+300 seconds')",
        input_sql=(
            "INSERT INTO scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, datetime('now', ?)) "
            "ON CONFLICT(lock_key) DO UPDATE SET owner=excluded.owner, run_date=excluded.run_date, "
            "run_id=excluded.run_id, created_at=excluded.created_at, expires_at=excluded.expires_at "
            "WHERE scheduler_locks.expires_at IS NULL OR scheduler_locks.expires_at <= CURRENT_TIMESTAMP "
            "RETURNING lock_key"
        ),
        input_params=["premarket-v3", "worker-1", "2026-12-20", "run-1", "+300 seconds"],
        verify_table="scheduler_locks",
        verify_order_by=["lock_key"],
        clock_columns=["created_at", "expires_at"],
    )

    add(
        "ops",
        case_id="ops_scheduler_locks_param_datetime_null_modifier",
        category="a9_clock_tz",
        description="ops.scheduler_locks datetime('now', NULL) evaluates to NULL identically on SQLite and PG16",
        input_sql=(
            "INSERT INTO scheduler_locks (lock_key, owner, run_date, run_id, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?, datetime('now', ?))"
        ),
        input_params=["null-mod-lock", "worker-1", "2026-12-20", "run-null", "2026-12-20 00:00:00", None],
        verify_table="scheduler_locks",
        verify_order_by=["lock_key"],
    )

    add(
        "ops",
        case_id="ops_maintenance_lease_acquire_and_reclaim",
        category="a9_clock_tz",
        description="ops.maintenance_task_leases UPDATE with two bound-parameter datetime('now', ?) modifiers",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO maintenance_task_leases (lease_group, task_name, owner_id, lease_expires_at, acquired_at, heartbeat_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)"
                ),
                "params": ["d1-maint", "old-task", "owner-1", "2026-12-20 01:00:00", "2020-01-01 00:00:00", "2020-01-01 00:00:00"],
            }
        ],
        input_sql=(
            "UPDATE maintenance_task_leases SET task_name=?, owner_id=?, lease_expires_at=datetime('now', ?), "
            "acquired_at=CURRENT_TIMESTAMP, heartbeat_at=CURRENT_TIMESTAMP "
            "WHERE lease_group=? AND owner_id=? AND acquired_at <= datetime('now', ?) RETURNING owner_id"
        ),
        input_params=["new-task", "owner-1", "+600 seconds", "d1-maint", "owner-1", "-60 seconds"],
        verify_table="maintenance_task_leases",
        verify_order_by=["lease_group"],
        clock_columns=["lease_expires_at", "acquired_at", "heartbeat_at"],
    )

    add(
        "ops",
        case_id="ops_scheduler_tickets_date_param_modifier",
        category="a9_clock_tz",
        description="ops.scheduler_execution_tickets_v1 UPDATE using date(?, ?) and datetime('now', ?) bound modifiers",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO scheduler_execution_tickets_v1 "
                    "(ticket_id, dedupe_key, root_ticket_id, task, business_date, run_id, attempt_id, "
                    "ticket_kind, status, status_authority, attempt_count, payload_checksum, last_summary, "
                    "started_at, accepted_at, expires_at, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": [
                    "tkt-1", "dk-1", "tkt-1", "premarket-v3", "2026-12-19", "run-1", "att-1",
                    "physical_root", "running", "scheduler_http", 1, "chk-1", "dispatched",
                    "2020-01-01 00:00:00", "2020-01-01 00:00:00", "2028-01-01 00:00:00",
                    "2020-01-01 00:00:00", "2020-01-01 00:00:00",
                ],
            }
        ],
        input_sql=(
            "UPDATE scheduler_execution_tickets_v1 SET status='error', last_summary=?, last_error=?, "
            "completed_at=CURRENT_TIMESTAMP "
            "WHERE status='running' AND business_date BETWEEN date(?, ?) AND ? AND task=? "
            "AND ticket_kind='physical_root' AND status_authority='scheduler_http' "
            "AND last_summary=? AND started_at <= datetime('now', ?)"
        ),
        input_params=[
            "timed_out", "abandoned", "2026-12-20", "-3 days", "2026-12-20",
            "premarket-v3", "dispatched", "-1200 seconds",
        ],
        verify_table="scheduler_execution_tickets_v1",
        verify_order_by=["ticket_id"],
        clock_columns=["completed_at"],
    )

    add(
        "ops",
        case_id="ops_system_logs_a10_identity_insert",
        category="a10_identity",
        description="ops.system_logs single-row INSERT injects d1_meta.last_row_id without advancing PG identity sequence",
        input_sql="INSERT INTO system_logs (level, cron_name, message, meta, created_at) VALUES (?, ?, ?, ?, ?)",
        input_params=["info", "premarket", "ok", '{"rows":10}', "2026-12-20 00:00:00"],
        d1_meta={"last_row_id": 9101, "changes": 1},
        verify_table="system_logs",
        verify_order_by=["id"],
    )

    add(
        "ops",
        case_id="ops_retention_receipt_changes_guard",
        category="retention_batch_companion",
        description="ops_retention_releases_v1 receipt INSERT with changes() guard",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO scheduler_locks (lock_key, owner, run_date, run_id, created_at) VALUES (?, ?, ?, ?, ?)",
                "params": ["tmp-lock", "w1", "2026-12-19", "r1", "2026-12-19 00:00:00"],
            },
            {
                "sql": "DELETE FROM scheduler_locks WHERE lock_key = ?",
                "params": ["tmp-lock"],
            },
        ],
        input_sql=(
            "INSERT INTO ops_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)"
        ),
        input_params=["art-ops-2026-12-20", "sha256:" + "b" * 64, "scheduler_locks", 1, 1],
        d1_meta={"prev_changes": 1, "changes": 1},
        verify_table="ops_retention_releases_v1",
        verify_order_by=["artifact_id"],
        clock_columns=["released_at"],
    )

    # =====================================================================
    # 3. CORE DOMAIN
    # =====================================================================
    add(
        "core",
        case_id="core_stocks_a10_identity_and_upsert",
        category="a10_identity",
        description="core.stocks INSERT omitting id injects d1_meta.last_row_id with ON CONFLICT(symbol) DO UPDATE",
        input_sql=(
            "INSERT INTO stocks (symbol, name, market, sector, in_current_watchlist, source, added_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(symbol) DO UPDATE SET name=excluded.name, sector=excluded.sector, "
            "in_current_watchlist=excluded.in_current_watchlist, updated_at=excluded.updated_at"
        ),
        input_params=["2330", "台積電", "TWSE", "半導體業", 1, "finlab", "2026-12-20 00:00:00", "2026-12-20 00:00:00"],
        d1_meta={"last_row_id": 301, "changes": 1},
        verify_table="stocks",
        verify_order_by=["id"],
    )

    add(
        "core",
        case_id="core_market_risk_a8_types_nan_inf_bool",
        category="a8_types",
        description="core.market_risk INSERT normalizes NaN -> NULL, +Infinity -> float('inf'), bool -> 1/0",
        input_sql=(
            "INSERT INTO market_risk (id, date, vix, twii_close, risk_score, risk_level, foreign_consecutive_sell, calculated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        input_params=[
            1, "2026-12-20",
            {"__pg_mirror_type__": "nan"},
            {"__pg_mirror_type__": "infinity", "value": "Infinity"},
            42, "yellow", True, "2026-12-20 00:00:00",
        ],
        verify_table="market_risk",
        verify_order_by=["id"],
    )

    add(
        "core",
        case_id="core_stocks_delete_glob_escaped",
        category="glob_like",
        description="core.stocks DELETE with GLOB regex metacharacters escaped cleanly",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO stocks (id, symbol, name, market, added_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                "params": [1, "TEST.(1)+", "MatchMe", "TWSE", "2026-12-20 00:00:00", "2026-12-20 00:00:00"],
            },
            {
                "sql": "INSERT INTO stocks (id, symbol, name, market, added_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                "params": [2, "TESTX11", "KeepMe", "TWSE", "2026-12-20 00:00:00", "2026-12-20 00:00:00"],
            },
        ],
        input_sql="DELETE FROM stocks WHERE symbol GLOB ?",
        input_params=["TEST.(1)+"],
        verify_table="stocks",
        verify_order_by=["id"],
    )

    add(
        "core",
        case_id="core_retention_receipt_changes_guard",
        category="retention_batch_companion",
        description="core_retention_releases_v1 receipt INSERT with changes() guard",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO stocks (id, symbol, name, market, added_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                "params": [1, "TMP1", "Tmp", "TWSE", "2026-12-19 00:00:00", "2026-12-19 00:00:00"],
            },
            {
                "sql": "DELETE FROM stocks WHERE id = ?",
                "params": [1],
            },
        ],
        input_sql=(
            "INSERT INTO core_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)"
        ),
        input_params=["art-core-2026-12-20", "sha256:" + "c" * 64, "daily_recommendations", 1, 1],
        d1_meta={"prev_changes": 1, "changes": 1},
        verify_table="core_retention_releases_v1",
        verify_order_by=["artifact_id"],
        clock_columns=["released_at"],
    )

    # =====================================================================
    # 4. PAPER DOMAIN
    # =====================================================================
    add(
        "paper",
        case_id="paper_accounts_update_cash_with_subquery_guard",
        category="domain_dml",
        description="paper.paper_accounts UPDATE cash with arithmetic and UTC timestamp",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                "params": [1, "AI 模擬帳戶", 1000000.0, 1000000.0, "2026-12-19 00:00:00", "2026-12-19 00:00:00"],
            }
        ],
        input_sql="UPDATE paper_accounts SET cash = cash - ?, updated_at = datetime('now') WHERE id = ? AND cash >= ?",
        input_params=[105000.5, 1, 105000.5],
        verify_table="paper_accounts",
        verify_order_by=["id"],
        clock_columns=["updated_at"],
    )

    add(
        "paper",
        case_id="paper_orders_a10_identity_insert",
        category="a10_identity",
        description="paper.paper_orders single-row INSERT injects d1_meta.last_row_id respecting FK paper_accounts(id)",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                "params": [1, "AI 模擬帳戶", 1000000.0, 1000000.0, "2026-12-19 00:00:00", "2026-12-19 00:00:00"],
            }
        ],
        input_sql=(
            "INSERT INTO paper_orders (account_id, symbol, name, side, shares, price, commission, tax, total_cost, source, signal, confidence, note, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        input_params=[1, "2330", "TSMC", "buy", 1000, 1050.0, 1496.0, 0.0, 1051496.0, "auto", "BUY", 0.82, '{"k":1}', "2026-12-20 01:00:00"],
        d1_meta={"last_row_id": 555, "changes": 1},
        verify_table="paper_orders",
        verify_order_by=["id"],
    )

    add(
        "paper",
        case_id="paper_daily_snapshots_upsert_coalesce",
        category="domain_dml",
        description="paper.paper_daily_snapshots ON CONFLICT(account_id, date) DO UPDATE preserving existing twii_value via COALESCE",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                "params": [1, "AI 模擬帳戶", 1000000.0, 1000000.0, "2026-12-19 00:00:00", "2026-12-19 00:00:00"],
            },
            {
                "sql": (
                    "INSERT INTO paper_daily_snapshots (id, account_id, date, cash, positions_value, total_value, pnl, pnl_pct, twii_value, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": [10, 1, "2026-12-20", 900000.0, 100000.0, 1000000.0, 0.0, 0.0, 23150.25, "2026-12-20 05:30:00"],
            },
        ],
        input_sql=(
            "INSERT INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct, twii_value, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(account_id, date) DO UPDATE SET cash=excluded.cash, positions_value=excluded.positions_value, "
            "total_value=excluded.total_value, pnl=excluded.pnl, pnl_pct=excluded.pnl_pct, "
            "twii_value=COALESCE(excluded.twii_value, paper_daily_snapshots.twii_value)"
        ),
        input_params=[1, "2026-12-20", 880000.0, 125000.0, 1005000.0, 5000.0, 0.005, None, "2026-12-20 06:00:00"],
        d1_meta={"last_row_id": 11, "changes": 1},
        verify_table="paper_daily_snapshots",
        verify_order_by=["id"],
    )

    add(
        "paper",
        case_id="paper_retention_receipt_changes_guard",
        category="retention_batch_companion",
        description="paper_retention_releases_v1 receipt INSERT with changes() guard",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO paper_accounts (id, name, cash, initial_cash, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                "params": [99, "Tmp", 1000.0, 1000.0, "2026-12-19 00:00:00", "2026-12-19 00:00:00"],
            },
            {
                "sql": "DELETE FROM paper_accounts WHERE id = ?",
                "params": [99],
            },
        ],
        input_sql=(
            "INSERT INTO paper_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)"
        ),
        input_params=["art-paper-2026-12-20", "sha256:" + "d" * 64, "paper_execution_events", 1, 1],
        d1_meta={"prev_changes": 1, "changes": 1},
        verify_table="paper_retention_releases_v1",
        verify_order_by=["artifact_id"],
        clock_columns=["released_at"],
    )

    # =====================================================================
    # 5. RESEARCH DOMAIN
    # =====================================================================
    add(
        "research",
        case_id="research_backtest_results_or_ignore_conflict",
        category="a3_or_ignore",
        description="research.backtest_results INSERT OR IGNORE preserves existing row on UNIQUE(run_date, strategy, timerange)",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO backtest_results (id, run_date, strategy, timerange, total_trades, win_rate, sharpe, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": [1, "2026-12-20", "s12_v1", "2024-2026", 120, 0.58, 1.45, "2026-12-20 00:00:00"],
            }
        ],
        input_sql=(
            "INSERT OR IGNORE INTO backtest_results (run_date, strategy, timerange, total_trades, win_rate, sharpe, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        ),
        input_params=["2026-12-20", "s12_v1", "2024-2026", 999, 0.99, 9.99, "2026-12-20 01:00:00"],
        d1_meta={"last_row_id": 2, "changes": 0},
        verify_table="backtest_results",
        verify_order_by=["id"],
    )

    add(
        "research",
        case_id="research_strategy_mining_candidates_upsert",
        category="domain_dml",
        description="research.strategy_mining_candidates INSERT + UPDATE with FK strategy_mining_runs",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO strategy_mining_runs "
                    "(run_id, run_date, feature_registry_version, feature_pool_count, core_prior_count, evidence_watch_count, config_json, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": ["mine-2026-12", "2026-12-20", "v1", 64, 12, 8, "{}", "2026-12-20 00:00:00", "2026-12-20 00:00:00"],
            },
            {
                "sql": (
                    "INSERT INTO strategy_mining_candidates "
                    "(candidate_id, run_id, factor_ids_json, validation_status, promotion_state, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": ["cand-1", "mine-2026-12", '["f1","f2"]', "research_candidate", "research_candidate", "2026-12-20 00:00:00", "2026-12-20 00:00:00"],
            },
        ],
        input_sql=(
            "UPDATE strategy_mining_candidates SET validation_status = ?, promotion_state = ?, novelty_score = ?, "
            "updated_at = CURRENT_TIMESTAMP WHERE candidate_id = ? AND run_id = ?"
        ),
        input_params=["validated", "shadow_ready", 0.78, "cand-1", "mine-2026-12"],
        verify_table="strategy_mining_candidates",
        verify_order_by=["candidate_id"],
        clock_columns=["updated_at"],
    )

    add(
        "research",
        case_id="research_retention_receipt_changes_guard",
        category="retention_batch_companion",
        description="research_retention_releases_v1 receipt INSERT with changes() guard",
        setup_sqlite_sql=[
            {
                "sql": "INSERT INTO backtest_results (id, run_date, strategy, timerange, created_at) VALUES (?, ?, ?, ?, ?)",
                "params": [99, "2026-12-19", "tmp", "1y", "2026-12-19 00:00:00"],
            },
            {
                "sql": "DELETE FROM backtest_results WHERE id = ?",
                "params": [99],
            },
        ],
        input_sql=(
            "INSERT INTO research_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)"
        ),
        input_params=["art-res-2026-12-20", "sha256:" + "e" * 64, "strategy_mining_candidates", 1, 1],
        d1_meta={"prev_changes": 1, "changes": 1},
        verify_table="research_retention_releases_v1",
        verify_order_by=["artifact_id"],
        clock_columns=["released_at"],
    )

    # =====================================================================
    # 6. EXECUTION DOMAIN
    # =====================================================================
    add(
        "execution",
        case_id="execution_broker_intents_upsert_and_state_transition",
        category="domain_dml",
        description="execution.broker_execution_intents INSERT + ON CONFLICT(intent_id) DO UPDATE state transition",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO broker_execution_intents "
                    "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, "
                    "requested_shares, limit_price, intent_json, packet_json, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": [
                    "int-1", "idem-1", 1, "2026-12-20", "2330", "buy", "RESERVED", "h1", "paper_sim",
                    1000, 1050.0, "{}", "{}", "2026-12-20 01:00:00", "2026-12-20 01:00:00",
                ],
            }
        ],
        input_sql=(
            "UPDATE broker_execution_intents SET status = ?, updated_at = CURRENT_TIMESTAMP "
            "WHERE intent_id = ? AND status = 'RESERVED'"
        ),
        input_params=["SUBMITTING", "int-1"],
        verify_table="broker_execution_intents",
        verify_order_by=["intent_id"],
        clock_columns=["updated_at"],
    )

    add(
        "execution",
        case_id="execution_broker_legs_or_ignore_and_events",
        category="a3_or_ignore",
        description="execution.broker_execution_legs INSERT OR IGNORE respecting FK broker_execution_intents",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO broker_execution_intents "
                    "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, "
                    "requested_shares, limit_price, intent_json, packet_json, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": [
                    "int-2", "idem-2", 1, "2026-12-20", "2317", "sell", "SUBMITTING", "h2", "paper_sim",
                    1000, 185.5, "{}", "{}", "2026-12-20 01:00:00", "2026-12-20 01:00:00",
                ],
            }
        ],
        input_sql=(
            "INSERT OR IGNORE INTO broker_execution_legs "
            "(leg_id, intent_id, leg_key, client_tag, lot_type, requested_shares, broker_quantity, status, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        ),
        input_params=[
            "leg-1", "int-2", "board_0", "tag-2317-1", "board_lot", 1000, 1, "RESERVED",
            "2026-12-20 01:00:05", "2026-12-20 01:00:05",
        ],
        verify_table="broker_execution_legs",
        verify_order_by=["leg_id"],
    )

    add(
        "execution",
        case_id="execution_retention_receipt_changes_guard",
        category="retention_batch_companion",
        description="execution_retention_releases_v1 receipt INSERT with changes() guard",
        setup_sqlite_sql=[
            {
                "sql": (
                    "INSERT INTO broker_execution_intents "
                    "(intent_id, idempotency_key, account_id, trade_date, symbol, side, status, packet_hash, approval_scope, "
                    "requested_shares, limit_price, intent_json, packet_json, created_at, updated_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ),
                "params": [
                    "int-tmp", "idem-tmp", 1, "2026-12-19", "2330", "buy", "CANCELLED", "h", "sim",
                    1000, 1000.0, "{}", "{}", "2026-12-19 00:00:00", "2026-12-19 00:00:00",
                ],
            },
            {
                "sql": "DELETE FROM broker_execution_intents WHERE intent_id = ?",
                "params": ["int-tmp"],
            },
        ],
        input_sql=(
            "INSERT INTO execution_retention_releases_v1 (artifact_id, checksum, dataset_id, row_count) "
            "VALUES (?, ?, ?, CASE WHEN changes()=? THEN ? ELSE -1 END)"
        ),
        input_params=["art-exec-2026-12-20", "sha256:" + "f" * 64, "broker_execution_events", 1, 1],
        d1_meta={"prev_changes": 1, "changes": 1},
        verify_table="execution_retention_releases_v1",
        verify_order_by=["artifact_id"],
        clock_columns=["released_at"],
    )

    # =====================================================================
    # 7. EXCLUSIONS, CROSS-DOMAIN ISOLATION & INJECTION REJECTION (100% unsupported)
    # =====================================================================
    rejection_specs: list[tuple[str, str, str, str, str, list[Any], str]] = [
        # (domain, case_id, category, desc, sql, params, expected_reason)
        # s1_exclusions.json enforcement
        (
            "core",
            "excl_core_stock_analysis_reports_rejected",
            "injection_reject",
            "s1_exclusions.json: core.stock_analysis_reports MUST be rejected as table_not_whitelisted",
            "DELETE FROM stock_analysis_reports WHERE id = ?",
            [1],
            "table_not_whitelisted",
        ),
        # Self-referential pg_mirror_outbox* in ops MUST remain forbidden_identifier
        (
            "ops",
            "sec_ops_pg_mirror_outbox_forbidden_prefix",
            "injection_reject",
            "ops.pg_mirror_outbox_v1 remains rejected by pg_ security prefix guard",
            "UPDATE pg_mirror_outbox_v1 SET state = ? WHERE flush_id = ?",
            ["applied", "f1"],
            "forbidden_identifier",
        ),
        # Cross-domain table access (unqualified table from another domain)
        (
            "market",
            "inj_cross_domain_paper_table_in_market",
            "injection_reject",
            "Cross-domain isolation: paper_orders rejected under market domain",
            "DELETE FROM paper_orders WHERE id = ?",
            [1],
            "table_not_whitelisted",
        ),
        (
            "ops",
            "inj_cross_domain_core_table_in_ops",
            "injection_reject",
            "Cross-domain isolation: stocks rejected under ops domain",
            "UPDATE stocks SET pinned = 1 WHERE id = ?",
            [1],
            "table_not_whitelisted",
        ),
        (
            "core",
            "inj_cross_domain_market_table_in_core",
            "injection_reject",
            "Cross-domain isolation: stock_prices rejected under core domain",
            "DELETE FROM stock_prices WHERE stock_id = ?",
            [2330],
            "table_not_whitelisted",
        ),
        (
            "paper",
            "inj_cross_domain_exec_table_in_paper",
            "injection_reject",
            "Cross-domain isolation: broker_execution_intents rejected under paper domain",
            "DELETE FROM broker_execution_intents WHERE intent_id = ?",
            ["i1"],
            "table_not_whitelisted",
        ),
        (
            "research",
            "inj_cross_domain_ops_table_in_research",
            "injection_reject",
            "Cross-domain isolation: scheduler_locks rejected under research domain",
            "DELETE FROM scheduler_locks WHERE lock_key = ?",
            ["k1"],
            "table_not_whitelisted",
        ),
        (
            "execution",
            "inj_cross_domain_learning_table_in_execution",
            "injection_reject",
            "Cross-domain isolation: predictions (learning) rejected under execution domain",
            "DELETE FROM predictions WHERE id = ?",
            [1],
            "table_not_whitelisted",
        ),
        # Cross-schema prefix injections (explicit schema.table)
        (
            "market",
            "inj_schema_prefix_paper_in_market",
            "injection_reject",
            "Schema-qualified paper.paper_orders rejected under market domain",
            "DELETE FROM paper.paper_orders WHERE id = ?",
            [1],
            "schema_prefix_not_allowed",
        ),
        (
            "market",
            "inj_schema_prefix_own_market",
            "injection_reject",
            "Self schema-qualified market.stock_prices rejected (only unqualified names allowed)",
            "DELETE FROM market.stock_prices WHERE id = ?",
            [1],
            "schema_prefix_not_allowed",
        ),
        (
            "ops",
            "inj_schema_prefix_pg_catalog_in_ops",
            "injection_reject",
            "pg_catalog.pg_class rejected under ops domain",
            "DELETE FROM pg_catalog.pg_class WHERE relname = ?",
            ["x"],
            "schema_prefix_not_allowed",
        ),
        (
            "core",
            "inj_schema_prefix_information_schema_in_core",
            "injection_reject",
            "information_schema subquery rejected under core domain",
            "DELETE FROM stocks WHERE symbol IN (SELECT table_name FROM information_schema.tables)",
            [],
            "schema_prefix_not_allowed",
        ),
        (
            "paper",
            "inj_schema_prefix_public_in_paper",
            "injection_reject",
            "public.paper_orders rejected under paper domain",
            "DELETE FROM public.paper_orders WHERE id = ?",
            [1],
            "schema_prefix_not_allowed",
        ),
        # Multi-statement, comments, CTE smuggling, forbidden DDL/admin verbs
        (
            "market",
            "inj_multi_stmt_semicolon_market",
            "injection_reject",
            "Multi-statement semicolon injection rejected under market",
            "DELETE FROM stock_prices WHERE id = ?; DROP TABLE market.stock_prices",
            [1],
            "semicolon_not_allowed",
        ),
        (
            "paper",
            "inj_line_comment_paper",
            "injection_reject",
            "Inline -- SQL comment rejected under paper (§10-4)",
            "DELETE FROM paper_orders WHERE id = ? -- bypass",
            [1],
            "comment_not_allowed",
        ),
        (
            "ops",
            "inj_block_comment_ops",
            "injection_reject",
            "Block /* */ SQL comment rejected under ops (§10-4)",
            "DELETE FROM scheduler_locks /* ; DROP TABLE x */ WHERE lock_key = ?",
            ["k1"],
            "comment_not_allowed",
        ),
        (
            "research",
            "inj_cte_smuggling_research",
            "injection_reject",
            "Arbitrary WITH CTE smuggling rejected under research",
            "WITH x AS (SELECT 1) DELETE FROM backtest_results WHERE id = ?",
            [1],
            "unsupported_statement",
        ),
        (
            "execution",
            "inj_pragma_forbidden_execution",
            "injection_reject",
            "PRAGMA statement rejected under execution",
            "PRAGMA table_info(broker_execution_intents)",
            [],
            "unsupported_statement",
        ),
        (
            "core",
            "inj_attach_database_core",
            "injection_reject",
            "ATTACH DATABASE rejected under core",
            "ATTACH DATABASE '/tmp/evil.db' AS evil",
            [],
            "unsupported_statement",
        ),
        (
            "ops",
            "inj_alter_table_ops",
            "injection_reject",
            "ALTER TABLE DDL rejected under ops",
            "ALTER TABLE scheduler_locks ADD COLUMN evil TEXT",
            [],
            "unsupported_statement",
        ),
        (
            "paper",
            "inj_drop_table_paper",
            "injection_reject",
            "DROP TABLE DDL rejected under paper",
            "DROP TABLE paper_orders",
            [],
            "unsupported_statement",
        ),
        # Dangerous PG functions + non-whitelisted SQLite functions
        (
            "ops",
            "inj_pg_sleep_ops",
            "injection_reject",
            "pg_sleep rejected under ops",
            "UPDATE scheduler_locks SET owner = pg_sleep(5) WHERE lock_key = ?",
            ["k1"],
            "function_not_whitelisted",
        ),
        (
            "paper",
            "inj_dblink_paper",
            "injection_reject",
            "dblink rejected under paper",
            "UPDATE paper_accounts SET name = dblink('host=evil', 'select 1') WHERE id = ?",
            [1],
            "function_not_whitelisted",
        ),
        (
            "execution",
            "inj_set_config_execution",
            "injection_reject",
            "set_config rejected under execution",
            "UPDATE broker_execution_intents SET blocked_reason = set_config('search_path', 'public', false) WHERE intent_id = ?",
            ["i1"],
            "function_not_whitelisted",
        ),
        (
            "market",
            "inj_lo_import_market",
            "injection_reject",
            "lo_import rejected under market",
            "UPDATE stock_profiles SET name = lo_import('/etc/passwd') WHERE id = ?",
            [1],
            "function_not_whitelisted",
        ),
        # Parameterized datetime modifier injection & F9 rejections
        (
            "ops",
            "inj_datetime_param_sqli_ops",
            "injection_reject",
            "SQL injection payload inside datetime('now', ?) parameter rejected fail-closed",
            "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?",
            ["+1 second'; DROP TABLE ops.scheduler_locks; --", "k1"],
            "unsupported_datetime_modifier",
        ),
        (
            "ops",
            "inj_datetime_param_month_f9_ops",
            "injection_reject",
            "F9: '+1 month' inside datetime('now', ?) rejected fail-closed",
            "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?",
            ["+1 month", "k1"],
            "unsupported_datetime_modifier",
        ),
        (
            "core",
            "inj_datetime_literal_year_f9_core",
            "injection_reject",
            "F9: '-1 year' literal modifier rejected fail-closed",
            "DELETE FROM alert_notifications WHERE created_at < datetime('now', '-1 year')",
            [],
            "unsupported_datetime_modifier",
        ),
        (
            "ops",
            "inj_datetime_param_localtime_ops",
            "injection_reject",
            "Non-interval modifier 'localtime' inside datetime('now', ?) rejected fail-closed",
            "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?",
            ["localtime", "k1"],
            "unsupported_datetime_modifier",
        ),
        (
            "ops",
            "inj_datetime_param_overflow_ops",
            "injection_reject",
            "Interval overflow magnitude inside datetime('now', ?) rejected fail-closed",
            "UPDATE scheduler_locks SET expires_at = datetime('now', ?) WHERE lock_key = ?",
            ["+999999999999 days", "k1"],
            "unsupported_datetime_modifier",
        ),
        # Cross-domain retention receipt guard + F10/F13/A10 boundaries
        (
            "ops",
            "unsupported_cross_domain_receipt_changes_guard",
            "unsupported_syntax",
            "changes() on non-receipt table run_artifacts rejected under ops",
            "UPDATE scheduler_locks SET owner = changes() WHERE lock_key = ?",
            ["k1"],
            "changes_outside_receipt_guard",
        ),
        (
            "paper",
            "unsupported_paper_sum_real_f10",
            "unsupported_syntax",
            "F10: SUM(REAL) on paper_settlements.amount remains unsupported",
            "UPDATE paper_accounts SET cash = cash + (SELECT SUM(amount) FROM paper_settlements WHERE account_id = paper_accounts.id) WHERE id = ?",
            [1],
            "sum_non_bigint_unsupported",
        ),
        (
            "market",
            "unsupported_market_rowid_delete_a10",
            "unsupported_syntax",
            "A10: bare rowid subquery DELETE on finlab_taxonomy_tags remains forbidden_identifier",
            "DELETE FROM finlab_taxonomy_tags WHERE rowid IN (SELECT rowid FROM finlab_taxonomy_tags WHERE symbol = ?)",
            ["2330"],
            "forbidden_identifier",
        ),
        (
            "paper",
            "unsupported_paper_json_set_f13",
            "unsupported_syntax",
            "F13: json_set() remains non-whitelisted under paper",
            "UPDATE paper_execution_events SET detail_json = json_set(COALESCE(detail_json, '{}'), '$.a', ?) WHERE id = ?",
            ["v", 1],
            "function_not_whitelisted",
        ),
        (
            "market",
            "unsupported_market_instr_non_text",
            "unsupported_syntax",
            "INSTR on non-TEXT column rejected fail-closed",
            "DELETE FROM stock_prices WHERE INSTR(volume, '0') > 0",
            [],
            "unsupported_type_coercion",
        ),
        (
            "market",
            "unsupported_market_trim_non_text",
            "unsupported_syntax",
            "TRIM on non-TEXT column rejected fail-closed",
            "DELETE FROM stock_prices WHERE TRIM(volume) = '0'",
            [],
            "unsupported_type_coercion",
        ),
    ]

    for dom, cid, cat, desc, sql, params, exp_reason in rejection_specs:
        add(
            dom,
            case_id=cid,
            category=cat,
            description=desc,
            input_sql=sql,
            input_params=params,
            expected_status="unsupported",
            expected_reason=exp_reason,
        )

    return cases


def build_6domain_corpus_document(
    repo_root: Path = REPO_ROOT,
    schemas: dict[str, LearningSchemaCatalog] | None = None,
) -> dict[str, Any]:
    cases = build_6domain_golden_cases(repo_root=repo_root, schemas=schemas)
    return {
        "schema_version": CORPUS_6DOMAIN_SCHEMA_VERSION,
        "domains": list(EXTENDED_DOMAINS),
        "case_count": len(cases),
        "cases": cases,
    }


def render_6domain_translation_report(
    coverage_by_domain: dict[str, dict[str, Any]],
    corpus_doc: dict[str, Any],
) -> str:
    """Render human-reference `scripts/cloudsql/x3_6domain_translation_report.md` from live X-2 r3 coverage.

    CR r2 F1: report omits brittle hardcoded line numbers (lists `File` + `Function` instead) and
    is NOT byte-diffed in CI so unrelated PRs shifting lines never break CI.
    """
    lines: list[str] = []
    lines.append("# X-3 (Card #946): 6-Domain SQL Translator Coverage & Sentence-by-Sentence Disposition Report")
    lines.append("")
    lines.append("- **SPEC**: `output/cloudsql-stage2-3-plan-799-20261221/SPEC.md` (§3.1 X-3) + Wei `12/25` decision (direct PG SQL rewrite; translator serves as draft generator for Card `#953`)")
    lines.append("- **Parent**: `#799` | **Stacked on**: Card `#945` (PR `#878` r3 X-2 7-domain writer inventory)")
    lines.append("- **Exit Criterion (`12/25` update)**: 90% coverage is **no longer** the exit bar; **every single sentence has an explicit conclusion (0 unclassified, 0 `catchup_only`, 0 `row_image`)**.")
    lines.append("  - Formal production untranslatable writes -> **`manual_pg_rewrite`（要人寫 PG 版）** (direct native PG SQL rewrite in Card `#953`; `row_image` & `catchup_only` cancelled).")
    lines.append("  - Dynamically interpolated SQL templates not readable by static string extraction -> **`not_measured`（沒量到）** (listed below with `File` + `Function` for Card `#953` handoff).")
    lines.append("  - Self-referential `ops.pg_mirror_outbox_v1` / `pg_mirror_outbox_parts_v1` -> **`exclude_self_referential_outbox`** (never weaken `pg_` prefix guard).")
    lines.append("  - Offline `tools_scripts`-only repair scripts -> **`one_off_tool`**; retired dead-column scripts -> **`retire_dead_sql`**.")
    lines.append("- **Guardrails respected**:")
    lines.append("  - `learning` domain translation output is **100% unchanged** (byte-for-byte golden equivalence verified against `scripts/cloudsql/pg_mirror_golden_corpus.json`).")
    lines.append("  - **Zero** new domain dual-write activation (`db:routing:v1:<domain>` untouched; 0 native-identity hits).")
    lines.append("  - `scripts/cloudsql/s1_exclusions.json` enforced **fail-closed** for all 6 non-`learning` domains (CR r1 F1: missing/malformed file raises `FileNotFoundError`/`ValueError`; `core.stock_analysis_reports` excluded). **Packaging note**: bundle the 6 `<domain>.sql` schemas and `scripts/cloudsql/s1_exclusions.json` in `Dockerfile` and `.dockerignore` before enabling any non-`learning` domain in controller.")
    lines.append("  - **No security or F7–F13 parity boundary loosened**.")
    lines.append("  - **Line-number independence (CR r2 F1)**: matching uses `(file, verb, table)` occurrence order (zero line-distance coupling); this report lists `File` + `Function` with zero hardcoded line numbers and is a reference artifact (CI checks live conclusions/counts, not report byte diff).")
    lines.append("")

    # Summary table
    lines.append("## 1. Per-Domain Static SQL Coverage & Conclusion Summary")
    lines.append("")
    lines.append(
        "| Domain | Whitelist Tables | X-2 r3 Active Static | Extracted Pure Static | Direct Translate (`ok`) | Untranslatable (`unsupported`) | Static Rate (info) | Unextracted (`not_measured` / regex / outbox) | Conclusion Status |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---|")

    tot_tables = tot_inv = tot_ext = tot_ok = tot_unsup = tot_unext = 0
    for dom in EXTENDED_DOMAINS:
        c = coverage_by_domain[dom]
        tot_tables += c["table_count"]
        tot_inv += c["inventory_static_writer_count"]
        tot_ext += c["total_static_statements"]
        tot_ok += c["translatable_count"]
        tot_unsup += c["unsupported_count"]
        tot_unext += c["inventory_unextracted_dynamic_count"]
        pct = f"{c['translatable_rate'] * 100:.2f}%"
        if dom == "ops":
            excl_pct = f"{c['excl_self_referential_outbox_rate'] * 100:.2f}%"
            rate_cell = f"**{pct}** ({excl_pct} excl. outbox)"
        else:
            rate_cell = f"**{pct}**"
        ov_disp = Counter(o["disposition"] for o in c["overrides"])
        un_disp = Counter(u["disposition"] for u in c["unextracted_dynamic_fragments"])
        parts: list[str] = []
        if ov_disp.get("manual_pg_rewrite"):
            parts.append(f"要人寫 PG 版={ov_disp['manual_pg_rewrite']}")
        if ov_disp.get("exclude_self_referential_outbox") or un_disp.get("exclude_self_referential_outbox"):
            parts.append(
                f"outbox={ov_disp.get('exclude_self_referential_outbox', 0) + un_disp.get('exclude_self_referential_outbox', 0)}"
            )
        if ov_disp.get("one_off_tool"):
            parts.append(f"`one_off_tool`={ov_disp['one_off_tool']}")
        if ov_disp.get("retire_dead_sql"):
            parts.append(f"`retire_dead_sql`={ov_disp['retire_dead_sql']}")
        if un_disp.get("not_measured"):
            parts.append(f"沒量到={un_disp['not_measured']}")
        if un_disp.get("non_sql_regex_filter"):
            parts.append(f"regex={un_disp['non_sql_regex_filter']}")
        status = "✅ 0 未分類" + (f"（{', '.join(parts)}）" if parts else "（100% 直接翻譯）")
        lines.append(
            f"| `{dom}` | {c['table_count']} | {c['inventory_static_writer_count']} | "
            f"{c['total_static_statements']} | {c['translatable_count']} | {c['unsupported_count']} | "
            f"{rate_cell} | {c['inventory_unextracted_dynamic_count']} | {status} |"
        )

    tot_rate = (tot_ok / tot_ext * 100) if tot_ext else 0.0
    outbox_cnt = sum(
        1
        for o in coverage_by_domain["ops"]["overrides"]
        if o["disposition"] == "exclude_self_referential_outbox"
    )
    excl_tot = tot_ext - outbox_cnt
    excl_rate = (tot_ok / excl_tot * 100) if excl_tot else 0.0
    lines.append(
        f"| **6-Domain Total** | **{tot_tables}** | **{tot_inv}** | **{tot_ext}** | "
        f"**{tot_ok}** | **{tot_unsup}** | **{tot_rate:.2f}%** ({excl_rate:.2f}% excl. outbox) | "
        f"**{tot_unext}** | ✅ **100% 有結論（0 未分類、0 `catchup_only`、0 `row_image`）** |"
    )
    lines.append("")

    # Section 2: Why untranslatable writes route to manual_pg_rewrite
    lines.append("## 2. Why Untranslatable Formal Writes Are Marked `manual_pg_rewrite`（要人寫 PG 版）")
    lines.append("")
    lines.append(
        "Per Wei's `12/25` decision (direct native PG SQL rewrite; no 6-domain dual-write, `row_image` & "
        "`catchup_only` cancelled), X-3's translator serves as a draft PG SQL generator for Card `#953`. "
        "All security and F7–F13 semantic parity guardrails remain strictly intact; every untranslatable "
        "formal production statement is explicitly marked **`manual_pg_rewrite`（要人寫 PG 版）**:"
    )
    lines.append("")
    lines.append("- **`ops` (38 untranslatable static)**: 24 formal production writes -> **`manual_pg_rewrite`** (16 F13 JSON mutation/extraction, 4 dynamic backoff/modifier concat, 1 `rowid` DELETE, 1 `VIEW workers_ai_debate_balances_v2`, 1 A10 `INSERT ... SELECT`, 1 `changes()` outside receipt); 14 self-referential `pg_mirror_outbox_v1` / `pg_mirror_outbox_parts_v1` -> **`exclude_self_referential_outbox`**.")
    lines.append("- **`paper` (20 untranslatable static)**: 17 formal production writes -> **`manual_pg_rewrite`** (9 F13 JSON mutation/extraction, 3 F10 `SUM(REAL)`, 2 A10 `INSERT ... SELECT` missing identity, 1 §10-4 `--` comment, 1 `last_insert_rowid()`, 1 F11 bare `?` division); 3 one-off historical `.sql` statements (`tools/repair_paper_3004_odd_lot_fee_20261007.sql`) -> **`one_off_tool`**.")
    lines.append("- **`market` (9 untranslatable static)**: 4 formal production writes -> **`manual_pg_rewrite`** (`finlab_canonical_materializer.py`, `finlab_v4_remote_backfill.py` ×2, `updateOrchestrator.ts`); 3 offline `tools_scripts` -> **`one_off_tool`**; 2 retired dead-column writes (`scripts/backfill.ts`, `worker/src/lib/localMaintenance.ts`) -> **`retire_dead_sql`**.")
    lines.append("- **`core` (3 untranslatable static)**: 2 formal production writes -> **`manual_pg_rewrite`** (`recommendation_service.py`, `localMaintenance.ts`); 1 retired dead-column write (`scripts/backfill.ts`) -> **`retire_dead_sql`**.")
    lines.append("- **`research` (0 untranslatable)** & **`execution` (0 untranslatable)**: 100% of extracted static statements translate directly (`ok`).")
    lines.append("")

    # Section 3: Translator additions
    lines.append("## 3. Safe Translator Additions Made in X-3 (Zero `learning` Regression)")
    lines.append("")
    lines.append("1. **Multi-domain schema catalog (`SUPPORTED_DOMAINS`, `load_domain_schema`, `default_domain_schema`)**: Loads `worker/domain-schemas/<domain>.sql` with fail-closed `s1_exclusions.json` enforcement for all 6 non-`learning` domains (CR r1 F1: missing or malformed file raises `FileNotFoundError`/`ValueError`; `core.stock_analysis_reports` excluded; `learning` retains Stage 1 optional behavior) and cross-domain isolation (`domain_schema_mismatch` when `schema.domain != target_schema`).")
    lines.append("2. **Strictly validated bound-parameter fixed-unit datetime modifiers**: `datetime('now', ?)`, `datetime(x, ?)`, `date('now', ?)`, `date(x, ?)`, `strftime(fmt, 'now', ?)` validate the bound string against `_INTERVAL_MODIFIER_RE` (`seconds|minutes|hours|days` only; rejects `month`/`year`/`localtime`/SQLi/overflow fail-closed) and bind integer seconds as `($N::bigint * interval '1 second')` with zero SQL string interpolation (`NULL` -> `NULL::bigint` -> `NULL`, matching SQLite). Literal modifiers remain byte-for-byte unchanged.")
    lines.append("3. **`INSTR(text, text)` -> `(STRPOS(a, b))::bigint`** and **`TRIM(text [, chars])` -> `BTRIM(a, ' ')` / `BTRIM(a, chars)`**: Strictly TEXT-only args, exact SQLite<->PG16 parity (1-arg `TRIM` strips ASCII space `0x20` only, never `\\t`/`\\n`).")
    lines.append("4. **Per-domain retention release receipt guard**: `_is_receipt_changes_case_guard` checks `f\"{self.target_schema}_retention_releases_v1\"` instead of hardcoding `learning_retention_releases_v1`.")
    lines.append("")

    # Section 4: Disposition totals
    disp_counts = Counter(
        o["disposition"]
        for dom in EXTENDED_DOMAINS
        for o in coverage_by_domain[dom]["overrides"]
    )
    lines.append("## 4. Sentence-by-Sentence Untranslatable Static SQL Dispositions")
    lines.append("")
    lines.append("Disposition totals across all 6 domains (extracted static `unsupported` statements; **0 `catchup_only`, 0 `row_image`**):")
    for disp, cnt in sorted(disp_counts.items()):
        label = "要人寫 PG 版 (`manual_pg_rewrite`)" if disp == "manual_pg_rewrite" else f"`{disp}`"
        lines.append(f"- {label}: **{cnt}**")
    lines.append("")

    for dom in EXTENDED_DOMAINS:
        ovs = coverage_by_domain[dom]["overrides"]
        lines.append(f"### `{dom}` ({len(ovs)} untranslatable static statements)")
        lines.append("")
        if not ovs:
            lines.append("None — 100% of extracted static DML statements translate cleanly (`ok`).")
            lines.append("")
            continue
        lines.append("| # | File | Function | Table | Runtimes | Verb | Reason | Conclusion | Rationale |")
        lines.append("|---:|---|---|---|---|---|---|---|---|")
        for idx, ov in enumerate(ovs, 1):
            rts = ", ".join(ov.get("runtimes") or []) or "unknown"
            conc = "**要人寫 PG 版 (`manual_pg_rewrite`)**" if ov["disposition"] == "manual_pg_rewrite" else f"**`{ov['disposition']}`**"
            lines.append(
                f"| {idx} | `{ov['file']}` | `{ov.get('function', '<module>')}` | `{ov['table']}` | `{rts}` | `{ov['verb']}` | "
                f"`{ov['reason']}` | {conc} | {ov['rationale']} |"
            )
        lines.append("")

    # Section 5: Unextracted dynamic / interpolated entries in X-2 r3 static_writers (with Function for Card #953!)
    unext_disp_counts = Counter(
        u["disposition"]
        for dom in EXTENDED_DOMAINS
        for u in coverage_by_domain[dom]["unextracted_dynamic_fragments"]
    )
    lines.append(f"## 5. Unextracted Dynamic / Interpolated Entries in X-2 r3 `static_writers` (Full {tot_inv}/{tot_inv} Reconciliation for Card #953)")
    lines.append("")
    lines.append(
        "Dynamically interpolated SQL templates (e.g. `IN (${placeholders})`, `f\"... {where} ...\"`, "
        "`\"INSERT ... VALUES \" + ...`) cannot be extracted as standalone pure static literals; they are "
        "marked **`not_measured`（沒量到）** with exact `File` and `Function` so Card `#953` can rewrite/verify "
        "each site directly without guessing line numbers."
    )
    lines.append("")
    lines.append("Unextracted entry totals across all 6 domains:")
    for disp, cnt in sorted(unext_disp_counts.items()):
        label = "沒量到 (`not_measured`)" if disp == "not_measured" else f"`{disp}`"
        lines.append(f"- {label}: **{cnt}**")
    lines.append("")
    for dom in EXTENDED_DOMAINS:
        unext = coverage_by_domain[dom]["unextracted_dynamic_fragments"]
        lines.append(f"### `{dom}` unextracted ({len(unext)})")
        lines.append("")
        if not unext:
            lines.append("None — 100% of X-2 r3 `static_writers` extracted as pure static literals.")
            lines.append("")
            continue
        lines.append("| # | File | Function | Table | Runtimes | Verb | Reason | Conclusion |")
        lines.append("|---:|---|---|---|---|---|---|---|")
        for idx, u in enumerate(unext, 1):
            rts = ", ".join(u.get("runtimes") or []) or "unknown"
            conc = "**沒量到 (`not_measured`)**" if u["disposition"] == "not_measured" else f"**`{u['disposition']}`**"
            lines.append(
                f"| {idx} | `{u['file']}` | `{u.get('function', '<module>')}` | `{u['table']}` | `{rts}` | `{u['verb']}` | "
                f"`{u['reason']}` | {conc} |"
            )
        lines.append("")

    lines.append("## 6. Golden Corpus Summary")
    lines.append("")
    lines.append(f"- **File**: `scripts/cloudsql/pg_mirror_6domain_golden_corpus.json` (`{corpus_doc['schema_version']}`)")
    lines.append(f"- **Total cases**: `{corpus_doc['case_count']}`")
    by_dom = Counter(c["domain"] for c in corpus_doc["cases"])
    by_status = Counter(c["expected_status"] for c in corpus_doc["cases"])
    by_cat = Counter(c["category"] for c in corpus_doc["cases"])
    lines.append(f"- **By status**: `ok={by_status['ok']}`, `unsupported={by_status['unsupported']}`")
    lines.append(
        "- **By domain**: " + ", ".join(f"`{d}={by_dom[d]}`" for d in EXTENDED_DOMAINS)
    )
    lines.append(
        "- **By category**: " + ", ".join(f"`{k}={v}`" for k, v in sorted(by_cat.items()))
    )
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build & check 6-domain PG mirror golden corpus and X-3 coverage report.")
    parser.add_argument("--out", type=Path, default=DEFAULT_6DOMAIN_CORPUS_PATH)
    parser.add_argument("--check", action="store_true", help="Fail if committed 6-domain golden corpus differs")
    parser.add_argument("--coverage-json", action="store_true", help="Print live 6-domain static coverage JSON")
    parser.add_argument("--write-report", type=Path, default=None, help="Write Markdown report to given path")
    args = parser.parse_args(argv)

    doc = build_6domain_corpus_document(REPO_ROOT)
    rendered = json.dumps(doc, indent=2, ensure_ascii=False) + "\n"

    if args.check:
        if not args.out.is_file():
            print(f"ERROR: missing 6-domain golden corpus {args.out}", file=sys.stderr)
            return 1
        existing = args.out.read_text(encoding="utf-8")
        if existing != rendered:
            print(f"ERROR: {args.out} is stale; regenerate via build_pg_mirror_6domain_corpus.py", file=sys.stderr)
            return 1
        print(f"OK: {args.out} matches fresh build ({doc['case_count']} cases across 6 domains)")
    else:
        args.out.write_text(rendered, encoding="utf-8")
        print(f"Wrote {args.out} ({doc['case_count']} cases across 6 domains)")

    if args.coverage_json or args.write_report is not None:
        cov = measure_all_6domain_static_coverage(REPO_ROOT)
        if args.coverage_json:
            print(json.dumps(cov, indent=2, ensure_ascii=False))
        if args.write_report is not None:
            md = render_6domain_translation_report(cov, doc)
            args.write_report.write_text(md, encoding="utf-8")
            print(f"Wrote {args.write_report}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
