#!/usr/bin/env python3
"""S1-1 (Card #785): Build language-independent JSON golden corpus & live S1-0 static coverage helper.

Outputs a deterministic, language-independent JSON golden corpus (`stockvision-pg-mirror-corpus-v1`)
containing ONLY stable golden cases (`schema_version`, `target_schema`, `case_count`, `cases`) so
future PRs that legitimately update S1-0 `learning_writer_inventory.json` never break S1-1 golden
corpus checks (CR r3 F4).

Live static coverage (`measure_static_coverage` / `collect_static_dml_statements`) reads S1-0
`scripts/cloudsql/learning_writer_inventory.json` (`static_writers` with `writes_learning_db == True`)
and is strictly fail-closed: missing file or schema mismatch ALWAYS raises (CR r3 F5; zero fallback
to ad-hoc directory scanning).
"""
from __future__ import annotations

import argparse
import ast
import json
import os
import re
import sqlite3
import sys
import warnings
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from pg_mirror.translate import (  # noqa: E402
    LearningSchemaCatalog,
    default_learning_schema,
    normalize_param,
    translate_dml,
)

CORPUS_SCHEMA_VERSION = "stockvision-pg-mirror-corpus-v1"
DEFAULT_OUT_PATH = Path(__file__).resolve().parent / "pg_mirror_golden_corpus.json"
DEFAULT_INVENTORY_PATH = Path(__file__).resolve().parent / "learning_writer_inventory.json"
DEFAULT_CAPTURED_TS_PATH = Path(__file__).resolve().parent / "pg_mirror_retention_ts_captured.json"
CAPTURE_TS_SCRIPT_PATH = Path(__file__).resolve().parent / "capture_retention_ts_sql.ts"

_VERB_PAT = re.compile(
    r"^\s*(?:WITH\b.*?)?(INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE | re.DOTALL,
)
# Comment-aware TS/JS string lexer: skips // line comments and /* ... */ block comments
# so apostrophes inside comments never swallow subsequent template literals.
_TS_STR_PAT = re.compile(
    r"//[^\n]*|/\*.*?\*/|`((?:\\.|[^`\\])*)`|'((?:\\.|[^'\\\n])*)'|\"((?:\\.|[^\"\\\n])*)\"",
    re.DOTALL,
)


def _encode_json_param(val: Any) -> Any:
    """Encode Python values into language-independent JSON-safe parameter representation."""
    if isinstance(val, float):
        if val != val:
            return {"__pg_mirror_type__": "nan"}
        if val == float("inf"):
            return {"__pg_mirror_type__": "infinity", "value": "Infinity"}
        if val == float("-inf"):
            return {"__pg_mirror_type__": "infinity", "value": "-Infinity"}
    if isinstance(val, (bytes, bytearray)):
        import base64

        return {"__pg_mirror_type__": "bytes", "base64": base64.b64encode(bytes(val)).decode("ascii")}
    return val


def _extract_python_static_sql(path: Path, tables: frozenset[str]) -> tuple[list[dict[str, Any]], int]:
    """Extract pure static SQL DML string constants from a Python file (excluding f-string fragments)."""
    txt = path.read_text(encoding="utf-8", errors="ignore")
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", SyntaxWarning)
            tree = ast.parse(txt)
    except SyntaxError:
        return [], 0

    joined_children: set[int] = set()
    dynamic_count = 0
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            for child in ast.walk(node):
                if child is not node:
                    joined_children.add(id(child))
            joined_preview = "".join(
                v.value for v in node.values if isinstance(v, ast.Constant) and isinstance(v.value, str)
            ).strip()
            vm = _VERB_PAT.search(joined_preview)
            if vm and vm.group(2).lower() in tables:
                verb = re.sub(r"\s+", " ", vm.group(1).upper())
                if not verb.startswith("UPDATE") or re.search(r"\bSET\b", joined_preview, re.IGNORECASE):
                    dynamic_count += 1

    static_rows: list[dict[str, Any]] = []
    for node in ast.walk(tree):
        if id(node) in joined_children:
            continue
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            s = node.value.strip()
            vm = _VERB_PAT.search(s)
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


def _extract_ts_static_sql(path: Path, tables: frozenset[str]) -> tuple[list[dict[str, Any]], int]:
    """Extract pure static SQL DML string literals from a TS/JS/MJS file (comment-aware)."""
    txt = path.read_text(encoding="utf-8", errors="ignore")
    static_rows: list[dict[str, Any]] = []
    dynamic_count = 0
    for m in _TS_STR_PAT.finditer(txt):
        raw = next((g for g in m.groups() if g is not None), None)
        if raw is None:
            # Matched // or /* */ comment
            continue
        s = raw.strip()
        vm = _VERB_PAT.search(s)
        if not vm:
            continue
        tbl = vm.group(2).lower()
        if tbl not in tables:
            continue
        verb = re.sub(r"\s+", " ", vm.group(1).upper())
        if verb.startswith("UPDATE") and not re.search(r"\bSET\b", s, re.IGNORECASE):
            continue
        if "${" in s:
            dynamic_count += 1
            continue
        line = txt.count("\n", 0, m.start()) + 1
        static_rows.append({"line": line, "verb": verb, "table": tbl, "sql": s})
    return static_rows, dynamic_count


def collect_static_dml_statements(
    repo_root: Path,
    schema: LearningSchemaCatalog,
    *,
    inventory_path: Path | None = None,
) -> tuple[str, list[dict[str, Any]], int, dict[str, Any]]:
    """Collect pure static DML statements strictly from S1-0 `learning_writer_inventory.json`.

    F3 / F5 fail-closed contract (zero fallback to ad-hoc directory scanning):
      - Resolves `inventory_path` if provided, otherwise `<repo_root>/scripts/cloudsql/learning_writer_inventory.json`.
      - If the file does not exist -> raises `FileNotFoundError`.
      - If the JSON lacks a non-empty `static_writers` list, has 0 entries with
        `writes_learning_db == True`, or lacks `dynamic_writers` -> raises `ValueError`.
      - If any referenced source file is missing -> raises `FileNotFoundError`.
    """
    tables = schema.table_names
    effective_inv = (
        inventory_path
        if inventory_path is not None
        else (repo_root / "scripts" / "cloudsql" / "learning_writer_inventory.json")
    )
    if not effective_inv.is_file():
        raise FileNotFoundError(
            f"s1_0_inventory_missing: {effective_inv} not found (fail-closed; no fallback)"
        )

    inv = json.loads(effective_inv.read_text(encoding="utf-8"))
    if not isinstance(inv, dict) or not isinstance(inv.get("static_writers"), list) or not inv["static_writers"]:
        raise ValueError(
            f"s1_0_inventory_invalid_schema: {effective_inv} must contain non-empty 'static_writers' list "
            "(fail-closed; no fallback)"
        )
    learning_static_entries = [
        row
        for row in inv["static_writers"]
        if isinstance(row, dict) and row.get("writes_learning_db") is True
    ]
    if not learning_static_entries:
        raise ValueError(
            f"s1_0_inventory_empty_learning_writers: {effective_inv} has 0 static_writers with writes_learning_db==True"
        )
    inv_dyn = inv.get("dynamic_writers")
    if not isinstance(inv_dyn, list):
        raise ValueError(
            f"s1_0_inventory_invalid_schema: {effective_inv} missing 'dynamic_writers' list"
        )

    learning_dyn_count = sum(
        1 for r in inv_dyn if isinstance(r, dict) and r.get("writes_learning_db") is True
    )
    inv_meta: dict[str, Any] = {
        "inventory_static_writer_count": len(learning_static_entries),
        "inventory_dynamic_writer_count": len(inv_dyn),
        "inventory_learning_dynamic_writer_count": learning_dyn_count,
    }

    target_files: list[Path] = []
    seen_rel: set[str] = set()
    missing_files: list[str] = []
    for row in learning_static_entries:
        rel = row.get("file")
        if not isinstance(rel, str) or not rel:
            raise ValueError(f"s1_0_inventory_invalid_entry: missing 'file' in static_writers entry {row!r}")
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
            f"s1_0_inventory_missing_source_files: {missing_files[:5]} (total={len(missing_files)})"
        )
    target_files.sort()
    source_mode = "s1_0_inventory"

    extracted_items: list[dict[str, Any]] = []
    extracted_by_file: dict[str, list[dict[str, Any]]] = {}
    dynamic_templates = 0
    for path in target_files:
        rel = path.relative_to(repo_root).as_posix()
        if path.suffix == ".py":
            rows, dyn = _extract_python_static_sql(path, tables)
        else:
            rows, dyn = _extract_ts_static_sql(path, tables)
        dynamic_templates += dyn
        for item in rows:
            rec = {"file": rel, **item}
            extracted_items.append(rec)
            extracted_by_file.setdefault(rel, []).append(rec)

    unextracted: list[dict[str, Any]] = []
    matched_count = 0
    for sw in learning_static_entries:
        rel = sw["file"]
        tbl = str(sw.get("table", "")).lower()
        ln = int(sw.get("line", 0))
        cands = extracted_by_file.get(rel, [])
        if any(c["table"] == tbl and abs(int(c["line"]) - ln) <= 6 for c in cands):
            matched_count += 1
        else:
            unextracted.append(
                {
                    "file": rel,
                    "line": ln,
                    "verb": sw.get("verb", ""),
                    "table": tbl,
                    "insert_shape": sw.get("insert_shape"),
                    "reason": "dynamic_interpolated_sql_template",
                }
            )
    unextracted.sort(key=lambda x: (x["file"], x["line"], x["table"]))
    inv_meta["inventory_extracted_count"] = matched_count
    inv_meta["inventory_unextracted_dynamic_count"] = len(unextracted)
    inv_meta["unextracted_dynamic_fragments"] = unextracted

    return source_mode, extracted_items, dynamic_templates, inv_meta


def measure_static_coverage(
    repo_root: Path,
    schema: LearningSchemaCatalog,
    *,
    inventory_path: Path | None = None,
) -> dict[str, Any]:
    """Measure live static translatability strictly over S1-0 inventory (fail-closed)."""
    source_mode, extracted_items, dynamic_templates, inv_meta = collect_static_dml_statements(
        repo_root,
        schema,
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
            schema=schema,
        )
        if res.status == "ok":
            translatable += 1
        else:
            reason = res.reason or "unsupported"
            disposition = (
                "known_dirty_catchup_keyrange"
                if reason in (
                    "function_not_whitelisted",
                    "forbidden_identifier",
                    "missing_d1_prev_changes",
                    "sum_non_bigint_unsupported",
                    "json_extract_table_column_unsupported",
                    "unsupported_type_coercion",
                )
                else "dynamic_fragment_excluded"
            )
            overrides.append(
                {
                    "file": item["file"],
                    "line": item["line"],
                    "verb": item["verb"],
                    "table": item["table"],
                    "reason": reason,
                    "disposition": disposition,
                }
            )

    overrides.sort(key=lambda x: (x["file"], x["line"], x["table"]))
    rate = round(translatable / total_static, 4) if total_static > 0 else 0.0
    out: dict[str, Any] = {
        "source": source_mode,
        "total_static_statements": total_static,
        "translatable_count": translatable,
        "unsupported_count": len(overrides),
        "translatable_rate": rate,
        "dynamic_template_count": dynamic_templates,
        "overrides": overrides,
    }
    out.update(inv_meta)
    return out


def _sqlite_param(val: Any) -> Any:
    """Decode tagged JSON param for local SQLite execution (mirrors D1 JS->SQLite binding)."""
    decoded = normalize_param(val, None)
    if isinstance(decoded, float) and (decoded == float("inf") or decoded == float("-inf")):
        return decoded
    return decoded


def _compute_expected_sqlite_rows(
    learning_sql: str,
    setup_sqlite_sql: list[dict[str, Any]],
    input_sql: str,
    input_params: list[Any],
    d1_meta: dict[str, Any] | None,
    verify_table: str,
    verify_order_by: list[str],
    clock_columns: list[str],
) -> list[dict[str, Any]]:
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    try:
        con.executescript(learning_sql)
        for st in setup_sqlite_sql:
            con.execute(st["sql"], [_sqlite_param(p) for p in st.get("params", [])])
        # If case tests A10 single-row identity injection with explicit last_row_id > 1,
        # pre-advance sqlite_sequence so SQLite assigns the exact same last_row_id!
        if d1_meta and isinstance(d1_meta.get("last_row_id"), int) and d1_meta["last_row_id"] > 1:
            seq_val = d1_meta["last_row_id"] - 1
            con.execute(
                "INSERT OR REPLACE INTO sqlite_sequence (name, seq) VALUES (?, ?)",
                (verify_table, seq_val),
            )
        con.execute(input_sql, [_sqlite_param(p) for p in input_params])
        order_clause = f" ORDER BY {', '.join(verify_order_by)}" if verify_order_by else ""
        rows = con.execute(f"SELECT * FROM {verify_table}{order_clause}").fetchall()
        clock_set = set(clock_columns)
        out: list[dict[str, Any]] = []
        for r in rows:
            d = {}
            for k in r.keys():
                v = r[k]
                if k in clock_set and v is not None:
                    d[k] = "<UTC_CLOCK>"
                else:
                    d[k] = _encode_json_param(v)
            out.append(d)
        return out
    finally:
        con.close()


def _build_single_case(
    *,
    case_id: str,
    category: str,
    description: str,
    input_sql: str,
    input_params: list[Any],
    schema: LearningSchemaCatalog,
    learning_sql: str | None = None,
    d1_meta: dict[str, Any] | None = None,
    setup_sqlite_sql: list[dict[str, Any]] | None = None,
    verify_table: str | None = None,
    verify_order_by: list[str] | None = None,
    clock_columns: list[str] | None = None,
    expected_status: str = "ok",
    expected_reason: str | None = None,
) -> dict[str, Any]:
    res = translate_dml(input_sql, input_params, d1_meta=d1_meta, schema=schema)
    if res.status != expected_status:
        raise AssertionError(
            f"Corpus case {case_id!r} expected status={expected_status!r}, got {res.status!r} (reason={res.reason!r})"
        )
    if expected_reason is not None and res.reason != expected_reason:
        raise AssertionError(
            f"Corpus case {case_id!r} expected reason={expected_reason!r}, got {res.reason!r}"
        )

    expected_pg_statements = [
        {"sql": s.sql, "params": [_encode_json_param(p) for p in s.params]}
        for s in res.statements
    ]
    expected_rows: list[dict[str, Any]] | None = None
    if res.status == "ok" and verify_table:
        sql_ddl = learning_sql or (REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8")
        expected_rows = _compute_expected_sqlite_rows(
            learning_sql=sql_ddl,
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
        "category": category,
        "description": description,
        "setup_sqlite_sql": setup_sqlite_sql or [],
        "input_sql": input_sql,
        "input_params": [_encode_json_param(p) for p in input_params],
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


def _load_captured_retention_ts_sql(repo_root: Path = REPO_ROOT) -> dict[str, Any]:
    """Load verbatim TypeScript-generated retention & companion SQL (captured by
    `capture_retention_ts_sql.ts`, verified byte-for-byte in CI by `tools/pg_mirror_retention_corpus.test.ts`)."""
    path = repo_root / "scripts" / "cloudsql" / "pg_mirror_retention_ts_captured.json"
    if not path.is_file():
        raise FileNotFoundError(
            f"missing_captured_ts_retention_sql: {path} (run capture_retention_ts_sql.ts)"
        )
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("schema_version") != "stockvision-pg-mirror-retention-ts-captured-v1":
        raise ValueError(f"unexpected_captured_ts_schema_version: {data.get('schema_version')!r}")
    return data


def _make_retention_case_for_table(
    *,
    table: str,
    date_col: str,
    captured_sql: str,
    cutoff_date: str,
    row_to_delete: dict[str, Any],
    row_to_keep: dict[str, Any],
    schema: LearningSchemaCatalog,
    learning_sql: str,
    extra_setup: list[dict[str, Any]] | None = None,
    tamper_expected: dict[str, Any] | None = None,
    case_id_override: str | None = None,
    description_override: str | None = None,
) -> dict[str, Any]:
    """Seed two rows in SQLite, snapshot Row 1 (+optional Row 2) into rowsJson, and feed
    the verbatim TS-captured `buildExactRetentionDelete` SQL into the corpus case."""
    tschema = schema.tables[table]
    setup_stmts: list[dict[str, Any]] = list(extra_setup or [])

    def _ins(row_dict: dict[str, Any]) -> dict[str, Any]:
        cols = list(row_dict.keys())
        placeholders = ", ".join("?" for _ in cols)
        return {
            "sql": f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({placeholders})",
            "params": [row_dict[c] for c in cols],
        }

    setup_stmts.append(_ins(row_to_delete))
    setup_stmts.append(_ins(row_to_keep))

    # Execute setup in memory to read back exact full row column set (including DDL defaults)
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    try:
        con.executescript(learning_sql)
        for st in setup_stmts:
            con.execute(st["sql"], [_sqlite_param(p) for p in st["params"]])
        snap_rows = con.execute(f"SELECT rowid AS __cursor_key, * FROM {table} ORDER BY rowid").fetchall()
        first = dict(snap_rows[0])
        second = dict(snap_rows[1])
    finally:
        con.close()

    # Build rowsJson exactly as buildExactRetentionDelete / buildBoundedRetentionSelect do
    col_names = sorted(k for k in first.keys() if k not in ("__cursor_key", "__archive_date"))
    row_payload_1 = {"__cursor_key": first["__cursor_key"], "__archive_date": str(first[date_col])[:10]}
    for c in col_names:
        row_payload_1[c] = first[c]

    expected_batch = [row_payload_1]
    if tamper_expected is not None:
        row_payload_2 = {"__cursor_key": second["__cursor_key"], "__archive_date": str(second[date_col])[:10]}
        for c in col_names:
            row_payload_2[c] = second[c]
        row_payload_2.update(tamper_expected)
        expected_batch.append(row_payload_2)

    rows_json = json.dumps(expected_batch, separators=(",", ":"))
    return _build_single_case(
        case_id=case_id_override or f"retention_exact_delete_{table}",
        category="retention_exact_delete",
        description=description_override
        or f"F1: verbatim TS buildExactRetentionDelete PK-based PG translation + count guard for {table} (date={date_col})",
        setup_sqlite_sql=setup_stmts,
        input_sql=captured_sql,
        input_params=[rows_json, cutoff_date],
        verify_table=table,
        verify_order_by=list(tschema.pk_columns),
        schema=schema,
        learning_sql=learning_sql,
    )


def build_golden_cases(schema: LearningSchemaCatalog, learning_sql: str) -> list[dict[str, Any]]:
    """Construct the full language-independent golden corpus covering A3, A8, A9, A10, and §10-4."""
    cases: list[dict[str, Any]] = []

    def _build_case(**kwargs: Any) -> dict[str, Any]:
        kwargs.setdefault("learning_sql", learning_sql)
        return _build_single_case(**kwargs)

    # ------------------------------------------------------------------
    # A3: INSERT OR IGNORE & INSERT OR REPLACE / REPLACE INTO
    # ------------------------------------------------------------------
    cases.append(
        _build_case(
            case_id="a3_or_ignore_conflict_noop",
            category="a3_or_ignore",
            description="INSERT OR IGNORE on existing PK preserves original row unchanged",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO active8_oof_date_eligibility "
                        "(cohort_id, prediction_date, evidence_scope, eligibility_status, reason_code, "
                        "evidence_schema_version, assessed_knowledge_cutoff, assessed_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "c1", "2026-12-19", "active8_oof", "legal", "original",
                        "v1", "2026-12-19", "2026-12-19 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "INSERT OR IGNORE INTO active8_oof_date_eligibility "
                "(cohort_id, prediction_date, evidence_scope, eligibility_status, reason_code, "
                "evidence_schema_version, assessed_knowledge_cutoff, assessed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                "c1", "2026-12-19", "active8_oof", "illegal", "ignored_update",
                "v2", "2026-12-20", "2026-12-20 00:00:00",
            ],
            verify_table="active8_oof_date_eligibility",
            verify_order_by=["cohort_id", "prediction_date", "evidence_scope"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a3_or_ignore_fresh_insert",
            category="a3_or_ignore",
            description="INSERT OR IGNORE inserts when no constraint collides",
            input_sql=(
                "INSERT OR IGNORE INTO active8_oof_date_eligibility "
                "(cohort_id, prediction_date, evidence_scope, eligibility_status, reason_code, "
                "evidence_schema_version, assessed_knowledge_cutoff, assessed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                "c2", "2026-12-20", "snapshot", "pending", "fresh",
                "v1", "2026-12-20", "2026-12-20 01:00:00",
            ],
            verify_table="active8_oof_date_eligibility",
            verify_order_by=["cohort_id", "prediction_date", "evidence_scope"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a3_or_replace_pk_resets_omitted_defaults",
            category="a3_or_replace",
            description="INSERT OR REPLACE colliding on PK resets omitted columns (status='ready', row_count=0, metadata_json=NULL, r2_key=NULL) to DDL defaults",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO dataset_snapshots "
                        "(snapshot_id, kind, business_date, market_segment, schema_version, row_count, checksum, "
                        "primary_store, access_tier, gcs_uri, r2_key, producer_run_id, status, metadata_json, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "snap-1", "predictions", "2026-12-19", "tw", "v1", 100, "chk-old",
                        "r2", "archive", "gs://old", "r2/old-key", "run-old", "expired",
                        '{"old":1}', "2026-12-19 00:00:00", "2026-12-19 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "INSERT OR REPLACE INTO dataset_snapshots "
                "(snapshot_id, kind, business_date, schema_version, checksum, "
                "primary_store, access_tier, producer_run_id, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                "snap-1", "predictions", "2026-12-20", "v2", "chk-new",
                "d1", "serving", "run-new", "2026-12-20 00:00:00", "2026-12-20 00:00:00",
            ],
            verify_table="dataset_snapshots",
            verify_order_by=["snapshot_id"],
            schema=schema,
        )
    )

    hex64_a = "a" * 64
    hex64_b = "b" * 64
    hex64_c = "c" * 64
    cases.append(
        _build_case(
            case_id="a3_or_replace_multi_unique_two_distinct_rows",
            category="a3_or_replace",
            description="A3 critical: INSERT OR REPLACE colliding on PK with Row 1 AND on secondary UNIQUE with Row 2 deletes BOTH rows and resets omitted defaults",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO expected_return_candidate_forward_evaluations "
                        "(evaluation_id, candidate_artifact_id, candidate_artifact_checksum, model_name, model_version, "
                        "model_fingerprint, cohort_id, source_run_date, extension_manifest_checksum, prediction_date, "
                        "label_known_date, sample_count, prediction_corr, quality_decision, evidence_json, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "ev-1", "art-A", hex64_a, "l4_alpha_ev", "v1", hex64_a, "coh-1",
                        "2026-12-10", hex64_a, "2026-12-18", "2026-12-25", 10, 0.25, "PASS",
                        '{"row":1}', "2026-12-18 00:00:00", "2026-12-18 00:00:00",
                    ],
                },
                {
                    "sql": (
                        "INSERT INTO expected_return_candidate_forward_evaluations "
                        "(evaluation_id, candidate_artifact_id, candidate_artifact_checksum, model_name, model_version, "
                        "model_fingerprint, cohort_id, source_run_date, extension_manifest_checksum, prediction_date, "
                        "label_known_date, sample_count, prediction_corr, quality_decision, evidence_json, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "ev-2", "art-B", hex64_b, "l4_alpha_ev", "v1", hex64_b, "coh-1",
                        "2026-12-10", hex64_b, "2026-12-19", "2026-12-26", 20, 0.15, "DEGRADED",
                        '{"row":2}', "2026-12-19 00:00:00", "2026-12-19 00:00:00",
                    ],
                },
                {
                    "sql": (
                        "INSERT INTO expected_return_candidate_forward_evaluations "
                        "(evaluation_id, candidate_artifact_id, candidate_artifact_checksum, model_name, model_version, "
                        "model_fingerprint, cohort_id, source_run_date, extension_manifest_checksum, prediction_date, "
                        "label_known_date, sample_count, prediction_corr, quality_decision, evidence_json, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "ev-keep", "art-C", hex64_c, "l4_alpha_ev", "v1", hex64_c, "coh-1",
                        "2026-12-10", hex64_c, "2026-12-20", "2026-12-27", 5, 0.30, "PASS",
                        '{"row":3}', "2026-12-20 00:00:00", "2026-12-20 00:00:00",
                    ],
                },
            ],
            input_sql=(
                "INSERT OR REPLACE INTO expected_return_candidate_forward_evaluations "
                "(evaluation_id, candidate_artifact_id, candidate_artifact_checksum, model_name, model_version, "
                "model_fingerprint, cohort_id, source_run_date, extension_manifest_checksum, prediction_date, "
                "label_known_date, sample_count, quality_decision, evidence_json, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                "ev-1",       # collides with Row 1 PK
                "art-B",      # collides with Row 2 UNIQUE(candidate_artifact_id, model_fingerprint, prediction_date)
                hex64_b,
                "allocator_ev_fusion",
                "v2",
                hex64_b,
                "coh-2",
                "2026-12-11",
                hex64_b,
                "2026-12-19",
                "2026-12-28",
                99,
                "INSUFFICIENT",
                '{"replaced":true}',
                "2026-12-20 02:00:00",
                "2026-12-20 02:00:00",
            ],
            verify_table="expected_return_candidate_forward_evaluations",
            verify_order_by=["evaluation_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a3_or_replace_multi_row_self_collision",
            category="a3_or_replace",
            description="Multi-row INSERT OR REPLACE where Row 2 collides with Row 1 in same statement",
            input_sql=(
                "INSERT OR REPLACE INTO data_domain_cutover_probe_canary "
                "(probe_id, domain, payload, updated_at) "
                "VALUES (?, ?, ?, ?), (?, ?, ?, ?)"
            ),
            input_params=[
                "p-1", "learning", "first", "2026-12-20 00:00:00",
                "p-1", "learning", "second", "2026-12-20 00:01:00",
            ],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a3_replace_into_shorthand",
            category="a3_or_replace",
            description="REPLACE INTO shorthand translates identically to INSERT OR REPLACE",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO data_domain_cutover_probe_canary "
                        "(probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)"
                    ),
                    "params": ["p-rep", "learning", "old", "2026-12-19 00:00:00"],
                }
            ],
            input_sql=(
                "REPLACE INTO data_domain_cutover_probe_canary "
                "(probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)"
            ),
            input_params=["p-rep", "learning", "replaced", "2026-12-20 00:00:00"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a3_or_replace_null_in_unique_no_false_delete",
            category="a3_or_replace",
            description="A3: INSERT OR REPLACE with NULL in a nullable UNIQUE column does NOT falsely delete existing rows that also have NULL",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO strategy_reward_ledger "
                        "(reward_id, strategy_id, strategy_version, strategy_status, alpha_bucket, "
                        "horizon_days, samples, market_segment, regime, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": ["rw-1", "st-1", "v1", "active", "b1", 5, 10, None, None, "2026-12-19 00:00:00"],
                }
            ],
            input_sql=(
                "INSERT OR REPLACE INTO strategy_reward_ledger "
                "(reward_id, strategy_id, strategy_version, strategy_status, alpha_bucket, "
                "horizon_days, samples, market_segment, regime, updated_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=["rw-2", "st-1", "v1", "active", "b1", 5, 20, None, None, "2026-12-20 00:00:00"],
            verify_table="strategy_reward_ledger",
            verify_order_by=["reward_id"],
            schema=schema,
            learning_sql=learning_sql,
        )
    )

    cases.append(
        _build_case(
            case_id="a3_or_replace_partial_unique_unsupported",
            category="a3_or_replace",
            description="INSERT OR REPLACE on table with partial UNIQUE index fails closed as unsupported",
            input_sql=(
                "INSERT OR REPLACE INTO ga_optimizer_shadow_candidates_v1 "
                "(shadow_id, candidate_registry_id, ga_candidate_id, status, candidate_config_json, "
                "candidate_config_checksum, baseline_config_json, baseline_config_checksum, evaluator_version, "
                "enrolled_business_date, source_run_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                "s1", "reg1", "g1", "ACTIVE", "{}", f"sha256:{hex64_a}", "{}", f"sha256:{hex64_b}",
                "v1", "2026-12-20", "r1",
            ],
            expected_status="unsupported",
            expected_reason="or_replace_partial_unique_unsupported",
            schema=schema,
        )
    )

    # ------------------------------------------------------------------
    # A8: Types, Affinity, Bool, NaN, Tagged Bigint/Infinity, Scalar MAX/MIN/IFNULL/ROUND
    # ------------------------------------------------------------------
    cases.append(
        _build_case(
            case_id="a8_bool_nan_and_affinity_coercion",
            category="a8_types",
            description="A8: bool->1/0, NaN->NULL, integral float->BIGINT, numeric string->BIGINT/REAL (F11: TEXT takes str only)",
            input_sql=(
                "INSERT INTO model_accuracy "
                "(id, stock_id, model_name, period, total_count, correct_count, accuracy, avg_price_error, last_updated) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                101,
                "2330",         # string -> BIGINT 2330
                "12345",        # F11: TEXT column strictly takes str
                "2026-12",
                10.0,           # integral float -> BIGINT 10
                True,           # bool True -> BIGINT 1
                "0.75",         # numeric string -> DOUBLE PRECISION 0.75
                {"__pg_mirror_type__": "nan"},  # NaN -> NULL
                "2026-12-20 00:00:00",
            ],
            verify_table="model_accuracy",
            verify_order_by=["id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a8_tagged_bigint_and_bool_false",
            category="a8_types",
            description="A8: tagged 64-bit bigint > 2^53 and bool False->0",
            input_sql=(
                "INSERT INTO model_accuracy "
                "(id, stock_id, model_name, period, total_count, correct_count, accuracy, avg_price_error, last_updated) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                {"__pg_mirror_type__": "bigint", "value": "9007199254740993"},
                2330,
                "lgbm",
                "2026-12",
                5,
                False,
                0.0,
                0.125,
                "2026-12-20 00:00:00",
            ],
            verify_table="model_accuracy",
            verify_order_by=["id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a8_ifnull_scalar_max_min_cast",
            category="a8_types",
            description="A8: IFNULL->COALESCE, scalar MAX/MIN->GREATEST/LEAST, CAST(... AS REAL) (F7: ROUND removed)",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO model_accuracy "
                        "(id, stock_id, model_name, period, total_count, correct_count, accuracy, avg_price_error, last_updated) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [201, 2330, "catboost", "2026-12", 10, 7, 0.7, None, "2026-12-20 00:00:00"],
                }
            ],
            input_sql=(
                "UPDATE model_accuracy "
                "SET accuracy = MIN(1.0, MAX(0.0, CAST(correct_count AS REAL) / IFNULL(total_count, 1) * ?)), "
                "avg_price_error = IFNULL(avg_price_error, ?) "
                "WHERE id = ?"
            ),
            input_params=[1.1111, 0.05, 201],
            verify_table="model_accuracy",
            verify_order_by=["id"],
            schema=schema,
        )
    )

    # F8: BIGINT column * float_param must infer DOUBLE PRECISION for `?` (not BIGINT -> 0)
    cases.append(
        _build_case(
            case_id="f8_mul_bigint_by_float_param_parity",
            category="a8_types",
            description="F8: BIGINT col * ? with float 0.25 binds $n::double precision so SQLite and PG16 both yield 2.5",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO persona_opinions "
                        "(date, symbol, trust_signal, trust_strength, trust_is_window_dress, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)"
                    ),
                    "params": ["2026-12-20", "2330", "bull", 0.0, 10, "2026-12-20 00:00:00"],
                }
            ],
            input_sql=(
                "UPDATE persona_opinions "
                "SET trust_strength = trust_is_window_dress * ? "
                "WHERE date = ? AND symbol = ?"
            ),
            input_params=[0.25, "2026-12-20", "2330"],
            verify_table="persona_opinions",
            verify_order_by=["date", "symbol"],
            schema=schema,
        )
    )

    # F10: SUM(CASE ... 1 ELSE 0) integer summation remains supported with exact PG16 parity
    cases.append(
        _build_case(
            case_id="f10_sum_bigint_case_parity",
            category="a8_types",
            description="F10: SUM(CASE WHEN ... THEN 1 ELSE 0 END) (BIGINT arg) stays ok with exact SQLite/PG16 parity",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO predictions "
                        "(id, stock_id, model_name, prediction_date, direction_correct, generated_at, created_at) VALUES "
                        "(?, ?, ?, ?, ?, ?, ?), (?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        501, 2330, "lgbm", "2026-05-01", 1, "2026-05-01 00:00:00", "2026-05-01 00:00:00",
                        502, 2330, "lgbm", "2026-05-02", 0, "2026-05-02 00:00:00", "2026-05-02 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, d_correct, archived_rows) "
                "SELECT p.stock_id, p.model_name, "
                "SUM(CASE WHEN p.direction_correct IN (0, 1) THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN p.direction_correct IN (0, 1) THEN p.direction_correct ELSE 0 END), "
                "COUNT(*) "
                "FROM predictions p GROUP BY p.stock_id, p.model_name"
            ),
            input_params=[],
            verify_table="prediction_cold_stats_v1",
            verify_order_by=["stock_id", "model_name"],
            clock_columns=["updated_at"],
            schema=schema,
        )
    )

    # F9: ORDER BY nullable column ASC LIMIT 1 (NULLS FIRST) & DESC LIMIT 1 (NULLS LAST)
    cases.append(
        _build_case(
            case_id="f9_order_by_nullable_asc_limit_1",
            category="a8_types",
            description="F9: ORDER BY nullable col ASC emits NULLS FIRST so SQLite and PG16 both pick the NULL row",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO persona_opinions "
                        "(date, symbol, trust_signal, trust_strength, created_at) VALUES "
                        "(?, ?, ?, ?, ?), (?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "2026-12-20", "2330", "a_nonnull", 0.1, "2026-12-20 00:00:00",
                        "2026-12-20", "2317", "b_null", None, "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) "
                "SELECT 'ord-asc', 'learning', trust_signal, created_at "
                "FROM persona_opinions ORDER BY trust_strength ASC LIMIT 1"
            ),
            input_params=[],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="f9_order_by_nullable_desc_limit_1",
            category="a8_types",
            description="F9: ORDER BY nullable col DESC emits NULLS LAST so SQLite and PG16 both pick the max non-NULL row",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO persona_opinions "
                        "(date, symbol, trust_signal, trust_strength, created_at) VALUES "
                        "(?, ?, ?, ?, ?), (?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "2026-12-20", "2330", "a_nonnull", 0.9, "2026-12-20 00:00:00",
                        "2026-12-20", "2317", "b_null", None, "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) "
                "SELECT 'ord-desc', 'learning', trust_signal, created_at "
                "FROM persona_opinions ORDER BY trust_strength DESC LIMIT 1"
            ),
            input_params=[],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    # F9: Boolean expression written into TEXT column converts to '1'/'0'/NULL (never PG 'true'/'false')
    cases.append(
        _build_case(
            case_id="f9_boolean_expr_to_text_parity",
            category="a8_types",
            description="F9: Boolean expressions written to nullable TEXT columns yield '1'/'0'/NULL matching SQLite (not PG 'true'/'false')",
            input_sql=(
                "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_reason, created_at) VALUES "
                "(?, ?, ?, (1=1), ?), (?, ?, ?, (1=2), ?), (?, ?, ?, (NULL=1), ?)"
            ),
            input_params=[
                "2026-12-20", "b-true", "bull", "2026-12-20 00:00:00",
                "2026-12-20", "b-false", "bull", "2026-12-20 00:00:00",
                "2026-12-20", "b-null", "bull", "2026-12-20 00:00:00",
            ],
            verify_table="persona_opinions",
            verify_order_by=["date", "symbol"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a8_infinity_and_negative_infinity",
            category="a8_types",
            description="A8: tagged +Infinity and -Infinity on DOUBLE PRECISION columns match SQLite REAL storage",
            input_sql=(
                "INSERT INTO model_accuracy "
                "(id, stock_id, model_name, period, total_count, correct_count, accuracy, avg_win_pct, avg_loss_pct, last_updated) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                301, 2330, "inf_test", "2026-12", 1, 1, 1.0,
                {"__pg_mirror_type__": "infinity", "value": "Infinity"},
                {"__pg_mirror_type__": "infinity", "value": "-Infinity"},
                "2026-12-20 00:00:00",
            ],
            verify_table="model_accuracy",
            verify_order_by=["id"],
            schema=schema,
            learning_sql=learning_sql,
        )
    )

    cases.append(
        _build_case(
            case_id="a8_numbered_positional_params",
            category="a8_types",
            description="A8: SQLite ?NNN numbered positional parameter reuse",
            input_sql=(
                "INSERT INTO data_domain_cutover_probe_canary "
                "(probe_id, domain, payload, updated_at) "
                "VALUES (?1, ?2, ?1, ?3)"
            ),
            input_params=["same-id", "learning", "2026-12-20 00:00:00"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    # ------------------------------------------------------------------
    # A9: UTC Clock Functions & Cross-Day / Post-Holiday Boundaries
    # ------------------------------------------------------------------
    cases.append(
        _build_case(
            case_id="a9_clock_now_and_strftime_utc",
            category="a9_clock_tz",
            description="A9: datetime('now'), CURRENT_TIMESTAMP, strftime('%Y-%m-%dT%H:%M:%fZ','now') produce UTC TEXT matching SQLite within <=2s",
            input_sql=(
                "INSERT INTO data_domain_cutover_probe_canary "
                "(probe_id, domain, payload, updated_at) "
                "VALUES (?, ?, datetime('now'), STRFTIME('%Y-%m-%dT%H:%M:%fZ', 'now'))"
            ),
            input_params=["clock-1", "learning"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            clock_columns=["payload", "updated_at"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a9_clock_modifier_offset",
            category="a9_clock_tz",
            description="A9: datetime('now', '+400 days') and datetime('now', '-30 minutes')",
            input_sql=(
                "INSERT INTO data_domain_cutover_probe_canary "
                "(probe_id, domain, payload, updated_at) "
                "VALUES (?, ?, datetime('now', '+400 days'), datetime('now', '-30 minutes'))"
            ),
            input_params=["clock-mod", "learning"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            clock_columns=["payload", "updated_at"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a9_cross_day_tw_utc_and_post_holiday_exact",
            category="a9_clock_tz",
            description="A9: deterministic cross-day TW 23:59/00:01 (+08:00), UTC year rollover, and post-holiday first trading day (2027-01-04) via date()/datetime()",
            input_sql=(
                "INSERT INTO data_domain_cutover_probe_canary "
                "(probe_id, domain, payload, updated_at) VALUES "
                "(?, ?, date(?), datetime(?, '+1 second')), "
                "(?, ?, date(?), datetime(?, '+1 second')), "
                "(?, ?, date(?), datetime(?)), "
                "(?, ?, date(?), datetime(?))"
            ),
            input_params=[
                "tw-2359", "learning", "2026-12-20T23:59:59+08:00", "2026-12-20T23:59:59+08:00",
                "tw-0001", "learning", "2026-12-21T00:01:00+08:00", "2026-12-21T00:01:00+08:00",
                "utc-nye", "learning", "2026-12-31T23:59:59Z", "2027-01-01T00:00:01Z",
                "post-hol", "learning", "2027-01-04T08:30:00+08:00", "2027-01-04T08:30:00+08:00",
            ],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    # ------------------------------------------------------------------
    # A10: Identity / Rowid-Alias PK Injection
    # ------------------------------------------------------------------
    cases.append(
        _build_case(
            case_id="a10_single_row_rowid_alias_inject",
            category="a10_identity",
            description="A10: single-row INSERT omitting INTEGER PRIMARY KEY injects d1_meta.last_row_id",
            input_sql=(
                "INSERT INTO config_lifecycle_events "
                "(event_date, event_type, challenger_source, detail, created_at) "
                "VALUES (?, ?, ?, ?, ?)"
            ),
            input_params=["2026-12-20", "promote", "ga_v1", '{"ok":true}', "2026-12-20 00:00:00"],
            d1_meta={"changes": 1, "last_row_id": 777},
            verify_table="config_lifecycle_events",
            verify_order_by=["id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a10_single_row_explicit_id_not_overwritten",
            category="a10_identity",
            description="A10: single-row INSERT with explicit id preserves explicit id without injection",
            input_sql=(
                "INSERT INTO config_lifecycle_events "
                "(id, event_date, event_type, challenger_source, detail, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)"
            ),
            input_params=[888, "2026-12-20", "rollback", "admin", "{}", "2026-12-20 00:00:00"],
            d1_meta={"changes": 1, "last_row_id": 888},
            verify_table="config_lifecycle_events",
            verify_order_by=["id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a10_multi_row_missing_identity_unsupported",
            category="a10_identity",
            description="A10: multi-row VALUES omitting rowid-alias PK returns unsupported (table_dirty)",
            input_sql=(
                "INSERT INTO config_lifecycle_events "
                "(event_date, event_type, challenger_source, detail, created_at) "
                "VALUES (?, ?, ?, ?, ?), (?, ?, ?, ?, ?)"
            ),
            input_params=[
                "2026-12-20", "e1", "s1", "{}", "2026-12-20 00:00:00",
                "2026-12-20", "e2", "s2", "{}", "2026-12-20 00:01:00",
            ],
            d1_meta={"changes": 2, "last_row_id": 10},
            expected_status="unsupported",
            expected_reason="multi_row_insert_missing_identity",
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a10_insert_select_missing_identity_unsupported",
            category="a10_identity",
            description="A10: INSERT ... SELECT omitting rowid-alias PK returns unsupported",
            input_sql=(
                "INSERT INTO config_lifecycle_events "
                "(event_date, event_type, challenger_source, detail, created_at) "
                "SELECT ?, ?, ?, ?, ?"
            ),
            input_params=["2026-12-20", "e1", "s1", "{}", "2026-12-20 00:00:00"],
            d1_meta={"changes": 1, "last_row_id": 10},
            expected_status="unsupported",
            expected_reason="insert_select_missing_identity",
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a10_single_row_missing_d1_meta_unsupported",
            category="a10_identity",
            description="A10: single-row INSERT omitting rowid-alias PK without d1_meta.last_row_id returns unsupported",
            input_sql=(
                "INSERT INTO config_lifecycle_events "
                "(event_date, event_type, challenger_source, detail, created_at) "
                "VALUES (?, ?, ?, ?, ?)"
            ),
            input_params=["2026-12-20", "e1", "s1", "{}", "2026-12-20 00:00:00"],
            d1_meta=None,
            expected_status="unsupported",
            expected_reason="missing_d1_last_row_id",
            schema=schema,
        )
    )

    # ------------------------------------------------------------------
    # ON CONFLICT DO UPDATE, INSERT ... SELECT, JSON helpers, LIKE/GLOB
    # ------------------------------------------------------------------
    cases.append(
        _build_case(
            case_id="upsert_on_conflict_do_update_complex",
            category="upsert_on_conflict",
            description="INSERT ... SELECT with EXISTS + ON CONFLICT DO UPDATE using CASE, MAX, COALESCE, EXCLUDED, arithmetic, and WHERE",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO allocator_ev_daily_lifecycle "
                        "(business_date, state, native_lineage_rows, snapshot_run_id, snapshot_rows, replay_rows, "
                        "upstream_run_id, attempt_count, created_at, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "2026-12-20", "lineage_ready", 50, "snap-1", 20, 0,
                        "up-1", 1, "2026-12-20 00:00:00", "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "INSERT INTO allocator_ev_daily_lifecycle "
                "(business_date, state, native_lineage_rows, snapshot_run_id, snapshot_rows, replay_rows, "
                "upstream_run_id, attempt_count, created_at, updated_at) "
                "SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ? "
                "WHERE ? IS NULL OR EXISTS ("
                "  SELECT 1 FROM allocator_ev_daily_lifecycle cur "
                "  WHERE cur.business_date = ? AND cur.upstream_run_id = ?"
                ") "
                "ON CONFLICT(business_date) DO UPDATE SET "
                "state = CASE WHEN allocator_ev_daily_lifecycle.state = 'replay_complete' "
                "  THEN allocator_ev_daily_lifecycle.state ELSE excluded.state END, "
                "native_lineage_rows = MAX(allocator_ev_daily_lifecycle.native_lineage_rows, excluded.native_lineage_rows), "
                "snapshot_run_id = COALESCE(excluded.snapshot_run_id, allocator_ev_daily_lifecycle.snapshot_run_id), "
                "attempt_count = allocator_ev_daily_lifecycle.attempt_count + excluded.attempt_count, "
                "updated_at = excluded.updated_at "
                "WHERE ? IS NULL OR allocator_ev_daily_lifecycle.upstream_run_id = ?"
            ),
            input_params=[
                "2026-12-20", "snapshot_ready", 80, None, 30, 5, "up-1", 1,
                "2026-12-20 00:05:00", "2026-12-20 00:05:00",
                "up-1", "2026-12-20", "up-1", "up-1", "up-1",
            ],
            verify_table="allocator_ev_daily_lifecycle",
            verify_order_by=["business_date"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="insert_select_json_each_array",
            category="json_functions",
            description="INSERT ... SELECT json_extract(value, ...) FROM json_each(?) with BIGINT/TEXT casts",
            input_sql=(
                "INSERT INTO active8_oof_date_eligibility "
                "(cohort_id, prediction_date, evidence_scope, eligibility_status, reason_code, "
                "evidence_schema_version, assessed_knowledge_cutoff, assessed_at) "
                "SELECT ?, json_extract(value, '$.d'), json_extract(value, '$.sc'), "
                "json_extract(value, '$.st'), COALESCE(json_extract(value, '$.r'), 'none'), "
                "'v1', json_extract(value, '$.d'), ? "
                "FROM json_each(?)"
            ),
            input_params=[
                "coh-j1",
                "2026-12-20 00:00:00",
                json.dumps(
                    [
                        {"d": "2026-12-19", "sc": "active8_oof", "st": "legal", "r": "ready"},
                        {"d": "2026-12-20", "sc": "l4", "st": "pending", "r": None},
                    ]
                ),
            ],
            verify_table="active8_oof_date_eligibility",
            verify_order_by=["cohort_id", "prediction_date", "evidence_scope"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="update_json_each_object_not_exists",
            category="json_functions",
            description="UPDATE ... WHERE NOT EXISTS (SELECT 1 FROM json_each(?) h WHERE h.key=... AND CAST(h.value AS TEXT)=...)",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO strategy_route_backfill_eligibility_v1 "
                        "(signal_date, producer_run_id, status, reference_rows, mature_label_rows, matrix_rows, "
                        "evaluable_matrix_rows, matched_matrix_rows, threshold_margin_rows, challenger_affinity_rows, "
                        "challenger_route_rows, blocker_json, audited_as_of_date, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?), "
                        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [
                        "2026-12-19", "run-keep", "eligible", 10, 10, 10, 10, 5, 10, 10, 10, "[]", "2026-12-19", "2026-12-19 00:00:00",
                        "2026-12-19", "run-stale", "eligible", 10, 10, 10, 10, 5, 10, 10, 10, "[]", "2026-12-19", "2026-12-19 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "UPDATE strategy_route_backfill_eligibility_v1 "
                "SET status = 'unavailable', blocker_json = '[\"superseded\"]', "
                "audited_as_of_date = ?, updated_at = ? "
                "WHERE signal_date BETWEEN ? AND ? "
                "AND NOT EXISTS ("
                "  SELECT 1 FROM json_each(?) h "
                "  WHERE h.key = strategy_route_backfill_eligibility_v1.signal_date "
                "    AND CAST(h.value AS TEXT) = strategy_route_backfill_eligibility_v1.producer_run_id"
                ")"
            ),
            input_params=[
                "2026-12-20",
                "2026-12-20 00:00:00",
                "2026-12-18",
                "2026-12-20",
                json.dumps({"2026-12-19": "run-keep"}),
            ],
            verify_table="strategy_route_backfill_eligibility_v1",
            verify_order_by=["signal_date", "producer_run_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="update_like_case_insensitive",
            category="glob_like",
            description="LIKE translates to ILIKE for SQLite ASCII case-insensitive parity",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO data_domain_cutover_probe_canary "
                        "(probe_id, domain, payload, updated_at) "
                        "VALUES (?, ?, ?, ?), (?, ?, ?, ?)"
                    ),
                    "params": [
                        "l1", "learning", "Alpha_Payload", "2026-12-20 00:00:00",
                        "l2", "learning", "Beta_Payload", "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "UPDATE data_domain_cutover_probe_canary "
                "SET payload = ? WHERE payload LIKE ?"
            ),
            input_params=["matched", "alpha_%"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="delete_glob_wildcards_and_f5_charclass",
            category="glob_like",
            description="GLOB handles *, ?, [^0-9] negation, and [!a] literal '!' (F5) identically in SQLite and PG16",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO data_domain_cutover_probe_canary "
                        "(probe_id, domain, payload, updated_at) VALUES "
                        "(?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)"
                    ),
                    "params": [
                        "g1", "learning", "!item", "2026-12-20 00:00:00",
                        "g2", "learning", "aitem", "2026-12-20 00:00:00",
                        "g3", "learning", "bitem", "2026-12-20 00:00:00",
                        "g4", "learning", "9item", "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "DELETE FROM data_domain_cutover_probe_canary "
                "WHERE payload GLOB ? OR payload GLOB ?"
            ),
            input_params=["[!a]item", "[^!a0-9]item"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="delete_glob_regex_special_chars_escaped",
            category="glob_like",
            description="GLOB containing regex metacharacters (. + ( ) { } | ^ $ \\ and ReDoS-like (a+)+$) is strictly escaped as literal match",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO data_domain_cutover_probe_canary "
                        "(probe_id, domain, payload, updated_at) VALUES "
                        "(?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)"
                    ),
                    "params": [
                        "rx1", "learning", "foo.(bar)+{1}|^$", "2026-12-20 00:00:00",
                        "rx2", "learning", "fooXbarbar", "2026-12-20 00:00:00",
                        "rx3", "learning", "(a+)+$", "2026-12-20 00:00:00",
                        "rx4", "learning", "aaaaaaaaaa", "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "DELETE FROM data_domain_cutover_probe_canary "
                "WHERE payload GLOB ? OR payload GLOB '(a+)+$'"
            ),
            input_params=["foo.(bar)+{1}|^$"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="delete_with_in_and_is_not_null",
            category="update_delete",
            description="DELETE with IN (...) and IS NOT NULL",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO data_domain_cutover_probe_canary "
                        "(probe_id, domain, payload, updated_at) VALUES "
                        "(?, ?, ?, ?), (?, ?, ?, ?), (?, ?, ?, ?)"
                    ),
                    "params": [
                        "d1", "learning", "a", "2026-12-20 00:00:00",
                        "d2", "learning", "b", "2026-12-20 00:00:00",
                        "d3", "learning", "c", "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "DELETE FROM data_domain_cutover_probe_canary "
                "WHERE probe_id IN (?, ?) AND payload IS NOT NULL"
            ),
            input_params=["d1", "d3"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    # ------------------------------------------------------------------
    # CR r1 Low-Risk Suggestions (1: MAX/MIN NULL, 2: json_extract float->BIGINT, 3: LIKE backslash)
    # ------------------------------------------------------------------
    cases.append(
        _build_case(
            case_id="a8_scalar_max_min_null_propagation",
            category="a8_types",
            description="Suggestion 1: SQLite scalar MAX(NULL, x) and MIN(NULL, x) both propagate NULL identically in PG16",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO model_accuracy "
                        "(id, stock_id, model_name, period, total_count, correct_count, accuracy, "
                        "avg_price_error, accuracy_in_low_risk, accuracy_in_high_risk, last_updated) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                    ),
                    "params": [401, 2330, "null_minmax", "2026-12", 10, 5, 0.5, None, None, 0.4, "2026-12-20 00:00:00"],
                }
            ],
            input_sql=(
                "UPDATE model_accuracy "
                "SET avg_price_error = MAX(avg_price_error, ?), "
                "accuracy_in_low_risk = MIN(accuracy_in_low_risk, ?), "
                "accuracy_in_high_risk = MAX(accuracy_in_high_risk, ?) "
                "WHERE id = ?"
            ),
            input_params=[0.25, 0.9, 0.75, 401],
            verify_table="model_accuracy",
            verify_order_by=["id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="a8_json_extract_float_cast_to_bigint_trunc",
            category="a8_types",
            description="Suggestion 2: CAST(json_extract(value, '$.total') AS INTEGER) on float 12.9 truncates to 12 in both SQLite and PG16",
            input_sql=(
                "INSERT INTO model_accuracy "
                "(id, stock_id, model_name, period, total_count, correct_count, accuracy, last_updated) "
                "SELECT CAST(json_extract(value, '$.id') AS INTEGER), "
                "CAST(json_extract(value, '$.sid') AS INTEGER), "
                "json_extract(value, '$.m'), '2026-12', "
                "CAST(json_extract(value, '$.total') AS INTEGER), "
                "json_extract(value, '$.ok'), 0.5, '2026-12-20 00:00:00' "
                "FROM json_each(?)"
            ),
            input_params=[json.dumps([{"id": 402, "sid": 2330, "m": "trunc_test", "total": 12.9, "ok": 7.0}])],
            verify_table="model_accuracy",
            verify_order_by=["id"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="glob_like_backslash_literal_parity",
            category="glob_like",
            description="Suggestion 3: LIKE without ESCAPE emits ILIKE ... ESCAPE '' so literal backslash matches identically to SQLite",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO data_domain_cutover_probe_canary "
                        "(probe_id, domain, payload, updated_at) VALUES "
                        "(?, ?, ?, ?), (?, ?, ?, ?)"
                    ),
                    "params": [
                        "bs1", "learning", "dir\\Sub_Item", "2026-12-20 00:00:00",
                        "bs2", "learning", "dirSub_Item", "2026-12-20 00:00:00",
                    ],
                }
            ],
            input_sql=(
                "UPDATE data_domain_cutover_probe_canary "
                "SET payload = ? WHERE payload LIKE ?"
            ),
            input_params=["matched_bs", "DIR\\sub%"],
            verify_table="data_domain_cutover_probe_canary",
            verify_order_by=["probe_id"],
            schema=schema,
        )
    )

    # ------------------------------------------------------------------
    # F1 (SA 12/21): Exact Retention DELETE for ALL 16 learning tables + count-mismatch + batch companions
    # ------------------------------------------------------------------
    cutoff = "2026-06-01"
    ts_old = "2026-05-01 00:00:00"
    ts_new = "2026-12-15 00:00:00"
    ds_elig = (
        "dataset_snapshots.status IN ('ready','failed','expired') AND ("
        "(+dataset_snapshots.access_tier='report' AND dataset_snapshots.primary_store='r2' "
        "AND dataset_snapshots.kind LIKE '%!_run!_report' ESCAPE '!') OR "
        "(+dataset_snapshots.access_tier='serving' AND dataset_snapshots.primary_store='d1' "
        "AND dataset_snapshots.kind LIKE '%!_hot!_window' ESCAPE '!'))"
    )
    s12_struct_elig = (
        "s12_structure_snapshots.source NOT IN "
        "('s12_intraday_structure','s12_holding_defense','s12_intraday_structure_v1')"
    )
    cand_ctx_elig = (
        "NOT EXISTS (SELECT 1 FROM strategy_decision_log d "
        "WHERE d.context_id = strategy_candidate_contexts.context_id)"
    )

    retention_specs: list[dict[str, Any]] = [
        {
            "table": "canonical_selection_labels_v4",
            "date_col": "signal_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "signal_date": "2026-05-01", "symbol": "2330", "label_schema_version": "v4",
                "producer_run_id": "run-old", "entry_date": "2026-05-04", "exit_date": "2026-05-08",
                "outcome_known_date": "2026-05-08", "entry_raw_open": 100.0, "exit_raw_close": 105.0,
                "entry_adjustment_factor": 1.0, "exit_adjustment_factor": 1.0, "gross_return": 0.05,
                "transaction_cost_bps": 15.0, "absolute_return_net": 0.0485, "benchmark_return_net": 0.01,
                "benchmark_scope": "market", "residual_return_net": 0.0385, "cross_section_rank": 0.8,
                "adjustment_source": "finlab", "reference_contract_version": "rc-v1", "created_at": ts_old,
            },
            "row_to_keep": {
                "signal_date": "2026-12-10", "symbol": "2330", "label_schema_version": "v4",
                "producer_run_id": "run-new", "entry_date": "2026-12-11", "exit_date": "2026-12-17",
                "outcome_known_date": "2026-12-17", "entry_raw_open": 110.0, "exit_raw_close": 112.0,
                "entry_adjustment_factor": 1.0, "exit_adjustment_factor": 1.0, "gross_return": 0.018,
                "transaction_cost_bps": 15.0, "absolute_return_net": 0.0165, "benchmark_return_net": 0.005,
                "benchmark_scope": "market", "residual_return_net": 0.0115, "cross_section_rank": 0.6,
                "adjustment_source": "finlab", "reference_contract_version": "rc-v1", "created_at": ts_new,
            },
        },
        {
            "table": "canonical_selection_outcomes_v1",
            "date_col": "signal_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "signal_date": "2026-05-01", "symbol": "2330", "producer_run_id": "run-old",
                "horizon_days": 5, "label_schema_version": "v1", "entry_date": "2026-05-04",
                "exit_date": "2026-05-08", "outcome_known_date": "2026-05-08", "gross_return": 0.04,
                "transaction_cost_bps": 15.0, "absolute_return_net": 0.0385, "benchmark_return_net": 0.01,
                "benchmark_scope": "sector", "residual_return_net": 0.0285, "cross_section_rank": 0.7,
                "adjustment_source": "finlab", "reference_contract_version": "rc-v1", "created_at": ts_old,
            },
            "row_to_keep": {
                "signal_date": "2026-12-10", "symbol": "2330", "producer_run_id": "run-new",
                "horizon_days": 5, "label_schema_version": "v1", "entry_date": "2026-12-11",
                "exit_date": "2026-12-17", "outcome_known_date": "2026-12-17", "gross_return": 0.02,
                "transaction_cost_bps": 15.0, "absolute_return_net": 0.0185, "benchmark_return_net": 0.01,
                "benchmark_scope": "sector", "residual_return_net": 0.0085, "cross_section_rank": 0.5,
                "adjustment_source": "finlab", "reference_contract_version": "rc-v1", "created_at": ts_new,
            },
        },
        {
            "table": "dataset_snapshots",
            "date_col": "business_date",
            "eligibility_sql": ds_elig,
            "row_to_delete": {
                "snapshot_id": "ds-old", "kind": "intraday_check_run_report", "business_date": "2026-05-01",
                "schema_version": "v1", "row_count": 10, "checksum": "chk-old", "primary_store": "r2",
                "access_tier": "report", "r2_key": "r2/old", "producer_run_id": "run-old",
                "status": "ready", "created_at": ts_old, "updated_at": ts_old,
            },
            "row_to_keep": {
                "snapshot_id": "ds-keep-compute", "kind": "d1_cold_archive", "business_date": "2026-05-01",
                "schema_version": "v1", "row_count": 10, "checksum": "chk-keep", "primary_store": "r2",
                "access_tier": "compute", "r2_key": "r2/keep", "producer_run_id": "run-keep",
                "status": "ready", "created_at": ts_old, "updated_at": ts_old,
            },
        },
        {
            "table": "meta_shadow_decisions",
            "date_col": "business_date",
            "eligibility_sql": "meta_shadow_decisions.counterfactual_reward IS NOT NULL",
            "row_to_delete": {
                "decision_id": "msd-old", "policy_id": "pol-1", "business_date": "2026-05-01",
                "symbol": "2330", "arm_id": "arm-a", "counterfactual_reward": 0.02, "created_at": ts_old,
            },
            "row_to_keep": {
                "decision_id": "msd-pending", "policy_id": "pol-1", "business_date": "2026-05-01",
                "symbol": "2330", "arm_id": "arm-a", "counterfactual_reward": None, "created_at": ts_old,
            },
        },
        {
            "table": "persona_opinions",
            "date_col": "date",
            "eligibility_sql": "1=1",
            "row_to_delete": {"date": "2026-05-01", "symbol": "2330", "created_at": ts_old},
            "row_to_keep": {"date": "2026-12-10", "symbol": "2330", "created_at": ts_new},
        },
        {
            "table": "pit_factor_shadow_daily_v1",
            "date_col": "signal_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "signal_date": "2026-05-01", "symbol": "2330", "industry": "semi",
                "taxonomy_snapshot_date": "2026-05-01", "taxonomy_checksum": "chk-1",
                "residual_momentum_rank": 0.75, "research_base_score": 1.0,
                "research_shadow_score": 1.1, "factor_contract_version": "fc-v1",
                "created_at": ts_old, "updated_at": ts_old,
            },
            "row_to_keep": {
                "signal_date": "2026-12-10", "symbol": "2330", "industry": "semi",
                "taxonomy_snapshot_date": "2026-12-10", "taxonomy_checksum": "chk-2",
                "residual_momentum_rank": 0.55, "research_base_score": 0.9,
                "research_shadow_score": 0.95, "factor_contract_version": "fc-v1",
                "created_at": ts_new, "updated_at": ts_new,
            },
        },
        {
            "table": "predictions",
            "date_col": "prediction_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "id": 1, "stock_id": 2330, "model_name": "lgbm", "prediction_date": "2026-05-01",
                "generated_at": ts_old, "created_at": ts_old,
            },
            "row_to_keep": {
                "id": 2, "stock_id": 2330, "model_name": "lgbm", "prediction_date": "2026-12-10",
                "generated_at": ts_new, "created_at": ts_new,
            },
        },
        {
            "table": "price_horizon_label_rejections_v1",
            "date_col": "price_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "stock_id": 2330, "price_date": "2026-05-01", "entry_date": "2026-05-04",
                "exit_date": "2026-05-08", "rejection_reason": "no_bar", "source": "proj",
                "projection_version": "pv1", "updated_at": ts_old,
            },
            "row_to_keep": {
                "stock_id": 2330, "price_date": "2026-12-10", "entry_date": "2026-12-11",
                "exit_date": "2026-12-17", "rejection_reason": "no_bar", "source": "proj",
                "projection_version": "pv1", "updated_at": ts_new,
            },
        },
        {
            "table": "price_horizon_labels_v1",
            "date_col": "price_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "stock_id": 2330, "price_date": "2026-05-01", "entry_date": "2026-05-04",
                "entry_raw_open": 100.0, "entry_adjustment_factor": 1.0, "exit_date": "2026-05-08",
                "exit_raw_close": 102.0, "exit_adjustment_factor": 1.0, "outcome_known_date": "2026-05-08",
                "source": "proj", "projection_version": "pv1", "materialized_at": ts_old,
            },
            "row_to_keep": {
                "stock_id": 2330, "price_date": "2026-12-10", "entry_date": "2026-12-11",
                "entry_raw_open": 110.0, "entry_adjustment_factor": 1.0, "exit_date": "2026-12-17",
                "exit_raw_close": 111.0, "exit_adjustment_factor": 1.0, "outcome_known_date": "2026-12-17",
                "source": "proj", "projection_version": "pv1", "materialized_at": ts_new,
            },
        },
        {
            "table": "price_horizon_labels_v2",
            "date_col": "price_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "stock_id": 2330, "price_date": "2026-05-01", "horizon_days": 5,
                "entry_date": "2026-05-04", "entry_raw_open": 100.0, "entry_adjustment_factor": 1.0,
                "exit_date": "2026-05-08", "exit_raw_close": 102.0, "exit_adjustment_factor": 1.0,
                "outcome_known_date": "2026-05-08", "source": "proj", "projection_version": "pv2",
                "materialized_at": ts_old,
            },
            "row_to_keep": {
                "stock_id": 2330, "price_date": "2026-12-10", "horizon_days": 5,
                "entry_date": "2026-12-11", "entry_raw_open": 110.0, "entry_adjustment_factor": 1.0,
                "exit_date": "2026-12-17", "exit_raw_close": 111.0, "exit_adjustment_factor": 1.0,
                "outcome_known_date": "2026-12-17", "source": "proj", "projection_version": "pv2",
                "materialized_at": ts_new,
            },
        },
        {
            "table": "s12_replay_trade_outcomes",
            "date_col": "trade_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "id": 1, "symbol": "2330", "trade_date": "2026-05-01", "setup_id": "su-1",
                "created_at": ts_old,
            },
            "row_to_keep": {
                "id": 2, "symbol": "2330", "trade_date": "2026-12-10", "setup_id": "su-2",
                "created_at": ts_new,
            },
        },
        {
            "table": "s12_structure_snapshots",
            "date_col": "trade_date",
            "eligibility_sql": s12_struct_elig,
            "row_to_delete": {
                "id": 1, "trade_date": "2026-05-01", "symbol": "2330",
                "source": "s12_batch_backfill", "created_at": ts_old, "updated_at": ts_old,
            },
            "row_to_keep": {
                "id": 2, "trade_date": "2026-05-01", "symbol": "2330",
                "source": "s12_intraday_structure_v1", "created_at": ts_old, "updated_at": ts_old,
            },
        },
        {
            "table": "selection_reference_snapshots_v1",
            "date_col": "signal_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "signal_date": "2026-05-01", "symbol": "2330", "producer_run_id": "run-old",
                "hard_gate_passed": 1, "hard_gate_reason": "ok", "feature_available": 1,
                "strategy_labeled": 1, "strategy_selected": 1, "selection_stage": "final",
                "strategy_registry_checksum": "chk-1", "feature_contract_version": "fc-1",
                "created_at": ts_old,
            },
            "row_to_keep": {
                "signal_date": "2026-12-10", "symbol": "2330", "producer_run_id": "run-new",
                "hard_gate_passed": 1, "hard_gate_reason": "ok", "feature_available": 1,
                "strategy_labeled": 1, "strategy_selected": 1, "selection_stage": "final",
                "strategy_registry_checksum": "chk-2", "feature_contract_version": "fc-1",
                "created_at": ts_new,
            },
        },
        {
            "table": "strategy_candidate_contexts",
            "date_col": "date",
            "eligibility_sql": cand_ctx_elig,
            "row_to_delete": {
                "context_id": "ctx-old-unreferenced", "date": "2026-05-01", "symbol": "2330",
                "context_hash": "h-old", "artifact_id": "art-1", "r2_key": "r2/ctx1",
                "checksum": "chk-1", "created_at": ts_old,
            },
            "row_to_keep": {
                "context_id": "ctx-new", "date": "2026-12-10", "symbol": "2330",
                "context_hash": "h-new", "artifact_id": "art-2", "r2_key": "r2/ctx2",
                "checksum": "chk-2", "created_at": ts_new,
            },
        },
        {
            "table": "strategy_decision_log",
            "date_col": "date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "decision_id": "dec-old", "date": "2026-05-01", "symbol": "2330",
                "strategy_id": "s1", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "b1", "reason_code": "matched", "created_at": ts_old,
            },
            "row_to_keep": {
                "decision_id": "dec-new", "date": "2026-12-10", "symbol": "2330",
                "strategy_id": "s1", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "b1", "reason_code": "matched", "created_at": ts_new,
            },
        },
        {
            "table": "strategy_label_matrix_v4",
            "date_col": "signal_date",
            "eligibility_sql": "1=1",
            "row_to_delete": {
                "signal_date": "2026-05-01", "symbol": "2330", "producer_run_id": "run-old",
                "strategy_id": "s1", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "b1", "family_id": "f1", "production_owner": 1, "strategy_hit": 1,
                "weak_label": 0.5, "affinity": 0.8, "position_weight": 0.1, "overlap": 0.0,
                "labeler_version": "lv1", "strategy_registry_checksum": "chk-1",
                "reference_contract_version": "rc-1", "created_at": ts_old,
            },
            "row_to_keep": {
                "signal_date": "2026-12-10", "symbol": "2330", "producer_run_id": "run-new",
                "strategy_id": "s1", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "b1", "family_id": "f1", "production_owner": 1, "strategy_hit": 1,
                "weak_label": 0.6, "affinity": 0.9, "position_weight": 0.1, "overlap": 0.0,
                "labeler_version": "lv1", "strategy_registry_checksum": "chk-2",
                "reference_contract_version": "rc-1", "created_at": ts_new,
            },
        },
    ]

    captured_ts = _load_captured_retention_ts_sql(REPO_ROOT)
    exact_sql_map: dict[str, str] = captured_ts["exact_delete_sql_by_table"]

    for spec in retention_specs:
        cases.append(
            _make_retention_case_for_table(
                table=spec["table"],
                date_col=spec["date_col"],
                captured_sql=exact_sql_map[spec["table"]],
                cutoff_date=cutoff,
                row_to_delete=spec["row_to_delete"],
                row_to_keep=spec["row_to_keep"],
                schema=schema,
                learning_sql=learning_sql,
            )
        )

    # F1 count-mismatch 0-row guard case: 2 rows in expected, 1 concurrently mutated -> 0 rows deleted on both SQLite & PG16!
    cases.append(
        _make_retention_case_for_table(
            table="strategy_decision_log",
            date_col="date",
            captured_sql=exact_sql_map["strategy_decision_log"],
            cutoff_date=cutoff,
            row_to_delete={
                "decision_id": "dec-m1", "date": "2026-05-01", "symbol": "2330",
                "strategy_id": "s1", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "b1", "reason_code": "matched", "created_at": ts_old,
            },
            row_to_keep={
                "decision_id": "dec-m2", "date": "2026-05-02", "symbol": "2317",
                "strategy_id": "s1", "strategy_version": "v1", "strategy_status": "active",
                "alpha_bucket": "b1", "reason_code": "live_edited_reason", "created_at": ts_old,
            },
            tamper_expected={"reason_code": "stale_expected_reason"},
            case_id_override="retention_exact_delete_count_mismatch_zero_rows",
            description_override=(
                "F1 count-guard critical: when 1 of 2 expected rows has a mismatched column value, "
                "(SELECT COUNT(*) FROM matched) != (SELECT COUNT(*) FROM expected) -> BOTH SQLite and PG16 delete 0 rows"
            ),
            schema=schema,
            learning_sql=learning_sql,
        )
    )

    # F1 batch companion #1: verbatim TS receipt INSERT using changes() via d1_meta['prev_changes']
    cases.append(
        _build_case(
            case_id="retention_receipt_changes_translated",
            category="retention_batch_companion",
            description="F1 batch companion: verbatim TS retention receipt INSERT translates changes() via d1_meta.prev_changes",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO data_domain_cutover_probe_canary "
                        "(probe_id, domain, payload, updated_at) VALUES "
                        "(?, ?, ?, ?), (?, ?, ?, ?)"
                    ),
                    "params": [
                        "ch1", "learning", "x", "2026-12-20 00:00:00",
                        "ch2", "learning", "y", "2026-12-20 00:00:00",
                    ],
                },
                {
                    "sql": "DELETE FROM data_domain_cutover_probe_canary WHERE domain = ?",
                    "params": ["learning"],
                },
            ],
            input_sql=captured_ts["receipt_insert_sql"],
            input_params=["art-ret-1", "chk-ret-1", "predictions", 2, 2],
            d1_meta={"changes": 1, "prev_changes": 2},
            verify_table="learning_retention_releases_v1",
            verify_order_by=["artifact_id"],
            clock_columns=["released_at"],
            schema=schema,
        )
    )

    cases.append(
        _build_case(
            case_id="retention_receipt_changes_missing_meta_unsupported",
            category="retention_batch_companion",
            description="F1 batch companion: verbatim TS receipt changes() without d1_meta.prev_changes fails closed with table populated",
            input_sql=captured_ts["receipt_insert_sql"],
            input_params=["art-ret-2", "chk-ret-2", "predictions", 2, 2],
            d1_meta=None,
            expected_status="unsupported",
            expected_reason="missing_d1_prev_changes",
            schema=schema,
        )
    )

    # F10 batch companion #2: verbatim TS 41-column predictionColdStatsStatement uses SUM(REAL) -> must fail closed!
    cases.append(
        _build_case(
            case_id="retention_prediction_cold_stats_rollup",
            category="retention_batch_companion",
            description=(
                "F10 (SPEC §14-4): verbatim TS 41-column predictionColdStatsStatement uses SUM(REAL) "
                "(SQLite Kahan summation vs PG plain IEEE addition) -> must return unsupported with table='prediction_cold_stats_v1'"
            ),
            input_sql=captured_ts["prediction_cold_stats_sql"],
            input_params=[json.dumps([10, 11])],
            expected_status="unsupported",
            expected_reason="sum_non_bigint_unsupported",
            schema=schema,
        )
    )

    # F1/F10 batch companion #3: verbatim TS meta_shadow_cold_stats_v1 override (write-target table ONLY in tables; source in read_tables)
    cases.append(
        _build_case(
            case_id="retention_meta_shadow_cold_stats_override",
            category="retention_batch_companion",
            description="F1/F10 batch companion override: verbatim TS meta_shadow_cold_stats_v1 fails closed with write-target table only in tables",
            input_sql=captured_ts["meta_shadow_cold_stats_sql"],
            input_params=[json.dumps([1, 2])],
            expected_status="unsupported",
            expected_reason="sum_non_bigint_unsupported",
            schema=schema,
        )
    )

    # F1 batch companion #4: verbatim TS raiseReleasedDateFloorStatement (strategy_decision_log / price_horizon_labels_v2)
    cases.append(
        _build_case(
            case_id="retention_released_date_floor_insert",
            category="retention_batch_companion",
            description="F1 batch companion: verbatim TS raiseReleasedDateFloorStatement INSERT...SELECT WHERE NOT EXISTS",
            input_sql=captured_ts["released_date_floor_sql_by_table"]["strategy_decision_log"],
            input_params=[
                "released-floor:strategy_decision_log:2026-06-01",
                "sha256:" + "a" * 64,
                "strategy_decision_log:released_floor",
                1,
                "strategy_decision_log:released_floor",
                "released-floor:strategy_decision_log:2026-06-01",
            ],
            verify_table="learning_retention_releases_v1",
            verify_order_by=["artifact_id"],
            clock_columns=["released_at"],
            schema=schema,
        )
    )

    # F1 regression cases: ON CONFLICT DO UPDATE unqualified column in SET rhs, COALESCE, and DO UPDATE WHERE (PG 42702)
    cases.append(
        _build_case(
            case_id="f1_on_conflict_unqualified_rhs_and_where",
            category="on_conflict_qualify",
            description="F1: ON CONFLICT DO UPDATE qualifies bare target columns in SET rhs (arithmetic + COALESCE) and DO UPDATE WHERE to prevent PG 42702",
            setup_sqlite_sql=[
                {
                    "sql": (
                        "INSERT INTO persona_opinions "
                        "(date, symbol, trust_signal, trust_strength, created_at) "
                        "VALUES (?, ?, ?, ?, ?)"
                    ),
                    "params": ["2026-05-01", "2330", "bull", 0.4, "2026-05-01 00:00:00"],
                }
            ],
            input_sql=(
                "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_strength, created_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(date, symbol) DO UPDATE SET "
                "trust_strength = COALESCE(trust_strength, 0.0) + excluded.trust_strength, "
                "trust_signal = excluded.trust_signal "
                "WHERE trust_strength IS NOT NULL AND trust_strength < 1.0"
            ),
            input_params=["2026-05-01", "2330", "strong_bull", 0.3, "2026-05-01 00:00:00"],
            verify_table="persona_opinions",
            verify_order_by=["date", "symbol"],
            schema=schema,
        )
    )

    # ------------------------------------------------------------------
    # §10-4 Security & Injection Vectors (100% unsupported)
    # ------------------------------------------------------------------
    injection_cases = [
        ("inj_multi_statement_semicolon", "DELETE FROM predictions WHERE id = ?; DROP TABLE predictions", [1], "semicolon_not_allowed"),
        ("inj_trailing_semicolon", "DELETE FROM predictions WHERE id = ?;", [1], "semicolon_not_allowed"),
        ("inj_line_comment_hidden_stmt", "DELETE FROM predictions WHERE id = ? -- ; DROP TABLE predictions", [1], "comment_not_allowed"),
        ("inj_block_comment_hidden_stmt", "DELETE FROM predictions /* ; DROP TABLE predictions */ WHERE id = ?", [1], "comment_not_allowed"),
        ("inj_null_byte_in_sql", "DELETE FROM predictions WHERE id = ?\x00", [1], "null_byte"),
        ("inj_null_byte_in_param", "DELETE FROM data_domain_cutover_probe_canary WHERE probe_id = ?", ["abc\x00def"], "null_byte_in_param"),
        ("inj_pg_sleep", "UPDATE data_domain_cutover_probe_canary SET payload = pg_sleep(5) WHERE probe_id = ?", ["p1"], "function_not_whitelisted"),
        ("inj_dblink", "UPDATE data_domain_cutover_probe_canary SET payload = dblink('host=evil', 'select 1') WHERE probe_id = ?", ["p1"], "function_not_whitelisted"),
        ("inj_set_config", "UPDATE data_domain_cutover_probe_canary SET payload = set_config('search_path', 'public', false) WHERE probe_id = ?", ["p1"], "function_not_whitelisted"),
        ("inj_lo_import", "UPDATE data_domain_cutover_probe_canary SET payload = lo_import('/etc/passwd') WHERE probe_id = ?", ["p1"], "function_not_whitelisted"),
        ("inj_schema_prefix_learning", "DELETE FROM learning.predictions WHERE id = ?", [1], "schema_prefix_not_allowed"),
        ("inj_schema_prefix_public", "DELETE FROM public.predictions WHERE id = ?", [1], "schema_prefix_not_allowed"),
        ("inj_schema_prefix_pg_catalog", "DELETE FROM pg_catalog.pg_class WHERE relname = ?", ["x"], "schema_prefix_not_allowed"),
        ("inj_information_schema_subquery", "DELETE FROM data_domain_cutover_probe_canary WHERE probe_id IN (SELECT table_name FROM information_schema.tables)", [], "schema_prefix_not_allowed"),
        ("inj_information_schema_bare", "DELETE FROM information_schema WHERE probe_id = ?", ["x"], "forbidden_identifier"),
        ("inj_unlisted_quoted_table", 'DELETE FROM "unlisted_secret_table" WHERE id = ?', [1], "table_not_whitelisted"),
        ("inj_unlisted_bracket_table", "DELETE FROM [unlisted_secret_table] WHERE id = ?", [1], "table_not_whitelisted"),
        ("inj_unlisted_quoted_column", 'UPDATE data_domain_cutover_probe_canary SET "evil_col" = ? WHERE probe_id = ?', ["x", "p1"], "column_not_whitelisted"),
        ("inj_quoted_func_pg_sleep", 'UPDATE data_domain_cutover_probe_canary SET payload = "pg_sleep"(1) WHERE probe_id = ?', ["p1"], "function_not_whitelisted"),
        ("inj_schema_qualified_func", "UPDATE data_domain_cutover_probe_canary SET payload = pg_catalog.pg_sleep(1) WHERE probe_id = ?", ["p1"], "schema_qualified_function_not_allowed"),
        ("inj_named_colon_param", "DELETE FROM predictions WHERE id = :id", [1], "named_parameter_not_allowed"),
        ("inj_dollar_param", "DELETE FROM predictions WHERE id = $1", [1], "named_parameter_not_allowed"),
        ("inj_glob_null_byte", "DELETE FROM data_domain_cutover_probe_canary WHERE payload GLOB ?", ["a*\x00b"], "null_byte_in_param"),
        ("inj_glob_too_long", "DELETE FROM data_domain_cutover_probe_canary WHERE payload GLOB ?", ["a*" * 3000], "glob_pattern_too_long"),
    ]
    for cid, isql, iparams, ereason in injection_cases:
        cases.append(
            _build_case(
                case_id=cid,
                category="injection_reject",
                description=f"Security §10-4 injection vector must return unsupported ({ereason})",
                input_sql=isql,
                input_params=iparams,
                expected_status="unsupported",
                expected_reason=ereason,
                schema=schema,
            )
        )

    # ------------------------------------------------------------------
    # Unsupported SQLite / PG constructs (100% unsupported, never crash)
    # ------------------------------------------------------------------
    unsupported_cases = [
        ("unsup_ddl_create", "CREATE TABLE evil (id INTEGER)", [], "unsupported_statement"),
        ("unsup_ddl_drop", "DROP TABLE predictions", [], "unsupported_statement"),
        ("unsup_pragma", "PRAGMA table_info(predictions)", [], "unsupported_statement"),
        ("unsup_attach", "ATTACH DATABASE ':memory:' AS aux", [], "unsupported_statement"),
        ("unsup_select_toplevel", "SELECT * FROM predictions", [], "unsupported_statement"),
        ("unsup_with_cte", "WITH c AS (SELECT 1) DELETE FROM predictions", [], "unsupported_statement"),
        ("unsup_delete_limit", "DELETE FROM data_domain_cutover_probe_canary WHERE domain = ? LIMIT 10", ["learning"], "delete_order_limit_unsupported"),
        ("unsup_indexed_by", "DELETE FROM data_domain_cutover_probe_canary INDEXED BY idx_x WHERE domain = ?", ["learning"], "indexed_by_unsupported"),
        ("unsup_rowid_ref", "DELETE FROM data_domain_cutover_probe_canary WHERE rowid = ?", [1], "forbidden_identifier"),
        ("unsup_json_patch", "UPDATE strategy_decision_log SET evidence_json = json_patch(evidence_json, ?) WHERE date = ?", ['{}', '2026-12-20'], "function_not_whitelisted"),
        ("unsup_union_in_insert_select", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) SELECT 'a','learning','x','t' UNION SELECT 'b','learning','y','t'", [], "compound_select_unsupported"),
        ("unsup_changes_outside_receipt_guard", "UPDATE predictions SET actual_price = changes() WHERE id = ?", [1], "changes_outside_receipt_guard"),
        # F7 (SPEC §14-4): ROUND diverges between SQLite & PG and is excluded from §3.4 whitelist
        ("f7_round_strategy_label_matrix_unsupported", "UPDATE strategy_label_matrix_v4 SET challenger_affinity = ROUND(MIN(100.0, MAX(0.0, COALESCE(match_strength, 0) * ?)), 3) WHERE signal_date = ?", [75.0, "2026-12-20"], "function_not_whitelisted"),
        # F8: Non-integral float bound to BIGINT column/comparison fails closed (never silently rounded by PG)
        ("f8_insert_non_integral_float_to_bigint_unsupported", "INSERT INTO persona_opinions (date, symbol, trust_signal, trust_is_window_dress, created_at) VALUES (?, ?, ?, ?, ?)", ["2026-12-20", "2330", "bull", 1.5, "2026-12-20 00:00:00"], "non_integral_for_bigint"),
        ("f8_compare_non_integral_float_to_bigint_unsupported", "DELETE FROM persona_opinions WHERE trust_is_window_dress > ?", [1.5], "non_integral_for_bigint"),
        # F9 (SPEC §14-4): month/year date modifiers, `||` + numeric arithmetic, scientific float -> TEXT
        ("f9_date_month_modifier_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, date('2026-01-31', '+1 month'), ?)", ["p-m1", "learning", "2026-12-20"], "unsupported_datetime_modifier"),
        ("f9_date_year_modifier_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, date('2026-01-31', '-1 year'), ?)", ["p-y1", "learning", "2026-12-20"], "unsupported_datetime_modifier"),
        ("f9_concat_plus_precedence_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, 1 + 2 || '5', ?)", ["p-c1", "learning", "2026-12-20"], "text_in_numeric_arithmetic"),
        ("f9_scientific_float_to_text_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)", ["p-s1", "learning", 1e16, "2026-12-20"], "non_string_param_for_text"),
        # F10 (SPEC §14-4): SUM(REAL) / SUM(untyped param) diverges from SQLite Kahan summation
        ("f10_sum_real_column_unsupported", "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_err_sum, archived_rows) SELECT stock_id, model_name, SUM(price_error_pct), COUNT(*) FROM predictions GROUP BY stock_id, model_name", [], "sum_non_bigint_unsupported"),
        ("f10_sum_param_unsupported", "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, archived_rows) SELECT stock_id, model_name, SUM(?), COUNT(*) FROM predictions GROUP BY stock_id, model_name", [1], "sum_non_bigint_unsupported"),
        # F11 (SPEC §14-4): Non-string params to TEXT targets & untyped params in `/` / `%`
        ("f11_int_param_to_text_insert_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)", ["p-11a", "learning", 5, "2026-12-20"], "non_string_param_for_text"),
        ("f11_float_param_to_text_insert_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) VALUES (?, ?, ?, ?)", ["p-11b", "learning", 5.0, "2026-12-20"], "non_string_param_for_text"),
        ("f11_int_param_to_text_where_eq_unsupported", "DELETE FROM data_domain_cutover_probe_canary WHERE payload = ?", [5], "non_string_param_for_text"),
        ("f11_int_param_to_text_where_in_unsupported", "DELETE FROM data_domain_cutover_probe_canary WHERE payload IN (?, ?)", ["ok", 5], "non_string_param_for_text"),
        ("f11_div_untyped_param_unsupported", "UPDATE model_accuracy SET correct_count = total_count / ? WHERE id = ?", [2, 1], "param_in_div_mod_unsupported"),
        ("f11_mod_untyped_param_unsupported", "UPDATE model_accuracy SET correct_count = total_count % ? WHERE id = ?", [2, 1], "param_in_div_mod_unsupported"),
        # F12 (SPEC §14-4): Strict `_cast_expr_sql` allowlist (no silent fallback)
        ("f12_double_col_to_bigint_unsupported", "UPDATE model_accuracy SET correct_count = accuracy WHERE id = ?", [1], "unsupported_type_coercion"),
        ("f12_double_col_to_text_unsupported", "UPDATE model_accuracy SET model_name = accuracy WHERE id = ?", [1], "unsupported_type_coercion"),
        ("f12_bigint_col_to_text_unsupported", "UPDATE model_accuracy SET model_name = total_count WHERE id = ?", [1], "unsupported_type_coercion"),
        # F13 (SPEC §14-4): Remaining SQLite vs PG16 semantic divergences
        ("f13_sum_int_div_count_unsupported", "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, archived_rows) SELECT stock_id, model_name, SUM(direction_correct) / COUNT(*), COUNT(*) FROM predictions GROUP BY stock_id, model_name", [], "sum_in_division_unsupported"),
        ("f13_sum_int_div_2_unsupported", "INSERT INTO prediction_cold_stats_v1 (stock_id, model_name, d_total, archived_rows) SELECT stock_id, model_name, SUM(direction_correct) / 2, COUNT(*) FROM predictions GROUP BY stock_id, model_name", [], "sum_in_division_unsupported"),
        ("f13_json_object_unsupported", "UPDATE data_domain_cutover_probe_canary SET payload = json_object('a', 1) WHERE probe_id = ?", ["p"], "function_not_whitelisted"),
        ("f13_json_extract_bool_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) SELECT 'p', 'learning', json_extract(value, '$.b'), '2026-12-20' FROM json_each(?)", ['[{"b":true}]'], "json_extract_bool_or_composite_unsupported"),
        ("f13_json_extract_array_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) SELECT 'p', 'learning', json_extract(value, '$.a'), '2026-12-20' FROM json_each(?)", ['[{"a":[1,2]}]'], "json_extract_bool_or_composite_unsupported"),
        ("f13_json_extract_table_col_unsupported", "DELETE FROM parameter_candidate_evidence WHERE candidate_id = ? AND json_extract(evidence_json, '$.validation_run_id') = ?", ["c1", "r1"], "json_extract_table_column_unsupported"),
        ("f13_json_each_bool_unsupported", "INSERT INTO data_domain_cutover_probe_canary (probe_id, domain, payload, updated_at) SELECT 'p', 'learning', value, '2026-12-20' FROM json_each(?)", ["[true, false]"], "json_each_boolean_unsupported"),
        ("f13_bitwise_additive_mix_unsupported", "UPDATE model_accuracy SET total_count = 1 | 2 + 3 WHERE id = ?", [1], "bitwise_additive_mix_unsupported"),
        ("f13_float_literal_arithmetic_unsupported", "UPDATE model_accuracy SET accuracy = accuracy + 0.1 WHERE id = ?", [1], "float_literal_arithmetic_unsupported"),
        ("f13_cast_text_col_to_int_unsupported", "UPDATE persona_opinions SET trust_is_window_dress = CAST(trust_reason AS INTEGER) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
        ("f13_cast_hex_0x10_to_int_unsupported", "UPDATE persona_opinions SET trust_is_window_dress = CAST('0x10' AS INTEGER) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
        ("f13_cast_inf_to_real_unsupported", "UPDATE persona_opinions SET trust_strength = CAST('inf' AS REAL) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
        ("f13_cast_underscore_1_0_to_int_unsupported", "UPDATE persona_opinions SET trust_is_window_dress = CAST('1_0' AS INTEGER) WHERE date = ? AND symbol = ?", ["2026-12-20", "2330"], "text_to_numeric_cast_unsupported"),
        ("f13_max_int_and_text_unsupported", "UPDATE model_accuracy SET total_count = MAX(total_count, '0') WHERE id = ?", [1], "mixed_type_minmax_unsupported"),
        ("f13_date_feb30_unsupported", "UPDATE data_domain_cutover_probe_canary SET payload = date(?) WHERE probe_id = ?", ["2026-02-30", "p"], "unsupported_datetime_value"),
        ("f13_date_julian_num_unsupported", "UPDATE data_domain_cutover_probe_canary SET payload = date(2461030.5) WHERE probe_id = ?", ["p"], "unsupported_datetime_value"),
        ("f13_datetime_2400_unsupported", "UPDATE data_domain_cutover_probe_canary SET payload = datetime(?) WHERE probe_id = ?", ["24:00:00", "p"], "unsupported_datetime_value"),
        ("f13_date_time_only_1000_unsupported", "UPDATE data_domain_cutover_probe_canary SET payload = date(?) WHERE probe_id = ?", ["10:00", "p"], "unsupported_datetime_value"),
        ("unsup_empty_sql", "   ", [], "empty_sql"),
    ]
    for cid, isql, iparams, ereason in unsupported_cases:
        cases.append(
            _build_case(
                case_id=cid,
                category="unsupported_syntax",
                description=f"Unsupported SQL construct fails closed ({ereason})",
                input_sql=isql,
                input_params=iparams,
                expected_status="unsupported",
                expected_reason=ereason,
                schema=schema,
            )
        )

    return cases


def build_corpus_document(
    repo_root: Path = REPO_ROOT,
    *,
    schema: LearningSchemaCatalog | None = None,
) -> dict[str, Any]:
    """Build the deterministic golden corpus JSON containing ONLY stable golden cases (CR r3 F4).

    Repo-wide S1-0 static coverage statistics are computed live at test/CLI time via
    `measure_static_coverage(...)` and are intentionally NOT stored in the committed golden file.
    """
    cat = schema if schema is not None else default_learning_schema()
    learning_sql = (repo_root / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8")
    cases = build_golden_cases(cat, learning_sql)
    return {
        "schema_version": CORPUS_SCHEMA_VERSION,
        "target_schema": "learning",
        "case_count": len(cases),
        "cases": cases,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build S1-1 language-independent PG mirror golden corpus JSON.")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--inventory", type=Path, default=None, help="S1-0 learning_writer_inventory.json path (for --coverage-report)")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT_PATH)
    parser.add_argument("--coverage-report", type=Path, default=None, help="Optional untracked output path for live S1-0 static coverage report JSON (fail-closed)")
    parser.add_argument("--check", action="store_true", help="Exit non-zero if --out differs from freshly built golden corpus")
    args = parser.parse_args(argv)

    cat = default_learning_schema()
    doc = build_corpus_document(repo_root=args.repo_root, schema=cat)
    rendered = json.dumps(doc, indent=2, ensure_ascii=False) + "\n"

    if args.coverage_report is not None:
        cov = measure_static_coverage(args.repo_root, cat, inventory_path=args.inventory)
        args.coverage_report.parent.mkdir(parents=True, exist_ok=True)
        args.coverage_report.write_text(json.dumps(cov, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        sys.stdout.write(
            f"Wrote coverage report {args.coverage_report} (source={cov['source']}, "
            f"static_translatable={cov['translatable_count']}/{cov['total_static_statements']} "
            f"={cov['translatable_rate']:.2%}, overrides={cov['unsupported_count']})\n"
        )

    if args.check:
        if not args.out.is_file() or args.out.read_text(encoding="utf-8") != rendered:
            sys.stderr.write(f"ERROR: golden corpus {args.out} is out of date; re-run build_pg_mirror_corpus.py\n")
            return 1
        sys.stdout.write(f"OK: {args.out} up-to-date (cases={doc['case_count']})\n")
        return 0

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(rendered, encoding="utf-8")
    sys.stdout.write(f"Wrote {args.out} (cases={doc['case_count']})\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
