#!/usr/bin/env python3
"""S1-1 (Card #785): Build language-independent JSON golden corpus & Appendix A static coverage report.

Reads S1-0 `learning_writer_inventory.json` if available (via `--inventory` or default path
`scripts/cloudsql/learning_writer_inventory.json`), or falls back cleanly to scanning the
Appendix A repository scope (`worker/src`, `ml-controller`, `tools`) using
`worker/domain-schemas/learning.sql`.

Outputs a deterministic, language-independent JSON document (`stockvision-pg-mirror-corpus-v1`)
containing:
  - `static_coverage`: Appendix A static DML translatability rate (target >= 90%) + `overrides`
    listing every static SQL statement that intentionally returns `unsupported`.
  - `cases`: comprehensive executable & negative cases covering A3, A8, A9, A10, ON CONFLICT,
    INSERT ... SELECT, JSON helpers, LIKE/GLOB regex escaping, all §10-4 injection vectors, and
    unsupported grammar constructs, with expected PostgreSQL `$1..$n` SQL, bound parameters, and
    expected post-execution table rows.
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

_SCAN_DIRS: tuple[str, ...] = ("worker/src", "ml-controller", "tools")
_SKIP_PATH_RE = re.compile(
    r"(\.test\.|/tests?/|_test\.py$|/test_|/fixtures/|/__tests__/|domain-migrations|/migrations/|\.d\.ts$|\.testSupport\.ts$|(^|/)worker-dist/|(^|/)node_modules/|(^|/)dist/|(^|/)__pycache__/)"
)
_VERB_PAT = re.compile(
    r"^\s*(?:WITH\b.*?)?(INSERT(?:\s+OR\s+(?:REPLACE|IGNORE|ABORT|FAIL|ROLLBACK))?\s+INTO|REPLACE\s+INTO|UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)\s+[\"`\[]?([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE | re.DOTALL,
)
_TS_STR_PAT = re.compile(
    r"`((?:\\.|[^`\\])*)`|'((?:\\.|[^'\\])*)'|\"((?:\\.|[^\"\\])*)\"",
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
    """Extract pure static SQL DML string literals from a TS/JS/MJS file."""
    txt = path.read_text(encoding="utf-8", errors="ignore")
    static_rows: list[dict[str, Any]] = []
    dynamic_count = 0
    for m in _TS_STR_PAT.finditer(txt):
        s = next(g for g in m.groups() if g is not None).strip()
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


def measure_static_coverage(
    repo_root: Path,
    schema: LearningSchemaCatalog,
    *,
    inventory_path: Path | None = None,
) -> dict[str, Any]:
    """Measure static translatability over Appendix A / S1-0 writer inventory."""
    tables = schema.table_names
    source_mode = "appendix_a_static_scan"
    target_files: list[Path] = []

    if inventory_path is not None and inventory_path.is_file():
        inv = json.loads(inventory_path.read_text(encoding="utf-8"))
        inv_rows = inv.get("rows") or inv.get("writers") or []
        seen_rel: set[str] = set()
        for row in inv_rows:
            rel = row.get("file") if isinstance(row, dict) else None
            if isinstance(rel, str) and rel not in seen_rel:
                cand = repo_root / rel
                if cand.is_file():
                    seen_rel.add(rel)
                    target_files.append(cand)
        if target_files:
            source_mode = "s1_0_inventory"
            target_files.sort()

    if not target_files:
        for d in _SCAN_DIRS:
            root_d = repo_root / d
            if not root_d.is_dir():
                continue
            for base, _, files in os.walk(root_d):
                for fname in sorted(files):
                    p = Path(base) / fname
                    rel = p.relative_to(repo_root).as_posix()
                    if not fname.endswith((".ts", ".py", ".mjs", ".js")):
                        continue
                    if _SKIP_PATH_RE.search(rel):
                        continue
                    target_files.append(p)
        target_files.sort()

    total_static = 0
    translatable = 0
    dynamic_templates = 0
    overrides: list[dict[str, Any]] = []

    for path in target_files:
        rel = path.relative_to(repo_root).as_posix()
        if path.suffix == ".py":
            rows, dyn = _extract_python_static_sql(path, tables)
        else:
            rows, dyn = _extract_ts_static_sql(path, tables)
        dynamic_templates += dyn
        for item in rows:
            total_static += 1
            no_str = re.sub(r"'(?:''|[^'])*'", "''", item["sql"])
            nparams = len(re.findall(r"\?\d*", no_str))
            dummy_params = [1] * nparams
            res = translate_dml(
                item["sql"],
                dummy_params,
                d1_meta={"last_row_id": 1, "changes": 1},
                schema=schema,
            )
            if res.status == "ok":
                translatable += 1
            else:
                overrides.append(
                    {
                        "file": rel,
                        "line": item["line"],
                        "verb": item["verb"],
                        "table": item["table"],
                        "reason": res.reason or "unsupported",
                    }
                )

    overrides.sort(key=lambda x: (x["file"], x["line"], x["table"]))
    rate = round(translatable / total_static, 4) if total_static > 0 else 0.0
    return {
        "source": source_mode,
        "total_static_statements": total_static,
        "translatable_count": translatable,
        "unsupported_count": len(overrides),
        "translatable_rate": rate,
        "dynamic_template_count": dynamic_templates,
        "overrides": overrides,
    }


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
        "expected_injected_identity": res.injected_identity,
        "expected_pg_statements": expected_pg_statements,
        "verify_table": verify_table,
        "verify_order_by": verify_order_by or [],
        "clock_columns": clock_columns or [],
        "expected_rows": expected_rows,
    }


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
            description="A8: bool->1/0, NaN->NULL, integral float->BIGINT, numeric string->BIGINT/REAL, int->TEXT",
            input_sql=(
                "INSERT INTO model_accuracy "
                "(id, stock_id, model_name, period, total_count, correct_count, accuracy, avg_price_error, last_updated) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
            ),
            input_params=[
                101,
                "2330",         # string -> BIGINT 2330
                12345,          # int -> TEXT '12345'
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
            case_id="a8_ifnull_scalar_max_min_round_cast",
            category="a8_types",
            description="A8: IFNULL->COALESCE, scalar MAX/MIN->GREATEST/LEAST, ROUND(..., 3), CAST(... AS REAL)",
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
                "SET accuracy = ROUND(MIN(1.0, MAX(0.0, CAST(correct_count AS REAL) / IFNULL(total_count, 1) * ?)), 3), "
                "avg_price_error = IFNULL(avg_price_error, ?) "
                "WHERE id = ?"
            ),
            input_params=[1.1111, 0.05, 201],
            verify_table="model_accuracy",
            verify_order_by=["id"],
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
    inventory_path: Path | None = None,
    schema: LearningSchemaCatalog | None = None,
) -> dict[str, Any]:
    cat = schema if schema is not None else default_learning_schema()
    learning_sql = (repo_root / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8")
    inv = inventory_path if inventory_path is not None else (
        DEFAULT_INVENTORY_PATH if DEFAULT_INVENTORY_PATH.is_file() else None
    )
    coverage = measure_static_coverage(repo_root, cat, inventory_path=inv)
    cases = build_golden_cases(cat, learning_sql)
    return {
        "schema_version": CORPUS_SCHEMA_VERSION,
        "target_schema": "learning",
        "static_coverage": coverage,
        "case_count": len(cases),
        "cases": cases,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build S1-1 language-independent PG mirror golden corpus JSON.")
    parser.add_argument("--repo-root", type=Path, default=REPO_ROOT)
    parser.add_argument("--inventory", type=Path, default=None, help="Optional S1-0 learning_writer_inventory.json path")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT_PATH)
    parser.add_argument("--check", action="store_true", help="Exit non-zero if --out differs from freshly built corpus")
    args = parser.parse_args(argv)

    doc = build_corpus_document(repo_root=args.repo_root, inventory_path=args.inventory)
    rendered = json.dumps(doc, indent=2, ensure_ascii=False) + "\n"

    if args.check:
        if not args.out.is_file() or args.out.read_text(encoding="utf-8") != rendered:
            sys.stderr.write(f"ERROR: golden corpus {args.out} is out of date; re-run build_pg_mirror_corpus.py\n")
            return 1
        sys.stdout.write(
            f"OK: {args.out} up-to-date (cases={doc['case_count']}, "
            f"static_translatable={doc['static_coverage']['translatable_count']}/"
            f"{doc['static_coverage']['total_static_statements']} "
            f"={doc['static_coverage']['translatable_rate']:.2%})\n"
        )
        return 0

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(rendered, encoding="utf-8")
    sys.stdout.write(
        f"Wrote {args.out} (cases={doc['case_count']}, "
        f"static_translatable={doc['static_coverage']['translatable_count']}/"
        f"{doc['static_coverage']['total_static_statements']} "
        f"={doc['static_coverage']['translatable_rate']:.2%}, "
        f"overrides={doc['static_coverage']['unsupported_count']})\n"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
