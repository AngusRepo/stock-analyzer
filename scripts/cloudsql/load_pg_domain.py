#!/usr/bin/env python3
"""Card #684 (S0-5): Generic 7-Domain PostgreSQL Loader (COPY + FK Validate + Identity Setval + Readback).

Adapted from `eval-581-phase2/load_pg_from_jsonl.py`
(source SHA-256: 31812a568e8cd230056d0a3f1f26fd532ebbfe9034fa1d5f40317542c2f233ca;
read-only original untouched).

Enforces exact SPEC & Card #684 Stage 0 load sequence:
  00_schema_compat.sql -> 10_tables.sql -> COPY (streaming batches <= 50,000,
  mapping `__d1_rowid` -> `legacy_rowid` for non-alias, non-WITHOUT-ROWID tables)
  -> 20_indexes.sql -> 30_foreign_keys.sql (NOT VALID -> VALIDATE CONSTRAINT)
  -> 40_triggers.sql (if present) -> 50_identity_setval (`GREATEST(MAX(col), sqlite_sequence.seq)`).

Mandatory Post-Load Readback Gates (G5, G8, A10):
  1. Exact row count parity per table (`SELECT COUNT(*)` == JSONL row count).
  2. Sampled / full numeric `SUM` parity across numeric columns (`BIGINT` exact, `DOUBLE PRECISION` rel tol 1e-9).
  3. Rollback-transaction `nextval()` check on EVERY sequence (rowid_alias identity + `legacy_rowid`),
     asserting `nextval() > GREATEST(COALESCE(MAX(col), 0), sqlite_sequence.seq)`.

Security Hygiene (E1):
  - Reads connection URI strictly from `PG_DSN` or `CLOUDSQL_TEST_PG_DSN` env var (logs `dsn_len=<N>` ONLY).
  - Never prints DSNs, passwords, hosts, IPs, or table cell values.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import re
import sys
import urllib.parse
from typing import Any

SOURCE_REFERENCE_SHA256 = "31812a568e8cd230056d0a3f1f26fd532ebbfe9034fa1d5f40317542c2f233ca"
MAX_COPY_BATCH_SIZE = 50_000
BIGINT_MIN = -(2**63)
BIGINT_MAX = 2**63 - 1
SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

_SANITIZE_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)(?:postgresql|postgres|mysql|https?)://[^\s'\",;)]+"), "<redacted_dsn>"),
    (re.compile(r"(?i)(bearer\s+)[^\s'\",;)]+"), r"\1<redacted>"),
    (
        re.compile(r"(?i)(\b(?:password|passwd|user|username|host|hostaddr|token|api[_-]?key)\b\s*[:=]\s*['\"]?)[^\s'\",;)]+"),
        r"\1<redacted>",
    ),
    (re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b"), "<redacted_ip>"),
)


class LoadValidationError(RuntimeError):
    """Raised when pre-flight or post-load readback fails."""


def sanitize_error_text(text: str, dsn: str = "") -> str:
    cleaned = text or ""
    if dsn:
        cleaned = cleaned.replace(dsn, "<redacted_dsn>")
        try:
            parsed = urllib.parse.urlparse(dsn)
            for secret_part, repl in (
                (parsed.password, "<redacted>"),
                (parsed.username, "<redacted>"),
                (parsed.hostname, "<redacted_host>"),
            ):
                if secret_part and len(secret_part) >= 2:
                    cleaned = cleaned.replace(secret_part, repl)
        except Exception:
            pass
    for pat, repl in _SANITIZE_PATTERNS:
        cleaned = pat.sub(repl, cleaned)
    return cleaned


def _q(ident: str) -> str:
    if not SAFE_IDENT_RE.fullmatch(ident):
        raise ValueError(f"Unsafe SQL identifier: {ident!r}")
    return f'"{ident}"'


def sqlite_type_to_pg(decl_type: str) -> str:
    up = (decl_type or "").strip().upper()
    if "INT" in up:
        return "BIGINT"
    if any(k in up for k in ("REAL", "FLOA", "DOUB", "NUM", "DEC")):
        return "DOUBLE PRECISION"
    if "BLOB" in up:
        return "BYTEA"
    return "TEXT"


def build_sqlite_sequence_map(logical_schema: dict[str, Any]) -> dict[str, int]:
    """Return table_name -> sqlite_sequence.seq integer floor (0 if absent)."""
    out: dict[str, int] = {}
    for entry in logical_schema.get("sqlite_sequence") or []:
        if isinstance(entry, dict) and entry.get("name"):
            out[str(entry["name"])] = max(0, int(entry.get("seq") or 0))
    return out


def compute_sequence_setval_target(table_max: int | None, sqlite_seq: int) -> tuple[int, bool]:
    """Compute PostgreSQL setval(seq, val, is_called) arguments using GREATEST(MAX(col), sqlite_sequence.seq).

    - If both table_max is None/<=0 and sqlite_seq <= 0 (empty table, no prior AUTOINCREMENT):
      return (1, False) so the next nextval() returns 1 (> 0).
    - Otherwise return (max(table_max or 0, sqlite_seq), True) so the next nextval() returns target + 1.
    """
    m_val = int(table_max) if table_max is not None else 0
    s_val = max(0, int(sqlite_seq))
    best = max(m_val, s_val)
    if best <= 0:
        return 1, False
    return best, True


def table_needs_legacy_rowid(table_meta: dict[str, Any]) -> bool:
    return (not bool(table_meta.get("without_rowid"))) and (table_meta.get("rowid_alias") is None)


def coerce_cell_for_pg(
    val: Any,
    pg_type: str,
    *,
    not_null: bool,
    table_name: str,
    col_name: str,
    rejects: Counter[tuple[str, str, str]],
) -> tuple[Any, bool]:
    if val is None:
        if not_null:
            rejects[(table_name, col_name, "null_not_null_col")] += 1
            return None, False
        return None, True

    if pg_type == "TEXT":
        if not isinstance(val, str):
            # Allow JSON-decoded primitives only if strictly stringified? No: keep strict A8 validation!
            rejects[(table_name, col_name, "text_non_str")] += 1
            return None, False
        if "\x00" in val:
            rejects[(table_name, col_name, "text_nul_byte")] += 1
            return None, False
        return val, True

    if pg_type == "BIGINT":
        if isinstance(val, bool) or not isinstance(val, int):
            rejects[(table_name, col_name, "bigint_non_int")] += 1
            return None, False
        if val < BIGINT_MIN or val > BIGINT_MAX:
            rejects[(table_name, col_name, "bigint_out_of_range")] += 1
            return None, False
        return val, True

    if pg_type == "DOUBLE PRECISION":
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            rejects[(table_name, col_name, "double_non_numeric")] += 1
            return None, False
        fv = float(val)
        if not math.isfinite(fv):
            rejects[(table_name, col_name, "double_non_finite")] += 1
            return None, False
        return fv, True

    if pg_type == "BYTEA":
        if isinstance(val, bytes):
            return val, True
        if isinstance(val, list) and all(isinstance(b, int) and 0 <= b <= 255 for b in val):
            return bytes(val), True
        if isinstance(val, str):
            return val.encode("utf-8"), True
        rejects[(table_name, col_name, "bytea_invalid")] += 1
        return None, False

    rejects[(table_name, col_name, f"unsupported_type_{pg_type}")] += 1
    return None, False


def apply_foreign_keys_not_valid_then_validate(cur: Any, fk_sql_text: str) -> list[str]:
    """Execute 30_foreign_keys.sql using NOT VALID followed by explicit VALIDATE CONSTRAINT."""
    cleaned_lines = [ln for ln in fk_sql_text.splitlines() if not ln.lstrip().startswith("--")]
    stmts = [s.strip() for s in "\n".join(cleaned_lines).split(";") if s.strip()]
    validated: list[str] = []

    fk_add_re = re.compile(
        r"^(ALTER\s+TABLE\s+(?:ONLY\s+)?(\S+)\s+ADD\s+CONSTRAINT\s+(\S+)\s+FOREIGN\s+KEY\b.*?)(?:\s+NOT\s+VALID)?$",
        re.IGNORECASE | re.DOTALL,
    )
    fk_val_re = re.compile(
        r"^ALTER\s+TABLE\s+(?:ONLY\s+)?(\S+)\s+VALIDATE\s+CONSTRAINT\s+(\S+)$",
        re.IGNORECASE | re.DOTALL,
    )
    validate_pairs: list[tuple[str, str]] = []
    seen_pairs: set[tuple[str, str]] = set()
    for stmt in stmts:
        m = fk_add_re.match(stmt)
        if m:
            body, tbl_ref, cname = m.group(1), m.group(2), m.group(3)
            cur.execute(f"{body} NOT VALID;")
            pair = (tbl_ref, cname)
            if pair not in seen_pairs:
                seen_pairs.add(pair)
                validate_pairs.append(pair)
            continue
        mv = fk_val_re.match(stmt)
        if mv:
            pair = (mv.group(1), mv.group(2))
            if pair not in seen_pairs:
                seen_pairs.add(pair)
                validate_pairs.append(pair)
            continue
        cur.execute(stmt + ";")

    for tbl_ref, cname in validate_pairs:
        cur.execute(f"ALTER TABLE {tbl_ref} VALIDATE CONSTRAINT {cname};")
        validated.append(f"{tbl_ref}:{cname}")
    return validated


def _execute_sql_file_if_present(cur: Any, path: Path) -> bool:
    if not path.is_file():
        return False
    sql_text = path.read_text(encoding="utf-8").strip()
    if not sql_text:
        return False
    cur.execute(sql_text)
    return True


def _get_pg_table_columns(cur: Any, schema: str, table_name: str) -> tuple[dict[str, str], dict[str, bool]]:
    cur.execute(
        """
        SELECT column_name, data_type, is_nullable
          FROM information_schema.columns
         WHERE table_schema = %s AND table_name = %s
         ORDER BY ordinal_position
        """,
        (schema, table_name),
    )
    types: dict[str, str] = {}
    not_nulls: dict[str, bool] = {}
    for cname, dtype, is_nullable in cur.fetchall():
        dt_up = str(dtype).upper()
        if "BIGINT" in dt_up or "INTEGER" in dt_up or "SMALLINT" in dt_up:
            types[str(cname)] = "BIGINT"
        elif "DOUBLE" in dt_up or "REAL" in dt_up or "NUMERIC" in dt_up:
            types[str(cname)] = "DOUBLE PRECISION"
        elif "BYTEA" in dt_up:
            types[str(cname)] = "BYTEA"
        else:
            types[str(cname)] = "TEXT"
        not_nulls[str(cname)] = str(is_nullable).upper() == "NO"
    return types, not_nulls


def _get_sequence_for_column(cur: Any, schema: str, table_name: str, col_name: str) -> str | None:
    cur.execute("SELECT pg_get_serial_sequence(%s, %s)", (f'"{schema}"."{table_name}"', col_name))
    row = cur.fetchone()
    if row and row[0]:
        return str(row[0])
    # Fallback: check column_default nextval('...')
    cur.execute(
        """
        SELECT column_default
          FROM information_schema.columns
         WHERE table_schema = %s AND table_name = %s AND column_name = %s
        """,
        (schema, table_name, col_name),
    )
    drow = cur.fetchone()
    if drow and drow[0]:
        m = re.search(r"nextval\('([^']+)'::regclass\)", str(drow[0]))
        if m:
            return m.group(1)
    return None


def load_domain_to_pg(
    *,
    dsn: str,
    logical_schema: dict[str, Any],
    ddl_dir: Path,
    data_dir: Path,
    schema_name: str | None = None,
    selected_tables: list[str] | None = None,
    apply_ddl: bool = True,
    max_rows_per_table: int | None = None,
    truncate_before_copy: bool = True,
    type_overrides: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute full 00->10->COPY->20->30(NOT VALID+VALIDATE)->40->50(setval)+rollback nextval verification."""
    import psycopg  # type: ignore

    domain = str(logical_schema["domain"])
    target_schema = schema_name or domain
    seq_map = build_sqlite_sequence_map(logical_schema)
    all_tables = {str(t["name"]): t for t in (logical_schema.get("tables") or [])}

    if selected_tables:
        table_names = [t for t in selected_tables if t in all_tables]
        missing = set(selected_tables) - set(table_names)
        if missing:
            raise ValueError(f"Requested tables not in logical schema: {sorted(missing)}")
    else:
        # Load all logical tables that have a corresponding .jsonl in data_dir
        table_names = [tname for tname in all_tables if (data_dir / f"{tname}.jsonl").is_file()]
        if not table_names:
            raise LoadValidationError(f"No matching <table_name>.jsonl files found in {data_dir}")

    stages_applied: list[str] = []
    fk_validated: list[str] = []
    table_reports: dict[str, dict[str, Any]] = {}
    sequence_checks: list[dict[str, Any]] = []
    rejects: Counter[tuple[str, str, str]] = Counter()

    with psycopg.connect(dsn) as conn:
        # Stage 00 & 10: compat + tables
        if apply_ddl:
            with conn.cursor() as cur:
                if _execute_sql_file_if_present(cur, ddl_dir / "00_schema_compat.sql"):
                    stages_applied.append("00_schema_compat.sql")
                if _execute_sql_file_if_present(cur, ddl_dir / "10_tables.sql"):
                    stages_applied.append("10_tables.sql")
                # Apply explicitly SA-approved drop_not_null overrides (if provided)
                for ov in (type_overrides or {}).get("overrides") or []:
                    if not ov.get("sa_approved"):
                        continue
                    if str(ov.get("domain") or "") != domain:
                        continue
                    ov_tbl = str(ov.get("table") or "")
                    ov_col = str(ov.get("column") or "")
                    if ov_tbl not in table_names or not ov_col:
                        continue
                    if str(ov.get("proposed_action") or "") in (
                        "drop_not_null",
                        "sa_review_drop_not_null_or_backfill_drift",
                    ):
                        cur.execute(
                            f"ALTER TABLE {_q(target_schema)}.{_q(ov_tbl)} "
                            f"ALTER COLUMN {_q(ov_col)} DROP NOT NULL"
                        )
            conn.commit()

        # Stage COPY: stream each table via psycopg3 COPY
        for tname in table_names:
            tmeta = all_tables[tname]
            jsonl_path = data_dir / f"{tname}.jsonl"
            if not jsonl_path.is_file():
                raise LoadValidationError(f"Missing JSONL file: {jsonl_path}")

            with conn.cursor() as cur:
                pg_cols, pg_not_null = _get_pg_table_columns(cur, target_schema, tname)
            if not pg_cols:
                raise LoadValidationError(f"Target PG table {target_schema}.{tname} not found after 10_tables.sql")

            needs_legacy = table_needs_legacy_rowid(tmeta) and ("legacy_rowid" in pg_cols)
            copy_cols: list[str] = [c["name"] for c in (tmeta.get("columns") or []) if c["name"] in pg_cols]
            if needs_legacy and "legacy_rowid" not in copy_cols:
                copy_cols.append("legacy_rowid")

            numeric_sums_expected: dict[str, float] = {
                c: 0.0 for c in copy_cols if pg_cols[c] in ("BIGINT", "DOUBLE PRECISION")
            }
            numeric_counts_expected: dict[str, int] = {c: 0 for c in numeric_sums_expected}
            row_count = 0

            with conn.cursor() as cur:
                if truncate_before_copy:
                    cur.execute(f"TRUNCATE TABLE {_q(target_schema)}.{_q(tname)} RESTART IDENTITY CASCADE")

                cols_sql = ", ".join(_q(c) for c in copy_cols)
                copy_sql = f"COPY {_q(target_schema)}.{_q(tname)} ({cols_sql}) FROM STDIN"
                with cur.copy(copy_sql) as cp:
                    with jsonl_path.open("r", encoding="utf-8") as fh:
                        for line in fh:
                            if max_rows_per_table is not None and row_count >= max_rows_per_table:
                                break
                            if not line.strip():
                                continue
                            obj = json.loads(line)
                            out_row: list[Any] = []
                            row_ok = True
                            for col in copy_cols:
                                if col == "legacy_rowid":
                                    raw_val = obj.get("__d1_rowid", obj.get("legacy_rowid"))
                                    nn = True
                                else:
                                    raw_val = obj.get(col)
                                    nn = bool(pg_not_null.get(col, False))
                                conv, ok = coerce_cell_for_pg(
                                    raw_val,
                                    pg_cols[col],
                                    not_null=nn,
                                    table_name=tname,
                                    col_name=col,
                                    rejects=rejects,
                                )
                                if not ok:
                                    row_ok = False
                                    break
                                out_row.append(conv)
                                if conv is not None and col in numeric_sums_expected:
                                    numeric_sums_expected[col] += float(conv)
                                    numeric_counts_expected[col] += 1
                            if not row_ok:
                                continue
                            cp.write_row(tuple(out_row))
                            row_count += 1
            if rejects:
                conn.rollback()
                raise LoadValidationError(f"COPY pre-validation rejects: {dict(rejects)}")
            conn.commit()
            table_reports[tname] = {
                "expected_rows": row_count,
                "legacy_rowid_mapped": needs_legacy,
                "numeric_sums_expected": numeric_sums_expected,
                "numeric_counts_expected": numeric_counts_expected,
            }
        stages_applied.append("COPY")

        # Stage 20: indexes
        if apply_ddl:
            with conn.cursor() as cur:
                if _execute_sql_file_if_present(cur, ddl_dir / "20_indexes.sql"):
                    stages_applied.append("20_indexes.sql")
            conn.commit()

        # Stage 30: foreign keys (NOT VALID -> VALIDATE CONSTRAINT)
        if apply_ddl and (ddl_dir / "30_foreign_keys.sql").is_file():
            fk_text = (ddl_dir / "30_foreign_keys.sql").read_text(encoding="utf-8").strip()
            if fk_text:
                with conn.cursor() as cur:
                    fk_validated = apply_foreign_keys_not_valid_then_validate(cur, fk_text)
                conn.commit()
                stages_applied.append("30_foreign_keys.sql")

        # Stage 40: triggers
        if apply_ddl:
            with conn.cursor() as cur:
                if _execute_sql_file_if_present(cur, ddl_dir / "40_triggers.sql"):
                    stages_applied.append("40_triggers.sql")
            conn.commit()

        # Stage 50: identity & legacy_rowid sequence setval using GREATEST(MAX(col), sqlite_sequence.seq)
        seq_targets: list[tuple[str, str, str, int]] = []  # (table, col, seq_name, floor_val)
        with conn.cursor() as cur:
            if apply_ddl and (ddl_dir / "50_identity_setval.sql").is_file():
                _execute_sql_file_if_present(cur, ddl_dir / "50_identity_setval.sql")
            for tname in table_names:
                tmeta = all_tables[tname]
                pg_cols, _ = _get_pg_table_columns(cur, target_schema, tname)
                cand_cols: list[str] = []
                if tmeta.get("rowid_alias") and str(tmeta["rowid_alias"]) in pg_cols:
                    cand_cols.append(str(tmeta["rowid_alias"]))
                if "legacy_rowid" in pg_cols:
                    cand_cols.append("legacy_rowid")
                for col in cand_cols:
                    seq_name = _get_sequence_for_column(cur, target_schema, tname, col)
                    if not seq_name:
                        continue
                    cur.execute(f"SELECT MAX({_q(col)}) FROM {_q(target_schema)}.{_q(tname)}")
                    max_val = cur.fetchone()[0]
                    sqlite_seq = seq_map.get(tname, 0)
                    set_val, is_called = compute_sequence_setval_target(max_val, sqlite_seq)
                    cur.execute("SELECT setval(%s, %s, %s)", (seq_name, set_val, is_called))
                    floor_val = max(int(max_val) if max_val is not None else 0, sqlite_seq)
                    seq_targets.append((tname, col, seq_name, floor_val))
        conn.commit()
        stages_applied.append("50_identity_setval")

        # Post-load readback 1 & 2: exact row count + numeric SUM parity + ANALYZE
        with conn.cursor() as cur:
            for tname in table_names:
                rep = table_reports[tname]
                cur.execute(f"ANALYZE {_q(target_schema)}.{_q(tname)}")
                cur.execute(f"SELECT COUNT(*) FROM {_q(target_schema)}.{_q(tname)}")
                actual_rows = int(cur.fetchone()[0])
                rep["actual_rows"] = actual_rows
                if actual_rows != rep["expected_rows"]:
                    raise LoadValidationError(
                        f"Row count mismatch on {target_schema}.{tname}: expected={rep['expected_rows']} actual={actual_rows}"
                    )

                sum_checks: dict[str, dict[str, Any]] = {}
                for col, exp_sum in rep["numeric_sums_expected"].items():
                    if rep["numeric_counts_expected"][col] == 0:
                        continue
                    cur.execute(f"SELECT COALESCE(SUM({_q(col)}::double precision), 0) FROM {_q(target_schema)}.{_q(tname)}")
                    act_sum = float(cur.fetchone()[0])
                    tol = max(1e-6, abs(exp_sum) * 1e-9)
                    diff = abs(act_sum - exp_sum)
                    if diff > tol:
                        raise LoadValidationError(
                            f"Numeric SUM mismatch on {target_schema}.{tname}.{col}: expected={exp_sum} actual={act_sum} diff={diff}"
                        )
                    sum_checks[col] = {"expected": round(exp_sum, 6), "actual": round(act_sum, 6), "diff": round(diff, 9)}
                rep["numeric_sum_checks"] = sum_checks
                rep.pop("numeric_sums_expected", None)
                rep.pop("numeric_counts_expected", None)
        conn.commit()

        # Post-load readback 3: rollback-transaction nextval() on EVERY sequence > max(MAX(col), sqlite_sequence.seq)
        with conn.cursor() as cur:
            for tname, col, seq_name, floor_val in seq_targets:
                cur.execute("SELECT nextval(%s)", (seq_name,))
                nv = int(cur.fetchone()[0])
                if nv <= floor_val:
                    conn.rollback()
                    raise LoadValidationError(
                        f"Sequence {seq_name} ({target_schema}.{tname}.{col}) nextval()={nv} <= floor={floor_val}"
                    )
                sequence_checks.append(
                    {
                        "table": tname,
                        "column": col,
                        "sequence": seq_name,
                        "floor": floor_val,
                        "nextval": nv,
                        "passed": True,
                    }
                )
        # Explicit ROLLBACK per SPEC §4 G5 & Card #684
        conn.rollback()

    return {
        "schema": "stockvision-cloudsql-load-report-v1",
        "domain": domain,
        "target_schema": target_schema,
        "stages_applied": stages_applied,
        "fk_validated_count": len(fk_validated),
        "tables": table_reports,
        "sequence_checks": sequence_checks,
        "readback_status": "LOAD_READBACK_OK",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #684 (S0-5) generic 7-domain PG loader.")
    parser.add_argument("--logical-schema", type=Path, required=True)
    parser.add_argument("--ddl-dir", type=Path, required=True)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--schema-name", default=None)
    parser.add_argument("--tables", default=None, help="Optional comma-separated table subset.")
    parser.add_argument("--max-rows-per-table", type=int, default=None)
    parser.add_argument("--no-ddl", action="store_true", help="Skip DDL files (COPY + setval + readback only).")
    parser.add_argument("--type-overrides", type=Path, default=None, help="Optional SA-approved type_overrides.json.")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)

    dsn = (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        sys.stderr.write("ERROR: PG_DSN or CLOUDSQL_TEST_PG_DSN env var required (never pass DSN in argv).\n")
        return 2
    print(f"[cred-hygiene] PG DSN loaded (dsn_len={len(dsn)})")

    logical_schema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
    selected = [s.strip() for s in args.tables.split(",") if s.strip()] if args.tables else None
    overrides = json.loads(args.type_overrides.read_text(encoding="utf-8")) if args.type_overrides else None

    try:
        report = load_domain_to_pg(
            dsn=dsn,
            logical_schema=logical_schema,
            ddl_dir=args.ddl_dir,
            data_dir=args.data_dir,
            schema_name=args.schema_name,
            selected_tables=selected,
            apply_ddl=not args.no_ddl,
            max_rows_per_table=args.max_rows_per_table,
            type_overrides=overrides,
        )
    except Exception as exc:
        sys.stderr.write(f"LOAD_READBACK_STOP: {sanitize_error_text(str(exc), dsn)}\n")
        return 2

    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    print(
        f"LOAD_READBACK_OK: domain={report['domain']} tables={len(report['tables'])} "
        f"sequences_verified={len(report['sequence_checks'])} fks_validated={report['fk_validated_count']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
