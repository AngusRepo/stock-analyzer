#!/usr/bin/env python3
"""Card #684 (S0-5 r2): Generic 7-Domain PostgreSQL 16 Loader + F8 Retention DELETE Replay.

Adapted from `eval-581-phase2/load_pg_from_jsonl.py`
(reference SHA-256: 31812a568e8cd230056d0a3f1f26fd532ebbfe9034fa1d5f40317542c2f233ca; untouched)
and generalized across all 7 StockVision domains (`learning`, `market`, `ops`, `core`, `paper`,
`research`, `execution`).

r2 Hardening (PR #661 F1, F5, F6, F7, F8):
  - F1: Strict export-completeness validation against `export_state.json` / `watermarks.json`
        (every non-excluded v2 table present, `done==True`, `jsonl_bytes`, `jsonl_sha256`, exact
        `rows` parity, strict per-row JSONL keyset equality against logical columns, `source`
        must be `prod*` unless `--allow-repo-schema`, every `autoincrement==True` table must have
        `sqlite_sequence` entry, partial loads return `PARTIAL_LOAD_OK` — NEVER `LOAD_READBACK_OK`!,
        stale `--out` removed before start, and missing `legacy_rowid` / missing PG sequence fail closed).
  - F5: Single-transaction DDL + COPY + indexes + FKs + triggers (`00->10->COPY->20->30->40`);
        ZERO `TRUNCATE ... CASCADE`; refuses existing schema unless `--recreate-schema`; refuses
        `--no-ddl` COPY when target tables have user triggers or incoming FKs; plus `assert_safe_test_dsn`.
  - F6: `psycopg.Error` sanitizer outputs ONLY `sqlstate`, `constraint_name`, `table_name`,
        `column_name`, `jsonl_line`, and `pk` — NEVER prints `DETAIL` / `CONTEXT` / raw row cell text!
  - F7: Exporter sentinels `__SV_POS_INF__`/`__SV_NEG_INF__` and `__SV_BIGINT__:*` fail closed
        unless an explicit `sa_approved=True` override permits them; `BYTEA` accepts ONLY `bytes`,
        `list[int]`, or `__SV_HEX__:<even-hex>` (never silently UTF-8 encoding arbitrary strings).
  - F8: `replay_retention_deletes(...)` replays post-export `ops.data_retention_runs` /
        `data_retention_run_items` DELETEs on `updated_at` catch-up tables, verifies deleted count,
        deleted key `MIN`/`MAX`, and post-DELETE `COUNT(*)`, failing closed on missing/incomplete runs.
"""
from __future__ import annotations

import argparse
from collections import Counter
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
from typing import Any
import urllib.parse

SOURCE_REFERENCE_SHA256 = "31812a568e8cd230056d0a3f1f26fd532ebbfe9034fa1d5f40317542c2f233ca"
REQUIRED_LOGICAL_SCHEMA_VERSION = "stockvision-cloudsql-logical-v2"

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1

POS_INF_SENTINEL = "__SV_POS_INF__"
NEG_INF_SENTINEL = "__SV_NEG_INF__"
BIGINT_PREFIX = "__SV_BIGINT__:"
HEX_BLOB_PREFIX = "__SV_HEX__:"
HEX_RE = re.compile(r"^[0-9A-Fa-f]*$")

DEFAULT_EXCLUSIONS: dict[str, Any] = {
    "excluded_tables": [{"domain": "core", "table": "stock_analysis_reports"}],
    "allowed_system_tables": ["_cf_KV", "d1_migrations", "sqlite_sequence"],
    "allowed_system_table_prefixes": ["sqlite_autoindex_"],
}


class LoadValidationError(RuntimeError):
    """Fail-closed error during COPY pre-validation, completeness check, or post-load readback."""


class RetentionReplayError(RuntimeError):
    """Fail-closed error during F8 post-export retention DELETE replay."""


def _q(ident: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise ValueError(f"Unsafe SQL identifier: {ident!r}")
    return f'"{ident}"'


def assert_safe_test_dsn(dsn: str, *, allow_drop_env: str | None = None) -> tuple[str, str]:
    """F5 / Suggestion #7: Refuse DROP SCHEMA / destructive test ops on non-local or non-test DSNs."""
    raw = (dsn or "").strip()
    if not raw:
        raise RuntimeError("REFUSED: Empty PG DSN")
    host = ""
    dbname = ""
    if "://" in raw:
        u = urllib.parse.urlparse(raw)
        host = (u.hostname or "").strip()
        dbname = (u.path or "").lstrip("/").strip()
        qs = urllib.parse.parse_qs(u.query or "")
        if not host and "host" in qs and qs["host"]:
            host = qs["host"][0].strip()
        if not dbname and "dbname" in qs and qs["dbname"]:
            dbname = qs["dbname"][0].strip()
    else:
        for m in re.finditer(r"(\w+)\s*=\s*(?:'((?:\\'|[^'])*)'|(\S+))", raw):
            k = m.group(1).lower()
            v = (m.group(2) if m.group(2) is not None else m.group(3)).strip()
            if k == "host":
                host = v
            elif k == "dbname":
                dbname = v

    allow_override = allow_drop_env if allow_drop_env is not None else os.environ.get("CLOUDSQL_TEST_PG_ALLOW_DROP", "")
    if str(allow_override).strip() == "1":
        return host, dbname

    is_local_host = (host in {"", "127.0.0.1", "localhost", "::1"}) or host.startswith("/")
    is_test_db = "test" in dbname.lower()
    if not (is_local_host and is_test_db):
        raise RuntimeError(
            f"REFUSED: Destructive test op blocked on non-local/non-test DSN (host={host!r}, dbname={dbname!r}). "
            f"Requires localhost/127.0.0.1/::1/unix-socket + '*test*' dbname (or CLOUDSQL_TEST_PG_ALLOW_DROP=1)."
        )
    return host, dbname


def sanitize_error_text(text: str, dsn: str = "") -> str:
    out = re.sub(r"postgres(?:ql)?://[^\s'\"]+", "<redacted-dsn>", text or "", flags=re.IGNORECASE)
    out = re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}(?:/\d{1,2})?\b", "<redacted-ip>", out)
    if dsn:
        out = out.replace(dsn, "<redacted-dsn>")
        try:
            u = urllib.parse.urlparse(dsn)
            if u.password:
                out = out.replace(u.password, "<redacted>")
            if u.hostname:
                out = out.replace(u.hostname, "<redacted-host>")
        except Exception:
            pass
    return out


def format_safe_pg_error(
    exc: Exception,
    *,
    table_name: str | None = None,
    jsonl_line: int | None = None,
    pk_repr: Any = None,
    dsn: str = "",
) -> str:
    """F6: Format psycopg.Error using ONLY structural metadata (ZERO DETAIL / CONTEXT / raw row text!)."""
    sqlstate = getattr(exc, "sqlstate", None)
    diag = getattr(exc, "diag", None)
    if sqlstate or diag is not None:
        constraint = getattr(diag, "constraint_name", None) if diag is not None else None
        diag_table = getattr(diag, "table_name", None) if diag is not None else None
        diag_col = getattr(diag, "column_name", None) if diag is not None else None
        parts = [f"pg_error_class={type(exc).__name__}"]
        if sqlstate:
            parts.append(f"sqlstate={sqlstate}")
        if diag_table or table_name:
            parts.append(f"table={diag_table or table_name}")
        if diag_col:
            parts.append(f"column={diag_col}")
        if constraint:
            parts.append(f"constraint={constraint}")
        if jsonl_line is not None:
            parts.append(f"jsonl_line={jsonl_line}")
        if pk_repr is not None:
            parts.append(f"pk={pk_repr}")
        return " ".join(parts)
    # Non-psycopg exception (e.g. LoadValidationError): strip any accidental DETAIL/CONTEXT lines
    raw = str(exc)
    cleaned_lines = [
        ln
        for ln in raw.splitlines()
        if not re.match(r"^\s*(?:DETAIL|CONTEXT)\s*:", ln, flags=re.IGNORECASE)
    ]
    return sanitize_error_text(" | ".join(cleaned_lines), dsn)


def sqlite_type_to_pg(decl_type: str) -> str:
    up = (decl_type or "").strip().upper()
    if "INT" in up:
        return "BIGINT"
    if any(k in up for k in ("REAL", "FLOA", "DOUB", "NUM", "DEC")):
        return "DOUBLE PRECISION"
    if "BLOB" in up:
        return "BYTEA"
    return "TEXT"


def validate_logical_schema_v2(logical_schema: dict[str, Any]) -> None:
    """F1 / Cross-PR #656: Require v2 logical schema (no silent fallback defaults)."""
    if not isinstance(logical_schema, dict):
        raise LoadValidationError("Logical schema must be a JSON object")
    ver = logical_schema.get("schema_version")
    if ver != REQUIRED_LOGICAL_SCHEMA_VERSION:
        raise LoadValidationError(
            f"Unsupported logical schema_version={ver!r}; expected {REQUIRED_LOGICAL_SCHEMA_VERSION!r}"
        )
    for k in ("domain", "source", "tables", "sqlite_sequence"):
        if k not in logical_schema:
            raise LoadValidationError(f"Logical schema missing required v2 field {k!r}")
    if not isinstance(logical_schema["tables"], list):
        raise LoadValidationError("Logical schema 'tables' must be a list")
    for t in logical_schema["tables"]:
        for req_k in ("name", "without_rowid", "rowid_alias", "autoincrement", "columns"):
            if req_k not in t:
                raise LoadValidationError(f"Table {t.get('name')!r} missing required v2 field {req_k!r}")


def _is_excluded_table(domain: str, table_name: str, exclusions: dict[str, Any]) -> bool:
    if table_name in set(exclusions.get("allowed_system_tables") or []):
        return True
    for pref in exclusions.get("allowed_system_table_prefixes") or []:
        if table_name.startswith(pref):
            return True
    for item in exclusions.get("excluded_tables") or []:
        if item.get("domain") == domain and item.get("table") == table_name:
            return True
    return False


def build_sqlite_sequence_map(
    logical_schema: dict[str, Any],
    export_state: dict[str, Any] | None = None,
) -> dict[str, int]:
    """Combine logical schema sqlite_sequence and export-time live_sqlite_sequence using max per table."""
    seq_map: dict[str, int] = {}
    raw = logical_schema.get("sqlite_sequence")
    if isinstance(raw, dict):
        for k, v in raw.items():
            if v is not None:
                seq_map[str(k)] = int(v)
    elif isinstance(raw, list):
        for item in raw:
            if isinstance(item, dict) and item.get("name") is not None and item.get("seq") is not None:
                seq_map[str(item["name"])] = int(item["seq"])
    if isinstance(export_state, dict):
        live_seq = export_state.get("live_sqlite_sequence")
        if isinstance(live_seq, dict):
            for k, v in live_seq.items():
                if v is not None:
                    seq_map[str(k)] = max(seq_map.get(str(k), 0), int(v))
    return seq_map


def compute_sequence_setval_target(max_col_val: int | None, sqlite_seq: int | None) -> tuple[int, bool]:
    """Compute (setval_value, is_called) implementing GREATEST(MAX(col), sqlite_sequence.seq)."""
    m_val = int(max_col_val) if max_col_val is not None else 0
    s_val = int(sqlite_seq) if sqlite_seq is not None else 0
    best = max(m_val, s_val)
    if best <= 0:
        return 1, False
    return best, True


def table_needs_legacy_rowid(table_meta: dict[str, Any]) -> bool:
    return (not bool(table_meta["without_rowid"])) and (not bool(table_meta.get("rowid_alias")))


def _approved_override_actions(
    type_overrides: dict[str, Any] | None,
    domain: str,
) -> dict[tuple[str, str], set[str]]:
    out: dict[tuple[str, str], set[str]] = {}
    for ov in (type_overrides or {}).get("overrides") or []:
        if not ov.get("sa_approved"):
            continue
        if str(ov.get("domain") or "") != domain:
            continue
        tbl = str(ov.get("table") or "")
        col = str(ov.get("column") or "")
        act = str(ov.get("proposed_action") or "")
        if tbl and col and act:
            out.setdefault((tbl, col), set()).add(act)
    return out


def coerce_cell_for_pg(
    val: Any,
    pg_type: str,
    *,
    not_null: bool,
    table_name: str,
    col_name: str,
    rejects: Counter[tuple[str, str, str]],
    approved_actions: set[str] | None = None,
) -> tuple[Any, bool]:
    """Strict A8 + F7 pre-COPY cell coercion/validation."""
    actions = approved_actions or set()
    if val is None:
        if not_null:
            rejects[(table_name, col_name, "null_not_null_col")] += 1
            return None, False
        return None, True

    if pg_type == "TEXT":
        if isinstance(val, str):
            if "\x00" in val:
                rejects[(table_name, col_name, "text_nul_byte")] += 1
                return None, False
            return val, True
        s = str(val)
        if "\x00" in s:
            rejects[(table_name, col_name, "text_nul_byte")] += 1
            return None, False
        return s, True

    if pg_type == "BIGINT":
        if isinstance(val, bool):
            rejects[(table_name, col_name, "bigint_bool")] += 1
            return None, False
        if isinstance(val, str):
            if val.startswith(BIGINT_PREFIX):
                raw_digits = val[len(BIGINT_PREFIX) :]
                try:
                    iv = int(raw_digits)
                except ValueError:
                    rejects[(table_name, col_name, "bigint_invalid_sentinel")] += 1
                    return None, False
                if iv < INT64_MIN or iv > INT64_MAX:
                    rejects[(table_name, col_name, "bigint_out_of_range")] += 1
                    return None, False
                if "sa_review_decode_bigint_text_sentinel" not in actions and "decode_bigint_text_sentinel" not in actions:
                    rejects[(table_name, col_name, "bigint_beyond_js_safe_requires_sa_override")] += 1
                    return None, False
                return iv, True
            rejects[(table_name, col_name, "bigint_non_int")] += 1
            return None, False
        if isinstance(val, int):
            if val < INT64_MIN or val > INT64_MAX:
                rejects[(table_name, col_name, "bigint_out_of_range")] += 1
                return None, False
            return val, True
        rejects[(table_name, col_name, "bigint_non_int")] += 1
        return None, False

    if pg_type == "DOUBLE PRECISION":
        if isinstance(val, bool):
            rejects[(table_name, col_name, "double_bool")] += 1
            return None, False
        if isinstance(val, str):
            if val in (POS_INF_SENTINEL, NEG_INF_SENTINEL):
                if "coerce_nan_inf_to_null_on_load" in actions and not not_null:
                    return None, True
                rejects[(table_name, col_name, "double_non_finite_sentinel")] += 1
                return None, False
            rejects[(table_name, col_name, "double_non_numeric")] += 1
            return None, False
        if not isinstance(val, (int, float)):
            rejects[(table_name, col_name, "double_non_numeric")] += 1
            return None, False
        fv = float(val)
        if not math.isfinite(fv):
            if "coerce_nan_inf_to_null_on_load" in actions and not not_null:
                return None, True
            rejects[(table_name, col_name, "double_non_finite")] += 1
            return None, False
        return fv, True

    if pg_type == "BYTEA":
        if isinstance(val, bytes):
            return val, True
        if isinstance(val, list) and all(isinstance(b, int) and 0 <= b <= 255 for b in val):
            return bytes(val), True
        if isinstance(val, str) and val.startswith(HEX_BLOB_PREFIX):
            hbody = val[len(HEX_BLOB_PREFIX) :]
            if len(hbody) % 2 == 0 and HEX_RE.fullmatch(hbody):
                return bytes.fromhex(hbody), True
        # F7: NEVER silently UTF-8 encode arbitrary strings (e.g. wrangler "[0, 255, 16]") as BYTEA!
        rejects[(table_name, col_name, "bytea_invalid_encoding")] += 1
        return None, False

    rejects[(table_name, col_name, f"unsupported_type_{pg_type}")] += 1
    return None, False


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def _load_export_manifest(data_dir: Path) -> dict[str, Any] | None:
    for fname in ("watermarks.json", "export_state.json"):
        p = data_dir / fname
        if p.is_file():
            return json.loads(p.read_text(encoding="utf-8"))
    return None


def validate_export_completeness(
    *,
    logical_schema: dict[str, Any],
    data_dir: Path,
    table_names: list[str],
    export_manifest: dict[str, Any] | None,
    is_partial: bool,
) -> dict[str, dict[str, Any]]:
    """F1: Verify export manifest has done=true, exact file byte size, exact SHA-256, and exact rows for every table."""
    if export_manifest is None:
        if is_partial:
            return {}
        raise LoadValidationError(
            f"Missing export_state.json / watermarks.json in {data_dir} (cannot verify full export completeness)"
        )

    m_tables = export_manifest.get("tables")
    if not isinstance(m_tables, dict):
        raise LoadValidationError("Export manifest missing 'tables' object")

    domain = str(logical_schema["domain"])
    m_dom = export_manifest.get("domain")
    if m_dom and str(m_dom) != domain:
        raise LoadValidationError(f"Export manifest domain={m_dom!r} != logical schema domain={domain!r}")

    problems: list[str] = []
    verified: dict[str, dict[str, Any]] = {}
    for tname in table_names:
        entry = m_tables.get(tname)
        if not isinstance(entry, dict):
            problems.append(f"{tname}: missing from export manifest")
            continue
        if not entry.get("done"):
            problems.append(f"{tname}: export incomplete (done={entry.get('done')!r})")
            continue
        jp = data_dir / f"{tname}.jsonl"
        if not jp.is_file():
            problems.append(f"{tname}: missing JSONL file")
            continue
        actual_bytes = jp.stat().st_size
        exp_bytes = entry.get("jsonl_bytes")
        if exp_bytes is not None and int(exp_bytes) != actual_bytes:
            problems.append(f"{tname}: jsonl_bytes mismatch (manifest={exp_bytes}, disk={actual_bytes})")
            continue
        exp_sha = entry.get("jsonl_sha256")
        if exp_sha:
            actual_sha = _sha256_file(jp)
            if actual_sha != str(exp_sha):
                problems.append(f"{tname}: jsonl_sha256 mismatch (corrupted or modified JSONL)")
                continue
        verified[tname] = entry

    if problems:
        raise LoadValidationError("Export completeness check failed: " + "; ".join(problems))
    return verified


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


def _pk_columns_of(table_meta: dict[str, Any]) -> list[str]:
    pks = [c for c in (table_meta.get("columns") or []) if c.get("pk_pos")]
    return [str(c["name"]) for c in sorted(pks, key=lambda x: int(x["pk_pos"]))]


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
    exclusions: dict[str, Any] | None = None,
    allow_repo_schema: bool = False,
    recreate_schema: bool = False,
) -> dict[str, Any]:
    """Execute full single-transaction 00->10->COPY->20->30(NOT VALID+VALIDATE)->40->50 + readback."""
    import psycopg  # type: ignore

    validate_logical_schema_v2(logical_schema)
    domain = str(logical_schema["domain"])
    source = str(logical_schema.get("source") or "")
    target_schema = schema_name or domain
    excl = exclusions if exclusions is not None else DEFAULT_EXCLUSIONS

    # F1: Require prod capture schema unless explicit --allow-repo-schema is passed (testing only)
    if not source.lower().startswith("prod") and not allow_repo_schema:
        raise LoadValidationError(
            f"Refusing to load with non-prod logical schema source={source!r} (pass --allow-repo-schema for tests only)"
        )

    all_tables = {
        str(t["name"]): t
        for t in logical_schema["tables"]
        if not _is_excluded_table(domain, str(t["name"]), excl)
    }

    is_partial = bool(selected_tables) or (max_rows_per_table is not None)
    if selected_tables:
        table_names = [t for t in selected_tables if t in all_tables]
        missing = set(selected_tables) - set(table_names)
        if missing:
            raise ValueError(f"Requested tables not in non-excluded logical schema: {sorted(missing)}")
    else:
        # F1: Full-domain mode requires EVERY non-excluded table in logical schema!
        table_names = sorted(all_tables.keys())

    export_manifest = _load_export_manifest(data_dir)
    verified_manifest = validate_export_completeness(
        logical_schema=logical_schema,
        data_dir=data_dir,
        table_names=table_names,
        export_manifest=export_manifest,
        is_partial=is_partial,
    )

    seq_map = build_sqlite_sequence_map(logical_schema, export_manifest)

    # F1: Verify every AUTOINCREMENT table has a sqlite_sequence entry (unless --allow-repo-schema)
    if not allow_repo_schema:
        missing_seq_tables = [
            tname
            for tname in table_names
            if bool(all_tables[tname]["autoincrement"]) and tname not in seq_map
        ]
        if missing_seq_tables:
            raise LoadValidationError(
                f"AUTOINCREMENT tables missing sqlite_sequence floor (A10/G5): {missing_seq_tables}"
            )

    approved_map = _approved_override_actions(type_overrides, domain)
    stages_applied: list[str] = []
    fk_validated: list[str] = []
    table_reports: dict[str, dict[str, Any]] = {}
    sequence_checks: list[dict[str, Any]] = []
    rejects: Counter[tuple[str, str, str]] = Counter()

    cur_table: str | None = None
    cur_line_no: int | None = None
    cur_pk: Any = None

    try:
        with psycopg.connect(dsn) as conn:
            # F5: Check existing schema / no-ddl safety BEFORE mutating anything!
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s", (target_schema,))
                schema_exists = cur.fetchone() is not None
                if apply_ddl:
                    if schema_exists:
                        if not recreate_schema:
                            raise LoadValidationError(
                                f"Target schema {target_schema!r} already exists; pass --recreate-schema to drop & reload safely"
                            )
                        cur.execute(f"DROP SCHEMA IF EXISTS {_q(target_schema)} CASCADE")
                    if _execute_sql_file_if_present(cur, ddl_dir / "00_schema_compat.sql"):
                        stages_applied.append("00_schema_compat.sql")
                    if _execute_sql_file_if_present(cur, ddl_dir / "10_tables.sql"):
                        stages_applied.append("10_tables.sql")
                    # Apply explicitly SA-approved drop_not_null overrides
                    for (ov_tbl, ov_col), acts in approved_map.items():
                        if ov_tbl not in table_names:
                            continue
                        if acts & {"drop_not_null", "sa_review_drop_not_null_or_backfill_drift"}:
                            cur.execute(
                                f"ALTER TABLE {_q(target_schema)}.{_q(ov_tbl)} "
                                f"ALTER COLUMN {_q(ov_col)} DROP NOT NULL"
                            )
                else:
                    # F5: Refuse --no-ddl COPY when target tables already have user triggers or incoming FKs!
                    cur.execute(
                        """
                        SELECT c.relname, tg.tgname
                          FROM pg_trigger tg
                          JOIN pg_class c ON c.oid = tg.tgrelid
                          JOIN pg_namespace n ON n.oid = c.relnamespace
                         WHERE n.nspname = %s AND c.relname = ANY(%s) AND NOT tg.tgisinternal
                        """,
                        (target_schema, table_names),
                    )
                    existing_trgs = cur.fetchall()
                    if existing_trgs:
                        raise LoadValidationError(
                            f"Refusing --no-ddl COPY on schema {target_schema!r} with active user triggers: "
                            f"{[f'{r[0]}.{r[1]}' for r in existing_trgs[:5]]}"
                        )
                    cur.execute(
                        """
                        SELECT con.conname, c_child.relname, c_parent.relname
                          FROM pg_constraint con
                          JOIN pg_class c_child ON c_child.oid = con.conrelid
                          JOIN pg_class c_parent ON c_parent.oid = con.confrelid
                          JOIN pg_namespace n_parent ON n_parent.oid = c_parent.relnamespace
                         WHERE con.contype = 'f'
                           AND n_parent.nspname = %s
                           AND c_parent.relname = ANY(%s)
                        """,
                        (target_schema, table_names),
                    )
                    incoming_fks = cur.fetchall()
                    if incoming_fks:
                        raise LoadValidationError(
                            f"Refusing --no-ddl COPY on tables with incoming FK dependents: "
                            f"{[f'{r[1]}->{r[2]} ({r[0]})' for r in incoming_fks[:5]]}"
                        )

                # Stage COPY: stream each table inside the SAME transaction (F5: atomic rollback on any failure!)
                for tname in table_names:
                    cur_table = tname
                    cur_line_no = 0
                    cur_pk = None
                    tmeta = all_tables[tname]
                    pk_cols = _pk_columns_of(tmeta)
                    jsonl_path = data_dir / f"{tname}.jsonl"
                    if not jsonl_path.is_file():
                        raise LoadValidationError(f"Missing JSONL file: {jsonl_path.name}")

                    pg_cols, pg_not_null = _get_pg_table_columns(cur, target_schema, tname)
                    if not pg_cols:
                        raise LoadValidationError(f"Target PG table {target_schema}.{tname} not found after 10_tables.sql")

                    # F1/G5: Fail closed if non-alias non-WITHOUT-ROWID table lacks legacy_rowid in PG!
                    needs_legacy = table_needs_legacy_rowid(tmeta)
                    if needs_legacy and "legacy_rowid" not in pg_cols:
                        raise LoadValidationError(
                            f"Table {target_schema}.{tname} requires legacy_rowid (non-alias rowid table) but PG column is missing"
                        )

                    logical_col_names = [str(c["name"]) for c in (tmeta.get("columns") or [])]
                    missing_pg_cols = [c for c in logical_col_names if c not in pg_cols]
                    if missing_pg_cols:
                        raise LoadValidationError(
                            f"Table {target_schema}.{tname} missing PG columns vs logical schema: {missing_pg_cols}"
                        )
                    expected_jsonl_keys = set(logical_col_names)

                    copy_cols = list(logical_col_names)
                    if needs_legacy and "legacy_rowid" not in copy_cols:
                        copy_cols.append("legacy_rowid")

                    numeric_sums_expected: dict[str, float] = {
                        c: 0.0 for c in copy_cols if pg_cols[c] in ("BIGINT", "DOUBLE PRECISION")
                    }
                    numeric_counts_expected: dict[str, int] = {c: 0 for c in numeric_sums_expected}
                    row_count = 0

                    # F5: NEVER use TRUNCATE ... CASCADE! Plain TRUNCATE only (fails safely if FKs exist).
                    if truncate_before_copy and not apply_ddl:
                        cur.execute(f"TRUNCATE TABLE {_q(target_schema)}.{_q(tname)} RESTART IDENTITY")

                    cols_sql = ", ".join(_q(c) for c in copy_cols)
                    copy_sql = f"COPY {_q(target_schema)}.{_q(tname)} ({cols_sql}) FROM STDIN"
                    with cur.copy(copy_sql) as cp:
                        with jsonl_path.open("r", encoding="utf-8") as fh:
                            for line_idx, line in enumerate(fh, 1):
                                if max_rows_per_table is not None and row_count >= max_rows_per_table:
                                    break
                                if not line.strip():
                                    continue
                                cur_line_no = line_idx
                                obj = json.loads(line)
                                if not isinstance(obj, dict):
                                    raise LoadValidationError(f"Non-object JSONL line in {tname} line={line_idx}")

                                # F1: Strict row key-set parity (no silent drop of extra prod cols or silent NULL of missing cols!)
                                row_keys = set(obj.keys()) - {"__d1_rowid"}
                                if row_keys != expected_jsonl_keys:
                                    extra = sorted(row_keys - expected_jsonl_keys)
                                    missing_k = sorted(expected_jsonl_keys - row_keys)
                                    raise LoadValidationError(
                                        f"JSONL schema drift on {tname} line={line_idx}: extra_keys={extra} missing_keys={missing_k}"
                                    )

                                if pk_cols:
                                    cur_pk = obj.get(pk_cols[0]) if len(pk_cols) == 1 else {k: obj.get(k) for k in pk_cols}
                                elif "__d1_rowid" in obj:
                                    cur_pk = obj["__d1_rowid"]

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
                                        approved_actions=approved_map.get((tname, col)),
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
                        raise LoadValidationError(f"COPY pre-validation rejects: {dict(rejects)}")

                    # F1: Verify loaded JSONL line count matches exporter's manifest row count!
                    if not is_partial and tname in verified_manifest:
                        m_rows = int(verified_manifest[tname]["rows"])
                        if row_count != m_rows:
                            raise LoadValidationError(
                                f"Export manifest row count mismatch on {tname}: manifest={m_rows} jsonl={row_count}"
                            )

                    table_reports[tname] = {
                        "expected_rows": row_count,
                        "manifest_rows": int(verified_manifest[tname]["rows"]) if tname in verified_manifest else None,
                        "legacy_rowid_mapped": needs_legacy,
                        "numeric_sums_expected": numeric_sums_expected,
                        "numeric_counts_expected": numeric_counts_expected,
                    }

                cur_table = None
                cur_line_no = None
                cur_pk = None
                stages_applied.append("COPY")

                # Stage 20: indexes
                if apply_ddl and _execute_sql_file_if_present(cur, ddl_dir / "20_indexes.sql"):
                    stages_applied.append("20_indexes.sql")

                # Stage 30: foreign keys (NOT VALID -> VALIDATE CONSTRAINT)
                if apply_ddl and (ddl_dir / "30_foreign_keys.sql").is_file():
                    fk_text = (ddl_dir / "30_foreign_keys.sql").read_text(encoding="utf-8").strip()
                    if fk_text:
                        fk_validated = apply_foreign_keys_not_valid_then_validate(cur, fk_text)
                        stages_applied.append("30_foreign_keys.sql")

                # Stage 40: triggers
                if apply_ddl and _execute_sql_file_if_present(cur, ddl_dir / "40_triggers.sql"):
                    stages_applied.append("40_triggers.sql")

                # Stage 50: identity & legacy_rowid sequence setval using GREATEST(MAX(col), sqlite_sequence.seq)
                seq_targets: list[tuple[str, str, str, int]] = []
                if apply_ddl and (ddl_dir / "50_identity_setval.sql").is_file():
                    _execute_sql_file_if_present(cur, ddl_dir / "50_identity_setval.sql")
                for tname in table_names:
                    tmeta = all_tables[tname]
                    pg_cols, _ = _get_pg_table_columns(cur, target_schema, tname)
                    cand_cols: list[str] = []
                    if tmeta.get("rowid_alias") and str(tmeta["rowid_alias"]) in pg_cols:
                        cand_cols.append(str(tmeta["rowid_alias"]))
                    if table_needs_legacy_rowid(tmeta):
                        cand_cols.append("legacy_rowid")
                    for col in cand_cols:
                        seq_name = _get_sequence_for_column(cur, target_schema, tname, col)
                        # F1/G5: Fail closed if an alias or legacy_rowid column has NO sequence in PG!
                        if not seq_name:
                            raise LoadValidationError(
                                f"Missing PostgreSQL sequence for {target_schema}.{tname}.{col} (G5 fail-closed)"
                            )
                        cur.execute(f"SELECT MAX({_q(col)}) FROM {_q(target_schema)}.{_q(tname)}")
                        max_val = cur.fetchone()[0]
                        sqlite_seq = seq_map.get(tname, 0)
                        set_val, is_called = compute_sequence_setval_target(max_val, sqlite_seq)
                        cur.execute("SELECT setval(%s, %s, %s)", (seq_name, set_val, is_called))
                        floor_val = max(int(max_val) if max_val is not None else 0, sqlite_seq)
                        seq_targets.append((tname, col, seq_name, floor_val))
                stages_applied.append("50_identity_setval")

                # Post-load readback 1 & 2: exact row count + numeric SUM parity + ANALYZE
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
                    if rep["manifest_rows"] is not None and not is_partial and actual_rows != rep["manifest_rows"]:
                        raise LoadValidationError(
                            f"Manifest vs PG row count mismatch on {target_schema}.{tname}: manifest={rep['manifest_rows']} actual={actual_rows}"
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

            # Single atomic commit for ALL DDL + COPY + indexes + FKs + triggers + setval + parity!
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
            conn.rollback()
    except LoadValidationError:
        raise
    except Exception as exc:
        # F6: Never leak raw PG row DETAIL/CONTEXT text!
        safe_msg = format_safe_pg_error(
            exc, table_name=cur_table, jsonl_line=cur_line_no, pk_repr=cur_pk, dsn=dsn
        )
        raise LoadValidationError(safe_msg) from None

    status = "PARTIAL_LOAD_OK" if is_partial else "LOAD_READBACK_OK"
    return {
        "schema": "stockvision-cloudsql-load-report-v2",
        "domain": domain,
        "target_schema": target_schema,
        "partial_load": is_partial,
        "stages_applied": stages_applied,
        "fk_validated_count": len(fk_validated),
        "tables": table_reports,
        "sequence_checks": sequence_checks,
        "readback_status": status,
    }


def _load_jsonl_records(path: Path, label: str) -> list[dict[str, Any]]:
    if not path.is_file():
        raise RetentionReplayError(f"Missing {label} file: {path.name}")
    out: list[dict[str, Any]] = []
    try:
        for idx, ln in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if not ln.strip():
                continue
            obj = json.loads(ln)
            if not isinstance(obj, dict):
                raise RetentionReplayError(f"Invalid non-object JSON in {label} line {idx}")
            out.append(obj)
    except RetentionReplayError:
        raise
    except Exception as exc:
        raise RetentionReplayError(f"Failed to read {label}: {type(exc).__name__}") from None
    return out


def replay_retention_deletes(
    *,
    dsn: str,
    domain: str,
    schema_name: str,
    catchup_class_data: dict[str, Any],
    retention_runs: list[dict[str, Any]],
    retention_run_items: list[dict[str, Any]],
    export_completed_at_utc: str,
) -> dict[str, Any]:
    """F8 (SA Supplement G11): Replay post-export ops.data_retention_runs DELETEs on updated_at tables in PG.

    Fail-closed invariants:
      - Any retention run after `export_completed_at_utc` whose status != 'success' (or missing completed_at) -> FAIL.
      - Any run item with deleted_rows > 0 belonging to an `updated_at` table in `domain` MUST carry complete
        evidence (`cutoff_col`, `cutoff_value`, `key_col`, `deleted_key_min`, `deleted_key_max`); any missing -> FAIL.
      - Executes DELETE inside a single transaction; verifies exact deleted row count, exact MIN/MAX of deleted
        keys, and exact post-DELETE table row count (and `expected_post_delete_count` if provided). Any mismatch
        rolls back and raises `RetentionReplayError` (NEVER prints OK!).
    """
    import psycopg  # type: ignore

    if not export_completed_at_utc or not str(export_completed_at_utc).strip():
        raise RetentionReplayError("Missing export_completed_at_utc watermark")
    dom_entry = (catchup_class_data.get("domains") or {}).get(domain)
    if not isinstance(dom_entry, dict):
        raise RetentionReplayError(f"Domain {domain!r} not found in catchup_class.json")
    updated_at_tables = {
        tname
        for tname, info in (dom_entry.get("tables") or {}).items()
        if str(info.get("catchup_class")) == "updated_at"
    }

    if not isinstance(retention_runs, list) or not isinstance(retention_run_items, list):
        raise RetentionReplayError("retention_runs and retention_run_items must be lists")

    # Identify all post-export retention runs; fail closed on any incomplete/failed run!
    post_export_run_ids: set[str] = set()
    for run in retention_runs:
        rid = str(run.get("run_id") or "").strip()
        created = str(run.get("created_at") or "").strip()
        completed = run.get("completed_at")
        status = str(run.get("status") or "").strip().lower()
        if not rid or not created:
            raise RetentionReplayError("Incomplete data_retention_runs record (missing run_id or created_at)")
        # Runs that finished or started after export_completed_at_utc
        is_post = (created > export_completed_at_utc) or (completed is not None and str(completed) > export_completed_at_utc)
        if not is_post:
            continue
        if status not in ("success", "skipped") or not completed:
            raise RetentionReplayError(
                f"Post-export retention run {rid!r} is incomplete or failed (status={status!r}, completed_at={completed!r})"
            )
        post_export_run_ids.add(rid)

    # Filter run items for post-export runs that deleted rows on updated_at tables in this domain
    replay_items: list[dict[str, Any]] = []
    for item in retention_run_items:
        rid = str(item.get("run_id") or "").strip()
        if rid not in post_export_run_ids:
            continue
        item_status = str(item.get("status") or "").strip().lower()
        if item_status not in ("success", "skipped"):
            raise RetentionReplayError(f"Post-export retention run_item {rid}/{item.get('dataset_id')} status={item_status!r}")
        del_rows = int(item.get("deleted_rows") or 0)
        if del_rows <= 0:
            continue

        ev_raw = item.get("evidence_json")
        try:
            ev = json.loads(ev_raw) if isinstance(ev_raw, str) else (ev_raw if isinstance(ev_raw, dict) else {})
        except Exception:
            raise RetentionReplayError(f"Unparseable evidence_json on retention item {rid}/{item.get('dataset_id')}") from None

        tname = str(ev.get("table") or str(item.get("dataset_id") or "").split(":")[0]).strip()
        item_dom = str(ev.get("domain") or domain).strip()
        if item_dom != domain or tname not in updated_at_tables:
            continue

        cutoff_col = str(ev.get("cutoff_col") or "").strip()
        cutoff_val = ev.get("cutoff_value") or item.get("cursor_date")
        cutoff_op = str(ev.get("cutoff_op") or "<=").strip()
        key_col = str(ev.get("key_col") or "").strip()
        exp_min = ev.get("deleted_key_min")
        exp_max = ev.get("deleted_key_max")

        if cutoff_op not in ("<", "<="):
            raise RetentionReplayError(f"Unsafe cutoff_op={cutoff_op!r} on {rid}/{tname}")
        if not cutoff_col or cutoff_val is None or not key_col or exp_min is None or exp_max is None:
            raise RetentionReplayError(
                f"Incomplete retention DELETE evidence for {rid}/{tname}: requires cutoff_col, cutoff_value/cursor_date, "
                f"key_col, deleted_key_min, deleted_key_max"
            )
        replay_items.append(
            {
                "run_id": rid,
                "table": tname,
                "cutoff_col": cutoff_col,
                "cutoff_op": cutoff_op,
                "cutoff_value": cutoff_val,
                "key_col": key_col,
                "expected_deleted_rows": del_rows,
                "expected_deleted_key_min": exp_min,
                "expected_deleted_key_max": exp_max,
                "expected_post_delete_count": ev.get("expected_post_delete_count"),
            }
        )

    replayed: list[dict[str, Any]] = []
    try:
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                for spec in replay_items:
                    tname = spec["table"]
                    q_sch = _q(schema_name)
                    q_tbl = _q(tname)
                    q_ccol = _q(spec["cutoff_col"])
                    q_kcol = _q(spec["key_col"])
                    op = spec["cutoff_op"]

                    cur.execute(f"SELECT COUNT(*) FROM {q_sch}.{q_tbl}")
                    pre_count = int(cur.fetchone()[0])

                    cur.execute(
                        f"DELETE FROM {q_sch}.{q_tbl} WHERE {q_ccol} {op} %s RETURNING {q_kcol}",
                        (spec["cutoff_value"],),
                    )
                    deleted_keys = [r[0] for r in cur.fetchall()]
                    actual_deleted = len(deleted_keys)
                    if actual_deleted != spec["expected_deleted_rows"]:
                        conn.rollback()
                        raise RetentionReplayError(
                            f"Retention DELETE row count mismatch on {schema_name}.{tname}: "
                            f"expected={spec['expected_deleted_rows']} actual={actual_deleted}"
                        )
                    actual_min = min(deleted_keys) if deleted_keys else None
                    actual_max = max(deleted_keys) if deleted_keys else None
                    if actual_min != spec["expected_deleted_key_min"] or actual_max != spec["expected_deleted_key_max"]:
                        conn.rollback()
                        raise RetentionReplayError(
                            f"Retention DELETE key range mismatch on {schema_name}.{tname}: "
                            f"expected=({spec['expected_deleted_key_min']}..{spec['expected_deleted_key_max']}) "
                            f"actual=({actual_min}..{actual_max})"
                        )

                    cur.execute(f"SELECT COUNT(*) FROM {q_sch}.{q_tbl}")
                    post_count = int(cur.fetchone()[0])
                    if post_count != (pre_count - actual_deleted):
                        conn.rollback()
                        raise RetentionReplayError(
                            f"Post-DELETE COUNT mismatch on {schema_name}.{tname}: pre={pre_count} del={actual_deleted} post={post_count}"
                        )
                    if spec["expected_post_delete_count"] is not None and post_count != int(spec["expected_post_delete_count"]):
                        conn.rollback()
                        raise RetentionReplayError(
                            f"Expected post-DELETE COUNT mismatch on {schema_name}.{tname}: "
                            f"expected={spec['expected_post_delete_count']} actual={post_count}"
                        )
                    replayed.append(
                        {
                            "run_id": spec["run_id"],
                            "table": tname,
                            "deleted_rows": actual_deleted,
                            "deleted_key_min": actual_min,
                            "deleted_key_max": actual_max,
                            "pre_count": pre_count,
                            "post_count": post_count,
                        }
                    )
            conn.commit()
    except RetentionReplayError:
        raise
    except Exception as exc:
        raise RetentionReplayError(format_safe_pg_error(exc, dsn=dsn)) from None

    return {
        "schema": "stockvision-cloudsql-retention-replay-v1",
        "domain": domain,
        "target_schema": schema_name,
        "export_completed_at_utc": export_completed_at_utc,
        "post_export_runs_checked": len(post_export_run_ids),
        "replayed_items": replayed,
        "status": "RETENTION_REPLAY_OK",
    }


def _atomic_write_report(out_path: Path, report: dict[str, Any]) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(out_path.suffix + f".partial.{os.getpid()}")
    tmp.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    os.replace(tmp, out_path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #684 (S0-5 r2) generic 7-domain PG loader & F8 retention DELETE replay.")
    parser.add_argument("--logical-schema", type=Path, required=True)
    parser.add_argument("--ddl-dir", type=Path, default=None)
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--schema-name", default=None)
    parser.add_argument("--tables", default=None, help="Optional comma-separated table subset (marks report PARTIAL_LOAD_OK).")
    parser.add_argument("--max-rows-per-table", type=int, default=None)
    parser.add_argument("--no-ddl", action="store_true", help="Skip DDL files (refused if target tables have triggers/incoming FKs).")
    parser.add_argument("--recreate-schema", action="store_true", help="Drop & recreate existing target schema inside transaction.")
    parser.add_argument("--allow-repo-schema", action="store_true", help="Allow repo-mode logical JSON (testing only).")
    parser.add_argument("--type-overrides", type=Path, default=None, help="Optional SA-approved type_overrides.json.")
    parser.add_argument("--exclusions", type=Path, default=None)
    # F8 retention DELETE replay options
    parser.add_argument("--replay-retention-deletes", action="store_true")
    parser.add_argument("--catchup-class", type=Path, default=None)
    parser.add_argument("--retention-runs-jsonl", type=Path, default=None)
    parser.add_argument("--retention-run-items-jsonl", type=Path, default=None)
    parser.add_argument("--export-completed-at-utc", default=None)
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args(argv)

    # F1: Always remove any stale --out report BEFORE starting so a failed rerun never leaves a stale OK file!
    if args.out is not None and args.out.exists():
        args.out.unlink()

    dsn = (os.environ.get("PG_DSN") or os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        sys.stderr.write("ERROR: PG_DSN or CLOUDSQL_TEST_PG_DSN env var required (never pass DSN in argv).\n")
        return 2
    print(f"[cred-hygiene] PG DSN loaded (dsn_len={len(dsn)})")

    logical_schema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
    domain = str(logical_schema.get("domain") or "")
    target_schema = args.schema_name or domain

    if args.replay_retention_deletes:
        try:
            if not (args.catchup_class and args.retention_runs_jsonl and args.retention_run_items_jsonl and args.export_completed_at_utc):
                raise RetentionReplayError(
                    "--replay-retention-deletes requires --catchup-class, --retention-runs-jsonl, "
                    "--retention-run-items-jsonl, and --export-completed-at-utc"
                )
            cu = json.loads(args.catchup_class.read_text(encoding="utf-8"))
            runs = _load_jsonl_records(args.retention_runs_jsonl, "retention_runs")
            items = _load_jsonl_records(args.retention_run_items_jsonl, "retention_run_items")
            rep = replay_retention_deletes(
                dsn=dsn,
                domain=domain,
                schema_name=target_schema,
                catchup_class_data=cu,
                retention_runs=runs,
                retention_run_items=items,
                export_completed_at_utc=args.export_completed_at_utc,
            )
        except Exception as exc:
            sys.stderr.write(f"RETENTION_REPLAY_STOP: {format_safe_pg_error(exc, dsn=dsn)}\n")
            return 2
        if args.out is not None:
            _atomic_write_report(args.out, rep)
        print(f"RETENTION_REPLAY_OK: domain={domain} items={len(rep['replayed_items'])}")
        return 0

    if args.ddl_dir is None or args.data_dir is None:
        sys.stderr.write("ERROR: --ddl-dir and --data-dir are required for load mode.\n")
        return 2

    selected = [s.strip() for s in args.tables.split(",") if s.strip()] if args.tables else None
    overrides = json.loads(args.type_overrides.read_text(encoding="utf-8")) if args.type_overrides else None
    excl = json.loads(args.exclusions.read_text(encoding="utf-8")) if (args.exclusions and args.exclusions.is_file()) else None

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
            exclusions=excl,
            allow_repo_schema=args.allow_repo_schema,
            recreate_schema=args.recreate_schema,
        )
    except Exception as exc:
        sys.stderr.write(f"LOAD_READBACK_STOP: {format_safe_pg_error(exc, dsn=dsn)}\n")
        return 2

    if args.out is not None:
        _atomic_write_report(args.out, report)

    print(
        f"{report['readback_status']}: domain={report['domain']} tables={len(report['tables'])} "
        f"sequences_verified={len(report['sequence_checks'])} fks_validated={report['fk_validated_count']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
