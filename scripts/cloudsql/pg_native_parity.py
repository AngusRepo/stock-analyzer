#!/usr/bin/env python3
"""Card #953 (P0, Deliverable 4): Local SQLite vs PostgreSQL 16 Row-by-Row & Column-by-Column Parity Tool.

SPEC: output/cloudsql-pg-native-cutover-20261225/SPEC.md §4 & §規則

Canonical Comparison Rules (zero loose-threshold hiding):
  1. schema: Exact column count and exact ordered column names.
  2. row_count: Exact row count match (`len(sqlite_rows) == len(pg_rows)`).
  3. null_and_types: Strict NULL (`None` != `""` != `0` != `False`) and strict type family
     checks (int vs str = FAIL; PG Decimal matches SQLite int iff exact integral value or
     SQLite float under floats rule; PG bool vs SQLite 0/1 fails unless declared in `boolean_columns`).
  4. floats: Exact IEEE-754 equality (`sv == pv`) by default. `NaN == NaN` only when both are NaN
     (`NaN` vs `None`/`0.0` = FAIL); `±Inf` exact sign match. For columns explicitly listed in
     `aggregate_float_columns`, max relative error is strictly `4 * sys.float_info.epsilon`
     (~8.88e-16, pure IEEE-754 summation rounding — never loose tolerances like 1e-6).
  5. timestamps_and_dates: Stored date/timestamp TEXT uses exact string match. Server-generated
     clock columns explicitly listed in `clock_columns` (`CURRENT_TIMESTAMP`, `datetime('now')`,
     `strftime(..., 'now')`) must match exact UTC ISO-8601 format (`YYYY-MM-DD HH:MM:SS`,
     `YYYY-MM-DDTHH:MM:SS.fffZ`, or `YYYY-MM-DD`) AND stay within execution skew `<= 2.0s`.
     Native PG datetime values must be timezone-aware UTC (naive datetime = FAIL).
  6. ordering: Strict returned row order `0..N-1` (`ordered=True` default). `ordered=False`
     is allowed only when explicitly opted in, uses a deterministic type-tagged canonical sort,
     and records an `unordered_query_warning`.
  7. json: Columns listed in `json_columns` are strictly parsed (`parse_constant` rejects
     NaN/Infinity) and compared for deep type-preserving structural equality (`True != 1`,
     object key-order independent, array order strict). Non-JSON columns require exact string match.
  8. financial_redaction (SPEC §規則): When `redact_values=True` (or when a case targets
     financial/accounting tables such as `broker_execution_*`, `risk_audit_log`, `paper_*`),
     diff reports output ONLY row counts, row index, column names, and diff codes — NEVER
     dollar amounts, prices, share quantities, or raw cell values.
"""
from __future__ import annotations

import datetime as dt
import decimal
import hashlib
import json
import math
import re
import sqlite3
import sys
import tempfile
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Sequence

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

PARITY_RULES: dict[str, str] = {
    "schema": "Exact column count and exact ordered column names.",
    "row_count": "Exact row count parity; any extra or missing row fails.",
    "null_and_types": (
        "Strict NULL (None != '' != 0 != False); strict type parity: PG Decimal vs SQLite "
        "int/float FAILS (forces explicit ::bigint / ::double precision in PG SQL); int vs float "
        "FAILS; int vs str FAILS; PG bool vs SQLite 0/1 FAILS unless column is in boolean_columns."
    ),
    "empty_and_write_verify": (
        "Zero-row results on both sides FAIL unless allow_empty=True is explicitly declared; "
        "every write case MUST provide verify_d1_sql/verify_pg_sql or verify_full_row_table."
    ),
    "floats": (
        "Exact IEEE-754 equality (a == b) by default; NaN == NaN only; +/-Inf exact sign; "
        "aggregate_float_columns allow at most 4*sys.float_info.epsilon (~8.88e-16) IEEE-754 rounding."
    ),
    "timestamps_and_dates": (
        "Exact string equality for stored timestamps/dates; server-clock columns in clock_columns "
        "must match strict UTC ISO-8601 format and execution skew <= 2.0s."
    ),
    "ordering": (
        "Strict row index order 0..N-1 by default (ordered=True). Unordered comparison requires "
        "explicit ordered=False, uses deterministic canonical sorting, and emits a warning."
    ),
    "json": (
        "Columns in json_columns are strictly parsed (rejecting NaN/Infinity) and compared for "
        "deep type-preserving JSON equality (object keys order-independent, arrays order-strict)."
    ),
    "financial_redaction": (
        "Financial/accounting tables emit ONLY row counts, row index, column names, and diff "
        "codes; raw values and amounts are never printed."
    ),
}

FINANCIAL_TABLE_PREFIXES: tuple[str, ...] = (
    "broker_execution_",
    "risk_audit_log",
    "paper_",
    "realized_pnl",
)

_UTC_SEC_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
_UTC_ISO_MS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$")
_UTC_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_MAX_AGGREGATE_FLOAT_REL_TOL = 4.0 * sys.float_info.epsilon
_CLOCK_MAX_SKEW_SECONDS = 2.0


@dataclass(frozen=True)
class ParityDiff:
    diff_code: str
    row_index: int | None
    column: str | None
    detail: str


@dataclass(frozen=True)
class ParityReport:
    case_id: str
    ok: bool
    sqlite_row_count: int
    pg_row_count: int
    columns: tuple[str, ...]
    diffs: tuple[ParityDiff, ...] = ()
    warnings: tuple[str, ...] = ()
    redacted: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "case_id": self.case_id,
            "ok": self.ok,
            "sqlite_row_count": self.sqlite_row_count,
            "pg_row_count": self.pg_row_count,
            "columns": list(self.columns),
            "redacted": self.redacted,
            "warnings": list(self.warnings),
            "diffs": [
                {
                    "diff_code": d.diff_code,
                    "row_index": d.row_index,
                    "column": d.column,
                    "detail": d.detail,
                }
                for d in self.diffs
            ],
        }


@dataclass(frozen=True)
class ParityCase:
    case_id: str
    domain: str
    direction: Literal["read", "write"]
    d1_sql: str
    pg_sql: str
    params: tuple[Any, ...] = ()
    verify_d1_sql: str | None = None
    verify_pg_sql: str | None = None
    verify_params: tuple[Any, ...] = ()
    verify_full_row_table: str | None = None
    verify_full_row_order_by: str | None = None
    ordered: bool = True
    order_by_columns: tuple[str, ...] = ()
    allow_empty: bool = False
    clock_columns: tuple[str, ...] = ()
    json_columns: tuple[str, ...] = ()
    boolean_columns: tuple[str, ...] = ()
    aggregate_float_columns: tuple[str, ...] = ()
    redact_values: bool = False
    check_rowcount: bool = True


def compute_dual_sql_sha(d1_sql: str, pg_sql: str) -> str:
    """Deterministic SHA-256 over a `(d1_sql, pg_sql)` pair (SPEC concurrency rule #7)."""
    payload = json.dumps({"d1_sql": d1_sql, "pg_sql": pg_sql}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def write_parity_sha_lockfile(lock_path: Path, entries: dict[str, tuple[str, str]]) -> dict[str, str]:
    """Write live-verified statement_id -> SHA-256 lockfile for offline CI verification."""
    digests = {sid: compute_dual_sql_sha(d1, pg) for sid, (d1, pg) in sorted(entries.items())}
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.write_text(json.dumps({"schema_version": 1, "statements": digests}, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return digests


def verify_parity_sha_lockfile(lock_path: Path, entries: dict[str, tuple[str, str]]) -> list[str]:
    """Return list of mismatches between live-verified SHA lockfile and current SQL pairs."""
    if not lock_path.exists():
        return [f"lockfile_missing:{lock_path}"]
    raw = json.loads(lock_path.read_text(encoding="utf-8"))
    expected = raw.get("statements") if isinstance(raw, dict) else None
    if not isinstance(expected, dict):
        return ["lockfile_invalid_shape"]
    actual = {sid: compute_dual_sql_sha(d1, pg) for sid, (d1, pg) in sorted(entries.items())}
    errors: list[str] = []
    for sid in sorted(set(expected) - set(actual)):
        errors.append(f"stale_lock_entry:{sid}")
    for sid in sorted(set(actual) - set(expected)):
        errors.append(f"unverified_statement:{sid}")
    for sid in sorted(set(actual) & set(expected)):
        if actual[sid] != expected[sid]:
            errors.append(f"sha_drift:{sid}")
    return errors


def should_redact_sql(sql: str) -> bool:
    low = (sql or "").lower()
    return any(pref in low for pref in FINANCIAL_TABLE_PREFIXES)


def _reject_json_constant(token: str) -> Any:
    raise ValueError(f"non_standard_json_constant:{token}")


def _parse_strict_json(val: Any) -> tuple[bool, Any]:
    if isinstance(val, (dict, list)):
        return True, val
    if not isinstance(val, str):
        return False, None
    try:
        parsed = json.loads(val, parse_constant=_reject_json_constant)
        return True, parsed
    except Exception:
        return False, None


def _json_deep_equal(a: Any, b: Any) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is bool and type(b) is bool and a is b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if math.isnan(a) or math.isnan(b):
            return False
        return float(a) == float(b)
    if type(a) is not type(b):
        return False
    if isinstance(a, list):
        return len(a) == len(b) and all(_json_deep_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, dict):
        if a.keys() != b.keys():
            return False
        return all(_json_deep_equal(a[k], b[k]) for k in a.keys())
    return a == b


def _parse_utc_clock_value(val: Any) -> tuple[str | None, dt.datetime | None]:
    if isinstance(val, dt.datetime):
        if val.tzinfo is None:
            return None, None
        return "datetime", val.astimezone(dt.timezone.utc)
    if isinstance(val, dt.date):
        return "date", dt.datetime(val.year, val.month, val.day, tzinfo=dt.timezone.utc)
    if not isinstance(val, str):
        return None, None
    if _UTC_ISO_MS_RE.match(val):
        fmt = "%Y-%m-%dT%H:%M:%S.%fZ" if "." in val else "%Y-%m-%dT%H:%M:%SZ"
        return "iso_z", dt.datetime.strptime(val, fmt).replace(tzinfo=dt.timezone.utc)
    if _UTC_SEC_RE.match(val):
        return "sqlite_sec", dt.datetime.strptime(val, "%Y-%m-%d %H:%M:%S").replace(tzinfo=dt.timezone.utc)
    if _UTC_DATE_RE.match(val):
        return "date", dt.datetime.strptime(val, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
    return None, None


def _normalize_pg_scalar(val: Any) -> Any:
    if isinstance(val, memoryview):
        return bytes(val)
    return val


def _canonical_sort_key(row: Sequence[Any]) -> tuple[tuple[int, Any], ...]:
    key: list[tuple[int, Any]] = []
    for raw in row:
        v = _normalize_pg_scalar(raw)
        if v is None:
            key.append((0, ""))
        elif isinstance(v, bool):
            key.append((1, int(v)))
        elif isinstance(v, decimal.Decimal):
            if v.is_nan():
                key.append((2, (1, 0.0)))
            else:
                key.append((2, (0, float(v))))
        elif isinstance(v, (int, float)):
            if isinstance(v, float) and math.isnan(v):
                key.append((2, (1, 0.0)))
            else:
                key.append((2, (0, float(v))))
        elif isinstance(v, bytes):
            key.append((3, v))
        elif isinstance(v, (dt.datetime, dt.date)):
            key.append((4, v.isoformat()))
        else:
            key.append((5, str(v)))
    return tuple(key)


def _compare_cells(
    col: str,
    sv_raw: Any,
    pv_raw: Any,
    *,
    is_clock: bool,
    is_json: bool,
    is_bool: bool,
    is_agg_float: bool,
    redact: bool,
) -> tuple[str, str] | None:
    sv = _normalize_pg_scalar(sv_raw)
    pv = _normalize_pg_scalar(pv_raw)

    # Rule 3: strict NULL
    if sv is None or pv is None:
        if sv is None and pv is None:
            return None
        detail = "null_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
        return ("null_mismatch", detail)

    # Rule 5: clock columns
    if is_clock:
        s_kind, s_dt = _parse_utc_clock_value(sv)
        p_kind, p_dt = _parse_utc_clock_value(pv)
        if s_dt is None or p_dt is None:
            detail = "timestamp_format_invalid" if redact else f"sqlite={sv!r} pg={pv!r}"
            return ("timestamp_format_mismatch", detail)
        if s_kind != p_kind:
            detail = f"clock_format_mismatch:{s_kind}_vs_{p_kind}"
            return ("timestamp_format_mismatch", detail)
        skew = abs((p_dt - s_dt).total_seconds())
        if skew > _CLOCK_MAX_SKEW_SECONDS:
            detail = f"clock_skew_exceeded:{skew:.3f}s"
            return ("timestamp_skew_mismatch", detail)
        return None

    # Rule 7: JSON columns
    if is_json:
        s_ok, s_obj = _parse_strict_json(sv)
        p_ok, p_obj = _parse_strict_json(pv)
        if not s_ok or not p_ok:
            detail = "json_parse_invalid" if redact else f"s_ok={s_ok} p_ok={p_ok}"
            return ("json_invalid", detail)
        if not _json_deep_equal(s_obj, p_obj):
            detail = "json_structure_mismatch" if redact else f"sqlite={s_obj!r} pg={p_obj!r}"
            return ("json_mismatch", detail)
        return None

    # Rule 3: boolean columns (explicit opt-in for PG bool <-> SQLite 0/1)
    if is_bool:
        if isinstance(sv, int) and not isinstance(sv, bool) and sv in (0, 1) and isinstance(pv, bool):
            if bool(sv) == pv:
                return None
            detail = "bool_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
            return ("bool_mismatch", detail)
        if isinstance(pv, int) and not isinstance(pv, bool) and pv in (0, 1) and isinstance(sv, bool):
            if sv == bool(pv):
                return None
            detail = "bool_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
            return ("bool_mismatch", detail)

    # Disallow silent bool == int mismatch when not declared boolean
    if isinstance(sv, bool) != isinstance(pv, bool):
        detail = "type_mismatch:bool" if redact else f"type(sqlite)={type(sv).__name__} type(pg)={type(pv).__name__}"
        return ("type_mismatch", detail)

    # Rule 5b: PG datetime/date object vs SQLite string (non-clock)
    if isinstance(pv, dt.datetime):
        if pv.tzinfo is None:
            return ("timestamp_naive_pg", "naive_pg_datetime")
        pv_str = pv.astimezone(dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        if sv != pv_str:
            detail = "timestamp_value_mismatch" if redact else f"sqlite={sv!r} pg={pv_str!r}"
            return ("timestamp_value_mismatch", detail)
        return None
    if isinstance(pv, dt.date) and not isinstance(pv, dt.datetime):
        pv_str = pv.isoformat()
        if sv != pv_str:
            detail = "date_value_mismatch" if redact else f"sqlite={sv!r} pg={pv_str!r}"
            return ("date_value_mismatch", detail)
        return None

    # Rule 3b (CR r2 F4): Strict Decimal parity — PG `numeric` (`Decimal`) vs SQLite int/float
    # MUST FAIL so callers cast explicitly (`::bigint` or `::double precision`) instead of leaking
    # unserializable Decimal values into runtime JSON/code.
    if isinstance(sv, decimal.Decimal) or isinstance(pv, decimal.Decimal):
        if isinstance(sv, decimal.Decimal) and isinstance(pv, decimal.Decimal):
            if sv.is_nan() and pv.is_nan():
                return None
            if sv != pv:
                detail = "decimal_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
                return ("decimal_mismatch", detail)
            return None
        detail = (
            f"decimal_type_mismatch:{type(sv).__name__}_vs_{type(pv).__name__}"
            if redact
            else f"type(sqlite)={type(sv).__name__}({sv!r}) type(pg)={type(pv).__name__}({pv!r})"
        )
        return ("decimal_type_mismatch", detail)

    # Rule 4 (CR r2 F4): strict numeric type parity (int vs float FAILS!)
    if isinstance(sv, (int, float)) and isinstance(pv, (int, float)):
        if type(sv) is not type(pv):
            detail = (
                f"numeric_type_mismatch:{type(sv).__name__}_vs_{type(pv).__name__}"
                if redact
                else f"type(sqlite)={type(sv).__name__}({sv!r}) type(pg)={type(pv).__name__}({pv!r})"
            )
            return ("numeric_type_mismatch", detail)
        if isinstance(sv, int) and isinstance(pv, int):
            if sv != pv:
                detail = "int_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
                return ("int_mismatch", detail)
            return None
        sf = float(sv)
        pf = float(pv)
        if math.isnan(sf) or math.isnan(pf):
            if math.isnan(sf) and math.isnan(pf):
                return None
            detail = "nan_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
            return ("float_nan_mismatch", detail)
        if math.isinf(sf) or math.isinf(pf):
            if sf == pf:
                return None
            detail = "inf_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
            return ("float_inf_mismatch", detail)
        if sf == pf:
            return None
        if is_agg_float and math.isclose(sf, pf, rel_tol=_MAX_AGGREGATE_FLOAT_REL_TOL, abs_tol=0.0):
            return None
        detail = "float_mismatch" if redact else f"sqlite={sf!r} pg={pf!r} diff={abs(sf - pf):.3e}"
        return ("float_mismatch", detail)

    # Strict type check for remaining types (e.g. int vs str, bytes vs str)
    if type(sv) is not type(pv):
        detail = f"type_mismatch:{type(sv).__name__}_vs_{type(pv).__name__}"
        return ("type_mismatch", detail)

    if sv != pv:
        detail = "value_mismatch" if redact else f"sqlite={sv!r} pg={pv!r}"
        return ("value_mismatch", detail)
    return None


def compare_result_sets(
    case_id: str,
    sqlite_cols: Sequence[str],
    sqlite_rows: Sequence[Sequence[Any]],
    pg_cols: Sequence[str],
    pg_rows: Sequence[Sequence[Any]],
    *,
    ordered: bool = True,
    order_by_columns: Sequence[str] = (),
    allow_empty: bool = False,
    clock_columns: Sequence[str] = (),
    json_columns: Sequence[str] = (),
    boolean_columns: Sequence[str] = (),
    aggregate_float_columns: Sequence[str] = (),
    redact_values: bool = False,
) -> ParityReport:
    """Compare SQLite and PG16 query result sets row-by-row and column-by-column."""
    s_cols = tuple(sqlite_cols)
    p_cols = tuple(pg_cols)
    diffs: list[ParityDiff] = []
    warnings: list[str] = []

    if s_cols != p_cols:
        diffs.append(
            ParityDiff(
                diff_code="column_schema_mismatch",
                row_index=None,
                column=None,
                detail=f"sqlite_cols={list(s_cols)} pg_cols={list(p_cols)}",
            )
        )
        return ParityReport(
            case_id=case_id,
            ok=False,
            sqlite_row_count=len(sqlite_rows),
            pg_row_count=len(pg_rows),
            columns=s_cols,
            diffs=tuple(diffs),
            warnings=tuple(warnings),
            redacted=redact_values,
        )

    if len(sqlite_rows) != len(pg_rows):
        diffs.append(
            ParityDiff(
                diff_code="row_count_mismatch",
                row_index=None,
                column=None,
                detail=f"sqlite_rows={len(sqlite_rows)} pg_rows={len(pg_rows)}",
            )
        )
        return ParityReport(
            case_id=case_id,
            ok=False,
            sqlite_row_count=len(sqlite_rows),
            pg_row_count=len(pg_rows),
            columns=s_cols,
            diffs=tuple(diffs),
            warnings=tuple(warnings),
            redacted=redact_values,
        )

    s_list = [tuple(r) for r in sqlite_rows]
    p_list = [tuple(r) for r in pg_rows]

    # CR r2 F4: Both sides empty MUST fail unless the case explicitly declares allow_empty=True
    if len(s_list) == 0 and len(p_list) == 0 and not allow_empty:
        diffs.append(
            ParityDiff(
                diff_code="empty_result_set_not_allowed",
                row_index=None,
                column=None,
                detail="both sqlite and pg returned 0 rows (set allow_empty=True if intentional)",
            )
        )
        return ParityReport(
            case_id=case_id,
            ok=False,
            sqlite_row_count=0,
            pg_row_count=0,
            columns=s_cols,
            diffs=tuple(diffs),
            warnings=tuple(warnings),
            redacted=redact_values,
        )

    if not ordered:
        warnings.append("unordered_comparison_no_order_by")
        s_list.sort(key=_canonical_sort_key)
        p_list.sort(key=_canonical_sort_key)
    elif len(s_list) >= 2 and order_by_columns:
        # Suggestion 2 (CR r2): warn when consecutive rows tie on declared ORDER BY sort keys
        col_indices = [s_cols.index(c) for c in order_by_columns if c in s_cols]
        if col_indices:
            for idx in range(len(s_list) - 1):
                k1 = tuple(s_list[idx][i] for i in col_indices)
                k2 = tuple(s_list[idx + 1][i] for i in col_indices)
                if k1 == k2:
                    warnings.append(f"ordered_tie_on_sort_key:{','.join(order_by_columns)}")
                    break

    clock_set = set(clock_columns)
    json_set = set(json_columns)
    bool_set = set(boolean_columns)
    agg_float_set = set(aggregate_float_columns)

    for row_idx, (s_row, p_row) in enumerate(zip(s_list, p_list)):
        for col_idx, col_name in enumerate(s_cols):
            mismatch = _compare_cells(
                col_name,
                s_row[col_idx],
                p_row[col_idx],
                is_clock=(col_name in clock_set),
                is_json=(col_name in json_set),
                is_bool=(col_name in bool_set),
                is_agg_float=(col_name in agg_float_set),
                redact=redact_values,
            )
            if mismatch is not None:
                code, detail = mismatch
                diffs.append(
                    ParityDiff(
                        diff_code=code,
                        row_index=row_idx,
                        column=col_name,
                        detail=detail,
                    )
                )

    return ParityReport(
        case_id=case_id,
        ok=len(diffs) == 0,
        sqlite_row_count=len(sqlite_rows),
        pg_row_count=len(pg_rows),
        columns=s_cols,
        diffs=tuple(diffs),
        warnings=tuple(warnings),
        redacted=redact_values,
    )


PARITY_TEST_DB_PREFIX = "sv_test_"
PARITY_TEST_DB_NAME_RE = re.compile(r"^sv_test_[a-z0-9_]+$")
PARITY_TEST_MARKER_SCHEMA = "public"
PARITY_TEST_MARKER_TABLE = "_sv_parity_test_db_marker"
PARITY_TEST_MARKER_CREATOR = "pg_native_parity.bootstrap_domain_schemas_for_parity"
_DOMAIN_IDENT_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_LOCAL_PG_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})

_LIST_USER_RELATIONS_SQL = """
SELECT n.nspname, c.relname
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND n.nspname NOT LIKE 'pg_toast%'
  AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
"""


class UnsafeParityDatabaseError(RuntimeError):
    """Raised fail-closed when a parity helper refuses to run DDL on a non-test database."""


def assert_safe_local_test_dsn(dsn: str) -> str:
    """Fail-closed DSN pre-check before connecting for destructive local parity tests.

    Enforces BOTH a local host (`127.0.0.1`, `localhost`, `::1`, or local unix socket)
    AND a strict `sv_test_<name>` database name. Never prints credentials or raw DSNs.
    No environment variable or parameter can bypass this check.
    """
    raw = str(dsn or "").strip()
    if not raw:
        raise UnsafeParityDatabaseError("REFUSED: empty PostgreSQL test DSN")

    host = ""
    dbname = ""
    if raw.startswith(("postgresql://", "postgres://")):
        parsed = urllib.parse.urlparse(raw)
        host = (parsed.hostname or "").strip().lower()
        dbname = urllib.parse.unquote((parsed.path or "").lstrip("/")).strip()
        qs = urllib.parse.parse_qs(parsed.query)
        if not host and qs.get("host"):
            host = str(qs["host"][0]).strip()
        if not dbname and qs.get("dbname"):
            dbname = str(qs["dbname"][0]).strip()
    else:
        for token in re.findall(r"(\w+)\s*=\s*(?:'([^']*)'|(\S+))", raw):
            k = token[0].lower()
            v = (token[1] or token[2] or "").strip()
            if k == "host":
                host = v
            elif k == "dbname":
                dbname = v

    is_local_host = (
        host == ""
        or host.lower() in _LOCAL_PG_HOSTS
        or host.startswith("/")
    )
    if not is_local_host:
        raise UnsafeParityDatabaseError(
            "REFUSED: parity test DSN must target localhost (127.0.0.1 / localhost / ::1 / local socket)"
        )
    if not PARITY_TEST_DB_NAME_RE.fullmatch(dbname):
        raise UnsafeParityDatabaseError(
            f"REFUSED: parity test database name {dbname!r} must match {PARITY_TEST_DB_NAME_RE.pattern!r}"
        )
    return dbname


def assert_safe_parity_test_database(pg_conn: Any) -> str:
    """Fail-closed live database check executed BEFORE any DDL (including DROP SCHEMA CASCADE).

    Rules (PR #895 r8):
      1. `current_database()` MUST match `^sv_test_[a-z0-9_]+$`.
      2. If ANY user table/view/matview exists that was NOT created and registered in
         `public._sv_parity_test_db_marker` by this test harness, refuse immediately
         with ZERO DDL executed.
      3. No environment variable or parameter can bypass this check.
    """
    with pg_conn.cursor() as cur:
        cur.execute("SELECT current_database()")
        row = cur.fetchone()
        db_name = str(row[0] if row and row[0] is not None else "").strip()
        if not PARITY_TEST_DB_NAME_RE.fullmatch(db_name):
            raise UnsafeParityDatabaseError(
                f"REFUSED: current_database()={db_name!r} does not match required test DB format "
                f"{PARITY_TEST_DB_NAME_RE.pattern!r}; no DDL was executed"
            )

        cur.execute(_LIST_USER_RELATIONS_SQL)
        existing_relations: set[tuple[str, str]] = {
            (str(r[0]), str(r[1])) for r in cur.fetchall()
        }

        marker_key = (PARITY_TEST_MARKER_SCHEMA, PARITY_TEST_MARKER_TABLE)
        if marker_key not in existing_relations:
            if existing_relations:
                sample = ", ".join(f"{s}.{t}" for s, t in sorted(existing_relations)[:10])
                raise UnsafeParityDatabaseError(
                    f"REFUSED: database {db_name!r} already contains non-test relation(s) "
                    f"without marker table {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE} "
                    f"(sample: {sample}); no DDL was executed"
                )
            return db_name

        try:
            cur.execute(
                f"SELECT schema_name, table_name, created_by "
                f"FROM {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE}"
            )
            marker_rows = cur.fetchall()
        except Exception as exc:
            pg_conn.rollback()
            raise UnsafeParityDatabaseError(
                f"REFUSED: invalid marker table {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE} "
                f"in database {db_name!r}; no DDL was executed"
            ) from exc

        has_sentinel = any(
            str(r[0]) == PARITY_TEST_MARKER_SCHEMA
            and str(r[1]) == PARITY_TEST_MARKER_TABLE
            and str(r[2]) == PARITY_TEST_MARKER_CREATOR
            for r in marker_rows
        )
        if not has_sentinel:
            raise UnsafeParityDatabaseError(
                f"REFUSED: marker table {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE} "
                f"in database {db_name!r} is missing valid harness sentinel row; no DDL was executed"
            )

        owned_relations: set[tuple[str, str]] = {
            (str(r[0]), str(r[1]))
            for r in marker_rows
            if str(r[2]) == PARITY_TEST_MARKER_CREATOR
        }
        owned_relations.add(marker_key)
        unowned = existing_relations - owned_relations
        if unowned:
            sample = ", ".join(f"{s}.{t}" for s, t in sorted(unowned)[:10])
            raise UnsafeParityDatabaseError(
                f"REFUSED: database {db_name!r} contains foreign relation(s) not created by "
                f"{PARITY_TEST_MARKER_CREATOR} (sample: {sample}); no DDL was executed"
            )
    return db_name


def bootstrap_domain_schemas_for_parity(
    domain: str,
    pg_conn: Any,
    *,
    repo_root: Path = REPO_ROOT,
) -> sqlite3.Connection:
    """Create an in-memory SQLite DB and apply official PG16 DDL + triggers for `domain`."""
    if not _DOMAIN_IDENT_RE.fullmatch(str(domain or "")):
        raise ValueError(f"invalid_domain_identifier:{domain!r}")

    # PR #895 r8 fail-closed guard: verify DB name & marker-table ownership BEFORE any DDL!
    assert_safe_parity_test_database(pg_conn)

    import build_pg_ddl  # noqa: E402
    import schema_logical  # noqa: E402
    import translate_triggers  # noqa: E402

    schema_sql_path = repo_root / "worker" / "domain-schemas" / f"{domain}.sql"
    ddl_text = schema_sql_path.read_text(encoding="utf-8")

    scon = sqlite3.connect(":memory:")
    scon.executescript(ddl_text)

    logical = schema_logical._extract_logical_from_conn(
        scon,
        domain=domain,
        source=str(schema_sql_path),
        captured_at="2026-12-25T00:00:00Z",
    )
    exclusions = build_pg_ddl.load_exclusions(repo_root / "scripts" / "cloudsql" / "s1_exclusions.json")
    bundle = build_pg_ddl.build_domain_ddl_bundle(logical, exclusions=exclusions)

    # Translate SQLite triggers into PG16 triggers as well
    trig_sql = ""
    if logical.get("triggers"):
        tr_out = translate_triggers.translate_domain_triggers(logical)
        if isinstance(tr_out, dict):
            trig_sql = str(
                tr_out.get("sql")
                or tr_out.get("triggers_sql")
                or tr_out.get("pg_sql")
                or tr_out.get("40_triggers.sql")
                or ""
            )
            if not trig_sql and isinstance(tr_out.get("triggers"), list):
                trig_sql = "\n\n".join(
                    str(t.get("pg_sql") or t.get("sql") or "")
                    for t in tr_out["triggers"]
                    if isinstance(t, dict)
                )
        else:
            trig_sql = str(tr_out)

    with pg_conn.cursor() as cur:
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE} (
                schema_name TEXT NOT NULL,
                table_name TEXT NOT NULL,
                created_by TEXT NOT NULL,
                PRIMARY KEY (schema_name, table_name)
            )
            """
        )
        cur.execute(
            f"""
            INSERT INTO {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE}
                (schema_name, table_name, created_by)
            VALUES (%s, %s, %s)
            ON CONFLICT (schema_name, table_name) DO UPDATE
                SET created_by = EXCLUDED.created_by
            """,
            (PARITY_TEST_MARKER_SCHEMA, PARITY_TEST_MARKER_TABLE, PARITY_TEST_MARKER_CREATOR),
        )
        cur.execute(
            f"DELETE FROM {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE} WHERE schema_name = %s",
            (domain,),
        )
        cur.execute(f'DROP SCHEMA IF EXISTS "{domain}" CASCADE')
        for fname in ("00_schema_compat.sql", "10_tables.sql", "20_indexes.sql", "30_foreign_keys.sql"):
            sql_body = bundle[fname]
            if sql_body.strip():
                cur.execute(sql_body)
        if trig_sql.strip():
            cur.execute(trig_sql)

        cur.execute(
            """
            SELECT n.nspname, c.relname
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname IN (%s, 'sv_compat')
              AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
            """,
            (domain,),
        )
        created_relations = cur.fetchall()
        for rel_schema, rel_name in created_relations:
            cur.execute(
                f"""
                INSERT INTO {PARITY_TEST_MARKER_SCHEMA}.{PARITY_TEST_MARKER_TABLE}
                    (schema_name, table_name, created_by)
                VALUES (%s, %s, %s)
                ON CONFLICT (schema_name, table_name) DO UPDATE
                    SET created_by = EXCLUDED.created_by
                """,
                (str(rel_schema), str(rel_name), PARITY_TEST_MARKER_CREATOR),
            )
    pg_conn.commit()
    return scon


class DualDbParityRunner:
    """Executes ParityCases simultaneously against local SQLite and local PG16."""

    def __init__(self, sqlite_con: sqlite3.Connection, pg_conn: Any) -> None:
        self.sqlite_con = sqlite_con
        self.pg_conn = pg_conn

    def _run_sqlite(self, sql: str, params: Sequence[Any]) -> tuple[list[str], list[tuple[Any, ...]], int]:
        cur = self.sqlite_con.execute(sql, list(params))
        cols = [d[0] for d in cur.description] if cur.description else []
        rows = cur.fetchall() if cur.description else []
        rowcount = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else len(rows)
        self.sqlite_con.commit()
        return cols, rows, rowcount

    def _run_pg(self, sql: str, params: Sequence[Any]) -> tuple[list[str], list[tuple[Any, ...]], int]:
        import psycopg  # type: ignore[import-not-found]

        with psycopg.RawCursor(self.pg_conn) as cur:
            cur.execute(sql, tuple(params) if params else None)
            cols = [d.name for d in cur.description] if cur.description else []
            rows = cur.fetchall() if cur.description else []
            rowcount = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else len(rows)
        self.pg_conn.commit()
        return cols, rows, rowcount

    def run_case(self, case: ParityCase) -> ParityReport:
        redact = case.redact_values or should_redact_sql(case.d1_sql) or should_redact_sql(case.pg_sql)

        s_cols, s_rows, s_rc = self._run_sqlite(case.d1_sql, case.params)
        p_cols, p_rows, p_rc = self._run_pg(case.pg_sql, case.params)

        if case.direction == "read":
            return compare_result_sets(
                case.case_id,
                s_cols,
                s_rows,
                p_cols,
                p_rows,
                ordered=case.ordered,
                order_by_columns=case.order_by_columns,
                allow_empty=case.allow_empty,
                clock_columns=case.clock_columns,
                json_columns=case.json_columns,
                boolean_columns=case.boolean_columns,
                aggregate_float_columns=case.aggregate_float_columns,
                redact_values=redact,
            )

        # Write case: check direct RETURNING rows (if present), rowcount, AND mandatory verify SQL
        extra_diffs: list[ParityDiff] = []
        if case.check_rowcount and s_rc != p_rc:
            extra_diffs.append(
                ParityDiff(
                    diff_code="write_rowcount_mismatch",
                    row_index=None,
                    column=None,
                    detail=f"sqlite_rowcount={s_rc} pg_rowcount={p_rc}",
                )
            )

        if s_cols or p_cols:
            ret_rep = compare_result_sets(
                f"{case.case_id}:returning",
                s_cols,
                s_rows,
                p_cols,
                p_rows,
                ordered=case.ordered,
                order_by_columns=case.order_by_columns,
                allow_empty=case.allow_empty,
                clock_columns=case.clock_columns,
                json_columns=case.json_columns,
                boolean_columns=case.boolean_columns,
                aggregate_float_columns=case.aggregate_float_columns,
                redact_values=redact,
            )
            extra_diffs.extend(ret_rep.diffs)

        verify_d1 = case.verify_d1_sql
        verify_pg = case.verify_pg_sql
        if not (verify_d1 and verify_pg) and case.verify_full_row_table:
            tbl = case.verify_full_row_table
            order_clause = f" ORDER BY {case.verify_full_row_order_by}" if case.verify_full_row_order_by else ""
            verify_d1 = f"SELECT * FROM {tbl}{order_clause}"
            verify_pg = f"SELECT * FROM {case.domain}.{tbl}{order_clause}"

        if not (verify_d1 and verify_pg):
            extra_diffs.append(
                ParityDiff(
                    diff_code="write_missing_verify_sql",
                    row_index=None,
                    column=None,
                    detail="write parity case must supply verify_d1_sql/verify_pg_sql or verify_full_row_table",
                )
            )
            return ParityReport(
                case_id=case.case_id,
                ok=False,
                sqlite_row_count=s_rc,
                pg_row_count=p_rc,
                columns=tuple(s_cols),
                diffs=tuple(extra_diffs),
                redacted=redact,
            )

        vs_cols, vs_rows, _ = self._run_sqlite(verify_d1, case.verify_params)
        vp_cols, vp_rows, _ = self._run_pg(verify_pg, case.verify_params)
        v_rep = compare_result_sets(
            case.case_id,
            vs_cols,
            vs_rows,
            vp_cols,
            vp_rows,
            ordered=case.ordered,
            order_by_columns=case.order_by_columns,
            allow_empty=case.allow_empty,
            clock_columns=case.clock_columns,
            json_columns=case.json_columns,
            boolean_columns=case.boolean_columns,
            aggregate_float_columns=case.aggregate_float_columns,
            redact_values=redact,
        )
        all_diffs = tuple(extra_diffs) + v_rep.diffs
        return ParityReport(
            case_id=case.case_id,
            ok=len(all_diffs) == 0,
            sqlite_row_count=v_rep.sqlite_row_count,
            pg_row_count=v_rep.pg_row_count,
            columns=v_rep.columns,
            diffs=all_diffs,
            warnings=v_rep.warnings,
            redacted=redact,
        )
