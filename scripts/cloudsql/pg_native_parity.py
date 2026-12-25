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
import json
import math
import re
import sqlite3
import sys
import tempfile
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
        "Strict NULL (None != '' != 0 != False); int vs str fails; PG Decimal matches "
        "SQLite int iff fractional part is 0, else compared via floats rule; PG bool vs "
        "SQLite 0/1 fails unless column is declared in boolean_columns."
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
    ordered: bool = True
    clock_columns: tuple[str, ...] = ()
    json_columns: tuple[str, ...] = ()
    boolean_columns: tuple[str, ...] = ()
    aggregate_float_columns: tuple[str, ...] = ()
    redact_values: bool = False
    check_rowcount: bool = True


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
    if isinstance(val, decimal.Decimal):
        if val.is_nan():
            return float("nan")
        if val.is_infinite():
            return float("inf") if val > 0 else float("-inf")
        if val == val.to_integral_value():
            return int(val)
        return float(val)
    return val


def _canonical_sort_key(row: Sequence[Any]) -> tuple[tuple[int, Any], ...]:
    key: list[tuple[int, Any]] = []
    for raw in row:
        v = _normalize_pg_scalar(raw)
        if v is None:
            key.append((0, ""))
        elif isinstance(v, bool):
            key.append((1, int(v)))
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

    # Rule 4: numeric / float parity
    if isinstance(sv, (int, float)) and isinstance(pv, (int, float)):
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
    if not ordered:
        warnings.append("unordered_comparison_no_order_by")
        s_list.sort(key=_canonical_sort_key)
        p_list.sort(key=_canonical_sort_key)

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


def bootstrap_domain_schemas_for_parity(
    domain: str,
    pg_conn: Any,
    *,
    repo_root: Path = REPO_ROOT,
) -> sqlite3.Connection:
    """Create an in-memory SQLite DB and apply official PG16 DDL + triggers for `domain`."""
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
        cur.execute(f"DROP SCHEMA IF EXISTS {domain} CASCADE")
        for fname in ("00_schema_compat.sql", "10_tables.sql", "20_indexes.sql", "30_foreign_keys.sql"):
            sql_body = bundle[fname]
            if sql_body.strip():
                cur.execute(sql_body)
        if trig_sql.strip():
            cur.execute(trig_sql)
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
                clock_columns=case.clock_columns,
                json_columns=case.json_columns,
                boolean_columns=case.boolean_columns,
                aggregate_float_columns=case.aggregate_float_columns,
                redact_values=redact,
            )

        # Write case: check direct RETURNING rows (if present), rowcount, AND verification query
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
                clock_columns=case.clock_columns,
                json_columns=case.json_columns,
                boolean_columns=case.boolean_columns,
                aggregate_float_columns=case.aggregate_float_columns,
                redact_values=redact,
            )
            extra_diffs.extend(ret_rep.diffs)

        if case.verify_d1_sql and case.verify_pg_sql:
            vs_cols, vs_rows, _ = self._run_sqlite(case.verify_d1_sql, case.verify_params)
            vp_cols, vp_rows, _ = self._run_pg(case.verify_pg_sql, case.verify_params)
            v_rep = compare_result_sets(
                case.case_id,
                vs_cols,
                vs_rows,
                vp_cols,
                vp_rows,
                ordered=case.ordered,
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

        return ParityReport(
            case_id=case.case_id,
            ok=len(extra_diffs) == 0,
            sqlite_row_count=s_rc,
            pg_row_count=p_rc,
            columns=tuple(s_cols),
            diffs=tuple(extra_diffs),
            redacted=redact,
        )
