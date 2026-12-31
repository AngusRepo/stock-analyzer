#!/usr/bin/env python3
"""Card #684 (S0-5 r2): Generic 7-Domain D1 Keyset Exporter -> JSONL.

Adapted from `eval-581-phase2/export_learning_d1_keyset.py`
(reference SHA-256: f5dfb066a5b2296224acfb5a89e5f8ce261c6ea66ab326c492909927c841ad83; untouched)
and generalized across all 7 StockVision domains (`learning`, `market`, `ops`, `core`, `paper`,
`research`, `execution`) reading S0-1 v2 logical schema JSONs.

r2 Hardening (PR #661 F1-F4, F6, F7 + Suggestions #1-#6):
  - F1: Persists per-table `jsonl_sha256`, `rows`, `jsonl_bytes`, `done`, `domain`, `db_name`,
        `logical_schema_sha256`, and live `sqlite_sequence` snapshot into `export_state.json`
        and `watermarks.json` so `load_pg_domain.py` verifies 100% export completeness.
  - F2: Exports `rowid <= 0` rows (`rowid = -5, 0, ...`) by starting first page without
        `WHERE rowid > 0` (`ORDER BY rowid ASC LIMIT N`), then resuming with `WHERE rowid > last_rowid`.
  - F3: Dry-run uses scalar subqueries `SELECT (SELECT MIN(rowid) FROM t), (SELECT MAX(rowid) FROM t)`
        (`SEARCH` x2, ZERO `SCAN`!), runs & persists EXPLAIN before executing, persists BOTH
        keyset & first-page EXPLAIN plans (verifying no TEMP B-TREE on bounded first-page scan),
        and enforces `rows_read` circuit breaker by default in remote mode (including dry-run!).
  - F4: Shares the exact SPEC §1.2 lock file `/Volumes/FireCuda/CloudCode/.claude-scratch/agy/eval-581-phase2/.export_d1.lock`
        (cannot be overridden in remote mode) and writes default remote output to
        `/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/export/<domain>` (refuses
        `REPO_ROOT`, `/tmp`, and any path outside `/Volumes/FireCuda/` in remote mode).
  - F6: Never prints raw `results` row contents in stderr or error messages.
  - F7: Explicit column projection preserves REAL `±Infinity` (`__SV_POS_INF__`/`__SV_NEG_INF__`),
        64-bit `INTEGER` beyond JS safe integer `±9007199254740991` (`__SV_BIGINT__:<digits>`),
        and `BLOB` (`__SV_HEX__:<hex>`) through wrangler JSON serialization with 0 extra `rows_read`.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import datetime as dt
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import http.client
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Iterator
from zoneinfo import ZoneInfo

SOURCE_REFERENCE_SHA256 = "f5dfb066a5b2296224acfb5a89e5f8ce261c6ea66ab326c492909927c841ad83"
REQUIRED_LOGICAL_SCHEMA_VERSION = "stockvision-cloudsql-logical-v2"
TW_TZ = ZoneInfo("Asia/Taipei")
REPO_ROOT = Path(__file__).resolve().parents[2]

# F4: Exact SPEC §1.2 shared serial lock & SPEC §3 #2 FireCuda output root (immutable in remote mode)
FIRECUDA_VOLUME_PREFIX = "/Volumes/FireCuda/"
SHARED_D1_LOCK_PATH = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/agy/eval-581-phase2/.export_d1.lock")
DEFAULT_OUT_ROOT = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/export")
DEFAULT_WRANGLER_CWD = REPO_ROOT / "worker"

MAX_GENERAL_PAGE_SIZE = 5000
MAX_WIDE_PAGE_SIZE = 1000
# 12/19 Wei AQ「REST＋每頁 5,000 列」: REST transport has no wrangler stdout limit, so wide tables may use 5,000.
REST_MAX_PAGE_SIZE = 5000
# Fail closed if one REST page response exceeds this (protects memory on unexpectedly wide rows).
REST_MAX_RESPONSE_BYTES = 64 * 1024 * 1024
# wrangler refreshes OAuth only when now >= expiry (isRefreshNeeded), so within this margin we wait until the
# token has actually expired (+2 s), then run `wrangler whoami` and require a fresh expiry (CR F1).
REST_TOKEN_REFRESH_MARGIN_SEC = 30
REST_TOKEN_POST_EXPIRY_WAIT_SEC = 2.0
MIN_SLEEP_SECONDS = 0.5
DEFAULT_WRANGLER_TIMEOUT_SEC = 90
SUNDAY_PROOF_MAX_AGE_SEC = 1800  # 30 minutes (SPEC §Q1: 09:25 readback before 09:30 run)
OVERLOAD_COOLDOWN_SEC = 900      # 15 minutes backoff after exit 2
JS_MAX_SAFE_INT = 9007199254740991

# F7 explicit serialization sentinels
POS_INF_SENTINEL = "__SV_POS_INF__"
NEG_INF_SENTINEL = "__SV_NEG_INF__"
BIGINT_PREFIX = "__SV_BIGINT__:"
HEX_BLOB_PREFIX = "__SV_HEX__:"

# Exit codes matching SPEC §3 #4
EXIT_OK = 0
EXIT_GENERAL_ERROR = 1
EXIT_TIMEOUT_OR_OVERLOAD = 2
EXIT_WINDOW_CLOSED = 3
EXIT_EXPLAIN_FAILED = 4
EXIT_LOCK_CONTENTION = 5
EXIT_ROWS_READ_BUDGET = 6

# Explicit Asia/Taipei weekend whitelist (Mon=0..Sat=5, Sun=6), half-open [start, end)
SAT_WHITELIST_START = 9 * 60 + 30   # 09:30 TW
SAT_WHITELIST_END = 13 * 60 + 30    # 13:30 TW
SUN_WHITELIST_START = 9 * 60 + 30   # 09:30 TW (requires --allow-sunday + fresh JSON PAUSED proof)
SUN_WHITELIST_END = 13 * 60 + 30    # 13:30 TW

BLOCKED_WEEKEND_WINDOWS: tuple[tuple[int, int, str], ...] = (
    (1 * 60, 7 * 60, "learning no-touch / weekly-backtest / weekly-optuna freeze (01:00-07:00 TW)"),
    (14 * 60, 15 * 60 + 40, "optuna/hmm maintenance & learning no-touch (14:00-15:40 TW)"),
    (16 * 60, 18 * 60 + 5, "daily learning retention drain (16:00-18:05 TW)"),
    (21 * 60 + 40, 23 * 60 + 30, "learning no-touch window (21:40-23:30 TW)"),
)

# Explicit dates blocked (remember to append future monthly-retrain first weekends before each month!)
BLOCKED_DATES: dict[str, str] = {
    # 2026-12-20 原本保留給 #496 drain；Wei 12/19 AQ「0b 匯完再 resume」改成當天先跑 Stage 0b、匯完才 resume drain
    "2027-01-02": "SPEC §8: monthly strategy mining / monthly retrain freeze",
    "2027-01-03": "SPEC §8: monthly retrain freeze",
}

# Card #1063: Explicit Wei-approved holiday export windows (aligned with gap_reload_learning.py;
# 09:30-13:30 TW half-open, requires date in this set AND equals today's TW date AND --allow-holiday-date).
APPROVED_HOLIDAY_WINDOWS: frozenset[str] = frozenset({"2027-01-01"})

# Suggestion #1: broadened wide-table column hints covering *_json, payload, content, metadata, snapshot, report
WIDE_JSON_COL_HINTS = (
    "_json",
    "forecast_data",
    "payload",
    "evidence",
    "features",
    "context",
    "metadata",
    "snapshot",
    "report",
    "content",
    "config_json",
    "summary_json",
    "details_json",
    "raw_json",
)

OVERLOAD_TOKENS = (
    "overloaded",
    "code: 7500",
    "code 7500",
    "\"code\": 7500",
    "\"code\":7500",
    "internal error",
    "service unavailable",
    "502 bad gateway",
    "503 service",
    "504 gateway",
    "too many requests",
    "rate limit",
    "sqlite_busy",
    "database is locked",
    "d1_error: internal",
    "too many resources",
    "code: 7429",
    "code 7429",
    "\"code\": 7429",
    "\"code\":7429",
)

REDACT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"postgres(?:ql)?://[^\s'\"]+", re.IGNORECASE), "<redacted-dsn>"),
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.IGNORECASE), "<redacted-uuid>"),
    (re.compile(r"/accounts/[0-9a-f]{20,}", re.IGNORECASE), "/accounts/<redacted-account>"),
    (re.compile(r"(?i)bearer\s+[A-Za-z0-9._~+/=-]{4,}"), "Bearer <redacted-token>"),
    (re.compile(r"\b[0-9a-f]{32}\b", re.IGNORECASE), "<redacted-hex32>"),
    (re.compile(r"\b\d{12}\b"), "<redacted-id12>"),
)


class ExportError(RuntimeError):
    exit_code: int = EXIT_GENERAL_ERROR


class TimeoutOrOverloadError(ExportError):
    exit_code = EXIT_TIMEOUT_OR_OVERLOAD


class WindowClosedError(ExportError):
    exit_code = EXIT_WINDOW_CLOSED


class ExplainGateError(ExportError):
    exit_code = EXIT_EXPLAIN_FAILED


class LockContentionError(ExportError):
    exit_code = EXIT_LOCK_CONTENTION


class RowsReadBudgetError(ExportError):
    exit_code = EXIT_ROWS_READ_BUDGET


def sanitize_log_text(text: str, extra_secrets: tuple[str, ...] = ()) -> str:
    out = text or ""
    for pat, repl in REDACT_PATTERNS:
        out = pat.sub(repl, out)
    for sec in extra_secrets:
        if sec:
            out = out.replace(sec, "<redacted>")
    return out


def _safe_ident(ident: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", ident):
        raise ValueError(f"Unsafe SQL identifier: {ident!r}")
    return f'"{ident}"'


def _sql_literal(val: Any) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    s = str(val).replace("'", "''")
    return f"'{s}'"


def validate_logical_schema_v2(logical_schema: dict[str, Any]) -> None:
    """Fail-closed validation requiring S0-1 v2 logical schema fields (no silent defaults)."""
    if not isinstance(logical_schema, dict):
        raise ValueError("Logical schema must be a JSON object")
    ver = logical_schema.get("schema_version")
    if ver != REQUIRED_LOGICAL_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported logical schema_version={ver!r}; expected {REQUIRED_LOGICAL_SCHEMA_VERSION!r}"
        )
    if not logical_schema.get("domain"):
        raise ValueError("Logical schema missing required 'domain' field")
    if "tables" not in logical_schema or not isinstance(logical_schema["tables"], list):
        raise ValueError("Logical schema missing required 'tables' list")
    if "sqlite_sequence" not in logical_schema:
        raise ValueError("Logical schema missing required 'sqlite_sequence' field")
    for tbl in logical_schema["tables"]:
        for req_k in ("name", "without_rowid", "rowid_alias", "autoincrement", "columns"):
            if req_k not in tbl:
                raise ValueError(f"Table {tbl.get('name')!r} missing required v2 field {req_k!r}")
        if not isinstance(tbl["without_rowid"], bool):
            raise ValueError(f"Table {tbl['name']!r}: 'without_rowid' must be bool")
        if not isinstance(tbl["autoincrement"], bool):
            raise ValueError(f"Table {tbl['name']!r}: 'autoincrement' must be bool")


def logical_schema_digest(logical_schema: dict[str, Any]) -> str:
    raw = json.dumps(logical_schema, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def load_exclusions(path: Path | None) -> dict[str, Any]:
    resolved = path if path is not None else Path(__file__).resolve().parent / "s1_exclusions.json"
    if not resolved.is_file():
        return {
            "excluded_tables": [{"domain": "core", "table": "stock_analysis_reports"}],
            "allowed_system_tables": ["_cf_KV", "d1_migrations", "sqlite_sequence"],
            "allowed_system_table_prefixes": ["sqlite_autoindex_"],
        }
    return json.loads(resolved.read_text(encoding="utf-8"))


def is_table_excluded(domain: str, table_name: str, exclusions: dict[str, Any]) -> bool:
    if table_name in set(exclusions.get("allowed_system_tables") or []):
        return True
    for pref in exclusions.get("allowed_system_table_prefixes") or []:
        if table_name.startswith(pref):
            return True
    for item in exclusions.get("excluded_tables") or []:
        if item.get("domain") == domain and item.get("table") == table_name:
            return True
    return False


def is_wide_json_table(table_meta: dict[str, Any]) -> bool:
    tname = str(table_meta.get("name") or "")
    if tname == "predictions":
        return True
    for chk in table_meta.get("checks") or []:
        if "json_valid" in str(chk).lower():
            return True
    for col in table_meta.get("columns") or []:
        cname = str(col.get("name") or "").lower()
        if any(hint in cname for hint in WIDE_JSON_COL_HINTS):
            return True
    return False


def default_page_size_for_table(table_meta: dict[str, Any]) -> int:
    return MAX_WIDE_PAGE_SIZE if is_wide_json_table(table_meta) else MAX_GENERAL_PAGE_SIZE


def validate_page_size(table_meta: dict[str, Any], page_size: int, *, max_page_size: int | None = None) -> int:
    cap = MAX_WIDE_PAGE_SIZE if is_wide_json_table(table_meta) else MAX_GENERAL_PAGE_SIZE
    if max_page_size is not None:
        cap = max_page_size
    if page_size <= 0 or page_size > cap:
        raise ValueError(
            f"Invalid page_size={page_size} for table {table_meta.get('name')!r}: must be 1..{cap}"
        )
    return page_size


def pk_columns_of(table_meta: dict[str, Any]) -> list[dict[str, Any]]:
    pks = [c for c in (table_meta.get("columns") or []) if c.get("pk_pos")]
    return sorted(pks, key=lambda c: int(c["pk_pos"]))


def _default_pk_sentinel(decl_type: str) -> Any:
    up = (decl_type or "").upper()
    if any(k in up for k in ("INT", "REAL", "FLOA", "DOUB", "NUM")):
        return -9_223_372_036_854_775_808
    return ""


def _column_kind(decl_type: str) -> str:
    up = (decl_type or "").strip().upper()
    if "INT" in up:
        return "int"
    if any(k in up for k in ("REAL", "FLOA", "DOUB", "NUM", "DEC")):
        return "float"
    if "BLOB" in up:
        return "blob"
    return "text"


def build_explicit_select_columns(table_meta: dict[str, Any]) -> str:
    """Build F7-safe explicit column projection preserving ±Inf, >2^53 int64, and BLOB hex through wrangler JSON."""
    exprs: list[str] = []
    for col in table_meta.get("columns") or []:
        cname = str(col["name"])
        qc = _safe_ident(cname)
        kind = _column_kind(str(col.get("decl_type") or ""))
        if kind == "float":
            exprs.append(
                f"CASE WHEN typeof({qc})='real' AND {qc}>1.7976931348623157e308 THEN '{POS_INF_SENTINEL}' "
                f"WHEN typeof({qc})='real' AND {qc}<-1.7976931348623157e308 THEN '{NEG_INF_SENTINEL}' "
                f"ELSE {qc} END AS {qc}"
            )
        elif kind == "int":
            exprs.append(
                f"CASE WHEN typeof({qc})='integer' AND ({qc}>{JS_MAX_SAFE_INT} OR {qc}<-{JS_MAX_SAFE_INT}) "
                f"THEN '{BIGINT_PREFIX}' || CAST({qc} AS TEXT) ELSE {qc} END AS {qc}"
            )
        elif kind == "blob":
            exprs.append(
                f"CASE WHEN typeof({qc})='blob' THEN '{HEX_BLOB_PREFIX}' || hex({qc}) ELSE {qc} END AS {qc}"
            )
        else:
            exprs.append(qc)
    if not exprs:
        raise ValueError(f"Table {table_meta.get('name')!r} has 0 columns")
    return ", ".join(exprs)


def build_dry_run_minmax_sql(table_meta: dict[str, Any]) -> str:
    """F3: Two scalar subqueries execute as SEARCH x2 (ZERO full-table SCAN!)."""
    qtbl = _safe_ident(str(table_meta["name"]))
    return f"SELECT (SELECT MIN(rowid) FROM {qtbl}) AS min_rowid, (SELECT MAX(rowid) FROM {qtbl}) AS max_rowid;"


def build_keyset_sql(
    table_meta: dict[str, Any],
    *,
    last_rowid: int | None = None,
    last_pk: list[Any] | None = None,
    limit: int,
    for_explain: bool = False,
    max_page_size: int | None = None,
) -> str:
    """Build indexed keyset SQL for either rowid tables (incl. rowid <= 0!) or WITHOUT ROWID tables."""
    validate_page_size(table_meta, limit, max_page_size=max_page_size)
    tname = str(table_meta["name"])
    qtbl = _safe_ident(tname)
    cols_proj = build_explicit_select_columns(table_meta)

    if table_meta.get("without_rowid"):
        pks = pk_columns_of(table_meta)
        if not pks:
            raise ValueError(f"WITHOUT ROWID table {tname!r} has no PRIMARY KEY columns in logical schema")
        pk_idents = [f"{qtbl}.{_safe_ident(str(c['name']))}" for c in pks]
        order_by = ", ".join(f"{col} ASC" for col in pk_idents)
        cursor_vals = last_pk
        if cursor_vals is None and for_explain:
            cursor_vals = [_default_pk_sentinel(str(c.get("decl_type") or "")) for c in pks]
        if cursor_vals is None:
            return f"SELECT {cols_proj} FROM {qtbl} ORDER BY {order_by} LIMIT {int(limit)};"
        if len(cursor_vals) != len(pks):
            raise ValueError(f"PK cursor arity mismatch for {tname!r}: expected {len(pks)}, got {len(cursor_vals)}")
        lits = [_sql_literal(v) for v in cursor_vals]
        if len(pks) == 1:
            where = f"{pk_idents[0]} > {lits[0]}"
        else:
            lhs = "(" + ", ".join(pk_idents) + ")"
            rhs = "(" + ", ".join(lits) + ")"
            where = f"{lhs} > {rhs}"
        return f"SELECT {cols_proj} FROM {qtbl} WHERE {where} ORDER BY {order_by} LIMIT {int(limit)};"

    # F2: Rowid table — first page omits WHERE so rowid <= 0 (0 and negative rowids) are exported!
    if last_rowid is None and not for_explain:
        return f"SELECT rowid AS __d1_rowid, {cols_proj} FROM {qtbl} ORDER BY rowid ASC LIMIT {int(limit)};"
    cursor_rid = -9_223_372_036_854_775_808 if last_rowid is None else int(last_rowid)
    return (
        f"SELECT rowid AS __d1_rowid, {cols_proj} FROM {qtbl} "
        f"WHERE rowid > {cursor_rid} ORDER BY rowid ASC LIMIT {int(limit)};"
    )


def build_explain_sql(table_meta: dict[str, Any], limit: int, *, max_page_size: int | None = None) -> str:
    return "EXPLAIN QUERY PLAN " + build_keyset_sql(
        table_meta, last_rowid=None, last_pk=None, limit=limit, for_explain=True, max_page_size=max_page_size
    )


def build_first_page_explain_sql(table_meta: dict[str, Any], limit: int, *, max_page_size: int | None = None) -> str:
    return "EXPLAIN QUERY PLAN " + build_keyset_sql(
        table_meta, last_rowid=None, last_pk=None, limit=limit, for_explain=False, max_page_size=max_page_size
    )


def verify_explain_plan(
    table_meta: dict[str, Any],
    rows: list[dict[str, Any]],
    *,
    allow_bounded_first_page_scan: bool = False,
) -> list[str]:
    """Fail-closed verification of EXPLAIN QUERY PLAN."""
    details = [str(r.get("detail") or r.get("DETAIL") or "") for r in rows if isinstance(r, dict)]
    if not details:
        raise ExplainGateError(f"Empty EXPLAIN QUERY PLAN output for {table_meta.get('name')!r}")
    joined = " | ".join(details)
    up = joined.upper()

    if "USE TEMP B-TREE" in up:
        raise ExplainGateError(f"EXPLAIN uses TEMP B-TREE on {table_meta.get('name')!r}: {joined}")

    if allow_bounded_first_page_scan:
        # F3: First-page ORDER BY pk/rowid LIMIT N may report bounded PK/rowid SCAN without TEMP B-TREE
        if "SCAN" in up or "SEARCH" in up:
            return details
        raise ExplainGateError(f"Unexpected first-page EXPLAIN plan on {table_meta.get('name')!r}: {joined}")

    non_const_scans = [
        d for d in details
        if re.search(r"\bSCAN\b", d.upper()) and d.strip().upper() != "SCAN CONSTANT ROW"
    ]
    if non_const_scans:
        raise ExplainGateError(f"Full table SCAN detected in EXPLAIN on {table_meta.get('name')!r}: {joined}")
    if "SEARCH" not in up:
        raise ExplainGateError(f"EXPLAIN does not show indexed SEARCH on {table_meta.get('name')!r}: {joined}")
    if table_meta.get("without_rowid") and "USING PRIMARY KEY" not in up:
        raise ExplainGateError(
            f"WITHOUT ROWID table {table_meta.get('name')!r} EXPLAIN missing 'USING PRIMARY KEY': {joined}"
        )
    return details


def now_tw_clock() -> dt.datetime:
    return dt.datetime.now(TW_TZ)


def verify_sunday_drain_paused_proof(
    proof_path: Path | None,
    *,
    max_age_sec: int = SUNDAY_PROOF_MAX_AGE_SEC,
    now_epoch: float | None = None,
) -> tuple[bool, str]:
    """Suggestion #3: Require strict JSON state=='PAUSED' AND mtime within 30 minutes."""
    if proof_path is None:
        return False, "Missing --sunday-drain-proof file (required for Sunday export)"
    if not proof_path.is_file():
        return False, f"Sunday drain proof file does not exist: {proof_path}"
    now_ts = time.time() if now_epoch is None else now_epoch
    age = now_ts - proof_path.stat().st_mtime
    if age > max_age_sec:
        return False, f"Sunday drain proof is stale (age={int(age)}s > max {max_age_sec}s; re-verify at 09:25 TW)"
    raw = proof_path.read_text(encoding="utf-8", errors="replace").strip()
    if not raw:
        return False, "Sunday drain proof file is empty"
    try:
        obj = json.loads(raw)
    except Exception:
        return False, "Sunday drain proof must be valid JSON containing state=='PAUSED'"
    if not isinstance(obj, dict):
        return False, "Sunday drain proof JSON must be an object"
    state = str(obj.get("state") or obj.get("status") or "").strip().upper()
    if state == "PAUSED":
        return True, f"drain proof JSON state=PAUSED (age={int(max(0, age))}s)"
    jobs = obj.get("jobs")
    if isinstance(jobs, list) and jobs and all(str(j.get("state") or "").strip().upper() == "PAUSED" for j in jobs):
        return True, f"drain proof JSON all {len(jobs)} jobs PAUSED (age={int(max(0, age))}s)"
    return False, f"Sunday drain proof JSON state={state!r} != 'PAUSED'"


def check_export_window(
    *,
    now_tw: dt.datetime | None = None,
    allow_sunday: bool = False,
    sunday_drain_proof: Path | None = None,
    proof_max_age_sec: int = SUNDAY_PROOF_MAX_AGE_SEC,
    allow_holiday_date: str | None = None,
) -> tuple[bool, str]:
    """Enforce E2 weekend whitelist (Sat 09:30–13:30 TW; Sun 09:30–13:30 ONLY with --allow-sunday + fresh PAUSED JSON;
    or explicit Wei-approved holiday date 09:30–13:30 TW when in APPROVED_HOLIDAY_WINDOWS, equals today, and --allow-holiday-date is passed)."""
    if now_tw is not None:
        if now_tw.tzinfo is None:
            raise ValueError("now_tw must be timezone-aware")
        now = now_tw.astimezone(TW_TZ)
    else:
        now = now_tw_clock()

    date_iso = now.date().isoformat()
    stamp = now.strftime("%Y-%m-%d %H:%M %Z")
    if date_iso in BLOCKED_DATES:
        return False, f"BLOCKED date {date_iso}: {BLOCKED_DATES[date_iso]}"

    hhmm = now.hour * 60 + now.minute
    wd = now.weekday()  # Mon=0 .. Fri=4, Sat=5, Sun=6

    holiday_arg = str(allow_holiday_date).strip() if allow_holiday_date is not None else ""
    if holiday_arg:
        if holiday_arg not in APPROVED_HOLIDAY_WINDOWS:
            return (
                False,
                f"BLOCKED holiday date {holiday_arg!r}: not in approved holiday windows {sorted(APPROVED_HOLIDAY_WINDOWS)}",
            )
        if date_iso != holiday_arg:
            return (
                False,
                f"BLOCKED holiday date mismatch: current TW date {date_iso} != --allow-holiday-date {holiday_arg}",
            )
        if wd == 6:
            if not allow_sunday:
                return False, f"BLOCKED Sunday ({stamp}): pass --allow-sunday with --sunday-drain-proof (drain PAUSED)"
            ok, detail = verify_sunday_drain_paused_proof(sunday_drain_proof, max_age_sec=proof_max_age_sec)
            if not ok:
                return False, f"BLOCKED Sunday ({stamp}): {detail}"
        if not (SAT_WHITELIST_START <= hhmm < SAT_WHITELIST_END):
            return False, f"OUTSIDE approved holiday window (09:30-13:30 TW); now={stamp}"
        return True, f"Approved holiday 09:30-13:30 TW whitelist ({stamp})"

    if wd < 5:
        return False, f"BLOCKED weekday ({stamp}); export allowed ONLY Sat 09:30-13:30 TW (or Sun with --allow-sunday + PAUSED proof)"

    for blk_start, blk_end, blk_label in BLOCKED_WEEKEND_WINDOWS:
        if blk_start <= hhmm < blk_end:
            return False, f"BLOCKED weekend window: {blk_label}; now={stamp}"

    if wd == 5 and SAT_WHITELIST_START <= hhmm < SAT_WHITELIST_END:
        return True, f"Sat 09:30-13:30 TW whitelist ({stamp})"

    if wd == 6 and SUN_WHITELIST_START <= hhmm < SUN_WHITELIST_END:
        if not allow_sunday:
            return False, f"BLOCKED Sunday ({stamp}): pass --allow-sunday with --sunday-drain-proof (drain PAUSED)"
        ok, detail = verify_sunday_drain_paused_proof(sunday_drain_proof, max_age_sec=proof_max_age_sec)
        if not ok:
            return False, f"BLOCKED Sunday ({stamp}): {detail}"
        return True, f"Sun 09:30-13:30 TW whitelist + {detail} ({stamp})"

    return False, f"OUTSIDE weekend whitelist (09:30-13:30 TW); now={stamp}"


def validate_output_dir(out_dir: Path, *, local_mode: bool = False) -> Path:
    """F4: Remote mode refuses REPO_ROOT, /tmp, and any path outside /Volumes/FireCuda/."""
    resolved = out_dir.resolve()
    res_str = str(resolved)
    if not local_mode:
        repo_res = REPO_ROOT.resolve()
        if resolved == repo_res or repo_res in resolved.parents:
            raise ValueError(f"Refusing to write remote export data inside public repo ({repo_res}): {resolved}")
        if res_str.startswith(("/tmp", "/private/tmp", "/var/tmp")):
            raise ValueError(f"Refusing to write remote export data under temp dir: {resolved}")
        if not res_str.startswith(FIRECUDA_VOLUME_PREFIX):
            raise ValueError(
                f"Refusing to write remote export data outside {FIRECUDA_VOLUME_PREFIX}: {resolved}"
            )
    return out_dir


def resolve_lock_path(requested: Path | None, *, local_mode: bool = False) -> Path:
    """F4: Remote mode MUST use the exact SPEC §1.2 SHARED_D1_LOCK_PATH (no env/CLI override)."""
    if not local_mode:
        if requested is not None and requested.resolve() != SHARED_D1_LOCK_PATH.resolve():
            raise ValueError(
                f"Remote mode MUST use shared SPEC lock {SHARED_D1_LOCK_PATH} (refused override {requested})"
            )
        return SHARED_D1_LOCK_PATH
    return requested if requested is not None else SHARED_D1_LOCK_PATH


def is_overload_error(text: str) -> bool:
    low = (text or "").lower()
    return any(tok in low for tok in OVERLOAD_TOKENS)


def _extract_json_error_text(payload: Any) -> str:
    """Extract error fields from wrangler JSON payload; NEVER inspects query `results` rows (F6)."""
    parts: list[str] = []
    if isinstance(payload, dict):
        if payload.get("success") is False:
            parts.append("success=false")
        for key in ("error", "errors", "message", "notes"):
            val = payload.get(key)
            if val:
                parts.append(json.dumps(val, ensure_ascii=False))
    elif isinstance(payload, list):
        for item in payload:
            if isinstance(item, dict):
                if item.get("success") is False:
                    parts.append("success=false")
                for key in ("error", "errors", "message"):
                    val = item.get(key)
                    if val:
                        parts.append(json.dumps(val, ensure_ascii=False))
    return " ".join(parts)


@contextmanager
def acquire_serial_d1_lock(lock_path: Path) -> Iterator[None]:
    """Acquire shared non-blocking exclusive flock across all D1 tools (SPEC §1.2)."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = lock_path.open("a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise LockContentionError(
                f"Another D1 export/capture/benchmark holds {lock_path}; serial-only policy (exit 5)."
            ) from exc
        fh.seek(0)
        fh.truncate()
        fh.write(
            json.dumps(
                {
                    "pid": os.getpid(),
                    "script": "export_d1_domain.py",
                    "acquired_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                }
            )
            + "\n"
        )
        fh.flush()
        yield
    finally:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()


def execute_wrangler_d1_sql(
    db_name: str,
    sql: str,
    *,
    cwd: Path,
    wrangler_bin: str = "npx",
    config_path: Path | None = None,
    persist_to: Path | None = None,
    local_mode: bool = False,
    timeout_sec: int = DEFAULT_WRANGLER_TIMEOUT_SEC,
) -> tuple[str, list[dict[str, Any]], int]:
    """Execute one D1 SQL command via wrangler --json with ZERO retries on timeout/overload."""
    if wrangler_bin == "npx":
        cmd = ["npx", "wrangler", "d1", "execute", db_name]
    else:
        cmd = [wrangler_bin, "d1", "execute", db_name]
    if local_mode:
        cmd.append("--local")
        if persist_to is not None:
            cmd.extend(["--persist-to", str(persist_to)])
    else:
        cmd.append("--remote")
    if config_path is not None:
        cmd.extend(["--config", str(config_path)])
    cmd.extend(["--json", "--command", sql])

    env = dict(os.environ)
    env.setdefault("CI", "true")
    env.setdefault("WRANGLER_SEND_METRICS", "false")

    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            env=env,
        )
    except subprocess.TimeoutExpired as exc:
        raise TimeoutOrOverloadError(f"Wrangler D1 query timed out after {timeout_sec}s (0 retries)") from exc

    stderr_clean = sanitize_log_text(proc.stderr or "")
    if proc.returncode != 0:
        combined_err = sanitize_log_text((proc.stderr or "") + "\n" + (proc.stdout or ""))
        if is_overload_error(combined_err):
            raise TimeoutOrOverloadError(f"D1 overload/5xx error (0 retries): {combined_err[:240]}")
        err_detail = (stderr_clean.strip() or sanitize_log_text(proc.stdout or "").strip())[:240]
        raise ExportError(f"Wrangler exited rc={proc.returncode}: {err_detail}")

    if stderr_clean and is_overload_error(stderr_clean):
        raise TimeoutOrOverloadError(f"D1 overload detected on stderr (0 retries): {stderr_clean[:240]}")

    raw_out = proc.stdout or ""
    idx_arr = raw_out.find("[")
    idx_obj = raw_out.find("{")
    starts = [i for i in (idx_arr, idx_obj) if i >= 0]
    if not starts:
        raise ExportError(f"Wrangler returned non-JSON stdout (len={len(raw_out)})")
    json_slice = raw_out[min(starts) :]
    try:
        payload = json.loads(json_slice)
    except json.JSONDecodeError as exc:
        raise ExportError(f"Failed to parse wrangler JSON output: {exc}") from exc

    rows, rows_read = _parse_d1_result_payload(payload, source="wrangler")
    return raw_out, rows, rows_read


def _parse_d1_result_payload(payload: Any, *, source: str) -> tuple[list[dict[str, Any]], int]:
    """Shared fail-closed parse of a D1 result envelope (wrangler list or REST `result` list)."""
    err_text = _extract_json_error_text(payload)
    if err_text:
        err_clean = sanitize_log_text(err_text)
        if is_overload_error(err_clean):
            raise TimeoutOrOverloadError(f"D1 overload in JSON error field (0 retries): {err_clean[:240]}")
        raise ExportError(f"D1 query returned error: {err_clean[:240]}")

    entries = payload if isinstance(payload, list) else [payload]
    if not entries or not isinstance(entries[0], dict):
        raise ExportError(f"Unexpected empty {source} JSON envelope")
    entry = entries[0]
    if entry.get("success") is False:
        # F6: log ONLY non-row metadata keys, never str(entry) which could include results!
        safe_keys = sorted(k for k in entry.keys() if k != "results")
        raise ExportError(f"D1 query success=false (meta_keys={safe_keys})")
    rows = entry.get("results")
    if not isinstance(rows, list):
        raise ExportError(f"{source} JSON missing 'results' list")
    meta = entry.get("meta") or {}
    rows_read = int(meta.get("rows_read") or len(rows))
    return rows, rows_read


def _wrangler_oauth_config_path() -> Path:
    """Locate wrangler's OAuth config (macOS / XDG / legacy), same file `wrangler login` writes."""
    candidates = []
    xdg = os.environ.get("XDG_CONFIG_HOME")
    if xdg:
        candidates.append(Path(xdg) / ".wrangler" / "config" / "default.toml")
    home = Path.home()
    candidates += [
        home / "Library" / "Preferences" / ".wrangler" / "config" / "default.toml",
        home / ".config" / ".wrangler" / "config" / "default.toml",
        home / ".wrangler" / "config" / "default.toml",
    ]
    for c in candidates:
        if c.is_file():
            return c
    raise ExportError("wrangler OAuth config not found; run `wrangler login` or set CLOUDFLARE_API_TOKEN")


class RestD1Client:
    """D1 HTTP API transport (12/19 #581): one HTTPS request per page, no node/wrangler process startup.

    Auth: CLOUDFLARE_API_TOKEN if set; otherwise wrangler's OAuth token, refreshed via `wrangler whoami`
    when it is within REST_TOKEN_REFRESH_MARGIN_SEC of expiry. The token is never logged or written.
    Error policy matches wrangler transport: 0 retries; overload/5xx/timeout -> TimeoutOrOverloadError (exit 2).
    """

    def __init__(
        self,
        *,
        db_name: str,
        account_id: str,
        wrangler_cwd: Path,
        config_path: Path | None = None,
        wrangler_bin: str = "npx",
        timeout_sec: int = DEFAULT_WRANGLER_TIMEOUT_SEC,
        opener: Callable[..., Any] | None = None,
        clock: Callable[[], float] = time.time,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if not re.fullmatch(r"[0-9a-f]{32}", account_id or ""):
            raise ExportError("REST transport requires --account-id (32 hex chars) or CLOUDFLARE_ACCOUNT_ID")
        self.account_id = account_id
        self.wrangler_cwd = wrangler_cwd
        self.wrangler_bin = wrangler_bin
        self.timeout_sec = timeout_sec
        self._opener = opener or urllib.request.urlopen
        self._clock = clock
        self._sleep = sleeper
        self._env_token = os.environ.get("CLOUDFLARE_API_TOKEN") or None
        self._token: str | None = None
        self._token_exp: float | None = None
        self.database_id = self._resolve_database_id(db_name, config_path or (wrangler_cwd / "wrangler.toml"))

    @staticmethod
    def _resolve_database_id(db_name: str, toml_path: Path) -> str:
        import tomllib  # lazy: py>=3.11 only; keeps wrangler transport importable on py3.9 (CR F2)

        cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
        envs = [cfg] + [v for v in (cfg.get("env") or {}).values() if isinstance(v, dict)]
        for scope in envs:
            for b in scope.get("d1_databases") or []:
                if b.get("database_name") == db_name and b.get("database_id"):
                    return str(b["database_id"])
        raise ExportError(f"database_id for {db_name!r} not found in {toml_path.name}")

    def _load_oauth(self) -> None:
        import tomllib  # lazy (CR F2)

        cfg = tomllib.loads(_wrangler_oauth_config_path().read_text(encoding="utf-8"))
        tok = cfg.get("oauth_token")
        if not tok:
            raise ExportError("wrangler OAuth token missing; run `wrangler login`")
        self._token = str(tok)
        exp = cfg.get("expiration_time")
        if isinstance(exp, dt.datetime):
            self._token_exp = exp.timestamp()
        elif exp:
            self._token_exp = dt.datetime.fromisoformat(str(exp).replace("Z", "+00:00")).timestamp()
        else:
            self._token_exp = None

    def _refresh_via_wrangler(self) -> None:
        cmd = ["npx", "wrangler", "whoami"] if self.wrangler_bin == "npx" else [self.wrangler_bin, "whoami"]
        env = dict(os.environ)
        env.setdefault("WRANGLER_SEND_METRICS", "false")
        subprocess.run(cmd, cwd=str(self.wrangler_cwd), capture_output=True, text=True, timeout=120, env=env)

    def token(self) -> str:
        if self._env_token:
            return self._env_token
        if self._token is None:
            self._load_oauth()
        if self._token_exp is not None and self._token_exp - self._clock() < REST_TOKEN_REFRESH_MARGIN_SEC:
            wait = self._token_exp - self._clock() + REST_TOKEN_POST_EXPIRY_WAIT_SEC
            if wait > 0:
                self._sleep(wait)
            self._refresh_via_wrangler()
            self._load_oauth()
            if self._token_exp is not None and self._token_exp - self._clock() < REST_TOKEN_REFRESH_MARGIN_SEC:
                raise ExportError("wrangler OAuth token still near expiry after refresh; run `wrangler login`")
        assert self._token is not None
        return self._token

    def query(self, sql: str) -> tuple[str, list[dict[str, Any]], int]:
        url = (
            f"https://api.cloudflare.com/client/v4/accounts/{self.account_id}"
            f"/d1/database/{self.database_id}/query"
        )
        body = json.dumps({"sql": sql}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={"Authorization": "Bearer " + self.token(), "Content-Type": "application/json"},
        )
        secrets = tuple(x for x in (self._token, self._env_token, self.account_id, self.database_id) if x)
        try:
            with self._opener(req, timeout=self.timeout_sec) as resp:
                raw = resp.read(REST_MAX_RESPONSE_BYTES + 1)
                clen = None
                try:
                    hdr = resp.headers.get("Content-Length") if getattr(resp, "headers", None) is not None else None
                    clen = int(hdr) if hdr is not None else None
                except (TypeError, ValueError):
                    clen = None
        except urllib.error.HTTPError as exc:
            try:
                detail = sanitize_log_text(exc.read(4096).decode("utf-8", "replace"), secrets)
            except Exception:  # body read itself failed (timeout/reset): classify by status only (CR F3a)
                detail = ""
            if exc.code >= 500 or exc.code == 429 or is_overload_error(detail):
                raise TimeoutOrOverloadError(f"D1 REST HTTP {exc.code} overload/5xx (0 retries): {detail[:240]}") from exc
            raise ExportError(f"D1 REST HTTP {exc.code}: {detail[:240]}") from exc
        except (TimeoutError, OSError, http.client.HTTPException) as exc:  # CR F3b: IncompleteRead etc.
            raise TimeoutOrOverloadError(
                f"D1 REST transport timeout/network error (0 retries): {sanitize_log_text(str(exc), secrets)[:240]}"
            ) from exc
        if len(raw) > REST_MAX_RESPONSE_BYTES:
            raise ExportError(f"D1 REST page response exceeds {REST_MAX_RESPONSE_BYTES} bytes; lower --page-size")
        if clen is not None and len(raw) != clen:
            raise TimeoutOrOverloadError(f"D1 REST response truncated ({len(raw)} of {clen} bytes, 0 retries)")
        try:
            text = raw.decode("utf-8")
            envelope = json.loads(text)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            # Truncated / garbled transport body -> treat as transport failure (exit 2 + cooldown), CR F3c.
            raise TimeoutOrOverloadError(f"D1 REST body not valid JSON (transport, 0 retries): {type(exc).__name__}") from exc
        if not isinstance(envelope, dict):
            raise ExportError("Unexpected D1 REST envelope type")
        if envelope.get("success") is False or envelope.get("errors"):
            err_clean = sanitize_log_text(_extract_json_error_text(envelope), secrets)
            if is_overload_error(err_clean):
                raise TimeoutOrOverloadError(f"D1 overload in REST error field (0 retries): {err_clean[:240]}")
            raise ExportError(f"D1 REST query returned error: {err_clean[:240]}")
        rows, rows_read = _parse_d1_result_payload(envelope.get("result") or [], source="rest")
        return text, rows, rows_read


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    with tmp.open("rb") as fh:
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def _init_hasher_from_file_prefix(path: Path, nbytes: int) -> Any:
    """F2 (r3): Seed an incremental SHA-256 hasher ONCE from an existing committed prefix on resume."""
    h = hashlib.sha256()
    rem = nbytes
    with path.open("rb") as fh:
        while rem > 0:
            chunk = fh.read(min(65536, rem))
            if not chunk:
                break
            h.update(chunk)
            rem -= len(chunk)
    return h


def _sha256_file_prefix(path: Path, nbytes: int) -> str:
    return _init_hasher_from_file_prefix(path, nbytes).hexdigest()


def load_export_state(
    state_path: Path,
    *,
    domain: str,
    db_name: str,
    schema_sha: str,
    force_resume_cooldown: bool = False,
) -> dict[str, Any]:
    if not state_path.is_file():
        return {
            "schema": "stockvision-cloudsql-export-state-v2",
            "domain": domain,
            "db_name": db_name,
            "logical_schema_sha256": schema_sha,
            "tables": {},
            "total_rows_read": 0,
            "live_sqlite_sequence": {},
            "last_overload_abort_utc": None,
        }
    state = json.loads(state_path.read_text(encoding="utf-8"))
    # Suggestion #5: Validate resume provenance (domain, db_name, logical_schema_sha256)
    if state.get("domain") != domain or state.get("db_name") != db_name:
        raise ExportError(
            f"Resume state mismatch: state=({state.get('domain')}, {state.get('db_name')}) vs requested=({domain}, {db_name}). Use a fresh out_dir."
        )
    prev_sha = state.get("logical_schema_sha256")
    if prev_sha and prev_sha != schema_sha:
        raise ExportError(
            "Resume state logical_schema_sha256 mismatch (schema changed since prior export). Use a fresh out_dir."
        )
    # Suggestion #4: Overload cooldown backoff (15 min)
    last_abort = state.get("last_overload_abort_utc")
    if last_abort and not force_resume_cooldown:
        try:
            abort_dt = dt.datetime.fromisoformat(str(last_abort))
            elapsed = (dt.datetime.now(dt.timezone.utc) - abort_dt).total_seconds()
            if 0 <= elapsed < OVERLOAD_COOLDOWN_SEC:
                raise TimeoutOrOverloadError(
                    f"Refusing resume within {OVERLOAD_COOLDOWN_SEC}s cooldown after prior exit 2 overload (elapsed={int(elapsed)}s)"
                )
        except TimeoutOrOverloadError:
            raise
        except Exception:
            pass
    return state


def _truncate_jsonl_to_committed_bytes(jsonl_path: Path, committed_bytes: int) -> None:
    if not jsonl_path.exists():
        if committed_bytes > 0:
            raise ExportError(f"State claims {committed_bytes} bytes for {jsonl_path.name} but file is missing")
        return
    actual = jsonl_path.stat().st_size
    if actual > committed_bytes:
        with jsonl_path.open("r+b") as fh:
            fh.truncate(committed_bytes)
            fh.flush()
            os.fsync(fh.fileno())
    elif actual < committed_bytes:
        raise ExportError(f"Corrupt resume: {jsonl_path.name} size {actual} < committed {committed_bytes}")


def export_domain(
    *,
    logical_schema: dict[str, Any],
    db_name: str,
    out_dir: Path,
    exclusions: dict[str, Any],
    lock_path: Path | None = None,
    wrangler_cwd: Path = DEFAULT_WRANGLER_CWD,
    wrangler_bin: str = "npx",
    config_path: Path | None = None,
    persist_to: Path | None = None,
    local_mode: bool = False,
    dry_run: bool = False,
    page_size_override: int | None = None,
    sleep_sec: float = MIN_SLEEP_SECONDS,
    allow_sunday: bool = False,
    sunday_drain_proof: Path | None = None,
    allow_holiday_date: str | None = None,
    now_fn: Callable[[], dt.datetime] = now_tw_clock,
    skip_window_for_local: bool = False,
    max_rows_read_budget: int | None = None,
    selected_tables: list[str] | None = None,
    query_fn: Callable[[str], tuple[str, list[dict[str, Any]], int]] | None = None,
    on_page_committed: Callable[[str, int], None] | None = None,
    force_resume_cooldown: bool = False,
    transport: str = "wrangler",
    account_id: str | None = None,
) -> dict[str, Any]:
    """Export all non-excluded tables for one domain with full E2/F1-F4/F6/F7 guardrails."""
    if transport not in ("wrangler", "rest"):
        raise ValueError(f"transport must be wrangler|rest, got {transport!r}")
    if transport == "rest" and local_mode:
        raise ValueError("REST transport is remote-only; use --transport wrangler with --local")
    page_cap = REST_MAX_PAGE_SIZE if transport == "rest" else None
    rest_client: RestD1Client | None = None
    validate_logical_schema_v2(logical_schema)
    domain = str(logical_schema["domain"])
    schema_sha = logical_schema_digest(logical_schema)

    validate_output_dir(out_dir, local_mode=local_mode)
    effective_lock = resolve_lock_path(lock_path, local_mode=local_mode)

    if not local_mode and sleep_sec < MIN_SLEEP_SECONDS:
        raise ValueError(f"sleep_sec={sleep_sec} violates E2 minimum {MIN_SLEEP_SECONDS}s between pages")

    if not (local_mode and skip_window_for_local):
        ok, reason = check_export_window(
            now_tw=now_fn(),
            allow_sunday=allow_sunday,
            sunday_drain_proof=sunday_drain_proof,
            allow_holiday_date=allow_holiday_date,
        )
        if not ok:
            raise WindowClosedError(reason)

    all_tables = list(logical_schema["tables"])
    tables = [t for t in all_tables if not is_table_excluded(domain, str(t["name"]), exclusions)]
    if selected_tables:
        sel = set(selected_tables)
        tables = [t for t in tables if str(t["name"]) in sel]
        missing = sel - {str(t["name"]) for t in tables}
        if missing:
            raise ValueError(f"Requested tables not found (or excluded) in {domain}: {sorted(missing)}")

    # F3: In remote mode, rows_read circuit breaker MUST be enabled (never default-off!)
    if max_rows_read_budget is None:
        if dry_run:
            effective_budget = max(500, len(tables) * 100)
        elif not local_mode:
            raise ExportError(
                "Remote export requires --max-rows-read-budget (F3: rows_read circuit breaker cannot be disabled in remote mode)"
            )
        else:
            effective_budget = None
    else:
        if max_rows_read_budget <= 0:
            raise ValueError(f"max_rows_read_budget must be > 0, got {max_rows_read_budget}")
        effective_budget = max_rows_read_budget

    def _run_q(sql: str) -> tuple[str, list[dict[str, Any]], int]:
        nonlocal rest_client
        if query_fn is not None:
            return query_fn(sql)
        if transport == "rest":
            if rest_client is None:
                rest_client = RestD1Client(
                    db_name=db_name,
                    account_id=account_id or os.environ.get("CLOUDFLARE_ACCOUNT_ID", ""),
                    wrangler_cwd=wrangler_cwd,
                    config_path=config_path,
                    wrangler_bin=wrangler_bin,
                )
            return rest_client.query(sql)
        return execute_wrangler_d1_sql(
            db_name,
            sql,
            cwd=wrangler_cwd,
            wrangler_bin=wrangler_bin,
            config_path=config_path,
            persist_to=persist_to,
            local_mode=local_mode,
        )

    out_dir.mkdir(parents=True, exist_ok=True)
    explain_dir = out_dir / "explain"
    explain_dir.mkdir(parents=True, exist_ok=True)
    state_path = out_dir / "export_state.json"
    watermarks_path = out_dir / "watermarks.json"

    with acquire_serial_d1_lock(effective_lock):
        if dry_run:
            estimates: list[dict[str, Any]] = []
            dry_rows_read = 0
            for tmeta in tables:
                tname = str(tmeta["name"])
                psize = page_size_override if page_size_override is not None else default_page_size_for_table(tmeta)
                validate_page_size(tmeta, psize, max_page_size=page_cap)

                # 1. EXPLAIN & verify keyset resume SQL
                ex_sql = build_explain_sql(tmeta, psize, max_page_size=page_cap)
                _, ex_rows, ex_rr = _run_q(ex_sql)
                dry_rows_read += ex_rr
                ex_details = verify_explain_plan(tmeta, ex_rows)
                _atomic_write_json(
                    explain_dir / f"{tname}.explain.json",
                    {"table": tname, "sql": ex_sql, "details": ex_details},
                )

                # 2. EXPLAIN & verify actual first-page SQL (F3: bounded LIMIT scan, no TEMP B-TREE)
                fp_ex_sql = build_first_page_explain_sql(tmeta, psize, max_page_size=page_cap)
                _, fp_rows, fp_rr = _run_q(fp_ex_sql)
                dry_rows_read += fp_rr
                fp_details = verify_explain_plan(tmeta, fp_rows, allow_bounded_first_page_scan=True)
                _atomic_write_json(
                    explain_dir / f"{tname}.first_page.explain.json",
                    {
                        "table": tname,
                        "sql": fp_ex_sql,
                        "details": fp_details,
                        "first_page_bounded_limit_scan": any("SCAN" in d.upper() for d in fp_details),
                    },
                )

                est: dict[str, Any] = {
                    "table": tname,
                    "without_rowid": bool(tmeta["without_rowid"]),
                    "page_size": psize,
                    "explain": ex_details,
                    "first_page_explain": fp_details,
                }
                if not tmeta["without_rowid"]:
                    # F3: Scalar subqueries for MIN/MAX -> SEARCH x2, EXPLAIN verified BEFORE running!
                    mm_sql = build_dry_run_minmax_sql(tmeta)
                    mm_ex_sql = "EXPLAIN QUERY PLAN " + mm_sql
                    _, mm_ex_rows, mm_ex_rr = _run_q(mm_ex_sql)
                    dry_rows_read += mm_ex_rr
                    mm_ex_details = verify_explain_plan(tmeta, mm_ex_rows)
                    _atomic_write_json(
                        explain_dir / f"{tname}.dryrun.explain.json",
                        {"table": tname, "sql": mm_ex_sql, "details": mm_ex_details},
                    )
                    _, mm_rows, mm_rr = _run_q(mm_sql)
                    dry_rows_read += mm_rr
                    r0 = mm_rows[0] if mm_rows else {}
                    min_id = r0.get("min_rowid")
                    max_id = r0.get("max_rowid")
                    est["min_rowid"] = min_id
                    est["max_rowid"] = max_id
                    est["dryrun_explain"] = mm_ex_details
                    est["estimated_rowid_span"] = (
                        (int(max_id) - int(min_id) + 1)
                        if (min_id is not None and max_id is not None)
                        else 0
                    )
                else:
                    est["min_rowid"] = None
                    est["max_rowid"] = None
                    est["estimated_rowid_span"] = None

                if effective_budget is not None and dry_rows_read > (2 * effective_budget):
                    raise RowsReadBudgetError(
                        f"Dry-run rows_read={dry_rows_read} exceeded 2x budget ({2 * effective_budget}) on {tname}"
                    )
                estimates.append(est)

            summary = {
                "schema": "stockvision-cloudsql-export-dryrun-v2",
                "domain": domain,
                "db_name": db_name,
                "tables_count": len(estimates),
                "dry_run_rows_read": dry_rows_read,
                "estimates": estimates,
            }
            _atomic_write_json(out_dir / "dry_run_estimate.json", summary)
            return summary

        state = load_export_state(
            state_path,
            domain=domain,
            db_name=db_name,
            schema_sha=schema_sha,
            force_resume_cooldown=force_resume_cooldown,
        )
        total_rows_read = int(state.get("total_rows_read") or 0)

        # Suggestion #6: capture live sqlite_sequence at export time when present
        try:
            _, seq_rows, seq_rr = _run_q("SELECT name, seq FROM sqlite_sequence;")
            total_rows_read += seq_rr
            live_seq = {
                str(r["name"]): int(r["seq"])
                for r in seq_rows
                if isinstance(r, dict) and r.get("name") is not None and r.get("seq") is not None
            }
            state["live_sqlite_sequence"] = live_seq
        except TimeoutOrOverloadError:
            state["last_overload_abort_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
            _atomic_write_json(state_path, state)
            raise
        except Exception as exc:
            # S2 (r3): Ignore ONLY missing sqlite_sequence table (DB without AUTOINCREMENT);
            # auth / HTTP 5xx / network / CLI errors MUST fail closed!
            if "no such table" in str(exc).lower():
                state.setdefault("live_sqlite_sequence", {})
            else:
                raise

        for tmeta in tables:
            tname = str(tmeta["name"])
            psize = page_size_override if page_size_override is not None else default_page_size_for_table(tmeta)
            validate_page_size(tmeta, psize, max_page_size=page_cap)
            tstate = state["tables"].setdefault(
                tname,
                {
                    "without_rowid": bool(tmeta["without_rowid"]),
                    "last_rowid": None,
                    "last_pk": None,
                    "rows": 0,
                    "pages": 0,
                    "jsonl_bytes": 0,
                    "jsonl_sha256": hashlib.sha256(b"").hexdigest(),
                    "done": False,
                },
            )
            if tstate.get("done"):
                continue

            jsonl_path = out_dir / f"{tname}.jsonl"
            committed_bytes = int(tstate["jsonl_bytes"])
            _truncate_jsonl_to_committed_bytes(jsonl_path, committed_bytes)
            if not jsonl_path.exists():
                jsonl_path.touch()
            # F2 (r3): Maintain O(n) incremental SHA-256 hasher per table; seed from disk ONCE only on resume!
            table_hasher = (
                _init_hasher_from_file_prefix(jsonl_path, committed_bytes)
                if committed_bytes > 0
                else hashlib.sha256()
            )

            # Mandatory EXPLAIN verification (keyset + first page) before paging
            ex_sql = build_explain_sql(tmeta, psize, max_page_size=page_cap)
            try:
                _, ex_rows, ex_rr = _run_q(ex_sql)
            except TimeoutOrOverloadError:
                state["last_overload_abort_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
                _atomic_write_json(state_path, state)
                raise
            total_rows_read += ex_rr
            ex_details = verify_explain_plan(tmeta, ex_rows)
            _atomic_write_json(explain_dir / f"{tname}.explain.json", {"table": tname, "sql": ex_sql, "details": ex_details})

            fp_ex_sql = build_first_page_explain_sql(tmeta, psize, max_page_size=page_cap)
            try:
                _, fp_rows, fp_rr = _run_q(fp_ex_sql)
            except TimeoutOrOverloadError:  # CR F4: stamp cooldown like every other remote call
                state["last_overload_abort_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
                _atomic_write_json(state_path, state)
                raise
            total_rows_read += fp_rr
            fp_details = verify_explain_plan(tmeta, fp_rows, allow_bounded_first_page_scan=True)
            _atomic_write_json(
                explain_dir / f"{tname}.first_page.explain.json",
                {
                    "table": tname,
                    "sql": fp_ex_sql,
                    "details": fp_details,
                    "first_page_bounded_limit_scan": any("SCAN" in d.upper() for d in fp_details),
                },
            )

            pk_cols = [str(c["name"]) for c in pk_columns_of(tmeta)]

            while True:
                if not (local_mode and skip_window_for_local):
                    ok, reason = check_export_window(
                        now_tw=now_fn(),
                        allow_sunday=allow_sunday,
                        sunday_drain_proof=sunday_drain_proof,
                        allow_holiday_date=allow_holiday_date,
                    )
                    if not ok:
                        state["total_rows_read"] = total_rows_read
                        _atomic_write_json(state_path, state)
                        raise WindowClosedError(f"Mid-export window closed: {reason}")

                if tmeta["without_rowid"]:
                    page_sql = build_keyset_sql(tmeta, last_pk=tstate["last_pk"], limit=psize, max_page_size=page_cap)
                else:
                    page_sql = build_keyset_sql(tmeta, last_rowid=tstate["last_rowid"], limit=psize, max_page_size=page_cap)

                try:
                    _, rows, rows_read = _run_q(page_sql)
                except TimeoutOrOverloadError:
                    state["total_rows_read"] = total_rows_read
                    state["last_overload_abort_utc"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
                    _atomic_write_json(state_path, state)
                    raise
                total_rows_read += rows_read

                if effective_budget is not None and total_rows_read > (2 * effective_budget):
                    state["total_rows_read"] = total_rows_read
                    _atomic_write_json(state_path, state)
                    raise RowsReadBudgetError(
                        f"rows_read={total_rows_read} exceeded 2x budget ({2 * effective_budget}); circuit breaker tripped (exit 6)."
                    )

                if not rows:
                    tstate["done"] = True
                    tstate["jsonl_sha256"] = table_hasher.hexdigest()
                    state["total_rows_read"] = total_rows_read
                    state["last_overload_abort_utc"] = None
                    _atomic_write_json(state_path, state)
                    break

                # Write page bytes + fsync BEFORE atomically updating state (SIGKILL crash-safe!)
                encoded = "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows).encode("utf-8")
                with jsonl_path.open("ab") as fh:
                    fh.write(encoded)
                    fh.flush()
                    os.fsync(fh.fileno())
                    new_bytes = fh.tell()
                table_hasher.update(encoded)

                last_row = rows[-1]
                if tmeta["without_rowid"]:
                    tstate["last_pk"] = [
                        int(last_row[c][len(BIGINT_PREFIX):])
                        if isinstance(last_row[c], str) and last_row[c].startswith(BIGINT_PREFIX)
                        else last_row[c]
                        for c in pk_cols
                    ]
                else:
                    tstate["last_rowid"] = int(last_row["__d1_rowid"])
                tstate["rows"] = int(tstate["rows"]) + len(rows)
                tstate["pages"] = int(tstate["pages"]) + 1
                tstate["jsonl_bytes"] = new_bytes
                tstate["jsonl_sha256"] = table_hasher.hexdigest()
                if len(rows) < psize:
                    tstate["done"] = True
                state["total_rows_read"] = total_rows_read
                state["last_overload_abort_utc"] = None
                _atomic_write_json(state_path, state)

                if on_page_committed is not None:
                    on_page_committed(tname, int(tstate["pages"]))

                if tstate["done"]:
                    break
                if sleep_sec > 0:
                    time.sleep(sleep_sec)

        watermarks = {
            "schema": "stockvision-cloudsql-export-watermarks-v2",
            "domain": domain,
            "db_name": db_name,
            "logical_schema_sha256": schema_sha,
            "completed_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
            "total_rows_read": total_rows_read,
            "live_sqlite_sequence": state.get("live_sqlite_sequence") or {},
            "tables": state["tables"],
        }
        _atomic_write_json(watermarks_path, watermarks)
        return watermarks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Card #684 (S0-5 r2) generic 7-domain D1 keyset exporter.")
    parser.add_argument("--logical-schema", type=Path, required=True, help="S0-1 v2 logical schema JSON.")
    parser.add_argument("--db", required=True, help="D1 database name.")
    parser.add_argument("--out-dir", type=Path, default=None, help="Output dir (FireCuda scratch for remote).")
    parser.add_argument("--exclusions", type=Path, default=None)
    parser.add_argument("--lock-path", type=Path, default=None, help="Lock file (remote mode enforces SPEC shared lock).")
    parser.add_argument("--wrangler-cwd", type=Path, default=DEFAULT_WRANGLER_CWD)
    parser.add_argument("--wrangler-bin", default="npx")
    parser.add_argument("--config", type=Path, default=None)
    parser.add_argument("--persist-to", type=Path, default=None)
    parser.add_argument("--local", action="store_true", help="Run against local wrangler D1 (testing only).")
    parser.add_argument("--skip-window-for-local", action="store_true")
    parser.add_argument("--dry-run", action="store_true", help="EXPLAIN + scalar MIN/MAX(rowid) estimate (0 JSONL writes).")
    parser.add_argument("--page-size", type=int, default=None)
    parser.add_argument("--sleep-sec", type=float, default=MIN_SLEEP_SECONDS)
    parser.add_argument("--allow-sunday", action="store_true")
    parser.add_argument("--sunday-drain-proof", type=Path, default=None)
    parser.add_argument(
        "--allow-holiday-date",
        default=None,
        help="Explicit Wei-approved holiday date (YYYY-MM-DD, e.g. 2027-01-01) for 09:30-13:30 TW export window.",
    )
    parser.add_argument("--max-rows-read-budget", type=int, default=None, help="Required for remote mode (exit 6 at >2x).")
    parser.add_argument("--tables", default=None, help="Optional comma-separated table subset.")
    parser.add_argument("--force-resume-cooldown", action="store_true")
    parser.add_argument(
        "--transport",
        choices=("wrangler", "rest"),
        default="wrangler",
        help="D1 call path: wrangler subprocess (default) or D1 HTTP API (remote only; pages up to 5,000 rows).",
    )
    parser.add_argument("--account-id", default=None, help="Cloudflare account id for --transport rest.")
    args = parser.parse_args(argv)

    logical_schema = json.loads(args.logical_schema.read_text(encoding="utf-8"))
    domain = str(logical_schema.get("domain") or "")
    out_dir = args.out_dir if args.out_dir is not None else (DEFAULT_OUT_ROOT / domain)
    exclusions = load_exclusions(args.exclusions)
    selected = [s.strip() for s in args.tables.split(",") if s.strip()] if args.tables else None

    try:
        res = export_domain(
            logical_schema=logical_schema,
            db_name=args.db,
            out_dir=out_dir,
            exclusions=exclusions,
            lock_path=args.lock_path,
            wrangler_cwd=args.wrangler_cwd,
            wrangler_bin=args.wrangler_bin,
            config_path=args.config,
            persist_to=args.persist_to,
            local_mode=args.local,
            dry_run=args.dry_run,
            page_size_override=args.page_size,
            sleep_sec=args.sleep_sec,
            allow_sunday=args.allow_sunday,
            sunday_drain_proof=args.sunday_drain_proof,
            allow_holiday_date=args.allow_holiday_date,
            skip_window_for_local=args.skip_window_for_local,
            max_rows_read_budget=args.max_rows_read_budget,
            selected_tables=selected,
            force_resume_cooldown=args.force_resume_cooldown,
            transport=args.transport,
            account_id=args.account_id,
        )
    except ExportError as exc:
        sys.stderr.write(f"EXPORT_STOP[rc={exc.exit_code}]: {sanitize_log_text(str(exc))}\n")
        return exc.exit_code
    except Exception as exc:
        sys.stderr.write(f"EXPORT_ERROR: {sanitize_log_text(str(exc))}\n")
        return EXIT_GENERAL_ERROR

    if args.dry_run:
        print(f"DRY_RUN_OK: domain={domain} tables={res['tables_count']} rows_read={res['dry_run_rows_read']}")
    else:
        total_rows = sum(int(t["rows"]) for t in res["tables"].values())
        print(f"EXPORT_OK: domain={domain} tables={len(res['tables'])} rows={total_rows} rows_read={res['total_rows_read']}")
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
