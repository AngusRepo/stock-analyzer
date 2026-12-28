"""Cloud SQL Stage 1 (S1-5, board#789 / #581): Daily L0/L1/L2 parity and Saturday
weekly full-table COUNT + <200k canonical checksum verification.

SPEC references:
  - SPEC §4.3 (daily 05:00 TW L0/L1/L2 bounded 3-day indexed window; small tables
    <20,000 rows full L0; Saturday weekly exact COUNT + <200k full-table checksum)
  - SPEC §9a Q2 (clock columns allow <= 2.0s tolerance; all other columns diff 0;
    reconcile always uses D1 values)
  - SPEC §3.6 (`pg_mirror.parity_runs_v1` & `pg_mirror.reconcile_queue_v1`)
  - SPEC §3.9b / SECURITY_REVIEW S-F (strict logging hygiene: counts, table names,
    run_id, run_date, level, status, error_class, SQLSTATE only; NEVER log SQL
    text, bind parameters, cell values, DSNs, or raw PG error messages)
  - SECURITY_REVIEW §10-8 (scope discipline: daily parity inspects ONLY the recent
    3-day indexed change window and is strictly a second-line verification control;
    primary missed-write detection is guaranteed by design-level markers —
    write-ahead `inflight`, `budget` table_dirty, KV `pg_mirror:lost:*`,
    `unmirrored_context`, and apply rowcount reconcile)
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import heapq
import json
import logging
import math
from pathlib import Path
import re
import sqlite3
import struct
import time
from typing import AbstractSet, Any, Callable, Iterable, Mapping, Protocol, Sequence
import uuid
from zoneinfo import ZoneInfo

from pg_mirror import catchup as pg_catchup
from pg_mirror.d1_reader import (
    CatchupError,
    D1OverloadStopError,
    D1QueryResult,
    D1RateLimit429Error,
    D1SqlError,
    ExplainGateError,
    GuardedD1Reader,
    LearningD1ReaderProtocol,
    RemoteLearningD1Reader,
    RowsReadCircuitBreakerError,
    SqliteLearningD1Reader,
    explain_plan_has_scan,
    is_overload_7429_error,
)
from pg_mirror.reload_pending import (
    ReloadPendingReadError,
    query_active_reload_pending_marker,
    query_needs_weekend_reload_tables,
    query_reload_pending_state,
)

logger = logging.getLogger("pg_mirror.parity")

TW_TZ = ZoneInfo("Asia/Taipei")

PARITY_REPORT_SCHEMA = "stockvision-pg-mirror-parity-v1"
CHECKSUM_ALGORITHM = "canonical-sha256-v1"
# PG16 forbids `pg_*` user schema names (SQLSTATE 42939 ReservedName); aligned with S1-3 `pg_mirror_schema.sql`.
DEFAULT_MIRROR_SCHEMA = "sv_mirror"

# ── SPEC §4.3 / §9a Q2 / §14-8..11 / B2 / B6 / E2 / CR r6 F1 defaults ───────
DEFAULT_DAILY_WINDOW_DAYS = 3
# CR r6 F1 (SPEC 12/22 Supplement #1 & #4) + CR r9 S1 (SPEC 12/23 Appendix #3):
# 10 late-maturing tables require a 28-day daily window (10 trading days + verification + Lunar New
# Year buffer; `strategy_evidence_rebuild_runs_v5` ~8d lag, `strategy_marginal_edge_dates_v4` ~7d lag)
# when `daily_window_days` is not set in S1-0 `catchup_keyrange_overrides.json`. Explicit JSON
# `daily_window_days` always takes precedence. All 10 are excluded from F1 vacuous exemption.
DEFAULT_LATE_MATURING_DAILY_WINDOW_DAYS = 28
DEFAULT_LATE_MATURING_TABLES: frozenset[str] = frozenset(
    {
        "price_horizon_labels_v1",
        "price_horizon_labels_v2",
        "price_horizon_label_rejections_v1",
        "price_horizon_label_rejections_v2",
        "canonical_selection_outcomes_v1",
        "canonical_selection_labels_v4",
        "canonical_selection_label_rejections_v4",
        "meta_shadow_decisions",
        "strategy_evidence_rebuild_runs_v5",
        "strategy_marginal_edge_dates_v4",
    }
)
DEFAULT_L2_SAMPLE_SIZE = 200
DEFAULT_CLOCK_TOLERANCE_SECONDS = 2.0
DEFAULT_SMALL_TABLE_ROW_THRESHOLD = 20_000
DEFAULT_WEEKLY_CHECKSUM_MAX_ROWS = 200_000
# SPEC §14-8 & §14-9: daily cap = 1,000,000; weekly cap = 10,000,000 (fixed).
DEFAULT_MAX_ROWS_READ_PER_RUN = 1_000_000
DEFAULT_WEEKLY_MAX_ROWS_READ_PER_RUN = 10_000_000
DEFAULT_SLOW_QUERY_THRESHOLD_SEC = 5.0
DEFAULT_SLOW_QUERY_COOLDOWN_SEC = 60.0
DEFAULT_L2_PK_FETCH_LIMIT = 50_000
# CR r4 F1 / SPEC §14-11: Cloudflare D1 hard cap is 100 result columns & 100 bound params per SELECT.
D1_MAX_RESULT_COLUMNS = 100
D1_MAX_BOUND_PARAMS = 100
DEFAULT_L1_MAX_COLUMNS_PER_QUERY = 90
# CR r4 F2 / SPEC §14-11: Cloudflare D1 hard cap is 50 MB per response; cap weekly pages at
# <= 1,000 rows and adaptively target <= 20 MB per page so wide JSON tables never trip code 7500.
D1_MAX_RESPONSE_BYTES = 50 * 1024 * 1024
DEFAULT_WEEKLY_PAGE_SIZE = 1_000
MAX_WEEKLY_PAGE_SIZE = 1_000
MIN_WEEKLY_PAGE_SIZE = 10
WEEKLY_PROBE_PAGE_SIZE = 50
TARGET_WEEKLY_PAGE_BYTES = 20 * 1024 * 1024
DEFAULT_HORIZON_VALUES: tuple[int, ...] = (1, 3, 5, 10, 20, 60)

EXIT_OK = 0
EXIT_OVERLOAD_7429 = 2
EXIT_EXPLAIN_FAILED = 4
EXIT_ROWS_READ_BREAKER = 6
EXIT_ROWS_READ_UNAVAILABLE = 7
EXIT_OVERRIDES_MISSING = 8
MAX_DIFF_TABLES_IN_SUMMARY = 20

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TS_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2})(?:\.(\d{1,6})\d*)?(Z|[+-]\d{2}(?::?\d{2})?)?$"
)
_CLOCK_DEFAULT_RE = re.compile(
    r"(?:current_timestamp|datetime\s*\(\s*'now'|strftime\s*\([^)]*'now')",
    re.IGNORECASE,
)

_KNOWN_CLOCK_COLUMNS = frozenset(
    {
        "created_at",
        "updated_at",
        "applied_at",
        "enqueued_at",
        "last_attempt_at",
        "resolved_at",
        "generated_at",
        "computed_at",
        "synced_at",
        "verified_at",
        "recorded_at",
        "evaluated_at",
        "published_at",
        "retired_at",
        "captured_at",
        "started_at",
        "finished_at",
        "completed_at",
        "ingested_at",
        "written_at",
        "modified_at",
        "inserted_at",
        "checked_at",
        "refreshed_at",
        "decided_at",
        "settled_at",
        "promoted_at",
        "archived_at",
        "released_at",
        "ts_utc",
    }
)

_AUTO_WINDOW_TIMESTAMP_COLS = (
    "updated_at",
    "created_at",
    "last_attempt_at",
    "generated_at",
    "computed_at",
    "recorded_at",
    "evaluated_at",
    "applied_at",
    "enqueued_at",
)
_AUTO_WINDOW_DATE_COLS = (
    "signal_date",
    "prediction_date",
    "price_date",
    "trade_date",
    "snapshot_date",
    "business_date",
    "date",
    "as_of_date",
    "run_date",
)

_SYSTEM_TABLES = frozenset({"sqlite_sequence", "d1_migrations", "_cf_KV"})
_APP_ROOT = Path(__file__).resolve().parents[1]
_REPO_ROOT = Path(__file__).resolve().parents[2]
# Single-owner S1-0 keyrange overrides (SPEC §11-4): Dockerfile copies S1-0 canonical file into
# `/app/scripts/cloudsql/catchup_keyrange_overrides.json` (ZERO duplicate copy in ml-controller/).
DEFAULT_KEYRANGE_OVERRIDES_CANDIDATES: tuple[Path, ...] = (
    _APP_ROOT / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json",
    _REPO_ROOT / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json",
    Path("/app/scripts/cloudsql/catchup_keyrange_overrides.json"),
)
DEFAULT_KEYRANGE_OVERRIDES_PATH = _REPO_ROOT / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json"
DEFAULT_LEARNING_INVENTORY_CANDIDATES: tuple[Path, ...] = (
    _APP_ROOT / "scripts" / "cloudsql" / "learning_writer_inventory.json",
    _REPO_ROOT / "scripts" / "cloudsql" / "learning_writer_inventory.json",
    Path("/app/scripts/cloudsql/learning_writer_inventory.json"),
)
DEFAULT_SMALL_TABLES_ALLOWLIST_PATH = Path(__file__).resolve().with_name("small_tables_allowlist.json")
DEFAULT_TYPE_OVERRIDES_PATH = _REPO_ROOT / "scripts" / "cloudsql" / "type_overrides.json"


# ── Exceptions ────────────────────────────────────────────────────────────────
class ParityError(RuntimeError):
    """Base error carrying a sanitized error_class and exit_code (S-F)."""

    exit_code: int = 1
    error_class: str = "parity_error"

    def __init__(self, error_class: str | None = None, *, detail: str | None = None) -> None:
        cls_name = error_class or self.error_class
        self.error_class = cls_name
        super().__init__(detail or cls_name)


class RowsReadUnavailableError(ParityError):
    """Fail-closed when D1 response omits authoritative `meta.rows_read` (CR r1 F1 / §11-1)."""

    exit_code = EXIT_ROWS_READ_UNAVAILABLE
    error_class = "rows_read_unavailable"


class OverridesMissingError(ParityError):
    """Fail-closed when S1-0 overrides or small-table allowlist file is missing/invalid (F2 / §11-4)."""

    exit_code = EXIT_OVERRIDES_MISSING
    error_class = "overrides_missing"


class HolidayKvUnavailableError(ParityError):
    """Fail-closed when official holiday KV cannot be read to resolve TW trading days (CR r8 F1)."""

    error_class = "holiday_kv_unavailable"


# ── Identifier & error sanitizers (S-F) ──────────────────────────────────────
def _safe_ident(name: str) -> str:
    if not isinstance(name, str) or not _IDENT_RE.fullmatch(name):
        raise ValueError("pg_mirror_parity_unsafe_identifier")
    return name


def _q(ident: str) -> str:
    return f'"{_safe_ident(ident)}"'


def _safe_error_class(exc: BaseException) -> str:
    """Return strictly a SQLSTATE or short class token — never raw DB error text."""
    if isinstance(exc, (ParityError, CatchupError)):
        return exc.error_class
    sqlstate = getattr(exc, "sqlstate", None)
    if isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Z]{5}", sqlstate):
        return f"pg_{sqlstate}"
    if is_overload_7429_error(exc):
        return "d1_overload_7429"
    token = re.sub(r"[^a-z0-9_]", "_", type(exc).__name__.lower()).strip("_")
    return (token[:48] or "unknown_error")


def is_saturday_maintenance_window(now_utc: datetime) -> bool:
    """True during Saturday 11:00-13:00 TW (03:00-05:00 UTC) Cloud SQL maintenance (SPEC §4.3)."""
    utc_dt = now_utc.replace(tzinfo=timezone.utc) if now_utc.tzinfo is None else now_utc.astimezone(timezone.utc)
    tw_dt = utc_dt.astimezone(TW_TZ)
    return tw_dt.weekday() == 5 and (11 <= tw_dt.hour < 13)


# ── Type & timestamp normalization ───────────────────────────────────────────
def normalize_pg_type(decl_type: str | None) -> str:
    """Map SQLite or PG declared type strings into canonical PG parity types."""
    raw = (decl_type or "").strip().upper()
    if not raw:
        return "TEXT"
    if "JSONB" in raw:
        return "JSONB"
    if "TIMESTAMPTZ" in raw or "TIMESTAMP WITH TIME ZONE" in raw:
        return "TIMESTAMPTZ"
    if "TIMESTAMP" in raw:
        return "TIMESTAMP"
    if any(tok in raw for tok in ("INT", "SERIAL")):
        return "BIGINT"
    if any(tok in raw for tok in ("REAL", "FLOA", "DOUB", "NUM", "DEC")):
        return "DOUBLE PRECISION"
    if any(tok in raw for tok in ("BLOB", "BYTEA", "BIN")):
        return "BYTEA"
    if "BOOL" in raw:
        return "BOOLEAN"
    return "TEXT"


def format_utc_ts(dt_val: datetime) -> str:
    utc_dt = dt_val.replace(tzinfo=timezone.utc) if dt_val.tzinfo is None else dt_val.astimezone(timezone.utc)
    return utc_dt.strftime("%Y-%m-%d %H:%M:%S")


def parse_utc_timestamp(value: Any) -> datetime | None:
    """Parse StockVision UTC timestamp strings or datetime objects into UTC-aware datetime."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if not isinstance(value, str):
        return None
    raw = value.strip()
    m = _TS_RE.match(raw)
    if not m:
        return None
    date_part, time_part, frac_part, tz_part = m.groups()
    micro = int(frac_part.ljust(6, "0")) if frac_part else 0
    base = datetime.strptime(f"{date_part} {time_part}", "%Y-%m-%d %H:%M:%S").replace(microsecond=micro)
    if not tz_part or tz_part == "Z":
        return base.replace(tzinfo=timezone.utc)
    sign = 1 if tz_part[0] == "+" else -1
    digits = tz_part[1:].replace(":", "")
    hours = int(digits[:2])
    minutes = int(digits[2:4]) if len(digits) >= 4 else 0
    offset = timezone(timedelta(minutes=sign * (hours * 60 + minutes)))
    return base.replace(tzinfo=offset).astimezone(timezone.utc)


def _format_canonical_utc_ts(dt_val: datetime) -> str:
    utc_dt = dt_val.replace(tzinfo=timezone.utc) if dt_val.tzinfo is None else dt_val.astimezone(timezone.utc)
    return utc_dt.strftime("%Y-%m-%d %H:%M:%S.%fZ")


def is_float_nan(value: Any) -> bool:
    if isinstance(value, float):
        return math.isnan(value)
    if isinstance(value, Decimal):
        return value.is_nan()
    return False


def is_float_inf(value: Any) -> bool:
    if isinstance(value, float):
        return math.isinf(value)
    if isinstance(value, Decimal):
        return value.is_infinite()
    return False


def is_text_nan_anomaly(value: Any) -> bool:
    return isinstance(value, str) and value.strip().lower() in {"nan", "+nan", "-nan"}


def is_text_inf_anomaly(value: Any) -> bool:
    return isinstance(value, str) and value.strip().lower() in {
        "inf",
        "+inf",
        "-inf",
        "infinity",
        "+infinity",
        "-infinity",
        "__sv_pos_inf__",
        "__sv_neg_inf__",
    }


def _float_sign_inf(value: Any) -> int:
    if isinstance(value, float) and math.isinf(value):
        return 1 if value > 0 else -1
    if isinstance(value, Decimal) and value.is_infinite():
        return 1 if value > 0 else -1
    return 0


# ── Data models ──────────────────────────────────────────────────────────────
@dataclass(frozen=True)
class ColumnSpec:
    name: str
    pg_type: str = "TEXT"
    is_pk: bool = False
    pk_pos: int = 0
    not_null: bool = False
    is_clock: bool = False

    def __post_init__(self) -> None:
        _safe_ident(self.name)


@dataclass(frozen=True)
class WindowSpec:
    """Indexed bounded window for daily L0/L1/L2 parity (SPEC §4.3 / CR r6 F1)."""

    mode: str  # date_lookback | timestamp_lookback | date_lookback_dual_partial_index | horizon_date_lookback | cohort_keyrange | pk_range_tail | full_small_table
    column: str | None = None
    window_days: int = DEFAULT_DAILY_WINDOW_DAYS
    daily_window_days: int | None = None
    supporting_indexes: tuple[str, ...] = ()
    horizon_values: tuple[int, ...] = DEFAULT_HORIZON_VALUES
    cohort_ids: tuple[str, ...] = ()
    partial_null_column: str | None = None
    pk_min: int | None = None

    def __post_init__(self) -> None:
        if self.column is not None:
            _safe_ident(self.column)
        if self.partial_null_column is not None:
            _safe_ident(self.partial_null_column)


@dataclass(frozen=True)
class TableParitySpec:
    name: str
    columns: tuple[ColumnSpec, ...]
    pk_columns: tuple[str, ...]
    window: WindowSpec | None = None
    clock_columns: frozenset[str] = frozenset()
    estimated_rows: int | None = None
    allow_small_table_scan: bool = False
    catchup_class: str = "full"
    expected_empty_reason: str | None = None

    def __post_init__(self) -> None:
        _safe_ident(self.name)
        for pk in self.pk_columns:
            _safe_ident(pk)

    @property
    def column_map(self) -> dict[str, ColumnSpec]:
        return {c.name: c for c in self.columns}

    @property
    def effective_clock_columns(self) -> frozenset[str]:
        from_cols = {c.name for c in self.columns if c.is_clock}
        return frozenset(from_cols | set(self.clock_columns))

    def is_small_table(self, threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD) -> bool:
        return bool(
            self.allow_small_table_scan
            and self.estimated_rows is not None
            and self.estimated_rows < threshold
        )


@dataclass
class LayerResult:
    run_id: str
    run_date: str
    table_name: str
    level: str  # 'L0' | 'L1' | 'L2' | 'weekly'
    status: str  # 'ok' | 'diff' | 'error' | 'skipped' | 'vacuous'
    diff_count: int
    metrics: dict[str, Any] = field(default_factory=dict)
    reconcile_keys: list[dict[str, Any]] = field(default_factory=list)
    needs_table_reconcile: bool = False
    table_reconcile_key: dict[str, Any] | None = None
    rows_read: int = 0
    error_class: str | None = None

    def to_db_tuple(self) -> tuple[str, str, str, str, str, int, str]:
        # `sv_mirror.parity_runs_v1` enforces `CHECK (status IN ('ok','diff','error','skipped'))` (S1-3).
        # Persist `vacuous` with DB `status='skipped'` (NEVER `'ok'`) and explicit `parity_status='vacuous'`
        # inside `metrics_json` so zero-row daily windows never count toward passing days (CR r6 F1).
        db_status = "skipped" if self.status == "vacuous" else self.status
        metrics_payload = (
            {**self.metrics, "parity_status": "vacuous", "vacuous": True}
            if self.status == "vacuous"
            else self.metrics
        )
        return (
            self.run_id,
            self.run_date,
            self.table_name,
            self.level,
            json.dumps(metrics_payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")),
            int(max(0, self.diff_count)),
            db_status,
        )


@dataclass(frozen=True)
class TableChecksumResult:
    table_name: str
    engine: str
    row_count: int
    checksum: str
    business_checksum: str
    algorithm: str = CHECKSUM_ALGORITHM
    clock_values_by_pk: dict[tuple[Any, ...], dict[str, Any]] = field(default_factory=dict)
    per_date_digests: dict[str, tuple[int, str]] = field(default_factory=dict)


@dataclass
class ParityRunReport:
    run_id: str
    run_date: str
    mode: str  # 'daily' | 'weekly'
    status: str = "ok"  # 'ok' | 'diff' | 'vacuous' | 'error' | 'stopped' | 'partial' | 'budget_exhausted' | 'rate_limited'
    error_class: str | None = None
    exit_code: int = EXIT_OK
    tables_total: int = 0
    tables_checked: int = 0
    tables_vacuous: int = 0
    tables_skipped: int = 0
    tables_with_diff: int = 0
    diff_count: int = 0
    rows_read: int = 0
    reconcile_enqueued: int = 0
    explain_plans_verified: int = 0
    explain_cache_hits: int = 0
    complete: bool = True
    next_cursor: str | None = None
    retry_after_sec: int | None = None
    elapsed_sec: float = 0.0
    diff_tables: list[str] = field(default_factory=list)
    vacuous_tables: list[str] = field(default_factory=list)
    unexpected_vacuous_tables: list[str] = field(default_factory=list)
    expected_empty_tables: list[str] = field(default_factory=list)
    vacuous_reason_counts: dict[str, int] = field(default_factory=dict)
    skipped_tables: list[str] = field(default_factory=list)
    skipped_reason_counts: dict[str, int] = field(default_factory=dict)
    missing_tables: list[str] = field(default_factory=list)
    weekly_diff_direction: str | None = None
    reload_pending: dict[str, Any] | None = None
    acceptance: bool = False
    results: list[LayerResult] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Sanitized report dict safe for HTTP responses and structured audit logs (S-F)."""
        capped_diff = self.diff_tables[:MAX_DIFF_TABLES_IN_SUMMARY]
        diff_truncated = max(0, len(self.diff_tables) - len(capped_diff))
        capped_vacuous = self.vacuous_tables[:MAX_DIFF_TABLES_IN_SUMMARY]
        vacuous_truncated = max(0, len(self.vacuous_tables) - len(capped_vacuous))
        capped_unexpected_vacuous = self.unexpected_vacuous_tables[:MAX_DIFF_TABLES_IN_SUMMARY]
        unexpected_vacuous_truncated = max(
            0, len(self.unexpected_vacuous_tables) - len(capped_unexpected_vacuous)
        )
        capped_expected_empty = self.expected_empty_tables[:MAX_DIFF_TABLES_IN_SUMMARY]
        expected_empty_truncated = max(0, len(self.expected_empty_tables) - len(capped_expected_empty))
        capped_skipped = self.skipped_tables[:MAX_DIFF_TABLES_IN_SUMMARY]
        skipped_truncated = max(0, len(self.skipped_tables) - len(capped_skipped))
        capped_missing = self.missing_tables[:MAX_DIFF_TABLES_IN_SUMMARY]
        missing_truncated = max(0, len(self.missing_tables) - len(capped_missing))
        return {
            "schema": PARITY_REPORT_SCHEMA,
            "run_id": self.run_id,
            "run_date": self.run_date,
            "mode": self.mode,
            "status": self.status,
            "error_class": self.error_class,
            "exit_code": self.exit_code,
            "tables_total": self.tables_total,
            "tables_checked": self.tables_checked,
            "tables_vacuous": self.tables_vacuous,
            "tables_skipped": self.tables_skipped,
            "tables_with_diff": self.tables_with_diff,
            "diff_count": self.diff_count,
            "rows_read": self.rows_read,
            "reconcile_enqueued": self.reconcile_enqueued,
            "explain_plans_verified": self.explain_plans_verified,
            "explain_cache_hits": self.explain_cache_hits,
            "complete": self.complete,
            "next_cursor": self.next_cursor,
            "retry_after_sec": self.retry_after_sec,
            "elapsed_sec": round(self.elapsed_sec, 3),
            "diff_tables": capped_diff,
            "diff_tables_truncated": diff_truncated,
            "vacuous_tables": capped_vacuous,
            "vacuous_tables_truncated": vacuous_truncated,
            "unexpected_vacuous_tables": capped_unexpected_vacuous,
            "unexpected_vacuous_tables_truncated": unexpected_vacuous_truncated,
            "expected_empty_tables": capped_expected_empty,
            "expected_empty_tables_truncated": expected_empty_truncated,
            "vacuous_reason_counts": dict(sorted(self.vacuous_reason_counts.items())),
            "skipped_tables": capped_skipped,
            "skipped_tables_truncated": skipped_truncated,
            "skipped_reason_counts": dict(sorted(self.skipped_reason_counts.items())),
            "missing_tables": capped_missing,
            "missing_tables_truncated": missing_truncated,
            "weekly_diff_direction": self.weekly_diff_direction,
            "reload_pending": self.reload_pending,
            "acceptance": bool(self.acceptance),
            "scope_note": "second_line_verification_only_markers_are_primary",
            "layers": [
                {
                    "table_name": r.table_name,
                    "level": r.level,
                    "status": r.status,
                    "diff_count": r.diff_count,
                    "rows_read": r.rows_read,
                    "error_class": r.error_class,
                    "metrics": r.metrics,
                }
                for r in self.results
            ],
        }


# ── Shared D1 reader helper (SPEC §11-1: single owner pg_mirror.d1_reader) ───
def _d1_query(
    d1_reader: GuardedD1Reader,
    sql: str,
    params: Sequence[Any] = (),
    *,
    table_name: str,
    allow_scan: bool = False,
    estimated_rows_read: int = 0,
) -> D1QueryResult:
    """Delegate every learning D1 query to `#748` `GuardedD1Reader.query_guarded_result`."""
    if d1_reader.total_rows_read >= d1_reader.max_rows_read_per_run:
        raise RowsReadCircuitBreakerError(
            f"rows_read_run_cap_exceeded total={d1_reader.total_rows_read} cap={d1_reader.max_rows_read_per_run}",
            breaker_scope="run_cap",
        )
    return d1_reader.query_guarded_result(
        sql,
        params,
        table_name=table_name,
        estimated_rows_read=estimated_rows_read,
        allow_small_table_scan=allow_scan,
    )


# ── S1-0 overrides & schema discovery (SPEC §11-4) ───────────────────────────
def resolve_keyrange_overrides_path(path: str | Path | None = None) -> Path | None:
    if path is not None:
        p = Path(path)
        return p if p.is_file() else None
    for candidate in DEFAULT_KEYRANGE_OVERRIDES_CANDIDATES:
        if candidate.is_file():
            return candidate
    return None


def _read_json_mapping(target: Path | None, *, required: bool = True) -> dict[str, Any]:
    if target is None or not target.is_file():
        if required:
            raise OverridesMissingError("overrides_missing")
        return {}
    try:
        raw = json.loads(target.read_text(encoding="utf-8"))
    except (OSError, ValueError, UnicodeDecodeError):
        if required:
            raise OverridesMissingError("overrides_missing") from None
        return {}
    if not isinstance(raw, Mapping):
        if required:
            raise OverridesMissingError("overrides_missing")
        return {}
    return dict(raw)


def load_keyrange_overrides(
    path: str | Path | None = None,
    *,
    required: bool = True,
) -> dict[str, dict[str, Any]]:
    """Load canonical S1-0 `catchup_keyrange_overrides.json` directly; fail closed when missing (SPEC §11-4)."""
    resolved = resolve_keyrange_overrides_path(path)
    raw = _read_json_mapping(resolved, required=required)
    tables = raw.get("tables") if isinstance(raw, Mapping) else None
    if not isinstance(tables, Mapping) or (required and not tables):
        if required:
            raise OverridesMissingError("overrides_missing")
        return {}
    out: dict[str, dict[str, Any]] = {}
    for tname, cfg in tables.items():
        if isinstance(tname, str) and _IDENT_RE.fullmatch(tname) and isinstance(cfg, Mapping):
            out[tname] = dict(cfg)
    if required and not out:
        raise OverridesMissingError("overrides_missing")
    return out


def load_small_tables_allowlist(
    path: str | Path | None = None,
    *,
    required: bool = True,
) -> frozenset[str]:
    """Load static small-table allowlist for F3 (cross-checked at runtime with PG reltuples >= 0)."""
    target = Path(path) if path is not None else DEFAULT_SMALL_TABLES_ALLOWLIST_PATH
    raw = _read_json_mapping(target, required=required)
    items = raw.get("small_tables_allowlist") if isinstance(raw, Mapping) else None
    if not isinstance(items, list):
        if required:
            raise OverridesMissingError("overrides_missing")
        return frozenset()
    return frozenset(str(t) for t in items if isinstance(t, str) and _IDENT_RE.fullmatch(t))


def resolve_learning_inventory_path(path: str | Path | None = None) -> Path | None:
    if path is not None:
        p = Path(path)
        return p if p.is_file() else None
    for candidate in DEFAULT_LEARNING_INVENTORY_CANDIDATES:
        if candidate.is_file():
            return candidate
    return None


def load_expected_learning_tables(
    path: str | Path | None = None,
    *,
    required: bool = True,
) -> frozenset[str]:
    """Load canonical S1-0 expected learning table list (145 tables, CR r4 F3)."""
    resolved = resolve_learning_inventory_path(path)
    raw = _read_json_mapping(resolved, required=required)
    written = raw.get("written_learning_tables")
    unwritten = raw.get("unwritten_learning_tables")
    if not isinstance(written, list) or not isinstance(unwritten, list):
        if required:
            raise OverridesMissingError("overrides_missing")
        return frozenset()
    tables = frozenset(
        str(t)
        for t in (*written, *unwritten)
        if isinstance(t, str) and _IDENT_RE.fullmatch(t) and t not in _SYSTEM_TABLES
    )
    if required and not tables:
        raise OverridesMissingError("overrides_missing")
    return tables


def load_unwritten_learning_tables(
    path: str | Path | None = None,
    *,
    required: bool = False,
) -> frozenset[str]:
    """Load canonical S1-0 `unwritten_learning_tables` (legitimately empty tables, CR r6 F1)."""
    resolved = resolve_learning_inventory_path(path)
    raw = _read_json_mapping(resolved, required=required)
    unwritten = raw.get("unwritten_learning_tables")
    if not isinstance(unwritten, list):
        if required:
            raise OverridesMissingError("overrides_missing")
        return frozenset()
    return frozenset(
        str(t)
        for t in unwritten
        if isinstance(t, str) and _IDENT_RE.fullmatch(t) and t not in _SYSTEM_TABLES
    )


def _sanitize_reason_token(raw: Any, default: str = "window_empty_both_sides") -> str:
    if not isinstance(raw, str):
        return default
    norm = re.sub(r"[^a-z0-9_:-]", "_", raw.strip().lower()).strip("_:")[:64]
    return norm or default


def resolve_table_daily_window_days(
    table_name: str,
    override_cfg: Mapping[str, Any] | None = None,
    *,
    default_days: int = DEFAULT_DAILY_WINDOW_DAYS,
) -> int:
    """Resolve effective daily parity window for `table_name` (CR r6 F1 + CR r9 S1).

    Precedence:
      1. Explicit positive integer `daily_window_days` in S1-0 `catchup_keyrange_overrides.json`.
      2. `DEFAULT_LATE_MATURING_DAILY_WINDOW_DAYS` (28) for the 10 late-maturing tables.
      3. `default_days` (3).
    """
    if isinstance(override_cfg, Mapping):
        raw_daily = override_cfg.get("daily_window_days")
        if isinstance(raw_daily, int) and not isinstance(raw_daily, bool) and raw_daily > 0:
            return int(raw_daily)
    if table_name in DEFAULT_LATE_MATURING_TABLES:
        return DEFAULT_LATE_MATURING_DAILY_WINDOW_DAYS
    return max(1, int(default_days))


def _explicit_daily_window_days(
    table_name: str,
    override_cfg: Mapping[str, Any] | None = None,
) -> int | None:
    if isinstance(override_cfg, Mapping):
        raw_daily = override_cfg.get("daily_window_days")
        if isinstance(raw_daily, int) and not isinstance(raw_daily, bool) and raw_daily > 0:
            return int(raw_daily)
    if table_name in DEFAULT_LATE_MATURING_TABLES:
        return DEFAULT_LATE_MATURING_DAILY_WINDOW_DAYS
    return None


def _extract_expected_empty_reason(override_cfg: Mapping[str, Any] | None) -> str | None:
    if not isinstance(override_cfg, Mapping):
        return None
    raw = override_cfg.get("expected_empty_reason")
    if isinstance(raw, str) and raw.strip():
        return _sanitize_reason_token(raw, "expected_empty")
    return None


def load_type_overrides(path: str | Path | None = None) -> dict[str, list[dict[str, Any]]]:
    """Load Stage 0 / S1-0 `type_overrides.json` grouped by learning table name."""
    target = Path(path) if path is not None else DEFAULT_TYPE_OVERRIDES_PATH
    if not target.is_file():
        return {}
    raw = json.loads(target.read_text(encoding="utf-8"))
    items = raw.get("overrides") if isinstance(raw, Mapping) else None
    if not isinstance(items, list):
        return {}
    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in items:
        if not isinstance(item, Mapping):
            continue
        if item.get("domain") not in (None, "learning"):
            continue
        tname = str(item.get("table") or "")
        if _IDENT_RE.fullmatch(tname):
            grouped.setdefault(tname, []).append(dict(item))
    return grouped


def _window_from_override(
    override_cfg: Mapping[str, Any],
    *,
    table_name: str = "",
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    cohort_ids: Sequence[str] = (),
) -> WindowSpec | None:
    mode = str(override_cfg.get("window_mode") or "").strip()
    col = override_cfg.get("window_column")
    if not mode or not isinstance(col, str) or not _IDENT_RE.fullmatch(col):
        return None
    raw_days = override_cfg.get("window_days")
    if isinstance(raw_days, int) and not isinstance(raw_days, bool) and raw_days > 0:
        eff_days = raw_days
    else:
        eff_days = daily_window_days
    table_daily_days = _explicit_daily_window_days(table_name, override_cfg)
    indexes = tuple(str(x) for x in (override_cfg.get("supporting_indexes") or []) if isinstance(x, str))
    if mode == "date_lookback_dual_partial_index":
        partial_col = str(override_cfg.get("partial_null_column") or "counterfactual_reward")
        return WindowSpec(
            mode=mode,
            column=col,
            window_days=eff_days,
            daily_window_days=table_daily_days,
            supporting_indexes=indexes,
            partial_null_column=partial_col,
        )
    if mode == "horizon_date_lookback":
        horizons = tuple(int(x) for x in (override_cfg.get("horizon_values") or DEFAULT_HORIZON_VALUES))
        return WindowSpec(
            mode=mode,
            column=col,
            window_days=eff_days,
            daily_window_days=table_daily_days,
            supporting_indexes=indexes,
            horizon_values=horizons,
        )
    if mode == "cohort_keyrange":
        return WindowSpec(
            mode=mode,
            column=col,
            window_days=eff_days,
            daily_window_days=table_daily_days,
            supporting_indexes=indexes,
            cohort_ids=tuple(str(c) for c in cohort_ids),
        )
    if mode in {"date_lookback", "timestamp_lookback"}:
        return WindowSpec(
            mode=mode,
            column=col,
            window_days=eff_days,
            daily_window_days=table_daily_days,
            supporting_indexes=indexes,
        )
    return None


def _detect_clock_column(name: str, pg_type: str, default_expr: str | None = None) -> bool:
    if pg_type in {"TIMESTAMPTZ", "TIMESTAMP"}:
        return True
    if default_expr and _CLOCK_DEFAULT_RE.search(str(default_expr)):
        return True
    if pg_type == "TEXT" and name.lower() in _KNOWN_CLOCK_COLUMNS:
        return True
    return False


def discover_table_specs_from_sqlite(
    conn: sqlite3.Connection,
    *,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
    small_tables_allowlist: AbstractSet[str] | None = None,
    estimated_rows_by_table: Mapping[str, int] | None = None,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    tables: Sequence[str] | None = None,
    cohort_ids_by_table: Mapping[str, Sequence[str]] | None = None,
) -> list[TableParitySpec]:
    """Introspect a SQLite learning schema + S1-0 overrides into TableParitySpec list."""
    ov_map = dict(overrides) if overrides is not None else load_keyrange_overrides(required=True)
    est_map = dict(estimated_rows_by_table or {})
    cohort_map = dict(cohort_ids_by_table or {})

    cur = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    )
    all_names = [str(r[0]) for r in cur.fetchall() if str(r[0]) not in _SYSTEM_TABLES]
    if tables is not None:
        wanted = set(tables)
        all_names = [n for n in all_names if n in wanted]

    specs: list[TableParitySpec] = []
    for tname in all_names:
        if not _IDENT_RE.fullmatch(tname):
            continue
        info_rows = conn.execute(f"PRAGMA table_info({_q(tname)})").fetchall()
        cols: list[ColumnSpec] = []
        pks: list[tuple[int, str]] = []
        for r in info_rows:
            cname = str(r[1])
            pg_t = normalize_pg_type(str(r[2] or ""))
            not_null = bool(r[3])
            dflt = r[4]
            pk_pos = int(r[5] or 0)
            is_clock = _detect_clock_column(cname, pg_t, str(dflt) if dflt is not None else None)
            cols.append(
                ColumnSpec(
                    name=cname,
                    pg_type=pg_t,
                    is_pk=pk_pos > 0,
                    pk_pos=pk_pos,
                    not_null=not_null,
                    is_clock=is_clock,
                )
            )
            if pk_pos > 0:
                pks.append((pk_pos, cname))
        pks.sort(key=lambda x: x[0])
        pk_cols = tuple(c for _, c in pks)

        # Discover leading indexed columns (excluding partial indexes unless from overrides).
        leading_indexed_cols: dict[str, list[str]] = {}
        for idx_row in conn.execute(f"PRAGMA index_list({_q(tname)})").fetchall():
            idx_name = str(idx_row[1])
            is_partial = bool(idx_row[4]) if len(idx_row) > 4 else False
            if is_partial:
                continue
            idx_cols = conn.execute(f"PRAGMA index_info({_q(idx_name)})").fetchall()
            if idx_cols:
                lead_col = str(idx_cols[0][2])
                leading_indexed_cols.setdefault(lead_col, []).append(idx_name)
        if len(pk_cols) >= 1:
            leading_indexed_cols.setdefault(pk_cols[0], []).append("PRIMARY_KEY")

        table_ov = ov_map.get(tname)
        est_rows = est_map.get(tname)
        is_override_small = str((table_ov or {}).get("scale_tier") or "").startswith("small_")
        in_small_list = (
            True
            if small_tables_allowlist is None
            else (tname in small_tables_allowlist or is_override_small)
        )
        is_small = bool(
            in_small_list
            and est_rows is not None
            and 0 <= est_rows < small_table_threshold
        )

        table_daily_days = _explicit_daily_window_days(tname, table_ov)
        window: WindowSpec | None = None
        if table_ov is not None:
            window = _window_from_override(
                table_ov,
                table_name=tname,
                daily_window_days=daily_window_days,
                cohort_ids=cohort_map.get(tname, ()),
            )
        if window is None:
            col_names = {c.name for c in cols}
            for ts_col in _AUTO_WINDOW_TIMESTAMP_COLS:
                if ts_col in col_names and ts_col in leading_indexed_cols:
                    window = WindowSpec(
                        mode="timestamp_lookback",
                        column=ts_col,
                        window_days=daily_window_days,
                        daily_window_days=table_daily_days,
                        supporting_indexes=tuple(leading_indexed_cols[ts_col]),
                    )
                    break
        if window is None:
            col_names = {c.name for c in cols}
            for dt_col in _AUTO_WINDOW_DATE_COLS:
                if dt_col in col_names and dt_col in leading_indexed_cols:
                    window = WindowSpec(
                        mode="date_lookback",
                        column=dt_col,
                        window_days=daily_window_days,
                        daily_window_days=table_daily_days,
                        supporting_indexes=tuple(leading_indexed_cols[dt_col]),
                    )
                    break
        if window is None and is_small:
            window = WindowSpec(mode="full_small_table")

        clock_cols = frozenset(c.name for c in cols if c.is_clock)
        specs.append(
            TableParitySpec(
                name=tname,
                columns=tuple(cols),
                pk_columns=pk_cols,
                window=window,
                clock_columns=clock_cols,
                estimated_rows=est_rows,
                allow_small_table_scan=is_small,
                catchup_class=str((table_ov or {}).get("catchup_class") or "full"),
                expected_empty_reason=_extract_expected_empty_reason(table_ov),
            )
        )
    return specs


def discover_table_specs_from_pg(
    pg_conn: Any,
    *,
    learning_schema: str = "learning",
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
    small_tables_allowlist: AbstractSet[str] | None = None,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    tables: Sequence[str] | None = None,
    cohort_ids_by_table: Mapping[str, Sequence[str]] | None = None,
) -> list[TableParitySpec]:
    """Introspect PG `learning` schema catalog + reltuples + S1-0 overrides (CR r1 F2/F3).

    F3 invariant: PG `reltuples < 0` (unknown / never ANALYZEd) OR table absent from static
    `small_tables_allowlist` is ALWAYS treated as a large table (`allow_small_table_scan=False`).
    """
    _safe_ident(learning_schema)
    ov_map = dict(overrides) if overrides is not None else load_keyrange_overrides(required=True)
    small_allowlist = (
        frozenset(small_tables_allowlist)
        if small_tables_allowlist is not None
        else load_small_tables_allowlist(required=True)
    )
    cohort_map = dict(cohort_ids_by_table or {})

    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.relname, c.reltuples::double precision AS raw_reltuples
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
            ORDER BY c.relname
            """,
            (learning_schema,),
        )
        table_rows = cur.fetchall()

        wanted = set(tables) if tables is not None else None
        target_tables: list[tuple[str, int | None]] = []
        for r in table_rows:
            tname = str(r[0])
            if tname in _SYSTEM_TABLES or (wanted is not None and tname not in wanted):
                continue
            raw_rt = r[1]
            # PG16 reports reltuples = -1 when never ANALYZEd; NEVER clamp to 0 (CR r1 F3)!
            est_rows: int | None = None
            if raw_rt is not None:
                rt_f = float(raw_rt)
                if math.isfinite(rt_f) and rt_f >= 0.0:
                    est_rows = int(rt_f)
            target_tables.append((tname, est_rows))

        specs: list[TableParitySpec] = []
        for tname, est_rows in target_tables:
            if not _IDENT_RE.fullmatch(tname):
                continue
            cur.execute(
                """
                SELECT column_name, data_type, is_nullable, column_default
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
                """,
                (learning_schema, tname),
            )
            col_rows = cur.fetchall()

            cur.execute(
                """
                SELECT a.attname
                FROM pg_index i
                JOIN pg_class c ON c.oid = i.indrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum
                WHERE n.nspname = %s AND c.relname = %s AND i.indisprimary
                ORDER BY k.ord
                """,
                (learning_schema, tname),
            )
            pk_cols = tuple(str(r[0]) for r in cur.fetchall())
            pk_pos_map = {name: idx + 1 for idx, name in enumerate(pk_cols)}

            # Leading columns of non-partial indexes
            cur.execute(
                """
                SELECT a.attname, ic.relname
                FROM pg_index i
                JOIN pg_class c ON c.oid = i.indrelid
                JOIN pg_class ic ON ic.oid = i.indexrelid
                JOIN pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = i.indkey[0]
                WHERE n.nspname = %s AND c.relname = %s AND i.indpred IS NULL
                """,
                (learning_schema, tname),
            )
            leading_indexed_cols: dict[str, list[str]] = {}
            for attname, idxname in cur.fetchall():
                leading_indexed_cols.setdefault(str(attname), []).append(str(idxname))

            cols: list[ColumnSpec] = []
            for cname, dtype, nullable, dflt in col_rows:
                cname_s = str(cname)
                if cname_s == "legacy_rowid":
                    # Stage 0 synthetic column not present in D1 SQLite.
                    continue
                pg_t = normalize_pg_type(str(dtype or ""))
                is_clock = _detect_clock_column(cname_s, pg_t, str(dflt) if dflt is not None else None)
                cols.append(
                    ColumnSpec(
                        name=cname_s,
                        pg_type=pg_t,
                        is_pk=cname_s in pk_pos_map,
                        pk_pos=pk_pos_map.get(cname_s, 0),
                        not_null=(str(nullable).upper() == "NO"),
                        is_clock=is_clock,
                    )
                )

            if not pk_cols:
                pk_cols = ()

            table_ov = ov_map.get(tname)
            is_override_small = str((table_ov or {}).get("scale_tier") or "").startswith("small_")
            # F3: must be BOTH in static small-table allowlist (or S1-0 scale_tier=small_*)
            # AND PG reltuples known (< threshold).
            is_small = bool(
                (tname in small_allowlist or is_override_small)
                and est_rows is not None
                and 0 <= est_rows < small_table_threshold
            )
            table_daily_days = _explicit_daily_window_days(tname, table_ov)
            window: WindowSpec | None = None
            if table_ov is not None:
                window = _window_from_override(
                    table_ov,
                    table_name=tname,
                    daily_window_days=daily_window_days,
                    cohort_ids=cohort_map.get(tname, ()),
                )
            if window is None:
                col_names = {c.name for c in cols}
                for ts_col in _AUTO_WINDOW_TIMESTAMP_COLS:
                    if ts_col in col_names and ts_col in leading_indexed_cols:
                        window = WindowSpec(
                            mode="timestamp_lookback",
                            column=ts_col,
                            window_days=daily_window_days,
                            daily_window_days=table_daily_days,
                            supporting_indexes=tuple(leading_indexed_cols[ts_col]),
                        )
                        break
            if window is None:
                col_names = {c.name for c in cols}
                for dt_col in _AUTO_WINDOW_DATE_COLS:
                    if dt_col in col_names and dt_col in leading_indexed_cols:
                        window = WindowSpec(
                            mode="date_lookback",
                            column=dt_col,
                            window_days=daily_window_days,
                            daily_window_days=table_daily_days,
                            supporting_indexes=tuple(leading_indexed_cols[dt_col]),
                        )
                        break
            if window is None and is_small:
                window = WindowSpec(mode="full_small_table")

            specs.append(
                TableParitySpec(
                    name=tname,
                    columns=tuple(cols),
                    pk_columns=pk_cols,
                    window=window,
                    clock_columns=frozenset(c.name for c in cols if c.is_clock),
                    estimated_rows=est_rows,
                    allow_small_table_scan=is_small,
                    catchup_class=str((table_ov or {}).get("catchup_class") or "full"),
                    expected_empty_reason=_extract_expected_empty_reason(table_ov),
                )
            )
    return specs


# ── Window predicate builders (SQLite + PG) ──────────────────────────────────
def effective_daily_window_days(
    spec: TableParitySpec,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
) -> int:
    """Compute effective daily lookback days for `spec` without crushing per-table overrides (CR r6 F1)."""
    win = spec.window
    if win is None:
        return max(1, int(daily_window_days))
    if win.daily_window_days is not None and win.daily_window_days > 0:
        return max(1, int(win.daily_window_days))
    if spec.name in DEFAULT_LATE_MATURING_TABLES:
        return max(int(DEFAULT_LATE_MATURING_DAILY_WINDOW_DAYS), int(daily_window_days))
    return max(1, int(min(win.window_days, daily_window_days)))


def compute_second_previous_trading_day(
    run_date: str,
    *,
    read_holiday: Callable[[str], str | None] | None = None,
) -> str:
    """Return the 2nd previous TW trading day strictly before `run_date` via official holiday KV.

    Calls `services.tw_trading_calendar.previous_trading_day` twice sequentially using a
    memoized reader (`tw_trading_calendar.memoized_reader`). NEVER falls back to weekday-only
    estimation: any KV transport/HTTP/env/value error raises `HolidayKvUnavailableError` so
    daily parity fails closed (`acceptance=False`; SPEC §4.3 Appendix 12/23 & CR r8 F1).
    """
    try:
        from services import tw_trading_calendar  # type: ignore[import-not-found]
    except Exception:
        raise HolidayKvUnavailableError("holiday_kv_unavailable") from None

    reader = tw_trading_calendar.memoized_reader(read_holiday)
    try:
        first_prev = tw_trading_calendar.previous_trading_day(run_date, read_holiday=reader)
        second_prev = tw_trading_calendar.previous_trading_day(first_prev, read_holiday=reader)
    except Exception:
        raise HolidayKvUnavailableError("holiday_kv_unavailable") from None
    return second_prev


def resolve_daily_window_cutoff(
    spec: TableParitySpec,
    *,
    run_date: str,
    now_utc: datetime,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
) -> tuple[date, datetime]:
    """Return `(cutoff_date, cutoff_utc_dt)` for a daily windowed table (SPEC §4.3 + Appendix 12/23).

    - Standard 3-day tables (not in `DEFAULT_LATE_MATURING_TABLES` and effective lookback <= 3):
      `cutoff_date = min(run_date - lookback calendar days, 2nd previous TW trading day)`.
      For `timestamp_lookback`, `cutoff_utc_dt = min(now_utc - lookback days, cutoff_date 00:00:00Z)`.
    - The 10 late-maturing 28-day tables (and any explicit `daily_window_days > 3` override):
      unchanged fixed calendar lookback (`run_date - lookback`, `now_utc - lookback`).
    """
    ref_date = date.fromisoformat(run_date)
    lookback = effective_daily_window_days(spec, daily_window_days)
    cal_cutoff_date = ref_date - timedelta(days=lookback)
    cal_cutoff_dt = now_utc - timedelta(days=lookback)

    is_standard_3d = (
        spec.name not in DEFAULT_LATE_MATURING_TABLES
        and lookback <= DEFAULT_DAILY_WINDOW_DAYS
    )
    if is_standard_3d and second_prev_trading_day is not None:
        trading_cutoff_date = date.fromisoformat(second_prev_trading_day)
        if trading_cutoff_date < cal_cutoff_date:
            eff_date = trading_cutoff_date
            eff_dt = min(
                cal_cutoff_dt,
                datetime(eff_date.year, eff_date.month, eff_date.day, tzinfo=timezone.utc),
            )
            return eff_date, eff_dt

    return cal_cutoff_date, cal_cutoff_dt


def _resolve_window_branches(
    spec: TableParitySpec,
    *,
    run_date: str,
    now_utc: datetime,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
    dialect: str,  # 'sqlite' | 'pg'
) -> list[tuple[str, tuple[Any, ...]]] | None:
    """Return list of `(where_sql, params)` branches for the table's indexed window.

    Returns `None` when the table has no valid indexed window (e.g. cohort_keyrange
    without active cohort_ids, or large table with no indexed window).
    """
    win = spec.window
    if win is None:
        return None
    ph = "?" if dialect == "sqlite" else "%s"

    if win.mode == "full_small_table":
        return [("", ())]

    cutoff_date, cutoff_dt = resolve_daily_window_cutoff(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
    )

    if win.mode == "date_lookback":
        assert win.column is not None
        cutoff = cutoff_date.isoformat()
        return [(f"WHERE {_q(win.column)} >= {ph}", (cutoff,))]

    if win.mode == "timestamp_lookback":
        assert win.column is not None
        cutoff = format_utc_ts(cutoff_dt)
        return [(f"WHERE {_q(win.column)} >= {ph}", (cutoff,))]

    if win.mode == "date_lookback_dual_partial_index":
        assert win.column is not None
        pcol = _q(win.partial_null_column or "counterfactual_reward")
        cutoff = cutoff_date.isoformat()
        return [
            (f"WHERE {pcol} IS NULL AND {_q(win.column)} >= {ph}", (cutoff,)),
            (f"WHERE {pcol} IS NOT NULL AND {_q(win.column)} >= {ph}", (cutoff,)),
        ]

    if win.mode == "horizon_date_lookback":
        assert win.column is not None
        horizons = tuple(win.horizon_values or DEFAULT_HORIZON_VALUES)
        if not horizons:
            return None
        cutoff = cutoff_date.isoformat()
        in_phs = ", ".join(ph for _ in horizons)
        return [(f'WHERE "horizon_days" IN ({in_phs}) AND {_q(win.column)} >= {ph}', (*horizons, cutoff))]

    if win.mode == "cohort_keyrange":
        assert win.column is not None
        if not win.cohort_ids:
            return None
        in_phs = ", ".join(ph for _ in win.cohort_ids)
        return [(f"WHERE {_q(win.column)} IN ({in_phs})", tuple(win.cohort_ids))]

    if win.mode == "pk_range_tail":
        assert win.column is not None
        lb = 0 if win.pk_min is None else int(win.pk_min)
        return [(f"WHERE {_q(win.column)} >= {ph}", (lb,))]

    return None


# ── Cell & clock comparison (SPEC §9a Q2) ────────────────────────────────────
def compare_clock_values(
    d1_val: Any,
    pg_val: Any,
    *,
    tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
) -> tuple[bool, float | None, str | None]:
    """Compare a clock column under Wei Q2 rule: |d1 - pg| <= 2.0s passes."""
    if d1_val is None and pg_val is None:
        return True, 0.0, None
    if d1_val is None or pg_val is None:
        return False, None, "null_mismatch"
    dt1 = parse_utc_timestamp(d1_val)
    dt2 = parse_utc_timestamp(pg_val)
    if dt1 is not None and dt2 is not None:
        delta = abs((dt1 - dt2).total_seconds())
        if delta <= float(tolerance_seconds):
            return True, delta, None
        return False, delta, "clock_delta_exceeded"
    # Non-timestamp value inside a clock column falls back to strict equality.
    if str(d1_val) == str(pg_val):
        return True, 0.0, None
    return False, None, "clock_unparseable_mismatch"


def compare_cell_values(
    d1_val: Any,
    pg_val: Any,
    col_spec: ColumnSpec,
    *,
    is_clock: bool = False,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
) -> tuple[bool, str | None, dict[str, Any]]:
    """Strict cell comparison between D1 (SQLite) and PG values.

    Never leaks raw cell contents in returned metadata (S-F).
    """
    if is_clock or col_spec.is_clock:
        ok, delta, reason = compare_clock_values(
            d1_val, pg_val, tolerance_seconds=clock_tolerance_seconds
        )
        meta = {"delta_seconds": round(delta, 6)} if delta is not None else {}
        return ok, reason, meta

    # NaN detection MUST run before NULL / numeric checks so PG NaN vs SQLite NULL is always caught!
    d1_nan = is_float_nan(d1_val) or (col_spec.pg_type == "DOUBLE PRECISION" and is_text_nan_anomaly(d1_val))
    pg_nan = is_float_nan(pg_val) or (col_spec.pg_type == "DOUBLE PRECISION" and is_text_nan_anomaly(pg_val))
    if d1_nan or pg_nan:
        if d1_nan and pg_nan and (is_float_nan(d1_val) == is_float_nan(pg_val)):
            return True, None, {}
        return False, "nan_mismatch", {}

    d1_inf = _float_sign_inf(d1_val)
    pg_inf = _float_sign_inf(pg_val)
    if d1_inf != 0 or pg_inf != 0:
        if d1_inf == pg_inf:
            return True, None, {}
        return False, "inf_mismatch", {}

    if d1_val is None and pg_val is None:
        return True, None, {}
    if d1_val is None or pg_val is None:
        return False, "null_mismatch", {}

    pg_t = col_spec.pg_type
    if pg_t == "BIGINT":
        # CR r5 S3: Never silently truncate non-integer float/Decimal (e.g. 1.5 vs 1) in a BIGINT column.
        def _parse_exact_bigint(v: Any) -> int | None:
            if isinstance(v, bool):
                return 1 if v else 0
            if isinstance(v, int):
                return v
            if isinstance(v, float):
                if not math.isfinite(v) or not v.is_integer():
                    return None
                return int(v)
            if isinstance(v, Decimal):
                if not v.is_finite() or v != int(v):
                    return None
                return int(v)
            if isinstance(v, str):
                s = v.strip()
                if re.fullmatch(r"[+-]?\d+", s):
                    return int(s)
                return None
            return None

        i1 = _parse_exact_bigint(d1_val)
        i2 = _parse_exact_bigint(pg_val)
        if i1 is None or i2 is None:
            return False, "int_parse_mismatch", {}
        return (True, None, {}) if i1 == i2 else (False, "value_mismatch", {})

    if pg_t == "BOOLEAN":
        b1 = bool(int(d1_val)) if isinstance(d1_val, (int, float)) else bool(d1_val)
        b2 = bool(int(pg_val)) if isinstance(pg_val, (int, float)) else bool(pg_val)
        return (True, None, {}) if b1 == b2 else (False, "value_mismatch", {})

    if pg_t == "DOUBLE PRECISION":
        try:
            f1 = float(d1_val)
            f2 = float(pg_val)
        except (ValueError, TypeError):
            return False, "float_parse_mismatch", {}
        if f1 == 0.0 and f2 == 0.0:
            return True, None, {}
        if math.isclose(f1, f2, rel_tol=1e-12, abs_tol=1e-15):
            return True, None, {}
        return False, "float_value_mismatch", {}

    if pg_t == "BYTEA":
        b1 = bytes(d1_val) if isinstance(d1_val, (bytes, bytearray, memoryview)) else None
        b2 = bytes(pg_val) if isinstance(pg_val, (bytes, bytearray, memoryview)) else None
        if b1 is None or b2 is None:
            return False, "bytes_type_mismatch", {}
        return (True, None, {}) if b1 == b2 else (False, "bytes_mismatch", {})

    if pg_t == "JSONB":
        try:
            j1 = json.loads(d1_val) if isinstance(d1_val, str) else d1_val
            j2 = json.loads(pg_val) if isinstance(pg_val, str) else pg_val
        except (ValueError, TypeError):
            return False, "json_parse_mismatch", {}
        s1 = json.dumps(j1, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        s2 = json.dumps(j2, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        return (True, None, {}) if s1 == s2 else (False, "json_mismatch", {})

    if pg_t in {"TIMESTAMPTZ", "TIMESTAMP"}:
        dt1 = parse_utc_timestamp(d1_val)
        dt2 = parse_utc_timestamp(pg_val)
        if dt1 is not None and dt2 is not None:
            return (True, None, {}) if dt1 == dt2 else (False, "timestamp_mismatch", {})

    return (True, None, {}) if str(d1_val) == str(pg_val) else (False, "value_mismatch", {})


# ── Cross-engine canonical checksum (SPEC §4.3 weekly <200k) ─────────────────
def canonicalize_cell_bytes(value: Any, col_spec: ColumnSpec) -> bytes:
    """Encode any D1 (SQLite) or PG cell into identical canonical bytes.

    Guarantees:
      - NULL -> b"N" (never collides with empty string b"T:0:" or b"F:NAN")
      - DOUBLE PRECISION / REAL -> IEEE-754 big-endian 64-bit hex with -0.0 -> +0.0,
        NaN -> b"F:NAN", +Inf -> b"F:+INF", -Inf -> b"F:-INF"
      - BIGINT -> b"I:<int>" (bool mapped to 1/0)
      - TEXT -> length-prefixed UTF-8 b"T:<byte_len>:<utf8>" (zero delimiter collisions)
      - BYTEA / BLOB -> b"B:<byte_len>:<hex>"
      - JSONB -> length-prefixed sorted-key compact JSON b"J:<byte_len>:<utf8>"
      - TIMESTAMPTZ / TIMESTAMP / datetime -> canonical UTC b"TS:<YYYY-MM-DD HH:MM:SS.ffffffZ>"
    """
    if value is None:
        return b"N"

    pg_t = col_spec.pg_type
    if pg_t == "DOUBLE PRECISION":
        if is_float_nan(value):
            return b"F:NAN"
        if is_float_inf(value):
            return b"F:+INF" if _float_sign_inf(value) > 0 else b"F:-INF"
        if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
            fv = float(value)
            if fv == 0.0:
                fv = 0.0
            return b"F:" + struct.pack(">d", fv).hex().encode("ascii")
        # Text anomaly inside a REAL column (SQLite dynamic typing) stays distinct!
        raw = str(value).encode("utf-8")
        return f"T:{len(raw)}:".encode("ascii") + raw

    if pg_t == "BIGINT":
        if isinstance(value, bool):
            return b"I:1" if value else b"I:0"
        if isinstance(value, int):
            return f"I:{value}".encode("ascii")
        if isinstance(value, Decimal) and value.is_finite() and value == int(value):
            return f"I:{int(value)}".encode("ascii")
        if isinstance(value, float) and math.isfinite(value) and value.is_integer():
            return f"I:{int(value)}".encode("ascii")
        raw = str(value).encode("utf-8")
        return f"T:{len(raw)}:".encode("ascii") + raw

    if pg_t == "BOOLEAN":
        bval = bool(int(value)) if isinstance(value, (int, float)) else bool(value)
        return b"I:1" if bval else b"I:0"

    if pg_t == "BYTEA":
        if isinstance(value, (bytes, bytearray, memoryview)):
            raw = bytes(value)
            return f"B:{len(raw)}:".encode("ascii") + raw.hex().encode("ascii")
        raw = str(value).encode("utf-8")
        return f"T:{len(raw)}:".encode("ascii") + raw

    if pg_t == "JSONB":
        try:
            obj = json.loads(value) if isinstance(value, str) else value
            raw = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
            return f"J:{len(raw)}:".encode("ascii") + raw
        except (ValueError, TypeError):
            raw = str(value).encode("utf-8")
            return f"T:{len(raw)}:".encode("ascii") + raw

    if pg_t in {"TIMESTAMPTZ", "TIMESTAMP"} or isinstance(value, datetime):
        dt_val = parse_utc_timestamp(value)
        if dt_val is not None:
            return b"TS:" + _format_canonical_utc_ts(dt_val).encode("ascii")

    raw = str(value).encode("utf-8")
    return f"T:{len(raw)}:".encode("ascii") + raw


def canonical_row_digest(
    row: Mapping[str, Any],
    ordered_columns: Sequence[ColumnSpec],
) -> bytes:
    """Compute a deterministic SHA-256 digest for one row across the given columns."""
    parts: list[bytes] = []
    for col in ordered_columns:
        parts.append(col.name.encode("utf-8") + b"=" + canonicalize_cell_bytes(row.get(col.name), col))
    return hashlib.sha256(b"\x1f".join(parts)).digest()


def _pk_tuple(row: Mapping[str, Any], pk_columns: Sequence[str]) -> tuple[Any, ...]:
    out: list[Any] = []
    for pk in pk_columns:
        val = row.get(pk)
        if isinstance(val, bool):
            val = 1 if val else 0
        out.append(val)
    return tuple(out)


def _pk_dict(pk_columns: Sequence[str], pk_vals: Sequence[Any]) -> dict[str, Any]:
    return {col: val for col, val in zip(pk_columns, pk_vals)}


def deterministic_pk_hash_key(
    table_name: str,
    pk_vals: Sequence[Any],
    *,
    seed: str,
) -> str:
    """Compute deterministic SHA-256 hash key for L2 PK hash-mod sampling."""
    payload = json.dumps([seed, table_name, list(pk_vals)], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def select_deterministic_l2_pks(
    table_name: str,
    pks: Iterable[tuple[Any, ...]],
    *,
    sample_size: int = DEFAULT_L2_SAMPLE_SIZE,
    seed: str,
) -> list[tuple[Any, ...]]:
    """Deterministically select up to `sample_size` PKs via PK hash ordering."""
    if sample_size <= 0:
        return []
    seen: set[tuple[Any, ...]] = set()
    scored: list[tuple[str, tuple[Any, ...]]] = []
    for pk in pks:
        if pk in seen:
            continue
        seen.add(pk)
        scored.append((deterministic_pk_hash_key(table_name, pk, seed=seed), pk))
    if len(scored) <= sample_size:
        scored.sort(key=lambda x: x[0])
        return [pk for _, pk in scored]
    top = heapq.nsmallest(sample_size, scored, key=lambda x: x[0])
    return [pk for _, pk in top]


# ── SQL execution helpers for PG ─────────────────────────────────────────────
def _pg_table_ref(learning_schema: str, table_name: str) -> str:
    return f"{_q(learning_schema)}.{_q(table_name)}"


def _pg_query_dicts(pg_conn: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    with pg_conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        cols = [d[0] for d in cur.description or ()]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


# ── Weekly full-table checksum (SQLite & PG identical algorithm) ─────────────
def _pk_order_clause(spec: TableParitySpec, *, dialect: str) -> str:
    col_map = spec.column_map
    parts: list[str] = []
    for pk in spec.pk_columns:
        c = col_map.get(pk)
        is_text = c is not None and c.pg_type == "TEXT"
        if is_text:
            coll = "COLLATE BINARY" if dialect == "sqlite" else 'COLLATE "C"'
            parts.append(f"{_q(pk)} {coll} ASC")
        else:
            parts.append(f"{_q(pk)} ASC")
    return ", ".join(parts)


def _normalize_window_date_key(val: Any, *, is_ts: bool = False) -> str | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, datetime):
        s = format_utc_ts(val)
        return s[:19] if is_ts else s[:10]
    if isinstance(val, date):
        return val.isoformat()[:10]
    raw = str(val).strip()
    if len(raw) < 10:
        return None
    prefix = raw[:10]
    if not _DATE_RE.fullmatch(prefix):
        return None
    if is_ts and len(raw) >= 19:
        return raw[:19].replace("T", " ")
    return prefix


def _stream_checksum_from_rows(
    spec: TableParitySpec,
    rows: Iterable[Mapping[str, Any]],
    *,
    engine: str,
    capture_clock_values: bool = False,
    window_date_col: str | None = None,
) -> TableChecksumResult:
    sorted_all_cols = tuple(sorted(spec.columns, key=lambda c: c.name))
    clock_names = spec.effective_clock_columns
    sorted_biz_cols = tuple(c for c in sorted_all_cols if c.name not in clock_names)

    full_hasher = hashlib.sha256()
    biz_hasher = hashlib.sha256()
    clock_map: dict[tuple[Any, ...], dict[str, Any]] = {}
    per_date_state: dict[str, list[Any]] = {}
    count = 0

    for row in rows:
        count += 1
        full_hasher.update(canonical_row_digest(row, sorted_all_cols))
        biz_digest = canonical_row_digest(row, sorted_biz_cols)
        biz_hasher.update(biz_digest)
        if capture_clock_values and clock_names:
            pk_t = _pk_tuple(row, spec.pk_columns)
            clock_map[pk_t] = {cn: row.get(cn) for cn in clock_names}
        if window_date_col is not None:
            dkey = _normalize_window_date_key(row.get(window_date_col), is_ts=False)
            if dkey is not None:
                entry = per_date_state.get(dkey)
                if entry is None:
                    h = hashlib.sha256()
                    h.update(biz_digest)
                    per_date_state[dkey] = [1, h]
                else:
                    entry[0] += 1
                    entry[1].update(biz_digest)

    per_date_digests = {d: (int(st[0]), st[1].hexdigest()) for d, st in per_date_state.items()}
    return TableChecksumResult(
        table_name=spec.name,
        engine=engine,
        row_count=count,
        checksum=full_hasher.hexdigest(),
        business_checksum=biz_hasher.hexdigest(),
        algorithm=CHECKSUM_ALGORITHM,
        clock_values_by_pk=clock_map,
        per_date_digests=per_date_digests,
    )


def _estimate_rows_json_bytes(rows: Sequence[Mapping[str, Any]]) -> int:
    """Estimate serialized D1 JSON payload size in bytes for adaptive weekly page sizing (CR r4 F2)."""
    if not rows:
        return 0
    return len(json.dumps(rows, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8"))


def compute_weekly_adaptive_page_size(
    avg_row_bytes: float,
    *,
    max_page_size: int = MAX_WEEKLY_PAGE_SIZE,
    min_page_size: int = MIN_WEEKLY_PAGE_SIZE,
    target_page_bytes: int = TARGET_WEEKLY_PAGE_BYTES,
) -> int:
    """Compute byte-safe weekly page size capped at <= 1,000 rows and targeting <= 20 MB (CR r4 F2)."""
    cap = max(1, min(int(max_page_size), MAX_WEEKLY_PAGE_SIZE))
    floor = max(1, min(int(min_page_size), cap))
    if not math.isfinite(avg_row_bytes) or avg_row_bytes <= 0:
        return cap
    by_bytes = int(target_page_bytes // max(1.0, avg_row_bytes))
    return max(floor, min(cap, by_bytes))


def compute_sqlite_table_checksum(
    d1_reader: GuardedD1Reader,
    spec: TableParitySpec,
    *,
    page_size: int = DEFAULT_WEEKLY_PAGE_SIZE,
    max_rows: int = DEFAULT_WEEKLY_CHECKSUM_MAX_ROWS,
    capture_clock_values: bool = False,
    window_date_col: str | None = None,
    target_page_bytes: int = TARGET_WEEKLY_PAGE_BYTES,
) -> TableChecksumResult:
    """Compute canonical full-table SHA-256 checksum on SQLite / D1 in PK order (E2 keyset, F2 byte-safe)."""
    select_cols = ", ".join(_q(c.name) for c in spec.columns)
    order_sql = _pk_order_clause(spec, dialect="sqlite")
    pk_cols = spec.pk_columns
    col_map = spec.column_map
    can_keyset = bool(pk_cols)

    # CR r4 F2: hard-cap page size at <= 1,000 rows; start with a safe probe page (<= 50 rows)
    # and adaptively size subsequent pages to stay <= target_page_bytes (20 MB << D1 50 MB limit).
    eff_cap = max(1, min(int(page_size), MAX_WEEKLY_PAGE_SIZE))
    min_page = min(MIN_WEEKLY_PAGE_SIZE, eff_cap)
    cur_page_size = min(eff_cap, WEEKLY_PROBE_PAGE_SIZE)
    max_avg_row_bytes = 0.0

    all_rows: list[dict[str, Any]] = []
    last_pk: tuple[Any, ...] | None = None
    offset = 0

    while True:
        page_allow_scan = True
        if can_keyset and last_pk is not None:
            if len(pk_cols) == 1:
                pk0 = pk_cols[0]
                sql = (
                    f"SELECT {select_cols} FROM {_q(spec.name)} "
                    f"WHERE {_q(pk0)} > ? ORDER BY {order_sql} LIMIT ?"
                )
                params: tuple[Any, ...] = (last_pk[0], int(cur_page_size))
                page_allow_scan = last_pk[0] is None
            elif all(v is not None for v in last_pk):
                # CR r5 F1: Direct B-tree row-value seek `("a", "b", ...) > (?, ?, ...)` so SQLite/D1
                # starts at the exact cursor tuple instead of scanning from row 0 on every page
                # (keeps per-page rows_read <= 2 * page_size and enables GuardedD1Reader EXPLAIN cache).
                pk_lhs = ", ".join(_q(pk) for pk in pk_cols)
                pk_rhs = ", ".join("?" for _ in pk_cols)
                sql = (
                    f"SELECT {select_cols} FROM {_q(spec.name)} "
                    f"WHERE ({pk_lhs}) > ({pk_rhs}) ORDER BY {order_sql} LIMIT ?"
                )
                params = (*last_pk, int(cur_page_size))
                page_allow_scan = False
            else:
                # Defensive fallback if a composite PK tuple ever contains NULL: anchor leading PK with >=
                # where non-null to preserve lexicographic progress.
                disjuncts: list[str] = []
                key_params: list[Any] = []
                for idx, pk in enumerate(pk_cols):
                    coll = "COLLATE BINARY" if (col_map.get(pk) and col_map[pk].pg_type == "TEXT") else ""
                    eq_parts = []
                    for prev_i in range(idx):
                        prev_pk = pk_cols[prev_i]
                        prev_coll = "COLLATE BINARY" if (col_map.get(prev_pk) and col_map[prev_pk].pg_type == "TEXT") else ""
                        eq_parts.append(f"{_q(prev_pk)} {prev_coll} = ?")
                        key_params.append(last_pk[prev_i])
                    eq_parts.append(f"{_q(pk)} {coll} > ?")
                    key_params.append(last_pk[idx])
                    disjuncts.append("(" + " AND ".join(eq_parts) + ")")
                sql = (
                    f"SELECT {select_cols} FROM {_q(spec.name)} "
                    f"WHERE {' OR '.join(disjuncts)} ORDER BY {order_sql} LIMIT ?"
                )
                params = (*key_params, int(cur_page_size))
        elif can_keyset:
            sql = f"SELECT {select_cols} FROM {_q(spec.name)} ORDER BY {order_sql} LIMIT ?"
            params = (int(cur_page_size),)
        else:
            sql = f"SELECT {select_cols} FROM {_q(spec.name)} ORDER BY {order_sql} LIMIT ? OFFSET ?"
            params = (int(cur_page_size), int(offset))

        try:
            res = _d1_query(
                d1_reader,
                sql,
                params,
                allow_scan=page_allow_scan,
                table_name=spec.name,
            )
        except D1SqlError:
            # CR r4 F2: On sudden wide-row spike hitting D1 50 MB limit (code 7500), halve page size
            # and retry the exact same keyset cursor (never retries 7429 overload).
            if cur_page_size <= 1:
                raise
            cur_page_size = max(1, cur_page_size // 2)
            eff_cap = min(eff_cap, cur_page_size)
            continue

        if not res.rows:
            break
        all_rows.extend(res.rows)
        if len(all_rows) > max_rows:
            raise ParityError("weekly_checksum_row_limit_exceeded")
        if len(res.rows) < cur_page_size:
            break
        if can_keyset:
            last_pk = _pk_tuple(res.rows[-1], pk_cols)
        else:
            offset += len(res.rows)

        # Dynamically adapt next page size from observed serialized JSON row width (F2).
        page_bytes = _estimate_rows_json_bytes(res.rows)
        avg_row = page_bytes / max(1, len(res.rows))
        if avg_row > max_avg_row_bytes:
            max_avg_row_bytes = avg_row
        cur_page_size = compute_weekly_adaptive_page_size(
            max_avg_row_bytes,
            max_page_size=eff_cap,
            min_page_size=min_page,
            target_page_bytes=target_page_bytes,
        )
    return _stream_checksum_from_rows(
        spec,
        all_rows,
        engine="sqlite",
        capture_clock_values=capture_clock_values,
        window_date_col=window_date_col,
    )


def compute_pg_table_checksum(
    pg_conn: Any,
    spec: TableParitySpec,
    *,
    learning_schema: str = "learning",
    page_size: int = DEFAULT_WEEKLY_PAGE_SIZE,
    max_rows: int = DEFAULT_WEEKLY_CHECKSUM_MAX_ROWS,
    capture_clock_values: bool = False,
    window_date_col: str | None = None,
) -> TableChecksumResult:
    """Compute canonical full-table SHA-256 checksum on PostgreSQL in identical PK order."""
    select_cols = ", ".join(_q(c.name) for c in spec.columns)
    order_sql = _pk_order_clause(spec, dialect="pg")
    tbl = _pg_table_ref(learning_schema, spec.name)

    sorted_all_cols = tuple(sorted(spec.columns, key=lambda c: c.name))
    clock_names = spec.effective_clock_columns
    sorted_biz_cols = tuple(c for c in sorted_all_cols if c.name not in clock_names)

    full_hasher = hashlib.sha256()
    biz_hasher = hashlib.sha256()
    clock_map: dict[tuple[Any, ...], dict[str, Any]] = {}
    per_date_state: dict[str, list[Any]] = {}
    count = 0

    sql = f"SELECT {select_cols} FROM {tbl} ORDER BY {order_sql}"
    with pg_conn.cursor() as cur:
        cur.execute(sql)
        col_names = [d[0] for d in cur.description or ()]
        while True:
            batch = cur.fetchmany(int(page_size))
            if not batch:
                break
            for raw_row in batch:
                count += 1
                if count > max_rows:
                    raise ParityError("weekly_checksum_row_limit_exceeded")
                row = dict(zip(col_names, raw_row))
                full_hasher.update(canonical_row_digest(row, sorted_all_cols))
                biz_digest = canonical_row_digest(row, sorted_biz_cols)
                biz_hasher.update(biz_digest)
                if capture_clock_values and clock_names:
                    pk_t = _pk_tuple(row, spec.pk_columns)
                    clock_map[pk_t] = {cn: row.get(cn) for cn in clock_names}
                if window_date_col is not None:
                    dkey = _normalize_window_date_key(row.get(window_date_col), is_ts=False)
                    if dkey is not None:
                        entry = per_date_state.get(dkey)
                        if entry is None:
                            h = hashlib.sha256()
                            h.update(biz_digest)
                            per_date_state[dkey] = [1, h]
                        else:
                            entry[0] += 1
                            entry[1].update(biz_digest)

    per_date_digests = {d: (int(st[0]), st[1].hexdigest()) for d, st in per_date_state.items()}
    return TableChecksumResult(
        table_name=spec.name,
        engine="pg",
        row_count=count,
        checksum=full_hasher.hexdigest(),
        business_checksum=biz_hasher.hexdigest(),
        algorithm=CHECKSUM_ALGORITHM,
        clock_values_by_pk=clock_map,
        per_date_digests=per_date_digests,
    )


# ── L0: Window COUNT + PK min/max ────────────────────────────────────────────
def _merge_min(cur_val: Any, new_val: Any) -> Any:
    if new_val is None:
        return cur_val
    if cur_val is None:
        return new_val
    return new_val if new_val < cur_val else cur_val


def _merge_max(cur_val: Any, new_val: Any) -> Any:
    if new_val is None:
        return cur_val
    if cur_val is None:
        return new_val
    return new_val if new_val > cur_val else cur_val


def _query_l0_side(
    spec: TableParitySpec,
    branches: Sequence[tuple[str, tuple[Any, ...]]],
    *,
    dialect: str,
    d1_reader: GuardedD1Reader | None = None,
    pg_conn: Any = None,
    learning_schema: str = "learning",
    allow_scan: bool = False,
) -> tuple[dict[str, Any], int]:
    agg_parts = ["COUNT(*) AS __row_count"]
    for idx, pk in enumerate(spec.pk_columns):
        agg_parts.append(f"MIN({_q(pk)}) AS __pk_min_{idx}")
        agg_parts.append(f"MAX({_q(pk)}) AS __pk_max_{idx}")
    select_sql = ", ".join(agg_parts)
    tbl = _q(spec.name) if dialect == "sqlite" else _pg_table_ref(learning_schema, spec.name)

    total_count = 0
    pk_min: dict[str, Any] = {pk: None for pk in spec.pk_columns}
    pk_max: dict[str, Any] = {pk: None for pk in spec.pk_columns}
    rows_read = 0

    for where_sql, params in branches:
        sql = f"SELECT {select_sql} FROM {tbl} {where_sql}".strip()
        if dialect == "sqlite":
            assert d1_reader is not None
            res = _d1_query(
                d1_reader,
                sql,
                params,
                allow_scan=allow_scan,
                table_name=spec.name,
            )
            rows_read += res.rows_read
            row = res.rows[0] if res.rows else {}
        else:
            rows = _pg_query_dicts(pg_conn, sql, params)
            row = rows[0] if rows else {}
        total_count += int(row.get("__row_count") or 0)
        for idx, pk in enumerate(spec.pk_columns):
            pk_min[pk] = _merge_min(pk_min[pk], row.get(f"__pk_min_{idx}"))
            pk_max[pk] = _merge_max(pk_max[pk], row.get(f"__pk_max_{idx}"))

    return {"row_count": total_count, "pk_min": pk_min, "pk_max": pk_max}, rows_read


def _build_daily_table_reconcile_key(
    spec: TableParitySpec,
    *,
    run_date: str,
    now_utc: datetime,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
    observed_max_values: Sequence[Any] = (),
) -> dict[str, Any] | None:
    """Build bounded date-range `key_json` for daily L0/L1 parity discrepancies (Card #904 / PR #750 S3).

    Allows S1-4 catch-up to reconcile the exact daily window slice and mark `reconciled`
    (instead of escalating 18 off-window-mutable large tables to `needs_weekend_reload`).
    """
    win = spec.window
    if (
        win is None
        or not win.column
        or win.mode
        not in {
            "date_lookback",
            "timestamp_lookback",
            "date_lookback_dual_partial_index",
            "horizon_date_lookback",
        }
    ):
        return None
    cutoff_date, cutoff_dt = resolve_daily_window_cutoff(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
    )
    is_ts = win.mode == "timestamp_lookback"
    diff_min = format_utc_ts(cutoff_dt) if is_ts else cutoff_date.isoformat()
    diff_max = format_utc_ts(now_utc) if is_ts else run_date
    for obs in observed_max_values:
        norm = _normalize_window_date_key(obs, is_ts=is_ts)
        if norm and norm > diff_max:
            diff_max = norm
    if diff_max < diff_min:
        diff_max = diff_min
    return {
        "date_col": win.column,
        "diff_min_date": diff_min,
        "diff_max_date": diff_max,
        "window_mode": win.mode,
        "source": "parity_daily",
    }


def _build_l0_layer_result(
    spec: TableParitySpec,
    *,
    d1_row_count: int,
    pg_row_count: int,
    d1_pk_min: Mapping[str, Any],
    pg_pk_min: Mapping[str, Any],
    d1_pk_max: Mapping[str, Any],
    pg_pk_max: Mapping[str, Any],
    rows_read: int,
    run_id: str,
    run_date: str,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
    reused_from_l1: bool = False,
    table_reconcile_key: dict[str, Any] | None = None,
) -> LayerResult:
    diffs: list[dict[str, Any]] = []
    count_delta = abs(int(d1_row_count) - int(pg_row_count))
    if count_delta != 0:
        diffs.append({"metric": "row_count", "d1": int(d1_row_count), "pg": int(pg_row_count), "delta": count_delta})

    col_map = spec.column_map
    clock_cols = spec.effective_clock_columns
    for pk in spec.pk_columns:
        cspec = col_map.get(pk, ColumnSpec(name=pk, pg_type="TEXT"))
        for bound_name, d1_map, pg_map in (
            ("pk_min", d1_pk_min, pg_pk_min),
            ("pk_max", d1_pk_max, pg_pk_max),
        ):
            ok, reason, meta = compare_cell_values(
                d1_map.get(pk),
                pg_map.get(pk),
                cspec,
                is_clock=(pk in clock_cols),
                clock_tolerance_seconds=clock_tolerance_seconds,
            )
            if not ok:
                diffs.append({"metric": f"{bound_name}:{pk}", "reason": reason, **meta})

    diff_count = len(diffs)
    eff_days = effective_daily_window_days(spec, daily_window_days)
    is_vacuous = diff_count == 0 and int(d1_row_count) == 0 and int(pg_row_count) == 0
    layer_status = "diff" if diff_count > 0 else ("vacuous" if is_vacuous else "ok")
    l0_metrics: dict[str, Any] = {
        "window_mode": spec.window.mode if spec.window else None,
        "daily_window_days": eff_days,
        "d1_count": int(d1_row_count),
        "pg_count": int(pg_row_count),
        "count_delta": count_delta,
        "diff_summary": diffs,
        "rows_read": rows_read,
    }
    if reused_from_l1:
        l0_metrics["reused_from_l1"] = True
    if is_vacuous:
        l0_metrics["vacuous"] = True
        l0_metrics["vacuous_reason"] = spec.expected_empty_reason or "window_empty_both_sides"
    return LayerResult(
        run_id=run_id,
        run_date=run_date,
        table_name=spec.name,
        level="L0",
        status=layer_status,
        diff_count=diff_count,
        metrics=l0_metrics,
        needs_table_reconcile=(diff_count > 0),
        table_reconcile_key=table_reconcile_key if diff_count > 0 else None,
        rows_read=rows_read,
    )


def run_table_l0(
    spec: TableParitySpec,
    *,
    d1_reader: GuardedD1Reader,
    pg_conn: Any,
    run_id: str,
    run_date: str,
    now_utc: datetime,
    learning_schema: str = "learning",
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
) -> LayerResult:
    """L0: bounded-window exact COUNT and PK min/max comparison."""
    allow_scan = spec.is_small_table(small_table_threshold)
    d1_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="sqlite",
    )
    pg_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="pg",
    )
    if d1_branches is None or pg_branches is None:
        return LayerResult(
            run_id=run_id,
            run_date=run_date,
            table_name=spec.name,
            level="L0",
            status="skipped",
            diff_count=0,
            metrics={"reason": "no_indexed_window"},
        )

    d1_m, rows_read = _query_l0_side(
        spec, d1_branches, dialect="sqlite", d1_reader=d1_reader, allow_scan=allow_scan
    )
    pg_m, _ = _query_l0_side(
        spec, pg_branches, dialect="pg", pg_conn=pg_conn, learning_schema=learning_schema
    )
    daily_rec_key = _build_daily_table_reconcile_key(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
    )
    return _build_l0_layer_result(
        spec,
        d1_row_count=int(d1_m["row_count"]),
        pg_row_count=int(pg_m["row_count"]),
        d1_pk_min=d1_m["pk_min"],
        pg_pk_min=pg_m["pk_min"],
        d1_pk_max=d1_m["pk_max"],
        pg_pk_max=pg_m["pk_max"],
        rows_read=rows_read,
        run_id=run_id,
        run_date=run_date,
        daily_window_days=daily_window_days,
        clock_tolerance_seconds=clock_tolerance_seconds,
        reused_from_l1=False,
        table_reconcile_key=daily_rec_key,
    )


# ── L1: A7 per-column distribution within window (F1: <= 100 result cols/query) ──
def _l1_column_exprs(idx: int, col: ColumnSpec, *, dialect: str) -> list[str]:
    qc = _q(col.name)
    parts: list[str] = [
        f"COUNT({qc}) AS __c{idx}_non_null",
        f"SUM(CASE WHEN {qc} IS NULL THEN 1 ELSE 0 END) AS __c{idx}_null",
    ]
    if col.pg_type == "DOUBLE PRECISION":
        if dialect == "sqlite":
            nan_cond = f"(typeof({qc}) = 'text' AND lower(trim({qc})) IN ('nan','+nan','-nan'))"
            inf_cond = (
                f"((typeof({qc}) = 'real' AND ({qc} > 1e308 OR {qc} < -1e308)) "
                f"OR (typeof({qc}) = 'text' AND lower(trim({qc})) IN "
                f"('inf','+inf','-inf','infinity','+infinity','-infinity','__sv_pos_inf__','__sv_neg_inf__')))"
            )
            finite_expr = f"CASE WHEN typeof({qc}) IN ('integer','real') AND {qc} <= 1e308 AND {qc} >= -1e308 THEN {qc} END"
        else:
            nan_cond = f"({qc} = 'NaN'::double precision)"
            inf_cond = f"({qc} = 'Infinity'::double precision OR {qc} = '-Infinity'::double precision)"
            finite_expr = (
                f"CASE WHEN {qc} IS NOT NULL AND {qc} <> 'NaN'::double precision "
                f"AND {qc} <> 'Infinity'::double precision AND {qc} <> '-Infinity'::double precision THEN {qc} END"
            )
        parts.append(f"SUM(CASE WHEN {nan_cond} THEN 1 ELSE 0 END) AS __c{idx}_nan")
        parts.append(f"SUM(CASE WHEN {inf_cond} THEN 1 ELSE 0 END) AS __c{idx}_inf")
        parts.append(f"SUM({finite_expr}) AS __c{idx}_sum")
        parts.append(f"MIN({finite_expr}) AS __c{idx}_min")
        parts.append(f"MAX({finite_expr}) AS __c{idx}_max")
    elif col.pg_type == "BIGINT":
        parts.append(f"SUM({qc}) AS __c{idx}_sum")
        parts.append(f"MIN({qc}) AS __c{idx}_min")
        parts.append(f"MAX({qc}) AS __c{idx}_max")
    elif col.pg_type == "BYTEA":
        len_fn = "length" if dialect == "sqlite" else "octet_length"
        parts.append(f"SUM({len_fn}({qc})) AS __c{idx}_sum")
    elif col.pg_type == "BOOLEAN":
        parts.append(f"SUM(CASE WHEN {qc} THEN 1 ELSE 0 END) AS __c{idx}_sum")
    elif col.pg_type != "JSONB":
        # TEXT / TIMESTAMP / TIMESTAMPTZ
        parts.append(f"MIN({qc}) AS __c{idx}_min")
        parts.append(f"MAX({qc}) AS __c{idx}_max")
    return parts


def _build_l1_select_chunks(
    spec: TableParitySpec,
    *,
    dialect: str,
    max_result_cols: int = DEFAULT_L1_MAX_COLUMNS_PER_QUERY,
) -> list[tuple[str, tuple[int, ...], int]]:
    """Split L1 aggregate SELECT into chunks strictly <= D1's 100-column result limit (CR r4 F1 / §14-11).

    Returns list of `(select_sql, column_indices_in_chunk, result_col_count)`.
    Chunk 0 always includes `__row_count` and `__pk_distinct`.
    """
    cap = max(10, min(int(max_result_cols), D1_MAX_RESULT_COLUMNS))
    header_parts: list[str] = ["COUNT(*) AS __row_count"]
    if len(spec.pk_columns) == 1:
        header_parts.append(f"COUNT(DISTINCT {_q(spec.pk_columns[0])}) AS __pk_distinct")
    elif len(spec.pk_columns) > 1:
        pk_args = ", ".join(_q(pk) for pk in spec.pk_columns)
        if dialect == "sqlite":
            header_parts.append(f"COUNT(DISTINCT json_array({pk_args})) AS __pk_distinct")
        else:
            header_parts.append(f"COUNT(DISTINCT ({pk_args})) AS __pk_distinct")
    else:
        header_parts.append("COUNT(*) AS __pk_distinct")

    chunks: list[tuple[str, tuple[int, ...], int]] = []
    cur_parts: list[str] = list(header_parts)
    cur_indices: list[int] = []

    for idx, col in enumerate(spec.columns):
        col_parts = _l1_column_exprs(idx, col, dialect=dialect)
        if cur_parts and (len(cur_parts) + len(col_parts) > cap):
            chunks.append((", ".join(cur_parts), tuple(cur_indices), len(cur_parts)))
            cur_parts = []
            cur_indices = []
        cur_parts.extend(col_parts)
        cur_indices.append(idx)

    if cur_parts:
        chunks.append((", ".join(cur_parts), tuple(cur_indices), len(cur_parts)))
    return chunks


def _build_l1_select_sql(spec: TableParitySpec, *, dialect: str) -> str:
    """Backward-compat helper returning chunk 0 SQL (use `_build_l1_select_chunks` for wide tables)."""
    chunks = _build_l1_select_chunks(spec, dialect=dialect)
    return chunks[0][0] if chunks else "COUNT(*) AS __row_count, COUNT(*) AS __pk_distinct"


def _merge_sum(cur_val: Any, new_val: Any) -> Any:
    if new_val is None:
        return cur_val
    if cur_val is None:
        return new_val
    return cur_val + new_val


def _query_l1_side(
    spec: TableParitySpec,
    branches: Sequence[tuple[str, tuple[Any, ...]]],
    *,
    dialect: str,
    d1_reader: GuardedD1Reader | None = None,
    pg_conn: Any = None,
    learning_schema: str = "learning",
    allow_scan: bool = False,
    max_result_cols: int = DEFAULT_L1_MAX_COLUMNS_PER_QUERY,
) -> tuple[dict[str, Any], int]:
    chunks = _build_l1_select_chunks(spec, dialect=dialect, max_result_cols=max_result_cols)
    tbl = _q(spec.name) if dialect == "sqlite" else _pg_table_ref(learning_schema, spec.name)

    total_rows = 0
    pk_distinct = 0
    col_stats: dict[str, dict[str, Any]] = {
        c.name: {"non_null": 0, "null": 0, "nan": 0, "inf": 0, "sum": None, "min": None, "max": None}
        for c in spec.columns
    }
    rows_read = 0

    for where_sql, params in branches:
        for chunk_idx, (select_sql, col_indices, _res_cols) in enumerate(chunks):
            sql = f"SELECT {select_sql} FROM {tbl} {where_sql}".strip()
            if dialect == "sqlite":
                assert d1_reader is not None
                res = _d1_query(
                    d1_reader,
                    sql,
                    params,
                    allow_scan=allow_scan,
                    table_name=spec.name,
                )
                rows_read += res.rows_read
                row = res.rows[0] if res.rows else {}
            else:
                rows = _pg_query_dicts(pg_conn, sql, params)
                row = rows[0] if rows else {}

            if chunk_idx == 0:
                total_rows += int(row.get("__row_count") or 0)
                # Disjoint branches (e.g. IS NULL vs IS NOT NULL partial indexes) sum distinct PKs cleanly.
                pk_distinct += int(row.get("__pk_distinct") or 0)
            for idx in col_indices:
                col = spec.columns[idx]
                st = col_stats[col.name]
                st["non_null"] += int(row.get(f"__c{idx}_non_null") or 0)
                st["null"] += int(row.get(f"__c{idx}_null") or 0)
                if col.pg_type == "DOUBLE PRECISION":
                    st["nan"] += int(row.get(f"__c{idx}_nan") or 0)
                    st["inf"] += int(row.get(f"__c{idx}_inf") or 0)
                if f"__c{idx}_sum" in row:
                    st["sum"] = _merge_sum(st["sum"], row.get(f"__c{idx}_sum"))
                if f"__c{idx}_min" in row:
                    st["min"] = _merge_min(st["min"], row.get(f"__c{idx}_min"))
                if f"__c{idx}_max" in row:
                    st["max"] = _merge_max(st["max"], row.get(f"__c{idx}_max"))

    return {"row_count": total_rows, "pk_distinct": pk_distinct, "columns": col_stats}, rows_read


def _can_derive_l0_from_l1(spec: TableParitySpec) -> bool:
    """True when L1 already computes exact COUNT(*) plus MIN/MAX for every PK column (CR r7 F2)."""
    col_map = spec.column_map
    return all(
        pk in col_map and col_map[pk].pg_type not in {"BYTEA", "BOOLEAN", "JSONB", "DOUBLE PRECISION"}
        for pk in spec.pk_columns
    )


def _build_l1_layer_result(
    spec: TableParitySpec,
    *,
    d1_m: Mapping[str, Any],
    pg_m: Mapping[str, Any],
    rows_read: int,
    run_id: str,
    run_date: str,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
    table_reconcile_key: dict[str, Any] | None = None,
) -> LayerResult:
    diffs: list[dict[str, Any]] = []
    if d1_m["pk_distinct"] != pg_m["pk_distinct"]:
        diffs.append(
            {
                "column": "__pk__",
                "metric": "pk_distinct",
                "d1": d1_m["pk_distinct"],
                "pg": pg_m["pk_distinct"],
            }
        )

    clock_cols = spec.effective_clock_columns
    for col in spec.columns:
        s1 = d1_m["columns"][col.name]
        s2 = pg_m["columns"][col.name]
        is_clock = col.name in clock_cols

        for count_key in ("non_null", "null", "nan", "inf"):
            if int(s1[count_key]) != int(s2[count_key]):
                diffs.append(
                    {
                        "column": col.name,
                        "metric": count_key,
                        "d1": int(s1[count_key]),
                        "pg": int(s2[count_key]),
                    }
                )

        if col.pg_type in {"BIGINT", "DOUBLE PRECISION", "BYTEA", "BOOLEAN"}:
            v1, v2 = s1["sum"], s2["sum"]
            if (v1 is None) != (v2 is None):
                diffs.append({"column": col.name, "metric": "sum", "reason": "null_mismatch"})
            elif v1 is not None and v2 is not None:
                if col.pg_type == "DOUBLE PRECISION":
                    if not math.isclose(float(v1), float(v2), rel_tol=1e-9, abs_tol=1e-9):
                        diffs.append({"column": col.name, "metric": "sum", "reason": "float_sum_mismatch"})
                else:
                    if int(v1) != int(v2):
                        diffs.append({"column": col.name, "metric": "sum", "reason": "int_sum_mismatch"})

        if col.pg_type not in {"BYTEA", "BOOLEAN", "JSONB"}:
            for bound in ("min", "max"):
                ok, reason, meta = compare_cell_values(
                    s1[bound],
                    s2[bound],
                    col,
                    is_clock=is_clock,
                    clock_tolerance_seconds=clock_tolerance_seconds,
                )
                if not ok:
                    diffs.append({"column": col.name, "metric": bound, "reason": reason, **meta})

    diff_count = len(diffs)
    eff_days = effective_daily_window_days(spec, daily_window_days)
    is_vacuous = diff_count == 0 and int(d1_m["row_count"]) == 0 and int(pg_m["row_count"]) == 0
    layer_status = "diff" if diff_count > 0 else ("vacuous" if is_vacuous else "ok")
    l1_metrics: dict[str, Any] = {
        "window_mode": spec.window.mode if spec.window else None,
        "daily_window_days": eff_days,
        "d1_pk_distinct": d1_m["pk_distinct"],
        "pg_pk_distinct": pg_m["pk_distinct"],
        "columns_checked": len(spec.columns),
        "diff_summary": diffs,
        "rows_read": rows_read,
    }
    if is_vacuous:
        l1_metrics["vacuous"] = True
        l1_metrics["vacuous_reason"] = spec.expected_empty_reason or "window_empty_both_sides"
    return LayerResult(
        run_id=run_id,
        run_date=run_date,
        table_name=spec.name,
        level="L1",
        status=layer_status,
        diff_count=diff_count,
        metrics=l1_metrics,
        needs_table_reconcile=(diff_count > 0),
        table_reconcile_key=table_reconcile_key if diff_count > 0 else None,
        rows_read=rows_read,
    )


def run_table_l0_and_l1(
    spec: TableParitySpec,
    *,
    d1_reader: GuardedD1Reader,
    pg_conn: Any,
    run_id: str,
    run_date: str,
    now_utc: datetime,
    learning_schema: str = "learning",
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
) -> tuple[LayerResult, LayerResult]:
    """Run L1 once and reuse its exact `__row_count` + PK MIN/MAX for L0 (CR r7 F2).

    Eliminates the duplicate L0 window scan (saving ~319k rows_read on 12/18 and ~267k on 12/19
    without shrinking any 28-day window or raising the 1,000,000 daily cap). Falls back to
    standalone `run_table_l0` only if a table has a non-orderable PK type.
    """
    allow_scan = spec.is_small_table(small_table_threshold)
    d1_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="sqlite",
    )
    pg_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="pg",
    )
    if d1_branches is None or pg_branches is None:
        l0_skip = LayerResult(
            run_id=run_id,
            run_date=run_date,
            table_name=spec.name,
            level="L0",
            status="skipped",
            diff_count=0,
            metrics={"reason": "no_indexed_window"},
        )
        l1_skip = LayerResult(
            run_id=run_id,
            run_date=run_date,
            table_name=spec.name,
            level="L1",
            status="skipped",
            diff_count=0,
            metrics={"reason": "no_indexed_window"},
        )
        return l0_skip, l1_skip

    d1_m, rows_read = _query_l1_side(
        spec, d1_branches, dialect="sqlite", d1_reader=d1_reader, allow_scan=allow_scan
    )
    pg_m, _ = _query_l1_side(
        spec, pg_branches, dialect="pg", pg_conn=pg_conn, learning_schema=learning_schema
    )
    observed_maxes: list[Any] = []
    if spec.window and spec.window.column:
        wcol = spec.window.column
        if wcol in d1_m["columns"]:
            observed_maxes.append(d1_m["columns"][wcol].get("max"))
        if wcol in pg_m["columns"]:
            observed_maxes.append(pg_m["columns"][wcol].get("max"))
    daily_rec_key = _build_daily_table_reconcile_key(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        observed_max_values=observed_maxes,
    )
    l1_res = _build_l1_layer_result(
        spec,
        d1_m=d1_m,
        pg_m=pg_m,
        rows_read=rows_read,
        run_id=run_id,
        run_date=run_date,
        daily_window_days=daily_window_days,
        clock_tolerance_seconds=clock_tolerance_seconds,
        table_reconcile_key=daily_rec_key,
    )
    if _can_derive_l0_from_l1(spec):
        d1_pk_min = {pk: d1_m["columns"][pk]["min"] for pk in spec.pk_columns}
        pg_pk_min = {pk: pg_m["columns"][pk]["min"] for pk in spec.pk_columns}
        d1_pk_max = {pk: d1_m["columns"][pk]["max"] for pk in spec.pk_columns}
        pg_pk_max = {pk: pg_m["columns"][pk]["max"] for pk in spec.pk_columns}
        l0_res = _build_l0_layer_result(
            spec,
            d1_row_count=int(d1_m["row_count"]),
            pg_row_count=int(pg_m["row_count"]),
            d1_pk_min=d1_pk_min,
            pg_pk_min=pg_pk_min,
            d1_pk_max=d1_pk_max,
            pg_pk_max=pg_pk_max,
            rows_read=0,
            run_id=run_id,
            run_date=run_date,
            daily_window_days=daily_window_days,
            clock_tolerance_seconds=clock_tolerance_seconds,
            reused_from_l1=True,
            table_reconcile_key=daily_rec_key,
        )
    else:
        l0_res = run_table_l0(
            spec,
            d1_reader=d1_reader,
            pg_conn=pg_conn,
            run_id=run_id,
            run_date=run_date,
            now_utc=now_utc,
            learning_schema=learning_schema,
            daily_window_days=daily_window_days,
            second_prev_trading_day=second_prev_trading_day,
            small_table_threshold=small_table_threshold,
            clock_tolerance_seconds=clock_tolerance_seconds,
        )
    return l0_res, l1_res


def run_table_l1(
    spec: TableParitySpec,
    *,
    d1_reader: GuardedD1Reader,
    pg_conn: Any,
    run_id: str,
    run_date: str,
    now_utc: datetime,
    learning_schema: str = "learning",
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
) -> LayerResult:
    """L1 (A7 distribution): per-column count/sum/min/max/NULL/NaN/Inf + PK distinct count."""
    allow_scan = spec.is_small_table(small_table_threshold)
    d1_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="sqlite",
    )
    pg_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="pg",
    )
    if d1_branches is None or pg_branches is None:
        return LayerResult(
            run_id=run_id,
            run_date=run_date,
            table_name=spec.name,
            level="L1",
            status="skipped",
            diff_count=0,
            metrics={"reason": "no_indexed_window"},
        )

    d1_m, rows_read = _query_l1_side(
        spec, d1_branches, dialect="sqlite", d1_reader=d1_reader, allow_scan=allow_scan
    )
    pg_m, _ = _query_l1_side(
        spec, pg_branches, dialect="pg", pg_conn=pg_conn, learning_schema=learning_schema
    )
    observed_maxes: list[Any] = []
    if spec.window and spec.window.column:
        wcol = spec.window.column
        if wcol in d1_m["columns"]:
            observed_maxes.append(d1_m["columns"][wcol].get("max"))
        if wcol in pg_m["columns"]:
            observed_maxes.append(pg_m["columns"][wcol].get("max"))
    daily_rec_key = _build_daily_table_reconcile_key(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        observed_max_values=observed_maxes,
    )
    return _build_l1_layer_result(
        spec,
        d1_m=d1_m,
        pg_m=pg_m,
        rows_read=rows_read,
        run_id=run_id,
        run_date=run_date,
        daily_window_days=daily_window_days,
        clock_tolerance_seconds=clock_tolerance_seconds,
        table_reconcile_key=daily_rec_key,
    )


def _format_probe_date_value(val: Any) -> str:
    if isinstance(val, datetime):
        return val.date().isoformat()
    if isinstance(val, date):
        return val.isoformat()
    return str(val).strip()


def _probe_whole_table_max_date(
    spec: TableParitySpec,
    *,
    dialect: str,
    d1_reader: GuardedD1Reader | None = None,
    pg_conn: Any = None,
    learning_schema: str = "learning",
    allow_scan: bool = False,
) -> Any:
    """Run an indexed `SELECT MAX(<window_col>)` whole-table probe (0 SCAN on large tables, ~1 row read)."""
    win = spec.window
    assert win is not None and win.column is not None
    tbl = _q(spec.name) if dialect == "sqlite" else _pg_table_ref(learning_schema, spec.name)
    col = _q(win.column)
    ph = "?" if dialect == "sqlite" else "%s"

    queries: list[tuple[str, tuple[Any, ...]]]
    if win.mode in {"date_lookback", "timestamp_lookback"}:
        queries = [(f"SELECT MAX({col}) AS __max_v FROM {tbl}", ())]
    elif win.mode == "date_lookback_dual_partial_index":
        pcol = _q(win.partial_null_column or "counterfactual_reward")
        queries = [
            (f"SELECT MAX({col}) AS __max_v FROM {tbl} WHERE {pcol} IS NULL", ()),
            (f"SELECT MAX({col}) AS __max_v FROM {tbl} WHERE {pcol} IS NOT NULL", ()),
        ]
    elif win.mode == "horizon_date_lookback":
        horizons = tuple(win.horizon_values or DEFAULT_HORIZON_VALUES)
        queries = [(f'SELECT MAX({col}) AS __max_v FROM {tbl} WHERE "horizon_days" = {ph}', (h,)) for h in horizons]
    else:
        return None

    best: Any = None
    for sql, params in queries:
        if dialect == "sqlite":
            assert d1_reader is not None
            res = _d1_query(
                d1_reader,
                sql,
                params,
                allow_scan=allow_scan,
                table_name=spec.name,
            )
            row = res.rows[0] if res.rows else {}
        else:
            rows = _pg_query_dicts(pg_conn, sql, params)
            row = rows[0] if rows else {}
        best = _merge_max(best, row.get("__max_v"))
    return best


def _probe_data_proven_vacuous_reason(
    spec: TableParitySpec,
    *,
    d1_reader: GuardedD1Reader,
    pg_conn: Any,
    run_date: str,
    now_utc: datetime,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    learning_schema: str = "learning",
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
) -> str | None:
    """Prove whether a vacuous daily table is legitimately empty using live D1 & PG data (CR r7 F1).

    Invariants:
      - The 10 late-maturing 28-day tables (`DEFAULT_LATE_MATURING_TABLES`) are NEVER eligible
        for data-proven exemption — if empty in their 28-day window, they ALWAYS block acceptance.
      - For `full_small_table`, L1 already scanned the entire table on both sides with 0/0 rows ->
        `"table_empty"` (0 extra queries).
      - For date/timestamp windowed tables, probes indexed `MAX(<window_col>)` on BOTH D1 & PG:
          * Both `None` -> `"table_empty"`.
          * Both non-None, matching, and strictly earlier than window cutoff ->
            `"no_new_rows_since:<YYYY-MM-DD>"`.
          * Any mismatch (D1 vs PG last date differs, one empty / one non-empty, date inside/after
            window, or non-fatal probe error) -> `None` (stays unexpected vacuous & blocks acceptance).
    """
    if spec.name in DEFAULT_LATE_MATURING_TABLES:
        return None
    win = spec.window
    if win is None:
        return None
    if win.mode == "full_small_table":
        return "table_empty"
    if win.mode not in {
        "date_lookback",
        "timestamp_lookback",
        "date_lookback_dual_partial_index",
        "horizon_date_lookback",
    } or win.column is None:
        return None

    allow_scan = spec.is_small_table(small_table_threshold)
    try:
        d1_max = _probe_whole_table_max_date(
            spec,
            dialect="sqlite",
            d1_reader=d1_reader,
            learning_schema=learning_schema,
            allow_scan=allow_scan,
        )
        pg_max = _probe_whole_table_max_date(
            spec, dialect="pg", pg_conn=pg_conn, learning_schema=learning_schema
        )
    except (
        ExplainGateError,
        RowsReadCircuitBreakerError,
        D1RateLimit429Error,
        D1OverloadStopError,
        RowsReadUnavailableError,
    ):
        raise
    except Exception:
        if hasattr(pg_conn, "rollback"):
            try:
                pg_conn.rollback()
            except Exception:
                pass
        return None

    if d1_max is None and pg_max is None:
        return "table_empty"
    if d1_max is None or pg_max is None:
        return None

    cutoff_date_obj, cutoff_dt = resolve_daily_window_cutoff(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
    )
    if win.mode == "timestamp_lookback":
        d1_dt = parse_utc_timestamp(d1_max)
        pg_dt = parse_utc_timestamp(pg_max)
        if d1_dt is not None and pg_dt is not None:
            is_clock = win.column in spec.effective_clock_columns
            if is_clock:
                same = abs((d1_dt - pg_dt).total_seconds()) <= float(clock_tolerance_seconds)
            else:
                same = d1_dt == pg_dt
            if same and d1_dt < cutoff_dt and pg_dt < cutoff_dt:
                return f"no_new_rows_since:{d1_dt.date().isoformat()}"
            return None
        d1_s = str(d1_max).strip()
        pg_s = str(pg_max).strip()
        cutoff_s = format_utc_ts(cutoff_dt)
        if d1_s == pg_s and d1_s < cutoff_s and len(d1_s) >= 10 and _DATE_RE.fullmatch(d1_s[:10]):
            return f"no_new_rows_since:{d1_s[:10]}"
        return None

    cutoff_date = cutoff_date_obj.isoformat()
    d1_s = _format_probe_date_value(d1_max)
    pg_s = _format_probe_date_value(pg_max)
    if d1_s != pg_s:
        return None
    if len(d1_s) < 10 or not _DATE_RE.fullmatch(d1_s[:10]):
        return None
    if d1_s[:10] >= cutoff_date:
        return None
    return f"no_new_rows_since:{d1_s[:10]}"


# ── L2: Bounded-window deterministic PK hash-mod sampling (<=200 rows) ───────
def _fetch_window_pks(
    spec: TableParitySpec,
    branches: Sequence[tuple[str, tuple[Any, ...]]],
    *,
    dialect: str,
    d1_reader: GuardedD1Reader | None = None,
    pg_conn: Any = None,
    learning_schema: str = "learning",
    allow_scan: bool = False,
    max_pk_fetch: int = DEFAULT_L2_PK_FETCH_LIMIT,
) -> tuple[list[tuple[Any, ...]], int]:
    pk_sql = ", ".join(_q(pk) for pk in spec.pk_columns)
    tbl = _q(spec.name) if dialect == "sqlite" else _pg_table_ref(learning_schema, spec.name)
    ph = "?" if dialect == "sqlite" else "%s"

    pks: list[tuple[Any, ...]] = []
    rows_read = 0
    remaining = max(1, int(max_pk_fetch))

    for where_sql, params in branches:
        if remaining <= 0:
            break
        # Lead ORDER BY with the window's indexed leading column(s) so SQLite stays strictly
        # on the window index (`SEARCH`) instead of flipping to a full PK covering-index SCAN,
        # while keeping the ordering 100% deterministic across SQLite and PG.
        order_cols: list[str] = []
        if spec.window is not None and spec.window.mode == "horizon_date_lookback":
            order_cols.append("horizon_days")
        if spec.window is not None and spec.window.column:
            if spec.window.column not in order_cols:
                order_cols.append(spec.window.column)
        for pk in spec.pk_columns:
            if pk not in order_cols:
                order_cols.append(pk)
        order_parts: list[str] = []
        for col_name in order_cols:
            c_spec = spec.column_map.get(col_name)
            is_text = c_spec is not None and c_spec.pg_type == "TEXT"
            if is_text:
                coll = "COLLATE BINARY" if dialect == "sqlite" else 'COLLATE "C"'
                order_parts.append(f"{_q(col_name)} {coll} ASC")
            else:
                order_parts.append(f"{_q(col_name)} ASC")
        order_sql = ", ".join(order_parts)
        sql = f"SELECT {pk_sql} FROM {tbl} {where_sql} ORDER BY {order_sql} LIMIT {ph}".strip()
        full_params = (*params, remaining)
        if dialect == "sqlite":
            assert d1_reader is not None
            res = _d1_query(
                d1_reader,
                sql,
                full_params,
                allow_scan=allow_scan,
                table_name=spec.name,
            )
            rows_read += res.rows_read
            rows = res.rows
        else:
            rows = _pg_query_dicts(pg_conn, sql, full_params)
        for row in rows:
            pks.append(_pk_tuple(row, spec.pk_columns))
        remaining -= len(rows)

    return pks, rows_read


def _fetch_rows_by_pks(
    spec: TableParitySpec,
    pks: Sequence[tuple[Any, ...]],
    *,
    dialect: str,
    d1_reader: GuardedD1Reader | None = None,
    pg_conn: Any = None,
    learning_schema: str = "learning",
    allow_scan: bool = False,
) -> tuple[dict[tuple[Any, ...], dict[str, Any]], int]:
    if not pks:
        return {}, 0
    select_cols = ", ".join(_q(c.name) for c in spec.columns)
    tbl = _q(spec.name) if dialect == "sqlite" else _pg_table_ref(learning_schema, spec.name)
    ph = "?" if dialect == "sqlite" else "%s"

    out: dict[tuple[Any, ...], dict[str, Any]] = {}
    rows_read = 0

    if len(spec.pk_columns) == 1:
        pk_col = _q(spec.pk_columns[0])
        batch_size = D1_MAX_BOUND_PARAMS
        for i in range(0, len(pks), batch_size):
            batch = pks[i : i + batch_size]
            in_phs = ", ".join(ph for _ in batch)
            sql = f"SELECT {select_cols} FROM {tbl} WHERE {pk_col} IN ({in_phs})"
            params = tuple(pk[0] for pk in batch)
            if dialect == "sqlite":
                assert d1_reader is not None
                # Primary-key IN lookup uses PK index on large tables (allow_scan=False) and respects
                # verified small-table allow_scan when SQLite ANALYZE picks a 1-page scan on tiny tables.
                res = _d1_query(
                    d1_reader,
                    sql,
                    params,
                    allow_scan=allow_scan,
                    table_name=spec.name,
                )
                rows_read += res.rows_read
                rows = res.rows
            else:
                rows = _pg_query_dicts(pg_conn, sql, params)
            for r in rows:
                out[_pk_tuple(r, spec.pk_columns)] = r
    else:
        # CR r5 F2 (SPEC §15-7): Batch composite-PK L2 lookups via `(a=? AND b=?) OR ...` strictly
        # within Cloudflare D1's 100-parameter hard cap (`max(1, 100 // len(pk_columns))` tuples/batch).
        # SQLite uses MULTI-INDEX OR (SEARCH, 0 SCAN) and GuardedD1Reader caches EXPLAIN per batch template!
        tuple_cond = "(" + " AND ".join(f"{_q(pk)} = {ph}" for pk in spec.pk_columns) + ")"
        batch_size = max(1, D1_MAX_BOUND_PARAMS // len(spec.pk_columns))
        for i in range(0, len(pks), batch_size):
            batch = pks[i : i + batch_size]
            where_or = " OR ".join(tuple_cond for _ in batch)
            sql = f"SELECT {select_cols} FROM {tbl} WHERE {where_or}"
            params = tuple(val for pk_vals in batch for val in pk_vals)
            if dialect == "sqlite":
                assert d1_reader is not None
                res = _d1_query(
                    d1_reader,
                    sql,
                    params,
                    allow_scan=allow_scan,
                    table_name=spec.name,
                )
                rows_read += res.rows_read
                rows = res.rows
            else:
                rows = _pg_query_dicts(pg_conn, sql, params)
            for r in rows:
                out[_pk_tuple(r, spec.pk_columns)] = r

    return out, rows_read


def run_table_l2(
    spec: TableParitySpec,
    *,
    d1_reader: GuardedD1Reader,
    pg_conn: Any,
    run_id: str,
    run_date: str,
    now_utc: datetime,
    learning_schema: str = "learning",
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    second_prev_trading_day: str | None = None,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    sample_size: int = DEFAULT_L2_SAMPLE_SIZE,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
    sample_seed: str | None = None,
    max_pk_fetch: int = DEFAULT_L2_PK_FETCH_LIMIT,
) -> LayerResult:
    """L2: deterministic PK hash-mod sampling strictly inside the indexed change window."""
    allow_scan = spec.is_small_table(small_table_threshold)
    d1_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="sqlite",
    )
    pg_branches = _resolve_window_branches(
        spec,
        run_date=run_date,
        now_utc=now_utc,
        daily_window_days=daily_window_days,
        second_prev_trading_day=second_prev_trading_day,
        dialect="pg",
    )
    if d1_branches is None or pg_branches is None:
        return LayerResult(
            run_id=run_id,
            run_date=run_date,
            table_name=spec.name,
            level="L2",
            status="skipped",
            diff_count=0,
            metrics={"reason": "no_indexed_window"},
        )

    seed = sample_seed or run_date
    d1_pks, rr1 = _fetch_window_pks(
        spec,
        d1_branches,
        dialect="sqlite",
        d1_reader=d1_reader,
        allow_scan=allow_scan,
        max_pk_fetch=max_pk_fetch,
    )
    pg_pks, _ = _fetch_window_pks(
        spec,
        pg_branches,
        dialect="pg",
        pg_conn=pg_conn,
        learning_schema=learning_schema,
        max_pk_fetch=max_pk_fetch,
    )

    d1_selected = select_deterministic_l2_pks(spec.name, d1_pks, sample_size=sample_size, seed=seed)
    pg_selected = select_deterministic_l2_pks(spec.name, pg_pks, sample_size=sample_size, seed=seed)
    # Deterministic union catches both missing-in-PG and extra-in-PG rows inside the window.
    target_pks = select_deterministic_l2_pks(
        spec.name,
        [*d1_selected, *pg_selected],
        sample_size=max(sample_size, len(d1_selected) + len(pg_selected)),
        seed=seed,
    )
    # Cap union at 2 * sample_size to stay strictly bounded.
    target_pks = target_pks[: max(1, sample_size * 2)]

    d1_rows, rr2 = _fetch_rows_by_pks(
        spec,
        target_pks,
        dialect="sqlite",
        d1_reader=d1_reader,
        allow_scan=allow_scan,
    )
    pg_rows, _ = _fetch_rows_by_pks(
        spec,
        target_pks,
        dialect="pg",
        pg_conn=pg_conn,
        learning_schema=learning_schema,
    )
    total_rr = rr1 + rr2

    clock_cols = spec.effective_clock_columns
    missing_in_pg = 0
    extra_in_pg = 0
    cell_diff_count = 0
    clock_within_tol_count = 0
    column_diff_counts: dict[str, int] = {}
    reason_counts: dict[str, int] = {}
    reconcile_keys: list[dict[str, Any]] = []

    for pk in target_pks:
        r1 = d1_rows.get(pk)
        r2 = pg_rows.get(pk)
        if r1 is None and r2 is None:
            continue
        if r1 is not None and r2 is None:
            missing_in_pg += 1
            reason_counts["missing_in_pg"] = reason_counts.get("missing_in_pg", 0) + 1
            reconcile_keys.append({"pk": _pk_dict(spec.pk_columns, pk), "reason": "parity_L2_missing_in_pg"})
            continue
        if r1 is None and r2 is not None:
            extra_in_pg += 1
            reason_counts["extra_in_pg"] = reason_counts.get("extra_in_pg", 0) + 1
            reconcile_keys.append({"pk": _pk_dict(spec.pk_columns, pk), "reason": "parity_L2_extra_in_pg"})
            continue

        assert r1 is not None and r2 is not None
        row_has_diff = False
        row_reasons: list[str] = []
        for col in spec.columns:
            is_clock = col.name in clock_cols
            ok, reason, meta = compare_cell_values(
                r1.get(col.name),
                r2.get(col.name),
                col,
                is_clock=is_clock,
                clock_tolerance_seconds=clock_tolerance_seconds,
            )
            if ok:
                if is_clock and meta.get("delta_seconds", 0.0) > 0.0:
                    clock_within_tol_count += 1
                continue
            row_has_diff = True
            cell_diff_count += 1
            column_diff_counts[col.name] = column_diff_counts.get(col.name, 0) + 1
            rk = reason or "value_mismatch"
            reason_counts[rk] = reason_counts.get(rk, 0) + 1
            if rk not in row_reasons:
                row_reasons.append(rk)
        if row_has_diff:
            reconcile_keys.append(
                {
                    "pk": _pk_dict(spec.pk_columns, pk),
                    "reason": f"parity_L2_{row_reasons[0]}" if row_reasons else "parity_L2_cell_diff",
                }
            )

    diff_count = missing_in_pg + extra_in_pg + cell_diff_count
    eff_days = effective_daily_window_days(spec, daily_window_days)
    is_vacuous = diff_count == 0 and len(d1_pks) == 0 and len(pg_pks) == 0
    layer_status = "diff" if diff_count > 0 else ("vacuous" if is_vacuous else "ok")
    l2_exhaustive = (
        len(d1_pks) <= sample_size
        and len(pg_pks) <= sample_size
        and len(d1_pks) < max_pk_fetch
        and len(pg_pks) < max_pk_fetch
    )
    l2_metrics: dict[str, Any] = {
        "window_mode": spec.window.mode if spec.window else None,
        "daily_window_days": eff_days,
        "sample_size_cap": sample_size,
        "sampled_rows": len(target_pks),
        "l2_exhaustive": l2_exhaustive,
        "missing_in_pg": missing_in_pg,
        "extra_in_pg": extra_in_pg,
        "cell_diff_count": cell_diff_count,
        "clock_within_tolerance_count": clock_within_tol_count,
        "column_diff_counts": column_diff_counts,
        "reason_counts": reason_counts,
        "rows_read": total_rr,
    }
    if is_vacuous:
        l2_metrics["vacuous"] = True
        l2_metrics["vacuous_reason"] = spec.expected_empty_reason or "window_empty_both_sides"
    return LayerResult(
        run_id=run_id,
        run_date=run_date,
        table_name=spec.name,
        level="L2",
        status=layer_status,
        diff_count=diff_count,
        metrics=l2_metrics,
        reconcile_keys=reconcile_keys,
        rows_read=total_rr,
    )


def _resolve_weekly_diff_date_range_large(
    spec: TableParitySpec,
    *,
    win_date_col: str,
    is_ts: bool,
    d1_reader: GuardedD1Reader,
    pg_conn: Any,
    learning_schema: str,
) -> tuple[str | None, str | None]:
    """Compute `(diff_min_date, diff_max_date)` for a >=200k table when weekly COUNT differs (§12-1)."""
    qcol = _q(win_date_col)
    d1_mm = _d1_query(
        d1_reader,
        f"SELECT MIN({qcol}) AS __min_d, MAX({qcol}) AS __max_d FROM {_q(spec.name)}",
        (),
        allow_scan=True,
        table_name=spec.name,
    )
    pg_mm = _pg_query_dicts(
        pg_conn,
        f"SELECT MIN({qcol}) AS __min_d, MAX({qcol}) AS __max_d FROM {_pg_table_ref(learning_schema, spec.name)}",
        (),
    )
    d1_r = d1_mm.rows[0] if d1_mm.rows else {}
    pg_r = pg_mm[0] if pg_mm else {}
    d1_min = _normalize_window_date_key(d1_r.get("__min_d"), is_ts=is_ts)
    d1_max = _normalize_window_date_key(d1_r.get("__max_d"), is_ts=is_ts)
    pg_min = _normalize_window_date_key(pg_r.get("__min_d"), is_ts=is_ts)
    pg_max = _normalize_window_date_key(pg_r.get("__max_d"), is_ts=is_ts)

    if d1_min != pg_min:
        mins = [x for x in (d1_min, pg_min) if x]
        maxs = [x for x in (d1_max, pg_max) if x]
        return (min(mins) if mins else None), (max(maxs) if maxs else None)

    # Same outer bounds: compare per-day row counts to locate inner gap dates.
    d1_grp = _d1_query(
        d1_reader,
        f"SELECT SUBSTR(CAST({qcol} AS TEXT), 1, 10) AS __d, COUNT(*) AS __c FROM {_q(spec.name)} GROUP BY 1",
        (),
        allow_scan=True,
        table_name=spec.name,
    )
    pg_grp = _pg_query_dicts(
        pg_conn,
        f"SELECT LEFT(CAST({qcol} AS TEXT), 10) AS __d, COUNT(*) AS __c FROM {_pg_table_ref(learning_schema, spec.name)} GROUP BY 1",
        (),
    )
    d1_counts = {
        k: int(r.get("__c") or 0)
        for r in d1_grp.rows
        if (k := _normalize_window_date_key(r.get("__d"), is_ts=False)) is not None
    }
    pg_counts = {
        k: int(r.get("__c") or 0)
        for r in pg_grp
        if (k := _normalize_window_date_key(r.get("__d"), is_ts=False)) is not None
    }
    diff_days = sorted(d for d in (set(d1_counts) | set(pg_counts)) if d1_counts.get(d, 0) != pg_counts.get(d, 0))
    if diff_days:
        return diff_days[0], diff_days[-1]
    mins = [x for x in (d1_min, pg_min) if x]
    maxs = [x for x in (d1_max, pg_max) if x]
    return (min(mins) if mins else None), (max(maxs) if maxs else None)


# ── Weekly mode: Full-table exact COUNT + <200k canonical checksum ───────────
def run_table_weekly(
    spec: TableParitySpec,
    *,
    d1_reader: GuardedD1Reader,
    pg_conn: Any,
    run_id: str,
    run_date: str,
    learning_schema: str = "learning",
    weekly_checksum_max_rows: int = DEFAULT_WEEKLY_CHECKSUM_MAX_ROWS,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
    page_size: int = DEFAULT_WEEKLY_PAGE_SIZE,
    write_results: bool = False,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> LayerResult:
    """Weekly mode (Saturday window): full-table exact COUNT + <200k full-table checksum."""
    d1_cnt_res = _d1_query(
        d1_reader,
        f"SELECT COUNT(*) AS __cnt FROM {_q(spec.name)}",
        (),
        allow_scan=True,
        table_name=spec.name,
    )
    d1_count = int((d1_cnt_res.rows[0] if d1_cnt_res.rows else {}).get("__cnt") or 0)
    rows_read = d1_cnt_res.rows_read

    pg_cnt_rows = _pg_query_dicts(
        pg_conn,
        f"SELECT COUNT(*) AS __cnt FROM {_pg_table_ref(learning_schema, spec.name)}",
        (),
    )
    pg_count = int((pg_cnt_rows[0] if pg_cnt_rows else {}).get("__cnt") or 0)
    count_delta = abs(d1_count - pg_count)

    checksum_eligible = max(d1_count, pg_count) < int(weekly_checksum_max_rows)
    win_date_col: str | None = None
    win_is_ts = False
    if (
        spec.window is not None
        and spec.window.column is not None
        and spec.window.mode in {
            "date_lookback",
            "timestamp_lookback",
            "date_lookback_dual_partial_index",
            "horizon_date_lookback",
        }
    ):
        win_date_col = spec.window.column
        win_is_ts = spec.window.mode == "timestamp_lookback"

    metrics: dict[str, Any] = {
        "mode": "weekly",
        "d1_count": d1_count,
        "pg_count": pg_count,
        "count_delta": count_delta,
        "checksum_threshold_rows": int(weekly_checksum_max_rows),
        "checksum_eligible": checksum_eligible,
        "checksum_algorithm": CHECKSUM_ALGORITHM,
    }

    diff_count = 1 if count_delta != 0 else 0
    reconcile_keys: list[dict[str, Any]] = []
    diff_min_date: str | None = None
    diff_max_date: str | None = None

    # SPEC 12/23 Appendix #7 (CR r11 F1): Persist weekly COUNT mismatch into `parity_runs_v1`
    # IMMEDIATELY BEFORE running checksum or large-table date-range probe so a subsequent 429 /
    # rows_read_unavailable / timeout cannot discard the detected count diff.
    if write_results and count_delta != 0:
        early_dir = "pg_extra" if pg_count > d1_count else "pg_missing"
        early_metrics = dict(metrics)
        early_metrics["diff_direction"] = early_dir
        early_metrics["rows_read"] = rows_read
        early_metrics["early_count_diff_flushed"] = True
        write_parity_run_row(
            pg_conn,
            LayerResult(
                run_id=run_id,
                run_date=run_date,
                table_name=spec.name,
                level="weekly",
                status="diff",
                diff_count=diff_count,
                metrics=early_metrics,
                rows_read=rows_read,
            ),
            mirror_schema=mirror_schema,
        )

    if checksum_eligible:
        rr_before = d1_reader.total_rows_read
        has_clocks = bool(spec.effective_clock_columns)
        d1_ck = compute_sqlite_table_checksum(
            d1_reader,
            spec,
            page_size=page_size,
            max_rows=weekly_checksum_max_rows,
            capture_clock_values=has_clocks,
            window_date_col=win_date_col,
        )
        rows_read += d1_reader.total_rows_read - rr_before
        pg_ck = compute_pg_table_checksum(
            pg_conn,
            spec,
            learning_schema=learning_schema,
            page_size=page_size,
            max_rows=weekly_checksum_max_rows,
            capture_clock_values=has_clocks,
            window_date_col=win_date_col,
        )

        exact_checksum_match = d1_ck.checksum == pg_ck.checksum
        business_checksum_match = d1_ck.business_checksum == pg_ck.business_checksum
        clock_exceeded = 0

        if exact_checksum_match:
            checksum_ok = True
        elif business_checksum_match and has_clocks and count_delta == 0:
            # Business columns are bit-for-bit identical; verify clock columns obey Q2 <= 2.0s.
            all_pks = set(d1_ck.clock_values_by_pk.keys()) | set(pg_ck.clock_values_by_pk.keys())
            for pk in all_pks:
                m1 = d1_ck.clock_values_by_pk.get(pk) or {}
                m2 = pg_ck.clock_values_by_pk.get(pk) or {}
                for cname in spec.effective_clock_columns:
                    ok, _, _ = compare_clock_values(
                        m1.get(cname), m2.get(cname), tolerance_seconds=clock_tolerance_seconds
                    )
                    if not ok:
                        clock_exceeded += 1
                        reconcile_keys.append(
                            {"pk": _pk_dict(spec.pk_columns, pk), "reason": "parity_weekly_clock_exceeded"}
                        )
            checksum_ok = clock_exceeded == 0
        else:
            checksum_ok = False

        metrics.update(
            {
                "d1_checksum": d1_ck.checksum,
                "pg_checksum": pg_ck.checksum,
                "d1_business_checksum": d1_ck.business_checksum,
                "pg_business_checksum": pg_ck.business_checksum,
                "exact_checksum_match": exact_checksum_match,
                "business_checksum_match": business_checksum_match,
                "checksum_match": checksum_ok,
                "clock_exceeded_count": clock_exceeded,
                "checksum_rows": d1_ck.row_count,
            }
        )
        if not checksum_ok:
            diff_count += max(1, clock_exceeded)

        # SPEC §11-5 / §12-1: pinpoint differing date range without extra D1 reads.
        if diff_count > 0 and win_date_col is not None and not reconcile_keys:
            all_dates = set(d1_ck.per_date_digests.keys()) | set(pg_ck.per_date_digests.keys())
            diff_dates = sorted(
                d for d in all_dates if d1_ck.per_date_digests.get(d) != pg_ck.per_date_digests.get(d)
            )
            if diff_dates:
                diff_min_date = diff_dates[0]
                diff_max_date = diff_dates[-1]
    else:
        metrics["checksum_skipped_reason"] = "row_count_ge_200k"
        if diff_count > 0 and win_date_col is not None:
            rr_before_dr = d1_reader.total_rows_read
            diff_min_date, diff_max_date = _resolve_weekly_diff_date_range_large(
                spec,
                win_date_col=win_date_col,
                is_ts=win_is_ts,
                d1_reader=d1_reader,
                pg_conn=pg_conn,
                learning_schema=learning_schema,
            )
            rows_read += d1_reader.total_rows_read - rr_before_dr

    diff_direction: str | None = None
    if pg_count > d1_count:
        diff_direction = "pg_extra"
    elif pg_count < d1_count:
        diff_direction = "pg_missing"
    elif diff_count > 0:
        diff_direction = "checksum_only"
    metrics["diff_direction"] = diff_direction
    table_reconcile_key: dict[str, Any] | None = None
    if diff_min_date or diff_max_date:
        metrics["diff_min_date"] = diff_min_date
        metrics["diff_max_date"] = diff_max_date
        table_reconcile_key = {
            "diff_min_date": diff_min_date,
            "diff_max_date": diff_max_date,
        }
    metrics["rows_read"] = rows_read
    return LayerResult(
        run_id=run_id,
        run_date=run_date,
        table_name=spec.name,
        level="weekly",
        status="diff" if diff_count > 0 else "ok",
        diff_count=diff_count,
        metrics=metrics,
        reconcile_keys=reconcile_keys,
        needs_table_reconcile=(diff_count > 0 and not reconcile_keys),
        table_reconcile_key=table_reconcile_key,
        rows_read=rows_read,
    )


# ── Persistence to `pg_mirror.parity_runs_v1` & `reconcile_queue_v1` ─────────
def write_parity_run_row(
    pg_conn: Any,
    result: LayerResult,
    *,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> None:
    """Idempotently upsert one layer result into `<mirror_schema>.parity_runs_v1`.

    SPEC 12/23 Appendix #8 (CR r11 S1): Once a row for `(run_id, table_name, level)` has
    `status = 'diff'`, a subsequent upsert with a non-diff status (`ok`/`skipped`/`error`)
    MUST NOT downgrade `status`, `diff_count`, or `metrics_json`.
    """
    tbl = f"{_q(mirror_schema)}.{_q('parity_runs_v1')}"
    sql = (
        f"INSERT INTO {tbl} (run_id, run_date, table_name, level, metrics_json, diff_count, status) "
        f"VALUES (%s, %s, %s, %s, %s, %s, %s) "
        f"ON CONFLICT (run_id, table_name, level) DO UPDATE SET "
        f"run_date = EXCLUDED.run_date, "
        f"metrics_json = CASE "
        f"WHEN \"parity_runs_v1\".status = 'diff' AND EXCLUDED.status <> 'diff' THEN \"parity_runs_v1\".metrics_json "
        f"ELSE EXCLUDED.metrics_json END, "
        f"diff_count = CASE "
        f"WHEN \"parity_runs_v1\".status = 'diff' AND EXCLUDED.status <> 'diff' THEN \"parity_runs_v1\".diff_count "
        f"ELSE EXCLUDED.diff_count END, "
        f"status = CASE "
        f"WHEN \"parity_runs_v1\".status = 'diff' THEN 'diff' "
        f"ELSE EXCLUDED.status END"
    )
    with pg_conn.cursor() as cur:
        cur.execute(sql, result.to_db_tuple())
    pg_conn.commit()


def query_prior_same_day_diffs(
    pg_conn: Any,
    *,
    run_date: str,
    mode: str,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> tuple[list[str], int]:
    """Query `<mirror_schema>.parity_runs_v1` for any `status='diff'` on `run_date` (SPEC 12/23 Appendix).

    Uses the existing `(run_date, table_name)` index (`idx_sv_mirror_parity_runs_v1_date`):
      - `mode == 'daily'` inspects levels `('L0', 'L1', 'L2')`.
      - `mode == 'weekly'` inspects level `('weekly')`.
    Returns `(sorted_distinct_table_names, total_diff_count)` excluding control marker rows (`__*`).

    Manual unblock runbook note (SPEC 12/23 Appendix #9): Same-day `diff` intentionally has no
    automated unblock command and resets naturally on the next trading day. If M1-c must manually
    unblock a date with audit record, BOTH the PG `<mirror_schema>.parity_runs_v1` diff rows for
    `run_date` AND the Worker KV keys (`pg_mirror:parity:state:<mode>:<run_date>` and
    `pg_mirror:parity:v1:<mode>`) must be cleared together.
    """
    tbl = f"{_q(mirror_schema)}.{_q('parity_runs_v1')}"
    levels = ("L0", "L1", "L2") if mode == "daily" else ("weekly",)
    placeholders = ", ".join("%s" for _ in levels)
    sql = (
        f"SELECT table_name, SUM(diff_count) "
        f"FROM {tbl} "
        f"WHERE run_date = %s AND status = 'diff' AND level IN ({placeholders}) "
        f"GROUP BY table_name "
        f"ORDER BY table_name ASC"
    )
    with pg_conn.cursor() as cur:
        cur.execute(sql, (run_date, *levels))
        rows = cur.fetchall()
    tables: list[str] = []
    total_diffs = 0
    for row in rows:
        tname = row[0]
        cnt = int(row[1] or 0)
        if isinstance(tname, str) and not tname.startswith("__"):
            tables.append(tname)
            total_diffs += max(1, cnt)
    return tables, total_diffs


def enqueue_reconcile_item(
    pg_conn: Any,
    *,
    table_name: str,
    key_dict: Mapping[str, Any] | None,
    reason: str,
    enqueued_at: str,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> None:
    """Insert a diff item into `<mirror_schema>.reconcile_queue_v1` for S1-4 catch-up."""
    _safe_ident(table_name)
    tbl = f"{_q(mirror_schema)}.{_q('reconcile_queue_v1')}"
    key_json = (
        json.dumps(dict(key_dict), sort_keys=True, ensure_ascii=False, separators=(",", ":"))
        if key_dict is not None
        else None
    )
    sql = (
        f"INSERT INTO {tbl} (table_name, key_json, reason, enqueued_at, state) "
        f"VALUES (%s, %s, %s, %s, 'pending')"
    )
    with pg_conn.cursor() as cur:
        cur.execute(sql, (table_name, key_json, reason[:64], enqueued_at))
    pg_conn.commit()


# ── Main orchestrator & router entrypoint ────────────────────────────────────
def _parse_strict_int(raw: Any) -> int:
    if isinstance(raw, bool):
        raise ValueError("bool_not_int")
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str) and re.fullmatch(r"-?\d+", raw.strip()):
        return int(raw.strip())
    raise ValueError("not_int")


def run_parity(
    *,
    table_specs: Sequence[TableParitySpec],
    d1_reader: LearningD1ReaderProtocol,
    pg_conn: Any,
    mode: str = "daily",
    run_id: str | None = None,
    run_date: str | None = None,
    now_utc: datetime | None = None,
    learning_schema: str = "learning",
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
    daily_window_days: int = DEFAULT_DAILY_WINDOW_DAYS,
    sample_size: int = DEFAULT_L2_SAMPLE_SIZE,
    clock_tolerance_seconds: float = DEFAULT_CLOCK_TOLERANCE_SECONDS,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    weekly_checksum_max_rows: int = DEFAULT_WEEKLY_CHECKSUM_MAX_ROWS,
    max_rows_read_per_run: int | None = None,
    rows_read_so_far: int = 0,
    max_rows_read_total: int | None = None,
    slow_query_threshold_sec: float = DEFAULT_SLOW_QUERY_THRESHOLD_SEC,
    slow_query_cooldown_sec: float = DEFAULT_SLOW_QUERY_COOLDOWN_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
    write_results: bool = True,
    enqueue_reconcile: bool = True,
    enforce_maintenance_window: bool | None = None,
    cursor: str | None = None,
    max_tables: int | None = None,
    time_budget_sec: float | None = None,
    clock_fn: Callable[[], float] = time.monotonic,
    expected_tables: AbstractSet[str] | None = None,
    expected_empty_reasons: Mapping[str, str] | None = None,
    read_holiday_kv: Callable[[str], str | None] | None = None,
    second_prev_trading_day: str | None = None,
) -> ParityRunReport:
    """Run daily (L0/L1/L2) or weekly (COUNT + <200k checksum) parity serially across tables.

    Supports deterministic segmented continuation via `cursor` (exclusive table name),
    `max_tables`, `time_budget_sec`, and cumulative `rows_read_so_far` / `max_rows_read_total`
    (SPEC §11-2 / §12-2) so Worker triggers stay safely under Cloud Scheduler 300s deadline while
    enforcing the cross-segment rows_read cap (`budget_exhausted`).

    CR r4 F3 & SPEC §14-5 (F4):
      - `expected_tables` / empty `table_specs` / `tables_checked == 0` fail closed (`status='error'`,
        `acceptance=False`) — zero tables checked NEVER reports `status='ok'`.
      - Queries `<mirror_schema>.parity_runs_v1` (`__reload_pending__`/`__kill_switch__`) and
        `<mirror_schema>.reconcile_queue_v1` (`state='needs_weekend_reload'`) fail-closed; whenever
        `reload_pending` is non-null, `acceptance` is forced `False`.
    """
    t_start = clock_fn()
    norm_mode = (mode or "daily").strip().lower()
    if norm_mode not in {"daily", "weekly"}:
        raise ParityError("invalid_mode")

    try:
        eff_rows_read_so_far = _parse_strict_int(rows_read_so_far)
    except ValueError:
        raise ParityError("invalid_rows_read_so_far") from None
    if eff_rows_read_so_far < 0:
        raise ParityError("invalid_rows_read_so_far")

    eff_max_total: int | None = None
    if max_rows_read_total is not None:
        try:
            eff_max_total = _parse_strict_int(max_rows_read_total)
        except ValueError:
            raise ParityError("invalid_max_rows_read_total") from None
        if eff_max_total <= 0:
            raise ParityError("invalid_max_rows_read_total")

    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)

    eff_run_date = (run_date or now.date().isoformat()).strip()
    if not _DATE_RE.fullmatch(eff_run_date):
        raise ParityError("invalid_run_date")
    eff_run_id = (run_id or f"parity-{norm_mode}-{eff_run_date}-{uuid.uuid4().hex[:12]}").strip()

    # CR r2 S1: weekly mode defaults to enforcing Saturday 11:00-13:00 TW maintenance guard.
    eff_enforce_mw = (norm_mode == "weekly") if enforce_maintenance_window is None else bool(enforce_maintenance_window)

    ordered_specs = sorted(table_specs, key=lambda s: s.name)
    report = ParityRunReport(
        run_id=eff_run_id,
        run_date=eff_run_date,
        mode=norm_mode,
        tables_total=len(ordered_specs),
        acceptance=False,
    )

    if norm_mode == "weekly" and eff_enforce_mw and is_saturday_maintenance_window(now):
        report.status = "stopped"
        report.error_class = "saturday_maintenance_window"
        report.acceptance = False
        report.elapsed_sec = max(0.0, clock_fn() - t_start)
        logger.warning(
            "[pg_mirror.parity] weekly_deferred_maintenance run_id=%s run_date=%s",
            eff_run_id,
            eff_run_date,
        )
        return report

    # CR r8 F1 (SPEC §4.3 Appendix 12/23): Resolve 2nd previous TW trading day via official
    # holiday KV BEFORE any D1 read / PG write. Fail-closed (`acceptance=False`) if KV is
    # unreadable — NEVER fall back to weekday-only estimation!
    eff_second_prev_trading_day: str | None = second_prev_trading_day
    if norm_mode == "daily" and eff_second_prev_trading_day is None:
        try:
            eff_second_prev_trading_day = compute_second_previous_trading_day(
                eff_run_date,
                read_holiday=read_holiday_kv,
            )
        except HolidayKvUnavailableError:
            report.status = "error"
            report.error_class = "holiday_kv_unavailable"
            report.complete = False
            report.acceptance = False
            report.elapsed_sec = max(0.0, clock_fn() - t_start)
            logger.error(
                "[pg_mirror.parity] holiday_kv_unavailable_abort run_id=%s run_date=%s",
                eff_run_id,
                eff_run_date,
            )
            return report

    # CR r4 F4 (SPEC §14-5): Fail-closed reload_pending check (shared helper matching #751).
    report.reload_pending = query_reload_pending_state(pg_conn, mirror_schema=mirror_schema)

    # CR r4 F3: Validate S1-0 expected tables & reject empty discovery (0 tables MUST NEVER be `ok`).
    if expected_tables is not None:
        actual_names = {s.name for s in ordered_specs}
        missing = sorted(t for t in expected_tables if t not in actual_names)
        if missing:
            report.missing_tables = missing
            report.error_class = "missing_tables"
            logger.error(
                "[pg_mirror.parity] expected_tables_missing run_id=%s mode=%s missing_count=%d",
                eff_run_id,
                norm_mode,
                len(missing),
            )

    if len(ordered_specs) == 0:
        report.status = "error"
        report.error_class = report.error_class or "missing_tables"
        report.acceptance = False
        report.elapsed_sec = max(0.0, clock_fn() - t_start)
        logger.error(
            "[pg_mirror.parity] zero_tables_discovered run_id=%s mode=%s error_class=%s",
            eff_run_id,
            norm_mode,
            report.error_class,
        )
        return report

    cursor_clean: str | None = None
    if cursor is not None:
        raw_cur = str(cursor).strip()
        if raw_cur:
            _safe_ident(raw_cur)
            cursor_clean = raw_cur
            active_specs = [s for s in ordered_specs if s.name > cursor_clean]
        else:
            active_specs = ordered_specs
    else:
        active_specs = ordered_specs

    if eff_max_total is not None:
        total_cap = eff_max_total
    elif max_rows_read_per_run is not None:
        total_cap = int(max_rows_read_per_run)
    else:
        total_cap = DEFAULT_WEEKLY_MAX_ROWS_READ_PER_RUN if norm_mode == "weekly" else DEFAULT_MAX_ROWS_READ_PER_RUN

    remaining_budget = total_cap - eff_rows_read_so_far
    if remaining_budget <= 0:
        report.status = "budget_exhausted"
        report.error_class = "budget_exhausted"
        report.exit_code = EXIT_ROWS_READ_BREAKER
        report.complete = False
        report.acceptance = False
        report.next_cursor = cursor_clean
        report.rows_read = 0
        report.elapsed_sec = max(0.0, clock_fn() - t_start)
        logger.error(
            "[pg_mirror.parity] rows_read_budget_exhausted_preflight run_id=%s mode=%s rows_read_so_far=%d cap=%d",
            eff_run_id,
            norm_mode,
            eff_rows_read_so_far,
            total_cap,
        )
        return report

    guarded_d1 = GuardedD1Reader(
        reader=d1_reader,
        max_rows_read_per_run=remaining_budget,
        slow_query_threshold_sec=slow_query_threshold_sec,
        slow_query_cooldown_sec=slow_query_cooldown_sec,
        sleep_fn=sleep_fn,
    )
    expected_empty_map: dict[str, str] = {}
    if expected_empty_reasons:
        for tname, reason in expected_empty_reasons.items():
            if isinstance(tname, str) and _IDENT_RE.fullmatch(tname) and isinstance(reason, str) and reason.strip():
                expected_empty_map[tname] = _sanitize_reason_token(reason, "expected_empty")

    enqueued_ts = format_utc_ts(now)
    weekly_directions: set[str] = set()
    processed_in_segment = 0
    last_completed_table: str | None = cursor_clean

    try:
        for idx, spec in enumerate(active_specs):
            table_had_diff = False
            table_key_reconciled = False
            table_needs_table_reconcile = False
            table_reconcile_reason = ""
            table_reconcile_key: dict[str, Any] | None = None
            table_checked = False
            table_vacuous = False
            table_skip_reason: str | None = None
            table_expected_empty_reason = expected_empty_map.get(spec.name) or spec.expected_empty_reason

            layer_results: list[LayerResult] = []
            if norm_mode == "daily":
                # CR r7 F2: Execute L1 once and reuse its `__row_count` + PK MIN/MAX for L0
                # (eliminates duplicate L0 window scan without shrinking 28d windows or raising 1M cap).
                try:
                    l0_res, l1_res = run_table_l0_and_l1(
                        spec,
                        d1_reader=guarded_d1,
                        pg_conn=pg_conn,
                        run_id=eff_run_id,
                        run_date=eff_run_date,
                        now_utc=now,
                        learning_schema=learning_schema,
                        daily_window_days=daily_window_days,
                        second_prev_trading_day=eff_second_prev_trading_day,
                        small_table_threshold=small_table_threshold,
                        clock_tolerance_seconds=clock_tolerance_seconds,
                    )
                    layer_results.extend((l0_res, l1_res))
                    # SPEC 12/23 Appendix #7 (CR r11 F1): Persist any L0/L1 diff immediately BEFORE
                    # running L2 so an L2 429 / rows_read_unavailable / timeout cannot drop the diff.
                    if write_results:
                        for early_res in (l0_res, l1_res):
                            if early_res.status == "diff":
                                write_parity_run_row(pg_conn, early_res, mirror_schema=mirror_schema)
                except (
                    ExplainGateError,
                    RowsReadCircuitBreakerError,
                    D1RateLimit429Error,
                    D1OverloadStopError,
                    RowsReadUnavailableError,
                ):
                    raise
                except CatchupError as exc:
                    if exc.error_class == "rows_read_unavailable":
                        raise RowsReadUnavailableError("rows_read_unavailable") from None
                    if hasattr(pg_conn, "rollback"):
                        try:
                            pg_conn.rollback()
                        except Exception:
                            pass
                    err_cls = exc.error_class
                    for err_lvl in ("L0", "L1"):
                        layer_results.append(
                            LayerResult(
                                run_id=eff_run_id,
                                run_date=eff_run_date,
                                table_name=spec.name,
                                level=err_lvl,
                                status="error",
                                diff_count=0,
                                metrics={"error_class": err_cls},
                                error_class=err_cls,
                            )
                        )
                    logger.error(
                        "[pg_mirror.parity] table_layer_error run_id=%s table=%s level=L1 error_class=%s",
                        eff_run_id,
                        spec.name,
                        err_cls,
                    )
                except Exception as exc:
                    if hasattr(pg_conn, "rollback"):
                        try:
                            pg_conn.rollback()
                        except Exception:
                            pass
                    err_cls = _safe_error_class(exc)
                    for err_lvl in ("L0", "L1"):
                        layer_results.append(
                            LayerResult(
                                run_id=eff_run_id,
                                run_date=eff_run_date,
                                table_name=spec.name,
                                level=err_lvl,
                                status="error",
                                diff_count=0,
                                metrics={"error_class": err_cls},
                                error_class=err_cls,
                            )
                        )
                    logger.error(
                        "[pg_mirror.parity] table_layer_error run_id=%s table=%s level=L1 error_class=%s",
                        eff_run_id,
                        spec.name,
                        err_cls,
                    )

                # CR r7 F1: Data-proven vacuous empty classification (no hand-written allowlist).
                # 10 late-maturing 28d tables are NEVER exempted; all other vacuous tables probe
                # indexed whole-table MAX(<window_col>) on both D1 and PG (~1 row read, 0 SCAN).
                if (
                    len(layer_results) == 2
                    and layer_results[1].status == "vacuous"
                    and table_expected_empty_reason is None
                ):
                    table_expected_empty_reason = _probe_data_proven_vacuous_reason(
                        spec,
                        d1_reader=guarded_d1,
                        pg_conn=pg_conn,
                        run_date=eff_run_date,
                        now_utc=now,
                        daily_window_days=daily_window_days,
                        second_prev_trading_day=eff_second_prev_trading_day,
                        small_table_threshold=small_table_threshold,
                        learning_schema=learning_schema,
                        clock_tolerance_seconds=clock_tolerance_seconds,
                    )
                    # SPEC 12/23 Appendix #6 (CR r11 S4): Record unexpected vacuous BEFORE L2 so even a
                    # same-table L2 429 or rows_read_unavailable (503) carries `unexpected_vacuous_tables`.
                    if table_expected_empty_reason is None and spec.name not in report.unexpected_vacuous_tables:
                        report.unexpected_vacuous_tables.append(spec.name)

                # Execute L2
                try:
                    l2_res = run_table_l2(
                        spec,
                        d1_reader=guarded_d1,
                        pg_conn=pg_conn,
                        run_id=eff_run_id,
                        run_date=eff_run_date,
                        now_utc=now,
                        learning_schema=learning_schema,
                        daily_window_days=daily_window_days,
                        second_prev_trading_day=eff_second_prev_trading_day,
                        small_table_threshold=small_table_threshold,
                        sample_size=sample_size,
                        clock_tolerance_seconds=clock_tolerance_seconds,
                    )
                    layer_results.append(l2_res)
                except (
                    ExplainGateError,
                    RowsReadCircuitBreakerError,
                    D1RateLimit429Error,
                    D1OverloadStopError,
                    RowsReadUnavailableError,
                ):
                    raise
                except CatchupError as exc:
                    if exc.error_class == "rows_read_unavailable":
                        raise RowsReadUnavailableError("rows_read_unavailable") from None
                    if hasattr(pg_conn, "rollback"):
                        try:
                            pg_conn.rollback()
                        except Exception:
                            pass
                    err_cls = exc.error_class
                    layer_results.append(
                        LayerResult(
                            run_id=eff_run_id,
                            run_date=eff_run_date,
                            table_name=spec.name,
                            level="L2",
                            status="error",
                            diff_count=0,
                            metrics={"error_class": err_cls},
                            error_class=err_cls,
                        )
                    )
                    logger.error(
                        "[pg_mirror.parity] table_layer_error run_id=%s table=%s level=L2 error_class=%s",
                        eff_run_id,
                        spec.name,
                        err_cls,
                    )
                except Exception as exc:
                    if hasattr(pg_conn, "rollback"):
                        try:
                            pg_conn.rollback()
                        except Exception:
                            pass
                    err_cls = _safe_error_class(exc)
                    layer_results.append(
                        LayerResult(
                            run_id=eff_run_id,
                            run_date=eff_run_date,
                            table_name=spec.name,
                            level="L2",
                            status="error",
                            diff_count=0,
                            metrics={"error_class": err_cls},
                            error_class=err_cls,
                        )
                    )
                    logger.error(
                        "[pg_mirror.parity] table_layer_error run_id=%s table=%s level=L2 error_class=%s",
                        eff_run_id,
                        spec.name,
                        err_cls,
                    )
            else:
                try:
                    w_res = run_table_weekly(
                        spec,
                        d1_reader=guarded_d1,
                        pg_conn=pg_conn,
                        run_id=eff_run_id,
                        run_date=eff_run_date,
                        learning_schema=learning_schema,
                        weekly_checksum_max_rows=weekly_checksum_max_rows,
                        clock_tolerance_seconds=clock_tolerance_seconds,
                        write_results=write_results,
                        mirror_schema=mirror_schema,
                    )
                    layer_results.append(w_res)
                except (
                    ExplainGateError,
                    RowsReadCircuitBreakerError,
                    D1RateLimit429Error,
                    D1OverloadStopError,
                    RowsReadUnavailableError,
                ):
                    raise
                except CatchupError as exc:
                    if exc.error_class == "rows_read_unavailable":
                        raise RowsReadUnavailableError("rows_read_unavailable") from None
                    if hasattr(pg_conn, "rollback"):
                        try:
                            pg_conn.rollback()
                        except Exception:
                            pass
                    err_cls = exc.error_class
                    layer_results.append(
                        LayerResult(
                            run_id=eff_run_id,
                            run_date=eff_run_date,
                            table_name=spec.name,
                            level="weekly",
                            status="error",
                            diff_count=0,
                            metrics={"error_class": err_cls},
                            error_class=err_cls,
                        )
                    )
                    logger.error(
                        "[pg_mirror.parity] table_layer_error run_id=%s table=%s level=weekly error_class=%s",
                        eff_run_id,
                        spec.name,
                        err_cls,
                    )
                except Exception as exc:
                    if hasattr(pg_conn, "rollback"):
                        try:
                            pg_conn.rollback()
                        except Exception:
                            pass
                    err_cls = _safe_error_class(exc)
                    layer_results.append(
                        LayerResult(
                            run_id=eff_run_id,
                            run_date=eff_run_date,
                            table_name=spec.name,
                            level="weekly",
                            status="error",
                            diff_count=0,
                            metrics={"error_class": err_cls},
                            error_class=err_cls,
                        )
                    )
                    logger.error(
                        "[pg_mirror.parity] table_layer_error run_id=%s table=%s level=weekly error_class=%s",
                        eff_run_id,
                        spec.name,
                        err_cls,
                    )

            for lres in layer_results:

                if lres.status == "vacuous":
                    lres.metrics["vacuous"] = True
                    lres.metrics["vacuous_reason"] = (
                        table_expected_empty_reason or "window_empty_both_sides"
                    )

                report.results.append(lres)
                if write_results:
                    write_parity_run_row(pg_conn, lres, mirror_schema=mirror_schema)

                if lres.status in {"ok", "diff"}:
                    table_checked = True
                elif lres.status == "vacuous":
                    table_vacuous = True
                if lres.status == "diff":
                    table_had_diff = True
                    report.diff_count += lres.diff_count
                    w_dir = lres.metrics.get("diff_direction")
                    if isinstance(w_dir, str) and w_dir:
                        weekly_directions.add(w_dir)
                    if enqueue_reconcile and lres.reconcile_keys:
                        for item in lres.reconcile_keys:
                            enqueue_reconcile_item(
                                pg_conn,
                                table_name=spec.name,
                                key_dict=item["pk"],
                                reason=str(item.get("reason") or f"parity_{lres.level}_diff"),
                                enqueued_at=enqueued_ts,
                                mirror_schema=mirror_schema,
                            )
                            report.reconcile_enqueued += 1
                            # Only suppress table-level date-range reconcile when L2 checked 100% of
                            # window rows (exhaustive) or for non-L2 layers (e.g. weekly clock diffs).
                            if lres.level != "L2" or bool(lres.metrics.get("l2_exhaustive", True)):
                                table_key_reconciled = True
                    elif lres.needs_table_reconcile:
                        table_needs_table_reconcile = True
                        if lres.table_reconcile_key is not None:
                            table_reconcile_key = dict(lres.table_reconcile_key)
                        if lres.level == "weekly" and w_dir in {"pg_extra", "pg_missing"}:
                            table_reconcile_reason = f"parity_weekly_{w_dir}"
                        else:
                            table_reconcile_reason = table_reconcile_reason or f"parity_{lres.level}_diff"
                elif lres.status == "error":
                    if report.error_class is None:
                        report.error_class = lres.error_class or "parity_layer_error"
                    if table_skip_reason is None:
                        table_skip_reason = "layer_error"
                elif lres.status == "skipped" and table_skip_reason is None:
                    raw_reason = lres.metrics.get("reason")
                    table_skip_reason = (
                        str(raw_reason).strip().lower()[:64]
                        if isinstance(raw_reason, str) and re.fullmatch(r"[a-z0-9_]{1,64}", raw_reason.strip().lower())
                        else "skipped"
                    )

                logger.info(
                    "[pg_mirror.parity] layer_complete run_id=%s table=%s level=%s status=%s diff_count=%d rows_read=%d",
                    eff_run_id,
                    spec.name,
                    lres.level,
                    lres.status,
                    lres.diff_count,
                    lres.rows_read,
                )

            if table_checked:
                report.tables_checked += 1
            elif table_vacuous and table_skip_reason is None:
                report.tables_vacuous += 1
                report.vacuous_tables.append(spec.name)
                if table_expected_empty_reason:
                    reason_key = _sanitize_reason_token(table_expected_empty_reason, "expected_empty")
                    report.expected_empty_tables.append(spec.name)
                else:
                    reason_key = "window_empty_both_sides"
                    if spec.name not in report.unexpected_vacuous_tables:
                        report.unexpected_vacuous_tables.append(spec.name)
                report.vacuous_reason_counts[reason_key] = report.vacuous_reason_counts.get(reason_key, 0) + 1
            else:
                report.tables_skipped += 1
                report.skipped_tables.append(spec.name)
                reason_key = table_skip_reason or "skipped"
                report.skipped_reason_counts[reason_key] = report.skipped_reason_counts.get(reason_key, 0) + 1

            if table_had_diff:
                report.tables_with_diff += 1
                report.diff_tables.append(spec.name)
                if enqueue_reconcile and table_needs_table_reconcile and not table_key_reconciled:
                    enqueue_reconcile_item(
                        pg_conn,
                        table_name=spec.name,
                        key_dict=table_reconcile_key,
                        reason=table_reconcile_reason or f"parity_{norm_mode}_diff",
                        enqueued_at=enqueued_ts,
                        mirror_schema=mirror_schema,
                    )
                    report.reconcile_enqueued += 1

            processed_in_segment += 1
            last_completed_table = spec.name
            has_more = (idx + 1) < len(active_specs)
            if has_more:
                hit_count_cap = max_tables is not None and processed_in_segment >= int(max_tables)
                hit_time_cap = time_budget_sec is not None and (clock_fn() - t_start) >= float(time_budget_sec)
                if hit_count_cap or hit_time_cap:
                    report.complete = False
                    report.next_cursor = spec.name
                    logger.info(
                        "[pg_mirror.parity] segment_paused run_id=%s mode=%s processed=%d next_cursor=%s elapsed_s=%.2f",
                        eff_run_id,
                        norm_mode,
                        processed_in_segment,
                        spec.name,
                        clock_fn() - t_start,
                    )
                    break

    except RowsReadUnavailableError as exc:
        # SPEC Appendix 12/23 (CR r9 F1): Return original input cursor (`cursor_clean`), NEVER a
        # mid-segment cursor, so Worker retries the whole segment cleanly without reusing partial data.
        report.status = "error"
        report.error_class = exc.error_class
        report.exit_code = exc.exit_code
        report.complete = False
        report.acceptance = False
        report.next_cursor = cursor_clean
        report.rows_read = guarded_d1.total_rows_read
        report.explain_plans_verified = guarded_d1.explain_checks
        report.explain_cache_hits = guarded_d1.explain_cache_hits
        report.elapsed_sec = max(0.0, clock_fn() - t_start)
        logger.error(
            "[pg_mirror.parity] rows_read_unavailable_stop run_id=%s mode=%s error_class=%s exit_code=%d",
            eff_run_id,
            norm_mode,
            exc.error_class,
            exc.exit_code,
        )
        return report
    except RowsReadCircuitBreakerError as exc:
        if exc.breaker_scope == "run_cap":
            report.status = "budget_exhausted"
            report.error_class = "budget_exhausted"
        else:
            report.status = "stopped"
            report.error_class = "rows_read_2x_estimate_exceeded"
        report.exit_code = EXIT_ROWS_READ_BREAKER
        report.complete = False
        report.acceptance = False
        report.next_cursor = last_completed_table
        report.rows_read = guarded_d1.total_rows_read
        report.explain_plans_verified = guarded_d1.explain_checks
        report.explain_cache_hits = guarded_d1.explain_cache_hits
        report.elapsed_sec = max(0.0, clock_fn() - t_start)
        logger.error(
            "[pg_mirror.parity] rows_read_breaker_stop run_id=%s mode=%s status=%s error_class=%s rows_read=%d rows_read_so_far=%d cap=%d",
            eff_run_id,
            norm_mode,
            report.status,
            report.error_class,
            report.rows_read,
            eff_rows_read_so_far,
            total_cap,
        )
        return report
    except D1RateLimit429Error as exc:
        # CR r5 F2 (SPEC §15-7): Cloudflare API HTTP 429 is resumable after 5m backoff (NOT terminal overload stop).
        report.status = "rate_limited"
        report.error_class = exc.error_class
        report.retry_after_sec = exc.retry_after_seconds
        report.exit_code = exc.exit_code
        report.complete = False
        report.acceptance = False
        report.next_cursor = last_completed_table
        report.rows_read = guarded_d1.total_rows_read
        report.explain_plans_verified = guarded_d1.explain_checks
        report.explain_cache_hits = guarded_d1.explain_cache_hits
        report.elapsed_sec = max(0.0, clock_fn() - t_start)
        logger.warning(
            "[pg_mirror.parity] d1_http_429_rate_limited run_id=%s mode=%s next_cursor=%s retry_after_sec=%d tables_checked=%d rows_read=%d",
            eff_run_id,
            norm_mode,
            report.next_cursor or "start",
            report.retry_after_sec,
            report.tables_checked,
            report.rows_read,
        )
        return report
    except (ExplainGateError, D1OverloadStopError) as exc:
        report.status = "stopped"
        report.error_class = exc.error_class
        report.exit_code = exc.exit_code
        report.complete = False
        report.acceptance = False
        report.next_cursor = last_completed_table
        report.rows_read = guarded_d1.total_rows_read
        report.explain_plans_verified = guarded_d1.explain_checks
        report.explain_cache_hits = guarded_d1.explain_cache_hits
        report.elapsed_sec = max(0.0, clock_fn() - t_start)
        logger.error(
            "[pg_mirror.parity] hard_gate_stop run_id=%s mode=%s error_class=%s exit_code=%d rows_read=%d",
            eff_run_id,
            norm_mode,
            exc.error_class,
            exc.exit_code,
            report.rows_read,
        )
        return report

    report.rows_read = guarded_d1.total_rows_read
    report.explain_plans_verified = guarded_d1.explain_checks
    report.explain_cache_hits = guarded_d1.explain_cache_hits
    report.elapsed_sec = max(0.0, clock_fn() - t_start)
    if len(weekly_directions) == 1:
        report.weekly_diff_direction = next(iter(weekly_directions))
    elif len(weekly_directions) > 1:
        report.weekly_diff_direction = "mixed"

    # SPEC 12/23 Appendix (CR r10 F1): Once ANY table records `status='diff'` on `run_date`
    # in `<mirror_schema>.parity_runs_v1` (daily: L0/L1/L2; weekly: weekly), the day is terminal
    # `diff` (`acceptance=False`) even after reconciliation + rerun (including after 503/timeout/layer_error).
    if report.complete and report.error_class is None:
        try:
            prior_diff_tables, prior_diff_count = query_prior_same_day_diffs(
                pg_conn,
                run_date=eff_run_date,
                mode=norm_mode,
                mirror_schema=mirror_schema,
            )
        except Exception as exc:
            if hasattr(pg_conn, "rollback"):
                try:
                    pg_conn.rollback()
                except Exception:
                    pass
            report.error_class = "parity_ledger_read_failed"
            report.complete = False
            report.next_cursor = cursor_clean
            report.acceptance = False
            logger.error(
                "[pg_mirror.parity] prior_diff_ledger_read_failed run_id=%s run_date=%s mode=%s error_class=%s",
                eff_run_id,
                eff_run_date,
                norm_mode,
                _safe_error_class(exc),
            )
        else:
            if prior_diff_tables:
                merged_diff = sorted(set(report.diff_tables).union(prior_diff_tables))
                report.diff_tables = merged_diff
                report.tables_with_diff = max(report.tables_with_diff, len(merged_diff))
                report.diff_count = max(report.diff_count, prior_diff_count, len(merged_diff))
                logger.warning(
                    "[pg_mirror.parity] prior_same_day_diff_enforced run_id=%s run_date=%s mode=%s prior_diff_tables=%d prior_diff_count=%d",
                    eff_run_id,
                    eff_run_date,
                    norm_mode,
                    len(prior_diff_tables),
                    prior_diff_count,
                )

    if report.error_class is not None:
        report.status = "error"
    elif not report.complete:
        report.status = "partial"
    elif report.tables_total == 0 or report.missing_tables:
        # CR r4 F3: Missing expected tables or empty discovery MUST fail closed.
        report.status = "error"
        report.error_class = "missing_tables"
    elif report.diff_count > 0:
        report.status = "diff"
        report.error_class = "parity_diff_detected"
        logger.warning(
            "[pg_mirror.parity] parity_diff_alert run_id=%s mode=%s tables_checked=%d tables_with_diff=%d diff_count=%d reconcile_enqueued=%d",
            eff_run_id,
            norm_mode,
            report.tables_checked,
            report.tables_with_diff,
            report.diff_count,
            report.reconcile_enqueued,
        )
    elif report.tables_checked == 0 and report.tables_vacuous > 0:
        # CR r6 F1: All inspected tables had 0 rows on both sides — `vacuous`, NEVER `ok`!
        report.status = "vacuous"
        report.error_class = "vacuous_window"
    elif report.tables_checked == 0 and (cursor_clean is None or len(active_specs) > 0):
        # CR r4 F3: Zero tables checked MUST NEVER report `status='ok'`.
        report.status = "error"
        report.error_class = "zero_tables_checked"
    elif report.unexpected_vacuous_tables:
        # CR r6 F1: Any table unexpectedly empty in its daily window MUST NOT count as `ok` or passing day.
        report.status = "vacuous"
        report.error_class = "vacuous_window"
    else:
        report.status = "ok"

    # CR r4 F3 & F4 (SPEC §14-5) & CR r6 F1: acceptance is strictly fail-closed.
    report.acceptance = bool(
        report.status == "ok"
        and report.complete
        and report.diff_count == 0
        and report.tables_checked > 0
        and not report.unexpected_vacuous_tables
        and not report.missing_tables
        and report.reload_pending is None
        and report.error_class is None
    )

    logger.info(
        "[pg_mirror.parity] run_complete run_id=%s mode=%s status=%s complete=%s acceptance=%s reload_pending=%s tables_checked=%d tables_vacuous=%d unexpected_vacuous=%d tables_skipped=%d missing_tables=%d diff_count=%d rows_read=%d explain_verified=%d elapsed_s=%.2f",
        eff_run_id,
        norm_mode,
        report.status,
        report.complete,
        report.acceptance,
        report.reload_pending is not None,
        report.tables_checked,
        report.tables_vacuous,
        len(report.unexpected_vacuous_tables),
        report.tables_skipped,
        len(report.missing_tables),
        report.diff_count,
        report.rows_read,
        report.explain_plans_verified,
        report.elapsed_sec,
    )
    return report


def run(
    payload: Mapping[str, Any] | None = None,
    *,
    d1_reader: LearningD1ReaderProtocol | None = None,
    pg_conn: Any = None,
    table_specs: Sequence[TableParitySpec] | None = None,
    overrides_path: str | Path | None = None,
    small_tables_allowlist_path: str | Path | None = None,
    inventory_path: str | Path | None = None,
    read_routing_kv: Callable[[str], Any] | None = None,
    read_holiday_kv: Callable[[str], str | None] | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Router entrypoint called by `routers/pg_mirror_ops.py` `/internal/pg-mirror/learning/parity`."""
    body = dict(payload or {})
    mode = str(body.get("mode") or "daily").strip().lower()
    if mode not in {"daily", "weekly"}:
        return {"status": "failed", "error_class": "invalid_mode", "acceptance": False, "reload_pending": None}

    run_date_raw = body.get("run_date")
    if run_date_raw is not None:
        run_date = str(run_date_raw).strip()
        if not _DATE_RE.fullmatch(run_date):
            return {"status": "failed", "error_class": "invalid_run_date", "acceptance": False, "reload_pending": None}
    else:
        run_date = None

    run_id_raw = body.get("trigger_id") or body.get("run_id")
    run_id = str(run_id_raw).strip()[:128] if run_id_raw else None
    tables_filter = body.get("tables")
    if tables_filter is not None and not isinstance(tables_filter, list):
        return {"status": "failed", "error_class": "invalid_tables_filter", "acceptance": False, "reload_pending": None}

    cursor_raw = body.get("cursor")
    cursor: str | None = None
    if cursor_raw is not None and str(cursor_raw).strip():
        cursor = str(cursor_raw).strip()
        if not _IDENT_RE.fullmatch(cursor):
            return {"status": "failed", "error_class": "invalid_cursor", "acceptance": False, "reload_pending": None}

    max_tables: int | None = None
    if body.get("max_tables") is not None:
        try:
            max_tables = _parse_strict_int(body["max_tables"])
            if max_tables <= 0:
                return {"status": "failed", "error_class": "invalid_max_tables", "acceptance": False, "reload_pending": None}
        except ValueError:
            return {"status": "failed", "error_class": "invalid_max_tables", "acceptance": False, "reload_pending": None}

    time_budget_sec: float | None = None
    if body.get("time_budget_sec") is not None:
        try:
            if isinstance(body["time_budget_sec"], bool):
                return {"status": "failed", "error_class": "invalid_time_budget_sec", "acceptance": False, "reload_pending": None}
            time_budget_sec = float(body["time_budget_sec"])
            if not math.isfinite(time_budget_sec) or time_budget_sec <= 0:
                return {"status": "failed", "error_class": "invalid_time_budget_sec", "acceptance": False, "reload_pending": None}
        except (TypeError, ValueError):
            return {"status": "failed", "error_class": "invalid_time_budget_sec", "acceptance": False, "reload_pending": None}

    rows_read_so_far = 0
    if body.get("rows_read_so_far") is not None:
        try:
            rows_read_so_far = _parse_strict_int(body["rows_read_so_far"])
            if rows_read_so_far < 0:
                return {"status": "failed", "error_class": "invalid_rows_read_so_far", "acceptance": False, "reload_pending": None}
        except ValueError:
            return {"status": "failed", "error_class": "invalid_rows_read_so_far", "acceptance": False, "reload_pending": None}

    max_rows_read_total: int | None = None
    if body.get("max_rows_read_total") is not None:
        try:
            max_rows_read_total = _parse_strict_int(body["max_rows_read_total"])
            if max_rows_read_total <= 0:
                return {"status": "failed", "error_class": "invalid_max_rows_read_total", "acceptance": False, "reload_pending": None}
        except ValueError:
            return {"status": "failed", "error_class": "invalid_max_rows_read_total", "acceptance": False, "reload_pending": None}

    # SPEC §14-7: Read `db:routing:v1:learning` BEFORE opening PG or reading D1!
    # Fail-closed: `d1_only` / absent -> `skipped_routing_off` (0 D1 reads, 0 PG writes, acceptance=False);
    # KV read failure -> `routing_kv_read_failed` (acceptance=False).
    check_routing = (d1_reader is None and pg_conn is None) or (read_routing_kv is not None)
    if check_routing:
        try:
            routing_mode = pg_catchup._read_learning_routing_mode(read_routing_kv)
        except Exception:
            logger.error("[pg_mirror.parity] routing_kv_read_failed mode=%s", mode)
            return {
                "status": "error",
                "error_class": "routing_kv_read_failed",
                "acceptance": False,
                "reload_pending": None,
                "tables_checked": 0,
                "diff_count": 0,
                "rows_read": 0,
            }
        if routing_mode != pg_catchup.DUAL_WRITE_MODE:
            logger.info(
                "[pg_mirror.parity] skipped_routing_off mode=%s routing_mode=%s",
                mode,
                routing_mode,
            )
            return {
                "status": "skipped_routing_off",
                "error_class": None,
                "acceptance": False,
                "reload_pending": None,
                "tables_checked": 0,
                "diff_count": 0,
                "rows_read": 0,
            }

    # Fail-closed F2 / §11-4 & F3 check before opening DB connections when table_specs not injected.
    preloaded_overrides: dict[str, dict[str, Any]] | None = None
    preloaded_small: frozenset[str] | None = None
    preloaded_expected: frozenset[str] | None = None
    preloaded_expected_empty: dict[str, str] | None = None
    if table_specs is None:
        try:
            preloaded_overrides = load_keyrange_overrides(overrides_path, required=True)
            preloaded_small = load_small_tables_allowlist(small_tables_allowlist_path, required=True)
            unwritten_tables = load_unwritten_learning_tables(inventory_path, required=False)
            preloaded_expected_empty = {t: "unwritten_table" for t in unwritten_tables}
            for tname, cfg in preloaded_overrides.items():
                ov_reason = _extract_expected_empty_reason(cfg)
                if ov_reason:
                    preloaded_expected_empty[tname] = ov_reason
            if tables_filter:
                preloaded_expected = frozenset(str(t).strip() for t in tables_filter if str(t).strip())
            else:
                preloaded_expected = load_expected_learning_tables(inventory_path, required=True)
        except OverridesMissingError:
            logger.error("[pg_mirror.parity] overrides_missing_abort mode=%s", mode)
            return {
                "status": "error",
                "error_class": "overrides_missing",
                "exit_code": EXIT_OVERRIDES_MISSING,
                "acceptance": False,
                "reload_pending": None,
                "tables_checked": 0,
                "diff_count": 0,
                "rows_read": 0,
            }

    # CR r8 F1: Pre-validate official holiday KV for daily mode BEFORE opening PG connection or D1 reads.
    precomputed_second_prev_trading_day: str | None = None
    if mode == "daily":
        eff_now = now_utc or datetime.now(timezone.utc)
        if eff_now.tzinfo is None:
            eff_now = eff_now.replace(tzinfo=timezone.utc)
        else:
            eff_now = eff_now.astimezone(timezone.utc)
        eff_rd = run_date or eff_now.date().isoformat()
        try:
            precomputed_second_prev_trading_day = compute_second_previous_trading_day(
                eff_rd,
                read_holiday=read_holiday_kv,
            )
        except HolidayKvUnavailableError:
            logger.error("[pg_mirror.parity] holiday_kv_unavailable_abort mode=%s run_date=%s", mode, eff_rd)
            return {
                "status": "error",
                "error_class": "holiday_kv_unavailable",
                "acceptance": False,
                "reload_pending": None,
                "tables_checked": 0,
                "diff_count": 0,
                "rows_read": 0,
            }

    owned_pg_conn = False
    conn = pg_conn
    if conn is None:
        from pg_mirror import connect as pg_connect  # type: ignore[import-not-found]

        conn = pg_connect.connect()
        owned_pg_conn = True

    try:
        # SPEC §11-1: single-owner reader (`pg_mirror.d1_reader.RemoteLearningD1Reader`) in strict parity mode.
        reader = d1_reader if d1_reader is not None else RemoteLearningD1Reader(mode="parity")
        specs = table_specs
        if specs is None:
            specs = discover_table_specs_from_pg(
                conn,
                overrides=preloaded_overrides,
                small_tables_allowlist=preloaded_small,
                tables=[str(t) for t in tables_filter] if tables_filter else None,
            )
        enforce_mw_raw = body.get("enforce_maintenance_window")
        enforce_mw: bool | None = bool(enforce_mw_raw) if enforce_mw_raw is not None else None
        report = run_parity(
            table_specs=specs,
            d1_reader=reader,
            pg_conn=conn,
            mode=mode,
            run_id=run_id,
            run_date=run_date,
            now_utc=now_utc,
            rows_read_so_far=rows_read_so_far,
            max_rows_read_total=max_rows_read_total,
            enforce_maintenance_window=enforce_mw,
            cursor=cursor,
            max_tables=max_tables,
            time_budget_sec=time_budget_sec,
            expected_tables=preloaded_expected,
            expected_empty_reasons=preloaded_expected_empty,
            read_holiday_kv=read_holiday_kv,
            second_prev_trading_day=precomputed_second_prev_trading_day,
        )
        return report.to_dict()
    finally:
        if owned_pg_conn and conn is not None:
            try:
                conn.close()
            except Exception:
                pass
