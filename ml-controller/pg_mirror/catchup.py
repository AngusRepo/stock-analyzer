"""Cloud SQL Stage 1 (S1-4, board#788 / #581): Outbox catch-up, reconcile, and
table_dirty convergence runner.

Public production entrypoint (SA 12/21 ruling #2, CR r1 F3):
    `run(payload: Mapping[str, Any] | None = None, **deps: Any) -> dict[str, Any]`
Compatible with S1-3 `ml-controller/routers/pg_mirror_ops.py` (`run_fn(payload)`).

SPEC & CR r2 alignments:
  - F1: Default PG control-plane schema is `sv_mirror` (never `pg_mirror`).
  - F2: `sv_mirror.applied_flush_v1.applied_at` TEXT purge with rollback on failure;
    `sv_mirror.reconcile_queue_v1.state` written as `'reconciled'` or `'ignored'` (never `'done'`).
  - F3: Full production wiring (`OpsD1OutboxStore`, `pg_mirror.connect.connect`,
    `RemoteLearningD1Reader`, `pg_mirror.mac.load_hmac_keys`, `pg_mirror.apply.apply_flush`,
    and repo-backed fail-closed `load_table_catalog`).
  - F4: Fixes all 5 silent divergence paths:
      (1) table-level `reconcile_queue_v1` uses `enqueued_at` (never `now`)
      (2) KV lost markers carry conservative `created_at` (handled in `pgMirrorTriggerTasks.ts`)
      (3) `updated_at` and keyrange `full` paginate via indexed two-phase keyset loops (no 500-row cap)
      (4) keyrange `full` deletes stale PG rows missing from D1 inside the reconciled window
      (5) pending `error_class='inflight'` markers within job timeout are skipped (never consumed early)
  - F5: All poison paths (`mac_mismatch`, `payload_json_invalid`, `incomplete_parts`, retry exhaustion,
    malformed row) enqueue `poison_reconcile:<sha256[:32]>` `table_dirty`; parts write-in-progress
    within 5-minute grace window are skipped rather than falsely poisoned.
  - F6: Single-owner MAC delegation via `pg_mirror.outbox` -> S1-3 `pg_mirror.mac`; malformed rows
    are individually quarantined without aborting the batch.
  - F7: Shared zero-retry `RemoteLearningD1Reader` (`pg_mirror.d1_reader`) stops on first 7429.
  - F8: Supports all S1-0 override window modes (`date_lookback`, `timestamp_lookback`,
    `date_lookback_dual_partial_index`, `horizon_date_lookback`, `cohort_keyrange`) and isolates
    per-table EXPLAIN/PG errors (`rollback()` + `dirty_recorded`) to prevent head-of-line blocking.
  - F10: Unknown tables are quarantined (`state='quarantined_unknown_table'` / queue `'ignored'`)
    with table-name alert so they never starve the 100-row pending queue.
  - SA ruling #3: Cross-invocation replay order guard skips stale payloads whose monotonic
    `flush_seq` (or `created_at`) is older than an already-applied newer flush for the same key/table.
  - SECURITY_REVIEW S-F: logs contain strictly counts, table names, flush_id, error_class, SQLSTATE.
"""
from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

from pg_mirror.d1_reader import (
    DEFAULT_MAX_ROWS_READ_PER_RUN,
    DEFAULT_SLOW_QUERY_COOLDOWN_SEC,
    DEFAULT_SLOW_QUERY_THRESHOLD_SEC,
    EXIT_EXPLAIN_FAILED,
    EXIT_OK,
    EXIT_OVERLOAD_7429,
    EXIT_ROWS_READ_BREAKER,
    CatchupError,
    D1OverloadStopError,
    D1QueryResult,
    D1RateLimit429Error,
    ExplainGateError,
    GuardedD1Reader,
    LearningD1ReaderProtocol,
    RemoteLearningD1Reader,
    RowsReadCircuitBreakerError,
    SqliteLearningD1Reader,
    explain_plan_has_scan,
    is_overload_7429_error,
)
from pg_mirror.outbox import (
    DEFAULT_MIRROR_SCHEMA,
    OUTBOX_HEADER_RETENTION_DAYS,
    PG_APPLIED_FLUSH_RETENTION_DAYS,
    POISON_PARTS_MAX_RETENTION_DAYS,
    OpsD1OutboxStore,
    OutboxEntry,
    OutboxStore,
    enqueue_outbox_entry,
    format_utc_ts,
    normalize_hmac_keys,
    parse_utc_ts,
    purge_pg_applied_flushes,
    verify_outbox_payload_mac,
)

logger = logging.getLogger("pg_mirror.catchup")

TW_TZ = ZoneInfo("Asia/Taipei")

DEFAULT_MAX_REPLAY_ATTEMPTS = 3
DEFAULT_RETRY_BACKOFF_SECONDS = (60, 300, 900)
DEFAULT_QUEUE_MAX_ATTEMPTS = 5
DEFAULT_QUEUE_RETRY_BACKOFF_SECONDS = (60, 120, 240, 480, 960)
DEFAULT_SMALL_TABLE_ROW_THRESHOLD = 20_000
DEFAULT_SMALL_TABLE_PAGE_SIZE = 1_000
DEFAULT_UPDATED_AT_LOOKBACK_MINUTES = 10
DEFAULT_PAGE_SIZE = 1_500  # S3 (§15-7): larger pages + EXPLAIN template cache cut D1 HTTP calls ~80%
DEFAULT_PARTS_IN_PROGRESS_GRACE_SECONDS = 300  # F5: 5m grace for header-before-parts writes
DEFAULT_HORIZON_VALUES: tuple[int, ...] = (1, 3, 5, 10, 20)
POISON_RECONCILE_PREFIX = "poison_reconcile:"
REPLAY_RECONCILE_PREFIX = "replay_reconcile:"
SOLO_LARGE_RECONCILE_PREFIX = "solo_large_reconcile:"
RQ_RETRY_TRACKER_PREFIX = "rq_retry:"
POST_REPLAY_IN_WINDOW_ERROR_CLASS = "post_replay_reconcile_in_window"
CATCHUP_ADVISORY_LOCK_KEY = 5810014
RELOAD_LEASE_KV_KEY = "pg_mirror:reload_lease:v1:learning"
ROUTING_KV_KEY = "db:routing:v1:learning"
DUAL_WRITE_MODE = "dual_write_read_d1"
D1_ONLY_MODE = "d1_only"
DEFAULT_LARGE_TABLE_SOLO_MAX_ROWS_READ = 1_000_000  # SPEC §14-10
SOLO_LARGE_TRIGGER_RATIO = 0.85  # CR r5 F1: trigger solo pass when estimated window >= 85% of regular cap (e.g. 170k/200k)
MAX_PK_BATCH_QUERY_SIZE = 50  # F2: batched IN (...) lookup size (<= 50 bound params/query)
DEFAULT_LARGE_WINDOW_ESTIMATES: dict[str, int] = {}  # CR r5 F1: dynamic PG/D1 COUNT estimation replaces hardcoded list

_OFF_WINDOW_EVIDENCE_KEYWORDS: tuple[str, ...] = (
    "retention",
    "archive",
    "relabel",
    "rebuild",
    "backfill",
    "repair",
    "scrub",
    "cohort",
    "decompact",
)


def _derive_override_off_window_mutable(ov: Mapping[str, Any]) -> bool:
    """Derive off-window mutability directly from one `catchup_keyrange_overrides.json` table entry (CR r6 S7)."""
    if not ov:
        return False
    explicit = ov.get("off_window_mutable")
    if isinstance(explicit, bool):
        return explicit
    mode = str(ov.get("window_mode") or "")
    scale_tier = str(ov.get("scale_tier") or "")
    if mode == "cohort_keyrange" or scale_tier.startswith("large"):
        return True
    evidence = ov.get("where_evidence")
    ev_text = " ".join(str(x) for x in evidence) if isinstance(evidence, Sequence) and not isinstance(evidence, str) else ""
    notes = str(ov.get("unbounded_mutation_notes") or "")
    combined = f"{ev_text} {notes}".lower()
    return any(kw in combined for kw in _OFF_WINDOW_EVIDENCE_KEYWORDS)


def load_off_window_mutation_tables(
    keyrange_overrides_path: Path | None = None,
) -> frozenset[str]:
    """Derive `OFF_WINDOW_MUTATION_TABLES` dynamically from `catchup_keyrange_overrides.json` (single source, S7)."""
    if keyrange_overrides_path is not None:
        o_path: Path | None = keyrange_overrides_path
    else:
        _, _, o_path = _default_catalog_paths()
    tables: set[str] = set()
    if o_path is not None and o_path.is_file():
        try:
            ov_doc = json.loads(o_path.read_text(encoding="utf-8"))
            raw_ov = ov_doc.get("tables") or {}
            if isinstance(raw_ov, Mapping):
                for tname, entry in raw_ov.items():
                    if isinstance(entry, Mapping) and _derive_override_off_window_mutable(entry):
                        tables.add(str(tname))
        except Exception:
            pass
    return frozenset(tables)

# F4-5: Job timeout ceilings from `deploy_ml_controller.sh` + 600s safety buffer.
INFLIGHT_TIMEOUT_BUFFER_SECONDS = 600
INFLIGHT_TIMEOUT_BY_SOURCE_SECONDS: dict[str, int] = {
    "node:screener": 7200 + INFLIGHT_TIMEOUT_BUFFER_SECONDS,
    "node:s12": 21600 + INFLIGHT_TIMEOUT_BUFFER_SECONDS,
    "node:atomic": 3600 + INFLIGHT_TIMEOUT_BUFFER_SECONDS,
}
DEFAULT_INFLIGHT_TIMEOUT_SECONDS = 28800 + INFLIGHT_TIMEOUT_BUFFER_SECONDS

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_DATE_RANGE_RE = re.compile(r"diff_range=(\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}:\d{2})?)\.\.(\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}:\d{2})?)")
_HERE = Path(__file__).resolve()


class CatalogUnavailableError(CatchupError):
    exit_code = 1
    error_class = "catalog_unavailable"

    def __init__(self, reason: str) -> None:
        # G4: Always surface specific missing/invalid reason as `error_class`.
        super().__init__(reason, error_class=reason)


def _safe_ident(name: str) -> str:
    if not isinstance(name, str) or not _IDENT_RE.fullmatch(name):
        raise ValueError("pg_mirror_unsafe_identifier")
    return name


def _safe_sqlstate_class(exc: BaseException) -> str:
    sqlstate = getattr(exc, "sqlstate", None)
    if isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Z]{5}", sqlstate):
        return f"pg_{sqlstate}"
    if isinstance(exc, CatchupError):
        return exc.error_class
    return type(exc).__name__.lower()[:48] or "unknown_error"


def _poison_reconcile_flush_id(orig_flush_id: str) -> str:
    digest = hashlib.sha256(orig_flush_id.encode("utf-8")).hexdigest()[:32]
    return f"{POISON_RECONCILE_PREFIX}{digest}"


def _replay_reconcile_flush_id(orig_flush_id: str) -> str:
    digest = hashlib.sha256(orig_flush_id.encode("utf-8")).hexdigest()[:32]
    return f"{REPLAY_RECONCILE_PREFIX}{digest}"


def _solo_large_reconcile_flush_id(orig_flush_id: str, table_name: str) -> str:
    digest = hashlib.sha256(f"{orig_flush_id}:{table_name}".encode("utf-8")).hexdigest()[:32]
    return f"{SOLO_LARGE_RECONCILE_PREFIX}{digest}"


def _read_learning_routing_mode(
    read_routing_kv: Callable[[str], Any] | None = None,
) -> str:
    """Read `db:routing:v1:learning` fail-closed (SPEC §14-7).

    Returns `'dual_write_read_d1'`, `'d1_only'`, or raises on transport/JSON error.
    Absent key (`None`) maps to `'d1_only'` (routing off).
    """
    if read_routing_kv is not None:
        raw = read_routing_kv(ROUTING_KV_KEY)
    else:
        from services import kv_client  # type: ignore[import-not-found]
        raw = kv_client.get(ROUTING_KV_KEY, timeout=5.0, strict=True)
    if raw is None:
        return D1_ONLY_MODE
    if isinstance(raw, Mapping):
        doc: Any = raw
    elif isinstance(raw, str):
        stripped = raw.lstrip("\ufeff").strip()
        if not stripped:
            return D1_ONLY_MODE
        doc = json.loads(stripped)
    else:
        raise ValueError("routing_kv_invalid_type")
    if not isinstance(doc, Mapping):
        raise ValueError("routing_kv_not_object")
    mode = str(doc.get("mode") or "").strip()
    if mode == DUAL_WRITE_MODE:
        return DUAL_WRITE_MODE
    if mode == D1_ONLY_MODE or not mode:
        return D1_ONLY_MODE
    return mode


def is_tw_trading_hours(
    now_utc: datetime,
    *,
    read_holiday: Callable[[str], str | None] | None = None,
) -> bool:
    """True during TW trading hours (Mon-Fri 06:30-13:30 Asia/Taipei, excluding KV holiday:YYYY-MM-DD; SPEC §4.2 & §13-4)."""
    utc_dt = now_utc.replace(tzinfo=timezone.utc) if now_utc.tzinfo is None else now_utc.astimezone(timezone.utc)
    tw_dt = utc_dt.astimezone(TW_TZ)
    if tw_dt.weekday() >= 5:  # Sat=5, Sun=6
        return False
    minute_of_day = tw_dt.hour * 60 + tw_dt.minute
    if not ((6 * 60 + 30) <= minute_of_day < (13 * 60 + 30)):
        return False
    tw_date = tw_dt.date().isoformat()
    try:
        from services import tw_trading_calendar  # type: ignore[import-not-found]
        return bool(tw_trading_calendar.is_trading_day(tw_date, read_holiday=read_holiday))
    except Exception as exc:
        # Direct injectable fallback when `services.tw_trading_calendar` is not importable
        if read_holiday is not None:
            try:
                val = read_holiday(f"holiday:{tw_date}")
                if val is not None and not isinstance(val, str):
                    raise ValueError("tw_trading_calendar_holiday_value_invalid")
                return not bool(val)
            except Exception as inner_exc:
                logger.warning(
                    "[pg_mirror.catchup] holiday_lookup_failed_conservative_defer date=%s error_type=%s",
                    tw_date,
                    type(inner_exc).__name__,
                )
                return True
        logger.warning(
            "[pg_mirror.catchup] holiday_lookup_failed_conservative_defer date=%s error_type=%s",
            tw_date,
            type(exc).__name__,
        )
        return True


def _check_reload_lease(
    *,
    is_reload_in_progress: Callable[[], bool] | None = None,
    read_reload_lease: Callable[[str], str | None] | None = None,
) -> bool:
    """Check whether gap reload holds the reload lease (SPEC §13-5). Fail-open to False on KV transport errors."""
    if is_reload_in_progress is not None:
        try:
            return bool(is_reload_in_progress())
        except Exception:
            return False
    if read_reload_lease is not None:
        try:
            return bool(read_reload_lease(RELOAD_LEASE_KV_KEY))
        except Exception:
            return False
    try:
        from services import kv_client  # type: ignore[import-not-found]
        return bool(kv_client.get(RELOAD_LEASE_KV_KEY, strict=False))
    except Exception:
        return False


# ── Table metadata & repo-backed fail-closed catalog loader (F3, F8, Sugg #5) ─
@dataclass(frozen=True)
class TableCatchupMeta:
    table: str
    catchup_class: str  # 'append_only' | 'updated_at' | 'full'
    pk_columns: tuple[str, ...]
    all_columns: tuple[str, ...]
    rowid_column: str | None = None           # Back-compat alias when D1 == PG col name
    d1_rowid_column: str | None = None        # D1 column ('rowid' or integer PK alias)
    pg_rowid_column: str | None = None        # PG column ('legacy_rowid' or integer PK alias)
    without_rowid: bool = False
    leading_pk_is_text: bool = False
    updated_at_column: str | None = None
    updated_at_indexed: bool = True
    updated_at_index_columns: tuple[str, ...] = ()
    updated_at_index_descs: tuple[bool, ...] = ()
    updated_at_index_unique: bool = False
    estimated_rows: int = 0
    estimated_window_rows: int = 0
    keyrange_mode: str | None = None          # date_lookback | timestamp_lookback | date_lookback_dual_partial_index | horizon_date_lookback | cohort_keyrange
    keyrange_column: str | None = None
    keyrange_window_days: int | None = None
    keyrange_index_columns: tuple[str, ...] = ()
    keyrange_index_descs: tuple[bool, ...] = ()
    keyrange_index_unique: bool = False
    partial_null_column: str | None = None
    horizon_values: tuple[int, ...] = DEFAULT_HORIZON_VALUES
    off_window_mutable: bool = False
    unique_key_sets: tuple[tuple[str, ...], ...] = ()
    pk_pg_types: tuple[str, ...] = ()

    def resolved_d1_rowid_col(self) -> str:
        return self.d1_rowid_column or self.rowid_column or (self.pk_columns[0] if self.pk_columns else "_rowid_")

    def resolved_pg_rowid_col(self) -> str:
        return self.pg_rowid_column or self.rowid_column or (self.pk_columns[0] if self.pk_columns else "legacy_rowid")


def _find_first_existing(candidates: Sequence[Path]) -> Path | None:
    for p in candidates:
        if p.is_file():
            return p
    return None


def _default_catalog_paths() -> tuple[Path | None, Path | None, Path | None]:
    repo_root = _HERE.parents[2] if len(_HERE.parents) >= 3 else _HERE.parent
    app_root = _HERE.parents[1] if len(_HERE.parents) >= 2 else _HERE.parent

    class_env = (os.environ.get("PG_MIRROR_CATCHUP_CLASS_PATH") or "").strip()
    schema_env = (os.environ.get("PG_MIRROR_LEARNING_SCHEMA_PATH") or "").strip()
    overrides_env = (os.environ.get("PG_MIRROR_KEYRANGE_OVERRIDES_PATH") or "").strip()

    class_candidates = [
        *([] if not class_env else [Path(class_env)]),
        _HERE.parent / "catchup_class.json",
        app_root / "pg_mirror" / "catchup_class.json",
        repo_root / "ml-controller" / "pg_mirror" / "catchup_class.json",
    ]
    schema_candidates = [
        *([] if not schema_env else [Path(schema_env)]),
        app_root / "worker" / "domain-schemas" / "learning.sql",
        repo_root / "worker" / "domain-schemas" / "learning.sql",
        Path("/app/worker/domain-schemas/learning.sql"),
    ]
    overrides_candidates = [
        *([] if not overrides_env else [Path(overrides_env)]),
        app_root / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json",
        repo_root / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json",
        Path("/app/scripts/cloudsql/catchup_keyrange_overrides.json"),
    ]
    return (
        _find_first_existing(class_candidates),
        _find_first_existing(schema_candidates),
        _find_first_existing(overrides_candidates),
    )


def load_table_catalog(
    *,
    catchup_class_path: Path | None = None,
    learning_schema_path: Path | None = None,
    keyrange_overrides_path: Path | None = None,
    require_overrides: bool = True,
) -> dict[str, TableCatchupMeta]:
    """Assemble learning table catch-up catalog from repo/image assets (fail-closed, F3).

    Raises `CatalogUnavailableError` when required files are missing or unparseable
    so production catch-up NEVER silently runs with an empty `{}` catalog.
    """
    d_class, d_schema, d_overrides = _default_catalog_paths()
    c_path = catchup_class_path if catchup_class_path is not None else d_class
    s_path = learning_schema_path if learning_schema_path is not None else d_schema
    o_path = keyrange_overrides_path if keyrange_overrides_path is not None else d_overrides

    if c_path is None or not c_path.is_file():
        raise CatalogUnavailableError("catchup_class_json_missing")
    if s_path is None or not s_path.is_file():
        raise CatalogUnavailableError("learning_schema_sql_missing")
    if require_overrides and (o_path is None or not o_path.is_file()):
        raise CatalogUnavailableError("catchup_keyrange_overrides_missing")

    try:
        class_doc = json.loads(c_path.read_text(encoding="utf-8"))
        learning_classes = (class_doc.get("domains") or {}).get("learning", {}).get("tables") or {}
        if not isinstance(learning_classes, dict) or not learning_classes:
            raise CatalogUnavailableError("catchup_class_learning_empty")
    except CatalogUnavailableError:
        raise
    except Exception:
        raise CatalogUnavailableError("catchup_class_json_invalid") from None

    overrides_tables: dict[str, dict[str, Any]] = {}
    if o_path is not None and o_path.is_file():
        try:
            ov_doc = json.loads(o_path.read_text(encoding="utf-8"))
            raw_ov = ov_doc.get("tables") or {}
            if isinstance(raw_ov, dict):
                overrides_tables = {str(k): dict(v) for k, v in raw_ov.items() if isinstance(v, dict)}
        except Exception:
            raise CatalogUnavailableError("catchup_keyrange_overrides_invalid") from None

    # Introspect exact columns, PKs, and WITHOUT ROWID via in-memory SQLite replay of learning.sql.
    schema_conn = sqlite3.connect(":memory:")
    try:
        schema_conn.executescript(s_path.read_text(encoding="utf-8"))
        table_rows = schema_conn.execute(
            "SELECT name, sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        ).fetchall()

        catalog: dict[str, TableCatchupMeta] = {}
        for tname, create_sql in table_rows:
            if not _IDENT_RE.fullmatch(tname):
                continue
            col_info = schema_conn.execute(f'PRAGMA table_info("{tname}")').fetchall()
            if not col_info:
                continue
            all_cols = tuple(str(r[1]) for r in col_info)
            pk_rows = sorted((r for r in col_info if int(r[5] or 0) > 0), key=lambda r: int(r[5]))
            pk_cols = tuple(str(r[1]) for r in pk_rows)
            cls_entry = learning_classes.get(tname) or {}
            if "without_rowid" in cls_entry:
                without_rowid = bool(cls_entry.get("without_rowid"))
            else:
                try:
                    schema_conn.execute(f'SELECT _rowid_ FROM "{tname}" LIMIT 0')
                    without_rowid = False
                except sqlite3.OperationalError:
                    without_rowid = True

            c_class = str(cls_entry.get("catchup_class") or "full")
            rowid_alias = cls_entry.get("rowid_alias")
            if isinstance(rowid_alias, str) and _IDENT_RE.fullmatch(rowid_alias):
                d1_rowid_col: str | None = rowid_alias
                pg_rowid_col: str | None = rowid_alias
            elif not without_rowid:
                d1_rowid_col = "_rowid_"
                pg_rowid_col = "legacy_rowid"
            else:
                d1_rowid_col = pk_cols[0] if pk_cols else None
                pg_rowid_col = pk_cols[0] if pk_cols else None

            if not pk_cols and not without_rowid:
                pk_cols = ("legacy_rowid",)
            pk_type_map = {str(r[1]): str(r[2] or "").upper() for r in col_info}
            pk_pg_types = tuple(
                "BIGINT" if pk == "legacy_rowid" else _sqlite_decl_to_pg_type(pk_type_map.get(pk, ""))
                for pk in pk_cols
            )
            leading_pk_type = pk_type_map.get(pk_cols[0], "") if pk_cols else ""
            leading_pk_is_text = bool(pk_cols) and ("INT" not in leading_pk_type and "REAL" not in leading_pk_type and "NUM" not in leading_pk_type and leading_pk_type != "")

            upd_cols = ((cls_entry.get("evidence") or {}).get("updated_at_columns") or [])
            upd_col = str(upd_cols[0]) if upd_cols else ("updated_at" if "updated_at" in all_cols else None)

            ov = overrides_tables.get(tname) or {}
            kr_mode = str(ov["window_mode"]) if ov.get("window_mode") else None
            kr_col = str(ov["window_column"]) if ov.get("window_column") else None
            kr_days = int(ov["window_days"]) if ov.get("window_days") is not None else None
            scale_tier = str(ov.get("scale_tier") or "")
            est_rows = 50_000 if scale_tier.startswith("large") or kr_mode == "cohort_keyrange" else 0
            est_win_rows = int(ov.get("estimated_window_rows") or DEFAULT_LARGE_WINDOW_ESTIMATES.get(tname, 0))

            # F1(a) & F1(b): Introspect actual SQLite indexes on this table so we NEVER emit
            # unindexed updated_at SCANs or USE TEMP B-TREE keyset ORDER BYs!
            notnull_map = {str(r[1]): bool(r[3]) for r in col_info}
            table_indexes: list[dict[str, Any]] = []
            for idx_row in schema_conn.execute(f'PRAGMA index_list("{tname}")').fetchall():
                iname = str(idx_row[1])
                is_unique = bool(idx_row[2])
                is_partial = bool(idx_row[4])
                idx_sql_row = schema_conn.execute(
                    "SELECT sql FROM sqlite_master WHERE type='index' AND name=?", (iname,)
                ).fetchone()
                idx_sql_text = str(idx_sql_row[0] or "") if idx_sql_row else ""
                xinfo = schema_conn.execute(f'PRAGMA index_xinfo("{iname}")').fetchall()
                key_pairs = [(r[2], bool(r[3])) for r in xinfo if r[5] == 1]
                if not key_pairs or any(c is None for c, _ in key_pairs):
                    continue
                idx_cols_list = [str(c) for c, _ in key_pairs]
                idx_descs_list = [bool(d) for _, d in key_pairs]
                table_indexes.append({
                    "name": iname,
                    "unique": is_unique,
                    "partial": is_partial,
                    "sql": idx_sql_text,
                    "cols": idx_cols_list,
                    "descs": idx_descs_list,
                    "all_notnull": all(notnull_map.get(c, False) for c in idx_cols_list),
                })

            ua_matching = [
                idx for idx in table_indexes
                if upd_col and not idx["partial"] and idx["cols"] and idx["cols"][0] == upd_col
            ]
            ua_matching.sort(
                key=lambda i: (any(i["descs"]), not i["unique"], not i["all_notnull"], len(i["cols"]))
            )
            upd_indexed = bool(ua_matching)
            ua_idx_cols: tuple[str, ...] = tuple(ua_matching[0]["cols"]) if ua_matching else ()
            ua_idx_descs: tuple[bool, ...] = tuple(ua_matching[0]["descs"]) if ua_matching else ()
            ua_idx_unique = bool(ua_matching[0]["unique"]) if ua_matching else False

            kr_idx_cols: tuple[str, ...] = ()
            kr_idx_descs: tuple[bool, ...] = ()
            kr_idx_unique = False
            if kr_col and kr_mode != "cohort_keyrange":
                prefix_cols = ["horizon_days"] if kr_mode == "horizon_date_lookback" else []
                target_prefix = prefix_cols + [kr_col]
                matching_idxs: list[dict[str, Any]] = []
                for idx in table_indexes:
                    if kr_mode == "date_lookback_dual_partial_index":
                        if not idx["partial"] or "counterfactual_reward" not in idx["sql"]:
                            continue
                    elif idx["partial"]:
                        continue
                    if idx["cols"][: len(target_prefix)] == target_prefix:
                        matching_idxs.append(idx)
                matching_idxs.sort(
                    key=lambda i: (any(i["descs"]), not i["unique"], not i["all_notnull"], len(i["cols"]))
                )
                if matching_idxs:
                    best = matching_idxs[0]
                    kr_idx_cols = tuple(best["cols"][len(prefix_cols):])
                    kr_idx_descs = tuple(best["descs"][len(prefix_cols):])
                    kr_idx_unique = bool(best["unique"])

            unique_sets_list: list[tuple[str, ...]] = []
            if pk_cols:
                unique_sets_list.append(pk_cols)
            for idx in table_indexes:
                if idx["unique"]:
                    ucols = tuple(idx["cols"])
                    if ucols and ucols not in unique_sets_list:
                        unique_sets_list.append(ucols)

            catalog[tname] = TableCatchupMeta(
                table=tname,
                catchup_class=c_class,
                pk_columns=pk_cols,
                all_columns=all_cols,
                rowid_column=d1_rowid_col if d1_rowid_col == pg_rowid_col else None,
                d1_rowid_column=d1_rowid_col,
                pg_rowid_column=pg_rowid_col,
                without_rowid=without_rowid,
                leading_pk_is_text=leading_pk_is_text,
                updated_at_column=upd_col,
                updated_at_indexed=upd_indexed,
                updated_at_index_columns=ua_idx_cols,
                updated_at_index_descs=ua_idx_descs,
                updated_at_index_unique=ua_idx_unique,
                estimated_rows=est_rows,
                estimated_window_rows=est_win_rows,
                keyrange_mode=kr_mode,
                keyrange_column=kr_col,
                keyrange_window_days=kr_days,
                keyrange_index_columns=kr_idx_cols,
                keyrange_index_descs=kr_idx_descs,
                keyrange_index_unique=kr_idx_unique,
                partial_null_column="counterfactual_reward" if kr_mode == "date_lookback_dual_partial_index" else None,
                off_window_mutable=(
                    _derive_override_off_window_mutable(ov)
                    or (c_class == "updated_at" and upd_indexed)
                ),
                unique_key_sets=tuple(unique_sets_list),
                pk_pg_types=pk_pg_types,
            )
    except CatalogUnavailableError:
        raise
    except Exception:
        raise CatalogUnavailableError("learning_schema_sql_invalid") from None
    finally:
        schema_conn.close()

    if not catalog:
        raise CatalogUnavailableError("catalog_empty")
    return catalog


# S7: Single-source dynamic set derived from `scripts/cloudsql/catchup_keyrange_overrides.json`
# (no second hardcoded list maintained in code).
OFF_WINDOW_MUTATION_TABLES: frozenset[str] = load_off_window_mutation_tables()


def _is_off_window_mutable_table(meta: TableCatchupMeta) -> bool:
    """True when `meta` uses a bounded lookback window and may receive off-window mutations (F2, S7)."""
    if meta.off_window_mutable:
        return True
    if meta.catchup_class == "updated_at" and meta.updated_at_indexed:
        return True
    return meta.table in OFF_WINDOW_MUTATION_TABLES


# ── PG upsert / delete / queue / sequence helpers (F1, F2, F4) ───────────────
def _safe_rollback(pg_conn: Any) -> None:
    if pg_conn is None:
        return
    try:
        pg_conn.rollback()
    except Exception:
        pass


def pg_upsert_rows(
    pg_conn: Any,
    *,
    schema: str,
    table: str,
    pk_columns: Sequence[str],
    columns: Sequence[str],
    rows: Sequence[Mapping[str, Any]],
    do_nothing: bool = False,
) -> int:
    """Upsert D1 row images into PG `schema.table` (D1 is authoritative in Stage 1).

    SPEC §15-5 (CR r5 F4): Uses `ON CONFLICT (...) DO UPDATE SET ... WHERE col IS DISTINCT FROM EXCLUDED.col`
    so identical rows NEVER fire `BEFORE UPDATE` immutability triggers (`l4_opb_arm_replay_*`, `ipo_shadow_*`).
    SPEC §15-1 (CR r5 F3): `do_nothing=True` inserts ONLY missing rows for `append_only` tables.
    """
    if not rows:
        return 0
    safe_schema = _safe_ident(schema)
    safe_table = _safe_ident(table)
    safe_cols = [_safe_ident(c) for c in columns]
    safe_pks = [_safe_ident(c) for c in pk_columns]
    if not safe_pks:
        raise ValueError("pg_upsert_requires_pk_columns")

    col_list = ", ".join(f'"{c}"' for c in safe_cols)
    placeholders = ", ".join(["%s"] * len(safe_cols))
    pk_list = ", ".join(f'"{c}"' for c in safe_pks)
    non_pk_cols = [c for c in safe_cols if c not in safe_pks]
    if non_pk_cols and not do_nothing:
        update_clause = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in non_pk_cols)
        distinct_clause = " OR ".join(
            f'"sv_t"."{c}" IS DISTINCT FROM EXCLUDED."{c}"' for c in non_pk_cols
        )
        sql = (
            f'INSERT INTO "{safe_schema}"."{safe_table}" AS "sv_t" ({col_list}) '
            f"VALUES ({placeholders}) ON CONFLICT ({pk_list}) DO UPDATE SET {update_clause} "
            f"WHERE {distinct_clause}"
        )
    else:
        sql = (
            f'INSERT INTO "{safe_schema}"."{safe_table}" ({col_list}) '
            f"VALUES ({placeholders}) ON CONFLICT ({pk_list}) DO NOTHING"
        )
    count = 0
    with pg_conn.cursor() as cur:
        for row in rows:
            vals = tuple(row.get(c) for c in safe_cols)
            cur.execute(sql, vals)
            count += 1
    pg_conn.commit()
    return count


def pg_delete_by_pk(
    pg_conn: Any,
    *,
    schema: str,
    table: str,
    pk_columns: Sequence[str],
    pk_values: Mapping[str, Any],
) -> int:
    safe_schema = _safe_ident(schema)
    safe_table = _safe_ident(table)
    safe_pks = [_safe_ident(c) for c in pk_columns]
    where = " AND ".join(f'"{c}" = %s' for c in safe_pks)
    vals = tuple(pk_values[c] for c in safe_pks)
    with pg_conn.cursor() as cur:
        cur.execute(f'DELETE FROM "{safe_schema}"."{safe_table}" WHERE {where}', vals)
        deleted = int(cur.rowcount or 0)
    pg_conn.commit()
    return deleted


def pg_max_cursor(pg_conn: Any, *, schema: str, table: str, column: str) -> Any:
    """Return `MAX(column)` preserving native int/str cursor type without forcing `int()` (SPEC §15-1, F3)."""
    safe_schema = _safe_ident(schema)
    safe_table = _safe_ident(table)
    safe_col = _safe_ident(column)
    with pg_conn.cursor() as cur:
        cur.execute(f'SELECT MAX("{safe_col}") FROM "{safe_schema}"."{safe_table}"')
        row = cur.fetchone()
    return row[0] if row and row[0] is not None else None


def pg_max_rowid(pg_conn: Any, *, schema: str, table: str, rowid_column: str) -> Any:
    """Backward-compatible alias for `pg_max_cursor` (safe for both int and text cursors)."""
    val = pg_max_cursor(pg_conn, schema=schema, table=table, column=rowid_column)
    if isinstance(val, int) and not isinstance(val, bool):
        return val
    return val


def pg_count_where(
    pg_conn: Any,
    *,
    schema: str,
    table: str,
    where_sql: str = "",
    params: Sequence[Any] = (),
) -> int | None:
    """Indexed PG window row count (0 D1 rows_read) for F1 dynamic large-window estimation."""
    if pg_conn is None:
        return None
    safe_schema = _safe_ident(schema)
    safe_table = _safe_ident(table)
    sql = f'SELECT COUNT(*) FROM "{safe_schema}"."{safe_table}"'
    if where_sql:
        sql = f"{sql} WHERE {where_sql}"
    try:
        with pg_conn.cursor() as cur:
            cur.execute(sql, tuple(params))
            row = cur.fetchone()
        return int(row[0] or 0) if row else 0
    except Exception:
        _safe_rollback(pg_conn)
        return None


def pg_record_weekend_reload(
    pg_conn: Any,
    *,
    table_name: str,
    reason: str,
    enqueued_at: str,
    outbox_flush_id: str | None = None,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> bool:
    """Mirror ops outbox `needs_weekend_reload` into `sv_mirror.reconcile_queue_v1` (SPEC §15-3, F5).

    Ensures `#750` parity (`reload_pending`) and `#751` gap reload observe a single source of truth
    without separately querying ops D1 outbox.
    """
    if pg_conn is None:
        return False
    safe_schema = _safe_ident(mirror_schema)
    safe_reason = (reason or "needs_weekend_reload")[:64]
    key_json = (
        json.dumps({"outbox_flush_id": outbox_flush_id}, separators=(",", ":"), ensure_ascii=False)
        if outbox_flush_id
        else None
    )
    try:
        with pg_conn.cursor() as cur:
            if key_json is not None:
                cur.execute(
                    f'SELECT id FROM "{safe_schema}"."reconcile_queue_v1" '
                    "WHERE table_name = %s AND key_json = %s AND state = 'needs_weekend_reload' LIMIT 1",
                    (table_name, key_json),
                )
                if cur.fetchone():
                    return True
            cur.execute(
                f'INSERT INTO "{safe_schema}"."reconcile_queue_v1" '
                "(table_name, key_json, reason, enqueued_at, state) "
                "VALUES (%s, %s, %s, %s, 'needs_weekend_reload')",
                (table_name, key_json, safe_reason, enqueued_at),
            )
        pg_conn.commit()
        return True
    except Exception as exc:
        _safe_rollback(pg_conn)
        logger.error(
            "[pg_mirror.catchup] pg_record_weekend_reload_failed table=%s error_class=%s",
            table_name,
            _safe_sqlstate_class(exc),
        )
        return False


def pg_fetch_pks_where(
    pg_conn: Any,
    *,
    schema: str,
    table: str,
    pk_columns: Sequence[str],
    where_sql: str = "",
    params: Sequence[Any] = (),
) -> set[tuple[Any, ...]]:
    safe_schema = _safe_ident(schema)
    safe_table = _safe_ident(table)
    safe_pks = [_safe_ident(c) for c in pk_columns]
    cols = ", ".join(f'"{c}"' for c in safe_pks)
    sql = f'SELECT {cols} FROM "{safe_schema}"."{safe_table}"'
    if where_sql:
        sql = f"{sql} WHERE {where_sql}"
    with pg_conn.cursor() as cur:
        cur.execute(sql, tuple(params))
        return {tuple(r) for r in cur.fetchall()}


def pg_fetch_all_pks(
    pg_conn: Any,
    *,
    schema: str,
    table: str,
    pk_columns: Sequence[str],
) -> set[tuple[Any, ...]]:
    return pg_fetch_pks_where(pg_conn, schema=schema, table=table, pk_columns=pk_columns)


def pg_fetch_pending_reconcile_queue(
    pg_conn: Any,
    *,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
    limit: int = 200,
) -> list[dict[str, Any]]:
    """Fetch pending reconcile_queue_v1 items including `enqueued_at` (F1, F4-1)."""
    safe_schema = _safe_ident(mirror_schema)
    with pg_conn.cursor() as cur:
        cur.execute(
            f'SELECT id, table_name, key_json, reason, enqueued_at FROM "{safe_schema}"."reconcile_queue_v1" '
            "WHERE state = 'pending' ORDER BY id ASC LIMIT %s",
            (int(limit),),
        )
        rows = cur.fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        raw_key = r[2]
        if raw_key is None:
            key_val = None
        elif isinstance(raw_key, str):
            try:
                key_val = json.loads(raw_key)
            except ValueError:
                key_val = None
        else:
            key_val = raw_key
        out.append({
            "id": r[0],
            "table_name": str(r[1]),
            "key": key_val,
            "reason": str(r[3] or ""),
            "enqueued_at": str(r[4] or ""),
        })
    return out


def pg_mark_reconcile_queue_state(
    pg_conn: Any,
    ids: Sequence[Any],
    *,
    state: str = "reconciled",
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> int:
    """Update `sv_mirror.reconcile_queue_v1.state` using valid CHECK states (`reconciled` | `ignored` | `needs_weekend_reload`, §12-5)."""
    if state not in ("reconciled", "ignored", "needs_weekend_reload"):
        raise ValueError(f"Unsupported reconcile_queue_v1 state: {state!r}")
    if not ids:
        return 0
    safe_schema = _safe_ident(mirror_schema)
    updated = 0
    with pg_conn.cursor() as cur:
        for item_id in ids:
            cur.execute(
                f'UPDATE "{safe_schema}"."reconcile_queue_v1" SET state = %s WHERE id = %s',
                (state, item_id),
            )
            updated += int(cur.rowcount or 0)
    pg_conn.commit()
    return updated


# Backward-compatible alias that writes `'reconciled'` (never `'done'`).
def pg_mark_reconcile_queue_done(
    pg_conn: Any,
    ids: Sequence[Any],
    *,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> int:
    return pg_mark_reconcile_queue_state(pg_conn, ids, state="reconciled", mirror_schema=mirror_schema)


def _pg_try_advisory_lock(pg_conn: Any, lock_key: int) -> tuple[bool, bool]:
    """Acquire PG session advisory lock (`pg_try_advisory_lock`) to prevent overlapping catch-up runs.

    Returns `(proceed, lock_acquired)`:
      - `(True, True)` when lock acquired on PG (caller MUST unlock in `finally`)
      - `(False, False)` when another catch-up invocation holds the lock (`skipped_locked`)
      - `(True, False)` when `pg_conn` is None or a non-PG test fake without `pg_try_advisory_lock`
    """
    if pg_conn is None:
        return True, False
    try:
        with pg_conn.cursor() as cur:
            cur.execute("SELECT pg_try_advisory_lock(%s)", (int(lock_key),))
            row = cur.fetchone()
        pg_conn.commit()
        acquired = bool(row[0]) if row else False
        return acquired, acquired
    except Exception as exc:
        _safe_rollback(pg_conn)
        msg = str(exc).lower()
        if "no such function" in msg or "pg_try_advisory_lock" in msg:
            return True, False
        logger.warning("[pg_mirror.catchup] advisory_lock_error error_class=%s", _safe_sqlstate_class(exc))
        return True, False


def _pg_advisory_unlock(pg_conn: Any, lock_key: int) -> None:
    if pg_conn is None:
        return
    try:
        with pg_conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_unlock(%s)", (int(lock_key),))
        pg_conn.commit()
    except Exception:
        _safe_rollback(pg_conn)


# ── Catch-up result & helpers ─────────────────────────────────────────────────
@dataclass
class CatchupRunResult:
    status: str = "ok"
    error_class: str = "none"
    exit_code: int = EXIT_OK
    replayed: int = 0
    replayed_duplicates: int = 0
    stale_payloads_skipped: int = 0
    replay_retries_scheduled: int = 0
    parts_in_progress_skipped: int = 0
    inflight_skipped: int = 0
    poisoned: int = 0
    mac_mismatches: int = 0
    reconciled: int = 0
    reconcile_queue_processed: int = 0
    table_dirty_processed: int = 0
    quarantined_unknown_tables: int = 0
    isolated_errors: int = 0
    weekend_reload_required_tables: list[str] = field(default_factory=list)
    purged_parts: int = 0
    purged_headers: int = 0
    purged_pg_flushes: int = 0
    rows_read: int = 0
    pending_remaining: int = 0
    trading_hours_deferred: bool = False

    def to_summary_dict(self) -> dict[str, Any]:
        """Safe S-F summary dict (counts, table names, error_class only)."""
        return {
            "status": self.status,
            "error_class": self.error_class,
            "exit_code": self.exit_code,
            "replayed": self.replayed,
            "replayed_duplicates": self.replayed_duplicates,
            "stale_payloads_skipped": self.stale_payloads_skipped,
            "replay_retries_scheduled": self.replay_retries_scheduled,
            "parts_in_progress_skipped": self.parts_in_progress_skipped,
            "inflight_skipped": self.inflight_skipped,
            "poisoned": self.poisoned,
            "mac_mismatches": self.mac_mismatches,
            "reconciled": self.reconciled,
            "reconcile_queue_processed": self.reconcile_queue_processed,
            "table_dirty_processed": self.table_dirty_processed,
            "quarantined_unknown_tables": self.quarantined_unknown_tables,
            "isolated_errors": self.isolated_errors,
            "weekend_reload_required_tables": list(self.weekend_reload_required_tables),
            "purged_parts": self.purged_parts,
            "purged_headers": self.purged_headers,
            "purged_pg_flushes": self.purged_pg_flushes,
            "rows_read": self.rows_read,
            "pending_remaining": self.pending_remaining,
            "trading_hours_deferred": self.trading_hours_deferred,
        }


ApplyFn = Callable[[dict[str, Any]], Any]


def _normalize_apply_response(raw: Any) -> tuple[str, str]:
    """Accept both S1-3 `ApplyResult` objects and `Mapping` responses (F3)."""
    if isinstance(raw, Mapping):
        status = str(raw.get("status") or "failed")
        err_cls = str(raw.get("error_class") or "apply_failed")
        return status, err_cls
    to_http = getattr(raw, "to_http_response", None)
    if callable(to_http):
        d = to_http()
        if isinstance(d, Mapping):
            return str(d.get("status") or "failed"), str(d.get("error_class") or "apply_failed")
    status = getattr(raw, "status", None)
    err_cls = getattr(raw, "error_class", None)
    if isinstance(status, str):
        return status, str(err_cls or "apply_failed")
    return "failed", "apply_result_invalid"


def _backoff_ready(
    entry: OutboxEntry,
    now_utc: datetime,
    backoff_seconds: Sequence[int],
) -> bool:
    if entry.attempts <= 0 or not entry.last_attempt_at:
        return True
    last_dt = parse_utc_ts(entry.last_attempt_at)
    if last_dt is None:
        return True
    idx = min(entry.attempts - 1, len(backoff_seconds) - 1)
    wait_sec = backoff_seconds[idx] if backoff_seconds else 0
    return (now_utc.astimezone(timezone.utc) - last_dt).total_seconds() >= wait_sec


def _inflight_timeout_seconds(source: str, overrides: Mapping[str, int] | None = None) -> int:
    if overrides and source in overrides:
        return int(overrides[source])
    return INFLIGHT_TIMEOUT_BY_SOURCE_SECONDS.get(source, DEFAULT_INFLIGHT_TIMEOUT_SECONDS)


def _enqueue_poison_reconcile(
    outbox_store: OutboxStore,
    entry: OutboxEntry,
    now_str: str,
    poison_origin_map: dict[str, str],
) -> None:
    """Enqueue `table_dirty` reconcile for ANY poisoned payload so touched tables converge (F5)."""
    if not entry.tables:
        return
    reconcile_fid = _poison_reconcile_flush_id(entry.flush_id)
    poison_origin_map[reconcile_fid] = entry.flush_id
    enqueue_outbox_entry(
        outbox_store,
        flush_id=reconcile_fid,
        source="controller:catchup",
        kind="table_dirty",
        tables=entry.tables,
        entry_count=len(entry.tables),
        error_class="poison_reconcile",
        created_at=entry.created_at or now_str,
    )


_INSERT_OR_REPLACE_RE = re.compile(r"^\s*(?:REPLACE\s+INTO|INSERT\s+OR\s+REPLACE\s+INTO)\b", re.IGNORECASE)
_ON_CONFLICT_DO_UPDATE_RE = re.compile(r"\bON\s+CONFLICT\b.*?\bDO\s+UPDATE\b", re.IGNORECASE | re.DOTALL)
_INSERT_HEAD_RE = re.compile(
    r"^\s*(?:INSERT(?:\s+OR\s+(?:IGNORE|REPLACE|ABORT|FAIL|ROLLBACK))?\s+INTO|REPLACE\s+INTO)"
    r"\s+(?:[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\s*\.\s*)?[\"`\[]?[A-Za-z_][A-Za-z0-9_]*[\"`\]]?\s*",
    re.IGNORECASE,
)


def _classify_insert_overwrite_mode(sql: str) -> str:
    """Classify an INSERT/REPLACE statement as `'overwrite'` vs `'insert_no_overwrite'` (CR r6 F6).

    Operates on comment/string-masked SQL so keywords inside string literals never spoof the result.
    - `REPLACE INTO ...`, `INSERT OR REPLACE INTO ...`, or `INSERT ... ON CONFLICT ... DO UPDATE` -> `'overwrite'`
    - Pure `INSERT ... ON CONFLICT ... DO NOTHING`, `INSERT OR IGNORE`, or plain non-upserting `INSERT` -> `'insert_no_overwrite'`
    """
    from pg_mirror import apply as pg_apply  # type: ignore[import-not-found]

    masked, _ = pg_apply._tokenize_sql_for_where(sql)
    main_masked = pg_apply._advance_to_main_statement(masked)
    if not main_masked:
        return "overwrite"  # fail closed
    if _INSERT_OR_REPLACE_RE.match(main_masked):
        return "overwrite"
    if _ON_CONFLICT_DO_UPDATE_RE.search(main_masked):
        return "overwrite"
    return "insert_no_overwrite"


def _find_matching_paren(text: str, open_idx: int) -> int:
    """Return index of matching `)` for `text[open_idx] == '('`, or -1 if unmatched."""
    depth = 0
    n = len(text)
    for i in range(open_idx, n):
        ch = text[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return i
    return -1


def _split_top_level_commas(text: str, base_offset: int) -> list[tuple[int, int]]:
    """Split `text` on top-level `,` (paren depth 0), returning absolute `(start, end)` spans."""
    spans: list[tuple[int, int]] = []
    depth = 0
    cur_start = 0
    for i, ch in enumerate(text):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif ch == "," and depth == 0:
            spans.append((base_offset + cur_start, base_offset + i))
            cur_start = i + 1
    spans.append((base_offset + cur_start, base_offset + len(text)))
    return spans


def _find_depth0_char(text: str, target: str) -> int:
    """Return index of first `target` character at paren depth 0, or -1 if absent."""
    depth = 0
    for i, ch in enumerate(text):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif ch == target and depth == 0:
            return i
    return -1


def _find_depth0_clause_end(masked: str, start: int, stop_keywords: Sequence[str]) -> int:
    """Scan `masked` from `start` at paren depth 0 until `;` or any word in `stop_keywords` (CR r7 F3-1).

    Returns `-1` on unbalanced parentheses so callers fail closed.
    """
    stops = {kw.upper() for kw in stop_keywords}
    n = len(masked)
    depth = 0
    i = start
    while i < n:
        ch = masked[i]
        if ch == "(":
            depth += 1
            i += 1
            continue
        if ch == ")":
            depth -= 1
            if depth < 0:
                return -1
            i += 1
            continue
        if depth == 0:
            if ch == ";":
                return i
            if (ch.isalpha() or ch == "_") and (i == start or not (masked[i - 1].isalnum() or masked[i - 1] == "_")):
                j = i + 1
                while j < n and (masked[j].isalnum() or masked[j] == "_"):
                    j += 1
                if masked[i:j].upper() in stops:
                    return i
                i = j
                continue
        i += 1
    return n if depth == 0 else -1


def _parse_conflict_target_columns(sql: str, masked: str, open_paren_idx: int) -> tuple[frozenset[str], int] | None:
    """Parse plain column identifiers from `ON CONFLICT (<col1> [COLLATE ...] [ASC|DESC], ...)` (CR r7 F3-4)."""
    close_idx = _find_matching_paren(masked, open_paren_idx)
    if close_idx < 0:
        return None
    cols: set[str] = set()
    for ts, te in _split_top_level_commas(masked[open_paren_idx + 1 : close_idx], open_paren_idx + 1):
        item_masked = masked[ts:te].strip()
        item_raw = sql[ts:te].strip()
        if not item_raw:
            return None
        if "(" in item_masked or ")" in item_masked:
            continue
        cleaned = re.sub(
            r"\s+(?:COLLATE\s+[A-Za-z_][A-Za-z0-9_]*|ASC|DESC)\b.*$",
            "",
            item_raw,
            flags=re.IGNORECASE,
        ).strip()
        cleaned = cleaned.strip('"`[]').strip()
        if cleaned and _IDENT_RE.fullmatch(cleaned):
            cols.add(cleaned.lower())
    return frozenset(cols), close_idx


def _update_set_touches_or_unprovable(sql: str, date_col: str) -> bool:
    """Return True (unsafe / fail-closed) if an `UPDATE`'s `SET` clause modifies `date_col`
    or uses unprovable constructs (subquery, parenthesized tuple LHS, unparseable SET; CR r7 F3-1/F3-2/F3-6).
    """
    from pg_mirror import apply as pg_apply  # type: ignore[import-not-found]

    masked, _ = pg_apply._tokenize_sql_for_where(sql)
    main_stmt = pg_apply._advance_to_main_statement(sql)
    if not main_stmt:
        return True
    offset = len(sql) - len(main_stmt)
    main_masked = masked[offset:]

    # Locate the first depth-0 `SET` keyword in the main UPDATE statement.
    m_set: re.Match[str] | None = None
    n_main = len(main_masked)
    depth = 0
    i = 0
    while i < n_main:
        ch = main_masked[i]
        if ch == "(":
            depth += 1
            i += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                return True
            i += 1
        elif depth == 0 and (ch.isalpha() or ch == "_") and (i == 0 or not (main_masked[i - 1].isalnum() or main_masked[i - 1] == "_")):
            j = i + 1
            while j < n_main and (main_masked[j].isalnum() or main_masked[j] == "_"):
                j += 1
            if main_masked[i:j].upper() == "SET":
                m_set = re.match(r"SET", main_masked[i:j], re.IGNORECASE)
                set_start = offset + j
                break
            i = j
        else:
            i += 1
    if m_set is None:
        return True

    set_end = _find_depth0_clause_end(masked, set_start, ("WHERE", "FROM", "RETURNING", "ORDER", "LIMIT"))
    if set_end < 0 or set_end <= set_start:
        return True
    if re.search(r"\bSELECT\b", masked[set_start:set_end], re.IGNORECASE):
        return True

    target_lower = date_col.strip().lower()
    asgn_spans = _split_top_level_commas(masked[set_start:set_end], set_start)
    if not asgn_spans:
        return True
    for asgn_s, asgn_e in asgn_spans:
        seg_masked = masked[asgn_s:asgn_e]
        eq_idx = _find_depth0_char(seg_masked, "=")
        if eq_idx < 0:
            return True
        lhs_masked = seg_masked[:eq_idx]
        if "(" in lhs_masked or ")" in lhs_masked:
            return True
        lhs = sql[asgn_s : asgn_s + eq_idx].strip().strip('"`[]').strip().lower()
        if not lhs or not _IDENT_RE.fullmatch(lhs):
            return True
        if lhs == target_lower:
            return True
    return False


def _extract_insert_min_date(
    sql: str,
    norm_params: Sequence[Any],
    date_col: str,
    *,
    unique_key_sets: Sequence[Sequence[str]] | None = None,
) -> str | None:
    """Strictly extract the minimum written ISO date/timestamp for `date_col` from an overwriting INSERT (F6, CR r7 F3).

    Fail-closed: returns `None` if target column list is absent, `date_col` is not listed,
    statement is `INSERT ... SELECT`, any row tuple has an unresolvable/non-ISO expression
    (e.g. `NULL`, `datetime('now')`, function call), more than one `ON CONFLICT` clause exists,
    conflict target (or table PK/UNIQUE constraints for `REPLACE`) does not contain `date_col`,
    `DO UPDATE SET` contains a subquery or parenthesized tuple LHS, or `DO UPDATE SET date_col = <non-EXCLUDED>`
    cannot be proven as an ISO date!
    """
    from pg_mirror import apply as pg_apply  # type: ignore[import-not-found]

    masked, qmarks = pg_apply._tokenize_sql_for_where(sql)
    qmark_map = {pos: pidx for pos, pidx in qmarks}
    main_stmt = pg_apply._advance_to_main_statement(sql)
    if not main_stmt:
        return None
    offset = len(sql) - len(main_stmt)
    main_masked = masked[offset:]

    m_head = _INSERT_HEAD_RE.match(main_masked)
    if not m_head:
        return None
    pos = offset + m_head.end()
    n = len(masked)

    # Require explicit column list `(col1, col2, ...)` right after table name.
    while pos < n and masked[pos].isspace():
        pos += 1
    if pos >= n or masked[pos] != "(":
        return None
    cols_close = _find_matching_paren(masked, pos)
    if cols_close < 0:
        return None
    col_spans = _split_top_level_commas(masked[pos + 1 : cols_close], pos + 1)
    col_names: list[str] = []
    for cs, ce in col_spans:
        raw_c = sql[cs:ce].strip().strip('"`[]').strip()
        if not raw_c or not _IDENT_RE.fullmatch(raw_c):
            return None
        col_names.append(raw_c.lower())
    target_lower = date_col.strip().lower()
    if target_lower not in col_names:
        return None
    col_idx = col_names.index(target_lower)

    # Require `VALUES` immediately after column list (fail closed on `INSERT ... SELECT` / `DEFAULT VALUES`).
    pos = cols_close + 1
    while pos < n and masked[pos].isspace():
        pos += 1
    m_vals = re.match(r"VALUES\b", masked[pos:], re.IGNORECASE)
    if not m_vals:
        return None
    pos += m_vals.end()

    # Parse all value tuples `(v0, v1, ...), (v0, v1, ...)` up to `ON CONFLICT` / `RETURNING` / `;` / EOF.
    extracted_dates: list[str] = []
    while pos < n:
        while pos < n and masked[pos].isspace():
            pos += 1
        if pos >= n or masked[pos] != "(":
            break
        tup_close = _find_matching_paren(masked, pos)
        if tup_close < 0:
            return None
        val_spans = _split_top_level_commas(masked[pos + 1 : tup_close], pos + 1)
        if len(val_spans) != len(col_names):
            return None
        vs, ve = val_spans[col_idx]
        raw_expr = sql[vs:ve]
        lead_ws = len(raw_expr) - len(raw_expr.lstrip())
        v_ok, v_val = pg_apply._resolve_sql_value_token(
            raw_expr.strip(),
            vs + lead_ws,
            qmark_map,
            norm_params,
        )
        if not v_ok or not pg_apply._is_iso_date_like(v_val):
            return None
        extracted_dates.append(str(v_val).strip())

        pos = tup_close + 1
        while pos < n and masked[pos].isspace():
            pos += 1
        if pos < n and masked[pos] == ",":
            pos += 1
            continue
        break

    if not extracted_dates:
        return None

    # CR r7 F3-3 & F3-4: At most ONE `ON CONFLICT` clause; conflict target MUST include `date_col`.
    tail_masked = masked[pos:]
    on_conflict_matches = list(re.finditer(r"\bON\s+CONFLICT\b", tail_masked, re.IGNORECASE))
    if len(on_conflict_matches) > 1:
        return None
    if len(on_conflict_matches) == 1:
        oc_pos = pos + on_conflict_matches[0].end()
        while oc_pos < n and masked[oc_pos].isspace():
            oc_pos += 1
        if oc_pos >= n or masked[oc_pos] != "(":
            return None
        parsed_target = _parse_conflict_target_columns(sql, masked, oc_pos)
        if parsed_target is None:
            return None
        conflict_cols, _ = parsed_target
        if target_lower not in conflict_cols:
            return None
    elif unique_key_sets is not None:
        # `INSERT OR REPLACE` / `REPLACE INTO` can replace on ANY PK or UNIQUE constraint:
        # every unique constraint on the table MUST contain `date_col`, else an existing off-window row can be overwritten!
        if not unique_key_sets:
            return None
        for ukey in unique_key_sets:
            if not ukey or target_lower not in {str(c).strip().lower() for c in ukey}:
                return None

    # Also check `ON CONFLICT ... DO UPDATE SET` in case it overwrites `date_col` to a non-EXCLUDED expression
    # or contains unprovable constructs (subquery / parenthesized LHS; CR r7 F3-1 / F3-2).
    du_matches = list(re.finditer(r"\bDO\s+UPDATE\s+SET\b", tail_masked, re.IGNORECASE))
    if len(du_matches) > 1:
        return None
    if du_matches:
        set_start = pos + du_matches[0].end()
        set_end = _find_depth0_clause_end(masked, set_start, ("WHERE", "RETURNING", "ON"))
        if set_end < 0 or set_end <= set_start:
            return None
        if re.search(r"\bSELECT\b", masked[set_start:set_end], re.IGNORECASE):
            return None
        asgn_spans = _split_top_level_commas(masked[set_start:set_end], set_start)
        if not asgn_spans:
            return None
        for asgn_s, asgn_e in asgn_spans:
            seg_masked = masked[asgn_s:asgn_e]
            eq_idx = _find_depth0_char(seg_masked, "=")
            if eq_idx < 0:
                return None
            lhs_masked = seg_masked[:eq_idx]
            if "(" in lhs_masked or ")" in lhs_masked:
                return None
            raw_asgn = sql[asgn_s:asgn_e]
            lhs = raw_asgn[:eq_idx].strip().strip('"`[]').strip().lower()
            if not lhs or not _IDENT_RE.fullmatch(lhs):
                return None
            if lhs != target_lower:
                continue
            rhs_raw = raw_asgn[eq_idx + 1 :]
            rhs_trimmed = rhs_raw.strip()
            # `EXCLUDED.<date_col>` (case-insensitive) preserves the already-verified VALUES date.
            if re.fullmatch(
                rf"EXCLUDED\s*\.\s*[\"`\[]?{re.escape(date_col)}[\"`\]]?",
                rhs_trimmed,
                re.IGNORECASE,
            ):
                continue
            rhs_lead = len(rhs_raw) - len(rhs_raw.lstrip())
            r_ok, r_val = pg_apply._resolve_sql_value_token(
                rhs_trimmed,
                asgn_s + eq_idx + 1 + rhs_lead,
                qmark_map,
                norm_params,
            )
            if not r_ok or not pg_apply._is_iso_date_like(r_val):
                return None
            extracted_dates.append(str(r_val).strip())

    return min(extracted_dates)


def _payload_is_window_safe(
    payload_obj: Mapping[str, Any] | None,
    tables: Sequence[str],
    catalog: Mapping[str, TableCatchupMeta],
    now_utc: datetime,
) -> bool:
    """Return True iff EVERY overwriting entry (`UPDATE`, `DELETE`, `INSERT ... ON CONFLICT DO UPDATE`,
    `INSERT OR REPLACE`, `REPLACE INTO`) in a replayed payload is proven within each table's reconcile
    window (CR r5 F2, CR r6 F6, CR r7 F2/F3, SPEC 12/22 #3).

    Pure non-overwriting `INSERT ... ON CONFLICT DO NOTHING` / `INSERT OR IGNORE` remains safe.
    """
    if not isinstance(payload_obj, Mapping):
        return False
    raw_entries = payload_obj.get("entries")
    if not isinstance(raw_entries, list):
        return False
    from pg_mirror import apply as pg_apply  # type: ignore[import-not-found]

    now_u = now_utc.astimezone(timezone.utc)
    for item in raw_entries:
        if not isinstance(item, Mapping):
            return False
        if item.get("type") == pg_apply.ROW_IMAGE_ENTRY_TYPE:
            tbl = str(item.get("table") or "").strip().lower()
            meta = catalog.get(tbl)
            if meta is None:
                if tbl in OFF_WINDOW_MUTATION_TABLES:
                    return False
                continue
            if not _is_off_window_mutable_table(meta):
                continue
            if (
                not meta.keyrange_column
                or meta.keyrange_mode == "cohort_keyrange"
                or not meta.keyrange_window_days
                or meta.keyrange_window_days <= 0
            ):
                return False
            rows = item.get("rows")
            if not isinstance(rows, list):
                return False
            is_ts = meta.keyrange_mode == "timestamp_lookback"
            win_start_dt = now_u - timedelta(days=int(meta.keyrange_window_days))
            win_start = format_utc_ts(win_start_dt) if is_ts else win_start_dt.strftime("%Y-%m-%d")
            for r in rows:
                if not isinstance(r, Mapping):
                    return False
                raw_d = r.get(meta.keyrange_column)
                if not isinstance(raw_d, str) or not pg_apply._is_iso_date_like(raw_d):
                    return False
                clean_d = raw_d.strip()
                cmp_min = clean_d[:19] if is_ts else clean_d[:10]
                if cmp_min < win_start:
                    return False
            continue
        sql = str(item.get("sql") or "")
        verb = pg_apply.first_effective_sql_token(pg_apply._advance_to_main_statement(sql))
        is_overwrite_insert = False
        if verb in ("insert", "replace"):
            if _classify_insert_overwrite_mode(sql) == "insert_no_overwrite":
                continue
            is_overwrite_insert = True
        elif verb not in ("update", "delete"):
            continue

        params = [pg_apply.normalize_param(v) for v in (item.get("params") or [])]
        hint_tables = pg_apply.extract_table_hints(sql) or tuple(tables)
        for tbl in hint_tables:
            meta = catalog.get(tbl)
            if meta is None:
                if tbl in OFF_WINDOW_MUTATION_TABLES:
                    return False
                continue
            if not _is_off_window_mutable_table(meta):
                continue
            if (
                not meta.keyrange_column
                or meta.keyrange_mode == "cohort_keyrange"
                or not meta.keyrange_window_days
                or meta.keyrange_window_days <= 0
            ):
                return False
            if is_overwrite_insert:
                ukeys = meta.unique_key_sets or ((meta.pk_columns,) if meta.pk_columns else ())
                min_d = _extract_insert_min_date(
                    sql,
                    params,
                    meta.keyrange_column,
                    unique_key_sets=ukeys,
                )
                if not min_d:
                    return False
            else:
                scope, state = pg_apply.extract_dml_reconcile_scope(sql, params, tbl, table_pks=meta.pk_columns)
                if state != "pending" or not isinstance(scope, Mapping):
                    return False
                # CR r7 F3-5: WHERE date column MUST match this table's keyrange_column.
                scope_date_col = str(scope.get("date_col") or "").strip().lower()
                if scope_date_col != meta.keyrange_column.strip().lower():
                    return False
                # CR r7 F3-6: UPDATE SET MUST NOT modify keyrange_column (or use unprovable SET).
                if verb == "update" and _update_set_touches_or_unprovable(sql, meta.keyrange_column):
                    return False
                raw_min = scope.get("min_date")
                if not isinstance(raw_min, str) or not raw_min.strip():
                    return False
                min_d = raw_min.strip()
            is_ts = meta.keyrange_mode == "timestamp_lookback"
            win_start_dt = now_u - timedelta(days=meta.keyrange_window_days)
            win_start = format_utc_ts(win_start_dt) if is_ts else win_start_dt.strftime("%Y-%m-%d")
            cmp_min = min_d[:19] if is_ts else min_d[:10]
            if cmp_min < win_start:
                return False
    return True


def _enqueue_post_replay_reconcile(
    outbox_store: OutboxStore,
    entry: OutboxEntry,
    now_str: str,
    *,
    payload_obj: Mapping[str, Any] | None = None,
    catalog: Mapping[str, TableCatchupMeta] | None = None,
    now_utc: datetime | None = None,
) -> None:
    """Enqueue `table_dirty` reconcile after EVERY successful payload replay (G9 / §12-4, CR r5 F2).

    Guarantees an older replayed payload can NEVER leave stale values in PG over newer
    writes already present in D1, without depending on `flush_seq`.
    """
    if not entry.tables:
        return
    in_window = (
        payload_obj is not None
        and catalog is not None
        and now_utc is not None
        and _payload_is_window_safe(payload_obj, entry.tables, catalog, now_utc)
    )
    enqueue_outbox_entry(
        outbox_store,
        flush_id=_replay_reconcile_flush_id(entry.flush_id),
        source="controller:catchup",
        kind="table_dirty",
        tables=entry.tables,
        entry_count=max(1, len(entry.tables)),
        error_class=POST_REPLAY_IN_WINDOW_ERROR_CLASS if in_window else "post_replay_reconcile",
        created_at=entry.created_at or now_str,
    )


def _sqlite_decl_to_pg_type(decl: str) -> str:
    """Map SQLite declared column type to canonical PG 16 type for PK coercion (Card #904 / PR #748 S3)."""
    up = (decl or "").strip().upper()
    if "INT" in up:
        return "BIGINT"
    if any(tok in up for tok in ("REAL", "FLOA", "DOUB")):
        return "DOUBLE PRECISION"
    if "BLOB" in up or "BYTEA" in up:
        return "BYTEA"
    if "BOOL" in up:
        return "BOOLEAN"
    return "TEXT"


_INT_STR_RE = re.compile(r"^[+-]?\d+$")


def _coerce_pk_value(val: Any, pg_type: str | None) -> tuple[bool, Any]:
    """Cast a PK value to its canonical PG Python type BEFORE comparing or deleting (Card #904 / PR #748 S3).

    Prevents integer PKs receiving string `'5'` from missing integer `5` in `found_vals` and
    falsely deleting valid PG rows! Returns `(ok, coerced_value)`.
    """
    if val is None:
        return False, None
    if pg_type is None:
        return True, val
    pt = pg_type.upper()
    if pt == "BIGINT":
        if isinstance(val, bool):
            return False, None
        if isinstance(val, int):
            return True, val
        if isinstance(val, float):
            if not math.isfinite(val) or not val.is_integer():
                return False, None
            return True, int(val)
        if isinstance(val, Decimal):
            if not val.is_finite() or val != int(val):
                return False, None
            return True, int(val)
        if isinstance(val, str):
            s = val.strip()
            if _INT_STR_RE.fullmatch(s):
                return True, int(s)
            return False, None
        return False, None
    if pt == "DOUBLE PRECISION":
        if isinstance(val, bool):
            return False, None
        if isinstance(val, (int, float, Decimal)):
            fv = float(val)
            return (True, fv) if math.isfinite(fv) else (False, None)
        if isinstance(val, str):
            try:
                fv = float(val.strip())
                return (True, fv) if math.isfinite(fv) else (False, None)
            except ValueError:
                return False, None
        return False, None
    if pt == "TEXT":
        if isinstance(val, str):
            return True, val
        if isinstance(val, (int, float, Decimal)) and not isinstance(val, bool):
            return True, str(val)
        return False, None
    if pt == "BOOLEAN":
        if isinstance(val, bool):
            return True, val
        if isinstance(val, int) and val in (0, 1):
            return True, bool(val)
        return False, None
    return True, val


def _infer_pg_type_from_sample(val: Any) -> str | None:
    if isinstance(val, bool):
        return "BOOLEAN"
    if isinstance(val, int):
        return "BIGINT"
    if isinstance(val, float):
        return "DOUBLE PRECISION"
    if isinstance(val, str):
        return "TEXT"
    return None


def _resolve_pk_pg_types(
    meta: TableCatchupMeta,
    pg_conn: Any = None,
    learning_schema: str = "learning",
) -> tuple[str | None, ...]:
    """Resolve canonical PG column types aligned 1-to-1 with `meta.pk_columns`."""
    if meta.pk_pg_types and len(meta.pk_pg_types) == len(meta.pk_columns):
        return tuple(meta.pk_pg_types)
    resolved: list[str | None] = []
    # Optional live PG catalog fallback when TableCatchupMeta was constructed without pk_pg_types.
    pg_col_types: dict[str, str] = {}
    if pg_conn is not None and not hasattr(pg_conn, "conn"):
        try:
            with pg_conn.cursor() as cur:
                cur.execute(
                    "SELECT column_name, data_type FROM information_schema.columns "
                    "WHERE table_schema = %s AND table_name = %s",
                    (learning_schema, meta.table),
                )
                for cname, dtype in cur.fetchall():
                    dt = str(dtype or "").lower()
                    if "int" in dt:
                        pg_col_types[str(cname)] = "BIGINT"
                    elif "double" in dt or "real" in dt or "numeric" in dt:
                        pg_col_types[str(cname)] = "DOUBLE PRECISION"
                    elif "bool" in dt:
                        pg_col_types[str(cname)] = "BOOLEAN"
                    elif "bytea" in dt:
                        pg_col_types[str(cname)] = "BYTEA"
                    else:
                        pg_col_types[str(cname)] = "TEXT"
        except Exception:
            _safe_rollback(pg_conn)
    for idx, pk in enumerate(meta.pk_columns):
        if pk == "legacy_rowid":
            resolved.append("BIGINT")
        elif pk in pg_col_types:
            resolved.append(pg_col_types[pk])
        elif idx == 0 and meta.leading_pk_is_text:
            resolved.append("TEXT")
        else:
            resolved.append(None)
    return tuple(resolved)


def _normalize_pk_tuple(
    pk_vals: Sequence[Any],
    pk_types: Sequence[str | None],
) -> tuple[bool, tuple[Any, ...]]:
    out: list[Any] = []
    for val, pt in zip(pk_vals, pk_types):
        ok, coerced = _coerce_pk_value(val, pt)
        if not ok:
            return False, ()
        out.append(coerced)
    return True, tuple(out)


def _extract_diff_date_range(key_obj: Any, reason: str) -> tuple[str | None, str | None] | None:
    """Extract optional `(min_date, max_date)` discrepancy range passed by `#750` weekly parity (§12-1)."""
    if isinstance(key_obj, Mapping):
        for min_k, max_k in (
            ("diff_min_date", "diff_max_date"),
            ("min_date", "max_date"),
            ("window_start", "window_end"),
            ("start_date", "end_date"),
        ):
            raw_min = key_obj.get(min_k)
            raw_max = key_obj.get(max_k)
            min_s = str(raw_min).strip() if isinstance(raw_min, str) and raw_min.strip() else None
            max_s = str(raw_max).strip() if isinstance(raw_max, str) and raw_max.strip() else None
            if min_s or max_s:
                return min_s, max_s
    if isinstance(reason, str) and reason:
        m = _DATE_RANGE_RE.search(reason)
        if m:
            return m.group(1), m.group(2)
    return None


def _resolve_in_window_diff_scope(
    meta: TableCatchupMeta,
    key_obj: Any,
    diff_range: tuple[str | None, str | None] | None,
    now_utc: datetime,
) -> tuple[bool, tuple[str, str, str] | None]:
    """Check whether a `reconcile_queue_v1` diff date range is proven inside `meta`'s lookback window.

    Card #904 (PR #748 S1 + PR #750 S3):
      - When daily/weekly parity supplies a bounded date range (`diff_min_date`..`diff_max_date`)
        that falls strictly inside `meta.keyrange_window_days` (or indexed `updated_at` window),
        catch-up can reconcile the exact window slice and mark `'reconciled'` (instead of forcing
        all 18 off-window-mutable tables into `'needs_weekend_reload'`).
      - Unscoped markers (`diff_range is None`) and out-of-window ranges (`min_diff < window_start`)
        MUST still return `(False, None)` so they escalate fail-closed to `'needs_weekend_reload'`.
    """
    if diff_range is None or not diff_range[0]:
        return False, None

    requested_col: str | None = None
    if isinstance(key_obj, Mapping):
        raw_col = key_obj.get("date_col")
        if isinstance(raw_col, str) and raw_col.strip():
            requested_col = raw_col.strip()

    now_u = now_utc.astimezone(timezone.utc)

    # 1. Indexed `full` keyrange tables (date_lookback, timestamp_lookback, dual partial, horizon_date)
    if (
        meta.keyrange_column
        and meta.keyrange_mode != "cohort_keyrange"
        and meta.keyrange_window_days
        and meta.keyrange_window_days > 0
    ):
        if requested_col is not None and requested_col != meta.keyrange_column:
            return False, None
        is_ts = meta.keyrange_mode == "timestamp_lookback"
        window_start_dt = now_u - timedelta(days=meta.keyrange_window_days)
        window_start_str = format_utc_ts(window_start_dt) if is_ts else window_start_dt.strftime("%Y-%m-%d")
        min_d = diff_range[0][:19] if is_ts else diff_range[0][:10]
        if min_d < window_start_str:
            return False, None
        if diff_range[1]:
            max_d = diff_range[1][:19] if is_ts else diff_range[1][:10]
            if is_ts and len(max_d) == 10:
                max_d = f"{max_d} 23:59:59"
            if min_d <= max_d:
                return True, (meta.keyrange_column, min_d, max_d)
        return True, None

    # 2. Indexed `updated_at` tables with bounded parity date range (<= 35d lookback)
    if meta.catchup_class == "updated_at" and meta.updated_at_indexed and meta.updated_at_column:
        if requested_col is not None and requested_col != meta.updated_at_column:
            return False, None
        min_raw = diff_range[0].strip()
        max_raw = (diff_range[1] or "").strip()
        if not max_raw:
            return False, None
        min_d = f"{min_raw[:10]} 00:00:00" if len(min_raw) == 10 else min_raw[:19]
        max_d = f"{max_raw[:10]} 23:59:59" if len(max_raw) == 10 else max_raw[:19]
        cutoff_str = format_utc_ts(now_u - timedelta(days=35))
        if min_d < cutoff_str or min_d > max_d:
            return False, None
        return True, (meta.updated_at_column, min_d, max_d)

    return False, None


# ── Single-key & paginated table reconcile (F4, F8, Sugg #5) ─────────────────
def _reconcile_single_key(
    *,
    guarded_d1: GuardedD1Reader,
    pg_conn: Any,
    learning_schema: str,
    meta: TableCatchupMeta,
    pk_dict: Mapping[str, Any],
) -> str:
    safe_table = _safe_ident(meta.table)
    safe_pks = [_safe_ident(c) for c in meta.pk_columns]
    pk_types = _resolve_pk_pg_types(meta, pg_conn, learning_schema)
    cast_pk_map: dict[str, Any] = {}
    for c, pt in zip(safe_pks, pk_types):
        ok, coerced = _coerce_pk_value(pk_dict[c], pt)
        if not ok:
            raise ValueError(f"invalid_pk_cast:{c}")
        cast_pk_map[c] = coerced
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)
    where_sql = " AND ".join(f'"{c}" = ?' for c in safe_pks)
    params = [cast_pk_map[c] for c in safe_pks]
    sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE {where_sql} LIMIT 1'
    rows = guarded_d1.query_guarded(
        sql,
        params,
        table_name=safe_table,
        estimated_rows_read=max(1, len(safe_pks)),
        allow_small_table_scan=False,
    )
    if rows:
        pg_upsert_rows(
            pg_conn,
            schema=learning_schema,
            table=safe_table,
            pk_columns=safe_pks,
            columns=meta.all_columns,
            rows=rows,
            do_nothing=(meta.catchup_class == "append_only"),
        )
        return "upserted"
    pg_delete_by_pk(
        pg_conn,
        schema=learning_schema,
        table=safe_table,
        pk_columns=safe_pks,
        pk_values=cast_pk_map,
    )
    return "deleted"


def _reconcile_pk_batch(
    *,
    guarded_d1: GuardedD1Reader,
    pg_conn: Any,
    learning_schema: str,
    meta: TableCatchupMeta,
    pk_batch: Sequence[Mapping[str, Any]],
) -> str:
    """Reconcile an explicit list of PKs (`<= 250`, e.g. retention cold-archive DELETE / UPDATE, SPEC §15-2 F2).

    Card #904 (PR #748 S3): Casts every PK value to its canonical PG column type BEFORE querying,
    comparing against `found_vals`, or deleting from PG — preventing string `'5'` on an integer PK
    from missing integer `5` in `found_vals` and falsely deleting valid PG rows.
    Batches single-column PK lookups (`WHERE pk IN (?, ...)`, <= 50 params/query) to minimize D1 HTTP calls.
    Returns `'reconciled'` or `'needs_weekend_reload'` (if immutable trigger `P0001` or invalid PK cast).
    """
    if not pk_batch:
        return "needs_weekend_reload"
    safe_table = _safe_ident(meta.table)
    safe_pks = [_safe_ident(c) for c in meta.pk_columns]
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)
    pk_types = _resolve_pk_pg_types(meta, pg_conn, learning_schema)

    # Fast batched path for single-column explicit PKs (e.g. predictions.id, strategy_decision_log.decision_id).
    if len(safe_pks) == 1 and all(isinstance(item, Mapping) and safe_pks[0] in item for item in pk_batch):
        pk_col = safe_pks[0]
        pk_type = pk_types[0] if pk_types else None
        pk_vals: list[Any] = []
        for item in pk_batch:
            ok, coerced = _coerce_pk_value(item[pk_col], pk_type)
            if not ok:
                return "needs_weekend_reload"
            pk_vals.append(coerced)
        try:
            for i in range(0, len(pk_vals), MAX_PK_BATCH_QUERY_SIZE):
                chunk = pk_vals[i : i + MAX_PK_BATCH_QUERY_SIZE]
                q_marks = ", ".join("?" for _ in chunk)
                sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE "{pk_col}" IN ({q_marks})'
                rows = guarded_d1.query_guarded(
                    sql,
                    chunk,
                    table_name=safe_table,
                    estimated_rows_read=max(1, len(chunk)),
                    allow_small_table_scan=False,
                )
                eff_type = pk_type
                if eff_type is None and rows:
                    eff_type = _infer_pg_type_from_sample(rows[0].get(pk_col))
                found_vals: set[Any] = set()
                for r in rows:
                    ok_r, coerced_r = _coerce_pk_value(r[pk_col], eff_type)
                    found_vals.add(coerced_r if ok_r else r[pk_col])
                if rows:
                    pg_upsert_rows(
                        pg_conn,
                        schema=learning_schema,
                        table=safe_table,
                        pk_columns=safe_pks,
                        columns=meta.all_columns,
                        rows=rows,
                        do_nothing=(meta.catchup_class == "append_only"),
                    )
                for raw_v in chunk:
                    ok_c, cmp_v = _coerce_pk_value(raw_v, eff_type)
                    if not ok_c:
                        return "needs_weekend_reload"
                    if cmp_v not in found_vals:
                        pg_delete_by_pk(
                            pg_conn,
                            schema=learning_schema,
                            table=safe_table,
                            pk_columns=safe_pks,
                            pk_values={pk_col: cmp_v},
                        )
            return "reconciled"
        except Exception as exc:
            if _safe_sqlstate_class(exc) == "pg_P0001":
                _safe_rollback(pg_conn)
                return "needs_weekend_reload"
            raise

    # General path: composite PKs or `_rowid_` fallback.
    try:
        for item in pk_batch:
            if not isinstance(item, Mapping):
                return "needs_weekend_reload"
            if all(pk in item for pk in safe_pks):
                try:
                    _reconcile_single_key(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        pk_dict=item,
                    )
                except ValueError:
                    return "needs_weekend_reload"
            elif "_rowid_" in item and not meta.without_rowid:
                ok_rid, rid = _coerce_pk_value(item["_rowid_"], "BIGINT")
                if not ok_rid:
                    return "needs_weekend_reload"
                sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE _rowid_ = ? LIMIT 1'
                rows = guarded_d1.query_guarded(
                    sql,
                    [rid],
                    table_name=safe_table,
                    estimated_rows_read=1,
                    allow_small_table_scan=False,
                )
                if rows:
                    pg_upsert_rows(
                        pg_conn,
                        schema=learning_schema,
                        table=safe_table,
                        pk_columns=safe_pks,
                        columns=meta.all_columns,
                        rows=rows,
                        do_nothing=(meta.catchup_class == "append_only"),
                    )
                else:
                    pg_rid_col = _safe_ident(meta.resolved_pg_rowid_col())
                    pg_delete_by_pk(
                        pg_conn,
                        schema=learning_schema,
                        table=safe_table,
                        pk_columns=(pg_rid_col,),
                        pk_values={pg_rid_col: rid},
                    )
            else:
                return "needs_weekend_reload"
        return "reconciled"
    except Exception as exc:
        if _safe_sqlstate_class(exc) == "pg_P0001":
            _safe_rollback(pg_conn)
            return "needs_weekend_reload"
        raise


def _build_null_safe_eq_clause(cols: Sequence[str], vals: Sequence[Any]) -> tuple[str, list[Any]]:
    parts: list[str] = []
    params: list[Any] = []
    for c, v in zip(cols, vals):
        sc = _safe_ident(c)
        if v is None:
            parts.append(f'"{sc}" IS NULL')
        else:
            parts.append(f'"{sc}" = ?')
            params.append(v)
    return " AND ".join(parts), params


def _paginate_indexed_range_d1(
    *,
    guarded_d1: GuardedD1Reader,
    meta: TableCatchupMeta,
    range_col: str,
    cutoff_val: Any,
    upper_val: Any = None,
    prefix_where_sql: str = "",
    prefix_params: Sequence[Any] = (),
    page_size: int = DEFAULT_PAGE_SIZE,
    index_columns: Sequence[str] | None = None,
    index_descs: Sequence[bool] | None = None,
    index_unique: bool = False,
) -> list[dict[str, Any]]:
    """Paginate ALL rows matching `[prefix_where AND] range_col >= cutoff_val [AND range_col <= upper_val]`
    via exact SQLite index order (F1(b), F4-3, CR r5 F2).

    Follows the actual index column order (`index_columns`, `index_descs`) so SQLite emits
    0 `SCAN` and 0 `USE TEMP B-TREE FOR LAST TERM OF ORDER BY` — never re-reading an entire
    day per page! Supports unique and non-unique indexes, NULL values, and leading-DESC indexes.
    """
    safe_table = _safe_ident(meta.table)
    safe_col = _safe_ident(range_col)
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)
    prefix = f"{prefix_where_sql} AND " if prefix_where_sql else ""
    upper_sql = f' AND "{safe_col}" <= ?' if upper_val is not None else ""
    upper_params: list[Any] = [upper_val] if upper_val is not None else []
    all_rows: list[dict[str, Any]] = []

    raw_idx_cols = tuple(_safe_ident(c) for c in (index_columns or (safe_col,)))
    if not raw_idx_cols or raw_idx_cols[0] != safe_col:
        raw_idx_cols = (safe_col,)
    raw_idx_descs = (
        tuple(bool(d) for d in index_descs)
        if (index_descs is not None and len(index_descs) == len(raw_idx_cols))
        else (False,) * len(raw_idx_cols)
    )

    append_rowid = (not index_unique) and (not meta.without_rowid)
    select_prefix = '_rowid_ AS "__sv_rowid__", ' if append_rowid else ""
    order_parts = [f'"{c}" {"DESC" if d else "ASC"}' for c, d in zip(raw_idx_cols, raw_idx_descs)]
    if append_rowid:
        order_parts.append("_rowid_ ASC")
    order_sql = ", ".join(order_parts)

    def _strip_rowid(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        if not append_rowid:
            return [dict(r) for r in rows]
        return [{k: v for k, v in r.items() if k != "__sv_rowid__"} for r in rows]

    def _drain_same_tuple_rowid(last_vals: tuple[Any, ...], last_rowid: int) -> None:
        if not append_rowid:
            return
        eq_sql, eq_params = _build_null_safe_eq_clause(raw_idx_cols, last_vals)
        tail_sql = (
            f'SELECT _rowid_ AS "__sv_rowid__", {cols_sql} FROM "{safe_table}" '
            f'WHERE {prefix}{eq_sql} AND _rowid_ > ? ORDER BY _rowid_ ASC LIMIT ?'
        )
        cur_rid = last_rowid
        while True:
            tail_page = guarded_d1.query_guarded(
                tail_sql,
                [*prefix_params, *eq_params, cur_rid, page_size],
                table_name=safe_table,
                estimated_rows_read=page_size,
                allow_small_table_scan=False,
            )
            if not tail_page:
                break
            all_rows.extend(_strip_rowid(tail_page))
            cur_rid = int(tail_page[-1]["__sv_rowid__"])
            if len(tail_page) < page_size:
                break

    # Case A: Leading column DESC, remaining columns ASC (e.g. s12_replay_trade_outcomes).
    if raw_idx_descs[0] and not any(raw_idx_descs[1:]):
        first_sql = (
            f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
            f'WHERE {prefix}"{safe_col}" >= ?{upper_sql} ORDER BY {order_sql} LIMIT ?'
        )
        page = guarded_d1.query_guarded(
            first_sql,
            [*prefix_params, cutoff_val, *upper_params, page_size],
            table_name=safe_table,
            estimated_rows_read=page_size,
            allow_small_table_scan=False,
        )
        rem_cols = raw_idx_cols[1:]
        rem_order_parts = [f'"{c}" ASC' for c in rem_cols] + (["_rowid_ ASC"] if append_rowid else [])
        rem_order_sql = ", ".join(rem_order_parts)
        while page:
            all_rows.extend(_strip_rowid(page))
            if len(page) < page_size:
                break
            last_vals = tuple(page[-1][c] for c in raw_idx_cols)
            if append_rowid:
                _drain_same_tuple_rowid(last_vals, int(page[-1]["__sv_rowid__"]))
            # Drain remaining rows on the exact same leading date/value in ASC order of rem_cols.
            if rem_cols:
                cur_rem = last_vals[1:]
                while True:
                    if all(v is not None for v in cur_rem):
                        if len(rem_cols) == 1:
                            sub_where = f'"{rem_cols[0]}" > ?'
                            sub_params: list[Any] = [cur_rem[0]]
                        else:
                            rt = ", ".join(f'"{c}"' for c in rem_cols)
                            qt = ", ".join("?" for _ in rem_cols)
                            sub_where = f"({rt}) > ({qt})"
                            sub_params = list(cur_rem)
                        sub_sql = (
                            f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
                            f'WHERE {prefix}"{safe_col}" = ? AND {sub_where} ORDER BY {rem_order_sql} LIMIT ?'
                        )
                        sub_page = guarded_d1.query_guarded(
                            sub_sql,
                            [*prefix_params, last_vals[0], *sub_params, page_size],
                            table_name=safe_table,
                            estimated_rows_read=page_size,
                            allow_small_table_scan=False,
                        )
                    else:
                        sub_page = []
                        for j in range(len(rem_cols) - 1, -1, -1):
                            peq_sql, peq_params = _build_null_safe_eq_clause(rem_cols[:j], cur_rem[:j])
                            peq_part = f"{peq_sql} AND " if peq_sql else ""
                            cmp_sql = f'"{rem_cols[j]}" IS NOT NULL' if cur_rem[j] is None else f'"{rem_cols[j]}" > ?'
                            cmp_params = [] if cur_rem[j] is None else [cur_rem[j]]
                            sub_sql = (
                                f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
                                f'WHERE {prefix}"{safe_col}" = ? AND {peq_part}{cmp_sql} ORDER BY {rem_order_sql} LIMIT ?'
                            )
                            sub_page = guarded_d1.query_guarded(
                                sub_sql,
                                [*prefix_params, last_vals[0], *peq_params, *cmp_params, page_size],
                                table_name=safe_table,
                                estimated_rows_read=page_size,
                                allow_small_table_scan=False,
                            )
                            if sub_page:
                                break
                    if not sub_page:
                        break
                    all_rows.extend(_strip_rowid(sub_page))
                    if len(sub_page) < page_size:
                        break
                    cur_rem = tuple(sub_page[-1][c] for c in rem_cols)
                    if append_rowid:
                        _drain_same_tuple_rowid((last_vals[0], *cur_rem), int(sub_page[-1]["__sv_rowid__"]))
            # Advance to strictly older leading date still within cutoff_val.
            next_sql = (
                f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
                f'WHERE {prefix}"{safe_col}" >= ? AND "{safe_col}" < ? ORDER BY {order_sql} LIMIT ?'
            )
            page = guarded_d1.query_guarded(
                next_sql,
                [*prefix_params, cutoff_val, last_vals[0], page_size],
                table_name=safe_table,
                estimated_rows_read=page_size,
                allow_small_table_scan=False,
            )
        return all_rows

    # Case B: All-ASC exact index keyset (covers 16/17 real keyrange tables + indexed updated_at).
    if not any(raw_idx_descs):
        first_sql = (
            f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
            f'WHERE {prefix}"{safe_col}" >= ?{upper_sql} ORDER BY {order_sql} LIMIT ?'
        )
        page = guarded_d1.query_guarded(
            first_sql,
            [*prefix_params, cutoff_val, *upper_params, page_size],
            table_name=safe_table,
            estimated_rows_read=page_size,
            allow_small_table_scan=False,
        )
        while page:
            all_rows.extend(_strip_rowid(page))
            if len(page) < page_size:
                break
            last_vals = tuple(page[-1][c] for c in raw_idx_cols)
            if append_rowid:
                _drain_same_tuple_rowid(last_vals, int(page[-1]["__sv_rowid__"]))

            if all(v is not None for v in last_vals):
                if len(raw_idx_cols) == 1:
                    next_sql = (
                        f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
                        f'WHERE {prefix}"{safe_col}" > ?{upper_sql} ORDER BY {order_sql} LIMIT ?'
                    )
                    next_params = [*prefix_params, last_vals[0], *upper_params, page_size]
                else:
                    kt = ", ".join(f'"{c}"' for c in raw_idx_cols)
                    qt = ", ".join("?" for _ in raw_idx_cols)
                    next_sql = (
                        f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
                        f'WHERE {prefix}({kt}) > ({qt}){upper_sql} ORDER BY {order_sql} LIMIT ?'
                    )
                    next_params = [*prefix_params, *last_vals, *upper_params, page_size]
                page = guarded_d1.query_guarded(
                    next_sql,
                    next_params,
                    table_name=safe_table,
                    estimated_rows_read=page_size,
                    allow_small_table_scan=False,
                )
            else:
                # NULL-safe lexicographic advance for nullable non-PK secondary index columns
                page = []
                for j in range(len(raw_idx_cols) - 1, -1, -1):
                    peq_sql, peq_params = _build_null_safe_eq_clause(raw_idx_cols[:j], last_vals[:j])
                    peq_part = f"{peq_sql} AND " if peq_sql else ""
                    cmp_sql = f'"{raw_idx_cols[j]}" IS NOT NULL' if last_vals[j] is None else f'"{raw_idx_cols[j]}" > ?'
                    cmp_params = [] if last_vals[j] is None else [last_vals[j]]
                    next_sql = (
                        f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
                        f'WHERE {prefix}{peq_part}{cmp_sql}{upper_sql} ORDER BY {order_sql} LIMIT ?'
                    )
                    page = guarded_d1.query_guarded(
                        next_sql,
                        [*prefix_params, *peq_params, *cmp_params, *upper_params, page_size],
                        table_name=safe_table,
                        estimated_rows_read=page_size,
                        allow_small_table_scan=False,
                    )
                    if page:
                        break
        return all_rows

    # Fallback for any exotic mixed-direction index on WITHOUT ROWID tables: deterministic OFFSET.
    offset = 0
    while True:
        sql = (
            f'SELECT {select_prefix}{cols_sql} FROM "{safe_table}" '
            f'WHERE {prefix}"{safe_col}" >= ?{upper_sql} ORDER BY {order_sql} LIMIT ? OFFSET ?'
        )
        page = guarded_d1.query_guarded(
            sql,
            [*prefix_params, cutoff_val, *upper_params, page_size, offset],
            table_name=safe_table,
            estimated_rows_read=max(page_size, offset + page_size),
            allow_small_table_scan=False,
        )
        if not page:
            break
        all_rows.extend(_strip_rowid(page))
        if len(page) < page_size:
            break
        offset += len(page)
    return all_rows


def _d1_pk_exists(
    guarded_d1: GuardedD1Reader,
    meta: TableCatchupMeta,
    pk_map: Mapping[str, Any],
) -> bool:
    """Confirm via indexed PK lookup that a candidate stale row is still absent in D1 (G6 / §12-9)."""
    safe_table = _safe_ident(meta.table)
    safe_pks = [_safe_ident(c) for c in meta.pk_columns]
    if not safe_pks:
        return True  # Fail-safe: never delete if table has no explicit PK columns.
    where_sql = " AND ".join(f'"{c}" = ?' for c in safe_pks)
    params = [pk_map[c] for c in safe_pks]
    sql = f'SELECT 1 AS "__sv_exists__" FROM "{safe_table}" WHERE {where_sql} LIMIT 1'
    rows = guarded_d1.query_guarded(
        sql,
        params,
        table_name=safe_table,
        estimated_rows_read=max(1, len(safe_pks)),
        allow_small_table_scan=False,
    )
    return bool(rows)


def _paginate_full_table_d1(
    *,
    guarded_d1: GuardedD1Reader,
    meta: TableCatchupMeta,
    page_size: int = DEFAULT_SMALL_TABLE_PAGE_SIZE,
    max_rows: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
) -> tuple[list[dict[str, Any]], bool]:
    """Indexed PK/`_rowid_` pagination (1,000 rows/page) for full tables without keyrange (G5 / §12-7).

    Returns `(rows, exceeded_threshold)`:
      - `exceeded_threshold=True` when the table holds `>= max_rows` rows (caller escalates
        ONLY this table to `needs_weekend_reload` without stopping the run).
    """
    safe_table = _safe_ident(meta.table)
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)
    all_rows: list[dict[str, Any]] = []

    if not meta.without_rowid:
        cursor = -9_223_372_036_854_775_808
        while True:
            sql = (
                f'SELECT _rowid_ AS "__sv_rowid__", {cols_sql} FROM "{safe_table}" '
                f'WHERE _rowid_ > ? ORDER BY _rowid_ ASC LIMIT ?'
            )
            page = guarded_d1.query_guarded(
                sql,
                [cursor, page_size],
                table_name=safe_table,
                estimated_rows_read=page_size,
                allow_small_table_scan=False,
            )
            if not page:
                break
            for r in page:
                all_rows.append({k: v for k, v in r.items() if k != "__sv_rowid__"})
            if len(all_rows) >= max_rows:
                return all_rows, True
            cursor = int(page[-1]["__sv_rowid__"])
            if len(page) < page_size:
                break
        return all_rows, False

    safe_pks = [_safe_ident(c) for c in meta.pk_columns]
    if not safe_pks:
        return [], True
    order_sql = ", ".join(f'"{c}" ASC' for c in safe_pks)
    first_lower: Any = "" if (meta.leading_pk_is_text or meta.without_rowid) else -9_223_372_036_854_775_808
    last_pk: tuple[Any, ...] | None = None
    while True:
        if last_pk is None:
            # Always bind leading PK lower bound so SQLite uses PRIMARY KEY SEARCH (never table SCAN)!
            sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE "{safe_pks[0]}" >= ? ORDER BY {order_sql} LIMIT ?'
            params: list[Any] = [first_lower, page_size]
        elif len(safe_pks) == 1:
            sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE "{safe_pks[0]}" > ? ORDER BY {order_sql} LIMIT ?'
            params = [last_pk[0], page_size]
        else:
            pk_tuple = ", ".join(f'"{c}"' for c in safe_pks)
            q_tuple = ", ".join("?" for _ in safe_pks)
            sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE ({pk_tuple}) > ({q_tuple}) ORDER BY {order_sql} LIMIT ?'
            params = [*last_pk, page_size]
        page = guarded_d1.query_guarded(
            sql,
            params,
            table_name=safe_table,
            estimated_rows_read=page_size,
            allow_small_table_scan=False,
        )
        if not page:
            break
        all_rows.extend(page)
        if len(all_rows) >= max_rows:
            return all_rows, True
        last_pk = tuple(page[-1][c] for c in safe_pks)
        if len(page) < page_size:
            break
    return all_rows, False


def _build_keyrange_branches(
    meta: TableCatchupMeta,
    ref_utc: datetime,
) -> list[tuple[str, tuple[Any, ...], str, tuple[Any, ...], str, Any]] | None:
    """Build per-branch `(d1_prefix_where, d1_prefix_params, pg_window_where, pg_window_params, range_col, cutoff)`.

    Supports all S1-0 override window modes (CR r1 F8, §12-1):
      - `date_lookback`
      - `timestamp_lookback`
      - `date_lookback_dual_partial_index` (e.g. `meta_shadow_decisions`)
      - `horizon_date_lookback` (e.g. `price_horizon_label_rejections_v2`)
      - `cohort_keyrange` -> returns None unless cohort scope is supplied (escalates to weekend reload)
    """
    if not meta.keyrange_column:
        return None
    mode = meta.keyrange_mode or "date_lookback"
    if mode == "cohort_keyrange":
        return None
    if meta.keyrange_window_days is None or meta.keyrange_window_days <= 0:
        return None

    safe_col = _safe_ident(meta.keyrange_column)
    cutoff_dt = ref_utc.astimezone(timezone.utc) - timedelta(days=meta.keyrange_window_days)
    cutoff: Any = format_utc_ts(cutoff_dt) if mode == "timestamp_lookback" else cutoff_dt.strftime("%Y-%m-%d")

    if mode in ("date_lookback", "timestamp_lookback"):
        return [("", (), f'"{safe_col}" >= %s', (cutoff,), safe_col, cutoff)]

    if mode == "date_lookback_dual_partial_index":
        pcol = _safe_ident(meta.partial_null_column or "counterfactual_reward")
        return [
            (
                f'"{pcol}" IS NULL',
                (),
                f'"{pcol}" IS NULL AND "{safe_col}" >= %s',
                (cutoff,),
                safe_col,
                cutoff,
            ),
            (
                f'"{pcol}" IS NOT NULL',
                (),
                f'"{pcol}" IS NOT NULL AND "{safe_col}" >= %s',
                (cutoff,),
                safe_col,
                cutoff,
            ),
        ]

    if mode == "horizon_date_lookback":
        horizons = tuple(meta.horizon_values or DEFAULT_HORIZON_VALUES)
        if not horizons:
            return None
        branches: list[tuple[str, tuple[Any, ...], str, tuple[Any, ...], str, Any]] = []
        for h in horizons:
            branches.append(
                (
                    '"horizon_days" = ?',
                    (int(h),),
                    f'"horizon_days" = %s AND "{safe_col}" >= %s',
                    (int(h), cutoff),
                    safe_col,
                    cutoff,
                )
            )
        return branches

    return None


def _estimate_table_window_rows(
    *,
    pg_conn: Any,
    learning_reader: LearningD1ReaderProtocol | None,
    learning_schema: str,
    meta: TableCatchupMeta,
    anchor_dt: datetime,
    solo_trigger_rows: int,
    cache: dict[tuple[str, str], int],
    explicit_date_scope: tuple[str, str, str] | None = None,
) -> tuple[int, int]:
    """Dynamically estimate rows in `meta`'s keyrange window before starting reconcile (CR r5 F1, Card #904 S2).

    Returns `(estimated_window_rows, probe_d1_rows_read)` taking `max(PG_est, D1_est)`:
      1. Returns immediately if catalog `estimated_window_rows` already >= `solo_trigger_rows` (0 D1 reads).
      2. Queries PG indexed `COUNT(*)` across branches (0 D1 rows_read — catches `strategy_label_matrix_v4`
         and `strategy_decision_log` with ZERO D1 cost when PG is caught up).
      3. Whenever PG count < `solo_trigger_rows` (e.g. PG lagging 3 trading days behind D1), runs a
         zero-SCAN EXPLAIN-gated D1 covering-index probe (NO `SELECT COUNT(*) FROM (SELECT ...)` subquery,
         which produces `SCAN (subquery-1)` in SQLite!) and takes `max(pg_total, d1_est)`.
    """
    est_branches: list[tuple[str, tuple[Any, ...], str, tuple[Any, ...], str, Any, Any]] = []
    if explicit_date_scope is not None:
        d_col, d_min, d_max = explicit_date_scope
        safe_col = _safe_ident(d_col)
        mode = meta.keyrange_mode or "date_lookback"
        if meta.keyrange_column == safe_col and mode == "date_lookback_dual_partial_index":
            pcol = _safe_ident(meta.partial_null_column or "counterfactual_reward")
            est_branches = [
                (f'"{pcol}" IS NULL', (), f'"{pcol}" IS NULL AND "{safe_col}" >= %s AND "{safe_col}" <= %s', (d_min, d_max), safe_col, d_min, d_max),
                (f'"{pcol}" IS NOT NULL', (), f'"{pcol}" IS NOT NULL AND "{safe_col}" >= %s AND "{safe_col}" <= %s', (d_min, d_max), safe_col, d_min, d_max),
            ]
        elif meta.keyrange_column == safe_col and mode == "horizon_date_lookback":
            for h in (meta.horizon_values or DEFAULT_HORIZON_VALUES):
                est_branches.append(
                    ('"horizon_days" = ?', (int(h),), f'"horizon_days" = %s AND "{safe_col}" >= %s AND "{safe_col}" <= %s', (int(h), d_min, d_max), safe_col, d_min, d_max)
                )
        else:
            est_branches = [("", (), f'"{safe_col}" >= %s AND "{safe_col}" <= %s', (d_min, d_max), safe_col, d_min, d_max)]
        cutoff_key = f"scope:{safe_col}:{d_min}..{d_max}"
    else:
        if not meta.keyrange_column or meta.keyrange_mode == "cohort_keyrange" or not meta.keyrange_window_days:
            return max(0, int(meta.estimated_window_rows)), 0
        raw_branches = _build_keyrange_branches(meta, anchor_dt)
        if not raw_branches:
            return max(0, int(meta.estimated_window_rows)), 0
        est_branches = [(*b, None) for b in raw_branches]
        cutoff_key = str(raw_branches[0][5])

    cache_key = (meta.table, cutoff_key)
    if cache_key in cache:
        return cache[cache_key], 0

    best_est = 0 if explicit_date_scope is not None else max(0, int(meta.estimated_window_rows))
    if best_est >= solo_trigger_rows:
        cache[cache_key] = best_est
        return best_est, 0

    # 1. PG indexed COUNT(*) across branches (0 D1 rows_read).
    pg_total = 0
    pg_ok = True
    for _, _, pg_where, pg_params, _, _, _ in est_branches:
        cnt = pg_count_where(
            pg_conn,
            schema=learning_schema,
            table=meta.table,
            where_sql=pg_where,
            params=pg_params,
        )
        if cnt is None:
            pg_ok = False
            break
        pg_total += cnt
    if pg_ok and pg_total > best_est:
        best_est = pg_total
    if best_est >= solo_trigger_rows:
        cache[cache_key] = best_est
        return best_est, 0

    # 2. Lightweight zero-SCAN D1 indexed probe whenever PG count < solo_trigger_rows (Card #904 S2).
    probe_rows_read = 0
    if learning_reader is None:
        cache[cache_key] = best_est
        return best_est, 0

    safe_table = _safe_ident(meta.table)
    is_ts = meta.keyrange_mode == "timestamp_lookback" or (
        explicit_date_scope is not None and len(str(explicit_date_scope[1])) > 10
    )
    d1_est = 0
    try:
        for d1_prefix, d1_prefix_params, _, _, range_col, cutoff, upper in est_branches:
            safe_col = _safe_ident(range_col)
            prefix = f"{d1_prefix} AND " if d1_prefix else ""
            if upper is not None:
                range_where = f'{prefix}"{safe_col}" >= ? AND "{safe_col}" <= ?'
                range_params: list[Any] = [*d1_prefix_params, cutoff, upper]
            else:
                range_where = f'{prefix}"{safe_col}" >= ?'
                range_params = [*d1_prefix_params, cutoff]

            if solo_trigger_rows <= 20_000:
                # Direct covering-index probe WITHOUT derived-table subquery (zero `SCAN (subquery-1)`!).
                probe_limit = max(1, int(solo_trigger_rows) + 1)
                probe_sql = f'SELECT 1 FROM "{safe_table}" WHERE {range_where} LIMIT ?'
                probe_params = [*range_params, probe_limit]
                plan = learning_reader.explain(probe_sql, probe_params)
                if plan and not explain_plan_has_scan(plan):
                    res = learning_reader.query(probe_sql, probe_params)
                    probe_rows_read += max(0, int(res.rows_read))
                    d1_est += len(res.rows)
            else:
                # Production scale (200k): 2 index seeks (min/max date, 1 row each) + direct indexed 1-day COUNT(*).
                min_sql = (
                    f'SELECT "{safe_col}" AS v FROM "{safe_table}" '
                    f'WHERE {range_where} ORDER BY "{safe_col}" ASC LIMIT 1'
                )
                max_sql = (
                    f'SELECT "{safe_col}" AS v FROM "{safe_table}" '
                    f'WHERE {range_where} ORDER BY "{safe_col}" DESC LIMIT 1'
                )
                min_plan = learning_reader.explain(min_sql, range_params)
                if not min_plan or explain_plan_has_scan(min_plan):
                    continue
                min_res = learning_reader.query(min_sql, range_params)
                probe_rows_read += max(0, int(min_res.rows_read))
                if not min_res.rows or min_res.rows[0].get("v") is None:
                    continue
                min_v = str(min_res.rows[0]["v"])

                max_res = learning_reader.query(max_sql, range_params)
                probe_rows_read += max(0, int(max_res.rows_read))
                max_v = str(max_res.rows[0]["v"]) if (max_res.rows and max_res.rows[0].get("v") is not None) else min_v

                def _probe_single_day_count(day_val: str) -> int:
                    nonlocal probe_rows_read
                    if is_ts:
                        day_prefix = day_val[:10]
                        d_sql = (
                            f'SELECT COUNT(*) AS cnt FROM "{safe_table}" '
                            f'WHERE {prefix}"{safe_col}" >= ? AND "{safe_col}" <= ?'
                        )
                        d_params: list[Any] = [*d1_prefix_params, f"{day_prefix} 00:00:00", f"{day_prefix} 23:59:59"]
                    else:
                        d_sql = f'SELECT COUNT(*) AS cnt FROM "{safe_table}" WHERE {prefix}"{safe_col}" = ?'
                        d_params = [*d1_prefix_params, day_val]
                    d_plan = learning_reader.explain(d_sql, d_params)
                    if not d_plan or explain_plan_has_scan(d_plan):
                        return 0
                    d_res = learning_reader.query(d_sql, d_params)
                    probe_rows_read += max(0, int(d_res.rows_read))
                    return int(d_res.rows[0].get("cnt") or 0) if d_res.rows else 0

                max_day_cnt = _probe_single_day_count(max_v)
                if min_v[:10] == max_v[:10]:
                    d1_est += max_day_cnt
                else:
                    try:
                        d0 = datetime.strptime(min_v[:10], "%Y-%m-%d").date()
                        d1 = datetime.strptime(max_v[:10], "%Y-%m-%d").date()
                        cal_days = max(1, (d1 - d0).days + 1)
                        est_active_days = max(2, min(cal_days, int(round(cal_days * 5 / 7)) + 1))
                    except ValueError:
                        est_active_days = max(2, int(meta.keyrange_window_days or 14))
                    branch_est = max_day_cnt * est_active_days
                    if branch_est < solo_trigger_rows:
                        # Guard against partial/half-written latest day (`max_v`) by also checking `min_v`.
                        min_day_cnt = _probe_single_day_count(min_v)
                        branch_est = max(max_day_cnt, min_day_cnt) * est_active_days
                    d1_est += branch_est
    except D1OverloadStopError:
        raise
    except Exception:
        # Estimation probe errors never abort catch-up; real reconcile enforces strict gates.
        pass

    final_est = max(best_est, d1_est)
    cache[cache_key] = final_est
    return final_est, probe_rows_read


def _reconcile_explicit_date_range(
    *,
    guarded_d1: GuardedD1Reader,
    pg_conn: Any,
    learning_schema: str,
    meta: TableCatchupMeta,
    date_col: str,
    min_date: str,
    max_date: str,
    page_size: int = DEFAULT_PAGE_SIZE,
) -> str:
    """Reconcile an exact bounded `[min_date, max_date]` slice from an unsupported/mismatched UPDATE/DELETE (SPEC §15-2, F2).

    Only runs when `date_col` is backed by a verified index on `meta`; otherwise returns `'needs_weekend_reload'`.
    """
    safe_table = _safe_ident(meta.table)
    safe_col = _safe_ident(date_col)

    # Verify `date_col` is actually indexed on this table (never allow a table SCAN!).
    idx_cols: Sequence[str] | None = None
    idx_descs: Sequence[bool] | None = None
    idx_unique = False
    branches: list[tuple[str, tuple[Any, ...], str, tuple[Any, ...]]] = []

    if meta.keyrange_column == safe_col and meta.keyrange_mode != "cohort_keyrange":
        idx_cols = meta.keyrange_index_columns or None
        idx_descs = meta.keyrange_index_descs or None
        idx_unique = meta.keyrange_index_unique
        mode = meta.keyrange_mode or "date_lookback"
        if mode == "date_lookback_dual_partial_index":
            pcol = _safe_ident(meta.partial_null_column or "counterfactual_reward")
            branches = [
                (f'"{pcol}" IS NULL', (), f'"{pcol}" IS NULL AND "{safe_col}" >= %s AND "{safe_col}" <= %s', (min_date, max_date)),
                (f'"{pcol}" IS NOT NULL', (), f'"{pcol}" IS NOT NULL AND "{safe_col}" >= %s AND "{safe_col}" <= %s', (min_date, max_date)),
            ]
        elif mode == "horizon_date_lookback":
            for h in (meta.horizon_values or DEFAULT_HORIZON_VALUES):
                branches.append(
                    ('"horizon_days" = ?', (int(h),), f'"horizon_days" = %s AND "{safe_col}" >= %s AND "{safe_col}" <= %s', (int(h), min_date, max_date))
                )
        else:
            branches = [("", (), f'"{safe_col}" >= %s AND "{safe_col}" <= %s', (min_date, max_date))]
    elif meta.updated_at_indexed and meta.updated_at_column == safe_col:
        idx_cols = meta.updated_at_index_columns or None
        idx_descs = meta.updated_at_index_descs or None
        idx_unique = meta.updated_at_index_unique
        branches = [("", (), f'"{safe_col}" >= %s AND "{safe_col}" <= %s', (min_date, max_date))]
    else:
        return "needs_weekend_reload"

    try:
        for d1_prefix, d1_prefix_params, pg_where, pg_params in branches:
            pg_pks_before = pg_fetch_pks_where(
                pg_conn,
                schema=learning_schema,
                table=safe_table,
                pk_columns=meta.pk_columns,
                where_sql=pg_where,
                params=pg_params,
            )
            branch_rows = _paginate_indexed_range_d1(
                guarded_d1=guarded_d1,
                meta=meta,
                range_col=safe_col,
                cutoff_val=min_date,
                upper_val=max_date,
                prefix_where_sql=d1_prefix,
                prefix_params=d1_prefix_params,
                page_size=page_size,
                index_columns=idx_cols,
                index_descs=idx_descs,
                index_unique=idx_unique,
            )
            d1_pks = {tuple(r[c] for c in meta.pk_columns) for r in branch_rows}
            if branch_rows:
                pg_upsert_rows(
                    pg_conn,
                    schema=learning_schema,
                    table=safe_table,
                    pk_columns=meta.pk_columns,
                    columns=meta.all_columns,
                    rows=branch_rows,
                    do_nothing=(meta.catchup_class == "append_only"),
                )
            for stale_pk in pg_pks_before - d1_pks:
                pk_map = dict(zip(meta.pk_columns, stale_pk))
                if not _d1_pk_exists(guarded_d1, meta, pk_map):
                    pg_delete_by_pk(
                        pg_conn,
                        schema=learning_schema,
                        table=safe_table,
                        pk_columns=meta.pk_columns,
                        pk_values=pk_map,
                    )
        return "reconciled"
    except Exception as exc:
        if _safe_sqlstate_class(exc) == "pg_P0001":
            _safe_rollback(pg_conn)
            return "needs_weekend_reload"
        raise


def _reconcile_table_dirty(
    *,
    guarded_d1: GuardedD1Reader,
    pg_conn: Any,
    learning_schema: str,
    meta: TableCatchupMeta,
    marked_at_utc: datetime,
    now_utc: datetime,
    page_size: int = DEFAULT_PAGE_SIZE,
    small_table_page_size: int = DEFAULT_SMALL_TABLE_PAGE_SIZE,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    diff_date_range: tuple[str | None, str | None] | None = None,
    allow_off_window_reconciled: bool = False,
) -> str:
    """Reconcile a single dirty table per SPEC §4.2, §11-5, §12-1, §12-7, §12-9, §15-1, §15-2, §15-5.

    Returns `'reconciled'` or `'needs_weekend_reload'`.
    """
    safe_table = _safe_ident(meta.table)
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)

    # ── SPEC §15-1 (CR r5 F3): `append_only` ──────────────────────────────────
    if meta.catchup_class == "append_only":
        has_real_pk = bool(meta.pk_columns) and meta.pk_columns != ("legacy_rowid",)
        # Path A: <= 20,000 rows -> full PK comparison, INSERT ONLY missing rows (`ON CONFLICT DO NOTHING`),
        # NEVER write D1 `_rowid_` / `legacy_rowid` and NEVER update existing rows (avoids `P0001` & skips gaps!).
        if has_real_pk and meta.estimated_rows <= small_table_threshold:
            pg_pks_before = pg_fetch_all_pks(
                pg_conn, schema=learning_schema, table=safe_table, pk_columns=meta.pk_columns
            )
            try:
                rows, exceeded = _paginate_full_table_d1(
                    guarded_d1=guarded_d1,
                    meta=meta,
                    page_size=small_table_page_size,
                    max_rows=small_table_threshold + 1,
                )
            except RowsReadCircuitBreakerError as exc:
                if exc.breaker_scope == "single_stmt":
                    return "needs_weekend_reload"
                raise
            if not exceeded:
                d1_pks = {tuple(r[c] for c in meta.pk_columns) for r in rows}
                missing_rows = [
                    r for r in rows if tuple(r[c] for c in meta.pk_columns) not in pg_pks_before
                ]
                if missing_rows:
                    try:
                        pg_upsert_rows(
                            pg_conn,
                            schema=learning_schema,
                            table=safe_table,
                            pk_columns=meta.pk_columns,
                            columns=meta.all_columns,
                            rows=missing_rows,
                            do_nothing=True,
                        )
                    except Exception as exc:
                        if _safe_sqlstate_class(exc) == "pg_P0001":
                            _safe_rollback(pg_conn)
                            return "needs_weekend_reload"
                        raise
                if pg_pks_before - d1_pks:
                    logger.warning(
                        "[pg_mirror.catchup] append_only_extra_pg_rows_needs_weekend_reload table=%s extra=%d",
                        safe_table,
                        len(pg_pks_before - d1_pks),
                    )
                    return "needs_weekend_reload"
                return "reconciled"

        # Path B: > 20,000 rows (or synthetic legacy_rowid PK) -> cursor incremental without writing D1 rowid
        # on real-PK tables and without calling `int()` on text cursors (e.g. `s12_replay_cold_rewards_v1`).
        d1_col = _safe_ident(meta.resolved_d1_rowid_col())
        pg_col = _safe_ident(meta.resolved_pg_rowid_col())
        include_pg_rowid = (d1_col != pg_col) and (
            pg_col in meta.all_columns or meta.pk_columns == ("legacy_rowid",)
        )
        upsert_cols = (
            tuple(meta.all_columns) + (pg_col,)
            if (include_pg_rowid and pg_col not in meta.all_columns)
            else tuple(meta.all_columns)
        )
        pg_max = pg_max_cursor(pg_conn, schema=learning_schema, table=safe_table, column=pg_col)
        if meta.without_rowid and len(meta.pk_columns) > 1:
            safe_pks = [_safe_ident(c) for c in meta.pk_columns]
            order_sql = ", ".join(f'"{c}" ASC' for c in safe_pks)
            pk_tuple = ", ".join(f'"{c}"' for c in safe_pks)
            q_tuple = ", ".join("?" for _ in safe_pks)
            first_lower: Any = "" if meta.leading_pk_is_text else -9_223_372_036_854_775_808
            last_pk: tuple[Any, ...] | None = None
            while True:
                if last_pk is None:
                    start_bound = pg_max if pg_max is not None else first_lower
                    sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE "{safe_pks[0]}" >= ? ORDER BY {order_sql} LIMIT ?'
                    params: list[Any] = [start_bound, page_size]
                else:
                    sql = f'SELECT {cols_sql} FROM "{safe_table}" WHERE ({pk_tuple}) > ({q_tuple}) ORDER BY {order_sql} LIMIT ?'
                    params = [*last_pk, page_size]
                rows = guarded_d1.query_guarded(
                    sql,
                    params,
                    table_name=safe_table,
                    estimated_rows_read=page_size,
                    allow_small_table_scan=False,
                )
                if not rows:
                    break
                try:
                    pg_upsert_rows(
                        pg_conn,
                        schema=learning_schema,
                        table=safe_table,
                        pk_columns=meta.pk_columns,
                        columns=meta.all_columns,
                        rows=rows,
                        do_nothing=True,
                    )
                except Exception as exc:
                    if _safe_sqlstate_class(exc) == "pg_P0001":
                        _safe_rollback(pg_conn)
                        return "needs_weekend_reload"
                    raise
                last_pk = tuple(rows[-1][c] for c in safe_pks)
                if len(rows) < page_size:
                    break
            return "reconciled"

        cursor: Any = pg_max
        cursor_is_text = (
            (d1_col == (meta.pk_columns[0] if meta.pk_columns else ""))
            and (meta.leading_pk_is_text or isinstance(pg_max, str))
        )
        while True:
            if cursor is None:
                init_bound: Any = "" if cursor_is_text else -9_223_372_036_854_775_808
                sql = (
                    f'SELECT "{d1_col}" AS "__sv_cursor__", {cols_sql} FROM "{safe_table}" '
                    f'WHERE "{d1_col}" >= ? ORDER BY "{d1_col}" ASC LIMIT ?'
                )
                params = [init_bound, page_size]
            else:
                sql = (
                    f'SELECT "{d1_col}" AS "__sv_cursor__", {cols_sql} FROM "{safe_table}" '
                    f'WHERE "{d1_col}" > ? ORDER BY "{d1_col}" ASC LIMIT ?'
                )
                params = [cursor, page_size]
            raw_rows = guarded_d1.query_guarded(
                sql,
                params,
                table_name=safe_table,
                estimated_rows_read=page_size,
                allow_small_table_scan=False,
            )
            if not raw_rows:
                break
            insert_rows: list[dict[str, Any]] = []
            for r in raw_rows:
                clean = {k: v for k, v in r.items() if k != "__sv_cursor__"}
                if include_pg_rowid:
                    clean[pg_col] = r["__sv_cursor__"]
                insert_rows.append(clean)
            try:
                pg_upsert_rows(
                    pg_conn,
                    schema=learning_schema,
                    table=safe_table,
                    pk_columns=meta.pk_columns,
                    columns=upsert_cols,
                    rows=insert_rows,
                    do_nothing=True,
                )
            except Exception as exc:
                if _safe_sqlstate_class(exc) == "pg_P0001":
                    _safe_rollback(pg_conn)
                    return "needs_weekend_reload"
                raise
            cursor = raw_rows[-1]["__sv_cursor__"]
            if len(raw_rows) < page_size:
                break
        return "reconciled"

    def _reconcile_small_full_table() -> tuple[bool, str]:
        """Try full-table PK reconcile for `< small_table_threshold` tables. Returns `(handled, outcome)`."""
        pg_pks_before = pg_fetch_all_pks(
            pg_conn, schema=learning_schema, table=safe_table, pk_columns=meta.pk_columns
        )
        try:
            rows, exceeded = _paginate_full_table_d1(
                guarded_d1=guarded_d1,
                meta=meta,
                page_size=small_table_page_size,
                max_rows=small_table_threshold,
            )
        except RowsReadCircuitBreakerError as exc:
            if exc.breaker_scope == "single_stmt":
                return True, "needs_weekend_reload"
            raise
        if exceeded:
            return False, "exceeded"
        d1_pks = {tuple(r[c] for c in meta.pk_columns) for r in rows}
        if rows:
            try:
                pg_upsert_rows(
                    pg_conn,
                    schema=learning_schema,
                    table=safe_table,
                    pk_columns=meta.pk_columns,
                    columns=meta.all_columns,
                    rows=rows,
                )
            except Exception as exc:
                if _safe_sqlstate_class(exc) == "pg_P0001":
                    _safe_rollback(pg_conn)
                    return True, "needs_weekend_reload"
                raise
        for stale_pk in pg_pks_before - d1_pks:
            pk_map = dict(zip(meta.pk_columns, stale_pk))
            if not _d1_pk_exists(guarded_d1, meta, pk_map):
                try:
                    pg_delete_by_pk(
                        pg_conn,
                        schema=learning_schema,
                        table=safe_table,
                        pk_columns=meta.pk_columns,
                        pk_values=pk_map,
                    )
                except Exception as exc:
                    if _safe_sqlstate_class(exc) == "pg_P0001":
                        _safe_rollback(pg_conn)
                        return True, "needs_weekend_reload"
                    raise
        return True, "reconciled"

    if meta.catchup_class == "updated_at":
        # CR r5 F2, CR r6 S7 & CR r7 F2: Small (<20k) off-window-mutable updated_at tables (e.g. `model_champion_pointers`)
        # do full-table PK reconciliation so stale/corrupted old rows outside 10m lookback are repaired.
        # If live row count exceeds `small_table_threshold`, degrading to windowed compare MUST escalate to
        # `needs_weekend_reload` (NEVER silently mark `reconciled`).
        full_table_fallback = False
        if _is_off_window_mutable_table(meta) and meta.estimated_rows < small_table_threshold:
            handled, full_outcome = _reconcile_small_full_table()
            if handled:
                return full_outcome
            full_table_fallback = True
        # CR r4 F1(a): Only use `WHERE updated_at >= ?` when an actual index leads on `updated_at_column`.
        # The 45 unindexed small updated_at tables use indexed PK/`_rowid_` pagination (0 SCAN, §12-7);
        # large unindexed tables (>=20k rows) escalate to `needs_weekend_reload`.
        if meta.updated_at_indexed and meta.updated_at_column:
            upd_col = _safe_ident(meta.updated_at_column)
            cutoff = format_utc_ts(marked_at_utc - timedelta(minutes=DEFAULT_UPDATED_AT_LOOKBACK_MINUTES))
            rows = _paginate_indexed_range_d1(
                guarded_d1=guarded_d1,
                meta=meta,
                range_col=upd_col,
                cutoff_val=cutoff,
                page_size=page_size,
                index_columns=meta.updated_at_index_columns or None,
                index_descs=meta.updated_at_index_descs or None,
                index_unique=meta.updated_at_index_unique,
            )
            if rows:
                try:
                    pg_upsert_rows(
                        pg_conn,
                        schema=learning_schema,
                        table=safe_table,
                        pk_columns=meta.pk_columns,
                        columns=meta.all_columns,
                        rows=rows,
                    )
                except Exception as exc:
                    if _safe_sqlstate_class(exc) == "pg_P0001":
                        _safe_rollback(pg_conn)
                        return "needs_weekend_reload"
                    raise
            if full_table_fallback:
                logger.warning(
                    "[pg_mirror.catchup] small_table_full_compare_fallback_needs_weekend_reload table=%s threshold=%d",
                    safe_table,
                    small_table_threshold,
                )
                return "needs_weekend_reload"
            if _is_off_window_mutable_table(meta) and not allow_off_window_reconciled:
                logger.warning(
                    "[pg_mirror.catchup] off_window_table_unscoped_needs_weekend_reload table=%s",
                    safe_table,
                )
                return "needs_weekend_reload"
            return "reconciled"
        if meta.estimated_rows >= small_table_threshold:
            logger.warning(
                "[pg_mirror.catchup] unindexed_updated_at_large_table_needs_weekend_reload table=%s estimated_rows=%d",
                safe_table,
                meta.estimated_rows,
            )
            return "needs_weekend_reload"
        handled, full_outcome = _reconcile_small_full_table()
        if handled:
            return full_outcome
        logger.warning(
            "[pg_mirror.catchup] unindexed_updated_at_exceeded_threshold_weekend_reload table=%s threshold=%d",
            safe_table,
            small_table_threshold,
        )
        return "needs_weekend_reload"

    # catchup_class == "full"
    # G3 (§11-5 / §12-1): Check whether marker timestamp or `#750` weekly diff range falls
    # outside this table's bounded `window_days` from S1-0 overrides BEFORE touching PG!
    if meta.keyrange_column and meta.keyrange_mode != "cohort_keyrange" and meta.keyrange_window_days and meta.keyrange_window_days > 0:
        is_ts = meta.keyrange_mode == "timestamp_lookback"
        now_u = now_utc.astimezone(timezone.utc)
        marked_u = marked_at_utc.astimezone(timezone.utc)
        window_start_dt = now_u - timedelta(days=meta.keyrange_window_days)
        window_start_str = format_utc_ts(window_start_dt) if is_ts else window_start_dt.strftime("%Y-%m-%d")
        marked_str = format_utc_ts(marked_u) if is_ts else marked_u.strftime("%Y-%m-%d")

        if marked_u < window_start_dt or marked_str < window_start_str:
            logger.warning(
                "[pg_mirror.catchup] marker_outside_keyrange_window table=%s window_days=%d",
                safe_table,
                meta.keyrange_window_days,
            )
            return "needs_weekend_reload"

        if diff_date_range is not None and diff_date_range[0]:
            min_diff = diff_date_range[0][:19] if is_ts else diff_date_range[0][:10]
            if min_diff < window_start_str:
                logger.warning(
                    "[pg_mirror.catchup] diff_range_outside_keyrange_window table=%s window_days=%d",
                    safe_table,
                    meta.keyrange_window_days,
                )
                return "needs_weekend_reload"

        # CR r5 F2 & CR r7 F2: Medium/small tables with pre-registered keyrange override (e.g. `s12_replay_trade_outcomes`
        # at 16,587 rows, `allocator_ev_feature_snapshots` <20k) reconcile FULL table while `< 20,000` rows so
        # out-of-window rows are repaired completely! Once actual rows >= `small_table_threshold`, degrading from
        # full-table compare to bounded-window compare MUST escalate to `needs_weekend_reload` (NEVER silently `reconciled`).
        full_table_fallback = False
        if meta.estimated_rows < small_table_threshold and diff_date_range is None:
            handled, full_outcome = _reconcile_small_full_table()
            if handled:
                return full_outcome
            full_table_fallback = True

        # Anchor query cutoff from the marker's own timestamp (clamped <= now_utc, §12-1).
        anchor_dt = min(marked_u, now_u)
        branches = _build_keyrange_branches(meta, anchor_dt)
        if branches is not None:
            for d1_prefix, d1_prefix_params, pg_where, pg_params, range_col, cutoff in branches:
                # G6 (§12-9): Take PG PK snapshot BEFORE reading D1 so rows dual-written during
                # D1 pagination are NEVER in `pg_pks_before - d1_pks`!
                pg_pks_before = pg_fetch_pks_where(
                    pg_conn,
                    schema=learning_schema,
                    table=safe_table,
                    pk_columns=meta.pk_columns,
                    where_sql=pg_where,
                    params=pg_params,
                )
                branch_rows = _paginate_indexed_range_d1(
                    guarded_d1=guarded_d1,
                    meta=meta,
                    range_col=range_col,
                    cutoff_val=cutoff,
                    prefix_where_sql=d1_prefix,
                    prefix_params=d1_prefix_params,
                    page_size=page_size,
                    index_columns=meta.keyrange_index_columns or None,
                    index_descs=meta.keyrange_index_descs or None,
                    index_unique=meta.keyrange_index_unique,
                )
                d1_pks = {tuple(r[c] for c in meta.pk_columns) for r in branch_rows}
                if branch_rows:
                    try:
                        pg_upsert_rows(
                            pg_conn,
                            schema=learning_schema,
                            table=safe_table,
                            pk_columns=meta.pk_columns,
                            columns=meta.all_columns,
                            rows=branch_rows,
                        )
                    except Exception as exc:
                        if _safe_sqlstate_class(exc) == "pg_P0001":
                            _safe_rollback(pg_conn)
                            return "needs_weekend_reload"
                        raise
                for stale_pk in pg_pks_before - d1_pks:
                    pk_map = dict(zip(meta.pk_columns, stale_pk))
                    # G6 extra safety: confirm row is still absent in D1 before deleting from PG.
                    if not _d1_pk_exists(guarded_d1, meta, pk_map):
                        try:
                            pg_delete_by_pk(
                                pg_conn,
                                schema=learning_schema,
                                table=safe_table,
                                pk_columns=meta.pk_columns,
                                pk_values=pk_map,
                            )
                        except Exception as exc:
                            if _safe_sqlstate_class(exc) == "pg_P0001":
                                _safe_rollback(pg_conn)
                                return "needs_weekend_reload"
                            raise
            if full_table_fallback:
                logger.warning(
                    "[pg_mirror.catchup] small_table_full_compare_fallback_needs_weekend_reload table=%s threshold=%d",
                    safe_table,
                    small_table_threshold,
                )
                return "needs_weekend_reload"
            # CR r5 F2 (§15-2) & CR r6 S7: Unscoped `table_dirty` on an off-window-mutable table (cold archive,
            # historical rebuild/relabel) repairs the hot window above, then STILL returns
            # `needs_weekend_reload` so out-of-window mutations are NEVER silently marked `reconciled`!
            if _is_off_window_mutable_table(meta) and not allow_off_window_reconciled:
                logger.warning(
                    "[pg_mirror.catchup] off_window_table_unscoped_needs_weekend_reload table=%s",
                    safe_table,
                )
                return "needs_weekend_reload"
            return "reconciled"

    if meta.keyrange_mode == "cohort_keyrange":
        logger.warning(
            "[pg_mirror.catchup] cohort_keyrange_needs_weekend_reload table=%s",
            safe_table,
        )
        return "needs_weekend_reload"

    if meta.estimated_rows >= small_table_threshold:
        logger.warning(
            "[pg_mirror.catchup] full_large_table_needs_weekend_reload table=%s estimated_rows=%d",
            safe_table,
            meta.estimated_rows,
        )
        return "needs_weekend_reload"

    # G5 (§12-7) + G6 (§12-9) + F4 (§15-5): Paginate full table without keyrange at 1,000 rows/page.
    handled, full_outcome = _reconcile_small_full_table()
    if handled:
        return full_outcome
    logger.warning(
        "[pg_mirror.catchup] small_table_exceeded_threshold table=%s threshold=%d",
        safe_table,
        small_table_threshold,
    )
    return "needs_weekend_reload"


# ── Core catch-up execution engine ────────────────────────────────────────────
def run_catchup(
    *,
    outbox_store: OutboxStore,
    apply_fn: ApplyFn,
    hmac_keys: Sequence[bytes | str | None] | None,
    pg_conn: Any | None = None,
    learning_reader: LearningD1ReaderProtocol | None = None,
    table_catalog: Mapping[str, TableCatchupMeta] | None = None,
    learning_schema: str = "learning",
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
    now_utc: datetime | None = None,
    max_batch: int = 100,
    max_attempts: int = DEFAULT_MAX_REPLAY_ATTEMPTS,
    retry_backoff_seconds: Sequence[int] = DEFAULT_RETRY_BACKOFF_SECONDS,
    queue_max_attempts: int = DEFAULT_QUEUE_MAX_ATTEMPTS,
    queue_retry_backoff_seconds: Sequence[int] = DEFAULT_QUEUE_RETRY_BACKOFF_SECONDS,
    max_rows_read_per_run: int = DEFAULT_MAX_ROWS_READ_PER_RUN,
    large_table_solo_max_rows_read: int = DEFAULT_LARGE_TABLE_SOLO_MAX_ROWS_READ,
    slow_query_threshold_sec: float = DEFAULT_SLOW_QUERY_THRESHOLD_SEC,
    slow_query_cooldown_sec: float = DEFAULT_SLOW_QUERY_COOLDOWN_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    small_table_page_size: int = DEFAULT_SMALL_TABLE_PAGE_SIZE,
    header_retention_days: int = OUTBOX_HEADER_RETENTION_DAYS,
    poison_parts_max_days: int = POISON_PARTS_MAX_RETENTION_DAYS,
    pg_applied_flush_retention_days: int = PG_APPLIED_FLUSH_RETENTION_DAYS,
    parts_in_progress_grace_seconds: int = DEFAULT_PARTS_IN_PROGRESS_GRACE_SECONDS,
    inflight_timeout_overrides: Mapping[str, int] | None = None,
    advisory_lock_key: int | None = CATCHUP_ADVISORY_LOCK_KEY,
    advisory_lock_acquire: Callable[[int], bool] | None = None,
    advisory_lock_release: Callable[[int], None] | None = None,
    skip_advisory_lock: bool = False,
    read_holiday: Callable[[str], str | None] | None = None,
    read_routing_kv: Callable[[str], Any] | None = None,
    is_reload_in_progress: Callable[[], bool] | None = None,
    read_reload_lease: Callable[[str], str | None] | None = None,
) -> CatchupRunResult:
    """Execute one bounded catch-up pass returning structured `CatchupRunResult`."""
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)
    now_str = format_utc_ts(now)
    result = CatchupRunResult()
    catalog = table_catalog or {}
    normalized_keys = normalize_hmac_keys(hmac_keys)
    poison_origin_map: dict[str, str] = {}

    # SPEC §14-7: Read `db:routing:v1:learning` at the start of every pass (fail-closed!).
    #   - `d1_only` (or absent): keep outbox intact, 0 D1 reads, 0 PG writes -> `skipped_routing_off`.
    #   - KV read failure: do nothing, 0 D1 reads, 0 PG writes -> `failed` (`routing_kv_read_failed`) to alert.
    #   - `dual_write_read_d1`: proceed normally.
    try:
        routing_mode = _read_learning_routing_mode(read_routing_kv)
    except Exception as exc:
        result.status = "failed"
        result.error_class = "routing_kv_read_failed"
        result.exit_code = 1
        logger.error(
            "[pg_mirror.catchup] routing_kv_read_failed error_type=%s",
            type(exc).__name__,
        )
        return result
    if routing_mode != DUAL_WRITE_MODE:
        result.status = "skipped_routing_off"
        result.error_class = "none"
        result.exit_code = 0
        result.pending_remaining = outbox_store.count_pending()
        logger.info("[pg_mirror.catchup] skipped_routing_off routing_mode=%s", routing_mode)
        return result

    # SPEC §13-5: If gap reload lease is explicitly active (and caller is NOT gap reload's internal
    # tail pass with `skip_advisory_lock=True`), yield cleanly without raising.
    if (
        not skip_advisory_lock
        and (is_reload_in_progress is not None or read_reload_lease is not None)
        and _check_reload_lease(
            is_reload_in_progress=is_reload_in_progress,
            read_reload_lease=read_reload_lease,
        )
    ):
        result.status = "skipped_reload_in_progress"
        result.error_class = "none"
        result.exit_code = 0
        result.pending_remaining = outbox_store.count_pending()
        logger.info("[pg_mirror.catchup] skipped_reload_in_progress lease_active=1")
        return result

    # Advisory lock guard to prevent overlapping catch-up / gap-reload invocations (CR r2 Sugg 2, SPEC §13-5).
    # Internal tail passes called by gap reload while holding lock 5810014 pass `skip_advisory_lock=True`.
    lock_held = False
    if not skip_advisory_lock and advisory_lock_key is not None:
        if advisory_lock_acquire is not None:
            if not advisory_lock_acquire(advisory_lock_key):
                reload_active = _check_reload_lease(
                    is_reload_in_progress=is_reload_in_progress,
                    read_reload_lease=read_reload_lease,
                )
                result.status = "skipped_reload_in_progress" if reload_active else "skipped_locked"
                result.error_class = "none"
                result.exit_code = 0
                result.pending_remaining = outbox_store.count_pending()
                logger.info("[pg_mirror.catchup] %s lock_key=%d", result.status, advisory_lock_key)
                return result
            lock_held = True
        elif pg_conn is not None:
            proceed, lock_held = _pg_try_advisory_lock(pg_conn, advisory_lock_key)
            if not proceed:
                reload_active = _check_reload_lease(
                    is_reload_in_progress=is_reload_in_progress,
                    read_reload_lease=read_reload_lease,
                )
                result.status = "skipped_reload_in_progress" if reload_active else "skipped_locked"
                result.error_class = "none"
                result.exit_code = 0
                result.pending_remaining = outbox_store.count_pending()
                logger.info("[pg_mirror.catchup] %s lock_key=%d", result.status, advisory_lock_key)
                return result

    try:
        return _run_catchup_locked(
            outbox_store=outbox_store,
            apply_fn=apply_fn,
            normalized_keys=normalized_keys,
            pg_conn=pg_conn,
            learning_reader=learning_reader,
            catalog=catalog,
            learning_schema=learning_schema,
            mirror_schema=mirror_schema,
            now=now,
            now_str=now_str,
            result=result,
            poison_origin_map=poison_origin_map,
            max_batch=max_batch,
            max_attempts=max_attempts,
            retry_backoff_seconds=retry_backoff_seconds,
            queue_max_attempts=max(1, int(queue_max_attempts)),
            queue_retry_backoff_seconds=queue_retry_backoff_seconds,
            max_rows_read_per_run=max_rows_read_per_run,
            large_table_solo_max_rows_read=large_table_solo_max_rows_read,
            slow_query_threshold_sec=slow_query_threshold_sec,
            slow_query_cooldown_sec=slow_query_cooldown_sec,
            sleep_fn=sleep_fn,
            small_table_threshold=small_table_threshold,
            small_table_page_size=small_table_page_size,
            header_retention_days=header_retention_days,
            poison_parts_max_days=poison_parts_max_days,
            pg_applied_flush_retention_days=pg_applied_flush_retention_days,
            parts_in_progress_grace_seconds=parts_in_progress_grace_seconds,
            inflight_timeout_overrides=inflight_timeout_overrides,
            read_holiday=read_holiday,
        )
    finally:
        if lock_held and advisory_lock_key is not None:
            if advisory_lock_release is not None:
                advisory_lock_release(advisory_lock_key)
            else:
                _pg_advisory_unlock(pg_conn, advisory_lock_key)


def _record_rq_retry_attempt(
    outbox_store: OutboxStore,
    qid: Any,
    table_name: str,
    err_class: str,
    now_str: str,
) -> int:
    """Persist transient retry counter for a `reconcile_queue_v1` row without polluting `pending` (G7)."""
    tracker_fid = f"{RQ_RETRY_TRACKER_PREFIX}{qid}"
    existing = outbox_store.get(tracker_fid)
    if existing is None:
        enqueue_outbox_entry(
            outbox_store,
            flush_id=tracker_fid,
            source="controller:catchup",
            kind="table_dirty",
            tables=[table_name],
            entry_count=1,
            error_class=err_class,
            created_at=now_str,
        )
        outbox_store.mark(
            tracker_fid,
            state="dirty_recorded",
            error_class=err_class,
            attempts=1,
            last_attempt_at=now_str,
        )
        return 1
    next_attempts = existing.attempts + 1
    outbox_store.mark(
        tracker_fid,
        state="dirty_recorded",
        error_class=err_class,
        attempts=next_attempts,
        last_attempt_at=now_str,
    )
    return next_attempts


def _run_catchup_locked(
    *,
    outbox_store: OutboxStore,
    apply_fn: ApplyFn,
    normalized_keys: tuple[bytes, ...],
    pg_conn: Any | None,
    learning_reader: LearningD1ReaderProtocol | None,
    catalog: Mapping[str, TableCatchupMeta],
    learning_schema: str,
    mirror_schema: str,
    now: datetime,
    now_str: str,
    result: CatchupRunResult,
    poison_origin_map: dict[str, str],
    max_batch: int,
    max_attempts: int,
    retry_backoff_seconds: Sequence[int],
    queue_max_attempts: int,
    queue_retry_backoff_seconds: Sequence[int],
    max_rows_read_per_run: int,
    large_table_solo_max_rows_read: int,
    slow_query_threshold_sec: float,
    slow_query_cooldown_sec: float,
    sleep_fn: Callable[[float], None],
    small_table_threshold: int,
    small_table_page_size: int,
    header_retention_days: int,
    poison_parts_max_days: int,
    pg_applied_flush_retention_days: int,
    parts_in_progress_grace_seconds: int,
    inflight_timeout_overrides: Mapping[str, int] | None,
    read_holiday: Callable[[str], str | None] | None = None,
) -> CatchupRunResult:
    # ── Step 0: Retention purge (F1, F2) ──────────────────────────────────────
    purge_stats = outbox_store.purge(
        now,
        header_retention_days=header_retention_days,
        poison_parts_max_days=poison_parts_max_days,
    )
    result.purged_parts = purge_stats.parts_deleted
    result.purged_headers = purge_stats.headers_deleted
    if pg_conn is not None:
        try:
            result.purged_pg_flushes = purge_pg_applied_flushes(
                pg_conn,
                now,
                retention_days=pg_applied_flush_retention_days,
                schema=mirror_schema,
            )
        except Exception as exc:
            # F2: Always rollback an aborted PG transaction so Step 2/3 can proceed cleanly!
            _safe_rollback(pg_conn)
            logger.warning(
                "[pg_mirror.catchup] pg_applied_flush_purge_failed error_class=%s",
                _safe_sqlstate_class(exc),
            )

    # ── Step 1: Payload replay (PG-only, runs in all hours) ───────────────────
    payload_entries = outbox_store.list_pending(limit=max_batch, kind="payload")
    for entry in payload_entries:
        # F6: Individually quarantine malformed rows without crashing the batch.
        if entry.malformed_reason is not None:
            outbox_store.mark(
                entry.flush_id,
                state="poison",
                error_class=entry.malformed_reason,
                attempts=entry.attempts + 1,
                last_attempt_at=now_str,
            )
            result.poisoned += 1
            _enqueue_poison_reconcile(outbox_store, entry, now_str, poison_origin_map)
            logger.error(
                "[pg_mirror.catchup] malformed_outbox_row_poisoned reason=%s tables=%d",
                entry.malformed_reason,
                len(entry.tables),
            )
            continue

        if not _backoff_ready(entry, now, retry_backoff_seconds):
            continue

        parts = outbox_store.get_parts(entry.flush_id)

        # F5: Header is written before parts; wait up to 5 minutes before poisoning incomplete parts.
        if entry.payload_parts > 0 and len(parts) < entry.payload_parts:
            created_dt = parse_utc_ts(entry.created_at)
            age_sec = (now - created_dt).total_seconds() if created_dt is not None else float(parts_in_progress_grace_seconds)
            if age_sec < parts_in_progress_grace_seconds:
                result.parts_in_progress_skipped += 1
                logger.info(
                    "[pg_mirror.catchup] payload_parts_in_progress_skip flush_id=%s expected=%d actual=%d",
                    entry.flush_id,
                    entry.payload_parts,
                    len(parts),
                )
                continue
            outbox_store.mark(
                entry.flush_id,
                state="poison",
                error_class="incomplete_parts",
                attempts=entry.attempts + 1,
                last_attempt_at=now_str,
            )
            result.poisoned += 1
            _enqueue_poison_reconcile(outbox_store, entry, now_str, poison_origin_map)
            logger.error(
                "[pg_mirror.catchup] payload_incomplete_parts_poisoned flush_id=%s expected=%d actual=%d tables=%d",
                entry.flush_id,
                entry.payload_parts,
                len(parts),
                len(entry.tables),
            )
            continue

        # Fail-closed MAC verification via S1-3 `pg_mirror.mac` (F5, F6).
        mac_ok, mac_reason = verify_outbox_payload_mac(normalized_keys, entry.flush_id, parts, entry.payload_mac)
        if not mac_ok:
            outbox_store.mark(
                entry.flush_id,
                state="poison",
                error_class="mac_mismatch",
                attempts=entry.attempts + 1,
                last_attempt_at=now_str,
            )
            result.mac_mismatches += 1
            result.poisoned += 1
            # F5: Always enqueue table_dirty reconcile when a payload is poisoned.
            _enqueue_poison_reconcile(outbox_store, entry, now_str, poison_origin_map)
            logger.error(
                "[pg_mirror.catchup] payload_mac_rejected flush_id=%s reason=%s tables=%d",
                entry.flush_id,
                mac_reason,
                len(entry.tables),
            )
            continue

        # Parse verified payload JSON.
        try:
            payload_obj = json.loads("".join(parts))
            if not isinstance(payload_obj, dict):
                raise ValueError("payload_not_object")
        except Exception:
            outbox_store.mark(
                entry.flush_id,
                state="poison",
                error_class="payload_json_invalid",
                attempts=entry.attempts + 1,
                last_attempt_at=now_str,
            )
            result.poisoned += 1
            # F5: Always enqueue table_dirty reconcile for corrupted JSON payloads.
            _enqueue_poison_reconcile(outbox_store, entry, now_str, poison_origin_map)
            logger.error("[pg_mirror.catchup] payload_json_invalid flush_id=%s tables=%d", entry.flush_id, len(entry.tables))
            continue

        # Call S1-3 apply() contract (accepts both ApplyResult and Mapping).
        try:
            raw_apply_res = apply_fn(payload_obj)
            apply_status, apply_err_class = _normalize_apply_response(raw_apply_res)
        except Exception as exc:
            _safe_rollback(pg_conn)
            apply_status = "failed"
            apply_err_class = _safe_sqlstate_class(exc)

        if apply_status in ("applied", "duplicate"):
            outbox_store.mark(
                entry.flush_id,
                state="applied",
                attempts=entry.attempts + 1,
                last_attempt_at=now_str,
                resolved_at=now_str,
                delete_parts=True,
            )
            # G9 (§12-4) + CR r5 F2 (§15-2): Always enqueue table_dirty reconcile after successful replay
            # using the payload's own `created_at`, flagging in-window safety when proven from payload entries.
            _enqueue_post_replay_reconcile(
                outbox_store,
                entry,
                now_str,
                payload_obj=payload_obj,
                catalog=catalog,
                now_utc=now,
            )
            result.replayed += 1
            if apply_status == "duplicate":
                result.replayed_duplicates += 1
            logger.info(
                "[pg_mirror.catchup] payload_replayed flush_id=%s status=%s tables=%d",
                entry.flush_id,
                apply_status,
                len(entry.tables),
            )
        else:
            next_attempts = entry.attempts + 1
            if next_attempts >= max_attempts:
                outbox_store.mark(
                    entry.flush_id,
                    state="poison",
                    error_class=apply_err_class,
                    attempts=next_attempts,
                    last_attempt_at=now_str,
                )
                result.poisoned += 1
                _enqueue_poison_reconcile(outbox_store, entry, now_str, poison_origin_map)
                logger.error(
                    "[pg_mirror.catchup] payload_poisoned flush_id=%s attempts=%d error_class=%s tables=%d",
                    entry.flush_id,
                    next_attempts,
                    apply_err_class,
                    len(entry.tables),
                )
            else:
                outbox_store.mark(
                    entry.flush_id,
                    error_class=apply_err_class,
                    attempts=next_attempts,
                    last_attempt_at=now_str,
                )
                result.replay_retries_scheduled += 1
                logger.warning(
                    "[pg_mirror.catchup] payload_retry_scheduled flush_id=%s attempts=%d error_class=%s",
                    entry.flush_id,
                    next_attempts,
                    apply_err_class,
                )

    # ── Trading hours gate: never read learning D1 during 06:30-13:30 TW trading days (SPEC §13-4) ──
    if is_tw_trading_hours(now, read_holiday=read_holiday):
        result.trading_hours_deferred = True
        result.pending_remaining = outbox_store.count_pending()
        logger.info(
            "[pg_mirror.catchup] trading_hours_d1_reads_deferred replayed=%d pending=%d",
            result.replayed,
            result.pending_remaining,
        )
        return result

    if learning_reader is None or pg_conn is None:
        result.pending_remaining = outbox_store.count_pending()
        return result

    guarded_d1 = GuardedD1Reader(
        reader=learning_reader,
        max_rows_read_per_run=max_rows_read_per_run,
        slow_query_threshold_sec=slow_query_threshold_sec,
        slow_query_cooldown_sec=slow_query_cooldown_sec,
        sleep_fn=sleep_fn,
    )
    extra_solo_rows_read = 0
    solo_pass_used = False
    window_est_cache: dict[tuple[str, str], int] = {}
    solo_trigger_rows = max(1, int(max_rows_read_per_run * SOLO_LARGE_TRIGGER_RATIO))
    solo_cap = max(max_rows_read_per_run, int(large_table_solo_max_rows_read))

    def _is_large_window_table(
        meta: TableCatchupMeta,
        marked_dt: datetime,
        *,
        explicit_date_scope: tuple[str, str, str] | None = None,
    ) -> bool:
        nonlocal extra_solo_rows_read
        if explicit_date_scope is None and (
            not meta.keyrange_column or meta.keyrange_mode == "cohort_keyrange" or not meta.keyrange_window_days
        ):
            return False
        anchor_dt = min(marked_dt.astimezone(timezone.utc), now)
        est, probe_rr = _estimate_table_window_rows(
            pg_conn=pg_conn,
            learning_reader=learning_reader,
            learning_schema=learning_schema,
            meta=meta,
            anchor_dt=anchor_dt,
            solo_trigger_rows=solo_trigger_rows,
            cache=window_est_cache,
            explicit_date_scope=explicit_date_scope,
        )
        if probe_rr > 0:
            guarded_d1.total_rows_read += probe_rr
        return est >= solo_trigger_rows

    def _run_solo_large_reconcile(
        *,
        meta: TableCatchupMeta,
        marked_dt: datetime,
        diff_date_range: tuple[str | None, str | None] | None = None,
        allow_off_window_reconciled: bool = False,
        explicit_date_scope: tuple[str, str, str] | None = None,
    ) -> tuple[str, str | None]:
        """Shared dedicated solo-pass executor for BOTH Step 2b and Step 3 (CR r5 F1, SPEC §14-10).

        Returns `(outcome, transient_err_class)` where `outcome` is one of:
          - `'reconciled'`
          - `'needs_weekend_reload'`
          - `'transient_error'`
        Re-raises `D1OverloadStopError` / `D1RateLimit429Error` immediately.
        """
        nonlocal extra_solo_rows_read, solo_pass_used
        solo_pass_used = True
        solo_guarded = GuardedD1Reader(
            reader=learning_reader,
            max_rows_read_per_run=solo_cap,
            slow_query_threshold_sec=slow_query_threshold_sec,
            slow_query_cooldown_sec=slow_query_cooldown_sec,
            sleep_fn=sleep_fn,
        )
        try:
            if explicit_date_scope is not None:
                d_col, d_min, d_max = explicit_date_scope
                out = _reconcile_explicit_date_range(
                    guarded_d1=solo_guarded,
                    pg_conn=pg_conn,
                    learning_schema=learning_schema,
                    meta=meta,
                    date_col=d_col,
                    min_date=d_min,
                    max_date=d_max,
                )
            else:
                out = _reconcile_table_dirty(
                    guarded_d1=solo_guarded,
                    pg_conn=pg_conn,
                    learning_schema=learning_schema,
                    meta=meta,
                    marked_at_utc=marked_dt,
                    now_utc=now,
                    small_table_page_size=small_table_page_size,
                    small_table_threshold=small_table_threshold,
                    diff_date_range=diff_date_range,
                    allow_off_window_reconciled=allow_off_window_reconciled,
                )
            extra_solo_rows_read += solo_guarded.total_rows_read
            return out, None
        except D1OverloadStopError:
            extra_solo_rows_read += solo_guarded.total_rows_read
            raise
        except RowsReadCircuitBreakerError:
            _safe_rollback(pg_conn)
            extra_solo_rows_read += solo_guarded.total_rows_read
            return "needs_weekend_reload", "rows_read_breaker"
        except ExplainGateError as exc:
            _safe_rollback(pg_conn)
            extra_solo_rows_read += solo_guarded.total_rows_read
            result.isolated_errors += 1
            return "needs_weekend_reload", exc.error_class
        except Exception as exc:
            _safe_rollback(pg_conn)
            extra_solo_rows_read += solo_guarded.total_rows_read
            err_cls = _safe_sqlstate_class(exc)
            if err_cls == "pg_P0001":
                return "needs_weekend_reload", err_cls
            result.isolated_errors += 1
            return "transient_error", err_cls

    def _record_outbox_weekend_reload(
        entry: OutboxEntry,
        tables: Sequence[str],
        *,
        reason: str,
        next_attempts: int,
    ) -> None:
        """Mark outbox terminal `needs_weekend_reload` AND mirror to `sv_mirror.reconcile_queue_v1` (SPEC §15-3 F5, S4)."""
        for t in tables:
            if t not in result.weekend_reload_required_tables:
                result.weekend_reload_required_tables.append(t)
            pg_record_weekend_reload(
                pg_conn,
                table_name=t,
                reason=reason,
                enqueued_at=now_str,
                outbox_flush_id=entry.flush_id,
                mirror_schema=mirror_schema,
            )
        outbox_store.mark(
            entry.flush_id,
            state="dirty_recorded",
            error_class="needs_weekend_reload",
            attempts=next_attempts,
            last_attempt_at=now_str,
            resolved_at=now_str,
        )

    try:
        # ── Step 2a: Outbox `kind='key_dirty'` (G7 backoff + 5-attempt escalation + F5 + S4) ─
        key_candidates = outbox_store.list_pending(limit=max_batch * 2, kind="key_dirty")
        key_ready = [e for e in key_candidates if _backoff_ready(e, now, queue_retry_backoff_seconds)][:max_batch]
        for entry in key_ready:
            if entry.malformed_reason is not None:
                outbox_store.mark(
                    entry.flush_id,
                    state="poison",
                    error_class=entry.malformed_reason,
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                )
                result.poisoned += 1
                continue

            unknown_tables: list[str] = []
            isolated_err_class: str | None = None
            deterministic_weekend = False
            failed_tables: list[str] = []
            for key_item in entry.keys or []:
                tname = str(key_item.get("table") or "")
                pk_map = key_item.get("pk")
                meta = catalog.get(tname)
                if not meta:
                    if tname not in unknown_tables:
                        unknown_tables.append(tname)
                    continue
                if not isinstance(pk_map, Mapping):
                    isolated_err_class = "invalid_key_dirty_pk"
                    deterministic_weekend = True
                    if tname not in failed_tables:
                        failed_tables.append(tname)
                    continue
                try:
                    _reconcile_single_key(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        pk_dict=pk_map,
                    )
                except D1OverloadStopError:
                    raise
                except RowsReadCircuitBreakerError as exc:
                    if exc.breaker_scope == "run_cap":
                        _safe_rollback(pg_conn)
                        next_att = entry.attempts + 1
                        if next_att >= queue_max_attempts:
                            _record_outbox_weekend_reload(
                                entry,
                                failed_tables or [tname],
                                reason="rows_read_breaker",
                                next_attempts=next_att,
                            )
                        else:
                            outbox_store.mark(
                                entry.flush_id,
                                error_class="rows_read_breaker",
                                attempts=next_att,
                                last_attempt_at=now_str,
                            )
                        raise
                    _safe_rollback(pg_conn)
                    isolated_err_class = "needs_weekend_reload"
                    deterministic_weekend = True
                    if tname not in failed_tables:
                        failed_tables.append(tname)
                except ExplainGateError as exc:
                    _safe_rollback(pg_conn)
                    isolated_err_class = exc.error_class
                    deterministic_weekend = True
                    result.isolated_errors += 1
                    if tname not in failed_tables:
                        failed_tables.append(tname)
                    logger.error("[pg_mirror.catchup] key_dirty_explain_isolated flush_id=%s table=%s", entry.flush_id, tname)
                except Exception as exc:
                    _safe_rollback(pg_conn)
                    isolated_err_class = _safe_sqlstate_class(exc)
                    if isolated_err_class == "pg_P0001":
                        deterministic_weekend = True
                    else:
                        result.isolated_errors += 1
                    if tname not in failed_tables:
                        failed_tables.append(tname)
                    logger.error(
                        "[pg_mirror.catchup] key_dirty_pg_isolated flush_id=%s table=%s error_class=%s",
                        entry.flush_id,
                        tname,
                        isolated_err_class,
                    )

            if unknown_tables and isolated_err_class is None:
                outbox_store.mark(
                    entry.flush_id,
                    state="quarantined_unknown_table",
                    error_class="unknown_table",
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                    delete_parts=True,
                )
                result.quarantined_unknown_tables += 1
                logger.error(
                    "[pg_mirror.catchup] quarantined_unknown_table flush_id=%s kind=key_dirty tables=%s",
                    entry.flush_id,
                    unknown_tables,
                )
            elif isolated_err_class is not None:
                next_attempts = entry.attempts + 1
                if deterministic_weekend or next_attempts >= queue_max_attempts:
                    # F5 + S4: Always mark outbox `error_class='needs_weekend_reload'` (protected from 30d purge)
                    # AND mirror root-cause reason into `sv_mirror.reconcile_queue_v1` (single source of truth).
                    _record_outbox_weekend_reload(
                        entry,
                        failed_tables or entry.tables,
                        reason=isolated_err_class,
                        next_attempts=next_attempts,
                    )
                else:
                    # G7 (§12-8): Keep pending with exponential backoff; fresh 0-attempt items run first.
                    outbox_store.mark(
                        entry.flush_id,
                        error_class=isolated_err_class,
                        attempts=next_attempts,
                        last_attempt_at=now_str,
                    )
            else:
                outbox_store.mark(
                    entry.flush_id,
                    state="reconciled",
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                    delete_parts=True,
                )
                result.reconciled += 1
                logger.info("[pg_mirror.catchup] key_dirty_reconciled flush_id=%s keys=%d", entry.flush_id, len(entry.keys or []))

        # ── Step 2b: PG `sv_mirror.reconcile_queue_v1` (F1 shared solo pass, F2 scoped UPDATE/DELETE, G3/G5/G7/G8) ─
        raw_queue_items = pg_fetch_pending_reconcile_queue(pg_conn, mirror_schema=mirror_schema, limit=max_batch * 2)
        ready_queue_items: list[tuple[int, dict[str, Any]]] = []
        for q_item in raw_queue_items:
            tracker = outbox_store.get(f"{RQ_RETRY_TRACKER_PREFIX}{q_item['id']}")
            if tracker is not None and not _backoff_ready(tracker, now, queue_retry_backoff_seconds):
                continue
            ready_queue_items.append((tracker.attempts if tracker is not None else 0, q_item))
        ready_queue_items.sort(key=lambda pair: (pair[0], pair[1]["id"]))

        for _prev_attempts, q_item in ready_queue_items[:max_batch]:
            qid = q_item["id"]
            tname = q_item["table_name"]
            meta = catalog.get(tname)
            key_obj = q_item["key"]
            if not meta:
                pg_mark_reconcile_queue_state(pg_conn, [qid], state="ignored", mirror_schema=mirror_schema)
                result.quarantined_unknown_tables += 1
                logger.error(
                    "[pg_mirror.catchup] quarantined_unknown_table queue_id=%s table=%s",
                    qid,
                    tname,
                )
                continue

            # F2 (§15-2): Unbounded UPDATE/DELETE enqueued in reconcile_queue_v1 -> immediately `needs_weekend_reload`.
            if isinstance(key_obj, Mapping) and key_obj.get("unbounded") is True:
                pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                if tname not in result.weekend_reload_required_tables:
                    result.weekend_reload_required_tables.append(tname)
                continue

            try:
                # 1. Explicit single-PK dict
                if isinstance(key_obj, Mapping) and all(pk in key_obj for pk in meta.pk_columns):
                    _reconcile_single_key(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        pk_dict=key_obj,
                    )
                    pg_mark_reconcile_queue_state(pg_conn, [qid], state="reconciled", mirror_schema=mirror_schema)
                    result.reconcile_queue_processed += 1
                    continue

                # 2. F2 (§15-2): Explicit `pk_batch` (<= 250 PKs, e.g. retention cold-archive DELETE / UPDATE)
                if isinstance(key_obj, Mapping) and isinstance(key_obj.get("pk_batch"), list):
                    pk_outcome = _reconcile_pk_batch(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        pk_batch=key_obj["pk_batch"],
                    )
                    if pk_outcome == "reconciled":
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="reconciled", mirror_schema=mirror_schema)
                        result.reconcile_queue_processed += 1
                    else:
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                        if tname not in result.weekend_reload_required_tables:
                            result.weekend_reload_required_tables.append(tname)
                    continue

                # 3. F2 (§15-2): Explicit bounded `[min_date, max_date]` UPDATE/DELETE scope from `apply.py`
                if (
                    isinstance(key_obj, Mapping)
                    and key_obj.get("op") in ("update", "delete")
                    and isinstance(key_obj.get("date_col"), str)
                    and isinstance(key_obj.get("min_date"), str)
                    and isinstance(key_obj.get("max_date"), str)
                ):
                    date_col = str(key_obj["date_col"]).strip()
                    min_d = str(key_obj["min_date"]).strip()
                    max_d = str(key_obj["max_date"]).strip()
                    range_outcome = _reconcile_explicit_date_range(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        date_col=date_col,
                        min_date=min_d,
                        max_date=max_d,
                    )
                    if range_outcome == "reconciled":
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="reconciled", mirror_schema=mirror_schema)
                        result.reconcile_queue_processed += 1
                    else:
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                        if tname not in result.weekend_reload_required_tables:
                            result.weekend_reload_required_tables.append(tname)
                    continue

                # 4. Table-level reconcile_queue_v1 entry — shared F1 dynamic large-window solo pass
                #    + Card #904 (PR #748 S1 + PR #750 S3) bounded parity date-range reconciliation!
                enqueued_dt = parse_utc_ts(q_item.get("enqueued_at")) or now
                diff_range = _extract_diff_date_range(key_obj, q_item.get("reason") or "")
                in_window_scoped, explicit_scope = _resolve_in_window_diff_scope(meta, key_obj, diff_range, now)
                is_large = _is_large_window_table(meta, enqueued_dt, explicit_date_scope=explicit_scope)
                if is_large:
                    if guarded_d1.total_rows_read > 0 or extra_solo_rows_read > 0:
                        logger.info(
                            "[pg_mirror.catchup] rq_large_table_deferred_for_solo_pass queue_id=%s table=%s",
                            qid,
                            tname,
                        )
                        continue
                    solo_outcome, solo_err = _run_solo_large_reconcile(
                        meta=meta,
                        marked_dt=enqueued_dt,
                        diff_date_range=diff_range,
                        allow_off_window_reconciled=in_window_scoped,
                        explicit_date_scope=explicit_scope,
                    )
                    if solo_outcome == "reconciled":
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="reconciled", mirror_schema=mirror_schema)
                        result.reconcile_queue_processed += 1
                    elif solo_outcome == "needs_weekend_reload":
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                        if tname not in result.weekend_reload_required_tables:
                            result.weekend_reload_required_tables.append(tname)
                    else:
                        next_attempts = _record_rq_retry_attempt(
                            outbox_store, qid, tname, solo_err or "pg_transient_error", now_str
                        )
                        if next_attempts >= queue_max_attempts:
                            pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                            if tname not in result.weekend_reload_required_tables:
                                result.weekend_reload_required_tables.append(tname)
                    break

                if explicit_scope is not None:
                    outcome = _reconcile_explicit_date_range(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        date_col=explicit_scope[0],
                        min_date=explicit_scope[1],
                        max_date=explicit_scope[2],
                    )
                else:
                    outcome = _reconcile_table_dirty(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        marked_at_utc=enqueued_dt,
                        now_utc=now,
                        small_table_page_size=small_table_page_size,
                        small_table_threshold=small_table_threshold,
                        diff_date_range=diff_range,
                        allow_off_window_reconciled=in_window_scoped,
                    )
                if outcome == "reconciled":
                    pg_mark_reconcile_queue_state(pg_conn, [qid], state="reconciled", mirror_schema=mirror_schema)
                    result.reconcile_queue_processed += 1
                else:
                    pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                    if tname not in result.weekend_reload_required_tables:
                        result.weekend_reload_required_tables.append(tname)
            except D1OverloadStopError:
                raise
            except RowsReadCircuitBreakerError as exc:
                _safe_rollback(pg_conn)
                if exc.breaker_scope == "run_cap":
                    # CR r5 F1: ALWAYS record attempts on run_cap so this item backs off and NEVER starves smaller tables!
                    next_attempts = _record_rq_retry_attempt(outbox_store, qid, tname, "rows_read_breaker", now_str)
                    if next_attempts >= queue_max_attempts:
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                        if tname not in result.weekend_reload_required_tables:
                            result.weekend_reload_required_tables.append(tname)
                    raise
                pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                if tname not in result.weekend_reload_required_tables:
                    result.weekend_reload_required_tables.append(tname)
            except ExplainGateError:
                _safe_rollback(pg_conn)
                result.isolated_errors += 1
                pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                if tname not in result.weekend_reload_required_tables:
                    result.weekend_reload_required_tables.append(tname)
                logger.error("[pg_mirror.catchup] reconcile_queue_explain_isolated queue_id=%s table=%s", qid, tname)
            except Exception as exc:
                _safe_rollback(pg_conn)
                err_cls = _safe_sqlstate_class(exc)
                if err_cls == "pg_P0001":
                    pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                    if tname not in result.weekend_reload_required_tables:
                        result.weekend_reload_required_tables.append(tname)
                else:
                    result.isolated_errors += 1
                    next_attempts = _record_rq_retry_attempt(outbox_store, qid, tname, err_cls, now_str)
                    if next_attempts >= queue_max_attempts:
                        pg_mark_reconcile_queue_state(pg_conn, [qid], state="needs_weekend_reload", mirror_schema=mirror_schema)
                        if tname not in result.weekend_reload_required_tables:
                            result.weekend_reload_required_tables.append(tname)
                    logger.error(
                        "[pg_mirror.catchup] reconcile_queue_pg_isolated queue_id=%s table=%s attempts=%d error_class=%s",
                        qid,
                        tname,
                        next_attempts,
                        err_cls,
                    )

        # ── Step 3: Outbox `kind='table_dirty'` (F1 dynamic solo pass, F2, F3, F4, F5, G3..G9, F10) ──
        if not solo_pass_used:
            dirty_candidates = outbox_store.list_pending(limit=max_batch * 2, kind="table_dirty")
            dirty_entries = [e for e in dirty_candidates if _backoff_ready(e, now, queue_retry_backoff_seconds)][:max_batch]
        else:
            dirty_entries = []

        for entry in dirty_entries:
            if entry.malformed_reason is not None:
                outbox_store.mark(
                    entry.flush_id,
                    state="poison",
                    error_class=entry.malformed_reason,
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                )
                result.poisoned += 1
                continue

            marked_dt = parse_utc_ts(entry.created_at) or now
            allow_off_window = entry.error_class == POST_REPLAY_IN_WINDOW_ERROR_CLASS

            # F4-5: Pending `inflight` marker MUST be skipped while the W3 job is still within timeout.
            if entry.error_class == "inflight":
                timeout_sec = _inflight_timeout_seconds(entry.source, inflight_timeout_overrides)
                if (now - marked_dt).total_seconds() < timeout_sec:
                    result.inflight_skipped += 1
                    logger.info(
                        "[pg_mirror.catchup] inflight_marker_active_skip flush_id=%s source=%s",
                        entry.flush_id,
                        entry.source,
                    )
                    continue

            unknown_tables = [t for t in entry.tables if t not in catalog]
            known_tables = [t for t in entry.tables if t in catalog]
            if unknown_tables and not known_tables:
                outbox_store.mark(
                    entry.flush_id,
                    state="quarantined_unknown_table",
                    error_class="unknown_table",
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                    delete_parts=True,
                )
                result.quarantined_unknown_tables += 1
                logger.error(
                    "[pg_mirror.catchup] quarantined_unknown_table flush_id=%s kind=table_dirty tables=%s",
                    entry.flush_id,
                    unknown_tables,
                )
                continue

            # CR r5 F1 + SPEC §14-10: Dynamically detect large-window tables via PG COUNT / D1 probe
            # (replaces static `DEFAULT_LARGE_WINDOW_ESTIMATES`).
            large_window_tables = [
                t for t in known_tables
                if _is_large_window_table(catalog[t], marked_dt)
            ]
            if len(known_tables) == 1 and len(large_window_tables) == 1 and not unknown_tables:
                if guarded_d1.total_rows_read > 0 or extra_solo_rows_read > 0:
                    logger.info(
                        "[pg_mirror.catchup] large_table_deferred_for_solo_pass flush_id=%s table=%s",
                        entry.flush_id,
                        large_window_tables[0],
                    )
                    continue
                solo_table = large_window_tables[0]
                solo_meta = catalog[solo_table]
                solo_outcome, solo_err = _run_solo_large_reconcile(
                    meta=solo_meta,
                    marked_dt=marked_dt,
                    allow_off_window_reconciled=allow_off_window,
                )
                if solo_outcome == "reconciled":
                    outbox_store.mark(
                        entry.flush_id,
                        state="reconciled",
                        attempts=entry.attempts + 1,
                        last_attempt_at=now_str,
                        resolved_at=now_str,
                        delete_parts=True,
                    )
                    result.table_dirty_processed += 1
                    if entry.flush_id in poison_origin_map:
                        outbox_store.mark(poison_origin_map[entry.flush_id], resolved_at=now_str, delete_parts=True)
                    elif entry.flush_id.startswith(POISON_RECONCILE_PREFIX):
                        maybe_orig = entry.flush_id[len(POISON_RECONCILE_PREFIX):]
                        if outbox_store.get(maybe_orig) is not None:
                            outbox_store.mark(maybe_orig, resolved_at=now_str, delete_parts=True)
                    logger.info(
                        "[pg_mirror.catchup] large_table_solo_reconciled flush_id=%s table=%s rows_read=%d cap=%d",
                        entry.flush_id,
                        solo_table,
                        extra_solo_rows_read,
                        solo_cap,
                    )
                elif solo_outcome == "needs_weekend_reload":
                    _record_outbox_weekend_reload(
                        entry,
                        [solo_table],
                        reason=solo_err or "needs_weekend_reload",
                        next_attempts=entry.attempts + 1,
                    )
                else:
                    next_attempts = entry.attempts + 1
                    if next_attempts >= queue_max_attempts:
                        _record_outbox_weekend_reload(
                            entry,
                            [solo_table],
                            reason=solo_err or "pg_transient_error",
                            next_attempts=next_attempts,
                        )
                    else:
                        outbox_store.mark(
                            entry.flush_id,
                            error_class=solo_err or "pg_transient_error",
                            attempts=next_attempts,
                            last_attempt_at=now_str,
                        )
                # Dedicated solo pass ends after processing the large table.
                break

            # If a multi-table marker includes large-window table(s), split them into dedicated solo entries
            # preserving `entry.created_at` so they run solo under the 1,000,000 cap on the next pass (§14-10).
            if large_window_tables and len(known_tables) > 1:
                for lt in large_window_tables:
                    solo_fid = _solo_large_reconcile_flush_id(entry.flush_id, lt)
                    if outbox_store.get(solo_fid) is None:
                        enqueue_outbox_entry(
                            outbox_store,
                            flush_id=solo_fid,
                            source=entry.source,
                            kind="table_dirty",
                            tables=[lt],
                            entry_count=1,
                            error_class=entry.error_class,
                            created_at=entry.created_at,
                        )
                known_tables = [t for t in known_tables if t not in large_window_tables]

            all_known_reconciled = True
            reconciled_tables_in_entry = 0
            needs_weekend_tables: list[str] = []
            needs_weekend_reason: str = "needs_weekend_reload"
            transient_error_class: str | None = None
            transient_tables: list[str] = []
            for tname in known_tables:
                meta = catalog[tname]
                try:
                    outcome = _reconcile_table_dirty(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        marked_at_utc=marked_dt,
                        now_utc=now,
                        small_table_page_size=small_table_page_size,
                        small_table_threshold=small_table_threshold,
                        allow_off_window_reconciled=allow_off_window,
                    )
                    if outcome == "reconciled":
                        reconciled_tables_in_entry += 1
                    else:
                        all_known_reconciled = False
                        if tname not in needs_weekend_tables:
                            needs_weekend_tables.append(tname)
                except D1OverloadStopError:
                    raise
                except RowsReadCircuitBreakerError as exc:
                    _safe_rollback(pg_conn)
                    if exc.breaker_scope == "run_cap":
                        # CR r5 F1: ALWAYS increment attempts on run_cap so backoff lets small tables run first!
                        next_att = entry.attempts + 1
                        if next_att >= queue_max_attempts:
                            _record_outbox_weekend_reload(
                                entry,
                                [tname],
                                reason="rows_read_breaker",
                                next_attempts=next_att,
                            )
                        else:
                            outbox_store.mark(
                                entry.flush_id,
                                error_class="rows_read_breaker",
                                attempts=next_att,
                                last_attempt_at=now_str,
                            )
                        raise
                    all_known_reconciled = False
                    needs_weekend_reason = "rows_read_breaker"
                    if tname not in needs_weekend_tables:
                        needs_weekend_tables.append(tname)
                except ExplainGateError as exc:
                    _safe_rollback(pg_conn)
                    all_known_reconciled = False
                    result.isolated_errors += 1
                    needs_weekend_reason = exc.error_class
                    if tname not in needs_weekend_tables:
                        needs_weekend_tables.append(tname)
                    logger.error(
                        "[pg_mirror.catchup] table_dirty_explain_isolated flush_id=%s table=%s",
                        entry.flush_id,
                        tname,
                    )
                except Exception as exc:
                    _safe_rollback(pg_conn)
                    all_known_reconciled = False
                    err_cls = _safe_sqlstate_class(exc)
                    if err_cls == "pg_P0001":
                        needs_weekend_reason = err_cls
                        if tname not in needs_weekend_tables:
                            needs_weekend_tables.append(tname)
                    else:
                        transient_error_class = err_cls
                        result.isolated_errors += 1
                        if tname not in transient_tables:
                            transient_tables.append(tname)
                    logger.error(
                        "[pg_mirror.catchup] table_dirty_pg_isolated flush_id=%s table=%s error_class=%s",
                        entry.flush_id,
                        tname,
                        err_cls,
                    )

            if all_known_reconciled and not unknown_tables:
                outbox_store.mark(
                    entry.flush_id,
                    state="reconciled",
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                    delete_parts=True,
                )
                result.table_dirty_processed += 1
                if entry.flush_id in poison_origin_map:
                    outbox_store.mark(poison_origin_map[entry.flush_id], resolved_at=now_str, delete_parts=True)
                elif entry.flush_id.startswith(POISON_RECONCILE_PREFIX):
                    maybe_orig = entry.flush_id[len(POISON_RECONCILE_PREFIX):]
                    if outbox_store.get(maybe_orig) is not None:
                        outbox_store.mark(maybe_orig, resolved_at=now_str, delete_parts=True)
                logger.info(
                    "[pg_mirror.catchup] table_dirty_reconciled flush_id=%s tables=%d",
                    entry.flush_id,
                    len(known_tables),
                )
            elif all_known_reconciled and unknown_tables:
                outbox_store.mark(
                    entry.flush_id,
                    state="quarantined_unknown_table",
                    error_class="unknown_table",
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                    delete_parts=True,
                )
                result.quarantined_unknown_tables += 1
                logger.error(
                    "[pg_mirror.catchup] quarantined_unknown_table flush_id=%s kind=table_dirty tables=%s",
                    entry.flush_id,
                    unknown_tables,
                )
            elif needs_weekend_tables:
                # F5 (§15-3): Mirror outbox `needs_weekend_reload` into `sv_mirror.reconcile_queue_v1`.
                _record_outbox_weekend_reload(
                    entry,
                    needs_weekend_tables,
                    reason=needs_weekend_reason,
                    next_attempts=entry.attempts + 1,
                )
                if reconciled_tables_in_entry > 0:
                    result.table_dirty_processed += 1
            else:
                # G7 (§12-8) + F5 (§15-3): Transient PG failure -> exponential backoff up to `queue_max_attempts` (5),
                # then escalate to terminal `dirty_recorded` / `needs_weekend_reload` + `reconcile_queue_v1`!
                next_attempts = entry.attempts + 1
                if next_attempts >= queue_max_attempts:
                    _record_outbox_weekend_reload(
                        entry,
                        transient_tables,
                        reason=transient_error_class or "pg_transient_error",
                        next_attempts=next_attempts,
                    )
                else:
                    outbox_store.mark(
                        entry.flush_id,
                        error_class=transient_error_class or "pg_transient_error",
                        attempts=next_attempts,
                        last_attempt_at=now_str,
                    )
    except (D1OverloadStopError, RowsReadCircuitBreakerError) as exc:
        _safe_rollback(pg_conn)
        result.status = "stopped"
        result.error_class = exc.error_class
        result.exit_code = exc.exit_code
        result.rows_read = guarded_d1.total_rows_read + extra_solo_rows_read
        result.pending_remaining = outbox_store.count_pending()
        logger.error(
            "[pg_mirror.catchup] hard_gate_stop error_class=%s exit_code=%d rows_read=%d",
            exc.error_class,
            exc.exit_code,
            result.rows_read,
        )
        return result

    result.rows_read = guarded_d1.total_rows_read + extra_solo_rows_read
    result.pending_remaining = outbox_store.count_pending()

    # G8 (§12-5): NEVER swallow `needs_weekend_reload` or `isolated_errors` as `status='ok'`.
    if result.status == "ok" and (result.weekend_reload_required_tables or result.isolated_errors > 0):
        result.status = "degraded"
        result.error_class = "needs_weekend_reload" if result.weekend_reload_required_tables else "isolated_errors"
        logger.error(
            "[pg_mirror.catchup] run_degraded error_class=%s weekend_reload=%d isolated=%d tables=%s",
            result.error_class,
            len(result.weekend_reload_required_tables),
            result.isolated_errors,
            result.weekend_reload_required_tables,
        )
    else:
        logger.info(
            "[pg_mirror.catchup] run_complete status=%s replayed=%d reconciled=%d table_dirty=%d poisoned=%d quarantined=%d isolated=%d rows_read=%d pending=%d",
            result.status,
            result.replayed,
            result.reconciled + result.reconcile_queue_processed,
            result.table_dirty_processed,
            result.poisoned,
            result.quarantined_unknown_tables,
            result.isolated_errors,
            result.rows_read,
            result.pending_remaining,
        )
    return result


# ── Public production entrypoint matching S1-3 router (`run(payload) -> dict`) ─
def _default_production_apply_fn(conn_factory: Callable[[], Any] | None = None) -> ApplyFn:
    from pg_mirror import apply as pg_apply  # type: ignore[import-not-found]

    def _call(payload_obj: dict[str, Any]) -> Mapping[str, Any]:
        # Note: `apply_flush` closes the connection returned by `conn_factory` in its
        # `finally` block, so it MUST receive its own connection factory (never the
        # outer catch-up `pg_conn`).
        res = pg_apply.apply_flush(
            payload_obj,
            conn_factory=conn_factory,
            write_outbox_on_failure=False,
        )
        status, err_cls = _normalize_apply_response(res)
        return {"status": status, "error_class": err_cls}

    return _call


def run(
    payload: Mapping[str, Any] | None = None,
    **deps: Any,
) -> dict[str, Any]:
    """Public S1-4 catch-up entrypoint called by S1-3 router (`run_fn(payload) -> dict`).

    Payload fields (optional):
      - `trigger_id`: correlation ID (logged safely)
      - `max_batch`: bounded positive integer (1..500, default 100)

    When `**deps` are omitted (production router path), all dependencies are wired
    automatically: `OpsD1OutboxStore`, `pg_mirror.connect.connect()`, `RemoteLearningD1Reader`,
    `pg_mirror.mac.load_hmac_keys()`, `pg_mirror.apply.apply_flush`, and `load_table_catalog()`.
    Missing catalog or HMAC keys fail closed (`status='failed'`, never `ok`).
    """
    body = dict(payload) if isinstance(payload, Mapping) else {}
    raw_max_batch = deps.pop("max_batch", body.get("max_batch", 100))
    try:
        max_batch = max(1, min(int(raw_max_batch), 500))
    except (TypeError, ValueError):
        max_batch = 100

    # Assemble or accept injected dependencies.
    outbox_store: OutboxStore | None = deps.pop("outbox_store", None)
    apply_fn: ApplyFn | None = deps.pop("apply_fn", None)
    hmac_keys = deps.pop("hmac_keys", None)
    pg_conn = deps.pop("pg_conn", None)
    learning_reader: LearningD1ReaderProtocol | None = deps.pop("learning_reader", None)
    table_catalog: Mapping[str, TableCatchupMeta] | None = deps.pop("table_catalog", None)
    require_overrides = bool(deps.pop("require_overrides", True))
    mirror_schema = str(deps.pop("mirror_schema", DEFAULT_MIRROR_SCHEMA))
    skip_advisory_lock = bool(deps.pop("skip_advisory_lock", body.get("skip_advisory_lock", False)))
    read_routing_kv: Callable[[str], Any] | None = deps.pop("read_routing_kv", None)

    # Production fail-closed HMAC key loading (F3, F6).
    resolved_keys = normalize_hmac_keys(hmac_keys)
    if not resolved_keys:
        logger.error("[pg_mirror.catchup] hmac_key_unconfigured")
        return CatchupRunResult(
            status="failed",
            error_class="hmac_key_unconfigured",
            exit_code=1,
        ).to_summary_dict()

    # Production fail-closed catalog loading (F3).
    if table_catalog is None:
        try:
            table_catalog = load_table_catalog(require_overrides=require_overrides)
        except CatalogUnavailableError as exc:
            logger.error("[pg_mirror.catchup] catalog_unavailable error_class=%s", exc.error_class)
            return CatchupRunResult(
                status="failed",
                error_class=exc.error_class,
                exit_code=1,
            ).to_summary_dict()

    # SPEC §14-7: Read `db:routing:v1:learning` ONCE before connecting to PG or touching D1!
    try:
        routing_mode = _read_learning_routing_mode(read_routing_kv)
    except Exception as exc:
        logger.error("[pg_mirror.catchup] routing_kv_read_failed error_type=%s", type(exc).__name__)
        return CatchupRunResult(
            status="failed",
            error_class="routing_kv_read_failed",
            exit_code=1,
        ).to_summary_dict()
    if routing_mode != DUAL_WRITE_MODE:
        logger.info("[pg_mirror.catchup] skipped_routing_off routing_mode=%s", routing_mode)
        return CatchupRunResult(
            status="skipped_routing_off",
            error_class="none",
            exit_code=0,
        ).to_summary_dict()

    if outbox_store is None:
        outbox_store = OpsD1OutboxStore()

    owned_pg_conn = False
    if pg_conn is None and deps.get("allow_no_pg_conn") is not True:
        try:
            from pg_mirror import connect as pg_connect  # type: ignore[import-not-found]
            pg_conn = pg_connect.connect()
            owned_pg_conn = True
        except Exception as exc:
            err_cls = _safe_sqlstate_class(exc)
            logger.error("[pg_mirror.catchup] pg_connect_failed error_class=%s", err_cls)
            return CatchupRunResult(
                status="failed",
                error_class=err_cls,
                exit_code=1,
            ).to_summary_dict()
    deps.pop("allow_no_pg_conn", None)

    if learning_reader is None and pg_conn is not None and deps.get("allow_no_d1_reader") is not True:
        learning_reader = RemoteLearningD1Reader()
    deps.pop("allow_no_d1_reader", None)

    apply_conn_factory: Callable[[], Any] | None = deps.pop("apply_conn_factory", None)
    if apply_fn is None:
        try:
            apply_fn = _default_production_apply_fn(apply_conn_factory)
        except ImportError:
            if owned_pg_conn and pg_conn is not None:
                try:
                    pg_conn.close()
                except Exception:
                    pass
            logger.error("[pg_mirror.catchup] apply_module_unavailable")
            return CatchupRunResult(
                status="failed",
                error_class="apply_module_unavailable",
                exit_code=1,
            ).to_summary_dict()

    try:
        res = run_catchup(
            outbox_store=outbox_store,
            apply_fn=apply_fn,
            hmac_keys=resolved_keys,
            pg_conn=pg_conn,
            learning_reader=learning_reader,
            table_catalog=table_catalog,
            mirror_schema=mirror_schema,
            max_batch=max_batch,
            skip_advisory_lock=skip_advisory_lock,
            read_routing_kv=lambda _k: {"mode": routing_mode},
            **deps,
        )
        return res.to_summary_dict()
    finally:
        if owned_pg_conn and pg_conn is not None:
            try:
                pg_conn.close()
            except Exception:
                pass
