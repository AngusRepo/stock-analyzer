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
import os
import re
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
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
DEFAULT_SMALL_TABLE_ROW_THRESHOLD = 20_000
DEFAULT_UPDATED_AT_LOOKBACK_MINUTES = 10
DEFAULT_PAGE_SIZE = 500
DEFAULT_PARTS_IN_PROGRESS_GRACE_SECONDS = 300  # F5: 5m grace for header-before-parts writes
DEFAULT_HORIZON_VALUES: tuple[int, ...] = (1, 3, 5, 10, 20)
POISON_RECONCILE_PREFIX = "poison_reconcile:"

# F4-5: Job timeout ceilings from `deploy_ml_controller.sh` + 600s safety buffer.
INFLIGHT_TIMEOUT_BUFFER_SECONDS = 600
INFLIGHT_TIMEOUT_BY_SOURCE_SECONDS: dict[str, int] = {
    "node:screener": 7200 + INFLIGHT_TIMEOUT_BUFFER_SECONDS,
    "node:s12": 21600 + INFLIGHT_TIMEOUT_BUFFER_SECONDS,
    "node:atomic": 3600 + INFLIGHT_TIMEOUT_BUFFER_SECONDS,
}
DEFAULT_INFLIGHT_TIMEOUT_SECONDS = 28800 + INFLIGHT_TIMEOUT_BUFFER_SECONDS

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_HERE = Path(__file__).resolve()


class CatalogUnavailableError(CatchupError):
    exit_code = 1
    error_class = "catalog_unavailable"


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


def is_tw_trading_hours(now_utc: datetime) -> bool:
    """True during TW trading hours (Mon-Fri 06:30-13:30 Asia/Taipei; SPEC §4.2)."""
    utc_dt = now_utc.replace(tzinfo=timezone.utc) if now_utc.tzinfo is None else now_utc.astimezone(timezone.utc)
    tw_dt = utc_dt.astimezone(TW_TZ)
    if tw_dt.weekday() >= 5:  # Sat=5, Sun=6
        return False
    minute_of_day = tw_dt.hour * 60 + tw_dt.minute
    return (6 * 60 + 30) <= minute_of_day < (13 * 60 + 30)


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
    updated_at_column: str | None = None
    estimated_rows: int = 0
    keyrange_mode: str | None = None          # date_lookback | timestamp_lookback | date_lookback_dual_partial_index | horizon_date_lookback | cohort_keyrange
    keyrange_column: str | None = None
    keyrange_window_days: int | None = None
    partial_null_column: str | None = None
    horizon_values: tuple[int, ...] = DEFAULT_HORIZON_VALUES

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
        _HERE.parent / "catchup_keyrange_overrides.json",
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

            upd_cols = ((cls_entry.get("evidence") or {}).get("updated_at_columns") or [])
            upd_col = str(upd_cols[0]) if upd_cols else ("updated_at" if "updated_at" in all_cols else None)

            ov = overrides_tables.get(tname) or {}
            kr_mode = str(ov["window_mode"]) if ov.get("window_mode") else None
            kr_col = str(ov["window_column"]) if ov.get("window_column") else None
            kr_days = int(ov["window_days"]) if ov.get("window_days") is not None else None
            scale_tier = str(ov.get("scale_tier") or "")
            est_rows = 50_000 if scale_tier.startswith("large") or kr_mode == "cohort_keyrange" else 0

            catalog[tname] = TableCatchupMeta(
                table=tname,
                catchup_class=c_class,
                pk_columns=pk_cols,
                all_columns=all_cols,
                rowid_column=d1_rowid_col if d1_rowid_col == pg_rowid_col else None,
                d1_rowid_column=d1_rowid_col,
                pg_rowid_column=pg_rowid_col,
                without_rowid=without_rowid,
                updated_at_column=upd_col,
                estimated_rows=est_rows,
                keyrange_mode=kr_mode,
                keyrange_column=kr_col,
                keyrange_window_days=kr_days,
                partial_null_column="counterfactual_reward" if kr_mode == "date_lookback_dual_partial_index" else None,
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
) -> int:
    """Upsert D1 row images into PG `schema.table` (D1 is authoritative in Stage 1)."""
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
    if non_pk_cols:
        update_clause = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in non_pk_cols)
        conflict_action = f"DO UPDATE SET {update_clause}"
    else:
        conflict_action = "DO NOTHING"

    sql = (
        f'INSERT INTO "{safe_schema}"."{safe_table}" ({col_list}) '
        f"VALUES ({placeholders}) ON CONFLICT ({pk_list}) {conflict_action}"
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


def pg_max_rowid(pg_conn: Any, *, schema: str, table: str, rowid_column: str) -> int | None:
    safe_schema = _safe_ident(schema)
    safe_table = _safe_ident(table)
    safe_col = _safe_ident(rowid_column)
    with pg_conn.cursor() as cur:
        cur.execute(f'SELECT MAX("{safe_col}") FROM "{safe_schema}"."{safe_table}"')
        row = cur.fetchone()
    return int(row[0]) if row and row[0] is not None else None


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
    """Update `sv_mirror.reconcile_queue_v1.state` using valid CHECK states (`reconciled` | `ignored`, F2)."""
    if state not in ("reconciled", "ignored"):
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


def _pg_latest_applied_at(
    pg_conn: Any,
    *,
    mirror_schema: str = DEFAULT_MIRROR_SCHEMA,
) -> datetime | None:
    if pg_conn is None:
        return None
    safe_schema = _safe_ident(mirror_schema)
    try:
        with pg_conn.cursor() as cur:
            cur.execute(f'SELECT MAX(applied_at) FROM "{safe_schema}"."applied_flush_v1"')
            row = cur.fetchone()
        return parse_utc_ts(str(row[0])) if row and row[0] is not None else None
    except Exception:
        _safe_rollback(pg_conn)
        return None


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


def _extract_payload_flush_seq(payload_obj: Mapping[str, Any]) -> int | None:
    """Extract monotonic D1 flush sequence number if supplied on payload (SA ruling #3)."""
    for field_name in ("flush_seq", "d1_flush_seq", "d1_seq"):
        val = payload_obj.get(field_name)
        if isinstance(val, int) and not isinstance(val, bool):
            return val
    return None


def _extract_payload_keys(payload_obj: Mapping[str, Any], tables: Sequence[str]) -> list[tuple[str, str]]:
    """Extract canonical `(table, pk_json)` keys touched by a payload when present (SA ruling #3)."""
    out: list[tuple[str, str]] = []
    raw_keys = payload_obj.get("keys")
    if isinstance(raw_keys, list):
        for item in raw_keys:
            if isinstance(item, Mapping):
                tbl = str(item.get("table") or (tables[0] if tables else ""))
                pk = item.get("pk")
                if tbl and isinstance(pk, Mapping):
                    out.append((tbl, json.dumps(pk, sort_keys=True, separators=(",", ":"))))
    entries = payload_obj.get("entries")
    if isinstance(entries, list):
        for item in entries:
            if not isinstance(item, Mapping):
                continue
            tbl = str(item.get("table") or (tables[0] if tables else ""))
            pk = item.get("pk")
            if tbl and isinstance(pk, Mapping):
                out.append((tbl, json.dumps(pk, sort_keys=True, separators=(",", ":"))))
    return out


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
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)
    where_sql = " AND ".join(f'"{c}" = ?' for c in safe_pks)
    params = [pk_dict[c] for c in safe_pks]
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
        )
        return "upserted"
    pg_delete_by_pk(
        pg_conn,
        schema=learning_schema,
        table=safe_table,
        pk_columns=safe_pks,
        pk_values=pk_dict,
    )
    return "deleted"


def _paginate_indexed_range_d1(
    *,
    guarded_d1: GuardedD1Reader,
    meta: TableCatchupMeta,
    range_col: str,
    cutoff_val: Any,
    prefix_where_sql: str = "",
    prefix_params: Sequence[Any] = (),
    page_size: int = DEFAULT_PAGE_SIZE,
) -> list[dict[str, Any]]:
    """Paginate ALL rows matching `[prefix_where AND] range_col >= cutoff_val` via indexed SEARCH (F4-3).

    Uses two-phase keyset pagination (`(range_col, rowid)`) for rowid tables so duplicate
    timestamps/dates exceeding `page_size` never drop or duplicate rows and never require OFFSET.
    Falls back to deterministic `ORDER BY range_col, pk... LIMIT ? OFFSET ?` for WITHOUT ROWID tables.
    """
    safe_table = _safe_ident(meta.table)
    safe_col = _safe_ident(range_col)
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)
    prefix = f"{prefix_where_sql} AND " if prefix_where_sql else ""
    all_rows: list[dict[str, Any]] = []

    if meta.without_rowid:
        pk_order = ", ".join(f'"{_safe_ident(c)}" ASC' for c in meta.pk_columns)
        order_sql = f'"{safe_col}" ASC, {pk_order}' if pk_order else f'"{safe_col}" ASC'
        offset = 0
        while True:
            sql = (
                f'SELECT {cols_sql} FROM "{safe_table}" '
                f'WHERE {prefix}"{safe_col}" >= ? ORDER BY {order_sql} LIMIT ? OFFSET ?'
            )
            page = guarded_d1.query_guarded(
                sql,
                [*prefix_params, cutoff_val, page_size, offset],
                table_name=safe_table,
                estimated_rows_read=max(page_size, offset + page_size),
                allow_small_table_scan=False,
            )
            if not page:
                break
            all_rows.extend(page)
            if len(page) < page_size:
                break
            offset += len(page)
        return all_rows

    # Two-phase keyset on (range_col, _rowid_): 0 SCAN and 0 OFFSET waste across SQLite indexes.
    first_sql = (
        f'SELECT _rowid_ AS "__sv_rowid__", {cols_sql} FROM "{safe_table}" '
        f'WHERE {prefix}"{safe_col}" >= ? ORDER BY "{safe_col}" ASC, _rowid_ ASC LIMIT ?'
    )
    page = guarded_d1.query_guarded(
        first_sql,
        [*prefix_params, cutoff_val, page_size],
        table_name=safe_table,
        estimated_rows_read=page_size,
        allow_small_table_scan=False,
    )
    if not page:
        return all_rows

    while page:
        for r in page:
            all_rows.append({k: v for k, v in r.items() if k != "__sv_rowid__"})
        if len(page) < page_size:
            break
        last_val = page[-1][safe_col]
        last_rowid = int(page[-1]["__sv_rowid__"])

        # Phase A: drain all remaining rows sharing the exact same `last_val` with `_rowid_ > last_rowid`.
        tail_sql = (
            f'SELECT _rowid_ AS "__sv_rowid__", {cols_sql} FROM "{safe_table}" '
            f'WHERE {prefix}"{safe_col}" = ? AND _rowid_ > ? ORDER BY _rowid_ ASC LIMIT ?'
        )
        while True:
            tail_page = guarded_d1.query_guarded(
                tail_sql,
                [*prefix_params, last_val, last_rowid, page_size],
                table_name=safe_table,
                estimated_rows_read=page_size,
                allow_small_table_scan=False,
            )
            if not tail_page:
                break
            for r in tail_page:
                all_rows.append({k: v for k, v in r.items() if k != "__sv_rowid__"})
            last_rowid = int(tail_page[-1]["__sv_rowid__"])
            if len(tail_page) < page_size:
                break

        # Phase B: advance strictly past `last_val`.
        next_sql = (
            f'SELECT _rowid_ AS "__sv_rowid__", {cols_sql} FROM "{safe_table}" '
            f'WHERE {prefix}"{safe_col}" > ? ORDER BY "{safe_col}" ASC, _rowid_ ASC LIMIT ?'
        )
        page = guarded_d1.query_guarded(
            next_sql,
            [*prefix_params, last_val, page_size],
            table_name=safe_table,
            estimated_rows_read=page_size,
            allow_small_table_scan=False,
        )

    return all_rows


def _build_keyrange_branches(
    meta: TableCatchupMeta,
    now_utc: datetime,
) -> list[tuple[str, tuple[Any, ...], str, tuple[Any, ...], str, Any]] | None:
    """Build per-branch `(d1_prefix_where, d1_prefix_params, pg_window_where, pg_window_params, range_col, cutoff)`.

    Supports all S1-0 override window modes (CR r1 F8):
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
    cutoff_dt = now_utc.astimezone(timezone.utc) - timedelta(days=meta.keyrange_window_days)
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


def _reconcile_table_dirty(
    *,
    guarded_d1: GuardedD1Reader,
    pg_conn: Any,
    learning_schema: str,
    meta: TableCatchupMeta,
    marked_at_utc: datetime,
    now_utc: datetime,
    page_size: int = DEFAULT_PAGE_SIZE,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
) -> str:
    """Reconcile a single dirty table per SPEC §4.2 step 3 (F4-3, F4-4, F8, Sugg #5).

    Returns `'reconciled'` or `'needs_weekend_reload'`.
    """
    safe_table = _safe_ident(meta.table)
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)

    if meta.catchup_class == "append_only":
        d1_col = _safe_ident(meta.resolved_d1_rowid_col())
        pg_col = _safe_ident(meta.resolved_pg_rowid_col())
        pg_max = pg_max_rowid(pg_conn, schema=learning_schema, table=safe_table, rowid_column=pg_col)
        cursor = pg_max if pg_max is not None else -9_223_372_036_854_775_808
        select_extra = f'"{d1_col}" AS "{pg_col}", ' if d1_col != pg_col else ""
        upsert_cols = (
            tuple(meta.all_columns) + (pg_col,)
            if (d1_col != pg_col and pg_col not in meta.all_columns)
            else tuple(meta.all_columns)
        )
        while True:
            sql = (
                f'SELECT {select_extra}{cols_sql} FROM "{safe_table}" '
                f'WHERE "{d1_col}" > ? ORDER BY "{d1_col}" ASC LIMIT ?'
            )
            rows = guarded_d1.query_guarded(
                sql,
                [cursor, page_size],
                table_name=safe_table,
                estimated_rows_read=page_size,
                allow_small_table_scan=False,
            )
            if not rows:
                break
            pg_upsert_rows(
                pg_conn,
                schema=learning_schema,
                table=safe_table,
                pk_columns=meta.pk_columns,
                columns=upsert_cols,
                rows=rows,
            )
            cursor = int(rows[-1][pg_col if d1_col != pg_col else d1_col])
            if len(rows) < page_size:
                break
        return "reconciled"

    if meta.catchup_class == "updated_at":
        upd_col = _safe_ident(meta.updated_at_column or "updated_at")
        cutoff = format_utc_ts(marked_at_utc - timedelta(minutes=DEFAULT_UPDATED_AT_LOOKBACK_MINUTES))
        rows = _paginate_indexed_range_d1(
            guarded_d1=guarded_d1,
            meta=meta,
            range_col=upd_col,
            cutoff_val=cutoff,
            page_size=page_size,
        )
        if rows:
            pg_upsert_rows(
                pg_conn,
                schema=learning_schema,
                table=safe_table,
                pk_columns=meta.pk_columns,
                columns=meta.all_columns,
                rows=rows,
            )
        return "reconciled"

    # catchup_class == "full"
    branches = _build_keyrange_branches(meta, now_utc)
    if branches is not None:
        # F4-3 + F4-4 + F8: paginate ALL rows per branch, upsert to PG, and delete stale PG rows in window!
        for d1_prefix, d1_prefix_params, pg_where, pg_params, range_col, cutoff in branches:
            branch_rows = _paginate_indexed_range_d1(
                guarded_d1=guarded_d1,
                meta=meta,
                range_col=range_col,
                cutoff_val=cutoff,
                prefix_where_sql=d1_prefix,
                prefix_params=d1_prefix_params,
                page_size=page_size,
            )
            d1_pks = {tuple(r[c] for c in meta.pk_columns) for r in branch_rows}
            pg_pks = pg_fetch_pks_where(
                pg_conn,
                schema=learning_schema,
                table=safe_table,
                pk_columns=meta.pk_columns,
                where_sql=pg_where,
                params=pg_params,
            )
            if branch_rows:
                pg_upsert_rows(
                    pg_conn,
                    schema=learning_schema,
                    table=safe_table,
                    pk_columns=meta.pk_columns,
                    columns=meta.all_columns,
                    rows=branch_rows,
                )
            for stale_pk in pg_pks - d1_pks:
                pk_map = dict(zip(meta.pk_columns, stale_pk))
                pg_delete_by_pk(
                    pg_conn,
                    schema=learning_schema,
                    table=safe_table,
                    pk_columns=meta.pk_columns,
                    pk_values=pk_map,
                )
        return "reconciled"

    if meta.keyrange_mode == "cohort_keyrange":
        logger.warning(
            "[pg_mirror.catchup] cohort_keyrange_needs_weekend_reload table=%s",
            safe_table,
        )
        return "needs_weekend_reload"

    if meta.estimated_rows < small_table_threshold:
        sql = f'SELECT {cols_sql} FROM "{safe_table}"'
        rows = guarded_d1.query_guarded(
            sql,
            [],
            table_name=safe_table,
            estimated_rows_read=max(1, min(small_table_threshold, max(meta.estimated_rows, 100))),
            allow_small_table_scan=True,
        )
        if len(rows) >= small_table_threshold:
            logger.warning("[pg_mirror.catchup] small_table_exceeded_threshold table=%s rows=%d", safe_table, len(rows))
            return "needs_weekend_reload"
        d1_pks = {tuple(r[c] for c in meta.pk_columns) for r in rows}
        pg_pks = pg_fetch_all_pks(pg_conn, schema=learning_schema, table=safe_table, pk_columns=meta.pk_columns)
        if rows:
            pg_upsert_rows(
                pg_conn,
                schema=learning_schema,
                table=safe_table,
                pk_columns=meta.pk_columns,
                columns=meta.all_columns,
                rows=rows,
            )
        for stale_pk in pg_pks - d1_pks:
            pk_map = dict(zip(meta.pk_columns, stale_pk))
            pg_delete_by_pk(
                pg_conn,
                schema=learning_schema,
                table=safe_table,
                pk_columns=meta.pk_columns,
                pk_values=pk_map,
            )
        return "reconciled"

    logger.warning(
        "[pg_mirror.catchup] full_large_table_needs_weekend_reload table=%s estimated_rows=%d",
        safe_table,
        meta.estimated_rows,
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
    max_rows_read_per_run: int = DEFAULT_MAX_ROWS_READ_PER_RUN,
    slow_query_threshold_sec: float = DEFAULT_SLOW_QUERY_THRESHOLD_SEC,
    slow_query_cooldown_sec: float = DEFAULT_SLOW_QUERY_COOLDOWN_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
    small_table_threshold: int = DEFAULT_SMALL_TABLE_ROW_THRESHOLD,
    header_retention_days: int = OUTBOX_HEADER_RETENTION_DAYS,
    poison_parts_max_days: int = POISON_PARTS_MAX_RETENTION_DAYS,
    pg_applied_flush_retention_days: int = PG_APPLIED_FLUSH_RETENTION_DAYS,
    parts_in_progress_grace_seconds: int = DEFAULT_PARTS_IN_PROGRESS_GRACE_SECONDS,
    inflight_timeout_overrides: Mapping[str, int] | None = None,
    applied_seq_by_key: Mapping[tuple[str, str], int] | None = None,
    applied_seq_by_table: Mapping[str, int] | None = None,
    enforce_created_at_order_vs_pg: bool = False,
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

    # Mutable replay-order high-water marks (SA ruling #3).
    key_hwm: dict[tuple[str, str], int] = dict(applied_seq_by_key or {})
    table_hwm: dict[str, int] = dict(applied_seq_by_table or {})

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

    pg_latest_applied_dt = _pg_latest_applied_at(pg_conn, mirror_schema=mirror_schema) if enforce_created_at_order_vs_pg else None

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

        # SA ruling #3: Cross-invocation monotonic flush_seq replay order guard.
        # If a newer flush_seq for the same key or table has already been applied, NEVER replay the
        # older SQL (which would overwrite newer values with stale ones); drop/reconcile instead.
        payload_seq = _extract_payload_flush_seq(payload_obj)
        payload_keys = _extract_payload_keys(payload_obj, entry.tables)
        is_stale_by_seq = False
        if payload_seq is not None:
            for k in payload_keys:
                applied_k_seq = key_hwm.get(k)
                if applied_k_seq is not None and applied_k_seq > payload_seq:
                    is_stale_by_seq = True
                    break
            if not is_stale_by_seq:
                for t in entry.tables:
                    applied_t_seq = table_hwm.get(t)
                    if applied_t_seq is not None and applied_t_seq > payload_seq:
                        is_stale_by_seq = True
                        break
        elif pg_latest_applied_dt is not None:
            created_dt = parse_utc_ts(entry.created_at)
            if created_dt is not None and created_dt < pg_latest_applied_dt:
                is_stale_by_seq = True

        if is_stale_by_seq:
            outbox_store.mark(
                entry.flush_id,
                state="reconciled",
                error_class="stale_flush_skipped",
                attempts=entry.attempts + 1,
                last_attempt_at=now_str,
                resolved_at=now_str,
                delete_parts=True,
            )
            result.stale_payloads_skipped += 1
            if payload_seq is None and entry.tables:
                # Timestamp-only staleness falls back to D1-authoritative table reconcile.
                _enqueue_poison_reconcile(outbox_store, entry, now_str, poison_origin_map)
            logger.info(
                "[pg_mirror.catchup] stale_payload_skipped flush_id=%s tables=%d",
                entry.flush_id,
                len(entry.tables),
            )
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
            if payload_seq is not None:
                for k in payload_keys:
                    if payload_seq > key_hwm.get(k, -1):
                        key_hwm[k] = payload_seq
                for t in entry.tables:
                    if payload_seq > table_hwm.get(t, -1):
                        table_hwm[t] = payload_seq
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

    # ── Trading hours gate: never read learning D1 during 06:30-13:30 TW ──────
    if is_tw_trading_hours(now):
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

    try:
        # ── Step 2a: Outbox `kind='key_dirty'` ────────────────────────────────
        key_entries = outbox_store.list_pending(limit=max_batch, kind="key_dirty")
        for entry in key_entries:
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
                    continue
                try:
                    _reconcile_single_key(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        pk_dict=pk_map,
                    )
                except (D1OverloadStopError, RowsReadCircuitBreakerError):
                    raise
                except ExplainGateError as exc:
                    _safe_rollback(pg_conn)
                    isolated_err_class = exc.error_class
                    result.isolated_errors += 1
                    if tname not in result.weekend_reload_required_tables:
                        result.weekend_reload_required_tables.append(tname)
                    logger.error("[pg_mirror.catchup] key_dirty_explain_isolated flush_id=%s table=%s", entry.flush_id, tname)
                except Exception as exc:
                    _safe_rollback(pg_conn)
                    isolated_err_class = _safe_sqlstate_class(exc)
                    result.isolated_errors += 1
                    if tname not in result.weekend_reload_required_tables:
                        result.weekend_reload_required_tables.append(tname)
                    logger.error(
                        "[pg_mirror.catchup] key_dirty_pg_isolated flush_id=%s table=%s error_class=%s",
                        entry.flush_id,
                        tname,
                        isolated_err_class,
                    )

            if unknown_tables and isolated_err_class is None:
                # F10: Quarantine unknown tables so they never block the 100-row queue.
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
                # F8: Isolate failing entry so subsequent entries continue in the same pass.
                outbox_store.mark(
                    entry.flush_id,
                    state="dirty_recorded",
                    error_class=isolated_err_class,
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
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

        # ── Step 2b: PG `sv_mirror.reconcile_queue_v1` (F1, F2, F4-1, F8, F10) ─
        queue_items = pg_fetch_pending_reconcile_queue(pg_conn, mirror_schema=mirror_schema, limit=max_batch)
        reconciled_ids: list[Any] = []
        ignored_ids: list[Any] = []
        for q_item in queue_items:
            tname = q_item["table_name"]
            meta = catalog.get(tname)
            key_obj = q_item["key"]
            if not meta:
                # F10: Never leave unknown tables pending forever in reconcile_queue_v1.
                ignored_ids.append(q_item["id"])
                result.quarantined_unknown_tables += 1
                logger.error(
                    "[pg_mirror.catchup] quarantined_unknown_table queue_id=%s table=%s",
                    q_item["id"],
                    tname,
                )
                continue
            try:
                if isinstance(key_obj, Mapping) and all(pk in key_obj for pk in meta.pk_columns):
                    _reconcile_single_key(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        pk_dict=key_obj,
                    )
                    reconciled_ids.append(q_item["id"])
                    result.reconcile_queue_processed += 1
                else:
                    # F4-1: Table-level queue MUST use `enqueued_at` (never `now`) as marked_at_utc!
                    enqueued_dt = parse_utc_ts(q_item.get("enqueued_at")) or now
                    outcome = _reconcile_table_dirty(
                        guarded_d1=guarded_d1,
                        pg_conn=pg_conn,
                        learning_schema=learning_schema,
                        meta=meta,
                        marked_at_utc=enqueued_dt,
                        now_utc=now,
                        small_table_threshold=small_table_threshold,
                    )
                    if outcome == "reconciled":
                        reconciled_ids.append(q_item["id"])
                        result.reconcile_queue_processed += 1
                    else:
                        if tname not in result.weekend_reload_required_tables:
                            result.weekend_reload_required_tables.append(tname)
            except (D1OverloadStopError, RowsReadCircuitBreakerError):
                raise
            except ExplainGateError:
                _safe_rollback(pg_conn)
                result.isolated_errors += 1
                if tname not in result.weekend_reload_required_tables:
                    result.weekend_reload_required_tables.append(tname)
                logger.error("[pg_mirror.catchup] reconcile_queue_explain_isolated queue_id=%s table=%s", q_item["id"], tname)
            except Exception as exc:
                _safe_rollback(pg_conn)
                result.isolated_errors += 1
                if tname not in result.weekend_reload_required_tables:
                    result.weekend_reload_required_tables.append(tname)
                logger.error(
                    "[pg_mirror.catchup] reconcile_queue_pg_isolated queue_id=%s table=%s error_class=%s",
                    q_item["id"],
                    tname,
                    _safe_sqlstate_class(exc),
                )
        if reconciled_ids:
            pg_mark_reconcile_queue_state(pg_conn, reconciled_ids, state="reconciled", mirror_schema=mirror_schema)
        if ignored_ids:
            pg_mark_reconcile_queue_state(pg_conn, ignored_ids, state="ignored", mirror_schema=mirror_schema)

        # ── Step 3: Outbox `kind='table_dirty'` (F4-3/4/5, F8, F10) ──────────
        dirty_entries = outbox_store.list_pending(limit=max_batch, kind="table_dirty")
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
                # F10: Quarantine unknown-only table_dirty rows immediately so queue never starves.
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

            all_known_reconciled = True
            isolated_error_class: str | None = None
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
                        small_table_threshold=small_table_threshold,
                    )
                    if outcome != "reconciled":
                        all_known_reconciled = False
                        if tname not in result.weekend_reload_required_tables:
                            result.weekend_reload_required_tables.append(tname)
                except (D1OverloadStopError, RowsReadCircuitBreakerError):
                    raise
                except ExplainGateError as exc:
                    # F8: Isolate single-table EXPLAIN failure instead of blocking the entire queue.
                    _safe_rollback(pg_conn)
                    all_known_reconciled = False
                    isolated_error_class = exc.error_class
                    result.isolated_errors += 1
                    if tname not in result.weekend_reload_required_tables:
                        result.weekend_reload_required_tables.append(tname)
                    logger.error(
                        "[pg_mirror.catchup] table_dirty_explain_isolated flush_id=%s table=%s",
                        entry.flush_id,
                        tname,
                    )
                except Exception as exc:
                    # F8: Isolate single-table PG write failure with rollback so next entries run.
                    _safe_rollback(pg_conn)
                    all_known_reconciled = False
                    isolated_error_class = _safe_sqlstate_class(exc)
                    result.isolated_errors += 1
                    if tname not in result.weekend_reload_required_tables:
                        result.weekend_reload_required_tables.append(tname)
                    logger.error(
                        "[pg_mirror.catchup] table_dirty_pg_isolated flush_id=%s table=%s error_class=%s",
                        entry.flush_id,
                        tname,
                        isolated_error_class,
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
                # SPEC §3.6: poison parts are deleted once its reconcile completes.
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
                # Known tables reconciled; quarantine the unknown tail so queue never stalls (F10).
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
            elif isolated_error_class is not None:
                # F8: Move blocked entry out of `pending` to `dirty_recorded` (needs_weekend_reload)
                # so it cannot head-of-line block subsequent outbox entries forever.
                outbox_store.mark(
                    entry.flush_id,
                    state="dirty_recorded",
                    error_class=isolated_error_class,
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                )
            else:
                # Pure needs_weekend_reload (large full table without window): mark dirty_recorded
                # with explicit alert so subsequent outbox items are not head-of-line blocked.
                outbox_store.mark(
                    entry.flush_id,
                    state="dirty_recorded",
                    error_class="needs_weekend_reload",
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                )
    except (D1OverloadStopError, RowsReadCircuitBreakerError) as exc:
        _safe_rollback(pg_conn)
        result.status = "stopped"
        result.error_class = exc.error_class
        result.exit_code = exc.exit_code
        result.rows_read = guarded_d1.total_rows_read
        result.pending_remaining = outbox_store.count_pending()
        logger.error(
            "[pg_mirror.catchup] hard_gate_stop error_class=%s exit_code=%d rows_read=%d",
            exc.error_class,
            exc.exit_code,
            result.rows_read,
        )
        return result

    result.rows_read = guarded_d1.total_rows_read
    result.pending_remaining = outbox_store.count_pending()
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
            **deps,
        )
        return res.to_summary_dict()
    finally:
        if owned_pg_conn and pg_conn is not None:
            try:
                pg_conn.close()
            except Exception:
                pass
