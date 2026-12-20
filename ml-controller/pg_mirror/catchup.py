"""Cloud SQL Stage 1 (S1-4, board#788 / #581): Outbox catch-up, reconcile, and
table_dirty convergence runner.

SPEC references:
  - SPEC §3.5, §3.6, §4.2 (execution order, MAC verification, retry->poison, retention)
  - SPEC §4.2 hard gates:
      * EXPLAIN gate (plan contains SCAN -> ExplainGateError, exit_code=4)
      * single-statement rows_read > 2x estimate -> RowsReadCircuitBreakerError
      * per-run rows_read > 200,000 -> RowsReadCircuitBreakerError
      * single-statement duration >= 5.0s -> 60s cooldown sleep
      * D1 overload 7429 -> immediate stop without retry
      * TW trading hours 06:30-13:30 -> payload replay only, zero learning D1 reads
  - SECURITY_REVIEW §10-7 (OutboxStore interface, payload_mac verification, 30/30/45d purge)
  - SECURITY_REVIEW S-F (strict logging: counts, table names, flush_id, error_class, SQLSTATE only;
    NEVER log SQL text, bound parameters, payload content, DSN, or raw PG error strings)
"""
from __future__ import annotations

import json
import logging
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Mapping, Protocol, Sequence
from zoneinfo import ZoneInfo

from pg_mirror.outbox import (
    OUTBOX_HEADER_RETENTION_DAYS,
    PG_APPLIED_FLUSH_RETENTION_DAYS,
    POISON_PARTS_MAX_RETENTION_DAYS,
    OutboxEntry,
    OutboxStore,
    enqueue_outbox_entry,
    format_utc_ts,
    parse_utc_ts,
    purge_pg_applied_flushes,
    verify_payload_mac,
)

logger = logging.getLogger("pg_mirror.catchup")

TW_TZ = ZoneInfo("Asia/Taipei")

# ── SPEC §4.2 hard-gate defaults ──────────────────────────────────────────────
EXIT_OK = 0
EXIT_OVERLOAD_7429 = 2
EXIT_EXPLAIN_FAILED = 4
EXIT_ROWS_READ_BREAKER = 6

DEFAULT_MAX_REPLAY_ATTEMPTS = 3
DEFAULT_RETRY_BACKOFF_SECONDS = (60, 300, 900)
DEFAULT_MAX_ROWS_READ_PER_RUN = 200_000
DEFAULT_SLOW_QUERY_THRESHOLD_SEC = 5.0
DEFAULT_SLOW_QUERY_COOLDOWN_SEC = 60.0
DEFAULT_SMALL_TABLE_ROW_THRESHOLD = 20_000
DEFAULT_UPDATED_AT_LOOKBACK_MINUTES = 10
DEFAULT_PAGE_SIZE = 500
POISON_RECONCILE_PREFIX = "poison_reconcile:"

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_OVERLOAD_TOKENS = (
    "7429",
    "d1 db is overloaded",
    "overloaded",
    "requests queued for too long",
    "code: 7500",
    "\"code\": 7500",
    "\"code\":7500",
    "http 429",
    "too many requests",
    "sqlite_busy",
)


class CatchupError(RuntimeError):
    exit_code: int = 1
    error_class: str = "catchup_error"

    def __init__(self, message: str, *, error_class: str | None = None) -> None:
        super().__init__(message)
        if error_class:
            self.error_class = error_class


class ExplainGateError(CatchupError):
    exit_code = EXIT_EXPLAIN_FAILED
    error_class = "explain_scan_rejected"


class RowsReadCircuitBreakerError(CatchupError):
    exit_code = EXIT_ROWS_READ_BREAKER
    error_class = "rows_read_breaker"


class D1OverloadStopError(CatchupError):
    exit_code = EXIT_OVERLOAD_7429
    error_class = "d1_overload_7429"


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


def is_overload_7429_error(exc: BaseException) -> bool:
    text = str(exc).lower()
    return any(tok in text for tok in _OVERLOAD_TOKENS)


def is_tw_trading_hours(now_utc: datetime) -> bool:
    """True during TW trading hours (Mon-Fri 06:30-13:30 Asia/Taipei; SPEC §4.2)."""
    utc_dt = now_utc.replace(tzinfo=timezone.utc) if now_utc.tzinfo is None else now_utc.astimezone(timezone.utc)
    tw_dt = utc_dt.astimezone(TW_TZ)
    if tw_dt.weekday() >= 5:  # Sat=5, Sun=6
        return False
    minute_of_day = tw_dt.hour * 60 + tw_dt.minute
    return (6 * 60 + 30) <= minute_of_day < (13 * 60 + 30)


def explain_plan_has_scan(plan_rows: Sequence[Mapping[str, Any]]) -> bool:
    """Detect table SCAN in SQLite EXPLAIN QUERY PLAN output (SPEC §4.2 / B2)."""
    for row in plan_rows:
        detail = str(row.get("detail") or row.get("plan") or "").upper()
        # Reject full table scans (`SCAN tbl`, `SCAN TABLE tbl`), allow index/PK `SEARCH`.
        if re.search(r"\bSCAN\b", detail) and not re.search(r"\bSCAN\s+(?:SUBQUERY|CONSTANT)\b", detail):
            return True
    return False


# ── Learning D1 reader abstraction + hard-gate wrapper ────────────────────────
@dataclass
class D1QueryResult:
    rows: list[dict[str, Any]]
    rows_read: int
    duration_sec: float = 0.0


class LearningD1ReaderProtocol(Protocol):
    def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]: ...
    def query(self, sql: str, params: Sequence[Any]) -> D1QueryResult: ...


class SqliteLearningD1Reader:
    """Local SQLite learning-clone reader for tests & offline verification."""

    def __init__(self, conn: Any, *, rows_read_override: Callable[[str, list[dict[str, Any]]], int] | None = None) -> None:
        self._conn = conn
        self._rows_read_override = rows_read_override

    def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
        cur = self._conn.execute(f"EXPLAIN QUERY PLAN {sql}", list(params))
        cols = [d[0] for d in (cur.description or [])]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    def query(self, sql: str, params: Sequence[Any]) -> D1QueryResult:
        t0 = time.monotonic()
        cur = self._conn.execute(sql, list(params))
        cols = [d[0] for d in (cur.description or [])]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        elapsed = time.monotonic() - t0
        if self._rows_read_override is not None:
            rows_read = int(self._rows_read_override(sql, rows))
        else:
            rows_read = max(1, len(rows))
        return D1QueryResult(rows=rows, rows_read=rows_read, duration_sec=elapsed)


class RemoteLearningD1Reader:
    """Production learning D1 reader backed by services.d1_client._post (no retry on 7429)."""

    def __init__(self, database_id: str | None = None, timeout: float = 30.0) -> None:
        self._database_id = database_id
        self._timeout = timeout

    def _resolve_db_id(self) -> str:
        if self._database_id:
            return self._database_id
        from services.d1_domain_client import D1DataDomain, database_id_for_domain
        return database_id_for_domain(D1DataDomain.LEARNING)

    def _raw_post(self, sql: str, params: Sequence[Any]) -> dict[str, Any]:
        from services import d1_client
        body: dict[str, Any] = {"sql": sql}
        if params:
            body["params"] = list(params)
        return d1_client._post(body, timeout=self._timeout, database_id=self._resolve_db_id())

    def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
        data = self._raw_post(f"EXPLAIN QUERY PLAN {sql}", params)
        results = data.get("result") or []
        return list((results[0].get("results") or [])) if results else []

    def query(self, sql: str, params: Sequence[Any]) -> D1QueryResult:
        t0 = time.monotonic()
        data = self._raw_post(sql, params)
        elapsed = time.monotonic() - t0
        results = data.get("result") or []
        if not results:
            return D1QueryResult(rows=[], rows_read=0, duration_sec=elapsed)
        first = results[0]
        rows = list(first.get("results") or [])
        meta = first.get("meta") or {}
        rows_read = int(meta.get("rows_read") if meta.get("rows_read") is not None else len(rows))
        return D1QueryResult(rows=rows, rows_read=rows_read, duration_sec=elapsed)


@dataclass
class GuardedD1Reader:
    """Enforces SPEC §4.2 hard gates on every learning D1 read."""

    reader: LearningD1ReaderProtocol
    max_rows_read_per_run: int = DEFAULT_MAX_ROWS_READ_PER_RUN
    slow_query_threshold_sec: float = DEFAULT_SLOW_QUERY_THRESHOLD_SEC
    slow_query_cooldown_sec: float = DEFAULT_SLOW_QUERY_COOLDOWN_SEC
    sleep_fn: Callable[[float], None] = time.sleep
    total_rows_read: int = 0
    explain_checks: int = 0
    cooldown_count: int = 0

    def query_guarded(
        self,
        sql: str,
        params: Sequence[Any],
        *,
        table_name: str,
        estimated_rows_read: int,
        allow_small_table_scan: bool = False,
    ) -> list[dict[str, Any]]:
        safe_table = _safe_ident(table_name)
        # 1. EXPLAIN gate before any query execution (SPEC §4.2 / B2).
        try:
            plan = self.reader.explain(sql, params)
        except Exception as exc:
            if is_overload_7429_error(exc):
                logger.warning("[pg_mirror.catchup] d1_overload_7429_stop stage=explain table=%s", safe_table)
                raise D1OverloadStopError("d1_overload_7429_during_explain") from exc
            raise
        self.explain_checks += 1
        if not allow_small_table_scan and explain_plan_has_scan(plan):
            logger.error("[pg_mirror.catchup] explain_gate_scan_rejected table=%s", safe_table)
            raise ExplainGateError(f"explain_scan_rejected table={safe_table}")

        # 2. Execute query with 7429 immediate-stop detection.
        try:
            res = self.reader.query(sql, params)
        except Exception as exc:
            if is_overload_7429_error(exc):
                logger.warning("[pg_mirror.catchup] d1_overload_7429_stop stage=query table=%s", safe_table)
                raise D1OverloadStopError("d1_overload_7429_during_query") from exc
            raise

        # 3. Single-statement rows_read > 2x estimate circuit breaker.
        if estimated_rows_read > 0 and res.rows_read > estimated_rows_read * 2:
            logger.error(
                "[pg_mirror.catchup] rows_read_single_stmt_breaker table=%s rows_read=%d estimate=%d",
                safe_table,
                res.rows_read,
                estimated_rows_read,
            )
            raise RowsReadCircuitBreakerError(
                f"rows_read_exceeded_2x_estimate table={safe_table} rows_read={res.rows_read} estimate={estimated_rows_read}"
            )

        # 4. Per-run total rows_read cap (default 200,000).
        self.total_rows_read += max(0, int(res.rows_read))
        if self.total_rows_read > self.max_rows_read_per_run:
            logger.error(
                "[pg_mirror.catchup] rows_read_run_cap_breaker table=%s total_rows_read=%d cap=%d",
                safe_table,
                self.total_rows_read,
                self.max_rows_read_per_run,
            )
            raise RowsReadCircuitBreakerError(
                f"rows_read_run_cap_exceeded total={self.total_rows_read} cap={self.max_rows_read_per_run}"
            )

        # 5. Slow query cooldown (>= 5s -> sleep 60s).
        if res.duration_sec >= self.slow_query_threshold_sec:
            self.cooldown_count += 1
            logger.warning(
                "[pg_mirror.catchup] slow_query_cooldown table=%s duration_s=%.2f cooldown_s=%.0f",
                safe_table,
                res.duration_sec,
                self.slow_query_cooldown_sec,
            )
            self.sleep_fn(self.slow_query_cooldown_sec)

        return res.rows


# ── Table metadata & PG upsert/delete helpers ─────────────────────────────────
@dataclass(frozen=True)
class TableCatchupMeta:
    table: str
    catchup_class: str  # 'append_only' | 'updated_at' | 'full'
    pk_columns: tuple[str, ...]
    all_columns: tuple[str, ...]
    rowid_column: str | None = None
    updated_at_column: str | None = None
    estimated_rows: int = 0
    keyrange_column: str | None = None
    keyrange_window_days: int | None = None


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


def pg_fetch_all_pks(
    pg_conn: Any,
    *,
    schema: str,
    table: str,
    pk_columns: Sequence[str],
) -> set[tuple[Any, ...]]:
    safe_schema = _safe_ident(schema)
    safe_table = _safe_ident(table)
    safe_pks = [_safe_ident(c) for c in pk_columns]
    cols = ", ".join(f'"{c}"' for c in safe_pks)
    with pg_conn.cursor() as cur:
        cur.execute(f'SELECT {cols} FROM "{safe_schema}"."{safe_table}"')
        return {tuple(r) for r in cur.fetchall()}


def pg_fetch_pending_reconcile_queue(
    pg_conn: Any,
    *,
    mirror_schema: str = "pg_mirror",
    limit: int = 200,
) -> list[dict[str, Any]]:
    safe_schema = _safe_ident(mirror_schema)
    with pg_conn.cursor() as cur:
        cur.execute(
            f'SELECT id, table_name, key_json, reason FROM "{safe_schema}"."reconcile_queue_v1" '
            "WHERE state = 'pending' ORDER BY id ASC LIMIT %s",
            (int(limit),),
        )
        rows = cur.fetchall()
    out: list[dict[str, Any]] = []
    for r in rows:
        key_val = json.loads(r[2]) if isinstance(r[2], str) else r[2]
        out.append({"id": r[0], "table_name": str(r[1]), "key": key_val, "reason": str(r[3] or "")})
    return out


def pg_mark_reconcile_queue_done(
    pg_conn: Any,
    ids: Sequence[Any],
    *,
    mirror_schema: str = "pg_mirror",
) -> int:
    if not ids:
        return 0
    safe_schema = _safe_ident(mirror_schema)
    updated = 0
    with pg_conn.cursor() as cur:
        for item_id in ids:
            cur.execute(
                f'UPDATE "{safe_schema}"."reconcile_queue_v1" SET state = %s WHERE id = %s',
                ("done", item_id),
            )
            updated += int(cur.rowcount or 0)
    pg_conn.commit()
    return updated


# ── Catch-up result & main run() entrypoint ───────────────────────────────────
@dataclass
class CatchupRunResult:
    status: str = "ok"
    error_class: str = "none"
    exit_code: int = EXIT_OK
    replayed: int = 0
    replayed_duplicates: int = 0
    replay_retries_scheduled: int = 0
    poisoned: int = 0
    mac_mismatches: int = 0
    reconciled: int = 0
    reconcile_queue_processed: int = 0
    table_dirty_processed: int = 0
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
            "replay_retries_scheduled": self.replay_retries_scheduled,
            "poisoned": self.poisoned,
            "mac_mismatches": self.mac_mismatches,
            "reconciled": self.reconciled,
            "reconcile_queue_processed": self.reconcile_queue_processed,
            "table_dirty_processed": self.table_dirty_processed,
            "weekend_reload_required_tables": list(self.weekend_reload_required_tables),
            "purged_parts": self.purged_parts,
            "purged_headers": self.purged_headers,
            "purged_pg_flushes": self.purged_pg_flushes,
            "rows_read": self.rows_read,
            "pending_remaining": self.pending_remaining,
            "trading_hours_deferred": self.trading_hours_deferred,
        }


ApplyFn = Callable[[dict[str, Any]], Mapping[str, Any]]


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
    """Reconcile a single dirty table per SPEC §4.2 step 3.

    Returns 'reconciled' or 'needs_weekend_reload'.
    """
    safe_table = _safe_ident(meta.table)
    cols_sql = ", ".join(f'"{_safe_ident(c)}"' for c in meta.all_columns)

    if meta.catchup_class == "append_only":
        rowid_col = _safe_ident(meta.rowid_column or meta.pk_columns[0])
        pg_max = pg_max_rowid(pg_conn, schema=learning_schema, table=safe_table, rowid_column=rowid_col)
        cursor = pg_max if pg_max is not None else -9_223_372_036_854_775_808
        while True:
            sql = (
                f'SELECT {cols_sql} FROM "{safe_table}" '
                f'WHERE "{rowid_col}" > ? ORDER BY "{rowid_col}" ASC LIMIT ?'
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
                columns=meta.all_columns,
                rows=rows,
            )
            cursor = int(rows[-1][rowid_col])
            if len(rows) < page_size:
                break
        return "reconciled"

    if meta.catchup_class == "updated_at":
        upd_col = _safe_ident(meta.updated_at_column or "updated_at")
        cutoff = format_utc_ts(marked_at_utc - timedelta(minutes=DEFAULT_UPDATED_AT_LOOKBACK_MINUTES))
        sql = (
            f'SELECT {cols_sql} FROM "{safe_table}" '
            f'WHERE "{upd_col}" >= ? ORDER BY "{upd_col}" ASC LIMIT ?'
        )
        rows = guarded_d1.query_guarded(
            sql,
            [cutoff, page_size],
            table_name=safe_table,
            estimated_rows_read=page_size,
            allow_small_table_scan=False,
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
    if meta.keyrange_column and meta.keyrange_window_days is not None and meta.keyrange_window_days > 0:
        kr_col = _safe_ident(meta.keyrange_column)
        cutoff_date = (now_utc.astimezone(timezone.utc) - timedelta(days=meta.keyrange_window_days)).strftime("%Y-%m-%d")
        sql = (
            f'SELECT {cols_sql} FROM "{safe_table}" '
            f'WHERE "{kr_col}" >= ? ORDER BY "{kr_col}" ASC LIMIT ?'
        )
        rows = guarded_d1.query_guarded(
            sql,
            [cutoff_date, page_size],
            table_name=safe_table,
            estimated_rows_read=page_size,
            allow_small_table_scan=False,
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

    # Large full table with no bounded keyrange override -> alert & schedule weekend reload (SPEC §4.2).
    logger.warning(
        "[pg_mirror.catchup] full_large_table_needs_weekend_reload table=%s estimated_rows=%d",
        safe_table,
        meta.estimated_rows,
    )
    return "needs_weekend_reload"


def run(
    *,
    outbox_store: OutboxStore,
    apply_fn: ApplyFn,
    hmac_keys: Sequence[str | None],
    pg_conn: Any | None = None,
    learning_reader: LearningD1ReaderProtocol | None = None,
    table_catalog: Mapping[str, TableCatchupMeta] | None = None,
    learning_schema: str = "learning",
    mirror_schema: str = "pg_mirror",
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
) -> CatchupRunResult:
    """Execute one bounded catch-up pass per SPEC §4.2.

    Order:
      0. Retention purge (outbox parts/headers 30d, PG applied_flush_v1 45d).
      1. Replay `kind='payload'` entries in created_at order (verify payload_mac first; fail-closed).
      2. If inside TW trading hours (06:30-13:30), defer D1 reads and stop here.
      3. Reconcile `kind='key_dirty'` and PG `reconcile_queue_v1` via PK SEARCH (EXPLAIN gate).
      4. Reconcile `kind='table_dirty'` via append_only / updated_at / bounded full / small-table full.
    """
    now = now_utc or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    else:
        now = now.astimezone(timezone.utc)
    now_str = format_utc_ts(now)
    result = CatchupRunResult()
    catalog = table_catalog or {}

    # ── Step 0: Retention purge ───────────────────────────────────────────────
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
            logger.warning(
                "[pg_mirror.catchup] pg_applied_flush_purge_failed error_class=%s",
                _safe_sqlstate_class(exc),
            )

    # ── Step 1: Payload replay (PG-only, runs in all hours) ───────────────────
    payload_entries = outbox_store.list_pending(limit=max_batch, kind="payload")
    for entry in payload_entries:
        if not _backoff_ready(entry, now, retry_backoff_seconds):
            continue

        parts = outbox_store.get_parts(entry.flush_id)
        mac_ok, mac_reason = verify_payload_mac(hmac_keys, entry.flush_id, parts, entry.payload_mac)
        if not mac_ok:
            # Fail-closed: tampered or unsigned payload is NEVER executed.
            outbox_store.mark(
                entry.flush_id,
                state="poison",
                error_class="mac_mismatch",
                attempts=entry.attempts + 1,
                last_attempt_at=now_str,
            )
            result.mac_mismatches += 1
            result.poisoned += 1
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
            logger.error("[pg_mirror.catchup] payload_json_invalid flush_id=%s", entry.flush_id)
            continue

        # Call S1-3 apply() contract.
        try:
            apply_res = apply_fn(payload_obj)
            apply_status = str(apply_res.get("status") or "failed")
            apply_err_class = str(apply_res.get("error_class") or "apply_failed")
        except Exception as exc:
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
                # Enqueue affected tables for reconcile (SPEC §3.5 / §3.6).
                if entry.tables:
                    reconcile_fid = f"{POISON_RECONCILE_PREFIX}{entry.flush_id}"[:128]
                    enqueue_outbox_entry(
                        outbox_store,
                        flush_id=reconcile_fid,
                        source="controller:catchup",
                        kind="table_dirty",
                        tables=entry.tables,
                        entry_count=len(entry.tables),
                        error_class="poison_reconcile",
                        created_at=now_str,
                    )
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
            all_ok = True
            for key_item in entry.keys or []:
                tname = str(key_item.get("table") or "")
                pk_map = key_item.get("pk")
                meta = catalog.get(tname)
                if not meta or not isinstance(pk_map, Mapping):
                    all_ok = False
                    logger.warning("[pg_mirror.catchup] key_dirty_unknown_table flush_id=%s table=%s", entry.flush_id, tname)
                    continue
                _reconcile_single_key(
                    guarded_d1=guarded_d1,
                    pg_conn=pg_conn,
                    learning_schema=learning_schema,
                    meta=meta,
                    pk_dict=pk_map,
                )
            if all_ok:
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

        # ── Step 2b: PG `pg_mirror.reconcile_queue_v1` ────────────────────────
        queue_items = pg_fetch_pending_reconcile_queue(pg_conn, mirror_schema=mirror_schema, limit=max_batch)
        done_ids: list[Any] = []
        for q_item in queue_items:
            tname = q_item["table_name"]
            meta = catalog.get(tname)
            key_obj = q_item["key"]
            if not meta:
                logger.warning("[pg_mirror.catchup] reconcile_queue_unknown_table id=%s table=%s", q_item["id"], tname)
                continue
            if isinstance(key_obj, Mapping) and all(pk in key_obj for pk in meta.pk_columns):
                _reconcile_single_key(
                    guarded_d1=guarded_d1,
                    pg_conn=pg_conn,
                    learning_schema=learning_schema,
                    meta=meta,
                    pk_dict=key_obj,
                )
                done_ids.append(q_item["id"])
                result.reconcile_queue_processed += 1
            else:
                outcome = _reconcile_table_dirty(
                    guarded_d1=guarded_d1,
                    pg_conn=pg_conn,
                    learning_schema=learning_schema,
                    meta=meta,
                    marked_at_utc=now,
                    now_utc=now,
                    small_table_threshold=small_table_threshold,
                )
                if outcome == "reconciled":
                    done_ids.append(q_item["id"])
                    result.reconcile_queue_processed += 1
                elif tname not in result.weekend_reload_required_tables:
                    result.weekend_reload_required_tables.append(tname)
        if done_ids:
            pg_mark_reconcile_queue_done(pg_conn, done_ids, mirror_schema=mirror_schema)

        # ── Step 3: Outbox `kind='table_dirty'` ───────────────────────────────
        dirty_entries = outbox_store.list_pending(limit=max_batch, kind="table_dirty")
        for entry in dirty_entries:
            marked_dt = parse_utc_ts(entry.created_at) or now
            all_reconciled = True
            for tname in entry.tables:
                meta = catalog.get(tname)
                if not meta:
                    all_reconciled = False
                    logger.warning("[pg_mirror.catchup] table_dirty_unknown_table flush_id=%s table=%s", entry.flush_id, tname)
                    continue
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
                    all_reconciled = False
                    if tname not in result.weekend_reload_required_tables:
                        result.weekend_reload_required_tables.append(tname)
            if all_reconciled:
                outbox_store.mark(
                    entry.flush_id,
                    state="reconciled",
                    attempts=entry.attempts + 1,
                    last_attempt_at=now_str,
                    resolved_at=now_str,
                    delete_parts=True,
                )
                result.table_dirty_processed += 1
                # SPEC §3.6: poison parts are deleted after reconcile completes.
                if entry.flush_id.startswith(POISON_RECONCILE_PREFIX):
                    orig_flush_id = entry.flush_id[len(POISON_RECONCILE_PREFIX):]
                    outbox_store.mark(orig_flush_id, resolved_at=now_str, delete_parts=True)
                logger.info(
                    "[pg_mirror.catchup] table_dirty_reconciled flush_id=%s tables=%d",
                    entry.flush_id,
                    len(entry.tables),
                )
    except CatchupError as exc:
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
        "[pg_mirror.catchup] run_complete status=%s replayed=%d reconciled=%d table_dirty=%d poisoned=%d rows_read=%d pending=%d",
        result.status,
        result.replayed,
        result.reconciled + result.reconcile_queue_processed,
        result.table_dirty_processed,
        result.poisoned,
        result.rows_read,
        result.pending_remaining,
    )
    return result
