"""Process-entry hook for controller learning D1 shadow writes.

Single owner: Card #787 (S1-3).

Contracts (SPEC §3.4, §3.7; SECURITY_REVIEW §10-1; CR r1 F5 + Suggestion 1):
  - Lives strictly under `ml-controller/pg_mirror/`; NEVER modifies `ml-controller/services/`.
  - Patches ONLY the lowest-level transports `services.d1_client._post` and
    `services.d1_client._post_raw`, filtering by `database_id == CF_D1_LEARNING_DB_ID`.
  - Write detection runs BEFORE KV routing lookup (reads incur 0 KV calls and 0 lock wait).
  - KV network calls execute OUTSIDE the state lock (Suggestion 1).
  - Routing KV read errors are strictly distinguished from KV 404 / `d1_only` (F5):
      - Retries transient read failures (default 2 retries).
      - If retries still fail: caches for a short error TTL (5s, NEVER pinned for the
        entire job run and NEVER cached for 60s), emits an ops outbox `unmirrored_context`
        `table_dirty` marker covering process/touched tables + ERROR log, then continues
        in `d1_only` without breaking D1 business execution.
  - Install failure (renamed target function, missing learning DB id) NEVER crashes
    the process; emits an alert log and writes an `unmirrored_context` outbox marker.
"""
from __future__ import annotations

import functools
import json
import logging
import os
import re
import threading
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Sequence

from pg_mirror import apply as pg_apply

logger = logging.getLogger("pg_mirror.hook")

ROUTING_KV_KEY = "db:routing:v1:learning"
DUAL_WRITE_MODE = "dual_write_read_d1"
D1_ONLY_MODE = "d1_only"
D1_COMMIT_UNKNOWN_ERROR_CLASS = "d1_commit_unknown"
SERVICE_ROUTING_TTL_SECONDS = 60.0
ERROR_ROUTING_TTL_SECONDS = 5.0
ROUTING_READ_MAX_RETRIES = 2
ROUTING_RETRY_DELAY_SECONDS = 0.05

_IN_HOOK: ContextVar[bool] = ContextVar("pg_mirror_in_hook", default=False)
_INSTALL_LOCK = threading.Lock()

# Card #925 / SPEC Appendix 12/23 ("D1 結果不明"):
# Keep capacity substrings aligned with `services.d1_client.D1_CAPACITY_EXHAUSTED_SUBSTRINGS`.
_D1_CAPACITY_EXHAUSTED_SUBSTRINGS: tuple[str, ...] = (
    "exceeded maximum db size",
    "maximum account storage limit",
    "sqlite_full",
    "database or disk is full",
)
_D1_HTTP_STATUS_RE = re.compile(
    r"D1 (?:raw )?request failed: HTTP (\d{3}):(.*)",
    re.IGNORECASE | re.DOTALL,
)
_D1_UNSUCCESSFUL_RE = re.compile(
    r"D1 (?:raw )?request unsuccessful:(.*)",
    re.IGNORECASE | re.DOTALL,
)
_D1_NETWORK_OR_RETRY_RE = re.compile(
    r"D1 (?:raw )?request failed:\s*(?:network error:|exhausted retries)",
    re.IGNORECASE,
)
_D1_PREFLIGHT_PREFIXES: tuple[str, ...] = (
    "missing env vars for d1 client:",
    "d1 request failed: httpx not installed",
    "d1 raw request failed: httpx not installed",
)
_D1_AMBIGUOUS_OR_OVERLOAD_RE = re.compile(
    r"(?:"
    r"d1 db is overloaded"
    r"|requests queued for too long"
    r"|sqlite_(?:busy|locked|ioerr|protocol)"
    r"|\btimed\s+out\b"
    r"|\b(?:request|gateway|read|connect)\s+timeout\b"
    r"|['\"]?code['\"]?\s*[:=]\s*(?:7429|7403)\b"
    r"|internal\s+(?:server\s+)?error"
    r")",
    re.IGNORECASE,
)
_D1_DEFINITE_SQL_ERROR_RE = re.compile(
    r"(?:"
    r"(?:['\"]?code['\"]?\s*[:=]\s*7500\b)"
    r"|sqlite_(?:constraint|error|mismatch|range|toobig|readonly|abort|schema)"
    r"|d1_(?:type_error|column_notfound)"
    r"|syntax error"
    r"|no such (?:table|column|function|index|trigger)"
    r"|has no column named"
    r"|constraint failed"
    r"|(?:unique|not null|foreign key|check) constraint"
    r"|datatype mismatch"
    r"|too many (?:sql variables|columns)"
    r"|like or glob pattern"
    r"|values for \d+ columns"
    r")",
    re.IGNORECASE,
)
_DEFINITE_NO_COMMIT_HTTP_STATUSES = frozenset({400, 401, 403, 404, 405, 413, 422})


@dataclass(frozen=True)
class InstallResult:
    installed: bool
    reason: str
    already_installed: bool = False
    outbox_recorded: bool = False


class _RoutingState:
    """Routing mode cache: 60s TTL in service, per-run pin in jobs (SPEC §3.7 D2, F5).

    Network I/O runs strictly outside `self._lock`. Read failures use a short
    non-pinned TTL and report `read_failed=True` so callers emit `unmirrored_context`.
    """

    def __init__(
        self,
        *,
        pin_per_run: bool,
        ttl_seconds: float = SERVICE_ROUTING_TTL_SECONDS,
        error_ttl_seconds: float = ERROR_ROUTING_TTL_SECONDS,
        max_retries: int = ROUTING_READ_MAX_RETRIES,
        retry_delay_seconds: float = ROUTING_RETRY_DELAY_SECONDS,
        provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._pin_per_run = pin_per_run
        self._ttl_seconds = ttl_seconds
        self._error_ttl_seconds = error_ttl_seconds
        self._max_retries = max(0, int(max_retries))
        self._retry_delay_seconds = max(0.0, float(retry_delay_seconds))
        self._provider = provider
        self._clock = clock
        self._sleep_fn = sleep_fn
        self._lock = threading.Lock()
        self._cached_mode: str | None = None
        self._cached_from_error: bool = False
        self._expires_at = 0.0
        self._warned_invalid = False

    def _read_strict(self) -> Any:
        """Return parsed JSON dict, None if key absent (404), or raise on transport/HTTP/JSON error."""
        if self._provider is not None:
            return self._provider()
        from services import kv_client

        raw = kv_client.get(ROUTING_KV_KEY, timeout=5.0, strict=True)
        if raw is None:
            return None
        try:
            return json.loads(raw.lstrip("\ufeff"))
        except (ValueError, TypeError) as exc:
            raise RuntimeError("kv_read_json_invalid") from exc

    def current_mode(self) -> tuple[str, bool]:
        """Return `(mode, read_failed)`.

        `read_failed` is True ONLY when a fresh KV lookup failed after retries
        (signalling the caller to record an `unmirrored_context` marker).
        """
        with self._lock:
            now = self._clock()
            if self._cached_mode is not None:
                if self._cached_from_error:
                    if now < self._expires_at:
                        # Still within short error cooldown: signal read_failed=True so each write
                        # records its touched tables dirty without hammering KV on every single statement.
                        return self._cached_mode, True
                elif self._pin_per_run or now < self._expires_at:
                    return self._cached_mode, False

        # Network I/O strictly OUTSIDE lock (CR Suggestion 1)
        last_error: Exception | None = None
        raw: Any = None
        for attempt in range(self._max_retries + 1):
            try:
                raw = self._read_strict()
                last_error = None
                break
            except Exception as exc:
                last_error = exc
                if attempt < self._max_retries and self._retry_delay_seconds > 0.0:
                    self._sleep_fn(self._retry_delay_seconds)

        now_after = self._clock()
        if last_error is not None:
            with self._lock:
                self._cached_mode = D1_ONLY_MODE
                self._cached_from_error = True
                self._expires_at = now_after + self._error_ttl_seconds
            logger.error(
                "[pg_mirror] routing_kv_read_failed key=%s attempts=%d error_type=%s",
                ROUTING_KV_KEY,
                self._max_retries + 1,
                type(last_error).__name__,
            )
            return D1_ONLY_MODE, True

        mode = raw.get("mode") if isinstance(raw, dict) else None
        if mode == DUAL_WRITE_MODE:
            resolved = DUAL_WRITE_MODE
        elif mode == D1_ONLY_MODE or raw is None:
            resolved = D1_ONLY_MODE
        else:
            resolved = D1_ONLY_MODE
            with self._lock:
                if not self._warned_invalid:
                    self._warned_invalid = True
                    logger.warning(
                        "[pg_mirror] invalid_routing_mode_fallback_d1_only key=%s",
                        ROUTING_KV_KEY,
                    )

        with self._lock:
            self._cached_mode = resolved
            self._cached_from_error = False
            self._expires_at = now_after + self._ttl_seconds
        return resolved, False


@dataclass
class _HookRuntime:
    source: str
    learning_db_id: str
    process_tables: tuple[str, ...]
    routing: _RoutingState
    conn_factory: Callable[[], Any] | None
    translator: Callable[..., Any] | None
    outbox_writer: Callable[..., bool] | None
    breaker: pg_apply.MirrorCircuitBreaker | None
    orig_post: Callable[..., Any]
    orig_post_raw: Callable[..., Any]
    d1_module: Any


_ACTIVE_HOOK: _HookRuntime | None = None


def _iter_exception_chain(exc: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        chain.append(cur)
        seen.add(id(cur))
        cur = cur.__cause__ or cur.__context__
    return chain


def is_d1_commit_outcome_unknown(exc: BaseException) -> bool:
    """Classify whether a D1 write exception has an unknown commit outcome (Card #925 / SPEC 12/23).

    Returns False ONLY when D1 definitely did NOT commit:
      - Explicit D1/SQLite storage capacity exhaustion (even if wrapped in HTTP 500)
      - Pre-flight local client errors (missing env vars / httpx missing before HTTP send)
      - Explicit D1 HTTP 4xx rejection (excluding 408 timeout & 429 overload) without
        overload/timeout indicators
      - Explicit D1 SQL error (HTTP 200 `success: false` with SQL code 7500 / SQLite
        constraint/syntax error, or direct SQLite SQL error without busy/locked/overload)

    Returns True (fail-safe: record `table_dirty` with `error_class=d1_commit_unknown`)
    for transport/network/timeout errors, HTTP 5xx (non-capacity), HTTP 408/429,
    unparseable JSON responses, overload errors, and any unrecognized error (SPEC rule #3).
    """
    try:
        import httpx as _httpx  # type: ignore[import-not-found]
    except Exception:
        _httpx = None

    chain = _iter_exception_chain(exc)

    # 1. Explicit transport / timeout / JSON parse exceptions are always unknown outcome.
    for item in chain:
        if isinstance(item, (TimeoutError, ConnectionError, OSError, json.JSONDecodeError)):
            return True
        if _httpx is not None and isinstance(item, _httpx.RequestError):
            return True
        if _D1_NETWORK_OR_RETRY_RE.search(str(item)):
            return True

    # 2. Explicit D1 storage capacity exhaustion (even on HTTP 500) -> definitely NOT committed.
    for item in chain:
        lowered = str(item).lower()
        if any(sub in lowered for sub in _D1_CAPACITY_EXHAUSTED_SUBSTRINGS):
            return False

    # 3. Local pre-flight errors before any HTTP request was sent -> definitely NOT committed.
    for item in chain:
        if isinstance(item, RuntimeError):
            lowered = str(item).lower()
            if any(lowered.startswith(prefix) for prefix in _D1_PREFLIGHT_PREFIXES):
                return False

    # 4. Explicit HTTP status response from D1 REST API.
    for item in chain:
        msg = str(item)
        m_http = _D1_HTTP_STATUS_RE.search(msg)
        if m_http:
            status_code = int(m_http.group(1))
            detail = m_http.group(2)
            if status_code in _DEFINITE_NO_COMMIT_HTTP_STATUSES:
                if _D1_AMBIGUOUS_OR_OVERLOAD_RE.search(detail):
                    return True
                return False
            # HTTP 408, 429, 5xx (non-capacity), etc. -> unknown outcome.
            return True

    # 5. Explicit HTTP 200 `success: false` payload from D1 REST API.
    for item in chain:
        msg = str(item)
        m_unsuc = _D1_UNSUCCESSFUL_RE.search(msg)
        if m_unsuc:
            detail = m_unsuc.group(1)
            if _D1_AMBIGUOUS_OR_OVERLOAD_RE.search(detail):
                return True
            if _D1_DEFINITE_SQL_ERROR_RE.search(detail):
                return False
            return True

    # 6. Direct SQLite/D1 SQL error without HTTP wrapper (e.g. test stubs / direct driver).
    for item in chain:
        msg = str(item)
        if _D1_AMBIGUOUS_OR_OVERLOAD_RE.search(msg):
            return True
        if _D1_DEFINITE_SQL_ERROR_RE.search(msg):
            return False

    # 7. SPEC Appendix 12/23 rule #3: when uncertain, treat as unknown outcome.
    return True


def _extract_single_write_intent(body: Any) -> tuple[tuple[str, ...], int, bool]:
    """Inspect a single-statement D1 request body without needing a response."""
    if not isinstance(body, dict):
        return (), 0, False
    sql = body.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        return (), 0, False
    is_write, is_ddl = pg_apply.classify_sql_verb(sql)
    if not is_write and not is_ddl:
        return (), 0, False
    return pg_apply.extract_table_hints(sql), 1, True


def _extract_batch_write_intent(body: Any) -> tuple[tuple[str, ...], int, bool]:
    """Inspect a batch D1 `/raw` request body without needing a response."""
    if not isinstance(body, dict):
        return (), 0, False
    batch = body.get("batch")
    if not isinstance(batch, list) or not batch:
        return _extract_single_write_intent(body)
    tables: list[str] = []
    write_count = 0
    for stmt in batch:
        if not isinstance(stmt, dict):
            continue
        sql = stmt.get("sql")
        if not isinstance(sql, str) or not sql.strip():
            continue
        is_write, is_ddl = pg_apply.classify_sql_verb(sql)
        if not is_write and not is_ddl:
            continue
        write_count += 1
        for tbl in pg_apply.extract_table_hints(sql):
            if tbl not in tables:
                tables.append(tbl)
    return tuple(tables), write_count, write_count > 0


def _record_d1_commit_unknown_marker(
    runtime: _HookRuntime,
    *,
    touched_tables: Sequence[str],
    entry_count: int,
    exc: BaseException,
) -> None:
    """SPEC Appendix 12/23 (Card #925): write `table_dirty` (`error_class=d1_commit_unknown`)
    before rethrowing an unknown-outcome D1 learning write error under dual-write.

    NEVER raises and NEVER masks the original D1 exception; logs S-F-safe ERROR on failure.
    """
    try:
        mode, read_failed = runtime.routing.current_mode()
        if read_failed:
            writer = runtime.outbox_writer or pg_apply.write_outbox_entry
            _write_unmirrored_marker(
                writer=writer,
                source=runtime.source,
                reason="routing_kv_read_failed",
                process_tables=runtime.process_tables,
                touched_tables=touched_tables,
                entry_count=entry_count,
                flush_prefix="routing-kv-err",
            )
            return
        if mode != DUAL_WRITE_MODE:
            return

        real_tables = pg_apply.resolve_real_learning_tables(
            preferred=touched_tables,
            fallback_all=False,
        )
        if not real_tables:
            real_tables = pg_apply.resolve_real_learning_tables(
                preferred=runtime.process_tables,
                fallback_all=True,
            )
        if not real_tables:
            logger.critical(
                "[pg_mirror] d1_commit_unknown_fail_closed_no_catalog source=%s error_type=%s",
                runtime.source,
                type(exc).__name__,
            )
            return

        flush_id = f"d1-unknown-{uuid.uuid4().hex}"
        writer = runtime.outbox_writer or pg_apply.write_outbox_entry
        token = _IN_HOOK.set(True)
        try:
            ok = bool(
                writer(
                    flush_id=flush_id,
                    source=runtime.source,
                    kind="table_dirty",
                    tables=real_tables,
                    entry_count=entry_count,
                    error_class=D1_COMMIT_UNKNOWN_ERROR_CLASS,
                    payload=None,
                )
            )
        finally:
            _IN_HOOK.reset(token)

        if ok:
            logger.warning(
                "[pg_mirror] d1_commit_unknown_marked flush_id=%s source=%s tables=%s entry_count=%d error_type=%s",
                flush_id,
                runtime.source,
                list(real_tables),
                entry_count,
                type(exc).__name__,
            )
        else:
            logger.error(
                "[pg_mirror] d1_commit_unknown_marker_write_failed flush_id=%s source=%s tables=%s entry_count=%d error_type=%s",
                flush_id,
                runtime.source,
                list(real_tables),
                entry_count,
                type(exc).__name__,
            )
    except Exception as marker_exc:
        logger.error(
            "[pg_mirror] d1_commit_unknown_marker_exception source=%s entry_count=%d error_type=%s marker_error_type=%s",
            runtime.source,
            entry_count,
            type(exc).__name__,
            type(marker_exc).__name__,
        )


def _extract_single_write_entry(body: Any, data: Any) -> tuple[dict[str, Any] | None, bool]:
    if not isinstance(body, dict) or not isinstance(data, dict):
        return None, False
    sql = body.get("sql")
    if not isinstance(sql, str) or not sql.strip():
        return None, False
    is_write, is_ddl = pg_apply.classify_sql_verb(sql)
    if is_ddl:
        return {"sql": sql, "params": list(body.get("params") or []), "d1_meta": {}}, True
    if not is_write:
        return None, False

    results = data.get("result") or []
    first_item = results[0] if isinstance(results, list) and results and isinstance(results[0], dict) else {}
    if first_item.get("success") is False:
        return None, False
    meta = first_item.get("meta") if isinstance(first_item.get("meta"), dict) else {}
    return (
        {
            "seq": 1,
            "group": "g0",
            "sql": sql,
            "params": list(body.get("params") or []),
            "d1_meta": {
                "changes": meta.get("changes"),
                "last_row_id": meta.get("last_row_id"),
            },
        },
        False,
    )


def _extract_batch_write_entries(body: Any, data: Any) -> tuple[list[dict[str, Any]], list[str]]:
    if not isinstance(body, dict) or not isinstance(data, dict):
        return [], []
    batch = body.get("batch")
    if not isinstance(batch, list) or not batch:
        return [], []
    results = data.get("result") or []
    entries: list[dict[str, Any]] = []
    ddl_tables: list[str] = []
    seq = 0
    for idx, stmt in enumerate(batch):
        if not isinstance(stmt, dict):
            continue
        sql = stmt.get("sql")
        if not isinstance(sql, str) or not sql.strip():
            continue
        item = results[idx] if idx < len(results) and isinstance(results[idx], dict) else {}
        if item.get("success") is False:
            continue
        is_write, is_ddl = pg_apply.classify_sql_verb(sql)
        if is_ddl:
            for tbl in pg_apply.extract_table_hints(sql) or ("__ddl_learning__",):
                if tbl not in ddl_tables:
                    ddl_tables.append(tbl)
            continue
        if not is_write:
            continue
        seq += 1
        meta = item.get("meta") if isinstance(item.get("meta"), dict) else {}
        entries.append(
            {
                "seq": seq,
                "group": "batch0",
                "sql": sql,
                "params": list(stmt.get("params") or []),
                "d1_meta": {
                    "changes": meta.get("changes"),
                    "last_row_id": meta.get("last_row_id"),
                },
            }
        )
    return entries, ddl_tables


def _write_unmirrored_marker(
    *,
    writer: Callable[..., bool],
    source: str,
    reason: str,
    process_tables: Sequence[str] = (),
    touched_tables: Sequence[str] = (),
    entry_count: int = 0,
    flush_prefix: str = "unmirrored",
) -> bool:
    """Write a concrete-table `table_dirty` marker carrying an explicit `unmirrored_context:<reason>` (F11).

    NEVER writes `__all_learning__` or any synthetic unknown table name that `#748` catch-up
    would quarantine. If no concrete learning tables can be resolved (missing both S1-0
    inventory and `learning.sql`), fails closed (logs CRITICAL and returns False without
    emitting a broken sentinel row).
    """
    real_tables = pg_apply.resolve_real_learning_tables(
        preferred=process_tables,
        touched=touched_tables,
        fallback_all=True,
    )
    error_class = f"unmirrored_context:{reason}" if reason else "unmirrored_context"
    if not real_tables:
        logger.critical(
            "[pg_mirror] unmirrored_marker_fail_closed_no_catalog source=%s error_class=%s",
            source,
            error_class,
        )
        return False
    token = _IN_HOOK.set(True)
    try:
        return bool(
            writer(
                flush_id=f"{flush_prefix}-{uuid.uuid4().hex}",
                source=source,
                kind="table_dirty",
                tables=real_tables,
                entry_count=entry_count,
                error_class=error_class,
                payload=None,
            )
        )
    except Exception:
        logger.error(
            "[pg_mirror] unmirrored_marker_write_failed source=%s error_class=%s",
            source,
            error_class,
        )
        return False
    finally:
        _IN_HOOK.reset(token)


def _record_routing_failure_marker(runtime: _HookRuntime, entries: Sequence[dict[str, Any]], ddl_tables: Sequence[str]) -> None:
    """F5 + F11: write visible `unmirrored_context:routing_kv_read_failed` marker with real tables."""
    touched: list[str] = list(ddl_tables)
    for entry in entries:
        for tbl in pg_apply.extract_table_hints(entry.get("sql", "")):
            if tbl not in touched:
                touched.append(tbl)
    writer = runtime.outbox_writer or pg_apply.write_outbox_entry
    _write_unmirrored_marker(
        writer=writer,
        source=runtime.source,
        reason="routing_kv_read_failed",
        process_tables=runtime.process_tables,
        touched_tables=touched,
        entry_count=len(entries) + len(ddl_tables),
        flush_prefix="routing-kv-err",
    )


def _dispatch_mirror(runtime: _HookRuntime, entries: list[dict[str, Any]], ddl_tables: list[str]) -> None:
    token = _IN_HOOK.set(True)
    try:
        if ddl_tables:
            writer = runtime.outbox_writer or pg_apply.write_outbox_entry
            real_ddl_tables = pg_apply.resolve_real_learning_tables(
                preferred=ddl_tables,
                touched=runtime.process_tables,
                fallback_all=True,
            )
            if real_ddl_tables:
                writer(
                    flush_id=f"ddl-{uuid.uuid4().hex}",
                    source=runtime.source,
                    kind="table_dirty",
                    tables=real_ddl_tables,
                    entry_count=len(ddl_tables),
                    error_class="ddl_seen",
                    payload=None,
                )
            logger.warning(
                "[pg_mirror] ddl_seen source=%s tables=%s",
                runtime.source,
                list(real_ddl_tables),
            )
        if entries:
            flush_id = f"ctrl-{uuid.uuid4().hex}"
            pg_apply.apply_flush(
                {
                    "flush_id": flush_id,
                    "source": runtime.source,
                    "entries": entries,
                },
                conn_factory=runtime.conn_factory,
                translator=runtime.translator,
                outbox_writer=runtime.outbox_writer,
                breaker=runtime.breaker,
                write_outbox_on_failure=True,
            )
    except ImportError:
        # CR r3 Suggestion 2 / F11: missing pg_mirror.translate must record visible unmirrored_context
        # marker (never silently skip mirroring for the whole process).
        logger.error("[pg_mirror] hook_translate_import_failed source=%s", runtime.source)
        touched = [
            tbl
            for entry in entries
            for tbl in pg_apply.extract_table_hints(entry.get("sql", ""))
        ]
        writer = runtime.outbox_writer or pg_apply.write_outbox_entry
        _write_unmirrored_marker(
            writer=writer,
            source=runtime.source,
            reason="translate_import_error",
            process_tables=runtime.process_tables,
            touched_tables=touched,
            entry_count=len(entries),
            flush_prefix="translate-import-err",
        )
    except Exception:
        # Mirror must NEVER disrupt D1 business execution (SPEC §3.2 #4), but must stay visible.
        logger.error("[pg_mirror] hook_dispatch_failed source=%s", runtime.source)
        touched = [
            tbl
            for entry in entries
            for tbl in pg_apply.extract_table_hints(entry.get("sql", ""))
        ]
        writer = runtime.outbox_writer or pg_apply.write_outbox_entry
        _write_unmirrored_marker(
            writer=writer,
            source=runtime.source,
            reason="hook_dispatch_failed",
            process_tables=runtime.process_tables,
            touched_tables=touched,
            entry_count=len(entries),
            flush_prefix="hook-dispatch-err",
        )
    finally:
        _IN_HOOK.reset(token)


def install(
    *,
    source: str = "controller:unknown",
    process_tables: Sequence[str] | None = None,
    pin_per_run: bool | None = None,
    d1_module: Any = None,
    conn_factory: Callable[[], Any] | None = None,
    translator: Callable[..., Any] | None = None,
    outbox_writer: Callable[..., bool] | None = None,
    routing_provider: Callable[[], Any] | None = None,
    routing_error_ttl_seconds: float = ERROR_ROUTING_TTL_SECONDS,
    routing_max_retries: int = ROUTING_READ_MAX_RETRIES,
    routing_retry_delay_seconds: float = ROUTING_RETRY_DELAY_SECONDS,
    routing_clock: Callable[[], float] = time.monotonic,
    breaker: pg_apply.MirrorCircuitBreaker | None = None,
    env: Mapping[str, str] | None = None,
) -> InstallResult:
    """Install the D1 -> PG mirror hook onto `services.d1_client._post` and `_post_raw`.

    Fail-visible (SECURITY_REVIEW §10-1): if target functions are missing/renamed or
    `CF_D1_LEARNING_DB_ID` is absent, logs an error and records an `unmirrored_context`
    outbox marker instead of crashing or silently ignoring the failure.
    """
    global _ACTIVE_HOOK
    env_map = os.environ if env is None else env
    inv_key = "controller:service" if source == "controller:ml-controller" else source
    tables_tuple = (
        tuple(str(t) for t in process_tables)
        if process_tables is not None
        else pg_apply.load_process_tables(inv_key)
    )
    writer = outbox_writer if outbox_writer is not None else (lambda **kw: pg_apply.write_outbox_entry(env=env_map, **kw))

    def _record_install_failure(reason: str) -> InstallResult:
        resolved_tables = pg_apply.resolve_real_learning_tables(
            preferred=tables_tuple,
            fallback_all=True,
        )
        logger.error(
            "[pg_mirror] hook_install_failed source=%s reason=%s table_count=%d",
            source,
            reason,
            len(resolved_tables),
        )
        recorded = _write_unmirrored_marker(
            writer=writer,
            source=source,
            reason=reason,
            process_tables=resolved_tables,
            entry_count=0,
            flush_prefix="unmirrored",
        )
        effective_reason = reason if resolved_tables else f"{reason}:no_real_learning_tables"
        return InstallResult(installed=False, reason=effective_reason, outbox_recorded=recorded)

    with _INSTALL_LOCK:
        target_mod = d1_module
        if target_mod is None:
            try:
                from services import d1_client as target_mod
            except Exception:
                return _record_install_failure("d1_client_import_failed")

        orig_post = getattr(target_mod, "_post", None)
        orig_post_raw = getattr(target_mod, "_post_raw", None)
        if not callable(orig_post) or not callable(orig_post_raw):
            return _record_install_failure("d1_client_transport_missing")

        learning_db_id = (env_map.get("CF_D1_LEARNING_DB_ID") or "").strip()
        if not learning_db_id:
            return _record_install_failure("learning_db_id_missing")

        if _ACTIVE_HOOK is not None and _ACTIVE_HOOK.d1_module is target_mod and getattr(orig_post, "_pg_mirror_wrapped", False):
            _ACTIVE_HOOK.source = source
            _ACTIVE_HOOK.learning_db_id = learning_db_id
            if tables_tuple:
                _ACTIVE_HOOK.process_tables = tables_tuple
            return InstallResult(installed=True, reason="already_installed", already_installed=True)

        # Unwrap if previously wrapped on a different runtime instance
        base_post = getattr(orig_post, "__wrapped__", orig_post)
        base_post_raw = getattr(orig_post_raw, "__wrapped__", orig_post_raw)

        effective_pin = (source != "controller:ml-controller") if pin_per_run is None else bool(pin_per_run)
        routing_state = _RoutingState(
            pin_per_run=effective_pin,
            error_ttl_seconds=routing_error_ttl_seconds,
            max_retries=routing_max_retries,
            retry_delay_seconds=routing_retry_delay_seconds,
            provider=routing_provider,
            clock=routing_clock,
        )
        runtime = _HookRuntime(
            source=source,
            learning_db_id=learning_db_id,
            process_tables=tables_tuple,
            routing=routing_state,
            conn_factory=conn_factory,
            translator=translator,
            outbox_writer=outbox_writer,
            breaker=breaker,
            orig_post=base_post,
            orig_post_raw=base_post_raw,
            d1_module=target_mod,
        )

        @functools.wraps(base_post)
        def wrapped_post(body: dict, timeout: float = 60.0, database_id: str | None = None) -> dict:
            try:
                data = base_post(body, timeout=timeout, database_id=database_id)
            except Exception as exc:
                if not _IN_HOOK.get():
                    try:
                        resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
                        if resolved_db == runtime.learning_db_id:
                            touched_tables, write_count, is_write = _extract_single_write_intent(body)
                            if is_write and is_d1_commit_outcome_unknown(exc):
                                _record_d1_commit_unknown_marker(
                                    runtime,
                                    touched_tables=touched_tables,
                                    entry_count=write_count,
                                    exc=exc,
                                )
                    except Exception as guard_exc:
                        logger.error(
                            "[pg_mirror] d1_commit_unknown_guard_failed source=%s error_type=%s guard_error_type=%s",
                            runtime.source,
                            type(exc).__name__,
                            type(guard_exc).__name__,
                        )
                raise
            if _IN_HOOK.get():
                return data
            try:
                resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
                if resolved_db != runtime.learning_db_id:
                    return data
                # Suggestion 1: classify write BEFORE touching KV routing (reads incur 0 KV calls).
                entry, is_ddl = _extract_single_write_entry(body, data)
                if entry is None:
                    return data
                mode, read_failed = runtime.routing.current_mode()
                if read_failed:
                    ddl_tbls = list(pg_apply.extract_table_hints(entry["sql"]) or ("__ddl_learning__",)) if is_ddl else []
                    _record_routing_failure_marker(runtime, [] if is_ddl else [entry], ddl_tbls)
                    return data
                if mode != DUAL_WRITE_MODE:
                    return data
                if is_ddl:
                    ddl_tables = list(pg_apply.extract_table_hints(entry["sql"]) or ("__ddl_learning__",))
                    _dispatch_mirror(runtime, [], ddl_tables)
                else:
                    _dispatch_mirror(runtime, [entry], [])
            except Exception as hook_exc:
                logger.error(
                    "[pg_mirror] hook_post_mirror_failed source=%s error_type=%s",
                    runtime.source,
                    type(hook_exc).__name__,
                )
            return data

        @functools.wraps(base_post_raw)
        def wrapped_post_raw(
            body: dict,
            timeout: float = 60.0,
            database_id: str | None = None,
            max_attempts: int | None = None,
        ) -> dict:
            kwargs: dict[str, Any] = {"timeout": timeout, "database_id": database_id}
            if max_attempts is not None:
                kwargs["max_attempts"] = max_attempts
            try:
                data = base_post_raw(body, **kwargs)
            except Exception as exc:
                if not _IN_HOOK.get():
                    try:
                        resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
                        if resolved_db == runtime.learning_db_id:
                            touched_tables, write_count, has_write = _extract_batch_write_intent(body)
                            if has_write and is_d1_commit_outcome_unknown(exc):
                                _record_d1_commit_unknown_marker(
                                    runtime,
                                    touched_tables=touched_tables,
                                    entry_count=write_count,
                                    exc=exc,
                                )
                    except Exception as guard_exc:
                        logger.error(
                            "[pg_mirror] d1_commit_unknown_guard_failed source=%s error_type=%s guard_error_type=%s",
                            runtime.source,
                            type(exc).__name__,
                            type(guard_exc).__name__,
                        )
                raise
            if _IN_HOOK.get():
                return data
            try:
                resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
                if resolved_db != runtime.learning_db_id:
                    return data
                # Suggestion 1: extract write entries BEFORE touching KV routing.
                entries, ddl_tables = _extract_batch_write_entries(body, data)
                if not entries and not ddl_tables:
                    return data
                mode, read_failed = runtime.routing.current_mode()
                if read_failed:
                    _record_routing_failure_marker(runtime, entries, ddl_tables)
                    return data
                if mode != DUAL_WRITE_MODE:
                    return data
                _dispatch_mirror(runtime, entries, ddl_tables)
            except Exception as hook_exc:
                logger.error(
                    "[pg_mirror] hook_post_raw_mirror_failed source=%s error_type=%s",
                    runtime.source,
                    type(hook_exc).__name__,
                )
            return data

        setattr(wrapped_post, "_pg_mirror_wrapped", True)
        setattr(wrapped_post_raw, "_pg_mirror_wrapped", True)
        target_mod._post = wrapped_post
        target_mod._post_raw = wrapped_post_raw
        _ACTIVE_HOOK = runtime
        return InstallResult(installed=True, reason="installed")


def uninstall(d1_module: Any = None) -> None:
    """Restore original `d1_client._post` and `_post_raw` (for tests)."""
    global _ACTIVE_HOOK
    with _INSTALL_LOCK:
        target_mod = d1_module or (_ACTIVE_HOOK.d1_module if _ACTIVE_HOOK is not None else None)
        if target_mod is not None:
            for attr in ("_post", "_post_raw"):
                current = getattr(target_mod, attr, None)
                if current is not None and getattr(current, "_pg_mirror_wrapped", False):
                    setattr(target_mod, attr, getattr(current, "__wrapped__", current))
        _ACTIVE_HOOK = None


def is_installed(d1_module: Any = None) -> bool:
    """Return True when both `_post` and `_post_raw` on d1_client are hook wrappers."""
    target_mod = d1_module
    if target_mod is None:
        from services import d1_client as target_mod
    return bool(
        getattr(getattr(target_mod, "_post", None), "_pg_mirror_wrapped", False)
        and getattr(getattr(target_mod, "_post_raw", None), "_pg_mirror_wrapped", False)
    )


def record_unmirrored_modal_dispatch(
    process_key: str,
    *,
    process_tables: Sequence[str] | None = None,
    routing_provider: Callable[[], Any] | None = None,
    outbox_writer: Callable[..., bool] | None = None,
    env: Mapping[str, str] | None = None,
) -> bool:
    """Record an `unmirrored_context` table_dirty marker on the caller when dispatching
    a workload to Modal (which never mounts `pg_mirror/`).

    F4: reads the process table list from S1-0 `learning_writer_inventory.json`.
    If the workload has zero learning tables in S1-0 (e.g. strategy mining writes only
    to research/ops D1), returns False immediately with zero KV/D1 calls.
    """
    tables = (
        tuple(str(t) for t in process_tables if t)
        if process_tables is not None
        else pg_apply.load_process_tables(process_key)
    )
    if not tables:
        return False

    if routing_provider is not None:
        mode, read_failed = _RoutingState(pin_per_run=False, provider=routing_provider).current_mode()
    elif _ACTIVE_HOOK is not None:
        mode, read_failed = _ACTIVE_HOOK.routing.current_mode()
    else:
        mode, read_failed = _RoutingState(pin_per_run=False).current_mode()

    if not read_failed and mode != DUAL_WRITE_MODE:
        return False

    writer = outbox_writer or pg_apply.write_outbox_entry
    token = _IN_HOOK.set(True)
    try:
        return bool(
            writer(
                flush_id=f"unmirrored-modal-{uuid.uuid4()}",
                source=process_key,
                kind="table_dirty",
                tables=tables,
                entry_count=0,
                error_class="unmirrored_context",
                payload=None,
                env=env,
            )
        )
    except Exception:
        logger.error(
            "pg_mirror_modal_unmirrored_marker_failed source=%s table_count=%d",
            process_key,
            len(tables),
        )
        return False
    finally:
        _IN_HOOK.reset(token)
