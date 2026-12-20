"""Process-entry hook for controller learning D1 shadow writes.

Single owner: Card #787 (S1-3).

Contracts (SPEC §3.4, §3.7; SECURITY_REVIEW §10-1):
  - Lives strictly under `ml-controller/pg_mirror/`; NEVER modifies `ml-controller/services/`.
  - Patches ONLY the lowest-level transports `services.d1_client._post` and
    `services.d1_client._post_raw`, filtering by `database_id == CF_D1_LEARNING_DB_ID`.
  - Callers that bound high-level functions at import time (`from services.d1_client
    import query`) still resolve `_post` through module globals at call time and
    are automatically intercepted.
  - Write detection inspects the first effective SQL token (including CTE writes),
    never relying on which wrapper function (`query` vs `execute`) was called.
  - Routing switch reads KV `db:routing:v1:learning` (missing/error/invalid -> `d1_only`;
    cached 60s in service, pinned per run in jobs).
  - Install failure (renamed target function, missing learning DB id) NEVER crashes
    the process; it emits an alert log and writes an `unmirrored_context` outbox
    marker so it is never silently missed.
"""
from __future__ import annotations

import functools
import logging
import os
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
SERVICE_ROUTING_TTL_SECONDS = 60.0

_IN_HOOK: ContextVar[bool] = ContextVar("pg_mirror_in_hook", default=False)
_INSTALL_LOCK = threading.Lock()


@dataclass(frozen=True)
class InstallResult:
    installed: bool
    reason: str
    already_installed: bool = False
    outbox_recorded: bool = False


class _RoutingState:
    """Routing mode cache: 60s TTL in service, per-run pin in jobs (SPEC §3.7 D2)."""

    def __init__(
        self,
        *,
        pin_per_run: bool,
        ttl_seconds: float = SERVICE_ROUTING_TTL_SECONDS,
        provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._pin_per_run = pin_per_run
        self._ttl_seconds = ttl_seconds
        self._provider = provider
        self._clock = clock
        self._lock = threading.Lock()
        self._cached_mode: str | None = None
        self._expires_at = 0.0
        self._warned_invalid = False

    def _read_raw(self) -> Any:
        if self._provider is not None:
            return self._provider()
        try:
            from services import kv_client

            return kv_client.get_json(ROUTING_KV_KEY, default=None, timeout=5.0)
        except Exception:
            return None

    def current_mode(self) -> str:
        with self._lock:
            now = self._clock()
            if self._cached_mode is not None:
                if self._pin_per_run or now < self._expires_at:
                    return self._cached_mode

            raw = self._read_raw()
            mode = raw.get("mode") if isinstance(raw, dict) else None
            if mode == DUAL_WRITE_MODE:
                resolved = DUAL_WRITE_MODE
            elif mode == D1_ONLY_MODE:
                resolved = D1_ONLY_MODE
            else:
                resolved = D1_ONLY_MODE
                if raw is not None and not self._warned_invalid:
                    self._warned_invalid = True
                    logger.warning(
                        "[pg_mirror] invalid_routing_mode_fallback_d1_only key=%s",
                        ROUTING_KV_KEY,
                    )

            self._cached_mode = resolved
            self._expires_at = now + self._ttl_seconds
            return resolved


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


def _dispatch_mirror(runtime: _HookRuntime, entries: list[dict[str, Any]], ddl_tables: list[str]) -> None:
    token = _IN_HOOK.set(True)
    try:
        if ddl_tables:
            writer = runtime.outbox_writer or pg_apply.write_outbox_entry
            writer(
                flush_id=f"ddl-{uuid.uuid4().hex}",
                source=runtime.source,
                kind="table_dirty",
                tables=ddl_tables,
                entry_count=len(ddl_tables),
                error_class="ddl_seen",
                payload=None,
            )
            logger.warning(
                "[pg_mirror] ddl_seen source=%s tables=%s",
                runtime.source,
                ddl_tables,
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
    except Exception:
        # Mirror must NEVER disrupt D1 business execution (SPEC §3.2 #4).
        logger.error("[pg_mirror] hook_dispatch_failed source=%s", runtime.source)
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
    tables_tuple = tuple(str(t) for t in (process_tables or ()))
    writer = outbox_writer if outbox_writer is not None else (lambda **kw: pg_apply.write_outbox_entry(env=env_map, **kw))

    def _record_install_failure(reason: str) -> InstallResult:
        logger.error(
            "[pg_mirror] hook_install_failed source=%s reason=%s tables=%s",
            source,
            reason,
            list(tables_tuple),
        )
        token = _IN_HOOK.set(True)
        try:
            recorded = bool(
                writer(
                    flush_id=f"unmirrored-{uuid.uuid4().hex}",
                    source=source,
                    kind="table_dirty",
                    tables=tables_tuple or ("__all_learning__",),
                    entry_count=0,
                    error_class="unmirrored_context",
                    payload=None,
                )
            )
        except Exception:
            recorded = False
        finally:
            _IN_HOOK.reset(token)
        return InstallResult(installed=False, reason=reason, outbox_recorded=recorded)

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
            provider=routing_provider,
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
            data = base_post(body, timeout=timeout, database_id=database_id)
            if _IN_HOOK.get():
                return data
            resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
            if resolved_db != runtime.learning_db_id:
                return data
            if runtime.routing.current_mode() != DUAL_WRITE_MODE:
                return data
            entry, is_ddl = _extract_single_write_entry(body, data)
            if is_ddl and entry is not None:
                ddl_tables = list(pg_apply.extract_table_hints(entry["sql"]) or ("__ddl_learning__",))
                _dispatch_mirror(runtime, [], ddl_tables)
            elif entry is not None:
                _dispatch_mirror(runtime, [entry], [])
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
            data = base_post_raw(body, **kwargs)
            if _IN_HOOK.get():
                return data
            resolved_db = (database_id or getattr(target_mod, "CF_D1_DB_ID", "") or "").strip()
            if resolved_db != runtime.learning_db_id:
                return data
            if runtime.routing.current_mode() != DUAL_WRITE_MODE:
                return data
            entries, ddl_tables = _extract_batch_write_entries(body, data)
            if entries or ddl_tables:
                _dispatch_mirror(runtime, entries, ddl_tables)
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
