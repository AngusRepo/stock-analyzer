"""Card #988 W1: Controller single-entry PostgreSQL D1 adapter, psycopg pool (max 4),
request/job routing scope (`contextvars.ContextVar`), SQL registry lookup hook, and
strict D1/PG type & return fidelity.

SPEC: output/cloudsql-wiring-20261227/SPEC.md (§1, §2 W1)

Invariants:
  1. D1 zero-regression: when a domain's routing engine is `'d1'`, `d1_client` and
     `DomainD1Client` run their original Cloudflare D1 REST/Worker path untouched.
  2. Exact registry lookup (never runtime SQL translation): PG mode looks up the
     exact D1 SQL string in `PgSqlRegistry` (populated in W2 via
     `ml-controller/services/generated/pg_sql_registry.json`). Missing entries
     fail closed with `pg_sql_missing:<sha8>` and NEVER fall back to D1.
  3. Bounded psycopg connection pool: max 4 connections per OS process (fork-safe
     per PID), reusing healthy idle connections and closing broken ones.
  4. Routing read ONCE per HTTP request / Cloud Run Job start via `ContextVar`
     (`pg_native_routing.flow_routing_scope`). Missing scope respects KV
     `db:routing:strict` (off -> D1 fallback + counter `db_routing_scope_missing:<entry>`;
     on -> fail-closed exception).
  5. Exact 11-rule SPEC §2 type & return fidelity (`bigint` <= 2^53-1, `numeric` -> float,
     `boolean` -> 0/1, `json`/`jsonb` -> raw str, timestamps/dates -> raw text str,
     `NULL` vs `""`, `undefined`/sentinel param rejection, `meta.changes`,
     `meta.last_row_id` strictly from `RETURNING id`, atomic batch rollback,
     redacted errors carrying ONLY code, domain, sha8).
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import datetime as _dt
import decimal
import json
import logging
import os
import queue
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence

from services.pg_native_routing import (
    DomainRoutingConfigError,
    DomainRoutingDecision,
    FlowRoutingContext,
    PgExecutionError,
    PsycopgPgTransport,
    ROUTING_DEFAULT_REF,
    VALID_DOMAINS,
    current_flow_routing,
    flow_routing_scope,
    is_routing_default,
    parse_domain_routing_raw,
    resolve_domain_routing_from_kv,
    routing_kv_key,
    set_default_pg_transport_resolver,
)

from services.pg_sql_registry_loader import d1_sql_sha8

logger = logging.getLogger(__name__)

DB_ROUTING_STRICT_KV_KEY = "db:routing:strict"
MAX_POOL_CONNECTIONS = 4
MAX_SAFE_BIGINT = (1 << 53) - 1  # 9007199254740991
MIN_SAFE_BIGINT = -MAX_SAFE_BIGINT

# PostgreSQL built-in OIDs whose wire text must NOT be auto-decoded to Python dict/list/date/datetime
_RAW_TEXT_OIDS: tuple[int, ...] = (
    114,   # json
    3802,  # jsonb
    1082,  # date
    1083,  # time
    1114,  # timestamp without time zone
    1184,  # timestamptz
    1266,  # timetz
)

_SQLSTATE_RE = re.compile(r"^[0-9A-Z]{5}$")
_RETURNING_ID_RE = re.compile(r'\bRETURNING\b[\s\S]*?\b(?:id|"id")\b', re.IGNORECASE)
_DYNAMIC_LIST_RE = re.compile(r"\(\s*\?(?:\s*,\s*\?)+\s*\)")
_DYNAMIC_TUPLES_RE = re.compile(r"\(\?\+\)(?:\s*,\s*\(\?\+\))+")

_DOMAIN_ENV_MAP: tuple[tuple[str, str], ...] = (
    ("core", "CF_D1_CORE_DB_ID"),
    ("market", "CF_D1_MARKET_DB_ID"),
    ("learning", "CF_D1_LEARNING_DB_ID"),
    ("ops", "CF_D1_OPS_DB_ID"),
    ("execution", "CF_D1_EXECUTION_DB_ID"),
    ("paper", "CF_D1_PAPER_DB_ID"),
    ("research", "CF_D1_RESEARCH_DB_ID"),
)

_DEFAULT_GENERATED_REGISTRY_PATH = (
    Path(__file__).resolve().parent / "generated" / "pg_sql_registry.json"
)


class _UndefinedParamType:
    """Explicit JS-equivalent undefined sentinel rejected on bind (matching D1)."""

    def __repr__(self) -> str:
        return "UNDEFINED_PARAM"


UNDEFINED_PARAM = _UndefinedParamType()


class PgSqlMissingError(RuntimeError):
    """Sanitized fail-closed error when a D1 SQL statement is absent from the PG registry."""

    def __init__(self, domain: str, sha8: str) -> None:
        super().__init__(f"pg_sql_missing:{sha8}")
        self.code = "pg_sql_missing"
        self.domain = domain
        self.sha8 = sha8


def sql_sha8(sql: str) -> str:
    return d1_sql_sha8(str(sql or ""))


def normalize_dynamic_sql_pattern(sql: str) -> str:
    """Collapse repeated `?` lists / multi-row VALUES tuples for W2 dynamic template matching."""
    collapsed = " ".join(str(sql or "").strip().split())
    collapsed = _DYNAMIC_LIST_RE.sub("(?+)", collapsed)
    return _DYNAMIC_TUPLES_RE.sub("(?+)+", collapsed)


def resolve_domain_for_database_id(
    database_id: str | None,
    *,
    env: Mapping[str, str] | None = None,
) -> str | None:
    """Map a D1 `database_id` to its canonical StockVision domain name (or None if legacy/unknown)."""
    target = str(database_id or "").strip()
    if not target:
        return None
    source = os.environ if env is None else env
    for domain, env_key in _DOMAIN_ENV_MAP:
        configured = str(source.get(env_key) or "").strip()
        if configured and configured == target:
            return domain
    return None


# ─── Pluggable PG SQL Registry (W2 hooks `generated/pg_sql_registry.json` here) ─

@dataclass(frozen=True)
class PgSqlRegistryEntry:
    d1_sql: str
    pg_sql: str
    domain: str
    direction: str  # "read" | "write"
    locks: tuple[str, ...] = ()
    param_map: tuple[int, ...] | None = None
    returns_id: bool = False


@dataclass(frozen=True)
class PgDynamicSqlTemplate:
    template_id: str
    domain: str
    direction: str  # "read" | "write"
    pattern: str
    render: Callable[[str, Sequence[Any]], tuple[str, Sequence[Any]]]
    locks: tuple[str, ...] = ()
    returns_id: bool = False
    matcher: Callable[[str], bool] | None = None


@dataclass(frozen=True)
class PgResolvedSql:
    pg_sql: str
    params: tuple[Any, ...]
    direction: str
    locks: tuple[str, ...]
    returns_id: bool
    sha8: str


def _apply_param_map(
    params: Sequence[Any],
    param_map: Sequence[int] | None,
    domain: str,
    sha8: str,
) -> tuple[Any, ...]:
    if param_map is None:
        return tuple(params)
    mapped: list[Any] = []
    for idx in param_map:
        if not isinstance(idx, int) or isinstance(idx, bool) or idx < 0 or idx >= len(params):
            raise PgExecutionError("pg_param_map_out_of_bounds", domain, sha8)
        mapped.append(params[idx])
    return tuple(mapped)


class PgSqlRegistry:
    """Exact-match + dynamic-template PG SQL registry (never runtime SQL translation)."""

    def __init__(
        self,
        entries: Sequence[PgSqlRegistryEntry] = (),
        dynamic_templates: Sequence[PgDynamicSqlTemplate] = (),
    ) -> None:
        self._exact: dict[tuple[str, str], PgSqlRegistryEntry] = {}
        self._exact_pg: dict[tuple[str, str], PgSqlRegistryEntry] = {}
        self._dynamic: dict[tuple[str, str], list[PgDynamicSqlTemplate]] = {}
        for entry in entries:
            pg_sql = (entry.pg_sql or "").strip()
            if not pg_sql or pg_sql.lower() == "missing":
                continue
            norm_domain = entry.domain.strip().lower()
            self._exact[(norm_domain, entry.d1_sql)] = entry
            pg_key = (norm_domain, pg_sql)
            existing_pg = self._exact_pg.get(pg_key)
            if existing_pg is None:
                self._exact_pg[pg_key] = entry
            else:
                # Fail-closed union: never let a later entry overwrite an advisory lock or write direction.
                merged_locks = tuple(dict.fromkeys((*existing_pg.locks, *entry.locks)))
                merged_dir = "write" if (existing_pg.direction == "write" or entry.direction == "write") else "read"
                self._exact_pg[pg_key] = PgSqlRegistryEntry(
                    d1_sql=existing_pg.d1_sql,
                    pg_sql=pg_sql,
                    domain=norm_domain,
                    direction=merged_dir,
                    locks=merged_locks,
                    param_map=existing_pg.param_map,
                    returns_id=existing_pg.returns_id or entry.returns_id,
                )
        for tpl in dynamic_templates:
            key = (tpl.domain.strip().lower(), normalize_dynamic_sql_pattern(tpl.pattern))
            self._dynamic.setdefault(key, []).append(tpl)

    @classmethod
    def from_json_payload(
        cls,
        payload: Mapping[str, Any] | Sequence[Mapping[str, Any]],
        dynamic_templates: Sequence[PgDynamicSqlTemplate] = (),
    ) -> "PgSqlRegistry":
        if isinstance(payload, Mapping) and not isinstance(payload.get("entries"), list):
            # A registry in another shape must not load as "zero statements".
            raise ValueError("pg_sql_registry_shape_unsupported")
        raw_entries = payload["entries"] if isinstance(payload, Mapping) else payload
        parsed: list[PgSqlRegistryEntry] = []
        for item in raw_entries:
            if not isinstance(item, Mapping):
                continue
            d1_sql = item.get("d1_sql") or item.get("d1Sql")
            pg_sql = item.get("pg_sql") or item.get("pgSql")
            domain = str(item.get("domain") or "").strip().lower()
            direction = str(item.get("direction") or "read").strip().lower()
            if not isinstance(d1_sql, str) or not isinstance(pg_sql, str) or domain not in VALID_DOMAINS:
                continue
            raw_pm = item.get("param_map") if "param_map" in item else item.get("paramMap")
            param_map = tuple(int(i) for i in raw_pm) if isinstance(raw_pm, list) else None
            raw_locks = item.get("locks") or ()
            locks = tuple(str(x) for x in raw_locks) if isinstance(raw_locks, (list, tuple)) else ()
            returns_id = bool(item.get("returns_id") or item.get("returnsId"))
            parsed.append(
                PgSqlRegistryEntry(
                    d1_sql=d1_sql,
                    pg_sql=pg_sql,
                    domain=domain,
                    direction="write" if direction == "write" else "read",
                    locks=locks,
                    param_map=param_map,
                    returns_id=returns_id,
                )
            )
        return cls(parsed, dynamic_templates)

    @classmethod
    def from_json_file(
        cls,
        path: str | Path,
        dynamic_templates: Sequence[PgDynamicSqlTemplate] = (),
    ) -> "PgSqlRegistry":
        target = Path(path)
        if not target.is_file():
            return cls((), dynamic_templates)
        data = json.loads(target.read_text(encoding="utf-8"))
        return cls.from_json_payload(data, dynamic_templates)

    def resolve(
        self,
        domain: str,
        d1_sql: str,
        params: Sequence[Any] = (),
    ) -> PgResolvedSql:
        resolved = self._resolve(domain, d1_sql, params)
        required_locks = [
            str(lock).strip()
            for lock in resolved.locks
            if str(lock or "").strip() and str(lock).strip().lower() != "single_row"
        ]
        if required_locks:
            active_tx = _ACTIVE_PG_TX.get()
            if active_tx is None or not all(
                is_required_lock_held(active_tx, req) for req in required_locks
            ):
                # Locked flows go through with_domain_transaction (card #989); never run them unlocked or with the wrong lock.
                raise PgExecutionError("pg_lock_required", str(domain or "").strip().lower(), resolved.sha8)
        return resolved

    def resolve_registered_pg(
        self,
        domain: str,
        pg_sql: str,
        params: Sequence[Any] = (),
    ) -> PgResolvedSql:
        """Resolve an already-checked-in PG SQL string strictly from the registry (for PR #895 routed* callers)."""
        norm = str(domain or "").strip().lower()
        trimmed = (pg_sql or "").strip()
        sha8 = sql_sha8(trimmed)
        entry = self._exact_pg.get((norm, trimmed))
        if entry is None:
            raise PgSqlMissingError(norm, sha8)
        if any("advisory" in lock.lower() for lock in entry.locks):
            raise PgExecutionError("pg_lock_required", norm, sha8)
        return PgResolvedSql(
            pg_sql=trimmed,
            params=tuple(params),
            direction=entry.direction,
            locks=entry.locks,
            returns_id=entry.returns_id,
            sha8=sha8,
        )

    def _resolve(
        self,
        domain: str,
        d1_sql: str,
        params: Sequence[Any] = (),
    ) -> PgResolvedSql:
        norm = str(domain or "").strip().lower()
        sha8 = sql_sha8(d1_sql)
        entry = self._exact.get((norm, d1_sql))
        if entry is not None:
            pg_sql = entry.pg_sql.strip()
            if not pg_sql or pg_sql.lower() == "missing":
                raise PgSqlMissingError(norm, sha8)
            mapped = _apply_param_map(params, entry.param_map, norm, sha8)
            return PgResolvedSql(
                pg_sql=pg_sql,
                params=mapped,
                direction=entry.direction,
                locks=entry.locks,
                returns_id=entry.returns_id,
                sha8=sha8,
            )

        if self._dynamic:
            key = (norm, normalize_dynamic_sql_pattern(d1_sql))
            for tpl in self._dynamic.get(key, ()):
                if tpl.matcher is not None and not tpl.matcher(d1_sql):
                    continue
                rendered_sql, rendered_params = tpl.render(d1_sql, params)
                pg_sql = (rendered_sql or "").strip()
                if not pg_sql or pg_sql.lower() == "missing":
                    raise PgSqlMissingError(norm, sha8)
                return PgResolvedSql(
                    pg_sql=pg_sql,
                    params=tuple(rendered_params),
                    direction=tpl.direction,
                    locks=tpl.locks,
                    returns_id=tpl.returns_id,
                    sha8=sha8,
                )

        raise PgSqlMissingError(norm, sha8)


class GeneratedPgSqlRegistry(PgSqlRegistry):
    """`generated/pg_sql_registry.json` (W2) through its own loader, in the shape this adapter reads."""

    def __init__(self, path: Path) -> None:
        from services.pg_sql_registry_loader import PgSqlRegistry as _Loader

        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        # The base class indexes these too (PR #980 looks statements up by their PG text).
        super().__init__([
            PgSqlRegistryEntry(
                d1_sql=item["d1_sql"], pg_sql=item["pg_sql"], domain=item["domain"], direction=item["direction"],
                locks=(item["lock"],) if item.get("lock") else (),
            )
            for item in payload.get("static", ())
        ])
        self._loader = _Loader(payload)
        if self._loader.static_count + self._loader.template_count == 0:
            raise ValueError("pg_sql_registry_empty")

    def _resolve(self, domain: str, d1_sql: str, params: Sequence[Any] = ()) -> PgResolvedSql:
        from services import pg_sql_registry_loader as loader

        norm = str(domain or "").strip().lower()
        try:
            hit = self._loader.lookup(norm, d1_sql, tuple(params))
        except loader.PgSqlMissingError as exc:
            raise PgSqlMissingError(norm, exc.d1_sha8) from None
        except loader.PgSqlRegistryError as exc:
            raise PgExecutionError(exc.code, norm, exc.d1_sha8) from None
        return PgResolvedSql(
            pg_sql=hit.pg_sql,
            params=tuple(hit.params if hit.params is not None else params),
            direction=hit.direction,
            locks=(hit.lock,) if hit.lock else (),
            returns_id=False,
            sha8=hit.d1_sha8,
        )


_REGISTRY_LOCK = threading.Lock()
_ACTIVE_REGISTRY: PgSqlRegistry | None = None


def register_pg_sql_registry(registry: PgSqlRegistry | None) -> None:
    """Register (or clear) the active PG SQL registry."""
    global _ACTIVE_REGISTRY
    with _REGISTRY_LOCK:
        _ACTIVE_REGISTRY = registry


def get_active_pg_sql_registry() -> PgSqlRegistry:
    """Return active PG SQL registry, lazily loading `generated/pg_sql_registry.json` if present."""
    global _ACTIVE_REGISTRY
    with _REGISTRY_LOCK:
        if _ACTIVE_REGISTRY is None:
            _ACTIVE_REGISTRY = GeneratedPgSqlRegistry(_DEFAULT_GENERATED_REGISTRY_PATH)
        return _ACTIVE_REGISTRY


# ─── Bounded psycopg Connection Pool (max 4 connections per process) ──────────

_DEFAULT_CONNECT_FN: Callable[[], Any] | None = None


def register_default_pg_connect_fn(connect_fn: Callable[[], Any] | None) -> None:
    """Register the process-level psycopg connection factory (wired by main.py / Cloud Run Jobs)."""
    global _DEFAULT_CONNECT_FN
    _DEFAULT_CONNECT_FN = connect_fn
    # The PR #895 `routed_*` statements share the same process pool.
    set_default_pg_transport_resolver(
        (lambda domain: _PooledPgTransport(domain)) if connect_fn is not None else None
    )


class _PooledPgTransport(PsycopgPgTransport):
    """`PgTransport` for `routed_*` helpers, borrowing from the process pool (max 4 connections)."""

    def __init__(self, domain: str) -> None:
        super().__init__(connect_fn=_default_pg_connect, domain=domain)

    @contextlib.contextmanager
    def _acquire_conn(self) -> Iterator[Any]:
        with get_process_pg_pool().connection(domain=self._domain) as conn:
            yield conn


def _default_pg_connect() -> Any:
    if _DEFAULT_CONNECT_FN is None:
        raise RuntimeError("pg_connect_factory_not_configured")
    return _DEFAULT_CONNECT_FN()


def _is_conn_healthy(conn: Any) -> bool:
    if conn is None or getattr(conn, "closed", False):
        return False
    info = getattr(conn, "info", None)
    if info is not None:
        tx_status = getattr(info, "transaction_status", None)
        # pq.TransactionStatus.IDLE == 0
        if tx_status is not None and int(tx_status) != 0:
            return False
    return True


def _safe_close_conn(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass


class PgConnectionPool:
    """Thread-safe, fork-safe bounded psycopg connection pool (max 4 per process)."""

    def __init__(
        self,
        *,
        max_size: int = MAX_POOL_CONNECTIONS,
        connect_fn: Callable[[], Any] | None = None,
        acquire_timeout: float = 15.0,
    ) -> None:
        if not isinstance(max_size, int) or isinstance(max_size, bool) or max_size < 1 or max_size > MAX_POOL_CONNECTIONS:
            raise ValueError(f"PgConnectionPool max_size must be between 1 and {MAX_POOL_CONNECTIONS}")
        self._max_size = max_size
        self._connect_fn = connect_fn or _default_pg_connect
        self._acquire_timeout = float(acquire_timeout)
        self._pid = os.getpid()
        self._sem = threading.BoundedSemaphore(max_size)
        self._idle: queue.LifoQueue[Any] = queue.LifoQueue(maxsize=max_size)
        self._lock = threading.Lock()
        self._in_use = 0
        self._created = 0
        self._closed = False

    @property
    def max_size(self) -> int:
        return self._max_size

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "max_size": self._max_size,
                "in_use": self._in_use,
                "idle": self._idle.qsize(),
                "created": self._created,
                "pid": self._pid,
            }

    @contextlib.contextmanager
    def connection(
        self,
        *,
        domain: str,
        sha8: str = "",
        acquire_timeout: float | None = None,
    ) -> Iterator[Any]:
        if os.getpid() != self._pid:
            raise PgExecutionError("pool_fork_invalidated", domain, sha8)
        if self._closed:
            raise PgExecutionError("pool_closed", domain, sha8)
        effective_timeout = self._acquire_timeout if acquire_timeout is None else float(acquire_timeout)
        acquired = self._sem.acquire(timeout=effective_timeout)
        if not acquired:
            raise PgExecutionError("pool_timeout", domain, sha8)

        conn: Any = None
        discard = False
        try:
            with self._lock:
                if self._closed:
                    raise PgExecutionError("pool_closed", domain, sha8)
                self._in_use += 1

            while True:
                try:
                    candidate = self._idle.get_nowait()
                except queue.Empty:
                    candidate = None
                    break
                if _is_conn_healthy(candidate):
                    conn = candidate
                    break
                _safe_close_conn(candidate)

            if conn is None:
                try:
                    conn = self._connect_fn()
                    # Unnamed queries only (PR #936 S1): disable psycopg3 auto-PREPARE so PG16
                    # never switches partial-index queries to a generic Seq Scan after 5 executions.
                    if hasattr(conn, "prepare_threshold"):
                        conn.prepare_threshold = None
                except PgExecutionError:
                    raise
                except Exception as exc:
                    raise PgExecutionError(_classify_pg_error_code(exc), domain, sha8) from None
                with self._lock:
                    self._created += 1

            try:
                yield conn
            except Exception:
                discard = True
                raise
        finally:
            if conn is not None:
                if discard or self._closed or not _is_conn_healthy(conn):
                    _safe_close_conn(conn)
                else:
                    try:
                        self._idle.put_nowait(conn)
                    except queue.Full:
                        _safe_close_conn(conn)
            with self._lock:
                self._in_use = max(0, self._in_use - 1)
            self._sem.release()

    def close_all(self) -> None:
        with self._lock:
            self._closed = True
        while True:
            try:
                conn = self._idle.get_nowait()
            except queue.Empty:
                break
            _safe_close_conn(conn)


_POOLS_BY_PID: dict[int, PgConnectionPool] = {}
_POOL_LOCK = threading.Lock()


def get_process_pg_pool() -> PgConnectionPool:
    """Return the per-process PgConnectionPool (max 4 connections per process)."""
    pid = os.getpid()
    with _POOL_LOCK:
        pool = _POOLS_BY_PID.get(pid)
        if pool is None or pool._closed:
            pool = PgConnectionPool(max_size=MAX_POOL_CONNECTIONS)
            _POOLS_BY_PID[pid] = pool
        return pool


def set_process_pg_pool(pool: PgConnectionPool | None) -> None:
    """Install or clear the per-process PgConnectionPool (for tests & explicit lifecycle)."""
    pid = os.getpid()
    with _POOL_LOCK:
        prev = _POOLS_BY_PID.pop(pid, None)
        if pool is not None:
            _POOLS_BY_PID[pid] = pool
    if prev is not None and prev is not pool:
        prev.close_all()


# ─── Type & Return Fidelity (SPEC §2 Table, All 11 Rules) ─────────────────────

def _classify_pg_error_code(exc: BaseException) -> str:
    sqlstate = getattr(exc, "sqlstate", None)
    if isinstance(sqlstate, str) and _SQLSTATE_RE.match(sqlstate):
        return f"pg_{sqlstate}"
    if isinstance(exc, TimeoutError):
        return "timeout"
    return "query_failed"


def _validate_bind_params(params: Sequence[Any] | None, domain: str, sha8: str) -> tuple[Any, ...]:
    if not params:
        return ()
    out: list[Any] = []
    for item in params:
        if item is UNDEFINED_PARAM or item is Ellipsis:
            raise PgExecutionError("pg_bind_undefined_param", domain, sha8)
        if item is not None and not isinstance(item, (str, int, float, bool, bytes, bytearray, memoryview)):
            raise PgExecutionError("pg_bind_unsupported_param", domain, sha8)
        # D1 stores booleans as 0/1. psycopg sends `str` untyped, so "1" fits INTEGER and BOOLEAN columns alike.
        out.append(("1" if item else "0") if isinstance(item, bool) else item)
    return tuple(out)


def _normalize_pg_value(value: Any, domain: str, sha8: str) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, int):
        if value > MAX_SAFE_BIGINT or value < MIN_SAFE_BIGINT:
            raise PgExecutionError("pg_bigint_unsafe_integer", domain, sha8)
        return value
    if isinstance(value, decimal.Decimal):
        return float(value)
    if isinstance(value, float):
        return value
    if isinstance(value, (_dt.datetime, _dt.date, _dt.time)):
        # Raw text loaders prevent psycopg from decoding PG date/timestamp into Python date/datetime.
        raise PgExecutionError("pg_unexpected_date_object", domain, sha8)
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    if isinstance(value, memoryview):
        return value.tobytes()
    return value


def _open_fidelity_raw_cursor(conn: Any) -> Any:
    """Open a psycopg 3 RawCursor with cursor-local raw-text loaders for json/jsonb/date/timestamp."""
    import psycopg  # type: ignore[import-not-found]
    from psycopg.adapt import Loader  # type: ignore[import-not-found]

    class _RawTextLoader(Loader):
        def load(self, data: Any) -> str:
            if isinstance(data, memoryview):
                return data.tobytes().decode("utf-8")
            if isinstance(data, (bytes, bytearray)):
                return bytes(data).decode("utf-8")
            return str(data)

    cur = psycopg.RawCursor(conn)
    for oid in _RAW_TEXT_OIDS:
        cur.adapters.register_loader(oid, _RawTextLoader)
    return cur


def _fetch_normalized_rows(cur: Any, domain: str, sha8: str) -> list[dict[str, Any]]:
    desc = getattr(cur, "description", None)
    if not desc:
        return []
    cols = [d.name if hasattr(d, "name") else d[0] for d in desc]
    raw_rows = cur.fetchall()
    return [
        {col: _normalize_pg_value(val, domain, sha8) for col, val in zip(cols, row)}
        for row in raw_rows
    ]


class _PgExecuteMeta(dict):
    """D1-compatible meta dict that raises on `last_row_id` access unless RETURNING id was present."""

    def __init__(
        self,
        data: Mapping[str, Any],
        *,
        has_last_row_id: bool,
        domain: str,
        sha8: str,
    ) -> None:
        super().__init__(data)
        self._has_last_row_id = has_last_row_id
        self._domain = domain
        self._sha8 = sha8

    def __getitem__(self, key: str) -> Any:
        if key == "last_row_id" and not self._has_last_row_id:
            raise PgExecutionError("pg_last_row_id_unavailable", self._domain, self._sha8)
        return super().__getitem__(key)

    def get(self, key: str, default: Any = None) -> Any:
        if key == "last_row_id" and not self._has_last_row_id:
            raise PgExecutionError("pg_last_row_id_unavailable", self._domain, self._sha8)
        return super().get(key, default)


def _build_execute_meta(
    *,
    changes: int,
    rows: Sequence[Mapping[str, Any]],
    pg_sql: str,
    returns_id: bool,
    domain: str,
    sha8: str,
) -> dict[str, Any]:
    base: dict[str, Any] = {
        "changes": max(0, int(changes or 0)),
        "rows_written": max(0, int(changes or 0)),
        "changed_db": max(0, int(changes or 0)) > 0,
    }
    has_returning = returns_id or bool(_RETURNING_ID_RE.search(pg_sql))
    if has_returning and rows and "id" in rows[0] and rows[0]["id"] is not None:
        raw_id = rows[0]["id"]
        # The write is already committed: a TEXT/UUID id only makes `last_row_id` unreadable.
        if isinstance(raw_id, int) and MIN_SAFE_BIGINT <= raw_id <= MAX_SAFE_BIGINT:
            base["last_row_id"] = raw_id
            return _PgExecuteMeta(base, has_last_row_id=True, domain=domain, sha8=sha8)
    return _PgExecuteMeta(base, has_last_row_id=False, domain=domain, sha8=sha8)


# ─── W3 Transactional Lock Wrapping (`with_domain_transaction`) ──────────────

DOMAIN_LOCK_ORDER: dict[str, int] = {
    "ops": 0,
    "paper": 1,
    "learning": 2,
    "execution": 3,
    "market": 4,
    "core": 5,
    "research": 6,
}

DEFAULT_LOCK_TIMEOUT_MS = 5_000
_ADVISORY_HASHTEXTEXTENDED_RE = re.compile(r"hashtextextended\s*\(\s*'([^']+)'\s*(\|\|)?", re.IGNORECASE)
_ADVISORY_HASHTEXT_RE = re.compile(r"pg_advisory_xact_lock\s*\(\s*hashtext\s*\(", re.IGNORECASE)
_ROW_LOCK_TABLE_RE = re.compile(r"\bFROM\s+([a-zA-Z_][a-zA-Z0-9_.]*)", re.IGNORECASE)
_ROW_LOCK_FOR_UPDATE_RE = re.compile(r"\bFOR\s+(?:NO\s+KEY\s+)?UPDATE\b", re.IGNORECASE)
_ROW_LOCK_FOR_SHARE_RE = re.compile(r"\bFOR\s+(?:KEY\s+)?SHARE\b", re.IGNORECASE)


@dataclass(frozen=True)
class DomainTransactionLock:
    kind: str  # "advisory" | "row"
    domain: str
    key: str
    hash_fn: str = "hashtextextended"  # "hashtextextended" | "hashtext"
    sql: str | None = None
    params: tuple[Any, ...] = ()
    require_row: bool = True
    lock_tag: str | None = None


def advisory_lock(
    domain: str,
    key: str,
    *,
    hash_fn: str = "hashtextextended",
    lock_tag: str | None = None,
) -> DomainTransactionLock:
    norm = str(domain or "").strip().lower()
    clean_key = str(key or "").strip()
    if norm not in DOMAIN_LOCK_ORDER:
        raise PgExecutionError("pg_lock_unknown_domain", norm, "")
    if not clean_key:
        raise PgExecutionError("pg_lock_key_empty", norm, "")
    return DomainTransactionLock(
        kind="advisory",
        domain=norm,
        key=clean_key,
        hash_fn=hash_fn,
        lock_tag=lock_tag,
    )


def row_lock(
    domain: str,
    key: str,
    sql: str,
    params: Sequence[Any] = (),
    *,
    require_row: bool = True,
    lock_tag: str | None = None,
) -> DomainTransactionLock:
    norm = str(domain or "").strip().lower()
    clean_sql = str(sql or "").strip()
    if norm not in DOMAIN_LOCK_ORDER:
        raise PgExecutionError("pg_lock_unknown_domain", norm, "")
    if not clean_sql or not (_ROW_LOCK_FOR_UPDATE_RE.search(clean_sql) or _ROW_LOCK_FOR_SHARE_RE.search(clean_sql)):
        raise PgExecutionError("pg_row_lock_sql_invalid", norm, sql_sha8(clean_sql))
    return DomainTransactionLock(
        kind="row",
        domain=norm,
        key=str(key or clean_sql),
        sql=clean_sql,
        params=tuple(params),
        require_row=bool(require_row),
        lock_tag=lock_tag,
    )


def paper_account_head_lock(account_id: int) -> DomainTransactionLock:
    acct = max(0, int(account_id))
    sql = "SELECT plan_id FROM paper.l4_portfolio_head_v1 WHERE account_id = $1 FOR UPDATE"
    return row_lock(
        "paper",
        f"paper:l4_portfolio_head_v1:{acct:012d}",
        sql,
        (acct,),
        require_row=True,
        lock_tag=sql,
    )


def _lock_order_tuple(lock: DomainTransactionLock) -> tuple[int, int, str]:
    rank = DOMAIN_LOCK_ORDER.get(lock.domain)
    if rank is None:
        raise PgExecutionError("pg_lock_unknown_domain", lock.domain, "")
    kind_rank = 0 if lock.kind == "advisory" else 1
    return (rank, kind_rank, lock.key)


def _lock_fingerprint(lock: DomainTransactionLock) -> tuple[Any, ...]:
    if lock.kind == "advisory":
        return ("advisory", lock.domain, lock.hash_fn, lock.key)
    return ("row", lock.domain, lock.key, lock.sql, lock.params)


def assert_canonical_lock_order(locks: Sequence[DomainTransactionLock]) -> None:
    for idx in range(1, len(locks)):
        if _lock_order_tuple(locks[idx - 1]) > _lock_order_tuple(locks[idx]):
            raise PgExecutionError("pg_lock_order_violation", locks[idx].domain, "")


def sort_domain_locks(locks: Sequence[DomainTransactionLock]) -> list[DomainTransactionLock]:
    seen: set[tuple[Any, ...]] = set()
    unique: list[DomainTransactionLock] = []
    for lock in locks:
        fp = _lock_fingerprint(lock)
        if fp in seen:
            continue
        seen.add(fp)
        unique.append(lock)
    return sorted(unique, key=_lock_order_tuple)


class ActivePgTransaction:
    """Live PG transaction state bound via `contextvars.ContextVar`."""

    def __init__(self, *, conn: Any, domain: str) -> None:
        self.conn = conn
        self.domain = domain
        self.held_locks: list[DomainTransactionLock] = []
        self.max_order_tuple: tuple[int, int, str] | None = None
        self.savepoint_seq = 0
        self.aborted = False


_ACTIVE_PG_TX: contextvars.ContextVar[ActivePgTransaction | None] = contextvars.ContextVar(
    "sv_active_pg_tx",
    default=None,
)


def current_active_pg_transaction() -> ActivePgTransaction | None:
    return _ACTIVE_PG_TX.get()


def is_required_lock_held(active_tx: ActivePgTransaction, required_lock: str) -> bool:
    req = str(required_lock or "").strip()
    if not req or req.lower() == "single_row":
        return True

    ext_match = _ADVISORY_HASHTEXTEXTENDED_RE.search(req)
    if ext_match:
        literal = ext_match.group(1)
        is_prefix = bool(ext_match.group(2))
        for held in active_tx.held_locks:
            if held.kind != "advisory":
                continue
            if held.hash_fn and held.hash_fn != "hashtextextended":
                continue
            if (held.key.startswith(literal) if is_prefix else held.key == literal):
                return True
        return False

    if _ADVISORY_HASHTEXT_RE.search(req):
        return any(held.kind == "advisory" and bool(held.key) for held in active_tx.held_locks)

    table_match = _ROW_LOCK_TABLE_RE.search(req)
    req_for_update = bool(_ROW_LOCK_FOR_UPDATE_RE.search(req))
    req_for_share = bool(_ROW_LOCK_FOR_SHARE_RE.search(req))
    if table_match and (req_for_update or req_for_share):
        req_table = table_match.group(1).lower()
        for held in active_tx.held_locks:
            if held.kind != "row" or not held.sql:
                continue
            held_table_match = _ROW_LOCK_TABLE_RE.search(held.sql)
            if not held_table_match:
                continue
            held_table = held_table_match.group(1).lower()
            if not (
                held_table == req_table
                or held_table.endswith(f".{req_table}")
                or req_table.endswith(f".{held_table}")
            ):
                continue
            held_for_update = bool(_ROW_LOCK_FOR_UPDATE_RE.search(held.sql))
            held_for_share = bool(_ROW_LOCK_FOR_SHARE_RE.search(held.sql))
            if req_for_update and held_for_update:
                return True
            if not req_for_update and (held_for_update or held_for_share):
                return True
        return False

    req_lower = req.lower()
    for held in active_tx.held_locks:
        if (
            (held.lock_tag and held.lock_tag.lower() == req_lower)
            or held.key.lower() == req_lower
            or (held.sql and held.sql.strip().lower() == req_lower)
        ):
            return True
    return False


def _format_lock_timeout_sql(lock_timeout_ms: int) -> str:
    ms = max(1, int(lock_timeout_ms))
    if ms == 5_000:
        return "SET LOCAL lock_timeout = '5s'"
    return f"SET LOCAL lock_timeout = '{ms}ms'"


def _acquire_single_lock_on_cursor(cur: Any, lock: DomainTransactionLock) -> None:
    if lock.kind == "advisory":
        if lock.hash_fn == "hashtext":
            sql = "SELECT pg_advisory_xact_lock(hashtext($1::text))"
        else:
            sql = "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))"
        try:
            cur.execute(sql, (lock.key,))
        except Exception as exc:
            raise PgExecutionError(_classify_pg_error_code(exc), lock.domain, sql_sha8(sql)) from None
        return

    assert lock.sql is not None
    sha8 = sql_sha8(lock.sql)
    try:
        cur.execute(lock.sql, lock.params or None)
        rows = cur.fetchall() if getattr(cur, "description", None) else []
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), lock.domain, sha8) from None
    if lock.require_row and len(rows) == 0:
        raise PgExecutionError("pg_lock_row_missing", lock.domain, sha8)


def _is_retryable_pg_lock_error(exc: BaseException, retry_sqlstates: Sequence[str] = ("55P03", "40P01")) -> bool:
    code = getattr(exc, "code", None)
    if isinstance(code, str) and code.startswith("pg_") and code[3:] in retry_sqlstates:
        return True
    sqlstate = getattr(exc, "sqlstate", None)
    if isinstance(sqlstate, str) and sqlstate in retry_sqlstates:
        return True
    return False


@contextlib.contextmanager
def with_domain_transaction(
    domain: str,
    locks: Sequence[DomainTransactionLock] = (),
    *,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    enforce_lock_order: str = "sort",
    pool: PgConnectionPool | None = None,
    _unsafe_skip_locks_for_mutation_red_test: bool = False,
) -> Iterator[ActivePgTransaction | None]:
    """Open a single PG transaction with `SET LOCAL lock_timeout = '5s'` and ordered locks.

    - **D1 mode**: yields `None` directly with ZERO extra queries / ZERO behavior change.
    - **PG mode**: acquires ONE pooled connection, runs `SET LOCAL lock_timeout = '5s'`,
      acquires locks in strict global `ops -> paper -> learning` ascending key order,
      binds `_ACTIVE_PG_TX` so all `d1_client` / `DomainD1Client` calls share that same
      transaction and satisfy F11 `pg_lock_required`, and commits/rolls back cleanly.
    """
    norm = str(domain or "").strip().lower()
    if resolve_pg_domain_if_routed(domain=norm, entry_hint="with_domain_transaction") is None:
        yield None
        return

    if enforce_lock_order == "reject":
        assert_canonical_lock_order(locks)
    ordered_locks = sort_domain_locks(locks)

    existing = _ACTIVE_PG_TX.get()
    if existing is not None:
        if existing.aborted:
            raise PgExecutionError("pg_tx_aborted", norm, "")
        if not _unsafe_skip_locks_for_mutation_red_test:
            held_fps = {_lock_fingerprint(h) for h in existing.held_locks}
            with _open_fidelity_raw_cursor(existing.conn) as cur:
                for lock in ordered_locks:
                    if _lock_fingerprint(lock) in held_fps:
                        continue
                    nxt = _lock_order_tuple(lock)
                    if existing.max_order_tuple is not None and existing.max_order_tuple > nxt:
                        raise PgExecutionError("pg_lock_order_violation", lock.domain, "")
                    try:
                        _acquire_single_lock_on_cursor(cur, lock)
                    except BaseException:
                        existing.aborted = True
                        raise
                    existing.held_locks.append(lock)
                    held_fps.add(_lock_fingerprint(lock))
                    existing.max_order_tuple = nxt
        yield existing
        return

    active_pool = pool or get_process_pg_pool()
    with active_pool.connection(domain=norm, sha8="") as conn:
        tx = ActivePgTransaction(conn=conn, domain=norm)
        token = _ACTIVE_PG_TX.set(tx)
        try:
            with _open_fidelity_raw_cursor(conn) as cur:
                cur.execute(_format_lock_timeout_sql(lock_timeout_ms))
                if not _unsafe_skip_locks_for_mutation_red_test:
                    for lock in ordered_locks:
                        _acquire_single_lock_on_cursor(cur, lock)
                        tx.held_locks.append(lock)
                        tx.max_order_tuple = _lock_order_tuple(lock)
            yield tx
            if tx.aborted:
                # A statement failed and the caller swallowed it: PG would silently turn COMMIT into ROLLBACK.
                raise PgExecutionError("pg_tx_aborted", norm, "")
            try:
                conn.commit()
            except Exception as exc:
                code = _classify_pg_error_code(exc)
                refused = code.startswith("pg_") and not code.startswith(("pg_08", "pg_57P"))
                raise PgExecutionError(code if refused else "pg_commit_unknown", norm, "") from None
        except BaseException:
            tx.aborted = True
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            _ACTIVE_PG_TX.reset(token)


def run_in_domain_transaction(
    domain: str,
    locks: Sequence[DomainTransactionLock],
    fn: Callable[[], Any],
    *,
    on_lock_timeout: str = "fail_fast",
    max_retries: int = 2,
    retry_delay_s: float = 0.25,
    lock_timeout_ms: int = DEFAULT_LOCK_TIMEOUT_MS,
    enforce_lock_order: str = "sort",
    retry_sqlstates: Sequence[str] = ("55P03", "40P01"),
    on_retry: Callable[[int, BaseException], None] | None = None,
    pool: PgConnectionPool | None = None,
    _unsafe_skip_locks_for_mutation_red_test: bool = False,
) -> Any:
    """Run `fn()` inside `with_domain_transaction` with optional retry on `55P03`/`40P01`."""
    effective_retries = max(0, int(max_retries)) if on_lock_timeout == "retry" else 0
    attempt = 0
    while True:
        try:
            with with_domain_transaction(
                domain,
                locks,
                lock_timeout_ms=lock_timeout_ms,
                enforce_lock_order=enforce_lock_order,
                pool=pool,
                _unsafe_skip_locks_for_mutation_red_test=_unsafe_skip_locks_for_mutation_red_test,
            ):
                return fn()
        except Exception as exc:
            if (
                on_lock_timeout == "retry"
                and attempt < effective_retries
                and _is_retryable_pg_lock_error(exc, retry_sqlstates)
            ):
                attempt += 1
                if on_retry is not None:
                    on_retry(attempt, exc)
                if retry_delay_s > 0:
                    time.sleep(retry_delay_s)
                continue
            raise


# ─── Single-Entry PG Execution Operations (Wired from d1_client.py) ──────────

def pg_query(
    domain: str,
    d1_sql: str,
    params: Sequence[Any] | None = None,
    *,
    timeout: float = 60.0,
    pool: PgConnectionPool | None = None,
    registry: PgSqlRegistry | None = None,
) -> list[dict[str, Any]]:
    norm = str(domain or "").strip().lower()
    sha8 = sql_sha8(d1_sql)
    validated = _validate_bind_params(params, norm, sha8)
    resolved = (registry or get_active_pg_sql_registry()).resolve(norm, d1_sql, validated)
    timeout_ms = max(1, int(float(timeout) * 1000))

    active_tx = _ACTIVE_PG_TX.get()
    if active_tx is not None:
        if active_tx.aborted:
            raise PgExecutionError("pg_tx_aborted", norm, resolved.sha8)
        try:
            with _open_fidelity_raw_cursor(active_tx.conn) as cur:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                cur.execute(resolved.pg_sql, resolved.params or None)
                return _fetch_normalized_rows(cur, norm, resolved.sha8)
        except (PgExecutionError, PgSqlMissingError):
            active_tx.aborted = True
            raise
        except Exception as exc:
            active_tx.aborted = True
            raise PgExecutionError(_classify_pg_error_code(exc), norm, resolved.sha8) from None

    active_pool = pool or get_process_pg_pool()

    with active_pool.connection(domain=norm, sha8=resolved.sha8) as conn:
        try:
            with _open_fidelity_raw_cursor(conn) as cur:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                cur.execute(resolved.pg_sql, resolved.params or None)
                rows = _fetch_normalized_rows(cur, norm, resolved.sha8)
            conn.commit()
            return rows
        except (PgExecutionError, PgSqlMissingError):
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            raise PgExecutionError(_classify_pg_error_code(exc), norm, resolved.sha8) from None


def pg_execute(
    domain: str,
    d1_sql: str,
    params: Sequence[Any] | None = None,
    *,
    timeout: float = 60.0,
    pool: PgConnectionPool | None = None,
    registry: PgSqlRegistry | None = None,
) -> dict[str, Any]:
    norm = str(domain or "").strip().lower()
    sha8 = sql_sha8(d1_sql)
    validated = _validate_bind_params(params, norm, sha8)
    resolved = (registry or get_active_pg_sql_registry()).resolve(norm, d1_sql, validated)
    timeout_ms = max(1, int(float(timeout) * 1000))

    active_tx = _ACTIVE_PG_TX.get()
    if active_tx is not None:
        if active_tx.aborted:
            raise PgExecutionError("pg_tx_aborted", norm, resolved.sha8)
        try:
            with _open_fidelity_raw_cursor(active_tx.conn) as cur:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                cur.execute(resolved.pg_sql, resolved.params or None)
                rows = _fetch_normalized_rows(cur, norm, resolved.sha8)
                changes = max(0, int(cur.rowcount or 0))
            meta = _build_execute_meta(
                changes=changes,
                rows=rows,
                pg_sql=resolved.pg_sql,
                returns_id=resolved.returns_id,
                domain=norm,
                sha8=resolved.sha8,
            )
            return {"success": True, "meta": meta, "results": rows}
        except (PgExecutionError, PgSqlMissingError):
            active_tx.aborted = True
            raise
        except Exception as exc:
            active_tx.aborted = True
            raise PgExecutionError(_classify_pg_error_code(exc), norm, resolved.sha8) from None

    active_pool = pool or get_process_pg_pool()

    with active_pool.connection(domain=norm, sha8=resolved.sha8) as conn:
        try:
            with _open_fidelity_raw_cursor(conn) as cur:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                cur.execute(resolved.pg_sql, resolved.params or None)
                rows = _fetch_normalized_rows(cur, norm, resolved.sha8)
                changes = max(0, int(cur.rowcount or 0))
            conn.commit()
            meta = _build_execute_meta(
                changes=changes,
                rows=rows,
                pg_sql=resolved.pg_sql,
                returns_id=resolved.returns_id,
                domain=norm,
                sha8=resolved.sha8,
            )
            return {"success": True, "meta": meta, "results": rows}
        except (PgExecutionError, PgSqlMissingError):
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            raise PgExecutionError(_classify_pg_error_code(exc), norm, resolved.sha8) from None


def pg_batch_execute(
    domain: str,
    statements: Sequence[tuple[str, Sequence[Any]]],
    *,
    timeout: float = 30.0,
    atomic: bool = False,
    pool: PgConnectionPool | None = None,
    registry: PgSqlRegistry | None = None,
) -> dict[str, Any]:
    norm = str(domain or "").strip().lower()
    if not statements:
        base: dict[str, Any] = {
            "total": 0,
            "success_count": 0,
            "error_count": 0,
            "changes_total": 0,
            "mode": "pg_atomic_batch" if atomic else "pg_batch",
        }
        if atomic:
            base["atomic"] = True
        return base

    reg = registry or get_active_pg_sql_registry()
    resolved_list: list[PgResolvedSql] = []
    for d1_sql, params in statements:
        sha8 = sql_sha8(d1_sql)
        validated = _validate_bind_params(params, norm, sha8)
        resolved_list.append(reg.resolve(norm, d1_sql, validated))

    timeout_ms = max(1, int(float(timeout) * 1000))
    changes_total = 0
    current_sha8 = resolved_list[0].sha8

    active_tx = _ACTIVE_PG_TX.get()
    if active_tx is not None:
        if active_tx.aborted:
            raise PgExecutionError("pg_tx_aborted", norm, current_sha8)
        active_tx.savepoint_seq += 1
        sp_name = f"sv_w3_batch_{active_tx.savepoint_seq}"
        with _open_fidelity_raw_cursor(active_tx.conn) as cur:
            cur.execute(f"SAVEPOINT {sp_name}")
            try:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                for resolved in resolved_list:
                    current_sha8 = resolved.sha8
                    cur.execute(resolved.pg_sql, resolved.params or None)
                    if cur.rowcount and cur.rowcount > 0:
                        changes_total += int(cur.rowcount)
                cur.execute(f"RELEASE SAVEPOINT {sp_name}")
            except (PgExecutionError, PgSqlMissingError):
                try:
                    cur.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                    cur.execute(f"RELEASE SAVEPOINT {sp_name}")
                except Exception:
                    active_tx.aborted = True
                raise
            except Exception as exc:
                try:
                    cur.execute(f"ROLLBACK TO SAVEPOINT {sp_name}")
                    cur.execute(f"RELEASE SAVEPOINT {sp_name}")
                except Exception:
                    active_tx.aborted = True
                raise PgExecutionError(_classify_pg_error_code(exc), norm, current_sha8) from None
        result: dict[str, Any] = {
            "total": len(resolved_list),
            "success_count": len(resolved_list),
            "error_count": 0,
            "changes_total": changes_total,
            "first_error": None,
            "partial_failure": False,
            "mode": "pg_atomic_batch" if atomic else "pg_batch",
        }
        if atomic:
            result["atomic"] = True
        return result

    active_pool = pool or get_process_pg_pool()

    with active_pool.connection(domain=norm, sha8=current_sha8) as conn:
        try:
            with _open_fidelity_raw_cursor(conn) as cur:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                for resolved in resolved_list:
                    current_sha8 = resolved.sha8
                    cur.execute(resolved.pg_sql, resolved.params or None)
                    if cur.rowcount and cur.rowcount > 0:
                        changes_total += int(cur.rowcount)
            conn.commit()
            result: dict[str, Any] = {
                "total": len(resolved_list),
                "success_count": len(resolved_list),
                "error_count": 0,
                "changes_total": changes_total,
                "first_error": None,
                "partial_failure": False,
                "mode": "pg_atomic_batch" if atomic else "pg_batch",
            }
            if atomic:
                result["atomic"] = True
            return result
        except (PgExecutionError, PgSqlMissingError):
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            raise PgExecutionError(_classify_pg_error_code(exc), norm, current_sha8) from None


def pg_read_raw_batch(
    domain: str,
    requests: Sequence[Mapping[str, Any]],
    *,
    timeout: float = 60.0,
    pool: PgConnectionPool | None = None,
    registry: PgSqlRegistry | None = None,
) -> list[list[dict[str, Any]]]:
    norm = str(domain or "").strip().lower()
    if not requests:
        return []

    reg = registry or get_active_pg_sql_registry()
    resolved_list: list[PgResolvedSql] = []
    for req in requests:
        d1_sql = str(req.get("sql") or "")
        params = req.get("params") or ()
        sha8 = sql_sha8(d1_sql)
        validated = _validate_bind_params(params, norm, sha8)
        resolved_list.append(reg.resolve(norm, d1_sql, validated))

    timeout_ms = max(1, int(float(timeout) * 1000))
    output: list[list[dict[str, Any]]] = []
    current_sha8 = resolved_list[0].sha8

    active_tx = _ACTIVE_PG_TX.get()
    if active_tx is not None:
        if active_tx.aborted:
            raise PgExecutionError("pg_tx_aborted", norm, current_sha8)
        try:
            with _open_fidelity_raw_cursor(active_tx.conn) as cur:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                for resolved in resolved_list:
                    current_sha8 = resolved.sha8
                    cur.execute(resolved.pg_sql, resolved.params or None)
                    output.append(_fetch_normalized_rows(cur, norm, resolved.sha8))
            return output
        except (PgExecutionError, PgSqlMissingError):
            active_tx.aborted = True
            raise
        except Exception as exc:
            active_tx.aborted = True
            raise PgExecutionError(_classify_pg_error_code(exc), norm, current_sha8) from None

    active_pool = pool or get_process_pg_pool()

    with active_pool.connection(domain=norm, sha8=current_sha8) as conn:
        try:
            with _open_fidelity_raw_cursor(conn) as cur:
                cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                cur.execute("SET TRANSACTION READ ONLY")
                for resolved in resolved_list:
                    current_sha8 = resolved.sha8
                    cur.execute(resolved.pg_sql, resolved.params or None)
                    output.append(_fetch_normalized_rows(cur, norm, resolved.sha8))
            conn.commit()
            return output
        except (PgExecutionError, PgSqlMissingError):
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            raise PgExecutionError(_classify_pg_error_code(exc), norm, current_sha8) from None


# ─── Request / Job Routing Scope & Missing-Scope Telemetry ───────────────────

_STRICT_LOCK = threading.Lock()
_CACHED_STRICT_MODE: bool | None = None
_STRICT_OVERRIDE: bool | None = None
_SCOPE_MISSING_COUNTS: dict[str, int] = {}
_SCOPE_MISSING_WARNED: set[str] = set()
LAST_GOOD_PG_MAX_AGE_SECONDS = 600.0
HTTP_ROUTING_CACHE_SECONDS = 30.0
_LAST_GOOD_PG: dict[str, tuple[DomainRoutingDecision, float]] = {}
_HTTP_KV_LOCK = threading.Lock()
_HTTP_KV_CACHE: dict[str, Any] = {}


def parse_db_routing_strict_raw(raw: str | None) -> bool:
    if raw is None:
        return False
    trimmed = str(raw).strip().lower()
    if not trimmed or trimmed in {"0", "false", "off", "no"}:
        return False
    if trimmed in {"1", "true", "on", "yes"}:
        return True
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            if isinstance(parsed.get("strict"), bool):
                return parsed["strict"]
            if isinstance(parsed.get("enabled"), bool):
                return parsed["enabled"]
    except Exception:
        pass
    # Present but not understood: strict, so nothing is guessed as D1.
    return True


def set_db_routing_strict_for_testing(enabled: bool | None) -> None:
    global _STRICT_OVERRIDE, _CACHED_STRICT_MODE
    with _STRICT_LOCK:
        _STRICT_OVERRIDE = enabled
        if enabled is not None:
            _CACHED_STRICT_MODE = enabled


def get_db_routing_scope_missing_counts() -> dict[str, int]:
    with _STRICT_LOCK:
        return dict(_SCOPE_MISSING_COUNTS)


def reset_db_routing_scope_missing_counts() -> None:
    global _CACHED_STRICT_MODE, _STRICT_OVERRIDE
    with _STRICT_LOCK:
        _SCOPE_MISSING_COUNTS.clear()
        _SCOPE_MISSING_WARNED.clear()
        _CACHED_STRICT_MODE = None
        _STRICT_OVERRIDE = None
        _LAST_GOOD_PG.clear()
        _HTTP_KV_CACHE.clear()


def _pg_marker_deployed() -> bool:
    """Deploy-time marker (`DB_ROUTING_STRICT` env) that PG may be in use.

    Until it is deployed no domain can be on PG, so an unreadable KV keeps the D1 path unchanged.
    Once deployed, an unreadable KV never falls back to the stale D1.
    """
    return parse_db_routing_strict_raw(os.environ.get("DB_ROUTING_STRICT"))


def _read_with_retry(reader: Callable[[str], str | None], key: str) -> str | None:
    try:
        return reader(key)
    except Exception:
        return reader(key)


def _cached_http_kv_reader() -> Callable[[str], str | None]:
    """All 8 keys in one parallel read, shared by requests of this process for a few seconds.

    Errors are never cached. Without this every HTTP request made 8 sequential Cloudflare API calls.
    """
    from services import kv_client

    keys = [DB_ROUTING_STRICT_KV_KEY, *(routing_kv_key(domain) for domain in sorted(VALID_DOMAINS))]
    with _HTTP_KV_LOCK:
        now = time.monotonic()
        if not _HTTP_KV_CACHE or now - _HTTP_KV_CACHE["at"] > HTTP_ROUTING_CACHE_SECONDS:
            def _read(key: str) -> tuple[str, str | None, bool]:
                try:
                    return key, _read_with_retry(lambda k: kv_client.get(k, timeout=5.0, strict=True), key), True
                except Exception:
                    return key, None, False

            with ThreadPoolExecutor(max_workers=len(keys)) as pool:
                results = list(pool.map(_read, keys))
            snapshot = {key: (value, ok) for key, value, ok in results}
            if all(ok for _, _, ok in results):
                _HTTP_KV_CACHE.update(at=now, values=snapshot)
            else:
                _HTTP_KV_CACHE.clear()
        else:
            snapshot = _HTTP_KV_CACHE["values"]

    def _reader(key: str) -> str | None:
        value, ok = snapshot[key]
        if not ok:
            raise RuntimeError("kv_unreadable")
        return value

    return _reader


def _is_strict_enabled() -> bool:
    with _STRICT_LOCK:
        if _STRICT_OVERRIDE is not None:
            return _STRICT_OVERRIDE
        if _CACHED_STRICT_MODE is not None:
            return _CACHED_STRICT_MODE
    return parse_db_routing_strict_raw(os.environ.get("DB_ROUTING_STRICT"))


def _record_scope_missing(entry: str, domain: str) -> None:
    metric = f"db_routing_scope_missing:{entry}"
    should_warn = False
    with _STRICT_LOCK:
        _SCOPE_MISSING_COUNTS[metric] = _SCOPE_MISSING_COUNTS.get(metric, 0) + 1
        if metric not in _SCOPE_MISSING_WARNED:
            _SCOPE_MISSING_WARNED.add(metric)
            should_warn = True
    if should_warn:
        logger.warning("[pg_d1_adapter] %s domain=%s", metric, domain)


def _kv_env_configured() -> bool:
    return bool(
        (os.environ.get("CF_API_TOKEN") or "").strip()
        and (os.environ.get("CF_ACCOUNT_ID") or "").strip()
        and (os.environ.get("CF_KV_NAMESPACE_ID") or "").strip()
    )


def freeze_controller_db_routing(
    *,
    kv_reader: Callable[[str], str | None] | None = None,
    flow_id: str | None = None,
) -> FlowRoutingContext:
    """Read `db:routing:strict` + all 7 `db:routing:v1:<domain>` keys ONCE into FlowRoutingContext.

    - When `db:routing:strict` is OFF and a domain key is absent (or KV is unconfigured in local
      dev/tests): missing domains default to `'d1'`. Present-but-corrupt JSON ALWAYS fails closed.
    - When `db:routing:strict` is ON: any missing/unreadable/invalid domain key fails closed.
    """
    global _CACHED_STRICT_MODE

    def _default_reader(key: str) -> str | None:
        from services import kv_client

        return kv_client.get(key, timeout=5.0, strict=True)

    reader = kv_reader
    if reader is None and _kv_env_configured():
        reader = _default_reader

    strict = False
    with _STRICT_LOCK:
        override = _STRICT_OVERRIDE
    if override is not None:
        strict = override
    elif reader is not None:
        try:
            strict = parse_db_routing_strict_raw(_read_with_retry(reader, DB_ROUTING_STRICT_KV_KEY))
            with _STRICT_LOCK:
                _CACHED_STRICT_MODE = strict
        except Exception:
            strict = _is_strict_enabled()
    else:
        strict = _is_strict_enabled()

    decisions: dict[str, DomainRoutingDecision] = {}
    for domain in sorted(VALID_DOMAINS):
        if reader is None:
            if strict:
                raise DomainRoutingConfigError("routing_kv_reader_missing", domain)
            decisions[domain] = _default_d1_decision(domain)
            continue

        try:
            raw = _read_with_retry(reader, routing_kv_key(domain))
        except DomainRoutingConfigError:
            raise
        except Exception:
            last_good = _LAST_GOOD_PG.get(domain)
            if last_good is not None and time.monotonic() - last_good[1] <= LAST_GOOD_PG_MAX_AGE_SECONDS:
                decisions[domain] = last_good[0]
                continue
            if strict or _pg_marker_deployed():
                raise DomainRoutingConfigError("routing_config_unreadable", domain) from None
            logger.warning("[pg_d1_adapter] routing_config_unreadable domain=%s engine=d1", domain)
            decisions[domain] = _default_d1_decision(domain)
            continue

        if raw is None or not isinstance(raw, str) or not raw.strip():
            if strict:
                raise DomainRoutingConfigError("routing_config_missing", domain)
            decisions[domain] = _default_d1_decision(domain)
            continue

        # Present value MUST parse cleanly regardless of strict flag (never silently ignore corrupt JSON).
        decisions[domain] = parse_domain_routing_raw(domain, raw)
        if decisions[domain].engine == "pg":
            _LAST_GOOD_PG[domain] = (decisions[domain], time.monotonic())
        else:
            _LAST_GOOD_PG.pop(domain, None)

    return FlowRoutingContext(decisions, flow_id=flow_id)


def _default_d1_decision(domain: str) -> DomainRoutingDecision:
    return DomainRoutingDecision(
        domain=domain, engine="d1", raw_mode="d1_only", release_ref=ROUTING_DEFAULT_REF
    )


@contextlib.contextmanager
def controller_db_routing_scope(
    entry_name: str,
    *,
    kv_reader: Callable[[str], str | None] | None = None,
    require: Sequence[str] = (),
) -> Iterator[FlowRoutingContext]:
    """Bind a frozen all-domain FlowRoutingContext once for a Cloud Run Job or controller flow.

    `require`: domains whose routing must come from a KV value (no pre-cutover default).
    """
    existing = current_flow_routing()
    if existing is not None and VALID_DOMAINS.issubset(existing.domains.keys()):
        yield existing
        return
    ctx = freeze_controller_db_routing(kv_reader=kv_reader, flow_id=entry_name)
    defaulted = [domain for domain in require if is_routing_default(ctx.get_decision(domain))]
    if defaulted:
        # Same fail-closed read as `freeze_flow_routing`: a missing / unreadable key stops the job.
        resolved = {domain: resolve_domain_routing_from_kv(domain, kv_reader) for domain in defaulted}
        ctx = FlowRoutingContext({**ctx.domains, **resolved}, flow_id=entry_name)
    with flow_routing_scope(ctx):
        yield ctx


def resolve_pg_domain_if_routed(
    *,
    database_id: str | None = None,
    domain: str | None = None,
    entry_hint: str = "d1_client",
) -> str | None:
    """Determine if a `d1_client` call should execute on PG instead of D1.

    Returns:
      - `domain` (str) when routed to `'pg'`.
      - `None` when routed to `'d1'` (caller runs exact D1 path unchanged).
    """
    resolved_domain = (
        str(domain).strip().lower()
        if domain
        else resolve_domain_for_database_id(database_id)
    )
    if not resolved_domain or resolved_domain not in VALID_DOMAINS:
        return None

    ctx = current_flow_routing()
    if ctx is None:
        entry = f"{entry_hint}:{resolved_domain}"
        _record_scope_missing(entry, resolved_domain)
        if _is_strict_enabled():
            raise DomainRoutingConfigError("db_routing_scope_missing", resolved_domain)
        return None

    if resolved_domain not in ctx.domains:
        entry = f"{entry_hint}:{resolved_domain}"
        _record_scope_missing(entry, resolved_domain)
        if _is_strict_enabled():
            raise DomainRoutingConfigError("routing_domain_not_frozen", resolved_domain)
        return None

    engine = ctx.get_engine(resolved_domain)
    return resolved_domain if engine == "pg" else None


class DbRoutingMiddleware:
    """ASGI middleware freezing all 7 domains' KV routing ONCE per HTTP request."""

    def __init__(self, app: Any, *, skip_paths: frozenset[str] = frozenset({"/health"})) -> None:
        self.app = app
        self.skip_paths = skip_paths

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or scope.get("path") in self.skip_paths:
            await self.app(scope, receive, send)
            return
        existing = current_flow_routing()
        if existing is not None and VALID_DOMAINS.issubset(existing.domains.keys()):
            await self.app(scope, receive, send)
            return
        flow_id = f"http:{scope.get('path') or '/'}"
        ctx = await asyncio.to_thread(
            lambda: freeze_controller_db_routing(
                flow_id=flow_id,
                kv_reader=_cached_http_kv_reader() if _kv_env_configured() else None,
            )
        )
        with flow_routing_scope(ctx):
            await self.app(scope, receive, send)
