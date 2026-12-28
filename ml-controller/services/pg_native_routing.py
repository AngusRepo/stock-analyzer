"""Card #953 (P0): Per-domain D1 / PostgreSQL-native switching framework (Python Controller).

SPEC: output/cloudsql-pg-native-cutover-20261225/SPEC.md

Invariants:
  1. Single routing source across Worker and Controller: Cloudflare KV key
     `db:routing:v1:<domain>` across all 7 domains (read via `kv_client.get(..., strict=True)`).
     No environment-variable routing fallback exists.
  2. D1 mode byte-identical: when engine == 'd1', the exact `d1_sql` string and
     `params` list are passed unmodified to D1.
  3. Flow-start freeze (D2): `freeze_flow_routing()` reads KV ONCE at flow
     start into an immutable `FlowRoutingContext`; mid-flow KV mutations never
     mix D1 and PG within one run.
  4. Fail-closed on missing/unreadable/invalid config or unfrozen flow context:
     calling any routed helper without an active `FlowRoutingContext` raises
     `DomainRoutingConfigError("routing_not_frozen", domain)`; never falls back to D1.
  5. Pluggable PG transport (`PgTransport` protocol + `PsycopgPgTransport` adapter
     using `psycopg.RawCursor` so `$1..$n` placeholders match TS/Hyperdrive 1:1).
  6. Single write owner: in PG mode, writes execute ONLY against PG (never D1).
  7. Logging discipline: errors and logs carry ONLY static codes and domain names —
     never raw SQL, bound parameter values, or connection strings.
"""
from __future__ import annotations

import asyncio
import contextlib
import contextvars
import datetime as _dt
import json
import re
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Callable, Iterator, Literal, Mapping, Protocol, Sequence

VALID_DOMAINS: frozenset[str] = frozenset(
    {"learning", "market", "ops", "core", "paper", "research", "execution"}
)
PG_NATIVE_ROUTING_KEY_PREFIX = "db:routing:v1:"

DbEngine = Literal["d1", "pg"]

_MODE_TO_ENGINE: Mapping[str, DbEngine] = MappingProxyType(
    {
        "d1": "d1",
        "d1_only": "d1",
        "dual_write_read_d1": "d1",
        "pg": "pg",
        "pg_native": "pg",
        "pg_only": "pg",
    }
)

_SQLSTATE_RE = re.compile(r"^[0-9A-Z]{5}$")


class DomainRoutingConfigError(RuntimeError):
    """Sanitized fail-closed routing config error (never contains SQL/params/DSN)."""

    def __init__(self, code: str, domain: str) -> None:
        super().__init__(f"{code}:{domain}")
        self.code = code
        self.domain = domain


class PgTransportUnavailableError(RuntimeError):
    """Sanitized fail-closed error when PG mode lacks a transport or PG SQL."""

    def __init__(self, code: str, domain: str) -> None:
        super().__init__(f"{code}:{domain}")
        self.code = code
        self.domain = domain


class PgExecutionError(RuntimeError):
    """Sanitized PostgreSQL execution error (never leaks SQL, params, or DSN)."""

    def __init__(
        self,
        code: str,
        domain: str,
        statement_id: str = "",
        *,
        sqlstate: str | None = None,
    ) -> None:
        suffix = f":{statement_id}" if statement_id else ""
        super().__init__(f"pg_execution_error:{code}:{domain}{suffix}")
        self.code = code
        self.domain = domain
        self.statement_id = statement_id
        self.sqlstate = sqlstate if (isinstance(sqlstate, str) and _SQLSTATE_RE.match(sqlstate)) else None


@dataclass(frozen=True)
class DomainRoutingDecision:
    domain: str
    engine: DbEngine
    raw_mode: str
    updated_at: str | None = None
    release_ref: str | None = None


@dataclass(frozen=True)
class DualSql:
    """Explicit checked-in pair of D1 (SQLite) and PG-native SQL statements."""

    d1_sql: str
    pg_sql: str
    statement_id: str = ""


class PgTransaction(Protocol):
    """Single-transaction PostgreSQL cursor handle for atomic lock + check + write."""

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        statement_id: str = "",
    ) -> list[dict[str, Any]]: ...

    def execute(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        statement_id: str = "",
    ) -> dict[str, Any]: ...


class PgTransport(Protocol):
    """Pluggable PostgreSQL transport interface (connection choice finalized after #678).

    Type & transaction contract:
      - `COUNT(*)` and PostgreSQL `BIGINT` (`int8`) columns decode to Python `int`
        in `PsycopgPgTransport` (psycopg 3 returns native `int`).
      - `batch_execute` executes all statements atomically inside one PostgreSQL
        transaction (all-or-nothing rollback on mid-batch failure), whereas D1's
        HTTP `batch_execute` executes statement-by-statement. Callers must not
        depend on partial-commit behavior when migrating to PG.
    """

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
    ) -> list[dict[str, Any]]: ...

    def execute(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
    ) -> dict[str, Any]: ...

    def batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
    ) -> dict[str, Any]: ...

    def atomic_batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
    ) -> dict[str, Any]: ...

    def transaction(
        self,
        *,
        timeout: float = 60.0,
        lock_timeout: float | None = 5.0,
    ) -> contextlib.AbstractContextManager[PgTransaction]: ...


def _assert_valid_domain(domain: str) -> str:
    norm = str(domain or "").strip().lower()
    if norm not in VALID_DOMAINS:
        raise DomainRoutingConfigError("routing_domain_invalid", str(domain))
    return norm


def routing_kv_key(domain: str) -> str:
    norm = _assert_valid_domain(domain)
    return f"{PG_NATIVE_ROUTING_KEY_PREFIX}{norm}"


def _default_kv_reader(key: str) -> str | None:
    """Default fail-closed Cloudflare KV reader shared across Controller and Jobs."""
    from services import kv_client

    return kv_client.get(key, timeout=5.0, strict=True)


def parse_domain_routing_raw(
    domain: str,
    raw: str | None,
) -> DomainRoutingDecision:
    """Parse `db:routing:v1:<domain>` JSON strictly fail-closed."""
    norm = _assert_valid_domain(domain)
    if raw is None or not isinstance(raw, str) or not raw.strip():
        raise DomainRoutingConfigError("routing_config_missing", norm)

    stripped = raw.strip()
    try:
        parsed = json.loads(stripped)
    except Exception:
        raise DomainRoutingConfigError("routing_config_invalid_json", norm) from None

    if not isinstance(parsed, dict):
        raise DomainRoutingConfigError("routing_config_invalid_shape", norm)

    mode_val = parsed.get("mode")
    if not isinstance(mode_val, str):
        raise DomainRoutingConfigError("routing_config_invalid_mode", norm)
    raw_mode = mode_val.strip()
    engine = _MODE_TO_ENGINE.get(raw_mode)
    if engine is None:
        raise DomainRoutingConfigError("routing_config_invalid_mode", norm)

    updated_at = parsed.get("updated_at")
    release_ref = parsed.get("release_ref")
    return DomainRoutingDecision(
        domain=norm,
        engine=engine,
        raw_mode=raw_mode,
        updated_at=updated_at if isinstance(updated_at, str) else None,
        release_ref=release_ref if isinstance(release_ref, str) else None,
    )


def resolve_domain_routing_from_kv(
    domain: str,
    kv_reader: Callable[[str], str | None] | None = None,
) -> DomainRoutingDecision:
    """Resolve routing config for `domain` from Cloudflare KV strictly fail-closed."""
    norm = _assert_valid_domain(domain)
    reader = _default_kv_reader if kv_reader is None else kv_reader
    if not callable(reader):
        raise DomainRoutingConfigError("routing_kv_reader_missing", norm)
    try:
        raw = reader(routing_kv_key(norm))
    except DomainRoutingConfigError:
        raise
    except Exception:
        raise DomainRoutingConfigError("routing_config_unreadable", norm) from None
    return parse_domain_routing_raw(norm, raw)


class FlowRoutingContext:
    """Immutable per-flow frozen routing context (D2: read once at flow start)."""

    __slots__ = (
        "_flow_id",
        "_frozen_at",
        "_decisions",
        "_pg_transports",
        "_pg_transport_resolver",
    )

    def __init__(
        self,
        decisions: Mapping[str, DomainRoutingDecision],
        *,
        flow_id: str | None = None,
        pg_transports: Mapping[str, PgTransport] | None = None,
        pg_transport_resolver: Callable[[str], PgTransport | None] | None = None,
    ) -> None:
        clean_decisions: dict[str, DomainRoutingDecision] = {}
        for dom, dec in decisions.items():
            norm = _assert_valid_domain(dom)
            clean_decisions[norm] = dec
        clean_transports: dict[str, PgTransport] = {}
        if pg_transports:
            for dom, tr in pg_transports.items():
                norm = _assert_valid_domain(dom)
                clean_transports[norm] = tr

        object.__setattr__(
            self,
            "_flow_id",
            flow_id or f"flow-{_dt.datetime.now(_dt.timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}",
        )
        object.__setattr__(
            self,
            "_frozen_at",
            _dt.datetime.now(_dt.timezone.utc).isoformat(),
        )
        object.__setattr__(self, "_decisions", MappingProxyType(clean_decisions))
        object.__setattr__(self, "_pg_transports", MappingProxyType(clean_transports))
        object.__setattr__(self, "_pg_transport_resolver", pg_transport_resolver)

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError("FlowRoutingContext is immutable")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("FlowRoutingContext is immutable")

    @property
    def flow_id(self) -> str:
        return self._flow_id

    @property
    def frozen_at(self) -> str:
        return self._frozen_at

    @property
    def domains(self) -> Mapping[str, DomainRoutingDecision]:
        return self._decisions

    def get_decision(self, domain: str) -> DomainRoutingDecision:
        norm = _assert_valid_domain(domain)
        dec = self._decisions.get(norm)
        if dec is None:
            raise DomainRoutingConfigError("routing_domain_not_frozen", norm)
        return dec

    def get_engine(self, domain: str) -> DbEngine:
        return self.get_decision(domain).engine

    def get_pg_transport(self, domain: str) -> PgTransport:
        norm = _assert_valid_domain(domain)
        dec = self.get_decision(norm)
        if dec.engine != "pg":
            raise DomainRoutingConfigError("routing_not_in_pg_mode", norm)
        transport = self._pg_transports.get(norm)
        if transport is None and self._pg_transport_resolver is not None:
            transport = self._pg_transport_resolver(norm)
        if transport is None and _DEFAULT_PG_TRANSPORT_RESOLVER is not None:
            transport = _DEFAULT_PG_TRANSPORT_RESOLVER(norm)
        if transport is None:
            raise PgTransportUnavailableError("pg_transport_not_configured", norm)
        return transport


def freeze_flow_routing(
    domains: Sequence[str],
    *,
    kv_reader: Callable[[str], str | None] | None = None,
    pg_transports: Mapping[str, PgTransport] | None = None,
    pg_transport_resolver: Callable[[str], PgTransport | None] | None = None,
    flow_id: str | None = None,
) -> FlowRoutingContext:
    """Freeze routing config ONCE at flow start from Cloudflare KV (D2).

    Uses `kv_reader` when supplied (e.g. unit tests) or defaults to
    `services.kv_client.get(key, strict=True)`. Fails closed if any requested
    domain's config is missing, unreadable, or invalid.
    """
    decisions: dict[str, DomainRoutingDecision] = {}
    for raw_dom in domains:
        norm = _assert_valid_domain(raw_dom)
        if norm in decisions:
            continue
        decisions[norm] = resolve_domain_routing_from_kv(norm, kv_reader)
    return FlowRoutingContext(
        decisions,
        flow_id=flow_id,
        pg_transports=pg_transports,
        pg_transport_resolver=pg_transport_resolver,
    )


async def freeze_flow_routing_async(
    domains: Sequence[str],
    *,
    kv_reader: Callable[[str], str | None] | None = None,
    pg_transports: Mapping[str, PgTransport] | None = None,
    pg_transport_resolver: Callable[[str], PgTransport | None] | None = None,
    flow_id: str | None = None,
) -> FlowRoutingContext:
    """Async counterpart to `freeze_flow_routing` that offloads KV HTTP reads."""
    return await asyncio.to_thread(
        freeze_flow_routing,
        domains,
        kv_reader=kv_reader,
        pg_transports=pg_transports,
        pg_transport_resolver=pg_transport_resolver,
        flow_id=flow_id,
    )


def freeze_flow_routing_from_raw(
    raw_by_domain: Mapping[str, str | None],
    *,
    pg_transports: Mapping[str, PgTransport] | None = None,
    pg_transport_resolver: Callable[[str], PgTransport | None] | None = None,
    flow_id: str | None = None,
) -> FlowRoutingContext:
    """Freeze routing decisions from raw KV JSON payloads forwarded by a KV-authorized dispatcher.

    Used by least-privilege Modal jobs that lack Cloudflare API tokens: the dispatching
    Cloud Run controller reads `db:routing:v1:<domain>` via `kv_client.get(..., strict=True)`
    and forwards the raw KV JSON into the job payload, which is strictly parsed here.
    """
    decisions: dict[str, DomainRoutingDecision] = {}
    for raw_dom, raw_val in raw_by_domain.items():
        norm = _assert_valid_domain(raw_dom)
        decisions[norm] = parse_domain_routing_raw(norm, raw_val)
    return FlowRoutingContext(
        decisions,
        flow_id=flow_id,
        pg_transports=pg_transports,
        pg_transport_resolver=pg_transport_resolver,
    )


def create_frozen_flow_routing(
    engines: Mapping[str, DbEngine],
    *,
    pg_transports: Mapping[str, PgTransport] | None = None,
    pg_transport_resolver: Callable[[str], PgTransport | None] | None = None,
    flow_id: str | None = None,
) -> FlowRoutingContext:
    """Construct an immutable FlowRoutingContext from explicit domain -> engine map."""
    decisions: dict[str, DomainRoutingDecision] = {}
    for dom, eng in engines.items():
        norm = _assert_valid_domain(dom)
        if eng not in ("d1", "pg"):
            raise DomainRoutingConfigError("routing_config_invalid_mode", norm)
        decisions[norm] = DomainRoutingDecision(
            domain=norm,
            engine=eng,
            raw_mode="pg_native" if eng == "pg" else "d1_only",
        )
    return FlowRoutingContext(
        decisions,
        flow_id=flow_id,
        pg_transports=pg_transports,
        pg_transport_resolver=pg_transport_resolver,
    )


_FLOW_ROUTING_CTX: contextvars.ContextVar[FlowRoutingContext | None] = contextvars.ContextVar(
    "pg_native_flow_routing_ctx",
    default=None,
)

_DEFAULT_PG_TRANSPORT_RESOLVER: Callable[[str], PgTransport | None] | None = None


def set_default_pg_transport_resolver(
    resolver: Callable[[str], PgTransport | None] | None,
) -> None:
    """Register process-level PG transport factory (swappable after Card #678)."""
    global _DEFAULT_PG_TRANSPORT_RESOLVER
    _DEFAULT_PG_TRANSPORT_RESOLVER = resolver


def current_flow_routing() -> FlowRoutingContext | None:
    return _FLOW_ROUTING_CTX.get()


@contextlib.contextmanager
def flow_routing_scope(ctx: FlowRoutingContext) -> Iterator[FlowRoutingContext]:
    """Bind a frozen FlowRoutingContext for the duration of a business flow."""
    token = _FLOW_ROUTING_CTX.set(ctx)
    try:
        yield ctx
    finally:
        _FLOW_ROUTING_CTX.reset(token)


def flow_routing_dependency(domains: Sequence[str]):
    """Build a FastAPI dependency that freezes `domains` once per request into `flow_routing_scope`."""
    frozen_domains = tuple(_assert_valid_domain(dom) for dom in domains)

    async def _freeze_request_routing():
        existing = _FLOW_ROUTING_CTX.get()
        if existing is not None and all(dom in existing.domains for dom in frozen_domains):
            yield existing
            return
        ctx = await freeze_flow_routing_async(frozen_domains)
        with flow_routing_scope(ctx):
            yield ctx

    return _freeze_request_routing


def _extract_pg_sqlstate(exc: BaseException) -> str | None:
    sqlstate = getattr(exc, "sqlstate", None)
    if isinstance(sqlstate, str) and _SQLSTATE_RE.match(sqlstate):
        return sqlstate
    return None


def _classify_pg_error_code(exc: BaseException) -> str:
    sqlstate = _extract_pg_sqlstate(exc)
    if sqlstate is not None:
        return f"pg_{sqlstate}"
    if isinstance(exc, TimeoutError):
        return "timeout"
    return "query_failed"


def _resolve_active_engine_and_transport(
    domain: str,
    routing: FlowRoutingContext | None,
) -> tuple[DbEngine, PgTransport | None]:
    norm = _assert_valid_domain(domain)
    ctx = routing if routing is not None else _FLOW_ROUTING_CTX.get()
    if ctx is None:
        raise DomainRoutingConfigError("routing_not_frozen", norm)
    engine = ctx.get_engine(norm)
    if engine == "d1":
        return "d1", None
    return "pg", ctx.get_pg_transport(norm)


def active_routing_engine(
    domain: str,
    *,
    routing: FlowRoutingContext | None = None,
) -> DbEngine:
    """Return the frozen engine ('d1' or 'pg') for `domain`; fails closed if unfrozen."""
    engine, _ = _resolve_active_engine_and_transport(domain, routing)
    return engine


@contextlib.contextmanager
def routed_pg_transaction(
    domain: str,
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 60.0,
    lock_timeout: float | None = 5.0,
) -> Iterator[PgTransaction]:
    """Open a single PostgreSQL transaction (READ COMMITTED) with bounded statement & lock timeouts.

    Fails closed if `domain` is unfrozen, not routed to PG, or has no PG transport configured.
    """
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine != "pg":
        raise DomainRoutingConfigError("routing_not_in_pg_mode", norm)
    assert transport is not None
    tx_fn = getattr(transport, "transaction", None)
    if not callable(tx_fn):
        raise PgTransportUnavailableError("pg_transaction_not_supported", norm)
    with tx_fn(timeout=timeout, lock_timeout=lock_timeout) as tx:
        yield tx


def _ensure_statement_id_error(exc: PgExecutionError, domain: str, statement_id: str) -> PgExecutionError:
    if exc.statement_id or not statement_id:
        return exc
    return PgExecutionError(exc.code, domain, statement_id, sqlstate=exc.sqlstate)


def try_routed_pg_query(
    domain: str,
    dual_sql: DualSql,
    params: list[Any] | tuple[Any, ...] | None = None,
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 60.0,
) -> tuple[bool, list[dict[str, Any]]]:
    """If `domain` is routed to PG, execute `dual_sql.pg_sql` and return `(True, rows)`.

    If routed to D1, returns `(False, [])` so callers with static-SQL AST contracts
    (e.g. Board #636 in `strategy_mining_job_main.py`) can execute their literal
    read query call unchanged.
    """
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine == "d1":
        return False, []
    if not dual_sql.pg_sql or not dual_sql.pg_sql.strip():
        raise PgTransportUnavailableError("pg_sql_missing", norm)
    assert transport is not None
    try:
        rows = transport.query(dual_sql.pg_sql, () if params is None else params, timeout=timeout)
        return True, rows
    except PgExecutionError as exc:
        raise _ensure_statement_id_error(exc, norm, dual_sql.statement_id) from None
    except (DomainRoutingConfigError, PgTransportUnavailableError):
        raise
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), norm, dual_sql.statement_id) from None


def routed_query(
    domain: str,
    d1_query_fn: Callable[..., list[dict[str, Any]]],
    dual_sql: DualSql,
    params: list[Any] | tuple[Any, ...] | None = None,
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Execute a read query on D1 (byte-identical SQL/params) or PG (single source)."""
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine == "d1":
        if params is None:
            return d1_query_fn(dual_sql.d1_sql)
        return d1_query_fn(dual_sql.d1_sql, params)

    if not dual_sql.pg_sql or not dual_sql.pg_sql.strip():
        raise PgTransportUnavailableError("pg_sql_missing", norm)
    assert transport is not None
    try:
        return transport.query(dual_sql.pg_sql, () if params is None else params, timeout=timeout)
    except PgExecutionError as exc:
        raise _ensure_statement_id_error(exc, norm, dual_sql.statement_id) from None
    except (DomainRoutingConfigError, PgTransportUnavailableError):
        raise
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), norm, dual_sql.statement_id) from None


def routed_execute(
    domain: str,
    d1_execute_fn: Callable[..., dict[str, Any]],
    dual_sql: DualSql,
    params: list[Any] | tuple[Any, ...] | None = None,
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 60.0,
) -> dict[str, Any]:
    """Execute a single write statement with strict single write ownership."""
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine == "d1":
        if params is None:
            return d1_execute_fn(dual_sql.d1_sql)
        return d1_execute_fn(dual_sql.d1_sql, params)

    if not dual_sql.pg_sql or not dual_sql.pg_sql.strip():
        raise PgTransportUnavailableError("pg_sql_missing", norm)
    assert transport is not None
    try:
        return transport.execute(dual_sql.pg_sql, () if params is None else params, timeout=timeout)
    except PgExecutionError as exc:
        raise _ensure_statement_id_error(exc, norm, dual_sql.statement_id) from None
    except (DomainRoutingConfigError, PgTransportUnavailableError):
        raise
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), norm, dual_sql.statement_id) from None


async def routed_async_query(
    domain: str,
    d1_coro_fn: Callable[..., Any],
    dual_sql: DualSql,
    params: list[Any] | tuple[Any, ...] | None = None,
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Async counterpart to `routed_query` for FastAPI/LangGraph async services.

    Offloads synchronous PG transport I/O via `asyncio.to_thread` so the event loop
    is never blocked.
    """
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine == "d1":
        if params is None:
            return await d1_coro_fn(dual_sql.d1_sql)
        return await d1_coro_fn(dual_sql.d1_sql, params)

    if not dual_sql.pg_sql or not dual_sql.pg_sql.strip():
        raise PgTransportUnavailableError("pg_sql_missing", norm)
    assert transport is not None
    try:
        return await asyncio.to_thread(
            transport.query,
            dual_sql.pg_sql,
            () if params is None else params,
            timeout=timeout,
        )
    except PgExecutionError as exc:
        raise _ensure_statement_id_error(exc, norm, dual_sql.statement_id) from None
    except (DomainRoutingConfigError, PgTransportUnavailableError):
        raise
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), norm, dual_sql.statement_id) from None


async def routed_async_execute_bool(
    domain: str,
    d1_coro_fn: Callable[..., Any],
    dual_sql: DualSql,
    params: list[Any] | tuple[Any, ...] | None = None,
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 60.0,
) -> bool:
    """Async counterpart for `_d1_exec(...) -> bool` callers with single write ownership.

    Offloads synchronous PG transport I/O via `asyncio.to_thread` so the event loop
    is never blocked.
    """
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine == "d1":
        if params is None:
            return bool(await d1_coro_fn(dual_sql.d1_sql))
        return bool(await d1_coro_fn(dual_sql.d1_sql, params))

    if not dual_sql.pg_sql or not dual_sql.pg_sql.strip():
        raise PgTransportUnavailableError("pg_sql_missing", norm)
    assert transport is not None
    try:
        res = await asyncio.to_thread(
            transport.execute,
            dual_sql.pg_sql,
            () if params is None else params,
            timeout=timeout,
        )
        return bool(res.get("success", True))
    except PgExecutionError as exc:
        raise _ensure_statement_id_error(exc, norm, dual_sql.statement_id) from None
    except (DomainRoutingConfigError, PgTransportUnavailableError):
        raise
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), norm, dual_sql.statement_id) from None


def routed_atomic_batch_execute(
    domain: str,
    d1_atomic_batch_fn: Callable[..., dict[str, Any]],
    dual_statements: Sequence[tuple[DualSql, Sequence[Any]]],
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    """Execute an atomic batch (D1 batch vs explicit PG BEGIN...COMMIT)."""
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine == "d1":
        d1_stmts = [(stmt.d1_sql, list(p)) for stmt, p in dual_statements]
        return d1_atomic_batch_fn(d1_stmts)

    pg_stmts: list[tuple[str, Sequence[Any]]] = []
    for stmt, p in dual_statements:
        if not stmt.pg_sql or not stmt.pg_sql.strip():
            raise PgTransportUnavailableError("pg_sql_missing", norm)
        pg_stmts.append((stmt.pg_sql, tuple(p)))
    assert transport is not None
    try:
        return transport.atomic_batch_execute(pg_stmts, timeout=timeout)
    except PgExecutionError as exc:
        raise _ensure_statement_id_error(exc, norm, "atomic_batch") from None
    except (DomainRoutingConfigError, PgTransportUnavailableError):
        raise
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), norm, "atomic_batch") from None


def routed_batch_execute(
    domain: str,
    d1_batch_fn: Callable[..., dict[str, Any]],
    dual_statements: Sequence[tuple[DualSql, Sequence[Any]]],
    *,
    routing: FlowRoutingContext | None = None,
    timeout: float = 30.0,
) -> dict[str, Any]:
    """Execute a batch of statements on D1 or PG (single write owner).

    Note: PG executes the batch inside one atomic transaction (all-or-nothing),
    whereas D1's HTTP batch runs statement-by-statement.
    """
    norm = _assert_valid_domain(domain)
    engine, transport = _resolve_active_engine_and_transport(norm, routing)
    if engine == "d1":
        d1_stmts = [(stmt.d1_sql, list(p)) for stmt, p in dual_statements]
        return d1_batch_fn(d1_stmts)

    pg_stmts: list[tuple[str, Sequence[Any]]] = []
    for stmt, p in dual_statements:
        if not stmt.pg_sql or not stmt.pg_sql.strip():
            raise PgTransportUnavailableError("pg_sql_missing", norm)
        pg_stmts.append((stmt.pg_sql, tuple(p)))
    assert transport is not None
    try:
        return transport.batch_execute(pg_stmts, timeout=timeout)
    except PgExecutionError as exc:
        raise _ensure_statement_id_error(exc, norm, "batch") from None
    except (DomainRoutingConfigError, PgTransportUnavailableError):
        raise
    except Exception as exc:
        raise PgExecutionError(_classify_pg_error_code(exc), norm, "batch") from None


class _PsycopgPgTransaction:
    """Single-transaction wrapper over a psycopg 3 RawCursor (`$1..$n`)."""

    def __init__(self, cur: Any, domain: str) -> None:
        self._cur = cur
        self._domain = domain

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        statement_id: str = "",
    ) -> list[dict[str, Any]]:
        try:
            self._cur.execute(sql, tuple(params) if params else None)
            return PsycopgPgTransport._cursor_rows(self._cur)
        except Exception as exc:
            raise PgExecutionError(
                _classify_pg_error_code(exc),
                self._domain,
                statement_id,
                sqlstate=_extract_pg_sqlstate(exc),
            ) from None

    def execute(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        statement_id: str = "",
    ) -> dict[str, Any]:
        try:
            self._cur.execute(sql, tuple(params) if params else None)
            rows = PsycopgPgTransport._cursor_rows(self._cur)
            changes = max(0, int(self._cur.rowcount or 0))
            return {"success": True, "meta": {"changes": changes}, "results": rows}
        except Exception as exc:
            raise PgExecutionError(
                _classify_pg_error_code(exc),
                self._domain,
                statement_id,
                sqlstate=_extract_pg_sqlstate(exc),
            ) from None


class PsycopgPgTransport:
    """Concrete pluggable PgTransport backed by psycopg 3 `RawCursor` (`$1..$n`).

    Supports either a borrowed connection (caller manages lifecycle, e.g. tests) or a
    `connect_fn` factory that opens a fresh connection per call. Never logs or leaks
    SQL, bound params, or connection strings.
    """

    def __init__(
        self,
        *,
        conn: Any = None,
        connect_fn: Callable[[], Any] | None = None,
        domain: str = "execution",
    ) -> None:
        if (conn is None) == (connect_fn is None):
            raise ValueError("PsycopgPgTransport requires exactly one of conn or connect_fn")
        self._conn = conn
        self._connect_fn = connect_fn
        self._domain = _assert_valid_domain(domain)

    @contextlib.contextmanager
    def _acquire_conn(self) -> Iterator[Any]:
        if self._conn is not None:
            yield self._conn
            return
        assert self._connect_fn is not None
        try:
            conn = self._connect_fn()
        except PgExecutionError:
            raise
        except Exception as exc:
            raise PgExecutionError(
                _classify_pg_error_code(exc) if _extract_pg_sqlstate(exc) else "connect_failed",
                self._domain,
                "connect",
                sqlstate=_extract_pg_sqlstate(exc),
            ) from None
        try:
            yield conn
        finally:
            try:
                conn.close()
            except Exception:
                pass

    @staticmethod
    def _cursor_rows(cur: Any) -> list[dict[str, Any]]:
        desc = getattr(cur, "description", None)
        if not desc:
            return []
        cols = [d.name if hasattr(d, "name") else d[0] for d in desc]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    @staticmethod
    def _open_raw_cursor(conn: Any) -> Any:
        import psycopg  # type: ignore[import-not-found]

        return psycopg.RawCursor(conn)

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
        statement_id: str = "",
    ) -> list[dict[str, Any]]:
        timeout_ms = max(1, int(timeout * 1000))
        with self._acquire_conn() as conn:
            try:
                with self._open_raw_cursor(conn) as cur:
                    cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                    cur.execute(f"SET LOCAL idle_in_transaction_session_timeout = {max(1000, timeout_ms)}")
                    cur.execute(sql, tuple(params) if params else None)
                    rows = self._cursor_rows(cur)
                conn.commit()
                return rows
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise PgExecutionError(
                    _classify_pg_error_code(exc),
                    self._domain,
                    statement_id,
                    sqlstate=_extract_pg_sqlstate(exc),
                ) from None

    def execute(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        timeout: float = 60.0,
        statement_id: str = "",
    ) -> dict[str, Any]:
        timeout_ms = max(1, int(timeout * 1000))
        with self._acquire_conn() as conn:
            try:
                with self._open_raw_cursor(conn) as cur:
                    cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                    cur.execute(f"SET LOCAL idle_in_transaction_session_timeout = {max(1000, timeout_ms)}")
                    cur.execute(sql, tuple(params) if params else None)
                    rows = self._cursor_rows(cur)
                    changes = max(0, int(cur.rowcount or 0))
                conn.commit()
                return {"success": True, "meta": {"changes": changes}, "results": rows}
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise PgExecutionError(
                    _classify_pg_error_code(exc),
                    self._domain,
                    statement_id,
                    sqlstate=_extract_pg_sqlstate(exc),
                ) from None

    def batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
        statement_id: str = "batch",
    ) -> dict[str, Any]:
        if not statements:
            return {"total": 0, "success_count": 0, "error_count": 0, "changes_total": 0}
        return self.atomic_batch_execute(statements, timeout=timeout, statement_id=statement_id)

    def atomic_batch_execute(
        self,
        statements: Sequence[tuple[str, Sequence[Any]]],
        *,
        timeout: float = 30.0,
        statement_id: str = "atomic_batch",
    ) -> dict[str, Any]:
        if not statements:
            return {
                "total": 0,
                "success_count": 0,
                "error_count": 0,
                "changes_total": 0,
                "atomic": True,
            }
        timeout_ms = max(1, int(timeout * 1000))
        changes_total = 0
        with self._acquire_conn() as conn:
            try:
                with self._open_raw_cursor(conn) as cur:
                    cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                    for sql, params in statements:
                        cur.execute(sql, tuple(params) if params else None)
                        if cur.rowcount and cur.rowcount > 0:
                            changes_total += int(cur.rowcount)
                conn.commit()
                return {
                    "total": len(statements),
                    "success_count": len(statements),
                    "error_count": 0,
                    "changes_total": changes_total,
                    "atomic": True,
                }
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise PgExecutionError(
                    _classify_pg_error_code(exc),
                    self._domain,
                    statement_id,
                    sqlstate=_extract_pg_sqlstate(exc),
                ) from None

    @contextlib.contextmanager
    def transaction(
        self,
        *,
        timeout: float = 60.0,
        lock_timeout: float | None = 5.0,
    ) -> Iterator[PgTransaction]:
        """Run multiple statements (e.g. advisory lock + check + write) in ONE PG transaction."""
        timeout_ms = max(1, int(timeout * 1000))
        lock_timeout_ms = max(1, int(lock_timeout * 1000)) if lock_timeout is not None else None
        with self._acquire_conn() as conn:
            try:
                with self._open_raw_cursor(conn) as cur:
                    cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                    # 連線端斷網或當機時，伺服器要自己放掉鎖；不然一個掛住的讀取者會讓停止鍵一直寫不進去。
                    cur.execute(f"SET LOCAL idle_in_transaction_session_timeout = {max(1000, timeout_ms)}")
                    if lock_timeout_ms is not None:
                        cur.execute(f"SET LOCAL lock_timeout = {lock_timeout_ms}")
                    yield _PsycopgPgTransaction(cur, self._domain)
                conn.commit()
            except Exception:
                try:
                    conn.rollback()
                except Exception:
                    pass
                raise
