"""Card #1021: Read-only per-domain D1 / Cloud SQL (PG16) routed reader for tools/live.

Contracts:
  1. Per-domain routing strictly from Cloudflare KV `db:routing:v1:<domain>` via
     `services.pg_native_routing.resolve_domain_routing_from_kv(..., kv_reader=...)`.
     Never hardcoded to D1, never reads env-var routing fallbacks, never assumes all
     domains cut over together.
  2. Fail-closed on missing/unreadable/invalid routing config or unreachable PG:
     raises `DomainReadUnavailableError` with sanitized static codes and executes
     ZERO D1 fallback queries.
  3. Strictly read-only on BOTH engines:
     - Every SQL statement passes `_assert_shadow_read_only_sql`.
     - D1 uses `ShadowDomainD1Client` (`SELECT` / `WITH` / `EXPLAIN` only).
     - PG executes inside `SET LOCAL statement_timeout = <ms>`,
       `SET TRANSACTION READ ONLY`, and `SET LOCAL search_path = <domain>, public`,
       using `pg_d1_adapter._open_fidelity_raw_cursor` + `_fetch_normalized_rows`
       for exact SPEC §2 type parity.
  4. Zero broker calls, zero credential/DSN/SQL leakage in errors or metadata.
"""
from __future__ import annotations

import os
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

REPO_ROOT = Path(__file__).resolve().parents[2]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from services.d1_domain_client import (  # noqa: E402
    _assert_shadow_read_only_sql,
    shadow_client_for_domain,
)
from services.pg_d1_adapter import (  # noqa: E402
    PgConnectionPool,
    _classify_pg_error_code,
    _fetch_normalized_rows,
    _open_fidelity_raw_cursor,
    _validate_bind_params,
    sql_sha8,
)
from services.pg_native_routing import (  # noqa: E402
    DomainRoutingConfigError,
    DomainRoutingDecision,
    FlowRoutingContext,
    PgExecutionError,
    VALID_DOMAINS,
    resolve_domain_routing_from_kv,
)

SOURCE_D1 = "d1"
SOURCE_CLOUDSQL = "cloudsql"
SOURCE_NOT_RECEIVED = "not_received"

_PG_DSN_ENV_KEYS: tuple[str, ...] = (
    "PG_RO_DSN",
    "CLOUDSQL_RO_DSN",
    "CLOUDSQL_PG_DSN",
    "CLOUDSQL_DSN",
)

# Exact curated D1 -> PG16 SQL registry for tools/live read-only tools.
# Every PG query is explicitly schema-qualified (`paper.*`, `ops.*`, `execution.*`)
# so it works regardless of the PG role's default search_path (e.g. `learning, sv_mirror`).
_STATIC_LIVE_TOOL_PG_SQL: dict[tuple[str, str], str] = {
    (
        "paper",
        "SELECT plan_id,policy_identity,payload_json FROM l4_portfolio_plans_v1 "
        "WHERE account_id=? AND activated=1 AND signal_date=? ORDER BY created_at",
    ): (
        "SELECT plan_id, policy_identity, payload_json FROM paper.l4_portfolio_plans_v1 "
        "WHERE account_id = $1 AND activated = 1 AND signal_date = $2 ORDER BY created_at"
    ),
    (
        "paper",
        "SELECT i.symbol, MIN(i.created_at) AS first_created_at "
        "FROM pending_buy_runs r "
        "JOIN pending_buy_items i ON i.run_id=r.id "
        "WHERE r.trade_date=? "
        "GROUP BY i.symbol "
        "HAVING MIN(i.created_at)>?",
    ): (
        "SELECT i.symbol, MIN(i.created_at) AS first_created_at "
        "FROM paper.pending_buy_runs r "
        "JOIN paper.pending_buy_items i ON i.run_id = r.id "
        "WHERE r.trade_date = $1 "
        "GROUP BY i.symbol "
        "HAVING MIN(i.created_at) > $2"
    ),
    (
        "paper",
        "SELECT status,reason,detail_json FROM paper_execution_events "
        "WHERE account_id=? AND trade_date=? AND event_type='snapshot_audit' ORDER BY id",
    ): (
        "SELECT status, reason, detail_json FROM paper.paper_execution_events "
        "WHERE account_id = $1 AND trade_date = $2 AND event_type = 'snapshot_audit' ORDER BY id"
    ),
    (
        "paper",
        "SELECT shares,price,commission,tax FROM paper_orders "
        "WHERE account_id=? AND created_at>=? AND created_at<?",
    ): (
        "SELECT shares, price, commission, tax FROM paper.paper_orders "
        "WHERE account_id = $1 AND created_at >= $2 AND created_at < $3"
    ),
    (
        "ops",
        "SELECT status FROM scheduler_execution_tickets_v1 "
        "WHERE scheduler_job_id='evening-chain' "
        "AND business_date=? AND ticket_kind='physical_root' "
        "ORDER BY updated_at DESC, ticket_id DESC LIMIT 1",
    ): (
        "SELECT status FROM ops.scheduler_execution_tickets_v1 "
        "WHERE scheduler_job_id = 'evening-chain' "
        "AND business_date = $1 AND ticket_kind = 'physical_root' "
        "ORDER BY updated_at DESC, ticket_id DESC LIMIT 1"
    ),
    (
        "execution",
        "SELECT MIN(account_scope) AS account_scope FROM live_account_observations_v1 "
        "WHERE account_scope>=? AND account_scope<?",
    ): (
        "SELECT MIN(account_scope) AS account_scope FROM execution.live_account_observations_v1 "
        "WHERE account_scope >= $1 AND account_scope < $2"
    ),
    (
        "execution",
        "SELECT MIN(account_scope) AS account_scope FROM live_account_observations_v1 "
        "WHERE account_scope>? AND account_scope<?",
    ): (
        "SELECT MIN(account_scope) AS account_scope FROM execution.live_account_observations_v1 "
        "WHERE account_scope > $1 AND account_scope < $2"
    ),
    (
        "execution",
        "SELECT account_scope,request_id,observed_at FROM live_account_observations_v1 "
        "WHERE account_scope=? ORDER BY observed_at DESC, request_id DESC LIMIT 1",
    ): (
        "SELECT account_scope, request_id, observed_at FROM execution.live_account_observations_v1 "
        "WHERE account_scope = $1 ORDER BY observed_at DESC, request_id DESC LIMIT 1"
    ),
    (
        "execution",
        "SELECT payload_json,sha256 FROM live_account_observations_v1 "
        "WHERE account_scope=? AND request_id=?",
    ): (
        "SELECT payload_json, sha256 FROM execution.live_account_observations_v1 "
        "WHERE account_scope = $1 AND request_id = $2"
    ),
    (
        "execution",
        "SELECT name FROM sqlite_master WHERE type='table'",
    ): (
        "SELECT tablename AS name FROM pg_catalog.pg_tables WHERE schemaname = 'execution'"
    ),
    (
        "execution",
        "SELECT name FROM sqlite_master WHERE type='index'",
    ): (
        "SELECT indexname AS name FROM pg_catalog.pg_indexes WHERE schemaname = 'execution'"
    ),
    (
        "execution",
        "SELECT sequence,action,request_id,actor,reason,approval_scope,approval_expires_at,"
        "gate_receipt_sha256,created_at,previous_sha256,row_sha256 "
        "FROM live_submission_control_v1 ORDER BY sequence",
    ): (
        "SELECT sequence, action, request_id, actor, reason, approval_scope, approval_expires_at, "
        "gate_receipt_sha256, created_at, previous_sha256, row_sha256 "
        "FROM execution.live_submission_control_v1 ORDER BY sequence"
    ),
}

_PAPER_SNAPSHOTS_IN_RE = re.compile(
    r"^SELECT date,total_value,benchmark_value,twii_value FROM paper_daily_snapshots "
    r"WHERE account_id=\? AND date IN \((\?(?:,\?)*)\)$"
)
_OPS_PIPELINE_SCOPE_RE = re.compile(
    r"^SELECT COUNT\(\*\) AS n FROM pipeline_stage_runs WHERE business_date=\? "
    r"AND \((last_error LIKE \?(?: OR last_error LIKE \?)*)\)$"
)
_OPS_TICKETS_SCOPE_RE = re.compile(
    r"^SELECT COUNT\(\*\) AS n FROM scheduler_execution_tickets_v1 "
    r"WHERE status IN \('error','blocked'\) AND business_date=\? "
    r"AND \((last_error LIKE \?(?: OR last_error LIKE \?)*)\)$"
)
_OPS_SAME_EVENING_STAGES_RE = re.compile(
    r"^SELECT stage_id, status FROM ops_chain_stage_state_v1 "
    r"WHERE business_date=\? AND chain_id IN \((\?(?:,\?)*)\) AND stage_id IN \((\?(?:,\?)*)\)$"
)


class DomainReadUnavailableError(RuntimeError):
    """Fail-closed sanitized read error (routing unreadable/missing or PG unavailable)."""

    def __init__(self, *, domain: str, reason: str, source: str) -> None:
        super().__init__(f"{reason}:{domain}" if not reason.endswith(f":{domain}") else reason)
        self.domain = domain
        self.reason = reason
        self.source = source


@dataclass(frozen=True)
class DomainRoutingMetadata:
    domain: str
    data_source: str  # "d1" | "cloudsql" | "not_received"
    engine: str | None = None  # "d1" | "pg" | None
    raw_mode: str | None = None
    updated_at: str | None = None
    release_ref: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "domain": self.domain,
            "data_source": self.data_source,
        }
        if self.engine is not None:
            payload["engine"] = self.engine
        if self.raw_mode is not None:
            payload["raw_mode"] = self.raw_mode
        if self.updated_at is not None:
            payload["updated_at"] = self.updated_at
        if self.release_ref is not None:
            payload["release_ref"] = self.release_ref
        if self.error is not None:
            payload["error"] = self.error
        return payload


def _normalize_sql_ws(sql: str) -> str:
    return " ".join(str(sql or "").strip().split())


def resolve_live_tool_pg_sql(domain: str, d1_sql: str) -> str:
    """Resolve an audited, schema-qualified PG16 SELECT statement for a known tools/live query.

    Fails closed (`DomainReadUnavailableError`) on any unrecognized SQL.
    """
    norm_domain = str(domain or "").strip().lower()
    if norm_domain not in VALID_DOMAINS:
        raise DomainReadUnavailableError(
            domain=norm_domain,
            reason="routing_domain_invalid",
            source=SOURCE_NOT_RECEIVED,
        )
    exact = _STATIC_LIVE_TOOL_PG_SQL.get((norm_domain, d1_sql))
    if exact is not None:
        return exact
    compact = _normalize_sql_ws(d1_sql)
    for (dom, key_sql), pg_sql in _STATIC_LIVE_TOOL_PG_SQL.items():
        if dom == norm_domain and _normalize_sql_ws(key_sql) == compact:
            return pg_sql

    if norm_domain == "paper":
        m = _PAPER_SNAPSHOTS_IN_RE.fullmatch(compact)
        if m:
            n_days = m.group(1).count("?")
            placeholders = ",".join(f"${i}" for i in range(2, 2 + n_days))
            return (
                "SELECT date, total_value, benchmark_value, twii_value "
                "FROM paper.paper_daily_snapshots "
                f"WHERE account_id = $1 AND date IN ({placeholders})"
            )

    if norm_domain == "ops":
        m_pipe = _OPS_PIPELINE_SCOPE_RE.fullmatch(compact)
        if m_pipe:
            n_like = m_pipe.group(1).count("?")
            # SQLite ASCII LIKE is case-insensitive; PG ILIKE matches 1:1.
            clauses = " OR ".join(f"last_error ILIKE ${i}" for i in range(2, 2 + n_like))
            return (
                "SELECT COUNT(*) AS n FROM ops.pipeline_stage_runs "
                f"WHERE business_date = $1 AND ({clauses})"
            )
        m_tkt = _OPS_TICKETS_SCOPE_RE.fullmatch(compact)
        if m_tkt:
            n_like = m_tkt.group(1).count("?")
            clauses = " OR ".join(f"last_error ILIKE ${i}" for i in range(2, 2 + n_like))
            return (
                "SELECT COUNT(*) AS n FROM ops.scheduler_execution_tickets_v1 "
                f"WHERE status IN ('error','blocked') AND business_date = $1 AND ({clauses})"
            )
        m_stage = _OPS_SAME_EVENING_STAGES_RE.fullmatch(compact)
        if m_stage:
            n_chains = m_stage.group(1).count("?")
            n_stages = m_stage.group(2).count("?")
            chain_marks = ",".join(f"${i}" for i in range(2, 2 + n_chains))
            stage_start = 2 + n_chains
            stage_marks = ",".join(f"${i}" for i in range(stage_start, stage_start + n_stages))
            return (
                "SELECT stage_id, status FROM ops.ops_chain_stage_state_v1 "
                f"WHERE business_date = $1 AND chain_id IN ({chain_marks}) "
                f"AND stage_id IN ({stage_marks})"
            )

    raise DomainReadUnavailableError(
        domain=norm_domain,
        reason=f"pg_sql_unregistered:{sql_sha8(d1_sql)}",
        source=SOURCE_CLOUDSQL,
    )


def default_pg_connect() -> Any:
    """Open a read-only-capable psycopg 3 connection using repo conventions.

    Checks env DSN vars (`PG_RO_DSN`, `CLOUDSQL_RO_DSN`, `CLOUDSQL_PG_DSN`, `CLOUDSQL_DSN`)
    first (for local/operator runs via Cloud SQL Auth Proxy or ephemeral PG16), then falls
    back to `pg_mirror.connect.connect` ONLY inside Cloud Run (`CLOUD_RUN_JOB` / `K_SERVICE`,
    where `pg_mirror` is packaged; Modal images mount `tools/` without `pg_mirror`).
    Never reads CLI argv, never falls back to D1, and never leaks credentials in exceptions.
    """
    for env_key in _PG_DSN_ENV_KEYS:
        dsn = str(os.environ.get(env_key) or "").strip()
        if dsn:
            import psycopg  # type: ignore[import-not-found]

            return psycopg.connect(dsn, connect_timeout=5)
    if os.environ.get("CLOUD_RUN_JOB", "").strip() or os.environ.get("K_SERVICE", "").strip():
        try:
            from pg_mirror import connect as pg_connect
        except ModuleNotFoundError as exc:
            raise RuntimeError(
                "pg_mirror_unavailable: cannot connect to Cloud SQL without PG DSN or pg_mirror"
            ) from exc
        return pg_connect.connect()
    raise RuntimeError(
        "pg_dsn_not_configured: set PG_RO_DSN/CLOUDSQL_RO_DSN/CLOUDSQL_PG_DSN/CLOUDSQL_DSN "
        "or run in Cloud Run (CLOUD_RUN_JOB/K_SERVICE) with pg_mirror"
    )


def unrouted_d1_refusal(domain: str, kv_get: Callable[[str], Any]) -> str | None:
    """Why a D1-only query function may not read `domain`, or None when D1 is still the owner."""
    try:
        decision = resolve_domain_routing_from_kv(domain, kv_reader=kv_get)
    except DomainRoutingConfigError as exc:
        return None if exc.code == "routing_config_missing" else exc.code
    return None if decision.engine == "d1" else "d1_query_after_cutover"


def read_only_pg_connect() -> Any:
    """`default_pg_connect` with every transaction on the session forced READ ONLY."""
    conn = default_pg_connect()
    conn.read_only = True
    return conn


def summarize_overall_data_source(domain_sources: Mapping[str, str]) -> str:
    """Summarize per-domain source labels into a single receipt-level provenance value."""
    values = set(domain_sources.values())
    if not values or SOURCE_NOT_RECEIVED in values:
        return SOURCE_NOT_RECEIVED
    if values == {SOURCE_D1}:
        return SOURCE_D1
    if values == {SOURCE_CLOUDSQL}:
        return SOURCE_CLOUDSQL
    return "mixed"


class RoutedReadOnlyDbReader:
    """Per-domain fail-closed read-only DB reader driven by `db:routing:v1:<domain>`.

    Callable with `(domain, sql, params)` so it plugs directly into `Collector(query=...)`
    while exposing provenance metadata, routing errors, and exact D1/PG query counts.
    """

    def __init__(
        self,
        domains: Sequence[str],
        *,
        kv_get: Callable[[str], Any],
        d1_query_factory: Callable[[str], Callable[[str, list[Any], float], list[Mapping[str, Any]]]] | None = None,
        pg_connect_fn: Callable[[], Any] | None = None,
        pg_pool: PgConnectionPool | None = None,
        timeout: float = 30.0,
    ) -> None:
        self._timeout = float(timeout)
        self._d1_query_factory = d1_query_factory
        self._d1_clients: dict[str, Callable[[str, list[Any], float], list[Mapping[str, Any]]]] = {}
        self._pg_connect_fn = pg_connect_fn or default_pg_connect
        self._pg_pool = pg_pool
        self._owns_pool = pg_pool is None

        self.domain_sources: dict[str, str] = {}
        self.routing_decisions: dict[str, DomainRoutingMetadata] = {}
        self.domain_errors: dict[str, str] = {}
        self.d1_query_count_by_domain: dict[str, int] = {}
        self.pg_query_count_by_domain: dict[str, int] = {}

        resolved_decisions: dict[str, DomainRoutingDecision] = {}
        for raw_domain in domains:
            dom = str(raw_domain or "").strip().lower()
            if dom not in VALID_DOMAINS:
                raise ValueError(f"invalid_domain:{raw_domain}")
            if dom in self.domain_sources:
                continue
            self.d1_query_count_by_domain[dom] = 0
            self.pg_query_count_by_domain[dom] = 0
            try:
                decision = resolve_domain_routing_from_kv(dom, kv_reader=kv_get)
            except DomainRoutingConfigError as exc:
                self.domain_sources[dom] = SOURCE_NOT_RECEIVED
                self.domain_errors[dom] = exc.code
                self.routing_decisions[dom] = DomainRoutingMetadata(
                    domain=dom,
                    data_source=SOURCE_NOT_RECEIVED,
                    error=exc.code,
                )
                continue
            except Exception:  # noqa: BLE001
                self.domain_sources[dom] = SOURCE_NOT_RECEIVED
                self.domain_errors[dom] = "routing_config_unreadable"
                self.routing_decisions[dom] = DomainRoutingMetadata(
                    domain=dom,
                    data_source=SOURCE_NOT_RECEIVED,
                    error="routing_config_unreadable",
                )
                continue

            resolved_decisions[dom] = decision
            src = SOURCE_CLOUDSQL if decision.engine == "pg" else SOURCE_D1
            self.domain_sources[dom] = src
            self.routing_decisions[dom] = DomainRoutingMetadata(
                domain=dom,
                data_source=src,
                engine=decision.engine,
                raw_mode=decision.raw_mode,
                updated_at=decision.updated_at,
                release_ref=decision.release_ref,
            )

        self._flow_context: FlowRoutingContext | None = (
            FlowRoutingContext(resolved_decisions, flow_id="tools_live_readonly")
            if resolved_decisions
            else None
        )

    @property
    def total_d1_queries(self) -> int:
        return sum(self.d1_query_count_by_domain.values())

    @property
    def total_pg_queries(self) -> int:
        return sum(self.pg_query_count_by_domain.values())

    @property
    def overall_data_source(self) -> str:
        return summarize_overall_data_source(self.domain_sources)

    def routing_decisions_dict(self) -> dict[str, dict[str, Any]]:
        return {dom: meta.to_dict() for dom, meta in sorted(self.routing_decisions.items())}

    def _get_d1_query_fn(self, domain: str) -> Callable[[str, list[Any], float], list[Mapping[str, Any]]]:
        fn = self._d1_clients.get(domain)
        if fn is None:
            if self._d1_query_factory is not None:
                fn = self._d1_query_factory(domain)
            else:
                client = shadow_client_for_domain(domain)
                fn = client.query
            self._d1_clients[domain] = fn
        return fn

    def _get_pg_pool(self) -> PgConnectionPool:
        if self._pg_pool is None:
            self._pg_pool = PgConnectionPool(max_size=4, connect_fn=self._pg_connect_fn)
        return self._pg_pool

    def _query_pg(
        self,
        domain: str,
        d1_sql: str,
        params: Sequence[Any],
        *,
        pg_sql: str | None = None,
        timeout: float | None = None,
    ) -> list[dict[str, Any]]:
        resolved_pg_sql = pg_sql if pg_sql is not None else resolve_live_tool_pg_sql(domain, d1_sql)
        _assert_shadow_read_only_sql(resolved_pg_sql)
        sha8 = sql_sha8(d1_sql)
        validated = _validate_bind_params(params, domain, sha8)
        eff_timeout = self._timeout if timeout is None else float(timeout)
        timeout_ms = max(1, int(eff_timeout * 1000))
        pool = self._get_pg_pool()

        self.pg_query_count_by_domain[domain] = self.pg_query_count_by_domain.get(domain, 0) + 1
        try:
            with pool.connection(domain=domain, sha8=sha8) as conn:
                try:
                    with _open_fidelity_raw_cursor(conn) as cur:
                        cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                        cur.execute("SET TRANSACTION READ ONLY")
                        # domain is strictly validated against VALID_DOMAINS (static lowercase identifiers).
                        cur.execute(f"SET LOCAL search_path = {domain}, public")
                        cur.execute(resolved_pg_sql, validated or None)
                        rows = _fetch_normalized_rows(cur, domain, sha8)
                    conn.commit()
                    return rows
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    raise
        except DomainReadUnavailableError:
            raise
        except PgExecutionError as exc:
            raise DomainReadUnavailableError(
                domain=domain,
                reason=f"pg_unavailable:{exc.code}",
                source=SOURCE_CLOUDSQL,
            ) from None
        except Exception as exc:
            code = _classify_pg_error_code(exc)
            raise DomainReadUnavailableError(
                domain=domain,
                reason=f"pg_unavailable:{code}",
                source=SOURCE_CLOUDSQL,
            ) from None

    def query(
        self,
        domain: str,
        sql: str,
        params: list[Any] | None = None,
        *,
        pg_sql: str | None = None,
        timeout: float | None = None,
    ) -> list[Mapping[str, Any]]:
        norm = str(domain or "").strip().lower()
        if norm not in self.domain_sources:
            raise DomainReadUnavailableError(
                domain=norm,
                reason="routing_domain_not_configured",
                source=SOURCE_NOT_RECEIVED,
            )
        _assert_shadow_read_only_sql(sql)

        # Fail closed on routing config error: NEVER touch D1 or PG!
        routing_err = self.domain_errors.get(norm)
        if routing_err is not None:
            raise DomainReadUnavailableError(
                domain=norm,
                reason=routing_err,
                source=SOURCE_NOT_RECEIVED,
            )

        assert self._flow_context is not None
        engine = self._flow_context.get_engine(norm)
        bound_params = list(params) if params is not None else []
        eff_timeout = self._timeout if timeout is None else float(timeout)

        if engine == "pg":
            return self._query_pg(norm, sql, bound_params, pg_sql=pg_sql, timeout=eff_timeout)

        # engine == "d1": read-only ShadowDomainD1Client path (never mutates).
        self.d1_query_count_by_domain[norm] = self.d1_query_count_by_domain.get(norm, 0) + 1
        d1_fn = self._get_d1_query_fn(norm)
        try:
            return d1_fn(sql, bound_params, eff_timeout)
        except Exception:
            raise DomainReadUnavailableError(
                domain=norm,
                reason="d1_unavailable",
                source=SOURCE_D1,
            ) from None

    def __call__(
        self,
        domain: str,
        sql: str,
        params: list[Any],
    ) -> list[Mapping[str, Any]]:
        return self.query(domain, sql, params)

    def close(self) -> None:
        if self._owns_pool and self._pg_pool is not None:
            self._pg_pool.close_all()
            self._pg_pool = None
