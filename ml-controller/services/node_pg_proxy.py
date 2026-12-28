"""Card #988 3rd PR (SPEC §2.5): Local loopback Python PG proxy for Node Cloud Run jobs.

SPEC: output/cloudsql-wiring-20261227/SPEC.md §2.5

Invariants:
  1. All-D1 zero-change fast path: when all domains in scope are routed to `'d1'`,
     NO HTTP server is started and the Node child receives the EXACT same env vars,
     URLs, and direct Cloudflare D1 REST behavior as before (byte-for-byte identical).
  2. Mixed / PG loopback proxy: when ANY domain is routed to `'pg'`, outer Python
     binds a stdlib ThreadingHTTPServer strictly to `127.0.0.1` on an ephemeral
     random port (`port=0`), speaking the Cloudflare D1 REST response contract
     (`/client/v4/accounts/<acct>/d1/database/<db_id>/query` & `/raw`) backed by
     `pg_d1_adapter.py` (same `PgSqlRegistry` & bounded 4-conn `PgConnectionPool`).
  3. Security: strictly `127.0.0.1` only; fresh cryptographic one-time bearer token
     (`secrets.token_urlsafe(32)`) passed ONLY via env var (NEVER written to disk,
     NEVER logged); constant-time token check rejecting missing/wrong token with 401;
     all `PG_*` credentials stripped from Node child env.
  4. Atomic batch: `{"batch": [...]}` runs in ONE PG transaction (`BEGIN`...`COMMIT`);
     any statement failure rolls back ALL statements.
  5. Concurrency cap: max 4 concurrent PG connections (sharing `PgConnectionPool`);
     excess requests queue and wait up to 30 seconds before returning redacted HTTP 503.
  6. Graceful drain & crash rollback: before outer Python exits, wait for all in-flight
     requests to finish before shutting down; if Node disconnects/crashes mid-transaction,
     uncommitted PG transactions roll back cleanly with 0 lingering locks/connections.
  7. Learning mirror spool guard: exposes `learning_is_pg` and strips `PG_MIRROR_SPOOL`
     when `learning` is routed to `'pg'` so mirror spool writes are never duplicated.
"""
from __future__ import annotations

import contextlib
import contextvars
import hmac
import json
import logging
import math
import os
import re
import secrets
import select
import socket
import threading
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Iterator, Mapping, Sequence

from services.pg_env_sanitize import strip_pg_env
from services.pg_d1_adapter import (
    MAX_POOL_CONNECTIONS,
    PgConnectionPool,
    PgResolvedSql,
    PgSqlMissingError,
    PgSqlRegistry,
    _build_execute_meta,
    _classify_pg_error_code,
    _fetch_normalized_rows,
    _is_strict_enabled,
    _normalize_pg_value,
    _open_fidelity_raw_cursor,
    _validate_bind_params,
    get_active_pg_sql_registry,
    get_process_pg_pool,
    resolve_domain_for_database_id,
    sql_sha8,
)
from services.pg_native_routing import (
    FlowRoutingContext,
    PgExecutionError,
    VALID_DOMAINS,
    current_flow_routing,
    flow_routing_scope,
)

logger = logging.getLogger("node_pg_proxy")

PROXY_URL_ENV = "NODE_D1_PROXY_URL"
PROXY_TOKEN_ENV = "NODE_D1_PROXY_TOKEN"
ROUTING_JSON_ENV = "NODE_DB_ROUTING_JSON"

DEFAULT_PROXY_ACQUIRE_TIMEOUT_SECONDS = 30.0
DEFAULT_PROXY_STATEMENT_TIMEOUT_SECONDS = 60.0
DEFAULT_PROXY_DRAIN_TIMEOUT_SECONDS = 60.0
MAX_PROXY_REQUEST_BYTES = 64 * 1024 * 1024  # 64 MiB defensive upper bound

_D1_REST_PATH_RE = re.compile(
    r"^/client/v4/accounts/([^/]+)/d1/database/([^/]+)/(query|raw|pg-registered)$"
)
_PG_FALLBACK_DB_PREFIX = "pg-domain-"


def _json_safe(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        # `NaN` / `Infinity` are not JSON; D1 REST returns null for them.
        return None
    if isinstance(value, (bytes, bytearray)):
        return list(value)
    if isinstance(value, memoryview):
        return list(value.tobytes())
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    return value


def _serialize_meta_for_d1_rest(
    *,
    changes: int,
    rows: Sequence[Mapping[str, Any]],
    direction: str,
    pg_sql: str,
    returns_id: bool,
    domain: str,
    sha8: str,
) -> dict[str, Any]:
    raw_meta = _build_execute_meta(
        changes=changes,
        rows=rows,
        pg_sql=pg_sql,
        returns_id=returns_id,
        domain=domain,
        sha8=sha8,
    )
    is_write = direction == "write"
    out: dict[str, Any] = {
        "changes": int(raw_meta.get("changes", 0)) if is_write else 0,
        "rows_written": int(raw_meta.get("rows_written", 0)) if is_write else 0,
        "rows_read": 0 if is_write else len(rows),
        "changed_db": bool(raw_meta.get("changed_db", False)) if is_write else False,
        "duration": 0,
    }
    # SPEC §2: last_row_id MUST ONLY be populated from RETURNING id; omit otherwise.
    if getattr(raw_meta, "_has_last_row_id", False):
        out["last_row_id"] = dict.__getitem__(raw_meta, "last_row_id")
    return out


def _is_client_disconnected(sock: socket.socket | None) -> bool:
    """Non-blocking probe detecting whether the Node peer closed/reset the TCP socket."""
    if sock is None:
        return False
    try:
        if sock.fileno() < 0:
            return True
        readable, _, errored = select.select([sock], [], [sock], 0.0)
        if errored:
            return True
        if readable:
            peeked = sock.recv(1, socket.MSG_PEEK)
            if peeked == b"":
                return True
    except OSError:
        return True
    return False


def has_any_pg_domain(
    ctx: FlowRoutingContext | None,
    *,
    domains: Sequence[str] | None = None,
) -> bool:
    if ctx is None:
        return False
    target_domains = tuple(domains) if domains is not None else tuple(sorted(VALID_DOMAINS))
    for domain in target_domains:
        if domain in ctx.domains and ctx.get_engine(domain) == "pg":
            return True
    return False


def build_frozen_node_routing_json(
    ctx: FlowRoutingContext,
    *,
    strict: bool | None = None,
) -> str:
    """Serialize all 7 domains' frozen routing decisions for Node (zero KV re-read)."""
    domains_payload: dict[str, dict[str, str | None]] = {}
    for domain in sorted(VALID_DOMAINS):
        dec = ctx.get_decision(domain)
        domains_payload[domain] = {
            "engine": dec.engine,
            "raw_mode": dec.raw_mode,
            "updated_at": dec.updated_at,
            "release_ref": dec.release_ref,
        }
    payload = {
        "strict": _is_strict_enabled() if strict is None else bool(strict),
        "domains": domains_payload,
    }
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)


class _LoopbackThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    # Default is 5: a Node `Promise.all` burst would then fail to connect instead of queueing for a PG connection.
    request_queue_size = 512
    daemon_threads = False
    block_on_close = True


class LocalPgD1ProxyServer:
    """Embedded `127.0.0.1:0` HTTP server speaking Cloudflare D1 REST over `pg_d1_adapter`."""

    def __init__(
        self,
        *,
        routing_ctx: FlowRoutingContext,
        env: Mapping[str, str] | None = None,
        pool: PgConnectionPool | None = None,
        registry: PgSqlRegistry | None = None,
        acquire_timeout: float = DEFAULT_PROXY_ACQUIRE_TIMEOUT_SECONDS,
        statement_timeout: float = DEFAULT_PROXY_STATEMENT_TIMEOUT_SECONDS,
        drain_timeout: float = DEFAULT_PROXY_DRAIN_TIMEOUT_SECONDS,
        bind_host: str = "127.0.0.1",
        on_before_commit: Callable[[str, socket.socket | None], None] | None = None,
    ) -> None:
        if bind_host != "127.0.0.1":
            raise ValueError("node_pg_proxy_bind_host_must_be_127_0_0_1")
        self._routing_ctx = routing_ctx
        self._env = dict(os.environ if env is None else env)
        self._pool = pool
        self._registry = registry
        self._acquire_timeout = float(acquire_timeout)
        self._statement_timeout = float(statement_timeout)
        self._drain_timeout = float(drain_timeout)
        self._on_before_commit = on_before_commit

        # One-time cryptographic bearer token: kept strictly in memory, NEVER logged or written to disk.
        self._token = secrets.token_urlsafe(32)

        self._state_lock = threading.Lock()
        self._inflight_cond = threading.Condition(self._state_lock)
        self._inflight = 0
        self._draining = False
        self._closed = False

        self._server: _LoopbackThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._port: int | None = None

    @property
    def host(self) -> str:
        return "127.0.0.1"

    @property
    def port(self) -> int:
        if self._port is None:
            raise RuntimeError("node_pg_proxy_not_started")
        return self._port

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    @property
    def token(self) -> str:
        return self._token

    @property
    def inflight_count(self) -> int:
        with self._state_lock:
            return self._inflight

    def start(self) -> None:
        if self._server is not None:
            return
        proxy = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                # Never emit default HTTP access logs (protects token/SQL/path discipline).
                return

            def do_POST(self) -> None:  # noqa: N802
                proxy._handle_post(self)

            def do_GET(self) -> None:  # noqa: N802
                proxy._send_json(self, 405, {"success": False, "errors": [{"code": 10000, "message": "method_not_allowed"}]})

        server = _LoopbackThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._server = server
        self._port = int(server.server_address[1])
        # Propagate caller contextvars (including frozen FlowRoutingContext) into the server thread.
        thread = threading.Thread(
            target=contextvars.copy_context().run,
            args=(server.serve_forever,),
            kwargs={"poll_interval": 0.05},
            name=f"node-pg-proxy-{self._port}",
            daemon=True,
        )
        self._thread = thread
        thread.start()

    def shutdown_and_drain(self, *, timeout: float | None = None) -> bool:
        """Stop accepting new requests, wait for all in-flight SQL to finish, then close socket."""
        effective_timeout = self._drain_timeout if timeout is None else float(timeout)
        with self._state_lock:
            if self._closed:
                return True
            self._draining = True

        server = self._server
        thread = self._thread

        # First wait for any in-flight PG requests to complete cleanly before tearing down.
        drained = True
        with self._inflight_cond:
            if self._inflight > 0:
                drained = self._inflight_cond.wait_for(
                    lambda: self._inflight == 0,
                    timeout=max(0.0, effective_timeout),
                )

        if server is not None:
            try:
                server.shutdown()
            except Exception:
                pass
            try:
                server.server_close()
            except Exception:
                pass

        if thread is not None and thread.is_alive():
            thread.join(timeout=min(5.0, max(0.5, effective_timeout)))

        with self._state_lock:
            self._closed = True
        return drained

    def _authenticate(self, handler: BaseHTTPRequestHandler) -> bool:
        auth = handler.headers.get("Authorization") or ""
        prefix = "Bearer "
        if not auth.startswith(prefix):
            return False
        provided = auth[len(prefix):]
        return bool(provided) and hmac.compare_digest(provided, self._token)

    def _resolve_pg_domain(self, database_id: str, header_domain: str | None) -> str | None:
        from_db_id = resolve_domain_for_database_id(database_id, env=self._env)
        if from_db_id is None and database_id.startswith(_PG_FALLBACK_DB_PREFIX):
            candidate = database_id[len(_PG_FALLBACK_DB_PREFIX):].strip().lower()
            if candidate in VALID_DOMAINS:
                from_db_id = candidate

        from_header = (header_domain or "").strip().lower() or None
        if from_header is not None and from_header not in VALID_DOMAINS:
            return None
        if from_db_id is not None and from_header is not None and from_db_id != from_header:
            return None
        resolved = from_db_id or from_header
        if resolved is None or resolved not in VALID_DOMAINS:
            return None
        if resolved not in self._routing_ctx.domains:
            return None
        if self._routing_ctx.get_engine(resolved) != "pg":
            return None
        return resolved

    def _active_pool(self) -> PgConnectionPool:
        return self._pool if self._pool is not None else get_process_pg_pool()

    def _active_registry(self) -> PgSqlRegistry:
        return self._registry if self._registry is not None else get_active_pg_sql_registry()

    def _send_json(self, handler: BaseHTTPRequestHandler, status: int, payload: Mapping[str, Any]) -> None:
        raw = json.dumps(_json_safe(dict(payload)), separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        try:
            handler.send_response(status)
            handler.send_header("Content-Type", "application/json; charset=utf-8")
            handler.send_header("Content-Length", str(len(raw)))
            handler.send_header("Connection", "close")
            handler.end_headers()
            handler.wfile.write(raw)
            handler.wfile.flush()
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            # Node peer disconnected before reading the response; safe to ignore after DB cleanup.
            pass

    def _send_redacted_error(
        self,
        handler: BaseHTTPRequestHandler,
        status: int,
        *,
        code: str,
        domain: str = "",
        sha8: str = "",
        d1_code: int = 7500,
    ) -> None:
        if code == "pg_sql_missing":
            msg = f"pg_sql_missing:{sha8}"
        elif domain:
            suffix = f":{sha8}" if sha8 else ""
            msg = f"pg_proxy_error:{code}:{domain}{suffix}"
        else:
            msg = f"pg_proxy_error:{code}"
        self._send_json(
            handler,
            status,
            {
                "success": False,
                "errors": [{"code": d1_code, "message": msg}],
            },
        )

    def _read_json_body(self, handler: BaseHTTPRequestHandler) -> dict[str, Any] | None:
        raw_len = handler.headers.get("Content-Length")
        if raw_len is None:
            self._send_redacted_error(handler, 400, code="content_length_required")
            return None
        try:
            content_length = int(raw_len)
        except ValueError:
            self._send_redacted_error(handler, 400, code="content_length_invalid")
            return None
        if content_length < 0 or content_length > MAX_PROXY_REQUEST_BYTES:
            self._send_redacted_error(handler, 413, code="payload_too_large")
            return None
        try:
            raw_body = handler.rfile.read(content_length)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError, OSError):
            return None
        if len(raw_body) != content_length:
            # Peer disconnected mid-request body before SQL execution.
            return None
        try:
            parsed = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            self._send_redacted_error(handler, 400, code="invalid_json")
            return None
        if not isinstance(parsed, dict):
            self._send_redacted_error(handler, 400, code="invalid_payload_shape")
            return None
        return parsed

    def _handle_post(self, handler: BaseHTTPRequestHandler) -> None:
        with self._state_lock:
            if self._draining or self._closed:
                self._send_redacted_error(handler, 503, code="proxy_draining")
                return
            self._inflight += 1

        try:
            with flow_routing_scope(self._routing_ctx):
                if not self._authenticate(handler):
                    self._send_redacted_error(handler, 401, code="proxy_unauthorized", d1_code=10000)
                    return

                match = _D1_REST_PATH_RE.match(handler.path.split("?", 1)[0])
                if not match:
                    self._send_redacted_error(handler, 404, code="proxy_endpoint_not_found")
                    return

                _account_id, database_id, endpoint = match.groups()
                domain = self._resolve_pg_domain(database_id, handler.headers.get("X-SV-Domain"))
                if domain is None:
                    self._send_redacted_error(handler, 403, code="proxy_domain_not_pg")
                    return

                body = self._read_json_body(handler)
                if body is None:
                    return

                if endpoint == "raw":
                    self._execute_raw_request(handler, domain, body)
                elif endpoint == "pg-registered":
                    self._execute_pg_registered_request(handler, domain, body)
                else:
                    if "batch" in body:
                        self._execute_batch_request(handler, domain, body)
                    else:
                        self._execute_single_query_request(handler, domain, body)
        except PgSqlMissingError as exc:
            self._send_redacted_error(
                handler,
                400,
                code="pg_sql_missing",
                domain=exc.domain,
                sha8=exc.sha8,
            )
        except PgExecutionError as exc:
            status = self._http_status_for_pg_error(exc.code)
            d1_code = 7429 if exc.code == "pool_timeout" else 7500
            self._send_redacted_error(
                handler,
                status,
                code=exc.code,
                domain=exc.domain,
                sha8=exc.statement_id,
                d1_code=d1_code,
            )
        except Exception:
            self._send_redacted_error(handler, 500, code="proxy_internal_error")
        finally:
            with self._inflight_cond:
                self._inflight = max(0, self._inflight - 1)
                if self._inflight == 0:
                    self._inflight_cond.notify_all()

    @staticmethod
    def _http_status_for_pg_error(code: str) -> int:
        if code in {"pool_timeout", "pool_closed", "timeout", "connect_failed"}:
            return 503
        if code.startswith("pg_08") or code.startswith("pg_57P") or code == "pg_57014" or code == "pg_55P03":
            return 503
        if code in {"pg_bind_undefined_param", "pg_bind_unsupported_param", "pg_param_map_out_of_bounds", "pg_lock_required"}:
            return 400
        if code.startswith("pg_22") or code.startswith("pg_23") or code.startswith("pg_42"):
            return 400
        return 500

    def _resolve_d1_stmt(self, domain: str, d1_sql: str, params: Sequence[Any]) -> PgResolvedSql:
        sha8 = sql_sha8(d1_sql)
        validated = _validate_bind_params(params, domain, sha8)
        return self._active_registry().resolve(domain, d1_sql, validated)

    def _run_resolved_in_tx(
        self,
        *,
        domain: str,
        resolved_list: Sequence[PgResolvedSql],
        raw_mode: bool,
        sock: socket.socket | None,
    ) -> list[dict[str, Any]]:
        if not resolved_list:
            return []
        timeout_ms = max(1, int(self._statement_timeout * 1000))
        pool = self._active_pool()
        current_sha8 = resolved_list[0].sha8
        results: list[dict[str, Any]] = []

        with pool.connection(
            domain=domain,
            sha8=current_sha8,
            acquire_timeout=self._acquire_timeout,
        ) as conn:
            try:
                with _open_fidelity_raw_cursor(conn) as cur:
                    cur.execute(f"SET LOCAL statement_timeout = {timeout_ms}")
                    for resolved in resolved_list:
                        if _is_client_disconnected(sock):
                            raise PgExecutionError("client_disconnected", domain, resolved.sha8)
                        current_sha8 = resolved.sha8
                        cur.execute(resolved.pg_sql, resolved.params or None)
                        changes = max(0, int(cur.rowcount or 0))
                        if raw_mode:
                            desc = getattr(cur, "description", None)
                            if desc:
                                cols = [d.name if hasattr(d, "name") else d[0] for d in desc]
                                fetched = cur.fetchall()
                                row_arrays = [
                                    [_normalize_pg_value(val, domain, resolved.sha8) for val in row]
                                    for row in fetched
                                ]
                                dict_rows = [dict(zip(cols, r)) for r in row_arrays]
                            else:
                                cols = []
                                row_arrays = []
                                dict_rows = []
                            meta = _serialize_meta_for_d1_rest(
                                changes=changes,
                                rows=dict_rows,
                                direction=resolved.direction,
                                pg_sql=resolved.pg_sql,
                                returns_id=resolved.returns_id,
                                domain=domain,
                                sha8=resolved.sha8,
                            )
                            results.append(
                                {
                                    "success": True,
                                    "results": {"columns": cols, "rows": row_arrays},
                                    "meta": meta,
                                }
                            )
                        else:
                            rows = _fetch_normalized_rows(cur, domain, resolved.sha8)
                            meta = _serialize_meta_for_d1_rest(
                                changes=changes,
                                rows=rows,
                                direction=resolved.direction,
                                pg_sql=resolved.pg_sql,
                                returns_id=resolved.returns_id,
                                domain=domain,
                                sha8=resolved.sha8,
                            )
                            results.append(
                                {
                                    "success": True,
                                    "results": rows,
                                    "meta": meta,
                                }
                            )
                if self._on_before_commit is not None:
                    self._on_before_commit(domain, sock)
                if _is_client_disconnected(sock):
                    raise PgExecutionError("client_disconnected", domain, current_sha8)
                conn.commit()
                return results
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
                raise PgExecutionError(_classify_pg_error_code(exc), domain, current_sha8) from None

    def _execute_single_query_request(
        self,
        handler: BaseHTTPRequestHandler,
        domain: str,
        body: Mapping[str, Any],
    ) -> None:
        sql = body.get("sql")
        params = body.get("params")
        if not isinstance(sql, str) or not sql.strip():
            self._send_redacted_error(handler, 400, code="missing_sql", domain=domain)
            return
        if params is None:
            params = []
        if not isinstance(params, list):
            self._send_redacted_error(handler, 400, code="invalid_params", domain=domain)
            return
        resolved = self._resolve_d1_stmt(domain, sql, params)
        results = self._run_resolved_in_tx(
            domain=domain,
            resolved_list=[resolved],
            raw_mode=False,
            sock=handler.connection,
        )
        self._send_json(handler, 200, {"success": True, "result": results})

    def _execute_raw_request(
        self,
        handler: BaseHTTPRequestHandler,
        domain: str,
        body: Mapping[str, Any],
    ) -> None:
        sql = body.get("sql")
        params = body.get("params")
        if not isinstance(sql, str) or not sql.strip():
            self._send_redacted_error(handler, 400, code="missing_sql", domain=domain)
            return
        if params is None:
            params = []
        if not isinstance(params, list):
            self._send_redacted_error(handler, 400, code="invalid_params", domain=domain)
            return
        resolved = self._resolve_d1_stmt(domain, sql, params)
        results = self._run_resolved_in_tx(
            domain=domain,
            resolved_list=[resolved],
            raw_mode=True,
            sock=handler.connection,
        )
        self._send_json(handler, 200, {"success": True, "result": results})

    def _execute_batch_request(
        self,
        handler: BaseHTTPRequestHandler,
        domain: str,
        body: Mapping[str, Any],
    ) -> None:
        raw_batch = body.get("batch")
        if not isinstance(raw_batch, list):
            self._send_redacted_error(handler, 400, code="invalid_batch", domain=domain)
            return
        if not raw_batch:
            self._send_json(handler, 200, {"success": True, "result": []})
            return

        # Pre-validate & resolve ALL statements before borrowing a PG connection.
        resolved_list: list[PgResolvedSql] = []
        for item in raw_batch:
            if not isinstance(item, Mapping):
                self._send_redacted_error(handler, 400, code="invalid_batch_item", domain=domain)
                return
            sql = item.get("sql")
            params = item.get("params")
            if not isinstance(sql, str) or not sql.strip():
                self._send_redacted_error(handler, 400, code="missing_sql", domain=domain)
                return
            if params is None:
                params = []
            if not isinstance(params, list):
                self._send_redacted_error(handler, 400, code="invalid_params", domain=domain)
                return
            resolved_list.append(self._resolve_d1_stmt(domain, sql, params))

        results = self._run_resolved_in_tx(
            domain=domain,
            resolved_list=resolved_list,
            raw_mode=False,
            sock=handler.connection,
        )
        self._send_json(handler, 200, {"success": True, "result": results})

    def _execute_pg_registered_request(
        self,
        handler: BaseHTTPRequestHandler,
        domain: str,
        body: Mapping[str, Any],
    ) -> None:
        sql = body.get("sql")
        params = body.get("params")
        if not isinstance(sql, str) or not sql.strip():
            self._send_redacted_error(handler, 400, code="missing_sql", domain=domain)
            return
        if params is None:
            params = []
        if not isinstance(params, list):
            self._send_redacted_error(handler, 400, code="invalid_params", domain=domain)
            return
        sha8 = sql_sha8(sql)
        validated = _validate_bind_params(params, domain, sha8)
        resolved = self._active_registry().resolve_registered_pg(domain, sql, validated)
        results = self._run_resolved_in_tx(
            domain=domain,
            resolved_list=[resolved],
            raw_mode=False,
            sock=handler.connection,
        )
        self._send_json(handler, 200, {"success": True, "result": results})


@dataclass(frozen=True)
class NodePgProxySession:
    """Active or inactive proxy session attached to a Node child job run."""

    proxy_active: bool
    learning_is_pg: bool
    url: str | None = None
    routing_json: str | None = None
    _token: str | None = None
    _server: LocalPgD1ProxyServer | None = None

    def prepare_child_env(self, base_child_env: Mapping[str, str]) -> dict[str, str]:
        """Return child env:
        - All-D1 (`proxy_active=False`): returns a shallow copy IDENTICAL to `base_child_env`
          (zero new env vars, zero changes).
        - PG active (`proxy_active=True`): strips ALL `PG_*` keys, injects proxy URL/token
          and frozen 7-domain routing JSON, and strips `PG_MIRROR_SPOOL` if `learning_is_pg`.
        """
        if not self.proxy_active:
            return dict(base_child_env)
        saved_spool = None if self.learning_is_pg else base_child_env.get("PG_MIRROR_SPOOL")
        child_env = strip_pg_env(base_child_env)
        if saved_spool is not None:
            child_env["PG_MIRROR_SPOOL"] = saved_spool
        assert self.url is not None and self._token is not None and self.routing_json is not None
        child_env[PROXY_URL_ENV] = self.url
        child_env[PROXY_TOKEN_ENV] = self._token
        child_env[ROUTING_JSON_ENV] = self.routing_json
        return child_env


@contextlib.contextmanager
def node_pg_proxy_session(
    base_env: Mapping[str, str] | None = None,
    *,
    routing_ctx: FlowRoutingContext | None = None,
    domains: Sequence[str] | None = None,
    pool: PgConnectionPool | None = None,
    registry: PgSqlRegistry | None = None,
    acquire_timeout: float = DEFAULT_PROXY_ACQUIRE_TIMEOUT_SECONDS,
    statement_timeout: float = DEFAULT_PROXY_STATEMENT_TIMEOUT_SECONDS,
    drain_timeout: float = DEFAULT_PROXY_DRAIN_TIMEOUT_SECONDS,
) -> Iterator[NodePgProxySession]:
    """Context manager implementing SPEC §2.5 #1 (all-D1 fast path) & #2-#8 (loopback proxy)."""
    ctx = routing_ctx if routing_ctx is not None else current_flow_routing()
    if not has_any_pg_domain(ctx, domains=domains):
        yield NodePgProxySession(proxy_active=False, learning_is_pg=False)
        return

    assert ctx is not None
    learning_is_pg = "learning" in ctx.domains and ctx.get_engine("learning") == "pg"
    # Before the listener starts: an incomplete routing context must not leave a server behind.
    routing_json = build_frozen_node_routing_json(ctx)
    server = LocalPgD1ProxyServer(
        routing_ctx=ctx,
        env=base_env,
        pool=pool,
        registry=registry,
        acquire_timeout=acquire_timeout,
        statement_timeout=statement_timeout,
        drain_timeout=drain_timeout,
    )
    server.start()
    pg_domains = sorted(d for d in VALID_DOMAINS if d in ctx.domains and ctx.get_engine(d) == "pg")
    logger.info(
        "[NodePgProxy] started bind=127.0.0.1 port=%d pg_domains=%s learning_is_pg=%s max_pool=%d",
        server.port,
        ",".join(pg_domains),
        learning_is_pg,
        MAX_POOL_CONNECTIONS,
    )
    session = NodePgProxySession(
        proxy_active=True,
        learning_is_pg=learning_is_pg,
        url=server.url,
        routing_json=routing_json,
        _token=server.token,
        _server=server,
    )
    try:
        yield session
    finally:
        drained = server.shutdown_and_drain(timeout=drain_timeout)
        logger.info(
            "[NodePgProxy] stopped port=%d drained=%s",
            server.port,
            drained,
        )
