"""Dedicated private Cloud Run app for StockVision broker execution.

Do not mount this route in the general ml-controller service. Runtime keeps
max=1, continuous CPU and a private invoker; min=1 is mandatory before broker
read or live-submit is enabled, while a fully disabled gateway remains min=0.
"""

from __future__ import annotations

import contextlib
import hmac
import logging
import os
from contextlib import asynccontextmanager
from typing import Any, Callable, Iterator

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from services.broker_execution_contract import format_safe_exception_summary
from services.broker_execution_repository import D1BrokerExecutionRepository
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway
from services.finlab_live_submit_service import run_finlab_live_submit
from services.finlab_execution_shadow_service import run_finlab_execution_shadow
from services.pg_d1_adapter import (
    close_process_pg_pool_if_initialized,
    parse_db_routing_strict_raw,
    register_default_pg_connect_fn,
)
from services.pg_native_routing import (
    DomainRoutingConfigError,
    FlowRoutingContext,
    current_flow_routing,
    flow_routing_scope,
    parse_domain_routing_raw,
    routing_kv_key,
)


logger = logging.getLogger(__name__)

SERVICE_ROLE = os.environ.get("EXECUTION_GATEWAY_SERVICE_ROLE", "")
SERVICE_TOKEN = os.environ.get("EXECUTION_GATEWAY_SERVICE_TOKEN", "")
ENVIRONMENT = os.environ.get("ENVIRONMENT", "development")

GATEWAY_DEFAULT_PG_ROLE = "sv_gateway"
GATEWAY_DEFAULT_APPLICATION_NAME = "sv_execution_gateway"


def _gateway_pg_connect() -> Any:
    """Lazy PG connection factory matching Controller + PR #1024 session hardening.

    CRITICAL (Card #1057 #5): `pg_mirror` and `psycopg` are imported ONLY when a query
    actually routes to PG — never at module import time and never when routing is D1.
    """
    from pg_mirror import connect as _pg_connect

    merged_env = dict(os.environ)
    if "PG_SET_ROLE" not in merged_env:
        merged_env["PG_SET_ROLE"] = GATEWAY_DEFAULT_PG_ROLE
    if not (merged_env.get("PG_APPLICATION_NAME") or "").strip():
        merged_env["PG_APPLICATION_NAME"] = GATEWAY_DEFAULT_APPLICATION_NAME
    return _pg_connect.connect(env=merged_env, purpose="runtime")


_GATEWAY_PG_CONNECT_REGISTERED = False


def _ensure_gateway_pg_connect_registered() -> None:
    """Lazily register `_gateway_pg_connect` on service startup or PG routing (CR r1 #5).

    Keeping this out of module import prevents side effects on unrelated tests that
    verify fail-closed behavior when no PG connect factory is configured.
    """
    global _GATEWAY_PG_CONNECT_REGISTERED
    if not _GATEWAY_PG_CONNECT_REGISTERED:
        register_default_pg_connect_fn(_gateway_pg_connect)
        _GATEWAY_PG_CONNECT_REGISTERED = True


def _reset_gateway_pg_connect_registration() -> None:
    global _GATEWAY_PG_CONNECT_REGISTERED
    _GATEWAY_PG_CONNECT_REGISTERED = False
    register_default_pg_connect_fn(None)


def _kv_env_configured() -> bool:
    return bool(
        (os.environ.get("CF_API_TOKEN") or "").strip()
        and (os.environ.get("CF_ACCOUNT_ID") or "").strip()
        and (os.environ.get("CF_KV_NAMESPACE_ID") or "").strip()
    )


def _default_gateway_kv_reader(key: str) -> str | None:
    from services import kv_client

    return kv_client.get(key, timeout=5.0, strict=True)


def freeze_execution_gateway_routing(
    *,
    entry_name: str = "execution_gateway",
    kv_reader: Callable[[str], str | None] | None = None,
) -> FlowRoutingContext:
    """Freeze `execution` domain routing ONCE per request/background cycle (CR r1 #2).

    Fail-closed ALWAYS: missing KV config, unreadable KV, missing key, malformed JSON,
    or invalid mode MUST raise `DomainRoutingConfigError` (HTTP 503 on routes; NEVER
    falls back to D1). Reads ONLY `db:routing:v1:execution` (1 KV read, matching main).
    """
    reader = kv_reader
    if reader is None and _kv_env_configured():
        reader = _default_gateway_kv_reader

    if reader is None:
        raise DomainRoutingConfigError("routing_kv_reader_missing", "execution")

    try:
        raw = reader(routing_kv_key("execution"))
    except DomainRoutingConfigError:
        raise
    except Exception:
        raise DomainRoutingConfigError("routing_config_unreadable", "execution") from None

    if raw is None or not isinstance(raw, str) or not raw.strip():
        raise DomainRoutingConfigError("routing_config_missing", "execution")

    decision = parse_domain_routing_raw("execution", raw)
    return FlowRoutingContext({"execution": decision}, flow_id=entry_name)


def _gateway_pg_routing_health(
    *,
    kv_reader: Callable[[str], str | None] | None = None,
) -> dict[str, Any]:
    """Read-only `pg_routing` status for `/health` (SA #1: strict + current routing)."""
    env_strict = parse_db_routing_strict_raw(os.environ.get("DB_ROUTING_STRICT"))
    try:
        ctx = freeze_execution_gateway_routing(entry_name="http:/health", kv_reader=kv_reader)
        decision = ctx.domains["execution"]
        return {
            "strict": True,
            "env_strict": env_strict,
            "domain": "execution",
            "mode": decision.raw_mode,
            "engine": decision.engine,
            "status": "ok",
        }
    except DomainRoutingConfigError as exc:
        return {
            "strict": True,
            "env_strict": env_strict,
            "domain": "execution",
            "mode": "unavailable",
            "engine": "unavailable",
            "status": "unavailable",
            "error_code": exc.code,
        }


@contextlib.contextmanager
def execution_gateway_routing_scope(
    entry_name: str,
    *,
    kv_reader: Callable[[str], str | None] | None = None,
) -> Iterator[FlowRoutingContext]:
    """Reuse an active frozen `execution` routing scope or freeze a fresh one fail-closed."""
    ctx = current_flow_routing()
    if ctx is not None and "execution" in ctx.domains:
        if ctx.get_engine("execution") == "pg":
            _ensure_gateway_pg_connect_registered()
        yield ctx
        return
    frozen = freeze_execution_gateway_routing(entry_name=entry_name, kv_reader=kv_reader)
    if frozen.get_engine("execution") == "pg":
        _ensure_gateway_pg_connect_registered()
    with flow_routing_scope(frozen):
        yield frozen


repository = D1BrokerExecutionRepository()
gateway = PersistentFinlabExecutionGateway(
    repository,
    env=os.environ,
    routing_freezer=lambda: freeze_execution_gateway_routing(entry_name="execution_gateway:bg"),
)


class ExecuteRequest(BaseModel):
    packet: dict[str, Any] = Field(default_factory=dict)
    allow_live_submit: bool = False


class ShadowRequest(BaseModel):
    packet: dict[str, Any] = Field(default_factory=dict)


def _verify_service_token(authorization: str | None) -> None:
    if SERVICE_ROLE != "dedicated_execution_gateway":
        raise HTTPException(503, "dedicated execution gateway role not configured")
    if not SERVICE_TOKEN:
        if ENVIRONMENT == "production":
            raise HTTPException(500, "execution gateway service token not configured")
        raise HTTPException(503, "execution gateway disabled")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "unauthorized")
    if not hmac.compare_digest(authorization[7:], SERVICE_TOKEN):
        raise HTTPException(401, "invalid execution gateway token")


@asynccontextmanager
async def lifespan(app: FastAPI):
    _ensure_gateway_pg_connect_registered()
    try:
        yield
    finally:
        gateway.close()
        close_process_pg_pool_if_initialized()
        _reset_gateway_pg_connect_registration()


app = FastAPI(title="StockVision Execution Gateway", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, Any]:
    state = gateway.health()
    return {
        "status": "ready" if state.get("healthy") else "disabled_or_not_started",
        "service_role_ready": SERVICE_ROLE == "dedicated_execution_gateway",
        "live_submit_enabled": str(os.environ.get("FINLAB_LIVE_SUBMIT_ENABLED") or "").lower() in {"1", "true", "yes", "enabled"},
        "execution_shadow_enabled": str(os.environ.get("LIVE_EXECUTION_SHADOW_ENABLED") or "").lower() in {"1", "true", "yes", "enabled"},
        "shadow_broker_read_enabled": str(os.environ.get("LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED") or "").lower() in {"1", "true", "yes", "enabled"},
        # Baked in at build time (Dockerfile.execution-gateway); '' for an image built without a commit.
        # deploy-controller.yml (tools/deploy_gateway.py) reads it back after every gateway deploy.
        "provenance": {"sourceSha": os.environ.get("STOCKVISION_SOURCE_SHA", "")},
        "pg_routing": _gateway_pg_routing_health(),
        "unhealthy_since": state.get("unhealthy_since"),
        "unhealthy_reason": state.get("unhealthy_reason"),
        "failed_persistence_events_pending": state.get("failed_persistence_events_pending", 0),
        "failed_persistence_events_dropped": state.get("failed_persistence_events_dropped", 0),
        "gateway": state,
    }


@app.post("/v1/execute")
def execute(
    req: ExecuteRequest,
    authorization: str | None = Header(default=None),
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict[str, Any]:
    _verify_service_token(authorization)
    try:
        with execution_gateway_routing_scope("http:/v1/execute"):
            return run_finlab_live_submit(
                packet=req.packet or None,
                signature=x_execution_signature,
                allow_live_submit=req.allow_live_submit,
                repository=repository,
                gateway=gateway,
            )
    except DomainRoutingConfigError as exc:
        logger.error(
            "[ExecutionGateway] routing_failed route=/v1/execute %s",
            format_safe_exception_summary(exc),
        )
        raise HTTPException(503, "execution_domain_routing_unavailable") from None


@app.post("/v1/shadow/validate")
def validate_shadow(
    req: ShadowRequest,
    authorization: str | None = Header(default=None),
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict[str, Any]:
    _verify_service_token(authorization)
    try:
        with execution_gateway_routing_scope("http:/v1/shadow/validate"):
            return run_finlab_execution_shadow(
                packet=req.packet or None,
                signature=x_execution_signature,
                repository=repository,
                gateway=gateway,
            )
    except DomainRoutingConfigError as exc:
        logger.error(
            "[ExecutionGateway] routing_failed route=/v1/shadow/validate %s",
            format_safe_exception_summary(exc),
        )
        raise HTTPException(503, "execution_domain_routing_unavailable") from None


@app.get("/v1/intents/{idempotency_key}")
def intent_status(idempotency_key: str, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _verify_service_token(authorization)
    try:
        with execution_gateway_routing_scope("http:/v1/intents"):
            lifecycle = repository.intent_lifecycle(idempotency_key)
    except DomainRoutingConfigError as exc:
        logger.error(
            "[ExecutionGateway] routing_failed route=/v1/intents %s",
            format_safe_exception_summary(exc),
        )
        raise HTTPException(503, "execution_domain_routing_unavailable") from None
    if lifecycle is None:
        raise HTTPException(404, "execution intent not found")
    return {"status": "ok", **lifecycle}
