"""Dedicated private Cloud Run app for StockVision broker execution.

Do not mount this route in the general ml-controller service. Runtime keeps
max=1, continuous CPU and a private invoker; min=1 is mandatory before broker
read or live-submit is enabled, while a fully disabled gateway remains min=0.
"""

from __future__ import annotations

import hmac
import logging
import os
from contextlib import asynccontextmanager
from typing import Any, Mapping

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from services.broker_execution_repository import D1BrokerExecutionRepository
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway
from services.finlab_live_submit_service import _blocked, run_finlab_live_submit
from services.finlab_execution_shadow_service import run_finlab_execution_shadow
from services.live_trial import inspect_trial_authorization_status, is_trial_enabled
from services.pg_native_routing import (
    current_flow_routing,
    flow_routing_scope,
    freeze_flow_routing,
)


SERVICE_ROLE = os.environ.get("EXECUTION_GATEWAY_SERVICE_ROLE", "")
SERVICE_TOKEN = os.environ.get("EXECUTION_GATEWAY_SERVICE_TOKEN", "")
ENVIRONMENT = os.environ.get("ENVIRONMENT", "development")

repository = D1BrokerExecutionRepository()
gateway = PersistentFinlabExecutionGateway(repository, env=os.environ)


class ExecuteRequest(BaseModel):
    packet: dict[str, Any] = Field(default_factory=dict)
    allow_live_submit: bool = False


class ShadowRequest(BaseModel):
    packet: dict[str, Any] = Field(default_factory=dict)


class AccountObservationRequest(BaseModel):
    request_id: str = Field(min_length=1, max_length=128)
    persist: bool = True


class BrokerTruthRequest(BaseModel):
    symbol: str = Field(min_length=4, max_length=6)


class MarksRequest(BaseModel):
    symbols: list[str] = Field(min_length=1, max_length=50)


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


logger = logging.getLogger(__name__)


def _env_truthy(env: Mapping[str, str], key: str) -> bool:
    return str(env.get(key) or "").strip().lower() in {"1", "true", "yes", "enabled", "on"}


def _should_autostart_gateway(env: Mapping[str, str]) -> bool:
    """CR r4 F3: start broker login and background reconciliation automatically on gateway
    startup (without waiting for the first HTTP request) whenever persistent singleton runtime
    is confirmed and broker read or live submit is enabled."""
    if str(env.get("EXECUTION_GATEWAY_AUTOSTART") or "1").strip().lower() in {"0", "false", "no", "off", "disabled"}:
        return False
    if str(env.get("LIVE_EXECUTION_GATEWAY_MODE") or "") != "persistent_singleton":
        return False
    if not (_env_truthy(env, "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED") and _env_truthy(env, "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED")):
        return False
    return _env_truthy(env, "FINLAB_LIVE_SUBMIT_ENABLED") or _env_truthy(env, "LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED")


@asynccontextmanager
async def lifespan(app: FastAPI):
    if _should_autostart_gateway(os.environ):
        try:
            gateway.ensure_started()
        except Exception:
            logger.exception("[ExecutionGateway] automatic startup login/reconcile failed")
    yield
    gateway.close()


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
        "gateway": state,
    }


@app.post("/v1/execute")
def execute(
    req: ExecuteRequest,
    authorization: str | None = Header(default=None),
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict[str, Any]:
    _verify_service_token(authorization)
    ctx = current_flow_routing()
    if ctx is not None and "execution" in ctx.domains:
        return run_finlab_live_submit(
            packet=req.packet or None,
            signature=x_execution_signature,
            allow_live_submit=req.allow_live_submit,
            repository=repository,
            gateway=gateway,
        )
    try:
        frozen = freeze_flow_routing(["execution"])
    except Exception:
        # 這次沒有碰券商，擋下並告警。但帳本也讀不到，不能確認這張單以前送過沒有，
        # 所以不可標 blocked_before_reservation，否則上游會當成從沒送過而重送。
        intent = req.packet.get("intent") if isinstance(req.packet.get("intent"), dict) else {}
        reason = "live_submission_control_routing_unavailable"
        gateway._notify_unreadable_block(
            reason,
            side=str(intent.get("side") or "").lower() or None,
            trading_date=str(req.packet.get("trade_date") or intent.get("tradeDate") or "") or None,
        )
        return _blocked(req.packet or None, reason, before_reservation=False)
    with flow_routing_scope(frozen):
        return run_finlab_live_submit(
            packet=req.packet or None,
            signature=x_execution_signature,
            allow_live_submit=req.allow_live_submit,
            repository=repository,
            gateway=gateway,
        )


@app.post("/v1/shadow/validate")
def validate_shadow(
    req: ShadowRequest,
    authorization: str | None = Header(default=None),
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict[str, Any]:
    _verify_service_token(authorization)
    ctx = current_flow_routing()
    if ctx is not None and "execution" in ctx.domains:
        return run_finlab_execution_shadow(
            packet=req.packet or None,
            signature=x_execution_signature,
            repository=repository,
            gateway=gateway,
        )
    with flow_routing_scope(freeze_flow_routing(["execution"])):
        return run_finlab_execution_shadow(
            packet=req.packet or None,
            signature=x_execution_signature,
            repository=repository,
            gateway=gateway,
        )


@app.get("/v1/control/submission-state")
def submission_state(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    """R19 deploy check: the gateway's own read of the R17 chain. Never logs in to the broker."""
    _verify_service_token(authorization)
    ctx = current_flow_routing()
    if ctx is not None and "execution" in ctx.domains:
        state = gateway.submission_control.state()  # never raises; unreadable reads paused
    else:
        try:
            frozen = freeze_flow_routing(["execution"])
        except Exception:
            state = gateway.submission_control.state()  # fail-closed -> PAUSED
        else:
            with flow_routing_scope(frozen):
                state = gateway.submission_control.state()
    flag = lambda name: str(os.environ.get(name) or "").lower() in {"1", "true", "yes", "enabled"}  # noqa: E731
    receipt = state.get("receipt") if isinstance(state.get("receipt"), dict) else None
    now_fn = getattr(gateway.submission_control, "_now", None)
    current_now = now_fn() if callable(now_fn) else None
    trial_status = inspect_trial_authorization_status(os.environ, service="gateway", now=current_now)
    return {
        # Only the chain position and safe trial validation status; approval values/secrets stay out.
        "status": state.get("status"), "reason": state.get("reason"),
        "durable_pause": state.get("durable_pause"), "policy": state.get("policy"),
        "last_pause_at": state.get("last_pause_at"),
        "receipt": None if receipt is None else {key: receipt.get(key) for key in ("sequence", "action", "sha256")},
        "finlab_live_submit_enabled": flag("FINLAB_LIVE_SUBMIT_ENABLED"),
        "live_trial_enabled": is_trial_enabled(os.environ),
        "trial_authorization_present": bool(str(os.environ.get("LIVE_TRIAL_AUTHORIZATION_JSON") or "").strip()),
        "trial_authorization": {
            "trial_enabled": bool(trial_status.get("trial_enabled")),
            "valid": bool(trial_status.get("valid")),
            "reason": trial_status.get("reason"),
            "release_sha_match": bool(trial_status.get("release_sha_match")),
            "confirmation_code": trial_status.get("confirmation_code"),
        },
        "approval_values_present": {
            name: bool(str(os.environ.get(name) or "").strip())
            for name in ("LIVE_TRADING_APPROVAL_SCOPE", "LIVE_TRADING_APPROVAL_EXPIRES_AT", "LIVE_GATE_RECEIPT_SHA256")
        },
    }


INTENT_STATUS_FIELDS = ("intent_id", "idempotency_key", "trade_date", "symbol", "side", "status",
                        "requested_shares", "limit_price", "blocked_reason", "created_at", "updated_at")


@app.get("/v1/intents/{idempotency_key}")
def intent_status(idempotency_key: str, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _verify_service_token(authorization)
    ctx = current_flow_routing()
    if ctx is not None and "execution" in ctx.domains:
        lifecycle = repository.intent_lifecycle(idempotency_key)
    else:
        with flow_routing_scope(freeze_flow_routing(["execution"])):
            lifecycle = repository.intent_lifecycle(idempotency_key)
    if lifecycle is None:
        raise HTTPException(404, "execution intent not found")
    intent = lifecycle.get("intent") if isinstance(lifecycle.get("intent"), dict) else {}
    # Lifecycle only: the approval scope and the stored packet (with its approval) stay out.
    return {"status": "ok", "intent": {key: intent.get(key) for key in INTENT_STATUS_FIELDS},
            "legs": lifecycle.get("legs"), "execution_outcome": lifecycle.get("execution_outcome")}


@app.post("/v1/account/observations")
def capture_account_observation(req: AccountObservationRequest,
                                authorization: str | None = Header(default=None)) -> dict[str, Any]:
    _verify_service_token(authorization)
    try:
        if not req.persist:
            return gateway.capture_account_observation(request_id=req.request_id, persist=False)
        ctx = current_flow_routing()
        if ctx is not None and "execution" in ctx.domains:
            return gateway.capture_account_observation(request_id=req.request_id)
        with flow_routing_scope(freeze_flow_routing(["execution"])):
            return gateway.capture_account_observation(request_id=req.request_id)
    except ValueError as exc:
        raise HTTPException(422, "live account source rejected") from exc
    except Exception as exc:
        raise HTTPException(503, "live account observation unavailable") from exc


@app.post("/v1/broker-truth")
def read_broker_truth(req: BrokerTruthRequest, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    """Read-only contract band, exchange, cash and position for one Live packet (never places an order)."""
    _verify_service_token(authorization)
    try:
        return gateway.broker_truth(symbol=req.symbol)
    except ValueError as exc:
        raise HTTPException(422, "broker truth rejected") from exc
    except Exception as exc:
        raise HTTPException(503, "broker truth unavailable") from exc


@app.post("/v1/marks")
def read_marks(req: MarksRequest, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    """Read-only exchange snapshots for valuing Live holdings (never places an order)."""
    _verify_service_token(authorization)
    try:
        return gateway.marks(symbols=req.symbols)
    except ValueError as exc:
        raise HTTPException(422, "marks rejected") from exc
    except Exception as exc:
        raise HTTPException(503, "marks unavailable") from exc
