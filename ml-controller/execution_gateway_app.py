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
from datetime import datetime
from typing import Any, Callable, Mapping

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from services.broker_execution_repository import D1BrokerExecutionRepository
from services.finlab_execution_gateway import PersistentFinlabExecutionGateway
from services.finlab_live_submit_service import run_finlab_live_submit
from services.finlab_execution_shadow_service import run_finlab_execution_shadow
from services.live_config import load_live_config
from services.live_gateway_backfill_adapter import (
    build_gateway_alert_sender,
    build_shioaji_fill_history_query,
    build_shioaji_holdings_query,
    build_shioaji_intraday_trades_query,
    sanitize_sensitive_text,
)
from services.live_trial import inspect_trial_authorization_status, is_trial_enabled


SERVICE_ROLE = os.environ.get("EXECUTION_GATEWAY_SERVICE_ROLE", "")
SERVICE_TOKEN = os.environ.get("EXECUTION_GATEWAY_SERVICE_TOKEN", "")
ENVIRONMENT = os.environ.get("ENVIRONMENT", "development")

logger = logging.getLogger(__name__)
_UNSET: Any = object()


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


def build_execution_gateway(
    repository: Any,
    *,
    env: Mapping[str, str] | None = None,
    account_factory: Callable[[], Any] | None = None,
    submission_control: Any | None = None,
    now: Callable[[], datetime] | None = None,
    clock: Callable[[], datetime] | None = None,
    fill_history_query: Any = _UNSET,
    intraday_trades_query: Any = _UNSET,
    holdings_query: Any = _UNSET,
    alert_callback: Any = _UNSET,
    live_config_loader: Any = _UNSET,
    discord_sender: Callable[[dict[str, Any]], Any] | None = None,
    ops_log_writer: Callable[[str, str, str, Mapping[str, Any]], Any] | None = None,
) -> PersistentFinlabExecutionGateway:
    """Card #987 Req 1: Build `PersistentFinlabExecutionGateway` with ALL 4 required hooks
    wired by default (broker fill-history query, intraday trades query, holdings query,
    sanitized alert sender) plus `trading:live_config` toggle loader.

    Passing explicit `None` for any hook intentionally leaves that hook unwired so startup
    fail-closed checks can be verified independently.
    """
    values = env if env is not None else os.environ
    gateway_ref: dict[str, PersistentFinlabExecutionGateway | None] = {"gw": None}

    resolved_fill_query = (
        build_shioaji_fill_history_query(lambda: getattr(gateway_ref["gw"], "_account", None), env=values)
        if fill_history_query is _UNSET
        else fill_history_query
    )
    resolved_intraday_query = (
        build_shioaji_intraday_trades_query()
        if intraday_trades_query is _UNSET
        else intraday_trades_query
    )
    resolved_holdings_query = (
        build_shioaji_holdings_query()
        if holdings_query is _UNSET
        else holdings_query
    )
    resolved_alert_cb = (
        build_gateway_alert_sender(
            env=values,
            discord_sender=discord_sender,
            ops_log_writer=ops_log_writer,
            now=now or clock,
        )
        if alert_callback is _UNSET
        else alert_callback
    )
    resolved_live_config_loader = (
        load_live_config
        if live_config_loader is _UNSET
        else live_config_loader
    )

    gw = PersistentFinlabExecutionGateway(
        repository,
        env=values,
        account_factory=account_factory,
        submission_control=submission_control,
        now=now,
        clock=clock,
        fill_history_query=resolved_fill_query,
        intraday_trades_query=resolved_intraday_query,
        holdings_query=resolved_holdings_query,
        alert_callback=resolved_alert_cb,
        live_config_loader=resolved_live_config_loader,
    )
    gateway_ref["gw"] = gw
    return gw


def _verify_service_token_with_values(
    authorization: str | None,
    *,
    service_role: str,
    service_token: str,
    environment: str,
) -> None:
    if service_role != "dedicated_execution_gateway":
        raise HTTPException(503, "dedicated execution gateway role not configured")
    if not service_token:
        if environment == "production":
            raise HTTPException(500, "execution gateway service token not configured")
        raise HTTPException(503, "execution gateway disabled")
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "unauthorized")
    if not hmac.compare_digest(authorization[7:], service_token):
        raise HTTPException(401, "invalid execution gateway token")


def _auto_backfill_health_view(state: Mapping[str, Any]) -> dict[str, Any]:
    startup_error = state.get("auto_backfill_startup_error")
    missing_hooks = list(state.get("auto_backfill_missing_hooks") or [])
    buy_halted = bool(state.get("buy_halted"))
    return {
        "enabled": state.get("auto_backfill_enabled"),
        "ready": startup_error is None and not missing_hooks,
        "error": startup_error,
        "missing_hooks": missing_hooks,
        "buy_halted": buy_halted,
        "buy_halt_reason": state.get("buy_halt_reason"),
        "sells_allowed": True,
    }


def create_execution_gateway_app(
    *,
    repository: Any | None = None,
    gateway: PersistentFinlabExecutionGateway | None = None,
    env: Mapping[str, str] | None = None,
    account_factory: Callable[[], Any] | None = None,
    submission_control: Any | None = None,
    now: Callable[[], datetime] | None = None,
    clock: Callable[[], datetime] | None = None,
    fill_history_query: Any = _UNSET,
    intraday_trades_query: Any = _UNSET,
    holdings_query: Any = _UNSET,
    alert_callback: Any = _UNSET,
    live_config_loader: Any = _UNSET,
    discord_sender: Callable[[dict[str, Any]], Any] | None = None,
    ops_log_writer: Callable[[str, str, str, Mapping[str, Any]], Any] | None = None,
) -> FastAPI:
    """Create a real `FastAPI` execution gateway app with all 4 auto-backfill hooks wired."""
    values = env if env is not None else os.environ
    repo = repository if repository is not None else D1BrokerExecutionRepository()
    gw = (
        gateway
        if gateway is not None
        else build_execution_gateway(
            repo,
            env=values,
            account_factory=account_factory,
            submission_control=submission_control,
            now=now,
            clock=clock,
            fill_history_query=fill_history_query,
            intraday_trades_query=intraday_trades_query,
            holdings_query=holdings_query,
            alert_callback=alert_callback,
            live_config_loader=live_config_loader,
            discord_sender=discord_sender,
            ops_log_writer=ops_log_writer,
        )
    )

    def _check_auth(authorization: str | None) -> None:
        _verify_service_token_with_values(
            authorization,
            service_role=str(values.get("EXECUTION_GATEWAY_SERVICE_ROLE", "")),
            service_token=str(values.get("EXECUTION_GATEWAY_SERVICE_TOKEN", "")),
            environment=str(values.get("ENVIRONMENT", "development")),
        )

    @asynccontextmanager
    async def app_lifespan(_app: FastAPI):
        if _should_autostart_gateway(values):
            try:
                gw.ensure_started()
            except Exception as exc:
                logger.error(
                    "[ExecutionGateway] automatic startup login/reconcile failed: %s",
                    sanitize_sensitive_text(f"{type(exc).__name__}:{exc}", env=values),
                )
        yield
        gw.close()

    fast_app = FastAPI(title="StockVision Execution Gateway", version="1.0.0", lifespan=app_lifespan)
    fast_app.state.repository = repo
    fast_app.state.gateway = gw
    fast_app.state.env = values

    @fast_app.get("/health")
    def app_health() -> dict[str, Any]:
        state = gw.health()
        return {
            "status": "ready" if state.get("healthy") else "disabled_or_not_started",
            "service_role_ready": str(values.get("EXECUTION_GATEWAY_SERVICE_ROLE", "")) == "dedicated_execution_gateway",
            "live_submit_enabled": str(values.get("FINLAB_LIVE_SUBMIT_ENABLED") or "").lower() in {"1", "true", "yes", "enabled"},
            "execution_shadow_enabled": str(values.get("LIVE_EXECUTION_SHADOW_ENABLED") or "").lower() in {"1", "true", "yes", "enabled"},
            "shadow_broker_read_enabled": str(values.get("LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED") or "").lower() in {"1", "true", "yes", "enabled"},
            "provenance": {"sourceSha": values.get("STOCKVISION_SOURCE_SHA", "")},
            "auto_backfill": _auto_backfill_health_view(state),
            "gateway": state,
        }

    @fast_app.post("/v1/execute")
    def app_execute(
        req: ExecuteRequest,
        authorization: str | None = Header(default=None),
        x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
    ) -> dict[str, Any]:
        _check_auth(authorization)
        return run_finlab_live_submit(
            packet=req.packet or None,
            signature=x_execution_signature,
            allow_live_submit=req.allow_live_submit,
            env=values,
            repository=repo,
            gateway=gw,
            live_config_loader=gw._live_config_loader,
            now=now or clock,
        )

    @fast_app.post("/v1/shadow/validate")
    def app_validate_shadow(
        req: ShadowRequest,
        authorization: str | None = Header(default=None),
        x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
    ) -> dict[str, Any]:
        _check_auth(authorization)
        return run_finlab_execution_shadow(
            packet=req.packet or None,
            signature=x_execution_signature,
            env=values,
            repository=repo,
            gateway=gw,
            live_config_loader=gw._live_config_loader,
        )

    @fast_app.get("/v1/control/submission-state")
    def app_submission_state(authorization: str | None = Header(default=None)) -> dict[str, Any]:
        _check_auth(authorization)
        state = gw.submission_control.state()
        flag = lambda name: str(values.get(name) or "").lower() in {"1", "true", "yes", "enabled"}  # noqa: E731
        receipt = state.get("receipt") if isinstance(state.get("receipt"), dict) else None
        now_fn = getattr(gw.submission_control, "_now", None)
        current_now = now_fn() if callable(now_fn) else None
        trial_status = inspect_trial_authorization_status(values, service="gateway", now=current_now)
        return {
            "status": state.get("status"), "reason": state.get("reason"),
            "durable_pause": state.get("durable_pause"), "policy": state.get("policy"),
            "last_pause_at": state.get("last_pause_at"),
            "receipt": None if receipt is None else {key: receipt.get(key) for key in ("sequence", "action", "sha256")},
            "finlab_live_submit_enabled": flag("FINLAB_LIVE_SUBMIT_ENABLED"),
            "live_trial_enabled": is_trial_enabled(values),
            "trial_authorization_present": bool(str(values.get("LIVE_TRIAL_AUTHORIZATION_JSON") or "").strip()),
            "trial_authorization": {
                "trial_enabled": bool(trial_status.get("trial_enabled")),
                "valid": bool(trial_status.get("valid")),
                "reason": trial_status.get("reason"),
                "release_sha_match": bool(trial_status.get("release_sha_match")),
                "confirmation_code": trial_status.get("confirmation_code"),
            },
            "approval_values_present": {
                name: bool(str(values.get(name) or "").strip())
                for name in ("LIVE_TRADING_APPROVAL_SCOPE", "LIVE_TRADING_APPROVAL_EXPIRES_AT", "LIVE_GATE_RECEIPT_SHA256")
            },
        }

    @fast_app.get("/v1/intents/{idempotency_key}")
    def app_intent_status(idempotency_key: str, authorization: str | None = Header(default=None)) -> dict[str, Any]:
        _check_auth(authorization)
        lifecycle = repo.intent_lifecycle(idempotency_key)
        if lifecycle is None:
            raise HTTPException(404, "execution intent not found")
        intent = lifecycle.get("intent") if isinstance(lifecycle.get("intent"), dict) else {}
        return {"status": "ok", "intent": {key: intent.get(key) for key in INTENT_STATUS_FIELDS},
                "legs": lifecycle.get("legs"), "execution_outcome": lifecycle.get("execution_outcome")}

    @fast_app.post("/v1/account/observations")
    def app_capture_account_observation(
        req: AccountObservationRequest,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _check_auth(authorization)
        try:
            if req.persist:
                return gw.capture_account_observation(request_id=req.request_id)
            return gw.capture_account_observation(request_id=req.request_id, persist=False)
        except ValueError as exc:
            raise HTTPException(422, "live account source rejected") from exc
        except Exception as exc:
            raise HTTPException(503, "live account observation unavailable") from exc

    @fast_app.post("/v1/broker-truth")
    def app_read_broker_truth(
        req: BrokerTruthRequest,
        authorization: str | None = Header(default=None),
    ) -> dict[str, Any]:
        _check_auth(authorization)
        try:
            return gw.broker_truth(symbol=req.symbol)
        except ValueError as exc:
            raise HTTPException(422, "broker truth rejected") from exc
        except Exception as exc:
            raise HTTPException(503, "broker truth unavailable") from exc

    @fast_app.post("/v1/marks")
    def app_read_marks(req: MarksRequest, authorization: str | None = Header(default=None)) -> dict[str, Any]:
        _check_auth(authorization)
        try:
            return gw.marks(symbols=req.symbols)
        except ValueError as exc:
            raise HTTPException(422, "marks rejected") from exc
        except Exception as exc:
            raise HTTPException(503, "marks unavailable") from exc

    return fast_app


repository = D1BrokerExecutionRepository()
gateway = build_execution_gateway(repository, env=os.environ)


def _verify_service_token(authorization: str | None) -> None:
    _verify_service_token_with_values(
        authorization,
        service_role=SERVICE_ROLE,
        service_token=SERVICE_TOKEN,
        environment=ENVIRONMENT,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    if _should_autostart_gateway(os.environ):
        try:
            gateway.ensure_started()
        except Exception as exc:
            logger.error(
                "[ExecutionGateway] automatic startup login/reconcile failed: %s",
                sanitize_sensitive_text(f"{type(exc).__name__}:{exc}", env=os.environ),
            )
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
        "auto_backfill": _auto_backfill_health_view(state),
        "gateway": state,
    }


@app.post("/v1/execute")
def execute(
    req: ExecuteRequest,
    authorization: str | None = Header(default=None),
    x_execution_signature: str | None = Header(default=None, alias="X-Execution-Signature"),
) -> dict[str, Any]:
    _verify_service_token(authorization)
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
    state = gateway.submission_control.state()  # never raises; unreadable reads paused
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
        if req.persist:
            return gateway.capture_account_observation(request_id=req.request_id)
        return gateway.capture_account_observation(request_id=req.request_id, persist=False)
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
