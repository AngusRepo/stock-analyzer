from __future__ import annotations

from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.execution_gateway_shadow_relay import (  # noqa: E402
    relay_execution_gateway_health,
    relay_execution_shadow,
)


class Response:
    status_code = 200

    def json(self):
        return {"status": "partial", "reason": "broker_truth_shadow_disabled"}


def test_relay_uses_google_iam_and_app_auth_on_shadow_endpoint() -> None:
    captured = {}

    def post(url, headers, json, timeout):
        captured.update(url=url, headers=headers, json=json, timeout=timeout)
        return Response()

    result = relay_execution_shadow(
        packet={"idempotency_key": "shadow-1234567890"},
        signature="signed",
        env={
            "EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "https://gateway.invalid/",
            "EXECUTION_GATEWAY_SERVICE_TOKEN": "app-token",
        },
        identity_token_provider=lambda audience: "header.payload.signature",
        post_fn=post,
    )
    assert captured["url"] == "https://gateway.invalid/v1/shadow/validate"
    assert captured["headers"]["X-Serverless-Authorization"] == "Bearer header.payload.signature"
    assert captured["headers"]["Authorization"] == "Bearer app-token"
    assert captured["headers"]["X-Execution-Signature"] == "signed"
    assert result["relay_authenticated_with_google_iam"] is True
    assert result["relay_attempts"] == 1
    assert result["can_submit_real_order"] is False


def test_relay_disabled_makes_no_network_call() -> None:
    called = False

    def post(*args, **kwargs):
        nonlocal called
        called = True
        return Response()

    result = relay_execution_shadow(packet={}, signature="x", env={}, post_fn=post)
    assert result["reason"] == "execution_gateway_shadow_relay_disabled"
    assert called is False


def test_relay_rejects_non_https_gateway() -> None:
    result = relay_execution_shadow(
        packet={},
        signature="x",
        env={
            "EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "http://gateway.invalid",
            "EXECUTION_GATEWAY_SERVICE_TOKEN": "token",
        },
    )
    assert result["reason"] == "execution_gateway_shadow_relay_config_incomplete"


def test_relay_retries_one_transient_failure() -> None:
    calls = 0

    def post(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise TimeoutError("transient")
        return Response()

    result = relay_execution_shadow(
        packet={"idempotency_key": "shadow-1234567890"},
        signature="signed",
        env={
            "EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "https://gateway.invalid",
            "EXECUTION_GATEWAY_SERVICE_TOKEN": "app-token",
        },
        identity_token_provider=lambda audience: "header.payload.signature",
        post_fn=post,
    )
    assert result["status"] == "partial"
    assert result["relay_attempts"] == 2
    assert calls == 2


def test_gateway_health_relay_uses_google_iam_and_read_only_health_endpoint() -> None:
    captured = {}

    class HealthResponse:
        status_code = 200

        def json(self):
            return {
                "status": "disabled_or_not_started",
                "service_role_ready": True,
                "execution_shadow_enabled": True,
                "live_submit_enabled": False,
            }

    def fake_get(url, headers, timeout):
        captured.update(url=url, headers=headers, timeout=timeout)
        return HealthResponse()

    result = relay_execution_gateway_health(
        env={
            "EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "https://gateway.invalid/",
        },
        identity_token_provider=lambda audience: f"hdr.{audience}.sig",
        get_fn=fake_get,
    )
    assert captured["url"] == "https://gateway.invalid/health"
    assert captured["headers"] == {"X-Serverless-Authorization": "Bearer hdr.https://gateway.invalid.sig"}
    assert captured["timeout"] == 8.0
    assert result["status"] == "ok"
    assert result["gateway_status"] == "disabled_or_not_started"
    assert result["relay_authenticated_with_google_iam"] is True
    assert result["can_submit_real_order"] is False
    assert result["live_submit_enabled"] is False


def test_gateway_health_relay_disabled_makes_no_network_call() -> None:
    called = False

    def fake_get(*args, **kwargs):
        nonlocal called
        called = True
        return Response()

    result = relay_execution_gateway_health(env={}, get_fn=fake_get)
    assert result["status"] == "skipped"
    assert result["reason"] == "execution_gateway_shadow_relay_disabled"
    assert called is False


def test_gateway_health_relay_rejects_non_https_and_handles_timeout_and_5xx() -> None:
    bad_url = relay_execution_gateway_health(
        env={
            "EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "http://gateway.invalid",
        },
    )
    assert bad_url["status"] == "blocked"
    assert bad_url["reason"] == "execution_gateway_health_config_incomplete"

    class ErrResponse:
        status_code = 503

        def json(self):
            return {}

    http_err = relay_execution_gateway_health(
        env={
            "EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "https://gateway.invalid",
        },
        identity_token_provider=lambda _aud: "a.b.c",
        get_fn=lambda *args, **kwargs: ErrResponse(),
    )
    assert http_err["status"] == "error"
    assert http_err["reason"] == "execution_gateway_health_http_503"

    def raise_timeout(*args, **kwargs):
        raise TimeoutError("cold start")

    timeout_res = relay_execution_gateway_health(
        env={
            "EXECUTION_GATEWAY_SHADOW_RELAY_ENABLED": "1",
            "EXECUTION_GATEWAY_URL": "https://gateway.invalid",
        },
        identity_token_provider=lambda _aud: "a.b.c",
        get_fn=raise_timeout,
    )
    assert timeout_res["status"] == "unknown"
    assert timeout_res["reason"] == "execution_gateway_health_unknown"
    assert timeout_res["error_type"] == "TimeoutError"


def test_finlab_router_mounts_gateway_health_route() -> None:
    from routers.finlab import router

    paths = {(route.path, tuple(sorted(route.methods or ()))) for route in router.routes}
    assert ("/finlab/execution/gateway-health", ("GET",)) in paths
