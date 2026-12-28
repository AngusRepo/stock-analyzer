from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys


ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from services.broker_execution_contract import sign_packet  # noqa: E402
from services.execution_gateway_live_relay import (  # noqa: E402
    relay_execution_live_status,
    relay_execution_live_submit,
)


def _env() -> dict[str, str]:
    return {
        "EXECUTION_GATEWAY_LIVE_RELAY_ENABLED": "1",
        "EXECUTION_GATEWAY_URL": "https://gateway.invalid",
        "EXECUTION_GATEWAY_SERVICE_TOKEN": "app-token",
        "LIVE_EXECUTION_HMAC_SECRET": "hmac-secret",
        "LIVE_TRADING_APPROVAL_SCOPE": "pilot-scope",
        "LIVE_TRADING_APPROVAL_EXPIRES_AT": (datetime.now(timezone.utc) + timedelta(minutes=5)).isoformat(),
    }


def _packet() -> dict:
    return {"idempotency_key": "live-relay-test-001", "approval": {"approved_by": "Wei", "scope": "pilot-scope"}}


class OpenControl:
    def closed_reason(self):
        return None


class ClosedControl:
    def __init__(self, reason="live_submission_paused:paused"):
        self.reason = reason

    def closed_reason(self):
        if isinstance(self.reason, Exception):
            raise self.reason
        return self.reason


class Response:
    def __init__(self, status_code: int, payload: dict):
        self.status_code = status_code
        self.payload = payload

    def json(self):
        return self.payload


def test_disabled_relay_never_requests_iam_or_gateway() -> None:
    result = relay_execution_live_submit(
        packet=_packet(), signature="signed", allow_live_submit=True, env={},
        identity_token_provider=lambda _: (_ for _ in ()).throw(AssertionError("IAM called")),
        post_fn=lambda **_: (_ for _ in ()).throw(AssertionError("gateway called")),
    )
    assert result["reason"] == "execution_gateway_live_relay_disabled"


def test_signed_live_relay_uses_both_auth_layers_and_submits_once() -> None:
    packet, env, captured = _packet(), _env(), []

    def post(url, headers, json, timeout):
        captured.append((url, headers, json, timeout))
        return Response(200, {"status": "submitted", "intent_id": "intent-1"})

    result = relay_execution_live_submit(
        packet=packet, signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True, env=env,
        identity_token_provider=lambda audience: "header.payload.signature", post_fn=post,
        submission_control=OpenControl(),
    )
    assert result["status"] == "submitted"
    assert len(captured) == 1
    url, headers, body, _ = captured[0]
    assert url == "https://gateway.invalid/v1/execute"
    assert headers["X-Serverless-Authorization"] == "Bearer header.payload.signature"
    assert headers["Authorization"] == "Bearer app-token"
    assert headers["X-Execution-Signature"] == sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"])
    assert body == {"packet": packet, "allow_live_submit": True}


def test_invalid_signature_and_approval_block_before_iam() -> None:
    env = _env()
    for scope in ("pilot-scope", "wrong"):
        packet = _packet()
        packet["approval"]["scope"] = scope
        signature = "bad" if scope == "pilot-scope" else sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"])
        result = relay_execution_live_submit(
            packet=packet, signature=signature, allow_live_submit=True, env=env,
            identity_token_provider=lambda _: (_ for _ in ()).throw(AssertionError("IAM called")),
        )
        assert result["status"] == "blocked"


def test_timeout_or_server_error_is_unknown_without_retry() -> None:
    packet, env = _packet(), _env()
    for response in (TimeoutError("after broker submit"), Response(503, {})):
        calls = []

        def post(*args, **kwargs):
            calls.append(1)
            if isinstance(response, Exception):
                raise response
            return response

        result = relay_execution_live_submit(
            packet=packet, signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
            allow_live_submit=True, env=env,
            identity_token_provider=lambda _: "header.payload.signature", post_fn=post,
            submission_control=OpenControl(),
        )
        assert result["status"] == "unknown"
        assert len(calls) == 1


def test_status_recovery_remains_readable_after_submit_relay_is_disabled() -> None:
    env = _env()
    env["EXECUTION_GATEWAY_LIVE_RELAY_ENABLED"] = "0"
    captured = {}

    def get(url, headers, timeout):
        captured.update(url=url, headers=headers)
        return Response(200, {"status": "ok", "legs": [{"status": "ACKNOWLEDGED"}]})

    result = relay_execution_live_status(
        "live-relay-test-001", env=env,
        identity_token_provider=lambda _: "header.payload.signature", get_fn=get,
    )
    assert result["status"] == "ok"
    assert captured["url"] == "https://gateway.invalid/v1/intents/live-relay-test-001"
    assert captured["headers"]["Authorization"] == "Bearer app-token"


def test_paused_or_unreadable_submission_control_blocks_before_iam() -> None:
    packet, env = _packet(), _env()
    for control, reason in (
        (ClosedControl(), "live_submission_paused:paused"),
        (ClosedControl(RuntimeError("d1 down")), "live_submission_control_unavailable"),
    ):
        result = relay_execution_live_submit(
            packet=packet, signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
            allow_live_submit=True, env=env,
            identity_token_provider=lambda _: (_ for _ in ()).throw(AssertionError("IAM called")),
            post_fn=lambda *a, **k: (_ for _ in ()).throw(AssertionError("gateway called")),
            submission_control=control,
        )
        assert result == {"status": "blocked", "reason": reason, "blocked_before_reservation": True}


def test_relay_unreadable_control_blocks_and_emits_discord_alert() -> None:
    from services.execution_submission_control import D1SubmissionControl

    alerts: list[dict] = []
    control = D1SubmissionControl(
        query=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("d1 timeout")),
        execute=lambda *a, **k: {},
        env=_env(),
        alert_sender=alerts.append,
    )
    packet = {
        **_packet(),
        "trade_date": "2026-12-25",
        "intent": {"side": "buy", "symbol": "2330", "requestedShares": 100},
    }
    env = _env()
    result = relay_execution_live_submit(
        packet=packet,
        signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True,
        env=env,
        identity_token_provider=lambda _: (_ for _ in ()).throw(AssertionError("IAM called")),
        post_fn=lambda *a, **k: (_ for _ in ()).throw(AssertionError("gateway called")),
        submission_control=control,
    )
    assert result == {
        "status": "blocked",
        "reason": "live_submission_paused:live_submission_control_unavailable",
        "blocked_before_reservation": True,
    }
    assert len(alerts) == 1
    assert "買單 `1` 筆" in alerts[0]["embeds"][0]["description"]
    assert "賣單 `0` 筆" in alerts[0]["embeds"][0]["description"]


def test_only_blocks_before_the_post_are_marked_not_sent() -> None:
    """Wei 10/29: after the POST the gateway may have reached the broker; only its own payload can say not."""
    packet, env = _packet(), _env()
    for response in (TimeoutError("t"), ConnectionError("c"), Response(503, {}), Response(422, {"status": "blocked"}),
                     Response(401, {}), Response(200, ["not", "a", "mapping"])):
        def post(*args, **kwargs):
            if isinstance(response, Exception):
                raise response
            return response

        result = relay_execution_live_submit(
            packet=packet, signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
            allow_live_submit=True, env=env,
            identity_token_provider=lambda _: "header.payload.signature", post_fn=post,
            submission_control=OpenControl(),
        )
        assert "blocked_before_reservation" not in result and result["status"] in {"unknown", "error"}
    gateway_answer = {"status": "blocked", "reason": "hub_stale", "blocked_before_reservation": True}
    passed = relay_execution_live_submit(
        packet=packet, signature=sign_packet(packet, env["LIVE_EXECUTION_HMAC_SECRET"]),
        allow_live_submit=True, env=env, identity_token_provider=lambda _: "t",
        post_fn=lambda *a, **k: Response(200, gateway_answer), submission_control=OpenControl())
    assert passed == gateway_answer


def test_cr_r2_status_404_propagates_detail_for_json_and_plain_text() -> None:
    """Non-blocking: status 404 propagates body/detail so intake distinguishes real intent-not-found from route 404."""
    env = _env()

    class TextResponse:
        def __init__(self, code: int, text: str) -> None:
            self.status_code = code
            self.text = text

        def json(self):
            raise ValueError("not json")

    not_found = relay_execution_live_status(
        "live-relay-test-404a", env=env,
        identity_token_provider=lambda _: "tok",
        get_fn=lambda *a, **k: Response(404, {"detail": "execution intent not found"}),
    )
    assert not_found == {
        "status": "error",
        "reason": "execution_gateway_status_http_404",
        "http_status": 404,
        "detail": "execution intent not found",
    }

    misrouted = relay_execution_live_status(
        "live-relay-test-404b", env=env,
        identity_token_provider=lambda _: "tok",
        get_fn=lambda *a, **k: TextResponse(404, "404 page not found"),
    )
    assert misrouted == {
        "status": "error",
        "reason": "execution_gateway_status_http_404",
        "http_status": 404,
        "detail": "404 page not found",
    }


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
