"""PR #943 CR r2: the served module-level app keeps the pre-#987 order path and auth on every route."""
from __future__ import annotations

import threading
from types import SimpleNamespace

import execution_gateway_app as gw_app
import pytest
from fastapi.testclient import TestClient
from services import finlab_live_submit_service, kv_client
from services.live_config import load_live_config

ROUTES = [
    ("POST", "/v1/execute", {}),
    ("POST", "/v1/shadow/validate", {}),
    ("GET", "/v1/control/submission-state", None),
    ("GET", "/v1/intents/some-key", None),
    ("POST", "/v1/account/observations", {"request_id": "r1"}),
    ("POST", "/v1/broker-truth", {"symbol": "2330"}),
    ("POST", "/v1/marks", {"symbols": ["2330"]}),
]


def test_every_v1_route_is_in_the_auth_table():
    served = {(m, r.path) for r in gw_app.app.routes if r.path.startswith("/v1") for m in r.methods}
    assert served == {(m, p.replace("some-key", "{idempotency_key}")) for m, p, _ in ROUTES}


@pytest.mark.parametrize("method,path,body", ROUTES)
def test_every_route_rejects_before_touching_the_gateway(monkeypatch, method, path, body):
    monkeypatch.setattr(gw_app, "gateway", None)  # any use past the auth check would raise
    monkeypatch.setattr(gw_app, "repository", None)
    client = TestClient(gw_app.app)

    def call(auth=None):
        headers = {} if auth is None else {"Authorization": auth}
        return client.request(method, path, json=body, headers=headers).status_code

    monkeypatch.setattr(gw_app, "SERVICE_ROLE", "")
    monkeypatch.setattr(gw_app, "SERVICE_TOKEN", "unit-tok")
    assert call("Bearer unit-tok") == 503
    monkeypatch.setattr(gw_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    assert [call(), call("unit-tok"), call("Bearer wrong")] == [401, 401, 401]
    monkeypatch.setattr(gw_app, "SERVICE_TOKEN", "")
    monkeypatch.setattr(gw_app, "ENVIRONMENT", "production")
    assert call("Bearer ") == 500


def test_served_order_path_reads_its_three_kv_configs_in_parallel(monkeypatch):
    """Passing the default live_config loader to the submit service made the 3 reads serial on every order."""
    together, met = threading.Barrier(3), []

    def get_json(key, **_kw):
        try:
            together.wait(timeout=2)
            met.append(key)
        except threading.BrokenBarrierError:
            pass
        return {}

    monkeypatch.setattr(kv_client, "get_json", get_json)
    monkeypatch.setattr(finlab_live_submit_service, "l5_market_data_env_status", lambda _env: {"ready": True})
    monkeypatch.setattr(finlab_live_submit_service, "validate_stockvision_execution_intent", lambda _intent: None)
    monkeypatch.setattr(gw_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    monkeypatch.setattr(gw_app, "SERVICE_TOKEN", "unit-tok")
    monkeypatch.setenv("EXECUTION_GATEWAY_SERVICE_ROLE", "dedicated_execution_gateway")
    monkeypatch.setenv("FINLAB_LIVE_SUBMIT_ENABLED", "1")
    monkeypatch.setattr(gw_app, "repository", SimpleNamespace(
        pre_submit_intent_stats=lambda *_a: (False, 0), find_intent=lambda _key: None))
    assert gw_app.gateway._live_config_loader is load_live_config
    response = TestClient(gw_app.app).post(
        "/v1/execute",
        json={"packet": {"idempotency_key": "k", "trade_date": "2026-12-28", "intent": {"side": "sell"}},
              "allow_live_submit": True},
        headers={"Authorization": "Bearer unit-tok"},
    )
    assert response.status_code == 200
    assert sorted(met) == ["trading:config", "trading:live_config", "trading:risk_config"]


def test_served_app_uses_the_current_module_gateway_and_survives_a_failed_login(monkeypatch):
    calls = []

    def failed_login():
        calls.append("start")
        raise RuntimeError("broker login failed")

    monkeypatch.setattr(gw_app, "gateway", SimpleNamespace(
        ensure_started=failed_login, close=lambda: calls.append("close"), health=lambda: {"healthy": False}))
    for name, value in {
        "LIVE_EXECUTION_GATEWAY_MODE": "persistent_singleton",
        "LIVE_EXECUTION_SINGLE_INSTANCE_CONFIRMED": "1",
        "LIVE_EXECUTION_CONTINUOUS_CPU_CONFIRMED": "1",
        "LIVE_EXECUTION_SHADOW_BROKER_READ_ENABLED": "1",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("EXECUTION_GATEWAY_AUTOSTART", raising=False)
    with TestClient(gw_app.app) as client:
        body = client.get("/health").json()
    assert body["gateway"] == {"healthy": False} and body["auto_backfill"]["ready"] is False
    assert calls == ["start", "close"]
