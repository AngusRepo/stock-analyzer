"""卡 #980：讀不到資料庫設定時，下單要擋下並告警；停止鍵要重試（最多 3 次）。"""
from __future__ import annotations

import pytest

import execution_gateway_app as gateway_app
import routers.finlab as finlab
from services.pg_native_routing import create_frozen_flow_routing


def test_gateway_blocks_and_alerts_without_claiming_never_sent(monkeypatch):
    alerts: list[str] = []

    def unreadable(*_a, **_k):
        raise RuntimeError("kv down")

    monkeypatch.setattr(gateway_app, "freeze_flow_routing", unreadable)
    monkeypatch.setattr(gateway_app.gateway, "_notify_unreadable_block", lambda reason, **_k: alerts.append(reason))
    monkeypatch.setattr(gateway_app, "run_finlab_live_submit", lambda **_k: pytest.fail("must not submit"))
    result = _call_execute({"intent": {"side": "sell"}, "trade_date": "2026-12-28"}, monkeypatch)
    assert result["status"] == "blocked"
    # 帳本讀不到，不能說「從沒送過」，不然上游會重送。
    assert result["blocked_before_reservation"] is False
    assert alerts == ["live_submission_control_routing_unavailable"]


def _call_execute(packet, monkeypatch):
    from fastapi.testclient import TestClient

    monkeypatch.setattr(gateway_app, "SERVICE_TOKEN", "unit-test")
    monkeypatch.setattr(gateway_app, "SERVICE_ROLE", "dedicated_execution_gateway")
    response = TestClient(gateway_app.app).post(
        "/v1/execute", json={"packet": packet, "allow_live_submit": True}, headers={"Authorization": "Bearer unit-test"}
    )
    assert response.status_code == 200, response.text
    return response.json()


@pytest.mark.parametrize("failures,expected_calls,ok", [(1, 2, True), (9, 3, False)])
def test_stop_retries_routing_read(monkeypatch, failures, expected_calls, ok):
    calls: list[int] = []

    def flaky(_domains, **_k):
        calls.append(1)
        if len(calls) <= failures:
            raise RuntimeError("kv blip")
        return create_frozen_flow_routing({"execution": "d1"})

    monkeypatch.setattr("services.pg_native_routing.freeze_flow_routing", flaky)
    monkeypatch.setattr(finlab.time, "sleep", lambda _s: None)
    run = lambda: finlab._with_execution_routing(lambda: "done", attempts=finlab.PAUSE_ROUTING_ATTEMPTS)
    if ok:
        assert run() == "done"
    else:
        with pytest.raises(RuntimeError):
            run()
    assert len(calls) == expected_calls
