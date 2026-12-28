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


def test_sa1_stop_during_kv_outage_alerts_discord_and_reminds_after_kv_recovery(monkeypatch):
    """SA #1 (12/28): KV 全斷時按停止 -> 明確回沒有停成、立刻發 Discord、KV 恢復後提醒再按一次停止。"""
    from services import execution_submission_control as ctrl_mod

    ctrl_mod.reset_pending_pause_retry_for_tests()
    discord_payloads: list[dict] = []

    def fake_send(payload, **_k):
        discord_payloads.append(payload)
        return True

    monkeypatch.setattr(ctrl_mod, "_send_discord_webhook", fake_send)
    monkeypatch.setattr(finlab.time, "sleep", lambda _s: None)

    kv_down = {"down": True}

    def routing_read(_domains, **_k):
        if kv_down["down"]:
            raise RuntimeError("kv outage")
        return create_frozen_flow_routing({"execution": "d1"})

    monkeypatch.setattr("services.pg_native_routing.freeze_flow_routing", routing_read)

    class OpenThenPausedControl:
        def __init__(self):
            self.paused = False

        def pause(self, **_k):
            self.paused = True
            return {
                "status": "live_submission_paused",
                "durable_pause": True,
                "receipt": {"action": "pause", "sha256": "a" * 64},
            }

        def state(self, **_k):
            if kv_down["down"]:
                return {
                    "status": "live_submission_paused",
                    "reason": "live_submission_control_unavailable",
                    "durable_pause": False,
                    "receipt": None,
                }
            if self.paused:
                return {
                    "status": "live_submission_paused",
                    "reason": "paused",
                    "durable_pause": True,
                    "receipt": {"action": "pause", "sha256": "a" * 64},
                }
            return {
                "status": "live_submission_open",
                "reason": None,
                "durable_pause": False,
                "receipt": {"action": "resume", "sha256": "b" * 64},
            }

        def state_with_trial_ui_status(self, **kwargs):
            return self.state(**kwargs)

    fake_ctrl = OpenThenPausedControl()
    monkeypatch.setattr(finlab, "D1SubmissionControl", lambda env=None: fake_ctrl)

    try:
        # 1. KV 全斷時按停止：明確回 pause_confirmed=False + pending_pause_retry=True，且立刻發 Discord。
        stop_req = finlab.FinLabPaperReturnRequest(request_id="sa1-stop-1", actor="admin:wei", reason="emergency")
        res_down = finlab.return_to_paper_route(stop_req)
        assert res_down["pause_confirmed"] is False
        assert res_down["pending_pause_retry"] is True
        assert res_down["reason_detail"] == "pause_routing_unavailable"
        assert len(discord_payloads) == 1
        embed0 = discord_payloads[0]["embeds"][0]
        assert "沒有停成" in embed0["title"] and "沒有停成" in embed0["description"]

        # 2. KV 尚未恢復時輪詢 submission-state：不可提早發「KV 已恢復」提醒。
        _state_still_down = finlab.submission_state_route()
        assert len(discord_payloads) == 1

        # 3. KV 恢復後首次輪詢 submission-state（仍為 open）：立刻發一次「再按一次停止」Discord 提醒，且回 pending_pause_retry=True。
        kv_down["down"] = False
        state_recovered_1 = finlab.submission_state_route()
        assert state_recovered_1["status"] == "live_submission_open"
        assert state_recovered_1["pending_pause_retry"] is True
        assert len(discord_payloads) == 2
        embed1 = discord_payloads[1]["embeds"][0]
        assert "KV 已恢復" in embed1["title"] and "再按一次停止" in embed1["description"]

        # 4. 第二次輪詢不重複洗版 Discord，但 UI 提醒旗標仍維持直到真的停成。
        state_recovered_2 = finlab.submission_state_route()
        assert state_recovered_2["pending_pause_retry"] is True
        assert len(discord_payloads) == 2

        # 5. Wei 再按一次停止成功：清除待重試提醒。
        res_ok = finlab.return_to_paper_route(
            finlab.FinLabPaperReturnRequest(request_id="sa1-stop-2", actor="admin:wei", reason="retry")
        )
        assert res_ok["status"] == "live_submission_paused"
        assert res_ok["durable_pause"] is True
        state_after_stop = finlab.submission_state_route()
        assert state_after_stop.get("pending_pause_retry") is not True
    finally:
        ctrl_mod.reset_pending_pause_retry_for_tests()
