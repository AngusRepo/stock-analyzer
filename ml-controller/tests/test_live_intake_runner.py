"""The production composition of one Live intake pass (fakes only: no D1, KV, gateway or broker)."""

from __future__ import annotations

import pytest

from services import live_intake_runner as runner
from services.live_market import LiveMarketUnavailable
from services.live_paper_reader import PaperDenominatorNotReady
from test_live_intake import DAY, FEES, OPEN, PAUSED, RISK, FakeBroker, Gateway, _config, _order, _repo, _tw

ENV = {"EXECUTION_GATEWAY_URL": "https://gateway.example.test"}
EMPTY = {key: [] for key in runner.SUMMARY_LISTS}
KV = {
    "trading:live_config": _config(),
    "trading:config": {
        "fees": FEES,
        "position": {"executionQuoteMaxAgeMs": {"book": 1500, "l5Board": 3000, "l5OddLot": 10_000, "signal": 90_000}},
        "other": 1,
    },
    "trading:risk_config": RISK,
}


class Reader:
    def __init__(self, orders, ready=()):
        self._orders, self.ready = orders, set(ready)

    def orders(self):
        return list(self._orders)

    def portfolio_value(self, order):
        if order["side"] != "buy":
            return None
        if order["id"] not in self.ready:
            raise PaperDenominatorNotReady("missing")
        return 2_000_000.0


class Control:
    def __init__(self, state=OPEN):
        self._state = state
        self.fast_fail_calls: list[bool] = []
        self.unreadable_notifications: list[dict] = []

    def state(self, *, fast_fail: bool = False):
        self.fast_fail_calls.append(fast_fail)
        return dict(self._state)

    def notify_blocked_if_unreadable(self, closed_reason, *, buy_count=0, sell_count=0, side=None, trading_date=None):
        self.unreadable_notifications.append({
            "reason": closed_reason,
            "buy_count": buy_count,
            "sell_count": sell_count,
            "side": side,
            "trading_date": trading_date,
        })
        return True


def _pass(repo, reader, gw, now, *, kv=None, holiday=None, factory=None, allow=True, warn=None, control=None):
    built = {}

    def market_factory(**kw):
        built.update(kw)
        return FakeBroker()

    out = runner.run_live_intake_pass(
        allow_live_submit=allow, now=now, clock=lambda: now, env=ENV, kv_json=(kv or KV).__getitem__,
        read_holiday=holiday or (lambda key: None), reader=reader, repository=repo, control=control or Control(),
        market_factory=factory or market_factory, relay=gw.relay,
        status=lambda key: {"status": "error", "reason": "x"}, warn=warn)
    return out, built


def _boom(*a, **k):
    pytest.fail("nothing may be read")


@pytest.mark.parametrize("allow", [False, None, 1, "true", "True"])
def test_without_allow_live_submit_the_pass_reads_and_records_nothing(allow):
    out = runner.run_live_intake_pass(allow_live_submit=allow, env=ENV, kv_json=_boom, read_holiday=_boom,
                                      reader=_boom, market_factory=_boom)
    assert out == {**EMPTY, "status": "idle", "reason": "allow_live_submit_required"}


def test_an_empty_env_reads_nothing(monkeypatch):
    monkeypatch.setattr(runner.os, "environ", {})
    for env in ({}, None):
        out = runner.run_live_intake_pass(allow_live_submit=True, env=env, kv_json=_boom, read_holiday=_boom,
                                          reader=_boom, market_factory=_boom)
        assert out == {**EMPTY, "status": "blocked", "reason": "live_intake_env_missing"}


def test_an_empty_env_is_not_replaced_by_the_process_env(monkeypatch):
    monkeypatch.setattr(runner.os, "environ", dict(ENV))
    out = runner.run_live_intake_pass(allow_live_submit=True, env={}, kv_json=_boom, read_holiday=_boom,
                                      reader=_boom, market_factory=_boom)
    assert out == {**EMPTY, "status": "blocked", "reason": "live_intake_env_missing"}


def test_the_kv_reads_are_strict_and_bounded(monkeypatch):
    from services import kv_client
    seen = []
    monkeypatch.setattr(kv_client, "get_json", lambda key, **kw: seen.append(("json", key, kw)) or {"k": 1})
    monkeypatch.setattr(kv_client, "get", lambda key, **kw: seen.append(("raw", key, kw)) or None)
    assert runner._kv_json("trading:live_config") == {"k": 1} and runner._holiday("holiday:x") is None
    assert seen == [("json", "trading:live_config", {"default": None, "timeout": 3.0, "strict": True}),
                    ("raw", "holiday:x", {"timeout": 3.0, "strict": True})]


def test_a_failed_holiday_read_is_not_a_trading_day(monkeypatch):
    from services import kv_client

    def failed(key, **kw):
        raise RuntimeError("kv_read_http_failed:500")
    monkeypatch.setattr(kv_client, "get", failed)
    assert runner.trading_day_confirmed(_tw(DAY, "10:00"), runner._holiday) is False


def test_the_default_control_keeps_the_order_path_read_bound(monkeypatch):
    from services import execution_submission_control as esc
    from services import live_intake, live_paper_reader
    built = {}

    class FakeControl:
        def __init__(self, **kw):
            built.update(kw)

        def state(self, *, fast_fail: bool = False):
            assert fast_fail is True
            return dict(PAUSED)
    monkeypatch.setattr(esc, "D1SubmissionControl", FakeControl)
    monkeypatch.setattr(live_paper_reader, "D1PaperReader", lambda: Reader([]))
    repo, _ = _repo()
    monkeypatch.setattr(live_intake, "D1IntakeRepository", lambda: repo)
    env = {**ENV, "LIVE_EXECUTION_CONTROL_READ_TIMEOUT_SECONDS": "9"}
    out = runner.run_live_intake_pass(allow_live_submit=True, now=_tw(DAY, "10:01"), env=env,
                                      kv_json=KV.__getitem__, read_holiday=lambda key: None,
                                      market_factory=lambda **kw: FakeBroker())
    assert built == {"env": env, "read_timeout": 2.0} and out["status"] != "blocked"


@pytest.mark.parametrize("broken", ["D1PaperReader", "D1SubmissionControl", "D1IntakeRepository"])
def test_a_d1_client_that_cannot_be_built_blocks_the_pass(monkeypatch, broken):
    from services import execution_submission_control as esc
    from services import live_intake, live_paper_reader
    module = {"D1PaperReader": live_paper_reader, "D1SubmissionControl": esc,
              "D1IntakeRepository": live_intake}[broken]

    def fail(**kw):
        raise RuntimeError("d1_config_incomplete token=secret")
    monkeypatch.setattr(module, broken, fail)
    out = runner.run_live_intake_pass(allow_live_submit=True, now=_tw(DAY, "10:01"), env=ENV,
                                      kv_json=KV.__getitem__, read_holiday=lambda key: None,
                                      reader=None if broken == "D1PaperReader" else Reader([]),
                                      control=None if broken == "D1SubmissionControl" else Control(),
                                      repository=None if broken == "D1IntakeRepository" else _repo()[0],
                                      market_factory=lambda **kw: FakeBroker())
    assert out["status"] == "blocked" and out["reason"] == "live_intake_d1_unavailable:RuntimeError"
    assert len(out["warnings"]) == 1 and out["warnings"][0]["event"] == "live_intake_pass_blocked"


def test_a_paused_control_sends_nothing():
    repo, _ = _repo()
    gw = Gateway(repo)
    _pass(repo, Reader([_order(1, "buy", 1000, 100.0)], ready={1}), gw, _tw(DAY, "10:01"), control=Control(PAUSED))
    row = repo.get("paper_orders:1")
    assert gw.calls == [] and row["status"] == "BLOCKED" and "live_paused_before_send" in row["status_reason"]


def test_a_pass_wires_the_paper_reader_and_waits_for_the_sizing_row():
    repo, _ = _repo()
    gw = Gateway(repo)
    reader = Reader([_order(1, "buy", 1000, 100.0)])
    out, built = _pass(repo, reader, gw, _tw(DAY, "10:01"))
    assert out["waiting"] == ["paper_orders:1"] and gw.calls == []
    assert built["live_config"] == KV["trading:live_config"] and built["risk_config"] == RISK
    assert built["trading_day_confirmed"] is True and built["env"] is ENV
    reader.ready.add(1)
    out, _ = _pass(repo, reader, gw, _tw(DAY, "10:02"))
    row = repo.get("paper_orders:1")
    assert row["status"] == "RELAYED" and row["live_shares"] == 500 and len(gw.calls) == 1


@pytest.mark.parametrize("key,value,reason", [("trading:config", {"fees": "not a mapping"}, "trading_fees_unavailable"),
                                               ("trading:config", None, "trading_fees_unavailable"),
                                               ("trading:risk_config", None, "risk_config_unavailable")])
def test_a_missing_sizing_owner_holds_buys_until_the_close(key, value, reason):
    repo, _ = _repo()
    gw = Gateway(repo)
    kv, reader, warned = {**KV, key: value}, Reader([_order(1, "buy", 1000, 100.0)], ready={1}), []
    out, _ = _pass(repo, reader, gw, _tw(DAY, "10:01"), kv=kv)
    assert out["waiting"] == ["paper_orders:1"] and repo.get("paper_orders:1") is None and gw.calls == []
    _pass(repo, reader, gw, _tw(DAY, "13:31"), kv=kv, warn=lambda e, d: warned.append(e))
    assert repo.get("paper_orders:1")["status_reason"] == reason and gw.calls == []
    assert warned == ["live_intake_trading_config_unavailable"]


def test_an_unreadable_kv_blocks_the_pass():
    def kv(key):
        raise RuntimeError("kv_read_http_failed:500")
    repo, _ = _repo()
    warned = []
    out = runner.run_live_intake_pass(allow_live_submit=True, now=_tw(DAY, "10:01"), env=ENV, kv_json=kv,
                                      repository=repo, warn=lambda e, d: warned.append((e, d)),
                                      market_factory=lambda **k: pytest.fail("no market without KV"))
    assert out["status"] == "blocked" and out["reason"] == "live_intake_kv_unavailable:RuntimeError"
    assert len(warned) == 1 and warned[0][0] == "live_intake_live_config_unavailable"
    assert len(out["warnings"]) == 1
    # Same day same reason dedupes to 1 alert; next readable pass recovers.
    out2 = runner.run_live_intake_pass(allow_live_submit=True, now=_tw(DAY, "10:02"), env=ENV, kv_json=kv,
                                       repository=repo, warn=lambda e, d: warned.append((e, d)),
                                       market_factory=lambda **k: pytest.fail("no market without KV"))
    assert out2["status"] == "blocked" and len(warned) == 1 and out2["warnings"] == []


@pytest.mark.parametrize("day,holiday,expected", [
    (DAY, lambda key: None, True),
    (DAY, lambda key: "", True),
    (DAY, lambda key: "Constitution Day", False),
    (DAY, lambda key: (_ for _ in ()).throw(RuntimeError("kv")), False),  # a failed read is not a trading day
    ("2026-12-12", lambda key: pytest.fail("a weekend needs no read"), False),
])
def test_the_trading_day_comes_from_weekday_and_holiday_kv(day, holiday, expected):
    seen = []
    assert runner.trading_day_confirmed(_tw(day, "10:00"), lambda key: seen.append(key) or holiday(key)) is expected
    if day == DAY:
        assert seen == [f"holiday:{DAY}"]


def test_a_market_that_cannot_be_built_blocks_the_pass():
    def factory(**kw):
        raise LiveMarketUnavailable("live_config_mode_invalid")
    repo, _ = _repo()
    out, _ = _pass(repo, Reader([]), Gateway(repo), _tw(DAY, "10:01"), factory=factory)
    assert out["status"] == "blocked" and out["reason"] == "live_config_mode_invalid"
    assert len(out["warnings"]) == 1 and out["warnings"][0]["event"] == "live_intake_pass_blocked"


def test_unreadable_paper_orders_block_the_pass():
    class Broken(Reader):
        def orders(self):
            raise TimeoutError("d1")
    repo, _ = _repo()
    out, _ = _pass(repo, Broken([]), Gateway(repo), _tw(DAY, "10:01"))
    assert out["status"] == "blocked" and out["reason"] == "paper_orders_unavailable:TimeoutError"
    assert len(out["warnings"]) == 1 and out["warnings"][0]["event"] == "live_intake_pass_blocked"


def test_the_deadline_alert_reaches_the_callers_warn():
    repo, _ = _repo()
    warned = []
    out, _ = _pass(repo, Reader([_order(1, "buy", 1000, 100.0)]), Gateway(repo), _tw(DAY, "13:31"),
                   warn=lambda event, detail: warned.append(event))
    assert warned == ["live_intake_paper_denominator_unavailable"] and len(out["warnings"]) == 1


def test_the_default_relay_and_status_use_the_same_control_and_env(monkeypatch):
    from services import execution_gateway_live_relay as relay_module
    seen = {}

    def submit(**kw):
        seen["submit"] = kw
        return {"status": "unknown", "reason": "execution_gateway_response_unknown_reconciliation_required"}

    def status(key, **kw):
        seen["status"] = (key, kw)
        return {"status": "error", "reason": "x"}
    monkeypatch.setattr(relay_module, "relay_execution_live_submit", submit)
    monkeypatch.setattr(relay_module, "relay_execution_live_status", status)
    repo, _ = _repo()
    control, env, now = Control(), {"X": "1"}, _tw(DAY, "10:01")
    runner.run_live_intake_pass(
        allow_live_submit=True, now=now, clock=lambda: now, env=env, kv_json=KV.__getitem__,
        read_holiday=lambda key: None, reader=Reader([_order(1, "buy", 1000, 100.0)], ready={1}),
        repository=repo, control=control, market_factory=lambda **kw: FakeBroker())
    sent = seen["submit"]
    assert sent["allow_live_submit"] is True and sent["submission_control"] is control and sent["env"] is env
    assert sent["packet"]["intent"]["paperOrderRef"] == "paper_orders:1" and sent["signature"] == "sig"
    assert repo.get("paper_orders:1")["status"] == "UNKNOWN"
    runner.run_live_intake_pass(  # the next pass reconciles through the default status read
        allow_live_submit=True, now=now, clock=lambda: now, env=env, kv_json=KV.__getitem__,
        read_holiday=lambda key: None, reader=Reader([_order(1, "buy", 1000, 100.0)], ready={1}),
        repository=repo, control=control, market_factory=lambda **kw: FakeBroker())
    assert seen["status"] == ("live-intake:paper_orders:1", {"env": env})


def test_a_holiday_reaches_the_market_and_the_intake_and_nothing_is_sent():
    repo, _ = _repo()
    gw = Gateway(repo)
    out, built = _pass(repo, Reader([_order(1, "buy", 1000, 100.0)], ready={1}), gw, _tw(DAY, "10:01"),
                       holiday=lambda key: "typhoon")
    assert built["trading_day_confirmed"] is False
    assert repo.get("paper_orders:1")["status"] == "RECEIVED" and gw.calls == []  # recorded, never sent


# --- CR r2 F2(1) & F3(1)/(4) runner tests ---

def test_cr_r2_f2_runner_uses_fast_fail_on_control_state_and_recovers_next_minute():
    """CR r2 F2(1): runner calls control.state(fast_fail=True); slow/failing D1 holds pass (0 sent), next pass submits."""
    from services.execution_submission_control import D1SubmissionControl

    repo, _ = _repo()
    gw = Gateway(repo)
    control = Control(OPEN)
    out, _ = _pass(repo, Reader([_order(1, "buy", 1000, 100.0)], ready={1}), gw, _tw(DAY, "10:01"), control=control)
    assert out["status"] == "ok" and len(gw.calls) == 1
    assert control.fast_fail_calls and all(flag is True for flag in control.fast_fail_calls)

    # Real D1SubmissionControl with 1-attempt fast_fail=True on D1 429/timeout.
    seen_calls: list[tuple[float, int | None]] = []

    def failing_query(sql, params, timeout, *, max_attempts=None):
        seen_calls.append((timeout, max_attempts))
        raise TimeoutError("d1 slow")

    alerts: list[dict] = []
    real_control = D1SubmissionControl(
        query=failing_query, execute=lambda *a, **k: {}, env=ENV, read_timeout=1.5, alert_sender=alerts.append
    )
    repo2, _ = _repo()
    gw2 = Gateway(repo2)
    orders = [_order(1, "buy", 1000, 100.0)]
    out_slow, _ = _pass(repo2, Reader(orders, ready={1}), gw2, _tw(DAY, "10:01"), control=real_control)
    assert out_slow["status"] == "ok" and gw2.calls == []
    assert repo2.get("paper_orders:1")["status"] == "RECEIVED"
    assert seen_calls and all(ma == 1 and t <= 2.0 for t, ma in seen_calls)
    assert len(alerts) == 1  # unreadable control alert emitted with buy_count=1

    # Next minute: control readable & open -> submits cleanly (total 1 order).
    out_next, _ = _pass(repo2, Reader(orders, ready={1}), gw2, _tw(DAY, "10:02"), control=Control(OPEN))
    assert out_next["status"] == "ok" and len(gw2.calls) == 1
    assert repo2.get("paper_orders:1")["status"] == "RELAYED"


@pytest.mark.parametrize("failing_key", ["trading:config", "trading:risk_config"])
def test_cr_r2_f3_trading_or_risk_config_kv_failure_emits_alert_immediately_and_recovers(failing_key):
    """CR r2 F3(1): trading:config / trading:risk_config read failure emits alert immediately (once/day/reason)."""
    from services import live_intake as li

    repo, _ = _repo()
    warned: list[tuple[str, dict]] = []

    def kv(key):
        if key == failing_key:
            raise RuntimeError("kv_500")
        return KV[key]

    out1 = runner.run_live_intake_pass(
        allow_live_submit=True, now=_tw(DAY, "10:01"), env=ENV, kv_json=kv,
        read_holiday=lambda k: None, repository=repo, warn=lambda e, d: warned.append((e, dict(d))),
        market_factory=lambda **k: pytest.fail("no market without config"),
    )
    assert out1["status"] == "blocked" and out1["reason"] == "live_intake_kv_unavailable:RuntimeError"
    assert len(warned) == 1 and warned[0][0] == li.TRADING_CONFIG_ALERT
    assert warned[0][1]["key"] == failing_key

    # Same day same reason dedupes to 1 alert.
    out2 = runner.run_live_intake_pass(
        allow_live_submit=True, now=_tw(DAY, "10:02"), env=ENV, kv_json=kv,
        read_holiday=lambda k: None, repository=repo, warn=lambda e, d: warned.append((e, dict(d))),
        market_factory=lambda **k: pytest.fail("no market without config"),
    )
    assert out2["status"] == "blocked" and len(warned) == 1

    # Readable pass clears alert state so a subsequent failure alerts again.
    out3, _ = _pass(repo, Reader([]), Gateway(repo), _tw(DAY, "10:03"))
    assert out3["status"] == "ok"
    out4 = runner.run_live_intake_pass(
        allow_live_submit=True, now=_tw(DAY, "10:04"), env=ENV, kv_json=kv,
        read_holiday=lambda k: None, repository=repo, warn=lambda e, d: warned.append((e, dict(d))),
        market_factory=lambda **k: pytest.fail("no market without config"),
    )
    assert out4["status"] == "blocked" and len(warned) == 2


def test_cr_r2_f3_unreadable_control_in_runner_reports_exact_buy_and_sell_counts():
    """CR r2 F3(4): 2 buys + 1 sell with unreadable control -> notify_blocked_if_unreadable(buy_count=2, sell_count=1)."""
    from services.execution_submission_control import D1SubmissionControl

    repo, _ = _repo()
    alerts: list[dict] = []
    real_control = D1SubmissionControl(
        query=lambda *a, **k: (_ for _ in ()).throw(RuntimeError("d1 down")),
        execute=lambda *a, **k: {},
        env=ENV,
        now=lambda: _tw(DAY, "10:01"),
        alert_sender=alerts.append,
    )
    orders = [
        _order(1, "buy", 2000, 100.0, day="2026-12-09", symbol="2330"),
        _order(2, "buy", 500, 100.0, hhmm="10:00", symbol="2317"),
        _order(3, "buy", 400, 100.0, hhmm="10:00", symbol="2454"),
        _order(4, "sell", 1000, 100.0, hhmm="10:00", symbol="2330"),
    ]

    class ExecRepo:
        def system_sellable_shares(self, symbol: str, *, exclude_key: str = "") -> int:
            return 600 if symbol == "2330" else 0

    gw = Gateway(repo)
    out = runner.run_live_intake_pass(
        allow_live_submit=True, now=_tw(DAY, "10:01"), clock=lambda: _tw(DAY, "10:01"),
        env=ENV, kv_json=KV.__getitem__, read_holiday=lambda k: None,
        reader=Reader(orders, ready={2, 3}), repository=repo, control=real_control,
        execution_repository=ExecRepo(),
        market_factory=lambda **kw: FakeBroker(holdings={"2330": 600}),
        relay=gw.relay, status=lambda key: {},
    )
    assert out["status"] == "ok" and gw.calls == []
    assert len(alerts) == 1
    desc = alerts[0]["embeds"][0]["description"]
    assert "買單 `2` 筆" in desc and "賣單 `1` 筆" in desc


import pytest as _pytest_p0_routing  # noqa: E402
from services.pg_native_routing import (  # noqa: E402
    create_frozen_flow_routing as _create_frozen_flow_routing,
    flow_routing_scope as _flow_routing_scope,
)


@_pytest_p0_routing.fixture(autouse=True)
def _freeze_d1_routing_for_unit_tests():
    with _flow_routing_scope(_create_frozen_flow_routing({"execution": "d1"})):
        yield
