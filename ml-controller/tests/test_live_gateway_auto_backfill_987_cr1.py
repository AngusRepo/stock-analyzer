"""Card #987 Claude CR r1: counterexamples for the wired auto-backfill.

A write that fails, holdings that cannot be read, a slow alert channel, no alert channel at all,
one failed config read, shioaji's own event type, and a fill dated on another day.
"""

from __future__ import annotations

import threading
import time
from datetime import timezone

import pytest
from fastapi.testclient import TestClient

import execution_gateway_app as gw_app
from services.finlab_execution_gateway import LiveSubmissionBlocked
from services.live_gateway_backfill_adapter import build_shioaji_holdings_query, convert_broker_fill_records
from services.live_intake_alerts import reset_fallback_warning_dedupe
from test_live_gateway_auto_backfill_wiring_987 import (
    SECRET_ENV,
    FakeBrokerApi,
    FakeSinopacAccount,
    OpenSubmissionControl,
    _leg_by_boid,
    _live_cfg,
    _make_world,
    _stock_deal_event,
)
from test_live_intake import DAY, NEXT, _order, _tw


@pytest.fixture(autouse=True)
def _fresh_alert_dedupe():
    reset_fallback_warning_dedupe()
    yield
    reset_fallback_warning_dedupe()


def _world(requested=500, held=500):
    w = _make_world()
    w.run([_order(1, "buy", requested, 100.0, day=DAY, hhmm="10:00")], _tw(DAY, "10:01"))
    w.broker.holdings["2330"] = held
    return w


def _deal(qty, seq, **kw):
    return _stock_deal_event(trade_id="BO-1", quantity=qty, exchange_seq=seq, **kw)


def _app(w, api, **overrides):
    clock = overrides.pop("clock", lambda: _tw(NEXT, "08:40"))
    kwargs = {
        "repository": w.gw_repo,
        "env": dict(SECRET_ENV),
        "account_factory": lambda: FakeSinopacAccount(api),
        "submission_control": OpenSubmissionControl(),
        "clock": clock,
        "now": lambda: clock().astimezone(timezone.utc),
        "live_config_loader": lambda: _live_cfg(auto_backfill=True),
        "discord_sender": lambda _p: True,
        "ops_log_writer": lambda *a: True,
        **overrides,
    }
    return gw_app.create_execution_gateway_app(**kwargs)


def _buy(gw):
    try:
        gw.assert_live_submission_allowed(side="buy")
    except LiveSubmissionBlocked as exc:
        return str(exc)
    return "ALLOWED"


def _run_loop(gw, passes):
    class _Stop:
        count = 0

        def wait(self, *_):
            self.count += 1
            return self.count > passes

        def is_set(self):
            return False

        def set(self):
            return None

    real, gw._stop = gw._stop, _Stop()
    try:
        gw._reconcile_loop()
    finally:
        gw._stop = real


def test_failed_backfill_write_halts_buys_alerts_and_keeps_sells():
    w, sent = _world(), []
    execute = w.gw_repo._execute

    def broken(sql, params=None, timeout=5.0):
        if "'DEAL_CALLBACK'" in sql:
            raise RuntimeError("d1 write failed")
        return execute(sql, params, timeout)

    w.gw_repo._execute = broken
    api = FakeBrokerApi(holdings={"2330": 500}, deal_records=[_deal(500, "A")])
    app = _app(w, api, discord_sender=sent.append)
    gw = app.state.gateway
    with TestClient(app):
        assert _buy(gw).startswith("live_buy_halted:")
        assert gw.flush_alerts() and "missed_fill_auto_backfill_error" in str(sent)
        _run_loop(gw, 3)
        assert gw.health()["unhealthy_reason"] is None
        gw.ensure_started()  # the sell path raises here when the gateway is unhealthy
        gw.assert_live_submission_allowed(side="sell")
        assert api.order_deal_records_calls == 1
    leg = _leg_by_boid(w, "BO-1")
    assert (leg["filled_shares"], leg["status"]) == (0, "UNKNOWN")

    w.gw_repo._execute = execute
    app = _app(w, api)
    with TestClient(app):
        assert _buy(app.state.gateway) == "ALLOWED"
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 500


@pytest.mark.parametrize("shares", [200, 500])
def test_unreadable_holdings_never_book_a_fill(shares):
    w = _world()

    def broken():
        raise TimeoutError("list_positions")

    api = FakeBrokerApi(positions_fn=broken, deal_records=[_deal(shares, "A")])
    app = _app(w, api)
    with TestClient(app):
        assert _buy(app.state.gateway).startswith("live_buy_halted:")
    leg = _leg_by_boid(w, "BO-1")
    assert (leg["filled_shares"], leg["status"]) == (0, "UNKNOWN")


def test_slow_alert_channel_never_holds_the_broker_lock():
    w, entered, release = _world(), threading.Event(), threading.Event()

    def slow(_payload):
        entered.set()
        release.wait(5)
        return True

    app = _app(w, FakeBrokerApi(holdings={"2330": 500}, deal_records=[]), discord_sender=slow)
    gw = app.state.gateway
    starter = threading.Thread(target=gw.ensure_started)
    starter.start()
    try:
        assert entered.wait(5)
        started_at = time.monotonic()
        assert gw._lock.acquire(timeout=3), "sells wait for Discord"
        gw._lock.release()
        assert time.monotonic() - started_at < 1.0
    finally:
        release.set()
        starter.join(10)
        gw.close()


def test_toggle_on_without_an_alert_destination_is_not_ready():
    env = {k: v for k, v in SECRET_ENV.items() if k != "DISCORD_WEBHOOK_URL"}
    w = _world()
    api = FakeBrokerApi(holdings={"2330": 500}, deal_records=[_deal(500, "A")])
    app = _app(w, api, env=env, discord_sender=None)
    with TestClient(app) as client:
        view = client.get("/health").json()["auto_backfill"]
        assert view["ready"] is False and view["missing_hooks"] == ["alert_callback"]
        assert "auto_backfill_startup_hook_missing:alert_callback" in _buy(app.state.gateway)
        app.state.gateway.assert_live_submission_allowed(side="sell")
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 0


@pytest.mark.parametrize("auto_backfill", [True, False])
def test_one_failed_config_read_does_not_stop_buys_all_day(auto_backfill):
    w = _world(held=500 if auto_backfill else 0)
    reads = []

    def loader():
        reads.append(1)
        return None if len(reads) == 1 else _live_cfg(auto_backfill=auto_backfill)

    api = FakeBrokerApi(holdings={"2330": 500} if auto_backfill else {}, deal_records=[_deal(500, "A")])
    app = _app(w, api, live_config_loader=loader)
    gw = app.state.gateway
    with TestClient(app):
        assert "auto_backfill_live_config_unreadable" in _buy(gw)
        _run_loop(gw, 1)
        assert _buy(gw) == "ALLOWED"
        reads_after_recovery = len(reads)
        _run_loop(gw, 3)
        assert len(reads) == reads_after_recovery
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == (500 if auto_backfill else 0)


class _OrderEventDict:
    """Surface of shioaji 1.7.7 `OrderEventDict`: get/keys/items, not a Mapping, no attributes."""

    __slots__ = ("_data",)

    def __init__(self, data):
        self._data = data

    def __getitem__(self, key):
        return self._data[key]

    def __contains__(self, key):
        return key in self._data

    def get(self, key, default=None):
        return self._data.get(key, default)

    def keys(self):
        return list(self._data)


def test_shioaji_event_objects_are_readable():
    w = _world()
    state, event = _deal(500, "A")
    api = FakeBrokerApi(holdings={"2330": 500}, deal_records=[(state, _OrderEventDict(event))])
    with TestClient(_app(w, api)):
        pass
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 500


def test_fill_dated_on_another_day_is_rejected():
    w = _world()
    api = FakeBrokerApi(holdings={"2330": 500}, deal_records=[_deal(500, "A", ts=_tw(NEXT, "08:31").timestamp())])
    app = _app(w, api)
    with TestClient(app):
        assert _buy(app.state.gateway).startswith("live_buy_halted:")
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 0


def test_restart_and_late_callback_never_count_a_fill_twice():
    w = _world()
    api = FakeBrokerApi(holdings={"2330": 500}, deal_records=[_deal(500, "A")])
    for _ in range(3):
        with TestClient(_app(w, api)):
            pass
    w.fill(1, 500, 100.0, "A")
    assert _leg_by_boid(w, "BO-1")["filled_shares"] == 500
    assert w.gw_repo.system_position_ledger("2330", today=NEXT, now=_tw(NEXT, "08:45"))["ledger_shares"] == 500


def test_holdings_never_fall_back_to_board_lots(monkeypatch):
    import sys
    import types

    monkeypatch.setitem(sys.modules, "shioaji", types.ModuleType("shioaji"))
    with pytest.raises(RuntimeError, match="broker_positions_share_unit_unavailable"):
        build_shioaji_holdings_query()(FakeSinopacAccount(FakeBrokerApi(holdings={"2330": 1})))


def test_health_is_not_ready_before_start():
    app = _app(_world(), FakeBrokerApi())
    assert gw_app._auto_backfill_health_view(app.state.gateway.health())["ready"] is False


def _without(event, key):
    state, fields = event
    return state, {k: v for k, v in fields.items() if k != key}


@pytest.mark.parametrize("bad", [
    _without(_deal(300, "B"), "exchange_seq"),  # seqno / ordno are order-level: never a fill sequence
    _deal(1, "B", order_lot="BlockTrade"),
    _deal(300, "B", price=0.0),
])
def test_one_unreadable_row_makes_the_whole_answer_unreadable(bad):
    result = convert_broker_fill_records([_deal(200, "A"), bad], broker_order_ids=["BO-1"])
    assert (result["ok"], result["status"], result["fills"]) == (False, "unreadable", [])
    alone = convert_broker_fill_records([bad], broker_order_ids=["BO-1"])
    assert (alone["ok"], alone["fills"]) == (False, [])


def test_buys_stay_halted_when_every_write_fails():
    w = _world()

    def broken(*_args, **_kwargs):
        raise RuntimeError("d1 down")

    api = FakeBrokerApi(holdings={"2330": 500}, deal_records=[_deal(500, "A")])
    app = _app(w, api)
    w.gw_repo._execute = broken
    with TestClient(app):
        assert "missed_fill_auto_backfill_error" in _buy(app.state.gateway)


def test_buy_halt_lifts_once_the_order_is_settled():
    w = _world()
    app = _app(w, FakeBrokerApi(holdings={"2330": 500}, deal_records=[]))
    with TestClient(app):
        assert _buy(app.state.gateway).startswith("live_buy_halted:")
        w.fill(1, 500, 100.0, "A")
        assert _buy(app.state.gateway) == "ALLOWED"


class _GetKeysOnlyEvent:
    """Strict minimal OrderEventDict surface: ONLY .get() and .keys() — not a Mapping,
    no __getitem__, no attribute access, no .dict() / .model_dump()."""

    __slots__ = ("_data",)

    def __init__(self, data):
        self._data = dict(data)

    def get(self, key, default=None):
        return self._data.get(key, default)

    def keys(self):
        return list(self._data.keys())


def test_raw_payload_and_realtime_callbacks_parse_order_event_dict():
    """SPEC supplement: _raw_payload and real-time fill/order callbacks cleanly parse
    OrderEventDict-style objects (not Mapping, no attributes, only .get()/.keys())."""
    import json
    from collections.abc import Mapping
    from types import SimpleNamespace

    from services.finlab_execution_gateway import _raw_payload

    deal_fields = {
        "trade_id": "BO-1",
        "event_id": "EVT-RT-1",
        "custom_field": "TAG987",
        "order_lot": "IntradayOdd",
        "quantity": 500,
        "price": 100.5,
        "ts": "2026-12-27T02:01:00+00:00",
        "exchange_seq": "EX-RT-1",
    }
    strict_event = _GetKeysOnlyEvent(deal_fields)
    assert not isinstance(strict_event, Mapping)
    assert not hasattr(strict_event, "trade_id")
    assert not hasattr(strict_event, "dict")
    assert not hasattr(strict_event, "model_dump")

    # 1. _raw_payload converts strict .get()/.keys() object into a plain dict (including nested).
    parsed = _raw_payload(strict_event)
    assert parsed == deal_fields
    assert "repr" not in parsed
    nested_parsed = _raw_payload(_GetKeysOnlyEvent({"order": _GetKeysOnlyEvent({"id": "BO-1"})}))
    assert nested_parsed == {"order": {"id": "BO-1"}}

    # 2. Real-time _on_fill handles both wrapped (org_event) and direct OrderEventDict.
    for variant, fill_obj in (
        ("wrapped", SimpleNamespace(org_event=_GetKeysOnlyEvent(deal_fields))),
        ("direct", _GetKeysOnlyEvent(deal_fields)),
    ):
        app = _app(_world(), FakeBrokerApi())
        gw = app.state.gateway
        gw._on_fill(fill_obj)
        assert gw._unhealthy_reason is None, f"{variant} marked gateway unhealthy: {gw._unhealthy_reason}"
        assert gw._unverified_fill_order_ids == set()
        event_type, payload, source = gw._events.get_nowait()
        assert event_type == "DEAL_CALLBACK", f"{variant} emitted {event_type} instead of DEAL_CALLBACK"
        assert source == "shioaji_deal_callback"
        assert payload["broker_order_id"] == "BO-1"
        assert payload["client_tag"] == "TAG987"
        assert payload["filled_shares"] == 500
        assert payload["price"] == 100.5
        assert payload["exchange_sequence"] == "EX-RT-1"
        assert json.loads(json.dumps(payload["raw"])) == deal_fields

    # 3. Real-time _on_order_update handles nested OrderEventDict (order/status/operation).
    app = _app(_world(), FakeBrokerApi())
    gw = app.state.gateway
    update_event = _GetKeysOnlyEvent({
        "event_id": "EVT-ORD-1",
        "operation": _GetKeysOnlyEvent({"op_type": "New", "op_code": "00"}),
        "order": _GetKeysOnlyEvent({"id": "BO-1", "custom_field": "TAG987", "seqno": "SEQ-1"}),
        "status": _GetKeysOnlyEvent({"id": "BO-1", "status": "Submitted", "exchange_ts": "2026-12-27T02:00:00+00:00"}),
    })
    gw._on_order_update(SimpleNamespace(org_event=update_event, status="Submitted", order_id="BO-1"))
    event_type, payload, source = gw._events.get_nowait()
    assert event_type == "ORDER_CALLBACK"
    assert source == "shioaji_order_callback"
    assert payload["broker_order_id"] == "BO-1"
    assert payload["client_tag"] == "TAG987"
    assert payload["operation"] == "New"
    assert payload["success"] is True
    assert payload["exchange_sequence"] == "SEQ-1"
    assert json.loads(json.dumps(payload["raw"]))["order"]["id"] == "BO-1"


def test_realtime_fill_callback_order_event_dict_updates_ledger_end_to_end():
    """End-to-end: delivering an OrderEventDict fill callback on a running gateway updates the leg."""
    from types import SimpleNamespace

    w = _world(requested=500, held=0)
    api = FakeBrokerApi(holdings={}, deal_records=[])
    acct_holder: dict[str, FakeSinopacAccount] = {}

    def _acct_factory():
        acct = FakeSinopacAccount(api)
        acct_holder["acct"] = acct
        return acct

    app = _app(
        w,
        api,
        account_factory=_acct_factory,
        live_config_loader=lambda: _live_cfg(auto_backfill=False),
        clock=lambda: _tw(DAY, "10:05"),
    )
    with TestClient(app):
        acct_holder["acct"]._on_fill_cb(
            SimpleNamespace(
                org_event=_GetKeysOnlyEvent({
                    "trade_id": "BO-1",
                    "event_id": "EVT-E2E-1",
                    "custom_field": "",
                    "order_lot": "IntradayOdd",
                    "quantity": 500,
                    "price": 100.0,
                    "ts": _tw(DAY, "10:05").isoformat(),
                    "exchange_seq": "EX-E2E-1",
                })
            )
        )
        app.state.gateway._events.join()
        assert app.state.gateway.health()["unhealthy_reason"] is None
    leg = _leg_by_boid(w, "BO-1")
    assert (leg["filled_shares"], leg["status"]) == (500, "FILLED")
