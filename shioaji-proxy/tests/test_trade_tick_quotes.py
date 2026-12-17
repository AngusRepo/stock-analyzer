from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_proxy_main():
    path = Path(__file__).resolve().parents[1] / "main.py"
    spec = importlib.util.spec_from_file_location("shioaji_proxy_trade_tick_quotes", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _set_clock(proxy, monkeypatch, dt: datetime) -> None:
    monkeypatch.setattr(proxy, "get_tw_now", lambda: dt)


def _sdk_tick(
    code: str,
    dt: datetime,
    price: float,
    *,
    volume: int = 10,
    total_volume: int = 100,
    simtrade: bool = False,
    pct_chg: float = 1.5,
    price_chg: float = 2.0,
):
    return SimpleNamespace(
        code=code,
        close=price,
        volume=volume,
        total_volume=total_volume,
        simtrade=simtrade,
        pct_chg=pct_chg,
        price_chg=price_chg,
        datetime=dt,
    )


def _record(proxy, sdk_tick, epoch: int = 3) -> dict:
    normalized = proxy.normalize_stock_tick(sdk_tick, epoch)
    # Align updated_at with event timestamp for deterministic freshness tests.
    normalized["updated_at"] = normalized["timestamp"]
    with proxy._state_lock:
        proxy.record_stock_tick(sdk_tick.code, normalized)
    return normalized


def test_t_a1_premarket_simtrade_excluded_then_real_trade_served(monkeypatch):
    """T-A1: Pre-market simtrade tick returns no_tick + simtrade_only=True; real trade restores quotes."""
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "watch_orderbook_symbols", lambda *_a, **_k: [])
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_a, **_k: None)
    proxy.connected = True
    proxy._process_poisoned = False
    proxy._session_epoch = 3

    premarket = datetime(2026, 12, 8, 8, 59, 50, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, premarket)
    _record(proxy, _sdk_tick("3211", premarket, 170.0, simtrade=True), epoch=3)

    assert proxy.get_snapshot("3211") is None

    batch = proxy.batch_quotes(proxy.BatchRequest(symbols=["3211", "9999"]))
    assert batch["status"] == "empty"
    assert batch["errors"]["3211"]["status"] == "no_tick"
    assert batch["errors"]["3211"]["simtrade_only"] is True
    assert batch["errors"]["9999"]["status"] == "no_tick"
    assert batch["errors"]["9999"]["simtrade_only"] is False

    with pytest.raises(proxy.HTTPException) as exc_info:
        proxy.quote("3211")
    assert exc_info.value.status_code == 503
    assert exc_info.value.detail["status"] == "no_tick"
    assert exc_info.value.detail["simtrade_only"] is True

    # Real trade at 09:00:01 -> get_snapshot and /quotes serve the real trade price.
    open_trade = datetime(2026, 12, 8, 9, 0, 1, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, open_trade)
    _record(proxy, _sdk_tick("3211", open_trade, 176.0, simtrade=False), epoch=3)

    snap = proxy.get_snapshot("3211")
    assert snap is not None
    assert snap["price"] == 176.0
    batch_after = proxy.batch_quotes(proxy.BatchRequest(symbols=["3211"]))
    assert batch_after["status"] == "ok"
    assert batch_after["data"]["3211"]["price"] == 176.0

    # Later stale real trade + fresh simtrade -> stale_tick with simtrade_only=True.
    stabilization = datetime(2026, 12, 8, 9, 5, 0, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, stabilization)
    _record(proxy, _sdk_tick("3211", stabilization, 168.0, simtrade=True), epoch=3)
    batch_stale = proxy.batch_quotes(proxy.BatchRequest(symbols=["3211"]))
    assert batch_stale["errors"]["3211"]["status"] == "stale_tick"
    assert batch_stale["errors"]["3211"]["simtrade_only"] is True


def test_t_a2_real_trade_not_overwritten_by_newer_simtrade(monkeypatch):
    """T-A2: Real trade 176.0 followed by simtrade 170.0 within 1.5s still serves 176.0."""
    proxy = _load_proxy_main()
    proxy.connected = True
    proxy._process_poisoned = False
    proxy._session_epoch = 3

    t_real = datetime(2026, 12, 8, 9, 1, 0, 0, tzinfo=proxy.TW_TZ)
    t_sim = datetime(2026, 12, 8, 9, 1, 0, 500_000, tzinfo=proxy.TW_TZ)
    t_now = datetime(2026, 12, 8, 9, 1, 0, 800_000, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, t_now)

    _record(proxy, _sdk_tick("3211", t_real, 176.0, simtrade=False), epoch=3)
    _record(proxy, _sdk_tick("3211", t_sim, 170.0, simtrade=True), epoch=3)

    snap = proxy.get_snapshot("3211")
    assert snap is not None
    assert snap["price"] == 176.0


def test_t_a3_trend_ignores_simtrade_fallback_and_price_buffer(monkeypatch):
    """T-A3: /trend skips snapshot fallback when only simtrade ticks exist, and on_tick keeps simtrade out of _price_buffer."""
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    proxy.connected = True
    proxy._process_poisoned = False
    proxy._session_epoch = 3

    t0 = datetime(2026, 12, 8, 8, 59, 50, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, t0)
    _record(proxy, _sdk_tick("3211", t0, 170.0, simtrade=True, pct_chg=-5.0), epoch=3)

    snap_calls: list[str] = []
    orig_get_snapshot = proxy.get_snapshot

    def spy_snapshot(sym: str):
        snap_calls.append(sym)
        return orig_get_snapshot(sym)

    monkeypatch.setattr(proxy, "get_snapshot", spy_snapshot)

    res = proxy.trend("3211")
    assert res["slope_5min"] == 0
    assert res["count"] == 0
    assert snap_calls == []

    # After a real trade arrives, /trend takes the snapshot fallback.
    t1 = datetime(2026, 12, 8, 9, 0, 1, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, t1)
    _record(proxy, _sdk_tick("3211", t1, 176.0, simtrade=False, pct_chg=2.5), epoch=3)
    res_real = proxy.trend("3211")
    assert snap_calls == ["3211"]
    assert res_real["slope_5min"] == 0.025


def test_t_a3_on_tick_callback_keeps_simtrade_out_of_price_buffer(monkeypatch):
    """Q1=B F4 _price_buffer: on_tick skips appending simtrade prices."""
    proxy = _load_proxy_main()
    callbacks: dict[str, object] = {}

    class FakeApi:
        def login(self, **_kwargs):
            return []

        def on_event(self, fn):
            callbacks["event"] = fn
            return fn

        def on_tick_stk_v1(self):
            def deco(fn):
                callbacks["tick"] = fn
                return fn
            return deco

        def on_bidask_stk_v1(self):
            def deco(fn):
                callbacks["bidask"] = fn
                return fn
            return deco

        def on_quote_v1(self):
            def deco(fn):
                return fn
            return deco

        def on_tick_fop_v1(self):
            def deco(fn):
                return fn
            return deco

    monkeypatch.setattr(proxy, "API_KEY", "k")
    monkeypatch.setattr(proxy, "SECRET_KEY", "s")
    monkeypatch.setattr(proxy, "market_tickers_enabled", lambda: False)
    monkeypatch.setattr(proxy, "resubscribe_from_bar_store", lambda: [])
    import sys
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=lambda **_kw: FakeApi()))
    proxy.init_shioaji()

    on_tick = callbacks["tick"]
    now = proxy.get_tw_now()
    on_tick("TSE", _sdk_tick("3211", now, 170.0, simtrade=True))
    assert list(proxy._price_buffer["3211"]) == []
    assert "3211" not in proxy.last_trade_ticks

    on_tick("TSE", _sdk_tick("3211", now, 176.0, simtrade=False))
    assert len(proxy._price_buffer["3211"]) == 1
    assert proxy._price_buffer["3211"][0][1] == 176.0


def test_t_a4_orderbook_and_confirmation_ignore_simtrade_ticks(monkeypatch):
    """T-A4 (Q1=B): Orderbook last_price falls back to book mid and confirmation ignores out-of-book simtrade."""
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 8, 13, 26, 10, tzinfo=proxy.TW_TZ)
    old = (now - timedelta(seconds=20)).isoformat()
    _set_clock(proxy, monkeypatch, now)
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    proxy._session_epoch = 7
    proxy.api = object()
    proxy.bidask_subscribed.add("3004")
    proxy.last_bidasks["3004"] = {
        "symbol": "3004",
        "price": 100.25,
        "bid_prices": [100.0, 99.9, 99.8, 99.7, 99.6],
        "bid_volumes": [4, 3, 2, 1, 1],
        "ask_prices": [100.5, 100.6, 100.7, 100.8, 100.9],
        "ask_volumes": [5, 2, 2, 1, 1],
        "timestamp": old,
        "updated_at": old,
        "confirmed_at": old,
        "session_epoch": 7,
    }
    # Alive market heartbeat via another symbol.
    proxy.last_ticks["0050"] = {
        "price": 200.0, "timestamp": now.isoformat(), "updated_at": now.isoformat(), "session_epoch": 7,
    }

    # Feed an out-of-book simtrade tick (110.0 > ask 100.5) within 10 seconds.
    _record(proxy, _sdk_tick("3004", now - timedelta(seconds=1), 110.0, simtrade=True), epoch=7)

    confirmed_at, mode = proxy.orderbook_effective_confirmation(proxy.last_bidasks["3004"], "3004", "board_lot")
    assert confirmed_at is not None
    assert mode == "quote_session_static_book"

    status_code, payload = proxy._orderbook_payload("3004", refresh=False)
    assert status_code == 200
    assert payload["price"] == 100.25
    assert payload["price_source"] == "streaming_bidask_mid"

    # Real trade within 10s updates orderbook price and disagreement guard.
    _record(proxy, _sdk_tick("3004", now - timedelta(seconds=1), 100.5, simtrade=False), epoch=7)
    status_code, payload_real = proxy._orderbook_payload("3004", refresh=False)
    assert status_code == 200
    assert payload_real["price"] == 100.5
    assert payload_real["price_source"] == "streaming_tick"


def test_t_a5_stop_latch_ignores_simtrade_and_latches_real_trade(monkeypatch):
    """T-A5 (Q2=A): Simtrade price <= stop never latches; subsequent real trade <= stop latches once."""
    proxy = _load_proxy_main()
    proxy.stop_watches.clear()
    proxy.stop_breaches.clear()
    dispatched: list[dict] = []
    monkeypatch.setattr(proxy._stop_breach_dispatch_executor, "submit", lambda fn, payload: dispatched.append(payload))
    proxy.stop_watches["4541"] = {
        "intent_key": "1:4541:2026-12-08:2000:72.8000:full_sell",
        "account_id": 1,
        "symbol": "4541",
        "entry_date": "2026-12-08",
        "requested_shares": 2000,
        "stop_price": 72.8,
        "stop_version": "72.8000",
        "expires_at_epoch": proxy.time.time() + 60,
    }

    sim_tick = {
        "price": 70.0,
        "timestamp": "2026-12-08T13:26:01+08:00",
        "updated_at": "2026-12-08T13:26:01+08:00",
        "session_epoch": 7,
        "simtrade": True,
    }
    assert proxy._latch_stop_breach("4541", sim_tick) is None
    assert proxy.stop_breaches == {}
    assert dispatched == []

    real_tick = {
        "price": 72.5,
        "timestamp": "2026-12-08T13:30:00+08:00",
        "updated_at": "2026-12-08T13:30:00+08:00",
        "session_epoch": 7,
        "simtrade": False,
    }
    breached = proxy._latch_stop_breach("4541", real_tick)
    assert breached is not None
    assert breached["trigger_price"] == 72.5
    assert len(dispatched) == 1


def test_t_a6_liveness_heartbeat_and_health_keep_simtrade_ticks(monkeypatch):
    """T-A6: Stream liveness (heartbeat age, _last_symbol_callback, /health cached_ticks) still counts simtrade ticks."""
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 8, 8, 59, 50, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, now)
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._session_epoch = 4
    proxy.subscribed.add("3211")

    _record(proxy, _sdk_tick("3211", now, 170.0, simtrade=True), epoch=4)

    hb = proxy.quote_stream_heartbeat_age_ms()
    assert hb is not None and 0 <= hb <= 1000
    last_cb_ts, last_cb_epoch = proxy._last_symbol_callback("3211")
    assert last_cb_ts is not None and last_cb_epoch == 4

    health = proxy.health()
    assert health["cached_ticks"] == 1
    assert "precondition_retries" in health["bar_store"]
    assert health["bar_store"]["precondition_retries"] == 0


def test_display_quotes_and_market_risk_ignore_simtrade(monkeypatch):
    """Q1=B: /display-quotes and /market-risk ignore simtrade ticks."""
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "watch_orderbook_symbols", lambda *_a, **_k: [])
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_a, **_k: None)
    now = datetime(2026, 12, 8, 9, 2, 0, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, now)
    proxy.connected = True
    proxy._process_poisoned = False
    proxy._session_epoch = 5

    _record(proxy, _sdk_tick("0050", now, 180.0, simtrade=True, pct_chg=-4.0), epoch=5)
    _record(proxy, _sdk_tick("2330", now, 950.0, simtrade=True, pct_chg=-5.0), epoch=5)

    disp = proxy.display_quotes(proxy.BatchRequest(symbols=["2330", "0050"]))
    assert disp["data"] == {}

    mr = proxy.market_risk()
    assert mr["status"] == "error"
    assert mr["risk_level"] == "unknown"

    # Real trade restores both endpoints.
    _record(proxy, _sdk_tick("0050", now, 200.0, simtrade=False, pct_chg=-2.2), epoch=5)
    _record(proxy, _sdk_tick("2330", now, 1000.0, simtrade=False, pct_chg=1.0), epoch=5)

    disp2 = proxy.display_quotes(proxy.BatchRequest(symbols=["2330"]))
    assert disp2["data"]["2330"]["price"] == 1000.0
    mr2 = proxy.market_risk()
    assert mr2["status"] == "ok"
    assert mr2["risk_level"] == "high"
