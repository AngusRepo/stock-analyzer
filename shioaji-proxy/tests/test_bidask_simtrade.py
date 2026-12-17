from __future__ import annotations

import importlib.util
import inspect
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_proxy_main():
    path = Path(__file__).resolve().parents[1] / "main.py"
    spec = importlib.util.spec_from_file_location("shioaji_proxy_bidask_simtrade", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _set_clock(proxy, monkeypatch, dt: datetime) -> None:
    monkeypatch.setattr(proxy, "get_tw_now", lambda: dt)


def _bidask_entry(
    symbol: str,
    dt: datetime,
    *,
    bid1: float = 100.0,
    ask1: float = 100.5,
    simtrade: bool = False,
    lot_type: str = "board_lot",
    epoch: int = 3,
) -> dict:
    iso = dt.isoformat()
    return {
        "symbol": symbol,
        "bid_prices": [bid1, bid1 - 0.5, bid1 - 1.0, bid1 - 1.5, bid1 - 2.0],
        "bid_volumes": [10, 10, 10, 10, 10],
        "ask_prices": [ask1, ask1 + 0.5, ask1 + 1.0, ask1 + 1.5, ask1 + 2.0],
        "ask_volumes": [10, 10, 10, 10, 10],
        "price": (bid1 + ask1) / 2.0,
        "timestamp": iso,
        "updated_at": iso,
        "confirmed_at": iso,
        "simtrade": simtrade,
        "intraday_odd": lot_type == "odd_lot",
        "lot_type": lot_type,
        "session_epoch": epoch,
    }


def _record_bidask(proxy, entry: dict) -> None:
    with proxy._state_lock:
        proxy.record_stock_bidask(entry["symbol"], entry, entry["lot_type"])
        stat = proxy._stats_store(entry["lot_type"]).setdefault(entry["symbol"], {"event_count": 0})
        stat["event_count"] = int(stat.get("event_count") or 0) + 1
        stat["last_event_at"] = entry["updated_at"]
        stat["last_source_time"] = entry["timestamp"]
        stat["bid_levels"] = len(entry["bid_prices"])
        stat["ask_levels"] = len(entry["ask_prices"])


def _init_connected(proxy, *, epoch: int = 3) -> None:
    proxy.api = SimpleNamespace()
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    proxy._session_epoch = epoch
    proxy._watchdog_thread = SimpleNamespace(is_alive=lambda: True)


def test_write_split_on_bidask_callback_board_and_odd(monkeypatch):
    """SPEC §2.5 (1): simtrade BidAsk goes to liveness store only and increments counter; non-simtrade goes to both."""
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

    import sys

    monkeypatch.setattr(proxy, "API_KEY", "k")
    monkeypatch.setattr(proxy, "SECRET_KEY", "s")
    monkeypatch.setattr(proxy, "market_tickers_enabled", lambda: False)
    monkeypatch.setattr(proxy, "resubscribe_from_bar_store", lambda: [])
    monkeypatch.setattr(proxy, "register_market_callbacks", lambda *_a, **_k: None)
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=lambda **_kw: FakeApi()))
    proxy.init_shioaji()
    assert "bidask" in callbacks
    on_bidask = callbacks["bidask"]

    now = datetime(2026, 12, 15, 8, 45, 0, tzinfo=proxy.TW_TZ)
    sim_ba = SimpleNamespace(
        code="2330",
        intraday_odd=False,
        simtrade=True,
        bid_price=[999.0, 998.0, 997.0, 996.0, 995.0],
        bid_volume=[5, 5, 5, 5, 5],
        ask_price=[1000.0, 1001.0, 1002.0, 1003.0, 1004.0],
        ask_volume=[5, 5, 5, 5, 5],
        datetime=now,
    )
    on_bidask("TSE", sim_ba)

    assert "2330" in proxy.bidask_events
    assert proxy.bidask_events["2330"]["simtrade"] is True
    assert "2330" not in proxy.last_bidasks
    assert proxy.simtrade_bidasks_excluded["board_lot:2330"] == 1
    assert proxy.bidask_stats["2330"]["event_count"] == 1

    # Odd-lot simtrade
    odd_sim = SimpleNamespace(
        code="2330",
        intraday_odd=True,
        simtrade=True,
        bid_price=[999.0],
        bid_volume=[50],
        ask_price=[1000.0],
        ask_volume=[50],
        datetime=now,
    )
    on_bidask("TSE", odd_sim)
    assert "2330" in proxy.odd_bidask_events
    assert "2330" not in proxy.last_odd_bidasks
    assert proxy.simtrade_bidasks_excluded["odd_lot:2330"] == 1

    # Real non-simtrade BidAsk writes to both liveness and price store without incrementing counter
    real_ba = SimpleNamespace(
        code="2330",
        intraday_odd=False,
        simtrade=False,
        bid_price=[1000.0, 999.0, 998.0, 997.0, 996.0],
        bid_volume=[10, 10, 10, 10, 10],
        ask_price=[1005.0, 1006.0, 1007.0, 1008.0, 1009.0],
        ask_volume=[10, 10, 10, 10, 10],
        datetime=datetime(2026, 12, 15, 9, 0, 1, tzinfo=proxy.TW_TZ),
    )
    on_bidask("TSE", real_ba)
    assert proxy.bidask_events["2330"]["simtrade"] is False
    assert "2330" in proxy.last_bidasks
    assert proxy.last_bidasks["2330"]["price"] == 1002.5
    assert proxy.simtrade_bidasks_excluded["board_lot:2330"] == 1


def test_premarket_0830_simtrade_only_preserves_liveness_heartbeat_watchdog_health(monkeypatch):
    """SPEC §2.5 (2): 08:30 simtrade-only -> 503 simtrade_only; heartbeat, watchdog, /health execution_ready intact."""
    proxy = _load_proxy_main()
    _init_connected(proxy, epoch=3)
    monkeypatch.setattr(proxy, "verify_token", lambda _t: None)

    t0 = datetime(2026, 12, 15, 8, 56, 0, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, t0)
    proxy.subscribed.add("2330")
    proxy.bidask_subscribed.add("2330")
    proxy.last_ticks["2330"] = {
        "symbol": "2330",
        "price": 1000.0,
        "timestamp": t0.isoformat(),
        "updated_at": t0.isoformat(),
        "simtrade": True,
        "session_epoch": 3,
    }
    proxy.watch_orderbook_symbols(["2330"], lot_type="board_lot")

    _record_bidask(proxy, _bidask_entry("2330", t0, bid1=995.0, ask1=1000.0, simtrade=True, epoch=3))

    # Heartbeat must see the simtrade BidAsk event even if last_ticks were empty (kills M2).
    proxy.last_ticks.clear()
    hb_age = proxy.quote_stream_heartbeat_age_ms()
    assert hb_age is not None and hb_age <= 1_000

    # _last_symbol_callback sees the liveness BidAsk event
    with proxy._state_lock:
        cb_at, cb_ep = proxy._last_symbol_callback("2330")
    assert cb_at == t0 and cb_ep == 3

    # _watchdog_once MUST NOT trigger resubscribe / recovery (kills M3).
    recover_calls: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        proxy,
        "recover_orderbook_symbol",
        lambda sym, reason, lot="board_lot": recover_calls.append((sym, reason, lot)),
    )
    monkeypatch.setattr(
        proxy,
        "recover_orderbook_symbol_async",
        lambda sym, reason, lot="board_lot": recover_calls.append((sym, reason, lot)),
    )
    proxy._watchdog_once()
    assert recover_calls == [], f"watchdog must not recover during premarket simtrade: {recover_calls}"

    # _market_subscription_block_reason treats simtrade BidAsk as confirmed depth
    proxy.subscribed.add(proxy.market_risk_proxy_symbol())
    proxy.watch_orderbook_symbols([proxy.market_risk_proxy_symbol()], lot_type="board_lot")
    _record_bidask(
        proxy,
        _bidask_entry(proxy.market_risk_proxy_symbol(), t0, simtrade=True, epoch=3),
    )
    assert proxy._market_subscription_block_reason() is None

    # /health execution_ready stays True when ticks + liveness BidAsk are fresh
    proxy.last_ticks["2330"] = {
        "symbol": "2330",
        "price": 1000.0,
        "timestamp": t0.isoformat(),
        "updated_at": t0.isoformat(),
        "simtrade": True,
        "session_epoch": 3,
    }
    health_payload = proxy.health()
    assert health_payload["execution_ready"] is True
    assert health_payload["orderbook_watch"]["fresh_bidasks"] >= 1
    assert health_payload["simtrade_bidasks_excluded_total"]["board_lot"] == 2
    assert health_payload["simtrade_bidask_symbols"] == 2
    assert health_payload["simtrade_active_symbols"] == 2

    # /orderbook returns 503 simtrade_only and does NOT call recover_orderbook_symbol_async (kills M1, M5)
    with pytest.raises(proxy.HTTPException) as exc:
        proxy.orderbook("2330")
    assert exc.value.status_code == 503
    detail = exc.value.detail
    assert detail["status"] == "simtrade_only"
    assert detail["simtrade_only"] is True
    assert detail["simtrade_active"] is True
    assert detail["simtrade_bidasks_excluded"] == 1
    assert detail["liveness_updated_at"] == t0.isoformat()
    assert detail["received_at"] == t0.isoformat()
    assert recover_calls == []


def test_intraday_stabilization_simtrade_active_blocks_stale_book_and_recovers_cleanly(monkeypatch):
    """SPEC §2.5 (3): real depth -> simtrade -> 503 simtrade_active (no old book, no recovery) -> real depth -> 200."""
    proxy = _load_proxy_main()
    _init_connected(proxy, epoch=5)
    monkeypatch.setattr(proxy, "verify_token", lambda _t: None)
    recover_calls: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        proxy,
        "recover_orderbook_symbol_async",
        lambda sym, reason, lot="board_lot": recover_calls.append((sym, reason, lot)),
    )

    t1 = datetime(2026, 12, 15, 10, 15, 0, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, t1)
    proxy.subscribed.add("2330")
    proxy.bidask_subscribed.add("2330")
    _record_bidask(proxy, _bidask_entry("2330", t1, bid1=1000.0, ask1=1005.0, simtrade=False, epoch=5))

    ok1 = proxy.orderbook("2330")
    assert ok1["status"] == "ok"
    assert ok1["price"] == 1002.5
    assert ok1["price_source"] == "streaming_bidask_mid"
    assert ok1["simtrade_bidasks_excluded"] == 0

    # 30 seconds later: symbol enters 2-minute stabilization auction; simtrade BidAsk arrives.
    # Global heartbeat stays fresh (from this simtrade event), so without simtrade_active check
    # quote_session_static_book would wrongly serve the pre-halt book (kills M4!).
    t2 = t1 + timedelta(seconds=30)
    _set_clock(proxy, monkeypatch, t2)
    _record_bidask(proxy, _bidask_entry("2330", t2, bid1=960.0, ask1=965.0, simtrade=True, epoch=5))

    with pytest.raises(proxy.HTTPException) as exc:
        proxy.orderbook("2330")
    assert exc.value.status_code == 503
    detail = exc.value.detail
    assert detail["status"] == "simtrade_active"
    assert detail["simtrade_active"] is True
    assert detail["simtrade_only"] is False
    assert detail["simtrade_bidasks_excluded"] == 1
    assert detail["liveness_updated_at"] == t2.isoformat()
    assert recover_calls == [], f"must not trigger recovery during simtrade_active: {recover_calls}"

    # Stabilization ends: real BidAsk arrives -> 200 OK with fresh price and cumulative counter = 1.
    t3 = t2 + timedelta(seconds=120)
    _set_clock(proxy, monkeypatch, t3)
    _record_bidask(proxy, _bidask_entry("2330", t3, bid1=1010.0, ask1=1015.0, simtrade=False, epoch=5))

    ok2 = proxy.orderbook("2330")
    assert ok2["status"] == "ok"
    assert ok2["price"] == 1012.5
    assert ok2["price_source"] == "streaming_bidask_mid"
    assert ok2["simtrade_bidasks_excluded"] == 1
    assert proxy.health()["simtrade_active_symbols"] == 0
    assert proxy.health()["simtrade_bidasks_excluded_total"]["board_lot"] == 1


def test_batch_orderbooks_mixed_and_odd_lot_parity(monkeypatch):
    """SPEC §2.5 (4) & (5): /orderbooks batch separates healthy vs simtrade symbols for both board_lot and odd_lot."""
    proxy = _load_proxy_main()
    _init_connected(proxy, epoch=7)
    monkeypatch.setattr(proxy, "verify_token", lambda _t: None)
    recover_calls: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        proxy,
        "recover_orderbook_symbol_async",
        lambda sym, reason, lot="board_lot": recover_calls.append((sym, reason, lot)),
    )

    t0 = datetime(2026, 12, 15, 10, 30, 0, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, t0)

    for lot_type, sub_set in (("board_lot", proxy.bidask_subscribed), ("odd_lot", proxy.odd_bidask_subscribed)):
        sub_set.update({"2330", "2317"})
        _record_bidask(proxy, _bidask_entry("2330", t0, bid1=1000.0, ask1=1005.0, simtrade=False, lot_type=lot_type, epoch=7))
        _record_bidask(proxy, _bidask_entry("2317", t0, bid1=200.0, ask1=201.0, simtrade=False, lot_type=lot_type, epoch=7))
        # 2317 enters simtrade stabilization
        _record_bidask(proxy, _bidask_entry("2317", t0 + timedelta(seconds=1), bid1=190.0, ask1=191.0, simtrade=True, lot_type=lot_type, epoch=7))

        res = proxy.batch_orderbooks(proxy.BatchRequest(symbols=["2330", "2317"], lot_type=lot_type))
        assert res["status"] == "partial"
        assert "2330" in res["data"]
        assert res["data"]["2330"]["lot_type"] == lot_type
        assert "2317" not in res["data"]
        assert "2317" in res["errors"]
        assert res["errors"]["2317"]["status"] == "simtrade_active"
        assert res["errors"]["2317"]["simtrade_bidasks_excluded"] == 1
        assert res["errors"]["2317"]["liveness_updated_at"] == (t0 + timedelta(seconds=1)).isoformat()

    assert recover_calls == [], f"batch /orderbooks must not trigger recovery for simtrade symbols: {recover_calls}"
    h = proxy.health()
    assert h["simtrade_bidasks_excluded_total"] == {"board_lot": 1, "odd_lot": 1}
    assert h["simtrade_bidask_symbols"] == 1  # same symbol 2317 across both lots
    assert h["simtrade_active_symbols"] == 1


def test_health_fields_and_reset_preserves_counter(monkeypatch):
    """SPEC §2.5 (6) & (7): /health exposes 3 new fields; reset clears liveness stores while keeping counter."""
    proxy = _load_proxy_main()
    _init_connected(proxy, epoch=4)
    t0 = datetime(2026, 12, 15, 9, 10, 0, tzinfo=proxy.TW_TZ)
    _set_clock(proxy, monkeypatch, t0)

    _record_bidask(proxy, _bidask_entry("2330", t0, simtrade=True, lot_type="board_lot", epoch=4))
    _record_bidask(proxy, _bidask_entry("2454", t0, simtrade=True, lot_type="odd_lot", epoch=4))

    # Support both pre-#631 health() and post-#631 health(authorization=...)
    sig = inspect.signature(proxy.health)
    if "authorization" in sig.parameters:
        monkeypatch.setattr(proxy, "SERVICE_TOKEN", "secret-tok")
        monkeypatch.setattr(proxy, "ENVIRONMENT", "production")
        anon = proxy.health(authorization=None)
        for field in ("simtrade_bidasks_excluded_total", "simtrade_bidask_symbols", "simtrade_active_symbols"):
            assert field not in anon
        authed = proxy.health(authorization="Bearer secret-tok")
    else:
        authed = proxy.health()

    assert authed["simtrade_bidasks_excluded_total"] == {"board_lot": 1, "odd_lot": 1}
    assert authed["simtrade_bidask_symbols"] == 2
    assert authed["simtrade_active_symbols"] == 2

    # Reset clears liveness stores (bidask_events, odd_bidask_events) and price stores, but keeps counter (kills M6)
    monkeypatch.setattr(proxy, "_last_reconnect_attempt_at", 0.0)
    monkeypatch.setattr(proxy, "init_shioaji", lambda: None)
    monkeypatch.setattr(proxy, "watch_orderbook_symbols", lambda *_a, **_k: [])
    monkeypatch.setattr(proxy, "active_orderbook_watch_symbols", lambda *_a, **_k: [])
    proxy.reset_shioaji_connection("test_reset")

    assert proxy.bidask_events == {}
    assert proxy.odd_bidask_events == {}
    assert proxy.last_bidasks == {}
    assert proxy.last_odd_bidasks == {}
    assert proxy.simtrade_bidasks_excluded == {"board_lot:2330": 1, "odd_lot:2454": 1}
    after = proxy.health(authorization="Bearer secret-tok") if "authorization" in sig.parameters else proxy.health()
    assert after["simtrade_bidasks_excluded_total"] == {"board_lot": 1, "odd_lot": 1}
    assert after["simtrade_bidask_symbols"] == 2
    assert after["simtrade_active_symbols"] == 0
