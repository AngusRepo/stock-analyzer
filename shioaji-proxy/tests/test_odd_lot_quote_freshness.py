"""Card #816: odd-lot tick subscription isolation, connection-alive freshness (60s),
single-symbol odd-lot book cap (600s), 12/21 diagnostic replay, and board-lot invariance."""

from __future__ import annotations

import importlib.util
import sys
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace


def _load_proxy_main():
    path = Path(__file__).resolve().parents[1] / "main.py"
    spec = importlib.util.spec_from_file_location("shioaji_proxy_odd_lot_freshness", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _setup_live_proxy(proxy, monkeypatch, now: datetime, epoch: int = 7):
    monkeypatch.setattr(proxy, "get_tw_now", lambda: now)
    proxy.api = object()
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    proxy._session_epoch = epoch
    monkeypatch.setattr(proxy, "watch_orderbook_symbols", lambda symbols, **_kwargs: list(symbols))


def _odd_book(symbol: str, ts: datetime, bid1: float, ask1: float, epoch: int = 7) -> dict:
    iso = ts.isoformat()
    return {
        "symbol": symbol,
        "bid_prices": [bid1, round(bid1 - 0.5, 2), round(bid1 - 1.0, 2), round(bid1 - 1.5, 2), round(bid1 - 2.0, 2)],
        "bid_volumes": [200, 300, 400, 500, 600],
        "ask_prices": [ask1, round(ask1 + 0.5, 2), round(ask1 + 1.0, 2), round(ask1 + 1.5, 2), round(ask1 + 2.0, 2)],
        "ask_volumes": [200, 300, 400, 500, 600],
        "price": (bid1 + ask1) / 2,
        "timestamp": iso,
        "updated_at": iso,
        "confirmed_at": iso,
        "intraday_odd": True,
        "lot_type": "odd_lot",
        "session_epoch": epoch,
    }


def _board_book(symbol: str, ts: datetime, bid1: float, ask1: float, epoch: int = 7) -> dict:
    iso = ts.isoformat()
    return {
        "symbol": symbol,
        "bid_prices": [bid1, round(bid1 - 0.5, 2)],
        "bid_volumes": [10, 10],
        "ask_prices": [ask1, round(ask1 + 0.5, 2)],
        "ask_volumes": [10, 10],
        "price": (bid1 + ask1) / 2,
        "timestamp": iso,
        "updated_at": iso,
        "confirmed_at": iso,
        "intraday_odd": False,
        "lot_type": "board_lot",
        "session_epoch": epoch,
    }


def _sdk_tick(symbol: str, ts: datetime, price: float, *, intraday_odd: bool = False, simtrade: bool = False):
    return SimpleNamespace(
        code=symbol,
        close=price,
        volume=10,
        total_volume=100,
        datetime=ts.replace(tzinfo=None),
        simtrade=simtrade,
        intraday_odd=intraday_odd,
    )


def test_rule1_odd_lot_subscribes_odd_ticks_without_polluting_board_lot_state(monkeypatch):
    proxy = _load_proxy_main()
    calls: list[tuple[str, bool]] = []

    class Quote:
        def subscribe(self, _contract, quote_type, version, intraday_odd=False):
            calls.append((quote_type, intraday_odd))

        def unsubscribe(self, _contract, quote_type, version, intraday_odd=False):
            calls.append((f"unsub:{quote_type}", intraday_odd))

    proxy.api = SimpleNamespace(
        Contracts=SimpleNamespace(Stocks=SimpleNamespace(get=lambda _sym: object())),
        quote=Quote(),
    )
    proxy.connected = True
    proxy._quote_session_up = True
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    monkeypatch.setitem(
        sys.modules,
        "shioaji",
        SimpleNamespace(constant=SimpleNamespace(
            QuoteType=SimpleNamespace(Tick="tick", BidAsk="bidask"),
            QuoteVersion=SimpleNamespace(v1="v1"),
        )),
    )

    assert proxy.subscribe_symbol("6199", lot_type="odd_lot") is True
    assert ("tick", True) in calls
    assert ("bidask", True) in calls
    assert "6199" in proxy.odd_tick_subscribed
    assert "6199" in proxy.odd_bidask_subscribed
    # Board-lot tick stores and kbar subscription timestamp must remain untouched.
    assert "6199" not in proxy.subscribed
    assert "6199" not in proxy.tick_subscribed_at
    assert "6199" not in proxy.bidask_subscribed

    # Second subscribe is idempotent for odd-lot tick.
    assert proxy.subscribe_symbol("6199", lot_type="odd_lot", force_bidask=True) is True
    assert calls.count(("tick", True)) == 1


def test_rule1_odd_lot_tick_callback_isolated_from_board_lot_stores_and_stop_latch(monkeypatch):
    proxy = _load_proxy_main()
    callbacks: dict[str, object] = {}

    class FakeApi:
        def login(self, **_kw):
            return [object()]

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
            return lambda fn: fn

        def on_tick_fop_v1(self):
            return lambda fn: fn

    monkeypatch.setattr(proxy, "API_KEY", "k")
    monkeypatch.setattr(proxy, "SECRET_KEY", "s")
    monkeypatch.setattr(proxy, "market_tickers_enabled", lambda: False)
    monkeypatch.setattr(proxy, "resubscribe_from_bar_store", lambda: [])
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=lambda **_kw: FakeApi()))
    proxy.init_shioaji()

    proxy.stop_watches["6199"] = {
        "intent_key": "1:6199:2026-12-21:1000:50.0000:full_sell",
        "account_id": 1,
        "symbol": "6199",
        "entry_date": "2026-12-21",
        "requested_shares": 1000,
        "stop_price": 50.0,
        "stop_version": "50.0000",
        "expires_at_epoch": proxy.time.time() + 60,
    }
    on_tick = callbacks["tick"]
    now = datetime(2026, 12, 21, 10, 0, 0, tzinfo=proxy.TW_TZ)

    # Odd-lot simtrade tick goes to last_odd_ticks (liveness) only, never last_odd_trade_ticks.
    on_tick("TSE", _sdk_tick("6199", now, 45.0, intraday_odd=True, simtrade=True))
    assert "6199" in proxy.last_odd_ticks
    assert "6199" not in proxy.last_odd_trade_ticks
    assert proxy.simtrade_odd_ticks_excluded["6199"] == 1

    # Odd-lot real trade tick goes to last_odd_trade_ticks, NEVER board-lot stores, minute bars, or stop latch.
    on_tick("TSE", _sdk_tick("6199", now, 48.0, intraday_odd=True, simtrade=False))
    assert proxy.last_odd_trade_ticks["6199"]["price"] == 48.0
    assert "6199" not in proxy.last_ticks
    assert "6199" not in proxy.last_trade_ticks
    assert len(proxy.minute_bars["6199"]) == 0
    assert len(proxy._price_buffer["6199"]) == 0
    assert proxy.stop_breaches == {}


def test_rule1_odd_lot_book_compares_against_odd_lot_tick_never_board_lot_tick(monkeypatch):
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 21, 9, 31, 7, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=7)

    book_ts = now - timedelta(seconds=12)
    proxy.odd_bidask_subscribed.add("1216")
    proxy.last_odd_bidasks["1216"] = _odd_book("1216", book_ts, bid1=78.5, ask1=79.0, epoch=7)
    # Alive heartbeat from another stream.
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0, "timestamp": now.isoformat(), "updated_at": now.isoformat(), "session_epoch": 7,
    }
    # Board-lot trade tick is OUTSIDE odd-lot [78.5, 79.0] -> must NOT reject odd-lot book!
    proxy.last_trade_ticks["1216"] = {
        "symbol": "1216", "price": 79.5, "timestamp": (now - timedelta(seconds=2)).isoformat(),
        "updated_at": (now - timedelta(seconds=2)).isoformat(), "session_epoch": 7,
    }

    status_code, payload = proxy._orderbook_payload("1216", lot_type="odd_lot", refresh=False)
    assert status_code == 200
    assert payload["confirmation_mode"] == "quote_session_static_book"
    assert payload["price_source"] == "streaming_bidask_mid"

    # Odd-lot trade tick INSIDE [78.5, 79.0] -> passes and serves odd-lot trade price.
    proxy.last_odd_trade_ticks["1216"] = {
        "symbol": "1216", "price": 78.8, "timestamp": (now - timedelta(seconds=2)).isoformat(),
        "updated_at": (now - timedelta(seconds=2)).isoformat(), "session_epoch": 7,
        "intraday_odd": True, "lot_type": "odd_lot",
    }
    status_code, payload = proxy._orderbook_payload("1216", lot_type="odd_lot", refresh=False)
    assert status_code == 200
    assert payload["price"] == 78.8
    assert payload["price_source"] == "streaming_tick"

    # Odd-lot trade tick OUTSIDE [78.5, 79.0] -> MUST fail stream_book_price_disagrees_with_tick!
    proxy.last_odd_trade_ticks["1216"]["price"] = 79.5
    status_code, stale = proxy._orderbook_payload("1216", lot_type="odd_lot", refresh=False)
    assert status_code == 503
    assert stale["status"] == "stale_depth"
    assert stale["confirmation_mode"] == "stream_book_price_disagrees_with_tick"


def test_rule2_and_rule3_aged_odd_lot_passes_with_live_connection_and_fails_when_dead_or_over_600s(monkeypatch):
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 24, 10, 30, 0, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=9)

    proxy.odd_bidask_subscribed.add("6199")

    # (a) 300s and 502s aged single illiquid odd-lot book PASSES when a round-lot update proves connection alive (<=60s).
    for age_s in (300, 502, 600):
        proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=age_s), bid1=44.0, ask1=44.5, epoch=9)
        proxy.last_bidasks.clear()
        proxy.last_ticks.clear()
        proxy.last_odd_ticks.clear()
        # Only 1 odd-lot held; round-lot book update on 0050 25s ago keeps connection alive (M1-c limitation).
        proxy.last_bidasks["0050"] = _board_book("0050", now - timedelta(seconds=25), bid1=195.0, ask1=195.5, epoch=9)
        status_code, payload = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert status_code == 200, f"age={age_s}s should pass when round-lot stream alive"
        assert payload["confirmation_mode"] == "quote_session_static_book"
        assert payload["odd_lot_connection_alive"] is True
        assert payload["stream_activity_age_ms"] == 25_000
        assert payload["source_age_ms"] == age_s * 1000

    # (b) Alive via another odd-lot stock's update within 60s.
    proxy.last_bidasks.clear()
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=400), bid1=44.0, ask1=44.5, epoch=9)
    proxy.last_odd_bidasks["3293"] = _odd_book("3293", now - timedelta(seconds=27), bid1=800.0, ask1=802.0, epoch=9)
    status_code, payload = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert status_code == 200
    assert payload["odd_lot_connection_alive"] is True

    # (c) Alive via an odd-lot tick callback within 60s.
    proxy.last_odd_bidasks.pop("3293", None)
    proxy.last_odd_ticks["3293"] = {
        "symbol": "3293", "price": 801.0,
        "timestamp": (now - timedelta(seconds=15)).isoformat(),
        "updated_at": (now - timedelta(seconds=15)).isoformat(),
        "session_epoch": 9, "intraday_odd": True, "lot_type": "odd_lot",
    }
    status_code, payload = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert status_code == 200
    assert payload["stream_heartbeat_age_ms"] == 15_000

    # (d) Rule ③: book aged 601s (>600s cap) FAILS even when stream heartbeat is fresh (50ms)!
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=601), bid1=44.0, ask1=44.5, epoch=9)
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": (now - timedelta(milliseconds=50)).isoformat(),
        "updated_at": (now - timedelta(milliseconds=50)).isoformat(),
        "session_epoch": 9,
    }
    status_code, payload = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert status_code == 503
    assert payload["status"] == "stale_depth"
    assert payload["confirmation_mode"] == "odd_lot_book_max_age_exceeded"

    # (e) Rule ②: book aged 90s FAILS when ALL streams are silent >60s (61s).
    proxy.last_odd_ticks.clear()
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=90), bid1=44.0, ask1=44.5, epoch=9)
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": (now - timedelta(seconds=61)).isoformat(),
        "updated_at": (now - timedelta(seconds=61)).isoformat(),
        "session_epoch": 9,
    }
    status_code, payload = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert status_code == 503
    assert payload["confirmation_mode"] == "stream_heartbeat_stale"
    assert payload["odd_lot_connection_alive"] is False


def test_rule2_and_rule3_configurable_via_env_and_request_params(monkeypatch):
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 24, 11, 0, 0, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=11)

    proxy.odd_bidask_subscribed.add("6199")
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=150), bid1=44.0, ask1=44.5, epoch=11)
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": (now - timedelta(seconds=25)).isoformat(),
        "updated_at": (now - timedelta(seconds=25)).isoformat(),
        "session_epoch": 11,
    }

    # Request param tightening odd_lot_book_max_age_ms to 120s rejects 150s book.
    try:
        proxy.batch_orderbooks(proxy.BatchRequest(
            symbols=["6199"], lot_type="odd_lot", odd_lot_book_max_age_ms=120_000,
        ))
        assert False, "150s odd-lot book must fail when odd_lot_book_max_age_ms=120000"
    except proxy.HTTPException as exc:
        assert exc.status_code == 503
        assert exc.detail["errors"]["6199"]["confirmation_mode"] == "odd_lot_book_max_age_exceeded"

    # Request param tightening odd_lot_connection_alive_max_age_ms to 20s rejects 25s heartbeat.
    try:
        proxy.batch_orderbooks(proxy.BatchRequest(
            symbols=["6199"], lot_type="odd_lot", odd_lot_connection_alive_max_age_ms=20_000,
        ))
        assert False, "25s heartbeat must fail when odd_lot_connection_alive_max_age_ms=20000"
    except proxy.HTTPException as exc:
        assert exc.status_code == 503
        assert exc.detail["errors"]["6199"]["confirmation_mode"] == "stream_heartbeat_stale"

    # Env vars configure defaults when request params are omitted.
    monkeypatch.setenv("SHIOAJI_ODD_LOT_BOOK_MAX_AGE_MS", "180000")
    monkeypatch.setenv("SHIOAJI_ODD_LOT_CONNECTION_ALIVE_MAX_AGE_MS", "30000")
    res = proxy.batch_orderbooks(proxy.BatchRequest(symbols=["6199"], lot_type="odd_lot"))
    assert res["status"] == "ok"
    assert res["odd_lot_book_max_age_ms"] == 180_000
    assert res["odd_lot_connection_alive_max_age_ms"] == 30_000
    assert res["data"]["6199"]["static_source_max_age_ms"] == 180_000


def test_replay_dec21_diagnostic_events_now_pass_and_board_lot_remains_unchanged(monkeypatch):
    """Replay actual 2026-12-21 M1-c diagnostic timestamps/ages (6199: 10.2s/36.4s, 1216: 11.8s/22.4s)
    where board-lot ticks previously triggered false stream_book_price_disagrees_with_tick 503s."""
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 21, 9, 41, 12, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=3)

    # Exact 12/21 diagnostic ages: 6199 source_age=36_377ms, 1216 source_age=22_424ms, heartbeat=27ms.
    for sym, age_ms, bid1, ask1, board_tick in (
        ("6199", 36_377, 44.20, 44.40, 44.60),  # board-lot trade above odd-lot ask1
        ("1216", 22_424, 78.60, 78.90, 78.30),  # board-lot trade below odd-lot bid1
        ("2412", 41_900, 123.0, 123.5, 124.0),  # 12/22 max blocked age 41.9s
    ):
        proxy.odd_bidask_subscribed.add(sym)
        proxy.last_odd_bidasks[sym] = _odd_book(sym, now - timedelta(milliseconds=age_ms), bid1, ask1, epoch=3)
        proxy.last_trade_ticks[sym] = {
            "symbol": sym, "price": board_tick,
            "timestamp": (now - timedelta(seconds=1)).isoformat(),
            "updated_at": (now - timedelta(seconds=1)).isoformat(),
            "session_epoch": 3,
        }
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": (now - timedelta(milliseconds=27)).isoformat(),
        "updated_at": (now - timedelta(milliseconds=27)).isoformat(),
        "session_epoch": 3,
    }

    res = proxy.batch_orderbooks(proxy.BatchRequest(symbols=["6199", "1216", "2412"], lot_type="odd_lot"))
    assert res["status"] == "ok"
    assert res["count"] == 3
    for sym in ("6199", "1216", "2412"):
        assert res["data"][sym]["confirmation_mode"] == "quote_session_static_book"
        assert res["data"][sym]["odd_lot_connection_alive"] is True

    # Board-lot rules remain 100% unchanged: 11s heartbeat STILL fails board-lot static book!
    proxy.bidask_subscribed.add("1216")
    proxy.last_bidasks["1216"] = _board_book("1216", now - timedelta(seconds=20), 78.60, 78.90, epoch=3)
    proxy.last_ticks["0050"]["timestamp"] = (now - timedelta(seconds=11)).isoformat()
    proxy.last_ticks["0050"]["updated_at"] = (now - timedelta(seconds=11)).isoformat()
    proxy.last_odd_bidasks.clear()
    status_code, board_diag = proxy._orderbook_payload("1216", lot_type="board_lot", refresh=False)
    assert status_code == 503
    assert board_diag["confirmation_mode"] == "stream_heartbeat_stale"
    assert board_diag["static_source_max_age_ms"] == 3_000
