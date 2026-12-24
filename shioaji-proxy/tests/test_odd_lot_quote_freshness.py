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
    # Board-lot trade tick is 5 ticks ABOVE odd-lot ask1 (79.0 -> 79.5 = 5 ticks <= default X=5):
    # (a) Odd-lot book comparison uses odd-lot ticks ONLY -> book still PASSES!
    # (b) F1 / SPEC Supplement #1: price uses 10s board-lot trade price FIRST (79.5) for stop-loss/TP/P9/NAV!
    proxy.last_trade_ticks["1216"] = {
        "symbol": "1216", "price": 79.5, "timestamp": (now - timedelta(seconds=2)).isoformat(),
        "updated_at": (now - timedelta(seconds=2)).isoformat(), "session_epoch": 7,
    }

    status_code, payload = proxy._orderbook_payload("1216", lot_type="odd_lot", refresh=False)
    assert status_code == 200
    assert payload["confirmation_mode"] == "quote_session_static_book"
    assert payload["price"] == 79.5
    assert payload["price_source"] == "streaming_tick"
    assert payload["reference_price_source"] == "board_lot_tick"
    assert payload["board_trade_price"] == 79.5

    # Odd-lot trade tick INSIDE [78.5, 79.0] while 10s board-lot tick is absent -> falls back to odd-lot trade price (78.8).
    proxy.last_trade_ticks.clear()
    proxy.last_odd_trade_ticks["1216"] = {
        "symbol": "1216", "price": 78.8, "timestamp": (now - timedelta(seconds=2)).isoformat(),
        "updated_at": (now - timedelta(seconds=2)).isoformat(), "session_epoch": 7,
        "intraday_odd": True, "lot_type": "odd_lot",
    }
    status_code, payload = proxy._orderbook_payload("1216", lot_type="odd_lot", refresh=False)
    assert status_code == 200
    assert payload["price"] == 78.8
    assert payload["price_source"] == "streaming_tick"
    assert payload["reference_price_source"] == "odd_lot_tick"

    # Neither board-lot nor odd-lot fresh 10s trade -> falls back to odd-lot book midpoint (78.75).
    proxy.last_odd_trade_ticks["1216"]["timestamp"] = (now - timedelta(seconds=20)).isoformat()
    proxy.last_odd_trade_ticks["1216"]["updated_at"] = (now - timedelta(seconds=20)).isoformat()
    status_code, payload = proxy._orderbook_payload("1216", lot_type="odd_lot", refresh=False)
    assert status_code == 200
    assert payload["price"] == 78.75
    assert payload["price_source"] == "streaming_bidask_mid"
    assert payload["reference_price_source"] == "odd_lot_bidask_mid"

    # Odd-lot trade tick OUTSIDE [78.5, 79.0] (newer than book) -> MUST fail stream_book_price_disagrees_with_tick!
    proxy.last_odd_trade_ticks["1216"]["timestamp"] = (now - timedelta(seconds=2)).isoformat()
    proxy.last_odd_trade_ticks["1216"]["updated_at"] = (now - timedelta(seconds=2)).isoformat()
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


def test_f1_stale_odd_lot_board_price_deviation_guard_and_configurable_x_ticks(monkeypatch):
    """F1 / SPEC Supplement #1 & #2:
    - 300s-old odd-lot book 44.20/44.40 (tick=0.05):
      * Board crash to 40.00 (84 ticks below bid1) -> 503 stale_odd_lot_book_deviates_from_board_price!
      * Board at 44.20 (0 ticks, inside book) -> 200 OK with price=44.20 (board-lot reference price)!
      * Exact X-tick boundary: 43.95 (5 ticks below 44.20) passes at X=5; 43.90 (6 ticks) fails at X=5!
      * Configurable via request param & SHIOAJI_ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS env var!
      * Fresh odd-lot book (<=10s) is NOT blocked by board deviation guard.
    """
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 24, 10, 15, 0, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=12)

    proxy.odd_bidask_subscribed.add("6199")
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=300), bid1=44.20, ask1=44.40, epoch=12)
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": (now - timedelta(seconds=1)).isoformat(),
        "updated_at": (now - timedelta(seconds=1)).isoformat(),
        "session_epoch": 12,
    }

    def set_board_tick(price: float):
        proxy.last_trade_ticks["6199"] = {
            "symbol": "6199", "price": price,
            "timestamp": (now - timedelta(seconds=1)).isoformat(),
            "updated_at": (now - timedelta(seconds=1)).isoformat(),
            "session_epoch": 12,
        }

    # (1) Board crashes to 40.00 (84 ticks below 44.20) -> rejected 503!
    set_board_tick(40.00)
    code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 503
    assert diag["status"] == "stale_depth"
    assert diag["confirmation_mode"] == "stale_odd_lot_book_deviates_from_board_price"
    assert diag["board_trade_price"] == 40.00

    # (2) Board at 44.20 (inside [44.20, 44.40]) -> passes 200 with price=44.20 (board-lot first!).
    set_board_tick(44.20)
    code, ok = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 200
    assert ok["price"] == 44.20
    assert ok["reference_price_source"] == "board_lot_tick"
    assert ok["odd_lot_stale_board_price_max_ticks"] == 5

    # (3) Boundary at default X=5 ticks (tick=0.05): 43.95 is 5 ticks below 44.20 -> PASS; 43.90 is 6 ticks -> FAIL.
    set_board_tick(43.95)
    code, ok = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 200 and ok["price"] == 43.95

    set_board_tick(43.90)
    code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 503 and diag["confirmation_mode"] == "stale_odd_lot_book_deviates_from_board_price"

    # (4) Request param & env var configure X: tightening X=2 rejects 3 ticks (44.05); loosening X=6 allows 6 ticks (43.90).
    set_board_tick(44.05)  # 3 ticks below 44.20
    try:
        proxy.batch_orderbooks(proxy.BatchRequest(
            symbols=["6199"], lot_type="odd_lot", odd_lot_stale_board_price_max_ticks=2,
        ))
        assert False, "3-tick deviation must be blocked when X=2"
    except proxy.HTTPException as exc:
        assert exc.status_code == 503
        assert exc.detail["errors"]["6199"]["confirmation_mode"] == "stale_odd_lot_book_deviates_from_board_price"

    set_board_tick(43.90)  # 6 ticks below 44.20
    monkeypatch.setenv("SHIOAJI_ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS", "6")
    res = proxy.batch_orderbooks(proxy.BatchRequest(symbols=["6199"], lot_type="odd_lot"))
    assert res["status"] == "ok"
    assert res["odd_lot_stale_board_price_max_ticks"] == 6
    assert res["data"]["6199"]["price"] == 43.90

    # (5) Cross-band Taiwan tick distance: bid1=50.10, board=49.85 -> 50.1->50.0 (1 tick @ 0.1) + 50.0->49.85 (3 ticks @ 0.05) = 4 ticks.
    monkeypatch.delenv("SHIOAJI_ODD_LOT_STALE_BOARD_PRICE_MAX_TICKS", raising=False)
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=30), bid1=50.10, ask1=50.20, epoch=12)
    set_board_tick(49.85)  # 4 ticks
    code, _ = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False, odd_lot_stale_board_max_ticks=4)
    assert code == 200
    code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False, odd_lot_stale_board_max_ticks=3)
    assert code == 503 and diag["confirmation_mode"] == "stale_odd_lot_book_deviates_from_board_price"

    # (6) Fresh odd-lot book (<= 10s, e.g. 5s old) is NOT blocked by stale-book board deviation guard.
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=5), bid1=44.20, ask1=44.40, epoch=12)
    set_board_tick(40.00)
    code, _ = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 200


def test_s1_odd_lot_over_600s_triggers_rate_limited_resubscribe(monkeypatch):
    """S1: exceeding 600s single-symbol max age triggers one rate-limited re-subscribe attempt."""
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 24, 11, 15, 0, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=14)
    proxy.odd_bidask_subscribed.add("6199")
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=601), bid1=44.20, ask1=44.40, epoch=14)
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": now.isoformat(), "updated_at": now.isoformat(), "session_epoch": 14,
    }
    recovery_calls: list[tuple[str, str, str]] = []
    monkeypatch.setattr(
        proxy,
        "recover_orderbook_symbol_async",
        lambda sym, reason, lot_type="board_lot": recovery_calls.append((sym, reason, lot_type)),
    )

    code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 503
    assert diag["confirmation_mode"] == "odd_lot_book_max_age_exceeded"
    assert recovery_calls == [("6199", "odd_lot_book_max_age_exceeded", "odd_lot")]


def test_s2_odd_lot_tick_subscribe_failure_does_not_block_bidask_subscribe(monkeypatch):
    """S2: odd-lot Tick subscription failure logs a warning and still subscribes odd-lot BidAsk."""
    proxy = _load_proxy_main()
    calls: list[tuple[str, bool]] = []

    class PartialFailQuote:
        def subscribe(self, _contract, quote_type, version, intraday_odd=False):
            calls.append((quote_type, intraday_odd))
            if quote_type == "tick" and intraday_odd:
                raise RuntimeError("odd_tick_quota_exceeded")

    proxy.api = SimpleNamespace(
        Contracts=SimpleNamespace(Stocks=SimpleNamespace(get=lambda _sym: object())),
        quote=PartialFailQuote(),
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
    assert "6199" not in proxy.odd_tick_subscribed
    assert "6199" in proxy.odd_bidask_subscribed


def test_s3a_reconnect_clears_stale_odd_lot_trade_ticks(monkeypatch):
    """S3(a): reset_shioaji_connection clears last_odd_trade_ticks, last_odd_ticks, and odd_tick_subscribed."""
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 24, 11, 20, 0, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=15)
    proxy._last_reconnect_attempt_at = 0.0
    proxy.odd_tick_subscribed.add("6199")
    proxy.last_odd_ticks["6199"] = {"symbol": "6199", "price": 44.2, "updated_at": now.isoformat(), "session_epoch": 15}
    proxy.last_odd_trade_ticks["6199"] = {"symbol": "6199", "price": 44.2, "updated_at": now.isoformat(), "session_epoch": 15}
    monkeypatch.setattr(proxy, "init_shioaji", lambda: None)
    monkeypatch.setattr(proxy, "watch_orderbook_symbols", lambda *_a, **_kw: [])
    monkeypatch.setattr(proxy, "active_orderbook_watch_symbols", lambda *_a, **_kw: [])

    proxy.reset_shioaji_connection("test_reconnect_clears_odd_ticks")
    assert proxy.last_odd_trade_ticks == {}
    assert proxy.last_odd_ticks == {}
    assert proxy.odd_tick_subscribed == set()


def test_m1_both_fresh_board_and_odd_ticks_picks_board_trade_price(monkeypatch):
    """CR r2 mutation gap #1: when BOTH board-lot trade and odd-lot trade are fresh (<10s)
    with different prices, odd-lot payload['price'] MUST pick board-lot trade price first."""
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 24, 10, 20, 0, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=16)
    proxy.odd_bidask_subscribed.add("1216")
    proxy.last_odd_bidasks["1216"] = _odd_book("1216", now - timedelta(seconds=12), bid1=78.5, ask1=79.0, epoch=16)
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": now.isoformat(), "updated_at": now.isoformat(), "session_epoch": 16,
    }
    # Both ticks are 2s old (<10s) with distinct prices: board=79.4 (4 ticks above 79.0 <= 5), odd=78.7 (inside book).
    proxy.last_trade_ticks["1216"] = {
        "symbol": "1216", "price": 79.4,
        "timestamp": (now - timedelta(seconds=2)).isoformat(),
        "updated_at": (now - timedelta(seconds=2)).isoformat(),
        "session_epoch": 16,
    }
    proxy.last_odd_trade_ticks["1216"] = {
        "symbol": "1216", "price": 78.7,
        "timestamp": (now - timedelta(seconds=2)).isoformat(),
        "updated_at": (now - timedelta(seconds=2)).isoformat(),
        "session_epoch": 16, "intraday_odd": True, "lot_type": "odd_lot",
    }

    code, payload = proxy._orderbook_payload("1216", lot_type="odd_lot", refresh=False)
    assert code == 200
    assert payload["price"] == 79.4
    assert payload["reference_price_source"] == "board_lot_tick"
    assert payload["board_trade_price"] == 79.4
    assert payload["board_trade_source_time"] == (now - timedelta(seconds=2)).isoformat()
    assert payload["board_trade_age_ms"] == 2_000


def test_f1_all_odd_lot_503_modes_include_board_trade_price_and_timestamp(monkeypatch):
    """SPEC Supplement #3 (F1): ALL odd-lot 503 responses (deviates >X ticks, >600s, connection dead,
    one-sided book) MUST include board_trade_price + board_trade_source_time + board_trade_age_ms
    whenever a same-day, same-session board-lot trade tick exists — even in the 1.5s-10s gap where
    /quotes and /snapshots return empty."""
    for board_age_s in (3, 8):
        proxy = _load_proxy_main()
        now = datetime(2026, 12, 24, 10, 30, 0, tzinfo=proxy.TW_TZ)
        _setup_live_proxy(proxy, monkeypatch, now, epoch=17)
        monkeypatch.setattr(proxy, "orderbook_refresh_wait_seconds", lambda: 0.01)
        monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_a, **_kw: None)
        proxy.odd_bidask_subscribed.add("6199")

        tick_ts = now - timedelta(seconds=board_age_s)
        proxy.last_trade_ticks["6199"] = {
            "symbol": "6199", "price": 40.0,
            "timestamp": tick_ts.isoformat(),
            "updated_at": tick_ts.isoformat(),
            "session_epoch": 17,
        }
        # Confirm real /quotes & /snapshots return empty in the 1.5s-10s gap.
        quotes_res = proxy.batch_quotes(proxy.BatchRequest(symbols=["6199"]))
        snaps_res = proxy.batch_snapshots(proxy.BatchRequest(symbols=["6199"]))
        assert quotes_res["data"] == {}
        assert snaps_res["data"] == {}

        def assert_503_has_board_ref(payload_dict: dict, expected_price: float = 40.0):
            assert payload_dict["board_trade_price"] == expected_price
            assert payload_dict["board_trade_source_time"] == tick_ts.isoformat()
            assert payload_dict["board_trade_age_ms"] == board_age_s * 1000

        # (a) stale_odd_lot_book_deviates_from_board_price (300s odd-lot book 44.20/44.40, board=40.0)
        proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=300), bid1=44.20, ask1=44.40, epoch=17)
        proxy.last_ticks["0050"] = {
            "symbol": "0050", "price": 195.0,
            "timestamp": now.isoformat(), "updated_at": now.isoformat(), "session_epoch": 17,
        }
        code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert code == 503 and diag["confirmation_mode"] == "stale_odd_lot_book_deviates_from_board_price"
        assert_503_has_board_ref(diag)
        try:
            proxy.batch_orderbooks(proxy.BatchRequest(symbols=["6199"], lot_type="odd_lot"))
            assert False, "expected 503 batch_orderbooks for deviating stale odd-lot book"
        except proxy.HTTPException as exc:
            assert exc.status_code == 503
            assert_503_has_board_ref(exc.detail["errors"]["6199"])

        # (b) odd_lot_book_max_age_exceeded (601s book)
        proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=601), bid1=44.20, ask1=44.40, epoch=17)
        code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert code == 503 and diag["confirmation_mode"] == "odd_lot_book_max_age_exceeded"
        assert_503_has_board_ref(diag)

        # (c) connection dead: stream_heartbeat_stale (65s) AND quote_session_up=False / connected=False
        proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=90), bid1=40.0, ask1=40.1, epoch=17)
        proxy.last_ticks["0050"] = {
            "symbol": "0050", "price": 195.0,
            "timestamp": (now - timedelta(seconds=65)).isoformat(),
            "updated_at": (now - timedelta(seconds=65)).isoformat(),
            "session_epoch": 17,
        }
        code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert code == 503 and diag["odd_lot_connection_alive"] is False
        assert_503_has_board_ref(diag)

        proxy.connected = False
        code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert code == 503 and diag["status"] == "proxy_disconnected" and diag["odd_lot_connection_alive"] is False
        assert_503_has_board_ref(diag)
        proxy.connected = True

        # (d) one-sided odd-lot book (limit-down empty bid, ask only) — both <=1.5s (no_depth) and >1.5s (stale_depth)
        proxy.last_ticks["0050"] = {
            "symbol": "0050", "price": 195.0,
            "timestamp": now.isoformat(), "updated_at": now.isoformat(), "session_epoch": 17,
        }
        one_sided_fresh = _odd_book("6199", now - timedelta(milliseconds=500), bid1=40.0, ask1=40.0, epoch=17)
        one_sided_fresh["bid_prices"] = []
        one_sided_fresh["bid_volumes"] = []
        proxy.last_odd_bidasks["6199"] = one_sided_fresh
        code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert code == 503 and diag["status"] == "no_depth" and diag["bid_levels"] == 0
        assert_503_has_board_ref(diag)

        one_sided_aged = _odd_book("6199", now - timedelta(seconds=30), bid1=40.0, ask1=40.0, epoch=17)
        one_sided_aged["bid_prices"] = []
        one_sided_aged["bid_volumes"] = []
        proxy.last_odd_bidasks["6199"] = one_sided_aged
        code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert code == 503 and diag["bid_levels"] == 0
        assert_503_has_board_ref(diag)

        # Prior-day or prior-session board-lot tick must NOT be returned on 503.
        proxy.last_trade_ticks["6199"]["timestamp"] = (now - timedelta(days=1)).isoformat()
        proxy.last_trade_ticks["6199"]["updated_at"] = (now - timedelta(days=1)).isoformat()
        code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
        assert code == 503 and diag["board_trade_price"] is None and diag["board_trade_source_time"] is None


def test_f2_board_trade_older_than_10s_applies_when_newer_than_odd_lot_book(monkeypatch):
    """SPEC Supplement #4 (F2): a same-day, same-session board-lot trade older than 10s STILL applies
    to both reference price and X-tick deviation whenever it is newer than the odd-lot book.
    When the odd-lot book is newer than a >10s board-lot trade, the fresher odd-lot book is NOT overridden."""
    proxy = _load_proxy_main()
    now = datetime(2026, 12, 24, 10, 45, 0, tzinfo=proxy.TW_TZ)
    _setup_live_proxy(proxy, monkeypatch, now, epoch=18)
    proxy.odd_bidask_subscribed.add("6199")
    proxy.last_ticks["0050"] = {
        "symbol": "0050", "price": 195.0,
        "timestamp": now.isoformat(), "updated_at": now.isoformat(), "session_epoch": 18,
    }

    # (1) Board-lot trade 12s old (40.0) vs 300s-old odd-lot book (44.20/44.40) -> blocks stale book (503) & carries 40.0!
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=300), bid1=44.20, ask1=44.40, epoch=18)
    ts_12s = now - timedelta(seconds=12)
    proxy.last_trade_ticks["6199"] = {
        "symbol": "6199", "price": 40.0,
        "timestamp": ts_12s.isoformat(), "updated_at": ts_12s.isoformat(), "session_epoch": 18,
    }
    code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 503
    assert diag["confirmation_mode"] == "stale_odd_lot_book_deviates_from_board_price"
    assert diag["board_trade_price"] == 40.0
    assert diag["board_trade_source_time"] == ts_12s.isoformat()
    assert diag["board_trade_age_ms"] == 12_000

    # (2) Board-lot trade 12s old within 5 ticks (44.20) vs 300s-old odd-lot book (44.20/44.40) -> 200 OK with price=44.20!
    proxy.last_trade_ticks["6199"]["price"] = 44.20
    code, ok = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 200
    assert ok["price"] == 44.20
    assert ok["reference_price_source"] == "board_lot_tick"
    assert ok["board_trade_price"] == 44.20
    assert ok["board_trade_source_time"] == ts_12s.isoformat()
    assert ok["board_trade_age_ms"] == 12_000

    # (3) Board-lot trade 60s old (40.0) vs 300s-old odd-lot book (44.20/44.40) -> blocks stale book (503)!
    ts_60s = now - timedelta(seconds=60)
    proxy.last_trade_ticks["6199"] = {
        "symbol": "6199", "price": 40.0,
        "timestamp": ts_60s.isoformat(), "updated_at": ts_60s.isoformat(), "session_epoch": 18,
    }
    code, diag = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 503
    assert diag["confirmation_mode"] == "stale_odd_lot_book_deviates_from_board_price"
    assert diag["board_trade_price"] == 40.0
    assert diag["board_trade_source_time"] == ts_60s.isoformat()
    assert diag["board_trade_age_ms"] == 60_000

    # (4) Board-lot trade 60s old (40.0) is OLDER than 20s-old odd-lot book (44.20/44.40) -> MUST NOT override fresher book!
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=20), bid1=44.20, ask1=44.40, epoch=18)
    code, ok = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 200
    assert ok["price"] == 44.30
    assert ok["reference_price_source"] == "odd_lot_bidask_mid"
    assert ok["board_trade_price"] is None
    assert ok["board_trade_source_time"] is None

    # (5) Previous-session board-lot trade (stale epoch) does NOT override even when newer than odd-lot book.
    proxy.last_odd_bidasks["6199"] = _odd_book("6199", now - timedelta(seconds=300), bid1=44.20, ask1=44.40, epoch=18)
    proxy.last_trade_ticks["6199"] = {
        "symbol": "6199", "price": 40.0,
        "timestamp": ts_12s.isoformat(), "updated_at": ts_12s.isoformat(), "session_epoch": 17,
    }
    code, ok = proxy._orderbook_payload("6199", lot_type="odd_lot", refresh=False)
    assert code == 200
    assert ok["price"] == 44.30
    assert ok["board_trade_price"] is None
