from __future__ import annotations

import importlib.util
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest


def _load_proxy_main():
    path = Path(__file__).resolve().parents[1] / "main.py"
    spec = importlib.util.spec_from_file_location("shioaji_proxy_market_tickers", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module



@pytest.fixture(autouse=True)
def _market_tickers_opted_in(monkeypatch):
    # Production default is off (opt-in); these tests exercise the enabled path unless they override it.
    monkeypatch.setenv("SHIOAJI_MARKET_TICKERS_ENABLED", "1")

FAKE_SJ = SimpleNamespace(
    constant=SimpleNamespace(
        QuoteType=SimpleNamespace(Tick="tick", BidAsk="bidask", Quote="quote"),
        QuoteVersion=SimpleNamespace(v1="v1"),
    ),
)


class FakeApi:
    """Minimal Shioaji double: records decorators and subscribe calls."""

    def __init__(self, simulation=True, *, fail_market=False, market_delay=0.0):
        self.callbacks: dict[str, object] = {}
        self.subscribe_calls: list[tuple[str, str]] = []
        self.fail_market = fail_market
        self.market_delay = market_delay
        stock = SimpleNamespace(code="0050")
        self.contracts_by_code = {"0050": stock}
        self.Contracts = SimpleNamespace(
            Stocks=SimpleNamespace(get=lambda symbol: self.contracts_by_code.get(symbol)),
            Indexs=SimpleNamespace(
                TSE={"IX0001": SimpleNamespace(code="IX0001")},
                OTC={"IX0043": SimpleNamespace(code="IX0043")},
            ),
            Futures=SimpleNamespace(TXF={"TXFR1": SimpleNamespace(code="TXFR1")}),
        )
        api_self = self

        class Quote:
            def subscribe(self, contract, quote_type, version, intraday_odd=False):
                code = contract.code
                if code in {"IX0001", "IX0043", "TXFR1"}:
                    if api_self.market_delay:
                        time.sleep(api_self.market_delay)
                    if api_self.fail_market:
                        raise RuntimeError("no market data permission")
                api_self.subscribe_calls.append((code, quote_type))

            def unsubscribe(self, *args, **kwargs):
                return None

        self.quote = Quote()

    def login(self, api_key, secret_key):
        return ["stock-account"]

    def logout(self):
        return None

    def on_event(self, fn):
        self.callbacks["event"] = fn
        return fn

    def _decorator(self, name):
        def factory(*_args, **_kwargs):
            def register(fn):
                self.callbacks[name] = fn
                return fn
            return register
        return factory

    def on_tick_stk_v1(self, *args, **kwargs):
        return self._decorator("tick_stk_v1")(*args, **kwargs)

    def on_bidask_stk_v1(self, *args, **kwargs):
        return self._decorator("bidask_stk_v1")(*args, **kwargs)

    def on_tick_fop_v1(self, *args, **kwargs):
        return self._decorator("tick_fop_v1")(*args, **kwargs)

    def on_quote_idx_v1(self, *args, **kwargs):
        return self._decorator("quote_idx_v1")(*args, **kwargs)


def _tick(code: str, close, *, price_chg=None, pct_chg=None, when: datetime | None = None, **extra):
    return SimpleNamespace(
        code=code,
        close=close,
        volume=1,
        total_volume=10,
        open=close,
        high=close,
        low=close,
        price_chg=price_chg,
        pct_chg=pct_chg,
        datetime=(when or datetime.now()).replace(tzinfo=None),
        **extra,
    )


def _index_quote(code: str, close: str, reference: str, *, when: datetime | None = None):
    """QuoteIdxV1 shape (shioaji 1.8.0 _core.pyi): close/reference strings, no price_chg/pct_chg."""
    return SimpleNamespace(
        exchange="TSE" if code == "IX0001" else "OTC",
        code=code,
        datetime=(when or datetime.now()).replace(tzinfo=None),
        reference=reference,
        open=reference,
        high=close,
        low=close,
        close=close,
        amount_sum=None,
        amount=None,
        volume=None,
        vol_sum=None,
        count=None,
    )


def _connect(proxy, monkeypatch, fake: FakeApi):
    monkeypatch.setitem(sys.modules, "shioaji", SimpleNamespace(Shioaji=lambda simulation=True: fake, **vars(FAKE_SJ)))
    monkeypatch.setattr(proxy, "API_KEY", "test-key")
    monkeypatch.setattr(proxy, "SECRET_KEY", "test-secret")
    proxy.init_shioaji()
    assert proxy.connected is True
    return fake


def test_index_quote_callback_goes_to_market_cache_only(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    on_idx = fake.callbacks["quote_idx_v1"]

    on_idx(_index_quote("IX0001", "23456.78", "23333.33"))
    on_idx(_index_quote("IX0043", "260.50", "262.00"))

    taiex = proxy.market_ticks["taiex"]
    assert taiex["price"] == 23456.78
    assert taiex["price_chg"] == 123.45
    assert taiex["change_rate"] == round(123.45 / 23333.33 * 100, 4)
    assert taiex["source"] == "on_quote_idx_v1"
    assert proxy.market_ticks["otc"]["price_chg"] == -1.5
    # Index quotes must never look like an execution quote, heartbeat, minute bar or stop input.
    assert proxy.last_ticks == {}
    assert dict(proxy.minute_bars) == {}
    assert dict(proxy._price_buffer) == {}
    assert proxy.quote_stream_heartbeat_age_ms() is None
    # Each callback only accepts its own instruments.
    on_idx(_tick("TXFR1", "23450", price_chg="1"))
    fake.callbacks["tick_fop_v1"](_index_quote("IX0001", "1", "1"))
    assert "txf" not in proxy.market_ticks and proxy.market_ticks["taiex"]["price"] == 23456.78


def test_stock_tick_path_is_unchanged(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    on_tick = fake.callbacks["tick_stk_v1"]

    on_tick("TSE", _tick("2330", 1000.0, price_chg=5.0, pct_chg=0.5))

    tick = proxy.last_ticks["2330"]
    assert tick["price"] == 1000.0
    assert tick["price_chg"] == 5.0
    assert tick["session_epoch"] == proxy._session_epoch
    assert proxy.market_ticks == {}
    assert len(proxy._price_buffer["2330"]) == 1


def test_fop_callback_records_txf_for_both_callback_signatures(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    on_fop = fake.callbacks["tick_fop_v1"]

    on_fop("TAIFEX", _tick("TXFL6", "23450", price_chg="-30", pct_chg="-0.13"))
    assert proxy.market_ticks["txf"]["price"] == 23450.0
    assert proxy.market_ticks["txf"]["price_chg"] == -30.0
    on_fop(_tick("TXFR1", "23460", price_chg="-20", pct_chg="-0.09"))
    assert proxy.market_ticks["txf"]["price"] == 23460.0
    assert proxy.last_ticks == {}


def test_market_tick_from_old_session_epoch_is_dropped(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    on_fop = fake.callbacks["tick_fop_v1"]
    proxy._session_epoch += 1  # reconnect happened; old api callbacks must be ignored

    on_fop("TAIFEX", _tick("TXFR1", "23450", price_chg="1", pct_chg="0.01"))

    assert proxy.market_ticks == {}


def test_display_quotes_returns_market_and_keeps_stock_shape(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    now = proxy.get_tw_now()
    fake.callbacks["tick_stk_v1"]("TSE", _tick("2330", 1000.0, price_chg=5.0, pct_chg=0.5, when=now))
    fake.callbacks["quote_idx_v1"](_index_quote("IX0043", "260.5", "262", when=now))
    fake.callbacks["quote_idx_v1"](_index_quote("IX0001", "23500", "23400", when=now))

    payload = proxy.display_quotes(proxy.BatchRequest(symbols=["2330"]), authorization=f"Bearer {proxy.SERVICE_TOKEN}")

    assert set(payload["data"]["2330"]) == {"price", "price_chg", "change_rate", "timestamp", "source_time"}
    assert payload["executable"] is False
    market = payload["market"]
    assert set(market) == {"taiex", "otc", "txf"}
    assert market["otc"]["price"] == 260.5 and market["otc"]["price_chg"] == -1.5
    assert market["taiex"]["price_chg"] == 100.0
    assert round(market["taiex"]["change_rate"], 4) == round(100 / 23400 * 100, 4)
    assert market["txf"] is None


def test_display_market_drops_expired_ticks(monkeypatch):
    proxy = _load_proxy_main()
    _connect(proxy, monkeypatch, FakeApi())
    monkeypatch.setenv("SHIOAJI_MARKET_DISPLAY_MAX_AGE_SECONDS", "120")
    now = proxy.get_tw_now()
    epoch = proxy._session_epoch
    proxy.record_market_tick("taiex", _index_quote("IX0001", "23500", "23490", when=now - timedelta(seconds=100)), epoch, "t")
    proxy.record_market_tick("otc", _index_quote("IX0043", "260", "259", when=now - timedelta(seconds=121)), epoch, "t")
    proxy.record_market_tick("txf", _tick("TXFR1", "23450", price_chg="1", when=now + timedelta(seconds=30)), epoch, "t")

    market = proxy.market_display_snapshot(now)

    assert market["taiex"] is not None  # 100s old: returned, the UI marks it stale
    assert market["otc"] is None  # beyond max age
    assert market["txf"] is None  # clock-skewed future tick
    proxy.connected = False
    assert proxy.market_display_snapshot(now) == {"taiex": None, "otc": None, "txf": None}


def test_ensure_subscribes_three_contracts_once_per_epoch(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    proxy.subscribed.add("0050")

    assert proxy.ensure_market_ticker_subscriptions() == ["taiex", "otc", "txf"]
    assert fake.subscribe_calls == [("IX0001", "quote"), ("IX0043", "quote"), ("TXFR1", "tick")]
    assert proxy.ensure_market_ticker_subscriptions() == []
    assert len(fake.subscribe_calls) == 3
    assert proxy.market_ticker_health_summary()["tickers"]["txf"]["subscribed"] is True

    proxy._session_epoch += 1  # reconnect → resubscribe
    assert proxy.ensure_market_ticker_subscriptions() == ["taiex", "otc", "txf"]


def test_ensure_waits_for_stock_path_and_free_lane(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)

    assert proxy.ensure_market_ticker_subscriptions() == []  # 0050 not subscribed yet
    proxy.subscribed.add("0050")
    proxy.subscription_recovery["board_lot:2330"] = {"inflight": True}
    assert proxy.ensure_market_ticker_subscriptions() == []  # stock recovery in flight
    proxy.subscription_recovery.clear()
    monkeypatch.setattr(proxy, "is_market_hours", lambda: False)
    assert proxy.ensure_market_ticker_subscriptions() == []
    assert fake.subscribe_calls == []


def test_market_subscribe_failure_never_poisons_and_backs_off(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi(fail_market=True))
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    monkeypatch.setattr(proxy, "poison_process", lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not poison")))
    proxy.subscribed.add("0050")

    assert proxy.ensure_market_ticker_subscriptions() == []
    health = proxy.market_ticker_health_summary()["tickers"]
    assert all(not item["subscribed"] and item["attempts"] == 1 for item in health.values())
    assert "no market data permission" in health["taiex"]["last_error"]
    assert proxy._process_poisoned is False and proxy.connected is True
    # Backoff: an immediate retry does not touch the SDK again.
    assert proxy.ensure_market_ticker_subscriptions() == []
    assert proxy.market_ticker_health_summary()["tickers"]["taiex"]["attempts"] == 1
    # Stock subscription still works on the same lane afterwards.
    fake.contracts_by_code["2330"] = SimpleNamespace(code="2330")
    assert proxy.subscribe_symbol("2330") is True
    assert ("2330", "tick") in fake.subscribe_calls


def test_market_subscribe_timeout_does_not_poison(monkeypatch):
    proxy = _load_proxy_main()
    _connect(proxy, monkeypatch, FakeApi(market_delay=0.4))
    monkeypatch.setenv("SHIOAJI_STREAMING_CONTROL_TIMEOUT_SECONDS", "0.25")
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    poisoned: list[str] = []
    monkeypatch.setattr(proxy, "poison_process", lambda reason, **_k: poisoned.append(reason))
    proxy.subscribed.add("0050")

    assert proxy.ensure_market_ticker_subscriptions() == []
    assert poisoned == []
    # One timeout trips the breaker: a hung SDK subscribe can hold the lane at most once.
    health = proxy.market_ticker_health_summary()
    assert health["disabled_reason"] == "streaming_control_timeout:taiex"
    assert health["tickers"]["otc"]["attempts"] == 0
    deadline = time.time() + 2
    while proxy.streaming_control_busy() and time.time() < deadline:
        time.sleep(0.05)
    assert proxy.market_ticker_health_summary()["tickers"]["taiex"]["subscribed"] is True  # late success still recorded
    assert proxy.ensure_market_ticker_subscriptions() == []
    assert proxy.schedule_market_ticker_subscriptions() is False


def _confirmed_depth(proxy):
    now = proxy.get_tw_now().isoformat()
    return {"bid_prices": [99.0], "ask_prices": [100.0], "timestamp": now, "updated_at": now,
            "confirmed_at": now, "session_epoch": proxy._session_epoch}


def test_gate_waits_for_every_watched_orderbook_and_recovery_backoff(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    proxy.subscribed.add("0050")
    proxy.watch_orderbook_symbols(["2330"])
    proxy.watch_orderbook_symbols(["2441"], lot_type="odd_lot")

    assert proxy._market_subscription_block_reason() == "orderbook_unconfirmed:board_lot:2330"
    proxy.last_bidasks["2330"] = _confirmed_depth(proxy)
    assert proxy._market_subscription_block_reason() == "orderbook_unconfirmed:odd_lot:2441"
    proxy.last_odd_bidasks["2441"] = _confirmed_depth(proxy)
    proxy.subscription_recovery["board_lot:2454"] = {"inflight": False, "next_attempt_at": time.time() + 30}
    assert proxy._market_subscription_block_reason() == "orderbook_recovery_pending:board_lot:2454"
    assert proxy.ensure_market_ticker_subscriptions() == []
    assert fake.subscribe_calls == []
    assert proxy.market_ticker_health_summary()["last_skip_reason"] == "orderbook_recovery_pending:board_lot:2454"
    proxy.subscription_recovery.clear()
    assert proxy._market_subscription_block_reason() is None


def test_stock_work_arriving_during_market_subscribe_is_kept_and_recovered(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi(market_delay=0.3))
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    proxy.subscribed.add("0050")
    fake.contracts_by_code.update({"2330": SimpleNamespace(code="2330"), "2454": SimpleNamespace(code="2454")})

    assert proxy.schedule_market_ticker_subscriptions() is True
    deadline = time.time() + 1
    while not proxy.streaming_control_busy() and time.time() < deadline:
        time.sleep(0.01)
    assert proxy.streaming_control_busy()  # market subscribe holds the lane
    # A quote cache miss and a position stop watch arrive while the lane is busy.
    proxy.recover_orderbook_symbol_async("2330", "quote_cache_miss")
    stop = proxy.StopWatchItem(intent_key="k1", symbol="2454", requested_shares=1000, stop_price=90.0, stop_version="v1")
    proxy.register_stop_watches(proxy.StopWatchRequest(watches=[stop]), authorization=f"Bearer {proxy.SERVICE_TOKEN}")
    assert {"2330", "2454"} <= set(proxy.active_orderbook_watch_symbols())  # kept, not dropped
    assert "board_lot:2330" not in proxy.subscription_recovery  # busy lane did not start a backoff

    proxy._market_subscribe_thread.join(timeout=3)
    proxy._watchdog_once()  # next watchdog tick re-drives the stock recovery
    assert {("2330", "tick"), ("2330", "bidask"), ("2454", "tick"), ("2454", "bidask")} <= set(fake.subscribe_calls)
    # With 2330/2454 still waiting for depth, the next market pass stays blocked.
    assert proxy._market_subscription_block_reason().startswith("orderbook_")


def test_watchdog_hook_returns_without_waiting_for_market_subscribe(monkeypatch):
    proxy = _load_proxy_main()
    _connect(proxy, monkeypatch, FakeApi(market_delay=0.5))
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    proxy.subscribed.add("0050")

    started = time.monotonic()
    assert proxy.schedule_market_ticker_subscriptions() is True
    assert time.monotonic() - started < 0.2
    assert proxy.schedule_market_ticker_subscriptions() is False  # one pass at a time
    proxy._market_subscribe_thread.join(timeout=5)
    assert all(item["subscribed"] for item in proxy.market_ticker_health_summary()["tickers"].values())


def test_market_tickers_default_off_when_env_unset(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.delenv("SHIOAJI_MARKET_TICKERS_ENABLED", raising=False)
    assert proxy.market_tickers_enabled() is False
    fake = _connect(proxy, monkeypatch, FakeApi())
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    proxy.subscribed.add("0050")
    assert "quote_idx_v1" not in fake.callbacks and "tick_fop_v1" not in fake.callbacks
    assert proxy.schedule_market_ticker_subscriptions() is False
    assert fake.subscribe_calls == []
    assert proxy.market_ticker_health_summary()["enabled"] is False
    for value in ("1", "true", "on"):
        monkeypatch.setenv("SHIOAJI_MARKET_TICKERS_ENABLED", value)
        assert proxy.market_tickers_enabled() is True


def test_kill_switch_disables_callbacks_subscriptions_and_display(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.setenv("SHIOAJI_MARKET_TICKERS_ENABLED", "false")
    fake = _connect(proxy, monkeypatch, FakeApi())
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    proxy.subscribed.add("0050")

    assert "quote_idx_v1" not in fake.callbacks and "tick_fop_v1" not in fake.callbacks
    assert "tick_stk_v1" in fake.callbacks
    assert proxy.schedule_market_ticker_subscriptions() is False
    assert proxy.ensure_market_ticker_subscriptions() == []
    assert fake.subscribe_calls == []
    payload = proxy.display_quotes(proxy.BatchRequest(symbols=["2330"]), authorization=f"Bearer {proxy.SERVICE_TOKEN}")
    assert payload["market"] is None
    assert proxy.market_ticker_health_summary()["enabled"] is False


def test_subscription_budget_leaves_room_for_stocks(monkeypatch):
    proxy = _load_proxy_main()
    fake = _connect(proxy, monkeypatch, FakeApi())
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    proxy.subscribed.update({"0050", *[f"{1000 + i}" for i in range(93)]})  # 94 tick
    proxy.bidask_subscribed.update(f"{1000 + i}" for i in range(94))  # +94 bidask = 188

    assert proxy.schedule_market_ticker_subscriptions() is False  # 188 + 3 > 200 - 10
    health = proxy.market_ticker_health_summary()
    assert health["last_skip_reason"] == "subscription_budget:188+3>190"
    assert health["subscription_count"] == 188
    assert fake.subscribe_calls == []
    proxy.bidask_subscribed.discard("1000")  # 187 + 3 fits
    assert proxy._market_subscription_block_reason() is None
