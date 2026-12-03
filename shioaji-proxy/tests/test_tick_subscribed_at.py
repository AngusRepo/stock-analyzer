from __future__ import annotations

import importlib.util
import sys
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace


def _load_proxy_main():
    path = Path(__file__).resolve().parents[1] / "main.py"
    spec = importlib.util.spec_from_file_location("shioaji_proxy_tick_subscribed_at", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _fake_sdk(proxy, monkeypatch):
    calls: list[tuple[str, bool]] = []

    class Quote:
        def subscribe(self, _contract, quote_type, version, intraday_odd=False):
            calls.append((quote_type, intraday_odd))

    proxy.api = SimpleNamespace(
        Contracts=SimpleNamespace(Stocks=SimpleNamespace(get=lambda symbol: object())),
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
    return calls


def test_board_lot_tick_subscription_records_its_time_once(monkeypatch):
    proxy = _load_proxy_main()
    calls = _fake_sdk(proxy, monkeypatch)
    clock = iter([datetime(2026, 12, 3, 8, 55, 1, tzinfo=proxy.TW_TZ), datetime(2026, 12, 3, 9, 30, tzinfo=proxy.TW_TZ)])
    monkeypatch.setattr(proxy, "get_tw_now", lambda: next(clock))

    assert proxy.subscribe_symbol("9958") is True
    # A later BidAsk refresh keeps the existing Tick stream and its start time.
    assert proxy.subscribe_symbol("9958", force_bidask=True) is True

    assert calls.count(("tick", False)) == 1
    assert proxy.tick_subscribed_at["9958"] == "2026-12-03T08:55:01.000+08:00"


def test_odd_lot_subscription_has_no_tick_time(monkeypatch):
    proxy = _load_proxy_main()
    _fake_sdk(proxy, monkeypatch)

    assert proxy.subscribe_symbol("2543", lot_type="odd_lot") is True
    assert "2543" not in proxy.tick_subscribed_at


def test_streaming_kbars_report_subscription_time_or_null(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_args, **_kwargs: None)
    today = proxy.get_tw_now().date().isoformat()
    proxy.tick_subscribed_at["8932"] = "2026-12-03T09:00:24.000+08:00"

    subscribed = proxy.kbars_endpoint("8932", start=today, end=today)
    missing = proxy.kbars_endpoint("9958", start=today, end=today)

    assert subscribed["subscribed_at"] == "2026-12-03T09:00:24.000+08:00"
    assert missing["subscribed_at"] is None
