from __future__ import annotations

import importlib.util
import json
import sys
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient


MODULE_PATH = Path(__file__).resolve().parents[1] / "main.py"


def _load_proxy(name: str = "shioaji_proxy_unsub_test", monkeypatch: pytest.MonkeyPatch | None = None, **env_overrides: str):
    if monkeypatch is not None:
        for key in (
            "ENVIRONMENT",
            "K_SERVICE",
            "K_REVISION",
            "CLOUD_RUN_JOB",
            "PROXY_SERVICE_TOKEN",
            "PROXY_HEALTH_READ_TOKEN",
            "SHIOAJI_ORDERBOOK_WATCHLIST",
            "SHIOAJI_MARKET_RISK_SYMBOL",
            "SHIOAJI_UNSUBSCRIBE_IDLE_MINUTES",
            "SHIOAJI_STREAM_SUBSCRIPTION_LIMIT",
            "SHIOAJI_SUBSCRIPTION_WARN_THRESHOLD",
            "SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS",
            "DISCORD_WEBHOOK_URL",
            "PROXY_BAR_STORE_BUCKET",
        ):
            monkeypatch.delenv(key, raising=False)
        for key, val in env_overrides.items():
            monkeypatch.setenv(key, val)
    spec = importlib.util.spec_from_file_location(name, MODULE_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module._start_alert_thread = lambda target: target()  # deterministic; the threaded path has its own test
    return module


def _load_mutated_proxy(name: str, old_snippet: str, new_snippet: str) -> ModuleType:
    source = MODULE_PATH.read_text(encoding="utf-8")
    assert source.count(old_snippet) == 1, f"Expected unique snippet in main.py: {old_snippet!r}"
    mutated = source.replace(old_snippet, new_snippet, 1)
    module = ModuleType(name)
    module.__file__ = str(MODULE_PATH)
    exec(compile(mutated, f"<mutated:{name}>", "exec"), module.__dict__)
    module._start_alert_thread = lambda target: target()
    return module


def _install_fake_sdk(
    proxy,
    monkeypatch: pytest.MonkeyPatch,
    *,
    on_unsubscribe=None,
    on_subscribe=None,
    tw_now: datetime | None = None,
):
    sub_calls: list[tuple[str, str, bool]] = []
    unsub_calls: list[tuple[str, str, bool]] = []

    class _FakeContract:
        def __init__(self, code: str):
            self.code = code

    class _FakeQuote:
        def subscribe(self, contract, quote_type, version, intraday_odd=False):
            sub_calls.append((contract.code, quote_type, bool(intraday_odd)))
            if on_subscribe is not None:
                on_subscribe(contract.code, quote_type, bool(intraday_odd))

        def unsubscribe(self, contract, quote_type, version, intraday_odd=False):
            unsub_calls.append((contract.code, quote_type, bool(intraday_odd)))
            if on_unsubscribe is not None:
                on_unsubscribe(contract.code, quote_type, bool(intraday_odd))

    contracts = {}

    def _get_contract(symbol: str):
        return contracts.setdefault(symbol, _FakeContract(symbol))

    proxy.api = SimpleNamespace(
        Contracts=SimpleNamespace(Stocks=SimpleNamespace(get=_get_contract)),
        quote=_FakeQuote(),
    )
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._process_poisoned = False
    proxy._session_epoch = 3
    fixed_now = tw_now if tw_now is not None else datetime(2026, 12, 28, 14, 30, 0, tzinfo=proxy.TW_TZ)
    monkeypatch.setattr(proxy, "get_tw_now", lambda: fixed_now)
    monkeypatch.setattr(proxy, "is_market_hours", lambda: True)
    monkeypatch.setitem(
        sys.modules,
        "shioaji",
        SimpleNamespace(
            constant=SimpleNamespace(
                QuoteType=SimpleNamespace(Tick="tick", BidAsk="bidask", Quote="quote"),
                QuoteVersion=SimpleNamespace(v1="v1"),
            )
        ),
    )
    return sub_calls, unsub_calls


class _FakeBarStore:
    def __init__(self):
        self.objects: dict[str, str] = {}
        self.generations: dict[str, int] = {}
        self.reads: list[str] = []
        self.timeout = 3.0
        self._next = 10

    def write(self, name: str, text: str, if_generation_match: int | None = None):
        self._next += 1
        self.objects[name] = text
        self.generations[name] = self._next
        return self._next

    def read(self, name: str):
        self.reads.append(name)
        return self.objects.get(name), self.generations.get(name)


# ── Shared assertion helpers (reused by mutation-kill tests) ─────────────────

def _assert_protected_sets_never_unsubscribed(proxy, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SHIOAJI_ORDERBOOK_WATCHLIST", "2317")
    monkeypatch.setenv("SHIOAJI_MARKET_RISK_SYMBOL", "0050")
    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch)

    now = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: now)

    # Subscribe 0050 (market risk), 2317 (static), 2330 (active stop watch), 2454 (normal expired)
    for sym in ("0050", "2317", "2330", "2454"):
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True

    # Put active stop watch on 2330
    proxy.stop_watches["2330"] = {
        "intent_key": "1:2330:2026-12-28:1000:950:full_sell",
        "symbol": "2330",
        "stop_price": 950.0,
        "requested_shares": 1000,
        "expires_at_epoch": now + 3600.0,
    }
    # Simulate all 4 having expired 5 hours ago
    long_ago = now - 5 * 3600.0
    for sym in ("0050", "2317", "2330", "2454"):
        proxy._watch_expired_at[("board_lot", sym)] = long_ago

    # Market ticker subscriptions live separately and must also be rejected if queried
    proxy.market_subscriptions["taiex"] = {"epoch": proxy._session_epoch, "code": "IX0001"}

    removed = proxy._auto_unsubscribe_once()
    assert removed == [("2454", "board_lot")]
    assert "2454" not in proxy.subscribed and "2454" not in proxy.bidask_subscribed
    for protected_sym in ("0050", "2317", "2330"):
        assert protected_sym in proxy.subscribed, f"Protected symbol {protected_sym} was unsubscribed"
        assert protected_sym in proxy.bidask_subscribed, f"Protected symbol {protected_sym} bidask was unsubscribed"
    assert all(code == "2454" for code, _, _ in unsub_calls)


def _assert_30m_idle_gate_enforced(proxy, monkeypatch: pytest.MonkeyPatch) -> None:
    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=60.0)
    assert proxy.subscribe_symbol("2454") is True

    # Expire watch at base + 61s, only 10 minutes idle -> MUST NOT unsubscribe
    clock[0] = base + 60.0 + 10 * 60.0
    assert proxy._auto_unsubscribe_once() == []
    assert "2454" in proxy.subscribed and "2454" in proxy.bidask_subscribed
    assert unsub_calls == []

    # 29m59s after expiry -> still MUST NOT unsubscribe
    clock[0] = base + 60.0 + 30 * 60.0 - 1.0
    assert proxy._auto_unsubscribe_once() == []
    assert "2454" in proxy.subscribed

    # 30m01s after expiry -> MUST unsubscribe
    clock[0] = base + 60.0 + 30 * 60.0 + 1.0
    assert proxy._auto_unsubscribe_once() == [("2454", "board_lot")]
    assert "2454" not in proxy.subscribed and "2454" not in proxy.bidask_subscribed


def _assert_broker_failure_retains_state(proxy, monkeypatch: pytest.MonkeyPatch) -> None:
    should_fail = [True]

    def _on_unsub(_code, _qtype, _odd):
        if should_fail[0]:
            raise RuntimeError("broker_unsubscribe_error")

    _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    assert proxy.subscribe_symbol("2330") is True
    orig_ts = proxy.tick_subscribed_at["2330"]
    orig_epoch = proxy.tick_subscription_epoch["2330"]
    orig_gen = proxy.tick_subscription_generation["2330"]

    assert proxy.unsubscribe_symbol("2330", "board_lot") is False
    assert "2330" in proxy.subscribed, "Tick state must be retained on broker failure"
    assert "2330" in proxy.bidask_subscribed, "BidAsk state must be retained on broker failure"
    assert proxy.tick_subscribed_at["2330"] == orig_ts
    assert proxy.tick_subscription_epoch["2330"] == orig_epoch
    assert proxy.tick_subscription_generation["2330"] == orig_gen
    assert proxy._process_poisoned is False
    assert proxy._unsubscribe_failure_count == 1

    # Retry after broker recovers -> succeeds
    should_fail[0] = False
    assert proxy.unsubscribe_symbol("2330", "board_lot") is True
    assert "2330" not in proxy.subscribed and "2330" not in proxy.bidask_subscribed
    assert "2330" not in proxy.tick_subscribed_at
    assert proxy._unsubscribe_success_count == 1


# ── Acceptance Tests ─────────────────────────────────────────────────────────

def test_auto_unsubscribe_lifecycle_returns_all_four_counts_to_baseline(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_lifecycle", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # Baseline: market risk proxy 0050 subscribed
    proxy.watch_orderbook_symbols(["0050"], ttl_seconds=86_400)
    assert proxy.subscribe_symbol("0050", lot_type="board_lot") is True
    baseline = proxy.subscription_counts()
    assert baseline == {
        "subscribed_count": 1,
        "bidask_subscribed_count": 1,
        "odd_bidask_subscribed_count": 0,
        "odd_tick_subscribed_count": 0,
    }

    # Subscribe 2330 (board_lot) + 2317 (odd_lot)
    proxy.watch_orderbook_symbols(["2330"], ttl_seconds=120.0, lot_type="board_lot")
    proxy.watch_orderbook_symbols(["2317"], ttl_seconds=120.0, lot_type="odd_lot")
    assert proxy.subscribe_symbol("2330", lot_type="board_lot") is True
    assert proxy.subscribe_symbol("2317", lot_type="odd_lot") is True
    assert proxy.subscription_counts() == {
        "subscribed_count": 2,
        "bidask_subscribed_count": 2,
        "odd_bidask_subscribed_count": 1,
        "odd_tick_subscribed_count": 1,
    }

    # Advance to expired + 25m -> still subscribed
    clock[0] = base + 120.0 + 25 * 60.0
    proxy._watchdog_once()
    assert proxy.subscription_counts()["subscribed_count"] == 2
    assert proxy.subscription_counts()["odd_bidask_subscribed_count"] == 1

    # Advance to expired + 31m -> watchdog auto-unsubscribes both and returns all 4 counts to baseline
    clock[0] = base + 120.0 + 31 * 60.0
    # Provide fresh depth for 0050 so watchdog doesn't try to recover 0050
    now_iso = proxy.get_tw_now().isoformat()
    proxy.last_bidasks["0050"] = {
        "bid_prices": [100.0],
        "ask_prices": [100.5],
        "session_epoch": proxy._session_epoch,
        "updated_at": now_iso,
        "timestamp": now_iso,
    }
    proxy._watchdog_once()

    assert proxy.subscription_counts() == baseline
    assert "2330" not in proxy.tick_subscribed_at
    assert "2330" not in proxy.tick_subscription_epoch
    assert "2330" not in proxy.tick_subscription_generation
    assert proxy._unsubscribe_success_count == 2
    assert proxy._last_unsubscribe_at is not None


def test_auto_unsubscribe_idle_env_clamping_and_post_expiry_read_resets_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_idle_env", monkeypatch)
    assert proxy.unsubscribe_idle_minutes() == 30
    monkeypatch.setenv("SHIOAJI_UNSUBSCRIBE_IDLE_MINUTES", "5")
    assert proxy.unsubscribe_idle_minutes() == 10
    monkeypatch.setenv("SHIOAJI_UNSUBSCRIBE_IDLE_MINUTES", "500")
    assert proxy.unsubscribe_idle_minutes() == 240
    monkeypatch.setenv("SHIOAJI_UNSUBSCRIBE_IDLE_MINUTES", "15")
    assert proxy.unsubscribe_idle_minutes() == 15

    _install_fake_sdk(proxy, monkeypatch)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)

    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=60.0)
    assert proxy.subscribe_symbol("2454") is True

    # Watch expires at base+60. At base+60+10m, a normal read (snapshot/quote) arrives -> resets idle clock!
    clock[0] = base + 60.0 + 10 * 60.0
    proxy.active_orderbook_watch_symbols("board_lot")  # sweeps expired watch
    proxy._record_symbol_read("2454", "board_lot")

    # At base+60+16m (16m after expiry, only 6m after last read) -> MUST NOT unsubscribe!
    clock[0] = base + 60.0 + 16 * 60.0
    assert proxy._auto_unsubscribe_once() == []
    assert "2454" in proxy.subscribed

    # At base+60+26m (16m after last read > 15m env) -> unsubscribes!
    clock[0] = base + 60.0 + 26 * 60.0
    assert proxy._auto_unsubscribe_once() == [("2454", "board_lot")]


def test_auto_unsubscribe_max_two_per_round_and_defers_when_busy_or_disconnected(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_rate_limit", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)
    base = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: base)

    for sym in ("2301", "2302", "2303", "2304", "2305"):
        assert proxy.subscribe_symbol(sym) is True
        proxy._watch_expired_at[("board_lot", sym)] = base - 3600.0

    # Streaming lane busy -> 0 unsubscribed
    proxy._streaming_control_inflight = True
    assert proxy._auto_unsubscribe_once() == []
    proxy._streaming_control_inflight = False

    # Disconnected -> 0 unsubscribed
    proxy.connected = False
    assert proxy._auto_unsubscribe_once() == []
    proxy.connected = True

    # Round 1 -> max 2
    r1 = proxy._auto_unsubscribe_once()
    assert len(r1) == 2
    # Round 2 -> max 2
    r2 = proxy._auto_unsubscribe_once()
    assert len(r2) == 2
    # Round 3 -> remaining 1
    r3 = proxy._auto_unsubscribe_once()
    assert len(r3) == 1
    assert proxy.subscription_counts()["subscribed_count"] == 0


def test_protected_symbols_never_unsubscribed_auto_or_manual(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_protected", monkeypatch)
    _assert_protected_sets_never_unsubscribed(proxy, monkeypatch)

    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    resp = proxy.orderbook_unwatch(
        proxy.UnwatchRequest(symbols=["0050", "2317", "2330", "TAIEX", "IX0001"], lot_type="board_lot")
    )
    assert resp["status"] == "rejected"
    assert resp["unwatched"] == []
    assert resp["rejected"]["0050"]["reason"] == "protected:market_risk_symbol"
    assert resp["rejected"]["2317"]["reason"] == "protected:static_watchlist"
    assert resp["rejected"]["2330"]["reason"] == "protected:active_stop_watch"
    assert resp["rejected"]["TAIEX"]["reason"] == "protected:market_ticker"
    assert resp["rejected"]["IX0001"]["reason"] == "protected:market_ticker"
    assert resp["counts_before"] == resp["counts_after"]


def test_unsubscribe_never_holds_state_lock_during_broker_call(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_nolock", monkeypatch)
    entered_broker = threading.Event()
    lock_acquired_by_peer = threading.Event()
    release_broker = threading.Event()

    def _on_unsub(_code, _qtype, _odd):
        entered_broker.set()
        assert release_broker.wait(timeout=3.0), "broker gate timed out"

    _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    assert proxy.subscribe_symbol("2330") is True

    result_box: list[bool] = []
    worker = threading.Thread(target=lambda: result_box.append(proxy.unsubscribe_symbol("2330", "board_lot")))
    worker.start()

    assert entered_broker.wait(timeout=3.0)
    # Peer thread must be able to acquire _state_lock immediately while broker unsubscribe is in flight!
    def _peer_acquire():
        acquired = proxy._state_lock.acquire(timeout=1.0)
        if acquired:
            proxy._state_lock.release()
            lock_acquired_by_peer.set()

    peer = threading.Thread(target=_peer_acquire)
    peer.start()
    peer.join(timeout=2.0)
    release_broker.set()
    worker.join(timeout=3.0)

    assert lock_acquired_by_peer.is_set(), "_state_lock MUST NOT be held while calling broker unsubscribe"
    assert result_box == [True]


def test_concurrent_read_mid_auto_unsubscribe_preserves_subscription(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_concurrent_bidask", monkeypatch)
    in_bidask_unsub = threading.Event()
    proceed_unsub = threading.Event()

    def _on_unsub(_code, qtype, _odd):
        if qtype == "bidask":
            in_bidask_unsub.set()
            assert proceed_unsub.wait(timeout=3.0)

    sub_calls, unsub_calls = _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    base = time.time()
    assert proxy.subscribe_symbol("2454", lot_type="board_lot") is True
    proxy._watch_expired_at[("board_lot", "2454")] = base - 3600.0
    sub_calls.clear()

    unsub_result: list[list[tuple[str, str]]] = []
    t_unsub = threading.Thread(target=lambda: unsub_result.append(proxy._auto_unsubscribe_once()))
    t_unsub.start()

    assert in_bidask_unsub.wait(timeout=3.0)
    # Concurrent client read/watch arrives mid-unsubscribe!
    proxy.watch_orderbook_symbols(["2454"], lot_type="board_lot")
    proceed_unsub.set()
    t_unsub.join(timeout=3.0)

    assert unsub_result == [[]]
    assert "2454" in proxy.subscribed, "Tick must stay subscribed when concurrent read arrives"
    assert "2454" in proxy.bidask_subscribed, "BidAsk must be re-subscribed when concurrent read arrives"
    # Tick was never even unsubscribed; BidAsk was re-subscribed immediately
    assert ("2454", "tick", False) not in unsub_calls
    assert ("2454", "bidask", False) in sub_calls


def test_concurrent_read_mid_tick_unsubscribe_resubscribes_both_streams(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_concurrent_tick", monkeypatch)
    in_tick_unsub = threading.Event()
    proceed_unsub = threading.Event()

    def _on_unsub(_code, qtype, _odd):
        if qtype == "tick":
            in_tick_unsub.set()
            assert proceed_unsub.wait(timeout=3.0)

    sub_calls, _ = _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    base = time.time()
    assert proxy.subscribe_symbol("2454", lot_type="board_lot") is True
    proxy._watch_expired_at[("board_lot", "2454")] = base - 3600.0
    sub_calls.clear()

    t_unsub = threading.Thread(target=proxy._auto_unsubscribe_once)
    t_unsub.start()

    assert in_tick_unsub.wait(timeout=3.0)
    # Concurrent normal read arrives during the 2nd broker call (Tick unsubscribe)
    proxy._record_symbol_read("2454", "board_lot")
    proceed_unsub.set()
    t_unsub.join(timeout=3.0)

    assert "2454" in proxy.subscribed
    assert "2454" in proxy.bidask_subscribed
    assert ("2454", "tick", False) in sub_calls
    assert ("2454", "bidask", False) in sub_calls


def test_concurrent_normal_read_mid_manual_unwatch_protects_symbol(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_concurrent_manual", monkeypatch)
    in_unsub = threading.Event()
    proceed_unsub = threading.Event()

    def _on_unsub(_code, qtype, _odd):
        if qtype == "bidask":
            in_unsub.set()
            assert proceed_unsub.wait(timeout=3.0)

    _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)

    proxy.watch_orderbook_symbols(["8999"], lot_type="board_lot", temporary=True)
    assert proxy.subscribe_symbol("8999", lot_type="board_lot") is True

    resp_box: list[dict] = []
    t_unwatch = threading.Thread(
        target=lambda: resp_box.append(proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["8999"])))
    )
    t_unwatch.start()

    assert in_unsub.wait(timeout=3.0)
    # Normal flow reads 8999 mid-unwatch -> promotes to permanent watch!
    proxy._record_symbol_read("8999", "board_lot", promote_temporary=True)
    proceed_unsub.set()
    t_unwatch.join(timeout=3.0)

    assert len(resp_box) == 1
    assert resp_box[0]["unwatched"] == []
    assert resp_box[0]["rejected"]["8999"]["reason"] == "concurrent_access"
    assert "8999" in proxy.subscribed and "8999" in proxy.bidask_subscribed
    assert ("board_lot", "8999") not in proxy._temporary_watch_symbols


def test_broker_exception_retains_state_logs_once_allows_retry_and_never_poisons(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    proxy = _load_proxy("shioaji_unsub_exc", monkeypatch)
    _assert_broker_failure_retains_state(proxy, monkeypatch)
    out = capsys.readouterr().out
    assert "Unsubscribe failed: lot=board_lot" in out
    assert "2330" not in out


def test_broker_timeout_retains_state_allows_retry_and_never_poisons(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_timeout", monkeypatch)
    poisoned: list[str] = []
    monkeypatch.setenv("SHIOAJI_STREAMING_CONTROL_TIMEOUT_SECONDS", "0.05")
    monkeypatch.setattr(proxy, "poison_process", lambda reason, **_kw: poisoned.append(reason))

    slow_mode = [True]
    release_broker = threading.Event()

    def _on_unsub(_code, _qtype, _odd):
        if slow_mode[0]:
            release_broker.wait(timeout=5.0)

    _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    assert proxy.subscribe_symbol("2330") is True

    assert proxy.unsubscribe_symbol("2330", "board_lot") is False
    assert poisoned == []
    assert proxy._process_poisoned is False
    assert proxy._unsubscribe_failure_count == 1
    assert "2330" in proxy.subscribed and "2330" in proxy.bidask_subscribed

    # The broker call does finish later (it was slow, not rejected): state must follow what the broker did,
    # otherwise the next reader gets a frozen book and the Tick stream is never subscribed again.
    release_broker.set()
    _wait_lane(proxy)
    assert "2330" not in proxy.subscribed and "2330" not in proxy.bidask_subscribed
    assert proxy._unsubscribe_success_count == 1

    # The symbol can be used again at once
    slow_mode[0] = False
    assert proxy.subscribe_symbol("2330") is True
    assert "2330" in proxy.subscribed and "2330" in proxy.bidask_subscribed


def test_odd_lot_and_board_lot_unsubscribe_are_completely_independent(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_lot_indep", monkeypatch)
    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # Subscribe 2330 on BOTH board_lot (2h TTL) and odd_lot (60s TTL)
    proxy.watch_orderbook_symbols(["2330"], ttl_seconds=7200.0, lot_type="board_lot")
    proxy.watch_orderbook_symbols(["2330"], ttl_seconds=60.0, lot_type="odd_lot")
    assert proxy.subscribe_symbol("2330", lot_type="board_lot") is True
    assert proxy.subscribe_symbol("2330", lot_type="odd_lot") is True
    proxy.last_ticks["2330"] = {"price": 1000.0}
    proxy.last_odd_ticks["2330"] = {"price": 999.0}

    # Advance past odd_lot expiry + 31m idle while board_lot remains active
    clock[0] = base + 60.0 + 31 * 60.0
    removed_odd = proxy._auto_unsubscribe_once()
    assert removed_odd == [("2330", "odd_lot")]
    assert "2330" not in proxy.odd_tick_subscribed and "2330" not in proxy.odd_bidask_subscribed
    assert "2330" not in proxy.last_odd_ticks
    # Board-lot completely untouched!
    assert "2330" in proxy.subscribed and "2330" in proxy.bidask_subscribed
    assert "2330" in proxy.tick_subscribed_at
    assert proxy.last_ticks["2330"]["price"] == 1000.0
    assert all(odd is True for _, _, odd in unsub_calls)

    # SA #1: re-subscribe odd_lot (3h TTL), advance past board_lot expiry + 31m idle.
    # Because odd_lot is still actively watched, board_lot MUST be retained!
    unsub_calls.clear()
    proxy.watch_orderbook_symbols(["2330"], ttl_seconds=10800.0, lot_type="odd_lot")
    assert proxy.subscribe_symbol("2330", lot_type="odd_lot") is True
    proxy.last_odd_ticks["2330"] = {"price": 998.0}
    clock[0] = base + 7200.0 + 31 * 60.0

    assert proxy._auto_unsubscribe_once() == []
    assert "2330" in proxy.subscribed and "2330" in proxy.bidask_subscribed
    assert "2330" in proxy.odd_tick_subscribed and "2330" in proxy.odd_bidask_subscribed
    assert unsub_calls == []

    # Manual unwatch of board_lot is also blocked by protected list while odd_lot is active
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    rej = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2330"], lot_type="board_lot"))
    assert rej["status"] == "rejected"
    assert rej["rejected"]["2330"]["reason"] == "protected:active_odd_lot_watch"

    # Once odd_lot ALSO expires, if odd_lot is still read recently, board_lot stays retained
    odd_exp = proxy.watched_odd_orderbook_symbols["2330"]
    clock[0] = odd_exp + 10 * 60.0
    proxy.active_orderbook_watch_symbols("odd_lot")
    proxy._record_symbol_read("2330", "odd_lot")
    clock[0] = odd_exp + 31 * 60.0  # 21m after odd_lot read -> both still retained
    assert proxy._auto_unsubscribe_once() == []
    assert "2330" in proxy.subscribed and "2330" in proxy.odd_tick_subscribed

    # Once BOTH are unread > 30m -> odd_lot and board_lot both unsubscribe (odd_lot first)
    clock[0] = odd_exp + 45 * 60.0
    removed_both = proxy._auto_unsubscribe_once()
    assert removed_both == [("2330", "odd_lot"), ("2330", "board_lot")]
    assert "2330" not in proxy.subscribed and "2330" not in proxy.bidask_subscribed
    assert "2330" not in proxy.odd_tick_subscribed and "2330" not in proxy.odd_bidask_subscribed


def test_temporary_five_scenarios_and_manual_unwatch_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    proxy = _load_proxy("shioaji_unsub_temporary", monkeypatch, PROXY_BAR_STORE_BUCKET="test-bucket")
    store = _FakeBarStore()
    proxy._bar_store_client = store
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    _install_fake_sdk(proxy, monkeypatch)
    monkeypatch.setattr(
        proxy,
        "recover_orderbook_symbol_async",
        lambda sym, _reason, lt="board_lot": (
            proxy.watch_orderbook_symbols([sym], lot_type=lt, preserve_temporary=True)
            and proxy.subscribe_symbol(sym, lot_type=lt)
        ),
    )

    # Scenario 1: brand-new symbol marked temporary -> stays temporary through recovery & temporary poll -> can manual unwatch!
    baseline = proxy.subscription_counts()
    wl = proxy.orderbook_watchlist(proxy.BatchRequest(symbols=["8999"], temporary=True))
    assert wl["temporary"] is True
    assert wl["temporary_symbols"] == ["8999"]
    assert ("board_lot", "8999") in proxy._temporary_watch_symbols
    assert proxy.subscription_counts()["subscribed_count"] == 1
    assert proxy.BAR_STORE_SYMBOLS_KEY not in proxy._bar_store_dirty

    # Polling with temporary=True keeps it temporary (Card #728 measurement flow)
    proxy._orderbook_payload("8999", refresh=False, temporary=True)
    assert ("board_lot", "8999") in proxy._temporary_watch_symbols

    # Scenario 4: temporary symbol NOT persisted to BAR_STORE_SYMBOLS_KEY -> does not return after restart
    assert proxy.watch_list_payload() is None
    proxy.flush_bar_store_for_shutdown(5.0)
    assert not any(k.endswith("/_symbols.json") for k in store.objects)

    # Manual unwatch succeeds and returns all 4 counts to baseline
    unwatch = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["8999"], lot_type="board_lot"))
    assert unwatch["status"] == "ok"
    assert unwatch["unwatched"] == ["8999"]
    assert unwatch["rejected"] == {}
    assert unwatch["counts_before"]["subscribed_count"] == 1
    assert unwatch["counts_after"] == baseline

    # Scenario 5: non-temporary active watch is REJECTED by manual unwatch
    proxy.orderbook_watchlist(proxy.BatchRequest(symbols=["2454"], temporary=False))
    assert ("board_lot", "2454") not in proxy._temporary_watch_symbols
    rej_non_temp = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2454"]))
    assert rej_non_temp["status"] == "rejected"
    assert rej_non_temp["rejected"]["2454"]["reason"] == "active_non_temporary_watch"
    assert "2454" in proxy.subscribed

    # Scenario 2a: already watched symbol CANNOT be marked temporary
    wl2 = proxy.orderbook_watchlist(proxy.BatchRequest(symbols=["2454"], temporary=True))
    assert wl2["temporary_symbols"] == []
    assert ("board_lot", "2454") not in proxy._temporary_watch_symbols
    assert proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2454"]))["status"] == "rejected"

    # Scenario 2b: already subscribed (even if watch expired) CANNOT be marked temporary
    assert proxy.subscribe_symbol("2303") is True
    wl3 = proxy.orderbook_watchlist(proxy.BatchRequest(symbols=["2303"], temporary=True))
    assert wl3["temporary_symbols"] == []
    assert ("board_lot", "2303") not in proxy._temporary_watch_symbols
    assert proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2303"]))["status"] == "rejected"

    # Scenario 3: temporary symbol read by normal flow -> promoted to normal -> cannot manual unwatch & DOES persist!
    wl4 = proxy.orderbook_watchlist(proxy.BatchRequest(symbols=["6199"], temporary=True))
    assert wl4["temporary_symbols"] == ["6199"]
    # Normal flow read (GET /orderbook/6199 without temporary=True, or GET /quote/6199)
    try:
        proxy.quote("6199")
    except HTTPException:
        pass
    assert ("board_lot", "6199") not in proxy._temporary_watch_symbols
    rej_promoted = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["6199"]))
    assert rej_promoted["status"] == "rejected"
    assert rej_promoted["rejected"]["6199"]["reason"] == "active_non_temporary_watch"

    # Restart simulation: 8999 (temporary) never persisted; 2454 & 6199 (normal/promoted) persist and resume
    proxy.flush_bar_store_for_shutdown(5.0)
    restarted = _load_proxy("shioaji_unsub_restarted", monkeypatch, PROXY_BAR_STORE_BUCKET="test-bucket")
    restarted._bar_store_client = store
    monkeypatch.setattr(restarted, "get_tw_now", proxy.get_tw_now)
    monkeypatch.setattr(restarted, "recover_orderbook_symbol_async", lambda *_a, **_k: None)
    resumed = restarted.resubscribe_from_bar_store()
    assert "board_lot:2454" in resumed
    assert "board_lot:6199" in resumed
    assert "board_lot:8999" not in resumed

    # Manual unwatch max 5 symbols limit
    with pytest.raises(HTTPException) as exc_info:
        proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["1101", "1102", "1103", "1104", "1105", "1106"]))
    assert exc_info.value.status_code == 400
    assert exc_info.value.detail == "unwatch_symbol_limit"

    # Expired normal watch read within 30m is REJECTED (board#1041 Comment #2); once idle >= 30m it CAN be unwatched
    proxy.watched_orderbook_symbols["2303"] = time.time() - 10.0
    recent_unwatch = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2303"]))
    assert recent_unwatch["status"] == "rejected"
    assert recent_unwatch["rejected"]["2303"]["reason"] == "recently_read"
    proxy._symbol_last_read_at[("board_lot", "2303")] = time.time() - (proxy.unsubscribe_idle_seconds() + 10.0)
    expired_unwatch = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2303"]))
    assert expired_unwatch["status"] == "ok"
    assert expired_unwatch["unwatched"] == ["2303"]
    assert "2303" not in proxy.subscribed


def test_kbar_continuity_starts_fresh_after_unsubscribe_and_resubscribe(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_kbar", monkeypatch, PROXY_BAR_STORE_BUCKET="test-bucket")
    store = _FakeBarStore()
    proxy._bar_store_client = store
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_a, **_k: None)
    _install_fake_sdk(proxy, monkeypatch)

    clock = [datetime(2026, 12, 28, 8, 55, 0, tzinfo=proxy.TW_TZ)]
    monkeypatch.setattr(proxy, "get_tw_now", lambda: clock[0])

    # 1. Subscribe at 08:55 and accumulate 09:00, 09:01 bars; flush to bar store
    assert proxy.subscribe_symbol("3211") is True
    first_gen = proxy.tick_subscription_generation["3211"]
    assert proxy.tick_subscribed_at["3211"] == "2026-12-28T08:55:00.000+08:00"
    clock[0] = datetime(2026, 12, 28, 9, 2, 10, tzinfo=proxy.TW_TZ)
    with proxy._state_lock:
        proxy.record_stock_tick("3211", {
            "symbol": "3211", "price": 176.0, "volume": 30, "total_volume": 30,
            "timestamp": "2026-12-28T09:00:05+08:00", "updated_at": "2026-12-28T09:00:05+08:00",
            "session_epoch": proxy._session_epoch,
        })
        proxy.record_stock_tick("3211", {
            "symbol": "3211", "price": 176.5, "volume": 10, "total_volume": 40,
            "timestamp": "2026-12-28T09:01:05+08:00", "updated_at": "2026-12-28T09:01:05+08:00",
            "session_epoch": proxy._session_epoch,
        })
    assert proxy.flush_bar_store_once() == 1

    # 2. Unsubscribe at 10:00 -> continuity metadata cleared
    clock[0] = datetime(2026, 12, 28, 10, 0, 0, tzinfo=proxy.TW_TZ)
    assert proxy.unsubscribe_symbol("3211", "board_lot") is True
    assert "3211" not in proxy.tick_subscribed_at
    assert "3211" not in proxy.tick_subscription_epoch
    assert "3211" not in proxy.tick_subscription_generation
    mid = proxy.kbars_endpoint("3211", start="2026-12-28", end="2026-12-28")
    assert mid["data"] == []
    assert mid["subscribed_at"] is None
    assert mid["tick_continuity"]["stream_live"] is False
    assert mid["tick_continuity"]["restored"] is None

    # 3. Re-subscribe at 10:30 -> starts fresh from 10:30, new generation, does NOT restore pre-gap bars
    clock[0] = datetime(2026, 12, 28, 10, 30, 0, tzinfo=proxy.TW_TZ)
    assert proxy.subscribe_symbol("3211") is True
    assert proxy.restore_symbol_bars("3211") is False  # must NOT pull pre-unsubscribe bars from GCS
    second_gen = proxy.tick_subscription_generation["3211"]
    assert second_gen != first_gen
    assert proxy.tick_subscribed_at["3211"] == "2026-12-28T10:30:00.000+08:00"

    # Immediately at 10:30:05 before new tick -> stream_live is False (old 09:01 tick cleared)
    clock[0] = datetime(2026, 12, 28, 10, 30, 5, tzinfo=proxy.TW_TZ)
    before_tick = proxy.kbars_endpoint("3211", start="2026-12-28", end="2026-12-28")
    assert before_tick["tick_continuity"]["stream_live"] is False
    assert before_tick["tick_continuity"]["restored"] is None

    # New tick arrives at 10:31:10 (volume 5, total_volume 100 after missed trades in gap)
    clock[0] = datetime(2026, 12, 28, 10, 32, 5, tzinfo=proxy.TW_TZ)
    with proxy._state_lock:
        proxy.record_stock_tick("3211", {
            "symbol": "3211", "price": 180.0, "volume": 5, "total_volume": 100,
            "timestamp": "2026-12-28T10:31:10+08:00", "updated_at": "2026-12-28T10:31:10+08:00",
            "session_epoch": proxy._session_epoch,
        })
    after = proxy.kbars_endpoint("3211", start="2026-12-28", end="2026-12-28")
    assert [row["ts"][11:16] for row in after["data"]] == ["10:31"]
    assert after["subscribed_at"] == "2026-12-28T10:30:00.000+08:00"
    c = after["tick_continuity"]
    assert c["subscribed_at"] == "2026-12-28T10:30:00.000+08:00"
    assert c["subscription_generation"] == second_gen
    assert c["restored"] is None
    assert sum(row["volume"] for row in after["data"]) + c["pending_volume"] != c["last_tick_total_volume"]


def test_health_unsubscribe_stats_authenticated_only_and_no_symbol_names(monkeypatch: pytest.MonkeyPatch) -> None:
    svc_tok = "unit-svc-token-unsub-health"
    read_tok = "unit-read-token-unsub-health"
    proxy = _load_proxy(
        "shioaji_unsub_health",
        monkeypatch,
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN=svc_tok,
        PROXY_HEALTH_READ_TOKEN=read_tok,
    )
    fail_once = [True]

    def _on_unsub(_code, _qtype, _odd):
        if fail_once[0]:
            fail_once[0] = False
            raise RuntimeError("transient_error")

    _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    assert proxy.subscribe_symbol("9958") is True
    assert proxy.unsubscribe_symbol("9958", "board_lot") is False
    assert proxy.unsubscribe_symbol("9958", "board_lot") is True

    client = TestClient(proxy.app, raise_server_exceptions=False)
    anon = client.get("/health")
    assert anon.status_code == 200
    anon_body = anon.json()
    assert "unsubscribe_success_count" not in anon_body
    assert "unsubscribe_failure_count" not in anon_body
    assert "last_unsubscribe_at" not in anon_body

    for tok in (svc_tok, read_tok):
        authed = client.get("/health", headers={"Authorization": f"Bearer {tok}"})
        assert authed.status_code == 200
        body = authed.json()
        assert body["unsubscribe_success_count"] == 1
        assert body["unsubscribe_failure_count"] == 1
        assert isinstance(body["last_unsubscribe_at"], str) and body["last_unsubscribe_at"]
        # Unsubscribe telemetry must NEVER include symbol names
        assert "9958" not in json.dumps({
            "unsubscribe_success_count": body["unsubscribe_success_count"],
            "unsubscribe_failure_count": body["unsubscribe_failure_count"],
            "last_unsubscribe_at": body["last_unsubscribe_at"],
        })
        assert "9958" not in authed.text


# ── Mutation-Kill Tests (>= 3 required by SPEC) ──────────────────────────────

def test_mutation_kill_removing_protected_list_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mutation 1: bypassing _protected_reason MUST turn protected-list acceptance test RED."""
    mutated = _load_mutated_proxy(
        "shioaji_mut_no_protected",
        '    if _protected_reason(symbol, normalized_lot, now=current) is not None:\n        return False',
        '    if False:  # MUTATION: removed protected list check\n        return False',
    )
    with pytest.raises(AssertionError):
        _assert_protected_sets_never_unsubscribed(mutated, monkeypatch)


def test_mutation_kill_removing_30min_idle_check(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mutation 2: removing the 30-min post-expiry idle check MUST turn idle-gate acceptance test RED."""
    mutated = _load_mutated_proxy(
        "shioaji_mut_no_30m_idle",
        '    idle_since = _effective_idle_since_locked(symbol, normalized_lot)\n    return (current - idle_since) > unsubscribe_idle_seconds()',
        '    return True  # MUTATION: removed 30-min idle gate',
    )
    with pytest.raises(AssertionError):
        _assert_30m_idle_gate_enforced(mutated, monkeypatch)


def test_mutation_kill_mutating_state_on_broker_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mutation 3: removing subscription state on broker failure MUST turn failure-retention test RED."""
    mutated = _load_mutated_proxy(
        "shioaji_mut_state_on_fail",
        '        except Exception as exc:\n            with _state_lock:\n                _unsubscribe_failure_count += 1\n            print(f"[Shioaji] Unsubscribe failed: lot={lot_type} stream=BidAsk error={type(exc).__name__}", flush=True)\n            return {"ok": False, "failed": True}',
        '        except Exception as exc:\n            with _state_lock:\n                _unsubscribe_failure_count += 1\n                (odd_bidask_subscribed if odd_lot else bidask_subscribed).discard(symbol)  # MUTATION\n            return {"ok": False, "failed": True}',
    )
    with pytest.raises(AssertionError):
        _assert_broker_failure_retains_state(mutated, monkeypatch)


# ── CR r1 regressions: broker state vs local state ──────────────────────────

def _put_book(proxy, symbol: str, age_seconds: float = 0.0, lot_type: str = "board_lot") -> None:
    at = (proxy.get_tw_now() - timedelta(seconds=age_seconds)).isoformat()
    with proxy._state_lock:
        proxy.record_stock_bidask(symbol, {
            "symbol": symbol, "bid_prices": [99.0] * 5, "ask_prices": [100.0] * 5, "bid_volumes": [1] * 5,
            "ask_volumes": [1] * 5, "price": 99.5, "timestamp": at, "updated_at": at, "confirmed_at": at,
            "simtrade": False, "lot_type": lot_type, "session_epoch": proxy._session_epoch,
        }, lot_type)


def _wait_lane(proxy) -> None:
    assert proxy._streaming_control_capacity.acquire(timeout=5.0)
    proxy._streaming_control_capacity.release()
    assert proxy.streaming_control_busy() is False


@pytest.mark.parametrize("slow_stream", ["bidask", "tick"])
def test_late_broker_completion_never_leaves_a_dead_stream_marked_live(
    monkeypatch: pytest.MonkeyPatch, slow_stream: str
) -> None:
    proxy = _load_proxy(f"shioaji_unsub_late_{slow_stream}", monkeypatch)
    live: set[tuple[str, str]] = set()
    slow = [True]
    release_broker = threading.Event()

    def _on_unsub(code, qtype, _odd):
        if slow[0] and qtype == slow_stream:
            release_broker.wait(timeout=5.0)
        live.discard((code, qtype))

    _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub,
                      on_subscribe=lambda code, qtype, _odd: live.add((code, qtype)))
    monkeypatch.setattr(proxy, "streaming_control_timeout_seconds", lambda: 0.05)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    monkeypatch.setattr(proxy, "_wait_for_fresh_orderbook", lambda sym, *_a, **_k: proxy.last_bidasks.get(sym))
    assert proxy.subscribe_symbol("2454") is True
    _put_book(proxy, "2454", age_seconds=1900)
    proxy._watch_expired_at[("board_lot", "2454")] = time.time() - 3600.0
    assert proxy._auto_unsubscribe_once() == []
    release_broker.set()
    _wait_lane(proxy)
    slow[0] = False

    _put_book(proxy, "2317")  # another symbol keeps the stream heartbeat fresh
    status, _payload = proxy._orderbook_payload("2454")
    assert status == 503, "a book whose stream the broker already stopped must not be executable"
    _wait_lane(proxy)
    proxy.batch_quotes(proxy.BatchRequest(symbols=["2454"]))
    proxy._watchdog_once()
    _wait_lane(proxy)
    assert {("2454", "tick"), ("2454", "bidask")} <= live


def test_callback_queued_behind_unsubscribe_does_not_block_resubscribe(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_late_callback", monkeypatch)
    sub_calls, _ = _install_fake_sdk(proxy, monkeypatch)
    assert proxy.subscribe_symbol("2454") is True
    proxy._watch_expired_at[("board_lot", "2454")] = time.time() - 3600.0
    assert proxy._auto_unsubscribe_once() == [("2454", "board_lot")]
    _put_book(proxy, "2454")
    with proxy._state_lock:
        proxy.record_stock_tick("2454", {"price": 99.5, "volume": 1, "timestamp": "2026-12-28T10:00:00"})
    assert "2454" not in proxy.bidask_events and "2454" not in proxy.last_bidasks
    assert "2454" not in proxy.last_ticks and "2454" not in proxy.minute_bars

    sub_calls.clear()
    proxy.watch_orderbook_symbols(["2454"])
    proxy._watchdog_once()
    assert ("2454", "bidask", False) in sub_calls and ("2454", "tick", False) in sub_calls
    _put_book(proxy, "2454")
    assert "2454" in proxy.last_bidasks


def test_rejected_symbols_do_not_starve_other_candidates(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_starvation", monkeypatch)

    def _reject(code, _qtype, _odd):
        if code in ("1101", "1102"):
            raise RuntimeError("broker rejects")

    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_reject)
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])
    for offset, sym in enumerate(("1101", "1102", "2454", "2603")):
        assert proxy.subscribe_symbol(sym) is True
        proxy._watch_expired_at[("board_lot", sym)] = clock[0] - 9000.0 + offset
    proxy._auto_unsubscribe_once()
    assert proxy._auto_unsubscribe_once() == [("2454", "board_lot"), ("2603", "board_lot")]
    assert {"1101", "1102"} <= proxy.subscribed
    clock[0] += 61.0
    unsub_calls.clear()
    proxy._auto_unsubscribe_once()
    assert {code for code, _, _ in unsub_calls} == {"1101", "1102"}, "rejected symbols are retried after the cooldown"


def test_manual_unwatch_keeps_a_normal_watch_that_arrived_after_the_broker_ack(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_manual_late_watch", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    proxy.watch_orderbook_symbols(["2454"], temporary=True)
    assert proxy.subscribe_symbol("2454") is True
    original = proxy._unsubscribe_symbol_impl

    def _then_normal_watch(*args, **kwargs):
        ok = original(*args, **kwargs)
        proxy.watch_orderbook_symbols(["2454"])
        return ok

    monkeypatch.setattr(proxy, "_unsubscribe_symbol_impl", _then_normal_watch)
    result = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2454"]))
    assert result["rejected"] == {"2454": {"reason": "concurrent_access"}}
    assert "2454" in proxy.watched_orderbook_symbols
    proxy._watchdog_once()
    assert "2454" in proxy.subscribed and "2454" in proxy.bidask_subscribed


# ── SA Rulings (12/28): SA #1, SA #2, SA #3 ─────────────────────────────────

def test_sa1_odd_lot_reference_price_stays_board_lot_tick_while_odd_lot_watched(monkeypatch: pytest.MonkeyPatch) -> None:
    """SA #1: board-lot stays subscribed while odd-lot is watched, preserving board-lot tick as odd-lot reference price."""
    proxy = _load_proxy("shioaji_unsub_sa1_refprice", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=60.0, lot_type="board_lot")
    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=7200.0, lot_type="odd_lot")
    assert proxy.subscribe_symbol("2454", lot_type="board_lot") is True
    assert proxy.subscribe_symbol("2454", lot_type="odd_lot") is True

    now_iso = proxy.get_tw_now().isoformat()
    with proxy._state_lock:
        proxy.record_stock_tick("2454", {
            "symbol": "2454", "price": 90.0, "volume": 10, "total_volume": 100,
            "timestamp": now_iso, "updated_at": now_iso, "simtrade": False,
            "intraday_odd": False, "lot_type": "board_lot", "session_epoch": proxy._session_epoch,
        })
    _put_book(proxy, "2454", lot_type="odd_lot")  # mid = 99.5

    # Advance past board_lot expiry + 40m idle while odd_lot watch is still active
    clock[0] = base + 60.0 + 40 * 60.0
    assert proxy._auto_unsubscribe_once() == []
    assert "2454" in proxy.subscribed and "2454" in proxy.bidask_subscribed

    status, payload = proxy._orderbook_payload("2454", refresh=False, lot_type="odd_lot")
    assert status == 200
    assert payload["reference_price_source"] == "board_lot_tick"
    assert payload["price"] == 90.0


def _assert_intraday_idle_not_unsubscribed_below_160(proxy, monkeypatch: pytest.MonkeyPatch) -> None:
    intraday_now = datetime(2026, 12, 28, 10, 30, 0, tzinfo=proxy.TW_TZ)  # Monday 10:30 TW
    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    base = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: base)

    # 79 board-lot symbols = 158 streams (< 160 = 80% of 200)
    for i in range(79):
        sym = f"{3000 + i}"
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
        proxy._watch_expired_at[("board_lot", sym)] = base - 7200.0  # expired 2h ago!
        proxy._symbol_last_read_at[("board_lot", sym)] = base - 7200.0

    assert sum(proxy.subscription_counts().values()) == 158
    assert proxy._auto_unsubscribe_once() == []
    assert unsub_calls == []
    assert sum(proxy.subscription_counts().values()) == 158


def test_sa2_intraday_does_not_unsubscribe_on_idle_below_160_threshold(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """SA #2: during intraday (09:00-13:30), expired+idle symbols are NEVER auto-unsubscribed when total < 160."""
    proxy = _load_proxy("shioaji_unsub_sa2_below160", monkeypatch)
    _assert_intraday_idle_not_unsubscribed_below_160(proxy, monkeypatch)
    out = capsys.readouterr().out
    assert "Intraday auto-unsubscribe" not in out


def test_sa2_intraday_160_threshold_evicts_lru_until_below_160_and_logs_count_only(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """SA #2: during intraday >= 160 (80% of 200), evict least-recently-read down to < 160;
    log a single record with ONLY counts (zero stock ticker symbols)."""
    proxy = _load_proxy(
        "shioaji_unsub_sa2_160_cap",
        monkeypatch,
        SHIOAJI_ORDERBOOK_WATCHLIST="2317",
        SHIOAJI_MARKET_RISK_SYMBOL="0050",
    )
    intraday_now = datetime(2026, 12, 28, 11, 0, 0, tzinfo=proxy.TW_TZ)  # Monday 11:00 TW
    _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    base = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: base)

    # 3 protected symbols (oldest timestamps to prove they are skipped) + 1 board_lot protected by active odd_lot
    # Wait: 4 protected board-lot (0050, 2317, 2330, 2454) + 1 odd_lot (2454) = 10 streams
    # + 77 normal board-lot symbols (4001..4077) = 154 streams -> total = 164 streams (>= 160)
    for idx, sym in enumerate(("0050", "2317", "2330", "2454")):
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
        proxy.watched_orderbook_symbols[sym] = base + 3600.0
        proxy._symbol_last_read_at[("board_lot", sym)] = base - 9000.0 + idx
    proxy.stop_watches["2330"] = {
        "intent_key": "1:2330:2026-12-28:1000:950:full_sell",
        "symbol": "2330", "stop_price": 950.0, "requested_shares": 1000,
        "expires_at_epoch": base + 3600.0,
    }
    assert proxy.subscribe_symbol("2454", lot_type="odd_lot") is True
    proxy.watched_odd_orderbook_symbols["2454"] = base + 3600.0
    proxy._symbol_last_read_at[("odd_lot", "2454")] = base - 10.0  # very recently read

    # 77 normal symbols: 4001 is least recently read, 4002 is 2nd oldest, 4003 is 3rd oldest, 4004 is 4th
    for i in range(1, 78):
        sym = f"{4000 + i}"
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
        proxy.watched_orderbook_symbols[sym] = base - 2000.0  # expired > 30 min ago
        proxy._symbol_last_read_at[("board_lot", sym)] = base - 5600.0 + i * 10.0

    assert sum(proxy.subscription_counts().values()) == 164
    capsys.readouterr()  # clear setup output

    # Round 1: 164 -> 160 (evicts 2 oldest non-protected: 4001, 4002; max 2 per round)
    r1 = proxy._auto_unsubscribe_once()
    assert r1 == [("4001", "board_lot"), ("4002", "board_lot")]
    assert sum(proxy.subscription_counts().values()) == 160
    assert "4001" not in proxy.watched_orderbook_symbols and "4002" not in proxy.watched_orderbook_symbols
    out1 = capsys.readouterr().out
    lines1 = [ln for ln in out1.splitlines() if ln.strip()]
    assert len(lines1) == 1, f"Expected exactly 1 intraday log line, got: {lines1}"
    assert "Intraday auto-unsubscribe:" in lines1[0]
    assert "count=2" in lines1[0]
    for sym in ("4001", "4002", "0050", "2317", "2330", "2454"):
        assert sym not in out1, f"Ticker {sym} leaked into intraday auto-unsubscribe log: {out1}"

    # Round 2: 160 -> 158 (evicts ONLY 1 symbol: 4003, stops immediately once < 160; 4004 untouched!)
    r2 = proxy._auto_unsubscribe_once()
    assert r2 == [("4003", "board_lot")]
    assert sum(proxy.subscription_counts().values()) == 158
    assert "4003" not in proxy.watched_orderbook_symbols
    assert "4004" in proxy.subscribed and "4004" in proxy.bidask_subscribed
    out2 = capsys.readouterr().out
    lines2 = [ln for ln in out2.splitlines() if ln.strip()]
    assert len(lines2) == 1, f"Expected exactly 1 intraday log line, got: {lines2}"
    assert "Intraday auto-unsubscribe:" in lines2[0]
    assert "count=1" in lines2[0]
    assert "4003" not in out2 and "4004" not in out2

    # Round 3: 158 < 160 -> no-op, no log!
    assert proxy._auto_unsubscribe_once() == []
    assert capsys.readouterr().out == ""

    # All protected symbols remained subscribed
    for prot in ("0050", "2317", "2330", "2454"):
        assert prot in proxy.subscribed and prot in proxy.bidask_subscribed
    assert "2454" in proxy.odd_tick_subscribed and "2454" in proxy.odd_bidask_subscribed


def test_sa2_post_close_applies_60_plus_30_rule_and_session_boundaries(monkeypatch: pytest.MonkeyPatch) -> None:
    """SA #2: 09:00 <= t < 13:30 weekday is intraday; 13:30+ and weekends use post-close 60+30m cleanup."""
    proxy = _load_proxy("shioaji_unsub_sa2_postclose", monkeypatch)
    # Verify exact session boundaries
    assert proxy._is_intraday_session(datetime(2026, 12, 28, 8, 59, 59, tzinfo=proxy.TW_TZ)) is False
    assert proxy._is_intraday_session(datetime(2026, 12, 28, 9, 0, 0, tzinfo=proxy.TW_TZ)) is True
    assert proxy._is_intraday_session(datetime(2026, 12, 28, 13, 29, 59, tzinfo=proxy.TW_TZ)) is True
    assert proxy._is_intraday_session(datetime(2026, 12, 28, 13, 30, 0, tzinfo=proxy.TW_TZ)) is False
    assert proxy._is_intraday_session(datetime(2026, 12, 26, 10, 30, 0, tzinfo=proxy.TW_TZ)) is False  # Saturday

    # At 13:30 (post-close) with only 2 streams (< 160), 60+30m rule cleans up expired idle symbol
    post_close = datetime(2026, 12, 28, 13, 30, 0, tzinfo=proxy.TW_TZ)
    _install_fake_sdk(proxy, monkeypatch, tw_now=post_close)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=3600.0)
    assert proxy.subscribe_symbol("2454") is True
    # 60m + 29m -> still subscribed
    clock[0] = base + 3600.0 + 29 * 60.0
    assert proxy._auto_unsubscribe_once() == []
    assert "2454" in proxy.subscribed
    # 60m + 31m -> unsubscribed even though total is only 2 (< 160)
    clock[0] = base + 3600.0 + 31 * 60.0
    assert proxy._auto_unsubscribe_once() == [("2454", "board_lot")]
    assert "2454" not in proxy.subscribed and "2454" not in proxy.bidask_subscribed


def test_sa2_unsubscribed_symbol_resubscribes_successfully_on_next_read(monkeypatch: pytest.MonkeyPatch) -> None:
    """SA #2: a symbol cancelled by auto-unsubscribe MUST re-subscribe cleanly on the next read
    (tested for intraday-evicted board_lot via /orderbook & /quote, and odd_lot via /orderbook)."""
    proxy = _load_proxy("shioaji_unsub_sa2_resub", monkeypatch)
    intraday_now = datetime(2026, 12, 28, 11, 15, 0, tzinfo=proxy.TW_TZ)
    sub_calls, _ = _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    base = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: base)

    # Fill 80 board-lot symbols (= 160 streams) so oldest (5001) gets intraday-evicted
    for i in range(1, 81):
        sym = f"{5000 + i}"
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
        proxy.watched_orderbook_symbols[sym] = base - 2000.0  # expired > 30 min ago
        proxy._symbol_last_read_at[("board_lot", sym)] = base - 5600.0 + i * 10.0

    assert proxy._auto_unsubscribe_once() == [("5001", "board_lot")]
    assert "5001" not in proxy.subscribed and "5001" not in proxy.bidask_subscribed
    assert ("board_lot", "tick", "5001") in proxy._unsubscribed_streams
    assert ("board_lot", "bidask", "5001") in proxy._unsubscribed_streams

    # 1) Next read via GET /orderbook/5001 -> triggers recovery -> re-subscribes Tick + BidAsk & serves fresh book!
    sub_calls.clear()

    def _sync_recover(sym: str, reason: str, lot_type: str = "board_lot") -> None:
        proxy.recover_orderbook_symbol(sym, reason, lot_type)
        # Simulate broker immediately pushing fresh book + trade tick after re-subscribe
        _put_book(proxy, sym, lot_type=lot_type)
        now_iso = proxy.get_tw_now().isoformat()
        with proxy._state_lock:
            proxy.record_stock_tick(sym, {
                "symbol": sym, "price": 123.5, "volume": 5, "total_volume": 50,
                "timestamp": now_iso, "updated_at": now_iso, "simtrade": False,
                "intraday_odd": lot_type == "odd_lot", "lot_type": lot_type,
                "session_epoch": proxy._session_epoch,
            })

    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", _sync_recover)
    book = proxy.orderbook("5001")
    assert book["status"] == "ok"
    assert book["symbol"] == "5001"
    assert "5001" in proxy.subscribed and "5001" in proxy.bidask_subscribed
    assert ("5001", "tick", False) in sub_calls and ("5001", "bidask", False) in sub_calls
    assert ("board_lot", "tick", "5001") not in proxy._unsubscribed_streams
    assert ("board_lot", "bidask", "5001") not in proxy._unsubscribed_streams

    # 2) Evict 5002 via intraday cap, then read via GET /quote/5002 -> re-subscribes & next read returns 200!
    assert proxy._auto_unsubscribe_once() == [("5002", "board_lot")]
    assert "5002" not in proxy.subscribed and "5002" not in proxy.bidask_subscribed
    sub_calls.clear()
    with pytest.raises(HTTPException) as exc_info:
        proxy.quote("5002")
    assert exc_info.value.status_code == 503
    assert "5002" in proxy.subscribed and "5002" in proxy.bidask_subscribed
    assert ("5002", "tick", False) in sub_calls and ("5002", "bidask", False) in sub_calls
    # Subsequent read immediately gets fresh streaming tick!
    q = proxy.quote("5002")
    assert q["status"] == "ok"
    assert q["data"]["price"] == 123.5

    # 3) Odd-lot cancelled -> re-subscribes cleanly on next GET /orderbook/{sym}?lot_type=odd_lot
    assert proxy.subscribe_symbol("6001", lot_type="odd_lot") is True
    assert proxy.unsubscribe_symbol("6001", lot_type="odd_lot") is True
    assert "6001" not in proxy.odd_tick_subscribed and "6001" not in proxy.odd_bidask_subscribed
    sub_calls.clear()
    odd_book = proxy.orderbook("6001", lot_type="odd_lot")
    assert odd_book["status"] == "ok"
    assert odd_book["lot_type"] == "odd_lot"
    assert "6001" in proxy.odd_tick_subscribed and "6001" in proxy.odd_bidask_subscribed
    assert ("6001", "tick", True) in sub_calls and ("6001", "bidask", True) in sub_calls


def test_sa3_manual_unwatch_exempt_from_intraday_160_gate_but_protected_list_blocks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SA #3: manual /orderbook/unwatch works intraday even when total << 160, while protected list still blocks."""
    proxy = _load_proxy(
        "shioaji_unsub_sa3_manual",
        monkeypatch,
        SHIOAJI_ORDERBOOK_WATCHLIST="2317",
        SHIOAJI_MARKET_RISK_SYMBOL="0050",
    )
    intraday_now = datetime(2026, 12, 28, 10, 45, 0, tzinfo=proxy.TW_TZ)  # Monday 10:45 TW (intraday)
    _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    monkeypatch.setattr(
        proxy,
        "recover_orderbook_symbol_async",
        lambda sym, _reason, lt="board_lot": (
            proxy.watch_orderbook_symbols([sym], lot_type=lt, preserve_temporary=True)
            and proxy.subscribe_symbol(sym, lot_type=lt)
        ),
    )
    base = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: base)

    # Subscribe protected symbols + 1 temporary (8999) + 1 expired normal (2603) -> total = 14 streams (<< 160)
    for sym in ("0050", "2317", "2330", "2454", "2603"):
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
    proxy.stop_watches["2330"] = {
        "intent_key": "1:2330:2026-12-28:1000:950:full_sell",
        "symbol": "2330", "stop_price": 950.0, "requested_shares": 1000,
        "expires_at_epoch": base + 3600.0,
    }
    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=3600.0, lot_type="odd_lot")
    assert proxy.subscribe_symbol("2454", lot_type="odd_lot") is True
    proxy._watch_expired_at[("board_lot", "2603")] = base - 7200.0
    proxy.orderbook_watchlist(proxy.BatchRequest(symbols=["8999"], temporary=True))
    assert sum(proxy.subscription_counts().values()) == 14  # way below 160

    # Auto-unsubscribe MUST NOT touch 2603 or 8999 during intraday below 160
    assert proxy._auto_unsubscribe_once() == []
    assert "2603" in proxy.subscribed and "8999" in proxy.subscribed

    # Manual unwatch IS exempt from intraday 160 gate -> succeeds for temporary (8999) & expired (2603)
    res_ok = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["8999", "2603"], lot_type="board_lot"))
    assert res_ok["status"] == "ok"
    assert res_ok["unwatched"] == ["8999", "2603"]
    assert res_ok["rejected"] == {}
    assert "8999" not in proxy.subscribed and "2603" not in proxy.subscribed

    # Protected list STILL blocks manual unwatch during intraday (including SA #1 active_odd_lot_watch!)
    res_prot = proxy.orderbook_unwatch(
        proxy.UnwatchRequest(symbols=["0050", "2317", "2330", "2454", "TAIEX"], lot_type="board_lot")
    )
    assert res_prot["status"] == "rejected"
    assert res_prot["unwatched"] == []
    assert res_prot["rejected"]["0050"]["reason"] == "protected:market_risk_symbol"
    assert res_prot["rejected"]["2317"]["reason"] == "protected:static_watchlist"
    assert res_prot["rejected"]["2330"]["reason"] == "protected:active_stop_watch"
    assert res_prot["rejected"]["2454"]["reason"] == "protected:active_odd_lot_watch"
    assert res_prot["rejected"]["TAIEX"]["reason"] == "protected:market_ticker"
    for prot in ("0050", "2317", "2330", "2454"):
        assert prot in proxy.subscribed and prot in proxy.bidask_subscribed


def test_intraday_at_threshold_keeps_watched_and_recently_read_symbols(monkeypatch: pytest.MonkeyPatch) -> None:
    """At or above 160, holdings/candidates still watched or still being read are never cancelled."""
    proxy = _load_proxy("shioaji_unsub_intraday_keep_active", monkeypatch)
    intraday_now = datetime(2026, 12, 28, 10, 30, 0, tzinfo=proxy.TW_TZ)
    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    symbols = [f"{7000 + i}" for i in range(80)]  # 160 streams
    for sym in symbols:
        proxy.watch_orderbook_symbols([sym], ttl_seconds=3600.0)
        assert proxy.subscribe_symbol(sym) is True
        proxy.minute_bars[sym].append({"ts": "2026-12-28T09:00:00+08:00"})

    # Watch still valid (e.g. prewarmed before the open, not read since).
    clock[0] = base + 3500.0
    assert proxy._auto_unsubscribe_once() == []
    # Watch expired, but /quotes keeps reading them (cache hits do not renew the watch).
    clock[0] = base + 3600.0 + 45 * 60.0
    for sym in symbols[1:]:
        proxy._record_symbol_read(sym)
    # Only the one nobody reads goes; the total is below 160 afterwards.
    assert proxy._auto_unsubscribe_once() == [(symbols[0], "board_lot")]
    assert {code for code, _, _ in unsub_calls} == {symbols[0]}
    assert all(proxy.minute_bars[sym] for sym in symbols[1:])


def test_watchdog_loop_cleans_up_after_market_hours(monkeypatch: pytest.MonkeyPatch) -> None:
    """After 13:35 the loop skips _watchdog_once; it must still run the 60+30 min cleanup."""
    proxy = _load_proxy("shioaji_unsub_postclose_loop", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch, tw_now=datetime(2026, 12, 28, 15, 10, 0, tzinfo=proxy.TW_TZ))
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])
    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=3600.0)
    assert proxy.subscribe_symbol("2454") is True
    monkeypatch.setattr(proxy, "is_market_hours", lambda: False)
    rounds = iter([False, True])  # one round, then stop
    monkeypatch.setattr(proxy, "_watchdog_stop", SimpleNamespace(wait=lambda _seconds: next(rounds)))
    clock[0] = base + 3600.0 + 31 * 60.0

    proxy._watchdog_loop()
    assert sum(proxy.subscription_counts().values()) == 0


def test_mutation_kill_removing_intraday_160_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mutation 4 (SA #2): disabling _is_intraday_session MUST turn the intraday <160 protection test RED."""
    mutated = _load_mutated_proxy(
        "shioaji_mut_no_intraday_gate",
        '    intraday = _is_intraday_session()\n    threshold = intraday_unsubscribe_threshold()',
        '    intraday = False  # MUTATION: removed intraday 160 gate\n    threshold = intraday_unsubscribe_threshold()',
    )
    with pytest.raises(AssertionError):
        _assert_intraday_idle_not_unsubscribed_below_160(mutated, monkeypatch)


# ── SA Rulings (12/29): 200-Cap Eviction, Cap Exhaustion Error+Alert, 180 Alert ─

class _FakeWebhookResponse:
    def __init__(self, status: int = 204) -> None:
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


def test_sa2_200_cap_evicts_single_lru_non_protected_symbol_for_holding_candidate_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SA #2 (12/29): At the 200-stream cap, when a holding/candidate/order symbol subscribes,
    evict ONLY the single least-recently-read non-protected symbol (never protected symbols) to make room."""
    proxy = _load_proxy(
        "shioaji_unsub_sa2_200cap_evict",
        monkeypatch,
        SHIOAJI_ORDERBOOK_WATCHLIST="2317",
        SHIOAJI_MARKET_RISK_SYMBOL="0050",
        SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS="120",
    )
    intraday_now = datetime(2026, 12, 29, 10, 30, 0, tzinfo=proxy.TW_TZ)
    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    base = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: base)

    # 4 protected board-lot (0050, 2317, 2330 stop-watch, 2454 active-odd-lot-watch) + 1 odd-lot (2454) = 10 streams
    # Give protected symbols the OLDEST read timestamps to prove protection overrides LRU!
    for idx, sym in enumerate(("0050", "2317", "2330", "2454")):
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
        proxy.watched_orderbook_symbols[sym] = base + 3600.0
        proxy._symbol_last_read_at[("board_lot", sym)] = base - 99_000.0 + idx
    proxy.stop_watches["2330"] = {
        "intent_key": "1:2330:2026-12-29:1000:950:full_sell",
        "symbol": "2330", "stop_price": 950.0, "requested_shares": 1000,
        "expires_at_epoch": base + 3600.0,
    }
    assert proxy.subscribe_symbol("2454", lot_type="odd_lot") is True
    proxy.watched_odd_orderbook_symbols["2454"] = base + 3600.0
    proxy._symbol_last_read_at[("odd_lot", "2454")] = base - 10.0  # recently read

    # Fill remaining 190 streams with 95 active (non-expired!) non-protected board-lot symbols (4001..4095)
    # 4001 has the oldest last_read_at, 4002 is second oldest, ..., 4095 is most recent.
    for i in range(1, 96):
        sym = f"{4000 + i}"
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
        proxy.watched_orderbook_symbols[sym] = base + 3600.0  # still actively watched!
        proxy._symbol_last_read_at[("board_lot", sym)] = base - 5000.0 + i * 10.0

    assert sum(proxy.subscription_counts().values()) == 200
    unsub_calls.clear()

    # Subscribing a new holding/candidate/order symbol 9001 evicts ONLY 4001 (single LRU non-protected).
    assert proxy.subscribe_symbol("9001", lot_type="board_lot") is True
    assert sum(proxy.subscription_counts().values()) == 200
    assert "9001" in proxy.subscribed and "9001" in proxy.bidask_subscribed
    assert "4001" not in proxy.subscribed and "4001" not in proxy.bidask_subscribed
    assert "4001" not in proxy.watched_orderbook_symbols
    assert {code for code, _, _ in unsub_calls} == {"4001"}
    # 2nd oldest (4002) and every protected symbol remain subscribed!
    assert "4002" in proxy.subscribed and "4002" in proxy.bidask_subscribed
    for prot in ("0050", "2317", "2330", "2454"):
        assert prot in proxy.subscribed and prot in proxy.bidask_subscribed
    assert "2454" in proxy.odd_tick_subscribed and "2454" in proxy.odd_bidask_subscribed
    assert proxy._subscription_cap_eviction_count == 1

    # A temporary measurement watch at 200 cap must NEVER evict normal symbols -> explicit error + alert!
    proxy.watch_orderbook_symbols(["8999"], lot_type="board_lot", temporary=True)
    unsub_calls.clear()
    with pytest.raises(proxy.SubscriptionCapacityError) as exc_info:
        proxy.subscribe_symbol("8999", lot_type="board_lot")
    assert exc_info.value.reason == "subscription_cap_eviction_disallowed"
    assert unsub_calls == []
    assert "4002" in proxy.subscribed and "8999" not in proxy.subscribed


def test_sa2_200_cap_all_protected_returns_explicit_error_and_emits_alert(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SA #2 (12/29): When all 200 streams are protected (no evictable symbol), subscribe & HTTP endpoints
    MUST return an explicit error AND emit a Discord/operational alert (never fail silently, never leak URL)."""
    synthetic_webhook = "https://discord.invalid/api/webhooks/123456789/synthetic-secret-token"
    proxy = _load_proxy(
        "shioaji_unsub_sa2_200cap_allprot",
        monkeypatch,
        ENVIRONMENT="production",
        PROXY_SERVICE_TOKEN="unit-service-token",
        SHIOAJI_MARKET_RISK_SYMBOL="0050",
        SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS="120",
        DISCORD_WEBHOOK_URL=synthetic_webhook,
    )
    intraday_now = datetime(2026, 12, 29, 10, 45, 0, tzinfo=proxy.TW_TZ)
    sub_calls, unsub_calls = _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    base = 1_800_000_000.0
    monkeypatch.setattr(proxy.time, "time", lambda: base)

    posted: list[tuple[str, dict]] = []

    def _fake_urlopen(req, timeout=None):
        posted.append((req.full_url, json.loads(req.data.decode("utf-8"))))
        return _FakeWebhookResponse(204)

    monkeypatch.setattr(proxy.urllib.request, "urlopen", _fake_urlopen)

    # Fill all 200 streams with 100 protected symbols (0050 + 99 active stop-watch holdings)
    assert proxy.subscribe_symbol("0050", lot_type="board_lot") is True
    for i in range(1, 100):
        sym = f"{6000 + i}"
        assert proxy.subscribe_symbol(sym, lot_type="board_lot") is True
        proxy.stop_watches[sym] = {
            "intent_key": f"1:{sym}:2026-12-29:1000:100:full_sell",
            "symbol": sym, "stop_price": 100.0, "requested_shares": 1000,
            "expires_at_epoch": base + 3600.0,
        }
    assert sum(proxy.subscription_counts().values()) == 200
    # Clear 180-threshold alert from setup so we inspect cap-exhaustion alerts cleanly
    posted.clear()
    sub_calls.clear()
    unsub_calls.clear()
    capsys.readouterr()

    # 1) Direct subscribe_symbol -> raises SubscriptionCapacityError + emits Discord & stdout alert!
    with pytest.raises(proxy.SubscriptionCapacityError) as exc_info:
        proxy.subscribe_symbol("9999", lot_type="board_lot")
    assert exc_info.value.symbol == "9999"
    assert exc_info.value.total == 200
    assert exc_info.value.limit == 200
    assert exc_info.value.reason == "subscription_cap_no_evictable_symbol"
    assert "9999" not in proxy.subscribed and "9999" not in proxy.bidask_subscribed
    assert sub_calls == [] and unsub_calls == []
    assert proxy._subscription_capacity_error_count == 1
    assert proxy.orderbook_watch_rejections["board_lot:9999"]["reason"] == "subscription_limit_exceeded"
    assert len(posted) == 1
    assert posted[0][0] == synthetic_webhook
    assert "subscription_cap_exhausted" in posted[0][1]["content"]
    out = capsys.readouterr().out
    assert "[Shioaji][ALERT]" in out and "subscription_cap_exhausted" in out
    assert synthetic_webhook not in out, "Discord webhook URL must never leak into logs"

    # 2) HTTP endpoints also return explicit 429 / subscription_limit_exceeded + alert (no silent 200/503)!
    auth_header = "Bearer unit-service-token"
    with pytest.raises(HTTPException) as wl_exc:
        proxy.orderbook_watchlist(proxy.BatchRequest(symbols=["9998"]), authorization=auth_header)
    assert wl_exc.value.status_code == 429
    assert wl_exc.value.detail["error"] == "subscription_limit_exceeded"
    assert "9998" not in proxy.watched_orderbook_symbols

    with pytest.raises(HTTPException) as ob_exc:
        proxy.orderbook("9997", authorization=auth_header)
    assert ob_exc.value.status_code == 429
    assert ob_exc.value.detail["status"] == "subscription_limit_exceeded"

    with pytest.raises(HTTPException) as obs_exc:
        proxy.batch_orderbooks(proxy.BatchRequest(symbols=["9996"]), authorization=auth_header)
    assert obs_exc.value.status_code == 503  # Worker reads per-symbol errors only from 503
    assert obs_exc.value.detail["errors"]["9996"]["status"] == "subscription_limit_exceeded"

    with pytest.raises(HTTPException) as q_exc:
        proxy.quote("9995", authorization=auth_header)
    assert q_exc.value.status_code == 429
    assert q_exc.value.detail["status"] == "subscription_limit_exceeded"

    qs = proxy.batch_quotes(proxy.BatchRequest(symbols=["9994"]), authorization=auth_header)
    assert qs["errors"]["9994"]["status"] == "subscription_limit_exceeded"

    with pytest.raises(HTTPException) as sw_exc:
        proxy.register_stop_watches(
            proxy.StopWatchRequest(watches=[proxy.StopWatchItem(
                intent_key="1:9993:2026-12-29:1000:50:full_sell",
                symbol="9993",
                requested_shares=1000,
                stop_price=50.0,
                stop_version="v1",
            )]),
            authorization=auth_header,
        )
    assert sw_exc.value.status_code == 429
    assert sw_exc.value.detail["error"] == "subscription_limit_exceeded"
    assert "9993" not in proxy.stop_watches

    # All 7 rejections are counted; Discord gets one message per 10 minutes, without any symbol
    assert len(posted) == 1
    assert "9999" not in json.dumps(posted[0][1])
    assert proxy._subscription_capacity_error_count == 7

    # 3) /health hardening: anonymous stays minimal; authenticated exposes counts with zero URL/symbol leaks
    anon = proxy.health(authorization=None)
    assert anon == {"status": "ok", "service": "shioaji-proxy", "ok": True}
    authed = proxy.health(authorization=auth_header)
    assert authed["stream_subscription_limit"] == 200
    assert authed["subscription_warn_threshold"] == 180
    assert authed["subscription_capacity_error_count"] == 7
    assert authed["last_subscription_alert_type"] == "subscription_cap_exhausted"
    assert authed["discord_alert_configured"] is True
    assert synthetic_webhook not in json.dumps(authed)
    # All 100 protected symbols untouched
    assert sum(proxy.subscription_counts().values()) == 200


def test_sa3_180_threshold_alert_fires_once_per_day_dedup_after_send(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SA #3 (12/29): Alert fires when subscriptions reach 180, strictly once per TW day,
    and dedup-after-send guarantees a failed delivery is NOT deduped and retries until 2xx."""
    import urllib.error

    synthetic_webhook = "https://discord.invalid/api/webhooks/987654321/synthetic-warn-token"
    proxy = _load_proxy(
        "shioaji_unsub_sa3_180_alert",
        monkeypatch,
        DISCORD_WEBHOOK_URL=synthetic_webhook,
    )
    current_day = [datetime(2026, 12, 28, 10, 0, 0, tzinfo=proxy.TW_TZ)]
    _install_fake_sdk(proxy, monkeypatch, tw_now=current_day[0])
    monkeypatch.setattr(proxy, "get_tw_now", lambda: current_day[0])
    monkeypatch.setattr(proxy, "ALERT_RETRY_SECONDS", 0.0)  # the wait after a failure has its own test

    # First delivery attempt fails (HTTP 503); subsequent attempts succeed (HTTP 204).
    outcomes = iter(["fail_503", "ok", "ok"])
    deliveries: list[tuple[str, dict]] = []

    def _fake_urlopen(req, timeout=None):
        mode = next(outcomes)
        body = json.loads(req.data.decode("utf-8"))
        deliveries.append((mode, body))
        if mode == "fail_503":
            raise urllib.error.HTTPError(req.full_url, 503, "Service Unavailable", {}, None)
        return _FakeWebhookResponse(204)

    monkeypatch.setattr(proxy.urllib.request, "urlopen", _fake_urlopen)

    # 89 board-lot symbols = 178 streams (< 180) -> ZERO alerts!
    for i in range(1, 90):
        assert proxy.subscribe_symbol(f"{7000 + i}", lot_type="board_lot") is True
    assert sum(proxy.subscription_counts().values()) == 178
    assert deliveries == []
    assert proxy._subscription_warn_alert_date is None

    # 90th symbol reaches 180 streams -> first attempt fails (503) -> MUST NOT stamp dedup!
    capsys.readouterr()
    assert proxy.subscribe_symbol("7090", lot_type="board_lot") is True
    assert sum(proxy.subscription_counts().values()) == 180
    assert len(deliveries) == 1 and deliveries[0][0] == "fail_503"
    assert proxy._subscription_warn_alert_date is None, "dedup-after-send must not stamp date on failed delivery"
    assert proxy._subscription_warn_alert_count == 0
    out_fail = capsys.readouterr().out
    assert synthetic_webhook not in out_fail

    # 91st symbol (182 streams >= 180) -> retries and succeeds -> stamps dedup for 2026-12-28!
    assert proxy.subscribe_symbol("7091", lot_type="board_lot") is True
    assert sum(proxy.subscription_counts().values()) == 182
    assert len(deliveries) == 2 and deliveries[1][0] == "ok"
    assert proxy._subscription_warn_alert_date == "2026-12-28"
    assert proxy._subscription_warn_alert_count == 1
    assert "subscription_high_water" in deliveries[1][1]["content"]
    assert "total=182/200" in deliveries[1][1]["content"]
    assert "7091" not in deliveries[1][1]["content"], "180 warn alert must carry counts only (no ticker symbols)"

    # 92nd symbol (184 streams) & watchdog tick on SAME day -> deduped (NO extra send)!
    assert proxy.subscribe_symbol("7092", lot_type="board_lot") is True
    assert proxy._maybe_emit_subscription_warn_alert() is False
    assert len(deliveries) == 2
    assert proxy._subscription_warn_alert_count == 1

    # Advance to NEXT TW day (2026-12-29) -> fires ONCE again for the new day!
    current_day[0] = datetime(2026, 12, 29, 9, 5, 0, tzinfo=proxy.TW_TZ)
    assert proxy._maybe_emit_subscription_warn_alert() is True
    assert len(deliveries) == 3 and deliveries[2][0] == "ok"
    assert proxy._subscription_warn_alert_date == "2026-12-29"
    assert proxy._subscription_warn_alert_count == 2
    assert proxy._maybe_emit_subscription_warn_alert() is False
    assert len(deliveries) == 3


def test_sa3_180_threshold_alert_without_discord_webhook_is_never_counted_as_sent(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """SA 12/29: without DISCORD_WEBHOOK_URL nobody was told: ERROR log and /health say so, without log spam."""
    proxy = _load_proxy("shioaji_unsub_sa3_180_nodiscord", monkeypatch)
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    tw_now = datetime(2026, 12, 29, 10, 0, 0, tzinfo=proxy.TW_TZ)
    _install_fake_sdk(proxy, monkeypatch, tw_now=tw_now)

    for i in range(1, 90):
        assert proxy.subscribe_symbol(f"{8000 + i}", lot_type="board_lot") is True
    capsys.readouterr()

    # Reaching 180 emits exactly 1 ALERT log line
    assert proxy.subscribe_symbol("8090", lot_type="board_lot") is True
    out1 = capsys.readouterr().out
    assert out1.count("[Shioaji][ALERT] type=subscription_high_water") == 1
    errors = [json.loads(line) for line in out1.splitlines() if line.startswith("{")]
    assert [e["severity"] for e in errors] == ["ERROR"]
    assert "discord_webhook_unconfigured" in errors[0]["message"]
    assert proxy._subscription_warn_alert_date is None and proxy._subscription_warn_alert_count == 0

    monkeypatch.setattr(proxy, "SERVICE_TOKEN", "svc")
    authed = proxy.health(authorization="Bearer svc")
    assert authed["total_subscription_count"] == 180 and authed["discord_alert_configured"] is False
    (pending,) = authed["undelivered_alerts"]
    assert pending["type"] == "subscription_high_water" and pending["error"] == "discord_webhook_unconfigured"
    assert "8090" not in json.dumps(authed["undelivered_alerts"])
    assert set(proxy.health(authorization=None)) == {"status", "service", "ok"}

    # Subsequent subscribes on the same day do NOT emit duplicate ALERT lines
    assert proxy.subscribe_symbol("8091", lot_type="board_lot") is True
    assert proxy._maybe_emit_subscription_warn_alert() is False
    out2 = capsys.readouterr().out
    assert "[Shioaji][ALERT]" not in out2


def test_r2_intraday_160_never_evicts_recently_read_active_watches_even_above_180(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r2 / SA #1 (12/29): Above 160 (even at 190 streams), active or recently-read watches are NEVER evicted
    by _auto_unsubscribe_once(), while the 180-threshold alert fires once."""
    proxy = _load_proxy("shioaji_unsub_r2_keep_above180", monkeypatch)
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    intraday_now = datetime(2026, 12, 29, 11, 0, 0, tzinfo=proxy.TW_TZ)
    _, unsub_calls = _install_fake_sdk(proxy, monkeypatch, tw_now=intraday_now)
    base = 1_800_000_000.0
    clock = [base]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # 95 symbols = 190 streams (> 160 and >= 180)
    symbols = [f"{7500 + i}" for i in range(95)]
    for sym in symbols:
        proxy.watch_orderbook_symbols([sym], ttl_seconds=3600.0)
        assert proxy.subscribe_symbol(sym) is True
        proxy.minute_bars[sym].append({"ts": "2026-12-29T09:05:00+08:00"})

    assert sum(proxy.subscription_counts().values()) == 190
    assert proxy._undelivered_alerts["subscription_high_water"]["attempts"] == 1

    # Advance past watch expiry (60m + 45m), but all 95 symbols were read within the last 10m
    clock[0] = base + 3600.0 + 45 * 60.0
    for idx, sym in enumerate(symbols):
        proxy._symbol_last_read_at[("board_lot", sym)] = clock[0] - 600.0 + idx

    # Intraday auto-unsubscribe MUST keep all 95 symbols and their minute_bars intact!
    assert proxy._auto_unsubscribe_once() == []
    assert unsub_calls == []
    assert sum(proxy.subscription_counts().values()) == 190
    assert all(proxy.minute_bars[sym] for sym in symbols)


def test_mutation_kill_sa3_dedup_before_send_caught(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mutation 5 (SA #3): stamping _subscription_warn_alert_date even when delivery failed MUST fail."""
    mutated = _load_mutated_proxy(
        "shioaji_mut_dedup_before_send",
        "            if delivered:\n                _subscription_warn_alert_date = today\n                _subscription_warn_alert_count += 1",
        "            if True:  # MUTATION: dedup even on failed send\n                _subscription_warn_alert_date = today\n                _subscription_warn_alert_count += 1",
    )
    import urllib.error

    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://discord.invalid/api/webhooks/1/mut")
    tw_now = datetime(2026, 12, 29, 10, 0, 0, tzinfo=mutated.TW_TZ)
    _install_fake_sdk(mutated, monkeypatch, tw_now=tw_now)
    monkeypatch.setattr(
        mutated.urllib.request,
        "urlopen",
        lambda req, timeout=None: (_ for _ in ()).throw(
            urllib.error.HTTPError(req.full_url, 503, "down", {}, None)
        ),
    )
    for i in range(1, 91):
        assert mutated.subscribe_symbol(f"{8200 + i}", lot_type="board_lot") is True
    with pytest.raises(AssertionError):
        assert mutated._subscription_warn_alert_date is None


# ── CR r3: full-cap chain eviction, alert isolation, reads of live symbols ─


def _full_cap_proxy(name: str, monkeypatch: pytest.MonkeyPatch, *, boards: int = 80, odds: int = 20, **env: str):
    """Default watch capacity (80 board / 40 odd): 80*2 + 20*2 = 200 streams, everything watched and just read."""
    proxy = _load_proxy(name, monkeypatch, **env)
    _, unsub_calls = _install_fake_sdk(
        proxy, monkeypatch, tw_now=datetime(2026, 12, 29, 10, 30, 0, tzinfo=proxy.TW_TZ)
    )
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", proxy.recover_orderbook_symbol)
    monkeypatch.setattr(proxy, "orderbook_refresh_wait_seconds", lambda: 0.0)
    board = [f"{10000 + i}" for i in range(boards)]
    odd = [f"{20000 + i}" for i in range(odds)]
    for lot, symbols in (("board_lot", board), ("odd_lot", odd)):
        for sym in symbols:
            proxy.watch_orderbook_symbols([sym], lot_type=lot)
            assert proxy.subscribe_symbol(sym, lot_type=lot) is True
            if lot == "board_lot":
                proxy.minute_bars[sym].append({"ts": "2026-12-29T09:05:00+08:00"})
    unsub_calls.clear()
    return proxy, unsub_calls, clock, board, odd


def test_r3_one_new_symbol_at_full_cap_never_starts_a_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy, unsub_calls, clock, board, odd = _full_cap_proxy("shioaji_r3_chain", monkeypatch)
    polled = [("board_lot", s) for s in board] + [("odd_lot", s) for s in [*odd, "29999"]]
    for _ in range(5):
        for lot, sym in polled:
            clock[0] += 0.05
            proxy._orderbook_payload(sym, lot_type=lot)
    assert "29999" in proxy.odd_bidask_subscribed
    assert proxy._subscription_cap_eviction_count == 1
    unsub_calls = [call for call in unsub_calls if call[1] == "tick"]  # BidAsk alone is a refresh, not an eviction
    assert len({(code, odd_flag) for code, _, odd_flag in unsub_calls}) == 1
    assert sum(bool(proxy.minute_bars.get(s)) for s in board) >= len(board) - 1
    assert proxy._subscription_capacity_error_count > 0  # the evicted one is refused loudly, not silently

    # Once something has really been left unread, the evicted symbol may come back.
    victim_code, _, victim_odd = unsub_calls[0]
    victim_lot = "odd_lot" if victim_odd else "board_lot"
    clock[0] += proxy.CAP_EVICTED_VICTIM_IDLE_SECONDS + 1
    proxy.watch_orderbook_symbols([victim_code], lot_type=victim_lot)
    assert proxy.subscribe_symbol(victim_code, lot_type=victim_lot) is True


def test_r3_slow_discord_never_holds_quotes_and_rejections_are_coalesced(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy, _, clock, _, _ = _full_cap_proxy(
        "shioaji_r3_slow_discord", monkeypatch, DISCORD_WEBHOOK_URL="https://discord.invalid/api/webhooks/1/x"
    )
    monkeypatch.setattr(proxy, "_protected_reason", lambda *_a, **_k: "test")
    release, entered, done = threading.Event(), threading.Event(), threading.Event()
    bodies: list[str] = []

    def _slow(req, timeout=None):
        bodies.append(req.data.decode("utf-8"))
        entered.set()
        assert release.wait(10)
        return _FakeWebhookResponse(204)

    monkeypatch.setattr(proxy.urllib.request, "urlopen", _slow)

    def _threaded(target):
        def run():
            target()
            done.set()

        threading.Thread(target=run, daemon=True).start()

    monkeypatch.setattr(proxy, "_start_alert_thread", _threaded)
    symbols = [f"{30000 + i}" for i in range(10)]
    # Returns while Discord is still hanging (release is not set yet).
    result = proxy.batch_quotes(proxy.BatchRequest(symbols=symbols))
    assert set(result["errors"]) == set(symbols)
    assert entered.wait(5) and not done.is_set()
    release.set()
    assert done.wait(5)
    proxy.batch_quotes(proxy.BatchRequest(symbols=symbols))
    assert len(bodies) == 1 and not any(sym in bodies[0] for sym in symbols)
    assert proxy._subscription_capacity_error_count == 20

    done.clear()
    clock[0] += proxy.CAP_ALERT_INTERVAL_SECONDS + 1
    proxy.batch_quotes(proxy.BatchRequest(symbols=symbols[:1]))
    assert done.wait(5) and len(bodies) == 2


def test_r3_real_alert_thread_is_daemon() -> None:
    spec = importlib.util.spec_from_file_location("shioaji_r3_alert_thread", MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    seen: list[tuple[bool, bool]] = []
    ran = threading.Event()

    def _target():
        seen.append((threading.current_thread().daemon, threading.current_thread() is threading.main_thread()))
        ran.set()

    module._start_alert_thread(_target)
    assert ran.wait(5) and seen == [(True, False)]


def test_r3_live_half_subscribed_symbol_is_still_readable_at_full_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    """Odd-lot Tick subscribe may fail while BidAsk works; that live book must not turn into a 429."""
    proxy, _, _, _, odd = _full_cap_proxy("shioaji_r3_half", monkeypatch)
    sym = odd[0]
    proxy.odd_tick_subscribed.discard(sym)
    proxy.subscribed.add("19999")  # keep the total at 200
    monkeypatch.setattr(proxy, "_protected_reason", lambda *_a, **_k: "test")
    assert sum(proxy.subscription_counts().values()) == 200
    now = proxy.get_tw_now().isoformat()
    proxy.last_odd_bidasks[sym] = {
        "symbol": sym, "bid_prices": [100.0], "bid_volumes": [1], "ask_prices": [100.5], "ask_volumes": [1],
        "price": 100.25, "timestamp": now, "updated_at": now, "confirmed_at": now,
        "session_epoch": 3, "lot_type": "odd_lot", "intraday_odd": True,
    }
    code, body = proxy._orderbook_payload(sym, lot_type="odd_lot")
    assert (code, body["status"]) == (200, "ok")
    assert proxy._subscription_capacity_error_count == 0


def test_r3_failing_broker_unsubscribe_stops_after_three_symbols(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy, _, _, _, _ = _full_cap_proxy("shioaji_r3_bounded", monkeypatch)
    tried: list[str] = []

    def _fail(contract, quote_type, version, intraday_odd=False):
        tried.append(contract.code)
        raise RuntimeError("broker down")

    monkeypatch.setattr(proxy.api.quote, "unsubscribe", _fail)
    for sym in ("30001", "30002"):
        with pytest.raises(proxy.SubscriptionCapacityError):
            proxy.subscribe_symbol(sym)
    # three each, and the second request does not retry the ones that just failed
    assert len(tried) == len(set(tried)) == 2 * proxy.CAP_EVICTION_MAX_ATTEMPTS


def test_r3_batch_cannot_promise_the_last_slot_twice(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy, _, _, _, _ = _full_cap_proxy("shioaji_r3_last_slot", monkeypatch, boards=79)
    monkeypatch.setattr(proxy, "_protected_reason", lambda *_a, **_k: "test")
    assert sum(proxy.subscription_counts().values()) == 198
    # In production the subscribe runs on another thread, so the first symbol is not subscribed yet here.
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_a, **_k: None)
    result = proxy.batch_quotes(proxy.BatchRequest(symbols=["30001", "30002"]))
    assert result["errors"]["30001"].get("status") != "subscription_limit_exceeded"
    assert result["errors"]["30002"]["status"] == "subscription_limit_exceeded"


def test_r3_auto_unsubscribe_rechecks_a_symbol_read_after_it_was_picked(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy, unsub_calls, clock, board, _ = _full_cap_proxy("shioaji_r3_recheck", monkeypatch)
    clock[0] += 3600.0 + 31 * 60.0
    pick = proxy._auto_unsubscribe_candidates

    def _pick_then_read(**kwargs):
        picked = pick(**kwargs)
        for sym, lot in picked:
            proxy._record_symbol_read(sym, lot)
        return picked

    monkeypatch.setattr(proxy, "_auto_unsubscribe_candidates", _pick_then_read)
    assert proxy._auto_unsubscribe_once() == []
    assert unsub_calls == [] and all(proxy.minute_bars[sym] for sym in board)


# ── CR r3b: failed or unconfigured delivery ─


@pytest.mark.parametrize("watching", [True, False])
def test_r3b_failed_cap_alert_waits_then_the_watchdog_delivers_it(
    monkeypatch: pytest.MonkeyPatch, watching: bool
) -> None:
    proxy, _, clock, _, _ = _full_cap_proxy(
        f"shioaji_r3b_retry_{watching}", monkeypatch, DISCORD_WEBHOOK_URL="https://discord.invalid/api/webhooks/1/x"
    )
    monkeypatch.setattr(proxy, "_protected_reason", lambda *_a, **_k: "test")
    proxy._subscription_warn_alert_date = proxy.get_tw_now().date().isoformat()  # only the cap alert here
    proxy._undelivered_alerts.clear()
    status, bodies = [429], []

    def _urlopen(req, timeout=None):
        bodies.append(json.loads(req.data.decode("utf-8"))["content"])
        return _FakeWebhookResponse(status[0])

    monkeypatch.setattr(proxy.urllib.request, "urlopen", _urlopen)
    symbols = [f"{30000 + i}" for i in range(10)]
    for _ in range(5):
        proxy.batch_quotes(proxy.BatchRequest(symbols=symbols))
    assert len(bodies) == 1  # 50 rejections do not hammer a webhook that just refused
    assert proxy.undelivered_alerts_summary()[0]["error"] == "discord_webhook_non_2xx"

    # Nobody asks again; the watchdog still gets the alert out, covering every rejection.
    status[0] = 204
    proxy._schedule_subscription_cap_alert()
    assert len(bodies) == 1
    clock[0] += proxy.ALERT_RETRY_SECONDS + 1
    monkeypatch.setattr(proxy, "active_orderbook_watch_symbols", lambda *_a: ["10000"] if watching else [])
    monkeypatch.setattr(proxy, "quote_stream_heartbeat_age_ms", lambda: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol", lambda *_a, **_k: None)
    proxy._watchdog_once()
    assert len(bodies) == 2 and "rejections_since_last=50" in bodies[1]
    assert proxy.undelivered_alerts_summary() == [] and proxy._cap_alert_pending == 0
    clock[0] += proxy.CAP_ALERT_INTERVAL_SECONDS + 1
    proxy._watchdog_once()
    assert len(bodies) == 2  # nothing new to tell


def test_r3b_no_thread_left_for_the_alert_does_not_fail_the_subscribe(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy, _, _, _, _ = _full_cap_proxy("shioaji_r3b_no_thread", monkeypatch, boards=79)

    def _no_thread(_target):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(proxy, "_start_alert_thread", _no_thread)
    proxy._undelivered_alerts.clear()
    assert proxy.subscribe_symbol("30001") is True
    monkeypatch.setattr(proxy, "_protected_reason", lambda *_a, **_k: "test")
    with pytest.raises(proxy.SubscriptionCapacityError):
        proxy.subscribe_symbol("30002")
    assert proxy._cap_alert_inflight is False and proxy._cap_alert_pending == 1


def test_r3b_concurrent_reads_at_full_cap_keep_the_limit_and_one_alert_in_flight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proxy, _, clock, board, odd = _full_cap_proxy(
        "shioaji_r3b_stress",
        monkeypatch,
        DISCORD_WEBHOOK_URL="https://discord.invalid/api/webhooks/1/x",
        SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS="200",
    )
    proxy._undelivered_alerts.clear()
    proxy._cap_evicted_at[("board_lot", "39999")] = clock[0]  # pushed out earlier: refused on every read
    proxy._subscription_warn_alert_date = proxy.get_tw_now().date().isoformat()
    guard, release, entered = threading.Lock(), threading.Event(), threading.Event()
    active, peak, posts, totals, failures = [0], [0], [0], [], []

    def _slow(_req, timeout=None):
        with guard:
            active[0] += 1
            posts[0] += 1
            peak[0] = max(peak[0], active[0])
        entered.set()
        release.wait(20)
        with guard:
            active[0] -= 1
        return _FakeWebhookResponse(204)

    monkeypatch.setattr(proxy.urllib.request, "urlopen", _slow)
    monkeypatch.setattr(
        proxy, "_start_alert_thread", lambda target: threading.Thread(target=target, daemon=True).start()
    )
    extra = [f"{30000 + i}" for i in range(8)]

    def _reader(seed: int) -> None:
        try:
            for turn in range(40):
                proxy.batch_quotes(proxy.BatchRequest(symbols=["39999", extra[(seed + turn) % 8], board[turn]]))
                proxy._orderbook_payload(odd[(seed + turn) % 20], lot_type="odd_lot")
                proxy._auto_unsubscribe_once()
                proxy._schedule_subscription_cap_alert()
                totals.append(sum(proxy.subscription_counts().values()))
        except Exception as exc:  # pragma: no cover - reported below
            failures.append(repr(exc))

    refused = proxy.batch_quotes(proxy.BatchRequest(symbols=["39999"]))["errors"]["39999"]
    assert refused["status"] == "subscription_limit_exceeded" and entered.wait(5)
    threads = [threading.Thread(target=_reader, args=(i,), daemon=True) for i in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    alive = [thread for thread in threads if thread.is_alive()]
    release.set()
    assert not alive and failures == []
    assert max(totals) <= 200
    assert "39999" not in proxy.subscribed
    assert (peak[0], posts[0]) == (1, 1)
    # Each new symbol pushes out at most one other; an evicted one pushes out nobody.
    assert 1 <= proxy._subscription_cap_eviction_count <= len(extra)
    assert not proxy.streaming_control_busy()


# ── board#1041: Protected holdings, 80-cap eviction/alert, 30m recent-read unwatch,
#    temp-first 200-cap eviction, and zero stock symbols in proxy logs ───────────────


def test_1041_protected_holdings_endpoint_and_ttl_expiry(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    proxy = _load_proxy("shioaji_1041_holdings_ttl", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    resp = proxy.orderbook_protected_holdings(proxy.ProtectedHoldingsRequest(symbols=["2330", "2317"], ttl_seconds=900))
    assert resp["status"] == "ok"
    assert resp["protected_holdings_count"] == 2
    assert resp["ttl_seconds"] == 900.0
    assert "2330" not in json.dumps(resp) and "2317" not in json.dumps(resp)

    out = capsys.readouterr().out
    assert "2330" not in out and "2317" not in out

    # Both board_lot and odd_lot are protected while within TTL
    assert proxy._protected_reason("2330", "board_lot", now=clock[0]) == "protected_holding"
    assert proxy._protected_reason("2330", "odd_lot", now=clock[0]) == "protected_holding"
    assert proxy.protected_holdings_count(now=clock[0]) == 2

    # After 15 min TTL expires, protection is released
    clock[0] += 901.0
    assert proxy._protected_reason("2330", "board_lot", now=clock[0]) is None
    assert proxy._protected_reason("2330", "odd_lot", now=clock[0]) is None
    assert proxy.protected_holdings_count(now=clock[0]) == 0


def test_1041_protected_holding_never_evicted_at_200_cap_and_temp_evicted_first(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_1041_cap200_priority", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)
    monkeypatch.setattr(proxy, "stream_subscription_limit", lambda: 6)
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # 2330 = protected holding (oldest read), 2317 = normal watch (older read), 2454 = temporary watch (newer read)
    proxy.set_protected_holdings(["2330"], ttl_seconds=900)
    proxy.watch_orderbook_symbols(["2330"], lot_type="board_lot")
    assert proxy.subscribe_symbol("2330", lot_type="board_lot") is True
    clock[0] += 10.0
    proxy.watch_orderbook_symbols(["2317"], lot_type="board_lot")
    assert proxy.subscribe_symbol("2317", lot_type="board_lot") is True
    clock[0] += 100.0
    proxy.watch_orderbook_symbols(["2454"], lot_type="board_lot", temporary=True)
    assert proxy.subscribe_symbol("2454", lot_type="board_lot") is True
    assert sum(proxy.subscription_counts().values()) == 6

    # Incoming normal symbol 2308 needs 2 slots: must evict temporary 2454 FIRST (even though 2317 was read earlier!),
    # and must NEVER evict protected holding 2330.
    clock[0] += 10.0
    proxy.watch_orderbook_symbols(["2308"], lot_type="board_lot")
    assert proxy.subscribe_symbol("2308", lot_type="board_lot") is True
    assert "2330" in proxy.subscribed and "2317" in proxy.subscribed and "2308" in proxy.subscribed
    assert "2454" not in proxy.subscribed

    # Next incoming normal symbol 2881 evicts normal 2317, still NEVER touching protected holding 2330.
    clock[0] += 10.0
    proxy.watch_orderbook_symbols(["2881"], lot_type="board_lot")
    assert proxy.subscribe_symbol("2881", lot_type="board_lot") is True
    assert "2330" in proxy.subscribed and "2308" in proxy.subscribed and "2881" in proxy.subscribed
    assert "2317" not in proxy.subscribed


def test_1041_watch_80_cap_evicts_lru_non_protected_and_alerts_when_all_protected(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    proxy = _load_proxy(
        "shioaji_1041_watch_cap",
        monkeypatch,
        SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS="2",
    )
    _install_fake_sdk(proxy, monkeypatch)
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # Slot 1: protected holding 2330; Slot 2: non-protected normal watch 2317
    proxy.set_protected_holdings(["2330"], ttl_seconds=900)
    assert proxy.watch_orderbook_symbols(["2330"], lot_type="board_lot") == ["2330"]
    clock[0] += 5.0
    assert proxy.watch_orderbook_symbols(["2317"], lot_type="board_lot") == ["2317"]
    clock[0] += 5.0

    # Incoming 2454 at watch cap=2: evicts non-protected 2317 (never 2330!)
    assert proxy.watch_orderbook_symbols(["2454"], lot_type="board_lot") == ["2454"]
    assert "2330" in proxy.watched_orderbook_symbols and "2454" in proxy.watched_orderbook_symbols
    assert "2317" not in proxy.watched_orderbook_symbols
    assert proxy._watch_cap_eviction_count == 1

    # Now protect BOTH 2330 and 2454 -> watch list is 100% protected!
    proxy.set_protected_holdings(["2330", "2454", "2308"], ttl_seconds=900)
    # Non-holding 2881 is rejected AND emits operational alert (no Discord configured -> undelivered_alerts)
    assert proxy.watch_orderbook_symbols(["2881"], lot_type="board_lot") == []
    assert "watch_capacity_exhausted" in proxy._undelivered_alerts
    # Incoming protected holding 2308 is NEVER blocked even when watch cap is full of protected symbols!
    assert proxy.watch_orderbook_symbols(["2308"], lot_type="board_lot") == ["2308"]
    assert "2308" in proxy.watched_orderbook_symbols

    # Zero stock symbols in stdout logs or undelivered_alerts
    out = capsys.readouterr().out
    alerts_json = json.dumps(proxy.undelivered_alerts_summary())
    for sym in ("2330", "2317", "2454", "2308", "2881"):
        assert sym not in out
        assert sym not in alerts_json


def test_1041_manual_unwatch_rejects_expired_recently_read_and_protected_holdings(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    proxy = _load_proxy("shioaji_1041_manual_unwatch_guard", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # 2330 = protected holding; 2317 = expired watch read 10m ago (< 30m idle window); 2454 = expired watch read 40m ago
    proxy.set_protected_holdings(["2330"], ttl_seconds=3600)
    proxy.watch_orderbook_symbols(["2330", "2317", "2454"], ttl_seconds=60.0, lot_type="board_lot")
    for s in ("2330", "2317", "2454"):
        assert proxy.subscribe_symbol(s, lot_type="board_lot") is True

    # Advance 40 min -> all watches expired; refresh read on 2317 only
    clock[0] += 2400.0
    proxy._record_symbol_read("2317", "board_lot")

    resp = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2330", "2317", "2454"]))
    assert resp["unwatched"] == ["2454"]
    assert resp["rejected"]["2330"]["reason"] == "protected:protected_holding"
    assert resp["rejected"]["2317"]["reason"] == "recently_read"
    assert "2330" in proxy.subscribed and "2317" in proxy.subscribed
    assert "2454" not in proxy.subscribed

    # Zero stock symbols leaked in proxy logs across subscribe + unwatch
    out = capsys.readouterr().out
    for sym in ("2330", "2317", "2454"):
        assert sym not in out


def test_1041_health_exposes_protected_holdings_count_without_symbols(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_1041_health", monkeypatch, PROXY_HEALTH_READ_TOKEN="h-tok")
    _install_fake_sdk(proxy, monkeypatch)
    proxy.set_protected_holdings(["2330", "2317"], ttl_seconds=900)
    h = proxy.health(authorization="Bearer h-tok")
    assert h["protected_holdings_count"] == 2
    assert "2330" not in json.dumps(h) and "2317" not in json.dumps(h)


def test_1041_cr_r1_five_log_sites_omit_stock_symbols(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """CR r1 Must-Fix #2: verify all 5 log sites (_bar_store_record_failure, BarStorePreconditionFailed,
    _dispatch_stop_breach, _latch_stop_breach, _execute_orderbook_recovery) never leak stock symbols."""
    proxy = _load_proxy("shioaji_1041_log_redaction", monkeypatch)
    _install_fake_sdk(proxy, monkeypatch)

    # 1. _bar_store_record_failure (line 1075): label is symbol, exc message includes symbol filename
    proxy._bar_store_record_failure("write", "2330", RuntimeError("gs://bucket/2026-12-30/2330.json failed"))

    # 2. BarStorePreconditionFailed (line 1198): object name includes symbol
    monkeypatch.setattr(proxy, "bar_store_client", lambda: object())
    monkeypatch.setattr(proxy, "bar_store_payload", lambda sym: {"trade_date": "2026-12-30", "symbol": sym, "bars": []})
    monkeypatch.setattr(proxy, "_bar_store_write", lambda *_a, **_kw: (_ for _ in ()).throw(proxy.BarStorePreconditionFailed("2330")))
    assert proxy.persist_symbol_bars("2330") is False

    # 3 & 4. _latch_stop_breach (line 2921) + _dispatch_stop_breach (line 2887)
    proxy.stop_watches["2330"] = {
        "symbol": "2330",
        "account_id": 1,
        "entry_date": "2026-12-29",
        "requested_shares": 1000,
        "stop_price": 950.0,
        "stop_version": "v1",
        "intent_key": "stop:2330:2026-12-30:v1",
        "expires_at_epoch": proxy.time.time() + 3600.0,
    }
    monkeypatch.setattr(proxy, "STOP_BREACH_WEBHOOK_URL", "https://worker.test/stop-breach")
    monkeypatch.setattr(proxy, "STOP_BREACH_WEBHOOK_TOKEN", "sec")
    monkeypatch.setattr(proxy.urllib.request, "urlopen", lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("boom 2330 stop:2330")))
    monkeypatch.setattr(proxy._stop_breach_dispatch_executor, "submit", lambda fn, arg: fn(arg))
    payload = proxy._latch_stop_breach("2330", {"price": 940.0, "timestamp": "2026-12-30T09:05:00+08:00", "session_epoch": 7})
    assert payload is not None and payload["symbol"] == "2330" and payload["intent_key"] == "stop:2330:2026-12-30:v1"

    # 5. _execute_orderbook_recovery (line 3827)
    monkeypatch.setattr(proxy, "reconnect_after_consecutive_failures", lambda: 1)
    monkeypatch.setattr(proxy, "subscribe_symbol", lambda *_a, **_kw: True)
    proxy._execute_orderbook_recovery("2330", "stale_quote", "board_lot", failures=3)

    out = capsys.readouterr().out
    assert "[BarStore] write failed:" in out
    assert "[BarStore] skip: object owned by a newer instance" in out
    assert "[StopBreach] latched epoch=7" in out
    assert "[StopBreach] webhook failed epoch=7 error=RuntimeError" in out
    assert "lot_type=board_lot failures=3" in out
    for forbidden in ("2330", "940.0", "950.0", "stop:2330"):
        assert forbidden not in out, f"Forbidden token {forbidden!r} leaked in stdout:\n{out}"


def test_1041_cr_r1_watch_cap_eviction_order_list_replace_and_distinct_alert_reasons(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 Suggestion #3 + Mutations #1, #2, #4:
    - 80-cap evicts temporary watches BEFORE older normal watches (Mutation #1).
    - 80-cap evicts least-recently-read among normal watches (Mutation #2).
    - set_protected_holdings replaces previous list cleanly (Mutation #4).
    - Watch-cap alert distinguishes batch_exceeds_watch_capacity vs all_watch_slots_protected (Suggestion #3)."""
    proxy = _load_proxy(
        "shioaji_1041_evict_order",
        monkeypatch,
        SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS="2",
    )
    _install_fake_sdk(proxy, monkeypatch)
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # Mutation #1: normal 2317 (t=0) + temporary 2454 (t=100) -> incoming 2308 MUST evict temporary 2454 first!
    proxy.watch_orderbook_symbols(["2317"], lot_type="board_lot")
    clock[0] += 100.0
    proxy.watch_orderbook_symbols(["2454"], lot_type="board_lot", temporary=True)
    clock[0] += 10.0
    proxy.watch_orderbook_symbols(["2308"], lot_type="board_lot")
    assert set(proxy.watched_orderbook_symbols.keys()) == {"2317", "2308"}

    # Mutation #2: refresh read on 2317 so 2308 is now least-recently-read -> incoming 2881 evicts 2308 (not 2317)!
    clock[0] += 10.0
    proxy._record_symbol_read("2317", "board_lot")
    clock[0] += 10.0
    proxy.watch_orderbook_symbols(["2881"], lot_type="board_lot")
    assert set(proxy.watched_orderbook_symbols.keys()) == {"2317", "2881"}

    # Mutation #4: set_protected_holdings replaces old list (2317 no longer protected after replacing with [2881])
    proxy.set_protected_holdings(["2317"], ttl_seconds=900)
    proxy.set_protected_holdings(["2881"], ttl_seconds=900)
    assert "2317" not in proxy._protected_holdings and "2881" in proxy._protected_holdings
    clock[0] += 10.0
    proxy.watch_orderbook_symbols(["3008"], lot_type="board_lot")
    assert set(proxy.watched_orderbook_symbols.keys()) == {"2881", "3008"}

    # Suggestion #3 (Case A): single batch > capacity with 0 protected holdings -> reason=batch_exceeds_watch_capacity
    proxy.set_protected_holdings([], ttl_seconds=900)
    proxy.watched_orderbook_symbols.clear()
    proxy._undelivered_alerts.clear()
    proxy._watch_cap_alert_sent_at = 0.0
    proxy._watch_cap_alert_pending = 0
    admitted = proxy.watch_orderbook_symbols(["1101", "1102", "1103"], lot_type="board_lot")
    assert admitted == ["1101", "1102"]
    assert "batch_exceeds_watch_capacity" in proxy._undelivered_alerts["watch_capacity_exhausted"]["message"]

    # Suggestion #3 (Case B): all slots genuinely protected -> reason=all_watch_slots_protected
    proxy.set_protected_holdings(["1101", "1102"], ttl_seconds=900)
    proxy._undelivered_alerts.clear()
    proxy._watch_cap_alert_sent_at = 0.0
    proxy._watch_cap_alert_pending = 0
    assert proxy.watch_orderbook_symbols(["1104"], lot_type="board_lot") == []
    assert "all_watch_slots_protected" in proxy._undelivered_alerts["watch_capacity_exhausted"]["message"]


def test_1041_cr_r1_manual_unwatch_second_check_and_watchdog_retries_watch_cap_alert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r1 Mutations #3 & #5:
    - Manual unwatch re-checks protection right before broker unsubscribe (catching concurrent read/protection).
    - Watchdog retries undelivered watch-cap alert once retry interval passes."""
    proxy = _load_proxy(
        "shioaji_1041_second_check_wd",
        monkeypatch,
        SHIOAJI_MAX_ORDERBOOK_WATCH_SYMBOLS="1",
    )
    _install_fake_sdk(proxy, monkeypatch)
    monkeypatch.setattr(proxy, "verify_token", lambda _auth: None)
    clock = [1_800_000_000.0]
    monkeypatch.setattr(proxy.time, "time", lambda: clock[0])

    # Mutation #3: 2454 passes initial filter (expired > 30m), then becomes recently-read right before broker unsub
    proxy.watch_orderbook_symbols(["2454"], ttl_seconds=60.0, lot_type="board_lot")
    assert proxy.subscribe_symbol("2454", lot_type="board_lot") is True
    clock[0] += 2400.0

    orig_unsub = proxy._unsubscribe_symbol_pair_locked if hasattr(proxy, "_unsubscribe_symbol_pair_locked") else None
    del orig_unsub
    # Intercept _can_unwatch_reason_locked or _protected_reason on the 2nd check by recording read right after 1st check
    calls = {"n": 0}
    orig_protected = proxy._protected_reason

    def race_protected(sym: str, lot_type: str, *, now: float):
        res = orig_protected(sym, lot_type, now=now)
        if sym == "2454":
            calls["n"] += 1
            if calls["n"] == 1:
                # Race: another request protects 2454 between phase-1 validation and phase-2 broker unsubscribe!
                proxy._protected_holdings["2454"] = now + 900.0
        return res

    monkeypatch.setattr(proxy, "_protected_reason", race_protected)
    resp = proxy.orderbook_unwatch(proxy.UnwatchRequest(symbols=["2454"]))
    assert "2454" not in resp["unwatched"]
    assert "2454" in resp["rejected"]
    assert "2454" in proxy.subscribed

    # Mutation #5: watchdog retries pending watch_capacity_exhausted alert after retry cooldown
    proxy.set_protected_holdings(["2330"], ttl_seconds=900)
    proxy.watch_orderbook_symbols(["2330"], lot_type="board_lot")
    emitted: list[str] = []
    should_succeed = {"ok": False}

    def fake_emit(alert_type: str, message: str, *, severity: str = "warning") -> bool:
        emitted.append(alert_type)
        if not should_succeed["ok"]:
            proxy._undelivered_alerts[alert_type] = {
                "severity": severity,
                "message": message,
                "retry_at": clock[0] + proxy.ALERT_RETRY_SECONDS,
            }
            return False
        proxy._undelivered_alerts.pop(alert_type, None)
        return True

    monkeypatch.setattr(proxy, "_emit_operational_alert", fake_emit)
    assert proxy.watch_orderbook_symbols(["2317"], lot_type="board_lot") == []
    assert emitted == ["watch_capacity_exhausted"]
    assert proxy._watch_cap_alert_pending == 1

    # Advance past retry cooldown and call actual _watchdog_once() path (catches removing line 3936!)
    clock[0] += proxy.ALERT_RETRY_SECONDS + 5.0
    should_succeed["ok"] = True
    proxy.connected = True
    proxy._quote_session_up = True
    proxy._watchdog_once()
    assert emitted == ["watch_capacity_exhausted", "watch_capacity_exhausted"]
    assert proxy._watch_cap_alert_pending == 0

