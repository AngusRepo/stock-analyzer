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
            "PROXY_BAR_STORE_BUCKET",
        ):
            monkeypatch.delenv(key, raising=False)
        for key, val in env_overrides.items():
            monkeypatch.setenv(key, val)
    spec = importlib.util.spec_from_file_location(name, MODULE_PATH)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_mutated_proxy(name: str, old_snippet: str, new_snippet: str) -> ModuleType:
    source = MODULE_PATH.read_text(encoding="utf-8")
    assert source.count(old_snippet) == 1, f"Expected unique snippet in main.py: {old_snippet!r}"
    mutated = source.replace(old_snippet, new_snippet, 1)
    module = ModuleType(name)
    module.__file__ = str(MODULE_PATH)
    exec(compile(mutated, f"<mutated:{name}>", "exec"), module.__dict__)
    return module


def _install_fake_sdk(proxy, monkeypatch: pytest.MonkeyPatch, *, on_unsubscribe=None, on_subscribe=None):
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
    assert "Unsubscribe failed: board_lot:2330" in out


def test_broker_timeout_retains_state_allows_retry_and_never_poisons(monkeypatch: pytest.MonkeyPatch) -> None:
    proxy = _load_proxy("shioaji_unsub_timeout", monkeypatch)
    poisoned: list[str] = []
    monkeypatch.setenv("SHIOAJI_STREAMING_CONTROL_TIMEOUT_SECONDS", "0.25")
    monkeypatch.setattr(proxy, "poison_process", lambda reason, **_kw: poisoned.append(reason))

    slow_mode = [True]

    def _on_unsub(_code, _qtype, _odd):
        if slow_mode[0]:
            time.sleep(0.40)

    _install_fake_sdk(proxy, monkeypatch, on_unsubscribe=_on_unsub)
    assert proxy.subscribe_symbol("2330") is True

    assert proxy.unsubscribe_symbol("2330", "board_lot") is False
    assert poisoned == []
    assert proxy._process_poisoned is False
    assert proxy._unsubscribe_failure_count == 1
    assert "2330" in proxy.subscribed and "2330" in proxy.bidask_subscribed

    # Even after the timed-out background broker call completes, state MUST remain intact!
    time.sleep(0.25)
    assert proxy.streaming_control_busy() is False
    assert "2330" in proxy.subscribed and "2330" in proxy.bidask_subscribed

    # Subsequent retry succeeds cleanly
    slow_mode[0] = False
    assert proxy.unsubscribe_symbol("2330", "board_lot") is True
    assert "2330" not in proxy.subscribed and "2330" not in proxy.bidask_subscribed
    assert proxy._unsubscribe_success_count == 1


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

    # Reverse: re-subscribe odd_lot (3h TTL), advance past board_lot expiry + 31m idle
    unsub_calls.clear()
    proxy.watch_orderbook_symbols(["2330"], ttl_seconds=10800.0, lot_type="odd_lot")
    assert proxy.subscribe_symbol("2330", lot_type="odd_lot") is True
    proxy.last_odd_ticks["2330"] = {"price": 998.0}
    clock[0] = base + 7200.0 + 31 * 60.0

    removed_board = proxy._auto_unsubscribe_once()
    assert removed_board == [("2330", "board_lot")]
    assert "2330" not in proxy.subscribed and "2330" not in proxy.bidask_subscribed
    assert "2330" not in proxy.tick_subscribed_at
    # Odd-lot completely untouched!
    assert "2330" in proxy.odd_tick_subscribed and "2330" in proxy.odd_bidask_subscribed
    assert proxy.last_odd_ticks["2330"]["price"] == 998.0
    assert all(odd is False for _, _, odd in unsub_calls)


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

    # Expired normal watch CAN be manually unwatched
    proxy.watched_orderbook_symbols["2303"] = time.time() - 10.0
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
        '    idle_since = max(expired_at, _symbol_last_read_at.get(pair, 0.0))\n    return (current - idle_since) > unsubscribe_idle_seconds()',
        '    return True  # MUTATION: removed 30-min idle gate',
    )
    with pytest.raises(AssertionError):
        _assert_30m_idle_gate_enforced(mutated, monkeypatch)


def test_mutation_kill_mutating_state_on_broker_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mutation 3: removing subscription state on broker failure MUST turn failure-retention test RED."""
    mutated = _load_mutated_proxy(
        "shioaji_mut_state_on_fail",
        '            except Exception as exc:\n                with _state_lock:\n                    _unsubscribe_failure_count += 1\n                print(f"[Shioaji] Unsubscribe failed: {lot_type}:{symbol} stream=BidAsk error={exc}", flush=True)\n                return {"ok": False, "failed": True}',
        '            except Exception as exc:\n                with _state_lock:\n                    _unsubscribe_failure_count += 1\n                    (odd_bidask_subscribed if odd_lot else bidask_subscribed).discard(symbol)  # MUTATION\n                return {"ok": False, "failed": True}',
    )
    with pytest.raises(AssertionError):
        _assert_broker_failure_retains_state(mutated, monkeypatch)
