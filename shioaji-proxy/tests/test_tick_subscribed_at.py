from __future__ import annotations

import importlib.util
import sys
import json
import threading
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


# KBAR-NOTRADE-1208: the kbars response carries Tick-stream continuity evidence.
def _tick(proxy, hhmmss: str, price: float, volume: int, total: int, epoch: int) -> dict:
    return {
        "symbol": "3211", "price": price, "volume": volume, "total_volume": total,
        "timestamp": f"2026-12-08T{hhmmss}+08:00", "updated_at": f"2026-12-08T{hhmmss}+08:00",
        "session_epoch": epoch,
    }


def test_subscription_generation_changes_per_subscribe_and_reconnect_clears_it(monkeypatch):
    proxy = _load_proxy_main()
    _fake_sdk(proxy, monkeypatch)
    monkeypatch.setattr(proxy, "get_tw_now", lambda: datetime(2026, 12, 8, 8, 56, tzinfo=proxy.TW_TZ))
    proxy._session_epoch = 4

    assert proxy.subscribe_symbol("3211") is True
    assert proxy.subscribe_symbol("9925") is True
    assert proxy.subscribe_symbol("3211", force_bidask=True) is True  # Tick stream kept: no new generation

    assert proxy.tick_subscription_epoch == {"3211": 4, "9925": 4}
    first = proxy.tick_subscription_generation["3211"]
    assert first.startswith(f"{proxy.PROCESS_INSTANCE_ID}:4:")
    assert proxy.tick_subscription_generation["9925"] != first

    monkeypatch.setattr(proxy, "streaming_control_busy", lambda: False)
    monkeypatch.setattr(proxy, "init_shioaji", lambda: None)
    monkeypatch.setattr(proxy, "watch_orderbook_symbols", lambda *_a, **_k: None)
    proxy.reset_shioaji_connection("test")
    assert proxy.tick_subscription_epoch == {} and proxy.tick_subscription_generation == {}
    assert proxy.tick_subscribed_at == {}


def test_kbars_continuity_snapshot_reconciles_volume_with_the_in_progress_minute(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(proxy, "get_tw_now", lambda: datetime(2026, 12, 8, 9, 3, 20, tzinfo=proxy.TW_TZ))
    proxy._session_epoch = 2
    proxy.connected = True
    proxy._quote_session_up = True
    proxy.subscribed.add("3211")
    proxy.tick_subscribed_at["3211"] = "2026-12-08T08:58:00.000+08:00"
    proxy.tick_subscription_epoch["3211"] = 2
    proxy.tick_subscription_generation["3211"] = f"{proxy.PROCESS_INSTANCE_ID}:2:1"
    # 09:00 auction, no trade at 09:01, one trade at 09:02, one in the in-progress 09:03 minute.
    for tick in (_tick(proxy, "09:00:01", 176.0, 30, 30, 2), _tick(proxy, "09:02:10", 176.5, 2, 32, 2),
                 _tick(proxy, "09:03:05", 177.0, 5, 37, 2)):
        proxy.record_stock_tick("3211", tick)

    body = proxy.kbars_endpoint("3211", start="2026-12-08", end="2026-12-08")

    assert [row["ts"][11:16] for row in body["data"]] == ["09:00", "09:02"]
    assert body["subscribed_at"] == "2026-12-08T08:58:00.000+08:00"
    assert body["session_epoch"] == 2
    c = body["tick_continuity"]
    assert c["subscription_epoch"] == 2 and c["session_epoch"] == 2 and c["last_tick_epoch"] == 2
    assert c["subscription_generation"] == f"{proxy.PROCESS_INSTANCE_ID}:2:1"
    assert c["process_instance"] == proxy.PROCESS_INSTANCE_ID
    assert c["stream_live"] is True
    assert c["last_tick_total_volume"] == 37
    assert c["last_tick_ts"] == "2026-12-08T09:03:05+08:00"
    assert c["pending_volume"] == 5 and c["pending_bars"] == 1 and c["truncated_bars"] == 0
    assert c["snapshot_at"] == "2026-12-08T09:03:20.000+08:00"
    assert c["completed_before"] == "2026-12-08T09:03:00+08:00"
    assert c["last_callback_at"] == "2026-12-08T09:03:05.000+08:00" and c["last_callback_epoch"] == 2
    assert sum(row["volume"] for row in body["data"]) + c["pending_volume"] == c["last_tick_total_volume"]
    assert all(row["session_epoch"] == 2 for row in body["data"])


def test_kbars_continuity_is_empty_for_an_unsubscribed_symbol(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_args, **_kwargs: None)
    today = proxy.get_tw_now().date().isoformat()

    c = proxy.kbars_endpoint("9958", start=today, end=today)["tick_continuity"]

    assert c["subscribed_at"] is None and c["subscription_epoch"] is None
    assert c["subscription_generation"] is None and c["last_tick_total_volume"] is None
    assert c["stream_live"] is False and c["pending_volume"] == 0


# KBAR-NOTRADE-1208: streaming bar store (fake storage client; no GCS calls).
class _FakeStore:
    """GCS stand-in with object generations and ifGenerationMatch (0 = only if absent)."""

    def __init__(self, fail_writes: bool = False):
        self.objects: dict[str, str] = {}
        self.generations: dict[str, int] = {}
        self.fail_writes = fail_writes
        self.reads: list[str] = []
        self.timeouts: list[float] = []
        self.timeout = 3.0
        self._next = 100
        self.on_write = None

    def write(self, name, text, if_generation_match=None):
        self.timeouts.append(self.timeout)
        if self.on_write:
            self.on_write(name)
        if self.fail_writes:
            raise OSError("gcs down")
        if if_generation_match is not None and self.generations.get(name, 0) != if_generation_match:
            raise _PRECONDITION(name)
        self._next += 1
        self.objects[name], self.generations[name] = text, self._next
        return self._next

    def read(self, name):
        self.reads.append(name)
        return self.objects.get(name), self.generations.get(name)


class _PRECONDITION(Exception):
    pass


def _use_store(proxy, store):
    global _PRECONDITION
    _PRECONDITION = proxy.BarStorePreconditionFailed
    proxy._bar_store_client = store
    return store


def _clock(proxy, monkeypatch, hhmmss: str):
    h, m, s = (int(x) for x in hhmmss.split(":"))
    monkeypatch.setattr(proxy, "get_tw_now", lambda: datetime(2026, 12, 8, h, m, s, tzinfo=proxy.TW_TZ))


def _feed(proxy, ticks):
    for tick in ticks:
        with proxy._state_lock:
            proxy.record_stock_tick("3211", tick)


def test_bar_store_is_off_without_env(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.delenv("PROXY_BAR_STORE_BUCKET", raising=False)
    store = _FakeStore()
    _use_store(proxy, store)
    _feed(proxy, [_tick(proxy, "09:00:01", 176.0, 30, 30, 1), _tick(proxy, "09:01:05", 176.5, 2, 32, 1)])

    assert proxy.bar_store_client() is None
    assert proxy._bar_store_dirty == set() and proxy._bar_store_thread is None
    assert proxy.persist_symbol_bars("3211") is False
    assert proxy.restore_symbol_bars("3211") is False
    assert store.objects == {} and store.reads == []


def test_bar_store_persists_then_a_new_process_restores(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    monkeypatch.setenv("PROXY_BAR_STORE_PREFIX", "bars")
    old = _load_proxy_main()
    store = _FakeStore()
    _use_store(old, store)
    monkeypatch.setattr(old, "_bar_store_writer_loop", lambda: None)  # flush by hand
    old.tick_subscribed_at["3211"] = "2026-12-08T08:55:02.000+08:00"
    _clock(old, monkeypatch, "10:17:30")
    _feed(old, [_tick(old, "09:00:01", 176.0, 30, 30, 1), _tick(old, "09:02:10", 176.5, 2, 32, 1),
                _tick(old, "10:17:05", 177.0, 5, 37, 1)])
    assert old._bar_store_dirty == {"3211"}  # the tick handler only marks; no I/O
    assert old.flush_bar_store_once() == 1
    payload = json.loads(store.objects["bars/2026-12-08/3211.json"])
    assert [row["ts"][11:16] for row in payload["bars"]] == ["09:00", "09:02"]
    assert payload["total_volume_through"] == 32  # 37 minus the in-progress 10:17 minute
    assert payload["completed_before"] == "2026-12-08T10:17:00+08:00"
    assert payload["origin_subscribed_at"] == "2026-12-08T08:55:02.000+08:00"

    # Cloud Run replaces the instance at 10:18. The Tick subscription never waits for GCS: the restore is
    # handed to a background thread after it.
    new = _load_proxy_main()
    _use_store(new, store)
    handed: list[str] = []
    monkeypatch.setattr(new, "restore_symbol_bars_async", lambda symbol: handed.append(symbol) or True)
    calls = _fake_sdk(new, monkeypatch)
    _clock(new, monkeypatch, "10:19:19")
    new._session_epoch = 1
    assert new.subscribe_symbol("3211") is True
    assert calls[0] == ("tick", False)
    assert handed == ["3211"] and store.reads == []
    # A tick arrives before the restore finishes; the restore only adds minutes before the first live bar.
    _feed(new, [_tick(new, "10:19:30", 177.5, 4, 45, 1)])
    assert new.restore_symbol_bars("3211") is True
    meta = new.restored_bar_meta["3211"]
    assert meta["restored_until"] == "2026-12-08T10:17:00+08:00"
    assert meta["total_volume_through"] == 32
    assert meta["origin_subscribed_at"] == "2026-12-08T08:55:02.000+08:00"
    assert new.tick_subscribed_at["3211"] == "2026-12-08T10:19:19.000+08:00"
    assert new.restore_symbol_bars("3211") is False  # once per symbol per day

    _clock(new, monkeypatch, "10:20:10")
    monkeypatch.setattr(new, "verify_token", lambda token: None)
    body = new.kbars_endpoint("3211", start="2026-12-08", end="2026-12-08")
    assert [(row["ts"][11:16], row.get("restored", False)) for row in body["data"]] == [
        ("09:00", True), ("09:02", True), ("10:19", False)]
    c = body["tick_continuity"]
    assert c["restored"]["restored_until"] == "2026-12-08T10:17:00+08:00"
    assert c["last_tick_total_volume"] == 45
    # 32 restored + 4 new != 45: 9 lots traded in the lost window (10:17-10:19), so a reader must patch it.
    assert sum(row["volume"] for row in body["data"]) + c["pending_volume"] != c["last_tick_total_volume"]

    # A reconnect clears the restore marker with the rest of the subscription state.
    monkeypatch.setattr(new, "streaming_control_busy", lambda: False)
    monkeypatch.setattr(new, "init_shioaji", lambda: None)
    monkeypatch.setattr(new, "watch_orderbook_symbols", lambda *_a, **_k: None)
    new.reset_shioaji_connection("test")
    assert new.restored_bar_meta == {}


def test_bar_store_restore_is_skipped_before_0901_and_off_the_subscribe_path(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    proxy = _load_proxy_main()

    class NoRead(_FakeStore):
        def read(self, name):
            raise AssertionError("no GCS read on the subscribe path")

    proxy._bar_store_client = NoRead()
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    restored = threading.Event()
    monkeypatch.setattr(proxy, "restore_symbol_bars", lambda symbol: restored.set())
    _fake_sdk(proxy, monkeypatch)
    _clock(proxy, monkeypatch, "08:55:01")
    assert proxy.subscribe_symbol("3211") is True
    assert proxy.restore_symbol_bars_async("9925") is False
    assert not restored.wait(0.2)
    _clock(proxy, monkeypatch, "09:01:00")
    assert proxy.restore_symbol_bars_async("3211") is True
    assert restored.wait(2.0)


def test_bar_store_write_failure_never_breaks_ticks(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    proxy = _load_proxy_main()
    _use_store(proxy, _FakeStore(fail_writes=True))
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    _clock(proxy, monkeypatch, "09:03:20")
    _feed(proxy, [_tick(proxy, "09:00:01", 176.0, 30, 30, 1), _tick(proxy, "09:02:10", 176.5, 2, 32, 1),
                  _tick(proxy, "09:03:05", 177.0, 5, 37, 1)])

    assert proxy.flush_bar_store_once() == 0
    assert proxy.bar_store_stats["write_failures"] == 1
    assert "OSError" in proxy.bar_store_stats["last_write_error"]
    assert [row["ts"][11:16] for row in proxy.minute_bars["3211"]] == ["09:00", "09:02", "09:03"]
    assert proxy.completed_streaming_bars("3211", "2026-12-08", "2026-12-08", 100)[-1]["volume"] == 2


def test_bar_store_read_failure_keeps_todays_behavior(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    proxy = _load_proxy_main()

    class Broken(_FakeStore):
        def read(self, name):
            raise TimeoutError("slow")

    proxy._bar_store_client = Broken()
    _clock(proxy, monkeypatch, "10:19:19")
    assert proxy.restore_symbol_bars("3211") is False
    assert "3211" not in proxy.restored_bar_meta
    assert proxy.bar_store_stats["read_failures"] == 1
    assert proxy.resubscribe_from_bar_store() == []
    assert proxy.bar_store_stats["read_failures"] == 2


def test_shutdown_flush_writes_every_symbol_and_the_watch_list_within_the_deadline(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    proxy = _load_proxy_main()
    store = _use_store(proxy, _FakeStore())
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    _clock(proxy, monkeypatch, "10:18:18")
    proxy.watched_orderbook_symbols.update({"3211": proxy.time.time() + 600, "9925": proxy.time.time() - 1})
    _feed(proxy, [_tick(proxy, "09:00:01", 176.0, 30, 30, 1)])  # completed, never marked dirty (no later tick)

    result = proxy.flush_bar_store_for_shutdown(5.0, request_timeout=2.0)

    assert result["written"] == 2 and result["skipped"] == []
    assert store.timeouts == [2.0, 2.0], "each GCS request has its own cap"
    assert json.loads(store.objects["proxy-streaming-bars/2026-12-08/3211.json"])["total_volume_through"] == 30
    watch = json.loads(store.objects["proxy-streaming-bars/2026-12-08/_symbols.json"])["watch"]
    assert list(watch["board_lot"]) == ["3211"], "expired watch entries are not carried over"

    # A store slower than the budget: the flush stops at the deadline instead of overrunning SIGTERM's 10 s.
    clock = iter([0.0, 0.0, 6.0, 6.0, 6.0, 6.0])
    monkeypatch.setattr(proxy.time, "monotonic", lambda: next(clock, 6.0))
    late = proxy.flush_bar_store_for_shutdown(5.0)
    assert late["written"] == 1 and late["skipped"] == ["_symbols"]


def test_shutdown_flush_never_overwrites_a_newer_instances_object(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    old = _load_proxy_main()
    store = _use_store(old, _FakeStore())
    monkeypatch.setattr(old, "_bar_store_writer_loop", lambda: None)
    _clock(old, monkeypatch, "10:17:30")
    _feed(old, [_tick(old, "09:00:01", 176.0, 30, 30, 1), _tick(old, "10:17:05", 177.0, 5, 35, 1)])
    assert old.flush_bar_store_once() == 1
    name = "proxy-streaming-bars/2026-12-08/3211.json"
    # The replacement instance writes the object before the old one's SIGTERM flush lands.
    store.objects[name], store.generations[name] = '{"process_instance":"newer"}', 999

    result = old.flush_bar_store_for_shutdown(5.0)

    assert result["written"] == 0
    assert store.objects[name] == '{"process_instance":"newer"}'
    assert old.bar_store_stats["superseded_skips"] == 1
    # Without a newer writer the guarded flush lands (generation matches its own last write).
    store.generations[name] = old._bar_store_generations[name]
    assert old.flush_bar_store_for_shutdown(5.0)["written"] == 1


def test_sigterm_logs_out_before_flushing(monkeypatch):
    import asyncio
    proxy = _load_proxy_main()
    order: list[str] = []
    for name in ("init_shioaji", "start_watchdog", "stop_watchdog"):
        monkeypatch.setattr(proxy, name, lambda name=name: order.append(name))
    monkeypatch.setattr(proxy, "shutdown_shioaji", lambda: order.append("logout"))
    monkeypatch.setattr(proxy, "flush_bar_store_for_shutdown", lambda total: order.append(f"flush:{total}"))
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_a, **_k: None)

    async def run():
        async with proxy.lifespan(proxy.app):
            order.append("serving")

    asyncio.run(run())
    assert order[order.index("serving") + 1:] == ["stop_watchdog", "logout", "flush:5.0"]


def test_startup_resubscribes_the_previous_watch_list_at_its_original_expiry(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    proxy = _load_proxy_main()
    store = _use_store(proxy, _FakeStore())
    now = proxy.time.time()
    store.objects["proxy-streaming-bars/2026-12-08/_symbols.json"] = json.dumps({"watch": {
        "board_lot": {"1795": now + 1200, "4763": now - 5}, "odd_lot": {"2412": now + 300}}})
    recovered: list[tuple] = []
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *a: recovered.append(a))
    _clock(proxy, monkeypatch, "10:18:21")
    assert proxy.resubscribe_from_bar_store() == ["board_lot:1795", "odd_lot:2412"]
    assert recovered == [("1795", "bar_store_resubscribe", "board_lot"), ("2412", "bar_store_resubscribe", "odd_lot")]
    assert "4763" not in proxy.watched_orderbook_symbols
    assert abs(proxy.watched_orderbook_symbols["1795"] - (now + 1200)) < 2, "original expiry, not a fresh hour"
    assert abs(proxy.watched_odd_orderbook_symbols["2412"] - (now + 300)) < 2


def test_restore_skips_the_gcs_read_when_memory_already_has_earlier_minutes(monkeypatch):
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    proxy = _load_proxy_main()
    store = _use_store(proxy, _FakeStore())
    _clock(proxy, monkeypatch, "10:20:00")
    _feed(proxy, [_tick(proxy, "09:00:01", 176.0, 30, 30, 1)])
    proxy.tick_subscribed_at["3211"] = "2026-12-08T10:19:19.000+08:00"  # resubscribed after a reconnect
    assert proxy.restore_symbol_bars("3211") is False
    assert store.reads == []


def test_naive_shioaji_tick_datetime_is_reported_with_the_tw_offset(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_args, **_kwargs: None)
    _clock(proxy, monkeypatch, "09:03:20")
    # TickSTKv1.datetime is naive Taiwan local time.
    sdk_tick = SimpleNamespace(code="3211", close=176.0, volume=30, total_volume=30,
                               datetime=datetime(2026, 12, 8, 9, 0, 1, 250000))
    tick = proxy.normalize_stock_tick(sdk_tick, 0)
    proxy.record_stock_tick("3211", tick)

    c = proxy.kbars_endpoint("3211", start="2026-12-08", end="2026-12-08")["tick_continuity"]
    assert c["last_tick_ts"] == "2026-12-08T09:00:01.250000+08:00"


def test_stream_live_needs_a_recent_callback_for_the_symbol_in_this_epoch(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_args, **_kwargs: None)
    proxy._session_epoch = 2
    proxy.connected = True
    proxy._quote_session_up = True
    proxy.subscribed.add("3211")
    proxy.last_ticks["3211"] = _tick(proxy, "09:10:30", 176.0, 1, 1100, 2)
    _clock(proxy, monkeypatch, "10:30:05")
    stale = proxy.kbars_endpoint("3211", start="2026-12-08", end="2026-12-08")["tick_continuity"]
    assert stale["stream_live"] is False and stale["last_callback_at"] == "2026-12-08T09:10:30.000+08:00"

    # A board-lot BidAsk update proves the symbol's stream is still delivering without a trade.
    proxy.last_bidasks["3211"] = {"updated_at": "2026-12-08T10:30:02+08:00", "session_epoch": 2}
    live = proxy.kbars_endpoint("3211", start="2026-12-08", end="2026-12-08")["tick_continuity"]
    assert live["stream_live"] is True and live["last_callback_at"] == "2026-12-08T10:30:02.000+08:00"
    assert live["last_callback_epoch"] == 2

    proxy.last_bidasks["3211"]["session_epoch"] = 1  # from before a reconnect
    assert proxy.kbars_endpoint("3211", start="2026-12-08", end="2026-12-08")["tick_continuity"]["stream_live"] is False


def test_simtrade_ticks_stay_out_of_bars_and_volume_accounting(monkeypatch):
    proxy = _load_proxy_main()
    monkeypatch.setattr(proxy, "verify_token", lambda token: None)
    monkeypatch.setattr(proxy, "recover_orderbook_symbol_async", lambda *_args, **_kwargs: None)
    _clock(proxy, monkeypatch, "09:03:20")
    sdk = lambda hhmmss, price, volume, total, simtrade: SimpleNamespace(
        code="3211", close=price, volume=volume, total_volume=total, simtrade=simtrade,
        datetime=datetime(2026, 12, 8, *(int(x) for x in hhmmss.split(":"))))
    assert proxy.normalize_stock_tick(sdk("09:00:01", 176.0, 30, 30, True), 0)["simtrade"] is True
    assert proxy.normalize_stock_tick(SimpleNamespace(code="3211", close=1, volume=1, total_volume=1, datetime=None), 0)["simtrade"] is False
    for hhmmss, price, volume, total, simtrade in [
        ("09:00:01", 176.0, 30, 30, False),
        ("09:01:10", 172.0, 8, 38, True),     # price-stabilization trial match: not a trade
        ("09:01:40", 175.5, 2, 32, False),
        ("09:02:59", 171.0, 9, 41, True),     # last tick is a trial match
    ]:
        with proxy._state_lock:
            proxy.record_stock_tick("3211", proxy.normalize_stock_tick(sdk(hhmmss, price, volume, total, simtrade), 0))

    body = proxy.kbars_endpoint("3211", start="2026-12-08", end="2026-12-08")
    assert [(r["ts"][11:16], r["low"], r["volume"]) for r in body["data"]] == [("09:00", 176.0, 30), ("09:01", 175.5, 2)]
    c = body["tick_continuity"]
    assert c["last_tick_total_volume"] == 32 and c["last_tick_ts"] == "2026-12-08T09:01:40+08:00"
    assert c["simtrade_ticks_excluded"] == 2
    assert sum(r["volume"] for r in body["data"]) + c["pending_volume"] == c["last_tick_total_volume"]
    # last_ticks keeps the latest callback (quotes / liveness unchanged).
    assert proxy.last_ticks["3211"]["simtrade"] is True and c["last_callback_at"] is not None
