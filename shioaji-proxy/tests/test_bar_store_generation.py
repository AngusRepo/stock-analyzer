from __future__ import annotations

import importlib.util
import json
from datetime import datetime
from pathlib import Path


def _load_proxy_main(name: str = "shioaji_proxy_bar_store_gen"):
    path = Path(__file__).resolve().parents[1] / "main.py"
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _FakeStore:
    def __init__(self, fail_writes: bool = False, fail_reads: bool = False):
        self.objects: dict[str, str] = {}
        self.generations: dict[str, int] = {}
        self.fail_writes = fail_writes
        self.fail_reads = fail_reads
        self.reads: list[str] = []
        self.writes: list[tuple[str, int | None]] = []
        self.timeouts: list[float] = []
        self.timeout = 3.0
        self._next = 100
        self.on_write = None
        self.precondition_exc = None

    def write(self, name: str, text: str, if_generation_match=None):
        self.timeouts.append(self.timeout)
        self.writes.append((name, if_generation_match))
        if self.on_write:
            self.on_write(name, if_generation_match)
        if self.fail_writes:
            raise OSError("gcs down")
        if if_generation_match is not None and self.generations.get(name, 0) != if_generation_match:
            raise self.precondition_exc(name)
        self._next += 1
        self.objects[name], self.generations[name] = text, self._next
        return self._next

    def read(self, name: str):
        self.reads.append(name)
        if self.fail_reads:
            raise TimeoutError("gcs read timeout")
        return self.objects.get(name), self.generations.get(name)


def _use_store(proxy, store: _FakeStore) -> _FakeStore:
    # Bind BarStorePreconditionFailed from the active proxy module dynamically per write.
    class _BoundStore:
        def __getattr__(self, item):
            return getattr(store, item)

        @property
        def timeout(self):
            return store.timeout

        @timeout.setter
        def timeout(self, value):
            store.timeout = value

        def write(self, name, text, if_generation_match=None):
            store.precondition_exc = proxy.BarStorePreconditionFailed
            return store.write(name, text, if_generation_match=if_generation_match)

        def read(self, name):
            return store.read(name)

    proxy._bar_store_client = _BoundStore()
    return store


def _clock(proxy, monkeypatch, hhmmss: str) -> None:
    h, m, s = (int(x) for x in hhmmss.split(":"))
    monkeypatch.setattr(proxy, "get_tw_now", lambda: datetime(2026, 12, 8, h, m, s, tzinfo=proxy.TW_TZ))


def _tick(hhmmss: str, price: float, volume: int, total: int, epoch: int = 1) -> dict:
    return {
        "symbol": "3211",
        "price": price,
        "volume": volume,
        "total_volume": total,
        "timestamp": f"2026-12-08T{hhmmss}+08:00",
        "updated_at": f"2026-12-08T{hhmmss}+08:00",
        "session_epoch": epoch,
    }


def _feed(proxy, ticks: list[dict]) -> None:
    for tick in ticks:
        with proxy._state_lock:
            proxy.record_stock_tick("3211", tick)


def test_t_b1_overlap_old_instance_superseded_and_stops_writing(monkeypatch):
    """T-B1: old writes -> new restores & writes -> old gets 412, detects newer, skips & stops issuing writes."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore()

    old = _load_proxy_main("proxy_old_tb1")
    old.PROCESS_STARTED_AT = "2026-12-08T08:50:00.000+08:00"
    _use_store(old, store)
    monkeypatch.setattr(old, "_bar_store_writer_loop", lambda: None)
    _clock(old, monkeypatch, "10:17:30")
    _feed(old, [_tick("09:00:01", 176.0, 30, 30), _tick("10:17:05", 177.0, 5, 35)])
    assert old.flush_bar_store_once() == 1

    name = "proxy-streaming-bars/2026-12-08/3211.json"
    assert json.loads(store.objects[name])["process_instance"] == old.PROCESS_INSTANCE_ID
    assert json.loads(store.objects[name])["process_started_at"] == old.PROCESS_STARTED_AT

    # Replacement instance restores old's generation and writes newer data.
    new = _load_proxy_main("proxy_new_tb1")
    new.PROCESS_STARTED_AT = "2026-12-08T10:18:00.000+08:00"
    _use_store(new, store)
    monkeypatch.setattr(new, "_bar_store_writer_loop", lambda: None)
    _clock(new, monkeypatch, "10:19:10")
    assert new.restore_symbol_bars("3211") is True
    _feed(new, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.0, 2, 41)])
    _clock(new, monkeypatch, "10:20:10")
    assert new.flush_bar_store_once() == 1
    new_payload_raw = store.objects[name]
    assert json.loads(new_payload_raw)["process_instance"] == new.PROCESS_INSTANCE_ID

    # Old instance attempts a normal write -> 412 -> readback -> sees newer -> skip + mark superseded.
    _clock(old, monkeypatch, "10:20:15")
    _feed(old, [_tick("10:20:10", 177.5, 1, 36)])
    assert old.flush_bar_store_once() == 0
    assert old.bar_store_stats["superseded_skips"] == 1
    assert store.objects[name] == new_payload_raw
    assert name in old._bar_store_superseded

    # Subsequent write attempts by old issue ZERO network requests (both normal and shutdown).
    writes_before = len(store.writes)
    reads_before = len(store.reads)
    old._bar_store_dirty.add("3211")
    assert old.flush_bar_store_once() == 0
    assert old.flush_bar_store_for_shutdown(5.0)["written"] == 0
    assert len(store.writes) == writes_before
    assert len(store.reads) == reads_before


def test_t_b2_new_instance_without_prior_read_takes_over_older_object(monkeypatch):
    """T-B2: new has no cached generation (precondition=0); 412 reads older payload, adopts gen, retries & wins."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore()

    old = _load_proxy_main("proxy_old_tb2")
    old.PROCESS_STARTED_AT = "2026-12-08T08:50:00.000+08:00"
    _use_store(old, store)
    monkeypatch.setattr(old, "_bar_store_writer_loop", lambda: None)
    _clock(old, monkeypatch, "10:17:30")
    _feed(old, [_tick("09:00:01", 176.0, 30, 30), _tick("10:17:05", 177.0, 5, 35)])
    assert old.flush_bar_store_once() == 1
    name = "proxy-streaming-bars/2026-12-08/3211.json"

    new = _load_proxy_main("proxy_new_tb2")
    new.PROCESS_STARTED_AT = "2026-12-08T10:18:00.000+08:00"
    _use_store(new, store)
    monkeypatch.setattr(new, "_bar_store_writer_loop", lambda: None)
    _clock(new, monkeypatch, "10:20:10")
    _feed(new, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.0, 2, 41)])
    assert name not in new._bar_store_generations

    assert new.flush_bar_store_once() == 1
    assert json.loads(store.objects[name])["process_instance"] == new.PROCESS_INSTANCE_ID
    assert json.loads(store.objects[name])["process_started_at"] == new.PROCESS_STARTED_AT
    assert new.bar_store_stats["superseded_skips"] == 0
    assert new._bar_store_generations[name] == store.generations[name]


def test_t_b3_legacy_payload_without_process_started_at_treated_as_newer(monkeypatch):
    """T-B3: Existing object without process_started_at is conservatively treated as newer on normal write."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore()
    name = "proxy-streaming-bars/2026-12-08/3211.json"
    store.objects[name] = '{"process_instance":"legacy-v1"}'
    store.generations[name] = 77

    proxy = _load_proxy_main("proxy_tb3")
    proxy.PROCESS_STARTED_AT = "2026-12-08T10:18:00.000+08:00"
    _use_store(proxy, store)
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    _clock(proxy, monkeypatch, "10:20:10")
    _feed(proxy, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.0, 2, 41)])

    assert proxy.flush_bar_store_once() == 0
    assert store.objects[name] == '{"process_instance":"legacy-v1"}'
    assert proxy.bar_store_stats["superseded_skips"] == 1
    assert name in proxy._bar_store_superseded


def test_t_b4_retry_412_requeues_dirty_and_succeeds_next_flush(monkeypatch):
    """T-B4: Second 412 during retry increments precondition_retries, re-queues symbol dirty, next flush succeeds."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore()

    old = _load_proxy_main("proxy_old_tb4")
    old.PROCESS_STARTED_AT = "2026-12-08T08:50:00.000+08:00"
    _use_store(old, store)
    monkeypatch.setattr(old, "_bar_store_writer_loop", lambda: None)
    _clock(old, monkeypatch, "10:17:30")
    _feed(old, [_tick("09:00:01", 176.0, 30, 30), _tick("10:17:05", 177.0, 5, 35)])
    assert old.flush_bar_store_once() == 1
    name = "proxy-streaming-bars/2026-12-08/3211.json"

    new = _load_proxy_main("proxy_new_tb4")
    new.PROCESS_STARTED_AT = "2026-12-08T10:18:00.000+08:00"
    _use_store(new, store)
    monkeypatch.setattr(new, "_bar_store_writer_loop", lambda: None)
    _clock(new, monkeypatch, "10:20:10")
    _feed(new, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.0, 2, 41)])

    # Simulate another write from old racing between new's readback and new's retry write.
    race_state = {"calls": 0}

    def inject_race(obj_name, precondition):
        race_state["calls"] += 1
        if obj_name == name and race_state["calls"] == 2:
            store.generations[name] += 1  # older instance bumped generation right before retry

    store.on_write = inject_race
    assert new.flush_bar_store_once() == 0
    assert "3211" in new._bar_store_dirty
    assert new.bar_store_stats["precondition_retries"] == 1
    assert new.bar_store_stats["superseded_skips"] == 0
    assert name not in new._bar_store_superseded

    # Next flush without race succeeds and clears dirty.
    store.on_write = None
    assert new.flush_bar_store_once() == 1
    assert "3211" not in new._bar_store_dirty
    assert json.loads(store.objects[name])["process_instance"] == new.PROCESS_INSTANCE_ID
    assert new.bar_store_stats["precondition_retries"] == 1


def test_t_b5_symbols_watch_list_uses_same_generation_protection(monkeypatch):
    """T-B5: _symbols watch list carries process_instance + process_started_at and shares generation protection."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore()
    name = "proxy-streaming-bars/2026-12-08/_symbols.json"

    old = _load_proxy_main("proxy_old_tb5")
    old.PROCESS_STARTED_AT = "2026-12-08T08:50:00.000+08:00"
    _use_store(old, store)
    _clock(old, monkeypatch, "10:17:30")
    old.watched_orderbook_symbols["3211"] = old.time.time() + 600
    assert old.persist_symbol_bars("_symbols") is True
    old_doc = json.loads(store.objects[name])
    assert old_doc["process_instance"] == old.PROCESS_INSTANCE_ID
    assert old_doc["process_started_at"] == old.PROCESS_STARTED_AT

    # New instance takes over _symbols via 412 -> readback -> retry.
    new = _load_proxy_main("proxy_new_tb5")
    new.PROCESS_STARTED_AT = "2026-12-08T10:18:00.000+08:00"
    _use_store(new, store)
    _clock(new, monkeypatch, "10:19:00")
    new.watched_orderbook_symbols["2330"] = new.time.time() + 600
    assert new.persist_symbol_bars("_symbols") is True
    assert json.loads(store.objects[name])["process_instance"] == new.PROCESS_INSTANCE_ID

    # Old instance trying to write _symbols is superseded and stops issuing writes.
    assert old.persist_symbol_bars("_symbols") is False
    assert old.bar_store_stats["superseded_skips"] == 1
    assert json.loads(store.objects[name])["process_instance"] == new.PROCESS_INSTANCE_ID
    writes_before = len(store.writes)
    assert old.persist_symbol_bars("_symbols") is False
    assert len(store.writes) == writes_before


def test_t_b6_read_failure_after_412_records_write_failure_and_requeues_dirty(monkeypatch):
    """T-B6: GCS read error during 412 recovery increments write_failures, re-queues dirty, never breaks ticks."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore(fail_reads=True)
    name = "proxy-streaming-bars/2026-12-08/3211.json"
    store.objects[name] = '{"process_instance":"other","process_started_at":"2026-12-08T08:50:00.000+08:00"}'
    store.generations[name] = 55

    proxy = _load_proxy_main("proxy_tb6")
    _use_store(proxy, store)
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    _clock(proxy, monkeypatch, "10:20:10")
    _feed(proxy, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.0, 2, 41)])

    assert proxy.flush_bar_store_once() == 0
    assert proxy.bar_store_stats["write_failures"] == 1
    assert "TimeoutError" in str(proxy.bar_store_stats["last_write_error"])
    assert "3211" in proxy._bar_store_dirty
    assert name not in proxy._bar_store_superseded
    # Tick processing stays intact.
    _feed(proxy, [_tick("10:20:30", 180.0, 3, 44)])
    assert [row["ts"][11:16] for row in proxy.minute_bars["3211"]] == ["10:19", "10:20"]


def test_equal_started_at_tiebreaks_by_process_instance(monkeypatch):
    """Equal process_started_at breaks ties lexicographically on process_instance."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore()
    ts = "2026-12-08T10:18:00.000+08:00"

    inst_a = _load_proxy_main("proxy_tie_a")
    inst_a.PROCESS_STARTED_AT = ts
    inst_a.PROCESS_INSTANCE_ID = "aaaaaaaaaaaa"
    _use_store(inst_a, store)
    monkeypatch.setattr(inst_a, "_bar_store_writer_loop", lambda: None)
    _clock(inst_a, monkeypatch, "10:20:10")
    _feed(inst_a, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.0, 2, 41)])
    assert inst_a.flush_bar_store_once() == 1

    inst_b = _load_proxy_main("proxy_tie_b")
    inst_b.PROCESS_STARTED_AT = ts
    inst_b.PROCESS_INSTANCE_ID = "bbbbbbbbbbbb"
    _use_store(inst_b, store)
    monkeypatch.setattr(inst_b, "_bar_store_writer_loop", lambda: None)
    _clock(inst_b, monkeypatch, "10:20:10")
    _feed(inst_b, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.5, 2, 41)])
    assert inst_b.flush_bar_store_once() == 1

    name = "proxy-streaming-bars/2026-12-08/3211.json"
    assert json.loads(store.objects[name])["process_instance"] == "bbbbbbbbbbbb"


def test_412_when_object_deleted_retries_with_zero_precondition(monkeypatch):
    """If an object disappeared between writes (read returns None), retry once with if_generation_match=0."""
    monkeypatch.setenv("PROXY_BAR_STORE_BUCKET", "test-bucket")
    store = _FakeStore()
    proxy = _load_proxy_main("proxy_absent")
    _use_store(proxy, store)
    monkeypatch.setattr(proxy, "_bar_store_writer_loop", lambda: None)
    _clock(proxy, monkeypatch, "10:20:10")
    _feed(proxy, [_tick("10:19:05", 178.0, 4, 39), _tick("10:20:05", 179.0, 2, 41)])
    assert proxy.flush_bar_store_once() == 1

    # Delete object from store while proxy still caches the old generation.
    name = "proxy-streaming-bars/2026-12-08/3211.json"
    del store.objects[name]
    del store.generations[name]

    proxy._bar_store_dirty.add("3211")
    assert proxy.flush_bar_store_once() == 1
    assert store.writes[-1] == (name, 0)
    assert json.loads(store.objects[name])["process_instance"] == proxy.PROCESS_INSTANCE_ID
