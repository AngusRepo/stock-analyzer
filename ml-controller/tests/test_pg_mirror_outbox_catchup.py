"""Offline unit & SQLite-backed tests for Cloud SQL Stage 1 S1-4 (board#788 / #581):
ml-controller/pg_mirror/outbox.py and ml-controller/pg_mirror/catchup.py.

Runs cleanly in GitHub CI (zero psycopg dependency) while testing against real
SQLite schemas built directly from worker/domain-migrations/ops/0035_pg_mirror_outbox.sql.
Live PG 16 integration tests live in scripts/cloudsql/tests/test_pg_mirror_catchup_live.py.
"""
from __future__ import annotations

import contextlib
import hashlib
import io
import json
import logging
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from pg_mirror import catchup
from pg_mirror.outbox import (
    InMemoryOutboxStore,
    OpsD1OutboxStore,
    OutboxEntry,
    OutboxStore,
    SqliteOpsD1Executor,
    compute_payload_mac,
    enqueue_outbox_entry,
    format_utc_ts,
    purge_pg_applied_flushes,
    sign_mirror_request,
    split_payload_into_parts,
    verify_mirror_request,
    verify_payload_mac,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
OPS_OUTBOX_MIGRATION = REPO_ROOT / "worker" / "domain-migrations" / "ops" / "0035_pg_mirror_outbox.sql"

# Cross-language vector shared verbatim with worker/src/lib/pgMirrorTriggerTasks.test.ts
CROSS_LANG_KEY = "test-hmac-key-vector-v1-0123456789abcdef"
CROSS_LANG_FLUSH_ID = "flush:worker:20261220:abc123"
CROSS_LANG_TS = 1766188800
CROSS_LANG_BODY = (
    '{"trigger_id":"flush:worker:20261220:abc123","domain":"learning","kv_lost_converted":2}'
)
CROSS_LANG_PARTS = [
    '{"entries":[{"seq":1,"sql":"INSERT INTO predictions VALUES (?)",',
    '"params":[42]}]}',
]
EXPECTED_BODY_SHA256 = "f4363fb774a7b14e4d88bfbd7123dd762bda9288c75e3248624161b2213296ab"
EXPECTED_REQ_SIG = "v1=55ca241d16ff686b8aa09c21da190a20db689f2249258bc0a1d1a5bf35ce6696"
EXPECTED_PAYLOAD_MAC = "v1=a9bea39d93dc820607be7d527d0aaf3404e05df2ff70e5e2ec29fbd8def76e6e"


# ── Lightweight fake PG connection backed by sqlite3 (for CI offline tests) ───
class _FakePgCursor:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn
        self._cur: sqlite3.Cursor | None = None
        self.rowcount = 0

    def __enter__(self) -> "_FakePgCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._cur is not None:
            self._cur.close()

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        # Translate `"schema"."table"` -> `"schema__table"` and `%s` -> `?` for local SQLite fake.
        s = sql.replace('"learning".', '"learning__').replace('"pg_mirror".', '"pg_mirror__')
        s = s.replace('__"', '__')
        s = s.replace("%s", "?")
        converted = tuple(
            p.strftime("%Y-%m-%d %H:%M:%S") if isinstance(p, datetime) else p
            for p in params
        )
        self._cur = self._conn.execute(s, converted)
        self.rowcount = self._cur.rowcount

    def fetchone(self) -> Any:
        return self._cur.fetchone() if self._cur else None

    def fetchall(self) -> list[Any]:
        return self._cur.fetchall() if self._cur else []


class FakePgConnection:
    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.executescript(
            """
            CREATE TABLE pg_mirror__applied_flush_v1 (
              flush_id TEXT PRIMARY KEY,
              source TEXT NOT NULL,
              entry_count INTEGER NOT NULL,
              d1_changes INTEGER NOT NULL,
              pg_changes INTEGER NOT NULL,
              mismatch_count INTEGER NOT NULL,
              applied_at TEXT NOT NULL
            );
            CREATE TABLE pg_mirror__reconcile_queue_v1 (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              table_name TEXT NOT NULL,
              key_json TEXT NOT NULL,
              reason TEXT NOT NULL,
              enqueued_at TEXT NOT NULL,
              state TEXT NOT NULL DEFAULT 'pending'
            );
            CREATE TABLE learning__append_events (
              id INTEGER PRIMARY KEY,
              payload TEXT NOT NULL
            );
            CREATE TABLE learning__mutable_state (
              k TEXT PRIMARY KEY,
              val TEXT NOT NULL,
              updated_at TEXT NOT NULL
            );
            CREATE TABLE learning__small_full (
              id INTEGER PRIMARY KEY,
              label TEXT NOT NULL
            );
            CREATE TABLE learning__dated_full (
              id INTEGER PRIMARY KEY,
              trade_date TEXT NOT NULL,
              score REAL NOT NULL
            );
            CREATE TABLE learning__big_full_no_override (
              id INTEGER PRIMARY KEY,
              val TEXT NOT NULL
            );
            """
        )
        self.conn.commit()

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self.conn)

    def commit(self) -> None:
        self.conn.commit()

    def close(self) -> None:
        self.conn.close()


def _create_learning_sqlite() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE append_events (
          id INTEGER PRIMARY KEY,
          payload TEXT NOT NULL
        );
        CREATE TABLE mutable_state (
          k TEXT PRIMARY KEY,
          val TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
        CREATE INDEX idx_mutable_state_updated_at ON mutable_state(updated_at);
        CREATE TABLE small_full (
          id INTEGER PRIMARY KEY,
          label TEXT NOT NULL
        );
        CREATE TABLE dated_full (
          id INTEGER PRIMARY KEY,
          trade_date TEXT NOT NULL,
          score REAL NOT NULL
        );
        CREATE INDEX idx_dated_full_trade_date ON dated_full(trade_date);
        CREATE TABLE unindexed_table (
          id INTEGER PRIMARY KEY,
          updated_at TEXT NOT NULL,
          val TEXT NOT NULL
        );
        CREATE TABLE big_full_no_override (
          id INTEGER PRIMARY KEY,
          val TEXT NOT NULL
        );
        """
    )
    conn.commit()
    return conn


def _table_catalog() -> dict[str, catchup.TableCatchupMeta]:
    return {
        "append_events": catchup.TableCatchupMeta(
            table="append_events",
            catchup_class="append_only",
            pk_columns=("id",),
            all_columns=("id", "payload"),
            rowid_column="id",
            estimated_rows=100,
        ),
        "mutable_state": catchup.TableCatchupMeta(
            table="mutable_state",
            catchup_class="updated_at",
            pk_columns=("k",),
            all_columns=("k", "val", "updated_at"),
            updated_at_column="updated_at",
            estimated_rows=50,
        ),
        "small_full": catchup.TableCatchupMeta(
            table="small_full",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "label"),
            estimated_rows=10,
        ),
        "dated_full": catchup.TableCatchupMeta(
            table="dated_full",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "trade_date", "score"),
            estimated_rows=50000,
            keyrange_column="trade_date",
            keyrange_window_days=5,
        ),
        "unindexed_table": catchup.TableCatchupMeta(
            table="unindexed_table",
            catchup_class="updated_at",
            pk_columns=("id",),
            all_columns=("id", "updated_at", "val"),
            updated_at_column="updated_at",
            estimated_rows=50000,
        ),
        "big_full_no_override": catchup.TableCatchupMeta(
            table="big_full_no_override",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "val"),
            estimated_rows=250000,
        ),
    }


def _make_store(kind: str) -> tuple[OutboxStore, sqlite3.Connection | None]:
    if kind == "in_memory":
        return InMemoryOutboxStore(), None
    ops_conn = sqlite3.connect(":memory:")
    ops_conn.executescript(OPS_OUTBOX_MIGRATION.read_text(encoding="utf-8"))
    ops_conn.commit()
    return OpsD1OutboxStore(SqliteOpsD1Executor(ops_conn)), ops_conn


# ── 1. Cross-language HMAC & payload_mac vector test ──────────────────────────
def test_cross_language_hmac_and_payload_mac_vectors() -> None:
    assert hashlib.sha256(CROSS_LANG_BODY.encode("utf-8")).hexdigest() == EXPECTED_BODY_SHA256
    assert sign_mirror_request(CROSS_LANG_KEY, CROSS_LANG_FLUSH_ID, CROSS_LANG_BODY, CROSS_LANG_TS) == EXPECTED_REQ_SIG
    assert verify_mirror_request(
        [CROSS_LANG_KEY], EXPECTED_REQ_SIG, CROSS_LANG_TS, CROSS_LANG_FLUSH_ID, CROSS_LANG_BODY,
        now_seconds=CROSS_LANG_TS + 299,
    ) == (True, "ok")
    # Rotation with next key
    assert verify_mirror_request(
        ["other-key-example", CROSS_LANG_KEY], EXPECTED_REQ_SIG, CROSS_LANG_TS, CROSS_LANG_FLUSH_ID, CROSS_LANG_BODY,
        now_seconds=CROSS_LANG_TS,
    ) == (True, "ok")
    # Out-of-window rejected
    ok, reason = verify_mirror_request(
        [CROSS_LANG_KEY], EXPECTED_REQ_SIG, CROSS_LANG_TS, CROSS_LANG_FLUSH_ID, CROSS_LANG_BODY,
        now_seconds=CROSS_LANG_TS + 301,
    )
    assert not ok and reason == "ts_out_of_window"

    mac = compute_payload_mac(CROSS_LANG_KEY, CROSS_LANG_FLUSH_ID, CROSS_LANG_PARTS)
    assert mac == EXPECTED_PAYLOAD_MAC
    assert verify_payload_mac(["other-key-example", CROSS_LANG_KEY], CROSS_LANG_FLUSH_ID, CROSS_LANG_PARTS, mac) == (True, "ok")
    ok_bad, reason_bad = verify_payload_mac(
        [CROSS_LANG_KEY], CROSS_LANG_FLUSH_ID, [CROSS_LANG_PARTS[0], CROSS_LANG_PARTS[1].replace("42", "99")], mac,
    )
    assert not ok_bad and reason_bad == "mac_mismatch"


def test_split_payload_preserves_multibyte_utf8() -> None:
    text = "台股預測-" * 40
    parts = split_payload_into_parts(text, max_part_bytes=17)
    assert all(len(p.encode("utf-8")) <= 17 for p in parts)
    assert "".join(parts) == text


# ── 2. Dual OutboxStore contract tests (ops D1 SQLite AND InMemory) ───────────
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_replay_reconcile_table_dirty_three_paths(store_kind: str) -> None:
    store, ops_conn = _make_store(store_kind)
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        # Outside TW trading hours: 2026-12-20 14:00 UTC = 22:00 TW
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)

        # Path 1: Payload replay (valid MAC) + duplicate flush handling
        payload_doc = json.dumps({"flush_id": "f-replay-1", "source": "worker", "entries": [{"seq": 1, "sql": "INSERT ..."}]})
        enqueue_outbox_entry(
            store,
            flush_id="f-replay-1",
            source="worker",
            kind="payload",
            tables=["append_events"],
            entry_count=1,
            error_class="timeout",
            created_at=now_str,
            payload_text=payload_doc,
            hmac_key=CROSS_LANG_KEY,
        )
        applied_ids: list[str] = []

        def fake_apply(p: dict[str, Any]) -> dict[str, Any]:
            applied_ids.append(str(p["flush_id"]))
            return {"status": "applied"}

        # Path 2: key_dirty (upsert existing D1 row + delete missing D1 row from PG)
        learning_conn.execute("INSERT INTO mutable_state(k, val, updated_at) VALUES ('k1', 'from_d1', '2026-12-20 13:55:00')")
        learning_conn.commit()
        pg.conn.execute("INSERT INTO learning__mutable_state(k, val, updated_at) VALUES ('k1', 'stale_pg', '2026-12-20 12:00:00')")
        pg.conn.execute("INSERT INTO learning__mutable_state(k, val, updated_at) VALUES ('k_del', 'delete_me', '2026-12-20 12:00:00')")
        pg.conn.commit()
        enqueue_outbox_entry(
            store,
            flush_id="f-key-dirty-1",
            source="controller:service",
            kind="key_dirty",
            tables=["mutable_state"],
            keys=[
                {"table": "mutable_state", "pk": {"k": "k1"}},
                {"table": "mutable_state", "pk": {"k": "k_del"}},
            ],
            entry_count=2,
            error_class="rowcount_mismatch",
            created_at=now_str,
        )

        # Also seed PG reconcile_queue_v1 for key k2
        learning_conn.execute("INSERT INTO mutable_state(k, val, updated_at) VALUES ('k2', 'from_q', '2026-12-20 13:58:00')")
        learning_conn.commit()
        pg.conn.execute(
            "INSERT INTO pg_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('mutable_state', '{\"k\":\"k2\"}', 'rowcount_mismatch', ?, 'pending')",
            (now_str,),
        )
        pg.conn.commit()

        # Path 3: table_dirty covering append_only, updated_at, full (small), full (keyrange), full (large no-override)
        learning_conn.executemany(
            "INSERT INTO append_events(id, payload) VALUES (?, ?)",
            [(1, "a"), (2, "b"), (3, "c")],
        )
        pg.conn.execute("INSERT INTO learning__append_events(id, payload) VALUES (1, 'a')")
        learning_conn.executemany(
            "INSERT INTO small_full(id, label) VALUES (?, ?)",
            [(10, "x"), (20, "y")],
        )
        pg.conn.executemany(
            "INSERT INTO learning__small_full(id, label) VALUES (?, ?)",
            [(10, "old_x"), (99, "orphan")],
        )
        learning_conn.executemany(
            "INSERT INTO dated_full(id, trade_date, score) VALUES (?, ?, ?)",
            [(1, "2026-12-01", 0.1), (2, "2026-12-19", 0.9)],
        )
        learning_conn.commit()
        pg.conn.commit()

        enqueue_outbox_entry(
            store,
            flush_id="f-dirty-small-and-append",
            source="worker",
            kind="table_dirty",
            tables=["append_events", "small_full", "dated_full"],
            entry_count=3,
            error_class="kv_lost",
            created_at=now_str,
        )
        enqueue_outbox_entry(
            store,
            flush_id="f-dirty-big",
            source="worker",
            kind="table_dirty",
            tables=["big_full_no_override"],
            entry_count=1,
            error_class="breaker_open",
            created_at=now_str,
        )

        res = catchup.run(
            outbox_store=store,
            apply_fn=fake_apply,
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=catchup.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=now,
        )
        assert res.status == "ok"
        assert res.replayed == 1
        assert applied_ids == ["f-replay-1"]
        assert store.get("f-replay-1").state == "applied"
        assert store.get_parts("f-replay-1") == []  # parts deleted immediately after terminal

        assert res.reconciled == 1
        assert res.reconcile_queue_processed == 1
        assert res.table_dirty_processed == 1
        assert res.weekend_reload_required_tables == ["big_full_no_override"]

        # Verify PG convergence
        mut_rows = dict(pg.conn.execute("SELECT k, val FROM learning__mutable_state").fetchall())
        assert mut_rows == {"k1": "from_d1", "k2": "from_q"}
        assert pg.conn.execute("SELECT COUNT(*) FROM pg_mirror__reconcile_queue_v1 WHERE state='pending'").fetchone()[0] == 0

        app_rows = pg.conn.execute("SELECT id, payload FROM learning__append_events ORDER BY id").fetchall()
        assert app_rows == [(1, "a"), (2, "b"), (3, "c")]

        small_rows = pg.conn.execute("SELECT id, label FROM learning__small_full ORDER BY id").fetchall()
        assert small_rows == [(10, "x"), (20, "y")]  # stale orphan 99 deleted!

        dated_rows = pg.conn.execute("SELECT id, trade_date FROM learning__dated_full ORDER BY id").fetchall()
        assert dated_rows == [(2, "2026-12-19")]  # bounded 5-day window only
    finally:
        if ops_conn:
            ops_conn.close()
        learning_conn.close()
        pg.close()


# ── 3. MAC mismatch -> poison, NEVER executed ─────────────────────────────────
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_mac_mismatch_marks_poison_and_never_calls_apply(store_kind: str) -> None:
    store, ops_conn = _make_store(store_kind)
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        tampered_entry = OutboxEntry(
            flush_id="f-forged-1",
            domain="learning",
            source="worker",
            kind="payload",
            tables=["predictions"],
            entry_count=1,
            payload_parts=1,
            payload_mac="v1=" + ("0" * 64),  # forged MAC
            error_class="timeout",
            state="pending",
            created_at=format_utc_ts(now),
        )
        store.put(tampered_entry, ['{"flush_id":"f-forged-1","entries":[{"sql":"DELETE FROM predictions"}]}'])

        called = False

        def apply_must_not_run(_payload: dict[str, Any]) -> dict[str, Any]:
            nonlocal called
            called = True
            return {"status": "applied"}

        res = catchup.run(
            outbox_store=store,
            apply_fn=apply_must_not_run,
            hmac_keys=[CROSS_LANG_KEY],
            now_utc=now,
        )
        assert not called, "apply_fn MUST NOT run when payload_mac verification fails!"
        assert res.mac_mismatches == 1
        assert res.poisoned == 1
        hdr = store.get("f-forged-1")
        assert hdr is not None
        assert hdr.state == "poison"
        assert hdr.error_class == "mac_mismatch"
    finally:
        if ops_conn:
            ops_conn.close()


# ── 4. Retry limit -> poison -> auto-enqueues table_dirty -> cleans poison parts
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_retry_exhaustion_turns_poison_and_reconciles_tables(store_kind: str) -> None:
    store, ops_conn = _make_store(store_kind)
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        t0 = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        learning_conn.execute("INSERT INTO small_full(id, label) VALUES (1, 'reconciled_after_poison')")
        learning_conn.commit()
        enqueue_outbox_entry(
            store,
            flush_id="f-flaky-1",
            source="worker",
            kind="payload",
            tables=["small_full"],
            entry_count=1,
            error_class="connect",
            created_at=format_utc_ts(t0),
            payload_text='{"flush_id":"f-flaky-1","entries":[]}',
            hmac_key=CROSS_LANG_KEY,
        )

        def always_fail(_payload: dict[str, Any]) -> dict[str, Any]:
            return {"status": "failed", "error_class": "pg_40P01"}

        # Attempt 1
        r1 = catchup.run(outbox_store=store, apply_fn=always_fail, hmac_keys=[CROSS_LANG_KEY], now_utc=t0)
        assert r1.replay_retries_scheduled == 1
        assert store.get("f-flaky-1").attempts == 1
        assert store.get("f-flaky-1").state == "pending"

        # Within backoff (30s < 60s) -> skipped
        r_skip = catchup.run(
            outbox_store=store, apply_fn=always_fail, hmac_keys=[CROSS_LANG_KEY],
            now_utc=t0 + timedelta(seconds=30),
        )
        assert r_skip.replay_retries_scheduled == 0
        assert store.get("f-flaky-1").attempts == 1

        # Attempt 2 (after 65s)
        r2 = catchup.run(
            outbox_store=store, apply_fn=always_fail, hmac_keys=[CROSS_LANG_KEY],
            now_utc=t0 + timedelta(seconds=65),
        )
        assert r2.replay_retries_scheduled == 1
        assert store.get("f-flaky-1").attempts == 2

        # Attempt 3 (after 400s > 300s backoff) -> poison + enqueues poison_reconcile:f-flaky-1 + reconciles + deletes poison parts!
        r3 = catchup.run(
            outbox_store=store,
            apply_fn=always_fail,
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=catchup.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=t0 + timedelta(seconds=400),
        )
        assert r3.poisoned == 1
        assert r3.table_dirty_processed == 1
        hdr = store.get("f-flaky-1")
        assert hdr.state == "poison"
        assert hdr.resolved_at is not None
        assert store.get_parts("f-flaky-1") == []  # parts cleaned once poison reconciled
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=1").fetchone()[0] == "reconciled_after_poison"
    finally:
        if ops_conn:
            ops_conn.close()
        learning_conn.close()
        pg.close()


# ── 5. Retention 30 / 30 / 45 days (SPEC §3.6 / §10-7) ───────────────────────
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_retention_policies_30_30_45_days(store_kind: str) -> None:
    store, ops_conn = _make_store(store_kind)
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        d31 = format_utc_ts(now - timedelta(days=31))
        d29 = format_utc_ts(now - timedelta(days=29))
        d46 = format_utc_ts(now - timedelta(days=46))
        d44 = format_utc_ts(now - timedelta(days=44))

        # 31-day applied header (delete header + any parts)
        store.put(
            OutboxEntry("f-old-applied", "learning", "worker", "payload", ["t"], 1, "timeout", d31, state="applied", payload_parts=1),
            ["old-part"],
        )
        # 29-day applied header (delete parts, keep header)
        store.put(
            OutboxEntry("f-new-applied", "learning", "worker", "payload", ["t"], 1, "timeout", d29, state="applied", payload_parts=1),
            ["new-part"],
        )
        # 31-day unresolved poison (delete parts AND header since > 30d)
        store.put(
            OutboxEntry("f-old-poison", "learning", "worker", "payload", ["t"], 1, "mac_mismatch", d31, state="poison", payload_parts=1),
            ["old-poison-part"],
        )
        # 29-day unresolved poison (keep parts & header until 30d or reconciled)
        store.put(
            OutboxEntry("f-fresh-poison", "learning", "worker", "payload", ["t"], 1, "mac_mismatch", d29, state="poison", payload_parts=1),
            ["fresh-poison-part"],
        )
        # 31-day STILL pending (never delete pending headers or parts!)
        store.put(
            OutboxEntry("f-old-pending", "learning", "worker", "table_dirty", ["t"], 1, "timeout", d31, state="pending"),
            [],
        )

        # PG applied_flush_v1: 46d deleted, 44d kept
        pg.conn.executemany(
            "INSERT INTO pg_mirror__applied_flush_v1 VALUES (?, 'worker', 1, 1, 1, 0, ?)",
            [("pg-46d", d46), ("pg-44d", d44)],
        )
        pg.conn.commit()

        stats = store.purge(now)
        pg_deleted = purge_pg_applied_flushes(pg, now)

        assert stats.headers_deleted == 2  # f-old-applied, f-old-poison
        assert stats.parts_deleted >= 3    # old-part, new-part, old-poison-part
        assert store.get("f-old-applied") is None
        assert store.get("f-old-poison") is None
        assert store.get("f-new-applied") is not None
        assert store.get_parts("f-new-applied") == []
        assert store.get("f-fresh-poison") is not None
        assert store.get_parts("f-fresh-poison") == ["fresh-poison-part"]
        assert store.get("f-old-pending") is not None

        assert pg_deleted == 1
        remaining_pg = [r[0] for r in pg.conn.execute("SELECT flush_id FROM pg_mirror__applied_flush_v1").fetchall()]
        assert remaining_pg == ["pg-44d"]
    finally:
        if ops_conn:
            ops_conn.close()
        pg.close()


# ── 6. Capacity guard: >200 MiB global pending downgrades payload -> table_dirty
def test_capacity_guard_downgrades_to_table_dirty() -> None:
    store = InMemoryOutboxStore()
    e1 = enqueue_outbox_entry(
        store,
        flush_id="f-cap-1",
        source="worker",
        kind="payload",
        tables=["predictions"],
        entry_count=1,
        error_class="timeout",
        payload_text="x" * 100,
        hmac_key=CROSS_LANG_KEY,
        max_global_pending_bytes=150,
    )
    assert e1.kind == "payload"
    assert e1.payload_mac is not None

    e2 = enqueue_outbox_entry(
        store,
        flush_id="f-cap-2",
        source="worker",
        kind="payload",
        tables=["predictions"],
        entry_count=1,
        error_class="timeout",
        payload_text="y" * 100,
        hmac_key=CROSS_LANG_KEY,
        max_global_pending_bytes=150,
    )
    assert e2.kind == "table_dirty"
    assert e2.payload_parts == 0
    assert e2.payload_mac is None


# ── 7. Hard gates: EXPLAIN SCAN -> exit 4, rows_read breaker, slow cooldown, 7429
def test_explain_gate_rejects_scan_with_exit_4() -> None:
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        enqueue_outbox_entry(
            store,
            flush_id="f-unindexed",
            source="worker",
            kind="table_dirty",
            tables=["unindexed_table"],  # no index on updated_at -> SQLite plan is SCAN!
            entry_count=1,
            error_class="kv_lost",
            created_at=format_utc_ts(now),
        )
        res = catchup.run(
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=catchup.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=now,
        )
        assert res.status == "stopped"
        assert res.exit_code == 4
        assert res.error_class == "explain_scan_rejected"
    finally:
        learning_conn.close()
        pg.close()


def test_rows_read_circuit_breaker_and_slow_cooldown_and_7429_stop() -> None:
    class _StubReader:
        def __init__(self, mode: str) -> None:
            self.mode = mode
            self.calls = 0

        def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
            return [{"detail": "SEARCH mutable_state USING INDEX sqlite_autoindex_mutable_state_1 (k=?)"}]

        def query(self, sql: str, params: Any) -> catchup.D1QueryResult:
            self.calls += 1
            if self.mode == "7429":
                raise RuntimeError("D1 request failed: code 7429 D1 DB is overloaded")
            if self.mode == "2x_rows_read":
                return catchup.D1QueryResult(rows=[], rows_read=999, duration_sec=0.01)
            if self.mode == "slow":
                return catchup.D1QueryResult(rows=[], rows_read=1, duration_sec=5.5)
            return catchup.D1QueryResult(rows=[], rows_read=1, duration_sec=0.01)

    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    pg = FakePgConnection()
    try:
        # Case A: 7429 immediate stop (1 call, zero retries)
        store_7429 = InMemoryOutboxStore()
        enqueue_outbox_entry(
            store_7429, flush_id="f-7429", source="worker", kind="key_dirty",
            tables=["mutable_state"], keys=[{"table": "mutable_state", "pk": {"k": "a"}}],
            entry_count=1, error_class="timeout", created_at=format_utc_ts(now),
        )
        stub_7429 = _StubReader("7429")
        r_7429 = catchup.run(
            outbox_store=store_7429, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg, learning_reader=stub_7429,
            table_catalog=_table_catalog(), now_utc=now,
        )
        assert r_7429.status == "stopped"
        assert r_7429.exit_code == 2
        assert r_7429.error_class == "d1_overload_7429"
        assert stub_7429.calls == 1, "7429 MUST stop immediately without retry"

        # Case B: single-statement rows_read > 2x estimate breaker
        store_rr = InMemoryOutboxStore()
        enqueue_outbox_entry(
            store_rr, flush_id="f-rr", source="worker", kind="key_dirty",
            tables=["mutable_state"], keys=[{"table": "mutable_state", "pk": {"k": "a"}}],
            entry_count=1, error_class="timeout", created_at=format_utc_ts(now),
        )
        r_rr = catchup.run(
            outbox_store=store_rr, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg, learning_reader=_StubReader("2x_rows_read"),
            table_catalog=_table_catalog(), now_utc=now,
        )
        assert r_rr.status == "stopped"
        assert r_rr.exit_code == 6
        assert r_rr.error_class == "rows_read_breaker"

        # Case C: slow query (>= 5s) triggers 60s cooldown sleep
        sleeps: list[float] = []
        store_slow = InMemoryOutboxStore()
        enqueue_outbox_entry(
            store_slow, flush_id="f-slow", source="worker", kind="key_dirty",
            tables=["mutable_state"], keys=[{"table": "mutable_state", "pk": {"k": "a"}}],
            entry_count=1, error_class="timeout", created_at=format_utc_ts(now),
        )
        r_slow = catchup.run(
            outbox_store=store_slow, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg, learning_reader=_StubReader("slow"),
            table_catalog=_table_catalog(), now_utc=now, sleep_fn=sleeps.append,
        )
        assert r_slow.status == "ok"
        assert sleeps == [60.0]
    finally:
        pg.close()


# ── 8. TW trading hours (06:30-13:30) skip learning D1 reads ──────────────────
def test_trading_hours_replays_payload_but_never_reads_learning_d1() -> None:
    store = InMemoryOutboxStore()
    pg = FakePgConnection()
    try:
        # Monday 2026-12-21 02:00 UTC = 10:00 TW (inside 06:30-13:30 TW trading hours)
        trading_now = datetime(2026, 12, 21, 2, 0, 0, tzinfo=timezone.utc)
        assert catchup.is_tw_trading_hours(trading_now) is True
        # Monday 2026-12-21 05:30 UTC = 13:30 TW (boundary -> outside trading hours)
        assert catchup.is_tw_trading_hours(datetime(2026, 12, 21, 5, 30, 0, tzinfo=timezone.utc)) is False
        # Saturday 10:00 TW -> weekend, not trading hours
        assert catchup.is_tw_trading_hours(datetime(2026, 12, 19, 2, 0, 0, tzinfo=timezone.utc)) is False

        enqueue_outbox_entry(
            store, flush_id="f-th-payload", source="worker", kind="payload",
            tables=["mutable_state"], entry_count=1, error_class="timeout",
            created_at=format_utc_ts(trading_now),
            payload_text='{"flush_id":"f-th-payload","entries":[]}',
            hmac_key=CROSS_LANG_KEY,
        )
        enqueue_outbox_entry(
            store, flush_id="f-th-dirty", source="worker", kind="table_dirty",
            tables=["mutable_state"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(trading_now),
        )

        class _FailIfCalledReader:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                raise AssertionError("D1 explain MUST NOT be called during TW trading hours!")

            def query(self, sql: str, params: Any) -> catchup.D1QueryResult:
                raise AssertionError("D1 query MUST NOT be called during TW trading hours!")

        res = catchup.run(
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=_FailIfCalledReader(),
            table_catalog=_table_catalog(),
            now_utc=trading_now,
        )
        assert res.status == "ok"
        assert res.trading_hours_deferred is True
        assert res.replayed == 1
        assert res.table_dirty_processed == 0
        assert store.get("f-th-dirty").state == "pending"
    finally:
        pg.close()


# ── 9. SECURITY_REVIEW S-F Sentinel Log Test ──────────────────────────────────
def test_sentinel_parameter_never_appears_in_logs_stdout_stderr() -> None:
    sentinel = "__SENTINEL_9f3__"
    store = InMemoryOutboxStore()
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)

    # Put sentinel inside payload JSON AND inside apply exception message AND inside forged payload
    secret_payload = json.dumps({
        "flush_id": "f-sentinel-1",
        "entries": [{"sql": "INSERT INTO config_lifecycle_state VALUES (?)", "params": [sentinel]}],
    })
    enqueue_outbox_entry(
        store,
        flush_id="f-sentinel-1",
        source="worker",
        kind="payload",
        tables=["mutable_state"],
        entry_count=1,
        error_class="timeout",
        created_at=format_utc_ts(now),
        payload_text=secret_payload,
        hmac_key=CROSS_LANG_KEY,
    )
    # Also add a MAC-mismatched entry containing sentinel in payload text
    store.put(
        OutboxEntry(
            flush_id="f-sentinel-mac",
            domain="learning",
            source="worker",
            kind="payload",
            tables=["mutable_state"],
            entry_count=1,
            payload_parts=1,
            payload_mac="v1=" + ("f" * 64),
            error_class="timeout",
            created_at=format_utc_ts(now),
        ),
        [f'{{"leaked":"{sentinel}"}}'],
    )

    log_stream = io.StringIO()
    handler = logging.StreamHandler(log_stream)
    target_loggers = [logging.getLogger("pg_mirror.outbox"), logging.getLogger("pg_mirror.catchup")]
    prev_levels = [lg.level for lg in target_loggers]
    for lg in target_loggers:
        lg.setLevel(logging.DEBUG)
        lg.addHandler(handler)

    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()

    def failing_apply(_payload: dict[str, Any]) -> dict[str, Any]:
        raise RuntimeError(f"DETAIL: Key (state_json)=({sentinel}) already exists; host=127.0.0.1")

    try:
        with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
            res = catchup.run(
                outbox_store=store,
                apply_fn=failing_apply,
                hmac_keys=[CROSS_LANG_KEY],
                now_utc=now,
                max_attempts=1,
            )
    finally:
        for lg, prev in zip(target_loggers, prev_levels):
            lg.removeHandler(handler)
            lg.setLevel(prev)

    combined = "\n".join([
        log_stream.getvalue(),
        stdout_buf.getvalue(),
        stderr_buf.getvalue(),
        json.dumps(res.to_summary_dict()),
    ])
    assert sentinel not in combined, "S-F VIOLATION: sentinel parameter leaked into logs/output!"
    assert CROSS_LANG_KEY not in combined, "S-F VIOLATION: HMAC key leaked into logs/output!"
    assert "config_lifecycle_state" not in combined, "S-F VIOLATION: raw SQL leaked into logs/output!"
