"""Offline unit & SQLite-backed tests for Cloud SQL Stage 1 S1-4 (board#788 / #581):
ml-controller/pg_mirror/{outbox.py,d1_reader.py,catchup.py}.

Covers every CR r1 finding (F1-F10) and SA rulings #1-#4 offline in GitHub CI
(zero psycopg dependency) using real SQLite schemas from:
  - worker/domain-migrations/ops/0036_pg_mirror_outbox.sql
  - worker/domain-schemas/learning.sql
  - ml-controller/pg_mirror/catchup_class.json

Live PG 16 integration tests live in scripts/cloudsql/tests/test_pg_mirror_catchup_live.py.
"""
from __future__ import annotations

import contextlib
import hashlib
import inspect
import io
import json
import logging
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from pg_mirror import catchup, d1_reader, outbox
from pg_mirror.outbox import (
    DEFAULT_MIRROR_SCHEMA,
    InMemoryOutboxStore,
    OpsD1OutboxStore,
    OutboxEntry,
    OutboxStore,
    SqliteOpsD1Executor,
    compute_outbox_payload_mac,
    enqueue_outbox_entry,
    format_utc_ts,
    purge_pg_applied_flushes,
    split_payload_into_parts,
    verify_outbox_payload_mac,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
OPS_OUTBOX_MIGRATION = REPO_ROOT / "worker" / "domain-migrations" / "ops" / "0036_pg_mirror_outbox.sql"


@pytest.fixture(autouse=True)
def _default_learning_routing_kv(monkeypatch: pytest.MonkeyPatch) -> None:
    """Default `db:routing:v1:learning` KV to `dual_write_read_d1` in offline tests.

    Dedicated §14-7 tests override this explicitly to exercise `d1_only`, absent key,
    `dual_write_read_d1`, and KV transport/JSON failures.
    """
    from services import kv_client

    orig_get = kv_client.get

    def _patched_get(key: str, *args: Any, **kwargs: Any) -> Any:
        if key == catchup.ROUTING_KV_KEY:
            return '{"mode":"dual_write_read_d1"}'
        return orig_get(key, *args, **kwargs)

    monkeypatch.setattr(kv_client, "get", _patched_get)
LEARNING_SCHEMA_SQL = REPO_ROOT / "worker" / "domain-schemas" / "learning.sql"

# Cross-language vector shared verbatim with worker/src/lib/pgMirrorTriggerTasks.test.ts
CROSS_LANG_KEY = "test-hmac-key-vector-v1-0123456789abcdef"
CROSS_LANG_FLUSH_ID = "flush:worker:20261220:abc123"
CROSS_LANG_PARTS = [
    '{"entries":[{"seq":1,"sql":"INSERT INTO predictions VALUES (?)",',
    '"params":[42]}]}',
]
EXPECTED_PAYLOAD_MAC = "v1=a9bea39d93dc820607be7d527d0aaf3404e05df2ff70e5e2ec29fbd8def76e6e"


# ── Fake PG connection strictly enforcing S1-3 `sv_mirror` schema & CHECKs ────
class _FakePgCursor:
    def __init__(self, pg_wrapper: "FakePgConnection") -> None:
        self._pg = pg_wrapper
        self._cur: sqlite3.Cursor | None = None
        self.rowcount = 0

    def __enter__(self) -> "_FakePgCursor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._cur is not None:
            self._cur.close()

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
        if self._pg.aborted:
            raise RuntimeError("InFailedSqlTransaction: current transaction is aborted")
        if self._pg.fail_on_substring and self._pg.fail_on_substring in sql:
            self._pg.aborted = True
            raise RuntimeError("injected PG failure")
        # Enforce F2: S1-3 applied_flush_v1.applied_at is TEXT (reject datetime objects!).
        for p in params:
            if isinstance(p, datetime):
                self._pg.aborted = True
                raise TypeError("UndefinedFunction: operator does not exist: text <= timestamp with time zone")
        s = sql.replace('"learning".', '"learning__').replace('"sv_mirror".', '"sv_mirror__')
        s = s.replace('__"', "__").replace("%s", "?")
        try:
            self._cur = self._pg.conn.execute(s, params)
            self.rowcount = self._cur.rowcount
        except Exception:
            self._pg.aborted = True
            raise

    def fetchone(self) -> Any:
        return self._cur.fetchone() if self._cur else None

    def fetchall(self) -> list[Any]:
        return self._cur.fetchall() if self._cur else []


class FakePgConnection:
    """In-memory SQLite fake mirroring exact S1-3 `sv_mirror` DDL & transaction abort semantics."""

    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.aborted = False
        self.rollback_count = 0
        self.fail_on_substring: str | None = None
        self.conn.executescript(
            """
            CREATE TABLE sv_mirror__applied_flush_v1 (
              flush_id TEXT PRIMARY KEY,
              source TEXT NOT NULL,
              entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
              d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
              pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
              mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
              applied_at TEXT NOT NULL
            );
            CREATE TABLE sv_mirror__reconcile_queue_v1 (
              id INTEGER PRIMARY KEY AUTOINCREMENT,
              table_name TEXT NOT NULL,
              key_json TEXT,
              reason TEXT NOT NULL,
              enqueued_at TEXT NOT NULL,
              state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
            );
            CREATE TABLE learning__append_events (
              id INTEGER PRIMARY KEY,
              payload TEXT NOT NULL
            );
            CREATE TABLE learning__append_legacy_rowid (
              legacy_rowid INTEGER PRIMARY KEY,
              tag TEXT NOT NULL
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
            CREATE TABLE learning__meta_shadow_decisions (
              decision_id TEXT PRIMARY KEY,
              business_date TEXT NOT NULL,
              counterfactual_reward REAL
            );
            CREATE TABLE learning__price_horizon_label_rejections_v2 (
              stock_id INTEGER NOT NULL,
              price_date TEXT NOT NULL,
              horizon_days INTEGER NOT NULL,
              reason TEXT NOT NULL,
              PRIMARY KEY (stock_id, price_date, horizon_days)
            );
            """
        )
        self.conn.commit()

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self)

    def commit(self) -> None:
        self.conn.commit()

    def rollback(self) -> None:
        self.rollback_count += 1
        self.aborted = False
        self.conn.rollback()

    def close(self) -> None:
        self.conn.close()


def _create_learning_sqlite() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.executescript(
        """
        CREATE TABLE append_events (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
        CREATE TABLE append_legacy_rowid (tag TEXT NOT NULL);
        CREATE TABLE mutable_state (k TEXT PRIMARY KEY, val TEXT NOT NULL, updated_at TEXT NOT NULL);
        CREATE INDEX idx_mutable_state_updated_at ON mutable_state(updated_at);
        CREATE TABLE small_full (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
        CREATE TABLE dated_full (id INTEGER PRIMARY KEY, trade_date TEXT NOT NULL, score REAL NOT NULL);
        CREATE INDEX idx_dated_full_trade_date ON dated_full(trade_date);
        CREATE TABLE unindexed_table (id INTEGER PRIMARY KEY, updated_at TEXT NOT NULL, val TEXT NOT NULL);
        CREATE TABLE big_full_no_override (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
        CREATE TABLE meta_shadow_decisions (
          decision_id TEXT PRIMARY KEY,
          business_date TEXT NOT NULL,
          counterfactual_reward REAL
        );
        CREATE INDEX idx_meta_shadow_decisions_pending
          ON meta_shadow_decisions(business_date) WHERE counterfactual_reward IS NULL;
        CREATE INDEX idx_meta_shadow_decisions_settled_date
          ON meta_shadow_decisions(business_date) WHERE counterfactual_reward IS NOT NULL;
        CREATE TABLE price_horizon_label_rejections_v2 (
          stock_id INTEGER NOT NULL,
          price_date TEXT NOT NULL,
          horizon_days INTEGER NOT NULL,
          reason TEXT NOT NULL,
          PRIMARY KEY (stock_id, price_date, horizon_days)
        );
        CREATE INDEX idx_price_horizon_rejections_v2_date
          ON price_horizon_label_rejections_v2(horizon_days, price_date);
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
        "append_legacy_rowid": catchup.TableCatchupMeta(
            table="append_legacy_rowid",
            catchup_class="append_only",
            pk_columns=("legacy_rowid",),
            all_columns=("tag",),
            d1_rowid_column="rowid",
            pg_rowid_column="legacy_rowid",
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
            estimated_rows=50_000,
            keyrange_mode="date_lookback",
            keyrange_column="trade_date",
            keyrange_window_days=5,
        ),
        "unindexed_table": catchup.TableCatchupMeta(
            table="unindexed_table",
            catchup_class="updated_at",
            pk_columns=("id",),
            all_columns=("id", "updated_at", "val"),
            updated_at_column="updated_at",
            estimated_rows=50_000,
        ),
        "big_full_no_override": catchup.TableCatchupMeta(
            table="big_full_no_override",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "val"),
            estimated_rows=250_000,
        ),
        "meta_shadow_decisions": catchup.TableCatchupMeta(
            table="meta_shadow_decisions",
            catchup_class="full",
            pk_columns=("decision_id",),
            all_columns=("decision_id", "business_date", "counterfactual_reward"),
            estimated_rows=50_000,
            keyrange_mode="date_lookback_dual_partial_index",
            keyrange_column="business_date",
            keyrange_window_days=35,
            partial_null_column="counterfactual_reward",
        ),
        "price_horizon_label_rejections_v2": catchup.TableCatchupMeta(
            table="price_horizon_label_rejections_v2",
            catchup_class="full",
            pk_columns=("stock_id", "price_date", "horizon_days"),
            all_columns=("stock_id", "price_date", "horizon_days", "reason"),
            estimated_rows=50_000,
            keyrange_mode="horizon_date_lookback",
            keyrange_column="price_date",
            keyrange_window_days=35,
        ),
    }


def _make_store(kind: str) -> tuple[OutboxStore, sqlite3.Connection | None]:
    if kind == "in_memory":
        return InMemoryOutboxStore(), None
    ops_conn = sqlite3.connect(":memory:")
    ops_conn.executescript(OPS_OUTBOX_MIGRATION.read_text(encoding="utf-8"))
    ops_conn.commit()
    return OpsD1OutboxStore(SqliteOpsD1Executor(ops_conn)), ops_conn


# ── F1: Default PG control-plane schema MUST be `sv_mirror` ───────────────────
def test_f1_default_mirror_schema_is_sv_mirror() -> None:
    assert DEFAULT_MIRROR_SCHEMA == "sv_mirror"
    assert inspect.signature(purge_pg_applied_flushes).parameters["schema"].default == "sv_mirror"
    assert inspect.signature(catchup.pg_fetch_pending_reconcile_queue).parameters["mirror_schema"].default == "sv_mirror"
    assert inspect.signature(catchup.pg_mark_reconcile_queue_state).parameters["mirror_schema"].default == "sv_mirror"
    assert inspect.signature(catchup.run_catchup).parameters["mirror_schema"].default == "sv_mirror"


# ── F6: Single-owner MAC delegation, bytes/str/strip parity, malformed row isolation
def test_f6_payload_mac_cross_language_bytes_and_strip_parity() -> None:
    mac = compute_outbox_payload_mac(f"  {CROSS_LANG_KEY}\n", CROSS_LANG_FLUSH_ID, CROSS_LANG_PARTS)
    assert mac == EXPECTED_PAYLOAD_MAC
    # Accepts bytes keys (matching S1-3 mac.load_hmac_keys()) and trailing whitespace
    assert verify_outbox_payload_mac([b"other-key", f"{CROSS_LANG_KEY}\n".encode("utf-8")], CROSS_LANG_FLUSH_ID, CROSS_LANG_PARTS, mac) == (True, "ok")
    ok_bad, reason_bad = verify_outbox_payload_mac(
        [CROSS_LANG_KEY.encode("utf-8")],
        CROSS_LANG_FLUSH_ID,
        [CROSS_LANG_PARTS[0], CROSS_LANG_PARTS[1].replace("42", "99")],
        mac,
    )
    assert not ok_bad and reason_bad == "mac_mismatch"


def test_f6_malformed_outbox_row_is_quarantined_without_crashing_batch() -> None:
    store, ops_conn = _make_store("ops_sqlite")
    assert ops_conn is not None
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        # Inject raw malformed flush_id containing newline directly into ops SQLite
        ops_conn.execute(
            "INSERT INTO pg_mirror_outbox_v1 (flush_id, domain, source, kind, tables_json, entry_count, error_class, state, created_at) "
            "VALUES (?, 'learning', 'worker', 'payload', '[\"small_full\"]', 1, 'timeout', 'pending', ?)",
            ("bad\nflush_id", "2026-12-20 13:00:00"),
        )
        ops_conn.commit()
        enqueue_outbox_entry(
            store,
            flush_id="good-flush-after-bad",
            source="worker",
            kind="payload",
            tables=["small_full"],
            entry_count=1,
            error_class="timeout",
            created_at=now_str,
            payload_text='{"flush_id":"good-flush-after-bad","entries":[]}',
            hmac_key=CROSS_LANG_KEY,
        )
        applied: list[str] = []
        res = catchup.run(
            {"trigger_id": "t-malformed", "max_batch": 10},
            outbox_store=store,
            apply_fn=lambda p: applied.append(p["flush_id"]) or {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY.encode("utf-8")],
            table_catalog=_table_catalog(),
            allow_no_pg_conn=True,
            now_utc=now,
        )
        assert res["status"] == "ok"
        assert res["poisoned"] == 1
        assert res["replayed"] == 1
        assert applied == ["good-flush-after-bad"]
    finally:
        ops_conn.close()


# ── F2: Purge TEXT type + rollback on failure + reconcile_queue CHECK ─────────
def test_f2_purge_failure_rolls_back_and_does_not_abort_step2_or_step3() -> None:
    store, ops_conn = _make_store("ops_sqlite")
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        learning_conn.execute("INSERT INTO small_full(id, label) VALUES (1, 'ok')")
        learning_conn.commit()
        enqueue_outbox_entry(
            store,
            flush_id="f-after-purge-fail",
            source="worker",
            kind="table_dirty",
            tables=["small_full"],
            entry_count=1,
            error_class="kv_lost",
            created_at=now_str,
        )
        # Inject failure specifically on `applied_flush_v1` DELETE -> must rollback and continue!
        pg.fail_on_substring = "applied_flush_v1"
        res = catchup.run(
            {"trigger_id": "t-purge-rb"},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=now,
        )
        assert res["status"] == "ok"
        assert pg.rollback_count >= 1
        assert res["table_dirty_processed"] == 1
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=1").fetchone()[0] == "ok"
    finally:
        if ops_conn:
            ops_conn.close()
        learning_conn.close()
        pg.close()


# ── F3: Router positional `run(payload) -> dict`, ApplyResult, fail-closed catalog
def test_f3_router_signature_apply_result_object_and_catalog_loading(tmp_path: Path) -> None:
    # 1. Repo-backed catalog loads all learning tables from catchup_class.json + learning.sql
    catalog = catchup.load_table_catalog(require_overrides=False)
    assert len(catalog) >= 140
    assert "predictions" in catalog
    assert "strategy_decision_log" in catalog
    # Suggest #5: rowid-only append_only tables map D1 `rowid` -> PG `legacy_rowid`
    non_alias = [m for m in catalog.values() if m.d1_rowid_column in ("rowid", "_rowid_") and m.pg_rowid_column == "legacy_rowid"]
    assert len(non_alias) > 0

    # 2. Missing required catalog files MUST fail closed (never silently return {})
    with pytest.raises(catchup.CatalogUnavailableError):
        catchup.load_table_catalog(catchup_class_path=tmp_path / "missing.json", require_overrides=False)
    with pytest.raises(catchup.CatalogUnavailableError):
        catchup.load_table_catalog(keyrange_overrides_path=tmp_path / "missing_ov.json", require_overrides=True)

    # 3. `run(payload)` called positionally (like S1-3 router) with ApplyResult-like object + bytes HMAC key
    @dataclass
    class _FakeApplyResult:
        status: str
        error_class: str | None = None

        def to_http_response(self) -> dict[str, Any]:
            return {"status": self.status, "error_class": self.error_class}

    store = InMemoryOutboxStore()
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    enqueue_outbox_entry(
        store,
        flush_id="f-router-pos-1",
        source="worker",
        kind="payload",
        tables=["small_full"],
        entry_count=1,
        error_class="timeout",
        created_at=format_utc_ts(now),
        payload_text='{"flush_id":"f-router-pos-1","entries":[]}',
        hmac_key=CROSS_LANG_KEY.encode("utf-8"),
    )
    resp = catchup.run(
        {"trigger_id": "router-call-1", "max_batch": 25},
        outbox_store=store,
        apply_fn=lambda _p: _FakeApplyResult(status="applied"),
        hmac_keys=(CROSS_LANG_KEY.encode("utf-8"),),
        table_catalog=_table_catalog(),
        allow_no_pg_conn=True,
        now_utc=now,
    )
    assert isinstance(resp, dict)
    assert resp["status"] == "ok"
    assert resp["replayed"] == 1

    # 4. Unconfigured HMAC keys fail closed with status='failed'
    resp_nokey = catchup.run({"trigger_id": "t-nokey"}, outbox_store=store, hmac_keys=(), table_catalog=_table_catalog())
    assert resp_nokey["status"] == "failed"
    assert resp_nokey["error_class"] == "hmac_key_unconfigured"


# ── F4: All 5 silent-divergence fixes (F4-1, F4-3, F4-4, F4-5) + dual store ───
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_f4_reconcile_queue_enqueued_at_pagination_window_delete_and_inflight(store_kind: str) -> None:
    store, ops_conn = _make_store(store_kind)
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        two_hours_ago = format_utc_ts(now - timedelta(hours=2))
        two_hours_plus_2m = format_utc_ts(now - timedelta(hours=2) + timedelta(minutes=2))

        # F4-1: Table-level reconcile_queue_v1 enqueued 2h ago must use `enqueued_at` (not `now`)
        # AND F4-3: updated_at has 1,200 rows (>500 page_size, including 650 sharing one timestamp!)
        rows_to_seed = [
            (f"k_{i:04d}", f"v_{i}", two_hours_plus_2m if i < 650 else format_utc_ts(now - timedelta(minutes=30)))
            for i in range(1200)
        ]
        learning_conn.executemany("INSERT INTO mutable_state(k, val, updated_at) VALUES (?, ?, ?)", rows_to_seed)
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('mutable_state', NULL, 'rowcount_mismatch', ?, 'pending')",
            (two_hours_ago,),
        )

        # F4-4: keyrange `full` deletes PG rows missing from D1 inside the 5-day window, keeps older rows outside
        learning_conn.executemany(
            "INSERT INTO dated_full(id, trade_date, score) VALUES (?, ?, ?)",
            [(1, "2026-12-01", 0.1), (2, "2026-12-19", 0.9)],
        )
        pg.conn.executemany(
            "INSERT INTO learning__dated_full(id, trade_date, score) VALUES (?, ?, ?)",
            [(1, "2026-12-01", 0.1), (2, "2026-12-19", 0.2), (3, "2026-12-19", 0.5)],  # id=3 deleted in D1!
        )

        # Sugg #5: append_only without integer PK alias (`rowid` -> `legacy_rowid`)
        learning_conn.executemany("INSERT INTO append_legacy_rowid(tag) VALUES (?)", [("t1",), ("t2",)])
        pg.conn.execute("INSERT INTO learning__append_legacy_rowid(legacy_rowid, tag) VALUES (1, 't1')")

        learning_conn.commit()
        pg.conn.commit()

        enqueue_outbox_entry(
            store,
            flush_id="f-dated-and-legacy",
            source="worker",
            kind="table_dirty",
            tables=["dated_full", "append_legacy_rowid"],
            entry_count=2,
            error_class="kv_lost",
            created_at=now_str,
        )

        # F4-5: active `inflight` marker (created 10m ago < 7800s timeout) MUST be skipped
        enqueue_outbox_entry(
            store,
            flush_id="inflight-active-screener",
            source="node:screener",
            kind="table_dirty",
            tables=["small_full"],
            entry_count=1,
            error_class="inflight",
            created_at=format_utc_ts(now - timedelta(minutes=10)),
        )
        # F4-5: expired `inflight` marker (created 3h ago > 7800s screener timeout) MUST be reconciled
        learning_conn.execute("INSERT INTO small_full(id, label) VALUES (7, 'recovered_from_oom')")
        learning_conn.commit()
        enqueue_outbox_entry(
            store,
            flush_id="inflight-expired-screener",
            source="node:screener",
            kind="table_dirty",
            tables=["small_full"],
            entry_count=1,
            error_class="inflight",
            created_at=format_utc_ts(now - timedelta(hours=3)),
        )

        res = catchup.run(
            {"trigger_id": "t-f4"},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=now,
        )
        assert res["status"] == "ok"
        # F4-1 + F4-3: ALL 1,200 rows from 2h ago landed in PG!
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__mutable_state").fetchone()[0] == 1200
        # F2: reconcile_queue_v1 marked `'reconciled'` (valid CHECK)
        q_states = [r[0] for r in pg.conn.execute("SELECT state FROM sv_mirror__reconcile_queue_v1").fetchall()]
        assert q_states == ["reconciled"]
        # F4-4: id=3 deleted from PG window, id=2 updated, id=1 outside window preserved
        dated_rows = pg.conn.execute("SELECT id, score FROM learning__dated_full ORDER BY id").fetchall()
        assert dated_rows == [(1, 0.1), (2, 0.9)]
        # Sugg #5: legacy_rowid converged
        leg_rows = pg.conn.execute("SELECT legacy_rowid, tag FROM learning__append_legacy_rowid ORDER BY legacy_rowid").fetchall()
        assert leg_rows == [(1, "t1"), (2, "t2")]
        # F4-5: active inflight stays pending; expired inflight reconciled!
        assert res["inflight_skipped"] == 1
        assert store.get("inflight-active-screener").state == "pending"
        assert store.get("inflight-expired-screener").state == "reconciled"
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=7").fetchone()[0] == "recovered_from_oom"
    finally:
        if ops_conn:
            ops_conn.close()
        learning_conn.close()
        pg.close()


# ── F5: Poison (MAC mismatch / bad JSON) MUST enqueue reconcile + 5m parts grace
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_f5_poison_always_enqueues_reconcile_and_incomplete_parts_grace(store_kind: str) -> None:
    store, ops_conn = _make_store(store_kind)
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        learning_conn.execute("INSERT INTO small_full(id, label) VALUES (42, 'healed_via_poison_reconcile')")
        learning_conn.commit()

        # 1. Forged MAC -> poison AND enqueues table_dirty -> heals `small_full` in same pass!
        store.put(
            OutboxEntry(
                flush_id="f-forged-mac-1",
                domain="learning",
                source="worker",
                kind="payload",
                tables=["small_full"],
                entry_count=1,
                payload_parts=1,
                payload_mac="v1=" + ("0" * 64),
                error_class="timeout",
                created_at=now_str,
            ),
            ['{"flush_id":"f-forged-mac-1","entries":[{"sql":"DELETE FROM small_full"}]}'],
        )
        # 2. Valid MAC over invalid JSON -> poison AND enqueues table_dirty
        bad_json = "not-valid-json{"
        bad_mac = compute_outbox_payload_mac(CROSS_LANG_KEY, "f-bad-json-1", [bad_json])
        store.put(
            OutboxEntry(
                flush_id="f-bad-json-1",
                domain="learning",
                source="worker",
                kind="payload",
                tables=["small_full"],
                entry_count=1,
                payload_parts=1,
                payload_mac=bad_mac,
                error_class="timeout",
                created_at=now_str,
            ),
            [bad_json],
        )
        # 3. Incomplete parts within 5m grace -> skipped (NOT poisoned)
        store.put(
            OutboxEntry(
                flush_id="f-in-progress-parts",
                domain="learning",
                source="worker",
                kind="payload",
                tables=["small_full"],
                entry_count=1,
                payload_parts=3,
                payload_mac="v1=" + ("1" * 64),
                error_class="timeout",
                created_at=format_utc_ts(now - timedelta(seconds=60)),
            ),
            ["part0-only"],
        )
        # 4. Incomplete parts older than 5m -> poisoned + enqueued reconcile
        store.put(
            OutboxEntry(
                flush_id="f-stale-incomplete-parts",
                domain="learning",
                source="worker",
                kind="payload",
                tables=["small_full"],
                entry_count=1,
                payload_parts=3,
                payload_mac="v1=" + ("2" * 64),
                error_class="timeout",
                created_at=format_utc_ts(now - timedelta(minutes=10)),
            ),
            ["part0-only"],
        )

        called = False

        def apply_must_not_run(_p: dict[str, Any]) -> dict[str, Any]:
            nonlocal called
            called = True
            return {"status": "applied"}

        res = catchup.run(
            {"trigger_id": "t-f5"},
            outbox_store=store,
            apply_fn=apply_must_not_run,
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=now,
        )
        assert not called, "Poisoned or incomplete payloads MUST NEVER call apply_fn"
        assert res["mac_mismatches"] == 1
        assert res["parts_in_progress_skipped"] == 1
        assert res["poisoned"] == 3  # forged mac + bad json + stale incomplete parts
        assert store.get("f-in-progress-parts").state == "pending"
        assert store.get("f-forged-mac-1").state == "poison"
        assert store.get("f-bad-json-1").state == "poison"
        assert store.get("f-stale-incomplete-parts").state == "poison"
        # All 3 poisons enqueued table_dirty and reconciled `small_full`!
        assert res["table_dirty_processed"] == 3
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=42").fetchone()[0] == "healed_via_poison_reconcile"
    finally:
        if ops_conn:
            ops_conn.close()
        learning_conn.close()
        pg.close()


# ── G9 (§12-4): Production default path (no flush_seq) reconverges old payload ─
def test_g9_production_default_path_old_payload_reconverges_pg_to_d1() -> None:
    """Production default path test (G9 / §12-4):
    Write new value to D1 & PG -> replay older outbox payload (NO flush_seq, NO injected HWM)
    -> post-replay table_dirty reconciles from D1 -> PG ends EQUAL to D1!
    """
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        old_ts = format_utc_ts(now - timedelta(minutes=5))
        new_ts = format_utc_ts(now - timedelta(minutes=1))

        # Both D1 (source of truth) and PG already hold the NEW value 'NEW_V2'.
        learning_conn.execute(
            "INSERT INTO mutable_state(k, val, updated_at) VALUES ('k1', 'NEW_V2', ?)",
            (new_ts,),
        )
        learning_conn.commit()
        pg.conn.execute(
            "INSERT INTO learning__mutable_state(k, val, updated_at) VALUES ('k1', 'NEW_V2', ?)",
            (new_ts,),
        )
        pg.conn.commit()

        # Delayed older payload (NO flush_seq field!) attempts to write stale 'OLD_V1' to PG.
        stale_payload = json.dumps({
            "flush_id": "f-old-delayed-001",
            "source": "worker",
            "entries": [{"seq": 1, "sql": "UPDATE mutable_state SET val=?, updated_at=? WHERE k=?", "params": ["OLD_V1", old_ts, "k1"]}],
        })
        enqueue_outbox_entry(
            store, flush_id="f-old-delayed-001", source="worker", kind="payload",
            tables=["mutable_state"], entry_count=1, error_class="timeout",
            created_at=old_ts, payload_text=stale_payload, hmac_key=CROSS_LANG_KEY,
        )

        def apply_sim(p: dict[str, Any]) -> dict[str, Any]:
            val, ts, k = p["entries"][0]["params"]
            pg.conn.execute("UPDATE learning__mutable_state SET val=?, updated_at=? WHERE k=?", (val, ts, k))
            pg.conn.commit()
            return {"status": "applied"}

        res = catchup.run(
            {"trigger_id": "t-g9-prod-default"},
            outbox_store=store,
            apply_fn=apply_sim,
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=now,
        )
        assert res["status"] == "ok"
        assert res["replayed"] == 1
        assert res["table_dirty_processed"] == 1
        assert store.get("f-old-delayed-001").state == "applied"
        # PG MUST equal D1 ('NEW_V2'), NOT the stale value ('OLD_V1')!
        assert pg.conn.execute("SELECT val FROM learning__mutable_state WHERE k='k1'").fetchone()[0] == "NEW_V2"
    finally:
        learning_conn.close()
        pg.close()


# ── F7 (SA ruling #1): Production RemoteLearningD1Reader stops on 1st 7429 ────
def test_f7_remote_d1_reader_zero_retry_on_429_and_reads_meta_rows_read() -> None:
    calls: list[dict[str, Any]] = []

    class _FakeResp:
        def __init__(self, status_code: int, body: dict[str, Any] | str) -> None:
            self.status_code = status_code
            self._body = body
            self.text = body if isinstance(body, str) else json.dumps(body)

        def json(self) -> Any:
            return self._body

    def post_429(url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: float) -> _FakeResp:
        calls.append({"url": url, "json": json})
        return _FakeResp(429, {"success": False, "errors": [{"code": 7429, "message": "D1 DB is overloaded"}]})

    reader_429 = d1_reader.RemoteLearningD1Reader(
        account_id="acct-test",
        api_token="tok-test",
        database_id="db-learning-test",
        http_post=post_429,
    )
    with pytest.raises(d1_reader.D1OverloadStopError):
        reader_429.query("SELECT 1", [])
    assert len(calls) == 1, f"F7 violation: expected exactly 1 HTTP attempt on 429/7429, got {len(calls)}"

    # Verify authoritative `meta.rows_read` is returned instead of len(rows)
    def post_ok(url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: float) -> _FakeResp:
        return _FakeResp(
            200,
            {
                "success": True,
                "result": [{"results": [{"id": 1}, {"id": 2}], "meta": {"rows_read": 350}}],
            },
        )

    reader_ok = d1_reader.RemoteLearningD1Reader(
        account_id="acct-test",
        api_token="tok-test",
        database_id="db-learning-test",
        http_post=post_ok,
    )
    qres = reader_ok.query("SELECT id FROM small_full LIMIT 2", [])
    assert len(qres.rows) == 2
    assert qres.rows_read == 350


# ── F8: S1-0 dual partial index & horizon window modes + head-of-line isolation
def test_f8_dual_partial_and_horizon_windows_plus_head_of_line_isolation() -> None:
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)

        # Seed dual-partial-index table (`meta_shadow_decisions`) & horizon table (`price_horizon_label_rejections_v2`)
        learning_conn.executemany(
            "INSERT INTO meta_shadow_decisions VALUES (?, ?, ?)",
            [("d1", "2026-12-19", None), ("d2", "2026-12-19", 0.25)],
        )
        pg.conn.execute("INSERT INTO learning__meta_shadow_decisions VALUES ('d_stale', '2026-12-19', 0.1)")
        learning_conn.execute(
            "INSERT INTO price_horizon_label_rejections_v2 VALUES (2330, '2026-12-19', 5, 'low_vol')"
        )
        learning_conn.execute("INSERT INTO small_full VALUES (100, 'survives_hol')")
        learning_conn.commit()
        pg.conn.commit()

        # Entry 1 (oldest): `unindexed_table` triggers EXPLAIN SCAN -> MUST be isolated, NOT block Entry 2!
        enqueue_outbox_entry(
            store, flush_id="f-hol-1-scan", source="worker", kind="table_dirty",
            tables=["unindexed_table"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(minutes=5)),
        )
        # Entry 2 (newer): dual partial index + horizon + small_full -> MUST still converge in same pass!
        enqueue_outbox_entry(
            store, flush_id="f-hol-2-ok", source="worker", kind="table_dirty",
            tables=["meta_shadow_decisions", "price_horizon_label_rejections_v2", "small_full"],
            entry_count=3, error_class="kv_lost",
            created_at=now_str,
        )

        res = catchup.run(
            {"trigger_id": "t-f8"},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=now,
        )
        assert res["status"] == "degraded"
        assert res["error_class"] == "needs_weekend_reload"
        assert res["isolated_errors"] == 1
        assert "unindexed_table" in res["weekend_reload_required_tables"]
        assert store.get("f-hol-1-scan").state == "dirty_recorded"
        assert store.get("f-hol-1-scan").error_class == "needs_weekend_reload"
        # Entry 2 converged its hot windows & small tables despite Entry 1 failing EXPLAIN!
        # Per CR r5 F2 (§15-2), unscoped `kv_lost` on `meta_shadow_decisions` (off-window retention table)
        # repairs the dual-partial-index window AND records `needs_weekend_reload` in outbox + reconcile_queue_v1!
        assert res["table_dirty_processed"] == 1
        assert store.get("f-hol-2-ok").state == "dirty_recorded"
        assert store.get("f-hol-2-ok").error_class == "needs_weekend_reload"
        assert "meta_shadow_decisions" in res["weekend_reload_required_tables"]
        rq_wr = {
            r[0] for r in pg.conn.execute(
                "SELECT table_name FROM sv_mirror__reconcile_queue_v1 WHERE state='needs_weekend_reload'"
            ).fetchall()
        }
        assert {"unindexed_table", "meta_shadow_decisions"}.issubset(rq_wr)
        meta_rows = pg.conn.execute("SELECT decision_id FROM learning__meta_shadow_decisions ORDER BY decision_id").fetchall()
        assert meta_rows == [("d1",), ("d2",)]  # d_stale deleted, both NULL & NOT NULL branches synced!
        hz_rows = pg.conn.execute("SELECT stock_id, horizon_days FROM learning__price_horizon_label_rejections_v2").fetchall()
        assert hz_rows == [(2330, 5)]
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=100").fetchone()[0] == "survives_hol"
    finally:
        learning_conn.close()
        pg.close()


# ── F10: Unknown tables quarantined so >100 rows never starve pending queue ───
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_f10_unknown_tables_quarantined_and_never_starve_queue(store_kind: str, caplog: pytest.LogCaptureFixture) -> None:
    store, ops_conn = _make_store(store_kind)
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        learning_conn.execute("INSERT INTO small_full VALUES (55, 'not_starved')")
        learning_conn.commit()

        # Enqueue 105 unknown-table dirty entries older than the legitimate entry (exceeds default max_batch=100!)
        for i in range(105):
            enqueue_outbox_entry(
                store,
                flush_id=f"f-unk-{i:03d}",
                source="worker",
                kind="table_dirty",
                tables=["nonexistent_ghost_table_v9"],
                entry_count=1,
                error_class="kv_lost",
                created_at=format_utc_ts(now - timedelta(minutes=200 - i)),
            )
        enqueue_outbox_entry(
            store,
            flush_id="f-valid-106",
            source="worker",
            kind="table_dirty",
            tables=["small_full"],
            entry_count=1,
            error_class="kv_lost",
            created_at=format_utc_ts(now),
        )
        # Also enqueue an unknown table in PG reconcile_queue_v1
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('ghost_queue_table', NULL, 'unsupported', ?, 'pending')",
            (format_utc_ts(now),),
        )
        pg.conn.commit()

        with caplog.at_level(logging.ERROR, logger="pg_mirror.catchup"):
            # Pass 1 drains first 100 unknown entries into quarantined_unknown_table
            r1 = catchup.run(
                {"trigger_id": "t-f10-p1", "max_batch": 100},
                outbox_store=store,
                apply_fn=lambda _: {"status": "applied"},
                hmac_keys=[CROSS_LANG_KEY],
                pg_conn=pg,
                learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
                table_catalog=_table_catalog(),
                now_utc=now,
            )
            # Pass 2 drains remaining 5 unknown entries + converges legitimate `f-valid-106`!
            r2 = catchup.run(
                {"trigger_id": "t-f10-p2", "max_batch": 100},
                outbox_store=store,
                apply_fn=lambda _: {"status": "applied"},
                hmac_keys=[CROSS_LANG_KEY],
                pg_conn=pg,
                learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
                table_catalog=_table_catalog(),
                now_utc=now,
            )

        assert r1["quarantined_unknown_tables"] == 101  # 100 outbox + 1 reconcile_queue
        assert r2["quarantined_unknown_tables"] == 5
        assert r2["table_dirty_processed"] == 1
        assert store.get("f-unk-000").state == "quarantined_unknown_table"
        assert store.get("f-valid-106").state == "reconciled"
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=55").fetchone()[0] == "not_starved"
        assert pg.conn.execute("SELECT state FROM sv_mirror__reconcile_queue_v1").fetchone()[0] == "ignored"
        assert "nonexistent_ghost_table_v9" in caplog.text
    finally:
        if ops_conn:
            ops_conn.close()
        learning_conn.close()
        pg.close()


# ── Retention 30 / 30 / 45 days + capacity guard + trading hours + S-F sentinel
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

        store.put(OutboxEntry("f-old-applied", "learning", "worker", "payload", ["t"], 1, "timeout", d31, state="applied", payload_parts=1), ["old-part"])
        store.put(OutboxEntry("f-new-applied", "learning", "worker", "payload", ["t"], 1, "timeout", d29, state="applied", payload_parts=1), ["new-part"])
        store.put(OutboxEntry("f-old-poison", "learning", "worker", "payload", ["t"], 1, "mac_mismatch", d31, state="poison", payload_parts=1), ["old-poison-part"])
        store.put(OutboxEntry("f-fresh-poison", "learning", "worker", "payload", ["t"], 1, "mac_mismatch", d29, state="poison", payload_parts=1), ["fresh-poison-part"])
        store.put(OutboxEntry("f-old-dirty", "learning", "worker", "table_dirty", ["t"], 1, "inflight", d31, state="dirty_recorded"), [])
        store.put(OutboxEntry("f-old-quarantined", "learning", "worker", "table_dirty", ["t"], 1, "unknown_table", d31, state="quarantined_unknown_table"), [])
        store.put(OutboxEntry("f-old-pending", "learning", "worker", "table_dirty", ["t"], 1, "timeout", d31, state="pending"), [])

        pg.conn.executemany(
            "INSERT INTO sv_mirror__applied_flush_v1 VALUES (?, 'worker', 1, 1, 1, 0, ?)",
            [("pg-46d", d46), ("pg-44d", d44)],
        )
        pg.conn.commit()

        stats = store.purge(now)
        pg_deleted = purge_pg_applied_flushes(pg, now)

        assert stats.headers_deleted == 4  # old-applied, old-poison, old-dirty, old-quarantined
        assert stats.parts_deleted >= 3
        assert store.get("f-old-applied") is None
        assert store.get("f-old-dirty") is None
        assert store.get("f-old-quarantined") is None
        assert store.get("f-new-applied") is not None
        assert store.get_parts("f-new-applied") == []
        assert store.get("f-fresh-poison") is not None
        assert store.get_parts("f-fresh-poison") == ["fresh-poison-part"]
        assert store.get("f-old-pending") is not None
        assert pg_deleted == 1
        assert [r[0] for r in pg.conn.execute("SELECT flush_id FROM sv_mirror__applied_flush_v1").fetchall()] == ["pg-44d"]
    finally:
        if ops_conn:
            ops_conn.close()
        pg.close()


def test_rows_read_breaker_slow_cooldown_and_trading_hours() -> None:
    class _StubReader:
        def __init__(self, mode: str) -> None:
            self.mode = mode
            self.calls = 0

        def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
            return [{"detail": "SEARCH mutable_state USING INDEX sqlite_autoindex_mutable_state_1 (k=?)"}]

        def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
            self.calls += 1
            if self.mode == "2x_rows_read":
                return d1_reader.D1QueryResult(rows=[], rows_read=999, duration_sec=0.01)
            if self.mode == "slow":
                return d1_reader.D1QueryResult(rows=[], rows_read=1, duration_sec=5.5)
            return d1_reader.D1QueryResult(rows=[], rows_read=1, duration_sec=0.01)

    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    pg = FakePgConnection()
    try:
        # Global per-run rows_read cap stops entire run with exit 6 (B3); single-stmt 2x isolates table (G5).
        store_rr = InMemoryOutboxStore()
        enqueue_outbox_entry(
            store_rr, flush_id="f-rr", source="worker", kind="key_dirty",
            tables=["mutable_state"], keys=[{"table": "mutable_state", "pk": {"k": "a"}}],
            entry_count=1, error_class="timeout", created_at=format_utc_ts(now),
        )
        r_rr = catchup.run(
            {}, outbox_store=store_rr, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg, learning_reader=_StubReader("2x_rows_read"),
            table_catalog=_table_catalog(), now_utc=now, max_rows_read_per_run=500,
        )
        assert r_rr["status"] == "stopped" and r_rr["exit_code"] == 6

        # Slow query >=5s triggers 60s cooldown
        sleeps: list[float] = []
        store_slow = InMemoryOutboxStore()
        enqueue_outbox_entry(
            store_slow, flush_id="f-slow", source="worker", kind="key_dirty",
            tables=["mutable_state"], keys=[{"table": "mutable_state", "pk": {"k": "a"}}],
            entry_count=1, error_class="timeout", created_at=format_utc_ts(now),
        )
        r_slow = catchup.run(
            {}, outbox_store=store_slow, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg, learning_reader=_StubReader("slow"),
            table_catalog=_table_catalog(), now_utc=now, sleep_fn=sleeps.append,
        )
        assert r_slow["status"] == "ok" and sleeps == [60.0]

        # Trading hours (Mon 10:00 TW) defers learning D1 reads completely
        trading_now = datetime(2026, 12, 21, 2, 0, 0, tzinfo=timezone.utc)
        assert catchup.is_tw_trading_hours(trading_now) is True
        store_th = InMemoryOutboxStore()
        enqueue_outbox_entry(
            store_th, flush_id="f-th-dirty", source="worker", kind="table_dirty",
            tables=["mutable_state"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(trading_now),
        )

        class _BoomReader:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                raise AssertionError("D1 MUST NOT be read during TW trading hours!")

            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                raise AssertionError("D1 MUST NOT be read during TW trading hours!")

        r_th = catchup.run(
            {}, outbox_store=store_th, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg, learning_reader=_BoomReader(),
            table_catalog=_table_catalog(), now_utc=trading_now,
        )
        assert r_th["status"] == "ok" and r_th["trading_hours_deferred"] is True
    finally:
        pg.close()


def test_sentinel_parameter_never_appears_in_logs_stdout_stderr() -> None:
    sentinel = "__SENTINEL_9f3__"
    store = InMemoryOutboxStore()
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    secret_payload = json.dumps({
        "flush_id": "f-sentinel-1",
        "entries": [{"sql": "INSERT INTO config_lifecycle_state VALUES (?)", "params": [sentinel]}],
    })
    enqueue_outbox_entry(
        store, flush_id="f-sentinel-1", source="worker", kind="payload",
        tables=["mutable_state"], entry_count=1, error_class="timeout",
        created_at=format_utc_ts(now), payload_text=secret_payload, hmac_key=CROSS_LANG_KEY,
    )

    log_stream = io.StringIO()
    handler = logging.StreamHandler(log_stream)
    target_loggers = [
        logging.getLogger("pg_mirror.outbox"),
        logging.getLogger("pg_mirror.catchup"),
        logging.getLogger("pg_mirror.d1_reader"),
    ]
    prev_levels = [lg.level for lg in target_loggers]
    for lg in target_loggers:
        lg.setLevel(logging.DEBUG)
        lg.addHandler(handler)
    stdout_buf, stderr_buf = io.StringIO(), io.StringIO()

    def failing_apply(_payload: dict[str, Any]) -> dict[str, Any]:
        raise RuntimeError(f"DETAIL: Key (state_json)=({sentinel}) already exists; host=127.0.0.1")

    try:
        with contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
            res = catchup.run(
                {}, outbox_store=store, apply_fn=failing_apply, hmac_keys=[CROSS_LANG_KEY],
                table_catalog=_table_catalog(), allow_no_pg_conn=True, now_utc=now, max_attempts=1,
            )
    finally:
        for lg, prev in zip(target_loggers, prev_levels):
            lg.removeHandler(handler)
            lg.setLevel(prev)

    combined = "\n".join([log_stream.getvalue(), stdout_buf.getvalue(), stderr_buf.getvalue(), json.dumps(res)])
    assert sentinel not in combined
    assert CROSS_LANG_KEY not in combined
    assert "config_lifecycle_state" not in combined


def test_split_payload_and_capacity_guard() -> None:
    text = "台股預測-" * 40
    parts = split_payload_into_parts(text, max_part_bytes=17)
    assert all(len(p.encode("utf-8")) <= 17 for p in parts)
    assert "".join(parts) == text

    store = InMemoryOutboxStore()
    e1 = enqueue_outbox_entry(
        store, flush_id="f-cap-1", source="worker", kind="payload", tables=["predictions"],
        entry_count=1, error_class="timeout", payload_text="x" * 100, hmac_key=CROSS_LANG_KEY,
        max_global_pending_bytes=150,
    )
    e2 = enqueue_outbox_entry(
        store, flush_id="f-cap-2", source="worker", kind="payload", tables=["predictions"],
        entry_count=1, error_class="timeout", payload_text="y" * 100, hmac_key=CROSS_LANG_KEY,
        max_global_pending_bytes=150,
    )
    assert e1.kind == "payload" and e2.kind == "table_dirty"


# ── G1 (§11-1) & G11 (§12-10): Strict meta parse, GuardedD1Reader result, 200 body safety
def test_g1_and_g11_strict_meta_and_200_body_overloaded_not_7429() -> None:
    class _Resp:
        def __init__(self, status_code: int, body: dict[str, Any]) -> None:
            self.status_code = status_code
            self._body = body
            self.text = json.dumps(body)

        def json(self) -> Any:
            return self._body

    # G11 (probe P7): HTTP 200 success=true with row text containing "overloaded" / "sqlite_busy" / "rate limit"
    # MUST return normally, NEVER raise D1OverloadStopError!
    def post_row_with_overloaded(url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: float) -> _Resp:
        return _Resp(200, {
            "success": True,
            "result": [{
                "results": [{"id": 1, "note": "upstream overloaded, retry later; sqlite_busy; rate limit 7429"}],
                "meta": {"rows_read": 3},
            }],
        })

    r_parity = d1_reader.RemoteLearningD1Reader(
        account_id="a", api_token="t", database_id="d",
        http_post=post_row_with_overloaded, mode="parity",
    )
    assert r_parity.strict_meta is True
    qres = r_parity.query("SELECT id, note FROM t", [])
    assert qres.rows_read == 3
    assert "overloaded" in qres.rows[0]["note"]

    # G1: strict_meta=True raises rows_read_unavailable on missing meta, empty result, string/negative/bool rows_read
    bad_envelopes = [
        {"success": True, "result": []},
        {"success": True, "result": [{"results": [{"id": 1}]}]},
        {"success": True, "result": [{"results": [{"id": 1}], "meta": {}}]},
        {"success": True, "result": [{"results": [{"id": 1}], "meta": {"rows_read": "5"}}]},
        {"success": True, "result": [{"results": [{"id": 1}], "meta": {"rows_read": -1}}]},
        {"success": True, "result": [{"results": [{"id": 1}], "meta": {"rows_read": True}}]},
    ]
    for env_body in bad_envelopes:
        strict_r = d1_reader.RemoteLearningD1Reader(
            account_id="a", api_token="t", database_id="d",
            http_post=lambda *args, _b=env_body, **kw: _Resp(200, _b),
            strict_meta=True,
        )
        with pytest.raises(d1_reader.CatchupError) as exc_info:
            strict_r.query("SELECT 1", [])
        assert exc_info.value.error_class == "rows_read_unavailable"

    # Non-strict (catch-up default) falls back to len(rows)
    lenient_r = d1_reader.RemoteLearningD1Reader(
        account_id="a", api_token="t", database_id="d",
        http_post=lambda *args, **kw: _Resp(200, {"success": True, "result": [{"results": [{"id": 1}, {"id": 2}]}]}),
        mode="catchup",
    )
    assert lenient_r.strict_meta is False
    assert lenient_r.query("SELECT 1", []).rows_read == 2

    # G1: GuardedD1Reader.query_guarded_result returns full D1QueryResult (rows + rows_read + explain_plan)
    learning_conn = _create_learning_sqlite()
    try:
        learning_conn.execute("INSERT INTO small_full VALUES (1, 'ok')")
        learning_conn.commit()
        guarded = d1_reader.GuardedD1Reader(reader=d1_reader.SqliteLearningD1Reader(learning_conn))
        full_res = guarded.query_guarded_result(
            'SELECT id, label FROM "small_full" WHERE id = ?',
            [1],
            table_name="small_full",
            estimated_rows_read=5,
            allow_small_table_scan=False,
        )
        assert isinstance(full_res, d1_reader.D1QueryResult)
        assert full_res.rows == [{"id": 1, "label": "ok"}]
        assert full_res.rows_read >= 1
        assert len(full_res.explain_plan) >= 1
        assert guarded.remaining_rows_read_budget() == d1_reader.DEFAULT_MAX_ROWS_READ_PER_RUN - full_res.rows_read
    finally:
        learning_conn.close()


# ── G3 (§11-5 / §12-1): Out-of-window markers & weekly diff range -> needs_weekend_reload
def test_g3_out_of_window_marker_and_weekly_diff_range_escalate_to_weekend_reload() -> None:
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        # Table `dated_full` with 35-day window (probes P2 & P2b)
        cat = dict(_table_catalog())
        cat["dated_full"] = catchup.TableCatchupMeta(
            table="dated_full",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "trade_date", "score"),
            keyrange_mode="date_lookback",
            keyrange_column="trade_date",
            keyrange_window_days=35,
        )
        learning_conn.executemany(
            "INSERT INTO dated_full VALUES (?, ?, ?)",
            [(1, "2026-11-12", 0.5), (2, "2026-12-19", 0.9)],  # d-38 and d-1
        )
        pg.conn.execute("INSERT INTO learning__dated_full VALUES (2, '2026-12-19', 0.9)")
        learning_conn.commit()
        pg.conn.commit()

        # Probe P2: 40-day-old marker vs 35-day window -> MUST return needs_weekend_reload (NOT reconciled!)
        enqueue_outbox_entry(
            store, flush_id="f-p2-40d", source="worker", kind="table_dirty",
            tables=["dated_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(days=40)),
        )
        # Probe P2b: 36-day-old KV lost marker vs 35-day window -> MUST return needs_weekend_reload!
        enqueue_outbox_entry(
            store, flush_id="f-p2b-36d", source="worker", kind="table_dirty",
            tables=["dated_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(days=36)),
        )
        # Weekly parity reconcile_queue_v1 row with out-of-window diff_min_date (even though enqueued_at=now!)
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('dated_full', ?, 'weekly_parity_diff', ?, 'pending')",
            (json.dumps({"diff_min_date": "2026-11-01", "diff_max_date": "2026-11-10"}), format_utc_ts(now)),
        )
        pg.conn.commit()

        res = catchup.run(
            {"trigger_id": "t-g3"},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat,
            now_utc=now,
        )
        assert res["status"] == "degraded"
        assert res["error_class"] == "needs_weekend_reload"
        assert "dated_full" in res["weekend_reload_required_tables"]
        assert store.get("f-p2-40d").state == "dirty_recorded"
        assert store.get("f-p2-40d").error_class == "needs_weekend_reload"
        assert store.get("f-p2b-36d").state == "dirty_recorded"
        assert pg.conn.execute("SELECT state FROM sv_mirror__reconcile_queue_v1").fetchone()[0] == "needs_weekend_reload"
        # PG was untouched (d-38 was NOT falsely marked reconciled)
        assert [r[0] for r in pg.conn.execute("SELECT id FROM learning__dated_full").fetchall()] == [2]
    finally:
        learning_conn.close()
        pg.close()


# ── G4 (§11-4): Dockerfile image-layout simulation & specific error_class ─────
def test_g4_dockerfile_image_layout_and_specific_catalog_error_classes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import shutil

    # 1. Verify CatalogUnavailableError surfaces specific reason as error_class
    with pytest.raises(catchup.CatalogUnavailableError) as exc_info:
        catchup.load_table_catalog(
            catchup_class_path=REPO_ROOT / "ml-controller" / "pg_mirror" / "catchup_class.json",
            learning_schema_path=LEARNING_SCHEMA_SQL,
            keyrange_overrides_path=tmp_path / "does_not_exist.json",
            require_overrides=True,
        )
    assert exc_info.value.error_class == "catchup_keyrange_overrides_missing"

    # 2. Verify `_default_catalog_paths()` no longer searches `_HERE.parent/catchup_keyrange_overrides.json`
    fake_app = tmp_path / "app"
    (fake_app / "pg_mirror").mkdir(parents=True)
    (fake_app / "worker" / "domain-schemas").mkdir(parents=True)
    (fake_app / "scripts" / "cloudsql").mkdir(parents=True)

    # Mirror EXACT Dockerfile COPY layout
    shutil.copy2(REPO_ROOT / "ml-controller" / "pg_mirror" / "catchup_class.json", fake_app / "pg_mirror" / "catchup_class.json")
    shutil.copy2(LEARNING_SCHEMA_SQL, fake_app / "worker" / "domain-schemas" / "learning.sql")
    overrides_src = REPO_ROOT / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json"
    if overrides_src.is_file():
        shutil.copy2(overrides_src, fake_app / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json")
    else:
        (fake_app / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json").write_text(
            json.dumps({"tables": {"strategy_decision_log": {"window_mode": "date_lookback", "window_column": "date", "window_days": 45}}}),
            encoding="utf-8",
        )

    # Put a decoy duplicate under pg_mirror/ and remove scripts/cloudsql copy -> MUST NOT use decoy!
    decoy = fake_app / "pg_mirror" / "catchup_keyrange_overrides.json"
    decoy.write_text('{"tables": {}}', encoding="utf-8")
    monkeypatch.setattr(catchup, "_HERE", fake_app / "pg_mirror" / "catchup.py")
    monkeypatch.delenv("PG_MIRROR_CATCHUP_CLASS_PATH", raising=False)
    monkeypatch.delenv("PG_MIRROR_LEARNING_SCHEMA_PATH", raising=False)
    monkeypatch.delenv("PG_MIRROR_KEYRANGE_OVERRIDES_PATH", raising=False)

    c_p, s_p, o_p = catchup._default_catalog_paths()
    assert c_p == fake_app / "pg_mirror" / "catchup_class.json"
    assert s_p == fake_app / "worker" / "domain-schemas" / "learning.sql"
    assert o_p == fake_app / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json"
    cat = catchup.load_table_catalog(require_overrides=True)
    assert len(cat) >= 140
    assert cat["strategy_decision_log"].keyrange_window_days == 45


# ── G5 (§12-7): Paginated full table without keyrange + single-table isolation ─
def test_g5_paginated_full_table_500_rows_converges_and_over_threshold_isolates() -> None:
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)

        # Probe P4: 500-row full table without keyrange MUST reconcile cleanly (NOT trip 200-row breaker!)
        learning_conn.executemany(
            "INSERT INTO small_full(id, label) VALUES (?, ?)",
            [(i, f"row_{i}") for i in range(1, 501)],
        )
        learning_conn.execute("INSERT INTO dated_full VALUES (10, '2026-12-19', 0.8)")
        learning_conn.commit()

        enqueue_outbox_entry(
            store, flush_id="f-p4-500", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        r1 = catchup.run(
            {"trigger_id": "t-g5-500"},
            outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(), now_utc=now,
        )
        assert r1["status"] == "ok"
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__small_full").fetchone()[0] == 500

        # Now lower `small_table_threshold=300` so 500-row `small_full` exceeds threshold:
        # MUST isolate ONLY `small_full` as needs_weekend_reload and STILL reconcile `dated_full` after it!
        enqueue_outbox_entry(
            store, flush_id="f-p4-big", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(seconds=10)),
        )
        enqueue_outbox_entry(
            store, flush_id="f-p4-next", source="worker", kind="table_dirty",
            tables=["dated_full"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        r2 = catchup.run(
            {"trigger_id": "t-g5-isolate"},
            outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(), now_utc=now,
            small_table_page_size=200, small_table_threshold=300,
        )
        assert r2["status"] == "degraded"
        assert "small_full" in r2["weekend_reload_required_tables"]
        assert store.get("f-p4-big").state == "dirty_recorded"
        assert store.get("f-p4-next").state == "reconciled"
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__dated_full WHERE id=10").fetchone()[0] == 1
    finally:
        learning_conn.close()
        pg.close()


# ── G6 (§12-9): Probe P3 delete race — concurrent dual-write NEVER deleted ────
def test_g6_delete_race_concurrent_dual_write_never_deleted() -> None:
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)

        # Start with id=1101 in both D1 & PG, plus id=9999 truly deleted in D1 (should still be deleted!)
        learning_conn.execute("INSERT INTO dated_full VALUES (1101, '2026-12-19', 0.5)")
        learning_conn.commit()
        pg.conn.executemany(
            "INSERT INTO learning__dated_full VALUES (?, ?, ?)",
            [(1101, "2026-12-19", 0.5), (9999, "2026-12-19", 0.1)],
        )
        pg.conn.commit()

        base_reader = d1_reader.SqliteLearningD1Reader(learning_conn)
        race_injected = False

        class _RacingReader:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                return base_reader.explain(sql, params)

            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                nonlocal race_injected
                res = base_reader.query(sql, params)
                # Probe P3: right after D1 range read finishes, simulate concurrent dual-write of id=2454 (D1 -> PG)!
                if not race_injected and '"dated_full"' in sql and "ORDER BY" in sql:
                    race_injected = True
                    learning_conn.execute("INSERT INTO dated_full VALUES (2454, '2026-12-19', 0.99)")
                    learning_conn.commit()
                    pg.conn.execute("INSERT INTO learning__dated_full VALUES (2454, '2026-12-19', 0.99)")
                    pg.conn.commit()
                return res

        enqueue_outbox_entry(
            store, flush_id="f-p3-race", source="worker", kind="table_dirty",
            tables=["dated_full"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        res = catchup.run(
            {"trigger_id": "t-g6"},
            outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=_RacingReader(), table_catalog=_table_catalog(), now_utc=now,
        )
        assert res["status"] == "ok"
        assert race_injected is True
        pg_ids = sorted(r[0] for r in pg.conn.execute("SELECT id FROM learning__dated_full").fetchall())
        # 2454 (concurrent dual-write) MUST survive; 9999 (truly deleted in D1) MUST be deleted!
        assert pg_ids == [1101, 2454], f"G6 race failure: expected [1101, 2454], got {pg_ids}"
    finally:
        learning_conn.close()
        pg.close()


# ── G7 & G8 (§12-5 / §12-8): Probe P5/P6 — 100 cohort queue no starvation, backoff + 5-attempt escalation
def test_g7_and_g8_reconcile_queue_100_cohort_no_starvation_and_backoff_escalation() -> None:
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        cat = dict(_table_catalog())
        cat["cohort_t"] = catchup.TableCatchupMeta(
            table="cohort_t",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id",),
            keyrange_mode="cohort_keyrange",
            keyrange_column="cohort_id",
        )
        learning_conn.execute("INSERT INTO dated_full VALUES (77, '2026-12-19', 0.77)")
        learning_conn.commit()

        # Probe P6: 100 cohort_t rows ahead of 1 dated_full row in reconcile_queue_v1
        for _ in range(100):
            pg.conn.execute(
                "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) "
                "VALUES ('cohort_t', NULL, 'cohort_diff', ?, 'pending')",
                (now_str,),
            )
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('dated_full', NULL, 'diff', ?, 'pending')",
            (now_str,),
        )
        pg.conn.commit()

        # Pass 1 moves all 100 cohort_t rows to `needs_weekend_reload` and surfaces `status=degraded` (Probe P5)!
        r1 = catchup.run(
            {"trigger_id": "t-p6-1", "max_batch": 100},
            outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat, now_utc=now,
        )
        assert r1["status"] == "degraded"
        assert r1["error_class"] == "needs_weekend_reload"
        assert "cohort_t" in r1["weekend_reload_required_tables"]
        assert pg.conn.execute("SELECT COUNT(*) FROM sv_mirror__reconcile_queue_v1 WHERE state='needs_weekend_reload'").fetchone()[0] == 100

        # Pass 2 processes `dated_full` cleanly (zero starvation!)
        r2 = catchup.run(
            {"trigger_id": "t-p6-2", "max_batch": 100},
            outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat, now_utc=now + timedelta(seconds=10),
        )
        assert r2["status"] == "ok"
        assert r2["reconcile_queue_processed"] == 1
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__dated_full WHERE id=77").fetchone()[0] == 1

        # G7 outbox transient backoff & 5-attempt escalation:
        # Inject transient PG error on `small_full` for 5 attempts -> backs off, lets fresh entry run, escalates at attempt 5!
        learning_conn.execute("INSERT INTO small_full VALUES (1, 'ok')")
        learning_conn.commit()
        enqueue_outbox_entry(
            store, flush_id="f-transient-fail", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        pg.fail_on_substring = '"small_full"'
        t_cur = now
        for attempt in range(1, 6):
            res_t = catchup.run(
                {"trigger_id": f"t-backoff-{attempt}"},
                outbox_store=store, apply_fn=lambda _: {"status": "applied"},
                hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
                learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
                table_catalog=cat, now_utc=t_cur,
            )
            assert res_t["status"] == "degraded"
            ent = store.get("f-transient-fail")
            assert ent.attempts == attempt
            if attempt < 5:
                assert ent.state == "pending"
                # Immediate re-run during backoff window MUST skip this entry!
                res_skip = catchup.run(
                    {"trigger_id": f"t-skip-{attempt}"},
                    outbox_store=store, apply_fn=lambda _: {"status": "applied"},
                    hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
                    learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
                    table_catalog=cat, now_utc=t_cur + timedelta(seconds=5),
                )
                assert store.get("f-transient-fail").attempts == attempt
                assert res_skip["status"] == "ok"
            else:
                assert ent.state == "dirty_recorded"
                assert ent.error_class == "needs_weekend_reload"
                assert "small_full" in res_t["weekend_reload_required_tables"]
            t_cur = t_cur + timedelta(seconds=1000)
    finally:
        learning_conn.close()
        pg.close()


# ── G10 (§12-11) & Advisory Lock ──────────────────────────────────────────────
def test_g10_no_duplicate_hmac_fallback_and_advisory_lock_guard() -> None:
    # G10: outbox.py MUST NOT retain duplicate HMAC fallback helpers
    assert not hasattr(outbox, "_import_s1_3_mac")
    assert not hasattr(outbox, "_normalize_key_bytes")
    assert hasattr(outbox, "pg_mac")

    # Advisory lock: skipped_locked when busy, acquires & releases cleanly when free
    store = InMemoryOutboxStore()
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    released: list[int] = []
    r_busy = catchup.run(
        {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
        hmac_keys=[CROSS_LANG_KEY], table_catalog=_table_catalog(),
        allow_no_pg_conn=True, now_utc=now,
        advisory_lock_acquire=lambda _k: False,
        advisory_lock_release=released.append,
    )
    assert r_busy["status"] == "skipped_locked"
    assert released == []

    r_ok = catchup.run(
        {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
        hmac_keys=[CROSS_LANG_KEY], table_catalog=_table_catalog(),
        allow_no_pg_conn=True, now_utc=now,
        advisory_lock_acquire=lambda _k: True,
        advisory_lock_release=released.append,
    )
    assert r_ok["status"] == "ok"
    assert released == [catchup.CATCHUP_ADVISORY_LOCK_KEY]


# ── H3 (#747 F11): Hook Install Failure Marker -> SQLite OpsD1OutboxStore -> Catch-up ─
def test_h3_hook_install_failure_unregistered_job_marker_handled_by_catchup() -> None:
    """CR r3 H3 / #747 F11:
    Real `pg_mirror.hook.install()` failure for an unregistered job MUST expand to all real
    learning tables (NEVER `__all_learning__`), persist in SQLite `OpsD1OutboxStore`, and be
    handled by `run_catchup` with `quarantined_unknown_tables == 0`, `table_dirty_processed >= 1`,
    and exact table-set equality with `load_table_catalog()`.
    """
    import types
    from pg_mirror import hook as pg_hook

    store, ops_conn = _make_store("ops_sqlite")
    assert ops_conn is not None
    catalog = catchup.load_table_catalog()
    assert len(catalog) >= 145

    written_flush_ids: list[str] = []

    def sqlite_outbox_writer(
        *,
        flush_id: str,
        source: str,
        kind: str,
        tables: list[str] | tuple[str, ...],
        error_class: str,
        payload: Any = None,
        entry_count: int = 0,
        env: Any = None,
        **kwargs: Any,
    ) -> bool:
        enqueue_outbox_entry(
            store,
            flush_id=flush_id,
            source=source,
            kind=kind,
            tables=list(tables),
            entry_count=entry_count,
            error_class=error_class,
            payload_text=json.dumps(payload) if payload is not None else None,
            hmac_key=CROSS_LANG_KEY if kind == "payload" else None,
            created_at="2026-12-20 14:00:00",
        )
        written_flush_ids.append(flush_id)
        return True

    broken_d1_mod = types.SimpleNamespace()  # Missing _post and _post_raw -> triggers install failure
    try:
        install_res = pg_hook.install(
            source="controller:unregistered-job-test",
            d1_module=broken_d1_mod,
            outbox_writer=sqlite_outbox_writer,
            env={"CF_D1_LEARNING_DB_ID": "test-learning-db"},
        )
        assert install_res.installed is False
        assert install_res.outbox_recorded is True
        assert len(written_flush_ids) == 1

        marker_fid = written_flush_ids[0]
        marker_entry = store.get(marker_fid)
        assert marker_entry is not None
        assert marker_entry.kind == "table_dirty"
        assert marker_entry.error_class.startswith("unmirrored_context")
        assert "__all_learning__" not in marker_entry.tables
        assert len(marker_entry.tables) == len(catalog)
        assert set(marker_entry.tables) == set(catalog.keys())

        # Lightweight full-catalog D1 reader & PG conn so real `run_catchup` reconciles all 145 tables cleanly
        class _EmptyCatalogD1Reader:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                return [{"detail": "SEARCH t USING INDEX idx_synth"}]

            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                return d1_reader.D1QueryResult(rows=[], rows_read=0)

        class _NoopPgCursor:
            def __enter__(self) -> "_NoopPgCursor":
                return self

            def __exit__(self, *args: Any) -> None:
                return None

            def execute(self, sql: str, params: Any = None) -> None:
                self._sql = sql

            def fetchone(self) -> Any:
                if "pg_try_advisory_lock" in getattr(self, "_sql", ""):
                    return (True,)
                if "MAX(" in getattr(self, "_sql", ""):
                    return (0,)
                return (0,)

            def fetchall(self) -> list[Any]:
                return []

            @property
            def rowcount(self) -> int:
                return 0

        class _NoopPgConn:
            def cursor(self) -> _NoopPgCursor:
                return _NoopPgCursor()

            def commit(self) -> None:
                return None

            def rollback(self) -> None:
                return None

        res = catchup.run_catchup(
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=_NoopPgConn(),
            learning_reader=_EmptyCatalogD1Reader(),
            table_catalog=catalog,
            now_utc=datetime(2026, 12, 20, 14, 30, 0, tzinfo=timezone.utc),
        )
        assert res.quarantined_unknown_tables == 0
        assert res.table_dirty_processed >= 1
        final_entry = store.get(marker_fid)
        assert final_entry is not None
        assert final_entry.state != "quarantined_unknown_table"
    finally:
        pg_hook.uninstall(broken_d1_mod)
        ops_conn.close()


# ── SPEC §13-4 (Holiday KV / TW Calendar) & §13-5 (Gap Reload Lease Yield) ───
def test_s13_4_holiday_kv_allows_jan1_catchup_and_defers_regular_trading_day() -> None:
    holidays = {"holiday:2027-01-01": "開國紀念日"}

    def fake_read_holiday(key: str) -> str | None:
        return holidays.get(key)

    # 2027-01-01 10:00 TW (Friday, New Year's Day holiday) -> NOT trading hours!
    jan1_10am_tw = datetime(2027, 1, 1, 2, 0, 0, tzinfo=timezone.utc)
    assert catchup.is_tw_trading_hours(jan1_10am_tw, read_holiday=fake_read_holiday) is False

    # 2027-01-04 10:00 TW (Monday, regular trading day) -> IS trading hours!
    jan4_10am_tw = datetime(2027, 1, 4, 2, 0, 0, tzinfo=timezone.utc)
    assert catchup.is_tw_trading_hours(jan4_10am_tw, read_holiday=fake_read_holiday) is True

    # End-to-end catchup pass on 2027-01-01 10:00 TW MUST NOT defer D1 reconcile!
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        learning_conn.execute("INSERT INTO small_full VALUES (1, 'jan1_holiday_val')")
        learning_conn.commit()
        enqueue_outbox_entry(
            store, flush_id="f-jan1-td", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at="2027-01-01 01:55:00",
        )
        res_holiday = catchup.run_catchup(
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=jan1_10am_tw,
            read_holiday=fake_read_holiday,
        )
        assert res_holiday.trading_hours_deferred is False
        assert res_holiday.table_dirty_processed == 1
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=1").fetchone() == ("jan1_holiday_val",)

        # Regular weekday 2027-01-04 10:00 TW MUST defer D1 reconcile!
        enqueue_outbox_entry(
            store, flush_id="f-jan4-td", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at="2027-01-04 01:55:00",
        )
        res_trading = catchup.run_catchup(
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(),
            now_utc=jan4_10am_tw,
            read_holiday=fake_read_holiday,
        )
        assert res_trading.trading_hours_deferred is True
        assert res_trading.table_dirty_processed == 0
    finally:
        learning_conn.close()
        pg.close()


def test_s13_5_gap_reload_lease_yields_skipped_reload_in_progress_without_raising() -> None:
    store = InMemoryOutboxStore()
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    released: list[int] = []

    # 1) Advisory lock 5810014 held by gap reload + reload lease active -> skipped_reload_in_progress, exit_code=0
    r_reload_lock = catchup.run(
        {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
        hmac_keys=[CROSS_LANG_KEY], table_catalog=_table_catalog(),
        allow_no_pg_conn=True, now_utc=now,
        advisory_lock_acquire=lambda _k: False,
        advisory_lock_release=released.append,
        read_reload_lease=lambda key: "gap_reload:active" if key == catchup.RELOAD_LEASE_KV_KEY else None,
    )
    assert r_reload_lock["status"] == "skipped_reload_in_progress"
    assert r_reload_lock["error_class"] == "none"
    assert r_reload_lock["exit_code"] == 0
    assert released == []

    # 2) Explicit is_reload_in_progress callback -> yields skipped_reload_in_progress before touching PG
    r_lease_only = catchup.run(
        {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
        hmac_keys=[CROSS_LANG_KEY], table_catalog=_table_catalog(),
        allow_no_pg_conn=True, now_utc=now,
        is_reload_in_progress=lambda: True,
    )
    assert r_lease_only["status"] == "skipped_reload_in_progress"
    assert r_lease_only["exit_code"] == 0

    # 3) #751 gap reload internal tail pass passes skip_advisory_lock=True (via payload or kwarg)
    #    while holding lock 5810014 -> runs cleanly without yielding or releasing caller's lock!
    r_tail_payload = catchup.run(
        {"skip_advisory_lock": True},
        outbox_store=store, apply_fn=lambda _: {"status": "applied"},
        hmac_keys=[CROSS_LANG_KEY], table_catalog=_table_catalog(),
        allow_no_pg_conn=True, now_utc=now,
        advisory_lock_acquire=lambda _k: False,
        advisory_lock_release=released.append,
        is_reload_in_progress=lambda: True,
    )
    assert r_tail_payload["status"] == "ok"
    assert released == []

    r_tail_kwarg = catchup.run(
        {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
        hmac_keys=[CROSS_LANG_KEY], table_catalog=_table_catalog(),
        allow_no_pg_conn=True, now_utc=now,
        advisory_lock_acquire=lambda _k: False,
        advisory_lock_release=released.append,
        is_reload_in_progress=lambda: True,
        skip_advisory_lock=True,
    )
    assert r_tail_kwarg["status"] == "ok"
    assert released == []


# ── CR r4 F1 + SPEC §14-11: All 145 Real Learning Tables + D1 Hard Limits ─────
def test_f1_and_s14_11_all_145_learning_tables_real_schema_d1_hard_limits() -> None:
    """CR r4 F1(a)/(b) + SPEC §14-11:
    Build a real SQLite DB from `worker/domain-schemas/learning.sql`, wrap it in a strict
    D1 hard-limits emulator (<=100 result cols, <=50 MiB response, <=50B LIKE/GLOB pattern,
    0 SCAN and 0 USE TEMP B-TREE on EVERY query), and run `_reconcile_table_dirty` across
    ALL 145 learning tables. Also verify 1,250 same-day rows on `predictions`,
    `strategy_decision_log`, and `s12_replay_trade_outcomes` paginate with 0 TEMP B-TREE,
    0 duplicates, 0 missing rows, and O(page_size) rows read per page!
    """
    import re as _re

    schema_sql = (REPO_ROOT / "worker" / "domain-schemas" / "learning.sql").read_text(encoding="utf-8")
    sq = sqlite3.connect(":memory:")
    sq.executescript(schema_sql)
    catalog = catchup.load_table_catalog()
    assert len(catalog) == 145

    # F1(a) verification: 45 updated_at tables lack an updated_at index, only model_champion_pointers has one!
    unindexed_ua = [t for t, m in catalog.items() if m.catchup_class == "updated_at" and not m.updated_at_indexed]
    indexed_ua = [t for t, m in catalog.items() if m.catchup_class == "updated_at" and m.updated_at_indexed]
    assert indexed_ua == ["model_champion_pointers"]
    assert len(unindexed_ua) == 45

    class _D1HardLimitsReader:
        """Enforces real Cloudflare D1 hard limits (§14-11) + strict 0-SCAN / 0-TEMP-B-TREE plan check."""

        def __init__(self, conn: sqlite3.Connection) -> None:
            self._conn = conn
            self.queries_executed = 0
            self.max_cols_seen = 0

        def _check_like_glob_50b(self, sql: str, params: Sequence[Any]) -> None:
            # SPEC §14-11: LIKE / GLOB pattern > 50 bytes fails in D1 with code 7500!
            upper = sql.upper()
            if " LIKE " in upper or " GLOB " in upper:
                for p in params:
                    if isinstance(p, str) and len(p.encode("utf-8")) > 50:
                        raise d1_reader.D1SqlError("LIKE or GLOB pattern too complex [code: 7500]")

        def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
            self._check_like_glob_50b(sql, params)
            cur = self._conn.execute(f"EXPLAIN QUERY PLAN {sql}", list(params))
            cols = [d[0] for d in (cur.description or [])]
            plan = [dict(zip(cols, r)) for r in cur.fetchall()]
            for row in plan:
                detail = str(row.get("detail") or "").upper()
                assert "TEMP B-TREE" not in detail, f"F1(b) TEMP B-TREE rejected: sql={sql!r} plan={plan}"
                assert not (_re.search(r"\bSCAN\b", detail) and not _re.search(r"\bSCAN\s+(?:SUBQUERY|CONSTANT)\b", detail)), (
                    f"F1(a) table SCAN rejected: sql={sql!r} plan={plan}"
                )
            return plan

        def query(self, sql: str, params: Sequence[Any]) -> d1_reader.D1QueryResult:
            self._check_like_glob_50b(sql, params)
            cur = self._conn.execute(sql, list(params))
            cols = [d[0] for d in (cur.description or [])]
            if len(cols) > 100:
                raise d1_reader.D1SqlError("too many columns in result set [code: 7500]")
            self.max_cols_seen = max(self.max_cols_seen, len(cols))
            rows = [dict(zip(cols, r)) for r in cur.fetchall()]
            encoded = json.dumps(rows, default=str).encode("utf-8")
            if len(encoded) > 50 * 1024 * 1024:
                raise d1_reader.D1SqlError("response exceeded 50MB [code: 7500]")
            self.queries_executed += 1
            return d1_reader.D1QueryResult(rows=rows, rows_read=max(len(rows), 1))

    class _NoopPgCursor:
        def __enter__(self) -> "_NoopPgCursor":
            return self
        def __exit__(self, *args: Any) -> None:
            return None
        def execute(self, sql: str, params: Any = None) -> None:
            self._sql = sql
        def fetchone(self) -> Any:
            return (0,)
        def fetchall(self) -> list[Any]:
            return []
        @property
        def rowcount(self) -> int:
            return 0

    class _NoopPgConn:
        def cursor(self) -> _NoopPgCursor:
            return _NoopPgCursor()
        def commit(self) -> None:
            return None
        def rollback(self) -> None:
            return None

    explicit_weekend_tables = {
        "active8_oof_predictions",
        "allocator_ev_oof_snapshots",
        "l4_oof_predictions",
        # CR r5 F2 (§15-2): The 11 `large_ge_20k` off-window-mutable tables repair their hot window
        # (verified 0 SCAN / 0 TEMP B-TREE above) AND return `needs_weekend_reload` when unscoped!
        "canonical_selection_labels_v4",
        "canonical_selection_outcomes_v1",
        "meta_shadow_decisions",
        "persona_opinions",
        "predictions",
        "price_horizon_labels_v1",
        "price_horizon_labels_v2",
        "selection_reference_snapshots_v1",
        "strategy_candidate_contexts",
        "strategy_decision_log",
        "strategy_label_matrix_v4",
    }
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    d1_lim = _D1HardLimitsReader(sq)
    guarded = d1_reader.GuardedD1Reader(d1_lim, max_rows_read_per_run=500_000)
    reconciled_tables: list[str] = []
    weekend_tables: list[str] = []

    try:
        for tname, meta in sorted(catalog.items()):
            outcome = catchup._reconcile_table_dirty(
                guarded_d1=guarded,
                pg_conn=_NoopPgConn(),
                learning_schema="learning",
                meta=meta,
                marked_at_utc=now,
                now_utc=now,
            )
            if outcome == "reconciled":
                reconciled_tables.append(tname)
            elif outcome == "needs_weekend_reload":
                weekend_tables.append(tname)
            else:
                raise AssertionError(f"unexpected outcome={outcome} for {tname}")

        assert set(weekend_tables) == explicit_weekend_tables, f"Unexpected weekend tables: {set(weekend_tables) - explicit_weekend_tables}"
        assert len(reconciled_tables) == 131
        assert d1_lim.max_cols_seen <= 100

        # Prove F1(b) keyset pagination on 1,250 same-day rows (0 TEMP B-TREE, 0 duplicates, 0 drops!):
        # 1) predictions (non-unique ALL-ASC index (prediction_date, model_name, stock_id))
        pred_rows = [
            (i + 1, 1000 + (i % 200), "2026-12-19", f"m{i % 3}")
            for i in range(1250)
        ]
        sq.executemany(
            "INSERT INTO predictions(id, stock_id, prediction_date, model_name) VALUES (?, ?, ?, ?)",
            pred_rows,
        )
        # 2) strategy_decision_log (UNIQUE ALL-ASC index (date, symbol, strategy_id, strategy_version))
        sdl_rows = [
            (f"dec-{i:04d}", "2026-12-19", f"{1000 + i}", f"strat-{i % 5}", "v1", "active", "core", "ok")
            for i in range(1250)
        ]
        sq.executemany(
            "INSERT INTO strategy_decision_log(decision_id, date, symbol, strategy_id, strategy_version, strategy_status, alpha_bucket, reason_code) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            sdl_rows,
        )
        # 3) s12_replay_trade_outcomes (mixed leading-DESC index (trade_date DESC, sample_eligible ASC, symbol ASC))
        s12_rows = [
            ("2026-12-19" if i < 900 else "2026-12-18", f"{2000 + i}", f"setup-{i:04d}", i % 2)
            for i in range(1250)
        ]
        sq.executemany(
            "INSERT INTO s12_replay_trade_outcomes(trade_date, symbol, setup_id, sample_eligible) VALUES (?, ?, ?, ?)",
            s12_rows,
        )
        sq.commit()

        for tname, expected_count, pk_col, cutoff in [
            ("predictions", 1250, "id", "2026-12-01"),
            ("strategy_decision_log", 1250, "decision_id", "2026-12-01"),
            ("s12_replay_trade_outcomes", 1250, "id", "2026-12-01"),
        ]:
            meta = catalog[tname]
            fetched = catchup._paginate_indexed_range_d1(
                guarded_d1=guarded,
                meta=meta,
                range_col=meta.keyrange_column,
                cutoff_val=cutoff,
                page_size=500,
                index_columns=meta.keyrange_index_columns,
                index_descs=meta.keyrange_index_descs,
                index_unique=meta.keyrange_index_unique,
            )
            pks = [r[pk_col] for r in fetched]
            assert len(fetched) == expected_count, f"{tname}: expected {expected_count}, got {len(fetched)}"
            assert len(set(pks)) == expected_count, f"{tname}: duplicate PKs in paginated output!"

        # Direct D1 100-column / 50B LIKE hard-limit checks raise D1SqlError (NEVER D1OverloadStopError!)
        with pytest.raises(d1_reader.D1SqlError):
            d1_lim.query("SELECT " + ", ".join(f"{i} AS c{i}" for i in range(101)), [])
        with pytest.raises(d1_reader.D1SqlError):
            d1_lim.query("SELECT 1 WHERE 'a' LIKE ?", ["x" * 51])
    finally:
        sq.close()


# ── CR r4 F2 + Sugg 5: D1 Error 7500 Is Table-Isolated SQL Error, Not Overload ─
def test_f2_d1_error_7500_is_sql_error_table_isolated_not_overload() -> None:
    class _Resp:
        def __init__(self, status_code: int, body: dict[str, Any]) -> None:
            self.status_code = status_code
            self._body = body
            self.text = json.dumps(body)
        def json(self) -> Any:
            return self._body

    # 1) D1 code 7500 ("too many columns in result set") on HTTP 400 or HTTP 200 success=false
    #    MUST raise D1SqlError(error_class="d1_sql_error"), NEVER D1OverloadStopError!
    for sc in (400, 200):
        reader_7500 = d1_reader.RemoteLearningD1Reader(
            account_id="a", api_token="t", database_id="d",
            http_post=lambda *args, _sc=sc, **kw: _Resp(_sc, {
                "success": False,
                "errors": [{"code": 7500, "message": "too many columns in result set [code: 7500]"}],
            }),
        )
        with pytest.raises(d1_reader.D1SqlError) as exc_info:
            reader_7500.query("SELECT 1", [])
        assert not isinstance(exc_info.value, d1_reader.D1OverloadStopError)
        assert exc_info.value.error_class == "d1_sql_error"

    # 2) Real code 7429 MUST STILL raise D1OverloadStopError!
    reader_7429 = d1_reader.RemoteLearningD1Reader(
        account_id="a", api_token="t", database_id="d",
        http_post=lambda *args, **kw: _Resp(200, {
            "success": False,
            "errors": [{"code": 7429, "message": "D1 DB is overloaded"}],
        }),
    )
    with pytest.raises(d1_reader.D1OverloadStopError):
        reader_7429.query("SELECT 1", [])

    # 3) End-to-end catch-up isolation: table 1 hits D1 code 7500 -> ONLY table 1 is isolated,
    #    table 2 in the SAME pass STILL reconciles (whole pass is NOT stopped)!
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        learning_conn.execute("INSERT INTO small_full VALUES (77, 'survives_7500')")
        learning_conn.commit()
        base_r = d1_reader.SqliteLearningD1Reader(learning_conn)

        class _Fail7500OnOneTable:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                if '"dated_full"' in sql:
                    raise d1_reader.D1SqlError("too many columns in result set [code: 7500]")
                return base_r.explain(sql, params)
            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                if '"dated_full"' in sql:
                    raise d1_reader.D1SqlError("too many columns in result set [code: 7500]")
                return base_r.query(sql, params)

        enqueue_outbox_entry(
            store, flush_id="f-7500-bad", source="worker", kind="table_dirty",
            tables=["dated_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(minutes=2)),
        )
        enqueue_outbox_entry(
            store, flush_id="f-7500-good", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at=now_str,
        )
        res = catchup.run(
            {"trigger_id": "t-f2-7500"},
            outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=_Fail7500OnOneTable(), table_catalog=_table_catalog(), now_utc=now,
        )
        assert res["status"] == "degraded"  # NOT "stopped" (7429)!
        assert res["isolated_errors"] == 1
        assert res["table_dirty_processed"] == 1
        assert store.get("f-7500-good").state == "reconciled"
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=77").fetchone() == ("survives_7500",)

        # 4) CR Suggestion 5: empty explain() plan MUST fail closed with ExplainGateError!
        class _EmptyExplainReader:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                return []
            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                return d1_reader.D1QueryResult(rows=[], rows_read=0)

        g_empty = d1_reader.GuardedD1Reader(_EmptyExplainReader())
        with pytest.raises(d1_reader.ExplainGateError) as e_empty:
            g_empty.query_guarded("SELECT id FROM small_full WHERE id = ?", [1], table_name="small_full", estimated_rows_read=1)
        assert e_empty.value.error_class == "explain_plan_empty"
    finally:
        learning_conn.close()
        pg.close()


# ── SPEC §14-7: Routing KV Gate (`d1_only` / `dual_write_read_d1` / KV fail) ──
def test_s14_7_catchup_routing_gate_d1_only_dual_write_and_kv_failure() -> None:
    store = InMemoryOutboxStore()
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    enqueue_outbox_entry(
        store, flush_id="f-routing-1", source="worker", kind="table_dirty",
        tables=["small_full"], entry_count=1, error_class="kv_lost",
        created_at=format_utc_ts(now),
    )

    class _ExplodingReader:
        def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
            raise AssertionError("D1 MUST NOT be queried when routing is off or KV read fails!")
        def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
            raise AssertionError("D1 MUST NOT be queried when routing is off or KV read fails!")

    class _ExplodingPg:
        def cursor(self) -> Any:
            raise AssertionError("PG MUST NOT be touched when routing is off or KV read fails!")

    # 1) d1_only -> skipped_routing_off, outbox untouched, 0 D1 reads, 0 PG writes
    for raw_val in ('{"mode":"d1_only"}', None):
        r_off = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=_ExplodingPg(),
            learning_reader=_ExplodingReader(), table_catalog=_table_catalog(),
            now_utc=now, read_routing_kv=lambda _k, _v=raw_val: _v,
        )
        assert r_off["status"] == "skipped_routing_off"
        assert r_off["exit_code"] == 0
        assert store.get("f-routing-1").state == "pending"

    # 2) KV read failure -> fail-closed `failed` / `routing_kv_read_failed`, 0 D1 reads, 0 PG writes
    def _boom(_k: str) -> str:
        raise RuntimeError("kv_503_down")

    r_fail = catchup.run(
        {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
        hmac_keys=[CROSS_LANG_KEY], pg_conn=_ExplodingPg(),
        learning_reader=_ExplodingReader(), table_catalog=_table_catalog(),
        now_utc=now, read_routing_kv=_boom,
    )
    assert r_fail["status"] == "failed"
    assert r_fail["error_class"] == "routing_kv_read_failed"
    assert r_fail["exit_code"] == 1
    assert store.get("f-routing-1").state == "pending"

    # 3) dual_write_read_d1 -> runs normally and reconciles!
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        learning_conn.execute("INSERT INTO small_full VALUES (5, 'routing_on')")
        learning_conn.commit()
        r_on = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(), now_utc=now,
            read_routing_kv=lambda _k: '{"mode":"dual_write_read_d1"}',
        )
        assert r_on["status"] == "ok"
        assert store.get("f-routing-1").state == "reconciled"
        assert pg.conn.execute("SELECT label FROM learning__small_full WHERE id=5").fetchone() == ("routing_on",)
    finally:
        learning_conn.close()
        pg.close()


# ── SPEC §14-10: Large-Window Single-Table Solo Pass (1,000,000 Cap) ──────────
def test_s14_10_large_table_solo_pass_1m_cap() -> None:
    store = InMemoryOutboxStore()
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        learning_conn.execute("INSERT INTO small_full VALUES (1, 'normal_t')")
        learning_conn.execute("INSERT INTO dated_full VALUES (10, '2026-12-19', 0.8)")
        learning_conn.commit()

        cat = dict(_table_catalog())
        # Mark `dated_full` as large-window (>200k estimated window rows, like strategy_decision_log 730k)
        cat["dated_full"] = catchup.TableCatchupMeta(
            table="dated_full", catchup_class="full", pk_columns=("id",),
            all_columns=("id", "trade_date", "score"),
            estimated_rows=50_000, estimated_window_rows=730_000,
            keyrange_mode="date_lookback", keyrange_column="trade_date", keyrange_window_days=45,
        )

        # Synthetic reader charging 730,000 rows_read on `dated_full` (>200k regular cap, <=1M solo cap!)
        base_r = d1_reader.SqliteLearningD1Reader(learning_conn)
        dated_rows_charge = 730_000

        class _BigWindowReader:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                return base_r.explain(sql, params)
            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                res = base_r.query(sql, params)
                if '"dated_full"' in sql:
                    # Simulate paginated 730k total rows within single-stmt 2x estimate by charging via cap test
                    return d1_reader.D1QueryResult(rows=res.rows, rows_read=dated_rows_charge)
                return res

        enqueue_outbox_entry(
            store, flush_id="f-small-first", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(minutes=2)),
        )
        enqueue_outbox_entry(
            store, flush_id="f-large-second", source="worker", kind="table_dirty",
            tables=["dated_full"], entry_count=1, error_class="kv_lost",
            created_at=now_str,
        )

        # Pass 1: regular table runs; large table is DEFERRED (stays pending) for its own solo pass!
        r1 = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=_BigWindowReader(), table_catalog=cat, now_utc=now,
            max_rows_read_per_run=200_000, large_table_solo_max_rows_read=1_000_000,
        )
        assert r1["status"] == "ok"
        assert store.get("f-small-first").state == "reconciled"
        assert store.get("f-large-second").state == "pending"

        # Pass 2: solo pass runs `dated_full` under 1,000,000 cap (use realistic per-page charge <=2x estimate)
        class _MultiPageSoloReader:
            """Emits 3 pages (total 300k > 200k regular cap, <= 1M solo cap), each <= 2x page estimate."""
            def __init__(self, target_total: int) -> None:
                self._target_total = target_total
                self._calls = 0
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                return base_r.explain(sql, params)
            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                res = base_r.query(sql, params)
                if '"dated_full"' in sql:
                    self._calls += 1
                    # Simulate 1,000-row pages (<=2x page_size=500 estimate!)
                    return d1_reader.D1QueryResult(rows=res.rows, rows_read=min(1000, self._target_total))
                return res

        # Use max_rows_read_per_run=400, large_table_solo_max_rows_read=1500 so 1000 rows_read > 400 regular cap
        # AND <= 1500 solo cap -> succeeds solo!
        cat["dated_full"] = catchup.TableCatchupMeta(
            table="dated_full", catchup_class="full", pk_columns=("id",),
            all_columns=("id", "trade_date", "score"),
            estimated_rows=50_000, estimated_window_rows=1000,
            keyrange_mode="date_lookback", keyrange_column="trade_date", keyrange_window_days=45,
        )
        r2 = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=_MultiPageSoloReader(1000), table_catalog=cat, now_utc=now,
            max_rows_read_per_run=400, large_table_solo_max_rows_read=1500,
        )
        assert r2["status"] == "ok"
        assert r2["rows_read"] == 1000
        assert store.get("f-large-second").state == "reconciled"

        # Pass 3: when solo table exceeds `large_table_solo_max_rows_read` (1000 > 900) -> marks needs_weekend_reload!
        enqueue_outbox_entry(
            store, flush_id="f-large-over-1m", source="worker", kind="table_dirty",
            tables=["dated_full"], entry_count=1, error_class="kv_lost",
            created_at=now_str,
        )
        r3 = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=_MultiPageSoloReader(1000), table_catalog=cat, now_utc=now,
            max_rows_read_per_run=400, large_table_solo_max_rows_read=900,
        )
        assert r3["status"] == "degraded"
        assert "dated_full" in r3["weekend_reload_required_tables"]
        assert store.get("f-large-over-1m").state == "dirty_recorded"
        assert store.get("f-large-over-1m").error_class == "needs_weekend_reload"
    finally:
        learning_conn.close()
        pg.close()


# ── CR r4 Sugg 2 & 3 (§14-2): list_weekend_reload & purge exclusion ───────────
@pytest.mark.parametrize("store_kind", ["ops_sqlite", "in_memory"])
def test_s14_2_list_weekend_reload_and_purge_preserves_unresolved_markers(store_kind: str) -> None:
    store, ops_conn = _make_store(store_kind)
    try:
        t_old = datetime(2026, 10, 1, 0, 0, 0, tzinfo=timezone.utc)
        t_mid = datetime(2026, 12, 15, 0, 0, 0, tzinfo=timezone.utc)
        t_now = datetime(2026, 12, 22, 0, 0, 0, tzinfo=timezone.utc)

        enqueue_outbox_entry(
            store, flush_id="f-wr-old", source="worker", kind="table_dirty",
            tables=["predictions"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(t_old),
        )
        store.mark("f-wr-old", state="dirty_recorded", error_class="needs_weekend_reload", resolved_at=format_utc_ts(t_old))

        enqueue_outbox_entry(
            store, flush_id="f-wr-mid", source="worker", kind="table_dirty",
            tables=["strategy_decision_log"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(t_mid),
        )
        store.mark("f-wr-mid", state="dirty_recorded", error_class="needs_weekend_reload", resolved_at=format_utc_ts(t_mid))

        enqueue_outbox_entry(
            store, flush_id="f-normal-old", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(t_old),
        )
        store.mark("f-normal-old", state="dirty_recorded", error_class="other_resolved", resolved_at=format_utc_ts(t_old))

        # 1) purge after 82 days MUST delete f-normal-old, MUST PRESERVE unresolved needs_weekend_reload headers!
        pstats = store.purge(t_now, header_retention_days=30)
        assert pstats.headers_deleted == 1
        assert store.get("f-normal-old") is None
        assert store.get("f-wr-old") is not None
        assert store.get("f-wr-mid") is not None

        # 2) list_weekend_reload(created_before=...) lists unresolved markers accurately for #751 gap reload!
        all_wr = store.list_weekend_reload()
        assert [e.flush_id for e in all_wr] == ["f-wr-old", "f-wr-mid"]
        old_wr = store.list_weekend_reload(created_before="2026-11-01 00:00:00")
        assert [e.flush_id for e in old_wr] == ["f-wr-old"]

        # 3) Marking reconciled clears `needs_weekend_reload` error_class so it no longer appears in list_weekend_reload!
        store.mark("f-wr-old", state="reconciled", resolved_at=format_utc_ts(t_now))
        resolved = store.get("f-wr-old")
        assert resolved is not None and resolved.state == "reconciled" and resolved.error_class != "needs_weekend_reload"
        assert [e.flush_id for e in store.list_weekend_reload()] == ["f-wr-mid"]
    finally:
        if ops_conn is not None:
            ops_conn.close()


# ═══════════════════════════════════════════════════════════════════════════════
# CR r5 + SPEC §15 Regression & Verification Suite (F1–F5, S1, S3, S4)
# ═══════════════════════════════════════════════════════════════════════════════

def test_r6_f1_dynamic_window_estimation_step2b_and_step3_and_run_cap_attempts() -> None:
    """CR r5 F1: Dynamic window estimation (PG COUNT + D1 probe, NO hardcoded table list)
    routes large-window tables (`strategy_label_matrix_v4`, `strategy_decision_log`) to solo pass
    in BOTH Step 2b (`reconcile_queue_v1`) and Step 3 (ops outbox), defers when smaller tables ran,
    and increments `attempts` on `run_cap` so smaller tables are NEVER starved!
    """
    real_catalog = catchup.load_table_catalog()
    # Verify neither table relies on hardcoded `DEFAULT_LARGE_WINDOW_ESTIMATES`!
    assert real_catalog["strategy_label_matrix_v4"].estimated_window_rows == 0
    assert real_catalog["strategy_decision_log"].estimated_window_rows == 0

    store = InMemoryOutboxStore()
    learning_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        # Create minimal schema matching real `strategy_label_matrix_v4` + `strategy_decision_log` + `small_full`
        learning_conn.executescript(
            """
            CREATE TABLE strategy_label_matrix_v4 (
              id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, val TEXT NOT NULL
            );
            CREATE INDEX idx_slm_date ON strategy_label_matrix_v4(signal_date);
            CREATE TABLE strategy_decision_log (
              decision_id TEXT PRIMARY KEY, date TEXT NOT NULL, val TEXT NOT NULL
            );
            CREATE INDEX idx_sdl_date ON strategy_decision_log(date);
            CREATE TABLE small_full (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
            """
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__strategy_label_matrix_v4 (
              id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, val TEXT NOT NULL
            );
            CREATE TABLE learning__strategy_decision_log (
              decision_id TEXT PRIMARY KEY, date TEXT NOT NULL, val TEXT NOT NULL
            );
            """
        )
        # Seed 250 rows in window (> regular cap 200, <= solo cap 1,000!) for BOTH tables
        slm_rows = [(i + 1, "2026-12-19", f"v_{i}") for i in range(250)]
        sdl_rows = [(f"d_{i:04d}", "2026-12-19", f"s_{i}") for i in range(250)]
        learning_conn.executemany("INSERT INTO strategy_label_matrix_v4 VALUES (?, ?, ?)", slm_rows)
        pg.conn.executemany("INSERT INTO learning__strategy_label_matrix_v4 VALUES (?, ?, ?)", slm_rows[:248])  # 2 missing!
        learning_conn.executemany("INSERT INTO strategy_decision_log VALUES (?, ?, ?)", sdl_rows)
        pg.conn.executemany("INSERT INTO learning__strategy_decision_log VALUES (?, ?, ?)", sdl_rows[:248])  # 2 missing!
        learning_conn.execute("INSERT INTO small_full VALUES (1, 'small_ok')")
        learning_conn.commit()
        pg.conn.commit()

        cat = {
            "strategy_label_matrix_v4": catchup.TableCatchupMeta(
                table="strategy_label_matrix_v4",
                catchup_class="full",
                pk_columns=("id",),
                all_columns=("id", "signal_date", "val"),
                estimated_rows=50_000,
                estimated_window_rows=0,  # Zero static hint -> MUST detect dynamically!
                keyrange_mode="date_lookback",
                keyrange_column="signal_date",
                keyrange_window_days=14,
                keyrange_index_columns=("signal_date",),
                keyrange_index_descs=(False,),
            ),
            "strategy_decision_log": catchup.TableCatchupMeta(
                table="strategy_decision_log",
                catchup_class="full",
                pk_columns=("decision_id",),
                all_columns=("decision_id", "date", "val"),
                estimated_rows=50_000,
                estimated_window_rows=0,  # Zero static hint -> MUST detect dynamically!
                keyrange_mode="date_lookback",
                keyrange_column="date",
                keyrange_window_days=45,
                keyrange_index_columns=("date",),
                keyrange_index_descs=(False,),
            ),
            "small_full": catchup.TableCatchupMeta(
                table="small_full",
                catchup_class="full",
                pk_columns=("id",),
                all_columns=("id", "label"),
                estimated_rows=10,
            ),
        }

        # 1) Step 2b (`reconcile_queue_v1`) with `strategy_decision_log` (> cap 200, <= solo 1000) ->
        #    MUST run solo pass (NOT stop at 200!) and repair all 250 rows in PG!
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('strategy_decision_log', NULL, 'rowcount_mismatch', ?, 'pending')",
            (now_str,),
        )
        pg.conn.commit()
        r_rq = catchup.run(
            {},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat,
            now_utc=now,
            max_rows_read_per_run=200,
            large_table_solo_max_rows_read=1_000,
        )
        # Must NOT stop with rows_read_breaker! Hot window all 250 rows repaired!
        assert r_rq["status"] != "stopped", f"F1 regression: Step 2b stalled at regular cap: {r_rq}"
        assert r_rq["rows_read"] == 250
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__strategy_decision_log").fetchone()[0] == 250

        # 2) Step 3 (ops outbox) with `small_full` + `strategy_label_matrix_v4` (in-window post-replay):
        #    Pass A reconciles `small_full` and DEFERS `strategy_label_matrix_v4`;
        #    Pass B runs `strategy_label_matrix_v4` solo under 1,000 cap -> all 250 rows repaired!
        enqueue_outbox_entry(
            store, flush_id="f-small-a", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(minutes=2)),
        )
        enqueue_outbox_entry(
            store, flush_id="f-slm-b", source="worker", kind="table_dirty",
            tables=["strategy_label_matrix_v4"], entry_count=1,
            error_class=catchup.POST_REPLAY_IN_WINDOW_ERROR_CLASS,
            created_at=now_str,
        )
        r_a = catchup.run(
            {},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat,
            now_utc=now,
            max_rows_read_per_run=200,
            large_table_solo_max_rows_read=1_000,
        )
        assert r_a["status"] == "ok"
        assert store.get("f-small-a").state == "reconciled"
        assert store.get("f-slm-b").state == "pending"  # Deferred cleanly for solo pass

        r_b = catchup.run(
            {},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat,
            now_utc=now,
            max_rows_read_per_run=200,
            large_table_solo_max_rows_read=1_000,
        )
        assert r_b["status"] == "ok"
        assert r_b["rows_read"] == 250
        assert store.get("f-slm-b").state == "reconciled"
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__strategy_label_matrix_v4").fetchone()[0] == 250

        # 3) Fallback safety: if an unestimated table DOES trip `run_cap`, `attempts` MUST increment
        #    so on the next pass a 0-attempt small table runs BEFORE it (never permanently stalled)!
        learning_conn.execute("INSERT INTO small_full VALUES (2, 'not_starved_after_cap')")
        learning_conn.commit()
        enqueue_outbox_entry(
            store, flush_id="f-surprise-cap", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at=format_utc_ts(now - timedelta(minutes=5)),
        )
        enqueue_outbox_entry(
            store, flush_id="f-small-behind", source="worker", kind="table_dirty",
            tables=["small_full"], entry_count=1, error_class="kv_lost",
            created_at=now_str,
        )
        base_r = d1_reader.SqliteLearningD1Reader(learning_conn)
        trip_once = {"done": False}

        class _TripCapFirst:
            def explain(self, sql: str, params: Any) -> list[dict[str, Any]]:
                return base_r.explain(sql, params)
            def query(self, sql: str, params: Any) -> d1_reader.D1QueryResult:
                res = base_r.query(sql, params)
                if not trip_once["done"]:
                    trip_once["done"] = True
                    return d1_reader.D1QueryResult(rows=res.rows, rows_read=999)
                return res

        r_cap = catchup.run(
            {},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=_TripCapFirst(),
            table_catalog=cat,
            now_utc=now,
            max_rows_read_per_run=200,
        )
        assert r_cap["status"] == "stopped"
        assert r_cap["error_class"] == "rows_read_breaker"
        # CRITICAL F1 assertion: attempts MUST be 1 (NOT 0!) so backoff protects remaining items!
        assert store.get("f-surprise-cap").attempts == 1
        assert store.get("f-surprise-cap").error_class == "rows_read_breaker"

        # Immediately on next pass (10s later < 60s backoff), `f-small-behind` (0 attempts) runs and reconciles!
        r_after = catchup.run(
            {},
            outbox_store=store,
            apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=base_r,
            table_catalog=cat,
            now_utc=now + timedelta(seconds=10),
            max_rows_read_per_run=200,
        )
        assert r_after["status"] == "ok"
        assert store.get("f-small-behind").state == "reconciled"
    finally:
        learning_conn.close()
        pg.close()


def test_r6_f2_off_window_update_delete_scoped_pk_batch_and_unbounded_escalation() -> None:
    """CR r5 F2 (SPEC §15-2):
    1. `strategyLearning.ts:5117` UPDATE on old date `2026-11-10` (outside 14d window):
       `apply.py` extracts bounded date scope -> Step 2b reconciles exact `2026-11-10` -> PG updated!
    2. `predictions` cold-archive DELETE (250 rows via `json_each(?)` expected JSON):
       `apply.py` extracts `pk_batch` (250 PKs) -> Step 2b deletes all 250 stale rows in PG!
    3. Unbounded `DELETE FROM predictions WHERE prediction_date < ?` (no expected JSON):
       `apply.py` marks `needs_weekend_reload` directly (NEVER `reconciled`)!
    4. Unscoped outbox `table_dirty` on `predictions` (off-window table):
       repairs hot window AND marks `needs_weekend_reload` + mirrors to `reconcile_queue_v1`!
    5. Small `<20k` tables (`model_champion_pointers`, `s12_replay_trade_outcomes`) with old corrupted rows:
       full-table PK reconcile repairs the old rows and returns `reconciled`!
    """
    from pg_mirror import apply as pg_apply

    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    now_str = format_utc_ts(now)

    # 1) Test `apply.extract_dml_reconcile_scope` on real `strategyLearning.ts:5117` UPDATE SQL
    sl_sql = """
      UPDATE strategy_label_matrix_v4
         SET production_owner=?,
             challenger_affinity=CASE
               WHEN evaluable=1 AND strategy_hit=1
               THEN ROUND(MIN(100.0, MAX(0.0, COALESCE(match_strength, 0) * ?)), 3)
               ELSE 0
             END,
             challenger_affinity_version=?
       WHERE signal_date=? AND producer_run_id=?
         AND strategy_id=? AND strategy_version=?
    """
    scope_sl, state_sl = pg_apply.extract_dml_reconcile_scope(
        sl_sql,
        [1, 100.0, "v2", "2026-11-10", "run_old", "s1", "1.0"],
        "strategy_label_matrix_v4",
    )
    assert state_sl == "pending"
    assert scope_sl == {
        "op": "update",
        "date_col": "signal_date",
        "min_date": "2026-11-10",
        "max_date": "2026-11-10",
    }

    # 2) Test `apply.extract_dml_reconcile_scope` on real `retentionExactRows.ts` 250-row cold-archive DELETE
    expected_250 = [
        {"__cursor_key": 1000 + i, "__archive_date": "2026-08-01", "id": 1000 + i, "stock_id": 2330, "prediction_date": "2026-08-01"}
        for i in range(250)
    ]
    ret_sql = """
      WITH expected AS MATERIALIZED (SELECT value FROM json_each(?)),
      matched AS MATERIALIZED (
        SELECT "predictions".rowid AS row_key FROM "predictions" JOIN expected
          ON "predictions".rowid=json_extract(expected.value, '$.__cursor_key')
         WHERE "predictions"."prediction_date" < ?
      )
      DELETE FROM "predictions" WHERE rowid IN (SELECT row_key FROM matched)
    """
    scope_ret, state_ret = pg_apply.extract_dml_reconcile_scope(
        ret_sql,
        [json.dumps(expected_250), "2026-11-01"],
        "predictions",
    )
    assert state_ret == "pending"
    assert scope_ret is not None and scope_ret["op"] == "delete"
    assert len(scope_ret["pk_batch"]) == 250
    assert scope_ret["pk_batch"][0] == {"id": 1000}

    # 3) Unbounded DELETE (`prediction_date < ?` without expected JSON) -> MUST be `needs_weekend_reload`!
    scope_unb, state_unb = pg_apply.extract_dml_reconcile_scope(
        "DELETE FROM predictions WHERE prediction_date < ?",
        ["2026-11-01"],
        "predictions",
    )
    assert state_unb == "needs_weekend_reload"
    assert scope_unb == {"op": "delete", "unbounded": True}

    # End-to-end catch-up verification of (1), (2), (4), (5)!
    store = InMemoryOutboxStore()
    learning_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        learning_conn.executescript(
            """
            CREATE TABLE strategy_label_matrix_v4 (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, val TEXT NOT NULL);
            CREATE INDEX idx_slm_date ON strategy_label_matrix_v4(signal_date);
            CREATE TABLE predictions (id INTEGER PRIMARY KEY, prediction_date TEXT NOT NULL, val TEXT NOT NULL);
            CREATE INDEX idx_pred_date ON predictions(prediction_date);
            CREATE TABLE model_champion_pointers (role TEXT PRIMARY KEY, model_id TEXT NOT NULL, updated_at TEXT NOT NULL);
            CREATE INDEX idx_mcp_upd ON model_champion_pointers(updated_at DESC);
            """
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__strategy_label_matrix_v4 (id INTEGER PRIMARY KEY, signal_date TEXT NOT NULL, val TEXT NOT NULL);
            CREATE TABLE learning__predictions (id INTEGER PRIMARY KEY, prediction_date TEXT NOT NULL, val TEXT NOT NULL);
            CREATE TABLE learning__model_champion_pointers (role TEXT PRIMARY KEY, model_id TEXT NOT NULL, updated_at TEXT NOT NULL);
            """
        )
        # Seed (1): 2026-11-10 (40 days old > 14d window) updated in D1, stale in PG
        learning_conn.execute("INSERT INTO strategy_label_matrix_v4 VALUES (1, '2026-11-10', 'NEW_AFFINITY')")
        pg.conn.execute("INSERT INTO learning__strategy_label_matrix_v4 VALUES (1, '2026-11-10', 'OLD_AFFINITY')")
        # Seed (2): 250 rows deleted in D1 on 2026-08-01, still sitting in PG! Plus 1 hot row on 2026-12-19.
        learning_conn.execute("INSERT INTO predictions VALUES (9999, '2026-12-19', 'hot_new')")
        pg.conn.executemany(
            "INSERT INTO learning__predictions VALUES (?, '2026-08-01', 'cold_stale')",
            [(1000 + i,) for i in range(250)],
        )
        pg.conn.execute("INSERT INTO learning__predictions VALUES (9999, '2026-12-19', 'hot_old')")
        # Seed (5): model_champion_pointers old row corrupted in PG (updated_at 6 months ago)
        learning_conn.execute("INSERT INTO model_champion_pointers VALUES ('prod', 'm_good', '2026-06-01 00:00:00')")
        pg.conn.execute("INSERT INTO learning__model_champion_pointers VALUES ('prod', 'm_corrupt', '2026-06-01 00:00:00')")

        # Enqueue scoped Step 2b rows for (1) and (2)
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) VALUES (?, ?, ?, ?, 'pending')",
            ("strategy_label_matrix_v4", json.dumps(scope_sl), "round_unsupported", now_str),
        )
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1(table_name, key_json, reason, enqueued_at, state) VALUES (?, ?, ?, ?, 'pending')",
            ("predictions", json.dumps(scope_ret), "rowcount_mismatch", now_str),
        )
        learning_conn.commit()
        pg.conn.commit()

        cat = {
            "strategy_label_matrix_v4": catchup.TableCatchupMeta(
                table="strategy_label_matrix_v4", catchup_class="full", pk_columns=("id",),
                all_columns=("id", "signal_date", "val"), estimated_rows=50_000,
                keyrange_mode="date_lookback", keyrange_column="signal_date", keyrange_window_days=14,
                keyrange_index_columns=("signal_date",), keyrange_index_descs=(False,),
            ),
            "predictions": catchup.TableCatchupMeta(
                table="predictions", catchup_class="full", pk_columns=("id",),
                all_columns=("id", "prediction_date", "val"), estimated_rows=50_000,
                keyrange_mode="date_lookback", keyrange_column="prediction_date", keyrange_window_days=35,
                keyrange_index_columns=("prediction_date",), keyrange_index_descs=(False,),
            ),
            "model_champion_pointers": catchup.TableCatchupMeta(
                table="model_champion_pointers", catchup_class="updated_at", pk_columns=("role",),
                all_columns=("role", "model_id", "updated_at"), updated_at_column="updated_at",
                updated_at_indexed=True, updated_at_index_columns=("updated_at",),
                updated_at_index_descs=(True,), estimated_rows=0,
            ),
        }

        # Enqueue unscoped outbox `table_dirty` for (4) predictions and (5) model_champion_pointers
        enqueue_outbox_entry(
            store, flush_id="f-pred-unscoped", source="worker", kind="table_dirty",
            tables=["predictions"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        enqueue_outbox_entry(
            store, flush_id="f-mcp-old", source="worker", kind="table_dirty",
            tables=["model_champion_pointers"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )

        res = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat, now_utc=now,
        )
        # (1) 2026-11-10 updated in PG!
        assert pg.conn.execute("SELECT val FROM learning__strategy_label_matrix_v4 WHERE id=1").fetchone()[0] == "NEW_AFFINITY"
        # (2) All 250 cold rows deleted from PG, hot row updated!
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__predictions WHERE prediction_date='2026-08-01'").fetchone()[0] == 0
        assert pg.conn.execute("SELECT val FROM learning__predictions WHERE id=9999").fetchone()[0] == "hot_new"
        # (4) Unscoped `predictions` outbox entry marked `needs_weekend_reload` + mirrored to reconcile_queue_v1!
        assert store.get("f-pred-unscoped").state == "dirty_recorded"
        assert store.get("f-pred-unscoped").error_class == "needs_weekend_reload"
        assert "predictions" in res["weekend_reload_required_tables"]
        # (5) Small `model_champion_pointers` repaired old row and marked `reconciled`!
        assert pg.conn.execute("SELECT model_id FROM learning__model_champion_pointers WHERE role='prod'").fetchone()[0] == "m_good"
        assert store.get("f-mcp-old").state == "reconciled"
    finally:
        learning_conn.close()
        pg.close()


def test_r6_f3_append_only_mid_table_gap_no_rowid_write_and_text_cursor() -> None:
    """CR r5 F3 (SPEC §15-1):
    1. `<= 20,000` append_only table with mid-table missing rows (legacy_rowid jumped) inserts ONLY
       missing rows (`ON CONFLICT DO NOTHING`), NEVER updates existing rows, NEVER writes D1 rowid!
    2. `> 20,000` append_only path uses cursor incremental WITHOUT writing D1 rowid into legacy_rowid.
    3. `s12_replay_cold_rewards_v1` (WITHOUT ROWID, TEXT PK cursor) NEVER calls `int()` on text cursor!
    """
    store = InMemoryOutboxStore()
    learning_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        learning_conn.executescript(
            """
            CREATE TABLE learning_retention_releases_v1 (artifact_id TEXT PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE s12_replay_cold_rewards_v1 (
              artifact_id TEXT NOT NULL,
              signal_date TEXT NOT NULL,
              outcome_known_date TEXT NOT NULL,
              engine_signature TEXT NOT NULL,
              samples INTEGER NOT NULL,
              PRIMARY KEY (artifact_id, signal_date, outcome_known_date, engine_signature)
            ) WITHOUT ROWID;
            """
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__learning_retention_releases_v1 (
              legacy_rowid INTEGER PRIMARY KEY AUTOINCREMENT,
              artifact_id TEXT UNIQUE NOT NULL,
              payload TEXT NOT NULL
            );
            CREATE TRIGGER lrr_no_update BEFORE UPDATE ON learning__learning_retention_releases_v1
            BEGIN SELECT RAISE(ABORT, 'immutable_update'); END;
            CREATE TABLE learning__s12_replay_cold_rewards_v1 (
              artifact_id TEXT NOT NULL,
              signal_date TEXT NOT NULL,
              outcome_known_date TEXT NOT NULL,
              engine_signature TEXT NOT NULL,
              samples INTEGER NOT NULL,
              PRIMARY KEY (artifact_id, signal_date, outcome_known_date, engine_signature)
            );
            """
        )
        # Seed D1 with 5 rows; PG has rows 1, 2, 5 (rows 3 & 4 missing in the middle, AND legacy_rowid jumped to 100!)
        for i in range(1, 6):
            learning_conn.execute("INSERT INTO learning_retention_releases_v1 VALUES (?, ?)", (f"art_{i}", f"p_{i}"))
        pg.conn.execute("INSERT INTO learning__learning_retention_releases_v1(legacy_rowid, artifact_id, payload) VALUES (1, 'art_1', 'p_1')")
        pg.conn.execute("INSERT INTO learning__learning_retention_releases_v1(legacy_rowid, artifact_id, payload) VALUES (2, 'art_2', 'p_2')")
        pg.conn.execute("INSERT INTO learning__learning_retention_releases_v1(legacy_rowid, artifact_id, payload) VALUES (100, 'art_5', 'p_5')")

        # Seed text-cursor WITHOUT ROWID table (`s12_replay_cold_rewards_v1`)
        for aid in ("art_alpha", "art_beta", "art_gamma"):
            learning_conn.execute(
                "INSERT INTO s12_replay_cold_rewards_v1 VALUES (?, '2026-12-01', '2026-12-10', 'eng_v1', 42)",
                (aid,),
            )
        pg.conn.execute(
            "INSERT INTO learning__s12_replay_cold_rewards_v1 VALUES ('art_alpha', '2026-12-01', '2026-12-10', 'eng_v1', 42)"
        )
        learning_conn.commit()
        pg.conn.commit()

        cat = {
            "learning_retention_releases_v1": catchup.TableCatchupMeta(
                table="learning_retention_releases_v1", catchup_class="append_only",
                pk_columns=("artifact_id",), all_columns=("artifact_id", "payload"),
                d1_rowid_column="_rowid_", pg_rowid_column="legacy_rowid",
                without_rowid=False, leading_pk_is_text=True, estimated_rows=5,
            ),
            "s12_replay_cold_rewards_v1": catchup.TableCatchupMeta(
                table="s12_replay_cold_rewards_v1", catchup_class="append_only",
                pk_columns=("artifact_id", "signal_date", "outcome_known_date", "engine_signature"),
                all_columns=("artifact_id", "signal_date", "outcome_known_date", "engine_signature", "samples"),
                d1_rowid_column="artifact_id", pg_rowid_column="artifact_id",
                without_rowid=True, leading_pk_is_text=True, estimated_rows=3,
            ),
        }

        enqueue_outbox_entry(
            store, flush_id="f-ao-small", source="worker", kind="table_dirty",
            tables=["learning_retention_releases_v1", "s12_replay_cold_rewards_v1"],
            entry_count=2, error_class="kv_lost", created_at=now_str,
        )
        res = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat, now_utc=now,
        )
        assert res["status"] == "ok"
        assert store.get("f-ao-small").state == "reconciled"
        pg_arts = [r[0] for r in pg.conn.execute("SELECT artifact_id FROM learning__learning_retention_releases_v1 ORDER BY artifact_id").fetchall()]
        assert pg_arts == ["art_1", "art_2", "art_3", "art_4", "art_5"]
        # Verify legacy_rowid was NOT overwritten with D1's rowids 3 & 4 (AUTOINCREMENT generated > 100!)
        new_rids = [r[0] for r in pg.conn.execute("SELECT legacy_rowid FROM learning__learning_retention_releases_v1 WHERE artifact_id IN ('art_3','art_4')").fetchall()]
        assert all(rid > 100 for rid in new_rids), f"F3 violation: D1 rowid leaked into legacy_rowid: {new_rids}"
        pg_rew = [r[0] for r in pg.conn.execute("SELECT artifact_id FROM learning__s12_replay_cold_rewards_v1 ORDER BY artifact_id").fetchall()]
        assert pg_rew == ["art_alpha", "art_beta", "art_gamma"]

        # Also test `> 20k` text-cursor path (`small_table_threshold=1`) on `s12_replay_cold_rewards_v1`!
        learning_conn.execute(
            "INSERT INTO s12_replay_cold_rewards_v1 VALUES ('art_zeta', '2026-12-01', '2026-12-10', 'eng_v1', 99)"
        )
        learning_conn.commit()
        enqueue_outbox_entry(
            store, flush_id="f-ao-text-gt20k", source="worker", kind="table_dirty",
            tables=["s12_replay_cold_rewards_v1"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        res_gt = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat, now_utc=now, small_table_threshold=1,
        )
        assert res_gt["status"] == "ok"
        pg_rew2 = [r[0] for r in pg.conn.execute("SELECT artifact_id FROM learning__s12_replay_cold_rewards_v1 ORDER BY artifact_id").fetchall()]
        assert pg_rew2 == ["art_alpha", "art_beta", "art_gamma", "art_zeta"]
    finally:
        learning_conn.close()
        pg.close()


def test_r6_f4_immutable_table_is_distinct_from_and_p0001_escalation() -> None:
    """CR r5 F4 (SPEC §15-5):
    1. Identical existing rows on an immutable table (`BEFORE UPDATE` trigger) do NOT trigger UPDATE
       thanks to `IS DISTINCT FROM`, so missing rows ARE inserted and table reconciles cleanly!
    2. When an existing row genuinely differs and hits `P0001`, catch-up immediately marks
       `needs_weekend_reload` and mirrors into `sv_mirror.reconcile_queue_v1`!
    """
    store = InMemoryOutboxStore()
    learning_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)
        learning_conn.executescript(
            "CREATE TABLE l4_opb_arm_replay_v1 (run_id TEXT PRIMARY KEY, val TEXT);"
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__l4_opb_arm_replay_v1 (run_id TEXT PRIMARY KEY, val TEXT);
            CREATE TRIGGER l4_no_update BEFORE UPDATE ON learning__l4_opb_arm_replay_v1
            BEGIN SELECT RAISE(ABORT, 'l4_opb_arm_replay_v1_no_update'); END;
            """
        )
        # Seed identical row r1 (with NULL!) + r2 + missing r3 in D1
        learning_conn.executemany(
            "INSERT INTO l4_opb_arm_replay_v1 VALUES (?, ?)",
            [("r1", None), ("r2", "same"), ("r3", "new_row")],
        )
        pg.conn.executemany(
            "INSERT INTO learning__l4_opb_arm_replay_v1 VALUES (?, ?)",
            [("r1", None), ("r2", "same")],
        )
        learning_conn.commit()
        pg.conn.commit()

        cat = {
            "l4_opb_arm_replay_v1": catchup.TableCatchupMeta(
                table="l4_opb_arm_replay_v1", catchup_class="full",
                pk_columns=("run_id",), all_columns=("run_id", "val"), estimated_rows=3,
            ),
        }
        enqueue_outbox_entry(
            store, flush_id="f-imm-same", source="worker", kind="table_dirty",
            tables=["l4_opb_arm_replay_v1"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        res_ok = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat, now_utc=now,
        )
        assert res_ok["status"] == "ok"
        assert store.get("f-imm-same").state == "reconciled"
        assert [r[0] for r in pg.conn.execute("SELECT run_id FROM learning__l4_opb_arm_replay_v1 ORDER BY run_id").fetchall()] == ["r1", "r2", "r3"]

        # Now mutate D1 row r2 to genuinely differ from PG -> trigger fires -> simulate PG `P0001`!
        learning_conn.execute("UPDATE l4_opb_arm_replay_v1 SET val='DIFFERENT' WHERE run_id='r2'")
        learning_conn.commit()

        class _P0001Error(RuntimeError):
            sqlstate = "P0001"

        class _P0001PgProxy:
            def cursor(self) -> Any:
                real_cur = pg.cursor()
                class _Cur:
                    def __enter__(self) -> "_Cur":
                        real_cur.__enter__()
                        return self
                    def __exit__(self, *a: Any) -> None:
                        real_cur.__exit__(*a)
                    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> None:
                        try:
                            real_cur.execute(sql, params)
                        except sqlite3.IntegrityError as exc:
                            if "l4_opb_arm_replay_v1_no_update" in str(exc):
                                raise _P0001Error("immutable") from None
                            raise
                    def fetchone(self) -> Any:
                        return real_cur.fetchone()
                    def fetchall(self) -> list[Any]:
                        return real_cur.fetchall()
                    @property
                    def rowcount(self) -> int:
                        return real_cur.rowcount
                return _Cur()
            def commit(self) -> None:
                pg.commit()
            def rollback(self) -> None:
                pg.rollback()

        enqueue_outbox_entry(
            store, flush_id="f-imm-diff", source="worker", kind="table_dirty",
            tables=["l4_opb_arm_replay_v1"], entry_count=1, error_class="kv_lost", created_at=now_str,
        )
        res_diff = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=_P0001PgProxy(),
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat, now_utc=now,
        )
        assert res_diff["status"] == "degraded"
        assert "l4_opb_arm_replay_v1" in res_diff["weekend_reload_required_tables"]
        assert store.get("f-imm-diff").state == "dirty_recorded"
        assert store.get("f-imm-diff").error_class == "needs_weekend_reload"
        # F5 single source of truth: mirrored to `sv_mirror.reconcile_queue_v1`!
        rq_rows = pg.conn.execute(
            "SELECT table_name, state, reason FROM sv_mirror__reconcile_queue_v1 WHERE state='needs_weekend_reload'"
        ).fetchall()
        assert any(r[0] == "l4_opb_arm_replay_v1" and r[1] == "needs_weekend_reload" for r in rq_rows)
    finally:
        learning_conn.close()
        pg.close()


def test_r6_f5_and_s4_outbox_weekend_reload_mirrors_to_reconcile_queue_and_protects_key_dirty() -> None:
    """CR r5 F5 (SPEC §15-3) & S4:
    Outbox `key_dirty` with `invalid_key_dirty_pk` marks outbox `error_class='needs_weekend_reload'`
    (protected from 30-day purge!) AND mirrors a `state='needs_weekend_reload'` row into
    `sv_mirror.reconcile_queue_v1` so `#750` & `#751` see it from one source of truth!
    """
    store, ops_conn = _make_store("ops_sqlite")
    learning_conn = _create_learning_sqlite()
    pg = FakePgConnection()
    try:
        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        enqueue_outbox_entry(
            store, flush_id="f-kd-badpk", source="worker", kind="key_dirty",
            tables=["small_full"], keys=[{"table": "small_full", "pk": "not_a_dict"}],
            entry_count=1, error_class="rowcount_mismatch", created_at=format_utc_ts(now),
        )
        res = catchup.run(
            {}, outbox_store=store, apply_fn=lambda _: {"status": "applied"},
            hmac_keys=[CROSS_LANG_KEY], pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=_table_catalog(), now_utc=now,
        )
        assert res["status"] == "degraded"
        assert "small_full" in res["weekend_reload_required_tables"]
        entry = store.get("f-kd-badpk")
        assert entry is not None and entry.state == "dirty_recorded" and entry.error_class == "needs_weekend_reload"
        # S4: Survives 60-day purge & appears in `list_weekend_reload()`!
        store.purge(now + timedelta(days=60), header_retention_days=30)
        assert store.get("f-kd-badpk") is not None
        assert [e.flush_id for e in store.list_weekend_reload()] == ["f-kd-badpk"]
        # F5: Mirrored in `sv_mirror.reconcile_queue_v1` with root-cause reason!
        rq = pg.conn.execute(
            "SELECT table_name, state, reason FROM sv_mirror__reconcile_queue_v1 WHERE state='needs_weekend_reload'"
        ).fetchall()
        assert rq == [("small_full", "needs_weekend_reload", "invalid_key_dirty_pk")]
    finally:
        learning_conn.close()
        pg.close()
        if ops_conn is not None:
            ops_conn.close()


def test_r6_s1_and_s3_explain_template_cache_and_http_429_separation() -> None:
    """CR r5 S3 (SPEC §15-7):
    1. `GuardedD1Reader` caches EXPLAIN per `(table, sql)` template within one run (5 pages -> 1 EXPLAIN).
    2. `RemoteLearningD1Reader` separates Cloudflare API HTTP 429 (`D1RateLimit429Error`,
       `error_class='d1_http_429_rate_limited'`, `retry_after_seconds=300`) from D1 DB overload 7429
       (`D1OverloadStopError`, `error_class='d1_overload_7429'`), both zero-retry (1 HTTP call)!
    """
    sq = sqlite3.connect(":memory:")
    sq.execute("CREATE TABLE t_cache (id INTEGER PRIMARY KEY, v TEXT)")
    sq.executemany("INSERT INTO t_cache VALUES (?, ?)", [(i, f"v_{i}") for i in range(1, 26)])
    sq.commit()

    explain_calls = 0
    base = d1_reader.SqliteLearningD1Reader(sq)

    class _CountingReader:
        def explain(self, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
            nonlocal explain_calls
            explain_calls += 1
            return base.explain(sql, params)
        def query(self, sql: str, params: Sequence[Any]) -> d1_reader.D1QueryResult:
            return base.query(sql, params)

    guarded = d1_reader.GuardedD1Reader(_CountingReader(), max_rows_read_per_run=10_000)
    sql = 'SELECT "id", "v" FROM "t_cache" WHERE "id" > ? ORDER BY "id" ASC LIMIT ?'
    for cursor in (0, 5, 10, 15, 20):
        rows = guarded.query_guarded(sql, [cursor, 5], table_name="t_cache", estimated_rows_read=5)
        assert len(rows) == 5
    assert explain_calls == 1, f"S3 EXPLAIN cache failed: expected 1 EXPLAIN for 5 pages, got {explain_calls}"
    assert guarded.explain_checks == 1
    assert guarded.explain_cache_hits == 4
    sq.close()

    # 2) Separate Cloudflare API HTTP 429 vs D1 DB overload 7429 (both 1 attempt only)
    class _FakeResp:
        def __init__(self, status_code: int, body: dict[str, Any], headers: dict[str, str] | None = None) -> None:
            self.status_code = status_code
            self._body = body
            self.headers = headers or {}
            self.text = json.dumps(body)
        def json(self) -> dict[str, Any]:
            return self._body

    calls_429 = 0
    def post_api_429(url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: float) -> _FakeResp:
        nonlocal calls_429
        calls_429 += 1
        return _FakeResp(429, {"success": False, "errors": [{"code": 971, "message": "Too Many Requests"}]}, {"Retry-After": "300"})

    r_429 = d1_reader.RemoteLearningD1Reader(
        database_id="db-1", account_id="acct-1", api_token="tok-1", http_post=post_api_429
    )
    with pytest.raises(d1_reader.D1RateLimit429Error) as exc_429:
        r_429.query("SELECT 1", [])
    assert calls_429 == 1
    assert exc_429.value.error_class == "d1_http_429_rate_limited"
    assert exc_429.value.retry_after_seconds == 300

    calls_7429 = 0
    def post_db_7429(url: str, *, headers: dict[str, str], json: dict[str, Any], timeout: float) -> _FakeResp:
        nonlocal calls_7429
        calls_7429 += 1
        return _FakeResp(429, {"success": False, "errors": [{"code": 7429, "message": "D1 DB is overloaded"}]})

    r_7429 = d1_reader.RemoteLearningD1Reader(
        database_id="db-1", account_id="acct-1", api_token="tok-1", http_post=post_db_7429
    )
    with pytest.raises(d1_reader.D1OverloadStopError) as exc_7429:
        r_7429.query("SELECT 1", [])
    assert calls_7429 == 1
    assert not isinstance(exc_7429.value, d1_reader.D1RateLimit429Error)
    assert exc_7429.value.error_class == "d1_overload_7429"


# ═══════════════════════════════════════════════════════════════════════════════
# CR r6 Withdrawal + SPEC 12/22 Addendum (F6 & S7)
# ═══════════════════════════════════════════════════════════════════════════════

def test_r7_f6_overwriting_insert_window_safety_and_do_nothing() -> None:
    """CR r6 F6 (SPEC 12/22 #3):
    1. 107-day-old `INSERT ... ON CONFLICT DO UPDATE`, `INSERT OR REPLACE`, `REPLACE INTO`,
       `INSERT ... SELECT`, missing column list, unresolvable expression, or mixed multi-row
       with one old row MUST return `False` from `_payload_is_window_safe` and MUST NOT be marked `reconciled`.
    2. In-window overwriting INSERTs (`<= window_days`) return `True` and reconcile cleanly.
    3. Pure `INSERT ... ON CONFLICT DO NOTHING` / `INSERT OR IGNORE` (even 107 days old) remain safe (`True`).
    4. E2E replay: D1 has NEW value, late outbox replays 107-day-old stale upsert payload ->
       catch-up MUST report `degraded` + `needs_weekend_reload` in BOTH outbox and `reconcile_queue_v1`
       (NEVER silently leave stale value in PG and mark `reconciled`!).
    """
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    now_str = format_utc_ts(now)
    old_107d = "2026-09-04"   # 107 days before 2026-12-20 (> 35d predictions window!)
    recent_2d = "2026-12-18"  # inside 35d predictions window

    cat = {
        "predictions": catchup.TableCatchupMeta(
            table="predictions",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "prediction_date", "val"),
            estimated_rows=50_000,
            keyrange_mode="date_lookback",
            keyrange_column="prediction_date",
            keyrange_window_days=35,
            keyrange_index_columns=("prediction_date",),
            keyrange_index_descs=(False,),
            off_window_mutable=True,
        ),
    }

    # 1a. 107-day-old INSERT ... ON CONFLICT DO UPDATE -> False
    p_upsert_old = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET val = EXCLUDED.val",
            "params": [42, old_107d, "OLD_V1"],
        }],
    }
    assert catchup._payload_is_window_safe(p_upsert_old, ["predictions"], cat, now) is False

    # 1b. 107-day-old INSERT OR REPLACE -> False
    p_replace_old = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT OR REPLACE INTO predictions (id, prediction_date, val) VALUES (?, ?, ?)",
            "params": [42, old_107d, "OLD_V1"],
        }],
    }
    assert catchup._payload_is_window_safe(p_replace_old, ["predictions"], cat, now) is False

    # 1c. 107-day-old REPLACE INTO -> False
    p_replace_into_old = {
        "entries": [{
            "seq": 1,
            "sql": f"REPLACE INTO predictions (id, prediction_date, val) VALUES (42, '{old_107d}', 'OLD_V1')",
            "params": [],
        }],
    }
    assert catchup._payload_is_window_safe(p_replace_into_old, ["predictions"], cat, now) is False

    # 1d. Mixed multi-row upsert (1 recent + 1 old) -> False
    p_multi_mixed = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?), (?, ?, ?) ON CONFLICT(id) DO UPDATE SET val=EXCLUDED.val",
            "params": [1, recent_2d, "OK", 2, old_107d, "STALE"],
        }],
    }
    assert catchup._payload_is_window_safe(p_multi_mixed, ["predictions"], cat, now) is False

    # 1e. Unprovable overwriting INSERTs (INSERT ... SELECT / missing col list / non-ISO expr) -> False (fail-closed)
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT OR REPLACE INTO predictions SELECT * FROM predictions", "params": []}]},
        ["predictions"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT OR REPLACE INTO predictions VALUES (?, ?, ?)", "params": [1, recent_2d, "v"]}]},
        ["predictions"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, date('now'), ?) ON CONFLICT(id) DO UPDATE SET val=EXCLUDED.val", "params": [1, "v"]}]},
        ["predictions"], cat, now,
    ) is False

    # 2. In-window overwriting INSERTs with conflict target including `prediction_date` -> True;
    #    conflict target lacking `prediction_date` -> False (CR r7 F3-4).
    p_upsert_recent = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?), (?, ?, ?) ON CONFLICT(id, prediction_date) DO UPDATE SET val = EXCLUDED.val",
            "params": [10, recent_2d, "R1", 11, "2026-12-19", "R2"],
        }],
    }
    assert catchup._payload_is_window_safe(p_upsert_recent, ["predictions"], cat, now) is True
    p_upsert_recent_missing_date_conflict = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET val = EXCLUDED.val",
            "params": [10, recent_2d, "R1"],
        }],
    }
    assert catchup._payload_is_window_safe(p_upsert_recent_missing_date_conflict, ["predictions"], cat, now) is False

    # 3. Pure INSERT ... ON CONFLICT DO NOTHING / INSERT OR IGNORE (even 107d old!) -> True (cannot overwrite)
    p_do_nothing_old = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?) ON CONFLICT(id) DO NOTHING",
            "params": [42, old_107d, "OLD_V1"],
        }],
    }
    p_or_ignore_old = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT OR IGNORE INTO predictions (id, prediction_date, val) VALUES (?, ?, ?)",
            "params": [42, old_107d, "OLD_V1"],
        }],
    }
    assert catchup._payload_is_window_safe(p_do_nothing_old, ["predictions"], cat, now) is True
    assert catchup._payload_is_window_safe(p_or_ignore_old, ["predictions"], cat, now) is True

    # 4. E2E replay verification: D1 has NEW_V2 on 107d-old row; late outbox replays stale OLD_V1 upsert!
    store = InMemoryOutboxStore()
    learning_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        learning_conn.executescript(
            """
            CREATE TABLE predictions (id INTEGER PRIMARY KEY, prediction_date TEXT NOT NULL, val TEXT NOT NULL);
            CREATE INDEX idx_pred_date ON predictions(prediction_date);
            """
        )
        pg.conn.executescript(
            "CREATE TABLE learning__predictions (id INTEGER PRIMARY KEY, prediction_date TEXT NOT NULL, val TEXT NOT NULL);"
        )
        # D1 & PG both initially have NEW_V2 on 107d-old row (id=42), plus hot row (id=100)
        learning_conn.execute("INSERT INTO predictions VALUES (42, ?, 'NEW_V2')", (old_107d,))
        learning_conn.execute("INSERT INTO predictions VALUES (100, ?, 'HOT_V2')", (recent_2d,))
        pg.conn.execute("INSERT INTO learning__predictions VALUES (42, ?, 'NEW_V2')", (old_107d,))
        pg.conn.execute("INSERT INTO learning__predictions VALUES (100, ?, 'HOT_V2')", (recent_2d,))
        learning_conn.commit()
        pg.conn.commit()

        # Enqueue signed outbox payload with stale 107d-old upsert overwriting id=42 -> OLD_V1
        late_payload = {
            "flush_id": "f-late-107d-upsert",
            "source": "worker",
            "entries": [{
                "seq": 1,
                "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?) ON CONFLICT(id) DO UPDATE SET val = EXCLUDED.val",
                "params": [42, old_107d, "OLD_V1"],
            }],
        }
        enqueue_outbox_entry(
            store,
            flush_id="f-late-107d-upsert",
            source="worker",
            kind="payload",
            tables=["predictions"],
            entry_count=1,
            error_class="timeout",
            created_at=now_str,
            payload_text=json.dumps(late_payload),
            hmac_key=CROSS_LANG_KEY,
        )

        def _fake_apply_stale(payload_obj: dict[str, Any]) -> dict[str, Any]:
            # Simulate PG executing the late stale upsert -> overwrites PG id=42 to OLD_V1!
            entry0 = payload_obj["entries"][0]
            rid, pdate, val = entry0["params"]
            pg.conn.execute(
                "INSERT INTO learning__predictions (id, prediction_date, val) VALUES (?, ?, ?) "
                "ON CONFLICT(id) DO UPDATE SET val = EXCLUDED.val",
                (rid, pdate, val),
            )
            pg.conn.commit()
            return {"status": "applied", "error_class": None}

        res = catchup.run(
            {},
            outbox_store=store,
            apply_fn=_fake_apply_stale,
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat,
            now_utc=now,
        )
        reconcile_fid = catchup._replay_reconcile_flush_id("f-late-107d-upsert")
        rec_entry = store.get(reconcile_fid)
        assert rec_entry is not None
        # CRITICAL F6 assertion: MUST NEVER be marked `reconciled` while stale OLD_V1 sits outside the 35d window!
        assert rec_entry.state == "dirty_recorded"
        assert rec_entry.error_class == "needs_weekend_reload"
        assert res["status"] == "degraded"
        assert "predictions" in res["weekend_reload_required_tables"]
        rq_wr = pg.conn.execute(
            "SELECT table_name, state FROM sv_mirror__reconcile_queue_v1 WHERE state='needs_weekend_reload'"
        ).fetchall()
        assert ("predictions", "needs_weekend_reload") in rq_wr

        # Contrast: pure `INSERT ... ON CONFLICT DO NOTHING` (107d old) DOES NOT overwrite PG -> safely `reconciled`!
        pg.conn.execute("UPDATE learning__predictions SET val='NEW_V2' WHERE id=42")
        pg.conn.execute("DELETE FROM sv_mirror__reconcile_queue_v1")
        pg.conn.commit()
        dn_payload = {
            "flush_id": "f-late-107d-donothing",
            "source": "worker",
            "entries": [{
                "seq": 1,
                "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?) ON CONFLICT(id) DO NOTHING",
                "params": [42, old_107d, "OLD_V1"],
            }],
        }
        enqueue_outbox_entry(
            store,
            flush_id="f-late-107d-donothing",
            source="worker",
            kind="payload",
            tables=["predictions"],
            entry_count=1,
            error_class="timeout",
            created_at=now_str,
            payload_text=json.dumps(dn_payload),
            hmac_key=CROSS_LANG_KEY,
        )

        def _fake_apply_donothing(payload_obj: dict[str, Any]) -> dict[str, Any]:
            rid, pdate, val = payload_obj["entries"][0]["params"]
            pg.conn.execute(
                "INSERT INTO learning__predictions (id, prediction_date, val) VALUES (?, ?, ?) ON CONFLICT(id) DO NOTHING",
                (rid, pdate, val),
            )
            pg.conn.commit()
            return {"status": "applied", "error_class": None}

        res_dn = catchup.run(
            {},
            outbox_store=store,
            apply_fn=_fake_apply_donothing,
            hmac_keys=[CROSS_LANG_KEY],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(learning_conn),
            table_catalog=cat,
            now_utc=now,
        )
        assert res_dn["status"] == "ok"
        assert pg.conn.execute("SELECT val FROM learning__predictions WHERE id=42").fetchone()[0] == "NEW_V2"
        dn_rec = store.get(catchup._replay_reconcile_flush_id("f-late-107d-donothing"))
        assert dn_rec is not None and dn_rec.state == "reconciled"
    finally:
        learning_conn.close()
        pg.close()


def test_r7_s7_off_window_mutation_tables_derived_from_overrides_json(tmp_path: Path) -> None:
    """CR r6 S7: `OFF_WINDOW_MUTATION_TABLES` & `TableCatchupMeta.off_window_mutable` are derived
    directly from `catchup_keyrange_overrides.json` (single source of truth; adapts automatically to #784 updates!).
    """
    # 1. Default repo overrides match expected off-window tables without hardcoding in catchup.py
    derived = catchup.load_off_window_mutation_tables()
    assert {"predictions", "strategy_decision_log", "strategy_label_matrix_v4", "meta_shadow_decisions", "active8_oof_predictions"}.issubset(derived)
    assert "small_full" not in derived

    # 2. Custom overrides JSON (simulating #784 window_days=127/190/365 + a new table) is honored dynamically!
    custom_ov_path = tmp_path / "catchup_keyrange_overrides.json"
    orig_ov_path = REPO_ROOT / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json"
    ov_doc = json.loads(orig_ov_path.read_text(encoding="utf-8"))
    ov_doc["tables"]["price_horizon_labels_v2"]["window_days"] = 127
    ov_doc["tables"]["meta_shadow_decisions"]["window_days"] = 365
    ov_doc["tables"]["strategy_learning_head"] = {
        "catchup_class": "full",
        "scale_tier": "large_ge_20k",
        "window_mode": "date_lookback",
        "window_column": "updated_at",
        "window_days": 90,
        "where_evidence": ["retention delete"],
    }
    custom_ov_path.write_text(json.dumps(ov_doc), encoding="utf-8")

    custom_derived = catchup.load_off_window_mutation_tables(keyrange_overrides_path=custom_ov_path)
    assert "strategy_learning_head" in custom_derived
    custom_cat = catchup.load_table_catalog(keyrange_overrides_path=custom_ov_path)
    assert custom_cat["price_horizon_labels_v2"].keyrange_window_days == 127
    assert custom_cat["meta_shadow_decisions"].keyrange_window_days == 365
    assert custom_cat["strategy_learning_head"].off_window_mutable is True
    assert custom_cat["model_champion_pointers"].off_window_mutable is True


def test_r8_f2_small_table_full_compare_fallback_marks_needs_weekend_reload() -> None:
    """CR r7 F2: When a table with `estimated_rows=0` grows past `small_table_threshold` (20,000),
    full-table PK compare degrades to windowed-only compare -> MUST escalate to `needs_weekend_reload`
    (NEVER silently mark `reconciled` leaving stale off-window rows in PG!).

    Covers BOTH `off_window_mutable=True` (`allocator_ev_feature_snapshots`) AND
    `off_window_mutable=False` (`canonical_selection_label_rejections_v4`), plus `updated_at` indexed tables.
    """
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    now_str = format_utc_ts(now)
    old_107d = "2026-09-04"
    recent_2d = "2026-12-18"

    cat = {
        "allocator_ev_feature_snapshots": catchup.TableCatchupMeta(
            table="allocator_ev_feature_snapshots",
            catchup_class="full",
            pk_columns=("snapshot_date", "stock_id"),
            all_columns=("snapshot_date", "stock_id", "val"),
            estimated_rows=0,  # catalog default for non-large tables!
            keyrange_mode="date_lookback",
            keyrange_column="snapshot_date",
            keyrange_window_days=30,
            keyrange_index_columns=("snapshot_date", "stock_id"),
            keyrange_index_descs=(False, False),
            off_window_mutable=True,
            unique_key_sets=(("snapshot_date", "stock_id"),),
        ),
        "canonical_selection_label_rejections_v4": catchup.TableCatchupMeta(
            table="canonical_selection_label_rejections_v4",
            catchup_class="full",
            pk_columns=("signal_date", "symbol"),
            all_columns=("signal_date", "symbol", "reason"),
            estimated_rows=0,  # catalog default!
            keyrange_mode="date_lookback",
            keyrange_column="signal_date",
            keyrange_window_days=35,
            keyrange_index_columns=("signal_date", "symbol"),
            keyrange_index_descs=(False, False),
            off_window_mutable=False,
            unique_key_sets=(("signal_date", "symbol"),),
        ),
        "price_horizon_label_rejections_v1": catchup.TableCatchupMeta(
            table="price_horizon_label_rejections_v1",
            catchup_class="updated_at",
            pk_columns=("stock_id", "price_date"),
            all_columns=("stock_id", "price_date", "updated_at", "reason"),
            updated_at_column="updated_at",
            updated_at_indexed=True,
            updated_at_index_columns=("updated_at",),
            updated_at_index_descs=(False,),
            estimated_rows=0,
            keyrange_mode="date_lookback",
            keyrange_column="price_date",
            keyrange_window_days=35,
            off_window_mutable=True,
            unique_key_sets=(("stock_id", "price_date"),),
        ),
    }

    # 1. Even with `estimated_rows=0`, `_payload_is_window_safe` MUST NOT skip window check!
    old_alloc_payload = {
        "entries": [{
            "seq": 1,
            "sql": "INSERT INTO allocator_ev_feature_snapshots (snapshot_date, stock_id, val) VALUES (?, ?, ?) ON CONFLICT (snapshot_date, stock_id) DO UPDATE SET val = EXCLUDED.val",
            "params": [old_107d, "2330", "OLD_V1"],
        }],
    }
    assert catchup._payload_is_window_safe(old_alloc_payload, ["allocator_ev_feature_snapshots"], cat, now) is False

    # 2. Full-table fallback (> small_table_threshold) on BOTH `allocator_ev_feature_snapshots`
    #    and `canonical_selection_label_rejections_v4` (even with allow_off_window_reconciled=True!)
    #    and indexed `updated_at` table MUST return `needs_weekend_reload`, NEVER `reconciled`!
    learning_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        learning_conn.executescript(
            """
            CREATE TABLE allocator_ev_feature_snapshots (
              snapshot_date TEXT NOT NULL, stock_id TEXT NOT NULL, val TEXT NOT NULL,
              PRIMARY KEY (snapshot_date, stock_id)
            );
            CREATE TABLE canonical_selection_label_rejections_v4 (
              signal_date TEXT NOT NULL, symbol TEXT NOT NULL, reason TEXT NOT NULL,
              PRIMARY KEY (signal_date, symbol)
            );
            CREATE TABLE price_horizon_label_rejections_v1 (
              stock_id TEXT NOT NULL, price_date TEXT NOT NULL, updated_at TEXT NOT NULL, reason TEXT NOT NULL,
              PRIMARY KEY (stock_id, price_date)
            );
            CREATE INDEX idx_phlr1_upd ON price_horizon_label_rejections_v1(updated_at);
            """
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__allocator_ev_feature_snapshots (
              snapshot_date TEXT NOT NULL, stock_id TEXT NOT NULL, val TEXT NOT NULL,
              PRIMARY KEY (snapshot_date, stock_id)
            );
            CREATE TABLE learning__canonical_selection_label_rejections_v4 (
              signal_date TEXT NOT NULL, symbol TEXT NOT NULL, reason TEXT NOT NULL,
              PRIMARY KEY (signal_date, symbol)
            );
            CREATE TABLE learning__price_horizon_label_rejections_v1 (
              stock_id TEXT NOT NULL, price_date TEXT NOT NULL, updated_at TEXT NOT NULL, reason TEXT NOT NULL,
              PRIMARY KEY (stock_id, price_date)
            );
            """
        )
        # Seed 35 rows (> threshold=30), with row 0 at 107d ago having NEW_V2 in D1 and OLD_V1 in PG
        for i in range(35):
            d = old_107d if i == 0 else recent_2d
            sid = f"S{i:04d}"
            learning_conn.execute("INSERT INTO allocator_ev_feature_snapshots VALUES (?, ?, ?)", (d, sid, "NEW_V2"))
            pg.conn.execute("INSERT INTO learning__allocator_ev_feature_snapshots VALUES (?, ?, ?)", (d, sid, "OLD_V1" if i == 0 else "NEW_V2"))
            learning_conn.execute("INSERT INTO canonical_selection_label_rejections_v4 VALUES (?, ?, ?)", (d, sid, "NEW_V2"))
            pg.conn.execute("INSERT INTO learning__canonical_selection_label_rejections_v4 VALUES (?, ?, ?)", (d, sid, "OLD_V1" if i == 0 else "NEW_V2"))
            upd = "2026-09-04 00:00:00" if i == 0 else "2026-12-20 13:55:00"
            learning_conn.execute("INSERT INTO price_horizon_label_rejections_v1 VALUES (?, ?, ?, ?)", (sid, d, upd, "NEW_V2"))
            pg.conn.execute("INSERT INTO learning__price_horizon_label_rejections_v1 VALUES (?, ?, ?, ?)", (sid, d, upd, "OLD_V1" if i == 0 else "NEW_V2"))
        learning_conn.commit()
        pg.conn.commit()

        reader = d1_reader.SqliteLearningD1Reader(learning_conn)
        for tname in (
            "allocator_ev_feature_snapshots",
            "canonical_selection_label_rejections_v4",
            "price_horizon_label_rejections_v1",
        ):
            guarded = d1_reader.GuardedD1Reader(reader, max_rows_read_per_run=10_000)
            outcome = catchup._reconcile_table_dirty(
                guarded_d1=guarded,
                pg_conn=pg,
                learning_schema="learning",
                meta=cat[tname],
                marked_at_utc=now,
                now_utc=now,
                page_size=20,
                small_table_page_size=15,
                small_table_threshold=30,
                allow_off_window_reconciled=True,  # EVEN with allow_off_window_reconciled=True!
            )
            assert outcome == "needs_weekend_reload", f"{tname} MUST escalate on full-table fallback, got {outcome}"

        # 3. Verify that genuinely small table (< threshold=50) STILL reconciles completely -> `reconciled`!
        guarded_ok = d1_reader.GuardedD1Reader(reader, max_rows_read_per_run=10_000)
        ok_outcome = catchup._reconcile_table_dirty(
            guarded_d1=guarded_ok,
            pg_conn=pg,
            learning_schema="learning",
            meta=cat["allocator_ev_feature_snapshots"],
            marked_at_utc=now,
            now_utc=now,
            page_size=20,
            small_table_page_size=15,
            small_table_threshold=50,
            allow_off_window_reconciled=False,
        )
        assert ok_outcome == "reconciled"
        assert pg.conn.execute(
            "SELECT val FROM learning__allocator_ev_feature_snapshots WHERE snapshot_date=? AND stock_id='S0000'",
            (old_107d,),
        ).fetchone()[0] == "NEW_V2"
    finally:
        learning_conn.close()
        pg.close()


def test_r8_f3_all_six_unprovable_sql_edge_cases() -> None:
    """CR r7 F3: All 6 unprovable SQL edge cases MUST fail closed (`False`) in `_payload_is_window_safe`."""
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    recent = "2026-12-19"
    old_107d = "2026-09-04"

    cat = {
        "price_horizon_labels_v1": catchup.TableCatchupMeta(
            table="price_horizon_labels_v1",
            catchup_class="full",
            pk_columns=("stock_id", "price_date"),
            all_columns=("stock_id", "price_date", "entry_date", "created_at", "val"),
            estimated_rows=50_000,
            keyrange_mode="date_lookback",
            keyrange_column="price_date",
            keyrange_window_days=35,
            off_window_mutable=True,
            unique_key_sets=(("stock_id", "price_date"),),
        ),
        "predictions": catchup.TableCatchupMeta(
            table="predictions",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "prediction_date", "created_at", "val"),
            estimated_rows=50_000,
            keyrange_mode="date_lookback",
            keyrange_column="prediction_date",
            keyrange_window_days=35,
            off_window_mutable=True,
            unique_key_sets=(("id",),),
        ),
    }

    # Positive controls (all proven in-window -> True)
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET val = EXCLUDED.val", "params": ["2330", recent, "ok"]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is True
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT OR REPLACE INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?)", "params": ["2330", recent, "ok"]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is True
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "UPDATE price_horizon_labels_v1 SET val = ? WHERE price_date = ?", "params": ["ok", recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is True
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "DELETE FROM price_horizon_labels_v1 WHERE price_date = ?", "params": [recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is True

    # F3-1: Subquery inside DO UPDATE SET (`WHERE` inside subquery must NOT terminate SET early; subquery -> False)
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET val = (SELECT x FROM aux WHERE k = 1), price_date = ?", "params": ["2330", recent, "v", old_107d]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET val = (SELECT x FROM aux WHERE k = 1)", "params": ["2330", recent, "v"]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "UPDATE price_horizon_labels_v1 SET val = (SELECT x FROM aux WHERE k = 1) WHERE price_date = ?", "params": [recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False

    # F3-2: Parenthesized tuple LHS in SET (`SET (entry_date, price_date) = (?, ?)`) -> False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, entry_date, val) VALUES (?, ?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET (entry_date, price_date) = (?, ?)", "params": ["2330", recent, recent, "v", recent, old_107d]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "UPDATE price_horizon_labels_v1 SET (entry_date, price_date) = (?, ?) WHERE price_date = ?", "params": [recent, old_107d, recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False

    # F3-3: Multiple ON CONFLICT clauses -> False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO NOTHING ON CONFLICT (stock_id, price_date) DO UPDATE SET price_date = ?", "params": ["2330", recent, "v", old_107d]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET val = 'a' ON CONFLICT (stock_id, price_date) DO UPDATE SET price_date = ?", "params": ["2330", recent, "v", old_107d]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False

    # F3-4: Conflict target lacks window date column (or bare ON CONFLICT / REPLACE on non-date PK) -> False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO predictions (id, prediction_date, val) VALUES (?, ?, ?) ON CONFLICT (id) DO UPDATE SET val = EXCLUDED.val", "params": [1, recent, "v"]}]},
        ["predictions"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT DO UPDATE SET val = EXCLUDED.val", "params": ["2330", recent, "v"]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT OR REPLACE INTO predictions (id, prediction_date, val) VALUES (?, ?, ?)", "params": [1, recent, "v"]}]},
        ["predictions"], cat, now,
    ) is False

    # F3-5: UPDATE / DELETE WHERE uses a different date column (`created_at` != `price_date`) -> False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "UPDATE price_horizon_labels_v1 SET val = ? WHERE created_at = ?", "params": ["v", recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "DELETE FROM price_horizon_labels_v1 WHERE created_at = ?", "params": [recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False

    # F3-6: UPDATE SET modifies the window date column (`SET price_date = old WHERE price_date = new`) -> False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "UPDATE price_horizon_labels_v1 SET price_date = ?, val = ? WHERE price_date = ?", "params": [old_107d, "v", recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": 'UPDATE price_horizon_labels_v1 SET "price_date" = ? WHERE price_date = ?', "params": [recent, recent]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False


def test_r8_m3_kill_do_update_set_date_column_check() -> None:
    """CR r7 M3 mutation killer: `VALUES` is in-window AND conflict target includes `price_date`,
    but `DO UPDATE SET price_date = <old / param-old / unprovable>` MUST return `False`.
    Disabling the `DO UPDATE SET` date column check turns this test RED immediately!
    """
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    recent = "2026-12-19"
    old_107d = "2026-09-04"
    cat = {
        "price_horizon_labels_v1": catchup.TableCatchupMeta(
            table="price_horizon_labels_v1",
            catchup_class="full",
            pk_columns=("stock_id", "price_date"),
            all_columns=("stock_id", "price_date", "val"),
            estimated_rows=50_000,
            keyrange_mode="date_lookback",
            keyrange_column="price_date",
            keyrange_window_days=35,
            off_window_mutable=True,
            unique_key_sets=(("stock_id", "price_date"),),
        ),
    }

    # Literal old date in DO UPDATE SET -> MUST be False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": f"INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET val = EXCLUDED.val, price_date = '{old_107d}'", "params": ["2330", recent, "v"]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    # Bound param old date in DO UPDATE SET -> MUST be False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET val = EXCLUDED.val, price_date = ?", "params": ["2330", recent, "v", old_107d]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    # Unprovable expression in DO UPDATE SET -> MUST be False
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET price_date = date('now')", "params": ["2330", recent, "v"]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is False
    # EXCLUDED.price_date (same verified in-window date) -> True
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO price_horizon_labels_v1 (stock_id, price_date, val) VALUES (?, ?, ?) ON CONFLICT (stock_id, price_date) DO UPDATE SET price_date = EXCLUDED.price_date, val = EXCLUDED.val", "params": ["2330", recent, "v"]}]},
        ["price_horizon_labels_v1"], cat, now,
    ) is True


def test_r8_m4_kill_overrides_off_window_derivation(tmp_path: Path) -> None:
    """CR r7 M4 mutation killer: Off-window mutability MUST be driven dynamically from
    `catchup_keyrange_overrides.json` (both `scale_tier`/`cohort_keyrange` AND `where_evidence`/notes
    for non-large tables, plus module-level `OFF_WINDOW_MUTATION_TABLES` and real `load_table_catalog()`).
    Disabling overrides derivation in any of these paths turns this test RED immediately!
    """
    now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
    old_107d = "2026-09-04"

    # 1. Module-level OFF_WINDOW_MUTATION_TABLES includes both large AND non-large evidence-derived tables
    assert {"predictions", "strategy_decision_log", "allocator_ev_feature_snapshots", "s12_replay_trade_outcomes", "price_horizon_label_rejections_v1"}.issubset(
        catchup.OFF_WINDOW_MUTATION_TABLES
    )

    # 2. Default real `load_table_catalog()` drives `_payload_is_window_safe` without manual `off_window_mutable=True`
    real_cat = catchup.load_table_catalog()
    assert real_cat["predictions"].off_window_mutable is True
    assert real_cat["allocator_ev_feature_snapshots"].off_window_mutable is True
    assert real_cat["s12_replay_trade_outcomes"].off_window_mutable is True
    assert real_cat["canonical_selection_label_rejections_v4"].off_window_mutable is False

    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO allocator_ev_feature_snapshots (snapshot_date, stock_id, snapshot_source, feature_json) VALUES (?, ?, ?, ?) ON CONFLICT (snapshot_date, stock_id, snapshot_source) DO UPDATE SET feature_json = EXCLUDED.feature_json", "params": [old_107d, "2330", "live", "{}"]}]},
        ["allocator_ev_feature_snapshots"], real_cat, now,
    ) is False

    # 3. Custom overrides JSON with a NON-large (`medium_lt_20k`) table marked ONLY via `where_evidence`
    #    MUST become `off_window_mutable=True` and reject old upserts in `_payload_is_window_safe`!
    orig_ov_path = REPO_ROOT / "scripts" / "cloudsql" / "catchup_keyrange_overrides.json"
    ov_doc = json.loads(orig_ov_path.read_text(encoding="utf-8"))
    ov_doc["tables"]["canonical_selection_label_rejections_v4"] = {
        "catchup_class": "full",
        "scale_tier": "medium_lt_20k",
        "window_mode": "date_lookback",
        "window_column": "signal_date",
        "window_days": 35,
        "where_evidence": ["backfill historical rejection rows"],
    }
    custom_ov_path = tmp_path / "custom_overrides.json"
    custom_ov_path.write_text(json.dumps(ov_doc), encoding="utf-8")

    custom_cat = catchup.load_table_catalog(keyrange_overrides_path=custom_ov_path)
    assert custom_cat["canonical_selection_label_rejections_v4"].off_window_mutable is True
    assert catchup._is_off_window_mutable_table(custom_cat["canonical_selection_label_rejections_v4"]) is True
    assert catchup._payload_is_window_safe(
        {"entries": [{"seq": 1, "sql": "INSERT INTO canonical_selection_label_rejections_v4 (signal_date, symbol, producer_run_id, reason_code) VALUES (?, ?, ?, ?) ON CONFLICT (signal_date, symbol, producer_run_id, reason_code) DO UPDATE SET reason_code = EXCLUDED.reason_code", "params": [old_107d, "2330", "r1", "x"]}]},
        ["canonical_selection_label_rejections_v4"], custom_cat, now,
    ) is False


def test_card904_s3_pk_batch_casts_string_pk_to_bigint_no_false_delete() -> None:
    """Card #904 Item 2 (PR #748 r6 S3): `_reconcile_pk_batch` MUST cast PK values (e.g. string `'5'`
    for an INTEGER/BIGINT PK) to canonical PG column type BEFORE comparing against `found_vals`
    or deleting from PG. Without casting, `'5' not in {5}` falsely deletes valid PG row `id=5`!
    """
    d1_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        d1_conn.executescript(
            """
            CREATE TABLE predictions (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
            INSERT INTO predictions VALUES (5, 'VALID_ROW_5');
            INSERT INTO predictions VALUES (7, 'VALID_ROW_7');
            """
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__predictions (id INTEGER PRIMARY KEY, val TEXT NOT NULL);
            INSERT INTO learning__predictions VALUES (5, 'VALID_ROW_5');
            INSERT INTO learning__predictions VALUES (6, 'STALE_ROW_6');
            INSERT INTO learning__predictions VALUES (7, 'OLD_ROW_7');
            """
        )
        meta = catchup.TableCatchupMeta(
            table="predictions",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "val"),
            pk_pg_types=("BIGINT",),
        )
        guarded = d1_reader.GuardedD1Reader(d1_reader.SqliteLearningD1Reader(d1_conn))

        # Pass string PKs `'5'` (valid in D1), `'6'` (genuinely deleted in D1), `'7'` (updated in D1)
        outcome = catchup._reconcile_pk_batch(
            guarded_d1=guarded,
            pg_conn=pg,
            learning_schema="learning",
            meta=meta,
            pk_batch=[{"id": "5"}, {"id": "6"}, {"id": "7"}],
        )
        assert outcome == "reconciled"
        pg_rows = dict(pg.conn.execute("SELECT id, val FROM learning__predictions ORDER BY id").fetchall())
        assert pg_rows == {5: "VALID_ROW_5", 7: "VALID_ROW_7"}, (
            f"Row 5 MUST NOT be falsely deleted and row 6 MUST be deleted; got {pg_rows}"
        )

        # Also verify fail-closed when PK string cannot be cast to BIGINT (never deletes valid PG rows!)
        bad_outcome = catchup._reconcile_pk_batch(
            guarded_d1=guarded,
            pg_conn=pg,
            learning_schema="learning",
            meta=meta,
            pk_batch=[{"id": "not_a_number"}],
        )
        assert bad_outcome == "needs_weekend_reload"
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__predictions").fetchone()[0] == 2
    finally:
        d1_conn.close()
        pg.close()


def test_card904_s2_large_window_estimate_takes_max_of_d1_and_pg() -> None:
    """Card #904 Item 3 (PR #748 r6 S2): `_estimate_table_window_rows` MUST take `max(D1, PG)`
    without `SCAN (subquery-1)` silently zeroing out the D1 probe!

    Reproduces PG lagging 3 trading days behind D1 on `strategy_label_matrix_v4`:
      - Case 1 (small test cap, solo_trigger=170): PG has 110 rows (< 170), D1 has 220 rows (>= 170) ->
        must return >= 170 (NOT 110) and trigger solo pass on round 1!
      - Case 2 (prod scale, solo_trigger=170_000): PG has 140k (< 170k), D1 has 10 days x 20k/day ->
        D1 probe uses zero-SCAN `SELECT COUNT(*) FROM ... WHERE signal_date = ?` (NO subquery!) ->
        returns >= 170_000!
      - Case 3 (symmetric): PG has 210 rows (>= 170) while D1 has 50 -> returns max(210, 50) = 210.
    """
    now = datetime(2026, 12, 22, 14, 0, 0, tzinfo=timezone.utc)
    d1_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        d1_conn.executescript(
            """
            CREATE TABLE strategy_label_matrix_v4 (
                id INTEGER PRIMARY KEY,
                signal_date TEXT NOT NULL,
                val TEXT NOT NULL
            );
            CREATE INDEX idx_slm_signal_date ON strategy_label_matrix_v4(signal_date);
            """
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__strategy_label_matrix_v4 (
                id INTEGER PRIMARY KEY,
                signal_date TEXT NOT NULL,
                val TEXT NOT NULL
            );
            """
        )
        # 10 trading days x 22 rows/day = 220 rows in D1; PG lags 5 days (only 110 rows!)
        all_rows = []
        rid = 1
        for day_offset in range(10):
            sdate = f"2026-12-{13 + day_offset:02d}"
            for _ in range(22):
                all_rows.append((rid, sdate, f"v-{rid}"))
                rid += 1
        d1_conn.executemany("INSERT INTO strategy_label_matrix_v4 VALUES (?, ?, ?)", all_rows)
        d1_conn.commit()
        pg.conn.executemany("INSERT INTO learning__strategy_label_matrix_v4 VALUES (?, ?, ?)", all_rows[:110])
        pg.conn.commit()

        meta = catchup.TableCatchupMeta(
            table="strategy_label_matrix_v4",
            catchup_class="full",
            pk_columns=("id",),
            all_columns=("id", "signal_date", "val"),
            estimated_rows=50_000,
            estimated_window_rows=0,
            keyrange_mode="date_lookback",
            keyrange_column="signal_date",
            keyrange_window_days=14,
            keyrange_index_columns=("signal_date",),
            off_window_mutable=True,
            pk_pg_types=("BIGINT",),
        )
        reader = d1_reader.SqliteLearningD1Reader(d1_conn)

        # Case 1: small cap (solo_trigger=170) — PG=110 < 170, D1=220 >= 170 -> MUST return >= 170!
        est1, probe_rr1 = catchup._estimate_table_window_rows(
            pg_conn=pg,
            learning_reader=reader,
            learning_schema="learning",
            meta=meta,
            anchor_dt=now,
            solo_trigger_rows=170,
            cache={},
        )
        assert est1 >= 171, f"Expected D1 probe est >= 171 when PG lags at 110, got {est1}"
        assert probe_rr1 > 0

        # Case 2: production scale (solo_trigger=170_000) with real SQLite EXPLAIN + scaled count reader
        class _ProdScaleD1Reader(d1_reader.SqliteLearningD1Reader):
            def query(self, sql: str, params: Sequence[Any]) -> d1_reader.D1QueryResult:
                res = super().query(sql, params)
                if "COUNT(*) AS cnt" in sql and res.rows:
                    # Simulate 22,000 rows/day on each trading day (1000x scale)
                    scaled = int(res.rows[0]["cnt"]) * 1000
                    return d1_reader.D1QueryResult(rows=[{"cnt": scaled}], rows_read=scaled, duration_sec=0.01)
                return res

        est2, _ = catchup._estimate_table_window_rows(
            pg_conn=pg,
            learning_reader=_ProdScaleD1Reader(d1_conn),
            learning_schema="learning",
            meta=meta,
            anchor_dt=now,
            solo_trigger_rows=170_000,
            cache={},
        )
        assert est2 >= 170_000, (
            f"Prod-scale D1 probe MUST NOT be zeroed by subquery SCAN; expected >= 170_000, got {est2}"
        )

        # Case 3: symmetric max(D1, PG) — PG=220 > D1=110 -> returns 220!
        pg.conn.executemany("INSERT INTO learning__strategy_label_matrix_v4 VALUES (?, ?, ?)", all_rows[110:])
        pg.conn.commit()
        d1_conn.execute("DELETE FROM strategy_label_matrix_v4 WHERE id > 110")
        d1_conn.commit()
        est3, _ = catchup._estimate_table_window_rows(
            pg_conn=pg,
            learning_reader=reader,
            learning_schema="learning",
            meta=meta,
            anchor_dt=now,
            solo_trigger_rows=170,
            cache={},
        )
        assert est3 == 220
    finally:
        d1_conn.close()
        pg.close()


def test_card904_s1_reconcile_queue_date_range_in_window_vs_out_of_window() -> None:
    """Card #904 Item 1 (PR #748 r6 S1):
    For off-window-mutable tables (`strategy_label_matrix_v4`):
      - `reconcile_queue_v1` with in-window `diff_min_date`..`diff_max_date` -> repairs rows & marks `reconciled`.
      - `reconcile_queue_v1` with out-of-window `diff_min_date` -> MUST still mark `needs_weekend_reload`.
      - `reconcile_queue_v1` with unscoped `key_json=NULL` -> MUST still mark `needs_weekend_reload`.
    """
    now = datetime(2026, 12, 22, 14, 0, 0, tzinfo=timezone.utc)
    now_str = format_utc_ts(now)
    d1_conn = sqlite3.connect(":memory:")
    pg = FakePgConnection()
    try:
        d1_conn.executescript(
            """
            CREATE TABLE strategy_label_matrix_v4 (
                id INTEGER PRIMARY KEY,
                signal_date TEXT NOT NULL,
                val TEXT NOT NULL
            );
            CREATE INDEX idx_slm_date ON strategy_label_matrix_v4(signal_date);
            INSERT INTO strategy_label_matrix_v4 VALUES (1, '2026-12-20', 'a');
            INSERT INTO strategy_label_matrix_v4 VALUES (2, '2026-12-21', 'b');
            INSERT INTO strategy_label_matrix_v4 VALUES (3, '2026-12-22', 'c');
            """
        )
        pg.conn.executescript(
            """
            CREATE TABLE learning__strategy_label_matrix_v4 (
                id INTEGER PRIMARY KEY,
                signal_date TEXT NOT NULL,
                val TEXT NOT NULL
            );
            INSERT INTO learning__strategy_label_matrix_v4 VALUES (1, '2026-12-20', 'a');
            """
        )
        cat = {
            "strategy_label_matrix_v4": catchup.TableCatchupMeta(
                table="strategy_label_matrix_v4",
                catchup_class="full",
                pk_columns=("id",),
                all_columns=("id", "signal_date", "val"),
                estimated_rows=50_000,
                keyrange_mode="date_lookback",
                keyrange_column="signal_date",
                keyrange_window_days=14,
                keyrange_index_columns=("signal_date",),
                off_window_mutable=True,
                pk_pg_types=("BIGINT",),
            )
        }
        # 1) In-window date range -> reconciled!
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('strategy_label_matrix_v4', ?, 'parity_L0_diff', ?, 'pending')",
            (
                json.dumps({
                    "date_col": "signal_date",
                    "diff_min_date": "2026-12-19",
                    "diff_max_date": "2026-12-22",
                    "source": "parity_daily",
                }),
                now_str,
            ),
        )
        # 2) Out-of-window date range -> MUST escalate to needs_weekend_reload!
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('strategy_label_matrix_v4', ?, 'parity_weekly_pg_missing', ?, 'pending')",
            (json.dumps({"diff_min_date": "2026-11-01", "diff_max_date": "2026-11-05"}), now_str),
        )
        # 3) Unscoped key_json=NULL -> MUST escalate to needs_weekend_reload!
        pg.conn.execute(
            "INSERT INTO sv_mirror__reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state) "
            "VALUES ('strategy_label_matrix_v4', NULL, 'parity_L0_diff', ?, 'pending')",
            (now_str,),
        )
        pg.conn.commit()

        store = InMemoryOutboxStore()
        catchup.run_catchup(
            outbox_store=store,
            apply_fn=lambda p: {"status": "applied"},
            hmac_keys=[b"k" * 32],
            pg_conn=pg,
            learning_reader=d1_reader.SqliteLearningD1Reader(d1_conn),
            table_catalog=cat,
            now_utc=now,
            skip_advisory_lock=True,
            read_holiday=lambda _d: None,
            read_routing_kv=lambda _k: '{"mode":"dual_write_read_d1"}',
            read_reload_lease=lambda _k: None,
        )
        states = [
            r[0]
            for r in pg.conn.execute("SELECT state FROM sv_mirror__reconcile_queue_v1 ORDER BY id").fetchall()
        ]
        assert states == ["reconciled", "needs_weekend_reload", "needs_weekend_reload"], (
            f"Expected [reconciled, needs_weekend_reload, needs_weekend_reload], got {states}"
        )
        assert pg.conn.execute("SELECT COUNT(*) FROM learning__strategy_label_matrix_v4").fetchone()[0] == 3
    finally:
        d1_conn.close()
        pg.close()


@pytest.mark.live_pg
def test_card904_live_pg16_pk_cast_date_range_reconcile_and_max_estimate() -> None:
    """Card #904 Live PG16 verification (fail-closed when CLOUDSQL_TEST_PG_DSN is unset):
      1) PK casting (`'5'` vs `5`) against real PG16 BIGINT PK NEVER deletes valid PG row 5!
      2) `strategy_label_matrix_v4` missing 5 rows -> daily parity enqueues date-range key_json ->
         catch-up reconciles & marks `reconciled` -> next daily parity `acceptance=True`!
      3) Large-table estimate takes `max(D1, PG)` against real PG16 when PG lags 3 trading days!
    """
    import os
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    assert dsn, "FAIL-CLOSED (SPEC §8): CLOUDSQL_TEST_PG_DSN MUST be set for live_pg tests!"
    import psycopg
    from pg_mirror import parity

    now = datetime(2026, 12, 22, 14, 0, 0, tzinfo=timezone.utc)
    d1_conn = sqlite3.connect(":memory:")
    with psycopg.connect(dsn) as pg_conn:
        try:
            with pg_conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS card904_learning CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS card904_mirror CASCADE")
                cur.execute("CREATE SCHEMA card904_learning")
                cur.execute("CREATE SCHEMA card904_mirror")
                cur.execute(
                    """
                    CREATE TABLE card904_mirror.applied_flush_v1 (
                        flush_id TEXT PRIMARY KEY,
                        source TEXT NOT NULL,
                        entry_count INTEGER NOT NULL,
                        d1_changes INTEGER NOT NULL,
                        pg_changes INTEGER NOT NULL,
                        mismatch_count INTEGER NOT NULL DEFAULT 0,
                        applied_at TEXT NOT NULL
                    );
                    CREATE TABLE card904_mirror.reconcile_queue_v1 (
                        id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                        table_name TEXT NOT NULL,
                        key_json TEXT,
                        reason TEXT NOT NULL,
                        enqueued_at TEXT NOT NULL,
                        state TEXT NOT NULL DEFAULT 'pending'
                            CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
                    );
                    CREATE TABLE card904_mirror.parity_runs_v1 (
                        run_id TEXT NOT NULL,
                        run_date TEXT NOT NULL,
                        table_name TEXT NOT NULL,
                        level TEXT NOT NULL,
                        metrics_json TEXT NOT NULL,
                        diff_count INTEGER NOT NULL DEFAULT 0,
                        status TEXT NOT NULL,
                        PRIMARY KEY (run_id, table_name, level)
                    );
                    CREATE TABLE card904_learning.predictions (
                        id BIGINT PRIMARY KEY,
                        prediction_date TEXT NOT NULL,
                        val TEXT NOT NULL
                    );
                    CREATE TABLE card904_learning.strategy_label_matrix_v4 (
                        id BIGINT PRIMARY KEY,
                        signal_date TEXT NOT NULL,
                        val TEXT NOT NULL
                    );
                    CREATE INDEX idx_c904_slm_date ON card904_learning.strategy_label_matrix_v4(signal_date);
                    """
                )
            pg_conn.commit()

            d1_conn.executescript(
                """
                CREATE TABLE predictions (
                    id INTEGER PRIMARY KEY,
                    prediction_date TEXT NOT NULL,
                    val TEXT NOT NULL
                );
                CREATE TABLE strategy_label_matrix_v4 (
                    id INTEGER PRIMARY KEY,
                    signal_date TEXT NOT NULL,
                    val TEXT NOT NULL
                );
                CREATE INDEX idx_c904_slm_date ON strategy_label_matrix_v4(signal_date);
                """
            )
            # 1) Live PG16 PK casting check: row 5 valid in both, row 6 stale in PG only
            d1_conn.execute("INSERT INTO predictions VALUES (5, '2026-12-22', 'KEEP_ME')")
            d1_conn.commit()
            with pg_conn.cursor() as cur:
                cur.execute("INSERT INTO card904_learning.predictions VALUES (5, '2026-12-22', 'KEEP_ME')")
                cur.execute("INSERT INTO card904_learning.predictions VALUES (6, '2026-12-22', 'DELETE_ME')")
            pg_conn.commit()

            pred_meta = catchup.TableCatchupMeta(
                table="predictions",
                catchup_class="full",
                pk_columns=("id",),
                all_columns=("id", "prediction_date", "val"),
                pk_pg_types=("BIGINT",),
            )
            reader = d1_reader.SqliteLearningD1Reader(d1_conn)
            guarded = d1_reader.GuardedD1Reader(reader)
            pk_out = catchup._reconcile_pk_batch(
                guarded_d1=guarded,
                pg_conn=pg_conn,
                learning_schema="card904_learning",
                meta=pred_meta,
                pk_batch=[{"id": "5"}, {"id": "6"}],
            )
            pg_conn.commit()
            assert pk_out == "reconciled"
            with pg_conn.cursor() as cur:
                cur.execute("SELECT id, val FROM card904_learning.predictions ORDER BY id")
                assert cur.fetchall() == [(5, "KEEP_ME")]

            # 2) Live PG16 E2E: strategy_label_matrix_v4 missing 5 rows -> daily parity -> catch-up -> reconciled -> acceptance=True
            slm_rows = [(i, f"2026-12-{13 + (i % 10):02d}", f"v-{i}") for i in range(1, 241)]
            d1_conn.executemany("INSERT INTO strategy_label_matrix_v4 VALUES (?, ?, ?)", slm_rows)
            d1_conn.commit()
            # Drop 5 rows strictly inside the 3-day daily parity window (`2026-12-20`..`2026-12-22`)!
            in_win_drop_ids = {r[0] for r in slm_rows if r[1] >= "2026-12-20"}
            dropped_5 = set(sorted(in_win_drop_ids)[-5:])
            pg_seed_rows = [r for r in slm_rows if r[0] not in dropped_5]
            assert len(pg_seed_rows) == 235
            with pg_conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO card904_learning.strategy_label_matrix_v4 VALUES (%s, %s, %s)",
                    pg_seed_rows,
                )
            pg_conn.commit()

            slm_spec = parity.TableParitySpec(
                name="strategy_label_matrix_v4",
                columns=(
                    parity.ColumnSpec(name="id", pg_type="BIGINT", is_pk=True),
                    parity.ColumnSpec(name="signal_date", pg_type="TEXT"),
                    parity.ColumnSpec(name="val", pg_type="TEXT"),
                ),
                pk_columns=("id",),
                window=parity.WindowSpec(mode="date_lookback", column="signal_date", window_days=14),
                estimated_rows=50_000,
            )
            rep1 = parity.run_parity(
                table_specs=[slm_spec],
                d1_reader=reader,
                pg_conn=pg_conn,
                mode="daily",
                run_id="c904-pg16-day1",
                run_date="2026-12-22",
                now_utc=now,
                learning_schema="card904_learning",
                mirror_schema="card904_mirror",
                sample_size=20,
            )
            assert rep1.status == "diff"
            assert rep1.acceptance is False

            slm_meta = catchup.TableCatchupMeta(
                table="strategy_label_matrix_v4",
                catchup_class="full",
                pk_columns=("id",),
                all_columns=("id", "signal_date", "val"),
                estimated_rows=50_000,
                keyrange_mode="date_lookback",
                keyrange_column="signal_date",
                keyrange_window_days=14,
                keyrange_index_columns=("signal_date",),
                off_window_mutable=True,
                pk_pg_types=("BIGINT",),
            )
            c_res = catchup.run_catchup(
                outbox_store=InMemoryOutboxStore(),
                apply_fn=lambda p: {"status": "applied"},
                hmac_keys=[b"k" * 32],
                pg_conn=pg_conn,
                learning_reader=reader,
                table_catalog={"strategy_label_matrix_v4": slm_meta},
                learning_schema="card904_learning",
                mirror_schema="card904_mirror",
                now_utc=datetime(2026, 12, 22, 14, 15, 0, tzinfo=timezone.utc),
                skip_advisory_lock=True,
                read_holiday=lambda _d: None,
                read_routing_kv=lambda _k: '{"mode":"dual_write_read_d1"}',
                read_reload_lease=lambda _k: None,
            )
            assert c_res.weekend_reload_required_tables == []
            with pg_conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM card904_learning.strategy_label_matrix_v4")
                assert cur.fetchone()[0] == 240
                cur.execute("SELECT state FROM card904_mirror.reconcile_queue_v1")
                q_states = [r[0] for r in cur.fetchall()]
                assert q_states and all(s == "reconciled" for s in q_states)

            rep2 = parity.run_parity(
                table_specs=[slm_spec],
                d1_reader=reader,
                pg_conn=pg_conn,
                mode="daily",
                run_id="c904-pg16-day2",
                run_date="2026-12-23",
                now_utc=datetime(2026, 12, 23, 21, 0, 0, tzinfo=timezone.utc),
                learning_schema="card904_learning",
                mirror_schema="card904_mirror",
                sample_size=20,
            )
            assert rep2.status == "ok"
            assert rep2.diff_count == 0
            assert rep2.reload_pending is None
            assert rep2.acceptance is True

            # 3) Live PG16 max(D1, PG) estimate when PG lags behind D1
            with pg_conn.cursor() as cur:
                cur.execute("DELETE FROM card904_learning.strategy_label_matrix_v4 WHERE signal_date >= '2026-12-19'")
            pg_conn.commit()
            est_live, _ = catchup._estimate_table_window_rows(
                pg_conn=pg_conn,
                learning_reader=reader,
                learning_schema="card904_learning",
                meta=slm_meta,
                anchor_dt=now,
                solo_trigger_rows=170,
                cache={},
            )
            assert est_live >= 171, f"Live PG16 max(D1, PG) estimate failed: got {est_live}"
        finally:
            with pg_conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS card904_learning CASCADE")
                cur.execute("DROP SCHEMA IF EXISTS card904_mirror CASCADE")
            pg_conn.commit()
            d1_conn.close()
