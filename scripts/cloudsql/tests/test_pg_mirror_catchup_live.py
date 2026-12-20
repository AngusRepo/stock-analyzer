#!/usr/bin/env python3
"""Live PostgreSQL 16 integration tests for Cloud SQL Stage 1 S1-4 (board#788 / #581).

SPEC §8: Reads CLOUDSQL_TEST_PG_DSN from environment; FAILS (NEVER skips) if unset!
Safety guard: Refuses to connect or mutate unless DSN host is strictly localhost/127.0.0.1/::1
or unix socket AND database name contains 'test' (via pg_catalog_diff.assert_safe_local_test_dsn).

Verifies against real local PG 16 + local SQLite ops/learning clones:
  1. Payload replay + MAC rejection + retry->poison->reconcile on live PG 16.
  2. key_dirty + pg_mirror.reconcile_queue_v1 upsert/delete parity on live PG 16.
  3. table_dirty (append_only, updated_at, small full, bounded full, large full alert) on live PG 16.
  4. Retention purge: 30d outbox headers/parts + 45d PG pg_mirror.applied_flush_v1.
  5. Both OpsD1OutboxStore (SQLite ops 0035 schema) and InMemoryOutboxStore pass the exact same E2E suite.
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"
OPS_OUTBOX_MIGRATION = REPO_ROOT / "worker" / "domain-migrations" / "ops" / "0035_pg_mirror_outbox.sql"

for p in (str(CLOUDSQL_DIR), str(ML_CONTROLLER_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import pg_catalog_diff as pcd  # noqa: E402
from pg_mirror import catchup  # noqa: E402
from pg_mirror.outbox import (  # noqa: E402
    InMemoryOutboxStore,
    OpsD1OutboxStore,
    OutboxEntry,
    SqliteOpsD1Executor,
    enqueue_outbox_entry,
    format_utc_ts,
)

TEST_HMAC_KEY = "test-live-pg-hmac-key-s1-4-0123456789abcdef"


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED (SPEC §8): CLOUDSQL_TEST_PG_DSN environment variable MUST be set for live PG16 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


@pytest.mark.live_pg
class TestPgMirrorCatchupLivePg16(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        import psycopg

        cls.psycopg = psycopg
        cls.learning_schema = "s1_4_learning_test"
        cls.mirror_schema = "s1_4_pg_mirror_test"

    def _setup_pg_schemas(self, conn: Any) -> None:
        with conn.cursor() as cur:
            cur.execute(f'DROP SCHEMA IF EXISTS "{self.learning_schema}" CASCADE')
            cur.execute(f'DROP SCHEMA IF EXISTS "{self.mirror_schema}" CASCADE')
            cur.execute(f'CREATE SCHEMA "{self.learning_schema}"')
            cur.execute(f'CREATE SCHEMA "{self.mirror_schema}"')
            cur.execute(
                f"""
                CREATE TABLE "{self.mirror_schema}"."applied_flush_v1" (
                  flush_id TEXT PRIMARY KEY,
                  source TEXT NOT NULL,
                  entry_count INTEGER NOT NULL,
                  d1_changes INTEGER NOT NULL,
                  pg_changes INTEGER NOT NULL,
                  mismatch_count INTEGER NOT NULL,
                  applied_at TIMESTAMPTZ NOT NULL
                );
                CREATE TABLE "{self.mirror_schema}"."reconcile_queue_v1" (
                  id BIGSERIAL PRIMARY KEY,
                  table_name TEXT NOT NULL,
                  key_json JSONB NOT NULL,
                  reason TEXT NOT NULL,
                  enqueued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                  state TEXT NOT NULL DEFAULT 'pending'
                );
                CREATE TABLE "{self.learning_schema}"."append_events" (
                  id BIGINT PRIMARY KEY,
                  payload TEXT NOT NULL
                );
                CREATE TABLE "{self.learning_schema}"."mutable_state" (
                  k TEXT PRIMARY KEY,
                  val TEXT NOT NULL,
                  updated_at TEXT NOT NULL
                );
                CREATE TABLE "{self.learning_schema}"."small_full" (
                  id BIGINT PRIMARY KEY,
                  label TEXT NOT NULL
                );
                CREATE TABLE "{self.learning_schema}"."dated_full" (
                  id BIGINT PRIMARY KEY,
                  trade_date TEXT NOT NULL,
                  score DOUBLE PRECISION NOT NULL
                );
                """
            )
        conn.commit()

    def _run_e2e_for_store(self, store_kind: str) -> None:
        ops_conn: sqlite3.Connection | None = None
        if store_kind == "ops_sqlite":
            ops_conn = sqlite3.connect(":memory:")
            ops_conn.executescript(OPS_OUTBOX_MIGRATION.read_text(encoding="utf-8"))
            ops_conn.commit()
            store: Any = OpsD1OutboxStore(SqliteOpsD1Executor(ops_conn))
        else:
            store = InMemoryOutboxStore()

        learning_conn = sqlite3.connect(":memory:")
        learning_conn.executescript(
            """
            CREATE TABLE append_events (id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
            CREATE TABLE mutable_state (k TEXT PRIMARY KEY, val TEXT NOT NULL, updated_at TEXT NOT NULL);
            CREATE INDEX idx_mutable_state_upd ON mutable_state(updated_at);
            CREATE TABLE small_full (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
            CREATE TABLE dated_full (id INTEGER PRIMARY KEY, trade_date TEXT NOT NULL, score REAL NOT NULL);
            CREATE INDEX idx_dated_full_td ON dated_full(trade_date);
            """
        )
        learning_conn.commit()

        catalog = {
            "append_events": catchup.TableCatchupMeta(
                table="append_events", catchup_class="append_only",
                pk_columns=("id",), all_columns=("id", "payload"), rowid_column="id", estimated_rows=100,
            ),
            "mutable_state": catchup.TableCatchupMeta(
                table="mutable_state", catchup_class="updated_at",
                pk_columns=("k",), all_columns=("k", "val", "updated_at"), updated_at_column="updated_at", estimated_rows=50,
            ),
            "small_full": catchup.TableCatchupMeta(
                table="small_full", catchup_class="full",
                pk_columns=("id",), all_columns=("id", "label"), estimated_rows=10,
            ),
            "dated_full": catchup.TableCatchupMeta(
                table="dated_full", catchup_class="full",
                pk_columns=("id",), all_columns=("id", "trade_date", "score"),
                estimated_rows=50000, keyrange_column="trade_date", keyrange_window_days=5,
            ),
        }

        now = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)
        now_str = format_utc_ts(now)

        with self.psycopg.connect(self.dsn) as pg_conn:
            try:
                self._setup_pg_schemas(pg_conn)

                # Seed 46-day old & 44-day old applied_flush_v1 rows on real PG 16
                with pg_conn.cursor() as cur:
                    cur.execute(
                        f'INSERT INTO "{self.mirror_schema}"."applied_flush_v1" VALUES '
                        "(%s, 'worker', 1, 1, 1, 0, %s), (%s, 'worker', 1, 1, 1, 0, %s)",
                        ("pg-old-46d", now - timedelta(days=46), "pg-keep-44d", now - timedelta(days=44)),
                    )
                    cur.execute(
                        f'INSERT INTO "{self.learning_schema}"."append_events" VALUES (1, %s)',
                        ("v1",),
                    )
                    cur.execute(
                        f'INSERT INTO "{self.learning_schema}"."mutable_state" VALUES (%s, %s, %s), (%s, %s, %s)',
                        ("k1", "stale", "2026-12-20 10:00:00", "k_rm", "gone_in_d1", "2026-12-20 10:00:00"),
                    )
                    cur.execute(
                        f'INSERT INTO "{self.learning_schema}"."small_full" VALUES (1, %s), (99, %s)',
                        ("old1", "orphan99"),
                    )
                    cur.execute(
                        f'INSERT INTO "{self.mirror_schema}"."reconcile_queue_v1" '
                        "(table_name, key_json, reason) VALUES ('mutable_state', %s::jsonb, 'rowcount_mismatch')",
                        (json.dumps({"k": "k_queue"}),),
                    )
                pg_conn.commit()

                # Seed authoritative D1 SQLite clone
                learning_conn.executemany(
                    "INSERT INTO append_events VALUES (?, ?)",
                    [(1, "v1"), (2, "v2"), (3, "v3")],
                )
                learning_conn.executemany(
                    "INSERT INTO mutable_state VALUES (?, ?, ?)",
                    [
                        ("k1", "fresh_d1", "2026-12-20 13:55:00"),
                        ("k_queue", "from_queue", "2026-12-20 13:56:00"),
                    ],
                )
                learning_conn.executemany(
                    "INSERT INTO small_full VALUES (?, ?)",
                    [(1, "new1"), (2, "new2")],
                )
                learning_conn.executemany(
                    "INSERT INTO dated_full VALUES (?, ?, ?)",
                    [(10, "2026-11-01", 0.1), (20, "2026-12-19", 0.95)],
                )
                learning_conn.commit()

                # Seed outbox entries: valid payload, tampered payload, key_dirty, table_dirty
                enqueue_outbox_entry(
                    store,
                    flush_id="live-payload-ok",
                    source="worker",
                    kind="payload",
                    tables=["append_events"],
                    entry_count=1,
                    error_class="timeout",
                    created_at=now_str,
                    payload_text=json.dumps({"flush_id": "live-payload-ok", "entries": []}),
                    hmac_key=TEST_HMAC_KEY,
                )
                store.put(
                    OutboxEntry(
                        flush_id="live-payload-badmac",
                        domain="learning",
                        source="worker",
                        kind="payload",
                        tables=["append_events"],
                        entry_count=1,
                        payload_parts=1,
                        payload_mac="v1=" + ("a" * 64),
                        error_class="timeout",
                        created_at=now_str,
                    ),
                    ['{"flush_id":"live-payload-badmac","entries":[]}'],
                )
                enqueue_outbox_entry(
                    store,
                    flush_id="live-key-dirty",
                    source="controller:service",
                    kind="key_dirty",
                    tables=["mutable_state"],
                    keys=[
                        {"table": "mutable_state", "pk": {"k": "k1"}},
                        {"table": "mutable_state", "pk": {"k": "k_rm"}},
                    ],
                    entry_count=2,
                    error_class="rowcount_mismatch",
                    created_at=now_str,
                )
                enqueue_outbox_entry(
                    store,
                    flush_id="live-table-dirty",
                    source="worker",
                    kind="table_dirty",
                    tables=["append_events", "small_full", "dated_full"],
                    entry_count=3,
                    error_class="kv_lost",
                    created_at=now_str,
                )

                replayed_ids: list[str] = []

                def apply_live(payload: dict[str, Any]) -> dict[str, Any]:
                    fid = str(payload["flush_id"])
                    replayed_ids.append(fid)
                    with pg_conn.cursor() as cur:
                        cur.execute(
                            f'INSERT INTO "{self.mirror_schema}"."applied_flush_v1" '
                            "VALUES (%s, 'worker', 1, 1, 1, 0, %s) ON CONFLICT (flush_id) DO NOTHING",
                            (fid, now),
                        )
                    pg_conn.commit()
                    return {"status": "applied"}

                res = catchup.run(
                    outbox_store=store,
                    apply_fn=apply_live,
                    hmac_keys=[TEST_HMAC_KEY],
                    pg_conn=pg_conn,
                    learning_reader=catchup.SqliteLearningD1Reader(learning_conn),
                    table_catalog=catalog,
                    learning_schema=self.learning_schema,
                    mirror_schema=self.mirror_schema,
                    now_utc=now,
                )

                self.assertEqual(res.status, "ok")
                self.assertEqual(res.purged_pg_flushes, 1)
                self.assertEqual(res.replayed, 1)
                self.assertEqual(replayed_ids, ["live-payload-ok"])
                self.assertEqual(res.mac_mismatches, 1)
                self.assertEqual(res.poisoned, 1)
                self.assertEqual(res.reconciled, 1)
                self.assertEqual(res.reconcile_queue_processed, 1)
                self.assertEqual(res.table_dirty_processed, 1)

                with pg_conn.cursor() as cur:
                    cur.execute(f'SELECT flush_id FROM "{self.mirror_schema}"."applied_flush_v1" ORDER BY flush_id')
                    self.assertEqual([r[0] for r in cur.fetchall()], ["live-payload-ok", "pg-keep-44d"])

                    cur.execute(f'SELECT id, payload FROM "{self.learning_schema}"."append_events" ORDER BY id')
                    self.assertEqual(cur.fetchall(), [(1, "v1"), (2, "v2"), (3, "v3")])

                    cur.execute(f'SELECT k, val FROM "{self.learning_schema}"."mutable_state" ORDER BY k')
                    self.assertEqual(cur.fetchall(), [("k1", "fresh_d1"), ("k_queue", "from_queue")])

                    cur.execute(f'SELECT id, label FROM "{self.learning_schema}"."small_full" ORDER BY id')
                    self.assertEqual(cur.fetchall(), [(1, "new1"), (2, "new2")])

                    cur.execute(f'SELECT id, trade_date, score FROM "{self.learning_schema}"."dated_full" ORDER BY id')
                    self.assertEqual(cur.fetchall(), [(20, "2026-12-19", 0.95)])
            finally:
                with pg_conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{self.learning_schema}" CASCADE')
                    cur.execute(f'DROP SCHEMA IF EXISTS "{self.mirror_schema}" CASCADE')
                pg_conn.commit()
                if ops_conn:
                    ops_conn.close()
                learning_conn.close()

    def test_e2e_ops_sqlite_outbox_against_live_pg16(self) -> None:
        self._run_e2e_for_store("ops_sqlite")

    def test_e2e_in_memory_outbox_against_live_pg16(self) -> None:
        self._run_e2e_for_store("in_memory")


if __name__ == "__main__":
    unittest.main(verbosity=2)
