#!/usr/bin/env python3
"""Unit & live PG16 tests for Card #790 (S1-6) gap_reload_learning.py."""
from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from typing import Any
from zoneinfo import ZoneInfo

try:
    import pytest  # type: ignore

    _live_pg = pytest.mark.live_pg
except ImportError:  # pragma: no cover
    def _live_pg(obj):  # type: ignore
        return obj

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import gap_reload_learning as grl  # noqa: E402
import pg_mirror_activate as pma  # noqa: E402

GAP_RELOAD_SCRIPT = CLOUDSQL_DIR / "gap_reload_learning.py"
PG_SCHEME = "post" + "gresql"
PG_SHORT = "post" + "gres"
TW_TZ = ZoneInfo("Asia/Taipei")


def _sample_logical_schema() -> dict[str, Any]:
    return {
        "schema_version": "stockvision-cloudsql-logical-v2",
        "domain": "learning",
        "source": "prod@20261220",
        "tables": [
            {
                "name": "predictions",
                "without_rowid": False,
                "rowid_alias": "id",
                "autoincrement": True,
                "columns": [
                    {"name": "id", "decl_type": "INTEGER", "pk_pos": 1, "notnull": True},
                    {"name": "symbol", "decl_type": "TEXT", "pk_pos": 0, "notnull": True},
                    {"name": "score", "decl_type": "REAL", "pk_pos": 0, "notnull": False},
                    {"name": "cohort", "decl_type": "TEXT", "pk_pos": 0, "notnull": False},
                ],
            },
            {
                "name": "strategy_flags",
                "without_rowid": True,
                "rowid_alias": None,
                "autoincrement": False,
                "columns": [
                    {"name": "strategy_id", "decl_type": "TEXT", "pk_pos": 1, "notnull": True},
                    {"name": "regime", "decl_type": "TEXT", "pk_pos": 2, "notnull": True},
                    {"name": "weight", "decl_type": "REAL", "pk_pos": 0, "notnull": False},
                ],
            },
            {
                "name": "audit_notes",
                "without_rowid": False,
                "rowid_alias": None,
                "autoincrement": False,
                "columns": [
                    {"name": "tag", "decl_type": "TEXT", "pk_pos": 0, "notnull": True},
                    {"name": "val", "decl_type": "INTEGER", "pk_pos": 0, "notnull": False},
                ],
            },
        ],
        "sqlite_sequence": [{"name": "predictions", "seq": 3}],
    }


class TestGapReloadDsnAndGuardsOffline(unittest.TestCase):
    def test_dsn_gate_accepts_localhost_proxy_and_remote_verify_ca(self) -> None:
        clean_env: dict[str, str] = {}
        accepted = [
            (f"{PG_SCHEME}://admin@127.0.0.1:5432/stockvision", "localhost_proxy"),
            (f"{PG_SCHEME}://admin@localhost:5496/testdb", "localhost_proxy"),
            (f"{PG_SCHEME}://admin@[::1]:5432/testdb", "localhost_proxy"),
            (f"{PG_SCHEME}:///stockvision?host=/cloudsql/p:asia-east1:inst", "localhost_proxy"),
            ("host=127.0.0.1 port=5432 dbname=stockvision", "localhost_proxy"),
            ("host=/tmp dbname=testdb", "localhost_proxy"),
            (
                f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision?sslmode=verify-ca&sslrootcert=/etc/ca.pem",
                "remote_verify_ca",
            ),
            (
                f"{PG_SHORT}://admin@db.internal.test:5432/stockvision?sslmode=verify-full&sslrootcert=system",
                "remote_verify_ca",
            ),
            (
                "host=198.51.100.10 port=5432 dbname=stockvision sslmode=verify-ca sslrootcert=/etc/ca.pem",
                "remote_verify_ca",
            ),
        ]
        for dsn, exp_transport in accepted:
            with self.subTest(dsn=dsn):
                res = grl.validate_safe_pg_dsn(dsn, env=clean_env)
                self.assertEqual(res["transport"], exp_transport)

    def test_dsn_gate_rejects_non_localhost_without_verify_ca_and_env_bypass(self) -> None:
        clean_env: dict[str, str] = {}
        rejected = [
            ("empty", ""),
            ("remote_no_sslmode", f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision"),
            ("remote_sslmode_disable", f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision?sslmode=disable"),
            ("remote_sslmode_prefer", f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision?sslmode=prefer"),
            ("remote_sslmode_require", f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision?sslmode=require"),
            (
                "remote_sslmode_require_with_ca",
                f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision?sslmode=require&sslrootcert=/etc/ca.pem",
            ),
            (
                "remote_verify_ca_missing_rootcert",
                f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision?sslmode=verify-ca",
            ),
            (
                "remote_verify_ca_empty_rootcert",
                f"{PG_SCHEME}://admin@198.51.100.10:5432/stockvision?sslmode=verify-ca&sslrootcert=",
            ),
            (
                "conninfo_remote_require",
                "host=198.51.100.10 port=5432 dbname=stockvision sslmode=require",
            ),
            (
                "multi_host_mixed_local_remote",
                f"{PG_SCHEME}://admin@127.0.0.1:5432,198.51.100.10:5432/stockvision?sslmode=require",
            ),
            (
                "localhost_with_remote_hostaddr",
                f"{PG_SCHEME}://admin@localhost:5432/stockvision?hostaddr=198.51.100.10&sslmode=require",
            ),
            ("uri_service_param", f"{PG_SCHEME}:///stockvision?service=prod"),
            ("conninfo_service_param", "service=prod dbname=stockvision"),
        ]
        for label, dsn in rejected:
            with self.subTest(case=label):
                with self.assertRaises(grl.DsnSecurityError):
                    grl.validate_safe_pg_dsn(dsn, env=clean_env)

        # Ambient libpq env overrides MUST also fail closed
        for bad_env in (
            {"PGHOSTADDR": "198.51.100.10"},
            {"PGSERVICE": "prod"},
            {"PGHOST": "198.51.100.10"},
        ):
            with self.subTest(env=bad_env):
                with self.assertRaises(grl.DsnSecurityError):
                    grl.validate_safe_pg_dsn("dbname=stockvision", env=bad_env)

    def test_cli_rejects_unsafe_remote_dsn_and_redacts_secret(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            schema_p = tdp / "learning.json"
            schema_p.write_text(json.dumps(_sample_logical_schema()), encoding="utf-8")
            out_p = tdp / "receipt.json"
            out_p.write_text('{"status":"STALE"}', encoding="utf-8")
            sentinel_pw = "__SENTINEL_DB_PASS_9F3__"
            bad_dsn = f"{PG_SCHEME}://admin:{sentinel_pw}@198.51.100.44:5432/stockvision?sslmode=require"
            env = {**os.environ, "PG_DSN": bad_dsn}
            env.pop("CLOUDSQL_TEST_PG_DSN", None)
            proc = subprocess.run(
                [
                    sys.executable,
                    str(GAP_RELOAD_SCRIPT),
                    "--logical-schema",
                    str(schema_p),
                    "--work-dir",
                    str(tdp / "work"),
                    "--source-sqlite",
                    str(tdp / "src.sqlite"),
                    "--out",
                    str(out_p),
                ],
                env=env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("GAP_RELOAD_REFUSED", proc.stderr)
            self.assertNotIn(sentinel_pw, proc.stdout + proc.stderr)
            self.assertNotIn("198.51.100.44", proc.stdout + proc.stderr)
            # Stale receipt file MUST be deleted before failing!
            self.assertFalse(out_p.exists())

    def test_formal_target_allowlist_and_holiday_window_guards(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            src = grl.SqliteSourceBackend(tdp / "empty.sqlite")
            cap = grl.InMemoryDirtyCaptureStore()
            # Wrong formal instance -> REFUSED
            with self.assertRaises(RuntimeError):
                grl.run_gap_reload(
                    dsn=f"{PG_SCHEME}://admin@127.0.0.1:5432/stockvision",
                    logical_schema=_sample_logical_schema(),
                    source=src,
                    work_dir=tdp / "w",
                    capture_store=cap,
                    formal_target=True,
                    formal_instance="wrong-instance",
                    formal_db="stockvision",
                    local_mode=True,
                )
            # Unapproved holiday date in remote mode -> REFUSED
            with self.assertRaises(grl.GapReloadError):
                grl.run_gap_reload(
                    dsn=f"{PG_SCHEME}://admin@127.0.0.1:5432/stockvision",
                    logical_schema=_sample_logical_schema(),
                    source=src,
                    work_dir=tdp / "w",
                    capture_store=cap,
                    formal_target=True,
                    formal_instance="stockvision-pg-formal",
                    formal_db="stockvision",
                    local_mode=False,
                    allow_holiday_date="2027-01-05",
                    now_fn=lambda: dt.datetime(2027, 1, 5, 10, 0, tzinfo=TW_TZ),
                )
            # Approved holiday date 2027-01-01 OUTSIDE 09:30-13:30 TW -> REFUSED
            with self.assertRaises(grl.GapReloadError):
                grl.run_gap_reload(
                    dsn=f"{PG_SCHEME}://admin@127.0.0.1:5432/stockvision",
                    logical_schema=_sample_logical_schema(),
                    source=src,
                    work_dir=tdp / "w",
                    capture_store=cap,
                    formal_target=True,
                    formal_instance="stockvision-pg-formal",
                    formal_db="stockvision",
                    local_mode=False,
                    allow_holiday_date="2027-01-01",
                    now_fn=lambda: dt.datetime(2027, 1, 1, 14, 0, tzinfo=TW_TZ),
                )

    def test_explain_gate_rejects_full_table_scan(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            dbp = Path(td) / "no_idx.sqlite"
            conn = sqlite3.connect(str(dbp))
            conn.execute("CREATE TABLE unindexed_t (k TEXT, v INT)")
            conn.execute("INSERT INTO unindexed_t VALUES ('a', 1)")
            conn.commit()
            conn.close()
            src = grl.SqliteSourceBackend(dbp)
            with self.assertRaises(grl.ExplainGateError) as cm:
                grl._verify_pk_lookup_explain(src, "SELECT k, v FROM unindexed_t WHERE k = ? LIMIT 1", ("a",), "unindexed_t")
            self.assertEqual(cm.exception.exit_code, grl.EXIT_EXPLAIN_FAILED)


@_live_pg
class TestGapReloadLivePG16(unittest.TestCase):
    """End-to-end local SQLite -> local PG16 gap reload with concurrent writes (fail-closed if CLOUDSQL_TEST_PG_DSN unset)."""

    def test_concurrent_writes_during_reload_match_d1_and_unlock_post_kill_enable(self) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(
            dsn,
            "CLOUDSQL_TEST_PG_DSN env var is required for live PG16 test (fail-closed, never skip).",
        )
        import psycopg  # type: ignore

        schema_name = "learning_s16_test"
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            src_sqlite = tdp / "learning_clone.sqlite"
            ops_sqlite = tdp / "ops_clone.sqlite"
            kv_file = tdp / "kv.json"
            ledger_file = tdp / "ledger.json"

            # 1. Seed local SQLite learning clone (authoritative D1)
            sconn = sqlite3.connect(str(src_sqlite))
            sconn.executescript(
                """
                CREATE TABLE predictions (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  symbol TEXT NOT NULL,
                  score REAL,
                  cohort TEXT
                );
                INSERT INTO predictions (id, symbol, score, cohort) VALUES
                  (1, '2330', 0.81, 'active8_229'),
                  (2, '2317', 0.42, 'active8_229'),
                  (3, '2454', 0.65, 'regular');

                CREATE TABLE strategy_flags (
                  strategy_id TEXT NOT NULL,
                  regime TEXT NOT NULL,
                  weight REAL,
                  PRIMARY KEY (strategy_id, regime)
                ) WITHOUT ROWID;
                INSERT INTO strategy_flags (strategy_id, regime, weight) VALUES
                  ('s1', 'bull', 0.60),
                  ('s2', 'bear', 0.25);

                CREATE TABLE audit_notes (
                  tag TEXT NOT NULL,
                  val INTEGER
                );
                INSERT INTO audit_notes (tag, val) VALUES ('n1', 10), ('n2', 20);
                """
            )
            sconn.commit()
            sconn.close()

            # 2. Seed PG16 schema with STALE / DIVERGED data + an active USER trigger + sv_mirror tables (S1-3 DDL)
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                    cur.execute(f'CREATE SCHEMA "{schema_name}"')
                    cur.execute("CREATE SCHEMA sv_mirror")
                    cur.execute(
                        f"""
                        CREATE TABLE "{schema_name}".predictions (
                          id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                          symbol TEXT NOT NULL,
                          score DOUBLE PRECISION,
                          cohort TEXT
                        );
                        CREATE OR REPLACE FUNCTION "{schema_name}".trg_forbid_update()
                        RETURNS TRIGGER LANGUAGE plpgsql SET search_path = "{schema_name}", pg_temp AS $$
                        BEGIN
                          RAISE EXCEPTION 'immutable_test_trigger';
                        END;
                        $$;
                        CREATE TRIGGER predictions_immut
                          BEFORE UPDATE ON "{schema_name}".predictions
                          FOR EACH ROW EXECUTE FUNCTION "{schema_name}".trg_forbid_update();

                        INSERT INTO "{schema_name}".predictions (id, symbol, score, cohort) VALUES
                          (1, '2330', 0.11, 'stale_old'),
                          (99, '9999', 0.99, 'stale_pg_only');

                        CREATE TABLE "{schema_name}".strategy_flags (
                          strategy_id TEXT NOT NULL,
                          regime TEXT NOT NULL,
                          weight DOUBLE PRECISION,
                          PRIMARY KEY (strategy_id, regime)
                        );
                        INSERT INTO "{schema_name}".strategy_flags VALUES ('s1', 'bull', 0.01);

                        CREATE TABLE "{schema_name}".audit_notes (
                          tag TEXT NOT NULL,
                          val BIGINT,
                          legacy_rowid BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE
                        );
                        INSERT INTO "{schema_name}".audit_notes (tag, val, legacy_rowid) VALUES ('stale', 0, 1);

                        CREATE TABLE sv_mirror.reconcile_queue_v1 (
                          id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                          table_name TEXT NOT NULL,
                          key_json TEXT,
                          reason TEXT NOT NULL,
                          enqueued_at TEXT NOT NULL,
                          state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'reconciled', 'ignored'))
                        );
                        CREATE TABLE sv_mirror.parity_runs_v1 (
                          run_id TEXT NOT NULL,
                          run_date TEXT NOT NULL,
                          table_name TEXT NOT NULL,
                          level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                          metrics_json TEXT NOT NULL,
                          diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                          status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                          PRIMARY KEY (run_id, table_name, level)
                        );
                        """
                    )

            ops_store = grl.SqliteOpsDirtyStore(ops_sqlite)
            ops_store.ensure_schema()
            cap_store = grl.InMemoryDirtyCaptureStore()
            src_backend = grl.SqliteSourceBackend(src_sqlite)

            # Simulate kill BEFORE gap reload so we can verify end-to-end receipt integration!
            kv = pma.FileKVStore(kv_file)
            ledger = pma.FileStateLedger(ledger_file)
            kill_ts = dt.datetime.now(dt.timezone.utc) - dt.timedelta(seconds=5)
            pma.cmd_kill(kv=kv, release_ref="5b8902aa66ee927c", ledger=ledger, pg_dsn=dsn, now_fn=lambda: kill_ts)

            # 3. Hook simulating concurrent D1 writes AFTER export finishes & BEFORE PG COPY commits!
            def _concurrent_writer(table_name: str) -> None:
                self.assertTrue(cap_store.is_capturing(table_name), f"dirty-capture must be active during {table_name} reload")
                if table_name == "predictions":
                    # Concurrent INSERT (id=4), UPDATE (id=1), DELETE (id=3) in D1 SQLite during reload!
                    c = sqlite3.connect(str(src_sqlite))
                    c.execute("INSERT INTO predictions (id, symbol, score, cohort) VALUES (4, '2308', 0.93, 'active8_229')")
                    c.execute("UPDATE predictions SET score = 0.95 WHERE id = 1")
                    c.execute("DELETE FROM predictions WHERE id = 3")
                    c.commit()
                    c.close()
                    # Mirror sees dirty-capture active -> writes key_dirty into ops outbox!
                    oc = sqlite3.connect(str(ops_sqlite))
                    oc.execute(
                        """
                        INSERT INTO pg_mirror_outbox_v1
                          (flush_id, domain, source, kind, tables_json, keys_json, entry_count,
                           payload_parts, payload_mac, error_class, state, attempts, created_at)
                        VALUES (?, 'learning', 'worker', 'key_dirty', ?, ?, 3, 0, NULL, 'dirty_capture', 'pending', 0, ?)
                        """,
                        (
                            "cap-pred-1",
                            json.dumps(["predictions"]),
                            json.dumps(
                                [
                                    {"table": "predictions", "pk": {"id": 4}},
                                    {"table": "predictions", "pk": {"id": 1}},
                                    {"table": "predictions", "pk": {"id": 3}},
                                ]
                            ),
                            grl.utc_now_d1(),
                        ),
                    )
                    oc.commit()
                    oc.close()
                elif table_name == "strategy_flags":
                    # Concurrent UPDATE on composite PK WITHOUT ROWID table recorded in PG reconcile_queue_v1!
                    c = sqlite3.connect(str(src_sqlite))
                    c.execute("UPDATE strategy_flags SET weight = 0.88 WHERE strategy_id = 's1' AND regime = 'bull'")
                    c.execute("INSERT INTO strategy_flags (strategy_id, regime, weight) VALUES ('s3', 'volatile', 0.15)")
                    c.commit()
                    c.close()
                    with psycopg.connect(dsn) as pgc:
                        with pgc.cursor() as cur:
                            cur.execute(
                                """
                                INSERT INTO sv_mirror.reconcile_queue_v1 (table_name, key_json, reason, enqueued_at, state)
                                VALUES
                                  ('strategy_flags', '{"strategy_id":"s1","regime":"bull"}', 'dirty_capture', '2026-12-30', 'pending'),
                                  ('strategy_flags', '{"strategy_id":"s3","regime":"volatile"}', 'dirty_capture', '2026-12-30', 'pending')
                                """
                            )
                        pgc.commit()
                elif table_name == "audit_notes":
                    # Concurrent INSERT on non-alias legacy_rowid table recorded as table_dirty!
                    c = sqlite3.connect(str(src_sqlite))
                    c.execute("INSERT INTO audit_notes (tag, val) VALUES ('n3_concurrent', 30)")
                    c.commit()
                    c.close()
                    ops_store.record_table_dirty("audit_notes", source="worker", error_class="dirty_capture")

            try:
                receipt = grl.run_gap_reload(
                    dsn=dsn,
                    logical_schema=_sample_logical_schema(),
                    source=src_backend,
                    work_dir=tdp / "work",
                    capture_store=cap_store,
                    ops_store=ops_store,
                    schema_name=schema_name,
                    local_mode=True,
                    on_before_copy=_concurrent_writer,
                )
                self.assertEqual(receipt["status"], "GAP_RELOAD_OK")
                self.assertEqual(receipt["diff_count"], 0)
                self.assertTrue(receipt["recorded_in_pg_parity_runs"])
                self.assertEqual(cap_store.active, {}, "All dirty-capture flags must be disabled after reload")

                # 4. Verify 100% row-by-row parity between SQLite (D1) and PG16 across ALL 3 tables!
                sconn = sqlite3.connect(str(src_sqlite))
                d1_preds = sconn.execute("SELECT id, symbol, score, cohort FROM predictions ORDER BY id").fetchall()
                d1_flags = sconn.execute("SELECT strategy_id, regime, weight FROM strategy_flags ORDER BY strategy_id, regime").fetchall()
                d1_notes = sconn.execute("SELECT tag, val, rowid FROM audit_notes ORDER BY rowid").fetchall()
                sconn.close()

                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f'SELECT id, symbol, score, cohort FROM "{schema_name}".predictions ORDER BY id')
                        pg_preds = cur.fetchall()
                        cur.execute(f'SELECT strategy_id, regime, weight FROM "{schema_name}".strategy_flags ORDER BY strategy_id, regime')
                        pg_flags = cur.fetchall()
                        cur.execute(f'SELECT tag, val, legacy_rowid FROM "{schema_name}".audit_notes ORDER BY legacy_rowid')
                        pg_notes = cur.fetchall()

                        # Verify sequence was advanced past concurrently inserted id=4!
                        cur.execute(f"SELECT pg_get_serial_sequence('\"{schema_name}\".\"predictions\"', 'id')")
                        seq_name = cur.fetchone()[0]
                        cur.execute("SELECT nextval(%s)", (seq_name,))
                        next_id = int(cur.fetchone()[0])
                        conn.rollback()

                        # Verify PG sv_mirror.reconcile_queue_v1 items were marked reconciled
                        cur.execute("SELECT COUNT(*) FROM sv_mirror.reconcile_queue_v1 WHERE state = 'pending'")
                        pg_q_pending = int(cur.fetchone()[0])

                self.assertEqual(pg_preds, d1_preds)
                self.assertEqual(pg_preds, [(1, "2330", 0.95, "active8_229"), (2, "2317", 0.42, "active8_229"), (4, "2308", 0.93, "active8_229")])
                self.assertEqual(pg_flags, d1_flags)
                self.assertEqual(pg_notes, d1_notes)
                self.assertGreater(next_id, 4)
                self.assertEqual(pg_q_pending, 0)
                self.assertEqual(ops_store.list_pending_dirty("predictions"), [])
                self.assertEqual(ops_store.list_pending_dirty("audit_notes"), [])

                # 5. Verify emitted receipt unlocks `pg_mirror_activate.py enable` after kill!
                receipt_file = tdp / "gap_receipt.json"
                receipt_file.write_text(json.dumps(receipt), encoding="utf-8")
                en_res = pma.cmd_enable(
                    kv=kv,
                    release_ref="5b8902aa66ee927c",
                    receipt_path=receipt_file,
                    ledger=ledger,
                    pg_dsn=dsn,
                )
                self.assertEqual(en_res["status"], "ENABLE_OK")
                self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)
            finally:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                        cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")

    def test_incoming_fk_refuses_truncate_cascade_fail_closed(self) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(dsn, "CLOUDSQL_TEST_PG_DSN required (fail-closed, never skip).")
        import psycopg  # type: ignore

        schema_name = "learning_fk_test"
        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                cur.execute(f'CREATE SCHEMA "{schema_name}"')
                cur.execute(
                    f"""
                    CREATE TABLE "{schema_name}".parent_t (id BIGINT PRIMARY KEY);
                    CREATE TABLE "{schema_name}".child_t (id BIGINT PRIMARY KEY, pid BIGINT REFERENCES "{schema_name}".parent_t(id));
                    """
                )
        try:
            with tempfile.TemporaryDirectory() as td:
                tdp = Path(td)
                src_sqlite = tdp / "fk.sqlite"
                sc = sqlite3.connect(str(src_sqlite))
                sc.execute("CREATE TABLE parent_t (id INTEGER PRIMARY KEY)")
                sc.execute("INSERT INTO parent_t VALUES (1)")
                sc.commit()
                sc.close()
                lschema = {
                    "schema_version": "stockvision-cloudsql-logical-v2",
                    "domain": "learning",
                    "source": "prod@20261220",
                    "tables": [
                        {
                            "name": "parent_t",
                            "without_rowid": False,
                            "rowid_alias": "id",
                            "autoincrement": False,
                            "columns": [{"name": "id", "decl_type": "INTEGER", "pk_pos": 1, "notnull": True}],
                        }
                    ],
                    "sqlite_sequence": [],
                }
                with self.assertRaises(grl.GapReloadError) as cm:
                    grl.run_gap_reload(
                        dsn=dsn,
                        logical_schema=lschema,
                        source=grl.SqliteSourceBackend(src_sqlite),
                        work_dir=tdp / "work",
                        capture_store=grl.InMemoryDirtyCaptureStore(),
                        schema_name=schema_name,
                        local_mode=True,
                    )
                self.assertIn("incoming FK", str(cm.exception))
        finally:
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')


if __name__ == "__main__":
    unittest.main(verbosity=2)
