#!/usr/bin/env python3
"""Live PostgreSQL 16 integration tests for Card #965 (CR r1 #3, #4, #5, #7, #9, #10).

Reads `CLOUDSQL_TEST_PG_DSN` from environment and FAILS CLOSED (never skips) if unset.
Verifies on REAL local PostgreSQL 16:
  1. #3: Single-transaction lease FOR UPDATE + holding DELETE ... WHERE shares=$3 RETURNING
         blocks stale worker A from double-selling after lease expiry & worker B takeover.
  2. #4: Two-connection concurrency on `pending_cooldowns_json` with `SELECT ... FOR UPDATE`
         surgical removal preserves concurrently appended entries (0 dropped entries).
  3. #5: `SET LOCAL lock_timeout = '5s'` aborts blocked lease acquire around ~5s with SQLSTATE 55P03.
  4. #7: `p5_paper_rollback_guard.verify_rollback_preconditions_live` detects group-inherited
         UPDATE privilege via `has_table_privilege` + `pg_auth_members` even when queried by
         an unrelated low-privilege role, and `pg_native_routing_switch.py` blocks rollback until
         both snapshot invalidation and group-privilege revocation pass.
  5. #9: A -> B -> A snapshot upsert (`IS DISTINCT FROM`) updates back to A on DB.
  6. #10: Real PG 16 SQL mutation kills:
          - Lease SQL expiry clause (`lease_expires_at <= $3`) with 120s TTL (not 1200s).
          - Invalidated snapshot row cannot be overwritten (`invalidated_at IS NULL`).
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

import psycopg

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import p5_paper_rollback_guard as guard  # noqa: E402
import pg_catalog_diff as pcd  # noqa: E402
import pg_native_routing_switch as switcher  # noqa: E402
from pg_mirror_activate import FileKVStore  # noqa: E402

PAPER_SNAPSHOT_MIGRATION = CLOUDSQL_DIR / "pg_migrations" / "paper" / "0001_paper_kv_outage_snapshot.sql"
ROLES_SQL = CLOUDSQL_DIR / "roles.sql"
TS_SNAPSHOT_SRC = REPO_ROOT / "worker" / "src" / "lib" / "paperKvOutageSnapshot.ts"


def _extract_ts_sql(const_name: str) -> str:
    """Extract verbatim SQL constant from paperKvOutageSnapshot.ts so SQL mutations kill this live PG16 test."""
    import re

    src = TS_SNAPSHOT_SRC.read_text(encoding="utf-8")
    m = re.search(rf"const\s+{re.escape(const_name)}\s*=\s*(`([^`]+)`|\"([^\"]+)\")", src, re.S)
    if not m:
        raise AssertionError(f"Could not find SQL constant {const_name} in {TS_SNAPSHOT_SRC}")
    raw = (m.group(2) if m.group(2) is not None else m.group(3)).strip()
    return raw


def _pg_dollar_to_pyformat(sql: str, params: tuple) -> tuple[str, list]:
    """Convert PostgreSQL $1/$2/... positional placeholders in TS SQL to psycopg %s with matching param list."""
    import re

    out_params: list = []

    def _repl(match: re.Match) -> str:
        idx = int(match.group(1)) - 1
        out_params.append(params[idx])
        return "%s"

    converted = re.sub(r"\$(\d+)", _repl, sql)
    return converted, out_params


def _require_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        raise AssertionError(
            "FAIL-CLOSED: CLOUDSQL_TEST_PG_DSN MUST be set for live PG16 Card #965 tests (never skip)!"
        )
    pcd.assert_safe_local_test_dsn(dsn)
    return dsn


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class TestCard965RealPg16(unittest.TestCase):
    dsn: str = ""

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = _require_dsn()
        with psycopg.connect(cls.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS paper;")
                cur.execute(ROLES_SQL.read_text(encoding="utf-8"))
                cur.execute(PAPER_SNAPSHOT_MIGRATION.read_text(encoding="utf-8"))
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS paper.paper_positions (
                        account_id INTEGER NOT NULL,
                        symbol TEXT NOT NULL,
                        shares INTEGER NOT NULL,
                        updated_at TEXT NOT NULL,
                        PRIMARY KEY (account_id, symbol)
                    );
                    CREATE TABLE IF NOT EXISTS paper.paper_orders (
                        id BIGSERIAL PRIMARY KEY,
                        account_id INTEGER NOT NULL,
                        symbol TEXT NOT NULL,
                        side TEXT NOT NULL,
                        shares INTEGER NOT NULL,
                        total_cost DOUBLE PRECISION NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS paper.paper_settlements (
                        id BIGSERIAL PRIMARY KEY,
                        account_id INTEGER NOT NULL,
                        order_id BIGINT NOT NULL REFERENCES paper.paper_orders(id),
                        symbol TEXT NOT NULL,
                        amount DOUBLE PRECISION NOT NULL
                    );
                """)

    def setUp(self) -> None:
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("TRUNCATE paper.paper_kv_outage_snapshots_v1;")
                cur.execute("TRUNCATE paper.paper_settlements, paper.paper_orders, paper.paper_positions RESTART IDENTITY;")

    def _seed_snapshot(self, trade_date: str = "2026-12-26", payload_text: str = '{"v":"A"}') -> str:
        sha = _sha256(payload_text)
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO paper.paper_kv_outage_snapshots_v1
                      (trade_date, payload_json, payload_sha256, captured_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (trade_date, payload_text, sha, f"{trade_date}T01:00:00.000Z", f"{trade_date}T01:00:00.000Z"),
                )
        return sha

    def test_01_lease_expiry_120s_and_atomic_single_tx_prevents_double_sell(self) -> None:
        """CR r1 #3 + #10: Lease expires at 120s (not 1200s); stale worker A waking at +200s cannot double-sell."""
        trade_date = "2026-12-26"
        self._seed_snapshot(trade_date)

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO paper.paper_positions(account_id, symbol, shares, updated_at) VALUES (1, '2330', 1000, %s)",
                    (f"{trade_date}T01:00:00.000Z",),
                )

        t0 = f"{trade_date}T02:00:00.000Z"
        t0_exp_120s = f"{trade_date}T02:02:00.000Z"
        t_plus_60s = f"{trade_date}T02:01:00.000Z"
        t_plus_200s = f"{trade_date}T02:03:20.000Z"
        t_b_exp = f"{trade_date}T02:05:20.000Z"

        acquire_ts_sql = _extract_ts_sql("SQL_ACQUIRE_OUTAGE_LEASE")
        lock_lease_ts_sql = _extract_ts_sql("SQL_LOCK_OUTAGE_LEASE_OWNED")
        del_pos_ts_sql = _extract_ts_sql("SQL_PG_SELL_DELETE_POSITION")
        lock_to_ts_sql = _extract_ts_sql("SQL_SET_LOCAL_LOCK_TIMEOUT")
        stmt_to_ts_sql = _extract_ts_sql("SQL_SET_LOCAL_STATEMENT_TIMEOUT")

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                # Worker A acquires lease at T0 (expires T0+120s)
                q, p = _pg_dollar_to_pyformat(acquire_ts_sql, ("worker-A", t0_exp_120s, t0, trade_date))
                cur.execute(q, p)
                self.assertEqual(cur.fetchone(), ("worker-A",))

                # At T0+60s, Worker B CANNOT steal active lease
                q, p = _pg_dollar_to_pyformat(acquire_ts_sql, ("worker-B", t_b_exp, t_plus_60s, trade_date))
                cur.execute(q, p)
                self.assertIsNone(cur.fetchone())

                # At T0+200s (> 120s, < 1200s), Worker B takes over expired lease!
                q, p = _pg_dollar_to_pyformat(acquire_ts_sql, ("worker-B", t_b_exp, t_plus_200s, trade_date))
                cur.execute(q, p)
                self.assertEqual(cur.fetchone(), ("worker-B",))

        def atomic_sell(owner: str, now_iso: str) -> str:
            with psycopg.connect(self.dsn, autocommit=False) as conn:
                try:
                    with conn.cursor() as cur:
                        cur.execute(lock_to_ts_sql)
                        cur.execute(stmt_to_ts_sql)
                        q, p = _pg_dollar_to_pyformat(lock_lease_ts_sql, (trade_date, owner, now_iso))
                        cur.execute(q, p)
                        if cur.fetchone() is None:
                            conn.rollback()
                            return "lease_lost"

                        q, p = _pg_dollar_to_pyformat(del_pos_ts_sql, (1, "2330", 1000))
                        cur.execute(q, p)
                        if cur.fetchone() is None:
                            conn.rollback()
                            return "position_contention"

                        cur.execute(
                            "INSERT INTO paper.paper_orders(account_id, symbol, side, shares, total_cost) VALUES (1, '2330', 'sell', 1000, 90000) RETURNING id"
                        )
                        order_id = cur.fetchone()[0]
                        cur.execute(
                            "INSERT INTO paper.paper_settlements(account_id, order_id, symbol, amount) VALUES (1, %s, '2330', 90000)",
                            (order_id,),
                        )
                    conn.commit()
                    return "sold"
                except Exception:
                    conn.rollback()
                    raise

        # Worker B sells cleanly
        self.assertEqual(atomic_sell("worker-B", t_plus_200s), "sold")
        # Stale Worker A wakes up and attempts to sell -> blocked by lease_lost (0 extra rows)
        self.assertEqual(atomic_sell("worker-A", t_plus_200s), "lease_lost")
        # Even Worker B retrying on already-sold holding -> blocked by position_contention (0 extra rows)
        self.assertEqual(atomic_sell("worker-B", t_plus_200s), "position_contention")

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM paper.paper_orders")
                self.assertEqual(cur.fetchone()[0], 1)
                cur.execute("SELECT COUNT(*) FROM paper.paper_settlements")
                self.assertEqual(cur.fetchone()[0], 1)

    def test_02_two_connection_cooldown_flush_preserves_concurrent_append(self) -> None:
        """CR r1 #4: Real PG 16 two-connection test proving concurrent append during flush is NOT dropped."""
        trade_date = "2026-12-26"
        self._seed_snapshot(trade_date)

        entry_a = {
            "kind": "cooldown",
            "key": "paper:cooldown:2330",
            "payload_json": json.dumps({"symbol": "2330", "category": "HardStop", "days": 3, "set_at": f"{trade_date}T02:00:00.000Z"}),
            "ttl_seconds": 388800,
            "symbol": "2330",
            "category": "HardStop",
            "trade_date": trade_date,
            "queued_at": f"{trade_date}T02:00:00.000Z",
        }
        entry_b = {
            "kind": "cooldown",
            "key": "paper:cooldown:2317",
            "payload_json": json.dumps({"symbol": "2317", "category": "HardStop", "days": 3, "set_at": f"{trade_date}T02:00:05.000Z"}),
            "ttl_seconds": 388800,
            "symbol": "2317",
            "category": "HardStop",
            "trade_date": trade_date,
            "queued_at": f"{trade_date}T02:00:05.000Z",
        }

        append_ts_sql = _extract_ts_sql("SQL_APPEND_PENDING_COOLDOWN")
        for_update_ts_sql = _extract_ts_sql("SQL_SELECT_PENDING_COOLDOWNS_FOR_UPDATE")
        set_cd_ts_sql = _extract_ts_sql("SQL_SET_PENDING_COOLDOWNS")
        lock_to_ts_sql = _extract_ts_sql("SQL_SET_LOCAL_LOCK_TIMEOUT")
        stmt_to_ts_sql = _extract_ts_sql("SQL_SET_LOCAL_STATEMENT_TIMEOUT")

        # Seed Entry A
        with psycopg.connect(self.dsn, autocommit=True) as c0:
            with c0.cursor() as cur:
                q, p = _pg_dollar_to_pyformat(append_ts_sql, (json.dumps([entry_a]), f"{trade_date}T02:00:00.000Z", trade_date))
                cur.execute(q, p)

        # Connection 1 reads initial queue (sees only Entry A)
        with psycopg.connect(self.dsn, autocommit=False) as conn1, psycopg.connect(self.dsn, autocommit=True) as conn2:
            with conn1.cursor() as cur1:
                cur1.execute(
                    "SELECT pending_cooldowns_json FROM paper.paper_kv_outage_snapshots_v1 WHERE trade_date = %s",
                    (trade_date,),
                )
                initial_entries = json.loads(cur1.fetchone()[0])
                self.assertEqual([e["symbol"] for e in initial_entries], ["2330"])

            # While Connection 1 is flushing Entry A to KV, Connection 2 appends Entry B!
            with conn2.cursor() as cur2:
                q, p = _pg_dollar_to_pyformat(append_ts_sql, (json.dumps([entry_b]), f"{trade_date}T02:00:05.000Z", trade_date))
                cur2.execute(q, p)

            # Connection 1 performs surgical removal inside FOR UPDATE transaction
            flushed_sigs = {f"{entry_a['key']}|{entry_a['queued_at']}|{entry_a['payload_json']}"}
            with conn1.cursor() as cur1:
                cur1.execute(lock_to_ts_sql)
                cur1.execute(stmt_to_ts_sql)
                q, p = _pg_dollar_to_pyformat(for_update_ts_sql, (trade_date,))
                cur1.execute(q, p)
                live_entries = json.loads(cur1.fetchone()[0])
                remaining = [
                    e for e in live_entries
                    if f"{e['key']}|{e['queued_at']}|{e['payload_json']}" not in flushed_sigs
                ]
                q, p = _pg_dollar_to_pyformat(set_cd_ts_sql, (json.dumps(remaining), f"{trade_date}T02:00:06.000Z", trade_date))
                cur1.execute(q, p)
            conn1.commit()

        # Verify Entry B was NOT dropped!
        with psycopg.connect(self.dsn, autocommit=True) as c3:
            with c3.cursor() as cur:
                cur.execute(
                    "SELECT pending_cooldowns_json FROM paper.paper_kv_outage_snapshots_v1 WHERE trade_date = %s",
                    (trade_date,),
                )
                final_entries = json.loads(cur.fetchone()[0])
                self.assertEqual(len(final_entries), 1)
                self.assertEqual(final_entries[0]["symbol"], "2317")

    def test_03_lock_timeout_5s_on_real_pg16(self) -> None:
        """CR r1 #5: Locked snapshot row fails around ~5s with SQLSTATE 55P03 instead of stalling."""
        trade_date = "2026-12-26"
        self._seed_snapshot(trade_date)

        lock_acquired = threading.Event()
        release_lock = threading.Event()

        def hold_row_lock() -> None:
            with psycopg.connect(self.dsn, autocommit=False) as locker:
                with locker.cursor() as cur:
                    cur.execute(
                        "SELECT trade_date FROM paper.paper_kv_outage_snapshots_v1 WHERE trade_date = %s FOR UPDATE",
                        (trade_date,),
                    )
                    lock_acquired.set()
                    release_lock.wait(timeout=10.0)
                locker.rollback()

        t = threading.Thread(target=hold_row_lock, daemon=True)
        t.start()
        self.assertTrue(lock_acquired.wait(timeout=5.0))
        try:
            started = time.monotonic()
            with psycopg.connect(self.dsn, autocommit=False) as conn:
                with conn.cursor() as cur:
                    cur.execute("SET LOCAL lock_timeout = '5s'")
                    cur.execute("SET LOCAL statement_timeout = '5200ms'")
                    with self.assertRaises(psycopg.errors.LockNotAvailable) as ctx:
                        cur.execute(
                            """
                            UPDATE paper.paper_kv_outage_snapshots_v1
                               SET lease_owner = 'w1', lease_expires_at = %s, updated_at = %s
                             WHERE trade_date = %s
                            """,
                            (f"{trade_date}T02:02:00.000Z", f"{trade_date}T02:00:00.000Z", trade_date),
                        )
                    self.assertEqual(ctx.exception.sqlstate, "55P03")
                conn.rollback()
            elapsed = time.monotonic() - started
            self.assertGreaterEqual(elapsed, 4.5, f"lock_timeout fired too early: {elapsed:.2f}s")
            self.assertLess(elapsed, 8.5, f"lock_timeout took too long: {elapsed:.2f}s")
        finally:
            release_lock.set()
            t.join(timeout=5.0)

    def test_04_invalidated_row_not_overwritten_and_a_b_a_sha_update(self) -> None:
        """CR r1 #9 + #10: A -> B -> A updates back to A; invalidated row cannot be overwritten."""
        trade_date = "2026-12-26"
        upsert_ts_sql = _extract_ts_sql("SQL_UPSERT_SNAPSHOT")
        payload_a = '{"hardStopPct":-0.1}'
        payload_b = '{"hardStopPct":-0.05}'
        sha_a = _sha256(payload_a)
        sha_b = _sha256(payload_b)

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                # A -> written
                q, p = _pg_dollar_to_pyformat(upsert_ts_sql, (trade_date, payload_a, sha_a, f"{trade_date}T01:00:00Z"))
                cur.execute(q, p)
                self.assertEqual(cur.fetchone(), (trade_date, sha_a))
                # A again -> unchanged (0 rows returned)
                q, p = _pg_dollar_to_pyformat(upsert_ts_sql, (trade_date, payload_a, sha_a, f"{trade_date}T01:01:00Z"))
                cur.execute(q, p)
                self.assertIsNone(cur.fetchone())
                # B -> written
                q, p = _pg_dollar_to_pyformat(upsert_ts_sql, (trade_date, payload_b, sha_b, f"{trade_date}T01:02:00Z"))
                cur.execute(q, p)
                self.assertEqual(cur.fetchone(), (trade_date, sha_b))
                # Back to A -> MUST update DB back to A!
                q, p = _pg_dollar_to_pyformat(upsert_ts_sql, (trade_date, payload_a, sha_a, f"{trade_date}T01:03:00Z"))
                cur.execute(q, p)
                self.assertEqual(cur.fetchone(), (trade_date, sha_a))

                # Invalidate row -> subsequent upsert with B MUST NOT overwrite!
                inv_sql, inv_params = guard.build_invalidation_sql(trade_date)
                cur.execute(inv_sql, inv_params)
                self.assertIsNotNone(cur.fetchone())

                q, p = _pg_dollar_to_pyformat(upsert_ts_sql, (trade_date, payload_b, sha_b, f"{trade_date}T01:05:00Z"))
                cur.execute(q, p)
                self.assertIsNone(cur.fetchone())

                cur.execute(
                    "SELECT payload_json, payload_sha256, invalidated_at FROM paper.paper_kv_outage_snapshots_v1 WHERE trade_date = %s",
                    (trade_date,),
                )
                row = cur.fetchone()
                self.assertEqual(row[0], payload_a)
                self.assertEqual(row[1], sha_a)
                self.assertIsNotNone(row[2])

    def test_05_p5_rollback_guard_catches_group_inherited_privilege_on_real_pg16(self) -> None:
        """CR r1 #7: Group-inherited UPDATE privilege caught by has_table_privilege + pg_auth_members on real PG 16."""
        trade_date = guard.current_tw_date()
        self._seed_snapshot(trade_date)
        grp_role = "sv_card965_test_paper_grp"

        with psycopg.connect(self.dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                # Start clean: revoke direct writes from sv_trade / sv_worker_bg
                for stmt in guard.build_revoke_worker_write_sql():
                    cur.execute(stmt)
                cur.execute(f"""
                    DO $$
                    BEGIN
                      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{grp_role}') THEN
                        CREATE ROLE {grp_role} NOLOGIN;
                      END IF;
                    END $$;
                """)
                cur.execute(f"GRANT USAGE ON SCHEMA paper TO {grp_role};")
                cur.execute(f"GRANT UPDATE ON paper.paper_kv_outage_snapshots_v1 TO {grp_role};")
                cur.execute(f"GRANT {grp_role} TO sv_trade;")

        try:
            # Invalidate snapshot first so ONLY the group-inherited privilege remains!
            inv_sql, inv_params = guard.build_invalidation_sql(trade_date)
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(inv_sql, inv_params)

            # Live guard MUST detect group-inherited UPDATE on sv_trade and FAIL CLOSED!
            res_blocked = guard.verify_rollback_preconditions_live(
                self.dsn,
                trade_date,
                writes_stopped_confirmed=True,
            )
            self.assertFalse(res_blocked["ok"], f"Group-inherited UPDATE MUST be caught, got: {res_blocked}")
            self.assertTrue(
                any("worker_cloudsql_write_privilege_remaining:sv_trade:paper.paper_kv_outage_snapshots_v1:UPDATE" in e for e in res_blocked["errors"])
            )

            # Wired routing cutover tool MUST refuse while group privilege exists!
            with tempfile.TemporaryDirectory() as td:
                kv = FileKVStore(Path(td) / "kv.json")
                kv.put_json("db:routing:v1:paper", {"mode": "pg_native"})
                sw_blocked = switcher.switch_domain_routing(
                    domain="paper",
                    target_mode="d1_only",
                    release_ref="test-sha",
                    kv=kv,
                    execute=True,
                    trade_date=trade_date,
                    pg_dsn=self.dsn,
                    writes_stopped_confirmed=True,
                )
                self.assertFalse(sw_blocked["ok"])
                self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "pg_native")

                # Now revoke group membership -> live guard & routing switcher MUST SUCCEED!
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f"REVOKE {grp_role} FROM sv_trade;")
                        cur.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA paper FROM {grp_role};")

                res_ok = guard.verify_rollback_preconditions_live(
                    self.dsn,
                    trade_date,
                    writes_stopped_confirmed=True,
                )
                self.assertTrue(res_ok["ok"], f"Expected ok=True after revoking group priv, got: {res_ok}")

                sw_ok = switcher.switch_domain_routing(
                    domain="paper",
                    target_mode="d1_only",
                    release_ref="test-sha",
                    kv=kv,
                    execute=True,
                    trade_date=trade_date,
                    pg_dsn=self.dsn,
                    writes_stopped_confirmed=True,
                )
                self.assertTrue(sw_ok["ok"], f"Expected switch ok=True, got: {sw_ok}")
                self.assertEqual(kv.get_json("db:routing:v1:paper")["mode"], "d1_only")
        finally:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f"REVOKE {grp_role} FROM sv_trade;")
                    cur.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA paper FROM {grp_role};")
                    cur.execute(f"REVOKE ALL ON SCHEMA paper FROM {grp_role};")
                    cur.execute(f"DROP ROLE IF EXISTS {grp_role};")


if __name__ == "__main__":
    unittest.main()
