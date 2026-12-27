#!/usr/bin/env python3
"""Card #1008 (SPEC §3.1): SQL Registry Holes Closure & 61 Dynamic-IN Audit Verification.

Live PG16 execution proofs (offline gates: test_card_1008_registry_holes_offline.py) for ALL 9 previously `adapter_unservable` statements:
  1. `ml-controller/routers/optuna.py`:
     - `learning:read:a717de750dfb1630` (default + explicit_dates + start_date_only + end_date_only)
     - Dates moved out of inline SQL text into bind parameters (`?` / `$1`, `$2`).
  2-3. `ml-controller/services/oof_storage_archive.py`:
     - `learning:read:5ecf216e445c217d` & `learning:read:1860cf2f13550348`
     - All 3 target tables (`l4_oof_predictions`, `active8_oof_predictions`,
       `allocator_ev_oof_snapshots`) registered & executed end-to-end through `pg_d1_adapter`
       (including `archive_storage_chunk` real caller flow).
  4-6. `ml-controller/services/native_paper_bootstrap.py` (3 system catalog queries):
     - `list_tables` (`[]`, 0 params across all 7 domains)
     - `list_auxiliary` (`[]`, 0 params across all 7 domains)
     - `pragma_table_info(?)` (`[table]`, 1 param across `paper` and `core`, zero `legacy_rowid`)
  7-9. `ml-controller/services/native_paper_bootstrap.py` (3 paging query families):
     - All 36 non-`l4_*` paper tables + `core.daily_recommendations` + `core.stocks` = 38 tables
       (20 INT_KEYSET initial + 20 INT_KEYSET cursor + 18 OFFSET = 58 queries) executed live
       against PG16 through `GeneratedPgSqlRegistry` + `pg_d1_adapter.pg_query`.

Run against an isolated ephemeral PG16 instance (`LC_COLLATE='C'`, DB `^sv_test_[a-z0-9_]+$`):
  CLOUDSQL_TEST_PG_DSN="postgresql://postgres@127.0.0.1:55571/sv_test_1008" \\
    pytest -v scripts/cloudsql/tests/test_card_1008_registry_holes_live.py
"""
from __future__ import annotations

import datetime as dt
import hashlib
import os
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CLOUDSQL_DIR = REPO_ROOT / "scripts" / "cloudsql"
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(CLOUDSQL_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    assert_safe_parity_test_database,
    bootstrap_domain_schemas_for_parity,
)
from services import pg_d1_adapter as adapter  # noqa: E402
from services.native_paper_bootstrap import (  # noqa: E402
    NATIVE_BOOTSTRAP_PG_SCHEMA_SOURCE,
    _NATIVE_BOOTSTRAP_PG_TABLE_SPECS,
    capture_native_bootstrap,
)
from services.oof_storage_archive import (  # noqa: E402
    TABLES as OOF_TABLES,
    archive_storage_chunk,
)


def _get_live_dsn_or_skip() -> str:
    dsn = (os.environ.get("CLOUDSQL_TEST_PG_DSN") or "").strip()
    if not dsn:
        if os.environ.get("CI", "").strip().lower() in ("1", "true", "yes"):
            raise AssertionError(
                "CLOUDSQL_TEST_PG_DSN is required when CI=true (fail-closed live PG16 gate)."
            )
        pytest.skip("CLOUDSQL_TEST_PG_DSN not set (offline run)")
    assert_safe_local_test_dsn(dsn)
    return dsn


class TestCard1008RegistryHolesLivePg16(unittest.TestCase):
    """Live PG16 execution proof through real GeneratedPgSqlRegistry + pg_d1_adapter."""

    dsn: str = ""
    pg_conn: Any = None
    pool: adapter.PgConnectionPool | None = None
    registry: Any = None
    scons: dict[str, sqlite3.Connection] = {}

    @classmethod
    def setUpClass(cls) -> None:
        import psycopg

        cls.dsn = _get_live_dsn_or_skip()
        cls.pg_conn = psycopg.connect(cls.dsn)
        assert_safe_parity_test_database(cls.pg_conn)
        cls.scons = {}
        for dom in ("learning", "paper", "core", "market", "ops", "execution", "research"):
            cls.scons[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        cls.pg_conn.commit()
        cls.pool = adapter.PgConnectionPool(max_size=2, connect_fn=lambda: psycopg.connect(cls.dsn))
        adapter.register_pg_sql_registry(None)
        cls.registry = adapter.get_active_pg_sql_registry()

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.pool is not None:
            cls.pool.close_all()
            cls.pool = None
        if cls.pg_conn is not None:
            cls.pg_conn.close()
            cls.pg_conn = None
        for scon in cls.scons.values():
            scon.close()
        cls.scons = {}

    def tearDown(self) -> None:
        if self.pg_conn is not None:
            self.pg_conn.rollback()

    def _pg_query(self, domain: str, d1_sql: str, params: list[Any]) -> list[dict[str, Any]]:
        assert self.pool is not None
        return adapter.pg_query(domain, d1_sql, params, pool=self.pool, registry=self.registry)

    def _sqlite_query(self, domain: str, d1_sql: str, params: list[Any]) -> list[dict[str, Any]]:
        scon = self.scons[domain]
        scon.row_factory = sqlite3.Row
        cur = scon.execute(d1_sql, params)
        return [dict(r) for r in cur.fetchall()]

    def test_live_01_optuna_parameterized_dates_all_4_branches_and_new_dates(self) -> None:
        """Hole #1: optuna.py run_s12_smcvwap_tw works for ANY bound start/end dates on live PG16."""
        today = dt.datetime.now(dt.timezone.utc).date()
        recent_day = (today - dt.timedelta(days=10)).isoformat()
        seed_rows = [
            ("2330", "2026-10-15", "TWSE", 1001, 900.0, 880.0, 1.5, 2.1, -0.5, '{"k":1}', 1),
            ("2317", "2027-02-10", "TWSE", 1002, 200.0, 190.0, 2.2, 3.0, -0.2, '{"k":2}', 1),
            ("2454", recent_day, "TWSE", 1003, 1200.0, 1150.0, 0.8, 1.4, -0.3, '{"k":3}', 1),
            ("2303", "2027-02-11", "TWSE", 1004, 50.0, 48.0, 0.5, 0.9, -0.1, '{"k":4}', 0),  # ineligible
        ]
        self.scons["learning"].execute("DELETE FROM s12_replay_trade_outcomes")
        for sym, tdate, mkt, ems, ep, sp, pnl, mf, ma, dj, elig in seed_rows:
            self.scons["learning"].execute(
                """INSERT INTO s12_replay_trade_outcomes
                   (symbol, trade_date, market, entry_ms, entry_price, stop_price,
                    trade_pnl_r, max_favorable_pct, max_adverse_pct, detail_json, sample_eligible)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (sym, tdate, mkt, ems, ep, sp, pnl, mf, ma, dj, elig),
            )
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.s12_replay_trade_outcomes")
            for sym, tdate, mkt, ems, ep, sp, pnl, mf, ma, dj, elig in seed_rows:
                cur.execute(
                    """INSERT INTO learning.s12_replay_trade_outcomes
                       (symbol, trade_date, market, entry_ms, entry_price, stop_price,
                        trade_pnl_r, max_favorable_pct, max_adverse_pct, detail_json, sample_eligible)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                    (sym, tdate, mkt, ems, ep, sp, pnl, mf, ma, dj, elig),
                )
        self.pg_conn.commit()

        def build_d1_sql(where_clauses: list[str]) -> str:
            return f"""
        SELECT symbol, trade_date, market, entry_ms, entry_price, stop_price,
               trade_pnl_r, max_favorable_pct, max_adverse_pct, detail_json
          FROM s12_replay_trade_outcomes
         WHERE {' AND '.join(where_clauses)}
         ORDER BY trade_date ASC, symbol ASC
         LIMIT 100000
        """

        cases = [
            ("default_180d", ["sample_eligible = 1", "trade_pnl_r IS NOT NULL", "trade_date >= date('now', '-180 days')"], []),
            ("explicit_2026", ["sample_eligible = 1", "trade_pnl_r IS NOT NULL", "trade_date >= ?", "trade_date <= ?"], ["2026-10-01", "2026-12-31"]),
            ("explicit_2027_new_dates", ["sample_eligible = 1", "trade_pnl_r IS NOT NULL", "trade_date >= ?", "trade_date <= ?"], ["2027-01-01", "2027-03-31"]),
            ("start_only", ["sample_eligible = 1", "trade_pnl_r IS NOT NULL", "trade_date >= ?"], ["2027-01-01"]),
            ("end_only", ["sample_eligible = 1", "trade_pnl_r IS NOT NULL", "trade_date >= date('now', '-180 days')", "trade_date <= ?"], [recent_day]),
        ]
        for label, clauses, params in cases:
            sql = build_d1_sql(clauses)
            d1_rows = self._sqlite_query("learning", sql, params)
            pg_rows = self._pg_query("learning", sql, params)
            self.assertEqual(pg_rows, d1_rows, f"optuna parity mismatch on {label}")
            self.assertGreaterEqual(len(pg_rows), 1, f"expected >=1 row for {label}")

    def test_live_02_oof_storage_archive_all_3_tables_end_to_end(self) -> None:
        """Holes #2 & #3: oof_storage_archive pending/backlog + full archive_storage_chunk across ALL 3 tables."""
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM learning.l4_oof_predictions")
            cur.execute("DELETE FROM learning.active8_oof_predictions")
            cur.execute("DELETE FROM learning.allocator_ev_oof_snapshots")
            cur.execute("DELETE FROM learning.active8_oof_cohorts WHERE cohort_id = 'coh-1008'")
            cur.execute(
                """INSERT INTO learning.active8_oof_cohorts
                   (cohort_id, generation_mode, status, target_semantic_version, score_semantic_version,
                    model_set_signature, expected_folds, artifact_manifest_checksum, updated_at)
                   VALUES ('coh-1008', 'purged_oof', 'ready', 't1', 's1', 'sig1', 5, %s, '2026-09-01 00:00:00')""",
                ("e" * 64,),
            )
            cur.execute(
                """INSERT INTO learning.l4_oof_predictions
                   (legacy_rowid, cohort_id, fold_id, prediction_date, symbol, market_segment,
                    expected_return, prediction_json, trained_until, model_version, eligible_for_efficacy, generated_at)
                   VALUES (1, 'coh-1008', 1, '2026-09-01', '2330', 'TWSE', 0.03, '{"p":1}', '2026-08-31', 'v1', 1, '2026-09-01 00:00:00'),
                          (2, 'coh-1008', 1, '2026-09-02', '2317', 'TWSE', 0.02, '{"p":2}', '2026-08-31', 'v1', 1, '2026-09-02 00:00:00')"""
            )
            cur.execute(
                """INSERT INTO learning.active8_oof_predictions
                   (legacy_rowid, cohort_id, fold_id, prediction_date, stock_id, symbol, market_segment,
                    model_name, raw_score, rank_score, target_return, label_known_date,
                    artifact_version, artifact_checksum, train_start, train_end, test_start, test_end,
                    target_semantic_version, score_semantic_version, generated_at)
                   VALUES (1, 'coh-1008', 1, '2026-09-01', 1, '2330', 'TWSE', 'LightGBM', 0.5, 0.8, 0.03,
                           '2026-09-10', 'v1', 'abc', '2025-01-01', '2026-06-30', '2026-07-01', '2026-09-30',
                           't1', 's1', '2026-09-01 00:00:00'),
                          (2, 'coh-1008', 1, '2026-09-02', 2, '2317', 'TWSE', 'LightGBM', 0.4, 0.7, 0.01,
                           '2026-09-11', 'v1', 'abc', '2025-01-01', '2026-06-30', '2026-07-01', '2026-09-30',
                           't1', 's1', '2026-09-02 00:00:00')"""
            )
            cur.execute(
                """INSERT INTO learning.allocator_ev_oof_snapshots
                   (legacy_rowid, cohort_id, fold_id, snapshot_date, stock_id, symbol, market_segment,
                    forecast_data, score, score_components, alpha_context, alpha_allocation,
                    market_heat_expected_return, recommendation_lane, l4_model_version, s12_source,
                    s12_asof_date, label_known_date, model_set_signature, target_semantic_version,
                    generation_mode, source_manifest_checksum, generated_at)
                   VALUES (1, 'coh-1008', 1, '2026-09-01', 1, '2330', 'TWSE', '{}', 75.0, '{}', '{}', '{}',
                           0.02, 'tradable', 'v1', 'canonical', '2026-09-01', '2026-09-10', 'sig1', 't1',
                           'purged_oof', 'chk1', '2026-09-01 00:00:00'),
                          (2, 'coh-1008', 1, '2026-09-02', 2, '2317', 'TWSE', '{}', 70.0, '{}', '{}', '{}',
                           0.01, 'tradable', 'v1', 'canonical', '2026-09-02', '2026-09-11', 'sig1', 't1',
                           'purged_oof', 'chk1', '2026-09-02 00:00:00')"""
            )
        self.pg_conn.commit()

        class _MemStore:
            def __init__(self) -> None:
                self.blobs: dict[str, bytes] = {}

            def put(self, path: Path, checksum: str) -> str:
                key = f"oof-storage-cold/v1/{checksum}.json.gz"
                self.blobs[key] = path.read_bytes()
                return key

            def download(self, key: str, path: Path) -> None:
                path.write_bytes(self.blobs[key])

        store = _MemStore()
        now = dt.datetime(2026, 12, 27, 12, 0, 0, tzinfo=dt.timezone.utc)

        for tbl, day in OOF_TABLES.items():
            # 1. Run REAL archive_storage_chunk(limit=1) through pg_d1_adapter: exercises DDL,
            #    pragma_table_info, chunk SELECT, fresh readback, AND backlog_remaining (1860cf2f13550348)!
            receipt = archive_storage_chunk(
                query=lambda sql, params: self._pg_query("learning", sql, params),
                store=store,
                table=tbl,
                cohort_id="coh-1008",
                cutoff_date="2026-10-01",
                after_rowid=0,
                limit=1,
                now=now,
            )
            self.assertEqual(receipt["status"], "verified", tbl)
            self.assertEqual(receipt["row_count"], 1, tbl)
            self.assertEqual(receipt["next_rowid"], 1, tbl)
            self.assertTrue(receipt["backlog_remaining"], f"expected backlog_remaining=True for {tbl}")

            # 2. Run REAL archive_storage_chunk after last rowid -> exercises empty-branch pending check (5ecf216e445c217d)!
            done = archive_storage_chunk(
                query=lambda sql, params: self._pg_query("learning", sql, params),
                store=store,
                table=tbl,
                cohort_id="coh-1008",
                cutoff_date="2026-10-01",
                after_rowid=2,
                limit=250,
                now=now,
            )
            self.assertEqual(done["status"], "no_eligible_rows", tbl)
            self.assertFalse(done["backlog_remaining"], tbl)

    def test_live_03_native_bootstrap_3_system_queries_via_adapter(self) -> None:
        """Holes #4, #5, #6: list_tables ([]), list_auxiliary ([]), and pragma_table_info(?) ([table])."""
        list_tables_d1 = "SELECT name,sql FROM sqlite_master WHERE type='table' AND sql IS NOT NULL ORDER BY name"
        list_aux_d1 = "SELECT name,tbl_name,sql FROM sqlite_master WHERE type IN ('index','trigger') AND sql IS NOT NULL ORDER BY name"
        table_info_d1 = 'SELECT cid, name, type, "notnull", dflt_value, pk FROM pragma_table_info(?)'

        for dom in ("core", "execution", "learning", "market", "ops", "paper", "research"):
            trows = self._pg_query(dom, list_tables_d1, [])
            self.assertGreater(len(trows), 0, f"list_tables empty for {dom}")
            for row in trows:
                self.assertIn("name", row)
                self.assertIn("sql", row)
                self.assertEqual(row["sql"], NATIVE_BOOTSTRAP_PG_SCHEMA_SOURCE)
            arows = self._pg_query(dom, list_aux_d1, [])
            self.assertIsInstance(arows, list)

        # Verify paper_accounts, paper_orders, premarket_serving_predictions_v1, stocks, daily_recommendations
        for dom, tbl in (
            ("paper", "paper_accounts"),
            ("paper", "paper_orders"),
            ("paper", "premarket_serving_predictions_v1"),
            ("core", "stocks"),
            ("core", "daily_recommendations"),
        ):
            d1_cols = self._sqlite_query(dom, table_info_d1, [tbl])
            pg_cols = self._pg_query(dom, table_info_d1, [tbl])
            self.assertEqual(
                [(r["name"], int(r["pk"])) for r in pg_cols],
                [(r["name"], int(r["pk"])) for r in d1_cols],
                f"table_info column/PK parity mismatch for {dom}.{tbl}",
            )
            self.assertNotIn("legacy_rowid", [r["name"] for r in pg_cols])
            # Verify integer_key detection matches SQLite exactly!
            d1_pk = [r for r in sorted(d1_cols, key=lambda c: c["pk"]) if r["pk"]]
            pg_pk = [r for r in sorted(pg_cols, key=lambda c: c["pk"]) if r["pk"]]
            d1_is_int = len(d1_pk) == 1 and str(d1_pk[0]["type"]).upper() == "INTEGER"
            pg_is_int = len(pg_pk) == 1 and str(pg_pk[0]["type"]).upper() == "INTEGER"
            self.assertEqual(pg_is_int, d1_is_int, f"integer_key mismatch on {dom}.{tbl}")

    def test_live_04_native_bootstrap_all_38_tables_58_paging_queries_via_adapter(self) -> None:
        """Holes #7, #8, #9: ALL 36 paper tables + stocks + daily_recommendations execute cleanly on live PG16."""
        # Seed representative rows in both SQLite and PG16 to prove non-empty row + column parity
        self.scons["paper"].execute("DELETE FROM paper_accounts")
        self.scons["paper"].execute("INSERT INTO paper_accounts(id, cash, initial_cash) VALUES (1, 100000, 100000)")
        self.scons["paper"].execute("DELETE FROM premarket_serving_predictions_v1")
        self.scons["paper"].execute(
            """INSERT INTO premarket_serving_predictions_v1
               (prediction_date, stock_id, producer_run_id, model_name, entry_price,
                stop_loss, target1, target2, forecast_data, execution_checksum, generated_at)
               VALUES ('2026-12-27', 1, 'run-1', 'ensemble', 100.0, 95.0, 105.0, 110.0, '{}', 'chk-1', '2026-12-27 08:00:00')"""
        )
        self.scons["core"].execute("DELETE FROM stocks")
        self.scons["core"].execute("INSERT INTO stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE')")
        with self.pg_conn.cursor() as cur:
            cur.execute("DELETE FROM paper.paper_accounts")
            cur.execute("INSERT INTO paper.paper_accounts(id, cash, initial_cash) VALUES (1, 100000, 100000)")
            cur.execute("DELETE FROM paper.premarket_serving_predictions_v1")
            cur.execute(
                """INSERT INTO paper.premarket_serving_predictions_v1
                   (prediction_date, stock_id, producer_run_id, model_name, entry_price,
                    stop_loss, target1, target2, forecast_data, execution_checksum, generated_at)
                   VALUES ('2026-12-27', 1, 'run-1', 'ensemble', 100.0, 95.0, 105.0, 110.0, '{}', 'chk-1', '2026-12-27 08:00:00')"""
            )
            cur.execute("DELETE FROM core.stocks")
            cur.execute("INSERT INTO core.stocks(id, symbol, name, market) VALUES (1, '2330', 'TSMC', 'TWSE')")
        self.pg_conn.commit()

        executed = 0
        for dom, tbl, where_col, pk_cols, is_int_key, _explicit_cols in _NATIVE_BOOTSTRAP_PG_TABLE_SPECS:
            where_sql = f" WHERE {where_col}=?" if where_col else ""
            w_args: list[Any] = ["2026-12-27"] if where_col == "date" else ([1] if where_col else [])
            if is_int_key:
                key = pk_cols[0]
                after_sql = f"{' AND ' if where_sql else ' WHERE '}{key}>?"
                sql_init = f"SELECT * FROM {tbl} NOT INDEXED{where_sql} ORDER BY {key} LIMIT ?"
                sql_cur = f"SELECT * FROM {tbl} NOT INDEXED{where_sql}{after_sql} ORDER BY {key} LIMIT ?"
                pg_init = self._pg_query(dom, sql_init, [*w_args, 1000])
                pg_cur = self._pg_query(dom, sql_cur, [*w_args, 0, 1000])
                d1_init = self._sqlite_query(dom, sql_init, [*w_args, 1000])
                d1_cur = self._sqlite_query(dom, sql_cur, [*w_args, 0, 1000])
                self.assertEqual(len(pg_init), len(d1_init), f"{dom}.{tbl} initial row count mismatch")
                self.assertEqual(len(pg_cur), len(d1_cur), f"{dom}.{tbl} cursor row count mismatch")
                for row in (*pg_init, *pg_cur):
                    self.assertNotIn("legacy_rowid", row, f"legacy_rowid leaked on {dom}.{tbl}")
                if tbl in ("paper_accounts", "stocks"):
                    self.assertEqual(len(pg_init), 1)
                    self.assertEqual(pg_init[0]["id"], 1)
                executed += 2
            else:
                sql_off = f"SELECT * FROM {tbl}{where_sql} ORDER BY {','.join(pk_cols)} LIMIT ? OFFSET ?"
                pg_off = self._pg_query(dom, sql_off, [*w_args, 1000, 0])
                d1_off = self._sqlite_query(dom, sql_off, [*w_args, 1000, 0])
                self.assertEqual(len(pg_off), len(d1_off), f"{dom}.{tbl} offset row count mismatch")
                for row in pg_off:
                    self.assertNotIn("legacy_rowid", row, f"legacy_rowid leaked on {dom}.{tbl}")
                if tbl == "premarket_serving_predictions_v1":
                    self.assertEqual(len(pg_off), 1)
                    self.assertEqual(set(pg_off[0].keys()), set(d1_off[0].keys()))
                executed += 1
        self.assertEqual(executed, 58)

    def test_live_05_capture_native_bootstrap_same_private_state_as_d1(self) -> None:
        """The real caller, end to end: PG rows + schema must build the same private SQLite state as D1."""
        ownership: dict[str, str] = {}
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT nspname, relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE relkind = 'r' AND nspname = ANY(%s)", (list(self.scons),))
            pg_tables = {(d, t) for d, t in cur.fetchall()}
        for dom, scon in self.scons.items():
            for (name,) in [tuple(r) for r in scon.execute("SELECT name FROM sqlite_master WHERE type='table'")]:
                if (dom, name) in pg_tables:
                    ownership.setdefault(name, dom)
        seeds = [
            ("paper", "paper_accounts", ("id", "cash", "initial_cash"), [(1, 100000, 100000), (2, 777, 777)]),
            ("core", "stocks", ("id", "symbol", "name", "market"), [(1, "AAAA", "a", "TWSE")]),
            ("core", "daily_recommendations", ("date", "stock_id", "symbol", "name", "rank", "score", "reason"),
             [("2026-12-25", 1, "AAAA", "a", 1, 50, "seed")]),
            # > 2 pages, one table per paging style
            ("paper", "paper_settlements", ("id", "account_id", "order_id", "symbol", "side", "amount", "trade_date",
                                           "settlement_date"),
             [(i, 1 if i % 7 else 2, i, "AAAA", "sell", 1.5, "2026-12-24", "2026-12-28") for i in range(2501, 0, -1)]),
            ("paper", "paper_corporate_sessions_v1", ("account_id", "session_date", "source_checksum", "processed_at"),
             [(1, (dt.date(2020, 1, 1) + dt.timedelta(days=(i * 7) % 2501)).isoformat(), "c", "2026-12-24") for i in range(2501)]),
        ]
        with self.pg_conn.cursor() as cur:
            cur.execute("SET session_replication_role = replica")
            for dom, tbl, cols, rows in seeds:
                scon = self.scons[dom]
                scon.execute(f"DELETE FROM {tbl}")
                cur.execute(f"TRUNCATE {dom}.{tbl} CASCADE")
                scon.executemany(f"INSERT INTO {tbl}({','.join(cols)}) VALUES({','.join('?' * len(cols))})", rows)
                scon.row_factory = sqlite3.Row
                full = [dict(r) for r in scon.execute(f"SELECT * FROM {tbl}")]
                names = list(full[0])
                cur.executemany(
                    f"INSERT INTO {dom}.{tbl}({','.join(names)}) VALUES({','.join(['%s'] * len(names))})",
                    [tuple(r.values()) for r in full],
                )
            cur.execute("SET session_replication_role = DEFAULT")
            for dom, tbl, *_ in _NATIVE_BOOTSTRAP_PG_TABLE_SPECS:  # nothing left over from the other tests
                if tbl not in {s[1] for s in seeds}:
                    cur.execute(f"TRUNCATE {dom}.{tbl} CASCADE")
                    self.scons[dom].execute(f"DELETE FROM {tbl}")
        self.pg_conn.commit()
        states = [
            capture_native_bootstrap(
                domain_queries={d: (lambda sql, params, d=d: run(d, sql, params)) for d in self.scons},
                ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
            )
            for run in (self._sqlite_query, self._pg_query)
        ]
        self.assertEqual(states[0]["state_sql"].count("INSERT INTO \"paper_settlements\""), 2144)
        self.assertEqual(states[0]["state_sql"].count("INSERT INTO \"paper_corporate_sessions_v1\""), 2501)
        self.assertIn("RAISE(ABORT, 'p5_rearm_audit_is_append_only')", states[1]["state_sql"])
        self.assertEqual(states[0]["domain_schema_checksums"], {})
        expected_schema_shas = {
            dom: hashlib.sha256((REPO_ROOT / f"worker/domain-schemas/{dom}.sql").read_bytes()).hexdigest()
            for dom in sorted(set(ownership.values()))
        }
        self.assertEqual(states[1]["domain_schema_checksums"], expected_schema_shas)
        self.assertEqual(states[1]["state_sql"], states[0]["state_sql"])
        self.assertEqual(
            {k: v for k, v in states[1].items() if k != "domain_schema_checksums"},
            {k: v for k, v in states[0].items() if k != "domain_schema_checksums"},
        )

    def test_live_06_capture_native_bootstrap_rejects_pg_extra_column_on_live_pg16(self) -> None:
        """SA decision #1 live PG16 proof: extra PG column (even on empty or SELECT * table) fails closed."""
        ownership: dict[str, str] = {}
        with self.pg_conn.cursor() as cur:
            cur.execute("SELECT nspname, relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                        "WHERE relkind = 'r' AND nspname = ANY(%s)", (list(self.scons),))
            pg_tables = {(d, t) for d, t in cur.fetchall()}
        for dom, scon in self.scons.items():
            for (name,) in [tuple(r) for r in scon.execute("SELECT name FROM sqlite_master WHERE type='table'")]:
                if (dom, name) in pg_tables:
                    ownership.setdefault(name, dom)

        for target_table in ("paper_exit_intents", "paper_accounts"):
            try:
                with self.pg_conn.cursor() as cur:
                    cur.execute(f"ALTER TABLE paper.{target_table} ADD COLUMN pg_drift_extra_col TEXT")
                self.pg_conn.commit()
                with self.assertRaisesRegex(
                    ValueError, f"native_bootstrap_domain_schema_columns_extra:{target_table}:pg_drift_extra_col"
                ):
                    capture_native_bootstrap(
                        domain_queries={d: (lambda sql, params, d=d: self._pg_query(d, sql, params)) for d in self.scons},
                        ownership=ownership, account_id=1, signal_date="2026-12-25", frozen_kv={},
                    )
            finally:
                with self.pg_conn.cursor() as cur:
                    cur.execute(f"ALTER TABLE paper.{target_table} DROP COLUMN IF EXISTS pg_drift_extra_col")
                self.pg_conn.commit()


if __name__ == "__main__":
    unittest.main()
