#!/usr/bin/env python3
"""Card #1047 (cloudsql-migration): Live PostgreSQL 16 verification for:
  1. `pendingBuyStore.ts:250` (`PRAGMA table_info(pending_buy_items)` -> `information_schema.columns`)
  2. `screenerSeedPersistence.ts:26,28` (`sqlite_master` + `sqlite_sequence` -> PG16 DDL synthesis & sequence,
     verified end-to-end by feeding the PG-captured pre-write packet into REAL `screener_core_replay.replay_core_upsert`)
  3. `retention_archive.py:272` (`sqlite_master` -> PG16 DDL synthesis, verified end-to-end by restoring a
     legacy archive WITHOUT `source_schema_sql` via REAL `create_history_projection_table` +
     `insert_history_projection_row`, incl. nullable added column PASS and NOT NULL added column REJECT)
  4. SHA-256 lockfile verification (`p_card1047_parity_sha_lock.json`)
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import unittest
from pathlib import Path
from typing import Any

import psycopg

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(CLOUDSQL_DIR), str(TESTS_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p_card1047_sql_catalog import load_card1047_sql_pairs  # noqa: E402
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

PG_DSN = os.environ.get(
    "CLOUDSQL_TEST_PG_DSN",
    os.environ.get("SV_PG_TEST_DSN", "postgresql://postgres@127.0.0.1:55558/sv_test_1047"),
)
SHA_LOCK_PATH = CLOUDSQL_DIR / "p_card1047_parity_sha_lock.json"
DOMAINS = ("paper", "core", "market", "ops")


def _pg_query(conn: psycopg.Connection[Any], sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    ps = list(params or [])
    q = re.sub(r"\$(\d+)", "%s", sql.replace("%", "%%"))
    with conn.cursor() as cur:
        cur.execute(q, ps) if ps else cur.execute(q)
        if cur.description is None:
            return []
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


class TestCard1047LivePg16(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        assert_safe_local_test_dsn(PG_DSN)
        cls.pairs = load_card1047_sql_pairs(REPO_ROOT)
        cls.by_id = {p.statement_id: p for p in cls.pairs}
        cls.pg_conn = psycopg.connect(PG_DSN, autocommit=False)
        cls.sconns: dict[str, sqlite3.Connection] = {}
        for dom in DOMAINS:
            cls.sconns[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        cls.pg_conn.commit()

    @classmethod
    def tearDownClass(cls) -> None:
        for sc in cls.sconns.values():
            sc.close()
        cls.pg_conn.close()

    def test_01_pending_buy_has_debate_turns_column_parity(self) -> None:
        pair = self.by_id["card1047.pending_buy_store.has_debate_turns_column"]
        sq_names = [r[1] for r in self.sconns["paper"].execute(pair.d1_sql).fetchall()]
        pg_names = [r["name"] for r in _pg_query(self.pg_conn, pair.pg_sql)]
        self.assertIn("debate_turns_json", sq_names)
        self.assertIn("debate_turns_json", pg_names)
        # PG includes every SQLite column (plus optional legacy_rowid if any)
        self.assertTrue(set(sq_names).issubset(set(pg_names)))

    def test_02_screener_seed_persistence_pg_capture_replays_in_screener_core_replay(self) -> None:
        from services.screener_core_replay import replay_core_upsert

        p_schema = self.by_id["card1047.screener_seed_persistence.daily_recs_schema"]
        p_seq = self.by_id["card1047.screener_seed_persistence.daily_recs_sequence"]

        # Seed a stock and a prior daily_recommendations row on PG16 so sequence > 0
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO core.stocks (id, symbol, name, market, sector) VALUES (%s, %s, %s, %s, %s)",
                (101, "2330", "TSMC", "TWSE", "Semiconductor"),
            )
            cur.execute(
                "INSERT INTO core.daily_recommendations (date, stock_id, symbol, name, sector, rank, score, reason) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                ("2026-12-30", 101, "2330", "TSMC", "Semiconductor", 1, 88.5, "prior"),
            )
            inserted_id = int(cur.fetchone()[0])
        self.pg_conn.commit()

        schema_rows = _pg_query(self.pg_conn, p_schema.pg_sql)
        seq_rows = _pg_query(self.pg_conn, p_seq.pg_sql)
        self.assertEqual(len(schema_rows), 1)
        self.assertEqual(len(seq_rows), 1)
        table_sql = str(schema_rows[0]["sql"])
        seq_val = int(seq_rows[0]["seq"])
        self.assertGreaterEqual(seq_val, inserted_id)

        # Feed PG-synthesized table_sql + seq into REAL screener_core_replay.replay_core_upsert!
        before = {
            "schema_version": "screener-core-before-write-v1",
            "signal_date": "2026-12-30",
            "symbols": ["2330"],
            "table_sql": table_sql,
            "sequence": seq_val,
            "stock_rows": [{"id": 101, "symbol": "2330", "name": "TSMC", "sector": "Semiconductor", "market": "TWSE"}],
            "daily_rows": [
                {
                    "id": inserted_id,
                    "date": "2026-12-30",
                    "stock_id": 101,
                    "symbol": "2330",
                    "name": "TSMC",
                    "sector": "Semiconductor",
                    "rank": 1,
                    "score": 88.5,
                    "reason": "prior",
                }
            ],
            "knowledge_scope": "observed_before_seed_write_not_historical_asof",
        }
        upsert_sql = (
            "INSERT INTO daily_recommendations ("
            "date, stock_id, symbol, name, sector, industry, rank, score, signal, confidence, reason, watch_points, "
            "has_buy_signal, current_price, foreign_net_5d, trust_net_5d, rsi14, macd_hist, sector_rank, chip_score"
            ") VALUES (?1, (SELECT id FROM stocks WHERE symbol=?2), ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, 0.0) "
            "ON CONFLICT(date, stock_id) DO UPDATE SET score=excluded.score, reason=excluded.reason"
        )
        bindings = [[
            "2026-12-30", "2330", "2330", "TSMC", "Semiconductor", "Foundry",
            1, 92.0, "BUY", 0.9, "updated-seed", None, 1, 950.0, 100.0, 50.0, 60.0, 1.2, "A",
        ]]
        replayed = replay_core_upsert(before, upsert_sql, bindings, observed_at="2026-12-30T06:00:00Z")
        self.assertEqual(len(replayed), 1)
        self.assertEqual(replayed[0]["symbol"], "2330")
        self.assertEqual(replayed[0]["score"], 92.0)
        self.assertEqual(replayed[0]["reason"], "updated-seed")

    def test_02b_same_day_rerun_existing_and_new_symbol_replay_id_parity(self) -> None:
        """CR r1 SA #3: Same-day rerun with 1 existing symbol + 1 new symbol matches live PG16 IDs,
        and mutating sequence to 0 or MAX(id) (after a deleted row creates a sequence gap) fails RED.
        """
        from services.screener_core_replay import replay_core_upsert

        p_schema = self.by_id["card1047.screener_seed_persistence.daily_recs_schema"]
        p_seq = self.by_id["card1047.screener_seed_persistence.daily_recs_sequence"]

        # Seed stocks 102 (2317) and a deleted temporary row on PG16 so sequence > MAX(id)!
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO core.stocks (id, symbol, name, market, sector) VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
                (102, "2317", "Hon Hai", "TWSE", "EMS"),
            )
            cur.execute(
                "INSERT INTO core.daily_recommendations (date, stock_id, symbol, name, sector, rank, score, reason) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s) RETURNING id",
                ("2026-12-29", 102, "2317", "Hon Hai", "EMS", 2, 70.0, "temp-gap"),
            )
            deleted_gap_id = int(cur.fetchone()[0])
            cur.execute("DELETE FROM core.daily_recommendations WHERE id = %s", (deleted_gap_id,))
            cur.execute("SELECT id FROM core.daily_recommendations WHERE date = '2026-12-30' AND stock_id = 101")
            existing_2330_id = int(cur.fetchone()[0])
        self.pg_conn.commit()

        table_sql = str(_pg_query(self.pg_conn, p_schema.pg_sql)[0]["sql"])
        seq_val = int(_pg_query(self.pg_conn, p_seq.pg_sql)[0]["seq"])
        self.assertGreaterEqual(seq_val, deleted_gap_id)
        self.assertGreater(seq_val, existing_2330_id, "Sequence must exceed MAX(id) after deleted row")

        # Execute the real same-day rerun on live PG16 (1 existing 2330 updated + 1 new 2317 inserted)
        with self.pg_conn.cursor() as cur:
            cur.execute(
                "INSERT INTO core.daily_recommendations "
                "(date, stock_id, symbol, name, sector, industry, rank, score, signal, confidence, reason, watch_points, "
                "has_buy_signal, current_price, foreign_net_5d, trust_net_5d, rsi14, macd_hist, sector_rank, chip_score) "
                "VALUES (%s, (SELECT id FROM core.stocks WHERE symbol=%s), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 0.0) "
                "ON CONFLICT (date, stock_id) DO UPDATE SET score=EXCLUDED.score, reason=EXCLUDED.reason RETURNING id",
                ("2026-12-30", "2330", "2330", "TSMC", "Semiconductor", "Foundry", 1, 95.0, "BUY", 0.92, "rerun-existing", None, 1, 960.0, 120.0, 60.0, 62.0, 1.4, "A"),
            )
            pg_id_2330 = int(cur.fetchone()[0])
            cur.execute(
                "INSERT INTO core.daily_recommendations "
                "(date, stock_id, symbol, name, sector, industry, rank, score, signal, confidence, reason, watch_points, "
                "has_buy_signal, current_price, foreign_net_5d, trust_net_5d, rsi14, macd_hist, sector_rank, chip_score) "
                "VALUES (%s, (SELECT id FROM core.stocks WHERE symbol=%s), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 0.0) "
                "ON CONFLICT (date, stock_id) DO UPDATE SET score=EXCLUDED.score, reason=EXCLUDED.reason RETURNING id",
                ("2026-12-30", "2317", "2317", "Hon Hai", "EMS", "Assembly", 2, 84.0, "BUY", 0.81, "rerun-new", None, 1, 210.0, 80.0, 30.0, 55.0, 0.7, "B"),
            )
            pg_id_2317 = int(cur.fetchone()[0])
        self.pg_conn.rollback()  # keep DB clean after reading real PG next IDs

        def _make_before(seq_override: int) -> dict[str, Any]:
            return {
                "schema_version": "screener-core-before-write-v1",
                "signal_date": "2026-12-30",
                "symbols": ["2317", "2330"],
                "table_sql": table_sql,
                "sequence": seq_override,
                "stock_rows": [
                    {"id": 101, "symbol": "2330", "name": "TSMC", "sector": "Semiconductor", "market": "TWSE"},
                    {"id": 102, "symbol": "2317", "name": "Hon Hai", "sector": "EMS", "market": "TWSE"},
                ],
                "daily_rows": [
                    {
                        "id": existing_2330_id,
                        "date": "2026-12-30",
                        "stock_id": 101,
                        "symbol": "2330",
                        "name": "TSMC",
                        "sector": "Semiconductor",
                        "rank": 1,
                        "score": 88.5,
                        "reason": "prior",
                    }
                ],
                "knowledge_scope": "observed_before_seed_write_not_historical_asof",
            }

        upsert_sql = (
            "INSERT INTO daily_recommendations ("
            "date, stock_id, symbol, name, sector, industry, rank, score, signal, confidence, reason, watch_points, "
            "has_buy_signal, current_price, foreign_net_5d, trust_net_5d, rsi14, macd_hist, sector_rank, chip_score"
            ") VALUES (?1, (SELECT id FROM stocks WHERE symbol=?2), ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, 0.0) "
            "ON CONFLICT(date, stock_id) DO UPDATE SET score=excluded.score, reason=excluded.reason"
        )
        bindings = [
            ["2026-12-30", "2330", "2330", "TSMC", "Semiconductor", "Foundry", 1, 95.0, "BUY", 0.92, "rerun-existing", None, 1, 960.0, 120.0, 60.0, 62.0, 1.4, "A"],
            ["2026-12-30", "2317", "2317", "Hon Hai", "EMS", "Assembly", 2, 84.0, "BUY", 0.81, "rerun-new", None, 1, 210.0, 80.0, 30.0, 55.0, 0.7, "B"],
        ]

        replayed = replay_core_upsert(_make_before(seq_val), upsert_sql, bindings, observed_at="2026-12-30T06:00:00Z")
        by_sym = {r["symbol"]: r for r in replayed}
        self.assertEqual(by_sym["2330"]["id"], pg_id_2330)
        self.assertEqual(by_sym["2317"]["id"], pg_id_2317)

        # Mutation RED 1: sequence=0 is rejected fail-closed by replay_core_upsert
        with self.assertRaisesRegex(ValueError, "atomic_core_prior_identity_invalid"):
            replay_core_upsert(_make_before(0), upsert_sql, bindings, observed_at="2026-12-30T06:00:00Z")

        # Mutation RED 2: sequence=MAX(id) (ignoring deleted-row sequence advance) diverges on new symbol ID
        mut_max = {r["symbol"]: r for r in replay_core_upsert(_make_before(existing_2330_id), upsert_sql, bindings, observed_at="2026-12-30T06:00:00Z")}
        self.assertNotEqual(mut_max["2317"]["id"], pg_id_2317, "seq=MAX(id) mutation must diverge on replay id")

    def test_03_retention_archive_legacy_restore_from_pg16(self) -> None:
        from services.retention_archive import (
            create_history_projection_table,
            insert_history_projection_row,
        )

        p_mkt = self.by_id["card1047.retention_archive.legacy_table_schema_market"]

        def pg_query_source(d1_sql: str, params: list[Any]) -> list[dict[str, Any]]:
            self.assertEqual(d1_sql, p_mkt.d1_sql)
            return _pg_query(self.pg_conn, p_mkt.pg_sql, params)

        # Case A: Legacy archive (NO source_schema_sql) for `market.market_trading_sessions`
        legacy_payload = {
            "schema_version": "d1-retention-hot-window-drain-v1",
            "policy_id": "pol-mkt",
            "dataset_id": "market_trading_sessions",
            "source_domain": "market",
            "cutoff_date": "2026-12-30",
            "rows": [
                {
                    "__cursor_key": 1,
                    "__archive_date": "2026-12-01",
                    "session_date": "2026-12-01",
                    "source": "finlab",
                    "sample_size": 1000,
                    "materialized_at": "2026-12-01 08:00:00",
                }
            ],
        }
        mem = sqlite3.connect(":memory:")
        try:
            create_history_projection_table(mem, legacy_payload, pg_query_source)
            row_data = {k: v for k, v in legacy_payload["rows"][0].items() if not k.startswith("__")}
            insert_history_projection_row(mem, "market_trading_sessions", row_data)
            restored = mem.execute("SELECT session_date, source, sample_size FROM market_trading_sessions").fetchall()
            self.assertEqual(restored, [("2026-12-01", "finlab", 1000)])
        finally:
            mem.close()

        # Case B: Legacy archive missing a nullable added column (`adj_close` in `canonical_market_daily`) -> PASS
        legacy_partial = {
            "schema_version": "d1-retention-hot-window-drain-v1",
            "policy_id": "pol-mkt",
            "dataset_id": "canonical_market_daily",
            "source_domain": "market",
            "cutoff_date": "2026-12-30",
            "rows": [
                {
                    "__cursor_key": 1,
                    "__archive_date": "2026-12-01",
                    "stock_id": "2330",
                    "date": "2026-12-01",
                    "source": "finlab.price",
                    "lineage_json": "{}",
                    "as_of_date": "2026-12-01",
                    "created_at": "2026-12-01 08:00:00",
                }
            ],
        }
        mem2 = sqlite3.connect(":memory:")
        try:
            create_history_projection_table(mem2, legacy_partial, pg_query_source)
            row_data2 = {k: v for k, v in legacy_partial["rows"][0].items() if not k.startswith("__")}
            insert_history_projection_row(mem2, "canonical_market_daily", row_data2)
            out2 = mem2.execute("SELECT stock_id, adj_close FROM canonical_market_daily").fetchall()
            self.assertEqual(out2, [("2330", None)])
        finally:
            mem2.close()

        # Case C: Legacy archive missing a NOT NULL column (`source`) -> MUST REJECT with mismatch!
        legacy_bad = {
            "schema_version": "d1-retention-hot-window-drain-v1",
            "policy_id": "pol-mkt",
            "dataset_id": "market_trading_sessions",
            "source_domain": "market",
            "cutoff_date": "2026-12-30",
            "rows": [
                {
                    "__cursor_key": 1,
                    "__archive_date": "2026-12-01",
                    "session_date": "2026-12-01",
                    "sample_size": 1000,
                    "materialized_at": "2026-12-01 08:00:00",
                }
            ],
        }
        mem3 = sqlite3.connect(":memory:")
        try:
            with self.assertRaisesRegex(ValueError, "retention_history_legacy_columns_mismatch"):
                create_history_projection_table(mem3, legacy_bad, pg_query_source)
        finally:
            mem3.close()

    def test_04_sha_lockfile_verify(self) -> None:
        entries = {p.statement_id: (p.d1_sql, p.pg_sql) for p in self.pairs}
        if os.environ.get("SV_UPDATE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        mismatches = verify_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        self.assertEqual(mismatches, [], f"SHA lockfile mismatches: {mismatches}")


if __name__ == "__main__":
    unittest.main()
