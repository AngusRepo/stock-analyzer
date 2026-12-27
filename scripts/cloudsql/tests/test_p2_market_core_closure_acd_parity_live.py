#!/usr/bin/env python3
"""Card #955 Closure Items A + D: Live PG16 Parity, Tie-Breaker & 2-Connection `predictions` Lock Proof.

Runs against an isolated local PostgreSQL 16 instance (`LC_COLLATE=C`, e.g. port 55527):
  - `test_01_all_21_closure_a_pairs_sqlite_vs_pg_parity`:
      Full SQLite vs PG16 row-by-row, column-by-column parity across ALL 21 live pairs
      covering ALL 17 D1-connected statements in Closure Item A (`haltedHoldings.ts` 12 stmts
      [1 core + 6 market + 5 uncovered paper] -> 15 pairs, `rotcToListedAudit.ts` 3 stmts -> 3 pairs,
      `news_sentiment_buckets.py` 1 stmt -> 2 pairs, `twNewsIngest.ts` 1 write -> 1 pair).
  - `test_02_tie_breakers_under_seq_scan_ctid_perturbation_and_flip_mutation_red`:
      Disables index/bitmap scans (`enable_indexscan=off`, `enable_bitmapscan=off`), perturbs
      PG heap `ctid` order, proves deterministic tie-breaking matches SQLite, and proves
      flipping any tie-breaker fails RED.
  - `test_03_live_sql_mutation_red`:
      Mutates real PG predicates from the catalog and proves live parity catches every mutation RED.
  - `test_04_item_d_predictions_verify_service_vs_retention_2conn_race_and_lock_drop_red`:
      REAL 2-connection PG16 proof for `ml-controller/services/verify_service.py:1220`
      (`clear_verification_labels` and `write_verified_predictions`) vs `retentionExactRows.ts` (`buildExactRetentionDeletePg`)
      and `recommendation_service.py` (`prune_predictions_outside_universe`):
        * WITHOUT shared lock: both verify writes reproduce a REAL PG16 deadlock (`40P01`)!
        * WITH shared lock (`VERIFY_PREDICTIONS_LOCK_TIMEOUT_PG_SQL` +
          `VERIFY_PREDICTIONS_ADVISORY_LOCK_PG_SQL('learning', 'predictions')` +
          `build_verify_predictions_row_lock_pg_sql`): BOTH orderings serialize cleanly with 0 errors.
  - `test_05_item_d_predictions_routes_other_5401_2conn_disjoint_proof`:
      REAL 2-connection PG16 proof for `worker/src/routes/other.ts:5401`
      (`OTHER_ML_INSERT_MANUAL_PREDICTION_PG_SQL`) vs `retentionExactRows.ts`,
      `recommendation_service.py`, and `verify_service.py` across BOTH orderings (6 runs):
      empirically proves `other.ts:5401` (`model_name='Ensemble'`, `prediction_date IS NULL`,
      fresh surrogate `id`) NEVER overwrites, loses updates, aborts CAS, or deadlocks.
  - `test_06_sha_lockfile_verify`:
      Generates (when `SV_UPDATE_SHA_LOCK=1`) or verifies `p2_market_core_closure_acd_parity_sha_lock.json`.
"""
from __future__ import annotations

import hashlib
import itertools
import json
import os
import re
import sqlite3
import sys
import threading
import time
import types
import unittest
from pathlib import Path
from typing import Any

import psycopg
from psycopg import errors as pg_errors

TESTS_DIR = Path(__file__).resolve().parent
CLOUDSQL_DIR = TESTS_DIR.parent
REPO_ROOT = CLOUDSQL_DIR.parents[1]
ML_CONTROLLER_DIR = REPO_ROOT / "ml-controller"

for _p in (str(CLOUDSQL_DIR), str(ML_CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from p2_market_core_closure_a_sql_catalog import (  # noqa: E402
    ClosureASqlPair,
    load_all_closure_a_sql_pairs,
)
from pg_native_parity import (  # noqa: E402
    assert_safe_local_test_dsn,
    bootstrap_domain_schemas_for_parity,
    verify_parity_sha_lockfile,
    write_parity_sha_lockfile,
)

PG_DSN = os.environ.get(
    "CLOUDSQL_TEST_PG_DSN",
    os.environ.get("SV_PG_TEST_DSN", "postgresql://postgres@127.0.0.1:55527/sv_test_955_acd"),
)
SHA_LOCK_PATH = CLOUDSQL_DIR / "p2_market_core_closure_acd_parity_sha_lock.json"

COVERED_STATEMENT_IDS: frozenset[str] = frozenset(
    {
        "halted.active_halt_lookup.live_2sym",
        "halted.active_halt_lookup.hist_2sym",
        "halted.session_stock_price",
        "halted.session_canonical_price",
        "halted.any_session_close",
        "halted.market_close_sample_core_universe",
        "halted.market_close_sample_core",
        "halted.market_close_sample_core_legacy",
        "halted.market_close_count_3ids",
        "halted.prior_last_close",
        "halted.share_conversions_2sym",
        "halted.opening_basis",
        "halted.corporate_entitlements",
        "halted.suspension_conversions",
        "halted.no_order_dedup_lookup",
        "rotc_audit.active_symbols",
        "rotc_audit.recent_sessions",
        "rotc_audit.traded_symbols_2sym",
        "news_sentiment.group_all",
        "news_sentiment.group_scoped_2",
        "tw_news.insert",
    }
)

# Production PG SQL constants for Item D opponents & subjects
VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL = """
UPDATE learning.predictions
   SET actual_direction = NULL,
       actual_price = NULL,
       direction_correct = NULL,
       price_error_pct = NULL,
       actual_return_pct = NULL,
       trade_outcome = NULL,
       trade_pnl_pct = NULL,
       trade_pnl_r = NULL,
       max_favorable_pct = NULL,
       max_adverse_pct = NULL,
       verification_label_schema_version = NULL,
       verification_label_entry_price = NULL,
       verification_label_end_date = NULL,
       verification_label_known_date = NULL,
       verified_at = NULL
 WHERE id = $1
""".strip()

OTHER_ML_INSERT_MANUAL_PREDICTION_PG_SQL = """
INSERT INTO learning.predictions
  (stock_id, model_name, horizon, direction_accuracy, forecast_data, trade_signal, entry_price, stop_loss, target1, target2, best_model, created_at)
VALUES ($1, 'Ensemble', 14, $2, $3, $4, $5, $6, $7, $8, 1, to_char((statement_timestamp() AT TIME ZONE 'UTC'), 'YYYY-MM-DD HH24:MI:SS'))
""".strip()

RETENTION_PREDICTIONS_CAS_DELETE_PG_SQL = """
WITH expected AS MATERIALIZED (
  SELECT value FROM jsonb_array_elements($1::text::jsonb) AS j(value)
),
matched AS MATERIALIZED (
  SELECT learning.predictions.id AS row_key
    FROM learning.predictions
    JOIN expected ON learning.predictions.id = (expected.value ->> '__cursor_key')::bigint
   WHERE learning.predictions.direction_correct IS NOT DISTINCT FROM (expected.value ->> 'direction_correct')::integer
     AND learning.predictions.verified_at IS NOT DISTINCT FROM (expected.value ->> 'verified_at')
     AND learning.predictions.prediction_date < $2
)
DELETE FROM learning.predictions
 WHERE id IN (SELECT row_key FROM matched)
   AND (SELECT COUNT(*) FROM matched) = (SELECT COUNT(*) FROM expected)
RETURNING id AS deleted_key
""".strip()

RECOMMENDATION_PRUNE_PREDICTIONS_BY_DATE_PG_SQL = (
    "DELETE FROM learning.predictions WHERE prediction_date = $1"
)
RECOMMENDATION_ROW_LOCK_PREDICTIONS_BY_DATE_PG_SQL = (
    "SELECT id FROM learning.predictions WHERE prediction_date = $1 ORDER BY id ASC FOR UPDATE"
)
RECOMMENDATION_INSERT_PREDICTION_PG_SQL = """
INSERT INTO learning.predictions
  (stock_id, model_name, generated_at, prediction_date, horizon, direction_accuracy, forecast_data, entry_price, stop_loss, target1, target2, trade_signal, feature_version, signal_raw)
VALUES ($1, 'ensemble', to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS'), $2, 14, 0.65, '{}', 100.0, 95.0, 110.0, 120.0, 'buy', 'v4', 'BUY')
""".strip()


def _dollar_to_pyformat(sql: str, params: list[Any]) -> tuple[str, list[Any]]:
    """Convert PostgreSQL `$1, $2, ...` positional placeholders to psycopg `%s` with exact param mapping."""
    out_params: list[Any] = []

    def _repl(m: re.Match[str]) -> str:
        idx = int(m.group(1))
        if idx < 1 or idx > len(params):
            raise IndexError(f"PG placeholder ${idx} out of range for {len(params)} params")
        out_params.append(params[idx - 1])
        return "%s"

    converted = re.sub(r"\$(\d+)", _repl, sql)
    return converted, out_params


def _pg_exec(cur: psycopg.Cursor[Any], sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    ps = list(params or [])
    q, bound = _dollar_to_pyformat(sql, ps)
    cur.execute(q, bound)
    if cur.description is None:
        return []
    cols = [d.name for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def _sqlite_exec(conn: sqlite3.Connection, sql: str, params: list[Any] | None = None) -> list[dict[str, Any]]:
    cur = conn.execute(sql, list(params or []))
    if cur.description is None:
        return []
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def _norm_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for r in rows:
        nr: dict[str, Any] = {}
        for k, v in r.items():
            if isinstance(v, float):
                nr[k] = round(v, 10)
            else:
                nr[k] = v
        out.append(nr)
    return out


def _load_verify_lock_symbols() -> tuple[str, str, Any]:
    """Extract live Item D PG lock symbols from `ml-controller/services/verify_service.py` via AST/exec."""
    src = (REPO_ROOT / "ml-controller" / "services" / "verify_service.py").read_text(encoding="utf-8-sig")
    marker = "# ── Card #955 Closure Item D:"
    idx = src.find(marker)
    if idx < 0:
        raise AssertionError("Item D lock block missing from ml-controller/services/verify_service.py")
    ns: dict[str, Any] = {}
    exec(compile(src[idx:], "verify_service.py:item_d", "exec"), ns)
    return (
        ns["VERIFY_PREDICTIONS_LOCK_TIMEOUT_PG_SQL"],
        ns["VERIFY_PREDICTIONS_ADVISORY_LOCK_PG_SQL"],
        ns["build_verify_predictions_row_lock_pg_sql"],
    )


def _load_update_verify_pg_sql() -> str:
    """PG form of the production `UPDATE_VERIFY_SQL` (`write_verified_predictions`).

    Uses `UPDATE_VERIFY_PG_SQL` once PR #946 is merged; until then derives it from the D1 constant."""
    rel = "ml-controller/services/_predictions_schema.py"
    ns: dict[str, Any] = {"__name__": "_sv_predictions_schema"}
    sys.modules.setdefault("_sv_predictions_schema", types.ModuleType("_sv_predictions_schema"))
    exec(compile((REPO_ROOT / rel).read_text(encoding="utf-8-sig"), rel, "exec"), ns)
    if "UPDATE_VERIFY_PG_SQL" in ns:
        return ns["UPDATE_VERIFY_PG_SQL"]
    numbers = iter(range(1, 100))
    sql = ns["UPDATE_VERIFY_SQL"].replace("UPDATE predictions SET", "UPDATE learning.predictions SET")
    sql = sql.replace("datetime('now')", "to_char(statement_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')")
    return re.sub(r"\?", lambda _m: f"${next(numbers)}", sql)


# Both verify_service.py writes: (label, SQL, params before the trailing `id`).
VERIFY_WRITES: tuple[tuple[str, str, list[Any]], ...] = (
    ("clear_verification_labels", VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL, []),
    (
        "write_verified_predictions",
        _load_update_verify_pg_sql(),
        ["up", 110.0, "down", 95.0, 0, 13.6, "low", 20.0, -0.05, "hit_stop", -5.0, -1.0, 1.0, -5.0, "v1", 100.0,
         "2026-06-15", "2026-06-16"],
    ),
)


class TestP2MarketCoreClosureAcdParityLive(unittest.TestCase):
    pairs: dict[str, ClosureASqlPair]
    pg_conn: psycopg.Connection[Any]
    sq_dbs: dict[str, sqlite3.Connection]

    @classmethod
    def setUpClass(cls) -> None:
        assert_safe_local_test_dsn(PG_DSN)
        cls.pairs = load_all_closure_a_sql_pairs(REPO_ROOT)
        cls.pg_conn = psycopg.connect(PG_DSN, autocommit=False)
        cls.sq_dbs = {}
        for dom in ("core", "market", "paper", "learning"):
            cls.sq_dbs[dom] = bootstrap_domain_schemas_for_parity(dom, cls.pg_conn, repo_root=REPO_ROOT)
        with cls.pg_conn.cursor() as cur:
            compat_fix = (
                CLOUDSQL_DIR / "pg_migrations" / "sv_compat" / "0001_fix_sqlite_datetime_and_date_precision.sql"
            ).read_text(encoding="utf-8")
            cur.execute(compat_fix)
        cls.pg_conn.commit()
        cls._seed_fixtures()

    @classmethod
    def tearDownClass(cls) -> None:
        for c in cls.sq_dbs.values():
            c.close()
        cls.pg_conn.close()

    @classmethod
    def _seed_both(cls, domain: str, table: str, cols: list[str], rows: list[tuple[Any, ...]]) -> None:
        col_sql = ", ".join(cols)
        q_sq = f"INSERT INTO {table} ({col_sql}) VALUES ({', '.join('?' for _ in cols)})"
        cls.sq_dbs[domain].executemany(q_sq, rows)
        cls.sq_dbs[domain].commit()

        q_pg = f"INSERT INTO {domain}.{table} ({col_sql}) VALUES ({', '.join('%s' for _ in cols)})"
        with cls.pg_conn.cursor() as cur:
            cur.executemany(q_pg, rows)
        cls.pg_conn.commit()

    @classmethod
    def _seed_fixtures(cls) -> None:
        # 1. core.stocks (TWSE, OTC, ROTC active, ROTC delisted, NULL listing_market fallback)
        cls._seed_both(
            "core",
            "stocks",
            ["id", "symbol", "name", "market", "listing_market", "delisted_date"],
            [
                (1, "2330", "TSMC", "TWSE", "TWSE", None),
                (2, "2317", "HonHai", "TWSE", None, None),
                (3, "6488", "GlobalWafers", "OTC", "OTC", None),
                (4, "7777", "RotcActiveA", "OTC", "ROTC", None),
                (5, "7788", "RotcActiveB", "OTC", "ROTC", None),
                (6, "7799", "RotcDelisted", "OTC", "ROTC", "2026-10-01"),
            ],
        )

        # 2. market.canonical_trading_restrictions (active + historical + tied (symbol, source_date) across sources!)
        cls._seed_both(
            "market",
            "canonical_trading_restrictions",
            [
                "symbol",
                "restriction_type",
                "market_segment",
                "start_date",
                "end_date",
                "source",
                "source_date",
                "lineage_json",
                "active",
            ],
            [
                ("2330", "halted", "TWSE", "2026-12-18", None, "official.tpex_halt", "2026-12-20", "{}", 1),
                ("2330", "halted", "TWSE", "2026-12-18", None, "official.twse_halt", "2026-12-20", "{}", 1),
                ("2330", "halted", "TWSE", "2026-12-10", "2026-12-22", "official.twse_halt", "2026-12-15", "{}", 0),
                ("6488", "halted", "OTC", "2026-12-19", "2026-12-21", "official.tpex_halt", "2026-12-20", "{}", 1),
                ("6488", "disposition", "OTC", "2026-12-19", None, "official.tpex_halt", "2026-12-20", "{}", 1),
            ],
        )

        # 3. market.stock_prices
        cls._seed_both(
            "market",
            "stock_prices",
            ["id", "stock_id", "date", "open", "high", "low", "close", "volume"],
            [
                (9, 1, "2026-12-17", 970.0, 985.0, 965.0, 980.0, 45000),  # older close: must lose to 12-18
                (10, 1, "2026-12-18", 990.0, 1005.0, 985.0, 1000.0, 50000),
                (11, 1, "2026-12-19", 1000.0, 1010.0, 995.0, 1005.0, 0),  # zero volume -> skipped by prior_last_close
                (12, 1, "2026-12-20", 1010.0, 1020.0, 1005.0, 1015.0, 42000),
                (13, 2, "2026-12-20", 200.0, 205.0, 198.0, 202.0, 31000),
                (14, 3, "2026-12-20", 500.0, 510.0, 495.0, 505.0, 12000),
            ],
        )

        # 4. market.canonical_market_daily (multiple sources tied on (stock_id, date) + ROTC traded rows + close=0 filter)
        cls._seed_both(
            "market",
            "canonical_market_daily",
            ["stock_id", "date", "close", "volume", "source", "lineage_json", "as_of_date"],
            [
                ("2330", "2026-12-20", 1015.5, 42100.0, "finlab.price", "{}", "2026-12-20"),
                ("2330", "2026-12-20", 1015.0, 42000.0, "twse.openapi", "{}", "2026-12-20"),
                ("7777", "2026-12-18", 45.0, 1000.0, "finlab.price", "{}", "2026-12-18"),
                ("7777", "2026-12-19", 46.5, 2500.0, "finlab.price", "{}", "2026-12-19"),
                ("7777", "2026-12-20", 0.0, 0.0, "finlab.price", "{}", "2026-12-20"),
                ("7788", "2026-12-19", 88.0, 900.0, "twse.openapi", "{}", "2026-12-19"),
                ("7788", "2026-12-20", 90.0, 1500.0, "finlab.price", "{}", "2026-12-20"),
            ],
        )

        # 5. market.finlab_source_sessions_v1
        cls._seed_both(
            "market",
            "finlab_source_sessions_v1",
            ["session_date", "source_run_id", "positive_close_count", "source_checksum", "observed_at"],
            [
                ("2026-12-16", "r1", 1800, "c1", "2026-12-16T10:00:00Z"),
                ("2026-12-17", "r2", 1801, "c2", "2026-12-17T10:00:00Z"),
                ("2026-12-18", "r3", 1802, "c3", "2026-12-18T10:00:00Z"),
                ("2026-12-19", "r4", 1803, "c4", "2026-12-19T10:00:00Z"),
                ("2026-12-20", "r5", 1804, "c5", "2026-12-20T10:00:00Z"),
                ("2026-12-23", "r6", 1805, "c6", "2026-12-23T10:00:00Z"),
            ],
        )

        # 6. market.news (cutoff exact/after, created_at > published_at, cross-midnight UTC->TW, lag > 14d, :Backfill case-insensitive, NULL)
        cls._seed_both(
            "market",
            "news",
            ["id", "stock_id", "title", "summary", "url", "source", "sentiment", "published_at", "created_at"],
            [
                # Exactly at 21:45:00 TW (13:45:00Z) -> after_cutoff = 0
                (101, 1, "Exact cutoff", None, "urn:test:101", "twse", "positive", "2026-12-20T13:45:00Z", "2026-12-20T13:45:00Z"),
                # 1 second past cutoff (13:45:01Z -> 21:45:01 TW) -> after_cutoff = 1
                (102, 1, "After cutoff", None, "urn:test:102", "twse", "negative", "2026-12-20T13:45:01Z", "2026-12-20T13:45:01Z"),
                # Published early, created late (created_at determines known_at -> 2026-12-20 22:00:00 TW -> after_cutoff = 1)
                (103, 1, "Late ingest", None, "urn:test:103", "tpex", "positive", "2026-12-19T02:00:00Z", "2026-12-20T14:00:00Z"),
                # Cross-midnight UTC -> TW (2026-12-19T16:00:00Z == 2026-12-20 00:00:00 TW -> after_cutoff = 0)
                (104, 2, "TW midnight", None, "urn:test:104", "twse", "positive", "2026-12-19T16:00:00Z", "2026-12-19T16:00:00Z"),
                # Sub-second timestamp with +08:00 offset
                (105, 2, "Subsec tz", None, "urn:test:105", "twse", "neutral", "2026-12-20T21:44:59.500+08:00", "2026-12-20T21:45:00.200+08:00"),
                # Excluded: mixed-case :Backfill suffix (tests case-insensitive SQLite LIKE vs PG ILIKE!)
                (106, 1, "Backfill mixed", None, "urn:test:106", "mops:Backfill", "positive", "2026-12-20T05:00:00Z", "2026-12-20T05:05:00Z"),
                # Excluded: ingest lag > 14 days (15 days)
                (107, 1, "Lag > 14d", None, "urn:test:107", "twse", "negative", "2026-12-04T05:00:00Z", "2026-12-20T05:00:00Z"),
                # Included: exact 14-day lag boundary
                (108, 2, "Exact 14d lag", None, "urn:test:108", "twse", "negative", "2026-12-06T05:00:00Z", "2026-12-20T05:00:00Z"),
                # Excluded: after cutoff_utc
                (109, 1, "Future cutoff", None, "urn:test:109", "twse", "positive", "2026-12-20T15:00:00Z", "2026-12-20T15:00:00Z"),
            ],
        )

        # 7. paper.paper_accounts, paper_execution_events, paper_corporate_entitlements_v1
        cls._seed_both(
            "paper",
            "paper_accounts",
            ["id", "name", "cash"],
            [(1, "main", 1000000.0)],
        )
        cls._seed_both(
            "paper",
            "paper_execution_events",
            ["id", "account_id", "trade_date", "symbol", "event_type", "status", "reason", "detail_json"],
            [
                (201, 1, "2026-12-19", "2330", "corporate_share_conversion", "applied", "exchange_a", '{"action_id":"A1"}'),
                (202, 1, "2026-12-19", "2330", "corporate_share_conversion", "applied", "exchange_b", '{"action_id":"A2"}'),
                (203, 1, "2026-12-20", "6488", "corporate_share_conversion", "applied", "exchange_c", '{"action_id":"A3"}'),
                (204, 1, "2026-12-19", None, "corporate_opening_basis", "ok", None, '{"v":1}'),
                (205, 1, "2026-12-19", None, "corporate_opening_basis", "ok", None, '{"v":2}'),
                (206, 1, "2026-12-20", "2330", "paper_order", "skipped", "halted_holding_no_order", '{"k":1}'),
                (207, 1, "2026-12-20", "2330", "paper_order", "skipped", "halted_holding_no_order", '{"k":2}'),
            ],
        )
        cls._seed_both(
            "paper",
            "paper_corporate_entitlements_v1",
            [
                "account_id",
                "action_id",
                "symbol",
                "kind",
                "ex_date",
                "eligible_shares",
                "cash_due",
                "shares_due",
                "terms_json",
                "source_checksum",
                "recognized_at",
            ],
            [
                (1, "ACT-A", "2330", "stock", "2026-12-19", 1000, 0.0, 50.0, "{}", "chk2", "2026-12-19T00:00:00Z"),
                (1, "ACT-B", "2330", "cash", "2026-12-19", 1000, 4000.0, 0.0, "{}", "chk1", "2026-12-19T00:00:00Z"),
                (1, "ACT-C", "2330", "cash", "2026-12-20", 1000, 2000.0, 0.0, "{}", "chk3", "2026-12-20T00:00:00Z"),
            ],
        )

    def _assert_read_parity(self, sid: str, params: list[Any]) -> list[dict[str, Any]]:
        pair = self.pairs[sid]
        sq_rows = _norm_rows(_sqlite_exec(self.sq_dbs[pair.domain], pair.d1_sql, params))
        with self.pg_conn.cursor() as cur:
            pg_rows = _norm_rows(_pg_exec(cur, pair.pg_sql, params))
        self.assertEqual(pg_rows, sq_rows, f"Parity mismatch on {sid} with params={params}")
        return pg_rows

    def test_01_all_21_closure_a_pairs_sqlite_vs_pg_parity(self) -> None:
        self.assertEqual(set(self.pairs.keys()), COVERED_STATEMENT_IDS)

        # haltedHoldings.ts (15 pairs)
        r = self._assert_read_parity("halted.active_halt_lookup.live_2sym", ["2330", "6488", "2026-12-20", "2026-12-20"])
        self.assertEqual(len(r), 3)
        r = self._assert_read_parity("halted.active_halt_lookup.hist_2sym", ["2330", "6488", "2026-12-20", "2026-12-20"])
        self.assertEqual(len(r), 4)
        self.assertEqual(len(self._assert_read_parity("halted.session_stock_price", [1, "2026-12-20"])), 1)
        r = self._assert_read_parity("halted.session_canonical_price", ["2330", "2026-12-20"])
        self.assertEqual(len(r), 1)
        self.assertEqual(r[0]["close"], 1015.5)  # finlab.price < twse.openapi
        self.assertEqual(self._assert_read_parity("halted.any_session_close", ["2026-12-20"]), [{"present": 1}])
        self.assertEqual(self._assert_read_parity("halted.any_session_close", ["2026-12-30"]), [])
        r = self._assert_read_parity("halted.market_close_sample_core", ["TWSE", "LISTED"])
        self.assertEqual([x["id"] for x in r], [1, 2])
        # First query of the production fallback loop: D1 has no `in_current_universe`, so it raises and the
        # loop uses the second query. PG answers the first one with the second one's rows.
        universe = self.pairs["halted.market_close_sample_core_universe"]
        with self.assertRaisesRegex(sqlite3.OperationalError, "no such column: in_current_universe"):
            _sqlite_exec(self.sq_dbs["core"], universe.d1_sql, ["TWSE", "LISTED"])
        with self.pg_conn.cursor() as cur:
            self.assertEqual(_pg_exec(cur, universe.pg_sql, ["TWSE", "LISTED"]), r)
        r = self._assert_read_parity("halted.market_close_sample_core_legacy", ["OTC", "TPEX"])
        self.assertEqual([x["id"] for x in r], [3, 4, 5, 6])
        self.assertEqual(self._assert_read_parity("halted.market_close_count_3ids", ["2026-12-20", 1, 2, 3]), [{"cnt": 3}])
        r = self._assert_read_parity("halted.prior_last_close", [1, "2026-12-20"])
        self.assertEqual(r, [{"date": "2026-12-18", "close": 1000.0, "volume": 50000}])
        r = self._assert_read_parity("halted.share_conversions_2sym", [1, "2330", "6488", "2026-12-20"])
        self.assertEqual([x["id"] for x in r], [201, 202, 203])
        r = self._assert_read_parity("halted.opening_basis", [1, "2026-12-19"])
        self.assertEqual(r, [{"detail_json": '{"v":2}'}])
        r = self._assert_read_parity("halted.corporate_entitlements", [1, "2330", "2026-12-18", "2026-12-20"])
        self.assertEqual([x["action_id"] for x in r], ["ACT-A", "ACT-B", "ACT-C"])
        r = self._assert_read_parity("halted.suspension_conversions", [1, "2330", "2026-12-18", "2026-12-20"])
        self.assertEqual([x["reason"] for x in r], ["exchange_a", "exchange_b"])
        r = self._assert_read_parity("halted.no_order_dedup_lookup", [1, "2026-12-20", "2330", "halted_holding_no_order"])
        self.assertEqual(r, [{"id": 206}])

        # rotcToListedAudit.ts (3 pairs)
        r = self._assert_read_parity("rotc_audit.active_symbols", [])
        self.assertEqual([x["symbol"] for x in r], ["7777", "7788"])
        r = self._assert_read_parity("rotc_audit.recent_sessions", ["2026-12-20", 5])
        self.assertEqual([x["session_date"] for x in r], ["2026-12-20", "2026-12-19", "2026-12-18", "2026-12-17", "2026-12-16"])
        r = self._assert_read_parity("rotc_audit.traded_symbols_2sym", ["7777", "7788", "2026-12-16", "2026-12-20"])
        self.assertEqual(
            r,
            [
                {"stock_id": "7777", "first_recent_date": "2026-12-18", "latest_date": "2026-12-19", "trading_days": 2},
                {"stock_id": "7788", "first_recent_date": "2026-12-20", "latest_date": "2026-12-20", "trading_days": 1},
            ],
        )

        # news_sentiment_buckets.py (2 pairs)
        binds_all = [
            "21:45:00",
            "2026-12-19",
            "2026-12-20",
            "2026-12-20T14:30:00Z",
            "2026-12-20T14:30:00Z",
            "2026-12-19",
            "2026-12-20",
            "%:backfill",
        ]
        r_all = self._assert_read_parity("news_sentiment.group_all", binds_all)
        self.assertGreaterEqual(len(r_all), 3)
        binds_scoped = [
            "21:45:00",
            1,
            2,
            "2026-12-19",
            "2026-12-20",
            "2026-12-20T14:30:00Z",
            "2026-12-20T14:30:00Z",
            "2026-12-19",
            "2026-12-20",
            "%:backfill",
        ]
        r_scoped = self._assert_read_parity("news_sentiment.group_scoped_2", binds_scoped)
        self.assertEqual(r_scoped, r_all)

        # twNewsIngest.ts (1 write pair: insert new + duplicate ignore -> verify ALL columns!)
        pair_w = self.pairs["tw_news.insert"]
        insert_new = [1, "Material Event A", "urn:twse:2330:1151220:001", "twse_ogdl", "positive", "2026-12-20T09:00:00Z", "Summary A"]
        insert_dup = [1, "OVERWRITE ATTEMPT", "urn:twse:2330:1151220:001", "twse_ogdl", "negative", "2026-12-20T09:05:00Z", "Summary B"]
        for p in (insert_new, insert_dup):
            self.sq_dbs["market"].execute(pair_w.d1_sql, p)
        self.sq_dbs["market"].commit()
        with self.pg_conn.cursor() as cur:
            for p in (insert_new, insert_dup):
                _pg_exec(cur, pair_w.pg_sql, p)
        self.pg_conn.commit()
        sq_row = _sqlite_exec(
            self.sq_dbs["market"],
            "SELECT stock_id, title, summary, url, source, sentiment, published_at FROM news WHERE url = ?",
            ["urn:twse:2330:1151220:001"],
        )
        with self.pg_conn.cursor() as cur:
            pg_row = _pg_exec(
                cur,
                "SELECT stock_id, title, summary, url, source, sentiment, published_at FROM market.news WHERE url = $1",
                ["urn:twse:2330:1151220:001"],
            )
        self.assertEqual(pg_row, sq_row)
        self.assertEqual(pg_row[0]["title"], "Material Event A")

    def test_02_tie_breakers_under_seq_scan_ctid_perturbation_and_flip_mutation_red(self) -> None:
        # Perturb physical heap ctid order on PG16 by updating rows in reverse key order!
        with self.pg_conn.cursor() as cur:
            cur.execute("UPDATE market.canonical_trading_restrictions SET lineage_json = '{\"p\":1}' WHERE symbol = '2330' AND source = 'official.twse_halt'")
            cur.execute("UPDATE market.canonical_trading_restrictions SET lineage_json = '{\"p\":2}' WHERE symbol = '2330' AND source = 'official.tpex_halt'")
            cur.execute("UPDATE market.canonical_market_daily SET lineage_json = '{\"p\":1}' WHERE stock_id = '2330' AND source = 'finlab.price'")
            cur.execute("UPDATE paper.paper_corporate_entitlements_v1 SET terms_json = '{\"p\":1}' WHERE action_id = 'ACT-A'")
            cur.execute("UPDATE paper.paper_execution_events SET detail_json = '{\"p\":1}' WHERE id IN (201, 206)")
        self.pg_conn.commit()

        cases = [
            (
                "halted.active_halt_lookup.live_2sym",
                ["2330", "6488", "2026-12-20", "2026-12-20"],
                ("ORDER BY symbol ASC, source_date DESC, source ASC", "ORDER BY symbol ASC, source_date DESC, source DESC"),
            ),
            (
                "halted.session_canonical_price",
                ["2330", "2026-12-20"],
                ("ORDER BY source ASC", "ORDER BY source DESC"),
            ),
            (
                "halted.corporate_entitlements",
                [1, "2330", "2026-12-18", "2026-12-20"],
                ("ORDER BY ex_date ASC, action_id ASC", "ORDER BY ex_date ASC, action_id DESC"),
            ),
            (
                "halted.suspension_conversions",
                [1, "2330", "2026-12-18", "2026-12-20"],
                ("ORDER BY trade_date ASC, id ASC", "ORDER BY trade_date ASC, id DESC"),
            ),
            (
                "halted.no_order_dedup_lookup",
                [1, "2026-12-20", "2330", "halted_holding_no_order"],
                ("ORDER BY id ASC", "ORDER BY id DESC"),
            ),
        ]
        for sid, params, (orig_clause, flipped_clause) in cases:
            pair = self.pairs[sid]
            sq_rows = _norm_rows(_sqlite_exec(self.sq_dbs[pair.domain], pair.d1_sql, params))
            with self.pg_conn.cursor() as cur:
                cur.execute("SET LOCAL enable_indexscan = off")
                cur.execute("SET LOCAL enable_bitmapscan = off")
                pg_rows = _norm_rows(_pg_exec(cur, pair.pg_sql, params))
                flipped_sql = pair.pg_sql.replace(orig_clause, flipped_clause)
                self.assertNotEqual(flipped_sql, pair.pg_sql, f"Flip clause not found in {sid}")
                flipped_rows = _norm_rows(_pg_exec(cur, flipped_sql, params))
            self.pg_conn.rollback()
            self.assertEqual(pg_rows, sq_rows, f"Seq-scan + ctid perturbation failed on {sid}")
            self.assertNotEqual(flipped_rows, sq_rows, f"Flip mutation MUST diverge (RED) on {sid}")

    def test_03_live_sql_mutation_red(self) -> None:
        # Mutate real predicates and confirm live parity catches each mismatch RED
        p1 = self.pairs["halted.active_halt_lookup.live_2sym"]
        params1 = ["2330", "6488", "2026-12-20", "2026-12-20"]
        sq1 = _norm_rows(_sqlite_exec(self.sq_dbs["market"], p1.d1_sql, params1))
        mut1 = p1.pg_sql.replace("AND active = 1", "")
        with self.pg_conn.cursor() as cur:
            pg1_mut = _norm_rows(_pg_exec(cur, mut1, params1))
        self.assertNotEqual(pg1_mut, sq1)

        p2 = self.pairs["news_sentiment.group_all"]
        binds2 = [
            "21:45:00",
            "2026-12-19",
            "2026-12-20",
            "2026-12-20T14:30:00Z",
            "2026-12-20T14:30:00Z",
            "2026-12-19",
            "2026-12-20",
            "%:backfill",
        ]
        sq2 = _norm_rows(_sqlite_exec(self.sq_dbs["market"], p2.d1_sql, binds2))
        # Using case-sensitive `NOT LIKE` instead of `NOT ILIKE` fails to exclude `mops:Backfill`!
        mut2 = p2.pg_sql.replace("NOT ILIKE", "NOT LIKE")
        with self.pg_conn.cursor() as cur:
            pg2_mut = _norm_rows(_pg_exec(cur, mut2, binds2))
        self.assertNotEqual(pg2_mut, sq2, "Case-sensitive NOT LIKE must diverge from SQLite on `mops:Backfill`!")

    def _reset_predictions_rows(self) -> None:
        with self.pg_conn.cursor() as cur:
            cur.execute("TRUNCATE learning.predictions RESTART IDENTITY")
            cur.execute(
                """
                INSERT INTO learning.predictions
                  (id, stock_id, model_name, generated_at, prediction_date, horizon,
                   direction_accuracy, forecast_data, trade_signal,
                   actual_direction, actual_price, direction_correct, verified_at)
                VALUES
                  (101, 1, 'ensemble', '2026-06-01 12:00:00', '2026-06-01', 14, 0.7, '{}', 'buy', 'up', 105.0, 1, '2026-06-10 12:00:00'),
                  (102, 2, 'ensemble', '2026-06-01 11:00:00', '2026-06-01', 14, 0.6, '{}', 'buy', 'up', 210.0, 1, '2026-06-10 12:00:00')
                """
            )
            cur.execute("SELECT setval(pg_get_serial_sequence('learning.predictions', 'id'), 200, true)")
        self.pg_conn.commit()

    def test_04_item_d_predictions_verify_service_vs_retention_2conn_race_and_lock_drop_red(self) -> None:
        """Item D Empirical 2-Conn PG16 Proof: `verify_service.py:1220` MUST share the `predictions` lock."""
        lock_timeout_sql, advisory_lock_sql, build_row_lock = _load_verify_lock_symbols()

        # Verify byte-for-byte lock alignment with retentionExactRows.ts (PR #927) / learning_write_outbox.py (PR #946) / recommendation_service.py (PR #952)
        expected_advisory = (
            "SELECT pg_advisory_xact_lock(hashtextextended('retention_exact_delete:' || $1::text || ':' || $2::text, 0))"
        )
        self.assertEqual(advisory_lock_sql, expected_advisory)
        self.assertEqual(lock_timeout_sql, "SET LOCAL lock_timeout = '5s'")

        # ── Proof 4A-1 (LOCK-DROP RED): WITHOUT shared lock, Conn A (retention locking [101, 102] ASC)
        #    and Conn B (either verify_service write on [102, 101] in generated_at order)
        #    DEADLOCK with REAL PG16 `40P01` (`DeadlockDetected`)! ──
        for label, verify_sql, verify_params in VERIFY_WRITES:
            self._reset_predictions_rows()
            c_ret = psycopg.connect(PG_DSN, autocommit=False)
            c_ver = psycopg.connect(PG_DSN, autocommit=False)
            deadlock_seen: list[BaseException] = []
            try:
                with c_ret.cursor() as cur_r, c_ver.cursor() as cur_v:
                    cur_r.execute("SET LOCAL lock_timeout = '5s'")
                    _pg_exec(cur_r, expected_advisory, ["learning", "predictions"])
                    # Conn A locks id=101 first
                    _pg_exec(cur_r, "SELECT id FROM learning.predictions WHERE id = $1 FOR UPDATE", [101])
                    # Conn B (NO advisory lock!) updates id=102 first (generated_at ASC order: 102 before 101!)
                    _pg_exec(cur_v, verify_sql, [*verify_params, 102])

                    ready = threading.Event()

                    def _conn_b_second_update() -> None:
                        try:
                            ready.set()
                            _pg_exec(cur_v, verify_sql, [*verify_params, 101])
                            c_ver.commit()
                        except BaseException as exc:
                            deadlock_seen.append(exc)
                            c_ver.rollback()

                    t = threading.Thread(target=_conn_b_second_update)
                    t.start()
                    ready.wait(timeout=2.0)
                    time.sleep(0.08)
                    # Now Conn A tries to lock id=102 -> real PG16 deadlock!
                    try:
                        _pg_exec(cur_r, "SELECT id FROM learning.predictions WHERE id = $1 FOR UPDATE", [102])
                        c_ret.commit()
                    except BaseException as exc:
                        deadlock_seen.append(exc)
                        c_ret.rollback()
                    t.join(timeout=5.0)
            finally:
                c_ret.close()
                c_ver.close()
            self.assertTrue(
                any(isinstance(e, pg_errors.DeadlockDetected) for e in deadlock_seen),
                f"{label}: expected REAL PG16 DeadlockDetected (40P01) without shared lock, got: {deadlock_seen}",
            )

        # ── Proof 4B (WITH SHARED LOCK — BOTH ORDERINGS: Retention->Verify AND Verify->Retention) ──
        for order, (label, verify_sql, verify_params) in itertools.product(("retention_first", "verify_first"), VERIFY_WRITES):
            self._reset_predictions_rows()
            expected_json = json.dumps(
                [
                    {"__cursor_key": 101, "direction_correct": 1, "verified_at": "2026-06-10 12:00:00"},
                    {"__cursor_key": 102, "direction_correct": 1, "verified_at": "2026-06-10 12:00:00"},
                ]
            )
            c1 = psycopg.connect(PG_DSN, autocommit=False)
            c2 = psycopg.connect(PG_DSN, autocommit=False)
            waiter_events: dict[str, Any] = {}
            try:
                holder_acquired = threading.Event()
                release_holder = threading.Event()
                row_lock_sql = build_row_lock(2)

                def _run_retention(conn: psycopg.Connection[Any], is_holder: bool) -> list[dict[str, Any]]:
                    with conn.cursor() as cur:
                        cur.execute(lock_timeout_sql)
                        _pg_exec(cur, advisory_lock_sql, ["learning", "predictions"])
                        if is_holder:
                            holder_acquired.set()
                            release_holder.wait(timeout=3.0)
                        _pg_exec(cur, row_lock_sql, [101, 102])
                        res = _pg_exec(cur, RETENTION_PREDICTIONS_CAS_DELETE_PG_SQL, [expected_json, "2026-07-01"])
                        conn.commit()
                        return res

                def _run_verify(conn: psycopg.Connection[Any], is_holder: bool) -> int:
                    with conn.cursor() as cur:
                        cur.execute(lock_timeout_sql)
                        _pg_exec(cur, advisory_lock_sql, ["learning", "predictions"])
                        if is_holder:
                            holder_acquired.set()
                            release_holder.wait(timeout=3.0)
                        # Note ascending row lock BEFORE updating [102, 101] in non-ascending order!
                        _pg_exec(cur, row_lock_sql, [102, 101])
                        updated = 0
                        for pid in (102, 101):
                            _pg_exec(cur, verify_sql, [*verify_params, pid])
                            updated += cur.rowcount
                        conn.commit()
                        return updated

                if order == "retention_first":
                    t_holder = threading.Thread(target=lambda: waiter_events.__setitem__("holder", _run_retention(c1, True)))
                    t_waiter = threading.Thread(
                        target=lambda: (
                            holder_acquired.wait(timeout=3.0),
                            waiter_events.__setitem__("waiter_start", time.monotonic()),
                            waiter_events.__setitem__("waiter", _run_verify(c2, False)),
                            waiter_events.__setitem__("waiter_end", time.monotonic()),
                        )
                    )
                else:
                    t_holder = threading.Thread(target=lambda: waiter_events.__setitem__("holder", _run_verify(c1, True)))
                    t_waiter = threading.Thread(
                        target=lambda: (
                            holder_acquired.wait(timeout=3.0),
                            waiter_events.__setitem__("waiter_start", time.monotonic()),
                            waiter_events.__setitem__("waiter", _run_retention(c2, False)),
                            waiter_events.__setitem__("waiter_end", time.monotonic()),
                        )
                    )

                t_holder.start()
                t_waiter.start()
                self.assertTrue(holder_acquired.wait(timeout=3.0))
                time.sleep(0.15)
                release_at = time.monotonic()
                release_holder.set()
                t_holder.join(timeout=5.0)
                t_waiter.join(timeout=5.0)

                # Waiter MUST have blocked until holder released the shared advisory lock
                self.assertGreaterEqual(
                    waiter_events["waiter_end"],
                    release_at - 0.01,
                    f"{label} / {order}: waiter did NOT serialize behind holder!",
                )
                if order == "retention_first":
                    self.assertEqual(sorted(r["deleted_key"] for r in waiter_events["holder"]), [101, 102])
                    self.assertEqual(waiter_events["waiter"], 0)
                else:
                    self.assertEqual(waiter_events["holder"], 2)
                    self.assertEqual(waiter_events["waiter"], [])
            finally:
                c1.close()
                c2.close()

        # ── Proof 4C: `verify_service.py` vs `recommendation_service.py` WITH shared lock (both orderings) ──
        for order in ("rec_first", "verify_first"):
            self._reset_predictions_rows()
            c1 = psycopg.connect(PG_DSN, autocommit=False)
            c2 = psycopg.connect(PG_DSN, autocommit=False)
            holder_acquired = threading.Event()
            release_holder = threading.Event()
            res_map: dict[str, Any] = {}
            try:
                def _run_rec(conn: psycopg.Connection[Any], is_holder: bool) -> int:
                    with conn.cursor() as cur:
                        cur.execute(lock_timeout_sql)
                        _pg_exec(cur, advisory_lock_sql, ["learning", "predictions"])
                        if is_holder:
                            holder_acquired.set()
                            release_holder.wait(timeout=3.0)
                        _pg_exec(cur, RECOMMENDATION_ROW_LOCK_PREDICTIONS_BY_DATE_PG_SQL, ["2026-06-01"])
                        _pg_exec(cur, RECOMMENDATION_PRUNE_PREDICTIONS_BY_DATE_PG_SQL, ["2026-06-01"])
                        _pg_exec(cur, RECOMMENDATION_INSERT_PREDICTION_PG_SQL, [1, "2026-06-01"])
                        conn.commit()
                        return 1

                def _run_ver(conn: psycopg.Connection[Any], is_holder: bool) -> int:
                    with conn.cursor() as cur:
                        cur.execute(lock_timeout_sql)
                        _pg_exec(cur, advisory_lock_sql, ["learning", "predictions"])
                        if is_holder:
                            holder_acquired.set()
                            release_holder.wait(timeout=3.0)
                        _pg_exec(cur, build_row_lock(2), [102, 101])
                        cnt = 0
                        for pid in (102, 101):
                            _pg_exec(cur, VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL, [pid])
                            cnt += cur.rowcount
                        conn.commit()
                        return cnt

                if order == "rec_first":
                    th = threading.Thread(target=lambda: res_map.__setitem__("h", _run_rec(c1, True)))
                    tw = threading.Thread(target=lambda: (holder_acquired.wait(3.0), res_map.__setitem__("w", _run_ver(c2, False))))
                else:
                    th = threading.Thread(target=lambda: res_map.__setitem__("h", _run_ver(c1, True)))
                    tw = threading.Thread(target=lambda: (holder_acquired.wait(3.0), res_map.__setitem__("w", _run_rec(c2, False))))
                th.start()
                tw.start()
                self.assertTrue(holder_acquired.wait(3.0))
                time.sleep(0.1)
                release_holder.set()
                th.join(5.0)
                tw.join(5.0)
                if order == "rec_first":
                    self.assertEqual(res_map["w"], 0)  # old ids gone cleanly; newly inserted row untouched
                else:
                    self.assertEqual(res_map["h"], 2)
                    self.assertEqual(res_map["w"], 1)
            finally:
                c1.close()
                c2.close()

    def test_05_item_d_predictions_routes_other_5401_2conn_disjoint_proof(self) -> None:
        """Item D Empirical 2-Conn PG16 Proof: `routes/other.ts:5401` is disjoint and CANNOT overwrite or collide."""
        lock_timeout_sql, advisory_lock_sql, build_row_lock = _load_verify_lock_symbols()
        manual_params = [1, 0.82, '{"manual":true}', "buy", 100.0, 95.0, 110.0, 120.0]

        for opponent in ("retention", "recommendation", "verify"):
            for order in ("opponent_first", "other_first"):
                self._reset_predictions_rows()
                c_opp = psycopg.connect(PG_DSN, autocommit=False)
                c_oth = psycopg.connect(PG_DSN, autocommit=False)
                errors: list[BaseException] = []
                try:
                    def _run_other() -> None:
                        try:
                            with c_oth.cursor() as cur:
                                # Intentionally NO advisory lock (matches PR #929 `single_row`)
                                _pg_exec(cur, OTHER_ML_INSERT_MANUAL_PREDICTION_PG_SQL, manual_params)
                            c_oth.commit()
                        except BaseException as exc:
                            errors.append(exc)
                            c_oth.rollback()

                    def _run_opponent() -> None:
                        try:
                            with c_opp.cursor() as cur:
                                cur.execute(lock_timeout_sql)
                                _pg_exec(cur, advisory_lock_sql, ["learning", "predictions"])
                                if opponent == "retention":
                                    expected_json = json.dumps(
                                        [
                                            {"__cursor_key": 101, "direction_correct": 1, "verified_at": "2026-06-10 12:00:00"},
                                            {"__cursor_key": 102, "direction_correct": 1, "verified_at": "2026-06-10 12:00:00"},
                                        ]
                                    )
                                    _pg_exec(cur, build_row_lock(2), [101, 102])
                                    deleted = _pg_exec(cur, RETENTION_PREDICTIONS_CAS_DELETE_PG_SQL, [expected_json, "2026-07-01"])
                                    assert sorted(r["deleted_key"] for r in deleted) == [101, 102]
                                elif opponent == "recommendation":
                                    _pg_exec(cur, RECOMMENDATION_ROW_LOCK_PREDICTIONS_BY_DATE_PG_SQL, ["2026-06-01"])
                                    _pg_exec(cur, RECOMMENDATION_PRUNE_PREDICTIONS_BY_DATE_PG_SQL, ["2026-06-01"])
                                    _pg_exec(cur, RECOMMENDATION_INSERT_PREDICTION_PG_SQL, [1, "2026-06-01"])
                                else:
                                    _pg_exec(cur, build_row_lock(2), [101, 102])
                                    for pid in (101, 102):
                                        _pg_exec(cur, VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL, [pid])
                            c_opp.commit()
                        except BaseException as exc:
                            errors.append(exc)
                            c_opp.rollback()

                    if order == "opponent_first":
                        # Start opponent holding lock & mid-tx, commit `other.ts:5401` concurrently while opponent is open!
                        with c_opp.cursor() as cur:
                            cur.execute(lock_timeout_sql)
                            _pg_exec(cur, advisory_lock_sql, ["learning", "predictions"])
                            if opponent == "retention":
                                _pg_exec(cur, build_row_lock(2), [101, 102])
                            elif opponent == "recommendation":
                                _pg_exec(cur, RECOMMENDATION_ROW_LOCK_PREDICTIONS_BY_DATE_PG_SQL, ["2026-06-01"])
                            else:
                                _pg_exec(cur, build_row_lock(2), [101, 102])
                            # Concurrent manual INSERT completes immediately without blocking or interfering!
                            _run_other()
                            if opponent == "retention":
                                expected_json = json.dumps(
                                    [
                                        {"__cursor_key": 101, "direction_correct": 1, "verified_at": "2026-06-10 12:00:00"},
                                        {"__cursor_key": 102, "direction_correct": 1, "verified_at": "2026-06-10 12:00:00"},
                                    ]
                                )
                                deleted = _pg_exec(cur, RETENTION_PREDICTIONS_CAS_DELETE_PG_SQL, [expected_json, "2026-07-01"])
                                self.assertEqual(sorted(r["deleted_key"] for r in deleted), [101, 102])
                            elif opponent == "recommendation":
                                _pg_exec(cur, RECOMMENDATION_PRUNE_PREDICTIONS_BY_DATE_PG_SQL, ["2026-06-01"])
                                _pg_exec(cur, RECOMMENDATION_INSERT_PREDICTION_PG_SQL, [1, "2026-06-01"])
                            else:
                                for pid in (101, 102):
                                    _pg_exec(cur, VERIFY_CLEAR_VERIFICATION_LABELS_PG_SQL, [pid])
                        c_opp.commit()
                    else:
                        _run_other()
                        _run_opponent()

                    self.assertEqual(errors, [], f"Unexpected error for other.ts vs {opponent} ({order}): {errors}")

                    # Verify manual prediction row is 100% intact with prediction_date IS NULL and model_name='Ensemble'
                    with self.pg_conn.cursor() as cur:
                        manual_rows = _pg_exec(
                            cur,
                            "SELECT id, stock_id, model_name, prediction_date, trade_signal, forecast_data "
                            "FROM learning.predictions WHERE model_name = 'Ensemble'",
                        )
                    self.assertEqual(len(manual_rows), 1, f"Manual row lost/duplicated vs {opponent} ({order})")
                    self.assertIsNone(manual_rows[0]["prediction_date"])
                    self.assertEqual(manual_rows[0]["forecast_data"], '{"manual":true}')
                finally:
                    c_opp.close()
                    c_oth.close()

    def test_06_sha_lockfile_verify(self) -> None:
        entries = {sid: (pair.d1_sql, pair.pg_sql) for sid, pair in sorted(self.pairs.items())}
        if os.environ.get("SV_UPDATE_SHA_LOCK") == "1":
            write_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        mismatches = verify_parity_sha_lockfile(SHA_LOCK_PATH, entries)
        self.assertEqual(mismatches, [], f"SHA lockfile mismatches: {mismatches}")


if __name__ == "__main__":
    unittest.main()
