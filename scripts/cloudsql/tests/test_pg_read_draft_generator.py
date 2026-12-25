#!/usr/bin/env python3
"""Unit tests for Card #953 (P0, Deliverable 3): Read-SQL PG16 draft generator."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from pg_read_draft_generator import generate_read_pg_draft  # noqa: E402


class TestPgReadDraftGenerator(unittest.TestCase):
    def test_simple_select_schema_qualifies_and_converts_params(self) -> None:
        res = generate_read_pg_draft(
            "SELECT COUNT(*) count FROM broker_execution_intents WHERE trade_date=? AND side=?",
            domain="execution",
        )
        self.assertEqual(res.status, "ok")
        self.assertEqual(res.tables, ("broker_execution_intents",))
        self.assertEqual(res.param_count, 2)
        self.assertEqual(
            res.pg_sql,
            "SELECT COUNT(*) AS count FROM execution.broker_execution_intents WHERE trade_date = $1 AND side = $2",
        )

    def test_join_cte_window_ifnull_group_concat_instr_date_glob_limit_offset(self) -> None:
        sql = (
            "WITH recent AS ("
            "  SELECT id, strategy, IFNULL(sharpe, 0.0) AS s, "
            "  INSTR(strategy, 's12') AS pos, "
            "  ROW_NUMBER() OVER (PARTITION BY strategy ORDER BY run_date DESC) AS rn "
            "  FROM backtest_results "
            "  WHERE date(created_at) >= date('now', '-7 days') AND strategy GLOB 's12*'"
            ") "
            "SELECT strategy, GROUP_CONCAT(DISTINCT id, '|') AS ids "
            "FROM recent WHERE rn = 1 GROUP BY strategy ORDER BY strategy LIMIT ?, ?"
        )
        res = generate_read_pg_draft(sql, domain="research")
        self.assertEqual(res.status, "ok", res.reason)
        assert res.pg_sql is not None
        self.assertIn("FROM research.backtest_results", res.pg_sql)
        self.assertIn("FROM recent", res.pg_sql)
        self.assertNotIn("research.recent", res.pg_sql)
        self.assertIn("COALESCE(sharpe, 0.0)", res.pg_sql)
        self.assertIn("STRPOS(strategy, 's12')", res.pg_sql)
        self.assertIn("sv_compat.sqlite_date((created_at)::text)", res.pg_sql)
        self.assertIn("statement_timestamp() AT TIME ZONE 'UTC'", res.pg_sql)
        self.assertIn("strategy ~ '^s12.*$'", res.pg_sql)
        self.assertIn("STRING_AGG(DISTINCT (id)::text, '|')", res.pg_sql)
        self.assertIn("LIMIT $2 OFFSET $1", res.pg_sql)

    def test_json_extract_and_scalar_max_min(self) -> None:
        sql = (
            "SELECT json_extract(intent_json, '$.symbol') AS sym, MAX(requested_shares, 1000) AS floor_sh "
            "FROM broker_execution_intents WHERE intent_id = ?"
        )
        res = generate_read_pg_draft(sql, domain="execution")
        self.assertEqual(res.status, "ok", res.reason)
        assert res.pg_sql is not None
        self.assertIn("sv_compat.json_extract(intent_json, '$.symbol')", res.pg_sql)
        # CR r2 F4: scalar MAX(x, 0) must preserve SQLite NULL semantics via CASE WHEN ... IS NULL THEN NULL!
        self.assertIn(
            "(CASE WHEN (requested_shares) IS NULL OR (1000) IS NULL THEN NULL ELSE GREATEST(requested_shares, 1000) END)",
            res.pg_sql,
        )
        self.assertIn("scalar_max_min_null_preserving_case", res.review_notes)

    def test_f4_cast_integer_trunc_division_warning_and_left_join_nulls_last(self) -> None:
        # 1. CAST(x AS INTEGER) must truncate toward zero via TRUNC (not PG round-half-away-from-zero)
        res_cast = generate_read_pg_draft(
            "SELECT CAST(sharpe AS INTEGER) AS s_int FROM backtest_results",
            domain="research",
        )
        self.assertEqual(res_cast.status, "ok", res_cast.reason)
        assert res_cast.pg_sql is not None
        self.assertIn("CAST(TRUNC((sharpe)::numeric) AS BIGINT)", res_cast.pg_sql)
        self.assertIn("cast_integer_trunc_toward_zero", res_cast.review_notes)

        # 2. SUM(int_col)/COUNT(*) must emit review warnings (never silent clean ok!)
        res_div = generate_read_pg_draft(
            "SELECT SUM(total_trades) / COUNT(*) AS avg_trades FROM backtest_results",
            domain="research",
        )
        self.assertEqual(res_div.status, "ok", res_div.reason)
        self.assertIn("division_integer_vs_numeric_review", res_div.review_notes)
        self.assertIn("aggregate_division_numeric_cast_review", res_div.review_notes)

        # 3. LEFT JOIN b ... ORDER BY b.run_date DESC must emit NULLS LAST even when b.run_date is NOT NULL!
        res_join = generate_read_pg_draft(
            "SELECT a.id, b.run_date FROM backtest_results a "
            "LEFT JOIN pbo_results b ON b.run_date = a.run_date "
            "ORDER BY b.run_date DESC",
            domain="research",
        )
        self.assertEqual(res_join.status, "ok", res_join.reason)
        assert res_join.pg_sql is not None
        self.assertIn("ORDER BY b.run_date DESC NULLS LAST", res_join.pg_sql)
        self.assertIn("outer_join_nullable_order_by:b.run_date", res_join.review_notes)

    def test_untranslatable_constructs_flag_manual_pg_rewrite(self) -> None:
        cases = [
            ("SELECT rowid, id FROM backtest_results", "research", "rowid_reference_manual_rewrite"),
            ("PRAGMA table_info(backtest_results)", "research", "pragma_not_supported_in_pg"),
            ("SELECT name FROM sqlite_master WHERE type='trigger'", "research", "forbidden_identifier_prefix:sqlite_"),
            ("SELECT * FROM backtest_results WHERE id IN (${placeholders})", "research", "dynamic_sql_template"),
            ("SELECT * FROM broker_execution_intents", "research", "table_not_in_domain_schema:broker_execution_intents"),
            ("SELECT typeof(sharpe) FROM backtest_results", "research", "typeof_manual_rewrite"),
            ("SELECT * FROM backtest_results INDEXED BY idx_x", "research", "indexed_by_manual_rewrite"),
            ("SELECT pg_sleep(5) FROM backtest_results", "research", "forbidden_identifier_prefix:pg_"),
        ]
        for sql, dom, expected_reason in cases:
            res = generate_read_pg_draft(sql, domain=dom)
            self.assertEqual(res.status, "manual_pg_rewrite", f"Expected manual_pg_rewrite for: {sql}")
            self.assertIsNone(res.pg_sql)
            self.assertEqual(res.reason, expected_reason)

    def test_like_adds_review_note(self) -> None:
        res = generate_read_pg_draft(
            "SELECT * FROM backtest_results WHERE strategy LIKE ?",
            domain="research",
        )
        self.assertEqual(res.status, "ok")
        self.assertIn("like_case_sensitivity_review", res.review_notes)

    def test_f6_nullable_order_by_emits_sqlite_matching_nulls_clause(self) -> None:
        # Exact F6 repro: nullable claimed_at with ASC (implicit) -> NULLS FIRST (matches SQLite)
        res_asc = generate_read_pg_draft(
            "SELECT leg_id FROM broker_execution_legs ORDER BY claimed_at",
            domain="execution",
        )
        self.assertEqual(res_asc.status, "ok", res_asc.reason)
        self.assertEqual(
            res_asc.pg_sql,
            "SELECT leg_id FROM execution.broker_execution_legs ORDER BY claimed_at ASC NULLS FIRST",
        )
        self.assertIn("nullable_order_by_nulls_added:claimed_at", res_asc.review_notes)

        # Nullable created_at with DESC -> NULLS LAST (matches SQLite); NOT NULL run_date omits NULLS clause
        res_desc = generate_read_pg_draft(
            "SELECT id FROM backtest_results ORDER BY run_date DESC, created_at DESC LIMIT 1",
            domain="research",
        )
        self.assertEqual(res_desc.status, "ok", res_desc.reason)
        self.assertEqual(
            res_desc.pg_sql,
            "SELECT id FROM research.backtest_results ORDER BY run_date DESC, created_at DESC NULLS LAST LIMIT 1",
        )

        # Unknown expression nullability -> emits NULLS LAST + review note
        res_expr = generate_read_pg_draft(
            "SELECT id FROM backtest_results ORDER BY COALESCE(sharpe, 0) DESC",
            domain="research",
        )
        self.assertEqual(res_expr.status, "ok", res_expr.reason)
        assert res_expr.pg_sql is not None
        self.assertIn("DESC NULLS LAST", res_expr.pg_sql)
        self.assertTrue(any(n.startswith("nullable_order_by_review:") for n in res_expr.review_notes))

        # Explicit NULLS LAST / NULLS FIRST is preserved verbatim
        res_explicit = generate_read_pg_draft(
            "SELECT leg_id FROM broker_execution_legs ORDER BY claimed_at DESC NULLS FIRST",
            domain="execution",
        )
        self.assertEqual(res_explicit.status, "ok", res_explicit.reason)
        self.assertEqual(
            res_explicit.pg_sql,
            "SELECT leg_id FROM execution.broker_execution_legs ORDER BY claimed_at DESC NULLS FIRST",
        )


if __name__ == "__main__":
    unittest.main()
