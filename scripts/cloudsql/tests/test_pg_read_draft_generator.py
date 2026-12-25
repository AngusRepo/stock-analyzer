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
        self.assertIn("GREATEST(requested_shares, 1000)", res.pg_sql)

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


if __name__ == "__main__":
    unittest.main()
