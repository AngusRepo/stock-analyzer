#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/sqlite_expr_to_pg.py (S0-2 / Card #681)."""
from __future__ import annotations

import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import sqlite_expr_to_pg as sep  # noqa: E402


class TestSqliteExprToPg(unittest.TestCase):
    def test_json_valid_check_and_index_modes(self) -> None:
        self.assertEqual(
            sep.translate_expr("json_valid(payload_json)"),
            "pg_input_is_valid(payload_json, 'jsonb')",
        )
        self.assertEqual(
            sep.translate_expr("json_valid(metadata_json)", ctx={"in_index": True}),
            "sv_compat.json_valid(metadata_json)",
        )

    def test_glob_to_anchored_posix_regex(self) -> None:
        self.assertEqual(sep.glob_to_posix_regex("sha256:*"), "^sha256:.*$")
        self.assertEqual(sep.glob_to_posix_regex("sha256:[0-9a-f]*"), "^sha256:[0-9a-f].*$")
        self.assertEqual(sep.glob_to_posix_regex("a.b?[!0-9]+(x)"), r"^a\.b.[^0-9]\+\(x\)$")

        out = sep.translate_expr("artifact_checksum GLOB 'sha256:[0-9a-f]*'")
        self.assertEqual(out, "artifact_checksum ~ '^sha256:[0-9a-f].*$'")
        out_not = sep.translate_expr("code NOT GLOB 'tmp*'")
        self.assertEqual(out_not, "code !~ '^tmp.*$'")

        # Verify POSIX regex behavior matches SQLite GLOB
        pat = re.compile(sep.glob_to_posix_regex("sha256:[0-9a-f]*"))
        self.assertIsNotNone(pat.match("sha256:09af"))
        self.assertIsNone(pat.match("SHA256:09af"))
        self.assertIsNone(pat.match("prefix-sha256:09af"))

    def test_like_translates_to_ilike_unless_proven_lowercase(self) -> None:
        out = sep.translate_expr("kind LIKE '%!_run!_report' ESCAPE '!'")
        self.assertIn("ILIKE", out)
        self.assertIn("ESCAPE '!'", out)

        out_not = sep.translate_expr("COALESCE(evidence, '') NOT LIKE '%\"archived_to_r2\":true%'")
        self.assertIn("NOT ILIKE", out_not)

        # Proven lowercase-only column may keep LIKE
        out_lc = sep.translate_expr("slug LIKE 'abc%'", ctx={"lowercase_only_cols": {"slug"}})
        self.assertEqual(out_lc, "slug LIKE 'abc%'")

    def test_ifnull_instr_json_date_cast_and_unary_plus(self) -> None:
        self.assertEqual(sep.translate_expr("ifnull(a, 0)"), "coalesce(a, 0)")
        self.assertEqual(sep.translate_expr("instr(intent_key, ':l4:') = 0"), "strpos(intent_key, ':l4:') = 0")
        self.assertEqual(
            sep.translate_expr("json_extract(detail_json, '$.a.b')"),
            "sv_compat.json_extract(detail_json, '$.a.b')",
        )
        self.assertEqual(
            sep.translate_expr("julianday(retain_until) >= julianday(verified_at) + 3650"),
            "sv_compat.julianday(retain_until) >= sv_compat.julianday(verified_at) + 3650",
        )
        self.assertEqual(
            sep.translate_expr("date(json_extract(detail_json, '$.d'))", ctx={"in_index": True}),
            "sv_compat.sqlite_date(sv_compat.json_extract(detail_json, '$.d'))",
        )
        self.assertEqual(
            sep.translate_expr("length(CAST(receipt_json AS BLOB)) <= 32768"),
            "octet_length(receipt_json) <= 32768",
        )
        # SQLite index-suppression unary '+' on TEXT column stripped
        self.assertEqual(
            sep.translate_expr("(+access_tier='report' AND primary_store='r2')"),
            "(access_tier='report' AND primary_store='r2')",
        )

    def test_untranslatable_raises_fail_closed_never_swallowed(self) -> None:
        for bad in (
            "",
            "   ",
            "sqlite_version() = '3.45'",
            "custom_unknown_func(col) > 0",
            "body MATCH 'foo'",
            "name REGEXP '^[a-z]+$'",
            "name COLLATE NOCASE = 'abc'",
            "CAST(x AS WEIRD_TYPE)",
        ):
            with self.assertRaises(sep.Untranslatable, msg=f"Expected Untranslatable for {bad!r}"):
                sep.translate_expr(bad)


if __name__ == "__main__":
    unittest.main(verbosity=2)
