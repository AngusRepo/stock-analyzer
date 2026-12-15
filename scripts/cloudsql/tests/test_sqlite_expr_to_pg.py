#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/sqlite_expr_to_pg.py (S0-2 / Card #681, CR r2)."""
from __future__ import annotations

import re
import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import build_pg_ddl as bpd  # noqa: E402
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

    def test_f5_glob_to_anchored_posix_regex_matches_sqlite_negation_semantics(self) -> None:
        """F5: SQLite GLOB uses [^...] for negation; [!...] treats '!' as a literal char."""
        self.assertEqual(sep.glob_to_posix_regex("sha256:*"), "^sha256:.*$")
        self.assertEqual(sep.glob_to_posix_regex("sha256:[0-9a-f]*"), "^sha256:[0-9a-f].*$")
        self.assertEqual(sep.glob_to_posix_regex("a.b?[^0-9]+(x)"), r"^a\.b.[^0-9]\+\(x\)$")
        # '[!0-9]' MUST keep '!' literal (NOT convert to '^')!
        self.assertEqual(sep.glob_to_posix_regex("[!0-9]"), "^[!0-9]$")
        self.assertEqual(sep.glob_to_posix_regex("[^0-9]"), "^[^0-9]$")

        out = sep.translate_expr("artifact_checksum GLOB 'sha256:[0-9a-f]*'")
        self.assertEqual(out, "artifact_checksum ~ '^sha256:[0-9a-f].*$'")
        out_not = sep.translate_expr("code NOT GLOB 'tmp*'")
        self.assertEqual(out_not, "code !~ '^tmp.*$'")

        # Differential check against real SQLite GLOB across [^...], [!...] and literal chars
        sconn = sqlite3.connect(":memory:")
        try:
            cases = [
                ("[^0-9]", ["a", "5", "!", "^"]),
                ("[!0-9]", ["a", "5", "!", "^"]),
                ("sha256:[0-9a-f]*", ["sha256:09af", "SHA256:09af", "prefix-sha256:09af"]),
                ("[a^b]", ["a", "^", "b", "c"]),
                ("a.b?[^0-9]+(x)", ["a.bX+(x)", "a.b5+(x)", "aXbX+(x)"]),
            ]
            for pat, samples in cases:
                rx = re.compile(sep.glob_to_posix_regex(pat))
                for val in samples:
                    sqlite_match = bool(sconn.execute("SELECT ? GLOB ?", (val, pat)).fetchone()[0])
                    regex_match = rx.match(val) is not None
                    self.assertEqual(
                        regex_match,
                        sqlite_match,
                        f"GLOB parity mismatch for pattern={pat!r}, val={val!r}: regex={regex_match}, sqlite={sqlite_match}",
                    )
        finally:
            sconn.close()

    def test_like_translates_to_ilike_unless_proven_lowercase(self) -> None:
        out = sep.translate_expr("kind LIKE '%!_run!_report' ESCAPE '!'")
        self.assertIn("ILIKE", out)
        self.assertIn("ESCAPE '!'", out)

        out_not = sep.translate_expr("COALESCE(evidence, '') NOT LIKE '%\"archived_to_r2\":true%'")
        self.assertIn("NOT ILIKE", out_not)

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
        self.assertEqual(
            sep.translate_expr("(+access_tier='report' AND primary_store='r2')"),
            "(access_tier='report' AND primary_store='r2')",
        )

    def test_f2_volatile_now_unimplemented_funcs_and_bare_current_time_fail_closed(self) -> None:
        """F2: Volatile 'now', strftime(), typeof(), and bare CURRENT_* MUST raise Untranslatable."""
        for bad in (
            "datetime('now')",
            "date('now')",
            "julianday('now')",
            "x < datetime('NOW')",
            "datetime('now', '+7 days')",
            "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
            "strftime('%Y', created_at)",
            "typeof(payload) = 'text'",
            "created_at <= CURRENT_TIMESTAMP",
            "trade_date = CURRENT_DATE",
            "t = CURRENT_TIME",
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

    def test_f2_every_referenced_sv_compat_symbol_is_defined_in_schema_compat_sql(self) -> None:
        """F2 contract: 100% of sv_compat.<fn> referenced in sqlite_expr_to_pg.py MUST exist in 00_schema_compat.sql."""
        src = Path(sep.__file__).read_text(encoding="utf-8")
        # Ignore comments/docstrings by extracting all sv_compat.<ident> references from code lines
        code_lines = [ln for ln in src.splitlines() if not ln.strip().startswith("#")]
        referenced = set(re.findall(r"sv_compat\.([a-zA-Z_][a-zA-Z0-9_]*)", "\n".join(code_lines)))
        defined = set(
            re.findall(
                r"CREATE\s+OR\s+REPLACE\s+FUNCTION\s+sv_compat\.([a-zA-Z_][a-zA-Z0-9_]*)\s*\(",
                bpd.SCHEMA_COMPAT_SQL_BODY,
                re.IGNORECASE,
            )
        )
        self.assertTrue(referenced, "Expected at least one sv_compat.* reference in sqlite_expr_to_pg.py")
        missing = referenced - defined
        self.assertEqual(missing, set(), f"Dangling sv_compat.* symbols not defined in 00_schema_compat.sql: {missing}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
