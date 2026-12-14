#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/translate_triggers.py (Card #682 / S0-3)."""
from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
LOGICAL_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/logical_repo")
CONTRACT_PATH = CLOUDSQL_DIR / "trigger_error_contract.json"

if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import translate_triggers as tt  # noqa: E402


class TestTranslateTriggers(unittest.TestCase):
    def test_translate_all_167_triggers_across_7_domains_zero_omissions(self) -> None:
        self.assertTrue(LOGICAL_DIR.is_dir(), f"Missing S0-1 logical schemas at {LOGICAL_DIR}")
        by_domain: dict[str, int] = {}
        all_records: list[dict] = []
        all_sql_by_domain: dict[str, str] = {}

        for dom in tt.DOMAINS:
            schema = json.loads((LOGICAL_DIR / f"{dom}.json").read_text(encoding="utf-8"))
            res = tt.translate_domain_triggers(schema)
            self.assertEqual(res["trigger_count"], len(schema["triggers"]))
            by_domain[dom] = res["trigger_count"]
            all_records.extend(res["records"])
            all_sql_by_domain[dom] = res["sql"]

        self.assertEqual(len(all_records), 167)
        self.assertEqual(
            by_domain,
            {"learning": 108, "market": 24, "research": 12, "ops": 11, "paper": 5, "core": 4, "execution": 3},
        )
        self.assertEqual(sum(1 for r in all_records if r["timing"] == "BEFORE" and r["event"] == "UPDATE"), 62)
        self.assertEqual(sum(1 for r in all_records if r["timing"] == "BEFORE" and r["event"] == "DELETE"), 32)
        self.assertEqual(sum(1 for r in all_records if r["timing"] == "BEFORE" and r["event"] == "INSERT"), 56)
        self.assertEqual(sum(1 for r in all_records if r["timing"] == "AFTER"), 17)
        self.assertEqual(sum(1 for r in all_records if r["has_when"]), 76)
        self.assertEqual(sum(1 for r in all_records if r["update_of"]), 12)

        # Verify #631 floor marker trigger uses ILIKE (SPEC §3 #7) and anchored POSIX regex ~
        market_sql = all_sql_by_domain["market"]
        self.assertIn("NEW.dataset_id ILIKE '%:released_floor'", market_sql)
        self.assertNotIn("NEW.dataset_id LIKE '%:released_floor'", market_sql)
        self.assertIn("~ '^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]$'", market_sql)

        # Verify ZERO negative-index substr(..., -N) leaked into any domain SQL
        for dom, sql in all_sql_by_domain.items():
            self.assertIsNone(
                re.search(r"\bsubstr\s*\([^)]*-\s*\d+\s*\)", sql, re.IGNORECASE),
                f"Negative-index substr leaked in {dom}/40_triggers.sql",
            )
            self.assertIn("GUARDRAIL-NEW collation mismatch", sql)

        # Verify UPDATE OF columns preserved on core.stocks
        core_sql = all_sql_by_domain["core"]
        self.assertIn('BEFORE UPDATE OF "listing_observed_at", "listing_checksum" ON "core"."stocks"', core_sql)
        self.assertIn("NEW.listing_checksum IS DISTINCT FROM OLD.listing_checksum", core_sql)

        # Verify RAISE(IGNORE) -> RETURN NULL in paired_nav_assessment_reservations_v1 & paired_native_prestart
        learning_sql = all_sql_by_domain["learning"]
        self.assertIn("RETURN NULL;", learning_sql)
        self.assertIn("IS NOT DISTINCT FROM NEW.previous_checksum", learning_sql)
        self.assertIn("to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')", learning_sql)

    def test_glob_to_posix_regex_and_negative_substr_and_is_operator(self) -> None:
        self.assertEqual(
            tt.glob_to_posix_regex("[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]"),
            "^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]$",
        )
        self.assertEqual(tt.glob_to_posix_regex("foo.*.bar?"), r"^foo\..*\.bar.$")
        self.assertEqual(tt.glob_to_posix_regex("[!a-z]*"), "^[^a-z].*$")

        expr = tt.translate_trigger_expr(
            "NEW.date < (SELECT substr(MAX(artifact_id), -10) FROM market_retention_releases_v1 WHERE dataset_id LIKE '%:released_floor')",
            "market",
            {"market_retention_releases_v1"},
        )
        self.assertIn("right(MAX(artifact_id), 10)", expr)
        self.assertIn("ILIKE '%:released_floor'", expr)
        self.assertIn('"market"."market_retention_releases_v1"', expr)

        is_expr = tt.translate_trigger_expr(
            "OLD.a IS NOT NULL AND NEW.b IS OLD.b AND NEW.c IS NOT OLD.c",
            "core",
            set(),
        )
        self.assertIn("OLD.a IS NOT NULL", is_expr)
        self.assertIn("NEW.b IS NOT DISTINCT FROM OLD.b", is_expr)
        self.assertIn("NEW.c IS DISTINCT FROM OLD.c", is_expr)

    def test_untranslatable_construct_fails_closed(self) -> None:
        bad_trig = {
            "name": "bad_trg",
            "table": "t",
            "timing": "BEFORE",
            "event": "INSERT",
            "update_of": [],
            "when": None,
            "body": "PRAGMA foreign_keys = OFF;",
        }
        with self.assertRaises(tt.Untranslatable):
            tt.translate_trigger(bad_trig, "learning", {"t"})

        bad_when_trig = {
            "name": "bad_when",
            "table": "t",
            "timing": "BEFORE",
            "event": "INSERT",
            "update_of": [],
            "when": "unknown_sqlite_udf(NEW.x) = 'text'",
            "body": "SELECT RAISE(ABORT, 'bad');",
        }
        with self.assertRaises(tt.Untranslatable):
            tt.translate_trigger(bad_when_trig, "learning", {"t"})

    def test_committed_trigger_error_contract_matches_all_55_pairs_and_48_messages(self) -> None:
        self.assertTrue(CONTRACT_PATH.is_file(), f"Missing committed contract: {CONTRACT_PATH}")
        committed = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
        fresh = tt.build_trigger_error_contract(LOGICAL_DIR, REPO_ROOT)

        self.assertEqual(committed["summary"]["total_triggers"], 167)
        self.assertEqual(committed["summary"]["distinct_error_messages"], 48)
        self.assertEqual(committed["summary"]["domain_message_pairs"], 55)
        self.assertEqual(len(committed["contracts"]), 55)
        self.assertEqual(
            {(c["domain"], c["message"]) for c in committed["contracts"]},
            {(c["domain"], c["message"]) for c in fresh["contracts"]},
        )
        self.assertGreaterEqual(committed["summary"]["messages_with_code_match_sites"], 11)
        self.assertGreaterEqual(len(committed["global_constraint_match_sites"]), 1)

        # Verify E1 public hygiene on contract JSON (zero real IPs, UUIDs, DSNs, buckets)
        raw = CONTRACT_PATH.read_text(encoding="utf-8")
        for pat in (
            r"postgres(?:ql)?://\S+:\S+@",
            r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
            r"\.workers\.dev\b",
            r"gs://[a-z0-9]",
        ):
            self.assertIsNone(re.search(pat, raw, re.IGNORECASE), f"E1 hygiene hit `{pat}` in contract JSON")


if __name__ == "__main__":
    unittest.main(verbosity=2)
