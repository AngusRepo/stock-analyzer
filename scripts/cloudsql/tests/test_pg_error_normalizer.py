#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/pg_error_normalizer.py (Card #682 / S0-3 r2)."""
from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
CONTRACT_PATH = CLOUDSQL_DIR / "trigger_error_contract.json"

if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import pg_error_normalizer as norm  # noqa: E402


class TestPgErrorNormalizer(unittest.TestCase):
    def test_f2_every_contract_message_matches_reconciled_formats_and_runtime_matchers(self) -> None:
        contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
        distinct_msgs = {c["message"] for c in contract["contracts"]}
        self.assertGreater(len(contract["contracts"]), 0)
        self.assertEqual(len(contract["contracts"]), contract["summary"]["domain_message_pairs"])
        self.assertEqual(len(distinct_msgs), contract["summary"]["distinct_error_messages"])
        self.assertEqual(norm.CONTRACT_TRIGGER_MESSAGES, frozenset(distinct_msgs))

        runtime_matcher_hits = 0
        for entry in contract["contracts"]:
            msg = entry["message"]
            sqlstate = entry["pg_sqlstate"]
            self.assertEqual(sqlstate, "P0001")
            self.assertTrue(norm.is_trigger_error(sqlstate))

            w_out = norm.normalize(sqlstate, msg, surface="worker")
            c_out = norm.normalize(sqlstate, msg, surface="controller")

            self.assertEqual(w_out, entry["d1_worker_actual_format"])
            self.assertIn("(extended: SQLITE_CONSTRAINT_TRIGGER)", w_out)
            self.assertEqual(c_out, entry["d1_rest_controller_format"])
            self.assertEqual(norm.extract_trigger_message(w_out), msg)
            self.assertEqual(norm.extract_trigger_message(c_out), msg)

            # Verify global SQLITE_CONSTRAINT matchers (e.g. marketScreener.ts:452) match normalized output
            for gsite in contract["global_constraint_match_sites"]:
                out = w_out if gsite["surface"] == "worker" else c_out
                flags = re.IGNORECASE if "i" in gsite.get("flags", "") else 0
                if gsite["match_kind"] == "regex":
                    self.assertRegex(out, re.compile(gsite["pattern"], flags))
                else:
                    self.assertIn(gsite["pattern"], out)

            # Verify runtime error matchers (excluding sqlite_master DDL audit sites per Suggestion #3)
            for site in entry["code_match_sites"]:
                if not site.get("is_runtime_error_matcher", True):
                    self.assertEqual(site.get("stage1_rewrite"), "sqlite_master_audit")
                    continue
                runtime_matcher_hits += 1
                out = w_out if site["surface"] == "worker" else c_out
                flags = re.IGNORECASE if "i" in site.get("flags", "") else 0
                if site["match_kind"] == "regex":
                    self.assertRegex(
                        out,
                        re.compile(site["pattern"], flags),
                        f"Matcher failed for {site['file']}:{site['line']} on {out!r}",
                    )
                else:
                    self.assertIn(
                        site["pattern"],
                        out,
                        f"Substring matcher failed for {site['file']}:{site['line']} on {out!r}",
                    )

        self.assertGreaterEqual(runtime_matcher_hits, 1)

    def test_one_char_typo_and_non_contract_p0001_passthrough(self) -> None:
        # Suggestion #4: Non-contract P0001 messages MUST pass through as PG_ERROR[P0001] (NOT SQLITE_CONSTRAINT!)
        typo = norm.normalize("P0001", "artifact_delete_in_progress_or_donX", surface="worker")
        self.assertEqual(typo, "PG_ERROR[P0001]: artifact_delete_in_progress_or_donX")
        self.assertNotIn("SQLITE_CONSTRAINT", typo)
        self.assertNotRegex(typo, re.compile(r"artifact_r2_binding_missing|artifact_delete_in_progress_or_done"))

        unrelated = norm.normalize("P0001", "custom_plpgsql_non_trigger_error", surface="worker")
        self.assertEqual(unrelated, "PG_ERROR[P0001]: custom_plpgsql_non_trigger_error")
        self.assertIsNone(norm.extract_trigger_message(unrelated))

    def test_standard_pg_constraint_sqlstates_and_passthrough_and_invalid_surface(self) -> None:
        for code, expected_kind in (
            ("23505", "UNIQUE"),
            ("23503", "FOREIGN KEY"),
            ("23502", "NOT NULL"),
            ("23514", "CHECK"),
        ):
            self.assertFalse(norm.is_trigger_error(code))
            w_out = norm.normalize(code, "dup key", surface="worker")
            c_out = norm.normalize(code, "dup key", surface="controller")
            self.assertIn(expected_kind, w_out)
            self.assertIn("SQLITE_CONSTRAINT", w_out)
            self.assertIn("7500", c_out)
            self.assertIn("SQLITE_CONSTRAINT", c_out)

        other = norm.normalize("57014", "statement timeout", surface="worker")
        self.assertEqual(other, "PG_ERROR[57014]: statement timeout")

        with self.assertRaises(ValueError):
            norm.normalize("P0001", "x", surface="unknown")


if __name__ == "__main__":
    unittest.main(verbosity=2)
