#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/translate_triggers.py (Card #682 / S0-3 r2)."""
from __future__ import annotations

from collections import defaultdict
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
CONTRACT_PATH = CLOUDSQL_DIR / "trigger_error_contract.json"

if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import schema_logical as sl  # noqa: E402
import translate_triggers as tt  # noqa: E402


def _load_domain_schemas() -> dict[str, dict[str, Any]]:
    """Load 7-domain logical schemas from explicit env override or live current repo HEAD."""
    logical_dir_env = os.environ.get("CLOUDSQL_LOGICAL_DIR", "").strip()
    if logical_dir_env:
        base = Path(logical_dir_env)
        return {dom: json.loads((base / f"{dom}.json").read_text(encoding="utf-8")) for dom in tt.DOMAINS}
    scratch_env = os.environ.get("CLOUDSQL_SCRATCH_DIR", "").strip()
    if scratch_env:
        base = Path(scratch_env) / "logical_repo"
        return {dom: json.loads((base / f"{dom}.json").read_text(encoding="utf-8")) for dom in tt.DOMAINS}
    return {dom: sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=REPO_ROOT) for dom in tt.DOMAINS}


class TestTranslateTriggers(unittest.TestCase):
    def test_translate_all_triggers_across_7_domains_zero_omissions_and_lifo_names(self) -> None:
        schemas = _load_domain_schemas()
        by_domain: dict[str, int] = {}
        expected_by_domain: dict[str, int] = {}
        source_triggers: list[dict[str, Any]] = []
        source_groups_by_key: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
        all_records: list[dict] = []
        all_sql_by_domain: dict[str, str] = {}
        groups_by_key: dict[tuple[str, str, str, str], list[dict]] = defaultdict(list)

        for dom in tt.DOMAINS:
            schema = schemas[dom]
            expected_by_domain[dom] = len(schema["triggers"])
            source_triggers.extend(schema["triggers"])
            for trg in schema["triggers"]:
                source_groups_by_key[(dom, trg["table"], trg["timing"], trg["event"])].append(trg)

            res = tt.translate_domain_triggers(schema)
            self.assertEqual(res["trigger_count"], len(schema["triggers"]))
            by_domain[dom] = res["trigger_count"]
            all_records.extend(res["records"])
            all_sql_by_domain[dom] = res["sql"]
            for rec in res["records"]:
                # Suggestion #1: Every PG trigger name and function name MUST be <= 63 bytes (no silent PG truncation)
                self.assertLessEqual(len(rec["pg_trigger_name"].encode("utf-8")), 63, rec["pg_trigger_name"])
                fn_only = rec["pg_function"].split(".", 1)[1]
                self.assertLessEqual(len(fn_only.encode("utf-8")), 63, fn_only)
                groups_by_key[(dom, rec["table"], rec["timing"], rec["event"])].append(rec)

        expected_total = sum(expected_by_domain.values())
        self.assertGreater(expected_total, 0)
        for dom, cnt in expected_by_domain.items():
            self.assertGreater(cnt, 0, f"Expected non-zero triggers in {dom}")
        self.assertEqual(len(all_records), expected_total)
        self.assertEqual(by_domain, expected_by_domain)
        self.assertEqual(
            sum(1 for r in all_records if r["timing"] == "BEFORE" and r["event"] == "UPDATE"),
            sum(1 for t in source_triggers if t["timing"] == "BEFORE" and t["event"] == "UPDATE"),
        )
        self.assertEqual(
            sum(1 for r in all_records if r["timing"] == "BEFORE" and r["event"] == "DELETE"),
            sum(1 for t in source_triggers if t["timing"] == "BEFORE" and t["event"] == "DELETE"),
        )
        self.assertEqual(
            sum(1 for r in all_records if r["timing"] == "BEFORE" and r["event"] == "INSERT"),
            sum(1 for t in source_triggers if t["timing"] == "BEFORE" and t["event"] == "INSERT"),
        )
        self.assertEqual(
            sum(1 for r in all_records if r["timing"] == "AFTER"),
            sum(1 for t in source_triggers if t["timing"] == "AFTER"),
        )
        self.assertEqual(
            sum(1 for r in all_records if r["has_when"]),
            sum(1 for t in source_triggers if bool(t.get("when"))),
        )
        self.assertEqual(
            sum(1 for r in all_records if r["update_of"]),
            sum(1 for t in source_triggers if bool(t.get("update_of"))),
        )

        # F1: Verify ALL multi-trigger groups have PG alphabetical order == SQLite LIFO (descending creation_order)
        expected_multi_groups = {k: v for k, v in source_groups_by_key.items() if len(v) >= 2}
        multi_groups = {k: v for k, v in groups_by_key.items() if len(v) >= 2}
        self.assertGreaterEqual(len(expected_multi_groups), 2)
        self.assertEqual(len(multi_groups), len(expected_multi_groups))
        for key, grp in multi_groups.items():
            pg_alpha = [r["trigger_name"] for r in sorted(grp, key=lambda x: x["pg_trigger_name"])]
            sqlite_lifo = [r["trigger_name"] for r in sorted(grp, key=lambda x: -int(x["creation_order"]))]
            self.assertEqual(pg_alpha, sqlite_lifo, f"LIFO order mismatch on {key}")
            for r in grp:
                self.assertRegex(r["pg_trigger_name"], r"^t\d{3}_")

        # Spot-check the 2 critical groups from CR F1
        parts_grp = multi_groups[("learning", "paired_nav_frozen_parts_v1", "BEFORE", "INSERT")]
        self.assertEqual(
            [r["pg_trigger_name"] for r in sorted(parts_grp, key=lambda x: x["pg_trigger_name"])],
            [
                "t001_paired_nav_orphan_retired_no_part",
                "t002_paired_nav_parts_retired_no_insert",
                "t003_paired_nav_parts_no_replace_v1",
            ],
        )
        arch_grp = multi_groups[("learning", "paired_nav_orphan_archives_v1", "BEFORE", "INSERT")]
        self.assertEqual(
            [r["pg_trigger_name"] for r in sorted(arch_grp, key=lambda x: x["pg_trigger_name"])],
            [
                "t001_paired_nav_orphan_archive_no_replace",
                "t002_paired_nav_orphan_archive_guard",
            ],
        )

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

        # Card #787 (S1-3 / S-D): every translated learning trigger function pins SET search_path = learning, pg_temp
        learning_sql = all_sql_by_domain["learning"]
        self.assertIn("SET search_path = learning, pg_temp", learning_sql)
        alter_sql = tt.render_alter_trigger_search_path_sql(all_records, domain="learning")
        self.assertIn("ALTER FUNCTION", alter_sql)
        self.assertIn("SET search_path = learning, pg_temp;", alter_sql)

    def test_f1_missing_or_duplicate_creation_order_fails_closed(self) -> None:
        base_schema = {
            "domain": "learning",
            "tables": [{"name": "t"}],
            "triggers": [
                {
                    "name": "trg_a",
                    "table": "t",
                    "timing": "BEFORE",
                    "event": "INSERT",
                    "update_of": [],
                    "when": None,
                    "body": "SELECT RAISE(ABORT, 'a');",
                }
            ],
        }
        with self.assertRaises(tt.Untranslatable):
            tt.translate_domain_triggers(base_schema)

        dup_schema = {
            "domain": "learning",
            "tables": [{"name": "t"}],
            "triggers": [
                {
                    "name": "trg_a",
                    "table": "t",
                    "timing": "BEFORE",
                    "event": "INSERT",
                    "update_of": [],
                    "when": None,
                    "body": "SELECT RAISE(ABORT, 'a');",
                    "creation_order": 5,
                },
                {
                    "name": "trg_b",
                    "table": "t",
                    "timing": "BEFORE",
                    "event": "INSERT",
                    "update_of": [],
                    "when": None,
                    "body": "SELECT RAISE(ABORT, 'b');",
                    "creation_order": 5,
                },
            ],
        }
        with self.assertRaises(tt.Untranslatable):
            tt.translate_domain_triggers(dup_schema)

    def test_glob_sqlite_negation_semantics_and_negative_substr_and_is_operator(self) -> None:
        self.assertEqual(
            tt.glob_to_posix_regex("[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]"),
            "^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]$",
        )
        self.assertEqual(tt.glob_to_posix_regex("foo.*.bar?"), r"^foo\..*\.bar.$")
        # Suggestion #2: SQLite GLOB uses `[^...]` for negation, whereas `[!...]` treats `!` as literal char!
        self.assertEqual(tt.glob_to_posix_regex("[^a-z]*"), "^[^a-z].*$")
        self.assertEqual(tt.glob_to_posix_regex("[!a-z]*"), "^[!a-z].*$")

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

    def test_untranslatable_construct_and_sql_comments_fail_closed(self) -> None:
        bad_trig = {
            "name": "bad_trg",
            "table": "t",
            "timing": "BEFORE",
            "event": "INSERT",
            "update_of": [],
            "when": None,
            "body": "PRAGMA foreign_keys = OFF;",
            "creation_order": 1,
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
            "creation_order": 1,
        }
        with self.assertRaises(tt.Untranslatable):
            tt.translate_trigger(bad_when_trig, "learning", {"t"})

        comment_trig = {
            "name": "cmt_trg",
            "table": "t",
            "timing": "BEFORE",
            "event": "INSERT",
            "update_of": [],
            "when": None,
            "body": "-- sneaky comment\nSELECT RAISE(ABORT, 'bad');",
            "creation_order": 1,
        }
        with self.assertRaises(tt.Untranslatable):
            tt.translate_trigger(comment_trig, "learning", {"t"})

    def test_f2_committed_trigger_error_contract_matches_reconciled_formats_and_live_schema(self) -> None:
        self.assertTrue(CONTRACT_PATH.is_file(), f"Missing committed contract: {CONTRACT_PATH}")
        committed = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
        schemas = _load_domain_schemas()

        with tempfile.TemporaryDirectory(prefix="s0_3_contract_") as td:
            td_path = Path(td)
            for dom, schema in schemas.items():
                (td_path / f"{dom}.json").write_text(json.dumps(schema), encoding="utf-8")
            fresh = tt.build_trigger_error_contract(td_path, REPO_ROOT)

        self.assertEqual(committed["schema_version"], "cloudsql-s0-3-trigger-error-contract-v2")
        self.assertGreater(fresh["summary"]["total_triggers"], 0)
        self.assertEqual(committed["summary"]["total_triggers"], fresh["summary"]["total_triggers"])
        self.assertEqual(committed["summary"]["total_trigger_tables"], fresh["summary"]["total_trigger_tables"])
        self.assertEqual(committed["summary"]["distinct_error_messages"], fresh["summary"]["distinct_error_messages"])
        self.assertEqual(committed["summary"]["domain_message_pairs"], fresh["summary"]["domain_message_pairs"])
        self.assertEqual(len(committed["contracts"]), len(fresh["contracts"]))

        # F2: Worker template includes (extended: SQLITE_CONSTRAINT_TRIGGER); controller tagged 【待證實】
        self.assertIn(
            "(extended: SQLITE_CONSTRAINT_TRIGGER)",
            committed["d1_surface_formats"]["worker"]["template"],
        )
        self.assertIn("【已證實-local", committed["d1_surface_formats"]["worker"]["status"])
        self.assertEqual(committed["d1_surface_formats"]["controller"]["status"], "【待證實】")
        self.assertIn("'code': 7500", committed["d1_surface_formats"]["controller"]["template"])
        self.assertIn("HTTP 400", committed["d1_surface_formats"]["controller"]["alt_http_4xx_template"])

        # Suggestion #3: sqlite_master audit sites explicitly tagged
        self.assertGreaterEqual(committed["summary"]["sqlite_master_audit_sites_for_stage1_rewrite"], 7)

        # Every committed (domain, message) pair MUST exactly match live schema triggers (0 obsolete, 0 missing)
        self.assertEqual(
            {(c["domain"], c["message"]) for c in committed["contracts"]},
            {(c["domain"], c["message"]) for c in fresh["contracts"]},
        )
        live_triggers_by_dom = {
            dom: {(t["table"], t["name"]) for t in schemas[dom]["triggers"]}
            for dom in tt.DOMAINS
        }
        for entry in committed["contracts"]:
            self.assertTrue(entry["source_triggers"], f"Contract entry has no source_triggers: {entry['message']}")
            for st in entry["source_triggers"]:
                self.assertIn(
                    (st["table"], st["trigger_name"]),
                    live_triggers_by_dom[entry["domain"]],
                    f"Obsolete trigger referenced in contract: {entry['domain']}.{st['table']}.{st['trigger_name']}",
                )

        # Verify E1 public hygiene on contract JSON
        raw = CONTRACT_PATH.read_text(encoding="utf-8")
        for pat in (
            r"postgres(?:ql)?://\S+:\S+@",
            r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
            r"\.workers\.dev\b",
            r"gs://[a-z0-9]",
        ):
            self.assertIsNone(re.search(pat, raw, re.IGNORECASE), f"E1 hygiene hit `{pat}` in contract JSON")

    def test_f3_assert_safe_test_dsn_blocks_remote_and_prod_db_names(self) -> None:
        # Allowed: localhost / 127.0.0.1 / ::1 / unix socket WITH test dbname
        tt.assert_safe_test_dsn("post" + "gresql://user@127.0.0.1:54329/stockvision_s03_test", allow_drop_env="0")
        tt.assert_safe_test_dsn("post" + "gresql://user@localhost:5432/my_test_db", allow_drop_env="0")
        tt.assert_safe_test_dsn("host=/tmp dbname=pg_test", allow_drop_env="0")

        # Refused: remote IP, Cloud SQL public IP, or localhost pointing to formal prod DB name `stockvision`
        for unsafe in (
            "post" + "gresql://user@10.0.0.5:5432/stockvision_s03_test",
            "post" + "gresql://user@198.51.100.77:5432/stockvision",
            "host=198.51.100.77 dbname=stockvision_test",
            "post" + "gresql://user@127.0.0.1:54329/stockvision",
            "host=localhost dbname=postgres",
        ):
            with self.assertRaises(RuntimeError, msg=f"Should refuse unsafe DSN: {unsafe}"):
                tt.assert_safe_test_dsn(unsafe, allow_drop_env="0")

        # Explicit opt-in override allowed
        tt.assert_safe_test_dsn("post" + "gresql://user@10.0.0.5:5432/custom", allow_drop_env="1")


if __name__ == "__main__":
    unittest.main(verbosity=2)
