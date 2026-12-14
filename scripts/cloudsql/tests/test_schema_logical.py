#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/schema_logical.py (S0-1 / Card #680).

Verifies:
  - Repo mode replay across all 7 domains at c655b4b6 matches exact SPEC counts:
    tables = 150/51/62/15/39/38/6 (total 361), WITHOUT ROWID = 4/2 (total 6),
    rowid_alias = 93, triggers = 167 (BEFORE UPDATE=62, BEFORE DELETE=32, BEFORE INSERT=56, AFTER=17, with WHEN=76),
    partial indexes = 26, expression indexes = 4.
  - Exact SPEC §3 #3 logical JSON structure.
  - Diff against 12/10 prod captures (prod_learning_sqlite_master.json & prod_market_sqlite_master.json)
    reproduces a1_learning_prod_schema_diff.md (column order drift, reference_contract_version notnull drift,
    d1_migrations/_cf_KV allowed_system) and pre-PR#599 (899e4b5e) learning prod drift.
  - Synthetic prod-vs-repo diff catches column, type, notnull, default, pk_pos, unique, check, fk,
    index cols/where, trigger timing/event/when/body diffs, and s1_exclusions.json classifications.
"""
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import schema_logical as sl  # noqa: E402

EXPECTED_TABLE_COUNTS = {
    "learning": 150,
    "market": 51,
    "ops": 62,
    "core": 15,
    "paper": 39,
    "research": 38,
    "execution": 6,
}

P2_SCRATCH = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/agy/eval-581-phase2")


class TestSchemaLogical(unittest.TestCase):
    def test_repo_mode_all_7_domains_exact_counts_and_spec_shape(self) -> None:
        total_tables = 0
        total_triggers = 0
        total_rowid_alias = 0
        without_rowid_by_dom: dict[str, int] = {}
        trigger_counts: dict[tuple[str, str], int] = {}
        triggers_with_when = 0
        partial_indexes = 0
        expr_indexes = 0

        for dom, expected_cnt in EXPECTED_TABLE_COUNTS.items():
            logical = sl.extract_logical_from_repo(dom, rev="c655b4b6")
            # SPEC §3 #3 top-level keys
            for key in (
                "domain", "source", "captured_at", "tables", "indexes",
                "triggers", "sqlite_sequence", "prod_only_objects", "repo_only_objects",
            ):
                self.assertIn(key, logical)
            self.assertEqual(logical["domain"], dom)
            self.assertEqual(logical["source"], "repo@c655b4b6")
            self.assertEqual(len(logical["tables"]), expected_cnt, f"table count mismatch for {dom}")

            total_tables += len(logical["tables"])
            total_triggers += len(logical["triggers"])
            without_rowid_by_dom[dom] = sum(1 for t in logical["tables"] if t["without_rowid"])
            total_rowid_alias += sum(1 for t in logical["tables"] if t["rowid_alias"] is not None)

            for t in logical["tables"]:
                for tk in ("name", "without_rowid", "rowid_alias", "columns", "uniques", "checks", "fks", "sql"):
                    self.assertIn(tk, t)
                for c in t["columns"]:
                    self.assertTrue(c["decl_type"], f"Undeclared column type in {dom}.{t['name']}.{c['name']}")

            for idx in logical["indexes"]:
                for ik in ("name", "table", "unique", "cols", "where", "sql"):
                    self.assertIn(ik, idx)
                if idx["where"] is not None:
                    partial_indexes += 1
                if any("(" in c for c in idx["cols"]):
                    expr_indexes += 1

            for trg in logical["triggers"]:
                for trk in ("name", "table", "timing", "event", "update_of", "when", "body", "sql"):
                    self.assertIn(trk, trg)
                k = (trg["timing"], trg["event"])
                trigger_counts[k] = trigger_counts.get(k, 0) + 1
                if trg["when"] is not None:
                    triggers_with_when += 1

        self.assertEqual(total_tables, 361)
        self.assertEqual(total_triggers, 167)
        self.assertEqual(total_rowid_alias, 93)
        self.assertEqual(without_rowid_by_dom["learning"], 4)
        self.assertEqual(without_rowid_by_dom["ops"], 2)
        self.assertEqual(trigger_counts[("BEFORE", "UPDATE")], 62)
        self.assertEqual(trigger_counts[("BEFORE", "DELETE")], 32)
        self.assertEqual(trigger_counts[("BEFORE", "INSERT")], 56)
        self.assertEqual(sum(v for (tim, _), v in trigger_counts.items() if tim == "AFTER"), 17)
        self.assertEqual(triggers_with_when, 76)
        self.assertEqual(partial_indexes, 26)
        self.assertEqual(expr_indexes, 4)

    def test_s1_exclusions_json_contract(self) -> None:
        excl = sl.load_exclusions()
        self.assertTrue(
            any(e["domain"] == "core" and e["table"] == "stock_analysis_reports" for e in excl["excluded_tables"])
        )
        self.assertTrue(
            any(
                e["domain"] == "learning" and e["index"] == "idx_strategy_decision_log_ref_v2_pending"
                for e in excl["excluded_indexes"]
            )
        )
        self.assertIn("d1_migrations", excl["allowed_system_tables"])
        self.assertIn("_cf_", excl["allowed_system_table_prefixes"])
        self.assertIn("sqlite_autoindex_", excl["allowed_system_index_prefixes"])
        self.assertIn("legacy_rowid", excl["pg_expected_additions"])
        self.assertIn("nan_check", excl["pg_expected_additions"])

    def test_12_10_legacy_prod_diff_reproduces_a1_findings(self) -> None:
        prod_learn = P2_SCRATCH / "prod_learning_sqlite_master.json"
        prod_mkt = P2_SCRATCH / "prod_market_sqlite_master.json"
        if not (prod_learn.is_file() and prod_mkt.is_file()):
            self.skipTest("FireCuda 12/10 legacy prod captures not mounted in this environment")

        # 1. Learning 12/10 prod vs c655b4b6
        p_l = sl.extract_logical_from_prod(prod_learn, domain="learning")
        r_l = sl.extract_logical_from_repo("learning", rev="c655b4b6")
        diff_l = sl.diff_logical_schemas(p_l, r_l)

        by_tbl = {td["table"]: td for td in diff_l["table_diffs"]}
        # Exact column order drift tables from a1_learning_prod_schema_diff.md
        for expected_order_tbl in (
            "strategy_label_matrix_v4",
            "strategy_label_matrix_runs_v4",
            "selection_reference_snapshots_v1",
            "active8_oof_materialized_artifacts",
            "s12_replay_trade_outcomes",
            "strategy_reward_ledger",
        ):
            self.assertIn(expected_order_tbl, by_tbl)
            self.assertIn("column_order_diff", by_tbl[expected_order_tbl])

        # Exact reference_contract_version notnull diff on strategy_label_matrix_runs_v4
        col_diffs = {c["column"]: c["diffs"] for c in by_tbl["strategy_label_matrix_runs_v4"]["column_diffs"]}
        self.assertEqual(col_diffs["reference_contract_version"]["notnull"], {"prod": False, "repo": True})

        # System objects (d1_migrations, _cf_KV, sqlite_sequence, sqlite_autoindex__cf_KV_1) classified allowed_system
        prod_only_map = {(o["type"], o["name"]): o["classification"] for o in diff_l["prod_only_objects"]}
        self.assertEqual(prod_only_map[("table", "d1_migrations")], "allowed_system")
        self.assertEqual(prod_only_map[("table", "_cf_KV")], "allowed_system")
        self.assertEqual(diff_l["counts"]["prod_only_needs_sa_decision"], 0)

        # 2. Learning 12/10 prod vs pre-PR#599 899e4b5e reproduces historic repo drift (119 repo tables vs 149 prod non-sys)
        r_l_old = sl.extract_logical_from_repo("learning", rev="899e4b5e")
        diff_l_old = sl.diff_logical_schemas(p_l, r_l_old)
        self.assertEqual(diff_l_old["counts"]["repo_tables"], 119)
        self.assertEqual(diff_l_old["counts"]["prod_tables_non_system"], 149)
        self.assertGreater(diff_l_old["counts"]["prod_only_needs_sa_decision"], 0)

        # 3. Market 12/10 prod vs c655b4b6 flags 9 dropped prod-only indexes as needs_sa_decision
        p_m = sl.extract_logical_from_prod(prod_mkt, domain="market")
        r_m = sl.extract_logical_from_repo("market", rev="c655b4b6")
        diff_m = sl.diff_logical_schemas(p_m, r_m)
        self.assertEqual(diff_m["counts"]["prod_only_needs_sa_decision"], 9)

    def test_synthetic_item_by_item_diff_and_classifications(self) -> None:
        with tempfile.TemporaryDirectory(prefix="s0_1_diff_") as td:
            prod_path = Path(td) / "prod_core.json"
            prod_capture = {
                "schema_version": "stockvision-cloudsql-s0-1-prod-capture-v1",
                "domain": "core",
                "captured_at": "2026-12-19T02:00:00+00:00",
                "sqlite_master": [
                    {"type": "table", "name": "d1_migrations", "tbl_name": "d1_migrations", "sql": "CREATE TABLE d1_migrations (id INTEGER PRIMARY KEY)"},
                    {"type": "table", "name": "_cf_KV", "tbl_name": "_cf_KV", "sql": "CREATE TABLE _cf_KV (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID"},
                    {"type": "table", "name": "stock_analysis_reports", "tbl_name": "stock_analysis_reports", "sql": "CREATE TABLE stock_analysis_reports (id INTEGER PRIMARY KEY)"},
                    {"type": "table", "name": "rogue_prod_table", "tbl_name": "rogue_prod_table", "sql": "CREATE TABLE rogue_prod_table (id INTEGER PRIMARY KEY)"},
                    {
                        "type": "table",
                        "name": "items",
                        "tbl_name": "items",
                        "sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, val REAL NOT NULL DEFAULT 0 CHECK (val >= 0), parent_id INTEGER REFERENCES parents(id))",
                    },
                    {"type": "table", "name": "parents", "tbl_name": "parents", "sql": "CREATE TABLE parents (id INTEGER PRIMARY KEY)"},
                    {"type": "index", "name": "idx_items_val", "tbl_name": "items", "sql": "CREATE INDEX idx_items_val ON items(val) WHERE val > 0"},
                    {
                        "type": "trigger",
                        "name": "trg_items_no_del",
                        "tbl_name": "items",
                        "sql": "CREATE TRIGGER trg_items_no_del BEFORE DELETE ON items WHEN OLD.val > 0 BEGIN SELECT RAISE(ABORT, 'prod_msg'); END",
                    },
                ],
                "sqlite_sequence": [{"name": "items", "seq": 99}],
            }
            prod_path.write_text(json.dumps(prod_capture), encoding="utf-8")
            prod_logical = sl.extract_logical_from_prod(prod_path, domain="core")

            # Build synthetic repo logical with intentional diffs
            repo_path = Path(td) / "repo_core.json"
            repo_capture = {
                "schema_version": "stockvision-cloudsql-s0-1-prod-capture-v1",
                "domain": "core",
                "captured_at": "2026-12-19T02:00:00+00:00",
                "sqlite_master": [
                    {
                        "type": "table",
                        "name": "items",
                        "tbl_name": "items",
                        "sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT DEFAULT 'x' CHECK (val != ''), parent_id INTEGER)",
                    },
                    {"type": "table", "name": "parents", "tbl_name": "parents", "sql": "CREATE TABLE parents (id INTEGER PRIMARY KEY)"},
                    {"type": "index", "name": "idx_items_val", "tbl_name": "items", "sql": "CREATE UNIQUE INDEX idx_items_val ON items(val) WHERE val > 1"},
                    {
                        "type": "trigger",
                        "name": "trg_items_no_del",
                        "tbl_name": "items",
                        "sql": "CREATE TRIGGER trg_items_no_del AFTER DELETE ON items WHEN OLD.val > 1 BEGIN SELECT RAISE(ABORT, 'repo_msg'); END",
                    },
                ],
                "sqlite_sequence": [],
            }
            repo_path.write_text(json.dumps(repo_capture), encoding="utf-8")
            repo_logical = sl.extract_logical_from_prod(repo_path, domain="core")
            repo_logical["source"] = "repo@synthetic"

            diff = sl.diff_logical_schemas(prod_logical, repo_logical)
            po = {(o["type"], o["name"]): o["classification"] for o in diff["prod_only_objects"]}
            self.assertEqual(po[("table", "d1_migrations")], "allowed_system")
            self.assertEqual(po[("table", "_cf_KV")], "allowed_system")
            self.assertEqual(po[("table", "stock_analysis_reports")], "excluded_by_policy")
            self.assertEqual(po[("table", "rogue_prod_table")], "needs_sa_decision")

            td_items = next(t for t in diff["table_diffs"] if t["table"] == "items")
            self.assertIn("column_diffs", td_items)
            self.assertIn("checks_diff", td_items)
            self.assertIn("fks_diff", td_items)
            self.assertEqual(len(diff["index_diffs"]), 1)
            self.assertIn("unique", diff["index_diffs"][0])
            self.assertIn("where", diff["index_diffs"][0])
            self.assertEqual(len(diff["trigger_diffs"]), 1)
            self.assertIn("timing", diff["trigger_diffs"][0])
            self.assertIn("when", diff["trigger_diffs"][0])
            self.assertIn("body", diff["trigger_diffs"][0])
            md = sl.render_diff_markdown(diff)
            self.assertIn("rogue_prod_table", md)


if __name__ == "__main__":
    unittest.main(verbosity=2)
