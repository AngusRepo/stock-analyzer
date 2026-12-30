#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/schema_logical.py (S0-1 / Card #680, CR r2).

Verifies:
  - Repo mode replay across all 7 domains matches exact SPEC counts:
    tables = 150/51/62/15/39/38/6 (total 361), WITHOUT ROWID = 4/2 (total 6),
    rowid_alias = 93, triggers = 167 (BEFORE UPDATE=62, BEFORE DELETE=32, BEFORE INSERT=56, AFTER=17, with WHEN=76),
    partial indexes = 26, expression indexes = 4.
  - F2 logical JSON v2 fields:
    - tables[].autoincrement (bool), tables[].strict (bool)
    - columns[].collate (str | None)
    - fks[].deferrable (bool), fks[].initially_deferred (bool)
    - learning.sql s12_replay_cold_batches_v1.artifact_id FK has deferrable=True, initially_deferred=True
    - Synthetic --diff catches diffs in ALL 5 new F2 fields
  - F3 trigger creation_order:
    - Every trigger carries 1-based creation_order in SQLite creation / sqlite_master.rowid order
    - paired_nav_frozen_parts_v1: paired_nav_parts_no_replace_v1 < paired_nav_parts_retired_no_insert
    - paired_nav_orphan_archives_v1: paired_nav_orphan_archive_guard < paired_nav_orphan_archive_no_replace
    - Prod capture explicit rowid ordering & --diff detection of creation_order changes
  - S6 --fail-on-diff CLI exit code (1 on diff, 0 on clean) and capture domain mismatch rejection
  - S8 12/10 legacy captures & 12/11 pr553-prod 7-domain trigger-inclusive captures (auto-skipped if FireCuda absent)
"""
from __future__ import annotations

import contextlib
import io
import json
import subprocess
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
PR553_PROD_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/m1c/train-1212/pr553-prod")


def _git_has_rev(rev: str) -> bool:
    repo_root = sl.find_repo_root()
    proc = subprocess.run(
        ["git", "cat-file", "-e", f"{rev}^{{commit}}"],
        cwd=str(repo_root),
        capture_output=True,
        check=False,
    )
    return proc.returncode == 0


def _target_rev() -> str:
    return "c655b4b6" if _git_has_rev("c655b4b6") else "HEAD"


class TestSchemaLogical(unittest.TestCase):
    def test_repo_mode_all_7_domains_exact_counts_v2_and_trigger_order(self) -> None:
        rev = _target_rev()
        total_tables = 0
        total_triggers = 0
        total_rowid_alias = 0
        total_autoincrement = 0
        without_rowid_by_dom: dict[str, int] = {}
        trigger_counts: dict[tuple[str, str], int] = {}
        triggers_with_when = 0
        partial_indexes = 0
        expr_indexes = 0
        learning_logical: dict | None = None

        for dom, expected_cnt in EXPECTED_TABLE_COUNTS.items():
            logical = sl.extract_logical_from_repo(dom, rev=rev)
            if dom == "learning":
                learning_logical = logical
            self.assertEqual(logical["schema_version"], sl.LOGICAL_SCHEMA_VERSION)
            for key in (
                "schema_version", "domain", "source", "captured_at", "tables", "indexes",
                "triggers", "sqlite_sequence", "prod_only_objects", "repo_only_objects",
            ):
                self.assertIn(key, logical)
            self.assertEqual(logical["domain"], dom)
            self.assertEqual(logical["source"], f"repo@{rev}")
            if rev == "c655b4b6":
                self.assertEqual(len(logical["tables"]), expected_cnt, f"table count mismatch for {dom}")
            else:
                self.assertGreater(len(logical["tables"]), 0, f"expected non-empty tables for {dom}")

            total_tables += len(logical["tables"])
            total_triggers += len(logical["triggers"])
            without_rowid_by_dom[dom] = sum(1 for t in logical["tables"] if t["without_rowid"])
            total_rowid_alias += sum(1 for t in logical["tables"] if t["rowid_alias"] is not None)
            total_autoincrement += sum(1 for t in logical["tables"] if t["autoincrement"])

            for t in logical["tables"]:
                for tk in (
                    "name", "without_rowid", "autoincrement", "strict",
                    "rowid_alias", "columns", "uniques", "checks", "fks", "sql",
                ):
                    self.assertIn(tk, t)
                self.assertIsInstance(t["autoincrement"], bool)
                self.assertIsInstance(t["strict"], bool)
                for c in t["columns"]:
                    self.assertTrue(c["decl_type"], f"Undeclared column type in {dom}.{t['name']}.{c['name']}")
                    self.assertIn("collate", c)
                    self.assertTrue(c["collate"] is None or isinstance(c["collate"], str))
                for fk in t["fks"]:
                    self.assertIn("deferrable", fk)
                    self.assertIn("initially_deferred", fk)
                    self.assertIsInstance(fk["deferrable"], bool)
                    self.assertIsInstance(fk["initially_deferred"], bool)

            for idx in logical["indexes"]:
                for ik in ("name", "table", "unique", "cols", "where", "sql"):
                    self.assertIn(ik, idx)
                if idx["where"] is not None:
                    partial_indexes += 1
                if any("(" in c for c in idx["cols"]):
                    expr_indexes += 1

            # F3: triggers carry 1-based sequential creation_order
            expected_orders = list(range(1, len(logical["triggers"]) + 1))
            actual_orders = [trg["creation_order"] for trg in logical["triggers"]]
            self.assertEqual(actual_orders, expected_orders)
            for trg in logical["triggers"]:
                for trk in ("name", "table", "timing", "event", "update_of", "when", "body", "creation_order", "sql"):
                    self.assertIn(trk, trg)
                k = (trg["timing"], trg["event"])
                trigger_counts[k] = trigger_counts.get(k, 0) + 1
                if trg["when"] is not None:
                    triggers_with_when += 1

        if rev == "c655b4b6":
            self.assertEqual(total_tables, 361)
            self.assertEqual(total_triggers, 167)
            self.assertEqual(total_rowid_alias, 93)
            self.assertEqual(total_autoincrement, 83)
            self.assertEqual(without_rowid_by_dom["learning"], 4)
            self.assertEqual(without_rowid_by_dom["ops"], 2)
            self.assertEqual(trigger_counts[("BEFORE", "UPDATE")], 62)
            self.assertEqual(trigger_counts[("BEFORE", "DELETE")], 32)
            self.assertEqual(trigger_counts[("BEFORE", "INSERT")], 56)
            self.assertEqual(sum(v for (tim, _), v in trigger_counts.items() if tim == "AFTER"), 17)
            self.assertEqual(triggers_with_when, 76)
            self.assertEqual(partial_indexes, 26)
            self.assertEqual(expr_indexes, 4)
        else:
            # Shallow clone fallback when historical c655b4b6 commit is unavailable: assert live structural invariants
            self.assertGreater(total_tables, 300)
            self.assertGreater(total_triggers, 100)
            self.assertGreater(total_rowid_alias, 50)
            self.assertGreater(total_autoincrement, 50)

        # F2 real-schema check: learning.sql s12_replay_cold_batches_v1 has DEFERRABLE INITIALLY DEFERRED FK
        assert learning_logical is not None
        cold_batches = next(t for t in learning_logical["tables"] if t["name"] == "s12_replay_cold_batches_v1")
        art_fk = next(fk for fk in cold_batches["fks"] if fk["cols"] == ["artifact_id"])
        self.assertEqual(art_fk["ref_table"], "learning_retention_releases_v1")
        self.assertTrue(art_fk["deferrable"])
        self.assertTrue(art_fk["initially_deferred"])

        # F3 real-schema check: exact trigger creation_order on both same-table pairs
        # (note paired_nav_orphan_retired_no_part is alphabetically first yet created LAST -> catches ORDER BY name!)
        trg_order = {trg["name"]: trg["creation_order"] for trg in learning_logical["triggers"]}
        self.assertLess(
            trg_order["paired_nav_parts_no_replace_v1"],
            trg_order["paired_nav_parts_retired_no_insert"],
        )
        self.assertLess(
            trg_order["paired_nav_parts_retired_no_insert"],
            trg_order["paired_nav_orphan_retired_no_part"],
        )
        self.assertLess(
            trg_order["paired_nav_orphan_archive_guard"],
            trg_order["paired_nav_orphan_archive_no_replace"],
        )

    def test_s1_exclusions_json_contract(self) -> None:
        excl = sl.load_exclusions()
        self.assertTrue(
            any(e["domain"] == "core" and e["table"] == "stock_analysis_reports" for e in excl["excluded_tables"])
        )
        self.assertTrue(
            any(e["domain"] == "paper" and e["table"] == "debate_memory" for e in excl["excluded_tables"])
        )
        self.assertTrue(
            any(e["domain"] == "research" and e["table"] == "debate_ab_log" for e in excl["excluded_tables"])
        )
        # Card #798 PR-C (G4): idx_strategy_decision_log_ref_v2_pending removed from excluded_indexes
        self.assertFalse(
            any(
                e["domain"] == "learning" and e["index"] == "idx_strategy_decision_log_ref_v2_pending"
                for e in excl["excluded_indexes"]
            )
        )
        for dom, idx in (
            ("paper", "idx_debate_memory_sym_date"),
            ("paper", "idx_debate_memory_date"),
            ("research", "idx_debate_ab_date"),
            ("research", "idx_debate_ab_model"),
            ("research", "idx_debate_ab_symbol"),
        ):
            self.assertTrue(
                any(e["domain"] == dom and e["index"] == idx for e in excl["excluded_indexes"]),
                f"missing excluded index {dom}.{idx}",
            )
        self.assertIn("d1_migrations", excl["allowed_system_tables"])
        self.assertIn("_cf_", excl["allowed_system_table_prefixes"])
        self.assertIn("sqlite_autoindex_", excl["allowed_system_index_prefixes"])
        self.assertIn("legacy_rowid", excl["pg_expected_additions"])
        self.assertIn("nan_check", excl["pg_expected_additions"])

    def test_card_756_retired_debate_tables_excluded_in_prod_vs_repo_diff(self) -> None:
        """Card #756 + #944: pre-DROP prod snapshots with debate_memory/debate_ab_log classify excluded_by_policy."""
        excl = sl.load_exclusions()
        for dom, tbl, idxs in (
            ("paper", "debate_memory", ["idx_debate_memory_sym_date", "idx_debate_memory_date"]),
            ("research", "debate_ab_log", ["idx_debate_ab_date", "idx_debate_ab_model", "idx_debate_ab_symbol"]),
        ):
            prod_logical = {
                "schema_version": sl.LOGICAL_SCHEMA_VERSION,
                "domain": dom,
                "source": "prod@unit",
                "tables": [{"name": tbl, "columns": [], "uniques": [], "checks": [], "fks": []}],
                "indexes": [{"name": idx, "table": tbl, "unique": False, "cols": ["id"], "where": None} for idx in idxs],
                "triggers": [],
                "views": [],
                "capture_meta": {"types_captured": ["table", "index", "trigger", "view"]},
            }
            repo_logical = {
                "schema_version": sl.LOGICAL_SCHEMA_VERSION,
                "domain": dom,
                "source": "repo@unit",
                "tables": [],
                "indexes": [],
                "triggers": [],
                "views": [],
            }
            diff = sl.diff_logical_schemas(prod_logical, repo_logical, exclusions=excl)
            po = {(o["type"], o["name"]): o["classification"] for o in diff["prod_only_objects"]}
            self.assertEqual(po[("table", tbl)], "excluded_by_policy")
            for idx in idxs:
                self.assertEqual(po[("index", idx)], "excluded_by_policy")
            self.assertEqual(diff["counts"]["prod_only_needs_sa_decision"], 0)

    def test_f2_v2_fields_and_f3_prod_rowid_order_and_diff(self) -> None:
        """Verify ALL 5 F2 fields + F3 rowid trigger creation_order extraction & --diff detection."""
        with tempfile.TemporaryDirectory(prefix="s0_1_v2_") as td:
            prod_path = Path(td) / "prod_core.json"
            repo_path = Path(td) / "repo_core.json"

            # Notice: triggers intentionally have non-alphabetical rowid order (trg_z rowid=10 < trg_a rowid=20)
            prod_capture = {
                "schema_version": "stockvision-cloudsql-s0-1-prod-capture-v2",
                "domain": "core",
                "captured_at": "2026-12-19T02:00:00+00:00",
                "sqlite_master": [
                    {
                        "rowid": 1,
                        "type": "table",
                        "name": "parents",
                        "tbl_name": "parents",
                        "sql": "CREATE TABLE parents (id INTEGER PRIMARY KEY AUTOINCREMENT, code TEXT COLLATE NOCASE) STRICT",
                    },
                    {
                        "rowid": 2,
                        "type": "table",
                        "name": "children",
                        "tbl_name": "children",
                        "sql": (
                            "CREATE TABLE children ("
                            "id INTEGER PRIMARY KEY, "
                            "parent_id INTEGER REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED, "
                            "alt_parent_id INTEGER, "
                            "FOREIGN KEY (alt_parent_id) REFERENCES parents(id) DEFERRABLE INITIALLY IMMEDIATE"
                            ")"
                        ),
                    },
                    {
                        "rowid": 10,
                        "type": "trigger",
                        "name": "trg_z_first",
                        "tbl_name": "children",
                        "sql": "CREATE TRIGGER trg_z_first BEFORE INSERT ON children BEGIN SELECT 1; END",
                    },
                    {
                        "rowid": 20,
                        "type": "trigger",
                        "name": "trg_a_second",
                        "tbl_name": "children",
                        "sql": "CREATE TRIGGER trg_a_second BEFORE INSERT ON children BEGIN SELECT 2; END",
                    },
                ],
                "sqlite_sequence": [{"name": "parents", "seq": 10}],
            }
            prod_path.write_text(json.dumps(prod_capture), encoding="utf-8")
            prod_logical = sl.extract_logical_from_prod(prod_path, domain="core")

            # Verify F2 extraction on prod_logical
            parents = next(t for t in prod_logical["tables"] if t["name"] == "parents")
            self.assertTrue(parents["autoincrement"])
            self.assertTrue(parents["strict"])
            code_col = next(c for c in parents["columns"] if c["name"] == "code")
            self.assertEqual(code_col["collate"], "NOCASE")

            children = next(t for t in prod_logical["tables"] if t["name"] == "children")
            self.assertFalse(children["autoincrement"])
            self.assertFalse(children["strict"])
            fk_col = next(fk for fk in children["fks"] if fk["cols"] == ["parent_id"])
            self.assertTrue(fk_col["deferrable"])
            self.assertTrue(fk_col["initially_deferred"])
            fk_tbl = next(fk for fk in children["fks"] if fk["cols"] == ["alt_parent_id"])
            self.assertTrue(fk_tbl["deferrable"])
            self.assertFalse(fk_tbl["initially_deferred"])

            # Verify F3 rowid order preserved (trg_z_first=1 < trg_a_second=2)
            self.assertEqual([t["name"] for t in prod_logical["triggers"]], ["trg_z_first", "trg_a_second"])
            self.assertEqual([t["creation_order"] for t in prod_logical["triggers"]], [1, 2])

            # S6: Domain mismatch raises ValueError
            with self.assertRaises(ValueError):
                sl.extract_logical_from_prod(prod_path, domain="market")

            # Build repo counterpart with ALL 5 F2 fields changed + trigger creation_order swapped
            repo_capture = {
                "schema_version": "stockvision-cloudsql-s0-1-prod-capture-v2",
                "domain": "core",
                "captured_at": "2026-12-19T02:00:00+00:00",
                "sqlite_master": [
                    {
                        "rowid": 1,
                        "type": "table",
                        "name": "parents",
                        "tbl_name": "parents",
                        "sql": "CREATE TABLE parents (id INTEGER PRIMARY KEY, code TEXT)",
                    },
                    {
                        "rowid": 2,
                        "type": "table",
                        "name": "children",
                        "tbl_name": "children",
                        "sql": (
                            "CREATE TABLE children ("
                            "id INTEGER PRIMARY KEY, "
                            "parent_id INTEGER REFERENCES parents(id), "
                            "alt_parent_id INTEGER, "
                            "FOREIGN KEY (alt_parent_id) REFERENCES parents(id) DEFERRABLE INITIALLY DEFERRED"
                            ")"
                        ),
                    },
                    {
                        "rowid": 10,
                        "type": "trigger",
                        "name": "trg_a_second",
                        "tbl_name": "children",
                        "sql": "CREATE TRIGGER trg_a_second BEFORE INSERT ON children BEGIN SELECT 2; END",
                    },
                    {
                        "rowid": 20,
                        "type": "trigger",
                        "name": "trg_z_first",
                        "tbl_name": "children",
                        "sql": "CREATE TRIGGER trg_z_first BEFORE INSERT ON children BEGIN SELECT 1; END",
                    },
                ],
                "sqlite_sequence": [],
            }
            repo_path.write_text(json.dumps(repo_capture), encoding="utf-8")
            repo_logical = sl.extract_logical_from_prod(repo_path, domain="core")
            repo_logical["source"] = "repo@synthetic"

            diff = sl.diff_logical_schemas(prod_logical, repo_logical)
            by_tbl = {td["table"]: td for td in diff["table_diffs"]}

            # 1. autoincrement + strict + collate detected on parents
            self.assertEqual(by_tbl["parents"]["autoincrement"], {"prod": True, "repo": False})
            self.assertEqual(by_tbl["parents"]["strict"], {"prod": True, "repo": False})
            col_diffs = {c["column"]: c["diffs"] for c in by_tbl["parents"]["column_diffs"]}
            self.assertEqual(col_diffs["code"]["collate"], {"prod": "NOCASE", "repo": None})

            # 2. deferrable + initially_deferred detected on children
            # fks_diff entries are [cols, ref_table, ref_cols, on_delete, on_update, deferrable, initially_deferred]
            self.assertIn("fks_diff", by_tbl["children"])
            prod_only_fks = {tuple(entry[0]): entry for entry in by_tbl["children"]["fks_diff"]["prod_only"]}
            repo_only_fks = {tuple(entry[0]): entry for entry in by_tbl["children"]["fks_diff"]["repo_only"]}
            self.assertTrue(prod_only_fks[("parent_id",)][5])    # deferrable=True
            self.assertTrue(prod_only_fks[("parent_id",)][6])    # initially_deferred=True
            self.assertFalse(repo_only_fks[("parent_id",)][5])   # deferrable=False
            self.assertFalse(repo_only_fks[("parent_id",)][6])   # initially_deferred=False
            self.assertTrue(prod_only_fks[("alt_parent_id",)][5])
            self.assertFalse(prod_only_fks[("alt_parent_id",)][6])
            self.assertTrue(repo_only_fks[("alt_parent_id",)][5])
            self.assertTrue(repo_only_fks[("alt_parent_id",)][6])

            # 3. F3 same-table same-event relative trigger creation_order swap detected
            self.assertEqual(len(diff["trigger_order_diffs"]), 1)
            tod = diff["trigger_order_diffs"][0]
            self.assertEqual(tod["table"], "children")
            self.assertEqual(tod["prod_order"], ["trg_z_first", "trg_a_second"])
            self.assertEqual(tod["repo_order"], ["trg_a_second", "trg_z_first"])

            # S6: CLI --fail-on-diff exits 1 when diff exists, and 0 when identical
            repo_logical_path = Path(td) / "repo_logical.json"
            repo_logical_path.write_text(json.dumps(repo_logical), encoding="utf-8")
            prod_logical_path = Path(td) / "prod_logical.json"
            prod_logical_path.write_text(json.dumps(prod_logical), encoding="utf-8")

            with contextlib.redirect_stdout(io.StringIO()):
                rc_diff = sl.main(
                    [
                        "--diff", "--prod-file", str(prod_path), "--domain", "core",
                        "--repo-logical", str(repo_logical_path), "--fail-on-diff",
                    ]
                )
            self.assertEqual(rc_diff, 1)

            with contextlib.redirect_stdout(io.StringIO()):
                rc_clean = sl.main(
                    [
                        "--diff", "--prod-file", str(prod_path), "--domain", "core",
                        "--repo-logical", str(prod_logical_path), "--fail-on-diff",
                    ]
                )
            self.assertEqual(rc_clean, 0)

    def test_12_10_legacy_prod_diff_reproduces_a1_findings(self) -> None:
        prod_learn = P2_SCRATCH / "prod_learning_sqlite_master.json"
        prod_mkt = P2_SCRATCH / "prod_market_sqlite_master.json"
        if not (prod_learn.is_file() and prod_mkt.is_file()):
            self.skipTest("FireCuda 12/10 legacy prod captures not mounted in this environment")

        rev = _target_rev()
        p_l = sl.extract_logical_from_prod(prod_learn, domain="learning")
        r_l = sl.extract_logical_from_repo("learning", rev=rev)
        diff_l = sl.diff_logical_schemas(p_l, r_l)

        by_tbl = {td["table"]: td for td in diff_l["table_diffs"]}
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

        col_diffs = {c["column"]: c["diffs"] for c in by_tbl["strategy_label_matrix_runs_v4"]["column_diffs"]}
        self.assertEqual(col_diffs["reference_contract_version"]["notnull"], {"prod": False, "repo": True})

        prod_only_map = {(o["type"], o["name"]): o["classification"] for o in diff_l["prod_only_objects"]}
        self.assertEqual(prod_only_map[("table", "d1_migrations")], "allowed_system")
        self.assertEqual(prod_only_map[("table", "_cf_KV")], "allowed_system")
        self.assertEqual(diff_l["counts"]["prod_only_needs_sa_decision"], 0)

        if _git_has_rev("899e4b5e"):
            r_l_old = sl.extract_logical_from_repo("learning", rev="899e4b5e")
            diff_l_old = sl.diff_logical_schemas(p_l, r_l_old)
            self.assertEqual(diff_l_old["counts"]["repo_tables"], 119)
            self.assertEqual(diff_l_old["counts"]["prod_tables_non_system"], 149)
            self.assertGreater(diff_l_old["counts"]["prod_only_needs_sa_decision"], 0)

        p_m = sl.extract_logical_from_prod(prod_mkt, domain="market")
        r_m = sl.extract_logical_from_repo("market", rev=rev)
        diff_m = sl.diff_logical_schemas(p_m, r_m)
        self.assertEqual(diff_m["counts"]["prod_only_needs_sa_decision"], 9)

    def test_s8_12_11_pr553_prod_7_domains_trigger_inclusive_diff(self) -> None:
        """S8: Exercise 12/11 7-domain trigger-inclusive legacy captures on FireCuda."""
        if not PR553_PROD_DIR.is_dir():
            self.skipTest("FireCuda 12/11 pr553-prod captures not mounted in this environment")
        rev = _target_rev()
        total_prod_triggers = 0
        learning_diff = None
        for dom in EXPECTED_TABLE_COUNTS:
            cap_file = PR553_PROD_DIR / f"stockvision-{dom}-db.master.json"
            if not cap_file.is_file():
                self.skipTest(f"Missing {cap_file}")
            p_log = sl.extract_logical_from_prod(cap_file, domain=dom)
            r_log = sl.extract_logical_from_repo(dom, rev=rev)
            total_prod_triggers += len(p_log["triggers"])
            d = sl.diff_logical_schemas(p_log, r_log)
            if dom == "learning":
                learning_diff = d
        self.assertGreater(total_prod_triggers, 100)
        assert learning_diff is not None
        # 12/11 prod has trigger-inclusive capture and detects learning_release_floor_marker_v1 WHEN clause diff
        trg_diffs = {t["trigger"]: t for t in learning_diff["trigger_diffs"]}
        self.assertIn("learning_release_floor_marker_v1", trg_diffs)
        self.assertIn("when", trg_diffs["learning_release_floor_marker_v1"])
        # Legacy 12/11 capture lacked rowid -> must not produce false-positive trigger_order_diffs
        self.assertEqual(learning_diff["trigger_order_diffs"], [])

    def test_synthetic_item_by_item_diff_and_classifications(self) -> None:
        with tempfile.TemporaryDirectory(prefix="s0_1_diff_") as td:
            prod_path = Path(td) / "prod_core.json"
            prod_capture = {
                "schema_version": "stockvision-cloudsql-s0-1-prod-capture-v2",
                "domain": "core",
                "captured_at": "2026-12-19T02:00:00+00:00",
                "sqlite_master": [
                    {"rowid": 1, "type": "table", "name": "d1_migrations", "tbl_name": "d1_migrations", "sql": "CREATE TABLE d1_migrations (id INTEGER PRIMARY KEY)"},
                    {"rowid": 2, "type": "table", "name": "_cf_KV", "tbl_name": "_cf_KV", "sql": "CREATE TABLE _cf_KV (key TEXT PRIMARY KEY, value BLOB) WITHOUT ROWID"},
                    {"rowid": 3, "type": "table", "name": "stock_analysis_reports", "tbl_name": "stock_analysis_reports", "sql": "CREATE TABLE stock_analysis_reports (id INTEGER PRIMARY KEY)"},
                    {"rowid": 4, "type": "table", "name": "rogue_prod_table", "tbl_name": "rogue_prod_table", "sql": "CREATE TABLE rogue_prod_table (id INTEGER PRIMARY KEY)"},
                    {
                        "rowid": 5,
                        "type": "table",
                        "name": "items",
                        "tbl_name": "items",
                        "sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, val REAL NOT NULL DEFAULT 0 CHECK (val >= 0), parent_id INTEGER REFERENCES parents(id))",
                    },
                    {"rowid": 6, "type": "table", "name": "parents", "tbl_name": "parents", "sql": "CREATE TABLE parents (id INTEGER PRIMARY KEY)"},
                    {"rowid": 7, "type": "index", "name": "idx_items_val", "tbl_name": "items", "sql": "CREATE INDEX idx_items_val ON items(val) WHERE val > 0"},
                    {
                        "rowid": 8,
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

            repo_path = Path(td) / "repo_core.json"
            repo_capture = {
                "schema_version": "stockvision-cloudsql-s0-1-prod-capture-v2",
                "domain": "core",
                "captured_at": "2026-12-19T02:00:00+00:00",
                "sqlite_master": [
                    {
                        "rowid": 1,
                        "type": "table",
                        "name": "items",
                        "tbl_name": "items",
                        "sql": "CREATE TABLE items (id INTEGER PRIMARY KEY, val TEXT DEFAULT 'x' CHECK (val != ''), parent_id INTEGER)",
                    },
                    {"rowid": 2, "type": "table", "name": "parents", "tbl_name": "parents", "sql": "CREATE TABLE parents (id INTEGER PRIMARY KEY)"},
                    {"rowid": 3, "type": "index", "name": "idx_items_val", "tbl_name": "items", "sql": "CREATE UNIQUE INDEX idx_items_val ON items(val) WHERE val > 1"},
                    {
                        "rowid": 4,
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

    def test_x1_5domain_diff_reports_complete_classified_and_sanitized(self) -> None:
        """Card #944 (X-1): All 5 domain diff reports exist, classify every object (0 unclassified), and pass E1 hygiene."""
        import re

        repo_root = sl.find_repo_root()
        diffs_dir = repo_root / "scripts" / "cloudsql" / "schema_diffs"
        x1_domains = ("ops", "core", "paper", "research", "execution")
        prod_snap_dir = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/cloudsql-s1/prod_schema_20261219")
        allowed_dispositions = ("**排除**", "**修 repo**", "**交 Claude 決定**", "**跟著 main 的 DDL 搬到 PG，不排除**")
        secret_pats = (
            r"postgres(?:ql)?://\S+:\S+@",
            r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b",
            r"\.workers\.dev\b",
            r"gs://[a-z0-9]",
            r"gserviceaccount\.com",
            r"C:\\Users\\",
        )

        for dom in x1_domains:
            md_path = diffs_dir / f"diff_{dom}_20261219.md"
            self.assertTrue(md_path.is_file(), f"Missing X-1 diff report: {md_path}")
            text = md_path.read_text(encoding="utf-8")
            self.assertIn(f"# SQLite Schema Diff: `{dom}`", text)
            self.assertIn("**Unclassified objects**: **0**", text)
            for pat in secret_pats:
                self.assertIsNone(re.search(pat, text, re.IGNORECASE), f"E1 hygiene hit `{pat}` in {md_path.name}")

            # Verify every table row in disposition sections has an explicit allowed disposition (0 unclassified)
            in_disp_section = False
            for line in text.splitlines():
                if line.startswith("## "):
                    in_disp_section = "Disposition" in line
                    continue
                if not in_disp_section or not line.startswith("|"):
                    continue
                if line.startswith("|---") or "處置" in line:
                    continue
                self.assertTrue(
                    any(tok in line for tok in allowed_dispositions),
                    f"Unclassified disposition row in {md_path.name}: {line}",
                )

            # When 2026-12-19 prod snapshot is mounted locally, cross-check EVERY live diff object is present in md
            snap_file = prod_snap_dir / f"{dom}_sqlite_master.json"
            if snap_file.is_file():
                p_log = sl.extract_logical_from_prod(snap_file, domain=dom)
                r_log = sl.extract_logical_from_repo(dom, rev="HEAD", repo_root=repo_root)
                diff = sl.diff_logical_schemas(p_log, r_log)
                for obj in diff["prod_only_objects"]:
                    self.assertIn(f"`{obj['name']}`", text, f"Missing prod-only `{obj['name']}` in {md_path.name}")
                for obj in diff["repo_only_objects"]:
                    self.assertIn(f"`{obj['name']}`", text, f"Missing repo-only `{obj['name']}` in {md_path.name}")
                for td in diff["table_diffs"]:
                    self.assertIn(f"`{td['table']}`", text, f"Missing table_diff `{td['table']}` in {md_path.name}")
                for idf in diff["index_diffs"]:
                    self.assertIn(f"`{idf['index']}`", text, f"Missing index_diff `{idf['index']}` in {md_path.name}")
                for trd in diff["trigger_diffs"]:
                    self.assertIn(f"`{trd['trigger']}`", text, f"Missing trigger_diff `{trd['trigger']}` in {md_path.name}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
