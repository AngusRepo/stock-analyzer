#!/usr/bin/env python3
"""Offline unit & contract tests for scripts/cloudsql/scan_sqlite_dialect.py (Card #683 / S0-4)."""
from __future__ import annotations

import contextlib
import io
import json
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = CLOUDSQL_DIR.parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import scan_sqlite_dialect as scanner  # noqa: E402


class TestScanSqliteDialectRealRepo(unittest.TestCase):
    """Run read-only audit once against the real repo worktree and verify all S0-4 contracts."""

    plan: dict
    counts: dict
    classifier: scanner.ImpactClassifier

    @classmethod
    def setUpClass(cls) -> None:
        cls.classifier = scanner.ImpactClassifier(REPO_ROOT)
        cls.plan, cls.counts = scanner.run_audit(REPO_ROOT)

    def test_schema_catalog_replay_matches_7_domains(self) -> None:
        sc = self.plan["schema_catalog_summary"]
        self.assertGreaterEqual(sc["unique_tables"], 350)
        self.assertEqual(sc["rowid_alias_tables"], 93)
        self.assertEqual(sc["without_rowid_tables"], 6)
        self.assertGreaterEqual(sc["legacy_rowid_tables"], 250)

        catalog = scanner.load_table_catalog(REPO_ROOT)
        self.assertTrue(catalog["stock_prices"]["has_rowid_alias"])
        self.assertEqual(catalog["stock_prices"]["rowid_alias"], "id")
        self.assertTrue(catalog["predictions"]["has_rowid_alias"])
        self.assertTrue(catalog["paper_orders"]["has_rowid_alias"])
        self.assertFalse(catalog["l4_portfolio_plans_v1"]["has_rowid_alias"])
        self.assertTrue(catalog["l4_portfolio_plans_v1"]["needs_legacy_rowid"])
        self.assertFalse(catalog["strategy_label_matrix_v4"]["has_rowid_alias"])
        self.assertTrue(catalog["s12_replay_cold_rewards_v1"]["without_rowid"])
        self.assertFalse(catalog["s12_replay_cold_rewards_v1"]["needs_legacy_rowid"])

    def test_rowid_hits_100_percent_classified_with_zero_unclassified(self) -> None:
        rs = self.plan["rowid_summary"]
        self.assertEqual(rs["unclassified_lines"], 0)
        self.assertEqual(rs["total_lines"], len(self.plan["rowid_hits"]))
        self.assertGreaterEqual(rs["total_lines"], 175)
        self.assertGreaterEqual(rs["total_files"], 36)

        for hit in self.plan["rowid_hits"]:
            self.assertIn(hit["category"], scanner.VALID_ROWID_CATEGORIES)
            self.assertTrue(hit["pg_rewrite_sql"], f"Empty pg_rewrite_sql on {hit['file']}:{hit['line']}")
            self.assertFalse(
                hit["file"].startswith("scripts/cloudsql/"),
                "scripts/cloudsql/ MUST be excluded for deterministic scanning",
            )
            self.assertFalse(scanner.is_test_path(hit["file"]), f"Test path leaked: {hit['file']}")
            self.assertIsInstance(hit["native_identity_hit"], bool)
            self.assertTrue(hit["cd_units"])

        by_loc = {(h["file"], h["line"]): h for h in self.plan["rowid_hits"]}

        # Spot-check every category & table-alias resolution
        rec = by_loc[("worker/src/lib/recommendationConfidence.ts", 285)]
        self.assertEqual(rec["category"], "order_by_rowid_desc_latest")
        self.assertEqual(rec["target_table"], "l4_portfolio_plans_v1")
        self.assertFalse(rec["has_rowid_alias"])
        self.assertEqual(rec["domain"], "paper")
        self.assertIn("legacy_rowid", rec["pg_rewrite_sql"])

        dqm = by_loc[("worker/src/lib/dataQualityMonitor.ts", 1373)]
        self.assertEqual(dqm["category"], "where_rowid_lookup")
        self.assertEqual(dqm["target_table"], "stock_prices")
        self.assertTrue(dqm["has_rowid_alias"])
        self.assertEqual(dqm["rowid_alias_column"], "id")
        self.assertTrue(dqm["native_identity_hit"])

        smb = by_loc[("worker/src/lib/stockIdentityMarketBridge.ts", 111)]
        self.assertEqual(smb["category"], "where_rowid_lookup")
        self.assertEqual(smb["target_table"], "stock_prices")
        self.assertTrue(smb["has_rowid_alias"])
        self.assertTrue(smb["native_identity_hit"])

        l4r = by_loc[("worker/src/lib/l4AccountReward.ts", 30)]
        self.assertEqual(l4r["category"], "tie_break")
        self.assertEqual(l4r["target_table"], "l4_portfolio_plans_v1")
        self.assertFalse(l4r["has_rowid_alias"])
        self.assertTrue(l4r["native_identity_hit"])

        sem = by_loc[("worker/src/lib/strategyEvidenceMetrics.ts", 817)]
        self.assertEqual(sem["category"], "keyset_cursor")
        self.assertEqual(sem["target_table"], "strategy_label_matrix_v4")
        self.assertFalse(sem["has_rowid_alias"])

        ipo = by_loc[("worker/src/lib/ipoShadowReadModel.ts", 46)]
        self.assertEqual(ipo["category"], "tie_break")
        self.assertEqual(ipo["target_table"], "ipo_shadow_daily_evaluations_v1")

        aja = by_loc[("worker/src/lib/auditJsonArchive.ts", 778)]
        self.assertEqual(aja["category"], "d1_only_tool")
        self.assertIn("RETIRE_IN_PG", aja["pg_rewrite_sql"])

        # Multiline Python SQL string in oof_storage_archive.py MUST NOT be misclassified as docstring
        oof = by_loc[("ml-controller/services/oof_storage_archive.py", 89)]
        self.assertEqual(oof["category"], "keyset_cursor")
        self.assertTrue(oof["requires_pg_rewrite"])

        # CTE `candidates` in retentionExactRows.ts MUST NOT collide with research.candidates table
        rer = by_loc[("worker/src/lib/retentionExactRows.ts", 126)]
        self.assertNotEqual(rer["target_table"], "candidates")

        # Verified local SQLite modules
        ra_hit = by_loc[("ml-controller/services/retention_archive.py", 88)]
        self.assertEqual(ra_hit["category"], "local_sqlite")
        self.assertFalse(ra_hit["requires_pg_rewrite"])
        rhk = by_loc[("ml-controller/services/retention_history_keys.py", 31)]
        self.assertEqual(rhk["category"], "local_sqlite")

        # CamelCase TS variable `rowId` in screenerEvidenceResolver.ts
        ser_hits = [h for h in self.plan["rowid_hits"] if h["file"] == "worker/src/lib/screenerEvidenceResolver.ts"]
        self.assertEqual(len(ser_hits), 13)
        self.assertTrue(all(h["category"] == "comment_or_var_name" for h in ser_hits))

    def test_all_5_last_row_id_sites_classified_accurately(self) -> None:
        hits = self.plan["last_row_id_hits"]
        self.assertEqual(len(hits), 5)
        by_file = {h["file"]: h for h in hits}

        self.assertEqual(by_file["worker/src/routes/other.ts"]["category"], "meta_last_row_id")
        self.assertEqual(by_file["worker/src/routes/other.ts"]["target_table"], "chat_sessions")
        self.assertIn("RETURNING id", by_file["worker/src/routes/other.ts"]["pg_rewrite_plan"])

        pst = by_file["worker/src/lib/paperSellTransaction.ts"]
        self.assertEqual(pst["category"], "sql_last_insert_rowid")
        self.assertEqual(pst["target_table"], "paper_orders")
        self.assertTrue(pst["native_identity_hit"])
        self.assertIn("RETURNING id", pst["pg_rewrite_plan"])

        nps = by_file["ml-controller/services/native_paper_sandbox.py"]
        self.assertEqual(nps["category"], "local_sqlite")
        self.assertTrue(nps["native_identity_hit"])

        self.assertEqual(by_file["ml-controller/services/d1_client.py"]["category"], "comment_or_var_name")
        self.assertEqual(by_file["ml-controller/services/retention_archive.py"]["category"], "local_sqlite")

    def test_select_star_on_legacy_rowid_and_a3_phase1_comparison(self) -> None:
        ss = self.plan["select_star_legacy_rowid"]
        self.assertGreater(ss["explicit_select_star_count"], 100)
        self.assertGreater(ss["dynamic_select_star_count"], 10)
        self.assertEqual(ss["recommendation"]["decision"], "STRIP_UNALIASED_LEGACY_ROWID_IN_STAGE1_ADAPTER")

        a3 = self.plan["a3_dialect_refresh"]
        self.assertGreaterEqual(a3["dedup_counts"]["indexed_by"], 33)
        self.assertGreater(a3["dedup_counts"]["insert_or_replace"], 15)
        self.assertGreater(a3["dedup_counts"]["insert_or_ignore"], 30)
        self.assertGreater(a3["dedup_counts"]["json_funcs"], 500)
        self.assertGreater(a3["dedup_counts"]["date_funcs"], 500)
        self.assertGreaterEqual(a3["dedup_counts"]["sum_bool_heuristic"], 2)

        # Comment mentions of "indexed by" MUST NOT leak into indexed_by_locations
        ib_files = {h["file"] for h in a3["indexed_by_locations"]}
        self.assertNotIn("ml-service/app/canonical_adjusted_prep.py", ib_files)
        self.assertNotIn("tools/finlab_v4_remote_backfill.py", ib_files)
        # Template fragments MUST be caught
        self.assertIn("worker/src/lib/retentionExactRows.ts", ib_files)
        self.assertIn("worker/src/lib/localMaintenance.ts", ib_files)

        self.assertEqual(len(a3["phase1_comparison"]), 9)
        for row in a3["phase1_comparison"]:
            self.assertTrue(row["delta_explanation"])

    def test_stage1_pr_batching_and_zero_impact_of_s0_4_files(self) -> None:
        batches = self.plan["stage1_pr_batching"]
        self.assertEqual(batches["total_new_grants_required"], 1)
        known6 = {k["file"]: k for k in batches["known_6_native_identity_verification"]}
        self.assertEqual(set(known6), set(scanner.KNOWN_STAGE1_NATIVE_IDENTITY_FILES))
        for f, info in known6.items():
            self.assertTrue(info["in_native_identity_inputs"], f"Expected {f} in native_identity_inputs")

        by_id = {b["batch_id"]: b for b in batches["batches"]}
        self.assertFalse(by_id["S1-B0-monitoring"]["new_grant"])
        self.assertEqual(by_id["S1-B0-monitoring"]["cd_units"], ["monitoring"])
        self.assertFalse(by_id["S1-B1-controller-and-tools-non-identity"]["new_grant"])
        self.assertFalse(by_id["S1-B2-worker-non-identity"]["new_grant"])
        self.assertTrue(by_id["S1-B3-consolidated-native-identity"]["new_grant"])

        # S0-4 deliverables themselves MUST hit 0 CD units & 0 native identity
        for own_file in (
            "scripts/cloudsql/scan_sqlite_dialect.py",
            "scripts/cloudsql/tests/test_scan_sqlite_dialect.py",
        ):
            self.assertFalse(self.classifier.is_native_identity(own_file))
            self.assertEqual(self.classifier.cd_units_for(own_file), ["none"])


class TestBaselineRatchetAndFixtures(unittest.TestCase):
    """Isolated fixture tests proving `--baseline` ratchet catches new SQLite dialect usage."""

    def setUp(self) -> None:
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="test_s0_4_ratchet_"))
        self.addCleanup(shutil.rmtree, self.tmp_dir, ignore_errors=True)

        # Build minimal synthetic repo with schema + 2 prod files + 1 test file
        (self.tmp_dir / "worker" / "domain-schemas").mkdir(parents=True)
        (self.tmp_dir / "worker" / "src" / "lib").mkdir(parents=True)
        (self.tmp_dir / "ml-controller" / "services").mkdir(parents=True)

        (self.tmp_dir / "worker" / "domain-schemas" / "paper.sql").write_text(
            """
            CREATE TABLE sample_alias (id INTEGER PRIMARY KEY AUTOINCREMENT, val TEXT);
            CREATE TABLE sample_legacy (k TEXT PRIMARY KEY, val TEXT);
            CREATE TABLE sample_wo (k TEXT PRIMARY KEY, val TEXT) WITHOUT ROWID;
            """,
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "sample.ts").write_text(
            """
            // Comment mentioning rowid and INDEXED BY should not count as SQL
            export async function load(db: any) {
              const a = await db.prepare('SELECT COUNT(*) FROM sample_legacy').first()
              const b = await db.prepare('SELECT * FROM sample_legacy WHERE k=?').bind('x').all()
              const c = await db.prepare('SELECT id FROM sample_alias ORDER BY rowid DESC LIMIT 1').first()
              return { a, b, c }
            }
            """,
            encoding="utf-8",
        )
        # Test file with rowid MUST be ignored by scanner
        (self.tmp_dir / "worker" / "src" / "lib" / "sample.test.ts").write_text(
            "const q = 'SELECT * FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )

    def test_baseline_ratchet_passes_on_equal_or_lower_and_fails_on_new_rowid_or_indexed_by(self) -> None:
        out_dir = self.tmp_dir / "out"
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc_init = scanner.main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, buf_err.getvalue())

        baseline_path = out_dir / "dialect_counts.json"
        plan_path = out_dir / "rowid_rewrite_plan.json"
        self.assertTrue(baseline_path.is_file())
        self.assertTrue((out_dir / "rowid_rewrite_plan.md").is_file())

        plan = json.loads(plan_path.read_text(encoding="utf-8"))
        # Test file excluded; only 1 SQL rowid + 1 comment rowid in sample.ts
        self.assertEqual(plan["rowid_summary"]["total_lines"], 2)
        self.assertEqual(plan["rowid_summary"]["sql_rewrite_lines"], 1)
        # COUNT(*) must NOT be counted as SELECT *
        self.assertEqual(plan["select_star_legacy_rowid"]["explicit_select_star_count"], 1)

        # 1. Equal to baseline -> PASS (exit 0)
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc_eq = scanner.main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
            )
        self.assertEqual(rc_eq, 0)
        self.assertIn("RATCHET_OK", buf_out.getvalue())

        # 2. Mutation: add a new `ORDER BY rowid` query -> MUST FAIL (exit 1)
        sample_ts = self.tmp_dir / "worker" / "src" / "lib" / "sample.ts"
        orig_text = sample_ts.read_text(encoding="utf-8")
        sample_ts.write_text(
            orig_text + "\nexport const extra = 'SELECT val FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc_mut_rowid = scanner.main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
            )
        self.assertEqual(rc_mut_rowid, 1)
        self.assertIn("RATCHET_FAIL", buf_err.getvalue())
        self.assertIn("rowid_sql", buf_err.getvalue())

        # 3. Mutation: add `INDEXED BY` -> MUST FAIL (exit 1)
        sample_ts.write_text(
            orig_text + "\nexport const extra2 = 'SELECT val FROM sample_legacy INDEXED BY idx_k WHERE k=?'\n",
            encoding="utf-8",
        )
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc_mut_ib = scanner.main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
            )
        self.assertEqual(rc_mut_ib, 1)
        self.assertIn("indexed_by", buf_err.getvalue())

        # 4. Reduction (removing existing rowid SQL) -> MUST PASS (exit 0)
        sample_ts.write_text(
            orig_text.replace("ORDER BY rowid DESC LIMIT 1", "ORDER BY id DESC LIMIT 1"),
            encoding="utf-8",
        )
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc_reduced = scanner.main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
            )
        self.assertEqual(rc_reduced, 0)
        self.assertIn("RATCHET_OK", buf_out.getvalue())

        # 5. Missing baseline -> fail closed (exit 2)
        with contextlib.redirect_stderr(io.StringIO()):
            rc_missing = scanner.main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(self.tmp_dir / "missing.json"), "--no-write"]
            )
        self.assertEqual(rc_missing, 2)

    def test_e1_public_repo_hygiene_no_secrets_or_dsns(self) -> None:
        forbidden = (
            re.compile(r"postgres(?:ql)?://\S+:\S+@", re.IGNORECASE),
            re.compile(r"\b\d{12}\b"),
            re.compile(r"\.workers\.dev\b", re.IGNORECASE),
            re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.IGNORECASE),
        )
        for path in (
            CLOUDSQL_DIR / "scan_sqlite_dialect.py",
            CLOUDSQL_DIR / "tests" / "test_scan_sqlite_dialect.py",
        ):
            text = path.read_text(encoding="utf-8")
            for rx in forbidden:
                self.assertIsNone(rx.search(text), f"Hygiene violation {rx.pattern} in {path.name}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
