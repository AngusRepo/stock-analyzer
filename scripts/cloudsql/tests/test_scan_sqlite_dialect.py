#!/usr/bin/env python3
"""Offline unit & contract tests for scripts/cloudsql/scan_sqlite_dialect.py (Card #683 / S0-4 r2)."""
from __future__ import annotations

import contextlib
import io
import json
import re
import shutil
import subprocess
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
    """Run read-only audit once against the real repo worktree and verify all S0-4 r2 contracts."""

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
        self.assertGreaterEqual(sc["rowid_alias_tables"], 90)
        self.assertGreaterEqual(sc["without_rowid_tables"], 6)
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

    def test_rowid_100_percent_classified_and_zero_unresolved_dynamic_f4(self) -> None:
        rs = self.plan["rowid_summary"]
        self.assertEqual(rs["unclassified_lines"], 0)
        self.assertEqual(rs["unresolved_dynamic_lines"], 0)
        self.assertEqual(rs["total_lines"], len(self.plan["rowid_hits"]))
        self.assertGreaterEqual(rs["total_lines"], 175)
        self.assertGreaterEqual(rs["total_files"], 36)

        for hit in self.plan["rowid_hits"]:
            self.assertIn(hit["category"], scanner.VALID_ROWID_CATEGORIES)
            self.assertNotEqual(hit["category"], "unclassified")
            self.assertTrue(hit["pg_rewrite_sql"], f"Empty pg_rewrite_sql on {hit['file']}:{hit['line']}")
            self.assertFalse(hit["file"].startswith("scripts/cloudsql/"))
            self.assertFalse(scanner.is_test_path(hit["file"]), f"Test path leaked: {hit['file']}")
            self.assertIsInstance(hit["native_identity_hit"], bool)
            self.assertTrue(hit["cd_units"])
            if hit["requires_pg_rewrite"]:
                self.assertNotEqual(hit["key_mode"], "UNRESOLVED", f"Unresolved dynamic hit: {hit['file']}:{hit['line']}")
                self.assertTrue(hit["target_tables"], f"Empty target_tables on {hit['file']}:{hit['line']}")
                for entry in hit["target_tables"]:
                    self.assertIn("table", entry)
                    self.assertIn("rowid_alias", entry)
                    self.assertIn("has_rowid_alias", entry)
                    self.assertIn("without_rowid", entry)

        by_loc = {(h["file"], h["line"]): h for h in self.plan["rowid_hits"]}

        # F4 dynamic resolutions
        oof = by_loc[("ml-controller/services/oof_storage_archive.py", 89)]
        self.assertEqual(oof["category"], "keyset_cursor")
        self.assertEqual(oof["key_mode"], "UNIFORM_LEGACY_ROWID")
        self.assertEqual(
            {e["table"] for e in oof["target_tables"]},
            {"active8_oof_predictions", "allocator_ev_oof_snapshots", "l4_oof_predictions"},
        )
        self.assertFalse(oof["has_rowid_alias"])

        wf = by_loc[("ml-controller/routers/walk_forward.py", 4672)]
        self.assertEqual(wf["key_mode"], "UNIFORM_LEGACY_ROWID")
        self.assertEqual(len(wf["target_tables"]), 3)

        rms = by_loc[("worker/src/lib/retentionMarketScan.ts", 64)]
        self.assertEqual(rms["key_mode"], "UNIFORM_ALIAS")
        self.assertTrue(rms["has_rowid_alias"])
        self.assertEqual(rms["rowid_alias_column"], "id")
        self.assertEqual(
            {e["table"] for e in rms["target_tables"]},
            {"stock_prices", "technical_indicators", "chip_data", "margin_data"},
        )

        # dataReadiness.ts unlessInserted serves BOTH alias (stock_prices/chip_data/technical_indicators)
        # AND non-alias canonical tables (canonical_market_daily/canonical_chip_daily/canonical_revenue_monthly)
        dr = by_loc[("worker/src/monitoring/dataReadiness.ts", 25)]
        self.assertEqual(dr["key_mode"], "MIXED_KEY")
        dr_tables = {e["table"] for e in dr["target_tables"]}
        self.assertTrue({"stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"}.issubset(dr_tables))
        self.assertIn("MIXED_KEY", dr["pg_rewrite_sql"])

        # retentionExactRows.ts serves both alias and non-alias tables -> MIXED_KEY
        rer = by_loc[("worker/src/lib/retentionExactRows.ts", 126)]
        self.assertEqual(rer["key_mode"], "MIXED_KEY")
        self.assertGreaterEqual(len(rer["target_tables"]), 20)
        self.assertTrue(any(e["has_rowid_alias"] for e in rer["target_tables"]))
        self.assertTrue(any(not e["has_rowid_alias"] for e in rer["target_tables"]))
        self.assertIn("keyColumn", rer["pg_rewrite_sql"])
        self.assertNotEqual(rer["target_table"], "candidates")

        # legacyHotDataRetirement.ts:290 resolves directly to single table allocator_ev_feature_snapshot_staging
        lhdr = by_loc[("worker/src/lib/legacyHotDataRetirement.ts", 290)]
        self.assertEqual(lhdr["category"], "where_rowid_lookup")
        self.assertEqual(lhdr["target_table"], "allocator_ev_feature_snapshot_staging")
        self.assertEqual(lhdr["key_mode"], "SINGLE_LEGACY_ROWID")

        # B2 SA blocker annotated on finlab_backfill_runs MAX(rowid)
        ds_hit = by_loc[("worker/src/monitoring/dataSources.ts", 164)]
        self.assertEqual(ds_hit["target_table"], "finlab_backfill_runs")
        self.assertIn("B2", ds_hit["pg_rewrite_sql"])

        # Concrete single-table spot checks
        rec = by_loc[("worker/src/lib/recommendationConfidence.ts", 285)]
        self.assertEqual(rec["category"], "order_by_rowid_desc_latest")
        self.assertEqual(rec["target_table"], "l4_portfolio_plans_v1")
        self.assertFalse(rec["has_rowid_alias"])

        dqm = by_loc[("worker/src/lib/dataQualityMonitor.ts", 1373)]
        self.assertEqual(dqm["category"], "where_rowid_lookup")
        self.assertEqual(dqm["target_table"], "stock_prices")
        self.assertTrue(dqm["has_rowid_alias"])
        self.assertTrue(dqm["native_identity_hit"])

        # Local SQLite files
        ra_hit = by_loc[("ml-controller/services/retention_archive.py", 88)]
        self.assertEqual(ra_hit["category"], "local_sqlite")
        self.assertFalse(ra_hit["requires_pg_rewrite"])
        rhk = by_loc[("ml-controller/services/retention_history_keys.py", 31)]
        self.assertEqual(rhk["category"], "local_sqlite")

    def test_last_row_id_and_stage1_sa_blockers_b2_b4(self) -> None:
        hits = self.plan["last_row_id_hits"]
        self.assertEqual(len(hits), 5)
        by_file = {h["file"]: h for h in hits}

        self.assertEqual(by_file["worker/src/routes/other.ts"]["category"], "meta_last_row_id")
        self.assertEqual(by_file["worker/src/routes/other.ts"]["target_table"], "chat_sessions")

        pst = by_file["worker/src/lib/paperSellTransaction.ts"]
        self.assertEqual(pst["category"], "sql_last_insert_rowid")
        self.assertEqual(pst["target_table"], "paper_orders")
        self.assertTrue(pst["native_identity_hit"])
        self.assertIn("B4", pst["pg_rewrite_plan"])
        self.assertIn("batch", pst["pg_rewrite_plan"].lower())

        blockers = {b["id"]: b for b in self.plan["stage1_sa_blockers"]}
        self.assertIn("B2", blockers)
        self.assertIn("B4", blockers)

    def test_a3_completeness_f2_and_f5_categories(self) -> None:
        a3 = self.plan["a3_dialect_refresh"]
        dc = a3["dedup_counts"]

        # F2: fragmented SQL & expanded patterns
        self.assertGreaterEqual(dc["indexed_by"], 36)
        self.assertGreaterEqual(dc["insert_or_replace"], 25)
        self.assertGreaterEqual(dc["insert_or_ignore"], 60)
        self.assertGreaterEqual(dc["group_concat"], 6)
        self.assertGreaterEqual(dc["ifnull"], 1)
        self.assertGreaterEqual(dc["typeof"], 1)
        self.assertGreaterEqual(dc["sum_bool_heuristic"], 3)
        self.assertGreaterEqual(dc["sqlite_master_pragma"], 75)
        self.assertGreaterEqual(dc["glob"], 7)
        self.assertGreaterEqual(dc["json_funcs"], 1000)
        self.assertGreaterEqual(dc["date_funcs"], 750)

        # Verify specific previously missed F2 sites are now caught
        pragma_files = {h["file"] for h in a3["locations"]["sqlite_master_pragma"]}
        self.assertIn("ml-controller/services/model_pool_registry_view.py", pragma_files)
        self.assertIn("ml-controller/services/paired_nav_review_store.py", pragma_files)

        glob_files = {h["file"] for h in a3["locations"]["glob"]}
        self.assertIn("tools/compare_l1_l15_semantic_versions.ts", glob_files)
        self.assertIn("tools/replay_l1_l15_v5_evidence.ts", glob_files)

        ifnull_files = {h["file"] for h in a3["locations"]["ifnull"]}
        self.assertIn("worker/src/monitoring/schedulerTickets.ts", ifnull_files)

        gc_files = {h["file"] for h in a3["locations"]["group_concat"]}
        self.assertIn("tools/finlab_rights_adjustment.py", gc_files)

        # F2 + F5: extended json_* and -> / ->> operators (also kills CR M5 mutation!)
        jb = a3["json_funcs_breakdown"]
        self.assertGreaterEqual(jb["json_arrow_ops_count"], 4)
        arrow_files = {h["file"] for h in jb["json_arrow_ops_locations"]}
        self.assertTrue(
            {"worker/src/lib/alphaModelRoster.ts", "worker/src/monitoring/modelRoster.ts", "worker/src/monitoring/opb.ts"}.issubset(
                arrow_files
            )
        )
        ext = jb["extended_json_fn_counts"]
        self.assertGreaterEqual(ext.get("json_set", 0), 20)
        self.assertGreaterEqual(ext.get("json_remove", 0), 4)
        self.assertGreaterEqual(ext.get("json_array", 0), 4)
        self.assertGreaterEqual(ext.get("json_insert", 0), 1)
        self.assertGreaterEqual(ext.get("json", 0), 40)

        # F5: scalar MAX/MIN, instr, changes, CAST AS REAL, LIKE with needs_ilike
        self.assertGreaterEqual(dc["scalar_max_min"], 35)
        scalar_files = {h["file"] for h in a3["locations"]["scalar_max_min"]}
        self.assertIn("worker/src/lib/intradayPortfolioRisk.ts", scalar_files)
        self.assertIn("ml-controller/services/broker_execution_repository.py", scalar_files)
        self.assertIn("worker/src/lib/allocatorEvDailyLifecycle.ts", scalar_files)
        # Non-SQL label string in feature_selection.py must NOT be miscounted
        self.assertNotIn("ml-service/app/feature_selection.py", scalar_files)

        self.assertGreaterEqual(dc["instr_func"], 10)
        instr_files = {h["file"] for h in a3["locations"]["instr_func"]}
        self.assertIn("worker/src/lib/pendingBuyOrchestrator.ts", instr_files)
        self.assertIn("worker/src/lib/premarketReadinessTickets.ts", instr_files)

        self.assertGreaterEqual(dc["changes_func"], 2)
        changes_by_file = {h["file"]: h for h in a3["locations"]["changes_func"]}
        self.assertEqual(changes_by_file["worker/src/lib/retentionSourceRelease.ts"]["target_db"], "d1_and_pg")
        self.assertEqual(changes_by_file["ml-controller/services/native_paper_sandbox.py"]["target_db"], "local_sqlite")

        self.assertGreaterEqual(dc["cast_as_real"], 18)
        cast_files = {h["file"] for h in a3["locations"]["cast_as_real"]}
        self.assertIn("worker/src/lib/riskChecks/p7Streak.ts", cast_files)
        self.assertIn("worker/src/lib/adaptiveEngine.ts", cast_files)
        self.assertIn("worker/src/lib/postExit.ts", cast_files)

        self.assertGreaterEqual(dc["like_op"], 100)
        like_locs = a3["locations"]["like_op"]
        self.assertEqual(len(like_locs), dc["like_op"])
        for loc in like_locs:
            self.assertIsInstance(loc["needs_ilike"], bool)
            self.assertTrue(loc["ilike_reason"])
        # Pure punctuation pattern '%.%' does not need ILIKE; dynamic '?' DOES need ILIKE
        self.assertTrue(
            any(h["file"] == "worker/src/routes/other.ts" and h["needs_ilike"] is False for h in like_locs)
        )
        self.assertTrue(
            any(h["file"] == "worker/src/routes/stocks.ts" and h["needs_ilike"] is True for h in like_locs)
        )

        # Select * B5 exact rule
        ss = self.plan["select_star_legacy_rowid"]
        self.assertEqual(ss["recommendation"]["decision"], "STRIP_UNPROJECTED_LEGACY_ROWID_IN_STAGE1_ADAPTER")
        self.assertIn("original unaliased column name", ss["recommendation"]["exact_rule"])

    def test_stage1_pr_batching_includes_a3_native_identity_f3(self) -> None:
        batches = self.plan["stage1_pr_batching"]
        self.assertEqual(batches["total_new_grants_required"], 1)
        by_id = {b["batch_id"]: b for b in batches["batches"]}

        s1_b3_files = {f["file"] for f in by_id["S1-B3-consolidated-native-identity"]["files"]}
        self.assertGreater(len(s1_b3_files), 15)
        # Must include rowid/last_row_id + mandatory A3 native identity files (F3)
        expected_in_s1_b3 = {
            "worker/src/lib/dataDomainRegistry.ts",
            "worker/src/lib/dataQualityMonitor.ts",
            "worker/src/lib/l4AccountReward.ts",
            "worker/src/lib/paperSellTransaction.ts",
            "worker/src/lib/stockIdentityMarketBridge.ts",
            "worker/src/lib/riskChecks/p7Streak.ts",
            "worker/src/lib/l4EntryContinuation.ts",
            "worker/src/lib/datasetSnapshots.ts",
            "worker/src/lib/intradayPortfolioRisk.ts",
            "worker/src/lib/alphaModelRoster.ts",
            "worker/src/lib/pendingBuyOrchestrator.ts",
            "worker/src/lib/postExit.ts",
            "ml-controller/services/paired_native_prestart.py",
            "ml-controller/services/paired_nav_cold.py",
            "ml-controller/services/paired_nav_lifecycle.py",
            "ml-controller/services/paired_nav_schema.py",
            "ml-controller/services/paired_nav_unobserved.py",
        }
        self.assertTrue(expected_in_s1_b3.issubset(s1_b3_files), f"Missing from S1-B3: {expected_in_s1_b3 - s1_b3_files}")

        # Local-SQLite-only native identity files explicitly separated with target_db=local_sqlite
        local_ni = {f["file"]: f for f in batches["local_sqlite_native_identity_excluded"]["files"]}
        self.assertTrue(
            {
                "ml-controller/services/native_paper_bootstrap.py",
                "ml-controller/services/native_paper_sandbox.py",
                "ml-controller/services/native_paper_state.py",
            }.issubset(local_ni)
        )
        for info in local_ni.values():
            self.assertEqual(info["target_db"], "local_sqlite")

        # SELECT * conditional native identity list documented
        ss_cond = batches["select_star_native_identity_conditional"]
        self.assertGreaterEqual(ss_cond["total_select_star_native_identity_files"], 14)
        self.assertIn("S1-B3", ss_cond["rule"])

        # S0-4 deliverables themselves MUST hit 0 CD units & 0 native identity
        for own_file in (
            "scripts/cloudsql/scan_sqlite_dialect.py",
            "scripts/cloudsql/tests/test_scan_sqlite_dialect.py",
        ):
            self.assertFalse(self.classifier.is_native_identity(own_file))
            self.assertEqual(self.classifier.cd_units_for(own_file), ["none"])


class TestBaselineRatchetFailClosedAndMutations(unittest.TestCase):
    """Isolated fixture tests proving F1 fail-closed baseline validation and F2/F5/B1/B7/B8 guarantees."""

    def setUp(self) -> None:
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="test_s0_4_r2_"))
        self.addCleanup(shutil.rmtree, self.tmp_dir, ignore_errors=True)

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
            // Comment mentioning rowid, INDEXED BY, json_set, GLOB, LIKE should not count
            export async function load(db: any) {
              const a = await db.prepare('SELECT COUNT(*) FROM sample_legacy').first()
              const b = await db.prepare('SELECT * FROM sample_legacy WHERE k=?').bind('x').all()
              const c = await db.prepare('SELECT id FROM sample_alias ORDER BY rowid DESC LIMIT 1').first()
              return { a, b, c }
            }
            """,
            encoding="utf-8",
        )
        (self.tmp_dir / "worker" / "src" / "lib" / "sample.test.ts").write_text(
            "const q = 'SELECT * FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )

    def _run_main(self, argv: list[str]) -> tuple[int, str, str]:
        buf_out, buf_err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf_out), contextlib.redirect_stderr(buf_err):
            rc = scanner.main(argv)
        return rc, buf_out.getvalue(), buf_err.getvalue()

    def test_f1_baseline_validation_is_fail_closed(self) -> None:
        out_dir = self.tmp_dir / "out"
        rc, _, err = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc, 0, err)
        valid_baseline = json.loads((out_dir / "dialect_counts.json").read_text(encoding="utf-8"))

        # Dynamic total_new_grants_required == 0 when fixture has 0 native identity files (F3)
        plan = json.loads((out_dir / "rowid_rewrite_plan.json").read_text(encoding="utf-8"))
        self.assertEqual(plan["stage1_pr_batching"]["total_new_grants_required"], 0)

        bad_cases: list[tuple[str, str]] = [
            ("empty_object", "{}"),
            ("invalid_json", "{not-valid-json"),
            ("empty_metrics", json.dumps({**valid_baseline, "ratchet_metrics": {}})),
            (
                "missing_single_key",
                json.dumps(
                    {
                        **valid_baseline,
                        "ratchet_metrics": {k: v for k, v in valid_baseline["ratchet_metrics"].items() if k != "glob"},
                    }
                ),
            ),
            (
                "non_int_string_value",
                json.dumps(
                    {
                        **valid_baseline,
                        "ratchet_metrics": {**valid_baseline["ratchet_metrics"], "rowid_sql": "1"},
                    }
                ),
            ),
            (
                "bool_value_rejected",
                json.dumps(
                    {
                        **valid_baseline,
                        "ratchet_metrics": {**valid_baseline["ratchet_metrics"], "rowid_sql": True},
                    }
                ),
            ),
            (
                "wrong_schema_version",
                json.dumps({**valid_baseline, "schema_version": "cloudsql-s0-4-dialect-counts-v1"}),
            ),
            (
                "mismatched_scan_roots",
                json.dumps({**valid_baseline, "scan_roots": ["worker/src/monitoring"]}),
            ),
        ]

        for label, payload in bad_cases:
            bpath = self.tmp_dir / f"bad_{label}.json"
            bpath.write_text(payload, encoding="utf-8")
            rc_bad, _, err_bad = self._run_main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(bpath), "--no-write"]
            )
            self.assertEqual(rc_bad, 2, f"Expected exit 2 for {label}, got {rc_bad} (stderr={err_bad!r})")
            self.assertIn("RATCHET_ERROR", err_bad, f"Missing RATCHET_ERROR on {label}")

        # Valid baseline with mismatched CLI --scan-roots MUST also exit 2
        rc_roots, _, err_roots = self._run_main(
            [
                "--repo-root",
                str(self.tmp_dir),
                "--baseline",
                str(out_dir / "dialect_counts.json"),
                "--scan-roots",
                "worker/src/monitoring",
                "--no-write",
            ]
        )
        self.assertEqual(rc_roots, 2, err_roots)
        self.assertIn("scan_roots mismatch", err_roots)

    def test_f2_f5_ratchet_catches_fragments_and_new_categories(self) -> None:
        out_dir = self.tmp_dir / "out"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

        # Equal -> PASS
        rc_eq, out_eq, _ = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_eq, 0)
        self.assertIn("RATCHET_OK", out_eq)

        sample_ts = self.tmp_dir / "worker" / "src" / "lib" / "sample.ts"
        orig_text = sample_ts.read_text(encoding="utf-8")

        # Every single F2 & F5 fragment mutation MUST trigger RATCHET_FAIL (rc=1)
        mutations: list[tuple[str, str]] = [
            ("rowid_sql", "\nexport const m = 'SELECT val FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n"),
            ("indexed_by", "\nexport const m = 'INDEXED BY idx_sample'\n"),
            ("json_funcs", "\nexport const m = \"SET payload = json_set(payload, '$.k', ?)\"\n"),
            ("json_funcs", "\nexport const m = \"SELECT payload -> '$.model_order' FROM sample_legacy\"\n"),
            ("glob", "\nexport const m = \"AND code GLOB 'TW*'\"\n"),
            ("ifnull", "\nexport const m = \"AND IFNULL(val, '') = ''\"\n"),
            ("group_concat", "\nexport const m = \"GROUP_CONCAT(DISTINCT val)\"\n"),
            ("date_funcs", "\nexport const m = \"WHEN time('now', '+8 hours') < '15:00:00'\"\n"),
            ("scalar_max_min", "\nexport const m = \"SET attempts = MAX(attempts, ?)\"\n"),
            ("instr_func", "\nexport const m = \"AND instr(val, 'foo') > 0\"\n"),
            ("changes_func", "\nexport const m = \"CASE WHEN changes() = 1 THEN 1 ELSE 0 END\"\n"),
            ("cast_as_real", "\nexport const m = \"CAST(json_extract(val, '$.x') AS REAL)\"\n"),
            ("like_op", "\nexport const m = \"AND val LIKE '%Alpha%'\"\n"),
        ]
        for expected_metric, snippet in mutations:
            sample_ts.write_text(orig_text + snippet, encoding="utf-8")
            rc_m, _, err_m = self._run_main(
                ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
            )
            self.assertEqual(rc_m, 1, f"Expected rc=1 for mutation {expected_metric}, snippet={snippet!r}")
            self.assertIn("RATCHET_FAIL", err_m)
            self.assertIn(expected_metric, err_m, f"Expected metric {expected_metric} in stderr: {err_m}")

        # Restore & verify reduction still passes
        sample_ts.write_text(orig_text.replace("ORDER BY rowid DESC LIMIT 1", "ORDER BY id DESC LIMIT 1"), encoding="utf-8")
        rc_red, out_red, _ = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_red, 0)
        self.assertIn("RATCHET_OK", out_red)

    def test_b7_untracked_prod_file_caught_in_git_repo_and_b8_fail_closed_classifier(self) -> None:
        # Turn tmp_dir into a git repo with initial commit
        subprocess.run(["git", "-C", str(self.tmp_dir), "init", "-q"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "config", "user.name", "Test"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "add", "worker"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "commit", "-q", "-m", "init"], check=True)

        out_dir = self.tmp_dir / "out_git"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

        # Add an UNTRACKED new prod file with rowid SQL -> MUST trigger RATCHET_FAIL (B7)
        new_file = self.tmp_dir / "worker" / "src" / "lib" / "brandNew.ts"
        new_file.write_text(
            "export const q = 'SELECT val FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )
        rc_untracked, _, err_untracked = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_untracked, 1, f"Untracked prod file was missed! stderr={err_untracked}")
        self.assertIn("rowid_sql", err_untracked)

        # B8: ImpactClassifier with allow_fallback=False fails closed when release tooling is absent
        with self.assertRaises(RuntimeError):
            scanner.ImpactClassifier(self.tmp_dir, allow_fallback=False)

    def test_b1_no_blind_file_whitelist_and_unclassified_fails_audit(self) -> None:
        # Putting a real SQL rowid query inside retentionLearningColdReader.ts MUST be caught (not whitelisted!)
        cold_path = self.tmp_dir / "worker" / "src" / "lib" / "retentionLearningColdReader.ts"
        cold_path.write_text(
            "export const q = 'SELECT val FROM sample_legacy ORDER BY rowid DESC LIMIT 1'\n",
            encoding="utf-8",
        )
        plan, _ = scanner.run_audit(self.tmp_dir)
        cold_hits = [h for h in plan["rowid_hits"] if h["file"].endswith("retentionLearningColdReader.ts")]
        self.assertEqual(len(cold_hits), 1)
        self.assertEqual(cold_hits[0]["category"], "order_by_rowid_desc_latest")
        self.assertTrue(cold_hits[0]["requires_pg_rewrite"])

        # Unrecognized SQL string with bare `rowid` falls back to `unclassified` -> audit exits non-zero
        cold_path.write_text(
            "export const weird = 'EXOTIC_OP(rowid)'\n",
            encoding="utf-8",
        )
        rc_unclass, _, err_unclass = self._run_main(["--repo-root", str(self.tmp_dir), "--no-write"])
        self.assertEqual(rc_unclass, 1)
        self.assertIn("AUDIT_INCOMPLETE", err_unclass)

    def test_e1_public_repo_hygiene_no_secrets_or_dsns(self) -> None:
        forbidden = (
            re.compile(r"postgres(?:ql)?://\S+:\S+@", re.IGNORECASE),
            re.compile(r"\b\d{12}\b"),
            re.compile(r"\.workers\.dev\b", re.IGNORECASE),
            re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.IGNORECASE),
            re.compile(r"gs://[a-z0-9._-]+", re.IGNORECASE),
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
