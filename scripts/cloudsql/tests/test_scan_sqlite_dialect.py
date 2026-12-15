#!/usr/bin/env python3
"""Offline unit & contract tests for scripts/cloudsql/scan_sqlite_dialect.py (Card #683 / S0-4 r3)."""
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
    """Run read-only audit once against the real repo worktree and verify all S0-4 r3 contracts.

    N2 contract: NEVER hardcode production source file line numbers or brittle exact totals that
    unrelated PRs merging into `main` could shift; locate entries by file + semantic attributes.
    """

    plan: dict
    counts: dict
    classifier: scanner.ImpactClassifier

    @classmethod
    def setUpClass(cls) -> None:
        cls.classifier = scanner.ImpactClassifier(REPO_ROOT)
        cls.plan, cls.counts = scanner.run_audit(REPO_ROOT)

    def _rowid_hits_for(self, rel_file: str, *, code_contains: str | None = None, category: str | None = None) -> list[dict]:
        matches = [h for h in self.plan["rowid_hits"] if h["file"] == rel_file]
        if code_contains is not None:
            matches = [h for h in matches if code_contains in h["code"]]
        if category is not None:
            matches = [h for h in matches if h["category"] == category]
        return matches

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
        self.assertEqual(self.plan["unparsed_file_count"], 0)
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

        # F4 dynamic resolutions (located semantically, 0 hardcoded prod line numbers)
        oof_hits = self._rowid_hits_for("ml-controller/services/oof_storage_archive.py", category="keyset_cursor")
        self.assertTrue(oof_hits)
        oof = oof_hits[0]
        self.assertEqual(oof["key_mode"], "UNIFORM_LEGACY_ROWID")
        self.assertTrue(
            {"active8_oof_predictions", "allocator_ev_oof_snapshots", "l4_oof_predictions"}.issubset(
                {e["table"] for e in oof["target_tables"]}
            )
        )
        self.assertFalse(oof["has_rowid_alias"])

        wf_hits = self._rowid_hits_for("ml-controller/routers/walk_forward.py", code_contains="rowid>?")
        self.assertTrue(wf_hits)
        self.assertEqual(wf_hits[0]["key_mode"], "UNIFORM_LEGACY_ROWID")
        self.assertGreaterEqual(len(wf_hits[0]["target_tables"]), 3)

        rms_hits = self._rowid_hits_for("worker/src/lib/retentionMarketScan.ts", code_contains=".rowid NOT IN")
        self.assertTrue(rms_hits)
        rms = rms_hits[0]
        self.assertEqual(rms["key_mode"], "UNIFORM_ALIAS")
        self.assertTrue(rms["has_rowid_alias"])
        self.assertEqual(rms["rowid_alias_column"], "id")
        self.assertTrue(
            {"stock_prices", "technical_indicators", "chip_data", "margin_data"}.issubset(
                {e["table"] for e in rms["target_tables"]}
            )
        )

        # dataReadiness.ts unlessInserted serves BOTH alias AND non-alias canonical tables -> MIXED_KEY
        dr_hits = self._rowid_hits_for(
            "worker/src/monitoring/dataReadiness.ts",
            code_contains="SELECT MAX(rowid)",
            category="order_by_rowid_desc_latest",
        )
        self.assertTrue(dr_hits)
        dr = dr_hits[0]
        self.assertEqual(dr["key_mode"], "MIXED_KEY")
        dr_tables = {e["table"] for e in dr["target_tables"]}
        self.assertTrue({"stock_prices", "chip_data", "technical_indicators", "canonical_market_daily"}.issubset(dr_tables))
        self.assertIn("MIXED_KEY", dr["pg_rewrite_sql"])

        # retentionExactRows.ts serves both alias and non-alias tables -> MIXED_KEY; CTE `candidates` never collides
        rer_hits = self._rowid_hits_for("worker/src/lib/retentionExactRows.ts", code_contains="__cursor_key")
        self.assertTrue(rer_hits)
        rer = rer_hits[0]
        self.assertEqual(rer["key_mode"], "MIXED_KEY")
        self.assertGreaterEqual(len(rer["target_tables"]), 20)
        self.assertTrue(any(e["has_rowid_alias"] for e in rer["target_tables"]))
        self.assertTrue(any(not e["has_rowid_alias"] for e in rer["target_tables"]))
        self.assertIn("keyColumn", rer["pg_rewrite_sql"])
        self.assertNotEqual(rer["target_table"], "candidates")

        # legacyHotDataRetirement.ts `'rowid',` resolves directly to allocator_ev_feature_snapshot_staging
        lhdr_hits = self._rowid_hits_for("worker/src/lib/legacyHotDataRetirement.ts", code_contains="'rowid'")
        self.assertTrue(lhdr_hits)
        lhdr = lhdr_hits[0]
        self.assertEqual(lhdr["category"], "where_rowid_lookup")
        self.assertEqual(lhdr["target_table"], "allocator_ev_feature_snapshot_staging")
        self.assertEqual(lhdr["key_mode"], "SINGLE_LEGACY_ROWID")

        # B2 SA blocker annotated on finlab_backfill_runs MAX(rowid)
        ds_hits = self._rowid_hits_for("worker/src/monitoring/dataSources.ts", code_contains="finlab_backfill_runs")
        self.assertTrue(ds_hits)
        self.assertEqual(ds_hits[0]["target_table"], "finlab_backfill_runs")
        self.assertIn("B2", ds_hits[0]["pg_rewrite_sql"])

        # Concrete single-table spot checks
        rec_hits = self._rowid_hits_for("worker/src/lib/recommendationConfidence.ts", category="order_by_rowid_desc_latest")
        self.assertTrue(rec_hits)
        self.assertEqual(rec_hits[0]["target_table"], "l4_portfolio_plans_v1")
        self.assertFalse(rec_hits[0]["has_rowid_alias"])

        dqm_hits = self._rowid_hits_for("worker/src/lib/dataQualityMonitor.ts", category="where_rowid_lookup")
        self.assertTrue(dqm_hits)
        self.assertEqual(dqm_hits[0]["target_table"], "stock_prices")
        self.assertTrue(dqm_hits[0]["has_rowid_alias"])
        self.assertTrue(dqm_hits[0]["native_identity_hit"])

        # Local SQLite files
        ra_hits = self._rowid_hits_for("ml-controller/services/retention_archive.py")
        self.assertTrue(ra_hits)
        self.assertTrue(all(h["category"] == "local_sqlite" and not h["requires_pg_rewrite"] for h in ra_hits))
        rhk_hits = self._rowid_hits_for("ml-controller/services/retention_history_keys.py")
        self.assertTrue(rhk_hits)
        self.assertTrue(all(h["category"] == "local_sqlite" for h in rhk_hits))

    def test_last_row_id_and_stage1_sa_blockers_b2_b4(self) -> None:
        hits = self.plan["last_row_id_hits"]
        self.assertGreaterEqual(len(hits), 5)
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

    def test_a3_completeness_f2_f5_n1_s1_s3(self) -> None:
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

        # Verify specific F2 sites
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

        # F2 + F5: extended json_* and -> / ->> operators (kills CR M5 mutation!)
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

        # F5 + N1: scalar MAX/MIN excludes Python f-string code `{min(a, b)}` (gnn_training.py)
        self.assertGreaterEqual(dc["scalar_max_min"], 35)
        scalar_files = {h["file"] for h in a3["locations"]["scalar_max_min"]}
        self.assertIn("worker/src/lib/intradayPortfolioRisk.ts", scalar_files)
        self.assertIn("ml-controller/services/broker_execution_repository.py", scalar_files)
        self.assertIn("worker/src/lib/allocatorEvDailyLifecycle.ts", scalar_files)
        self.assertNotIn("ml-service/app/feature_selection.py", scalar_files)
        self.assertNotIn("ml-controller/services/gnn_training.py", scalar_files)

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

        # F5 + N1 + S3: LIKE catches trailing f-string interpolation (`mk4_large_trader_prune.py`) AND
        # verifies BOTH ASCII-literal (`needs_ilike=True`), dynamic `?` (`needs_ilike=True`), and non-ASCII (`False`)
        self.assertGreaterEqual(dc["like_op"], 105)
        like_locs = a3["locations"]["like_op"]
        self.assertEqual(len(like_locs), dc["like_op"])
        for loc in like_locs:
            self.assertIsInstance(loc["needs_ilike"], bool)
            self.assertTrue(loc["ilike_reason"])
        self.assertTrue(
            any(h["file"] == "tools/d1/mk4_large_trader_prune.py" and h["needs_ilike"] is True for h in like_locs)
        )
        self.assertTrue(
            any(h["file"] == "worker/src/routes/other.ts" and h["needs_ilike"] is False for h in like_locs)
        )
        self.assertTrue(
            any(h["file"] == "worker/src/routes/stocks.ts" and h["needs_ilike"] is True for h in like_locs)
        )
        # S3: literal ASCII LIKE pattern MUST be classified needs_ilike=True (kills CR mutation MC!)
        self.assertTrue(
            any(
                h["file"] == "ml-controller/services/fusion_market_context.py"
                and h["pattern"] == "'finlab.%'"
                and h["needs_ilike"] is True
                for h in like_locs
            )
        )

        # S1: verify exact zero-drift line numbers on TS files containing regex quotes/backticks
        # (dynamically compare reported line against actual file line content — no hardcoded line numbers!)
        smg_lines = (REPO_ROOT / "worker/src/lib/strategyMiningGateway.ts").read_text(encoding="utf-8").splitlines()
        smg_sel = [
            h
            for h in self.plan["select_star_legacy_rowid"]["explicit_hits"]
            if h["file"] == "worker/src/lib/strategyMiningGateway.ts"
        ]
        self.assertTrue(smg_sel)
        self.assertIn("SELECT *", smg_lines[smg_sel[0]["line"] - 1])

        smg_instr = [h for h in a3["locations"]["instr_func"] if h["file"] == "worker/src/lib/strategyMiningGateway.ts"]
        self.assertTrue(smg_instr)
        self.assertIn("instr(", smg_lines[smg_instr[0]["line"] - 1])

        sfb_lines = (REPO_ROOT / "tools/screener_funnel_universe_backfill.ts").read_text(encoding="utf-8").splitlines()
        sfb_sm = [
            h
            for h in a3["locations"]["sqlite_master_pragma"]
            if h["file"] == "tools/screener_funnel_universe_backfill.ts"
        ]
        self.assertTrue(sfb_sm)
        self.assertIn("sqlite_master", sfb_lines[sfb_sm[0]["line"] - 1])

        # Select * B5 exact rule
        ss = self.plan["select_star_legacy_rowid"]
        self.assertEqual(ss["recommendation"]["decision"], "STRIP_UNPROJECTED_LEGACY_ROWID_IN_STAGE1_ADAPTER")
        self.assertIn("original unaliased column name", ss["recommendation"]["exact_rule"])

    def test_stage1_pr_batching_includes_a3_native_identity_f3(self) -> None:
        batches = self.plan["stage1_pr_batching"]
        self.assertGreaterEqual(batches["total_new_grants_required"], 1)
        by_id = {b["batch_id"]: b for b in batches["batches"]}

        s1_b3_files = {f["file"] for f in by_id["S1-B3-consolidated-native-identity"]["files"]}
        self.assertGreater(len(s1_b3_files), 15)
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

        ss_cond = batches["select_star_native_identity_conditional"]
        self.assertGreaterEqual(ss_cond["total_select_star_native_identity_files"], 14)
        self.assertIn("S1-B3", ss_cond["rule"])

        for own_file in (
            "scripts/cloudsql/scan_sqlite_dialect.py",
            "scripts/cloudsql/tests/test_scan_sqlite_dialect.py",
        ):
            self.assertFalse(self.classifier.is_native_identity(own_file))
            self.assertEqual(self.classifier.cd_units_for(own_file), ["none"])


class TestLexerFStringsAndFailClosed(unittest.TestCase):
    """Focused unit tests for N1 (Py3.11/3.12 f-string parity), S1 (JS regex/line lexer), S2 (TokenError), S3 (LIKE)."""

    def test_n1_python_fstring_extraction_parity_all_positions(self) -> None:
        cases = [
            ('x = f"a LIKE {p}"', [(1, "a LIKE {expr}")]),
            ('x = f"{min(a, b)} x"', [(1, "{expr} x")]),
            ('x = f"{x} LIKE {y}"', [(1, "{expr} LIKE {expr}")]),
            ('x = f"SELECT {{1}} LIKE {p}"', [(1, "SELECT {1} LIKE {expr}")]),
            ('x = f"{val:.2f} LIKE {p}"', [(1, "{expr} LIKE {expr}")]),
            ('x = f"a { {1: 2} } b"', [(1, "a {expr} b")]),
        ]
        for src, expected in cases:
            got = scanner.extract_string_literals(src, is_py=True)
            self.assertEqual(got, expected, f"Mismatch on {src!r}: got {got!r}")

        # Nested string literals inside f-string interpolation are ALSO extracted
        nested_src = """x = f'category LIKE {q("%" + p + "%")}'"""
        nested_got = scanner.extract_string_literals(nested_src, is_py=True)
        nested_texts = [t for _, t in nested_got]
        self.assertIn("category LIKE {expr}", nested_texts)
        self.assertEqual(nested_texts.count("%"), 2)

        # Direct test of Py3.11 helper guarantees identical output even when running on Py3.12!
        py311_cases = [
            ("a LIKE {p}", "f", "a LIKE {expr}"),
            ("{min(a, b)} x", "f", "{expr} x"),
            ("{x} LIKE {y}", "f", "{expr} LIKE {expr}"),
            ("SELECT {{1}} LIKE {p}", "f", "SELECT {1} LIKE {expr}"),
            ("{val:.2f} LIKE {p}", "f", "{expr} LIKE {expr}"),
            ("a { {1: 2} } b", "f", "a {expr} b"),
        ]
        for body, prefix, expected_outer in py311_cases:
            out: list[tuple[int, str]] = []
            scanner._extract_py311_fstring(body, prefix, 1, out)
            self.assertEqual(out[-1], (1, expected_outer), f"Py3.11 helper mismatch on {body!r}: {out!r}")

        # Nested inner string via Py3.11 helper
        out_nested: list[tuple[int, str]] = []
        scanner._extract_py311_fstring('category LIKE {q("%" + p + "%")}', "f", 1, out_nested)
        texts_311 = [t for _, t in out_nested]
        self.assertIn("category LIKE {expr}", texts_311)
        self.assertEqual(texts_311.count("%"), 2)

    def test_s1_js_lexer_regex_with_quotes_and_backticks_zero_line_drift(self) -> None:
        ts_src = "\n".join(
            [
                "const r1 = sql.replace(/'/g, \"''\")",
                'const r2 = sql.replace(/"/g, "")',
                "const r3 = sql.replace(/`/g, '')",
                "const r4 = /\\bfrom\\s+[`\"\\[]?([a-z_]+)/gi.test(sql)",
                "const ratio = a / b / c",
                "const q = `SELECT * FROM t",
                "  WHERE instr(col, 'x') > 0`",
            ]
        )
        lits = scanner.extract_string_literals(ts_src, is_py=False)
        q_hits = [(ln, txt) for ln, txt in lits if "SELECT * FROM t" in txt]
        self.assertEqual(len(q_hits), 1, f"Expected 1 SQL template literal, got {lits!r}")
        start_ln, sql_txt = q_hits[0]
        self.assertEqual(start_ln, 6)
        instr_line = start_ln + sql_txt.count("\n", 0, sql_txt.index("instr("))
        self.assertEqual(instr_line, 7)

    def test_s3_like_classification_kills_ascii_ilike_mutation(self) -> None:
        needs_ascii, _ = scanner._classify_like_site("WHERE name LIKE 'abc%'", 11, "'abc%'")
        self.assertTrue(needs_ascii)

        needs_punct, _ = scanner._classify_like_site("WHERE code NOT LIKE '%.%'", 15, "'%.%'")
        self.assertFalse(needs_punct)

        needs_lower, _ = scanner._classify_like_site("WHERE LOWER(name) LIKE 'abc%'", 18, "'abc%'")
        self.assertFalse(needs_lower)

        needs_param, _ = scanner._classify_like_site("WHERE name LIKE ?", 11, "?")
        self.assertTrue(needs_param)


class TestBaselineRatchetFailClosedAndMutations(unittest.TestCase):
    """Isolated fixture tests proving F1 fail-closed baseline, F2/F5/N1/S2/B1/B7/B8 guarantees."""

    def setUp(self) -> None:
        self.tmp_dir = Path(tempfile.mkdtemp(prefix="test_s0_4_r3_"))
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

    def test_f1_baseline_validation_is_fail_closed_and_cross_python_compatible(self) -> None:
        out_dir = self.tmp_dir / "out"
        rc, _, err = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc, 0, err)
        valid_baseline = json.loads((out_dir / "dialect_counts.json").read_text(encoding="utf-8"))

        # Exact fixture assertions (safe in synthetic fixture, immune to main-branch drift!)
        plan = json.loads((out_dir / "rowid_rewrite_plan.json").read_text(encoding="utf-8"))
        self.assertEqual(plan["stage1_pr_batching"]["total_new_grants_required"], 0)
        self.assertEqual(plan["rowid_summary"]["total_lines"], 2)
        self.assertEqual(plan["rowid_summary"]["sql_rewrite_lines"], 1)
        self.assertEqual(plan["unparsed_file_count"], 0)

        # N1: baseline generated on a different Python minor version MUST STILL PASS when metrics match
        cross_py_path = self.tmp_dir / "cross_py_baseline.json"
        other_py = "3.11.18" if sys.version_info >= (3, 12) else "3.12.16"
        cross_py_path.write_text(json.dumps({**valid_baseline, "python_version": other_py}), encoding="utf-8")
        rc_cross, out_cross, err_cross = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(cross_py_path), "--no-write"]
        )
        self.assertEqual(rc_cross, 0, err_cross)
        self.assertIn("RATCHET_OK", out_cross)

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

    def test_f2_f5_n1_ratchet_catches_fragments_and_new_categories(self) -> None:
        out_dir = self.tmp_dir / "out"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

        rc_eq, out_eq, _ = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_eq, 0)
        self.assertIn("RATCHET_OK", out_eq)

        sample_ts = self.tmp_dir / "worker" / "src" / "lib" / "sample.ts"
        orig_text = sample_ts.read_text(encoding="utf-8")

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

        # N1 Python f-string tests: trailing interpolation LIKE caught; Python {min(a, b)} NOT counted as SQL!
        sample_ts.write_text(orig_text, encoding="utf-8")
        py_svc = self.tmp_dir / "ml-controller" / "services" / "helper.py"
        py_svc.write_text('def log(a, b):\n    return f"epoch={min(a, b)} done"\n', encoding="utf-8")
        rc_py_ok, _, err_py_ok = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_py_ok, 0, f"Python f-string {{min(a, b)}} falsely tripped ratchet: {err_py_ok}")

        py_svc.write_text('def pred(p):\n    return f"category LIKE {p}"\n', encoding="utf-8")
        rc_py_like, _, err_py_like = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_py_like, 1)
        self.assertIn("like_op", err_py_like)
        py_svc.unlink()

        # Restore & verify reduction still passes
        sample_ts.write_text(orig_text.replace("ORDER BY rowid DESC LIMIT 1", "ORDER BY id DESC LIMIT 1"), encoding="utf-8")
        rc_red, out_red, _ = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_red, 0)
        self.assertIn("RATCHET_OK", out_red)

    def test_s2_tokenize_error_recorded_and_fails_closed(self) -> None:
        out_dir = self.tmp_dir / "out_s2"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

        broken_py = self.tmp_dir / "ml-controller" / "services" / "broken.py"
        broken_py.write_text('sql = """SELECT * FROM sample_legacy\n', encoding="utf-8")

        plan, _ = scanner.run_audit(self.tmp_dir)
        self.assertEqual(plan["unparsed_file_count"], 1)
        self.assertEqual(plan["unparsed_files"][0]["file"], "ml-controller/services/broken.py")

        # Audit mode MUST exit non-zero (rc=1)
        rc_audit, _, err_audit = self._run_main(["--repo-root", str(self.tmp_dir), "--no-write"])
        self.assertEqual(rc_audit, 1)
        self.assertIn("unparsed_files=1", err_audit)

        # Ratchet mode MUST fail closed (rc=2)
        rc_ratchet, _, err_ratchet = self._run_main(
            ["--repo-root", str(self.tmp_dir), "--baseline", str(baseline_path), "--no-write"]
        )
        self.assertEqual(rc_ratchet, 2)
        self.assertIn("unparsed_files=1", err_ratchet)

    def test_b7_untracked_prod_file_caught_in_git_repo_and_b8_fail_closed_classifier(self) -> None:
        subprocess.run(["git", "-C", str(self.tmp_dir), "init", "-q"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "config", "user.email", "test@example.com"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "config", "user.name", "Test"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "add", "worker"], check=True)
        subprocess.run(["git", "-C", str(self.tmp_dir), "commit", "-q", "-m", "init"], check=True)

        out_dir = self.tmp_dir / "out_git"
        rc_init, _, err_init = self._run_main(["--repo-root", str(self.tmp_dir), "--out-dir", str(out_dir)])
        self.assertEqual(rc_init, 0, err_init)
        baseline_path = out_dir / "dialect_counts.json"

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

        with self.assertRaises(RuntimeError):
            scanner.ImpactClassifier(self.tmp_dir, allow_fallback=False)

    def test_b1_no_blind_file_whitelist_and_unclassified_fails_audit(self) -> None:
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
