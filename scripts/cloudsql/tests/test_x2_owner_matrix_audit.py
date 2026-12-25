#!/usr/bin/env python3
"""X-2 (Card #945): 7-domain owner-matrix, split-owner audit, F1 execution paths, F2 full-inventory
ratchet mutations, and F3 source-derived table-list verification tests."""
from __future__ import annotations

import copy
import csv
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import scan_domain_writers as sdw  # noqa: E402


class TestX2OwnerMatrixAudit(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.closures = sdw.compute_runtime_closures(REPO_ROOT)
        cls.live_matrices, cls.live_summary = sdw.build_owner_matrices_and_audit(
            REPO_ROOT, closures=cls.closures
        )

    def test_1_all_7_domains_owner_matrices_and_summary_match_live(self) -> None:
        expected_total = sum(
            len(sdw.load_domain_schema_info(REPO_ROOT, dom)["tables"])
            for dom in sdw.ALL_DOMAINS
        )
        self.assertEqual(self.live_summary["totals"]["total_tables"], expected_total)

        for dom in sdw.ALL_DOMAINS:
            res = sdw.check_owner_matrix_ratchet(
                REPO_ROOT, dom, live_rows=self.live_matrices[dom], closures=self.closures
            )
            self.assertTrue(res["ok"], f"{dom} owner matrix ratchet failed: {res['errors']}")

        sum_path = REPO_ROOT / "scripts" / "cloudsql" / "split_owner_audit_summary.json"
        self.assertTrue(sum_path.is_file())
        committed_summary = json.loads(sum_path.read_text(encoding="utf-8"))
        self.assertEqual(committed_summary, self.live_summary)

    def test_2_monitoring_worker_is_strictly_read_only_across_all_7_domains(self) -> None:
        mon = sdw._verify_monitoring_worker_read_only(REPO_ROOT)
        self.assertTrue(mon["is_read_only"], f"monitoring_worker not read-only: {mon}")
        self.assertEqual(mon["missing_bindings"], [])
        for dom, rows in self.live_matrices.items():
            for row in rows:
                self.assertNotIn(
                    "monitoring_worker",
                    row["writer_runtimes"].split(";"),
                    f"monitoring_worker listed as writer on {dom}.{row['table']}",
                )

    def test_3_learning_delegates_without_loosening_s1_0(self) -> None:
        res = sdw.check_domain_inventory_ratchet(REPO_ROOT, "learning", include_closures=True, closures=self.closures)
        self.assertTrue(res["ok"], f"learning delegated ratchet failed: {res['errors']}")

    def test_4_mutation_picking_multi_writer_winner_or_allowing_split_read_fails(self) -> None:
        exec_csv = REPO_ROOT / "scripts" / "cloudsql" / "owner_matrix_execution.csv"
        with exec_csv.open("r", encoding="utf-8", newline="") as fh:
            orig_rows = list(csv.DictReader(fh))

        with tempfile.TemporaryDirectory() as td:
            bad_rows_a = [dict(r) for r in orig_rows]
            target = next(r for r in bad_rows_a if r["writer_owner_status"] == "multi_writer_needs_sa_decision")
            target["unique_writer"] = "controller_client"
            p_a = Path(td) / "bad_winner.csv"
            p_a.write_text(sdw.render_owner_matrix_csv(bad_rows_a), encoding="utf-8")
            res_a = sdw.check_owner_matrix_ratchet(
                REPO_ROOT, "execution", csv_path=p_a, live_rows=self.live_matrices["execution"]
            )
            self.assertFalse(res_a["ok"])
            self.assertIn("must NOT pick a winner", "\n".join(res_a["errors"]))

            bad_rows_b = [dict(r) for r in orig_rows]
            bad_rows_b[0]["split_read_allowed"] = "true"
            p_b = Path(td) / "bad_split_read.csv"
            p_b.write_text(sdw.render_owner_matrix_csv(bad_rows_b), encoding="utf-8")
            res_b = sdw.check_owner_matrix_ratchet(
                REPO_ROOT, "execution", csv_path=p_b, live_rows=self.live_matrices["execution"]
            )
            self.assertFalse(res_b["ok"])
            self.assertIn("split_read_allowed must be 'false'", "\n".join(res_b["errors"]))

            bad_rows_c = [dict(r) for r in orig_rows[1:]]
            p_c = Path(td) / "bad_missing_table.csv"
            p_c.write_text(sdw.render_owner_matrix_csv(bad_rows_c), encoding="utf-8")
            res_c = sdw.check_owner_matrix_ratchet(
                REPO_ROOT, "execution", csv_path=p_c, live_rows=self.live_matrices["execution"]
            )
            self.assertFalse(res_c["ok"])
            self.assertIn("table set mismatch", "\n".join(res_c["errors"]))

    def test_5_every_application_job_and_modal_path_covered_in_extended_inventories(self) -> None:
        tools_dir = REPO_ROOT / "tools"
        if str(tools_dir) not in sys.path:
            sys.path.insert(0, str(tools_dir))
        import application_job_inventory as aji  # type: ignore[import-not-found]

        expected_ctrl_jobs = {f"controller:{j}" for j in aji.application_jobs()}
        for dom in sdw.EXTENDED_DOMAINS:
            inv_path = REPO_ROOT / "scripts" / "cloudsql" / sdw.DOMAIN_BINDING_META[dom]["inventory_file"]
            inv = json.loads(inv_path.read_text(encoding="utf-8"))
            ptl_keys = set(inv["process_table_lists"].keys())
            self.assertTrue(
                expected_ctrl_jobs.issubset(ptl_keys),
                f"{dom} missing application jobs: {sorted(expected_ctrl_jobs - ptl_keys)}",
            )
            for req in (
                "worker",
                "monitoring_worker",
                "node:screener",
                "node:s12",
                "node:atomic",
                "node:native_paper",
                "modal:finlab_backfill",
                "modal:external_evidence",
                "modal:strategy_mining",
            ):
                self.assertIn(req, ptl_keys, f"{dom} missing runtime process `{req}`")

    def test_6_f1_d1_execution_path_classification_and_three_modal_paths(self) -> None:
        """CR r1 F1: lock exact d1_execution_path on canonical_market_daily, source_quality_metrics,
        external_evidence_items, strategy_mining tables, learning trigger-only table, and worker/scripts."""
        market_by_tbl = {r["table"]: r for r in self.live_matrices["market"]}
        research_by_tbl = {r["table"]: r for r in self.live_matrices["research"]}
        learning_by_tbl = {r["table"]: r for r in self.live_matrices["learning"]}
        ops_by_tbl = {r["table"]: r for r in self.live_matrices["ops"]}

        # Path A only: canonical_market_daily executes via controller_proxy (+ modal_direct_rest fallback).
        cmd = market_by_tbl["canonical_market_daily"]
        self.assertEqual(cmd["writer_owner_status"], "single_writer")
        self.assertEqual(cmd["unique_writer"], "controller_proxy")
        self.assertEqual(cmd["d1_execution_path"], "controller_proxy;modal_direct_rest(fallback)")

        # Path A + Path B + CR r2 F1(a) controller_direct_rest:
        # source_quality_metrics & external_evidence_items are written by controller_proxy (FinLab),
        # controller_direct_rest (ml-controller/routers/external_evidence.py -> tools/materialize_external_evidence_once.py),
        # and modal_direct_rest (Modal external_evidence + FinLab fallback).
        multi_keys = {
            (r["domain"], r["table"])
            for r in self.live_summary["multi_writer_tables_for_claude_sa"]
        }
        for tbl in ("source_quality_metrics", "external_evidence_items"):
            row = market_by_tbl[tbl]
            self.assertEqual(row["writer_owner_status"], "multi_writer_needs_sa_decision", f"{tbl} must be multi-writer")
            self.assertEqual(row["unique_writer"], "CONFLICT_NEEDS_SA_DECISION")
            self.assertEqual(
                row["d1_execution_path"],
                "controller_direct_rest;controller_proxy;modal_direct_rest;modal_direct_rest(fallback)",
            )
            self.assertIn("controller", row["writer_runtimes"].split(";"))
            self.assertIn("ml_service", row["writer_runtimes"].split(";"))
            self.assertIn(("market", tbl), multi_keys)

        # CR r2 F1(a): stock_theme_features & theme_signals also execute via controller_direct_rest
        # alongside modal_direct_rest, node_runner, and worker_binding.
        for tbl in ("stock_theme_features", "theme_signals"):
            row = market_by_tbl[tbl]
            self.assertEqual(row["writer_owner_status"], "multi_writer_needs_sa_decision")
            self.assertEqual(row["unique_writer"], "CONFLICT_NEEDS_SA_DECISION")
            self.assertEqual(
                row["d1_execution_path"],
                "controller_direct_rest;modal_direct_rest;node_runner;worker_binding",
            )
            self.assertEqual(row["writer_runtimes"], "controller;ml_service;node_runner;worker")
            self.assertIn(("market", tbl), multi_keys)

        # CR r2 F1(a): controller:service process_table_lists in market_writer_inventory.json MUST include
        # all 4 external-evidence tables and tag controller_direct_rest.
        market_inv = json.loads((REPO_ROOT / "scripts/cloudsql/market_writer_inventory.json").read_text(encoding="utf-8"))
        ctrl_svc = market_inv["process_table_lists"]["controller:service"]
        for tbl in ("external_evidence_items", "source_quality_metrics", "stock_theme_features", "theme_signals"):
            self.assertIn(tbl, ctrl_svc["tables"], f"controller:service missing {tbl} in market_writer_inventory.json")
        self.assertIn("controller_direct_rest", ctrl_svc["d1_execution_path"])

        # Path C: strategy mining tables execute strictly via Worker strategyMiningGateway (`worker_gateway`).
        for tbl in (
            "strategy_mining_runs",
            "strategy_mining_candidates",
            "strategy_backtest_results",
            "strategy_similarity_matrix",
            "strategy_promotion_ledger",
        ):
            row = research_by_tbl[tbl]
            self.assertEqual(row["writer_owner_status"], "single_writer")
            self.assertEqual(row["unique_writer"], "worker_gateway")
            self.assertEqual(row["d1_execution_path"], "worker_gateway")

        # Suggestion #2: learning.data_domain_control_revisions is written by 17 schema triggers.
        dcr = learning_by_tbl["data_domain_control_revisions"]
        self.assertEqual(dcr["writer_owner_status"], "trigger_only")
        self.assertEqual(dcr["unique_writer"], "SCHEMA_TRIGGER")
        self.assertIn("schema_trigger:17_triggers", dcr["non_prod_or_retired_writers"])

        # Suggestion #1: worker/scripts/postVerifyReceiptReconcile.ts captured as tools_only in ops.
        pvr = ops_by_tbl["post_verify_task_receipts_v1"]
        self.assertIn("tools_only:worker/scripts/postVerifyReceiptReconcile.ts", pvr["non_prod_or_retired_writers"])
        ops_inv = json.loads((REPO_ROOT / "scripts/cloudsql/ops_writer_inventory.json").read_text(encoding="utf-8"))
        ws_entries = [
            r for r in ops_inv["static_writers"]
            if r["file"] == "worker/scripts/postVerifyReceiptReconcile.ts"
        ]
        self.assertEqual(len(ws_entries), 2)
        for e in ws_entries:
            self.assertEqual(e["d1_execution_path"], ["tools_only"])

        # Every static & dynamic entry in all 6 extended inventories carries valid d1_execution_path values.
        for dom in sdw.EXTENDED_DOMAINS:
            inv = json.loads(
                (REPO_ROOT / "scripts/cloudsql" / sdw.DOMAIN_BINDING_META[dom]["inventory_file"]).read_text(encoding="utf-8")
            )
            for row in inv["static_writers"] + inv["dynamic_writers"]:
                self.assertIn("d1_execution_path", row, f"Missing d1_execution_path in {dom} {row['file']}")
                self.assertTrue(row["d1_execution_path"], f"Empty d1_execution_path in {dom} {row['file']}")
                for p in row["d1_execution_path"]:
                    self.assertIn(p, sdw.ALLOWED_D1_EXECUTION_PATHS)

    def test_7_f2_full_inventory_ratchet_catches_all_six_mutations_and_ignores_line_only(self) -> None:
        """CR r1 F2: every one of the 6 inventory tamper mutations MUST turn RED; line-number shifts stay GREEN."""
        market_path = REPO_ROOT / "scripts/cloudsql/market_writer_inventory.json"
        base_market = json.loads(market_path.read_text(encoding="utf-8"))

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)

            # 0. Shifting ONLY line numbers MUST stay GREEN.
            line_shifted = copy.deepcopy(base_market)
            for bucket in ("static_writers", "dynamic_writers", "retention_writers"):
                for rec in line_shifted[bucket]:
                    rec["line"] = int(rec["line"]) + 17
            p_line = td_path / "line_shifted.json"
            p_line.write_text(json.dumps(line_shifted), encoding="utf-8")
            res_line = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, "market", inventory_path=p_line, include_closures=True, closures=self.closures
            )
            self.assertTrue(res_line["ok"], f"Line-number-only shift MUST stay GREEN: {res_line['errors']}")

            # 1. Deleting 1 static entry -> RED.
            m1 = copy.deepcopy(base_market)
            m1["static_writers"].pop(0)
            p1 = td_path / "m1_del_static.json"
            p1.write_text(json.dumps(m1), encoding="utf-8")
            self.assertFalse(
                sdw.check_domain_inventory_ratchet(
                    REPO_ROOT, "market", inventory_path=p1, include_closures=True, closures=self.closures
                )["ok"]
            )

            # 2. Removing 1 table from dynamic writer `resolved_domain_tables` -> RED.
            m2 = copy.deepcopy(base_market)
            dyn_row = next(r for r in m2["dynamic_writers"] if len(r.get("resolved_domain_tables") or []) >= 2)
            dyn_row["resolved_domain_tables"].pop(0)
            p2 = td_path / "m2_drop_resolved_table.json"
            p2.write_text(json.dumps(m2), encoding="utf-8")
            res2 = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, "market", inventory_path=p2, include_closures=True, closures=self.closures
            )
            self.assertFalse(res2["ok"], "Removing a table from resolved_domain_tables MUST fail ratchet")
            self.assertIn("market.dynamic_writers", "\n".join(res2["errors"]))

            # 3. Flipping `writes_domain_db` from True to False -> RED.
            m3 = copy.deepcopy(base_market)
            st_row = next(r for r in m3["static_writers"] if r["writes_domain_db"] is True)
            st_row["writes_domain_db"] = False
            p3 = td_path / "m3_flip_writes_domain_db.json"
            p3.write_text(json.dumps(m3), encoding="utf-8")
            res3 = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, "market", inventory_path=p3, include_closures=True, closures=self.closures
            )
            self.assertFalse(res3["ok"], "Flipping writes_domain_db to False MUST fail ratchet")
            self.assertIn("market.static_writers", "\n".join(res3["errors"]))

            # 4. Clearing `runtimes` (and `d1_execution_path`) -> RED.
            m4 = copy.deepcopy(base_market)
            m4["static_writers"][0]["runtimes"] = []
            p4 = td_path / "m4_clear_runtimes.json"
            p4.write_text(json.dumps(m4), encoding="utf-8")
            res4 = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, "market", inventory_path=p4, include_closures=True, closures=self.closures
            )
            self.assertFalse(res4["ok"], "Clearing runtimes MUST fail ratchet")

            m4b = copy.deepcopy(base_market)
            m4b["static_writers"][0]["d1_execution_path"] = []
            p4b = td_path / "m4b_clear_exec_path.json"
            p4b.write_text(json.dumps(m4b), encoding="utf-8")
            res4b = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, "market", inventory_path=p4b, include_closures=True, closures=self.closures
            )
            self.assertFalse(res4b["ok"], "Clearing d1_execution_path MUST fail ratchet")

            # 5. Moving a written table into `unwritten_domain_tables` -> RED.
            m5 = copy.deepcopy(base_market)
            moved = m5["written_domain_tables"].pop(0)
            m5["unwritten_domain_tables"] = sorted([*m5["unwritten_domain_tables"], moved])
            p5 = td_path / "m5_move_to_unwritten.json"
            p5.write_text(json.dumps(m5), encoding="utf-8")
            res5 = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, "market", inventory_path=p5, include_closures=True, closures=self.closures
            )
            self.assertFalse(res5["ok"], "Moving a written table to unwritten_domain_tables MUST fail ratchet")
            self.assertIn("market.written_domain_tables", "\n".join(res5["errors"]))

            # 6. Clearing `retention_writers` -> RED.
            m6 = copy.deepcopy(base_market)
            self.assertTrue(m6["retention_writers"])
            m6["retention_writers"] = []
            p6 = td_path / "m6_clear_retention.json"
            p6.write_text(json.dumps(m6), encoding="utf-8")
            res6 = sdw.check_domain_inventory_ratchet(
                REPO_ROOT, "market", inventory_path=p6, include_closures=True, closures=self.closures
            )
            self.assertFalse(res6["ok"], "Clearing retention_writers MUST fail ratchet")
            self.assertIn("market.retention_writers", "\n".join(res6["errors"]))

    def test_8_f3_source_derived_table_lists_green_on_main_and_mutations_fail(self) -> None:
        """CR r1 F3: hardcoded dynamic table lists match live source files; mutating any of the 4 sources turns RED."""
        live_res = sdw.verify_dynamic_table_lists_match_source(REPO_ROOT)
        self.assertTrue(live_res["ok"], f"Live F3 source check failed: {live_res['errors']}")
        self.assertEqual(
            set(live_res["checks_run"]),
            {
                "retention_exact_delete",
                "audit_json_targets",
                "artifact_scrub_targets",
                "finlab_canonical_materializer",
            },
        )

        with tempfile.TemporaryDirectory() as td:
            syn = Path(td)
            shutil.copytree(REPO_ROOT / "worker/domain-schemas", syn / "worker/domain-schemas")
            (syn / "worker/src/lib").mkdir(parents=True)
            (syn / "ml-controller/services").mkdir(parents=True)
            for rel in (
                "worker/src/lib/retentionArchiveOnly.ts",
                "worker/src/lib/retentionLearningDrainGates.ts",
                "worker/src/lib/auditJsonArchive.ts",
                "worker/src/lib/artifactLifecycle.ts",
                "ml-controller/services/finlab_canonical_materializer.py",
            ):
                shutil.copy2(REPO_ROOT / rel, syn / rel)

            self.assertTrue(sdw.verify_dynamic_table_lists_match_source(syn)["ok"])

            # Mutation A (CR r1 F3 case 1): add `market.factor_scores` to retentionArchiveOnly.ts -> RED.
            ao = syn / "worker/src/lib/retentionArchiveOnly.ts"
            ao_orig = ao.read_text(encoding="utf-8-sig")
            ao.write_text(
                ao_orig.replace("marketSource('stock_prices', 'stock_id'),", "marketSource('stock_prices', 'stock_id'),\n      marketSource('factor_scores', 'stock_id'),", 1),
                encoding="utf-8",
            )
            res_a = sdw.verify_dynamic_table_lists_match_source(syn, domain="market")
            self.assertFalse(res_a["ok"])
            self.assertIn("factor_scores", "\n".join(res_a["errors"]))
            ao.write_text(ao_orig, encoding="utf-8")

            # Mutation B (CR r1 F3 case 2): replace `pending_buy_items` with `paper_orders` in auditJsonArchive.ts -> RED.
            aj = syn / "worker/src/lib/auditJsonArchive.ts"
            aj_orig = aj.read_text(encoding="utf-8-sig")
            aj.write_text(
                aj_orig.replace("table: 'pending_buy_items',", "table: 'paper_orders',", 1),
                encoding="utf-8",
            )
            res_b = sdw.verify_dynamic_table_lists_match_source(syn, domain="paper")
            self.assertFalse(res_b["ok"])
            self.assertIn("paper_orders", "\n".join(res_b["errors"]))
            aj.write_text(aj_orig, encoding="utf-8")

            # Mutation C: add `system_logs` to SCRUB_TARGETS in artifactLifecycle.ts -> RED.
            al = syn / "worker/src/lib/artifactLifecycle.ts"
            al_orig = al.read_text(encoding="utf-8-sig")
            al.write_text(
                al_orig.replace("'screener_funnel_items:id:evidence',", "'screener_funnel_items:id:evidence',\n  'system_logs:id:message',", 1),
                encoding="utf-8",
            )
            res_c = sdw.verify_dynamic_table_lists_match_source(syn, domain="ops")
            self.assertFalse(res_c["ok"])
            self.assertIn("system_logs", "\n".join(res_c["errors"]))
            al.write_text(al_orig, encoding="utf-8")

            # Mutation D: add `_row_statements("stock_prices", ...)` to finlab_canonical_materializer.py -> RED.
            mat = syn / "ml-controller/services/finlab_canonical_materializer.py"
            mat_orig = mat.read_text(encoding="utf-8-sig")
            mat.write_text(
                mat_orig + '\ndef _synthetic_drift():\n    return _row_statements("stock_prices", [], [], [], [])\n',
                encoding="utf-8",
            )
            res_d = sdw.verify_dynamic_table_lists_match_source(syn, domain="market")
            self.assertFalse(res_d["ok"])
            self.assertIn("stock_prices", "\n".join(res_d["errors"]))
            mat.write_text(mat_orig, encoding="utf-8")

            self.assertTrue(sdw.verify_dynamic_table_lists_match_source(syn)["ok"])

    def test_9_f1_controller_direct_rest_scanner_and_mutation_fail(self) -> None:
        """CR r2 F1(a)+(b): verify all controller direct-REST D1 writers are tagged `controller_direct_rest`,
        and any new ml-controller/ direct `/d1/database/` DML writer missing the tag fails RED."""
        cdr_res = sdw.verify_controller_direct_rest_classification(REPO_ROOT, closures=self.closures)
        self.assertTrue(cdr_res["ok"], f"Live controller_direct_rest check failed: {cdr_res['errors']}")
        expected_direct_files = {
            "ml-controller/services/cost_tracker.py",
            "ml-controller/services/modal_app_inventory.py",
            "ml-controller/services/monte_carlo_service.py",
            "ml-controller/services/pbo_service.py",
            "ml-controller/services/backtest_service.py",
            "tools/materialize_external_evidence_once.py",
        }
        self.assertEqual(set(cdr_res["direct_rest_writer_files"]), expected_direct_files)

        # Verify every one of the 5 F1(b) files + F1(a) materialize_external_evidence_once.py carries
        # `controller_direct_rest` in its committed domain inventory JSON.
        inv_expectations = {
            "ops": {
                "ml-controller/services/cost_tracker.py": ["controller_direct_rest"],
                "ml-controller/services/modal_app_inventory.py": ["controller_direct_rest"],
            },
            "research": {
                "ml-controller/services/monte_carlo_service.py": ["controller_direct_rest"],
                "ml-controller/services/pbo_service.py": ["controller_direct_rest"],
                "ml-controller/services/backtest_service.py": ["controller_direct_rest"],
            },
            "market": {
                "tools/materialize_external_evidence_once.py": ["controller_direct_rest", "modal_direct_rest"],
            },
        }
        for dom, file_paths_map in inv_expectations.items():
            inv = json.loads(
                (REPO_ROOT / "scripts/cloudsql" / sdw.DOMAIN_BINDING_META[dom]["inventory_file"]).read_text(encoding="utf-8")
            )
            for rel, expected_paths in file_paths_map.items():
                entries = [r for r in inv["static_writers"] + inv["dynamic_writers"] if r["file"] == rel]
                self.assertTrue(entries, f"Expected writer entries for {rel} in {dom}_writer_inventory.json")
                for e in entries:
                    self.assertEqual(e["d1_execution_path"], expected_paths, f"{dom}:{rel} path mismatch")
                    self.assertIn("controller", e["runtimes"], f"{dom}:{rel} missing controller runtime")

        # Verify owner_matrix CSVs carry `controller_direct_rest` on all 11 F1(a)+(b) tables.
        expected_om_tables = {
            "ops": ("cost_events", "compute_profile_events", "system_logs"),
            "research": ("monte_carlo_results", "pbo_results", "pbo_attempt_receipts", "backtest_results"),
            "market": ("external_evidence_items", "source_quality_metrics", "stock_theme_features", "theme_signals"),
        }
        for dom, tbls in expected_om_tables.items():
            by_tbl = {r["table"]: r for r in self.live_matrices[dom]}
            for tbl in tbls:
                paths = by_tbl[tbl]["d1_execution_path"].split(";")
                self.assertIn(
                    "controller_direct_rest",
                    paths,
                    f"owner_matrix_{dom}.csv missing controller_direct_rest on {dom}.{tbl}: {paths}",
                )

        # Synthetic mutation 1: rogue ml-controller/services/rogue_direct_d1.py with `/d1/database/` + DML -> RED.
        with tempfile.TemporaryDirectory() as td:
            syn = Path(td)
            (syn / "ml-controller" / "services").mkdir(parents=True)
            (syn / "ml-controller" / "services" / "rogue_direct_d1.py").write_text(
                'def write_rogue(acc, db_id):\n'
                '    url = f"https://api.cloudflare.com/client/v4/accounts/{acc}/d1/database/{db_id}/query"\n'
                '    sql = "INSERT INTO cost_events (id) VALUES (?)"\n'
                '    return url, sql\n',
                encoding="utf-8",
            )
            res_rogue = sdw.verify_controller_direct_rest_classification(syn)
            self.assertFalse(res_rogue["ok"], "Rogue ml-controller direct /d1/database/ DML writer MUST fail RED")
            self.assertIn("rogue_direct_d1.py", "\n".join(res_rogue["errors"]))

            # Synthetic mutation 2: read-only ml-controller file with `/d1/database/` but NO DML stays GREEN.
            (syn / "ml-controller" / "services" / "rogue_direct_d1.py").write_text(
                'def read_only(acc, db_id):\n'
                '    url = f"https://api.cloudflare.com/client/v4/accounts/{acc}/d1/database/{db_id}/query"\n'
                '    sql = "SELECT id FROM cost_events LIMIT 1"\n'
                '    return url, sql\n',
                encoding="utf-8",
            )
            res_ro = sdw.verify_controller_direct_rest_classification(syn)
            self.assertTrue(res_ro["ok"], f"Read-only direct D1 file should not trigger F1 error: {res_ro['errors']}")

            # Synthetic check 3: a CONTROLLER_DIRECT_REST_FILES file that ALSO calls shared d1_client writes
            # gets BOTH `controller_client` and `controller_direct_rest`.
            (syn / "ml-controller" / "services" / "cost_tracker.py").write_text(
                'from services.d1_domain_client import client_for_domain\n'
                'def mixed(acc, db_id):\n'
                '    url = f"https://api.cloudflare.com/client/v4/accounts/{acc}/d1/database/{db_id}/query"\n'
                '    client_for_domain("ops").execute("INSERT INTO cost_events (id) VALUES (?)")\n'
                '    return url\n',
                encoding="utf-8",
            )
            mixed_paths = sdw._classify_d1_execution_paths_for_file(
                "ml-controller/services/cost_tracker.py",
                {},
                repo_root=syn,
            )
            self.assertEqual(mixed_paths, ["controller_client", "controller_direct_rest"])


if __name__ == "__main__":
    unittest.main()
