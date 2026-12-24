#!/usr/bin/env python3
"""X-2 (Card #945): 7-domain owner-matrix & split-owner audit CI verification tests."""
from __future__ import annotations

import csv
import json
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
        # Pick `execution` which is small and has multi-writer tables (`broker_execution_*`).
        exec_csv = REPO_ROOT / "scripts" / "cloudsql" / "owner_matrix_execution.csv"
        with exec_csv.open("r", encoding="utf-8", newline="") as fh:
            orig_rows = list(csv.DictReader(fh))

        with tempfile.TemporaryDirectory() as td:
            # 4a. Unilaterally picking a winner for a multi-writer table MUST fail.
            bad_rows_a = [dict(r) for r in orig_rows]
            target = next(r for r in bad_rows_a if r["writer_owner_status"] == "multi_writer_needs_sa_decision")
            target["unique_writer"] = "controller"
            p_a = Path(td) / "bad_winner.csv"
            p_a.write_text(sdw.render_owner_matrix_csv(bad_rows_a), encoding="utf-8")
            res_a = sdw.check_owner_matrix_ratchet(
                REPO_ROOT, "execution", csv_path=p_a, live_rows=self.live_matrices["execution"]
            )
            self.assertFalse(res_a["ok"])
            self.assertIn("must NOT pick a winner", "\n".join(res_a["errors"]))

            # 4b. Setting split_read_allowed=true MUST fail.
            bad_rows_b = [dict(r) for r in orig_rows]
            bad_rows_b[0]["split_read_allowed"] = "true"
            p_b = Path(td) / "bad_split_read.csv"
            p_b.write_text(sdw.render_owner_matrix_csv(bad_rows_b), encoding="utf-8")
            res_b = sdw.check_owner_matrix_ratchet(
                REPO_ROOT, "execution", csv_path=p_b, live_rows=self.live_matrices["execution"]
            )
            self.assertFalse(res_b["ok"])
            self.assertIn("split_read_allowed must be 'false'", "\n".join(res_b["errors"]))

            # 4c. Dropping a table row MUST fail.
            bad_rows_c = [dict(r) for r in orig_rows[1:]]
            p_c = Path(td) / "bad_missing_table.csv"
            p_c.write_text(sdw.render_owner_matrix_csv(bad_rows_c), encoding="utf-8")
            res_c = sdw.check_owner_matrix_ratchet(
                REPO_ROOT, "execution", csv_path=p_c, live_rows=self.live_matrices["execution"]
            )
            self.assertFalse(res_c["ok"])
            self.assertIn("table set mismatch", "\n".join(res_c["errors"]))

    def test_5_every_application_job_covered_in_extended_inventories(self) -> None:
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
            for req in ("worker", "monitoring_worker", "node:screener", "node:s12", "node:atomic", "node:native_paper", "modal:finlab_backfill", "modal:strategy_mining"):
                self.assertIn(req, ptl_keys, f"{dom} missing runtime process `{req}`")


if __name__ == "__main__":
    unittest.main()
