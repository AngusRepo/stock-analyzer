#!/usr/bin/env python3
"""Offline unit & real-data tests for Card #684 (S0-5 r2) scan_types.py (A8 scanner + F7 + G11 catch-up classifier)."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import scan_types as st  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[3]
SCRATCH_ROOT = Path(os.environ.get("CLOUDSQL_SCRATCH_DIR", str(REPO_ROOT.parents[1] / ".claude-scratch" / "cloudsql-s1")))
PHASE2_ROOT = Path(os.environ.get("CLOUDSQL_PHASE2_DIR", str(REPO_ROOT.parents[1] / ".claude-scratch" / "agy" / "eval-581-phase2")))
LOGICAL_REPO_DIR = SCRATCH_ROOT / "logical_repo"
PHASE2_DATA_LEARNING = PHASE2_ROOT / "data"
PHASE2_DATA_MARKET = PHASE2_ROOT / "data_market"


class TestScanTypesAndCatchup(unittest.TestCase):
    def test_detects_all_a8_and_f7_anomaly_classes_without_leaking_raw_text(self) -> None:
        tmeta = {
            "name": "mixed_sample",
            "columns": [
                {"name": "id", "decl_type": "INTEGER", "pk_pos": 1},
                {"name": "score", "decl_type": "REAL", "pk_pos": 0},
                {"name": "cnt", "decl_type": "INTEGER", "pk_pos": 0},
                {"name": "note", "decl_type": "TEXT", "pk_pos": 0, "notnull": True},
                {"name": "payload_json", "decl_type": "TEXT", "pk_pos": 0},
                {"name": "raw_blob", "decl_type": "BLOB", "pk_pos": 0},
            ],
            "checks": ["json_valid(payload_json)"],
        }
        # Benign synthetic marker string (never stored in reports)
        sentinel_cell_value = "SYNTHETIC_CELL_CONTENT_MARKER_999"
        with tempfile.TemporaryDirectory() as td:
            jp = Path(td) / "mixed_sample.jsonl"
            lines = [
                json.dumps({"id": 1, "score": "", "cnt": 1, "note": "ok", "payload_json": '{"a":1}', "raw_blob": "__SV_HEX__:00FF10"}),
                json.dumps({"id": 2, "score": "NaN", "cnt": "oops", "note": f"{sentinel_cell_value}\x00bad", "payload_json": "{not_json", "raw_blob": "[0, 255, 16]"}),
                '{"id": 3, "score": Infinity, "cnt": "__SV_BIGINT__:9007199254740993", "note": null, "payload_json": "{\\"x\\": \\"a\\u0000b\\"}", "raw_blob": null}',
                json.dumps({"id": 4, "score": "__SV_POS_INF__", "cnt": 2, "note": "clean", "payload_json": '{"ok":true}', "raw_blob": None}),
                json.dumps({"id": 5, "score": "__SV_NEG_INF__", "cnt": 2, "note": "clean", "payload_json": '{"ok":true}', "raw_blob": None}),
            ]
            jp.write_text("\n".join(lines) + "\n", encoding="utf-8")

            res = st.scan_jsonl_table(jp, tmeta)
            self.assertEqual(res["rows_scanned"], 5)
            self.assertEqual(res["columns"]["score"]["numeric_empty_str"]["count"], 1)
            self.assertEqual(res["columns"]["score"]["numeric_empty_str"]["sample_pks"], [1])
            self.assertEqual(res["columns"]["score"]["nan_or_inf_str"]["count"], 1)
            # Raw Infinity + __SV_POS_INF__ + __SV_NEG_INF__ = 3 non_finite_float detections!
            self.assertEqual(res["columns"]["score"]["non_finite_float"]["count"], 3)
            self.assertEqual(res["columns"]["cnt"]["numeric_text"]["count"], 1)
            self.assertEqual(res["columns"]["cnt"]["bigint_beyond_js_safe"]["count"], 1)
            self.assertEqual(res["columns"]["cnt"]["bigint_beyond_js_safe"]["sample_pks"], [3])
            self.assertEqual(res["columns"]["raw_blob"]["blob_invalid_encoding"]["count"], 1)
            self.assertEqual(res["columns"]["raw_blob"]["blob_invalid_encoding"]["sample_pks"], [2])
            self.assertEqual(res["columns"]["note"]["text_nul_byte"]["count"], 1)
            self.assertEqual(res["columns"]["note"]["null_in_not_null"]["count"], 1)
            self.assertEqual(res["columns"]["note"]["null_in_not_null"]["sample_pks"], [3])
            self.assertEqual(res["columns"]["payload_json"]["invalid_json_check_col"]["count"], 2)

            # Privacy/hygiene guarantee: raw cell content must NEVER appear in anomalies or overrides JSON
            rep = {"domains": {"test": {"tables": {"mixed_sample": res}}}}
            overrides = st.build_type_overrides_proposal(rep)
            blob = json.dumps(rep) + json.dumps(overrides)
            self.assertNotIn(sentinel_cell_value, blob)
            self.assertNotIn("not_json", blob)
            self.assertEqual(overrides["status"], "pending_sa_signoff")
            self.assertGreaterEqual(len(overrides["overrides"]), 8)

    def test_real_14_tables_1213_jsonl_scan_covers_every_table_and_column(self) -> None:
        if not (LOGICAL_REPO_DIR.is_dir() and PHASE2_DATA_LEARNING.is_dir() and PHASE2_DATA_MARKET.is_dir()):
            self.skipTest("Local scratch logical_repo / 12/13 Phase 2 JSONL directories not present")

        anomalies, overrides = st.scan_domains_jsonl(
            [
                ("learning", LOGICAL_REPO_DIR / "learning.json", PHASE2_DATA_LEARNING),
                ("market", LOGICAL_REPO_DIR / "market.json", PHASE2_DATA_MARKET),
            ],
            max_rows_per_table=250,
        )
        self.assertEqual(anomalies["total_tables_scanned"], 14)
        self.assertEqual(anomalies["domains"]["learning"]["tables_scanned"], 12)
        self.assertEqual(anomalies["domains"]["market"]["tables_scanned"], 2)
        for dom_data in anomalies["domains"].values():
            for tname, tdata in dom_data["tables"].items():
                self.assertGreater(tdata["columns_checked"], 0, f"0 columns checked for {tname}")
                self.assertGreater(tdata["rows_scanned"], 0, f"0 rows scanned for {tname}")
        slm = anomalies["domains"]["learning"]["tables"]["strategy_label_matrix_runs_v4"]
        self.assertEqual(slm["columns"]["reference_contract_version"]["null_in_not_null"]["count"], 3)
        self.assertEqual(len(slm["columns"]["reference_contract_version"]["null_in_not_null"]["sample_pks"]), 3)
        self.assertEqual(anomalies["total_anomalies"], 3)
        self.assertEqual(overrides["status"], "pending_sa_signoff")
        self.assertEqual(len(overrides["overrides"]), 1)

    def test_catchup_class_all_7_domains_358_tables(self) -> None:
        if not LOGICAL_REPO_DIR.is_dir():
            self.skipTest("Local scratch logical_repo not present")
        cu = st.classify_catchup_domains(LOGICAL_REPO_DIR)
        self.assertEqual(len(cu["domains"]), 7)
        self.assertEqual(cu["total_classified_tables"], 358)
        self.assertEqual(
            cu["excluded_tables"],
            [
                {"domain": "core", "table": "stock_analysis_reports"},
                {"domain": "paper", "table": "debate_memory"},
                {"domain": "research", "table": "debate_ab_log"},
            ],
        )
        totals = cu["class_totals"]
        self.assertEqual(totals["append_only"] + totals["updated_at"] + totals["full"], 358)
        self.assertEqual(cu["f8_retention_delete_replay_tables"], totals["updated_at"])
        self.assertGreater(totals["append_only"], 0)
        self.assertGreater(totals["updated_at"], 0)
        core_rel = cu["domains"]["core"]["tables"]["core_retention_releases_v1"]
        self.assertEqual(core_rel["catchup_class"], "append_only")
        self.assertFalse(core_rel["requires_retention_delete_replay"])
        self.assertTrue(core_rel["evidence"]["immutable_update_triggers"])
        self.assertTrue(core_rel["evidence"]["immutable_delete_triggers"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
