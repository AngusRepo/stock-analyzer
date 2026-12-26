#!/usr/bin/env python3
"""Offline unit tests for Card #685 (S0-6) C3b maint_window_scan.py."""
from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import maint_window_scan as mws  # noqa: E402


class TestMaintWindowScan(unittest.TestCase):
    def test_live_scheduler_json_has_zero_uncovered_collisions(self) -> None:
        self.assertTrue(mws.DEFAULT_SCHEDULER_JSON.is_file(), "infra/gcp-scheduler-jobs.json must exist")
        data = json.loads(mws.DEFAULT_SCHEDULER_JSON.read_text(encoding="utf-8"))
        # The pg-mirror jobs stay PAUSED until dual-write is enabled. Scan them as enabled, so the
        # window check already covers the state they will run in.
        for job in data["jobs"]:
            if job["id"].startswith("pg-mirror-"):
                job["desiredState"] = "ENABLED"
        report = mws.scan_scheduler_jobs(data)
        self.assertTrue(report["passed"], f"Unexpected uncovered collisions: {report['uncovered_collisions']}")
        self.assertEqual(report["uncovered_collision_count"], 0)
        self.assertEqual(report["maintenance_window"]["gcloud_day"], "SAT")
        self.assertEqual(report["maintenance_window"]["gcloud_hour_utc"], 4)
        # monthly-strategy-mining (first Saturday 10:00 TW, Modal timeout=14400s -> 10:00-14:00 TW)
        # MUST be detected and classified as covered_by_deny_period
        covered_ids = {item["job_id"] for item in report["covered_by_deny_period"]}
        self.assertIn("monthly-strategy-mining", covered_ids)
        # pg-mirror-catchup (SPEC §5 C3b) is explicitly tracked under tolerated_failsafe_overlaps
        # while pg-mirror-parity-daily (05:00 TW) and pg-mirror-parity-weekly (Sat 08:30 TW) have 0 overlap.
        failsafe_ids = {item["job_id"] for item in report["tolerated_failsafe_overlaps"]}
        self.assertEqual(failsafe_ids, {"pg-mirror-catchup"})

        # Without the first-weekend deny period, monthly-strategy-mining MUST surface as a collision!
        report_no_deny = mws.scan_scheduler_jobs(data, deny_first_weekend=False)
        self.assertFalse(report_no_deny["passed"])
        uncovered_ids = {item["job_id"] for item in report_no_deny["uncovered_collisions"]}
        self.assertIn("monthly-strategy-mining", uncovered_ids)

        # Suggestion #5: PAUSED jobs that would overlap maintenance window are surfaced as warnings (non-blocking)
        with_paused = copy.deepcopy(data)
        with_paused["jobs"].append(
            {
                "id": "synthetic-paused-sat-1130-tw",
                "schedule": "30 11 * * 6",
                "timeZone": "Asia/Taipei",
                "desiredState": "PAUSED",
                "task": "synthetic-paused-test",
                "description": "Synthetic PAUSED Saturday 11:30 TW job overlapping maintenance window",
            }
        )
        report_paused = mws.scan_scheduler_jobs(with_paused)
        self.assertTrue(report_paused["passed"])
        paused_warn_ids = {item["job_id"] for item in report_paused["paused_collision_warnings"]}
        self.assertIn("synthetic-paused-sat-1130-tw", paused_warn_ids)

    def test_synthetic_saturday_1130_tw_job_triggers_collision_failure(self) -> None:
        base = json.loads(mws.DEFAULT_SCHEDULER_JSON.read_text(encoding="utf-8"))

        # Case A: explicit Asia/Taipei Saturday 11:30 TW
        f1 = copy.deepcopy(base)
        f1["jobs"].append(
            {
                "id": "synthetic-sat-1130-tw",
                "schedule": "30 11 * * 6",
                "timeZone": "Asia/Taipei",
                "task": "synthetic-test",
                "description": "Synthetic Saturday 11:30 TW job",
            }
        )
        r1 = mws.scan_scheduler_jobs(f1)
        self.assertFalse(r1["passed"])
        self.assertEqual(r1["uncovered_collision_count"], 1)
        self.assertEqual(r1["uncovered_collisions"][0]["job_id"], "synthetic-sat-1130-tw")
        self.assertEqual(r1["uncovered_collisions"][0]["occurrence_day_tw"], "SAT")
        self.assertEqual(r1["uncovered_collisions"][0]["start_tw"], "11:30")

        # Case B: UTC Saturday 03:30 (= Saturday 11:30 TW) via CLI exit code 1
        f2 = copy.deepcopy(base)
        f2["jobs"].append(
            {
                "id": "synthetic-sat-0330-utc",
                "schedule": "30 3 * * 6",
                "task": "synthetic-test-utc",
                "description": "Synthetic Saturday 03:30 UTC (= 11:30 TW)",
            }
        )
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            jpath = tdp / "sched.json"
            out_path = tdp / "scan_out.json"
            jpath.write_text(json.dumps(f2), encoding="utf-8")
            rc = mws.main(["--scheduler-json", str(jpath), "--out", str(out_path)])
            self.assertEqual(rc, 1)
            out_data = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(out_data["uncovered_collisions"][0]["job_id"], "synthetic-sat-0330-utc")

    def test_long_duration_job_starting_before_window_detected(self) -> None:
        # Saturday 09:30 TW with 2-hour max runtime -> 09:30–11:30 TW overlaps 11:00–13:00 TW!
        sched = {
            "timeZone": "Asia/Taipei",
            "jobs": [
                {
                    "id": "long-sat-morning-job",
                    "schedule": "30 9 * * 6",
                    "attemptDeadline": "7200s",
                }
            ],
        }
        rep = mws.scan_scheduler_jobs(sched)
        self.assertFalse(rep["passed"])
        self.assertEqual(rep["uncovered_collisions"][0]["job_id"], "long-sat-morning-job")
        self.assertEqual(rep["uncovered_collisions"][0]["end_tw"], "11:30")

    def test_cross_midnight_utc_to_taipei_shift(self) -> None:
        # Friday 22:30 UTC -> Saturday 06:30 TW (safe); Saturday 04:00 UTC -> Saturday 12:00 TW (collision)
        sched = {
            "timeZone": "UTC",
            "jobs": [
                {"id": "fri-late-utc-safe", "schedule": "30 22 * * 5", "attemptDeadline": "300s"},
                {"id": "sat-0400-utc-hit", "schedule": "0 4 * * 6", "attemptDeadline": "300s"},
            ],
        }
        rep = mws.scan_scheduler_jobs(sched)
        self.assertFalse(rep["passed"])
        hit_ids = [c["job_id"] for c in rep["uncovered_collisions"]]
        self.assertEqual(hit_ids, ["sat-0400-utc-hit"])

    def test_dom_month_restricted_cron_flagged(self) -> None:
        sched = {
            "timeZone": "Asia/Taipei",
            "jobs": [
                {"id": "dom-specific-sat", "schedule": "0 12 15 6 6", "attemptDeadline": "300s"},
            ],
        }
        rep = mws.scan_scheduler_jobs(sched)
        self.assertFalse(rep["passed"])
        self.assertTrue(rep["uncovered_collisions"][0]["dom_month_restricted"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
