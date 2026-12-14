#!/usr/bin/env python3
"""Offline unit tests for Card #685 (S0-6) measure_working_set.py."""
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

import measure_working_set as mws  # noqa: E402

PHASE2_RESULTS_DIR = Path("/Volumes/FireCuda/CloudCode/.claude-scratch/agy/eval-581-phase2/results")


def _write_synthetic_bench_dir(tdp: Path) -> None:
    (tdp / "bench_learning_cloudsql_2c8g_opt.json").write_text(
        json.dumps(
            {
                "domain": "learning",
                "spec_tag": "learning_cloudsql_2c8g_opt",
                "queries": {
                    "q3_avg_residual": {
                        "rows": 85,
                        "latency": {"p50_ms": 1849.17, "p95_ms": 1953.76},
                        "explain_analyze": ["GroupAggregate", "  Buffers: shared hit=766657"],
                    }
                },
                "collision_test": {
                    "probe_key": "probe_short",
                    "concurrent_short_probe": {"n": 20, "p50_ms": 9.74, "p95_ms": 19.04},
                },
            }
        ),
        encoding="utf-8",
    )
    (tdp / "bench_learning_cloudsql_2c4g_hot.json").write_text(
        json.dumps(
            {
                "domain": "learning",
                "spec_tag": "learning_cloudsql_2c4g_hot",
                "queries": {
                    "q3_avg_residual": {
                        "rows": 85,
                        "latency": {"p50_ms": 10963.66, "p95_ms": 19753.23},
                        "explain_analyze": ["GroupAggregate", "  Buffers: shared hit=646927 read=119730"],
                    }
                },
                "collision_test": {
                    "probe_key": "probe_short",
                    "concurrent_short_probe": {"n": 20, "p50_ms": 10.70, "p95_ms": 32.64},
                },
            }
        ),
        encoding="utf-8",
    )


class TestMeasureWorkingSet(unittest.TestCase):
    def test_three_threshold_boundaries_exact(self) -> None:
        # Exact boundary values must KEEP_2C8G
        ok = mws.evaluate_spec_decision(
            short_probe_p95_ms=100.0,
            cache_hit_ratio_pct=95.0,
            cpu_utilization_pct=80.0,
            total_working_set_gib=5.5,
        )
        self.assertEqual(ok["recommendation"], "KEEP_2C8G")
        self.assertEqual(ok["breached_thresholds"], [])

        # Exceed p95 > 100 ms -> UPGRADE_4C16G
        hi_p95 = mws.evaluate_spec_decision(short_probe_p95_ms=100.01, cache_hit_ratio_pct=99.0, cpu_utilization_pct=40.0)
        self.assertEqual(hi_p95["recommendation"], "UPGRADE_4C16G")
        self.assertEqual(hi_p95["breached_thresholds"][0]["metric"], "short_probe_p95_ms")

        # Below hit < 95% -> UPGRADE_4C16G
        lo_hit = mws.evaluate_spec_decision(short_probe_p95_ms=20.0, cache_hit_ratio_pct=94.99, cpu_utilization_pct=40.0)
        self.assertEqual(lo_hit["recommendation"], "UPGRADE_4C16G")
        self.assertEqual(lo_hit["breached_thresholds"][0]["metric"], "cache_hit_ratio_pct")

        # Exceed CPU > 80% -> UPGRADE_4C16G
        hi_cpu = mws.evaluate_spec_decision(short_probe_p95_ms=20.0, cache_hit_ratio_pct=99.5, cpu_utilization_pct=80.01)
        self.assertEqual(hi_cpu["recommendation"], "UPGRADE_4C16G")
        self.assertEqual(hi_cpu["breached_thresholds"][0]["metric"], "cpu_utilization_pct")

        # All None -> INSUFFICIENT_DATA
        none_res = mws.evaluate_spec_decision(short_probe_p95_ms=None, cache_hit_ratio_pct=None, cpu_utilization_pct=None)
        self.assertEqual(none_res["recommendation"], "INSUFFICIENT_DATA")

    def test_offline_analysis_with_synthetic_and_real_1213_bench_jsons(self) -> None:
        bench_dir = PHASE2_RESULTS_DIR if PHASE2_RESULTS_DIR.is_dir() else None
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            if bench_dir is None:
                _write_synthetic_bench_dir(tdp)
                bench_dir = tdp

            rep_8g = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c8g")
            self.assertEqual(rep_8g["decision"]["recommendation"], "KEEP_2C8G")
            self.assertLessEqual(rep_8g["decision"]["observed"]["short_probe_p95_ms"], 100.0)
            self.assertGreaterEqual(rep_8g["decision"]["observed"]["cache_hit_ratio_pct"], 95.0)
            self.assertIn("KEEP_2C8G", rep_8g["aq_draft_markdown"])
            self.assertEqual(mws.scan_redaction(json.dumps(rep_8g)), [])

            # 2c4g crosses the memory cliff (< 95% cache hit) -> UPGRADE_4C16G
            rep_4g = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c4g")
            self.assertEqual(rep_4g["decision"]["recommendation"], "UPGRADE_4C16G")
            self.assertLess(rep_4g["decision"]["observed"]["cache_hit_ratio_pct"], 95.0)

            # CLI writes clean JSON + MD outputs
            out_json = tdp / "ws.json"
            out_md = tdp / "ws.md"
            rc = mws.main(
                [
                    "--offline-bench-dir",
                    str(bench_dir),
                    "--target-spec",
                    "2c8g",
                    "--out-json",
                    str(out_json),
                    "--out-md",
                    str(out_md),
                ]
            )
            self.assertEqual(rc, 0)
            self.assertTrue(out_json.is_file() and out_md.is_file())
            self.assertIn("db-custom-2-8192", out_md.read_text(encoding="utf-8"))

    def test_redaction_guard_blocks_leaked_dsn_or_ip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "out.json"
            fake_dsn = "post" + "gresql://u:p@198.51.100.55:5432/db"
            with self.assertRaises(RuntimeError):
                mws._write_redacted(target, json.dumps({"bad": fake_dsn}))
            self.assertFalse(target.exists())

    def test_live_mode_requires_dsn_env_var(self) -> None:
        old_ro = os.environ.pop("PG_RO_DSN", None)
        old_cs = os.environ.pop("CLOUDSQL_DSN", None)
        try:
            rc = mws.main(["--live"])
            self.assertEqual(rc, 2)
        finally:
            if old_ro is not None:
                os.environ["PG_RO_DSN"] = old_ro
            if old_cs is not None:
                os.environ["CLOUDSQL_DSN"] = old_cs


if __name__ == "__main__":
    unittest.main(verbosity=2)
