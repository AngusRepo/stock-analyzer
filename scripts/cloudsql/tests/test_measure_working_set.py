#!/usr/bin/env python3
"""Offline & live PG16 tests for Card #685 (S0-6 r3) measure_working_set.py."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import tempfile
import threading
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

try:
    import pytest  # type: ignore

    _live_pg = pytest.mark.live_pg
except ImportError:  # pragma: no cover
    def _live_pg(obj):  # type: ignore
        return obj

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = Path(__file__).resolve().parents[3]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import measure_working_set as mws  # noqa: E402

PHASE2_RESULTS_DIR = Path(
    os.environ.get("CLOUDSQL_PHASE2_RESULTS_DIR", str(REPO_ROOT.parents[1] / ".claude-scratch" / "agy" / "eval-581-phase2" / "results"))
)


def _fresh_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _write_synthetic_bench_dir(tdp: Path, *, include_market: bool = True) -> tuple[Path, Path | None]:
    now_iso = _fresh_iso()
    p_learn_8 = tdp / "bench_learning_cloudsql_2c8g_opt.json"
    p_learn_8.write_text(
        json.dumps(
            {
                "domain": "learning",
                "spec_tag": "learning_cloudsql_2c8g_opt",
                "generated_at_utc": now_iso,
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
                "generated_at_utc": now_iso,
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
    p_mkt_8: Path | None = None
    if include_market:
        p_mkt_8 = tdp / "bench_market_cloudsql_2c8g_raw.json"
        p_mkt_8.write_text(
            json.dumps(
                {
                    "domain": "market",
                    "spec_tag": "market_cloudsql_2c8g_raw",
                    "generated_at_utc": now_iso,
                    "queries": {
                        "m1_controller_batch_prices": {
                            "rows": 147388,
                            "latency": {"p50_ms": 1496.57, "p95_ms": 2229.44},
                            "explain_analyze": ["Sort", "  Buffers: shared hit=120000"],
                        }
                    },
                    "collision_test": {
                        "probe_key": "m2_worker_latest_prices",
                        "concurrent_short_probe": {"n": 20, "p50_ms": 470.67, "p95_ms": 694.23},
                    },
                }
            ),
            encoding="utf-8",
        )
        (tdp / "bench_market_cloudsql_2c4g_hot.json").write_text(
            json.dumps(
                {
                    "domain": "market",
                    "spec_tag": "market_cloudsql_2c4g_hot",
                    "generated_at_utc": now_iso,
                    "queries": {
                        "m1_controller_batch_prices": {
                            "rows": 147388,
                            "latency": {"p50_ms": 1538.03, "p95_ms": 2062.04},
                            "explain_analyze": ["Sort", "  Buffers: shared hit=120000"],
                        }
                    },
                    "collision_test": {
                        "probe_key": "m2_worker_latest_prices",
                        "concurrent_short_probe": {"n": 20, "p50_ms": 500.0, "p95_ms": 720.0},
                    },
                }
            ),
            encoding="utf-8",
        )
    return p_learn_8, p_mkt_8


class TestMeasureWorkingSet(unittest.TestCase):
    def test_f5_three_thresholds_and_fail_closed_missing_metrics(self) -> None:
        # All 3 present at exact boundary -> KEEP_2C8G
        ok = mws.evaluate_spec_decision(
            short_probe_p95_ms=100.0,
            cache_hit_ratio_pct=95.0,
            cpu_utilization_pct=80.0,
            cpu_sustained_consecutive_max=2,
            cpu_max_pct=92.0,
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

        # Exceed CPU avg > 80% -> UPGRADE_4C16G
        hi_cpu = mws.evaluate_spec_decision(short_probe_p95_ms=20.0, cache_hit_ratio_pct=99.5, cpu_utilization_pct=80.01)
        self.assertEqual(hi_cpu["recommendation"], "UPGRADE_4C16G")
        self.assertEqual(hi_cpu["breached_thresholds"][0]["metric"], "cpu_utilization_pct")

        # N2: Consecutive >= 3 points > 80% triggers UPGRADE even if avg <= 80%
        consec_cpu = mws.evaluate_spec_decision(
            short_probe_p95_ms=20.0,
            cache_hit_ratio_pct=99.5,
            cpu_utilization_pct=65.0,
            cpu_sustained_consecutive_max=3,
            cpu_max_pct=88.0,
        )
        self.assertEqual(consec_cpu["recommendation"], "UPGRADE_4C16G")
        self.assertEqual(consec_cpu["breached_thresholds"][0]["metric"], "cpu_utilization_pct")

        # N1: Missing a required domain MUST fail closed (never KEEP_2C8G)
        miss_dom = mws.evaluate_spec_decision(
            short_probe_p95_ms=19.0,
            cache_hit_ratio_pct=99.8,
            cpu_utilization_pct=35.0,
            missing_bench_domains=("market",),
        )
        self.assertEqual(miss_dom["recommendation"], "PENDING_BENCH_DOMAINS")

        # F5(e): Missing ANY single metric MUST NOT recommend KEEP_2C8G!
        no_cpu = mws.evaluate_spec_decision(short_probe_p95_ms=19.0, cache_hit_ratio_pct=99.8, cpu_utilization_pct=None)
        self.assertEqual(no_cpu["recommendation"], "PENDING_CPU")
        no_p95 = mws.evaluate_spec_decision(short_probe_p95_ms=None, cache_hit_ratio_pct=99.8, cpu_utilization_pct=35.0)
        self.assertEqual(no_p95["recommendation"], "PENDING_P95")
        no_hit = mws.evaluate_spec_decision(short_probe_p95_ms=19.0, cache_hit_ratio_pct=None, cpu_utilization_pct=35.0)
        self.assertEqual(no_hit["recommendation"], "PENDING_CACHE_HIT")
        none_res = mws.evaluate_spec_decision(short_probe_p95_ms=None, cache_hit_ratio_pct=None, cpu_utilization_pct=None)
        self.assertEqual(none_res["recommendation"], "INSUFFICIENT_DATA")

        aq = mws.render_aq_draft({"target_spec": "2c8g", "decision": no_cpu})
        self.assertIn("資料不足", aq)
        self.assertNotIn("建議維持", aq)

    def test_offline_analysis_requires_both_domains_and_cpu_for_keep_and_catches_2c4g_cliff(self) -> None:
        bench_dir = PHASE2_RESULTS_DIR if PHASE2_RESULTS_DIR.is_dir() else None
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            if bench_dir is None:
                _write_synthetic_bench_dir(tdp, include_market=True)
                bench_dir = tdp

            # Without CPU -> PENDING_CPU (fail-closed)
            rep_no_cpu = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c8g")
            self.assertEqual(rep_no_cpu["decision"]["recommendation"], "PENDING_CPU")
            self.assertNotIn("建議維持", rep_no_cpu["aq_draft_markdown"])

            # With both domains & all 3 metrics -> KEEP_2C8G
            rep_8g = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c8g", cpu_utilization_pct=32.5)
            self.assertEqual(rep_8g["decision"]["recommendation"], "KEEP_2C8G")
            self.assertLessEqual(rep_8g["decision"]["observed"]["short_probe_p95_ms"], 100.0)
            self.assertGreaterEqual(rep_8g["decision"]["observed"]["cache_hit_ratio_pct"], 95.0)
            self.assertIn("建議維持", rep_8g["aq_draft_markdown"])
            self.assertEqual(mws.scan_redaction(json.dumps(rep_8g)), [])

            # 2c4g crosses memory cliff (< 95% cache hit) -> UPGRADE_4C16G even without CPU!
            rep_4g = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c4g")
            self.assertEqual(rep_4g["decision"]["recommendation"], "UPGRADE_4C16G")
            self.assertLess(rep_4g["decision"]["observed"]["cache_hit_ratio_pct"], 95.0)

            # Single-domain dir (missing market) -> NEVER KEEP_2C8G
            single_dir = tdp / "single_domain"
            single_dir.mkdir()
            _write_synthetic_bench_dir(single_dir, include_market=False)
            rep_single = mws.analyze_offline_bench_dir(single_dir, target_spec="2c8g", cpu_utilization_pct=30.0)
            self.assertEqual(rep_single["decision"]["recommendation"], "PENDING_BENCH_DOMAINS")
            self.assertNotIn("建議維持", rep_single["aq_draft_markdown"])

            out_json = tdp / "ws.json"
            out_md = tdp / "ws.md"
            rc = mws.main(
                [
                    "--offline-bench-dir",
                    str(bench_dir),
                    "--target-spec",
                    "2c8g",
                    "--cpu-pct",
                    "32.5",
                    "--out-json",
                    str(out_json),
                    "--out-md",
                    str(out_md),
                ]
            )
            self.assertEqual(rc, 0)
            self.assertTrue(out_json.is_file() and out_md.is_file())
            self.assertIn("db-custom-2-8192", out_md.read_text(encoding="utf-8"))

    def test_n2_monitoring_api_v3_replay_window_and_sustained_cpu_rules(self) -> None:
        """N2: Ignore out-of-window import spikes & in-window single spikes; trigger on >=3m >80% or avg >80%."""
        t0 = dt.datetime(2026, 12, 18, 6, 0, 0, tzinfo=dt.timezone.utc)
        w_start = t0 + dt.timedelta(minutes=10)
        w_end = t0 + dt.timedelta(minutes=15)

        # Case A: 95% import spike BEFORE window + single 90% spike INSIDE window -> NO upgrade!
        pts_single_spike = [
            (t0 + dt.timedelta(minutes=5), 95.0),   # outside window (import!)
            (t0 + dt.timedelta(minutes=10), 40.0),
            (t0 + dt.timedelta(minutes=11), 90.0),  # single-minute spike inside window
            (t0 + dt.timedelta(minutes=12), 40.0),
            (t0 + dt.timedelta(minutes=13), 40.0),
            (t0 + dt.timedelta(minutes=14), 40.0),
            (t0 + dt.timedelta(minutes=20), 99.0),  # outside window (after!)
        ]
        sum_a = mws.summarize_cpu_points(pts_single_spike, window_start=w_start, window_end=w_end)
        self.assertEqual(sum_a["point_count"], 5)
        self.assertEqual(sum_a["cpu_avg_pct"], 50.0)
        self.assertEqual(sum_a["cpu_sustained_consecutive_max"], 1)
        self.assertEqual(sum_a["cpu_max_pct"], 90.0)
        self.assertFalse(sum_a["sustained_breach"])
        dec_a = mws.evaluate_spec_decision(
            short_probe_p95_ms=20.0,
            cache_hit_ratio_pct=99.0,
            cpu_utilization_pct=sum_a["cpu_avg_pct"],
            cpu_sustained_consecutive_max=sum_a["cpu_sustained_consecutive_max"],
            cpu_max_pct=sum_a["cpu_max_pct"],
            cpu_window_start_utc=sum_a["window_start_utc"],
            cpu_window_end_utc=sum_a["window_end_utc"],
        )
        self.assertEqual(dec_a["recommendation"], "KEEP_2C8G")
        aq_a = mws.render_aq_draft({"target_spec": "2c8g", "decision": dec_a})
        self.assertIn("2026-12-18T06:10:00Z ~ 2026-12-18T06:15:00Z", aq_a)
        self.assertIn("max=90.00% (reference only)", aq_a)
        self.assertIn("最長連續 >80%＝1 分鐘", aq_a)

        # Case B: 3 consecutive points > 80% inside window (even though avg <= 80%) -> UPGRADE_4C16G!
        pts_3m = [
            (t0 + dt.timedelta(minutes=10), 40.0),
            (t0 + dt.timedelta(minutes=11), 82.0),
            (t0 + dt.timedelta(minutes=12), 85.0),
            (t0 + dt.timedelta(minutes=13), 81.0),
            (t0 + dt.timedelta(minutes=14), 40.0),
        ]
        sum_b = mws.summarize_cpu_points(pts_3m, window_start=w_start, window_end=w_end)
        self.assertEqual(sum_b["cpu_sustained_consecutive_max"], 3)
        self.assertTrue(sum_b["sustained_breach"])
        dec_b = mws.evaluate_spec_decision(
            short_probe_p95_ms=20.0,
            cache_hit_ratio_pct=99.0,
            cpu_utilization_pct=sum_b["cpu_avg_pct"],
            cpu_sustained_consecutive_max=sum_b["cpu_sustained_consecutive_max"],
            cpu_max_pct=sum_b["cpu_max_pct"],
        )
        self.assertEqual(dec_b["recommendation"], "UPGRADE_4C16G")

        # Case C: avg > 80% inside window (even with consecutive_max < 3) -> UPGRADE_4C16G!
        pts_avg = [
            (t0 + dt.timedelta(minutes=10), 86.0),
            (t0 + dt.timedelta(minutes=11), 79.0),
            (t0 + dt.timedelta(minutes=12), 86.0),
            (t0 + dt.timedelta(minutes=13), 79.0),
            (t0 + dt.timedelta(minutes=14), 86.0),
        ]
        sum_c = mws.summarize_cpu_points(pts_avg, window_start=w_start, window_end=w_end)
        self.assertGreater(sum_c["cpu_avg_pct"], 80.0)
        self.assertEqual(sum_c["cpu_sustained_consecutive_max"], 1)
        self.assertTrue(sum_c["sustained_breach"])

        # Case D: Live HTTP REST query locks interval.startTime/endTime to replay window & sorts reverse points
        recorded: list[dict] = []

        class _MonHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                recorded.append({"path": self.path, "auth": self.headers.get("Authorization")})
                # Return points newest-first (as Cloud Monitoring API does) including one out-of-window spike
                payload = {
                    "timeSeries": [
                        {
                            "points": [
                                {"interval": {"endTime": "2026-12-18T06:14:00Z"}, "value": {"doubleValue": 0.40}},
                                {"interval": {"endTime": "2026-12-18T06:13:00Z"}, "value": {"doubleValue": 0.90}},
                                {"interval": {"endTime": "2026-12-18T06:12:00Z"}, "value": {"doubleValue": 0.40}},
                                {"interval": {"endTime": "2026-12-18T06:05:00Z"}, "value": {"doubleValue": 0.98}},
                            ]
                        }
                    ]
                }
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), _MonHandler)
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            stats = mws._fetch_cloud_monitoring_cpu_stats(
                "fake-proj-1",
                "stockvision-pg-formal",
                window_start=w_start,
                window_end=w_end,
                access_token="mock-bearer-val",
                api_base=f"http://127.0.0.1:{server.server_port}",
            )
            self.assertIsNotNone(stats)
            assert stats is not None
            self.assertEqual(stats["point_count"], 3)  # 06:05Z import spike filtered out!
            self.assertEqual(stats["cpu_avg_pct"], 56.67)
            self.assertEqual(stats["cpu_sustained_consecutive_max"], 1)
            self.assertEqual(stats["cpu_max_pct"], 90.0)
            self.assertFalse(stats["sustained_breach"])
            qs = urllib.parse.parse_qs(urllib.parse.urlsplit(recorded[0]["path"]).query)
            self.assertEqual(qs["interval.startTime"], ["2026-12-18T06:10:00Z"])
            self.assertEqual(qs["interval.endTime"], ["2026-12-18T06:15:00Z"])
            self.assertEqual(qs["aggregation.alignmentPeriod"], ["60s"])
            self.assertEqual(recorded[0]["auth"], "Bearer mock-bearer-val")
        finally:
            server.shutdown()
            server.server_close()

    def test_n2_collect_live_working_set_cpu_wiring_kills_max_and_lookback_mutations(self) -> None:
        """N2': End-to-end collect_live_working_set CPU wiring test (runs offline in CI; kills M_N2a & M_N2c)."""
        t_meas = dt.datetime(2026, 12, 18, 6, 9, 55, tzinfo=dt.timezone.utc)
        t_start = dt.datetime(2026, 12, 18, 6, 10, 0, tzinfo=dt.timezone.utc)
        t_end = dt.datetime(2026, 12, 18, 6, 15, 0, tzinfo=dt.timezone.utc)
        t_done = dt.datetime(2026, 12, 18, 6, 15, 5, tzinfo=dt.timezone.utc)
        clock_seq = iter([t_meas, t_start, t_end, t_done])

        class _FixedDateTime(dt.datetime):
            @classmethod
            def now(cls, tz=None):  # type: ignore[override]
                val = next(clock_seq, t_done)
                return val if tz is None else val.astimezone(tz)

        all_series_pts = [
            # Pre-replay import period (t0 - 20m .. t0 - 5m): 4 consecutive 98% spikes
            (dt.datetime(2026, 12, 18, 5, 50, 0, tzinfo=dt.timezone.utc), 0.98),
            (dt.datetime(2026, 12, 18, 5, 55, 0, tzinfo=dt.timezone.utc), 0.98),
            (dt.datetime(2026, 12, 18, 6, 0, 0, tzinfo=dt.timezone.utc), 0.98),
            (dt.datetime(2026, 12, 18, 6, 5, 0, tzinfo=dt.timezone.utc), 0.98),
            # Replay window [06:10Z, 06:15Z]: 1 single-minute 90% spike + 4 points at 40% (avg=50.0%, consec=1, max=90.0%)
            (dt.datetime(2026, 12, 18, 6, 10, 30, tzinfo=dt.timezone.utc), 0.40),
            (dt.datetime(2026, 12, 18, 6, 11, 30, tzinfo=dt.timezone.utc), 0.90),
            (dt.datetime(2026, 12, 18, 6, 12, 30, tzinfo=dt.timezone.utc), 0.40),
            (dt.datetime(2026, 12, 18, 6, 13, 30, tzinfo=dt.timezone.utc), 0.40),
            (dt.datetime(2026, 12, 18, 6, 14, 30, tzinfo=dt.timezone.utc), 0.40),
        ]
        recorded_qs: list[dict[str, list[str]]] = []

        class _WindowedMonHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                qs = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                recorded_qs.append(qs)
                req_start = mws._parse_utc_iso(qs["interval.startTime"][0])
                req_end = mws._parse_utc_iso(qs["interval.endTime"][0])
                matched = [
                    {
                        "interval": {"endTime": mws._format_utc_iso(ts)},
                        "value": {"doubleValue": val},
                    }
                    for ts, val in reversed(all_series_pts)
                    if req_start <= ts <= req_end
                ]
                raw = json.dumps({"timeSeries": [{"points": matched}]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        statio_calls = {"n": 0}

        class _FakeCursor:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql, params=None):
                self._sql = sql

            def fetchall(self):
                if "pg_total_relation_size" in self._sql:
                    return [("learning", "predictions", 1024 * 1024, 512 * 1024, 512 * 1024)]
                return []

            def fetchone(self):
                if "pg_statio_user_tables" in self._sql:
                    statio_calls["n"] += 1
                    return (1000, 10) if statio_calls["n"] == 1 else (5000, 15)
                return None

        class _FakeConn:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def cursor(self):
                return _FakeCursor()

            def commit(self):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), _WindowedMonHandler)
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            mock_auth_val = "mock-hdr-n2-wiring"
            with mock.patch.object(mws, "_open_pg_connection", return_value=_FakeConn()):
                with mock.patch.object(mws.dt, "datetime", _FixedDateTime):
                    rep = mws.collect_live_working_set(
                        {"host": "127.0.0.1", "dbname": "stockvision"},
                        schemas=("learning", "market"),
                        short_probe_p95_ms=18.5,
                        replay_fn=lambda c: c.commit(),
                        gcp_project="fake-proj-n2",
                        instance_name="stockvision-pg-formal",
                        monitoring_api_base=f"http://127.0.0.1:{server.server_port}",
                        monitoring_token=mock_auth_val,
                    )
        finally:
            server.shutdown()
            server.server_close()

        self.assertEqual(len(recorded_qs), 1)
        req_start_seen = mws._parse_utc_iso(recorded_qs[0]["interval.startTime"][0])
        req_end_seen = mws._parse_utc_iso(recorded_qs[0]["interval.endTime"][0])
        self.assertGreaterEqual(req_start_seen, t_start)
        self.assertEqual(req_start_seen, t_start)
        self.assertEqual(req_end_seen, t_end)

        obs = rep["decision"]["observed"]
        self.assertEqual(obs["cpu_avg_pct"], 50.0)
        self.assertEqual(obs["cpu_utilization_pct"], 50.0)
        self.assertEqual(obs["cpu_max_pct_ref"], 90.0)
        self.assertEqual(obs["cpu_sustained_consecutive_max"], 1)
        self.assertEqual(rep["decision"]["recommendation"], "KEEP_2C8G")
        self.assertEqual(rep["cpu_source"], "cloud_monitoring_api_v3_replay_window")

    def test_n1_search_path_and_dual_domain_aggregation(self) -> None:
        # URI DSN search_path injection (RFC 3986 %20 space encoding required by libpq, never '+')
        uri_sp = mws._with_domain_search_path("post" + "gresql://u:v@127.0.0.1:5432/db?sslmode=require", "market")
        self.assertIn("-c%20search_path%3Dmarket%2Cpublic", uri_sp)
        self.assertNotIn("-c+search_path", uri_sp)
        # Dict conn_spec search_path injection
        dict_sp = mws._with_domain_search_path({"host": "127.0.0.1", "dbname": "db"}, "learning")
        self.assertIn("options='-c search_path=learning,public'", dict_sp)
        # Unsafe schema name rejected
        with self.assertRaises(ValueError):
            mws._with_domain_search_path("host=127.0.0.1", "learning;DROP")

        # Dual-domain aggregation: max probe_short p95, min cache hit, non-short probe caveat
        agg = mws.aggregate_bench_payloads(
            [
                {
                    "domain": "learning",
                    "queries": {
                        "q1": {"rows": 10, "latency": {"p50_ms": 5.0, "p95_ms": 8.0}, "explain_analyze": ["Buffers: shared hit=990 read=10"]},
                    },
                    "collision_test": {"probe_key": "probe_short", "concurrent_short_probe": {"p95_ms": 18.2}},
                },
                {
                    "domain": "market",
                    "queries": {
                        "m1": {"rows": 20, "latency": {"p50_ms": 4.0, "p95_ms": 9.0}, "explain_analyze": ["Buffers: shared hit=960 read=40"]},
                    },
                    "collision_test": {"probe_key": "m2_worker_latest_prices", "concurrent_short_probe": {"p95_ms": 694.23}},
                },
            ]
        )
        self.assertEqual(agg["domains"], ["learning", "market"])
        self.assertEqual(agg["missing_domains"], [])
        self.assertEqual(agg["collision_short_probe_p95_ms"], 18.2)
        self.assertEqual(agg["min_query_cache_hit_pct"], 96.0)
        self.assertTrue(any("non_short_collision_probe_m2_worker_latest_prices" in c for c in agg["caveats"]))

        # When both domains have probe_short, take max
        agg_both = mws.aggregate_bench_payloads(
            [
                {"domain": "learning", "queries": {}, "collision_test": {"probe_key": "probe_short", "concurrent_short_probe": {"p95_ms": 12.0}}},
                {"domain": "market", "queries": {}, "collision_test": {"probe_key": "probe_short", "concurrent_short_probe": {"p95_ms": 27.5}}},
            ]
        )
        self.assertEqual(agg_both["collision_short_probe_p95_ms"], 27.5)

    def test_s2_primary_ip_s3_default_project_and_s8_stale_bench_json(self) -> None:
        # S2: pick PRIMARY ipAddress even when PRIVATE appears at index 0
        def _fake_subproc(cmd, **kwargs):
            if cmd[:4] == ["gcloud", "sql", "instances", "describe"]:
                out = json.dumps(
                    {
                        "ipAddresses": [
                            {"type": "PRIVATE", "ipAddress": "10.10.0.5"},
                            {"type": "PRIMARY", "ipAddress": "198.51.100.22"},
                        ]
                    }
                )
                return mock.Mock(returncode=0, stdout=out, stderr="")
            if cmd[:4] == ["gcloud", "secrets", "versions", "access"]:
                return mock.Mock(returncode=0, stdout="mock-cred-val-99", stderr="")
            if cmd[:3] == ["gcloud", "config", "get-value"]:
                return mock.Mock(returncode=0, stdout="auto-proj-from-gcloud\n", stderr="")
            raise AssertionError(f"unexpected cmd {cmd}")

        with mock.patch.object(mws.subprocess, "run", side_effect=_fake_subproc):
            conn_d, lits = mws._resolve_live_conn_from_secret_manager("inst1", "sec1", "stockvision", "postgres")
            self.assertEqual(conn_d["host"], "198.51.100.22")
            self.assertIn("198.51.100.22", lits)
            self.assertEqual(mws._resolve_default_gcp_project(), "auto-proj-from-gcloud")

        # S8: live --bench-json rejects undated AND stale (12/13) files
        now_utc = dt.datetime(2026, 12, 18, 6, 0, 0, tzinfo=dt.timezone.utc)
        with self.assertRaises(ValueError):
            mws._validate_live_bench_json_freshness({"domain": "learning"}, Path("old.json"), reference_utc=now_utc)
        with self.assertRaises(ValueError):
            mws._validate_live_bench_json_freshness(
                {"domain": "learning", "generated_at_utc": "2026-12-13T08:00:00Z"},
                Path("stale.json"),
                reference_utc=now_utc,
                max_age_minutes=60,
            )
        # Fresh file within window passes
        mws._validate_live_bench_json_freshness(
            {"domain": "learning", "generated_at_utc": "2026-12-18T05:45:00Z"},
            Path("fresh.json"),
            reference_utc=now_utc,
            max_age_minutes=60,
        )

    def test_redaction_guard_and_error_sanitizer(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "out.json"
            fake_dsn = "post" + "gresql://u:p@db.example.invalid:5432/db"
            with self.assertRaises(RuntimeError):
                mws._write_redacted(target, json.dumps({"bad": fake_dsn}))
            self.assertFalse(target.exists())

        san = mws.sanitize_error_text('connection to server at "198.51.100.77", port 5432 failed: dummy_val_99', ("dummy_val_99",))
        self.assertNotIn("198.51.100.77", san)
        self.assertNotIn("dummy_val_99", san)

    def test_f4c_n1_dict_conn_spec_dual_domain_benchmark_script_without_leak(self) -> None:
        """F4c+N1: dict conn_spec replays BOTH learning & market with domain search_path and 0 credential leaks."""
        mock_cred = "mock_bench_cred_99"
        conn_dict = {
            "host": "198.51.100.77",
            "port": 5432,
            "user": "postgres",
            "password": mock_cred,
            "dbname": "stockvision",
            "sslmode": "require",
        }
        conninfo = mws._conn_spec_to_libpq_conninfo(conn_dict)
        self.assertIn("host='198.51.100.77'", conninfo)
        self.assertIn("sslmode='require'", conninfo)

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            seen_log = tdp / "seen_domains.jsonl"
            dummy_bench = tdp / "dummy_bench.py"
            dummy_bench.write_text(
                "import argparse, json, os\n"
                "from pathlib import Path\n"
                "p = argparse.ArgumentParser()\n"
                "p.add_argument('--engine'); p.add_argument('--domain'); p.add_argument('--spec-tag'); p.add_argument('--out-dir', type=Path)\n"
                "a = p.parse_args()\n"
                "dsn = os.environ.get('PG_DSN', '')\n"
                "assert f'search_path={a.domain},public' in dsn, f'missing search_path in {dsn!r}'\n"
                f"with open({str(seen_log)!r}, 'a', encoding='utf-8') as fh:\n"
                "    fh.write(json.dumps({'domain': a.domain}) + '\\n')\n"
                "probe_key = 'probe_short' if a.domain == 'learning' else 'm2_worker_latest_prices'\n"
                "probe_p95 = 12.5 if a.domain == 'learning' else 240.0\n"
                "out = {'domain': a.domain, 'spec_tag': a.spec_tag, 'queries': {'q1': {'rows': 5, 'latency': {'p50_ms': 1.0, 'p95_ms': 2.0}, 'explain_analyze': ['  Buffers: shared hit=100']}}, 'collision_test': {'probe_key': probe_key, 'concurrent_short_probe': {'p95_ms': probe_p95}}}\n"
                "(a.out_dir / f'bench_{a.domain}.json').write_text(json.dumps(out), encoding='utf-8')\n",
                encoding="utf-8",
            )

            statio_calls = {"n": 0}

            class _FakeCursor:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return False

                def execute(self, sql, params=None):
                    self._sql = sql

                def fetchall(self):
                    if "pg_total_relation_size" in self._sql:
                        return [("learning", "predictions", 1024 * 1024, 512 * 1024, 512 * 1024)]
                    return []

                def fetchone(self):
                    if "pg_statio_user_tables" in self._sql:
                        statio_calls["n"] += 1
                        return (1000, 10) if statio_calls["n"] == 1 else (5000, 15)
                    return None

            class _FakeConn:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return False

                def cursor(self):
                    return _FakeCursor()

                def commit(self):
                    pass

            orig_open = mws._open_pg_connection
            mws._open_pg_connection = lambda spec: _FakeConn()
            try:
                rep = mws.collect_live_working_set(
                    conn_dict,
                    schemas=("learning", "market"),
                    benchmark_script=dummy_bench,
                    cpu_utilization_pct=22.0,
                    cpu_source="unit_test",
                )
            finally:
                mws._open_pg_connection = orig_open

            seen = [json.loads(ln)["domain"] for ln in seen_log.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(seen, ["learning", "market"])
            self.assertEqual(statio_calls["n"], 2)  # Exactly 1 BEFORE + 1 AFTER covering BOTH replays!
            self.assertEqual(rep["decision"]["recommendation"], "KEEP_2C8G")
            self.assertEqual(rep["decision"]["observed"]["short_probe_p95_ms"], 12.5)
            self.assertEqual(rep["pg_statio_delta_counts"], {"delta_hit": 4000, "delta_read": 5})
            self.assertTrue(any("m2_worker_latest_prices" in c for c in rep["decision"]["caveats"]))
            dumped = json.dumps(rep, ensure_ascii=False)
            self.assertNotIn(mock_cred, dumped)
            self.assertNotIn("198.51.100.77", dumped)
            self.assertEqual(mws.scan_redaction(dumped, extra_forbidden=(mock_cred, "198.51.100.77")), [])

    def test_live_mode_requires_conn_source(self) -> None:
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


@_live_pg
class TestMeasureWorkingSetLivePG16(unittest.TestCase):
    """Live PG16 tests for F5 & N1 (fail-closed when CLOUDSQL_TEST_PG_DSN is unset)."""

    def test_f5_live_pg16_missing_cpu_never_keep_and_statio_delta_with_dual_bench_json(self) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(
            dsn,
            "CLOUDSQL_TEST_PG_DSN env var is required for live PG16 test (SPEC §3 #5: fail-closed, never skip).",
        )
        import psycopg  # type: ignore

        sch = "s06_mws_live_test"
        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute(f'DROP SCHEMA IF EXISTS "{sch}" CASCADE')
                cur.execute(f'CREATE SCHEMA "{sch}"')
                cur.execute(f'CREATE TABLE "{sch}"."prices_no_toast" (id BIGINT PRIMARY KEY, px DOUBLE PRECISION, vol BIGINT)')
                cur.execute(
                    f'INSERT INTO "{sch}"."prices_no_toast" SELECT g, g * 1.25, g * 10 FROM generate_series(1, 500) g'
                )
                cur.execute(f'ANALYZE "{sch}"."prices_no_toast"')

        try:
            rep_missing = mws.collect_live_working_set(dsn, schemas=(sch,))
            self.assertNotEqual(rep_missing["decision"]["recommendation"], "KEEP_2C8G")
            self.assertIn(rep_missing["decision"]["recommendation"], ("INSUFFICIENT_DATA", "PENDING_P95_AND_CACHE_HIT_AND_CPU"))
            self.assertNotIn("建議維持", rep_missing["aq_draft_markdown"])
            self.assertTrue(rep_missing["schema_sizes"])

            def _replay(c) -> None:
                with c.cursor() as cur:
                    for _ in range(10):
                        cur.execute(f'SELECT SUM(px), SUM(vol) FROM "{sch}"."prices_no_toast"')
                        cur.fetchone()
                c.commit()

            with tempfile.TemporaryDirectory() as td:
                p_learn, p_mkt = _write_synthetic_bench_dir(Path(td), include_market=True)
                assert p_mkt is not None
                # Single domain only -> fail-closed PENDING_BENCH_DOMAINS (never KEEP_2C8G!)
                rep_one_dom = mws.collect_live_working_set(
                    dsn,
                    schemas=(sch,),
                    bench_json_paths=[p_learn],
                    replay_fn=_replay,
                    cpu_utilization_pct=28.0,
                    cpu_source="test_live",
                )
                self.assertEqual(rep_one_dom["decision"]["recommendation"], "PENDING_BENCH_DOMAINS")

                # Missing CPU with both domains + replay -> PENDING_CPU
                rep_no_cpu = mws.collect_live_working_set(
                    dsn, schemas=(sch,), bench_json_paths=[p_learn, p_mkt], replay_fn=_replay
                )
                self.assertEqual(rep_no_cpu["decision"]["recommendation"], "PENDING_CPU")
                self.assertIsNotNone(rep_no_cpu["pg_statio_delta_counts"])
                self.assertGreater(rep_no_cpu["pg_statio_delta_counts"]["delta_hit"], 0)
                self.assertIsNotNone(rep_no_cpu["pg_statio_delta_cache_hit_pct"])

                # All 3 metrics + both domains -> KEEP_2C8G
                rep_full = mws.collect_live_working_set(
                    dsn,
                    schemas=(sch,),
                    bench_json_paths=[p_learn, p_mkt],
                    replay_fn=_replay,
                    cpu_utilization_pct=28.0,
                    cpu_source="test_live",
                )
                self.assertEqual(rep_full["decision"]["recommendation"], "KEEP_2C8G")
                self.assertEqual(rep_full["decision"]["observed"]["short_probe_p95_ms"], 19.04)
                self.assertIsNotNone(rep_full["decision"]["observed"]["cache_hit_ratio_pct"])
                self.assertEqual(rep_full["decision"]["observed"]["cpu_utilization_pct"], 28.0)
        finally:
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{sch}" CASCADE')

    def test_n1_live_pg16_schema_per_domain_dual_replay_search_path_zero_42p01(self) -> None:
        """N1 live PG16 test: learning.* & market.* schema-per-domain replay succeeds with 0 UndefinedTable (42P01)."""
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(dsn, "CLOUDSQL_TEST_PG_DSN env var is required for live PG16 test.")
        import psycopg  # type: ignore

        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
                cur.execute('DROP SCHEMA IF EXISTS "market" CASCADE')
                cur.execute('CREATE SCHEMA "learning"')
                cur.execute('CREATE SCHEMA "market"')
                cur.execute('CREATE TABLE "learning"."predictions" (id BIGINT PRIMARY KEY, score DOUBLE PRECISION)')
                cur.execute('INSERT INTO "learning"."predictions" SELECT g, g * 0.1 FROM generate_series(1, 300) g')
                cur.execute('CREATE TABLE "market"."stock_prices" (id BIGINT PRIMARY KEY, close DOUBLE PRECISION)')
                cur.execute('INSERT INTO "market"."stock_prices" SELECT g, g * 1.5 FROM generate_series(1, 300) g')
                cur.execute('ANALYZE "learning"."predictions"')
                cur.execute('ANALYZE "market"."stock_prices"')

        try:
            with tempfile.TemporaryDirectory(prefix="s06-n1-live-") as td:
                tdp = Path(td)
                # Real psycopg benchmark script using UNQUALIFIED table names (fails with 42P01 without search_path!)
                bench_script = tdp / "live_schema_bench.py"
                bench_script.write_text(
                    "import argparse, json, os, psycopg\n"
                    "from pathlib import Path\n"
                    "p = argparse.ArgumentParser()\n"
                    "p.add_argument('--engine'); p.add_argument('--domain'); p.add_argument('--spec-tag'); p.add_argument('--out-dir', type=Path)\n"
                    "a = p.parse_args()\n"
                    "with psycopg.connect(os.environ['PG_DSN']) as conn:\n"
                    "    with conn.cursor() as cur:\n"
                    "        if a.domain == 'learning':\n"
                    "            for _ in range(5):\n"
                    "                cur.execute('SELECT COUNT(*), SUM(score) FROM predictions')\n"
                    "                cnt = cur.fetchone()[0]\n"
                    "            probe_key, probe_p95 = 'probe_short', 11.2\n"
                    "        else:\n"
                    "            for _ in range(5):\n"
                    "                cur.execute('SELECT COUNT(*), SUM(close) FROM stock_prices')\n"
                    "                cnt = cur.fetchone()[0]\n"
                    "            probe_key, probe_p95 = 'm2_worker_latest_prices', 150.0\n"
                    "    conn.commit()\n"
                    "out = {'domain': a.domain, 'spec_tag': a.spec_tag, 'queries': {'q': {'rows': int(cnt), 'latency': {'p50_ms': 1.0, 'p95_ms': 2.0}, 'explain_analyze': ['  Buffers: shared hit=100']}}, 'collision_test': {'probe_key': probe_key, 'concurrent_short_probe': {'p95_ms': probe_p95}}}\n"
                    "(a.out_dir / f'bench_{a.domain}.json').write_text(json.dumps(out), encoding='utf-8')\n",
                    encoding="utf-8",
                )

                # Dual-domain replay succeeds with 0 42P01 and produces KEEP_2C8G
                rep_both = mws.collect_live_working_set(
                    dsn,
                    schemas=("learning", "market"),
                    benchmark_script=bench_script,
                    cpu_utilization_pct=31.0,
                    cpu_source="live_n1_test",
                )
                self.assertEqual(rep_both["decision"]["recommendation"], "KEEP_2C8G")
                self.assertEqual(rep_both["benchmark_replay"]["domains"], ["learning", "market"])
                self.assertIsNotNone(rep_both["pg_statio_delta_counts"])
                self.assertGreater(rep_both["pg_statio_delta_counts"]["delta_hit"], 0)
                self.assertEqual(rep_both["decision"]["observed"]["short_probe_p95_ms"], 11.2)

                # Missing one domain -> NEVER KEEP_2C8G
                rep_only_learning = mws.collect_live_working_set(
                    dsn,
                    schemas=("learning", "market"),
                    benchmark_script=bench_script,
                    benchmark_domains=("learning",),
                    cpu_utilization_pct=31.0,
                    cpu_source="live_n1_test",
                )
                self.assertEqual(rep_only_learning["decision"]["recommendation"], "PENDING_BENCH_DOMAINS")
        finally:
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute('DROP SCHEMA IF EXISTS "learning" CASCADE')
                    cur.execute('DROP SCHEMA IF EXISTS "market" CASCADE')


if __name__ == "__main__":
    unittest.main(verbosity=2)
