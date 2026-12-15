#!/usr/bin/env python3
"""Offline & live PG16 tests for Card #685 (S0-6 r2) measure_working_set.py."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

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


def _write_synthetic_bench_dir(tdp: Path) -> Path:
    p8 = tdp / "bench_learning_cloudsql_2c8g_opt.json"
    p8.write_text(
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
    return p8


class TestMeasureWorkingSet(unittest.TestCase):
    def test_f5_three_thresholds_and_fail_closed_missing_metrics(self) -> None:
        # All 3 present at exact boundary -> KEEP_2C8G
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

        # F5(e): Missing ANY single metric MUST NOT recommend KEEP_2C8G!
        no_cpu = mws.evaluate_spec_decision(short_probe_p95_ms=19.0, cache_hit_ratio_pct=99.8, cpu_utilization_pct=None)
        self.assertEqual(no_cpu["recommendation"], "PENDING_CPU")
        no_p95 = mws.evaluate_spec_decision(short_probe_p95_ms=None, cache_hit_ratio_pct=99.8, cpu_utilization_pct=35.0)
        self.assertEqual(no_p95["recommendation"], "PENDING_P95")
        no_hit = mws.evaluate_spec_decision(short_probe_p95_ms=19.0, cache_hit_ratio_pct=None, cpu_utilization_pct=35.0)
        self.assertEqual(no_hit["recommendation"], "PENDING_CACHE_HIT")
        none_res = mws.evaluate_spec_decision(short_probe_p95_ms=None, cache_hit_ratio_pct=None, cpu_utilization_pct=None)
        self.assertEqual(none_res["recommendation"], "INSUFFICIENT_DATA")

        # AQ draft for PENDING_CPU must explicitly say 資料不足 and NEVER 建議維持
        aq = mws.render_aq_draft({"target_spec": "2c8g", "decision": no_cpu})
        self.assertIn("資料不足", aq)
        self.assertNotIn("建議維持", aq)

    def test_offline_analysis_requires_cpu_for_keep_and_catches_2c4g_cliff(self) -> None:
        bench_dir = PHASE2_RESULTS_DIR if PHASE2_RESULTS_DIR.is_dir() else None
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            if bench_dir is None:
                _write_synthetic_bench_dir(tdp)
                bench_dir = tdp

            # Without CPU, 2c8g must return PENDING_CPU (fail-closed, never KEEP_2C8G)
            rep_no_cpu = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c8g")
            self.assertEqual(rep_no_cpu["decision"]["recommendation"], "PENDING_CPU")
            self.assertNotIn("建議維持", rep_no_cpu["aq_draft_markdown"])

            # With all 3 metrics supplied, 2c8g -> KEEP_2C8G
            rep_8g = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c8g", cpu_utilization_pct=32.5)
            self.assertEqual(rep_8g["decision"]["recommendation"], "KEEP_2C8G")
            self.assertLessEqual(rep_8g["decision"]["observed"]["short_probe_p95_ms"], 100.0)
            self.assertGreaterEqual(rep_8g["decision"]["observed"]["cache_hit_ratio_pct"], 95.0)
            self.assertIn("建議維持", rep_8g["aq_draft_markdown"])
            self.assertEqual(mws.scan_redaction(json.dumps(rep_8g)), [])

            # 2c4g crosses the memory cliff (< 95% cache hit) -> UPGRADE_4C16G even without CPU!
            rep_4g = mws.analyze_offline_bench_dir(bench_dir, target_spec="2c4g")
            self.assertEqual(rep_4g["decision"]["recommendation"], "UPGRADE_4C16G")
            self.assertLess(rep_4g["decision"]["observed"]["cache_hit_ratio_pct"], 95.0)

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

    def test_f5d_monitoring_api_v3_rest_cpu_lookup(self) -> None:
        recorded: list[dict] = []

        class _MonHandler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                recorded.append({"path": self.path, "auth": self.headers.get("Authorization")})
                payload = {
                    "timeSeries": [
                        {
                            "points": [
                                {"value": {"doubleValue": 0.24}},
                                {"value": {"doubleValue": 0.415}},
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
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            cpu = mws._fetch_cloud_monitoring_cpu_pct(
                "fake-proj-1",
                "stockvision-pg-formal",
                access_token="tok-mon-xyz",
                api_base=f"http://127.0.0.1:{server.server_port}",
            )
            self.assertEqual(cpu, 41.5)
            self.assertEqual(len(recorded), 1)
            self.assertTrue(recorded[0]["path"].startswith("/v3/projects/fake-proj-1/timeSeries?"))
            self.assertEqual(recorded[0]["auth"], "Bearer tok-mon-xyz")
        finally:
            server.shutdown()
            server.server_close()

    def test_redaction_guard_and_error_sanitizer(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "out.json"
            fake_dsn = "post" + "gresql://u:p@db.example.invalid:5432/db"
            with self.assertRaises(RuntimeError):
                mws._write_redacted(target, json.dumps({"bad": fake_dsn}))
            self.assertFalse(target.exists())

        san = mws.sanitize_error_text('connection to server at "198.51.100.77", port 5432 failed: secret_pw', ("secret_pw",))
        self.assertNotIn("198.51.100.77", san)
        self.assertNotIn("secret_pw", san)

    def test_f4c_f5_dict_conn_spec_supports_benchmark_script_without_secret_leak(self) -> None:
        """F4c+F5: dict conn_spec (from --use-secret-manager / --conn-stdin) works with --benchmark-script."""
        secret_pw = "s3cr3t_bench_pw_99"
        conn_dict = {
            "host": "198.51.100.77",
            "port": 5432,
            "user": "postgres",
            "password": secret_pw,
            "dbname": "stockvision",
            "sslmode": "require",
        }
        conninfo = mws._conn_spec_to_libpq_conninfo(conn_dict)
        self.assertIn("host='198.51.100.77'", conninfo)
        self.assertIn(f"password='{secret_pw}'", conninfo)
        self.assertIn("sslmode='require'", conninfo)

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            dummy_bench = tdp / "dummy_bench.py"
            dummy_bench.write_text(
                "import argparse, json, os\n"
                "from pathlib import Path\n"
                "p = argparse.ArgumentParser()\n"
                "p.add_argument('--engine'); p.add_argument('--domain'); p.add_argument('--spec-tag'); p.add_argument('--out-dir', type=Path)\n"
                "a = p.parse_args()\n"
                "assert 'password=' in os.environ.get('PG_DSN', '')\n"
                "out = {'domain': a.domain, 'spec_tag': a.spec_tag, 'queries': {'q1': {'rows': 5, 'latency': {'p50_ms': 1.0, 'p95_ms': 2.0}, 'explain_analyze': ['  Buffers: shared hit=100']}}, 'collision_test': {'probe_key': 'probe_short', 'concurrent_short_probe': {'p95_ms': 12.5}}}\n"
                "(a.out_dir / 'bench_live.json').write_text(json.dumps(out), encoding='utf-8')\n",
                encoding="utf-8",
            )
            payload = mws._run_benchmark_script_live(dummy_bench, pg_dsn_env=conninfo)
            metrics = mws.extract_metrics_from_bench_payload(payload)
            self.assertEqual(metrics["collision_short_probe_p95_ms"], 12.5)
            self.assertEqual(metrics["min_query_cache_hit_pct"], 100.0)
            self.assertNotIn(secret_pw, json.dumps(metrics))

            # Also verify collect_live_working_set accepts dict conn_spec + --benchmark-script end-to-end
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
                    schemas=("learning",),
                    benchmark_script=dummy_bench,
                    cpu_utilization_pct=22.0,
                    cpu_source="unit_test",
                )
            finally:
                mws._open_pg_connection = orig_open

            self.assertEqual(rep["decision"]["recommendation"], "KEEP_2C8G")
            self.assertEqual(rep["decision"]["observed"]["short_probe_p95_ms"], 12.5)
            self.assertEqual(rep["pg_statio_delta_counts"], {"delta_hit": 4000, "delta_read": 5})
            dumped = json.dumps(rep, ensure_ascii=False)
            self.assertNotIn(secret_pw, dumped)
            self.assertNotIn("198.51.100.77", dumped)
            self.assertEqual(mws.scan_redaction(dumped, extra_forbidden=(secret_pw, "198.51.100.77")), [])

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
    """Live PG16 test for F5 (fail-closed when CLOUDSQL_TEST_PG_DSN is unset)."""

    def test_f5_live_pg16_missing_cpu_never_keep_and_statio_delta_with_bench_json(self) -> None:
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
                # Fixed-width table WITHOUT any TOAST table (toast_blks_hit/read = NULL in pg_statio_user_tables!)
                cur.execute(f'CREATE TABLE "{sch}"."prices_no_toast" (id BIGINT PRIMARY KEY, px DOUBLE PRECISION, vol BIGINT)')
                cur.execute(
                    f'INSERT INTO "{sch}"."prices_no_toast" SELECT g, g * 1.25, g * 10 FROM generate_series(1, 500) g'
                )
                cur.execute(f'ANALYZE "{sch}"."prices_no_toast"')

        try:
            # 1. Missing CPU & p95 on live PG -> MUST NEVER return KEEP_2C8G!
            rep_missing = mws.collect_live_working_set(dsn, schemas=(sch,))
            self.assertNotEqual(rep_missing["decision"]["recommendation"], "KEEP_2C8G")
            self.assertIn(rep_missing["decision"]["recommendation"], ("INSUFFICIENT_DATA", "PENDING_P95_AND_CACHE_HIT_AND_CPU"))
            self.assertNotIn("建議維持", rep_missing["aq_draft_markdown"])
            self.assertTrue(rep_missing["schema_sizes"])

            # 2. Replay on fixed-width non-TOAST table: verify per-column COALESCE avoids NULL-poisoning!
            def _replay(c) -> None:
                with c.cursor() as cur:
                    for _ in range(10):
                        cur.execute(f'SELECT SUM(px), SUM(vol) FROM "{sch}"."prices_no_toast"')
                        cur.fetchone()
                c.commit()

            with tempfile.TemporaryDirectory() as td:
                bench_p = _write_synthetic_bench_dir(Path(td))
                # Missing CPU with replay + bench_json -> PENDING_CPU (still NEVER KEEP!)
                rep_no_cpu = mws.collect_live_working_set(
                    dsn, schemas=(sch,), bench_json_path=bench_p, replay_fn=_replay
                )
                self.assertEqual(rep_no_cpu["decision"]["recommendation"], "PENDING_CPU")
                self.assertIsNotNone(rep_no_cpu["pg_statio_delta_counts"])
                self.assertGreater(rep_no_cpu["pg_statio_delta_counts"]["delta_hit"], 0)
                self.assertIsNotNone(rep_no_cpu["pg_statio_delta_cache_hit_pct"])

                # All 3 metrics present -> KEEP_2C8G
                rep_full = mws.collect_live_working_set(
                    dsn,
                    schemas=(sch,),
                    bench_json_path=bench_p,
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
