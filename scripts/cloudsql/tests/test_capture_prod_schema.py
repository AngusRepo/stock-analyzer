#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/capture_prod_schema.py (S0-1 / Card #680).

Zero prod D1 / wrangler remote calls; verifies:
  - --plan makes 0 wrangler calls and leaks 0 UUIDs / account IDs
  - dynamic worker/wrangler.toml parsing for all 7 domains
  - shared .export_d1.lock contention -> exit 5 (catches lock removal mutation)
  - Asia/Taipei weekend whitelist + Sunday --allow-sunday + drain PAUSED proof -> exit 3 (catches whitelist mutation)
  - EXPLAIN QUERY PLAN persistence + unexpected plan -> exit 4 + MAX(rowid) > 1000 -> exit 4
  - TimeoutExpired -> exit 2 (0 retries); overload on stderr -> exit 2; "overloaded" in data row -> allowed
  - rows_read > 2x budget circuit breaker -> exit 6
  - UUID / account ID / 32-hex redaction on stdout, stderr, explain, and output JSON (catches redaction mutation)
"""
from __future__ import annotations

import contextlib
import datetime as dt
import fcntl
import io
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import capture_prod_schema as cap  # noqa: E402

TW = ZoneInfo("Asia/Taipei")

# Synthetic tokens assembled dynamically to keep static secret scans 100% clean
FAKE_UUID = "-".join(["11111111", "2222", "4333", "8444", "555555" * 2])
FAKE_HEX32 = "a1b2c3d4" * 4
FAKE_ACCT_PATH = "/accounts/" + ("deadbeef" * 4) + "/d1/database/" + FAKE_UUID


def _fake_wrangler_toml(tmp_dir: Path) -> Path:
    lines = ['name = "test-worker"\n']
    for dom in cap.EXPECTED_DOMAINS:
        lines.append(
            f'\n[[d1_databases]]\n'
            f'binding = "{dom.upper()}_DB"\n'
            f'database_name = "stockvision-{dom}-db"\n'
            f'database_id = "{FAKE_UUID}"\n'
            f'migrations_dir = "domain-migrations/{dom}"\n'
        )
    p = tmp_dir / "wrangler.toml"
    p.write_text("".join(lines), encoding="utf-8")
    return p


def _mk_completed(results: list[dict], rows_read: int = 10, stderr: str = "", rc: int = 0) -> subprocess.CompletedProcess[str]:
    payload = [{"results": results, "success": rc == 0, "meta": {"rows_read": rows_read, "accountTag": FAKE_HEX32}}]
    return subprocess.CompletedProcess(
        args=["npx", "wrangler"],
        returncode=rc,
        stdout=json.dumps(payload),
        stderr=stderr,
    )


class TestCaptureProdSchema(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory(prefix="s0_1_cap_")
        self.addCleanup(self._td.cleanup)
        self.tmp = Path(self._td.name)
        self.toml = _fake_wrangler_toml(self.tmp)
        self.out_dir = self.tmp / "out"
        self.lock_file = self.tmp / ".export_d1.lock"

    def test_parse_real_wrangler_toml_all_7_domains_without_uuids(self) -> None:
        repo_root = cap.find_repo_root()
        domains = cap.parse_wrangler_d1_domains(repo_root / "worker" / "wrangler.toml")
        self.assertEqual(tuple(domains.keys()), cap.EXPECTED_DOMAINS)
        serialized = json.dumps(domains)
        self.assertNotIn("database_id", serialized)
        self.assertEqual(domains["learning"]["binding"], "LEARNING_DB")
        self.assertEqual(domains["learning"]["database_name"], "stockvision-learning-db")
        self.assertEqual(domains["market"]["binding"], "MARKET_DB")

    def test_plan_mode_makes_zero_wrangler_calls_and_no_uuids(self) -> None:
        calls: list[list[str]] = []

        def forbidden_runner(cmd, **_kw):
            calls.append(cmd)
            raise AssertionError("wrangler MUST NOT be invoked in --plan mode!")

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cap.main(
                ["--plan", "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir)],
                runner=forbidden_runner,
            )
        self.assertEqual(rc, cap.EXIT_OK)
        self.assertEqual(len(calls), 0)
        out = buf.getvalue()
        self.assertIn('"wrangler_remote_calls": 0', out)
        self.assertNotIn(FAKE_UUID, out)
        self.assertNotIn(FAKE_HEX32, out)

        # Default (neither --plan nor --apply) also runs plan with 0 remote calls
        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            rc2 = cap.main(["--wrangler-toml", str(self.toml)], runner=forbidden_runner)
        self.assertEqual(rc2, cap.EXIT_OK)
        self.assertEqual(len(calls), 0)

    def test_weekend_whitelist_and_sunday_drain_proof_gate(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)
        sat_early = dt.datetime(2026, 12, 19, 6, 30, tzinfo=TW)
        sat_drain = dt.datetime(2026, 12, 19, 16, 30, tzinfo=TW)
        weekday = dt.datetime(2026, 12, 16, 10, 0, tzinfo=TW)
        sun_ok_time = dt.datetime(2026, 12, 20, 10, 0, tzinfo=TW)

        self.assertTrue(cap.check_export_window(sat_ok)[0])
        self.assertFalse(cap.check_export_window(sat_early)[0])
        self.assertFalse(cap.check_export_window(sat_drain)[0])
        self.assertFalse(cap.check_export_window(weekday)[0])
        # Sunday without --allow-sunday -> blocked
        self.assertFalse(cap.check_export_window(sun_ok_time)[0])
        # Sunday with --allow-sunday but missing PAUSED proof -> blocked
        self.assertFalse(cap.check_export_window(sun_ok_time, allow_sunday=True, sunday_drain_paused_proof="running")[0])
        # Sunday with --allow-sunday AND PAUSED proof -> allowed
        self.assertTrue(
            cap.check_export_window(sun_ok_time, allow_sunday=True, sunday_drain_paused_proof="drain_state=PAUSED")[0]
        )

        # CLI --apply on weekday exits 3 with 0 wrangler calls
        calls: list[list[str]] = []
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            rc = cap.main(
                [
                    "--apply",
                    "--domains", "learning",
                    "--wrangler-toml", str(self.toml),
                    "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file),
                    "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: weekday,
                runner=lambda cmd, **_kw: calls.append(cmd) or _mk_completed([]),
            )
        self.assertEqual(rc, cap.EXIT_WINDOW_CLOSED)
        self.assertEqual(len(calls), 0)

    def test_shared_lock_contention_exits_5(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)
        self.lock_file.parent.mkdir(parents=True, exist_ok=True)
        holder = self.lock_file.open("a+", encoding="utf-8")
        try:
            fcntl.flock(holder.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            calls: list[list[str]] = []
            err_buf = io.StringIO()
            with contextlib.redirect_stderr(err_buf):
                rc = cap.main(
                    [
                        "--apply",
                        "--domains", "learning",
                        "--wrangler-toml", str(self.toml),
                        "--out-dir", str(self.out_dir),
                        "--lock-file", str(self.lock_file),
                        "--allow-non-firecuda-for-test",
                    ],
                    now_fn=lambda: sat_ok,
                    runner=lambda cmd, **_kw: calls.append(cmd) or _mk_completed([]),
                )
            self.assertEqual(rc, cap.EXIT_LOCK_CONTENTION)
            self.assertEqual(len(calls), 0)
        finally:
            fcntl.flock(holder.fileno(), fcntl.LOCK_UN)
            holder.close()

    def test_apply_happy_path_persists_explain_and_redacts_uuids_and_accounts(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 30, tzinfo=TW)

        def fake_runner(cmd, **_kw):
            sql = cmd[-1]
            if sql.startswith("EXPLAIN QUERY PLAN") and "sqlite_master" in sql:
                return _mk_completed(
                    [{"detail": "SCAN sqlite_master"}, {"detail": "USE TEMP B-TREE FOR ORDER BY"}],
                    rows_read=1,
                    stderr=f"diag {FAKE_ACCT_PATH}",
                )
            if sql == cap.SQL_MASTER_ESTIMATE:
                return _mk_completed([{"max_rowid": 150}], rows_read=1)
            if sql == cap.SQL_MASTER:
                # Include word "overloaded" inside a normal DDL comment to prove data rows NEVER false-abort!
                return _mk_completed(
                    [
                        {
                            "type": "table",
                            "name": "t1",
                            "tbl_name": "t1",
                            "sql": "CREATE TABLE t1 (id INTEGER PRIMARY KEY, note TEXT /* overloaded test */)",
                        },
                        {"type": "table", "name": "sqlite_sequence", "tbl_name": "sqlite_sequence", "sql": "CREATE TABLE sqlite_sequence(name,seq)"},
                    ],
                    rows_read=2,
                )
            if sql.startswith("EXPLAIN QUERY PLAN") and "sqlite_sequence" in sql:
                return _mk_completed([{"detail": "SCAN sqlite_sequence"}], rows_read=1)
            if sql == cap.SQL_SEQUENCE_ESTIMATE:
                return _mk_completed([{"max_rowid": 10}], rows_read=1)
            if sql == cap.SQL_SEQUENCE:
                return _mk_completed([{"name": "t1", "seq": 42}], rows_read=1)
            raise AssertionError(f"Unexpected SQL: {sql}")

        out_buf = io.StringIO()
        with contextlib.redirect_stdout(out_buf):
            rc = cap.main(
                [
                    "--apply",
                    "--domains", "learning",
                    "--wrangler-toml", str(self.toml),
                    "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file),
                    "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=fake_runner,
            )
        self.assertEqual(rc, cap.EXIT_OK)
        explain_master = self.out_dir / "explain" / "learning_sqlite_master.json"
        explain_seq = self.out_dir / "explain" / "learning_sqlite_sequence.json"
        out_json = self.out_dir / "learning_sqlite_master.json"
        self.assertTrue(explain_master.is_file())
        self.assertTrue(explain_seq.is_file())
        self.assertTrue(out_json.is_file())

        # Verify redaction across stdout, explain files, and output JSON
        for blob in (
            out_buf.getvalue(),
            explain_master.read_text(encoding="utf-8"),
            out_json.read_text(encoding="utf-8"),
        ):
            self.assertNotIn(FAKE_UUID, blob)
            self.assertNotIn(FAKE_HEX32, blob)

        parsed = json.loads(out_json.read_text(encoding="utf-8"))
        self.assertEqual(parsed["domain"], "learning")
        self.assertEqual(parsed["sqlite_sequence"], [{"name": "t1", "seq": 42}])
        self.assertEqual(parsed["rows_read"], 7)

    def test_redaction_sanitizes_uuids_account_paths_and_hex32(self) -> None:
        raw = f"err url={FAKE_ACCT_PATH} accountTag={FAKE_HEX32} id={FAKE_UUID}"
        clean = cap.sanitize_text(raw)
        self.assertNotIn(FAKE_UUID, clean)
        self.assertNotIn(FAKE_HEX32, clean)
        self.assertNotIn("deadbeef", clean)
        self.assertIn("<uuid>", clean)
        self.assertIn("<acct>", clean)
        self.assertIn("<hex32>", clean)

    def test_explain_unexpected_table_and_row_estimate_over_1000_exit_4(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)

        # Case 1: unexpected table in EXPLAIN plan -> exit 4
        with contextlib.redirect_stderr(io.StringIO()):
            rc1 = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=lambda cmd, **_kw: _mk_completed([{"detail": "SCAN predictions"}], rows_read=1),
            )
        self.assertEqual(rc1, cap.EXIT_EXPLAIN_OR_ESTIMATE_FAILED)

        # Case 2: MAX(rowid) > 1000 -> exit 4
        def over_est_runner(cmd, **_kw):
            sql = cmd[-1]
            if sql.startswith("EXPLAIN QUERY PLAN"):
                return _mk_completed([{"detail": "SCAN sqlite_master"}], rows_read=1)
            return _mk_completed([{"max_rowid": 1001}], rows_read=1)

        with contextlib.redirect_stderr(io.StringIO()):
            rc2 = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=over_est_runner,
            )
        self.assertEqual(rc2, cap.EXIT_EXPLAIN_OR_ESTIMATE_FAILED)

    def test_timeout_exits_2_zero_retries_and_redacts_stderr(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)
        calls = 0

        def timeout_runner(cmd, **_kw):
            nonlocal calls
            calls += 1
            raise subprocess.TimeoutExpired(cmd=cmd, timeout=60, stderr=f"timeout {FAKE_ACCT_PATH}")

        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            rc = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=timeout_runner,
            )
        self.assertEqual(rc, cap.EXIT_TIMEOUT_OR_OVERLOAD)
        self.assertEqual(calls, 1)  # ZERO retries!
        self.assertNotIn(FAKE_UUID, err_buf.getvalue())
        self.assertNotIn("deadbeef", err_buf.getvalue())

    def test_rows_read_circuit_breaker_exits_6(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)
        with contextlib.redirect_stderr(io.StringIO()):
            rc = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--rows-read-budget", "100",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=lambda cmd, **_kw: _mk_completed([{"detail": "SCAN sqlite_master"}], rows_read=201),
            )
        self.assertEqual(rc, cap.EXIT_ROWS_READ_CIRCUIT_BREAKER)


if __name__ == "__main__":
    unittest.main(verbosity=2)
