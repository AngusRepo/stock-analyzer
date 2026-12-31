#!/usr/bin/env python3
"""Offline unit tests for scripts/cloudsql/capture_prod_schema.py (S0-1 / Card #680, CR r2).

Zero prod D1 / wrangler remote calls; verifies:
  - --plan makes 0 wrangler calls and leaks 0 UUIDs / account IDs
  - dynamic worker/wrangler.toml parsing for all 7 domains
  - F1 atomic staging: mid-run failure leaves 0 final files in out_dir, preserves prior run
    outputs byte-for-byte, and keeps .run-<run_id>.partial/ for forensics
  - F3 rowid capture in SQL_MASTER (ORDER BY rowid)
  - shared .export_d1.lock contention -> exit 5 (catches lock removal mutation)
  - Asia/Taipei weekend whitelist + Sunday --allow-sunday + strict drain PAUSED proof -> exit 3
    (catches whitelist & mid-run window close mutations; rejects "NOT PAUSED" / "unpaused")
  - EXPLAIN QUERY PLAN persistence + unexpected plan -> exit 4 + MAX(rowid) > 1000 -> exit 4
  - TimeoutExpired -> exit 2 (0 retries); overload on stderr -> exit 2 (catches overload mutation);
    "overloaded" in data row -> allowed
  - rows_read > 2x budget circuit breaker -> exit 6 (incl. fallback to len(rows) when meta.rows_read missing)
  - S3 fail-closed DDL redaction check (exit 1 instead of silently rewriting DDL/RAISE text)
  - S7 empty sqlite_master (exit 1) and AUTOINCREMENT without sqlite_sequence (exit 1)
  - UUID / account ID / 32-hex redaction on stdout, stderr, explain, and output JSON (catches redaction mutation)
"""
from __future__ import annotations

import contextlib
import datetime as dt
import fcntl
import io
import json
import math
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


def _mk_completed(
    results: list[dict],
    rows_read: int | None = 10,
    stderr: str = "",
    rc: int = 0,
) -> subprocess.CompletedProcess[str]:
    meta: dict[str, object] = {"accountTag": FAKE_HEX32}
    if rows_read is not None:
        meta["rows_read"] = rows_read
    payload = [{"results": results, "success": rc == 0, "meta": meta}]
    return subprocess.CompletedProcess(
        args=["npx", "wrangler"],
        returncode=rc,
        stdout=json.dumps(payload),
        stderr=stderr,
    )


def _mk_domain_happy_runner(table_sql_by_db: dict[str, str] | None = None):
    def runner(cmd, **_kw):
        db_name = cmd[4]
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
            t_sql = (table_sql_by_db or {}).get(
                db_name,
                "CREATE TABLE t1 (id INTEGER PRIMARY KEY AUTOINCREMENT, note TEXT /* overloaded test */)",
            )
            return _mk_completed(
                [
                    {"rowid": 1, "type": "table", "name": "t1", "tbl_name": "t1", "sql": t_sql},
                    {
                        "rowid": 2,
                        "type": "table",
                        "name": "sqlite_sequence",
                        "tbl_name": "sqlite_sequence",
                        "sql": "CREATE TABLE sqlite_sequence(name,seq)",
                    },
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

    return runner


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

    def test_sql_master_captures_rowid_order_f3(self) -> None:
        self.assertIn("SELECT rowid,", cap.SQL_MASTER)
        self.assertIn("ORDER BY rowid", cap.SQL_MASTER)
        self.assertEqual(cap.DEFAULT_ROWS_READ_BUDGET, 3000)

    def test_default_rows_read_budget_has_headroom_over_current_7_domain_schema(self) -> None:
        """Card #944 (#799 12/22 #4): DEFAULT_ROWS_READ_BUDGET MUST keep >=1.5x headroom over current 7-domain schema."""
        import sqlite3

        repo_root = cap.find_repo_root()
        total_master_rows = 0
        total_autoinc_tables = 0
        for dom in cap.EXPECTED_DOMAINS:
            sql_path = repo_root / "worker" / "domain-schemas" / f"{dom}.sql"
            self.assertTrue(sql_path.is_file(), f"Missing domain schema: {sql_path}")
            con = sqlite3.connect(":memory:")
            try:
                con.executescript(sql_path.read_text(encoding="utf-8"))
                cnt = con.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type IN ('table','index','trigger','view')"
                ).fetchone()[0]
                autoinc = con.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND upper(coalesce(sql,'')) LIKE '%AUTOINCREMENT%'"
                ).fetchone()[0]
            finally:
                con.close()
            # +4 prod system objects per domain (_cf_KV, d1_migrations, sqlite_sequence, sqlite_autoindex_d1_migrations_1)
            total_master_rows += int(cnt) + 4
            total_autoinc_tables += int(autoinc)

        # Conservative per-domain query overhead (EXPLAIN + MAX(rowid) + scan padding; 2026-12-19 observed 87 across 7 domains)
        projected_rows_read = total_master_rows + total_autoinc_tables + (len(cap.EXPECTED_DOMAINS) * 13)
        min_required_budget = math.ceil(projected_rows_read * 1.5)
        self.assertGreaterEqual(
            cap.DEFAULT_ROWS_READ_BUDGET,
            min_required_budget,
            f"DEFAULT_ROWS_READ_BUDGET={cap.DEFAULT_ROWS_READ_BUDGET} lacks >=1.5x headroom over "
            f"projected_rows_read={projected_rows_read} (min required={min_required_budget})",
        )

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
        self.assertIn('"atomic_staging": true', out)
        self.assertNotIn(FAKE_UUID, out)
        self.assertNotIn(FAKE_HEX32, out)

        # Default (neither --plan nor --apply) also runs plan with 0 remote calls
        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            rc2 = cap.main(["--wrangler-toml", str(self.toml)], runner=forbidden_runner)
        self.assertEqual(rc2, cap.EXIT_OK)
        self.assertEqual(len(calls), 0)

    def test_weekend_whitelist_and_strict_sunday_drain_proof_gate(self) -> None:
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
        # Sunday with --allow-sunday but ambiguous/negated proof -> blocked (S4)
        for bad_proof in ("", "running", "NOT PAUSED", "state: NOT PAUSED", "drain_state=UNPAUSED", "not paused yet"):
            self.assertFalse(
                cap.check_export_window(sun_ok_time, allow_sunday=True, sunday_drain_paused_proof=bad_proof)[0],
                f"Expected strict Sunday proof gate to reject {bad_proof!r}",
            )
        # Sunday with --allow-sunday AND strict PAUSED proof -> allowed
        for good_proof in ("state: PAUSED", "drain_state=PAUSED", "drain: paused\n", "header\n  state: PAUSED  \n"):
            self.assertTrue(
                cap.check_export_window(sun_ok_time, allow_sunday=True, sunday_drain_paused_proof=good_proof)[0],
                f"Expected strict Sunday proof gate to accept {good_proof!r}",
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

    def test_midrun_window_close_exits_3(self) -> None:
        """S1: Mid-run clock crossing 13:30 TW MUST abort with exit 3 before next query."""
        times = iter(
            [
                dt.datetime(2026, 12, 19, 13, 29, tzinfo=TW),  # initial main() gate
                dt.datetime(2026, 12, 19, 13, 29, tzinfo=TW),  # EXPLAIN sqlite_master
                dt.datetime(2026, 12, 19, 13, 31, tzinfo=TW),  # estimate -> window closed!
            ]
        )
        base_runner = _mk_domain_happy_runner()
        seen_sqls: list[str] = []

        def tracking_runner(cmd, **kw):
            seen_sqls.append(cmd[-1])
            return base_runner(cmd, **kw)

        with contextlib.redirect_stderr(io.StringIO()):
            rc = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: next(times, dt.datetime(2026, 12, 19, 13, 31, tzinfo=TW)),
                runner=tracking_runner,
            )
        self.assertEqual(rc, cap.EXIT_WINDOW_CLOSED)
        self.assertEqual(len(seen_sqls), 1)  # Stopped after EXPLAIN, never ran estimate/fetch
        self.assertFalse((self.out_dir / "learning_sqlite_master.json").exists())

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
                runner=_mk_domain_happy_runner(),
            )
        self.assertEqual(rc, cap.EXIT_OK)
        explain_master = self.out_dir / "explain" / "learning_sqlite_master.json"
        explain_seq = self.out_dir / "explain" / "learning_sqlite_sequence.json"
        out_json = self.out_dir / "learning_sqlite_master.json"
        summary_json = self.out_dir / "capture_summary.json"
        self.assertTrue(explain_master.is_file())
        self.assertTrue(explain_seq.is_file())
        self.assertTrue(out_json.is_file())
        self.assertTrue(summary_json.is_file())
        # Staging dir cleaned up after atomic promote
        self.assertEqual(list(self.out_dir.glob(".staging-*")), [])

        for blob in (
            out_buf.getvalue(),
            explain_master.read_text(encoding="utf-8"),
            out_json.read_text(encoding="utf-8"),
            summary_json.read_text(encoding="utf-8"),
        ):
            self.assertNotIn(FAKE_UUID, blob)
            self.assertNotIn(FAKE_HEX32, blob)

        parsed = json.loads(out_json.read_text(encoding="utf-8"))
        self.assertEqual(parsed["schema_version"], cap.SCHEMA_VERSION)
        self.assertEqual(parsed["domain"], "learning")
        self.assertEqual(parsed["sqlite_master"][0]["rowid"], 1)
        self.assertEqual(parsed["sqlite_sequence"], [{"name": "t1", "seq": 42}])
        self.assertEqual(parsed["rows_read"], 7)

    def test_f1_atomic_staging_midrun_failure_leaves_zero_final_files(self) -> None:
        """F1: Multi-domain capture failing on domain #2 leaves 0 formal files in out_dir."""
        sat_ok = dt.datetime(2026, 12, 19, 10, 30, tzinfo=TW)
        base_runner = _mk_domain_happy_runner()

        def fail_on_market(cmd, **kw):
            if cmd[4] == "stockvision-market-db":
                raise subprocess.TimeoutExpired(cmd=cmd, timeout=60, stderr="D1 timeout")
            return base_runner(cmd, **kw)

        with contextlib.redirect_stderr(io.StringIO()):
            rc = cap.main(
                [
                    "--apply",
                    "--domains", "learning,market,ops",
                    "--wrangler-toml", str(self.toml),
                    "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file),
                    "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=fail_on_market,
            )
        self.assertEqual(rc, cap.EXIT_TIMEOUT_OR_OVERLOAD)
        # ZERO formal domain JSONs, ZERO capture_summary.json, ZERO final explain JSONs
        self.assertFalse((self.out_dir / "learning_sqlite_master.json").exists())
        self.assertFalse((self.out_dir / "market_sqlite_master.json").exists())
        self.assertFalse((self.out_dir / "ops_sqlite_master.json").exists())
        self.assertFalse((self.out_dir / "capture_summary.json").exists())
        self.assertFalse((self.out_dir / "explain" / "learning_sqlite_master.json").exists())
        # Diagnostic .run-<run_id>.partial/ preserved with learning artifact
        partials = list(self.out_dir.glob(".run-*.partial"))
        self.assertEqual(len(partials), 1)
        self.assertTrue((partials[0] / "learning_sqlite_master.json").is_file())

    def test_f1_atomic_staging_preserves_prior_run_outputs_byte_for_byte(self) -> None:
        """F1: Run 1 succeeds, Run 2 fails mid-way -> Run 1 formal files & summary stay byte-identical."""
        sat_ok = dt.datetime(2026, 12, 19, 10, 30, tzinfo=TW)
        run1_runner = _mk_domain_happy_runner(
            {
                "stockvision-learning-db": "CREATE TABLE t1 (id INTEGER PRIMARY KEY AUTOINCREMENT, v1 TEXT)",
                "stockvision-market-db": "CREATE TABLE m1 (id INTEGER PRIMARY KEY AUTOINCREMENT, v1 TEXT)",
            }
        )
        with contextlib.redirect_stdout(io.StringIO()):
            rc1 = cap.main(
                [
                    "--apply", "--domains", "learning,market",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=run1_runner,
            )
        self.assertEqual(rc1, cap.EXIT_OK)

        snapshot = {
            rel: (self.out_dir / rel).read_bytes()
            for rel in (
                "learning_sqlite_master.json",
                "market_sqlite_master.json",
                "capture_summary.json",
                "explain/learning_sqlite_master.json",
                "explain/market_sqlite_master.json",
            )
        }

        # Run 2 has NEW learning schema (v2) but fails on market with overload -> MUST NOT mix v2 learning with v1 market!
        run2_base = _mk_domain_happy_runner(
            {
                "stockvision-learning-db": "CREATE TABLE t1 (id INTEGER PRIMARY KEY AUTOINCREMENT, v2_NEW TEXT)",
            }
        )

        def run2_fail_market(cmd, **kw):
            if cmd[4] == "stockvision-market-db":
                return _mk_completed([], stderr="Error: D1 DB is overloaded", rc=1)
            return run2_base(cmd, **kw)

        with contextlib.redirect_stderr(io.StringIO()):
            rc2 = cap.main(
                [
                    "--apply", "--domains", "learning,market",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=run2_fail_market,
            )
        self.assertEqual(rc2, cap.EXIT_TIMEOUT_OR_OVERLOAD)
        for rel, before_bytes in snapshot.items():
            self.assertEqual(
                (self.out_dir / rel).read_bytes(),
                before_bytes,
                f"F1 atomic staging violated: {rel} was modified on failed Run 2!",
            )
        self.assertEqual(len(list(self.out_dir.glob(".run-*.partial"))), 1)

    def test_overload_on_stderr_exits_2_zero_retries(self) -> None:
        """S1: Overload token on stderr MUST abort immediately with exit 2 and 0 retries."""
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)
        calls = 0

        def overload_runner(cmd, **_kw):
            nonlocal calls
            calls += 1
            return _mk_completed([], stderr="Error 7500: D1 DB is overloaded", rc=1)

        with contextlib.redirect_stderr(io.StringIO()):
            rc = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=overload_runner,
            )
        self.assertEqual(rc, cap.EXIT_TIMEOUT_OR_OVERLOAD)
        self.assertEqual(calls, 1)

    def test_redaction_sanitizes_uuids_account_paths_and_hex32(self) -> None:
        raw = f"err url={FAKE_ACCT_PATH} accountTag={FAKE_HEX32} id={FAKE_UUID}"
        clean = cap.sanitize_text(raw)
        self.assertNotIn(FAKE_UUID, clean)
        self.assertNotIn(FAKE_HEX32, clean)
        self.assertNotIn("deadbeef", clean)
        self.assertIn("<uuid>", clean)
        self.assertIn("<acct>", clean)
        self.assertIn("<hex32>", clean)

    def test_s3_ddl_redaction_hit_aborts_fail_closed(self) -> None:
        """S3: Never silently rewrite DDL sql; abort exit 1 if redaction would mutate any DDL row."""
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)
        runner = _mk_domain_happy_runner(
            {
                "stockvision-learning-db": (
                    f"CREATE TABLE t_bad (id INTEGER PRIMARY KEY AUTOINCREMENT, "
                    f"note TEXT CHECK (note != '{FAKE_UUID}'))"
                ),
            }
        )
        err_buf = io.StringIO()
        with contextlib.redirect_stderr(err_buf):
            rc = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=runner,
            )
        self.assertEqual(rc, cap.EXIT_ERROR)
        self.assertIn("Refusing to alter DDL text", err_buf.getvalue())
        self.assertFalse((self.out_dir / "learning_sqlite_master.json").exists())

    def test_s7_empty_sqlite_master_and_missing_sqlite_sequence_fail_closed(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)

        # Case 1: Empty sqlite_master -> exit 1
        def empty_master_runner(cmd, **_kw):
            sql = cmd[-1]
            if sql.startswith("EXPLAIN QUERY PLAN"):
                return _mk_completed([{"detail": "SCAN sqlite_master"}], rows_read=1)
            if sql == cap.SQL_MASTER_ESTIMATE:
                return _mk_completed([{"max_rowid": 0}], rows_read=1)
            if sql == cap.SQL_MASTER:
                return _mk_completed([], rows_read=0)
            raise AssertionError(f"Unexpected SQL: {sql}")

        with contextlib.redirect_stderr(io.StringIO()):
            rc1 = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=empty_master_runner,
            )
        self.assertEqual(rc1, cap.EXIT_ERROR)

        # Case 2: AUTOINCREMENT table present but sqlite_sequence missing -> exit 1
        def missing_seq_runner(cmd, **_kw):
            sql = cmd[-1]
            if sql.startswith("EXPLAIN QUERY PLAN"):
                return _mk_completed([{"detail": "SCAN sqlite_master"}], rows_read=1)
            if sql == cap.SQL_MASTER_ESTIMATE:
                return _mk_completed([{"max_rowid": 5}], rows_read=1)
            if sql == cap.SQL_MASTER:
                return _mk_completed(
                    [
                        {
                            "rowid": 1,
                            "type": "table",
                            "name": "t_auto",
                            "tbl_name": "t_auto",
                            "sql": "CREATE TABLE t_auto (id INTEGER PRIMARY KEY AUTOINCREMENT)",
                        }
                    ],
                    rows_read=1,
                )
            raise AssertionError(f"Unexpected SQL: {sql}")

        with contextlib.redirect_stderr(io.StringIO()):
            rc2 = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=missing_seq_runner,
            )
        self.assertEqual(rc2, cap.EXIT_ERROR)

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

    def test_rows_read_circuit_breaker_and_missing_meta_fallback_exit_6(self) -> None:
        sat_ok = dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW)
        # Explicit meta.rows_read > 2x budget -> exit 6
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

        # S2: meta.rows_read missing -> falls back to len(rows) and still trips 2x breaker
        many_rows = [{"detail": "SCAN sqlite_master"}] + [{"detail": "USE TEMP B-TREE"}] * 200
        with contextlib.redirect_stderr(io.StringIO()):
            rc2 = cap.main(
                [
                    "--apply", "--domains", "learning",
                    "--rows-read-budget", "100",
                    "--wrangler-toml", str(self.toml), "--out-dir", str(self.out_dir),
                    "--lock-file", str(self.lock_file), "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: sat_ok,
                runner=lambda cmd, **_kw: _mk_completed(many_rows, rows_read=None),
            )
        self.assertEqual(rc2, cap.EXIT_ROWS_READ_CIRCUIT_BREAKER)

    def test_card1063_holiday_window_gate_and_full_flow_apply_and_midrun_cutoff(self) -> None:
        """Card #1063 / PR #1039 CR r1 SA #2: capture_prod_schema.py --allow-holiday-date
        allows ONLY 2027-01-01 09:30-13:30 TW when matching today, wired at BOTH main()
        entry and capture_domain() _guard_window() per-query checks."""
        # Unit gate checks: boundary times, mismatch, unapproved, blocked 1/2 & 1/3
        self.assertFalse(cap.check_export_window(dt.datetime(2027, 1, 1, 10, 0, tzinfo=TW))[0])
        self.assertFalse(
            cap.check_export_window(dt.datetime(2027, 1, 1, 9, 29, tzinfo=TW), allow_holiday_date="2027-01-01")[0]
        )
        self.assertTrue(
            cap.check_export_window(dt.datetime(2027, 1, 1, 9, 30, tzinfo=TW), allow_holiday_date="2027-01-01")[0]
        )
        self.assertTrue(
            cap.check_export_window(dt.datetime(2027, 1, 1, 13, 29, tzinfo=TW), allow_holiday_date="2027-01-01")[0]
        )
        self.assertFalse(
            cap.check_export_window(dt.datetime(2027, 1, 1, 13, 30, tzinfo=TW), allow_holiday_date="2027-01-01")[0]
        )
        self.assertFalse(
            cap.check_export_window(dt.datetime(2027, 1, 4, 10, 0, tzinfo=TW), allow_holiday_date="2027-01-04")[0]
        )
        self.assertFalse(
            cap.check_export_window(dt.datetime(2027, 1, 4, 10, 0, tzinfo=TW), allow_holiday_date="2027-01-01")[0]
        )
        self.assertFalse(
            cap.check_export_window(dt.datetime(2027, 1, 2, 10, 0, tzinfo=TW), allow_holiday_date="2027-01-02")[0]
        )
        self.assertFalse(
            cap.check_export_window(dt.datetime(2027, 1, 3, 10, 0, tzinfo=TW), allow_holiday_date="2027-01-03")[0]
        )

        # Full-flow --apply on 2027-01-01 10:00 TW with --allow-holiday-date 2027-01-01:
        # exercises BOTH main() entry gate (line 716) AND capture_domain() _guard_window() (line 487)
        # across sqlite_master + sqlite_sequence queries!
        holiday_ok = dt.datetime(2027, 1, 1, 10, 0, tzinfo=TW)
        out_ok = self.tmp / "out_holiday_ok"
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            rc_ok = cap.main(
                [
                    "--apply",
                    "--domains", "learning,market",
                    "--allow-holiday-date", "2027-01-01",
                    "--wrangler-toml", str(self.toml),
                    "--out-dir", str(out_ok),
                    "--lock-file", str(self.lock_file),
                    "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: holiday_ok,
                runner=_mk_domain_happy_runner(),
            )
        self.assertEqual(rc_ok, cap.EXIT_OK)
        self.assertTrue((out_ok / "learning_sqlite_master.json").is_file())
        self.assertTrue((out_ok / "market_sqlite_master.json").is_file())
        self.assertTrue((out_ok / "capture_summary.json").is_file())

        # Full-flow mid-run cutoff at 13:30 TW on 2027-01-01: main() passes at 13:29,
        # first query passes at 13:29, next query inside capture_domain() hits 13:30 -> exit 3,
        # 0 final promoted files!
        out_cutoff = self.tmp / "out_holiday_cutoff"
        clock = iter(
            [
                dt.datetime(2027, 1, 1, 13, 29, tzinfo=TW),  # main() entry gate
                dt.datetime(2027, 1, 1, 13, 29, tzinfo=TW),  # EXPLAIN sqlite_master
                dt.datetime(2027, 1, 1, 13, 30, tzinfo=TW),  # estimate -> window closed!
            ]
        )
        with contextlib.redirect_stderr(io.StringIO()):
            rc_cut = cap.main(
                [
                    "--apply",
                    "--domains", "learning",
                    "--allow-holiday-date", "2027-01-01",
                    "--wrangler-toml", str(self.toml),
                    "--out-dir", str(out_cutoff),
                    "--lock-file", str(self.lock_file),
                    "--allow-non-firecuda-for-test",
                ],
                now_fn=lambda: next(clock),
                runner=_mk_domain_happy_runner(),
            )
        self.assertEqual(rc_cut, cap.EXIT_WINDOW_CLOSED)
        self.assertFalse((out_cutoff / "learning.json").exists())
        self.assertFalse((out_cutoff / "capture_summary.json").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
