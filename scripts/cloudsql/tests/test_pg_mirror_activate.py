#!/usr/bin/env python3
"""Unit & live PG16 tests for Card #790 (S1-6) pg_mirror_activate.py."""
from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

try:
    import pytest  # type: ignore

    _live_pg = pytest.mark.live_pg
except ImportError:  # pragma: no cover
    def _live_pg(obj):  # type: ignore
        return obj

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import gap_reload_learning as grl  # noqa: E402
import pg_mirror_activate as pma  # noqa: E402

ACTIVATE_SCRIPT = CLOUDSQL_DIR / "pg_mirror_activate.py"
PG_SCHEME = "post" + "gresql"
FAKE_SHA = "5b8902aa66ee927c194b3ee43d9b317d508c2097"


def _write_json(path: Path, data: Any) -> Path:
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    return path


def _make_receipt(
    *,
    receipt_type: str = "gap_reload",
    completed_at: str = "2026-12-30T12:00:00Z",
    status: str = "GAP_RELOAD_OK",
    diff_count: int = 0,
    domain: str = "learning",
) -> dict[str, Any]:
    return {
        "schema": grl.RECEIPT_SCHEMA_VERSION,
        "receipt_type": receipt_type,
        "domain": domain,
        "run_id": "run-test-1",
        "completed_at": completed_at,
        "status": status,
        "diff_count": diff_count,
    }


def _fixed_clock(iso: str):
    ts = dt.datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return lambda: ts


class TestPgMirrorActivateOffline(unittest.TestCase):
    def test_docstring_contains_runbook_and_e7_rules(self) -> None:
        doc = pma.__doc__ or ""
        self.assertIn("db:routing:v1:learning", doc)
        self.assertIn("E-7", doc)
        self.assertIn("GCS", doc)
        self.assertIn("manifest.json", doc)
        self.assertIn("dual_write_read_d1", doc)
        self.assertIn("d1_only", doc)
        self.assertIn("gap_reload", doc)
        self.assertIn("reconcile", doc)
        self.assertIn("65", doc)

    def test_parse_routing_value_fail_safe_to_d1_only(self) -> None:
        for bad in (
            None,
            "not-json{",
            [],
            {},
            {"mode": "dual_write_read_pg"},
            {"mode": "pg_only"},
            {"mode": ""},
        ):
            res = pma.parse_routing_value(bad)
            self.assertEqual(res["effective_mode"], pma.MODE_D1_ONLY, f"Failed fail-safe on {bad!r}")
            self.assertFalse(res["valid"])
            self.assertIsNotNone(res["warning"])

        ok = pma.parse_routing_value({"mode": "dual_write_read_d1", "updated_at": "2026-12-30T12:00:00Z", "release_ref": FAKE_SHA})
        self.assertTrue(ok["valid"])
        self.assertEqual(ok["effective_mode"], pma.MODE_DUAL_WRITE)
        self.assertIsNone(ok["warning"])

    def test_enable_refused_without_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    receipt_path=None,
                    ledger=ledger,
                    now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                )
            self.assertIsNone(kv.get_json(pma.ROUTING_KV_KEY))

    def test_enable_refused_on_stale_or_equal_receipt_after_kill_and_allowed_on_fresh_receipt(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")

            # 1. Initial activation (no prior kill) with initial_load_g1_g11 receipt -> ALLOWED
            init_rcpt = _write_json(
                tdp / "init_receipt.json",
                _make_receipt(receipt_type="initial_load_g1_g11", completed_at="2026-12-20T10:00:00Z", status="PASS"),
            )
            res_init = pma.cmd_enable(
                kv=kv,
                release_ref=FAKE_SHA,
                receipt_path=init_rcpt,
                ledger=ledger,
                allow_initial_activation=True,
                now_fn=_fixed_clock("2026-12-30T11:00:00Z"),
            )
            self.assertEqual(res_init["status"], "ENABLE_OK")
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

            # 2. Kill switch at 12:00:00Z -> flips KV to d1_only & records kill timestamp
            kill_res = pma.cmd_kill(
                kv=kv,
                release_ref=FAKE_SHA,
                reason="drill_kill",
                ledger=ledger,
                now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
            )
            self.assertEqual(kill_res["status"], "KILL_OK")
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)
            self.assertIn("E-7", kill_res["e7_action_required"])

            # 3. Attempt enable with receipt BEFORE kill (11:59:59Z) -> REFUSED
            stale_before = _write_json(tdp / "stale_before.json", _make_receipt(completed_at="2026-12-30T11:59:59Z"))
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    receipt_path=stale_before,
                    ledger=ledger,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)

            # 4. Attempt enable with receipt AT EXACT kill timestamp (12:00:00Z) -> REFUSED (must be strictly >)
            stale_equal = _write_json(tdp / "stale_equal.json", _make_receipt(completed_at="2026-12-30T12:00:00Z"))
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    receipt_path=stale_equal,
                    ledger=ledger,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )

            # 5. Attempt enable with --initial-activation after a kill -> REFUSED
            init_after_kill = _write_json(
                tdp / "init_after.json",
                _make_receipt(receipt_type="initial_load_g1_g11", completed_at="2026-12-30T12:05:00Z", status="PASS"),
            )
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    receipt_path=init_after_kill,
                    ledger=ledger,
                    allow_initial_activation=True,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )

            # 6. Attempt enable with non-zero diff_count or failing status or future timestamp -> REFUSED
            for bad_name, bad_payload in (
                ("diff_nonzero", _make_receipt(completed_at="2026-12-30T12:05:00Z", diff_count=1)),
                ("bad_status", _make_receipt(completed_at="2026-12-30T12:05:00Z", status="FAILED")),
                ("wrong_domain", _make_receipt(completed_at="2026-12-30T12:05:00Z", domain="market")),
                ("future_ts", _make_receipt(completed_at="2026-12-30T13:00:00Z")),
            ):
                with self.subTest(bad=bad_name):
                    p = _write_json(tdp / f"{bad_name}.json", bad_payload)
                    with self.assertRaises(pma.ReceiptGateError):
                        pma.cmd_enable(
                            kv=kv,
                            release_ref=FAKE_SHA,
                            receipt_path=p,
                            ledger=ledger,
                            now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                        )

            # 7. Valid post-kill reconcile receipt (12:05:00Z > 12:00:00Z, diff_count=0) -> ALLOWED
            fresh_rec = _write_json(
                tdp / "fresh_reconcile.json",
                _make_receipt(receipt_type="reconcile", completed_at="2026-12-30T12:05:00Z", status="RECONCILED"),
            )
            res_ok = pma.cmd_enable(
                kv=kv,
                release_ref=FAKE_SHA,
                receipt_path=fresh_rec,
                ledger=ledger,
                now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
            )
            self.assertEqual(res_ok["status"], "ENABLE_OK")
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

    def test_enable_uses_kv_d1_only_updated_at_even_without_ledger(self) -> None:
        """Even if ledger file is absent, KV d1_only.updated_at acts as kill floor fail-closed."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            kv.put_json(
                pma.ROUTING_KV_KEY,
                {"mode": "d1_only", "updated_at": "2026-12-30T12:00:00Z", "release_ref": FAKE_SHA},
            )
            stale = _write_json(tdp / "stale.json", _make_receipt(completed_at="2026-12-30T11:50:00Z"))
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    receipt_path=stale,
                    ledger=None,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )

    def test_kill_results_in_zero_mirror_writes_in_simulated_recorder_and_drain(self) -> None:
        """Card #790 acceptance: after kill + drain, 0 mirror writes occur."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")
            fresh = _write_json(tdp / "r.json", _make_receipt(completed_at="2026-12-30T11:00:00Z"))
            pma.cmd_enable(kv=kv, release_ref=FAKE_SHA, receipt_path=fresh, ledger=ledger, now_fn=_fixed_clock("2026-12-30T11:05:00Z"))

            mirror_writes: list[str] = []

            def simulated_d1_write(op_id: str) -> None:
                mode = pma.parse_routing_value(kv.get_json(pma.ROUTING_KV_KEY))["effective_mode"]
                if mode == pma.MODE_DUAL_WRITE:
                    mirror_writes.append(op_id)

            simulated_d1_write("before_kill_1")
            self.assertEqual(len(mirror_writes), 1)

            pma.cmd_kill(kv=kv, release_ref=FAKE_SHA, ledger=ledger, now_fn=_fixed_clock("2026-12-30T12:00:00Z"))
            slept: list[float] = []
            drain_res = pma.cmd_drain(
                kv=kv,
                seconds=65,
                expect_mode=pma.MODE_D1_ONLY,
                is_live_kv=True,
                sleep_fn=lambda s: slept.append(s),
            )
            self.assertEqual(drain_res["status"], "DRAIN_OK")
            self.assertEqual(slept, [65])

            for i in range(5):
                simulated_d1_write(f"after_kill_{i}")
            # Exactly 0 new mirror writes after kill!
            self.assertEqual(mirror_writes, ["before_kill_1"])

            # Live drain rejects < 65s
            with self.assertRaises(pma.ActivateError):
                pma.cmd_drain(kv=kv, seconds=30, expect_mode=pma.MODE_D1_ONLY, is_live_kv=True, sleep_fn=lambda s: None)

    def test_mark_dirty_inserts_spec_outbox_row_and_validates_schema(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            ops = pma.SqliteOpsOutboxAdapter(tdp / "ops.sqlite")
            logical = {
                "schema_version": "stockvision-cloudsql-logical-v2",
                "domain": "learning",
                "source": "prod@20261220",
                "tables": [
                    {
                        "name": "predictions",
                        "without_rowid": False,
                        "rowid_alias": "id",
                        "autoincrement": True,
                        "columns": [{"name": "id", "decl_type": "INTEGER", "pk_pos": 1, "notnull": True}],
                    }
                ],
                "sqlite_sequence": [],
            }
            res = pma.cmd_mark_dirty(
                ops_outbox=ops,
                tables=["predictions"],
                window="2026-12-20..2026-12-30",
                logical_schema=logical,
                now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
            )
            self.assertEqual(res["status"], "MARK_DIRTY_OK")
            row = ops.get_row(res["flush_id"])
            self.assertIsNotNone(row)
            assert row is not None
            self.assertEqual(row["domain"], "learning")
            self.assertEqual(row["kind"], "table_dirty")
            self.assertEqual(row["state"], "pending")
            self.assertEqual(json.loads(row["tables_json"]), ["predictions"])
            self.assertEqual(ops.count_pending(), 1)

            # Reject unknown table when logical schema is supplied
            with self.assertRaises(pma.ActivateError):
                pma.cmd_mark_dirty(ops_outbox=ops, tables=["nonexistent_tbl"], logical_schema=logical)
            # Reject SQL-injection-like table identifier
            with self.assertRaises(pma.ActivateError):
                pma.cmd_mark_dirty(ops_outbox=ops, tables=["predictions; DROP TABLE x"])

    def test_canary_hmac_signature_format_and_secret_hygiene(self) -> None:
        key = "test-hmac-sentinel-key-9f3"
        body = b'{"flush_id":"canary-1","entries":[]}'
        ts = 1767096000
        sig = pma.sign_pg_mirror_request(key, ts, "canary-1", body)
        expected_hex = hmac.new(
            key.encode("utf-8"),
            f"v1\n{ts}\ncanary-1\n{hashlib.sha256(body).hexdigest()}".encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        self.assertEqual(sig, f"v1={expected_hex}")

        # Canary must reject remote non-verify-ca PG DSN before sending any HTTP request
        with tempfile.TemporaryDirectory() as td:
            kv = pma.FileKVStore(Path(td) / "kv.json")
            kv.put_json(pma.ROUTING_KV_KEY, {"mode": "dual_write_read_d1", "updated_at": "2026-12-30T12:00:00Z", "release_ref": FAKE_SHA})
            bad_remote_dsn = f"{PG_SCHEME}://u:placeholder@198.51.100.50:5432/stockvision?sslmode=require"
            with self.assertRaises(grl.DsnSecurityError):
                pma.cmd_canary(kv=kv, pg_dsn=bad_remote_dsn, apply_url="http://127.0.0.1:9/apply", hmac_key=key)

    def test_cli_exit_codes_for_receipt_gate_and_subcommands(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv_file = tdp / "kv.json"
            state_file = tdp / "ledger.json"
            ops_file = tdp / "ops.sqlite"

            # 1. enable with NO receipt -> exit != 0
            p_no = subprocess.run(
                [sys.executable, str(ACTIVATE_SCRIPT), "enable", "--kv-file", str(kv_file), "--state-file", str(state_file), "--release-ref", FAKE_SHA],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(p_no.returncode, 0)
            self.assertIn("ACTIVATE_FAILED", p_no.stderr)

            # 2. kill -> exit 0
            p_kill = subprocess.run(
                [sys.executable, str(ACTIVATE_SCRIPT), "kill", "--kv-file", str(kv_file), "--state-file", str(state_file), "--release-ref", FAKE_SHA],
                capture_output=True,
                text=True,
            )
            self.assertEqual(p_kill.returncode, 0, p_kill.stderr)

            # 3. enable with stale receipt (older than kill) -> exit != 0
            stale = _write_json(tdp / "stale.json", _make_receipt(completed_at="2020-01-01T00:00:00Z"))
            p_stale = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "enable",
                    "--kv-file",
                    str(kv_file),
                    "--state-file",
                    str(state_file),
                    "--release-ref",
                    FAKE_SHA,
                    "--receipt",
                    str(stale),
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(p_stale.returncode, 0)
            self.assertIn("Stale receipt", p_stale.stderr)

            # 4. enable with fresh receipt (now + 5s) -> exit 0
            fresh_ts = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=5)).isoformat(timespec="seconds").replace("+00:00", "Z")
            fresh = _write_json(tdp / "fresh.json", _make_receipt(completed_at=fresh_ts))
            p_ok = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "enable",
                    "--kv-file",
                    str(kv_file),
                    "--state-file",
                    str(state_file),
                    "--release-ref",
                    FAKE_SHA,
                    "--receipt",
                    str(fresh),
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(p_ok.returncode, 0, p_ok.stderr)
            self.assertIn("ENABLE_OK", p_ok.stdout)

            # 5. readback --expect-mode dual_write_read_d1 -> exit 0
            p_rb = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "readback",
                    "--kv-file",
                    str(kv_file),
                    "--expect-mode",
                    "dual_write_read_d1",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(p_rb.returncode, 0, p_rb.stderr)

            # 6. mark-dirty -> exit 0
            p_md = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "mark-dirty",
                    "--ops-sqlite",
                    str(ops_file),
                    "--table",
                    "predictions,strategy_decision_log",
                    "--window",
                    "2026-12-30",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(p_md.returncode, 0, p_md.stderr)
            self.assertIn("MARK_DIRTY_OK", p_md.stdout)


@_live_pg
class TestPgMirrorActivateLivePG16(unittest.TestCase):
    """Live PG16 activation + canary + kill + PG receipt gate tests (fail-closed if CLOUDSQL_TEST_PG_DSN unset)."""

    def test_live_pg_canary_http_hmac_kill_and_pg_receipt_gate(self) -> None:
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(
            dsn,
            "CLOUDSQL_TEST_PG_DSN env var is required for live PG16 test (fail-closed, never skip).",
        )
        import psycopg  # type: ignore

        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                cur.execute("CREATE SCHEMA sv_mirror")
                cur.execute(
                    """
                    CREATE TABLE sv_mirror.applied_flush_v1 (
                      flush_id TEXT PRIMARY KEY,
                      source TEXT NOT NULL,
                      entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
                      d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
                      pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
                      mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
                      applied_at TEXT NOT NULL
                    )
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE sv_mirror.parity_runs_v1 (
                      run_id TEXT NOT NULL,
                      run_date TEXT NOT NULL,
                      table_name TEXT NOT NULL,
                      level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                      metrics_json TEXT NOT NULL,
                      diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                      status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                      PRIMARY KEY (run_id, table_name, level)
                    )
                    """
                )

        hmac_secret = "__SENTINEL_HMAC_KEY_9F3__"
        received_headers: list[dict[str, str]] = []

        class _CanaryHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                sig = self.headers.get("X-PG-Mirror-Sig", "")
                ts_s = self.headers.get("X-PG-Mirror-Ts", "")
                fid = self.headers.get("X-PG-Mirror-Flush-Id", "")
                received_headers.append({"sig": sig, "ts": ts_s, "flush_id": fid})
                expected = pma.sign_pg_mirror_request(hmac_secret, int(ts_s), fid, raw)
                if not hmac.compare_digest(sig, expected):
                    self.send_response(401)
                    self.end_headers()
                    return
                with psycopg.connect(dsn) as c:
                    with c.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO sv_mirror.applied_flush_v1
                              (flush_id, source, entry_count, d1_changes, pg_changes, mismatch_count, applied_at)
                            VALUES (%s, 'canary', 0, 0, 0, 0, %s)
                            """,
                            (fid, pma.utc_now_iso()),
                        )
                    c.commit()
                resp = json.dumps({"status": "applied", "error_class": None}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), _CanaryHandler)
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with tempfile.TemporaryDirectory() as td:
                tdp = Path(td)
                kv = pma.FileKVStore(tdp / "kv.json")
                ops = pma.SqliteOpsOutboxAdapter(tdp / "ops.sqlite")
                ops.ensure_schema()

                init_rcpt = _write_json(
                    tdp / "init.json",
                    _make_receipt(receipt_type="initial_load_g1_g11", completed_at="2026-12-20T10:00:00Z", status="PASS"),
                )
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    receipt_path=init_rcpt,
                    allow_initial_activation=True,
                    now_fn=_fixed_clock("2026-12-30T11:00:00Z"),
                )

                # Run signed HTTP canary against local server + live PG16 + local SQLite ops outbox
                can_res = pma.cmd_canary(
                    kv=kv,
                    pg_dsn=dsn,
                    ops_outbox=ops,
                    apply_url=f"http://127.0.0.1:{server.server_port}/internal/pg-mirror/learning/apply",
                    hmac_key=hmac_secret,
                    require_zero_total_pending=True,
                    now_fn=_fixed_clock("2026-12-30T11:02:00Z"),
                )
                self.assertEqual(can_res["status"], "CANARY_OK")
                self.assertEqual(can_res["applied_flush_count"], 1)
                self.assertEqual(can_res["canary_outbox_rows"], 0)
                self.assertEqual(can_res["ops_outbox_pending"], 0)
                self.assertNotIn(hmac_secret, json.dumps(can_res))

                # Kill and record in PG parity_runs_v1
                kill_res = pma.cmd_kill(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    pg_dsn=dsn,
                    now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                )
                self.assertTrue(kill_res["recorded_in_pg"])

                # Drain checks 0 new mirror flushes in PG
                drain_res = pma.cmd_drain(
                    kv=kv,
                    seconds=0,
                    expect_mode=pma.MODE_D1_ONLY,
                    pg_dsn=dsn,
                )
                self.assertEqual(drain_res["mirror_flushes_during_drain"], 0)

                # Re-enable via PG receipt MUST fail because no post-kill gap_reload/reconcile exists in PG
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        pg_dsn=dsn,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

                # Insert post-kill gap_reload receipt in PG sv_mirror.parity_runs_v1 -> enable succeeds!
                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO sv_mirror.parity_runs_v1
                              (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                            VALUES ('gap-reload-post-kill', '2026-12-30', '__gap_reload__', 'weekly', %s, 0, 'ok')
                            """,
                            (json.dumps({"receipt_type": "gap_reload", "completed_at": "2026-12-30T12:05:00Z"}),),
                        )
                    conn.commit()

                en_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    pg_dsn=dsn,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
                self.assertEqual(en_res["status"], "ENABLE_OK")
                self.assertEqual(en_res["receipt_verified"]["receipt_type"], "gap_reload")
        finally:
            server.shutdown()
            server.server_close()
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
