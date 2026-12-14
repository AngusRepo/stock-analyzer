#!/usr/bin/env python3
"""Offline & real local-wrangler E2E tests for Card #684 (S0-5) export_d1_domain.py."""
from __future__ import annotations

import datetime as dt
import fcntl
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from zoneinfo import ZoneInfo

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import export_d1_domain as exp  # noqa: E402

TW_TZ = ZoneInfo("Asia/Taipei")
REPO_ROOT = Path(__file__).resolve().parents[3]


def _resolve_local_wrangler() -> Path:
    env_bin = os.environ.get("WRANGLER_BIN")
    if env_bin:
        return Path(env_bin)
    candidates = [
        REPO_ROOT / "worker" / "node_modules" / ".bin" / "wrangler",
        REPO_ROOT.parents[1] / "stockvision-cloudflare-v12" / "worker" / "node_modules" / ".bin" / "wrangler",
    ]
    for c in candidates:
        if c.exists():
            return c
    which = shutil.which("wrangler")
    return Path(which) if which else candidates[0]


LOCAL_WRANGLER_BIN = _resolve_local_wrangler()


def _sample_logical_schema() -> dict:
    return {
        "domain": "learning",
        "source": "repo@c655b4b6",
        "captured_at": "2026-12-14T00:00:00Z",
        "tables": [
            {
                "name": "events_with_holes",
                "without_rowid": False,
                "rowid_alias": "id",
                "columns": [
                    {"name": "id", "decl_type": "INTEGER", "notnull": True, "default": None, "pk_pos": 1},
                    {"name": "note", "decl_type": "TEXT", "notnull": True, "default": None, "pk_pos": 0},
                    {"name": "val", "decl_type": "REAL", "notnull": False, "default": None, "pk_pos": 0},
                ],
                "uniques": [],
                "checks": [],
                "fks": [],
                "sql": "CREATE TABLE events_with_holes (id INTEGER PRIMARY KEY, note TEXT NOT NULL, val REAL);",
            },
            {
                "name": "work_without_rowid",
                "without_rowid": True,
                "rowid_alias": None,
                "columns": [
                    {"name": "run_id", "decl_type": "TEXT", "notnull": True, "default": None, "pk_pos": 1},
                    {"name": "seq_no", "decl_type": "INTEGER", "notnull": True, "default": None, "pk_pos": 2},
                    {"name": "payload", "decl_type": "TEXT", "notnull": False, "default": None, "pk_pos": 0},
                ],
                "uniques": [],
                "checks": [],
                "fks": [],
                "sql": "CREATE TABLE work_without_rowid (run_id TEXT NOT NULL, seq_no INTEGER NOT NULL, payload TEXT, PRIMARY KEY (run_id, seq_no)) WITHOUT ROWID;",
            },
        ],
        "indexes": [],
        "triggers": [],
        "sqlite_sequence": [],
        "prod_only_objects": [],
        "repo_only_objects": [],
    }


class TestExportD1DomainUnit(unittest.TestCase):
    def test_weekend_whitelist_and_sunday_drain_proof_gate(self) -> None:
        # Weekday -> blocked
        ok, _ = exp.check_export_window(now_tw=dt.datetime(2026, 12, 16, 10, 0, tzinfo=TW_TZ))
        self.assertFalse(ok)
        # Saturday 10:00 TW -> allowed
        ok, _ = exp.check_export_window(now_tw=dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW_TZ))
        self.assertTrue(ok)
        # Saturday 14:30 TW -> blocked
        ok, _ = exp.check_export_window(now_tw=dt.datetime(2026, 12, 19, 14, 30, tzinfo=TW_TZ))
        self.assertFalse(ok)
        # Blocked explicit date 2026-12-20 (#496 drain) -> blocked even with --allow-sunday
        with tempfile.TemporaryDirectory() as td:
            proof = Path(td) / "drain_paused.json"
            proof.write_text(json.dumps({"state": "PAUSED"}), encoding="utf-8")
            ok, msg = exp.check_export_window(
                now_tw=dt.datetime(2026, 12, 20, 10, 0, tzinfo=TW_TZ),
                allow_sunday=True,
                sunday_drain_proof=proof,
            )
            self.assertFalse(ok)
            self.assertIn("2026-12-20", msg)

            # Qualified Sunday 2026-12-27 10:00 TW: blocked without --allow-sunday, blocked without PAUSED, allowed with both
            sun_dt = dt.datetime(2026, 12, 27, 10, 0, tzinfo=TW_TZ)
            ok_no_flag, _ = exp.check_export_window(now_tw=sun_dt, allow_sunday=False)
            self.assertFalse(ok_no_flag)
            ok_no_proof, _ = exp.check_export_window(now_tw=sun_dt, allow_sunday=True, sunday_drain_proof=None)
            self.assertFalse(ok_no_proof)
            bad_proof = Path(td) / "drain_enabled.json"
            bad_proof.write_text(json.dumps({"state": "ENABLED"}), encoding="utf-8")
            ok_bad_proof, _ = exp.check_export_window(now_tw=sun_dt, allow_sunday=True, sunday_drain_proof=bad_proof)
            self.assertFalse(ok_bad_proof)
            ok_good, _ = exp.check_export_window(now_tw=sun_dt, allow_sunday=True, sunday_drain_proof=proof)
            self.assertTrue(ok_good)

    def test_shared_lock_contention_exits_5(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            lock_path = tdp / ".export_d1.lock"
            schema_path = tdp / "schema.json"
            schema_path.write_text(json.dumps(_sample_logical_schema()), encoding="utf-8")

            fh = lock_path.open("a+", encoding="utf-8")
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                rc = exp.main(
                    [
                        "--logical-schema",
                        str(schema_path),
                        "--db",
                        "test-db",
                        "--out-dir",
                        str(tdp / "out"),
                        "--lock-path",
                        str(lock_path),
                        "--local",
                        "--skip-window-for-local",
                        "--dry-run",
                    ]
                )
                self.assertEqual(rc, exp.EXIT_LOCK_CONTENTION)
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                fh.close()

    def test_without_rowid_keyset_sql_and_explain_gate(self) -> None:
        lschema = _sample_logical_schema()
        wo = lschema["tables"][1]
        sql1 = exp.build_keyset_sql(wo, last_pk=None, limit=100)
        self.assertIn('ORDER BY "run_id" ASC, "seq_no" ASC LIMIT 100', sql1)
        self.assertNotIn("__d1_rowid", sql1.lower())
        self.assertNotIn("where rowid", sql1.lower())
        self.assertNotIn("order by rowid", sql1.lower())

        sql2 = exp.build_keyset_sql(wo, last_pk=["r'1", 2], limit=100)
        self.assertIn('("run_id", "seq_no") > (\'r\'\'1\', 2)', sql2)

        # EXPLAIN must verify SEARCH ... USING PRIMARY KEY for WITHOUT ROWID
        ok = exp.verify_explain_plan(wo, [{"detail": "SEARCH work_without_rowid USING PRIMARY KEY (run_id>?)"}])
        self.assertEqual(len(ok), 1)
        with self.assertRaises(exp.ExplainVerificationError):
            exp.verify_explain_plan(wo, [{"detail": "SCAN work_without_rowid"}])
        with self.assertRaises(exp.ExplainVerificationError):
            exp.verify_explain_plan(wo, [{"detail": "SEARCH work_without_rowid USING INDEX idx_other (run_id=?)"}])

    def test_wide_json_page_size_cap_and_exclusions_and_budget_breaker(self) -> None:
        wide_tbl = {
            "name": "predictions",
            "without_rowid": False,
            "columns": [{"name": "id", "decl_type": "INTEGER", "pk_pos": 1}, {"name": "forecast_data", "decl_type": "TEXT", "pk_pos": 0}],
            "checks": ["json_valid(forecast_data)"],
        }
        self.assertEqual(exp.default_page_size_for_table(wide_tbl), 1000)
        with self.assertRaises(ValueError):
            exp.validate_page_size(wide_tbl, 1001)

        excl = exp.load_exclusions(None)
        self.assertTrue(exp.is_table_excluded("core", "stock_analysis_reports", excl))
        self.assertTrue(exp.is_table_excluded("learning", "d1_migrations", excl))
        self.assertFalse(exp.is_table_excluded("learning", "predictions", excl))

        # Rows-read > 2x budget -> exit 6 (RowsReadBudgetError)
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            def _fake_q(sql: str):
                if sql.startswith("EXPLAIN"):
                    return "[]", [{"detail": "SEARCH events_with_holes USING INTEGER PRIMARY KEY (rowid>?)"}], 1
                return "[]", [{"__d1_rowid": 1, "id": 1, "note": "ok", "val": 1.0}], 500
            with self.assertRaises(exp.RowsReadBudgetError):
                exp.export_domain(
                    logical_schema=_sample_logical_schema(),
                    db_name="test-db",
                    out_dir=tdp / "out",
                    exclusions=excl,
                    lock_path=tdp / ".lock",
                    local_mode=True,
                    skip_window_for_local=True,
                    sleep_sec=0.0,
                    max_rows_read_budget=100,
                    selected_tables=["events_with_holes"],
                    query_fn=_fake_q,
                )

    def test_redaction_sanitizes_uuids_and_accounts(self) -> None:
        fake_uuid = "-".join(("11111111", "2222", "3333", "4444", "555555555555"))
        fake_acct = "deadbeef" + "1234567890abcdef" + "12345678"
        fake_msg = f"GET /accounts/{fake_acct}/d1/{fake_uuid} Bearer tok_abc"
        red = exp.sanitize_log_text(fake_msg)
        self.assertNotIn(fake_uuid, red)
        self.assertNotIn("deadbeef", red)
        self.assertNotIn("tok_abc", red)


class TestExportD1DomainLocalWranglerE2E(unittest.TestCase):
    """Real `wrangler d1 execute --local` E2E test: rowid holes, WITHOUT ROWID, 'overloaded' cell, SIGINT & SIGKILL resume."""

    def _setup_local_d1(self, root: Path) -> tuple[Path, Path, Path, str]:
        self.assertTrue(LOCAL_WRANGLER_BIN.exists(), f"Missing local wrangler binary at {LOCAL_WRANGLER_BIN}")
        db_name = "s05_local_e2e_db"
        cfg = root / "wrangler.toml"
        cfg.write_text(
            f'name = "s05-e2e-test"\n'
            f'compatibility_date = "2026-01-01"\n\n'
            f'[[d1_databases]]\n'
            f'binding = "DB"\n'
            f'database_name = "{db_name}"\n'
            f'database_id = "local-only-e2e-test"\n',
            encoding="utf-8",
        )
        persist_dir = root / "d1_state"
        seed_sql = (
            "CREATE TABLE events_with_holes (id INTEGER PRIMARY KEY, note TEXT NOT NULL, val REAL);"
            "INSERT INTO events_with_holes (id, note, val) VALUES "
            "(1, 'row1', 1.5), (2, 'row2', 2.5), (5, 'D1 DB is overloaded: code: 7500', 3.5), "
            "(9, 'row9', 4.5), (10, 'row10', 5.5), (42, 'row42', 6.5), (100, 'row100', 7.5);"
            "CREATE TABLE work_without_rowid (run_id TEXT NOT NULL, seq_no INTEGER NOT NULL, payload TEXT, "
            "PRIMARY KEY (run_id, seq_no)) WITHOUT ROWID;"
            "INSERT INTO work_without_rowid (run_id, seq_no, payload) VALUES "
            "('run-a', 1, 'a1'), ('run-a', 2, 'a2'), ('run-a', 5, 'overloaded payload text'), "
            "('run-b', 1, 'b1'), ('run-b', 3, 'b3'), ('run-c', 1, 'c1'), ('run-c', 9, 'c9');"
        )
        proc = subprocess.run(
            [
                str(LOCAL_WRANGLER_BIN),
                "d1",
                "execute",
                db_name,
                "--local",
                "--persist-to",
                str(persist_dir),
                "--config",
                str(cfg),
                "--command",
                seed_sql,
            ],
            cwd=str(root),
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.assertEqual(proc.returncode, 0, f"Seed local D1 failed:\n{proc.stdout}\n{proc.stderr}")
        return cfg, persist_dir, root, db_name

    def test_wrangler_local_e2e_dryrun_sigint_and_sigkill_resume_zero_dups(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg, persist_dir, cwd, db_name = self._setup_local_d1(root)
            lschema = _sample_logical_schema()
            schema_path = root / "logical.json"
            schema_path.write_text(json.dumps(lschema), encoding="utf-8")
            excl = exp.load_exclusions(None)
            out_dir = root / "export_out"
            lock_path = root / ".export_d1.lock"

            # 1. Dry-run: MIN/MAX(rowid) (no COUNT(*)) + EXPLAIN verified for both rowid & WITHOUT ROWID
            dry = exp.export_domain(
                logical_schema=lschema,
                db_name=db_name,
                out_dir=out_dir,
                exclusions=excl,
                lock_path=lock_path,
                wrangler_cwd=cwd,
                wrangler_bin=str(LOCAL_WRANGLER_BIN),
                config_path=cfg,
                persist_to=persist_dir,
                local_mode=True,
                skip_window_for_local=True,
                dry_run=True,
                sleep_sec=0.0,
                page_size_override=2,
            )
            self.assertEqual(dry["tables_count"], 2)
            by_t = {e["table"]: e for e in dry["estimates"]}
            self.assertEqual(by_t["events_with_holes"]["min_rowid"], 1)
            self.assertEqual(by_t["events_with_holes"]["max_rowid"], 100)
            self.assertTrue(by_t["work_without_rowid"]["without_rowid"])
            self.assertTrue(any("PRIMARY KEY" in ln.upper() for ln in by_t["work_without_rowid"]["explain"]))

            # 2. SIGINT (Ctrl-C) interrupt after page 1 of events_with_holes, then resume
            def _raise_sigint(tname: str, page_num: int) -> None:
                if tname == "events_with_holes" and page_num == 1:
                    raise KeyboardInterrupt("simulated Ctrl-C")

            with self.assertRaises(KeyboardInterrupt):
                exp.export_domain(
                    logical_schema=lschema,
                    db_name=db_name,
                    out_dir=out_dir,
                    exclusions=excl,
                    lock_path=lock_path,
                    wrangler_cwd=cwd,
                    wrangler_bin=str(LOCAL_WRANGLER_BIN),
                    config_path=cfg,
                    persist_to=persist_dir,
                    local_mode=True,
                    skip_window_for_local=True,
                    sleep_sec=0.0,
                    page_size_override=2,
                    on_page_committed=_raise_sigint,
                )

            # 3. Simulate SIGKILL leaving uncommitted trailing bytes in events_with_holes.jsonl
            #    AND kill a real subprocess mid-export with SIGKILL (kill -9)
            ev_jsonl = out_dir / "events_with_holes.jsonl"
            pre_state = json.loads((out_dir / "export_state.json").read_text(encoding="utf-8"))
            self.assertEqual(pre_state["tables"]["events_with_holes"]["rows"], 2)
            # Append simulated partial uncommitted line as if SIGKILL struck right before state commit
            with ev_jsonl.open("ab") as fh:
                fh.write(b'{"__d1_rowid":5,"id":5,"note":"PARTIAL_UNCOMMITTED_LINE"\n')

            # Spawn real child process with sleep_sec=2.0 and send SIGKILL after first page commits
            child = subprocess.Popen(
                [
                    sys.executable,
                    "-B",
                    str(CLOUDSQL_DIR / "export_d1_domain.py"),
                    "--logical-schema",
                    str(schema_path),
                    "--db",
                    db_name,
                    "--out-dir",
                    str(out_dir),
                    "--lock-path",
                    str(lock_path),
                    "--wrangler-cwd",
                    str(cwd),
                    "--wrangler-bin",
                    str(LOCAL_WRANGLER_BIN),
                    "--config",
                    str(cfg),
                    "--persist-to",
                    str(persist_dir),
                    "--local",
                    "--skip-window-for-local",
                    "--sleep-sec",
                    "2.0",
                    "--page-size",
                    "2",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            deadline = time.time() + 20.0
            while time.time() < deadline:
                st_now = json.loads((out_dir / "export_state.json").read_text(encoding="utf-8"))
                if st_now["tables"]["events_with_holes"]["rows"] >= 4:
                    os.kill(child.pid, signal.SIGKILL)
                    break
                if child.poll() is not None:
                    break
                time.sleep(0.15)
            child.wait(timeout=10)

            # 4. Final resume to completion -> MUST have 0 duplicates, 0 omissions, including 'overloaded' cell!
            final_res = exp.export_domain(
                logical_schema=lschema,
                db_name=db_name,
                out_dir=out_dir,
                exclusions=excl,
                lock_path=lock_path,
                wrangler_cwd=cwd,
                wrangler_bin=str(LOCAL_WRANGLER_BIN),
                config_path=cfg,
                persist_to=persist_dir,
                local_mode=True,
                skip_window_for_local=True,
                sleep_sec=0.0,
                page_size_override=2,
            )
            self.assertEqual(final_res["tables_count"], 2)

            ev_rows = [json.loads(ln) for ln in ev_jsonl.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.assertEqual([r["id"] for r in ev_rows], [1, 2, 5, 9, 10, 42, 100])
            self.assertEqual(ev_rows[2]["note"], "D1 DB is overloaded: code: 7500")

            wo_rows = [json.loads(ln) for ln in (out_dir / "work_without_rowid.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.assertEqual(
                [(r["run_id"], r["seq_no"]) for r in wo_rows],
                [("run-a", 1), ("run-a", 2), ("run-a", 5), ("run-b", 1), ("run-b", 3), ("run-c", 1), ("run-c", 9)],
            )

            wm = json.loads((out_dir / "watermarks.json").read_text(encoding="utf-8"))
            self.assertEqual(wm["tables"]["events_with_holes"]["max_rowid"], 100)
            self.assertEqual(wm["tables"]["events_with_holes"]["rows"], 7)
            self.assertEqual(wm["tables"]["work_without_rowid"]["max_pk"], ["run-c", 9])
            self.assertEqual(wm["tables"]["work_without_rowid"]["rows"], 7)


if __name__ == "__main__":
    unittest.main(verbosity=2)
