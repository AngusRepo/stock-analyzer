#!/usr/bin/env python3
"""Offline & real local-wrangler E2E tests for Card #684 (S0-5 r2) export_d1_domain.py."""
from __future__ import annotations

import datetime as dt
import fcntl
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock
from pathlib import Path
from zoneinfo import ZoneInfo

try:
    import pytest  # type: ignore

    _local_wrangler = pytest.mark.local_wrangler
except ImportError:  # pragma: no cover
    def _local_wrangler(obj):  # type: ignore
        return obj

CLOUDSQL_DIR = Path(__file__).resolve().parents[1]
if str(CLOUDSQL_DIR) not in sys.path:
    sys.path.insert(0, str(CLOUDSQL_DIR))

import export_d1_domain as exp  # noqa: E402
import scan_types as st  # noqa: E402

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
        "schema_version": "stockvision-cloudsql-logical-v2",
        "domain": "learning",
        "source": "prod@2026-12-19",
        "captured_at": "2026-12-19T00:00:00Z",
        "sqlite_sequence": [{"name": "events_with_holes", "seq": 100}],
        "tables": [
            {
                "name": "events_with_holes",
                "without_rowid": False,
                "rowid_alias": "id",
                "autoincrement": False,
                "strict": False,
                "columns": [
                    {"name": "id", "decl_type": "INTEGER", "notnull": False, "pk_pos": 1, "collate": None},
                    {"name": "note", "decl_type": "TEXT", "notnull": True, "pk_pos": 0, "collate": None},
                    {"name": "val", "decl_type": "REAL", "notnull": False, "pk_pos": 0, "collate": None},
                    {"name": "big_n", "decl_type": "INTEGER", "notnull": False, "pk_pos": 0, "collate": None},
                    {"name": "raw_blob", "decl_type": "BLOB", "notnull": False, "pk_pos": 0, "collate": None},
                ],
                "checks": [],
            },
            {
                "name": "work_without_rowid",
                "without_rowid": True,
                "rowid_alias": None,
                "autoincrement": False,
                "strict": False,
                "columns": [
                    {"name": "run_id", "decl_type": "TEXT", "notnull": True, "pk_pos": 1, "collate": None},
                    {"name": "seq_no", "decl_type": "INTEGER", "notnull": True, "pk_pos": 2, "collate": None},
                    {"name": "payload", "decl_type": "TEXT", "notnull": False, "pk_pos": 0, "collate": None},
                ],
                "checks": [],
            },
        ],
    }


class TestExportD1DomainUnit(unittest.TestCase):
    def test_shared_lock_contention_exits_5(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lock_p = Path(td) / ".export_d1.lock"
            fh = lock_p.open("a+", encoding="utf-8")
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                with self.assertRaises(exp.LockContentionError) as ctx:
                    with exp.acquire_serial_d1_lock(lock_p):
                        pass
                self.assertEqual(ctx.exception.exit_code, exp.EXIT_LOCK_CONTENTION)
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                fh.close()

    def test_f4_remote_enforces_shared_lock_and_firecuda_out_dir_and_rejects_repo(self) -> None:
        # Remote mode rejects out_dir inside public REPO_ROOT specifically
        with self.assertRaises(ValueError) as ctx_repo:
            exp.validate_output_dir(exp.REPO_ROOT / ".cloudsql-export" / "learning", local_mode=False)
        self.assertIn("public repo", str(ctx_repo.exception))
        # Remote mode rejects /tmp and any non-FireCuda path
        with self.assertRaises(ValueError):
            exp.validate_output_dir(Path("/tmp/s05_bad_out"), local_mode=False)
        # Remote mode rejects overriding the shared SPEC lock path
        with self.assertRaises(ValueError):
            exp.resolve_lock_path(Path("/tmp/custom.lock"), local_mode=False)
        self.assertEqual(exp.resolve_lock_path(None, local_mode=False), exp.SHARED_D1_LOCK_PATH)

    def test_weekend_whitelist_fallthrough_boundaries_and_fresh_json_sunday_proof(self) -> None:
        # Allowed: Saturday 10:00 TW
        ok, _ = exp.check_export_window(now_tw=dt.datetime(2026, 12, 19, 10, 0, tzinfo=TW_TZ))
        self.assertTrue(ok)

        # Blocked: weekday, blocked windows, blocked dates (12/20, 1/2, 1/3)
        for bad_dt in (
            dt.datetime(2026, 12, 18, 10, 0, tzinfo=TW_TZ),  # Friday
            dt.datetime(2026, 12, 19, 3, 0, tzinfo=TW_TZ),   # Sat 03:00 (01:00-07:00 blocked)
            dt.datetime(2026, 12, 19, 14, 30, tzinfo=TW_TZ), # Sat 14:30 (14:00-15:40 blocked)
            dt.datetime(2026, 12, 20, 10, 0, tzinfo=TW_TZ),  # 12/20 blocked
            dt.datetime(2027, 1, 2, 10, 0, tzinfo=TW_TZ),    # 1/2 monthly retrain
            # Suggestion #2 (M2' kill-shot): fall-through times outside blocked windows AND outside whitelist!
            dt.datetime(2026, 12, 19, 8, 0, tzinfo=TW_TZ),   # Sat 08:00 TW
            dt.datetime(2026, 12, 19, 13, 35, tzinfo=TW_TZ), # Sat 13:35 TW
            dt.datetime(2026, 12, 27, 13, 45, tzinfo=TW_TZ), # Sun 13:45 TW
        ):
            ok_b, _ = exp.check_export_window(now_tw=bad_dt)
            self.assertFalse(ok_b, f"Must block {bad_dt}")

        # Sunday 10:00 TW (2026-12-27): blocked without --allow-sunday + fresh JSON PAUSED proof
        sun_dt = dt.datetime(2026, 12, 27, 10, 0, tzinfo=TW_TZ)
        self.assertFalse(exp.check_export_window(now_tw=sun_dt, allow_sunday=False)[0])
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            # Non-JSON "NOT PAUSED" MUST be rejected (Suggestion #3)
            bad_txt = tdp / "not_paused.txt"
            bad_txt.write_text("NOT PAUSED", encoding="utf-8")
            self.assertFalse(exp.check_export_window(now_tw=sun_dt, allow_sunday=True, sunday_drain_proof=bad_txt)[0])

            # Stale (>30 min) PAUSED JSON MUST be rejected (Suggestion #3)
            stale_p = tdp / "stale.json"
            stale_p.write_text('{"state": "PAUSED"}', encoding="utf-8")
            old_t = time.time() - 3600
            os.utime(stale_p, (old_t, old_t))
            self.assertFalse(exp.check_export_window(now_tw=sun_dt, allow_sunday=True, sunday_drain_proof=stale_p)[0])

            # Fresh PAUSED JSON -> ALLOWED
            fresh_p = tdp / "fresh.json"
            fresh_p.write_text('{"state": "PAUSED"}', encoding="utf-8")
            self.assertTrue(exp.check_export_window(now_tw=sun_dt, allow_sunday=True, sunday_drain_proof=fresh_p)[0])

    def test_card_1063_approved_holiday_window_2027_01_01_and_guards(self) -> None:
        """Card #1063: 2027-01-01 09:30-13:30 TW allowed ONLY when all 3 conditions hold:
        (1) in APPROVED_HOLIDAY_WINDOWS, (2) equals current TW date, (3) --allow-holiday-date passed.
        """
        self.assertEqual(exp.APPROVED_HOLIDAY_WINDOWS, frozenset({"2027-01-01"}))

        # Exact boundary checks on 2027-01-01 (Friday, TW holiday) with --allow-holiday-date 2027-01-01
        self.assertFalse(
            exp.check_export_window(
                now_tw=dt.datetime(2027, 1, 1, 9, 29, tzinfo=TW_TZ),
                allow_holiday_date="2027-01-01",
            )[0],
            "2027-01-01 09:29 MUST be rejected",
        )
        ok_start, msg_start = exp.check_export_window(
            now_tw=dt.datetime(2027, 1, 1, 9, 30, tzinfo=TW_TZ),
            allow_holiday_date="2027-01-01",
        )
        self.assertTrue(ok_start, f"2027-01-01 09:30 MUST be allowed, got: {msg_start}")
        ok_end, msg_end = exp.check_export_window(
            now_tw=dt.datetime(2027, 1, 1, 13, 29, tzinfo=TW_TZ),
            allow_holiday_date="2027-01-01",
        )
        self.assertTrue(ok_end, f"2027-01-01 13:29 MUST be allowed, got: {msg_end}")
        self.assertFalse(
            exp.check_export_window(
                now_tw=dt.datetime(2027, 1, 1, 13, 30, tzinfo=TW_TZ),
                allow_holiday_date="2027-01-01",
            )[0],
            "2027-01-01 13:30 MUST be rejected",
        )

        # Without --allow-holiday-date: 2027-01-01 10:00 MUST be rejected as weekday
        self.assertFalse(
            exp.check_export_window(now_tw=dt.datetime(2027, 1, 1, 10, 0, tzinfo=TW_TZ))[0],
            "2027-01-01 without --allow-holiday-date MUST be rejected",
        )

        # Unapproved weekday 2027-01-04: rejected both with 2027-01-04 and with 2027-01-01
        self.assertFalse(
            exp.check_export_window(
                now_tw=dt.datetime(2027, 1, 4, 10, 0, tzinfo=TW_TZ),
                allow_holiday_date="2027-01-04",
            )[0],
            "2027-01-04 with --allow-holiday-date 2027-01-04 MUST be rejected",
        )
        self.assertFalse(
            exp.check_export_window(
                now_tw=dt.datetime(2027, 1, 4, 10, 0, tzinfo=TW_TZ),
                allow_holiday_date="2027-01-01",
            )[0],
            "2027-01-04 with --allow-holiday-date 2027-01-01 (not today!) MUST be rejected",
        )

        # BLOCKED_DATES 2027-01-02 and 2027-01-03 remain blocked EVEN with --allow-holiday-date
        for blocked_dt in (
            dt.datetime(2027, 1, 2, 10, 0, tzinfo=TW_TZ),
            dt.datetime(2027, 1, 3, 10, 0, tzinfo=TW_TZ),
        ):
            for arg in (blocked_dt.date().isoformat(), "2027-01-01"):
                ok_blk, reason_blk = exp.check_export_window(now_tw=blocked_dt, allow_holiday_date=arg)
                self.assertFalse(ok_blk, f"BLOCKED date {blocked_dt} with arg={arg} MUST stay rejected")
                self.assertIn("BLOCKED date", reason_blk)

        # CLI main() forwards --allow-holiday-date to export_domain
        with tempfile.TemporaryDirectory() as td:
            schema_p = Path(td) / "schema.json"
            schema_p.write_text(json.dumps(_sample_logical_schema()), encoding="utf-8")
            with mock.patch.object(exp, "export_domain", return_value={"tables_count": 2, "dry_run_rows_read": 0}) as m_exp:
                rc = exp.main([
                    "--logical-schema", str(schema_p),
                    "--db", "stockvision-learning-db",
                    "--out-dir", td,
                    "--local",
                    "--dry-run",
                    "--allow-holiday-date", "2027-01-01",
                ])
                self.assertEqual(rc, exp.EXIT_OK)
                self.assertEqual(m_exp.call_args.kwargs["allow_holiday_date"], "2027-01-01")

    def test_card_1063_holiday_export_pages_through_and_stops_at_1330(self) -> None:
        """The per-page window re-check must honour --allow-holiday-date too, and still stop at 13:30."""
        lschema = _sample_logical_schema()
        lschema["tables"] = [t for t in lschema["tables"] if not t["without_rowid"]][:1]
        pages = {"n": 0}

        def _q(sql: str):
            if sql.upper().startswith("EXPLAIN"):
                return "", [{"detail": "SEARCH t USING INTEGER PRIMARY KEY (rowid>?)"}], 0
            if "sqlite_sequence" in sql:
                return "", [], 0
            pages["n"] += 1
            return "", ([{"__d1_rowid": pages["n"]}] if pages["n"] <= 2 else []), 1

        def _run(td: str, times: list) -> dict:
            clock = iter(times)
            return exp.export_domain(
                logical_schema=lschema, db_name="x", out_dir=Path(td), exclusions={}, page_size_override=1,
                sleep_sec=0.5, max_rows_read_budget=100, allow_holiday_date="2027-01-01",
                now_fn=lambda: next(clock), query_fn=_q,
            )

        def _at(h: int, m: int) -> dt.datetime:
            return dt.datetime(2027, 1, 1, h, m, tzinfo=TW_TZ)

        with tempfile.TemporaryDirectory() as td, \
                mock.patch.object(exp, "validate_output_dir", side_effect=lambda p, **_: p), \
                mock.patch.object(exp, "SHARED_D1_LOCK_PATH", Path(td) / "lock"), \
                mock.patch.object(exp.time, "sleep"):
            with self.assertRaises(exp.WindowClosedError):  # page 1 committed, 13:30 hits before page 2
                _run(td, [_at(13, 28), _at(13, 29), _at(13, 30)])
            self.assertFalse((Path(td) / "watermarks.json").exists())
            res = _run(td, [_at(10, 0)] * 6)  # resume from the committed page
            self.assertEqual(next(iter(res["tables"].values()))["rows"], 2)

    def test_f2_f3_f7_keyset_sql_scalar_minmax_and_explain_gate_in_loop(self) -> None:
        lschema = _sample_logical_schema()
        ev = lschema["tables"][0]
        wo = lschema["tables"][1]

        # F2: Rowid first page has NO `WHERE rowid > 0` so rowid <= 0 rows are exported!
        sql_ev_p1 = exp.build_keyset_sql(ev, last_rowid=None, limit=100)
        self.assertNotIn("WHERE rowid > 0", sql_ev_p1)
        self.assertIn("ORDER BY rowid ASC LIMIT 100", sql_ev_p1)
        # F7: Explicit column projection preserves ±Inf, >2^53 int, and hex BLOB
        self.assertIn(exp.POS_INF_SENTINEL, sql_ev_p1)
        self.assertIn(exp.BIGINT_PREFIX, sql_ev_p1)
        self.assertIn(exp.HEX_BLOB_PREFIX, sql_ev_p1)

        # F3: Dry-run uses two scalar subqueries (SEARCH x2, NOT SCAN)
        mm_sql = exp.build_dry_run_minmax_sql(ev)
        self.assertIn("(SELECT MIN(rowid) FROM", mm_sql)
        self.assertIn("(SELECT MAX(rowid) FROM", mm_sql)

        # WITHOUT ROWID keyset SQL (table-qualified PK prevents F7 SELECT alias shadowing in ORDER BY!)
        sql1 = exp.build_keyset_sql(wo, last_pk=None, limit=100)
        self.assertIn('ORDER BY "work_without_rowid"."run_id" ASC, "work_without_rowid"."seq_no" ASC LIMIT 100', sql1)
        self.assertNotIn("__d1_rowid", sql1.lower())
        sql2 = exp.build_keyset_sql(wo, last_pk=["run-1", 5], limit=100)
        self.assertIn('("work_without_rowid"."run_id", "work_without_rowid"."seq_no") > (\'run-1\', 5)', sql2)

        # Suggestion #2 (M6 kill-shot): verify_explain_plan runs INSIDE export_domain and aborts on SCAN!
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            def _scan_q(sql: str):
                if sql.startswith("SELECT name, seq FROM sqlite_sequence"):
                    return "[]", [], 0
                if sql.startswith("EXPLAIN"):
                    return "[]", [{"detail": "SCAN events_with_holes"}], 1
                return "[]", [], 0
            with self.assertRaises(exp.ExplainGateError):
                exp.export_domain(
                    logical_schema=lschema,
                    db_name="test-db",
                    out_dir=tdp / "out",
                    exclusions=exp.load_exclusions(None),
                    lock_path=tdp / ".lock",
                    local_mode=True,
                    skip_window_for_local=True,
                    sleep_sec=0.0,
                    selected_tables=["events_with_holes"],
                    query_fn=_scan_q,
                )

    def test_wide_json_broadened_and_remote_requires_budget_and_v2_schema(self) -> None:
        for col_name in ("report_json", "intent_json", "state_json", "payload", "content"):
            tbl = {"name": "t", "without_rowid": False, "columns": [{"name": col_name, "decl_type": "TEXT"}]}
            self.assertEqual(exp.default_page_size_for_table(tbl), 1000, f"{col_name} should be wide (<=1000)")

        # Reject v1 schema without schema_version / autoincrement
        with self.assertRaises(ValueError):
            exp.validate_logical_schema_v2({"domain": "learning", "tables": []})

        # F3: Budget breaker trips in dry-run AND in export loop (exit 6)
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            def _fake_q(sql: str):
                if sql.startswith("SELECT name, seq FROM sqlite_sequence"):
                    return "[]", [], 0
                if sql.startswith("EXPLAIN"):
                    return "[]", [{"detail": "SEARCH events_with_holes USING INTEGER PRIMARY KEY (rowid>?)"}], 1
                return "[]", [{"__d1_rowid": 1, "id": 1, "note": "ok", "val": 1.0, "big_n": 1, "raw_blob": None}], 500
            with self.assertRaises(exp.RowsReadBudgetError):
                exp.export_domain(
                    logical_schema=_sample_logical_schema(),
                    db_name="test-db",
                    out_dir=tdp / "out",
                    exclusions=exp.load_exclusions(None),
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

    def test_r3_f2_incremental_sha256_avoids_per_page_rehash_and_matches_after_resume(self) -> None:
        """F2 (r3): Non-resume multi-page export hashes incrementally (0 full-file rehashes); resume hashes prefix ONCE."""
        lschema = _sample_logical_schema()
        all_rows = [
            {"__d1_rowid": i, "id": i, "note": f"row-{i}", "val": float(i), "big_n": i, "raw_blob": None}
            for i in range(1, 12)
        ]

        def _make_query_fn():
            def _q(sql: str):
                if sql.startswith("SELECT name, seq FROM sqlite_sequence"):
                    return "[]", [], 0
                if sql.startswith("EXPLAIN"):
                    return "[]", [{"detail": "SEARCH events_with_holes USING INTEGER PRIMARY KEY (rowid>?)"}], 1
                if "WHERE rowid >" in sql:
                    cursor = int(sql.split("WHERE rowid >")[1].split("ORDER BY")[0].strip())
                    page = [r for r in all_rows if r["__d1_rowid"] > cursor][:2]
                else:
                    page = all_rows[:2]
                return "[]", page, len(page)
            return _q

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            # 1. Fresh 6-page export: _sha256_file_prefix and _init_hasher_from_file_prefix MUST NOT be called!
            fresh_dir = tdp / "fresh"
            with mock.patch.object(exp, "_sha256_file_prefix", wraps=exp._sha256_file_prefix) as spy_prefix, \
                 mock.patch.object(exp, "_init_hasher_from_file_prefix", wraps=exp._init_hasher_from_file_prefix) as spy_init:
                wm = exp.export_domain(
                    logical_schema=lschema,
                    db_name="test-db",
                    out_dir=fresh_dir,
                    exclusions=exp.load_exclusions(None),
                    lock_path=tdp / ".lock1",
                    local_mode=True,
                    skip_window_for_local=True,
                    sleep_sec=0.0,
                    page_size_override=2,
                    selected_tables=["events_with_holes"],
                    query_fn=_make_query_fn(),
                )
                self.assertEqual(spy_prefix.call_count, 0, "Fresh multi-page export must not re-hash file per page!")
                self.assertEqual(spy_init.call_count, 0, "Fresh export starts from empty hasher without disk prefix read!")
            actual_sha = hashlib.sha256((fresh_dir / "events_with_holes.jsonl").read_bytes()).hexdigest()
            self.assertEqual(wm["tables"]["events_with_holes"]["jsonl_sha256"], actual_sha)
            self.assertEqual(wm["tables"]["events_with_holes"]["rows"], len(all_rows))

            # 2. Interrupt after page 2, append dirty uncommitted bytes, then resume: prefix seeded ONCE, final SHA matches!
            res_dir = tdp / "resume"
            def _stop_page_2(tname: str, page_num: int) -> None:
                if tname == "events_with_holes" and page_num == 2:
                    raise KeyboardInterrupt("stop after page 2")

            with self.assertRaises(KeyboardInterrupt):
                exp.export_domain(
                    logical_schema=lschema,
                    db_name="test-db",
                    out_dir=res_dir,
                    exclusions=exp.load_exclusions(None),
                    lock_path=tdp / ".lock2",
                    local_mode=True,
                    skip_window_for_local=True,
                    sleep_sec=0.0,
                    page_size_override=2,
                    selected_tables=["events_with_holes"],
                    query_fn=_make_query_fn(),
                    on_page_committed=_stop_page_2,
                )
            with (res_dir / "events_with_holes.jsonl").open("ab") as fh:
                fh.write(b'{"__d1_rowid":999,"partial":true')

            with mock.patch.object(exp, "_sha256_file_prefix", wraps=exp._sha256_file_prefix) as spy_prefix2, \
                 mock.patch.object(exp, "_init_hasher_from_file_prefix", wraps=exp._init_hasher_from_file_prefix) as spy_init2:
                wm2 = exp.export_domain(
                    logical_schema=lschema,
                    db_name="test-db",
                    out_dir=res_dir,
                    exclusions=exp.load_exclusions(None),
                    lock_path=tdp / ".lock2",
                    local_mode=True,
                    skip_window_for_local=True,
                    sleep_sec=0.0,
                    page_size_override=2,
                    selected_tables=["events_with_holes"],
                    query_fn=_make_query_fn(),
                )
                self.assertEqual(spy_prefix2.call_count, 0)
                self.assertEqual(spy_init2.call_count, 1, "Resume must read committed prefix ONCE, not per page!")
            res_sha = hashlib.sha256((res_dir / "events_with_holes.jsonl").read_bytes()).hexdigest()
            self.assertEqual(wm2["tables"]["events_with_holes"]["jsonl_sha256"], res_sha)
            self.assertEqual(res_sha, actual_sha)

    def test_r3_s2_sqlite_sequence_ignores_only_no_such_table_and_raises_auth_or_5xx(self) -> None:
        """S2 (r3): Missing sqlite_sequence is ignored; auth/5xx/connection failures MUST raise fail-closed!"""
        lschema = _sample_logical_schema()
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)

            # 1. 'no such table: sqlite_sequence' -> tolerated, export proceeds
            def _q_no_seq(sql: str):
                if sql.startswith("SELECT name, seq FROM sqlite_sequence"):
                    raise exp.ExportError("SQLITE_ERROR: no such table: sqlite_sequence")
                if sql.startswith("EXPLAIN"):
                    return "[]", [{"detail": "SEARCH events_with_holes USING INTEGER PRIMARY KEY (rowid>?)"}], 1
                return "[]", [], 0

            wm = exp.export_domain(
                logical_schema=lschema,
                db_name="test-db",
                out_dir=tdp / "ok_out",
                exclusions=exp.load_exclusions(None),
                lock_path=tdp / ".lock_ok",
                local_mode=True,
                skip_window_for_local=True,
                sleep_sec=0.0,
                selected_tables=["events_with_holes"],
                query_fn=_q_no_seq,
            )
            self.assertEqual(wm["live_sqlite_sequence"], {})

            # 2. Auth / 5xx / connection error on sqlite_sequence -> MUST raise with the exact upstream error!
            for err_msg in ("HTTP 401 Authentication error", "HTTP 500 Internal Server Error", "Connection reset by peer"):
                def _q_fail(sql: str, _msg: str = err_msg):
                    if sql.startswith("SELECT name, seq FROM sqlite_sequence"):
                        raise exp.ExportError(_msg)
                    if sql.startswith("EXPLAIN"):
                        return "[]", [{"detail": "SEARCH events_with_holes USING INTEGER PRIMARY KEY (rowid>?)"}], 1
                    return "[]", [], 0

                with self.assertRaises(exp.ExportError) as ctx_fail:
                    exp.export_domain(
                        logical_schema=lschema,
                        db_name="test-db",
                        out_dir=tdp / f"fail_{abs(hash(err_msg))}",
                        exclusions=exp.load_exclusions(None),
                        lock_path=tdp / f".lock_{abs(hash(err_msg))}",
                        local_mode=True,
                        skip_window_for_local=True,
                        sleep_sec=0.0,
                        selected_tables=["events_with_holes"],
                        query_fn=_q_fail,
                    )
                self.assertIn(err_msg, str(ctx_fail.exception))


@_local_wrangler
class TestExportD1DomainLocalWranglerE2E(unittest.TestCase):
    """Real `wrangler d1 execute --local` E2E: rowid<=0 (F2), zero-SCAN dry-run (F3), F7 Inf/int64/BLOB, SIGINT+SIGKILL."""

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
        # Seed F2 (rowid=-5, rowid=0), holes, 'overloaded' cell, AND F7 (+Inf via 9e999, >2^53 int64, BLOB X'00FF10')
        seed_sql = (
            "CREATE TABLE events_with_holes (id INTEGER PRIMARY KEY, note TEXT NOT NULL, val REAL, big_n INTEGER, raw_blob BLOB);"
            "INSERT INTO events_with_holes (id, note, val, big_n, raw_blob) VALUES "
            "(-5, 'neg_rowid', 1.5, 10, NULL), "
            "(0, 'zero_rowid', 9e999, 9007199254740993, X'00FF10'), "
            "(1, 'row1', -9e999, 20, NULL), "
            "(2, 'row2', 2.5, 30, NULL), "
            "(5, 'D1 DB is overloaded: code: 7500', 3.5, 40, NULL), "
            "(9, 'row9', 4.5, 50, NULL), "
            "(42, 'row42', 6.5, 60, NULL), "
            "(100, 'row100', 7.5, 70, NULL);"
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

    def test_wrangler_local_e2e_f2_rowid_le_zero_f3_dryrun_f7_fidelity_and_sigkill_resume(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cfg, persist_dir, cwd, db_name = self._setup_local_d1(root)
            lschema = _sample_logical_schema()
            schema_path = root / "logical.json"
            schema_path.write_text(json.dumps(lschema), encoding="utf-8")
            excl = exp.load_exclusions(None)
            out_dir = root / "export_out"
            lock_path = root / ".export_d1.lock"

            # 1. F3 Dry-run: scalar MIN/MAX(rowid) -> ZERO `SCAN` in persisted dryrun EXPLAIN!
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
            by_t = {e["table"]: e for e in dry["estimates"]}
            self.assertEqual(by_t["events_with_holes"]["min_rowid"], -5)
            self.assertEqual(by_t["events_with_holes"]["max_rowid"], 100)
            dry_ex_json = json.loads((out_dir / "explain" / "events_with_holes.dryrun.explain.json").read_text(encoding="utf-8"))
            self.assertFalse(
                any("SCAN" in d.upper() and d.strip().upper() != "SCAN CONSTANT ROW" for d in dry_ex_json["details"]),
                dry_ex_json,
            )
            self.assertGreaterEqual(
                sum("SEARCH" in d.upper() for d in dry_ex_json["details"]),
                2,
                dry_ex_json,
            )
            self.assertTrue((out_dir / "explain" / "work_without_rowid.first_page.explain.json").is_file())

            # 2. SIGINT interrupt after page 1, append dirty SIGKILL trailing bytes, real SIGKILL subprocess, then resume!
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

            ev_jsonl = out_dir / "events_with_holes.jsonl"
            with ev_jsonl.open("ab") as fh:
                fh.write(b'{"__d1_rowid":999,"id":999,"note":"PARTIAL_UNCOMMITTED"\n')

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
                    "--page-size",
                    "2",
                    "--sleep-sec",
                    "2.0",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            deadline = time.time() + 20.0
            while time.time() < deadline:
                cur_state = json.loads((out_dir / "export_state.json").read_text(encoding="utf-8"))
                if cur_state["tables"]["events_with_holes"]["rows"] >= 4:
                    break
                time.sleep(0.2)
            os.kill(child.pid, signal.SIGKILL)
            child.wait(timeout=10)

            with ev_jsonl.open("ab") as fh:
                fh.write(b'{"__d1_rowid":998,"truncated_sigkill":true')

            # 3. Final resume to completion -> verify F2 (all 8 rows incl. -5 & 0!), F1 sha256, F7 sentinels!
            wm = exp.export_domain(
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
            self.assertTrue(wm["tables"]["events_with_holes"]["done"])
            self.assertTrue(wm["tables"]["work_without_rowid"]["done"])
            self.assertTrue(wm["tables"]["events_with_holes"]["jsonl_sha256"])

            ev_rows = [json.loads(ln) for ln in ev_jsonl.read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.assertEqual([r["id"] for r in ev_rows], [-5, 0, 1, 2, 5, 9, 42, 100])
            by_id = {r["id"]: r for r in ev_rows}
            self.assertEqual(by_id[0]["val"], exp.POS_INF_SENTINEL)
            self.assertEqual(by_id[1]["val"], exp.NEG_INF_SENTINEL)
            self.assertEqual(by_id[0]["big_n"], f"{exp.BIGINT_PREFIX}9007199254740993")
            self.assertEqual(by_id[0]["raw_blob"], f"{exp.HEX_BLOB_PREFIX}00FF10")
            self.assertEqual(by_id[5]["note"], "D1 DB is overloaded: code: 7500")

            # F7: A8 scan_types catches BOTH ±Inf (count=2) and >2^53 int64 (count=1), and accepts valid hex BLOB!
            a8 = st.scan_jsonl_table(ev_jsonl, lschema["tables"][0])
            self.assertEqual(a8["columns"]["val"]["non_finite_float"]["count"], 2)
            self.assertEqual(a8["columns"]["big_n"]["bigint_beyond_js_safe"]["count"], 1)
            self.assertNotIn("raw_blob", a8["columns"])

            wo_rows = [json.loads(ln) for ln in (out_dir / "work_without_rowid.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]
            self.assertEqual([(r["run_id"], r["seq_no"]) for r in wo_rows], [("run-a", 1), ("run-a", 2), ("run-a", 5), ("run-b", 1), ("run-b", 3), ("run-c", 1), ("run-c", 9)])


if __name__ == "__main__":
    unittest.main(verbosity=2)
