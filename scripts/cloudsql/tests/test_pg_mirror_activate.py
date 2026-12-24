#!/usr/bin/env python3
"""Unit & live PG16 tests for Card #790 (S1-6 r2) pg_mirror_activate.py."""
from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
import hashlib
import hmac
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import types
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Sequence
from unittest import mock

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
SAMPLE_TABLES = ["audit_notes", "predictions", "strategy_flags"]


def _sample_logical_schema() -> dict[str, Any]:
    return {
        "schema_version": "stockvision-cloudsql-logical-v2",
        "domain": "learning",
        "source": "prod@20261220",
        "tables": [
            {
                "name": t,
                "without_rowid": False,
                "rowid_alias": "id",
                "autoincrement": False,
                "columns": [{"name": "id", "decl_type": "INTEGER", "pk_pos": 1, "notnull": True}],
            }
            for t in SAMPLE_TABLES
        ],
        "sqlite_sequence": [],
    }


def _write_json(path: Path, data: Any) -> Path:
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    return path


_UNSET: Any = object()


def _make_receipt(
    *,
    receipt_type: str = "gap_reload",
    started_at: Any = _UNSET,
    completed_at: str = "2026-12-30T12:00:00Z",
    status: str = "GAP_RELOAD_OK",
    diff_count: int = 0,
    domain: str = "learning",
    tables_reloaded: list[str] | None = None,
    run_id: str = "run-test-1",
) -> dict[str, Any]:
    tbls = list(SAMPLE_TABLES) if tables_reloaded is None else list(tables_reloaded)
    if started_at is _UNSET:
        try:
            comp_dt = dt.datetime.fromisoformat(completed_at.replace("Z", "+00:00"))
            resolved_started: str | None = (comp_dt - dt.timedelta(seconds=60)).isoformat().replace("+00:00", "Z")
        except Exception:
            resolved_started = completed_at
    else:
        resolved_started = started_at
    rec: dict[str, Any] = {
        "schema": grl.RECEIPT_SCHEMA_VERSION,
        "receipt_type": receipt_type,
        "domain": domain,
        "run_id": run_id,
        "completed_at": completed_at,
        "status": status,
        "diff_count": diff_count,
        "tables_reloaded": tbls,
        "tables_sha256": grl.compute_tables_sha256(tbls),
    }
    if resolved_started is not None:
        rec["started_at"] = resolved_started
    return rec


def _fixed_clock(iso: str):
    ts = dt.datetime.fromisoformat(iso.replace("Z", "+00:00"))
    return lambda: ts


@dataclass
class _FakeOutboxEntry:
    flush_id: str
    domain: str
    source: str
    kind: str
    tables: list[str]
    entry_count: int
    error_class: str
    created_at: str
    keys: list[dict[str, Any]] | None = None
    payload_parts: int = 0
    payload_mac: str | None = None
    state: str = "pending"
    attempts: int = 0
    last_attempt_at: str | None = None
    resolved_at: str | None = None
    malformed_reason: str | None = None


class _FakeOutboxStore:
    """In-memory test double matching `#748` `pg_mirror.outbox.OutboxStore` protocol."""

    def __init__(self) -> None:
        self.entries: dict[str, _FakeOutboxEntry] = {}
        self._headers = self.entries

    def list_weekend_reload(
        self,
        *,
        created_before: str | None = None,
        limit: int = 500,
    ) -> list[_FakeOutboxEntry]:
        out = [
            e
            for e in self.entries.values()
            if e.state in ("dirty_recorded", "pending")
            and e.error_class == "needs_weekend_reload"
            and (created_before is None or e.created_at < created_before)
        ]
        out.sort(key=lambda e: (e.created_at, e.flush_id))
        return out[:limit]

    def put(self, entry: Any, parts: Sequence[str] = ()) -> bool:
        fid = str(getattr(entry, "flush_id"))
        if fid in self.entries:
            return False
        self.entries[fid] = _FakeOutboxEntry(
            flush_id=fid,
            domain=str(getattr(entry, "domain", "learning")),
            source=str(getattr(entry, "source", "")),
            kind=str(getattr(entry, "kind", "table_dirty")),
            tables=list(getattr(entry, "tables", []) or []),
            keys=list(getattr(entry, "keys")) if getattr(entry, "keys", None) is not None else None,
            entry_count=int(getattr(entry, "entry_count", 1)),
            payload_parts=int(getattr(entry, "payload_parts", len(parts))),
            payload_mac=getattr(entry, "payload_mac", None),
            error_class=str(getattr(entry, "error_class", "")),
            state=str(getattr(entry, "state", "pending")),
            attempts=int(getattr(entry, "attempts", 0)),
            created_at=str(getattr(entry, "created_at", "")),
        )
        return True

    def get(self, flush_id: str) -> _FakeOutboxEntry | None:
        return self.entries.get(flush_id)

    def list_pending(self, limit: int = 100, *, kind: str | None = None) -> list[_FakeOutboxEntry]:
        out = [
            e for e in self.entries.values() if e.state == "pending" and (kind is None or e.kind == kind)
        ]
        out.sort(key=lambda e: (e.created_at, e.flush_id))
        return out[:limit]

    def count_pending(self) -> int:
        return sum(1 for e in self.entries.values() if e.state == "pending")

    def mark(
        self,
        flush_id: str,
        *,
        state: str | None = None,
        error_class: str | None = None,
        attempts: int | None = None,
        last_attempt_at: str | None = None,
        resolved_at: str | None = None,
        delete_parts: bool = False,
    ) -> bool:
        e = self.entries.get(flush_id)
        if e is None:
            return False
        if state is not None:
            e.state = state
        if resolved_at is not None:
            e.resolved_at = resolved_at
        return True


def _mock_pg_enable_patches(
    *,
    pg_kill: dt.datetime | None = None,
    pg_receipt: dict[str, Any] | None = None,
    pg_receipts_map: dict[str, dict[str, Any]] | None = None,
    pg_applied_count: int = 0,
    pg_kill_count: int = 0,
    non_canary_applied_count: int | None = None,
    has_prior_enable_in_pg: bool = False,
    pending_reconcile_queue: int = 0,
    needs_weekend_reconcile_queue: int = 0,
    active_reload_pending: dict[str, Any] | None = None,
):
    """Context manager stacking PG mocks for offline cmd_enable unit tests."""
    from contextlib import ExitStack

    pending_box = {"val": active_reload_pending}
    eff_non_canary = pg_applied_count if non_canary_applied_count is None else non_canary_applied_count

    def _clear_pending(*_args: Any, **_kwargs: Any) -> str:
        pending_box["val"] = None
        return "post-kill-cleared-mock"

    stack = ExitStack()
    stack.enter_context(
        mock.patch.object(
            pma,
            "_pg_check_no_lingering_capture_triggers",
            return_value={"lingering_capture_triggers": 0, "lingering_capture_functions": 0},
        )
    )
    stack.enter_context(
        mock.patch.object(
            pma,
            "_pg_query_receipt_and_kill_history",
            return_value=(pg_kill, pg_receipt, pg_receipts_map or {}, pg_applied_count, pg_kill_count),
        )
    )
    stack.enter_context(
        mock.patch.object(
            pma,
            "_pg_query_prior_activation_signals",
            return_value={
                "non_canary_applied_count": eff_non_canary,
                "has_prior_enable_in_pg": has_prior_enable_in_pg,
            },
        )
    )
    stack.enter_context(
        mock.patch.object(pma, "_pg_record_enable_event", return_value=True)
    )
    stack.enter_context(
        mock.patch.object(pma, "_pg_record_kill_event", return_value=True)
    )
    stack.enter_context(
        mock.patch.object(pma, "_pg_count_pending_reconcile_queue", return_value=pending_reconcile_queue)
    )
    stack.enter_context(
        mock.patch.object(
            pma,
            "_pg_count_needs_weekend_reconcile_queue",
            return_value=needs_weekend_reconcile_queue,
        )
    )
    stack.enter_context(
        mock.patch.object(pma, "_pg_query_active_reload_pending", side_effect=lambda *_a, **_kw: pending_box["val"])
    )
    stack.enter_context(
        mock.patch.object(pma, "_pg_record_reload_pending", return_value="post-kill-pending-mock")
    )
    stack.enter_context(
        mock.patch.object(pma, "_pg_clear_reload_pending", side_effect=_clear_pending)
    )
    return stack


def _fake_s13_mac_module() -> types.ModuleType:
    """Stub mirroring S1-3 `ml-controller/pg_mirror/mac.py` signature for offline F8 tests."""
    mod = types.ModuleType("pg_mirror.mac")
    mod.SIG_HEADER = "X-PG-Mirror-Sig"  # type: ignore[attr-defined]
    mod.TS_HEADER = "X-PG-Mirror-Ts"  # type: ignore[attr-defined]
    mod.FLUSH_ID_HEADER = "X-PG-Mirror-Flush-Id"  # type: ignore[attr-defined]

    def sign_request(key: bytes | str, *, ts: int | str, flush_id: str, body: bytes) -> str:
        kb = key.strip().encode("utf-8") if isinstance(key, str) else key.strip()
        msg = f"v1\n{str(ts).strip()}\n{flush_id}\n{hashlib.sha256(body).hexdigest()}".encode("utf-8")
        return "v1=" + hmac.new(kb, msg, hashlib.sha256).hexdigest()

    mod.sign_request = sign_request  # type: ignore[attr-defined]
    return mod


class TestPgMirrorActivateOffline(unittest.TestCase):
    def test_docstring_contains_runbook_and_e7_rules(self) -> None:
        doc = pma.__doc__ or ""
        for token in (
            "db:routing:v1:learning",
            "E-7",
            "GCS",
            "manifest.json",
            "dual_write_read_d1",
            "d1_only",
            "gap_reload",
            "reconcile",
            "65",
            # SPEC 12/23 Appendix #9 & 12/23 補三 #3 (r8 F1/S1/S2): manual same-day diff unblock runbook
            "sv_mirror.parity_runs_v1",
            "pg_mirror:parity:state:<mode>:<YYYY-MM-DD>",
            "pg_mirror:parity:state:daily:<YYYY-MM-DD>",
            "pg_mirror:parity:state:weekly:<YYYY-MM-DD>",
            "pg_mirror:parity:v1:<mode>",
            "pg_mirror:parity:v1:daily",
            "pg_mirror:parity:v1:weekly",
            "left(table_name, 2) <> '__'",
            "left(table_name, 2) = '__'",
            "next weekly run",
            # SPEC 12/23 補三 #1-#2 (r8 F2): 260s Worker-to-controller timeout + unexpected empty tables rule
            "260 s",
            "/internal/pg-mirror/learning/parity",
            "error_class=timeout",
            "[pg_mirror.parity] run_complete",
            "unexpected_vacuous=",
            "metrics_json::jsonb->>'parity_status' = 'vacuous'",
            "metrics_json::jsonb->>'vacuous_reason' = 'window_empty_both_sides'",
            "MUST NOT",
            "1/6",
            # CR r6 S1 operational rule
            "NEVER delete `db:routing:v1:learning`",
        ):
            self.assertIn(token, doc)
        # r8 F1: NEVER allow unescaped SQL `LIKE '__%'` wildcard bug in runbook SQL or notes!
        self.assertNotIn("LIKE '__%'", doc)
        self.assertNotIn("NOT LIKE '__%'", doc)
        # r8 F2: Controller logs print `unexpected_vacuous=<N>`, NEVER `unexpected_vacuous_tables`!
        self.assertNotIn("`unexpected_vacuous_tables` in controller logs", doc)

    def test_cr_r6_s1_deleted_or_unknown_kv_after_prior_activation_requires_post_kill(self) -> None:
        """CR r6 S1: Deleted routing KV key or unknown/corrupt KV value after prior activation MUST be
        treated as implicit kill (direct `enable` & `--initial-activation` refused; `--post-kill` succeeds
        and backfills `__kill_switch__`)."""
        local_dsn = f"{PG_SCHEME}://u:p@127.0.0.1:5432/stockvision"
        lschema = _sample_logical_schema()
        cases: list[tuple[str, Any, str | None]] = [
            ("deleted_key", None, None),
            ("unknown_mode_off", {"mode": "off"}, None),
            (
                "unknown_mode_with_valid_ts",
                {"mode": "off", "updated_at": "2026-12-30T11:50:00Z"},
                "2026-12-30T11:50:00Z",
            ),
            ("unknown_mode_with_bogus_ts", {"mode": "off", "updated_at": "not-a-timestamp"}, None),
            ("stage2_mode_pg_only", {"mode": "pg_only"}, None),
            ("corrupt_json_string", "not-json{", None),
            ("empty_object", {}, None),
        ]
        for case_name, kv_val, expected_ts in cases:
            with self.subTest(case=case_name):
                with tempfile.TemporaryDirectory() as td:
                    tdp = Path(td)
                    kv = pma.FileKVStore(tdp / "kv.json")
                    if kv_val is not None:
                        kv.put_json(pma.ROUTING_KV_KEY, kv_val)  # type: ignore[arg-type]
                    rcpt_obj = _make_receipt(
                        started_at="2026-12-30T11:55:00Z",
                        completed_at="2026-12-30T11:58:00Z",
                        run_id=f"gap-s1-{case_name}",
                    )
                    rcpt_p = _write_json(tdp / "rcpt.json", rcpt_obj)

                    # Both prior non-canary flush AND prior `__enable__` (0 flushes) must trigger S1 gate.
                    for signal_name, patch_kw in (
                        ("prior_flush", {"pg_applied_count": 2, "non_canary_applied_count": 2}),
                        ("prior_enable_only", {"pg_applied_count": 0, "has_prior_enable_in_pg": True}),
                    ):
                        with self.subTest(signal=signal_name):
                            # 1. Direct `enable` MUST be refused (requires `--post-kill`)!
                            with _mock_pg_enable_patches(
                                pg_receipts_map={rcpt_obj["run_id"]: rcpt_obj},
                                pg_kill_count=0,
                                **patch_kw,
                            ):
                                with self.assertRaises(pma.ReceiptGateError) as cm_dir:
                                    pma.cmd_enable(
                                        kv=kv,
                                        release_ref=FAKE_SHA,
                                        logical_schema=lschema,
                                        receipt_path=rcpt_p,
                                        pg_dsn=local_dsn,
                                        now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                                    )
                                self.assertIn("--post-kill", str(cm_dir.exception))

                            # 2. `--initial-activation` MUST also be refused!
                            with _mock_pg_enable_patches(pg_kill_count=0, **patch_kw):
                                with self.assertRaises(pma.ReceiptGateError):
                                    pma.cmd_enable(
                                        kv=kv,
                                        release_ref=FAKE_SHA,
                                        logical_schema=lschema,
                                        receipt_path=rcpt_p,
                                        pg_dsn=local_dsn,
                                        allow_initial_activation=True,
                                        now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                                    )

                    # 3. `enable --post-kill` MUST succeed, backfill `__kill_switch__`, and set `reload_pending`!
                    with _mock_pg_enable_patches(pg_applied_count=2, non_canary_applied_count=2, pg_kill_count=0) as stack:
                        record_kill_mock = mock.patch.object(pma, "_pg_record_kill_event", return_value=True)
                        mock_kill = stack.enter_context(record_kill_mock)
                        pk_res = pma.cmd_enable(
                            kv=kv,
                            release_ref=FAKE_SHA,
                            logical_schema=lschema,
                            pg_dsn=local_dsn,
                            post_kill=True,
                            now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                        )
                        self.assertEqual(pk_res["status"], "ENABLE_POST_KILL_PENDING")
                        self.assertTrue(pk_res["reload_pending"])
                        self.assertTrue(pk_res["implicit_kill_backfilled"])
                        expected_backfill = expected_ts or "2026-12-30T11:59:59Z"
                        self.assertEqual(pk_res["backfilled_killed_at"], expected_backfill)
                        mock_kill.assert_called_once()
                        self.assertEqual(
                            mock_kill.call_args.kwargs["reason"],
                            "implicit_kill_backfill_from_kv_non_dual_write",
                        )
                        self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

    def test_f8_zero_duplicate_hmac_implementation_in_activate_script(self) -> None:
        """F8: pg_mirror_activate.py MUST NOT implement its own HMAC; S1-3 pg_mirror.mac is the single owner."""
        src = ACTIVATE_SCRIPT.read_text(encoding="utf-8")
        self.assertNotIn("import hmac", src)
        self.assertNotIn("hmac.new", src)
        self.assertNotIn("def sign_pg_mirror_request", src)
        self.assertIn("from pg_mirror import mac", src)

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

    def test_enable_refused_without_pg_dsn_without_receipt_or_without_logical_schema(self) -> None:
        """N3 (SPEC §11-6): enable ALWAYS requires PG_DSN; missing PG_DSN, receipt, or logical_schema fails closed."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")
            rcpt = _write_json(tdp / "r.json", _make_receipt(completed_at="2026-12-30T11:55:00Z"))

            # N3: Missing pg_dsn -> REFUSED even with valid gap_reload JSON file!
            with self.assertRaises(pma.ReceiptGateError) as cm_nopg:
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=_sample_logical_schema(),
                    receipt_path=rcpt,
                    ledger=ledger,
                    pg_dsn=None,
                    now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                )
            self.assertIn("PG_DSN", str(cm_nopg.exception))

            # N3 (Segment B3): Hand-written `reconcile` receipt -> REFUSED without PG_DSN AND with PG_DSN!
            reconcile_rcpt = _write_json(
                tdp / "reconcile_b3.json",
                _make_receipt(receipt_type="reconcile", completed_at="2026-12-30T12:05:00Z", status="OK"),
            )
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=_sample_logical_schema(),
                    receipt_path=reconcile_rcpt,
                    pg_dsn=None,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
            with _mock_pg_enable_patches(
                pg_receipts_map={"run-test-1": _make_receipt(receipt_type="reconcile", completed_at="2026-12-30T12:05:00Z", status="OK")}
            ):
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=_sample_logical_schema(),
                        receipt_path=reconcile_rcpt,
                        pg_dsn=f"{PG_SCHEME}://localhost:5432/testdb",
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

            # Missing receipt with PG_DSN
            with _mock_pg_enable_patches():
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=_sample_logical_schema(),
                        receipt_path=None,
                        ledger=ledger,
                        pg_dsn=f"{PG_SCHEME}://localhost:5432/testdb",
                        now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                    )
            # Missing logical_schema / expected_tables (F4a)
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    receipt_path=rcpt,
                    ledger=ledger,
                    pg_dsn=f"{PG_SCHEME}://localhost:5432/testdb",
                    now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                )
            self.assertIsNone(kv.get_json(pma.ROUTING_KV_KEY))

    def test_f4a_enable_refuses_partial_table_coverage_and_bad_sha256(self) -> None:
        """F4(a): A 1-table reload receipt MUST NEVER unlock enable for a multi-table domain!"""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"

            # Only 1 of 3 tables reloaded -> REFUSED!
            partial_obj = _make_receipt(completed_at="2026-12-30T12:05:00Z", tables_reloaded=["predictions"])
            partial = _write_json(tdp / "partial.json", partial_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"run-test-1": partial_obj}):
                with self.assertRaises(pma.ReceiptGateError) as cm:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=_sample_logical_schema(),
                        receipt_path=partial,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("Incomplete receipt coverage", str(cm.exception))

            # Empty tables_reloaded -> REFUSED!
            empty_tbls = _write_json(
                tdp / "empty.json",
                _make_receipt(completed_at="2026-12-30T12:05:00Z", tables_reloaded=[]),
            )
            with _mock_pg_enable_patches():
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=_sample_logical_schema(),
                        receipt_path=empty_tbls,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

            # Tampered tables_sha256 -> REFUSED!
            tampered_obj = _make_receipt(completed_at="2026-12-30T12:05:00Z")
            tampered_obj["tables_sha256"] = "0" * 64
            tampered = _write_json(tdp / "tampered.json", tampered_obj)
            with _mock_pg_enable_patches():
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=_sample_logical_schema(),
                        receipt_path=tampered,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

    def test_f4b_enable_post_kill_blocks_stale_receipt_and_initial_activation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")
            lschema = _sample_logical_schema()
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"

            # 1. --initial-activation WITHOUT pg_dsn MUST fail closed (F4b / N3)
            init_rcpt = _write_json(
                tdp / "init.json",
                _make_receipt(receipt_type="initial_load_g1_g11", completed_at="2026-12-20T10:00:00Z", status="PASS"),
            )
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=init_rcpt,
                    ledger=ledger,
                    allow_initial_activation=True,
                    pg_dsn=None,
                    now_fn=_fixed_clock("2026-12-30T11:00:00Z"),
                )

            # 2. Kill (local offline with explicit require_pg_record=False)
            kill_res = pma.cmd_kill(
                kv=kv,
                release_ref=FAKE_SHA,
                reason="drill_kill",
                ledger=ledger,
                require_pg_record=False,
                now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
            )
            self.assertEqual(kill_res["status"], "KILL_OK")
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)

            # 3. K1 Step 1: enable --post-kill opens dual_write_read_d1 and writes reload_pending!
            # First prove bypassing --post-kill (active_reload_pending=None after kill) is REFUSED!
            fresh_obj = _make_receipt(receipt_type="gap_reload", completed_at="2026-12-30T12:05:00Z", status="GAP_RELOAD_OK", run_id="gap-ok-7")
            fresh_rec = _write_json(tdp / "fresh_gap.json", fresh_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"gap-ok-7": fresh_obj}, active_reload_pending=None):
                with self.assertRaises(pma.ReceiptGateError) as cm_k1_skip:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=fresh_rec,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("--post-kill", str(cm_k1_skip.exception))

            enable_post_kill_dt = dt.datetime(2026, 12, 30, 12, 1, 0, tzinfo=dt.timezone.utc)
            with _mock_pg_enable_patches(pg_kill_count=1):
                pk_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    ledger=ledger,
                    pg_dsn=local_dsn,
                    post_kill=True,
                    now_fn=lambda: enable_post_kill_dt,
                )
            self.assertEqual(pk_res["status"], "ENABLE_POST_KILL_PENDING")
            self.assertTrue(pk_res["reload_pending"])
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

            active_pending = {
                "run_id": "post-kill-pending-mock",
                "enable_at": "2026-12-30T12:01:00Z",
                "enable_at_dt": enable_post_kill_dt,
                "last_kill_at": "2026-12-30T12:00:00Z",
                "release_ref": FAKE_SHA,
            }

            # 3b. Stale receipt BEFORE kill -> REFUSED
            stale_before_obj = _make_receipt(completed_at="2026-12-30T11:59:59Z", run_id="r-stale-1")
            stale_before = _write_json(tdp / "stale_before.json", stale_before_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"r-stale-1": stale_before_obj}, active_reload_pending=active_pending):
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=stale_before,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

            # 4. Equal timestamp receipt (<= kill / <= enable_at) -> REFUSED (must be strictly >)
            stale_eq_obj = _make_receipt(completed_at="2026-12-30T12:00:00Z", run_id="r-stale-eq")
            stale_eq = _write_json(tdp / "stale_eq.json", stale_eq_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"r-stale-eq": stale_eq_obj}, active_reload_pending=active_pending):
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=stale_eq,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

            # 5. --initial-activation after kill (even with mocked PG returning 0 flushes) -> REFUSED (kills CR r1 M2!)
            init_after = _write_json(
                tdp / "init_after.json",
                _make_receipt(receipt_type="initial_load_g1_g11", completed_at="2026-12-30T12:05:00Z", status="PASS"),
            )
            with _mock_pg_enable_patches(pg_applied_count=0, pg_kill_count=0):
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=init_after,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        allow_initial_activation=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

            # 5b. --initial-activation WITHOUT ledger when PG has applied_flush_v1 > 0 OR pg_kill_count > 0 -> REFUSED!
            with _mock_pg_enable_patches(pg_applied_count=3, pg_kill_count=0):
                with self.assertRaises(pma.ReceiptGateError) as cm_app:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=init_after,
                        ledger=None,
                        pg_dsn=local_dsn,
                        allow_initial_activation=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("applied_flush_v1", str(cm_app.exception))

            with _mock_pg_enable_patches(pg_applied_count=0, pg_kill_count=1):
                with self.assertRaises(pma.ReceiptGateError) as cm_pgk:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=init_after,
                        ledger=None,
                        pg_dsn=local_dsn,
                        allow_initial_activation=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("kill event", str(cm_pgk.exception))

            # 6. Bad diff_count / status / domain / future ts / reconcile type -> REFUSED
            for bad_name, bad_payload in (
                ("diff_nonzero", _make_receipt(completed_at="2026-12-30T12:05:00Z", diff_count=1)),
                ("bad_status", _make_receipt(completed_at="2026-12-30T12:05:00Z", status="FAILED")),
                ("wrong_domain", _make_receipt(completed_at="2026-12-30T12:05:00Z", domain="market")),
                ("future_ts", _make_receipt(completed_at="2026-12-30T13:00:00Z")),
                ("reconcile_disallowed_n3", _make_receipt(receipt_type="reconcile", completed_at="2026-12-30T12:05:00Z", status="OK")),
            ):
                with self.subTest(bad=bad_name):
                    p = _write_json(tdp / f"{bad_name}.json", bad_payload)
                    with _mock_pg_enable_patches(active_reload_pending=active_pending):
                        with self.assertRaises(pma.ReceiptGateError):
                            pma.cmd_enable(
                                kv=kv,
                                release_ref=FAKE_SHA,
                                logical_schema=lschema,
                                receipt_path=p,
                                ledger=ledger,
                                pg_dsn=local_dsn,
                                complete_post_kill=True,
                                now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                            )

            # 7. Fresh full-coverage gap_reload receipt (> enable_at) cross-checked in PG -> clears reload_pending & ALLOWED!
            with _mock_pg_enable_patches(pg_receipts_map={"gap-ok-7": fresh_obj}, active_reload_pending=active_pending):
                res_ok = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=fresh_rec,
                    ledger=ledger,
                    pg_dsn=local_dsn,
                    complete_post_kill=True,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
            self.assertEqual(res_ok["status"], "ENABLE_OK")
            self.assertFalse(res_ok["reload_pending"])
            self.assertTrue(res_ok["post_kill_recovery_completed"])
            self.assertTrue(res_ok["receipt_verified"]["pg_cross_checked"])
            self.assertEqual(res_ok["receipt_verified"]["tables_covered"], len(SAMPLE_TABLES))
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

    def test_k2_complete_post_kill_enforces_65s_and_requires_started_at(self) -> None:
        """K2 (SPEC §14-1): --complete-post-kill rejects started_at < enable_at+65s and missing started_at."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")
            lschema = _sample_logical_schema()
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"

            pma.cmd_kill(kv=kv, release_ref=FAKE_SHA, ledger=ledger, require_pg_record=False, now_fn=_fixed_clock("2026-12-30T12:00:00Z"))
            enable_dt = dt.datetime(2026, 12, 30, 12, 1, 0, tzinfo=dt.timezone.utc)
            with _mock_pg_enable_patches(pg_kill_count=1):
                pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    ledger=ledger,
                    pg_dsn=local_dsn,
                    post_kill=True,
                    now_fn=lambda: enable_dt,
                )
            active_pending = {
                "run_id": "pk-1",
                "enable_at": "2026-12-30T12:01:00Z",
                "enable_at_dt": enable_dt,
                "last_kill_at": "2026-12-30T12:00:00Z",
                "release_ref": FAKE_SHA,
            }

            # 1. started_at only +10s after enable_at (< 65s) -> REFUSED!
            early_obj = _make_receipt(
                started_at="2026-12-30T12:01:10Z",
                completed_at="2026-12-30T12:03:00Z",
                run_id="gap-early-10s",
            )
            early_p = _write_json(tdp / "early.json", early_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"gap-early-10s": early_obj}, active_reload_pending=active_pending):
                with self.assertRaises(pma.ReceiptGateError) as cm_early:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=early_p,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:20:00Z"),
                    )
                self.assertIn("65s", str(cm_early.exception))

            # 2. Missing started_at -> REFUSED (must NOT skip check)!
            no_start_obj = _make_receipt(
                started_at=None,
                completed_at="2026-12-30T12:20:00Z",
                run_id="gap-no-start",
            )
            no_start_p = _write_json(tdp / "no_start.json", no_start_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"gap-no-start": no_start_obj}, active_reload_pending=active_pending):
                with self.assertRaises(pma.ReceiptGateError) as cm_ns:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=no_start_p,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:25:00Z"),
                    )
                self.assertIn("started_at", str(cm_ns.exception))

            # 3. started_at == enable_at + 65s (12:02:05Z), completed_at == 12:02:10Z -> ALLOWED!
            ok_obj = _make_receipt(
                started_at="2026-12-30T12:02:05Z",
                completed_at="2026-12-30T12:02:10Z",
                run_id="gap-65s-ok",
            )
            ok_p = _write_json(tdp / "ok65.json", ok_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"gap-65s-ok": ok_obj}, active_reload_pending=active_pending):
                res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=ok_p,
                    ledger=ledger,
                    pg_dsn=local_dsn,
                    complete_post_kill=True,
                    now_fn=_fixed_clock("2026-12-30T12:25:00Z"),
                )
            self.assertEqual(res["status"], "ENABLE_OK")

    def test_k2_quiesce_check_gates_and_receipt_no_project_id_leak(self) -> None:
        """K2 (SPEC §14-1): quiesce-check enforces 65s+15m wait, 0 active pre-cutoff jobs, inventory mapping, and zero project_id leaks."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            inv_ok = _write_json(
                tdp / "inv.json",
                {
                    "process_table_lists": {
                        "worker": {"context": "W1", "runtime_learning_writes_possible": True},
                        "controller:service": {"context": "C1", "runtime_learning_writes_possible": True},
                        "controller:pipeline-v2": {"context": "C2", "runtime_learning_writes_possible": True},
                        "controller:screener-v2": {
                            "context": "C2",
                            "runtime_learning_writes_possible": True,
                            "node_child_process": "node:screener",
                        },
                        "node:screener": {"context": "W3", "runtime_learning_writes_possible": True},
                        "controller:strategy-mining-research": {"context": "C2", "runtime_learning_writes_possible": False},
                    }
                },
            )
            ids_ok = _write_json(
                tdp / "ids.json",
                {"jobs": {"pipeline-v2": {}, "screener-v2": {}, "strategy-mining-research": {}}},
            )
            enable_iso = "2026-12-30T12:00:00Z"
            out_p = tdp / "quiesce.json"

            # 1. Checked before enable_at + 65s + 15min (e.g. +10min) -> REFUSED!
            with self.assertRaises(pma.ReceiptGateError) as cm_15m:
                pma.cmd_quiesce_check(
                    inventory_path=inv_ok,
                    identities_path=ids_ok,
                    enable_at=enable_iso,
                    out_path=out_p,
                    list_executions_fn=lambda _j, _r: [],
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
            self.assertIn("15-min", str(cm_15m.exception))
            self.assertFalse(out_p.exists())

            # 2. Active execution started BEFORE enable_at + 65s (no completionTime) -> REFUSED!
            def _lister_old_running(job: str, _region: str) -> list[dict[str, Any]]:
                if job == "pipeline-v2":
                    return [{"createTime": "2026-12-30T11:55:00Z", "runningCount": 1}]
                return []

            with self.assertRaises(pma.ReceiptGateError) as cm_active:
                pma.cmd_quiesce_check(
                    inventory_path=inv_ok,
                    identities_path=ids_ok,
                    enable_at=enable_iso,
                    out_path=out_p,
                    list_executions_fn=_lister_old_running,
                    now_fn=_fixed_clock("2026-12-30T12:20:00Z"),
                )
            self.assertIn("pipeline-v2", str(cm_active.exception))
            self.assertFalse(out_p.exists())

            # 3. Lister raises error -> REFUSED fail-closed!
            with self.assertRaises(pma.ReceiptGateError):
                pma.cmd_quiesce_check(
                    inventory_path=inv_ok,
                    identities_path=ids_ok,
                    enable_at=enable_iso,
                    list_executions_fn=lambda _j, _r: (_ for _ in ()).throw(RuntimeError("gcloud down")),
                    now_fn=_fixed_clock("2026-12-30T12:20:00Z"),
                )

            # 4. Inventory contains unmapped job not in identities -> REFUSED fail-closed!
            inv_bad = _write_json(
                tdp / "inv_bad.json",
                {
                    "process_table_lists": {
                        "controller:phantom-job": {"context": "C2", "runtime_learning_writes_possible": True},
                    }
                },
            )
            with self.assertRaises(pma.ReceiptGateError) as cm_unmapped:
                pma.cmd_quiesce_check(
                    inventory_path=inv_bad,
                    identities_path=ids_ok,
                    enable_at=enable_iso,
                    list_executions_fn=lambda _j, _r: [],
                    now_fn=_fixed_clock("2026-12-30T12:20:00Z"),
                )
            self.assertIn("phantom-job", str(cm_unmapped.exception))

            # 5. Completed old job + still-running NEW job (started >= enable_at+65s) -> QUIESCE_OK!
            def _lister_clean(job: str, _region: str) -> list[dict[str, Any]]:
                if job == "pipeline-v2":
                    return [
                        {
                            "createTime": "2026-12-30T11:50:00Z",
                            "completionTime": "2026-12-30T11:58:00Z",
                            "runningCount": 0,
                        },
                        {
                            # Started AFTER cutoff (12:01:05Z) -> read dual_write_read_d1 -> safe!
                            "createTime": "2026-12-30T12:05:00Z",
                            "runningCount": 1,
                        },
                    ]
                return []

            rec = pma.cmd_quiesce_check(
                inventory_path=inv_ok,
                identities_path=ids_ok,
                enable_at=enable_iso,
                out_path=out_p,
                list_executions_fn=_lister_clean,
                now_fn=_fixed_clock("2026-12-30T12:20:00Z"),
            )
            self.assertEqual(rec["status"], "QUIESCE_OK")
            self.assertEqual(rec["total_active_before_cutoff"], 0)
            self.assertEqual(rec["per_job_active_before_cutoff"], {"pipeline-v2": 0, "screener-v2": 0})
            self.assertTrue(out_p.is_file())
            # Must pass gap_reload_learning.validate_quiesce_receipt!
            v = grl.validate_quiesce_receipt(
                out_p,
                expected_enable_at_dt=dt.datetime(2026, 12, 30, 12, 0, 0, tzinfo=dt.timezone.utc),
                now_fn=_fixed_clock("2026-12-30T12:21:00Z"),
            )
            self.assertEqual(v["receipt_sha256"], rec["receipt_sha256"])
            # Receipt MUST NOT contain project_id key!
            raw_text = out_p.read_text(encoding="utf-8")
            self.assertNotIn("project_id", raw_text.lower())

    def test_k3_enable_blocks_needs_weekend_reload_in_pg_and_ops_outbox(self) -> None:
        """K3 (SPEC §14-2): enable refuses if PG reconcile_queue_v1 or ops outbox has needs_weekend_reload."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            lschema = _sample_logical_schema()
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"
            rec_obj = _make_receipt(completed_at="2026-12-30T12:05:00Z", run_id="gap-wk-1")
            rec_p = _write_json(tdp / "wk.json", rec_obj)

            # 1. PG reconcile_queue_v1 has needs_weekend_reload -> REFUSED!
            with _mock_pg_enable_patches(
                pg_receipts_map={"gap-wk-1": rec_obj},
                needs_weekend_reconcile_queue=2,
            ):
                with self.assertRaises(pma.ReceiptGateError) as cm_pg:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rec_p,
                        pg_dsn=local_dsn,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("needs_weekend_reload", str(cm_pg.exception))

            # 2. Ops outbox has state='dirty_recorded' + error_class='needs_weekend_reload' -> REFUSED!
            ops = _FakeOutboxStore()
            ops.put(
                _FakeOutboxEntry(
                    flush_id="wk-outbox-offline",
                    domain="learning",
                    source="controller:catchup",
                    kind="table_dirty",
                    tables=["predictions"],
                    entry_count=1,
                    error_class="needs_weekend_reload",
                    created_at="2026-12-30 11:00:00",
                    state="dirty_recorded",
                )
            )
            with _mock_pg_enable_patches(pg_receipts_map={"gap-wk-1": rec_obj}):
                with self.assertRaises(pma.ReceiptGateError) as cm_ops:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rec_p,
                        pg_dsn=local_dsn,
                        ops_outbox=ops,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("needs_weekend_reload", str(cm_ops.exception))

    def test_sugg3_complete_post_kill_refuses_when_kv_not_dual_write(self) -> None:
        """CR r4 Suggestion #3: --complete-post-kill MUST refuse if KV effective_mode != dual_write_read_d1."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            ledger = pma.FileStateLedger(tdp / "ledger.json")
            lschema = _sample_logical_schema()
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"

            pma.cmd_kill(kv=kv, release_ref=FAKE_SHA, ledger=ledger, require_pg_record=False, now_fn=_fixed_clock("2026-12-30T12:00:00Z"))
            enable_dt = dt.datetime(2026, 12, 30, 12, 1, 0, tzinfo=dt.timezone.utc)
            active_pending = {
                "run_id": "pk-kv-off",
                "enable_at": "2026-12-30T12:01:00Z",
                "enable_at_dt": enable_dt,
                "last_kill_at": "2026-12-30T12:00:00Z",
                "release_ref": FAKE_SHA,
            }
            rec_obj = _make_receipt(
                started_at="2026-12-30T12:03:00Z",
                completed_at="2026-12-30T12:05:00Z",
                run_id="gap-kv-off",
            )
            rec_p = _write_json(tdp / "kv_off.json", rec_obj)
            # KV is still d1_only even though active_pending exists -> MUST fail closed!
            with _mock_pg_enable_patches(
                pg_receipts_map={"gap-kv-off": rec_obj},
                pg_kill_count=1,
                active_reload_pending=active_pending,
            ):
                with self.assertRaises(pma.ReceiptGateError) as cm_kv:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rec_p,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("dual_write_read_d1", str(cm_kv.exception))

    def test_sugg3_live_enable_requires_ops_outbox_fail_closed(self) -> None:
        """CR r3 Suggestion #3: Live enable MUST fail closed when ops outbox store is missing (never default to 0)."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            lschema = _sample_logical_schema()
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"
            fresh_obj = _make_receipt(receipt_type="gap_reload", completed_at="2026-12-30T12:05:00Z", run_id="gap-live-1")
            fresh_rec = _write_json(tdp / "live_gap.json", fresh_obj)

            with _mock_pg_enable_patches(pg_receipts_map={"gap-live-1": fresh_obj}):
                with self.assertRaises(pma.ReceiptGateError) as cm:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=fresh_rec,
                        pg_dsn=local_dsn,
                        ops_outbox=None,
                        is_live_kv=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("ops D1 outbox store", str(cm.exception))

            # CLI live enable (no --kv-file, with --execute, missing CF_D1_OPS_DB_ID) -> exits non-zero!
            schema_file = _write_json(tdp / "learning.json", lschema)
            env_live = {
                **{k: v for k, v in os.environ.items() if k not in ("CF_D1_OPS_DB_ID", "PG_DSN", "CLOUDSQL_TEST_PG_DSN")},
                "PG_DSN": local_dsn,
                "CF_ACCOUNT_ID": "a" * 32,
                "CF_KV_NAMESPACE_ID": "b" * 32,
                "CF_API_TOKEN": "tok",
            }
            proc = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "enable",
                    "--logical-schema",
                    str(schema_file),
                    "--release-ref",
                    FAKE_SHA,
                    "--receipt",
                    str(fresh_rec),
                    "--execute",
                ],
                env=env_live,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("CF_D1_OPS_DB_ID", proc.stderr)

    def test_n4_spec_11_8_pre_enable_catchup_drains_pending_dirty_before_enable(self) -> None:
        """SPEC §11-8: enable fails closed if pending dirty/outbox rows remain undrained; drains via catchup_runner."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv = pma.FileKVStore(tdp / "kv.json")
            lschema = _sample_logical_schema()
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"
            fresh_obj = _make_receipt(receipt_type="gap_reload", completed_at="2026-12-30T12:05:00Z", run_id="gap-11-8")
            fresh_rec = _write_json(tdp / "fresh_11_8.json", fresh_obj)

            ops = _FakeOutboxStore()
            ops.put(
                _FakeOutboxEntry(
                    flush_id="between-reload-enable-1",
                    domain="learning",
                    source="worker",
                    kind="payload",
                    tables=["predictions"],
                    entry_count=1,
                    error_class="mirror_gap",
                    created_at="2026-12-30 12:06:00",
                )
            )

            # Without catchup_runner -> REFUSED because pending reload->enable outbox entry remains!
            with _mock_pg_enable_patches(pg_receipts_map={"gap-11-8": fresh_obj}, pending_reconcile_queue=0):
                with self.assertRaises(pma.ReceiptGateError) as cm:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=fresh_rec,
                        pg_dsn=local_dsn,
                        ops_outbox=ops,
                        catchup_runner=None,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("catch-up", str(cm.exception))

            # With catchup_runner -> drains pending outbox, records pre_enable_catchup_rows, unlocks enable!
            def _drain_catchup(payload: dict[str, Any]) -> dict[str, Any]:
                ops.mark("between-reload-enable-1", state="reconciled", resolved_at="2026-12-30 12:09:00", delete_parts=True)
                return {"status": "ok", "replayed": 1, "reconciled": 2, "pending_remaining": 0}

            with _mock_pg_enable_patches(pg_receipts_map={"gap-11-8": fresh_obj}, pending_reconcile_queue=0):
                en_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=fresh_rec,
                    pg_dsn=local_dsn,
                    ops_outbox=ops,
                    catchup_runner=_drain_catchup,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
            self.assertEqual(en_res["status"], "ENABLE_OK")
            self.assertEqual(en_res["pre_enable_catchup_rows"], 3)
            self.assertEqual(ops.count_pending(), 0)

    def test_kill_requires_pg_record_by_default_and_flips_kv_first(self) -> None:
        """F4(b): kill flips KV to d1_only first, then fails closed if PG __kill_switch__ cannot be recorded."""
        with tempfile.TemporaryDirectory() as td:
            kv = pma.FileKVStore(Path(td) / "kv.json")
            kv.put_json(pma.ROUTING_KV_KEY, {"mode": "dual_write_read_d1", "updated_at": "2026-12-30T11:00:00Z", "release_ref": FAKE_SHA})
            with self.assertRaises(pma.ActivateError) as cm:
                pma.cmd_kill(kv=kv, release_ref=FAKE_SHA, pg_dsn=None, require_pg_record=True)
            self.assertIn("KILL_PG_RECORD_FAIL", str(cm.exception))
            # KV MUST already be flipped to d1_only so emergency stop succeeded!
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)

    def test_f6_mark_dirty_rejects_window_fail_closed(self) -> None:
        """F6 (SA ruling #2): --window MUST fail closed (exit 2) and write 0 outbox rows."""
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            ops = _FakeOutboxStore()
            lschema = _sample_logical_schema()

            with self.assertRaises(pma.ActivateError) as cm:
                pma.cmd_mark_dirty(
                    ops_outbox=ops,
                    tables=["predictions"],
                    window="2026-12-01..2026-12-10",
                    logical_schema=lschema,
                )
            self.assertEqual(cm.exception.exit_code, pma.EXIT_REFUSED)
            self.assertIn("--window is not supported", str(cm.exception))
            self.assertEqual(ops.count_pending(), 0)

            # CLI --window also exits 2 and creates 0 files/rows
            p_win = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "mark-dirty",
                    "--ops-sqlite",
                    str(tdp / "ops.sqlite"),
                    "--table",
                    "predictions",
                    "--window",
                    "2026-12-01..2026-12-10",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(p_win.returncode, pma.EXIT_REFUSED)
            self.assertIn("--window is not supported", p_win.stderr)
            self.assertFalse((tdp / "ops.sqlite").exists())

            # Without --window succeeds via #748 OutboxStore protocol and validates schema
            res = pma.cmd_mark_dirty(
                ops_outbox=ops,
                tables=["predictions"],
                logical_schema=lschema,
                now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
            )
            self.assertEqual(res["status"], "MARK_DIRTY_OK")
            self.assertEqual(ops.count_pending(), 1)

    def test_f8_canary_uses_s13_mac_and_fails_closed_if_mac_missing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kv = pma.FileKVStore(Path(td) / "kv.json")
            kv.put_json(pma.ROUTING_KV_KEY, {"mode": "dual_write_read_d1", "updated_at": "2026-12-30T12:00:00Z", "release_ref": FAKE_SHA})
            bad_remote_dsn = f"{PG_SCHEME}://u:placeholder@198.51.100.50:5432/stockvision?sslmode=require"
            with self.assertRaises(grl.DsnSecurityError):
                pma.cmd_canary(kv=kv, pg_dsn=bad_remote_dsn, apply_url="http://127.0.0.1:9/apply", hmac_key="k")

            # Missing pg_mirror.mac module -> fail closed with ActivateError!
            local_dsn = f"{PG_SCHEME}://localhost:5432/testdb"
            with mock.patch.dict(sys.modules, {"pg_mirror": None, "pg_mirror.mac": None}):
                with self.assertRaises(pma.ActivateError) as cm:
                    pma.cmd_canary(kv=kv, pg_dsn=local_dsn, apply_url="http://127.0.0.1:9/apply", hmac_key="k")
                self.assertIn("pg_mirror/mac.py", str(cm.exception))

    def test_cli_exit_codes_for_receipt_gate_and_subcommands(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            kv_file = tdp / "kv.json"
            state_file = tdp / "ledger.json"
            ops_file = tdp / "ops.sqlite"
            schema_file = _write_json(tdp / "learning.json", _sample_logical_schema())
            clean_env = {k: v for k, v in os.environ.items() if k not in ("PG_DSN", "CLOUDSQL_TEST_PG_DSN")}

            # 1. enable with NO receipt -> exit != 0
            p_no = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "enable",
                    "--kv-file",
                    str(kv_file),
                    "--state-file",
                    str(state_file),
                    "--logical-schema",
                    str(schema_file),
                    "--release-ref",
                    FAKE_SHA,
                ],
                env=clean_env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(p_no.returncode, 0)

            # 2. kill without PG_DSN and without --allow-no-pg-for-local-test -> flips KV then exits != 0 (F4b!)
            p_kill_nopg = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "kill",
                    "--kv-file",
                    str(kv_file),
                    "--state-file",
                    str(state_file),
                    "--release-ref",
                    FAKE_SHA,
                ],
                env=clean_env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(p_kill_nopg.returncode, 0)
            self.assertIn("KILL_PG_RECORD_FAIL", p_kill_nopg.stderr)

            # 3. N3 (Segment B3): enable WITHOUT PG_DSN with hand-crafted gap_reload OR reconcile JSON -> REFUSED (exit 2)!
            fresh_ts = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=5)).isoformat(timespec="seconds").replace("+00:00", "Z")
            for label, rtype in (("gap_reload_nopg", "gap_reload"), ("reconcile_b3_nopg", "reconcile")):
                f_rcpt = _write_json(tdp / f"{label}.json", _make_receipt(receipt_type=rtype, completed_at=fresh_ts))
                p_ref = subprocess.run(
                    [
                        sys.executable,
                        str(ACTIVATE_SCRIPT),
                        "enable",
                        "--kv-file",
                        str(kv_file),
                        "--state-file",
                        str(state_file),
                        "--logical-schema",
                        str(schema_file),
                        "--release-ref",
                        FAKE_SHA,
                        "--receipt",
                        str(f_rcpt),
                    ],
                    env=clean_env,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(p_ref.returncode, pma.EXIT_REFUSED, f"Expected exit 2 for {label}")
                self.assertIn("PG_DSN", p_ref.stderr)

            # 4. readback --check-pg without PG_DSN -> fails closed!
            p_rb_nopg = subprocess.run(
                [
                    sys.executable,
                    str(ACTIVATE_SCRIPT),
                    "readback",
                    "--kv-file",
                    str(kv_file),
                    "--check-pg",
                ],
                env=clean_env,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(p_rb_nopg.returncode, 0)
            self.assertIn("PG_DSN", p_rb_nopg.stderr)


@_live_pg
class TestPgMirrorActivateLivePG16(unittest.TestCase):
    """Live PG16 activation + F4a/F4b gates + F8 canary + post-drain observe tests (fail-closed if DSN unset)."""

    def test_live_pg_f4_f8_canary_kill_initial_activation_and_drain_observe(self) -> None:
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
                    );
                    CREATE TABLE sv_mirror.parity_runs_v1 (
                      run_id TEXT NOT NULL,
                      run_date TEXT NOT NULL,
                      table_name TEXT NOT NULL,
                      level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                      metrics_json TEXT NOT NULL,
                      diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                      status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                      PRIMARY KEY (run_id, table_name, level)
                    );
                    """
                )

        fake_mac = _fake_s13_mac_module()
        hmac_secret = "__SENTINEL_HMAC_KEY_9F3__"

        class _CanaryHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                sig = self.headers.get("X-PG-Mirror-Sig", "")
                ts_s = self.headers.get("X-PG-Mirror-Ts", "")
                fid = self.headers.get("X-PG-Mirror-Flush-Id", "")
                expected = fake_mac.sign_request(hmac_secret, ts=int(ts_s), flush_id=fid, body=raw)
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
                ops = _FakeOutboxStore()
                lschema = _sample_logical_schema()

                # 1. Initial activation with 0 flushes and 0 kills in PG -> ALLOWED
                init_rcpt = _write_json(
                    tdp / "init.json",
                    _make_receipt(receipt_type="initial_load_g1_g11", completed_at="2026-12-20T10:00:00Z", status="PASS"),
                )
                en0 = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=init_rcpt,
                    pg_dsn=dsn,
                    allow_initial_activation=True,
                    now_fn=_fixed_clock("2026-12-30T11:00:00Z"),
                )
                self.assertEqual(en0["status"], "ENABLE_OK")

                # 2. Signed HTTP canary via S1-3 pg_mirror.mac (mocked when S1-3 not yet merged)
                with mock.patch.object(pma, "_load_pg_mirror_mac", return_value=fake_mac):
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
                self.assertNotIn(hmac_secret, json.dumps(can_res))

                # 3. Kill automatically records __kill_switch__ in PG (F4b)
                kill_res = pma.cmd_kill(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    pg_dsn=dsn,
                    now_fn=_fixed_clock("2026-12-30T12:00:00Z"),
                )
                self.assertTrue(kill_res["recorded_in_pg"])

                # 4. F4(b): --initial-activation after kill (EVEN without ledger!) MUST FAIL CLOSED!
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=init_rcpt,
                        pg_dsn=dsn,
                        allow_initial_activation=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

                # 5. Suggestion #3: drain --observe-seconds detects stray non-canary mirror flush while d1_only!
                def _inject_stray_flush(_s: float) -> None:
                    with psycopg.connect(dsn) as c:
                        with c.cursor() as cur:
                            cur.execute(
                                """
                                INSERT INTO sv_mirror.applied_flush_v1
                                  (flush_id, source, entry_count, d1_changes, pg_changes, mismatch_count, applied_at)
                                VALUES ('stray-flush-1', 'worker', 1, 1, 1, 0, '2026-12-30T12:01:00Z')
                                """
                            )
                        c.commit()

                with self.assertRaises(pma.ActivateError) as cm_obs:
                    pma.cmd_drain(
                        kv=kv,
                        seconds=0,
                        observe_seconds=1,
                        expect_mode=pma.MODE_D1_ONLY,
                        pg_dsn=dsn,
                        sleep_fn=_inject_stray_flush,
                    )
                self.assertIn("DRAIN_OBSERVE_FAIL", str(cm_obs.exception))

                # 6. K1 Step 1: enable --post-kill turns on dual_write_read_d1 + marks reload_pending in PG!
                pk_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    pg_dsn=dsn,
                    post_kill=True,
                    now_fn=_fixed_clock("2026-12-30T12:02:00Z"),
                )
                self.assertEqual(pk_res["status"], "ENABLE_POST_KILL_PENDING")
                self.assertTrue(pk_res["reload_pending"])

                # 6b. F4(a): Partial 1-table PG receipt MUST NOT clear reload_pending!
                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO sv_mirror.parity_runs_v1
                              (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                            VALUES ('gap-partial-1', '2026-12-30', '__gap_reload__', 'weekly', %s, 0, 'ok')
                            """,
                            (
                                json.dumps(
                                    {
                                        "receipt_type": "gap_reload",
                                        "started_at": "2026-12-30T12:02:30Z",
                                        "completed_at": "2026-12-30T12:03:00Z",
                                        "tables_reloaded": ["predictions"],
                                        "tables_sha256": grl.compute_tables_sha256(["predictions"]),
                                    }
                                ),
                            ),
                        )
                    conn.commit()
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        pg_dsn=dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

                # 7. F4(a): Forged local JSON receipt with run_id absent from PG MUST BE REFUSED!
                forged_file = _write_json(
                    tdp / "forged.json",
                    _make_receipt(completed_at="2026-12-30T12:06:00Z", run_id="forged-run-999"),
                )
                with self.assertRaises(pma.ReceiptGateError) as cm_forged:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=forged_file,
                        pg_dsn=dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                self.assertIn("not found", str(cm_forged.exception))

                # 7b. N3 (Segment B3): Hand-crafted `reconcile` receipt MUST BE REFUSED even with PG_DSN (and without PG_DSN)!
                b3_reconcile = _write_json(
                    tdp / "b3_reconcile.json",
                    _make_receipt(receipt_type="reconcile", completed_at="2026-12-30T12:06:00Z", status="OK", run_id="b3-forged"),
                )
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=b3_reconcile,
                        pg_dsn=None,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=b3_reconcile,
                        pg_dsn=dsn,
                        complete_post_kill=True,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

                # 8. Valid full-coverage post-kill receipt in PG (started_at >= enable_at + 65s) -> clears reload_pending & enable succeeds!
                full_sha = grl.compute_tables_sha256(SAMPLE_TABLES)
                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO sv_mirror.parity_runs_v1
                              (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                            VALUES ('gap-full-ok-1', '2026-12-30', '__gap_reload__', 'weekly', %s, 0, 'ok')
                            """,
                            (
                                json.dumps(
                                    {
                                        "receipt_type": "gap_reload",
                                        "started_at": "2026-12-30T12:03:10Z",
                                        "completed_at": "2026-12-30T12:05:00Z",
                                        "tables_reloaded": SAMPLE_TABLES,
                                        "tables_sha256": full_sha,
                                    }
                                ),
                            ),
                        )
                    conn.commit()

                matching_file = _write_json(
                    tdp / "full.json",
                    _make_receipt(
                        started_at="2026-12-30T12:03:10Z",
                        completed_at="2026-12-30T12:05:00Z",
                        run_id="gap-full-ok-1",
                    ),
                )
                en_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=matching_file,
                    pg_dsn=dsn,
                    complete_post_kill=True,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
                self.assertEqual(en_res["status"], "ENABLE_OK")
                self.assertFalse(en_res["reload_pending"])
                self.assertTrue(en_res["post_kill_recovery_completed"])
                self.assertTrue(en_res["receipt_verified"]["pg_cross_checked"])
                self.assertEqual(en_res["receipt_verified"]["tables_covered"], len(SAMPLE_TABLES))
        finally:
            server.shutdown()
            server.server_close()
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")

    def test_k1_live_pg_post_kill_two_step_recovery_captures_d1_write_and_blocks_d1_only_bypass(self) -> None:
        """K1 (SPEC §13-3): End-to-end live PG16 acceptance test.

        1) Negative K1: kill -> gap_reload under d1_only (bypassing --post-kill) -> D1 write dropped ->
           calling `enable` directly MUST fail closed (KV stays d1_only)!
        2) Positive K1: kill -> `enable --post-kill` (KV=dual_write_read_d1 + PG reload_pending written) ->
           pre-enable_at receipt rejected -> run gap_reload under capture while a concurrent D1+mirror write
           inserts a new row -> `enable --complete-post-kill` verifies receipt (> enable_at) and clears
           `reload_pending` -> PG has the new row and `readback` shows `reload_pending=None`!
        """
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(dsn, "CLOUDSQL_TEST_PG_DSN required (fail-closed, never skip).")
        import psycopg  # type: ignore
        import sqlite3

        schema_name = "learning_k1_post_kill_test"
        lschema = {
            "schema_version": "stockvision-cloudsql-logical-v2",
            "domain": "learning",
            "source": "prod@20261222",
            "tables": [
                {
                    "name": "persona_opinions",
                    "without_rowid": False,
                    "rowid_alias": None,
                    "autoincrement": False,
                    "columns": [
                        {"name": "date", "decl_type": "TEXT", "pk_pos": 1, "notnull": True},
                        {"name": "symbol", "decl_type": "TEXT", "pk_pos": 2, "notnull": True},
                        {"name": "trust_strength", "decl_type": "REAL", "pk_pos": 0, "notnull": False},
                    ],
                }
            ],
            "sqlite_sequence": [],
        }

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            src_sqlite = tdp / "k1.sqlite"
            sc = sqlite3.connect(str(src_sqlite))
            sc.execute(
                "CREATE TABLE persona_opinions (date TEXT NOT NULL, symbol TEXT NOT NULL, trust_strength REAL, PRIMARY KEY (date, symbol))"
            )
            sc.execute("INSERT INTO persona_opinions VALUES ('2026-12-22', '2330', 0.80)")
            sc.commit()
            sc.close()

            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                    cur.execute(f'CREATE SCHEMA "{schema_name}"')
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                    cur.execute(
                        """
                        CREATE SCHEMA sv_mirror;
                        CREATE TABLE sv_mirror.applied_flush_v1 (
                          flush_id TEXT PRIMARY KEY,
                          source TEXT NOT NULL,
                          entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
                          d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
                          pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
                          mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
                          applied_at TEXT NOT NULL
                        );
                        CREATE TABLE sv_mirror.reconcile_queue_v1 (
                          id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                          table_name TEXT NOT NULL,
                          key_json TEXT,
                          reason TEXT NOT NULL,
                          enqueued_at TEXT NOT NULL,
                          state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
                        );
                        CREATE TABLE sv_mirror.parity_runs_v1 (
                          run_id TEXT NOT NULL,
                          run_date TEXT NOT NULL,
                          table_name TEXT NOT NULL,
                          level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                          metrics_json TEXT NOT NULL,
                          diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                          status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                          PRIMARY KEY (run_id, table_name, level)
                        );
                        """
                    )
                    cur.execute(
                        f"""
                        CREATE TABLE "{schema_name}".persona_opinions (
                          date TEXT NOT NULL,
                          symbol TEXT NOT NULL,
                          trust_strength DOUBLE PRECISION,
                          legacy_rowid BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE,
                          PRIMARY KEY (date, symbol)
                        );
                        """
                    )

            kv = pma.FileKVStore(tdp / "kv.json")
            try:
                base_t = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
                kill_t = base_t - dt.timedelta(minutes=25)
                d1_only_reload_t = base_t - dt.timedelta(minutes=22)
                post_kill_enable_t = base_t - dt.timedelta(minutes=20)
                quiesce_check_t = base_t - dt.timedelta(minutes=2)

                # 1. Kill (flips KV=d1_only + records __kill_switch__ in PG)
                pma.cmd_kill(kv=kv, release_ref=FAKE_SHA, pg_dsn=dsn, now_fn=lambda: kill_t)

                # 2. Negative K1: Operator mistakenly runs gap_reload while STILL in d1_only (omitting --post-kill),
                #    then a D1 write arrives unmirrored -> calling `enable` directly MUST FAIL CLOSED!
                rcpt_d1_only = grl.run_gap_reload(
                    dsn=dsn,
                    logical_schema=lschema,
                    source=grl.SqliteSourceBackend(src_sqlite),
                    work_dir=tdp / "w_d1_only",
                    schema_name=schema_name,
                    local_mode=True,
                    utc_now_fn=lambda: d1_only_reload_t,
                )
                rcpt_d1_only_p = _write_json(tdp / "rcpt_d1_only.json", rcpt_d1_only)
                with self.assertRaises(pma.ReceiptGateError) as cm_bypass:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rcpt_d1_only_p,
                        pg_dsn=dsn,
                        schema_name=schema_name,
                    )
                self.assertIn("--post-kill", str(cm_bypass.exception))
                self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)

                # 3. Positive K1 Step 1: `enable --post-kill` flips KV=dual_write_read_d1 & writes PG reload_pending!
                pk_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    pg_dsn=dsn,
                    schema_name=schema_name,
                    post_kill=True,
                    now_fn=lambda: post_kill_enable_t,
                )
                self.assertEqual(pk_res["status"], "ENABLE_POST_KILL_PENDING")
                self.assertTrue(pk_res["reload_pending"])
                self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

                rb_pending = pma.cmd_readback(kv=kv, pg_dsn=dsn, schema_name=schema_name)
                self.assertIsNotNone(rb_pending["reload_pending"])

                # 3b. Pre-enable_at receipt (from step 2!) MUST BE REJECTED by --complete-post-kill!
                with self.assertRaises(pma.ReceiptGateError) as cm_stale_pk:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rcpt_d1_only_p,
                        pg_dsn=dsn,
                        schema_name=schema_name,
                        complete_post_kill=True,
                    )
                self.assertIn("enable_at", str(cm_stale_pk.exception))

                # 3c. K2 (SPEC §14-1): Run read-only quiesce-check at >= enable_at + 65s + 15m to produce receipt!
                inv_p = _write_json(
                    tdp / "inv_k1.json",
                    {
                        "process_table_lists": {
                            "worker": {"context": "W1", "runtime_learning_writes_possible": True},
                            "controller:service": {"context": "C1", "runtime_learning_writes_possible": True},
                            "controller:pipeline-v2": {"context": "C2", "runtime_learning_writes_possible": True},
                        }
                    },
                )
                ids_p = _write_json(tdp / "ids_k1.json", {"jobs": {"pipeline-v2": {}}})
                quiesce_p = tdp / "quiesce_k1.json"
                q_res = pma.cmd_quiesce_check(
                    inventory_path=inv_p,
                    identities_path=ids_p,
                    pg_dsn=dsn,
                    out_path=quiesce_p,
                    list_executions_fn=lambda _j, _r: [],
                    now_fn=lambda: quiesce_check_t,
                )
                self.assertEqual(q_res["status"], "QUIESCE_OK")

                # 4. Positive K1/K2 Step 3: Now routing is dual_write_read_d1 and quiesce-check passed!
                #    Run gap_reload under capture while a new D1 row ('2026-12-22', '2454', 0.91) is written & mirrored to PG!
                def _dual_write_during_capture(tname: str) -> None:
                    if tname == "persona_opinions":
                        c = sqlite3.connect(str(src_sqlite))
                        c.execute("INSERT INTO persona_opinions VALUES ('2026-12-22', '2454', 0.91)")
                        c.commit()
                        c.close()
                        with psycopg.connect(dsn) as pgc:
                            with pgc.cursor() as cur:
                                cur.execute(
                                    f'INSERT INTO "{schema_name}".persona_opinions '
                                    "(date, symbol, trust_strength, legacy_rowid) VALUES ('2026-12-22', '2454', 0.91, 2)"
                                )
                            pgc.commit()

                rcpt_post = grl.run_gap_reload(
                    dsn=dsn,
                    logical_schema=lschema,
                    source=grl.SqliteSourceBackend(src_sqlite),
                    work_dir=tdp / "w_post_kill",
                    schema_name=schema_name,
                    local_mode=True,
                    post_kill=True,
                    quiesce_receipt_path=quiesce_p,
                    on_before_copy=_dual_write_during_capture,
                )
                self.assertEqual(rcpt_post["status"], "GAP_RELOAD_OK")
                self.assertEqual(rcpt_post["diff_count"], 0)
                rcpt_post_p = _write_json(tdp / "rcpt_post.json", rcpt_post)

                # 5. Positive K1 Step 3: `enable --complete-post-kill` verifies receipt (> enable_at) & clears reload_pending!
                done_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=rcpt_post_p,
                    pg_dsn=dsn,
                    schema_name=schema_name,
                    complete_post_kill=True,
                )
                self.assertEqual(done_res["status"], "ENABLE_OK")
                self.assertFalse(done_res["reload_pending"])
                self.assertTrue(done_res["post_kill_recovery_completed"])

                # 6. Verify PG has the newly written row AND reload_pending is cleared in readback!
                rb_done = pma.cmd_readback(kv=kv, pg_dsn=dsn, schema_name=schema_name)
                self.assertIsNone(rb_done["reload_pending"])
                self.assertEqual(rb_done["routing"]["effective_mode"], pma.MODE_DUAL_WRITE)
                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            f'SELECT date, symbol, trust_strength FROM "{schema_name}".persona_opinions ORDER BY symbol'
                        )
                        self.assertEqual(
                            cur.fetchall(),
                            [("2026-12-22", "2330", 0.8), ("2026-12-22", "2454", 0.91)],
                        )
            finally:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                        cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")

    def test_f1a_live_pg_implicit_kill_when_pg_down_during_kill_blocks_direct_enable_and_recovers_via_post_kill(
        self,
    ) -> None:
        """F1(a) (SPEC §15-4): Kill occurred while PG was down -> KV is `d1_only`, PG has non-canary
        `applied_flush_v1` row and ZERO `__kill_switch__` rows.
        - Direct `enable` (after d1_only gap_reload) MUST fail closed (KV stays `d1_only`).
        - `--initial-activation` MUST fail closed.
        - `enable --post-kill` MUST succeed, backfill `__kill_switch__` into PG using KV's `updated_at`,
          and full quiesce-check -> gap_reload (with concurrent D1+mirror write) -> `--complete-post-kill`
          converges with D1 == PG!
        """
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(dsn, "CLOUDSQL_TEST_PG_DSN required (fail-closed, never skip).")
        import psycopg  # type: ignore
        import sqlite3

        schema_name = "learning_f1a_implicit_kill_test"
        lschema = {
            "schema_version": "stockvision-cloudsql-logical-v2",
            "domain": "learning",
            "source": "prod@20261222",
            "tables": [
                {
                    "name": "persona_opinions",
                    "without_rowid": False,
                    "rowid_alias": None,
                    "autoincrement": False,
                    "columns": [
                        {"name": "date", "decl_type": "TEXT", "pk_pos": 1, "notnull": True},
                        {"name": "symbol", "decl_type": "TEXT", "pk_pos": 2, "notnull": True},
                        {"name": "trust_strength", "decl_type": "REAL", "pk_pos": 0, "notnull": False},
                    ],
                }
            ],
            "sqlite_sequence": [],
        }

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            src_sqlite = tdp / "f1a.sqlite"
            sc = sqlite3.connect(str(src_sqlite))
            sc.execute(
                "CREATE TABLE persona_opinions (date TEXT NOT NULL, symbol TEXT NOT NULL, trust_strength REAL, PRIMARY KEY (date, symbol))"
            )
            sc.execute("INSERT INTO persona_opinions VALUES ('2026-12-22', '2330', 0.80)")
            sc.commit()
            sc.close()

            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                    cur.execute(f'CREATE SCHEMA "{schema_name}"')
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                    cur.execute(
                        """
                        CREATE SCHEMA sv_mirror;
                        CREATE TABLE sv_mirror.applied_flush_v1 (
                          flush_id TEXT PRIMARY KEY,
                          source TEXT NOT NULL,
                          entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
                          d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
                          pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
                          mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
                          applied_at TEXT NOT NULL
                        );
                        CREATE TABLE sv_mirror.reconcile_queue_v1 (
                          id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                          table_name TEXT NOT NULL,
                          key_json TEXT,
                          reason TEXT NOT NULL,
                          enqueued_at TEXT NOT NULL,
                          state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
                        );
                        CREATE TABLE sv_mirror.parity_runs_v1 (
                          run_id TEXT NOT NULL,
                          run_date TEXT NOT NULL,
                          table_name TEXT NOT NULL,
                          level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                          metrics_json TEXT NOT NULL,
                          diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                          status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                          PRIMARY KEY (run_id, table_name, level)
                        );
                        INSERT INTO sv_mirror.applied_flush_v1
                          (flush_id, source, entry_count, d1_changes, pg_changes, mismatch_count, applied_at)
                        VALUES ('hist-worker-flush-1', 'worker', 1, 1, 1, 0, '2026-12-21 10:00:00');
                        """
                    )
                    cur.execute(
                        f"""
                        CREATE TABLE "{schema_name}".persona_opinions (
                          date TEXT NOT NULL,
                          symbol TEXT NOT NULL,
                          trust_strength DOUBLE PRECISION,
                          legacy_rowid BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE,
                          PRIMARY KEY (date, symbol)
                        );
                        """
                    )

            kv = pma.FileKVStore(tdp / "kv.json")
            base_t = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
            kill_t = base_t - dt.timedelta(minutes=25)
            d1_only_reload_t = base_t - dt.timedelta(minutes=22)
            post_kill_t = base_t - dt.timedelta(minutes=20)
            quiesce_t = base_t - dt.timedelta(minutes=2)

            try:
                # 1. Simulate PG down during `cmd_kill`: KV flipped to d1_only, PG write failed -> 0 __kill_switch__ rows!
                with self.assertRaises(pma.ActivateError):
                    pma.cmd_kill(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        pg_dsn=None,
                        require_pg_record=True,
                        now_fn=lambda: kill_t,
                    )
                self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)

                # 2. Operator mistakenly runs gap_reload in d1_only, D1 gets a write -> direct `enable` MUST BE REFUSED!
                rcpt_d1_only = grl.run_gap_reload(
                    dsn=dsn,
                    logical_schema=lschema,
                    source=grl.SqliteSourceBackend(src_sqlite),
                    work_dir=tdp / "w_d1_only",
                    schema_name=schema_name,
                    local_mode=True,
                    utc_now_fn=lambda: d1_only_reload_t,
                )
                rcpt_d1_only_p = _write_json(tdp / "rcpt_d1_only.json", rcpt_d1_only)

                with self.assertRaises(pma.ReceiptGateError) as cm_direct:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rcpt_d1_only_p,
                        pg_dsn=dsn,
                        schema_name=schema_name,
                    )
                self.assertIn("--post-kill", str(cm_direct.exception))
                self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)

                # 3. `--initial-activation` MUST ALSO BE REFUSED!
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rcpt_d1_only_p,
                        pg_dsn=dsn,
                        schema_name=schema_name,
                        allow_initial_activation=True,
                    )

                # 4. `enable --post-kill` MUST SUCCEED and backfill `__kill_switch__` from KV's `updated_at`!
                pk_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    pg_dsn=dsn,
                    schema_name=schema_name,
                    post_kill=True,
                    now_fn=lambda: post_kill_t,
                )
                self.assertEqual(pk_res["status"], "ENABLE_POST_KILL_PENDING")
                self.assertTrue(pk_res["implicit_kill_backfilled"])
                self.assertEqual(pk_res["backfilled_killed_at"], kill_t.isoformat().replace("+00:00", "Z"))
                self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "SELECT COUNT(*) FROM sv_mirror.parity_runs_v1 WHERE table_name = '__kill_switch__'"
                        )
                        self.assertEqual(int(cur.fetchone()[0]), 1)

                # 5. Full safe recovery: quiesce-check -> gap_reload (capturing concurrent write) -> --complete-post-kill!
                inv_p = _write_json(
                    tdp / "inv_f1a.json",
                    {
                        "process_table_lists": {
                            "worker": {"context": "W1", "runtime_learning_writes_possible": True},
                            "controller:service": {"context": "C1", "runtime_learning_writes_possible": True},
                            "controller:pipeline-v2": {"context": "C2", "runtime_learning_writes_possible": True},
                        }
                    },
                )
                ids_p = _write_json(tdp / "ids_f1a.json", {"jobs": {"pipeline-v2": {}}})
                quiesce_p = tdp / "quiesce_f1a.json"
                pma.cmd_quiesce_check(
                    inventory_path=inv_p,
                    identities_path=ids_p,
                    pg_dsn=dsn,
                    out_path=quiesce_p,
                    list_executions_fn=lambda _j, _r: [],
                    now_fn=lambda: quiesce_t,
                )

                def _dual_write(tname: str) -> None:
                    if tname == "persona_opinions":
                        c = sqlite3.connect(str(src_sqlite))
                        c.execute("INSERT INTO persona_opinions VALUES ('2026-12-22', '2454', 0.92)")
                        c.commit()
                        c.close()
                        with psycopg.connect(dsn) as pgc:
                            with pgc.cursor() as cur:
                                cur.execute(
                                    f'INSERT INTO "{schema_name}".persona_opinions '
                                    "(date, symbol, trust_strength, legacy_rowid) VALUES ('2026-12-22', '2454', 0.92, 2)"
                                )
                            pgc.commit()

                rcpt_ok = grl.run_gap_reload(
                    dsn=dsn,
                    logical_schema=lschema,
                    source=grl.SqliteSourceBackend(src_sqlite),
                    work_dir=tdp / "w_post_kill",
                    schema_name=schema_name,
                    local_mode=True,
                    post_kill=True,
                    quiesce_receipt_path=quiesce_p,
                    on_before_copy=_dual_write,
                )
                rcpt_ok_p = _write_json(tdp / "rcpt_ok.json", rcpt_ok)
                done = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=rcpt_ok_p,
                    pg_dsn=dsn,
                    schema_name=schema_name,
                    complete_post_kill=True,
                )
                self.assertEqual(done["status"], "ENABLE_OK")
                self.assertFalse(done["reload_pending"])
                self.assertTrue(done["post_kill_recovery_completed"])

                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            f'SELECT date, symbol, trust_strength FROM "{schema_name}".persona_opinions ORDER BY symbol'
                        )
                        self.assertEqual(
                            cur.fetchall(),
                            [("2026-12-22", "2330", 0.8), ("2026-12-22", "2454", 0.92)],
                        )
            finally:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                        cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")

    def test_f1b_live_pg_implicit_kill_when_kv_manually_flipped_d1_only_after_enable_recovers_via_post_kill(
        self,
    ) -> None:
        """F1(b) (SPEC §15-4): Mirror was previously enabled (`__enable__` recorded in PG, even with 0 flushes),
        then someone manually flipped KV directly to `d1_only` (0 `__kill_switch__` rows, no ledger).
        - Direct `enable` MUST fail closed (KV stays `d1_only`).
        - `enable --post-kill` MUST succeed, backfill `__kill_switch__` from KV's `updated_at`, and complete safely!
        """
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(dsn, "CLOUDSQL_TEST_PG_DSN required (fail-closed, never skip).")
        import psycopg  # type: ignore
        import sqlite3

        schema_name = "learning_f1b_manual_kv_test"
        lschema = {
            "schema_version": "stockvision-cloudsql-logical-v2",
            "domain": "learning",
            "source": "prod@20261222",
            "tables": [
                {
                    "name": "persona_opinions",
                    "without_rowid": False,
                    "rowid_alias": None,
                    "autoincrement": False,
                    "columns": [
                        {"name": "date", "decl_type": "TEXT", "pk_pos": 1, "notnull": True},
                        {"name": "symbol", "decl_type": "TEXT", "pk_pos": 2, "notnull": True},
                        {"name": "trust_strength", "decl_type": "REAL", "pk_pos": 0, "notnull": False},
                    ],
                }
            ],
            "sqlite_sequence": [],
        }

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            src_sqlite = tdp / "f1b.sqlite"
            sc = sqlite3.connect(str(src_sqlite))
            sc.execute(
                "CREATE TABLE persona_opinions (date TEXT NOT NULL, symbol TEXT NOT NULL, trust_strength REAL, PRIMARY KEY (date, symbol))"
            )
            sc.execute("INSERT INTO persona_opinions VALUES ('2026-12-22', '2330', 0.77)")
            sc.commit()
            sc.close()

            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                    cur.execute(f'CREATE SCHEMA "{schema_name}"')
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                    cur.execute(
                        """
                        CREATE SCHEMA sv_mirror;
                        CREATE TABLE sv_mirror.applied_flush_v1 (
                          flush_id TEXT PRIMARY KEY,
                          source TEXT NOT NULL,
                          entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
                          d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
                          pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
                          mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
                          applied_at TEXT NOT NULL
                        );
                        CREATE TABLE sv_mirror.reconcile_queue_v1 (
                          id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                          table_name TEXT NOT NULL,
                          key_json TEXT,
                          reason TEXT NOT NULL,
                          enqueued_at TEXT NOT NULL,
                          state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
                        );
                        CREATE TABLE sv_mirror.parity_runs_v1 (
                          run_id TEXT NOT NULL,
                          run_date TEXT NOT NULL,
                          table_name TEXT NOT NULL,
                          level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                          metrics_json TEXT NOT NULL,
                          diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                          status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                          PRIMARY KEY (run_id, table_name, level)
                        );
                        """
                    )
                    cur.execute(
                        f"""
                        CREATE TABLE "{schema_name}".persona_opinions (
                          date TEXT NOT NULL,
                          symbol TEXT NOT NULL,
                          trust_strength DOUBLE PRECISION,
                          legacy_rowid BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE,
                          PRIMARY KEY (date, symbol)
                        );
                        """
                    )

            kv = pma.FileKVStore(tdp / "kv.json")
            base_t = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
            init_enable_t = base_t - dt.timedelta(minutes=40)
            manual_flip_t = base_t - dt.timedelta(minutes=25)
            d1_only_reload_t = base_t - dt.timedelta(minutes=22)
            post_kill_t = base_t - dt.timedelta(minutes=20)
            quiesce_t = base_t - dt.timedelta(minutes=2)

            try:
                # 1. Initial activation succeeds (0 applied flushes, writes `__enable__` to PG)
                init_rcpt = _write_json(
                    tdp / "init.json",
                    _make_receipt(
                        receipt_type="initial_load_g1_g11",
                        started_at=(init_enable_t - dt.timedelta(minutes=5)).isoformat().replace("+00:00", "Z"),
                        completed_at=(init_enable_t - dt.timedelta(minutes=1)).isoformat().replace("+00:00", "Z"),
                        status="PASS",
                        tables_reloaded=["persona_opinions"],
                        run_id="init-f1b",
                    ),
                )
                init_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=init_rcpt,
                    pg_dsn=dsn,
                    schema_name=schema_name,
                    allow_initial_activation=True,
                    now_fn=lambda: init_enable_t,
                )
                self.assertEqual(init_res["status"], "ENABLE_OK")

                # 2. Someone manually flips KV directly to `d1_only` (bypassing `cmd_kill` -> 0 __kill_switch__ rows!)
                kv.put_json(
                    pma.ROUTING_KV_KEY,
                    {
                        "mode": pma.MODE_D1_ONLY,
                        "updated_at": manual_flip_t.isoformat().replace("+00:00", "Z"),
                        "release_ref": FAKE_SHA,
                    },
                )

                # 3. Direct `enable` after d1_only reload MUST FAIL CLOSED!
                rcpt_d1_only = grl.run_gap_reload(
                    dsn=dsn,
                    logical_schema=lschema,
                    source=grl.SqliteSourceBackend(src_sqlite),
                    work_dir=tdp / "w_d1_only",
                    schema_name=schema_name,
                    local_mode=True,
                    utc_now_fn=lambda: d1_only_reload_t,
                )
                rcpt_d1_only_p = _write_json(tdp / "rcpt_d1_only.json", rcpt_d1_only)
                with self.assertRaises(pma.ReceiptGateError) as cm_dir:
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=rcpt_d1_only_p,
                        pg_dsn=dsn,
                        schema_name=schema_name,
                    )
                self.assertIn("--post-kill", str(cm_dir.exception))
                self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_D1_ONLY)

                # 4. `enable --post-kill` MUST SUCCEED, backfill `__kill_switch__`, and complete full recovery!
                pk_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    pg_dsn=dsn,
                    schema_name=schema_name,
                    post_kill=True,
                    now_fn=lambda: post_kill_t,
                )
                self.assertEqual(pk_res["status"], "ENABLE_POST_KILL_PENDING")
                self.assertTrue(pk_res["implicit_kill_backfilled"])
                self.assertEqual(pk_res["backfilled_killed_at"], manual_flip_t.isoformat().replace("+00:00", "Z"))

                inv_p = _write_json(
                    tdp / "inv_f1b.json",
                    {
                        "process_table_lists": {
                            "worker": {"context": "W1", "runtime_learning_writes_possible": True},
                            "controller:service": {"context": "C1", "runtime_learning_writes_possible": True},
                            "controller:pipeline-v2": {"context": "C2", "runtime_learning_writes_possible": True},
                        }
                    },
                )
                ids_p = _write_json(tdp / "ids_f1b.json", {"jobs": {"pipeline-v2": {}}})
                quiesce_p = tdp / "quiesce_f1b.json"
                pma.cmd_quiesce_check(
                    inventory_path=inv_p,
                    identities_path=ids_p,
                    pg_dsn=dsn,
                    out_path=quiesce_p,
                    list_executions_fn=lambda _j, _r: [],
                    now_fn=lambda: quiesce_t,
                )

                rcpt_ok = grl.run_gap_reload(
                    dsn=dsn,
                    logical_schema=lschema,
                    source=grl.SqliteSourceBackend(src_sqlite),
                    work_dir=tdp / "w_post_kill",
                    schema_name=schema_name,
                    local_mode=True,
                    post_kill=True,
                    quiesce_receipt_path=quiesce_p,
                )
                rcpt_ok_p = _write_json(tdp / "rcpt_ok.json", rcpt_ok)
                done = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=rcpt_ok_p,
                    pg_dsn=dsn,
                    schema_name=schema_name,
                    complete_post_kill=True,
                )
                self.assertEqual(done["status"], "ENABLE_OK")
                self.assertFalse(done["reload_pending"])
                self.assertTrue(done["post_kill_recovery_completed"])

                with psycopg.connect(dsn) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            f'SELECT date, symbol, trust_strength FROM "{schema_name}".persona_opinions ORDER BY symbol'
                        )
                        self.assertEqual(cur.fetchall(), [("2026-12-22", "2330", 0.77)])
            finally:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                        cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")

    def test_s1_live_pg_deleted_or_unknown_kv_after_enable_blocks_direct_enable_and_recovers_via_post_kill(
        self,
    ) -> None:
        """CR r6 S1 (live PG16): After initial enable, deleting `db:routing:v1:learning` OR writing an
        unrecognized mode (`mode: "off"`) stops dual-write -> direct `enable` MUST fail closed and
        `enable --post-kill` -> `quiesce-check` -> `gap_reload` -> `--complete-post-kill` MUST converge
        with D1 == PG (including a concurrent write during reload)!"""
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(dsn, "CLOUDSQL_TEST_PG_DSN required (fail-closed, never skip).")
        import psycopg  # type: ignore
        import sqlite3

        schema_name = "learning_s1_non_dual_write_kv_test"
        lschema = {
            "schema_version": "stockvision-cloudsql-logical-v2",
            "domain": "learning",
            "source": "prod@20261223",
            "tables": [
                {
                    "name": "persona_opinions",
                    "without_rowid": False,
                    "rowid_alias": None,
                    "autoincrement": False,
                    "columns": [
                        {"name": "date", "decl_type": "TEXT", "pk_pos": 1, "notnull": True},
                        {"name": "symbol", "decl_type": "TEXT", "pk_pos": 2, "notnull": True},
                        {"name": "trust_strength", "decl_type": "REAL", "pk_pos": 0, "notnull": False},
                    ],
                }
            ],
            "sqlite_sequence": [],
        }

        for scenario in ("deleted_kv_key", "unknown_mode_off"):
            with self.subTest(scenario=scenario):
                with tempfile.TemporaryDirectory() as td:
                    tdp = Path(td)
                    src_sqlite = tdp / f"{scenario}.sqlite"
                    sc = sqlite3.connect(str(src_sqlite))
                    sc.execute(
                        "CREATE TABLE persona_opinions (date TEXT NOT NULL, symbol TEXT NOT NULL, trust_strength REAL, PRIMARY KEY (date, symbol))"
                    )
                    sc.execute("INSERT INTO persona_opinions VALUES ('2026-12-23', '2330', 0.85)")
                    sc.commit()
                    sc.close()

                    with psycopg.connect(dsn, autocommit=True) as conn:
                        with conn.cursor() as cur:
                            cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                            cur.execute(f'CREATE SCHEMA "{schema_name}"')
                            cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                            cur.execute(
                                """
                                CREATE SCHEMA sv_mirror;
                                CREATE TABLE sv_mirror.applied_flush_v1 (
                                  flush_id TEXT PRIMARY KEY,
                                  source TEXT NOT NULL,
                                  entry_count INTEGER NOT NULL CHECK (entry_count >= 0),
                                  d1_changes INTEGER NOT NULL DEFAULT 0 CHECK (d1_changes >= 0),
                                  pg_changes INTEGER NOT NULL DEFAULT 0 CHECK (pg_changes >= 0),
                                  mismatch_count INTEGER NOT NULL DEFAULT 0 CHECK (mismatch_count >= 0),
                                  applied_at TEXT NOT NULL
                                );
                                CREATE TABLE sv_mirror.reconcile_queue_v1 (
                                  id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
                                  table_name TEXT NOT NULL,
                                  key_json TEXT,
                                  reason TEXT NOT NULL,
                                  enqueued_at TEXT NOT NULL,
                                  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))
                                );
                                CREATE TABLE sv_mirror.parity_runs_v1 (
                                  run_id TEXT NOT NULL,
                                  run_date TEXT NOT NULL,
                                  table_name TEXT NOT NULL,
                                  level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                                  metrics_json TEXT NOT NULL,
                                  diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                                  status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                                  PRIMARY KEY (run_id, table_name, level)
                                );
                                """
                            )
                            cur.execute(
                                f"""
                                CREATE TABLE "{schema_name}".persona_opinions (
                                  date TEXT NOT NULL,
                                  symbol TEXT NOT NULL,
                                  trust_strength DOUBLE PRECISION,
                                  legacy_rowid BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE,
                                  PRIMARY KEY (date, symbol)
                                );
                                """
                            )

                    kv = pma.FileKVStore(tdp / "kv.json")
                    base_t = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
                    init_enable_t = base_t - dt.timedelta(minutes=40)
                    off_reload_t = base_t - dt.timedelta(minutes=22)
                    post_kill_t = base_t - dt.timedelta(minutes=20)
                    quiesce_t = base_t - dt.timedelta(minutes=2)

                    try:
                        # 1. Initial activation succeeds (records `__enable__` in PG)
                        init_rcpt = _write_json(
                            tdp / "init.json",
                            _make_receipt(
                                receipt_type="initial_load_g1_g11",
                                started_at=(init_enable_t - dt.timedelta(minutes=5)).isoformat().replace("+00:00", "Z"),
                                completed_at=(init_enable_t - dt.timedelta(minutes=1)).isoformat().replace("+00:00", "Z"),
                                status="PASS",
                                tables_reloaded=["persona_opinions"],
                                run_id=f"init-s1-{scenario}",
                            ),
                        )
                        init_res = pma.cmd_enable(
                            kv=kv,
                            release_ref=FAKE_SHA,
                            logical_schema=lschema,
                            receipt_path=init_rcpt,
                            pg_dsn=dsn,
                            schema_name=schema_name,
                            allow_initial_activation=True,
                            now_fn=lambda: init_enable_t,
                        )
                        self.assertEqual(init_res["status"], "ENABLE_OK")

                        # 2. Someone bypasses `kill` by deleting KV key OR writing unknown `mode: "off"`!
                        if scenario == "deleted_kv_key":
                            (tdp / "kv.json").write_text("{}\n", encoding="utf-8")
                            self.assertIsNone(kv.get_json(pma.ROUTING_KV_KEY))
                        else:
                            kv.put_json(pma.ROUTING_KV_KEY, {"mode": "off"})

                        # 3. Direct `enable` after gap_reload while dual-write is effectively off MUST FAIL CLOSED!
                        rcpt_off = grl.run_gap_reload(
                            dsn=dsn,
                            logical_schema=lschema,
                            source=grl.SqliteSourceBackend(src_sqlite),
                            work_dir=tdp / "w_off",
                            schema_name=schema_name,
                            local_mode=True,
                            utc_now_fn=lambda: off_reload_t,
                        )
                        rcpt_off_p = _write_json(tdp / "rcpt_off.json", rcpt_off)
                        with self.assertRaises(pma.ReceiptGateError) as cm_dir:
                            pma.cmd_enable(
                                kv=kv,
                                release_ref=FAKE_SHA,
                                logical_schema=lschema,
                                receipt_path=rcpt_off_p,
                                pg_dsn=dsn,
                                schema_name=schema_name,
                            )
                        self.assertIn("--post-kill", str(cm_dir.exception))

                        # 4. `enable --post-kill` succeeds, backfills `__kill_switch__`, and completes safe recovery!
                        pk_res = pma.cmd_enable(
                            kv=kv,
                            release_ref=FAKE_SHA,
                            logical_schema=lschema,
                            pg_dsn=dsn,
                            schema_name=schema_name,
                            post_kill=True,
                            now_fn=lambda: post_kill_t,
                        )
                        self.assertEqual(pk_res["status"], "ENABLE_POST_KILL_PENDING")
                        self.assertTrue(pk_res["implicit_kill_backfilled"])
                        self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

                        inv_p = _write_json(
                            tdp / "inv_s1.json",
                            {
                                "process_table_lists": {
                                    "worker": {"context": "W1", "runtime_learning_writes_possible": True},
                                    "controller:service": {"context": "C1", "runtime_learning_writes_possible": True},
                                    "controller:pipeline-v2": {"context": "C2", "runtime_learning_writes_possible": True},
                                }
                            },
                        )
                        ids_p = _write_json(tdp / "ids_s1.json", {"jobs": {"pipeline-v2": {}}})
                        quiesce_p = tdp / "quiesce_s1.json"
                        pma.cmd_quiesce_check(
                            inventory_path=inv_p,
                            identities_path=ids_p,
                            pg_dsn=dsn,
                            out_path=quiesce_p,
                            list_executions_fn=lambda _j, _r: [],
                            now_fn=lambda: quiesce_t,
                        )

                        def _dual_write(tname: str) -> None:
                            if tname == "persona_opinions":
                                c = sqlite3.connect(str(src_sqlite))
                                c.execute("INSERT INTO persona_opinions VALUES ('2026-12-23', '2454', 0.93)")
                                c.commit()
                                c.close()
                                with psycopg.connect(dsn) as pgc:
                                    with pgc.cursor() as cur:
                                        cur.execute(
                                            f'INSERT INTO "{schema_name}".persona_opinions '
                                            "(date, symbol, trust_strength, legacy_rowid) VALUES ('2026-12-23', '2454', 0.93, 2)"
                                        )
                                    pgc.commit()

                        rcpt_ok = grl.run_gap_reload(
                            dsn=dsn,
                            logical_schema=lschema,
                            source=grl.SqliteSourceBackend(src_sqlite),
                            work_dir=tdp / "w_post_kill",
                            schema_name=schema_name,
                            local_mode=True,
                            post_kill=True,
                            quiesce_receipt_path=quiesce_p,
                            on_before_copy=_dual_write,
                        )
                        rcpt_ok_p = _write_json(tdp / "rcpt_ok.json", rcpt_ok)
                        done = pma.cmd_enable(
                            kv=kv,
                            release_ref=FAKE_SHA,
                            logical_schema=lschema,
                            receipt_path=rcpt_ok_p,
                            pg_dsn=dsn,
                            schema_name=schema_name,
                            complete_post_kill=True,
                        )
                        self.assertEqual(done["status"], "ENABLE_OK")
                        self.assertFalse(done["reload_pending"])
                        self.assertTrue(done["post_kill_recovery_completed"])

                        with psycopg.connect(dsn) as conn:
                            with conn.cursor() as cur:
                                cur.execute(
                                    f'SELECT date, symbol, trust_strength FROM "{schema_name}".persona_opinions ORDER BY symbol'
                                )
                                self.assertEqual(
                                    cur.fetchall(),
                                    [("2026-12-23", "2330", 0.85), ("2026-12-23", "2454", 0.93)],
                                )
                    finally:
                        with psycopg.connect(dsn, autocommit=True) as conn:
                            with conn.cursor() as cur:
                                cur.execute(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
                                cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")

    def test_r8_live_pg_runbook_docstring_sql_executes_verbatim_for_f1_and_f2(self) -> None:
        """CR r8 F1 & F2 (live PG16): Extract ALL SQL statements directly from `pg_mirror_activate.__doc__`
        (§7 daily/weekly SELECT & DELETE unblock queries + §8 unexpected vacuous SELECT query) and execute
        them verbatim against live PG16!

        Proves:
          1. §8 unexpected vacuous SELECT returns ONLY `window_empty_both_sides` tables (excludes expected
             `table_empty`, `no_new_rows_since:...`, non-vacuous `skipped`, and other dates).
          2. §7 daily SELECT & DELETE match and remove ONLY target-date `daily` (`L0`/`L1`/`L2`) `diff`
             data-table rows while preserving ALL `__*` control rows (even with `status='diff'`), `ok`/vacuous
             rows, `weekly` rows, and other dates.
          3. §7 weekly SELECT & DELETE match and remove ONLY target-date `weekly` `diff` data-table rows
             while preserving ALL `__*` control rows, `ok`/vacuous rows, and other dates.
        """
        dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
        self.assertTrue(dsn, "CLOUDSQL_TEST_PG_DSN required (fail-closed, never skip).")
        import psycopg  # type: ignore
        import re as _re

        doc = pma.__doc__ or ""
        sql_blocks = [
            m.group(0).strip()
            for m in _re.finditer(
                r"(?m)^[ ]{10,}(?:SELECT|DELETE)\b[^`]*?FROM\s+sv_mirror\.parity_runs_v1[^`]*?;",
                doc,
            )
        ]
        # Expect exact 5 SQL statements in docstring order:
        # [0] daily SELECT, [1] daily DELETE, [2] weekly SELECT, [3] weekly DELETE, [4] §8 vacuous SELECT
        self.assertEqual(
            len(sql_blocks),
            5,
            f"Expected 5 SQL blocks in pg_mirror_activate.__doc__, extracted {len(sql_blocks)}: {sql_blocks!r}",
        )
        daily_select_sql, daily_delete_sql, weekly_select_sql, weekly_delete_sql, vacuous_select_sql = [
            s.replace("<YYYY-MM-DD>", "2026-12-30") for s in sql_blocks
        ]
        self.assertTrue(daily_select_sql.startswith("SELECT"))
        self.assertTrue(daily_delete_sql.startswith("DELETE"))
        self.assertTrue(weekly_select_sql.startswith("SELECT"))
        self.assertTrue(weekly_delete_sql.startswith("DELETE"))
        self.assertTrue(vacuous_select_sql.startswith("SELECT"))

        with psycopg.connect(dsn, autocommit=True) as conn:
            with conn.cursor() as cur:
                cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")
                cur.execute(
                    """
                    CREATE SCHEMA sv_mirror;
                    CREATE TABLE sv_mirror.parity_runs_v1 (
                      run_id TEXT NOT NULL,
                      run_date TEXT NOT NULL,
                      table_name TEXT NOT NULL,
                      level TEXT NOT NULL CHECK (level IN ('L0', 'L1', 'L2', 'weekly')),
                      metrics_json TEXT NOT NULL,
                      diff_count INTEGER NOT NULL DEFAULT 0 CHECK (diff_count >= 0),
                      status TEXT NOT NULL CHECK (status IN ('ok', 'diff', 'error', 'skipped')),
                      PRIMARY KEY (run_id, table_name, level)
                    );
                    """
                )

        try:
            seed_rows = [
                # Target date (2026-12-30) daily diffs (multi-char table names that `NOT LIKE '__%'` previously MISSED!)
                ("run-d1", "2026-12-30", "predictions", "L0", '{"diff":2}', 2, "diff"),
                ("run-d1", "2026-12-30", "predictions", "L1", '{"diff":1}', 1, "diff"),
                ("run-d1", "2026-12-30", "strategy_decision_log", "L2", '{"diff":3}', 3, "diff"),
                # Target date daily ok
                ("run-d1", "2026-12-30", "persona_opinions", "L0", '{"ok":true}', 0, "ok"),
                # Target date weekly diff & ok
                ("run-w1", "2026-12-30", "predictions", "weekly", '{"diff":5}', 5, "diff"),
                ("run-w1", "2026-12-30", "persona_opinions", "weekly", '{"ok":true}', 0, "ok"),
                # Target date control marker rows (including synthetic status='diff' to prove left(table_name,2)<>'__' protects them!)
                ("post-kill-pending-1", "2026-12-30", "__reload_pending__", "L0", '{"event":"reload_pending"}', 0, "skipped"),
                ("kill-1", "2026-12-30", "__kill_switch__", "L0", '{"event":"kill_switch"}', 0, "skipped"),
                ("ctrl-diff-d", "2026-12-30", "__ctrl_sentinel__", "L0", '{"event":"sentinel"}', 1, "diff"),
                ("ctrl-diff-w", "2026-12-30", "__ctrl_sentinel__", "weekly", '{"event":"sentinel"}', 1, "diff"),
                # Prior date (2026-12-29) daily & weekly diffs (MUST remain untouched!)
                ("run-prev-d", "2026-12-29", "predictions", "L0", '{"diff":4}', 4, "diff"),
                ("run-prev-w", "2026-12-29", "predictions", "weekly", '{"diff":6}', 6, "diff"),
                # Target date vacuous rows: 1 unexpected (`window_empty_both_sides`) + 2 expected + 1 non-vacuous skipped
                (
                    "run-d1",
                    "2026-12-30",
                    "price_horizon_labels_v1",
                    "L1",
                    json.dumps({"parity_status": "vacuous", "vacuous": True, "vacuous_reason": "window_empty_both_sides"}),
                    0,
                    "skipped",
                ),
                (
                    "run-d1",
                    "2026-12-30",
                    "price_horizon_labels_v1",
                    "L2",
                    json.dumps({"parity_status": "vacuous", "vacuous": True, "vacuous_reason": "window_empty_both_sides"}),
                    0,
                    "skipped",
                ),
                (
                    "run-d1",
                    "2026-12-30",
                    "stock_memories",
                    "L1",
                    json.dumps({"parity_status": "vacuous", "vacuous": True, "vacuous_reason": "table_empty"}),
                    0,
                    "skipped",
                ),
                (
                    "run-d1",
                    "2026-12-30",
                    "ipo_shadow_batches_v1",
                    "L1",
                    json.dumps({"parity_status": "vacuous", "vacuous": True, "vacuous_reason": "no_new_rows_since:2026-12-10"}),
                    0,
                    "skipped",
                ),
                (
                    "run-d1",
                    "2026-12-30",
                    "skipped_other_table",
                    "L0",
                    json.dumps({"reason": "layer_error"}),
                    0,
                    "skipped",
                ),
                # Prior date unexpected vacuous (MUST NOT match 2026-12-30 query)
                (
                    "run-prev-d",
                    "2026-12-29",
                    "meta_shadow_decisions",
                    "L1",
                    json.dumps({"parity_status": "vacuous", "vacuous": True, "vacuous_reason": "window_empty_both_sides"}),
                    0,
                    "skipped",
                ),
            ]
            with psycopg.connect(dsn) as conn:
                with conn.cursor() as cur:
                    cur.executemany(
                        """
                        INSERT INTO sv_mirror.parity_runs_v1
                          (run_id, run_date, table_name, level, metrics_json, diff_count, status)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        """,
                        seed_rows,
                    )
                conn.commit()

                # 1. Execute §8 unexpected vacuous SELECT verbatim
                with conn.cursor() as cur:
                    cur.execute(vacuous_select_sql)
                    vac_tables = [r[0] for r in cur.fetchall()]
                self.assertEqual(vac_tables, ["price_horizon_labels_v1"])

                # 2. Execute §7 daily SELECT verbatim -> must find ALL 3 daily diff data-table rows, 0 control/weekly/other-date
                with conn.cursor() as cur:
                    cur.execute(daily_select_sql)
                    daily_found = sorted((r[2], r[3], r[4]) for r in cur.fetchall())
                self.assertEqual(
                    daily_found,
                    [
                        ("predictions", "L0", 2),
                        ("predictions", "L1", 1),
                        ("strategy_decision_log", "L2", 3),
                    ],
                )

                # 3. Execute §7 daily DELETE verbatim -> removes ONLY those 3 rows!
                with conn.cursor() as cur:
                    cur.execute(daily_delete_sql)
                    self.assertEqual(cur.rowcount, 3)
                conn.commit()

                with conn.cursor() as cur:
                    cur.execute(daily_select_sql)
                    self.assertEqual(cur.fetchall(), [])
                    # Control rows, other date diffs, daily ok, vacuous, and weekly diff MUST remain intact!
                    cur.execute("SELECT COUNT(*) FROM sv_mirror.parity_runs_v1 WHERE left(table_name, 2) = '__'")
                    self.assertEqual(int(cur.fetchone()[0]), 4)
                    cur.execute("SELECT COUNT(*) FROM sv_mirror.parity_runs_v1 WHERE run_date = '2026-12-29' AND status = 'diff'")
                    self.assertEqual(int(cur.fetchone()[0]), 2)

                # 4. Execute §7 weekly SELECT verbatim -> must find ONLY 2026-12-30 weekly diff data-table row!
                with conn.cursor() as cur:
                    cur.execute(weekly_select_sql)
                    weekly_found = sorted((r[2], r[3], r[4]) for r in cur.fetchall())
                self.assertEqual(weekly_found, [("predictions", "weekly", 5)])

                # 5. Execute §7 weekly DELETE verbatim -> removes ONLY that 1 weekly diff row!
                with conn.cursor() as cur:
                    cur.execute(weekly_delete_sql)
                    self.assertEqual(cur.rowcount, 1)
                conn.commit()

                with conn.cursor() as cur:
                    cur.execute(weekly_select_sql)
                    self.assertEqual(cur.fetchall(), [])
                    # Control rows, other date diffs, ok rows, and vacuous rows ALL remain intact!
                    cur.execute("SELECT COUNT(*) FROM sv_mirror.parity_runs_v1 WHERE left(table_name, 2) = '__'")
                    self.assertEqual(int(cur.fetchone()[0]), 4)
                    cur.execute("SELECT COUNT(*) FROM sv_mirror.parity_runs_v1 WHERE run_date = '2026-12-29' AND status = 'diff'")
                    self.assertEqual(int(cur.fetchone()[0]), 2)
                    cur.execute("SELECT COUNT(*) FROM sv_mirror.parity_runs_v1 WHERE run_date = '2026-12-30' AND status = 'ok'")
                    self.assertEqual(int(cur.fetchone()[0]), 2)
                    cur.execute(vacuous_select_sql)
                    self.assertEqual([r[0] for r in cur.fetchall()], ["price_horizon_labels_v1"])
        finally:
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
