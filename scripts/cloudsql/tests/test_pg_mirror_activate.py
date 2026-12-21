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


def _make_receipt(
    *,
    receipt_type: str = "gap_reload",
    completed_at: str = "2026-12-30T12:00:00Z",
    status: str = "GAP_RELOAD_OK",
    diff_count: int = 0,
    domain: str = "learning",
    tables_reloaded: list[str] | None = None,
    run_id: str = "run-test-1",
) -> dict[str, Any]:
    tbls = list(SAMPLE_TABLES) if tables_reloaded is None else list(tables_reloaded)
    return {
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
    pending_reconcile_queue: int = 0,
):
    """Context manager stacking PG mocks for offline cmd_enable unit tests."""
    from contextlib import ExitStack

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
        mock.patch.object(pma, "_pg_count_pending_reconcile_queue", return_value=pending_reconcile_queue)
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
        ):
            self.assertIn(token, doc)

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

            # 3. Stale receipt BEFORE kill -> REFUSED
            stale_before_obj = _make_receipt(completed_at="2026-12-30T11:59:59Z", run_id="r-stale-1")
            stale_before = _write_json(tdp / "stale_before.json", stale_before_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"r-stale-1": stale_before_obj}):
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=stale_before,
                        ledger=ledger,
                        pg_dsn=local_dsn,
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

            # 4. Equal timestamp receipt -> REFUSED (must be strictly >)
            stale_eq_obj = _make_receipt(completed_at="2026-12-30T12:00:00Z", run_id="r-stale-eq")
            stale_eq = _write_json(tdp / "stale_eq.json", stale_eq_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"r-stale-eq": stale_eq_obj}):
                with self.assertRaises(pma.ReceiptGateError):
                    pma.cmd_enable(
                        kv=kv,
                        release_ref=FAKE_SHA,
                        logical_schema=lschema,
                        receipt_path=stale_eq,
                        ledger=ledger,
                        pg_dsn=local_dsn,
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
                    with _mock_pg_enable_patches():
                        with self.assertRaises(pma.ReceiptGateError):
                            pma.cmd_enable(
                                kv=kv,
                                release_ref=FAKE_SHA,
                                logical_schema=lschema,
                                receipt_path=p,
                                ledger=ledger,
                                pg_dsn=local_dsn,
                                now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                            )

            # 7. Fresh full-coverage gap_reload receipt (> kill) cross-checked in PG -> ALLOWED!
            fresh_obj = _make_receipt(receipt_type="gap_reload", completed_at="2026-12-30T12:05:00Z", status="GAP_RELOAD_OK", run_id="gap-ok-7")
            fresh_rec = _write_json(tdp / "fresh_gap.json", fresh_obj)
            with _mock_pg_enable_patches(pg_receipts_map={"gap-ok-7": fresh_obj}):
                res_ok = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=fresh_rec,
                    ledger=ledger,
                    pg_dsn=local_dsn,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
            self.assertEqual(res_ok["status"], "ENABLE_OK")
            self.assertTrue(res_ok["receipt_verified"]["pg_cross_checked"])
            self.assertEqual(res_ok["receipt_verified"]["tables_covered"], len(SAMPLE_TABLES))
            self.assertEqual(kv.get_json(pma.ROUTING_KV_KEY)["mode"], pma.MODE_DUAL_WRITE)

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

                # 6. F4(a): Partial 1-table PG receipt MUST NOT unlock enable!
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
                        now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                    )

                # 8. Valid full-coverage post-kill receipt in PG -> enable succeeds (both PG-only & file cross-checked)!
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
                    _make_receipt(completed_at="2026-12-30T12:05:00Z", run_id="gap-full-ok-1"),
                )
                en_res = pma.cmd_enable(
                    kv=kv,
                    release_ref=FAKE_SHA,
                    logical_schema=lschema,
                    receipt_path=matching_file,
                    pg_dsn=dsn,
                    now_fn=_fixed_clock("2026-12-30T12:10:00Z"),
                )
                self.assertEqual(en_res["status"], "ENABLE_OK")
                self.assertTrue(en_res["receipt_verified"]["pg_cross_checked"])
                self.assertEqual(en_res["receipt_verified"]["tables_covered"], len(SAMPLE_TABLES))
        finally:
            server.shutdown()
            server.server_close()
            with psycopg.connect(dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("DROP SCHEMA IF EXISTS sv_mirror CASCADE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
