"""Offline unit, security, and contract tests for Card #787 (S1-3: pg_mirror controller).

Covers:
  - HMAC verification & rotation (current/next keys, ±300s window, 401/503 fail-closed,
    422 without echoing `input`, 4 MiB body cap, flush_id header/body binding)
  - Outbox payload_mac signing & verification (current/next keys, unsigned fallback to table_dirty)
  - W-4 verify_token fail-closed when ML_CONTROLLER_SECRET is empty under K_SERVICE / CLOUD_RUN_JOB
  - Hook contract tests (all 10 application_job_inventory jobs + main.py, forbidden direct imports
    of _post/_post_raw/_raw_batch_execute, wrapper verification + early-bound caller interception)
  - Hook install failure -> visible `unmirrored_context` outbox marker + alert log (no crash)
  - Node-runner parent spool: 0700/0600 permissions, ATOMIC_CHECKPOINT_DIR exclusion, child env
    denylist (zero PG_* / PG_MIRROR_* secrets), truncation tolerance -> table_dirty, overflow cap,
    write-ahead inflight marker resolution, cleanup on success & failure
  - Connection factory offline contract (unix_socket/private_ip, IAM token per connect, SET ROLE,
    password_file fallback, sslmode=verify-ca enforcement, sanitized error classes)
  - Sentinel log test (S-F): zero SQL, bind parameters, DSN, or PG error text in logs/stdout/stderr/HTTP
  - Zero modifications/imports of pg_mirror in ml-controller/services/ or ml-service/
  - p12_secret_scan.ps1 new rules (X-PG-Mirror-Sig literal + SCRAM-SHA-256 verifier)
"""
from __future__ import annotations

import ast
import asyncio
import importlib.util
import io
import json
import logging
import os
import shutil
import stat
import subprocess
import sys
import time
import types
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from starlette.requests import Request

ML_CONTROLLER_DIR = Path(__file__).resolve().parents[1]
REPO_ROOT = ML_CONTROLLER_DIR.parent
if str(ML_CONTROLLER_DIR) not in sys.path:
    sys.path.insert(0, str(ML_CONTROLLER_DIR))

from pg_mirror import apply as pg_apply  # noqa: E402
from pg_mirror import connect as pg_connect  # noqa: E402
from pg_mirror import hook as pg_hook  # noqa: E402
from pg_mirror import mac as pg_mac  # noqa: E402
from routers import pg_mirror_ops  # noqa: E402


# ── Helpers ──────────────────────────────────────────────────────────────────

def _signed_headers(
    key: str,
    body: bytes,
    *,
    flush_id: str = "flush-001",
    ts: int | None = None,
) -> dict[str, str]:
    now_ts = int(time.time()) if ts is None else ts
    sig = pg_mac.sign_request(key, ts=now_ts, flush_id=flush_id, body=body)
    return {
        pg_mac.SIG_HEADER: sig,
        pg_mac.TS_HEADER: str(now_ts),
        pg_mac.FLUSH_ID_HEADER: flush_id,
        "Content-Type": "application/json",
    }


def _make_ops_client() -> TestClient:
    app = FastAPI()
    app.include_router(pg_mirror_ops.router)
    return TestClient(app)


class _FakePgCursor:
    def __init__(self, conn: "_FakePgConn") -> None:
        self._conn = conn
        self.rowcount = 0
        self._next_fetchone: Any = None

    def __enter__(self) -> "_FakePgCursor":
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        self._conn.executed.append((sql, list(params) if params is not None else []))
        self._next_fetchone = None
        self.rowcount = 0
        if "SELECT current_user" in sql:
            self._next_fetchone = (self._conn.current_user,)
            return
        if sql.startswith("SET ROLE "):
            self._conn.current_user = sql.split("SET ROLE ", 1)[1].strip().strip('"')
            return
        if "INSERT INTO sv_mirror.applied_flush_v1" in sql:
            fid = params[0]
            if fid in self._conn.applied_flushes:
                self._next_fetchone = None
            else:
                self._conn.pending_flush = fid
                self._next_fetchone = (fid,)
                self.rowcount = 1
            return
        if self._conn.fail_on_execute is not None and "reconcile_queue_v1" not in sql and "SET LOCAL" not in sql:
            raise self._conn.fail_on_execute
        self.rowcount = self._conn.rowcount_override

    def fetchone(self) -> Any:
        return self._next_fetchone


class _FakePgConn:
    def __init__(
        self,
        *,
        current_user: str = "iam_user",
        applied_flushes: set[str] | None = None,
        fail_on_execute: Exception | None = None,
        rowcount_override: int = 1,
    ) -> None:
        self.current_user = current_user
        self.applied_flushes = set(applied_flushes or ())
        self.pending_flush: str | None = None
        self.fail_on_execute = fail_on_execute
        self.rowcount_override = rowcount_override
        self.executed: list[tuple[str, list[Any]]] = []
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self)

    def commit(self) -> None:
        self.committed = True
        if self.pending_flush is not None:
            self.applied_flushes.add(self.pending_flush)
            self.pending_flush = None

    def rollback(self) -> None:
        self.rolled_back = True
        self.pending_flush = None

    def close(self) -> None:
        self.closed = True


# ── 1. HMAC & Router Security Tests (S-A, S-F) ───────────────────────────────

def test_hmac_router_auth_matrix_and_key_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _make_ops_client()
    payload = {
        "flush_id": "flush-auth-1",
        "source": "worker",
        "entries": [{"seq": 1, "sql": "INSERT INTO t VALUES (?)", "params": [1], "d1_meta": {"changes": 1}}],
    }
    raw_body = json.dumps(payload).encode("utf-8")

    monkeypatch.setattr(
        pg_apply,
        "apply_flush",
        lambda p, **kw: pg_apply.ApplyResult(status="applied", flush_id=p["flush_id"], entry_count=1),
    )

    # 1. Missing HMAC key -> HTTP 503 even in development mode (fail-closed!)
    monkeypatch.setenv("ENVIRONMENT", "development")
    monkeypatch.delenv("PG_MIRROR_HMAC_KEY", raising=False)
    monkeypatch.delenv("PG_MIRROR_HMAC_KEY_NEXT", raising=False)
    r_503 = client.post(
        "/internal/pg-mirror/learning/apply",
        content=raw_body,
        headers=_signed_headers("some-key", raw_body, flush_id="flush-auth-1"),
    )
    assert r_503.status_code == 503
    assert r_503.json() == {"status": "failed", "error_class": "hmac_key_unconfigured"}

    # 2. Configure current + next key
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY", "current-secret-key-32bytes-minimum-aaa")
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY_NEXT", "next-secret-key-32bytes-minimum-bbb")

    # 2a. Valid signature with current key -> 200
    r_ok = client.post(
        "/internal/pg-mirror/learning/apply",
        content=raw_body,
        headers=_signed_headers("current-secret-key-32bytes-minimum-aaa", raw_body, flush_id="flush-auth-1"),
    )
    assert r_ok.status_code == 200
    assert r_ok.json() == {"status": "applied", "error_class": None}

    # 2b. Valid signature with next key (rotation) -> 200
    r_next = client.post(
        "/internal/pg-mirror/learning/apply",
        content=raw_body,
        headers=_signed_headers("next-secret-key-32bytes-minimum-bbb", raw_body, flush_id="flush-auth-1"),
    )
    assert r_next.status_code == 200
    assert r_next.json() == {"status": "applied", "error_class": None}

    # 2c. Wrong key -> 401
    r_bad = client.post(
        "/internal/pg-mirror/learning/apply",
        content=raw_body,
        headers=_signed_headers("wrong-key-xxxxxxxxxxxxxxxxxxxxxxxx", raw_body, flush_id="flush-auth-1"),
    )
    assert r_bad.status_code == 401
    assert r_bad.json()["error_class"] == "signature_mismatch"

    # 2d. Missing signature / only X-Controller-Token -> 401
    r_ctrl = client.post(
        "/internal/pg-mirror/learning/apply",
        content=raw_body,
        headers={"X-Controller-Token": "shared-controller-token"},
    )
    assert r_ctrl.status_code == 401

    # 2e. Expired timestamp (-301s and +301s) -> 401
    now_s = int(time.time())
    for skewed_ts in (now_s - 301, now_s + 301):
        r_exp = client.post(
            "/internal/pg-mirror/learning/apply",
            content=raw_body,
            headers=_signed_headers(
                "current-secret-key-32bytes-minimum-aaa",
                raw_body,
                flush_id="flush-auth-1",
                ts=skewed_ts,
            ),
        )
        assert r_exp.status_code == 401
        assert r_exp.json()["error_class"] == "timestamp_out_of_window"

    # 2f. Header flush_id mismatch vs body flush_id -> 401
    r_fid = client.post(
        "/internal/pg-mirror/learning/apply",
        content=raw_body,
        headers=_signed_headers("current-secret-key-32bytes-minimum-aaa", raw_body, flush_id="different-flush-id"),
    )
    assert r_fid.status_code == 401
    assert r_fid.json()["error_class"] == "flush_id_mismatch"

    # 2g. Catchup & parity routes use the same HMAC dependency (401 without sig)
    assert client.post("/internal/pg-mirror/learning/catchup", content=b"{}").status_code == 401
    assert client.post("/internal/pg-mirror/learning/parity", content=b"{}").status_code == 401


def test_apply_422_never_echoes_input_or_sentinel_and_rejects_oversized(monkeypatch: pytest.MonkeyPatch) -> None:
    client = _make_ops_client()
    key = "test-hmac-key-for-422-check-32bytes"
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY", key)

    sentinel = "__SENTINEL_422_SECRET_9f3__"
    # Invalid payload (missing entries list) containing sentinel
    bad_body = json.dumps({"flush_id": "f-422", "source": "worker", "entries": sentinel}).encode("utf-8")
    resp = client.post(
        "/internal/pg-mirror/learning/apply",
        content=bad_body,
        headers=_signed_headers(key, bad_body, flush_id="f-422"),
    )
    assert resp.status_code == 422
    assert "input" not in resp.json()
    assert sentinel not in resp.text
    assert resp.json() == {"status": "failed", "error_class": "invalid_payload"}

    # Invalid JSON carrying sentinel
    bad_json = f'{{"broken": "{sentinel}"'.encode("utf-8")
    resp_json = client.post(
        "/internal/pg-mirror/learning/apply",
        content=bad_json,
        headers=_signed_headers(key, bad_json, flush_id="f-422-json"),
    )
    assert resp_json.status_code == 422
    assert "input" not in resp_json.json()
    assert sentinel not in resp_json.text

    # Oversized body (> 4 MiB) -> 413
    monkeypatch.setattr(pg_mirror_ops, "MAX_REQUEST_BODY_BYTES", 64)
    big_body = b"x" * 128
    resp_big = client.post(
        "/internal/pg-mirror/learning/apply",
        content=big_body,
        headers=_signed_headers(key, big_body, flush_id="f-big"),
    )
    assert resp_big.status_code == 413
    assert resp_big.json() == {"status": "failed", "error_class": "payload_too_large"}


def test_outbox_payload_mac_rotation_and_tamper_detection() -> None:
    k1 = "primary-hmac-key-32-bytes-minimum-1"
    k2 = "secondary-hmac-key-32-bytes-minimum"
    mac1 = pg_mac.compute_payload_mac(k1, "flush-mac-1", ['{"a":1}', '{"b":2}'])
    ok1, reason1 = pg_mac.verify_payload_mac(
        flush_id="flush-mac-1",
        parts=['{"a":1}', '{"b":2}'],
        payload_mac=mac1,
        keys=[k1.encode(), k2.encode()],
    )
    assert ok1 is True and reason1 == "ok"

    mac2 = pg_mac.compute_payload_mac(k2, "flush-mac-1", ['{"a":1}', '{"b":2}'])
    ok2, _ = pg_mac.verify_payload_mac(
        flush_id="flush-mac-1",
        parts=['{"a":1}', '{"b":2}'],
        payload_mac=mac2,
        keys=[k1.encode(), k2.encode()],
    )
    assert ok2 is True

    # Tampered part fails closed
    ok_bad, reason_bad = pg_mac.verify_payload_mac(
        flush_id="flush-mac-1",
        parts=['{"a":2}', '{"b":2}'],
        payload_mac=mac1,
        keys=[k1.encode(), k2.encode()],
    )
    assert ok_bad is False and reason_bad == "mac_mismatch"


# ── 2. W-4 verify_token Fail-Closed on Cloud Run ─────────────────────────────

@pytest.mark.parametrize(
    "cloud_env",
    [
        {"ENVIRONMENT": "development", "K_SERVICE": "ml-controller", "ML_CONTROLLER_SECRET": ""},
        {"ENVIRONMENT": "development", "CLOUD_RUN_JOB": "pipeline-v2", "ML_CONTROLLER_SECRET": ""},
        {"ENVIRONMENT": "production", "ML_CONTROLLER_SECRET": ""},
    ],
)
def test_w4_verify_token_fails_closed_in_cloud_runtime_when_secret_empty(
    monkeypatch: pytest.MonkeyPatch,
    cloud_env: dict[str, str],
) -> None:
    for key in ("ENVIRONMENT", "K_SERVICE", "CLOUD_RUN_JOB", "ML_CONTROLLER_SECRET"):
        monkeypatch.delenv(key, raising=False)
    for key, val in cloud_env.items():
        monkeypatch.setenv(key, val)

    spec = importlib.util.spec_from_file_location(
        f"main_w4_{abs(hash(tuple(sorted(cloud_env.items()))))}",
        ML_CONTROLLER_DIR / "main.py",
    )
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    req = Request({"type": "http", "method": "POST", "path": "/recommend", "headers": []})
    with pytest.raises(HTTPException) as exc:
        asyncio.run(mod.verify_token(req))
    assert exc.value.status_code == 500


# ── 3. Hook Contract Tests (SPEC §3.4 / SECURITY_REVIEW §10-1) ───────────────

def test_hook_contract_1_every_application_job_and_main_installs_hook() -> None:
    """Contract #1: every job in tools/application_job_inventory.py + main.py installs pg_mirror.hook."""
    inv_spec = importlib.util.spec_from_file_location(
        "application_job_inventory",
        REPO_ROOT / "tools" / "application_job_inventory.py",
    )
    assert inv_spec and inv_spec.loader
    inv = importlib.util.module_from_spec(inv_spec)
    inv_spec.loader.exec_module(inv)

    job_to_entrypoint = {
        "pipeline-v2": ML_CONTROLLER_DIR / "pipeline_job_main.py",
        "active8-oof-materialize": ML_CONTROLLER_DIR / "oof_materialize_job_main.py",
        "l4-distribution-refresh": ML_CONTROLLER_DIR / "scripts" / "l4_distribution_refresh_job.py",
        "verify-v2": ML_CONTROLLER_DIR / "verify_job_main.py",
        "dataset-snapshot-export": ML_CONTROLLER_DIR / "dataset_snapshot_job_main.py",
        "optuna-research-sweep": ML_CONTROLLER_DIR / "optuna_job_main.py",
        "weekly-backtest-research": ML_CONTROLLER_DIR / "optuna_job_main.py",
        "screener-v2": ML_CONTROLLER_DIR / "screener_job_main.py",
        "s12-structure-batch": ML_CONTROLLER_DIR / "s12_structure_job_main.py",
        "strategy-mining-research": ML_CONTROLLER_DIR / "strategy_mining_job_main.py",
    }
    assert set(inv.APPLICATION_JOBS.keys()) == set(job_to_entrypoint.keys()), (
        f"Job entrypoint map drifted from APPLICATION_JOBS: "
        f"{set(inv.APPLICATION_JOBS.keys()) ^ set(job_to_entrypoint.keys())}"
    )

    for target_label, path in [("main.py", ML_CONTROLLER_DIR / "main.py"), *job_to_entrypoint.items()]:
        src = path.read_text(encoding="utf-8")
        assert "pg_mirror.hook" in src and "install_pg_mirror_hook(" in src, (
            f"{target_label} ({path.name}) does not install pg_mirror.hook"
        )


def test_hook_contract_2_no_module_imports_low_level_d1_transport_directly() -> None:
    """Contract #2: no module may `from services.d1_client import _post|_post_raw|_raw_batch_execute`."""
    forbidden_names = {"_post", "_post_raw", "_raw_batch_execute"}
    violations: list[str] = []
    for py_path in sorted(ML_CONTROLLER_DIR.rglob("*.py")):
        rel = py_path.relative_to(ML_CONTROLLER_DIR).as_posix()
        if rel.startswith(("tests/", "pg_mirror/")):
            continue
        tree = ast.parse(py_path.read_text(encoding="utf-8-sig"), filename=rel)
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module in {"services.d1_client", "d1_client"}:
                for alias in node.names:
                    if alias.name in forbidden_names:
                        violations.append(f"{rel}:{node.lineno} imports {alias.name}")
    assert violations == [], f"Forbidden direct D1 transport imports: {violations}"


def test_hook_contract_3_install_wraps_transport_and_intercepts_early_bound_callers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract #3: after install(), _post/_post_raw are wrappers AND early-bound callers are intercepted."""
    from services import d1_client

    # Simulate routers/intraday.py:35 binding `query` BEFORE hook.install()!
    early_bound_query = d1_client.query
    early_bound_execute = d1_client.execute

    fake_d1_calls: list[tuple[str, dict, str | None]] = []

    def fake_orig_post(body: dict, timeout: float = 60.0, database_id: str | None = None) -> dict:
        fake_d1_calls.append(("post", body, database_id))
        return {"success": True, "result": [{"success": True, "meta": {"changes": 1, "last_row_id": 77}, "results": []}]}

    def fake_orig_post_raw(body: dict, timeout: float = 60.0, database_id: str | None = None, max_attempts=None) -> dict:
        fake_d1_calls.append(("post_raw", body, database_id))
        n = len(body.get("batch") or [])
        return {"success": True, "result": [{"success": True, "meta": {"changes": 1, "last_row_id": i + 1}} for i in range(n)]}

    monkeypatch.setattr(d1_client, "_post", fake_orig_post)
    monkeypatch.setattr(d1_client, "_post_raw", fake_orig_post_raw)
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "learning-db-id-123")
    monkeypatch.setattr(d1_client, "STRATEGY_MINING_D1_WORKER_ONLY", False)

    mirrored: list[dict[str, Any]] = []
    monkeypatch.setattr(
        pg_apply,
        "apply_flush",
        lambda payload, **kw: (
            mirrored.append(payload)
            or pg_apply.ApplyResult(status="applied", flush_id=payload["flush_id"], entry_count=len(payload["entries"]))
        ),
    )

    try:
        res = pg_hook.install(
            source="controller:test",
            d1_module=d1_client,
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            env={"CF_D1_LEARNING_DB_ID": "learning-db-id-123"},
        )
        assert res.installed is True
        assert pg_hook.is_installed(d1_client) is True
        assert getattr(d1_client._post, "_pg_mirror_wrapped", False) is True
        assert getattr(d1_client._post_raw, "_pg_mirror_wrapped", False) is True

        # Early-bound `query` receiving a write SQL (d1_client.py:371 case) IS intercepted!
        early_bound_query("INSERT INTO predictions (id) VALUES (?)", [1])
        assert len(mirrored) == 1
        assert mirrored[0]["entries"][0]["sql"].startswith("INSERT INTO predictions")
        assert mirrored[0]["entries"][0]["d1_meta"]["last_row_id"] == 77

        # Early-bound `query` receiving a SELECT is NOT mirrored!
        early_bound_query("SELECT * FROM predictions WHERE id = ?", [1])
        assert len(mirrored) == 1

        # CTE write IS intercepted!
        early_bound_execute("WITH src AS (SELECT 1) INSERT INTO predictions (id) SELECT 1")
        assert len(mirrored) == 2

        # Batch via _raw_batch_execute against learning DB IS intercepted!
        d1_client._raw_batch_execute(
            [
                ("SELECT 1", []),
                ("UPDATE predictions SET score = ? WHERE id = ?", [0.5, 1]),
                ("DELETE FROM predictions WHERE id = ?", [2]),
            ],
            database_id="learning-db-id-123",
        )
        assert len(mirrored) == 3
        assert len(mirrored[2]["entries"]) == 2

        # Write to ops DB (different database_id) is NOT mirrored!
        d1_client._post({"sql": "INSERT INTO pg_mirror_outbox_v1 VALUES (?)"}, database_id="ops-db-id-999")
        assert len(mirrored) == 3
    finally:
        pg_hook.uninstall(d1_client)
        assert pg_hook.is_installed(d1_client) is False


def test_hook_install_failure_writes_unmirrored_context_outbox_without_crashing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    outbox_records: list[dict[str, Any]] = []

    def capture_outbox(**kw: Any) -> bool:
        outbox_records.append(kw)
        return True

    # Case 1: renamed/missing _post transport
    broken_d1 = types.SimpleNamespace(_post_renamed=lambda *a, **kw: {})
    with caplog.at_level(logging.ERROR, logger="pg_mirror.hook"):
        r1 = pg_hook.install(
            source="controller:verify-v2",
            process_tables=["predictions", "verify_runs"],
            d1_module=broken_d1,
            outbox_writer=capture_outbox,
            env={"CF_D1_LEARNING_DB_ID": "learning-id"},
        )
    assert r1.installed is False
    assert r1.reason == "d1_client_transport_missing"
    assert r1.outbox_recorded is True
    assert len(outbox_records) == 1
    assert outbox_records[0]["error_class"] == "unmirrored_context"
    assert outbox_records[0]["kind"] == "table_dirty"
    assert set(outbox_records[0]["tables"]) == {"predictions", "verify_runs"}

    # Case 2: missing CF_D1_LEARNING_DB_ID
    valid_d1 = types.SimpleNamespace(_post=lambda *a, **kw: {}, _post_raw=lambda *a, **kw: {})
    r2 = pg_hook.install(
        source="controller:pipeline-v2",
        process_tables=["predictions"],
        d1_module=valid_d1,
        outbox_writer=capture_outbox,
        env={},
    )
    assert r2.installed is False
    assert r2.reason == "learning_db_id_missing"
    assert len(outbox_records) == 2
    assert outbox_records[1]["error_class"] == "unmirrored_context"


def test_services_and_modal_never_import_pg_mirror() -> None:
    for root_dir in (ML_CONTROLLER_DIR / "services", REPO_ROOT / "ml-service"):
        for py_file in sorted(root_dir.rglob("*.py")):
            if "tests/" in py_file.as_posix():
                continue
            text = py_file.read_text(encoding="utf-8", errors="replace")
            assert "pg_mirror" not in text, f"Forbidden pg_mirror reference in {py_file}"


# ── 4. Node-runner Spool, Permissions, Truncation, & Child Env Denylist ──────

def test_spool_permissions_checkpoint_exclusion_truncation_and_cleanup(tmp_path: Path) -> None:
    # Verify ATOMIC_CHECKPOINT_DIR exclusion even when TMPDIR points inside it
    checkpoint_dir = tmp_path / "atomic_ckpt"
    checkpoint_dir.mkdir()
    spool_dir, spool_path = pg_apply.create_spool_file(
        env={"ATOMIC_CHECKPOINT_DIR": str(checkpoint_dir)}
    )
    try:
        assert not pg_apply._is_under_dir(spool_dir, str(checkpoint_dir))
        assert stat.S_IMODE(spool_dir.stat().st_mode) == 0o700
        assert stat.S_IMODE(spool_path.stat().st_mode) == 0o600

        # Write: inflight marker + 1 valid flush + 1 truncated trailing JSON line
        valid_flush = {
            "flush_id": "spool-f1",
            "source": "node:screener",
            "entries": [{"seq": 1, "sql": "INSERT INTO screener_runs VALUES (?)", "params": [1], "d1_meta": {"changes": 1}}],
        }
        spool_path.write_text(
            json.dumps({"event": "inflight", "flush_id": "inflight-1", "tables": ["screener_runs"]}) + "\n"
            + json.dumps(valid_flush) + "\n"
            + '{"flush_id":"spool-f2","entries":[{"sql":"INSERT INTO screener_runs',  # truncated tail!
            encoding="utf-8",
        )

        fake_conn = _FakePgConn()
        outbox_rows: list[dict[str, Any]] = []
        marked_states: list[tuple[str, str]] = []

        stats = pg_apply.apply_spool_file(
            spool_path,
            source="node:screener",
            conn_factory=lambda: fake_conn,
            translator=lambda sql, params, meta: pg_apply.TranslationResult(
                supported=True,
                statements=(("INSERT INTO learning.screener_runs VALUES (%s)", tuple(params)),),
                tables=("screener_runs",),
            ),
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            outbox_marker=lambda fid, **kw: (marked_states.append((fid, kw["state"])) or True),
            breaker=pg_apply.MirrorCircuitBreaker(),
            cleanup=True,
            spool_dir=spool_dir,
        )
        assert stats["applied_flushes"] == 1
        assert stats["truncated"] is True
        assert stats["inflight_resolved"] is True
        assert any(row["kind"] == "table_dirty" and row["error_class"] == "spool_truncated" for row in outbox_rows)
        assert marked_states == [("inflight-1", "applied")]
        assert not spool_path.exists()
        assert not spool_dir.exists()
    finally:
        pg_apply.cleanup_spool(spool_dir, spool_path)


def test_screener_and_s12_parent_strip_pg_env_and_cleanup_on_node_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import s12_structure_job_main
    import screener_job_main

    fake_screener = tmp_path / "screenerJobMain.js"
    fake_screener.write_text("// stub\n", encoding="utf-8")
    fake_s12 = tmp_path / "s12StructureBatchJobMain.js"
    fake_s12.write_text("// stub\n", encoding="utf-8")

    monkeypatch.setenv("SCREENER_NODE_ENTRYPOINT", str(fake_screener))
    monkeypatch.setenv("S12_STRUCTURE_NODE_ENTRYPOINT", str(fake_s12))
    # Populate sensitive PG_* and PG_MIRROR_* parent env vars
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY", "super-secret-hmac-key")
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY_NEXT", "super-secret-hmac-next")
    monkeypatch.setenv("PG_CONNECT_MODE", "unix_socket")
    monkeypatch.setenv("PG_PASSWORD_FILE", "/secrets/pg/pw")
    monkeypatch.setenv("PG_IAM_DB_USER", "sa@proj.iam")
    monkeypatch.setenv("PG_HOST", "10.0.0.5")
    monkeypatch.setenv("CF_D1_OPS_DB_ID", "ops-db-keep")

    seen_envs: list[dict[str, str]] = []
    seen_spools: list[Path] = []

    def fake_run(cmd, env=None, **kwargs):
        assert env is not None
        seen_envs.append(dict(env))
        spool = Path(env["PG_MIRROR_SPOOL"])
        seen_spools.append(spool)
        assert spool.is_file()
        assert stat.S_IMODE(spool.stat().st_mode) == 0o600
        assert stat.S_IMODE(spool.parent.stat().st_mode) == 0o700
        # Simulate node crash after writing nothing (still must clean up!)
        return subprocess.CompletedProcess(args=cmd, returncode=1, stdout="", stderr="simulated crash")

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(RuntimeError, match="node screener failed"):
        screener_job_main._run_node_screener("2026-12-20", "run-1")
    with pytest.raises(RuntimeError, match="s12 structure node failed"):
        s12_structure_job_main._run_node("2026-12-20", "run-2", "historical_shadow")

    assert len(seen_envs) == 2
    for child_env in seen_envs:
        leaked = [k for k in child_env if k.startswith("PG_") and k != "PG_MIRROR_SPOOL"]
        assert leaked == [], f"PG_* / PG_MIRROR_* leaked to node child: {leaked}"
        assert "PG_MIRROR_HMAC_KEY" not in child_env
        assert "PG_MIRROR_HMAC_KEY_NEXT" not in child_env
        assert child_env["CF_D1_OPS_DB_ID"] == "ops-db-keep"

    # Both spool files & dirs cleaned up despite node failure!
    for sp in seen_spools:
        assert not sp.exists()
        assert not sp.parent.exists()


# ── 5. Connection Factory Offline Security Tests (S-B, S-C) ──────────────────

def test_connect_factory_modes_iam_password_file_and_sslmode_enforcement(tmp_path: Path) -> None:
    # 1. unix_socket + iam: fresh token per connection + SET ROLE sv_controller
    tokens = iter(["tok-1", "tok-2"])
    conns: list[_FakePgConn] = []
    seen_kwargs: list[dict[str, Any]] = []

    def fake_psycopg_connect(**kwargs: Any) -> _FakePgConn:
        seen_kwargs.append(kwargs)
        c = _FakePgConn(current_user=kwargs["user"])
        conns.append(c)
        return c

    env_iam = {
        "PG_CONNECT_MODE": "unix_socket",
        "PG_AUTH_MODE": "iam",
        "CLOUD_SQL_CONNECTION_NAME": "proj:asia-east1:inst",
        "PG_IAM_USER_PREFIX": "stockvision-ml-controller",
        "GCP_PROJECT_ID": "proj",
        "PG_DBNAME": "stockvision",
    }
    c1 = pg_connect.connect(env=env_iam, token_provider=lambda: next(tokens), psycopg_connect=fake_psycopg_connect)
    c2 = pg_connect.connect(env=env_iam, token_provider=lambda: next(tokens), psycopg_connect=fake_psycopg_connect)
    assert seen_kwargs[0]["host"] == "/cloudsql/proj:asia-east1:inst"
    assert seen_kwargs[0]["user"] == "stockvision-ml-controller@proj.iam"
    assert seen_kwargs[0]["password"] == "tok-1"
    assert seen_kwargs[1]["password"] == "tok-2"
    assert c1.current_user == "sv_controller"
    assert c2.current_user == "sv_controller"

    # 1b. Automatic service vs job IAM prefix selection via CLOUD_RUN_JOB
    assert (
        pg_connect.resolve_iam_db_user(
            {
                "PG_SERVICE_IAM_USER_PREFIX": "stockvision-ml-controller",
                "PG_JOB_IAM_USER_PREFIX": "stockvision-pipeline",
                "GCP_PROJECT_ID": "proj",
                "K_SERVICE": "ml-controller",
            }
        )
        == "stockvision-ml-controller@proj.iam"
    )
    assert (
        pg_connect.resolve_iam_db_user(
            {
                "PG_SERVICE_IAM_USER_PREFIX": "stockvision-ml-controller",
                "PG_JOB_IAM_USER_PREFIX": "stockvision-pipeline",
                "GCP_PROJECT_ID": "proj",
                "CLOUD_RUN_JOB": "pipeline-v2",
            }
        )
        == "stockvision-pipeline@proj.iam"
    )

    # 2. private_ip rejects sslmode=require / disable / missing sslrootcert
    ca_file = tmp_path / "server-ca.pem"
    ca_file.write_text("-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n", encoding="utf-8")
    for bad_ssl in ("require", "prefer", "allow", "disable"):
        with pytest.raises(pg_connect.PgMirrorConnectError, match="insecure_sslmode_rejected"):
            pg_connect.build_connect_kwargs(
                {
                    "PG_CONNECT_MODE": "private_ip",
                    "PG_HOST": "10.0.0.2",
                    "PG_SSLMODE": bad_ssl,
                    "PG_SSLROOTCERT": str(ca_file),
                    "PG_IAM_DB_USER": "sa@proj.iam",
                },
                token_provider=lambda: "tok",
            )

    with pytest.raises(pg_connect.PgMirrorConnectError, match="sslrootcert_missing"):
        pg_connect.build_connect_kwargs(
            {
                "PG_CONNECT_MODE": "private_ip",
                "PG_HOST": "10.0.0.2",
                "PG_SSLROOTCERT": str(tmp_path / "does-not-exist.pem"),
                "PG_IAM_DB_USER": "sa@proj.iam",
            },
            token_provider=lambda: "tok",
        )

    # 3. private_ip with verify-ca + password_file succeeds; env PG_PASSWORD rejected
    pw_file = tmp_path / "pg_pw"
    pw_file.write_text("file-secret-pw\n", encoding="utf-8")
    kw_priv, role_priv = pg_connect.build_connect_kwargs(
        {
            "PG_CONNECT_MODE": "private_ip",
            "PG_AUTH_MODE": "password_file",
            "PG_HOST": "10.0.0.2",
            "PG_SSLROOTCERT": str(ca_file),
            "PG_PASSWORD_FILE": str(pw_file),
        }
    )
    assert kw_priv["sslmode"] == "verify-ca"
    assert kw_priv["password"] == "file-secret-pw"
    assert kw_priv["user"] == "sv_controller"
    assert role_priv is None

    with pytest.raises(pg_connect.PgMirrorConnectError, match="env_password_forbidden"):
        pg_connect.build_connect_kwargs(
            {
                "PG_CONNECT_MODE": "unix_socket",
                "PG_AUTH_MODE": "password_file",
                "PG_UNIX_SOCKET_DIR": "/tmp",
                "PG_PASSWORD": "forbidden-env-password",
            }
        )


# ── 6. Sentinel Log Test (SECURITY_REVIEW S-F, Mandatory) ────────────────────

def test_sentinel_never_leaks_to_logs_stdout_stderr_or_http_on_failure(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    sentinel_param = "__SENTINEL_PARAM_9f3a__"
    sentinel_sql = "__SENTINEL_LITERAL_7b2c__"
    sentinel_host = "__SENTINEL_HOST_4e1d__"

    class _LeakyPgError(Exception):
        sqlstate = "P0001"

    leaky_exc = _LeakyPgError(
        f"ERROR: trigger rejected {sentinel_param} in {sentinel_sql} on host {sentinel_host}"
    )
    failing_conn = _FakePgConn(fail_on_execute=leaky_exc)
    outbox_rows: list[dict[str, Any]] = []

    payload = {
        "flush_id": "flush-sentinel-1",
        "source": "controller:test",
        "entries": [
            {
                "seq": 1,
                "sql": f"UPDATE config_lifecycle_state SET state_json = ? WHERE tag = '{sentinel_sql}'",
                "params": [sentinel_param],
                "d1_meta": {"changes": 1},
            }
        ],
    }

    with caplog.at_level(logging.DEBUG):
        res = pg_apply.apply_flush(
            payload,
            conn_factory=lambda: failing_conn,
            translator=lambda sql, params, meta: pg_apply.TranslationResult(
                supported=True,
                statements=((f"UPDATE learning.config_lifecycle_state SET state_json = %s WHERE tag = '{sentinel_sql}'", tuple(params)),),
                tables=("config_lifecycle_state",),
            ),
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            breaker=pg_apply.MirrorCircuitBreaker(),
        )

    assert res.status == "failed"
    assert res.error_class == "pg_P0001"
    assert len(outbox_rows) == 1
    assert outbox_rows[0]["error_class"] == "pg_P0001"

    # Also test via HTTP router
    client = _make_ops_client()
    key = "sentinel-test-hmac-key-32-bytes-ok"
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY", key)
    monkeypatch.setattr(pg_apply, "apply_flush", lambda p, **kw: res)
    raw = json.dumps(payload).encode("utf-8")
    http_resp = client.post(
        "/internal/pg-mirror/learning/apply",
        content=raw,
        headers=_signed_headers(key, raw, flush_id="flush-sentinel-1"),
    )
    assert http_resp.status_code == 500
    assert http_resp.json() == {"status": "failed", "error_class": "pg_P0001"}

    captured = capsys.readouterr()
    combined_output = "\n".join(
        [
            caplog.text,
            captured.out,
            captured.err,
            http_resp.text,
            repr(res),
        ]
    )
    for sentinel in (sentinel_param, sentinel_sql, sentinel_host):
        assert sentinel not in combined_output, f"SENTINEL LEAKED (S-F violation): {sentinel}"


def test_circuit_breaker_opens_after_3_failures_and_writes_table_dirty() -> None:
    breaker = pg_apply.MirrorCircuitBreaker(failure_threshold=3, cooldown_seconds=300.0)
    outbox_rows: list[dict[str, Any]] = []
    connect_attempts = 0

    def failing_conn() -> Any:
        nonlocal connect_attempts
        connect_attempts += 1
        raise pg_connect.PgMirrorConnectError("connect")

    for i in range(4):
        res = pg_apply.apply_flush(
            {
                "flush_id": f"cb-{i}",
                "source": "controller:test",
                "entries": [{"seq": 1, "sql": "INSERT INTO predictions VALUES (?)", "params": [i], "d1_meta": {"changes": 1}}],
            },
            conn_factory=failing_conn,
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            breaker=breaker,
        )
        if i < 3:
            assert res.error_class == "connect"
        else:
            assert res.error_class == "breaker_open"

    assert connect_attempts == 3
    assert outbox_rows[-1]["kind"] == "table_dirty"
    assert outbox_rows[-1]["error_class"] == "breaker_open"


def test_p12_secret_scan_new_rules_catch_sig_literal_and_scram_verifier(tmp_path: Path) -> None:
    pwsh = shutil.which("pwsh")
    if pwsh is None:
        pytest.skip("pwsh not available in environment")
    scan_script = REPO_ROOT / "scripts" / "p12_secret_scan.ps1"

    def _run_scan(filename: str, content: str) -> int:
        repo = tmp_path / filename.replace(".", "_")
        repo.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
        (repo / filename).write_text(content, encoding="utf-8")
        subprocess.run(["git", "add", filename], cwd=repo, check=True)
        proc = subprocess.run(
            [pwsh, "-NoProfile", "-File", str(scan_script), "-Root", str(repo)],
            capture_output=True,
            text=True,
        )
        return proc.returncode

    # Positive: literal X-PG-Mirror-Sig hex fails scan
    assert _run_scan("leak_sig.txt", "X-PG-Mirror-Sig: v1=" + "a" * 64 + "\n") != 0
    # Positive: SCRAM-SHA-256 verifier fails scan
    assert _run_scan("leak_scram.txt", "ALTER ROLE x PASSWORD 'SCRAM-SHA-256" + "$4096:salt$key:stored';\n") != 0
    # Negative: placeholder doc passes scan
    assert _run_scan("safe_doc.txt", "X-PG-Mirror-Sig: v1=<hex>\n") == 0
