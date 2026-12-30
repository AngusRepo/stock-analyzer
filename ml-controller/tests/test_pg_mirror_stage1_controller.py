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
    def __init__(self, conn: "_FakePgConn", *, raw: bool = False) -> None:
        self._conn = conn
        self._raw = raw
        self.rowcount = 0
        self._next_fetchone: Any = None

    def __enter__(self) -> "_FakePgCursor":
        return self

    def __exit__(self, *args: Any) -> None:
        return None

    def execute(self, sql: str, params: Any = None) -> None:
        entry = (sql, list(params) if params is not None else [])
        self._conn.executed.append(entry)
        if self._raw:
            self._conn.raw_executed.append(entry)
        else:
            self._conn.control_executed.append(entry)
        self._next_fetchone = None
        self.rowcount = 0
        if "SELECT current_user" in sql:
            self._next_fetchone = (self._conn.current_user,)
            return
        if sql.startswith("SET ROLE "):
            self._conn.current_user = sql.split("SET ROLE ", 1)[1].strip().strip('"')
            return
        if "set_config(" in sql and params and len(params) == 3:
            self._next_fetchone = (params[0], params[1], params[2])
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
        self.control_executed: list[tuple[str, list[Any]]] = []
        self.raw_executed: list[tuple[str, list[Any]]] = []
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self, raw=False)

    def raw_cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self, raw=True)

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

    # Simulate an early caller binding `query` / `execute` BEFORE hook.install()!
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
    assert outbox_records[0]["error_class"] == "unmirrored_context:d1_client_transport_missing"
    assert outbox_records[0]["kind"] == "table_dirty"
    assert set(outbox_records[0]["tables"]) == {"predictions", "verify_runs"}
    assert "__all_learning__" not in outbox_records[0]["tables"]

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
    assert outbox_records[1]["error_class"] == "unmirrored_context:learning_db_id_missing"
    assert "__all_learning__" not in outbox_records[1]["tables"]


def _resolve_modal_mounted_paths(modal_file: Path) -> list[Path]:
    """Dynamically parse add_local_dir / add_local_file calls from a ml-service/modal_*.py file."""
    tree = ast.parse(modal_file.read_text(encoding="utf-8-sig"), filename=modal_file.name)
    service_dir = modal_file.resolve().parent
    repo_root = service_dir.parent

    # Evaluate simple module-level Path assignments (without importing modal SDK).
    env: dict[str, Any] = {
        "__file__": str(modal_file.resolve()),
        "Path": Path,
        "SERVICE_DIR": service_dir,
        "REPO_ROOT": repo_root,
        "_LOCAL_SOURCE_ROOT": service_dir,
        "_LOCAL_REPO_ROOT": repo_root,
    }

    def _eval_path_expr(node: ast.AST) -> Any:
        if isinstance(node, ast.Constant):
            return node.value
        if isinstance(node, ast.Name):
            return env.get(node.id)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
            left = _eval_path_expr(node.left)
            right = _eval_path_expr(node.right)
            if isinstance(left, Path) and isinstance(right, str):
                return left / right
        if isinstance(node, ast.Subscript):
            val = _eval_path_expr(node.value)
            idx = _eval_path_expr(node.slice)
            if isinstance(val, (list, tuple)) and isinstance(idx, int):
                return val[idx]
        if isinstance(node, (ast.List, ast.Tuple)):
            return [_eval_path_expr(elt) for elt in node.elts]
        if isinstance(node, ast.IfExp):
            # Prefer repo-root / ml-controller path when exists
            body_val = _eval_path_expr(node.body)
            orelse_val = _eval_path_expr(node.orelse)
            if isinstance(body_val, Path) and body_val.exists():
                return body_val
            return orelse_val
        if isinstance(node, ast.Attribute):
            base = _eval_path_expr(node.value)
            if isinstance(base, Path) and node.attr == "parent":
                return base.parent
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name) and node.func.id == "str" and node.args:
                return _eval_path_expr(node.args[0])
            if isinstance(node.func, ast.Name) and node.func.id == "Path" and node.args:
                arg = _eval_path_expr(node.args[0])
                if isinstance(arg, (str, Path)):
                    return Path(arg)
            if isinstance(node.func, ast.Name) and node.func.id == "next" and len(node.args) >= 2:
                return _eval_path_expr(node.args[1])
            if isinstance(node.func, ast.Attribute) and node.func.attr == "resolve":
                base = _eval_path_expr(node.func.value)
                if isinstance(base, Path):
                    return base.resolve()
        return None

    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            name = stmt.targets[0].id
            if name in env:
                continue
            evaluated = _eval_path_expr(stmt.value)
            if evaluated is not None:
                env[name] = evaluated

    mounted: list[Path] = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr in {"add_local_dir", "add_local_file"}
            and node.args
        ):
            resolved = _eval_path_expr(node.args[0])
            if isinstance(resolved, str):
                resolved = Path(resolved)
            if isinstance(resolved, Path):
                mounted.append(resolved.resolve())
    return mounted


def _ast_has_unguarded_pg_mirror_import(py_file: Path) -> list[str]:
    """Return any pg_mirror import in py_file not guarded by an `if` checking CLOUD_RUN_JOB."""
    text = py_file.read_text(encoding="utf-8-sig")
    if "pg_mirror" not in text:
        return []
    tree = ast.parse(text, filename=str(py_file))
    violations: list[str] = []

    def _is_cloud_run_job_guard(test: ast.AST) -> bool:
        return "CLOUD_RUN_JOB" in ast.unparse(test)

    def _visit(node: ast.AST, guarded: bool) -> None:
        if isinstance(node, ast.If):
            branch_guarded = guarded or _is_cloud_run_job_guard(node.test)
            for child in node.body:
                _visit(child, branch_guarded)
            for child in node.orelse:
                _visit(child, guarded)
            return
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "pg_mirror" or alias.name.startswith("pg_mirror."):
                    if not guarded:
                        violations.append(f"{py_file.name}:{node.lineno}: unguarded import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod == "pg_mirror" or mod.startswith("pg_mirror."):
                if not guarded:
                    violations.append(f"{py_file.name}:{node.lineno}: unguarded from {mod} import ...")
        for child in ast.iter_child_nodes(node):
            _visit(child, guarded)

    _visit(tree, guarded=False)
    return violations


def test_services_and_all_modal_mounted_files_never_import_pg_mirror_unguarded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """F4: Dynamically parse ALL ml-service/modal_*.py add_local_dir/add_local_file mounts.

    - `services/` and `ml-service/` must contain zero `pg_mirror` references.
    - Every Python file mounted into any Modal image (including `strategy_mining_job_main.py`)
      must never import `pg_mirror` without a `CLOUD_RUN_JOB` guard.
    - Runtime smoke: calling `strategy_mining_job_main.main()` with `CLOUD_RUN_JOB` unset and
      `pg_mirror` blocked in `sys.modules` must succeed without `ModuleNotFoundError`.
    """
    for root_dir in (ML_CONTROLLER_DIR / "services", REPO_ROOT / "ml-service"):
        for py_file in sorted(root_dir.rglob("*.py")):
            if "tests/" in py_file.as_posix():
                continue
            text = py_file.read_text(encoding="utf-8", errors="replace")
            assert "pg_mirror" not in text, f"Forbidden pg_mirror reference in {py_file}"

    modal_files = sorted((REPO_ROOT / "ml-service").glob("modal_*.py"))
    assert len(modal_files) >= 2, "Expected modal_app.py and modal_strategy_mining_app.py"

    mounted_py_files: set[Path] = set()
    mounted_strategy_mining = False
    for mf in modal_files:
        mounts = _resolve_modal_mounted_paths(mf)
        assert mounts, f"Failed to parse add_local_* mounts in {mf.name}"
        for mp in mounts:
            assert mp.name != "pg_mirror", f"Modal image must not mount pg_mirror: {mf.name}"
            if mp.is_file() and mp.suffix == ".py":
                mounted_py_files.add(mp)
                if mp.name == "strategy_mining_job_main.py":
                    mounted_strategy_mining = True
            elif mp.is_dir():
                for sub in mp.rglob("*.py"):
                    if "tests/" not in sub.as_posix() and ".venv/" not in sub.as_posix():
                        mounted_py_files.add(sub.resolve())

    assert mounted_strategy_mining, "Expected strategy_mining_job_main.py in parsed Modal mounts"
    violations: list[str] = []
    for py_file in sorted(mounted_py_files):
        violations.extend(_ast_has_unguarded_pg_mirror_import(py_file))
    assert violations == [], f"Modal-mounted files have unguarded pg_mirror imports: {violations}"

    # Runtime execution test simulating Modal container (no pg_mirror package, CLOUD_RUN_JOB unset).
    import strategy_mining_job_main

    monkeypatch.delenv("CLOUD_RUN_JOB", raising=False)
    monkeypatch.setenv("STRATEGY_MINING_CANARY", "1")
    monkeypatch.setattr(strategy_mining_job_main, "_run_strategy_mining", lambda: 0)
    monkeypatch.setitem(sys.modules, "pg_mirror", None)
    monkeypatch.setitem(sys.modules, "pg_mirror.hook", None)
    assert strategy_mining_job_main.main(research_routing_raw='{"mode":"d1_only"}') == 0

    # Caller-side Modal unmirrored marker helper writes table_dirty when tables exist & dual-write active.
    modal_outbox: list[dict[str, Any]] = []
    assert pg_hook.record_unmirrored_modal_dispatch(
        "controller:strategy-mining-research",
        process_tables=[],
        routing_provider=lambda: {"mode": "dual_write_read_d1"},
        outbox_writer=lambda **kw: (modal_outbox.append(kw) or True),
    ) is False
    assert modal_outbox == []
    assert pg_hook.record_unmirrored_modal_dispatch(
        "controller:strategy-mining-research",
        process_tables=["predictions"],
        routing_provider=lambda: {"mode": "dual_write_read_d1"},
        outbox_writer=lambda **kw: (modal_outbox.append(kw) or True),
    ) is True
    assert len(modal_outbox) == 1
    assert modal_outbox[0]["kind"] == "table_dirty"
    assert modal_outbox[0]["error_class"] == "unmirrored_context"
    assert modal_outbox[0]["tables"] == ("predictions",)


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
        if sys.platform != "win32":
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
        assert stats["inflight_state"] == "dirty_recorded"
        assert any(row["kind"] == "table_dirty" and row["error_class"] == "spool_truncated" for row in outbox_rows)
        # F3: truncation MUST mark inflight as dirty_recorded, NEVER applied!
        assert marked_states == [("inflight-1", "dirty_recorded")]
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
        if sys.platform != "win32":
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


# ── 7. CR r2 Fixes (F1, F2, F3, F5 + Suggestion 1) ───────────────────────────

def test_f1_f7_s1_1_translate_flush_entries_contract_target_table_and_loud_import_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """F1 + F7: apply_flush invokes `#749` `translate_flush_entries(entries)` as a group,
    attributes unsupported reconcile strictly to write target `table` (not pure-read sources),
    and propagates ImportError loudly if `pg_mirror.translate` is missing."""
    from dataclasses import dataclass

    @dataclass(frozen=True)
    class _S11TranslatedStatement:
        sql: str
        params: tuple[Any, ...]

    @dataclass(frozen=True)
    class _S11TranslationResult:
        status: str
        statements: tuple[_S11TranslatedStatement, ...] = ()
        table: str | None = None
        tables: tuple[str, ...] = ()
        reason: str | None = None

    # 1. Exact S1-1 (#749) TranslationResult adaptation (status='ok' & status='unsupported')
    ok_res = pg_apply._coerce_translation_result(
        _S11TranslationResult(
            status="ok",
            statements=(
                _S11TranslatedStatement(
                    sql="INSERT INTO learning.predictions (id, note) VALUES ($1, $2)",
                    params=(77, "100% ok"),
                ),
            ),
            table="predictions",
            tables=("predictions",),
        ),
        "INSERT INTO predictions (id, note) VALUES (?, ?)",
    )
    assert ok_res.supported is True
    assert ok_res.statements == (("INSERT INTO learning.predictions (id, note) VALUES ($1, $2)", (77, "100% ok")),)
    assert ok_res.tables == ("predictions",)

    # #749 Suggestion 2: pure-read source table `meta_shadow_decisions` must NOT be attributed
    # when `table` identifies the sole write target `meta_shadow_cold_stats_v1`.
    unsup_res = pg_apply._coerce_translation_result(
        _S11TranslationResult(
            status="unsupported",
            statements=(),
            table="meta_shadow_cold_stats_v1",
            tables=("meta_shadow_cold_stats_v1", "meta_shadow_decisions"),
            reason="unsupported_insert_select",
        ),
        "INSERT INTO meta_shadow_cold_stats_v1 SELECT * FROM meta_shadow_decisions",
    )
    assert unsup_res.supported is False
    assert unsup_res.reason == "unsupported_insert_select"
    assert unsup_res.tables == ("meta_shadow_cold_stats_v1",)

    # 2. Group `translate_flush_entries(entries)` contract via real module binding in sys.modules
    #    (verifies seq ordering, multi-entry group invocation, prev_changes flow, and target-only reconcile).
    seen_groups: list[list[dict[str, Any]]] = []

    def _fake_translate_flush_entries(entries, *, schema=None, target_schema="learning"):
        seen_groups.append([dict(e) for e in entries])
        out = []
        prev_changes = None
        for item in entries:
            sql = item["sql"]
            if "UNSUPPORTED" in sql:
                out.append(
                    _S11TranslationResult(
                        status="unsupported",
                        statements=(),
                        table="meta_shadow_cold_stats_v1",
                        tables=("meta_shadow_cold_stats_v1", "meta_shadow_decisions"),
                        reason="unsupported_test",
                    )
                )
            elif "changes()" in sql:
                assert prev_changes == 1, f"expected prev_changes=1 from prior entry, got {prev_changes}"
                out.append(
                    _S11TranslationResult(
                        status="ok",
                        statements=(
                            _S11TranslatedStatement(
                                "INSERT INTO learning.learning_retention_releases_v1 (deleted_rows) VALUES ($1)",
                                (prev_changes,),
                            ),
                        ),
                        table="learning_retention_releases_v1",
                        tables=("learning_retention_releases_v1",),
                    )
                )
            else:
                out.append(
                    _S11TranslationResult(
                        status="ok",
                        statements=(
                            _S11TranslatedStatement("DELETE FROM learning.predictions WHERE id = $1", (99,)),
                        ),
                        table="predictions",
                        tables=("predictions",),
                    )
                )
            meta = item.get("d1_meta") or {}
            prev_changes = meta.get("changes")
        return out

    fake_translate_mod = types.ModuleType("pg_mirror.translate")
    fake_translate_mod.translate_flush_entries = _fake_translate_flush_entries  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "pg_mirror.translate", fake_translate_mod)
    fake_conn = _FakePgConn()
    res = pg_apply.apply_flush(
        {
            "flush_id": "f7-group-ok",
            "source": "controller:test",
            "entries": [
                {
                    "seq": 2,
                    "group": "batch0",
                    "sql": "INSERT INTO learning_retention_releases_v1 (deleted_rows) VALUES (changes())",
                    "params": [],
                    "d1_meta": {"changes": 1},
                },
                {
                    "seq": 1,
                    "group": "batch0",
                    "sql": "DELETE FROM predictions WHERE id = ?",
                    "params": [99],
                    "d1_meta": {"changes": 1},
                },
                {
                    "seq": 3,
                    "group": None,
                    "sql": "UNSUPPORTED INSERT INTO meta_shadow_cold_stats_v1 SELECT * FROM meta_shadow_decisions",
                    "params": [],
                    "d1_meta": {"changes": 0},
                },
            ],
        },
        conn_factory=lambda: fake_conn,
        translator=None,
        breaker=pg_apply.MirrorCircuitBreaker(),
    )
    assert res.status == "applied"
    assert res.unsupported_count == 1
    assert res.reconcile_enqueued == 1
    assert len(seen_groups) == 1
    assert [e["seq"] for e in seen_groups[0]] == [1, 2, 3]
    assert [e["group"] for e in seen_groups[0]] == ["batch0", "batch0", None]
    # Verify reconcile_queue_v1 ONLY received `meta_shadow_cold_stats_v1`, never `meta_shadow_decisions`.
    reconcile_inserts = [
        params for sql, params in fake_conn.control_executed if "sv_mirror.reconcile_queue_v1" in sql
    ]
    assert len(reconcile_inserts) == 1
    assert reconcile_inserts[0][0] == "meta_shadow_cold_stats_v1"

    # 3. Missing pg_mirror.translate MUST raise ImportError loudly (never silent downgrade to unsupported)
    monkeypatch.setitem(sys.modules, "pg_mirror.translate", None)
    with pytest.raises(ImportError):
        pg_apply.apply_flush(
            {
                "flush_id": "f1-missing",
                "source": "controller:test",
                "entries": [{"seq": 1, "sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1], "d1_meta": {}}],
            },
            conn_factory=lambda: _FakePgConn(),
            translator=None,
            breaker=pg_apply.MirrorCircuitBreaker(),
        )


def test_f2_raw_cursor_isolates_dollar_n_dml_from_control_plane_percent_s() -> None:
    """F2: translated $1..$n SQL executes strictly on RawCursor; control SQL uses standard cursor."""
    fake_conn = _FakePgConn()
    res = pg_apply.apply_flush(
        {
            "flush_id": "f2-raw-1",
            "source": "controller:test",
            "entries": [
                {
                    "seq": 1,
                    "sql": "INSERT INTO predictions (id, note) VALUES (?, ?)",
                    "params": [42, "gain 50% vs 10%"],
                    "d1_meta": {"changes": 1},
                }
            ],
        },
        conn_factory=lambda: fake_conn,
        translator=lambda sql, params, meta: pg_apply.TranslationResult(
            supported=True,
            statements=(("INSERT INTO learning.predictions (id, note) VALUES ($1, $2) -- 100% raw", tuple(params)),),
            tables=("predictions",),
        ),
        breaker=pg_apply.MirrorCircuitBreaker(),
    )
    assert res.status == "applied"
    assert len(fake_conn.raw_executed) == 1
    assert "$1, $2" in fake_conn.raw_executed[0][0]
    assert "100% raw" in fake_conn.raw_executed[0][0]
    assert fake_conn.raw_executed[0][1] == [42, "gain 50% vs 10%"]
    # Control-plane SQL stays on standard %s cursor
    assert any("sv_mirror.applied_flush_v1" in sql and "%s" in sql for sql, _ in fake_conn.control_executed)
    assert all("sv_mirror.applied_flush_v1" not in sql for sql, _ in fake_conn.raw_executed)


def test_f3_spool_outbox_failure_leaves_inflight_unresolved_and_overflow_marks_dirty_recorded(
    tmp_path: Path,
) -> None:
    """F3:
    1) PG failure + ops D1 outbox failure -> ApplyResult.outbox_written=False & inflight stays pending (catches M3!).
    2) Spool overflow -> writes spool_overflow table_dirty with job_tables & marks inflight dirty_recorded (never applied).
    """
    # Scenario 1: PG fails AND ops D1 outbox write fails -> inflight MUST NOT be marked applied or dirty_recorded!
    spool_fail = tmp_path / "spool_fail.ndjson"
    spool_fail.write_text(
        json.dumps({"event": "inflight", "flush_id": "inflight-loss-1", "tables": ["predictions"]}) + "\n"
        + json.dumps({
            "flush_id": "flush-loss-1",
            "source": "node:screener",
            "entries": [{"seq": 1, "sql": "INSERT INTO predictions VALUES (?)", "params": [1], "d1_meta": {"changes": 1}}],
        }) + "\n",
        encoding="utf-8",
    )
    marked_fail: list[tuple[str, str]] = []
    stats_fail = pg_apply.apply_spool_file(
        spool_fail,
        source="node:screener",
        job_tables=["predictions"],
        conn_factory=lambda: (_ for _ in ()).throw(pg_connect.PgMirrorConnectError("connect")),
        outbox_writer=lambda **kw: False,
        outbox_marker=lambda fid, **kw: (marked_fail.append((fid, kw["state"])) or True),
        breaker=pg_apply.MirrorCircuitBreaker(),
        cleanup=False,
    )
    assert stats_fail["failed_flushes"] == 1
    assert stats_fail["outbox_failures"] == 1
    assert stats_fail["inflight_resolved"] is False
    assert stats_fail["inflight_state"] == "pending"
    assert marked_fail == []

    # Scenario 2: Spool overflow -> table_dirty carries job_tables AND inflight marked dirty_recorded (NEVER applied)
    spool_over = tmp_path / "spool_over.ndjson"
    spool_over.write_text(
        json.dumps({"event": "inflight", "flush_id": "inflight-over-1"}) + "\n"
        + json.dumps({
            "flush_id": "flush-over-1",
            "source": "node:screener",
            "entries": [{"seq": 1, "sql": "INSERT INTO predictions VALUES (?)", "params": ["x" * 200], "d1_meta": {}}],
        }) + "\n",
        encoding="utf-8",
    )
    over_outbox: list[dict[str, Any]] = []
    over_marked: list[tuple[str, str]] = []
    stats_over = pg_apply.apply_spool_file(
        spool_over,
        source="node:screener",
        job_tables=["predictions", "strategy_decision_log"],
        max_bytes=100,
        conn_factory=lambda: _FakePgConn(),
        outbox_writer=lambda **kw: (over_outbox.append(kw) or True),
        outbox_marker=lambda fid, **kw: (over_marked.append((fid, kw["state"])) or True),
        breaker=pg_apply.MirrorCircuitBreaker(),
        cleanup=False,
    )
    assert stats_over["overflow"] is True
    assert stats_over["inflight_resolved"] is True
    assert stats_over["inflight_state"] == "dirty_recorded"
    assert over_marked == [("inflight-over-1", "dirty_recorded")]
    assert any(
        row["error_class"] == "spool_overflow"
        and set(row["tables"]) == {"predictions", "strategy_decision_log"}
        for row in over_outbox
    )


def test_f3_screener_and_s12_pass_s1_0_job_tables_to_apply_spool_file(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """F3: screener_job_main & s12_structure_job_main pass S1-0 process tables (never __unknown_learning__)."""
    import s12_structure_job_main
    import screener_job_main

    fake_screener = tmp_path / "screenerJobMain.js"
    fake_screener.write_text("// stub\n", encoding="utf-8")
    fake_s12 = tmp_path / "s12StructureBatchJobMain.js"
    fake_s12.write_text("// stub\n", encoding="utf-8")
    monkeypatch.setenv("SCREENER_NODE_ENTRYPOINT", str(fake_screener))
    monkeypatch.setenv("S12_STRUCTURE_NODE_ENTRYPOINT", str(fake_s12))

    captured_calls: list[dict[str, Any]] = []

    def _spy_apply_spool(spool_path, *, source, job_tables=None, **kw):
        captured_calls.append({"source": source, "job_tables": tuple(job_tables or ())})
        pg_apply.cleanup_spool(kw.get("spool_dir"), spool_path)
        return {"applied_flushes": 0}

    monkeypatch.setattr(pg_apply, "apply_spool_file", _spy_apply_spool)

    def _fake_node_run(cmd, **kw):
        if "screenerJobMain.js" in " ".join(str(c) for c in cmd):
            out = '{"task":"screener","status":"ok"}\n'
        else:
            out = '{"task":"s12-structure-batch","status":"success"}\n'
        return subprocess.CompletedProcess(args=cmd, returncode=0, stdout=out, stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_node_run)

    screener_job_main._run_node_screener("2026-12-20", "run-f3-1")
    s12_structure_job_main._run_node("2026-12-20", "run-f3-2", "historical_shadow")

    assert len(captured_calls) == 2
    scr_call, s12_call = captured_calls
    assert scr_call["source"] == "node:screener"
    assert len(scr_call["job_tables"]) >= 30
    assert "strategy_decision_log" in scr_call["job_tables"]
    assert "__unknown_learning__" not in scr_call["job_tables"]

    assert s12_call["source"] == "node:s12"
    assert len(s12_call["job_tables"]) >= 10
    assert "s12_structure_snapshots" in s12_call["job_tables"]
    assert "__unknown_learning__" not in s12_call["job_tables"]


def test_f5_and_suggestion1_routing_kv_errors_emit_marker_short_ttl_and_reads_skip_kv(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """F5 + Suggestion 1:
    - SELECT reads make 0 KV routing calls.
    - KV missing (None) / d1_only emits 0 markers.
    - KV read error retries, writes `unmirrored_context` table_dirty marker, does NOT pin d1_only
      for the entire job run (short error TTL), and resumes mirroring once KV recovers.
    """
    from services import d1_client

    monkeypatch.setattr(
        d1_client,
        "_post",
        lambda body, timeout=60.0, database_id=None: {
            "success": True,
            "result": [{"success": True, "meta": {"changes": 1, "last_row_id": 5}, "results": []}],
        },
    )
    monkeypatch.setattr(
        d1_client,
        "_post_raw",
        lambda body, timeout=60.0, database_id=None, max_attempts=None: {"success": True, "result": []},
    )
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "learning-db-f5")

    now = [1000.0]
    kv_calls = [0]
    kv_behavior: list[Any] = [
        RuntimeError("kv_503"),
        RuntimeError("kv_503"),
        RuntimeError("kv_503"),  # 1 initial + 2 retries -> all fail
        {"mode": "dual_write_read_d1"},  # recovered after error TTL!
    ]

    def _provider() -> Any:
        kv_calls[0] += 1
        item = kv_behavior.pop(0) if kv_behavior else {"mode": "dual_write_read_d1"}
        if isinstance(item, Exception):
            raise item
        return item

    outbox_records: list[dict[str, Any]] = []
    mirrored: list[dict[str, Any]] = []
    monkeypatch.setattr(
        pg_apply,
        "apply_flush",
        lambda payload, **kw: (
            mirrored.append(payload)
            or pg_apply.ApplyResult(status="applied", flush_id=payload["flush_id"], entry_count=1)
        ),
    )

    try:
        res = pg_hook.install(
            source="controller:pipeline-v2",
            process_tables=["predictions", "model_accuracy"],
            d1_module=d1_client,
            routing_provider=_provider,
            outbox_writer=lambda **kw: (outbox_records.append(kw) or True),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-f5"},
            pin_per_run=True,
            routing_error_ttl_seconds=5.0,
            routing_max_retries=2,
            routing_retry_delay_seconds=0.0,
            routing_clock=lambda: now[0],
        )
        assert res.installed is True

        # 1. Suggestion 1: SELECT read makes 0 KV calls and 0 outbox markers
        d1_client._post({"sql": "SELECT * FROM predictions", "params": []})
        assert kv_calls[0] == 0
        assert outbox_records == []

        # 2. F5: First write hits KV error (retried 1 + 2 = 3 times) -> writes unmirrored_context marker
        d1_client._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1]})
        assert kv_calls[0] == 3
        assert len(mirrored) == 0
        assert len(outbox_records) == 1
        assert outbox_records[0]["kind"] == "table_dirty"
        assert outbox_records[0]["error_class"] == "unmirrored_context:routing_kv_read_failed"
        assert {"predictions", "model_accuracy"} <= set(outbox_records[0]["tables"])
        assert "__all_learning__" not in outbox_records[0]["tables"]

        # 3. Within short error TTL (t=+2s): still marks dirty without hammering KV
        now[0] += 2.0
        d1_client._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [2]})
        assert kv_calls[0] == 3
        assert len(mirrored) == 0
        assert len(outbox_records) == 2

        # 4. After short error TTL expires (t=+6s): retries KV despite pin_per_run=True and resumes dual-write!
        now[0] += 4.0
        d1_client._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [3]})
        assert kv_calls[0] == 4
        assert len(mirrored) == 1
        assert len(outbox_records) == 2
    finally:
        pg_hook.uninstall(d1_client)

    # 5. Distinguish missing KV key (None) / d1_only from error -> ZERO markers emitted!
    none_outbox: list[dict[str, Any]] = []
    try:
        pg_hook.install(
            source="controller:verify-v2",
            process_tables=["predictions"],
            d1_module=d1_client,
            routing_provider=lambda: None,
            outbox_writer=lambda **kw: (none_outbox.append(kw) or True),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-f5"},
            pin_per_run=True,
        )
        d1_client._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [4]})
        assert none_outbox == []
    finally:
        pg_hook.uninstall(d1_client)


# ── 8. CR r3 Fixes (F7, F8, F9) ──────────────────────────────────────────────

def test_f8_extract_table_hints_never_parses_upsert_do_update_set_or_non_learning_tables() -> None:
    """F8: extract_table_hints extracts ONLY the top-level DML/DDL target intersected with valid learning tables."""
    valid_tables = pg_apply.load_valid_learning_tables()
    assert len(valid_tables) >= 140
    assert "model_accuracy" in valid_tables
    assert "predictions" in valid_tables
    assert "set" not in valid_tables

    # Real UPSERT with ON CONFLICT ... DO UPDATE SET (previously leaked 'SET'!)
    upsert_sql = (
        "INSERT INTO model_accuracy "
        "(stock_id, model_name, period, total_count, correct_count, accuracy) "
        "VALUES (?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(stock_id, model_name, period) DO UPDATE SET "
        "total_count = excluded.total_count, "
        "correct_count = excluded.correct_count, "
        "accuracy = excluded.accuracy"
    )
    hints = pg_apply.extract_table_hints(upsert_sql)
    assert hints == ("model_accuracy",)
    assert "SET" not in hints and "set" not in hints

    # Multi-line UPSERT with leading comment and quoted identifier
    upsert_2 = (
        "-- update policy state\n"
        'INSERT INTO "strategy_policy_state" (id, state_json) VALUES (?, ?) '
        "ON CONFLICT(id) DO UPDATE SET state_json = excluded.state_json"
    )
    assert pg_apply.extract_table_hints(upsert_2) == ("strategy_policy_state",)

    # CTE exact-retention DELETE -> returns only target table `predictions`
    cte_delete = (
        'WITH expected AS MATERIALIZED (SELECT value FROM json_each(?)), '
        'matched AS MATERIALIZED (SELECT "predictions".rowid AS row_key FROM "predictions" JOIN expected '
        'ON "predictions".rowid = json_extract(expected.value, \'$.__cursor_key\')) '
        'DELETE FROM "predictions" WHERE rowid IN (SELECT row_key FROM matched)'
    )
    assert pg_apply.extract_table_hints(cte_delete) == ("predictions",)

    # INSERT ... SELECT FROM source -> returns ONLY write target, never pure-read source
    insert_select = (
        "INSERT INTO meta_shadow_cold_stats_v1 (stock_id, score) "
        "SELECT stock_id, score FROM meta_shadow_decisions WHERE date = ?"
    )
    assert pg_apply.extract_table_hints(insert_select) == ("meta_shadow_cold_stats_v1",)

    # Non-learning table is filtered out by intersection with learning.sql table set
    assert pg_apply.extract_table_hints("INSERT INTO not_a_real_learning_table (id) VALUES (?)") == ()
    assert pg_apply.extract_table_hints("UPDATE SET foo = 1") == ()


def test_f9_outbox_0035_sqlite_schema_accepts_dirty_recorded_and_rejects_invalid_state(
    tmp_path: Path,
) -> None:
    """F9: Execute real ops D1 `0036_pg_mirror_outbox.sql` DDL in sqlite3 and verify spool
    truncation & overflow write `state='dirty_recorded'` cleanly against the CHECK constraint."""
    import sqlite3

    migration_file = REPO_ROOT / "worker" / "domain-migrations" / "ops" / "0036_pg_mirror_outbox.sql"
    if migration_file.is_file():
        ddl_sql = migration_file.read_text(encoding="utf-8")
    else:
        # Standalone fallback aligned verbatim with #748 r8 `0036_pg_mirror_outbox.sql`
        ddl_sql = """
        CREATE TABLE IF NOT EXISTS pg_mirror_outbox_v1 (
          flush_id TEXT PRIMARY KEY,
          domain TEXT NOT NULL CHECK (domain = 'learning'),
          source TEXT NOT NULL,
          kind TEXT NOT NULL CHECK (kind IN ('payload', 'table_dirty', 'key_dirty')),
          tables_json TEXT NOT NULL,
          keys_json TEXT,
          entry_count INTEGER NOT NULL,
          payload_parts INTEGER NOT NULL DEFAULT 0,
          payload_mac TEXT,
          error_class TEXT NOT NULL,
          state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'applied', 'dirty_recorded', 'reconciled', 'poison')),
          attempts INTEGER NOT NULL DEFAULT 0,
          created_at TEXT NOT NULL,
          last_attempt_at TEXT,
          resolved_at TEXT
        );
        CREATE TABLE IF NOT EXISTS pg_mirror_outbox_parts_v1 (
          flush_id TEXT NOT NULL,
          part_no INTEGER NOT NULL,
          payload_text TEXT NOT NULL,
          PRIMARY KEY (flush_id, part_no)
        );
        """

    db = sqlite3.connect(":memory:")
    db.executescript(ddl_sql)

    def _sqlite_d1_post(sql: str, params: list[Any]) -> dict[str, Any]:
        cur = db.execute(sql, params)
        db.commit()
        return {"success": True, "result": [{"success": True, "meta": {"changes": cur.rowcount}}]}

    # Seed inflight pending marker row (written by node-runner before learning writes)
    for fid in ("inflight-trunc-0035", "inflight-over-0035"):
        assert pg_apply.write_outbox_entry(
            flush_id=fid,
            source="node:screener",
            kind="table_dirty",
            tables=["strategy_decision_log"],
            entry_count=0,
            error_class="node_inflight",
            payload=None,
            d1_post=_sqlite_d1_post,
        ) is True

    # 1. Spool truncation -> real SQLite write of spool_truncated + UPDATE state='dirty_recorded'
    trunc_spool = tmp_path / "trunc_0035.ndjson"
    trunc_spool.write_text(
        json.dumps({"event": "inflight", "flush_id": "inflight-trunc-0035", "tables": ["strategy_decision_log"]}) + "\n"
        + '{"flush_id":"partial-cut","entries":[{"sql":"INSERT INTO strategy_decision_log',
        encoding="utf-8",
    )
    st_trunc = pg_apply.apply_spool_file(
        trunc_spool,
        source="node:screener",
        job_tables=["strategy_decision_log"],
        conn_factory=lambda: _FakePgConn(),
        outbox_writer=lambda **kw: pg_apply.write_outbox_entry(d1_post=_sqlite_d1_post, **kw),
        outbox_marker=lambda fid, **kw: pg_apply.mark_outbox_state(fid, d1_post=_sqlite_d1_post, **kw),
        breaker=pg_apply.MirrorCircuitBreaker(),
        cleanup=False,
    )
    assert st_trunc["truncated"] is True
    assert st_trunc["inflight_resolved"] is True
    assert st_trunc["inflight_state"] == "dirty_recorded"
    row_trunc = db.execute(
        "SELECT state, resolved_at FROM pg_mirror_outbox_v1 WHERE flush_id = ?",
        ("inflight-trunc-0035",),
    ).fetchone()
    assert row_trunc is not None and row_trunc[0] == "dirty_recorded" and row_trunc[1] is not None

    # 2. Spool overflow -> real SQLite write of spool_overflow + UPDATE state='dirty_recorded'
    over_spool = tmp_path / "over_0035.ndjson"
    over_spool.write_text(
        json.dumps({"event": "inflight", "flush_id": "inflight-over-0035"}) + "\n"
        + json.dumps({
            "flush_id": "over-flush-1",
            "source": "node:screener",
            "entries": [{"seq": 1, "sql": "INSERT INTO strategy_decision_log VALUES (?)", "params": ["x" * 200]}],
        }) + "\n",
        encoding="utf-8",
    )
    st_over = pg_apply.apply_spool_file(
        over_spool,
        source="node:screener",
        job_tables=["strategy_decision_log"],
        max_bytes=120,
        conn_factory=lambda: _FakePgConn(),
        outbox_writer=lambda **kw: pg_apply.write_outbox_entry(d1_post=_sqlite_d1_post, **kw),
        outbox_marker=lambda fid, **kw: pg_apply.mark_outbox_state(fid, d1_post=_sqlite_d1_post, **kw),
        breaker=pg_apply.MirrorCircuitBreaker(),
        cleanup=False,
    )
    assert st_over["overflow"] is True
    assert st_over["inflight_resolved"] is True
    assert st_over["inflight_state"] == "dirty_recorded"
    row_over = db.execute(
        "SELECT state, resolved_at FROM pg_mirror_outbox_v1 WHERE flush_id = ?",
        ("inflight-over-0035",),
    ).fetchone()
    assert row_over is not None and row_over[0] == "dirty_recorded" and row_over[1] is not None

    # 3. Verify CHECK constraint actually rejects bogus state values
    with pytest.raises(sqlite3.IntegrityError):
        db.execute(
            "UPDATE pg_mirror_outbox_v1 SET state = 'bogus_state' WHERE flush_id = ?",
            ("inflight-trunc-0035",),
        )
    db.close()


# ── 9. CR r4 Fixes (SPEC §12-5, F11, Inventory Drift Lock) ───────────────────

def test_spec_12_5_reconcile_queue_schema_includes_needs_weekend_reload() -> None:
    """SPEC §12-5: sv_mirror.reconcile_queue_v1 CHECK includes 'needs_weekend_reload'."""
    schema_sql = (REPO_ROOT / "scripts" / "cloudsql" / "pg_mirror_schema.sql").read_text(encoding="utf-8")
    assert "'needs_weekend_reload'" in schema_sql
    assert "CHECK (state IN ('pending', 'reconciled', 'ignored', 'needs_weekend_reload'))" in schema_sql


def test_f11_hook_install_failure_never_writes_all_learning_and_handles_import_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """F11 + CR r3 Suggestions 1 & 2:
    1) hook.py contains zero `__all_learning__` sentinel strings.
    2) hook install failure for `controller:ml-controller` resolves concrete real tables
       (from S1-0 inventory or learning.sql), carries explicit `unmirrored_context:<reason>`,
       and NEVER emits `__all_learning__`.
    3) When both S1-0 inventory AND learning.sql are unavailable, hook install fails closed
       (`outbox_recorded=False`, 0 bogus sentinel outbox rows written).
    4) `_dispatch_mirror` catching `ImportError` (missing `pg_mirror.translate`) records a
       visible `unmirrored_context:translate_import_error` marker with real tables.
    5) Dockerfile and .dockerignore include `scripts/cloudsql/learning_writer_inventory.json`
       and `worker/domain-schemas/learning.sql` so prod image resolves real process tables.
    """
    hook_src = (ML_CONTROLLER_DIR / "pg_mirror" / "hook.py").read_text(encoding="utf-8")
    assert '"__all_learning__"' not in hook_src and "'__all_learning__'" not in hook_src

    valid_learning = pg_apply.load_valid_learning_tables()
    assert len(valid_learning) >= 140

    # 1. Install failure without explicit process_tables -> real learning tables, explicit reason, zero __all_learning__
    records: list[dict[str, Any]] = []
    broken_d1 = types.SimpleNamespace(_post_renamed=lambda *a, **kw: {})
    res_svc = pg_hook.install(
        source="controller:ml-controller",
        process_tables=None,
        d1_module=broken_d1,
        outbox_writer=lambda **kw: (records.append(kw) or True),
        env={"CF_D1_LEARNING_DB_ID": "learning-id"},
    )
    assert res_svc.installed is False
    assert res_svc.reason == "d1_client_transport_missing"
    assert res_svc.outbox_recorded is True
    assert len(records) == 1
    assert records[0]["error_class"] == "unmirrored_context:d1_client_transport_missing"
    assert len(records[0]["tables"]) > 0
    assert "__all_learning__" not in records[0]["tables"]
    assert all(t in valid_learning for t in records[0]["tables"]), (
        f"Non-catalog tables emitted in install failure marker: {set(records[0]['tables']) - valid_learning}"
    )

    # 2. Fail-closed when neither S1-0 inventory nor learning.sql is available -> 0 sentinel rows written
    fail_closed_records: list[dict[str, Any]] = []
    monkeypatch.setattr(pg_apply, "load_process_tables", lambda *a, **kw: ())
    monkeypatch.setattr(pg_apply, "load_valid_learning_tables", lambda: frozenset())
    res_fc = pg_hook.install(
        source="controller:unknown-job",
        process_tables=None,
        d1_module=broken_d1,
        outbox_writer=lambda **kw: (fail_closed_records.append(kw) or True),
        env={"CF_D1_LEARNING_DB_ID": "learning-id"},
    )
    assert res_fc.installed is False
    assert res_fc.outbox_recorded is False
    assert res_fc.reason == "d1_client_transport_missing:no_real_learning_tables"
    assert fail_closed_records == []

    # Restore real catalog for ImportError dispatch check
    monkeypatch.undo()

    # 3. CR r3 Suggestion 2: _dispatch_mirror catching ImportError records visible unmirrored_context marker
    from services import d1_client

    monkeypatch.setattr(
        d1_client,
        "_post",
        lambda body, timeout=60.0, database_id=None: {
            "success": True,
            "result": [{"success": True, "meta": {"changes": 1, "last_row_id": 11}, "results": []}],
        },
    )
    monkeypatch.setattr(
        d1_client,
        "_post_raw",
        lambda body, timeout=60.0, database_id=None, max_attempts=None: {"success": True, "result": []},
    )
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "learning-db-imp")
    monkeypatch.setitem(sys.modules, "pg_mirror.translate", None)

    imp_outbox: list[dict[str, Any]] = []
    try:
        r_imp = pg_hook.install(
            source="controller:verify-v2",
            process_tables=["predictions"],
            d1_module=d1_client,
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            conn_factory=lambda: _FakePgConn(),
            translator=None,
            outbox_writer=lambda **kw: (imp_outbox.append(kw) or True),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-imp"},
        )
        assert r_imp.installed is True
        d1_client._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [11]})
        assert len(imp_outbox) == 1
        assert imp_outbox[0]["kind"] == "table_dirty"
        assert imp_outbox[0]["error_class"] == "unmirrored_context:translate_import_error"
        assert "predictions" in imp_outbox[0]["tables"]
        assert "__all_learning__" not in imp_outbox[0]["tables"]
    finally:
        pg_hook.uninstall(d1_client)

    # 4. Dockerfile and .dockerignore ship S1-0 inventory & learning.sql into controller image
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
    assert "COPY scripts/cloudsql/learning_writer_inventory.json /app/scripts/cloudsql/learning_writer_inventory.json" in dockerfile
    assert "COPY worker/domain-schemas/learning.sql /app/worker/domain-schemas/learning.sql" in dockerfile
    assert "!scripts/cloudsql/learning_writer_inventory.json" in dockerignore
    assert "!worker/domain-schemas/learning.sql" in dockerignore


def test_f11_node_fallback_tables_match_s1_0_inventory() -> None:
    """CR r3 Suggestion 1 / F11: lock SCREENER_NODE_TABLES & S12_NODE_TABLES to S1-0 inventory."""
    inv_path = REPO_ROOT / "scripts" / "cloudsql" / "learning_writer_inventory.json"
    assert inv_path.is_file(), f"Missing S1-0 inventory at {inv_path}"
    doc = json.loads(inv_path.read_text(encoding="utf-8"))
    ptl = doc["process_table_lists"]
    assert len(set(pg_apply.SCREENER_NODE_TABLES)) == len(pg_apply.SCREENER_NODE_TABLES)
    assert len(set(pg_apply.S12_NODE_TABLES)) == len(pg_apply.S12_NODE_TABLES)
    assert tuple(sorted(pg_apply.SCREENER_NODE_TABLES)) == tuple(sorted(set(ptl["node:screener"]["tables"])))
    assert tuple(sorted(pg_apply.S12_NODE_TABLES)) == tuple(sorted(set(ptl["node:s12"]["tables"])))
    # Also verify load_process_tables returns concrete tables for controller:service
    svc_tables = pg_apply.load_process_tables("controller:service", inventory_path=inv_path)
    assert len(svc_tables) > 0
    assert "__all_learning__" not in svc_tables


def test_dataset_snapshot_postclose_worker_installs_pg_mirror_hook_before_running(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """PR #798 rebase regression guard: `dataset_snapshot_job_main.main()` MUST
    install the PG mirror hook BEFORE branching to `--postclose-worker`, otherwise
    the postclose subprocess writes `predictions` without mirroring to PG or
    recording outbox markers.
    """
    import dataset_snapshot_job_main

    events: list[tuple[str, Any]] = []
    out_path = str(tmp_path / "postclose_result.json")

    def fake_install(*, source: str, **kwargs: Any) -> pg_hook.InstallResult:
        events.append(("install", source))
        return pg_hook.InstallResult(installed=True, reason="ok")

    async def fake_postclose_worker(input_gcs_uri: str, result_path: str) -> int:
        events.append(("postclose_worker", input_gcs_uri, result_path))
        return 0

    async def unexpected_run() -> int:
        events.append(("run", None))
        return 0

    monkeypatch.setattr(pg_hook, "install", fake_install)
    monkeypatch.setattr(dataset_snapshot_job_main, "_run_postclose_worker", fake_postclose_worker)
    monkeypatch.setattr(dataset_snapshot_job_main, "_run", unexpected_run)

    # 1. Explicit argv invocation
    with pytest.raises(SystemExit) as exc_info:
        dataset_snapshot_job_main.main(
            ["--postclose-worker", "gs://bucket/morning-input.json", out_path]
        )

    assert exc_info.value.code == 0
    assert events == [
        ("install", "controller:dataset-snapshot-export"),
        ("postclose_worker", "gs://bucket/morning-input.json", out_path),
    ], f"PG mirror hook must be installed BEFORE --postclose-worker runs; got {events}"

    # 2. Subprocess CLI invocation path (argv=None reading sys.argv)
    events.clear()
    monkeypatch.setattr(
        sys,
        "argv",
        ["dataset_snapshot_job_main.py", "--postclose-worker", "gs://bucket/morning-input-2.json", out_path],
    )
    with pytest.raises(SystemExit) as exc_info2:
        dataset_snapshot_job_main.main()

    assert exc_info2.value.code == 0
    assert events == [
        ("install", "controller:dataset-snapshot-export"),
        ("postclose_worker", "gs://bucket/morning-input-2.json", out_path),
    ], f"PG mirror hook must be installed BEFORE --postclose-worker runs via sys.argv; got {events}"


def test_r6_s1_catchup_route_returns_safe_summary_counts_and_weekend_tables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CR r5 S1: `/internal/pg-mirror/learning/catchup` returns full S-F-safe summary counts
    and `weekend_reload_required_tables` (never SQL or non-identifier strings)."""
    client = _make_ops_client()
    key = "test-hmac-key-for-s1-summary-32bytes"
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY", key)

    from pg_mirror import catchup as catchup_mod

    monkeypatch.setattr(
        catchup_mod,
        "run",
        lambda _payload: {
            "status": "degraded",
            "error_class": "needs_weekend_reload",
            "exit_code": 0,
            "replayed": 3,
            "replayed_duplicates": 1,
            "reconciled": 2,
            "reconcile_queue_processed": 4,
            "table_dirty_processed": 5,
            "poisoned": 1,
            "quarantined_unknown_tables": 0,
            "isolated_errors": 2,
            "weekend_reload_required_tables": ["predictions", "DROP TABLE x;"],
            "rows_read": 12345,
            "pending_remaining": 7,
            "trading_hours_deferred": False,
            "secret_raw_sql": "SELECT secret FROM hidden",
        },
    )
    raw_body = json.dumps({"trigger_id": "t-s1"}).encode("utf-8")
    resp = client.post(
        "/internal/pg-mirror/learning/catchup",
        content=raw_body,
        headers=_signed_headers(key, raw_body, flush_id="t-s1"),
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "degraded"
    assert body["error_class"] == "needs_weekend_reload"
    assert body["replayed"] == 3
    assert body["reconciled"] == 2
    assert body["reconcile_queue_processed"] == 4
    assert body["table_dirty_processed"] == 5
    assert body["poisoned"] == 1
    assert body["isolated_errors"] == 2
    assert body["rows_read"] == 12345
    assert body["pending_remaining"] == 7
    assert body["weekend_reload_required_tables"] == ["predictions"]
    assert "secret_raw_sql" not in body
    assert "DROP TABLE" not in resp.text


@pytest.mark.parametrize(
    ("error_class", "result_status", "expected_http"),
    [
        # Transient "temporarily unreadable" errors -> HTTP 503 (Worker retries cleanly from original cursor)
        ("holiday_kv_unavailable", "error", 503),
        ("routing_kv_read_failed", "error", 503),
        ("rows_read_unavailable", "error", 503),
        ("parity_ledger_read_failed", "error", 503),
        # Terminal config errors -> HTTP 200 (must fix config before re-running)
        ("overrides_missing", "error", 200),
        ("missing_tables", "error", 200),
        ("zero_tables_checked", "error", 200),
        # Terminal parity verdicts -> HTTP 200
        ("parity_diff_detected", "diff", 200),
        ("budget_exhausted", "budget_exhausted", 200),
        ("vacuous_window", "vacuous", 200),
        # Single-table layer_error (literal & underlying SQL/PG error class) -> HTTP 200
        ("layer_error", "error", 200),
        ("d1_sql_error", "error", 200),
    ],
)
def test_r10_f1_parity_router_http_status_contract_table(
    monkeypatch: pytest.MonkeyPatch,
    error_class: str,
    result_status: str,
    expected_http: int,
) -> None:
    """SPEC Appendix 12/23 (CR r9 F1): Pin HTTP 503 vs 200 contract & acceptance=False for every parity error_class."""
    from pg_mirror import parity as parity_mod

    client = _make_ops_client()
    key = "test-hmac-key-parity-r10-f1-32bytes"
    monkeypatch.setenv("PG_MIRROR_HMAC_KEY", key)
    monkeypatch.setattr(
        parity_mod,
        "run",
        lambda _payload: {
            "status": result_status,
            "error_class": error_class,
            "acceptance": False,
            "reload_pending": None,
            "tables_checked": 0,
            "diff_count": 1 if result_status == "diff" else 0,
            "rows_read": 0,
            "next_cursor": None,
        },
    )
    raw_body = json.dumps({"trigger_id": f"t-r10-{error_class}", "mode": "daily", "run_date": "2026-12-18"}).encode("utf-8")
    resp = client.post(
        "/internal/pg-mirror/learning/parity",
        content=raw_body,
        headers=_signed_headers(key, raw_body, flush_id=f"t-r10-{error_class}"),
    )
    assert resp.status_code == expected_http, f"error_class={error_class}: expected HTTP {expected_http}, got {resp.status_code}"
    body = resp.json()
    assert body["error_class"] == error_class
    assert body["status"] == result_status
    assert body["acceptance"] is False


# ── 10. Card #925: D1 Commit Outcome Unknown & PR #747 CR r5 Missing Tests ───

@pytest.mark.parametrize(
    ("exc", "expected_unknown"),
    [
        # Unknown commit outcomes -> MUST emit table_dirty (error_class=d1_commit_unknown)
        (TimeoutError("read timed out"), True),
        (ConnectionResetError("connection reset by peer"), True),
        (json.JSONDecodeError("Expecting value", "", 0), True),
        (RuntimeError("D1 request failed: network error: ReadTimeout"), True),
        (RuntimeError("D1 raw request failed: network error: RemoteProtocolError"), True),
        (RuntimeError("D1 request failed: HTTP 500: Internal Server Error"), True),
        (RuntimeError("D1 request failed: HTTP 502: Bad Gateway"), True),
        (RuntimeError("D1 request failed: HTTP 503: Service Unavailable"), True),
        (RuntimeError("D1 raw request failed: HTTP 504: Gateway Timeout"), True),
        (RuntimeError("D1 request failed: HTTP 408: Request Timeout"), True),
        (RuntimeError('D1 request failed: HTTP 429: {"errors":[{"code":7429,"message":"D1 DB is overloaded"}]}'), True),
        (RuntimeError("D1 request unsuccessful: [{'code': 7429, 'message': 'D1 DB is overloaded'}]"), True),
        (RuntimeError("D1 request unsuccessful: [{'code': 7403, 'message': 'internal error'}]"), True),
        (RuntimeError("D1 request failed: exhausted retries"), True),
        (RuntimeError("unrecognized mystery failure"), True),
        # Definitely NOT committed -> MUST NOT emit d1_commit_unknown marker
        (RuntimeError("D1 request failed: HTTP 500: D1_ERROR: Exceeded maximum DB size (code: 7500)"), False),
        (RuntimeError("D1 request failed: HTTP 400: Maximum account storage limit reached"), False),
        (RuntimeError("SQLITE_FULL: database or disk is full"), False),
        (RuntimeError('D1 request failed: HTTP 400: near "SELEC": syntax error'), False),
        (RuntimeError('D1 raw request failed: HTTP 400: {"errors":[{"code":7500,"message":"CHECK constraint failed: timeout_ms > 0"}]}'), False),
        (RuntimeError("D1 request unsuccessful: [{'code': 7500, 'message': 'SQLITE_CONSTRAINT: UNIQUE constraint failed'}]"), False),
        (RuntimeError("D1 request failed: HTTP 401: Unauthorized"), False),
        (RuntimeError("Missing env vars for D1 client: ['CF_API_TOKEN']"), False),
        (RuntimeError("D1 request failed: httpx not installed"), False),
    ],
)
def test_card925_d1_commit_outcome_unknown_classification_matrix(
    exc: BaseException,
    expected_unknown: bool,
) -> None:
    """SPEC Appendix 12/23 (Card #925): classify definite no-commit vs unknown-outcome D1 errors."""
    assert pg_hook.is_d1_commit_outcome_unknown(exc) is expected_unknown


def test_card925_hook_d1_commit_unknown_writes_table_dirty_rethrows_and_respects_guards(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """SPEC Appendix 12/23 (Card #925):
    - Dual-write ON + learning write unknown-outcome error (_post & _post_raw) ->
      writes 1 ops outbox `kind=table_dirty, error_class=d1_commit_unknown` and rethrows exact original error.
    - D1 capacity full / SQL error -> rethrows, 0 markers.
    - Routing `d1_only` or KV missing -> rethrows, 0 markers.
    - Learning SELECT read timeout -> rethrows, 0 markers, 0 KV calls.
    - Non-learning DB write timeout -> rethrows, 0 markers.
    - Outbox marker write failure (returns False or raises) -> logs S-F-safe ERROR and STILL rethrows original error.
    """
    next_exc: list[BaseException | None] = [None]
    kv_calls = [0]
    routing_val: list[Any] = [{"mode": "dual_write_read_d1"}]
    outbox_rows: list[dict[str, Any]] = []
    outbox_mode: list[str] = ["ok"]  # "ok" | "false" | "raise"

    def fake_base_post(body: dict, timeout: float = 60.0, database_id: str | None = None) -> dict:
        if next_exc[0] is not None:
            raise next_exc[0]
        return {"success": True, "result": [{"success": True, "meta": {"changes": 1}, "results": []}]}

    def fake_base_post_raw(body: dict, timeout: float = 60.0, database_id: str | None = None, max_attempts=None) -> dict:
        if next_exc[0] is not None:
            raise next_exc[0]
        return {"success": True, "result": []}

    fake_d1 = types.SimpleNamespace(
        _post=fake_base_post,
        _post_raw=fake_base_post_raw,
        CF_D1_DB_ID="learning-db-925",
    )

    def _provider() -> Any:
        kv_calls[0] += 1
        return routing_val[0]

    def _writer(**kw: Any) -> bool:
        if outbox_mode[0] == "raise":
            raise RuntimeError("ops_d1_unreachable_boom")
        outbox_rows.append(kw)
        return outbox_mode[0] == "ok"

    try:
        res = pg_hook.install(
            source="controller:dataset-snapshot-export",
            process_tables=["predictions", "model_accuracy"],
            d1_module=fake_d1,
            routing_provider=_provider,
            outbox_writer=_writer,
            env={"CF_D1_LEARNING_DB_ID": "learning-db-925"},
            pin_per_run=False,
        )
        assert res.installed is True

        # 1. Dual-write ON + _post timeout -> 1 d1_commit_unknown marker + exact original exception rethrown
        orig_timeout = RuntimeError("D1 request failed: network error: ReadTimeout")
        next_exc[0] = orig_timeout
        with pytest.raises(RuntimeError) as ei_post:
            fake_d1._post(
                {"sql": "INSERT INTO predictions (stock_id, model_name) VALUES (?, ?)", "params": [2330, "cb"]},
                database_id="learning-db-925",
            )
        assert ei_post.value is orig_timeout
        assert len(outbox_rows) == 1
        assert outbox_rows[0]["kind"] == "table_dirty"
        assert outbox_rows[0]["error_class"] == "d1_commit_unknown"
        assert outbox_rows[0]["tables"] == ("predictions",)
        assert outbox_rows[0]["entry_count"] == 1
        assert outbox_rows[0]["payload"] is None

        # 2. Dual-write ON + _post_raw batch 503 -> 1 d1_commit_unknown marker covering 6 writes + exact rethrow
        outbox_rows.clear()
        orig_503 = RuntimeError("D1 raw request failed: HTTP 503: Service Unavailable")
        next_exc[0] = orig_503
        batch_body = {
            "batch": [
                {"sql": "SELECT 1", "params": []},
                *[
                    {"sql": "INSERT INTO predictions (stock_id, model_name) VALUES (?, ?)", "params": [2330 + i, "cb"]}
                    for i in range(6)
                ],
            ]
        }
        with pytest.raises(RuntimeError) as ei_raw:
            fake_d1._post_raw(batch_body, database_id="learning-db-925")
        assert ei_raw.value is orig_503
        assert len(outbox_rows) == 1
        assert outbox_rows[0]["kind"] == "table_dirty"
        assert outbox_rows[0]["error_class"] == "d1_commit_unknown"
        assert outbox_rows[0]["tables"] == ("predictions",)
        assert outbox_rows[0]["entry_count"] == 6

        # 3. Dual-write ON + D1 capacity full (HTTP 500) -> NO marker, exact rethrow
        outbox_rows.clear()
        cap_exc = RuntimeError("D1 request failed: HTTP 500: D1_ERROR: Exceeded maximum DB size (code: 7500)")
        next_exc[0] = cap_exc
        with pytest.raises(RuntimeError) as ei_cap:
            fake_d1._post_raw(batch_body, database_id="learning-db-925")
        assert ei_cap.value is cap_exc
        assert outbox_rows == []

        # 4. Dual-write ON + D1 SQL error (HTTP 400) -> NO marker, exact rethrow
        sql_exc = RuntimeError('D1 request failed: HTTP 400: near "SELEC": syntax error')
        next_exc[0] = sql_exc
        with pytest.raises(RuntimeError) as ei_sql:
            fake_d1._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1]}, database_id="learning-db-925")
        assert ei_sql.value is sql_exc
        assert outbox_rows == []

        # 5. Dual-write ON + SELECT read timeout -> NO marker, 0 extra KV calls
        kv_before = kv_calls[0]
        next_exc[0] = TimeoutError("read timed out")
        with pytest.raises(TimeoutError):
            fake_d1._post({"sql": "SELECT * FROM predictions", "params": []}, database_id="learning-db-925")
        assert outbox_rows == []
        assert kv_calls[0] == kv_before

        # 6. Dual-write ON + non-learning DB write timeout -> NO marker
        with pytest.raises(TimeoutError):
            fake_d1._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1]}, database_id="ops-db-999")
        assert outbox_rows == []

        # 7. Marker write returns False or raises -> logs S-F-safe ERROR & NEVER masks original D1 exception
        sentinel = "__SENTINEL_CARD925_SECRET_VAL__"
        orig_json_err = json.JSONDecodeError("Expecting value", "", 0)
        next_exc[0] = orig_json_err
        for fail_mode in ("false", "raise"):
            outbox_mode[0] = fail_mode
            caplog.clear()
            with caplog.at_level(logging.ERROR, logger="pg_mirror.hook"):
                with pytest.raises(json.JSONDecodeError) as ei_fail:
                    fake_d1._post(
                        {"sql": "INSERT INTO predictions (forecast_data) VALUES (?)", "params": [sentinel]},
                        database_id="learning-db-925",
                    )
            assert ei_fail.value is orig_json_err
            assert "d1_commit_unknown_marker" in caplog.text
            assert sentinel not in caplog.text
    finally:
        pg_hook.uninstall(fake_d1)

    # 8. Routing `d1_only` AND missing KV key (`None`) -> 0 markers even on D1 timeout!
    for off_val in ({"mode": "d1_only"}, None):
        off_outbox: list[dict[str, Any]] = []
        off_d1 = types.SimpleNamespace(
            _post=fake_base_post,
            _post_raw=fake_base_post_raw,
            CF_D1_DB_ID="learning-db-925-off",
        )
        next_exc[0] = RuntimeError("D1 request failed: network error: ReadTimeout")
        try:
            pg_hook.install(
                source="controller:verify-v2",
                process_tables=["predictions"],
                d1_module=off_d1,
                routing_provider=lambda v=off_val: v,
                outbox_writer=lambda **kw: (off_outbox.append(kw) or True),
                env={"CF_D1_LEARNING_DB_ID": "learning-db-925-off"},
            )
            with pytest.raises(RuntimeError):
                off_d1._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1]})
            with pytest.raises(RuntimeError):
                off_d1._post_raw({"batch": [{"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [2]}]})
            assert off_outbox == []
        finally:
            pg_hook.uninstall(off_d1)


def test_card925_pr747_cr_r5_three_missing_mutation_tests(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR #747 CR r5 Suggestion 1 — kill all 3 previously surviving mutations:
    1) KV missing key (None / 404) MUST default to OFF (0 apply_flush / 0 conn_factory / 0 outbox).
    2) Unexpected exception inside hook dispatch MUST NEVER escape to D1 business callers.
    3) Hook on real PG failure MUST write outbox via real `apply_flush(..., write_outbox_on_failure=True)`.
    """
    from services import d1_client, kv_client

    ok_post_resp = {
        "success": True,
        "result": [{"success": True, "meta": {"changes": 1, "last_row_id": 10}, "results": []}],
    }
    ok_raw_resp = {
        "success": True,
        "result": [{"success": True, "meta": {"changes": 1, "last_row_id": 11}}],
    }

    def _make_stub_d1() -> types.SimpleNamespace:
        return types.SimpleNamespace(
            _post=lambda body, timeout=60.0, database_id=None: ok_post_resp,
            _post_raw=lambda body, timeout=60.0, database_id=None, max_attempts=None: ok_raw_resp,
            CF_D1_DB_ID="learning-db-mut",
        )

    # ── Mutation 1: KV key absent (kv_client.get returns None) -> MUST stay d1_only (0 mirror calls)
    monkeypatch.setattr(kv_client, "get", lambda key, timeout=5.0, strict=True: None)
    d1_m1 = _make_stub_d1()
    m1_apply_calls: list[dict[str, Any]] = []
    m1_conn_calls = [0]
    m1_outbox: list[dict[str, Any]] = []
    monkeypatch.setattr(
        pg_apply,
        "apply_flush",
        lambda payload, **kw: (
            m1_apply_calls.append(payload)
            or pg_apply.ApplyResult(status="applied", flush_id=payload["flush_id"], entry_count=1)
        ),
    )
    try:
        r_m1 = pg_hook.install(
            source="controller:verify-v2",
            process_tables=["predictions"],
            d1_module=d1_m1,
            routing_provider=None,  # exercises real _RoutingState._read_strict -> kv_client.get -> None!
            conn_factory=lambda: (m1_conn_calls.__setitem__(0, m1_conn_calls[0] + 1) or _FakePgConn()),
            outbox_writer=lambda **kw: (m1_outbox.append(kw) or True),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-mut"},
        )
        assert r_m1.installed is True
        assert d1_m1._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1]}) == ok_post_resp
        assert d1_m1._post_raw({"batch": [{"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [2]}]}) == ok_raw_resp
        assert m1_apply_calls == [], "Missing KV key MUST default to d1_only (0 apply_flush calls)"
        assert m1_conn_calls[0] == 0
        assert m1_outbox == []
    finally:
        pg_hook.uninstall(d1_m1)

    # ── Mutation 2: Unexpected exception inside hook dispatch MUST NOT escape to business caller
    d1_m2 = _make_stub_d1()
    m2_outbox: list[dict[str, Any]] = []

    def _exploding_apply(*a: Any, **kw: Any) -> Any:
        raise RuntimeError("unexpected_hook_internal_boom")

    monkeypatch.setattr(pg_apply, "apply_flush", _exploding_apply)
    try:
        pg_hook.install(
            source="controller:pipeline-v2",
            process_tables=["predictions"],
            d1_module=d1_m2,
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            outbox_writer=lambda **kw: (m2_outbox.append(kw) or True),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-mut"},
        )
        assert d1_m2._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1]}) == ok_post_resp
        assert d1_m2._post_raw({"batch": [{"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [2]}]}) == ok_raw_resp
        assert len(m2_outbox) == 2
        assert all(row["error_class"] == "unmirrored_context:hook_dispatch_failed" for row in m2_outbox)
        assert all("predictions" in row["tables"] for row in m2_outbox)
    finally:
        pg_hook.uninstall(d1_m2)

    # Also verify hook still swallows if outbox_writer itself throws during dispatch failure!
    d1_m2b = _make_stub_d1()
    try:
        pg_hook.install(
            source="controller:pipeline-v2",
            process_tables=["predictions"],
            d1_module=d1_m2b,
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            outbox_writer=lambda **kw: (_ for _ in ()).throw(RuntimeError("outbox_boom")),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-mut"},
        )
        assert d1_m2b._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [3]}) == ok_post_resp
    finally:
        pg_hook.uninstall(d1_m2b)

    # ── Mutation 3: Hook on REAL PG failure (real apply_flush, NO monkeypatch) MUST write outbox!
    monkeypatch.undo()
    d1_m3 = _make_stub_d1()
    m3_outbox: list[dict[str, Any]] = []
    try:
        pg_hook.install(
            source="controller:pipeline-v2",
            process_tables=["predictions"],
            d1_module=d1_m3,
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            conn_factory=lambda: (_ for _ in ()).throw(pg_connect.PgMirrorConnectError("connect")),
            outbox_writer=lambda **kw: (m3_outbox.append(kw) or True),
            breaker=pg_apply.MirrorCircuitBreaker(failure_threshold=10),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-mut"},
        )
        assert d1_m3._post({"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [1]}) == ok_post_resp
        assert d1_m3._post_raw({"batch": [{"sql": "INSERT INTO predictions (id) VALUES (?)", "params": [2]}]}) == ok_raw_resp
        assert len(m3_outbox) == 2, f"Hook MUST write outbox on PG failure; got {m3_outbox}"
        assert all(row["error_class"] == "connect" for row in m3_outbox)
        assert all("predictions" in row["tables"] for row in m3_outbox)
    finally:
        pg_hook.uninstall(d1_m3)
    assert d1_client is not None


def test_card925_pr747_cr_r5_modal_unmirrored_uses_write_outbox_entry_and_logger(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """PR #747 CR r5 Suggestion 2: `record_unmirrored_modal_dispatch` uses `pg_apply.write_outbox_entry`
    (with `entry_count=0`) and module `logger` (not undefined `write_outbox_row` / `LOGGER`)."""
    ops_calls: list[tuple[str, list[Any]]] = []

    def _fake_ops_post(sql: str, params: list[Any], *, env=None) -> None:
        ops_calls.append((sql, list(params)))

    monkeypatch.setattr(pg_apply, "_ops_d1_post", _fake_ops_post)

    # 1. Default writer (`outbox_writer=None`) hits REAL `pg_apply.write_outbox_entry` cleanly!
    ok = pg_hook.record_unmirrored_modal_dispatch(
        "controller:strategy-mining-research",
        process_tables=["predictions"],
        routing_provider=lambda: {"mode": "dual_write_read_d1"},
        outbox_writer=None,
        env={"CF_D1_OPS_DB_ID": "ops-db-modal"},
    )
    assert ok is True
    assert len(ops_calls) == 1
    assert "INSERT OR IGNORE INTO pg_mirror_outbox_v1" in ops_calls[0][0]
    assert ops_calls[0][1][2] == "table_dirty"
    assert ops_calls[0][1][8] == "unmirrored_context"

    # 2. Exception inside writer logs cleanly via `logger.error` (no NameError for LOGGER) and returns False!
    with caplog.at_level(logging.ERROR, logger="pg_mirror.hook"):
        ok_fail = pg_hook.record_unmirrored_modal_dispatch(
            "controller:strategy-mining-research",
            process_tables=["predictions"],
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            outbox_writer=lambda **kw: (_ for _ in ()).throw(RuntimeError("ops_write_boom")),
        )
    assert ok_fail is False
    assert "pg_mirror_modal_unmirrored_marker_failed" in caplog.text


# ── 11. Card #925 r2: Shared JSON Rules, F1 Retry Tracking, F2, S1, S2, S3 ──

def test_card925_r2_shared_json_rules_cases_and_capacity_alignment() -> None:
    """SPEC Appendix 12/23 #2 & PR #853 r1 CR F2 + S3:
    - `scripts/cloudsql/d1_commit_outcome_rules.json` is the single shared source of truth
      (also copied into Dockerfile & unignored in .dockerignore).
    - `hook.py` loaded rules & fallback tuples match the JSON verbatim.
    - Capacity substrings in `d1_client`, `hook.py`, and JSON are identical (S3).
    - Forbidden substrings (`sqlite_error`, `d1_column_notfound`, `7500`) are absent from definite SQL.
    - HTTP 400 is NOT in `definite_http_statuses` (requires concrete SQL or capacity message).
    - Every case in `cases[]` matches BOTH `classify_d1_error_message` AND `is_d1_commit_outcome_unknown`.
    """
    from services import d1_client

    rules_path = REPO_ROOT / "scripts" / "cloudsql" / "d1_commit_outcome_rules.json"
    assert rules_path.is_file(), f"Missing shared rules JSON: {rules_path}"
    doc = json.loads(rules_path.read_text(encoding="utf-8"))

    # Dockerfile + .dockerignore ship the shared JSON into controller/node-runner image
    dockerfile = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")
    assert "COPY scripts/cloudsql/d1_commit_outcome_rules.json /app/scripts/cloudsql/d1_commit_outcome_rules.json" in dockerfile
    assert "!scripts/cloudsql/d1_commit_outcome_rules.json" in dockerignore

    pg_hook.load_d1_commit_outcome_rules.cache_clear()
    loaded = pg_hook.load_d1_commit_outcome_rules()

    # Exact alignment across JSON, loaded hook rules, hook fallback tuples, and d1_client (S3)
    assert loaded["unknown_substrings"] == tuple(doc["unknown_substrings"])
    assert pg_hook._FALLBACK_UNKNOWN_SUBSTRINGS == tuple(doc["unknown_substrings"])
    assert loaded["unknown_d1_error_codes"] == tuple(doc["unknown_d1_error_codes"])
    assert pg_hook._FALLBACK_UNKNOWN_D1_ERROR_CODES == tuple(doc["unknown_d1_error_codes"])
    assert loaded["preflight_prefixes"] == tuple(doc["preflight_prefixes"])
    assert pg_hook._FALLBACK_PREFLIGHT_PREFIXES == tuple(doc["preflight_prefixes"])
    assert loaded["definite_http_statuses"] == frozenset(doc["definite_http_statuses"])
    assert pg_hook._FALLBACK_DEFINITE_HTTP_STATUSES == frozenset(doc["definite_http_statuses"])
    assert loaded["definite_sql_substrings"] == tuple(doc["definite_sql_substrings"])
    assert pg_hook._FALLBACK_DEFINITE_SQL_SUBSTRINGS == tuple(doc["definite_sql_substrings"])

    d1_cap = tuple(s.lower() for s in d1_client.D1_CAPACITY_EXHAUSTED_SUBSTRINGS)
    assert loaded["capacity_substrings"] == d1_cap
    assert tuple(doc["capacity_substrings"]) == d1_cap

    # F2 / PR #752 S4 invariants
    assert 400 not in loaded["definite_http_statuses"]
    assert loaded["definite_http_statuses"] == frozenset({401, 403, 404, 413})
    for forbidden in doc["forbidden_definite_substrings"]:
        assert forbidden.lower() not in loaded["definite_sql_substrings"], (
            f"Forbidden substring {forbidden!r} leaked into definite_sql_substrings"
        )

    # Execute every shared JSON case through BOTH message classifier AND exception classifier
    cases = doc["cases"]
    assert len(cases) >= 40
    for case in cases:
        cid = case["id"]
        http_status = case["http_status"]
        msg = case["message"]
        prior_unknown = bool(case["prior_attempt_unknown"])
        expected_unknown = case["expected_outcome"] == "unknown"

        got_msg = pg_hook.classify_d1_error_message(
            message=msg,
            http_status=http_status,
            prior_attempt_unknown=prior_unknown,
        )
        assert got_msg is expected_unknown, f"classify_d1_error_message failed case {cid}: got {got_msg}"

        if http_status is None:
            exc = RuntimeError(msg)
        elif http_status == 200:
            exc = RuntimeError(f"D1 request unsuccessful: {msg}")
        else:
            exc = RuntimeError(f"D1 request failed: HTTP {http_status}: {msg}")
        if prior_unknown:
            setattr(exc, "d1_prior_attempt_unknown", True)

        got_exc = pg_hook.is_d1_commit_outcome_unknown(exc)
        assert got_exc is expected_unknown, f"is_d1_commit_outcome_unknown failed case {cid}: got {got_exc}"


@pytest.mark.parametrize("transport", ["_post", "_post_raw"])
@pytest.mark.parametrize(
    ("second_status", "second_body"),
    [
        (400, '{"success":false,"errors":[{"code":7500,"message":"UNIQUE constraint failed: predictions.id"}]}'),
        (200, '{"success":false,"errors":[{"code":7500,"message":"UNIQUE constraint failed: predictions.id"}]}'),
        (403, '{"success":false,"errors":[{"code":10000,"message":"Forbidden"}]}'),
        (500, "D1_ERROR: Exceeded maximum DB size (code: 7500)"),
    ],
)
def test_card925_r2_f1_real_d1_client_retry_prior_unknown_all_8_cells(
    monkeypatch: pytest.MonkeyPatch,
    transport: str,
    second_status: int,
    second_body: str,
) -> None:
    """PR #853 r1 CR F1 (all 8 cells using REAL `d1_client._post` and `_post_raw`):
    Attempt 1 commits & times out (`httpx.ReadTimeout`); attempt 2 returns a definite
    error (HTTP 400 UNIQUE, HTTP 200 success:false UNIQUE, HTTP 403, or HTTP 500 capacity full).
    `d1_client` attaches `d1_prior_attempt_unknown=True` and hook MUST emit 1 `d1_commit_unknown` marker.
    """
    import httpx
    from services import d1_client

    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "test-tok")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "test-acct")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "learning-db-f1")
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda _attempt: None)

    class _FakeResp:
        def __init__(self, status_code: int, text: str) -> None:
            self.status_code = status_code
            self.text = text
            self.content = text.encode("utf-8")
            self.headers: dict[str, str] = {}

        def json(self) -> dict[str, Any]:
            return json.loads(self.text)

    attempts = [0]

    def _fake_httpx_post(url: str, headers=None, json=None, timeout=None):  # noqa: A002
        attempts[0] += 1
        if attempts[0] == 1:
            raise httpx.ReadTimeout("simulated D1 timeout after commit")
        return _FakeResp(second_status, second_body)

    monkeypatch.setattr(d1_client.httpx, "post", _fake_httpx_post)

    outbox_rows: list[dict[str, Any]] = []
    try:
        res = pg_hook.install(
            source="controller:dataset-snapshot-export",
            process_tables=["predictions"],
            d1_module=d1_client,
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-f1"},
        )
        assert res.installed is True

        with pytest.raises(RuntimeError) as exc_info:
            if transport == "_post":
                d1_client._post(
                    {"sql": "INSERT INTO predictions (stock_id, model_name) VALUES (?, ?)", "params": [2330, "cb"]},
                    database_id="learning-db-f1",
                )
            else:
                d1_client._post_raw(
                    {"batch": [{"sql": "INSERT INTO predictions (stock_id, model_name) VALUES (?, ?)", "params": [2330, "cb"]}]},
                    database_id="learning-db-f1",
                )

        assert attempts[0] == 2
        assert getattr(exc_info.value, "d1_prior_attempt_unknown", False) is True
        assert len(outbox_rows) == 1
        assert outbox_rows[0]["kind"] == "table_dirty"
        assert outbox_rows[0]["error_class"] == "d1_commit_unknown"
        assert outbox_rows[0]["tables"] == ("predictions",)
    finally:
        pg_hook.uninstall(d1_client)


@pytest.mark.parametrize("transport", ["_post", "_post_raw"])
def test_card925_r2_f1_controls_single_unique_and_429_then_unique_emit_zero_markers(
    monkeypatch: pytest.MonkeyPatch,
    transport: str,
) -> None:
    """PR #853 r1 CR F1 control + SPEC 補二:
    - Single-shot HTTP 400 UNIQUE constraint failed -> 0 markers.
    - Attempt 1 HTTP 429 (SQL not executed) -> Attempt 2 HTTP 400 UNIQUE -> 0 markers.
    - Attempt 1 HTTP 503 (unknown commit) -> Attempt 2 HTTP 400 UNIQUE -> 1 marker!
    """
    from services import d1_client

    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "test-tok")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "test-acct")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "learning-db-f1-ctrl")
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda _attempt: None)
    monkeypatch.setattr(d1_client.time, "sleep", lambda _s: None)

    class _FakeResp:
        def __init__(self, status_code: int, text: str) -> None:
            self.status_code = status_code
            self.text = text
            self.content = text.encode("utf-8")
            self.headers: dict[str, str] = {}

        def json(self) -> dict[str, Any]:
            return json.loads(self.text)

    unique_body = '{"success":false,"errors":[{"code":7500,"message":"UNIQUE constraint failed: predictions.id"}]}'
    scenarios = [
        ("single_unique", [_FakeResp(400, unique_body)], False, 0),
        ("429_then_unique", [_FakeResp(429, '{"errors":[{"code":7429,"message":"D1 DB is overloaded"}]}'), _FakeResp(400, unique_body)], False, 0),
        ("503_then_unique", [_FakeResp(503, "Service Unavailable"), _FakeResp(400, unique_body)], True, 1),
    ]

    for label, responses, expected_flag, expected_markers in scenarios:
        queue = list(responses)
        monkeypatch.setattr(d1_client.httpx, "post", lambda url, headers=None, json=None, timeout=None, q=queue: q.pop(0))
        outbox_rows: list[dict[str, Any]] = []
        try:
            pg_hook.install(
                source="controller:dataset-snapshot-export",
                process_tables=["predictions"],
                d1_module=d1_client,
                routing_provider=lambda: {"mode": "dual_write_read_d1"},
                outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
                env={"CF_D1_LEARNING_DB_ID": "learning-db-f1-ctrl"},
            )
            with pytest.raises(RuntimeError) as exc_info:
                if transport == "_post":
                    d1_client._post(
                        {"sql": "INSERT INTO predictions (stock_id, model_name) VALUES (?, ?)", "params": [2330, "cb"]},
                        database_id="learning-db-f1-ctrl",
                    )
                else:
                    d1_client._post_raw(
                        {"batch": [{"sql": "INSERT INTO predictions (stock_id, model_name) VALUES (?, ?)", "params": [2330, "cb"]}]},
                        database_id="learning-db-f1-ctrl",
                    )
            assert getattr(exc_info.value, "d1_prior_attempt_unknown", False) is expected_flag, label
            assert len(outbox_rows) == expected_markers, f"{label}: expected {expected_markers} markers, got {outbox_rows}"
        finally:
            pg_hook.uninstall(d1_client)


def test_card925_r2_f2_context_does_not_contaminate_503_with_prior_capacity_error() -> None:
    """PR #853 r1 CR F2: implicit `__context__` carrying an earlier capacity error MUST NOT
    cause a subsequent HTTP 503 exception to be misclassified as definite no-commit."""
    exc_503: RuntimeError | None = None
    try:
        try:
            raise RuntimeError("D1 request failed: HTTP 500: D1_ERROR: Exceeded maximum DB size (code: 7500)")
        except RuntimeError:
            raise RuntimeError("D1 request failed: HTTP 503: Service Unavailable")
    except RuntimeError as caught:
        exc_503 = caught

    assert exc_503 is not None
    assert exc_503.__context__ is not None
    assert exc_503.__cause__ is None
    assert pg_hook.is_d1_commit_outcome_unknown(exc_503) is True


def test_card925_r2_s1_marker_single_attempt_and_15s_total_budget(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """SPEC Appendix 12/23 #2 rule 4 (CR S1): writing `d1_commit_unknown` marker attempts
    AT MOST ONCE and stays strictly within a single 15s total budget (KV + ops D1)."""
    from services import d1_client

    monkeypatch.setattr(d1_client, "CF_API_TOKEN", "test-tok")
    monkeypatch.setattr(d1_client, "CF_ACCOUNT_ID", "test-acct")
    monkeypatch.setattr(d1_client, "CF_D1_DB_ID", "learning-db-s1")
    monkeypatch.setenv("CF_D1_OPS_DB_ID", "ops-db-s1")

    sleep_calls: list[float] = []
    monkeypatch.setattr(d1_client, "_sleep_before_retry", lambda attempt: sleep_calls.append(float(attempt)))
    monkeypatch.setattr(d1_client.time, "sleep", lambda s: sleep_calls.append(float(s)))

    class _FakeResp:
        def __init__(self, status_code: int, text: str) -> None:
            self.status_code = status_code
            self.text = text
            self.content = text.encode("utf-8")
            self.headers: dict[str, str] = {}

        def json(self) -> dict[str, Any]:
            return json.loads(self.text)

    ops_http_calls: list[dict[str, Any]] = []
    learning_http_calls = [0]

    def _fake_httpx_post(url: str, headers=None, json=None, timeout=None):  # noqa: A002
        if "/ops-db-s1/" in url:
            ops_http_calls.append({"url": url, "timeout": timeout, "body": json})
            # Ops D1 also returns 503 -> MUST NOT retry!
            return _FakeResp(503, "Ops D1 unavailable")
        learning_http_calls[0] += 1
        return _FakeResp(503, "Learning D1 unavailable")

    monkeypatch.setattr(d1_client.httpx, "post", _fake_httpx_post)

    # 1. Dual-write cached: learning 503 fails, ops D1 marker makes EXACTLY 1 attempt with timeout <= 15s (0 ops retries)
    try:
        pg_hook.install(
            source="controller:dataset-snapshot-export",
            process_tables=["predictions"],
            d1_module=d1_client,
            routing_provider=lambda: {"mode": "dual_write_read_d1"},
            outbox_writer=None,  # REAL pg_apply.write_outbox_entry -> REAL _ops_d1_post -> REAL d1_client._post!
            env={"CF_D1_LEARNING_DB_ID": "learning-db-s1", "CF_D1_OPS_DB_ID": "ops-db-s1"},
        )
        sleep_calls.clear()
        with pytest.raises(RuntimeError, match="HTTP 503"):
            d1_client._post(
                {"sql": "INSERT INTO predictions (stock_id) VALUES (?)", "params": [2330]},
                database_id="learning-db-s1",
                max_attempts=1,
            )
        assert learning_http_calls[0] == 1
        assert len(ops_http_calls) == 1, f"Marker write MUST attempt at most once; got {len(ops_http_calls)}"
        assert float(ops_http_calls[0]["timeout"]) <= 15.0
        assert sleep_calls == [], f"Single-attempt marker write must never sleep; got {sleep_calls}"
    finally:
        pg_hook.uninstall(d1_client)

    # 2. Budget already exhausted during KV check (>= 15s elapsed) -> 0 ops D1 calls + ERROR log
    ops_http_calls.clear()
    fake_now = [1000.0]

    def _slow_kv_provider() -> dict[str, str]:
        fake_now[0] += 16.0
        return {"mode": "dual_write_read_d1"}

    try:
        pg_hook.install(
            source="controller:dataset-snapshot-export",
            process_tables=["predictions"],
            d1_module=d1_client,
            routing_provider=_slow_kv_provider,
            routing_clock=lambda: fake_now[0],
            outbox_writer=None,
            env={"CF_D1_LEARNING_DB_ID": "learning-db-s1", "CF_D1_OPS_DB_ID": "ops-db-s1"},
        )
        caplog.clear()
        with caplog.at_level(logging.ERROR, logger="pg_mirror.hook"):
            with pytest.raises(RuntimeError, match="HTTP 503"):
                d1_client._post(
                    {"sql": "INSERT INTO predictions (stock_id) VALUES (?)", "params": [2330]},
                    database_id="learning-db-s1",
                    max_attempts=1,
                )
        assert ops_http_calls == [], "Budget-exhausted marker path MUST NOT call ops D1"
        assert "d1_commit_unknown_marker_budget_exhausted" in caplog.text
    finally:
        pg_hook.uninstall(d1_client)


def test_card925_r2_s2_d1_commit_unknown_when_routing_kv_read_failed_emits_marker() -> None:
    """PR #853 r1 CR S2: when D1 write throws an unknown-outcome error AND routing KV read fails,
    the `read_failed` branch MUST emit an `unmirrored_context:routing_kv_read_failed` marker
    (at most 1 KV attempt on the error path) and still rethrow the exact original D1 exception."""
    kv_attempts = [0]
    outbox_rows: list[dict[str, Any]] = []
    orig_timeout = RuntimeError("D1 request failed: network error: ReadTimeout")

    def _failing_kv() -> Any:
        kv_attempts[0] += 1
        raise RuntimeError("kv_503_down")

    fake_d1 = types.SimpleNamespace(
        _post=lambda body, timeout=60.0, database_id=None, max_attempts=None: (_ for _ in ()).throw(orig_timeout),
        _post_raw=lambda body, timeout=60.0, database_id=None, max_attempts=None: (_ for _ in ()).throw(orig_timeout),
        CF_D1_DB_ID="learning-db-s2",
    )

    try:
        pg_hook.install(
            source="controller:dataset-snapshot-export",
            process_tables=["predictions", "model_accuracy"],
            d1_module=fake_d1,
            routing_provider=_failing_kv,
            routing_max_retries=2,
            routing_retry_delay_seconds=0.0,
            outbox_writer=lambda **kw: (outbox_rows.append(kw) or True),
            env={"CF_D1_LEARNING_DB_ID": "learning-db-s2"},
        )
        with pytest.raises(RuntimeError) as exc_info:
            fake_d1._post({"sql": "INSERT INTO predictions (stock_id) VALUES (?)", "params": [2330]})

        assert exc_info.value is orig_timeout
        assert kv_attempts[0] == 1, f"Error path KV lookup must attempt at most once (S1); got {kv_attempts[0]}"
        assert len(outbox_rows) == 1, "read_failed branch MUST emit unmirrored_context marker (S2)"
        assert outbox_rows[0]["kind"] == "table_dirty"
        assert outbox_rows[0]["error_class"] == "unmirrored_context:routing_kv_read_failed"
        assert "predictions" in outbox_rows[0]["tables"]
    finally:
        pg_hook.uninstall(fake_d1)
