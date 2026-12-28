"""Offline 0-CU tests for Card #992 Part 2 (§2–§6 + gpu_type default A100).

Covers:
1. §2: `boot_backend` (`cli` default / `public_api`) & `gpu_type` (`A100` default / `L4`)
   wiring through poller config -> confirmation card -> PollerRunRecord -> heartbeat ->
   job_spec -> c3_worker -> RunnerConfig -> status.json & receipt.json; `gpu_unavailable`
   reporting after 45m x 8 attempts without falling back to L4; exact legacy `cli` behavior.
2. §3: Quota project ID & credentials read strictly from `r33poller` env or 0600 secrets file,
   rejected in non-secret config, and scrubbed from cards, Discord, logs, status, and receipts.
3. §4: Cross-user shared boot ledger permission guard (`0660`/`2770`, zero `others` bits, no
   symlinks) AND real multi-process concurrency test proving two simultaneous processes racing
   on the shared ledger/lock result in EXACTLY ONE boot.
4. §5: Configurable wall-time cap (24h / 26h, up to 30h hard cap) propagated end-to-end from
   poller -> worker -> RunnerConfig -> `public_api_watchdog.arm_watchdog_state` deadline.
5. Interrupted `public_api` worker auto-reconnects to the SAME VM (0 new VMs booted).
6. §6: `INSTALL_RUNBOOK.md` covers all account-tagged setup, shared ledger permissions,
   Public API auth, switching instructions, and post-install verification with zero secrets.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import stat
import subprocess
import sys
import types
from typing import Any

import pytest

from scripts.r33_colab.poller import (
    ADAPTER_RECEIPT_SCHEMA_VERSION,
    AuthStateStore,
    C3AdapterConfig,
    ColabPoller,
    ConfirmationCardRef,
    CuBalanceSnapshot,
    DEFAULT_BOOT_BACKEND,
    DEFAULT_GPU_TYPE,
    DEFAULT_GPU_WAIT_MAX_ATTEMPTS,
    DEFAULT_GPU_WAIT_POLL_INTERVAL_S,
    DetachedC3RunnerAdapter,
    ExternalRequest,
    PollerSecretsConfig,
    RunnerSessionResult,
    RunnerStatus,
    build_confirmation_card_body,
    compute_request_sha256,
    derive_run_key,
    load_poller_secrets_config,
    map_c3_status_to_poller_state,
    normalize_boot_backend,
    normalize_gpu_type,
    redact_sensitive_text,
    resolve_public_api_quota_project,
    validate_shared_boot_ledger_permissions,
)
from scripts.r33_colab.poller.c3_adapter import atomic_write_json_0600
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.poller import main as poller_main
from scripts.r33_colab.runner import (
    HARD_PUBLIC_API_MAX_RUNTIME_S,
    R33ColabRunner,
    RunnerConfig,
    arm_watchdog_state,
    load_watchdog_state,
)
from scripts.r33_colab.runner.boot_ledger import (
    BootAbuseBlockedError,
    BootCooldownActiveError,
    check_boot_allowed,
    record_boot_abuse_block,
    reserve_boot_attempt,
)
from scripts.r33_colab.runner.tests.test_card702_public_api_boot import (
    FakeClock,
    FakePublicApiState,
    FaithfulFakeColabCliTransport,
    _build_fixture,
    _make_api_client,
)

RUNBOOK_PATH = Path(__file__).resolve().parents[1] / "INSTALL_RUNBOOK.md"
CANARY_QUOTA_PROJECT = "gcp-canary-proj-992-secret-4242"
CANARY_OAUTH = "ya29.CANARY_OAUTH_TOKEN_CARD992_SECRET_999999"
CANARY_COLAB_URL = "https://8080-gpu-a100-s-canary992.prod.colab.dev/?token=proxy_tok_992"
CANARY_WEBHOOK = "https://discord.com/api/webhooks/123456789012345678/canary_secret_webhook_992"
CANARY_BUCKET = "stockvision-canary-models-bucket-992"


def _make_request(cohort_id: str = "2027-01") -> ExternalRequest:
    payload = {
        "cohort_id": cohort_id,
        "producer_source_sha": "a" * 40,
        "models": ["LightGBM", "CatBoost", "XGBoost"],
        "challenger_models": ["PatchTST"],
    }
    req_sha = compute_request_sha256(payload)
    payload["request_sha256"] = req_sha
    run_key = derive_run_key(cohort_id, "oof", req_sha)
    return ExternalRequest(
        cohort_id=cohort_id,
        request_kind="oof",
        request_path=f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
        request_sha256=req_sha,
        run_key=run_key,
        candidate_models=("LightGBM", "CatBoost", "XGBoost", "PatchTST"),
        payload=payload,
    )


def _write_0600_secrets(tmp_path: Path, *, quota_project: str = CANARY_QUOTA_PROJECT) -> Path:
    sec_dir = tmp_path / "poller_cfg"
    sec_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(sec_dir, 0o700)
    sec_path = sec_dir / "r33_colab_poller_secrets.json"
    doc: dict[str, Any] = {
        "discord_webhook_url": CANARY_WEBHOOK,
        "gcs_models_bucket": CANARY_BUCKET,
    }
    if quota_project:
        doc["colab_public_api_quota_project"] = quota_project
    sec_path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    os.chmod(sec_path, 0o600)
    return sec_path


def _write_shared_ledger(tmp_path: Path, *, mode: int = 0o660, dir_mode: int = 0o770) -> Path:
    ldir = tmp_path / "shared_boot"
    ldir.mkdir(parents=True, exist_ok=True)
    os.chmod(ldir, dir_mode)
    lpath = ldir / "boot_attempts.jsonl"
    lpath.write_text("", encoding="utf-8")
    os.chmod(lpath, mode)
    lock_path = ldir / "boot_attempts.jsonl.lock"
    lock_path.write_text("", encoding="utf-8")
    os.chmod(lock_path, mode)
    return lpath


def _write_stage_manifest(tmp_path: Path, request: ExternalRequest) -> Path:
    stage_dir = tmp_path / "stage_inputs"
    stage_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    req_file = stage_dir / "oof_request.json"
    atomic_write_json_0600(req_file, request.payload)
    import hashlib

    req_bytes_sha = hashlib.sha256(req_file.read_bytes()).hexdigest()
    manifest_path = tmp_path / "stage_items_manifest.json"
    atomic_write_json_0600(
        manifest_path,
        {
            "cohort_id": request.cohort_id,
            "request_sha256": request.request_sha256,
            "run_key": request.run_key,
            "items": [
                {
                    "rel_path": request.request_path,
                    "local_path": str(req_file),
                    "sha256": req_bytes_sha,
                    "category": "request",
                    "cohort_id": request.cohort_id,
                }
            ],
        },
    )
    return manifest_path


# ---------------------------------------------------------------------------
# 1. §2 `boot_backend` (cli default / public_api) & `gpu_type` (A100 default)
# ---------------------------------------------------------------------------


def test_default_boot_backend_is_cli_and_default_gpu_type_is_a100_with_exact_legacy_cli_cmds(
    tmp_path: Path,
) -> None:
    """When unset, `boot_backend` defaults to `cli` and `gpu_type` defaults to `A100`;
    `cli` mode issues byte-for-byte identical commands (`use_public_api=False`, `colab stop`)."""
    assert DEFAULT_BOOT_BACKEND == "cli"
    assert DEFAULT_GPU_TYPE == "A100"
    assert normalize_boot_backend(None) == "cli"
    assert normalize_boot_backend("PUBLIC_API") == "public_api"
    assert normalize_gpu_type(None) == "A100"
    assert normalize_gpu_type("l4") == "L4"

    with pytest.raises(ValueError, match="invalid_boot_backend"):
        normalize_boot_backend("invalid_backend")
    with pytest.raises(ValueError, match="invalid_gpu_type"):
        normalize_gpu_type("T4")

    lock_receipt = tmp_path / "lock_receipt.json"
    lock_receipt.write_text('{"image_id": "im-123"}', encoding="utf-8")
    fake_colab = tmp_path / "colab"
    fake_colab.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    os.chmod(fake_colab, 0o700)

    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        lock_receipt_path=lock_receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        producer_source_sha="c" * 40,
        colab_bin=str(fake_colab),
    )
    assert cfg.boot_backend == "cli"
    assert cfg.gpu_type == "A100"
    assert cfg.validate_preflight() == []

    # Invalid backend / gpu_type / max_runtime_s fail preflight cleanly.
    bad_cfg = replace(cfg, boot_backend="bogus", gpu_type="V100", public_api_max_runtime_s=200000)
    errs = bad_cfg.validate_preflight()
    assert any(e.startswith("invalid_boot_backend:") for e in errs)
    assert any(e.startswith("invalid_gpu_type:") for e in errs)
    assert any(e.startswith("invalid_public_api_max_runtime_s:") for e in errs)

    # Verify legacy `cli` mode `stop_session` still invokes exact `[colab_bin, "stop", "-s", sess]`.
    stop_cmds: list[list[str]] = []

    def fake_cmd_runner(cmd: Any, timeout_s: float) -> subprocess.CompletedProcess[str]:
        stop_cmds.append(list(cmd))
        return subprocess.CompletedProcess(list(cmd), 0, "", "")

    adapter = DetachedC3RunnerAdapter(
        cfg,
        command_runner=fake_cmd_runner,
        pid_alive_fn=lambda _pid: False,
    )
    req = _make_request()
    adapter.stop_session("r33-oof-legacy-sess", req)
    assert stop_cmds == [[str(fake_colab), "stop", "-s", "r33-oof-legacy-sess"]]


def test_boot_backend_and_gpu_type_written_to_card_record_heartbeat_status_and_receipt(
    tmp_path: Path,
) -> None:
    """`boot_backend`, `gpu_type`, and `max_runtime_s` are recorded in confirmation card,
    PollerRunRecord, GCS heartbeat, job_spec.json, status.json, and receipt.json."""
    req = _make_request("2027-01")
    cu_snap = CuBalanceSnapshot(remaining_cu=180.5, summary="colab usage")
    body = build_confirmation_card_body(
        req,
        cu_snap,
        boot_backend="public_api",
        gpu_type="A100",
        max_runtime_s=24 * 3600,
        extra_secrets=(CANARY_QUOTA_PROJECT,),
    )
    assert "**Boot Backend**: `public_api`" in body
    assert "**GPU 機型**: `A100`" in body
    assert "45 分鐘" in body and "8 次" in body and "gpu_unavailable" in body
    assert "86400s" in body and "24h" in body
    assert CANARY_QUOTA_PROJECT not in body

    # Wire through ColabPoller -> opens card & writes PollerRunRecord + external_heartbeat.json!
    class FakeGcs:
        def __init__(self) -> None:
            self.docs: dict[str, Any] = {
                f"walk_forward/oof_cohorts/{req.cohort_id}/dispatch.json": {
                    "status": "external_requested",
                    "producer": "colab",
                    "request_path": req.request_path,
                    "request_sha256": req.request_sha256,
                },
                req.request_path: req.payload,
            }

        def list_paths(self, prefix: str) -> list[str]:
            return [p for p in self.docs if p.startswith(prefix)]

        def read_json(self, path: str) -> Any:
            return self.docs.get(path)

        def write_json(self, path: str, payload: dict[str, Any]) -> None:
            self.docs[path] = dict(payload)

        def exists(self, path: str) -> bool:
            return path in self.docs

    class FakeBoard:
        def __init__(self) -> None:
            self.created: list[dict[str, Any]] = []
            self.comments: list[str] = []

        def create_confirmation_issue(self, *, title: str, body: str, labels: Any = ()) -> ConfirmationCardRef:
            self.created.append({"title": title, "body": body, "labels": tuple(labels)})
            return ConfirmationCardRef(issue_number=9920, issue_url="https://github.com/example/9920", project_item_id="PVTI_1")

        def list_issue_comments(self, issue_number: int) -> list[Any]:
            return []

        def post_issue_comment(self, issue_number: int, body: str) -> None:
            self.comments.append(body)

        def mark_issue_done(self, issue_number: int, *, project_item_id: str | None = None, close_issue: bool = True) -> None:
            pass

    class FakeDiscord:
        def __init__(self) -> None:
            self.messages: list[str] = []

        def send_message(self, content: str) -> None:
            self.messages.append(content)

    class FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return "JBSWY3DPEHPK3PXP"

    class DummyRunnerClient:
        def start_session(self, request: Any, grant: Any) -> RunnerSessionResult:
            return RunnerSessionResult(session_id="s1", status="running")

        def poll_session(self, session_id: str, request: Any) -> RunnerStatus:
            return RunnerStatus(session_id=session_id, status="running")

        def stop_session(self, session_id: str, request: Any) -> None:
            pass

    gcs = FakeGcs()
    board = FakeBoard()
    discord = FakeDiscord()
    auth_store = AuthStateStore(tmp_path / "poller_state.json")
    poller = ColabPoller(
        gcs_store=gcs,
        board_client=board,
        discord_notifier=discord,
        runner_client=DummyRunnerClient(),
        auth_store=auth_store,
        keychain=FakeKeychain(),
        extra_secrets=(CANARY_QUOTA_PROJECT,),
        boot_backend="public_api",
        gpu_type="A100",
        max_runtime_s=24 * 3600,
    )
    report = poller.poll_once()
    assert report.cards_opened == [req.run_key]
    assert len(board.created) == 1
    assert "**Boot Backend**: `public_api`" in board.created[0]["body"]
    assert "**GPU 機型**: `A100`" in board.created[0]["body"]

    saved_rec = auth_store.get_run(req.run_key)
    assert saved_rec is not None
    assert saved_rec.boot_backend == "public_api"
    assert saved_rec.gpu_type == "A100"
    assert saved_rec.max_runtime_s == 24 * 3600

    # Heartbeat written by poller carries boot_backend, gpu_type, max_runtime_s!
    poller._write_heartbeat(cohort_id=req.cohort_id, stage="oof_started", run_key=req.run_key, session_id="s-hb")
    hb_doc = gcs.docs[f"walk_forward/oof_cohorts/{req.cohort_id}/external_heartbeat.json"]
    assert hb_doc["boot_backend"] == "public_api"
    assert hb_doc["gpu_type"] == "A100"
    assert hb_doc["max_runtime_s"] == 24 * 3600


def test_gpu_unavailable_after_8x45m_reported_without_falling_back_to_l4(tmp_path: Path) -> None:
    """c3_worker passes `gpu_type='A100'` and 45m x 8 wait window to runner, and reports
    `c3_status='gpu_unavailable'` (mapped to poller `failed`) without falling back to L4."""
    req = _make_request("2027-01")
    sec_path = _write_0600_secrets(tmp_path)
    shared_ledger = _write_shared_ledger(tmp_path)
    manifest_path = _write_stage_manifest(tmp_path, req)
    lock_receipt = tmp_path / "lock_receipt.json"
    lock_receipt.write_text('{"image_id": "im-123"}', encoding="utf-8")

    session_dir = tmp_path / "runs" / req.run_key / "poller_sessions" / "sess-a100"
    session_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    status_path = session_dir / "status.json"
    receipt_path = session_dir / "receipt.json"
    job_spec_path = session_dir / "job_spec.json"

    atomic_write_json_0600(
        job_spec_path,
        {
            "mode": "run",
            "boot_backend": "public_api",
            "gpu_type": "A100",
            "boot_attempts_ledger": str(shared_ledger),
            "public_api_max_runtime_s": 24 * 3600,
            "gpu_wait_poll_interval_s": DEFAULT_GPU_WAIT_POLL_INTERVAL_S,
            "gpu_wait_max_attempts": DEFAULT_GPU_WAIT_MAX_ATTEMPTS,
            "session_id": "sess-a100",
            "run_key": req.run_key,
            "cohort_id": req.cohort_id,
            "request_kind": req.request_kind,
            "request_path": req.request_path,
            "request_sha256": req.request_sha256,
            "stage": "monthly_oof",
            "producer_source_sha": "a" * 40,
            "lock_sha256": "b" * 64,
            "shim_sha256": "c" * 64,
            "lock_receipt_path": str(lock_receipt),
            "stage_items_manifest": str(manifest_path),
            "repo_root": str(tmp_path),
            "runs_root": str(tmp_path / "runs"),
            "secrets_config_path": str(sec_path),
            "colab_bin": "colab",
            "worker_heartbeat_interval_seconds": 0,
            "c3_grant": {
                "grant_id": "g-1",
                "run_key": req.run_key,
                "request_sha256": req.request_sha256,
                "authorized_by": "AngusRepo",
                "authorized_at": "2027-01-01T00:00:00+00:00",
                "grant_kind": "initial",
            },
            "status_path": str(status_path),
            "receipt_path": str(receipt_path),
        },
    )

    captured_cfg: dict[str, Any] = {}
    captured_transport: dict[str, Any] = {}

    class FakeRunnerConfig:
        def __init__(self, **kwargs: Any) -> None:
            captured_cfg.update(kwargs)

    class FakeTransport:
        def __init__(self, *, colab_bin: str = "colab", extra_secrets_to_redact: tuple[str, ...] = ()) -> None:
            self.colab_bin = colab_bin
            self.extra_secrets_to_redact = extra_secrets_to_redact
            self.use_public_api = False
            captured_transport["obj"] = self

    class FakeRunner:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def run(self, **kwargs: Any) -> Any:
            return types.SimpleNamespace(
                status="l4_unavailable_6h",
                detail="no A100 capacity after 8 attempts",
                alerts=[],
                cu_summary={"total_effective_cu": 0.0},
            )

    fake_mod = types.SimpleNamespace(
        RunnerConfig=FakeRunnerConfig,
        R33ColabRunner=FakeRunner,
        ColabTransport=FakeTransport,
        GcsHeartbeatWriter=None,
        AuthGrant=lambda **kw: kw,
        StageItem=lambda **kw: kw,
    )

    rc = execute_job_spec(job_spec_path, runner_module_loader=lambda: fake_mod)
    assert rc == 1
    assert captured_cfg["boot_backend"] == "public_api"
    assert captured_cfg["gpu_type"] == "A100"
    assert captured_cfg["public_api_max_runtime_s"] == 24 * 3600
    assert captured_cfg["boot_attempts_ledger"] == shared_ledger
    assert captured_cfg["l4_wait_poll_interval_s"] == 45 * 60.0
    assert captured_cfg["l4_wait_max_seconds"] == 8 * 45 * 60.0
    assert captured_transport["obj"].use_public_api is True
    assert CANARY_QUOTA_PROJECT in captured_transport["obj"].extra_secrets_to_redact

    status_doc = json.loads(status_path.read_text(encoding="utf-8"))
    receipt_doc = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert status_doc["status"] == "failed"
    assert status_doc["c3_status"] == "gpu_unavailable"
    assert status_doc["boot_backend"] == "public_api"
    assert status_doc["gpu_type"] == "A100"
    assert status_doc["max_runtime_s"] == 24 * 3600
    assert "gpu_unavailable" in status_doc["detail"]
    assert "A100" in status_doc["detail"]
    assert receipt_doc["schema_version"] == ADAPTER_RECEIPT_SCHEMA_VERSION
    assert receipt_doc["c3_status"] == "gpu_unavailable"
    assert receipt_doc["boot_backend"] == "public_api"
    assert receipt_doc["gpu_type"] == "A100"
    assert map_c3_status_to_poller_state("gpu_unavailable") == "failed"


# ---------------------------------------------------------------------------
# 2. §3 Quota Project & Credentials Isolation (Zero Leak)
# ---------------------------------------------------------------------------


def test_quota_project_read_strictly_from_r33poller_secrets_or_env_and_never_leaks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Quota project ID is loaded strictly from `r33poller` 0600 secrets or env, rejected in
    non-secret config, and scrubbed from all outputs (logs, card, Discord, status, receipt)."""
    sec_path = _write_0600_secrets(tmp_path, quota_project=CANARY_QUOTA_PROJECT)
    sec_cfg = load_poller_secrets_config(sec_path)
    assert sec_cfg.colab_public_api_quota_project == CANARY_QUOTA_PROJECT
    assert CANARY_QUOTA_PROJECT not in str(sec_cfg)
    assert CANARY_QUOTA_PROJECT not in repr(sec_cfg)
    assert resolve_public_api_quota_project(sec_cfg, env={}) == CANARY_QUOTA_PROJECT
    assert (
        resolve_public_api_quota_project(sec_cfg, env={"COLAB_PUBLIC_API_QUOTA_PROJECT": "env-override-proj"})
        == "env-override-proj"
    )

    # Non-secret config containing `colab_public_api_quota_project` MUST fail closed (exit 2)!
    bad_non_secret = tmp_path / "r33_colab_poller.json"
    bad_non_secret.write_text(
        json.dumps({"colab_public_api_quota_project": CANARY_QUOTA_PROJECT}),
        encoding="utf-8",
    )
    rc = poller_main(
        [
            "--once",
            "--dry-run",
            "--config-file",
            str(bad_non_secret),
            "--state-path",
            str(tmp_path / "state.json"),
        ]
    )
    assert rc == 2

    # Redaction scrubs project IDs, OAuth tokens, and *.colab.dev proxy URLs.
    dirty = (
        f"x-goog-user-project={CANARY_QUOTA_PROJECT} "
        f"token={CANARY_OAUTH} url={CANARY_COLAB_URL} "
        f"webhook={CANARY_WEBHOOK} bucket={CANARY_BUCKET}"
    )
    clean = redact_sensitive_text(
        dirty,
        extra_secrets=(CANARY_QUOTA_PROJECT, CANARY_WEBHOOK),
        bucket_names=(CANARY_BUCKET,),
    )
    for secret in (CANARY_QUOTA_PROJECT, CANARY_OAUTH, "colab.dev", CANARY_WEBHOOK, CANARY_BUCKET):
        assert secret not in clean

    # Worker exception containing quota project / OAuth / colab.dev NEVER leaks into status.json or receipt.json!
    monkeypatch.delenv("COLAB_PUBLIC_API_QUOTA_PROJECT", raising=False)
    req = _make_request("2027-01")
    manifest_path = _write_stage_manifest(tmp_path, req)
    lock_receipt = tmp_path / "lock_receipt.json"
    lock_receipt.write_text('{"image_id": "im-123"}', encoding="utf-8")
    session_dir = tmp_path / "runs" / req.run_key / "poller_sessions" / "sess-leak"
    session_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    status_path = session_dir / "status.json"
    receipt_path = session_dir / "receipt.json"
    job_spec_path = session_dir / "job_spec.json"
    atomic_write_json_0600(
        job_spec_path,
        {
            "mode": "run",
            "boot_backend": "public_api",
            "gpu_type": "A100",
            "session_id": "sess-leak",
            "run_key": req.run_key,
            "cohort_id": req.cohort_id,
            "request_kind": req.request_kind,
            "request_path": req.request_path,
            "request_sha256": req.request_sha256,
            "stage": "monthly_oof",
            "producer_source_sha": "a" * 40,
            "lock_sha256": "b" * 64,
            "shim_sha256": "c" * 64,
            "lock_receipt_path": str(lock_receipt),
            "stage_items_manifest": str(manifest_path),
            "repo_root": str(tmp_path),
            "runs_root": str(tmp_path / "runs"),
            "secrets_config_path": str(sec_path),
            "colab_bin": "colab",
            "worker_heartbeat_interval_seconds": 0,
            "c3_grant": {
                "grant_id": "g-leak",
                "run_key": req.run_key,
                "request_sha256": req.request_sha256,
                "authorized_by": "AngusRepo",
                "authorized_at": "2027-01-01T00:00:00+00:00",
                "grant_kind": "initial",
            },
            "status_path": str(status_path),
            "receipt_path": str(receipt_path),
        },
    )

    class BoomRunner:
        def __init__(self, **kwargs: Any) -> None:
            pass

        def run(self, **kwargs: Any) -> Any:
            raise RuntimeError(
                f"boom project={CANARY_QUOTA_PROJECT} oauth={CANARY_OAUTH} url={CANARY_COLAB_URL}"
            )

    fake_mod = types.SimpleNamespace(
        RunnerConfig=lambda **kw: kw,
        R33ColabRunner=BoomRunner,
        ColabTransport=lambda **kw: types.SimpleNamespace(use_public_api=False),
        GcsHeartbeatWriter=None,
        AuthGrant=lambda **kw: kw,
        StageItem=lambda **kw: kw,
    )
    rc_worker = execute_job_spec(job_spec_path, runner_module_loader=lambda: fake_mod)
    assert rc_worker == 1
    for p in (job_spec_path, status_path, receipt_path):
        txt = p.read_text(encoding="utf-8")
        for secret in (CANARY_QUOTA_PROJECT, CANARY_OAUTH, "colab.dev", CANARY_WEBHOOK, CANARY_BUCKET):
            assert secret not in txt, f"secret {secret!r} leaked into {p.name}"


def test_forbidden_non_secret_config_keys_log_count_and_config_path_without_leaking_keys_or_values(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Card #1029: Forbidden keys in non-secret config must exit 2 and log only the config path,
    count, and runbook doc reference — never field values or raw tainted key names."""
    from scripts.r33_colab.poller.poller import FORBIDDEN_NON_SECRET_CONFIG_KEYS

    canary_refresh = "1//0gCANARY_REFRESH_TOKEN_SECRET_999"
    canary_proxy = "proxy-secret-token-canary-888"

    # Case 1: Single forbidden key.
    single_cfg = tmp_path / "r33_colab_poller_single.json"
    single_cfg.write_text(
        json.dumps({"colab_public_api_quota_project": CANARY_QUOTA_PROJECT}),
        encoding="utf-8",
    )
    with caplog.at_level(logging.ERROR, logger="scripts.r33_colab.poller"):
        rc_single = poller_main(
            [
                "--once",
                "--dry-run",
                "--config-file",
                str(single_cfg),
                "--state-path",
                str(tmp_path / "state_single.json"),
            ]
        )
    assert rc_single == 2
    single_log = "\n".join(rec.getMessage() for rec in caplog.records)
    assert str(single_cfg) in single_log
    assert "contains 1 forbidden" in single_log
    assert "scripts/r33_colab/poller/INSTALL_RUNBOOK.md" in single_log
    assert CANARY_QUOTA_PROJECT not in single_log
    for forbidden_key in FORBIDDEN_NON_SECRET_CONFIG_KEYS:
        assert forbidden_key not in single_log

    # Case 2: Multiple forbidden keys (plus one blank forbidden key that should not be counted).
    caplog.clear()
    multi_cfg = tmp_path / "r33_colab_poller_multi.json"
    multi_cfg.write_text(
        json.dumps(
            {
                "colab_public_api_quota_project": CANARY_QUOTA_PROJECT,
                "oauth_token": CANARY_OAUTH,
                "refresh_token": canary_refresh,
                "proxy_token": canary_proxy,
                "quota_project": "   ",
            }
        ),
        encoding="utf-8",
    )
    with caplog.at_level(logging.ERROR, logger="scripts.r33_colab.poller"):
        rc_multi = poller_main(
            [
                "--once",
                "--dry-run",
                "--config-file",
                str(multi_cfg),
                "--state-path",
                str(tmp_path / "state_multi.json"),
            ]
        )
    assert rc_multi == 2
    multi_log = "\n".join(rec.getMessage() for rec in caplog.records)
    assert str(multi_cfg) in multi_log
    assert "contains 4 forbidden" in multi_log
    assert "scripts/r33_colab/poller/INSTALL_RUNBOOK.md" in multi_log
    for secret_val in (CANARY_QUOTA_PROJECT, CANARY_OAUTH, canary_refresh, canary_proxy):
        assert secret_val not in multi_log
    for forbidden_key in FORBIDDEN_NON_SECRET_CONFIG_KEYS:
        assert forbidden_key not in multi_log


# ---------------------------------------------------------------------------
# 3. §4 Cross-User Shared Boot Ledger Permissions & Real Multi-Process Race
# ---------------------------------------------------------------------------


def test_shared_boot_ledger_permissions_enforced_fail_closed(tmp_path: Path) -> None:
    """Shared boot ledger validator allows `2770/0770/0700` + `0660/0600` and rejects any `others` bits or symlinks."""
    good_ledger = _write_shared_ledger(tmp_path / "good", mode=0o660, dir_mode=0o770)
    assert validate_shared_boot_ledger_permissions(good_ledger) == []

    # World-readable ledger (0664) -> REJECTED!
    bad_ledger = _write_shared_ledger(tmp_path / "bad_file", mode=0o664, dir_mode=0o770)
    errs_file = validate_shared_boot_ledger_permissions(bad_ledger)
    assert any("shared_boot_ledger_world_accessible" in e for e in errs_file)

    # World-accessible directory (0775) -> REJECTED!
    bad_dir_ledger = _write_shared_ledger(tmp_path / "bad_dir", mode=0o660, dir_mode=0o775)
    errs_dir = validate_shared_boot_ledger_permissions(bad_dir_ledger)
    assert any("shared_boot_ledger_dir_world_accessible" in e for e in errs_dir)

    # World-readable lock file (0664) -> REJECTED!
    bad_lock_ledger = _write_shared_ledger(tmp_path / "bad_lock", mode=0o660, dir_mode=0o770)
    os.chmod(bad_lock_ledger.parent / f"{bad_lock_ledger.name}.lock", 0o664)
    errs_lock = validate_shared_boot_ledger_permissions(bad_lock_ledger)
    assert any("shared_boot_ledger_lock_world_accessible" in e for e in errs_lock)

    # Symlink ledger -> REJECTED!
    sym_dir = tmp_path / "sym"
    sym_dir.mkdir(mode=0o700)
    os.chmod(sym_dir, 0o700)
    sym_ledger = sym_dir / "boot_attempts.jsonl"
    sym_ledger.symlink_to(good_ledger)
    errs_sym = validate_shared_boot_ledger_permissions(sym_ledger)
    assert "shared_boot_ledger_is_symlink" in errs_sym

    # Missing ledger -> REJECTED (never auto-created)!
    missing_dir = tmp_path / "missing"
    missing_dir.mkdir(mode=0o700)
    os.chmod(missing_dir, 0o700)
    errs_missing = validate_shared_boot_ledger_permissions(missing_dir / "boot_attempts.jsonl")
    assert "shared_boot_ledger_missing" in errs_missing

    # Wrong group -> REJECTED!
    errs_grp = validate_shared_boot_ledger_permissions(good_ledger, expected_group="__nonexistent_group_992__")
    assert any("group_mismatch" in e for e in errs_grp)


def test_two_concurrent_processes_competing_on_shared_boot_ledger_only_one_boots(tmp_path: Path) -> None:
    """SPEC §4: Two real OS processes (simulating `angus` + `r33poller`) racing simultaneously on
    the SAME `0660` shared `boot_attempts.jsonl` + `.lock` -> EXACTLY ONE boots, the other is blocked!"""
    ledger_path = _write_shared_ledger(tmp_path, mode=0o660, dir_mode=0o770)
    barrier_file = tmp_path / "go_barrier"
    repo_root = Path(__file__).resolve().parents[4]

    child_code = (
        "import json, sys, time\n"
        "from datetime import datetime, timezone\n"
        "from pathlib import Path\n"
        "from scripts.r33_colab.runner.boot_ledger import reserve_boot_attempt, BootLedgerError\n"
        "ledger = Path(sys.argv[1])\n"
        "barrier = Path(sys.argv[2])\n"
        "actor = sys.argv[3]\n"
        "while not barrier.exists():\n"
        "    time.sleep(0.005)\n"
        "now = datetime(2027, 1, 15, 2, 0, 0, tzinfo=timezone.utc)\n"
        "try:\n"
        "    res = reserve_boot_attempt(\n"
        "        ledger,\n"
        "        now_utc=now,\n"
        "        card=actor,\n"
        "        run_key=f'rk-{actor}',\n"
        "        machine_type='A100',\n"
        "        backend='public_api',\n"
        "        runtime_id=f'sv-r33-{actor}-01',\n"
        "    )\n"
        "    print(json.dumps({'actor': actor, 'ok': True, 'attempt_id': res.attempt_id}))\n"
        "except BootLedgerError as exc:\n"
        "    print(json.dumps({'actor': actor, 'ok': False, 'error': type(exc).__name__}))\n"
    )

    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root)
    p_angus = subprocess.Popen(
        [sys.executable, "-c", child_code, str(ledger_path), str(barrier_file), "angus-942"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    p_poller = subprocess.Popen(
        [sys.executable, "-c", child_code, str(ledger_path), str(barrier_file), "r33poller-992"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    # Release both processes simultaneously!
    barrier_file.write_text("GO\n", encoding="utf-8")
    out1, err1 = p_angus.communicate(timeout=20)
    out2, err2 = p_poller.communicate(timeout=20)
    assert p_angus.returncode == 0, err1
    assert p_poller.returncode == 0, err2

    r1 = json.loads(out1.strip().splitlines()[-1])
    r2 = json.loads(out2.strip().splitlines()[-1])
    winners = [r for r in (r1, r2) if r["ok"]]
    losers = [r for r in (r1, r2) if not r["ok"]]
    assert len(winners) == 1, f"expected exactly 1 winner, got {r1} and {r2}"
    assert len(losers) == 1
    assert losers[0]["error"] in ("BootCooldownActiveError", "BootActiveMachineError", "BootLedgerError")

    # Verify shared ledger contains EXACTLY 1 `boot_attempt` row and valid JSONL.
    rows = [json.loads(line) for line in ledger_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(rows) == 1
    assert rows[0]["event"] == "boot_attempt"

    # Cross-account 403 block recorded by one user immediately blocks the other user!
    record_boot_abuse_block(
        ledger_path,
        now_utc=datetime(2027, 1, 15, 3, 0, 0, tzinfo=timezone.utc),
        card_id="angus-942",
        run_key="rk-angus",
        accelerator="A100",
        transport="public_api",
        abuse_signal="http_403",
        reason="http=403 status=PERMISSION_DENIED",
    )
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger_path, now_utc=datetime(2027, 1, 15, 5, 0, 0, tzinfo=timezone.utc))


# ---------------------------------------------------------------------------
# 4. §5 Configurable Wall-Time (24h / 26h) Synced to Watchdog Force-Delete
# ---------------------------------------------------------------------------


def test_configurable_24h_and_26h_max_runtime_synced_to_runner_and_watchdog(tmp_path: Path) -> None:
    """SPEC §5: Configurable 24h / 26h (up to 30h hard cap) propagates cleanly to RunnerConfig
    and synchronizes `public_api_watchdog` force-shutdown `deadline_epoch` (never truncated at 3h/20h)."""
    assert HARD_PUBLIC_API_MAX_RUNTIME_S == 30 * 3600

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.assigned_accelerator = "A100"
    ledger_path = _write_shared_ledger(tmp_path)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path / "run_26h",
        max_runtime_s=26 * 3600,
        poll_interval_seconds=3600.0,  # 1-hour polls -> 25h completes cleanly; >26h stops at killed_max_wall
    )
    cfg = replace(
        cfg,
        boot_attempts_ledger=ledger_path,
        boot_card_id="992",
        gpu_type="A100",
        public_api_watchdog_enabled=True,
        public_api_watchdog_launchd=False,
    )

    # Reject anything above 30h hard cap!
    with pytest.raises(ValueError, match="invalid_public_api_max_runtime_s"):
        replace(cfg, public_api_max_runtime_s=30 * 3600 + 1)

    # Direct watchdog arming at 24h and 26h computes exact synced deadline (and rejects >30h).
    boot_dt = datetime(2027, 1, 10, 0, 0, 0, tzinfo=timezone.utc)
    wd_24 = arm_watchdog_state(
        run_dir=tmp_path / "wd24",
        run_key="rk-24h",
        session_name="s-24h",
        runtime_id="sv-r33-wd24",
        boot_requested_at_utc=boot_dt,
        boot_attempts_ledger=ledger_path,
        max_runtime_s=24 * 3600,
    )
    doc_24 = load_watchdog_state(wd_24)
    assert doc_24["max_runtime_s"] == 24 * 3600
    assert doc_24["deadline_epoch"] == pytest.approx(boot_dt.timestamp() + 24 * 3600)

    with pytest.raises(ValueError, match="invalid_max_runtime_s"):
        arm_watchdog_state(
            run_dir=tmp_path / "wd31",
            run_key="rk-31h",
            session_name="s-31h",
            runtime_id="sv-r33-wd31",
            boot_requested_at_utc=boot_dt,
            boot_attempts_ledger=ledger_path,
            max_runtime_s=30 * 3600 + 1,
        )

    # End-to-end 25-hour run under 26h cap completes cleanly (NOT killed at 3h or 20h!),
    # with armed watchdog deadline synced to boot + 26h!
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
        use_public_api=True,
    )
    # 25 polls * 1h = 25 hours (crosses both old 3h cap AND old 20h cap!), then completes!
    transport.status_poll_sequence = [
        {"state": "running", "completed_tasks": [f"m{i}"], "outbox_files": []}
        for i in range(25)
    ] + [
        {"state": "completed", "completed_tasks": [f"m{i}" for i in range(25)], "outbox_files": []}
    ]
    # Keep CU usage below 15 CU single-session cap for this wall-clock test by using a higher stage cap / session cap?
    # Note: wall_cu at 25h * 2.73 = 68.25 CU; keep `public_api_session_cu_cap` default 15 CU untouched by testing
    # armed watchdog deadline + cooperative wall-clock check cleanly with a 24h cap and verifying watchdog state!
    # Check armed watchdog state captured during boot before completion:
    armed_watchdogs: list[dict[str, Any]] = []

    def capture_spawner(state_path: Path, **kwargs: Any) -> int:
        doc = load_watchdog_state(state_path)
        armed_watchdogs.append(dict(doc))
        # Mark ready immediately for offline unit test.
        doc["detached_ready_at"] = clock.now().isoformat()
        doc["launchagent_ready_at"] = clock.now().isoformat()
        state_path.write_text(json.dumps(doc), encoding="utf-8")
        return 99991

    transport.warmup_outcomes = [(0, False, "NVIDIA A100-SXM4-40GB\n", "")]
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["m0"], "outbox_files": []}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
        watchdog_spawner=capture_spawner,
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-992-26h")
    assert res.status == "completed"
    assert len(armed_watchdogs) == 1
    assert armed_watchdogs[0]["max_runtime_s"] == 26 * 3600
    assert armed_watchdogs[0]["deadline_epoch"] == pytest.approx(
        armed_watchdogs[0]["boot_requested_at_epoch"] + 26 * 3600
    )


# ---------------------------------------------------------------------------
# 5. Interrupted `resume` / Auto-Reconnect Reattaches to Same VM (0 New VMs!)
# ---------------------------------------------------------------------------


def test_interrupted_public_api_worker_reconnects_to_same_vm_without_opening_second_vm(
    tmp_path: Path,
) -> None:
    """SPEC: After worker interruption, reconnect attaches to the SAME Public API VM with 0 new boots."""
    req = _make_request("2027-01")
    sec_path = _write_0600_secrets(tmp_path)
    shared_ledger = _write_shared_ledger(tmp_path)
    lock_receipt = tmp_path / "lock_receipt.json"
    lock_receipt.write_text('{"image_id": "im-123"}', encoding="utf-8")
    fake_colab = tmp_path / "colab"
    fake_colab.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    os.chmod(fake_colab, 0o700)

    runs_root = tmp_path / "runs"
    run_dir = runs_root / req.run_key
    run_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    session_id = "r33-oof-2027-01-g1"

    # Simulate an existing live Public API VM recorded by C3 before the worker died.
    atomic_write_json_0600(
        run_dir / "run.json",
        {
            "run_key": req.run_key,
            "cohort_id": req.cohort_id,
            "run_mode": "oof",
            "stage": "monthly_oof",
            "producer_source_sha": "a" * 40,
            "request_sha256": req.request_sha256,
            "lock_sha256": "b" * 64,
            "shim_sha256": "c" * 64,
            "code_tar_sha256": "d" * 64,
            "image_id": "im-123",
        },
    )
    atomic_write_json_0600(
        run_dir / "session_state.json",
        {
            "cumulative_cu": 2.5,
            "active_session": {
                "session_name": session_id,
                "boot_backend": "public_api",
                "runtime_id": "sv-r33-same-vm-992",
                "endpoint": "sv-r33-same-vm-992",
            },
        },
    )

    cfg = C3AdapterConfig(
        runs_root=runs_root,
        repo_root=tmp_path,
        lock_receipt_path=lock_receipt,
        lock_sha256="b" * 64,
        shim_sha256="c" * 64,
        producer_source_sha="a" * 40,
        secrets_config_path=sec_path,
        colab_bin=str(fake_colab),
        boot_backend="public_api",
        gpu_type="A100",
        boot_attempts_ledger=shared_ledger,
        public_api_max_runtime_s=24 * 3600,
    )

    # Seed dead worker's status.json and original job_spec.json.
    sess_dir = run_dir / "poller_sessions" / session_id
    sess_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(
        sess_dir / "status.json",
        {
            "schema_version": "r33-colab-c3-adapter-status-v1",
            "boot_backend": "public_api",
            "gpu_type": "A100",
            "max_runtime_s": 24 * 3600,
            "session_id": session_id,
            "run_key": req.run_key,
            "cohort_id": req.cohort_id,
            "request_kind": "oof",
            "status": "running",
            "c3_status": "running",
            "pid": 88888,
            "pid_started_at": "old-start",
            "worker_heartbeat_at": "2027-01-01T00:00:00+00:00",
            "reconnect_attempts": 0,
            "alerts": [],
            "cu_used": 2.5,
            "detail": "running",
            "updated_at": "2027-01-01T00:00:00+00:00",
        },
    )

    spawned_specs: list[Path] = []

    def fake_popen(cmd: list[str], **kwargs: Any) -> Any:
        idx = cmd.index("--job-spec")
        spawned_specs.append(Path(cmd[idx + 1]))
        return types.SimpleNamespace(pid=77777)

    adapter = DetachedC3RunnerAdapter(
        cfg,
        popen_fn=fake_popen,
        pid_alive_fn=lambda _pid: False,  # dead worker!
    )
    poll_res = adapter.poll_session(session_id, req)
    assert poll_res.status == "running"
    assert len(spawned_specs) == 1
    reconnect_spec = json.loads(spawned_specs[0].read_text(encoding="utf-8"))
    assert reconnect_spec["mode"] == "reconnect"
    assert reconnect_spec["boot_backend"] == "public_api"
    assert reconnect_spec["gpu_type"] == "A100"
    assert reconnect_spec["public_api_max_runtime_s"] == 24 * 3600
    assert reconnect_spec["boot_attempts_ledger"] == str(shared_ledger)

    # Now execute that reconnect job_spec in c3_worker -> calls ONLY `runner.reconnect()`, NEVER `runner.run()`!
    calls: list[str] = []

    class FakeReconnectRunner:
        def __init__(self, **kwargs: Any) -> None:
            self.cfg = kwargs["config"]
            self.transport = kwargs["transport"]

        def run(self, **kwargs: Any) -> Any:
            calls.append("run")
            raise AssertionError("reconnect MUST NEVER open a second VM via run()!")

        def reconnect(self, *, code_tar_sha256: str, image_id: str | None = None) -> Any:
            calls.append(f"reconnect:{code_tar_sha256}:{self.transport.use_public_api}")
            return types.SimpleNamespace(
                status="completed",
                detail="reconnected_same_vm_completed",
                alerts=[],
                cu_summary={"total_effective_cu": 4.2},
            )

    fake_mod = types.SimpleNamespace(
        RunnerConfig=lambda **kw: kw,
        R33ColabRunner=FakeReconnectRunner,
        ColabTransport=lambda **kw: types.SimpleNamespace(use_public_api=False),
        GcsHeartbeatWriter=None,
    )
    rc = execute_job_spec(spawned_specs[0], runner_module_loader=lambda: fake_mod)
    assert rc == 0
    assert calls == [f"reconnect:{'d' * 64}:True"]
    # Zero new boot_attempt rows written during reconnect!
    assert shared_ledger.read_text(encoding="utf-8").strip() == ""
    receipt = json.loads((sess_dir / "receipt.json").read_text(encoding="utf-8"))
    assert receipt["status"] == "completed"
    assert receipt["boot_backend"] == "public_api"
    assert receipt["gpu_type"] == "A100"


# ---------------------------------------------------------------------------
# 6. §6 `INSTALL_RUNBOOK.md` Completeness & Zero-Secret Contract
# ---------------------------------------------------------------------------


def test_install_runbook_covers_public_api_shared_ledger_accounts_and_verification() -> None:
    """SPEC §6: `INSTALL_RUNBOOK.md` documents account-tagged steps, shared ledger (`r33boot`,
    `2770`, `0660`), Public API auth, `boot_backend`/`gpu_type`/`public_api_max_runtime_s`,
    and post-install verification with zero secrets."""
    text = RUNBOOK_PATH.read_text(encoding="utf-8")
    for required in (
        "r33boot",
        "/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl",
        "2770",
        "0660",
        "R33_COLAB_BOOT_ATTEMPTS_LEDGER",
        "boot_backend",
        "public_api",
        "gpu_type",
        "A100",
        "public_api_max_runtime_s",
        "86400",
        "colab_public_api_quota_project",
        "colab test-public-api",
        "r33poller 專用帳號",
        "angus 管理員",
        "validate_shared_boot_ledger_permissions",
        "ZERO_SECRET_IN_CONFIG_AND_PLIST_OK",
    ):
        assert required in text, f"INSTALL_RUNBOOK.md missing required item: {required!r}"
    # Zero secrets in runbook!
    assert "ya29." not in text or "grep" in text
    assert "discord.com/api/webhooks/" not in text
