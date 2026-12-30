"""Card #992 CR r1: abandoned Public API VMs are verified gone or alerted; bad settings fail before TOTP."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import types
from typing import Any

import pytest

from scripts.r33_colab.poller.c3_adapter import (
    C3AdapterConfig,
    DetachedC3RunnerAdapter,
    SessionStopUnverifiedError,
    atomic_write_json_0600,
)
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.poller import ColabPoller
from scripts.r33_colab.poller.tests.test_card992_poller_public_api import (
    CANARY_QUOTA_PROJECT,
    RUNBOOK_PATH,
    _make_request,
    _write_0600_secrets,
    _write_shared_ledger,
)
from scripts.r33_colab.runner import public_api as pub
from scripts.r33_colab.runner.boot_ledger import check_boot_allowed, reserve_boot_attempt

RUNTIME_ID = "sv-r33-stop-992"


def _setup(tmp_path: Path, *, state_key: str = "active_session") -> tuple[C3AdapterConfig, Any, Path, Path]:
    req = _make_request()
    ledger = _write_shared_ledger(tmp_path)
    run_dir = tmp_path / "runs" / req.run_key
    session_dir = run_dir / "poller_sessions" / "s1"
    session_dir.mkdir(parents=True)
    atomic_write_json_0600(
        run_dir / "session_state.json",
        {state_key: {"session_name": "s1", "boot_backend": "public_api", "runtime_id": RUNTIME_ID}},
    )
    atomic_write_json_0600(session_dir / "status.json", {"status": "running", "pid": None})
    receipt = tmp_path / "lock.json"
    receipt.write_text("{}", encoding="utf-8")
    lock_file = tmp_path / "scripts" / "r33_colab" / "env" / "lock" / "modal_lock.txt"
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    lock_file.write_text("# test lock\nnumpy==1.26.4\n", encoding="utf-8")
    import hashlib as _hl
    lock_sha = _hl.sha256(lock_file.read_bytes()).hexdigest()
    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256=lock_sha,
        shim_sha256="b" * 64,
        producer_source_sha="c" * 40,
        secrets_config_path=_write_0600_secrets(tmp_path),
        colab_bin="/usr/bin/true",
        boot_backend="public_api",
        boot_attempts_ledger=ledger,
    )
    return cfg, req, session_dir / "status.json", ledger


@pytest.fixture
def fake_client(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    for key in pub.QUOTA_PROJECT_ENV_VARS:
        monkeypatch.delenv(key, raising=False)
    seen: dict[str, Any] = {"deleted": [], "result": {"verified": True}}

    class FakeClient:
        def __init__(self, *, quota_project: str | None = None, **_kw: Any) -> None:
            seen["quota_project"] = quota_project

        def delete_runtime_verified(self, runtime_id: str) -> dict[str, Any]:
            seen["deleted"].append(runtime_id)
            return seen["result"]

    monkeypatch.setattr(pub, "ColabPublicApiClient", FakeClient)
    return seen


@pytest.mark.parametrize("state_key", ["active_session", "pending_session"])
def test_stop_uses_secrets_file_project_verifies_and_closes_ledger_slot(
    tmp_path: Path, fake_client: dict[str, Any], state_key: str
) -> None:
    cfg, req, status_path, ledger = _setup(tmp_path, state_key=state_key)
    booted = datetime.now(timezone.utc) - timedelta(hours=1)
    reserve_boot_attempt(
        ledger, now_utc=booted, card="992", run_key=req.run_key, machine_type="A100",
        backend="public_api", runtime_id=RUNTIME_ID,
    )
    DetachedC3RunnerAdapter(cfg, pid_alive_fn=lambda _p: False).stop_session("s1", req)
    assert fake_client["quota_project"] == CANARY_QUOTA_PROJECT
    assert fake_client["deleted"] == [RUNTIME_ID]
    assert json.loads(status_path.read_text())["c3_status"] == "abandoned_stopped"
    text = ledger.read_text(encoding="utf-8")
    assert '"machine_stopped"' in text and RUNTIME_ID not in text
    # GPU slot is free again once the cooldown has passed.
    later = datetime.now(timezone.utc) + timedelta(hours=1)
    check_boot_allowed(ledger, now_utc=later, transport="public_api", accelerator="A100")


def test_stop_unverified_raises_and_never_claims_stopped(tmp_path: Path, fake_client: dict[str, Any]) -> None:
    cfg, req, status_path, ledger = _setup(tmp_path)
    fake_client["result"] = {"verified": False, "last_error": f"still_exists project={CANARY_QUOTA_PROJECT}"}
    with pytest.raises(SessionStopUnverifiedError) as err:
        DetachedC3RunnerAdapter(cfg, pid_alive_fn=lambda _p: False).stop_session("s1", req)
    assert CANARY_QUOTA_PROJECT not in str(err.value)
    raw = status_path.read_text(encoding="utf-8")
    assert json.loads(raw)["c3_status"] == "abandoned_stop_unverified"
    assert CANARY_QUOTA_PROJECT not in raw
    assert ledger.read_text(encoding="utf-8") == ""


def test_abandoned_run_with_unverified_stop_alerts_discord_and_card(tmp_path: Path) -> None:
    sent: list[str] = []
    comments: list[str] = []

    def stop(*_a: Any) -> None:
        raise SessionStopUnverifiedError("vm_not_confirmed_deleted:x")

    fake = types.SimpleNamespace(
        _runner_guard=types.SimpleNamespace(stop_session=stop),
        _logger=types.SimpleNamespace(warning=lambda *a: None),
        _redact=lambda t: t,
        _auth_store=types.SimpleNamespace(mark_session_stopped=lambda _g: None, upsert_run=lambda *a, **k: None),
        _safe_notify_discord=sent.append,
        _safe_post_card_comment=lambda _n, m: comments.append(m),
        _safe_mark_issue_done=lambda *a, **k: None,
        _now=lambda: datetime.now(timezone.utc),
    )
    req = _make_request()
    record = types.SimpleNamespace(
        status="running", active_session_id="s1", active_grant_id="g", run_key=req.run_key,
        issue_number=1, project_item_id="p",
    )
    report = types.SimpleNamespace(cards_abandoned_closed=[])
    ColabPoller._close_abandoned_record(fake, record, "external", report, request=req)
    assert len(sent) == 1 and "手動關機" in sent[0]
    assert "手動關機" in comments[0]


def test_public_api_preflight_rejects_split_ledger_and_unpayable_runtime_before_totp(tmp_path: Path) -> None:
    cfg, *_ = _setup(tmp_path)
    assert cfg.validate_preflight() == []
    assert "public_api_boot_attempts_ledger_required" in replace(cfg, boot_attempts_ledger=None).validate_preflight()
    errs = replace(cfg, public_api_max_runtime_s=24 * 3600, public_api_session_cu_cap=15.0).validate_preflight()
    assert any(e.startswith("public_api_session_cu_cap_below_runtime:") for e in errs)
    errs = replace(cfg, public_api_session_cu_cap=1e6).validate_preflight()
    assert any(e.startswith("invalid_public_api_session_cu_cap:") for e in errs)
    # Legacy cli mode is untouched by the new checks.
    cli = replace(cfg, boot_backend="cli", boot_attempts_ledger=None, public_api_max_runtime_s=24 * 3600)
    assert cli.validate_preflight() == []


def test_runbook_installs_colab_python_where_public_api_looks_and_links_old_ledger_and_lock() -> None:
    text = RUNBOOK_PATH.read_text(encoding="utf-8")
    rel = pub.DEFAULT_COLAB_CLI_PYTHON.relative_to(Path.home())
    assert f"/Users/r33poller/{rel.parent.parent}" in text
    assert "pip install colab-cli" not in text
    assert "3.11" not in text  # google-colab-cli 0.8.1 requires Python >= 3.12
    assert 'for suffix in "" ".lock"' in text
    assert "PYTHONPATH=/Users/r33poller/stockvision-poller-wt" in text


@pytest.mark.parametrize(
    ("message", "expected"),
    [("reconnect_public_api_transient_error:timeout", "running"), ("reconnect_boom", "failed")],
)
def test_reconnect_outage_keeps_run_open_instead_of_failing_with_vm_running(
    tmp_path: Path, message: str, expected: str
) -> None:
    cfg, req, status_path, ledger = _setup(tmp_path)
    spec_path = status_path.parent / "reconnect_job_spec.json"
    atomic_write_json_0600(
        spec_path,
        {
            "mode": "reconnect", "boot_backend": "public_api", "gpu_type": "A100",
            "boot_attempts_ledger": str(ledger), "session_id": "s1", "run_key": req.run_key,
            "cohort_id": req.cohort_id, "request_kind": req.request_kind, "request_path": req.request_path,
            "request_sha256": req.request_sha256, "stage": "monthly_oof", "producer_source_sha": "a" * 40,
            "lock_sha256": "b" * 64, "shim_sha256": "c" * 64, "code_tar_sha256": "d" * 64,
            "lock_receipt_path": str(cfg.lock_receipt_path), "repo_root": str(tmp_path),
            "runs_root": str(cfg.runs_root), "secrets_config_path": str(cfg.secrets_config_path),
            "colab_bin": "colab", "worker_heartbeat_interval_seconds": 0,
            "status_path": str(status_path), "receipt_path": str(status_path.parent / "receipt.json"),
        },
    )

    class Runner:
        def __init__(self, **_kw: Any) -> None:
            pass

        def reconnect(self, **_kw: Any) -> Any:
            raise RuntimeError(message)

    fake_mod = types.SimpleNamespace(
        RunnerConfig=lambda **kw: kw,
        R33ColabRunner=Runner,
        ColabTransport=lambda **_kw: types.SimpleNamespace(use_public_api=False),
        GcsHeartbeatWriter=None,
    )
    execute_job_spec(spec_path, runner_module_loader=lambda: fake_mod)
    assert json.loads(status_path.read_text(encoding="utf-8"))["status"] == expected
