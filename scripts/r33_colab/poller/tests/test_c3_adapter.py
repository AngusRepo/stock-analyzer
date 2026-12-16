"""Tests for C3↔C7 detached subprocess adapter, grant mapping, worker execution, and CU provider."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import stat
import subprocess
import types
from typing import Any

import pytest

from scripts.r33_colab.poller.auth_store import AuthorizationGrant, derive_run_key
from scripts.r33_colab.poller.c3_adapter import (
    C3AdapterConfig,
    ColabCliCuBalanceProvider,
    DetachedC3RunnerAdapter,
    atomic_write_json_0600,
    map_c3_status_to_poller_state,
    map_poller_grant_to_c3_grant_dict,
)
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.poller import ExternalRequest

COHORT_ID = "active8-2026-01-19-2026-11-27-tr60-te21"
REQ_SHA = hashlib.sha256(b"c3-adapter-request-fixture").hexdigest()
RUN_KEY = derive_run_key(COHORT_ID, "oof", REQ_SHA)
FAKE_BUCKET = "secret-c3-adapter-bucket-demo"
FAKE_SA = "c3-worker@demo-proj.iam.gserviceaccount.com"


def _make_request() -> ExternalRequest:
    return ExternalRequest(
        cohort_id=COHORT_ID,
        request_kind="oof",
        request_path=f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json",
        request_sha256=REQ_SHA,
        run_key=RUN_KEY,
        candidate_models=("lightgbm", "extratrees"),
        payload={"producer_source_sha": "abcdef1234567890abcdef1234567890abcdef12"},
    )


def _make_grant(action: str = "go", grant_id: str = "grant-abcdef123456") -> AuthorizationGrant:
    return AuthorizationGrant(
        grant_id=grant_id,
        action=action,  # type: ignore[arg-type]
        run_key=RUN_KEY,
        cohort_id=COHORT_ID,
        request_kind="oof",
        request_sha256=REQ_SHA,
        comment_id="c-101",
        author_login="AngusRepo",
        authorized_at="2026-12-16T11:00:10+00:00",
        time_step=58900000,
        consumed=True,
    )


def test_c3_grant_mapping_matches_c3_auth_grant_contract() -> None:
    go_dict = map_poller_grant_to_c3_grant_dict(_make_grant(action="go"))
    assert go_dict == {
        "grant_id": "grant-abcdef123456",
        "run_key": RUN_KEY,
        "request_sha256": REQ_SHA,
        "authorized_by": "AngusRepo",
        "authorized_at": "2026-12-16T11:00:10+00:00",
        "grant_kind": "initial",
    }

    resume_dict = map_poller_grant_to_c3_grant_dict(_make_grant(action="resume", grant_id="grant-2"))
    assert resume_dict["grant_kind"] == "resume"
    assert resume_dict["authorized_by"] == "AngusRepo"


@pytest.mark.parametrize(
    ("c3_status", "expected"),
    [
        ("completed", "completed"),
        ("session_lost", "interrupted"),
        ("killed_max_wall", "interrupted"),
        ("stopped_cu_cap", "failed"),
        ("l4_unavailable_6h", "failed"),
        ("failed", "failed"),
        ("unexpected_unknown_state", "failed"),
    ],
)
def test_c3_status_mapping_covers_all_c3_terminal_states(c3_status: str, expected: str) -> None:
    assert map_c3_status_to_poller_state(c3_status) == expected


def test_detached_c3_adapter_start_poll_and_worker_crash_fail_closed(tmp_path: Path) -> None:
    spawn_calls: list[dict[str, Any]] = []
    alive_pids: set[int] = set()

    class _FakeProc:
        def __init__(self, pid: int) -> None:
            self.pid = pid

    def fake_popen(cmd, **kwargs):
        spawn_calls.append({"cmd": list(cmd), "kwargs": dict(kwargs)})
        alive_pids.add(42424)
        return _FakeProc(42424)

    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        lock_receipt_path=tmp_path / "lock_receipt.json",
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
    )
    adapter = DetachedC3RunnerAdapter(
        cfg,
        bucket_names=(FAKE_BUCKET,),
        popen_fn=fake_popen,
        pid_alive_fn=lambda pid: pid in alive_pids,
        now_fn=lambda: datetime(2026, 12, 16, 11, 5, 0, tzinfo=timezone.utc),
    )

    req = _make_request()
    grant = _make_grant(action="go")
    start_res = adapter.start_session(req, grant)

    assert start_res.status == "running"
    assert len(spawn_calls) == 1
    assert spawn_calls[0]["kwargs"]["start_new_session"] is True
    assert spawn_calls[0]["kwargs"]["stdin"] == subprocess.DEVNULL
    assert spawn_calls[0]["kwargs"]["close_fds"] is True
    assert FAKE_BUCKET not in " ".join(spawn_calls[0]["cmd"])

    # Verify job_spec.json has 0600 permissions, proper C3 grant fields, and zero bucket/secrets.
    job_spec_path = Path(spawn_calls[0]["cmd"][-1])
    assert stat.S_IMODE(job_spec_path.stat().st_mode) == 0o600
    spec_text = job_spec_path.read_text(encoding="utf-8")
    assert FAKE_BUCKET not in spec_text
    spec_obj = json.loads(spec_text)
    assert spec_obj["c3_grant"]["authorized_by"] == "AngusRepo"
    assert spec_obj["c3_grant"]["grant_kind"] == "initial"
    assert spec_obj["producer_source_sha"] == "abcdef1234567890abcdef1234567890abcdef12"

    # Seed C3 session_state.json with cumulative_cu -> poll_session surfaces it while running.
    c3_state_path = cfg.runs_root / RUN_KEY / "session_state.json"
    c3_state_path.parent.mkdir(parents=True, exist_ok=True)
    c3_state_path.write_text(json.dumps({"cumulative_cu": 14.75}), encoding="utf-8")

    st_running = adapter.poll_session(start_res.session_id, req)
    assert st_running.status == "running"
    assert st_running.cu_used == pytest.approx(14.75)

    # Worker crashes without writing terminal status -> fail-closed `interrupted` (D5).
    alive_pids.discard(42424)
    st_lost = adapter.poll_session(start_res.session_id, req)
    assert st_lost.status == "interrupted"
    assert st_lost.detail == "detached_worker_exited_without_terminal_status"

    # Second session where worker cleanly writes terminal `completed` status.
    grant2 = _make_grant(action="resume", grant_id="grant-222233334444")
    start_res2 = adapter.start_session(req, grant2)
    status_path2 = cfg.runs_root / RUN_KEY / "poller_sessions" / start_res2.session_id / "status.json"
    alive_pids.discard(42424)
    atomic_write_json_0600(
        status_path2,
        {
            "session_id": start_res2.session_id,
            "status": "completed",
            "c3_status": "completed",
            "cu_used": 31.5,
            "detail": f"done gs://{FAKE_BUCKET}/manifest.json",
        },
    )
    st_done = adapter.poll_session(start_res2.session_id, req)
    assert st_done.status == "completed"
    assert st_done.cu_used == pytest.approx(31.5)
    assert FAKE_BUCKET not in st_done.detail


def test_c3_worker_executes_fake_c3_runner_end_to_end_and_redacts_errors(tmp_path: Path) -> None:
    captured_calls: list[dict[str, Any]] = []
    should_explode = {"flag": False}

    @dataclass
    class _FakeAuthGrant:
        grant_id: str
        run_key: str
        request_sha256: str
        authorized_by: str
        authorized_at: str
        grant_kind: str = "initial"

    @dataclass(frozen=True)
    class _FakeRunnerConfig:
        run_key: str
        cohort_id: str
        run_mode: str
        stage: str
        producer_source_sha: str
        request_sha256: str
        lock_sha256: str
        shim_sha256: str
        lock_receipt_path: Path
        repo_root: Path
        runs_root: Path
        extra_secrets_to_redact: tuple[str, ...] = ()

    @dataclass(frozen=True)
    class _FakeStageItem:
        rel_path: str
        local_path: Path
        sha256: str
        category: str = "input"

    class _FakeTransport:
        pass

    class _FakeHeartbeatWriter:
        def __init__(self, bucket: Any, *, extra_secrets_to_redact: tuple[str, ...] = ()) -> None:
            self.bucket = bucket
            self.extra_secrets_to_redact = extra_secrets_to_redact

    class _FakeRunner:
        def __init__(self, *, config: _FakeRunnerConfig, transport: Any, heartbeat_writer: Any) -> None:
            self.config = config
            self.transport = transport
            self.heartbeat_writer = heartbeat_writer

        def run(self, *, auth_grant: _FakeAuthGrant, stage_items: list[Any], session_name: str):
            captured_calls.append(
                {
                    "config": self.config,
                    "grant": auth_grant,
                    "stage_items": list(stage_items),
                    "session_name": session_name,
                }
            )
            if should_explode["flag"]:
                raise RuntimeError(
                    f"403 GET https://storage.googleapis.com/storage/v1/b/{FAKE_BUCKET}/o "
                    f"denied for {FAKE_SA}"
                )
            return types.SimpleNamespace(
                status="completed",
                cu_summary={"total_effective_cu": 29.4},
                detail="all_7_windows_completed",
            )

    fake_runner_mod = types.SimpleNamespace(
        AuthGrant=_FakeAuthGrant,
        RunnerConfig=_FakeRunnerConfig,
        R33ColabRunner=_FakeRunner,
        StageItem=_FakeStageItem,
        ColabTransport=_FakeTransport,
        GcsHeartbeatWriter=_FakeHeartbeatWriter,
    )

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return FAKE_BUCKET

    # Prepare manifest and job spec.
    manifest_path = tmp_path / "stage_manifest.json"
    manifest_path.write_text(
        json.dumps(
            [
                {
                    "rel_path": "universal/prep.parquet",
                    "local_path": str(tmp_path / "prep.parquet"),
                    "sha256": "c" * 64,
                    "category": "prep",
                }
            ]
        ),
        encoding="utf-8",
    )
    status_path = tmp_path / "status.json"
    job_spec_path = tmp_path / "job_spec.json"
    atomic_write_json_0600(
        job_spec_path,
        {
            "session_id": "r33-oof-demo-12345",
            "run_key": RUN_KEY,
            "cohort_id": COHORT_ID,
            "request_kind": "oof",
            "request_path": f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json",
            "request_sha256": REQ_SHA,
            "stage": "monthly_oof",
            "producer_source_sha": "1" * 40,
            "lock_sha256": "2" * 64,
            "shim_sha256": "3" * 64,
            "lock_receipt_path": str(tmp_path / "lock_receipt.json"),
            "stage_items_manifest": str(manifest_path),
            "repo_root": str(tmp_path),
            "runs_root": str(tmp_path / "runs"),
            "keychain_service": "com.stockvision.r33-colab-poller",
            "bucket_keychain_account": "gcs-models-bucket",
            "c3_grant": map_poller_grant_to_c3_grant_dict(_make_grant(action="go")),
            "extra_runner_config": {"future_r2_optional_field": "ignored_cleanly"},
            "status_path": str(status_path),
        },
    )

    rc = execute_job_spec(
        job_spec_path,
        runner_module_loader=lambda: fake_runner_mod,
        keychain=_FakeKeychain(),
        gcs_bucket_loader=lambda name: {"bucket": name},
    )
    assert rc == 0
    assert len(captured_calls) == 1
    assert captured_calls[0]["grant"].authorized_by == "AngusRepo"
    assert captured_calls[0]["grant"].grant_kind == "initial"
    assert len(captured_calls[0]["stage_items"]) == 1
    assert FAKE_BUCKET in captured_calls[0]["config"].extra_secrets_to_redact

    status_data = json.loads(status_path.read_text(encoding="utf-8"))
    assert status_data["status"] == "completed"
    assert status_data["cu_used"] == pytest.approx(29.4)

    # Error path must redact bucket and SA email from status.json.
    should_explode["flag"] = True
    rc_err = execute_job_spec(
        job_spec_path,
        runner_module_loader=lambda: fake_runner_mod,
        keychain=_FakeKeychain(),
        gcs_bucket_loader=lambda name: {"bucket": name},
    )
    assert rc_err == 1
    err_text = status_path.read_text(encoding="utf-8")
    assert FAKE_BUCKET not in err_text
    assert FAKE_SA not in err_text
    err_data = json.loads(err_text)
    assert err_data["status"] == "failed"


def test_colab_cli_cu_balance_provider_parses_real_output_and_falls_back() -> None:
    def ok_runner(cmd, timeout_s):
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout="[colab] Current balance: 2467.06 compute units\n",
            stderr="",
        )

    snap = ColabCliCuBalanceProvider(command_runner=ok_runner).get_cu_balance()
    assert snap.remaining_cu == pytest.approx(2467.06)
    assert snap.summary == "colab usage"

    def missing_runner(cmd, timeout_s):
        raise FileNotFoundError("colab not installed")

    fallback = ColabCliCuBalanceProvider(command_runner=missing_runner).get_cu_balance()
    assert fallback.remaining_cu is None
    assert fallback.summary == "unknown"
