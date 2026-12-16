"""Tests for C3↔C7 detached subprocess adapter, grant mapping, worker execution, reconnect, alerts, and CU provider."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import importlib
import inspect
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import types
from typing import Any, Callable, Mapping

import pytest

from scripts.r33_colab.poller.auth_store import AuthorizationGrant, derive_run_key
from scripts.r33_colab.poller.c3_adapter import (
    C3AdapterConfig,
    ColabCliCuBalanceProvider,
    DetachedC3RunnerAdapter,
    atomic_write_json_0600,
    map_c3_status_to_poller_state,
    map_poller_grant_to_c3_grant_dict,
    resolve_colab_bin,
)
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.poller import ExternalRequest

COHORT_ID = "active8-2026-01-19-2026-11-27-tr60-te21"
REQ_SHA = hashlib.sha256(b"c3-adapter-request-fixture").hexdigest()
RUN_KEY = derive_run_key(COHORT_ID, "oof", REQ_SHA)
FAKE_BUCKET = "secret-c3-adapter-bucket-demo"
FAKE_SA = "c3-worker@demo-proj.iam.gserviceaccount.com"
CODE_TAR_SHA = "e" * 64


def _make_request(*, payload: dict[str, Any] | None = None) -> ExternalRequest:
    base_payload: dict[str, Any] = {
        "producer_source_sha": "abcdef1234567890abcdef1234567890abcdef12",
    }
    if payload is not None:
        base_payload.update(payload)
    return ExternalRequest(
        cohort_id=COHORT_ID,
        request_kind="oof",
        request_path=f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json",
        request_sha256=REQ_SHA,
        run_key=RUN_KEY,
        candidate_models=("lightgbm", "extratrees"),
        payload=base_payload,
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


def _try_import_real_c3_runner() -> Any | None:
    try:
        return importlib.import_module("scripts.r33_colab.runner")
    except ModuleNotFoundError:
        return None


def _make_strict_c3_contract_module(
    *,
    captured_calls: list[dict[str, Any]],
    should_explode: dict[str, bool] | None = None,
    emit_idle_alert: bool = False,
    reconnect_status: str = "session_lost",
    check_status_during_run: Callable[[], None] | None = None,
) -> Any:
    """Strict mock matching exact C3 (#682 fc3506de0) constructor/method signatures (no **kwargs)."""
    explode_state = should_explode if should_explode is not None else {"flag": False}

    @dataclass
    class _StrictAuthGrant:
        grant_id: str
        run_key: str
        request_sha256: str
        authorized_by: str
        authorized_at: str
        grant_kind: str = "initial"

    @dataclass(frozen=True)
    class _StrictAlertEvent:
        code: str
        message: str
        run_key: str
        cohort_id: str
        session_name: str
        details: dict[str, Any] = field(default_factory=dict)

    @dataclass(frozen=True)
    class _StrictRunnerConfig:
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
        required_families: tuple[str, ...] = ("LightGBM", "ExtraTrees")
        required_challengers: tuple[str, ...] = ()
        extra_secrets_to_redact: tuple[str, ...] = ()

    @dataclass(frozen=True)
    class _StrictStageItem:
        rel_path: str
        local_path: Path
        sha256: str
        category: str = "input"

    @dataclass
    class _StrictColabTransport:
        colab_bin: str = "colab"
        cli_timeout_s: float = 600.0
        extra_secrets_to_redact: tuple[str, ...] = ()

    class _StrictGcsHeartbeatWriter:
        # Exact signature from C3 runner.py:944-950 (`extra_secrets`, NOT `extra_secrets_to_redact`).
        def __init__(
            self,
            bucket: Any,
            *,
            now_fn: Callable[[], datetime] | None = None,
            extra_secrets: tuple[str, ...] = (),
        ) -> None:
            self.bucket = bucket
            self.now_fn = now_fn
            self.extra_secrets = extra_secrets

    def _strict_resolve_models(payload: Mapping[str, Any]) -> tuple[tuple[str, ...], tuple[str, ...]]:
        fams = tuple(payload.get("models") or payload.get("expected_models") or ())
        challs = tuple(payload.get("challengers") or payload.get("challenger_slots") or ())
        return fams, challs

    class _StrictR33ColabRunner:
        def __init__(
            self,
            config: _StrictRunnerConfig,
            transport: _StrictColabTransport,
            *,
            gcs_bucket: Any = None,
            heartbeat_writer: _StrictGcsHeartbeatWriter | None = None,
            on_alert: Callable[[_StrictAlertEvent], None] | None = None,
        ) -> None:
            self.config = config
            self.transport = transport
            self.gcs_bucket = gcs_bucket
            self.heartbeat_writer = heartbeat_writer
            self.on_alert = on_alert

        def run(
            self,
            *,
            auth_grant: _StrictAuthGrant,
            stage_items: list[Any],
            session_name: str,
        ):
            captured_calls.append(
                {
                    "method": "run",
                    "config": self.config,
                    "transport": self.transport,
                    "heartbeat_writer": self.heartbeat_writer,
                    "grant": auth_grant,
                    "stage_items": list(stage_items),
                    "session_name": session_name,
                    "has_on_alert": self.on_alert is not None,
                }
            )
            alerts: list[_StrictAlertEvent] = []
            if emit_idle_alert and self.on_alert is not None:
                ev = _StrictAlertEvent(
                    code="runner_idle_45m",
                    message=f"No task progress for 45m on gs://{FAKE_BUCKET}/outbox",
                    run_key=self.config.run_key,
                    cohort_id=self.config.cohort_id,
                    session_name=session_name,
                )
                alerts.append(ev)
                self.on_alert(ev)
                if check_status_during_run is not None:
                    check_status_during_run()
            if explode_state["flag"]:
                raise RuntimeError(
                    f"403 GET https://storage.googleapis.com/storage/v1/b/{FAKE_BUCKET}/o "
                    f"denied for {FAKE_SA}"
                )
            return types.SimpleNamespace(
                status="completed",
                cu_summary={"total_effective_cu": 29.4},
                alerts=alerts,
                detail="all_7_windows_completed",
            )

        def reconnect(
            self,
            *,
            code_tar_sha256: str,
            image_id: str | None = None,
        ):
            captured_calls.append(
                {
                    "method": "reconnect",
                    "config": self.config,
                    "transport": self.transport,
                    "heartbeat_writer": self.heartbeat_writer,
                    "code_tar_sha256": code_tar_sha256,
                    "image_id": image_id,
                }
            )
            return types.SimpleNamespace(
                status=reconnect_status,
                cu_summary={"total_effective_cu": 12.25},
                alerts=[],
                detail=f"reconnect_{reconnect_status}",
            )

    return types.SimpleNamespace(
        AuthGrant=_StrictAuthGrant,
        AlertEvent=_StrictAlertEvent,
        RunnerConfig=_StrictRunnerConfig,
        R33ColabRunner=_StrictR33ColabRunner,
        StageItem=_StrictStageItem,
        ColabTransport=_StrictColabTransport,
        GcsHeartbeatWriter=_StrictGcsHeartbeatWriter,
        resolve_required_oof_models_from_request=_strict_resolve_models,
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


def test_f1_resolve_colab_bin_checks_path_and_local_bin_and_preflight(tmp_path: Path) -> None:
    # When PATH lacks `colab`, resolve_colab_bin finds `~/.local/bin/colab` if executable.
    fake_home = tmp_path / "home"
    local_colab = fake_home / ".local" / "bin" / "colab"
    local_colab.parent.mkdir(parents=True)
    local_colab.write_text("#!/bin/sh\necho ok\n", encoding="utf-8")
    os.chmod(local_colab, 0o755)

    assert resolve_colab_bin("colab", home_dir=fake_home, which_fn=lambda _: None) == str(local_colab)
    assert resolve_colab_bin("colab", home_dir=tmp_path / "empty_home", which_fn=lambda _: None) is None
    assert resolve_colab_bin(str(local_colab)) == str(local_colab)
    assert resolve_colab_bin(str(tmp_path / "nonexistent" / "colab")) is None

    # Preflight catches missing lock_receipt, hashes, producer_source_sha, and colab binary.
    bad_cfg = C3AdapterConfig(runs_root=tmp_path / "runs", repo_root=tmp_path)
    errs = bad_cfg.validate_preflight(home_dir=tmp_path / "empty_home", which_fn=lambda _: None)
    assert set(errs) == {
        "lock_receipt_path_missing",
        "lock_sha256_missing",
        "shim_sha256_missing",
        "producer_source_sha_missing",
        "colab_bin_not_found",
    }

    receipt = tmp_path / "lock_receipt.json"
    receipt.write_text(json.dumps({"modal_image_id": "im-test"}), encoding="utf-8")
    good_cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        producer_source_sha="1" * 40,
        colab_bin=str(local_colab),
    )
    assert good_cfg.validate_preflight(home_dir=tmp_path / "empty_home", which_fn=lambda _: None) == []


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
        colab_bin="/opt/fake/bin/colab",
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

    # Verify job_spec.json has 0600 permissions, proper C3 grant fields, colab_bin, and zero secrets.
    job_spec_path = Path(spawn_calls[0]["cmd"][-1])
    assert stat.S_IMODE(job_spec_path.stat().st_mode) == 0o600
    spec_text = job_spec_path.read_text(encoding="utf-8")
    assert FAKE_BUCKET not in spec_text
    spec_obj = json.loads(spec_text)
    assert spec_obj["mode"] == "run"
    assert spec_obj["colab_bin"] == "/opt/fake/bin/colab"
    assert spec_obj["c3_grant"]["authorized_by"] == "AngusRepo"
    assert spec_obj["c3_grant"]["grant_kind"] == "initial"
    assert spec_obj["producer_source_sha"] == "abcdef1234567890abcdef1234567890abcdef12"

    # Seed C3 session_state.json with cumulative_cu (NO active_session) -> poll_session surfaces it while running.
    c3_state_path = cfg.runs_root / RUN_KEY / "session_state.json"
    c3_state_path.parent.mkdir(parents=True, exist_ok=True)
    c3_state_path.write_text(json.dumps({"cumulative_cu": 14.75, "active_session": None}), encoding="utf-8")

    st_running = adapter.poll_session(start_res.session_id, req)
    assert st_running.status == "running"
    assert st_running.cu_used == pytest.approx(14.75)

    # Worker crashes without active_session and without terminal status -> fail-closed `interrupted` (D5).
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


def test_f2_dead_worker_with_active_c3_session_spawns_reconnect_and_handles_session_lost(
    tmp_path: Path,
) -> None:
    """F2: Dead worker + active_session in C3 session_state.json MUST spawn reconnect(), NOT interrupted."""
    spawn_calls: list[list[str]] = []
    alive_pids: set[int] = set()
    next_pid = {"val": 50001}
    now = {"dt": datetime(2026, 12, 16, 11, 5, 0, tzinfo=timezone.utc)}

    class _FakeProc:
        def __init__(self, pid: int) -> None:
            self.pid = pid

    def fake_popen(cmd, **kwargs):
        pid = next_pid["val"]
        next_pid["val"] += 1
        spawn_calls.append(list(cmd))
        alive_pids.add(pid)
        return _FakeProc(pid)

    receipt = tmp_path / "lock_receipt.json"
    receipt.write_text(json.dumps({"modal_image_id": "im-r33-test"}), encoding="utf-8")
    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        colab_bin="/opt/fake/bin/colab",
    )
    adapter = DetachedC3RunnerAdapter(
        cfg,
        bucket_names=(FAKE_BUCKET,),
        popen_fn=fake_popen,
        pid_alive_fn=lambda pid: pid in alive_pids,
        now_fn=lambda: now["dt"],
    )

    req = _make_request()
    grant = _make_grant(action="go")
    start_res = adapter.start_session(req, grant)
    assert len(spawn_calls) == 1

    # Seed C3 immutable run.json and live active_session in session_state.json.
    run_dir = cfg.runs_root / RUN_KEY
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "run.json").write_text(
        json.dumps(
            {
                "run_key": RUN_KEY,
                "cohort_id": COHORT_ID,
                "run_mode": "oof",
                "stage": "monthly_oof",
                "producer_source_sha": "abcdef1234567890abcdef1234567890abcdef12",
                "request_sha256": REQ_SHA,
                "lock_sha256": "a" * 64,
                "code_tar_sha256": CODE_TAR_SHA,
                "shim_sha256": "b" * 64,
                "image_id": "im-r33-test",
                "stage_cu_cap": 150.0,
            }
        ),
        encoding="utf-8",
    )
    (run_dir / "session_state.json").write_text(
        json.dumps(
            {
                "cumulative_cu": 8.5,
                "active_session": {
                    "session_name": start_res.session_id,
                    "remote_status_path": "/content/r33_colab/work/status.json",
                    "remote_outbox_dir": "/content/r33_colab/outbox",
                },
            }
        ),
        encoding="utf-8",
    )

    # First worker dies (e.g. Mac reboot / OOM) with NO terminal status written.
    alive_pids.discard(50001)
    st_reconnect = adapter.poll_session(start_res.session_id, req)
    assert st_reconnect.status == "running"
    assert "reconnecting_detached_c3_worker" in st_reconnect.detail
    assert len(spawn_calls) == 2

    # Inspect reconnect_job_spec.json: mode=reconnect, code_tar_sha256 from run.json, NO c3_grant (D5).
    reconnect_spec_path = Path(spawn_calls[1][-1])
    reconnect_spec = json.loads(reconnect_spec_path.read_text(encoding="utf-8"))
    assert reconnect_spec["mode"] == "reconnect"
    assert reconnect_spec["code_tar_sha256"] == CODE_TAR_SHA
    assert reconnect_spec["image_id"] == "im-r33-test"
    assert "c3_grant" not in reconnect_spec

    # Run the reconnect job spec against strict C3 contract -> session_lost maps to interrupted!
    captured: list[dict[str, Any]] = []
    strict_mod = _make_strict_c3_contract_module(
        captured_calls=captured,
        reconnect_status="session_lost",
    )

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return FAKE_BUCKET

    rc = execute_job_spec(
        reconnect_spec_path,
        runner_module_loader=lambda: strict_mod,
        keychain=_FakeKeychain(),
        gcs_bucket_loader=lambda name: {"bucket": name},
    )
    assert rc == 1
    assert len(captured) == 1
    assert captured[0]["method"] == "reconnect"
    assert captured[0]["code_tar_sha256"] == CODE_TAR_SHA
    assert captured[0]["image_id"] == "im-r33-test"

    # Next poll observes terminal `interrupted` (`session_lost`) so poller asks Wei for resume TOTP.
    alive_pids.discard(50002)
    st_after = adapter.poll_session(start_res.session_id, req)
    assert st_after.status == "interrupted"
    assert st_after.cu_used == pytest.approx(12.25)


def test_f2_pid_reused_or_stale_heartbeat_is_not_treated_as_running(tmp_path: Path) -> None:
    """F2: Reused PID (different process start time) or >15m stale heartbeat MUST NOT return running."""
    now = {"dt": datetime(2026, 12, 16, 11, 0, 0, tzinfo=timezone.utc)}
    pid_starts = {60001: "Wed Dec 16 11:00:00 2026", 60002: "Wed Dec 16 11:05:00 2026"}
    next_pid = {"val": 60001}

    class _FakeProc:
        def __init__(self, pid: int) -> None:
            self.pid = pid

    def fake_popen(cmd, **kwargs):
        pid = next_pid["val"]
        next_pid["val"] += 1
        return _FakeProc(pid)

    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        worker_stale_timeout_seconds=900.0,
    )
    adapter = DetachedC3RunnerAdapter(
        cfg,
        popen_fn=fake_popen,
        pid_alive_fn=lambda _pid: True,  # OS reports PID exists (e.g. reused after reboot!)
        pid_start_time_fn=lambda pid: pid_starts.get(pid),
        now_fn=lambda: now["dt"],
    )

    req = _make_request()
    res1 = adapter.start_session(req, _make_grant(action="go", grant_id="grant-pid-reuse"))
    assert adapter.poll_session(res1.session_id, req).status == "running"

    # Simulate Mac reboot reusing PID 60001 for an unrelated process with a new start timestamp.
    pid_starts[60001] = "Wed Dec 16 11:03:21 2026"
    st_reused = adapter.poll_session(res1.session_id, req)
    assert st_reused.status == "interrupted"
    assert "pid_reused_or_start_time_mismatch" in st_reused.detail

    # Case B: PID alive + same start time, but heartbeat stale > 15 min -> dead, NOT running.
    res2 = adapter.start_session(req, _make_grant(action="resume", grant_id="grant-stale-hb"))
    now["dt"] = now["dt"] + timedelta(minutes=16)
    st_stale = adapter.poll_session(res2.session_id, req)
    assert st_stale.status == "interrupted"
    assert "worker_heartbeat_stale" in st_stale.detail


def test_c3_worker_executes_strict_c3_runner_end_to_end_forwards_alerts_and_redacts(
    tmp_path: Path,
) -> None:
    captured_calls: list[dict[str, Any]] = []
    should_explode = {"flag": False}
    status_path = tmp_path / "status.json"
    observed_mid_run_status: list[dict[str, Any]] = []

    def _inspect_mid_run() -> None:
        observed_mid_run_status.append(json.loads(status_path.read_text(encoding="utf-8")))

    fake_runner_mod = _make_strict_c3_contract_module(
        captured_calls=captured_calls,
        should_explode=should_explode,
        emit_idle_alert=True,
        check_status_during_run=_inspect_mid_run,
    )

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return FAKE_BUCKET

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
    job_spec_path = tmp_path / "job_spec.json"
    atomic_write_json_0600(
        job_spec_path,
        {
            "mode": "run",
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
            "colab_bin": "/Users/test/.local/bin/colab",
            "worker_heartbeat_interval_seconds": 0,
            "c3_grant": map_poller_grant_to_c3_grant_dict(_make_grant(action="go")),
            "request_models_hint": {
                "models": ["LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer"],
                "challengers": ["extratrees_mkt0", "lightgbm_noetf"],
            },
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
    # F1: GcsHeartbeatWriter received `extra_secrets` and ColabTransport received `colab_bin`.
    assert FAKE_BUCKET in captured_calls[0]["heartbeat_writer"].extra_secrets
    assert captured_calls[0]["transport"].colab_bin == "/Users/test/.local/bin/colab"
    # S2: Cohort-specific 7-family required_families passed to C3 RunnerConfig.
    assert len(captured_calls[0]["config"].required_families) == 7
    assert captured_calls[0]["config"].required_challengers == ("extratrees_mkt0", "lightgbm_noetf")

    # F3: Alert was written to status.json WHILE still running (before terminal status) and redacted.
    assert len(observed_mid_run_status) == 1
    assert observed_mid_run_status[0]["status"] == "running"
    assert len(observed_mid_run_status[0]["alerts"]) == 1
    assert observed_mid_run_status[0]["alerts"][0]["code"] == "runner_idle_45m"
    assert FAKE_BUCKET not in observed_mid_run_status[0]["alerts"][0]["message"]

    status_data = json.loads(status_path.read_text(encoding="utf-8"))
    assert status_data["status"] == "completed"
    assert status_data["cu_used"] == pytest.approx(29.4)
    assert len(status_data["alerts"]) == 1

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


def test_f1_f2_f3_real_c3_runner_contract_when_installed_or_strict_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract test: runs directly against REAL scripts.r33_colab.runner when present (e.g. wt-both),
    or strict exact-signature mirror otherwise (0 skipped in standalone #681 tree).
    """
    real_c3 = _try_import_real_c3_runner()

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return FAKE_BUCKET

    class _FakeBlob:
        def upload_from_string(self, data: str, content_type: str = "") -> None:
            pass

    class _FakeBucket:
        name = FAKE_BUCKET

        def blob(self, path: str) -> _FakeBlob:
            return _FakeBlob()

    lock_receipt = tmp_path / "lock_receipt.json"
    lock_receipt.write_text(json.dumps({"modal_image_id": "im-contract-123"}), encoding="utf-8")
    runs_root = tmp_path / "runs"
    status_path = tmp_path / "status.json"

    if real_c3 is not None:
        # 1. Verify exact parameter names on real C3 classes.
        hb_sig = inspect.signature(real_c3.GcsHeartbeatWriter.__init__)
        assert "extra_secrets" in hb_sig.parameters
        assert "extra_secrets_to_redact" not in hb_sig.parameters
        tr_sig = inspect.signature(real_c3.ColabTransport.__init__)
        assert "colab_bin" in tr_sig.parameters
        runner_sig = inspect.signature(real_c3.R33ColabRunner.__init__)
        assert "on_alert" in runner_sig.parameters
        rec_sig = inspect.signature(real_c3.R33ColabRunner.reconnect)
        assert "code_tar_sha256" in rec_sig.parameters

        # 2. Execute real `execute_job_spec` (mode=run) against real C3 classes through runner.run().
        run_reached = {"called": False, "on_alert_wired": False, "colab_bin": ""}
        orig_run = real_c3.R33ColabRunner.run

        def _spy_run(self, *, auth_grant, stage_items, session_name, **kwargs):
            run_reached["called"] = True
            run_reached["on_alert_wired"] = self.on_alert is not None
            run_reached["colab_bin"] = self.transport.colab_bin
            assert isinstance(self.heartbeat_writer, real_c3.GcsHeartbeatWriter)
            assert FAKE_BUCKET in self.heartbeat_writer.extra_secrets
            assert isinstance(auth_grant, real_c3.AuthGrant)
            assert auth_grant.authorized_by == "AngusRepo"
            # Emit a real C3 AlertEvent to prove on_alert -> status.json.alerts works end-to-end.
            self._emit_alert(
                code="runner_idle_45m",
                message=f"Idle 45m on gs://{FAKE_BUCKET}/x",
                session_name=session_name,
            )
            return real_c3.RunResult(
                status="completed",
                run_key=self.config.run_key,
                cohort_id=self.config.cohort_id,
                run_mode=self.config.run_mode,
                session_name=session_name,
                outbox_dir=self.config.outbox_dir,
                vm_sha256_manifest_path=None,
                downloaded_files={},
                excluded_outbox_paths={},
                cu_summary={"total_effective_cu": 7.5},
                alerts=list(self.alerts),
                session_stopped=True,
                sessions_verified_empty=True,
                detail="contract_run_ok",
            )

        monkeypatch.setattr(real_c3.R33ColabRunner, "run", _spy_run)
        job_spec_path = tmp_path / "real_run_spec.json"
        atomic_write_json_0600(
            job_spec_path,
            {
                "mode": "run",
                "session_id": "r33-oof-contract-1",
                "run_key": RUN_KEY,
                "cohort_id": COHORT_ID,
                "request_kind": "oof",
                "request_path": f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json",
                "request_sha256": REQ_SHA,
                "stage": "monthly_oof",
                "producer_source_sha": "1" * 40,
                "lock_sha256": "2" * 64,
                "shim_sha256": "3" * 64,
                "lock_receipt_path": str(lock_receipt),
                "repo_root": str(tmp_path),
                "runs_root": str(runs_root),
                "keychain_service": "com.stockvision.r33-colab-poller",
                "bucket_keychain_account": "gcs-models-bucket",
                "colab_bin": "/opt/test/.local/bin/colab",
                "worker_heartbeat_interval_seconds": 0,
                "c3_grant": map_poller_grant_to_c3_grant_dict(_make_grant(action="go")),
                "request_models_hint": {
                    "models": ["LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer"],
                    "challengers": ["extratrees_mkt0"],
                },
                "status_path": str(status_path),
            },
        )
        rc = execute_job_spec(
            job_spec_path,
            runner_module_loader=lambda: real_c3,
            keychain=_FakeKeychain(),
            gcs_bucket_loader=lambda _name: _FakeBucket(),
        )
        monkeypatch.setattr(real_c3.R33ColabRunner, "run", orig_run)
        assert rc == 0
        assert run_reached == {
            "called": True,
            "on_alert_wired": True,
            "colab_bin": "/opt/test/.local/bin/colab",
        }
        st = json.loads(status_path.read_text(encoding="utf-8"))
        assert st["status"] == "completed"
        assert st["cu_used"] == pytest.approx(7.5)
        assert len(st["alerts"]) == 1
        assert st["alerts"][0]["code"] == "runner_idle_45m"
        assert FAKE_BUCKET not in st["alerts"][0]["message"]

        # 3. Execute REAL C3 `runner.reconnect()` end-to-end (without monkeypatching reconnect!)
        #    with a fake transport whose `list_sessions()` returns [] -> real C3 returns `session_lost`.
        run_dir = runs_root / RUN_KEY
        run_dir.mkdir(parents=True, exist_ok=True)
        record = real_c3.ImmutableRunRecord(
            run_key=RUN_KEY,
            cohort_id=COHORT_ID,
            run_mode="oof",
            stage="monthly_oof",
            producer_source_sha="1" * 40,
            request_sha256=REQ_SHA,
            lock_sha256="2" * 64,
            code_tar_sha256=CODE_TAR_SHA,
            shim_sha256="3" * 64,
            image_id="im-contract-123",
            stage_cu_cap=150.0,
        )
        real_c3.write_or_verify_run_json(run_dir, record)
        (run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": RUN_KEY,
                    "stage": "monthly_oof",
                    "used_grant_ids": ["grant-abcdef123456"],
                    "cumulative_cu": 4.2,
                    "downloaded_files": {},
                    "excluded_outbox_paths": {},
                    "active_session": {
                        "session_name": "r33-oof-contract-1",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": "2026-12-16T11:00:10+00:00",
                        "started_at_iso": "2026-12-16T11:00:15+00:00",
                    },
                    "pending_session": None,
                }
            ),
            encoding="utf-8",
        )
        reconnect_status_path = tmp_path / "reconnect_status.json"
        reconnect_spec_path = tmp_path / "real_reconnect_spec.json"
        atomic_write_json_0600(
            reconnect_spec_path,
            {
                "mode": "reconnect",
                "session_id": "r33-oof-contract-1",
                "run_key": RUN_KEY,
                "cohort_id": COHORT_ID,
                "request_kind": "oof",
                "request_path": f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json",
                "request_sha256": REQ_SHA,
                "stage": "monthly_oof",
                "producer_source_sha": "1" * 40,
                "lock_sha256": "2" * 64,
                "shim_sha256": "3" * 64,
                "code_tar_sha256": CODE_TAR_SHA,
                "image_id": "im-contract-123",
                "lock_receipt_path": str(lock_receipt),
                "repo_root": str(tmp_path),
                "runs_root": str(runs_root),
                "keychain_service": "com.stockvision.r33-colab-poller",
                "bucket_keychain_account": "gcs-models-bucket",
                "colab_bin": "/opt/test/.local/bin/colab",
                "worker_heartbeat_interval_seconds": 0,
                "status_path": str(reconnect_status_path),
            },
        )

        class _FakeRealTransport(real_c3.ColabTransport):
            def list_sessions(self) -> list[str]:
                return []

        rc_rec = execute_job_spec(
            reconnect_spec_path,
            runner_module_loader=lambda: real_c3,
            keychain=_FakeKeychain(),
            gcs_bucket_loader=lambda _name: _FakeBucket(),
            transport_factory=lambda _cls, colab_bin, extra_secrets: _FakeRealTransport(
                colab_bin=colab_bin,
                extra_secrets_to_redact=extra_secrets,
            ),
        )
        assert rc_rec == 1
        rec_st = json.loads(reconnect_status_path.read_text(encoding="utf-8"))
        assert rec_st["status"] == "interrupted"
        assert rec_st["c3_status"] == "session_lost"
        assert rec_st["cu_used"] is not None and rec_st["cu_used"] >= 4.2
    else:
        # Standalone #681 tree (before #682 merges): verify against strict exact-signature mirror.
        captured: list[dict[str, Any]] = []
        strict_mod = _make_strict_c3_contract_module(
            captured_calls=captured,
            emit_idle_alert=True,
            reconnect_status="session_lost",
        )
        hb_sig = inspect.signature(strict_mod.GcsHeartbeatWriter.__init__)
        assert "extra_secrets" in hb_sig.parameters
        assert "extra_secrets_to_redact" not in hb_sig.parameters

        job_spec_path = tmp_path / "strict_run_spec.json"
        atomic_write_json_0600(
            job_spec_path,
            {
                "mode": "run",
                "session_id": "r33-oof-contract-1",
                "run_key": RUN_KEY,
                "cohort_id": COHORT_ID,
                "request_kind": "oof",
                "request_path": f"walk_forward/oof_cohorts/{COHORT_ID}/oof_request.json",
                "request_sha256": REQ_SHA,
                "stage": "monthly_oof",
                "producer_source_sha": "1" * 40,
                "lock_sha256": "2" * 64,
                "shim_sha256": "3" * 64,
                "lock_receipt_path": str(lock_receipt),
                "repo_root": str(tmp_path),
                "runs_root": str(runs_root),
                "keychain_service": "com.stockvision.r33-colab-poller",
                "bucket_keychain_account": "gcs-models-bucket",
                "colab_bin": "/opt/test/.local/bin/colab",
                "worker_heartbeat_interval_seconds": 0,
                "c3_grant": map_poller_grant_to_c3_grant_dict(_make_grant(action="go")),
                "status_path": str(status_path),
            },
        )
        assert (
            execute_job_spec(
                job_spec_path,
                runner_module_loader=lambda: strict_mod,
                keychain=_FakeKeychain(),
                gcs_bucket_loader=lambda _name: _FakeBucket(),
            )
            == 0
        )
        assert captured[0]["method"] == "run"
        assert captured[0]["has_on_alert"] is True
        assert captured[0]["transport"].colab_bin == "/opt/test/.local/bin/colab"


def test_s6_adapter_stop_session_kills_alive_worker_and_stops_colab_session(tmp_path: Path) -> None:
    killed: list[tuple[int, int]] = []
    stop_cmds: list[list[str]] = []
    alive_pids = {77001}

    class _FakeProc:
        pid = 77001

    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        colab_bin="/opt/fake/bin/colab",
    )
    adapter = DetachedC3RunnerAdapter(
        cfg,
        popen_fn=lambda *a, **kw: _FakeProc(),
        pid_alive_fn=lambda pid: pid in alive_pids,
        command_runner=lambda cmd, timeout_s: (
            stop_cmds.append(list(cmd))
            or subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        ),
        kill_pid_fn=lambda pid, sig: killed.append((pid, sig)),
        now_fn=lambda: datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc),
    )

    req = _make_request()
    res = adapter.start_session(req, _make_grant(action="go"))
    adapter.stop_session(res.session_id, req)

    assert killed == [(77001, signal.SIGTERM)]
    assert stop_cmds == [["/opt/fake/bin/colab", "stop", "-s", res.session_id]]


def test_colab_cli_cu_balance_provider_parses_real_output_uses_local_bin_and_falls_back(
    tmp_path: Path,
) -> None:
    seen_cmds: list[list[str]] = []

    fake_home = tmp_path / "home"
    local_colab = fake_home / ".local" / "bin" / "colab"
    local_colab.parent.mkdir(parents=True)
    local_colab.write_text("#!/bin/sh\n", encoding="utf-8")
    os.chmod(local_colab, 0o755)

    def ok_runner(cmd, timeout_s):
        seen_cmds.append(list(cmd))
        return subprocess.CompletedProcess(
            cmd,
            0,
            stdout="[colab] Current balance: 2467.06 compute units\n",
            stderr="",
        )

    snap = ColabCliCuBalanceProvider(
        command_runner=ok_runner,
        which_fn=lambda _: None,
        home_dir=fake_home,
    ).get_cu_balance()
    assert snap.remaining_cu == pytest.approx(2467.06)
    assert snap.summary == "colab usage"
    assert seen_cmds == [[str(local_colab), "usage"]]

    def missing_runner(cmd, timeout_s):
        raise FileNotFoundError("colab not installed")

    fallback = ColabCliCuBalanceProvider(command_runner=missing_runner).get_cu_balance()
    assert fallback.remaining_cu is None
    assert fallback.summary == "unknown"
