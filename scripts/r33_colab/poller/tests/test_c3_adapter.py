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
    STAGE_MANIFEST_SCHEMA_VERSION,
    atomic_write_json_0600,
    map_c3_status_to_poller_state,
    map_poller_grant_to_c3_grant_dict,
    plan_stage_objects_for_request,
    resolve_colab_bin,
)
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.poller import ExternalRequest, compute_request_sha256

COHORT_ID = "active8-2026-01-19-2026-11-27-tr60-te21"
PREP_PREFIX = f"universal/cohorts/{COHORT_ID}"
SEQ_PREFIX = f"universal/cohorts/{COHORT_ID}/seq"
_DEFAULT_REQ_UNSIGNED: dict[str, Any] = {
    "cohort_id": COHORT_ID,
    "producer_source_sha": "abcdef1234567890abcdef1234567890abcdef12",
    "prep_gcs_prefix": PREP_PREFIX,
    "sequence_gcs_prefix": SEQ_PREFIX,
}
REQ_SHA = compute_request_sha256(_DEFAULT_REQ_UNSIGNED)
RUN_KEY = derive_run_key(COHORT_ID, "oof", REQ_SHA)
FAKE_BUCKET = "secret-c3-adapter-bucket-demo"
FAKE_SA = "c3-worker@demo-proj.iam.gserviceaccount.com"
CODE_TAR_SHA = "e" * 64


class _InMemoryGcsStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_bytes(self, path: str, data: bytes) -> None:
        self.objects[path] = bytes(data)

    def put_json(self, path: str, payload: Mapping[str, Any]) -> None:
        self.objects[path] = json.dumps(dict(payload), sort_keys=True).encode("utf-8")

    def list_paths(self, prefix: str) -> list[str]:
        return sorted(p for p in self.objects if p.startswith(prefix))

    def exists(self, path: str) -> bool:
        return path in self.objects

    def read_bytes(self, path: str) -> bytes | None:
        return self.objects.get(path)

    def read_json(self, path: str) -> dict[str, Any] | None:
        raw = self.objects.get(path)
        if raw is None:
            return None
        return json.loads(raw.decode("utf-8"))

    def write_json(self, path: str, payload: dict[str, Any]) -> None:
        self.put_json(path, payload)


def _make_request(
    *,
    payload: dict[str, Any] | None = None,
    cohort_id: str = COHORT_ID,
    request_kind: str = "oof",
    request_path: str | None = None,
) -> ExternalRequest:
    base_payload: dict[str, Any] = dict(_DEFAULT_REQ_UNSIGNED)
    if cohort_id != COHORT_ID:
        base_payload["cohort_id"] = cohort_id
        base_payload["prep_gcs_prefix"] = f"universal/cohorts/{cohort_id}"
        base_payload["sequence_gcs_prefix"] = f"universal/cohorts/{cohort_id}/seq"
    if payload is not None:
        base_payload.update(payload)
    req_sha = compute_request_sha256(base_payload)
    signed_payload = {**base_payload, "request_sha256": req_sha}
    run_key = derive_run_key(cohort_id, request_kind, req_sha)  # type: ignore[arg-type]
    rel_req_path = request_path or (
        f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json"
        if request_kind == "oof"
        else f"walk_forward/oof_cohorts/{cohort_id}/full_fit/2026-12-16.run1.request.json"
    )
    return ExternalRequest(
        cohort_id=cohort_id,
        request_kind=request_kind,  # type: ignore[arg-type]
        request_path=rel_req_path,
        request_sha256=req_sha,
        run_key=run_key,
        candidate_models=("lightgbm", "extratrees"),
        payload=signed_payload,
    )


def _seed_valid_stage_store(req: ExternalRequest) -> _InMemoryGcsStore:
    store = _InMemoryGcsStore()
    store.put_json(req.request_path, req.payload)
    prep_prefix = str(req.payload.get("prep_gcs_prefix") or req.payload.get("gcs_prefix") or "").strip("/")
    if prep_prefix:
        batch_bytes = b"synthetic-prep-batch-0"
        batch_rel = f"{prep_prefix}/prep/batch_0.npz"
        store.put_bytes(batch_rel, batch_bytes)
        store.put_json(f"{prep_prefix}/prep/feature_names.json", {"features": ["f1", "f2"]})
        store.put_json(
            f"{prep_prefix}/prep/manifest.json",
            {
                "status": "ready",
                "cohort_id": req.cohort_id,
                "output_gcs_prefix": prep_prefix,
                "output_checksums": {batch_rel: hashlib.sha256(batch_bytes).hexdigest()},
            },
        )
    seq_prefix = str(req.payload.get("sequence_gcs_prefix") or "").strip("/")
    if seq_prefix:
        store.put_bytes(f"{seq_prefix}/prep/batch_0.npz", b"synthetic-seq-batch-0")
        store.put_json(
            f"{seq_prefix}/prep/sequence_manifest.json",
            {
                "status": "ready",
                "cohort_id": req.cohort_id,
                "output_gcs_prefix": seq_prefix,
            },
        )
    return store


def _write_valid_local_stage_manifest(
    tmp_path: Path,
    *,
    req: ExternalRequest,
    name: str = "stage_manifest.json",
) -> Path:
    req_local = tmp_path / "staged_oof_request.json"
    req_bytes = json.dumps(req.payload, sort_keys=True).encode("utf-8")
    req_local.write_bytes(req_bytes)
    prep_local = tmp_path / "staged_prep_batch_0.npz"
    prep_bytes = b"synthetic-staged-prep-bytes"
    prep_local.write_bytes(prep_bytes)
    manifest_path = tmp_path / name
    manifest_path.write_text(
        json.dumps(
            {
                "schema_version": STAGE_MANIFEST_SCHEMA_VERSION,
                "cohort_id": req.cohort_id,
                "run_key": req.run_key,
                "request_kind": req.request_kind,
                "request_path": req.request_path,
                "request_sha256": req.request_sha256,
                "items": [
                    {
                        "rel_path": req.request_path,
                        "local_path": str(req_local),
                        "sha256": hashlib.sha256(req_bytes).hexdigest(),
                        "category": "config",
                        "cohort_id": req.cohort_id,
                    },
                    {
                        "rel_path": f"universal/cohorts/{req.cohort_id}/prep/batch_0.npz",
                        "local_path": str(prep_local),
                        "sha256": hashlib.sha256(prep_bytes).hexdigest(),
                        "category": "prep",
                        "cohort_id": req.cohort_id,
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    return manifest_path


def _make_grant(
    action: str = "go",
    grant_id: str = "grant-abcdef123456",
    req: ExternalRequest | None = None,
) -> AuthorizationGrant:
    eff_run_key = req.run_key if req is not None else RUN_KEY
    eff_cohort = req.cohort_id if req is not None else COHORT_ID
    eff_kind = req.request_kind if req is not None else "oof"
    eff_sha = req.request_sha256 if req is not None else REQ_SHA
    return AuthorizationGrant(
        grant_id=grant_id,
        action=action,  # type: ignore[arg-type]
        run_key=eff_run_key,
        cohort_id=eff_cohort,
        request_kind=eff_kind,  # type: ignore[arg-type]
        request_sha256=eff_sha,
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
    req = _make_request()
    gcs_store = _seed_valid_stage_store(req)
    adapter = DetachedC3RunnerAdapter(
        cfg,
        gcs_store=gcs_store,
        bucket_names=(FAKE_BUCKET,),
        popen_fn=fake_popen,
        pid_alive_fn=lambda pid: pid in alive_pids,
        now_fn=lambda: datetime(2026, 12, 16, 11, 5, 0, tzinfo=timezone.utc),
    )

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
    req = _make_request()
    gcs_store = _seed_valid_stage_store(req)
    adapter = DetachedC3RunnerAdapter(
        cfg,
        gcs_store=gcs_store,
        bucket_names=(FAKE_BUCKET,),
        popen_fn=fake_popen,
        pid_alive_fn=lambda pid: pid in alive_pids,
        now_fn=lambda: now["dt"],
    )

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
    """F2 + r4 F1: Reused PID is never killed; stale-heartbeat worker is terminated before interrupted."""
    now = {"dt": datetime(2026, 12, 16, 11, 0, 0, tzinfo=timezone.utc)}
    pid_starts = {60001: "Wed Dec 16 11:00:00 2026", 60002: "Wed Dec 16 11:05:00 2026"}
    alive_pids = {60001, 60002}
    killed: list[tuple[int, int]] = []
    next_pid = {"val": 60001}

    class _FakeProc:
        def __init__(self, pid: int) -> None:
            self.pid = pid

    def fake_popen(cmd, **kwargs):
        pid = next_pid["val"]
        next_pid["val"] += 1
        return _FakeProc(pid)

    def fake_kill(pid: int, sig: int) -> None:
        killed.append((pid, sig))
        if sig == signal.SIGTERM:
            alive_pids.discard(pid)

    req = _make_request()
    gcs_store = _seed_valid_stage_store(req)
    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        worker_stale_timeout_seconds=900.0,
    )
    adapter = DetachedC3RunnerAdapter(
        cfg,
        gcs_store=gcs_store,
        popen_fn=fake_popen,
        pid_alive_fn=lambda pid: pid in alive_pids,
        pid_start_time_fn=lambda pid: pid_starts.get(pid),
        kill_pid_fn=fake_kill,
        sleep_fn=lambda _s: None,
        now_fn=lambda: now["dt"],
    )

    res1 = adapter.start_session(req, _make_grant(action="go", grant_id="grant-pid-reuse"))
    assert adapter.poll_session(res1.session_id, req).status == "running"

    # Simulate Mac reboot reusing PID 60001 for an unrelated process with a new start timestamp.
    pid_starts[60001] = "Wed Dec 16 11:03:21 2026"
    st_reused = adapter.poll_session(res1.session_id, req)
    assert st_reused.status == "interrupted"
    assert "pid_reused_or_start_time_mismatch" in st_reused.detail
    assert killed == []  # MUST NOT kill unrelated reused PID!

    # Case B: PID alive + same start time, heartbeat stale > 15m -> SIGTERM old worker first, then interrupted.
    res2 = adapter.start_session(req, _make_grant(action="resume", grant_id="grant-stale-hb"))
    now["dt"] = now["dt"] + timedelta(minutes=16)
    st_stale = adapter.poll_session(res2.session_id, req)
    assert killed == [(60002, signal.SIGTERM)]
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

    req = _make_request()
    manifest_path = _write_valid_local_stage_manifest(tmp_path, req=req)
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
    assert len(captured_calls[0]["stage_items"]) == 2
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
            # Verify C7 stage items pass real C3 ab8c0c6f4 _validate_stage_binding (F2 cross-contract).
            if hasattr(self, "_validate_stage_binding"):
                bound_rel, bound_payload = self._validate_stage_binding(stage_items)
                assert bound_rel.endswith("oof_request.json")
                assert bound_payload["cohort_id"] == self.config.cohort_id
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
        contract_req = _make_request()
        contract_manifest = _write_valid_local_stage_manifest(
            tmp_path, req=contract_req, name="real_contract_stage_manifest.json"
        )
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
                "stage_items_manifest": str(contract_manifest),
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

        fallback_req = _make_request()
        fallback_manifest = _write_valid_local_stage_manifest(
            tmp_path, req=fallback_req, name="strict_stage_manifest.json"
        )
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
                "stage_items_manifest": str(fallback_manifest),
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

    def _kill(pid: int, sig: int) -> None:
        killed.append((pid, sig))
        if sig == signal.SIGTERM:
            alive_pids.discard(pid)

    req = _make_request()
    gcs_store = _seed_valid_stage_store(req)
    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        colab_bin="/opt/fake/bin/colab",
    )
    adapter = DetachedC3RunnerAdapter(
        cfg,
        gcs_store=gcs_store,
        popen_fn=lambda *a, **kw: _FakeProc(),
        pid_alive_fn=lambda pid: pid in alive_pids,
        command_runner=lambda cmd, timeout_s: (
            stop_cmds.append(list(cmd))
            or subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")
        ),
        kill_pid_fn=_kill,
        sleep_fn=lambda _s: None,
        now_fn=lambda: datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc),
    )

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


# ---------------------------------------------------------------------------
# CR r4 Tests: F1 (stale worker termination before reconnect), F2 (stage plan
# preflight & materialization), and S4 (reconnect_attempts race protection)
# ---------------------------------------------------------------------------


def _seed_c3_active_session(runs_root: Path, req: ExternalRequest, session_id: str) -> None:
    run_dir = runs_root / req.run_key
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "run.json").write_text(
        json.dumps(
            {
                "run_key": req.run_key,
                "cohort_id": req.cohort_id,
                "run_mode": req.request_kind,
                "stage": "monthly_oof",
                "producer_source_sha": "abcdef1234567890abcdef1234567890abcdef12",
                "request_sha256": req.request_sha256,
                "lock_sha256": "a" * 64,
                "code_tar_sha256": CODE_TAR_SHA,
                "shim_sha256": "b" * 64,
                "image_id": "im-r4-test",
                "stage_cu_cap": 150.0,
            }
        ),
        encoding="utf-8",
    )
    (run_dir / "session_state.json").write_text(
        json.dumps(
            {
                "cumulative_cu": 5.5,
                "active_session": {
                    "session_name": session_id,
                    "remote_status_path": "/content/r33_colab/work/status.json",
                    "remote_outbox_dir": "/content/r33_colab/outbox",
                },
            }
        ),
        encoding="utf-8",
    )


def test_r4_f1_stale_worker_terminated_sigterm_then_sigkill_and_never_parallel_if_unkillable(
    tmp_path: Path,
) -> None:
    """F1: Stale heartbeat (>15m) MUST terminate old worker BEFORE reconnect; if unkillable, NEVER spawn 2nd C3."""
    req = _make_request()
    gcs_store = _seed_valid_stage_store(req)
    receipt = tmp_path / "lock_receipt.json"
    receipt.write_text(json.dumps({"modal_image_id": "im-r4-test"}), encoding="utf-8")

    # Case 1: Old worker refuses to exit even after SIGTERM + SIGKILL (exact repro of CR r3 F1).
    now_1 = {"dt": datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)}
    spawned_1: list[int] = []
    killed_1: list[tuple[int, int]] = []
    pid_starts_1 = {70001: "Wed Dec 16 12:00:00 2026", 70002: "Wed Dec 16 12:16:00 2026"}
    next_pid_1 = {"val": 70001}

    class _FakeProc:
        def __init__(self, pid: int) -> None:
            self.pid = pid

    def popen_1(cmd, **kwargs):
        pid = next_pid_1["val"]
        next_pid_1["val"] += 1
        spawned_1.append(pid)
        return _FakeProc(pid)

    cfg_1 = C3AdapterConfig(
        runs_root=tmp_path / "runs_unkillable",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        colab_bin="/opt/fake/bin/colab",
        worker_stale_timeout_seconds=900.0,
    )
    adapter_1 = DetachedC3RunnerAdapter(
        cfg_1,
        gcs_store=gcs_store,
        popen_fn=popen_1,
        pid_alive_fn=lambda pid: pid in spawned_1,  # Stays alive despite signals!
        pid_start_time_fn=lambda pid: pid_starts_1.get(pid),
        kill_pid_fn=lambda pid, sig: killed_1.append((pid, sig)),
        sleep_fn=lambda _s: None,
        now_fn=lambda: now_1["dt"],
    )
    res_1 = adapter_1.start_session(req, _make_grant(action="go", grant_id="grant-r4-f1-unkill"))
    _seed_c3_active_session(cfg_1.runs_root, req, res_1.session_id)
    now_1["dt"] += timedelta(minutes=16)

    st_1 = adapter_1.poll_session(res_1.session_id, req)
    assert st_1.status == "running"
    assert "stale_worker_terminating" in st_1.detail
    assert killed_1 == [(70001, signal.SIGTERM), (70001, signal.SIGKILL)]
    assert spawned_1 == [70001]  # ZERO second worker spawned while old PID is still alive!

    # Case 2: Old worker ignores SIGTERM, exits on SIGKILL -> THEN reconnect spawns cleanly.
    now_2 = {"dt": datetime(2026, 12, 16, 13, 0, 0, tzinfo=timezone.utc)}
    spawned_2: list[int] = []
    alive_2: set[int] = set()
    killed_2: list[tuple[int, int]] = []
    pid_starts_2 = {71001: "Wed Dec 16 13:00:00 2026", 71002: "Wed Dec 16 13:16:00 2026"}
    next_pid_2 = {"val": 71001}

    def popen_2(cmd, **kwargs):
        pid = next_pid_2["val"]
        next_pid_2["val"] += 1
        spawned_2.append(pid)
        alive_2.add(pid)
        return _FakeProc(pid)

    def kill_on_sigkill(pid: int, sig: int) -> None:
        killed_2.append((pid, sig))
        if sig == signal.SIGKILL:
            alive_2.discard(pid)

    cfg_2 = C3AdapterConfig(
        runs_root=tmp_path / "runs_sigkill",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        colab_bin="/opt/fake/bin/colab",
        worker_stale_timeout_seconds=900.0,
    )
    adapter_2 = DetachedC3RunnerAdapter(
        cfg_2,
        gcs_store=gcs_store,
        popen_fn=popen_2,
        pid_alive_fn=lambda pid: pid in alive_2,
        pid_start_time_fn=lambda pid: pid_starts_2.get(pid),
        kill_pid_fn=kill_on_sigkill,
        sleep_fn=lambda _s: None,
        now_fn=lambda: now_2["dt"],
    )
    res_2 = adapter_2.start_session(req, _make_grant(action="go", grant_id="grant-r4-f1-sigkill"))
    _seed_c3_active_session(cfg_2.runs_root, req, res_2.session_id)
    now_2["dt"] += timedelta(minutes=16)

    st_2 = adapter_2.poll_session(res_2.session_id, req)
    assert killed_2 == [(71001, signal.SIGTERM), (71001, signal.SIGKILL)]
    assert spawned_2 == [71001, 71002]
    assert alive_2 == {71002}  # Only ONE C3 monitor alive!
    assert st_2.status == "running"
    assert "reconnecting_detached_c3_worker:worker_heartbeat_stale" in st_2.detail

    # S4: reconnect_job_spec.json carries reconnect_attempts=1 so worker cannot reset it on race.
    rec_spec = json.loads(
        (cfg_2.runs_root / req.run_key / "poller_sessions" / res_2.session_id / "reconnect_job_spec.json")
        .read_text(encoding="utf-8")
    )
    assert rec_spec["reconnect_attempts"] == 1

    # Case 3: PID start time mismatches (PID reused) when heartbeat stale -> NEVER kill unrelated PID!
    now_3 = {"dt": datetime(2026, 12, 16, 14, 0, 0, tzinfo=timezone.utc)}
    spawned_3: list[int] = []
    killed_3: list[tuple[int, int]] = []
    pid_starts_3 = {72001: "Wed Dec 16 14:00:00 2026", 72002: "Wed Dec 16 14:16:00 2026"}
    next_pid_3 = {"val": 72001}

    def popen_3(cmd, **kwargs):
        pid = next_pid_3["val"]
        next_pid_3["val"] += 1
        spawned_3.append(pid)
        return _FakeProc(pid)

    cfg_3 = C3AdapterConfig(
        runs_root=tmp_path / "runs_reused",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        colab_bin="/opt/fake/bin/colab",
        worker_stale_timeout_seconds=900.0,
    )
    adapter_3 = DetachedC3RunnerAdapter(
        cfg_3,
        gcs_store=gcs_store,
        popen_fn=popen_3,
        pid_alive_fn=lambda _pid: True,
        pid_start_time_fn=lambda pid: pid_starts_3.get(pid),
        kill_pid_fn=lambda pid, sig: killed_3.append((pid, sig)),
        sleep_fn=lambda _s: None,
        now_fn=lambda: now_3["dt"],
    )
    res_3 = adapter_3.start_session(req, _make_grant(action="go", grant_id="grant-r4-f1-reused"))
    _seed_c3_active_session(cfg_3.runs_root, req, res_3.session_id)
    pid_starts_3[72001] = "Wed Dec 16 14:10:00 2026"  # Different OS process now holds PID 72001.
    now_3["dt"] += timedelta(minutes=16)

    st_3 = adapter_3.poll_session(res_3.session_id, req)
    assert killed_3 == []  # Unrelated process was NOT signaled!
    assert spawned_3 == [72001, 72002]
    assert st_3.status == "running"

    # Case 4 (TOCTOU): PID reused right between _is_worker_alive and _terminate_stale_worker -> NEVER kill!
    killed_4: list[tuple[int, int]] = []
    adapter_4 = DetachedC3RunnerAdapter(
        cfg_3,
        gcs_store=gcs_store,
        pid_alive_fn=lambda _pid: True,
        pid_start_time_fn=lambda _pid: "Wed Dec 16 14:99:99 2026",
        kill_pid_fn=lambda pid, sig: killed_4.append((pid, sig)),
        sleep_fn=lambda _s: None,
    )
    exited_4, reason_4 = adapter_4._terminate_stale_worker(
        {"pid": 73001, "pid_started_at": "Wed Dec 16 14:00:00 2026"}
    )
    assert exited_4 is True
    assert reason_4 == "pid_reused_do_not_kill"
    assert killed_4 == []


def test_r4_f2_stage_preflight_blocks_empty_missing_and_cross_cohort_and_materializes_valid(
    tmp_path: Path,
) -> None:
    """F2 (SA ruling): C7 adapter builds per-request stage manifest; preflight fails closed on empty/missing/cross-cohort."""
    receipt = tmp_path / "lock_receipt.json"
    receipt.write_text(json.dumps({"modal_image_id": "im-f2"}), encoding="utf-8")
    fake_colab = tmp_path / "colab"
    fake_colab.write_text("#!/bin/sh\n", encoding="utf-8")
    os.chmod(fake_colab, 0o755)

    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        producer_source_sha="1" * 40,
        colab_bin=str(fake_colab),
    )

    valid_req = _make_request()

    # 1. No GCS store attached -> preflight fails (exact CR r3 repro scenario).
    adapter_no_gcs = DetachedC3RunnerAdapter(cfg, gcs_store=None)
    errs_no_gcs = adapter_no_gcs.preflight_errors(valid_req)
    assert "stage_items_manifest_missing" in errs_no_gcs

    # 2. Request with no prep/sequence/stage inputs (empty stage list) -> blocked.
    empty_req = _make_request(payload={"prep_gcs_prefix": "", "sequence_gcs_prefix": ""})
    empty_gcs = _InMemoryGcsStore()
    empty_gcs.put_json(empty_req.request_path, empty_req.payload)
    adapter_empty = DetachedC3RunnerAdapter(cfg, gcs_store=empty_gcs)
    assert "stage_items_empty" in adapter_empty.preflight_errors(empty_req)

    # 3. Prep manifest or batch file missing in GCS -> blocked.
    missing_gcs = _seed_valid_stage_store(valid_req)
    missing_gcs.objects.pop(f"{PREP_PREFIX}/prep/batch_0.npz")
    adapter_missing = DetachedC3RunnerAdapter(cfg, gcs_store=missing_gcs)
    assert "stage_items_gcs_missing" in adapter_missing.preflight_errors(valid_req)

    # 4. Cross-cohort prep prefix -> blocked.
    other_cohort = "active8-2025-12-01-2025-12-31-tr60-te21"
    cross_req = _make_request(payload={"prep_gcs_prefix": f"universal/cohorts/{other_cohort}"})
    cross_gcs = _seed_valid_stage_store(cross_req)
    adapter_cross = DetachedC3RunnerAdapter(cfg, gcs_store=cross_gcs)
    assert "stage_items_cohort_mismatch" in adapter_cross.preflight_errors(cross_req)

    # 5. Cross-cohort cohort_id inside prep/manifest.json -> blocked.
    bad_manifest_gcs = _seed_valid_stage_store(valid_req)
    bad_manifest = bad_manifest_gcs.read_json(f"{PREP_PREFIX}/prep/manifest.json")
    assert bad_manifest is not None
    bad_manifest["cohort_id"] = other_cohort
    bad_manifest_gcs.put_json(f"{PREP_PREFIX}/prep/manifest.json", bad_manifest)
    adapter_bad_man = DetachedC3RunnerAdapter(cfg, gcs_store=bad_manifest_gcs)
    assert "stage_items_cohort_mismatch" in adapter_bad_man.preflight_errors(valid_req)

    # 5b. Cross-cohort item inside stage_paths even when prep_gcs_prefix is shared -> blocked by _add_obj!
    cross_item_path = f"walk_forward/oof_cohorts/{other_cohort}/leak.json"
    cross_item_req = _make_request(payload={"stage_paths": [cross_item_path]})
    cross_item_gcs = _seed_valid_stage_store(cross_item_req)
    cross_item_gcs.put_json(cross_item_path, {"ok": True})
    adapter_cross_item = DetachedC3RunnerAdapter(cfg, gcs_store=cross_item_gcs)
    assert "stage_items_cohort_mismatch" in adapter_cross_item.preflight_errors(cross_item_req)

    # 6. Valid full-fit request -> preflight passes AND materializes request + C2 canonical full_fit_request.json alias!
    ff_req = _make_request(request_kind="full_fit")
    ff_gcs = _seed_valid_stage_store(ff_req)
    planned, errs_ff = plan_stage_objects_for_request(ff_req, ff_gcs)
    assert errs_ff == []
    rel_paths = {p.rel_path for p in planned}
    assert ff_req.request_path in rel_paths
    assert f"walk_forward/oof_cohorts/{COHORT_ID}/full_fit_request.json" in rel_paths

    class _FakeProc:
        pid = 88001

    adapter_ok = DetachedC3RunnerAdapter(
        cfg,
        gcs_store=ff_gcs,
        popen_fn=lambda *a, **kw: _FakeProc(),
        pid_alive_fn=lambda _p: True,
    )
    assert adapter_ok.preflight_errors(ff_req) == []
    res_ff = adapter_ok.start_session(ff_req, _make_grant(action="go", grant_id="grant-ff-ok", req=ff_req))
    man_path = cfg.runs_root / ff_req.run_key / "poller_sessions" / res_ff.session_id / "stage_items_manifest.json"
    assert man_path.is_file()
    assert stat.S_IMODE(man_path.stat().st_mode) == 0o600
    man_data = json.loads(man_path.read_text(encoding="utf-8"))
    assert man_data["cohort_id"] == COHORT_ID
    assert man_data["request_sha256"] == ff_req.request_sha256
    assert len(man_data["items"]) >= 4
    for row in man_data["items"]:
        lp = Path(row["local_path"])
        assert lp.is_file()
        assert hashlib.sha256(lp.read_bytes()).hexdigest() == row["sha256"]


def test_r4_f2_worker_refuses_missing_empty_cross_cohort_or_tampered_stage_manifest(
    tmp_path: Path,
) -> None:
    """F2 defense-in-depth: c3_worker MUST fail BEFORE runner.run() on bad stage manifest."""
    req = _make_request()
    captured: list[dict[str, Any]] = []
    strict_mod = _make_strict_c3_contract_module(captured_calls=captured)

    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return FAKE_BUCKET

    def _run_spec(manifest_path: str | None, tag: str) -> dict[str, Any]:
        st_path = tmp_path / f"status_{tag}.json"
        spec_path = tmp_path / f"spec_{tag}.json"
        atomic_write_json_0600(
            spec_path,
            {
                "mode": "run",
                "session_id": f"r33-oof-{tag}",
                "run_key": req.run_key,
                "cohort_id": req.cohort_id,
                "request_kind": "oof",
                "request_path": req.request_path,
                "request_sha256": req.request_sha256,
                "stage": "monthly_oof",
                "producer_source_sha": "1" * 40,
                "lock_sha256": "2" * 64,
                "shim_sha256": "3" * 64,
                "lock_receipt_path": str(tmp_path / "lock_receipt.json"),
                "stage_items_manifest": manifest_path,
                "repo_root": str(tmp_path),
                "runs_root": str(tmp_path / "runs"),
                "keychain_service": "com.stockvision.r33-colab-poller",
                "bucket_keychain_account": "gcs-models-bucket",
                "colab_bin": "/opt/fake/bin/colab",
                "worker_heartbeat_interval_seconds": 0,
                "c3_grant": map_poller_grant_to_c3_grant_dict(_make_grant(action="go", req=req)),
                "status_path": str(st_path),
            },
        )
        rc = execute_job_spec(
            spec_path,
            runner_module_loader=lambda: strict_mod,
            keychain=_FakeKeychain(),
            gcs_bucket_loader=lambda name: {"bucket": name},
        )
        assert rc == 1
        return json.loads(st_path.read_text(encoding="utf-8"))

    # 1. None manifest
    st_none = _run_spec(None, "none")
    assert "stage_items_manifest_missing" in st_none["detail"]

    # 2. Empty items list
    empty_man = tmp_path / "empty_man.json"
    empty_man.write_text(json.dumps({"cohort_id": COHORT_ID, "items": []}), encoding="utf-8")
    st_empty = _run_spec(str(empty_man), "empty")
    assert "stage_items_manifest_empty" in st_empty["detail"]

    # 3. Cross-cohort manifest
    other_man = _write_valid_local_stage_manifest(tmp_path, req=req, name="cross_man.json")
    cross_data = json.loads(other_man.read_text(encoding="utf-8"))
    cross_data["cohort_id"] = "other-cohort-2025-11"
    other_man.write_text(json.dumps(cross_data), encoding="utf-8")
    st_cross = _run_spec(str(other_man), "cross")
    assert "stage_items_cohort_mismatch" in st_cross["detail"]

    # 4. Tampered request JSON file inside manifest
    tampered_man = _write_valid_local_stage_manifest(tmp_path, req=req, name="tampered_man.json")
    t_data = json.loads(tampered_man.read_text(encoding="utf-8"))
    req_file = Path(t_data["items"][0]["local_path"])
    req_file.write_text(json.dumps({"cohort_id": COHORT_ID, "tampered": True}), encoding="utf-8")
    st_tampered = _run_spec(str(tampered_man), "tampered")
    assert "stage_items_request_digest_mismatch" in st_tampered["detail"]

    # runner.run() was NEVER invoked in any of the 4 cases!
    assert captured == []
