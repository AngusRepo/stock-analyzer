"""Comprehensive unit & simulation tests for `R33ColabRunner` (`#663-C3`, Card `#697`).

Covers all SPEC & C3 acceptance criteria at 0 CU:
- Code tar built from `git archive <producer_sha>` + Mac-side sha256 + `Image.from_id` vs lock receipt check.
- Outbox exclusion of per-window `feature_pool.json` and global `walk_forward/w<id>/` HMM files.
- Interrupted OOF resume (complete 7/8-family windows staged, partial windows skipped) & full-fit full rerun.
- D5 single-session AuthGrant (at most 1 `colab new`, zero auto-retry, fresh grant required for resume).
- D9 L4 wait (30m poll up to 6h -> `l4_unavailable_6h`, zero A100 fallback).
- Dual CU cap (both `wall*2.73` and `colab usage` delta paths) -> `colab stop` + `colab sessions` empty.
- 45-min idle alert + C4 GCS heartbeat contract.
- 30-min Mac offline & reconnect (both in-process outage recovery and process-restart `reconnect()`).
- Version freeze drift rejection on resume (`lock_sha256`, `code_tar_sha256`, `shim_sha256`).
- Real local execution of `_render_detached_launcher_script` proving D3 env scrubbing & 30h hard self-kill.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import time
from typing import Any

import pytest

from scripts.r33_colab.runner.ledger import (
    FrozenVersionDriftError,
    MAX_VM_WALL_S,
)
from scripts.r33_colab.runner.runner import (
    AuthGrant,
    AuthGrantExhaustedError,
    AuthGrantMismatchError,
    DownloadIntegrityError,
    EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
    ImageIdMismatchError,
    R33ColabRunner,
    RunnerConfig,
    StageItem,
    StagingVerificationError,
    _render_detached_launcher_script,
    build_producer_code_tar,
    external_heartbeat_gcs_path,
    extract_modal_image_id,
    select_full_fit_resume_artifacts,
    select_oof_resume_artifacts,
    verify_image_id_matches_lock,
)
from scripts.r33_colab.runner.transport import (
    ColabTransport,
    ColabUsageSnapshot,
    SessionCleanupError,
    TransportError,
    ZeroCredentialViolationError,
    sha256_bytes,
    sha256_file,
)


class FakeClock:
    def __init__(self, start_epoch: float = 1_800_000_000.0) -> None:
        self.mono = 1000.0
        self.epoch = start_epoch
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def now_utc(self) -> datetime:
        return datetime.fromtimestamp(self.epoch, tz=timezone.utc)

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.epoch += seconds

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.advance(seconds)


class FakeBlob:
    def __init__(self, store: dict[str, bytes], name: str) -> None:
        self._store = store
        self.name = name

    def upload_from_string(self, data: str | bytes, content_type: str | None = None, **kwargs: Any) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        self._store[self.name] = raw

    def download_as_text(self) -> str:
        return self._store[self.name].decode("utf-8")

    def exists(self) -> bool:
        return self.name in self._store


class FakeBucket:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self.objects, name)


class FakeColabTransport(ColabTransport):
    """Deterministic in-memory Colab CLI simulator (0 CU, 0 external calls)."""

    def __init__(
        self,
        *,
        l4_availability_seq: list[bool] | None = None,
        usage_seq: list[ColabUsageSnapshot] | None = None,
        status_seq: list[dict[str, Any] | Exception] | None = None,
        remote_files: dict[str, bytes] | None = None,
        fail_create_session: Exception | None = None,
        fail_probe: bool = False,
        leave_session_alive_after_stop: bool = False,
        clock: FakeClock | None = None,
    ) -> None:
        super().__init__(colab_bin="fake-colab")
        self.l4_availability_seq = list(l4_availability_seq if l4_availability_seq is not None else [True])
        self.usage_seq = list(usage_seq or [ColabUsageSnapshot(remaining_cu=2500.0)])
        self.status_seq = list(status_seq or [])
        self.remote_files: dict[str, bytes] = dict(remote_files or {})
        self.fail_create_session = fail_create_session
        self.fail_probe = fail_probe
        self.leave_session_alive_after_stop = leave_session_alive_after_stop
        self.clock = clock

        self.active_sessions: list[str] = []
        self.new_calls: list[dict[str, str]] = []
        self.stop_calls: list[str] = []
        self.sessions_checks: int = 0
        self.uploaded_files: dict[str, bytes] = {}
        self.downloaded_remote_paths: list[str] = []
        self.exec_scripts: list[str] = []
        self._l4_idx = 0
        self._usage_idx = 0
        self._status_idx = 0

    def check_l4_availability(self) -> bool:
        idx = min(self._l4_idx, len(self.l4_availability_seq) - 1)
        self._l4_idx += 1
        return self.l4_availability_seq[idx]

    def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
        if gpu_type.upper() != "L4":
            raise ValueError(f"disallowed_gpu_type:{gpu_type}")
        self.new_calls.append({"session_name": session_name, "gpu_type": gpu_type})
        if self.fail_create_session is not None:
            raise self.fail_create_session
        self.active_sessions.append(session_name)
        return {"session_name": session_name, "gpu_type": gpu_type}

    def stop_session(self, session_name: str) -> None:
        self.stop_calls.append(session_name)
        if not self.leave_session_alive_after_stop and session_name in self.active_sessions:
            self.active_sessions.remove(session_name)

    def list_sessions(self) -> list[str]:
        self.sessions_checks += 1
        return list(self.active_sessions)

    def query_usage(self) -> ColabUsageSnapshot:
        idx = min(self._usage_idx, len(self.usage_seq) - 1)
        self._usage_idx += 1
        return self.usage_seq[idx]

    def upload_file(self, session_name: str, local_path: Path, remote_path: str) -> None:
        self.uploaded_files[remote_path] = Path(local_path).read_bytes()

    def exec_script(self, session_name: str, script_path: Path, *, timeout: float) -> tuple[int | None, bool, str, str]:
        name = Path(script_path).name
        self.exec_scripts.append(name)
        if name == "run_probe.py" and self.fail_probe:
            return 1, False, "", "probe_mismatch:torch==2.14.1!=2.14.0"
        return 0, False, json.dumps({"ok": True, "supervisor_pid": 4242}), ""

    def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
        self.downloaded_remote_paths.append(remote_path)
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        if remote_path.endswith("/work/status.json"):
            idx = min(self._status_idx, len(self.status_seq) - 1)
            self._status_idx += 1
            item = self.status_seq[idx]
            if isinstance(item, Exception):
                raise item
            local_path.write_text(json.dumps(item), encoding="utf-8")
            return local_path
        if remote_path not in self.remote_files:
            raise TransportError(f"remote_file_missing:{remote_path}")
        local_path.write_bytes(self.remote_files[remote_path])
        return local_path


def _make_mini_git_repo(tmp_path: Path, *, image_id: str = "im-TzzLE4tqxokGP5VGtiiDC8") -> tuple[Path, str]:
    repo = tmp_path / "mini_repo"
    (repo / "ml-service").mkdir(parents=True)
    (repo / "ml-service" / "modal_app.py").write_text(
        "import modal\n"
        f'dependency_image = modal.Image.from_id("{image_id}").env({{"PYTHONHASHSEED": "42"}})\n',
        encoding="utf-8",
    )
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@stockvision.local"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, check=True)
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
    return repo, sha


def _make_config_and_inputs(
    tmp_path: Path,
    *,
    repo: Path,
    producer_sha: str,
    lock_image_id: str = "im-TzzLE4tqxokGP5VGtiiDC8",
    run_mode: str = "oof",
    stage: str = "shadow_b",
    stage_cu_cap_override: float | None = None,
    required_families: tuple[str, ...] = ("LightGBM", "ExtraTrees", "TabM"),
    window_ids: tuple[int, ...] = (0, 1, 2),
) -> tuple[RunnerConfig, list[StageItem]]:
    lock_receipt = tmp_path / "modal_lock.receipt.json"
    lock_receipt.write_text(json.dumps({"image_id": lock_image_id}), encoding="utf-8")

    prep_file = tmp_path / "inputs" / "batch_0.npz"
    prep_file.parent.mkdir(parents=True, exist_ok=True)
    prep_file.write_bytes(b"fake-prep-npz-bytes")

    stage_items = [
        StageItem(
            rel_path="universal/prep/batch_0.npz",
            local_path=prep_file,
            sha256=sha256_file(prep_file),
            category="prep",
        )
    ]
    cfg = RunnerConfig(
        run_key="r33-202612-test-1",
        cohort_id="r33-2026-12",
        run_mode=run_mode,  # type: ignore[arg-type]
        stage=stage,
        producer_source_sha=producer_sha,
        request_sha256="f" * 64,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        lock_receipt_path=lock_receipt,
        repo_root=repo,
        runs_root=tmp_path / "runs",
        required_families=required_families,
        window_ids=window_ids,
        stage_cu_cap_override=stage_cu_cap_override,
    )
    return cfg, stage_items


def _make_grant(cfg: RunnerConfig, grant_id: str = "grant-1") -> AuthGrant:
    return AuthGrant(
        grant_id=grant_id,
        run_key=cfg.run_key,
        request_sha256=cfg.request_sha256,
        authorized_by="AngusRepo",
        authorized_at="2026-12-16T00:00:00+00:00",
    )


class TestCodeTarAndImageIdCheck:
    def test_extract_image_id_from_real_repo_modal_app(self) -> None:
        real_modal_app = Path(__file__).resolve().parents[4] / "ml-service" / "modal_app.py"
        if real_modal_app.is_file():
            img_id = extract_modal_image_id(real_modal_app.read_text(encoding="utf-8"))
            assert img_id.startswith("im-")

    def test_image_id_mismatch_refuses_to_start_without_creating_vm(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path, image_id="im-NEW-DEPENDENCY-999")
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, lock_image_id="im-OLD-LOCK-111"
        )
        transport = FakeColabTransport()
        runner = R33ColabRunner(cfg, transport)
        with pytest.raises(ImageIdMismatchError, match="modal_image_id_mismatch"):
            runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-1")
        assert transport.new_calls == []

    def test_verify_image_id_matches_lock_and_git_archive_sha(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path, image_id="im-MATCH-123")
        tar_res = build_producer_code_tar(repo, sha, tmp_path / "code.tar")
        assert tar_res.producer_source_sha == sha
        assert tar_res.modal_app_image_id == "im-MATCH-123"
        assert tar_res.tar_sha256 == sha256_file(tar_res.tar_path)
        assert verify_image_id_matches_lock(
            (repo / "ml-service" / "modal_app.py").read_text(encoding="utf-8"),
            {"image_id": "im-MATCH-123"},
        ) == "im-MATCH-123"


class TestEndToEndSyncOutboxFilterAndHeartbeat:
    def test_complete_oof_run_excludes_feature_pool_and_hmm_and_writes_c4_heartbeat(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        bucket = FakeBucket()

        lgbm_bytes = b"lgbm-oof-w0"
        manifest_bytes = b'{"status":"ready"}'
        fp_bytes = b'{"active":["f1"]}'
        hmm_bytes = b"fake-joblib-binary"
        hmm_meta_bytes = b'{"n_components":3}'

        remote_outbox = "/content/r33_colab/outbox"
        remote_files = {
            f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz": lgbm_bytes,
            f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/manifest.json": manifest_bytes,
            f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/w0/feature_pool.json": fp_bytes,
            f"{remote_outbox}/walk_forward/w0/hmm_detector.joblib": hmm_bytes,
            f"{remote_outbox}/walk_forward/w0/metadata.json": hmm_meta_bytes,
        }
        status_seq = [
            {
                "state": "running",
                "completed_tasks": ["w0:lightgbm"],
                "outbox_files": [
                    {"path": "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz", "sha256": sha256_bytes(lgbm_bytes)},
                    {"path": "walk_forward/oof_cohorts/r33-2026-12/w0/feature_pool.json", "sha256": sha256_bytes(fp_bytes)},
                    {"path": "walk_forward/w0/hmm_detector.joblib", "sha256": sha256_bytes(hmm_bytes)},
                    {"path": "walk_forward/w0/metadata.json", "sha256": sha256_bytes(hmm_meta_bytes)},
                ],
            },
            {
                "state": "completed",
                "completed_tasks": ["w0:lightgbm", "manifest"],
                "outbox_files": [
                    {"path": "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz", "sha256": sha256_bytes(lgbm_bytes)},
                    {"path": "walk_forward/oof_cohorts/r33-2026-12/manifest.json", "sha256": sha256_bytes(manifest_bytes)},
                    {"path": "walk_forward/oof_cohorts/r33-2026-12/w0/feature_pool.json", "sha256": sha256_bytes(fp_bytes)},
                    {"path": "walk_forward/w0/hmm_detector.joblib", "sha256": sha256_bytes(hmm_bytes)},
                    {"path": "walk_forward/w0/metadata.json", "sha256": sha256_bytes(hmm_meta_bytes)},
                ],
            },
        ]
        transport = FakeColabTransport(
            status_seq=status_seq,
            remote_files=remote_files,
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0),
                ColabUsageSnapshot(remaining_cu=2499.5),
                ColabUsageSnapshot(remaining_cu=2499.0),
                ColabUsageSnapshot(remaining_cu=2499.0),
            ],
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            gcs_bucket=bucket,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-1")

        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        assert transport.stop_calls == ["sv-r33-1"]
        assert transport.sessions_checks >= 1

        # Excluded files MUST NOT exist in local outbox/ nor in vm_sha256_manifest.json.
        assert not (cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/w0/feature_pool.json").exists()
        assert not (cfg.outbox_dir / "walk_forward/w0/hmm_detector.joblib").exists()
        assert not (cfg.outbox_dir / "walk_forward/w0/metadata.json").exists()
        assert res.excluded_outbox_paths == {
            "walk_forward/oof_cohorts/r33-2026-12/w0/feature_pool.json": "excluded_window_feature_pool",
            "walk_forward/w0/hmm_detector.joblib": "excluded_global_wf_hmm",
            "walk_forward/w0/metadata.json": "excluded_global_wf_hmm",
        }
        assert set(res.downloaded_files.keys()) == {
            "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz",
            "walk_forward/oof_cohorts/r33-2026-12/manifest.json",
        }
        assert res.vm_sha256_manifest_path is not None
        vm_man = json.loads(res.vm_sha256_manifest_path.read_text(encoding="utf-8"))
        assert vm_man["producer_runtime"] == "colab-l4"
        assert set(vm_man["files"].keys()) == set(res.downloaded_files.keys())

        # Verify C4 external_heartbeat.json contract.
        hb_path = external_heartbeat_gcs_path(cfg.cohort_id)
        assert hb_path == "walk_forward/oof_cohorts/r33-2026-12/external_heartbeat.json"
        hb_doc = json.loads(bucket.blob(hb_path).download_as_text())
        assert hb_doc["schema_version"] == EXTERNAL_HEARTBEAT_SCHEMA_VERSION
        assert hb_doc["cohort_id"] == cfg.cohort_id
        assert hb_doc["producer"] == "colab"
        assert "updated_at" in hb_doc
        assert "heartbeat_at" not in hb_doc
        assert "timestamp" not in hb_doc
        assert hb_doc["authorized_at"] == "2026-12-16T00:00:00+00:00"
        assert hb_doc["stage"] == "oof_completed"


class TestResumeSelectionAndExecution:
    def test_oof_resume_stages_only_complete_windows_and_skips_partial_windows(self, tmp_path: Path) -> None:
        outbox = tmp_path / "outbox"
        families_7 = ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer")
        # w0: all 7 families complete + stray feature_pool.json + global HMM
        for slug in ("lightgbm", "extratrees", "tabm", "gnn", "timexer", "patchtst", "itransformer"):
            p = outbox / f"universal/oof/c1/w0/{slug}.npz"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(f"w0-{slug}".encode())
        fp0 = outbox / "walk_forward/oof_cohorts/c1/w0/feature_pool.json"
        fp0.parent.mkdir(parents=True, exist_ok=True)
        fp0.write_text("{}", encoding="utf-8")
        hmm0 = outbox / "walk_forward/w0/hmm_detector.joblib"
        hmm0.parent.mkdir(parents=True, exist_ok=True)
        hmm0.write_bytes(b"hmm")

        # w1: partial (only 3 of 7 families) -> MUST NOT be staged!
        for slug in ("lightgbm", "extratrees", "tabm"):
            p = outbox / f"universal/oof/c1/w1/{slug}.npz"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(f"w1-{slug}".encode())

        plan = select_oof_resume_artifacts(
            outbox,
            cohort_id="c1",
            prep_prefix="universal",
            required_families=families_7,
            window_ids=(0, 1, 2),
        )
        assert plan.complete_windows == (0,)
        assert plan.partial_windows_skipped == (1,)
        assert plan.missing_windows == (2,)
        assert len(plan.staged_rel_paths) == 7
        assert all("/w0/" in p for p in plan.staged_rel_paths)
        assert all("/w1/" not in p for p in plan.staged_rel_paths)
        assert "walk_forward/oof_cohorts/c1/w0/feature_pool.json" in plan.excluded_rel_paths
        assert "walk_forward/w0/hmm_detector.joblib" in plan.excluded_rel_paths

    def test_interrupted_oof_resume_uploads_only_complete_window_tar_with_new_grant(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            required_families=("LightGBM", "ExtraTrees", "TabM"),
            window_ids=(0, 1),
        )
        clock = FakeClock()

        # Pre-seed local outbox after an interrupted session: w0 complete (3/3), w1 partial (1/3).
        for slug in ("lightgbm", "extratrees", "tabm"):
            p = cfg.outbox_dir / f"universal/oof/r33-2026-12/w0/{slug}.npz"
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(f"w0-{slug}".encode())
        partial_p = cfg.outbox_dir / "universal/oof/r33-2026-12/w1/lightgbm.npz"
        partial_p.parent.mkdir(parents=True, exist_ok=True)
        partial_p.write_bytes(b"w1-partial-lgbm")

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1:all"], "outbox_files": []}],
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg, "grant-resume-2"), stage_items=stage_items, session_name="sv-r33-2")
        assert res.status == "completed"
        assert res.resume_plan is not None
        assert res.resume_plan.complete_windows == (0,)
        assert res.resume_plan.partial_windows_skipped == (1,)

        # Inspect uploaded resume_artifacts.tar: must contain ONLY w0 artifacts, zero w1 partial files.
        resume_tar_bytes = transport.uploaded_files["/content/resume_artifacts.tar"]
        resume_tar_path = tmp_path / "inspect_resume.tar"
        resume_tar_path.write_bytes(resume_tar_bytes)
        with tarfile.open(resume_tar_path, "r") as tf:
            names = sorted(m.name for m in tf.getmembers())
        assert names == [
            "universal/oof/r33-2026-12/w0/extratrees.npz",
            "universal/oof/r33-2026-12/w0/lightgbm.npz",
            "universal/oof/r33-2026-12/w0/tabm.npz",
        ]

    def test_full_fit_interruption_reruns_entire_full_fit_without_staging_partial_artifacts(
        self, tmp_path: Path
    ) -> None:
        plan = select_full_fit_resume_artifacts()
        assert plan.full_rerun is True
        assert plan.staged_rel_paths == ()

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_mode="full_fit")
        # Even if prior partial full-fit artifact exists in outbox, full-fit does NOT stage resume_artifacts.tar.
        stale = cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/full_fit/lightgbm/model.txt"
        stale.parent.mkdir(parents=True, exist_ok=True)
        stale.write_text("partial", encoding="utf-8")

        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}],
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg, "grant-ff-2"), stage_items=stage_items, session_name="sv-ff-2")
        assert res.status == "completed"
        assert res.resume_plan is not None and res.resume_plan.full_rerun is True
        assert "/content/resume_artifacts.tar" not in transport.uploaded_files


class TestD5SingleSessionAuthAndD9L4Wait:
    def test_same_auth_grant_cannot_create_second_session_and_never_auto_retries(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        grant = _make_grant(cfg, "grant-once")

        # 1. Even if `colab new` fails, runner MUST NOT auto-retry `colab new`.
        transport_fail = FakeColabTransport(fail_create_session=TransportError("transient_vm_err"), clock=clock)
        runner = R33ColabRunner(
            cfg, transport_fail, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(TransportError):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-1")
        assert len(transport_fail.new_calls) == 1
        assert grant.consumed is True

        # 2. Reusing the same AuthGrant object is rejected BEFORE `colab new`.
        transport_ok = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            clock=clock,
        )
        runner2 = R33ColabRunner(
            cfg, transport_ok, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(AuthGrantExhaustedError):
            runner2.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-2")
        assert transport_ok.new_calls == []

        # 3. Constructing a fresh AuthGrant with the SAME grant_id is ALSO rejected via persisted session_state.json.
        duplicate_grant = _make_grant(cfg, "grant-once")
        with pytest.raises(AuthGrantExhaustedError, match="already_used_in_run_state"):
            runner2.run(auth_grant=duplicate_grant, stage_items=stage_items, session_name="sv-r33-2")
        assert transport_ok.new_calls == []

        # 4. Mismatched run_key / request_sha256 is rejected.
        bad_grant = AuthGrant(
            grant_id="grant-mismatch",
            run_key="wrong-run-key",
            request_sha256=cfg.request_sha256,
            authorized_by="AngusRepo",
            authorized_at="2026-12-16T00:00:00+00:00",
        )
        with pytest.raises(AuthGrantMismatchError):
            runner2.run(auth_grant=bad_grant, stage_items=stage_items, session_name="sv-r33-2")

        # 5. Supplying a brand-new AuthGrant succeeds cleanly.
        res = runner2.run(auth_grant=_make_grant(cfg, "grant-fresh-2"), stage_items=stage_items, session_name="sv-r33-2")
        assert res.status == "completed"
        assert len(transport_ok.new_calls) == 1

    def test_l4_unavailable_waits_6h_at_30m_intervals_and_never_falls_back_to_a100(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        transport = FakeColabTransport(l4_availability_seq=[False], clock=clock)
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-l4")
        assert res.status == "l4_unavailable_6h"
        assert res.session_name is None
        assert transport.new_calls == []  # Never called colab new, never fell back to A100
        assert sum(clock.sleeps) == pytest.approx(6 * 3600.0, abs=1e-6)
        assert all(s == 1800.0 for s in clock.sleeps)
        assert len(clock.sleeps) == 12  # 13 checks: t=0m, 30m, ..., 360m

    def test_l4_becomes_available_after_60m_wait_and_proceeds_with_l4(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        transport = FakeColabTransport(
            l4_availability_seq=[False, False, True],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-l4-ok")
        assert res.status == "completed"
        assert clock.sleeps == [1800.0, 1800.0]
        assert transport.new_calls == [{"session_name": "sv-r33-l4-ok", "gpu_type": "L4"}]


class TestCuCapIdleAlertAndCleanup:
    def test_cu_cap_triggered_by_wall_clock_stops_vm_and_verifies_sessions_empty(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        # Cap = 1.0 CU -> ~22 min at 2.73 CU/h (5 polls of 5 min = 25 min -> 1.1375 CU > 1.0)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage_cu_cap_override=1.0
        )
        clock = FakeClock()
        # `colab usage` stays flat (lags) so ONLY wall-clock path triggers cap.
        transport = FakeColabTransport(
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0)],
            status_seq=[{"state": "running", "completed_tasks": ["t1"], "outbox_files": []}],
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-cap-wall")
        assert res.status == "stopped_cu_cap"
        assert res.cu_summary["limiting_source"] == "wall_clock"
        assert res.cu_summary["exceeded"] is True
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        assert transport.stop_calls == ["sv-r33-cap-wall"]
        assert any(a.code == "cu_cap_exceeded" for a in res.alerts)

    def test_cu_cap_triggered_by_colab_usage_delta_stops_vm_immediately(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage_cu_cap_override=10.0
        )
        clock = FakeClock()
        # Wall clock is ~0s, but `colab usage` reports 12.5 CU consumed -> triggers cap on poll 1!
        transport = FakeColabTransport(
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0),  # initial before session
                ColabUsageSnapshot(remaining_cu=2487.5),  # poll 1: delta = 12.5 >= 10.0
                ColabUsageSnapshot(remaining_cu=2487.5),  # post-stop
            ],
            status_seq=[{"state": "running", "completed_tasks": [], "outbox_files": []}],
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-cap-usage")
        assert res.status == "stopped_cu_cap"
        assert res.cu_summary["limiting_source"] == "colab_usage"
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(12.5, abs=1e-4)
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        assert transport.stop_calls == ["sv-r33-cap-usage"]

    def test_finally_cleanup_runs_on_probe_failure_and_raises_if_sessions_not_empty(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        # Case 1: probe fails -> `colab stop` + `colab sessions` verification still executes.
        t1 = FakeColabTransport(fail_probe=True, clock=clock)
        r1 = R33ColabRunner(cfg, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(RuntimeError, match="vm_env_probe_failed"):
            r1.run(auth_grant=_make_grant(cfg, "g1"), stage_items=stage_items, session_name="sv-probe-fail")
        assert t1.stop_calls == ["sv-probe-fail"]
        assert t1.sessions_checks >= 1

        # Case 2: session remains active after stop -> SessionCleanupError raised.
        t2 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            leave_session_alive_after_stop=True,
            clock=clock,
        )
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(SessionCleanupError):
            r2.run(auth_grant=_make_grant(cfg, "g2"), stage_items=stage_items, session_name="sv-stuck")
        assert t2.stop_calls == ["sv-stuck"]

    def test_idle_alert_fires_after_45_minutes_without_task_progress(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage_cu_cap_override=150.0
        )
        clock = FakeClock()
        # 10 polls of 5 min with identical completed_tasks -> 45 min reached at poll 10 -> alert fires once,
        # then poll 11 completes.
        stalled = {"state": "running", "completed_tasks": ["w0:lgbm"], "outbox_files": []}
        done = {"state": "completed", "completed_tasks": ["w0:lgbm", "w0:tabm"], "outbox_files": []}
        status_seq = [stalled] * 11 + [done]

        received_alerts = []
        transport = FakeColabTransport(status_seq=status_seq, clock=clock)
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-idle")
        assert res.status == "completed"
        idle_alerts = [a for a in received_alerts if a.code == "runner_idle_45m"]
        assert len(idle_alerts) == 1
        assert idle_alerts[0].details["idle_seconds"] >= 2700.0


class TestMacOffline30MinReconnectAndVersionFreeze:
    def test_mac_offline_30_min_transient_poll_errors_then_recovers_and_downloads(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        fold_bytes = b"fold-w0-produced-during-mac-offline"
        remote_outbox = "/content/r33_colab/outbox"
        # 6 consecutive polls (= 30 min) raise network/offline TransportError while VM keeps running,
        # then Mac comes back online and receives completed status + downloads artifact!
        status_seq: list[dict[str, Any] | Exception] = [
            TransportError("mac_network_offline_0"),
            TransportError("mac_network_offline_5m"),
            TransportError("mac_network_offline_10m"),
            TransportError("mac_network_offline_15m"),
            TransportError("mac_network_offline_20m"),
            TransportError("mac_network_offline_25m"),
            {
                "state": "completed",
                "completed_tasks": ["w0:lightgbm"],
                "outbox_files": [
                    {
                        "path": "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz",
                        "sha256": sha256_bytes(fold_bytes),
                    }
                ],
            },
        ]
        transport = FakeColabTransport(
            status_seq=status_seq,
            remote_files={f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz": fold_bytes},
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-offline-30m")
        assert res.status == "completed"
        assert sum(clock.sleeps) == pytest.approx(30 * 60.0, abs=1e-6)
        assert len(transport.new_calls) == 1  # Same VM session, never recreated
        assert (cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz").read_bytes() == fold_bytes

    def test_mac_process_restart_reconnect_after_30_min_offline(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        # Build code tar & persist run.json + active session state as if Mac launched VM then went offline for 30 min.
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        # Simulate pre-existing run.json + session_state.json written right before Mac went offline.
        from scripts.r33_colab.runner.ledger import ImmutableRunRecord, write_or_verify_run_json

        write_or_verify_run_json(
            cfg.run_dir,
            ImmutableRunRecord(
                run_key=cfg.run_key,
                cohort_id=cfg.cohort_id,
                run_mode=cfg.run_mode,
                stage=cfg.stage,
                producer_source_sha=sha,
                request_sha256=cfg.request_sha256,
                lock_sha256=cfg.lock_sha256,
                code_tar_sha256=code_tar.tar_sha256,
                shim_sha256=cfg.shim_sha256,
                image_id=code_tar.modal_app_image_id,
                stage_cu_cap=cfg.stage_cu_cap,
            ),
        )
        started_iso = clock.now_utc().isoformat()
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "used_grant_ids": ["grant-initial"],
                    "cumulative_cu": 0.0,
                    "downloaded_files": {},
                    "excluded_outbox_paths": {},
                    "active_session": {
                        "session_name": "sv-r33-live",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": started_iso,
                        "started_at_iso": started_iso,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        # Advance Mac clock by 30 minutes (1800s) while VM kept running detached!
        clock.advance(1800.0)

        artifact_bytes = b"produced-while-mac-slept"
        remote_outbox = "/content/r33_colab/outbox"
        t_reconn = FakeColabTransport(
            status_seq=[
                {
                    "state": "completed",
                    "completed_tasks": ["w0", "w1"],
                    "outbox_files": [
                        {
                            "path": "walk_forward/oof_cohorts/r33-2026-12/w1/tabm.npz",
                            "sha256": sha256_bytes(artifact_bytes),
                        }
                    ],
                }
            ],
            remote_files={f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/w1/tabm.npz": artifact_bytes},
            usage_seq=[ColabUsageSnapshot(remaining_cu=2498.5), ColabUsageSnapshot(remaining_cu=2498.5)],
            clock=clock,
        )
        t_reconn.active_sessions.append("sv-r33-live")

        runner = R33ColabRunner(
            cfg, t_reconn, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "completed"
        assert t_reconn.new_calls == []  # Reconnected to existing VM; zero colab new
        assert res.cu_summary["wall_s"] >= 1800.0
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        assert (cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/w1/tabm.npz").read_bytes() == artifact_bytes

    def test_version_freeze_drift_rejects_resume_before_vm_creation(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg1, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        t1 = FakeColabTransport(
            status_seq=[{"state": "failed", "completed_tasks": [], "outbox_files": [], "exit_code": 1}],
            clock=clock,
        )
        r1 = R33ColabRunner(cfg1, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        res1 = r1.run(auth_grant=_make_grant(cfg1, "g1"), stage_items=stage_items, session_name="sv-1")
        assert res1.status == "failed"

        # Now drift `shim_sha256` on resume -> MUST fail closed with FrozenVersionDriftError and 0 `colab new`.
        cfg_drifted = RunnerConfig(**{**cfg1.__dict__, "shim_sha256": "9" * 64})
        t2 = FakeColabTransport(clock=clock)
        r2 = R33ColabRunner(cfg_drifted, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(FrozenVersionDriftError, match="shim_sha256"):
            r2.run(auth_grant=_make_grant(cfg_drifted, "g2"), stage_items=stage_items, session_name="sv-2")
        assert t2.new_calls == []

    def test_runner_blocks_credential_env_before_vm_creation(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        transport = FakeColabTransport()
        runner = R33ColabRunner(cfg, transport)
        with pytest.raises(ZeroCredentialViolationError):
            runner.run(
                auth_grant=_make_grant(cfg),
                stage_items=stage_items,
                session_name="sv-cred",
                vm_env={"GOOGLE_APPLICATION_CREDENTIALS": "/secret/sa.json"},
            )
        assert transport.new_calls == []

    def test_tampered_stage_input_and_tampered_download_sha_fail_closed(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        bad_stage = [
            StageItem(
                rel_path=stage_items[0].rel_path,
                local_path=stage_items[0].local_path,
                sha256="0" * 64,
                category="prep",
            )
        ]
        t1 = FakeColabTransport()
        r1 = R33ColabRunner(cfg, t1)
        with pytest.raises(StagingVerificationError, match="stage_input_sha256_mismatch"):
            r1.run(auth_grant=_make_grant(cfg, "g-bad-stage"), stage_items=bad_stage, session_name="sv-1")
        assert t1.new_calls == []

        # Tampered remote file bytes vs VM-reported sha256 fails closed AND stops VM in finally.
        clock = FakeClock()
        remote_outbox = "/content/r33_colab/outbox"
        t2 = FakeColabTransport(
            status_seq=[
                {
                    "state": "completed",
                    "completed_tasks": ["w0"],
                    "outbox_files": [
                        {
                            "path": "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz",
                            "sha256": "e" * 64,
                        }
                    ],
                }
            ],
            remote_files={f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz": b"tampered"},
            clock=clock,
        )
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(DownloadIntegrityError, match="outbox_download_sha256_mismatch"):
            r2.run(auth_grant=_make_grant(cfg, "g-bad-dl"), stage_items=stage_items, session_name="sv-bad-dl")
        assert t2.stop_calls == ["sv-bad-dl"]
        assert not (cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz").exists()

    def test_reconnect_reports_session_lost_when_vm_already_gone(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        from scripts.r33_colab.runner.ledger import ImmutableRunRecord, write_or_verify_run_json

        write_or_verify_run_json(
            cfg.run_dir,
            ImmutableRunRecord(
                run_key=cfg.run_key,
                cohort_id=cfg.cohort_id,
                run_mode=cfg.run_mode,
                stage=cfg.stage,
                producer_source_sha=sha,
                request_sha256=cfg.request_sha256,
                lock_sha256=cfg.lock_sha256,
                code_tar_sha256=code_tar.tar_sha256,
                shim_sha256=cfg.shim_sha256,
                image_id=code_tar.modal_app_image_id,
                stage_cu_cap=cfg.stage_cu_cap,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "used_grant_ids": ["g1"],
                    "cumulative_cu": 1.2,
                    "downloaded_files": {},
                    "excluded_outbox_paths": {},
                    "active_session": {
                        "session_name": "sv-r33-gone",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": "2026-12-16T00:00:00+00:00",
                        "started_at_iso": "2026-12-16T00:00:00+00:00",
                    },
                }
            ),
            encoding="utf-8",
        )
        transport = FakeColabTransport()  # active_sessions is empty
        runner = R33ColabRunner(cfg, transport)
        res = runner.reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "session_lost"
        assert res.sessions_verified_empty is True
        assert transport.new_calls == []


class TestDetachedLauncherScriptExecution:
    """Execute the actual rendered detached VM launcher locally (0 CU) to prove D3 scrub & hard wall kill."""

    def test_detached_launcher_scrubs_credentials_sets_deterministic_env_and_writes_status(
        self, tmp_path: Path
    ) -> None:
        remote_root = tmp_path / "vm_root"
        (remote_root / "code").mkdir(parents=True)
        child_script = remote_root / "code" / "inspect_env.py"
        child_script.write_text(
            "import json, os, pathlib\n"
            "out = pathlib.Path(os.environ['R33_OUTBOX_DIR']) / 'walk_forward/oof_cohorts/c1/env_dump.json'\n"
            "out.parent.mkdir(parents=True, exist_ok=True)\n"
            "out.write_text(json.dumps(dict(os.environ), sort_keys=True), encoding='utf-8')\n",
            encoding="utf-8",
        )
        launcher_py = tmp_path / "launch.py"
        launcher_py.write_text(
            _render_detached_launcher_script(
                remote_root=str(remote_root),
                run_key="r33-local-exec",
                cohort_id="c1",
                run_mode="oof",
                producer_source_sha="a" * 40,
                max_vm_wall_s=60,
                entrypoint=[sys.executable, str(child_script)],
            ),
            encoding="utf-8",
        )
        poisoned_env = {
            **os.environ,
            "GOOGLE_APPLICATION_CREDENTIALS": "/etc/secret/sa.json",
            "CF_API_TOKEN": "cf-secret-token",
            "ML_CONTROLLER_TOKEN": "ctrl-secret-token",
            "TOTP_SECRET": "JBSWY3DPEHPK3PXP",
            "GCS_BUCKET_NAME": "secret-prod-bucket",
            "COLAB_SECRET_KEY": "colab-secret",
        }
        proc = subprocess.run([sys.executable, str(launcher_py)], env=poisoned_env, capture_output=True, text=True, check=True)
        assert '"heartbeat": true' in proc.stdout
        assert '"ok": true' in proc.stdout

        status_path = remote_root / "work" / "status.json"
        deadline = time.monotonic() + 10.0
        status_doc: dict[str, Any] = {}
        while time.monotonic() < deadline:
            if status_path.is_file():
                status_doc = json.loads(status_path.read_text(encoding="utf-8"))
                if status_doc.get("state") == "completed":
                    break
            time.sleep(0.1)

        assert status_doc.get("state") == "completed"
        assert status_doc.get("exit_code") == 0
        assert status_doc.get("max_vm_wall_s") == 60
        assert any(f["path"] == "walk_forward/oof_cohorts/c1/env_dump.json" for f in status_doc["outbox_files"])

        child_env = json.loads(
            (remote_root / "outbox" / "walk_forward/oof_cohorts/c1/env_dump.json").read_text(encoding="utf-8")
        )
        for forbidden in (
            "GOOGLE_APPLICATION_CREDENTIALS",
            "CF_API_TOKEN",
            "ML_CONTROLLER_TOKEN",
            "TOTP_SECRET",
            "GCS_BUCKET_NAME",
            "COLAB_SECRET_KEY",
        ):
            assert forbidden not in child_env
        assert child_env["PYTHONHASHSEED"] == "42"
        assert child_env["CUBLAS_WORKSPACE_CONFIG"] == ":4096:8"
        assert child_env["TORCH_FLOAT32_MATMUL_PRECISION"] == "high"
        assert child_env["STOCKVISION_SOURCE_SHA"] == "a" * 40

    def test_detached_launcher_enforces_hard_max_vm_wall_self_kill(self, tmp_path: Path) -> None:
        remote_root = tmp_path / "vm_kill_root"
        (remote_root / "code").mkdir(parents=True)
        launcher_py = tmp_path / "launch_kill.py"
        launcher_py.write_text(
            _render_detached_launcher_script(
                remote_root=str(remote_root),
                run_key="r33-kill-test",
                cohort_id="c1",
                run_mode="oof",
                producer_source_sha="a" * 40,
                max_vm_wall_s=1,  # 1s stand-in for 30h (108000s) hard self-kill
                entrypoint=[sys.executable, "-c", "import time; time.sleep(30)"],
            ),
            encoding="utf-8",
        )
        subprocess.run([sys.executable, str(launcher_py)], capture_output=True, text=True, check=True)
        status_path = remote_root / "work" / "status.json"
        deadline = time.monotonic() + 10.0
        status_doc: dict[str, Any] = {}
        while time.monotonic() < deadline:
            if status_path.is_file():
                status_doc = json.loads(status_path.read_text(encoding="utf-8"))
                if status_doc.get("state") == "killed_max_wall":
                    break
            time.sleep(0.1)
        assert status_doc.get("state") == "killed_max_wall"
        assert status_doc.get("exit_code") == 124
        assert MAX_VM_WALL_S == 108_000
