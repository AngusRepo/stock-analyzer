"""Comprehensive unit & simulation tests for `R33ColabRunner` (`#663-C3`, Card `#697` r2).

Covers all SPEC, C3, and CR r1 F1–F4 + D9×D5 + S1–S7 acceptance criteria at 0 CU:
- F1 / D9×D5: real `colab new -s <name> --gpu L4` L4 capacity retry with mandatory readback
  (`colab sessions` == 0 AND `colab usage` balance unchanged), max 12 retries / 6h -> `l4_unavailable_6h`,
  immediate stop + alert on session present or CU charged, 0 A100/Modal fallback, 0 auto-retry on non-capacity errors.
- F2: independent frozen shim tar overlaying producer SHA code tar, Mac pre-VM `shim_tree_sha256` verification,
  mandatory pinned venv interpreter (system python rejected), mandatory env probe (no skip backdoor),
  VM `work/execution_receipt.json` `shim_tree_sha256` verification on completion, S5 `--stage-list` propagation.
- F3: VM vanished mid-poll immediately detected via `colab sessions`, aborts with `status="session_lost"`,
  caps wall-clock CU at `last_alive_mono` (zero phantom CU), emits `stage="session_lost"` heartbeat,
  allows subsequent resume, and never skips 45-min idle alert during transient status outages.
- F4: complete OOF window requires all 15 models (8 families + 7 challengers) + recovery metadata &
  dense sequence evidence; missing ANY challenger or metadata/evidence skips window cleanly.
- S1/S2/S3/S4/S7: `create_session` inside `try` + `pending_session` orphan cleanup, 250/400 total CU caps &
  override upper bound, running-phase SHA mismatch retry vs terminal fail-closed, supervisor `(size, mtime_ns)`
  SHA-256 cache, default Mac bucket name redaction.
"""
from __future__ import annotations

from datetime import datetime, timezone
import inspect
import json
import math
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
    ImmutableRunRecord,
    MAX_VM_WALL_S,
    MonthlyCuBudgetExceededError,
    write_or_verify_run_json,
)
from scripts.r33_colab.runner.runner import (
    AuthGrant,
    AuthGrantExhaustedError,
    AuthGrantMismatchError,
    D9RetryReadbackViolationError,
    DEFAULT_REQUIRED_CHALLENGERS,
    DEFAULT_REQUIRED_FAMILIES,
    DownloadIntegrityError,
    EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
    ExecutionReceiptVerificationError,
    ImageIdMismatchError,
    PinnedVenvError,
    R33ColabRunner,
    RunnerConfig,
    ShimVerificationError,
    StageItem,
    StagingVerificationError,
    _render_detached_launcher_script,
    _render_stage_unpack_script,
    build_frozen_shim_tar,
    build_producer_code_tar,
    compute_canonical_request_sha256,
    compute_shim_tree_sha256,
    external_heartbeat_gcs_path,
    extract_modal_image_id,
    model_slug,
    resolve_required_oof_models_from_request,
    select_full_fit_resume_artifacts,
    select_oof_resume_artifacts,
    validate_pinned_venv_python,
    verify_image_id_matches_lock,
)
from scripts.r33_colab.runner.transport import (
    ColabTransport,
    ColabUsageSnapshot,
    L4UnavailableError,
    SessionCleanupError,
    SessionCreationTimeoutError,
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
        sec = float(seconds)
        nxt_mono = self.mono + sec
        if sec > 0.0 and nxt_mono <= self.mono:
            nxt_mono = math.nextafter(self.mono, math.inf)
        self.mono = nxt_mono
        nxt_epoch = self.epoch + sec
        if sec > 0.0 and nxt_epoch <= self.epoch:
            nxt_epoch = math.nextafter(self.epoch, math.inf)
        self.epoch = nxt_epoch

    def sleep(self, seconds: float) -> None:
        sec = float(seconds)
        self.sleeps.append(sec)
        self.advance(sec)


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
    def __init__(self, name: str = "test-models-bucket") -> None:
        self.name = name
        self.objects: dict[str, bytes] = {}

    def blob(self, name: str) -> FakeBlob:
        return FakeBlob(self.objects, name)


class FakeColabTransport(ColabTransport):
    """Deterministic in-memory Colab CLI simulator (0 CU, 0 external calls)."""

    def __init__(
        self,
        *,
        create_session_seq: list[str | Exception] | None = None,
        usage_seq: list[ColabUsageSnapshot] | None = None,
        status_seq: list[dict[str, Any] | Exception] | None = None,
        list_sessions_seq: list[list[str] | Exception] | None = None,
        remote_files: dict[str, bytes] | None = None,
        execution_receipt: dict[str, Any] | Exception | None = None,
        default_shim_sha256: str = "",
        default_producer_sha: str = "",
        fail_create_session: Exception | None = None,
        spawn_orphan_on_create_error: bool = False,
        fail_probe: bool = False,
        leave_session_alive_after_stop: bool = False,
        vanish_session_on_status_error: bool = False,
        clock: FakeClock | None = None,
    ) -> None:
        super().__init__(colab_bin="fake-colab")
        if create_session_seq is not None:
            self.create_session_seq: list[str | Exception] = list(create_session_seq)
        elif fail_create_session is not None:
            self.create_session_seq = [fail_create_session]
        else:
            self.create_session_seq = ["ok"]
        self.usage_seq = list(
            usage_seq or [ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)]
        )
        self.status_seq = list(status_seq or [])
        self.list_sessions_seq = list(list_sessions_seq) if list_sessions_seq is not None else None
        self.remote_files: dict[str, bytes] = dict(remote_files or {})
        self.execution_receipt = execution_receipt
        self.default_shim_sha256 = default_shim_sha256
        self.default_producer_sha = default_producer_sha
        self.spawn_orphan_on_create_error = spawn_orphan_on_create_error
        self.fail_probe = fail_probe
        self.leave_session_alive_after_stop = leave_session_alive_after_stop
        self.vanish_session_on_status_error = vanish_session_on_status_error
        self.clock = clock

        self.active_sessions: list[str] = []
        self.new_calls: list[dict[str, str]] = []
        self.stop_calls: list[tuple[str, bool]] = []
        self.sessions_checks: int = 0
        self.uploaded_files: dict[str, bytes] = {}
        self.downloaded_remote_paths: list[str] = []
        self.exec_scripts: list[str] = []
        self.exec_script_contents: dict[str, str] = {}
        self._create_idx = 0
        self._usage_idx = 0
        self._status_idx = 0
        self._list_idx = 0

    def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
        if gpu_type not in {"A100", "L4"}:
            raise ValueError(f"disallowed_gpu_type:{gpu_type}")
        self.new_calls.append({"session_name": session_name, "gpu_type": gpu_type})
        idx = min(self._create_idx, len(self.create_session_seq) - 1)
        self._create_idx += 1
        outcome = self.create_session_seq[idx]
        if isinstance(outcome, Exception):
            if self.spawn_orphan_on_create_error and session_name not in self.active_sessions:
                self.active_sessions.append(session_name)
            raise outcome
        if session_name not in self.active_sessions:
            self.active_sessions.append(session_name)
        return {"session_name": session_name, "gpu_type": gpu_type}

    def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
        self.stop_calls.append((session_name, ignore_not_found))
        if session_name not in self.active_sessions:
            if ignore_not_found:
                return
            raise SessionCleanupError(f"colab_stop_failed:{session_name}:not_found")
        if not self.leave_session_alive_after_stop:
            self.active_sessions.remove(session_name)

    def list_sessions(self) -> list[str]:
        self.sessions_checks += 1
        if self.list_sessions_seq is not None:
            idx = min(self._list_idx, len(self.list_sessions_seq) - 1)
            self._list_idx += 1
            item = self.list_sessions_seq[idx]
            if isinstance(item, Exception):
                raise item
            return list(item)
        return list(self.active_sessions)

    def query_usage(self) -> ColabUsageSnapshot:
        idx = min(self._usage_idx, len(self.usage_seq) - 1)
        self._usage_idx += 1
        return self.usage_seq[idx]

    def upload_file(self, session_name: str, local_path: Path, remote_path: str) -> None:
        self._assert_no_bulk_upload_while_job_running(
            session_name, op="upload_file", remote_path=remote_path
        )
        self.uploaded_files[remote_path] = Path(local_path).read_bytes()

    def exec_script(self, session_name: str, script_path: Path, *, timeout: float) -> tuple[int | None, bool, str, str]:
        p = Path(script_path)
        name = p.name
        self.exec_scripts.append(name)
        self.exec_script_contents[name] = p.read_text(encoding="utf-8")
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
                if self.vanish_session_on_status_error and session_name in self.active_sessions:
                    self.active_sessions.remove(session_name)
                raise item
            local_path.write_text(json.dumps(item), encoding="utf-8")
            return local_path
        if remote_path.endswith("/work/setup_venv_status.json"):
            if remote_path in self.remote_files:
                local_path.write_bytes(self.remote_files[remote_path])
                return local_path
            local_path.write_text(
                json.dumps({"state": "completed", "rc": 0, "ok": True, "pid": 9001}),
                encoding="utf-8",
            )
            return local_path
        if remote_path.endswith("/work/execution_receipt.json"):
            if isinstance(self.execution_receipt, Exception):
                raise self.execution_receipt
            if isinstance(self.execution_receipt, dict):
                local_path.write_text(json.dumps(self.execution_receipt), encoding="utf-8")
                return local_path
            if remote_path in self.remote_files:
                local_path.write_bytes(self.remote_files[remote_path])
                return local_path
            default_receipt = {
                "schema_version": "r33-colab-shim-execution-receipt-v1",
                "shim_tree_sha256": self.default_shim_sha256,
                "producer_source_sha": self.default_producer_sha,
            }
            local_path.write_text(json.dumps(default_receipt), encoding="utf-8")
            return local_path
        if remote_path not in self.remote_files:
            raise TransportError(f"remote_file_missing:{remote_path}")
        local_path.write_bytes(self.remote_files[remote_path])
        return local_path


def _make_mini_git_repo(
    tmp_path: Path,
    *,
    image_id: str = "im-TzzLE4tqxokGP5VGtiiDC8",
    include_old_shim: bool = False,
) -> tuple[Path, str]:
    repo = tmp_path / "mini_repo"
    (repo / "ml-service").mkdir(parents=True, exist_ok=True)
    (repo / "ml-service" / "modal_app.py").write_text(
        "import modal\n"
        f'dependency_image = modal.Image.from_id("{image_id}").env({{"PYTHONHASHSEED": "42"}})\n',
        encoding="utf-8",
    )
    lock_dir = repo / "scripts" / "r33_colab" / "env" / "lock"
    lock_dir.mkdir(parents=True, exist_ok=True)
    (lock_dir / "modal_lock.txt").write_text("# card1040 test lock\nnumpy==1.26.4\n", encoding="utf-8")
    if include_old_shim:
        old_shim = repo / "scripts" / "r33_colab" / "shim"
        old_shim.mkdir(parents=True, exist_ok=True)
        (old_shim / "__init__.py").write_text("# stale producer shim\n", encoding="utf-8")
        (old_shim / "stale_file.py").write_text("STALE = True\n", encoding="utf-8")
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "test@stockvision.local"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, check=True)
    sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
    return repo, sha


def _make_frozen_shim_root(tmp_path: Path, *, tag: str = "v1") -> tuple[Path, str]:
    r33_root = tmp_path / f"frozen_r33_colab_{tag}"
    shim_dir = r33_root / "shim"
    env_dir = r33_root / "env"
    shim_dir.mkdir(parents=True, exist_ok=True)
    env_dir.mkdir(parents=True, exist_ok=True)
    (r33_root / "__init__.py").write_text("", encoding="utf-8")
    (shim_dir / "__init__.py").write_text(f"VERSION = {tag!r}\n", encoding="utf-8")
    (shim_dir / "run_job.py").write_text(f"def main(): return {tag!r}\n", encoding="utf-8")
    (shim_dir / "tests").mkdir(exist_ok=True)
    (shim_dir / "tests" / "test_ignored.py").write_text("assert True\n", encoding="utf-8")
    (env_dir / "__init__.py").write_text("", encoding="utf-8")
    (env_dir / "probe.py").write_text("def main(): return 0\n", encoding="utf-8")
    tree_sha = compute_shim_tree_sha256(shim_dir)
    return r33_root, tree_sha


def _make_config_and_inputs(
    tmp_path: Path,
    *,
    repo: Path,
    producer_sha: str,
    lock_image_id: str = "im-TzzLE4tqxokGP5VGtiiDC8",
    run_mode: str = "oof",
    stage: str = "shadow_b",
    stage_cu_cap_override: float | None = None,
    required_families: tuple[str, ...] = DEFAULT_REQUIRED_FAMILIES,
    required_challengers: tuple[str, ...] = DEFAULT_REQUIRED_CHALLENGERS,
    require_recovery_evidence: bool = True,
    window_ids: tuple[int, ...] = (0, 1, 2),
    shim_source_root: Path | None = None,
    shim_sha256: str | None = None,
    stage_list_path: Path | None = None,
    venv_lock_path: Path | None = None,
    gcs_bucket_name: str | None = "unit-test-models-bucket",
    run_key: str = "r33-202612-test-1",
    cohort_id: str = "r33-2026-12",
    request_payload_override: dict[str, Any] | None = None,
    gpu_type: str = "L4",
) -> tuple[RunnerConfig, list[StageItem]]:
    if shim_source_root is None:
        shim_source_root, computed_shim_sha = _make_frozen_shim_root(tmp_path)
    else:
        computed_shim_sha = compute_shim_tree_sha256(
            shim_source_root / "shim" if (shim_source_root / "shim").is_dir() else shim_source_root
        )
    effective_shim_sha = shim_sha256 if shim_sha256 is not None else computed_shim_sha

    lock_receipt = tmp_path / "modal_lock.receipt.json"
    lock_receipt.write_text(json.dumps({"image_id": lock_image_id}), encoding="utf-8")

    default_repo_lock = repo / "scripts" / "r33_colab" / "env" / "lock" / "modal_lock.txt"
    if venv_lock_path is not None:
        lock_sha = sha256_file(venv_lock_path)
    elif default_repo_lock.is_file():
        lock_sha = sha256_file(default_repo_lock)
    else:
        lock_sha = "a" * 64

    prep_file = tmp_path / "inputs" / "batch_0.npz"
    prep_file.parent.mkdir(parents=True, exist_ok=True)
    prep_file.write_bytes(b"fake-prep-npz-bytes")

    req_unsigned: dict[str, Any] = {
        "cohort_id": cohort_id,
        "prep_gcs_prefix": "universal",
        "sequence_gcs_prefix": "universal/sequence",
    }
    if run_mode == "full_fit":
        req_unsigned["gcs_prefix"] = "universal"
    if request_payload_override:
        req_unsigned.update(request_payload_override)
    req_sha = compute_canonical_request_sha256(req_unsigned)
    req_doc = {**req_unsigned, "request_sha256": req_sha}

    if run_mode == "full_fit":
        req_rel = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/2026-12-16.{run_key}.request.json"
    else:
        req_rel = f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json"
    req_file = tmp_path / "inputs" / f"req_{run_key}_{run_mode}.json"
    req_file.write_text(json.dumps(req_doc, sort_keys=True), encoding="utf-8")

    raw_prep = str(
        req_unsigned.get("prep_gcs_prefix")
        or (req_unsigned.get("gcs_prefix") if run_mode == "full_fit" else "")
        or "universal"
    ).strip().strip("/") or "universal"
    manifest_rel = (
        f"{raw_prep}/manifest.json"
        if (raw_prep == "prep" or raw_prep.endswith("/prep"))
        else f"{raw_prep}/prep/manifest.json"
    )
    manifest_bucket = str(gcs_bucket_name or "unit-test-models-bucket").strip()
    manifest_file = tmp_path / "inputs" / f"manifest_{run_key}_{run_mode}.json"
    manifest_file.write_text(
        json.dumps(
            {
                "schema_version": "active8-canonical-adjusted-prep-v3",
                "global_capture": {
                    "us_component": {
                        "gcs_uri": f"gs://{manifest_bucket}/global/us_daily.parquet",
                    }
                },
            },
            sort_keys=True,
        ),
        encoding="utf-8",
    )

    stage_items = [
        StageItem(
            rel_path="universal/prep/batch_0.npz",
            local_path=prep_file,
            sha256=sha256_file(prep_file),
            category="prep",
        ),
        StageItem(
            rel_path=req_rel,
            local_path=req_file,
            sha256=sha256_file(req_file),
            category="config",
        ),
        StageItem(
            rel_path=manifest_rel,
            local_path=manifest_file,
            sha256=sha256_file(manifest_file),
            category="prep",
        ),
    ]
    cfg = RunnerConfig(
        run_key=run_key,
        cohort_id=cohort_id,
        run_mode=run_mode,  # type: ignore[arg-type]
        stage=stage,
        producer_source_sha=producer_sha,
        request_sha256=req_sha,
        lock_sha256=lock_sha,
        shim_sha256=effective_shim_sha,
        lock_receipt_path=lock_receipt,
        repo_root=repo,
        runs_root=tmp_path / "runs",
        shim_source_root=shim_source_root,
        required_families=required_families,
        required_challengers=required_challengers,
        require_recovery_evidence=require_recovery_evidence,
        window_ids=window_ids,
        stage_cu_cap_override=stage_cu_cap_override,
        stage_list_path=stage_list_path,
        venv_lock_path=venv_lock_path,
        gcs_bucket_name=gcs_bucket_name,
        gpu_type=gpu_type,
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


def _seed_complete_window_15(
    outbox: Path,
    *,
    cohort_id: str,
    wid: int,
    prep_prefix: str = "universal",
    families: tuple[str, ...] = DEFAULT_REQUIRED_FAMILIES,
    challengers: tuple[str, ...] = DEFAULT_REQUIRED_CHALLENGERS,
    omit_paths: set[str] | None = None,
) -> list[str]:
    """Populate a complete 15-model OOF window (8 families + 7 challengers + recovery metadata & evidence)."""
    omit = omit_paths or set()
    fold_id = f"w{wid}"
    version = f"{cohort_id}-{fold_id}"
    written: list[str] = []

    def _write(rel: str, content: bytes) -> None:
        if rel in omit:
            return
        fp = outbox / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(content)
        written.append(rel)

    for fam in families:
        slug = model_slug(fam)
        _write(f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{slug}.npz", f"{fold_id}-{slug}".encode())
        if fam in ("LightGBM", "ExtraTrees", "XGBoost"):
            _write(
                f"{prep_prefix}/frozen_models/{slug}/metadata_{version}.json",
                json.dumps({"model_name": fam, "version": version}).encode(),
            )
            _write(f"{prep_prefix}/frozen_models/{slug}/{version}.joblib", b"tree-model-bytes")
        elif fam == "TimeXer":
            _write(
                f"{prep_prefix}/oof/{cohort_id}/{fold_id}/timexer.evidence.json",
                json.dumps({"model_name": "TimeXer", "version": version}).encode(),
            )
        elif fam in ("PatchTST", "iTransformer"):
            _write(
                f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{slug}.evidence.json",
                json.dumps({"model_name": fam, "version": version}).encode(),
            )
        else:
            _write(
                f"universal/{slug}/metadata_{version}.json",
                json.dumps({"model_name": fam, "version": version}).encode(),
            )

    for chall in challengers:
        slug = model_slug(chall)
        _write(f"{prep_prefix}/oof/{cohort_id}/{fold_id}/{slug}.npz", f"{fold_id}-{slug}".encode())
    return written


class TestCodeTarShimTarAndPinnedVenvF2:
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
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha)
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
        assert (
            verify_image_id_matches_lock(
                (repo / "ml-service" / "modal_app.py").read_text(encoding="utf-8"),
                {"image_id": "im-MATCH-123"},
            )
            == "im-MATCH-123"
        )

    def test_frozen_shim_sha_mismatch_fails_closed_before_vm_creation(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, shim_sha256="9" * 64
        )
        transport = FakeColabTransport()
        runner = R33ColabRunner(cfg, transport)
        with pytest.raises(ShimVerificationError, match="shim_tree_sha256_mismatch"):
            runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-shim-bad")
        assert transport.new_calls == []

    def test_stage_unpack_script_overlays_frozen_shim_over_producer_code_tar(self, tmp_path: Path) -> None:
        """Real local execution of `_render_stage_unpack_script` proving F2 overlay replaces old/missing shim."""
        repo, sha = _make_mini_git_repo(tmp_path, include_old_shim=True)
        code_tar = build_producer_code_tar(repo, sha, tmp_path / "code.tar")
        shim_root, want_shim_sha = _make_frozen_shim_root(tmp_path, tag="frozen_v2")
        shim_tar = build_frozen_shim_tar(shim_root, tmp_path / "shim.tar", expected_shim_sha256=want_shim_sha)

        inputs_tar = tmp_path / "staged_inputs.tar"
        with tarfile.open(inputs_tar, "w") as tf:
            f = tmp_path / "prep.txt"
            f.write_text("prep", encoding="utf-8")
            tf.add(f, arcname="universal/prep/prep.txt")
        inputs_sha = sha256_file(inputs_tar)

        # Simulate /content/* uploads inside a local scratch dir by rewriting '/content/' prefix in rendered script.
        fake_content = tmp_path / "content"
        fake_content.mkdir()
        (fake_content / "code.tar").write_bytes(code_tar.tar_path.read_bytes())
        (fake_content / "shim.tar").write_bytes(shim_tar.tar_path.read_bytes())
        (fake_content / "staged_inputs.tar").write_bytes(inputs_tar.read_bytes())

        remote_root = tmp_path / "vm_root"
        script_src = _render_stage_unpack_script(
            remote_root=str(remote_root),
            code_tar_sha256=code_tar.tar_sha256,
            code_parts=[],
            shim_tar_sha256=shim_tar.tar_sha256,
            shim_parts=[],
            inputs_tar_sha256=inputs_sha,
            inputs_parts=[],
        ).replace("/content/", f"{fake_content}/")
        script_path = tmp_path / "prepare_vm.py"
        script_path.write_text(script_src, encoding="utf-8")
        proc = subprocess.run([sys.executable, str(script_path)], capture_output=True, text=True, check=True)
        assert '"ok": true' in proc.stdout

        unpacked_shim = remote_root / "code" / "scripts" / "r33_colab" / "shim"
        # Old stale_file.py from producer SHA MUST be removed; exact frozen shim tree SHA MUST match!
        assert not (unpacked_shim / "stale_file.py").exists()
        assert (unpacked_shim / "run_job.py").is_file()
        assert (remote_root / "code" / "scripts" / "r33_colab" / "env" / "probe.py").is_file()
        assert compute_shim_tree_sha256(unpacked_shim) == want_shim_sha

    @pytest.mark.parametrize(
        "bad_python",
        ["python", "python3", "python3.13", "/usr/bin/python3", "/usr/local/bin/python", "venv/bin/python"],
    )
    def test_system_or_relative_python_rejected_before_vm_creation(
        self, tmp_path: Path, bad_python: str
    ) -> None:
        with pytest.raises(PinnedVenvError):
            validate_pinned_venv_python(bad_python)

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        bad_cfg = RunnerConfig(**{**cfg.__dict__, "venv_python_path": bad_python})
        transport = FakeColabTransport()
        runner = R33ColabRunner(bad_cfg, transport)
        with pytest.raises(PinnedVenvError):
            runner.run(auth_grant=_make_grant(bad_cfg), stage_items=stage_items, session_name="sv-bad-py")
        assert transport.new_calls == []

    def test_run_has_no_skip_env_probe_backdoor_and_uses_pinned_venv_with_stage_list_s5(
        self, tmp_path: Path
    ) -> None:
        # F2: skip_env_probe backdoor removed.
        assert "skip_env_probe" not in inspect.signature(R33ColabRunner.run).parameters

        repo, sha = _make_mini_git_repo(tmp_path)
        stage_list_file = tmp_path / "stage_list.json"
        stage_list_file.write_text(json.dumps({"paths": ["universal/prep/batch_0.npz"]}), encoding="utf-8")
        lock_file = tmp_path / "modal_lock.txt"
        lock_file.write_text("torch==2.14.0\nnumpy==1.26.4\n", encoding="utf-8")

        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            stage_list_path=stage_list_file,
            venv_lock_path=lock_file,
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-f2-ok")
        assert res.status == "completed"
        assert res.execution_receipt_path is not None and res.execution_receipt_path.is_file()
        assert "/content/shim.tar" in transport.uploaded_files
        assert "/content/modal_lock.txt" in transport.uploaded_files
        assert "/content/stage_list.json" in transport.uploaded_files

        # Verify probe & launcher scripts invoke pinned venv interpreter (not bare `python`) and pass `--stage-list`.
        probe_src = transport.exec_script_contents["run_probe.py"]
        launch_src = transport.exec_script_contents[f"launch_{cfg.run_key}.py"]
        assert "/content/r33_colab/venv/bin/python" in probe_src
        assert "/content/r33_colab/work/modal_lock.txt" in probe_src
        assert "/content/r33_colab/venv/bin/python" in launch_src
        assert "--receipt-output" in launch_src
        assert "--stage-list" in launch_src
        assert "/content/r33_colab/work/stage_list.json" in launch_src

    def test_execution_receipt_shim_sha_mismatch_or_missing_fails_closed_and_stops_vm(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        # Case 1: VM receipt reports a DIFFERENT shim_tree_sha256 -> fail closed + stop VM.
        t_mismatch = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            execution_receipt={
                "shim_tree_sha256": "0" * 64,
                "producer_source_sha": sha,
            },
            clock=clock,
        )
        r1 = R33ColabRunner(
            cfg, t_mismatch, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(ExecutionReceiptVerificationError, match="execution_receipt_shim_sha256_mismatch"):
            r1.run(auth_grant=_make_grant(cfg, "g-rcpt-1"), stage_items=stage_items, session_name="sv-rcpt-1")
        assert [s for s, _ in t_mismatch.stop_calls] == ["sv-rcpt-1"]

        # Case 2: VM receipt missing -> fail closed + stop VM (after 40-min global cooldown).
        clock.advance(2400.0)
        t_missing = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            execution_receipt=TransportError("remote_file_missing:execution_receipt.json"),
            clock=clock,
        )
        r2 = R33ColabRunner(
            cfg, t_missing, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(ExecutionReceiptVerificationError, match="execution_receipt_download_or_parse_failed"):
            r2.run(auth_grant=_make_grant(cfg, "g-rcpt-2"), stage_items=stage_items, session_name="sv-rcpt-2")
        assert [s for s, _ in t_missing.stop_calls] == ["sv-rcpt-2"]


class TestEndToEndSyncOutboxFilterAndHeartbeat:
    def test_complete_oof_run_excludes_feature_pool_and_hmm_and_writes_c4_heartbeat_and_redacts_bucket(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        secret_bucket_name = "ultra-secret-r33-prod-bucket-999"
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            gcs_bucket_name=secret_bucket_name,
        )
        clock = FakeClock()
        bucket = FakeBucket(name=secret_bucket_name)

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
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=0),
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
        # S7: Plain bucket name logged via runner MUST be redacted automatically.
        assert secret_bucket_name not in runner._log(f"bucket={secret_bucket_name}")
        assert secret_bucket_name not in transport.redact(f"raw ref {secret_bucket_name}")

        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-1")

        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        assert [s for s, _ in transport.stop_calls] == ["sv-r33-1"]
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


class TestResumeSelection15ModelsAndRecoveryEvidenceF4:
    def test_complete_window_requires_all_15_models_and_recovery_evidence(self, tmp_path: Path) -> None:
        outbox = tmp_path / "outbox"
        # w0: complete 15 models (8 families + 7 challengers) + all metadata/evidence + stray feature_pool + HMM.
        _seed_complete_window_15(outbox, cohort_id="c1", wid=0)
        fp0 = outbox / "walk_forward/oof_cohorts/c1/w0/feature_pool.json"
        fp0.parent.mkdir(parents=True, exist_ok=True)
        fp0.write_text("{}", encoding="utf-8")
        hmm0 = outbox / "walk_forward/w0/hmm_detector.joblib"
        hmm0.parent.mkdir(parents=True, exist_ok=True)
        hmm0.write_bytes(b"hmm")

        # w1: all 8 families + recovery evidence, BUT missing 1 challenger (`lightgbm_noetf.npz`) -> PARTIAL!
        _seed_complete_window_15(
            outbox,
            cohort_id="c1",
            wid=1,
            omit_paths={"universal/oof/c1/w1/lightgbm_noetf.npz"},
        )

        # w2: all 15 npz present, BUT missing tree metadata `frozen_models/lightgbm/metadata_c1-w2.json` -> PARTIAL!
        _seed_complete_window_15(
            outbox,
            cohort_id="c1",
            wid=2,
            omit_paths={"universal/frozen_models/lightgbm/metadata_c1-w2.json"},
        )

        # w3: all 15 npz present, BUT missing dense sequence `timexer.evidence.json` -> PARTIAL!
        _seed_complete_window_15(
            outbox,
            cohort_id="c1",
            wid=3,
            omit_paths={"universal/oof/c1/w3/timexer.evidence.json"},
        )

        # w4: completely missing -> MISSING!
        plan = select_oof_resume_artifacts(
            outbox,
            cohort_id="c1",
            prep_prefix="universal",
            required_families=DEFAULT_REQUIRED_FAMILIES,
            required_challengers=DEFAULT_REQUIRED_CHALLENGERS,
            window_ids=(0, 1, 2, 3, 4),
        )
        assert plan.complete_windows == (0,)
        assert plan.partial_windows_skipped == (1, 2, 3)
        assert plan.missing_windows == (4,)
        assert all("/w1/" not in p and "c1-w1" not in p for p in plan.staged_rel_paths)
        assert all("/w2/" not in p and "c1-w2" not in p for p in plan.staged_rel_paths)
        assert all("/w3/" not in p and "c1-w3" not in p for p in plan.staged_rel_paths)
        # All 15 npz slugs for w0 are staged, plus metadata/evidence; feature_pool & HMM excluded.
        for model in (*DEFAULT_REQUIRED_FAMILIES, *DEFAULT_REQUIRED_CHALLENGERS):
            assert f"universal/oof/c1/w0/{model_slug(model)}.npz" in plan.staged_rel_paths
        assert "universal/frozen_models/lightgbm/metadata_c1-w0.json" in plan.staged_rel_paths
        assert "universal/oof/c1/w0/timexer.evidence.json" in plan.staged_rel_paths
        assert "walk_forward/oof_cohorts/c1/w0/feature_pool.json" in plan.excluded_rel_paths
        assert "walk_forward/w0/hmm_detector.joblib" in plan.excluded_rel_paths

    def test_resolve_required_oof_models_from_request_dynamic(self) -> None:
        fams, challs = resolve_required_oof_models_from_request({
            "models": ["LightGBM", "ExtraTrees", "TabM"],
            "challenger_slots": ["lgbm_mkt0", "et_mkt18", "lgbm_noetf"],
        })
        assert fams == ("LightGBM", "ExtraTrees", "TabM")
        assert challs == ("LightGBM_MKT0", "ExtraTrees_MKT18", "LightGBM_NOETF")

        fams2, challs2 = resolve_required_oof_models_from_request({
            "expected_models": ["LightGBM", "TimeXer", "ExtraTrees_MKT0", "lgbm_noetf"],
        })
        assert fams2 == ("LightGBM", "TimeXer")
        assert challs2 == ("ExtraTrees_MKT0", "LightGBM_NOETF")

    def test_interrupted_oof_resume_uploads_only_complete_15_model_window_tar(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            window_ids=(0, 1),
        )
        clock = FakeClock()

        # w0 complete (all 15 + metadata/evidence); w1 has all 8 families + 6 challengers (missing 1 challenger).
        _seed_complete_window_15(cfg.outbox_dir, cohort_id=cfg.cohort_id, wid=0)
        _seed_complete_window_15(
            cfg.outbox_dir,
            cohort_id=cfg.cohort_id,
            wid=1,
            omit_paths={f"universal/oof/{cfg.cohort_id}/w1/extratrees_mkt0.npz"},
        )

        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1:all"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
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

        resume_tar_bytes = transport.uploaded_files["/content/resume_artifacts.tar"]
        resume_tar_path = tmp_path / "inspect_resume.tar"
        resume_tar_path.write_bytes(resume_tar_bytes)
        with tarfile.open(resume_tar_path, "r") as tf:
            names = sorted(m.name for m in tf.getmembers())
        assert f"universal/oof/{cfg.cohort_id}/w0/extratrees_mkt0.npz" in names
        assert f"universal/oof/{cfg.cohort_id}/w0/lightgbm_noetf.npz" in names
        assert all("/w1/" not in n and f"{cfg.cohort_id}-w1" not in n for n in names)

    def test_full_fit_interruption_reruns_entire_full_fit_without_staging_partial_artifacts(
        self, tmp_path: Path
    ) -> None:
        plan = select_full_fit_resume_artifacts()
        assert plan.full_rerun is True
        assert plan.staged_rel_paths == ()

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_mode="full_fit")
        stale = cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/full_fit/lightgbm/model.txt"
        stale.parent.mkdir(parents=True, exist_ok=True)
        stale.write_text("partial", encoding="utf-8")

        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg, "grant-ff-2"), stage_items=stage_items, session_name="sv-ff-2")
        assert res.status == "completed"
        assert res.resume_plan is not None and res.resume_plan.full_rerun is True
        assert "/content/resume_artifacts.tar" not in transport.uploaded_files


class TestD5SingleSessionAuthD9L4RetryAndS1OrphanGuard:
    def test_same_auth_grant_cannot_create_second_session_and_never_auto_retries_non_capacity_error(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        grant = _make_grant(cfg, "grant-once")

        # 1. Non-capacity error (e.g. HTTP 400 / network error) MUST consume grant & NEVER auto-retry.
        transport_fail = FakeColabTransport(
            fail_create_session=TransportError("Backend rejected accelerator 'L4'"),
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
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
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner2 = R33ColabRunner(
            cfg, transport_ok, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(AuthGrantExhaustedError):
            runner2.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-2")
        assert transport_ok.new_calls == []

        # 3. Fresh AuthGrant with SAME grant_id is ALSO rejected via persisted session_state.json.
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

        # 5. Brand-new AuthGrant succeeds cleanly (after 40-min global cooldown).
        clock.advance(2400.0)
        res = runner2.run(auth_grant=_make_grant(cfg, "grant-fresh-2"), stage_items=stage_items, session_name="sv-r33-2")
        assert res.status == "completed"
        assert len(transport_ok.new_calls) == 1

    def test_d9_d5_l4_unavailable_retries_12_times_over_6h_when_readback_clean_and_never_uses_a100(
        self, tmp_path: Path
    ) -> None:
        from scripts.r33_colab.runner.boot_ledger import BootDailyCapExceededError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        # 1. Within a single Taipei day (16:00 TW), Wei 12/26 AQ daily cap stops at 8 attempts (attempt 9 blocked)!
        clock = FakeClock()
        grant = _make_grant(cfg, "grant-d9-wait")
        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("Allocation refused (precondition failed)")],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        # Card #1040: 40–50 min interval × max 10 attempts -> `gpu_unavailable` (notify Wei, no auto Modal).
        res1 = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-l4")
        assert res1.status == "gpu_unavailable"
        assert res1.session_name is None
        assert len(transport.new_calls) == 10
        assert all(c["gpu_type"] == "L4" for c in transport.new_calls)
        assert all(2400.0 <= s <= 3000.0 for s in clock.sleeps)
        assert len(clock.sleeps) == 9
        assert grant.consumed is False
        assert any(a.code == "gpu_unavailable" for a in res1.alerts)

        # 2. Crossing Taipei midnight (20:30 TW -> next day): still stops after 10 attempts -> `gpu_unavailable`!
        cfg2, stage_items2 = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-d9-cross-midnight",
        )
        midnight_ledger = tmp_path / "_test_boot_attempts_midnight.jsonl"
        midnight_ledger.write_text("", encoding="utf-8")
        cfg2 = RunnerConfig(
            **{**cfg2.__dict__, "boot_attempts_ledger": midnight_ledger}
        )
        # 2027-01-15T12:30:00Z == 2027-01-15 20:30 Asia/Taipei
        clock2 = FakeClock(start_epoch=datetime(2027, 1, 15, 12, 30, tzinfo=timezone.utc).timestamp())
        grant2 = _make_grant(cfg2, "grant-d9-wait-2")
        transport2 = FakeColabTransport(
            create_session_seq=[L4UnavailableError("Allocation refused (precondition failed)")],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=0)],
            default_shim_sha256=cfg2.shim_sha256,
            default_producer_sha=sha,
            clock=clock2,
        )
        runner2 = R33ColabRunner(
            cfg2, transport2, sleep_fn=clock2.sleep, monotonic_fn=clock2.monotonic, now_fn=clock2.now_utc
        )
        res = runner2.run(auth_grant=grant2, stage_items=stage_items2, session_name="sv-r33-l4-2")
        assert res.status == "gpu_unavailable"
        assert res.session_name is None
        assert len(transport2.new_calls) == 10
        assert all(c["gpu_type"] == "L4" for c in transport2.new_calls)
        assert all(2400.0 <= s <= 3000.0 for s in clock2.sleeps)
        assert len(clock2.sleeps) == 9
        # Wei D9×D5: clean readback (0 sessions, 0 CU charged) does NOT consume grant.
        assert grant2.consumed is False
        assert any(a.code == "gpu_unavailable" for a in res.alerts)

    def test_d9_d5_l4_becomes_available_after_60m_and_consumes_grant_once(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        grant = _make_grant(cfg, "grant-d9-ok")
        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                "ok",
            ],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=0)],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-l4-ok")
        assert res.status == "completed"
        assert grant.consumed is True
        assert len(clock.sleeps) == 2
        assert all(2400.0 <= s <= 3000.0 for s in clock.sleeps)
        assert len(transport.new_calls) == 3
        assert all(c["gpu_type"] == "L4" for c in transport.new_calls)

    def test_d9_d5_readback_aborts_immediately_if_session_present_or_cu_charged(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg1, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-rb-1")
        clock = FakeClock()

        # Case 1: `colab new` failed with L4UnavailableError, BUT readback finds active session -> STOP & notify!
        g1 = _make_grant(cfg1, "g-rb-sess")
        t1 = FakeColabTransport(
            create_session_seq=[L4UnavailableError("precondition failed")],
            spawn_orphan_on_create_error=True,
            default_shim_sha256=cfg1.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r1 = R33ColabRunner(cfg1, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_session_present"):
            r1.run(auth_grant=g1, stage_items=stage_items, session_name="sv-orphan-1")
        assert len(t1.new_calls) == 1  # Never retried!
        assert g1.consumed is True
        assert [s for s, _ in t1.stop_calls] == ["sv-orphan-1"]  # Orphan cleaned up!
        assert any(a.code == "d9_l4_retry_blocked_session_present" for a in r1.alerts)

        # Case 2: `colab new` failed with L4UnavailableError, sessions==0, BUT CU balance dropped -> STOP & notify!
        clock.advance(2400.0)
        cfg2, stage_items2 = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-rb-2")
        g2 = _make_grant(cfg2, "g-rb-cu")
        t2 = FakeColabTransport(
            create_session_seq=[L4UnavailableError("precondition failed")],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=0),  # baseline
                ColabUsageSnapshot(remaining_cu=2466.50, active_assignments=0),  # charged 0.56 CU!
            ],
            default_shim_sha256=cfg2.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r2 = R33ColabRunner(cfg2, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_cu_charged"):
            r2.run(auth_grant=g2, stage_items=stage_items2, session_name="sv-charged-2")
        assert len(t2.new_calls) == 1  # Never retried!
        assert g2.consumed is True
        assert any(a.code == "d9_l4_retry_blocked_cu_charged" for a in r2.alerts)

    def test_s1_create_session_timeout_checks_sessions_and_stops_orphan_vm(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        grant = _make_grant(cfg, "g-timeout")
        t = FakeColabTransport(
            create_session_seq=[SessionCreationTimeoutError("colab_new_timeout")],
            spawn_orphan_on_create_error=True,  # VM actually materialized server-side!
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(cfg, t, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(SessionCreationTimeoutError):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-timeout-orphan")
        assert grant.consumed is True
        assert len(t.new_calls) == 1
        assert [s for s, _ in t.stop_calls] == ["sv-timeout-orphan"]
        assert t.active_sessions == []


class TestVmLostMidPollF3AndIdleAlert:
    def test_vm_lost_mid_poll_aborts_immediately_without_phantom_cu_and_allows_resume(
        self, tmp_path: Path
    ) -> None:
        """Direct regression test for CR r1 F3 (`test_cr_vm_lost_mid_poll` repro)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof"
        )
        clock = FakeClock()
        bucket = FakeBucket()

        # Polls 1 & 2 succeed (VM running for 5 min); poll 3+ VM disappears from Colab!
        status_seq: list[dict[str, Any] | Exception] = [
            {"state": "running", "completed_tasks": ["w0:lgbm"], "outbox_files": []},
            {"state": "running", "completed_tasks": ["w0:lgbm"], "outbox_files": []},
            TransportError("colab_download_failed:1:Session 'sv-lost' not found"),
        ]
        transport = FakeColabTransport(
            status_seq=status_seq,
            vanish_session_on_status_error=True,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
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
        start_mono = clock.monotonic()
        res = runner.run(auth_grant=_make_grant(cfg, "g-lost-1"), stage_items=stage_items, session_name="sv-lost")
        elapsed_hours = (clock.monotonic() - start_mono) / 3600.0

        # F3 assertions: MUST abort immediately as `session_lost`, NOT burn 55h to 150 CU cap!
        assert res.status == "session_lost"
        assert elapsed_hours < 0.5  # Detected within ~15 min (2 failed polls), never 55h!
        assert res.cu_summary["exceeded"] is False
        # Wall clock capped at last_alive_mono (poll 2 = 300s), zero phantom CU!
        assert res.cu_summary["wall_s"] == pytest.approx(300.0, abs=1e-3)
        assert res.cu_summary["total_effective_cu"] < 1.0
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        assert any(a.code == "session_lost" for a in res.alerts)

        # Last GCS heartbeat MUST report `session_lost`, never fake `oof_running`!
        hb_doc = json.loads(bucket.blob(external_heartbeat_gcs_path(cfg.cohort_id)).download_as_text())
        assert hb_doc["stage"] == "session_lost"

        # Subsequent resume with fresh AuthGrant is NOT locked out by phantom CU (after 30-min cooldown)!
        clock.advance(1800.0)
        t_resume = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            clock=clock,
        )
        r_resume = R33ColabRunner(
            cfg, t_resume, gcs_bucket=bucket, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res2 = r_resume.run(auth_grant=_make_grant(cfg, "g-resume-2"), stage_items=stage_items, session_name="sv-ok-2")
        assert res2.status == "completed"

    def test_idle_45m_alert_still_fires_during_mac_offline_status_outage(self, tmp_path: Path) -> None:
        """F3: 45-min idle alert MUST NOT be skipped when status.json throws transient errors."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof")
        clock = FakeClock()

        # 10 consecutive polls (= 50 min) fail both status download AND list_sessions (Mac completely offline),
        # then Mac reconnects and sees completed.
        status_seq: list[dict[str, Any] | Exception] = [TransportError("mac_offline")] * 10 + [
            {"state": "completed", "completed_tasks": ["done"], "outbox_files": []}
        ]
        # Pre-create list_sessions returns [] once, then fails throughout the 10 offline polls
        # (10 per-poll checks + 9 error-streak liveness checks = 19 failures), then Poll 11 sees own session, then teardown [].
        list_seq: list[list[str] | Exception] = (
            [[]] + [TransportError("mac_offline")] * 19 + [["sv-offline-50m"], []]
        )
        transport = FakeColabTransport(
            status_seq=status_seq,
            list_sessions_seq=list_seq,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        received = []
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-offline-50m")
        assert res.status == "completed"
        assert any(a.code == "runner_idle_45m" for a in received)


class TestCuCapMonthlyBudgetAndCleanup:
    def test_monthly_250_cu_budget_blocks_new_session_before_colab_new_s2(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof", run_key="r33-202701-run2"
        )
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())

        # Seed prior January run that already burned 610 CU -> 610 + 600 (monthly_oof cap) = 1210 > 1200!
        prior_dir = cfg.runs_root / "r33-202701-run1"
        prior_dir.mkdir(parents=True, exist_ok=True)
        (prior_dir / "run.json").write_text(
            json.dumps({"stage": "monthly_oof", "created_at": "2027-01-05T00:00:00+00:00"}),
            encoding="utf-8",
        )
        (prior_dir / "session_state.json").write_text(
            json.dumps({"run_key": "r33-202701-run1", "cumulative_cu": 610.0}),
            encoding="utf-8",
        )

        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-over-budget")
        assert transport.new_calls == []
        assert any(a.code == "monthly_cu_budget_exceeded" for a in runner.alerts)

    def test_cu_cap_triggered_by_wall_clock_stops_vm_and_verifies_sessions_empty(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage_cu_cap_override=1.0
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            status_seq=[{"state": "running", "completed_tasks": ["t1"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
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
        assert [s for s, _ in transport.stop_calls] == ["sv-r33-cap-wall"]
        assert any(a.code == "cu_cap_exceeded" for a in res.alerts)

    def test_cu_cap_triggered_by_colab_usage_delta_stops_vm_immediately(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage_cu_cap_override=10.0
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2487.5, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2487.5, active_assignments=0),
            ],
            status_seq=[{"state": "running", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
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
        assert [s for s, _ in transport.stop_calls] == ["sv-r33-cap-usage"]

    def test_finally_cleanup_runs_on_probe_failure_and_raises_if_sessions_not_empty(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        t1 = FakeColabTransport(
            fail_probe=True, default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock
        )
        r1 = R33ColabRunner(cfg, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(RuntimeError, match="vm_env_probe_failed"):
            r1.run(auth_grant=_make_grant(cfg, "g1"), stage_items=stage_items, session_name="sv-probe-fail")
        assert [s for s, _ in t1.stop_calls] == ["sv-probe-fail"]
        assert t1.sessions_checks >= 1

        clock.advance(2400.0)
        t2 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            leave_session_alive_after_stop=True,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(SessionCleanupError):
            r2.run(auth_grant=_make_grant(cfg, "g2"), stage_items=stage_items, session_name="sv-stuck")
        # Card #924 CR r1 F3: retries `colab stop` up to `stop_max_attempts`, keeps `active_session`,
        # and marks `unconfirmed` so the next startup never clears ownership or opens a second VM.
        assert [s for s, _ in t2.stop_calls] == ["sv-stuck"] * cfg.stop_max_attempts
        stuck_state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert stuck_state["active_session"] is not None
        assert stuck_state["active_session"]["session_name"] == "sv-stuck"
        assert stuck_state["vm_verification_status"] == "unconfirmed"
        assert stuck_state["unconfirmed_vm"]["path"] == "teardown"

    def test_idle_alert_fires_after_45_minutes_without_task_progress(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof")
        clock = FakeClock()
        stalled = {"state": "running", "completed_tasks": ["w0:lgbm"], "outbox_files": []}
        done = {"state": "completed", "completed_tasks": ["w0:lgbm", "w0:tabm"], "outbox_files": []}
        status_seq = [stalled] * 11 + [done]

        received_alerts = []
        transport = FakeColabTransport(
            status_seq=status_seq,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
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


class TestMacOffline30MinReconnectVersionFreezeAndS3Retry:
    def test_mac_offline_30_min_transient_poll_errors_then_recovers_and_downloads(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        fold_bytes = b"fold-w0-produced-during-mac-offline"
        remote_outbox = "/content/r33_colab/outbox"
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
        # Session stays alive during Mac offline; list_sessions returns [] pre-create, fails throughout the
        # 6 offline polls (6 per-poll checks + 5 error-streak liveness checks = 11 failures), then sees own session, then [].
        list_seq: list[list[str] | Exception] = (
            [[]] + [TransportError("mac_offline")] * 11 + [["sv-offline-30m"], []]
        )
        transport = FakeColabTransport(
            status_seq=status_seq,
            list_sessions_seq=list_seq,
            remote_files={f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz": fold_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-offline-30m")
        assert res.status == "completed"
        assert sum(clock.sleeps) == pytest.approx(30 * 60.0, abs=1e-6)
        assert len(transport.new_calls) == 1
        assert (cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz").read_bytes() == fold_bytes

    def test_mac_process_restart_reconnect_after_30_min_offline(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        write_or_verify_run_json(
            cfg.run_dir,
            ImmutableRunRecord(
                run_key=cfg.run_key,
                cohort_id=cfg.cohort_id,
                run_mode=cfg.run_mode,
                stage=cfg.stage,
                gpu_type=cfg.gpu_type,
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
                        "remote_receipt_path": "/content/r33_colab/work/execution_receipt.json",
                        "authorized_at": started_iso,
                        "started_at_iso": started_iso,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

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
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            usage_seq=[ColabUsageSnapshot(remaining_cu=2498.5), ColabUsageSnapshot(remaining_cu=2498.5)],
            clock=clock,
        )
        t_reconn.active_sessions.append("sv-r33-live")

        runner = R33ColabRunner(
            cfg, t_reconn, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "completed"
        assert t_reconn.new_calls == []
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
            default_shim_sha256=cfg1.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r1 = R33ColabRunner(cfg1, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        res1 = r1.run(auth_grant=_make_grant(cfg1, "g1"), stage_items=stage_items, session_name="sv-1")
        assert res1.status == "failed"

        # Drift shim on resume (with a different valid shim tree matching new config.shim_sha256) -> run.json blocks!
        shim_root2, shim_sha2 = _make_frozen_shim_root(tmp_path, tag="v2_drifted")
        cfg_drifted = RunnerConfig(**{**cfg1.__dict__, "shim_source_root": shim_root2, "shim_sha256": shim_sha2})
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

    def test_s3_running_sha_mismatch_retries_next_poll_while_terminal_mismatch_fails_closed(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        # Running poll 1 sees overwritten file (sha mismatch -> skip, do NOT abort);
        # Completed poll 2 sees stable sha -> succeeds!
        final_bytes = b'{"ic": 0.05}'
        remote_outbox = "/content/r33_colab/outbox"
        t_retry = FakeColabTransport(
            status_seq=[
                {
                    "state": "running",
                    "completed_tasks": ["j1"],
                    "outbox_files": [{"path": "universal/ic_tracking.json", "sha256": "e" * 64}],
                },
                {
                    "state": "completed",
                    "completed_tasks": ["j1"],
                    "outbox_files": [{"path": "universal/ic_tracking.json", "sha256": sha256_bytes(final_bytes)}],
                },
            ],
            remote_files={f"{remote_outbox}/universal/ic_tracking.json": final_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r_retry = R33ColabRunner(
            cfg, t_retry, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = r_retry.run(auth_grant=_make_grant(cfg, "g-s3-ok"), stage_items=stage_items, session_name="sv-s3-ok")
        assert res.status == "completed"
        assert (cfg.outbox_dir / "universal/ic_tracking.json").read_bytes() == final_bytes

        # Terminal poll mismatch MUST still fail closed + stop VM (after 40-min global cooldown)!
        clock.advance(2400.0)
        t_bad = FakeColabTransport(
            status_seq=[
                {
                    "state": "completed",
                    "completed_tasks": ["w0"],
                    "outbox_files": [
                        {"path": "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz", "sha256": "e" * 64}
                    ],
                }
            ],
            remote_files={f"{remote_outbox}/walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz": b"tampered"},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r_bad = R33ColabRunner(
            cfg, t_bad, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(DownloadIntegrityError, match="outbox_download_sha256_mismatch"):
            r_bad.run(auth_grant=_make_grant(cfg, "g-bad-dl"), stage_items=stage_items, session_name="sv-bad-dl")
        assert [s for s, _ in t_bad.stop_calls] == ["sv-bad-dl"]
        assert not (cfg.outbox_dir / "walk_forward/oof_cohorts/r33-2026-12/w0/lightgbm.npz").exists()

    def test_tampered_stage_input_fails_closed_before_vm_creation(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        bad_stage = [
            StageItem(
                rel_path=stage_items[0].rel_path,
                local_path=stage_items[0].local_path,
                sha256="0" * 64,
                category="prep",
            ),
            *stage_items[1:],
        ]
        t1 = FakeColabTransport()
        r1 = R33ColabRunner(cfg, t1)
        with pytest.raises(StagingVerificationError, match="stage_input_sha256_mismatch"):
            r1.run(auth_grant=_make_grant(cfg, "g-bad-stage"), stage_items=bad_stage, session_name="sv-1")
        assert t1.new_calls == []

    def test_reconnect_reports_session_lost_when_vm_already_gone(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        write_or_verify_run_json(
            cfg.run_dir,
            ImmutableRunRecord(
                run_key=cfg.run_key,
                cohort_id=cfg.cohort_id,
                run_mode=cfg.run_mode,
                stage=cfg.stage,
                gpu_type=cfg.gpu_type,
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
        bucket = FakeBucket()
        transport = FakeColabTransport()
        runner = R33ColabRunner(cfg, transport, gcs_bucket=bucket)
        res = runner.reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "session_lost"
        assert res.sessions_verified_empty is True
        assert transport.new_calls == []
        hb_doc = json.loads(bucket.blob(external_heartbeat_gcs_path(cfg.cohort_id)).download_as_text())
        assert hb_doc["stage"] == "session_lost"


class TestDetachedLauncherScriptExecution:
    """Execute the actual rendered detached VM launcher locally (0 CU) to prove D3 scrub, S4 cache & hard wall kill."""

    def test_detached_launcher_scrubs_credentials_caches_sha_and_writes_status(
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
        launcher_src = _render_detached_launcher_script(
            remote_root=str(remote_root),
            run_key="r33-local-exec",
            cohort_id="c1",
            run_mode="oof",
            producer_source_sha="a" * 40,
            max_vm_wall_s=60,
            entrypoint=[sys.executable, str(child_script)],
        )
        # S4: verify (st_size, st_mtime_ns) SHA-256 cache is embedded in supervisor.
        assert "_sha_cache" in launcher_src
        assert "st_mtime_ns" in launcher_src

        launcher_py = tmp_path / "launch.py"
        launcher_py.write_text(launcher_src, encoding="utf-8")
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
                max_vm_wall_s=1,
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

    @pytest.mark.parametrize(
        "err_tag,expected_tokens",
        [
            (
                "challenger_failed_twice:w2:MASTER_RESID3:cuda oom",
                ("w2", "MASTER_RESID3", "cuda oom", "challenger_failed_twice"),
            ),
            (
                "core_model_failed_twice:w1:ALSTM:CUDA out of memory",
                ("w1", "ALSTM", "CUDA out of memory", "core_model_failed_twice"),
            ),
            (
                "fold_seal_failed:w3:FileNotFoundError:missing_timexer_weight",
                ("w3", "fold_seal_failed", "missing_timexer_weight"),
            ),
        ],
    )
    def test_cr_r4_detached_launcher_writes_oof_error_tail_to_status_json_and_propagates_to_mac_status(
        self,
        tmp_path: Path,
        err_tag: str,
        expected_tokens: tuple[str, ...],
    ) -> None:
        """CR r3->r4 Req 1(a): With a 3,000+ char stderr prefix before OofOrchestratorRunError,
        watchdog extracts the exact error tail into status.json and Mac monthly_direct status displays
        fold, model, and reason cleanly (while rc==0 sets error=None)."""
        remote_root = tmp_path / "vm_err_root"
        (remote_root / "code").mkdir(parents=True)
        child_script = remote_root / "code" / "fail_child.py"
        full_err = (
            f"OofOrchestratorRunError: oof_orchestrator_failed:status=failed:error={err_tag}:"
            "required_action=resume_oof_cohort_to_recompute_failed_fold"
        )
        child_script.write_text(
            "import sys\n"
            "sys.stderr.write('X' * 3500 + '\\nTraceback (most recent call last):\\n  line 761\\n')\n"
            f"sys.stderr.write({full_err!r} + '\\n')\n"
            "sys.stderr.flush()\n"
            "sys.exit(1)\n",
            encoding="utf-8",
        )
        launcher_py = tmp_path / "launch_fail.py"
        launcher_py.write_text(
            _render_detached_launcher_script(
                remote_root=str(remote_root),
                run_key="r33-err-tail-test",
                cohort_id="c1",
                run_mode="oof",
                producer_source_sha="a" * 40,
                max_vm_wall_s=30,
                entrypoint=[sys.executable, str(child_script)],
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
                if status_doc.get("state") == "failed":
                    break
            time.sleep(0.1)

        assert status_doc.get("state") == "failed"
        assert status_doc.get("exit_code") == 1
        err_val = str(status_doc.get("error") or "")
        assert err_val.startswith("OofOrchestratorRunError: ")
        assert len(err_val) <= 800
        for tok in expected_tokens:
            assert tok in err_val, f"Missing {tok!r} in VM status.json error={err_val!r}"

        # End-to-end Mac-side propagation: runner final_detail -> adapter status.json -> monthly_direct get_status()
        from scripts.r33_colab.monthly_direct.config import MonthlyDirectConfig
        from scripts.r33_colab.monthly_direct.state import run_dir_for, write_monthly_state
        from scripts.r33_colab.monthly_direct.supervisor import get_status
        from scripts.r33_colab.poller.c3_adapter import atomic_write_json_0600

        runs_root = tmp_path / "mac_runs"
        secrets_cfg = tmp_path / "secrets.json"
        secrets_cfg.write_text(
            json.dumps(
                {
                    "schema_version": "r33-monthly-direct-secrets-v1",
                    "gcs_models_bucket": "sentinel-test-bucket",
                    "discord_webhook_url": "https://discord.com/api/webhooks/123456/secret-token",
                    "colab_public_api_quota_project": "sentinel-quota-proj",
                }
            ),
            encoding="utf-8",
        )
        os.chmod(secrets_cfg, 0o600)
        cfg = MonthlyDirectConfig(
            repo_root=Path(__file__).resolve().parents[4],
            runs_root=runs_root,
            secrets_config_path=secrets_cfg,
            boot_attempts_ledger=tmp_path / "boot_ledger.jsonl",
        )
        run_key = "r33-err-tail-test"
        rdir = run_dir_for(runs_root, run_key)
        sess_dir = rdir / "poller_sessions" / "sess-err-1"
        sess_dir.mkdir(parents=True, exist_ok=True)
        # runner.py:11540 formula -> c3_worker status.json detail -> monthly_direct state/status
        mac_detail = status_doc.get("error") or f"remote_state=failed:rc={status_doc.get('exit_code')}"
        atomic_write_json_0600(
            sess_dir / "status.json",
            {
                "status": "failed",
                "c3_status": "failed",
                "detail": mac_detail,
                "alerts": [{"seq": 1, "code": "remote_failed", "message": mac_detail}],
            },
        )
        write_monthly_state(
            rdir,
            {
                "run_key": run_key,
                "cohort_id": "c1",
                "request_kind": "oof",
                "target": "formal",
                "phase": "failed",
                "active_session_id": "sess-err-1",
                "last_detail": mac_detail,
            },
        )
        mac_status = get_status(cfg, run_key=run_key, cohort_id="c1", kind="oof", pid_alive_fn=lambda _p: False)
        assert mac_status["ok"] is False
        assert mac_status["stage"] == "failed"
        joined_errors = " ".join(mac_status["errors"])
        for tok in expected_tokens:
            assert tok in joined_errors, f"Missing {tok!r} in Mac status errors={mac_status['errors']!r}"

        # Also verify fallback to adapter status.json detail when mstate.last_detail is empty
        write_monthly_state(
            rdir,
            {
                "run_key": run_key,
                "cohort_id": "c1",
                "request_kind": "oof",
                "target": "formal",
                "phase": "failed",
                "active_session_id": "sess-err-1",
                "last_detail": "",
            },
        )
        mac_status_fb = get_status(cfg, run_key=run_key, cohort_id="c1", kind="oof", pid_alive_fn=lambda _p: False)
        assert mac_status_fb["ok"] is False
        joined_fb = " ".join(mac_status_fb["errors"])
        for tok in expected_tokens:
            assert tok in joined_fb

    def test_cr_r4_detached_launcher_handles_missing_job_err_and_rc0_error_is_none(self, tmp_path: Path) -> None:
        """CR r3->r4 Req 1(b): If job.err is missing/unreadable on rc!=0, watchdog MUST NOT crash
        and MUST still write status.json with state='failed' and a clear error noting job.err unreadable;
        on rc==0, status.json has error=None."""
        # Part 1: job.err deleted before child exits with rc=2 -> watchdog stays alive & writes status.json
        remote_root = tmp_path / "vm_missing_err"
        (remote_root / "code").mkdir(parents=True)
        child_del = remote_root / "code" / "unlink_err_and_fail.py"
        err_file_path = str(remote_root / "work" / "job.err")
        child_del.write_text(
            "import os, sys\n"
            f"os.unlink({err_file_path!r})\n"
            "sys.exit(2)\n",
            encoding="utf-8",
        )
        launcher_py = tmp_path / "launch_missing_err.py"
        launcher_py.write_text(
            _render_detached_launcher_script(
                remote_root=str(remote_root),
                run_key="r33-missing-err-test",
                cohort_id="c1",
                run_mode="oof",
                producer_source_sha="a" * 40,
                max_vm_wall_s=30,
                entrypoint=[sys.executable, str(child_del)],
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
                if status_doc.get("state") == "failed":
                    break
            time.sleep(0.1)

        assert status_doc.get("state") == "failed"
        assert status_doc.get("exit_code") == 2
        err_val = str(status_doc.get("error") or "")
        assert "job.err unreadable" in err_val
        assert "FileNotFoundError" in err_val

        # Part 2: rc == 0 -> status.json has state='completed' and error is None
        remote_ok = tmp_path / "vm_ok_root"
        (remote_ok / "code").mkdir(parents=True)
        launcher_ok = tmp_path / "launch_ok.py"
        launcher_ok.write_text(
            _render_detached_launcher_script(
                remote_root=str(remote_ok),
                run_key="r33-ok-err-none",
                cohort_id="c1",
                run_mode="oof",
                producer_source_sha="a" * 40,
                max_vm_wall_s=30,
                entrypoint=[sys.executable, "-c", "import sys; sys.stderr.write('benign warning\\n'); sys.exit(0)"],
            ),
            encoding="utf-8",
        )
        subprocess.run([sys.executable, str(launcher_ok)], capture_output=True, text=True, check=True)
        ok_status_path = remote_ok / "work" / "status.json"
        deadline = time.monotonic() + 10.0
        ok_doc: dict[str, Any] = {}
        while time.monotonic() < deadline:
            if ok_status_path.is_file():
                ok_doc = json.loads(ok_status_path.read_text(encoding="utf-8"))
                if ok_doc.get("state") == "completed":
                    break
            time.sleep(0.1)

        assert ok_doc.get("state") == "completed"
        assert ok_doc.get("exit_code") == 0
        assert ok_doc.get("error") is None
        assert MAX_VM_WALL_S == 108_000
