"""Comprehensive offline test suite for Card #1042 (`python -m scripts.r33_colab.monthly_direct`).

Covers BOTH Phase 1 (preflight, prepare, start, supervise, status, auth, heartbeat, shadow/formal, OOF publish)
AND Phase 2 (full-fit publish), plus every binding requirement in SPEC.md and REVIEW.md (A1, B1-B8, C1-C3,
D1-D2, E1-E2, F1-F4).

Strictly 0 CU, 0 real Colab boots, 0 real GCS access, 0 Keychain popups, and forbids real sleep > 1.0s.
"""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
from typing import Any

import pytest

# Ensure repo root and ml-controller are importable.
REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from google.api_core.exceptions import PreconditionFailed

from scripts.r33_colab.monthly_direct import config as md_config_mod
from scripts.r33_colab.monthly_direct.auth import (
    AuthorizationValidationError,
    ConsumedGrantStore,
    GrantAlreadyConsumedError,
    load_and_validate_authorization,
)
from scripts.r33_colab.monthly_direct.cli import build_parser, main as cli_main
from scripts.r33_colab.monthly_direct.config import (
    AUTHORIZATION_SOURCE,
    MonthlyDirectConfig,
    MonthlyDirectError,
    REQUIRED_PUBLIC_API_MAX_RUNTIME_S,
    derive_shadow_prefix,
    redact_monthly_text,
)
from scripts.r33_colab.monthly_direct.heartbeat import MonthlyHeartbeatClient
from scripts.r33_colab.monthly_direct.preflight import (
    compute_monthly_cu_plan,
    load_and_verify_request,
    run_preflight,
)
from scripts.r33_colab.monthly_direct.prepare import run_prepare
from scripts.r33_colab.monthly_direct.publish import PublishVerificationError, run_publish
from scripts.r33_colab.monthly_direct.start import run_start
from scripts.r33_colab.monthly_direct.state import (
    monthly_state_path,
    publish_receipt_path,
    read_monthly_state,
    read_prepare_status,
    read_target_lock,
    run_dir_for,
    saved_inputs_dir,
    write_monthly_state,
    write_or_verify_target_lock,
)
from scripts.r33_colab.monthly_direct.supervisor import MonthlyDirectSupervisor, get_status
from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.poller.c3_adapter import (
    DetachedC3RunnerAdapter,
    atomic_write_json_0600,
    build_c3_session_name,
    cleanup_run_stage_inputs,
)
from scripts.r33_colab.poller.poller import (
    ExternalRequest,
    RunnerAlert,
    RunnerSessionResult,
    RunnerStatus,
    compute_request_sha256,
)
from scripts.r33_colab.runner.runner import (
    RunnerConfig,
    compute_shim_tree_sha256,
    extract_modal_image_id,
    select_oof_resume_artifacts,
)
from scripts.r33_colab.verify_publish.common import sha256_bytes
from scripts.r33_colab.verify_publish.publisher import (
    PublishConflictError,
    PublishReadbackMismatchError,
)
from scripts.r33_colab.verify_publish.tests.conftest import (
    PRODUCER_SHA as _CONFTEST_PRODUCER_SHA,
    build_full_fit_outbox_fixture,
    build_oof_outbox_fixture,
)

SENTINEL_BUCKET = "sentinel-monthly-direct-bucket-never-leak-7788"
SENTINEL_WEBHOOK = "https://discord.com/api/webhooks/123456789012345678/SecretWebhookTokenNeverLeakXYZ"
SENTINEL_PROJECT = "sentinel-gcp-project-99999"
SENTINEL_EMAIL = "operator-secret@example-corp.iam.gserviceaccount.com"
FIXED_NOW = datetime(2027, 1, 3, 2, 30, 0, tzinfo=timezone.utc)
LOCK_SHA = "a9057a1ab7976e93ae8e2b92e39b5ad3b7959c40d2f18074806d1e766c4d1628"
SHIM_SHA = compute_shim_tree_sha256(REPO_ROOT / "scripts" / "r33_colab" / "shim")
REAL_HEAD_SHA = subprocess.check_output(
    ["git", "-C", str(REPO_ROOT), "rev-parse", "HEAD"], text=True
).strip().lower()
PRODUCER_SHA = REAL_HEAD_SHA
REAL_MODAL_IMAGE_ID = extract_modal_image_id((REPO_ROOT / "ml-service" / "modal_app.py").read_text(encoding="utf-8"))
CODE_TAR_SHA = "d" * 64
RUNTIME_A100 = "colab-a100"


@pytest.fixture(autouse=True)
def _forbid_real_sleep_and_keychain(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Autouse safety guard: forbid real time.sleep(>1.0s), block Keychain, isolate formal consumed-grants dir."""
    monkeypatch.setenv("PYTHON_KEYRING_BACKEND", "keyring.backends.null.Keyring")
    monkeypatch.setattr(md_config_mod, "DEFAULT_CONSUMED_GRANTS_DIR", tmp_path / "formal_consumed_grants")
    orig_sleep = time.sleep

    def _safe_sleep(secs: float) -> None:
        if float(secs) > 1.0:
            raise AssertionError(f"Real time.sleep({secs}) > 1.0s forbidden in unit tests")
        orig_sleep(min(float(secs), 0.001))

    monkeypatch.setattr(time, "sleep", _safe_sleep)


# ---------------------------------------------------------------------------
# In-Memory Fake GCS Bucket & Store + Fake Discord + Fake Detached Adapter
# ---------------------------------------------------------------------------


class FakeGcsBlob:
    def __init__(self, bucket: FakeGcsBucket, name: str) -> None:
        self._bucket = bucket
        self.name = name

    def exists(self) -> bool:
        return self.name in self._bucket.objects

    def download_as_bytes(self) -> bytes:
        if self.name not in self._bucket.objects:
            raise FileNotFoundError(f"missing:{self.name}")
        if self.name in self._bucket.corrupt_readback_paths:
            return b"CORRUPTED_READBACK_BYTES"
        return self._bucket.objects[self.name]

    def download_as_text(self, encoding: str = "utf-8") -> str:
        return self.download_as_bytes().decode(encoding)

    def download_to_filename(self, filename: str) -> None:
        Path(filename).write_bytes(self.download_as_bytes())

    def upload_from_string(
        self,
        data: bytes | str,
        *,
        content_type: str | None = None,
        if_generation_match: int | None = None,
    ) -> None:
        raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
        self._bucket.write_calls.append(self.name)
        if self._bucket.fail_on_upload_call_index is not None:
            if len(self._bucket.write_calls) == self._bucket.fail_on_upload_call_index:
                raise ConnectionResetError("simulated_mid_upload_disconnect")
        if if_generation_match == 0 and self.name in self._bucket.objects:
            raise PreconditionFailed(f"412 object already exists: {self.name}")
        self._bucket.objects[self.name] = raw


class FakeGcsBucket:
    def __init__(self, name: str = SENTINEL_BUCKET) -> None:
        self.name = name
        self.objects: dict[str, bytes] = {}
        self.write_calls: list[str] = []
        self.fail_on_upload_call_index: int | None = None
        self.corrupt_readback_paths: set[str] = set()

    def blob(self, name: str) -> FakeGcsBlob:
        return FakeGcsBlob(self, name)

    def list_blobs(self, prefix: str = "") -> list[FakeGcsBlob]:
        return [self.blob(k) for k in sorted(self.objects) if k.startswith(prefix)]

    def put_json(self, path: str, payload: dict[str, Any]) -> None:
        self.objects[path] = json.dumps(payload, sort_keys=True).encode("utf-8")

    def put_bytes(self, path: str, raw: bytes) -> None:
        self.objects[path] = bytes(raw)


class FakeGcsStore:
    def __init__(self, bucket: FakeGcsBucket) -> None:
        self.bucket = bucket

    def list_paths(self, prefix: str) -> list[str]:
        return sorted(k for k in self.bucket.objects if k.startswith(prefix))

    def read_json(self, path: str) -> dict[str, Any] | None:
        raw = self.bucket.objects.get(path)
        if raw is None:
            return None
        return json.loads(raw.decode("utf-8"))

    def read_bytes(self, path: str) -> bytes | None:
        return self.bucket.objects.get(path)

    def download_to_path(self, path: str, dest: Path) -> bool:
        raw = self.bucket.objects.get(path)
        if raw is None:
            return False
        Path(dest).write_bytes(raw)
        return True

    def exists(self, path: str) -> bool:
        return path in self.bucket.objects

    def write_json(self, path: str, payload: dict[str, Any]) -> None:
        self.bucket.blob(path).upload_from_string(
            json.dumps(payload, sort_keys=True),
            content_type="application/json",
        )


class FakeDiscord:
    def __init__(self, *, fail_error: Exception | None = None) -> None:
        self.messages: list[str] = []
        self.fail_error = fail_error

    def send_message(self, content: str) -> None:
        if self.fail_error is not None:
            raise self.fail_error
        self.messages.append(content)


class FakeDetachedAdapter:
    """Fake DetachedC3RunnerAdapter recording boot/poll calls without launching real Colab VMs."""

    def __init__(
        self,
        config: Any,
        *,
        on_start: Any = None,
        poll_statuses: list[RunnerStatus] | None = None,
        lifecycle_events: list[str] | None = None,
    ) -> None:
        self.config = config
        self._on_start = on_start
        self._poll_statuses = list(poll_statuses or [])
        self._lifecycle_events = lifecycle_events
        self.start_calls: list[tuple[ExternalRequest, Any]] = []
        self.poll_calls: list[tuple[str, ExternalRequest]] = []

    def preflight_errors(self, request: ExternalRequest | None = None) -> list[str]:
        return []

    def start_session(self, request: ExternalRequest, grant: Any) -> RunnerSessionResult:
        if self._lifecycle_events is not None:
            self._lifecycle_events.append("adapter_start_session")
        self.start_calls.append((request, grant))
        sid = build_c3_session_name(request, grant)
        if callable(self._on_start):
            self._on_start(self.config, request, grant, sid)
        return RunnerSessionResult(session_id=sid, status="running", detail="fake_vm_started", cu_used=0.0)

    def poll_session(self, session_id: str, request: ExternalRequest) -> RunnerStatus:
        self.poll_calls.append((session_id, request))
        if self._poll_statuses:
            return self._poll_statuses.pop(0)
        return RunnerStatus(session_id=session_id, status="completed", detail="fake_vm_completed", cu_used=12.5)


# ---------------------------------------------------------------------------
# Environment / Fixture Builders
# ---------------------------------------------------------------------------


def _make_secure_file(path: Path, content: str | bytes, mode: int = 0o600) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(path.parent, 0o700)
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    os.chmod(path, mode)
    return path


def _make_populated_equiv_table(tmp_path: Path, models: list[str], lock_sha: str = LOCK_SHA) -> Path:
    row: dict[str, Any] = {m: "E" for m in models}
    row["evidence"] = "audits/r33-colab-a100-726/REPORT.md"
    table = {f"{lock_sha}|A100": row}
    p = tmp_path / "equiv_table_a100.json"
    p.write_text(json.dumps(table, sort_keys=True, indent=2), encoding="utf-8")
    return p


def _make_fake_repo_lock(tmp_path: Path, lock_sha_target: str | None = None) -> tuple[Path, str, Path]:
    """Create minimal lock receipt (with valid modal image_id) and use real repo_root with real lock file SHA."""
    lock_file = REPO_ROOT / "scripts" / "r33_colab" / "env" / "lock" / "modal_lock.txt"
    actual_lock_sha = hashlib.sha256(lock_file.read_bytes()).hexdigest()
    receipt_path = _make_secure_file(
        tmp_path / "outside" / "lock_receipt.json",
        json.dumps({"lock_sha256": actual_lock_sha, "image_id": REAL_MODAL_IMAGE_ID}),
        mode=0o600,
    )
    return REPO_ROOT, actual_lock_sha, receipt_path


def _make_base_env(
    tmp_path: Path,
    *,
    models_for_equiv: list[str] | None = None,
    use_real_empty_equiv_table: bool = False,
    sibling_runs_roots: tuple[Path, ...] = (),
    no_shadow_runs: bool | None = None,
    shadow_heartbeat_disabled: bool = False,
    public_api_max_runtime_s: int = REQUIRED_PUBLIC_API_MAX_RUNTIME_S,
    estimated_oof_cu: float = 282.0,
    target_is_shadow: bool = False,
    monkeypatch: pytest.MonkeyPatch | None = None,
) -> dict[str, Any]:
    outside = tmp_path / "outside"
    outside.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(outside, 0o700)

    repo_root, actual_lock_sha, lock_receipt_path = _make_fake_repo_lock(tmp_path)

    secrets_path = _make_secure_file(
        outside / "secrets.json",
        json.dumps(
            {
                "discord_webhook_url": SENTINEL_WEBHOOK,
                "gcs_models_bucket": SENTINEL_BUCKET,
                "colab_public_api_quota_project": SENTINEL_PROJECT,
            }
        ),
        mode=0o600,
    )
    ledger_dir = outside / "ledger"
    ledger_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(ledger_dir, 0o700)
    boot_ledger = _make_secure_file(ledger_dir / "boot_attempts.jsonl", "", mode=0o600)

    fake_colab = _make_secure_file(outside / "colab", "#!/bin/sh\nexit 0\n", mode=0o700)
    runs_root = outside / "runs_formal"
    runs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(runs_root, 0o700)

    equiv_path: Path | None = None
    populated_equiv: Path | None = None
    if not use_real_empty_equiv_table:
        from services.alpha_model_roster import R33_MODELS

        all_models = list(models_for_equiv or [*R33_MODELS, "ExtraTrees_MKT9", "LightGBM_NOETF"])
        populated_equiv = _make_populated_equiv_table(outside, all_models, lock_sha=actual_lock_sha)
        if target_is_shadow:
            equiv_path = populated_equiv
        elif monkeypatch is not None:
            monkeypatch.setattr(
                md_config_mod,
                "default_official_equivalence_table_path",
                lambda _repo_root, _p=populated_equiv: _p,
            )

    eff_no_shadow = (not sibling_runs_roots) if no_shadow_runs is None else bool(no_shadow_runs)

    config = MonthlyDirectConfig(
        repo_root=repo_root,
        runs_root=runs_root,
        secrets_config_path=secrets_path,
        boot_attempts_ledger=boot_ledger,
        consumed_grants_dir=(outside / "shadow_consumed_grants") if target_is_shadow else None,
        lock_receipt_path=lock_receipt_path,
        lock_sha256=actual_lock_sha,
        shim_sha256=SHIM_SHA,
        producer_source_sha=PRODUCER_SHA,
        colab_bin=str(fake_colab),
        equivalence_table_path=equiv_path,
        sibling_runs_roots=sibling_runs_roots,
        no_shadow_runs=eff_no_shadow,
        shadow_heartbeat_disabled=shadow_heartbeat_disabled,
        public_api_max_runtime_s=public_api_max_runtime_s,
        estimated_oof_cu=estimated_oof_cu,
        supervisor_poll_interval_s=0.0,
    )
    bucket = FakeGcsBucket(SENTINEL_BUCKET)
    gcs_store = FakeGcsStore(bucket)
    return {
        "outside": outside,
        "config": config,
        "bucket": bucket,
        "gcs_store": gcs_store,
        "lock_sha": actual_lock_sha,
        "secrets_path": secrets_path,
        "boot_ledger": boot_ledger,
        "fake_colab": fake_colab,
        "populated_equiv": populated_equiv,
    }


def _seed_fake_market_capture_objects(bucket: FakeGcsBucket, *, capture_id: str = "test-cap-20261204") -> dict[str, Any]:
    """Seed minimal synthetic market-conditioner capture files matching conftest prep_manifest."""
    raw_root = f"finlab/v4/backfill/{capture_id}/raw"
    price_root = f"{raw_root}/daily_price_full_vintage"
    chip_root = f"{raw_root}/chip_diversity_full_vintage"
    flow_root = f"{raw_root}/institutional_amount_summary_full_vintage"

    bucket.put_json(f"{price_root}/manifest.json", {"capture_id": capture_id, "checksums": {"close": "1" * 64}})
    bucket.put_bytes(f"{price_root}/close.parquet", b"PAR1-fake-close")
    bucket.put_json(
        f"{price_root}/training_calendar.json",
        {"capture_id": capture_id, "sources": [{"market": "TWSE", "month": "2026-12", "sha256": "a" * 64}]},
    )
    bucket.put_json(f"{price_root}/official_calendar/TWSE-2026-12.json", {"stat": "OK", "date": "20261201", "data": []})
    bucket.put_json(
        f"{price_root}/training_breadth.json",
        {"capture_id": capture_id, "sources": [{"date": "2026-12-04", "sha256": "b" * 64}]},
    )
    bucket.put_json(f"{price_root}/official_breadth/2026-12-04.json", {"stat": "OK", "date": "20261204", "tables": []})
    bucket.put_json(
        f"{price_root}/training_us_quotes.json",
        {"capture_id": capture_id, "sources": {k: {"sha256": "c" * 64} for k in ("sox", "gspc", "vix", "dxy")}},
    )
    for field in ("sox", "gspc", "vix", "dxy"):
        bucket.put_json(f"{price_root}/us_quotes/{field}.json", {"meta": {"symbol": field}})
    bucket.put_bytes("datasets/backtest_dataset/tw_market_us_features.parquet", b"PAR1-fake-us")
    bucket.put_json(f"{chip_root}/manifest.json", {"capture_id": capture_id, "checksums": {"foreign_net": "2" * 64}})
    bucket.put_bytes(f"{chip_root}/foreign_net.parquet", b"PAR1-fake-foreign")
    bucket.put_json(
        f"{price_root}/training_us_credit.json",
        {"capture_id": capture_id, "sources": {k: {"sha256": "d" * 64} for k in ("hyg", "iei")}},
    )
    for field in ("hyg", "iei"):
        bucket.put_json(f"{price_root}/us_credit/{field}.json", {"meta": {"symbol": field}})
    bucket.put_json(f"{flow_root}/manifest.json", {"capture_id": capture_id, "checksums": {"net_amount": "e" * 64}})
    bucket.put_bytes(f"{flow_root}/net_amount.parquet", b"PAR1-fake-net-amount")

    return {
        "price_capture": {
            "capture_id": capture_id,
            "capture_manifest_path": f"{price_root}/manifest.json",
            "checksums": {"close": "1" * 64},
        },
        "institutional_capture": {
            "capture_id": capture_id,
            "capture_manifest_path": f"{chip_root}/manifest.json",
            "checksums": {"foreign_net": "2" * 64},
        },
        "global_capture": {
            "capture_id": capture_id,
            "breadth_manifest_path": f"{price_root}/training_breadth.json",
            "us_component": {
                "gcs_uri": "gs://fake-bucket/datasets/backtest_dataset/tw_market_us_features.parquet",
                "content_checksum": "sha256:" + "3" * 64,
            },
        },
    }


def _seed_oof_gcs_request(
    bucket: FakeGcsBucket,
    fixture: dict[str, Any],
    *,
    created_at: str = "2027-01-03T02:00:00+00:00",
) -> tuple[str, str, str]:
    cohort_id = fixture["cohort_id"]
    oof_req = copy.deepcopy(fixture["oof_request"])
    oof_req["created_at"] = created_at
    oof_req["producer_source_sha"] = fixture["producer_sha"]
    oof_req["expected_rows_per_family"] = fixture["rows_per_fold"] * len(oof_req["windows"])
    oof_req.pop("request_sha256", None)
    req_sha = compute_request_sha256(oof_req)
    oof_req["request_sha256"] = req_sha

    req_path = f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json"
    bucket.put_json(req_path, oof_req)
    bucket.put_json(
        f"walk_forward/oof_cohorts/{cohort_id}/dispatch.json",
        {
            "status": "external_requested",
            "producer": "colab",
            "cohort_id": cohort_id,
            "request_path": req_path,
            "request_sha256": req_sha,
            "created_at": created_at,
        },
    )
    prep_prefix = oof_req["prep_gcs_prefix"]
    bucket.put_json(f"{prep_prefix}/prep/manifest.json", fixture["prep_manifest"])
    bucket.put_json(f"{prep_prefix}/prep/feature_names.json", ["f1", "f2"])
    bucket.put_json(f"{prep_prefix}/prep/symbol_market.json", {"2330": "LISTED", "2317": "LISTED"})
    seq_prefix = oof_req["sequence_gcs_prefix"]
    bucket.put_json(f"{seq_prefix}/prep/sequence_manifest.json", fixture["manifest"]["sequence_manifest"])
    bucket.put_bytes(f"{prep_prefix}/prep/batch_0.parquet", b"PAR1-fake-prep-0")
    bucket.put_bytes(f"{prep_prefix}/prep/batch_1.parquet", b"PAR1-fake-prep-1")
    bucket.put_bytes(f"{seq_prefix}/prep/batch_0.parquet", b"PAR1-fake-seq-0")
    bucket.put_bytes(f"{seq_prefix}/prep/batch_1.parquet", b"PAR1-fake-seq-1")
    _seed_fake_market_capture_objects(bucket)

    fixture["oof_request"] = oof_req
    fixture["oof_request_sha256"] = req_sha
    run_key = derive_run_key(cohort_id, "oof", req_sha)
    return req_path, req_sha, run_key


def _seed_full_fit_gcs_request(
    bucket: FakeGcsBucket,
    fixture: dict[str, Any],
    *,
    created_at: str = "2027-01-03T18:00:00+00:00",
) -> tuple[str, str, str]:
    cohort_id = fixture["cohort_id"]
    cutoff = fixture["cutoff_date"]
    run_id = fixture["run_id"]
    ff_req = copy.deepcopy(fixture["full_fit_request"])
    ff_req["created_at"] = created_at
    ff_prep_prefix = f"universal/prep/{cutoff}"
    ff_req.setdefault("prep_gcs_prefix", ff_prep_prefix)
    ff_req.pop("request_sha256", None)
    req_sha = compute_request_sha256(ff_req)
    ff_req["request_sha256"] = req_sha

    cap_meta = _seed_fake_market_capture_objects(bucket)
    bucket.put_json(
        f"{ff_prep_prefix}/prep/manifest.json",
        {
            "status": "ready",
            "business_date": cutoff,
            "producer_source_sha": fixture["producer_sha"],
            **cap_meta,
        },
    )
    bucket.put_json(f"{ff_prep_prefix}/prep/feature_names.json", ["f1", "f2"])
    bucket.put_json(f"{ff_prep_prefix}/prep/symbol_market.json", {"2330": "LISTED", "2317": "LISTED"})
    bucket.put_bytes(f"{ff_prep_prefix}/prep/batch_0.parquet", b"PAR1-fake-ff-prep-0")

    req_path = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.{run_id}.request.json"
    bucket.put_json(req_path, ff_req)
    bucket.put_json(
        f"walk_forward/oof_cohorts/{cohort_id}/full_fit/{cutoff}.json",
        {
            "status": "dispatched",
            "cohort_id": cohort_id,
            "run_id": run_id,
            "dispatch": {
                "orchestrator_result": {
                    "producer": "colab",
                    "request_path": req_path,
                    "request_sha256": req_sha,
                }
            },
        },
    )
    fixture["full_fit_request"] = ff_req
    fixture["full_fit_request_sha256"] = req_sha
    run_key = derive_run_key(cohort_id, "full_fit", req_sha)
    return req_path, req_sha, run_key


def _write_auth_file(
    path: Path,
    *,
    request_sha256: str,
    run_key: str,
    kind: str,
    cohort_id: str,
    mode: str = "start",
    target: str = "formal",
    cu_cap: float = 600.0,
    max_boot_attempts: int = 10,
    grant_id: str = "grant-20270103-abcdef1234",
    answered_at: str = "2027-01-03T02:15:00+00:00",
    recorded_by: str = "M1-c",
    question: str = "Confirm starting January monthly Colab A100 training?",
    answer: str = "Go ahead",
    overrides: dict[str, Any] | None = None,
    drop_fields: tuple[str, ...] = (),
) -> Path:
    doc: dict[str, Any] = {
        "request_sha256": request_sha256,
        "run_key": run_key,
        "kind": kind,
        "mode": mode,
        "target": target,
        "cohort_id": cohort_id,
        "cu_cap": cu_cap,
        "max_boot_attempts": max_boot_attempts,
        "grant_id": grant_id,
        "question": question,
        "answer": answer,
        "answered_at": answered_at,
        "recorded_by": recorded_by,
    }
    if overrides:
        doc.update(overrides)
    for k in drop_fields:
        doc.pop(k, None)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, sort_keys=True, indent=2), encoding="utf-8")
    return path


def _materialize_fake_vm_outputs(
    run_dir: Path,
    *,
    fixture_outbox: Path,
    vm_manifest: dict[str, Any],
    lock_sha: str,
    producer_sha: str = PRODUCER_SHA,
    elapsed_s: float = 5400.0,
    cumulative_cu: float = 17.65,
    include_stale_l4_vm_receipt: bool = True,
) -> None:
    """Simulate a completed C3 VM run: copy outbox, write vm_sha256_manifest.json, run.json, session_state.json."""
    dest_outbox = run_dir / "outbox"
    if dest_outbox.exists():
        shutil.rmtree(dest_outbox)
    shutil.copytree(fixture_outbox, dest_outbox)
    (run_dir / "vm_sha256_manifest.json").write_text(
        json.dumps(vm_manifest, sort_keys=True, indent=2),
        encoding="utf-8",
    )
    (run_dir / "run.json").write_text(
        json.dumps(
            {
                "lock_sha256": lock_sha,
                "code_tar_sha256": CODE_TAR_SHA,
                "shim_sha256": SHIM_SHA,
                "producer_source_sha": producer_sha,
                "elapsed_s": elapsed_s,
            },
            sort_keys=True,
            indent=2,
        ),
        encoding="utf-8",
    )
    (run_dir / "session_state.json").write_text(
        json.dumps(
            {
                "cumulative_cu": cumulative_cu,
                "total_elapsed_s": elapsed_s,
                "active_session": None,
                "unconfirmed_vm": None,
                "updated_at": FIXED_NOW.isoformat(),
            },
            sort_keys=True,
            indent=2,
        ),
        encoding="utf-8",
    )
    if include_stale_l4_vm_receipt:
        # F4 test: stale VM-side work/execution_receipt.json claiming colab-l4 MUST be ignored!
        work_dir = run_dir / "work"
        work_dir.mkdir(parents=True, exist_ok=True)
        (work_dir / "execution_receipt.json").write_text(
            json.dumps({"producer_runtime": "colab-l4", "gpu_type": "L4"}),
            encoding="utf-8",
        )


def _ok_adc() -> tuple[bool, str]:
    return True, "ok"


def _ok_colab() -> tuple[bool, str]:
    return True, "ok"


def _ok_pkgs() -> tuple[bool, list[str]]:
    return True, []


# ---------------------------------------------------------------------------
# 1. Complete OOF E2E (accepted by REAL ml-controller readers!)
# ---------------------------------------------------------------------------


def test_e2e_oof_full_chain_accepted_by_controller(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    config: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-tr60-te21"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fixture_oof",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0, 1),
    )
    req_path, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    # Step 1: Preflight (0 CU, 0 writes)
    pre = run_preflight(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre.ok, f"preflight failed: {pre.errors}"
    assert pre.request_sha256 == req_sha
    assert pre.run_key == run_key
    assert pre.effective_config["boot_backend"] == "public_api"
    assert pre.effective_config["gpu_type"] == "A100"
    assert pre.effective_config["public_api_max_runtime_s"] == 108000
    assert pre.effective_config["enforce_isolation"] is False
    assert pre.effective_config["public_api_watchdog_launchd"] is False
    assert pre.effective_config["public_api_watchdog_card_issue_number"] is None
    assert bucket.write_calls == []

    # Step 2: Prepare (0 CU, writes progress status & durable F1 copies)
    prep = run_prepare(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_fn=lambda: FIXED_NOW,
    )
    assert prep.ok
    assert prep.saved_request_path.is_file()
    assert prep.saved_prep_manifest_path is not None and prep.saved_prep_manifest_path.is_file()
    assert read_prepare_status(prep.run_dir)["stage"] == "prepared"
    assert bucket.write_calls == []

    # Step 3: Start dry-run (0 boots, 0 heartbeat writes, 0 grant consumed)
    auth_file = _write_auth_file(
        tmp_path / "auth_oof.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-oof-20270103-aa11bb22cc",
    )
    dry_res = run_start(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth_file,
        execute=False,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert dry_res.ok and dry_res.dry_run
    assert dry_res.authorized_at is None
    assert bucket.write_calls == []

    # Step 4: Start --execute with fake VM + strict ordering check (E2 + C1 + B6)
    events: list[str] = []
    discord = FakeDiscord()
    adapters: list[FakeDetachedAdapter] = []

    def _on_start(acfg: Any, req: ExternalRequest, grant: Any, sid: str) -> None:
        # Verify B1, B4, B5, F4 config handed to adapter!
        assert acfg.enforce_isolation is False
        assert acfg.expected_user is None
        assert acfg.keychain_path is None
        assert acfg.boot_backend == "public_api"
        assert acfg.gpu_type == "A100"
        assert acfg.public_api_max_runtime_s == 108000
        assert acfg.extra_runner_config["public_api_watchdog_enabled"] is True
        assert acfg.extra_runner_config["public_api_watchdog_launchd"] is False
        assert acfg.extra_runner_config["public_api_watchdog_require_launchagent_ready"] is False
        assert acfg.extra_runner_config["public_api_watchdog_card_issue_number"] is None
        assert acfg.extra_runner_config["producer_runtime"] == "colab-a100"

        # Simulate worker finishing & cleaning up stage/inputs (F1 test!)
        rdir = run_dir_for(config.runs_root, req.run_key)
        _materialize_fake_vm_outputs(
            rdir,
            fixture_outbox=fixture["outbox_dir"],
            vm_manifest=fixture["vm_manifest"],
            lock_sha=env["lock_sha"],
            include_stale_l4_vm_receipt=True,
        )
        cleanup_run_stage_inputs(config.runs_root, req.run_key)
        assert not (rdir / "stage" / "inputs").exists()

    def _adapter_factory(acfg: Any, **kwargs: Any) -> FakeDetachedAdapter:
        ad = FakeDetachedAdapter(acfg, on_start=_on_start, lifecycle_events=events)
        adapters.append(ad)
        return ad

    start_res = run_start(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth_file,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=_adapter_factory,
        supervisor_spawner=lambda *a, **kw: (999991, "fake-start"),
        discord_notifier=discord,
        lifecycle_events=events,
    )
    assert start_res.ok and not start_res.dry_run
    assert len(adapters) == 1 and len(adapters[0].start_calls) == 1
    # Strict E2 + C1 + B6 + SA Ruling #2 two-phase grant ordering:
    # reserve -> heartbeat authorized_at -> starting (with session_id) -> commit grant_consumed -> spawn!
    assert events.index("grant_reserved") < events.index("heartbeat_authorized_written_and_verified")
    assert events.index("heartbeat_authorized_written_and_verified") < events.index("state_starting_written")
    assert events.index("state_starting_written") < events.index("grant_consumed")
    assert events.index("grant_consumed") < events.index("adapter_start_session")

    hb_path = f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json"
    hb_doc = gcs_store.read_json(hb_path)
    assert hb_doc is not None
    assert hb_doc["authorized_at"] == FIXED_NOW.isoformat()
    assert hb_doc["gpu_type"] == "A100"

    # Step 5: Supervise (reconnect-only, writes completed heartbeat + Discord notice)
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")
    hb_client = MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW + timedelta(hours=2))
    sup = MonthlyDirectSupervisor(
        config,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=adapters[0],  # type: ignore[arg-type]
        heartbeat_client=hb_client,
        discord_notifier=discord,
        now_fn=lambda: FIXED_NOW + timedelta(hours=2),
    )
    cycles = sup.run_loop(poll_interval_s=0.0, max_cycles=2)
    assert len(cycles) == 1 and cycles[0].status == "completed"
    assert len(adapters[0].start_calls) == 1  # ZERO extra boots!

    # Step 6: Status (read-only)
    st = get_status(
        config,
        run_key=run_key,
        now_utc=FIXED_NOW + timedelta(hours=2),
        pid_alive_fn=lambda _p: False,
    )
    assert st["ok"] is True
    assert st["stage"] == "completed"
    assert st["clock_36h"]["remaining_hours"] == 34.0
    assert st["recovered"]["recovered_model_windows"] == st["recovered"]["expected_model_windows"]

    # Step 7: Publish (verify-only first, then --upload)
    pub_dry = run_publish(
        config,
        run_key=run_key,
        upload=False,
        gcs_store=gcs_store,
        now_fn=lambda: FIXED_NOW + timedelta(hours=2),
    )
    assert pub_dry.ok and pub_dry.dry_run
    assert pub_dry.gpu_type == "A100"
    assert pub_dry.producer_runtime == "colab-a100"
    assert pub_dry.authorization_source == AUTHORIZATION_SOURCE
    assert pub_dry.receipt_path.is_file()

    pub_live = run_publish(
        config,
        run_key=run_key,
        upload=True,
        gcs_store=gcs_store,
        bucket=bucket,
        discord_notifier=discord,
        now_fn=lambda: FIXED_NOW + timedelta(hours=2),
    )
    assert pub_live.ok and not pub_live.dry_run
    # Commit object (manifest.json) MUST be strictly LAST, and every object read back!
    assert pub_live.publish_result.final_commit_target == f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    assert pub_live.publish_result.uploaded_targets[-1] == pub_live.publish_result.final_commit_target
    assert pub_live.publish_result.verified_readback_targets == pub_live.publish_result.planned_targets

    # Verify receipt provenance & zero secrets leaked!
    receipt_gcs = gcs_store.read_json(f"walk_forward/oof_cohorts/{cohort_id}/execution_receipt.json")
    assert receipt_gcs is not None
    assert receipt_gcs["authorization_source"] == "wei_chat_recorded_by_m1c"
    assert receipt_gcs["gpu_type"] == "A100"
    assert receipt_gcs["producer_runtime"] == "colab-a100"
    assert "totp" not in json.dumps(receipt_gcs).lower()
    for secret_str in (SENTINEL_BUCKET, SENTINEL_WEBHOOK, SENTINEL_PROJECT):
        assert secret_str not in json.dumps(receipt_gcs)
        for msg in discord.messages:
            assert secret_str not in msg

    # Step 8: REAL ml-controller readers ACCEPT published OOF cohort!
    from scripts.r33_colab.verify_publish.common import scoped_source_sha
    from services.active8_oof_cohort_materializer import (
        load_oof_prediction_rows,
        load_verified_oof_manifest,
    )
    from services.r33_monthly_lifecycle import evaluate_cross_env_full_fit_guard

    with scoped_source_sha(PRODUCER_SHA):
        manifest_loaded, _ = load_verified_oof_manifest(
            f"walk_forward/oof_cohorts/{cohort_id}/manifest.json",
            bucket=bucket,
            require_formal_lineage=True,
            expected_producer_source_sha=PRODUCER_SHA,
        )
    assert manifest_loaded["producer"] == "colab"
    assert manifest_loaded["status"] == "ready"
    oof_rows = load_oof_prediction_rows(manifest_loaded, bucket=bucket)
    assert len(oof_rows) > 0
    guard_res = evaluate_cross_env_full_fit_guard(
        roster=list(manifest_loaded["model_set"]),
        execution_receipt=receipt_gcs,
        manifest=manifest_loaded,
        oof_producer="colab",
        full_fit_producer="colab",
        full_fit_gpu_type="A100",
        full_fit_lock_sha256=env["lock_sha"],
        equivalence_table_path=env["populated_equiv"],
    )
    assert guard_res["allowed"] is True, f"controller cross-env guard rejected: {guard_res}"


# ---------------------------------------------------------------------------
# 2. Complete Full-Fit E2E (Phase 2 — accepted by REAL ml-controller readers!)
# ---------------------------------------------------------------------------


def test_e2e_full_fit_full_chain_accepted_by_controller(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    ff_models = ("LightGBM", "ExtraTrees", "TabM", "TimeXer", "ExtraTrees_MKT9")
    env = _make_base_env(tmp_path, models_for_equiv=list(ff_models), monkeypatch=monkeypatch)
    config: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-tr60-te21"
    fixture = build_full_fit_outbox_fixture(
        tmp_path / "fixture_ff",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        release_models=ff_models,
    )
    _, req_sha, run_key = _seed_full_fit_gcs_request(bucket, fixture)
    now_ff = datetime(2027, 1, 3, 18, 30, 0, tzinfo=timezone.utc)

    pre = run_preflight(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="full_fit",
        target="formal",
        now_utc=now_ff,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre.ok, f"full_fit preflight failed: {pre.errors}"

    auth_file = _write_auth_file(
        tmp_path / "auth_ff.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="full_fit",
        cohort_id=cohort_id,
        cu_cap=200.0,
        grant_id="grant-ff-20270103-ff11ee22dd",
        answered_at="2027-01-03T18:10:00+00:00",
    )
    discord = FakeDiscord()

    def _on_start(acfg: Any, req: ExternalRequest, grant: Any, sid: str) -> None:
        rdir = run_dir_for(config.runs_root, req.run_key)
        _materialize_fake_vm_outputs(
            rdir,
            fixture_outbox=fixture["outbox_dir"],
            vm_manifest=fixture["vm_manifest"],
            lock_sha=env["lock_sha"],
            elapsed_s=1800.0,
            cumulative_cu=6.1,
        )

    start_res = run_start(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="full_fit",
        authorization_file=auth_file,
        execute=True,
        now_fn=lambda: now_ff,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=_on_start),
        supervisor_spawner=lambda *a, **kw: (999992, "fake-start"),
        discord_notifier=discord,
    )
    assert start_res.ok

    pub_live = run_publish(
        config,
        run_key=run_key,
        upload=True,
        gcs_store=gcs_store,
        bucket=bucket,
        discord_notifier=discord,
        now_fn=lambda: now_ff + timedelta(hours=1),
    )
    assert pub_live.ok and not pub_live.dry_run
    assert pub_live.kind == "full_fit"
    assert pub_live.publish_result.final_commit_target == fixture["terminal_rel_path"]
    assert pub_live.publish_result.uploaded_targets[-1] == fixture["terminal_rel_path"]
    assert pub_live.publish_result.verified_readback_targets == pub_live.publish_result.planned_targets

    # REAL ml-controller full-fit readers ACCEPT published artifacts!
    from services.r33_monthly_lifecycle import (
        artifacts_missing_pit_binding,
        verify_full_fit_execution_receipt_before_seal,
    )

    seal_res = verify_full_fit_execution_receipt_before_seal(
        bucket=bucket,
        cohort_id=cohort_id,
        knowledge_cutoff_date=fixture["cutoff_date"],
        run_id=fixture["run_id"],
        expected_gpu_type="A100",
        expected_lock_sha256=env["lock_sha"],
    )
    assert seal_res["allowed"] is True, f"controller full-fit seal guard rejected: {seal_res}"

    terminal_gcs = gcs_store.read_json(fixture["terminal_rel_path"])
    assert terminal_gcs is not None and terminal_gcs["status"] == "completed"
    receipt_gcs = gcs_store.read_json(fixture["execution_receipt_rel_path"])
    assert receipt_gcs is not None
    assert receipt_gcs["authorization_source"] == AUTHORIZATION_SOURCE
    assert receipt_gcs["gpu_type"] == "A100"
    assert receipt_gcs["producer_runtime"] == "colab-a100"

    pit_cert = fixture["full_fit_request"]["pit_certification"]
    registry_map = {
        "artifacts": {
            m: {"metadata_path": f"models/candidates/v-r33-{fixture['cutoff_date']}/{m}.metadata.json"}
            for m in ff_models
        }
    }
    missing_pit = artifacts_missing_pit_binding(
        bucket,
        registry_map,
        receipt_sha256=pit_cert["receipt_sha256"],
        contract_version=pit_cert["receipt"]["contract_version"],
    )
    assert missing_pit == []


# ---------------------------------------------------------------------------
# 3. Authorization File 6+ Rejection Cases (ALL 0 boots!)
# ---------------------------------------------------------------------------


def test_authorization_6_way_rejection_zero_boots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    config: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-auth"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    boot_counter = {"count": 0}

    def _counting_adapter(acfg: Any, **kw: Any) -> FakeDetachedAdapter:
        def _inc(*a: Any) -> None:
            boot_counter["count"] += 1

        return FakeDetachedAdapter(acfg, on_start=_inc)

    def _try_start(auth_path: Path | None) -> None:
        run_start(
            config,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_path,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=_counting_adapter,
            supervisor_spawner=lambda *a, **kw: (999990, "s"),
            discord_notifier=FakeDiscord(),
        )

    # 1. Missing file (None & non-existent path)
    with pytest.raises(AuthorizationValidationError, match="authorization_file_missing"):
        _try_start(None)
    with pytest.raises(AuthorizationValidationError, match="authorization_file_not_found"):
        _try_start(tmp_path / "does_not_exist.json")

    # 2. Mismatched request_sha256
    f_bad_sha = _write_auth_file(
        tmp_path / "bad_sha.json",
        request_sha256="9" * 64,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-badsha-1111222233",
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_request_sha256_mismatch"):
        _try_start(f_bad_sha)

    # 3. Mismatched kind
    f_bad_kind = _write_auth_file(
        tmp_path / "bad_kind.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="full_fit",
        cohort_id=cohort_id,
        grant_id="grant-badkind-1111222244",
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_kind_mismatch"):
        _try_start(f_bad_kind)

    # 4. Expired (>24h), future, pre-request, and naive timestamp
    f_expired = _write_auth_file(
        tmp_path / "expired.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-exp-1111222255",
        answered_at=(FIXED_NOW - timedelta(hours=25)).isoformat(),
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_expired"):
        _try_start(f_expired)

    f_future = _write_auth_file(
        tmp_path / "future.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-fut-1111222266",
        answered_at=(FIXED_NOW + timedelta(minutes=5)).isoformat(),
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_answered_at_in_future"):
        _try_start(f_future)

    f_pre_req = _write_auth_file(
        tmp_path / "pre_req.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-pre-1111222277",
        answered_at="2027-01-03T01:59:00+00:00",  # before request created_at 02:00:00
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_answered_before_request"):
        _try_start(f_pre_req)

    f_naive = _write_auth_file(
        tmp_path / "naive.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-naive-1111222288",
        answered_at="2027-01-03T02:15:00",
    )
    with pytest.raises(AuthorizationValidationError, match="answered_at_missing_timezone"):
        _try_start(f_naive)

    # 5. Missing field & wrong recorded_by
    f_missing = _write_auth_file(
        tmp_path / "missing.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-miss-1111222299",
        drop_fields=("answer",),
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_missing_fields"):
        _try_start(f_missing)

    f_wrong_rec = _write_auth_file(
        tmp_path / "wrong_rec.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-rec-1111222200",
        recorded_by="Wei",
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_recorded_by_invalid"):
        _try_start(f_wrong_rec)

    assert boot_counter["count"] == 0

    # 6. Already-used grant (same file, renamed copy, AND colliding last-10 alnum!)
    f_valid = _write_auth_file(
        tmp_path / "valid_once.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-once-9988776655",
    )
    _try_start(f_valid)
    assert boot_counter["count"] == 1

    # Clear active supervisor pid so only consumed-grant check fires.
    rdir = run_dir_for(config.runs_root, run_key)
    st = read_monthly_state(rdir)
    assert st is not None
    st["supervisor_pid"] = None
    write_monthly_state(rdir, st)

    # Same file -> blocked
    with pytest.raises(GrantAlreadyConsumedError):
        _try_start(f_valid)

    # Renamed copy -> blocked (content_sha256 + grant_id lock!)
    renamed_copy = tmp_path / "renamed_valid_once.json"
    shutil.copy2(f_valid, renamed_copy)
    with pytest.raises(GrantAlreadyConsumedError):
        _try_start(renamed_copy)

    # Different grant_id with same last 10 alnum -> blocked (E2 tail10 uniqueness!)
    f_tail_collision = _write_auth_file(
        tmp_path / "tail_collision.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="other-prefix-9988776655",
    )
    with pytest.raises(GrantAlreadyConsumedError, match="grant_tail10"):
        _try_start(f_tail_collision)

    assert boot_counter["count"] == 1


# ---------------------------------------------------------------------------
# 4. Missing Model, Missing Window, Mid-Upload Disconnect + Idempotent Retry,
#    Existing Conflict, & Post-Upload Readback SHA Mismatch (F1-F3)
# ---------------------------------------------------------------------------


def test_missing_model_missing_window_and_upload_resilience(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    config: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-pub"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_pub",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0, 1),
    )
    req_path, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    run_prepare(config, gcs_store=gcs_store, cohort_id=cohort_id, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    rdir = run_dir_for(config.runs_root, run_key)
    _materialize_fake_vm_outputs(
        rdir,
        fixture_outbox=fixture["outbox_dir"],
        vm_manifest=fixture["vm_manifest"],
        lock_sha=env["lock_sha"],
    )

    # Case A: Missing 1 model -> lists exact missing model@window, 0 uploads!
    target_npz = rdir / "outbox" / f"walk_forward/oof_cohorts/{cohort_id}/folds/w1/LightGBM.npz"
    saved_npz_bytes = target_npz.read_bytes()
    target_npz.unlink()
    with pytest.raises(PublishVerificationError) as exc_model:
        run_publish(config, run_key=run_key, upload=True, gcs_store=gcs_store, bucket=bucket, discord_notifier=FakeDiscord())
    assert "LightGBM@w1" in str(exc_model.value)
    assert bucket.write_calls == []
    target_npz.write_bytes(saved_npz_bytes)

    # Case B: Missing 1 window -> lists exact missing window w1, 0 uploads!
    man_file = rdir / "outbox" / f"walk_forward/oof_cohorts/{cohort_id}/manifest.json"
    saved_man_bytes = man_file.read_bytes()
    man_doc = json.loads(saved_man_bytes.decode("utf-8"))
    man_doc["windows"] = [w for w in man_doc["windows"] if w["window_id"] != 1]
    man_file.write_text(json.dumps(man_doc, sort_keys=True), encoding="utf-8")
    with pytest.raises(PublishVerificationError) as exc_win:
        run_publish(config, run_key=run_key, upload=True, gcs_store=gcs_store, bucket=bucket, discord_notifier=FakeDiscord())
    assert "w1" in str(exc_win.value)
    assert bucket.write_calls == []
    man_file.write_bytes(saved_man_bytes)

    # Case C: F1 fallback — delete saved request.json; publish recovers it from GCS + SHA check!
    (saved_inputs_dir(rdir) / "request.json").unlink()

    # Case D: Mid-upload disconnect + idempotent retry (F2 fixed receipt bytes, 0 extra boots!)
    bucket.fail_on_upload_call_index = 4
    with pytest.raises(Exception, match="gcs_upload_failed"):
        run_publish(
            config,
            run_key=run_key,
            upload=True,
            gcs_store=gcs_store,
            bucket=bucket,
            discord_notifier=FakeDiscord(),
        )
    assert publish_receipt_path(rdir).is_file()
    first_receipt_bytes = publish_receipt_path(rdir).read_bytes()
    assert f"walk_forward/oof_cohorts/{cohort_id}/manifest.json" not in bucket.objects

    # Retry with disconnect cleared -> skips already-uploaded identical objects, identical receipt bytes!
    bucket.fail_on_upload_call_index = None
    pub_retry = run_publish(
        config,
        run_key=run_key,
        upload=True,
        gcs_store=gcs_store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
    )
    assert pub_retry.ok
    assert len(pub_retry.publish_result.skipped_identical_targets) >= 3
    assert publish_receipt_path(rdir).read_bytes() == first_receipt_bytes
    assert f"walk_forward/oof_cohorts/{cohort_id}/manifest.json" in bucket.objects

    # Case E: Existing object with DIFFERENT content -> fails closed (NEVER overwrites!)
    conflict_bucket = FakeGcsBucket(SENTINEL_BUCKET)
    conflict_bucket.objects = dict(bucket.objects)
    tampered_path = f"walk_forward/oof_cohorts/{cohort_id}/folds/w0/LightGBM.npz"
    conflict_bucket.put_bytes(tampered_path, b"DIFFERENT_REMOTE_CONTENT")
    with pytest.raises(PublishConflictError, match="gcs_write_once_sha256_conflict"):
        run_publish(
            config,
            run_key=run_key,
            upload=True,
            gcs_store=gcs_store,
            bucket=conflict_bucket,
            discord_notifier=FakeDiscord(),
        )
    assert conflict_bucket.objects[tampered_path] == b"DIFFERENT_REMOTE_CONTENT"

    # Case F: Post-upload readback SHA mismatch (F3) halts BEFORE uploading manifest.json!
    corrupt_bucket = FakeGcsBucket(SENTINEL_BUCKET)
    corrupt_bucket.corrupt_readback_paths.add(tampered_path)
    with pytest.raises(PublishReadbackMismatchError, match="gcs_post_upload_readback_sha256_mismatch"):
        run_publish(
            config,
            run_key=run_key,
            upload=True,
            gcs_store=gcs_store,
            bucket=corrupt_bucket,
            discord_notifier=FakeDiscord(),
        )
    assert f"walk_forward/oof_cohorts/{cohort_id}/manifest.json" not in corrupt_bucket.objects


# ---------------------------------------------------------------------------
# 5. Post-Boot Failure -> Resume with NEW Auth File (Skips Completed Windows!)
# ---------------------------------------------------------------------------


def test_post_boot_failure_then_resume_skips_recovered_windows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    config: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-resume"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_res",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0, 1),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    # First run: starts, recovers window 0 only, then fails post-boot env-check / disconnects.
    auth1 = _write_auth_file(
        tmp_path / "auth_start.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="start",
        cohort_id=cohort_id,
        grant_id="grant-start-1122334455",
    )
    rdir = run_dir_for(config.runs_root, run_key)

    def _on_start_partial(acfg: Any, req: ExternalRequest, grant: Any, sid: str) -> None:
        # Simulate C3 recovering window 0 artifacts (universal/oof/<cohort>/w0/<slug>.npz) while w1 is missing.
        from scripts.r33_colab.runner.runner import model_slug

        w0_oof_dir = rdir / "outbox" / "universal" / "oof" / cohort_id / "w0"
        w0_oof_dir.mkdir(parents=True, exist_ok=True)
        for m in (*fixture["oof_request"]["models"], *fixture["oof_request"]["challenger_models"]):
            (w0_oof_dir / f"{model_slug(m)}.npz").write_bytes(b"NPZ-recovered-w0")

    ad1 = FakeDetachedAdapter(
        config.build_c3_adapter_config(target="formal"),
        on_start=_on_start_partial,
        poll_statuses=[RunnerStatus(session_id="s1", status="interrupted", detail="env_check_failed_after_boot", cu_used=4.2)],
    )
    res1 = run_start(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth1,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda *a, **kw: ad1,
        supervisor_spawner=lambda *a, **kw: (None, None),
        discord_notifier=FakeDiscord(),
    )
    assert res1.ok

    # Supervisor marks interrupted (does NOT mark request un-resumable!).
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")
    sup1 = MonthlyDirectSupervisor(
        config,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=ad1,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW + timedelta(minutes=10)),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW + timedelta(minutes=10),
    )
    c1 = sup1.run_loop(poll_interval_s=0.0, max_cycles=1)
    assert c1[0].status == "interrupted"

    # Verify C3 resume planner recognizes window 0 as already complete -> skips recomputing w0!
    resume_plan = select_oof_resume_artifacts(
        rdir / "outbox",
        cohort_id=cohort_id,
        required_families=loaded.family_models,
        required_challengers=loaded.challenger_models,
        window_ids=(0, 1),
        require_recovery_evidence=False,
        repo_root=REPO_ROOT,
    )
    assert resume_plan.complete_windows == (0,)
    assert resume_plan.missing_windows == (1,)

    # Resume with NEW auth file (mode=resume) succeeds and completes window 1!
    auth2 = _write_auth_file(
        tmp_path / "auth_resume.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="resume",
        cohort_id=cohort_id,
        grant_id="grant-resume-5566778899",
        answered_at=(FIXED_NOW + timedelta(minutes=15)).isoformat(),
    )
    resumed_grants: list[Any] = []

    def _on_resume(acfg: Any, req: ExternalRequest, grant: Any, sid: str) -> None:
        resumed_grants.append(grant)
        _materialize_fake_vm_outputs(
            rdir,
            fixture_outbox=fixture["outbox_dir"],
            vm_manifest=fixture["vm_manifest"],
            lock_sha=env["lock_sha"],
        )

    res2 = run_start(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth2,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=20),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=_on_resume),
        supervisor_spawner=lambda *a, **kw: (None, None),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok and res2.mode == "resume"
    assert len(resumed_grants) == 1 and resumed_grants[0].action == "resume"


# ---------------------------------------------------------------------------
# 6. Kill Main CLI Mid-Run -> status Sees Running, supervise Reconnects, NO 2nd VM
# ---------------------------------------------------------------------------


def test_kill_main_cli_status_running_supervise_reconnects_no_second_vm(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    config: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-alive"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_alive",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    auth1 = _write_auth_file(
        tmp_path / "auth_alive1.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-alive-1010101010",
    )
    rdir = run_dir_for(config.runs_root, run_key)
    live_pids = {77001, 77002, 77003}  # supervisor, worker, watchdog

    def _on_start_alive(acfg: Any, req: ExternalRequest, grant: Any, sid: str) -> None:
        # Write running adapter status + armed watchdog state.
        sp = rdir / "poller_sessions" / sid / "status.json"
        atomic_write_json_0600(
            sp,
            {
                "status": "running",
                "pid": 77002,
                "pid_started_at": "boot-t1",
                "cu_used": 3.5,
                "updated_at": FIXED_NOW.isoformat(),
            },
        )
        wd_state = rdir / "public_api_watchdog_state.json"
        wd_state.write_text(json.dumps({"detached_pid": 77003, "disarmed": False}), encoding="utf-8")
        (rdir / "session_state.json").write_text(
            json.dumps(
                {
                    "cumulative_cu": 3.5,
                    "active_session": {
                        "session_name": sid,
                        "watchdog_state_path": str(wd_state),
                    },
                }
            ),
            encoding="utf-8",
        )

    ad = FakeDetachedAdapter(
        config.build_c3_adapter_config(target="formal"),
        on_start=_on_start_alive,
        poll_statuses=[RunnerStatus(session_id="s-alive", status="running", detail="still_running", cu_used=5.0)],
    )
    run_start(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth1,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda *a, **kw: ad,
        supervisor_spawner=lambda *a, **kw: (77001, "boot-t1"),
        discord_notifier=FakeDiscord(),
    )

    # Simulate main CLI dying & supervisor dying, while worker + watchdog remain alive!
    # CR r2 必修 3 / SA Ruling #4: worker alive + supervisor dead MUST report running_without_supervisor!
    live_pids.discard(77001)
    st = get_status(
        config,
        run_key=run_key,
        now_utc=FIXED_NOW + timedelta(minutes=30),
        pid_alive_fn=lambda pid: pid in live_pids,
        pid_start_time_fn=lambda _pid: "boot-t1",
    )
    assert st["ok"] is False
    assert st["stage"] == "running_without_supervisor"
    assert st["status"] == "running_without_supervisor"
    assert st["status_zh"] == "在跑，沒有看守"
    assert "supervise" in str(st["recovery_command"] or "")
    assert st["processes"]["supervisor"]["alive"] is False
    assert st["processes"]["worker"]["alive"] is True
    assert st["processes"]["watchdog"]["alive"] is True

    # Attempting to start a 2nd VM with a fresh auth file MUST be BLOCKED (0 extra boots)!
    auth2 = _write_auth_file(
        tmp_path / "auth_alive2.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-alive-2020202020",
        answered_at=(FIXED_NOW + timedelta(minutes=30)).isoformat(),
    )
    with pytest.raises(MonthlyDirectError, match="active_run_already_in_progress"):
        run_start(
            config,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth2,
            execute=True,
            now_fn=lambda: FIXED_NOW + timedelta(minutes=31),
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda *a, **kw: ad,
            supervisor_spawner=lambda *a, **kw: (77099, "boot-t2"),
            discord_notifier=FakeDiscord(),
            pid_alive_fn=lambda pid: pid in live_pids,
            pid_start_time_fn=lambda _pid: "boot-t1",
        )
    assert len(ad.start_calls) == 1

    # Re-attach via `supervise`: reconnects via poll_session, NEVER calls start_session!
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")
    sup = MonthlyDirectSupervisor(
        config,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=ad,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW + timedelta(minutes=35)),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW + timedelta(minutes=35),
    )
    cycles = sup.run_loop(poll_interval_s=0.0, max_cycles=1)
    assert cycles[0].status == "running"
    assert len(ad.poll_calls) == 1
    assert len(ad.start_calls) == 1


# ---------------------------------------------------------------------------
# 7. Shadow / Formal Isolation (E1)
# ---------------------------------------------------------------------------


def test_shadow_formal_isolation_zero_formal_writes_and_cross_publish_blocked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    base_cfg: MonthlyDirectConfig = env["config"]
    shadow_runs_root = env["outside"] / "runs_shadow"
    shadow_runs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(shadow_runs_root, 0o700)

    shadow_cfg = MonthlyDirectConfig(
        **{
            **base_cfg.__dict__,
            "runs_root": shadow_runs_root,
            "equivalence_table_path": env["populated_equiv"],
        }
    )
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    shadow_cohort = "shadow-active8-oof-2027-01-01"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_shadow",
        cohort_id=shadow_cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    bucket.write_calls.clear()

    # Formal preflight MUST reject shadow- cohort and MUST reject manual --shadow-prefix!
    with pytest.raises(MonthlyDirectError, match="formal_rejects_shadow_cohort"):
        run_preflight(
            base_cfg,
            gcs_store=gcs_store,
            cohort_id=shadow_cohort,
            kind="oof",
            target="formal",
            now_utc=FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )
    with pytest.raises(MonthlyDirectError, match="manual_shadow_prefix_forbidden"):
        run_preflight(
            shadow_cfg,
            gcs_store=gcs_store,
            cohort_id=shadow_cohort,
            kind="oof",
            target="shadow",
            manual_shadow_prefix="shadow/manual",
            now_utc=FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )

    # Full shadow run: prepare -> start --execute -> supervise -> publish --upload
    auth_shadow = _write_auth_file(
        tmp_path / "auth_shadow.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        target="shadow",
        cohort_id=shadow_cohort,
        grant_id="grant-shadow-abcdef9876",
    )

    def _on_start_shadow(acfg: Any, req: ExternalRequest, grant: Any, sid: str) -> None:
        # Worker heartbeat prefix MUST be isolated to shadow prefix!
        assert acfg.extra_runner_config.get("heartbeat_prefix") == derive_shadow_prefix(shadow_cohort)
        rdir = run_dir_for(shadow_cfg.runs_root, req.run_key)
        _materialize_fake_vm_outputs(
            rdir,
            fixture_outbox=fixture["outbox_dir"],
            vm_manifest=fixture["vm_manifest"],
            lock_sha=env["lock_sha"],
        )

    ad = FakeDetachedAdapter(shadow_cfg.build_c3_adapter_config(target="shadow", shadow_prefix=derive_shadow_prefix(shadow_cohort)), on_start=_on_start_shadow)
    start_res = run_start(
        shadow_cfg,
        gcs_store=gcs_store,
        cohort_id=shadow_cohort,
        kind="oof",
        authorization_file=auth_shadow,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=_on_start_shadow),
        supervisor_spawner=lambda *a, **kw: (None, None),
        discord_notifier=FakeDiscord(),
    )
    assert start_res.ok and start_res.target == "shadow"

    pub_shadow = run_publish(
        shadow_cfg,
        run_key=run_key,
        upload=True,
        gcs_store=gcs_store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
    )
    assert pub_shadow.ok

    # CRITICAL E1 ASSERTION: ZERO writes to formal `walk_forward/oof_cohorts/` (including heartbeat)!
    formal_writes = [p for p in bucket.write_calls if p.startswith("walk_forward/oof_cohorts/")]
    assert formal_writes == [], f"Shadow run leaked writes to formal prefix: {formal_writes}"
    assert any(p.startswith(f"shadow/{shadow_cohort}/walk_forward/oof_cohorts/") for p in bucket.write_calls)

    # Feeding shadow run dir into formal publish MUST be BLOCKED!
    with pytest.raises(PublishVerificationError, match="target_switch_forbidden"):
        run_publish(
            shadow_cfg,
            run_key=run_key,
            upload=False,
            requested_target="formal",
            gcs_store=gcs_store,
        )
    # Passing manual --shadow-prefix to publish MUST be BLOCKED!
    with pytest.raises(PublishVerificationError, match="manual_shadow_prefix_forbidden"):
        run_publish(
            shadow_cfg,
            run_key=run_key,
            upload=False,
            manual_shadow_prefix="shadow/other",
            gcs_store=gcs_store,
        )


# ---------------------------------------------------------------------------
# 8. D1 CU Formula, A1 Empty Equiv Table, B2/B3/B5/C2/D2/F4 Checks
# ---------------------------------------------------------------------------


def test_d1_cu_formula_with_sibling_shadow_and_15pct_headroom(tmp_path: Path) -> None:
    shadow_root = tmp_path / "outside" / "runs_shadow"
    shadow_run = shadow_root / "shadow-run-001"
    shadow_run.mkdir(parents=True, exist_ok=True, mode=0o700)
    (shadow_run / "run.json").write_text(
        json.dumps({"run_key": "shadow-run-001", "stage": "monthly_oof", "created_at": FIXED_NOW.isoformat()}),
        encoding="utf-8",
    )
    (shadow_run / "session_state.json").write_text(
        json.dumps({"run_key": "shadow-run-001", "stage": "monthly_oof", "cumulative_cu": 282.0, "updated_at": FIXED_NOW.isoformat()}),
        encoding="utf-8",
    )

    env = _make_base_env(tmp_path, sibling_runs_roots=(shadow_root,), estimated_oof_cu=282.0)
    cfg: MonthlyDirectConfig = env["config"]

    # jan_used=282 -> min(600, 1200 - 282 - 200) = 600 >= 282 * 1.15 (324.3) -> OK!
    plan_ok = compute_monthly_cu_plan(cfg, kind="oof", run_key="formal-oof-1", now_utc=FIXED_NOW)
    assert plan_ok.ok
    assert plan_ok.jan_used_cu == 282.0
    assert plan_ok.stage_cu_cap_override == 600.0

    # Push jan_used to 750 -> min(600, 1200 - 750 - 200) = 250 < 282 * 1.15 (324.3) -> BLOCKED!
    (shadow_run / "session_state.json").write_text(
        json.dumps({"run_key": "shadow-run-001", "stage": "monthly_oof", "cumulative_cu": 750.0, "updated_at": FIXED_NOW.isoformat()}),
        encoding="utf-8",
    )
    plan_blocked = compute_monthly_cu_plan(cfg, kind="oof", run_key="formal-oof-1", now_utc=FIXED_NOW)
    assert not plan_blocked.ok
    assert plan_blocked.stage_cu_cap_override == 250.0
    assert any("cu_cap_below_estimated_plus_15pct" in e for e in plan_blocked.errors)


def test_a1_b2_b3_b5_c2_d2_f4_guards(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # A1: Official table with an empty `<lock>|A100` row (own copy: PR #1033 fills the real one):
    # - `kind="full_fit"` MUST fail closed!
    # - `kind="oof"` warns with `missing_from_table` without blocking boot (SA 12/30 ruling).
    env = _make_base_env(tmp_path, use_real_empty_equiv_table=True)
    cfg: MonthlyDirectConfig = env["config"]
    empty_eq = tmp_path / "empty_a100_equiv.json"
    empty_eq.write_text(json.dumps({f"{cfg.lock_sha256}|A100": {}}), encoding="utf-8")
    monkeypatch.setattr(md_config_mod, "default_official_equivalence_table_path", lambda _repo_root: empty_eq)
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]
    cohort_id = "active8-oof-r33-2027-01-03-a1"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_a1",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _seed_oof_gcs_request(bucket, fixture)

    ff_fixture = build_full_fit_outbox_fixture(
        tmp_path / "fx_a1_ff",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        release_models=("LightGBM", "TabM"),
    )
    _seed_full_fit_gcs_request(bucket, ff_fixture)

    pre_a1_ff = run_preflight(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="full_fit",
        target="formal",
        now_utc=datetime(2027, 1, 3, 18, 30, 0, tzinfo=timezone.utc),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_a1_ff.ok
    assert any("cross_env_full_fit_guard_blocked" in e for e in pre_a1_ff.errors)

    pre_a1_oof = run_preflight(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre_a1_oof.ok, f"OOF preflight should warn (not block) on missing_from_table: {pre_a1_oof.errors}"
    assert not any("cross_env_full_fit_guard_blocked" in e for e in pre_a1_oof.errors)
    assert pre_a1_oof.cross_env_guard.get("oof_preflight_allowed") is True
    assert pre_a1_oof.cross_env_guard.get("oof_warn_models")
    assert all(v == "missing_from_table" for v in pre_a1_oof.cross_env_guard["oof_warn_models"].values())
    assert any("oof_candidates_uneligible_for_full_fit:" in w for w in pre_a1_oof.warnings)

    # B2: Boot ledger with 0644 permissions -> fails closed AND does NOT chmod!
    os.chmod(env["boot_ledger"], 0o644)
    pre_b2 = run_preflight(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        skip_cross_env_guard=True,
    )
    assert not pre_b2.ok
    assert any("shared_boot_ledger_world_accessible" in e for e in pre_b2.errors)
    assert (os.stat(env["boot_ledger"]).st_mode & 0o777) == 0o644  # Strictly read-only, did NOT chmod!
    os.chmod(env["boot_ledger"], 0o600)

    # D2: Remaining daily boots < 3 -> warning emitted (with closed boot_result events so no active A100 runtime)!
    lines: list[str] = []
    for i in range(16):  # 18 - 16 = 2 remaining (< 3!)
        ts_a = (FIXED_NOW - timedelta(minutes=60 - i)).isoformat()
        ts_r = (FIXED_NOW - timedelta(minutes=60 - i) + timedelta(seconds=5)).isoformat()
        lines.append(
            json.dumps(
                {
                    "event": "boot_attempt",
                    "attempt_id": f"att-{i}",
                    "ts_utc": ts_a,
                    "taipei_date": "2027-01-03",
                    "google_day_date": "2027-01-02",
                    "card_id": "1042",
                    "accelerator": "A100",
                    "transport": "public_api",
                }
            )
        )
        lines.append(
            json.dumps(
                {
                    "event": "boot_result",
                    "attempt_id": f"att-{i}",
                    "ts_utc": ts_r,
                    "taipei_date": "2027-01-03",
                    "google_day_date": "2027-01-02",
                    "card_id": "1042",
                    "accelerator": "A100",
                    "transport": "public_api",
                    "outcome": "failed_absent",
                }
            )
        )
    env["boot_ledger"].write_text("\n".join(lines) + "\n", encoding="utf-8")
    pre_d2 = run_preflight(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        skip_cross_env_guard=True,
    )
    assert pre_d2.ok
    assert any("remaining_daily_boots_low" in w for w in pre_d2.warnings)

    # B5: public_api_max_runtime_s != 108000 -> fails closed!
    bad_rt_cfg = MonthlyDirectConfig(**{**cfg.__dict__, "public_api_max_runtime_s": 10800})
    pre_b5 = run_preflight(
        bad_rt_cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        skip_cross_env_guard=True,
    )
    assert not pre_b5.ok
    assert any("public_api_max_runtime_s_must_be_108000" in e for e in pre_b5.errors)

    # B3: Secrets config 0644 -> fails closed + redaction test!
    os.chmod(env["secrets_path"], 0o644)
    pre_b3 = run_preflight(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        skip_cross_env_guard=True,
    )
    assert not pre_b3.ok
    assert any("secrets_config_permissions_not_0600" in e for e in pre_b3.errors)
    os.chmod(env["secrets_path"], 0o600)

    # Redaction check: bucket, webhook, token, project, email all scrubbed!
    dirty = f"gs://{SENTINEL_BUCKET}/x {SENTINEL_WEBHOOK} ya29.secretToken123456789012 {SENTINEL_EMAIL} quota_project={SENTINEL_PROJECT}"
    cleaned = redact_monthly_text(dirty, extra_secrets=(SENTINEL_WEBHOOK, SENTINEL_PROJECT), bucket_names=(SENTINEL_BUCKET,))
    for secret in (SENTINEL_BUCKET, SENTINEL_WEBHOOK, "ya29.secretToken", SENTINEL_EMAIL, SENTINEL_PROJECT):
        assert secret not in cleaned

    # F4: RunnerConfig.resolved_vm_entrypoint automatically includes `--producer-runtime colab-a100`!
    rcfg = RunnerConfig(
        run_key="rk-f4",
        cohort_id=cohort_id,
        run_mode="oof",
        stage="monthly_oof",
        producer_source_sha=PRODUCER_SHA,
        request_sha256="a" * 64,
        lock_sha256=env["lock_sha"],
        shim_sha256=SHIM_SHA,
        lock_receipt_path=cfg.lock_receipt_path,  # type: ignore[arg-type]
        repo_root=REPO_ROOT,
        runs_root=cfg.runs_root,
        gpu_type="A100",
        boot_backend="public_api",
        boot_attempts_ledger=env["boot_ledger"],
        public_api_max_runtime_s=108000,
    )
    ep = rcfg.resolved_vm_entrypoint
    assert "--producer-runtime" in ep
    assert ep[ep.index("--producer-runtime") + 1] == "colab-a100"

    # C2: 28h Discord warning + non-silent Discord failure in status & CLI exit code!
    rdir = run_dir_for(cfg.runs_root, "rk-c2")
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_monthly_state(
        rdir,
        {
            "run_key": "rk-c2",
            "cohort_id": cohort_id,
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": FIXED_NOW.isoformat(),
            "phase": "running",
            "active_session_id": "sess-c2",
            "warned_28h": False,
            "delivered_alert_seqs": {},
        },
        now_utc=FIXED_NOW,
    )
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")
    req_c2 = ExternalRequest(**{**loaded.request.__dict__, "run_key": "rk-c2"})
    discord_28h = FakeDiscord()
    ad_28h = FakeDetachedAdapter(
        cfg.build_c3_adapter_config(target="formal"),
        poll_statuses=[RunnerStatus(session_id="sess-c2", status="running", detail="working", cu_used=200.0)],
    )
    sup_28h = MonthlyDirectSupervisor(
        cfg,
        request=req_c2,
        target="formal",
        shadow_prefix=None,
        adapter=ad_28h,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW + timedelta(hours=28, minutes=5)),
        discord_notifier=discord_28h,
        now_fn=lambda: FIXED_NOW + timedelta(hours=28, minutes=5),
    )
    res_28h = sup_28h.run_one_cycle()
    assert res_28h.warned_28h is True
    assert any("28 小時" in m for m in discord_28h.messages)

    # Discord failure MUST NOT be silent in status or CLI exit code!
    failing_discord = FakeDiscord(fail_error=RuntimeError("webhook_503"))
    ad_fail = FakeDetachedAdapter(
        cfg.build_c3_adapter_config(target="formal"),
        poll_statuses=[RunnerStatus(session_id="sess-c2", status="failed", detail="gpu_unavailable", cu_used=200.0)],
    )
    sup_fail = MonthlyDirectSupervisor(
        cfg,
        request=req_c2,
        target="formal",
        shadow_prefix=None,
        adapter=ad_fail,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW + timedelta(hours=29)),
        discord_notifier=failing_discord,
        now_fn=lambda: FIXED_NOW + timedelta(hours=29),
    )
    res_fail = sup_fail.run_one_cycle()
    assert res_fail.discord_error is not None and "discord_send_failed" in res_fail.discord_error
    st_fail = get_status(cfg, run_key="rk-c2", now_utc=FIXED_NOW + timedelta(hours=29), pid_alive_fn=lambda _p: False)
    assert st_fail["ok"] is False
    assert st_fail["discord"]["ok"] is False
    rc = cli_main(
        [
            "status",
            "--repo-root",
            str(REPO_ROOT),
            "--runs-root",
            str(cfg.runs_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--run-key",
            "rk-c2",
        ]
    )
    assert rc == 1


def test_cli_has_no_resume_subcommand_and_rejects_manual_shadow_prefix(tmp_path: Path) -> None:
    parser = build_parser()
    subparsers_action = next(a for a in parser._actions if getattr(a, "dest", None) == "command")
    choices = set(subparsers_action.choices.keys())
    assert choices == {
        "preflight",
        "prepare",
        "start",
        "supervise",
        "status",
        "publish",
        "shadow-readback",
        "release-reservation",
    }
    assert "resume" not in choices

    env = _make_base_env(tmp_path)
    cfg: MonthlyDirectConfig = env["config"]
    rc = cli_main(
        [
            "publish",
            "--repo-root",
            str(REPO_ROOT),
            "--runs-root",
            str(cfg.runs_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--run-key",
            "rk-x",
            "--shadow-prefix",
            "shadow/manual",
        ]
    )
    assert rc == 1
