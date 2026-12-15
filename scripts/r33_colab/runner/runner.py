"""Mac-side R33 Colab runner: staging, detached execution, incremental sync, resume, CU cap, L4 wait.

Implements `#663-C3` (`SPEC.md` §2.1–§2.3, §4, §5.4; `SUBCARDS.md` C3; Wei D3/D5/D8/D9):
- Code tar built via `git archive <producer_source_sha>` with Mac-side SHA-256 verification.
- Pre-VM fail-closed check verifying `modal_app.py` `Image.from_id(...)` matches lock receipt `image_id`.
- Immutable `run.json` pinning `lock_sha256`, `code_tar_sha256`, `shim_sha256`, `stage_cu_cap`;
  any drift across sessions fails closed before creating a VM.
- D3 zero-credential staging: no GCS/CF/controller/TOTP/Colab secrets ever cross to the VM.
- D5 single-session authorization: each `AuthGrant` authorizes AT MOST one `colab new` call with
  zero automatic retries; resuming requires a brand-new `AuthGrant`.
- D9 L4 wait loop: polls L4 availability every 30 min up to 6 hours; times out with
  `l4_unavailable_6h` and NEVER falls back to A100.
- Detached VM execution (`setsid` + SIGHUP-immune supervisor) with 30h hard self-kill
  (`MAX_VM_WALL_S = 108000`) and atomic `status.json`.
- 5-min Mac polling loop with incremental outbox downloads to FireCuda
  (`<runs_root>/<run_key>/outbox/`), outbox whitelist filtering excluding per-window
  `feature_pool.json` and global `walk_forward/w<id>/` HMM files (2026-12-15 SA supplement),
  C4-compatible GCS heartbeat (`external_heartbeat.json`), dual CU cap guard (`wall*2.73` vs
  `colab usage` delta), 45-min idle progress alert, and 30-min offline reconnect support.
- Guaranteed `finally:` cleanup executing `colab stop` and verifying `colab sessions` is empty.
"""
from __future__ import annotations

import ast
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import time
from typing import Any, Callable, Iterable, Literal, Mapping, Sequence

from .ledger import (
    DualCuMeter,
    IDLE_ALERT_SECONDS,
    ImmutableRunRecord,
    L4_WAIT_MAX_SECONDS,
    L4_WAIT_POLL_INTERVAL_S,
    MAX_VM_WALL_S,
    POLL_INTERVAL_SECONDS,
    append_ledger_event,
    resolve_stage_cu_cap,
    write_or_verify_run_json,
)
from .outbox_filter import (
    classify_outbox_path,
    normalize_outbox_rel_path,
    should_include_outbox_path,
)
from .transport import (
    ALLOWED_GPU_TYPE,
    ColabTransport,
    ColabUsageSnapshot,
    FOLD_HEARTBEAT_INTERVAL_S,
    L4UnavailableError,
    SessionCleanupError,
    TransportError,
    _parse_last_json_obj,
    _redact_secrets,
    assert_zero_vm_credentials,
    redact_structure,
    sha256_file,
)

# C4 External Heartbeat Contract (`ml-controller/services/external_producer.py`)
EXTERNAL_HEARTBEAT_SCHEMA_VERSION = "r33-external-heartbeat-v1"
EXTERNAL_HEARTBEAT_PRODUCER = "colab"
DEFAULT_PRODUCER_RUNTIME = "colab-l4"

# Canonical family -> slug mapping aligned with `ml-service/app/oof_artifact_recovery.py`.
FAMILY_MODEL_SLUGS: Mapping[str, str] = {
    "XGBoost": "xgboost",
    "ExtraTrees": "extratrees",
    "LightGBM": "lightgbm",
    "TabM": "tabm",
    "GNN": "gnn",
    "DLinear": "dlinear",
    "PatchTST": "patchtst",
    "iTransformer": "itransformer",
    "TimeXer": "timexer",
    "ALSTM": "alstm",
}

_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_SAFE_COHORT_RE = re.compile(r"^[A-Za-z0-9._-]+$")


class RunnerError(RuntimeError):
    """Base redacted runner error."""


class ImageIdMismatchError(RunnerError):
    """Raised fail-closed when modal_app.py Image.from_id != lock receipt image_id."""


class AuthGrantError(RunnerError):
    """Base error for invalid or exhausted D5 session authorizations."""


class AuthGrantExhaustedError(AuthGrantError):
    """Raised when an AuthGrant is used to create a second Colab session (D5 violation)."""


class AuthGrantMismatchError(AuthGrantError):
    """Raised when an AuthGrant does not match the target run_key or request_sha256."""


class StagingVerificationError(RunnerError):
    """Raised when staged inputs or code tar fail SHA-256 verification."""


class DownloadIntegrityError(RunnerError):
    """Raised when a downloaded outbox artifact fails SHA-256 verification against VM digest."""


def model_slug(model_name: str) -> str:
    """Resolve canonical filename slug for a model family or challenger."""
    name = str(model_name or "").strip()
    if name in FAMILY_MODEL_SLUGS:
        return FAMILY_MODEL_SLUGS[name]
    return name.lower().replace("-", "_")


def external_heartbeat_gcs_path(cohort_id: str) -> str:
    """Return canonical C4 GCS heartbeat path `walk_forward/oof_cohorts/<cohort_id>/external_heartbeat.json`."""
    cid = str(cohort_id or "").strip()
    if not cid or any(tok in cid for tok in ("/", "\\", "..")) or not _SAFE_COHORT_RE.fullmatch(cid):
        raise ValueError(f"invalid_cohort_id:{cohort_id!r}")
    return f"walk_forward/oof_cohorts/{cid}/external_heartbeat.json"


@dataclass
class AuthGrant:
    """Single-use Colab session creation grant supplied by C7 (or test stub) per Wei D5.

    Enforces at-most-once `colab new` per authorization. Resume runs MUST supply a new
    `AuthGrant` with a distinct `grant_id`.
    """

    grant_id: str
    run_key: str
    request_sha256: str
    authorized_by: str
    authorized_at: str
    grant_kind: Literal["initial", "resume"] = "initial"
    _consumed: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        if not str(self.grant_id or "").strip():
            raise AuthGrantError("auth_grant_id_required")
        if not str(self.run_key or "").strip():
            raise AuthGrantError("auth_grant_run_key_required")
        if not str(self.request_sha256 or "").strip():
            raise AuthGrantError("auth_grant_request_sha256_required")
        if not str(self.authorized_by or "").strip():
            raise AuthGrantError("auth_grant_authorized_by_required")
        if not str(self.authorized_at or "").strip():
            raise AuthGrantError("auth_grant_authorized_at_required")

    @property
    def consumed(self) -> bool:
        return self._consumed

    def consume_for_session_creation(
        self,
        *,
        expected_run_key: str,
        expected_request_sha256: str,
    ) -> str:
        """Consume this grant for exactly one `colab new` invocation (D5)."""
        if self.run_key != expected_run_key:
            raise AuthGrantMismatchError(
                f"auth_grant_run_key_mismatch:grant={self.run_key}:expected={expected_run_key}"
            )
        if self.request_sha256.lower() != expected_request_sha256.lower():
            raise AuthGrantMismatchError("auth_grant_request_sha256_mismatch")
        if self._consumed:
            raise AuthGrantExhaustedError(
                f"auth_grant_already_consumed:{self.grant_id}:one_colab_new_per_grant"
            )
        self._consumed = True
        return self.grant_id


@dataclass(frozen=True)
class StageItem:
    """A single input file staged from Mac to Colab VM with mandatory Mac-side SHA-256."""

    rel_path: str
    local_path: Path
    sha256: str
    category: str = "input"  # "prep" | "sequence" | "capture" | "resume" | "config"


@dataclass(frozen=True)
class CodeTarResult:
    """Result of building and verifying a producer-SHA git archive code tar on Mac."""

    tar_path: Path
    tar_sha256: str
    producer_source_sha: str
    modal_app_image_id: str


@dataclass(frozen=True)
class OofResumePlan:
    """Deterministic resume staging plan for OOF windows (SPEC §4)."""

    complete_windows: tuple[int, ...]
    partial_windows_skipped: tuple[int, ...]
    missing_windows: tuple[int, ...]
    staged_rel_paths: tuple[str, ...]
    excluded_rel_paths: dict[str, str]
    full_rerun: bool = False


@dataclass(frozen=True)
class AlertEvent:
    """Structured redacted runner alert event (e.g. 45-min idle alert, CU cap stop)."""

    code: str
    message: str
    run_key: str
    cohort_id: str
    session_name: str
    details: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class RunnerConfig:
    """Configuration for one R33 Colab run or resume execution."""

    run_key: str
    cohort_id: str
    run_mode: Literal["oof", "full_fit"]
    stage: str
    producer_source_sha: str
    request_sha256: str
    lock_sha256: str
    shim_sha256: str
    lock_receipt_path: Path
    repo_root: Path
    runs_root: Path
    required_families: tuple[str, ...] = (
        "LightGBM",
        "ExtraTrees",
        "TabM",
        "GNN",
        "TimeXer",
        "PatchTST",
        "iTransformer",
        "ALSTM",
    )
    window_ids: tuple[int, ...] = (0, 1, 2, 3, 4, 5, 6)
    prep_prefix: str = "universal"
    stage_cu_cap_override: float | None = None
    max_vm_wall_s: int = MAX_VM_WALL_S
    idle_alert_seconds: float = float(IDLE_ALERT_SECONDS)
    poll_interval_seconds: float = float(POLL_INTERVAL_SECONDS)
    l4_wait_poll_interval_s: float = float(L4_WAIT_POLL_INTERVAL_S)
    l4_wait_max_seconds: float = float(L4_WAIT_MAX_SECONDS)
    remote_root: str = "/content/r33_colab"
    producer_runtime: str = DEFAULT_PRODUCER_RUNTIME
    allowed_outbox_prefixes: tuple[str, ...] | None = None
    extra_secrets_to_redact: tuple[str, ...] = ()
    vm_entrypoint: tuple[str, ...] = ("python", "-m", "scripts.r33_colab.shim.run_job")
    env_probe_command: tuple[str, ...] = ("python", "-m", "scripts.r33_colab.env.probe")

    @property
    def run_dir(self) -> Path:
        return Path(self.runs_root) / self.run_key

    @property
    def outbox_dir(self) -> Path:
        return self.run_dir / "outbox"

    @property
    def stage_dir(self) -> Path:
        return self.run_dir / "stage"

    @property
    def stage_cu_cap(self) -> float:
        return resolve_stage_cu_cap(self.stage, override_cap=self.stage_cu_cap_override)


@dataclass
class RunResult:
    """Terminal summary returned by `R33ColabRunner.run` / `reconnect`."""

    status: str  # "completed" | "failed" | "stopped_cu_cap" | "l4_unavailable_6h" | "killed_max_wall" | "session_lost"
    run_key: str
    cohort_id: str
    run_mode: str
    session_name: str | None
    outbox_dir: Path
    vm_sha256_manifest_path: Path | None
    downloaded_files: dict[str, str]
    excluded_outbox_paths: dict[str, str]
    cu_summary: dict[str, Any]
    alerts: list[AlertEvent]
    session_stopped: bool
    sessions_verified_empty: bool
    resume_plan: OofResumePlan | None = None
    detail: str = ""


def _is_image_from_id_call(node: ast.Call) -> bool:
    func = node.func
    if not isinstance(func, ast.Attribute) or func.attr != "from_id":
        return False
    val = func.value
    if isinstance(val, ast.Name) and val.id == "Image":
        return True
    if isinstance(val, ast.Attribute) and val.attr == "Image":
        return True
    return False


def _extract_str_arg(call: ast.Call) -> str | None:
    if call.args and isinstance(call.args[0], ast.Constant) and isinstance(call.args[0].value, str):
        return call.args[0].value.strip()
    for kw in call.keywords:
        if kw.arg in ("image_id", "id") and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
            return kw.value.value.strip()
    return None


def extract_modal_image_id(modal_app_source: str) -> str:
    """Extract the `Image.from_id("<id>")` string from `modal_app.py` via AST (fail-closed)."""
    try:
        tree = ast.parse(modal_app_source)
    except SyntaxError as exc:
        raise ImageIdMismatchError(f"modal_app_syntax_error:{exc}") from exc

    dep_ids: list[str] = []
    all_ids: list[str] = []

    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            target_names = {
                t.id for t in stmt.targets if isinstance(t, ast.Name)
            }
            if "dependency_image" in target_names:
                for sub in ast.walk(stmt.value):
                    if isinstance(sub, ast.Call) and _is_image_from_id_call(sub):
                        found = _extract_str_arg(sub)
                        if found:
                            dep_ids.append(found)

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _is_image_from_id_call(node):
            found = _extract_str_arg(node)
            if found and found not in all_ids:
                all_ids.append(found)

    if len(set(dep_ids)) == 1:
        return dep_ids[0]
    if len(dep_ids) > 1:
        raise ImageIdMismatchError(f"multiple_dependency_image_ids:{sorted(set(dep_ids))}")
    if len(all_ids) == 1:
        return all_ids[0]
    if not all_ids:
        raise ImageIdMismatchError("modal_app_image_from_id_missing")
    raise ImageIdMismatchError(f"ambiguous_modal_image_ids:{all_ids}")


def load_lock_receipt_image_id(lock_receipt: Path | Mapping[str, Any]) -> str:
    """Read `image_id` from a C0/C1 lock receipt file or dict (fail-closed)."""
    if isinstance(lock_receipt, Mapping):
        doc = dict(lock_receipt)
    else:
        path = Path(lock_receipt)
        if not path.is_file():
            raise ImageIdMismatchError(f"lock_receipt_missing:{path}")
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ImageIdMismatchError(f"lock_receipt_unreadable:{exc}") from exc
    if not isinstance(doc, Mapping):
        raise ImageIdMismatchError("lock_receipt_not_an_object")
    for key in ("image_id", "modal_image_id", "dependency_image_id"):
        val = doc.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    raise ImageIdMismatchError("lock_receipt_image_id_missing")


def verify_image_id_matches_lock(
    modal_app_source: str,
    lock_receipt: Path | Mapping[str, Any],
) -> str:
    """Verify `modal_app.py` `Image.from_id(...)` matches lock receipt `image_id` before VM launch."""
    modal_id = extract_modal_image_id(modal_app_source)
    receipt_id = load_lock_receipt_image_id(lock_receipt)
    if modal_id != receipt_id:
        raise ImageIdMismatchError(
            f"modal_image_id_mismatch:modal_app={modal_id}:lock_receipt={receipt_id}"
        )
    return modal_id


def build_producer_code_tar(
    repo_root: Path,
    producer_source_sha: str,
    output_tar: Path,
) -> CodeTarResult:
    """Package `producer_source_sha` via `git archive`, recompute Mac sha256, and extract Image.from_id."""
    sha = str(producer_source_sha or "").strip().lower()
    if not _HEX40_RE.fullmatch(sha):
        raise StagingVerificationError(f"invalid_producer_source_sha:{producer_source_sha!r}")

    output_tar = Path(output_tar)
    output_tar.parent.mkdir(parents=True, exist_ok=True)
    tmp_tar = output_tar.parent / f".{output_tar.name}.tmp"
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "archive", "--format=tar", "-o", str(tmp_tar), sha],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        tmp_tar.unlink(missing_ok=True)
        detail = _redact_secrets(proc.stderr or proc.stdout or "")[-500:]
        raise StagingVerificationError(f"git_archive_failed:{proc.returncode}:{detail}")

    tmp_tar.replace(output_tar)
    tar_sha = sha256_file(output_tar)

    modal_app_source: str | None = None
    with tarfile.open(output_tar, "r") as tf:
        for candidate in ("ml-service/modal_app.py", "./ml-service/modal_app.py"):
            try:
                member = tf.getmember(candidate)
            except KeyError:
                continue
            extracted = tf.extractfile(member)
            if extracted is not None:
                modal_app_source = extracted.read().decode("utf-8")
                break
    if modal_app_source is None:
        raise ImageIdMismatchError("modal_app_missing_from_code_tar")
    image_id = extract_modal_image_id(modal_app_source)

    return CodeTarResult(
        tar_path=output_tar,
        tar_sha256=tar_sha,
        producer_source_sha=sha,
        modal_app_image_id=image_id,
    )


def select_oof_resume_artifacts(
    local_outbox_dir: Path,
    *,
    cohort_id: str,
    prep_prefix: str = "universal",
    required_families: Sequence[str],
    window_ids: Sequence[int],
    allowed_outbox_prefixes: Iterable[str] | None = None,
) -> OofResumePlan:
    """Select ONLY complete OOF windows (all required families present) for resume staging.

    Per SPEC §4 & C3:
    - Complete windows (every required family `.npz` present) are staged to the new VM so
      `walk_forward_orchestrator`'s `recover_completed_oof_windows` skips recomputing them.
    - Partial windows (missing >= 1 required family) are NOT staged to prevent immutable conflicts.
    - Per-window `feature_pool.json` and global `walk_forward/w<id>/` HMM files are always excluded.
    """
    outbox = Path(local_outbox_dir)
    if not required_families:
        raise ValueError("required_families_must_be_non_empty")
    required_slugs = tuple(model_slug(m) for m in required_families)
    clean_prep = str(prep_prefix or "universal").strip().strip("/")

    all_local_files: list[str] = []
    if outbox.is_dir():
        for fp in sorted(outbox.rglob("*")):
            if fp.is_file() and fp.stat().st_size > 0:
                rel = normalize_outbox_rel_path(fp.relative_to(outbox).as_posix())
                all_local_files.append(rel)

    complete_windows: list[int] = []
    partial_windows: list[int] = []
    missing_windows: list[int] = []
    staged_paths: list[str] = []
    excluded_paths: dict[str, str] = {}

    for rel in all_local_files:
        ok, reason = classify_outbox_path(rel, allowed_prefixes=allowed_outbox_prefixes)
        if not ok and reason is not None:
            excluded_paths[rel] = reason

    for raw_wid in window_ids:
        wid = int(raw_wid)
        fold_id = f"w{wid}"
        oof_prefixes = (
            f"{clean_prep}/oof/{cohort_id}/{fold_id}/",
            f"walk_forward/oof_cohorts/{cohort_id}/{fold_id}/",
        )
        version_token = f"{cohort_id}-{fold_id}"

        present_slugs: set[str] = set()
        window_files: list[str] = []
        for rel in all_local_files:
            in_window = any(rel.startswith(p) for p in oof_prefixes) or (
                version_token in rel
                and (
                    rel.startswith(f"{clean_prep}/frozen_models/")
                    or rel.startswith("universal/")
                )
            )
            if not in_window:
                continue
            ok, reason = classify_outbox_path(rel, allowed_prefixes=allowed_outbox_prefixes)
            if not ok:
                if reason is not None:
                    excluded_paths[rel] = reason
                continue
            window_files.append(rel)
            for slug in required_slugs:
                if any(rel == f"{p}{slug}.npz" for p in oof_prefixes):
                    present_slugs.add(slug)

        if not present_slugs:
            missing_windows.append(wid)
        elif all(slug in present_slugs for slug in required_slugs):
            complete_windows.append(wid)
            staged_paths.extend(window_files)
        else:
            partial_windows.append(wid)

    return OofResumePlan(
        complete_windows=tuple(complete_windows),
        partial_windows_skipped=tuple(partial_windows),
        missing_windows=tuple(missing_windows),
        staged_rel_paths=tuple(sorted(set(staged_paths))),
        excluded_rel_paths=dict(sorted(excluded_paths.items())),
        full_rerun=False,
    )


def select_full_fit_resume_artifacts() -> OofResumePlan:
    """Full-fit interruptions always rerun the entire full-fit cleanly (SPEC §4 & C3)."""
    return OofResumePlan(
        complete_windows=(),
        partial_windows_skipped=(),
        missing_windows=(),
        staged_rel_paths=(),
        excluded_rel_paths={},
        full_rerun=True,
    )


class GcsHeartbeatWriter:
    """Writes C4-compliant `external_heartbeat.json` to an injectable GCS bucket object.

    Contract (`ml-controller/services/external_producer.py:6-54`):
    - Path: `walk_forward/oof_cohorts/<cohort_id>/external_heartbeat.json`
    - Required fields: `schema_version`, `cohort_id`, `producer`, `updated_at`, `stage`
    - Optional fields: `authorized_at`, `run_key`, `session_id`, `cu_used`, `detail`
    """

    def __init__(
        self,
        bucket: Any,
        *,
        now_fn: Callable[[], datetime] | None = None,
        extra_secrets: tuple[str, ...] = (),
    ) -> None:
        self.bucket = bucket
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self.extra_secrets = extra_secrets
        self.history: list[dict[str, Any]] = []

    def write(
        self,
        *,
        cohort_id: str,
        stage: str,
        run_key: str,
        session_id: str | None = None,
        authorized_at: str | None = None,
        cu_used: float | None = None,
        detail: str | None = None,
    ) -> dict[str, Any]:
        path = external_heartbeat_gcs_path(cohort_id)
        now_iso = self.now_fn().astimezone(timezone.utc).isoformat()
        payload: dict[str, Any] = {
            "schema_version": EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
            "cohort_id": cohort_id,
            "producer": EXTERNAL_HEARTBEAT_PRODUCER,
            "updated_at": now_iso,
            "stage": str(stage),
            "run_key": run_key,
        }
        if authorized_at:
            payload["authorized_at"] = str(authorized_at)
        if session_id:
            payload["session_id"] = str(session_id)
        if cu_used is not None:
            payload["cu_used"] = round(float(cu_used), 4)
        if detail:
            payload["detail"] = _redact_secrets(detail, extra_secrets=self.extra_secrets)

        sanitized = redact_structure(payload, extra_secrets=self.extra_secrets)
        if self.bucket is not None:
            blob = self.bucket.blob(path)
            blob.upload_from_string(
                json.dumps(sanitized, sort_keys=True),
                content_type="application/json",
            )
        self.history.append({"path": path, "payload": sanitized})
        return sanitized


def _render_stage_unpack_script(
    *,
    remote_root: str,
    code_tar_sha256: str,
    code_parts: Sequence[str],
    inputs_tar_sha256: str,
    inputs_parts: Sequence[str],
    resume_tar_sha256: str | None = None,
    resume_parts: Sequence[str] = (),
) -> str:
    """Render VM-side prepare script that reassembles chunked tars, verifies SHA-256, and unpacks."""
    return (
        "import hashlib, json, os, sys, tarfile\n"
        f"ROOT = {json.dumps(remote_root)}\n"
        f"CODE_SHA = {json.dumps(code_tar_sha256)}\n"
        f"CODE_PARTS = {json.dumps(list(code_parts))}\n"
        f"INPUTS_SHA = {json.dumps(inputs_tar_sha256)}\n"
        f"INPUTS_PARTS = {json.dumps(list(inputs_parts))}\n"
        f"RESUME_SHA = {json.dumps(resume_tar_sha256)}\n"
        f"RESUME_PARTS = {json.dumps(list(resume_parts))}\n"
        "def _assemble_and_verify(src_tar, dst_tar, parts, want_sha):\n"
        "    h = hashlib.sha256()\n"
        "    os.makedirs(os.path.dirname(dst_tar), exist_ok=True)\n"
        "    if parts:\n"
        "        tmp = dst_tar + '.assembling'\n"
        "        try:\n"
        "            with open(tmp, 'wb') as out_fh:\n"
        "                for p in parts:\n"
        "                    with open(p, 'rb') as in_fh:\n"
        "                        for buf in iter(lambda: in_fh.read(1048576), b''):\n"
        "                            out_fh.write(buf)\n"
        "                            h.update(buf)\n"
        "            if h.hexdigest() != want_sha:\n"
        "                raise RuntimeError(f'tar_sha256_mismatch:{dst_tar}:{h.hexdigest()}!={want_sha}')\n"
        "            os.replace(tmp, dst_tar)\n"
        "        except Exception:\n"
        "            if os.path.exists(tmp): os.remove(tmp)\n"
        "            raise\n"
        "        for p in parts:\n"
        "            if os.path.exists(p): os.remove(p)\n"
        "    else:\n"
        "        with open(src_tar, 'rb') as in_fh:\n"
        "            for buf in iter(lambda: in_fh.read(1048576), b''):\n"
        "                h.update(buf)\n"
        "        if h.hexdigest() != want_sha:\n"
        "            raise RuntimeError(f'tar_sha256_mismatch:{src_tar}:{h.hexdigest()}!={want_sha}')\n"
        "        if os.path.abspath(src_tar) != os.path.abspath(dst_tar):\n"
        "            os.replace(src_tar, dst_tar)\n"
        "for sub in ('code', 'staged', 'outbox', 'work'):\n"
        "    os.makedirs(os.path.join(ROOT, sub), exist_ok=True)\n"
        "code_dst = os.path.join(ROOT, 'code.tar')\n"
        "inputs_dst = os.path.join(ROOT, 'staged_inputs.tar')\n"
        "_assemble_and_verify('/content/code.tar', code_dst, CODE_PARTS, CODE_SHA)\n"
        "_assemble_and_verify('/content/staged_inputs.tar', inputs_dst, INPUTS_PARTS, INPUTS_SHA)\n"
        "with tarfile.open(code_dst, 'r') as tf:\n"
        "    tf.extractall(os.path.join(ROOT, 'code'), filter='data')\n"
        "with tarfile.open(inputs_dst, 'r') as tf:\n"
        "    tf.extractall(os.path.join(ROOT, 'staged'), filter='data')\n"
        "os.remove(inputs_dst)\n"
        "resume_count = 0\n"
        "if RESUME_SHA:\n"
        "    resume_dst = os.path.join(ROOT, 'resume_artifacts.tar')\n"
        "    _assemble_and_verify('/content/resume_artifacts.tar', resume_dst, RESUME_PARTS, RESUME_SHA)\n"
        "    with tarfile.open(resume_dst, 'r') as tf:\n"
        "        resume_count = len(tf.getmembers())\n"
        "        tf.extractall(os.path.join(ROOT, 'staged'), filter='data')\n"
        "    os.remove(resume_dst)\n"
        "print(json.dumps({'ok': True, 'resume_files': resume_count}))\n"
        "sys.exit(0)\n"
    )


def _render_detached_launcher_script(
    *,
    remote_root: str,
    run_key: str,
    cohort_id: str,
    run_mode: str,
    producer_source_sha: str,
    max_vm_wall_s: int,
    entrypoint: Sequence[str],
    heartbeat_interval_s: float = FOLD_HEARTBEAT_INTERVAL_S,
) -> str:
    """Render VM script that launches a SIGHUP/setsid detached supervisor with 30h hard self-kill.

    Guarantees:
    - Detached via `start_new_session=True` (`setsid`) + `SIGHUP` ignored + stdio redirected,
      so Mac disconnect/sleep never interrupts training.
    - Enforces `MAX_VM_WALL_S` (default 108,000s = 30h) hard self-kill inside VM.
    - Scrubs all credential env vars from child environment (D3).
    - Sets deterministic env vars from `modal_app.py:106-110`.
    - Writes atomic `status.json` for Mac 5-min polling.
    - Emits `{"heartbeat": true, "phase": "start", "run_id": ...}` for launch watchdog.
    """
    return (
        "import hashlib, json, os, signal, subprocess, sys, time\n"
        f"ROOT = {json.dumps(remote_root)}\n"
        f"RUN_KEY = {json.dumps(run_key)}\n"
        f"COHORT_ID = {json.dumps(cohort_id)}\n"
        f"RUN_MODE = {json.dumps(run_mode)}\n"
        f"PRODUCER_SHA = {json.dumps(producer_source_sha)}\n"
        f"MAX_VM_WALL_S = {int(max_vm_wall_s)}\n"
        f"ENTRYPOINT = {json.dumps(list(entrypoint))}\n"
        f"HEARTBEAT_S = {float(heartbeat_interval_s)}\n"
        "work_dir = os.path.join(ROOT, 'work')\n"
        "outbox_dir = os.path.join(ROOT, 'outbox')\n"
        "os.makedirs(work_dir, exist_ok=True)\n"
        "os.makedirs(outbox_dir, exist_ok=True)\n"
        "supervisor_path = os.path.join(work_dir, 'detached_supervisor.py')\n"
        "supervisor_code = '''\n"
        "import hashlib, json, os, signal, subprocess, sys, time\n"
        "from datetime import datetime, timezone\n"
        "signal.signal(signal.SIGHUP, signal.SIG_IGN)\n"
        "ROOT = sys.argv[1]\n"
        "RUN_KEY = sys.argv[2]\n"
        "COHORT_ID = sys.argv[3]\n"
        "RUN_MODE = sys.argv[4]\n"
        "PRODUCER_SHA = sys.argv[5]\n"
        "MAX_VM_WALL_S = int(sys.argv[6])\n"
        "ENTRYPOINT = json.loads(sys.argv[7])\n"
        "work_dir = os.path.join(ROOT, 'work')\n"
        "outbox_dir = os.path.join(ROOT, 'outbox')\n"
        "status_path = os.path.join(work_dir, 'status.json')\n"
        "FORBIDDEN_TOKENS = ('SECRET', 'TOKEN', 'PASSWORD', 'PRIVATE_KEY', 'CREDENTIAL', 'KEYCHAIN', 'TOTP', 'API_KEY')\n"
        "FORBIDDEN_PREFIXES = ('GOOGLE_APPLICATION_', 'GCP_', 'CF_', 'COLAB_SECRET', 'FINLAB_')\n"
        "clean_env = {\n"
        "    k: v for k, v in os.environ.items()\n"
        "    if not any(tok in k.upper() for tok in FORBIDDEN_TOKENS)\n"
        "    and not any(k.upper().startswith(p) for p in FORBIDDEN_PREFIXES)\n"
        "    and k.upper() not in ('GCS_BUCKET_NAME', 'GOOGLE_CLOUD_PROJECT', 'GCLOUD_PROJECT', 'GITHUB_TOKEN', 'GH_TOKEN')\n"
        "}\n"
        "clean_env.update({\n"
        "    'PYTHONHASHSEED': '42',\n"
        "    'CUBLAS_WORKSPACE_CONFIG': ':4096:8',\n"
        "    'TORCH_FLOAT32_MATMUL_PRECISION': 'high',\n"
        "    'STOCKVISION_SOURCE_SHA': PRODUCER_SHA,\n"
        "    'R33_STAGED_DIR': os.path.join(ROOT, 'staged'),\n"
        "    'R33_OUTBOX_DIR': outbox_dir,\n"
        "    'R33_RUN_KEY': RUN_KEY,\n"
        "    'R33_COHORT_ID': COHORT_ID,\n"
        "    'R33_RUN_MODE': RUN_MODE,\n"
        "})\n"
        "def _scan_outbox():\n"
        "    files = []\n"
        "    for dp, _, fns in os.walk(outbox_dir):\n"
        "        for fn in sorted(fns):\n"
        "            if fn.endswith('.tmp'): continue\n"
        "            full = os.path.join(dp, fn)\n"
        "            rel = os.path.relpath(full, outbox_dir).replace(os.sep, '/')\n"
        "            h = hashlib.sha256()\n"
        "            with open(full, 'rb') as fh:\n"
        "                for buf in iter(lambda: fh.read(1048576), b''): h.update(buf)\n"
        "            files.append({'path': rel, 'sha256': h.hexdigest()})\n"
        "    return sorted(files, key=lambda x: x['path'])\n"
        "def _write_status(payload):\n"
        "    tmp = status_path + '.tmp'\n"
        "    with open(tmp, 'w', encoding='utf-8') as fh:\n"
        "        json.dump(payload, fh, sort_keys=True)\n"
        "        fh.flush()\n"
        "        os.fsync(fh.fileno())\n"
        "    os.replace(tmp, status_path)\n"
        "t0 = time.monotonic()\n"
        "started_iso = datetime.now(timezone.utc).isoformat()\n"
        "last_files = []\n"
        "last_progress_iso = started_iso\n"
        "with open(os.path.join(work_dir, 'job.log'), 'w', encoding='utf-8') as log_fh, \\\n"
        "     open(os.path.join(work_dir, 'job.err'), 'w', encoding='utf-8') as err_fh:\n"
        "    proc = subprocess.Popen(ENTRYPOINT, cwd=os.path.join(ROOT, 'code'), env=clean_env,\n"
        "                            stdin=subprocess.DEVNULL, stdout=log_fh, stderr=err_fh, start_new_session=True)\n"
        "    state = 'running'\n"
        "    rc = None\n"
        "    while True:\n"
        "        elapsed = time.monotonic() - t0\n"
        "        now_iso = datetime.now(timezone.utc).isoformat()\n"
        "        cur_files = _scan_outbox()\n"
        "        if cur_files != last_files:\n"
        "            last_files = cur_files\n"
        "            last_progress_iso = now_iso\n"
        "        if elapsed >= MAX_VM_WALL_S:\n"
        "            try: os.killpg(proc.pid, signal.SIGKILL)\n"
        "            except Exception: proc.kill()\n"
        "            state = 'killed_max_wall'\n"
        "            rc = 124\n"
        "            _write_status({'run_key': RUN_KEY, 'cohort_id': COHORT_ID, 'run_mode': RUN_MODE,\n"
        "                           'state': state, 'pid': proc.pid, 'started_at': started_iso,\n"
        "                           'updated_at': now_iso, 'last_progress_at': last_progress_iso,\n"
        "                           'elapsed_s': round(elapsed, 3), 'max_vm_wall_s': MAX_VM_WALL_S,\n"
        "                           'completed_tasks': [f['path'] for f in cur_files],\n"
        "                           'outbox_files': cur_files, 'exit_code': rc})\n"
        "            break\n"
        "        rc = proc.poll()\n"
        "        if rc is not None:\n"
        "            state = 'completed' if rc == 0 else 'failed'\n"
        "            cur_files = _scan_outbox()\n"
        "            _write_status({'run_key': RUN_KEY, 'cohort_id': COHORT_ID, 'run_mode': RUN_MODE,\n"
        "                           'state': state, 'pid': proc.pid, 'started_at': started_iso,\n"
        "                           'updated_at': now_iso, 'last_progress_at': last_progress_iso,\n"
        "                           'elapsed_s': round(elapsed, 3), 'max_vm_wall_s': MAX_VM_WALL_S,\n"
        "                           'completed_tasks': [f['path'] for f in cur_files],\n"
        "                           'outbox_files': cur_files, 'exit_code': rc})\n"
        "            break\n"
        "        _write_status({'run_key': RUN_KEY, 'cohort_id': COHORT_ID, 'run_mode': RUN_MODE,\n"
        "                       'state': 'running', 'pid': proc.pid, 'started_at': started_iso,\n"
        "                       'updated_at': now_iso, 'last_progress_at': last_progress_iso,\n"
        "                       'elapsed_s': round(elapsed, 3), 'max_vm_wall_s': MAX_VM_WALL_S,\n"
        "                       'completed_tasks': [f['path'] for f in cur_files],\n"
        "                       'outbox_files': cur_files, 'exit_code': None})\n"
        "        try:\n"
        "            proc.wait(timeout=min(30.0, max(0.1, MAX_VM_WALL_S - elapsed)))\n"
        "        except subprocess.TimeoutExpired:\n"
        "            pass\n"
        "'''\n"
        "with open(supervisor_path, 'w', encoding='utf-8') as fh:\n"
        "    fh.write(supervisor_code)\n"
        "print(json.dumps({'heartbeat': True, 'run_id': RUN_KEY, 'phase': 'start', 'elapsed_s': 0.0}), flush=True)\n"
        "with open(os.path.join(work_dir, 'supervisor.log'), 'w', encoding='utf-8') as s_out:\n"
        "    sup = subprocess.Popen(\n"
        "        [sys.executable, supervisor_path, ROOT, RUN_KEY, COHORT_ID, RUN_MODE, PRODUCER_SHA, str(MAX_VM_WALL_S), json.dumps(ENTRYPOINT)],\n"
        "        stdin=subprocess.DEVNULL, stdout=s_out, stderr=subprocess.STDOUT, start_new_session=True\n"
        "    )\n"
        "print(json.dumps({'ok': True, 'run_key': RUN_KEY, 'supervisor_pid': sup.pid, 'status_path': os.path.join(work_dir, 'status.json')}), flush=True)\n"
        "sys.exit(0)\n"
    )


def _package_stage_tar(stage_items: Sequence[StageItem], tar_path: Path) -> str:
    """Verify every item's Mac-side SHA-256 and bundle into a deterministic tar archive."""
    tar_path = Path(tar_path)
    tar_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_tar = tar_path.parent / f".{tar_path.name}.tmp"
    sorted_items = sorted(stage_items, key=lambda x: normalize_outbox_rel_path(x.rel_path))
    with tarfile.open(tmp_tar, "w") as tf:
        for item in sorted_items:
            rel = normalize_outbox_rel_path(item.rel_path)
            src = Path(item.local_path)
            if not src.is_file():
                tmp_tar.unlink(missing_ok=True)
                raise StagingVerificationError(f"stage_input_missing:{rel}")
            actual_sha = sha256_file(src)
            want_sha = str(item.sha256 or "").strip().lower().removeprefix("sha256:")
            if actual_sha != want_sha:
                tmp_tar.unlink(missing_ok=True)
                raise StagingVerificationError(
                    f"stage_input_sha256_mismatch:{rel}:actual={actual_sha}:expected={want_sha}"
                )
            info = tf.gettarinfo(str(src), arcname=rel)
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = 0
            with src.open("rb") as fh:
                tf.addfile(info, fh)
    tmp_tar.replace(tar_path)
    return sha256_file(tar_path)


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class R33ColabRunner:
    """Orchestrates a single R33 Colab execution or reconnect lifecycle on Mac Studio."""

    def __init__(
        self,
        config: RunnerConfig,
        transport: ColabTransport,
        *,
        gcs_bucket: Any = None,
        heartbeat_writer: GcsHeartbeatWriter | None = None,
        on_alert: Callable[[AlertEvent], None] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self.config = config
        self.transport = transport
        self.sleep_fn = sleep_fn
        self.monotonic_fn = monotonic_fn
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self.on_alert = on_alert
        self.heartbeat_writer = heartbeat_writer or GcsHeartbeatWriter(
            gcs_bucket,
            now_fn=self.now_fn,
            extra_secrets=config.extra_secrets_to_redact,
        )
        self.alerts: list[AlertEvent] = []
        self.logs: list[str] = []

    def _log(self, msg: str) -> str:
        clean = _redact_secrets(msg, extra_secrets=self.config.extra_secrets_to_redact)
        self.logs.append(clean)
        return clean

    def _emit_alert(self, *, code: str, message: str, session_name: str, details: Mapping[str, Any] | None = None) -> AlertEvent:
        event = AlertEvent(
            code=str(code),
            message=_redact_secrets(message, extra_secrets=self.config.extra_secrets_to_redact),
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            session_name=session_name,
            details=redact_structure(dict(details or {}), extra_secrets=self.config.extra_secrets_to_redact),
        )
        self.alerts.append(event)
        append_ledger_event(
            self.config.run_dir,
            f"alert:{code}",
            {"message": event.message, "session_name": session_name, "details": event.details},
            extra_secrets=self.config.extra_secrets_to_redact,
        )
        if self.on_alert is not None:
            self.on_alert(event)
        return event

    @property
    def _state_path(self) -> Path:
        return self.config.run_dir / "session_state.json"

    def _load_state(self) -> dict[str, Any]:
        if not self._state_path.is_file():
            return {
                "run_key": self.config.run_key,
                "used_grant_ids": [],
                "cumulative_cu": 0.0,
                "downloaded_files": {},
                "excluded_outbox_paths": {},
                "active_session": None,
            }
        return json.loads(self._state_path.read_text(encoding="utf-8"))

    def _save_state(self, state: Mapping[str, Any]) -> None:
        self.config.run_dir.mkdir(parents=True, exist_ok=True)
        sanitized = redact_structure(dict(state), extra_secrets=self.config.extra_secrets_to_redact)
        tmp = self._state_path.parent / f".{self._state_path.name}.tmp"
        tmp.write_text(json.dumps(sanitized, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self._state_path)

    def _write_vm_sha256_manifest(self, downloaded_files: Mapping[str, str]) -> Path:
        """Write C5-compatible filtered `vm_sha256_manifest.json` alongside `outbox/`."""
        manifest_path = self.config.run_dir / "vm_sha256_manifest.json"
        files_obj = {
            path: {"sha256": digest, "producer_runtime": self.config.producer_runtime}
            for path, digest in sorted(downloaded_files.items())
            if should_include_outbox_path(path, allowed_prefixes=self.config.allowed_outbox_prefixes)
        }
        doc = {
            "producer_runtime": self.config.producer_runtime,
            "files": files_obj,
        }
        tmp = manifest_path.parent / f".{manifest_path.name}.tmp"
        tmp.write_text(json.dumps(doc, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        tmp.replace(manifest_path)
        return manifest_path

    def _wait_for_l4_capacity(self, *, authorized_at: str) -> bool:
        """Wait for L4 capacity every 30 min up to 6 hours (D9). Never falls back to A100."""
        wait_start = self.monotonic_fn()
        checks = 0
        while True:
            checks += 1
            self.heartbeat_writer.write(
                cohort_id=self.config.cohort_id,
                stage="waiting_l4_capacity",
                run_key=self.config.run_key,
                authorized_at=authorized_at,
                detail=f"l4_availability_check_{checks}",
            )
            available = self.transport.check_l4_availability()
            if available:
                self._log(f"l4_available_after_checks={checks}")
                return True
            elapsed = self.monotonic_fn() - wait_start
            if elapsed >= self.config.l4_wait_max_seconds:
                self._log(f"l4_unavailable_6h:elapsed_s={round(elapsed, 1)}:checks={checks}")
                append_ledger_event(
                    self.config.run_dir,
                    "l4_unavailable_6h",
                    {"elapsed_s": round(elapsed, 3), "checks": checks},
                    extra_secrets=self.config.extra_secrets_to_redact,
                )
                return False
            remaining = self.config.l4_wait_max_seconds - elapsed
            sleep_s = min(self.config.l4_wait_poll_interval_s, remaining)
            if sleep_s > 0.0:
                self.sleep_fn(sleep_s)

    def _sync_outbox_incremental(
        self,
        *,
        session_name: str,
        remote_outbox_dir: str,
        remote_files: Sequence[Mapping[str, Any]],
        downloaded_files: dict[str, str],
        excluded_outbox_paths: dict[str, str],
    ) -> list[str]:
        """Download newly completed outbox artifacts, excluding non-manifest SA-banned paths."""
        newly_downloaded: list[str] = []
        self.config.outbox_dir.mkdir(parents=True, exist_ok=True)
        for entry in remote_files:
            raw_rel = str(entry.get("path") or "").strip()
            if not raw_rel:
                continue
            rel = normalize_outbox_rel_path(raw_rel)
            included, reason = classify_outbox_path(
                rel,
                allowed_prefixes=self.config.allowed_outbox_prefixes,
            )
            if not included:
                assert reason is not None
                excluded_outbox_paths[rel] = reason
                continue

            vm_sha = str(entry.get("sha256") or "").strip().lower()
            local_dest = (self.config.outbox_dir / rel).resolve()
            outbox_root = self.config.outbox_dir.resolve()
            try:
                local_dest.relative_to(outbox_root)
            except ValueError as exc:
                raise DownloadIntegrityError(f"outbox_path_escape:{rel}") from exc

            if rel in downloaded_files and downloaded_files[rel] == vm_sha and local_dest.is_file():
                continue

            remote_src = f"{remote_outbox_dir.rstrip('/')}/{rel}"
            self.transport.download_file(session_name, remote_src, local_dest)
            actual_sha = sha256_file(local_dest)
            if vm_sha and actual_sha != vm_sha:
                local_dest.unlink(missing_ok=True)
                raise DownloadIntegrityError(
                    f"outbox_download_sha256_mismatch:{rel}:mac={actual_sha}:vm={vm_sha}"
                )
            downloaded_files[rel] = actual_sha
            newly_downloaded.append(rel)
        return newly_downloaded

    def _fetch_remote_status(self, session_name: str, remote_status_path: str) -> dict[str, Any]:
        local_status = self.config.run_dir / "remote_status.json"
        self.transport.download_file(session_name, remote_status_path, local_status)
        parsed = json.loads(local_status.read_text(encoding="utf-8"))
        if not isinstance(parsed, dict):
            raise TransportError("remote_status_not_an_object")
        return parsed

    def _stop_and_verify_cleanup(self, session_name: str) -> tuple[bool, bool]:
        """Mandatory `finally:` teardown: `colab stop` + `colab sessions` empty verification."""
        self.transport.stop_session(session_name)
        self.transport.verify_sessions_empty(session_name=session_name, require_all_empty=True)
        self._log(f"session_stopped_and_verified_empty:{session_name}")
        return True, True

    def _poll_loop(
        self,
        *,
        session_name: str,
        remote_status_path: str,
        remote_outbox_dir: str,
        authorized_at: str,
        cu_meter: DualCuMeter,
        session_started_mono: float,
        state: dict[str, Any],
        resume_plan: OofResumePlan | None,
    ) -> RunResult:
        """Poll detached VM every 5 min, sync outbox, emit GCS heartbeat, enforce CU cap & 45m idle."""
        downloaded_files: dict[str, str] = dict(state.get("downloaded_files") or {})
        excluded_outbox_paths: dict[str, str] = dict(state.get("excluded_outbox_paths") or {})
        last_completed_tasks: tuple[str, ...] = tuple(state.get("last_completed_tasks") or ())
        last_progress_mono = self.monotonic_fn()
        idle_alerted_at_progress = False
        poll_count = 0

        final_status = "failed"
        final_detail = ""
        session_stopped = False
        sessions_verified_empty = False
        cleanup_exc: Exception | None = None
        last_cu_check = cu_meter.evaluate(wall_s=max(0.0, self.monotonic_fn() - session_started_mono))

        try:
            while True:
                poll_count += 1
                wall_s = max(0.0, self.monotonic_fn() - session_started_mono)

                # 1. Dual CU check: wall_s/3600*2.73 AND colab usage delta (taking max).
                current_usage: ColabUsageSnapshot | None = None
                try:
                    current_usage = self.transport.query_usage()
                except Exception as exc:
                    self._log(f"usage_query_transient_error:{type(exc).__name__}:{exc}")

                last_cu_check = cu_meter.evaluate(wall_s=wall_s, current_usage=current_usage)
                append_ledger_event(
                    self.config.run_dir,
                    "poll_cu_check",
                    {"poll": poll_count, "session_name": session_name, **last_cu_check.to_dict()},
                    extra_secrets=self.config.extra_secrets_to_redact,
                )

                # 2. Write Mac GCS heartbeat (C4 contract) every poll.
                try:
                    self.heartbeat_writer.write(
                        cohort_id=self.config.cohort_id,
                        stage=f"{self.config.run_mode}_running",
                        run_key=self.config.run_key,
                        session_id=session_name,
                        authorized_at=authorized_at,
                        cu_used=last_cu_check.total_effective_cu,
                        detail=f"poll={poll_count}:downloaded={len(downloaded_files)}",
                    )
                except Exception as exc:
                    self._log(f"heartbeat_write_transient_error:{type(exc).__name__}:{exc}")

                if last_cu_check.exceeded:
                    final_status = "stopped_cu_cap"
                    final_detail = (
                        f"cu_cap_exceeded:effective={last_cu_check.total_effective_cu}"
                        f":cap={last_cu_check.stage_cu_cap}:source={last_cu_check.limiting_source}"
                    )
                    self._emit_alert(
                        code="cu_cap_exceeded",
                        message=final_detail,
                        session_name=session_name,
                        details=last_cu_check.to_dict(),
                    )
                    break

                # 3. Poll VM status.json (tolerant to transient Mac offline / network outages).
                try:
                    remote_status = self._fetch_remote_status(session_name, remote_status_path)
                except Exception as exc:
                    self._log(f"poll_status_transient_error:{type(exc).__name__}:{exc}")
                    append_ledger_event(
                        self.config.run_dir,
                        "poll_transient_error",
                        {"poll": poll_count, "error": f"{type(exc).__name__}:{exc}"},
                        extra_secrets=self.config.extra_secrets_to_redact,
                    )
                    self.sleep_fn(self.config.poll_interval_seconds)
                    continue

                remote_state = str(remote_status.get("state") or "running").strip()
                remote_files = remote_status.get("outbox_files") or []
                completed_tasks = tuple(sorted(str(t) for t in (remote_status.get("completed_tasks") or [])))

                # 4. Incrementally download completed artifacts (filtered by outbox_filter).
                newly_synced = self._sync_outbox_incremental(
                    session_name=session_name,
                    remote_outbox_dir=remote_outbox_dir,
                    remote_files=remote_files,
                    downloaded_files=downloaded_files,
                    excluded_outbox_paths=excluded_outbox_paths,
                )

                # Track task progress for 45-min idle guard.
                made_progress = bool(newly_synced) or (completed_tasks != last_completed_tasks)
                if made_progress:
                    last_completed_tasks = completed_tasks
                    last_progress_mono = self.monotonic_fn()
                    idle_alerted_at_progress = False

                state.update({
                    "downloaded_files": downloaded_files,
                    "excluded_outbox_paths": excluded_outbox_paths,
                    "last_completed_tasks": list(last_completed_tasks),
                    "active_session": {
                        "session_name": session_name,
                        "remote_status_path": remote_status_path,
                        "remote_outbox_dir": remote_outbox_dir,
                        "authorized_at": authorized_at,
                        "started_at_iso": state.get("active_session", {}).get("started_at_iso")
                        or self.now_fn().astimezone(timezone.utc).isoformat(),
                        "usage_start": (
                            {
                                "remaining_cu": cu_meter.usage_start.remaining_cu,
                                "used_cu": cu_meter.usage_start.used_cu,
                            }
                            if cu_meter.usage_start is not None
                            else None
                        ),
                    },
                })
                self._save_state(state)

                if remote_state == "completed":
                    final_status = "completed"
                    final_detail = f"completed_files={len(downloaded_files)}"
                    self.heartbeat_writer.write(
                        cohort_id=self.config.cohort_id,
                        stage=f"{self.config.run_mode}_completed",
                        run_key=self.config.run_key,
                        session_id=session_name,
                        authorized_at=authorized_at,
                        cu_used=last_cu_check.total_effective_cu,
                        detail=final_detail,
                    )
                    break

                if remote_state in ("failed", "killed_max_wall"):
                    final_status = remote_state
                    final_detail = _redact_secrets(
                        remote_status.get("error") or f"remote_state={remote_state}:rc={remote_status.get('exit_code')}",
                        extra_secrets=self.config.extra_secrets_to_redact,
                    )
                    self._emit_alert(
                        code=f"remote_{remote_state}",
                        message=final_detail,
                        session_name=session_name,
                        details={"exit_code": remote_status.get("exit_code")},
                    )
                    break

                # 5. 45-min idle progress alert (SPEC §4).
                idle_s = self.monotonic_fn() - last_progress_mono
                if idle_s >= self.config.idle_alert_seconds and not idle_alerted_at_progress:
                    idle_alerted_at_progress = True
                    self._emit_alert(
                        code="runner_idle_45m",
                        message=f"no_task_progress_for_{round(idle_s, 1)}s",
                        session_name=session_name,
                        details={
                            "idle_seconds": round(idle_s, 1),
                            "threshold_seconds": self.config.idle_alert_seconds,
                            "completed_tasks_count": len(last_completed_tasks),
                        },
                    )

                self.sleep_fn(self.config.poll_interval_seconds)
        finally:
            try:
                session_stopped, sessions_verified_empty = self._stop_and_verify_cleanup(session_name)
            except Exception as exc:
                cleanup_exc = exc
                self._log(f"session_cleanup_error:{type(exc).__name__}:{exc}")
            # Record sealed cumulative CU & clear active_session marker.
            final_wall_s = max(0.0, self.monotonic_fn() - session_started_mono)
            post_usage: ColabUsageSnapshot | None = None
            try:
                post_usage = self.transport.query_usage()
            except Exception:
                pass
            last_cu_check = cu_meter.evaluate(wall_s=final_wall_s, current_usage=post_usage)
            state["cumulative_cu"] = last_cu_check.total_effective_cu
            state["downloaded_files"] = downloaded_files
            state["excluded_outbox_paths"] = excluded_outbox_paths
            state["active_session"] = None
            self._save_state(state)
            append_ledger_event(
                self.config.run_dir,
                "session_closed",
                {
                    "session_name": session_name,
                    "status": final_status,
                    "session_stopped": session_stopped,
                    "sessions_verified_empty": sessions_verified_empty,
                    **last_cu_check.to_dict(),
                },
                extra_secrets=self.config.extra_secrets_to_redact,
            )

        if cleanup_exc is not None:
            raise SessionCleanupError(
                _redact_secrets(
                    f"cleanup_failed_after_{final_status}:{cleanup_exc}",
                    extra_secrets=self.config.extra_secrets_to_redact,
                )
            ) from cleanup_exc

        manifest_path = self._write_vm_sha256_manifest(downloaded_files)
        return RunResult(
            status=final_status,
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            run_mode=self.config.run_mode,
            session_name=session_name,
            outbox_dir=self.config.outbox_dir,
            vm_sha256_manifest_path=manifest_path,
            downloaded_files=downloaded_files,
            excluded_outbox_paths=excluded_outbox_paths,
            cu_summary=last_cu_check.to_dict(),
            alerts=list(self.alerts),
            session_stopped=session_stopped,
            sessions_verified_empty=sessions_verified_empty,
            resume_plan=resume_plan,
            detail=final_detail,
        )

    def run(
        self,
        *,
        auth_grant: AuthGrant,
        stage_items: Sequence[StageItem],
        session_name: str,
        vm_env: Mapping[str, str] | None = None,
        code_tar_override: CodeTarResult | None = None,
        skip_env_probe: bool = False,
    ) -> RunResult:
        """Execute a full R33 Colab session with pre-VM guards, single-use auth, staging, and poll."""
        self.config.run_dir.mkdir(parents=True, exist_ok=True)
        self.config.stage_dir.mkdir(parents=True, exist_ok=True)

        # 1. Pre-VM D3 zero-credential check.
        assert_zero_vm_credentials(
            vm_env=vm_env or {},
            staged_paths=[item.rel_path for item in stage_items],
        )

        # 2. Build/verify producer-SHA code tar on Mac & check Image.from_id == lock receipt (BEFORE opening VM).
        code_tar = code_tar_override or build_producer_code_tar(
            self.config.repo_root,
            self.config.producer_source_sha,
            self.config.stage_dir / "code.tar",
        )
        lock_image_id = load_lock_receipt_image_id(self.config.lock_receipt_path)
        if code_tar.modal_app_image_id != lock_image_id:
            raise ImageIdMismatchError(
                f"modal_image_id_mismatch:modal_app={code_tar.modal_app_image_id}:lock_receipt={lock_image_id}"
            )

        # 3. Write or verify immutable `run.json` (version freeze across resumes; fail-closed on drift).
        candidate_record = ImmutableRunRecord(
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            run_mode=self.config.run_mode,
            stage=self.config.stage,
            producer_source_sha=self.config.producer_source_sha,
            request_sha256=self.config.request_sha256,
            lock_sha256=self.config.lock_sha256,
            code_tar_sha256=code_tar.tar_sha256,
            shim_sha256=self.config.shim_sha256,
            image_id=lock_image_id,
            stage_cu_cap=self.config.stage_cu_cap,
            max_vm_wall_s=self.config.max_vm_wall_s,
            idle_alert_seconds=int(self.config.idle_alert_seconds),
            created_at=self.now_fn().astimezone(timezone.utc).isoformat(),
        )
        persisted_record, _ = write_or_verify_run_json(self.config.run_dir, candidate_record)

        # 4. Validate D5 AuthGrant (persisted grant_id uniqueness + run_key/request_sha256 check).
        state = self._load_state()
        used_grants: list[str] = list(state.get("used_grant_ids") or [])
        if auth_grant.grant_id in used_grants:
            raise AuthGrantExhaustedError(
                f"auth_grant_already_used_in_run_state:{auth_grant.grant_id}"
            )
        if auth_grant.run_key != self.config.run_key:
            raise AuthGrantMismatchError(
                f"auth_grant_run_key_mismatch:grant={auth_grant.run_key}:expected={self.config.run_key}"
            )
        if auth_grant.request_sha256.lower() != self.config.request_sha256.lower():
            raise AuthGrantMismatchError("auth_grant_request_sha256_mismatch")
        if auth_grant.consumed:
            raise AuthGrantExhaustedError(
                f"auth_grant_already_consumed:{auth_grant.grant_id}:one_colab_new_per_grant"
            )

        # 5. Compute resume plan (complete windows only for OOF; full rerun for full-fit).
        if self.config.run_mode == "oof":
            resume_plan = select_oof_resume_artifacts(
                self.config.outbox_dir,
                cohort_id=self.config.cohort_id,
                prep_prefix=self.config.prep_prefix,
                required_families=self.config.required_families,
                window_ids=self.config.window_ids,
                allowed_outbox_prefixes=self.config.allowed_outbox_prefixes,
            )
        else:
            resume_plan = select_full_fit_resume_artifacts()

        # Package staged inputs tar (verifying Mac-side SHA-256 of every staged file BEFORE opening VM).
        inputs_tar = self.config.stage_dir / "staged_inputs.tar"
        inputs_tar_sha = _package_stage_tar(stage_items, inputs_tar)

        resume_tar: Path | None = None
        resume_tar_sha: str | None = None
        if resume_plan.staged_rel_paths:
            resume_items = [
                StageItem(
                    rel_path=rel,
                    local_path=self.config.outbox_dir / rel,
                    sha256=sha256_file(self.config.outbox_dir / rel),
                    category="resume",
                )
                for rel in resume_plan.staged_rel_paths
            ]
            assert_zero_vm_credentials(vm_env={}, staged_paths=[i.rel_path for i in resume_items])
            resume_tar = self.config.stage_dir / "resume_artifacts.tar"
            resume_tar_sha = _package_stage_tar(resume_items, resume_tar)

        # 6. D9: Wait for L4 availability (every 30m, max 6h, NEVER fallback to A100).
        if not self._wait_for_l4_capacity(authorized_at=auth_grant.authorized_at):
            return RunResult(
                status="l4_unavailable_6h",
                run_key=self.config.run_key,
                cohort_id=self.config.cohort_id,
                run_mode=self.config.run_mode,
                session_name=None,
                outbox_dir=self.config.outbox_dir,
                vm_sha256_manifest_path=None,
                downloaded_files=dict(state.get("downloaded_files") or {}),
                excluded_outbox_paths=dict(state.get("excluded_outbox_paths") or {}),
                cu_summary={
                    "total_effective_cu": float(state.get("cumulative_cu") or 0.0),
                    "stage_cu_cap": persisted_record.stage_cu_cap,
                    "exceeded": False,
                },
                alerts=list(self.alerts),
                session_stopped=False,
                sessions_verified_empty=True,
                resume_plan=resume_plan,
                detail="l4_unavailable_6h",
            )

        # 7. Consume AuthGrant (strictly 1 `colab new` per grant, 0 automatic retries).
        grant_id = auth_grant.consume_for_session_creation(
            expected_run_key=self.config.run_key,
            expected_request_sha256=self.config.request_sha256,
        )
        used_grants.append(grant_id)
        state["used_grant_ids"] = used_grants
        self._save_state(state)

        usage_start: ColabUsageSnapshot | None = None
        try:
            usage_start = self.transport.query_usage()
        except Exception as exc:
            self._log(f"initial_usage_query_skipped:{type(exc).__name__}:{exc}")

        self.transport.create_session(session_name, gpu_type=ALLOWED_GPU_TYPE)
        session_started_mono = self.monotonic_fn()
        cu_meter = DualCuMeter(
            stage_cu_cap=persisted_record.stage_cu_cap,
            usage_start=usage_start,
            cumulative_prior_cu=float(state.get("cumulative_cu") or 0.0),
        )
        append_ledger_event(
            self.config.run_dir,
            "session_created",
            {
                "session_name": session_name,
                "grant_id": grant_id,
                "gpu_type": ALLOWED_GPU_TYPE,
                "complete_windows_staged": list(resume_plan.complete_windows),
                "partial_windows_skipped": list(resume_plan.partial_windows_skipped),
            },
            extra_secrets=self.config.extra_secrets_to_redact,
        )

        remote_root = self.config.remote_root.rstrip("/")
        remote_status_path = f"{remote_root}/work/status.json"
        remote_outbox_dir = f"{remote_root}/outbox"

        # From this point forward, a Colab VM exists: ANY failure MUST run `colab stop` + verify empty.
        launched = False
        try:
            self.heartbeat_writer.write(
                cohort_id=self.config.cohort_id,
                stage="staging",
                run_key=self.config.run_key,
                session_id=session_name,
                authorized_at=auth_grant.authorized_at,
                cu_used=cu_meter.cumulative_prior_cu,
            )

            # 8. Upload code tar, staged inputs, and complete-window resume tar (chunked > 32 MiB).
            code_parts = self.transport.upload_chunked(
                session_name, code_tar.tar_path, "/content", self.config.stage_dir / "chunks_code"
            )
            inputs_parts = self.transport.upload_chunked(
                session_name, inputs_tar, "/content", self.config.stage_dir / "chunks_inputs"
            )
            resume_parts: list[str] = []
            if resume_tar is not None:
                resume_parts = self.transport.upload_chunked(
                    session_name, resume_tar, "/content", self.config.stage_dir / "chunks_resume"
                )

            unpack_script = self.config.stage_dir / "prepare_vm.py"
            unpack_script.write_text(
                _render_stage_unpack_script(
                    remote_root=remote_root,
                    code_tar_sha256=code_tar.tar_sha256,
                    code_parts=code_parts,
                    inputs_tar_sha256=inputs_tar_sha,
                    inputs_parts=inputs_parts,
                    resume_tar_sha256=resume_tar_sha,
                    resume_parts=resume_parts,
                ),
                encoding="utf-8",
            )
            rc, timed_out, out, err = self.transport.exec_script(
                session_name, unpack_script, timeout=self.transport.cli_timeout_s
            )
            sentinel = _parse_last_json_obj(out)
            if timed_out or rc != 0 or not (sentinel and sentinel.get("ok") is True):
                detail = _redact_secrets(err or out, extra_secrets=self.config.extra_secrets_to_redact)[-800:]
                raise StagingVerificationError(f"vm_stage_unpack_failed:rc={rc}:timed_out={timed_out}:{detail}")

            # 9. Optional VM env probe (validates lock parity before launching heavy training).
            if not skip_env_probe:
                probe_script = self.config.stage_dir / "run_probe.py"
                probe_script.write_text(
                    "import json, os, subprocess, sys\n"
                    f"CMD = {json.dumps(list(self.config.env_probe_command))}\n"
                    f"CWD = {json.dumps(remote_root + '/code')}\n"
                    "proc = subprocess.run(CMD, cwd=CWD, capture_output=True, text=True)\n"
                    "if proc.stdout: print(proc.stdout)\n"
                    "if proc.returncode != 0 and proc.stderr: print(proc.stderr, file=sys.stderr)\n"
                    "sys.exit(proc.returncode)\n",
                    encoding="utf-8",
                )
                p_rc, p_to, p_out, p_err = self.transport.exec_script(
                    session_name, probe_script, timeout=min(300.0, self.transport.cli_timeout_s)
                )
                if p_to or p_rc != 0:
                    detail = _redact_secrets(p_err or p_out, extra_secrets=self.config.extra_secrets_to_redact)[-800:]
                    raise RunnerError(f"vm_env_probe_failed:rc={p_rc}:timed_out={p_to}:{detail}")

            # 10. Launch detached VM job (setsid/SIGHUP-immune + 30h hard self-kill).
            launcher_script = self.config.stage_dir / f"launch_{self.config.run_key}.py"
            launcher_script.write_text(
                _render_detached_launcher_script(
                    remote_root=remote_root,
                    run_key=self.config.run_key,
                    cohort_id=self.config.cohort_id,
                    run_mode=self.config.run_mode,
                    producer_source_sha=self.config.producer_source_sha,
                    max_vm_wall_s=self.config.max_vm_wall_s,
                    entrypoint=self.config.vm_entrypoint,
                ),
                encoding="utf-8",
            )
            l_rc, l_to, l_out, l_err = self.transport.exec_script(
                session_name, launcher_script, timeout=min(180.0, self.transport.cli_timeout_s)
            )
            l_sentinel = _parse_last_json_obj(l_out)
            if l_to or l_rc != 0 or not (l_sentinel and l_sentinel.get("ok") is True):
                detail = _redact_secrets(l_err or l_out, extra_secrets=self.config.extra_secrets_to_redact)[-800:]
                raise RunnerError(f"vm_detached_launch_failed:rc={l_rc}:timed_out={l_to}:{detail}")

            state["active_session"] = {
                "session_name": session_name,
                "remote_status_path": remote_status_path,
                "remote_outbox_dir": remote_outbox_dir,
                "authorized_at": auth_grant.authorized_at,
                "started_at_iso": self.now_fn().astimezone(timezone.utc).isoformat(),
                "usage_start": (
                    {
                        "remaining_cu": usage_start.remaining_cu,
                        "used_cu": usage_start.used_cu,
                    }
                    if usage_start is not None
                    else None
                ),
            }
            self._save_state(state)
            launched = True
        finally:
            if not launched:
                try:
                    self._stop_and_verify_cleanup(session_name)
                except Exception as cleanup_err:
                    self._log(f"pre_launch_cleanup_error:{cleanup_err}")
                    raise

        # 11. Hand off to 5-min poll loop (which owns `finally: colab stop` + `colab sessions` verification).
        return self._poll_loop(
            session_name=session_name,
            remote_status_path=remote_status_path,
            remote_outbox_dir=remote_outbox_dir,
            authorized_at=auth_grant.authorized_at,
            cu_meter=cu_meter,
            session_started_mono=session_started_mono,
            state=state,
            resume_plan=resume_plan,
        )

    def reconnect(
        self,
        *,
        code_tar_sha256: str,
        image_id: str | None = None,
    ) -> RunResult:
        """Reconnect Mac to an already-running detached Colab session (e.g. after 30-min Mac offline).

        Does NOT call `colab new` and does NOT require a new `AuthGrant`. Verifies frozen
        `run.json` versions before resuming the 5-min poll & incremental outbox download loop.
        """
        resolved_image_id = image_id or load_lock_receipt_image_id(self.config.lock_receipt_path)
        candidate_record = ImmutableRunRecord(
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            run_mode=self.config.run_mode,
            stage=self.config.stage,
            producer_source_sha=self.config.producer_source_sha,
            request_sha256=self.config.request_sha256,
            lock_sha256=self.config.lock_sha256,
            code_tar_sha256=code_tar_sha256,
            shim_sha256=self.config.shim_sha256,
            image_id=resolved_image_id,
            stage_cu_cap=self.config.stage_cu_cap,
            max_vm_wall_s=self.config.max_vm_wall_s,
            idle_alert_seconds=int(self.config.idle_alert_seconds),
        )
        persisted_record, created = write_or_verify_run_json(self.config.run_dir, candidate_record)
        if created:
            raise RunnerError("reconnect_requires_existing_run_json")

        state = self._load_state()
        active = state.get("active_session")
        if not isinstance(active, dict) or not active.get("session_name"):
            raise RunnerError("reconnect_no_active_session_recorded")

        session_name = str(active["session_name"])
        live_sessions = self.transport.list_sessions()
        if session_name not in live_sessions:
            state["active_session"] = None
            self._save_state(state)
            return RunResult(
                status="session_lost",
                run_key=self.config.run_key,
                cohort_id=self.config.cohort_id,
                run_mode=self.config.run_mode,
                session_name=session_name,
                outbox_dir=self.config.outbox_dir,
                vm_sha256_manifest_path=self._write_vm_sha256_manifest(state.get("downloaded_files") or {}),
                downloaded_files=dict(state.get("downloaded_files") or {}),
                excluded_outbox_paths=dict(state.get("excluded_outbox_paths") or {}),
                cu_summary={
                    "total_effective_cu": float(state.get("cumulative_cu") or 0.0),
                    "stage_cu_cap": persisted_record.stage_cu_cap,
                    "exceeded": False,
                },
                alerts=list(self.alerts),
                session_stopped=True,
                sessions_verified_empty=len(live_sessions) == 0,
                detail=f"session_not_found_on_reconnect:{session_name}",
            )

        started_dt = _parse_iso_utc(active.get("started_at_iso"))
        elapsed_before_reconnect = 0.0
        if started_dt is not None:
            elapsed_before_reconnect = max(
                0.0,
                (self.now_fn().astimezone(timezone.utc) - started_dt).total_seconds(),
            )
        reconstructed_start_mono = self.monotonic_fn() - elapsed_before_reconnect

        raw_usage_start = active.get("usage_start")
        usage_start = (
            ColabUsageSnapshot(
                remaining_cu=raw_usage_start.get("remaining_cu"),
                used_cu=raw_usage_start.get("used_cu"),
            )
            if isinstance(raw_usage_start, dict)
            else None
        )
        cu_meter = DualCuMeter(
            stage_cu_cap=persisted_record.stage_cu_cap,
            usage_start=usage_start,
            cumulative_prior_cu=float(state.get("cumulative_cu") or 0.0),
        )
        append_ledger_event(
            self.config.run_dir,
            "session_reconnected",
            {
                "session_name": session_name,
                "elapsed_before_reconnect_s": round(elapsed_before_reconnect, 1),
            },
            extra_secrets=self.config.extra_secrets_to_redact,
        )
        return self._poll_loop(
            session_name=session_name,
            remote_status_path=str(active["remote_status_path"]),
            remote_outbox_dir=str(active["remote_outbox_dir"]),
            authorized_at=str(active.get("authorized_at") or ""),
            cu_meter=cu_meter,
            session_started_mono=reconstructed_start_mono,
            state=state,
            resume_plan=None,
        )
