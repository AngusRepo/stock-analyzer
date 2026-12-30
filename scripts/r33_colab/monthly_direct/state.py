"""Per-run persistent state, frozen target lock, saved inputs (F1), immutable receipt (F2), and supervisor lock.

All state files are written atomically with 0600 permissions inside `<runs_root>/<run_key>/`.
"""
from __future__ import annotations

from datetime import datetime, timezone
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import tempfile
from typing import Any, Mapping

from scripts.r33_colab.poller.c3_adapter import atomic_write_json_0600
from scripts.r33_colab.poller.keychain import read_verified_private_json

from .config import (
    MonthlyDirectError,
    RequestKind,
    TargetKind,
    validate_target_and_cohort,
)

TARGET_LOCK_FILENAME = "target_lock.json"
MONTHLY_STATE_FILENAME = "monthly_direct_state.json"
PREPARE_STATUS_FILENAME = "prepare_status.json"
SAVED_INPUTS_DIRNAME = "monthly_direct_saved"
SAVED_INPUTS_MANIFEST_FILENAME = "saved_inputs_manifest.json"
PUBLISH_RECEIPT_FILENAME = "monthly_direct_publish_receipt.json"
SUPERVISOR_LOCK_FILENAME = ".monthly_direct_supervisor.lock"

TARGET_LOCK_SCHEMA = "r33-monthly-direct-target-lock-v1"
MONTHLY_STATE_SCHEMA = "r33-monthly-direct-state-v1"
PREPARE_STATUS_SCHEMA = "r33-monthly-direct-prepare-status-v1"
SAVED_INPUTS_SCHEMA = "r33-monthly-direct-saved-inputs-v1"


def utc_now_iso(now_utc: datetime | None = None) -> str:
    return (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()


def sha256_bytes_hex(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def atomic_write_bytes_0600(path: Path, raw: bytes) -> None:
    """Atomically write raw bytes with 0600 permissions."""
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    fd, tmp_name = tempfile.mkstemp(
        prefix=".r33_md_",
        suffix=".tmp",
        dir=str(path.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        os.chmod(path, 0o600)
    except BaseException:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def run_dir_for(runs_root: Path, run_key: str) -> Path:
    clean_key = str(run_key or "").strip()
    if not clean_key or "/" in clean_key or "\\" in clean_key or clean_key in {".", ".."}:
        raise MonthlyDirectError("invalid_run_key", f"Invalid run_key: {run_key!r}")
    return Path(runs_root) / clean_key


def ensure_private_run_dir(runs_root: Path, run_key: str) -> Path:
    root = Path(runs_root)
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    rdir = run_dir_for(root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    for d in (root, rdir):
        try:
            if d.stat().st_uid == os.geteuid():
                os.chmod(d, 0o700)
        except OSError:
            pass
    return rdir


def target_lock_path(run_dir: Path) -> Path:
    return Path(run_dir) / TARGET_LOCK_FILENAME


def monthly_state_path(run_dir: Path) -> Path:
    return Path(run_dir) / MONTHLY_STATE_FILENAME


def prepare_status_path(run_dir: Path) -> Path:
    return Path(run_dir) / PREPARE_STATUS_FILENAME


def saved_inputs_dir(run_dir: Path) -> Path:
    return Path(run_dir) / SAVED_INPUTS_DIRNAME


def saved_inputs_manifest_path(run_dir: Path) -> Path:
    return saved_inputs_dir(run_dir) / SAVED_INPUTS_MANIFEST_FILENAME


def publish_receipt_path(run_dir: Path) -> Path:
    return Path(run_dir) / PUBLISH_RECEIPT_FILENAME


def supervisor_lock_path(run_dir: Path) -> Path:
    return Path(run_dir) / SUPERVISOR_LOCK_FILENAME


def read_target_lock(run_dir: Path) -> dict[str, Any] | None:
    p = target_lock_path(run_dir)
    if not p.exists():
        return None
    try:
        doc = read_verified_private_json(
            p,
            expected_mode=0o600,
            label="monthly_direct_target_lock",
        )
    except Exception as exc:
        raise MonthlyDirectError(
            "target_lock_unreadable",
            f"Failed to read frozen target_lock.json: {type(exc).__name__}",
        ) from None
    if not isinstance(doc, dict):
        raise MonthlyDirectError("target_lock_invalid", "target_lock.json must be a JSON object")
    return doc


def write_or_verify_target_lock(
    run_dir: Path,
    *,
    target: TargetKind,
    cohort_id: str,
    run_key: str,
    request_kind: RequestKind,
    request_sha256: str,
    request_path: str,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Freeze target/cohort/run_key/request_sha256 into target_lock.json; fail closed on mismatch (E1)."""
    validated_target, shadow_prefix = validate_target_and_cohort(target=target, cohort_id=cohort_id)
    existing = read_target_lock(run_dir)
    if existing is not None:
        mismatches: list[str] = []
        if str(existing.get("target") or "").strip().lower() != validated_target:
            mismatches.append(f"target:{existing.get('target')}!={validated_target}")
        if str(existing.get("cohort_id") or "").strip() != cohort_id:
            mismatches.append("cohort_id_mismatch")
        if str(existing.get("run_key") or "").strip() != run_key:
            mismatches.append("run_key_mismatch")
        if str(existing.get("request_kind") or "").strip() != request_kind:
            mismatches.append("request_kind_mismatch")
        if str(existing.get("request_sha256") or "").strip().lower() != request_sha256.lower():
            mismatches.append("request_sha256_mismatch")
        if existing.get("shadow_prefix") != shadow_prefix:
            mismatches.append("shadow_prefix_mismatch")
        if mismatches:
            raise MonthlyDirectError(
                "target_lock_conflict",
                f"Run directory target_lock.json conflicts with requested operation: {mismatches}",
                details={"mismatches": mismatches},
            )
        return existing

    doc = {
        "schema_version": TARGET_LOCK_SCHEMA,
        "target": validated_target,
        "shadow_prefix": shadow_prefix,
        "cohort_id": cohort_id,
        "run_key": run_key,
        "request_kind": request_kind,
        "request_sha256": request_sha256.lower(),
        "request_path": request_path,
        "runs_root": str(Path(run_dir).parent.resolve()),
        "frozen_at": utc_now_iso(now_utc),
    }
    atomic_write_json_0600(target_lock_path(run_dir), doc)
    return doc


def read_monthly_state(run_dir: Path) -> dict[str, Any] | None:
    p = monthly_state_path(run_dir)
    if not p.exists():
        return None
    try:
        doc = read_verified_private_json(
            p,
            expected_mode=0o600,
            label="monthly_direct_state",
        )
    except Exception:
        return None
    return doc if isinstance(doc, dict) else None


def write_monthly_state(run_dir: Path, payload: Mapping[str, Any], *, now_utc: datetime | None = None) -> dict[str, Any]:
    doc = dict(payload)
    doc["schema_version"] = MONTHLY_STATE_SCHEMA
    doc["updated_at"] = utc_now_iso(now_utc)
    atomic_write_json_0600(monthly_state_path(run_dir), doc)
    return doc


def merge_monthly_state(
    run_dir: Path,
    updates: Mapping[str, Any],
    *,
    fallback_base: Mapping[str, Any] | None = None,
    preserve_existing_keys: tuple[str, ...] = (),
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Re-read latest on-disk monthly_direct_state.json under brief flock and merge without clobbering (CR r2 S3)."""
    rdir = Path(run_dir)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_file = rdir / ".monthly_direct_state.lock"
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(lock_file), flags, 0o600)
    try:
        os.fchmod(fd, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX)
        latest = read_monthly_state(rdir)
        base = dict(latest) if isinstance(latest, dict) else dict(fallback_base or {})
        preserved = set(preserve_existing_keys)
        for key, value in updates.items():
            if key in preserved and key in base and base[key] is not None:
                continue
            base[key] = value
        return write_monthly_state(rdir, base, now_utc=now_utc)
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass


def read_prepare_status(run_dir: Path) -> dict[str, Any] | None:
    p = prepare_status_path(run_dir)
    if not p.exists():
        return None
    try:
        doc = read_verified_private_json(
            p,
            expected_mode=0o600,
            label="monthly_direct_prepare_status",
        )
    except Exception:
        return None
    return doc if isinstance(doc, dict) else None


def write_prepare_status(run_dir: Path, payload: Mapping[str, Any], *, now_utc: datetime | None = None) -> dict[str, Any]:
    doc = dict(payload)
    doc["schema_version"] = PREPARE_STATUS_SCHEMA
    doc["updated_at"] = utc_now_iso(now_utc)
    atomic_write_json_0600(prepare_status_path(run_dir), doc)
    return doc


def read_saved_inputs_manifest(run_dir: Path) -> dict[str, Any] | None:
    p = saved_inputs_manifest_path(run_dir)
    if not p.exists():
        return None
    try:
        doc = read_verified_private_json(
            p,
            expected_mode=0o600,
            label="monthly_direct_saved_inputs_manifest",
        )
    except Exception:
        return None
    return doc if isinstance(doc, dict) else None


def has_prior_run(run_dir: Path) -> bool:
    """Return True iff `<run_dir>` has evidence of an already-started/booted run (distinct from prepare-only)."""
    rdir = Path(run_dir)
    if not rdir.is_dir():
        return False
    if (rdir / "session_state.json").is_file() or (rdir / "run.json").is_file():
        return True
    if (rdir / "cu_ledger.jsonl").is_file():
        return True
    poller_sessions = rdir / "poller_sessions"
    if poller_sessions.is_dir():
        # Card #1042 CR r2 必修 2 / SA Ruling #3: An empty `poller_sessions/<session>/` dir
        # (or one containing only a stage manifest with zero worker/session artifacts) is NOT a prior run!
        session_evidence_files = ("job_spec.json", "status.json", "receipt.json", "worker.log")
        try:
            for child in poller_sessions.iterdir():
                if child.name.startswith("."):
                    continue
                if child.is_dir():
                    if any((child / fname).is_file() for fname in session_evidence_files):
                        return True
        except OSError:
            return True
    mstate = read_monthly_state(rdir)
    if isinstance(mstate, Mapping):
        if mstate.get("active_session_id") or mstate.get("authorized_at") or mstate.get("sessions"):
            return True
        phase = str(mstate.get("phase") or "").strip().lower()
        if phase in {
            "starting",
            "running",
            "running_without_supervisor",
            "interrupted",
            "failed",
            "completed",
            "published",
        }:
            return True
    return False


class SupervisorLock:
    """Non-blocking exclusive fcntl lock enforcing at most one supervisor per run_key (B7)."""

    def __init__(self, run_dir: Path) -> None:
        self.lock_path = supervisor_lock_path(run_dir)
        self._fd: int | None = None

    def acquire(self) -> bool:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(str(self.lock_path), flags, 0o600)
        try:
            os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES) or isinstance(
                exc, BlockingIOError
            ):
                return False
            raise MonthlyDirectError(
                "supervisor_lock_error",
                f"Failed to acquire supervisor lock: errno={exc.errno}",
            ) from None
        self._fd = fd
        try:
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            os.fsync(fd)
        except OSError:
            pass
        return True

    def release(self) -> None:
        if self._fd is not None:
            try:
                fcntl.flock(self._fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.release()


def is_supervisor_lock_held(run_dir: Path) -> bool:
    """Non-blocking probe checking whether another supervisor process holds the lock."""
    p = supervisor_lock_path(run_dir)
    if not p.exists():
        return False
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    fd: int | None = None
    try:
        fd = os.open(str(p), flags, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES) or isinstance(
                exc, BlockingIOError
            ):
                return True
            return False
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        return False
    except OSError:
        return False
    finally:
        if fd is not None:
            os.close(fd)
