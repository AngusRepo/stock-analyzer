"""C3↔C7 detached subprocess adapter and read-only CU balance provider.

Implements the SA 2026-12-16 specification (SPEC §9):
- Wraps C3's blocking ``R33ColabRunner.run()`` inside a detached subprocess
  (``start_new_session=True`` / POSIX ``setsid``) so 5-minute launchd poller
  exits never terminate a running Colab session monitor.
- Exposes non-blocking ``start_session`` / ``poll_session`` to ``ColabPoller``.
- Maps C7 ``AuthorizationGrant`` fields to C3 ``AuthGrant`` fields:
    - ``author_login`` -> ``authorized_by``
    - ``action`` (``go`` / ``resume``) -> ``grant_kind`` (``initial`` / ``resume``)
- Never writes TOTP codes, Keychain secrets, or GCS bucket names to job specs,
  status files, or subprocess argv.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from typing import Any, Callable, Literal, Mapping, Sequence, TYPE_CHECKING

from .auth_store import AuthorizationGrant
from .keychain import DEFAULT_BUCKET_NAME_ACCOUNT, DEFAULT_KEYCHAIN_SERVICE
from .redact import redact_sensitive_text

if TYPE_CHECKING:
    from .poller import (
        CuBalanceSnapshot,
        ExternalRequest,
        RunnerSessionResult,
        RunnerState,
        RunnerStatus,
    )

ADAPTER_STATUS_SCHEMA_VERSION = "r33-colab-c3-adapter-status-v1"
ADAPTER_JOB_SPEC_SCHEMA_VERSION = "r33-colab-c3-adapter-job-v1"

C3_GRANT_KIND_MAP: dict[str, Literal["initial", "resume"]] = {
    "go": "initial",
    "resume": "resume",
}

_SAFE_SESSION_TOKEN_RE = re.compile(r"[^a-z0-9-]+")
_COLAB_USAGE_BALANCE_RE = re.compile(
    r"Current balance:\s*([0-9]+(?:\.[0-9]+)?)\s*compute units",
    re.IGNORECASE,
)


def map_poller_grant_to_c3_grant_dict(grant: AuthorizationGrant) -> dict[str, Any]:
    """Convert C7 ``AuthorizationGrant`` to C3 ``AuthGrant`` constructor kwargs (SPEC §9)."""
    if grant.action not in C3_GRANT_KIND_MAP:
        raise ValueError(f"unsupported_grant_action:{grant.action!r}")
    return {
        "grant_id": str(grant.grant_id),
        "run_key": str(grant.run_key),
        "request_sha256": str(grant.request_sha256),
        "authorized_by": str(grant.author_login),
        "authorized_at": str(grant.authorized_at),
        "grant_kind": C3_GRANT_KIND_MAP[grant.action],
    }


def map_c3_status_to_poller_state(c3_status: str) -> RunnerState:
    """Map C3 ``RunResult.status`` to C7 ``RunnerState`` (fail-closed on unknown)."""
    normalized = str(c3_status or "").strip().lower()
    if normalized == "completed":
        return "completed"
    if normalized in {"session_lost", "killed_max_wall"}:
        return "interrupted"
    if normalized in {"failed", "stopped_cu_cap", "l4_unavailable_6h"}:
        return "failed"
    return "failed"


def build_c3_session_name(request: ExternalRequest, grant: AuthorizationGrant) -> str:
    """Build a deterministic, CLI-safe Colab session name unique to this grant."""
    kind_slug = "oof" if request.request_kind == "oof" else "ff"
    cohort_clean = _SAFE_SESSION_TOKEN_RE.sub("-", request.cohort_id.lower()).strip("-")
    cohort_tail = cohort_clean[-18:].strip("-") or "cohort"
    grant_clean = _SAFE_SESSION_TOKEN_RE.sub("", grant.grant_id.lower())
    grant_tail = grant_clean[-10:] or "grant"
    return f"r33-{kind_slug}-{cohort_tail}-{grant_tail}"


def atomic_write_json_0600(path: Path, payload: Mapping[str, Any]) -> None:
    """Atomically write JSON with 0600 permissions (temp file + fsync + os.replace)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(dict(payload), sort_keys=True, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=".r33_c3_adapter_",
        suffix=".tmp",
        dir=str(path.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        os.chmod(path, 0o600)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise


def _default_pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _utc_now_iso(now_fn: Callable[[], datetime] | None = None) -> str:
    dt = (now_fn() if now_fn is not None else datetime.now(timezone.utc)).astimezone(timezone.utc)
    return dt.isoformat()


@dataclass(frozen=True)
class C3AdapterConfig:
    """Non-secret configuration for launching C3 ``R33ColabRunner`` as a detached worker."""

    runs_root: Path
    repo_root: Path
    lock_receipt_path: Path | None = None
    lock_sha256: str = ""
    shim_sha256: str = ""
    producer_source_sha: str = ""
    stage_oof: str = "monthly_oof"
    stage_full_fit: str = "monthly_full_fit"
    stage_items_manifest: Path | None = None
    keychain_service: str = DEFAULT_KEYCHAIN_SERVICE
    bucket_keychain_account: str = DEFAULT_BUCKET_NAME_ACCOUNT
    python_bin: str = sys.executable
    worker_module: str = "scripts.r33_colab.poller.c3_worker"
    extra_runner_config: dict[str, Any] = field(default_factory=dict)


PopenFn = Callable[..., Any]
PidAliveFn = Callable[[int], bool]


class DetachedC3RunnerAdapter:
    """Non-blocking ``RunnerClient`` that spawns C3 ``R33ColabRunner.run()`` in a detached process."""

    def __init__(
        self,
        config: C3AdapterConfig,
        *,
        bucket_names: Sequence[str] = (),
        popen_fn: PopenFn = subprocess.Popen,
        pid_alive_fn: PidAliveFn = _default_pid_alive,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self._config = config
        self._bucket_names = tuple(b for b in bucket_names if b)
        self._popen = popen_fn
        self._pid_alive = pid_alive_fn
        self._now_fn = now_fn

    def _session_dir(self, run_key: str, session_id: str) -> Path:
        return Path(self._config.runs_root) / run_key / "poller_sessions" / session_id

    def _status_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "status.json"

    def _job_spec_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "job_spec.json"

    def _worker_log_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "worker.log"

    def _read_c3_cumulative_cu(self, run_key: str) -> float | None:
        state_path = Path(self._config.runs_root) / run_key / "session_state.json"
        if not state_path.exists():
            return None
        try:
            data = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception:
            return None
        if not isinstance(data, dict):
            return None
        raw = data.get("cumulative_cu")
        if raw is None:
            return None
        try:
            return float(raw)
        except (TypeError, ValueError):
            return None

    def _build_job_spec(
        self,
        *,
        session_id: str,
        request: ExternalRequest,
        grant: AuthorizationGrant,
    ) -> dict[str, Any]:
        stage = (
            self._config.stage_oof
            if request.request_kind == "oof"
            else self._config.stage_full_fit
        )
        producer_sha = (
            self._config.producer_source_sha
            or str(request.payload.get("producer_source_sha") or "").strip()
        )
        c3_grant = map_poller_grant_to_c3_grant_dict(grant)
        return {
            "schema_version": ADAPTER_JOB_SPEC_SCHEMA_VERSION,
            "session_id": session_id,
            "run_key": request.run_key,
            "cohort_id": request.cohort_id,
            "request_kind": request.request_kind,
            "request_path": request.request_path,
            "request_sha256": request.request_sha256,
            "stage": stage,
            "producer_source_sha": producer_sha,
            "lock_sha256": self._config.lock_sha256,
            "shim_sha256": self._config.shim_sha256,
            "lock_receipt_path": (
                str(self._config.lock_receipt_path)
                if self._config.lock_receipt_path is not None
                else None
            ),
            "stage_items_manifest": (
                str(self._config.stage_items_manifest)
                if self._config.stage_items_manifest is not None
                else None
            ),
            "repo_root": str(self._config.repo_root),
            "runs_root": str(self._config.runs_root),
            "keychain_service": self._config.keychain_service,
            "bucket_keychain_account": self._config.bucket_keychain_account,
            "c3_grant": c3_grant,
            "extra_runner_config": dict(self._config.extra_runner_config),
            "status_path": str(self._status_path(request.run_key, session_id)),
            "created_at": _utc_now_iso(self._now_fn),
        }

    def start_session(
        self,
        request: ExternalRequest,
        grant: AuthorizationGrant,
    ) -> RunnerSessionResult:
        from .poller import RunnerSessionResult

        session_id = build_c3_session_name(request, grant)
        session_dir = self._session_dir(request.run_key, session_id)
        session_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(session_dir, 0o700)
        except OSError:
            pass

        job_spec_path = self._job_spec_path(request.run_key, session_id)
        status_path = self._status_path(request.run_key, session_id)
        log_path = self._worker_log_path(request.run_key, session_id)

        job_spec = self._build_job_spec(session_id=session_id, request=request, grant=grant)
        atomic_write_json_0600(job_spec_path, job_spec)

        now_iso = _utc_now_iso(self._now_fn)
        initial_status: dict[str, Any] = {
            "schema_version": ADAPTER_STATUS_SCHEMA_VERSION,
            "session_id": session_id,
            "run_key": request.run_key,
            "cohort_id": request.cohort_id,
            "request_kind": request.request_kind,
            "status": "running",
            "c3_status": "starting",
            "pid": None,
            "cu_used": None,
            "detail": "spawning_detached_c3_worker",
            "updated_at": now_iso,
        }
        atomic_write_json_0600(status_path, initial_status)

        cmd = [
            self._config.python_bin,
            "-m",
            self._config.worker_module,
            "--job-spec",
            str(job_spec_path),
        ]

        try:
            log_fd = os.open(str(log_path), os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
            try:
                os.fchmod(log_fd, 0o600)
                with os.fdopen(log_fd, "ab") as log_handle:
                    proc = self._popen(
                        cmd,
                        cwd=str(self._config.repo_root),
                        stdin=subprocess.DEVNULL,
                        stdout=log_handle,
                        stderr=subprocess.STDOUT,
                        start_new_session=True,
                        close_fds=True,
                    )
            except Exception:
                # fdopen closes log_fd on normal exit; if os.fchmod failed before fdopen, close it.
                raise
        except Exception as exc:
            safe_err = redact_sensitive_text(str(exc), bucket_names=self._bucket_names)
            failed_status = dict(initial_status)
            failed_status["status"] = "failed"
            failed_status["c3_status"] = "spawn_failed"
            failed_status["detail"] = f"detached_worker_spawn_failed:{type(exc).__name__}:{safe_err}"
            failed_status["updated_at"] = _utc_now_iso(self._now_fn)
            atomic_write_json_0600(status_path, failed_status)
            raise RuntimeError(failed_status["detail"]) from None

        pid = getattr(proc, "pid", None)
        started_status = dict(initial_status)
        started_status["pid"] = int(pid) if pid is not None else None
        started_status["c3_status"] = "running"
        started_status["detail"] = "detached_c3_worker_started"
        started_status["updated_at"] = _utc_now_iso(self._now_fn)
        atomic_write_json_0600(status_path, started_status)

        return RunnerSessionResult(
            session_id=session_id,
            status="running",
            detail="detached_c3_worker_started",
            cu_used=None,
        )

    def _read_status_file(self, status_path: Path) -> dict[str, Any] | None:
        if not status_path.exists():
            return None
        try:
            data = json.loads(status_path.read_text(encoding="utf-8"))
        except Exception:
            return None
        return data if isinstance(data, dict) else None

    def poll_session(
        self,
        session_id: str,
        request: ExternalRequest,
    ) -> RunnerStatus:
        from .poller import RunnerStatus

        status_path = self._status_path(request.run_key, session_id)
        data = self._read_status_file(status_path)
        if data is None:
            return RunnerStatus(
                session_id=session_id,
                status="interrupted",
                detail="detached_worker_status_missing",
                cu_used=self._read_c3_cumulative_cu(request.run_key),
            )

        state = str(data.get("status") or "").strip().lower()
        cu_used = data.get("cu_used")
        if cu_used is None:
            cu_used = self._read_c3_cumulative_cu(request.run_key)
        else:
            try:
                cu_used = float(cu_used)
            except (TypeError, ValueError):
                cu_used = None
        detail = redact_sensitive_text(
            str(data.get("detail") or ""),
            bucket_names=self._bucket_names,
        )

        if state in {"completed", "interrupted", "failed"}:
            return RunnerStatus(
                session_id=session_id,
                status=state,  # type: ignore[arg-type]
                detail=detail,
                cu_used=cu_used,
            )

        pid_raw = data.get("pid")
        pid = int(pid_raw) if isinstance(pid_raw, int) else None
        if pid is not None and self._pid_alive(pid):
            return RunnerStatus(
                session_id=session_id,
                status="running",
                detail=detail or "detached_c3_worker_running",
                cu_used=cu_used,
            )

        # Re-read once in case worker wrote terminal status right before exiting.
        refreshed = self._read_status_file(status_path)
        if refreshed is not None:
            refreshed_state = str(refreshed.get("status") or "").strip().lower()
            if refreshed_state in {"completed", "interrupted", "failed"}:
                ref_cu = refreshed.get("cu_used")
                try:
                    ref_cu_val = float(ref_cu) if ref_cu is not None else self._read_c3_cumulative_cu(request.run_key)
                except (TypeError, ValueError):
                    ref_cu_val = None
                return RunnerStatus(
                    session_id=session_id,
                    status=refreshed_state,  # type: ignore[arg-type]
                    detail=redact_sensitive_text(
                        str(refreshed.get("detail") or ""),
                        bucket_names=self._bucket_names,
                    ),
                    cu_used=ref_cu_val,
                )

        # Worker process disappeared without writing a terminal status -> fail-closed interrupted (D5).
        lost_status = dict(data)
        lost_status["status"] = "interrupted"
        lost_status["c3_status"] = "worker_exited_without_terminal_status"
        lost_status["detail"] = "detached_worker_exited_without_terminal_status"
        lost_status["updated_at"] = _utc_now_iso(self._now_fn)
        try:
            atomic_write_json_0600(status_path, lost_status)
        except OSError:
            pass
        return RunnerStatus(
            session_id=session_id,
            status="interrupted",
            detail="detached_worker_exited_without_terminal_status",
            cu_used=cu_used,
        )


def _default_usage_runner(
    cmd: Sequence[str],
    timeout_s: float,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(cmd),
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_s,
    )


class ColabCliCuBalanceProvider:
    """Read-only CU balance provider using ``colab usage`` (0 CU; falls back to unknown)."""

    def __init__(
        self,
        *,
        colab_bin: str = "colab",
        timeout_seconds: float = 15.0,
        command_runner: Callable[[Sequence[str], float], subprocess.CompletedProcess[str]] = _default_usage_runner,
    ) -> None:
        self._colab_bin = colab_bin
        self._timeout_seconds = timeout_seconds
        self._command_runner = command_runner

    def get_cu_balance(self) -> CuBalanceSnapshot:
        from .poller import CuBalanceSnapshot

        try:
            proc = self._command_runner([self._colab_bin, "usage"], self._timeout_seconds)
        except Exception:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        if proc.returncode != 0:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        combined = f"{proc.stdout or ''}\n{proc.stderr or ''}"
        match = _COLAB_USAGE_BALANCE_RE.search(combined)
        if not match:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        try:
            remaining = float(match.group(1))
        except ValueError:
            return CuBalanceSnapshot(remaining_cu=None, summary="unknown")
        return CuBalanceSnapshot(remaining_cu=remaining, summary="colab usage")
