"""C3↔C7 detached subprocess adapter and read-only CU balance provider.

Implements the SA 2026-12-16 specification (SPEC §9) and CR r2 fixes (F1-F3, S2, S6):
- Wraps C3's blocking ``R33ColabRunner.run()`` and ``reconnect()`` inside a detached
  subprocess (``start_new_session=True`` / POSIX ``setsid``) so 5-minute launchd
  poller exits never terminate a running Colab session monitor.
- Exposes non-blocking ``start_session`` / ``poll_session`` / ``stop_session`` and
  ``preflight_errors`` to ``ColabPoller``.
- Resolves ``colab`` binary across ``PATH`` and ``~/.local/bin/colab`` (uv tool install).
- Detects worker death including PID reuse (via process start-time comparison and
  15-minute worker heartbeat staleness) and automatically spawns a detached C3
  ``reconnect()`` worker when C3 ``session_state.json`` records a live ``active_session``
  and ``run.json`` records ``code_tar_sha256`` (zero new ``colab new``, D5-compliant).
- Surfaces redacted C3 alerts (e.g. ``runner_idle_45m``, D9×D5 readback alerts) from
  ``status.json`` so ``ColabPoller`` forwards them to GitHub card + Discord.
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
import shutil
import signal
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
        RunnerAlert,
        RunnerSessionResult,
        RunnerState,
        RunnerStatus,
    )

ADAPTER_STATUS_SCHEMA_VERSION = "r33-colab-c3-adapter-status-v1"
ADAPTER_JOB_SPEC_SCHEMA_VERSION = "r33-colab-c3-adapter-job-v1"
DEFAULT_WORKER_STALE_TIMEOUT_SECONDS = 900.0  # 15 minutes
DEFAULT_WORKER_HEARTBEAT_INTERVAL_SECONDS = 60.0
DEFAULT_MAX_RECONNECT_ATTEMPTS = 5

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


def resolve_colab_bin(
    colab_bin: str = "colab",
    *,
    home_dir: Path | None = None,
    which_fn: Callable[[str], str | None] = shutil.which,
) -> str | None:
    """Resolve executable path for ``colab`` CLI, checking ``PATH`` and ``~/.local/bin/colab``."""
    raw = str(colab_bin or "").strip()
    if not raw:
        return None
    if "/" in raw or "\\" in raw or raw.startswith("~"):
        candidate = Path(raw).expanduser()
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
        return None
    found = which_fn(raw)
    if found:
        return found
    if raw == "colab":
        fallback = (home_dir or Path.home()) / ".local" / "bin" / "colab"
        if fallback.is_file() and os.access(fallback, os.X_OK):
            return str(fallback)
    return None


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


def default_pid_start_time(pid: int) -> str | None:
    """Return normalized OS process start timestamp via ``ps -o lstart= -p <pid>``."""
    if pid <= 0:
        return None
    try:
        proc = subprocess.run(
            ["ps", "-o", "lstart=", "-p", str(int(pid))],
            capture_output=True,
            text=True,
            check=False,
            timeout=5.0,
        )
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    normalized = " ".join((proc.stdout or "").strip().split())
    return normalized or None


def _utc_now(now_fn: Callable[[], datetime] | None = None) -> datetime:
    return (now_fn() if now_fn is not None else datetime.now(timezone.utc)).astimezone(timezone.utc)


def _utc_now_iso(now_fn: Callable[[], datetime] | None = None) -> str:
    return _utc_now(now_fn).isoformat()


def _parse_iso_utc(raw: Any) -> datetime | None:
    if isinstance(raw, datetime):
        return raw.astimezone(timezone.utc) if raw.tzinfo is not None else raw.replace(tzinfo=timezone.utc)
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _extract_request_models_hint(request: ExternalRequest) -> dict[str, Any]:
    """Extract non-secret model-list fields from ``ExternalRequest`` for C3 resume matching (S2)."""
    payload = request.payload if isinstance(request.payload, Mapping) else {}
    hint: dict[str, Any] = {}
    for key in ("expected_models", "required_models", "models", "challenger_slots", "challengers"):
        val = payload.get(key)
        if isinstance(val, (list, tuple)) and val:
            cleaned = [str(item).strip() for item in val if str(item or "").strip()]
            if cleaned:
                hint[key] = cleaned
    if "challengers" not in hint and "challenger_slots" not in hint:
        alt_challengers = payload.get("challenger_models")
        if isinstance(alt_challengers, (list, tuple)) and alt_challengers:
            cleaned = [str(item).strip() for item in alt_challengers if str(item or "").strip()]
            if cleaned:
                hint["challengers"] = cleaned
    if not hint and request.candidate_models:
        hint["expected_models"] = [str(m).strip() for m in request.candidate_models if str(m or "").strip()]
    return hint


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
    colab_bin: str = "colab"
    worker_module: str = "scripts.r33_colab.poller.c3_worker"
    worker_stale_timeout_seconds: float = DEFAULT_WORKER_STALE_TIMEOUT_SECONDS
    worker_heartbeat_interval_seconds: float = DEFAULT_WORKER_HEARTBEAT_INTERVAL_SECONDS
    max_reconnect_attempts: int = DEFAULT_MAX_RECONNECT_ATTEMPTS
    extra_runner_config: dict[str, Any] = field(default_factory=dict)

    def validate_preflight(
        self,
        *,
        producer_source_sha: str | None = None,
        require_producer_source_sha: bool = True,
        which_fn: Callable[[str], str | None] = shutil.which,
        home_dir: Path | None = None,
    ) -> list[str]:
        """Return list of non-secret preflight configuration errors (empty means ready)."""
        errors: list[str] = []
        if self.lock_receipt_path is None:
            errors.append("lock_receipt_path_missing")
        elif not Path(self.lock_receipt_path).is_file():
            errors.append("lock_receipt_file_not_found")
        if not str(self.lock_sha256 or "").strip():
            errors.append("lock_sha256_missing")
        if not str(self.shim_sha256 or "").strip():
            errors.append("shim_sha256_missing")
        if require_producer_source_sha:
            eff_producer_sha = str(
                (producer_source_sha if producer_source_sha is not None else self.producer_source_sha)
                or self.producer_source_sha
                or ""
            ).strip()
            if not eff_producer_sha:
                errors.append("producer_source_sha_missing")
        if resolve_colab_bin(self.colab_bin, home_dir=home_dir, which_fn=which_fn) is None:
            errors.append("colab_bin_not_found")
        return errors


PopenFn = Callable[..., Any]
PidAliveFn = Callable[[int], bool]
PidStartTimeFn = Callable[[int], str | None]
CommandRunnerFn = Callable[[Sequence[str], float], subprocess.CompletedProcess[str]]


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


class DetachedC3RunnerAdapter:
    """Non-blocking ``RunnerClient`` that spawns C3 ``R33ColabRunner`` in a detached process."""

    def __init__(
        self,
        config: C3AdapterConfig,
        *,
        bucket_names: Sequence[str] = (),
        popen_fn: PopenFn = subprocess.Popen,
        pid_alive_fn: PidAliveFn = _default_pid_alive,
        pid_start_time_fn: PidStartTimeFn | None = None,
        now_fn: Callable[[], datetime] | None = None,
        which_fn: Callable[[str], str | None] = shutil.which,
        home_dir: Path | None = None,
        command_runner: CommandRunnerFn = _default_usage_runner,
        kill_pid_fn: Callable[[int, int], None] = os.kill,
    ) -> None:
        self._config = config
        self._bucket_names = tuple(b for b in bucket_names if b)
        self._popen = popen_fn
        self._pid_alive = pid_alive_fn
        if pid_start_time_fn is not None:
            self._pid_start_time: PidStartTimeFn = pid_start_time_fn
        elif pid_alive_fn is _default_pid_alive:
            self._pid_start_time = default_pid_start_time
        else:
            # Test harness injected synthetic pid_alive_fn without pid_start_time_fn:
            # do not query real host `ps` for synthetic PIDs.
            self._pid_start_time = lambda _pid: None
        self._now_fn = now_fn
        self._which_fn = which_fn
        self._home_dir = home_dir
        self._command_runner = command_runner
        self._kill_pid = kill_pid_fn

    def _resolved_colab_bin(self) -> str:
        resolved = resolve_colab_bin(
            self._config.colab_bin,
            home_dir=self._home_dir,
            which_fn=self._which_fn,
        )
        return resolved or self._config.colab_bin

    def preflight_errors(self, request: ExternalRequest | None = None) -> list[str]:
        """Validate C3 adapter config and colab CLI BEFORE consuming Wei's TOTP (F1)."""
        req_sha = ""
        if request is not None and isinstance(request.payload, Mapping):
            req_sha = str(request.payload.get("producer_source_sha") or "").strip()
        eff_producer_sha = str(self._config.producer_source_sha or req_sha).strip()
        return self._config.validate_preflight(
            producer_source_sha=eff_producer_sha,
            require_producer_source_sha=True,
            which_fn=self._which_fn,
            home_dir=self._home_dir,
        )

    def _session_dir(self, run_key: str, session_id: str) -> Path:
        return Path(self._config.runs_root) / run_key / "poller_sessions" / session_id

    def _status_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "status.json"

    def _job_spec_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "job_spec.json"

    def _reconnect_job_spec_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "reconnect_job_spec.json"

    def _worker_log_path(self, run_key: str, session_id: str) -> Path:
        return self._session_dir(run_key, session_id) / "worker.log"

    def _read_c3_session_state(self, run_key: str) -> dict[str, Any] | None:
        state_path = Path(self._config.runs_root) / run_key / "session_state.json"
        if not state_path.exists():
            return None
        try:
            data = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception:
            return None
        return data if isinstance(data, dict) else None

    def _read_c3_run_json(self, run_key: str) -> dict[str, Any] | None:
        run_json_path = Path(self._config.runs_root) / run_key / "run.json"
        if not run_json_path.exists():
            return None
        try:
            data = json.loads(run_json_path.read_text(encoding="utf-8"))
        except Exception:
            return None
        return data if isinstance(data, dict) else None

    def _read_c3_cumulative_cu(self, run_key: str) -> float | None:
        data = self._read_c3_session_state(run_key)
        if data is None:
            return None
        raw = data.get("cumulative_cu")
        if raw is None:
            return None
        try:
            return float(raw)
        except (TypeError, ValueError):
            return None

    def _parse_alerts(self, data: Mapping[str, Any]) -> tuple[RunnerAlert, ...]:
        from .poller import RunnerAlert

        raw_alerts = data.get("alerts")
        if not isinstance(raw_alerts, list):
            return ()
        parsed: list[RunnerAlert] = []
        for idx, item in enumerate(raw_alerts, start=1):
            if not isinstance(item, Mapping):
                continue
            try:
                seq = int(item.get("seq", idx))
            except (TypeError, ValueError):
                seq = idx
            code = redact_sensitive_text(
                str(item.get("code") or "runner_alert"),
                bucket_names=self._bucket_names,
            )
            message = redact_sensitive_text(
                str(item.get("message") or ""),
                bucket_names=self._bucket_names,
            )
            session_name = redact_sensitive_text(
                str(item.get("session_name") or ""),
                bucket_names=self._bucket_names,
            )
            created_at = str(item.get("created_at") or "")
            parsed.append(
                RunnerAlert(
                    seq=seq,
                    code=code,
                    message=message,
                    session_name=session_name,
                    created_at=created_at,
                )
            )
        parsed.sort(key=lambda a: a.seq)
        return tuple(parsed)

    def _is_worker_alive(self, data: Mapping[str, Any]) -> tuple[bool, str]:
        """Check whether the detached worker is genuinely alive (defends against PID reuse)."""
        pid_raw = data.get("pid")
        pid = int(pid_raw) if isinstance(pid_raw, int) and not isinstance(pid_raw, bool) else None
        if pid is None or pid <= 0:
            return False, "pid_missing"
        if not self._pid_alive(pid):
            return False, "pid_not_alive"

        recorded_start = str(data.get("pid_started_at") or "").strip()
        if recorded_start:
            current_start = self._pid_start_time(pid)
            if not current_start or current_start != recorded_start:
                return False, "pid_reused_or_start_time_mismatch"

        hb_raw = data.get("worker_heartbeat_at") or data.get("updated_at")
        hb_dt = _parse_iso_utc(hb_raw)
        if hb_dt is not None and self._config.worker_stale_timeout_seconds > 0:
            age_s = (_utc_now(self._now_fn) - hb_dt).total_seconds()
            if age_s > float(self._config.worker_stale_timeout_seconds):
                return False, "worker_heartbeat_stale"

        return True, "alive"

    def _spawn_worker_process(self, *, job_spec_path: Path, log_path: Path) -> Any:
        cmd = [
            self._config.python_bin,
            "-m",
            self._config.worker_module,
            "--job-spec",
            str(job_spec_path),
        ]
        log_fd = os.open(str(log_path), os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
        os.fchmod(log_fd, 0o600)
        with os.fdopen(log_fd, "ab") as log_handle:
            return self._popen(
                cmd,
                cwd=str(self._config.repo_root),
                stdin=subprocess.DEVNULL,
                stdout=log_handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                close_fds=True,
            )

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
            "mode": "run",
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
            "colab_bin": self._resolved_colab_bin(),
            "worker_heartbeat_interval_seconds": float(self._config.worker_heartbeat_interval_seconds),
            "c3_grant": c3_grant,
            "request_models_hint": _extract_request_models_hint(request),
            "extra_runner_config": dict(self._config.extra_runner_config),
            "status_path": str(self._status_path(request.run_key, session_id)),
            "created_at": _utc_now_iso(self._now_fn),
        }

    def _build_reconnect_job_spec(
        self,
        *,
        session_id: str,
        active_session_name: str,
        request: ExternalRequest,
        run_json: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Build a grant-free reconnect job spec aligned with immutable C3 ``run.json`` (F2)."""
        prior_spec = self._read_status_file(self._job_spec_path(request.run_key, session_id)) or {}
        stage = str(
            run_json.get("stage")
            or prior_spec.get("stage")
            or (self._config.stage_oof if request.request_kind == "oof" else self._config.stage_full_fit)
        )
        producer_sha = str(
            run_json.get("producer_source_sha")
            or prior_spec.get("producer_source_sha")
            or self._config.producer_source_sha
            or str(request.payload.get("producer_source_sha") or "").strip()
        )
        lock_sha = str(
            run_json.get("lock_sha256")
            or prior_spec.get("lock_sha256")
            or self._config.lock_sha256
        )
        shim_sha = str(
            run_json.get("shim_sha256")
            or prior_spec.get("shim_sha256")
            or self._config.shim_sha256
        )
        lock_receipt = prior_spec.get("lock_receipt_path") or (
            str(self._config.lock_receipt_path)
            if self._config.lock_receipt_path is not None
            else None
        )
        extra_cfg = dict(prior_spec.get("extra_runner_config") or self._config.extra_runner_config)
        models_hint = prior_spec.get("request_models_hint")
        if not isinstance(models_hint, dict) or not models_hint:
            models_hint = _extract_request_models_hint(request)
        return {
            "schema_version": ADAPTER_JOB_SPEC_SCHEMA_VERSION,
            "mode": "reconnect",
            "session_id": session_id,
            "active_session_name": active_session_name,
            "run_key": request.run_key,
            "cohort_id": request.cohort_id,
            "request_kind": str(run_json.get("run_mode") or request.request_kind),
            "request_path": request.request_path,
            "request_sha256": str(run_json.get("request_sha256") or request.request_sha256),
            "stage": stage,
            "producer_source_sha": producer_sha,
            "lock_sha256": lock_sha,
            "shim_sha256": shim_sha,
            "code_tar_sha256": str(run_json["code_tar_sha256"]),
            "image_id": str(run_json.get("image_id") or "") or None,
            "lock_receipt_path": lock_receipt,
            "stage_items_manifest": prior_spec.get("stage_items_manifest"),
            "repo_root": str(self._config.repo_root),
            "runs_root": str(self._config.runs_root),
            "keychain_service": self._config.keychain_service,
            "bucket_keychain_account": self._config.bucket_keychain_account,
            "colab_bin": self._resolved_colab_bin(),
            "worker_heartbeat_interval_seconds": float(self._config.worker_heartbeat_interval_seconds),
            "request_models_hint": models_hint,
            "extra_runner_config": extra_cfg,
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
            "pid_started_at": None,
            "worker_heartbeat_at": now_iso,
            "reconnect_attempts": 0,
            "alerts": [],
            "cu_used": None,
            "detail": "spawning_detached_c3_worker",
            "updated_at": now_iso,
        }
        atomic_write_json_0600(status_path, initial_status)

        try:
            proc = self._spawn_worker_process(job_spec_path=job_spec_path, log_path=log_path)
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
        pid_int = int(pid) if pid is not None else None
        pid_started_at = self._pid_start_time(pid_int) if pid_int is not None else None
        started_iso = _utc_now_iso(self._now_fn)
        started_status = dict(initial_status)
        started_status["pid"] = pid_int
        started_status["pid_started_at"] = pid_started_at
        started_status["worker_heartbeat_at"] = started_iso
        started_status["c3_status"] = "running"
        started_status["detail"] = "detached_c3_worker_started"
        started_status["updated_at"] = started_iso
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

    def _try_spawn_reconnect_worker(
        self,
        *,
        session_id: str,
        request: ExternalRequest,
        current_status: Mapping[str, Any],
        alive_reason: str,
        cu_used: float | None,
    ) -> RunnerStatus | None:
        """Spawn a detached C3 ``reconnect()`` worker if C3 state holds a live ``active_session`` (F2)."""
        from .poller import RunnerStatus

        c3_state = self._read_c3_session_state(request.run_key)
        active_session = c3_state.get("active_session") if isinstance(c3_state, dict) else None
        if not isinstance(active_session, Mapping):
            return None
        active_session_name = str(active_session.get("session_name") or "").strip()
        if not active_session_name:
            return None

        c3_run_json = self._read_c3_run_json(request.run_key)
        if not isinstance(c3_run_json, Mapping):
            return None
        code_tar_sha256 = str(c3_run_json.get("code_tar_sha256") or "").strip()
        if not code_tar_sha256:
            return None

        prev_attempts = int(current_status.get("reconnect_attempts") or 0)
        if prev_attempts >= int(self._config.max_reconnect_attempts):
            return None

        session_dir = self._session_dir(request.run_key, session_id)
        session_dir.mkdir(parents=True, exist_ok=True)
        reconnect_spec_path = self._reconnect_job_spec_path(request.run_key, session_id)
        status_path = self._status_path(request.run_key, session_id)
        log_path = self._worker_log_path(request.run_key, session_id)

        reconnect_spec = self._build_reconnect_job_spec(
            session_id=session_id,
            active_session_name=active_session_name,
            request=request,
            run_json=c3_run_json,
        )
        atomic_write_json_0600(reconnect_spec_path, reconnect_spec)

        try:
            proc = self._spawn_worker_process(job_spec_path=reconnect_spec_path, log_path=log_path)
        except Exception:
            return None

        pid = getattr(proc, "pid", None)
        pid_int = int(pid) if pid is not None else None
        pid_started_at = self._pid_start_time(pid_int) if pid_int is not None else None
        now_iso = _utc_now_iso(self._now_fn)
        detail = f"reconnecting_detached_c3_worker:{alive_reason}"
        reconnecting_status = dict(current_status)
        reconnecting_status.update(
            {
                "schema_version": ADAPTER_STATUS_SCHEMA_VERSION,
                "session_id": session_id,
                "run_key": request.run_key,
                "cohort_id": request.cohort_id,
                "request_kind": request.request_kind,
                "status": "running",
                "c3_status": "reconnecting",
                "pid": pid_int,
                "pid_started_at": pid_started_at,
                "worker_heartbeat_at": now_iso,
                "reconnect_attempts": prev_attempts + 1,
                "alerts": list(current_status.get("alerts") or []),
                "cu_used": cu_used,
                "detail": detail,
                "updated_at": now_iso,
            }
        )
        atomic_write_json_0600(status_path, reconnecting_status)
        return RunnerStatus(
            session_id=session_id,
            status="running",
            detail=detail,
            cu_used=cu_used,
            alerts=self._parse_alerts(reconnecting_status),
        )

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
        alerts = self._parse_alerts(data)

        if state in {"completed", "interrupted", "failed"}:
            return RunnerStatus(
                session_id=session_id,
                status=state,  # type: ignore[arg-type]
                detail=detail,
                cu_used=cu_used,
                alerts=alerts,
            )

        alive, alive_reason = self._is_worker_alive(data)
        if alive:
            return RunnerStatus(
                session_id=session_id,
                status="running",
                detail=detail or "detached_c3_worker_running",
                cu_used=cu_used,
                alerts=alerts,
            )

        # Re-read once in case worker wrote terminal status right before exiting.
        refreshed = self._read_status_file(status_path)
        if refreshed is not None:
            refreshed_state = str(refreshed.get("status") or "").strip().lower()
            if refreshed_state in {"completed", "interrupted", "failed"}:
                ref_cu = refreshed.get("cu_used")
                try:
                    ref_cu_val = (
                        float(ref_cu)
                        if ref_cu is not None
                        else self._read_c3_cumulative_cu(request.run_key)
                    )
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
                    alerts=self._parse_alerts(refreshed),
                )
            data = refreshed
            alerts = self._parse_alerts(refreshed)

        # F2: If C3 session_state.json still records a live active_session and run.json
        # exists, reconnect to the running VM instead of orphaning it and asking for resume.
        reconnected = self._try_spawn_reconnect_worker(
            session_id=session_id,
            request=request,
            current_status=data,
            alive_reason=alive_reason,
            cu_used=cu_used,
        )
        if reconnected is not None:
            return reconnected

        # No live active_session to reconnect -> fail-closed interrupted (D5).
        lost_detail = (
            f"detached_worker_dead:{alive_reason}"
            if alive_reason in {"pid_reused_or_start_time_mismatch", "worker_heartbeat_stale"}
            else "detached_worker_exited_without_terminal_status"
        )
        lost_status = dict(data)
        lost_status["status"] = "interrupted"
        lost_status["c3_status"] = "worker_exited_without_terminal_status"
        lost_status["detail"] = lost_detail
        lost_status["updated_at"] = _utc_now_iso(self._now_fn)
        try:
            atomic_write_json_0600(status_path, lost_status)
        except OSError:
            pass
        return RunnerStatus(
            session_id=session_id,
            status="interrupted",
            detail=lost_detail,
            cu_used=cu_used,
            alerts=alerts,
        )

    def stop_session(
        self,
        session_id: str,
        request: ExternalRequest,
    ) -> None:
        """Stop detached worker (if genuinely alive) and remote Colab session (S6)."""
        status_path = self._status_path(request.run_key, session_id)
        data = self._read_status_file(status_path)
        if data is not None:
            alive, _reason = self._is_worker_alive(data)
            pid_raw = data.get("pid")
            if alive and isinstance(pid_raw, int) and pid_raw > 0:
                try:
                    self._kill_pid(pid_raw, signal.SIGTERM)
                except OSError:
                    pass

        c3_state = self._read_c3_session_state(request.run_key)
        target_session = session_id
        if isinstance(c3_state, dict) and isinstance(c3_state.get("active_session"), Mapping):
            active_name = str(c3_state["active_session"].get("session_name") or "").strip()
            if active_name:
                target_session = active_name

        colab_bin = self._resolved_colab_bin()
        try:
            self._command_runner([colab_bin, "stop", "-s", target_session], 120.0)
        except Exception:
            pass

        if data is not None:
            stopped_status = dict(data)
            stopped_status["status"] = "failed"
            stopped_status["c3_status"] = "abandoned_stopped"
            stopped_status["detail"] = "session_stopped_due_to_external_abandon"
            stopped_status["updated_at"] = _utc_now_iso(self._now_fn)
            try:
                atomic_write_json_0600(status_path, stopped_status)
            except OSError:
                pass


class ColabCliCuBalanceProvider:
    """Read-only CU balance provider using ``colab usage`` (0 CU; falls back to unknown)."""

    def __init__(
        self,
        *,
        colab_bin: str = "colab",
        timeout_seconds: float = 15.0,
        command_runner: CommandRunnerFn = _default_usage_runner,
        which_fn: Callable[[str], str | None] = shutil.which,
        home_dir: Path | None = None,
    ) -> None:
        self._colab_bin = colab_bin
        self._timeout_seconds = timeout_seconds
        self._command_runner = command_runner
        self._which_fn = which_fn
        self._home_dir = home_dir

    def get_cu_balance(self) -> CuBalanceSnapshot:
        from .poller import CuBalanceSnapshot

        resolved_bin = (
            resolve_colab_bin(
                self._colab_bin,
                home_dir=self._home_dir,
                which_fn=self._which_fn,
            )
            or self._colab_bin
        )
        try:
            proc = self._command_runner([resolved_bin, "usage"], self._timeout_seconds)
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
