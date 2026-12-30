"""`monthly_direct start` command (handles both mode=start and mode=resume from auth file).

Strict ordering (REVIEW.md E2 + C1 + B6 + B7):
1. Validate authorization file (0 boots on any mismatch, missing field, expired, future, pre-request,
   wrong recorded_by, or already-consumed grant — same file OR renamed copy!).
2. Block if a VM/worker/supervisor is already running for this run_key or runs_root (NEVER open a 2nd VM!).
3. Verify preflight passes (0 CU) and inputs are prepared (or run prepare first).
4. Default is dry-run (0 CU, 0 boots, 0 grant consumed, 0 heartbeat written).
5. ONLY with `--execute`:
   a) Atomically consume grant (`O_EXCL` across grant_id, content_sha256, grant_tail10).
   b) Freeze `target_lock.json`.
   c) Write heartbeat with `authorized_at` (UTC, tz-aware) AND read back BEFORE boot (C1 —
      routed to shadow path when target == "shadow", ZERO writes to formal path!).
   d) Write `monthly_direct_state.json` immediately as `phase="starting"` (B6).
   e) Spawn detached C3 worker (`start_new_session=True`) via `DetachedC3RunnerAdapter.start_session`.
   f) Spawn detached supervisor (`start_new_session=True`) for reconnects, heartbeats, and Discord alerts.
   g) Send Discord start notification (non-silent on failure).
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shlex
import shutil
import signal
import subprocess
import threading
import time
from typing import Any, Callable, Mapping, Sequence

from scripts.r33_colab.poller.c3_adapter import (
    DetachedC3RunnerAdapter,
    _default_pid_alive,
    build_c3_session_name,
    default_pid_start_time,
    is_runner_lock_held,
)
from scripts.r33_colab.poller.poller import DiscordNotifier, FileDiscordNotifier

from .auth import (
    ConsumedGrantStore,
    MonthlyAuthorization,
    load_and_validate_authorization,
)
from .config import (
    DEFAULT_CONSUMED_GRANTS_DIR,
    MonthlyDirectConfig,
    MonthlyDirectError,
    RequestKind,
    redact_monthly_structure,
    redact_monthly_text,
    resolve_equivalence_table,
    validate_consumed_grants_dir,
    validate_secrets_config_file,
)
from .heartbeat import MonthlyHeartbeatClient
from .preflight import load_and_verify_request, run_preflight
from .prepare import run_prepare
from .state import (
    ensure_private_run_dir,
    has_prior_run,
    is_supervisor_lock_held,
    merge_monthly_state,
    read_monthly_state,
    read_prepare_status,
    read_target_lock,
    run_dir_for,
    saved_inputs_manifest_path,
    utc_now_iso,
    write_monthly_state,
    write_or_verify_target_lock,
)


class _StartSignalInterrupt(BaseException):
    """Internal exception raised when SIGHUP/SIGTERM arrives during `run_start`."""

    def __init__(self, signum: int) -> None:
        self.signum = int(signum)
        super().__init__(f"interrupted_by_signal:{signum}")


@dataclass(frozen=True)
class StartResult:
    """Result of `monthly_direct start` (dry-run or `--execute`)."""

    ok: bool
    dry_run: bool
    cohort_id: str
    kind: RequestKind
    mode: str
    target: str
    shadow_prefix: str | None
    run_key: str
    request_sha256: str
    grant_id: str
    session_id: str | None
    authorized_at: str | None
    heartbeat_path: str | None
    supervisor_pid: int | None
    stage_cu_cap_override: float
    discord_error: str | None = None
    status: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "dry_run": self.dry_run,
            "cohort_id": self.cohort_id,
            "kind": self.kind,
            "mode": self.mode,
            "target": self.target,
            "shadow_prefix": self.shadow_prefix,
            "run_key": self.run_key,
            "request_sha256": self.request_sha256,
            "grant_id": self.grant_id,
            "session_id": self.session_id,
            "authorized_at": self.authorized_at,
            "heartbeat_path": self.heartbeat_path,
            "supervisor_pid": self.supervisor_pid,
            "stage_cu_cap_override": self.stage_cu_cap_override,
            "discord_error": self.discord_error,
            "status": self.status,
        }


def _assert_no_active_run(
    config: MonthlyDirectConfig,
    *,
    run_key: str,
    pid_alive_fn: Callable[[int], bool] = _default_pid_alive,
    pid_start_time_fn: Callable[[int], str | None] | None = None,
) -> None:
    """Block opening a 2nd VM if worker, supervisor, runner lock, or active C3 session is alive."""
    if is_runner_lock_held(config.runs_root):
        raise MonthlyDirectError(
            "active_run_already_in_progress",
            "Exclusive C3 runner lock is currently held; refusing to start a second VM",
        )

    rdir = run_dir_for(config.runs_root, run_key)
    if not rdir.exists():
        return

    if is_supervisor_lock_held(rdir):
        raise MonthlyDirectError(
            "active_run_already_in_progress",
            f"Supervisor lock is held for run_key={run_key}; refusing to start a second VM",
        )

    eff_start_fn = (
        pid_start_time_fn
        if pid_start_time_fn is not None
        else (default_pid_start_time if pid_alive_fn is _default_pid_alive else None)
    )
    mstate = read_monthly_state(rdir)
    if isinstance(mstate, dict):
        sup_pid = mstate.get("supervisor_pid")
        sup_start = str(mstate.get("supervisor_pid_started_at") or "").strip()
        if isinstance(sup_pid, int) and not isinstance(sup_pid, bool) and sup_pid > 0 and pid_alive_fn(sup_pid):
            if not sup_start or eff_start_fn is None or eff_start_fn(sup_pid) == sup_start:
                raise MonthlyDirectError(
                    "active_run_already_in_progress",
                    f"Supervisor PID {sup_pid} is still alive for run_key={run_key}; refusing to start a second VM",
                )
        active_sid = str(mstate.get("active_session_id") or "").strip()
        if active_sid:
            status_path = rdir / "poller_sessions" / active_sid / "status.json"
            if status_path.is_file():
                try:
                    sdoc = json.loads(status_path.read_text(encoding="utf-8"))
                    if isinstance(sdoc, dict) and str(sdoc.get("status") or "").lower() == "running":
                        wpid = sdoc.get("pid")
                        wstart = str(sdoc.get("pid_started_at") or "").strip()
                        if isinstance(wpid, int) and not isinstance(wpid, bool) and wpid > 0 and pid_alive_fn(wpid):
                            if not wstart or eff_start_fn is None or eff_start_fn(wpid) == wstart:
                                raise MonthlyDirectError(
                                    "active_run_already_in_progress",
                                    f"Detached worker PID {wpid} is still alive for session={active_sid}; refusing to start a second VM",
                                )
                except MonthlyDirectError:
                    raise
                except Exception:
                    pass

    c3_state_path = rdir / "session_state.json"
    if c3_state_path.is_file():
        try:
            c3_doc = json.loads(c3_state_path.read_text(encoding="utf-8"))
            if isinstance(c3_doc, dict):
                if c3_doc.get("active_session"):
                    raise MonthlyDirectError(
                        "active_run_already_in_progress",
                        f"C3 session_state.json still records active_session for run_key={run_key}; use `supervise` to reconnect",
                    )
                if c3_doc.get("unconfirmed_vm"):
                    raise MonthlyDirectError(
                        "unconfirmed_vm_present",
                        f"C3 session_state.json records unconfirmed_vm for run_key={run_key}; resolve before starting",
                    )
        except MonthlyDirectError:
            raise
        except Exception:
            pass


def _read_adapter_status_dict(run_dir: Path, session_id: str | None) -> dict[str, Any] | None:
    sid = str(session_id or "").strip()
    if not sid:
        return None
    sp = Path(run_dir) / "poller_sessions" / sid / "status.json"
    if not sp.is_file():
        return None
    try:
        doc = json.loads(sp.read_text(encoding="utf-8"))
        return doc if isinstance(doc, dict) else None
    except Exception:
        return None


def _is_run_completed_cleanly(run_dir: Path, session_id: str | None = None) -> bool:
    """Return True iff the run/worker has already reached a clean completed state."""
    mstate = read_monthly_state(run_dir)
    eff_sid = str(session_id or "").strip()
    if isinstance(mstate, Mapping):
        if str(mstate.get("phase") or "").strip().lower() in {"completed", "published"}:
            return True
        if not eff_sid:
            eff_sid = str(mstate.get("active_session_id") or "").strip()
    sdoc = _read_adapter_status_dict(run_dir, eff_sid)
    if isinstance(sdoc, Mapping) and str(sdoc.get("status") or "").strip().lower() == "completed":
        return True
    return False


def _inspect_worker_liveness_for_session(
    run_dir: Path,
    session_id: str | None,
    *,
    session_result_status: str | None = None,
    pid_alive_fn: Callable[[int], bool] = _default_pid_alive,
    pid_start_time_fn: Callable[[int], str | None] | None = None,
) -> tuple[bool, int | None, str | None, str]:
    """Determine whether the launched worker is alive (conservative True when launched without status.json)."""
    eff_start_fn = (
        pid_start_time_fn
        if pid_start_time_fn is not None
        else (default_pid_start_time if pid_alive_fn is _default_pid_alive else None)
    )
    sdoc = _read_adapter_status_dict(run_dir, session_id)
    if isinstance(sdoc, Mapping):
        wstatus = str(sdoc.get("status") or "").strip().lower()
        wpid_raw = sdoc.get("pid")
        wpid = int(wpid_raw) if isinstance(wpid_raw, int) and not isinstance(wpid_raw, bool) and wpid_raw > 0 else None
        wstart = str(sdoc.get("pid_started_at") or "").strip() or None
        if wpid is not None and pid_alive_fn(wpid):
            if not wstart or eff_start_fn is None or eff_start_fn(wpid) == wstart:
                return True, wpid, wstart, wstatus or "running"
            return False, wpid, wstart, "pid_reused"
        if wstatus in {"completed", "failed", "interrupted"}:
            return False, wpid, wstart, wstatus
        if wpid is not None:
            return False, wpid, wstart, "pid_not_alive"
        if wstatus == "running":
            return True, None, None, "running_no_pid"

    mstate = read_monthly_state(run_dir)
    if isinstance(mstate, Mapping):
        mpid_raw = mstate.get("worker_pid")
        mpid = int(mpid_raw) if isinstance(mpid_raw, int) and not isinstance(mpid_raw, bool) and mpid_raw > 0 else None
        mstart = str(mstate.get("worker_pid_started_at") or "").strip() or None
        if mpid is not None and pid_alive_fn(mpid):
            if not mstart or eff_start_fn is None or eff_start_fn(mpid) == mstart:
                return True, mpid, mstart, "running"

    if str(session_result_status or "").strip().lower() == "running":
        # Worker launch succeeded without a terminal status.json -> assume Colab/worker is still running!
        return True, None, None, "running_assumed"
    return False, None, None, str(session_result_status or "unknown")


def format_supervise_recovery_command(
    config: MonthlyDirectConfig,
    *,
    cohort_id: str,
    kind: RequestKind,
    target: str,
    request_path: str | None = None,
) -> str:
    """Return a copy-pasteable shell command to attach the detached reconnect-only supervisor."""
    cmd = build_supervisor_command(
        config,
        cohort_id=cohort_id,
        kind=kind,
        target=target,
        request_path=request_path,
        foreground=False,
    )
    return shlex.join(cmd)


def _wait_for_supervisor_lock(
    run_dir: Path,
    proc: Any,
    *,
    timeout_s: float = 10.0,
    poll_s: float = 0.02,
    session_id: str | None = None,
) -> tuple[bool, str]:
    """Wait (bounded) until spawned supervisor acquires its exclusive fcntl lock (必修 3).

    CR r2 必修 3 / SA Ruling #4:
    - If supervisor exits `rc == 0` because the worker already completed cleanly, return
      `(True, "supervisor_completed_cleanly")` — NEVER treat a fast clean completion as failure!
    """
    deadline = time.monotonic() + max(0.05, float(timeout_s))
    poll_step = min(max(0.005, float(poll_s)), 0.1)
    poll_fn = getattr(proc, "poll", None)
    while True:
        if is_supervisor_lock_held(run_dir):
            return True, "lock_acquired"
        if callable(poll_fn):
            rc = poll_fn()
            if rc is not None:
                # Re-check lock once in case supervisor acquired lock right around poll.
                if is_supervisor_lock_held(run_dir):
                    return True, "lock_acquired"
                if int(rc) == 0 and _is_run_completed_cleanly(run_dir, session_id=session_id):
                    return True, "supervisor_completed_cleanly"
                return False, f"supervisor_exited_early:rc={rc}"
        if time.monotonic() >= deadline:
            break
        time.sleep(poll_step)
    if is_supervisor_lock_held(run_dir):
        return True, "lock_acquired"
    if callable(poll_fn):
        rc = poll_fn()
        if rc is not None and int(rc) == 0 and _is_run_completed_cleanly(run_dir, session_id=session_id):
            return True, "supervisor_completed_cleanly"
    return False, "supervisor_lock_timeout"


def build_supervisor_command(
    config: MonthlyDirectConfig,
    *,
    cohort_id: str,
    kind: RequestKind,
    target: str,
    request_path: str | None = None,
    foreground: bool = True,
    max_cycles: int | None = None,
) -> list[str]:
    """Build complete supervisor CLI command forwarding ALL relevant CLI args (必修 3)."""
    cmd = [
        str(config.python_bin),
        "-m",
        "scripts.r33_colab.monthly_direct",
        "supervise",
        "--cohort",
        cohort_id,
        "--kind",
        kind,
        "--target",
        target,
        "--runs-root",
        str(config.runs_root),
        "--repo-root",
        str(config.repo_root),
        "--secrets-config",
        str(config.secrets_config_path),
        "--boot-attempts-ledger",
        str(config.boot_attempts_ledger),
        "--lock-sha256",
        str(config.lock_sha256),
        "--shim-sha256",
        str(config.shim_sha256),
        "--producer-source-sha",
        str(config.producer_source_sha),
        "--boot-backend",
        str(config.boot_backend),
        "--gpu-type",
        str(config.gpu_type),
        "--public-api-max-runtime-s",
        str(int(config.public_api_max_runtime_s)),
        "--colab-bin",
        str(config.colab_bin),
        "--estimated-oof-cu",
        str(float(config.estimated_oof_cu)),
        "--estimated-full-fit-cu",
        str(float(config.estimated_full_fit_cu)),
        "--poll-interval-s",
        str(config.supervisor_poll_interval_s),
    ]
    if foreground:
        cmd.append("--foreground")
    if request_path and str(request_path).strip():
        cmd.extend(["--request-path", str(request_path).strip()])
    if config.public_api_session_cu_cap is not None:
        cmd.extend(["--public-api-session-cu-cap", str(float(config.public_api_session_cu_cap))])
    if config.lock_receipt_path is not None:
        cmd.extend(["--lock-receipt-path", str(config.lock_receipt_path)])
    for sib in config.sibling_runs_roots:
        cmd.extend(["--sibling-runs-root", str(sib)])
    if config.no_shadow_runs and not config.sibling_runs_roots:
        cmd.append("--no-shadow-runs")
    if config.shadow_heartbeat_disabled:
        cmd.append("--disable-shadow-heartbeat")
    # Forward custom consumed-grants-dir & equivalence-table ONLY in shadow mode (SA #2 & SA #4).
    if target == "shadow":
        if config.consumed_grants_dir_override is not None:
            cmd.extend(["--consumed-grants-dir", str(config.consumed_grants_dir_override)])
        elif (
            config.consumed_grants_dir is not None
            and Path(config.consumed_grants_dir).resolve() != Path(DEFAULT_CONSUMED_GRANTS_DIR).resolve()
        ):
            cmd.extend(["--consumed-grants-dir", str(config.consumed_grants_dir)])
        if config.equivalence_table_path is not None:
            cmd.extend(["--equivalence-table", str(config.equivalence_table_path)])
    if max_cycles is not None:
        cmd.extend(["--max-cycles", str(int(max_cycles))])
    return cmd


def _default_spawn_supervisor(
    config: MonthlyDirectConfig,
    *,
    cohort_id: str,
    kind: RequestKind,
    target: str,
    run_key: str,
    run_dir: Path,
    request_path: str | None = None,
    popen_fn: Callable[..., Any] = subprocess.Popen,
    wait_for_lock: bool = True,
    lock_timeout_s: float = 10.0,
) -> tuple[int | None, str | None]:
    """Spawn detached `python -m scripts.r33_colab.monthly_direct supervise --foreground` and verify lock."""
    cmd = build_supervisor_command(
        config,
        cohort_id=cohort_id,
        kind=kind,
        target=target,
        request_path=request_path,
        foreground=True,
    )

    log_path = run_dir / "supervisor.log"
    log_fd = os.open(str(log_path), os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
    os.fchmod(log_fd, 0o600)
    with os.fdopen(log_fd, "ab") as log_handle:
        proc = popen_fn(
            cmd,
            cwd=str(config.repo_root),
            stdin=subprocess.DEVNULL,
            stdout=log_handle,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            close_fds=True,
        )
    if wait_for_lock:
        locked, reason = _wait_for_supervisor_lock(
            run_dir,
            proc,
            timeout_s=lock_timeout_s,
        )
        if not locked:
            raise MonthlyDirectError(
                "supervisor_start_failed",
                f"Spawned supervisor failed to acquire lock for run_key={run_key}: {reason}",
                details={"reason": reason, "run_key": run_key},
            )
        if reason == "supervisor_completed_cleanly":
            return None, None
    pid = getattr(proc, "pid", None)
    pid_int = int(pid) if pid is not None else None
    pid_start = default_pid_start_time(pid_int) if pid_int is not None else None
    return pid_int, pid_start


def run_start(
    config: MonthlyDirectConfig,
    *,
    gcs_store: Any,
    cohort_id: str,
    kind: RequestKind,
    authorization_file: Path | None,
    execute: bool = False,
    manual_shadow_prefix: str | None = None,
    request_path_override: str | None = None,
    now_fn: Callable[[], datetime] | None = None,
    which_fn: Callable[[str], str | None] = shutil.which,
    disk_usage_fn: Callable[[Path], Any] = shutil.disk_usage,
    adc_checker: Callable[[], tuple[bool, str]] | None = None,
    colab_auth_checker: Callable[[], tuple[bool, str]] | None = None,
    verify_pkgs_checker: Callable[[], tuple[bool, list[str]]] | None = None,
    skip_cross_env_guard: bool = False,
    adapter_factory: Callable[..., DetachedC3RunnerAdapter] | None = None,
    supervisor_spawner: Callable[..., tuple[int | None, str | None]] | None = None,
    discord_notifier: DiscordNotifier | None = None,
    pid_alive_fn: Callable[[int], bool] = _default_pid_alive,
    pid_start_time_fn: Callable[[int], str | None] | None = None,
    lifecycle_events: list[str] | None = None,
) -> StartResult:
    """Validate auth, run preflight+prepare, and (only with execute=True) write heartbeat & start VM."""
    eff_now_fn = now_fn or (lambda: datetime.now(timezone.utc))
    now_utc = eff_now_fn().astimezone(timezone.utc)

    def _emit(ev: str) -> None:
        if lifecycle_events is not None:
            lifecycle_events.append(ev)

    if manual_shadow_prefix is not None and str(manual_shadow_prefix).strip():
        raise MonthlyDirectError(
            "manual_shadow_prefix_forbidden",
            "Manual --shadow-prefix is forbidden; target is read from authorization file",
        )

    # 1. Load & verify GCS request.
    loaded = load_and_verify_request(
        gcs_store,
        cohort_id=cohort_id,
        kind=kind,
        cohorts_prefix=config.cohorts_prefix,
        request_path_override=request_path_override,
    )
    request = loaded.request

    # 2. Strict authorization file validation (0 boots on ANY failure; 必修 5 fail-closed timestamp).
    auth: MonthlyAuthorization = load_and_validate_authorization(
        authorization_file,
        request=request,
        now_utc=now_utc,
        dispatch_doc=loaded.dispatch_doc,
        storage_created_at=loaded.request_storage_created_at,
    )
    _emit("auth_validated")

    # 3. SA #2 建議 2: Enforce fixed consumed-grants dir in formal mode, then read-only check.
    eff_consumed_dir = validate_consumed_grants_dir(config, target=auth.target)
    grant_store = ConsumedGrantStore(eff_consumed_dir)
    grant_store.check_not_consumed(auth)
    _emit("grant_not_consumed")

    # 4. Block if a VM/worker/supervisor is already running (NEVER open a 2nd VM!).
    _assert_no_active_run(
        config,
        run_key=request.run_key,
        pid_alive_fn=pid_alive_fn,
        pid_start_time_fn=pid_start_time_fn,
    )

    # 5. Check existing target_lock consistency before doing anything.
    rdir = run_dir_for(config.runs_root, request.run_key)
    if rdir.exists():
        existing_lock = read_target_lock(rdir)
        if existing_lock is not None:
            if str(existing_lock.get("target") or "").strip().lower() != auth.target:
                raise MonthlyDirectError(
                    "target_lock_conflict",
                    f"Run dir target_lock ({existing_lock.get('target')}) != auth target ({auth.target})",
                )

    # 6. Run full preflight (0 CU), including SA #2 建議 1 mode vs prior run check!
    preflight = run_preflight(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind=kind,
        target=auth.target,
        mode=auth.mode,
        request_path_override=request_path_override,
        now_utc=now_utc,
        which_fn=which_fn,
        disk_usage_fn=disk_usage_fn,
        adc_checker=adc_checker,
        colab_auth_checker=colab_auth_checker,
        verify_pkgs_checker=verify_pkgs_checker,
        skip_cross_env_guard=skip_cross_env_guard,
    )
    if not preflight.ok:
        raise MonthlyDirectError(
            "preflight_failed",
            f"Preflight failed with {len(preflight.errors)} error(s): {list(preflight.errors)}",
            details={"errors": list(preflight.errors)},
        )
    _emit("preflight_passed")

    # Ensure auth cu_cap does not exceed computed monthly safe cap;
    # SA #2 建議 3: on resume, if new grant specifies a LOWER cap than saved cap, the lower cap takes effect!
    prev_state_pre = read_monthly_state(rdir) if rdir.exists() else None
    saved_stage_cap: float | None = None
    if isinstance(prev_state_pre, dict) and prev_state_pre.get("effective_stage_cu_cap") is not None:
        try:
            cand_cap = float(prev_state_pre["effective_stage_cu_cap"])
            if cand_cap > 0.0:
                saved_stage_cap = cand_cap
        except (TypeError, ValueError):
            saved_stage_cap = None

    effective_stage_cap = min(float(auth.cu_cap), float(preflight.cu_plan.stage_cu_cap_override))
    if auth.mode == "resume" and saved_stage_cap is not None:
        effective_stage_cap = min(effective_stage_cap, saved_stage_cap)

    if auth.mode == "start":
        if effective_stage_cap < preflight.cu_plan.min_required_cu_with_margin:
            raise MonthlyDirectError(
                "authorization_cu_cap_too_low",
                f"Effective stage CU cap ({effective_stage_cap}) < required ({preflight.cu_plan.min_required_cu_with_margin})",
            )
    else:
        if effective_stage_cap <= float(preflight.cu_plan.current_run_prior_cu):
            raise MonthlyDirectError(
                "authorization_cu_cap_below_prior_usage",
                f"Resume effective stage CU cap ({effective_stage_cap}) <= prior usage ({preflight.cu_plan.current_run_prior_cu})",
            )

    # 7. Dry-run stops here: 0 CU, 0 boots, 0 consumed grants, 0 formal heartbeats written!
    if not execute:
        return StartResult(
            ok=True,
            dry_run=True,
            cohort_id=request.cohort_id,
            kind=kind,
            mode=auth.mode,
            target=auth.target,
            shadow_prefix=auth.shadow_prefix,
            run_key=request.run_key,
            request_sha256=request.request_sha256,
            grant_id=auth.grant_id,
            session_id=None,
            authorized_at=None,
            heartbeat_path=None,
            supervisor_pid=None,
            stage_cu_cap_override=effective_stage_cap,
        )

    # Install temporary SIGHUP/SIGTERM/SIGINT handlers so mid-download / mid-start interrupts
    # (including Ctrl-C / KeyboardInterrupt, CR r2 Suggestion 4) are handled cleanly.
    installed_signal_handlers: dict[int, Any] = {}
    is_main_thread = threading.current_thread() is threading.main_thread()
    if is_main_thread:
        def _handle_interrupt_signal(signum: int, _frame: Any) -> None:
            raise _StartSignalInterrupt(signum)

        for sig_name in ("SIGHUP", "SIGTERM", "SIGINT"):
            sig_num = getattr(signal, sig_name, None)
            if sig_num is not None:
                try:
                    installed_signal_handlers[sig_num] = signal.getsignal(sig_num)
                    signal.signal(sig_num, _handle_interrupt_signal)
                except (OSError, ValueError):
                    pass

    def _restore_signals() -> None:
        for sig_num, prev_handler in installed_signal_handlers.items():
            try:
                signal.signal(sig_num, prev_handler)
            except (OSError, ValueError):
                pass

    grant_consumed = False
    worker_started = False
    launched_session_id: str | None = None
    launched_session_status: str | None = None
    launched_worker_pid: int | None = None
    launched_worker_pid_start: str | None = None
    hb_client: MonthlyHeartbeatClient | None = None
    authorized_at_iso: str | None = None
    state_doc: dict[str, Any] | None = None
    bucket_names: tuple[str, ...] = ()
    extra_secrets: tuple[str, ...] = ()
    notifier: DiscordNotifier | None = discord_notifier
    equiv_source: str | None = None
    equiv_sha256: str | None = None

    try:
        try:
            _, equiv_source, equiv_sha256 = resolve_equivalence_table(config, target=auth.target)
        except MonthlyDirectError:
            equiv_source, equiv_sha256 = None, None

        # 8. 必修 2: Ensure prepare & ALL stage input downloads/verifications complete BEFORE consuming grant!
        pstatus = read_prepare_status(rdir) if rdir.exists() else None
        prepared_stage_manifest = rdir / "prepared_stage_items_manifest.json"
        need_prepare = (
            not isinstance(pstatus, dict)
            or str(pstatus.get("stage") or "") != "prepared"
            or not saved_inputs_manifest_path(rdir).is_file()
            or not prepared_stage_manifest.is_file()
        )
        if need_prepare:
            run_prepare(
                config,
                gcs_store=gcs_store,
                cohort_id=cohort_id,
                kind=kind,
                target=auth.target,
                request_path_override=request_path_override,
                now_fn=eff_now_fn,
            )
        _emit("prepare_passed")

        # 9. Validate secrets config to collect redaction strings.
        secrets_cfg = validate_secrets_config_file(
            config.secrets_config_path,
            repo_root=config.repo_root,
        )
        bucket_names = (secrets_cfg.gcs_models_bucket,)
        extra_secrets = tuple(
            s for s in (secrets_cfg.discord_webhook_url, secrets_cfg.colab_public_api_quota_project) if s
        )

        # Build adapter & pre-materialize stage manifest BEFORE consuming grant (reuses prepare files, 0 downloads after grant!).
        adapter_cfg = config.build_c3_adapter_config(
            target=auth.target,
            shadow_prefix=auth.shadow_prefix,
            stage_cu_cap_override=effective_stage_cap,
            max_boot_attempts=auth.max_boot_attempts,
        )
        if adapter_factory is not None:
            adapter = adapter_factory(adapter_cfg, gcs_store=gcs_store, bucket_names=bucket_names)
        else:
            adapter = DetachedC3RunnerAdapter(
                adapter_cfg,
                gcs_store=gcs_store,
                bucket_names=bucket_names,
                now_fn=eff_now_fn,
                which_fn=which_fn,
            )

        pre_stage_manifest_path: Path | None = None
        materialize_fn = getattr(adapter, "materialize_stage_manifest", None)
        if callable(materialize_fn):
            pre_session_id = build_c3_session_name(
                request,
                auth.to_poller_grant(authorized_at_utc=now_utc),
            )
            pre_stage_manifest_path = materialize_fn(
                session_id=pre_session_id,
                request=request,
            )
        _emit("stage_inputs_materialized")

        # 10. STRICT E2 ORDER: preflight + prepare + stage materialization passed -> atomically consume grant (O_EXCL)!
        consume_now = eff_now_fn().astimezone(timezone.utc)
        grant_store.consume_once(auth, consumed_at_utc=consume_now)
        grant_consumed = True
        _emit("grant_consumed")

        # Freeze target_lock.json inside run_dir (E1).
        rdir = ensure_private_run_dir(config.runs_root, request.run_key)
        write_or_verify_target_lock(
            rdir,
            target=auth.target,
            cohort_id=request.cohort_id,
            run_key=request.run_key,
            request_kind=kind,
            request_sha256=request.request_sha256,
            request_path=request.request_path,
            now_utc=consume_now,
        )

        # 11. STRICT C1 ORDER: Write heartbeat with authorized_at (UTC, tz-aware) & read back BEFORE boot!
        # For shadow runs, routed strictly to shadow heartbeat path (or disabled); ZERO formal writes!
        authorized_at_iso = consume_now.isoformat()
        hb_client = MonthlyHeartbeatClient(
            gcs_store,
            boot_backend=config.boot_backend,
            gpu_type=config.gpu_type,
            max_runtime_s=config.public_api_max_runtime_s,
            cohorts_prefix=config.cohorts_prefix,
            shadow_heartbeat_disabled=config.shadow_heartbeat_disabled,
            now_fn=eff_now_fn,
            bucket_names=bucket_names,
            extra_secrets=extra_secrets,
        )
        hb_path, hb_payload = hb_client.write_authorized_heartbeat_and_readback(
            cohort_id=request.cohort_id,
            target=auth.target,
            request_kind=kind,
            run_key=request.run_key,
            authorized_at=authorized_at_iso,
            shadow_prefix=auth.shadow_prefix,
            detail=f"mode={auth.mode}:grant_id={auth.grant_id}",
        )
        _emit("heartbeat_authorized_written_and_verified")

        # 12. STRICT B6 ORDER: Immediately write `starting` state BEFORE spawning worker.
        prev_state = read_monthly_state(rdir) or {}
        sessions_history = list(prev_state.get("sessions") or [])
        state_doc = {
            "run_key": request.run_key,
            "cohort_id": request.cohort_id,
            "request_kind": kind,
            "request_sha256": request.request_sha256,
            "target": auth.target,
            "shadow_prefix": auth.shadow_prefix,
            "mode": auth.mode,
            "grant_id": auth.grant_id,
            "authorization_source": auth.authorization_source,
            "authorized_at": authorized_at_iso,
            "effective_stage_cu_cap": float(effective_stage_cap),
            "equivalence_source": equiv_source,
            "equivalence_table_sha256": equiv_sha256,
            "phase": "starting",
            "active_session_id": None,
            "worker_pid": None,
            "worker_pid_started_at": None,
            "supervisor_pid": None,
            "supervisor_pid_started_at": None,
            "last_heartbeat_at": hb_payload["updated_at"] if hb_payload else None,
            "last_heartbeat_stage": f"{kind}_authorized" if hb_payload else None,
            "last_heartbeat_path": hb_path,
            "warned_28h": False,
            "delivered_alert_seqs": dict(prev_state.get("delivered_alert_seqs") or {}),
            "discord_last_error": None,
            "sessions": sessions_history,
        }
        write_monthly_state(rdir, state_doc, now_utc=consume_now)
        _emit("state_starting_written")

        # 13. Launch detached C3 worker via DetachedC3RunnerAdapter (reusing pre-materialized manifest!).
        poller_grant = auth.to_poller_grant(authorized_at_utc=consume_now)
        if pre_stage_manifest_path is not None:
            session_result = adapter.start_session(
                request,
                poller_grant,
                stage_manifest_path=pre_stage_manifest_path,
            )
        else:
            session_result = adapter.start_session(request, poller_grant)
        worker_started = True
        launched_session_id = session_result.session_id
        launched_session_status = session_result.status
        _emit("worker_started")

        # Capture worker PID/start_time from adapter status.json if available.
        sdoc = _read_adapter_status_dict(rdir, session_result.session_id)
        if isinstance(sdoc, Mapping):
            wpid_raw = sdoc.get("pid")
            if isinstance(wpid_raw, int) and not isinstance(wpid_raw, bool) and wpid_raw > 0:
                launched_worker_pid = wpid_raw
            launched_worker_pid_start = str(sdoc.get("pid_started_at") or "").strip() or None

        sessions_history.append(
            {
                "session_id": session_result.session_id,
                "grant_id": auth.grant_id,
                "mode": auth.mode,
                "effective_stage_cu_cap": float(effective_stage_cap),
                "started_at": utc_now_iso(eff_now_fn()),
            }
        )
        state_doc["active_session_id"] = session_result.session_id
        state_doc["worker_pid"] = launched_worker_pid
        state_doc["worker_pid_started_at"] = launched_worker_pid_start
        state_doc["phase"] = session_result.status
        state_doc["sessions"] = sessions_history
        write_monthly_state(rdir, state_doc, now_utc=eff_now_fn())

        # 14. Spawn detached supervisor (B7 + 必修 3: forward all args + wait until supervisor acquires lock).
        if supervisor_spawner is not None:
            sup_pid, sup_start = supervisor_spawner(
                config,
                cohort_id=request.cohort_id,
                kind=kind,
                target=auth.target,
                run_key=request.run_key,
                run_dir=rdir,
            )
        else:
            sup_pid, sup_start = _default_spawn_supervisor(
                config,
                cohort_id=request.cohort_id,
                kind=kind,
                target=auth.target,
                run_key=request.run_key,
                run_dir=rdir,
                request_path=request_path_override or request.request_path,
            )
        _emit("supervisor_started")

        # 15. Send Discord start notification (non-silent on failure).
        discord_err: str | None = None
        if notifier is None:
            notifier = FileDiscordNotifier(
                secrets_config_path=config.secrets_config_path,
                bucket_names=bucket_names,
            )
        start_msg = redact_monthly_text(
            f"[R33 Monthly Direct] 已啟動（{kind} / mode=`{auth.mode}` / target=`{auth.target}` / "
            f"cohort=`{request.cohort_id}` / run_key=`{request.run_key}` / session=`{session_result.session_id}`）。",
            extra_secrets=extra_secrets,
            bucket_names=bucket_names,
        )
        try:
            notifier.send_message(start_msg)
        except Exception as exc:
            discord_err = redact_monthly_text(
                f"discord_send_failed:{type(exc).__name__}:{exc}",
                extra_secrets=extra_secrets,
                bucket_names=bucket_names,
            )

        # CR r2 Suggestion 3: Re-read & merge latest on-disk monthly_direct_state.json under lock
        # so concurrent supervisor updates (phase, cu_used, last_heartbeat_*, alerts, supervisor_pid)
        # are NEVER clobbered by stale in-memory `state_doc`!
        post_updates: dict[str, Any] = {
            "discord_last_error": discord_err,
        }
        if sup_pid is not None:
            post_updates["supervisor_pid"] = sup_pid
            post_updates["supervisor_pid_started_at"] = sup_start
        latest_state = merge_monthly_state(
            rdir,
            post_updates,
            fallback_base=state_doc,
            preserve_existing_keys=(
                "phase",
                "cu_used",
                "last_heartbeat_at",
                "last_heartbeat_stage",
                "last_heartbeat_path",
                "delivered_alert_seqs",
                "terminal_notified_session_id",
                "warned_28h",
                "supervisor_pid",
                "supervisor_pid_started_at",
            ),
            now_utc=eff_now_fn(),
        )
        final_status = str(latest_state.get("phase") or session_result.status)
        if final_status not in {"completed", "published"} and _is_run_completed_cleanly(
            rdir, session_id=session_result.session_id
        ):
            final_status = "completed"
        eff_sup_pid = latest_state.get("supervisor_pid") if sup_pid is None else sup_pid

        return StartResult(
            ok=discord_err is None,
            dry_run=False,
            cohort_id=request.cohort_id,
            kind=kind,
            mode=auth.mode,
            target=auth.target,
            shadow_prefix=auth.shadow_prefix,
            run_key=request.run_key,
            request_sha256=request.request_sha256,
            grant_id=auth.grant_id,
            session_id=session_result.session_id,
            authorized_at=authorized_at_iso,
            heartbeat_path=hb_path,
            supervisor_pid=eff_sup_pid,
            stage_cu_cap_override=effective_stage_cap,
            discord_error=discord_err,
            status=final_status,
        )
    except (Exception, _StartSignalInterrupt, KeyboardInterrupt) as exc:
        if not grant_consumed:
            if isinstance(exc, (_StartSignalInterrupt, KeyboardInterrupt)):
                raise MonthlyDirectError(
                    "start_interrupted_before_grant",
                    f"Start interrupted before grant consumption: {exc}",
                ) from None
            raise

        fail_now = eff_now_fn().astimezone(timezone.utc)
        safe_err = redact_monthly_text(
            f"{type(exc).__name__}:{exc}",
            extra_secrets=extra_secrets,
            bucket_names=bucket_names,
        )
        rdir = ensure_private_run_dir(config.runs_root, request.run_key)

        # CR r2 必修 3 / SA Ruling #4: Once `start_session` has launched the worker,
        # NEVER report "啟動失敗" or mark state/heartbeat as `failed` while Colab/worker is still alive!
        if worker_started:
            worker_alive, wpid, wstart, _wreason = _inspect_worker_liveness_for_session(
                rdir,
                launched_session_id,
                session_result_status=launched_session_status,
                pid_alive_fn=pid_alive_fn,
                pid_start_time_fn=pid_start_time_fn,
            )
            eff_wpid = wpid if wpid is not None else launched_worker_pid
            eff_wstart = wstart if wstart is not None else launched_worker_pid_start
            if worker_alive:
                recovery_cmd = format_supervise_recovery_command(
                    config,
                    cohort_id=request.cohort_id,
                    kind=kind,
                    target=auth.target,
                    request_path=request_path_override or request.request_path,
                )
                discord_err_warn: str | None = None
                try:
                    eff_notifier = notifier
                    if eff_notifier is None:
                        eff_notifier = FileDiscordNotifier(
                            secrets_config_path=config.secrets_config_path,
                            bucket_names=bucket_names,
                        )
                    warn_msg = redact_monthly_text(
                        f"[R33 Monthly Direct] ⚠️ Colab 仍在執行中（在跑，沒有看守 / 沒有看守程式）"
                        f"（{kind} / mode=`{auth.mode}` / target=`{auth.target}` / "
                        f"cohort=`{request.cohort_id}` / run_key=`{request.run_key}` / "
                        f"session=`{launched_session_id}` / worker_pid=`{eff_wpid}`）：{safe_err}。"
                        f"請立即執行以下指令接上看守（不會重開 VM）：\n`{recovery_cmd}`",
                        extra_secrets=extra_secrets,
                        bucket_names=bucket_names,
                    )
                    eff_notifier.send_message(warn_msg)
                except Exception as d_exc:
                    discord_err_warn = redact_monthly_text(
                        f"discord_send_failed:{type(d_exc).__name__}:{d_exc}",
                        extra_secrets=extra_secrets,
                        bucket_names=bucket_names,
                    )

                unsupervised_updates: dict[str, Any] = {
                    "phase": "running_without_supervisor",
                    "status_zh": "在跑，沒有看守",
                    "active_session_id": launched_session_id,
                    "worker_pid": eff_wpid,
                    "worker_pid_started_at": eff_wstart,
                    "supervisor_pid": None,
                    "supervisor_pid_started_at": None,
                    "recovery_command": recovery_cmd,
                    "last_detail": safe_err,
                }
                if discord_err_warn is not None:
                    unsupervised_updates["discord_last_error"] = discord_err_warn
                try:
                    merge_monthly_state(
                        rdir,
                        unsupervised_updates,
                        fallback_base=state_doc,
                        now_utc=fail_now,
                    )
                except Exception:
                    pass

                raise MonthlyDirectError(
                    "running_without_supervisor",
                    (
                        f"Colab worker is still running without supervisor (在跑，沒有看守) "
                        f"for run_key={request.run_key}: {safe_err}"
                    ),
                    details={
                        "status": "running_without_supervisor",
                        "status_zh": "在跑，沒有看守",
                        "run_key": request.run_key,
                        "active_session_id": launched_session_id,
                        "worker_pid": eff_wpid,
                        "recovery_command": recovery_cmd,
                        "reason": safe_err,
                    },
                ) from None

        # Failure or SIGHUP/SIGTERM/SIGINT/KeyboardInterrupt AFTER grant consumption and BEFORE worker running:
        # write failed state, update heartbeat to failed (readback verified), and send Discord alert!
        if state_doc is None:
            state_doc = read_monthly_state(rdir) or {
                "run_key": request.run_key,
                "cohort_id": request.cohort_id,
                "request_kind": kind,
                "request_sha256": request.request_sha256,
                "target": auth.target,
                "shadow_prefix": auth.shadow_prefix,
                "mode": auth.mode,
                "grant_id": auth.grant_id,
                "authorization_source": auth.authorization_source,
                "authorized_at": authorized_at_iso,
                "effective_stage_cu_cap": float(effective_stage_cap),
                "sessions": [],
            }
        state_doc["phase"] = "failed"
        state_doc["last_detail"] = safe_err
        state_doc["supervisor_pid"] = None
        state_doc["supervisor_pid_started_at"] = None

        if hb_client is not None and authorized_at_iso:
            try:
                fhb_path, fhb_payload = hb_client.write_heartbeat(
                    cohort_id=request.cohort_id,
                    target=auth.target,
                    stage=f"{kind}_failed",
                    run_key=request.run_key,
                    authorized_at=authorized_at_iso,
                    detail=safe_err,
                    shadow_prefix=auth.shadow_prefix,
                    verify_readback=True,
                )
                if fhb_payload is not None:
                    state_doc["last_heartbeat_at"] = fhb_payload["updated_at"]
                    state_doc["last_heartbeat_stage"] = f"{kind}_failed"
                    state_doc["last_heartbeat_path"] = fhb_path
            except Exception as hb_exc:
                state_doc["failed_heartbeat_error"] = redact_monthly_text(
                    f"{type(hb_exc).__name__}:{hb_exc}",
                    extra_secrets=extra_secrets,
                    bucket_names=bucket_names,
                )

        try:
            eff_notifier = notifier
            if eff_notifier is None:
                eff_notifier = FileDiscordNotifier(
                    secrets_config_path=config.secrets_config_path,
                    bucket_names=bucket_names,
                )
            fail_msg = redact_monthly_text(
                f"[R33 Monthly Direct] 啟動失敗（{kind} / mode=`{auth.mode}` / target=`{auth.target}` / "
                f"cohort=`{request.cohort_id}` / run_key=`{request.run_key}`）：{safe_err}。"
                f"已標記 failed，不會自動改用 Modal。",
                extra_secrets=extra_secrets,
                bucket_names=bucket_names,
            )
            eff_notifier.send_message(fail_msg)
        except Exception as d_exc:
            state_doc["discord_last_error"] = redact_monthly_text(
                f"discord_send_failed:{type(d_exc).__name__}:{d_exc}",
                extra_secrets=extra_secrets,
                bucket_names=bucket_names,
            )

        try:
            write_monthly_state(rdir, state_doc, now_utc=fail_now)
        except Exception:
            pass

        if isinstance(exc, (_StartSignalInterrupt, KeyboardInterrupt)):
            raise MonthlyDirectError(
                "start_interrupted_after_grant",
                f"Start interrupted after grant consumption: {exc}",
            ) from None
        if isinstance(exc, MonthlyDirectError):
            raise
        raise MonthlyDirectError(
            "start_session_failed",
            f"Start failed after grant consumption: {safe_err}",
        ) from None
    finally:
        _restore_signals()
