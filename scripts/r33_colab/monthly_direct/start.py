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
import shutil
import subprocess
from typing import Any, Callable, Sequence

from scripts.r33_colab.poller.c3_adapter import (
    DetachedC3RunnerAdapter,
    _default_pid_alive,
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
    MonthlyDirectConfig,
    MonthlyDirectError,
    RequestKind,
    redact_monthly_structure,
    redact_monthly_text,
    validate_secrets_config_file,
)
from .heartbeat import MonthlyHeartbeatClient
from .preflight import load_and_verify_request, run_preflight
from .prepare import run_prepare
from .state import (
    ensure_private_run_dir,
    is_supervisor_lock_held,
    read_monthly_state,
    read_prepare_status,
    read_target_lock,
    run_dir_for,
    saved_inputs_manifest_path,
    utc_now_iso,
    write_monthly_state,
    write_or_verify_target_lock,
)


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


def _default_spawn_supervisor(
    config: MonthlyDirectConfig,
    *,
    cohort_id: str,
    kind: RequestKind,
    target: str,
    run_key: str,
    run_dir: Path,
    popen_fn: Callable[..., Any] = subprocess.Popen,
) -> tuple[int | None, str | None]:
    """Spawn detached `python -m scripts.r33_colab.monthly_direct supervise` (start_new_session=True)."""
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
        "--poll-interval-s",
        str(config.supervisor_poll_interval_s),
    ]
    if config.lock_receipt_path is not None:
        cmd.extend(["--lock-receipt-path", str(config.lock_receipt_path)])
    for sib in config.sibling_runs_roots:
        cmd.extend(["--sibling-runs-root", str(sib)])
    if config.shadow_heartbeat_disabled:
        cmd.append("--disable-shadow-heartbeat")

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

    # 2. Strict authorization file validation (0 boots on ANY failure).
    auth: MonthlyAuthorization = load_and_validate_authorization(
        authorization_file,
        request=request,
        now_utc=now_utc,
    )
    _emit("auth_validated")

    # 3. Check global consumed-grant lock (read-only pre-check; O_EXCL happens right before boot).
    grant_store = ConsumedGrantStore(config.consumed_grants_dir)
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

    # 6. Run full preflight (0 CU).
    preflight = run_preflight(
        config,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind=kind,
        target=auth.target,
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

    # Ensure auth cu_cap does not exceed computed monthly safe cap.
    effective_stage_cap = min(float(auth.cu_cap), float(preflight.cu_plan.stage_cu_cap_override))
    if effective_stage_cap < preflight.cu_plan.min_required_cu_with_margin:
        raise MonthlyDirectError(
            "authorization_cu_cap_too_low",
            f"Effective stage CU cap ({effective_stage_cap}) < required ({preflight.cu_plan.min_required_cu_with_margin})",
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

    # 8. Ensure prepare has completed & saved F1 copies exist BEFORE consuming grant.
    pstatus = read_prepare_status(rdir) if rdir.exists() else None
    need_prepare = (
        not isinstance(pstatus, dict)
        or str(pstatus.get("stage") or "") != "prepared"
        or not saved_inputs_manifest_path(rdir).is_file()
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

    # 10. STRICT E2 ORDER: preflight + prepare passed -> atomically consume grant (O_EXCL)!
    consume_now = eff_now_fn().astimezone(timezone.utc)
    grant_store.consume_once(auth, consumed_at_utc=consume_now)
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
    state_doc: dict[str, Any] = {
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
        "phase": "starting",
        "active_session_id": None,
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

    # 13. Launch detached C3 worker via DetachedC3RunnerAdapter.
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

    poller_grant = auth.to_poller_grant(authorized_at_utc=consume_now)
    session_result = adapter.start_session(request, poller_grant)
    _emit("worker_started")

    sessions_history.append(
        {
            "session_id": session_result.session_id,
            "grant_id": auth.grant_id,
            "mode": auth.mode,
            "started_at": utc_now_iso(eff_now_fn()),
        }
    )
    state_doc["active_session_id"] = session_result.session_id
    state_doc["phase"] = session_result.status
    state_doc["sessions"] = sessions_history
    write_monthly_state(rdir, state_doc, now_utc=eff_now_fn())

    # 14. Spawn detached supervisor (B7) for reconnects, heartbeats, and Discord alerts.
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
        )
    state_doc["supervisor_pid"] = sup_pid
    state_doc["supervisor_pid_started_at"] = sup_start
    _emit("supervisor_started")

    # 15. Send Discord start notification (non-silent on failure).
    discord_err: str | None = None
    notifier = discord_notifier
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
        state_doc["discord_last_error"] = discord_err
    write_monthly_state(rdir, state_doc, now_utc=eff_now_fn())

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
        supervisor_pid=sup_pid,
        stage_cu_cap_override=effective_stage_cap,
        discord_error=discord_err,
    )
