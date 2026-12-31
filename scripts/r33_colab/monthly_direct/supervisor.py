"""Detached supervisor (B7, reconnect-only, NEVER boots a VM) and strictly read-only `status` (C2).

Binding rules:
- Single supervisor per run_key via non-blocking fcntl flock (`SupervisorLock`).
- Polls `DetachedC3RunnerAdapter.poll_session` every 5 minutes (reconnect-only; NEVER calls `start_session`).
- Updates GCS heartbeat (running / interrupted / completed / failed) preserving `authorized_at` and
  honoring E1 shadow/formal separation.
- Sends Discord alerts (completed, failed, CU cap, no-GPU, idle, 28h-of-36h warning); NEVER auto-Modal!
- Discord config/delivery failures are NEVER silent: persisted to state and surfaced in `status` & exit code.
- `status` is 100% read-only: displays stage, recovered models × windows, CU used, last heartbeat,
  separate live/dead status of supervisor, worker, and watchdog, and 36h remaining countdown.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from typing import Any, Callable, Iterable, Mapping

from scripts.r33_colab.poller.c3_adapter import (
    DetachedC3RunnerAdapter,
    _default_pid_alive,
    default_pid_start_time,
)
from scripts.r33_colab.poller.keychain import read_verified_private_json
from scripts.r33_colab.poller.poller import DiscordNotifier, ExternalRequest, FileDiscordNotifier, RunnerStatus

from .auth import ConsumedGrantStore, parse_strict_tz_iso
from .config import (
    MonthlyDirectConfig,
    MonthlyDirectError,
    POST_AUTH_TIMEOUT_SECONDS,
    POST_AUTH_WARN_SECONDS,
    RequestKind,
    TargetKind,
    redact_monthly_structure,
    redact_monthly_text,
    validate_secrets_config_file,
)
from .heartbeat import MonthlyHeartbeatClient
from .state import (
    SupervisorLock,
    is_supervisor_lock_held,
    monthly_state_path,
    read_monthly_state,
    read_prepare_status,
    read_target_lock,
    run_dir_for,
    utc_now_iso,
    write_monthly_state,
)


def has_active_session_to_supervise(run_dir: Path) -> bool:
    """Return False when `<run_dir>` is prepare-only / has no active session yet (CR r2 Suggestion 2).

    Note: If `monthly_direct_state.json` exists on disk but fails to read/parse, return True so
    the supervisor's resilience path preserves the file and raises a visible alert rather than
    silently exiting.
    """
    rdir = Path(run_dir)
    if not rdir.is_dir():
        return False
    state_file = monthly_state_path(rdir)
    if not state_file.exists():
        return False
    mstate = read_monthly_state(rdir)
    if mstate is None:
        return True
    return bool(str(mstate.get("active_session_id") or "").strip())


def _is_same_pid_alive(
    pid: Any,
    recorded_start: str | None,
    *,
    pid_alive_fn: Callable[[int], bool],
    pid_start_time_fn: Callable[[int], str | None] | None,
) -> tuple[bool, str]:
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False, "pid_missing"
    if not pid_alive_fn(pid):
        return False, "pid_not_alive"
    if recorded_start and pid_start_time_fn is not None:
        current = pid_start_time_fn(pid)
        if not current or current != recorded_start:
            return False, "pid_reused"
    return True, "alive"


def _inspect_watchdog_status(
    run_dir: Path,
    c3_session_state: Mapping[str, Any] | None,
    *,
    pid_alive_fn: Callable[[int], bool],
) -> dict[str, Any]:
    """Read-only inspection of Public API watchdog state and process liveness (B7)."""
    wd_path: Path | None = None
    if isinstance(c3_session_state, Mapping):
        for key in ("active_session", "pending_session"):
            sess = c3_session_state.get(key)
            if isinstance(sess, Mapping) and sess.get("watchdog_state_path"):
                wd_path = Path(str(sess["watchdog_state_path"]))
                break
    if wd_path is None and run_dir.is_dir():
        candidates = sorted(run_dir.glob("*watchdog*.json"))
        if candidates:
            wd_path = candidates[-1]
    if wd_path is None or not wd_path.is_file():
        return {"alive": False, "reason": "watchdog_state_not_found", "pid": None, "armed": False}
    try:
        doc = json.loads(wd_path.read_text(encoding="utf-8"))
    except Exception:
        return {"alive": False, "reason": "watchdog_state_unreadable", "pid": None, "armed": False}
    if not isinstance(doc, Mapping):
        return {"alive": False, "reason": "watchdog_state_invalid", "pid": None, "armed": False}
    armed = not bool(doc.get("disarmed", False))
    pid_raw = doc.get("detached_pid") or doc.get("watchdog_pid") or doc.get("pid")
    pid = int(pid_raw) if isinstance(pid_raw, int) and not isinstance(pid_raw, bool) else None
    if not armed:
        return {"alive": False, "reason": "disarmed", "pid": pid, "armed": False}
    if pid is None or pid <= 0:
        return {"alive": False, "reason": "watchdog_pid_missing", "pid": None, "armed": armed}
    alive = bool(pid_alive_fn(pid))
    return {
        "alive": alive,
        "reason": "alive" if alive else "watchdog_pid_not_alive",
        "pid": pid,
        "armed": armed,
    }


def count_recovered_models_windows(
    run_dir: Path,
    *,
    cohort_id: str,
    kind: RequestKind,
    request_payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Read-only count of recovered models × windows currently in `<run_dir>/outbox/`."""
    outbox = Path(run_dir) / "outbox"
    payload = request_payload if isinstance(request_payload, Mapping) else {}
    if kind == "oof":
        families = [str(m).strip() for m in (payload.get("models") or payload.get("model_set") or ()) if str(m).strip()]
        challengers = [
            str(m).strip()
            for m in (payload.get("challenger_models") or payload.get("challengers") or ())
            if str(m).strip()
        ]
        raw_windows = payload.get("windows") or ()
        window_ids: list[int] = []
        for idx, item in enumerate(raw_windows):
            if isinstance(item, Mapping) and item.get("window_id") is not None:
                window_ids.append(int(item["window_id"]))
            elif isinstance(item, int):
                window_ids.append(int(item))
            else:
                window_ids.append(idx)
        window_ids = sorted(set(window_ids))

        folds_root = outbox / "walk_forward" / "oof_cohorts" / cohort_id / "folds"
        expected_pairs = len(families) * len(window_ids)
        recovered_pairs = 0
        missing_pairs: list[str] = []
        for wid in window_ids:
            fold_dir = folds_root / f"w{wid}"
            for model_name in families:
                art = fold_dir / f"{model_name}.npz"
                if art.is_file() and art.stat().st_size > 0:
                    recovered_pairs += 1
                else:
                    missing_pairs.append(f"{model_name}@w{wid}")
        # Also inspect recovered challenger npzs if present in manifest/outbox.
        recovered_challenger_files = 0
        for wid in window_ids:
            ch_dir = folds_root / f"w{wid}" / "challengers"
            if ch_dir.is_dir():
                recovered_challenger_files += sum(
                    1 for p in ch_dir.glob("*.npz") if p.is_file() and p.stat().st_size > 0
                )
        return {
            "kind": "oof",
            "expected_models": len(families),
            "expected_challengers": len(challengers),
            "expected_windows": len(window_ids),
            "expected_model_windows": expected_pairs,
            "recovered_model_windows": recovered_pairs,
            "recovered_challenger_files": recovered_challenger_files,
            "missing_model_windows": missing_pairs,
        }

    # Full-fit: count recovered model artifacts referenced in terminal payload or candidate dir.
    contract = payload.get("release_training_contract")
    expected_models = [
        str(m).strip()
        for m in (
            (contract.get("models") if isinstance(contract, Mapping) else None)
            or payload.get("promotion_eligible_models")
            or payload.get("models")
            or ()
        )
        if str(m).strip()
    ]
    recovered_models: list[str] = []
    missing_models: list[str] = []
    # Check terminal payload in outbox if present.
    ff_dir = outbox / "walk_forward" / "oof_cohorts" / cohort_id / "full_fit"
    terminal_files = sorted(ff_dir.glob("*.terminal.json")) if ff_dir.is_dir() else []
    term_regs: dict[str, Any] = {}
    if terminal_files:
        try:
            term_doc = json.loads(terminal_files[-1].read_text(encoding="utf-8"))
            stages = term_doc.get("stages") if isinstance(term_doc, Mapping) else {}
            if isinstance(stages, Mapping):
                tr = stages.get("train", {})
                lc = stages.get("artifact_lifecycle", {})
                if isinstance(tr, Mapping) and isinstance(tr.get("artifact_registrations"), Mapping):
                    term_regs.update(tr["artifact_registrations"])
                if isinstance(lc, Mapping) and isinstance(lc.get("results"), Mapping):
                    term_regs.update(lc["results"])
        except Exception:
            pass
    for model_name in expected_models:
        entry = term_regs.get(model_name)
        art_rel = str(entry.get("artifact_path") or "").strip() if isinstance(entry, Mapping) else ""
        if art_rel and (outbox / art_rel).is_file() and (outbox / art_rel).stat().st_size > 0:
            recovered_models.append(model_name)
        else:
            missing_models.append(model_name)
    return {
        "kind": "full_fit",
        "expected_models": len(expected_models),
        "expected_windows": 1,
        "expected_model_windows": len(expected_models),
        "recovered_model_windows": len(recovered_models),
        "recovered_models": recovered_models,
        "missing_models": missing_models,
        "terminal_present": bool(terminal_files),
    }


def compute_36h_clock(
    authorized_at: str | None,
    *,
    now_utc: datetime,
) -> dict[str, Any]:
    """Compute C2 36-hour post-auth countdown from UTC tz-aware `authorized_at`."""
    if not authorized_at:
        return {
            "authorized_at": None,
            "elapsed_seconds": None,
            "remaining_seconds": None,
            "remaining_hours": None,
            "warn_28h_reached": False,
            "expired_36h": False,
        }
    auth_dt = parse_strict_tz_iso(authorized_at, field_name="authorized_at")
    elapsed_s = max(0.0, (now_utc.astimezone(timezone.utc) - auth_dt).total_seconds())
    remaining_s = max(0.0, float(POST_AUTH_TIMEOUT_SECONDS) - elapsed_s)
    return {
        "authorized_at": auth_dt.isoformat(),
        "elapsed_seconds": round(elapsed_s, 1),
        "remaining_seconds": round(remaining_s, 1),
        "remaining_hours": round(remaining_s / 3600.0, 2),
        "warn_28h_reached": elapsed_s >= float(POST_AUTH_WARN_SECONDS),
        "expired_36h": elapsed_s >= float(POST_AUTH_TIMEOUT_SECONDS),
    }


@dataclass(frozen=True)
class SupervisorCycleResult:
    """Result of one reconnect-only supervisor poll cycle."""

    run_key: str
    session_id: str
    status: str
    detail: str
    cu_used: float | None
    heartbeat_written: bool
    alerts_forwarded: int
    warned_28h: bool
    discord_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_key": self.run_key,
            "session_id": self.session_id,
            "status": self.status,
            "detail": self.detail,
            "cu_used": self.cu_used,
            "heartbeat_written": self.heartbeat_written,
            "alerts_forwarded": self.alerts_forwarded,
            "warned_28h": self.warned_28h,
            "discord_error": self.discord_error,
        }


class MonthlyDirectSupervisor:
    """Reconnect-only supervisor for a single run_key (NEVER boots a new VM)."""

    def __init__(
        self,
        config: MonthlyDirectConfig,
        *,
        request: ExternalRequest,
        target: TargetKind,
        shadow_prefix: str | None,
        adapter: DetachedC3RunnerAdapter,
        heartbeat_client: MonthlyHeartbeatClient,
        discord_notifier: DiscordNotifier | None = None,
        now_fn: Callable[[], datetime] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        bucket_names: Iterable[str] = (),
        extra_secrets: Iterable[str] = (),
        starting_grace_seconds: float = 5.0,
        starting_grace_poll_interval_s: float = 0.25,
        pid_alive_fn: Callable[[int], bool] | None = None,
        pid_start_time_fn: Callable[[int], str | None] | None = None,
    ) -> None:
        self._config = config
        self._request = request
        self._target = target
        self._shadow_prefix = shadow_prefix
        self._adapter = adapter
        self._heartbeat = heartbeat_client
        self._discord = discord_notifier
        self._now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self._sleep = sleep_fn
        self._bucket_names = tuple(bucket_names)
        self._extra_secrets = tuple(extra_secrets)
        self._run_dir = run_dir_for(config.runs_root, request.run_key)
        self._starting_grace_seconds = max(0.0, float(starting_grace_seconds))
        self._starting_grace_poll_interval_s = max(0.005, float(starting_grace_poll_interval_s))
        self._pid_alive_fn = pid_alive_fn
        self._pid_start_time_fn = pid_start_time_fn

    def _effective_pid_checkers(self) -> tuple[Callable[[int], bool], Callable[[int], str | None] | None]:
        alive_fn = self._pid_alive_fn or getattr(self._adapter, "_pid_alive", None) or _default_pid_alive
        if self._pid_start_time_fn is not None:
            start_fn: Callable[[int], str | None] | None = self._pid_start_time_fn
        else:
            adapter_start = getattr(self._adapter, "_pid_start_time", None)
            if callable(adapter_start):
                start_fn = adapter_start
            else:
                start_fn = default_pid_start_time if alive_fn is _default_pid_alive else None
        return alive_fn, start_fn

    def _session_has_pid_or_terminal(self, session_id: str) -> bool:
        sess_dir = self._run_dir / "poller_sessions" / session_id
        pidfile = sess_dir / "worker.pid"
        if pidfile.is_file():
            try:
                pdoc = json.loads(pidfile.read_text(encoding="utf-8"))
                if isinstance(pdoc, Mapping):
                    wpid = pdoc.get("pid")
                    if isinstance(wpid, int) and not isinstance(wpid, bool) and wpid > 0:
                        return True
            except Exception:
                pass
        sp = sess_dir / "status.json"
        if sp.is_file():
            try:
                sdoc = json.loads(sp.read_text(encoding="utf-8"))
                if isinstance(sdoc, Mapping):
                    wpid = sdoc.get("pid")
                    if isinstance(wpid, int) and not isinstance(wpid, bool) and wpid > 0:
                        return True
                    st = str(sdoc.get("status") or "").strip().lower()
                    if st in {"completed", "failed", "interrupted"}:
                        return True
            except Exception:
                pass
        c3_sp = self._run_dir / "session_state.json"
        if c3_sp.is_file():
            try:
                c3_doc = json.loads(c3_sp.read_text(encoding="utf-8"))
                if isinstance(c3_doc, Mapping) and c3_doc.get("active_session"):
                    return True
            except Exception:
                pass
        return False

    def _persisted_monthly_worker_alive(self, state: Mapping[str, Any]) -> tuple[bool, int | None]:
        alive_fn, start_fn = self._effective_pid_checkers()
        wpid = state.get("worker_pid")
        wstart = str(state.get("worker_pid_started_at") or "").strip() or None
        alive, _ = _is_same_pid_alive(
            wpid,
            wstart,
            pid_alive_fn=alive_fn,
            pid_start_time_fn=start_fn,
        )
        return alive, (int(wpid) if alive and isinstance(wpid, int) else None)

    def _await_starting_worker_grace(
        self,
        session_id: str,
        state: Mapping[str, Any],
    ) -> RunnerStatus | None:
        """CR r4 Suggestion 2: Check persisted PID / wait briefly before concluding `interrupted` during `starting`/`possibly_started`."""
        is_starting = (
            str(state.get("phase") or "").strip().lower() == "starting"
            or bool(state.get("possibly_started"))
        )
        if not is_starting:
            return None
        if self._session_has_pid_or_terminal(session_id):
            return None

        waited = 0.0
        grace_s = self._starting_grace_seconds
        poll_step = min(self._starting_grace_poll_interval_s, grace_s) if grace_s > 0 else 0.0
        while grace_s > 0 and waited < grace_s:
            step = min(poll_step, grace_s - waited)
            if step <= 0:
                break
            self._sleep(step)
            waited += step
            if self._session_has_pid_or_terminal(session_id):
                return None

        # After grace window: if worker.pid/status.json still not written, check latest persisted
        # worker_pid in monthly_direct_state.json before letting poll_session conclude `interrupted`.
        latest_state = read_monthly_state(self._run_dir) or state
        persisted_alive, persisted_pid = self._persisted_monthly_worker_alive(latest_state)
        if persisted_alive and persisted_pid is not None:
            return RunnerStatus(
                session_id=session_id,
                status="running",
                detail=f"detached_worker_starting_pid_alive:pid={persisted_pid}",
                cu_used=(
                    float(latest_state["cu_used"])
                    if isinstance(latest_state, Mapping) and latest_state.get("cu_used") is not None
                    else None
                ),
            )
        return None

    def _redact(self, text: str) -> str:
        return redact_monthly_text(
            text,
            extra_secrets=self._extra_secrets,
            bucket_names=self._bucket_names,
        )

    def _send_discord(self, message: str, state: dict[str, Any]) -> str | None:
        """Send Discord notification and record any failure visibly in state (never silent!)."""
        safe_msg = self._redact(message)
        notifier = self._discord
        if notifier is None:
            try:
                notifier = FileDiscordNotifier(
                    secrets_config_path=self._config.secrets_config_path,
                    bucket_names=self._bucket_names,
                )
            except Exception as exc:
                err = self._redact(f"discord_config_error:{type(exc).__name__}:{exc}")
                state["discord_last_error"] = err
                return err
        try:
            notifier.send_message(safe_msg)
            state["discord_last_error"] = None
            return None
        except Exception as exc:
            err = self._redact(f"discord_send_failed:{type(exc).__name__}:{exc}")
            state["discord_last_error"] = err
            return err

    def run_one_cycle(self) -> SupervisorCycleResult:
        """Poll detached C3 worker once (reconnect-only), refresh heartbeat, forward Discord alerts."""
        now_utc = self._now_fn().astimezone(timezone.utc)
        state = read_monthly_state(self._run_dir)
        if state is None:
            raise MonthlyDirectError(
                "monthly_state_missing",
                f"monthly_direct_state.json missing for run_key={self._request.run_key}",
            )
        session_id = str(state.get("active_session_id") or "").strip()
        if not session_id:
            raise MonthlyDirectError(
                "active_session_id_missing",
                f"No active_session_id recorded for run_key={self._request.run_key}",
            )

        # CR r4 Suggestion 2: If attaching during `starting` / `possibly_started` before worker.pid
        # is written, check persisted PID / wait bounded grace window before concluding `interrupted`.
        grace_status = self._await_starting_worker_grace(session_id, state)

        # Record live supervisor PID on every cycle and clear stale running_without_supervisor markers.
        state["supervisor_pid"] = os.getpid()
        state["supervisor_pid_started_at"] = default_pid_start_time(os.getpid())
        state["possibly_started"] = False
        state.pop("status_zh", None)
        state.pop("recovery_command", None)

        # B7: Strictly reconnect-only via poll_session (NEVER calls start_session!).
        runner_status = (
            grace_status
            if grace_status is not None
            else self._adapter.poll_session(session_id, self._request)
        )

        # Forward new alerts with monotonic seq deduplication.
        delivered_map = dict(state.get("delivered_alert_seqs") or {})
        last_seq = int(delivered_map.get(session_id, 0))
        pending_alerts = sorted(
            (a for a in (runner_status.alerts or ()) if int(a.seq) > last_seq),
            key=lambda a: int(a.seq),
        )
        alerts_forwarded = 0
        discord_err: str | None = state.get("discord_last_error")
        for alert in pending_alerts:
            msg = (
                f"[R33 Monthly Direct] 執行告警（code=`{self._redact(alert.code)}` / "
                f"cohort=`{self._request.cohort_id}` / run_key=`{self._request.run_key}` / "
                f"session=`{session_id}`）：{self._redact(alert.message)}。"
                f"不會自動改用 Modal。"
            )
            err = self._send_discord(msg, state)
            if err:
                discord_err = err
            else:
                alerts_forwarded += 1
            last_seq = max(last_seq, int(alert.seq))
        delivered_map[session_id] = last_seq
        state["delivered_alert_seqs"] = delivered_map

        # C2: Check 28h warning on 36h post-auth clock.
        authorized_at = state.get("authorized_at")
        clock = compute_36h_clock(authorized_at, now_utc=now_utc)
        warned_28h_now = False
        if clock["warn_28h_reached"] and not bool(state.get("warned_28h", False)):
            warn_msg = (
                f"[R33 Monthly Direct] 36 小時倒數警示（已過 28 小時，剩餘約 "
                f"{clock['remaining_hours']} 小時 / cohort=`{self._request.cohort_id}` / "
                f"run_key=`{self._request.run_key}` / status=`{runner_status.status}`）。"
                f"不會自動改用 Modal，請留意後續進度與下一階段授權。"
            )
            err = self._send_discord(warn_msg, state)
            if err:
                discord_err = err
            else:
                state["warned_28h"] = True
                warned_28h_now = True

        # C1 + E1: Write heartbeat preserving authorized_at (routed to shadow path when target=="shadow").
        hb_stage = f"{self._request.request_kind}_{runner_status.status}"
        hb_path, hb_payload = self._heartbeat.write_heartbeat(
            cohort_id=self._request.cohort_id,
            target=self._target,
            stage=hb_stage,
            run_key=self._request.run_key,
            authorized_at=authorized_at,
            session_id=session_id,
            cu_used=runner_status.cu_used,
            detail=runner_status.detail or runner_status.status,
            shadow_prefix=self._shadow_prefix,
            verify_readback=False,
        )
        if hb_payload is not None:
            state["last_heartbeat_at"] = hb_payload["updated_at"]
            state["last_heartbeat_stage"] = hb_stage
            state["last_heartbeat_path"] = hb_path

        # Notify on terminal or interrupted transitions (once per session terminal state).
        prev_phase = str(state.get("phase") or "")
        state["phase"] = runner_status.status
        state["last_detail"] = self._redact(runner_status.detail or "")
        if runner_status.cu_used is not None:
            state["cu_used"] = float(runner_status.cu_used)

        notified_terminal = state.get("terminal_notified_session_id")
        if runner_status.status in {"completed", "failed", "interrupted"} and notified_terminal != session_id:
            cu_frag = f"，CU=`{runner_status.cu_used:.2f}`" if runner_status.cu_used is not None else ""
            detail_frag = f"（{self._redact(runner_status.detail)}）" if runner_status.detail else ""
            if runner_status.status == "completed":
                term_msg = (
                    f"[R33 Monthly Direct] 執行完成（{self._request.request_kind} / "
                    f"cohort=`{self._request.cohort_id}` / run_key=`{self._request.run_key}`"
                    f"{cu_frag}）{detail_frag}。請執行 `publish` 驗證並上傳。"
                )
            elif runner_status.status == "interrupted":
                term_msg = (
                    f"[R33 Monthly Direct] 執行中斷（{self._request.request_kind} / "
                    f"cohort=`{self._request.cohort_id}` / run_key=`{self._request.run_key}`"
                    f"{cu_frag}）{detail_frag}。不會自動改用 Modal，請取得新授權檔後以 mode=resume 續跑。"
                )
            else:
                term_msg = (
                    f"[R33 Monthly Direct] 執行失敗（{self._request.request_kind} / "
                    f"cohort=`{self._request.cohort_id}` / run_key=`{self._request.run_key}`"
                    f"{cu_frag}）{detail_frag}。不會自動改用 Modal，停住通知 Wei。"
                )
            err = self._send_discord(term_msg, state)
            if err:
                discord_err = err
            else:
                state["terminal_notified_session_id"] = session_id

        # If previously notified error cleared, keep latest discord_last_error.
        if prev_phase != runner_status.status:
            state["last_transition_at"] = utc_now_iso(now_utc)
        if runner_status.status in {"completed", "failed", "interrupted"}:
            state["supervisor_pid"] = None
            state["supervisor_pid_started_at"] = None
        write_monthly_state(self._run_dir, state, now_utc=now_utc)

        return SupervisorCycleResult(
            run_key=self._request.run_key,
            session_id=session_id,
            status=runner_status.status,
            detail=self._redact(runner_status.detail or ""),
            cu_used=runner_status.cu_used,
            heartbeat_written=hb_payload is not None,
            alerts_forwarded=alerts_forwarded,
            warned_28h=warned_28h_now,
            discord_error=state.get("discord_last_error"),
        )

    def run_loop(
        self,
        *,
        poll_interval_s: float | None = None,
        max_cycles: int | None = None,
        consecutive_failure_alert_threshold: int = 3,
    ) -> list[SupervisorCycleResult]:
        """Acquire exclusive single-supervisor lock and poll until terminal/interrupted or max_cycles.

        必修 1: Every iteration is wrapped in try/except Exception so a transient error (e.g. GCS 503
        during heartbeat) NEVER kills the supervisor. Logs/records errors and sends a Discord alert
        after `consecutive_failure_alert_threshold` consecutive failures while staying alive.
        """
        # CR r2 Suggestion 2: If no active session exists yet (e.g. prepare-only dir), exit cleanly
        # immediately WITHOUT acquiring/holding SupervisorLock so `start` is never blocked!
        if not has_active_session_to_supervise(self._run_dir):
            return []

        interval = float(
            poll_interval_s if poll_interval_s is not None else self._config.supervisor_poll_interval_s
        )
        alert_threshold = max(1, int(consecutive_failure_alert_threshold))
        results: list[SupervisorCycleResult] = []
        consecutive_failures = 0
        with SupervisorLock(self._run_dir) as acquired:
            if not acquired:
                raise MonthlyDirectError(
                    "supervisor_already_running",
                    f"Another supervisor is already running for run_key={self._request.run_key}",
                )
            cycle = 0
            while True:
                if not has_active_session_to_supervise(self._run_dir):
                    break
                try:
                    res = self.run_one_cycle()
                    consecutive_failures = 0
                    results.append(res)
                except Exception as exc:
                    consecutive_failures += 1
                    safe_err = self._redact(f"supervisor_cycle_error:{type(exc).__name__}:{exc}")
                    discord_err: str | None = None
                    session_id = ""
                    try:
                        now_utc = self._now_fn().astimezone(timezone.utc)
                        # CR r2 Suggestion 1: NEVER overwrite monthly_direct_state.json with {}
                        # if reading it fails! Preserve the existing file on disk.
                        st = read_monthly_state(self._run_dir)
                        should_alert = consecutive_failures >= alert_threshold and (
                            consecutive_failures == alert_threshold
                            or consecutive_failures % alert_threshold == 0
                        )
                        alert_msg = (
                            f"[R33 Monthly Direct] Supervisor 連續失敗 {consecutive_failures} 次"
                            f"（cohort=`{self._request.cohort_id}` / run_key=`{self._request.run_key}`）："
                            f"{safe_err}。Supervisor 仍持續存活重試，不會自動改用 Modal。"
                        )
                        if st is not None:
                            session_id = str(st.get("active_session_id") or "")
                            st["supervisor_pid"] = os.getpid()
                            st["supervisor_pid_started_at"] = default_pid_start_time(os.getpid())
                            st["supervisor_last_error"] = safe_err
                            st["supervisor_last_error_at"] = utc_now_iso(now_utc)
                            st["supervisor_consecutive_failures"] = consecutive_failures
                            if should_alert:
                                discord_err = self._send_discord(alert_msg, st)
                            write_monthly_state(self._run_dir, st, now_utc=now_utc)
                        elif should_alert:
                            discord_err = self._send_discord(alert_msg, {})
                    except Exception:
                        pass
                    res = SupervisorCycleResult(
                        run_key=self._request.run_key,
                        session_id=session_id,
                        status="error",
                        detail=safe_err,
                        cu_used=None,
                        heartbeat_written=False,
                        alerts_forwarded=0,
                        warned_28h=False,
                        discord_error=discord_err,
                    )
                    results.append(res)

                cycle += 1
                if res.status in {"completed", "failed", "interrupted"}:
                    break
                if max_cycles is not None and cycle >= int(max_cycles):
                    break
                if interval > 0:
                    self._sleep(interval)
        return results


def get_status(
    config: MonthlyDirectConfig,
    *,
    run_key: str,
    cohort_id: str | None = None,
    kind: RequestKind | None = None,
    request_payload: Mapping[str, Any] | None = None,
    now_utc: datetime | None = None,
    pid_alive_fn: Callable[[int], bool] = _default_pid_alive,
    pid_start_time_fn: Callable[[int], str | None] | None = None,
) -> dict[str, Any]:
    """Strictly read-only status inspection (0 CU, 0 writes, 0 boots; B7 + C2 + SPEC §行為 #10)."""
    eff_now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    eff_start_fn = (
        pid_start_time_fn
        if pid_start_time_fn is not None
        else (default_pid_start_time if pid_alive_fn is _default_pid_alive else None)
    )
    rdir = run_dir_for(config.runs_root, run_key)
    tlock = read_target_lock(rdir) if rdir.exists() else None
    mstate = read_monthly_state(rdir) if rdir.exists() else None
    pstatus = read_prepare_status(rdir) if rdir.exists() else None

    # SA Ruling #3: Strictly read-only inspection of any stuck `"reserved"` grant for this run_key
    # (works even when killed during prepare/download before target_lock/monthly_direct_state exist!).
    mstate_grant_id = str(mstate.get("grant_id") or "").strip() if isinstance(mstate, Mapping) else None
    reservation_info = ConsumedGrantStore(config.resolved_consumed_grants_dir).find_stuck_reservation_for_run_key(
        run_key,
        pid_alive_fn=pid_alive_fn,
        pid_start_time_fn=eff_start_fn,
    )

    eff_cohort = (
        str(cohort_id or "").strip()
        or (str(tlock.get("cohort_id") or "").strip() if isinstance(tlock, Mapping) else "")
        or (str(mstate.get("cohort_id") or "").strip() if isinstance(mstate, Mapping) else "")
        or (str(reservation_info.get("cohort_id") or "").strip() if isinstance(reservation_info, Mapping) else "")
    )
    eff_kind: RequestKind = (
        kind
        or (
            str(tlock.get("request_kind") or "").strip()  # type: ignore[assignment]
            if isinstance(tlock, Mapping) and tlock.get("request_kind") in {"oof", "full_fit"}
            else None
        )
        or (
            str(mstate.get("request_kind") or "").strip()  # type: ignore[assignment]
            if isinstance(mstate, Mapping) and mstate.get("request_kind") in {"oof", "full_fit"}
            else None
        )
        or (
            str(reservation_info.get("kind") or "").strip()  # type: ignore[assignment]
            if isinstance(reservation_info, Mapping) and reservation_info.get("kind") in {"oof", "full_fit"}
            else "oof"
        )
    )

    # Load saved request payload if not explicitly provided.
    eff_req_payload = request_payload
    if eff_req_payload is None:
        saved_req = rdir / "monthly_direct_saved" / "request.json"
        if saved_req.is_file():
            try:
                eff_req_payload = json.loads(saved_req.read_text(encoding="utf-8"))
            except Exception:
                eff_req_payload = None

    # Read adapter status.json (with worker.pid fallback) and C3 session_state.json (read-only!).
    session_id = str(mstate.get("active_session_id") or "").strip() if isinstance(mstate, Mapping) else ""
    adapter_status: dict[str, Any] | None = None
    if session_id:
        sess_dir = rdir / "poller_sessions" / session_id
        sp = sess_dir / "status.json"
        if sp.is_file():
            try:
                raw = read_verified_private_json(sp, expected_mode=0o600, label="status_adapter_read")
                if isinstance(raw, dict):
                    adapter_status = raw
            except Exception:
                try:
                    adapter_status = json.loads(sp.read_text(encoding="utf-8"))
                except Exception:
                    adapter_status = None
        pidfile = sess_dir / "worker.pid"
        if pidfile.is_file() and (not isinstance(adapter_status, Mapping) or adapter_status.get("pid") is None):
            try:
                pdoc = json.loads(pidfile.read_text(encoding="utf-8"))
                if isinstance(pdoc, Mapping):
                    wpid_pf = pdoc.get("pid")
                    if isinstance(wpid_pf, int) and not isinstance(wpid_pf, bool) and wpid_pf > 0:
                        adapter_status = dict(adapter_status) if isinstance(adapter_status, Mapping) else {"status": "starting"}
                        adapter_status["pid"] = wpid_pf
                        if pdoc.get("pid_started_at") and not adapter_status.get("pid_started_at"):
                            adapter_status["pid_started_at"] = pdoc.get("pid_started_at")
            except Exception:
                pass

    c3_state: dict[str, Any] | None = None
    c3_state_path = rdir / "session_state.json"
    if c3_state_path.is_file():
        try:
            c3_state = json.loads(c3_state_path.read_text(encoding="utf-8"))
        except Exception:
            c3_state = None

    # Separate liveness checks for supervisor, worker, and watchdog (B7).
    sup_pid = mstate.get("supervisor_pid") if isinstance(mstate, Mapping) else None
    sup_start = str(mstate.get("supervisor_pid_started_at") or "").strip() if isinstance(mstate, Mapping) else ""
    sup_alive, sup_reason = _is_same_pid_alive(
        sup_pid,
        sup_start,
        pid_alive_fn=pid_alive_fn,
        pid_start_time_fn=eff_start_fn,
    )
    if not sup_alive and rdir.exists() and is_supervisor_lock_held(rdir):
        sup_alive = True
        sup_reason = "lock_held"

    worker_pid = adapter_status.get("pid") if isinstance(adapter_status, Mapping) else None
    worker_start = str(adapter_status.get("pid_started_at") or "").strip() if isinstance(adapter_status, Mapping) else ""
    if worker_pid is None and isinstance(mstate, Mapping):
        worker_pid = mstate.get("worker_pid")
        worker_start = str(mstate.get("worker_pid_started_at") or "").strip()
    worker_alive, worker_reason = _is_same_pid_alive(
        worker_pid,
        worker_start,
        pid_alive_fn=pid_alive_fn,
        pid_start_time_fn=eff_start_fn,
    )

    watchdog_info = _inspect_watchdog_status(rdir, c3_state, pid_alive_fn=pid_alive_fn)

    # CU used & last heartbeat.
    cu_used: float | None = None
    if isinstance(c3_state, Mapping) and c3_state.get("cumulative_cu") is not None:
        try:
            cu_used = float(c3_state["cumulative_cu"])
        except (TypeError, ValueError):
            pass
    if cu_used is None and isinstance(adapter_status, Mapping) and adapter_status.get("cu_used") is not None:
        try:
            cu_used = float(adapter_status["cu_used"])
        except (TypeError, ValueError):
            pass
    if cu_used is None and isinstance(mstate, Mapping) and mstate.get("cu_used") is not None:
        try:
            cu_used = float(mstate["cu_used"])
        except (TypeError, ValueError):
            pass

    authorized_at = mstate.get("authorized_at") if isinstance(mstate, Mapping) else None
    clock_36h = compute_36h_clock(authorized_at, now_utc=eff_now)

    recovered = count_recovered_models_windows(
        rdir,
        cohort_id=eff_cohort,
        kind=eff_kind,
        request_payload=eff_req_payload,
    )

    # Discord config & delivery health check (SPEC §行為 #10: NEVER silent!).
    discord_errors: list[str] = []
    bucket_names: list[str] = []
    extra_secrets: list[str] = []
    try:
        sec_cfg = validate_secrets_config_file(
            config.secrets_config_path,
            repo_root=config.repo_root,
        )
        bucket_names.append(sec_cfg.gcs_models_bucket)
        extra_secrets.append(sec_cfg.discord_webhook_url)
    except MonthlyDirectError as exc:
        discord_errors.append(exc.code)
    if isinstance(mstate, Mapping) and mstate.get("discord_last_error"):
        discord_errors.append(str(mstate["discord_last_error"]))

    stage = (
        str(mstate.get("phase") or "")
        if isinstance(mstate, Mapping) and mstate.get("phase")
        else (
            str(pstatus.get("stage") or "")
            if isinstance(pstatus, Mapping) and pstatus.get("stage")
            else "not_started"
        )
    )

    eff_target = (
        str(tlock.get("target") or "").strip().lower()
        if isinstance(tlock, Mapping) and tlock.get("target")
        else (
            str(mstate.get("target") or "").strip().lower()
            if isinstance(mstate, Mapping) and mstate.get("target")
            else (
                str(reservation_info.get("target") or "").strip().lower()
                if isinstance(reservation_info, Mapping) and reservation_info.get("target")
                else ("shadow" if eff_cohort.startswith("shadow-") else "formal")
            )
        )
    )
    eff_req_path = (
        str(tlock.get("request_path") or "").strip()
        if isinstance(tlock, Mapping) and tlock.get("request_path")
        else None
    )

    # CR r2 必修 3 / CR r3 SA Ruling #3 & #4 / Suggestion 4:
    # - Whenever worker_alive == True AND supervisor_alive == False, REGARDLESS of persisted `phase`
    #   (even "failed", "running_without_supervisor", "starting", "running", etc.), MUST return:
    #   ok=False, status/stage="running_without_supervisor", status_zh="在跑，沒有看守",
    #   and the exact `supervise` recovery command!
    # - Whenever `stage == "starting"` with `possibly_started` (interrupted with unknown outcome):
    #   MUST return ok=False (exit != 0) AND `recovery_command` so `supervise` can attach by session_id!
    # - Whenever `stage == "failed"` (Suggestion 4): MUST return ok=False (exit != 0)!
    process_errors: list[str] = []
    status_zh: str | None = None
    recovery_command: str | None = None
    possibly_started = bool(
        (isinstance(mstate, Mapping) and mstate.get("possibly_started"))
        or (isinstance(adapter_status, Mapping) and adapter_status.get("possibly_started"))
    )

    def _resolve_recovery_cmd() -> str:
        saved_recovery = (
            str(mstate.get("recovery_command") or "").strip()
            if isinstance(mstate, Mapping)
            else ""
        )
        if saved_recovery and saved_recovery.startswith("cd "):
            return saved_recovery
        from .start import format_supervise_recovery_command

        return format_supervise_recovery_command(
            config,
            cohort_id=eff_cohort or "<cohort_id>",
            kind=eff_kind,
            target=eff_target if eff_target in {"formal", "shadow"} else "formal",
            request_path=eff_req_path,
        )

    if worker_alive and not sup_alive:
        stage = "running_without_supervisor"
        status_zh = "在跑，沒有看守"
        process_errors.append("running_without_supervisor")
        process_errors.append(f"supervisor_dead:{sup_reason}")
        recovery_command = _resolve_recovery_cmd()
    elif stage == "running_without_supervisor":
        if worker_alive and sup_alive:
            stage = "running"
        else:
            status_zh = "在跑，沒有看守"
            process_errors.append("running_without_supervisor")
            if not sup_alive:
                process_errors.append(f"supervisor_dead:{sup_reason}")
            if not worker_alive:
                process_errors.append(f"worker_dead:{worker_reason}")
            recovery_command = _resolve_recovery_cmd()
    elif worker_alive and stage in {"starting", "running"}:
        stage = "running"
    elif stage == "starting":
        if possibly_started:
            process_errors.append("starting_outcome_unknown")
            recovery_command = _resolve_recovery_cmd()
        if not sup_alive:
            process_errors.append(f"supervisor_dead:{sup_reason}")
        if not worker_alive:
            process_errors.append(f"worker_dead:{worker_reason}")
    elif stage == "running":
        if not sup_alive:
            process_errors.append(f"supervisor_dead:{sup_reason}")
        if not worker_alive:
            process_errors.append(f"worker_dead:{worker_reason}")
    elif stage == "failed":
        fail_detail = (
            str(mstate.get("last_detail") or "").strip()
            if isinstance(mstate, Mapping)
            else ""
        )
        if not fail_detail and isinstance(adapter_status, Mapping):
            fail_detail = str(adapter_status.get("detail") or "").strip()
        process_errors.append(f"run_failed:{fail_detail}" if fail_detail else "run_failed")
    elif stage == "interrupted":
        # CR r4 Suggestion 3: `interrupted` MUST return ok=False and non-zero exit code (just like `failed`).
        int_detail = (
            str(mstate.get("last_detail") or "").strip()
            if isinstance(mstate, Mapping)
            else ""
        )
        process_errors.append(f"run_interrupted:{int_detail}" if int_detail else "run_interrupted")

    # SA Ruling #3 + CR r5 SA Ruling #2: Detect stuck `"reserved"` grant and surface clear reason.
    # - When ALL 4 reservation files are present & reserved: surface copy-pasteable `release-reservation` commands.
    # - When incomplete (1-3 of 4 files): fail-closed, tell operator "這份不能解，要新的授權",
    #   and do NOT emit a doomed `release-reservation --execute` command.
    stuck_reservation: dict[str, Any] | None = None
    release_dry_run_cmd: str | None = None
    release_execute_cmd: str | None = None
    if isinstance(reservation_info, Mapping) and not worker_alive:
        res_grant_id = str(reservation_info.get("grant_id") or "").strip()
        res_pid_alive = bool(reservation_info.get("reserving_pid_alive"))
        res_pid_reason = str(reservation_info.get("reserving_pid_reason") or "unknown")
        is_stuck = (not res_pid_alive) or (stage in {"failed", "starting"} and res_grant_id == mstate_grant_id)
        if res_grant_id and is_stuck and stage != "running_without_supervisor":
            all_four_reserved = bool(reservation_info.get("all_four_reserved"))
            present_marker_count = reservation_info.get("present_marker_count")
            missing_markers = list(reservation_info.get("missing_markers") or [])
            stuck_guidance: str | None = None
            if all_four_reserved:
                from .release import format_release_reservation_command

                release_dry_run_cmd = format_release_reservation_command(
                    config,
                    grant_id=res_grant_id,
                    run_key=run_key,
                    target=eff_target if eff_target in {"formal", "shadow"} else "formal",
                    execute=False,
                )
                release_execute_cmd = format_release_reservation_command(
                    config,
                    grant_id=res_grant_id,
                    run_key=run_key,
                    target=eff_target if eff_target in {"formal", "shadow"} else "formal",
                    execute=True,
                )
                stuck_reason = (
                    f"grant_stuck_reserved:{res_pid_reason}"
                    if not res_pid_alive
                    else f"grant_stuck_reserved:stage={stage}:{res_pid_reason}"
                )
            else:
                release_dry_run_cmd = None
                release_execute_cmd = None
                stuck_guidance = "這份不能解，要新的授權"
                if status_zh is None:
                    status_zh = stuck_guidance
                stuck_reason = (
                    f"grant_stuck_reserved_incomplete:{present_marker_count}/4:{stuck_guidance}"
                    if present_marker_count is not None
                    else f"grant_stuck_reserved_incomplete:{stuck_guidance}"
                )
            stuck_reservation = {
                "detected": True,
                "releasable": all_four_reserved,
                "grant_id": res_grant_id,
                "run_key": run_key,
                "run_id": reservation_info.get("run_id"),
                "session_id": reservation_info.get("session_id"),
                "reserving_pid": reservation_info.get("reserving_pid"),
                "reserving_pid_alive": res_pid_alive,
                "reserving_pid_reason": res_pid_reason,
                "all_four_reserved": all_four_reserved,
                "present_marker_count": present_marker_count,
                "missing_markers": missing_markers,
                "reserved_at": reservation_info.get("reserved_at"),
                "expires_at": reservation_info.get("expires_at"),
                "reason": stuck_reason,
                "guidance_zh": stuck_guidance,
                "dry_run_command": release_dry_run_cmd,
                "execute_command": release_execute_cmd,
            }
            if stage in {"not_started", "prepared", "starting"}:
                stage = "stuck_reservation"
            process_errors.append(stuck_reason)

    all_errors = list(dict.fromkeys([*discord_errors, *process_errors]))

    payload: dict[str, Any] = {
        "ok": not all_errors,
        "run_key": run_key,
        "cohort_id": eff_cohort,
        "kind": eff_kind,
        "target": (
            tlock.get("target")
            if isinstance(tlock, Mapping)
            else (
                mstate.get("target")
                if isinstance(mstate, Mapping)
                else (reservation_info.get("target") if isinstance(reservation_info, Mapping) else None)
            )
        ),
        "stage": stage,
        "status": stage,
        "status_zh": status_zh,
        "recovery_command": recovery_command,
        "stuck_reservation": stuck_reservation,
        "release_reservation_dry_run_command": release_dry_run_cmd,
        "release_reservation_execute_command": release_execute_cmd,
        "active_session_id": session_id or None,
        "cu_used": cu_used,
        "last_heartbeat_at": mstate.get("last_heartbeat_at") if isinstance(mstate, Mapping) else None,
        "last_heartbeat_stage": mstate.get("last_heartbeat_stage") if isinstance(mstate, Mapping) else None,
        "recovered": recovered,
        "processes": {
            "supervisor": {"alive": sup_alive, "reason": sup_reason, "pid": sup_pid},
            "worker": {"alive": worker_alive, "reason": worker_reason, "pid": worker_pid},
            "watchdog": watchdog_info,
        },
        "clock_36h": clock_36h,
        "discord": {
            "ok": not discord_errors,
            "errors": discord_errors,
        },
        "errors": all_errors,
    }
    return redact_monthly_structure(
        payload,
        extra_secrets=extra_secrets,
        bucket_names=bucket_names,
    )
