"""Manual M1-c `release-reservation` subcommand (SA Rulings #2 & #3, CR r4 Must-Fix 1).

NEVER runs automatically during `start`. Default mode is strictly read-only dry-run; `--execute`
acquires an exclusive file lock (plus intra-process thread lock) and releases a stuck `"reserved"`
grant ONLY when ALL 4 binding conditions + session-directory guards + at-most-1-release limit hold
(fail closed if ANY file/check cannot be read or verified):

1. Grant state across ALL 4 files (`grant_id`, `content_sha256`, `grant_tail10`, `answer_fingerprint`)
   is `"reserved"` with matching `reservation_token` (NOT `"consumed"`, NOT partial/mixed/missing/unreadable).
2. Boot attempts ledger (`boot_attempts.jsonl`) is valid/readable and has NO boot attempt matching
   this execution ID / `run_id` / `session_id` / `run_key`.
3. Recorded reserving process (`reserving_pid` + `reserving_pid_started_at`) is confirmed NOT running
   (handles PID recycling via start-time check; fails closed if alive or unverifiable).
4. Grant is still within its 24-hour validity window (not expired).
5. Session-directory guards: NO `worker.pid` or `worker.log` in session dir (and for `mode=start`,
   NO `run.json`, `session_state.json`, or `cu_ledger.jsonl` in run dir), and no active runner/supervisor lock.
6. Durable audit & at-most-1-release-per-grant: writes `release_audit_<grant_hash>.json` atomically via
   `O_CREAT | O_EXCL` (0600) BEFORE unlinking markers, enforcing `release_count <= 1`.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shlex
import shutil
import threading
from typing import Any, Callable, Iterator, Mapping

from scripts.r33_colab.poller.c3_adapter import (
    _default_pid_alive,
    default_pid_start_time,
    is_runner_lock_held,
)
from scripts.r33_colab.runner.boot_ledger import VALID_LEDGER_EVENTS

from .auth import (
    AuthorizationValidationError,
    ConsumedGrantStore,
    _fsync_dir,
    _ignore_termination_signals,
    compute_answer_fingerprint,
    compute_auth_content_sha256,
    compute_grant_tail10,
    parse_strict_tz_iso,
)
from .config import (
    DEFAULT_AUTH_MAX_AGE_SECONDS,
    DEFAULT_CONSUMED_GRANTS_DIR,
    MonthlyDirectConfig,
    MonthlyDirectError,
    TargetKind,
    redact_monthly_structure,
    resolve_default_boot_ledger,
    validate_consumed_grants_dir,
)
from .state import (
    is_supervisor_lock_held,
    monthly_state_path,
    read_monthly_state,
    run_dir_for,
    utc_now_iso,
    write_monthly_state,
)

RELEASE_AUDIT_SCHEMA = "r33-monthly-direct-reservation-release-audit-v1"

_THREAD_LOCKS_GUARD = threading.Lock()
_THREAD_LOCKS_BY_DIR: dict[str, threading.Lock] = {}


def _thread_lock_for_dir(store_dir: Path) -> threading.Lock:
    key = str(Path(store_dir).resolve())
    with _THREAD_LOCKS_GUARD:
        lock = _THREAD_LOCKS_BY_DIR.get(key)
        if lock is None:
            lock = threading.Lock()
            _THREAD_LOCKS_BY_DIR[key] = lock
        return lock


@contextmanager
def _exclusive_release_lock(store_dir: Path) -> Iterator[None]:
    """Serialize concurrent `release-reservation --execute` across BOTH threads AND processes."""
    store_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    tlock = _thread_lock_for_dir(store_dir)
    lock_path = store_dir / ".release_reservation.lock"
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
    with tlock:
        fd = os.open(str(lock_path), flags, 0o600)
        try:
            os.fchmod(fd, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass


@dataclass(frozen=True)
class ReleaseReservationResult:
    """Structured result for `monthly_direct release-reservation` (dry-run or `--execute`)."""

    ok: bool
    dry_run: bool
    eligible: bool
    released: bool
    grant_id: str | None
    run_key: str | None
    run_id: str | None
    session_id: str | None
    target: str
    checks: dict[str, Any]
    errors: tuple[str, ...]
    audit_path: str | None = None
    audit_record: dict[str, Any] | None = None
    cleaned_paths: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "dry_run": self.dry_run,
            "eligible": self.eligible,
            "released": self.released,
            "grant_id": self.grant_id,
            "run_key": self.run_key,
            "run_id": self.run_id,
            "session_id": self.session_id,
            "target": self.target,
            "checks": self.checks,
            "errors": list(self.errors),
            "audit_path": self.audit_path,
            "audit_record": self.audit_record,
            "cleaned_paths": list(self.cleaned_paths),
        }


def build_release_reservation_command(
    config: MonthlyDirectConfig,
    *,
    grant_id: str,
    run_key: str,
    target: str,
    execute: bool = False,
    reason: str | None = None,
) -> list[str]:
    """Build complete `release-reservation` CLI argv."""
    eff_target = str(target or "formal").strip().lower()
    if eff_target not in {"formal", "shadow"}:
        eff_target = "formal"
    cmd = [
        str(config.python_bin),
        "-m",
        "scripts.r33_colab.monthly_direct",
        "release-reservation",
        "--grant-id",
        str(grant_id),
        "--run-key",
        str(run_key),
        "--target",
        eff_target,
        "--runs-root",
        str(config.runs_root),
        "--repo-root",
        str(config.repo_root),
        "--secrets-config",
        str(config.secrets_config_path),
    ]
    boot_ledger = config.boot_attempts_ledger or resolve_default_boot_ledger()
    cmd.extend(["--boot-attempts-ledger", str(boot_ledger)])
    if eff_target == "shadow":
        if config.consumed_grants_dir_override is not None:
            cmd.extend(["--consumed-grants-dir", str(config.consumed_grants_dir_override)])
        elif (
            config.consumed_grants_dir is not None
            and Path(config.consumed_grants_dir).resolve() != Path(DEFAULT_CONSUMED_GRANTS_DIR).resolve()
        ):
            cmd.extend(["--consumed-grants-dir", str(config.consumed_grants_dir)])
    if reason and str(reason).strip():
        cmd.extend(["--reason", str(reason).strip()])
    if execute:
        cmd.append("--execute")
    return cmd


def format_release_reservation_command(
    config: MonthlyDirectConfig,
    *,
    grant_id: str,
    run_key: str,
    target: str,
    execute: bool = False,
    reason: str | None = None,
) -> str:
    """Return a copy-pasteable CWD-independent `release-reservation` shell command (SA Ruling #3)."""
    cmd = build_release_reservation_command(
        config,
        grant_id=grant_id,
        run_key=run_key,
        target=target,
        execute=execute,
        reason=reason,
    )
    repo_root_str = str(Path(config.repo_root).resolve())
    return f"cd {shlex.quote(repo_root_str)} && {shlex.join(cmd)}"


def _load_auth_file_keys(auth_file: Path) -> dict[str, Any]:
    path = Path(auth_file)
    if path.is_symlink():
        raise MonthlyDirectError("authorization_file_is_symlink", "Authorization file must not be a symlink")
    if not path.is_file():
        raise MonthlyDirectError("authorization_file_not_found", f"Authorization file not found: {path.name}")
    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise MonthlyDirectError(
            "authorization_file_invalid_json",
            f"Failed to parse authorization JSON: {type(exc).__name__}",
        ) from None
    if not isinstance(doc, dict):
        raise MonthlyDirectError("authorization_file_not_object", "Authorization file must contain a JSON object")
    grant_id = str(doc.get("grant_id") or "").strip()
    if not grant_id:
        raise MonthlyDirectError("authorization_missing_grant_id", "Authorization file missing grant_id")
    answered_at_raw = str(doc.get("answered_at") or "").strip()
    answered_dt = parse_strict_tz_iso(answered_at_raw, field_name="answered_at")
    answer = str(doc.get("answer") or "").strip()
    return {
        "grant_id": grant_id,
        "grant_tail10": compute_grant_tail10(grant_id),
        "content_sha256": compute_auth_content_sha256(doc),
        "answer_fingerprint": compute_answer_fingerprint(answered_dt, answer),
        "run_key": str(doc.get("run_key") or "").strip() or None,
        "target": str(doc.get("target") or "").strip().lower() or None,
        "mode": str(doc.get("mode") or "").strip().lower() or None,
        "answered_at_dt": answered_dt,
    }


def _check_boot_ledger_has_no_attempt(
    boot_ledger_path: Path | None,
    *,
    run_key: str,
    run_id: str | None,
    session_id: str | None,
    mode: str,
    reserved_at_dt: datetime | None,
) -> tuple[bool, str, dict[str, Any]]:
    """Condition 2: Fail closed if boot_attempts.jsonl is unreadable/corrupt OR contains a matching boot attempt."""
    if boot_ledger_path is None:
        return False, "boot_ledger_path_missing", {"ledger_path": None}
    p = Path(boot_ledger_path)
    if p.is_symlink():
        return False, "boot_ledger_is_symlink", {"ledger_path": str(p)}
    if not p.exists() or not p.is_file():
        return False, "boot_ledger_missing", {"ledger_path": str(p)}
    try:
        raw_bytes = p.read_bytes()
    except OSError as exc:
        return False, f"boot_ledger_unreadable:errno={exc.errno}", {"ledger_path": str(p)}
    if raw_bytes and not raw_bytes.endswith(b"\n"):
        return False, "boot_ledger_incomplete_last_line", {"ledger_path": str(p)}
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError:
        return False, "boot_ledger_invalid_utf8", {"ledger_path": str(p)}

    eff_rk = str(run_key or "").strip()
    eff_rid = str(run_id or "").strip()
    eff_sid = str(session_id or "").strip()
    norm_mode = str(mode or "start").strip().lower()
    total_boot_attempts = 0

    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            return False, f"boot_ledger_corrupt_json:line={line_no}", {"ledger_path": str(p), "line": line_no}
        if not isinstance(obj, Mapping):
            return False, f"boot_ledger_non_object_record:line={line_no}", {"ledger_path": str(p), "line": line_no}
        event_kind = str(obj.get("event") or "").strip()
        if event_kind not in VALID_LEDGER_EVENTS:
            return False, f"boot_ledger_unknown_event:line={line_no}:{event_kind}", {"ledger_path": str(p), "line": line_no}

        rec_ts: datetime | None = None
        raw_ts = obj.get("ts_utc")
        if raw_ts is not None:
            try:
                rec_ts = parse_strict_tz_iso(raw_ts, field_name="ts_utc")
            except AuthorizationValidationError:
                return False, f"boot_ledger_invalid_ts_utc:line={line_no}", {"ledger_path": str(p), "line": line_no}

        if event_kind != "boot_attempt":
            continue
        total_boot_attempts += 1

        rec_rk = str(obj.get("run_key") or "").strip()
        rec_rid = str(obj.get("run_id") or "").strip()
        rec_sess = str(obj.get("session_name") or obj.get("session_id") or "").strip()
        rec_aid = str(obj.get("attempt_id") or "").strip()
        rec_card = str(obj.get("card_id") or "").strip()

        matched_reason: str | None = None
        if eff_sid and (rec_sess == eff_sid or rec_card == eff_sid or eff_sid in rec_aid):
            matched_reason = "boot_attempt_matches_session_id"
        elif eff_rid and (rec_rid == eff_rid or (eff_rid != eff_rk and eff_rid in rec_aid)):
            matched_reason = "boot_attempt_matches_run_id"
        elif eff_rk and (rec_rk == eff_rk or rec_card == eff_rk or eff_rk in rec_aid):
            if norm_mode == "start":
                matched_reason = "boot_attempt_matches_run_key"
            else:
                # For mode=resume, older completed/interrupted prior sessions may share run_key;
                # refuse if session is unspecified, matches our session, or occurred at/after reservation!
                if not rec_sess or rec_sess == eff_sid:
                    matched_reason = "boot_attempt_matches_resume_run_key"
                elif rec_ts is None or reserved_at_dt is None:
                    matched_reason = "boot_attempt_matches_resume_timestamp_unverifiable"
                elif rec_ts >= reserved_at_dt - timedelta(seconds=5):
                    matched_reason = "boot_attempt_after_reservation"

        if matched_reason is not None:
            return False, matched_reason, {
                "ledger_path": str(p),
                "line": line_no,
                "attempt_id": rec_aid,
                "ts_utc": raw_ts,
            }

    return True, "no_matching_boot_attempt", {
        "ledger_path": str(p),
        "scanned_boot_attempts": total_boot_attempts,
    }


def _check_session_dir_guards(
    config: MonthlyDirectConfig,
    *,
    run_key: str,
    session_id: str | None,
    mode: str,
) -> tuple[bool, list[str], dict[str, Any]]:
    """Extra guards: refuse if worker.pid, worker.log, active locks, or (for start) run.json/session_state.json exist."""
    reasons: list[str] = []
    details: dict[str, Any] = {"run_key": run_key, "session_id": session_id, "mode": mode}

    try:
        if is_runner_lock_held(config.runs_root):
            reasons.append("runner_lock_held")
    except Exception:
        reasons.append("runner_lock_probe_failed")

    rdir = run_dir_for(config.runs_root, run_key)
    details["run_dir_exists"] = rdir.exists()
    if not rdir.exists():
        return not reasons, reasons, details

    if is_supervisor_lock_held(rdir):
        reasons.append("supervisor_lock_held")

    norm_mode = str(mode or "start").strip().lower()
    if norm_mode == "start":
        for fname, code in (
            ("run.json", "run_json_exists"),
            ("session_state.json", "session_state_json_exists"),
            ("cu_ledger.jsonl", "cu_ledger_exists"),
        ):
            fp = rdir / fname
            if fp.exists() or fp.is_symlink():
                reasons.append(code)

    poller_dir = rdir / "poller_sessions"
    if poller_dir.is_symlink():
        reasons.append("poller_sessions_is_symlink")
    elif poller_dir.is_dir():
        dirs_to_check: list[Path] = []
        if session_id:
            cand = poller_dir / session_id
            if cand.exists() or cand.is_symlink():
                dirs_to_check.append(cand)
        if norm_mode == "start":
            try:
                for child in sorted(poller_dir.iterdir()):
                    if child.name.startswith("."):
                        continue
                    if child not in dirs_to_check:
                        dirs_to_check.append(child)
            except OSError:
                reasons.append("poller_sessions_unreadable")
        for sdir in dirs_to_check:
            if sdir.is_symlink():
                reasons.append(f"session_dir_is_symlink:{sdir.name}")
                continue
            if not sdir.is_dir():
                continue
            for wf, wcode in (("worker.pid", "worker_pid_exists"), ("worker.log", "worker_log_exists")):
                wp = sdir / wf
                if wp.exists() or wp.is_symlink():
                    reasons.append(wcode)
            sp = sdir / "status.json"
            if sp.exists() or sp.is_symlink():
                if sp.is_symlink():
                    reasons.append("session_status_is_symlink")
                else:
                    try:
                        sdoc = json.loads(sp.read_text(encoding="utf-8"))
                    except Exception:
                        reasons.append("session_status_unreadable")
                    else:
                        if not isinstance(sdoc, Mapping):
                            reasons.append("session_status_invalid")
                        else:
                            if sdoc.get("pid") is not None:
                                reasons.append("session_status_has_worker_pid")
                            sst = str(sdoc.get("status") or "").strip().lower()
                            if sst in {"running", "completed"}:
                                reasons.append(f"session_status_already_{sst}")

    mpath = monthly_state_path(rdir)
    if mpath.exists() or mpath.is_symlink():
        if mpath.is_symlink():
            reasons.append("monthly_state_is_symlink")
        else:
            mstate = read_monthly_state(rdir)
            if mstate is None:
                reasons.append("monthly_state_unreadable")
            else:
                if mstate.get("worker_pid") is not None:
                    reasons.append("monthly_state_has_worker_pid")
                phase = str(mstate.get("phase") or "").strip().lower()
                if norm_mode == "start" and phase in {
                    "running",
                    "running_without_supervisor",
                    "completed",
                    "published",
                }:
                    reasons.append(f"monthly_state_phase_{phase}")

    return not reasons, list(dict.fromkeys(reasons)), details


def _write_audit_excl_0600(audit_path: Path, record: Mapping[str, Any]) -> None:
    payload = (json.dumps(dict(record), sort_keys=True, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(audit_path), flags, 0o600)
    fd_closed = False
    try:
        os.fchmod(fd, 0o600)
        fd_closed = True
        with os.fdopen(fd, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
    except BaseException:
        if not fd_closed:
            try:
                os.close(fd)
            except OSError:
                pass
        with _ignore_termination_signals():
            try:
                audit_path.unlink(missing_ok=True)
            except OSError:
                pass
        raise
    _fsync_dir(audit_path.parent)


def _append_audit_jsonl(store_dir: Path, record: Mapping[str, Any]) -> None:
    jsonl_path = store_dir / "release_audit.jsonl"
    line = (json.dumps(dict(record), sort_keys=True, ensure_ascii=False) + "\n").encode("utf-8")
    flags = os.O_CREAT | os.O_APPEND | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(str(jsonl_path), flags, 0o600)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "ab") as handle:
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())
    except OSError:
        pass


def run_release_reservation(
    config: MonthlyDirectConfig,
    *,
    authorization_file: Path | None = None,
    grant_id: str | None = None,
    run_key: str | None = None,
    target: str | None = None,
    expected_reservation_token: str | None = None,
    execute: bool = False,
    reason: str = "manual_m1c_stuck_reservation_release",
    now_fn: Callable[[], datetime] | None = None,
    pid_alive_fn: Callable[[int], bool] = _default_pid_alive,
    pid_start_time_fn: Callable[[int], str | None] | None = None,
) -> ReleaseReservationResult:
    """Inspect (default dry-run) or manually release (`--execute`) a stuck `"reserved"` grant.

    M1-c only. Fail-closed on ANY missing/unreadable/corrupt/ambiguous condition.
    Enforces at most 1 release per grant via durable O_EXCL audit file.
    """
    eff_now = (now_fn() if now_fn is not None else datetime.now(timezone.utc)).astimezone(timezone.utc)
    eff_start_fn = (
        pid_start_time_fn
        if pid_start_time_fn is not None
        else (default_pid_start_time if pid_alive_fn is _default_pid_alive else None)
    )

    auth_keys: dict[str, Any] | None = None
    if authorization_file is not None:
        auth_keys = _load_auth_file_keys(Path(authorization_file))

    eff_grant_id = (
        str(grant_id or "").strip()
        or (str(auth_keys["grant_id"]) if auth_keys is not None else "")
    )
    if not eff_grant_id:
        raise MonthlyDirectError(
            "release_reservation_target_missing",
            "Provide --authorization-file or --grant-id to release-reservation",
        )
    if auth_keys is not None and grant_id and str(grant_id).strip() != auth_keys["grant_id"]:
        raise MonthlyDirectError(
            "release_reservation_grant_id_mismatch",
            f"--grant-id ({grant_id!r}) != authorization file grant_id ({auth_keys['grant_id']!r})",
        )

    eff_target_raw = (
        str(target or "").strip().lower()
        or (str(auth_keys["target"] or "").strip().lower() if auth_keys is not None else "")
        or "formal"
    )
    if eff_target_raw not in {"formal", "shadow"}:
        raise MonthlyDirectError("invalid_target", f"target must be 'formal' or 'shadow', got {eff_target_raw!r}")
    if auth_keys is not None and auth_keys.get("target") and eff_target_raw != auth_keys["target"]:
        raise MonthlyDirectError(
            "release_reservation_target_mismatch",
            f"--target ({eff_target_raw!r}) != authorization file target ({auth_keys['target']!r})",
        )
    eff_target: TargetKind = eff_target_raw  # type: ignore[assignment]
    eff_consumed_dir = validate_consumed_grants_dir(config, target=eff_target)
    grant_store = ConsumedGrantStore(eff_consumed_dir)
    grant_hash = hashlib.sha256(eff_grant_id.encode("utf-8")).hexdigest()

    def _evaluate_and_maybe_execute() -> ReleaseReservationResult:
        errors: list[str] = []
        checks: dict[str, Any] = {}

        # 0. Durable at-most-1-release audit check.
        audit_path = eff_consumed_dir / f"release_audit_{grant_hash}.json"
        if audit_path.exists() or audit_path.is_symlink():
            checks["release_limit"] = {
                "ok": False,
                "reason": "release_limit_exceeded",
                "audit_path": str(audit_path),
            }
            errors.append("release_limit_exceeded")
        else:
            checks["release_limit"] = {"ok": True, "reason": "not_previously_released"}

        # 1. Condition 1: ALL 4 markers MUST exist, be readable, `state == "reserved"`, with matching token & metadata.
        marker_paths: dict[str, Path] | None = None
        if auth_keys is not None:
            marker_paths = grant_store.marker_paths_from_keys(
                grant_id=auth_keys["grant_id"],
                content_sha256=auth_keys["content_sha256"],
                grant_tail10=auth_keys["grant_tail10"],
                answer_fingerprint=auth_keys["answer_fingerprint"],
            )
        else:
            gpath = eff_consumed_dir / f"grant_{grant_hash}.json"
            gdoc = grant_store._read_marker_doc(gpath)
            if gdoc is None:
                checks["markers"] = {
                    "ok": False,
                    "reason": "grant_marker_missing_or_unreadable",
                }
                errors.append("grant_marker_missing_or_unreadable")
            else:
                csha = str(gdoc.get("content_sha256") or "").strip()
                t10 = str(gdoc.get("grant_tail10") or "").strip()
                afp = str(gdoc.get("answer_fingerprint") or "").strip()
                try:
                    expected_t10 = compute_grant_tail10(eff_grant_id)
                except AuthorizationValidationError:
                    expected_t10 = ""
                if not csha or not t10 or not afp or t10 != expected_t10:
                    checks["markers"] = {
                        "ok": False,
                        "reason": "grant_marker_keys_invalid",
                    }
                    errors.append("grant_marker_keys_invalid")
                else:
                    marker_paths = grant_store.marker_paths_from_keys(
                        grant_id=eff_grant_id,
                        content_sha256=csha,
                        grant_tail10=t10,
                        answer_fingerprint=afp,
                    )

        marker_docs: dict[str, dict[str, Any]] = {}
        reservation_token: str | None = None
        eff_run_key: str | None = str(run_key or "").strip() or (auth_keys["run_key"] if auth_keys else None)
        eff_run_id: str | None = None
        eff_session_id: str | None = None
        eff_mode: str = (auth_keys["mode"] if auth_keys and auth_keys.get("mode") else "start")
        reserving_pid: int | None = None
        reserving_pid_started_at: str | None = None
        grant_created_at_str: str | None = None
        expires_at_str: str | None = None
        reserved_at_str: str | None = None

        if marker_paths is not None:
            marker_errors: list[str] = []
            seen_tokens: set[str] = set()
            seen_states: dict[str, str] = {}
            seen_run_keys: set[str] = set()
            seen_grant_ids: set[str] = set()
            seen_pids: set[Any] = set()
            seen_pid_starts: set[Any] = set()
            seen_session_ids: set[str] = set()
            seen_run_ids: set[str] = set()

            for kind_k, mp in marker_paths.items():
                if mp.is_symlink():
                    marker_errors.append(f"marker_is_symlink:{kind_k}")
                    continue
                if not mp.exists() or not mp.is_file():
                    marker_errors.append(f"marker_missing:{kind_k}")
                    continue
                doc = grant_store._read_marker_doc(mp)
                if doc is None:
                    marker_errors.append(f"marker_unreadable:{kind_k}")
                    continue
                marker_docs[kind_k] = doc
                st = str(doc.get("state") or "").strip().lower()
                seen_states[kind_k] = st or "missing"
                if st != "reserved":
                    marker_errors.append(f"marker_state_not_reserved:{kind_k}:{st or 'missing'}")
                tok = str(doc.get("reservation_token") or "").strip()
                if not tok:
                    marker_errors.append(f"marker_reservation_token_missing:{kind_k}")
                else:
                    seen_tokens.add(tok)
                seen_grant_ids.add(str(doc.get("grant_id") or "").strip())
                seen_run_keys.add(str(doc.get("run_key") or "").strip())
                seen_pids.add(doc.get("reserving_pid"))
                seen_pid_starts.add(doc.get("reserving_pid_started_at"))
                if doc.get("session_id"):
                    seen_session_ids.add(str(doc.get("session_id") or "").strip())
                if doc.get("run_id"):
                    seen_run_ids.add(str(doc.get("run_id") or "").strip())

            if len(marker_docs) != 4:
                marker_errors.append("markers_incomplete")
            if len(seen_tokens) > 1:
                marker_errors.append("reservation_token_mismatch_across_markers")
            elif len(seen_tokens) == 1:
                reservation_token = next(iter(seen_tokens))
            if expected_reservation_token is not None:
                if not reservation_token or reservation_token != str(expected_reservation_token).strip():
                    marker_errors.append("reservation_token_mismatch")
            if seen_grant_ids and seen_grant_ids != {eff_grant_id}:
                marker_errors.append("marker_grant_id_inconsistent")
            if len(seen_run_keys) != 1 or "" in seen_run_keys:
                marker_errors.append("marker_run_key_inconsistent")
            else:
                marker_rk = next(iter(seen_run_keys))
                if eff_run_key and eff_run_key != marker_rk:
                    marker_errors.append("marker_run_key_mismatch")
                eff_run_key = marker_rk
            if len(seen_pids) != 1:
                marker_errors.append("marker_reserving_pid_inconsistent")
            if len(seen_pid_starts) != 1:
                marker_errors.append("marker_reserving_pid_started_at_inconsistent")
            if len(seen_session_ids) > 1:
                marker_errors.append("marker_session_id_inconsistent")
            if len(seen_run_ids) > 1:
                marker_errors.append("marker_run_id_inconsistent")

            if marker_docs:
                ref_doc = marker_docs.get("grant_id") or next(iter(marker_docs.values()))
                raw_pid = ref_doc.get("reserving_pid")
                if isinstance(raw_pid, int) and not isinstance(raw_pid, bool) and raw_pid > 0:
                    reserving_pid = raw_pid
                raw_pstart = ref_doc.get("reserving_pid_started_at")
                if isinstance(raw_pstart, str) and raw_pstart.strip():
                    reserving_pid_started_at = raw_pstart.strip()
                eff_run_id = str(ref_doc.get("run_id") or eff_run_key or "").strip() or None
                eff_session_id = str(ref_doc.get("session_id") or "").strip() or None
                if ref_doc.get("mode"):
                    eff_mode = str(ref_doc["mode"]).strip().lower()
                if ref_doc.get("target") and str(ref_doc["target"]).strip().lower() != eff_target:
                    marker_errors.append("marker_target_mismatch")
                grant_created_at_str = str(ref_doc.get("grant_created_at") or "").strip() or None
                expires_at_str = str(ref_doc.get("expires_at") or "").strip() or None
                reserved_at_str = str(ref_doc.get("reserved_at") or "").strip() or None

                # Also check secondary content_sha256 audit file to prevent rename bypass.
                csha_audit = str(ref_doc.get("content_sha256") or "").strip()
                if csha_audit:
                    alt_audit = eff_consumed_dir / f"release_audit_content_{csha_audit}.json"
                    if alt_audit.exists() or alt_audit.is_symlink():
                        if "release_limit_exceeded" not in errors:
                            checks["release_limit"] = {
                                "ok": False,
                                "reason": "release_limit_exceeded",
                                "audit_path": str(alt_audit),
                            }
                            errors.append("release_limit_exceeded")

            marker_errors = list(dict.fromkeys(marker_errors))
            checks["markers"] = {
                "ok": not marker_errors,
                "states": seen_states,
                "errors": marker_errors,
            }
            errors.extend(marker_errors)

        reserved_at_dt: datetime | None = None
        if reserved_at_str:
            try:
                reserved_at_dt = parse_strict_tz_iso(reserved_at_str, field_name="reserved_at")
            except AuthorizationValidationError:
                reserved_at_dt = None

        # 2. Condition 2: Boot attempts ledger has NO boot attempt for this execution (fail closed if unreadable/corrupt).
        boot_ledger_path = config.boot_attempts_ledger or resolve_default_boot_ledger()
        bl_ok, bl_reason, bl_details = _check_boot_ledger_has_no_attempt(
            boot_ledger_path,
            run_key=eff_run_key or "",
            run_id=eff_run_id,
            session_id=eff_session_id,
            mode=eff_mode,
            reserved_at_dt=reserved_at_dt,
        )
        checks["boot_ledger"] = {"ok": bl_ok, "reason": bl_reason, **bl_details}
        if not bl_ok:
            errors.append(bl_reason)

        # 3. Condition 3: Recorded reserving process (pid + start time) confirmed NOT running.
        if reserving_pid is None or not reserving_pid_started_at:
            checks["reserving_process"] = {
                "ok": False,
                "reason": "reserving_process_metadata_missing",
                "pid": reserving_pid,
                "pid_started_at": reserving_pid_started_at,
            }
            errors.append("reserving_process_metadata_missing")
        else:
            is_alive = bool(pid_alive_fn(reserving_pid))
            if not is_alive:
                checks["reserving_process"] = {
                    "ok": True,
                    "reason": "reserving_process_confirmed_dead",
                    "pid": reserving_pid,
                }
            else:
                cur_start = eff_start_fn(reserving_pid) if eff_start_fn is not None else None
                if not cur_start:
                    checks["reserving_process"] = {
                        "ok": False,
                        "reason": "reserving_process_start_time_unverifiable",
                        "pid": reserving_pid,
                    }
                    errors.append("reserving_process_start_time_unverifiable")
                elif cur_start == reserving_pid_started_at:
                    checks["reserving_process"] = {
                        "ok": False,
                        "reason": "reserving_process_still_alive",
                        "pid": reserving_pid,
                    }
                    errors.append("reserving_process_still_alive")
                else:
                    checks["reserving_process"] = {
                        "ok": True,
                        "reason": "reserving_pid_recycled_original_dead",
                        "pid": reserving_pid,
                    }

        # 4. Condition 4: Grant still within 24h validity window (not expired).
        created_dt: datetime | None = None
        expires_dt: datetime | None = None
        if grant_created_at_str:
            try:
                created_dt = parse_strict_tz_iso(grant_created_at_str, field_name="grant_created_at")
            except AuthorizationValidationError:
                created_dt = None
        if created_dt is None and auth_keys is not None:
            created_dt = auth_keys.get("answered_at_dt")
        if expires_at_str:
            try:
                expires_dt = parse_strict_tz_iso(expires_at_str, field_name="expires_at")
            except AuthorizationValidationError:
                expires_dt = None

        if created_dt is None and expires_dt is None:
            checks["validity_window"] = {
                "ok": False,
                "reason": "grant_validity_timestamps_missing",
            }
            errors.append("grant_validity_timestamps_missing")
        else:
            candidates_exp: list[datetime] = []
            if created_dt is not None:
                candidates_exp.append(created_dt + timedelta(seconds=DEFAULT_AUTH_MAX_AGE_SECONDS))
            if expires_dt is not None:
                candidates_exp.append(expires_dt)
            eff_exp = min(candidates_exp)
            if eff_now > eff_exp:
                checks["validity_window"] = {
                    "ok": False,
                    "reason": "grant_expired",
                    "expires_at": eff_exp.isoformat(),
                    "now_utc": eff_now.isoformat(),
                }
                errors.append("grant_expired")
            else:
                remaining_s = round((eff_exp - eff_now).total_seconds(), 1)
                checks["validity_window"] = {
                    "ok": True,
                    "reason": "within_24h_window",
                    "expires_at": eff_exp.isoformat(),
                    "remaining_seconds": remaining_s,
                }

        # 5. Session-directory & lock guards.
        if eff_run_key:
            sd_ok, sd_reasons, sd_details = _check_session_dir_guards(
                config,
                run_key=eff_run_key,
                session_id=eff_session_id,
                mode=eff_mode,
            )
            checks["session_artifacts"] = {"ok": sd_ok, "reasons": sd_reasons, **sd_details}
            if not sd_ok:
                errors.extend(sd_reasons)
        else:
            checks["session_artifacts"] = {"ok": False, "reasons": ["run_key_unknown"]}
            errors.append("run_key_unknown")

        errors = list(dict.fromkeys(errors))
        eligible = not errors

        if not execute or not eligible:
            return ReleaseReservationResult(
                ok=eligible,
                dry_run=not execute,
                eligible=eligible,
                released=False,
                grant_id=eff_grant_id,
                run_key=eff_run_key,
                run_id=eff_run_id,
                session_id=eff_session_id,
                target=eff_target,
                checks=checks,
                errors=tuple(errors),
            )

        # Execute release under signal protection!
        assert marker_paths is not None
        assert eff_run_key is not None
        ref_doc = marker_docs["grant_id"]
        now_iso = utc_now_iso(eff_now)
        audit_record: dict[str, Any] = {
            "schema_version": RELEASE_AUDIT_SCHEMA,
            "release_count": 1,
            "released_at": now_iso,
            "released_by": "M1-c",
            "reason": str(reason or "manual_m1c_stuck_reservation_release").strip(),
            "grant_id": eff_grant_id,
            "grant_tail10": str(ref_doc.get("grant_tail10") or ""),
            "content_sha256": str(ref_doc.get("content_sha256") or ""),
            "answer_fingerprint": str(ref_doc.get("answer_fingerprint") or ""),
            "run_key": eff_run_key,
            "run_id": eff_run_id,
            "session_id": eff_session_id,
            "reservation_token": reservation_token,
            "reserving_pid": reserving_pid,
            "reserving_pid_started_at": reserving_pid_started_at,
            "grant_created_at": grant_created_at_str,
            "expires_at": expires_at_str,
            "target": eff_target,
            "mode": eff_mode,
        }

        cleaned: list[str] = []
        with _ignore_termination_signals():
            # Write durable O_EXCL audit file FIRST (enforces max 1 release per grant atomically!).
            try:
                _write_audit_excl_0600(audit_path, audit_record)
            except FileExistsError:
                return ReleaseReservationResult(
                    ok=False,
                    dry_run=False,
                    eligible=False,
                    released=False,
                    grant_id=eff_grant_id,
                    run_key=eff_run_key,
                    run_id=eff_run_id,
                    session_id=eff_session_id,
                    target=eff_target,
                    checks={**checks, "release_limit": {"ok": False, "reason": "release_limit_exceeded"}},
                    errors=("release_limit_exceeded",),
                )
            except OSError as exc:
                if exc.errno == errno.EEXIST:
                    return ReleaseReservationResult(
                        ok=False,
                        dry_run=False,
                        eligible=False,
                        released=False,
                        grant_id=eff_grant_id,
                        run_key=eff_run_key,
                        run_id=eff_run_id,
                        session_id=eff_session_id,
                        target=eff_target,
                        checks={**checks, "release_limit": {"ok": False, "reason": "release_limit_exceeded"}},
                        errors=("release_limit_exceeded",),
                    )
                raise MonthlyDirectError(
                    "release_audit_write_failed",
                    f"Failed to write durable release audit record: errno={exc.errno}",
                ) from None

            _append_audit_jsonl(eff_consumed_dir, audit_record)

            # Remove all 4 reservation markers and fsync directory.
            for mp in marker_paths.values():
                try:
                    mp.unlink(missing_ok=True)
                    cleaned.append(str(mp))
                except OSError as exc:
                    raise MonthlyDirectError(
                        "release_marker_unlink_failed",
                        f"Failed to unlink reservation marker {mp.name}: errno={exc.errno}",
                    ) from None
            try:
                _fsync_dir(eff_consumed_dir)
            except OSError:
                pass

            # Clean up pre-launch session dir and `starting`/`failed` monthly_direct_state.json
            # so retry with the same grant won't hit `start_rejected_prior_run_exists`!
            rdir = run_dir_for(config.runs_root, eff_run_key)
            if rdir.is_dir():
                poller_dir = rdir / "poller_sessions"
                if eff_session_id and poller_dir.is_dir():
                    sdir = poller_dir / eff_session_id
                    if sdir.is_dir() and not sdir.is_symlink():
                        shutil.rmtree(sdir, ignore_errors=True)
                        cleaned.append(str(sdir))
                    try:
                        poller_dir.rmdir()
                        cleaned.append(str(poller_dir))
                    except OSError:
                        pass

                mpath = monthly_state_path(rdir)
                if mpath.is_file() and not mpath.is_symlink():
                    mstate = read_monthly_state(rdir)
                    if isinstance(mstate, dict):
                        prior_sessions = list(mstate.get("sessions") or [])
                        m_phase = str(mstate.get("phase") or "").strip().lower()
                        if eff_mode == "start" or not prior_sessions:
                            if m_phase in {"starting", "failed", ""}:
                                try:
                                    mpath.unlink(missing_ok=True)
                                    cleaned.append(str(mpath))
                                except OSError:
                                    pass
                        elif m_phase in {"starting", "failed"}:
                            # Resume retry: preserve prior sessions history so `has_prior_run` remains True.
                            prev_sid = (
                                str(prior_sessions[-1].get("session_id") or "").strip() or None
                                if isinstance(prior_sessions[-1], Mapping)
                                else None
                            )
                            mstate["phase"] = "interrupted"
                            mstate["possibly_started"] = False
                            mstate["active_session_id"] = prev_sid
                            mstate["grant_id"] = None
                            write_monthly_state(rdir, mstate, now_utc=eff_now)
                            cleaned.append(f"reset:{mpath}")

        return ReleaseReservationResult(
            ok=True,
            dry_run=False,
            eligible=True,
            released=True,
            grant_id=eff_grant_id,
            run_key=eff_run_key,
            run_id=eff_run_id,
            session_id=eff_session_id,
            target=eff_target,
            checks=checks,
            errors=(),
            audit_path=str(audit_path),
            audit_record=redact_monthly_structure(audit_record),
            cleaned_paths=tuple(cleaned),
        )

    if execute:
        with _exclusive_release_lock(eff_consumed_dir):
            return _evaluate_and_maybe_execute()
    return _evaluate_and_maybe_execute()
