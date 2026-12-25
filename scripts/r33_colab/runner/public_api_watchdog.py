"""Independent 3-hour force-shutdown watchdog for Public API Colab runtimes (Card #702 SPEC §3.8).

Guarantees:
- Armed BEFORE `POST /v1beta/runtimes` is sent, with the runtime ID written to disk first.
- Deadline starts at boot request send time (`boot_requested_at_epoch + max_runtime_s`, default 3h).
- Runs in its own detached OS session (`start_new_session=True`), completely independent of the
  runner process — even if the runner is killed with `kill -9`, the watchdog still calls
  `DELETE /v1beta/runtimes/{runtime_id}` on time!
- Uses wall-clock UTC epoch (`time.time()`) so Mac sleep/wake triggers immediate catch-up deletion.
- Optionally installs a zero-secret macOS LaunchAgent plist (`RunAtLoad=true`, `StartInterval=60`)
  running `--reconcile-once` via `/bin/zsh -lc`, plus supports runner-startup sweep
  (`reconcile_expired_watchdogs_under_runs_root`), so Mac reboot also catches up and deletes!
- Strict SPEC §3.10 zero-secret guarantee: NEVER writes OAuth/proxy tokens, GCP project IDs,
  account emails, or runtime proxy URLs into `public_api_watchdog.json`, plist files, or logs.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import plistlib
import re
import shlex
import signal
import subprocess
import sys
import time
from typing import Any, Callable, Mapping, Sequence

from .ledger import append_ledger_event
from .public_api import (
    ColabPublicApiClient,
    DEFAULT_COLAB_SESSIONS_PATH,
    DEFAULT_PUBLIC_API_BASE,
    DEFAULT_PUBLIC_API_MAX_RUNTIME_S,
    PublicApiRuntimeGoneError,
    redact_public_api_secrets,
    unregister_cli_store_session,
    validate_runtime_id,
)

WATCHDOG_SCHEMA_VERSION = "r33-colab-public-api-watchdog-v1"
WATCHDOG_STATE_FILENAME = "public_api_watchdog.json"
WATCHDOG_LOG_FILENAME = "public_api_watchdog.log"
DEFAULT_WATCHDOG_POLL_INTERVAL_S = 15.0
DEFAULT_WATCHDOG_DELETE_RETRIES = 5
DEFAULT_WATCHDOG_DELETE_BACKOFF_S: tuple[float, ...] = (2.0, 5.0, 10.0, 20.0, 30.0)
_OWNER_ONLY_MODE = 0o600


def _atomic_write_json_private(path: Path, payload: Mapping[str, Any]) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp"
    serialized = json.dumps(dict(payload), sort_keys=True, indent=2) + "\n"
    fd = os.open(str(tmp), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, _OWNER_ONLY_MODE)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(serialized)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        try:
            os.chmod(path, _OWNER_ONLY_MODE)
        except OSError:
            pass
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def load_watchdog_state(state_path: Path) -> dict[str, Any]:
    path = Path(state_path)
    if not path.is_file():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    return dict(raw) if isinstance(raw, Mapping) else {}


def _safe_launchd_label(run_key: str, runtime_id: str) -> str:
    raw = f"{run_key}-{runtime_id}"
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", raw).strip("-")[:96] or "runtime"
    return f"com.stockvision.r33-colab-watchdog.{cleaned}"


def install_launchd_plist(
    state_path: Path,
    *,
    run_key: str,
    runtime_id: str,
    python_executable: str = sys.executable,
    repo_root: Path | None = None,
    launchd_dir: Path | None = None,
    load_with_launchctl: bool = False,
) -> tuple[str, Path]:
    """Write a zero-secret macOS LaunchAgent plist for Mac-reboot catch-up deletion (SPEC §3.8 & §3.10).

    NEVER embeds tokens, GCP project IDs, account emails, or proxy URLs in the plist.
    """
    label = _safe_launchd_label(run_key, runtime_id)
    target_dir = Path(launchd_dir) if launchd_dir is not None else (Path.home() / "Library" / "LaunchAgents")
    target_dir.mkdir(parents=True, exist_ok=True)
    plist_path = target_dir / f"{label}.plist"
    log_path = Path(state_path).parent / WATCHDOG_LOG_FILENAME
    cwd_path = Path(repo_root).resolve() if repo_root is not None else Path(__file__).resolve().parents[3]

    # Run via login zsh so environment variables (e.g. COLAB_PUBLIC_API_QUOTA_PROJECT from ~/.zshrc)
    # are loaded after reboot without EVER storing the project ID inside the plist file!
    py_cmd = (
        f"cd {shlex.quote(str(cwd_path))} && "
        f"PYTHONPATH={shlex.quote(str(cwd_path))} "
        f"{shlex.quote(str(python_executable))} -m scripts.r33_colab.runner.public_api_watchdog "
        f"--state-file {shlex.quote(str(Path(state_path).resolve()))} --reconcile-once"
    )
    plist_doc = {
        "Label": label,
        "ProgramArguments": ["/bin/zsh", "-lc", py_cmd],
        "RunAtLoad": True,
        "StartInterval": 60,
        "StandardOutPath": str(log_path.resolve()),
        "StandardErrorPath": str(log_path.resolve()),
    }
    tmp_plist = target_dir / f".{label}.{os.getpid()}.tmp"
    with tmp_plist.open("wb") as fh:
        plistlib.dump(plist_doc, fh)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_plist, plist_path)
    try:
        os.chmod(plist_path, _OWNER_ONLY_MODE)
    except OSError:
        pass

    if load_with_launchctl and sys.platform == "darwin":
        try:
            uid = os.getuid()
            subprocess.run(
                ["launchctl", "bootstrap", f"gui/{uid}", str(plist_path)],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
        except Exception:
            pass
    return label, plist_path


def uninstall_launchd_plist(
    plist_path: Path | str | None,
    *,
    label: str | None = None,
    unload_with_launchctl: bool = False,
) -> None:
    if not plist_path:
        return
    p = Path(plist_path)
    if unload_with_launchctl and sys.platform == "darwin":
        try:
            uid = os.getuid()
            target = f"gui/{uid}/{label}" if label else str(p)
            subprocess.run(
                ["launchctl", "bootout", target],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
        except Exception:
            pass
    try:
        p.unlink(missing_ok=True)
    except OSError:
        pass


def arm_watchdog_state(
    *,
    run_dir: Path,
    run_key: str,
    session_name: str,
    runtime_id: str,
    boot_requested_at_utc: datetime,
    max_runtime_s: float = float(DEFAULT_PUBLIC_API_MAX_RUNTIME_S),
    api_base: str = DEFAULT_PUBLIC_API_BASE,
    sessions_store_path: Path = DEFAULT_COLAB_SESSIONS_PATH,
    state_path: Path | None = None,
) -> Path:
    """Persist armed watchdog target BEFORE sending `POST /v1beta/runtimes` (SPEC §3.8)."""
    clean_rt_id = validate_runtime_id(runtime_id)
    if float(max_runtime_s) <= 0.0:
        raise ValueError(f"invalid_max_runtime_s:{max_runtime_s!r}")
    boot_dt = boot_requested_at_utc.astimezone(timezone.utc)
    boot_epoch = float(boot_dt.timestamp())
    deadline_epoch = boot_epoch + float(max_runtime_s)
    deadline_dt = datetime.fromtimestamp(deadline_epoch, tz=timezone.utc)

    target_path = Path(state_path) if state_path is not None else (Path(run_dir) / WATCHDOG_STATE_FILENAME)
    doc = {
        "schema_version": WATCHDOG_SCHEMA_VERSION,
        "run_key": str(run_key),
        "session_name": str(session_name),
        "runtime_id": clean_rt_id,
        "runtime_name": f"runtimes/{clean_rt_id}",
        "boot_requested_at_utc": boot_dt.isoformat(),
        "boot_requested_at_epoch": round(boot_epoch, 6),
        "max_runtime_s": float(max_runtime_s),
        "deadline_utc": deadline_dt.isoformat(),
        "deadline_epoch": round(deadline_epoch, 6),
        "api_base": str(api_base).rstrip("/"),
        "sessions_store_path": str(Path(sessions_store_path)),
        "run_dir": str(Path(run_dir)),
        "status": "armed",
        "disarmed": False,
        "watchdog_pid": None,
        "launchd_label": None,
        "launchd_plist_path": None,
    }
    _atomic_write_json_private(target_path, doc)
    return target_path


def spawn_detached_watchdog(
    state_path: Path,
    *,
    python_executable: str = sys.executable,
    repo_root: Path | None = None,
    poll_interval_s: float = DEFAULT_WATCHDOG_POLL_INTERVAL_S,
    enable_launchd: bool = False,
    launchd_dir: Path | None = None,
    load_with_launchctl: bool = False,
    env: Mapping[str, str] | None = None,
) -> int:
    """Launch an independent detached watchdog process that survives runner `kill -9` & Mac sleep."""
    state_path = Path(state_path).resolve()
    doc = load_watchdog_state(state_path)
    if not doc or not doc.get("runtime_id"):
        raise ValueError(f"watchdog_state_missing_runtime_id:{state_path}")

    cwd_path = Path(repo_root).resolve() if repo_root is not None else Path(__file__).resolve().parents[3]
    child_env = dict(os.environ if env is None else env)
    existing_pp = child_env.get("PYTHONPATH", "")
    cwd_str = str(cwd_path)
    if cwd_str not in existing_pp.split(os.pathsep):
        child_env["PYTHONPATH"] = f"{cwd_str}{os.pathsep}{existing_pp}" if existing_pp else cwd_str

    log_path = state_path.parent / WATCHDOG_LOG_FILENAME
    log_path.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        str(python_executable),
        "-m",
        "scripts.r33_colab.runner.public_api_watchdog",
        "--state-file",
        str(state_path),
        "--poll-interval-s",
        str(max(0.05, float(poll_interval_s))),
    ]
    log_fd = os.open(str(log_path), os.O_CREAT | os.O_WRONLY | os.O_APPEND, _OWNER_ONLY_MODE)
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd_path),
            env=child_env,
            stdin=subprocess.DEVNULL,
            stdout=log_fd,
            stderr=log_fd,
            start_new_session=True,
            close_fds=True,
        )
    finally:
        os.close(log_fd)

    doc["watchdog_pid"] = int(proc.pid)
    if enable_launchd:
        label, plist_path = install_launchd_plist(
            state_path,
            run_key=str(doc.get("run_key") or ""),
            runtime_id=str(doc["runtime_id"]),
            python_executable=python_executable,
            repo_root=cwd_path,
            launchd_dir=launchd_dir,
            load_with_launchctl=load_with_launchctl,
        )
        doc["launchd_label"] = label
        doc["launchd_plist_path"] = str(plist_path)
    _atomic_write_json_private(state_path, doc)
    return int(proc.pid)


def disarm_watchdog_state(
    state_path: Path | None,
    *,
    reason: str = "clean_shutdown",
    unload_with_launchctl: bool = False,
) -> None:
    """Disarm watchdog ONLY after VM deletion is verified gone (stops daemon & removes LaunchAgent)."""
    if state_path is None:
        return
    p = Path(state_path)
    if not p.is_file():
        return
    doc = load_watchdog_state(p)
    if not doc:
        return

    plist_path = doc.get("launchd_plist_path")
    label = doc.get("launchd_label")
    pid = doc.get("watchdog_pid")

    doc["disarmed"] = True
    doc["status"] = "disarmed"
    doc["disarmed_reason"] = str(reason)
    doc["disarmed_at_utc"] = datetime.now(timezone.utc).isoformat()
    _atomic_write_json_private(p, doc)

    uninstall_launchd_plist(
        plist_path,
        label=str(label) if label else None,
        unload_with_launchctl=unload_with_launchctl,
    )
    if isinstance(pid, int) and pid > 0 and pid != os.getpid():
        try:
            os.kill(pid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError, OSError):
            pass


def execute_force_delete_for_state(
    state_path: Path,
    *,
    api_client: ColabPublicApiClient | None = None,
    max_attempts: int = DEFAULT_WATCHDOG_DELETE_RETRIES,
    backoff_s: Sequence[float] = DEFAULT_WATCHDOG_DELETE_BACKOFF_S,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    unload_with_launchctl: bool = False,
) -> dict[str, Any]:
    """Execute forced `DELETE /v1beta/runtimes/{id}` + GET 404 + list-absent verification."""
    p = Path(state_path)
    doc = load_watchdog_state(p)
    if not doc or doc.get("disarmed") is True or doc.get("status") == "disarmed":
        return {"action": "skipped_disarmed", "verified": True}

    runtime_id = str(doc.get("runtime_id") or "").strip()
    if not runtime_id:
        return {"action": "skipped_missing_runtime_id", "verified": False}
    session_name = str(doc.get("session_name") or "").strip()
    api_base = str(doc.get("api_base") or DEFAULT_PUBLIC_API_BASE).strip()
    sessions_store_path = Path(doc.get("sessions_store_path") or DEFAULT_COLAB_SESSIONS_PATH)
    run_dir_raw = str(doc.get("run_dir") or "").strip()
    run_dir = Path(run_dir_raw) if run_dir_raw else p.parent

    client = api_client or ColabPublicApiClient(api_base=api_base)
    secrets = client.get_secrets_best_effort()
    verified = False
    last_error: str | None = None
    attempts_done = 0
    total_attempts = max(1, int(max_attempts))

    for attempt in range(1, total_attempts + 1):
        attempts_done = attempt
        try:
            client.delete_runtime(runtime_id)
        except Exception as exc:
            last_error = str(
                redact_public_api_secrets(
                    f"watchdog_delete_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            )
            if attempt < total_attempts:
                delay = float(backoff_s[min(attempt - 1, len(backoff_s) - 1)]) if backoff_s else 0.0
                if delay > 0:
                    sleep_fn(delay)
            continue

        # Verify GET returns explicit 404 AND list_runtimes does NOT contain runtime_id.
        get_is_404 = False
        list_is_absent = False
        try:
            client.get_runtime(runtime_id, allow_404=False)
            last_error = f"watchdog_runtime_still_exists_after_delete:{runtime_id}"
        except PublicApiRuntimeGoneError:
            get_is_404 = True
        except Exception as exc:
            last_error = str(
                redact_public_api_secrets(
                    f"watchdog_get_verify_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            )

        if get_is_404:
            try:
                live = client.list_runtimes()
                still_listed = any(
                    str(item.get("endpoint") or "").strip() == runtime_id
                    or str(item.get("name") or "").strip() == f"runtimes/{runtime_id}"
                    for item in live
                )
                if not still_listed:
                    list_is_absent = True
                else:
                    last_error = f"watchdog_runtime_still_in_list_after_delete:{runtime_id}"
            except Exception as exc:
                last_error = str(
                    redact_public_api_secrets(
                        f"watchdog_list_verify_error:{type(exc).__name__}:{exc}",
                        extra_secrets=secrets,
                    )
                )

        if get_is_404 and list_is_absent:
            verified = True
            last_error = None
            break

        if attempt < total_attempts:
            delay = float(backoff_s[min(attempt - 1, len(backoff_s) - 1)]) if backoff_s else 0.0
            if delay > 0:
                sleep_fn(delay)

    if verified and session_name:
        try:
            unregister_cli_store_session(
                session_name,
                expected_endpoint=runtime_id,
                sessions_store_path=sessions_store_path,
            )
        except Exception:
            pass

    triggered_at = now_fn().astimezone(timezone.utc).isoformat()
    doc["triggered_at_utc"] = triggered_at
    doc["attempts"] = attempts_done
    doc["delete_verified"] = verified
    doc["last_error"] = (
        str(redact_public_api_secrets(last_error, extra_secrets=secrets)) if last_error else None
    )
    if verified:
        doc["status"] = "triggered_deleted"
        doc["disarmed"] = True
        uninstall_launchd_plist(
            doc.get("launchd_plist_path"),
            label=str(doc["launchd_label"]) if doc.get("launchd_label") else None,
            unload_with_launchctl=unload_with_launchctl,
        )
    else:
        doc["status"] = "triggered_delete_unverified"
    _atomic_write_json_private(p, doc)

    try:
        append_ledger_event(
            run_dir,
            "public_api_watchdog_force_delete",
            {
                "runtime_id": runtime_id,
                "session_name": session_name,
                "verified": verified,
                "attempts": attempts_done,
                "triggered_at_utc": triggered_at,
                "error": doc["last_error"],
            },
            extra_secrets=secrets,
        )
    except Exception:
        pass

    return {
        "action": "force_deleted" if verified else "force_delete_unverified",
        "runtime_id": runtime_id,
        "verified": verified,
        "attempts": attempts_done,
        "error": doc["last_error"],
    }


def run_watchdog_loop(
    state_path: Path,
    *,
    poll_interval_s: float = DEFAULT_WATCHDOG_POLL_INTERVAL_S,
    reconcile_once: bool = False,
    api_client: ColabPublicApiClient | None = None,
    time_fn: Callable[[], float] = time.time,
    sleep_fn: Callable[[float], None] = time.sleep,
    unload_with_launchctl: bool = False,
) -> dict[str, Any]:
    """Wait until wall-clock `deadline_epoch` (surviving runner `kill -9` & Mac sleep) and force DELETE."""
    p = Path(state_path)
    while True:
        doc = load_watchdog_state(p)
        if not doc or doc.get("disarmed") is True or doc.get("status") in ("disarmed", "triggered_deleted"):
            if doc and doc.get("launchd_plist_path"):
                uninstall_launchd_plist(
                    doc.get("launchd_plist_path"),
                    label=str(doc["launchd_label"]) if doc.get("launchd_label") else None,
                    unload_with_launchctl=unload_with_launchctl,
                )
            return {"action": "disarmed", "verified": True}

        deadline_epoch = float(doc.get("deadline_epoch") or 0.0)
        now_epoch = float(time_fn())
        if now_epoch >= deadline_epoch:
            return execute_force_delete_for_state(
                p,
                api_client=api_client,
                sleep_fn=sleep_fn,
                unload_with_launchctl=unload_with_launchctl,
            )

        if reconcile_once:
            return {
                "action": "not_yet_due",
                "remaining_s": round(max(0.0, deadline_epoch - now_epoch), 3),
                "verified": False,
            }

        rem = max(0.0, deadline_epoch - now_epoch)
        sleep_fn(min(max(0.05, float(poll_interval_s)), rem))


def reconcile_expired_watchdogs_under_runs_root(
    runs_root: Path,
    *,
    api_client: ColabPublicApiClient | None = None,
    time_fn: Callable[[], float] = time.time,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Sweep armed watchdog state files under `runs_root` (catches Mac reboot/sleep orphans)."""
    root = Path(runs_root)
    if not root.is_dir():
        return []
    results: list[dict[str, Any]] = []
    for child in sorted(root.iterdir()):
        if not child.is_dir():
            continue
        state_path = child / WATCHDOG_STATE_FILENAME
        if not state_path.is_file():
            continue
        try:
            doc = load_watchdog_state(state_path)
        except Exception:
            continue
        if not doc or doc.get("disarmed") is True or doc.get("status") in ("disarmed", "triggered_deleted"):
            continue
        deadline_epoch = float(doc.get("deadline_epoch") or 0.0)
        if float(time_fn()) >= deadline_epoch:
            res = execute_force_delete_for_state(
                state_path,
                api_client=api_client,
                sleep_fn=sleep_fn,
            )
            results.append(res)
    return results


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Independent 3-hour Colab Public API runtime force-shutdown watchdog."
    )
    parser.add_argument("--state-file", type=Path, required=True, help="Path to public_api_watchdog.json")
    parser.add_argument(
        "--poll-interval-s",
        type=float,
        default=DEFAULT_WATCHDOG_POLL_INTERVAL_S,
        help="Wall-clock check slice in seconds (default: 15.0).",
    )
    parser.add_argument(
        "--reconcile-once",
        action="store_true",
        help="Single-shot catch-up check (used after Mac reboot / LaunchAgent wake).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    # Ignore SIGHUP so detached daemon survives terminal close.
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    res = run_watchdog_loop(
        args.state_file,
        poll_interval_s=args.poll_interval_s,
        reconcile_once=bool(args.reconcile_once),
        unload_with_launchctl=(sys.platform == "darwin"),
    )
    print(json.dumps(redact_public_api_secrets(res), sort_keys=True), flush=True)
    if res.get("action") == "force_delete_unverified":
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
