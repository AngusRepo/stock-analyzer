"""Independent 3-hour force-shutdown watchdog for Public API Colab runtimes (Card #702 SPEC §3.8, CR r1 F3/F4).

Guarantees:
- Armed BEFORE `POST /v1beta/runtimes` is sent, with the runtime ID written to disk first.
- Deadline starts at boot request send time (`boot_requested_at_epoch + max_runtime_s`, default 3h).
- Runs in its own detached OS session (`start_new_session=True`), completely independent of the
  runner process — even if the runner is killed with `kill -9`, the watchdog still calls
  `DELETE /v1beta/runtimes/{runtime_id}` on time!
- F4 startup readiness gate: working directory and `PYTHONPATH` are derived from THIS module's
  own repo root (`MODULE_REPO_ROOT = Path(__file__).resolve().parents[3]`), NOT `config.repo_root`.
  On startup, both the detached watchdog and the LaunchAgent perform a read-only
  `GET /v1beta/runtimes` self-check and write `detached_ready_at` / `launchagent_ready_at` into
  `public_api_watchdog.json` ONLY on success. The runner waits up to 60s before sending `POST`.
- F3 infinite retry until verified gone: NEVER gives up on 401/outage/5xx/GET-still-200 after
  `DELETE`; backs off up to max 60s per retry and keeps retrying until `GET` returns explicit 404
  AND `list_runtimes` confirms absent. After 5 consecutive failures emits a best-effort macOS
  notification (`osascript`).
- F3 LaunchAgent without shell rc dependency: invokes `python -m ... --reconcile-once` directly
  with `WorkingDirectory` and `PYTHONPATH` (ZERO secrets in plist; GCP project resolved strictly
  in memory via env var or absolute-path `gcloud config get-value project`).
- Strict SPEC §3.10 zero-secret guarantee: NEVER writes OAuth/proxy tokens, GCP project IDs,
  account emails, or runtime proxy URLs into `public_api_watchdog.json`, plist files, or logs.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import plistlib
import re
import signal
import subprocess
import sys
import time
from typing import Any, Callable, Iterator, Mapping, Sequence

from .boot_ledger import (
    detect_boot_abuse_signal,
    record_boot_abuse_block,
)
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


def _append_watchdog_ledger_event(
    run_dir: Path,
    event_type: str,
    payload: Mapping[str, Any],
    *,
    extra_secrets: Sequence[str] = (),
) -> None:
    """Self-contained redacted JSONL append to `<run_dir>/cu_ledger.jsonl` (decoupled from `ledger.py` for #942 reuse)."""
    target_dir = Path(run_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "event": str(event_type),
        **redact_public_api_secrets(dict(payload), extra_secrets=extra_secrets),
    }
    ledger_path = target_dir / "cu_ledger.jsonl"
    with ledger_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())

def _resolve_watchdog_module_and_root() -> tuple[str, Path]:
    """Dynamically resolve `(dotted_module_name, package_repo_root)` from this file's import path.

    Works verbatim in BOTH `scripts.r33_colab.runner.public_api_watchdog` (stock-analyzer)
    AND `research.colab_public_api.shared.public_api_watchdog` (colab-mining) without hardcoding!
    """
    file_path = Path(__file__).resolve()
    spec_name = getattr(__spec__, "name", None) if "__spec__" in globals() else None
    mod_name = str(spec_name or __name__ or "").strip()
    if mod_name and mod_name != "__main__":
        depth = mod_name.count(".")
        if depth < len(file_path.parents):
            return mod_name, file_path.parents[depth]
    # Fallback when executed directly as a script: walk up `__init__.py` package dirs.
    parts = [file_path.stem]
    cur = file_path.parent
    while (cur / "__init__.py").is_file() and cur.parent != cur:
        parts.append(cur.name)
        cur = cur.parent
    return ".".join(reversed(parts)), cur


WATCHDOG_SCHEMA_VERSION = "r33-colab-public-api-watchdog-v1"
WATCHDOG_STATE_FILENAME = "public_api_watchdog.json"
WATCHDOG_LOG_FILENAME = "public_api_watchdog.log"
WATCHDOG_MODULE_NAME, MODULE_REPO_ROOT = _resolve_watchdog_module_and_root()
DEFAULT_WATCHDOG_POLL_INTERVAL_S = 15.0
DEFAULT_WATCHDOG_READY_TIMEOUT_S = 60.0
DEFAULT_WATCHDOG_READY_POLL_INTERVAL_S = 0.25
DEFAULT_WATCHDOG_DELETE_BACKOFF_S: tuple[float, ...] = (2.0, 5.0, 10.0, 20.0, 30.0, 60.0)
MAX_WATCHDOG_DELETE_BACKOFF_S = 60.0
WATCHDOG_NOTIFY_FAILURE_THRESHOLD = 5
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


@contextmanager
def _watchdog_state_lock(state_path: Path) -> Iterator[None]:
    """Exclusive `fcntl.flock` around watchdog state read-modify-write (CR r2 S3)."""
    p = Path(state_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    lock_path = p.parent / f".{p.name}.lock"
    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, _OWNER_ONLY_MODE)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)


def _mutate_watchdog_state(
    state_path: Path,
    mutator: Callable[[dict[str, Any]], dict[str, Any] | None],
) -> dict[str, Any]:
    """Atomically read-modify-write `public_api_watchdog.json` under `fcntl.flock` (CR r2 S3)."""
    p = Path(state_path)
    with _watchdog_state_lock(p):
        doc = load_watchdog_state(p)
        updated = mutator(doc)
        final_doc = doc if updated is None else dict(updated)
        _atomic_write_json_private(p, final_doc)
        return final_doc


def _update_watchdog_state_fields(state_path: Path, updates: Mapping[str, Any]) -> dict[str, Any]:
    def _apply(doc: dict[str, Any]) -> dict[str, Any]:
        doc.update(dict(updates))
        return doc

    return _mutate_watchdog_state(state_path, _apply)


def _safe_launchd_label(run_key: str, runtime_id: str) -> str:
    raw = f"{run_key}-{runtime_id}"
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", raw).strip("-")[:96] or "runtime"
    return f"com.stockvision.r33-colab-watchdog.{cleaned}"


def _send_macos_notification_best_effort(title: str, message: str) -> bool:
    """Best-effort macOS desktop alert via `osascript` after repeated watchdog delete failures (F3)."""
    if sys.platform != "darwin":
        return False
    safe_title = str(redact_public_api_secrets(title)).replace("\\", "\\\\").replace('"', "'")[:120]
    safe_msg = str(redact_public_api_secrets(message)).replace("\\", "\\\\").replace('"', "'")[:240]
    try:
        proc = subprocess.run(
            ["osascript", "-e", f'display notification "{safe_msg}" with title "{safe_title}"'],
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        return proc.returncode == 0
    except Exception:
        return False


def _is_pid_alive(pid: int | None) -> bool:
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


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
    """Write a zero-secret macOS LaunchAgent plist for reboot catch-up & readiness self-check (F3/F4).

    - Runs `python -m <WATCHDOG_MODULE_NAME> --state-file <path> --reconcile-once`
      directly with `WorkingDirectory` and `PYTHONPATH` pinned to `MODULE_REPO_ROOT` (no `~/.zshrc`
      dependency, works verbatim in both `stock-analyzer` and `colab-mining`!).
    - NEVER embeds OAuth/proxy tokens, GCP project IDs, account emails, or proxy URLs in the plist.
    """
    label = _safe_launchd_label(run_key, runtime_id)
    target_dir = Path(launchd_dir) if launchd_dir is not None else (Path.home() / "Library" / "LaunchAgents")
    target_dir.mkdir(parents=True, exist_ok=True)
    plist_path = target_dir / f"{label}.plist"
    log_path = Path(state_path).parent / WATCHDOG_LOG_FILENAME
    cwd_path = Path(repo_root).resolve() if repo_root is not None else MODULE_REPO_ROOT

    plist_doc = {
        "Label": label,
        "ProgramArguments": [
            str(python_executable),
            "-m",
            WATCHDOG_MODULE_NAME,
            "--state-file",
            str(Path(state_path).resolve()),
            "--reconcile-once",
        ],
        "WorkingDirectory": str(cwd_path),
        "EnvironmentVariables": {
            "PYTHONPATH": str(cwd_path),
            "PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin",
        },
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
            # Ensure clean load even if a stale label existed.
            subprocess.run(
                ["launchctl", "bootout", f"gui/{uid}/{label}"],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            subprocess.run(
                ["launchctl", "bootstrap", f"gui/{uid}", str(plist_path)],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
            subprocess.run(
                ["launchctl", "kickstart", f"gui/{uid}/{label}"],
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
    boot_attempts_ledger: Path | str | None = None,
    card_id: str = "",
    accelerator: str = "L4",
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
        "card_id": str(card_id or ""),
        "accelerator": str(accelerator or "L4"),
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
        "boot_attempts_ledger": (
            str(Path(boot_attempts_ledger)) if boot_attempts_ledger is not None else None
        ),
        "run_dir": str(Path(run_dir)),
        "status": "armed",
        "disarmed": False,
        "watchdog_pid": None,
        "detached_ready_at": None,
        "detached_ready_error": None,
        "launchagent_ready_at": None,
        "launchagent_ready_error": None,
        "consecutive_delete_failures": 0,
        "notified_failure_threshold": False,
        "boot_ledger_block_recorded": False,
        "boot_ledger_block_persist_error": None,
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
    max_delete_backoff_s: float = MAX_WATCHDOG_DELETE_BACKOFF_S,
) -> int:
    """Launch an independent detached watchdog process that survives runner `kill -9` & Mac sleep.

    F4: Always defaults `cwd` and `PYTHONPATH` to `MODULE_REPO_ROOT` (this module's own repo root),
    never trusting an arbitrary `config.repo_root` that may lack `scripts/r33_colab`.
    """
    state_path = Path(state_path).resolve()
    doc = load_watchdog_state(state_path)
    if not doc or not doc.get("runtime_id"):
        raise ValueError(f"watchdog_state_missing_runtime_id:{state_path}")

    cwd_path = Path(repo_root).resolve() if repo_root is not None else MODULE_REPO_ROOT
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
        WATCHDOG_MODULE_NAME,
        "--state-file",
        str(state_path),
        "--poll-interval-s",
        str(max(0.05, float(poll_interval_s))),
        "--max-delete-backoff-s",
        str(max(0.05, float(max_delete_backoff_s))),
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

    updates: dict[str, Any] = {"watchdog_pid": int(proc.pid)}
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
        updates["launchd_label"] = label
        updates["launchd_plist_path"] = str(plist_path)
    _update_watchdog_state_fields(state_path, updates)
    return int(proc.pid)


def wait_for_watchdog_ready(
    state_path: Path,
    *,
    require_launchagent: bool = False,
    timeout_s: float = DEFAULT_WATCHDOG_READY_TIMEOUT_S,
    poll_interval_s: float = DEFAULT_WATCHDOG_READY_POLL_INTERVAL_S,
    monotonic_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
    pid_alive_fn: Callable[[int | None], bool] = _is_pid_alive,
) -> dict[str, Any]:
    """F4 readiness gate: wait up to 60s for detached watchdog (and LaunchAgent) `GET /v1beta/runtimes` readiness.

    Raises `RuntimeError` fail-closed BEFORE `POST` if:
    - Detached watchdog reports `detached_ready_error` or exits prematurely before writing `detached_ready_at`.
    - `require_launchagent=True` and LaunchAgent reports `launchagent_ready_error` or fails to write
      `launchagent_ready_at` within `timeout_s`.
    """
    p = Path(state_path)
    deadline = float(monotonic_fn()) + max(0.0, float(timeout_s))
    while True:
        doc = load_watchdog_state(p)
        if not doc:
            raise RuntimeError(f"watchdog_state_missing_during_readiness:{p}")
        det_ready = bool(doc.get("detached_ready_at"))
        det_err = doc.get("detached_ready_error")
        la_ready = bool(doc.get("launchagent_ready_at"))
        la_err = doc.get("launchagent_ready_error")
        pid = doc.get("watchdog_pid")

        if det_err:
            raise RuntimeError(f"watchdog_detached_readiness_failed:{det_err}")
        if require_launchagent and la_err:
            raise RuntimeError(f"watchdog_launchagent_readiness_failed:{la_err}")
        if det_ready and (not require_launchagent or la_ready):
            return doc
        if not det_ready and pid is not None and not pid_alive_fn(int(pid)):
            # Re-read once in case ready_at was written right before exit
            doc2 = load_watchdog_state(p)
            if doc2.get("detached_ready_error"):
                raise RuntimeError(f"watchdog_detached_readiness_failed:{doc2['detached_ready_error']}")
            if not doc2.get("detached_ready_at"):
                raise RuntimeError(f"watchdog_detached_exited_before_ready:pid={pid}")
            det_ready = True
            if not require_launchagent or doc2.get("launchagent_ready_at"):
                return doc2

        now_m = float(monotonic_fn())
        if now_m >= deadline:
            missing: list[str] = []
            if not det_ready:
                missing.append("detached_ready_at")
            if require_launchagent and not la_ready:
                missing.append("launchagent_ready_at")
            raise RuntimeError(
                f"watchdog_readiness_timeout:missing={','.join(missing)}:timeout_s={timeout_s}"
            )
        sleep_fn(min(max(0.01, float(poll_interval_s)), max(0.0, deadline - now_m)))


def _extract_abuse_signal_from_exc(exc: BaseException) -> str | None:
    if getattr(exc, "status_code", None) == 403:
        return "http_403"
    return detect_boot_abuse_signal(str(exc))


def _record_watchdog_global_block(
    state_path: Path,
    doc: Mapping[str, Any],
    *,
    run_dir: Path,
    runtime_id: str,
    session_name: str,
    phase: str,
    abuse_signal: str,
    redacted_error: str,
    now_utc: datetime,
    secrets: tuple[str, ...],
    notifier: Callable[[str, str], Any] = _send_macos_notification_best_effort,
) -> tuple[bool, str | None]:
    """Record `global_block` to shared `boot_attempts.jsonl` when watchdog hits 403/abuse (SPEC L552 / M3).

    NEVER swallows ledger persistence failures silently: records loud `boot_ledger_block_persist_failed`
    event + watchdog state error + stderr/notification while allowing VM shutdown retries to continue!
    """
    ledger_raw = str(doc.get("boot_attempts_ledger") or "").strip()
    if not ledger_raw:
        return False, None
    ledger_path = Path(ledger_raw)
    try:
        record_boot_abuse_block(
            ledger_path,
            now_utc=now_utc,
            card_id=str(doc.get("card_id") or doc.get("run_key") or ""),
            run_key=str(doc.get("run_key") or ""),
            accelerator=str(doc.get("accelerator") or "L4"),
            transport="public_api",
            abuse_signal=abuse_signal,
            reason=f"watchdog_{phase}:{abuse_signal}:{redacted_error}"[:280],
        )
        _update_watchdog_state_fields(
            state_path,
            {"boot_ledger_block_recorded": True, "boot_ledger_block_persist_error": None},
        )
        return True, None
    except Exception as ledger_exc:
        persist_err = str(
            redact_public_api_secrets(
                f"boot_ledger_block_persist_failed(封鎖沒有記到):phase={phase}:signal={abuse_signal}"
                f":ledger={ledger_path}:{type(ledger_exc).__name__}:{ledger_exc}",
                extra_secrets=secrets,
            )
        )
        try:
            _update_watchdog_state_fields(state_path, {"boot_ledger_block_persist_error": persist_err})
        except Exception:
            pass
        try:
            _append_watchdog_ledger_event(
                run_dir,
                "boot_ledger_block_persist_failed",
                {
                    "runtime_id": runtime_id,
                    "session_name": session_name,
                    "phase": phase,
                    "abuse_signal": abuse_signal,
                    "error": persist_err,
                },
                extra_secrets=secrets,
            )
        except Exception:
            pass
        try:
            print(f"[CRITICAL] {persist_err}", file=sys.stderr, flush=True)
        except Exception:
            pass
        try:
            notifier(
                "StockVision Watchdog CRITICAL: 封鎖沒有記到",
                persist_err,
            )
        except Exception:
            pass
        return False, persist_err


def perform_watchdog_readiness_probe(
    state_path: Path,
    *,
    role: str,  # "detached" | "launchagent"
    api_client: ColabPublicApiClient | None = None,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> bool:
    """F4 startup self-check: run read-only `GET /v1beta/runtimes` and write `*_ready_at` ONLY on success."""
    p = Path(state_path)
    doc = load_watchdog_state(p)
    if not doc:
        return False
    api_base = str(doc.get("api_base") or DEFAULT_PUBLIC_API_BASE).strip()
    ready_key = "detached_ready_at" if role == "detached" else "launchagent_ready_at"
    err_key = "detached_ready_error" if role == "detached" else "launchagent_ready_error"
    client = api_client or ColabPublicApiClient(api_base=api_base)
    secrets = client.get_secrets_best_effort()
    try:
        # Read-only GET verifying imports, OAuth token, GCP project resolution, and API reachability.
        client.list_runtimes()
    except Exception as exc:
        err_msg = str(
            redact_public_api_secrets(
                f"{role}_probe_failed:{type(exc).__name__}:{exc}",
                extra_secrets=secrets,
            )
        )
        _update_watchdog_state_fields(p, {err_key: err_msg})
        probe_sig = _extract_abuse_signal_from_exc(exc)
        if probe_sig is not None:
            run_dir_raw = str(doc.get("run_dir") or "").strip()
            _record_watchdog_global_block(
                p,
                doc,
                run_dir=Path(run_dir_raw) if run_dir_raw else p.parent,
                runtime_id=str(doc.get("runtime_id") or ""),
                session_name=str(doc.get("session_name") or ""),
                phase=f"readiness_{role}",
                abuse_signal=probe_sig,
                redacted_error=err_msg,
                now_utc=now_fn(),
                secrets=secrets,
            )
        return False

    ts_iso = now_fn().astimezone(timezone.utc).isoformat()
    _update_watchdog_state_fields(p, {ready_key: ts_iso, err_key: None})
    return True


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
    captured: dict[str, Any] = {}

    def _mark_disarmed(doc: dict[str, Any]) -> dict[str, Any]:
        if not doc:
            return doc
        captured["plist_path"] = doc.get("launchd_plist_path")
        captured["label"] = doc.get("launchd_label")
        captured["pid"] = doc.get("watchdog_pid")
        doc["disarmed"] = True
        doc["status"] = "disarmed"
        doc["disarmed_reason"] = str(reason)
        doc["disarmed_at_utc"] = datetime.now(timezone.utc).isoformat()
        return doc

    with _watchdog_state_lock(p):
        cur = load_watchdog_state(p)
        if not cur:
            return
        _atomic_write_json_private(p, _mark_disarmed(cur))

    plist_path = captured.get("plist_path")
    label = captured.get("label")
    pid = captured.get("pid")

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


def _attempt_single_delete_and_verify(
    client: ColabPublicApiClient,
    runtime_id: str,
    *,
    secrets: tuple[str, ...],
) -> tuple[bool, str | None, str | None]:
    """Perform one `DELETE` + strict verification (`GET` explicit 404 AND `list_runtimes` absent).

    Returns `(verified_gone, redacted_error, abuse_signal_if_any)`.
    """
    try:
        client.delete_runtime(runtime_id)
    except Exception as exc:
        return (
            False,
            str(
                redact_public_api_secrets(
                    f"watchdog_delete_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ),
            _extract_abuse_signal_from_exc(exc),
        )

    # Verification 1: GET MUST return explicit HTTP 404 (DELETE 200 alone is NEVER sufficient!).
    try:
        rt_still = client.get_runtime(runtime_id, allow_404=False)
        if rt_still is not None:
            return False, f"watchdog_runtime_still_exists_after_delete:{runtime_id}", None
    except PublicApiRuntimeGoneError:
        pass
    except Exception as exc:
        return (
            False,
            str(
                redact_public_api_secrets(
                    f"watchdog_get_verify_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ),
            _extract_abuse_signal_from_exc(exc),
        )

    # Verification 2: API `list_runtimes` MUST NOT contain our runtime.
    try:
        live = client.list_runtimes()
    except Exception as exc:
        return (
            False,
            str(
                redact_public_api_secrets(
                    f"watchdog_list_verify_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ),
            _extract_abuse_signal_from_exc(exc),
        )

    still_listed = any(
        str(item.get("endpoint") or "").strip() == runtime_id
        or str(item.get("name") or "").strip() == f"runtimes/{runtime_id}"
        for item in live
    )
    if still_listed:
        return False, f"watchdog_runtime_still_in_list_after_delete:{runtime_id}", None
    return True, None, None


def execute_force_delete_for_state(
    state_path: Path,
    *,
    api_client: ColabPublicApiClient | None = None,
    max_attempts: int | None = None,
    backoff_s: Sequence[float] = DEFAULT_WATCHDOG_DELETE_BACKOFF_S,
    max_backoff_s: float = MAX_WATCHDOG_DELETE_BACKOFF_S,
    sleep_fn: Callable[[float], None] = time.sleep,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    notify_fn: Callable[[str, str], Any] | None = None,
    unload_with_launchctl: bool = False,
) -> dict[str, Any]:
    """Execute forced `DELETE /v1beta/runtimes/{id}` + strict GET 404 + list-absent verification.

    F3: When `max_attempts is None` (daemon mode), retries INDEFINITELY with backoff capped at
    `max_backoff_s` (default 60s) until verified gone OR state externally marked `disarmed=True`.
    After `WATCHDOG_NOTIFY_FAILURE_THRESHOLD` (5) consecutive failures, emits a best-effort macOS
    notification via `osascript` (or `notify_fn`) and NEVER exits the loop!
    """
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

    notifier = notify_fn or _send_macos_notification_best_effort
    consecutive_failures = int(doc.get("consecutive_delete_failures") or 0)
    notified = bool(doc.get("notified_failure_threshold", False))
    abuse_block_recorded = bool(doc.get("boot_ledger_block_recorded", False))
    verified = False
    last_error: str | None = None
    attempts_done = 0

    while True:
        # Re-read state so external clean shutdown (`disarmed=True`) stops retries gracefully.
        cur_doc = load_watchdog_state(p)
        if cur_doc.get("disarmed") is True or cur_doc.get("status") in ("disarmed", "triggered_deleted"):
            return {"action": "skipped_disarmed", "verified": True}

        attempts_done += 1
        client = api_client or ColabPublicApiClient(api_base=api_base)
        secrets = client.get_secrets_best_effort()
        ok, err_str, abuse_sig = _attempt_single_delete_and_verify(client, runtime_id, secrets=secrets)
        if ok:
            verified = True
            last_error = None
            consecutive_failures = 0
            break

        consecutive_failures += 1
        last_error = str(redact_public_api_secrets(err_str or "delete_unverified", extra_secrets=secrets))
        # M3 / SPEC line 552: Watchdog 403/abuse on DELETE/GET/list MUST write `global_block` to shared
        # `boot_attempts.jsonl` (AFTER attempting shutdown, NEVER skipping retries or swallowing failures!).
        if abuse_sig is not None and not abuse_block_recorded:
            recorded_ok, _ = _record_watchdog_global_block(
                p,
                cur_doc or doc,
                run_dir=run_dir,
                runtime_id=runtime_id,
                session_name=session_name,
                phase="force_delete",
                abuse_signal=abuse_sig,
                redacted_error=last_error,
                now_utc=now_fn(),
                secrets=secrets,
                notifier=notifier,
            )
            if recorded_ok:
                abuse_block_recorded = True
        def _record_retry_failure(cur_state: dict[str, Any]) -> dict[str, Any]:
            cur_state["status"] = "retrying_delete"
            cur_state["attempts"] = int(cur_state.get("attempts") or 0) + 1
            cur_state["consecutive_delete_failures"] = consecutive_failures
            cur_state["last_error"] = last_error
            cur_state["last_attempt_at_utc"] = now_fn().astimezone(timezone.utc).isoformat()
            if consecutive_failures >= WATCHDOG_NOTIFY_FAILURE_THRESHOLD and not cur_state.get(
                "notified_failure_threshold", False
            ):
                cur_state["notified_failure_threshold"] = True
            return cur_state

        if consecutive_failures >= WATCHDOG_NOTIFY_FAILURE_THRESHOLD and not notified:
            notified = True
            try:
                notifier(
                    "StockVision Colab Watchdog Alert",
                    f"Failed {consecutive_failures}x deleting runtime {runtime_id}; continuing retries.",
                )
            except Exception:
                pass
        doc = _mutate_watchdog_state(p, _record_retry_failure)
        try:
            _append_watchdog_ledger_event(
                run_dir,
                "public_api_watchdog_delete_retry_failed",
                {
                    "runtime_id": runtime_id,
                    "session_name": session_name,
                    "attempt": attempts_done,
                    "consecutive_failures": consecutive_failures,
                    "error": last_error,
                },
                extra_secrets=secrets,
            )
        except Exception:
            pass

        if max_attempts is not None and attempts_done >= max(1, int(max_attempts)):
            break

        raw_delay = (
            float(backoff_s[min(consecutive_failures - 1, len(backoff_s) - 1)])
            if backoff_s
            else float(max_backoff_s)
        )
        delay = min(max(0.0, raw_delay), max(0.0, float(max_backoff_s)))
        if delay > 0.0:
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
    plist_to_uninstall: tuple[Path | str | None, str | None] = (None, None)

    def _finalize_state(cur_state: dict[str, Any]) -> dict[str, Any]:
        nonlocal plist_to_uninstall
        cur_state["triggered_at_utc"] = triggered_at
        cur_state["attempts"] = attempts_done
        cur_state["delete_verified"] = verified
        cur_state["consecutive_delete_failures"] = consecutive_failures
        cur_state["last_error"] = last_error
        if verified:
            cur_state["status"] = "triggered_deleted"
            cur_state["disarmed"] = True
            plist_to_uninstall = (
                cur_state.get("launchd_plist_path"),
                str(cur_state["launchd_label"]) if cur_state.get("launchd_label") else None,
            )
        else:
            cur_state["status"] = "retrying_delete"
        return cur_state

    # CR r2 S3 + S4: Persist final status & ledger event BEFORE `launchctl bootout` so a
    # LaunchAgent process never self-terminates before its `triggered_deleted` status is on disk!
    doc = _mutate_watchdog_state(p, _finalize_state)

    try:
        secrets_final = (api_client.get_secrets_best_effort() if api_client is not None else ())
        _append_watchdog_ledger_event(
            run_dir,
            "public_api_watchdog_force_delete",
            {
                "runtime_id": runtime_id,
                "session_name": session_name,
                "verified": verified,
                "attempts": attempts_done,
                "consecutive_failures": consecutive_failures,
                "triggered_at_utc": triggered_at,
                "error": doc["last_error"],
            },
            extra_secrets=secrets_final,
        )
    except Exception:
        pass

    if verified and plist_to_uninstall[0]:
        uninstall_launchd_plist(
            plist_to_uninstall[0],
            label=plist_to_uninstall[1],
            unload_with_launchctl=unload_with_launchctl,
        )

    return {
        "action": "force_deleted" if verified else "force_delete_unverified",
        "runtime_id": runtime_id,
        "verified": verified,
        "attempts": attempts_done,
        "consecutive_failures": consecutive_failures,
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
    notify_fn: Callable[[str, str], Any] | None = None,
    max_delete_backoff_s: float = MAX_WATCHDOG_DELETE_BACKOFF_S,
    unload_with_launchctl: bool = False,
    skip_startup_probe: bool = False,
) -> dict[str, Any]:
    """Wait until wall-clock `deadline_epoch` (surviving runner `kill -9` & Mac sleep) and force DELETE forever until verified."""
    p = Path(state_path)
    doc0 = load_watchdog_state(p)
    if not doc0 or doc0.get("disarmed") is True or doc0.get("status") in ("disarmed", "triggered_deleted"):
        if doc0 and doc0.get("launchd_plist_path"):
            uninstall_launchd_plist(
                doc0.get("launchd_plist_path"),
                label=str(doc0["launchd_label"]) if doc0.get("launchd_label") else None,
                unload_with_launchctl=unload_with_launchctl,
            )
        return {"action": "disarmed", "verified": True}

    # F4: Perform startup readiness self-check (`GET /v1beta/runtimes`) BEFORE waiting!
    if not skip_startup_probe:
        if reconcile_once:
            if not doc0.get("launchagent_ready_at"):
                ok_la = perform_watchdog_readiness_probe(p, role="launchagent", api_client=api_client)
                if not ok_la and float(time_fn()) < float(doc0.get("deadline_epoch") or 0.0):
                    return {"action": "readiness_failed", "verified": False}
        else:
            ok_det = perform_watchdog_readiness_probe(p, role="detached", api_client=api_client)
            if not ok_det:
                return {"action": "readiness_failed", "verified": False}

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
            # Daemon mode retries INDEFINITELY (`max_attempts=None`) until verified gone!
            # One-shot LaunchAgent mode runs a burst of 3 attempts; LaunchAgent StartInterval=60 retries until verified!
            return execute_force_delete_for_state(
                p,
                api_client=api_client,
                max_attempts=(3 if reconcile_once else None),
                max_backoff_s=max_delete_backoff_s,
                sleep_fn=sleep_fn,
                notify_fn=notify_fn,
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
                max_attempts=3,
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
        "--max-delete-backoff-s",
        type=float,
        default=MAX_WATCHDOG_DELETE_BACKOFF_S,
        help="Max retry backoff in seconds when DELETE/verification fails (default: 60.0).",
    )
    parser.add_argument(
        "--reconcile-once",
        action="store_true",
        help="Single-shot readiness + catch-up check (used by LaunchAgent on load & after Mac reboot).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    res = run_watchdog_loop(
        args.state_file,
        poll_interval_s=args.poll_interval_s,
        reconcile_once=bool(args.reconcile_once),
        max_delete_backoff_s=float(args.max_delete_backoff_s),
        unload_with_launchctl=(sys.platform == "darwin"),
    )
    print(json.dumps(redact_public_api_secrets(res), sort_keys=True), flush=True)
    if res.get("action") == "readiness_failed":
        return 3
    if res.get("action") == "force_delete_unverified":
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
