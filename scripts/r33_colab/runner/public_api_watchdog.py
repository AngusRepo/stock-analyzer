"""Independent force-shutdown watchdog for Public API Colab runtimes.

Single canonical implementation shared byte-for-byte between:
- `stockvision-cloudflare-v12/scripts/r33_colab/runner/public_api_watchdog.py` (PR #915 / Card #702)
- `colab-mining/repo/research/colab_public_api/shared/public_api_watchdog.py` (Card #942 / #860 / #943)

Guarantees (Card #942 r2.1 F1-F4 + PR #915 r4.1):
- Armed BEFORE `POST /v1beta/runtimes` is sent, with `runtime_id` & required `boot_attempts_ledger`
  persisted to disk first.
- F2 Zero-keychain-read watchdog:
  - Parent pipes the already-loaded in-memory OAuth credentials (including `refresh_token`) and
    `quota_project` into watchdog via `stdin=PIPE` and immediately closes stdin.
  - Watchdog NEVER reads macOS Keychain, NEVER runs `/usr/bin/security`, NEVER reads legacy
    `token.json`, and NEVER puts credentials in CLI args, env vars, state JSON, plist, or logs.
  - Refreshes expired access tokens purely in memory using `refresh_token`.
- F3 Canonical `machine_stopped` ledger writes:
  - Emits `machine_stopped` with `machine_key` (sha256[:16]) and `reason` (`stopped` or
    `confirmed_absent`) — NEVER writes raw `runtime_id` or a second `boot_result`.
- F4 Ambiguous boot late-appearing VM protection:
  - When armed with `ambiguous_boot=True` (before `mark_watchdog_boot_confirmed`), if the parent
    dies before confirming boot, watchdog enforces the exact same 10-minute continuous absence
    rule (polling every 15s for 600s of BOTH `GET` 404 AND `list_runtimes` absent before writing
    `machine_stopped(reason="confirmed_absent")`). If the VM appears late (30s, 5m, etc.),
    watchdog immediately deletes it with dual verification and writes `machine_stopped(reason="stopped")`.
- Enforces BOTH wall-clock `time.time() >= deadline_epoch` (macOS sleep-proof) AND
  `time.monotonic()` elapsed cap (NTP backward-jump-proof) + optional `parent_pid` death trigger.
- Runs in its own detached OS session (`start_new_session=True`), surviving runner `kill -9`.
- Detects HTTP 403 / abuse signals on every API call and records `global_block` ONCE into
  `boot_attempts.jsonl`, emitting loud `"封鎖沒有記到"` alerts on write failure.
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
import tempfile
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
import urllib.error
import urllib.request

try:
    from .ledger import append_ledger_event as _append_runner_ledger_event
except ImportError:
    _append_runner_ledger_event = None  # Standalone mode (e.g. colab-mining/repo)

from .boot_ledger import (
    BootBlockNotRecordedError,
    detect_boot_abuse_signal,
    record_boot_abuse_block,
    record_machine_stopped,
)
from .public_api import (
    ColabPublicApiClient,
    DEFAULT_AMBIGUOUS_ABSENCE_WINDOW_S,
    DEFAULT_AMBIGUOUS_POLL_INTERVAL_S,
    DEFAULT_COLAB_SESSIONS_PATH,
    DEFAULT_PUBLIC_API_BASE,
    DEFAULT_PUBLIC_API_MAX_RUNTIME_S,
    InMemoryOAuthCredentialSession,
    MAX_TEN_YEAR_SINGLE_VM_RUNTIME_S,
    PublicApiAuthError,
    PublicApiRuntimeGoneError,
    redact_public_api_secrets,
    unregister_cli_store_session,
    validate_runtime_id,
)

WATCHDOG_SCHEMA_VERSION = "r33-colab-public-api-watchdog-v1"
WATCHDOG_STATE_FILENAME = "public_api_watchdog.json"
WATCHDOG_LOG_FILENAME = "public_api_watchdog.log"
WATCHDOG_EVENTS_FILENAME = "public_api_watchdog_events.jsonl"
DEFAULT_WATCHDOG_POLL_INTERVAL_S = 15.0
DEFAULT_WATCHDOG_READY_TIMEOUT_S = 60.0
DEFAULT_WATCHDOG_READY_POLL_INTERVAL_S = 0.25
DEFAULT_WATCHDOG_DELETE_BACKOFF_S: tuple[float, ...] = (2.0, 5.0, 10.0, 20.0, 30.0, 60.0)
MAX_WATCHDOG_DELETE_BACKOFF_S = 60.0
WATCHDOG_NOTIFY_FAILURE_THRESHOLD = 5
MAX_WATCHDOG_RUNTIME_S = 30 * 3600  # 108,000 s (30h hard max, matching monthly MAX_VM_WALL_S; Card #992 §5)
_OWNER_ONLY_MODE = 0o600


def _resolve_watchdog_module_and_root() -> tuple[str, Path]:
    """Resolve importable module name & repo root automatically in either repo."""
    here = Path(__file__).resolve()
    spec_name = __spec__.name if __spec__ is not None and __spec__.name else __name__
    if spec_name and spec_name != "__main__" and "." in spec_name:
        depth = len(spec_name.split(".")) - 1
        if len(here.parents) > depth:
            return spec_name, here.parents[depth]
    parts = here.parts
    for pkg_parts in (
        ("scripts", "r33_colab", "runner", "public_api_watchdog"),
        ("research", "colab_public_api", "shared", "public_api_watchdog"),
    ):
        n = len(pkg_parts)
        if len(parts) >= n and tuple(parts[-n:-1]) == pkg_parts[:-1]:
            return ".".join(pkg_parts), here.parents[n - 1]
    return "scripts.r33_colab.runner.public_api_watchdog", here.parents[3]


WATCHDOG_MODULE_NAME, MODULE_REPO_ROOT = _resolve_watchdog_module_and_root()


def _append_watchdog_event(
    run_dir: Path,
    event_type: str,
    payload: Mapping[str, Any],
    *,
    extra_secrets: Sequence[str] = (),
) -> None:
    if _append_runner_ledger_event is not None:
        _append_runner_ledger_event(run_dir, event_type, dict(payload), extra_secrets=extra_secrets)
        return
    try:
        out_path = Path(run_dir) / WATCHDOG_EVENTS_FILENAME
        out_path.parent.mkdir(parents=True, exist_ok=True)
        record = redact_public_api_secrets(
            {
                "ts_utc": datetime.now(timezone.utc).isoformat(),
                "event": str(event_type),
                **dict(payload),
            },
            extra_secrets=extra_secrets,
        )
        line = json.dumps(record, sort_keys=True, ensure_ascii=False) + "\n"
        fd = os.open(str(out_path), os.O_CREAT | os.O_WRONLY | os.O_APPEND, _OWNER_ONLY_MODE)
        with os.fdopen(fd, "a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
    except Exception:
        pass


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
    """Exclusive `fcntl.flock` around watchdog state read-modify-write."""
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


def _doc_boot_ledger_path(doc: Mapping[str, Any]) -> str:
    return str(doc.get("boot_attempts_ledger") or doc.get("boot_ledger_path") or "").strip()


def _safe_launchd_label(run_key: str, runtime_id: str) -> str:
    raw = f"{run_key}-{runtime_id}"
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", raw).strip("-")[:96] or "runtime"
    return f"com.stockvision.r33-colab-watchdog.{cleaned}"


def _send_macos_notification_best_effort(title: str, message: str) -> bool:
    """Best-effort macOS desktop alert via `osascript` (secondary channel; NEVER raises or blocks teardown)."""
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


class WatchdogLaunchdLoadError(RuntimeError):
    """Raised fail-closed when BOTH `gui/<uid>` and `user/<uid>` LaunchAgent loads fail (Card #992 Mandatory #8)."""


def _read_discord_webhook_from_0600_secrets(
    secrets_config_path: Path | str | None,
) -> tuple[str | None, tuple[str, ...], str | None]:
    """Read Discord webhook URL strictly in memory from a `0600` secrets JSON file (never logs/persists URL)."""
    raw = str(secrets_config_path or "").strip()
    if not raw:
        return None, (), None
    p = Path(raw)
    try:
        if p.is_symlink() or not p.is_file():
            return None, (), "watchdog_secrets_file_missing_or_symlink"
        if os.name == "posix":
            st = p.stat()
            if (st.st_mode & 0o077) != 0:
                return None, (), f"watchdog_secrets_file_insecure_mode:{oct(st.st_mode & 0o777)}"
        parsed = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(parsed, Mapping):
            return None, (), "watchdog_secrets_file_not_object"
        webhook = str(parsed.get("discord_webhook_url") or "").strip()
        extra: list[str] = []
        for key in ("discord_webhook_url", "gcs_models_bucket", "colab_public_api_quota_project"):
            val = str(parsed.get(key) or "").strip()
            if val:
                extra.append(val)
        if not webhook:
            return None, tuple(extra), "watchdog_discord_webhook_missing"
        if not webhook.startswith("https://"):
            return None, tuple(extra), "watchdog_discord_webhook_invalid_scheme"
        return webhook, tuple(extra), None
    except Exception as exc:
        return None, (), f"watchdog_secrets_read_error:{type(exc).__name__}"


def _default_watchdog_http_post(
    url: str,
    body_bytes: bytes,
    headers: Mapping[str, str],
    timeout_s: float,
) -> int:
    req = urllib.request.Request(url, data=body_bytes, headers=dict(headers), method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            return int(getattr(resp, "status", 200))
    except urllib.error.HTTPError as exc:
        return int(exc.code)


def _post_card_comment_via_gh(
    issue_number: int,
    board_repo: str,
    body: str,
    *,
    gh_bin: str = "gh",
    subprocess_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    timeout_s: float = 15.0,
) -> tuple[bool, str | None]:
    """Post a redacted comment to the GitHub confirmation card (never raises)."""
    runner = subprocess_runner or subprocess.run
    try:
        proc = runner(
            [
                str(gh_bin or "gh"),
                "issue",
                "comment",
                str(int(issue_number)),
                "-R",
                str(board_repo).strip(),
                "--body",
                str(body),
            ],
            capture_output=True,
            text=True,
            timeout=timeout_s,
            check=False,
        )
        if proc.returncode == 0:
            return True, None
        err = (proc.stderr or proc.stdout or "").strip()[:200]
        return False, f"gh_comment_rc={proc.returncode}:{err}"
    except Exception as exc:
        return False, f"gh_comment_error:{type(exc).__name__}:{exc}"


def _post_discord_webhook_stdlib(
    webhook_url: str,
    content: str,
    *,
    http_post_fn: Callable[[str, bytes, Mapping[str, str], float], int] | None = None,
    timeout_s: float = 10.0,
    extra_secrets: Sequence[str] = (),
) -> tuple[bool, str | None]:
    """Post a redacted message to Discord webhook via stdlib `urllib` (never raises)."""
    all_secrets = tuple(dict.fromkeys((webhook_url, *extra_secrets)))
    safe_content = str(redact_public_api_secrets(content, extra_secrets=all_secrets))[:1950]
    payload = json.dumps({"content": safe_content}, ensure_ascii=False).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "stockvision-r33-colab-watchdog/1.0",
    }
    post_fn = http_post_fn or _default_watchdog_http_post
    try:
        status = int(post_fn(webhook_url, payload, headers, float(timeout_s)))
        if 200 <= status < 300:
            return True, None
        return False, f"discord_http_status={status}"
    except Exception as exc:
        safe_err = str(redact_public_api_secrets(f"{type(exc).__name__}:{exc}", extra_secrets=all_secrets))
        return False, f"discord_post_error:{safe_err}"


def dispatch_watchdog_notification(
    doc: Mapping[str, Any],
    title: str,
    message: str,
    *,
    secrets: Sequence[str] = (),
    card_comment_fn: Callable[[int, str], Any] | None = None,
    discord_notify_fn: Callable[[str], Any] | None = None,
    desktop_notify_fn: Callable[[str, str], Any] | None = None,
    subprocess_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    http_post_fn: Callable[[str, bytes, Mapping[str, str], float], int] | None = None,
) -> dict[str, Any]:
    """Send watchdog notifications via Card comment + Discord (primary), with macOS desktop best-effort secondary.

    Failures in ANY channel (especially macOS desktop `osascript` under headless `r33poller`) NEVER raise
    and NEVER block teardown, ledger closure, or watchdog disarming (Card #992 Mandatory #8).
    """
    webhook_url: str | None = None
    file_secrets: tuple[str, ...] = ()
    secrets_read_err: str | None = None
    if discord_notify_fn is None and doc.get("notification_secrets_config_path"):
        webhook_url, file_secrets, secrets_read_err = _read_discord_webhook_from_0600_secrets(
            doc.get("notification_secrets_config_path")
        )

    all_secrets = tuple(dict.fromkeys((*secrets, *file_secrets)))
    safe_title = str(redact_public_api_secrets(title, extra_secrets=all_secrets))
    safe_message = str(redact_public_api_secrets(message, extra_secrets=all_secrets))
    full_body = f"[R33 Colab Watchdog] {safe_title}：{safe_message}"

    card_sent = False
    card_error: str | None = None
    raw_issue = doc.get("notification_card_issue_number")
    board_repo = str(doc.get("notification_board_repo") or "").strip()
    gh_bin = str(doc.get("notification_gh_bin") or "gh").strip() or "gh"
    if card_comment_fn is not None:
        try:
            issue_num = int(raw_issue) if raw_issue is not None else 0
            card_comment_fn(issue_num, full_body)
            card_sent = True
        except Exception as exc:
            card_error = str(
                redact_public_api_secrets(f"card_callback_error:{type(exc).__name__}:{exc}", extra_secrets=all_secrets)
            )
    elif raw_issue is not None and board_repo:
        try:
            issue_num = int(raw_issue)
        except (TypeError, ValueError):
            card_error = f"invalid_card_issue_number:{raw_issue!r}"
        else:
            ok_c, err_c = _post_card_comment_via_gh(
                issue_num,
                board_repo,
                full_body,
                gh_bin=gh_bin,
                subprocess_runner=subprocess_runner,
            )
            card_sent = ok_c
            card_error = (
                str(redact_public_api_secrets(err_c, extra_secrets=all_secrets)) if err_c else None
            )

    discord_sent = False
    discord_error: str | None = None
    if discord_notify_fn is not None:
        try:
            discord_notify_fn(full_body)
            discord_sent = True
        except Exception as exc:
            discord_error = str(
                redact_public_api_secrets(
                    f"discord_callback_error:{type(exc).__name__}:{exc}",
                    extra_secrets=all_secrets,
                )
            )
    elif webhook_url:
        ok_d, err_d = _post_discord_webhook_stdlib(
            webhook_url,
            full_body,
            http_post_fn=http_post_fn,
            extra_secrets=all_secrets,
        )
        discord_sent = ok_d
        discord_error = (
            str(redact_public_api_secrets(err_d, extra_secrets=all_secrets)) if err_d else None
        )
    elif secrets_read_err:
        discord_error = secrets_read_err

    desktop_sent = False
    desktop_error: str | None = None
    desktop_fn = desktop_notify_fn or _send_macos_notification_best_effort
    try:
        res_desktop = desktop_fn(safe_title, safe_message)
        desktop_sent = bool(res_desktop) if isinstance(res_desktop, bool) else True
    except Exception as exc:
        desktop_sent = False
        desktop_error = str(
            redact_public_api_secrets(f"desktop_notify_error:{type(exc).__name__}:{exc}", extra_secrets=all_secrets)
        )

    return {
        "card_sent": card_sent,
        "card_error": card_error,
        "discord_sent": discord_sent,
        "discord_error": discord_error,
        "desktop_sent": desktop_sent,
        "desktop_error": desktop_error,
    }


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


def is_watchdog_alive(
    state_path: Path | str,
    *,
    pid_alive_fn: Callable[[int | None], bool] = _is_pid_alive,
) -> bool:
    """Return True iff the watchdog state exists, is not disarmed, and its PID is alive."""
    try:
        doc = load_watchdog_state(Path(state_path))
    except Exception:
        return False
    if not doc or doc.get("disarmed") is True:
        return False
    pid = doc.get("watchdog_pid")
    return bool(isinstance(pid, int) and pid > 0 and pid_alive_fn(pid))


def verify_watchdog_alive(
    state_path: Path | str,
    *,
    pid_alive_fn: Callable[[int | None], bool] = _is_pid_alive,
) -> dict[str, Any]:
    """Fail-closed helper verifying the spawned watchdog process is alive."""
    p = Path(state_path)
    doc = load_watchdog_state(p)
    if not doc:
        raise RuntimeError(f"watchdog_state_missing:{p}")
    if doc.get("disarmed") is True:
        raise RuntimeError(f"watchdog_already_disarmed:{p}")
    pid = doc.get("watchdog_pid")
    if not (isinstance(pid, int) and pid > 0 and pid_alive_fn(pid)):
        raise RuntimeError(f"watchdog_process_not_alive:pid={pid}:state={p}")
    return doc


def mark_watchdog_boot_confirmed(state_path: Path | str) -> dict[str, Any]:
    """F4: Mark watchdog state as `boot_confirmed=True` AFTER `create_runtime` succeeds & passes F5."""
    return _update_watchdog_state_fields(
        Path(state_path),
        {
            "boot_confirmed": True,
            "ambiguous_boot": False,
            "boot_confirmed_at_utc": datetime.now(timezone.utc).isoformat(),
        },
    )


def _record_watchdog_abuse_block_once(
    state_path: Path,
    doc: Mapping[str, Any],
    *,
    abuse_signal: str,
    reason: str,
    secrets: Sequence[str],
    notifier: Callable[[str, str], Any],
    phase: str = "watchdog_force_delete",
    now_fn: Callable[[], datetime] | None = None,
) -> None:
    """Record `global_block` ONCE in `boot_attempts.jsonl` when watchdog encounters 403/abuse."""
    boot_ledger_raw = _doc_boot_ledger_path(doc)
    cur = load_watchdog_state(state_path)
    if cur.get("abuse_block_recorded") is True or cur.get("boot_ledger_block_recorded") is True:
        return

    run_dir_raw = str(doc.get("run_dir") or "").strip()
    run_dir = Path(run_dir_raw) if run_dir_raw else state_path.parent
    eff_reason = f"{phase}:{reason}" if phase and phase not in str(reason) else str(reason)

    if not boot_ledger_raw:
        _update_watchdog_state_fields(
            state_path,
            {"abuse_block_detected": True, "abuse_signal": abuse_signal},
        )
        return

    try:
        record_boot_abuse_block(
            Path(boot_ledger_raw),
            now_fn=now_fn,
            card_id=str(doc.get("card_id") or ""),
            accelerator=str(doc.get("accelerator") or ""),
            transport="public_api",
            attempt_id=str(doc.get("attempt_id") or "") or None,
            abuse_signal=abuse_signal,
            reason=eff_reason,
            extra_secrets=secrets,
        )
        _update_watchdog_state_fields(
            state_path,
            {
                "abuse_block_detected": True,
                "abuse_block_recorded": True,
                "boot_ledger_block_recorded": True,
                "boot_ledger_block_persist_error": None,
                "abuse_signal": abuse_signal,
            },
        )
    except (BootBlockNotRecordedError, Exception) as exc:
        err_msg = str(
            redact_public_api_secrets(
                str(exc)
                if "封鎖沒有記到" in str(exc)
                else f"BLOCKED: 封鎖沒有記到 (block_not_recorded): {abuse_signal}: {type(exc).__name__}:{exc}",
                extra_secrets=secrets,
            )
        )
        try:
            print(err_msg, file=sys.stderr, flush=True)
        except Exception:
            pass
        _update_watchdog_state_fields(
            state_path,
            {
                "abuse_block_detected": True,
                "abuse_block_recorded": False,
                "boot_ledger_block_recorded": False,
                "block_not_recorded": True,
                "abuse_signal": abuse_signal,
                "block_record_error": err_msg,
                "boot_ledger_block_persist_error": err_msg,
            },
        )
        _append_watchdog_event(
            run_dir,
            "boot_ledger_block_persist_failed",
            {
                "runtime_id": str(doc.get("runtime_id") or ""),
                "phase": phase,
                "abuse_signal": abuse_signal,
                "ledger_path": boot_ledger_raw,
                "error": err_msg,
            },
            extra_secrets=secrets,
        )
        try:
            notifier(
                "StockVision Colab Watchdog BLOCKED (封鎖沒有記到)",
                f"403/abuse ({abuse_signal}) detected on {doc.get('runtime_id')}; 封鎖沒有記到!",
            )
        except Exception:
            pass


def _load_launchd_plist_with_fallback(
    label: str,
    plist_path: Path,
    *,
    uid: int | None = None,
    launchctl_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> str:
    """Load & kickstart a watchdog LaunchAgent trying `gui/<uid>` first, then `user/<uid>` (Card #992 Mandatory #8).

    Under headless LaunchDaemon (`r33poller` with no GUI session), `gui/<uid>` fails; falling back to
    `user/<uid>` allows the watchdog LaunchAgent to load reliably. If BOTH fail, raises
    `WatchdogLaunchdLoadError` fail-closed so the caller refuses to boot!
    """
    eff_uid = os.getuid() if uid is None else int(uid)
    runner = launchctl_runner or subprocess.run
    failures: list[str] = []

    for domain in (f"gui/{eff_uid}", f"user/{eff_uid}"):
        service_target = f"{domain}/{label}"
        try:
            runner(
                ["launchctl", "bootout", service_target],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
        except Exception:
            pass

        try:
            boot_proc = runner(
                ["launchctl", "bootstrap", domain, str(plist_path)],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
        except Exception as exc:
            failures.append(f"{domain}:bootstrap_exc={type(exc).__name__}:{exc}")
            continue

        if boot_proc.returncode != 0:
            err = (boot_proc.stderr or boot_proc.stdout or "").strip().replace("\n", " ")[:160]
            failures.append(f"{domain}:bootstrap_rc={boot_proc.returncode}:{err}")
            continue

        try:
            kick_proc = runner(
                ["launchctl", "kickstart", service_target],
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
        except Exception as exc:
            try:
                runner(
                    ["launchctl", "bootout", service_target],
                    capture_output=True,
                    text=True,
                    timeout=10.0,
                    check=False,
                )
            except Exception:
                pass
            failures.append(f"{domain}:kickstart_exc={type(exc).__name__}:{exc}")
            continue

        if kick_proc.returncode != 0:
            err = (kick_proc.stderr or kick_proc.stdout or "").strip().replace("\n", " ")[:160]
            try:
                runner(
                    ["launchctl", "bootout", service_target],
                    capture_output=True,
                    text=True,
                    timeout=10.0,
                    check=False,
                )
            except Exception:
                pass
            failures.append(f"{domain}:kickstart_rc={kick_proc.returncode}:{err}")
            continue

        return domain

    try:
        Path(plist_path).unlink(missing_ok=True)
    except OSError:
        pass
    raise WatchdogLaunchdLoadError(
        f"watchdog_launchd_load_failed:label={label}:attempts={'; '.join(failures)}"
    )


def install_launchd_plist(
    state_path: Path,
    *,
    run_key: str,
    runtime_id: str,
    python_executable: str = sys.executable,
    repo_root: Path | None = None,
    launchd_dir: Path | None = None,
    load_with_launchctl: bool = False,
    uid: int | None = None,
    launchctl_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    loaded_domain_out: dict[str, str] | None = None,
) -> tuple[str, Path]:
    """Write a zero-secret macOS LaunchAgent plist for reboot catch-up & readiness self-check."""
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
        # Without "Background", `launchctl bootstrap user/<uid>` fails (rc=5) and headless `r33poller` has no watchdog.
        "LimitLoadToSessionType": ["Aqua", "Background"],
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

    if load_with_launchctl and (sys.platform == "darwin" or launchctl_runner is not None):
        loaded_domain = _load_launchd_plist_with_fallback(
            label,
            plist_path,
            uid=uid,
            launchctl_runner=launchctl_runner,
        )
        if loaded_domain_out is not None:
            loaded_domain_out["domain"] = loaded_domain
    return label, plist_path


def uninstall_launchd_plist(
    plist_path: Path | str | None,
    *,
    label: str | None = None,
    domain: str | None = None,
    unload_with_launchctl: bool = False,
    uid: int | None = None,
    launchctl_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> None:
    if not plist_path:
        return
    p = Path(plist_path)
    if unload_with_launchctl and (sys.platform == "darwin" or launchctl_runner is not None):
        eff_uid = os.getuid() if uid is None else int(uid)
        runner = launchctl_runner or subprocess.run
        if label:
            if domain:
                targets = (f"{str(domain).strip()}/{label}",)
            else:
                targets = (f"gui/{eff_uid}/{label}", f"user/{eff_uid}/{label}")
        else:
            targets = (str(p),)
        for target in targets:
            try:
                runner(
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


def run_launchd_dry_load_test(
    *,
    python_executable: str = sys.executable,
    repo_root: Path | None = None,
    launchd_dir: Path | None = None,
    uid: int | None = None,
    launchctl_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> dict[str, Any]:
    """Repeatable 0-CU LaunchAgent dry-load test (verifies `gui/<uid>` -> `user/<uid>` & always auto-unloads).

    Writes a temporary already-disarmed state JSON so `--reconcile-once` exits immediately with 0 API calls
    and 0 Keychain reads, loads the plist via `_load_launchd_plist_with_fallback`, and unconditionally
    `bootout`s and removes the temporary plist in `finally:` (Card #992 Mandatory #8).
    """
    label: str | None = None
    plist_path: Path | None = None
    domain_box: dict[str, str] = {}
    with tempfile.TemporaryDirectory(prefix="r33-watchdog-dry-load-") as tmp_dir:
        state_path = Path(tmp_dir) / WATCHDOG_STATE_FILENAME
        _atomic_write_json_private(
            state_path,
            {
                "schema_version": WATCHDOG_SCHEMA_VERSION,
                "run_key": "dry-load",
                "session_name": "dry-load-test",
                "runtime_id": "dry-load-test",
                "status": "disarmed",
                "disarmed": True,
                "disarmed_reason": "dry_load_test",
            },
        )
        try:
            label, plist_path = install_launchd_plist(
                state_path,
                run_key="dry-load",
                runtime_id="test",
                python_executable=python_executable,
                repo_root=repo_root,
                launchd_dir=launchd_dir,
                load_with_launchctl=True,
                uid=uid,
                launchctl_runner=launchctl_runner,
                loaded_domain_out=domain_box,
            )
            loaded_domain = domain_box.get("domain")
            if not loaded_domain:
                raise WatchdogLaunchdLoadError(
                    f"watchdog_dry_load_no_domain_loaded:platform={sys.platform}"
                )
        finally:
            if plist_path is not None:
                uninstall_launchd_plist(
                    plist_path,
                    label=label,
                    domain=domain_box.get("domain"),
                    unload_with_launchctl=True,
                    uid=uid,
                    launchctl_runner=launchctl_runner,
                )
    return {
        "ok": True,
        "domain": loaded_domain,
        "label": label,
        "unloaded": True,
        "zero_cu": True,
    }


def arm_watchdog_state(
    *,
    run_dir: Path,
    run_key: str,
    session_name: str,
    runtime_id: str,
    boot_requested_at_utc: datetime,
    boot_attempts_ledger: Path | str,
    max_runtime_s: float = float(DEFAULT_PUBLIC_API_MAX_RUNTIME_S),
    api_base: str = DEFAULT_PUBLIC_API_BASE,
    sessions_store_path: Path = DEFAULT_COLAB_SESSIONS_PATH,
    state_path: Path | None = None,
    attempt_id: str | None = None,
    card_id: str = "",
    accelerator: str = "L4",
    parent_pid: int | None = None,
    trigger_on_parent_death: bool = False,
    ambiguous_boot: bool = False,
    boot_confirmed: bool | None = None,
    ambiguous_absence_window_s: float = DEFAULT_AMBIGUOUS_ABSENCE_WINDOW_S,
    ambiguous_poll_interval_s: float = DEFAULT_AMBIGUOUS_POLL_INTERVAL_S,
    notification_card_issue_number: int | None = None,
    notification_board_repo: str | None = None,
    notification_gh_bin: str | None = None,
    notification_secrets_config_path: Path | str | None = None,
) -> Path:
    """Persist armed watchdog target BEFORE sending `POST /v1beta/runtimes` (F1: `boot_attempts_ledger` required)."""
    if boot_attempts_ledger is None or not str(boot_attempts_ledger).strip():
        raise ValueError("boot_attempts_ledger_must_be_non_empty")
    clean_rt_id = validate_runtime_id(runtime_id)
    eff_max_s = float(max_runtime_s)
    hard_cap_s = max(float(MAX_TEN_YEAR_SINGLE_VM_RUNTIME_S), float(MAX_WATCHDOG_RUNTIME_S))
    if eff_max_s <= 0.0 or eff_max_s > hard_cap_s:
        raise ValueError(
            f"invalid_max_runtime_s:{max_runtime_s!r}:must_be_in_(0,{int(hard_cap_s)}]"
        )
    boot_dt = boot_requested_at_utc.astimezone(timezone.utc)
    boot_epoch = float(boot_dt.timestamp())
    deadline_epoch = boot_epoch + eff_max_s
    deadline_dt = datetime.fromtimestamp(deadline_epoch, tz=timezone.utc)
    ledger_str = str(Path(boot_attempts_ledger))
    eff_confirmed = (not bool(ambiguous_boot)) if boot_confirmed is None else bool(boot_confirmed)

    target_path = Path(state_path) if state_path is not None else (Path(run_dir) / WATCHDOG_STATE_FILENAME)
    doc = {
        "schema_version": WATCHDOG_SCHEMA_VERSION,
        "run_key": str(run_key),
        "session_name": str(session_name),
        "runtime_id": clean_rt_id,
        "runtime_name": f"runtimes/{clean_rt_id}",
        "boot_requested_at_utc": boot_dt.isoformat(),
        "boot_requested_at_epoch": round(boot_epoch, 6),
        "max_runtime_s": eff_max_s,
        "deadline_utc": deadline_dt.isoformat(),
        "deadline_epoch": round(deadline_epoch, 6),
        "api_base": str(api_base).rstrip("/"),
        "sessions_store_path": str(Path(sessions_store_path)),
        "run_dir": str(Path(run_dir)),
        "boot_attempts_ledger": ledger_str,
        "attempt_id": (str(attempt_id).strip() if attempt_id else None),
        "card_id": str(card_id or ""),
        "accelerator": str(accelerator or "L4"),
        "parent_pid": (int(parent_pid) if parent_pid is not None else None),
        "trigger_on_parent_death": bool(trigger_on_parent_death),
        "ambiguous_boot": bool(ambiguous_boot),
        "boot_confirmed": eff_confirmed,
        "ambiguous_absence_window_s": max(0.0, float(ambiguous_absence_window_s)),
        "ambiguous_poll_interval_s": max(0.0, float(ambiguous_poll_interval_s)),
        "status": "armed",
        "disarmed": False,
        "watchdog_pid": None,
        "detached_ready_at": None,
        "detached_ready_error": None,
        "launchagent_ready_at": None,
        "launchagent_ready_error": None,
        "consecutive_delete_failures": 0,
        "notified_failure_threshold": False,
        "abuse_block_detected": False,
        "abuse_block_recorded": False,
        "boot_ledger_block_recorded": False,
        "boot_ledger_block_persist_error": None,
        "block_not_recorded": False,
        "launchd_label": None,
        "launchd_plist_path": None,
        "launchd_domain": None,
        "notification_card_issue_number": (
            int(notification_card_issue_number)
            if notification_card_issue_number is not None
            else None
        ),
        "notification_board_repo": (
            str(notification_board_repo).strip()
            if notification_board_repo is not None and str(notification_board_repo).strip()
            else None
        ),
        "notification_gh_bin": (
            str(notification_gh_bin).strip()
            if notification_gh_bin is not None and str(notification_gh_bin).strip()
            else None
        ),
        "notification_secrets_config_path": (
            str(Path(notification_secrets_config_path))
            if notification_secrets_config_path is not None and str(notification_secrets_config_path).strip()
            else None
        ),
        "last_notification": None,
    }
    _atomic_write_json_private(target_path, doc)
    return target_path


def _serialize_watchdog_stdin_payload(
    *,
    api_client: ColabPublicApiClient | None = None,
    oauth_credentials_json: str | Mapping[str, Any] | None = None,
    quota_project: str | None = None,
) -> str | None:
    if oauth_credentials_json is not None:
        if isinstance(oauth_credentials_json, Mapping):
            parsed = dict(oauth_credentials_json)
        else:
            parsed = json.loads(str(oauth_credentials_json))
        if "oauth_credentials" in parsed and isinstance(parsed["oauth_credentials"], Mapping):
            payload = dict(parsed)
            if quota_project and not payload.get("quota_project"):
                payload["quota_project"] = str(quota_project).strip()
            return json.dumps(payload, sort_keys=True)
        payload = {
            "oauth_credentials": parsed,
            "quota_project": (str(quota_project).strip() if quota_project else None),
        }
        return json.dumps(payload, sort_keys=True)
    if api_client is not None and hasattr(api_client, "export_watchdog_stdin_payload"):
        return str(api_client.export_watchdog_stdin_payload())
    return None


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
    skip_startup_probe: bool = False,
    api_client: ColabPublicApiClient | None = None,
    oauth_credentials_json: str | Mapping[str, Any] | None = None,
    quota_project: str | None = None,
    launchctl_runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    uid: int | None = None,
) -> int:
    """Launch an independent detached watchdog process that receives credentials ONLY via `stdin=PIPE` (F2)."""
    state_path = Path(state_path).resolve()
    doc = load_watchdog_state(state_path)
    if not doc or not doc.get("runtime_id"):
        raise ValueError(f"watchdog_state_missing_runtime_id:{state_path}")

    stdin_payload = _serialize_watchdog_stdin_payload(
        api_client=api_client,
        oauth_credentials_json=oauth_credentials_json,
        quota_project=quota_project,
    )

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
        "--credentials-from-stdin",
    ]
    if skip_startup_probe:
        cmd.append("--skip-startup-probe")

    log_fd = os.open(str(log_path), os.O_CREAT | os.O_WRONLY | os.O_APPEND, _OWNER_ONLY_MODE)
    try:
        proc = subprocess.Popen(
            cmd,
            cwd=str(cwd_path),
            env=child_env,
            stdin=subprocess.PIPE,
            stdout=log_fd,
            stderr=log_fd,
            start_new_session=True,
            close_fds=True,
            text=True,
        )
    finally:
        os.close(log_fd)

    if proc.stdin is not None:
        try:
            if stdin_payload is not None:
                proc.stdin.write(stdin_payload + "\n")
                proc.stdin.flush()
        except BrokenPipeError:
            pass
        finally:
            try:
                proc.stdin.close()
            except Exception:
                pass

    updates: dict[str, Any] = {"watchdog_pid": int(proc.pid)}
    if enable_launchd:
        domain_box: dict[str, str] = {}
        try:
            label, plist_path = install_launchd_plist(
                state_path,
                run_key=str(doc.get("run_key") or ""),
                runtime_id=str(doc["runtime_id"]),
                python_executable=python_executable,
                repo_root=cwd_path,
                launchd_dir=launchd_dir,
                load_with_launchctl=load_with_launchctl,
                uid=uid,
                launchctl_runner=launchctl_runner,
                loaded_domain_out=domain_box,
            )
        except WatchdogLaunchdLoadError as load_exc:
            try:
                proc.terminate()
                proc.wait(timeout=2.0)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass
            _update_watchdog_state_fields(
                state_path,
                {
                    "watchdog_pid": int(proc.pid),
                    "launchagent_ready_error": str(load_exc),
                },
            )
            raise
        updates["launchd_label"] = label
        updates["launchd_plist_path"] = str(plist_path)
        if domain_box.get("domain"):
            updates["launchd_domain"] = domain_box["domain"]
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
    """Readiness gate: wait up to 60s for detached watchdog (and LaunchAgent) `GET /v1beta/runtimes` readiness."""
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


def _make_forbid_keychain_client(api_base: str) -> ColabPublicApiClient:
    """F2: Default watchdog client strictly forbids reading OS keychain itself."""
    return ColabPublicApiClient(
        api_base=api_base,
        credential_session=InMemoryOAuthCredentialSession(forbid_keychain_read=True),
    )


def perform_watchdog_readiness_probe(
    state_path: Path,
    *,
    role: str,  # "detached" | "launchagent"
    api_client: ColabPublicApiClient | None = None,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    notify_fn: Callable[[str, str], Any] | None = None,
    card_comment_fn: Callable[[int, str], Any] | None = None,
    discord_notify_fn: Callable[[str], Any] | None = None,
) -> bool:
    """Startup self-check: run 0-CU `GET /v1beta/runtimes` and write `*_ready_at` ONLY on success."""
    p = Path(state_path)
    doc = load_watchdog_state(p)
    if not doc:
        return False
    api_base = str(doc.get("api_base") or DEFAULT_PUBLIC_API_BASE).strip()
    ready_key = "detached_ready_at" if role == "detached" else "launchagent_ready_at"
    err_key = "detached_ready_error" if role == "detached" else "launchagent_ready_error"
    client = api_client or _make_forbid_keychain_client(api_base)
    secrets = client.get_secrets_best_effort()

    def _probe_notifier(title: str, message: str) -> dict[str, Any]:
        return dispatch_watchdog_notification(
            load_watchdog_state(p) or doc,
            title,
            message,
            secrets=secrets,
            card_comment_fn=card_comment_fn,
            discord_notify_fn=discord_notify_fn,
            desktop_notify_fn=notify_fn,
        )

    notifier = _probe_notifier
    try:
        client.list_runtimes()
    except Exception as exc:
        err_msg = str(
            redact_public_api_secrets(
                f"{role}_probe_failed:{type(exc).__name__}:{exc}",
                extra_secrets=secrets,
            )
        )
        sig = detect_boot_abuse_signal(exc)
        if sig is not None:
            _record_watchdog_abuse_block_once(
                p,
                doc,
                abuse_signal=sig,
                reason=err_msg,
                secrets=secrets,
                notifier=notifier,
                phase=f"watchdog_{role}_probe",
                now_fn=now_fn,
            )
        _update_watchdog_state_fields(p, {err_key: err_msg})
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
    """Disarm watchdog ONLY after VM deletion or 10-min confirmed absence (stops daemon & removes LaunchAgent)."""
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
        captured["domain"] = doc.get("launchd_domain")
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
    domain = captured.get("domain")
    pid = captured.get("pid")

    uninstall_kwargs: dict[str, Any] = {
        "label": str(label) if label else None,
        "unload_with_launchctl": unload_with_launchctl,
    }
    if domain:
        uninstall_kwargs["domain"] = str(domain)
    uninstall_launchd_plist(plist_path, **uninstall_kwargs)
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
    """Perform one `DELETE` + strict verification (`GET` explicit 404 AND `list_runtimes` absent)."""
    try:
        client.delete_runtime(runtime_id)
    except Exception as exc:
        sig = detect_boot_abuse_signal(exc)
        return (
            False,
            str(
                redact_public_api_secrets(
                    f"watchdog_delete_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ),
            sig,
        )

    # Verification 1: GET MUST return explicit HTTP 404 (DELETE 200 alone is NEVER sufficient!).
    try:
        rt_still = client.get_runtime(runtime_id, allow_404=False)
        if rt_still is not None:
            return False, f"watchdog_runtime_still_exists_after_delete:{runtime_id}", None
    except PublicApiRuntimeGoneError:
        pass
    except Exception as exc:
        sig = detect_boot_abuse_signal(exc)
        return (
            False,
            str(
                redact_public_api_secrets(
                    f"watchdog_get_verify_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ),
            sig,
        )

    # Verification 2: API `list_runtimes` MUST NOT contain our runtime.
    try:
        live = client.list_runtimes()
    except Exception as exc:
        sig = detect_boot_abuse_signal(exc)
        return (
            False,
            str(
                redact_public_api_secrets(
                    f"watchdog_list_verify_error:{type(exc).__name__}:{exc}",
                    extra_secrets=secrets,
                )
            ),
            sig,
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
    monotonic_fn: Callable[[], float] = time.monotonic,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    notify_fn: Callable[[str, str], Any] | None = None,
    card_comment_fn: Callable[[int, str], Any] | None = None,
    discord_notify_fn: Callable[[str], Any] | None = None,
    unload_with_launchctl: bool = False,
) -> dict[str, Any]:
    """Execute forced teardown (or F4 10-min continuous absence check for ambiguous unconfirmed boots)."""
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

    def _dispatch_primary_and_desktop(title: str, message: str) -> dict[str, Any]:
        cur_notify_doc = load_watchdog_state(p) or doc
        return dispatch_watchdog_notification(
            cur_notify_doc,
            title,
            message,
            secrets=client.get_secrets_best_effort(),
            card_comment_fn=card_comment_fn,
            discord_notify_fn=discord_notify_fn,
            desktop_notify_fn=notify_fn,
        )

    notifier = _dispatch_primary_and_desktop
    client = api_client or _make_forbid_keychain_client(api_base)
    secrets = client.get_secrets_best_effort()
    consecutive_failures = int(doc.get("consecutive_delete_failures") or 0)
    notified = bool(doc.get("notified_failure_threshold", False))
    verified = False
    stopped_reason = "stopped"
    last_error: str | None = None
    attempts_done = 0

    # F4: If boot was NEVER confirmed (parent crashed during POST or ambiguous 503 window),
    # MUST NOT treat a single 404 as absence! Run the exact same 10-minute continuous-absence rule!
    is_ambiguous_unconfirmed = bool(doc.get("ambiguous_boot")) and not bool(doc.get("boot_confirmed"))
    if is_ambiguous_unconfirmed and hasattr(client, "reconcile_ambiguous_runtime_until_absent_or_deleted"):
        absence_window_s = float(doc.get("ambiguous_absence_window_s") or DEFAULT_AMBIGUOUS_ABSENCE_WINDOW_S)
        amb_poll_s = float(doc.get("ambiguous_poll_interval_s") or DEFAULT_AMBIGUOUS_POLL_INTERVAL_S)

        def _is_externally_disarmed() -> bool:
            c = load_watchdog_state(p)
            return bool(c.get("disarmed") is True or c.get("status") in ("disarmed", "triggered_deleted"))

        def _on_amb_abuse(sig: str, msg: str) -> None:
            _record_watchdog_abuse_block_once(
                p,
                load_watchdog_state(p) or doc,
                abuse_signal=sig,
                reason=msg,
                secrets=secrets,
                notifier=notifier,
                phase="watchdog_force_delete",
                now_fn=now_fn,
            )

        rec = client.reconcile_ambiguous_runtime_until_absent_or_deleted(
            runtime_id,
            absence_window_s=absence_window_s,
            poll_interval_s=amb_poll_s,
            max_total_polls=max_attempts,
            sleep_fn=sleep_fn,
            monotonic_fn=monotonic_fn,
            should_stop_fn=_is_externally_disarmed,
            on_abuse_fn=_on_amb_abuse,
        )
        if rec.get("aborted_external"):
            return {"action": "skipped_disarmed", "verified": True}
        verified = bool(rec.get("verified"))
        stopped_reason = str(rec.get("reason") or "confirmed_absent")
        attempts_done = int(rec.get("polls") or 1)
        last_error = rec.get("last_error")
        consecutive_failures = 0 if verified else (consecutive_failures + 1)
    else:
        while True:
            cur_doc = load_watchdog_state(p)
            if cur_doc.get("disarmed") is True or cur_doc.get("status") in ("disarmed", "triggered_deleted"):
                return {"action": "skipped_disarmed", "verified": True}

            attempts_done += 1
            secrets = client.get_secrets_best_effort()
            ok, err_str, abuse_sig = _attempt_single_delete_and_verify(client, runtime_id, secrets=secrets)
            if abuse_sig is not None:
                _record_watchdog_abuse_block_once(
                    p,
                    cur_doc,
                    abuse_signal=abuse_sig,
                    reason=err_str or abuse_sig,
                    secrets=secrets,
                    notifier=notifier,
                    phase="watchdog_force_delete",
                    now_fn=now_fn,
                )
            if ok:
                verified = True
                stopped_reason = "stopped"
                last_error = None
                consecutive_failures = 0
                break

            consecutive_failures += 1
            last_error = str(redact_public_api_secrets(err_str or "delete_unverified", extra_secrets=secrets))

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
            _append_watchdog_event(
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

    if verified:
        boot_ledger_raw = _doc_boot_ledger_path(doc)
        aid = str(doc.get("attempt_id") or "").strip()
        if boot_ledger_raw and aid:
            try:
                record_machine_stopped(
                    Path(boot_ledger_raw),
                    attempt_id=aid,
                    runtime_id=runtime_id,
                    reason=stopped_reason,
                    card_id=str(doc.get("card_id") or ""),
                    accelerator=str(doc.get("accelerator") or "L4"),
                    transport="public_api",
                    now_fn=now_fn,
                )
            except Exception:
                pass

    triggered_at = now_fn().astimezone(timezone.utc).isoformat()
    plist_to_uninstall: tuple[Path | str | None, str | None, str | None] = (None, None, None)

    def _finalize_state(cur_state: dict[str, Any]) -> dict[str, Any]:
        nonlocal plist_to_uninstall
        cur_state["triggered_at_utc"] = triggered_at
        cur_state["attempts"] = attempts_done
        cur_state["delete_verified"] = verified
        cur_state["stopped_reason"] = stopped_reason if verified else None
        cur_state["consecutive_delete_failures"] = consecutive_failures
        cur_state["last_error"] = last_error
        if verified:
            cur_state["status"] = "triggered_deleted"
            cur_state["disarmed"] = True
            plist_to_uninstall = (
                cur_state.get("launchd_plist_path"),
                str(cur_state["launchd_label"]) if cur_state.get("launchd_label") else None,
                str(cur_state["launchd_domain"]) if cur_state.get("launchd_domain") else None,
            )
        else:
            cur_state["status"] = "retrying_delete"
        return cur_state

    doc = _mutate_watchdog_state(p, _finalize_state)

    notification_summary: dict[str, Any] | None = None
    if verified:
        run_key_label = str(doc.get("run_key") or "").strip() or "unknown"
        notification_summary = _dispatch_primary_and_desktop(
            "Watchdog Force-Deleted Colab VM",
            (
                f"看守程序已確認關閉 Colab VM（run_key=`{run_key_label}` / runtime=`{runtime_id}` / "
                f"reason=`{stopped_reason}` / attempts=`{attempts_done}` / at=`{triggered_at}`）。"
            ),
        )
        doc = _update_watchdog_state_fields(p, {"last_notification": notification_summary})

    secrets_final = client.get_secrets_best_effort()
    _append_watchdog_event(
        run_dir,
        "public_api_watchdog_force_delete",
        {
            "runtime_id": runtime_id,
            "session_name": session_name,
            "verified": verified,
            "stopped_reason": stopped_reason if verified else None,
            "attempts": attempts_done,
            "consecutive_failures": consecutive_failures,
            "triggered_at_utc": triggered_at,
            "error": doc["last_error"],
            "notification": notification_summary,
        },
        extra_secrets=secrets_final,
    )

    if verified and plist_to_uninstall[0]:
        un_kwargs: dict[str, Any] = {
            "label": plist_to_uninstall[1],
            "unload_with_launchctl": unload_with_launchctl,
        }
        if plist_to_uninstall[2]:
            un_kwargs["domain"] = plist_to_uninstall[2]
        uninstall_launchd_plist(plist_to_uninstall[0], **un_kwargs)

    return {
        "action": "force_deleted" if verified else "force_delete_unverified",
        "runtime_id": runtime_id,
        "verified": verified,
        "stopped_reason": stopped_reason if verified else None,
        "attempts": attempts_done,
        "consecutive_failures": consecutive_failures,
        "error": doc["last_error"],
        "notification": notification_summary,
    }


def run_watchdog_loop(
    state_path: Path,
    *,
    poll_interval_s: float = DEFAULT_WATCHDOG_POLL_INTERVAL_S,
    reconcile_once: bool = False,
    api_client: ColabPublicApiClient | None = None,
    time_fn: Callable[[], float] = time.time,
    monotonic_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
    notify_fn: Callable[[str, str], Any] | None = None,
    card_comment_fn: Callable[[int, str], Any] | None = None,
    discord_notify_fn: Callable[[str], Any] | None = None,
    pid_alive_fn: Callable[[int | None], bool] = _is_pid_alive,
    max_delete_backoff_s: float = MAX_WATCHDOG_DELETE_BACKOFF_S,
    unload_with_launchctl: bool = False,
    skip_startup_probe: bool = False,
) -> dict[str, Any]:
    """Wait until wall-clock OR monotonic deadline OR parent death and force DELETE (or F4 10-min check)."""
    p = Path(state_path)
    doc0 = load_watchdog_state(p)
    if not doc0 or doc0.get("disarmed") is True or doc0.get("status") in ("disarmed", "triggered_deleted"):
        if doc0 and doc0.get("launchd_plist_path"):
            un_kw0: dict[str, Any] = {
                "label": str(doc0["launchd_label"]) if doc0.get("launchd_label") else None,
                "unload_with_launchctl": unload_with_launchctl,
            }
            if doc0.get("launchd_domain"):
                un_kw0["domain"] = str(doc0["launchd_domain"])
            uninstall_launchd_plist(doc0.get("launchd_plist_path"), **un_kw0)
        return {"action": "disarmed", "verified": True}

    if not skip_startup_probe:
        if reconcile_once:
            if not doc0.get("launchagent_ready_at"):
                ok_la = perform_watchdog_readiness_probe(
                    p,
                    role="launchagent",
                    api_client=api_client,
                    notify_fn=notify_fn,
                    card_comment_fn=card_comment_fn,
                    discord_notify_fn=discord_notify_fn,
                )
                if not ok_la and float(time_fn()) < float(doc0.get("deadline_epoch") or 0.0):
                    return {"action": "readiness_failed", "verified": False}
        else:
            ok_det = perform_watchdog_readiness_probe(
                p,
                role="detached",
                api_client=api_client,
                notify_fn=notify_fn,
                card_comment_fn=card_comment_fn,
                discord_notify_fn=discord_notify_fn,
            )
            if not ok_det:
                return {"action": "readiness_failed", "verified": False}

    start_mono = float(monotonic_fn())
    start_wall = float(time_fn())
    initial_deadline_epoch = float(doc0.get("deadline_epoch") or 0.0)
    initial_max_runtime_s = float(doc0.get("max_runtime_s") or DEFAULT_PUBLIC_API_MAX_RUNTIME_S)
    mono_budget_s = max(0.0, min(initial_max_runtime_s, initial_deadline_epoch - start_wall))

    while True:
        doc = load_watchdog_state(p)
        if not doc or doc.get("disarmed") is True or doc.get("status") in ("disarmed", "triggered_deleted"):
            if doc and doc.get("launchd_plist_path"):
                un_kw: dict[str, Any] = {
                    "label": str(doc["launchd_label"]) if doc.get("launchd_label") else None,
                    "unload_with_launchctl": unload_with_launchctl,
                }
                if doc.get("launchd_domain"):
                    un_kw["domain"] = str(doc["launchd_domain"])
                uninstall_launchd_plist(doc.get("launchd_plist_path"), **un_kw)
            return {"action": "disarmed", "verified": True}

        deadline_epoch = float(doc.get("deadline_epoch") or 0.0)
        now_epoch = float(time_fn())
        mono_elapsed = max(0.0, float(monotonic_fn()) - start_mono)

        parent_dead = False
        if bool(doc.get("trigger_on_parent_death", False)):
            parent_pid = doc.get("parent_pid")
            if isinstance(parent_pid, int) and parent_pid > 0 and not pid_alive_fn(parent_pid):
                parent_dead = True

        wall_due = now_epoch >= deadline_epoch
        mono_due = (not reconcile_once) and (mono_elapsed >= mono_budget_s)

        if wall_due or mono_due or parent_dead:
            return execute_force_delete_for_state(
                p,
                api_client=api_client,
                max_attempts=(3 if reconcile_once else None),
                max_backoff_s=max_delete_backoff_s,
                sleep_fn=sleep_fn,
                monotonic_fn=monotonic_fn,
                notify_fn=notify_fn,
                card_comment_fn=card_comment_fn,
                discord_notify_fn=discord_notify_fn,
                unload_with_launchctl=unload_with_launchctl,
            )

        if reconcile_once:
            return {
                "action": "not_yet_due",
                "remaining_s": round(max(0.0, deadline_epoch - now_epoch), 3),
                "verified": False,
            }

        rem_wall = max(0.0, deadline_epoch - now_epoch)
        rem_mono = max(0.0, mono_budget_s - mono_elapsed)
        rem = min(rem_wall, rem_mono)
        sleep_fn(min(max(0.05, float(poll_interval_s)), rem))


def reconcile_expired_watchdogs_under_runs_root(
    runs_root: Path,
    *,
    api_client: ColabPublicApiClient | None = None,
    time_fn: Callable[[], float] = time.time,
    sleep_fn: Callable[[float], None] = time.sleep,
    notify_fn: Callable[[str, str], Any] | None = None,
    card_comment_fn: Callable[[int, str], Any] | None = None,
    discord_notify_fn: Callable[[str], Any] | None = None,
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
                notify_fn=notify_fn,
                card_comment_fn=card_comment_fn,
                discord_notify_fn=discord_notify_fn,
            )
            results.append(res)
    return results


def _build_api_client_from_stdin_payload(raw_stdin: str, *, api_base: str) -> ColabPublicApiClient:
    """F2: Parse stdin-piped credentials strictly in memory (0 keychain reads!)."""
    text = str(raw_stdin or "").strip()
    if not text:
        return _make_forbid_keychain_client(api_base)
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise PublicApiAuthError(f"watchdog_stdin_credentials_invalid_json:{exc.msg}") from None
    if not isinstance(parsed, Mapping):
        raise PublicApiAuthError("watchdog_stdin_credentials_invalid_format")

    if isinstance(parsed.get("oauth_credentials"), Mapping):
        cred_info = dict(parsed["oauth_credentials"])
        quota_proj = str(parsed.get("quota_project") or "").strip() or None
    else:
        cred_info = dict(parsed)
        quota_proj = None

    cred_sess = InMemoryOAuthCredentialSession.from_credential_json(cred_info)
    return ColabPublicApiClient(
        api_base=api_base,
        credential_session=cred_sess,
        quota_project=quota_proj,
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Independent Colab Public API runtime force-shutdown watchdog."
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=None,
        help="Path to public_api_watchdog.json (required unless --dry-load-test is set).",
    )
    parser.add_argument(
        "--dry-load-test",
        action="store_true",
        help="0-CU repeatable LaunchAgent dry-load test (verifies gui/<uid> -> user/<uid> & auto-unloads).",
    )
    parser.add_argument(
        "--launchd-dir",
        type=Path,
        default=None,
        help="Optional directory for temporary LaunchAgent plist during --dry-load-test.",
    )
    parser.add_argument(
        "--poll-interval-s",
        type=float,
        default=DEFAULT_WATCHDOG_POLL_INTERVAL_S,
        help="Check slice in seconds (default: 15.0).",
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
    parser.add_argument(
        "--skip-startup-probe",
        action="store_true",
        help="Skip startup GET /v1beta/runtimes probe (used only in isolated test harnesses).",
    )
    parser.add_argument(
        "--credentials-from-stdin",
        action="store_true",
        help="F2: Read OAuth credentials JSON strictly once from stdin pipe (never reads keychain).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.dry_load_test:
        try:
            res_dry = run_launchd_dry_load_test(launchd_dir=args.launchd_dir)
        except WatchdogLaunchdLoadError as exc:
            print(json.dumps({"ok": False, "error": str(exc), "zero_cu": True}, sort_keys=True), flush=True)
            return 2
        print(json.dumps(res_dry, sort_keys=True), flush=True)
        return 0
    if args.state_file is None:
        print(json.dumps({"action": "error", "error": "--state-file is required"}, sort_keys=True), flush=True)
        return 2
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    doc0 = load_watchdog_state(args.state_file)
    api_base = str(doc0.get("api_base") or DEFAULT_PUBLIC_API_BASE).strip()

    raw_stdin = ""
    if args.credentials_from_stdin or (sys.stdin is not None and not sys.stdin.isatty()):
        try:
            raw_stdin = sys.stdin.read()
        except Exception:
            raw_stdin = ""

    try:
        api_client = _build_api_client_from_stdin_payload(raw_stdin, api_base=api_base)
    except PublicApiAuthError as exc:
        _update_watchdog_state_fields(args.state_file, {"detached_ready_error": str(exc)})
        print(json.dumps({"action": "readiness_failed", "error": str(exc), "verified": False}), flush=True)
        return 3

    res = run_watchdog_loop(
        args.state_file,
        poll_interval_s=args.poll_interval_s,
        reconcile_once=bool(args.reconcile_once),
        api_client=api_client,
        max_delete_backoff_s=float(args.max_delete_backoff_s),
        unload_with_launchctl=(sys.platform == "darwin"),
        skip_startup_probe=bool(args.skip_startup_probe),
    )
    print(json.dumps(redact_public_api_secrets(res), sort_keys=True), flush=True)
    if res.get("action") == "readiness_failed":
        return 3
    if res.get("action") == "force_delete_unverified":
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
