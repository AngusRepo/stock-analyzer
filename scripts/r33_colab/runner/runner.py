"""Mac-side R33 Colab runner: staging, detached execution, incremental sync, resume, CU cap, L4 wait.

Implements `#663-C3` (`SPEC.md` §2.1–§2.3, §4, §5.4; `SUBCARDS.md` C3; Wei D3/D5/D8/D9):
- Code tar built via `git archive <producer_source_sha>` with Mac-side SHA-256 verification.
- Pre-VM fail-closed check verifying `modal_app.py` `Image.from_id(...)` matches lock receipt `image_id`.
- Immutable `run.json` pinning `lock_sha256`, `code_tar_sha256`, `shim_sha256`, `stage_cu_cap`;
  any drift across sessions fails closed before creating a VM.
- D3 zero-credential staging: no GCS/CF/controller/TOTP/Colab secrets ever cross to the VM.
- D5 single-session authorization: each `AuthGrant` authorizes AT MOST one `colab new` call with
  zero automatic retries; resuming requires a brand-new `AuthGrant`.
- D9 L4 wait loop: polls L4 availability every 30 min up to 6 hours; times out with
  `l4_unavailable_6h` and NEVER falls back to A100.
- Detached VM execution (`setsid` + SIGHUP-immune supervisor) with 30h hard self-kill
  (`MAX_VM_WALL_S = 108000`) and atomic `status.json`.
- 5-min Mac polling loop with incremental outbox downloads to FireCuda
  (`<runs_root>/<run_key>/outbox/`), outbox whitelist filtering excluding per-window
  `feature_pool.json` and global `walk_forward/w<id>/` HMM files (2026-12-15 SA supplement),
  C4-compatible GCS heartbeat (`external_heartbeat.json`), dual CU cap guard (`wall*2.73` vs
  `colab usage` delta), 45-min idle progress alert, and 30-min offline reconnect support.
- Guaranteed `finally:` cleanup executing `colab stop` and verifying `colab sessions` is empty.
"""
from __future__ import annotations

import ast
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import errno
import fcntl
import hashlib
import inspect
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from typing import Any, Callable, Collection, Iterable, Iterator, Literal, Mapping, NoReturn, Sequence
from urllib.parse import urlsplit
import uuid

from scripts.r33_colab.shim.bucket_guard import verify_staged_manifests_single_source_bucket
from scripts.r33_colab.shim.run_job import (
    TREE_BASE_FAMILIES,
    extract_full_fit_release_models,
    has_alpha_model_roster,
    load_alpha_model_roster,
)
from . import boot_ledger as _boot_ledger_mod
from .boot_ledger import (
    BootClockRollbackError,
    BootCooldownActiveError,
    BootDailyCapExceededError,
    BootGoogleDayCapExceededError,
    BootRolling4hCapExceededError,
    BootAbuseBlockedError,
    BootLedgerCorruptError,
    BootLedgerError,
    DEFAULT_BOOT_COOLDOWN_S,
    DEFAULT_DAILY_BOOT_CAP,
    DEFAULT_GOOGLE_DAY_BOOT_CAP,
    DEFAULT_ROLLING_4H_BOOT_CAP,
    HARD_DAILY_BOOT_CAP,
    HARD_GOOGLE_DAY_BOOT_CAP,
    HARD_ROLLING_4H_BOOT_CAP,
    MAX_BOOT_COOLDOWN_RANDOM_S,
    MIN_BOOT_COOLDOWN_S,
    ReservedBootAttempt,
    boot_ledger_lock_path,
    check_boot_allowed,
    classify_public_api_429,
    clear_global_block,
    detect_extra_non_no_runtimes_reason,
    draw_random_boot_interval_s,
    is_lro_deadline_exceeded_error,
    is_no_runtimes_error,
    read_boot_ledger_snapshot,
    detect_boot_abuse_signal as _boot_ledger_detect_abuse_signal,
    record_boot_abuse_block,
    record_boot_attempt_outcome,
    record_machine_stopped,
    reserve_boot_attempt,
    resolve_boot_attempts_ledger_path,
)
from .ledger import (
    A100_CU_PER_HOUR,
    CuCheckResult,
    DECEMBER_VALIDATION_MONTH,
    DEFAULT_PUBLIC_API_SESSION_CU_CAP,
    DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU,
    DualCuMeter,
    GPU_WAIT_MAX_ATTEMPTS,
    GPU_WAIT_MAX_SECONDS,
    GPU_WAIT_POLL_INTERVAL_MAX_S,
    GPU_WAIT_POLL_INTERVAL_MIN_S,
    GPU_WAIT_POLL_INTERVAL_S,
    HARD_PUBLIC_API_SESSION_CU_CAP,
    IDLE_ALERT_SECONDS,
    ImmutableRunRecord,
    L4_CU_PER_HOUR,
    L4_WAIT_MAX_SECONDS,
    L4_WAIT_POLL_INTERVAL_S,
    MAX_VM_WALL_S,
    MonthlyCuBudgetExceededError,
    POLL_INTERVAL_SECONDS,
    RUNNER_LOCK_FILENAME,
    STAGE_WAITING_GPU_CAPACITY,
    STATUS_GPU_UNAVAILABLE,
    SiblingRunsRootError,
    UNCLOSED_GAP_MANUAL_RECONCILE_THRESHOLD_CU,
    UNCLOSED_GAP_STALE_ZERO_DROP_MIN_WALL_S,
    append_ledger_event,
    apply_unclosed_gap_balance_cap,
    check_monthly_cu_budget,
    compute_wall_cu,
    merge_sibling_prior_cu,
    read_sibling_same_stage_cu_best_effort,
    read_sibling_same_stage_cu_by_root_best_effort,
    resolve_gpu_cu_per_hour,
    resolve_monthly_total_cu_cap,
    resolve_stage_cu_cap,
    to_taipei_year_month,
    validate_and_scan_sibling_runs_roots,
    write_or_verify_run_json,
)
from .outbox_filter import (
    OutboxPathError,
    classify_outbox_path,
    compute_allowed_outbox_prefixes_sha256,
    derive_allowed_outbox_prefixes_from_shim,
    normalize_outbox_rel_path,
    should_include_outbox_path,
)
from .transport import (
    ALLOWED_GPU_TYPE,
    BulkUploadDuringActiveJobError,
    ColabSessionEntry,
    ColabTransport,
    ColabUsageSnapshot,
    DEFAULT_GPU_TYPE,
    POST_CONNECT_MAX_RETRIES,
    POST_CONNECT_RETRY_DELAY_S,
    detect_raw_cli_abuse_signal,
    extract_abuse_signal,
    FOLD_HEARTBEAT_INTERVAL_S,
    GpuUnavailableError,
    L4UnavailableError,
    SessionCleanupError,
    SessionCreationInterruptedError,
    SessionCreationTimeoutError,
    TransportError,
    _is_transient_connect_or_timeout_error,
    _parse_last_json_obj,
    _redact_secrets,
    assert_zero_vm_credentials,
    convert_termination_signals_to_keyboard_interrupt,
    normalize_gpu_name_to_type,
    redact_structure,
    sha256_file,
    shield_termination_signals,
    validate_gpu_type,
)

# Card #702 / Card #992 §5 / Card #1040 stdlib-only Public API defaults (F5: zero top-level import of `requests`/`filelock`).
# Session CU caps (`DEFAULT_PUBLIC_API_SESSION_CU_CAP`, `HARD_PUBLIC_API_SESSION_CU_CAP`,
# `DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU`) are single-sourced from `.ledger`.
DEFAULT_PUBLIC_API_BASE = "https://colaboratory.googleapis.com"
DEFAULT_PUBLIC_API_MAX_RUNTIME_S = 3 * 3600
HARD_PUBLIC_API_MAX_RUNTIME_S = MAX_VM_WALL_S  # 30h = 108,000s (Card #992 §5: configurable for ~24h 30-model monthly runs)
DEFAULT_PUBLIC_API_TOKEN_REFRESH_MARGIN_S = 10 * 60
COLAB_CLI_TOKEN_REFRESH_MARGIN_S = 5 * 60.0  # Mirrors `google-colab-cli 0.8.1` `common.py:118`
DEFAULT_PUBLIC_API_TOKEN_REFRESH_MAX_ATTEMPTS = 3
DEFAULT_PUBLIC_API_TOKEN_REFRESH_RETRY_DELAY_S = 30.0
PUBLIC_API_TOKEN_REFRESH_SOFT_PROCEED_BUFFER_S = 30.0
DEFAULT_PUBLIC_API_WARMUP_MAX_ATTEMPTS = 3
DEFAULT_PUBLIC_API_WARMUP_TIMEOUT_S = 90.0
DEFAULT_PUBLIC_API_WARMUP_RETRY_DELAY_S = 20.0
DEFAULT_PUBLIC_API_BOOT_SETTLE_WINDOW_S = 300.0
DEFAULT_PUBLIC_API_BOOT_SETTLE_INTERVAL_S = 10.0
UNPACK_WAIT_POLL_INTERVAL_S = 5.0
DEFAULT_PUBLIC_API_WATCHDOG_POLL_INTERVAL_S = 15.0
DEFAULT_PUBLIC_API_WATCHDOG_READY_TIMEOUT_S = 60.0
DEFAULT_PUBLIC_API_WATCHDOG_READY_POLL_INTERVAL_S = 0.25
DEFAULT_PUBLIC_API_PREFLIGHT_USAGE_RETRIES = 3
DEFAULT_PUBLIC_API_PREFLIGHT_USAGE_RETRY_DELAY_S = 2.0
QUOTA_PROJECT_ENV_VARS: tuple[str, ...] = (
    "COLAB_PUBLIC_API_QUOTA_PROJECT",
    "GOOGLE_CLOUD_QUOTA_PROJECT",
    "GOOGLE_CLOUD_PROJECT",
    "GCLOUD_PROJECT",
)


def detect_boot_abuse_signal(exc_or_text: Any) -> str | None:
    """Unified runner 403/abuse detector: checks pre-redaction `TransportError.abuse_signal` FIRST (CR r4.1 F2)."""
    if isinstance(exc_or_text, BaseException):
        sig = extract_abuse_signal(exc_or_text)
        if sig is not None:
            return sig
    return _boot_ledger_detect_abuse_signal(exc_or_text)


_RICH_BOX_CHARS_RE = re.compile(r"[╭╮╰╯│─━═┌┐└┘├┤┬┴┼]+")
_WS_RUN_RE = re.compile(r"\s+")
_COLAB_DEV_URL_RE = re.compile(r"https?://[^\s'\"<>]*\.colab\.dev[^\s'\"<>]*", re.IGNORECASE)
_URL_TOKEN_RE = re.compile(r"https?://[^\s'\"<>)\]]+")
_RUNTIME_PATH_ID_RE = re.compile(r"(/v1beta/runtimes/)([^/?#\s'\"<>:]+)")
_NON_ABUSE_CONFIG_403_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bSERVICE_DISABLED\b", re.IGNORECASE),
    re.compile(r"\bUSER_PROJECT_DENIED\b", re.IGNORECASE),
    re.compile(r"requires\s+a\s+quota\s+project", re.IGNORECASE),
    re.compile(r"API\s+has\s+not\s+been\s+used\s+in\s+project", re.IGNORECASE),
    re.compile(r"has\s+not\s+been\s+used\s+in\s+project\b.*\bor\s+it\s+is\s+disabled", re.IGNORECASE | re.DOTALL),
    re.compile(r"x-goog-user-project\s+header\s+(?:is\s+)?(?:missing|required|not\s+set)", re.IGNORECASE),
)
_REAL_ABUSE_403_OVERRIDE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bRESOURCE_EXHAUSTED\b", re.IGNORECASE),
    re.compile(r"\bACCOUNT_SUSPENDED\b", re.IGNORECASE),
    re.compile(r"\bUSER_SUSPENDED\b", re.IGNORECASE),
    re.compile(r"suspected\s+abusive\s+activity", re.IGNORECASE),
    re.compile(r"\bINELIGIBLE_RUNTIME_SPEC\b", re.IGNORECASE),
    re.compile(r"""["']?outcome["']?\s*[:=]\s*5\b""", re.IGNORECASE),
    re.compile(r"\bABUSIVE\b", re.IGNORECASE),
    re.compile(r"\bsuspended\b|_SUSPENDED\b", re.IGNORECASE),
    re.compile(r"\baccount\b.{0,40}\b(?:blocked|disabled|banned|restricted)\b", re.IGNORECASE | re.DOTALL),
    re.compile(r"\b(?:temporarily|permanently)\s+(?:blocked|banned)\b", re.IGNORECASE),
    re.compile(r"terms\s+of\s+service", re.IGNORECASE),
)


def _rejoin_wrapped_urls(text: str) -> str:
    """Rejoin 80-col wrapped URL lines (e.g. Rich tracebacks from google-colab-cli) before extraction."""
    lines = str(text or "").splitlines()
    out: list[str] = []
    i = 0
    while i < len(lines):
        cur = lines[i].rstrip()
        if re.search(r"https?://\S+$", cur):
            while i + 1 < len(lines):
                nxt = lines[i + 1].strip()
                if not nxt or nxt.startswith(("╭", "╰", "│", "─")):
                    break
                if re.match(r"^[A-Za-z0-9._~:/?#\[\]@!$&'()*+,;=%-]+", nxt):
                    parts = nxt.split(None, 1)
                    cur += parts[0]
                    i += 1
                    if len(parts) > 1:
                        cur += " " + parts[1]
                        break
                    continue
                break
        out.append(cur)
        i += 1
    return "\n".join(out)


def _extract_safe_url_host_path(text: str, *, api_base: str | None = None) -> str | None:
    """Return `host/path` (query/token stripped, runtime ID masked, *.colab.dev excluded) or None."""
    for m in _URL_TOKEN_RE.finditer(text or ""):
        raw_url = m.group(0).rstrip(".,;:")
        if ".colab.dev" in raw_url.lower():
            continue
        try:
            parts = urlsplit(raw_url)
        except Exception:
            continue
        host = (parts.hostname or "").strip()
        path = (parts.path or "").strip() or "/"
        if not host and api_base:
            try:
                host = (urlsplit(api_base).hostname or "").strip()
            except Exception:
                host = ""
        safe_path = _RUNTIME_PATH_ID_RE.sub(r"\1{runtime_id}", path)
        return f"{host}{safe_path}" if host else safe_path
    return None


def _collect_exception_text(exc_or_text: Any) -> str:
    parts: list[str] = []
    if isinstance(exc_or_text, BaseException):
        for attr in ("error_code", "error_reason"):
            v = getattr(exc_or_text, attr, None)
            if v:
                parts.append(str(v))
        reasons = getattr(exc_or_text, "error_reasons", None)
        if isinstance(reasons, (list, tuple)):
            parts.extend(str(r) for r in reasons if r)
        parts.append(str(exc_or_text))
        for attr in ("response_excerpt", "stdout", "stderr"):
            v = getattr(exc_or_text, attr, None)
            if v:
                parts.append(str(v))
    else:
        parts.append(str(exc_or_text or ""))
    return "\n".join(p for p in parts if p)


def is_non_abuse_config_403(exc_or_text: Any) -> bool:
    """Return True ONLY for explicit missing-quota-project / SERVICE_DISABLED config 403s (Card #992 / #971).

    Fail-closed by default:
    - Any real abuse/quota/suspension marker (`RESOURCE_EXHAUSTED`, `ACCOUNT_SUSPENDED`,
      `suspected abusive activity`, `INELIGIBLE_RUNTIME_SPEC`, `outcome: 5`, etc.) ALWAYS returns False.
    - Plain `PERMISSION_DENIED` or generic `403 Forbidden` without an explicit quota-project /
      `SERVICE_DISABLED` marker ALWAYS returns False (treated as real abuse -> writes `global_block`).
    """
    blob = _collect_exception_text(exc_or_text)
    if not blob:
        return False
    for pat in _REAL_ABUSE_403_OVERRIDE_PATTERNS:
        if pat.search(blob):
            return False
    return any(pat.search(blob) for pat in _NON_ABUSE_CONFIG_403_PATTERNS)


def format_global_block_reason(
    prefix: str,
    trigger: str,
    exc_or_text: Any,
    *,
    extra_secrets: Iterable[str] = (),
    api_base: str | None = None,
    max_chars: int = 280,
) -> str:
    """Build a compact, redacted `global_block` reason with HTTP/status/reason/url FIRST (Card #986 Item 5).

    Strips Rich traceback borders, masks proxy URLs (`*.colab.dev`) and runtime IDs, redacts all
    secrets/project IDs, and stays within `max_chars` (<= 280 chars) so real 403 causes are never
    buried behind box-drawing characters.
    """
    secrets_tuple = tuple(str(s).strip() for s in extra_secrets if s and str(s).strip())

    http_status: int | None = None
    api_status: str | None = None
    api_reason: str | None = None
    raw_parts: list[str] = []

    if isinstance(exc_or_text, BaseException):
        code = getattr(exc_or_text, "status_code", None)
        if isinstance(code, int) and 100 <= code <= 599:
            http_status = code
        ec = getattr(exc_or_text, "error_code", None)
        if ec and str(ec).strip():
            api_status = str(ec).strip()
        er = getattr(exc_or_text, "error_reason", None)
        if er and str(er).strip():
            api_reason = str(er).strip()
        elif isinstance(getattr(exc_or_text, "error_reasons", None), (list, tuple)):
            rs = [str(x).strip() for x in getattr(exc_or_text, "error_reasons") if x and str(x).strip()]
            if rs:
                api_reason = rs[0]
        raw_parts.append(str(exc_or_text))
        for attr in ("response_excerpt", "stdout", "stderr"):
            val = getattr(exc_or_text, attr, None)
            if val:
                raw_parts.append(str(val))
    else:
        raw_parts.append(str(exc_or_text or ""))

    raw_text = "\n".join(p for p in raw_parts if p)
    tail_text = raw_text
    if "╰" in raw_text:
        after_box = raw_text.rsplit("╰", 1)[-1]
        if "\n" in after_box:
            cand = after_box.split("\n", 1)[1].strip()
            if cand:
                tail_text = cand

    rejoined_all = _rejoin_wrapped_urls(raw_text)
    rejoined_tail = _rejoin_wrapped_urls(tail_text)
    search_blob = f"{rejoined_tail}\n{rejoined_all}"

    if http_status is None:
        m_http = re.search(
            r"(?i)(?:\bpublic_api_http_(\d{3})\b|\bhttp(?:_|\s+error\s+|\s+)(\d{3})\b|"
            r"\bstatus(?:_?code)?\s*[:=]\s*(\d{3})\b|[\"']?code[\"']?\s*[:=]\s*(4\d\d|5\d\d)\b)",
            search_blob,
        )
        if m_http:
            for grp in m_http.groups():
                if grp:
                    http_status = int(grp)
                    break
        elif re.search(
            r"(?i)\b(?:ColabRequestError|Failed\s+to\s+issue\s+request)\b.*\bForbidden\b",
            _WS_RUN_RE.sub(" ", _RICH_BOX_CHARS_RE.sub(" ", search_blob)),
        ):
            http_status = 403
        elif trigger in ("http_403", "colab_cli_forbidden"):
            http_status = 403

    if not api_status:
        m_st = re.search(
            r"""(?:["']?status["']?\s*[:=]\s*|\bcode=)["']?([A-Z][A-Z0-9_]{2,})["']?""",
            search_blob,
        )
        if m_st:
            api_status = m_st.group(1)

    if not api_reason:
        m_rs = re.search(
            r"""["']?reason["']?\s*[:=]\s*["']?([A-Z][A-Z0-9_]{2,})["']?""",
            search_blob,
        )
        if m_rs:
            api_reason = m_rs.group(1)
        elif re.search(r"(?i)INELIGIBLE_RUNTIME_SPEC", search_blob):
            api_reason = "INELIGIBLE_RUNTIME_SPEC"
        elif re.search(r"""(?i)["']?outcome["']?\s*[:=]\s*5\b""", search_blob):
            api_reason = "outcome_5"
        elif re.search(r"(?i)suspected\s+abusive\s+activity", search_blob):
            api_reason = "suspected_abusive_activity"

    url_host_path = _extract_safe_url_host_path(rejoined_tail, api_base=api_base) or _extract_safe_url_host_path(
        rejoined_all, api_base=api_base
    )

    clean_tail = _RICH_BOX_CHARS_RE.sub(" ", rejoined_tail)
    clean_tail = _COLAB_DEV_URL_RE.sub("<REDACTED_COLAB_URL>", clean_tail)
    clean_tail = _RUNTIME_PATH_ID_RE.sub(r"\1{runtime_id}", clean_tail)
    clean_tail = _WS_RUN_RE.sub(" ", clean_tail).strip()
    clean_tail = _redact_secrets(clean_tail, extra_secrets=secrets_tuple)

    header_tokens: list[str] = []
    if http_status is not None:
        header_tokens.append(f"http={http_status}")
    if api_status:
        header_tokens.append(f"status={api_status}")
    if api_reason:
        header_tokens.append(f"reason={api_reason}")
    if url_host_path:
        header_tokens.append(f"url={url_host_path}")

    head = f"{prefix}:{trigger}"
    if header_tokens:
        head = f"{head}:{' '.join(header_tokens)}"
    full = f"{head} msg={clean_tail}" if clean_tail else head
    full = _COLAB_DEV_URL_RE.sub("<REDACTED_COLAB_URL>", full)
    full = _redact_secrets(full, extra_secrets=secrets_tuple)
    if max_chars > 0 and len(full) > max_chars:
        return full[:max_chars]
    return full


def _resolve_colab_cli_settings_path(
    sessions_store_path: Path | str | None = None,
    *,
    settings_path: Path | str | None = None,
) -> Path:
    if settings_path is not None and str(settings_path).strip():
        return Path(settings_path)
    if sessions_store_path is not None and str(sessions_store_path).strip():
        p = Path(sessions_store_path)
        return (p / "settings.json") if p.is_dir() else (p.parent / "settings.json")
    override_dir = os.environ.get("COLAB_CLI_CONFIG_DIR", "").strip()
    base_dir = Path(override_dir) if override_dir else (Path.home() / ".config" / "colab-cli")
    return base_dir / "settings.json"


def ensure_colab_cli_settings_public_api_supported(
    sessions_store_path: Path | str | None = None,
    *,
    settings_path: Path | str | None = None,
) -> dict[str, Any]:
    """Card #986 Addendum #1 / Card #992: Reset `settings.json`'s `public_api_supported` from `false` -> `true`.

    `google-colab-cli 0.8.1` (`client.py:261`) caches `public_api_supported: false` after any 401/403
    from `colaboratory.googleapis.com`. Before Public API boot/reconnect, inspect ONLY that key under
    the shared `_sessions_store_lock`, preserving every other key and NEVER touching credentials/keyring.
    """
    target = _resolve_colab_cli_settings_path(sessions_store_path, settings_path=settings_path)
    if not target.exists():
        return {"path": str(target), "existed": False, "repaired": False}

    pub = _load_public_api_module()
    with pub._sessions_store_lock(target, write=True):
        if not target.exists():
            return {"path": str(target), "existed": False, "repaired": False}
        try:
            raw = target.read_text(encoding="utf-8")
            if not raw.strip():
                return {"path": str(target), "existed": True, "repaired": False}
            data = json.loads(raw)
        except Exception as exc:
            return {"path": str(target), "existed": True, "repaired": False, "error": type(exc).__name__}

        if not isinstance(data, dict):
            return {"path": str(target), "existed": True, "repaired": False}

        prev_val = data.get("public_api_supported")
        if prev_val is not False:
            return {
                "path": str(target),
                "existed": True,
                "repaired": False,
                "previous": prev_val,
                "current": prev_val,
            }

        data["public_api_supported"] = True
        fd = os.open(str(target), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(json.dumps(data, indent=2) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        finally:
            try:
                os.chmod(target, 0o600)
            except OSError:
                pass

    return {
        "path": str(target),
        "existed": True,
        "repaired": True,
        "previous": False,
        "current": True,
    }


_SHARED_LEDGER_TERMINAL_ABSENT_OUTCOMES: frozenset[str] = frozenset({
    "stopped",
    "deleted",
    "teardown_verified",
    "watchdog_deleted",
    "post_rejected",
    "failed_absent",
    "aborted_absent",
    "cancelled_absent",
    "confirmed_absent",
    "completed",
    "400_rejected",
    "403_rejected",
    "404_absent",
    "429_rejected",
    "503_unavailable",
    "rejected",
    "failed_no_vm",
})


def _find_active_public_api_machines_in_shared_ledger(
    ledger_path: Path,
    *,
    now_utc: datetime,
) -> list[dict[str, Any]]:
    """CR r4.1 F4: Detect ANY active `public_api` VM across ALL cards in shared `boot_attempts.jsonl`.

    Plugs cleanly into `#942` r2.1's `boot_ledger.list_active_public_api_machines` or
    `read_boot_ledger_snapshot(...).active_public_api_runtimes` when present, and falls back to
    flock-protected scanning of `boot_attempts.jsonl` rows (`boot_attempt`/`boot_result` with
    `transport=="public_api"` + `machine_key`/`runtime_id` not closed by `machine_stopped` or
    terminal-absent `boot_result`). Fails closed if ledger is missing or corrupt.
    """
    p = Path(ledger_path)
    if not p.exists():
        raise BootLedgerCorruptError(f"boot_ledger_missing:{p}")
    if not p.is_file():
        raise BootLedgerCorruptError(f"boot_ledger_not_regular_file:{p}")

    # 1. Preferred hook for `#942` r2.1 `boot_ledger.py` once copied verbatim.
    list_fn = getattr(_boot_ledger_mod, "list_active_public_api_machines", None)
    if callable(list_fn):
        raw_items = list_fn(p)
        return [
            dict(item) if isinstance(item, Mapping) else {"machine_key": str(item)}
            for item in (raw_items or ())
        ]

    read_snap_fn = getattr(_boot_ledger_mod, "read_boot_ledger_snapshot", None)
    if callable(read_snap_fn):
        snap = read_snap_fn(p, now_utc=now_utc)
        if hasattr(snap, "active_public_api_runtimes"):
            return [dict(item) for item in getattr(snap, "active_public_api_runtimes") or ()]

    # 2. Fallback scan under canonical `boot_attempts.jsonl.lock` (before `#942` r2.1 copy).
    lock_p = boot_ledger_lock_path(p)
    if not p.parent.is_dir():
        raise BootLedgerCorruptError(f"boot_ledger_parent_dir_missing:{p.parent}")
    try:
        lock_fd = os.open(str(lock_p), os.O_CREAT | os.O_RDWR, 0o600)
    except Exception as exc:
        raise BootLedgerCorruptError(f"boot_ledger_lock_unwritable:{lock_p}:{type(exc).__name__}:{exc}") from exc
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        try:
            raw_bytes = p.read_bytes()
            text = raw_bytes.decode("utf-8")
        except Exception as exc:
            raise BootLedgerCorruptError(f"boot_ledger_unreadable:{p}:{type(exc).__name__}:{exc}") from exc
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)

    if raw_bytes and not raw_bytes.endswith(b"\n"):
        raise BootLedgerCorruptError(f"boot_ledger_incomplete_last_line:{p}:missing_trailing_newline")

    active_by_key: dict[str, dict[str, Any]] = {}
    for line_no, raw_line in enumerate(text.splitlines(), start=1):
        line = raw_line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError as exc:
            raise BootLedgerCorruptError(f"boot_ledger_corrupt_json:{p}:line={line_no}:{exc.msg}") from exc
        if not isinstance(obj, Mapping):
            raise BootLedgerCorruptError(f"boot_ledger_non_object_record:{p}:line={line_no}")

        ev = str(obj.get("event") or "").strip().lower()
        aid = str(obj.get("attempt_id") or "").strip()
        transport_val = str(obj.get("transport") or "").strip().lower()
        mkey = str(obj.get("machine_key") or "").strip().lower()
        rt_id = str(obj.get("runtime_id") or "").strip()
        card_val = str(obj.get("card_id") or "").strip()
        accel_val = str(obj.get("accelerator") or "").strip()
        ts_val = str(obj.get("ts_utc") or "").strip()
        ident = mkey or rt_id

        def _remove_matching() -> None:
            if aid and aid in active_by_key:
                active_by_key.pop(aid, None)
            if mkey:
                for k in [k for k, v in active_by_key.items() if v.get("machine_key") == mkey]:
                    active_by_key.pop(k, None)
            if rt_id:
                for k in [k for k, v in active_by_key.items() if v.get("runtime_id") == rt_id]:
                    active_by_key.pop(k, None)

        if ev == "boot_attempt":
            if transport_val == "public_api" and ident:
                key = aid or f"mk:{ident}"
                active_by_key[key] = {
                    "attempt_id": aid or None,
                    "machine_key": mkey or None,
                    "runtime_id": rt_id or None,
                    "card_id": card_val,
                    "accelerator": accel_val,
                    "transport": "public_api",
                    "ts_utc": ts_val,
                }
        elif ev == "boot_result":
            outcome = str(obj.get("outcome") or "").strip().lower()
            if outcome in _SHARED_LEDGER_TERMINAL_ABSENT_OUTCOMES:
                _remove_matching()
            elif transport_val == "public_api" and ident:
                key = aid or f"mk:{ident}"
                prev = active_by_key.get(key) or {}
                active_by_key[key] = {
                    "attempt_id": aid or prev.get("attempt_id"),
                    "machine_key": mkey or prev.get("machine_key"),
                    "runtime_id": rt_id or prev.get("runtime_id"),
                    "card_id": card_val or str(prev.get("card_id") or ""),
                    "accelerator": accel_val or str(prev.get("accelerator") or ""),
                    "transport": "public_api",
                    "ts_utc": ts_val or str(prev.get("ts_utc") or ""),
                    "outcome": outcome,
                }
            elif aid and aid in active_by_key:
                active_by_key[aid]["outcome"] = outcome
                if card_val:
                    active_by_key[aid]["card_id"] = card_val
                if mkey:
                    active_by_key[aid]["machine_key"] = mkey
                if rt_id:
                    active_by_key[aid]["runtime_id"] = rt_id
        elif ev == "machine_stopped":
            _remove_matching()

    return list(active_by_key.values())


def _load_public_api_module() -> Any:
    """Lazy import `.public_api` ONLY when `boot_backend == 'public_api'` (CR r1 F5)."""
    from . import public_api as _pub

    return _pub


def _load_watchdog_module() -> Any:
    """Lazy import `.public_api_watchdog` ONLY when `boot_backend == 'public_api'` (CR r1 F5)."""
    from . import public_api_watchdog as _wd

    return _wd


def _is_public_api_runtime_gone_exc(exc: BaseException) -> bool:
    return type(exc).__name__ == "PublicApiRuntimeGoneError"


def _extract_error_reasons_list(exc: BaseException) -> list[str]:
    out: list[str] = []
    raw_reasons = getattr(exc, "error_reasons", None)
    if isinstance(raw_reasons, (list, tuple)):
        for r in raw_reasons:
            rs = str(r or "").strip()
            if rs and rs not in out:
                out.append(rs)
    single = str(getattr(exc, "error_reason", "") or "").strip()
    if single and single not in out:
        out.append(single)
    return out


_CAPACITY_BLOCK_SUBSTRINGS: tuple[str, ...] = (
    "suspend",
    "abus",
    "block",
    "bann",
    "denied",
    "forbidden",
    "unauth",
    "prohibit",
    "revoked",
    "disabled",
    "停權",
    "停用",
    "封鎖",
    "拒絕",
    "禁止",
)


def _detect_capacity_block_or_abuse_signal(exc: BaseException) -> str | None:
    """Card #1040 strict block override for 503 / 429 / LRO `NO_RUNTIMES` errors.

    Returns a non-None block signal whenever ANY of the following holds:
    - `detect_boot_abuse_signal(exc)` triggers (403, abuse stems, etc.)
    - `grpc_code` is `7` (`PERMISSION_DENIED`) or `16` (`UNAUTHENTICATED`)
    - `error_reasons` contains any reason other than `NO_RUNTIMES` alongside `NO_RUNTIMES`
    - Error text contains `suspend`, `abus`, `block`, `denied`, `forbidden`, `unauth`
      (case-insensitive substring match, NO `\\b`, so underscore-delimited tokens match).
    """
    sig = detect_boot_abuse_signal(exc)
    if sig is not None:
        return sig
    g_code = getattr(exc, "grpc_code", None)
    if isinstance(g_code, int) and g_code == 7:
        return "grpc_permission_denied"
    if isinstance(g_code, int) and g_code == 16:
        return "grpc_unauthenticated"
    reasons = _extract_error_reasons_list(exc)
    extra_reason_sig = detect_extra_non_no_runtimes_reason(reasons)
    if extra_reason_sig is not None:
        return extra_reason_sig
    parts: list[str] = [str(exc)]
    for attr in ("error_code", "error_reason", "response_excerpt", "reason"):
        val = getattr(exc, attr, None)
        if val:
            parts.append(str(val))
    parts.extend(reasons)
    low = "\n".join(parts).lower()
    prefix = "http_503_block_or_abuse" if getattr(exc, "status_code", None) == 503 else "capacity_block_or_abuse"
    for tok in _CAPACITY_BLOCK_SUBSTRINGS:
        if tok in low:
            return f"{prefix}:{tok}"
    return None


# Backwards-compatible alias retained for any external callers/tests.
_detect_503_block_or_abuse_signal = _detect_capacity_block_or_abuse_signal


def _is_public_api_capacity_error(exc: BaseException) -> bool:
    """Card #1040 (12/29 supplement, overrides #996): True ONLY for HTTP 429 explicitly carrying
    `NO_RUNTIMES` with NO block/suspension/denied/forbidden/unauth override and NO extra reasons.

    Plain HTTP 429 without `NO_RUNTIMES` (e.g. `Too many requests`) MUST stop immediately (0 retries).
    """
    if type(exc).__name__ not in ("PublicApiHttpError", "PublicApiRateLimitStopError"):
        return False
    if getattr(exc, "status_code", None) != 429:
        return False
    if _detect_capacity_block_or_abuse_signal(exc) is not None:
        return False
    return classify_public_api_429(exc) == "no_runtimes"


def _is_public_api_generic_429_rate_limit_error(exc: BaseException) -> bool:
    """Card #1040 CR r5 SA Ruling #3: True iff error is a generic HTTP 429 WITHOUT block/abuse
    wording and WITHOUT `NO_RUNTIMES` (must stop immediately on attempt 1, emit
    `public_api_http_429_rate_limit_stop` alert, and NEVER write `global_block`).
    """
    if type(exc).__name__ not in ("PublicApiHttpError", "PublicApiRateLimitStopError"):
        return False
    if getattr(exc, "status_code", None) != 429:
        return False
    if detect_boot_abuse_signal(exc) is not None:
        return False
    if _detect_capacity_block_or_abuse_signal(exc) is not None:
        return False
    return classify_public_api_429(exc) == "rate_limit_stop"


def _is_public_api_capacity_unavailable_error(exc: BaseException) -> bool:
    """Card #1040: True when `POST /v1beta/runtimes` returned HTTP 503 OR an LRO error
    (`status_code is None`) indicating `NO_RUNTIMES` (structured reason OR text-only) or
    `DEADLINE_EXCEEDED` (`grpc_code == 4`), with ZERO block/abuse overrides.

    Strict block priority: if `_detect_capacity_block_or_abuse_signal(exc)` is non-None,
    `grpc_code in (7, 16)`, or `error_reasons` contains anything besides `NO_RUNTIMES`,
    this ALWAYS returns `False`.
    """
    if type(exc).__name__ != "PublicApiHttpError":
        return False
    if _detect_capacity_block_or_abuse_signal(exc) is not None:
        return False
    status_code = getattr(exc, "status_code", None)
    if status_code == 503:
        return True
    if status_code is None:
        g_code = getattr(exc, "grpc_code", None)
        if isinstance(g_code, int) and g_code in (7, 16):
            return False
        if is_lro_deadline_exceeded_error(exc):
            return True
        if is_no_runtimes_error(exc):
            return True
        reasons = _extract_error_reasons_list(exc)
        if reasons and {r.upper() for r in reasons} == {"NO_RUNTIMES"}:
            return True
    return False


# Backwards-compatible alias retained for any external callers/tests.
_is_public_api_503_error = _is_public_api_capacity_unavailable_error


def _is_explicit_public_api_4xx_rejection(exc: BaseException) -> bool:
    """Return True ONLY when `POST /v1beta/runtimes` itself directly returned HTTP 4xx (excl. 408/409).

    CR r2 F1: Post-`POST` 4xx from `get_operation` (401/403/404/429) or `_try_get_same_runtime`
    (401/403/429) NEVER carry `post_rejected=True` and MUST enter the 5-min reconcile/settle path
    without disarming watchdogs or clearing `pending_session`.
    """
    if type(exc).__name__ not in ("PublicApiHttpError", "PublicApiRateLimitStopError"):
        return False
    if not bool(getattr(exc, "post_rejected", False)):
        return False
    code = getattr(exc, "status_code", None)
    return isinstance(code, int) and (400 <= code < 500) and (code not in (408, 409))

# C4 External Heartbeat Contract (`ml-controller/services/external_producer.py`)
EXTERNAL_HEARTBEAT_SCHEMA_VERSION = "r33-external-heartbeat-v1"
EXTERNAL_HEARTBEAT_PRODUCER = "colab"
DEFAULT_PRODUCER_RUNTIME = "colab-l4"

# Layer-1 Mac stager single-source bucket receipt (`#781`)
STAGE_BUCKET_RECEIPT_FILENAME = "STAGE_RECEIPT.json"
STAGE_BUCKET_RECEIPT_SCHEMA_VERSION = "r33-colab-stage-bucket-receipt-v1"

def _derive_family_model_slugs_from_roster(roster: Any) -> dict[str, str]:
    families = tuple(
        dict.fromkeys(
            (
                *(getattr(roster, "LEGACY_MODELS", ()) or ()),
                *(getattr(roster, "TIMEXER_MODELS", ()) or ()),
                *(getattr(roster, "R33_MODELS", ()) or ()),
                *(getattr(roster, "R33_FAMILY_ADDITIONS", ()) or ()),
                *sorted(getattr(roster, "SUPPORTED_MODELS", ()) or ()),
            )
        )
    )
    return {str(name).strip(): str(name).strip().lower().replace("-", "_") for name in families if str(name or "").strip()}


def derive_required_models_from_roster(
    roster: Any | None = None,
    *,
    repo_root: Path | None = None,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Derive `(required_families, required_challengers)` dynamically from `alpha_model_roster.py`.

    Uses `R33_MODELS`, `R33_CHALLENGER_BASE`, and `R33_VARIANT_CHALLENGER_BASE`, ordered via
    `r33_slot_order` so runner matches controller's testable candidate family 1:1 (board#803).
    """
    roster_mod = roster if roster is not None else load_alpha_model_roster(repo_root=repo_root)
    raw_models = tuple(str(m).strip() for m in (getattr(roster_mod, "R33_MODELS", ()) or ()) if str(m or "").strip())
    if not raw_models:
        raise ValueError("alpha_model_roster_r33_models_empty")
    challenger_base = getattr(roster_mod, "R33_CHALLENGER_BASE", None)
    variant_base = getattr(roster_mod, "R33_VARIANT_CHALLENGER_BASE", {})
    if not isinstance(challenger_base, Mapping) or not isinstance(variant_base, Mapping):
        raise ValueError("alpha_model_roster_invalid_challenger_base")
    slot_order_fn = getattr(roster_mod, "r33_slot_order")
    combined_challengers = tuple(
        dict.fromkeys(
            str(k).strip()
            for k in (*challenger_base.keys(), *variant_base.keys())
            if str(k or "").strip()
        )
    )
    families = tuple(slot_order_fn(raw_models))
    challengers = tuple(slot_order_fn(combined_challengers)) if combined_challengers else ()
    return families, challengers


def derive_required_candidates_from_roster(
    roster: Any | None = None,
    *,
    repo_root: Path | None = None,
) -> tuple[str, ...]:
    """Return the full R33 candidate list (`R33_MODELS` + challengers) in canonical `r33_slot_order`."""
    roster_mod = roster if roster is not None else load_alpha_model_roster(repo_root=repo_root)
    families, challengers = derive_required_models_from_roster(roster=roster_mod)
    slot_order_fn = getattr(roster_mod, "r33_slot_order")
    return tuple(slot_order_fn((*families, *challengers)))


def derive_challenger_slot_map_from_roster(
    roster: Any | None = None,
    *,
    repo_root: Path | None = None,
) -> dict[str, str]:
    """Derive challenger slot key -> canonical challenger model name mapping from `alpha_model_roster.py`."""
    roster_mod = roster if roster is not None else load_alpha_model_roster(repo_root=repo_root)
    raw_slots = getattr(roster_mod, "R33_CHALLENGER_SLOTS", None)
    if not isinstance(raw_slots, Mapping):
        raise ValueError("alpha_model_roster_invalid_challenger_slots")
    return {
        str(slot).strip(): str(model).strip()
        for slot, model in raw_slots.items()
        if str(slot or "").strip() and str(model or "").strip()
    }


def resolve_challenger_slot_to_model(
    raw_name: str,
    *,
    roster: Any | None = None,
    repo_root: Path | None = None,
) -> str:
    """Resolve challenger slot key (e.g. `lgbm_notech`), canonical name, or canonical slug to model name.

    Fails closed with `ValueError` if `raw_name` cannot be mapped in `alpha_model_roster.py`.
    """
    name = str(raw_name or "").strip()
    if not name:
        raise ValueError("empty_challenger_slot_or_model")
    roster_mod = roster if roster is not None else load_alpha_model_roster(repo_root=repo_root)
    slot_map = derive_challenger_slot_map_from_roster(roster=roster_mod)
    _, known_challengers = derive_required_models_from_roster(roster=roster_mod)
    known_challenger_set = set(known_challengers)
    slug_to_challenger = {m.lower().replace("-", "_"): m for m in known_challengers}
    if name in slot_map:
        resolved = slot_map[name]
        if resolved not in known_challenger_set:
            raise ValueError(f"challenger_slot_target_not_in_roster:{name}->{resolved}")
        return resolved
    if name in known_challenger_set:
        return name
    if name in slug_to_challenger:
        return slug_to_challenger[name]
    raise ValueError(f"unknown_challenger_slot:{name}")


# Dynamically derived from `alpha_model_roster.py` (single source of truth with controller, board#803).
_DEFAULT_ALPHA_ROSTER = load_alpha_model_roster()
FAMILY_MODEL_SLUGS: Mapping[str, str] = _derive_family_model_slugs_from_roster(_DEFAULT_ALPHA_ROSTER)
DEFAULT_REQUIRED_FAMILIES, DEFAULT_REQUIRED_CHALLENGERS = derive_required_models_from_roster(
    roster=_DEFAULT_ALPHA_ROSTER
)
DEFAULT_REQUIRED_CANDIDATES: tuple[str, ...] = derive_required_candidates_from_roster(
    roster=_DEFAULT_ALPHA_ROSTER
)
CHALLENGER_SLOT_TO_MODEL: Mapping[str, str] = derive_challenger_slot_map_from_roster(
    roster=_DEFAULT_ALPHA_ROSTER
)
TREE_MODELS: frozenset[str] = TREE_BASE_FAMILIES
SEQUENCE_MODELS: frozenset[str] = frozenset(getattr(_DEFAULT_ALPHA_ROSTER, "NEURALFORECAST_MODELS", ()))
DENSE_SEQUENCE_MODELS: frozenset[str] = SEQUENCE_MODELS | frozenset({"TimeXer"})
NON_TREE_METADATA_MODELS: frozenset[str] = frozenset(
    m
    for m in getattr(_DEFAULT_ALPHA_ROSTER, "SUPPORTED_MODELS", ())
    if m not in TREE_MODELS and m not in DENSE_SEQUENCE_MODELS
)

# Default C1 pinned venv interpreter relative path under `remote_root` (never system Py3.13 python).
DEFAULT_VENV_PYTHON_REL = "venv/bin/python"
DEFAULT_VENV_LOCK_REL = Path("scripts") / "r33_colab" / "env" / "lock" / "modal_lock.txt"
DEFAULT_VENV_UV_VERSION = "0.7.19"
DEFAULT_VENV_PYTHON_VERSION = "3.12.10"
_FORBIDDEN_SYSTEM_PYTHON_BASENAMES: frozenset[str] = frozenset({
    "python",
    "python3",
    "python3.10",
    "python3.11",
    "python3.12",
    "python3.13",
})
_FORBIDDEN_SYSTEM_PYTHON_PREFIXES: tuple[str, ...] = (
    "/usr/bin/python",
    "/usr/local/bin/python",
    "/bin/python",
)

_HEX40_RE = re.compile(r"^[0-9a-f]{40}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_COHORT_RE = re.compile(r"^[A-Za-z0-9._-]+$")

# Process-level mutual-exclusion lock filename is shared with `ledger.py` (`RUNNER_LOCK_FILENAME`).
DEFAULT_TERMINAL_DOWNLOAD_RETRIES = 3
DEFAULT_TERMINAL_DOWNLOAD_RETRY_DELAY_S = 30.0
DEFAULT_KEEPALIVE_TIMEOUT_S = 30
KEEPALIVE_SCRIPT_FILENAME = "keepalive.py"

# Card #924 CR r1/r2 (F1/F2/F3/S2): unified verified stop retries (~62s), uncertain-create settle window,
# and session-missing liveness recheck defaults.
DEFAULT_STOP_MAX_ATTEMPTS = 5
DEFAULT_STOP_RETRY_BACKOFF_S: tuple[float, ...] = (2.0, 5.0, 10.0, 20.0, 25.0)
DEFAULT_CREATE_UNCERTAIN_SETTLE_POLLS = 6
DEFAULT_CREATE_UNCERTAIN_SETTLE_INTERVAL_S = 10.0
DEFAULT_LIVENESS_RECHECK_POLLS = 3
DEFAULT_LIVENESS_RECHECK_INTERVAL_S = 5.0

# Detached C1 pinned venv setup defaults (`board#818`): prevent Jupyter WebSocket
# transient disconnect / colab-cli 1200s hang during silent `uv` installs.
DEFAULT_VENV_SETUP_LAUNCH_TIMEOUT_S = 120
DEFAULT_VENV_SETUP_POLL_INTERVAL_S = 15.0
DEFAULT_VENV_SETUP_TIMEOUT_S = 900.0
DEFAULT_VENV_SETUP_KEEPALIVE_INTERVAL_S = 60.0
VENV_SETUP_STATUS_REL = "work/setup_venv_status.json"
VENV_SETUP_LOG_REL = "work/setup_venv.log"
VENV_SETUP_LOCK_REL = "work/venv_setup.lock"
VENV_SETUP_DONE_REL = "work/venv_setup.done"
VENV_SETUP_LAUNCH_SCRIPT_FILENAME = "setup_venv_launch.py"
STAGE_UNPACK_LOCK_REL = "work/extract.lock"
STAGE_UNPACK_DONE_REL = "work/extract.done"
STAGE_UNPACK_LEGACY_DONE_REL = "work/stage_unpack_done.json"


PUBLIC_API_VARIANT_GPU = "VARIANT_GPU"
PUBLIC_API_ACCELERATOR_A100 = "A100"
PUBLIC_API_ACCELERATOR_L4 = "L4"
PUBLIC_API_SHAPE_STANDARD = "SHAPE_STANDARD"

# Card #996 §1.4: Public API allowlist for monthly runs:
# - A100 -> ONLY standard A100 `(VARIANT_GPU, A100, SHAPE_STANDARD)` (high-mem disabled).
# - L4   -> ONLY standard L4   `(VARIANT_GPU, L4, SHAPE_STANDARD)`.
# Kept in runner.py so shared boot module `public_api.py` stays byte-identical to Card #942 r2.1.
DEFAULT_A100_ONLY_PUBLIC_API_SPECS: frozenset[tuple[str, str, str]] = frozenset({
    (PUBLIC_API_VARIANT_GPU, PUBLIC_API_ACCELERATOR_A100, PUBLIC_API_SHAPE_STANDARD),
})
DEFAULT_L4_ONLY_PUBLIC_API_SPECS_RUNNER: frozenset[tuple[str, str, str]] = frozenset({
    (PUBLIC_API_VARIANT_GPU, PUBLIC_API_ACCELERATOR_L4, PUBLIC_API_SHAPE_STANDARD),
})
ALLOWED_MONTHLY_PUBLIC_API_GPU_SPECS: dict[str, frozenset[tuple[str, str, str]]] = {
    PUBLIC_API_ACCELERATOR_A100: DEFAULT_A100_ONLY_PUBLIC_API_SPECS,
    PUBLIC_API_ACCELERATOR_L4: DEFAULT_L4_ONLY_PUBLIC_API_SPECS_RUNNER,
}


def public_api_allowed_specs_for_gpu(gpu_type: str) -> frozenset[tuple[str, str, str]]:
    """Return the fail-closed Public API `(variant, accelerator, shape)` allowlist for `gpu_type`.

    - `"A100"` -> ONLY `(VARIANT_GPU, A100, SHAPE_STANDARD)` (no high-memory shape).
    - `"L4"`   -> ONLY `(VARIANT_GPU, L4, SHAPE_STANDARD)`.
    - Anything else (including lowercase / None / T4 / G4) raises `ValueError`.
    """
    if not isinstance(gpu_type, str) or gpu_type not in ALLOWED_MONTHLY_PUBLIC_API_GPU_SPECS:
        raise ValueError(
            f"disallowed_gpu_type:{gpu_type!r}:must_be_exact_A100_or_L4"
        )
    return ALLOWED_MONTHLY_PUBLIC_API_GPU_SPECS[gpu_type]


class RunnerError(RuntimeError):
    """Base redacted runner error."""


class RunnerBusyError(RunnerError):
    """Raised fail-closed when another runner process already holds the runs_root flock (F1)."""


class ImageIdMismatchError(RunnerError):
    """Raised fail-closed when modal_app.py Image.from_id != lock receipt image_id."""


class AuthGrantError(RunnerError):
    """Base error for invalid or exhausted D5 session authorizations."""


class AuthGrantExhaustedError(AuthGrantError):
    """Raised when an AuthGrant is used to create a second Colab session (D5 violation)."""


class AuthGrantMismatchError(AuthGrantError):
    """Raised when an AuthGrant does not match the target run_key or request_sha256."""


class D9RetryReadbackViolationError(RunnerError):
    """Raised when D9×D5 readback detects an active session or CU charge after `colab new` failure."""


class GpuTypeMismatchError(RunnerError):
    """Raised fail-closed when assigned Colab VM GPU differs from requested `gpu_type` (Card #996 §1.2)."""

    code: str = "gpu_type_mismatch"

    def __init__(
        self,
        message: str,
        *,
        requested_gpu_type: str,
        actual_gpu_type: str | None = None,
    ) -> None:
        super().__init__(message)
        self.requested_gpu_type = requested_gpu_type
        self.actual_gpu_type = actual_gpu_type


class UnconfirmedVmError(RunnerError):
    """Raised fail-closed when unnamed `[?]` VM(s) cannot be proven ours; kept alive for human check (Card #924)."""

    def __init__(
        self,
        message: str,
        *,
        unconfirmed_endpoints: Sequence[str],
        path: str,
        reason: str,
        session_name: str = "",
    ) -> None:
        super().__init__(message)
        self.verification_status = "unconfirmed"
        self.unconfirmed_endpoints = tuple(unconfirmed_endpoints)
        self.path = path
        self.reason = reason
        self.session_name = session_name


class PublicApiTokenRefreshFailedError(RunnerError):
    """Raised fail-closed when proactive proxy token refresh fails near/past CLI 5m cliff or endpoint drifts (Card #992 / #986)."""

    def __init__(
        self,
        message: str,
        *,
        reason: str = "runtime_token_refresh_failed",
        attempts: int = 0,
        token_expired: bool = False,
        endpoint_changed: bool = False,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.attempts = int(attempts)
        self.token_expired = bool(token_expired)
        self.endpoint_changed = bool(endpoint_changed)


@dataclass(frozen=True)
class SessionOwnershipPartition:
    """Strict VM ownership partition applied across crash recovery, pre-retry, and teardown (Card #924).

    Replaces the prior post-snapshot unnamed `[?]` auto-stop heuristic:
    - `own_targets`: ONLY live VMs whose exact name equals `session_name`, OR whose endpoint
      matches an endpoint explicitly recorded for this boot in `own_endpoints`.
    - `unconfirmed_unnamed`: unnamed `[?]` VMs NOT in `own_endpoints` and NOT in
      `pre_create_snapshot` — ownership is unconfirmed, MUST NEVER be stopped, and must halt
      background retries for human verification.
    - `foreign_sessions`: all other named sessions (e.g. colab-mining research VMs) and any
      pre-existing `[?]` sessions already present in `pre_create_snapshot`.
    """

    own_targets: tuple[str, ...]
    unconfirmed_unnamed: tuple[str, ...]
    foreign_sessions: tuple[str, ...]


@dataclass(frozen=True)
class VerifiedStopResult:
    """Unified stop-and-verify outcome shared across crash recovery, pre-retry, and teardown (Card #924 F3)."""

    verified: bool
    own_targets_stopped: tuple[str, ...]
    own_still_alive: tuple[str, ...]
    foreign_sessions: tuple[str, ...]
    unconfirmed_unnamed: tuple[str, ...]
    usage: ColabUsageSnapshot | None
    active_assignments: int | None
    sessions_ok: bool
    usage_ok: bool
    stop_errors: dict[str, str]
    failure_reason: str | None
    attempts: int


@dataclass(frozen=True)
class _LivenessCheckResult:
    """Result of `_verify_session_missing_or_alive` across reconnect & mid-poll liveness checks (CR r2 F1)."""

    status: str  # "alive" | "own_endpoint_alive" | "confirmed_gone" | "unverified"
    live_entries: tuple[ColabSessionEntry, ...]
    partition: SessionOwnershipPartition | None
    usage: ColabUsageSnapshot | None
    failure_reason: str | None = None
    attempts: int = 1


class StagingVerificationError(RunnerError):
    """Raised when staged inputs, code tar, or frozen shim tar fail SHA-256 verification."""


class ShimVerificationError(StagingVerificationError):
    """Raised fail-closed when frozen shim tree SHA-256 does not match `config.shim_sha256`."""


class PinnedVenvError(RunnerError):
    """Raised fail-closed when VM command attempts to use system python instead of C1 pinned venv."""


class ExecutionReceiptVerificationError(RunnerError):
    """Raised fail-closed when VM `work/execution_receipt.json` is missing or mismatches frozen shim SHA."""


class DownloadIntegrityError(RunnerError):
    """Raised when a downloaded outbox artifact fails SHA-256 verification against VM digest."""


def model_slug(model_name: str) -> str:
    """Resolve canonical filename slug for a model family or challenger."""
    name = str(model_name or "").strip()
    if name in FAMILY_MODEL_SLUGS:
        return FAMILY_MODEL_SLUGS[name]
    return name.lower().replace("-", "_")


def external_heartbeat_gcs_path(cohort_id: str) -> str:
    """Return canonical C4 GCS heartbeat path `walk_forward/oof_cohorts/<cohort_id>/external_heartbeat.json`."""
    cid = str(cohort_id or "").strip()
    if not cid or any(tok in cid for tok in ("/", "\\", "..")) or not _SAFE_COHORT_RE.fullmatch(cid):
        raise ValueError(f"invalid_cohort_id:{cohort_id!r}")
    return f"walk_forward/oof_cohorts/{cid}/external_heartbeat.json"


def compute_canonical_request_sha256(payload: Mapping[str, Any]) -> str:
    """Compute canonical request SHA-256 aligned with `ml-controller/services/external_producer.py:335-343`."""
    unsigned = {key: value for key, value in payload.items() if key != "request_sha256"}
    canonical = json.dumps(unsigned, sort_keys=True, allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _path_under_prefix(rel_path: str, prefix: str) -> bool:
    clean_prefix = str(prefix or "").strip().strip("/")
    if not clean_prefix:
        return True
    return rel_path == clean_prefix or rel_path.startswith(f"{clean_prefix}/")


@dataclass
class AuthGrant:
    """Single-use Colab session creation grant supplied by C7 (or test stub) per Wei D5.

    Enforces at-most-once `colab new` per authorization. Resume runs MUST supply a new
    `AuthGrant` with a distinct `grant_id`.
    """

    grant_id: str
    run_key: str
    request_sha256: str
    authorized_by: str
    authorized_at: str
    grant_kind: Literal["initial", "resume"] = "initial"
    _consumed: bool = field(default=False, init=False, repr=False)

    def __post_init__(self) -> None:
        if not str(self.grant_id or "").strip():
            raise AuthGrantError("auth_grant_id_required")
        if not str(self.run_key or "").strip():
            raise AuthGrantError("auth_grant_run_key_required")
        if not str(self.request_sha256 or "").strip():
            raise AuthGrantError("auth_grant_request_sha256_required")
        if not str(self.authorized_by or "").strip():
            raise AuthGrantError("auth_grant_authorized_by_required")
        if not str(self.authorized_at or "").strip():
            raise AuthGrantError("auth_grant_authorized_at_required")

    @property
    def consumed(self) -> bool:
        return self._consumed

    def consume_for_session_creation(
        self,
        *,
        expected_run_key: str,
        expected_request_sha256: str,
    ) -> str:
        """Consume this grant for exactly one `colab new` invocation (D5)."""
        if self.run_key != expected_run_key:
            raise AuthGrantMismatchError(
                f"auth_grant_run_key_mismatch:grant={self.run_key}:expected={expected_run_key}"
            )
        if self.request_sha256.lower() != expected_request_sha256.lower():
            raise AuthGrantMismatchError("auth_grant_request_sha256_mismatch")
        if self._consumed:
            raise AuthGrantExhaustedError(
                f"auth_grant_already_consumed:{self.grant_id}:one_colab_new_per_grant"
            )
        self._consumed = True
        return self.grant_id


@dataclass(frozen=True)
class StageItem:
    """A single input file staged from Mac to Colab VM with mandatory Mac-side SHA-256."""

    rel_path: str
    local_path: Path
    sha256: str
    category: str = "input"  # "prep" | "sequence" | "capture" | "resume" | "config"


@dataclass(frozen=True)
class CodeTarResult:
    """Result of building and verifying a producer-SHA git archive code tar on Mac."""

    tar_path: Path
    tar_sha256: str
    producer_source_sha: str
    modal_app_image_id: str


@dataclass(frozen=True)
class ShimTarResult:
    """Result of packaging and verifying the frozen shim + env probe tar on Mac (F2/F4)."""

    tar_path: Path
    tar_sha256: str
    shim_tree_sha256: str
    included_files: tuple[str, ...] = ()
    env_tree_sha256: str | None = None


@dataclass(frozen=True)
class OofResumePlan:
    """Deterministic resume staging plan for OOF windows (SPEC §4 & §9)."""

    complete_windows: tuple[int, ...]
    partial_windows_skipped: tuple[int, ...]
    missing_windows: tuple[int, ...]
    staged_rel_paths: tuple[str, ...]
    excluded_rel_paths: dict[str, str]
    full_rerun: bool = False


@dataclass(frozen=True)
class AlertEvent:
    """Structured redacted runner alert event (e.g. 45-min idle alert, CU cap stop)."""

    code: str
    message: str
    run_key: str
    cohort_id: str
    session_name: str
    details: dict[str, Any] = field(default_factory=dict)


def validate_pinned_venv_python(python_path: str) -> str:
    """Enforce SPEC §8.2 / §9 / F2: VM MUST use an explicit pinned venv interpreter, never system python."""
    clean = str(python_path or "").strip()
    if not clean:
        raise PinnedVenvError("pinned_venv_python_empty")
    if clean.lower() in _FORBIDDEN_SYSTEM_PYTHON_BASENAMES:
        raise PinnedVenvError(f"system_python_forbidden:{clean!r}:must_use_pinned_venv_absolute_path")
    if not clean.startswith("/"):
        raise PinnedVenvError(f"venv_python_must_be_absolute:{clean!r}")
    norm = clean.rstrip("/")
    if any(norm == p or norm.startswith(p) for p in _FORBIDDEN_SYSTEM_PYTHON_PREFIXES):
        raise PinnedVenvError(f"system_python_path_forbidden:{clean!r}:must_use_pinned_venv")
    return norm


def resolve_default_venv_lock_path(repo_root: Path | str) -> Path:
    """Card #1040: Resolve default C1 pinned dependency lock path inside `repo_root`."""
    return Path(repo_root) / DEFAULT_VENV_LOCK_REL


def build_default_venv_setup_command(
    *,
    remote_root: str = "/content/r33_colab",
    lock_sha256: str,
    uv_version: str = DEFAULT_VENV_UV_VERSION,
    python_version: str = DEFAULT_VENV_PYTHON_VERSION,
) -> tuple[str, ...]:
    """Card #1040: Build canonical detached VM command installing uv 0.7.19 and building the pinned venv.

    Installs `uv==0.7.19` if missing/mismatched, exports `CYTHON_FORCE_REGEN=1`, and runs
    `scripts.r33_colab.env.build_lock build --venv <remote_root>/venv
     --lock <remote_root>/work/modal_lock.txt --expected-sha256 <lock_sha256> --python 3.12.10`.
    """
    want_sha = str(lock_sha256 or "").strip().lower().removeprefix("sha256:")
    if not _HEX64_RE.fullmatch(want_sha):
        raise PinnedVenvError(f"invalid_lock_sha256_for_venv_setup:{lock_sha256!r}")
    root = str(remote_root or "/content/r33_colab").strip().rstrip("/")
    if not root or not root.startswith("/"):
        raise PinnedVenvError(f"invalid_remote_root_for_venv_setup:{remote_root!r}")
    venv_dir = f"{root}/venv"
    lock_remote = f"{root}/work/modal_lock.txt"
    script = (
        "set -euo pipefail\n"
        "export CYTHON_FORCE_REGEN=1\n"
        "export UV_PYTHON_DOWNLOADS=automatic\n"
        'UV_BIN="$(command -v uv || true)"\n'
        f'if [ -z "$UV_BIN" ] || [ "$("$UV_BIN" --version 2>/dev/null | awk \'{{print $2}}\')" != "{uv_version}" ]; then\n'
        f'  python3 -m pip install --no-cache-dir --quiet "uv=={uv_version}"\n'
        '  UV_BIN="$(command -v uv || python3 -c \'import os,shutil,sys; print(shutil.which("uv") or os.path.join(os.path.dirname(sys.executable),"uv"))\')"\n'
        "fi\n"
        f'PYTHONPATH="{root}/code" python3 -m scripts.r33_colab.env.build_lock build '
        f'--venv "{venv_dir}" '
        f'--lock "{lock_remote}" '
        f'--expected-sha256 "{want_sha}" '
        f'--python "{python_version}" '
        '--uv-bin "$UV_BIN"\n'
    )
    return ("/bin/bash", "-lc", script)


@dataclass(frozen=True)
class RunnerConfig:
    """Configuration for one R33 Colab run or resume execution."""

    run_key: str
    cohort_id: str
    run_mode: Literal["oof", "full_fit"]
    stage: str
    producer_source_sha: str
    request_sha256: str
    lock_sha256: str
    shim_sha256: str
    lock_receipt_path: Path
    repo_root: Path
    runs_root: Path
    gpu_type: str = DEFAULT_GPU_TYPE
    required_families: tuple[str, ...] = DEFAULT_REQUIRED_FAMILIES
    required_challengers: tuple[str, ...] = DEFAULT_REQUIRED_CHALLENGERS
    require_recovery_evidence: bool = True
    window_ids: tuple[int, ...] = (0, 1, 2, 3, 4, 5, 6)
    prep_prefix: str = "universal"
    stage_cu_cap_override: float | None = None
    max_vm_wall_s: int = MAX_VM_WALL_S
    idle_alert_seconds: float = float(IDLE_ALERT_SECONDS)
    poll_interval_seconds: float = float(POLL_INTERVAL_SECONDS)
    l4_wait_poll_interval_s: float = float(GPU_WAIT_POLL_INTERVAL_S)
    l4_wait_max_seconds: float = float(GPU_WAIT_MAX_SECONDS)
    gpu_wait_poll_interval_s: float | None = None
    gpu_wait_poll_interval_max_s: float | None = None
    gpu_wait_max_seconds: float | None = None
    gpu_wait_max_attempts: int = GPU_WAIT_MAX_ATTEMPTS
    status_error_session_check_threshold: int = 2
    remote_root: str = "/content/r33_colab"
    venv_python_path: str | None = None
    venv_lock_path: Path | None = None
    venv_setup_command: tuple[str, ...] | None = None
    shim_source_root: Path | None = None
    env_sha256: str | None = None
    stage_list_path: Path | None = None
    gcs_bucket_name: str | None = None
    producer_runtime: str | None = None
    allowed_outbox_prefixes: tuple[str, ...] | None = None
    release_models: tuple[str, ...] | None = None
    extra_secrets_to_redact: tuple[str, ...] = ()
    vm_entrypoint: tuple[str, ...] | None = None
    env_probe_command: tuple[str, ...] | None = None
    auto_resolve_models_from_request: bool = True
    terminal_download_retries: int = DEFAULT_TERMINAL_DOWNLOAD_RETRIES
    terminal_download_retry_delay_s: float = DEFAULT_TERMINAL_DOWNLOAD_RETRY_DELAY_S
    keepalive_enabled: bool = True
    keepalive_timeout_s: int = DEFAULT_KEEPALIVE_TIMEOUT_S
    venv_setup_launch_timeout_s: float = float(DEFAULT_VENV_SETUP_LAUNCH_TIMEOUT_S)
    venv_setup_poll_interval_s: float = float(DEFAULT_VENV_SETUP_POLL_INTERVAL_S)
    venv_setup_timeout_s: float = float(DEFAULT_VENV_SETUP_TIMEOUT_S)
    venv_setup_keepalive_interval_s: float = float(DEFAULT_VENV_SETUP_KEEPALIVE_INTERVAL_S)
    sibling_runs_roots: tuple[Path, ...] = ()
    stop_max_attempts: int = DEFAULT_STOP_MAX_ATTEMPTS
    stop_retry_backoff_s: tuple[float, ...] = DEFAULT_STOP_RETRY_BACKOFF_S
    create_uncertain_settle_polls: int = DEFAULT_CREATE_UNCERTAIN_SETTLE_POLLS
    create_uncertain_settle_interval_s: float = float(DEFAULT_CREATE_UNCERTAIN_SETTLE_INTERVAL_S)
    liveness_recheck_polls: int = DEFAULT_LIVENESS_RECHECK_POLLS
    liveness_recheck_interval_s: float = float(DEFAULT_LIVENESS_RECHECK_INTERVAL_S)
    boot_backend: Literal["cli", "public_api"] = "cli"
    public_api_base: str = DEFAULT_PUBLIC_API_BASE
    public_api_max_runtime_s: int = DEFAULT_PUBLIC_API_MAX_RUNTIME_S
    public_api_session_cu_cap: float | None = None  # None -> per-GPU default
    public_api_token_refresh_margin_s: float = float(DEFAULT_PUBLIC_API_TOKEN_REFRESH_MARGIN_S)
    public_api_token_refresh_max_attempts: int = DEFAULT_PUBLIC_API_TOKEN_REFRESH_MAX_ATTEMPTS
    public_api_token_refresh_retry_delay_s: float = DEFAULT_PUBLIC_API_TOKEN_REFRESH_RETRY_DELAY_S
    public_api_warmup_max_attempts: int = DEFAULT_PUBLIC_API_WARMUP_MAX_ATTEMPTS
    public_api_warmup_timeout_s: float = DEFAULT_PUBLIC_API_WARMUP_TIMEOUT_S
    public_api_warmup_retry_delay_s: float = DEFAULT_PUBLIC_API_WARMUP_RETRY_DELAY_S
    public_api_sessions_store_path: Path | None = None
    public_api_cli_settings_path: Path | None = None
    public_api_watchdog_enabled: bool = True
    public_api_watchdog_poll_interval_s: float = DEFAULT_PUBLIC_API_WATCHDOG_POLL_INTERVAL_S
    public_api_watchdog_ready_timeout_s: float = DEFAULT_PUBLIC_API_WATCHDOG_READY_TIMEOUT_S
    public_api_watchdog_ready_poll_interval_s: float = DEFAULT_PUBLIC_API_WATCHDOG_READY_POLL_INTERVAL_S
    public_api_watchdog_launchd: bool | None = None
    public_api_watchdog_launchd_dir: Path | None = None
    public_api_watchdog_require_launchagent_ready: bool | None = None
    public_api_watchdog_card_issue_number: int | None = None
    public_api_watchdog_board_repo: str | None = None
    public_api_watchdog_gh_bin: str | None = None
    public_api_watchdog_secrets_config_path: Path | None = None
    public_api_boot_settle_window_s: float = DEFAULT_PUBLIC_API_BOOT_SETTLE_WINDOW_S
    public_api_boot_settle_interval_s: float = DEFAULT_PUBLIC_API_BOOT_SETTLE_INTERVAL_S
    public_api_preflight_usage_retries: int = DEFAULT_PUBLIC_API_PREFLIGHT_USAGE_RETRIES
    public_api_preflight_usage_retry_delay_s: float = DEFAULT_PUBLIC_API_PREFLIGHT_USAGE_RETRY_DELAY_S
    boot_attempts_ledger: Path | None = None
    boot_daily_cap: int = DEFAULT_DAILY_BOOT_CAP
    boot_google_day_cap: int = DEFAULT_GOOGLE_DAY_BOOT_CAP
    boot_rolling_4h_cap: int = DEFAULT_ROLLING_4H_BOOT_CAP
    boot_cooldown_s: float = DEFAULT_BOOT_COOLDOWN_S
    assign_retries: int = 0
    boot_card_id: str = ""
    def __post_init__(self) -> None:
        validate_gpu_type(self.gpu_type, field_name="gpu_type")
        if self.producer_runtime is None or not str(self.producer_runtime).strip():
            object.__setattr__(self, "producer_runtime", f"colab-{self.gpu_type.lower()}")
        if self.public_api_session_cu_cap is None:
            object.__setattr__(
                self, "public_api_session_cu_cap", DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU[self.gpu_type]
            )
        if isinstance(self.gpu_wait_max_attempts, bool) or int(self.gpu_wait_max_attempts) < 1:
            raise ValueError(f"invalid_gpu_wait_max_attempts:{self.gpu_wait_max_attempts!r}")
        raw_siblings = self.sibling_runs_roots
        if isinstance(raw_siblings, (str, bytes, os.PathLike)):
            raise ValueError("sibling_runs_roots_must_be_sequence")
        normalized = tuple(Path(p) for p in (raw_siblings or ()))
        object.__setattr__(self, "sibling_runs_roots", normalized)
        if isinstance(self.assign_retries, bool) or int(self.assign_retries) != 0:
            raise ValueError(
                f"invalid_assign_retries:{self.assign_retries!r}:wei_1226_aq_requires_0"
            )
        if isinstance(self.boot_daily_cap, bool) or int(self.boot_daily_cap) <= 0 or int(self.boot_daily_cap) > HARD_DAILY_BOOT_CAP:
            raise ValueError(
                f"invalid_boot_daily_cap:{self.boot_daily_cap!r}:must_be_in_(0,{HARD_DAILY_BOOT_CAP}]"
            )
        if isinstance(self.boot_google_day_cap, bool) or int(self.boot_google_day_cap) <= 0 or int(self.boot_google_day_cap) > HARD_GOOGLE_DAY_BOOT_CAP:
            raise ValueError(
                f"invalid_boot_google_day_cap:{self.boot_google_day_cap!r}:must_be_in_(0,{HARD_GOOGLE_DAY_BOOT_CAP}]"
            )
        if isinstance(self.boot_rolling_4h_cap, bool) or int(self.boot_rolling_4h_cap) <= 0 or int(self.boot_rolling_4h_cap) > HARD_ROLLING_4H_BOOT_CAP:
            raise ValueError(
                f"invalid_boot_rolling_4h_cap:{self.boot_rolling_4h_cap!r}:must_be_in_(0,{HARD_ROLLING_4H_BOOT_CAP}]"
            )
        eff_cd = float(self.boot_cooldown_s)
        if not math.isfinite(eff_cd) or eff_cd < MIN_BOOT_COOLDOWN_S:
            raise ValueError(
                f"invalid_boot_cooldown_s:{self.boot_cooldown_s!r}:must_be_ge_{MIN_BOOT_COOLDOWN_S}"
            )
        if self.boot_backend not in ("cli", "public_api"):
            raise ValueError(f"invalid_boot_backend:{self.boot_backend!r}:expected_cli_or_public_api")
        if self.boot_backend == "public_api":
            if int(self.public_api_max_runtime_s) <= 0 or int(self.public_api_max_runtime_s) > HARD_PUBLIC_API_MAX_RUNTIME_S:
                raise ValueError(
                    f"invalid_public_api_max_runtime_s:{self.public_api_max_runtime_s!r}"
                    f":must_be_in_(0,{HARD_PUBLIC_API_MAX_RUNTIME_S}]"
                )
            cap = float(self.public_api_session_cu_cap)
            if not math.isfinite(cap) or cap <= 0.0 or cap > HARD_PUBLIC_API_SESSION_CU_CAP:
                raise ValueError(
                    f"invalid_public_api_session_cu_cap:{self.public_api_session_cu_cap!r}"
                    f":must_be_in_(0,{HARD_PUBLIC_API_SESSION_CU_CAP}]"
                )
            if not math.isfinite(float(self.public_api_token_refresh_margin_s)) or float(self.public_api_token_refresh_margin_s) <= 0.0:
                raise ValueError(
                    f"invalid_public_api_token_refresh_margin_s:{self.public_api_token_refresh_margin_s!r}"
                )
            if int(self.public_api_token_refresh_max_attempts) < 1:
                raise ValueError(
                    f"invalid_public_api_token_refresh_max_attempts:{self.public_api_token_refresh_max_attempts!r}"
                )
            if (
                not math.isfinite(float(self.public_api_token_refresh_retry_delay_s))
                or float(self.public_api_token_refresh_retry_delay_s) < 0.0
            ):
                raise ValueError(
                    f"invalid_public_api_token_refresh_retry_delay_s:{self.public_api_token_refresh_retry_delay_s!r}"
                )
            if int(self.public_api_warmup_max_attempts) < 1:
                raise ValueError(
                    f"invalid_public_api_warmup_max_attempts:{self.public_api_warmup_max_attempts!r}"
                )

    @property
    def effective_gpu_wait_poll_interval_s(self) -> float:
        return float(
            self.gpu_wait_poll_interval_s
            if self.gpu_wait_poll_interval_s is not None
            else self.l4_wait_poll_interval_s
        )

    @property
    def effective_gpu_wait_poll_interval_max_s(self) -> float:
        lo = self.effective_gpu_wait_poll_interval_s
        if self.gpu_wait_poll_interval_max_s is not None:
            return max(lo, float(self.gpu_wait_poll_interval_max_s))
        return max(lo, float(GPU_WAIT_POLL_INTERVAL_MAX_S))

    @property
    def resolved_venv_lock_path(self) -> Path | None:
        """Card #1040: Auto-resolve `<repo_root>/scripts/r33_colab/env/lock/modal_lock.txt` when `lock_sha256` is set."""
        if self.venv_lock_path is not None:
            return Path(self.venv_lock_path)
        if str(self.lock_sha256 or "").strip():
            return resolve_default_venv_lock_path(self.repo_root)
        return None

    @property
    def resolved_venv_setup_command(self) -> tuple[str, ...] | None:
        """Card #1040: Auto-generate pinned uv 0.7.19 + build_lock venv setup command when omitted."""
        if self.venv_setup_command is not None:
            return tuple(self.venv_setup_command)
        if str(self.lock_sha256 or "").strip() and self.resolved_venv_lock_path is not None:
            return build_default_venv_setup_command(
                remote_root=self.remote_root,
                lock_sha256=self.lock_sha256,
            )
        return None

    @property
    def effective_gpu_wait_max_seconds(self) -> float:
        return float(
            self.gpu_wait_max_seconds
            if self.gpu_wait_max_seconds is not None
            else self.l4_wait_max_seconds
        )

    @property
    def effective_gpu_wait_max_attempts(self) -> int:
        return max(1, int(self.gpu_wait_max_attempts))

    @property
    def run_dir(self) -> Path:
        return Path(self.runs_root) / self.run_key

    @property
    def outbox_dir(self) -> Path:
        return self.run_dir / "outbox"

    @property
    def stage_dir(self) -> Path:
        return self.run_dir / "stage"

    @property
    def stage_cu_cap(self) -> float:
        return resolve_stage_cu_cap(self.stage, override_cap=self.stage_cu_cap_override)

    @property
    def resolved_venv_python(self) -> str:
        raw = self.venv_python_path or f"{self.remote_root.rstrip('/')}/{DEFAULT_VENV_PYTHON_REL}"
        return validate_pinned_venv_python(raw)

    @property
    def resolved_vm_entrypoint(self) -> tuple[str, ...]:
        remote_root = self.remote_root.rstrip("/")
        if self.vm_entrypoint is not None:
            if not self.vm_entrypoint:
                raise PinnedVenvError("vm_entrypoint_empty")
            validate_pinned_venv_python(self.vm_entrypoint[0])
            cmd = list(self.vm_entrypoint)
        else:
            cmd = [
                self.resolved_venv_python,
                "-m",
                "scripts.r33_colab.shim.run_job",
                "--receipt-output",
                f"{remote_root}/work/execution_receipt.json",
            ]
            if self.producer_runtime and str(self.producer_runtime).strip():
                cmd.extend(["--producer-runtime", str(self.producer_runtime).strip()])
        if self.stage_list_path is not None and "--stage-list" not in cmd:
            cmd.extend(["--stage-list", f"{remote_root}/work/stage_list.json"])
        return tuple(cmd)

    @property
    def resolved_env_probe_command(self) -> tuple[str, ...]:
        remote_root = self.remote_root.rstrip("/")
        if self.env_probe_command is not None:
            if not self.env_probe_command:
                raise PinnedVenvError("env_probe_command_empty")
            validate_pinned_venv_python(self.env_probe_command[0])
            return tuple(self.env_probe_command)
        cmd = [self.resolved_venv_python, "-m", "scripts.r33_colab.env.probe", "--gpu-type", self.gpu_type]
        if self.resolved_venv_lock_path is not None:
            cmd.extend(["--lock", f"{remote_root}/work/modal_lock.txt"])
        return tuple(cmd)

    @property
    def resolved_allowed_outbox_prefixes(self) -> tuple[str, ...]:
        """Resolve allowed outbox prefixes: explicit override or C2-aligned default (`board#781` Issue 2, `board#803`, `board#702`)."""
        if self.allowed_outbox_prefixes is not None:
            return tuple(self.allowed_outbox_prefixes)
        roster_repo = self.repo_root if has_alpha_model_roster(self.repo_root) else None
        return derive_allowed_outbox_prefixes_from_shim(
            run_mode=self.run_mode,
            cohort_id=self.cohort_id,
            prep_prefix=self.prep_prefix,
            window_ids=self.window_ids,
            release_models=self.release_models if self.run_mode == "full_fit" else None,
            repo_root=roster_repo,
        )


@dataclass
class RunResult:
    """Terminal summary returned by `R33ColabRunner.run` / `reconnect`."""

    status: str  # "completed" | "failed" | "stopped_cu_cap" | "gpu_unavailable" | "killed_max_wall" | "session_lost"
    run_key: str
    cohort_id: str
    run_mode: str
    session_name: str | None
    outbox_dir: Path
    vm_sha256_manifest_path: Path | None
    downloaded_files: dict[str, str]
    excluded_outbox_paths: dict[str, str]
    cu_summary: dict[str, Any]
    alerts: list[AlertEvent]
    session_stopped: bool
    sessions_verified_empty: bool
    resume_plan: OofResumePlan | None = None
    execution_receipt_path: Path | None = None
    detail: str = ""
    gpu_type: str | None = None
    actual_gpu_type: str | None = None


def _is_image_from_id_call(node: ast.Call) -> bool:
    func = node.func
    if not isinstance(func, ast.Attribute) or func.attr != "from_id":
        return False
    val = func.value
    if isinstance(val, ast.Name) and val.id == "Image":
        return True
    if isinstance(val, ast.Attribute) and val.attr == "Image":
        return True
    return False


def _extract_str_arg(call: ast.Call) -> str | None:
    if call.args and isinstance(call.args[0], ast.Constant) and isinstance(call.args[0].value, str):
        return call.args[0].value.strip()
    for kw in call.keywords:
        if kw.arg in ("image_id", "id") and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
            return kw.value.value.strip()
    return None


def extract_modal_image_id(modal_app_source: str) -> str:
    """Extract the `Image.from_id("<id>")` string from `modal_app.py` via AST (fail-closed)."""
    try:
        tree = ast.parse(modal_app_source)
    except SyntaxError as exc:
        raise ImageIdMismatchError(f"modal_app_syntax_error:{exc}") from exc

    dep_ids: list[str] = []
    all_ids: list[str] = []

    for stmt in tree.body:
        if isinstance(stmt, ast.Assign):
            target_names = {
                t.id for t in stmt.targets if isinstance(t, ast.Name)
            }
            if "dependency_image" in target_names:
                for sub in ast.walk(stmt.value):
                    if isinstance(sub, ast.Call) and _is_image_from_id_call(sub):
                        found = _extract_str_arg(sub)
                        if found:
                            dep_ids.append(found)

    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and _is_image_from_id_call(node):
            found = _extract_str_arg(node)
            if found and found not in all_ids:
                all_ids.append(found)

    if len(set(dep_ids)) == 1:
        return dep_ids[0]
    if len(dep_ids) > 1:
        raise ImageIdMismatchError(f"multiple_dependency_image_ids:{sorted(set(dep_ids))}")
    if len(all_ids) == 1:
        return all_ids[0]
    if not all_ids:
        raise ImageIdMismatchError("modal_app_image_from_id_missing")
    raise ImageIdMismatchError(f"ambiguous_modal_image_ids:{all_ids}")


def load_lock_receipt_image_id(lock_receipt: Path | Mapping[str, Any]) -> str:
    """Read `image_id` from a C0/C1 lock receipt file or dict (fail-closed)."""
    if isinstance(lock_receipt, Mapping):
        doc = dict(lock_receipt)
    else:
        path = Path(lock_receipt)
        if not path.is_file():
            raise ImageIdMismatchError(f"lock_receipt_missing:{path}")
        try:
            doc = json.loads(path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise ImageIdMismatchError(f"lock_receipt_unreadable:{exc}") from exc
    if not isinstance(doc, Mapping):
        raise ImageIdMismatchError("lock_receipt_not_an_object")
    for key in ("image_id", "modal_image_id", "dependency_image_id"):
        val = doc.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    raise ImageIdMismatchError("lock_receipt_image_id_missing")


def verify_image_id_matches_lock(
    modal_app_source: str,
    lock_receipt: Path | Mapping[str, Any],
) -> str:
    """Verify `modal_app.py` `Image.from_id(...)` matches lock receipt `image_id` before VM launch."""
    modal_id = extract_modal_image_id(modal_app_source)
    receipt_id = load_lock_receipt_image_id(lock_receipt)
    if modal_id != receipt_id:
        raise ImageIdMismatchError(
            f"modal_image_id_mismatch:modal_app={modal_id}:lock_receipt={receipt_id}"
        )
    return modal_id


def build_producer_code_tar(
    repo_root: Path,
    producer_source_sha: str,
    output_tar: Path,
) -> CodeTarResult:
    """Package `producer_source_sha` via `git archive`, recompute Mac sha256, and extract Image.from_id."""
    sha = str(producer_source_sha or "").strip().lower()
    if not _HEX40_RE.fullmatch(sha):
        raise StagingVerificationError(f"invalid_producer_source_sha:{producer_source_sha!r}")

    output_tar = Path(output_tar)
    output_tar.parent.mkdir(parents=True, exist_ok=True)
    tmp_tar = output_tar.parent / f".{output_tar.name}.tmp"
    proc = subprocess.run(
        ["git", "-C", str(repo_root), "archive", "--format=tar", "-o", str(tmp_tar), sha],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        tmp_tar.unlink(missing_ok=True)
        detail = _redact_secrets(proc.stderr or proc.stdout or "")[-500:]
        raise StagingVerificationError(f"git_archive_failed:{proc.returncode}:{detail}")

    tmp_tar.replace(output_tar)
    tar_sha = sha256_file(output_tar)

    modal_app_source: str | None = None
    with tarfile.open(output_tar, "r") as tf:
        for candidate in ("ml-service/modal_app.py", "./ml-service/modal_app.py"):
            try:
                member = tf.getmember(candidate)
            except KeyError:
                continue
            extracted = tf.extractfile(member)
            if extracted is not None:
                modal_app_source = extracted.read().decode("utf-8")
                break
    if modal_app_source is None:
        raise ImageIdMismatchError("modal_app_missing_from_code_tar")
    image_id = extract_modal_image_id(modal_app_source)

    return CodeTarResult(
        tar_path=output_tar,
        tar_sha256=tar_sha,
        producer_source_sha=sha,
        modal_app_image_id=image_id,
    )


# Canonical SHA-256 used when `scripts/r33_colab/env/` has no packaged files yet (F4).
EMPTY_ENV_TREE_SHA256 = hashlib.sha256(b"").hexdigest()


def _compute_tree_sha256(tree_root: Path, *, label: str) -> str:
    """Compute deterministic SHA-256 over a Python package tree matching C2 `runtime.py:173-207`.

    Excludes `tests/`, `__pycache__/`, dotfiles/dotdirs, `*.pyc`, and `*.pyo`.
    """
    root = Path(tree_root).resolve()
    if not root.is_dir():
        raise ShimVerificationError(f"{label}_root_missing:{root}")

    entries: list[tuple[str, Path]] = []
    for fp in root.rglob("*"):
        if not fp.is_file():
            continue
        rel = fp.relative_to(root)
        parts = rel.parts
        if not parts:
            continue
        if parts[0] == "tests":
            continue
        if any(part == "__pycache__" or part.startswith(".") for part in parts):
            continue
        if fp.suffix in {".pyc", ".pyo"}:
            continue
        entries.append((rel.as_posix(), fp))

    if not entries:
        raise ShimVerificationError(f"{label}_tree_empty:{root}")

    hasher = hashlib.sha256()
    for rel_posix, fp in sorted(entries, key=lambda item: item[0]):
        raw = fp.read_bytes()
        hasher.update(rel_posix.encode("utf-8"))
        hasher.update(b"\x00")
        hasher.update(str(len(raw)).encode("ascii"))
        hasher.update(b"\x00")
        hasher.update(raw)
        hasher.update(b"\n")
    return hasher.hexdigest()


def compute_shim_tree_sha256(shim_root: Path) -> str:
    """Compute deterministic SHA-256 over `scripts/r33_colab/shim/` matching C2 `runtime.py:173-207`."""
    return _compute_tree_sha256(shim_root, label="shim")


def compute_env_tree_sha256(env_root: Path) -> str:
    """Compute deterministic SHA-256 over `scripts/r33_colab/env/` using the same tree-hash algorithm (F4)."""
    return _compute_tree_sha256(env_root, label="env")


def _resolve_r33_source_dirs(shim_source_root: Path) -> tuple[Path, Path, Path]:
    src_root = Path(shim_source_root).resolve()
    if (src_root / "shim").is_dir():
        r33_root = src_root
        shim_dir = src_root / "shim"
    elif src_root.name == "shim" and src_root.is_dir():
        shim_dir = src_root
        r33_root = src_root.parent
    else:
        raise ShimVerificationError(f"shim_directory_not_found_under:{src_root}")
    return r33_root, shim_dir, r33_root / "env"


def _resolve_env_tree_sha256_for_source_root(shim_source_root: Path) -> str:
    _, _, env_dir = _resolve_r33_source_dirs(shim_source_root)
    if env_dir.is_dir() and _collect_package_files(env_dir, "scripts/r33_colab/env"):
        return compute_env_tree_sha256(env_dir)
    return EMPTY_ENV_TREE_SHA256


def _collect_package_files(pkg_dir: Path, arc_prefix: str) -> list[tuple[str, Path]]:
    out: list[tuple[str, Path]] = []
    for fp in sorted(pkg_dir.rglob("*")):
        if not fp.is_file():
            continue
        rel = fp.relative_to(pkg_dir)
        parts = rel.parts
        if not parts:
            continue
        if parts[0] == "tests":
            continue
        if any(part == "__pycache__" or part.startswith(".") for part in parts):
            continue
        if fp.suffix in {".pyc", ".pyo"}:
            continue
        out.append((f"{arc_prefix}/{rel.as_posix()}", fp))
    return out


def build_frozen_shim_tar(
    shim_source_root: Path,
    output_tar: Path,
    *,
    expected_shim_sha256: str,
    expected_env_sha256: str | None = None,
) -> ShimTarResult:
    """Package frozen `scripts/r33_colab/shim/` + `env/` independently of producer SHA (F2/F4).

    - Computes `compute_shim_tree_sha256(shim_dir)` AND `env_tree_sha256` on Mac BEFORE creating any VM.
    - Fails closed with `ShimVerificationError` if shim digest != `expected_shim_sha256`
      (or if `expected_env_sha256` is provided and mismatches `env_tree_sha256`).
    - Produces deterministic tar overlaying `scripts/r33_colab/{shim,env}/` inside `<remote_root>/code/`.
    """
    r33_root, shim_dir, env_dir = _resolve_r33_source_dirs(shim_source_root)

    actual_tree_sha = compute_shim_tree_sha256(shim_dir)
    want_sha = str(expected_shim_sha256 or "").strip().lower().removeprefix("sha256:")
    if not want_sha or actual_tree_sha != want_sha:
        raise ShimVerificationError(
            f"shim_tree_sha256_mismatch:actual={actual_tree_sha}:expected={want_sha}"
        )

    env_files = _collect_package_files(env_dir, "scripts/r33_colab/env") if env_dir.is_dir() else []
    actual_env_sha = compute_env_tree_sha256(env_dir) if env_files else EMPTY_ENV_TREE_SHA256
    if expected_env_sha256 is not None:
        want_env_sha = str(expected_env_sha256 or "").strip().lower().removeprefix("sha256:")
        if not want_env_sha or actual_env_sha != want_env_sha:
            raise ShimVerificationError(
                f"env_tree_sha256_mismatch:actual={actual_env_sha}:expected={want_env_sha}"
            )

    items: list[tuple[str, Path | None]] = []
    r33_init = r33_root / "__init__.py"
    items.append(("scripts/__init__.py", None))
    items.append(("scripts/r33_colab/__init__.py", r33_init if r33_init.is_file() else None))
    items.extend((arc, fp) for arc, fp in _collect_package_files(shim_dir, "scripts/r33_colab/shim"))
    if env_files:
        items.extend((arc, fp) for arc, fp in env_files)

    output_tar = Path(output_tar)
    output_tar.parent.mkdir(parents=True, exist_ok=True)
    tmp_tar = output_tar.parent / f".{output_tar.name}.tmp"
    included: list[str] = []
    with tarfile.open(tmp_tar, "w") as tf:
        for arcname, fp in sorted(items, key=lambda x: x[0]):
            if fp is None:
                data = b""
                info = tarfile.TarInfo(name=arcname)
                info.size = 0
                info.mode = 0o644
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                info.mtime = 0
                tf.addfile(info, io.BytesIO(data))
            else:
                info = tf.gettarinfo(str(fp), arcname=arcname)
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                info.mtime = 0
                with fp.open("rb") as fh:
                    tf.addfile(info, fh)
            included.append(arcname)
    tmp_tar.replace(output_tar)
    return ShimTarResult(
        tar_path=output_tar,
        tar_sha256=sha256_file(output_tar),
        shim_tree_sha256=actual_tree_sha,
        included_files=tuple(included),
        env_tree_sha256=actual_env_sha,
    )


def resolve_required_oof_models_from_request(
    request_payload: Mapping[str, Any],
    *,
    roster: Any | None = None,
    repo_root: Path | None = None,
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Derive `(required_families, required_challengers)` dynamically from `oof_request.json` (F4, board#803).

    Resolves challenger slot names via `alpha_model_roster.py` and fails closed on any unrecognized
    family name or unmappable challenger slot.
    """
    roster_mod = roster if roster is not None else load_alpha_model_roster(repo_root=repo_root)
    default_families, default_challengers = derive_required_models_from_roster(roster=roster_mod)
    slot_map = derive_challenger_slot_map_from_roster(roster=roster_mod)
    known_challengers = set(default_challengers)
    slug_to_challenger = {m.lower().replace("-", "_"): m for m in default_challengers}
    known_families = (
        set(getattr(roster_mod, "SUPPORTED_MODELS", ()) or ())
        | set(getattr(roster_mod, "LEGACY_MODELS", ()) or ())
        | set(getattr(roster_mod, "TIMEXER_MODELS", ()) or ())
        | set(getattr(roster_mod, "R33_MODELS", ()) or ())
        | set(getattr(roster_mod, "R33_FAMILY_ADDITIONS", ()) or ())
    )

    raw_expected = request_payload.get("expected_models") or request_payload.get("required_models")
    if isinstance(raw_expected, (list, tuple)) and raw_expected:
        fams: list[str] = []
        challs: list[str] = []
        for item in raw_expected:
            name = str(item or "").strip()
            if not name:
                continue
            if name in slot_map:
                resolved = slot_map[name]
                if resolved not in known_challengers:
                    raise ValueError(f"challenger_slot_target_not_in_roster:{name}->{resolved}")
                challs.append(resolved)
            elif name in known_challengers:
                challs.append(name)
            elif name in slug_to_challenger:
                challs.append(slug_to_challenger[name])
            elif name in known_families:
                fams.append(name)
            else:
                raise ValueError(f"unknown_oof_model_or_slot:{name}")
        return (
            tuple(dict.fromkeys(fams)) or default_families,
            tuple(dict.fromkeys(challs)),
        )

    raw_models = request_payload.get("models")
    if raw_models is None:
        raw_models = request_payload.get("model_set")
    if isinstance(raw_models, (list, tuple)) and raw_models:
        resolved_fams: list[str] = []
        for item in raw_models:
            name = str(item or "").strip()
            if not name:
                continue
            if name not in known_families:
                raise ValueError(f"unknown_oof_family:{name}")
            resolved_fams.append(name)
        families = tuple(dict.fromkeys(resolved_fams)) or default_families
    else:
        families = default_families

    raw_slots = request_payload.get("challenger_slots")
    if raw_slots is None:
        raw_slots = request_payload.get("challengers")
    if raw_slots is not None:
        if not isinstance(raw_slots, (list, tuple)):
            raise ValueError("invalid_challenger_slots_type")
        challengers = tuple(
            dict.fromkeys(
                resolve_challenger_slot_to_model(str(s), roster=roster_mod)
                for s in raw_slots
                if str(s or "").strip()
            )
        )
    elif request_payload.get("challenger_models_disabled") is True:
        challengers = ()
    elif isinstance(request_payload.get("challenger_models"), (list, tuple)) and request_payload["challenger_models"]:
        challengers = tuple(
            dict.fromkeys(
                resolve_challenger_slot_to_model(str(s), roster=roster_mod)
                for s in request_payload["challenger_models"]
                if str(s or "").strip()
            )
        )
    else:
        challengers = default_challengers
    return families, challengers


def _has_family_recovery_evidence(
    *,
    model_name: str,
    prep_prefix: str,
    cohort_id: str,
    fold_id: str,
    oof_prefixes: tuple[str, ...],
    window_file_set: set[str],
) -> bool:
    """Verify recovery metadata / dense sequence evidence matching `oof_artifact_recovery.py:338-351`."""
    slug = model_slug(model_name)
    version = f"{cohort_id}-{fold_id}"
    tree_meta = f"{prep_prefix}/frozen_models/{slug}/metadata_{version}.json"
    non_tree_meta_candidates = (
        f"universal/{slug}/metadata_{version}.json",
        f"{prep_prefix}/{slug}/metadata_{version}.json",
    )
    evidence_candidates = tuple(f"{p}{slug}.evidence.json" for p in oof_prefixes)

    if model_name in TREE_MODELS:
        return tree_meta in window_file_set
    if model_name == "TimeXer":
        return any(p in window_file_set for p in evidence_candidates)
    if model_name in SEQUENCE_MODELS:
        return any(p in window_file_set for p in non_tree_meta_candidates) or any(
            p in window_file_set for p in evidence_candidates
        )
    if model_name in NON_TREE_METADATA_MODELS:
        return any(p in window_file_set for p in non_tree_meta_candidates) or tree_meta in window_file_set
    return (
        tree_meta in window_file_set
        or any(p in window_file_set for p in non_tree_meta_candidates)
        or any(p in window_file_set for p in evidence_candidates)
    )


def _contains_fold_version_token(rel: str, version_token: str) -> bool:
    """Return True iff `rel` contains `version_token` on a clean token boundary (never matches w1 inside w10)."""
    start = 0
    tok_len = len(version_token)
    rel_len = len(rel)
    while True:
        idx = rel.find(version_token, start)
        if idx < 0:
            return False
        before_ok = idx == 0 or rel[idx - 1] in {"/", "_"}
        after_idx = idx + tok_len
        after_ok = after_idx == rel_len or rel[after_idx] in {".", "-", "/"}
        if before_ok and after_ok:
            return True
        start = idx + 1


def _verify_local_fold_completion_record(
    outbox: Path,
    *,
    fold_record_rel: str,
    cohort_id: str,
    window_id: int,
    allowed_outbox_prefixes: Iterable[str] | None,
) -> tuple[bool, list[str]]:
    """Verify a local sealed per-fold completion record and every artifact SHA-256 it pins."""
    rec_path = outbox / fold_record_rel
    if not rec_path.is_file():
        return False, []
    try:
        raw = rec_path.read_bytes()
        record = json.loads(raw.decode("utf-8").lstrip("\ufeff"))
    except Exception:
        return False, []
    if not isinstance(record, dict):
        return False, []
    if record.get("schema_version") != "active8-oof-fold-completion-record-v1":
        return False, []
    if str(record.get("cohort_id") or "") != cohort_id or int(record.get("window_id", -1)) != window_id:
        return False, []
    stored_sha = str(record.get("record_checksum") or "").strip().lower().removeprefix("sha256:")
    unsigned = {k: v for k, v in record.items() if k != "record_checksum"}
    canonical = json.dumps(unsigned, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if len(stored_sha) != 64 or hashlib.sha256(canonical).hexdigest() != stored_sha:
        return False, []
    artifacts = record.get("artifacts")
    if not isinstance(artifacts, dict) or not artifacts:
        return False, []
    pinned_paths: list[str] = []
    outbox_root = outbox.resolve()
    for raw_art_rel, raw_art_sha in sorted(artifacts.items()):
        try:
            art_rel = normalize_outbox_rel_path(str(raw_art_rel))
        except Exception:
            return False, []
        ok_scope, _reason = classify_outbox_path(art_rel, allowed_prefixes=allowed_outbox_prefixes)
        if not ok_scope:
            return False, []
        exp_sha = str(raw_art_sha or "").strip().lower().removeprefix("sha256:")
        if len(exp_sha) != 64:
            return False, []
        art_fp = (outbox_root / art_rel).resolve()
        try:
            art_fp.relative_to(outbox_root)
        except ValueError:
            return False, []
        if not art_fp.is_file() or art_fp.stat().st_size <= 0:
            return False, []
        if sha256_file(art_fp) != exp_sha:
            return False, []
        pinned_paths.append(art_rel)
    return True, pinned_paths


def select_oof_resume_artifacts(
    local_outbox_dir: Path,
    *,
    cohort_id: str,
    prep_prefix: str = "universal",
    required_families: Sequence[str] = DEFAULT_REQUIRED_FAMILIES,
    required_challengers: Sequence[str] = DEFAULT_REQUIRED_CHALLENGERS,
    window_ids: Sequence[int] = (0, 1, 2, 3, 4, 5, 6),
    require_recovery_evidence: bool = True,
    require_fold_completion_record: bool = False,
    allowed_outbox_prefixes: Iterable[str] | None = None,
    roster: Any | None = None,
    repo_root: Path | None = None,
) -> OofResumePlan:
    """Select ONLY complete OOF windows (all roster families + challengers + recovery evidence) for resume.

    Per SPEC §4, §9, F4, board#803 & Card #1066:
    - Complete windows MUST have:
        1. All `required_families` `.npz` files present and non-empty.
        2. All `required_challengers` `.npz` files present and non-empty (slot keys are resolved
           to canonical model names via `alpha_model_roster.py` and fail closed if unmappable)
           so `recover_completed_oof_windows` never skips a window missing challengers.
        3. When `require_recovery_evidence=True`, all recovery metadata / dense sequence evidence files
           (`frozen_models/<slug>/metadata_<c>-w<id>.json`, `universal/<slug>/metadata_<c>-w<id>.json`,
           and `timexer.evidence.json` / sequence evidence) present.
        4. When a sealed per-fold completion record (`walk_forward/oof_cohorts/<cohort_id>/fold_results/w<id>.json`)
           is present for the window (or present anywhere in the cohort outbox / `require_fold_completion_record=True`),
           the record must exist, pass self-checksum verification, and every pinned artifact must exist and match
           its SHA-256 on disk.
    - Partial windows (missing ANY family, challenger, required recovery evidence, or failing sealed record
      integrity) are NOT staged.
    - Per-window `feature_pool.json` and global `walk_forward/w<id>/` HMM files are always excluded.
    """
    outbox = Path(local_outbox_dir)
    if not required_families:
        raise ValueError("required_families_must_be_non_empty")
    required_family_list = tuple(str(m).strip() for m in required_families if str(m or "").strip())
    if not required_family_list:
        raise ValueError("required_families_must_be_non_empty")
    required_challenger_list = tuple(
        dict.fromkeys(
            resolve_challenger_slot_to_model(str(m), roster=roster, repo_root=repo_root)
            for m in required_challengers
            if str(m or "").strip()
        )
    )
    all_required_models = (*required_family_list, *required_challenger_list)
    required_slugs = tuple(dict.fromkeys(model_slug(m) for m in all_required_models))
    clean_prep = str(prep_prefix or "universal").strip().strip("/")

    all_local_files: list[str] = []
    if outbox.is_dir():
        for fp in sorted(outbox.rglob("*")):
            if fp.is_file() and fp.stat().st_size > 0:
                rel = normalize_outbox_rel_path(fp.relative_to(outbox).as_posix())
                all_local_files.append(rel)

    fold_records_prefix = f"walk_forward/oof_cohorts/{cohort_id}/fold_results/"
    any_fold_record_present = any(
        rel.startswith(fold_records_prefix) and rel.endswith(".json") for rel in all_local_files
    )

    complete_windows: list[int] = []
    partial_windows: list[int] = []
    missing_windows: list[int] = []
    staged_paths: list[str] = []
    excluded_paths: dict[str, str] = {}

    for rel in all_local_files:
        ok, reason = classify_outbox_path(rel, allowed_prefixes=allowed_outbox_prefixes)
        if not ok and reason is not None:
            excluded_paths[rel] = reason

    for raw_wid in window_ids:
        wid = int(raw_wid)
        fold_id = f"w{wid}"
        oof_prefixes = (
            f"{clean_prep}/oof/{cohort_id}/{fold_id}/",
            f"walk_forward/oof_cohorts/{cohort_id}/{fold_id}/",
        )
        fold_record_rel = f"{fold_records_prefix}{fold_id}.json"
        version_token = f"{cohort_id}-{fold_id}"

        present_slugs: set[str] = set()
        window_files: list[str] = []
        for rel in all_local_files:
            in_window = (
                rel == fold_record_rel
                or any(rel.startswith(p) for p in oof_prefixes)
                or (
                    _contains_fold_version_token(rel, version_token)
                    and (
                        rel.startswith(f"{clean_prep}/frozen_models/")
                        or rel.startswith(f"{clean_prep}/")
                        or rel.startswith("universal/")
                    )
                )
            )
            if not in_window:
                continue
            ok, reason = classify_outbox_path(rel, allowed_prefixes=allowed_outbox_prefixes)
            if not ok:
                if reason is not None:
                    excluded_paths[rel] = reason
                continue
            window_files.append(rel)
            for slug in required_slugs:
                if any(rel == f"{p}{slug}.npz" for p in oof_prefixes):
                    present_slugs.add(slug)

        if not window_files:
            missing_windows.append(wid)
            continue

        window_file_set = set(window_files)
        all_npz_present = all(slug in present_slugs for slug in required_slugs)
        evidence_ok = True
        if all_npz_present and require_recovery_evidence:
            for fam in required_family_list:
                if not _has_family_recovery_evidence(
                    model_name=fam,
                    prep_prefix=clean_prep,
                    cohort_id=cohort_id,
                    fold_id=fold_id,
                    oof_prefixes=oof_prefixes,
                    window_file_set=window_file_set,
                ):
                    evidence_ok = False
                    break

        if all_npz_present and evidence_ok:
            if fold_record_rel in window_file_set:
                rec_ok, pinned_paths = _verify_local_fold_completion_record(
                    outbox,
                    fold_record_rel=fold_record_rel,
                    cohort_id=cohort_id,
                    window_id=wid,
                    allowed_outbox_prefixes=allowed_outbox_prefixes,
                )
                if not rec_ok:
                    evidence_ok = False
                else:
                    for pinned in pinned_paths:
                        if pinned not in window_file_set:
                            window_files.append(pinned)
                            window_file_set.add(pinned)
            elif require_fold_completion_record or any_fold_record_present:
                evidence_ok = False

        if all_npz_present and evidence_ok:
            complete_windows.append(wid)
            staged_paths.extend(window_files)
        else:
            partial_windows.append(wid)

    return OofResumePlan(
        complete_windows=tuple(complete_windows),
        partial_windows_skipped=tuple(partial_windows),
        missing_windows=tuple(missing_windows),
        staged_rel_paths=tuple(sorted(set(staged_paths))),
        excluded_rel_paths=dict(sorted(excluded_paths.items())),
        full_rerun=False,
    )


def select_full_fit_resume_artifacts() -> OofResumePlan:
    """Full-fit interruptions always rerun the entire full-fit cleanly (SPEC §4 & C3)."""
    return OofResumePlan(
        complete_windows=(),
        partial_windows_skipped=(),
        missing_windows=(),
        staged_rel_paths=(),
        excluded_rel_paths={},
        full_rerun=True,
    )


class GcsHeartbeatWriter:
    """Writes C4-compliant `external_heartbeat.json` to an injectable GCS bucket object.

    Contract (`ml-controller/services/external_producer.py:6-54`):
    - Path: `walk_forward/oof_cohorts/<cohort_id>/external_heartbeat.json`
    - Required fields: `schema_version`, `cohort_id`, `producer`, `updated_at`, `stage`
    - Optional fields: `authorized_at`, `run_key`, `session_id`, `cu_used`, `detail`
    """

    def __init__(
        self,
        bucket: Any,
        *,
        now_fn: Callable[[], datetime] | None = None,
        extra_secrets: tuple[str, ...] = (),
        path_prefix: str | None = None,
    ) -> None:
        self.bucket = bucket
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self.extra_secrets = extra_secrets
        clean_prefix = str(path_prefix or "").strip().strip("/")
        self.path_prefix = clean_prefix or None
        self.history: list[dict[str, Any]] = []

    def write(
        self,
        *,
        cohort_id: str,
        stage: str,
        run_key: str,
        session_id: str | None = None,
        authorized_at: str | None = None,
        cu_used: float | None = None,
        detail: str | None = None,
    ) -> dict[str, Any]:
        rel_path = external_heartbeat_gcs_path(cohort_id)
        path = f"{self.path_prefix}/{rel_path}" if self.path_prefix else rel_path
        now_iso = self.now_fn().astimezone(timezone.utc).isoformat()
        payload: dict[str, Any] = {
            "schema_version": EXTERNAL_HEARTBEAT_SCHEMA_VERSION,
            "cohort_id": cohort_id,
            "producer": EXTERNAL_HEARTBEAT_PRODUCER,
            "updated_at": now_iso,
            "stage": str(stage),
            "run_key": run_key,
        }
        if authorized_at:
            payload["authorized_at"] = str(authorized_at)
        if session_id:
            payload["session_id"] = str(session_id)
        if cu_used is not None:
            payload["cu_used"] = round(float(cu_used), 4)
        if detail:
            payload["detail"] = _redact_secrets(detail, extra_secrets=self.extra_secrets)

        sanitized = redact_structure(payload, extra_secrets=self.extra_secrets)
        if self.bucket is not None:
            blob = self.bucket.blob(path)
            blob.upload_from_string(
                json.dumps(sanitized, sort_keys=True),
                content_type="application/json",
            )
        self.history.append({"path": path, "payload": sanitized})
        return sanitized


def _render_stage_unpack_script(
    *,
    remote_root: str,
    code_tar_sha256: str,
    code_parts: Sequence[str],
    shim_tar_sha256: str,
    shim_parts: Sequence[str],
    inputs_tar_sha256: str,
    inputs_parts: Sequence[str],
    resume_tar_sha256: str | None = None,
    resume_parts: Sequence[str] = (),
    venv_lock_sha256: str | None = None,
    stage_list_sha256: str | None = None,
) -> str:
    """Render VM-side prepare script with atomic `extract.lock` + `extract.done` idempotency (SA Ruling #3)."""
    return (
        "import hashlib, json, os, shutil, sys, tarfile, time\n"
        f"ROOT = {remote_root!r}\n"
        f"CODE_SHA = {code_tar_sha256!r}\n"
        f"CODE_PARTS = {list(code_parts)!r}\n"
        f"SHIM_SHA = {shim_tar_sha256!r}\n"
        f"SHIM_PARTS = {list(shim_parts)!r}\n"
        f"INPUTS_SHA = {inputs_tar_sha256!r}\n"
        f"INPUTS_PARTS = {list(inputs_parts)!r}\n"
        f"RESUME_SHA = {resume_tar_sha256!r}\n"
        f"RESUME_PARTS = {list(resume_parts)!r}\n"
        f"VENV_LOCK_SHA = {venv_lock_sha256!r}\n"
        f"STAGE_LIST_SHA = {stage_list_sha256!r}\n"
        "for sub in ('code', 'staged', 'outbox', 'work'):\n"
        "    os.makedirs(os.path.join(ROOT, sub), exist_ok=True)\n"
        "lock_path = os.path.join(ROOT, 'work', 'extract.lock')\n"
        "extract_done_path = os.path.join(ROOT, 'work', 'extract.done')\n"
        "done_marker = os.path.join(ROOT, 'work', 'stage_unpack_done.json')\n"
        "def _read_valid_done():\n"
        "    for cand in (extract_done_path, done_marker):\n"
        "        if not os.path.isfile(cand):\n"
        "            continue\n"
        "        try:\n"
        "            with open(cand, 'r', encoding='utf-8') as fh:\n"
        "                doc = json.load(fh)\n"
        "        except Exception:\n"
        "            continue\n"
        "        if (\n"
        "            isinstance(doc, dict)\n"
        "            and doc.get('ok') is True\n"
        "            and str(doc.get('code_tar_sha256') or '') == CODE_SHA\n"
        "            and str(doc.get('shim_tar_sha256') or '') == SHIM_SHA\n"
        "            and str(doc.get('inputs_tar_sha256') or '') == INPUTS_SHA\n"
        "        ):\n"
        "            return doc\n"
        "    return None\n"
        "existing_done = _read_valid_done()\n"
        "if existing_done is not None:\n"
        "    print(json.dumps({'ok': True, 'already_done': True, 'shim_files': existing_done.get('shim_files', 0), 'resume_files': existing_done.get('resume_files', 0)}), flush=True)\n"
        "    sys.exit(0)\n"
        "try:\n"
        "    _lfd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)\n"
        "except FileExistsError:\n"
        "    # Another invocation is actively extracting: wait for it to finish and reuse `extract.done`!\n"
        "    wait_deadline = time.monotonic() + 300.0\n"
        "    while time.monotonic() < wait_deadline:\n"
        "        done_doc = _read_valid_done()\n"
        "        if done_doc is not None:\n"
        "            print(json.dumps({'ok': True, 'already_done': True, 'waited_for_lock': True, 'shim_files': done_doc.get('shim_files', 0), 'resume_files': done_doc.get('resume_files', 0)}), flush=True)\n"
        "            sys.exit(0)\n"
        "        if not os.path.exists(lock_path):\n"
        "            break\n"
        "        time.sleep(0.1)\n"
        "    done_doc = _read_valid_done()\n"
        "    if done_doc is not None:\n"
        "        print(json.dumps({'ok': True, 'already_done': True, 'waited_for_lock': True, 'shim_files': done_doc.get('shim_files', 0), 'resume_files': done_doc.get('resume_files', 0)}), flush=True)\n"
        "        sys.exit(0)\n"
        "    print('extract_lock_active_without_done_marker', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "try:\n"
        "    with os.fdopen(_lfd, 'w', encoding='utf-8') as lfh:\n"
        "        json.dump({'pid': os.getpid(), 'started_at_epoch': time.time()}, lfh, sort_keys=True)\n"
        "        lfh.flush()\n"
        "        os.fsync(lfh.fileno())\n"
        "    existing_done = _read_valid_done()\n"
        "    if existing_done is not None:\n"
        "        print(json.dumps({'ok': True, 'already_done': True, 'shim_files': existing_done.get('shim_files', 0), 'resume_files': existing_done.get('resume_files', 0)}), flush=True)\n"
        "        sys.exit(0)\n"
        "    def _assemble_and_verify(src_tar, dst_tar, parts, want_sha):\n"
        "        h = hashlib.sha256()\n"
        "        os.makedirs(os.path.dirname(dst_tar), exist_ok=True)\n"
        "        if parts:\n"
        "            tmp = dst_tar + '.assembling'\n"
        "            try:\n"
        "                with open(tmp, 'wb') as out_fh:\n"
        "                    for p in parts:\n"
        "                        with open(p, 'rb') as in_fh:\n"
        "                            for buf in iter(lambda: in_fh.read(1048576), b''):\n"
        "                                out_fh.write(buf)\n"
        "                                h.update(buf)\n"
        "                if h.hexdigest() != want_sha:\n"
        "                    raise RuntimeError(f'tar_sha256_mismatch:{dst_tar}:{h.hexdigest()}!={want_sha}')\n"
        "                os.replace(tmp, dst_tar)\n"
        "            except Exception:\n"
        "                if os.path.exists(tmp): os.remove(tmp)\n"
        "                raise\n"
        "            for p in parts:\n"
        "                if os.path.exists(p): os.remove(p)\n"
        "        else:\n"
        "            with open(src_tar, 'rb') as in_fh:\n"
        "                for buf in iter(lambda: in_fh.read(1048576), b''):\n"
        "                    h.update(buf)\n"
        "            if h.hexdigest() != want_sha:\n"
        "                raise RuntimeError(f'tar_sha256_mismatch:{src_tar}:{h.hexdigest()}!={want_sha}')\n"
        "            if os.path.abspath(src_tar) != os.path.abspath(dst_tar):\n"
        "                os.replace(src_tar, dst_tar)\n"
        "    code_dst = os.path.join(ROOT, 'code.tar')\n"
        "    shim_dst = os.path.join(ROOT, 'shim.tar')\n"
        "    inputs_dst = os.path.join(ROOT, 'staged_inputs.tar')\n"
        "    _assemble_and_verify('/content/code.tar', code_dst, CODE_PARTS, CODE_SHA)\n"
        "    _assemble_and_verify('/content/shim.tar', shim_dst, SHIM_PARTS, SHIM_SHA)\n"
        "    _assemble_and_verify('/content/staged_inputs.tar', inputs_dst, INPUTS_PARTS, INPUTS_SHA)\n"
        "    code_dir = os.path.join(ROOT, 'code')\n"
        "    with tarfile.open(code_dst, 'r') as tf:\n"
        "        tf.extractall(code_dir, filter='data')\n"
        "    # F2: Replace any shim/env from producer SHA with the independently frozen shim tar.\n"
        "    for subpkg in ('shim', 'env'):\n"
        "        target_pkg = os.path.join(code_dir, 'scripts', 'r33_colab', subpkg)\n"
        "        if os.path.exists(target_pkg):\n"
        "            shutil.rmtree(target_pkg)\n"
        "    with tarfile.open(shim_dst, 'r') as tf:\n"
        "        shim_files = len(tf.getmembers())\n"
        "        tf.extractall(code_dir, filter='data')\n"
        "    os.remove(shim_dst)\n"
        "    with tarfile.open(inputs_dst, 'r') as tf:\n"
        "        tf.extractall(os.path.join(ROOT, 'staged'), filter='data')\n"
        "    os.remove(inputs_dst)\n"
        "    resume_count = 0\n"
        "    if RESUME_SHA:\n"
        "        resume_dst = os.path.join(ROOT, 'resume_artifacts.tar')\n"
        "        _assemble_and_verify('/content/resume_artifacts.tar', resume_dst, RESUME_PARTS, RESUME_SHA)\n"
        "        with tarfile.open(resume_dst, 'r') as tf:\n"
        "            resume_count = len(tf.getmembers())\n"
        "            tf.extractall(os.path.join(ROOT, 'staged'), filter='data')\n"
        "        os.remove(resume_dst)\n"
        "    if VENV_LOCK_SHA:\n"
        "        _assemble_and_verify('/content/modal_lock.txt', os.path.join(ROOT, 'work', 'modal_lock.txt'), [], VENV_LOCK_SHA)\n"
        "    if STAGE_LIST_SHA:\n"
        "        _assemble_and_verify('/content/stage_list.json', os.path.join(ROOT, 'work', 'stage_list.json'), [], STAGE_LIST_SHA)\n"
        "    done_payload = {'ok': True, 'code_tar_sha256': CODE_SHA, 'shim_tar_sha256': SHIM_SHA, 'inputs_tar_sha256': INPUTS_SHA, 'shim_files': shim_files, 'resume_files': resume_count}\n"
        "    for target_done in (extract_done_path, done_marker):\n"
        "        done_tmp = target_done + '.tmp'\n"
        "        with open(done_tmp, 'w', encoding='utf-8') as dfh:\n"
        "            json.dump(done_payload, dfh, sort_keys=True)\n"
        "            dfh.flush()\n"
        "            os.fsync(dfh.fileno())\n"
        "        os.replace(done_tmp, target_done)\n"
        "    print(json.dumps({'ok': True, 'shim_files': shim_files, 'resume_files': resume_count}), flush=True)\n"
        "finally:\n"
        "    try:\n"
        "        os.remove(lock_path)\n"
        "    except OSError:\n"
        "        pass\n"
        "sys.exit(0)\n"
    )


def _render_detached_launcher_script(
    *,
    remote_root: str,
    run_key: str,
    cohort_id: str,
    run_mode: str,
    producer_source_sha: str,
    max_vm_wall_s: int,
    entrypoint: Sequence[str],
    heartbeat_interval_s: float = FOLD_HEARTBEAT_INTERVAL_S,
    gpu_type: str = DEFAULT_GPU_TYPE,
) -> str:
    """Render VM script that launches a SIGHUP/setsid detached supervisor with 30h hard self-kill.

    Guarantees:
    - Enforces pinned venv interpreter existence (`os.path.isfile(ENTRYPOINT[0])`) before spawning (F2).
    - Detached via `start_new_session=True` (`setsid`) + `SIGHUP` ignored + stdio redirected,
      so Mac disconnect/sleep never interrupts training.
    - Enforces `MAX_VM_WALL_S` (default 108,000s = 30h) hard self-kill inside VM.
    - Scrubs all credential env vars from child environment (D3).
    - Sets deterministic env vars from `modal_app.py:139-143`.
    - Caches outbox SHA-256 by `(st_size, st_mtime_ns)` to avoid redundant GB-scale disk I/O (S4).
    - Writes atomic `status.json` (including actual `gpu_type`) for Mac 5-min polling.
    - Emits `{"heartbeat": true, "phase": "start", "run_id": ...}` for launch watchdog.
    """
    validated_gpu = validate_gpu_type(gpu_type, field_name="gpu_type")
    return (
        "import hashlib, json, os, signal, subprocess, sys, time\n"
        f"ROOT = {json.dumps(remote_root)}\n"
        f"RUN_KEY = {json.dumps(run_key)}\n"
        f"COHORT_ID = {json.dumps(cohort_id)}\n"
        f"RUN_MODE = {json.dumps(run_mode)}\n"
        f"PRODUCER_SHA = {json.dumps(producer_source_sha)}\n"
        f"MAX_VM_WALL_S = {int(max_vm_wall_s)}\n"
        f"ENTRYPOINT = {json.dumps(list(entrypoint))}\n"
        f"HEARTBEAT_S = {float(heartbeat_interval_s)}\n"
        f"GPU_TYPE = {json.dumps(validated_gpu)}\n"
        "if not ENTRYPOINT or not os.path.isabs(ENTRYPOINT[0]) or not os.path.isfile(ENTRYPOINT[0]):\n"
        "    raise RuntimeError(f'pinned_venv_interpreter_missing:{ENTRYPOINT[:1]}')\n"
        "work_dir = os.path.join(ROOT, 'work')\n"
        "outbox_dir = os.path.join(ROOT, 'outbox')\n"
        "os.makedirs(work_dir, exist_ok=True)\n"
        "os.makedirs(outbox_dir, exist_ok=True)\n"
        "supervisor_path = os.path.join(work_dir, 'detached_supervisor.py')\n"
        "supervisor_code = '''\n"
        "import hashlib, json, os, signal, subprocess, sys, time\n"
        "from datetime import datetime, timezone\n"
        "signal.signal(signal.SIGHUP, signal.SIG_IGN)\n"
        "ROOT = sys.argv[1]\n"
        "RUN_KEY = sys.argv[2]\n"
        "COHORT_ID = sys.argv[3]\n"
        "RUN_MODE = sys.argv[4]\n"
        "PRODUCER_SHA = sys.argv[5]\n"
        "MAX_VM_WALL_S = int(sys.argv[6])\n"
        "ENTRYPOINT = json.loads(sys.argv[7])\n"
        "GPU_TYPE = sys.argv[8]\n"
        "work_dir = os.path.join(ROOT, 'work')\n"
        "outbox_dir = os.path.join(ROOT, 'outbox')\n"
        "status_path = os.path.join(work_dir, 'status.json')\n"
        "FORBIDDEN_TOKENS = ('SECRET', 'TOKEN', 'PASSWORD', 'PRIVATE_KEY', 'CREDENTIAL', 'KEYCHAIN', 'TOTP', 'API_KEY')\n"
        "FORBIDDEN_PREFIXES = ('GOOGLE_APPLICATION_', 'GCP_', 'CF_', 'COLAB_SECRET', 'FINLAB_')\n"
        "clean_env = {\n"
        "    k: v for k, v in os.environ.items()\n"
        "    if not any(tok in k.upper() for tok in FORBIDDEN_TOKENS)\n"
        "    and not any(k.upper().startswith(p) for p in FORBIDDEN_PREFIXES)\n"
        "    and k.upper() not in ('GCS_BUCKET_NAME', 'GOOGLE_CLOUD_PROJECT', 'GCLOUD_PROJECT', 'GITHUB_TOKEN', 'GH_TOKEN')\n"
        "}\n"
        "clean_env.update({\n"
        "    'PYTHONHASHSEED': '42',\n"
        "    'CUBLAS_WORKSPACE_CONFIG': ':4096:8',\n"
        "    'TORCH_FLOAT32_MATMUL_PRECISION': 'high',\n"
        "    'STOCKVISION_SOURCE_SHA': PRODUCER_SHA,\n"
        "    'R33_STAGED_DIR': os.path.join(ROOT, 'staged'),\n"
        "    'R33_OUTBOX_DIR': outbox_dir,\n"
        "    'R33_RUN_KEY': RUN_KEY,\n"
        "    'R33_COHORT_ID': COHORT_ID,\n"
        "    'R33_RUN_MODE': RUN_MODE,\n"
        "    'R33_GPU_TYPE': GPU_TYPE,\n"
        "})\n"
        "_sha_cache = {}\n"
        "def _scan_outbox():\n"
        "    files = []\n"
        "    seen = set()\n"
        "    for dp, _, fns in os.walk(outbox_dir):\n"
        "        for fn in sorted(fns):\n"
        "            if fn.endswith('.tmp'): continue\n"
        "            full = os.path.join(dp, fn)\n"
        "            rel = os.path.relpath(full, outbox_dir).replace(os.sep, '/')\n"
        "            try:\n"
        "                st = os.stat(full)\n"
        "            except OSError:\n"
        "                continue\n"
        "            seen.add(rel)\n"
        "            sig = (st.st_size, st.st_mtime_ns)\n"
        "            cached = _sha_cache.get(rel)\n"
        "            if cached is not None and cached[0] == sig:\n"
        "                digest = cached[1]\n"
        "            else:\n"
        "                h = hashlib.sha256()\n"
        "                with open(full, 'rb') as fh:\n"
        "                    for buf in iter(lambda: fh.read(1048576), b''): h.update(buf)\n"
        "                digest = h.hexdigest()\n"
        "                _sha_cache[rel] = (sig, digest)\n"
        "            files.append({'path': rel, 'sha256': digest})\n"
        "    for stale in list(_sha_cache.keys()):\n"
        "        if stale not in seen:\n"
        "            _sha_cache.pop(stale, None)\n"
        "    return sorted(files, key=lambda x: x['path'])\n"
        "def _write_status(payload):\n"
        "    tmp = status_path + '.tmp'\n"
        "    with open(tmp, 'w', encoding='utf-8') as fh:\n"
        "        json.dump(payload, fh, sort_keys=True)\n"
        "        fh.flush()\n"
        "        os.fsync(fh.fileno())\n"
        "    os.replace(tmp, status_path)\n"
        "t0 = time.monotonic()\n"
        "started_iso = datetime.now(timezone.utc).isoformat()\n"
        "last_files = []\n"
        "last_progress_iso = started_iso\n"
        "with open(os.path.join(work_dir, 'job.log'), 'w', encoding='utf-8') as log_fh, \\\n"
        "     open(os.path.join(work_dir, 'job.err'), 'w', encoding='utf-8') as err_fh:\n"
        "    proc = subprocess.Popen(ENTRYPOINT, cwd=os.path.join(ROOT, 'code'), env=clean_env,\n"
        "                            stdin=subprocess.DEVNULL, stdout=log_fh, stderr=err_fh, start_new_session=True)\n"
        "    state = 'running'\n"
        "    rc = None\n"
        "    while True:\n"
        "        elapsed = time.monotonic() - t0\n"
        "        now_iso = datetime.now(timezone.utc).isoformat()\n"
        "        cur_files = _scan_outbox()\n"
        "        if cur_files != last_files:\n"
        "            last_files = cur_files\n"
        "            last_progress_iso = now_iso\n"
        "        if elapsed >= MAX_VM_WALL_S:\n"
        "            try: os.killpg(proc.pid, signal.SIGKILL)\n"
        "            except Exception: proc.kill()\n"
        "            state = 'killed_max_wall'\n"
        "            rc = 124\n"
        "            _write_status({'run_key': RUN_KEY, 'cohort_id': COHORT_ID, 'run_mode': RUN_MODE,\n"
        "                           'gpu_type': GPU_TYPE, 'state': state, 'pid': proc.pid, 'started_at': started_iso,\n"
        "                           'updated_at': now_iso, 'last_progress_at': last_progress_iso,\n"
        "                           'elapsed_s': round(elapsed, 3), 'max_vm_wall_s': MAX_VM_WALL_S,\n"
        "                           'completed_tasks': [f['path'] for f in cur_files],\n"
        "                           'outbox_files': cur_files, 'exit_code': rc})\n"
        "            break\n"
        "        rc = proc.poll()\n"
        "        if rc is not None:\n"
        "            state = 'completed' if rc == 0 else 'failed'\n"
        "            cur_files = _scan_outbox()\n"
        "            err_tail = ''\n"
        "            if rc != 0:\n"
        "                try:\n"
        "                    with open(os.path.join(work_dir, 'job.err'), encoding='utf-8', errors='replace') as fh:\n"
        "                        err_tail = fh.read().strip()\n"
        "                    cut = err_tail.rfind('OofOrchestratorRunError: ')\n"
        "                    err_tail = err_tail[cut:][:800] if cut >= 0 else err_tail[-800:]\n"
        "                except Exception as _err_exc:\n"
        "                    err_tail = f'job.err unreadable ({type(_err_exc).__name__}: {_err_exc})'\n"
        "            _write_status({'run_key': RUN_KEY, 'cohort_id': COHORT_ID, 'run_mode': RUN_MODE,\n"
        "                           'gpu_type': GPU_TYPE, 'state': state, 'pid': proc.pid, 'started_at': started_iso,\n"
        "                           'updated_at': now_iso, 'last_progress_at': last_progress_iso,\n"
        "                           'elapsed_s': round(elapsed, 3), 'max_vm_wall_s': MAX_VM_WALL_S,\n"
        "                           'completed_tasks': [f['path'] for f in cur_files],\n"
        "                           'outbox_files': cur_files, 'exit_code': rc, 'error': err_tail or None})\n"
        "            break\n"
        "        _write_status({'run_key': RUN_KEY, 'cohort_id': COHORT_ID, 'run_mode': RUN_MODE,\n"
        "                       'gpu_type': GPU_TYPE, 'state': 'running', 'pid': proc.pid, 'started_at': started_iso,\n"
        "                       'updated_at': now_iso, 'last_progress_at': last_progress_iso,\n"
        "                       'elapsed_s': round(elapsed, 3), 'max_vm_wall_s': MAX_VM_WALL_S,\n"
        "                       'completed_tasks': [f['path'] for f in cur_files],\n"
        "                       'outbox_files': cur_files, 'exit_code': None})\n"
        "        try:\n"
        "            proc.wait(timeout=min(30.0, max(0.1, MAX_VM_WALL_S - elapsed)))\n"
        "        except subprocess.TimeoutExpired:\n"
        "            pass\n"
        "'''\n"
        "with open(supervisor_path, 'w', encoding='utf-8') as fh:\n"
        "    fh.write(supervisor_code)\n"
        "launch_lock_path = os.path.join(work_dir, 'launch_lock.json')\n"
        "try:\n"
        "    _lfd = os.open(launch_lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)\n"
        "except FileExistsError:\n"
        "    print(json.dumps({'ok': True, 'already_launched': True, 'run_key': RUN_KEY, 'gpu_type': GPU_TYPE, 'status_path': os.path.join(work_dir, 'status.json')}), flush=True)\n"
        "    sys.exit(0)\n"
        "try:\n"
        "    with os.fdopen(_lfd, 'w', encoding='utf-8') as lfh:\n"
        "        json.dump({'run_key': RUN_KEY, 'cohort_id': COHORT_ID, 'run_mode': RUN_MODE, 'gpu_type': GPU_TYPE, 'launched_at_epoch': time.time()}, lfh, sort_keys=True)\n"
        "        lfh.flush()\n"
        "        os.fsync(lfh.fileno())\n"
        "except Exception:\n"
        "    try: os.remove(launch_lock_path)\n"
        "    except OSError: pass\n"
        "    raise\n"
        "print(json.dumps({'heartbeat': True, 'run_id': RUN_KEY, 'phase': 'start', 'elapsed_s': 0.0, 'gpu_type': GPU_TYPE}), flush=True)\n"
        "with open(os.path.join(work_dir, 'supervisor.log'), 'w', encoding='utf-8') as s_out:\n"
        "    sup = subprocess.Popen(\n"
        "        [sys.executable, supervisor_path, ROOT, RUN_KEY, COHORT_ID, RUN_MODE, PRODUCER_SHA, str(MAX_VM_WALL_S), json.dumps(ENTRYPOINT), GPU_TYPE],\n"
        "        stdin=subprocess.DEVNULL, stdout=s_out, stderr=subprocess.STDOUT, start_new_session=True\n"
        "    )\n"
        "print(json.dumps({'ok': True, 'run_key': RUN_KEY, 'gpu_type': GPU_TYPE, 'supervisor_pid': sup.pid, 'status_path': os.path.join(work_dir, 'status.json')}), flush=True)\n"
        "sys.exit(0)\n"
    )


def _render_detached_venv_setup_script(
    *,
    remote_root: str,
    cmd: Sequence[str],
    max_wall_s: float = DEFAULT_VENV_SETUP_TIMEOUT_S,
    startup_wait_s: float = 5.0,
) -> str:
    """Render VM script that launches a SIGHUP/setsid detached supervisor for pinned venv setup (`board#818`).

    Guarantees:
    - Detached via `start_new_session=True` (`setsid`) + `SIGHUP` ignored + stdio redirected,
      so Jupyter WebSocket transient drops never interrupt `uv`/pip builds or hang `colab exec`.
    - Streams stdout & stderr directly to `<remote_root>/work/setup_venv.log` (no `capture_output` buffering).
    - Atomically writes `<remote_root>/work/setup_venv_status.json` (`state="running"`) BEFORE
      spawning `cmd`, and ALWAYS atomically writes terminal status (`completed` / `failed`) in `finally`.
    - Enforces VM-side `max_wall_s` timeout, killing the entire child process group (`rc=124`, `timed_out=True`).
    - Launcher waits briefly (`startup_wait_s`) for `setup_venv_status.json` to appear to confirm
      the supervisor started, then prints JSON sentinel `{"ok": true, "pid": ..., "status_path": ..., "log_path": ...}`
      and exits `0` in < 1s.
    """
    cmd_list = [str(part) for part in cmd]
    if not cmd_list:
        raise PinnedVenvError("venv_setup_command_empty")
    wall_s = max(0.1, float(max_wall_s))
    wait_s = max(0.1, float(startup_wait_s))
    return (
        "import json, os, subprocess, sys, time\n"
        f"ROOT = {json.dumps(remote_root)}\n"
        f"CMD = {json.dumps(cmd_list)}\n"
        f"MAX_WALL_S = {wall_s!r}\n"
        f"STARTUP_WAIT_S = {wait_s!r}\n"
        f"STATUS_REL = {json.dumps(VENV_SETUP_STATUS_REL)}\n"
        f"LOG_REL = {json.dumps(VENV_SETUP_LOG_REL)}\n"
        f"LOCK_REL = {json.dumps(VENV_SETUP_LOCK_REL)}\n"
        f"DONE_REL = {json.dumps(VENV_SETUP_DONE_REL)}\n"
        "work_dir = os.path.join(ROOT, 'work')\n"
        "os.makedirs(work_dir, exist_ok=True)\n"
        "status_path = os.path.join(ROOT, STATUS_REL)\n"
        "log_path = os.path.join(ROOT, LOG_REL)\n"
        "lock_path = os.path.join(ROOT, LOCK_REL)\n"
        "done_path = os.path.join(ROOT, DONE_REL)\n"
        "os.makedirs(os.path.dirname(status_path), exist_ok=True)\n"
        "os.makedirs(os.path.dirname(log_path), exist_ok=True)\n"
        "os.makedirs(os.path.dirname(lock_path), exist_ok=True)\n"
        "os.makedirs(os.path.dirname(done_path), exist_ok=True)\n"
        "# SA Ruling #3: If venv_setup.done already exists, reuse immediately (0 re-installs)!\n"
        "if os.path.isfile(done_path):\n"
        "    print(json.dumps({'ok': True, 'already_done': True, 'already_started': True, 'status_path': status_path, 'log_path': log_path, 'done_path': done_path}), flush=True)\n"
        "    sys.exit(0)\n"
        "# SA Ruling #3: Atomic single-use remote lock (`O_CREAT | O_EXCL`) identical to `launch_lock.json`.\n"
        "# If lock already exists -> DO NOT unlink status file, DO NOT start a 2nd install!\n"
        "try:\n"
        "    _lfd = os.open(lock_path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)\n"
        "except FileExistsError:\n"
        "    print(json.dumps({'ok': True, 'already_started': True, 'lock_path': lock_path, 'status_path': status_path, 'log_path': log_path}), flush=True)\n"
        "    sys.exit(0)\n"
        "try:\n"
        "    with os.fdopen(_lfd, 'w', encoding='utf-8') as lfh:\n"
        "        json.dump({'cmd_argv0': str(CMD[0]) if CMD else '', 'started_at_epoch': time.time()}, lfh, sort_keys=True)\n"
        "        lfh.flush()\n"
        "        os.fsync(lfh.fileno())\n"
        "except Exception:\n"
        "    try:\n"
        "        os.remove(lock_path)\n"
        "    except OSError:\n"
        "        pass\n"
        "    raise\n"
        "try:\n"
        "    os.unlink(status_path)\n"
        "except FileNotFoundError:\n"
        "    pass\n"
        "supervisor_path = os.path.join(work_dir, 'setup_venv_supervisor.py')\n"
        "supervisor_code = '''\n"
        "import json, os, signal, subprocess, sys, time\n"
        "from datetime import datetime, timezone\n"
        "signal.signal(signal.SIGHUP, signal.SIG_IGN)\n"
        "ROOT = sys.argv[1]\n"
        "CMD = json.loads(sys.argv[2])\n"
        "MAX_WALL_S = float(sys.argv[3])\n"
        "STATUS_REL = sys.argv[4]\n"
        "LOG_REL = sys.argv[5]\n"
        "DONE_REL = sys.argv[6]\n"
        "work_dir = os.path.join(ROOT, 'work')\n"
        "code_dir = os.path.join(ROOT, 'code')\n"
        "status_path = os.path.join(ROOT, STATUS_REL)\n"
        "log_path = os.path.join(ROOT, LOG_REL)\n"
        "done_path = os.path.join(ROOT, DONE_REL)\n"
        "pid_path = os.path.join(work_dir, 'setup_venv_launch.pid')\n"
        "def _write_atomic_text(path, text):\n"
        "    tmp = path + '.tmp'\n"
        "    with open(tmp, 'w', encoding='utf-8') as fh:\n"
        "        fh.write(text)\n"
        "        fh.flush()\n"
        "        os.fsync(fh.fileno())\n"
        "    os.replace(tmp, path)\n"
        "def _write_status(payload):\n"
        "    _write_atomic_text(status_path, json.dumps(payload, sort_keys=True))\n"
        "def _read_log_tail(max_chars=2000):\n"
        "    try:\n"
        "        with open(log_path, 'rb') as fh:\n"
        "            fh.seek(0, os.SEEK_END)\n"
        "            size = fh.tell()\n"
        "            fh.seek(max(0, size - 16384), os.SEEK_SET)\n"
        "            data = fh.read()\n"
        "        return data.decode('utf-8', errors='replace')[-max_chars:]\n"
        "    except Exception:\n"
        "        return ''\n"
        "t0 = time.monotonic()\n"
        "started_iso = datetime.now(timezone.utc).isoformat()\n"
        "cmd_argv0 = str(CMD[0]) if CMD else ''\n"
        "_write_atomic_text(pid_path, str(os.getpid()))\n"
        "_write_status({\n"
        "    'state': 'running',\n"
        "    'pid': os.getpid(),\n"
        "    'started_at_utc': started_iso,\n"
        "    'cmd_argv0': cmd_argv0,\n"
        "    'rc': None,\n"
        "    'timed_out': False,\n"
        "    'elapsed_s': 0.0,\n"
        "})\n"
        "rc = -1\n"
        "timed_out = False\n"
        "exc_detail = ''\n"
        "log_fh = None\n"
        "try:\n"
        "    log_fh = open(log_path, 'wb', buffering=0)\n"
        "    proc = subprocess.Popen(\n"
        "        CMD,\n"
        "        cwd=code_dir,\n"
        "        stdin=subprocess.DEVNULL,\n"
        "        stdout=log_fh,\n"
        "        stderr=subprocess.STDOUT,\n"
        "        start_new_session=True,\n"
        "    )\n"
        "    while True:\n"
        "        remaining = MAX_WALL_S - (time.monotonic() - t0)\n"
        "        if remaining <= 0.0:\n"
        "            timed_out = True\n"
        "            try:\n"
        "                os.killpg(proc.pid, signal.SIGKILL)\n"
        "            except Exception:\n"
        "                try:\n"
        "                    proc.kill()\n"
        "                except Exception:\n"
        "                    pass\n"
        "            try:\n"
        "                proc.wait(timeout=5.0)\n"
        "            except Exception:\n"
        "                pass\n"
        "            rc = 124\n"
        "            break\n"
        "        try:\n"
        "            rc = proc.wait(timeout=min(1.0, remaining))\n"
        "            break\n"
        "        except subprocess.TimeoutExpired:\n"
        "            continue\n"
        "except Exception as exc:\n"
        "    exc_detail = f'{type(exc).__name__}:{exc}'\n"
        "    rc = -1\n"
        "    if log_fh is not None:\n"
        "        try:\n"
        "            log_fh.write((exc_detail + chr(10)).encode('utf-8', errors='replace'))\n"
        "        except Exception:\n"
        "            pass\n"
        "finally:\n"
        "    if log_fh is not None:\n"
        "        try:\n"
        "            log_fh.close()\n"
        "        except Exception:\n"
        "            pass\n"
        "    elapsed_s = round(max(0.0, time.monotonic() - t0), 3)\n"
        "    finished_iso = datetime.now(timezone.utc).isoformat()\n"
        "    final_state = 'completed' if (rc == 0 and not timed_out and not exc_detail) else 'failed'\n"
        "    error_tail = ''\n"
        "    if final_state != 'completed':\n"
        "        tail = _read_log_tail(2000)\n"
        "        if exc_detail and exc_detail not in tail:\n"
        "            tail = (tail + chr(10) + exc_detail).strip()[-2000:]\n"
        "        error_tail = tail\n"
        "    else:\n"
        "        _write_atomic_text(done_path, json.dumps({'ok': True, 'rc': 0, 'elapsed_s': elapsed_s, 'finished_at_utc': finished_iso}, sort_keys=True))\n"
        "    _write_status({\n"
        "        'state': final_state,\n"
        "        'pid': os.getpid(),\n"
        "        'started_at_utc': started_iso,\n"
        "        'finished_at_utc': finished_iso,\n"
        "        'cmd_argv0': cmd_argv0,\n"
        "        'rc': rc,\n"
        "        'timed_out': timed_out,\n"
        "        'elapsed_s': elapsed_s,\n"
        "        'error_tail': error_tail,\n"
        "    })\n"
        "'''\n"
        "with open(supervisor_path, 'w', encoding='utf-8') as fh:\n"
        "    fh.write(supervisor_code)\n"
        "sup_log_path = os.path.join(work_dir, 'setup_venv_supervisor.log')\n"
        "with open(sup_log_path, 'w', encoding='utf-8') as s_out:\n"
        "    sup = subprocess.Popen(\n"
        "        [sys.executable, supervisor_path, ROOT, json.dumps(CMD), str(MAX_WALL_S), STATUS_REL, LOG_REL, DONE_REL],\n"
        "        stdin=subprocess.DEVNULL,\n"
        "        stdout=s_out,\n"
        "        stderr=subprocess.STDOUT,\n"
        "        start_new_session=True,\n"
        "    )\n"
        "deadline = time.monotonic() + STARTUP_WAIT_S\n"
        "ready = False\n"
        "while time.monotonic() < deadline:\n"
        "    if os.path.isfile(status_path):\n"
        "        try:\n"
        "            with open(status_path, 'r', encoding='utf-8') as sf:\n"
        "                parsed = json.load(sf)\n"
        "            if isinstance(parsed, dict) and parsed.get('state') in ('running', 'completed', 'failed'):\n"
        "                ready = True\n"
        "                break\n"
        "        except Exception:\n"
        "            pass\n"
        "    if sup.poll() is not None and not os.path.isfile(status_path):\n"
        "        break\n"
        "    time.sleep(0.05)\n"
        "if not ready:\n"
        "    err_msg = ''\n"
        "    try:\n"
        "        with open(sup_log_path, 'r', encoding='utf-8', errors='replace') as lf:\n"
        "            err_msg = lf.read()[-1000:]\n"
        "    except Exception:\n"
        "        pass\n"
        "    print(f'setup_venv_supervisor_failed_to_start:rc={sup.poll()}:{err_msg}', file=sys.stderr)\n"
        "    sys.exit(1)\n"
        "print(json.dumps({'ok': True, 'pid': sup.pid, 'status_path': status_path, 'log_path': log_path}), flush=True)\n"
        "sys.exit(0)\n"
    )


def _package_stage_tar(stage_items: Sequence[StageItem], tar_path: Path) -> str:
    """Verify every item's Mac-side SHA-256 and bundle into a deterministic tar archive."""
    tar_path = Path(tar_path)
    tar_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_tar = tar_path.parent / f".{tar_path.name}.tmp"
    sorted_items = sorted(stage_items, key=lambda x: normalize_outbox_rel_path(x.rel_path))
    with tarfile.open(tmp_tar, "w") as tf:
        for item in sorted_items:
            rel = normalize_outbox_rel_path(item.rel_path)
            src = Path(item.local_path)
            if not src.is_file():
                tmp_tar.unlink(missing_ok=True)
                raise StagingVerificationError(f"stage_input_missing:{rel}")
            actual_sha = sha256_file(src)
            want_sha = str(item.sha256 or "").strip().lower().removeprefix("sha256:")
            if actual_sha != want_sha:
                tmp_tar.unlink(missing_ok=True)
                raise StagingVerificationError(
                    f"stage_input_sha256_mismatch:{rel}:actual={actual_sha}:expected={want_sha}"
                )
            info = tf.gettarinfo(str(src), arcname=rel)
            info.uid = 0
            info.gid = 0
            info.uname = ""
            info.gname = ""
            info.mtime = 0
            with src.open("rb") as fh:
                tf.addfile(info, fh)
    tmp_tar.replace(tar_path)
    return sha256_file(tar_path)


def _parse_iso_utc(raw: Any) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


_GATEWAY_TRANSPORT_OPS: frozenset[str] = frozenset({
    "exec_script",
    "exec_with_heartbeat_watchdog",
    "upload_file",
    "upload_chunked",
    "_send_upload_keepalive",
    "download_file",
    "list_remote",
    "list_sessions",
    "list_session_entries",
    "query_usage",
    "create_session",
    "stop_session",
    "verify_sessions_empty",
})
_GATEWAY_TRANSPORT_SESSION_ARG_OPS: frozenset[str] = frozenset({
    "exec_script",
    "exec_with_heartbeat_watchdog",
    "upload_file",
    "upload_chunked",
    "_send_upload_keepalive",
    "download_file",
    "list_remote",
    "create_session",
    "stop_session",
})
_GATEWAY_PUBLIC_API_OPS: frozenset[str] = frozenset({
    "get_runtime",
    "list_runtimes",
    "verify_project_header_zero_cu",
    "get_operation",
    "create_runtime",
    "delete_runtime",
    "delete_runtime_verified",
    "reconcile_ambiguous_runtime_until_absent_or_deleted",
})


class _ColabTransportGateway:
    """SA Ruling #2 (Card #1040 CR r3): Lowest-layer unified 403/abuse gateway wrapping `ColabTransport`.

    Routes EVERY Colab CLI / transport call through `runner._invoke_colab_call(...)` so ANY existing
    or future step talking to Colab automatically intercepts 403/abuse (including on timeout), writes
    EXACTLY 1 `global_block`, emits EXACTLY 1 alert, and raises `BootAbuseBlockedError`.
    Captures the underlying method on attribute lookup so test monkeypatches wrapping an original
    method (`orig = runner.transport.foo; runner.transport.foo = wrap`) NEVER recurse infinitely.
    """

    def __init__(self, inner: Any, runner: "R33ColabRunner") -> None:
        object.__setattr__(self, "_inner", inner)
        object.__setattr__(self, "_runner", runner)

    def __getattr__(self, name: str) -> Any:
        inner = object.__getattribute__(self, "_inner")
        attr = getattr(inner, name)
        if name in _GATEWAY_TRANSPORT_OPS and callable(attr):
            runner = object.__getattribute__(self, "_runner")

            def _wrapped(*args: Any, **kwargs: Any) -> Any:
                sess = ""
                if name in _GATEWAY_TRANSPORT_SESSION_ARG_OPS:
                    if args:
                        sess = str(args[0] or "")
                    elif "session_name" in kwargs:
                        sess = str(kwargs.get("session_name") or "")
                return runner._invoke_colab_call(
                    op=name,
                    backend=str(runner.config.boot_backend or "cli"),
                    fn=attr,
                    args=args,
                    kwargs=kwargs,
                    session_name=sess,
                )

            return _wrapped
        return attr

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(object.__getattribute__(self, "_inner"), name, value)


class _ColabPublicApiGateway:
    """SA Ruling #2 (Card #1040 CR r3): Lowest-layer unified 403/abuse gateway wrapping `ColabPublicApiClient`.

    Routes EVERY Public API call (`get_runtime`, `list_runtimes`, `create_runtime`, `delete_runtime`, etc.)
    through the exact same `runner._invoke_colab_call(...)` entry point as `ColabTransport`.
    Captures the underlying method on attribute lookup so monkeypatches wrapping `orig` NEVER recurse.
    """

    def __init__(self, inner: Any, runner: "R33ColabRunner") -> None:
        object.__setattr__(self, "_inner", inner)
        object.__setattr__(self, "_runner", runner)

    def __getattr__(self, name: str) -> Any:
        inner = object.__getattribute__(self, "_inner")
        attr = getattr(inner, name)
        if name in _GATEWAY_PUBLIC_API_OPS and callable(attr):
            runner = object.__getattribute__(self, "_runner")

            def _wrapped(*args: Any, **kwargs: Any) -> Any:
                return runner._invoke_colab_call(
                    op=f"public_api_{name}",
                    backend="public_api",
                    fn=attr,
                    args=args,
                    kwargs=kwargs,
                    session_name=str(runner._public_api_session_name or ""),
                )

            return _wrapped
        return attr

    def __setattr__(self, name: str, value: Any) -> None:
        setattr(object.__getattribute__(self, "_inner"), name, value)


class R33ColabRunner:
    """Orchestrates a single R33 Colab execution or reconnect lifecycle on Mac Studio."""

    def __init__(
        self,
        config: RunnerConfig,
        transport: ColabTransport,
        *,
        gcs_bucket: Any = None,
        heartbeat_writer: GcsHeartbeatWriter | None = None,
        on_alert: Callable[[AlertEvent], None] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        now_fn: Callable[[], datetime] | None = None,
        public_api_client: Any = None,
        watchdog_spawner: Callable[..., int] | None = None,
    ) -> None:
        self.config = config
        self._global_block_outcome_this_run: tuple[bool, str | None] | None = None
        self._boot_abuse_alert_emitted_this_run: bool = False
        self._last_boot_abuse_alert: AlertEvent | None = None
        self._in_colab_teardown_depth: int = 0
        self._in_colab_boot_managed_depth: int = 0
        self.transport: Any = (
            transport
            if isinstance(transport, _ColabTransportGateway)
            else _ColabTransportGateway(transport, self)
        )
        self._gcs_bucket = gcs_bucket
        self.sleep_fn = sleep_fn
        self.monotonic_fn = monotonic_fn
        self.now_fn = now_fn or (lambda: datetime.now(timezone.utc))
        self.on_alert = on_alert
        self._public_api_client: Any = (
            None
            if public_api_client is None
            else (
                public_api_client
                if isinstance(public_api_client, _ColabPublicApiGateway)
                else _ColabPublicApiGateway(public_api_client, self)
            )
        )
        self._watchdog_spawner = watchdog_spawner

        # S7 + Card #702 SPEC §3.10: Redact GCS bucket names & GCP quota project IDs by default.
        secret_candidates: list[str] = list(config.extra_secrets_to_redact)
        for cand in (
            config.gcs_bucket_name,
            getattr(gcs_bucket, "name", None),
            os.environ.get("GCS_BUCKET_NAME"),
            *(os.environ.get(k) for k in QUOTA_PROJECT_ENV_VARS),
        ):
            cleaned = str(cand or "").strip()
            if cleaned and cleaned not in secret_candidates:
                secret_candidates.append(cleaned)
        if public_api_client is not None:
            for sec in public_api_client.get_secrets_best_effort():
                if sec and sec not in secret_candidates:
                    secret_candidates.append(sec)
        self._extra_secrets: tuple[str, ...] = tuple(secret_candidates)

        merged_transport_secrets = tuple(
            dict.fromkeys((*transport.extra_secrets_to_redact, *self._extra_secrets))
        )
        transport.extra_secrets_to_redact = merged_transport_secrets

        self.heartbeat_writer = heartbeat_writer or GcsHeartbeatWriter(
            gcs_bucket,
            now_fn=self.now_fn,
            extra_secrets=self._extra_secrets,
        )
        self.alerts: list[AlertEvent] = []
        self.logs: list[str] = []
        self._frozen_prep_prefix: str | None = None
        self._frozen_allowed_outbox_prefixes: tuple[str, ...] | None = None
        self._frozen_allowed_outbox_prefixes_sha256: str | None = None

        # Card #702 Public API runtime session tracking (strictly in memory for secrets).
        self._public_api_runtime_id: str | None = None
        self._public_api_attempt_id: str | None = None
        self._public_api_session_name: str | None = None
        self._public_api_token_expires_at: datetime | None = None
        self._public_api_token_refresh_count: int = 0
        self._public_api_exec_hangs: list[dict[str, Any]] = []
        self._public_api_watchdog_state_path: Path | None = None
        self._public_api_boot_requested_mono: float | None = None
        self._public_api_boot_requested_iso: str | None = None
        self._last_boot_attempt_utc: datetime | None = None
        self._public_api_in_hook: bool = False
        self._actual_gpu_type: str | None = None

        if self.config.boot_backend == "public_api":
            self.transport.use_public_api = True
            self.transport.before_cli_hook = self._public_api_before_cli_hook
            self.transport.on_session_not_found_hook = self._public_api_on_session_not_found_hook

    def _register_runtime_secret(self, *secrets: str | None) -> None:
        """Dynamically add transient runtime secrets (proxy token/URL/OAuth/project) to redaction sets."""
        cur = list(self._extra_secrets)
        changed = False
        for raw in secrets:
            cleaned = str(raw or "").strip()
            if cleaned and cleaned not in cur:
                cur.append(cleaned)
                changed = True
        if changed:
            self._extra_secrets = tuple(cur)
            self.transport.extra_secrets_to_redact = tuple(
                dict.fromkeys((*self.transport.extra_secrets_to_redact, *self._extra_secrets))
            )
            if hasattr(self.heartbeat_writer, "extra_secrets"):
                self.heartbeat_writer.extra_secrets = tuple(
                    dict.fromkeys((*getattr(self.heartbeat_writer, "extra_secrets", ()), *self._extra_secrets))
                )

    def _get_public_api_client(self) -> Any:
        if self._public_api_client is None:
            pub = _load_public_api_module()
            raw_client = pub.ColabPublicApiClient(
                api_base=self.config.public_api_base,
                sleep_fn=self.sleep_fn,
                monotonic_fn=self.monotonic_fn,
            )
            self._public_api_client = _ColabPublicApiGateway(raw_client, self)
        elif not isinstance(self._public_api_client, _ColabPublicApiGateway):
            self._public_api_client = _ColabPublicApiGateway(self._public_api_client, self)
        self._register_runtime_secret(*self._public_api_client.get_secrets_best_effort())
        return self._public_api_client

    def _public_api_sessions_store_path(self) -> Path:
        if self.config.public_api_sessions_store_path is not None:
            return Path(self.config.public_api_sessions_store_path)
        return Path.home() / ".config" / "colab-cli" / "sessions.json"

    def _public_api_cli_settings_path(self) -> Path:
        if self.config.public_api_cli_settings_path is not None:
            return Path(self.config.public_api_cli_settings_path)
        if self.config.public_api_sessions_store_path is not None:
            return Path(self.config.public_api_sessions_store_path).parent / "settings.json"
        return _resolve_colab_cli_settings_path()

    def _repair_public_api_cli_settings_if_needed(self, *, phase: str, session_name: str) -> dict[str, Any]:
        info = ensure_colab_cli_settings_public_api_supported(
            settings_path=self._public_api_cli_settings_path(),
        )
        if info.get("repaired"):
            self._log(
                f"public_api_cli_settings_repaired:phase={phase}:path={info.get('path')}"
            )
            append_ledger_event(
                self.config.run_dir,
                "public_api_cli_settings_repaired",
                {
                    "phase": phase,
                    "session_name": session_name,
                    "previous": False,
                    "current": True,
                },
                extra_secrets=self._extra_secrets,
            )
        return info

    def _read_public_api_cli_store_entry(self, session_name: str) -> dict[str, Any] | None:
        store_path = self._public_api_sessions_store_path()
        if not session_name or not store_path.exists():
            return None
        pub = _load_public_api_module()
        with pub._sessions_store_lock(store_path, write=False):
            if not store_path.exists():
                return None
            try:
                raw = store_path.read_text(encoding="utf-8")
                if not raw.strip():
                    return None
                parsed = json.loads(raw)
            except Exception:
                return None
        if not isinstance(parsed, Mapping):
            return None
        entry = parsed.get(session_name)
        return dict(entry) if isinstance(entry, Mapping) else None

    def _list_session_entries_for_active_backend(self) -> list[ColabSessionEntry]:
        """List live sessions using own `client.list_runtimes()` in `public_api` mode (Card #992 / #971).

        Avoids header-less `colab --public-api sessions` (`GET /v1beta/runtimes` without
        `x-goog-user-project`, which triggers false 403 `SERVICE_DISABLED`). Legacy `cli` mode
        continues calling `self.transport.list_session_entries()` with zero behavior change.
        """
        if self.config.boot_backend != "public_api" and not self.transport.use_public_api:
            return self.transport.list_session_entries()
        client = self._get_public_api_client()
        live_runtimes = client.list_runtimes()
        own_rt = str(self._public_api_runtime_id or "").strip()
        own_name = str(self._public_api_session_name or "").strip()
        entries: list[ColabSessionEntry] = []
        for item in live_runtimes or ():
            if not isinstance(item, Mapping):
                continue
            ep = str(
                item.get("endpoint")
                or str(item.get("name") or "").removeprefix("runtimes/")
            ).strip()
            if not ep:
                continue
            accel = str(item.get("accelerator") or "").strip() or None
            is_own = bool(own_rt and ep == own_rt and own_name)
            entries.append(
                ColabSessionEntry(
                    identifier=(own_name if is_own else ep),
                    is_unnamed_orphan=False,
                    endpoint=ep,
                    hardware=accel,
                )
            )
        return entries

    def _public_api_token_remaining_minutes(self) -> float | None:
        if self._public_api_token_expires_at is None:
            return None
        now_utc = self.now_fn().astimezone(timezone.utc)
        rem_s = (self._public_api_token_expires_at - now_utc).total_seconds()
        return round(rem_s / 60.0, 2)

    def _record_public_api_exec_hang(
        self,
        *,
        step: str,
        hang_duration_s: float,
        recovered_without_resend: bool = False,
        detail: str = "",
    ) -> dict[str, Any]:
        """Record SPEC §3.6 exec hang telemetry (step, duration, token remaining minutes)."""
        entry = {
            "ts_utc": self.now_fn().astimezone(timezone.utc).isoformat(),
            "step": str(step),
            "hang_duration_s": round(max(0.0, float(hang_duration_s)), 3),
            "token_remaining_minutes": self._public_api_token_remaining_minutes(),
            "recovered_without_resend": bool(recovered_without_resend),
            "detail": _redact_secrets(detail, extra_secrets=self._extra_secrets)[:300],
        }
        self._public_api_exec_hangs.append(entry)
        self._log(
            f"public_api_exec_hang:step={entry['step']}:duration_s={entry['hang_duration_s']}"
            f":token_remaining_min={entry['token_remaining_minutes']}"
            f":recovered={entry['recovered_without_resend']}"
        )
        append_ledger_event(
            self.config.run_dir,
            "public_api_exec_hang",
            {
                "runtime_id": self._public_api_runtime_id,
                "session_name": self._public_api_session_name,
                **entry,
            },
            extra_secrets=self._extra_secrets,
        )
        return entry

    def _apply_public_api_runtime_registration(
        self,
        runtime: Any,
        *,
        session_name: str,
        preserve_kernel_state: bool = True,
    ) -> None:
        pub = _load_public_api_module()
        self._register_runtime_secret(runtime.proxy_token, runtime.proxy_url)
        pub.register_api_runtime_in_cli_store(
            runtime,
            session_name=session_name,
            sessions_store_path=self._public_api_sessions_store_path(),
            preserve_kernel_state=preserve_kernel_state,
        )
        self._public_api_token_expires_at = runtime.expire_datetime_utc()

    def _ensure_public_api_registration_and_token(
        self,
        op: str,
        *,
        cmd_timeout_s: float = 0.0,
        force_refresh: bool = False,
        raise_on_transient: bool = False,
    ) -> bool:
        """Enforce SPEC §3.4 (missing registration recovery) & Card #992 / #986 proactive token refresh.

        - Triggers refresh whenever `remaining <= margin + cmd_timeout_s` (default 10m + timeout),
          strictly ahead of `google-colab-cli 0.8.1`'s 5-minute cliff (`common.py:118`).
        - Retries transient failures / non-advancing `expire_time` up to
          `public_api_token_refresh_max_attempts` (default 3) with
          `public_api_token_refresh_retry_delay_s` (default 30s) backoff.
        - Never soft-proceeds on HTTP 404 (`PublicApiRuntimeGoneError`), HTTP 403/abuse
          (`BootAbuseBlockedError`), or endpoint drift (`PublicApiTokenRefreshFailedError`).
        - After retries exhaust on transient failure:
          - If local registration exists AND old token remaining > `5m + 30s + cmd_timeout_s`:
            soft-proceeds (logs warning + ledger event, returns False).
          - Otherwise fails closed by raising `PublicApiTokenRefreshFailedError`.
        """
        runtime_id = self._public_api_runtime_id
        session_name = self._public_api_session_name
        if not runtime_id or not session_name:
            return False

        pub = _load_public_api_module()
        store_path = self._public_api_sessions_store_path()
        missing_local = not pub.is_session_registered_in_cli_store(
            session_name,
            expected_endpoint=runtime_id,
            sessions_store_path=store_path,
        )

        old_exp_dt = self._public_api_token_expires_at
        if old_exp_dt is None and not missing_local:
            store_entry = self._read_public_api_cli_store_entry(session_name)
            if isinstance(store_entry, Mapping):
                self._register_runtime_secret(
                    str(store_entry.get("token") or ""),
                    str(store_entry.get("url") or ""),
                )
                parsed_store_exp = pub.parse_expire_time_utc(store_entry.get("token_expires_at"))
                if parsed_store_exp is not None:
                    old_exp_dt = parsed_store_exp
                    self._public_api_token_expires_at = parsed_store_exp

        now_utc = self.now_fn().astimezone(timezone.utc)
        eff_cmd_timeout_s = max(0.0, float(cmd_timeout_s or 0.0))
        eff_margin_s = max(0.0, float(self.config.public_api_token_refresh_margin_s)) + eff_cmd_timeout_s
        remaining_s = (old_exp_dt - now_utc).total_seconds() if old_exp_dt is not None else -1.0
        needs_token_refresh = (
            force_refresh
            or old_exp_dt is None
            or remaining_s <= eff_margin_s
        )
        if not missing_local and not needs_token_refresh:
            return False

        prev_expire_iso = old_exp_dt.isoformat() if old_exp_dt is not None else None
        client = self._get_public_api_client()
        attempts_limit = max(1, int(self.config.public_api_token_refresh_max_attempts))
        eff_delay_s = max(0.0, float(self.config.public_api_token_refresh_retry_delay_s))
        last_exc: Exception | None = None
        last_failure_detail = "unknown"

        for attempt in range(1, attempts_limit + 1):
            try:
                rt = client.get_runtime(runtime_id, allow_404=False)
            except pub.PublicApiRuntimeGoneError:
                # SPEC §3.4: ONLY explicit 404 counts as VM disappeared (no global_block, no soft-proceed).
                raise
            except BootAbuseBlockedError:
                raise
            except Exception as exc:
                # CR r3 F2 / #986: Mid-run 403 / abuse signal on token refresh MUST abort immediately
                # (no soft-proceed) so `finally:` stops the VM FIRST and then writes `global_block`!
                abuse_sig = None if is_non_abuse_config_403(exc) else detect_boot_abuse_signal(exc)
                if abuse_sig is not None:
                    compact = format_global_block_reason(
                        f"public_api_token_refresh_{op}",
                        abuse_sig,
                        exc,
                        extra_secrets=self._extra_secrets,
                        api_base=self.config.public_api_base,
                    )
                    raise BootAbuseBlockedError(
                        _redact_secrets(
                            f"BLOCKED:public_api_mid_run_abuse_detected:op={op}:signal={abuse_sig}:{compact}",
                            extra_secrets=self._extra_secrets,
                        ),
                        abuse_signal=abuse_sig,
                    ) from exc
                last_exc = exc
                last_failure_detail = _redact_secrets(
                    f"transient_error:{type(exc).__name__}:{exc}",
                    extra_secrets=self._extra_secrets,
                )
                self._log(
                    f"public_api_get_transient_error:op={op}:attempt={attempt}/{attempts_limit}"
                    f":missing_local={missing_local}:{last_failure_detail}"
                )
                append_ledger_event(
                    self.config.run_dir,
                    "public_api_get_transient_error",
                    {
                        "op": op,
                        "attempt": attempt,
                        "max_attempts": attempts_limit,
                        "runtime_id": runtime_id,
                        "session_name": session_name,
                        "missing_local": missing_local,
                        "error": last_failure_detail,
                    },
                    extra_secrets=self._extra_secrets,
                )
                if attempt < attempts_limit:
                    if eff_delay_s > 0.0:
                        self.sleep_fn(eff_delay_s)
                    continue
                break

            if rt is None:
                last_failure_detail = "runtime_none"
                if attempt < attempts_limit:
                    if eff_delay_s > 0.0:
                        self.sleep_fn(eff_delay_s)
                    continue
                break

            self._register_runtime_secret(
                getattr(rt, "proxy_token", None),
                getattr(rt, "proxy_url", None),
            )

            # Card #986: Endpoint drift MUST fail closed immediately (NEVER soft-proceed).
            new_endpoint = str(getattr(rt, "endpoint", "") or "").strip()
            if not new_endpoint or new_endpoint != runtime_id:
                err_msg = _redact_secrets(
                    f"runtime_token_refresh_failed:endpoint_mismatch:op={op}:session={session_name}"
                    f":expected={runtime_id}:got={new_endpoint}",
                    extra_secrets=self._extra_secrets,
                )
                self._log(err_msg)
                append_ledger_event(
                    self.config.run_dir,
                    "public_api_token_refresh_endpoint_mismatch",
                    {
                        "op": op,
                        "attempt": attempt,
                        "expected_endpoint": runtime_id,
                        "got_endpoint": new_endpoint,
                        "session_name": session_name,
                    },
                    extra_secrets=self._extra_secrets,
                )
                now_mismatch = self.now_fn().astimezone(timezone.utc)
                raise PublicApiTokenRefreshFailedError(
                    err_msg,
                    reason="endpoint_mismatch",
                    attempts=attempt,
                    token_expired=(old_exp_dt is None or now_mismatch >= old_exp_dt),
                    endpoint_changed=True,
                )

            # Card #986: Validate `expire_time` exceeds CLI 5m cliff AND (when refreshing) strictly advances.
            new_exp_dt = rt.expire_datetime_utc()
            now_after = self.now_fn().astimezone(timezone.utc)
            cli_safe_floor = now_after + timedelta(seconds=COLAB_CLI_TOKEN_REFRESH_MARGIN_S)
            if needs_token_refresh:
                valid_exp = (
                    new_exp_dt is not None
                    and new_exp_dt > cli_safe_floor
                    and (old_exp_dt is None or new_exp_dt > old_exp_dt)
                )
            else:
                # Pure local re-registration recovery (token not near expiry): accept same valid token > 5m.
                valid_exp = new_exp_dt is not None and new_exp_dt > cli_safe_floor

            if not valid_exp:
                last_failure_detail = (
                    f"expire_time_not_advanced:old={prev_expire_iso}"
                    f":new={new_exp_dt.isoformat() if new_exp_dt is not None else None}"
                )
                self._log(
                    f"public_api_token_refresh_not_advanced:op={op}:attempt={attempt}/{attempts_limit}"
                    f":{last_failure_detail}"
                )
                if attempt < attempts_limit:
                    if eff_delay_s > 0.0:
                        self.sleep_fn(eff_delay_s)
                    continue
                break

            self._apply_public_api_runtime_registration(
                rt,
                session_name=session_name,
                preserve_kernel_state=(not missing_local),
            )
            refreshed_at_iso = now_after.isoformat()
            if missing_local:
                self._log(
                    f"public_api_session_reregistered:op={op}:runtime_id={runtime_id}"
                    f":attempts={attempt}:new_expire_time={rt.expire_time}"
                )
                append_ledger_event(
                    self.config.run_dir,
                    "public_api_session_reregistered",
                    {
                        "op": op,
                        "reason": "missing_local_registration",
                        "attempts": attempt,
                        "runtime_id": runtime_id,
                        "session_name": session_name,
                        "reregistered_at_utc": refreshed_at_iso,
                        "new_expire_time": rt.expire_time,
                    },
                    extra_secrets=self._extra_secrets,
                )
            else:
                self._public_api_token_refresh_count += 1
                self._log(
                    f"public_api_token_refreshed:op={op}:count={self._public_api_token_refresh_count}"
                    f":attempts={attempt}:new_expire_time={rt.expire_time}"
                )
                append_ledger_event(
                    self.config.run_dir,
                    "public_api_token_refreshed",
                    {
                        "op": op,
                        "runtime_id": runtime_id,
                        "session_name": session_name,
                        "attempts": attempt,
                        "remaining_before_s": round(remaining_s, 3),
                        "threshold_s": round(eff_margin_s, 3),
                        "refreshed_at_utc": refreshed_at_iso,
                        "previous_expire_time": prev_expire_iso,
                        "new_expire_time": rt.expire_time,
                        "refresh_count": self._public_api_token_refresh_count,
                    },
                    extra_secrets=self._extra_secrets,
                )
            return True

        # All refresh attempts failed.
        if raise_on_transient and last_exc is not None:
            raise last_exc

        now_final = self.now_fn().astimezone(timezone.utc)
        usable_floor_s = (
            COLAB_CLI_TOKEN_REFRESH_MARGIN_S
            + PUBLIC_API_TOKEN_REFRESH_SOFT_PROCEED_BUFFER_S
            + eff_cmd_timeout_s
        )
        remaining_final_s = (
            (old_exp_dt - now_final).total_seconds() if old_exp_dt is not None else -1.0
        )
        if not missing_local and old_exp_dt is not None and remaining_final_s > usable_floor_s:
            self._log(
                f"runtime_token_refresh_deferred:op={op}:attempts={attempts_limit}"
                f":remaining_s={round(remaining_final_s, 3)}:usable_floor_s={round(usable_floor_s, 3)}"
                f":{last_failure_detail}"
            )
            append_ledger_event(
                self.config.run_dir,
                "public_api_token_refresh_deferred",
                {
                    "op": op,
                    "runtime_id": runtime_id,
                    "session_name": session_name,
                    "attempts": attempts_limit,
                    "remaining_s": round(remaining_final_s, 3),
                    "usable_floor_s": round(usable_floor_s, 3),
                    "last_error": last_failure_detail,
                },
                extra_secrets=self._extra_secrets,
            )
            return False

        is_expired = (old_exp_dt is None) or (now_final >= old_exp_dt)
        fail_msg = _redact_secrets(
            f"runtime_token_refresh_failed:op={op}:session={session_name}:attempts={attempts_limit}"
            f":expired={is_expired}:remaining_s={round(remaining_final_s, 3)}"
            f":usable_floor_s={round(usable_floor_s, 3)}:{last_failure_detail}",
            extra_secrets=self._extra_secrets,
        )
        self._log(fail_msg)
        append_ledger_event(
            self.config.run_dir,
            "public_api_token_refresh_failed",
            {
                "op": op,
                "runtime_id": runtime_id,
                "session_name": session_name,
                "attempts": attempts_limit,
                "expired": is_expired,
                "remaining_s": round(remaining_final_s, 3),
                "usable_floor_s": round(usable_floor_s, 3),
                "last_error": last_failure_detail,
            },
            extra_secrets=self._extra_secrets,
        )
        raise PublicApiTokenRefreshFailedError(
            fail_msg,
            reason="runtime_token_refresh_failed",
            attempts=attempts_limit,
            token_expired=is_expired,
        )

    def _public_api_before_cli_hook(self, op: str, cmd_timeout_s: float = 0.0) -> None:
        if self._public_api_in_hook or not self._public_api_runtime_id:
            return
        self._public_api_in_hook = True
        try:
            self._ensure_public_api_registration_and_token(
                op,
                cmd_timeout_s=cmd_timeout_s,
                force_refresh=False,
                raise_on_transient=False,
            )
        finally:
            self._public_api_in_hook = False

    def _public_api_on_session_not_found_hook(self, op: str, session_name: str) -> bool:
        """SPEC §3.4: On CLI 'session not found', check GET; re-register & retry if alive, 404 -> gone."""
        runtime_id = self._public_api_runtime_id
        if not runtime_id or session_name != self._public_api_session_name:
            return False
        pub = _load_public_api_module()
        client = self._get_public_api_client()
        try:
            rt = client.get_runtime(runtime_id, allow_404=False)
        except (pub.PublicApiRuntimeGoneError, BootAbuseBlockedError):
            raise
        except Exception as exc:
            abuse_sig = None if is_non_abuse_config_403(exc) else detect_boot_abuse_signal(exc)
            if abuse_sig is not None:
                raise BootAbuseBlockedError(
                    _redact_secrets(
                        f"BLOCKED:public_api_reregister_abuse_detected:op={op}:signal={abuse_sig}:{exc}",
                        extra_secrets=self._extra_secrets,
                    ),
                    abuse_signal=abuse_sig,
                ) from exc
            self._log(
                f"public_api_reregister_transient_error:op={op}:{type(exc).__name__}:{exc}"
            )
            append_ledger_event(
                self.config.run_dir,
                "public_api_reregister_transient_error",
                {
                    "op": op,
                    "runtime_id": runtime_id,
                    "session_name": session_name,
                    "error": f"{type(exc).__name__}:{exc}",
                },
                extra_secrets=self._extra_secrets,
            )
            return False

        assert rt is not None
        self._apply_public_api_runtime_registration(
            rt,
            session_name=session_name,
            preserve_kernel_state=False,
        )
        rereg_at = self.now_fn().astimezone(timezone.utc).isoformat()
        self._log(
            f"public_api_session_reregistered_on_not_found:op={op}:runtime_id={runtime_id}"
            f":new_expire_time={rt.expire_time}"
        )
        append_ledger_event(
            self.config.run_dir,
            "public_api_session_reregistered",
            {
                "op": op,
                "reason": "cli_session_not_found",
                "runtime_id": runtime_id,
                "session_name": session_name,
                "reregistered_at_utc": rereg_at,
                "new_expire_time": rt.expire_time,
            },
            extra_secrets=self._extra_secrets,
        )
        return True

    def _log(self, msg: str) -> str:
        clean = _redact_secrets(msg, extra_secrets=self._extra_secrets)
        self.logs.append(clean)
        return clean

    def _emit_alert(
        self,
        *,
        code: str,
        message: str,
        session_name: str,
        details: Mapping[str, Any] | None = None,
        write_ledger: bool = True,
    ) -> AlertEvent:
        if str(code) == "boot_abuse_blocked":
            if self._boot_abuse_alert_emitted_this_run and self._last_boot_abuse_alert is not None:
                return self._last_boot_abuse_alert
        event = AlertEvent(
            code=str(code),
            message=_redact_secrets(message, extra_secrets=self._extra_secrets),
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            session_name=session_name,
            details=redact_structure(dict(details or {}), extra_secrets=self._extra_secrets),
        )
        self.alerts.append(event)
        if write_ledger:
            append_ledger_event(
                self.config.run_dir,
                f"alert:{code}",
                {"message": event.message, "session_name": session_name, "details": event.details},
                extra_secrets=self._extra_secrets,
            )
        if self.on_alert is not None:
            self.on_alert(event)
        if str(code) == "boot_abuse_blocked":
            self._boot_abuse_alert_emitted_this_run = True
            self._last_boot_abuse_alert = event
        return event

    @contextmanager
    def _acquire_runner_lock(self, *, operation: str, session_name: str = "") -> Iterator[Path]:
        """Acquire non-blocking exclusive `fcntl.flock` on `<runs_root>/.r33_colab_runner.lock` (F1).

        When `operation == "run"` and `sibling_runs_roots` are configured (Card #915 CR r1 F1),
        also acquires and HOLDS non-blocking exclusive `flock` on EVERY sibling's
        `.r33_colab_runner.lock` in sorted resolved-path order (deadlock-free) until `run()` exits,
        preventing concurrent sibling runs or mid-run sibling restarts from bypassing the combined cap.
        For `operation == "reconnect"`, ONLY acquires self's lock so a live burning VM is never
        abandoned due to sibling lock contention.
        """
        self_dir = Path(self.config.runs_root)
        sibling_targets: list[tuple[Path, Path]] = []
        if operation == "run" and self.config.sibling_runs_roots:
            self_exists_pre = self_dir.exists()
            self_resolved_pre = self_dir.resolve(strict=False)
            seen_siblings: list[Path] = []
            for raw_sib in self.config.sibling_runs_roots:
                sib_str = str(raw_sib or "").strip()
                if not sib_str:
                    msg = "sibling_runs_root_empty"
                    self._emit_alert(
                        code="sibling_runs_root_invalid",
                        message=msg,
                        session_name=session_name,
                        details={"operation": operation},
                        write_ledger=False,
                    )
                    raise SiblingRunsRootError(msg)
                sib_path = Path(sib_str)
                if not sib_path.exists() or not sib_path.is_dir():
                    msg = f"sibling_runs_root_missing:{sib_path}"
                    self._emit_alert(
                        code="sibling_runs_root_invalid",
                        message=msg,
                        session_name=session_name,
                        details={"operation": operation},
                        write_ledger=False,
                    )
                    raise SiblingRunsRootError(_redact_secrets(msg, extra_secrets=self._extra_secrets))
                try:
                    sib_resolved = sib_path.resolve(strict=True)
                except OSError as exc:
                    msg = f"sibling_runs_root_unresolvable:{sib_path}:{exc}"
                    self._emit_alert(
                        code="sibling_runs_root_invalid",
                        message=msg,
                        session_name=session_name,
                        details={"operation": operation},
                        write_ledger=False,
                    )
                    raise SiblingRunsRootError(_redact_secrets(msg, extra_secrets=self._extra_secrets)) from exc
                is_same_as_self = sib_resolved == self_resolved_pre
                if not is_same_as_self and self_exists_pre:
                    try:
                        is_same_as_self = os.path.samefile(self_dir, sib_path)
                    except OSError:
                        is_same_as_self = False
                if is_same_as_self:
                    msg = f"sibling_runs_root_same_as_self:{sib_path}"
                    self._emit_alert(
                        code="sibling_runs_root_invalid",
                        message=msg,
                        session_name=session_name,
                        details={"operation": operation},
                        write_ledger=False,
                    )
                    raise SiblingRunsRootError(_redact_secrets(msg, extra_secrets=self._extra_secrets))
                for prev in seen_siblings:
                    is_dup = sib_resolved == prev
                    if not is_dup:
                        try:
                            is_dup = os.path.samefile(prev, sib_resolved)
                        except OSError:
                            is_dup = False
                    if is_dup:
                        msg = f"sibling_runs_root_duplicate:{sib_path}"
                        self._emit_alert(
                            code="sibling_runs_root_invalid",
                            message=msg,
                            session_name=session_name,
                            details={"operation": operation},
                            write_ledger=False,
                        )
                        raise SiblingRunsRootError(_redact_secrets(msg, extra_secrets=self._extra_secrets))
                seen_siblings.append(sib_resolved)
                sibling_targets.append((sib_resolved, sib_path))

        self_dir.mkdir(parents=True, exist_ok=True)
        self_resolved = self_dir.resolve(strict=True)
        # Re-check samefile now that self_dir definitely exists.
        for sib_resolved, sib_path in sibling_targets:
            same_now = sib_resolved == self_resolved
            if not same_now:
                try:
                    same_now = os.path.samefile(self_resolved, sib_resolved)
                except OSError:
                    same_now = False
            if same_now:
                msg = f"sibling_runs_root_same_as_self:{sib_path}"
                self._emit_alert(
                    code="sibling_runs_root_invalid",
                    message=msg,
                    session_name=session_name,
                    details={"operation": operation},
                    write_ledger=False,
                )
                raise SiblingRunsRootError(_redact_secrets(msg, extra_secrets=self._extra_secrets))

        lock_entries: list[tuple[Path, bool, Path]] = [(self_resolved, True, self_dir)]
        for sib_resolved, sib_path in sibling_targets:
            lock_entries.append((sib_resolved, False, sib_path))
        # Sort by canonical resolved path to guarantee global lock ordering (deadlock-free).
        lock_entries.sort(key=lambda item: str(item[0]))

        self_lock_path = self_dir / RUNNER_LOCK_FILENAME
        acquired_fds: list[tuple[int, Path]] = []
        try:
            for resolved_dir, is_self, orig_dir in lock_entries:
                lock_path = (self_dir if is_self else resolved_dir) / RUNNER_LOCK_FILENAME
                if is_self:
                    fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                else:
                    try:
                        fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
                    except OSError as open_exc:
                        if lock_path.is_file():
                            try:
                                fd = os.open(str(lock_path), os.O_RDONLY)
                            except OSError as ro_exc:
                                msg = f"sibling_lock_unreadable:{orig_dir}:{ro_exc}"
                                self._emit_alert(
                                    code="sibling_lock_held",
                                    message=msg,
                                    session_name=session_name,
                                    details={"operation": operation, "lock_path": str(lock_path)},
                                    write_ledger=False,
                                )
                                raise SiblingRunsRootError(
                                    _redact_secrets(msg, extra_secrets=self._extra_secrets)
                                ) from ro_exc
                        else:
                            msg = f"sibling_lock_unwritable:{orig_dir}:{open_exc}"
                            self._emit_alert(
                                code="sibling_lock_held",
                                message=msg,
                                session_name=session_name,
                                details={"operation": operation, "lock_path": str(lock_path)},
                                write_ledger=False,
                            )
                            raise SiblingRunsRootError(
                                _redact_secrets(msg, extra_secrets=self._extra_secrets)
                            ) from open_exc
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError as exc:
                    os.close(fd)
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.EACCES) or isinstance(
                        exc, BlockingIOError
                    ):
                        if is_self:
                            msg = f"runner_lock_held:operation={operation}:lock_path={lock_path}"
                            self._emit_alert(
                                code="runner_lock_held",
                                message=msg,
                                session_name=session_name,
                                details={"operation": operation, "lock_path": str(lock_path)},
                                write_ledger=False,
                            )
                            raise RunnerBusyError(
                                _redact_secrets(msg, extra_secrets=self._extra_secrets)
                            ) from exc
                        msg = (
                            f"sibling_lock_held:operation={operation}:lock_path={lock_path}"
                            ":wait_for_sibling_run_to_finish_or_reconcile_first"
                        )
                        self._emit_alert(
                            code="sibling_lock_held",
                            message=msg,
                            session_name=session_name,
                            details={"operation": operation, "lock_path": str(lock_path)},
                            write_ledger=False,
                        )
                        raise SiblingRunsRootError(
                            _redact_secrets(msg, extra_secrets=self._extra_secrets)
                        ) from exc
                    raise
                acquired_fds.append((fd, lock_path))
                if is_self:
                    try:
                        meta = json.dumps(
                            {
                                "pid": os.getpid(),
                                "run_key": self.config.run_key,
                                "cohort_id": self.config.cohort_id,
                                "operation": operation,
                                "acquired_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                            },
                            sort_keys=True,
                        )
                        os.ftruncate(fd, 0)
                        os.lseek(fd, 0, os.SEEK_SET)
                        os.write(fd, (meta + "\n").encode("utf-8"))
                    except OSError:
                        pass
            yield self_lock_path
        finally:
            for fd, _ in reversed(acquired_fds):
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                except OSError:
                    pass
                try:
                    os.close(fd)
                except OSError:
                    pass

    def _validate_stage_binding(
        self,
        stage_items: Sequence[StageItem],
    ) -> tuple[str, dict[str, Any]]:
        """Fail-closed pre-VM stage binding check (CR r3 F2; second line of defense).

        Executed BEFORE writing `run.json`, recovering stale sessions, consuming `AuthGrant`,
        or calling `colab new`:
        1. `stage_items` MUST be non-empty (`stage_items_empty`).
        2. Any `rel_path` under `walk_forward/oof_cohorts/<X>/` MUST have `X == config.cohort_id`
           (`stage_items_cohort_mismatch`).
        3. Must contain EXACTLY ONE request item matching `run_mode` & `cohort_id`:
           - OOF: `walk_forward/oof_cohorts/<cohort_id>/oof_request.json`
           - Full-fit: `walk_forward/oof_cohorts/<cohort_id>/full_fit/*.request.json`
           Missing -> `stage_request_missing`; >1 -> `stage_request_ambiguous`.
        4. Request file MUST exist, match its staged SHA-256, parse as JSON object, and satisfy:
           - canonical SHA-256 (excluding `request_sha256`, `sort_keys=True, allow_nan=False`) == `config.request_sha256`
           - `payload["request_sha256"]` == `config.request_sha256`
           - `payload["cohort_id"]` == `config.cohort_id`
           Any mismatch -> `stage_request_mismatch`.
        5. When request specifies `prep_gcs_prefix` (or full-fit `gcs_prefix`) / `sequence_gcs_prefix`,
           every staged item with `category == "prep"` / `"sequence"` MUST fall under that prefix.
        Returns `(bound_request_rel_path, bound_request_payload)` for downstream S6 model resolution.
        """
        if not stage_items:
            raise StagingVerificationError("stage_items_empty")

        cohort_id = str(self.config.cohort_id or "").strip()
        expected_oof_req = f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json"
        expected_ff_prefix = f"walk_forward/oof_cohorts/{cohort_id}/full_fit/"
        expected_ff_legacy_paths = frozenset({
            f"walk_forward/oof_cohorts/{cohort_id}/full_fit_request.json",
            f"walk_forward/oof_cohorts/{cohort_id}/full_fit/full_fit_request.json",
        })

        normalized_items: list[tuple[str, StageItem]] = []
        matched_requests: list[tuple[str, StageItem]] = []
        matched_legacy_ff_requests: list[tuple[str, StageItem]] = []

        for item in stage_items:
            try:
                rel = normalize_outbox_rel_path(item.rel_path)
            except OutboxPathError as exc:
                raise StagingVerificationError(f"stage_item_invalid_path:{item.rel_path}:{exc}") from exc
            normalized_items.append((rel, item))

            if rel.startswith("walk_forward/oof_cohorts/"):
                parts = rel.split("/")
                if len(parts) < 4 or parts[2] != cohort_id:
                    raise StagingVerificationError(
                        f"stage_items_cohort_mismatch:item={rel}:expected_cohort={cohort_id}"
                    )

            if self.config.run_mode == "oof":
                if rel == expected_oof_req:
                    matched_requests.append((rel, item))
            elif self.config.run_mode == "full_fit":
                if rel.startswith(expected_ff_prefix):
                    leaf = rel[len(expected_ff_prefix) :]
                    if "/" not in leaf and leaf.endswith(".request.json") and len(leaf) > len(".request.json"):
                        matched_requests.append((rel, item))
                    elif rel in expected_ff_legacy_paths:
                        matched_legacy_ff_requests.append((rel, item))
                elif rel in expected_ff_legacy_paths:
                    matched_legacy_ff_requests.append((rel, item))
            else:
                raise StagingVerificationError(f"stage_request_unsupported_run_mode:{self.config.run_mode}")

        if self.config.run_mode == "full_fit" and not matched_requests and matched_legacy_ff_requests:
            matched_requests = matched_legacy_ff_requests
            matched_legacy_ff_requests = []

        if not matched_requests:
            raise StagingVerificationError(
                f"stage_request_missing:run_mode={self.config.run_mode}:cohort_id={cohort_id}"
            )
        if len(matched_requests) > 1:
            raise StagingVerificationError(
                f"stage_request_ambiguous:count={len(matched_requests)}:paths={[r for r, _ in matched_requests]}"
            )

        req_rel, req_item = matched_requests[0]
        req_path = Path(req_item.local_path)
        if not req_path.is_file():
            raise StagingVerificationError(f"stage_request_mismatch:file_missing:{req_rel}")

        actual_file_sha = sha256_file(req_path)
        declared_item_sha = str(req_item.sha256 or "").strip().lower().removeprefix("sha256:")
        if not declared_item_sha or actual_file_sha != declared_item_sha:
            raise StagingVerificationError(
                f"stage_input_sha256_mismatch:{req_rel}:actual={actual_file_sha}:expected={declared_item_sha}"
            )

        for alias_rel, alias_item in matched_legacy_ff_requests:
            alias_path = Path(alias_item.local_path)
            alias_declared = str(alias_item.sha256 or "").strip().lower().removeprefix("sha256:")
            if (
                not alias_path.is_file()
                or not alias_declared
                or alias_declared != declared_item_sha
                or sha256_file(alias_path) != actual_file_sha
            ):
                raise StagingVerificationError(
                    f"stage_request_ambiguous:conflicting_alias:{alias_rel}:primary={req_rel}"
                )

        try:
            req_payload = json.loads(req_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise StagingVerificationError(
                f"stage_request_mismatch:invalid_json:{req_rel}:{type(exc).__name__}"
            ) from exc
        if not isinstance(req_payload, dict):
            raise StagingVerificationError(f"stage_request_mismatch:not_an_object:{req_rel}")

        expected_req_sha = str(self.config.request_sha256 or "").strip().lower().removeprefix("sha256:")
        try:
            computed_req_sha = compute_canonical_request_sha256(req_payload)
        except (TypeError, ValueError) as exc:
            raise StagingVerificationError(
                f"stage_request_mismatch:non_canonical_payload:{req_rel}:{exc}"
            ) from exc
        embedded_req_sha = str(req_payload.get("request_sha256") or "").strip().lower().removeprefix("sha256:")
        embedded_cohort = str(req_payload.get("cohort_id") or "").strip()

        if not expected_req_sha or computed_req_sha != expected_req_sha:
            raise StagingVerificationError(
                f"stage_request_mismatch:canonical_sha:computed={computed_req_sha}:expected={expected_req_sha}"
            )
        if not embedded_req_sha or embedded_req_sha != expected_req_sha:
            raise StagingVerificationError(
                f"stage_request_mismatch:embedded_sha:embedded={embedded_req_sha}:expected={expected_req_sha}"
            )
        if embedded_cohort != cohort_id:
            raise StagingVerificationError(
                f"stage_request_mismatch:cohort_id:embedded={embedded_cohort!r}:expected={cohort_id!r}"
            )

        raw_prep_prefix = str(
            req_payload.get("prep_gcs_prefix")
            or (req_payload.get("gcs_prefix") if self.config.run_mode == "full_fit" else "")
            or ""
        ).strip().strip("/")
        raw_seq_prefix = str(req_payload.get("sequence_gcs_prefix") or "").strip().strip("/")

        for rel, item in normalized_items:
            cat = str(item.category or "").strip().lower()
            if cat == "prep" and raw_prep_prefix and not _path_under_prefix(rel, raw_prep_prefix):
                raise StagingVerificationError(
                    f"stage_prep_prefix_mismatch:item={rel}:expected_prefix={raw_prep_prefix}"
                )
            if cat == "sequence" and raw_seq_prefix and not _path_under_prefix(rel, raw_seq_prefix):
                raise StagingVerificationError(
                    f"stage_sequence_prefix_mismatch:item={rel}:expected_prefix={raw_seq_prefix}"
                )

        return req_rel, req_payload

    def _freeze_allowed_outbox_prefixes_from_request(
        self,
        bound_request_payload: Mapping[str, Any],
    ) -> tuple[str, tuple[str, ...], str]:
        """Derive and freeze `allowed_outbox_prefixes` from validated `req_payload` BEFORE session creation.

        Aligns C3's outbox allowlist source-of-truth 1:1 with `shim/run_job.py` (`board#781` Must-Fix-1 / Should-1):
        - Extracts `prep_prefix` from `req_payload["prep_gcs_prefix"] or req_payload["gcs_prefix"] or "universal"`.
        - Extracts `window_ids` from `req_payload.get("windows")`.
        - Fails closed with `StagingVerificationError("stage_prep_prefix_config_mismatch:...")` when an
          explicit non-default `config.prep_prefix` conflicts with `req_payload`.
        - Validates explicit `config.allowed_outbox_prefixes` or derives via `derive_allowed_outbox_prefixes_from_shim`
          so any forbidden prep prefix / invalid path raises BEFORE `create_session` (0 CU burned).
        """
        req_prep_prefix = (
            str(
                bound_request_payload.get("prep_gcs_prefix")
                or bound_request_payload.get("gcs_prefix")
                or "universal"
            )
            .strip()
            .strip("/")
            or "universal"
        )
        cfg_prep_prefix = str(self.config.prep_prefix or "universal").strip().strip("/") or "universal"
        if cfg_prep_prefix != "universal" and cfg_prep_prefix != req_prep_prefix:
            raise StagingVerificationError(
                f"stage_prep_prefix_config_mismatch:config={cfg_prep_prefix}:request={req_prep_prefix}"
            )

        req_window_ids = tuple(
            int(w["window_id"])
            for w in (bound_request_payload.get("windows") or ())
            if isinstance(w, Mapping) and "window_id" in w
        )
        effective_release_models: tuple[str, ...] | None = None
        if self.config.run_mode == "full_fit":
            req_release_models = extract_full_fit_release_models(bound_request_payload)
            cfg_release_models = (
                tuple(str(m or "").strip() for m in self.config.release_models)
                if self.config.release_models is not None
                else None
            )
            if req_release_models and cfg_release_models and cfg_release_models != req_release_models:
                raise StagingVerificationError(
                    f"stage_release_models_config_mismatch:config={list(cfg_release_models)}:request={list(req_release_models)}"
                )
            effective_release_models = req_release_models or (cfg_release_models or ())

        if self.config.allowed_outbox_prefixes is not None:
            validated: list[str] = []
            for raw_p in self.config.allowed_outbox_prefixes:
                cleaned_p = str(raw_p or "").strip()
                if not cleaned_p:
                    continue
                if cleaned_p.endswith("/"):
                    normalize_outbox_rel_path(cleaned_p.rstrip("/"))
                else:
                    normalize_outbox_rel_path(cleaned_p)
                validated.append(cleaned_p)
            frozen = tuple(validated)
        else:
            roster_repo = self.config.repo_root if has_alpha_model_roster(self.config.repo_root) else None
            frozen = derive_allowed_outbox_prefixes_from_shim(
                run_mode=self.config.run_mode,
                cohort_id=self.config.cohort_id,
                prep_prefix=req_prep_prefix,
                window_ids=req_window_ids,
                release_models=effective_release_models,
                repo_root=roster_repo,
            )

        allowlist_sha = compute_allowed_outbox_prefixes_sha256(frozen)
        self._frozen_prep_prefix = req_prep_prefix
        self._frozen_allowed_outbox_prefixes = frozen
        self._frozen_allowed_outbox_prefixes_sha256 = allowlist_sha
        return req_prep_prefix, frozen, allowlist_sha

    def _get_frozen_allowed_outbox_prefixes(self) -> tuple[str, ...]:
        """Return pre-VM frozen allowlist (falling back to config only if called outside `run`/`reconnect`)."""
        if self._frozen_allowed_outbox_prefixes is not None:
            return self._frozen_allowed_outbox_prefixes
        return self.config.resolved_allowed_outbox_prefixes

    def _resolve_required_prep_manifest_rel_path(
        self,
        bound_request_payload: Mapping[str, Any],
    ) -> str:
        raw_prep_prefix = str(
            bound_request_payload.get("prep_gcs_prefix")
            or (bound_request_payload.get("gcs_prefix") if self.config.run_mode == "full_fit" else "")
            or self.config.prep_prefix
            or "universal"
        ).strip().strip("/")
        if not raw_prep_prefix:
            raw_prep_prefix = "universal"
        if raw_prep_prefix == "prep" or raw_prep_prefix.endswith("/prep"):
            return f"{raw_prep_prefix}/manifest.json"
        return f"{raw_prep_prefix}/prep/manifest.json"

    def _verify_staged_inputs_single_source_bucket(
        self,
        stage_items: Sequence[StageItem],
        bound_request_payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Layer-1 Mac stager guard verifying ALL staged manifests match one expected GCS bucket (`#781`).

        Fail-closed BEFORE creating any Colab session:
        - Raises `StagingVerificationError` if `expected_bucket` is missing (`gcs_bucket_name=None`
          and no `gcs_bucket.name`), never silently skipping.
        - Materializes staged `*manifest*.json` items (plus required `<prep_prefix>/prep/manifest.json`)
          into a temporary verification tree and invokes `verify_staged_manifests_single_source_bucket`.
        - Never echoes any bucket name in returned receipts or raised exceptions.
        """
        expected_bucket = str(
            self.config.gcs_bucket_name
            or getattr(self._gcs_bucket, "name", None)
            or ""
        ).strip()
        if not expected_bucket:
            raise StagingVerificationError("staged_bucket_expected_bucket_missing")

        required_manifest_rel = self._resolve_required_prep_manifest_rel_path(bound_request_payload)

        with tempfile.TemporaryDirectory(prefix="r33_stage_bucket_check_") as tmp_root_str:
            tmp_root = Path(tmp_root_str).resolve()
            for item in stage_items:
                try:
                    rel = normalize_outbox_rel_path(item.rel_path)
                except OutboxPathError as exc:
                    raise StagingVerificationError(f"stage_item_invalid_path:{item.rel_path}:{exc}") from exc
                is_manifest_json = (
                    rel == required_manifest_rel
                    or (rel.lower().endswith(".json") and "manifest" in Path(rel).name.lower())
                )
                if not is_manifest_json:
                    continue
                src = Path(item.local_path)
                if not src.is_file():
                    raise StagingVerificationError(f"stage_input_missing:{rel}")
                dst = (tmp_root / rel).resolve()
                try:
                    dst.relative_to(tmp_root)
                except ValueError as exc:
                    raise StagingVerificationError("stage_bucket_validation_failed:staged_manifest_path_escape") from exc
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(src, dst)

            try:
                summary = verify_staged_manifests_single_source_bucket(
                    tmp_root,
                    expected_bucket,
                    required_manifest_rel_path=required_manifest_rel,
                )
            except (ValueError, FileNotFoundError) as exc:
                safe_detail = _redact_secrets(str(exc), extra_secrets=self._extra_secrets)
                raise StagingVerificationError(f"stage_bucket_validation_failed:{safe_detail}") from exc

        return {
            "schema_version": STAGE_BUCKET_RECEIPT_SCHEMA_VERSION,
            "manifest_count": int(summary["manifest_count"]),
            "gs_uri_count": int(summary["gs_uri_count"]),
            "single_source_bucket": bool(summary["single_source_bucket"]),
        }

    def _write_stage_bucket_receipt(self, receipt: Mapping[str, Any]) -> Path:
        """Atomically write zero-leak Layer-1 `STAGE_RECEIPT.json` under `run_dir`."""
        self.config.run_dir.mkdir(parents=True, exist_ok=True)
        receipt_path = self.config.run_dir / STAGE_BUCKET_RECEIPT_FILENAME
        sanitized = redact_structure(dict(receipt), extra_secrets=self._extra_secrets)
        tmp = receipt_path.parent / f".{receipt_path.name}.tmp"
        tmp.write_text(json.dumps(sanitized, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        tmp.replace(receipt_path)
        return receipt_path

    @property
    def _state_path(self) -> Path:
        return self.config.run_dir / "session_state.json"

    def _load_state(self) -> dict[str, Any]:
        if not self._state_path.is_file():
            return {
                "run_key": self.config.run_key,
                "stage": self.config.stage,
                "used_grant_ids": [],
                "cumulative_cu": 0.0,
                "monthly_cu": {},
                "last_session_started_at": None,
                "downloaded_files": {},
                "excluded_outbox_paths": {},
                "active_session": None,
                "pending_session": None,
                "vm_verification_status": "confirmed",
                "unconfirmed_vm": None,
            }
        doc = json.loads(self._state_path.read_text(encoding="utf-8"))
        if isinstance(doc, dict):
            doc.setdefault("monthly_cu", {})
            doc.setdefault("last_session_started_at", None)
            doc.setdefault("vm_verification_status", "confirmed")
            doc.setdefault("unconfirmed_vm", None)
        return doc

    def _save_state(self, state: Mapping[str, Any]) -> None:
        self.config.run_dir.mkdir(parents=True, exist_ok=True)
        payload = dict(state)
        payload.setdefault("stage", self.config.stage)
        payload["updated_at"] = self.now_fn().astimezone(timezone.utc).isoformat()
        sanitized = redact_structure(payload, extra_secrets=self._extra_secrets)
        tmp = self._state_path.parent / f".{self._state_path.name}.tmp"
        tmp.write_text(json.dumps(sanitized, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        tmp.replace(self._state_path)

    def _write_vm_sha256_manifest(self, downloaded_files: Mapping[str, str]) -> Path:
        """Write C5-compatible filtered `vm_sha256_manifest.json` alongside `outbox/`."""
        manifest_path = self.config.run_dir / "vm_sha256_manifest.json"
        allowed_prefixes = self._get_frozen_allowed_outbox_prefixes()
        files_obj = {
            path: {"sha256": digest, "producer_runtime": self.config.producer_runtime}
            for path, digest in sorted(downloaded_files.items())
            if should_include_outbox_path(path, allowed_prefixes=allowed_prefixes)
        }
        doc = {
            "producer_runtime": self.config.producer_runtime,
            "files": files_obj,
        }
        tmp = manifest_path.parent / f".{manifest_path.name}.tmp"
        tmp.write_text(json.dumps(doc, sort_keys=True, indent=2) + "\n", encoding="utf-8")
        tmp.replace(manifest_path)
        return manifest_path

    def _consume_grant_persisted(
        self,
        *,
        auth_grant: AuthGrant,
        state: dict[str, Any],
    ) -> str:
        grant_id = auth_grant.consume_for_session_creation(
            expected_run_key=self.config.run_key,
            expected_request_sha256=self.config.request_sha256,
        )
        used_grants: list[str] = list(state.get("used_grant_ids") or [])
        if grant_id not in used_grants:
            used_grants.append(grant_id)
        state["used_grant_ids"] = used_grants
        self._save_state(state)
        return grant_id

    @staticmethod
    def _extract_own_endpoints(session_doc: Mapping[str, Any] | None) -> tuple[str, ...]:
        """Extract normalized own recorded endpoints from an active/pending session state dict."""
        if not isinstance(session_doc, Mapping):
            return ()
        eps: list[str] = []
        raw_single = str(session_doc.get("endpoint") or "").strip()
        if raw_single:
            eps.append(raw_single)
        raw_list = session_doc.get("own_endpoints")
        if isinstance(raw_list, (list, tuple, set, frozenset)):
            for item in raw_list:
                ep = str(item or "").strip()
                if ep and ep not in eps:
                    eps.append(ep)
        return tuple(eps)

    @staticmethod
    def _partition_session_ownership(
        session_name: str,
        live_entries: Sequence[ColabSessionEntry],
        *,
        own_endpoints: Collection[str] = (),
        pre_create_snapshot: Collection[str] = (),
        own_vm_identified: bool = False,
    ) -> SessionOwnershipPartition:
        """Partition live sessions under strict Card #924 ownership (replaces post-snapshot `[?]` auto-stop).

        ONLY two categories may ever enter `own_targets` (permitted to be stopped):
        1. Named live session whose exact name equals `session_name`.
        2. Live session whose endpoint equals an endpoint recorded for this boot in `own_endpoints`.

        Unnamed `[?]` VMs not in `own_endpoints`:
        - If `own_vm_identified=True` (boot succeeded with a recorded `endpoint` in `own_endpoints`),
          any OTHER unnamed `[?]` VM cannot be ours (e.g., Wei opened Colab in a browser mid-run);
          it enters `foreign_sessions` (left untouched, alerted, never fails a completed run — F4).
        - If `own_vm_identified=False` (endpoint not recorded or `colab new` outcome uncertain) and
          the `[?]` was NOT in `pre_create_snapshot`, it enters `unconfirmed_unnamed`: NEVER stopped,
          recorded as `unconfirmed` in state and ledger, alerted, halts retries, and exits non-zero.
        All other named sessions and pre-existing `[?]` sessions in `pre_create_snapshot` enter
        `foreign_sessions` and are NEVER stopped.
        """
        own_name = str(session_name or "").strip()
        own_eps = {str(ep).strip() for ep in own_endpoints if ep and str(ep).strip()}
        pre_snap = {str(s).strip() for s in pre_create_snapshot if s and str(s).strip()}

        own_targets: list[str] = []
        unconfirmed_unnamed: list[str] = []
        foreign_sessions: list[str] = []
        seen_own: set[str] = set()
        seen_unconfirmed: set[str] = set()
        seen_foreign: set[str] = set()

        for entry in live_entries:
            ident = str(entry.identifier or "").strip()
            ep = str(entry.endpoint or "").strip() or None
            if not ident and not ep:
                continue
            is_own_named = (not entry.is_unnamed_orphan) and bool(own_name) and (ident == own_name)
            is_own_ep = (bool(ep) and ep in own_eps) or (bool(ident) and ident in own_eps)
            if is_own_named or is_own_ep:
                target = ident if is_own_named else (ep or ident)
                if target and target not in seen_own:
                    seen_own.add(target)
                    own_targets.append(target)
                continue

            if entry.is_unnamed_orphan:
                ep_key = ep or ident
                in_pre_snap = (ep_key in pre_snap) or (ident in pre_snap)
                if in_pre_snap or (own_vm_identified and bool(own_eps)):
                    if ep_key not in seen_foreign:
                        seen_foreign.add(ep_key)
                        foreign_sessions.append(ep_key)
                else:
                    if ep_key not in seen_unconfirmed:
                        seen_unconfirmed.add(ep_key)
                        unconfirmed_unnamed.append(ep_key)
            else:
                if ident not in seen_foreign:
                    seen_foreign.add(ident)
                    foreign_sessions.append(ident)

        return SessionOwnershipPartition(
            own_targets=tuple(own_targets),
            unconfirmed_unnamed=tuple(unconfirmed_unnamed),
            foreign_sessions=tuple(foreign_sessions),
        )

    @staticmethod
    def _select_own_orphan_targets(
        session_name: str,
        live_entries: Sequence[ColabSessionEntry],
        pre_create_snapshot: frozenset[str] | set[str],
        *,
        own_endpoints: Collection[str] = (),
    ) -> tuple[list[str], list[str]]:
        """Partition live sessions into strict own targets vs untouched non-own sessions (Card #924).

        Replaces the legacy Wei 12/16 AQ rule that stopped post-snapshot `[?]` VMs.
        ONLY two categories are returned as stoppable `own_targets`:
        1. Named live session whose exact name equals `session_name`.
        2. Live session whose endpoint equals an endpoint recorded in `own_endpoints` for this boot.

        ALL unnamed `[?]` VMs not in `own_endpoints` and ALL other named sessions (e.g. colab-mining
        research VMs or Wei's browser Colab tabs) are returned in the untouched second list and MUST
        NEVER be stopped.
        """
        part = R33ColabRunner._partition_session_ownership(
            session_name,
            live_entries,
            own_endpoints=own_endpoints,
            pre_create_snapshot=pre_create_snapshot,
        )
        untouched = list(part.foreign_sessions) + [
            ep for ep in part.unconfirmed_unnamed if ep not in part.foreign_sessions
        ]
        return list(part.own_targets), untouched

    def _record_unconfirmed_vm_and_raise(
        self,
        *,
        state: dict[str, Any],
        session_name: str,
        endpoints: Sequence[str],
        path: str,
        reason: str,
        own_targets_stopped: Sequence[str] = (),
        foreign_sessions_untouched: Sequence[str] = (),
        authorized_at: str = "",
        cause: BaseException | None = None,
    ) -> NoReturn:
        """Persist `unconfirmed` (未確認) state + ledger + alert, halt retries, and raise `UnconfirmedVmError`."""
        ep_list = list(dict.fromkeys(str(ep).strip() for ep in endpoints if str(ep or "").strip()))
        clean_reason = _redact_secrets(reason, extra_secrets=self._extra_secrets)
        detected_iso = self.now_fn().astimezone(timezone.utc).isoformat()
        unconfirmed_doc = {
            "status": "unconfirmed",
            "label_zh": "未確認",
            "endpoints": ep_list,
            "path": str(path),
            "reason": clean_reason,
            "session_name": session_name,
            "detected_at": detected_iso,
            "action_required": "inspect_colab_sessions_confirm_vm_ownership_then_clear_unconfirmed_vm",
        }
        msg = _redact_secrets(
            f"unconfirmed_unnamed_vm(未確認):path={path}:endpoints={ep_list}"
            f":reason={clean_reason}; unnamed [?] VM(s) left untouched — stopped background retries "
            "for human verification (check `colab sessions` and clear `unconfirmed_vm` in session_state.json; "
            "確定不是自己的，請連 `pending_session` 一起清成 `null`)",
            extra_secrets=self._extra_secrets,
        )
        with shield_termination_signals():
            state["vm_verification_status"] = "unconfirmed"
            state["unconfirmed_vm"] = unconfirmed_doc
            self._save_state(state)
            append_ledger_event(
                self.config.run_dir,
                "unconfirmed_unnamed_vm",
                {
                    "verification_status": "unconfirmed",
                    "label_zh": "未確認",
                    "unconfirmed_endpoints": ep_list,
                    "path": str(path),
                    "reason": clean_reason,
                    "session_name": session_name,
                    "own_targets_stopped": list(own_targets_stopped),
                    "foreign_sessions_untouched": list(foreign_sessions_untouched),
                },
                extra_secrets=self._extra_secrets,
            )
            self._emit_alert(
                code="unconfirmed_unnamed_vm_detected",
                message=msg,
                session_name=session_name,
                details={
                    "verification_status": "unconfirmed",
                    "label_zh": "未確認",
                    "unconfirmed_endpoints": ep_list,
                    "path": str(path),
                    "reason": clean_reason,
                    "own_targets_stopped": list(own_targets_stopped),
                    "foreign_sessions_untouched": list(foreign_sessions_untouched),
                },
                write_ledger=False,
            )
            self._log(msg)
            try:
                self.heartbeat_writer.write(
                    cohort_id=self.config.cohort_id,
                    stage="unconfirmed_vm",
                    run_key=self.config.run_key,
                    session_id=session_name,
                    authorized_at=authorized_at,
                    cu_used=float(state.get("cumulative_cu") or 0.0),
                    detail=msg[:300],
                )
            except Exception as hb_exc:
                self._log(f"unconfirmed_heartbeat_transient_error:{type(hb_exc).__name__}:{hb_exc}")

        err = UnconfirmedVmError(
            msg,
            unconfirmed_endpoints=ep_list,
            path=str(path),
            reason=clean_reason,
            session_name=session_name,
        )
        if cause is not None:
            raise err from cause
        raise err

    def _check_and_block_if_unconfirmed_state(
        self,
        state: dict[str, Any],
        *,
        session_name: str,
        path: str,
    ) -> None:
        """Refuse to retry/create any VM when this run OR another run in `runs_root` has unresolved `unconfirmed_vm` (S1/S2).

        S1: `unconfirmed_vm` is the single blocking flag — clearing `unconfirmed_vm` (setting it to
        `null` or removing it from `session_state.json`) immediately unblocks and resets
        `vm_verification_status` back to `"confirmed"`.
        S2: Also scans `<runs_root>/*/session_state.json` so switching `run_key` cannot bypass an
        unresolved `unconfirmed_vm` left by an earlier run on the same machine.
        """
        raw_unconfirmed = state.get("unconfirmed_vm")
        if not raw_unconfirmed:
            if str(state.get("vm_verification_status") or "").strip().lower() == "unconfirmed":
                state["vm_verification_status"] = "confirmed"
                self._save_state(state)
        else:
            self._raise_blocked_by_unconfirmed(
                raw_unconfirmed=raw_unconfirmed,
                blocking_run_key=self.config.run_key,
                session_name=session_name,
                path=path,
            )

        # S2: Scan other run directories under the same `runs_root` for unresolved `unconfirmed_vm`.
        runs_root = Path(self.config.runs_root)
        if runs_root.is_dir():
            for child in sorted(runs_root.iterdir()):
                if not child.is_dir() or child.name.startswith("."):
                    continue
                if child.name == self.config.run_key:
                    continue
                other_state_path = child / "session_state.json"
                if not other_state_path.is_file():
                    continue
                try:
                    other_doc = json.loads(other_state_path.read_text(encoding="utf-8"))
                except Exception:
                    continue
                if isinstance(other_doc, Mapping) and other_doc.get("unconfirmed_vm"):
                    other_key = str(other_doc.get("run_key") or child.name).strip() or child.name
                    self._raise_blocked_by_unconfirmed(
                        raw_unconfirmed=other_doc["unconfirmed_vm"],
                        blocking_run_key=other_key,
                        session_name=session_name,
                        path=path,
                    )

    def _raise_blocked_by_unconfirmed(
        self,
        *,
        raw_unconfirmed: Any,
        blocking_run_key: str,
        session_name: str,
        path: str,
    ) -> NoReturn:
        ep_list: list[str] = []
        prior_reason = "prior_unconfirmed_vm_state"
        prior_path = "unknown"
        if isinstance(raw_unconfirmed, Mapping):
            raw_eps = raw_unconfirmed.get("endpoints")
            if isinstance(raw_eps, (list, tuple)):
                ep_list = [str(ep).strip() for ep in raw_eps if str(ep or "").strip()]
            prior_reason = str(raw_unconfirmed.get("reason") or prior_reason)
            prior_path = str(raw_unconfirmed.get("path") or prior_path)
        msg = _redact_secrets(
            f"unconfirmed_vm_blocks_retry(未確認):path={path}:blocking_run_key={blocking_run_key}"
            f":prior_path={prior_path}:endpoints={ep_list}:reason={prior_reason}; "
            "refusing to start/retry VM until human confirms (`colab sessions` and clear `unconfirmed_vm`; "
            "確定不是自己的，請連 `pending_session` 一起清成 `null`)",
            extra_secrets=self._extra_secrets,
        )
        append_ledger_event(
            self.config.run_dir,
            "unconfirmed_vm_retry_blocked",
            {
                "verification_status": "unconfirmed",
                "label_zh": "未確認",
                "blocking_run_key": blocking_run_key,
                "unconfirmed_endpoints": ep_list,
                "path": str(path),
                "prior_path": prior_path,
                "reason": prior_reason,
                "session_name": session_name,
            },
            extra_secrets=self._extra_secrets,
        )
        self._emit_alert(
            code="unconfirmed_vm_blocks_retry",
            message=msg,
            session_name=session_name,
            details={
                "verification_status": "unconfirmed",
                "label_zh": "未確認",
                "blocking_run_key": blocking_run_key,
                "unconfirmed_endpoints": ep_list,
                "path": str(path),
                "prior_path": prior_path,
                "reason": prior_reason,
            },
            write_ledger=False,
        )
        self._log(msg)
        raise UnconfirmedVmError(
            msg,
            unconfirmed_endpoints=ep_list,
            path=str(path),
            reason=prior_reason,
            session_name=session_name,
        )

    @contextmanager
    def _colab_teardown_guard(self) -> Iterator[None]:
        self._in_colab_teardown_depth += 1
        try:
            yield
        finally:
            self._in_colab_teardown_depth = max(0, self._in_colab_teardown_depth - 1)

    @contextmanager
    def _colab_boot_managed_guard(self) -> Iterator[None]:
        self._in_colab_boot_managed_depth += 1
        try:
            yield
        finally:
            self._in_colab_boot_managed_depth = max(0, self._in_colab_boot_managed_depth - 1)

    def _invoke_colab_call(
        self,
        *,
        op: str,
        backend: str,
        fn: Callable[..., Any],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        session_name: str = "",
    ) -> Any:
        """SA Ruling #2 (Card #1040 CR r3): Single lowest-layer 403/abuse interceptor for EVERY Colab call.

        All `ColabTransport` and `ColabPublicApiClient` calls pass through here:
        - Respects non-abuse GCP config 403 exemption (`is_non_abuse_config_403`).
        - Inspects BOTH raised exceptions (including `TimeoutExpired` stdout/stderr) AND
          `exec_script` / `exec_with_heartbeat_watchdog` return values REGARDLESS of `timed_out`.
        - NEVER inspects remote job logs (`setup_venv.log` / `error_tail`).
        - On real 403/abuse, immediately persists EXACTLY 1 `global_block`, emits EXACTLY 1 alert
          (deduplicated per run), and raises `BootAbuseBlockedError` so NO caller can swallow or retry.
        """
        if self._in_colab_teardown_depth > 0 or self._in_colab_boot_managed_depth > 0:
            return fn(*args, **kwargs)

        eff_session = str(session_name or self._public_api_session_name or "")
        try:
            result = fn(*args, **kwargs)
        except BootAbuseBlockedError as existing_block:
            sig = existing_block.abuse_signal or extract_abuse_signal(existing_block) or "http_403"
            self._record_global_block_or_alert(
                abuse_signal=sig,
                reason=str(existing_block),
                session_name=eff_session,
                backend=backend,
                phase=str(getattr(existing_block, "_abuse_phase", None) or op),
                exc=existing_block,
            )
            setattr(existing_block, "_block_already_recorded", True)
            raise
        except Exception as exc:
            if not is_non_abuse_config_403(exc):
                sig = detect_boot_abuse_signal(exc)
                if sig is not None:
                    persisted, p_err = self._record_global_block_or_alert(
                        abuse_signal=sig,
                        reason=f"{op}:{type(exc).__name__}:{exc}",
                        session_name=eff_session,
                        backend=backend,
                        phase=op,
                        exc=exc,
                    )
                    red_detail = _redact_secrets(
                        f"{type(exc).__name__}:{exc}", extra_secrets=self._extra_secrets
                    )[-300:]
                    block_err = BootAbuseBlockedError(
                        _redact_secrets(
                            f"BLOCKED:{op}_abuse:signal={sig}:{red_detail}"
                            + (f":封鎖沒有記到:{p_err}" if not persisted else ""),
                            extra_secrets=self._extra_secrets,
                        ),
                        abuse_signal=sig,
                    )
                    setattr(block_err, "_abuse_phase", op)
                    setattr(block_err, "_block_already_recorded", True)
                    raise block_err from exc
            raise

        # Also inspect non-exception command results (`exec_script` / `exec_with_heartbeat_watchdog`),
        # REGARDLESS of `timed_out` (CR r3 Must-Fix 1: timeout + 403 must stop on attempt 1!).
        raw_out: str | None = None
        if op == "exec_script" and isinstance(result, tuple) and len(result) == 4:
            rc, timed_out, out, err = result
            if timed_out or rc != 0:
                raw_out = f"{err or ''}\n{out or ''}"
        elif op == "exec_with_heartbeat_watchdog" and result is not None:
            if getattr(result, "timed_out", False) or getattr(result, "returncode", 0) != 0:
                raw_out = f"{getattr(result, 'stderr', '') or ''}\n{getattr(result, 'stdout', '') or ''}"

        if raw_out is not None and not is_non_abuse_config_403(raw_out):
            sig = detect_raw_cli_abuse_signal(raw_out)
            if sig is not None:
                persisted, p_err = self._record_global_block_or_alert(
                    abuse_signal=sig,
                    reason=raw_out,
                    session_name=eff_session,
                    backend=backend,
                    phase=op,
                )
                red_detail = _redact_secrets(raw_out, extra_secrets=self._extra_secrets)[-300:]
                block_err = BootAbuseBlockedError(
                    _redact_secrets(
                        f"BLOCKED:{op}_abuse:signal={sig}:{red_detail}"
                        + (f":封鎖沒有記到:{p_err}" if not persisted else ""),
                        extra_secrets=self._extra_secrets,
                    ),
                    abuse_signal=sig,
                )
                setattr(block_err, "_abuse_phase", op)
                setattr(block_err, "_block_already_recorded", True)
                raise block_err
        return result

    def _record_global_block_or_alert(
        self,
        *,
        abuse_signal: str,
        reason: str,
        session_name: str,
        backend: str | None = None,
        attempt_id: str | None = None,
        phase: str = "",
        exc: BaseException | None = None,
    ) -> tuple[bool, str | None]:
        """CR r3 F2 / Card #986 Item 5 / SA Ruling #2: Persist EXACTLY ONE compact redacted `global_block` & emit EXACTLY ONE alert per run; NEVER swallow write errors!

        If persisting `global_block` fails, emits a loud `boot_ledger_block_persist_failed` alert
        explicitly stating 「封鎖沒有記到」 and returns `(False, redacted_error)`.
        """
        if self._global_block_outcome_this_run is not None:
            return self._global_block_outcome_this_run
        boot_ledger_path = resolve_boot_attempts_ledger_path(self.config.boot_attempts_ledger)
        boot_card_label = str(self.config.boot_card_id or self.config.run_key or "702")
        eff_transport = str(backend or self.config.boot_backend or "cli")
        safe_reason = format_global_block_reason(
            phase or eff_transport,
            abuse_signal,
            exc if exc is not None else reason,
            extra_secrets=self._extra_secrets,
            api_base=(self.config.public_api_base if eff_transport == "public_api" else None),
            max_chars=280,
        )
        try:
            record_boot_abuse_block(
                boot_ledger_path,
                now_utc=self.now_fn().astimezone(timezone.utc),
                card_id=boot_card_label,
                run_key=self.config.run_key,
                accelerator=self.config.gpu_type,
                transport=eff_transport,
                abuse_signal=abuse_signal,
                reason=safe_reason,
                attempt_id=attempt_id,
            )
        except Exception as write_exc:
            persist_err = _redact_secrets(
                f"{type(write_exc).__name__}:{write_exc}",
                extra_secrets=self._extra_secrets,
            )
            loud_msg = (
                f"BLOCKED:封鎖沒有記到 (boot_ledger_block_persist_failed)"
                f":phase={phase or 'unknown'}:signal={abuse_signal}"
                f":ledger={boot_ledger_path}:write_error={persist_err}"
            )
            self._log(loud_msg)
            self._emit_alert(
                code="boot_ledger_block_persist_failed",
                message=loud_msg,
                session_name=session_name,
                details={
                    "block_persisted": False,
                    "phase": phase,
                    "abuse_signal": abuse_signal,
                    "ledger_path": str(boot_ledger_path),
                    "write_error": persist_err,
                },
            )
            self._global_block_outcome_this_run = (False, persist_err)
            return False, persist_err

        self._emit_alert(
            code="boot_abuse_blocked",
            message=_redact_secrets(
                f"BLOCKED:global_block_recorded:phase={phase or 'unknown'}:signal={abuse_signal}:{safe_reason}",
                extra_secrets=self._extra_secrets,
            ),
            session_name=session_name,
            details={
                "block_persisted": True,
                "phase": phase,
                "abuse_signal": abuse_signal,
                "ledger_path": str(boot_ledger_path),
            },
        )
        self._global_block_outcome_this_run = (True, None)
        return True, None

    def _raise_if_colab_transport_abuse(
        self,
        *,
        exc: BaseException | None = None,
        raw_output: str | None = None,
        session_name: str,
        phase: str,
    ) -> None:
        """SA Ruling #1 (Card #1040 CR r2): Unified 403/abuse gate for EVERY Colab-contacting step.

        Inspects ONLY the `colab` CLI / transport exception or raw `colab` CLI stderr/stdout.
        NEVER pass remote job logs (`setup_venv.log`, `error_tail`, training logs) here, as pip/PyPI
        HTTP 403 errors must NEVER trigger a Colab `global_block`.

        When a real Colab 403/abuse signal is detected (excluding non-abuse GCP config 403s),
        immediately raises `BootAbuseBlockedError` on attempt 1 so the enclosing `finally:` stops
        the VM first and persists EXACTLY ONE `global_block` entry.
        """
        if isinstance(exc, BootAbuseBlockedError):
            raise exc
        sig: str | None = None
        detail_src = ""
        if exc is not None:
            if is_non_abuse_config_403(exc):
                return
            sig = extract_abuse_signal(exc)
            detail_src = f"{type(exc).__name__}:{exc}"
        elif raw_output is not None:
            if is_non_abuse_config_403(raw_output):
                return
            sig = detect_raw_cli_abuse_signal(raw_output)
            detail_src = str(raw_output)
        if sig is None:
            return
        red_detail = _redact_secrets(detail_src, extra_secrets=self._extra_secrets)[-300:]
        block_err = BootAbuseBlockedError(
            _redact_secrets(
                f"BLOCKED:{phase}_abuse:signal={sig}:{red_detail}",
                extra_secrets=self._extra_secrets,
            ),
            abuse_signal=sig,
        )
        setattr(block_err, "_abuse_phase", str(phase or "transport"))
        if exc is not None:
            raise block_err from exc
        raise block_err

    def _transport_monotonic(self) -> float:
        """Read the same monotonic clock used by `self.transport` for post-connect window checks."""
        fn = getattr(self.transport, "monotonic_fn", None)
        if callable(fn):
            return float(fn())
        return float(self.monotonic_fn())

    def _is_within_post_connect_window(
        self,
        session_name: str,
        *,
        at_mono: float | None = None,
    ) -> bool:
        """Check whether `at_mono` (command start time) is within the post-connect 60s retry window."""
        checker = getattr(self.transport, "is_within_post_connect_window", None)
        if not callable(checker):
            return False
        if at_mono is None:
            return bool(checker(session_name))
        try:
            return bool(checker(session_name, at_mono=at_mono))
        except TypeError:
            return bool(checker(session_name))

    def _post_connect_retry_params(self) -> tuple[int, float]:
        max_retries = max(
            1,
            int(getattr(self.transport, "post_connect_max_retries", POST_CONNECT_MAX_RETRIES)),
        )
        delay_s = max(
            0.0,
            float(getattr(self.transport, "post_connect_retry_delay_s", POST_CONNECT_RETRY_DELAY_S)),
        )
        return max_retries, delay_s

    def _is_transient_exec_exception(self, exc: BaseException) -> bool:
        if extract_abuse_signal(exc) is not None:
            return False
        if isinstance(exc, (subprocess.TimeoutExpired, TimeoutError)):
            return True
        return _is_transient_connect_or_timeout_error(str(exc))

    def _exec_script_supports_post_connect_kwarg(self) -> bool:
        try:
            raw_transport = getattr(self.transport, "_inner", self.transport)
            sig = inspect.signature(raw_transport.exec_script)
        except (TypeError, ValueError):
            return False
        for param in sig.parameters.values():
            if param.name == "retry_within_post_connect_window" or param.kind == inspect.Parameter.VAR_KEYWORD:
                return True
        return False

    def _exec_script_call(
        self,
        session_name: str,
        script_path: Path,
        *,
        timeout: float,
        retry_within_post_connect_window: bool = False,
    ) -> tuple[tuple[int | None, bool, str, str], bool]:
        """Invoke `transport.exec_script`, passing `retry_within_post_connect_window` when supported.

        Returns `((rc, timed_out, out, err), transport_handled_post_connect_retry)`.
        """
        if retry_within_post_connect_window and self._exec_script_supports_post_connect_kwarg():
            return (
                self.transport.exec_script(
                    session_name,
                    script_path,
                    timeout=timeout,
                    retry_within_post_connect_window=True,
                ),
                True,
            )
        return (
            self.transport.exec_script(session_name, script_path, timeout=timeout),
            False,
        )

    def _find_active_public_api_vms_in_roots(self) -> list[dict[str, Any]]:
        """CR r3 F4: Scan `runs_root` + `sibling_runs_roots` for ANY active/unclosed Public API VM."""
        wd_filename = "public_api_watchdog.json"
        roots_to_scan: list[Path] = []
        seen_resolved: set[str] = set()
        for candidate in (Path(self.config.runs_root), *(Path(p) for p in self.config.sibling_runs_roots)):
            try:
                key = str(candidate.resolve())
            except OSError:
                key = str(candidate)
            if key in seen_resolved:
                continue
            seen_resolved.add(key)
            roots_to_scan.append(candidate)

        findings: list[dict[str, Any]] = []
        for root in roots_to_scan:
            if not root.is_dir():
                continue
            try:
                children = sorted(root.iterdir())
            except OSError as exc:
                findings.append({"root": str(root), "reason": f"runs_root_unreadable:{type(exc).__name__}"})
                continue
            for child in children:
                if not child.is_dir():
                    continue
                wd_path = child / wd_filename
                if wd_path.exists():
                    try:
                        wd_doc = json.loads(wd_path.read_text(encoding="utf-8"))
                    except Exception as exc:
                        findings.append(
                            {
                                "run_key": child.name,
                                "reason": f"public_api_watchdog_unreadable:{type(exc).__name__}",
                            }
                        )
                        continue
                    if isinstance(wd_doc, Mapping):
                        is_done = bool(wd_doc.get("disarmed") is True) or str(
                            wd_doc.get("status") or ""
                        ) in ("disarmed", "triggered_deleted")
                        if not is_done:
                            findings.append(
                                {
                                    "run_key": child.name,
                                    "reason": "public_api_watchdog_armed",
                                    "runtime_id": str(wd_doc.get("runtime_id") or ""),
                                    "status": str(wd_doc.get("status") or ""),
                                }
                            )
                st_path = child / "session_state.json"
                if st_path.exists():
                    try:
                        st_doc = json.loads(st_path.read_text(encoding="utf-8"))
                    except Exception as exc:
                        findings.append(
                            {
                                "run_key": child.name,
                                "reason": f"session_state_unreadable:{type(exc).__name__}",
                            }
                        )
                        continue
                    if isinstance(st_doc, Mapping):
                        for field_name in ("active_session", "pending_session"):
                            sess = st_doc.get(field_name)
                            if isinstance(sess, Mapping) and str(sess.get("boot_backend") or "") == "public_api":
                                findings.append(
                                    {
                                        "run_key": child.name,
                                        "reason": f"{field_name}_public_api",
                                        "runtime_id": str(sess.get("runtime_id") or sess.get("endpoint") or ""),
                                    }
                                )
        return findings

    def _check_and_block_if_active_public_api_vm_present(self, *, session_name: str = "") -> None:
        """CR r3/r4.1 F4: Refuse legacy `cli` mode BEFORE calling `colab sessions` if ANY Public API VM
        is active/unclosed either in local `runs_root`/`sibling_runs_roots` OR in the shared
        `boot_attempts.jsonl` ledger (including machines opened by other cards such as `#942`)!
        """
        if self.config.boot_backend != "cli":
            return
        findings = self._find_active_public_api_vms_in_roots()
        boot_ledger_path = resolve_boot_attempts_ledger_path(self.config.boot_attempts_ledger)
        shared_active = _find_active_public_api_machines_in_shared_ledger(
            boot_ledger_path,
            now_utc=self.now_fn().astimezone(timezone.utc),
        )
        for item in shared_active:
            card_id = str(item.get("card_id") or "unknown")
            mk = str(item.get("machine_key") or item.get("runtime_id") or item.get("attempt_id") or "")
            findings.append(
                {
                    "run_key": f"card_id={card_id}",
                    "card_id": card_id,
                    "reason": "shared_boot_ledger_active_public_api_machine",
                    "runtime_id": mk,
                    "machine_key": str(item.get("machine_key") or ""),
                    "accelerator": str(item.get("accelerator") or ""),
                }
            )
        if not findings:
            return
        summary = ", ".join(
            f"{f.get('run_key') or f.get('root')}:{f.get('reason')}:{f.get('runtime_id', '')}"
            for f in findings
        )
        msg = (
            f"cli_mode_blocked_active_public_api_vm_present:{summary}"
            ":refusing_legacy_colab_sessions_without_public_api_flag"
        )
        self._emit_alert(
            code="cli_blocked_by_active_public_api_vm",
            message=_redact_secrets(msg, extra_secrets=self._extra_secrets),
            session_name=session_name,
            details={"findings": findings},
        )
        raise RunnerError(_redact_secrets(msg, extra_secrets=self._extra_secrets))

    def _stop_and_verify_public_api_gone(
        self,
        session_name: str,
        *,
        runtime_id: str,
        watchdog_state_path: Path | None = None,
    ) -> VerifiedStopResult:
        """SPEC §3.7: Stop Public API VM via `DELETE`, then verify ALL THREE conditions before unregistering:

        1. `GET /v1beta/runtimes/{runtime_id}` returns explicit HTTP 404 (`PublicApiRuntimeGoneError`).
        2. `GET /v1beta/runtimes` (API list) does NOT contain `runtime_id`.
        3. `colab usage` returns readable `Active assignments == 0`.
        Retries with backoff and emits an alert if ANY condition fails (NEVER reports success,
        NEVER removes local `sessions.json` entry, NEVER disarms watchdog unless all 3 pass!).
        """
        max_attempts = max(1, int(self.config.stop_max_attempts))
        backoff_sched = tuple(self.config.stop_retry_backoff_s or (1.0, 2.0, 4.0))
        pub = _load_public_api_module()
        wd = _load_watchdog_module()
        # Best-effort only: a settings.json lock/permission/disk error must NEVER prevent the DELETE below.
        try:
            self._repair_public_api_cli_settings_if_needed(
                phase="public_api_teardown",
                session_name=session_name,
            )
        except Exception as repair_exc:
            self._log(
                f"public_api_cli_settings_repair_skipped:phase=public_api_teardown:{type(repair_exc).__name__}"
            )
        client = self._get_public_api_client()
        own_name = str(session_name or "").strip()
        clean_rt_id = str(runtime_id or "").strip()
        rt_full_name = f"runtimes/{clean_rt_id}" if clean_rt_id and not clean_rt_id.startswith("runtimes/") else clean_rt_id
        rt_short_id = rt_full_name.removeprefix("runtimes/")

        stopped_targets: list[str] = []
        stop_errors: dict[str, str] = {}
        last_usage: ColabUsageSnapshot | None = None
        last_aa: int | None = None
        last_get_404 = False
        last_list_absent = False
        last_usage_zero = False
        last_own_alive: tuple[str, ...] = ()
        last_foreign: tuple[str, ...] = ()
        last_reason: str | None = None
        teardown_abuse_signal: str | None = None
        teardown_abuse_detail: str = ""
        teardown_abuse_exc: BaseException | None = None
        teardown_abuse_step: str = "teardown_public_api"
        teardown_non_abuse_config_403: str | None = None

        def _capture_teardown_abuse(exc_obj: BaseException, step: str) -> None:
            nonlocal teardown_abuse_signal, teardown_abuse_detail, teardown_abuse_exc, teardown_abuse_step
            nonlocal teardown_non_abuse_config_403
            sig = detect_boot_abuse_signal(exc_obj)
            if sig is None:
                return
            # Card #992 / #971: Do NOT trigger `global_block` on non-abuse config 403s
            # (e.g. missing quota project / SERVICE_DISABLED); real abuse 403s (RESOURCE_EXHAUSTED,
            # PERMISSION_DENIED, ACCOUNT_SUSPENDED, suspected abusive activity, generic 403) ALWAYS trip!
            if is_non_abuse_config_403(exc_obj):
                if teardown_non_abuse_config_403 is None:
                    teardown_non_abuse_config_403 = format_global_block_reason(
                        f"teardown_config_{step}",
                        sig,
                        exc_obj,
                        extra_secrets=self._extra_secrets,
                        api_base=self.config.public_api_base,
                    )
                    self._log(
                        f"public_api_teardown_config_403_not_abuse:step={step}:{teardown_non_abuse_config_403}"
                    )
                return
            if teardown_abuse_signal is None:
                teardown_abuse_signal = sig
                teardown_abuse_exc = exc_obj
                teardown_abuse_step = f"teardown_{step}"
                teardown_abuse_detail = f"{step}:{type(exc_obj).__name__}:{exc_obj}"

        with shield_termination_signals(), self._colab_teardown_guard():
            for attempt in range(1, max_attempts + 1):
                delete_ok = False
                try:
                    client.delete_runtime(rt_short_id)
                    delete_ok = True
                    if rt_short_id not in stopped_targets:
                        stopped_targets.append(rt_short_id)
                    stop_errors.pop(rt_short_id, None)
                except Exception as del_exc:
                    _capture_teardown_abuse(del_exc, "delete_runtime")
                    err_s = _redact_secrets(
                        f"public_api_delete_failed:{type(del_exc).__name__}:{del_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                    stop_errors[rt_short_id] = err_s
                    last_reason = err_s
                    self._log(f"public_api_delete_attempt_failed:attempt={attempt}:{err_s}")

                # Verification 1: GET /v1beta/runtimes/{id} MUST return explicit 404.
                get_is_404 = False
                get_err: str | None = None
                try:
                    rt_alive = client.get_runtime(rt_short_id, allow_404=False)
                    if rt_alive is not None:
                        get_err = f"public_api_runtime_still_exists_after_delete:{rt_short_id}"
                except pub.PublicApiRuntimeGoneError:
                    get_is_404 = True
                except Exception as g_exc:
                    _capture_teardown_abuse(g_exc, "get_runtime_verify")
                    get_err = _redact_secrets(
                        f"public_api_get_verify_failed:{type(g_exc).__name__}:{g_exc}",
                        extra_secrets=self._extra_secrets,
                    )

                # Verification 2: GET /v1beta/runtimes (own API client with x-goog-user-project)
                # MUST NOT contain our runtime; any OTHER runtime is a peer/foreign VM (untouched!).
                list_ok = False
                list_absent = False
                list_err: str | None = None
                peer_runtimes: list[str] = []
                try:
                    live_runtimes = client.list_runtimes()
                    list_ok = True
                    still_listed = False
                    for r in live_runtimes:
                        if not isinstance(r, Mapping):
                            continue
                        ep = str(
                            r.get("endpoint") or str(r.get("name") or "").removeprefix("runtimes/")
                        ).strip()
                        r_name = str(r.get("name") or "").strip()
                        if ep == rt_short_id or r_name == rt_full_name:
                            still_listed = True
                        elif ep and ep not in peer_runtimes:
                            peer_runtimes.append(ep)
                    list_absent = not still_listed
                    last_foreign = tuple(peer_runtimes)
                    if still_listed:
                        list_err = f"public_api_runtime_still_in_list:{rt_short_id}"
                except Exception as l_exc:
                    _capture_teardown_abuse(l_exc, "list_runtimes_verify")
                    list_err = _redact_secrets(
                        f"public_api_list_verify_failed:{type(l_exc).__name__}:{l_exc}",
                        extra_secrets=self._extra_secrets,
                    )

                # Verification 3: `colab usage` Active assignments MUST be 0 (or <= len(peer_runtimes)
                # when our API `list_runtimes()` explicitly accounts for untouched peer VMs).
                usage_ok = False
                usage_zero = False
                usage_err: str | None = None
                try:
                    usage_snap = self.transport.query_usage()
                    last_usage = usage_snap
                    last_aa = usage_snap.active_assignments
                    if last_aa is not None:
                        usage_ok = True
                        expected_max_aa = len(peer_runtimes) if (list_ok and list_absent) else 0
                        if int(last_aa) <= expected_max_aa:
                            usage_zero = True
                        else:
                            usage_err = f"usage_active_assignments_nonzero:{last_aa}"
                    else:
                        usage_err = "usage_active_assignments_missing"
                except Exception as u_exc:
                    _capture_teardown_abuse(u_exc, "usage_verify")
                    usage_err = _redact_secrets(
                        f"public_api_usage_verify_failed:{type(u_exc).__name__}:{u_exc}",
                        extra_secrets=self._extra_secrets,
                    )

                last_get_404 = get_is_404
                last_list_absent = list_ok and list_absent
                last_usage_zero = usage_ok and usage_zero
                last_own_alive = (rt_short_id,) if (not get_is_404 or (list_ok and not list_absent)) else ()

                if delete_ok and get_is_404 and list_ok and list_absent and usage_ok and usage_zero:
                    # SPEC §3.7: ONLY remove local registration after ALL THREE checks pass!
                    if own_name:
                        try:
                            pub.unregister_cli_store_session(
                                own_name,
                                expected_endpoint=rt_short_id,
                                sessions_store_path=self._public_api_sessions_store_path(),
                            )
                        except Exception as unreg_exc:
                            self._log(
                                f"public_api_unregister_warning:{own_name}:{type(unreg_exc).__name__}:{unreg_exc}"
                            )
                    wd_path = watchdog_state_path or self._public_api_watchdog_state_path
                    if wd_path is not None:
                        wd.disarm_watchdog_state(
                            wd_path,
                            reason="verified_public_api_delete",
                            unload_with_launchctl=(
                                sys.platform == "darwin"
                                and bool(self.config.public_api_watchdog_launchd)
                            ),
                        )
                    # Card #942 r2.1 unified ledger: record `machine_stopped` on confirmed teardown
                    # (closes active GPU slot & unblocks subsequent runs / legacy cli / settle!).
                    try:
                        stop_ledger_p = resolve_boot_attempts_ledger_path(self.config.boot_attempts_ledger)
                        if stop_ledger_p.is_file():
                            record_machine_stopped(
                                stop_ledger_p,
                                attempt_id=str(self._public_api_attempt_id or f"stop-{rt_short_id}"),
                                runtime_id=rt_short_id,
                                reason="stopped",
                                card_id=str(self.config.boot_card_id or self.config.run_key or "702"),
                                accelerator=self.config.gpu_type,
                                transport="public_api",
                                now_utc=self.now_fn().astimezone(timezone.utc),
                            )
                    except Exception as stop_ledger_exc:
                        self._log(
                            f"public_api_machine_stopped_ledger_warning:{type(stop_ledger_exc).__name__}:{stop_ledger_exc}"
                        )
                    append_ledger_event(
                        self.config.run_dir,
                        "public_api_runtime_deleted_verified",
                        {
                            "runtime_id": rt_short_id,
                            "session_name": own_name,
                            "attempts": attempt,
                            "get_404": True,
                            "api_list_absent": True,
                            "usage_active_assignments": 0,
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    if teardown_non_abuse_config_403 is not None and teardown_abuse_signal is None:
                        self._emit_alert(
                            code="public_api_teardown_config_403_not_abuse",
                            message=teardown_non_abuse_config_403,
                            session_name=own_name,
                            details={
                                "runtime_id": rt_short_id,
                                "global_block_written": False,
                            },
                        )
                    if teardown_abuse_signal is not None:
                        self._record_global_block_or_alert(
                            abuse_signal=teardown_abuse_signal,
                            reason=teardown_abuse_detail,
                            session_name=own_name,
                            backend="public_api",
                            phase=teardown_abuse_step,
                            exc=teardown_abuse_exc,
                        )
                    return VerifiedStopResult(
                        verified=True,
                        own_targets_stopped=tuple(stopped_targets),
                        own_still_alive=(),
                        foreign_sessions=last_foreign,
                        unconfirmed_unnamed=(),
                        usage=last_usage,
                        active_assignments=(int(last_aa) if last_aa is not None else 0),
                        sessions_ok=True,
                        usage_ok=True,
                        stop_errors={},
                        failure_reason=None,
                        attempts=attempt,
                    )

                step_reasons = [r for r in (get_err, list_err, usage_err) if r]
                if not delete_ok and rt_short_id in stop_errors:
                    step_reasons.insert(0, stop_errors[rt_short_id])
                last_reason = ";".join(step_reasons) or "public_api_delete_verification_failed"
                self._log(
                    f"public_api_delete_verify_incomplete:attempt={attempt}/{max_attempts}:{last_reason}"
                )
                if attempt < max_attempts:
                    delay = float(backoff_sched[min(attempt - 1, len(backoff_sched) - 1)])
                    if delay > 0.0:
                        self.sleep_fn(delay)

        if teardown_non_abuse_config_403 is not None and teardown_abuse_signal is None:
            self._emit_alert(
                code="public_api_teardown_config_403_not_abuse",
                message=teardown_non_abuse_config_403,
                session_name=own_name,
                details={
                    "runtime_id": rt_short_id,
                    "global_block_written": False,
                },
            )
        if teardown_abuse_signal is not None:
            self._record_global_block_or_alert(
                abuse_signal=teardown_abuse_signal,
                reason=teardown_abuse_detail,
                session_name=own_name,
                backend="public_api",
                phase=teardown_abuse_step,
                exc=teardown_abuse_exc,
            )

        failure_reason = last_reason or "public_api_delete_verification_failed"
        self._emit_alert(
            code="public_api_delete_verification_failed",
            message=(
                f"public_api_vm_not_confirmed_deleted:{rt_short_id}"
                f":get_404={last_get_404}:list_absent={last_list_absent}"
                f":usage_zero={last_usage_zero}:reason={failure_reason}"
            ),
            session_name=own_name,
            details={
                "runtime_id": rt_short_id,
                "attempts": max_attempts,
                "get_404": last_get_404,
                "list_absent": last_list_absent,
                "usage_zero": last_usage_zero,
                "active_assignments": last_aa,
                "failure_reason": failure_reason,
            },
        )
        return VerifiedStopResult(
            verified=False,
            own_targets_stopped=tuple(stopped_targets),
            own_still_alive=last_own_alive,
            foreign_sessions=last_foreign,
            unconfirmed_unnamed=(),
            usage=last_usage,
            active_assignments=last_aa,
            sessions_ok=(last_get_404 and last_list_absent),
            usage_ok=last_usage_zero,
            stop_errors=dict(stop_errors),
            failure_reason=failure_reason,
            attempts=max_attempts,
        )

    def _stop_and_verify_own_gone(
        self,
        session_name: str,
        *,
        own_endpoints: Collection[str] = (),
        pre_create_snapshot: Collection[str] = (),
        own_vm_identified: bool = False,
        ignore_not_found: bool = False,
        issue_initial_name_stop: bool = True,
        require_usage_verification: bool = True,
        initial_stop_error: str | None = None,
        initial_stopped_targets: Sequence[str] = (),
        public_api_runtime_id: str | None = None,
        watchdog_state_path: Path | None = None,
    ) -> VerifiedStopResult:
        """Unified signal-shielded stop & verification helper shared by ALL 3 paths (Card #924 F3).

        Never treats `colab sessions` errors/timeouts, unresolved `colab stop` failures, or
        (when `require_usage_verification=True`) unreadable `colab usage` / unaccounted
        `Active assignments` as "stopped". Retries `colab stop` up to `config.stop_max_attempts`
        with backoff before failing closed.
        """
        resolved_pub_rt = (
            str(public_api_runtime_id or "").strip()
            or (
                self._public_api_runtime_id
                if self.config.boot_backend == "public_api"
                else None
            )
            or (
                next((str(ep).strip() for ep in own_endpoints if ep and str(ep).strip()), None)
                if self.config.boot_backend == "public_api"
                else None
            )
        )
        if resolved_pub_rt:
            return self._stop_and_verify_public_api_gone(
                session_name,
                runtime_id=resolved_pub_rt,
                watchdog_state_path=watchdog_state_path,
            )
        max_attempts = max(1, int(self.config.stop_max_attempts))
        backoff_sched = tuple(self.config.stop_retry_backoff_s or (1.0, 2.0, 4.0))
        own_name = str(session_name or "").strip()
        own_eps = tuple(dict.fromkeys(str(ep).strip() for ep in own_endpoints if ep and str(ep).strip()))

        stopped_targets: list[str] = list(
            dict.fromkeys(str(t).strip() for t in initial_stopped_targets if str(t or "").strip())
        )
        stop_errors: dict[str, str] = {}
        if initial_stop_error and own_name:
            stop_errors[own_name] = str(initial_stop_error)

        last_own_alive: tuple[str, ...] = ()
        last_foreign: tuple[str, ...] = ()
        last_unconfirmed: tuple[str, ...] = ()
        last_usage: ColabUsageSnapshot | None = None
        last_active_assignments: int | None = None
        last_sessions_ok = False
        last_usage_ok = False
        last_sessions_err: str | None = None
        last_usage_err: str | None = None
        teardown_abuse_signal: str | None = None
        teardown_abuse_detail: str = ""

        def _latch_teardown_abuse(exc_obj: BaseException, step: str) -> None:
            nonlocal teardown_abuse_signal, teardown_abuse_detail
            sig = detect_boot_abuse_signal(exc_obj)
            if sig is not None and teardown_abuse_signal is None:
                teardown_abuse_signal = sig
                teardown_abuse_detail = f"cli_teardown_{step}:{type(exc_obj).__name__}:{exc_obj}"

        def _flush_teardown_abuse_block() -> tuple[bool, str | None]:
            if teardown_abuse_signal is None:
                return True, None
            return self._record_global_block_or_alert(
                abuse_signal=teardown_abuse_signal,
                reason=teardown_abuse_detail,
                session_name=own_name,
                backend="cli",
                phase="cli_teardown",
            )

        def _try_stop(target: str, *, allow_not_found: bool) -> bool:
            try:
                self.transport.stop_session(target, ignore_not_found=allow_not_found)
                if target not in stopped_targets:
                    stopped_targets.append(target)
                stop_errors.pop(target, None)
                return True
            except Exception as exc:
                _latch_teardown_abuse(exc, f"stop_{target}")
                stop_errors[target] = _redact_secrets(
                    f"{type(exc).__name__}:{exc}", extra_secrets=self._extra_secrets
                )
                self._log(f"verified_stop_failed:{target}:{stop_errors[target]}")
                return False

        with shield_termination_signals(), self._colab_teardown_guard():
            for attempt in range(1, max_attempts + 1):
                stopped_this_attempt: set[str] = set()
                if own_name and (
                    (attempt == 1 and issue_initial_name_stop)
                    or (own_name in stop_errors)
                    or (own_name in last_own_alive)
                ):
                    stopped_this_attempt.add(own_name)
                    # CR r3 F2: On retry attempts (`attempt > 1`), accept `not_found` because a prior
                    # attempt's `colab stop` may have already terminated the VM before the network blipped;
                    # `sessions_ok` + `not last_own_alive` + usage verification still guard against false positives!
                    _try_stop(own_name, allow_not_found=(ignore_not_found or attempt > 1))

                # CR r3 F2: Also retry any recorded own endpoints that still carry a stale error from an
                # earlier failed attempt (e.g. transient network outage where `sessions` failed too).
                for ep in own_eps:
                    if ep in stop_errors and ep not in stopped_this_attempt:
                        stopped_this_attempt.add(ep)
                        _try_stop(ep, allow_not_found=True)

                # Inspect `colab sessions`.
                sessions_ok = False
                live_entries: list[ColabSessionEntry] = []
                try:
                    live_entries = self.transport.list_session_entries()
                    sessions_ok = True
                    last_sessions_err = None
                except Exception as s_exc:
                    _latch_teardown_abuse(s_exc, "sessions")
                    last_sessions_err = _redact_secrets(
                        f"list_sessions_failed:{type(s_exc).__name__}:{s_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                    self._log(f"verified_stop_list_sessions_failed:attempt={attempt}:{last_sessions_err}")

                if sessions_ok:
                    part = self._partition_session_ownership(
                        own_name,
                        live_entries,
                        own_endpoints=own_eps,
                        pre_create_snapshot=pre_create_snapshot,
                        own_vm_identified=own_vm_identified,
                    )
                    # Stop any remaining own targets (exact name or recorded own endpoint) not yet
                    # attempted in this retry round (avoids back-to-back duplicate stops without backoff).
                    pending_targets = [t for t in part.own_targets if t not in stopped_this_attempt]
                    if pending_targets:
                        for target in pending_targets:
                            stopped_this_attempt.add(target)
                            _try_stop(
                                target,
                                allow_not_found=(ignore_not_found or target != own_name),
                            )
                        try:
                            live_entries = self.transport.list_session_entries()
                            sessions_ok = True
                            last_sessions_err = None
                            part = self._partition_session_ownership(
                                own_name,
                                live_entries,
                                own_endpoints=own_eps,
                                pre_create_snapshot=pre_create_snapshot,
                                own_vm_identified=own_vm_identified,
                            )
                        except Exception as s_exc2:
                            _latch_teardown_abuse(s_exc2, "sessions_reverify")
                            sessions_ok = False
                            last_sessions_err = _redact_secrets(
                                f"list_sessions_reverify_failed:{type(s_exc2).__name__}:{s_exc2}",
                                extra_secrets=self._extra_secrets,
                            )
                    if sessions_ok:
                        last_own_alive = part.own_targets
                        last_foreign = part.foreign_sessions
                        last_unconfirmed = part.unconfirmed_unnamed
                else:
                    # Even when `sessions` is unreadable, still best-effort stop explicitly known own endpoints.
                    for ep in own_eps:
                        if ep not in stopped_this_attempt:
                            stopped_this_attempt.add(ep)
                            _try_stop(ep, allow_not_found=True)

                last_sessions_ok = sessions_ok

                # Inspect `colab usage` (`Active assignments`).
                usage_ok = False
                usage_snap: ColabUsageSnapshot | None = None
                aa_val: int | None = None
                try:
                    usage_snap = self.transport.query_usage()
                    last_usage = usage_snap
                    aa_val = usage_snap.active_assignments
                    if aa_val is not None:
                        usage_ok = True
                        last_usage_err = None
                    else:
                        last_usage_err = "usage_active_assignments_missing"
                except Exception as u_exc:
                    _latch_teardown_abuse(u_exc, "usage")
                    last_usage_err = _redact_secrets(
                        f"query_usage_failed:{type(u_exc).__name__}:{u_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                    self._log(f"verified_stop_query_usage_failed:attempt={attempt}:{last_usage_err}")

                last_usage_ok = usage_ok
                last_active_assignments = aa_val

                # When `require_usage_verification=True` (e.g. crash recovery / create-interrupted),
                # if `sessions` returned empty (e.g. expired CLI auth / cache miss) while `usage`
                # reports unaccounted `Active assignments`, proactively attempt name/endpoint stop!
                accounted_other = len(last_foreign) + len(last_unconfirmed)
                usage_mismatch = (
                    sessions_ok
                    and usage_ok
                    and aa_val is not None
                    and int(aa_val) > accounted_other
                )
                if require_usage_verification and usage_mismatch and not last_own_alive:
                    proactive_targets = [
                        t for t in (own_name, *own_eps) if t and t not in stopped_this_attempt
                    ]
                    for target in proactive_targets:
                        stopped_this_attempt.add(target)
                        _try_stop(target, allow_not_found=True)
                    if proactive_targets:
                        try:
                            live_entries_re = self.transport.list_session_entries()
                            part_re = self._partition_session_ownership(
                                own_name,
                                live_entries_re,
                                own_endpoints=own_eps,
                                pre_create_snapshot=pre_create_snapshot,
                                own_vm_identified=own_vm_identified,
                            )
                            last_own_alive = part_re.own_targets
                            last_foreign = part_re.foreign_sessions
                            last_unconfirmed = part_re.unconfirmed_unnamed
                            accounted_other = len(last_foreign) + len(last_unconfirmed)
                        except Exception as s_re_exc:
                            _latch_teardown_abuse(s_re_exc, "sessions_after_mismatch")
                            last_sessions_ok = False
                            sessions_ok = False
                            last_sessions_err = _redact_secrets(
                                f"list_sessions_after_mismatch_failed:{type(s_re_exc).__name__}:{s_re_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                        try:
                            usage_re = self.transport.query_usage()
                            last_usage = usage_re
                            aa_val = usage_re.active_assignments
                            last_active_assignments = aa_val
                            usage_ok = aa_val is not None
                            last_usage_ok = usage_ok
                            if not usage_ok:
                                last_usage_err = "usage_active_assignments_missing"
                        except Exception as u_re_exc:
                            _latch_teardown_abuse(u_re_exc, "usage_after_mismatch")
                            usage_ok = False
                            last_usage_ok = False
                            last_usage_err = _redact_secrets(
                                f"query_usage_after_mismatch_failed:{type(u_re_exc).__name__}:{u_re_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                        usage_mismatch = (
                            sessions_ok
                            and usage_ok
                            and aa_val is not None
                            and int(aa_val) > accounted_other
                        )

                usage_verified = (
                    (not require_usage_verification)
                    or (usage_ok and (not usage_mismatch))
                )
                # CR r3 F2: If `colab sessions` is readable, our own VM is confirmed absent, `own_name`
                # has no remaining stop error, and `colab usage` confirms 0 unaccounted assignments,
                # clear any stale endpoint-fallback stop errors from earlier transient network failures.
                if (
                    sessions_ok
                    and (not last_own_alive)
                    and (own_name not in stop_errors)
                    and usage_ok
                    and (not usage_mismatch)
                ):
                    for ep in own_eps:
                        stop_errors.pop(ep, None)

                if sessions_ok and (not last_own_alive) and (not stop_errors) and usage_verified:
                    # CR r4.1 F2: Shutdown attempts finished FIRST; now persist any latched 403/abuse block!
                    _flush_teardown_abuse_block()
                    return VerifiedStopResult(
                        verified=True,
                        own_targets_stopped=tuple(stopped_targets),
                        own_still_alive=(),
                        foreign_sessions=last_foreign,
                        unconfirmed_unnamed=last_unconfirmed,
                        usage=last_usage,
                        active_assignments=last_active_assignments,
                        sessions_ok=True,
                        usage_ok=usage_ok,
                        stop_errors={},
                        failure_reason=None,
                        attempts=attempt,
                    )

                if attempt < max_attempts:
                    delay = float(backoff_sched[min(attempt - 1, len(backoff_sched) - 1)])
                    if delay > 0.0:
                        self.sleep_fn(delay)

        # CR r4.1 F2: All teardown attempts finished FIRST; now persist any latched 403/abuse block
        # (NEVER swallow ledger write failure — `_record_global_block_or_alert` emits loud 「封鎖沒有記到」!).
        persisted_ok, persist_err = _flush_teardown_abuse_block()
        reasons: list[str] = []
        if not last_sessions_ok:
            reasons.append(last_sessions_err or "sessions_unreadable")
        if last_own_alive:
            reasons.append(f"own_still_alive={list(last_own_alive)}")
        if stop_errors:
            reasons.append(f"stop_errors={stop_errors}")
        if require_usage_verification:
            if not last_usage_ok:
                reasons.append(last_usage_err or "usage_unreadable")
            elif last_active_assignments is not None and int(last_active_assignments) > (
                len(last_foreign) + len(last_unconfirmed)
            ):
                reasons.append(
                    f"active_assignments_mismatch:active={last_active_assignments}"
                    f":accounted={len(last_foreign) + len(last_unconfirmed)}"
                )
        if not persisted_ok and persist_err:
            reasons.append(f"boot_ledger_block_persist_failed(封鎖沒有記到):{persist_err}")
        failure_reason = ";".join(reasons) or "stop_verification_failed"
        return VerifiedStopResult(
            verified=False,
            own_targets_stopped=tuple(stopped_targets),
            own_still_alive=last_own_alive,
            foreign_sessions=last_foreign,
            unconfirmed_unnamed=last_unconfirmed,
            usage=last_usage,
            active_assignments=last_active_assignments,
            sessions_ok=last_sessions_ok,
            usage_ok=last_usage_ok,
            stop_errors=dict(stop_errors),
            failure_reason=failure_reason,
            attempts=max_attempts,
        )

    def _settle_uncertain_create_session(
        self,
        *,
        session_name: str,
        own_endpoints: Collection[str],
        pre_create_snapshot: frozenset[str] | set[str],
        already_stopped: Sequence[str] = (),
        initial_stop_error: str | None = None,
    ) -> tuple[bool, VerifiedStopResult]:
        """F2 settle-poll window when `colab new` has no definitive result (timeout, interrupt, rc!=0).

        Polls BOTH `colab sessions` AND `colab usage` (`Active assignments`) up to
        `create_uncertain_settle_polls` × `create_uncertain_settle_interval_s` (default 60s):
        - If our own VM (`session_name` or `own_endpoints`) appears -> stops it via
          `_stop_and_verify_own_gone(..., require_usage_verification=True)`. Returns `(True, stop_res)`
          ONLY when our own VM was positively identified AND verified stopped with 0 unconfirmed `[?]`.
        - If an unconfirmed `[?]` appears -> NEVER stops it; stops polling and returns `(False, res)`
          with `unconfirmed_unnamed` populated so caller keeps `pending_session` & marks `unconfirmed`.
        - If nothing appears after the full settle window (or sessions/usage unreadable / `active_assignments`
          mismatched) -> returns `(False, res)` so caller NEVER marks `confirmed` and KEEPS `pending_session`!
        """
        polls = max(0, int(self.config.create_uncertain_settle_polls))
        interval_s = max(0.0, float(self.config.create_uncertain_settle_interval_s))
        own_name = str(session_name or "").strip()
        own_eps = tuple(dict.fromkeys(str(ep).strip() for ep in own_endpoints if ep and str(ep).strip()))
        own_id_set = {x for x in (own_name, *own_eps) if x}
        own_already_stopped = bool(
            own_id_set and any(str(t or "").strip() in own_id_set for t in already_stopped)
        )

        last_foreign: tuple[str, ...] = ()
        last_unconfirmed: tuple[str, ...] = ()
        last_usage: ColabUsageSnapshot | None = None
        last_aa: int | None = None
        last_sessions_ok = False
        last_usage_ok = False
        last_err: str | None = initial_stop_error

        with shield_termination_signals():
            if own_already_stopped and not initial_stop_error:
                # CR r1 F3: `transport.py` already positively identified & stopped our own VM
                # with zero stop error. Verify it is gone + zero unconfirmed `[?]` + usage matches!
                stop_res = self._stop_and_verify_own_gone(
                    session_name,
                    own_endpoints=own_eps,
                    pre_create_snapshot=pre_create_snapshot,
                    own_vm_identified=False,
                    ignore_not_found=True,
                    issue_initial_name_stop=False,
                    require_usage_verification=True,
                    initial_stop_error=initial_stop_error,
                    initial_stopped_targets=already_stopped,
                )
                confirmed = stop_res.verified and (not stop_res.unconfirmed_unnamed)
                return confirmed, stop_res

            for poll_idx in range(polls + 1):
                if poll_idx > 0 and interval_s > 0.0:
                    self.sleep_fn(interval_s)

                sessions_ok = False
                entries: list[ColabSessionEntry] = []
                try:
                    entries = self.transport.list_session_entries()
                    sessions_ok = True
                except BootAbuseBlockedError:
                    raise
                except Exception as s_exc:
                    last_err = _redact_secrets(
                        f"settle_list_sessions_failed:{type(s_exc).__name__}:{s_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                last_sessions_ok = sessions_ok

                usage_ok = False
                usage_snap: ColabUsageSnapshot | None = None
                aa_val: int | None = None
                try:
                    usage_snap = self.transport.query_usage()
                    last_usage = usage_snap
                    aa_val = usage_snap.active_assignments
                    usage_ok = aa_val is not None
                    if not usage_ok:
                        last_err = "settle_usage_active_assignments_missing"
                except BootAbuseBlockedError:
                    raise
                except Exception as u_exc:
                    last_err = _redact_secrets(
                        f"settle_query_usage_failed:{type(u_exc).__name__}:{u_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                last_usage_ok = usage_ok
                last_aa = aa_val

                if sessions_ok:
                    part = self._partition_session_ownership(
                        session_name,
                        entries,
                        own_endpoints=own_eps,
                        pre_create_snapshot=pre_create_snapshot,
                        own_vm_identified=False,
                    )
                    last_foreign = part.foreign_sessions
                    last_unconfirmed = part.unconfirmed_unnamed

                    if part.own_targets:
                        # Positively identified our own late-arriving VM -> stop & verify gone!
                        stop_res = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=own_eps,
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=False,
                            ignore_not_found=True,
                            issue_initial_name_stop=False,
                            require_usage_verification=True,
                            initial_stop_error=initial_stop_error,
                            initial_stopped_targets=already_stopped,
                        )
                        confirmed = stop_res.verified and (not stop_res.unconfirmed_unnamed)
                        return confirmed, stop_res

                    if part.unconfirmed_unnamed:
                        # Ambiguous unnamed `[?]` materialized -> NEVER stop it; fail closed immediately!
                        return False, VerifiedStopResult(
                            verified=False,
                            own_targets_stopped=tuple(already_stopped),
                            own_still_alive=(),
                            foreign_sessions=part.foreign_sessions,
                            unconfirmed_unnamed=part.unconfirmed_unnamed,
                            usage=last_usage,
                            active_assignments=last_aa,
                            sessions_ok=True,
                            usage_ok=usage_ok,
                            stop_errors=({session_name: initial_stop_error} if initial_stop_error else {}),
                            failure_reason=f"uncertain_create_unconfirmed_unnamed={list(part.unconfirmed_unnamed)}",
                            attempts=poll_idx + 1,
                        )

                    accounted = len(part.foreign_sessions)
                    if usage_ok and aa_val is not None and int(aa_val) > accounted:
                        last_err = f"settle_active_assignments_mismatch:active={aa_val}:accounted={accounted}"

        # Exhausted full settle window without positively identifying & stopping our own VM.
        # Per F2: NEVER mark `confirmed`, KEEP `pending_session`, mark `unconfirmed`!
        reason = last_err or (
            f"create_session_uncertain_outcome_after_settle_window:polls={polls}:interval_s={interval_s}"
        )
        return False, VerifiedStopResult(
            verified=False,
            own_targets_stopped=tuple(already_stopped),
            own_still_alive=(),
            foreign_sessions=last_foreign,
            unconfirmed_unnamed=last_unconfirmed,
            usage=last_usage,
            active_assignments=last_aa,
            sessions_ok=last_sessions_ok,
            usage_ok=last_usage_ok,
            stop_errors=({session_name: initial_stop_error} if initial_stop_error else {}),
            failure_reason=reason,
            attempts=polls + 1,
        )

    def _verify_session_missing_or_alive(
        self,
        session_name: str,
        *,
        own_endpoints: Collection[str] = (),
        pre_create_snapshot: Collection[str] = (),
        initial_entries: Sequence[ColabSessionEntry] | None = None,
        public_api_runtime_id: str | None = None,
    ) -> _LivenessCheckResult:
        """CR r2 F1 + Card #702 SPEC §3.4: Re-check liveness before declaring `session_lost`.

        In `public_api` mode (SPEC §3.4):
        - Queries `GET /v1beta/runtimes/{runtime_id}`:
          - 200 -> re-registers in `sessions.json`, records event, returns `status="alive"`!
          - Explicit HTTP 404 -> returns `status="confirmed_gone"` (ONLY 404 means disappeared).
          - Any other error (500, timeout, network) -> returns `status="transient_error"` so caller
            treats it as transient connectivity loss and NEVER declares `session_lost`!
        """
        resolved_pub_rt = (
            str(public_api_runtime_id or "").strip()
            or (self._public_api_runtime_id if self.config.boot_backend == "public_api" else None)
            or (
                next((str(ep).strip() for ep in own_endpoints if ep and str(ep).strip()), None)
                if self.config.boot_backend == "public_api"
                else None
            )
        )
        if resolved_pub_rt:
            pub = _load_public_api_module()
            client = self._get_public_api_client()
            try:
                rt = client.get_runtime(resolved_pub_rt, allow_404=False)
            except pub.PublicApiRuntimeGoneError:
                usage_snap: ColabUsageSnapshot | None = None
                try:
                    usage_snap = self.transport.query_usage()
                except BootAbuseBlockedError:
                    raise
                except Exception:
                    pass
                return _LivenessCheckResult(
                    status="confirmed_gone",
                    live_entries=(),
                    partition=SessionOwnershipPartition(
                        own_targets=(), unconfirmed_unnamed=(), foreign_sessions=()
                    ),
                    usage=usage_snap,
                    failure_reason=f"public_api_runtime_404:{resolved_pub_rt}",
                    attempts=1,
                )
            except BootAbuseBlockedError:
                raise
            except Exception as exc:
                reason = _redact_secrets(
                    f"public_api_liveness_get_transient:{type(exc).__name__}:{exc}",
                    extra_secrets=self._extra_secrets,
                )
                self._log(reason)
                return _LivenessCheckResult(
                    status="transient_error",
                    live_entries=(),
                    partition=None,
                    usage=None,
                    failure_reason=reason,
                    attempts=1,
                )

            assert rt is not None
            self._apply_public_api_runtime_registration(
                rt,
                session_name=session_name,
                preserve_kernel_state=False,
            )
            rereg_at = self.now_fn().astimezone(timezone.utc).isoformat()
            self._log(
                f"public_api_session_reregistered:op=liveness_check:runtime_id={resolved_pub_rt}"
                f":new_expire_time={rt.expire_time}"
            )
            append_ledger_event(
                self.config.run_dir,
                "public_api_session_reregistered",
                {
                    "op": "liveness_check",
                    "reason": "liveness_check_get_alive",
                    "runtime_id": resolved_pub_rt,
                    "session_name": session_name,
                    "reregistered_at_utc": rereg_at,
                    "new_expire_time": rt.expire_time,
                },
                extra_secrets=self._extra_secrets,
            )
            return _LivenessCheckResult(
                status="alive",
                live_entries=(
                    ColabSessionEntry(
                        identifier=session_name,
                        is_unnamed_orphan=False,
                        endpoint=rt.endpoint,
                        hardware=rt.accelerator,
                    ),
                ),
                partition=None,
                usage=None,
                failure_reason=None,
                attempts=1,
            )
        max_polls = max(1, int(self.config.liveness_recheck_polls))
        interval_s = max(0.0, float(self.config.liveness_recheck_interval_s))
        own_name = str(session_name or "").strip()
        own_eps = tuple(dict.fromkeys(str(ep).strip() for ep in own_endpoints if ep and str(ep).strip()))

        last_entries: tuple[ColabSessionEntry, ...] = ()
        last_part: SessionOwnershipPartition | None = None
        last_usage: ColabUsageSnapshot | None = None
        last_reason: str | None = None

        for poll_idx in range(max_polls):
            if poll_idx > 0 and interval_s > 0.0:
                self.sleep_fn(interval_s)

            if poll_idx == 0 and initial_entries is not None:
                entries = list(initial_entries)
                sessions_ok = True
            else:
                sessions_ok = False
                entries = []
                try:
                    entries = self.transport.list_session_entries()
                    sessions_ok = True
                except BootAbuseBlockedError:
                    raise
                except Exception as s_exc:
                    last_reason = _redact_secrets(
                        f"liveness_list_sessions_failed:{type(s_exc).__name__}:{s_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                    self._log(f"liveness_recheck_sessions_failed:poll={poll_idx + 1}:{last_reason}")

            if not sessions_ok:
                continue

            last_entries = tuple(entries)
            part = self._partition_session_ownership(
                own_name,
                entries,
                own_endpoints=own_eps,
                pre_create_snapshot=pre_create_snapshot,
                own_vm_identified=bool(own_eps),
            )
            last_part = part
            if any((not e.is_unnamed_orphan) and e.identifier == own_name for e in entries):
                return _LivenessCheckResult(
                    status="alive",
                    live_entries=last_entries,
                    partition=part,
                    usage=last_usage,
                    failure_reason=None,
                    attempts=poll_idx + 1,
                )

            if part.own_targets:
                return _LivenessCheckResult(
                    status="own_endpoint_alive",
                    live_entries=last_entries,
                    partition=part,
                    usage=last_usage,
                    failure_reason=f"own_endpoint_still_alive:{list(part.own_targets)}",
                    attempts=poll_idx + 1,
                )

            usage_ok = False
            aa_val: int | None = None
            try:
                usage_snap = self.transport.query_usage()
                last_usage = usage_snap
                aa_val = usage_snap.active_assignments
                usage_ok = aa_val is not None
                if not usage_ok:
                    last_reason = "liveness_usage_active_assignments_missing"
            except BootAbuseBlockedError:
                raise
            except Exception as u_exc:
                last_reason = _redact_secrets(
                    f"liveness_query_usage_failed:{type(u_exc).__name__}:{u_exc}",
                    extra_secrets=self._extra_secrets,
                )
                self._log(f"liveness_recheck_usage_failed:poll={poll_idx + 1}:{last_reason}")

            accounted_other = len(part.foreign_sessions) + len(part.unconfirmed_unnamed)
            if usage_ok and aa_val is not None and int(aa_val) <= accounted_other and not part.unconfirmed_unnamed:
                return _LivenessCheckResult(
                    status="confirmed_gone",
                    live_entries=last_entries,
                    partition=part,
                    usage=last_usage,
                    failure_reason=None,
                    attempts=poll_idx + 1,
                )

            if part.unconfirmed_unnamed:
                last_reason = f"liveness_unconfirmed_unnamed={list(part.unconfirmed_unnamed)}"
            elif usage_ok and aa_val is not None and int(aa_val) > accounted_other:
                last_reason = (
                    f"liveness_active_assignments_mismatch:active={aa_val}:accounted={accounted_other}"
                )

        return _LivenessCheckResult(
            status="unverified",
            live_entries=last_entries,
            partition=last_part,
            usage=last_usage,
            failure_reason=last_reason or "liveness_unverified_after_recheck",
            attempts=max_polls,
        )

    @staticmethod
    def _is_definitive_create_rejection(exc: BaseException) -> bool:
        """CR r2 S4: Return True ONLY when `create_session` failed with a clear HTTP 4xx / backend refusal.

        Any timeout, dropped connection, EOF, broken pipe, HTTP 5xx, or ambiguous transport error
        returns False so the runner runs the 60s `_settle_uncertain_create_session` check instead
        of prematurely assuming no VM was provisioned server-side.
        """
        if isinstance(exc, SessionCreationTimeoutError):
            return False
        text = str(exc or "").lower()
        uncertain_tokens = (
            "timed out",
            "timeout",
            "connection reset",
            "connection aborted",
            "broken pipe",
            "remote end closed",
            "disconnected",
            "eof",
            "http 500",
            "http 502",
            "http 503",
            "http 504",
            "service unavailable",
            "bad gateway",
        )
        if any(tok in text for tok in uncertain_tokens):
            return False
        if detect_boot_abuse_signal(exc) is not None:
            return True
        if re.search(r"\bhttp\s*4\d\d\b", text):
            return True
        definitive_tokens = (
            "bad request",
            "unauthorized",
            "forbidden",
            "rejected",
            "entitlement",
            "precondition failed",
            "invalid_session_name",
            "disallowed_gpu_type",
        )
        return any(tok in text for tok in definitive_tokens)

    @staticmethod
    def _usage_from_state_dict(raw: Any) -> ColabUsageSnapshot | None:
        if not isinstance(raw, Mapping):
            return None
        rem = raw.get("remaining_cu")
        used = raw.get("used_cu")
        if rem is None and used is None:
            return None
        return ColabUsageSnapshot(
            remaining_cu=float(rem) if rem is not None else None,
            used_cu=float(used) if used is not None else None,
        )

    def _book_session_cu_in_state(
        self,
        state: dict[str, Any],
        *,
        prior_run_cu: float,
        prior_month_cu: float,
        session_month: str,
        check_result: CuCheckResult,
        started_at_iso: str | None = None,
        monotonic_floor: bool = True,
    ) -> float:
        """Persist run cumulative CU and per-calendar-month CU into `state` (F2/F3)."""
        # SA Ruling #4: Even when `monotonic_floor=False` (post-vanish settlement of current unclosed
        # session or confirmed foreign VM), NEVER reduce already-closed / prior sessions' recorded CU!
        target_total = round(max(float(prior_run_cu), float(check_result.total_effective_cu)), 6)
        if monotonic_floor:
            target_total = round(max(float(state.get("cumulative_cu") or 0.0), target_total), 6)
        session_eff = round(max(0.0, target_total - float(prior_run_cu)), 6)
        state["cumulative_cu"] = target_total

        monthly_cu = dict(state.get("monthly_cu") or {})
        if session_month:
            target_month_val = round(max(float(prior_month_cu), float(prior_month_cu) + session_eff), 6)
            if monotonic_floor:
                target_month_val = round(max(float(monthly_cu.get(session_month) or 0.0), target_month_val), 6)
            monthly_cu[session_month] = target_month_val
        state["monthly_cu"] = monthly_cu
        if started_at_iso:
            state["last_session_started_at"] = started_at_iso
        if isinstance(state.get("active_session"), dict):
            state["active_session"]["last_session_effective_cu"] = session_eff
        return target_total

    def _reconcile_unclosed_session_cu(
        self,
        *,
        state: dict[str, Any],
        session_doc: Mapping[str, Any],
        stage_cu_cap: float,
        reason: str,
        usage_only_if_no_vm: bool = False,
    ) -> CuCheckResult:
        """Reconcile & book CU for an unclosed `active_session` or `pending_session` after Mac crash (F3).

        Takes `max(colab usage delta, wall_clock * 2.73)` (with wall clock capped at `max_vm_wall_s`).
        If `colab usage` cannot be read, falls back conservatively to wall clock.
        """
        session_name = str(session_doc.get("session_name") or "")
        started_at_iso = str(session_doc.get("started_at_iso") or "")
        session_month = str(session_doc.get("session_month") or "") or to_taipei_year_month(
            started_at_iso or self.now_fn()
        )
        prior_run_cu = (
            float(session_doc["prior_cumulative_cu"])
            if session_doc.get("prior_cumulative_cu") is not None
            else float(state.get("cumulative_cu") or 0.0)
        )
        raw_monthly = state.get("monthly_cu") if isinstance(state.get("monthly_cu"), Mapping) else {}
        if session_doc.get("prior_month_cu") is not None:
            prior_month_cu = float(session_doc["prior_month_cu"])
        elif session_month and session_month in raw_monthly:
            prior_month_cu = float(raw_monthly.get(session_month) or 0.0)
        else:
            prior_month_cu = 0.0

        usage_start = self._usage_from_state_dict(session_doc.get("usage_start"))
        current_usage: ColabUsageSnapshot | None = None
        try:
            current_usage = self.transport.query_usage()
        except BootAbuseBlockedError:
            raise
        except Exception as exc:
            self._log(f"reconcile_usage_query_failed:{reason}:{type(exc).__name__}:{exc}")

        wall_s = 0.0
        if not usage_only_if_no_vm:
            started_dt = _parse_iso_utc(started_at_iso)
            if started_dt is not None:
                elapsed_s = max(0.0, (self.now_fn().astimezone(timezone.utc) - started_dt).total_seconds())
                wall_s = min(float(self.config.max_vm_wall_s), elapsed_s)

        sibling_prior_cu = float(session_doc.get("sibling_prior_cu") or 0.0)
        raw_sess_gpu = session_doc.get("gpu_type") or self.config.gpu_type
        sess_gpu_type = raw_sess_gpu if isinstance(raw_sess_gpu, str) and raw_sess_gpu in ("A100", "L4") else self.config.gpu_type
        foreign_present = bool(session_doc.get("foreign_sessions_present"))
        rate_cu_per_hr = resolve_gpu_cu_per_hour(sess_gpu_type)
        wall_cu = compute_wall_cu(wall_s, rate_cu_per_hour=rate_cu_per_hr)
        usage_delta: float | None = None
        if usage_start is not None and current_usage is not None:
            usage_delta = current_usage.delta_from(usage_start)

        prev_state_cum_cu = round(max(0.0, float(state.get("cumulative_cu") or 0.0)), 6)
        previously_recorded_cu = round(max(0.0, prev_state_cum_cu - prior_run_cu), 6)
        last_balance_cu = usage_start.remaining_cu if usage_start is not None else None
        current_balance_cu = current_usage.remaining_cu if current_usage is not None else None
        cap_res = apply_unclosed_gap_balance_cap(
            wall_cu,
            last_balance_cu=last_balance_cu,
            current_balance_cu=current_balance_cu,
            wall_s=wall_s,
            previously_recorded_cu=previously_recorded_cu,
        )
        if cap_res["reconciliation_notice"]:
            self._log(str(cap_res["reconciliation_notice"]))
            self._emit_alert(
                code="cu_reconciliation_required",
                message=str(cap_res["reconciliation_notice"]),
                session_name=session_name,
                details={
                    "reason": reason,
                    "wall_s": round(float(wall_s), 3),
                    "uncapped_gap_cu": cap_res["uncapped_gap_cu"],
                    "balance_drop_cu": cap_res["balance_drop_cu"],
                    "gap_cu": cap_res["gap_cu"],
                    "previously_recorded_cu": previously_recorded_cu,
                    "capped_by_balance_drop": cap_res["capped_by_balance_drop"],
                    "balance_stale_zero_drop": cap_res["balance_stale_zero_drop"],
                    "pending_reconciliation": cap_res["pending_reconciliation"],
                    "reconciliation_diff_cu": cap_res["reconciliation_diff_cu"],
                },
            )

        reconciled_session_cu = float(cap_res["gap_cu"])
        if cap_res["capped_by_balance_drop"]:
            limiting_source = "balance_drop_cap"
        elif foreign_present:
            limiting_source = "wall_clock_foreign_vm_active"
        elif cap_res["balance_stale_zero_drop"]:
            limiting_source = "wall_clock_balance_stale_zero_drop"
        else:
            limiting_source = "wall_clock"

        reconcile_total = round(prior_run_cu + reconciled_session_cu, 6)
        reconcile_combined = round(reconcile_total + sibling_prior_cu, 6)
        chk = CuCheckResult(
            wall_s=max(0.0, float(wall_s)),
            wall_cu=wall_cu,
            usage_delta_cu=usage_delta,
            session_effective_cu=round(reconciled_session_cu, 6),
            cumulative_prior_cu=round(prior_run_cu, 6),
            total_effective_cu=reconcile_total,
            stage_cu_cap=float(stage_cu_cap),
            exceeded=reconcile_combined >= float(stage_cu_cap),
            limiting_source=limiting_source,
            sibling_prior_cu=round(sibling_prior_cu, 6),
            combined_effective_cu=reconcile_combined,
            gpu_type=sess_gpu_type,
            rate_cu_per_hour=rate_cu_per_hr,
        )
        # SA Ruling #4 (Card #1040 CR r3): Monotonic CU ALWAYS — NEVER decrease previously recorded CU!
        booked_total = self._book_session_cu_in_state(
            state,
            prior_run_cu=prior_run_cu,
            prior_month_cu=prior_month_cu,
            session_month=session_month,
            check_result=chk,
            started_at_iso=started_at_iso or None,
            monotonic_floor=True,
        )
        if cap_res["pending_reconciliation"]:
            state["pending_cu_reconciliation"] = {
                "reason": reason,
                "session_name": session_name,
                "wall_s": round(float(wall_s), 3),
                "uncapped_gap_cu": cap_res["uncapped_gap_cu"],
                "balance_drop_cu": cap_res["balance_drop_cu"],
                "gap_cu": cap_res["gap_cu"],
                "balance_stale_zero_drop": cap_res["balance_stale_zero_drop"],
                "reconciliation_notice": cap_res["reconciliation_notice"],
            }
        else:
            state["pending_cu_reconciliation"] = None
        booked_combined = round(booked_total + sibling_prior_cu, 6)
        effective_check = CuCheckResult(
            wall_s=chk.wall_s,
            wall_cu=chk.wall_cu,
            usage_delta_cu=chk.usage_delta_cu,
            session_effective_cu=round(max(chk.session_effective_cu, booked_total - prior_run_cu), 6),
            cumulative_prior_cu=round(prior_run_cu, 6),
            total_effective_cu=booked_total,
            stage_cu_cap=chk.stage_cu_cap,
            exceeded=booked_combined >= chk.stage_cu_cap,
            limiting_source=chk.limiting_source,
            sibling_prior_cu=round(sibling_prior_cu, 6),
            combined_effective_cu=booked_combined,
            gpu_type=sess_gpu_type,
            rate_cu_per_hour=rate_cu_per_hr,
        )
        append_ledger_event(
            self.config.run_dir,
            "unclosed_session_cu_reconciled",
            {
                "reason": reason,
                "session_name": session_name,
                "session_month": session_month,
                "uncapped_gap_cu": cap_res["uncapped_gap_cu"],
                "balance_drop_cu": cap_res["balance_drop_cu"],
                "capped_by_balance_drop": cap_res["capped_by_balance_drop"],
                "balance_stale_zero_drop": cap_res["balance_stale_zero_drop"],
                "pending_reconciliation": cap_res["pending_reconciliation"],
                "reconciliation_diff_cu": cap_res["reconciliation_diff_cu"],
                "reconciliation_notice": cap_res["reconciliation_notice"],
                **effective_check.to_dict(),
            },
            extra_secrets=self._extra_secrets,
        )
        return effective_check

    def _recover_stale_sessions_on_run_start(
        self,
        *,
        state: dict[str, Any],
        stage_cu_cap: float,
        session_name: str = "",
    ) -> None:
        """Recover unclosed `active_session` and `pending_session` after Mac crash under strict Card #924 ownership.

        Applies the unified Card #924 F3/F4 rule (Path 1 — crash recovery):
        - First refuses to start/retry if this run or any sibling run in `runs_root` has `unconfirmed_vm`.
        - Uses `_stop_and_verify_own_gone(..., require_usage_verification=True)` so `colab sessions`
          error/timeout, empty sessions with mismatched/unreadable `Active assignments`, or `colab stop`
          failure NEVER clear `active_session`/`pending_session` — instead keeps the marker, books CU,
          marks `unconfirmed`, and refuses to open a second VM!
        - Stops ONLY live VMs matching the stale session's exact `session_name` or recorded `own_endpoints`.
        - NEVER stops foreign named VMs or unowned `[?]` VMs.
        """
        self._check_and_block_if_unconfirmed_state(
            state,
            session_name=session_name,
            path="crash_recovery",
        )
        # CR r3 F4: In legacy `cli` mode, NEVER run `colab sessions` while ANY Public API VM is active/unclosed!
        self._check_and_block_if_active_public_api_vm_present(session_name=session_name)
        if self.config.boot_backend == "public_api":
            try:
                wd = _load_watchdog_module()
                wd.reconcile_expired_watchdogs_under_runs_root(
                    self.config.runs_root,
                    api_client=self._get_public_api_client(),
                    sleep_fn=self.sleep_fn,
                )
            except BootAbuseBlockedError:
                raise
            except Exception as wd_exc:
                self._log(
                    f"public_api_watchdog_startup_sweep_warning:{type(wd_exc).__name__}:{wd_exc}"
                )
        active = state.get("active_session")
        pending = state.get("pending_session")
        if not isinstance(active, dict) and not isinstance(pending, dict):
            return

        if isinstance(active, dict) and active.get("session_name"):
            old_name = str(active["session_name"])
            old_endpoints = self._extract_own_endpoints(active)
            old_pre_snap = frozenset(str(x) for x in (active.get("pre_sessions_snapshot") or []) if str(x))
            old_pub_rt = (
                str(active.get("runtime_id") or "").strip() or None
                if active.get("boot_backend") == "public_api"
                else None
            )
            old_wd_path = (
                Path(str(active["watchdog_state_path"]))
                if active.get("watchdog_state_path")
                else None
            )
            stop_res = self._stop_and_verify_own_gone(
                old_name,
                own_endpoints=old_endpoints,
                pre_create_snapshot=old_pre_snap,
                own_vm_identified=bool(old_endpoints),
                ignore_not_found=True,
                issue_initial_name_stop=False,
                require_usage_verification=True,
                public_api_runtime_id=old_pub_rt,
                watchdog_state_path=old_wd_path,
            )
            with shield_termination_signals():
                if stop_res.foreign_sessions:
                    self._emit_alert(
                        code="foreign_session_detected_not_stopped",
                        message=f"active_recovery_foreign_sessions_untouched:{list(stop_res.foreign_sessions)}",
                        session_name=old_name,
                        details={
                            "foreign_sessions": list(stop_res.foreign_sessions),
                            "own_targets_stopped": list(stop_res.own_targets_stopped),
                        },
                    )
                reconcile_active = (
                    {**active, "foreign_sessions_present": True}
                    if stop_res.foreign_sessions
                    else active
                )
                chk = self._reconcile_unclosed_session_cu(
                    state=state,
                    session_doc=reconcile_active,
                    stage_cu_cap=stage_cu_cap,
                    reason="run_start_unclosed_active_session",
                )
                if stop_res.verified:
                    state["active_session"] = None
                    if not stop_res.unconfirmed_unnamed and not state.get("pending_session"):
                        state["unconfirmed_vm"] = None
                        state["vm_verification_status"] = "confirmed"
                self._save_state(state)

            stopped_stale = bool(stop_res.own_targets_stopped)
            self._emit_alert(
                code="unclosed_active_session_recovered",
                message=(
                    f"reconciled_unclosed_active_session:{old_name}:verified={stop_res.verified}"
                    f":stopped_stale={stopped_stale}:stopped={list(stop_res.own_targets_stopped)}"
                    f":booked_cu={chk.total_effective_cu}"
                ),
                session_name=old_name,
                details={
                    "verified": stop_res.verified,
                    "stopped_stale": stopped_stale,
                    "stopped_targets": list(stop_res.own_targets_stopped),
                    "foreign_sessions_untouched": list(stop_res.foreign_sessions),
                    "failure_reason": stop_res.failure_reason,
                    **chk.to_dict(),
                },
            )
            if not stop_res.verified or stop_res.unconfirmed_unnamed:
                unconf_eps = list(dict.fromkeys([*stop_res.unconfirmed_unnamed, *stop_res.own_still_alive]))
                reason = (
                    stop_res.failure_reason
                    or "unconfirmed_unnamed_vm_during_active_session_recovery"
                )
                self._record_unconfirmed_vm_and_raise(
                    state=state,
                    session_name=old_name,
                    endpoints=unconf_eps,
                    path="crash_recovery",
                    reason=f"active_session_recovery_unverified:{reason}",
                    own_targets_stopped=stop_res.own_targets_stopped,
                    foreign_sessions_untouched=stop_res.foreign_sessions,
                    authorized_at=str(active.get("authorized_at") or ""),
                )

        if isinstance(pending, dict) and pending.get("session_name"):
            pending_name = str(pending["session_name"])
            pending_endpoints = self._extract_own_endpoints(pending)
            pre_snap = frozenset(str(x) for x in (pending.get("pre_sessions_snapshot") or []) if str(x))
            pending_pub_rt = (
                str(pending.get("runtime_id") or "").strip() or None
                if pending.get("boot_backend") == "public_api"
                else None
            )
            pending_wd_path = (
                Path(str(pending["watchdog_state_path"]))
                if pending.get("watchdog_state_path")
                else None
            )
            stop_res = self._stop_and_verify_own_gone(
                pending_name,
                own_endpoints=pending_endpoints,
                pre_create_snapshot=pre_snap,
                own_vm_identified=bool(pending_endpoints),
                ignore_not_found=True,
                issue_initial_name_stop=False,
                require_usage_verification=True,
                public_api_runtime_id=pending_pub_rt,
                watchdog_state_path=pending_wd_path,
            )
            with shield_termination_signals():
                if stop_res.foreign_sessions:
                    self._emit_alert(
                        code="foreign_session_detected_not_stopped",
                        message=f"pending_recovery_foreign_sessions_untouched:{list(stop_res.foreign_sessions)}",
                        session_name=pending_name,
                        details={
                            "foreign_sessions": list(stop_res.foreign_sessions),
                            "own_targets_stopped": list(stop_res.own_targets_stopped),
                        },
                    )
                chk = self._reconcile_unclosed_session_cu(
                    state=state,
                    session_doc=pending,
                    stage_cu_cap=stage_cu_cap,
                    reason="run_start_unclosed_pending_session",
                    usage_only_if_no_vm=(len(stop_res.own_targets_stopped) == 0 and len(stop_res.own_still_alive) == 0),
                )
                if stop_res.verified:
                    state["pending_session"] = None
                    if not stop_res.unconfirmed_unnamed and not state.get("active_session"):
                        state["unconfirmed_vm"] = None
                        state["vm_verification_status"] = "confirmed"
                self._save_state(state)

            if stop_res.own_targets_stopped or chk.session_effective_cu > 0.0:
                self._emit_alert(
                    code="pending_session_recovered",
                    message=(
                        f"recovered_pending_session:{pending_name}:verified={stop_res.verified}"
                        f":stopped={list(stop_res.own_targets_stopped)}:booked_cu={chk.total_effective_cu}"
                    ),
                    session_name=pending_name,
                    details={
                        "verified": stop_res.verified,
                        "stopped_targets": list(stop_res.own_targets_stopped),
                        "failure_reason": stop_res.failure_reason,
                        **chk.to_dict(),
                    },
                )
            if not stop_res.verified or stop_res.unconfirmed_unnamed:
                unconf_eps = list(dict.fromkeys([*stop_res.unconfirmed_unnamed, *stop_res.own_still_alive]))
                reason = (
                    stop_res.failure_reason
                    or "unconfirmed_unnamed_vm_during_pending_session_recovery"
                )
                self._record_unconfirmed_vm_and_raise(
                    state=state,
                    session_name=pending_name,
                    endpoints=unconf_eps,
                    path="crash_recovery",
                    reason=f"pending_session_recovery_unverified:{reason}",
                    own_targets_stopped=stop_res.own_targets_stopped,
                    foreign_sessions_untouched=stop_res.foreign_sessions,
                )

    def _cleanup_orphan_after_create_error(
        self,
        session_name: str,
        *,
        pre_create_snapshot: frozenset[str] | set[str] = frozenset(),
        own_endpoints: Collection[str] = (),
        live_entries: Sequence[ColabSessionEntry] | None = None,
    ) -> tuple[list[str], list[str], list[str]]:
        """Strict ownership guard after an uncertain `colab new` error (Card #924).

        Stops ONLY unmistakably own VMs (`name == session_name` or `endpoint in own_endpoints`).
        NEVER stops foreign named sessions or unowned `[?]` VMs.
        Returns `(own_targets_stopped, foreign_sessions_untouched, unconfirmed_unnamed)`.
        """
        if live_entries is None:
            try:
                live_entries = self.transport.list_session_entries()
            except BootAbuseBlockedError:
                raise
            except Exception as exc:
                self._log(f"orphan_check_list_sessions_failed:{type(exc).__name__}:{exc}")
                return [], [], []
        if not live_entries:
            return [], [], []

        part = self._partition_session_ownership(
            session_name,
            live_entries,
            own_endpoints=own_endpoints,
            pre_create_snapshot=pre_create_snapshot,
        )
        own_targets = list(part.own_targets)
        foreign_sessions = list(part.foreign_sessions)
        unconfirmed_unnamed = list(part.unconfirmed_unnamed)

        with shield_termination_signals():
            for target in own_targets:
                try:
                    self.transport.stop_session(target, ignore_not_found=True)
                except Exception as stop_exc:
                    self._log(f"orphan_cleanup_stop_failed:{target}:{stop_exc}")

            if foreign_sessions:
                self._emit_alert(
                    code="foreign_session_detected_not_stopped",
                    message=f"orphan_cleanup_skipped_foreign_sessions:{foreign_sessions}",
                    session_name=session_name,
                    details={
                        "foreign_sessions": foreign_sessions,
                        "own_targets_stopped": own_targets,
                    },
                )

            if own_targets:
                try:
                    remaining_entries = self.transport.list_session_entries()
                    rem_part = self._partition_session_ownership(
                        session_name,
                        remaining_entries,
                        own_endpoints=own_endpoints,
                        pre_create_snapshot=pre_create_snapshot,
                    )
                    if rem_part.own_targets:
                        self._log(f"orphan_cleanup_verify_own_still_alive:{list(rem_part.own_targets)}")
                except Exception as verify_exc:
                    self._log(f"orphan_cleanup_verify_failed:{verify_exc}")
        return own_targets, foreign_sessions, unconfirmed_unnamed

    def _acquire_session_via_public_api_with_wait(
        self,
        *,
        auth_grant: AuthGrant,
        session_name: str,
        state: dict[str, Any],
        **kwargs: Any,
    ) -> tuple[bool, str | None, ColabUsageSnapshot | None, float]:
        """Card #1040 / #1049 / #1054: retry `GpuUnavailableError` with randomized 40–50 min
        inter-boot intervals (deducting the 5-min confirmed-absent settle window so total spacing
        stays in [40m, 50m]), up to 10 attempts per run, then report `gpu_unavailable` and notify
        Wei immediately (NEVER auto-falls back to Modal).

        Only a verified "no VM was created" capacity refusal (HTTP 429 with `NO_RUNTIMES`, HTTP 503
        confirmed absent, or LRO `NO_RUNTIMES` confirmed absent) is retried. 403/abuse, generic
        HTTP 429 without `NO_RUNTIMES`, unconfirmed VMs, GPU mismatch, and every other error
        propagate on the first occurrence.
        """
        max_attempts = self.config.effective_gpu_wait_max_attempts
        min_interval_s = max(float(self.config.boot_cooldown_s), self.config.effective_gpu_wait_poll_interval_s)
        max_interval_s = max(min_interval_s, self.config.effective_gpu_wait_poll_interval_max_s)
        attempt = 0
        cooldown_waits = 0
        rolling_4h_waits = 0
        grant_id: str | None = None

        def wait(total_s: float, wait_detail: str) -> None:
            slept = 0.0
            while total_s - slept > 1e-6:
                # Controller marks the runner stale after 30 min without a heartbeat.
                try:
                    self.heartbeat_writer.write(
                        cohort_id=self.config.cohort_id,
                        stage=STAGE_WAITING_GPU_CAPACITY,
                        run_key=self.config.run_key,
                        authorized_at=auth_grant.authorized_at,
                        cu_used=float(state.get("cumulative_cu") or 0.0),
                        detail=wait_detail,
                    )
                except Exception as hb_exc:
                    self._log(f"gpu_wait_heartbeat_transient_error:{type(hb_exc).__name__}:{hb_exc}")
                step_s = min(900.0, total_s - slept)
                if step_s <= 1e-6:
                    break
                self.sleep_fn(step_s)
                slept += step_s

        while True:
            attempt += 1
            detail = ""
            quota_used_up = False
            self._last_boot_attempt_utc = None
            try:
                return self._acquire_session_via_public_api(
                    auth_grant=auth_grant,
                    session_name=session_name,
                    state=state,
                    consumed_grant_id=grant_id,
                    **kwargs,
                )
            except GpuUnavailableError as exc:
                detail = _redact_secrets(str(exc), extra_secrets=self._extra_secrets)
            except (BootDailyCapExceededError, BootGoogleDayCapExceededError) as exc:
                # Card #1040: When today's 18/18 Taipei-day or Google-day (America/Los_Angeles)
                # boot quota is exhausted, return `gpu_unavailable` (0 extra POSTs) and notify Wei
                # immediately to decide (NEVER auto-falls back to Modal).
                attempt -= 1
                quota_used_up = True
                detail = _redact_secrets(str(exc), extra_secrets=self._extra_secrets)
            except BootRolling4hCapExceededError as exc:
                # Rolling 4-hour 6-boot cap reached: wait without consuming an attempt until
                # the earliest blocking attempt ages out of the 4h window.
                if rolling_4h_waits >= int(self.config.boot_daily_cap):
                    attempt -= 1
                    quota_used_up = True
                    detail = _redact_secrets(str(exc), extra_secrets=self._extra_secrets)
                else:
                    rolling_4h_waits += 1
                    attempt -= 1
                    wait(
                        max(1.0, float(exc.wait_seconds) + 1.0),
                        f"boot_rolling_4h_wait_{rolling_4h_waits}:{self.config.gpu_type}",
                    )
                    continue
            except BootCooldownActiveError as exc:
                # Another card booted < 40 min ago. No request was sent, so this is not one of our attempts.
                # Every wait needs a new boot by someone else, so the daily cap bounds the loop.
                if isinstance(exc, BootClockRollbackError) or cooldown_waits >= int(self.config.boot_daily_cap):
                    raise
                cooldown_waits += 1
                attempt -= 1
                snap = read_boot_ledger_snapshot(
                    resolve_boot_attempts_ledger_path(self.config.boot_attempts_ledger),
                    now_utc=self.now_fn().astimezone(timezone.utc),
                )
                elapsed_s = (
                    (self.now_fn().astimezone(timezone.utc) - snap.last_attempt_utc).total_seconds()
                    if snap.last_attempt_utc is not None
                    else 0.0
                )
                wait(
                    max(1.0, float(self.config.boot_cooldown_s) - elapsed_s + 1.0),
                    f"boot_cooldown_wait_{cooldown_waits}:{self.config.gpu_type}",
                )
                continue
            grant_id = auth_grant.grant_id
            event = {
                "backend": "public_api",
                "gpu_type": self.config.gpu_type,
                "attempt": attempt,
                "max_attempts": max_attempts,
                "detail": detail,
            }
            if quota_used_up or attempt >= max_attempts:
                append_ledger_event(
                    self.config.run_dir, STATUS_GPU_UNAVAILABLE, event, extra_secrets=self._extra_secrets
                )
                self._emit_alert(
                    code=STATUS_GPU_UNAVAILABLE,
                    message=(
                        f"gpu_unavailable:{self.config.gpu_type}:after_{attempt}_attempts"
                        f":不自動改用 Modal，請 Wei 決定後續處理:{detail}"
                    ),
                    session_name=session_name,
                    details=event,
                )
                return False, None, None, 0.0
            target_interval_s = draw_random_boot_interval_s(min_interval_s, max_interval_s)
            already_elapsed_s = 0.0
            if self._last_boot_attempt_utc is not None:
                already_elapsed_s = max(
                    0.0,
                    (self.now_fn().astimezone(timezone.utc) - self._last_boot_attempt_utc).total_seconds(),
                )
            remaining_wait_s = max(0.0, target_interval_s - already_elapsed_s)
            wait_event = {
                **event,
                "target_interval_s": round(target_interval_s, 1),
                "already_elapsed_s": round(already_elapsed_s, 1),
                "remaining_wait_s": round(remaining_wait_s, 1),
            }
            append_ledger_event(
                self.config.run_dir, "gpu_unavailable_retry_wait", wait_event, extra_secrets=self._extra_secrets
            )
            wait(remaining_wait_s, f"gpu_unavailable_attempt_{attempt}:{self.config.gpu_type}")

    def _acquire_session_via_public_api(
        self,
        *,
        auth_grant: AuthGrant,
        session_name: str,
        state: dict[str, Any],
        remote_status_path: str,
        remote_outbox_dir: str,
        remote_receipt_path: str,
        stage_cu_cap: float | None = None,
        consumed_grant_id: str | None = None,
    ) -> tuple[bool, str | None, ColabUsageSnapshot | None, float]:
        """Acquire a single L4 standard VM via official Colab Public API (Card #702 SPEC §3.1, §3.2, §3.8, §3.9).

        Invariants:
        - Pre-flight verifies 0 active runtimes via `GET /v1beta/runtimes` and 0 `Active assignments`
          via `colab usage` (never touches foreign VMs).
        - Generates `runtime_id` and persists it into `session_state.json` AND `public_api_watchdog.json`
          and spawns the independent 3h watchdog BEFORE sending `POST /v1beta/runtimes`.
        - Fixed L4 standard spec (`VARIANT_GPU`, `L4`, `SHAPE_STANDARD`).
        - Ambiguous boot response (timeout, disconnect, 5xx, 409, LRO timeout) checks
          `GET /v1beta/runtimes/{runtime_id}` FIRST and attaches to that exact same VM (total = 1).
        - On failure (verified 404): disarms watchdog, stops, reports, NEVER auto-retries or opens a 2nd VM.
        """
        self._check_and_block_if_unconfirmed_state(
            state,
            session_name=session_name,
            path="pre_retry",
        )
        # Wei 12/26 AQ Boot Rules: fail-closed read-only preflight check BEFORE spawning watchdogs!
        boot_ledger_path = resolve_boot_attempts_ledger_path(self.config.boot_attempts_ledger)
        boot_card_label = str(self.config.boot_card_id or self.config.run_key or "702")
        try:
            check_boot_allowed(
                boot_ledger_path,
                now_utc=self.now_fn().astimezone(timezone.utc),
                transport="public_api",
                accelerator=self.config.gpu_type,
                daily_cap=int(self.config.boot_daily_cap),
                cooldown_s=float(self.config.boot_cooldown_s),
                rolling_4h_cap=int(self.config.boot_rolling_4h_cap),
                google_day_cap=int(self.config.boot_google_day_cap),
            )
        except BootLedgerError as ble:
            self._emit_alert(
                code=("boot_abuse_blocked" if isinstance(ble, BootAbuseBlockedError) else "boot_throttled"),
                message=_redact_secrets(str(ble), extra_secrets=self._extra_secrets),
                session_name=session_name,
                details={"backend": "public_api", "ledger_path": str(boot_ledger_path)},
            )
            raise
        pub = _load_public_api_module()
        wd = _load_watchdog_module()
        self._repair_public_api_cli_settings_if_needed(
            phase="public_api_boot",
            session_name=session_name,
        )
        client = self._get_public_api_client()

        # Pre-flight 1: ensure 0 active Colab runtimes (SPEC §5.3 & Wei AQ: max 1 VM, never touch foreign).
        # CR r3 F2: 403 / abuse on pre-flight `list_runtimes` MUST record `global_block` immediately!
        try:
            existing_runtimes = client.list_runtimes()
        except BootAbuseBlockedError:
            raise
        except Exception as list_exc:
            list_abuse = None if is_non_abuse_config_403(list_exc) else detect_boot_abuse_signal(list_exc)
            if list_abuse is not None:
                persisted, p_err = self._record_global_block_or_alert(
                    abuse_signal=list_abuse,
                    reason=f"preflight_list_runtimes:{type(list_exc).__name__}:{list_exc}",
                    session_name=session_name,
                    backend="public_api",
                    phase="preflight_list_runtimes",
                )
                msg = _redact_secrets(
                    f"BLOCKED:public_api_preflight_list_runtimes_abuse:signal={list_abuse}:{list_exc}"
                    + (f":封鎖沒有記到:{p_err}" if not persisted else ""),
                    extra_secrets=self._extra_secrets,
                )
                raise BootAbuseBlockedError(msg, abuse_signal=list_abuse) from list_exc
            raise
        if existing_runtimes:
            existing_ids = [str(r.get("endpoint") or r.get("name") or "") for r in existing_runtimes]
            msg = f"public_api_preflight_active_runtime_present:{existing_ids}"
            self._emit_alert(
                code="public_api_preflight_active_runtime_present",
                message=msg,
                session_name=session_name,
                details={"active_runtimes": existing_ids},
            )
            raise SessionCleanupError(_redact_secrets(msg, extra_secrets=self._extra_secrets))

        # Pre-flight 2 (CR r1 F6 + CR r3 F2): `colab usage` MUST succeed within 3 retries with readable Active assignments == 0.
        # Any 403/abuse signal immediately writes `global_block` and stops (zero retries)!
        usage_retries = max(1, int(self.config.public_api_preflight_usage_retries))
        usage_retry_delay_s = max(0.0, float(self.config.public_api_preflight_usage_retry_delay_s))
        usage_baseline: ColabUsageSnapshot | None = None
        last_usage_err: str | None = None
        for u_attempt in range(1, usage_retries + 1):
            try:
                cand_usage = self.transport.query_usage()
                if cand_usage.active_assignments is None:
                    last_usage_err = f"attempt={u_attempt}:active_assignments_missing"
                else:
                    usage_baseline = cand_usage
                    last_usage_err = None
                    break
            except BootAbuseBlockedError:
                raise
            except Exception as exc:
                usage_abuse = None if is_non_abuse_config_403(exc) else detect_boot_abuse_signal(exc)
                if usage_abuse is not None:
                    persisted, p_err = self._record_global_block_or_alert(
                        abuse_signal=usage_abuse,
                        reason=f"preflight_usage:{type(exc).__name__}:{exc}",
                        session_name=session_name,
                        backend="public_api",
                        phase="preflight_usage",
                    )
                    msg = _redact_secrets(
                        f"BLOCKED:public_api_preflight_usage_abuse:signal={usage_abuse}:{exc}"
                        + (f":封鎖沒有記到:{p_err}" if not persisted else ""),
                        extra_secrets=self._extra_secrets,
                    )
                    raise BootAbuseBlockedError(msg, abuse_signal=usage_abuse) from exc
                last_usage_err = _redact_secrets(
                    f"attempt={u_attempt}:{type(exc).__name__}:{exc}",
                    extra_secrets=self._extra_secrets,
                )
            if u_attempt < usage_retries and usage_retry_delay_s > 0.0:
                self.sleep_fn(usage_retry_delay_s)

        if usage_baseline is None or usage_baseline.active_assignments is None:
            msg = (
                f"public_api_preflight_usage_failed_after_{usage_retries}_attempts:"
                f"{last_usage_err or 'usage_unreadable'}"
            )
            self._emit_alert(
                code="public_api_preflight_usage_unreadable",
                message=msg,
                session_name=session_name,
                details={"attempts": usage_retries, "error": last_usage_err},
            )
            raise RunnerError(_redact_secrets(msg, extra_secrets=self._extra_secrets))

        if int(usage_baseline.active_assignments) != 0:
            msg = (
                f"public_api_preflight_usage_active_assignments_nonzero:"
                f"active={usage_baseline.active_assignments}"
            )
            self._emit_alert(
                code="public_api_preflight_active_runtime_present",
                message=msg,
                session_name=session_name,
                details={"active_assignments": usage_baseline.active_assignments},
            )
            raise SessionCleanupError(_redact_secrets(msg, extra_secrets=self._extra_secrets))

        effective_stage_cu_cap = (
            float(stage_cu_cap) if stage_cu_cap is not None else float(self.config.stage_cu_cap)
        )
        boot_requested_dt = self.now_fn().astimezone(timezone.utc)
        boot_requested_iso = boot_requested_dt.isoformat()
        boot_requested_mono = self.monotonic_fn()
        attempt_month = to_taipei_year_month(boot_requested_dt)
        prior_run_cu = float(state.get("cumulative_cu") or 0.0)
        raw_monthly = state.get("monthly_cu") if isinstance(state.get("monthly_cu"), Mapping) else {}
        prior_month_cu = float(raw_monthly.get(attempt_month) or 0.0)
        current_run_month_cu: float | None = (
            float(raw_monthly.get(attempt_month) or 0.0) if raw_monthly else None
        )

        # Enforce stage cumulative CU cap (e.g. 100 CU including 54.01 sibling) & monthly cap BEFORE boot.
        attempt_budget = check_monthly_cu_budget(
            self.config.runs_root,
            stage=self.config.stage,
            stage_cu_cap=effective_stage_cu_cap,
            year_month=attempt_month,
            current_run_key=self.config.run_key,
            current_run_prior_cu=prior_run_cu,
            current_run_month_cu=current_run_month_cu,
            sibling_runs_roots=self.config.sibling_runs_roots,
            check_sibling_locks=False,
        )
        attempt_sibling_prior_cu = float(attempt_budget.get("sibling_same_stage_cu") or 0.0)
        usage_start_dict = {
            "remaining_cu": usage_baseline.remaining_cu,
            "used_cu": usage_baseline.used_cu,
        }

        # SPEC §3.1, §3.8 & CR r1 F4: Generate runtimeId, arm 3h watchdog, spawn detached watchdog
        # (pinned to MODULE_REPO_ROOT, NOT config.repo_root), and wait up to 60s for readiness
        # BEFORE consuming grant or sending POST!
        runtime_id = pub.generate_runtime_id(prefix="sv-r33")
        runtime_name = f"runtimes/{runtime_id}"
        request_id = str(uuid.uuid4())
        # CR r4.3 H1: Watchdog only writes `machine_stopped` when it knows the ledger `attempt_id`.
        boot_attempt_id = str(uuid.uuid4())
        watchdog_state_path = wd.arm_watchdog_state(
            run_dir=self.config.run_dir,
            attempt_id=boot_attempt_id,
            run_key=self.config.run_key,
            session_name=session_name,
            runtime_id=runtime_id,
            boot_requested_at_utc=boot_requested_dt,
            max_runtime_s=float(self.config.public_api_max_runtime_s),
            api_base=self.config.public_api_base,
            sessions_store_path=self._public_api_sessions_store_path(),
            boot_attempts_ledger=boot_ledger_path,
            card_id=boot_card_label,
            accelerator=self.config.gpu_type,
            notification_card_issue_number=self.config.public_api_watchdog_card_issue_number,
            notification_board_repo=self.config.public_api_watchdog_board_repo,
            notification_gh_bin=self.config.public_api_watchdog_gh_bin,
            notification_secrets_config_path=self.config.public_api_watchdog_secrets_config_path,
        )
        self._public_api_watchdog_state_path = watchdog_state_path
        self._public_api_boot_requested_mono = boot_requested_mono
        self._public_api_boot_requested_iso = boot_requested_iso

        if self.config.public_api_watchdog_enabled:
            enable_launchd = (
                bool(self.config.public_api_watchdog_launchd)
                if self.config.public_api_watchdog_launchd is not None
                else (sys.platform == "darwin")
            )
            require_launchagent = (
                bool(self.config.public_api_watchdog_require_launchagent_ready)
                if self.config.public_api_watchdog_require_launchagent_ready is not None
                else enable_launchd
            )
            spawner = self._watchdog_spawner or wd.spawn_detached_watchdog
            try:
                spawn_kwargs: dict[str, Any] = {
                    "repo_root": None,
                    "poll_interval_s": float(self.config.public_api_watchdog_poll_interval_s),
                    "enable_launchd": enable_launchd,
                    "launchd_dir": self.config.public_api_watchdog_launchd_dir,
                    "load_with_launchctl": (
                        enable_launchd
                        and sys.platform == "darwin"
                        and self.config.public_api_watchdog_launchd_dir is None
                    ),
                }
                # Card #942 r2.1 F2: Pass single-read `api_client` credentials over `stdin=PIPE`
                # when calling the real `spawn_detached_watchdog` (or any spawner accepting `api_client`).
                if spawner is wd.spawn_detached_watchdog:
                    spawn_kwargs["api_client"] = client
                watchdog_pid = spawner(watchdog_state_path, **spawn_kwargs)
                ready_doc = wd.wait_for_watchdog_ready(
                    watchdog_state_path,
                    require_launchagent=require_launchagent,
                    timeout_s=float(self.config.public_api_watchdog_ready_timeout_s),
                    poll_interval_s=float(self.config.public_api_watchdog_ready_poll_interval_s),
                    monotonic_fn=self.monotonic_fn,
                    sleep_fn=self.sleep_fn,
                )
            except Exception as wd_ready_exc:
                # F4: Watchdog failed to start/probe -> disarm & abort BEFORE POST, DO NOT consume grant!
                wd.disarm_watchdog_state(
                    watchdog_state_path,
                    reason="watchdog_startup_readiness_failed",
                    unload_with_launchctl=(sys.platform == "darwin" and enable_launchd),
                )
                msg = _redact_secrets(
                    f"public_api_watchdog_not_ready:{type(wd_ready_exc).__name__}:{wd_ready_exc}",
                    extra_secrets=self._extra_secrets,
                )
                self._emit_alert(
                    code="public_api_watchdog_not_ready",
                    message=msg,
                    session_name=session_name,
                    details={"runtime_id": runtime_id, "require_launchagent": require_launchagent},
                )
                raise RunnerError(msg) from wd_ready_exc

            self._log(
                f"public_api_watchdog_armed:runtime_id={runtime_id}:pid={watchdog_pid}"
                f":detached_ready_at={ready_doc.get('detached_ready_at')}"
                f":launchagent_ready_at={ready_doc.get('launchagent_ready_at')}"
                f":max_runtime_s={self.config.public_api_max_runtime_s}"
            )
            append_ledger_event(
                self.config.run_dir,
                "public_api_watchdog_armed",
                {
                    "runtime_id": runtime_id,
                    "session_name": session_name,
                    "watchdog_pid": watchdog_pid,
                    "detached_ready_at": ready_doc.get("detached_ready_at"),
                    "launchagent_ready_at": ready_doc.get("launchagent_ready_at"),
                    "boot_requested_at_utc": boot_requested_iso,
                    "max_runtime_s": int(self.config.public_api_max_runtime_s),
                },
                extra_secrets=self._extra_secrets,
            )

        # CR r1 Suggestion 1: Protect the entire boot phase (persist pending_session -> reserve boot
        # ledger -> consume grant -> POST -> settle -> register -> persist active_session) against
        # SIGTERM/SIGHUP/SIGINT!
        with convert_termination_signals_to_keyboard_interrupt():
            # Wei 12/26 AQ Rule 1-3 & 5: Atomically verify & append boot attempt under `fcntl.flock`
            # BEFORE consuming grant or sending `POST /v1beta/runtimes`!
            try:
                reserve_now_utc = self.now_fn().astimezone(timezone.utc)
                reserved_boot: ReservedBootAttempt = reserve_boot_attempt(
                    boot_ledger_path,
                    now_utc=reserve_now_utc,
                    card=boot_card_label,
                    run_key=self.config.run_key,
                    machine_type=self.config.gpu_type,
                    backend="public_api",
                    runtime_id=runtime_id,
                    attempt_id=boot_attempt_id,
                    daily_cap=int(self.config.boot_daily_cap),
                    cooldown_s=float(self.config.boot_cooldown_s),
                    rolling_4h_cap=int(self.config.boot_rolling_4h_cap),
                    google_day_cap=int(self.config.boot_google_day_cap),
                )
                self._public_api_attempt_id = reserved_boot.attempt_id
                self._last_boot_attempt_utc = _parse_iso_utc(reserved_boot.ts_utc) or reserve_now_utc
            except BootLedgerError as ble:
                wd.disarm_watchdog_state(
                    watchdog_state_path,
                    reason="boot_ledger_refused_before_post",
                    unload_with_launchctl=(
                        sys.platform == "darwin" and bool(self.config.public_api_watchdog_launchd)
                    ),
                )
                self._emit_alert(
                    code=("boot_abuse_blocked" if isinstance(ble, BootAbuseBlockedError) else "boot_throttled"),
                    message=_redact_secrets(str(ble), extra_secrets=self._extra_secrets),
                    session_name=session_name,
                    details={"backend": "public_api", "ledger_path": str(boot_ledger_path)},
                )
                raise

            state["pending_session"] = {
                "session_name": session_name,
                "boot_backend": "public_api",
                "gpu_type": self.config.gpu_type,
                "requested_gpu_type": self.config.gpu_type,
                "runtime_id": runtime_id,
                "runtime_name": runtime_name,
                "endpoint": runtime_id,
                "own_endpoints": [runtime_id],
                "request_id": request_id,
                "grant_id": auth_grant.grant_id,
                "attempt": 1,
                "started_at_iso": boot_requested_iso,
                "boot_requested_at_iso": boot_requested_iso,
                "session_month": attempt_month,
                "prior_cumulative_cu": prior_run_cu,
                "prior_month_cu": prior_month_cu,
                "sibling_prior_cu": attempt_sibling_prior_cu,
                "pre_sessions_snapshot": [],
                "foreign_sessions_present": False,
                "usage_start": usage_start_dict,
                "watchdog_state_path": str(watchdog_state_path),
                "max_runtime_s": int(self.config.public_api_max_runtime_s),
                "session_cu_cap": float(self.config.public_api_session_cu_cap),
            }
            self._save_state(state)

            # Single-use grant (D5 + SPEC §5.4: at most 1 VM, no auto-retry).
            # Capacity retries (Card #996 §1.5) stay under the grant consumed by the first boot.
            grant_id = consumed_grant_id or self._consume_grant_persisted(auth_grant=auth_grant, state=state)

            runtime: Any = None
            recovered_via_get = False
            try:
                with self._colab_boot_managed_guard():
                    runtime, recovered_via_get = client.create_runtime(
                        request_id=request_id,
                        runtime_id=runtime_id,
                        accelerator=self.config.gpu_type,
                        variant=PUBLIC_API_VARIANT_GPU,
                        shape=PUBLIC_API_SHAPE_STANDARD,
                        allowed_specs=public_api_allowed_specs_for_gpu(self.config.gpu_type),
                    )
            except pub.PublicApiSpecMismatchError as mismatch_exc:
                # Card #996 §1.2: Requested GPU (e.g. A100) but received a different GPU ->
                # immediately shut down (already attempted by Public API client, verify if needed),
                # keep the 1 boot attempt recorded in boot_attempts.jsonl, emit `gpu_type_mismatch`,
                # and NEVER fall back to L4!
                with shield_termination_signals():
                    mismatch_detail = _redact_secrets(
                        f"gpu_type_mismatch:requested={self.config.gpu_type}:{mismatch_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                    del_verified = bool(getattr(mismatch_exc, "deleted_verified", False))
                    mismatched_rt_id = str(getattr(mismatch_exc, "runtime_id", "") or runtime_id)
                    if not del_verified:
                        try:
                            vstop_mm = self._stop_and_verify_public_api_gone(
                                session_name,
                                runtime_id=mismatched_rt_id,
                                watchdog_state_path=watchdog_state_path,
                            )
                            del_verified = bool(vstop_mm.verified)
                        except Exception:
                            del_verified = False
                    else:
                        wd.disarm_watchdog_state(
                            watchdog_state_path,
                            reason="gpu_type_mismatch_deleted_verified",
                            unload_with_launchctl=(
                                sys.platform == "darwin" and bool(self.config.public_api_watchdog_launchd)
                            ),
                        )
                        try:
                            if boot_ledger_path.is_file():
                                record_machine_stopped(
                                    boot_ledger_path,
                                    attempt_id=reserved_boot.attempt_id,
                                    runtime_id=mismatched_rt_id,
                                    reason="stopped",
                                    card_id=boot_card_label,
                                    accelerator=self.config.gpu_type,
                                    transport="public_api",
                                    now_utc=self.now_fn().astimezone(timezone.utc),
                                )
                        except Exception:
                            pass
                    try:
                        record_boot_attempt_outcome(
                            reserved_boot,
                            now_utc=self.now_fn().astimezone(timezone.utc),
                            status="gpu_type_mismatch",
                            result=mismatch_detail,
                            outcome=("stopped" if del_verified else None),
                            blocked=False,
                        )
                    except Exception:
                        pass
                    if del_verified:
                        state["pending_session"] = None
                        self._save_state(state)
                    append_ledger_event(
                        self.config.run_dir,
                        "gpu_type_mismatch",
                        {
                            "backend": "public_api",
                            "runtime_id": mismatched_rt_id,
                            "session_name": session_name,
                            "requested_gpu_type": self.config.gpu_type,
                            "deleted_verified": del_verified,
                            "detail": mismatch_detail,
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    self._emit_alert(
                        code="gpu_type_mismatch",
                        message=mismatch_detail,
                        session_name=session_name,
                        details={
                            "backend": "public_api",
                            "runtime_id": mismatched_rt_id,
                            "requested_gpu_type": self.config.gpu_type,
                            "deleted_verified": del_verified,
                        },
                        write_ledger=False,
                    )
                    if not del_verified:
                        self._record_unconfirmed_vm_and_raise(
                            state=state,
                            session_name=session_name,
                            endpoints=[mismatched_rt_id],
                            path="create_error",
                            reason=f"{mismatch_detail}:delete_unverified",
                            authorized_at=auth_grant.authorized_at,
                            cause=mismatch_exc,
                        )
                    raise GpuTypeMismatchError(
                        mismatch_detail,
                        requested_gpu_type=self.config.gpu_type,
                        actual_gpu_type=None,
                    ) from mismatch_exc
            except BaseException as boot_exc:
                # CR r2 F1 + CR r1 F2 + Suggestion 2 + Wei 12/26 AQ Rule 5:
                # 1. ONLY direct `POST /v1beta/runtimes` 4xx rejection (`post_rejected=True`,
                #    EXCLUDING 408 and 409) disarms watchdog immediately and clears `pending_session`.
                #    If 403 / abuse signal -> record BLOCKED in shared `boot_attempts.jsonl` and raise
                #    `BootAbuseBlockedError` (preserving `boot_exc` as `__cause__`).
                # 2. Any other outcome — including post-POST 4xx from `get_operation` (401/403/404/429)
                #    or `_try_get_same_runtime` (401/403/429), plus 408/409/5xx/timeout/disconnect/
                #    LRO timeout/signal interrupt — MUST enter the 5-min reconcile/settle poll and
                #    MUST NOT disarm watchdogs or clear `pending_session` prematurely!
                #    If 403 / abuse signal occurred post-POST, we BOTH reconcile/stop any VM (never
                #    disarming watchdogs on unconfirmed!) AND mark BLOCKED in `boot_attempts.jsonl`!
                with shield_termination_signals():
                    abuse_signal = detect_boot_abuse_signal(boot_exc)
                    if abuse_signal is None and type(boot_exc).__name__ in (
                        "PublicApiHttpError",
                        "PublicApiRateLimitStopError",
                    ):
                        abuse_signal = _detect_capacity_block_or_abuse_signal(boot_exc)
                    boot_err_summary = _redact_secrets(
                        f"{type(boot_exc).__name__}:{boot_exc}",
                        extra_secrets=self._extra_secrets,
                    )
                    block_persisted_ok = True
                    block_persist_err: str | None = None
                    is_explicit_reject = _is_explicit_public_api_4xx_rejection(boot_exc)
                    try:
                        record_boot_attempt_outcome(
                            reserved_boot,
                            now_utc=self.now_fn().astimezone(timezone.utc),
                            status=("blocked" if abuse_signal else "failed"),
                            result=boot_err_summary,
                            outcome=("post_rejected" if is_explicit_reject else None),
                            blocked=bool(abuse_signal),
                            abuse_signal=abuse_signal,
                        )
                        if abuse_signal is not None:
                            self._global_block_outcome_this_run = (True, None)
                    except Exception as ledger_write_exc:
                        if abuse_signal is not None:
                            # CR r3 F2: NEVER swallow block-write failure! Emit loud 「封鎖沒有記到」 alert!
                            block_persisted_ok = False
                            block_persist_err = _redact_secrets(
                                f"{type(ledger_write_exc).__name__}:{ledger_write_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                            loud_msg = (
                                f"BLOCKED:封鎖沒有記到 (boot_ledger_block_persist_failed)"
                                f":phase=boot_error:signal={abuse_signal}"
                                f":ledger={boot_ledger_path}:write_error={block_persist_err}"
                            )
                            self._log(loud_msg)
                            self._emit_alert(
                                code="boot_ledger_block_persist_failed",
                                message=loud_msg,
                                session_name=session_name,
                                details={
                                    "block_persisted": False,
                                    "phase": "boot_error",
                                    "abuse_signal": abuse_signal,
                                    "ledger_path": str(boot_ledger_path),
                                    "write_error": block_persist_err,
                                },
                            )
                            self._global_block_outcome_this_run = (False, block_persist_err)
                        else:
                            self._log(
                                f"boot_result_record_warning:{type(ledger_write_exc).__name__}:{ledger_write_exc}"
                            )

                    if _is_explicit_public_api_4xx_rejection(boot_exc):
                        wd.disarm_watchdog_state(
                            watchdog_state_path,
                            reason="boot_rejected_explicit_4xx",
                            unload_with_launchctl=(
                                sys.platform == "darwin" and bool(self.config.public_api_watchdog_launchd)
                            ),
                        )
                        state["pending_session"] = None
                        self._save_state(state)
                        append_ledger_event(
                            self.config.run_dir,
                            "public_api_boot_rejected_4xx",
                            {
                                "runtime_id": runtime_id,
                                "session_name": session_name,
                                "status_code": getattr(boot_exc, "status_code", None),
                                "abuse_signal": abuse_signal,
                                "block_persisted": block_persisted_ok,
                                "error": boot_err_summary,
                            },
                            extra_secrets=self._extra_secrets,
                        )
                        if abuse_signal is not None:
                            msg = _redact_secrets(
                                f"BLOCKED:public_api_boot_abuse_detected:signal={abuse_signal}:{boot_exc}"
                                + (f":封鎖沒有記到:{block_persist_err}" if not block_persisted_ok else ""),
                                extra_secrets=self._extra_secrets,
                            )
                            self._emit_alert(
                                code="boot_abuse_blocked",
                                message=msg,
                                session_name=session_name,
                                details={
                                    "runtime_id": runtime_id,
                                    "abuse_signal": abuse_signal,
                                    "block_persisted": block_persisted_ok,
                                    "ledger_path": str(boot_ledger_path),
                                },
                            )
                            raise BootAbuseBlockedError(msg, abuse_signal=abuse_signal) from boot_exc
                        if _is_public_api_capacity_error(boot_exc):
                            raise GpuUnavailableError(f"public_api_{boot_err_summary}") from boot_exc
                        if (
                            getattr(boot_exc, "status_code", None) == 429
                            or type(boot_exc).__name__ == "PublicApiRateLimitStopError"
                        ):
                            rate_msg = _redact_secrets(
                                f"STOP:public_api_http_429_rate_limit_no_retry:runtime_id={runtime_id}"
                                f":請通知 Claude（無 NO_RUNTIMES，不重試、不寫 global_block）:{boot_err_summary}",
                                extra_secrets=self._extra_secrets,
                            )
                            self._emit_alert(
                                code="public_api_http_429_rate_limit_stop",
                                message=rate_msg,
                                session_name=session_name,
                                details={
                                    "runtime_id": runtime_id,
                                    "status_code": 429,
                                    "retried": False,
                                    "notify": "claude",
                                },
                            )
                            raise boot_exc
                        raise boot_exc

                    settle_window_s = max(0.0, float(self.config.public_api_boot_settle_window_s))
                    settle_interval_s = max(0.0, float(self.config.public_api_boot_settle_interval_s))
                    settle_start_mono = self.monotonic_fn()
                    settle_polls = 0
                    saw_get_error = False
                    last_get_err: str | None = None
                    found_rt: Any = None
                    rate_limit_stop_exc: BaseException | None = (
                        boot_exc
                        if abuse_signal is None and _is_public_api_generic_429_rate_limit_error(boot_exc)
                        else None
                    )

                    boot_exc_already_failed_runtime_get = (
                        (abuse_signal is not None or rate_limit_stop_exc is not None)
                        and str(getattr(boot_exc, "http_method", "") or "").upper() == "GET"
                        and f"/runtimes/{runtime_id}" in str(boot_exc)
                    )
                    while not boot_exc_already_failed_runtime_get:
                        settle_polls += 1
                        try:
                            # CR r4 Must-Fix 1 + SA Ruling #2: Route through unified 403 gateway
                            # (NO `_colab_boot_managed_guard()` bypass!) so 403 breaks on attempt 1.
                            cand_rt = client.get_runtime(runtime_id, allow_404=False)
                            if cand_rt is not None:
                                found_rt = cand_rt
                                break
                        except pub.PublicApiRuntimeGoneError:
                            # 404 during settle window -> VM may still be materializing asynchronously; keep polling!
                            pass
                        except BootAbuseBlockedError as get_abuse_exc:
                            # 403/abuse intercepted by unified lowest-layer gateway: stop immediately
                            # (1 call receiving 403, 0 extra polls after global_block is written!).
                            saw_get_error = True
                            last_get_err = _redact_secrets(
                                f"{type(get_abuse_exc).__name__}:{get_abuse_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                            if abuse_signal is None:
                                abuse_signal = (
                                    get_abuse_exc.abuse_signal
                                    or extract_abuse_signal(get_abuse_exc)
                                    or "http_403"
                                )
                            if self._global_block_outcome_this_run is not None:
                                block_persisted_ok, block_persist_err = self._global_block_outcome_this_run
                            break
                        except Exception as get_exc:
                            saw_get_error = True
                            last_get_err = _redact_secrets(
                                f"{type(get_exc).__name__}:{get_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                            if abuse_signal is None and _is_public_api_generic_429_rate_limit_error(get_exc):
                                # CR r5 SA Ruling #3: Generic HTTP 429 without block wording and without
                                # NO_RUNTIMES MUST stop polling immediately on attempt 1 (NO 5-min wait,
                                # NO global_block), attempt 1 defensive shutdown, and preserve unconfirmed_vm!
                                rate_limit_stop_exc = get_exc
                                break

                        if abuse_signal is not None or rate_limit_stop_exc is not None:
                            # Boot itself already returned 403/abuse or generic HTTP 429: allow at most
                            # 1 lookup to find own runtime, then stop immediately instead of polling 5 min.
                            break

                        elapsed_settle = max(0.0, self.monotonic_fn() - settle_start_mono)
                        remaining_settle = settle_window_s - elapsed_settle
                        if remaining_settle <= 1e-6:
                            break
                        step_s = min(settle_interval_s, remaining_settle)
                        if step_s > 1e-6:
                            self.sleep_fn(step_s)
                        else:
                            break

                    if found_rt is not None:
                        if (
                            isinstance(boot_exc, KeyboardInterrupt)
                            or abuse_signal is not None
                            or rate_limit_stop_exc is not None
                        ):
                            vstop = self._stop_and_verify_public_api_gone(
                                session_name,
                                runtime_id=found_rt.endpoint,
                                watchdog_state_path=watchdog_state_path,
                            )
                            if vstop.verified:
                                state["pending_session"] = None
                                self._save_state(state)
                                if abuse_signal is not None:
                                    msg = _redact_secrets(
                                        f"BLOCKED:public_api_post_boot_abuse_stopped_vm:signal={abuse_signal}"
                                        f":runtime_id={found_rt.endpoint}:{boot_exc}",
                                        extra_secrets=self._extra_secrets,
                                    )
                                    self._emit_alert(
                                        code="boot_abuse_blocked",
                                        message=msg,
                                        session_name=session_name,
                                        details={
                                            "runtime_id": found_rt.endpoint,
                                            "abuse_signal": abuse_signal,
                                            "ledger_path": str(boot_ledger_path),
                                        },
                                    )
                                    raise BootAbuseBlockedError(msg, abuse_signal=abuse_signal) from boot_exc
                                if rate_limit_stop_exc is not None:
                                    rate_msg = _redact_secrets(
                                        f"STOP:public_api_http_429_rate_limit_no_retry:runtime_id={found_rt.endpoint}"
                                        f":stopped_verified=True:請通知 Claude（無 NO_RUNTIMES，不重試、不寫 global_block）"
                                        f":{type(rate_limit_stop_exc).__name__}:{rate_limit_stop_exc}",
                                        extra_secrets=self._extra_secrets,
                                    )
                                    self._emit_alert(
                                        code="public_api_http_429_rate_limit_stop",
                                        message=rate_msg,
                                        session_name=session_name,
                                        details={
                                            "runtime_id": found_rt.endpoint,
                                            "status_code": 429,
                                            "retried": False,
                                            "stopped_verified": True,
                                            "notify": "claude",
                                        },
                                    )
                                    if isinstance(rate_limit_stop_exc, pub.PublicApiRateLimitStopError):
                                        raise rate_limit_stop_exc
                                    raise pub.PublicApiRateLimitStopError(
                                        rate_msg,
                                        status_code=429,
                                        http_method=getattr(rate_limit_stop_exc, "http_method", None),
                                    ) from rate_limit_stop_exc
                                raise SessionCreationInterruptedError(
                                    _redact_secrets(
                                        f"public_api_boot_interrupted:{session_name}:stopped={found_rt.endpoint}",
                                        extra_secrets=self._extra_secrets,
                                    ),
                                    session_name=session_name,
                                    endpoint=found_rt.endpoint,
                                    own_targets_stopped=[found_rt.endpoint],
                                ) from boot_exc
                            if abuse_signal is not None:
                                self._emit_alert(
                                    code="boot_abuse_blocked",
                                    message=_redact_secrets(
                                        f"BLOCKED:public_api_post_boot_abuse_stop_unverified:signal={abuse_signal}"
                                        f":runtime_id={found_rt.endpoint}:{vstop.failure_reason}",
                                        extra_secrets=self._extra_secrets,
                                    ),
                                    session_name=session_name,
                                    details={
                                        "runtime_id": found_rt.endpoint,
                                        "abuse_signal": abuse_signal,
                                        "ledger_path": str(boot_ledger_path),
                                    },
                                )
                            elif rate_limit_stop_exc is not None:
                                self._emit_alert(
                                    code="public_api_http_429_rate_limit_stop",
                                    message=_redact_secrets(
                                        f"STOP:public_api_http_429_rate_limit_no_retry:runtime_id={found_rt.endpoint}"
                                        f":stop_unverified={vstop.failure_reason}:請通知 Claude（無 NO_RUNTIMES，不重試、不寫 global_block）",
                                        extra_secrets=self._extra_secrets,
                                    ),
                                    session_name=session_name,
                                    details={
                                        "runtime_id": found_rt.endpoint,
                                        "status_code": 429,
                                        "retried": False,
                                        "watchdog_kept_armed": True,
                                        "notify": "claude",
                                    },
                                )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=[found_rt.endpoint],
                                path=("create_interrupted" if isinstance(boot_exc, KeyboardInterrupt) else "create_error"),
                                reason=(
                                    f"public_api_boot_stop_failed:{vstop.failure_reason}"
                                    + (f":BLOCKED:abuse_signal={abuse_signal}" if abuse_signal else "")
                                    + (
                                        f":RATE_LIMIT_429_STOP:{type(rate_limit_stop_exc).__name__}"
                                        if rate_limit_stop_exc is not None and abuse_signal is None
                                        else ""
                                    )
                                ),
                                authorized_at=auth_grant.authorized_at,
                                cause=(
                                    rate_limit_stop_exc
                                    if rate_limit_stop_exc is not None and abuse_signal is None
                                    else boot_exc
                                ),
                            )
                        runtime = found_rt
                        recovered_via_get = True
                        try:
                            record_boot_attempt_outcome(
                                reserved_boot,
                                now_utc=self.now_fn().astimezone(timezone.utc),
                                status="succeeded",
                                result=f"recovered_via_settle:{found_rt.endpoint}",
                                blocked=False,
                            )
                        except Exception:
                            pass
                    else:
                        # Card #996 SA Rule 1 (2026-12-27): HTTP 503 after 5-min settle window:
                        # 1. Readable `list_runtimes()`, 0 own machines, no abuse/block wording ->
                        #    treat like 429 capacity refusal (disarm watchdog, record
                        #    `machine_stopped(confirmed_absent)` in shared boot_attempts.jsonl while
                        #    keeping the boot_attempt counted toward 18/day & 40–50m cooldown, clear
                        #    pending_session, raise `GpuUnavailableError` for shared 40–50m x max-10 retry).
                        # 2. Own machine present in `list_runtimes()` -> NEVER open a 2nd VM;
                        #    fall through to existing defensive-DELETE + armed-watchdog + `UnconfirmedVmError`.
                        # 3. `list_runtimes()` unreadable or any 403/abuse wording -> full stop for human
                        #    verification (403/abuse persists `global_block`); fall through unchanged.
                        listed_runtimes_after_503: list[dict[str, Any]] | None = None
                        list_after_503_err: str | None = None
                        own_in_list_after_503: list[str] = []
                        if _is_public_api_capacity_unavailable_error(boot_exc) and not isinstance(boot_exc, KeyboardInterrupt):
                            extra_503_abuse = (
                                abuse_signal
                                if abuse_signal is not None
                                else _detect_capacity_block_or_abuse_signal(boot_exc)
                            )
                            if extra_503_abuse is not None and abuse_signal is None:
                                abuse_signal = extra_503_abuse
                                ok_p, p_err = self._record_global_block_or_alert(
                                    abuse_signal=extra_503_abuse,
                                    reason=f"boot_503_abuse:{boot_err_summary}",
                                    session_name=session_name,
                                    backend="public_api",
                                    attempt_id=reserved_boot.attempt_id,
                                    phase="boot_503_abuse",
                                )
                                if not ok_p:
                                    block_persisted_ok = False
                                    block_persist_err = p_err

                            if abuse_signal is None and rate_limit_stop_exc is None:
                                try:
                                    # CR r4 Must-Fix 1 + SA Ruling #2: Route through unified 403 gateway
                                    # (NO `_colab_boot_managed_guard()` bypass!).
                                    listed_runtimes_after_503 = client.list_runtimes()
                                except BootAbuseBlockedError as list_abuse_exc:
                                    list_after_503_err = _redact_secrets(
                                        f"{type(list_abuse_exc).__name__}:{list_abuse_exc}",
                                        extra_secrets=self._extra_secrets,
                                    )
                                    if abuse_signal is None:
                                        abuse_signal = (
                                            list_abuse_exc.abuse_signal
                                            or extract_abuse_signal(list_abuse_exc)
                                            or "http_403"
                                        )
                                    if self._global_block_outcome_this_run is not None:
                                        block_persisted_ok, block_persist_err = self._global_block_outcome_this_run
                                except Exception as list_exc:
                                    list_after_503_err = _redact_secrets(
                                        f"{type(list_exc).__name__}:{list_exc}",
                                        extra_secrets=self._extra_secrets,
                                    )
                                    if _is_public_api_generic_429_rate_limit_error(list_exc):
                                        # CR r5 SA Ruling #3: Generic HTTP 429 on final `list_runtimes` ->
                                        # stop immediately, emit rate-limit alert, NO global_block, defensive
                                        # shutdown + preserve pending_session + armed watchdog + unconfirmed_vm.
                                        rate_limit_stop_exc = list_exc
                                else:
                                    for item in listed_runtimes_after_503:
                                        ep = (
                                            str(item.get("endpoint") or item.get("name") or "")
                                            .removeprefix("runtimes/")
                                            .strip()
                                        )
                                        own_in_list_after_503.append(ep or "<unnamed_runtime>")

                                    if not own_in_list_after_503:
                                        absent_recorded = False
                                        try:
                                            record_machine_stopped(
                                                boot_ledger_path,
                                                attempt_id=reserved_boot.attempt_id,
                                                runtime_id=runtime_id,
                                                reason="confirmed_absent",
                                                card_id=boot_card_label,
                                                accelerator=self.config.gpu_type,
                                                transport="public_api",
                                                now_utc=self.now_fn().astimezone(timezone.utc),
                                            )
                                            absent_recorded = True
                                        except Exception as absent_exc:
                                            list_after_503_err = _redact_secrets(
                                                f"record_confirmed_absent_failed:{type(absent_exc).__name__}:{absent_exc}",
                                                extra_secrets=self._extra_secrets,
                                            )
                                        if absent_recorded:
                                            wd.disarm_watchdog_state(
                                                watchdog_state_path,
                                                reason="boot_503_confirmed_absent_capacity",
                                                unload_with_launchctl=(
                                                    sys.platform == "darwin"
                                                    and bool(self.config.public_api_watchdog_launchd)
                                                ),
                                            )
                                            state["pending_session"] = None
                                            self._save_state(state)
                                            append_ledger_event(
                                                self.config.run_dir,
                                                "public_api_boot_503_confirmed_absent_capacity",
                                                {
                                                    "runtime_id": runtime_id,
                                                    "session_name": session_name,
                                                    "settle_window_s": settle_window_s,
                                                    "settle_polls": settle_polls,
                                                    "list_runtimes_count": 0,
                                                    "error": boot_err_summary,
                                                },
                                                extra_secrets=self._extra_secrets,
                                            )
                                            raise GpuUnavailableError(
                                                f"public_api_503_confirmed_absent:{boot_err_summary}"
                                            ) from boot_exc

                        # Full 5-min settle finished without attaching -> send ONE defensive DELETE,
                        # KEEP pending_session & KEEP watchdog armed until 3h deadline, mark unconfirmed!
                        defensive_del_err: str | None = None
                        try:
                            client.delete_runtime(runtime_id)
                        except Exception as del_exc:
                            defensive_del_err = _redact_secrets(
                                f"{type(del_exc).__name__}:{del_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                        if abuse_signal is not None:
                            self._emit_alert(
                                code="boot_abuse_blocked",
                                message=_redact_secrets(
                                    f"BLOCKED:public_api_boot_uncertain_with_abuse:signal={abuse_signal}"
                                    f":runtime_id={runtime_id}:watchdog_kept_armed=True",
                                    extra_secrets=self._extra_secrets,
                                ),
                                session_name=session_name,
                                details={
                                    "runtime_id": runtime_id,
                                    "abuse_signal": abuse_signal,
                                    "ledger_path": str(boot_ledger_path),
                                },
                            )
                        elif rate_limit_stop_exc is not None:
                            self._emit_alert(
                                code="public_api_http_429_rate_limit_stop",
                                message=_redact_secrets(
                                    f"STOP:public_api_http_429_rate_limit_no_retry:runtime_id={runtime_id}"
                                    f":watchdog_kept_armed=True:請通知 Claude（無 NO_RUNTIMES，不重試、不寫 global_block）"
                                    f":{type(rate_limit_stop_exc).__name__}:{rate_limit_stop_exc}",
                                    extra_secrets=self._extra_secrets,
                                ),
                                session_name=session_name,
                                details={
                                    "runtime_id": runtime_id,
                                    "status_code": 429,
                                    "retried": False,
                                    "watchdog_kept_armed": True,
                                    "notify": "claude",
                                },
                            )
                        append_ledger_event(
                            self.config.run_dir,
                            "public_api_boot_uncertain_settle_exhausted",
                            {
                                "runtime_id": runtime_id,
                                "session_name": session_name,
                                "settle_window_s": settle_window_s,
                                "settle_polls": settle_polls,
                                "saw_get_error": saw_get_error,
                                "last_get_error": last_get_err,
                                "list_runtimes_error": list_after_503_err,
                                "list_runtimes_present": list(own_in_list_after_503),
                                "defensive_delete_error": defensive_del_err,
                                "watchdog_kept_armed": True,
                                "abuse_signal": abuse_signal,
                                "rate_limit_stop": bool(rate_limit_stop_exc is not None and abuse_signal is None),
                                "original_error": boot_err_summary,
                            },
                            extra_secrets=self._extra_secrets,
                        )
                        unconf_reason = (
                            f"public_api_boot_uncertain_after_{int(settle_window_s)}s_settle"
                            f":original={type(boot_exc).__name__}:{boot_exc}"
                            + (f":get_error={last_get_err}" if last_get_err else ":get_status=404")
                            + (f":list_error={list_after_503_err}" if list_after_503_err else "")
                            + (f":own_runtimes_present={own_in_list_after_503}" if own_in_list_after_503 else "")
                            + (f":BLOCKED:abuse_signal={abuse_signal}" if abuse_signal else "")
                            + (
                                f":RATE_LIMIT_429_STOP:{type(rate_limit_stop_exc).__name__}"
                                if rate_limit_stop_exc is not None and abuse_signal is None
                                else ""
                            )
                        )
                        self._record_unconfirmed_vm_and_raise(
                            state=state,
                            session_name=session_name,
                            endpoints=[runtime_id],
                            path=("create_interrupted" if isinstance(boot_exc, KeyboardInterrupt) else "create_error"),
                            reason=unconf_reason,
                            authorized_at=auth_grant.authorized_at,
                            cause=(
                                rate_limit_stop_exc
                                if rate_limit_stop_exc is not None and abuse_signal is None
                                else boot_exc
                            ),
                        )

            assert runtime is not None
            try:
                record_boot_attempt_outcome(
                    reserved_boot,
                    now_utc=self.now_fn().astimezone(timezone.utc),
                    status="succeeded",
                    result=f"ok:{runtime.endpoint}",
                    blocked=False,
                )
            except Exception:
                pass

            # CR r2 S1: If any failure or termination signal occurs between `create_runtime` returning
            # a live VM and `sessions.json` / `active_session` finishing write, immediately call
            # `_stop_and_verify_public_api_gone` so the VM is never orphaned!
            try:
                self._public_api_runtime_id = runtime.endpoint
                self._public_api_session_name = session_name
                # SPEC §3.2: Register into sessions.json (0600) under runner's session_name!
                self._apply_public_api_runtime_registration(
                    runtime,
                    session_name=session_name,
                    preserve_kernel_state=False,
                )

                if recovered_via_get:
                    self._log(
                        f"public_api_boot_recovered_via_get:runtime_id={runtime.endpoint}:session={session_name}"
                    )
                    append_ledger_event(
                        self.config.run_dir,
                        "public_api_boot_recovered_via_get",
                        {
                            "runtime_id": runtime.endpoint,
                            "session_name": session_name,
                            "expire_time": runtime.expire_time,
                        },
                        extra_secrets=self._extra_secrets,
                    )

                with shield_termination_signals():
                    actual_rt_gpu = normalize_gpu_name_to_type(runtime.accelerator) or self.config.gpu_type
                    self._actual_gpu_type = actual_rt_gpu
                    state["pending_session"] = None
                    state["last_session_started_at"] = boot_requested_iso
                    state["active_session"] = {
                        "session_name": session_name,
                        "boot_backend": "public_api",
                        "gpu_type": actual_rt_gpu,
                        "requested_gpu_type": self.config.gpu_type,
                        "runtime_id": runtime.endpoint,
                        "runtime_name": runtime.name,
                        "endpoint": runtime.endpoint,
                        "own_endpoints": [runtime.endpoint],
                        "token_expire_time": runtime.expire_time,
                        "remote_status_path": remote_status_path,
                        "remote_outbox_dir": remote_outbox_dir,
                        "remote_receipt_path": remote_receipt_path,
                        "authorized_at": auth_grant.authorized_at,
                        "started_at_iso": boot_requested_iso,
                        "boot_requested_at_iso": boot_requested_iso,
                        "session_month": attempt_month,
                        "prior_cumulative_cu": prior_run_cu,
                        "prior_month_cu": prior_month_cu,
                        "sibling_prior_cu": attempt_sibling_prior_cu,
                        "last_session_effective_cu": 0.0,
                        "foreign_sessions_present": False,
                        "pre_sessions_snapshot": [],
                        "usage_start": usage_start_dict,
                        "watchdog_state_path": str(watchdog_state_path),
                        "max_runtime_s": int(self.config.public_api_max_runtime_s),
                        "session_cu_cap": float(self.config.public_api_session_cu_cap),
                    }
                    self._save_state(state)
            except BaseException as post_boot_exc:
                with shield_termination_signals():
                    vstop_post = self._stop_and_verify_public_api_gone(
                        session_name,
                        runtime_id=runtime.endpoint,
                        watchdog_state_path=watchdog_state_path,
                    )
                    if vstop_post.verified:
                        state["pending_session"] = None
                        state["active_session"] = None
                        self._save_state(state)
                        if isinstance(post_boot_exc, KeyboardInterrupt):
                            raise SessionCreationInterruptedError(
                                _redact_secrets(
                                    f"public_api_post_create_interrupted:{session_name}:stopped={runtime.endpoint}",
                                    extra_secrets=self._extra_secrets,
                                ),
                                session_name=session_name,
                                endpoint=runtime.endpoint,
                                own_targets_stopped=[runtime.endpoint],
                            ) from post_boot_exc
                        raise
                    self._record_unconfirmed_vm_and_raise(
                        state=state,
                        session_name=session_name,
                        endpoints=[runtime.endpoint],
                        path=("create_interrupted" if isinstance(post_boot_exc, KeyboardInterrupt) else "create_error"),
                        reason=(
                            f"public_api_post_create_cleanup_failed:{type(post_boot_exc).__name__}"
                            f":{post_boot_exc}:{vstop_post.failure_reason}"
                        ),
                        authorized_at=auth_grant.authorized_at,
                        cause=post_boot_exc,
                    )
        return True, grant_id, usage_baseline, boot_requested_mono

    def _run_public_api_l4_warmup(self, session_name: str) -> str:
        """SPEC §3.6 & Card #996 §1.2: Run `nvidia-smi` warmup up to 3 attempts verifying requested GPU.

        If GPU differs from `self.config.gpu_type` (e.g. requested A100 got L4), emits
        `gpu_type_mismatch` and raises `GpuTypeMismatchError` so `finally:` immediately shuts down
        the VM (NEVER falls back to L4 and NEVER boots a second VM).
        """
        expected_gpu = self.config.gpu_type
        max_attempts = max(1, int(self.config.public_api_warmup_max_attempts))
        timeout_s = max(1.0, float(self.config.public_api_warmup_timeout_s))
        retry_delay_s = max(0.0, float(self.config.public_api_warmup_retry_delay_s))

        self.config.stage_dir.mkdir(parents=True, exist_ok=True)
        warmup_script = self.config.stage_dir / "public_api_warmup_nvidia_smi.py"
        warmup_script.write_text(
            "import json, subprocess, sys\n"
            "proc = subprocess.run(['nvidia-smi', '--query-gpu=name', '--format=csv,noheader'], capture_output=True, text=True)\n"
            "out = (proc.stdout or '').strip()\n"
            "err = (proc.stderr or '').strip()\n"
            "if proc.returncode != 0 or not out:\n"
            "    print(json.dumps({'ok': False, 'rc': proc.returncode, 'gpu_name': out, 'stderr': err[:300]}), flush=True)\n"
            "    sys.exit(proc.returncode or 1)\n"
            "print(json.dumps({'ok': True, 'gpu_name': out}), flush=True)\n"
            "sys.exit(0)\n",
            encoding="utf-8",
        )

        last_err = ""
        for attempt in range(1, max_attempts + 1):
            t0 = self.monotonic_fn()
            try:
                rc, timed_out, out, err = self.transport.exec_script(
                    session_name,
                    warmup_script,
                    timeout=timeout_s,
                )
            except BootAbuseBlockedError:
                raise
            elapsed = max(0.0, self.monotonic_fn() - t0)
            if timed_out:
                self._record_public_api_exec_hang(
                    step="warmup_nvidia_smi",
                    hang_duration_s=elapsed if elapsed > 0.0 else timeout_s,
                    detail=f"attempt={attempt}/{max_attempts}",
                )
                last_err = f"timeout_attempt_{attempt}"
            else:
                parsed = _parse_last_json_obj(out) or {}
                gpu_name = str(parsed.get("gpu_name") or out or "").strip()
                actual_gpu = normalize_gpu_name_to_type(gpu_name)
                if rc == 0 and (parsed.get("ok") is True or actual_gpu is not None):
                    if actual_gpu != expected_gpu:
                        mismatch_msg = _redact_secrets(
                            f"gpu_type_mismatch:public_api_warmup_wrong_gpu"
                            f":expected={expected_gpu}:actual={actual_gpu or gpu_name}:gpu_name={gpu_name}",
                            extra_secrets=self._extra_secrets,
                        )
                        append_ledger_event(
                            self.config.run_dir,
                            "gpu_type_mismatch",
                            {
                                "phase": "public_api_warmup",
                                "runtime_id": self._public_api_runtime_id,
                                "session_name": session_name,
                                "requested_gpu_type": expected_gpu,
                                "actual_gpu_type": actual_gpu,
                                "gpu_name": gpu_name,
                            },
                            extra_secrets=self._extra_secrets,
                        )
                        self._emit_alert(
                            code="gpu_type_mismatch",
                            message=mismatch_msg,
                            session_name=session_name,
                            details={
                                "phase": "public_api_warmup",
                                "requested_gpu_type": expected_gpu,
                                "actual_gpu_type": actual_gpu,
                                "gpu_name": gpu_name,
                            },
                            write_ledger=False,
                        )
                        raise GpuTypeMismatchError(
                            mismatch_msg,
                            requested_gpu_type=expected_gpu,
                            actual_gpu_type=actual_gpu or gpu_name,
                        )
                    self._actual_gpu_type = actual_gpu
                    append_ledger_event(
                        self.config.run_dir,
                        "public_api_warmup_ok",
                        {
                            "runtime_id": self._public_api_runtime_id,
                            "session_name": session_name,
                            "attempt": attempt,
                            "gpu_type": actual_gpu,
                            "gpu_name": gpu_name,
                            "elapsed_s": round(elapsed, 3),
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    return gpu_name
                last_err = _redact_secrets(
                    f"rc={rc}:{err or out}", extra_secrets=self._extra_secrets
                )[-300:]

            if attempt < max_attempts and retry_delay_s > 0.0:
                self.sleep_fn(retry_delay_s)

        raise RunnerError(
            _redact_secrets(
                f"public_api_warmup_failed_after_{max_attempts}_attempts:{last_err}",
                extra_secrets=self._extra_secrets,
            )
        )

    _run_public_api_gpu_warmup = _run_public_api_l4_warmup

    def _check_remote_unpack_done(
        self,
        *,
        session_name: str,
        remote_root: str,
        expected_code_sha: str,
        expected_shim_sha: str,
        expected_inputs_sha: str,
    ) -> bool:
        """SPEC §3.6 & SA Ruling #3: Inspect `<remote_root>/work/extract.done` (or legacy `stage_unpack_done.json`)."""
        root_clean = remote_root.rstrip("/")
        for rel, local_name in (
            (STAGE_UNPACK_DONE_REL, "extract_done_check.json"),
            (STAGE_UNPACK_LEGACY_DONE_REL, "stage_unpack_done_check.json"),
        ):
            remote_marker = f"{root_clean}/{rel}"
            local_marker = self.config.run_dir / local_name
            try:
                self.transport.download_file(session_name, remote_marker, local_marker)
                doc = json.loads(local_marker.read_text(encoding="utf-8"))
            except BootAbuseBlockedError:
                raise
            except Exception:
                continue
            if (
                isinstance(doc, Mapping)
                and doc.get("ok") is True
                and str(doc.get("code_tar_sha256") or "") == expected_code_sha
                and str(doc.get("shim_tar_sha256") or "") == expected_shim_sha
                and str(doc.get("inputs_tar_sha256") or "") == expected_inputs_sha
            ):
                return True
        return False

    def _check_remote_unpack_state(
        self,
        *,
        session_name: str,
        remote_root: str,
        expected_code_sha: str,
        expected_shim_sha: str,
        expected_inputs_sha: str,
    ) -> tuple[bool, bool, bool]:
        """SA Ruling #3 (CR r4 Must-Fix 2): Return `(is_done, is_locked, query_ok)`.

        - `(True, False, True)`: `extract.done` / `stage_unpack_done.json` verified with matching SHAs.
        - `(False, True, True)`: `extract.lock` present -> extract process still running.
        - `(False, False, True)`: status query SUCCEEDED and CONFIRMED both `extract.done` and `extract.lock` absent.
        - `(False, False, False)`: status query failed transiently (disconnect/timeout) -> keep waiting!
        Raises `BootAbuseBlockedError` immediately on 403/abuse.
        """
        if self._check_remote_unpack_done(
            session_name=session_name,
            remote_root=remote_root,
            expected_code_sha=expected_code_sha,
            expected_shim_sha=expected_shim_sha,
            expected_inputs_sha=expected_inputs_sha,
        ):
            return True, False, True
        root_clean = remote_root.rstrip("/")
        try:
            work_files = self.transport.list_remote(session_name, f"{root_clean}/work")
        except BootAbuseBlockedError:
            raise
        except Exception as ls_exc:
            # `/work` is created by the unpack script itself: VM answered "no such dir" -> never started.
            return False, False, bool(getattr(ls_exc, "remote_path_missing", False))
        if "extract.done" in work_files or "stage_unpack_done.json" in work_files:
            download_had_transient_err = False
            for rel, local_name, fname in (
                (STAGE_UNPACK_DONE_REL, "extract_done_check.json", "extract.done"),
                (STAGE_UNPACK_LEGACY_DONE_REL, "stage_unpack_done_check.json", "stage_unpack_done.json"),
            ):
                if fname not in work_files:
                    continue
                local_marker = self.config.run_dir / local_name
                try:
                    self.transport.download_file(session_name, f"{root_clean}/{rel}", local_marker)
                except BootAbuseBlockedError:
                    raise
                except Exception:
                    download_had_transient_err = True
                    continue
                try:
                    doc = json.loads(local_marker.read_text(encoding="utf-8"))
                except Exception:
                    download_had_transient_err = True
                    continue
                if (
                    isinstance(doc, Mapping)
                    and doc.get("ok") is True
                    and str(doc.get("code_tar_sha256") or "") == expected_code_sha
                    and str(doc.get("shim_tar_sha256") or "") == expected_shim_sha
                    and str(doc.get("inputs_tar_sha256") or "") == expected_inputs_sha
                ):
                    return True, False, True
            if "extract.lock" in work_files:
                return False, True, True
            if download_had_transient_err:
                return False, False, False
        if "extract.lock" in work_files:
            return False, True, True
        return False, False, True

    def _check_remote_detached_job_started(
        self,
        *,
        session_name: str,
        remote_root: str,
    ) -> tuple[bool, bool]:
        """SPEC §3.6: On detached-launch exec hang, inspect remote work dir before deciding whether to resend.

        Returns `(already_started, confirmed_absent)`:
        - `(True, False)`: `status.json` or `launch_lock.json` exists for `self.config.run_key` -> DO NOT resend!
        - `(False, True)`: `list_remote(<remote_root>/work)` explicitly succeeded and neither file exists -> safe to resend.
        - `(False, False)`: inspection failed / ambiguous -> DO NOT blindly resend (fail closed!).
        """
        root_clean = remote_root.rstrip("/")
        for fname in ("status.json", "launch_lock.json"):
            local_tmp = self.config.run_dir / f"launch_check_{fname}"
            try:
                self.transport.download_file(session_name, f"{root_clean}/work/{fname}", local_tmp)
                doc = json.loads(local_tmp.read_text(encoding="utf-8"))
                if isinstance(doc, Mapping) and str(doc.get("run_key") or "").strip() == self.config.run_key:
                    return True, False
            except BootAbuseBlockedError:
                raise
            except Exception:
                continue

        try:
            work_files = self.transport.list_remote(session_name, f"{root_clean}/work")
        except BootAbuseBlockedError:
            raise
        except Exception:
            return False, False
        if "status.json" in work_files or "launch_lock.json" in work_files:
            # File appeared in `ls` (e.g. race with supervisor start) -> never launch a duplicate!
            return True, False
        return False, True

    def _check_remote_venv_setup_started(
        self,
        *,
        session_name: str,
        remote_root: str,
    ) -> tuple[bool, bool]:
        """SPEC §3.6 & SA Ruling #3: Inspect remote `venv_setup.done`, `venv_setup.lock`, and `setup_venv_status.json`."""
        root_clean = remote_root.rstrip("/")
        for rel, local_name, kind in (
            (VENV_SETUP_DONE_REL, "venv_setup_done_check.json", "done"),
            (VENV_SETUP_LOCK_REL, "venv_setup_lock_check.json", "lock"),
            (VENV_SETUP_STATUS_REL, "setup_venv_status_check.json", "status"),
        ):
            local_tmp = self.config.run_dir / local_name
            try:
                self.transport.download_file(session_name, f"{root_clean}/{rel}", local_tmp)
                if kind in ("done", "lock"):
                    return True, False
                doc = json.loads(local_tmp.read_text(encoding="utf-8"))
                if isinstance(doc, Mapping) and str(doc.get("state") or "").strip() in ("running", "completed", "failed"):
                    return True, False
            except BootAbuseBlockedError:
                raise
            except Exception:
                pass
        try:
            work_files = self.transport.list_remote(session_name, f"{root_clean}/work")
        except BootAbuseBlockedError:
            raise
        except Exception:
            return False, False
        if (
            "venv_setup.done" in work_files
            or "venv_setup.lock" in work_files
            or "setup_venv_status.json" in work_files
        ):
            return True, False
        return False, True

    def _acquire_session_with_d9_d5_guard(
        self,
        *,
        auth_grant: AuthGrant,
        session_name: str,
        state: dict[str, Any],
        remote_status_path: str,
        remote_outbox_dir: str,
        remote_receipt_path: str,
        stage_cu_cap: float | None = None,
    ) -> tuple[bool, str | None, ColabUsageSnapshot | None, float]:
        """Acquire an L4 Colab VM enforcing Wei D9×D5 (SPEC §9), Card #804, and Card #924 strict VM ownership.

        Rules (Card #924 replaces post-snapshot `[?]` auto-stop):
        - Never falls back to A100 or Modal.
        - Refuses to start or retry if `session_state.json` has an unresolved `unconfirmed` VM state.
        - Signal-safe `create_session`: on SIGTERM/SIGHUP/SIGINT during `colab new`, does NOT kill
          `colab new`; waits for it to finish or time out, stops ONLY our own VM (`session_name` or
          recorded `endpoint`), updates `session_state.json` and `cu_ledger.jsonl` under signal
          shielding, and exits cleanly.
        - Strict own-VM ownership: ONLY `name == session_name` or `endpoint in own_endpoints` may
          ever be stopped. Foreign named sessions and unowned `[?]` VMs are NEVER stopped.
        - Unconfirmed unnamed `[?]` VMs (not in `pre_create_snapshot` and not in `own_endpoints`):
          kept alive untouched, recorded as `unconfirmed` (`未確認`) with endpoint list in
          `session_state.json` and `cu_ledger.jsonl`, alerted, retries halted, and raises
          `UnconfirmedVmError`.
        """
        if self.config.boot_backend == "public_api":
            return self._acquire_session_via_public_api_with_wait(
                auth_grant=auth_grant,
                session_name=session_name,
                state=state,
                remote_status_path=remote_status_path,
                remote_outbox_dir=remote_outbox_dir,
                remote_receipt_path=remote_receipt_path,
                stage_cu_cap=stage_cu_cap,
            )
        self._check_and_block_if_unconfirmed_state(
            state,
            session_name=session_name,
            path="pre_retry",
        )
        # CR r3 F4: In legacy `cli` mode, NEVER run `colab sessions` (without `--public-api`) while
        # ANY Public API VM is still active/unclosed across `runs_root` + `sibling_runs_roots`!
        self._check_and_block_if_active_public_api_vm_present(session_name=session_name)
        # Pre-flight (Card #804 / Card #924 + CR r3 F2):
        # - Fail closed ONLY if our own `session_name` is already alive (duplicate name collision).
        # - If `list_session_entries` returns 403/abuse -> immediately write `global_block`!
        # - If foreign session(s) (e.g. research VM or pre-existing browser Colab) are already running,
        #   warn + log + record ledger event so Wei can decide, NEVER stop them, snapshot them in
        #   `pre_create_snapshot`, and continue monthly training without aborting.
        try:
            pre_entries = self.transport.list_session_entries()
        except BootAbuseBlockedError:
            raise
        except Exception as sess_exc:
            sess_abuse = None if is_non_abuse_config_403(sess_exc) else detect_boot_abuse_signal(sess_exc)
            if sess_abuse is not None:
                persisted, p_err = self._record_global_block_or_alert(
                    abuse_signal=sess_abuse,
                    reason=f"cli_preflight_sessions:{type(sess_exc).__name__}:{sess_exc}",
                    session_name=session_name,
                    backend="cli",
                    phase="cli_preflight_sessions",
                )
                msg = _redact_secrets(
                    f"BLOCKED:cli_preflight_sessions_abuse:signal={sess_abuse}:{sess_exc}"
                    + (f":封鎖沒有記到:{p_err}" if not persisted else ""),
                    extra_secrets=self._extra_secrets,
                )
                raise BootAbuseBlockedError(msg, abuse_signal=sess_abuse) from sess_exc
            raise
        pre_sessions = [
            ident
            for ident in (str(e.identifier or "").strip() for e in pre_entries)
            if ident
        ]
        own_existing = [
            e.identifier
            for e in pre_entries
            if (not e.is_unnamed_orphan) and str(e.identifier or "").strip() == session_name
        ]
        foreign_sessions = [s for s in pre_sessions if s != session_name]
        if own_existing:
            msg = f"own_session_already_active_preflight:{own_existing}"
            self._emit_alert(
                code="own_session_already_active_preflight",
                message=msg,
                session_name=session_name,
                details={
                    "own_sessions": own_existing,
                    "foreign_sessions": foreign_sessions,
                    "active_sessions": pre_sessions,
                },
            )
            raise SessionCleanupError(
                _redact_secrets(msg, extra_secrets=self._extra_secrets)
            )
        if foreign_sessions:
            msg = (
                f"pre_create_foreign_sessions_running_continuing:{foreign_sessions}"
                " (monthly training continues; foreign research VM may occupy L4 quota"
                " and cause L4 allocation failure / grant consumption under D5 —"
                " recommend stopping the foreign research VM; Wei decides)"
            )
            self._emit_alert(
                code="foreign_session_detected_preflight",
                message=msg,
                session_name=session_name,
                details={
                    "foreign_sessions": foreign_sessions,
                    "active_sessions": pre_sessions,
                    "action": "warn_and_continue",
                },
            )
            self._log(f"foreign_session_detected_preflight_continuing:{foreign_sessions}")
            append_ledger_event(
                self.config.run_dir,
                "foreign_session_detected_preflight",
                {
                    "session_name": session_name,
                    "foreign_sessions": foreign_sessions,
                    "action": "warn_and_continue",
                },
                extra_secrets=self._extra_secrets,
            )
        pre_create_snapshot: frozenset[str] = frozenset(pre_sessions)
        foreign_sessions_present = bool(foreign_sessions)
        usage_baseline: ColabUsageSnapshot | None = None
        try:
            usage_baseline = self.transport.query_usage()
        except BootAbuseBlockedError:
            raise
        except Exception as exc:
            usage_abuse = None if is_non_abuse_config_403(exc) else detect_boot_abuse_signal(exc)
            if usage_abuse is not None:
                persisted, p_err = self._record_global_block_or_alert(
                    abuse_signal=usage_abuse,
                    reason=f"cli_preflight_usage:{type(exc).__name__}:{exc}",
                    session_name=session_name,
                    backend="cli",
                    phase="cli_preflight_usage",
                )
                msg = _redact_secrets(
                    f"BLOCKED:cli_preflight_usage_abuse:signal={usage_abuse}:{exc}"
                    + (f":封鎖沒有記到:{p_err}" if not persisted else ""),
                    extra_secrets=self._extra_secrets,
                )
                raise BootAbuseBlockedError(msg, abuse_signal=usage_abuse) from exc
            self._log(f"initial_usage_query_skipped:{type(exc).__name__}:{exc}")

        # Card #921 Item 5 + CR r1 S1: Latch whether ANY confirmed foreign VM was seen before boot
        # (even if it closes during L4 503 wait before our VM is created, `usage_baseline` already
        # reflects foreign burn). Do NOT latch on unidentified `active_assignments > 0` without a
        # confirmed foreign session entry.
        foreign_vm_seen_for_cu = bool(foreign_sessions_present)

        if foreign_sessions_present:
            if usage_baseline is not None and usage_baseline.active_assignments is not None:
                baseline_active_assignments = int(usage_baseline.active_assignments)
            else:
                baseline_active_assignments = len(pre_create_snapshot)
        else:
            baseline_active_assignments = 0

        wait_start = self.monotonic_fn()
        wait_poll_interval_s = self.config.effective_gpu_wait_poll_interval_s
        wait_max_seconds = self.config.effective_gpu_wait_max_seconds
        wait_max_attempts = self.config.effective_gpu_wait_max_attempts
        retries_by_time = (
            max(0, int(wait_max_seconds // wait_poll_interval_s))
            if wait_poll_interval_s > 0
            else 0
        )
        max_total_attempts = min(wait_max_attempts, retries_by_time + 1)
        max_retries = max(0, max_total_attempts - 1)
        attempt = 0
        effective_stage_cu_cap = (
            float(stage_cu_cap) if stage_cu_cap is not None else float(self.config.stage_cu_cap)
        )

        with convert_termination_signals_to_keyboard_interrupt():
            while True:
                attempt += 1
                self._check_and_block_if_unconfirmed_state(
                    state,
                    session_name=session_name,
                    path="pre_retry",
                )
                attempt_now = self.now_fn().astimezone(timezone.utc)
                attempt_started_iso = attempt_now.isoformat()
                attempt_month = to_taipei_year_month(attempt_now)
                prior_run_cu = float(state.get("cumulative_cu") or 0.0)
                raw_monthly = state.get("monthly_cu") if isinstance(state.get("monthly_cu"), Mapping) else {}
                prior_month_cu = float(raw_monthly.get(attempt_month) or 0.0)
                current_run_month_cu: float | None = (
                    float(raw_monthly.get(attempt_month) or 0.0) if raw_monthly else None
                )
                # S1 / SPEC §9 / Card #915: Re-verify calendar-month & combined-stage CU budget before
                # EVERY `create_session` attempt using `attempt_month` (protects cross-month D9 waits).
                try:
                    attempt_budget = check_monthly_cu_budget(
                        self.config.runs_root,
                        stage=self.config.stage,
                        stage_cu_cap=effective_stage_cu_cap,
                        year_month=attempt_month,
                        current_run_key=self.config.run_key,
                        current_run_prior_cu=prior_run_cu,
                        current_run_month_cu=current_run_month_cu,
                        sibling_runs_roots=self.config.sibling_runs_roots,
                        check_sibling_locks=False,
                    )
                except (MonthlyCuBudgetExceededError, SiblingRunsRootError) as exc:
                    state["pending_session"] = None
                    self._save_state(state)
                    alert_code = (
                        "sibling_runs_root_invalid"
                        if isinstance(exc, SiblingRunsRootError)
                        else "monthly_cu_budget_exceeded"
                    )
                    self._emit_alert(
                        code=alert_code,
                        message=str(exc),
                        session_name=session_name,
                        details={"stage": self.config.stage, "year_month": attempt_month, "attempt": attempt},
                    )
                    raise

                # Card #924 Path 2 (Pre-retry check before attempt >= 2) + CR r2 F2/F3:
                # - Unified `_stop_and_verify_own_gone` on unreadable sessions / own VM / unconfirmed `[?]`.
                # - Never clear `pending_session` if verification fails or unconfirmed `[?]` exists!
                # - F3 (Wei 12/24 L4+CPU parallel): newly opened NAMED foreign VMs (e.g. `mining-cpu`)
                #   are alerted and folded into `pre_create_snapshot` / `baseline_active_assignments` /
                #   `foreign_sessions_present` without blocking L4 retry!
                if attempt > 1:
                    try:
                        retry_live_entries = self.transport.list_session_entries()
                    except Exception as rb_exc:
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        vstop_rb = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=(),
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=False,
                            ignore_not_found=True,
                            issue_initial_name_stop=False,
                            require_usage_verification=True,
                        )
                        if not vstop_rb.verified or vstop_rb.unconfirmed_unnamed:
                            unconf_eps = list(
                                dict.fromkeys([*vstop_rb.unconfirmed_unnamed, *vstop_rb.own_still_alive])
                            )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=unconf_eps,
                                path="pre_retry",
                                reason=(
                                    f"d9_l4_pre_retry_sessions_failed:{type(rb_exc).__name__}:{rb_exc}"
                                    f":{vstop_rb.failure_reason or 'unverified'}"
                                ),
                                own_targets_stopped=vstop_rb.own_targets_stopped,
                                foreign_sessions_untouched=vstop_rb.foreign_sessions,
                                authorized_at=auth_grant.authorized_at,
                                cause=rb_exc,
                            )
                        state["pending_session"] = None
                        self._save_state(state)
                        msg = f"d9_l4_pre_retry_sessions_failed:{type(rb_exc).__name__}:{rb_exc}"
                        self._emit_alert(
                            code="d9_l4_retry_readback_failed",
                            message=msg,
                            session_name=session_name,
                            details={"attempt": attempt},
                        )
                        raise D9RetryReadbackViolationError(
                            _redact_secrets(msg, extra_secrets=self._extra_secrets)
                        ) from rb_exc

                    retry_part = self._partition_session_ownership(
                        session_name,
                        retry_live_entries,
                        own_endpoints=(),
                        pre_create_snapshot=pre_create_snapshot,
                    )
                    # CR r3 F3 (Wei 12/24 "最多 L4＋CPU 各一台"):
                    # - Named foreign VM whose hardware is explicitly known & NOT L4 (e.g. CPU / T4)
                    #   -> alert, absorb into `pre_create_snapshot` & `baseline_active_assignments`, continue!
                    # - Named foreign VM that IS L4 OR has unknown hardware -> NEVER stop it, block retry!
                    new_non_l4_foreign = [
                        e.identifier
                        for e in retry_live_entries
                        if (not e.is_unnamed_orphan)
                        and e.identifier != session_name
                        and e.identifier not in pre_create_snapshot
                        and e.is_non_l4_known_hardware
                    ]
                    new_blocking_named_foreign = [
                        e.identifier
                        for e in retry_live_entries
                        if (not e.is_unnamed_orphan)
                        and e.identifier != session_name
                        and e.identifier not in pre_create_snapshot
                        and not e.is_non_l4_known_hardware
                    ]
                    if new_non_l4_foreign:
                        pre_create_snapshot = frozenset(set(pre_create_snapshot) | set(new_non_l4_foreign))
                        foreign_sessions_present = True
                        foreign_vm_seen_for_cu = True
                        baseline_active_assignments = max(
                            baseline_active_assignments + len(new_non_l4_foreign),
                            len(pre_create_snapshot),
                        )
                        self._emit_alert(
                            code="foreign_session_detected_not_stopped",
                            message=f"pre_retry_named_non_l4_foreign_sessions_absorbed:{new_non_l4_foreign}",
                            session_name=session_name,
                            details={
                                "attempt": attempt,
                                "new_named_foreign": new_non_l4_foreign,
                                "pre_create_snapshot": sorted(pre_create_snapshot),
                                "baseline_active_assignments": baseline_active_assignments,
                            },
                        )
                        self._log(
                            f"pre_retry_named_foreign_absorbed:attempt={attempt}"
                            f":new_foreign={new_non_l4_foreign}:baseline_assignments={baseline_active_assignments}"
                        )

                    if retry_part.unconfirmed_unnamed or retry_part.own_targets or new_blocking_named_foreign:
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        if new_blocking_named_foreign:
                            self._emit_alert(
                                code="foreign_session_detected_not_stopped",
                                message=(
                                    f"pre_retry_blocking_l4_or_unknown_foreign_untouched"
                                    f":{new_blocking_named_foreign}"
                                ),
                                session_name=session_name,
                                details={
                                    "attempt": attempt,
                                    "blocking_foreign_sessions": new_blocking_named_foreign,
                                },
                            )
                        vstop_pr = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=(),
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=False,
                            ignore_not_found=True,
                            issue_initial_name_stop=False,
                            require_usage_verification=True,
                        )
                        if (not vstop_pr.verified) or vstop_pr.unconfirmed_unnamed or retry_part.unconfirmed_unnamed:
                            unconf_eps = list(
                                dict.fromkeys(
                                    [
                                        *retry_part.unconfirmed_unnamed,
                                        *vstop_pr.unconfirmed_unnamed,
                                        *vstop_pr.own_still_alive,
                                    ]
                                )
                            )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=unconf_eps,
                                path="pre_retry",
                                reason=(
                                    f"d9_l4_pre_retry_unconfirmed_or_stop_failed:attempt={attempt}"
                                    f":{vstop_pr.failure_reason or 'unconfirmed_unnamed_vm'}"
                                ),
                                own_targets_stopped=vstop_pr.own_targets_stopped,
                                foreign_sessions_untouched=vstop_pr.foreign_sessions,
                                authorized_at=auth_grant.authorized_at,
                            )
                        state["pending_session"] = None
                        self._save_state(state)
                        unexpected_all = list(retry_part.own_targets) + list(new_blocking_named_foreign)
                        msg = f"d9_l4_retry_blocked_session_present:active={unexpected_all}"
                        self._emit_alert(
                            code="d9_l4_retry_blocked_session_present",
                            message=msg,
                            session_name=session_name,
                            details={
                                "attempt": attempt,
                                "unexpected_sessions": unexpected_all,
                                "active_sessions": [e.identifier for e in retry_live_entries],
                                "pre_create_snapshot": sorted(pre_create_snapshot),
                                "own_targets_stopped": list(vstop_pr.own_targets_stopped),
                                "foreign_sessions_untouched": list(vstop_pr.foreign_sessions),
                            },
                        )
                        raise D9RetryReadbackViolationError(
                            _redact_secrets(msg, extra_secrets=self._extra_secrets)
                        )

                    # CR r3 Suggestion 1: If a previously tracked foreign CPU VM closed while waiting,
                    # shrink `pre_create_snapshot` & recompute `baseline_active_assignments` downward
                    # so a hidden VM on the next attempt cannot hide under the closed CPU VM's quota!
                    live_retry_keys = {e.identifier for e in retry_live_entries} | {
                        e.endpoint for e in retry_live_entries if e.endpoint
                    }
                    vanished_foreign = [s for s in pre_create_snapshot if s not in live_retry_keys]
                    if vanished_foreign:
                        pre_create_snapshot = frozenset(
                            s for s in pre_create_snapshot if s in live_retry_keys
                        )
                        foreign_sessions_present = bool(pre_create_snapshot)
                        baseline_active_assignments = max(
                            len(pre_create_snapshot),
                            baseline_active_assignments - len(vanished_foreign),
                        )
                        self._log(
                            f"pre_retry_vanished_foreign_recomputed:attempt={attempt}"
                            f":vanished={vanished_foreign}:baseline_assignments={baseline_active_assignments}"
                        )

                attempt_sibling_prior_cu = float(attempt_budget.get("sibling_same_stage_cu") or 0.0)
                attempt_sibling_by_root = dict(attempt_budget.get("sibling_same_stage_by_root") or {})
                usage_start_dict = (
                    {
                        "remaining_cu": usage_baseline.remaining_cu,
                        "used_cu": usage_baseline.used_cu,
                    }
                    if usage_baseline is not None
                    else None
                )
                # Wei 12/26 AQ + Card #1040 Boot Rules (daily cap 18/day Taipei / 18/day Google LA /
                # 6/4h rolling, 40–50m global cooldown, fail-closed shared `boot_attempts.jsonl` with
                # `fcntl.flock`, global 403/abuse stop) BEFORE EVERY `colab new`!
                boot_ledger_path_cli = resolve_boot_attempts_ledger_path(self.config.boot_attempts_ledger)
                boot_card_label_cli = str(self.config.boot_card_id or self.config.run_key or "r33")
                try:
                    reserved_cli_boot = reserve_boot_attempt(
                        boot_ledger_path_cli,
                        now_utc=attempt_now,
                        card=boot_card_label_cli,
                        run_key=self.config.run_key,
                        machine_type=self.config.gpu_type,
                        backend="cli",
                        daily_cap=int(self.config.boot_daily_cap),
                        cooldown_s=float(self.config.boot_cooldown_s),
                    )
                except BootLedgerError as ble:
                    state["pending_session"] = None
                    self._save_state(state)
                    self._emit_alert(
                        code=("boot_abuse_blocked" if isinstance(ble, BootAbuseBlockedError) else "boot_throttled"),
                        message=_redact_secrets(str(ble), extra_secrets=self._extra_secrets),
                        session_name=session_name,
                        details={
                            "backend": "cli",
                            "attempt": attempt,
                            "ledger_path": str(boot_ledger_path_cli),
                        },
                    )
                    raise

                state["pending_session"] = {
                    "session_name": session_name,
                    "gpu_type": self.config.gpu_type,
                    "requested_gpu_type": self.config.gpu_type,
                    "grant_id": auth_grant.grant_id,
                    "attempt": attempt,
                    "started_at_iso": attempt_started_iso,
                    "session_month": attempt_month,
                    "prior_cumulative_cu": prior_run_cu,
                    "prior_month_cu": prior_month_cu,
                    "sibling_prior_cu": attempt_sibling_prior_cu,
                    "sibling_prior_cu_by_root": attempt_sibling_by_root,
                    "pre_sessions_snapshot": sorted(pre_create_snapshot),
                    "foreign_sessions_present": bool(foreign_sessions_present or foreign_vm_seen_for_cu),
                    "usage_start": usage_start_dict,
                }
                self._save_state(state)

                try:
                    with self._colab_boot_managed_guard():
                        create_res = self.transport.create_session(session_name, gpu_type=self.config.gpu_type)
                except (SessionCreationInterruptedError, KeyboardInterrupt) as intr_exc:
                    try:
                        record_boot_attempt_outcome(
                            reserved_cli_boot,
                            now_utc=self.now_fn().astimezone(timezone.utc),
                            status="interrupted",
                            result=_redact_secrets(
                                f"{type(intr_exc).__name__}:{intr_exc}",
                                extra_secrets=self._extra_secrets,
                            ),
                            blocked=False,
                        )
                    except Exception:
                        pass
                    # Card #924 §2.1 + CR r1 F2/F3: Signal arrived during `create_session`.
                    # - If `colab new` returned rc==0 (definitive): verify stop via `_stop_and_verify_own_gone`
                    #   (with stop retries + sessions & usage check). Only clear `pending_session` and write
                    #   `confirmed` when positively verified!
                    # - If `colab new` had NO definitive result (timed out, rc!=0, backend "timed out",
                    #   or interrupted before exit): run F2 settle-polls (`_settle_uncertain_create_session`).
                    #   If still unseen/unverified after settle window, KEEP `pending_session`, write
                    #   `unconfirmed` (NEVER `confirmed`), and raise `UnconfirmedVmError`!
                    with shield_termination_signals():
                        pending_doc = (
                            dict(state["pending_session"])
                            if isinstance(state.get("pending_session"), Mapping)
                            else {"session_name": session_name, "started_at_iso": attempt_started_iso}
                        )
                        if isinstance(intr_exc, SessionCreationInterruptedError):
                            recorded_ep = str(intr_exc.endpoint or "").strip() or None
                            already_stopped = list(intr_exc.own_targets_stopped)
                            stop_err = intr_exc.stop_error
                            sig_detail = intr_exc.signal_detail
                            new_completed = intr_exc.colab_new_completed
                            new_rc = intr_exc.colab_new_returncode
                            new_timed_out = intr_exc.colab_new_timed_out
                        else:
                            recorded_ep = None
                            already_stopped = []
                            stop_err = None
                            sig_detail = _redact_secrets(
                                f"{type(intr_exc).__name__}:{intr_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                            new_completed = False
                            new_rc = None
                            new_timed_out = False

                        own_eps: tuple[str, ...] = (recorded_ep,) if recorded_ep else ()
                        if recorded_ep and isinstance(state.get("pending_session"), dict):
                            state["pending_session"]["endpoint"] = recorded_ep
                            state["pending_session"]["own_endpoints"] = [recorded_ep]
                            pending_doc["endpoint"] = recorded_ep
                            pending_doc["own_endpoints"] = [recorded_ep]
                            self._save_state(state)

                        definitive_success = bool(new_completed and new_rc == 0 and not new_timed_out)
                        if definitive_success:
                            vstop = self._stop_and_verify_own_gone(
                                session_name,
                                own_endpoints=own_eps,
                                pre_create_snapshot=pre_create_snapshot,
                                own_vm_identified=bool(own_eps),
                                ignore_not_found=True,
                                issue_initial_name_stop=(not already_stopped or bool(stop_err)),
                                require_usage_verification=True,
                                initial_stop_error=stop_err,
                                initial_stopped_targets=already_stopped,
                            )
                            confirmed_clean = vstop.verified and (not vstop.unconfirmed_unnamed)
                        else:
                            try:
                                confirmed_clean, vstop = self._settle_uncertain_create_session(
                                    session_name=session_name,
                                    own_endpoints=own_eps,
                                    pre_create_snapshot=pre_create_snapshot,
                                    already_stopped=already_stopped,
                                    initial_stop_error=stop_err,
                                )
                            except BootAbuseBlockedError as settle_abuse_exc:
                                if not auth_grant.consumed:
                                    self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                                state["vm_verification_status"] = "unconfirmed"
                                state["unconfirmed_vm"] = {
                                    "status": "unconfirmed",
                                    "label_zh": "未確認",
                                    "endpoints": list(own_eps),
                                    "path": "create_interrupted",
                                    "reason": _redact_secrets(
                                        f"settle_uncertain_create_abuse:{settle_abuse_exc}",
                                        extra_secrets=self._extra_secrets,
                                    ),
                                    "session_name": session_name,
                                    "detected_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                                    "action_required": "inspect_colab_sessions_confirm_vm_ownership_then_clear_unconfirmed_vm",
                                }
                                self._save_state(state)
                                raise

                        all_stopped = list(vstop.own_targets_stopped)
                        own_still_alive = list(vstop.own_still_alive)
                        final_unconfirmed = list(vstop.unconfirmed_unnamed)
                        final_foreign = list(vstop.foreign_sessions)

                        if not auth_grant.consumed:
                            self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        had_own_vm = bool(all_stopped or own_still_alive or definitive_success)
                        reconciled = self._reconcile_unclosed_session_cu(
                            state=state,
                            session_doc=pending_doc,
                            stage_cu_cap=effective_stage_cu_cap,
                            reason="create_session_signal_interrupted",
                            usage_only_if_no_vm=(not had_own_vm),
                        )
                        if confirmed_clean:
                            state["pending_session"] = None
                        state["active_session"] = None
                        state["last_interrupted_create"] = {
                            "session_name": session_name,
                            "endpoint": recorded_ep,
                            "signal_detail": sig_detail,
                            "colab_new_completed": new_completed,
                            "colab_new_returncode": new_rc,
                            "colab_new_timed_out": new_timed_out,
                            "own_targets_stopped": all_stopped,
                            "own_still_alive": own_still_alive,
                            "foreign_sessions_untouched": final_foreign,
                            "unconfirmed_endpoints": final_unconfirmed,
                            "verification_status": "confirmed" if confirmed_clean else "unconfirmed",
                            "failure_reason": vstop.failure_reason,
                            "interrupted_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                        }
                        if final_foreign:
                            self._emit_alert(
                                code="foreign_session_detected_not_stopped",
                                message=f"create_interrupted_foreign_sessions_untouched:{final_foreign}",
                                session_name=session_name,
                                details={
                                    "foreign_sessions": final_foreign,
                                    "own_targets_stopped": all_stopped,
                                },
                            )
                        if not confirmed_clean:
                            # F2/F3: NEVER write `confirmed` and NEVER clear `pending_session`!
                            unconf_eps = list(dict.fromkeys([*final_unconfirmed, *own_still_alive]))
                            unconf_reason = (
                                f"create_session_interrupted_unconfirmed:{sig_detail}"
                                f":{vstop.failure_reason or 'uncertain_vm_state'}"
                            )
                            append_ledger_event(
                                self.config.run_dir,
                                "session_create_interrupted",
                                {
                                    "session_name": session_name,
                                    "endpoint": recorded_ep,
                                    "signal_detail": sig_detail,
                                    "colab_new_completed": new_completed,
                                    "colab_new_returncode": new_rc,
                                    "colab_new_timed_out": new_timed_out,
                                    "own_targets_stopped": all_stopped,
                                    "own_still_alive": own_still_alive,
                                    "foreign_sessions_untouched": final_foreign,
                                    "unconfirmed_endpoints": unconf_eps,
                                    "verification_status": "unconfirmed",
                                    "failure_reason": vstop.failure_reason,
                                    **reconciled.to_dict(),
                                },
                                extra_secrets=self._extra_secrets,
                            )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=unconf_eps,
                                path="create_interrupted",
                                reason=unconf_reason,
                                own_targets_stopped=all_stopped,
                                foreign_sessions_untouched=final_foreign,
                                authorized_at=auth_grant.authorized_at,
                                cause=intr_exc,
                            )

                        self._save_state(state)
                        append_ledger_event(
                            self.config.run_dir,
                            "session_create_interrupted",
                            {
                                "session_name": session_name,
                                "endpoint": recorded_ep,
                                "signal_detail": sig_detail,
                                "colab_new_completed": new_completed,
                                "colab_new_returncode": new_rc,
                                "colab_new_timed_out": new_timed_out,
                                "own_targets_stopped": all_stopped,
                                "own_still_alive": own_still_alive,
                                "foreign_sessions_untouched": final_foreign,
                                "verification_status": "confirmed",
                                "stop_error": None,
                                **reconciled.to_dict(),
                            },
                            extra_secrets=self._extra_secrets,
                        )
                        self._emit_alert(
                            code="session_create_interrupted",
                            message=_redact_secrets(
                                f"session_create_interrupted:{session_name}:signal={sig_detail}"
                                f":stopped={all_stopped}:own_still_alive={own_still_alive}",
                                extra_secrets=self._extra_secrets,
                            ),
                            session_name=session_name,
                            details={
                                "signal_detail": sig_detail,
                                "own_targets_stopped": all_stopped,
                                "own_still_alive": own_still_alive,
                                "foreign_sessions_untouched": final_foreign,
                            },
                            write_ledger=False,
                        )
                        if isinstance(intr_exc, SessionCreationInterruptedError):
                            raise
                        raise SessionCreationInterruptedError(
                            _redact_secrets(
                                f"colab_new_interrupted:{session_name}:signal={sig_detail}:stopped={all_stopped}",
                                extra_secrets=self._extra_secrets,
                            ),
                            session_name=session_name,
                            endpoint=recorded_ep,
                            signal_detail=sig_detail,
                            colab_new_completed=new_completed,
                            colab_new_returncode=new_rc,
                            colab_new_timed_out=new_timed_out,
                            own_targets_stopped=all_stopped,
                            stop_error=None,
                        ) from intr_exc

                except GpuUnavailableError as exc:
                    cli_abuse_sig = detect_boot_abuse_signal(exc)
                    try:
                        record_boot_attempt_outcome(
                            reserved_cli_boot,
                            now_utc=self.now_fn().astimezone(timezone.utc),
                            status=("blocked" if cli_abuse_sig else STATUS_GPU_UNAVAILABLE),
                            result=_redact_secrets(
                                f"{type(exc).__name__}:{exc}",
                                extra_secrets=self._extra_secrets,
                            ),
                            blocked=bool(cli_abuse_sig),
                            abuse_signal=cli_abuse_sig,
                        )
                    except Exception:
                        pass
                    if cli_abuse_sig is not None:
                        state["pending_session"] = None
                        self._save_state(state)
                        msg = _redact_secrets(
                            f"BLOCKED:cli_boot_abuse_detected:signal={cli_abuse_sig}:{exc}",
                            extra_secrets=self._extra_secrets,
                        )
                        self._emit_alert(
                            code="boot_abuse_blocked",
                            message=msg,
                            session_name=session_name,
                            details={
                                "backend": "cli",
                                "abuse_signal": cli_abuse_sig,
                                "ledger_path": str(boot_ledger_path_cli),
                            },
                        )
                        raise BootAbuseBlockedError(msg, abuse_signal=cli_abuse_sig) from exc
                    # Mandatory Wei D9×D5 readback guard + Card #924 CR r2 F2/F3 strict VM ownership:
                    # - Unreadable `sessions`/`usage`, stop failure, or `active_assignments` mismatch:
                    #   KEEP `pending_session` and record `unconfirmed` so next startup opens 0 VMs!
                    # - Own session present -> `_stop_and_verify_own_gone(..., require_usage_verification=True)`.
                    # - Unconfirmed unnamed `[?]` (L4, T4, or any GPU) -> NEVER stop! KEEP `pending_session`,
                    #   record `unconfirmed` in state & ledger with endpoint list, alert, halt retries, raise!
                    # - F3 (Wei 12/24 L4+CPU parallel): new NAMED foreign VM (e.g. `mining-cpu`) -> NEVER stop,
                    #   alert, fold into `pre_create_snapshot` / `baseline_active_assignments` / `foreign_sessions_present`,
                    #   and continue waiting/retrying L4!
                    try:
                        live_entries = self.transport.list_session_entries()
                        live_sessions = [e.identifier for e in live_entries]
                    except Exception as rb_exc:
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        vstop_rb = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=(),
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=False,
                            ignore_not_found=True,
                            issue_initial_name_stop=False,
                            require_usage_verification=True,
                        )
                        if not vstop_rb.verified or vstop_rb.unconfirmed_unnamed:
                            unconf_eps = list(
                                dict.fromkeys([*vstop_rb.unconfirmed_unnamed, *vstop_rb.own_still_alive])
                            )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=unconf_eps,
                                path="pre_retry",
                                reason=(
                                    f"d9_l4_retry_readback_sessions_failed:{type(rb_exc).__name__}:{rb_exc}"
                                    f":{vstop_rb.failure_reason or 'unverified'}"
                                ),
                                own_targets_stopped=vstop_rb.own_targets_stopped,
                                foreign_sessions_untouched=vstop_rb.foreign_sessions,
                                authorized_at=auth_grant.authorized_at,
                                cause=rb_exc,
                            )
                        state["pending_session"] = None
                        self._save_state(state)
                        msg = f"d9_l4_retry_readback_sessions_failed:{type(rb_exc).__name__}:{rb_exc}"
                        self._emit_alert(
                            code="d9_l4_retry_readback_failed",
                            message=msg,
                            session_name=session_name,
                            details={"attempt": attempt},
                        )
                        raise D9RetryReadbackViolationError(_redact_secrets(msg, extra_secrets=self._extra_secrets)) from rb_exc

                    rb_part = self._partition_session_ownership(
                        session_name,
                        live_entries,
                        own_endpoints=(),
                        pre_create_snapshot=pre_create_snapshot,
                    )
                    # CR r3 F3: Only absorb named foreign VMs with known non-L4 hardware (e.g. CPU/T4).
                    # Another L4 or unknown-hardware named VM blocks retry (NEVER stopped!).
                    new_non_l4_foreign = [
                        e.identifier
                        for e in live_entries
                        if (not e.is_unnamed_orphan)
                        and e.identifier != session_name
                        and e.identifier not in pre_create_snapshot
                        and e.is_non_l4_known_hardware
                    ]
                    new_blocking_named_foreign = [
                        e.identifier
                        for e in live_entries
                        if (not e.is_unnamed_orphan)
                        and e.identifier != session_name
                        and e.identifier not in pre_create_snapshot
                        and not e.is_non_l4_known_hardware
                    ]
                    if new_non_l4_foreign:
                        pre_create_snapshot = frozenset(set(pre_create_snapshot) | set(new_non_l4_foreign))
                        foreign_sessions_present = True
                        foreign_vm_seen_for_cu = True
                        baseline_active_assignments = max(
                            baseline_active_assignments + len(new_non_l4_foreign),
                            len(pre_create_snapshot),
                        )
                        if isinstance(state.get("pending_session"), dict):
                            state["pending_session"]["pre_sessions_snapshot"] = sorted(pre_create_snapshot)
                            state["pending_session"]["foreign_sessions_present"] = True
                            self._save_state(state)
                        self._emit_alert(
                            code="foreign_session_detected_not_stopped",
                            message=f"d9_l4_retry_named_non_l4_foreign_sessions_absorbed:{new_non_l4_foreign}",
                            session_name=session_name,
                            details={
                                "attempt": attempt,
                                "new_named_foreign": new_non_l4_foreign,
                                "pre_create_snapshot": sorted(pre_create_snapshot),
                                "baseline_active_assignments": baseline_active_assignments,
                            },
                        )

                    if rb_part.unconfirmed_unnamed:
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        vstop_unc = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=(),
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=False,
                            ignore_not_found=True,
                            issue_initial_name_stop=False,
                            require_usage_verification=False,
                        )
                        unconf_eps = list(
                            dict.fromkeys(
                                [
                                    *rb_part.unconfirmed_unnamed,
                                    *vstop_unc.unconfirmed_unnamed,
                                    *vstop_unc.own_still_alive,
                                ]
                            )
                        )
                        # F2: KEEP `pending_session` intact when unconfirmed!
                        self._record_unconfirmed_vm_and_raise(
                            state=state,
                            session_name=session_name,
                            endpoints=unconf_eps,
                            path="pre_retry",
                            reason=f"d9_l4_retry_unconfirmed_unnamed_vm:attempt={attempt}:{exc}",
                            own_targets_stopped=vstop_unc.own_targets_stopped,
                            foreign_sessions_untouched=vstop_unc.foreign_sessions,
                            authorized_at=auth_grant.authorized_at,
                            cause=exc,
                        )

                    if rb_part.own_targets or new_blocking_named_foreign:
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        if new_blocking_named_foreign:
                            self._emit_alert(
                                code="foreign_session_detected_not_stopped",
                                message=(
                                    f"d9_l4_retry_blocking_l4_or_unknown_foreign_untouched"
                                    f":{new_blocking_named_foreign}"
                                ),
                                session_name=session_name,
                                details={
                                    "attempt": attempt,
                                    "blocking_foreign_sessions": new_blocking_named_foreign,
                                },
                            )
                        vstop_own = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=(),
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=False,
                            ignore_not_found=True,
                            issue_initial_name_stop=False,
                            require_usage_verification=True,
                        )
                        if not vstop_own.verified or vstop_own.unconfirmed_unnamed:
                            # F2: Own VM found after 503 and `colab stop` / verify FAILED -> KEEP `pending_session`
                            # and mark `unconfirmed` so next startup opens 0 VMs!
                            unconf_eps = list(
                                dict.fromkeys([*vstop_own.unconfirmed_unnamed, *vstop_own.own_still_alive])
                            )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=unconf_eps,
                                path="pre_retry",
                                reason=(
                                    f"d9_l4_retry_own_vm_stop_unverified:attempt={attempt}"
                                    f":{vstop_own.failure_reason or 'stop_failed'}"
                                ),
                                own_targets_stopped=vstop_own.own_targets_stopped,
                                foreign_sessions_untouched=vstop_own.foreign_sessions,
                                authorized_at=auth_grant.authorized_at,
                                cause=exc,
                            )
                        state["pending_session"] = None
                        self._save_state(state)
                        unexpected_all = list(rb_part.own_targets) + list(new_blocking_named_foreign)
                        msg = f"d9_l4_retry_blocked_session_present:active={unexpected_all}"
                        self._emit_alert(
                            code="d9_l4_retry_blocked_session_present",
                            message=msg,
                            session_name=session_name,
                            details={
                                "attempt": attempt,
                                "unexpected_sessions": unexpected_all,
                                "active_sessions": live_sessions,
                                "pre_create_snapshot": sorted(pre_create_snapshot),
                                "own_targets_stopped": list(vstop_own.own_targets_stopped),
                                "foreign_sessions_untouched": list(vstop_own.foreign_sessions),
                            },
                        )
                        raise D9RetryReadbackViolationError(_redact_secrets(msg, extra_secrets=self._extra_secrets)) from exc

                    try:
                        usage_after = self.transport.query_usage()
                    except Exception as rb_exc:
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        # F2: Cannot read `colab usage` after 503 -> KEEP `pending_session` & mark `unconfirmed`!
                        self._record_unconfirmed_vm_and_raise(
                            state=state,
                            session_name=session_name,
                            endpoints=(),
                            path="pre_retry",
                            reason=f"d9_l4_retry_readback_usage_failed:{type(rb_exc).__name__}:{rb_exc}",
                            foreign_sessions_untouched=rb_part.foreign_sessions,
                            authorized_at=auth_grant.authorized_at,
                            cause=rb_exc,
                        )

                    delta = usage_after.delta_from(usage_baseline) if usage_baseline is not None else None
                    assignments_increased = (
                        usage_after.active_assignments is not None
                        and usage_after.active_assignments > baseline_active_assignments
                    )
                    if foreign_sessions_present:
                        elapsed_since_baseline_s = max(0.0, self.monotonic_fn() - wait_start)
                        foreign_count = max(1, len(pre_create_snapshot))
                        reported_rate = max(
                            float(usage_after.usage_rate_hourly or 0.0),
                            float(usage_baseline.usage_rate_hourly or 0.0) if usage_baseline is not None else 0.0,
                        )
                        foreign_rate_cu_per_hr = max(
                            resolve_gpu_cu_per_hour(self.config.gpu_type) * foreign_count,
                            reported_rate,
                        )
                        foreign_burn_allowance_cu: float | None = round(
                            compute_wall_cu(elapsed_since_baseline_s, rate_cu_per_hour=foreign_rate_cu_per_hr)
                            + (0.5 * foreign_count),
                            6,
                        )
                        unexpected_balance_drop = (
                            delta is not None and delta > foreign_burn_allowance_cu
                        )
                        cu_charged = (
                            usage_baseline is None
                            or assignments_increased
                            or unexpected_balance_drop
                        )
                    else:
                        foreign_burn_allowance_cu = None
                        cu_charged = (
                            usage_baseline is None
                            or usage_after.balance_decreased_from(usage_baseline)
                            or assignments_increased
                        )
                    if cu_charged:
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        msg = (
                            f"d9_l4_retry_blocked_cu_charged:delta={delta}"
                            f":active_assignments={usage_after.active_assignments}"
                            f":baseline_assignments={baseline_active_assignments}"
                            f":baseline_known={usage_baseline is not None}"
                        )
                        # F2: Sessions empty/unchanged while `active_assignments` jumped or CU charged ->
                        # KEEP `pending_session` and persist `unconfirmed_vm` so next startup opens 0 VMs!
                        clean_msg = _redact_secrets(msg, extra_secrets=self._extra_secrets)
                        with shield_termination_signals():
                            state["vm_verification_status"] = "unconfirmed"
                            state["unconfirmed_vm"] = {
                                "status": "unconfirmed",
                                "label_zh": "未確認",
                                "endpoints": [],
                                "path": "pre_retry",
                                "reason": clean_msg,
                                "session_name": session_name,
                                "detected_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                                "action_required": (
                                    "inspect_colab_sessions_confirm_vm_ownership_then_clear_unconfirmed_vm"
                                    "_and_pending_session"
                                ),
                            }
                            self._save_state(state)
                            append_ledger_event(
                                self.config.run_dir,
                                "unconfirmed_unnamed_vm",
                                {
                                    "verification_status": "unconfirmed",
                                    "label_zh": "未確認",
                                    "unconfirmed_endpoints": [],
                                    "path": "pre_retry",
                                    "reason": clean_msg,
                                    "session_name": session_name,
                                },
                                extra_secrets=self._extra_secrets,
                            )
                        self._emit_alert(
                            code="d9_l4_retry_blocked_cu_charged",
                            message=msg,
                            session_name=session_name,
                            details={
                                "attempt": attempt,
                                "delta_cu": delta,
                                "active_assignments": usage_after.active_assignments,
                                "baseline_active_assignments": baseline_active_assignments,
                                "foreign_sessions_present": foreign_sessions_present,
                                "foreign_burn_allowance_cu": foreign_burn_allowance_cu,
                                "verification_status": "unconfirmed",
                            },
                        )
                        raise D9RetryReadbackViolationError(clean_msg) from exc

                    # Verified 0 unexpected active sessions and no unexpected CU charged -> grant NOT consumed; eligible for wait retry.
                    self._log(
                        f"gpu_unavailable_readback_clean:gpu_type={self.config.gpu_type}:attempt={attempt}"
                        f":unexpected_sessions=0:cu_delta={delta}"
                        f":foreign_sessions_present={foreign_sessions_present}"
                    )
                    append_ledger_event(
                        self.config.run_dir,
                        "gpu_unavailable_retry_wait",
                        {
                            "gpu_type": self.config.gpu_type,
                            "attempt": attempt,
                            "max_retries": max_retries,
                            "detail": str(exc),
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    # S3: Waiting heartbeat is best-effort so transient GCS outage never aborts wait or leaks pending_session.
                    try:
                        self.heartbeat_writer.write(
                            cohort_id=self.config.cohort_id,
                            stage=STAGE_WAITING_GPU_CAPACITY,
                            run_key=self.config.run_key,
                            authorized_at=auth_grant.authorized_at,
                            cu_used=float(state.get("cumulative_cu") or 0.0),
                            detail=f"gpu_unavailable_attempt_{attempt}:{self.config.gpu_type}",
                        )
                    except Exception as hb_exc:
                        self._log(f"gpu_wait_heartbeat_transient_error:{type(hb_exc).__name__}:{hb_exc}")

                    elapsed = self.monotonic_fn() - wait_start
                    retries_done = attempt - 1
                    if elapsed >= wait_max_seconds or retries_done >= max_retries:
                        state["pending_session"] = None
                        self._save_state(state)
                        self._log(
                            f"{STATUS_GPU_UNAVAILABLE}:gpu_type={self.config.gpu_type}"
                            f":elapsed_s={round(elapsed, 1)}:attempts={attempt}"
                        )
                        self._emit_alert(
                            code=STATUS_GPU_UNAVAILABLE,
                            message=(
                                f"gpu_unavailable:{self.config.gpu_type}"
                                f":after_{attempt}_attempts_{round(elapsed, 1)}s"
                            ),
                            session_name=session_name,
                            details={
                                "gpu_type": self.config.gpu_type,
                                "elapsed_s": round(elapsed, 3),
                                "attempts": attempt,
                            },
                        )
                        append_ledger_event(
                            self.config.run_dir,
                            STATUS_GPU_UNAVAILABLE,
                            {
                                "gpu_type": self.config.gpu_type,
                                "elapsed_s": round(elapsed, 3),
                                "attempts": attempt,
                            },
                            extra_secrets=self._extra_secrets,
                        )
                        return False, None, usage_baseline, 0.0

                    remaining = max(0.0, wait_max_seconds - elapsed)
                    sleep_s = min(wait_poll_interval_s, remaining)
                    if sleep_s > 0.0:
                        try:
                            self.sleep_fn(sleep_s)
                        except KeyboardInterrupt as sleep_intr:
                            with shield_termination_signals():
                                state["pending_session"] = None
                                self._save_state(state)
                                sig_detail = _redact_secrets(
                                    f"{type(sleep_intr).__name__}:{sleep_intr}",
                                    extra_secrets=self._extra_secrets,
                                )
                                append_ledger_event(
                                    self.config.run_dir,
                                    "session_create_interrupted",
                                    {
                                        "session_name": session_name,
                                        "signal_detail": sig_detail,
                                        "phase": "l4_wait_sleep",
                                        "own_targets_stopped": [],
                                        "verification_status": "confirmed",
                                    },
                                    extra_secrets=self._extra_secrets,
                                )
                                raise SessionCreationInterruptedError(
                                    _redact_secrets(
                                        f"colab_l4_wait_interrupted:{session_name}:signal={sig_detail}",
                                        extra_secrets=self._extra_secrets,
                                    ),
                                    session_name=session_name,
                                    signal_detail=sig_detail,
                                ) from sleep_intr
                    continue

                except Exception as exc:
                    # Non-capacity failure (e.g. SessionCreationTimeoutError, connection reset, HTTP 400, 403/abuse):
                    # Record outcome in shared boot ledger (marking BLOCKED on 403/abuse), consume grant,
                    # and apply unified F2/F3/S4 verification!
                    cli_abuse_sig = detect_boot_abuse_signal(exc)
                    cli_block_persisted = True
                    cli_block_persist_err: str | None = None
                    try:
                        record_boot_attempt_outcome(
                            reserved_cli_boot,
                            now_utc=self.now_fn().astimezone(timezone.utc),
                            status=("blocked" if cli_abuse_sig else "failed"),
                            result=_redact_secrets(
                                f"{type(exc).__name__}:{exc}",
                                extra_secrets=self._extra_secrets,
                            ),
                            blocked=bool(cli_abuse_sig),
                            abuse_signal=cli_abuse_sig,
                        )
                    except Exception as cli_lw_exc:
                        if cli_abuse_sig is not None:
                            cli_block_persisted = False
                            cli_block_persist_err = _redact_secrets(
                                f"{type(cli_lw_exc).__name__}:{cli_lw_exc}",
                                extra_secrets=self._extra_secrets,
                            )
                            loud_msg = (
                                f"BLOCKED:封鎖沒有記到 (boot_ledger_block_persist_failed)"
                                f":phase=cli_boot_error:signal={cli_abuse_sig}"
                                f":ledger={boot_ledger_path_cli}:write_error={cli_block_persist_err}"
                            )
                            self._log(loud_msg)
                            self._emit_alert(
                                code="boot_ledger_block_persist_failed",
                                message=loud_msg,
                                session_name=session_name,
                                details={
                                    "block_persisted": False,
                                    "phase": "cli_boot_error",
                                    "abuse_signal": cli_abuse_sig,
                                    "ledger_path": str(boot_ledger_path_cli),
                                    "write_error": cli_block_persist_err,
                                },
                            )
                    if cli_abuse_sig is not None:
                        self._emit_alert(
                            code="boot_abuse_blocked",
                            message=_redact_secrets(
                                f"BLOCKED:cli_boot_abuse_detected:signal={cli_abuse_sig}:{exc}"
                                + (f":封鎖沒有記到:{cli_block_persist_err}" if not cli_block_persisted else ""),
                                extra_secrets=self._extra_secrets,
                            ),
                            session_name=session_name,
                            details={
                                "backend": "cli",
                                "abuse_signal": cli_abuse_sig,
                                "block_persisted": cli_block_persisted,
                                "ledger_path": str(boot_ledger_path_cli),
                            },
                        )
                    with shield_termination_signals():
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        is_uncertain_outcome = not self._is_definitive_create_rejection(exc)
                        if is_uncertain_outcome:
                            # F2 + S4: Timeout OR dropped connection / ambiguous error without clear HTTP 4xx ->
                            # run 60s settle-poll window checking BOTH `colab sessions` AND `colab usage`.
                            # Only clear `pending_session` if our own VM was positively identified & stopped;
                            # otherwise KEEP `pending_session`, write `unconfirmed`, and raise `UnconfirmedVmError`!
                            try:
                                confirmed_own_stopped, settle_res = self._settle_uncertain_create_session(
                                    session_name=session_name,
                                    own_endpoints=(),
                                    pre_create_snapshot=pre_create_snapshot,
                                )
                            except BootAbuseBlockedError as settle_abuse_exc:
                                state["vm_verification_status"] = "unconfirmed"
                                state["unconfirmed_vm"] = {
                                    "status": "unconfirmed",
                                    "label_zh": "未確認",
                                    "endpoints": [],
                                    "path": "create_error",
                                    "reason": _redact_secrets(
                                        f"settle_uncertain_create_abuse:{settle_abuse_exc}",
                                        extra_secrets=self._extra_secrets,
                                    ),
                                    "session_name": session_name,
                                    "detected_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                                    "action_required": "inspect_colab_sessions_confirm_vm_ownership_then_clear_unconfirmed_vm",
                                }
                                self._save_state(state)
                                raise
                            if settle_res.foreign_sessions:
                                self._emit_alert(
                                    code="foreign_session_detected_not_stopped",
                                    message=f"create_timeout_foreign_sessions_untouched:{list(settle_res.foreign_sessions)}",
                                    session_name=session_name,
                                    details={
                                        "foreign_sessions": list(settle_res.foreign_sessions),
                                        "own_targets_stopped": list(settle_res.own_targets_stopped),
                                    },
                                )
                            if not confirmed_own_stopped:
                                unconf_eps = list(
                                    dict.fromkeys([*settle_res.unconfirmed_unnamed, *settle_res.own_still_alive])
                                )
                                self._record_unconfirmed_vm_and_raise(
                                    state=state,
                                    session_name=session_name,
                                    endpoints=unconf_eps,
                                    path="create_error",
                                    reason=f"{type(exc).__name__}:{exc}:{settle_res.failure_reason or 'uncertain_timeout'}",
                                    own_targets_stopped=settle_res.own_targets_stopped,
                                    foreign_sessions_untouched=settle_res.foreign_sessions,
                                    authorized_at=auth_grant.authorized_at,
                                    cause=exc,
                                )
                            state["pending_session"] = None
                            self._save_state(state)
                            raise

                        # Definitive non-timeout error (e.g. HTTP 400 accelerator entitlement rejection):
                        # Still verify via `_stop_and_verify_own_gone` before clearing `pending_session`.
                        vstop = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=(),
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=False,
                            ignore_not_found=True,
                            issue_initial_name_stop=False,
                            require_usage_verification=True,
                        )
                        if vstop.foreign_sessions:
                            self._emit_alert(
                                code="foreign_session_detected_not_stopped",
                                message=f"orphan_cleanup_skipped_foreign_sessions:{list(vstop.foreign_sessions)}",
                                session_name=session_name,
                                details={
                                    "foreign_sessions": list(vstop.foreign_sessions),
                                    "own_targets_stopped": list(vstop.own_targets_stopped),
                                },
                            )
                        if not vstop.verified or vstop.unconfirmed_unnamed:
                            unconf_eps = list(
                                dict.fromkeys([*vstop.unconfirmed_unnamed, *vstop.own_still_alive])
                            )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=unconf_eps,
                                path="create_error",
                                reason=f"{type(exc).__name__}:{exc}:{vstop.failure_reason or 'unverified_cleanup'}",
                                own_targets_stopped=vstop.own_targets_stopped,
                                foreign_sessions_untouched=vstop.foreign_sessions,
                                authorized_at=auth_grant.authorized_at,
                                cause=exc,
                            )
                        state["pending_session"] = None
                        self._save_state(state)
                    if cli_abuse_sig is not None:
                        raise BootAbuseBlockedError(
                            _redact_secrets(
                                f"BLOCKED:cli_boot_abuse_detected:signal={cli_abuse_sig}:{exc}",
                                extra_secrets=self._extra_secrets,
                            ),
                            abuse_signal=cli_abuse_sig,
                        ) from exc
                    raise

                # Card #996 §1.2: Verify actual assigned GPU matches requested `gpu_type`.
                # If mismatched (e.g. requested A100 but received L4): immediately stop VM,
                # keep 1 boot attempt recorded, emit `gpu_type_mismatch`, NEVER fall back to L4!
                raw_assigned_gpu = (
                    (
                        create_res.get("actual_gpu_type")
                        or create_res.get("gpu_type")
                        or create_res.get("accelerator")
                        or create_res.get("gpu_name")
                        or create_res.get("gpu")
                    )
                    if isinstance(create_res, Mapping)
                    else None
                )
                actual_assigned_gpu = (
                    normalize_gpu_name_to_type(str(raw_assigned_gpu))
                    if raw_assigned_gpu is not None and str(raw_assigned_gpu).strip()
                    else self.config.gpu_type
                )
                recorded_endpoint = (
                    str(create_res.get("endpoint") or "").strip() or None
                    if isinstance(create_res, Mapping)
                    else None
                )
                own_endpoints_list = [recorded_endpoint] if recorded_endpoint else []
                if actual_assigned_gpu != self.config.gpu_type:
                    mismatch_msg = _redact_secrets(
                        f"gpu_type_mismatch:requested={self.config.gpu_type}:actual={actual_assigned_gpu}",
                        extra_secrets=self._extra_secrets,
                    )
                    with shield_termination_signals():
                        self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                        vstop_mm = self._stop_and_verify_own_gone(
                            session_name,
                            own_endpoints=tuple(own_endpoints_list),
                            pre_create_snapshot=pre_create_snapshot,
                            own_vm_identified=True,
                            ignore_not_found=True,
                            issue_initial_name_stop=True,
                            require_usage_verification=True,
                        )
                        try:
                            record_boot_attempt_outcome(
                                reserved_cli_boot,
                                now_utc=self.now_fn().astimezone(timezone.utc),
                                status="gpu_type_mismatch",
                                result=mismatch_msg,
                                outcome=("stopped" if vstop_mm.verified else None),
                                blocked=False,
                            )
                        except Exception:
                            pass
                        append_ledger_event(
                            self.config.run_dir,
                            "gpu_type_mismatch",
                            {
                                "backend": "cli",
                                "session_name": session_name,
                                "requested_gpu_type": self.config.gpu_type,
                                "actual_gpu_type": actual_assigned_gpu,
                                "stop_verified": bool(vstop_mm.verified),
                                "own_targets_stopped": list(vstop_mm.own_targets_stopped),
                            },
                            extra_secrets=self._extra_secrets,
                        )
                        self._emit_alert(
                            code="gpu_type_mismatch",
                            message=mismatch_msg,
                            session_name=session_name,
                            details={
                                "backend": "cli",
                                "requested_gpu_type": self.config.gpu_type,
                                "actual_gpu_type": actual_assigned_gpu,
                                "stop_verified": bool(vstop_mm.verified),
                            },
                            write_ledger=False,
                        )
                        if not vstop_mm.verified or vstop_mm.unconfirmed_unnamed:
                            unconf_eps = list(
                                dict.fromkeys([*vstop_mm.unconfirmed_unnamed, *vstop_mm.own_still_alive])
                            )
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=unconf_eps,
                                path="create_error",
                                reason=f"{mismatch_msg}:{vstop_mm.failure_reason or 'stop_unverified'}",
                                own_targets_stopped=vstop_mm.own_targets_stopped,
                                foreign_sessions_untouched=vstop_mm.foreign_sessions,
                                authorized_at=auth_grant.authorized_at,
                            )
                        state["pending_session"] = None
                        self._save_state(state)
                    raise GpuTypeMismatchError(
                        mismatch_msg,
                        requested_gpu_type=self.config.gpu_type,
                        actual_gpu_type=actual_assigned_gpu,
                    )

                # `colab new` succeeded with matching GPU: record outcome, consume grant, persist `active_session`.
                self._actual_gpu_type = actual_assigned_gpu
                try:
                    record_boot_attempt_outcome(
                        reserved_cli_boot,
                        now_utc=self.now_fn().astimezone(timezone.utc),
                        status="succeeded",
                        result=f"ok:{actual_assigned_gpu}",
                        blocked=False,
                    )
                except Exception:
                    pass
                session_started_mono = self.monotonic_fn()
                session_started_dt = self.now_fn().astimezone(timezone.utc)
                session_started_iso = session_started_dt.isoformat()
                session_month = to_taipei_year_month(session_started_dt)
                prior_run_cu = float(state.get("cumulative_cu") or 0.0)
                raw_monthly = state.get("monthly_cu") if isinstance(state.get("monthly_cu"), Mapping) else {}
                prior_month_cu = float(raw_monthly.get(session_month) or 0.0)
                with shield_termination_signals():
                    grant_id = self._consume_grant_persisted(auth_grant=auth_grant, state=state)
                    state["pending_session"] = None
                    state["last_session_started_at"] = session_started_iso
                    state["active_session"] = {
                        "session_name": session_name,
                        "gpu_type": actual_assigned_gpu,
                        "requested_gpu_type": self.config.gpu_type,
                        "endpoint": recorded_endpoint,
                        "own_endpoints": own_endpoints_list,
                        "remote_status_path": remote_status_path,
                        "remote_outbox_dir": remote_outbox_dir,
                        "remote_receipt_path": remote_receipt_path,
                        "authorized_at": auth_grant.authorized_at,
                        "started_at_iso": session_started_iso,
                        "session_month": session_month,
                        "prior_cumulative_cu": prior_run_cu,
                        "prior_month_cu": prior_month_cu,
                        "sibling_prior_cu": attempt_sibling_prior_cu,
                        "sibling_prior_cu_by_root": attempt_sibling_by_root,
                        "last_session_effective_cu": 0.0,
                        "foreign_sessions_present": bool(foreign_sessions_present or foreign_vm_seen_for_cu),
                        "pre_sessions_snapshot": sorted(pre_create_snapshot),
                        "usage_start": usage_start_dict,
                    }
                    self._save_state(state)
                return True, grant_id, usage_baseline, session_started_mono

    def _sync_outbox_incremental(
        self,
        *,
        session_name: str,
        remote_outbox_dir: str,
        remote_files: Sequence[Mapping[str, Any]],
        downloaded_files: dict[str, str],
        excluded_outbox_paths: dict[str, str],
        fail_on_sha_mismatch: bool = False,
        failed_downloads: list[str] | None = None,
    ) -> list[str]:
        """Download newly completed outbox artifacts, excluding non-manifest SA-banned paths.

        - Running phase (`fail_on_sha_mismatch=False`):
          * Transient download errors (`TransportError` / `subprocess.TimeoutExpired`) are logged,
            recorded in the ledger, appended to `failed_downloads`, and skipped for retry on the
            next poll without aborting the run or killing the VM (F3).
          * Transient SHA-256 mismatches or missing VM digests are skipped for retry on the next poll.
        - Terminal phase (`fail_on_sha_mismatch=True`):
          * Missing or non-64-hex VM `sha256` fails closed with `DownloadIntegrityError` (S2).
          * Download errors retry up to `config.terminal_download_retries` times with
            `config.terminal_download_retry_delay_s` backoff before failing closed with
            `DownloadIntegrityError` (F3).
          * Any SHA-256 mismatch fails closed with `DownloadIntegrityError`.
        """
        newly_downloaded: list[str] = []
        self.config.outbox_dir.mkdir(parents=True, exist_ok=True)
        outbox_root = self.config.outbox_dir.resolve()
        max_terminal_attempts = 1 + max(0, int(self.config.terminal_download_retries))
        terminal_delay_s = max(0.0, float(self.config.terminal_download_retry_delay_s))
        allowed_prefixes = self._get_frozen_allowed_outbox_prefixes()

        for entry in remote_files:
            raw_rel = str(entry.get("path") or "").strip()
            if not raw_rel:
                continue
            rel = normalize_outbox_rel_path(raw_rel)
            included, reason = classify_outbox_path(
                rel,
                allowed_prefixes=allowed_prefixes,
            )
            if not included:
                assert reason is not None
                excluded_outbox_paths[rel] = reason
                continue

            vm_sha = str(entry.get("sha256") or "").strip().lower()
            if not vm_sha or not _HEX64_RE.fullmatch(vm_sha):
                if fail_on_sha_mismatch:
                    raise DownloadIntegrityError(
                        f"outbox_missing_or_invalid_vm_sha256:{rel}:vm_sha={vm_sha!r}"
                    )
                self._log(f"outbox_missing_or_invalid_vm_sha256_skip_running:{rel}")
                continue

            local_dest = (self.config.outbox_dir / rel).resolve()
            try:
                local_dest.relative_to(outbox_root)
            except ValueError as exc:
                raise DownloadIntegrityError(f"outbox_path_escape:{rel}") from exc

            if rel in downloaded_files and downloaded_files[rel] == vm_sha and local_dest.is_file():
                continue

            remote_src = f"{remote_outbox_dir.rstrip('/')}/{rel}"
            if not fail_on_sha_mismatch:
                try:
                    self.transport.download_file(session_name, remote_src, local_dest)
                except (TransportError, subprocess.TimeoutExpired, PublicApiTokenRefreshFailedError) as exc:
                    if isinstance(exc, PublicApiTokenRefreshFailedError) and exc.endpoint_changed:
                        raise
                    local_dest.unlink(missing_ok=True)
                    err_text = f"{type(exc).__name__}:{exc}"
                    self._log(f"outbox_download_transient_error:{rel}:{err_text}")
                    append_ledger_event(
                        self.config.run_dir,
                        "outbox_download_transient_error",
                        {
                            "session_name": session_name,
                            "rel_path": rel,
                            "error": err_text,
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    if failed_downloads is not None:
                        failed_downloads.append(rel)
                    continue
            else:
                last_dl_exc: Exception | None = None
                for dl_attempt in range(1, max_terminal_attempts + 1):
                    try:
                        self.transport.download_file(session_name, remote_src, local_dest)
                        last_dl_exc = None
                        break
                    except (TransportError, subprocess.TimeoutExpired, PublicApiTokenRefreshFailedError) as exc:
                        if isinstance(exc, PublicApiTokenRefreshFailedError) and exc.endpoint_changed:
                            raise
                        local_dest.unlink(missing_ok=True)
                        last_dl_exc = exc
                        err_text = f"{type(exc).__name__}:{exc}"
                        self._log(
                            f"outbox_terminal_download_retry:{rel}:attempt={dl_attempt}/{max_terminal_attempts}:{err_text}"
                        )
                        append_ledger_event(
                            self.config.run_dir,
                            "outbox_terminal_download_retry",
                            {
                                "session_name": session_name,
                                "rel_path": rel,
                                "attempt": dl_attempt,
                                "max_attempts": max_terminal_attempts,
                                "error": err_text,
                            },
                            extra_secrets=self._extra_secrets,
                        )
                        if dl_attempt < max_terminal_attempts and terminal_delay_s > 0.0:
                            self.sleep_fn(terminal_delay_s)
                if last_dl_exc is not None:
                    raise DownloadIntegrityError(
                        _redact_secrets(
                            f"outbox_terminal_download_failed:{rel}:attempts={max_terminal_attempts}"
                            f":{type(last_dl_exc).__name__}:{last_dl_exc}",
                            extra_secrets=self._extra_secrets,
                        )
                    ) from last_dl_exc

            actual_sha = sha256_file(local_dest)
            if actual_sha != vm_sha:
                local_dest.unlink(missing_ok=True)
                if fail_on_sha_mismatch:
                    raise DownloadIntegrityError(
                        f"outbox_download_sha256_mismatch:{rel}:mac={actual_sha}:vm={vm_sha}"
                    )
                self._log(f"outbox_download_sha_mismatch_retry_next_poll:{rel}")
                continue
            downloaded_files[rel] = actual_sha
            newly_downloaded.append(rel)
        return newly_downloaded

    def _quarantine_unlisted_outbox_files(
        self,
        *,
        session_name: str,
        remote_files: Sequence[Mapping[str, Any]],
        downloaded_files: dict[str, str],
        preserved_rel_paths: frozenset[str] | set[str],
    ) -> list[str]:
        """S3: Move running-phase files absent from final VM outbox list into `outbox_quarantine/`."""
        final_included: set[str] = set()
        allowed_prefixes = self._get_frozen_allowed_outbox_prefixes()
        for entry in remote_files:
            raw_rel = str(entry.get("path") or "").strip()
            if not raw_rel:
                continue
            rel = normalize_outbox_rel_path(raw_rel)
            included, _ = classify_outbox_path(
                rel,
                allowed_prefixes=allowed_prefixes,
            )
            if included:
                final_included.add(rel)

        quarantined: list[str] = []
        quarantine_root = self.config.run_dir / "outbox_quarantine"
        outbox_root = self.config.outbox_dir.resolve()
        for rel in sorted(list(downloaded_files.keys())):
            if rel in final_included or rel in preserved_rel_paths:
                continue
            src = (self.config.outbox_dir / rel).resolve()
            try:
                src.relative_to(outbox_root)
            except ValueError:
                downloaded_files.pop(rel, None)
                quarantined.append(rel)
                continue
            if src.is_file():
                dst = quarantine_root / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.move(str(src), str(dst))
            downloaded_files.pop(rel, None)
            quarantined.append(rel)
            self._log(f"outbox_terminal_file_quarantined:{rel}")

        if quarantined:
            append_ledger_event(
                self.config.run_dir,
                "outbox_terminal_files_quarantined",
                {"session_name": session_name, "quarantined_files": quarantined},
                extra_secrets=self._extra_secrets,
            )
        return quarantined

    def _fetch_remote_status(self, session_name: str, remote_status_path: str) -> dict[str, Any]:
        local_status = self.config.run_dir / "remote_status.json"
        self.transport.download_file(session_name, remote_status_path, local_status)
        parsed = json.loads(local_status.read_text(encoding="utf-8"))
        if not isinstance(parsed, dict):
            raise TransportError("remote_status_not_an_object")
        return parsed

    def _run_poll_keepalive(
        self,
        *,
        session_name: str,
        poll_count: int,
        phase: str = "poll_keepalive",
    ) -> bool:
        """Execute lightweight Jupyter kernel keepalive and append `poll_keepalive` ledger event (`board#781` Issue 3).

        Returns True iff `exec_script` succeeded (`rc == 0` and `timed_out == False`).
        403/abuse signals IMMEDIATELY raise `BootAbuseBlockedError` via `_raise_if_colab_transport_abuse`
        (Card #1040 CR r2 SA Ruling #1). Other transport failures are recorded to ledger and returned as
        False so callers route them through the shared `consecutive_status_errors` / `session_lost` path.
        """
        self.config.stage_dir.mkdir(parents=True, exist_ok=True)
        keepalive_script_path = self.config.stage_dir / KEEPALIVE_SCRIPT_FILENAME
        keepalive_script_path.write_text('print("r33_keepalive_ok")\n', encoding="utf-8")

        timeout_s = max(1, int(self.config.keepalive_timeout_s))
        t0 = self.monotonic_fn()
        ok = False
        rc: int | None = None
        timed_out = False
        error: str | None = None
        try:
            rc, timed_out, _out, err = self.transport.exec_script(
                session_name,
                keepalive_script_path,
                timeout=timeout_s,
            )
            if timed_out:
                error = f"keepalive_timeout:timeout_s={timeout_s}"
            elif rc != 0:
                detail = _redact_secrets(err or "", extra_secrets=self._extra_secrets)[-300:]
                error = (
                    f"keepalive_rc_nonzero:rc={rc}:{detail}"
                    if detail
                    else f"keepalive_rc_nonzero:rc={rc}"
                )
            else:
                ok = True
        except BootAbuseBlockedError:
            raise
        except Exception as exc:
            error = _redact_secrets(
                f"{type(exc).__name__}:{exc}",
                extra_secrets=self._extra_secrets,
            )[-500:]
        elapsed_s = round(max(0.0, self.monotonic_fn() - t0), 6)
        if timed_out and self.config.boot_backend == "public_api":
            self._record_public_api_exec_hang(
                step="keepalive",
                hang_duration_s=elapsed_s if elapsed_s > 0.0 else float(timeout_s),
                detail=f"poll={poll_count}",
            )

        append_ledger_event(
            self.config.run_dir,
            "poll_keepalive",
            {
                "poll": poll_count,
                "session_name": session_name,
                "ok": ok,
                "rc": rc,
                "timed_out": timed_out,
                "elapsed_s": elapsed_s,
                "error": error,
            },
            extra_secrets=self._extra_secrets,
        )
        if not ok:
            self._log(
                f"poll_keepalive_error:poll={poll_count}:rc={rc}:timed_out={timed_out}:{error}"
            )
        return ok

    def _run_detached_venv_setup(
        self,
        *,
        session_name: str,
        remote_root: str,
        venv_setup_command: Sequence[str],
    ) -> dict[str, Any]:
        """Launch C1 pinned venv setup in detached background mode and poll until terminal (`board#818`)."""
        remote_root_clean = remote_root.rstrip("/")
        remote_status_path = f"{remote_root_clean}/{VENV_SETUP_STATUS_REL}"
        remote_log_path = f"{remote_root_clean}/{VENV_SETUP_LOG_REL}"

        # Step A: Render and launch detached supervisor (< 1s `colab exec`, immune to WebSocket drops).
        self.config.stage_dir.mkdir(parents=True, exist_ok=True)
        setup_script = self.config.stage_dir / VENV_SETUP_LAUNCH_SCRIPT_FILENAME
        setup_script.write_text(
            _render_detached_venv_setup_script(
                remote_root=remote_root_clean,
                cmd=venv_setup_command,
                max_wall_s=self.config.venv_setup_timeout_s,
            ),
            encoding="utf-8",
        )
        launch_timeout_s = max(
            1.0,
            min(float(self.config.venv_setup_launch_timeout_s), float(self.transport.cli_timeout_s)),
        )
        max_post_connect_attempts, retry_delay_s = self._post_connect_retry_params()
        max_attempts = max(2, max_post_connect_attempts)
        s_rc: int | None = None
        s_to = False
        s_out = ""
        s_err = ""
        sentinel: dict[str, Any] | None = None
        last_exc: Exception | None = None

        for attempt in range(1, max_attempts + 1):
            attempt_started_mono = self._transport_monotonic()
            t_venv_launch = self.monotonic_fn()
            try:
                s_rc, s_to, s_out, s_err = self.transport.exec_script(
                    session_name,
                    setup_script,
                    timeout=launch_timeout_s,
                )
                last_exc = None
            except BootAbuseBlockedError:
                raise
            except Exception as exc:
                last_exc = exc
                is_transient_exc = self._is_transient_exec_exception(exc)
                within_post_connect = self._is_within_post_connect_window(
                    session_name, at_mono=attempt_started_mono
                )
                if is_transient_exc:
                    already_started, confirmed_absent = self._check_remote_venv_setup_started(
                        session_name=session_name,
                        remote_root=remote_root_clean,
                    )
                    if already_started:
                        sentinel = {"ok": True, "recovered_after_hang": True}
                        s_to = False
                        s_rc = 0
                        last_exc = None
                        break
                    if within_post_connect and confirmed_absent and attempt < max_post_connect_attempts:
                        if retry_delay_s > 0.0:
                            self.sleep_fn(retry_delay_s)
                        continue
                detail = _redact_secrets(
                    f"{type(exc).__name__}:{exc}",
                    extra_secrets=self._extra_secrets,
                )[-800:]
                raise PinnedVenvError(
                    f"vm_venv_setup_launch_failed:rc=None:timed_out=False:{detail}"
                ) from exc

            venv_launch_elapsed = max(0.0, self.monotonic_fn() - t_venv_launch)
            sentinel = _parse_last_json_obj(s_out)
            if not s_to and s_rc == 0 and sentinel and sentinel.get("ok") is True:
                break

            combined_out = f"{s_err}\n{s_out}"
            is_transient_failure = s_to or (
                s_rc != 0 and _is_transient_connect_or_timeout_error(combined_out)
            )
            within_post_connect = self._is_within_post_connect_window(
                session_name, at_mono=attempt_started_mono
            )
            public_api_hang = s_to and self.config.boot_backend == "public_api"
            if is_transient_failure:
                already_started, confirmed_absent = self._check_remote_venv_setup_started(
                    session_name=session_name,
                    remote_root=remote_root_clean,
                )
                if public_api_hang:
                    self._record_public_api_exec_hang(
                        step="venv_setup_launch",
                        hang_duration_s=(
                            venv_launch_elapsed if venv_launch_elapsed > 0.0 else launch_timeout_s
                        ),
                        recovered_without_resend=already_started,
                        detail=(
                            f"confirmed_absent={confirmed_absent}"
                            if attempt == 1
                            else "retry_attempt"
                        ),
                    )
                if already_started:
                    sentinel = {"ok": True, "recovered_after_hang": True}
                    s_to = False
                    s_rc = 0
                    break
                if within_post_connect or public_api_hang:
                    retry_cap = max_post_connect_attempts if within_post_connect else 2
                    if confirmed_absent and attempt < retry_cap:
                        if within_post_connect and retry_delay_s > 0.0:
                            self.sleep_fn(retry_delay_s)
                        continue
            break

        if last_exc is not None:
            detail = _redact_secrets(
                f"{type(last_exc).__name__}:{last_exc}",
                extra_secrets=self._extra_secrets,
            )[-800:]
            raise PinnedVenvError(
                f"vm_venv_setup_launch_failed:rc=None:timed_out=False:{detail}"
            ) from last_exc
        if s_to or s_rc != 0 or not (sentinel and sentinel.get("ok") is True):
            detail = _redact_secrets(s_err or s_out, extra_secrets=self._extra_secrets)[-800:]
            raise PinnedVenvError(
                f"vm_venv_setup_launch_failed:rc={s_rc}:timed_out={s_to}:{detail}"
            )

        append_ledger_event(
            self.config.run_dir,
            "venv_setup_launched",
            {
                "session_name": session_name,
                "pid": sentinel.get("pid"),
                "status_path": remote_status_path,
                "log_path": remote_log_path,
                "timeout_s": float(self.config.venv_setup_timeout_s),
                "already_done": bool(sentinel.get("already_done", False)),
            },
            extra_secrets=self._extra_secrets,
        )
        if sentinel.get("already_done") is True:
            append_ledger_event(
                self.config.run_dir,
                "venv_setup_completed",
                {
                    "poll": 0,
                    "session_name": session_name,
                    "rc": 0,
                    "already_done": True,
                },
                extra_secrets=self._extra_secrets,
            )
            return {"state": "completed", "rc": 0, "ok": True, "already_done": True}

        # Step B: Poll remote `setup_venv_status.json` with keepalive and session-lost fail-fast.
        return self._poll_venv_setup(
            session_name=session_name,
            remote_status_path=remote_status_path,
            remote_log_path=remote_log_path,
        )

    def _poll_venv_setup(
        self,
        *,
        session_name: str,
        remote_status_path: str,
        remote_log_path: str,
    ) -> dict[str, Any]:
        """Poll detached `setup_venv_status.json` until completed/failed/timeout or session_lost (`board#818`)."""
        poll_interval_s = max(0.05, float(self.config.venv_setup_poll_interval_s))
        setup_timeout_s = max(0.1, float(self.config.venv_setup_timeout_s))
        keepalive_interval_s = max(0.1, float(self.config.venv_setup_keepalive_interval_s))
        err_threshold = max(1, int(self.config.status_error_session_check_threshold))

        local_status_path = self.config.run_dir / "setup_venv_status.json"
        local_log_path = self.config.run_dir / "setup_venv.log"
        start_mono = self.monotonic_fn()
        last_keepalive_mono = start_mono
        consecutive_errors = 0
        poll_count = 0

        def _fetch_log_tail_best_effort() -> str:
            try:
                self.transport.download_file(session_name, remote_log_path, local_log_path)
                if local_log_path.is_file():
                    return local_log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
            except BootAbuseBlockedError:
                raise
            except Exception as exc:
                self._log(f"venv_setup_log_download_skipped:{type(exc).__name__}:{exc}")
            return ""

        def _check_session_lost_on_error_streak(*, error_source: str) -> None:
            if consecutive_errors < err_threshold:
                return
            if self.config.boot_backend == "public_api" and self._public_api_runtime_id:
                liveness = self._verify_session_missing_or_alive(
                    session_name,
                    own_endpoints=(self._public_api_runtime_id,),
                    public_api_runtime_id=self._public_api_runtime_id,
                )
                if liveness.status in ("alive", "transient_error"):
                    return
                msg = (
                    f"vm_venv_setup_session_lost:{session_name}"
                    f":source={error_source}:consecutive_errors={consecutive_errors}"
                    f":liveness={liveness.status}"
                )
                append_ledger_event(
                    self.config.run_dir,
                    "venv_setup_session_lost",
                    {
                        "poll": poll_count,
                        "session_name": session_name,
                        "error_source": error_source,
                        "consecutive_errors": consecutive_errors,
                        "liveness_status": liveness.status,
                    },
                    extra_secrets=self._extra_secrets,
                )
                self._emit_alert(
                    code="session_lost",
                    message=msg,
                    session_name=session_name,
                    details={
                        "phase": "venv_setup",
                        "error_source": error_source,
                        "consecutive_errors": consecutive_errors,
                        "liveness_status": liveness.status,
                    },
                )
                raise PinnedVenvError(_redact_secrets(msg, extra_secrets=self._extra_secrets))
            try:
                live_sessions = self.transport.list_sessions()
            except BootAbuseBlockedError:
                raise
            except Exception as sess_exc:
                self._log(
                    f"venv_setup_session_liveness_check_error:{error_source}"
                    f":{type(sess_exc).__name__}:{sess_exc}"
                )
                return
            if session_name not in live_sessions:
                msg = (
                    f"vm_venv_setup_session_lost:{session_name}"
                    f":source={error_source}:consecutive_errors={consecutive_errors}"
                )
                append_ledger_event(
                    self.config.run_dir,
                    "venv_setup_session_lost",
                    {
                        "poll": poll_count,
                        "session_name": session_name,
                        "error_source": error_source,
                        "consecutive_errors": consecutive_errors,
                        "active_sessions": live_sessions,
                    },
                    extra_secrets=self._extra_secrets,
                )
                self._emit_alert(
                    code="session_lost",
                    message=msg,
                    session_name=session_name,
                    details={
                        "phase": "venv_setup",
                        "error_source": error_source,
                        "consecutive_errors": consecutive_errors,
                        "active_sessions": live_sessions,
                    },
                )
                raise PinnedVenvError(
                    _redact_secrets(msg, extra_secrets=self._extra_secrets)
                )

        while True:
            poll_count += 1
            download_ok = False
            status_payload: dict[str, Any] | None = None
            try:
                self.transport.download_file(session_name, remote_status_path, local_status_path)
                parsed = json.loads(local_status_path.read_text(encoding="utf-8"))
                if not isinstance(parsed, dict):
                    raise TransportError("venv_setup_status_not_an_object")
                parsed_state = str(parsed.get("state") or "").strip()
                if parsed_state not in ("running", "completed", "failed"):
                    raise TransportError(f"venv_setup_status_unexpected_state:{parsed_state}")
                status_payload = parsed
                download_ok = True
            except BootAbuseBlockedError:
                raise
            except Exception as exc:
                consecutive_errors += 1
                self._log(
                    f"venv_setup_status_transient_error:poll={poll_count}"
                    f":streak={consecutive_errors}:{type(exc).__name__}:{exc}"
                )
                append_ledger_event(
                    self.config.run_dir,
                    "venv_setup_poll_error",
                    {
                        "poll": poll_count,
                        "session_name": session_name,
                        "source": "status_download",
                        "consecutive_errors": consecutive_errors,
                        "error": f"{type(exc).__name__}:{exc}",
                    },
                    extra_secrets=self._extra_secrets,
                )
                _check_session_lost_on_error_streak(error_source="status_download")

            if download_ok and status_payload is not None:
                state = str(status_payload.get("state") or "").strip()
                rc = status_payload.get("rc")
                timed_out_flag = bool(status_payload.get("timed_out", False))
                rc_is_zero = isinstance(rc, int) and not isinstance(rc, bool) and rc == 0

                if state == "completed" and rc_is_zero and not timed_out_flag:
                    append_ledger_event(
                        self.config.run_dir,
                        "venv_setup_completed",
                        {
                            "poll": poll_count,
                            "session_name": session_name,
                            "rc": 0,
                            "elapsed_s": status_payload.get("elapsed_s"),
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    return status_payload

                if state == "failed" or (state == "completed" and (not rc_is_zero or timed_out_flag)):
                    raw_detail = str(status_payload.get("error_tail") or "").strip()
                    if not raw_detail:
                        raw_detail = _fetch_log_tail_best_effort()
                    detail = _redact_secrets(raw_detail, extra_secrets=self._extra_secrets)[-800:]
                    append_ledger_event(
                        self.config.run_dir,
                        "venv_setup_failed",
                        {
                            "poll": poll_count,
                            "session_name": session_name,
                            "state": state,
                            "rc": rc,
                            "timed_out": timed_out_flag,
                            "elapsed_s": status_payload.get("elapsed_s"),
                            "detail": detail,
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    raise PinnedVenvError(
                        f"vm_venv_setup_failed:rc={rc}:timed_out={timed_out_flag}:{detail}"
                    )

                # state == "running": run periodic Jupyter kernel keepalive if enabled & due.
                keepalive_ok = True
                now_mono = self.monotonic_fn()
                if (
                    self.config.keepalive_enabled
                    and (now_mono - last_keepalive_mono) >= keepalive_interval_s
                ):
                    keepalive_ok = self._run_poll_keepalive(
                        session_name=session_name,
                        poll_count=poll_count,
                        phase="venv_setup_keepalive",
                    )
                    last_keepalive_mono = self.monotonic_fn()
                    if not keepalive_ok:
                        consecutive_errors += 1
                        _check_session_lost_on_error_streak(error_source="kernel_keepalive")

                if keepalive_ok:
                    consecutive_errors = 0

            now_mono = self.monotonic_fn()
            elapsed_s = max(0.0, now_mono - start_mono)
            remaining_s = setup_timeout_s - elapsed_s
            if remaining_s <= 0.0:
                raw_tail = _fetch_log_tail_best_effort()
                detail = _redact_secrets(raw_tail, extra_secrets=self._extra_secrets)[-800:]
                append_ledger_event(
                    self.config.run_dir,
                    "venv_setup_timeout",
                    {
                        "poll": poll_count,
                        "session_name": session_name,
                        "elapsed_s": round(elapsed_s, 3),
                        "timeout_s": setup_timeout_s,
                        "detail": detail,
                    },
                    extra_secrets=self._extra_secrets,
                )
                raise PinnedVenvError(
                    f"vm_venv_setup_failed:rc=None:timed_out=True:{detail}"
                )

            self.sleep_fn(min(poll_interval_s, remaining_s))

    def _fetch_and_verify_execution_receipt(
        self,
        *,
        session_name: str,
        remote_receipt_path: str,
        expected_shim_sha256: str,
        expected_env_tree_sha256: str | None = None,
    ) -> Path:
        """Download `<remote_root>/work/execution_receipt.json` and verify VM shim/producer/env SHAs (F2/F4/S5)."""
        local_receipt = self.config.run_dir / "execution_receipt.json"
        try:
            self.transport.download_file(session_name, remote_receipt_path, local_receipt)
            receipt = json.loads(local_receipt.read_text(encoding="utf-8"))
        except BootAbuseBlockedError:
            raise
        except Exception as exc:
            msg = f"execution_receipt_download_or_parse_failed:{type(exc).__name__}:{exc}"
            self._emit_alert(
                code="execution_receipt_verification_failed",
                message=msg,
                session_name=session_name,
            )
            raise ExecutionReceiptVerificationError(
                _redact_secrets(msg, extra_secrets=self._extra_secrets)
            ) from exc

        if not isinstance(receipt, Mapping):
            msg = "execution_receipt_not_an_object"
            self._emit_alert(code="execution_receipt_verification_failed", message=msg, session_name=session_name)
            raise ExecutionReceiptVerificationError(msg)

        vm_shim_sha = str(
            receipt.get("shim_tree_sha256") or receipt.get("shim_sha256") or ""
        ).strip().lower().removeprefix("sha256:")
        want_shim_sha = str(expected_shim_sha256 or "").strip().lower().removeprefix("sha256:")
        if not vm_shim_sha or vm_shim_sha != want_shim_sha:
            msg = f"execution_receipt_shim_sha256_mismatch:vm={vm_shim_sha}:frozen={want_shim_sha}"
            self._emit_alert(
                code="execution_receipt_verification_failed",
                message=msg,
                session_name=session_name,
                details={"vm_shim_sha256": vm_shim_sha, "frozen_shim_sha256": want_shim_sha},
            )
            raise ExecutionReceiptVerificationError(msg)

        # S5: `producer_source_sha` is mandatory fail-closed (never silently pass when omitted).
        vm_producer_sha = str(receipt.get("producer_source_sha") or "").strip().lower()
        want_producer_sha = self.config.producer_source_sha.strip().lower()
        if not vm_producer_sha or vm_producer_sha != want_producer_sha:
            msg = f"execution_receipt_producer_sha_mismatch:vm={vm_producer_sha}:frozen={want_producer_sha}"
            self._emit_alert(
                code="execution_receipt_verification_failed",
                message=msg,
                session_name=session_name,
                details={"vm_producer_source_sha": vm_producer_sha, "frozen_producer_source_sha": want_producer_sha},
            )
            raise ExecutionReceiptVerificationError(msg)

        # F4: If VM receipt reports `env_tree_sha256` and run froze one, enforce exact match.
        vm_env_sha = str(receipt.get("env_tree_sha256") or "").strip().lower().removeprefix("sha256:")
        if vm_env_sha and expected_env_tree_sha256:
            want_env_sha = str(expected_env_tree_sha256).strip().lower().removeprefix("sha256:")
            if vm_env_sha != want_env_sha:
                msg = f"execution_receipt_env_sha256_mismatch:vm={vm_env_sha}:frozen={want_env_sha}"
                self._emit_alert(
                    code="execution_receipt_verification_failed",
                    message=msg,
                    session_name=session_name,
                    details={"vm_env_tree_sha256": vm_env_sha, "frozen_env_tree_sha256": want_env_sha},
                )
                raise ExecutionReceiptVerificationError(msg)

        self._log(f"execution_receipt_verified:shim_tree_sha256={vm_shim_sha}")
        return local_receipt

    def _stop_and_verify_cleanup(
        self,
        session_name: str,
        *,
        ignore_not_found: bool = False,
        own_endpoints: Collection[str] = (),
        pre_create_snapshot: Collection[str] = (),
        unconfirmed_out: list[str] | None = None,
        foreign_out: list[str] | None = None,
        require_usage_verification: bool = False,
    ) -> tuple[bool, bool, ColabUsageSnapshot | None]:
        """Mandatory signal-shielded `finally:` teardown honoring Card #924 F3/F4/F1/S5 strict VM ownership (Path 3).

        - Uses unified `_stop_and_verify_own_gone(...)` with `config.stop_max_attempts` retries under
          `shield_termination_signals()`.
        - Stops ONLY unmistakably own VM(s): exact `session_name`, or `endpoint` recorded in
          `own_endpoints` for this boot.
        - Fails closed (`SessionCleanupError`) if `colab stop` fails after retries, `colab sessions`
          is unreadable/times out, any own VM remains alive, or (when `require_usage_verification=True`,
          such as `session_lost` teardown) `colab usage` is unreadable / reports unaccounted
          `Active assignments` (caller MUST keep `active_session`!).
        - F4: When `own_endpoints` was recorded at boot (`own_vm_identified=True`) and our own VM is
          confirmed stopped, any OTHER `[?]` VM (e.g. Wei opened Colab in a browser mid-run) is
          classified as `foreign_sessions`: left untouched, alerted (`foreign_session_alive_at_teardown`),
          `sessions_verified_empty=False`, and NEVER fails a completed run!
        - S5: Independently checks `active_assignments > len(foreign_sessions) + len(unconfirmed_unnamed)`
          so even when a foreign CPU VM is visible alongside an unaccounted extra assignment,
          `teardown_active_assignments_nonzero` is still emitted!
        """
        vstop = self._stop_and_verify_own_gone(
            session_name,
            own_endpoints=own_endpoints,
            pre_create_snapshot=pre_create_snapshot,
            own_vm_identified=bool(own_endpoints),
            ignore_not_found=ignore_not_found,
            issue_initial_name_stop=True,
            require_usage_verification=require_usage_verification,
        )
        if not vstop.verified:
            raise SessionCleanupError(
                _redact_secrets(
                    f"colab_session_cleanup_unverified:{session_name}"
                    f":own_remaining={list(vstop.own_still_alive)}"
                    f":sessions_ok={vstop.sessions_ok}"
                    f":usage_ok={vstop.usage_ok}"
                    f":active_assignments={vstop.active_assignments}"
                    f":stop_errors={vstop.stop_errors}"
                    f":reason={vstop.failure_reason}",
                    extra_secrets=self._extra_secrets,
                )
            )

        post_usage = vstop.usage
        if foreign_out is not None and vstop.foreign_sessions:
            for item in vstop.foreign_sessions:
                if item not in foreign_out:
                    foreign_out.append(item)
        sessions_verified_empty = True
        if vstop.unconfirmed_unnamed:
            sessions_verified_empty = False
            if unconfirmed_out is not None:
                for ep in vstop.unconfirmed_unnamed:
                    if ep not in unconfirmed_out:
                        unconfirmed_out.append(ep)
            if vstop.foreign_sessions:
                self._emit_alert(
                    code="foreign_session_alive_at_teardown",
                    message=(
                        f"other_sessions_still_active_at_teardown:own={session_name}"
                        f":others={list(vstop.foreign_sessions)}"
                    ),
                    session_name=session_name,
                    details={
                        "own_session": session_name,
                        "other_sessions": list(vstop.foreign_sessions),
                    },
                )
            self._log(
                f"session_stopped_with_unconfirmed_unnamed_vms:{session_name}"
                f":unconfirmed={list(vstop.unconfirmed_unnamed)}:foreign={list(vstop.foreign_sessions)}"
            )
        elif vstop.foreign_sessions:
            sessions_verified_empty = False
            other_sessions = list(vstop.foreign_sessions)
            self._emit_alert(
                code="foreign_session_alive_at_teardown",
                message=f"other_sessions_still_active_at_teardown:own={session_name}:others={other_sessions}",
                session_name=session_name,
                details={"own_session": session_name, "other_sessions": other_sessions},
            )
            self._log(f"session_stopped_with_other_sessions_alive:{session_name}:others={other_sessions}")

        accounted_visible = len(vstop.foreign_sessions) + len(vstop.unconfirmed_unnamed)
        if (
            post_usage is not None
            and post_usage.active_assignments is not None
            and int(post_usage.active_assignments) > accounted_visible
        ):
            # S5: Always emit `teardown_active_assignments_nonzero` when `active_assignments`
            # exceeds visible accounted sessions (even when a foreign CPU VM is also present!).
            sessions_verified_empty = False
            self._emit_alert(
                code="teardown_active_assignments_nonzero",
                message=(
                    f"colab_sessions_empty_but_active_assignments_nonzero:{session_name}"
                    f":active_assignments={post_usage.active_assignments}"
                    f":accounted_visible={accounted_visible}"
                ),
                session_name=session_name,
                details={
                    "active_assignments": post_usage.active_assignments,
                    "accounted_visible": accounted_visible,
                    "foreign_sessions": list(vstop.foreign_sessions),
                },
            )
            self._log(
                f"session_stopped_but_active_assignments_nonzero:{session_name}"
                f":active_assignments={post_usage.active_assignments}"
                f":accounted_visible={accounted_visible}"
            )
        elif sessions_verified_empty:
            self._log(f"session_stopped_and_verified_empty:{session_name}")
        return True, sessions_verified_empty, post_usage

    def _poll_loop(
        self,
        *,
        session_name: str,
        remote_status_path: str,
        remote_outbox_dir: str,
        remote_receipt_path: str,
        expected_shim_sha256: str,
        expected_env_tree_sha256: str | None = None,
        authorized_at: str,
        cu_meter: DualCuMeter,
        session_started_mono: float,
        state: dict[str, Any],
        resume_plan: OofResumePlan | None,
    ) -> RunResult:
        """Poll detached VM every 5 min, sync outbox, emit GCS heartbeat, enforce CU cap, F3 session-lost & 45m idle."""
        downloaded_files: dict[str, str] = dict(state.get("downloaded_files") or {})
        excluded_outbox_paths: dict[str, str] = dict(state.get("excluded_outbox_paths") or {})
        last_completed_tasks: tuple[str, ...] = tuple(state.get("last_completed_tasks") or ())
        last_progress_mono = self.monotonic_fn()
        last_alive_mono = self.monotonic_fn()
        idle_alerted_at_progress = False
        keepalive_failing_alerted = False
        consecutive_status_errors = 0
        status_err_threshold = max(1, int(self.config.status_error_session_check_threshold))
        poll_count = 0

        active_snapshot = state.get("active_session") if isinstance(state.get("active_session"), Mapping) else {}
        session_endpoint = str(active_snapshot.get("endpoint") or "").strip() or None
        session_own_endpoints = self._extract_own_endpoints(active_snapshot)
        session_pre_snapshot = tuple(
            str(x) for x in (active_snapshot.get("pre_sessions_snapshot") or []) if str(x)
        )
        session_sibling_by_root = (
            dict(active_snapshot.get("sibling_prior_cu_by_root") or {})
            if isinstance(active_snapshot.get("sibling_prior_cu_by_root"), Mapping)
            else {}
        )
        session_started_iso = (
            str(active_snapshot.get("started_at_iso") or "")
            or self.now_fn().astimezone(timezone.utc).isoformat()
        )
        session_month = (
            str(active_snapshot.get("session_month") or "")
            or to_taipei_year_month(session_started_iso)
        )
        prior_run_cu = round(float(cu_meter.cumulative_prior_cu), 6)
        raw_monthly = state.get("monthly_cu") if isinstance(state.get("monthly_cu"), Mapping) else {}
        if active_snapshot.get("prior_month_cu") is not None:
            prior_month_cu = round(float(active_snapshot["prior_month_cu"]), 6)
        else:
            prior_month_cu = round(float(raw_monthly.get(session_month) or 0.0), 6)

        final_status = "failed"
        final_detail = ""
        execution_receipt_path: Path | None = None
        session_stopped = False
        sessions_verified_empty = False
        cleanup_exc: Exception | None = None
        teardown_unconfirmed: list[str] = []
        teardown_foreign: list[str] = []
        last_cu_check = cu_meter.evaluate(wall_s=max(0.0, self.monotonic_fn() - session_started_mono))

        def _active_session_payload(session_eff_cu: float) -> dict[str, Any]:
            payload: dict[str, Any] = {
                "session_name": session_name,
                "endpoint": session_endpoint,
                "own_endpoints": list(session_own_endpoints),
                "pre_sessions_snapshot": list(session_pre_snapshot),
                "remote_status_path": remote_status_path,
                "remote_outbox_dir": remote_outbox_dir,
                "remote_receipt_path": remote_receipt_path,
                "authorized_at": authorized_at,
                "started_at_iso": session_started_iso,
                "session_month": session_month,
                "prior_cumulative_cu": prior_run_cu,
                "prior_month_cu": prior_month_cu,
                "sibling_prior_cu": round(float(cu_meter.sibling_prior_cu), 6),
                **(
                    {"sibling_prior_cu_by_root": dict(session_sibling_by_root)}
                    if session_sibling_by_root
                    else {}
                ),
                "last_session_effective_cu": round(float(session_eff_cu), 6),
                "foreign_sessions_present": cu_meter.foreign_sessions_present,
                "usage_start": (
                    {
                        "remaining_cu": cu_meter.usage_start.remaining_cu,
                        "used_cu": cu_meter.usage_start.used_cu,
                    }
                    if cu_meter.usage_start is not None
                    else None
                ),
            }
            if self.config.boot_backend == "public_api":
                payload.update({
                    "boot_backend": "public_api",
                    "runtime_id": self._public_api_runtime_id or session_endpoint,
                    "runtime_name": (
                        f"runtimes/{self._public_api_runtime_id or session_endpoint}"
                        if (self._public_api_runtime_id or session_endpoint)
                        else None
                    ),
                    "boot_requested_at_iso": self._public_api_boot_requested_iso or session_started_iso,
                    "token_expire_time": (
                        self._public_api_token_expires_at.isoformat()
                        if self._public_api_token_expires_at is not None
                        else active_snapshot.get("token_expire_time")
                    ),
                    "token_refresh_count": int(self._public_api_token_refresh_count),
                    "watchdog_state_path": (
                        str(self._public_api_watchdog_state_path)
                        if self._public_api_watchdog_state_path is not None
                        else active_snapshot.get("watchdog_state_path")
                    ),
                    "max_runtime_s": int(self.config.public_api_max_runtime_s),
                    "session_cu_cap": float(self.config.public_api_session_cu_cap),
                })
            return payload

        def _maybe_emit_idle_alert(now_mono: float) -> None:
            nonlocal idle_alerted_at_progress
            idle_s = now_mono - last_progress_mono
            if idle_s >= self.config.idle_alert_seconds and not idle_alerted_at_progress:
                idle_alerted_at_progress = True
                self._emit_alert(
                    code="runner_idle_45m",
                    message=f"no_task_progress_for_{round(idle_s, 1)}s",
                    session_name=session_name,
                    details={
                        "idle_seconds": round(idle_s, 1),
                        "threshold_seconds": self.config.idle_alert_seconds,
                        "completed_tasks_count": len(last_completed_tasks),
                    },
                )

        preserved_resumed: frozenset[str] = (
            frozenset(resume_plan.staged_rel_paths)
            if resume_plan is not None
            else frozenset(str(p) for p in (state.get("resumed_staged_rel_paths") or ()) if str(p))
        )

        def _check_session_liveness_on_error_streak(*, error_source: str) -> bool:
            """Return True if VM session vanished and caller must abort poll loop as `session_lost`.

            CR r2 F1: Before declaring `session_lost` on an empty `colab sessions` response,
            re-checks `colab sessions` + `colab usage` (`_verify_session_missing_or_alive`).
            In `public_api` mode (SPEC §3.4): checks `GET /v1beta/runtimes/{id}`:
            - 200 -> re-registers in `sessions.json` and keeps polling (`return False`).
            - 500/timeout -> transient error, keeps polling (`return False`, NEVER `session_lost`).
            - Explicit 404 -> `confirmed_gone` -> aborts as `session_lost` (`return True`).
            """
            nonlocal final_status, final_detail, last_cu_check, last_alive_mono
            if self.config.boot_backend == "public_api":
                liveness = self._verify_session_missing_or_alive(
                    session_name,
                    own_endpoints=session_own_endpoints,
                    pre_create_snapshot=session_pre_snapshot,
                    public_api_runtime_id=self._public_api_runtime_id or session_endpoint,
                )
                if liveness.status == "alive":
                    last_alive_mono = self.monotonic_fn()
                    return False
                if liveness.status == "transient_error":
                    return False
            else:
                live_entries: list[ColabSessionEntry] | None = None
                try:
                    live_entries = self.transport.list_session_entries()
                except BootAbuseBlockedError:
                    raise
                except Exception as sess_exc:
                    # Mac offline / network down: cannot verify server sessions; wait for recovery.
                    self._log(
                        f"poll_session_liveness_check_error:{error_source}:{type(sess_exc).__name__}:{sess_exc}"
                    )
                if live_entries is None:
                    return False
                if any((not e.is_unnamed_orphan) and e.identifier == session_name for e in live_entries):
                    # Confirmed VM is still alive on Colab server.
                    last_alive_mono = self.monotonic_fn()
                    return False

                # F1: Re-check `sessions` + `usage` before declaring `session_lost`!
                liveness = self._verify_session_missing_or_alive(
                    session_name,
                    own_endpoints=session_own_endpoints,
                    pre_create_snapshot=session_pre_snapshot,
                    initial_entries=live_entries,
                )
                if liveness.status == "alive":
                    last_alive_mono = self.monotonic_fn()
                    return False

            # VM vanished mid-run (or unverified mismatch to be fail-closed in `finally:`)!
            alive_wall_s = max(0.0, last_alive_mono - session_started_mono)
            last_cu_check = cu_meter.evaluate(
                wall_s=alive_wall_s,
                current_usage=(liveness.usage or current_usage),
            )
            final_status = "session_lost"
            final_detail = (
                f"vm_session_lost_mid_poll:{session_name}"
                f":source={error_source}:consecutive_errors={consecutive_status_errors}"
                f":liveness={liveness.status}"
            )
            try:
                self.heartbeat_writer.write(
                    cohort_id=self.config.cohort_id,
                    stage="session_lost",
                    run_key=self.config.run_key,
                    session_id=session_name,
                    authorized_at=authorized_at,
                    cu_used=last_cu_check.total_effective_cu,
                    detail=final_detail,
                )
            except Exception as hb_exc:
                self._log(f"heartbeat_write_transient_error:{type(hb_exc).__name__}:{hb_exc}")
            self._emit_alert(
                code="session_lost",
                message=final_detail,
                session_name=session_name,
                details={
                    "error_source": error_source,
                    "consecutive_errors": consecutive_status_errors,
                    "alive_wall_s": round(alive_wall_s, 3),
                    "liveness_status": liveness.status,
                    "liveness_reason": liveness.failure_reason,
                    "active_sessions": [e.identifier for e in liveness.live_entries],
                },
            )
            return True

        mid_run_abuse_signal: str | None = None
        mid_run_abuse_detail: str = ""
        mid_run_abuse_phase: str = "mid_run_poll"
        mid_run_block_already_recorded = False
        token_refresh_failing_alerted = False
        try:
            while True:
                poll_count += 1
                now_mono = self.monotonic_fn()
                wall_s = max(0.0, now_mono - session_started_mono)

                # 0. Card #921 Item 5 + CR r1 S1/S2: Re-query `colab sessions` on EVERY poll so any
                #    CONFIRMED mid-run foreign VM (named foreign session or unnamed `[?]` when our own
                #    endpoint is recorded) immediately switches CU cap & monthly budget accounting to
                #    own `wall_s / 3600 * L4_CU_PER_HOUR` while still recording raw `usage_delta_cu`
                #    for reconciliation. Unidentified/unnamed VMs when own endpoint is unknown keep
                #    conservative `max(wall_cu, usage_delta)` behavior (S1).
                poll_confirmed_foreign_vms: list[str] = []
                try:
                    poll_entries = self._list_session_entries_for_active_backend()
                except BootAbuseBlockedError:
                    raise
                except Exception as sess_exc:
                    self._log(f"poll_sessions_check_transient_error:{type(sess_exc).__name__}:{sess_exc}")
                    poll_entries = None
                if poll_entries is not None:
                    poll_part = self._partition_session_ownership(
                        session_name,
                        poll_entries,
                        own_endpoints=session_own_endpoints,
                        pre_create_snapshot=session_pre_snapshot,
                        own_vm_identified=bool(session_own_endpoints),
                    )
                    poll_confirmed_foreign_vms = list(poll_part.foreign_sessions)

                # 1. Dual CU check: wall_s/3600*2.73 AND colab usage delta (taking max unless confirmed foreign VM seen).
                current_usage: ColabUsageSnapshot | None = None
                try:
                    current_usage = self.transport.query_usage()
                except BootAbuseBlockedError:
                    raise
                except Exception as exc:
                    self._log(f"usage_query_transient_error:{type(exc).__name__}:{exc}")

                if poll_confirmed_foreign_vms and not cu_meter.foreign_sessions_present:
                    cu_meter.foreign_sessions_present = True
                    msg = (
                        f"poll_foreign_vm_detected_switching_to_own_wall_cu:poll={poll_count}"
                        f":other_vms={poll_confirmed_foreign_vms}"
                        f":active_assignments={current_usage.active_assignments if current_usage is not None else None}"
                    )
                    self._log(msg)
                    append_ledger_event(
                        self.config.run_dir,
                        "foreign_vm_detected_mid_run",
                        {
                            "poll": poll_count,
                            "session_name": session_name,
                            "other_vms": poll_confirmed_foreign_vms,
                            "active_assignments": (
                                current_usage.active_assignments if current_usage is not None else None
                            ),
                            "accounting_mode": "wall_clock_foreign_vm_active",
                        },
                        extra_secrets=self._extra_secrets,
                    )
                    self._emit_alert(
                        code="foreign_vm_detected_mid_run",
                        message=msg,
                        session_name=session_name,
                        details={
                            "poll": poll_count,
                            "foreign_sessions": poll_confirmed_foreign_vms,
                            "active_assignments": (
                                current_usage.active_assignments if current_usage is not None else None
                            ),
                            "accounting_mode": "wall_clock_foreign_vm_active",
                        },
                        write_ledger=False,
                    )

                last_cu_check = cu_meter.evaluate(wall_s=wall_s, current_usage=current_usage)
                # F3 + Card #921 Item 5: Persist cumulative_cu + monthly_cu on EVERY poll so Mac crash never
                # drops booked CU; when foreign_sessions_present=True, own wall_cu is authoritative (not
                # inflated by an earlier balance-delta poll before foreign VM appeared in list_sessions).
                self._book_session_cu_in_state(
                    state,
                    prior_run_cu=prior_run_cu,
                    prior_month_cu=prior_month_cu,
                    session_month=session_month,
                    check_result=last_cu_check,
                    started_at_iso=session_started_iso,
                    monotonic_floor=(not cu_meter.foreign_sessions_present),
                )
                state["active_session"] = _active_session_payload(last_cu_check.session_effective_cu)
                self._save_state(state)
                append_ledger_event(
                    self.config.run_dir,
                    "poll_cu_check",
                    {
                        "poll": poll_count,
                        "session_name": session_name,
                        "foreign_sessions_present": cu_meter.foreign_sessions_present,
                        **last_cu_check.to_dict(),
                    },
                    extra_secrets=self._extra_secrets,
                )

                if last_cu_check.exceeded:
                    final_status = "stopped_cu_cap"
                    final_detail = (
                        f"cu_cap_exceeded:effective={last_cu_check.total_effective_cu}"
                        f":combined={last_cu_check.combined_effective_cu}"
                        f":sibling_prior={last_cu_check.sibling_prior_cu}"
                        f":cap={last_cu_check.stage_cu_cap}:session_cap={last_cu_check.session_cu_cap}"
                        f":source={last_cu_check.limiting_source}"
                    )
                    try:
                        self.heartbeat_writer.write(
                            cohort_id=self.config.cohort_id,
                            stage="stopped_cu_cap",
                            run_key=self.config.run_key,
                            session_id=session_name,
                            authorized_at=authorized_at,
                            cu_used=last_cu_check.total_effective_cu,
                            detail=final_detail,
                        )
                    except Exception as exc:
                        self._log(f"heartbeat_write_transient_error:{type(exc).__name__}:{exc}")
                    self._emit_alert(
                        code="cu_cap_exceeded",
                        message=final_detail,
                        session_name=session_name,
                        details=last_cu_check.to_dict(),
                    )
                    break

                # 1b. Card #702 SPEC §3.8: Cooperative 3-hour max runtime guard (in addition to detached watchdog).
                if (
                    self.config.boot_backend == "public_api"
                    and wall_s >= float(self.config.public_api_max_runtime_s)
                ):
                    final_status = "killed_max_wall"
                    final_detail = (
                        f"public_api_max_runtime_exceeded:wall_s={round(wall_s, 1)}"
                        f":limit_s={self.config.public_api_max_runtime_s}"
                    )
                    try:
                        self.heartbeat_writer.write(
                            cohort_id=self.config.cohort_id,
                            stage=f"{self.config.run_mode}_killed_max_wall",
                            run_key=self.config.run_key,
                            session_id=session_name,
                            authorized_at=authorized_at,
                            cu_used=last_cu_check.total_effective_cu,
                            detail=final_detail,
                        )
                    except Exception as exc:
                        self._log(f"heartbeat_write_transient_error:{type(exc).__name__}:{exc}")
                    self._emit_alert(
                        code="public_api_max_runtime_exceeded",
                        message=final_detail,
                        session_name=session_name,
                        details={
                            "wall_s": round(wall_s, 3),
                            "max_runtime_s": int(self.config.public_api_max_runtime_s),
                        },
                    )
                    break

                # 1c. Card #702 SPEC §3.4 & §3.5: Proactive token refresh (T-10m) & missing-registration recovery.
                if self.config.boot_backend == "public_api":
                    try:
                        self._ensure_public_api_registration_and_token(
                            "poll",
                            force_refresh=False,
                            raise_on_transient=False,
                        )
                    except PublicApiTokenRefreshFailedError as refresh_exc:
                        # Endpoint drift still fails closed. Any other refresh failure is a Mac-side
                        # network/API outage: the detached VM job keeps running and the next GET mints a
                        # new token, so keep polling (bounded by CU cap, max runtime, and watchdog).
                        if refresh_exc.endpoint_changed:
                            raise
                        consecutive_status_errors += 1
                        self._log(
                            f"poll_token_refresh_transient_error:streak={consecutive_status_errors}"
                            f":expired={refresh_exc.token_expired}"
                        )
                        if not token_refresh_failing_alerted:
                            token_refresh_failing_alerted = True
                            self._emit_alert(
                                code="public_api_token_refresh_failing",
                                message=str(refresh_exc),
                                session_name=session_name,
                                details={
                                    "poll": poll_count,
                                    "token_expired": refresh_exc.token_expired,
                                    "vm_kept_running": True,
                                },
                            )
                        if consecutive_status_errors >= status_err_threshold:
                            if _check_session_liveness_on_error_streak(error_source="token_refresh"):
                                break
                        _maybe_emit_idle_alert(self.monotonic_fn())
                        self.sleep_fn(self.config.poll_interval_seconds)
                        continue
                    except Exception as poll_pub_exc:
                        if not _is_public_api_runtime_gone_exc(poll_pub_exc):
                            raise
                        # Explicit HTTP 404 -> VM disappeared.
                        alive_wall_s = max(0.0, last_alive_mono - session_started_mono)
                        last_cu_check = cu_meter.evaluate(
                            wall_s=alive_wall_s,
                            current_usage=current_usage,
                        )
                        final_status = "session_lost"
                        final_detail = (
                            f"vm_session_lost_mid_poll:{session_name}:source=public_api_get_404"
                        )
                        self._emit_alert(
                            code="session_lost",
                            message=final_detail,
                            session_name=session_name,
                            details={
                                "error_source": "public_api_get_404",
                                "runtime_id": self._public_api_runtime_id,
                            },
                        )
                        break

                # 2. Poll VM status.json; on >= N consecutive failures check `colab sessions` (F3).
                try:
                    remote_status = self._fetch_remote_status(session_name, remote_status_path)
                except BootAbuseBlockedError:
                    raise
                except Exception as exc:
                    if _is_public_api_runtime_gone_exc(exc):
                        alive_wall_s = max(0.0, last_alive_mono - session_started_mono)
                        last_cu_check = cu_meter.evaluate(
                            wall_s=alive_wall_s,
                            current_usage=current_usage,
                        )
                        final_status = "session_lost"
                        final_detail = (
                            f"vm_session_lost_mid_poll:{session_name}:source=public_api_get_404"
                        )
                        self._emit_alert(
                            code="session_lost",
                            message=final_detail,
                            session_name=session_name,
                            details={
                                "error_source": "public_api_get_404",
                                "runtime_id": self._public_api_runtime_id,
                            },
                        )
                        break
                    consecutive_status_errors += 1
                    self._log(
                        f"poll_status_transient_error:streak={consecutive_status_errors}:{type(exc).__name__}:{exc}"
                    )
                    append_ledger_event(
                        self.config.run_dir,
                        "poll_transient_error",
                        {
                            "poll": poll_count,
                            "consecutive_errors": consecutive_status_errors,
                            "error": f"{type(exc).__name__}:{exc}",
                        },
                        extra_secrets=self._extra_secrets,
                    )

                    if consecutive_status_errors >= status_err_threshold:
                        if _check_session_liveness_on_error_streak(error_source="status_download"):
                            break

                    # F3: Never skip 45-min idle check during transient status errors.
                    _maybe_emit_idle_alert(self.monotonic_fn())
                    self.sleep_fn(self.config.poll_interval_seconds)
                    continue

                # Status fetch succeeded -> VM confirmed alive at this instant.
                last_alive_mono = self.monotonic_fn()
                token_refresh_failing_alerted = False

                # 3. Write Mac GCS heartbeat (C4 contract) after confirming VM liveness.
                try:
                    self.heartbeat_writer.write(
                        cohort_id=self.config.cohort_id,
                        stage=f"{self.config.run_mode}_running",
                        run_key=self.config.run_key,
                        session_id=session_name,
                        authorized_at=authorized_at,
                        cu_used=last_cu_check.total_effective_cu,
                        detail=f"poll={poll_count}:downloaded={len(downloaded_files)}",
                    )
                except Exception as exc:
                    self._log(f"heartbeat_write_transient_error:{type(exc).__name__}:{exc}")

                remote_state = str(remote_status.get("state") or "running").strip()
                remote_files = remote_status.get("outbox_files") or []
                completed_tasks = tuple(sorted(str(t) for t in (remote_status.get("completed_tasks") or [])))
                is_terminal = remote_state in ("completed", "failed", "killed_max_wall")

                # 4. Incrementally download completed artifacts (filtered by outbox_filter; F3 retry while running).
                poll_failed_downloads: list[str] = []
                newly_synced = self._sync_outbox_incremental(
                    session_name=session_name,
                    remote_outbox_dir=remote_outbox_dir,
                    remote_files=remote_files,
                    downloaded_files=downloaded_files,
                    excluded_outbox_paths=excluded_outbox_paths,
                    fail_on_sha_mismatch=is_terminal,
                    failed_downloads=poll_failed_downloads,
                )

                # F3: Running-phase download errors count toward `status_error_session_check_threshold`
                # so a vanished VM still transitions cleanly to `session_lost`, while transient glitches
                # retry on the next poll without killing the VM.
                if poll_failed_downloads:
                    consecutive_status_errors += 1
                    if consecutive_status_errors >= status_err_threshold:
                        if _check_session_liveness_on_error_streak(error_source="outbox_download"):
                            break

                # 4b. Lightweight Jupyter kernel keepalive while running (`board#781` Issue 3).
                # Keeps the Colab kernel active to prevent idle reaper eviction while preserving
                # detached `nohup` resilience, and shares `consecutive_status_errors` / `session_lost`.
                keepalive_ok = True
                if not is_terminal and self.config.keepalive_enabled:
                    keepalive_ok = self._run_poll_keepalive(
                        session_name=session_name,
                        poll_count=poll_count,
                    )
                    if keepalive_ok:
                        last_alive_mono = self.monotonic_fn()
                        keepalive_failing_alerted = False
                    else:
                        consecutive_status_errors += 1
                        if consecutive_status_errors >= status_err_threshold:
                            if _check_session_liveness_on_error_streak(error_source="kernel_keepalive"):
                                break
                            if not keepalive_failing_alerted:
                                keepalive_failing_alerted = True
                                self._emit_alert(
                                    code="keepalive_failing",
                                    message=(
                                        f"kernel_keepalive_failing_session_alive:{session_name}"
                                        f":consecutive_errors={consecutive_status_errors}"
                                    ),
                                    session_name=session_name,
                                    details={
                                        "error_source": "kernel_keepalive",
                                        "consecutive_errors": consecutive_status_errors,
                                        "threshold": status_err_threshold,
                                        "poll": poll_count,
                                    },
                                )

                if not poll_failed_downloads and keepalive_ok:
                    consecutive_status_errors = 0

                if remote_state == "completed":
                    # S3: Quarantine any running-phase downloads absent from final VM outbox list
                    # (preserving complete windows resumed from prior sessions).
                    self._quarantine_unlisted_outbox_files(
                        session_name=session_name,
                        remote_files=remote_files,
                        downloaded_files=downloaded_files,
                        preserved_rel_paths=preserved_resumed,
                    )

                # Track task progress for 45-min idle guard.
                made_progress = bool(newly_synced) or (completed_tasks != last_completed_tasks)
                if made_progress:
                    last_completed_tasks = completed_tasks
                    last_progress_mono = self.monotonic_fn()
                    idle_alerted_at_progress = False

                state.update({
                    "downloaded_files": downloaded_files,
                    "excluded_outbox_paths": excluded_outbox_paths,
                    "last_completed_tasks": list(last_completed_tasks),
                    "active_session": _active_session_payload(last_cu_check.session_effective_cu),
                })
                self._book_session_cu_in_state(
                    state,
                    prior_run_cu=prior_run_cu,
                    prior_month_cu=prior_month_cu,
                    session_month=session_month,
                    check_result=last_cu_check,
                    started_at_iso=session_started_iso,
                    monotonic_floor=(not cu_meter.foreign_sessions_present),
                )
                self._save_state(state)

                if remote_state == "completed":
                    # F2/F4/S5: Download & verify VM execution_receipt.json.
                    execution_receipt_path = self._fetch_and_verify_execution_receipt(
                        session_name=session_name,
                        remote_receipt_path=remote_receipt_path,
                        expected_shim_sha256=expected_shim_sha256,
                        expected_env_tree_sha256=expected_env_tree_sha256,
                    )
                    final_status = "completed"
                    final_detail = f"completed_files={len(downloaded_files)}"
                    try:
                        self.heartbeat_writer.write(
                            cohort_id=self.config.cohort_id,
                            stage=f"{self.config.run_mode}_completed",
                            run_key=self.config.run_key,
                            session_id=session_name,
                            authorized_at=authorized_at,
                            cu_used=last_cu_check.total_effective_cu,
                            detail=final_detail,
                        )
                    except Exception as exc:
                        self._log(f"heartbeat_write_transient_error:{type(exc).__name__}:{exc}")
                    break

                if remote_state in ("failed", "killed_max_wall"):
                    final_status = remote_state
                    final_detail = _redact_secrets(
                        remote_status.get("error") or f"remote_state={remote_state}:rc={remote_status.get('exit_code')}",
                        extra_secrets=self._extra_secrets,
                    )
                    try:
                        self.heartbeat_writer.write(
                            cohort_id=self.config.cohort_id,
                            stage=f"{self.config.run_mode}_{remote_state}",
                            run_key=self.config.run_key,
                            session_id=session_name,
                            authorized_at=authorized_at,
                            cu_used=last_cu_check.total_effective_cu,
                            detail=final_detail,
                        )
                    except Exception as exc:
                        self._log(f"heartbeat_write_transient_error:{type(exc).__name__}:{exc}")
                    self._emit_alert(
                        code=f"remote_{remote_state}",
                        message=final_detail,
                        session_name=session_name,
                        details={"exit_code": remote_status.get("exit_code")},
                    )
                    break

                # 5. 45-min idle progress alert (SPEC §4).
                _maybe_emit_idle_alert(self.monotonic_fn())
                self.sleep_fn(self.config.poll_interval_seconds)
        except BootAbuseBlockedError as poll_abuse_exc:
            mid_run_abuse_signal = (
                poll_abuse_exc.abuse_signal
                or extract_abuse_signal(poll_abuse_exc)
                or "http_403"
            )
            mid_run_abuse_detail = str(poll_abuse_exc)
            mid_run_abuse_phase = str(
                getattr(poll_abuse_exc, "_abuse_phase", None) or "mid_run_poll"
            )
            mid_run_block_already_recorded = bool(
                getattr(poll_abuse_exc, "_block_already_recorded", False)
            )
            raise
        except Exception as poll_other_exc:
            if not is_non_abuse_config_403(poll_other_exc):
                sig = extract_abuse_signal(poll_other_exc)
                if sig is not None:
                    mid_run_abuse_signal = sig
                    mid_run_abuse_detail = f"{type(poll_other_exc).__name__}:{poll_other_exc}"
            raise
        finally:
            with shield_termination_signals():
                post_usage: ColabUsageSnapshot | None = None
                try:
                    session_stopped, sessions_verified_empty, post_usage = self._stop_and_verify_cleanup(
                        session_name,
                        ignore_not_found=(final_status == "session_lost"),
                        own_endpoints=session_own_endpoints,
                        pre_create_snapshot=session_pre_snapshot,
                        unconfirmed_out=teardown_unconfirmed,
                        foreign_out=teardown_foreign,
                        require_usage_verification=(final_status == "session_lost"),
                    )
                except Exception as exc:
                    cleanup_exc = exc
                    self._log(f"session_cleanup_error:{type(exc).__name__}:{exc}")
                # Record sealed cumulative CU & per-month CU, then clear active_session marker.
                # F3: On `session_lost`, cap wall-clock at `last_alive_mono` so dead-VM time never bills phantom CU.
                if final_status == "session_lost":
                    final_wall_s = max(0.0, last_alive_mono - session_started_mono)
                else:
                    final_wall_s = max(0.0, self.monotonic_fn() - session_started_mono)
                if post_usage is None:
                    try:
                        with self._colab_teardown_guard():
                            post_usage = self.transport.query_usage()
                    except Exception as post_u_exc:
                        post_u_sig = (
                            None
                            if is_non_abuse_config_403(post_u_exc)
                            else extract_abuse_signal(post_u_exc)
                        )
                        if post_u_sig is not None and mid_run_abuse_signal is None:
                            mid_run_abuse_signal = post_u_sig
                            mid_run_abuse_detail = f"post_teardown_usage:{type(post_u_exc).__name__}:{post_u_exc}"
                # Card #921 Item 5 + CR r1 S1: If a CONFIRMED foreign VM appeared between the last
                # poll and teardown, switch to own wall_cu before booking final CU so monthly budget
                # is not polluted. Unconfirmed `[?]` or unidentified assignments stay conservative.
                if not cu_meter.foreign_sessions_present and teardown_foreign:
                    cu_meter.foreign_sessions_present = True
                last_cu_check = cu_meter.evaluate(wall_s=final_wall_s, current_usage=post_usage)
                self._book_session_cu_in_state(
                    state,
                    prior_run_cu=prior_run_cu,
                    prior_month_cu=prior_month_cu,
                    session_month=session_month,
                    check_result=last_cu_check,
                    started_at_iso=session_started_iso,
                    monotonic_floor=(final_status != "session_lost") and (not cu_meter.foreign_sessions_present),
                )
                state["downloaded_files"] = downloaded_files
                state["excluded_outbox_paths"] = excluded_outbox_paths
                if self.config.boot_backend == "public_api":
                    state["public_api_telemetry"] = {
                        "runtime_id": self._public_api_runtime_id or session_endpoint,
                        "boot_requested_at_iso": self._public_api_boot_requested_iso or session_started_iso,
                        "closed_at_iso": self.now_fn().astimezone(timezone.utc).isoformat(),
                        "token_refresh_count": int(self._public_api_token_refresh_count),
                        "exec_hang_count": len(self._public_api_exec_hangs),
                        "exec_hangs": list(self._public_api_exec_hangs),
                    }
                if cleanup_exc is None:
                    state["active_session"] = None
                    state["pending_session"] = None
                    if not teardown_unconfirmed:
                        # CR r2 S1: Verified stop clears any prior `unconfirmed_vm` (e.g. after reconnect recovery).
                        state["unconfirmed_vm"] = None
                        state["vm_verification_status"] = "confirmed"
                else:
                    # F3: Teardown stop/verify FAILED -> KEEP `active_session` intact AND mark
                    # `unconfirmed` so next startup never clears ownership or opens a second VM!
                    state["vm_verification_status"] = "unconfirmed"
                    state["unconfirmed_vm"] = {
                        "status": "unconfirmed",
                        "label_zh": "未確認",
                        "endpoints": list(session_own_endpoints),
                        "path": "teardown",
                        "reason": _redact_secrets(
                            f"teardown_cleanup_failed:{cleanup_exc}",
                            extra_secrets=self._extra_secrets,
                        ),
                        "session_name": session_name,
                        "detected_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                        "action_required": "inspect_colab_sessions_confirm_vm_ownership_then_clear_unconfirmed_vm",
                    }
                self._save_state(state)
                append_ledger_event(
                    self.config.run_dir,
                    "session_closed",
                    {
                        "session_name": session_name,
                        "status": final_status,
                        "session_stopped": session_stopped,
                        "sessions_verified_empty": sessions_verified_empty,
                        "verification_status": (
                            "unconfirmed" if (teardown_unconfirmed or cleanup_exc is not None) else "confirmed"
                        ),
                        **(
                            {"unconfirmed_endpoints": list(teardown_unconfirmed)}
                            if teardown_unconfirmed
                            else {}
                        ),
                        **(
                            {"cleanup_error": _redact_secrets(str(cleanup_exc), extra_secrets=self._extra_secrets)}
                            if cleanup_exc is not None
                            else {}
                        ),
                        "session_month": session_month,
                        "foreign_sessions_present": cu_meter.foreign_sessions_present,
                        **(
                            {
                                "boot_backend": "public_api",
                                "runtime_id": self._public_api_runtime_id or session_endpoint,
                                "token_refresh_count": int(self._public_api_token_refresh_count),
                                "exec_hang_count": len(self._public_api_exec_hangs),
                            }
                            if self.config.boot_backend == "public_api"
                            else {}
                        ),
                        **last_cu_check.to_dict(),
                    },
                    extra_secrets=self._extra_secrets,
                )
                # CR r3 F2: If 403/abuse occurred mid-run, ALWAYS stop the VM FIRST (above), THEN
                # persist `global_block` (emitting loud 「封鎖沒有記到」 alert if ledger write fails)!
                if mid_run_abuse_signal is not None and not mid_run_block_already_recorded:
                    self._record_global_block_or_alert(
                        abuse_signal=mid_run_abuse_signal,
                        reason=mid_run_abuse_detail,
                        session_name=session_name,
                        backend=self.config.boot_backend,
                        phase=mid_run_abuse_phase,
                    )
                if hasattr(self.transport, "clear_session_state"):
                    self.transport.clear_session_state(session_name)

        if cleanup_exc is not None:
            raise SessionCleanupError(
                _redact_secrets(
                    f"cleanup_failed_after_{final_status}:{cleanup_exc}",
                    extra_secrets=self._extra_secrets,
                )
            ) from cleanup_exc

        manifest_path = self._write_vm_sha256_manifest(downloaded_files)
        if teardown_unconfirmed:
            self._record_unconfirmed_vm_and_raise(
                state=state,
                session_name=session_name,
                endpoints=teardown_unconfirmed,
                path="teardown",
                reason=f"teardown_unconfirmed_unnamed_vm_after_{final_status}",
                own_targets_stopped=[session_name] if session_stopped else [],
                authorized_at=authorized_at,
            )
        return RunResult(
            status=final_status,
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            run_mode=self.config.run_mode,
            session_name=session_name,
            outbox_dir=self.config.outbox_dir,
            vm_sha256_manifest_path=manifest_path,
            downloaded_files=downloaded_files,
            excluded_outbox_paths=excluded_outbox_paths,
            cu_summary=last_cu_check.to_dict(),
            alerts=list(self.alerts),
            session_stopped=session_stopped,
            sessions_verified_empty=sessions_verified_empty,
            resume_plan=resume_plan,
            execution_receipt_path=execution_receipt_path,
            detail=final_detail,
            gpu_type=self.config.gpu_type,
            actual_gpu_type=self._actual_gpu_type or self.config.gpu_type,
        )

    def run(
        self,
        *,
        auth_grant: AuthGrant,
        stage_items: Sequence[StageItem],
        session_name: str,
        vm_env: Mapping[str, str] | None = None,
        code_tar_override: CodeTarResult | None = None,
        shim_tar_override: ShimTarResult | None = None,
    ) -> RunResult:
        """Execute a full R33 Colab session with runs_root flock, pre-VM guards, D9×D5 auth, pinned venv + frozen shim, and poll."""
        with self._acquire_runner_lock(operation="run", session_name=session_name):
            return self._run_locked(
                auth_grant=auth_grant,
                stage_items=stage_items,
                session_name=session_name,
                vm_env=vm_env,
                code_tar_override=code_tar_override,
                shim_tar_override=shim_tar_override,
            )

    def _run_locked(
        self,
        *,
        auth_grant: AuthGrant,
        stage_items: Sequence[StageItem],
        session_name: str,
        vm_env: Mapping[str, str] | None = None,
        code_tar_override: CodeTarResult | None = None,
        shim_tar_override: ShimTarResult | None = None,
    ) -> RunResult:
        self._global_block_outcome_this_run = None
        self._boot_abuse_alert_emitted_this_run = False
        self._last_boot_abuse_alert = None
        # 0. Pre-VM F2 pinned venv validation (fail closed before touching VM if system python configured).
        resolved_venv_python = self.config.resolved_venv_python
        resolved_entrypoint = self.config.resolved_vm_entrypoint
        resolved_probe_cmd = self.config.resolved_env_probe_command

        # 0b. Card #915 fail-closed pre-VM sibling runs_root validation (before writing run.json or colab new).
        # Sibling flocks are already held by `_acquire_runner_lock(operation="run")` so pass check_sibling_locks=False.
        if self.config.sibling_runs_roots:
            pre_ym = to_taipei_year_month(self.now_fn().astimezone(timezone.utc))
            try:
                validate_and_scan_sibling_runs_roots(
                    self.config.runs_root,
                    self.config.sibling_runs_roots,
                    year_month=pre_ym,
                    stage=self.config.stage,
                    current_run_key=self.config.run_key,
                    check_sibling_locks=False,
                )
            except SiblingRunsRootError as exc:
                self._emit_alert(
                    code="sibling_runs_root_invalid",
                    message=str(exc),
                    session_name=session_name,
                    details={"stage": self.config.stage, "year_month": pre_ym},
                    write_ledger=False,
                )
                raise

        # 1. Pre-VM D3 zero-credential check.
        assert_zero_vm_credentials(
            vm_env=vm_env or {},
            staged_paths=[item.rel_path for item in stage_items],
        )

        # 1b. Pre-VM F2 stage-binding second line of defense (BEFORE writing run.json, recovering stale sessions, or colab new).
        bound_request_rel, bound_request_payload = self._validate_stage_binding(stage_items)

        # Pass exact bound request path to `scripts.r33_colab.shim.run_job` unless caller already set `--request-path`.
        has_explicit_request_path = any(
            arg == "--request-path" or arg.startswith("--request-path=")
            for arg in resolved_entrypoint
        )
        uses_shim_run_job = (
            self.config.vm_entrypoint is None
            or "scripts.r33_colab.shim.run_job" in resolved_entrypoint
        )
        if uses_shim_run_job and not has_explicit_request_path:
            resolved_entrypoint = (
                *resolved_entrypoint,
                "--request-path",
                f"{self.config.remote_root.rstrip('/')}/staged/{bound_request_rel}",
            )

        # 1b-2. Pre-VM freeze of `allowed_outbox_prefixes` derived from validated `req_payload` (`#781` Must-Fix-1 / Should-1).
        (
            resolved_prep_prefix,
            frozen_allowed_outbox_prefixes,
            frozen_allowlist_sha,
        ) = self._freeze_allowed_outbox_prefixes_from_request(bound_request_payload)

        # 1c. Pre-VM Layer-1 Mac stager single-source GCS bucket verification (`#781`, fail-closed BEFORE VM).
        stage_bucket_receipt = self._verify_staged_inputs_single_source_bucket(
            stage_items,
            bound_request_payload,
        )

        self.config.run_dir.mkdir(parents=True, exist_ok=True)
        self.config.stage_dir.mkdir(parents=True, exist_ok=True)

        # 2. Build/verify producer-SHA code tar on Mac & check Image.from_id == lock receipt (BEFORE opening VM).
        code_tar = code_tar_override or build_producer_code_tar(
            self.config.repo_root,
            self.config.producer_source_sha,
            self.config.stage_dir / "code.tar",
        )
        lock_image_id = load_lock_receipt_image_id(self.config.lock_receipt_path)
        if code_tar.modal_app_image_id != lock_image_id:
            raise ImageIdMismatchError(
                f"modal_image_id_mismatch:modal_app={code_tar.modal_app_image_id}:lock_receipt={lock_image_id}"
            )

        # 2b. F2/F4: Independently package frozen shim + env probe & verify tree sha256 BEFORE opening VM.
        if shim_tar_override is not None:
            want_shim = self.config.shim_sha256.strip().lower().removeprefix("sha256:")
            if shim_tar_override.shim_tree_sha256.strip().lower() != want_shim:
                raise ShimVerificationError(
                    f"shim_tree_sha256_mismatch:actual={shim_tar_override.shim_tree_sha256}:expected={want_shim}"
                )
            if self.config.env_sha256 is not None:
                want_env = self.config.env_sha256.strip().lower().removeprefix("sha256:")
                actual_override_env = str(shim_tar_override.env_tree_sha256 or "").strip().lower().removeprefix("sha256:")
                if not actual_override_env or actual_override_env != want_env:
                    raise ShimVerificationError(
                        f"env_tree_sha256_mismatch:actual={actual_override_env}:expected={want_env}"
                    )
            shim_tar = shim_tar_override
        else:
            shim_src = self.config.shim_source_root or Path(__file__).resolve().parents[1]
            shim_tar = build_frozen_shim_tar(
                shim_src,
                self.config.stage_dir / "shim.tar",
                expected_shim_sha256=self.config.shim_sha256,
                expected_env_sha256=self.config.env_sha256,
            )

        # Card #1040: Pre-VM pinned venv lock & setup command verification (0 boots on error).
        effective_venv_lock_path = self.config.resolved_venv_lock_path
        venv_lock_sha: str | None = None
        if effective_venv_lock_path is not None:
            lock_path = Path(effective_venv_lock_path)
            if not lock_path.is_file():
                raise StagingVerificationError(f"venv_lock_missing:{lock_path}")
            venv_lock_sha = sha256_file(lock_path)
            want_lock = self.config.lock_sha256.strip().lower().removeprefix("sha256:")
            if venv_lock_sha != want_lock:
                raise StagingVerificationError(
                    f"venv_lock_sha256_mismatch:actual={venv_lock_sha}:expected={want_lock}"
                )

        effective_venv_setup_command = self.config.resolved_venv_setup_command
        if not effective_venv_setup_command and self.config.venv_python_path is None:
            raise PinnedVenvError(
                "venv_setup_command_missing:fresh_vm_has_no_pinned_venv:refusing_to_boot"
            )

        stage_list_sha: str | None = None
        if self.config.stage_list_path is not None:
            sl_path = Path(self.config.stage_list_path)
            if not sl_path.is_file():
                raise StagingVerificationError(f"stage_list_missing:{sl_path}")
            stage_list_sha = sha256_file(sl_path)

        # 3. Write or verify immutable `run.json` (F4: freezes lock, code_tar, shim, env_tree, shim_tar, image_id).
        now_utc = self.now_fn().astimezone(timezone.utc)
        now_iso = now_utc.isoformat()
        effective_max_vm_wall_s = (
            min(int(self.config.max_vm_wall_s), int(self.config.public_api_max_runtime_s))
            if self.config.boot_backend == "public_api"
            else int(self.config.max_vm_wall_s)
        )
        candidate_record = ImmutableRunRecord(
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            run_mode=self.config.run_mode,
            stage=self.config.stage,
            gpu_type=self.config.gpu_type,
            producer_source_sha=self.config.producer_source_sha,
            request_sha256=self.config.request_sha256,
            lock_sha256=self.config.lock_sha256,
            code_tar_sha256=code_tar.tar_sha256,
            shim_sha256=shim_tar.shim_tree_sha256,
            env_tree_sha256=shim_tar.env_tree_sha256,
            shim_tar_sha256=shim_tar.tar_sha256,
            image_id=lock_image_id,
            stage_cu_cap=self.config.stage_cu_cap,
            max_vm_wall_s=effective_max_vm_wall_s,
            idle_alert_seconds=int(self.config.idle_alert_seconds),
            created_at=now_iso,
            stage_bucket_receipt=stage_bucket_receipt,
            allowed_outbox_prefixes_sha256=frozen_allowlist_sha,
        )
        self._write_stage_bucket_receipt(stage_bucket_receipt)
        persisted_record, _ = write_or_verify_run_json(self.config.run_dir, candidate_record)

        # 4. Validate D5 AuthGrant (persisted grant_id uniqueness + run_key/request_sha256 check).
        state = self._load_state()
        used_grants: list[str] = list(state.get("used_grant_ids") or [])
        if auth_grant.grant_id in used_grants:
            raise AuthGrantExhaustedError(
                f"auth_grant_already_used_in_run_state:{auth_grant.grant_id}"
            )
        if auth_grant.run_key != self.config.run_key:
            raise AuthGrantMismatchError(
                f"auth_grant_run_key_mismatch:grant={auth_grant.run_key}:expected={self.config.run_key}"
            )
        if auth_grant.request_sha256.lower() != self.config.request_sha256.lower():
            raise AuthGrantMismatchError("auth_grant_request_sha256_mismatch")
        if auth_grant.consumed:
            raise AuthGrantExhaustedError(
                f"auth_grant_already_consumed:{auth_grant.grant_id}:one_colab_new_per_grant"
            )

        # 4a. F3 + S1 + Card #924: Reconcile any unclosed `active_session` or `pending_session`
        # left by a prior Mac crash (and refuse to proceed if `unconfirmed_vm` is present)
        # BEFORE checking monthly CU budget or opening a new VM.
        self._recover_stale_sessions_on_run_start(
            state=state,
            stage_cu_cap=persisted_record.stage_cu_cap,
            session_name=session_name,
        )

        # 4b. F2 / SPEC §9 / Card #915: Enforce calendar-month & combined-stage CU cap across self + sibling roots.
        year_month = to_taipei_year_month(now_utc)
        raw_monthly = state.get("monthly_cu") if isinstance(state.get("monthly_cu"), Mapping) else {}
        current_run_prior_cu = float(state.get("cumulative_cu") or 0.0)
        current_run_month_cu: float | None = (
            float(raw_monthly.get(year_month) or 0.0) if raw_monthly else None
        )
        try:
            budget_summary = check_monthly_cu_budget(
                self.config.runs_root,
                stage=self.config.stage,
                stage_cu_cap=persisted_record.stage_cu_cap,
                year_month=year_month,
                current_run_key=self.config.run_key,
                current_run_prior_cu=current_run_prior_cu,
                current_run_month_cu=current_run_month_cu,
                sibling_runs_roots=self.config.sibling_runs_roots,
                check_sibling_locks=False,
            )
        except (MonthlyCuBudgetExceededError, SiblingRunsRootError) as exc:
            alert_code = (
                "sibling_runs_root_invalid"
                if isinstance(exc, SiblingRunsRootError)
                else "monthly_cu_budget_exceeded"
            )
            self._emit_alert(
                code=alert_code,
                message=str(exc),
                session_name=session_name,
                details={"stage": self.config.stage, "year_month": year_month},
            )
            raise

        # 5. Compute resume plan (F4: complete windows + recovery evidence for OOF; S6/F2: auto-resolve ONLY from bound request).
        if self.config.run_mode == "oof":
            roster_repo = self.config.repo_root if has_alpha_model_roster(self.config.repo_root) else None
            eff_families = self.config.required_families
            eff_challengers = self.config.required_challengers
            if (
                self.config.auto_resolve_models_from_request
                and eff_families == DEFAULT_REQUIRED_FAMILIES
                and eff_challengers == DEFAULT_REQUIRED_CHALLENGERS
            ):
                eff_families, eff_challengers = resolve_required_oof_models_from_request(
                    bound_request_payload,
                    repo_root=roster_repo,
                )
            resume_plan = select_oof_resume_artifacts(
                self.config.outbox_dir,
                cohort_id=self.config.cohort_id,
                prep_prefix=resolved_prep_prefix,
                required_families=eff_families,
                required_challengers=eff_challengers,
                window_ids=self.config.window_ids,
                require_recovery_evidence=self.config.require_recovery_evidence,
                allowed_outbox_prefixes=frozen_allowed_outbox_prefixes,
                repo_root=roster_repo,
            )
        else:
            resume_plan = select_full_fit_resume_artifacts()

        # Package staged inputs tar (verifying Mac-side SHA-256 of every staged file BEFORE opening VM).
        inputs_tar = self.config.stage_dir / "staged_inputs.tar"
        inputs_tar_sha = _package_stage_tar(stage_items, inputs_tar)

        resume_tar: Path | None = None
        resume_tar_sha: str | None = None
        if resume_plan.staged_rel_paths:
            resume_items = [
                StageItem(
                    rel_path=rel,
                    local_path=self.config.outbox_dir / rel,
                    sha256=sha256_file(self.config.outbox_dir / rel),
                    category="resume",
                )
                for rel in resume_plan.staged_rel_paths
            ]
            assert_zero_vm_credentials(vm_env={}, staged_paths=[i.rel_path for i in resume_items])
            resume_tar = self.config.stage_dir / "resume_artifacts.tar"
            resume_tar_sha = _package_stage_tar(resume_items, resume_tar)

        remote_root = self.config.remote_root.rstrip("/")
        remote_status_path = f"{remote_root}/work/status.json"
        remote_outbox_dir = f"{remote_root}/outbox"
        remote_receipt_path = f"{remote_root}/work/execution_receipt.json"

        # 6 & 7. D9×D5 session acquisition with readback guard, S1 per-attempt monthly cap, & S1 orphan cleanup.
        acquired, grant_id, usage_start, session_started_mono = self._acquire_session_with_d9_d5_guard(
            auth_grant=auth_grant,
            session_name=session_name,
            state=state,
            remote_status_path=remote_status_path,
            remote_outbox_dir=remote_outbox_dir,
            remote_receipt_path=remote_receipt_path,
            stage_cu_cap=persisted_record.stage_cu_cap,
        )
        if not acquired:
            return RunResult(
                status=STATUS_GPU_UNAVAILABLE,
                run_key=self.config.run_key,
                cohort_id=self.config.cohort_id,
                run_mode=self.config.run_mode,
                session_name=None,
                outbox_dir=self.config.outbox_dir,
                vm_sha256_manifest_path=None,
                downloaded_files=dict(state.get("downloaded_files") or {}),
                excluded_outbox_paths=dict(state.get("excluded_outbox_paths") or {}),
                cu_summary={
                    "total_effective_cu": float(state.get("cumulative_cu") or 0.0),
                    "stage_cu_cap": persisted_record.stage_cu_cap,
                    "exceeded": False,
                },
                alerts=list(self.alerts),
                session_stopped=False,
                sessions_verified_empty=True,
                resume_plan=resume_plan,
                detail=STATUS_GPU_UNAVAILABLE,
                gpu_type=self.config.gpu_type,
                actual_gpu_type=None,
            )

        state["allowed_outbox_prefixes"] = list(frozen_allowed_outbox_prefixes)
        state["allowed_outbox_prefixes_sha256"] = frozen_allowlist_sha
        state["resumed_staged_rel_paths"] = list(resume_plan.staged_rel_paths)
        self._save_state(state)

        active_session_meta = state.get("active_session") if isinstance(state.get("active_session"), Mapping) else {}
        actual_gpu_for_run = str(
            active_session_meta.get("gpu_type") or self._actual_gpu_type or self.config.gpu_type
        )
        sibling_prior_cu = (
            float(active_session_meta["sibling_prior_cu"])
            if active_session_meta.get("sibling_prior_cu") is not None
            else float(budget_summary.get("sibling_same_stage_cu") or 0.0)
        )
        cu_meter = DualCuMeter(
            stage_cu_cap=float(budget_summary.get("effective_stage_cu_cap") or persisted_record.stage_cu_cap),
            usage_start=usage_start,
            cumulative_prior_cu=float(state.get("cumulative_cu") or 0.0),
            sibling_prior_cu=sibling_prior_cu,
            gpu_type=actual_gpu_for_run,
            foreign_sessions_present=bool(active_session_meta.get("foreign_sessions_present")),
            session_cu_cap=(
                float(self.config.public_api_session_cu_cap)
                if self.config.boot_backend == "public_api"
                else None
            ),
        )
        append_ledger_event(
            self.config.run_dir,
            "session_created",
            {
                "session_name": session_name,
                "grant_id": grant_id,
                "gpu_type": actual_gpu_for_run,
                "requested_gpu_type": self.config.gpu_type,
                "shim_tree_sha256": shim_tar.shim_tree_sha256,
                "venv_python": resolved_venv_python,
                "complete_windows_staged": list(resume_plan.complete_windows),
                "partial_windows_skipped": list(resume_plan.partial_windows_skipped),
            },
            extra_secrets=self._extra_secrets,
        )

        # From this point forward (pre-launch upload/setup/probe/launch), a Colab VM exists:
        # F1: Convert SIGTERM/SIGHUP ONLY during pre-launch setup (NOT once detached job is running
        # inside `_poll_loop`, where poller relies on SIGTERM exiting while leaving the VM & `active_session` alive!).
        launched = False
        pre_launch_session_lost = False
        pre_launch_abuse_signal: str | None = None
        pre_launch_abuse_detail: str = ""
        pre_launch_abuse_phase: str = "pre_launch"
        pre_launch_block_already_recorded = False
        with convert_termination_signals_to_keyboard_interrupt():
            try:
                self.heartbeat_writer.write(
                    cohort_id=self.config.cohort_id,
                    stage="staging",
                    run_key=self.config.run_key,
                    session_id=session_name,
                    authorized_at=auth_grant.authorized_at,
                    cu_used=cu_meter.cumulative_prior_cu,
                )

                # 7b. Card #702 SPEC §3.6: Mandatory L4/A100 `nvidia-smi` warmup (3x 90s, 20s gap) in public_api mode.
                if self.config.boot_backend == "public_api":
                    self._run_public_api_l4_warmup(session_name)

                # SA Ruling #2 (Card #1040 CR r2): Start the 60s post-connect retry window strictly
                # right after the VM is usable (after warmup succeeds in public_api mode, or right
                # after `colab new` returns in cli mode) — NEVER at boot request start!
                if hasattr(self.transport, "mark_session_connected"):
                    self.transport.mark_session_connected(session_name)

                # 8. Upload producer code tar, frozen shim tar, staged inputs, optional lock/stage_list, and resume tar.
                try:
                    code_parts = self.transport.upload_chunked(
                        session_name, code_tar.tar_path, "/content", self.config.stage_dir / "chunks_code"
                    )
                    shim_parts = self.transport.upload_chunked(
                        session_name, shim_tar.tar_path, "/content", self.config.stage_dir / "chunks_shim"
                    )
                    inputs_parts = self.transport.upload_chunked(
                        session_name, inputs_tar, "/content", self.config.stage_dir / "chunks_inputs"
                    )
                    resume_parts: list[str] = []
                    if resume_tar is not None:
                        resume_parts = self.transport.upload_chunked(
                            session_name, resume_tar, "/content", self.config.stage_dir / "chunks_resume"
                        )
                    if effective_venv_lock_path is not None:
                        self.transport.upload_file(session_name, Path(effective_venv_lock_path), "/content/modal_lock.txt")
                    if self.config.stage_list_path is not None:
                        self.transport.upload_file(session_name, Path(self.config.stage_list_path), "/content/stage_list.json")
                except BootAbuseBlockedError:
                    raise

                unpack_script = self.config.stage_dir / "prepare_vm.py"
                unpack_script.write_text(
                    _render_stage_unpack_script(
                        remote_root=remote_root,
                        code_tar_sha256=code_tar.tar_sha256,
                        code_parts=code_parts,
                        shim_tar_sha256=shim_tar.tar_sha256,
                        shim_parts=shim_parts,
                        inputs_tar_sha256=inputs_tar_sha,
                        inputs_parts=inputs_parts,
                        resume_tar_sha256=resume_tar_sha,
                        resume_parts=resume_parts,
                        venv_lock_sha256=venv_lock_sha,
                        stage_list_sha256=stage_list_sha,
                    ),
                    encoding="utf-8",
                )
                max_pc_attempts, pc_retry_delay_s = self._post_connect_retry_params()
                unpack_max_attempts = max(2, max_pc_attempts)
                rc: int | None = None
                timed_out = False
                out = ""
                err = ""
                sentinel: dict[str, Any] | None = None

                def _wait_if_unpack_done_or_locked() -> str:
                    """SA Ruling #3 (CR r4 Must-Fix 2): Poll every 5s up to `cli_timeout_s` (600s) while
                    `extract.lock` exists OR status query fails transiently.

                    Returns `"done"`, `"absent"`, or `"timeout"`; propagates `BootAbuseBlockedError` immediately.
                    """
                    wait_timeout_s = max(0.0, float(self.transport.cli_timeout_s))
                    poll_interval_s = float(
                        getattr(self.config, "unpack_wait_poll_interval_s", UNPACK_WAIT_POLL_INTERVAL_S)
                    )
                    if poll_interval_s <= 0.0:
                        poll_interval_s = UNPACK_WAIT_POLL_INTERVAL_S
                    wait_start_mono = self.monotonic_fn()
                    virtual_elapsed_s = 0.0
                    while True:
                        is_done, is_locked, query_ok = self._check_remote_unpack_state(
                            session_name=session_name,
                            remote_root=remote_root,
                            expected_code_sha=code_tar.tar_sha256,
                            expected_shim_sha=shim_tar.tar_sha256,
                            expected_inputs_sha=inputs_tar_sha,
                        )
                        if is_done:
                            return "done"
                        if query_ok and not is_locked:
                            return "absent"
                        mono_elapsed = max(0.0, self.monotonic_fn() - wait_start_mono)
                        elapsed_s = max(mono_elapsed, virtual_elapsed_s)
                        remaining_s = wait_timeout_s - elapsed_s
                        if remaining_s <= 1e-6:
                            return "timeout"
                        step_s = min(poll_interval_s, remaining_s)
                        self.sleep_fn(step_s)
                        virtual_elapsed_s += step_s

                for unpack_attempt in range(1, unpack_max_attempts + 1):
                    unpack_started_mono = self._transport_monotonic()
                    t_unpack = self.monotonic_fn()
                    try:
                        rc, timed_out, out, err = self.transport.exec_script(
                            session_name, unpack_script, timeout=self.transport.cli_timeout_s
                        )
                    except BootAbuseBlockedError:
                        raise
                    except Exception as unpack_exc:
                        wait_status = _wait_if_unpack_done_or_locked()
                        if wait_status == "done":
                            sentinel = {"ok": True, "recovered_after_hang": True}
                            timed_out = False
                            rc = 0
                            break
                        if wait_status == "timeout":
                            raise StagingVerificationError(
                                _redact_secrets(
                                    f"vm_stage_unpack_wait_timeout:timeout_s={self.transport.cli_timeout_s}"
                                    f":{type(unpack_exc).__name__}:{unpack_exc}",
                                    extra_secrets=self._extra_secrets,
                                )
                            ) from unpack_exc
                        within_pc = self._is_within_post_connect_window(
                            session_name, at_mono=unpack_started_mono
                        )
                        if self._is_transient_exec_exception(unpack_exc) and within_pc:
                            try:
                                content_files = self.transport.list_remote(session_name, "/content")
                            except BootAbuseBlockedError:
                                raise
                            except Exception:
                                content_files = []
                            can_retry_unpack = (
                                ("code.tar" in content_files or bool(code_parts))
                                and ("shim.tar" in content_files or bool(shim_parts))
                                and ("staged_inputs.tar" in content_files or bool(inputs_parts))
                            )
                            if can_retry_unpack and unpack_attempt < max_pc_attempts:
                                if pc_retry_delay_s > 0.0:
                                    self.sleep_fn(pc_retry_delay_s)
                                continue
                        raise
                    unpack_elapsed = max(0.0, self.monotonic_fn() - t_unpack)
                    sentinel = _parse_last_json_obj(out)
                    if not timed_out and rc == 0 and sentinel and sentinel.get("ok") is True:
                        break
                    is_transient_unpack = timed_out or (
                        rc != 0 and _is_transient_connect_or_timeout_error(f"{err}\n{out}")
                    )
                    within_pc = self._is_within_post_connect_window(
                        session_name, at_mono=unpack_started_mono
                    )
                    public_api_hang = timed_out and self.config.boot_backend == "public_api"
                    # SA Ruling #3: ALWAYS check `extract.done` / `extract.lock` on failure (including
                    # when a retry fails because the 1st invocation already consumed `/content/code.tar`,
                    # or after 60s when the 1st invocation actually finished!).
                    unpack_wait_status = _wait_if_unpack_done_or_locked()
                    unpack_already_done = unpack_wait_status == "done"
                    if public_api_hang:
                        self._record_public_api_exec_hang(
                            step="stage_unpack",
                            hang_duration_s=(
                                unpack_elapsed
                                if unpack_elapsed > 0.0
                                else self.transport.cli_timeout_s
                            ),
                            recovered_without_resend=unpack_already_done,
                            detail=("retry_attempt" if unpack_attempt > 1 else ""),
                        )
                    if unpack_already_done:
                        sentinel = {"ok": True, "recovered_after_hang": True}
                        timed_out = False
                        rc = 0
                        break
                    if unpack_wait_status == "timeout":
                        timed_out = True
                        err = f"vm_stage_unpack_wait_timeout:timeout_s={self.transport.cli_timeout_s}:{err}"
                        break
                    if is_transient_unpack and (within_pc or public_api_hang):
                        retry_cap = max_pc_attempts if within_pc else 2
                        if unpack_attempt < retry_cap:
                            # Retry ONLY if remote source tars are still present (unpack did not partially consume them).
                            try:
                                content_files = self.transport.list_remote(session_name, "/content")
                            except BootAbuseBlockedError:
                                raise
                            except Exception:
                                content_files = []
                            can_retry_unpack = (
                                ("code.tar" in content_files or bool(code_parts))
                                and ("shim.tar" in content_files or bool(shim_parts))
                                and ("staged_inputs.tar" in content_files or bool(inputs_parts))
                            )
                            if can_retry_unpack:
                                if within_pc and pc_retry_delay_s > 0.0:
                                    self.sleep_fn(pc_retry_delay_s)
                                continue
                    break
                if timed_out or rc != 0 or not (sentinel and sentinel.get("ok") is True):
                    detail = _redact_secrets(err or out, extra_secrets=self._extra_secrets)[-800:]
                    raise StagingVerificationError(f"vm_stage_unpack_failed:rc={rc}:timed_out={timed_out}:{detail}")

                # 8b. C1 pinned venv build step (detached background + status polling, `board#818`, auto-built per Card #1040).
                if effective_venv_setup_command:
                    self._run_detached_venv_setup(
                        session_name=session_name,
                        remote_root=remote_root,
                        venv_setup_command=effective_venv_setup_command,
                    )

                # 9. Mandatory VM env probe inside pinned venv (F2: never skipped, never system Py3.13).
                # Read-only -> safe to retry directly within the 60s post-connect window (SA Ruling #2).
                probe_script = self.config.stage_dir / "run_probe.py"
                probe_script.write_text(
                    "import json, os, subprocess, sys\n"
                    f"CMD = {json.dumps(list(resolved_probe_cmd))}\n"
                    f"CWD = {json.dumps(remote_root + '/code')}\n"
                    "if not CMD or not os.path.isabs(CMD[0]) or not os.path.isfile(CMD[0]):\n"
                    "    print(f'pinned_venv_interpreter_missing:{CMD[:1]}', file=sys.stderr)\n"
                    "    sys.exit(127)\n"
                    "proc = subprocess.run(CMD, cwd=CWD, capture_output=True, text=True)\n"
                    "if proc.stdout: print(proc.stdout)\n"
                    "if proc.returncode != 0 and proc.stderr: print(proc.stderr, file=sys.stderr)\n"
                    "sys.exit(proc.returncode)\n",
                    encoding="utf-8",
                )
                probe_to_s = min(300.0, self.transport.cli_timeout_s)
                probe_max_attempts = max(2, max_pc_attempts)
                p_rc: int | None = None
                p_to = False
                p_out = ""
                p_err = ""
                for probe_attempt in range(1, probe_max_attempts + 1):
                    probe_started_mono = self._transport_monotonic()
                    t_probe = self.monotonic_fn()
                    try:
                        (p_rc, p_to, p_out, p_err), transport_handled_pc = self._exec_script_call(
                            session_name,
                            probe_script,
                            timeout=probe_to_s,
                            retry_within_post_connect_window=True,
                        )
                    except BootAbuseBlockedError:
                        raise
                    except Exception as probe_exc:
                        within_pc = self._is_within_post_connect_window(
                            session_name, at_mono=probe_started_mono
                        )
                        if (
                            self._is_transient_exec_exception(probe_exc)
                            and within_pc
                            and probe_attempt < max_pc_attempts
                        ):
                            if pc_retry_delay_s > 0.0:
                                self.sleep_fn(pc_retry_delay_s)
                            continue
                        raise
                    probe_elapsed = max(0.0, self.monotonic_fn() - t_probe)
                    if not p_to and p_rc == 0:
                        break
                    is_transient_probe = p_to or (
                        p_rc != 0 and _is_transient_connect_or_timeout_error(f"{p_err}\n{p_out}")
                    )
                    within_pc = self._is_within_post_connect_window(
                        session_name, at_mono=probe_started_mono
                    )
                    if (
                        not transport_handled_pc
                        and is_transient_probe
                        and within_pc
                        and probe_attempt < max_pc_attempts
                    ):
                        if pc_retry_delay_s > 0.0:
                            self.sleep_fn(pc_retry_delay_s)
                        continue
                    if p_to and self.config.boot_backend == "public_api":
                        self._record_public_api_exec_hang(
                            step="env_probe",
                            hang_duration_s=probe_elapsed if probe_elapsed > 0.0 else probe_to_s,
                            detail=("retrying_readonly_probe" if probe_attempt == 1 else "retry_attempt"),
                        )
                        if probe_attempt < 2 and not transport_handled_pc:
                            continue
                        if probe_attempt < 2 and not within_pc:
                            continue
                    break
                if p_to or p_rc != 0:
                    detail = _redact_secrets(p_err or p_out, extra_secrets=self._extra_secrets)[-800:]
                    # `colab new` does not print the assigned GPU, so in cli mode the probe is the first
                    # place a silently downgraded VM shows up. `finally:` shuts the VM down.
                    if "gpu_name_mismatch:" in f"{p_out or ''}{p_err or ''}":
                        mismatch_msg = f"gpu_type_mismatch:requested={self.config.gpu_type}:env_probe:{detail}"
                        self._emit_alert(
                            code="gpu_type_mismatch",
                            message=mismatch_msg,
                            session_name=session_name,
                            details={"phase": "env_probe", "requested_gpu_type": self.config.gpu_type},
                        )
                        raise GpuTypeMismatchError(mismatch_msg, requested_gpu_type=self.config.gpu_type)
                    raise RunnerError(f"vm_env_probe_failed:rc={p_rc}:timed_out={p_to}:{detail}")

                # 10. Launch detached VM job inside pinned venv (setsid/SIGHUP-immune + hard self-kill).
                launcher_script = self.config.stage_dir / f"launch_{self.config.run_key}.py"
                launcher_script.write_text(
                    _render_detached_launcher_script(
                        remote_root=remote_root,
                        run_key=self.config.run_key,
                        cohort_id=self.config.cohort_id,
                        run_mode=self.config.run_mode,
                        producer_source_sha=self.config.producer_source_sha,
                        max_vm_wall_s=effective_max_vm_wall_s,
                        entrypoint=resolved_entrypoint,
                        gpu_type=self._actual_gpu_type or self.config.gpu_type,
                    ),
                    encoding="utf-8",
                )
                launch_to_s = min(180.0, self.transport.cli_timeout_s)
                launch_max_attempts = max(2, max_pc_attempts)
                l_rc: int | None = None
                l_to = False
                l_out = ""
                l_err = ""
                l_sentinel: dict[str, Any] | None = None
                for launch_attempt in range(1, launch_max_attempts + 1):
                    launch_started_mono = self._transport_monotonic()
                    t_launch = self.monotonic_fn()
                    try:
                        l_rc, l_to, l_out, l_err = self.transport.exec_script(
                            session_name, launcher_script, timeout=launch_to_s
                        )
                    except BootAbuseBlockedError:
                        raise
                    except Exception as launch_exc:
                        within_pc = self._is_within_post_connect_window(
                            session_name, at_mono=launch_started_mono
                        )
                        if self._is_transient_exec_exception(launch_exc):
                            # SA Ruling #3 + Suggestion 2: Check remote FIRST (even after 60s!):
                            # if already started -> attach & wait; if NOT started -> ONLY resend
                            # when `confirmed_absent` AND within the 60s post-connect window!
                            already_started, confirmed_absent = self._check_remote_detached_job_started(
                                session_name=session_name,
                                remote_root=remote_root,
                            )
                            if already_started:
                                l_sentinel = {
                                    "ok": True,
                                    "recovered_after_hang": True,
                                    "already_started": True,
                                }
                                l_to = False
                                l_rc = 0
                                break
                            if within_pc and confirmed_absent and launch_attempt < max_pc_attempts:
                                if pc_retry_delay_s > 0.0:
                                    self.sleep_fn(pc_retry_delay_s)
                                continue
                        raise
                    launch_elapsed = max(0.0, self.monotonic_fn() - t_launch)
                    l_sentinel = _parse_last_json_obj(l_out)
                    if not l_to and l_rc == 0 and l_sentinel and l_sentinel.get("ok") is True:
                        break
                    is_transient_launch = l_to or (
                        l_rc != 0 and _is_transient_connect_or_timeout_error(f"{l_err}\n{l_out}")
                    )
                    within_pc = self._is_within_post_connect_window(
                        session_name, at_mono=launch_started_mono
                    )
                    public_api_hang = l_to and self.config.boot_backend == "public_api"
                    if is_transient_launch:
                        # SPEC §3.6 + SA Ruling #3 + Suggestion 2: ALWAYS check remote FIRST (even after 60s!):
                        # - If remote already started (`launch_lock.json` / `status.json`) -> attach & wait (0 resends, 0 VM kills!).
                        # - If NOT started -> ONLY resend when `confirmed_absent` AND `(within_pc or public_api_hang)`!
                        already_started, confirmed_absent = self._check_remote_detached_job_started(
                            session_name=session_name,
                            remote_root=remote_root,
                        )
                        if public_api_hang:
                            self._record_public_api_exec_hang(
                                step="detached_launch",
                                hang_duration_s=launch_elapsed if launch_elapsed > 0.0 else launch_to_s,
                                recovered_without_resend=already_started,
                                detail=(
                                    f"confirmed_absent={confirmed_absent}"
                                    if launch_attempt == 1
                                    else "retry_attempt"
                                ),
                            )
                        if already_started:
                            l_sentinel = {
                                "ok": True,
                                "recovered_after_hang": True,
                                "already_started": True,
                            }
                            l_to = False
                            l_rc = 0
                            break
                        if within_pc or public_api_hang:
                            retry_cap = max_pc_attempts if within_pc else 2
                            if confirmed_absent and launch_attempt < retry_cap:
                                if within_pc and pc_retry_delay_s > 0.0:
                                    self.sleep_fn(pc_retry_delay_s)
                                continue
                    break
                if l_to or l_rc != 0 or not (l_sentinel and l_sentinel.get("ok") is True):
                    detail = _redact_secrets(l_err or l_out, extra_secrets=self._extra_secrets)[-800:]
                    raise RunnerError(f"vm_detached_launch_failed:rc={l_rc}:timed_out={l_to}:{detail}")

                launched = True
                if hasattr(self.transport, "mark_job_running"):
                    self.transport.mark_job_running(session_name, True)
            except PinnedVenvError as exc:
                if "vm_venv_setup_session_lost:" in str(exc):
                    pre_launch_session_lost = True
                raise
            except BootAbuseBlockedError as pre_abuse_exc:
                pre_launch_abuse_signal = (
                    pre_abuse_exc.abuse_signal
                    or extract_abuse_signal(pre_abuse_exc)
                    or "http_403"
                )
                pre_launch_abuse_detail = str(pre_abuse_exc)
                pre_launch_abuse_phase = str(
                    getattr(pre_abuse_exc, "_abuse_phase", None) or "pre_launch"
                )
                pre_launch_block_already_recorded = bool(
                    getattr(pre_abuse_exc, "_block_already_recorded", False)
                )
                raise
            except Exception as pre_other_exc:
                if not is_non_abuse_config_403(pre_other_exc):
                    sig = extract_abuse_signal(pre_other_exc)
                    if sig is not None:
                        pre_launch_abuse_signal = sig
                        pre_launch_abuse_detail = f"{type(pre_other_exc).__name__}:{pre_other_exc}"
                raise
            finally:
                if not launched:
                    with shield_termination_signals():
                        active_meta = state.get("active_session") if isinstance(state.get("active_session"), Mapping) else {}
                        pre_own_endpoints = self._extract_own_endpoints(active_meta)
                        pre_snapshot_list = tuple(
                            str(x) for x in (active_meta.get("pre_sessions_snapshot") or []) if str(x)
                        )
                        pre_unconfirmed: list[str] = []
                        post_usage_pre: ColabUsageSnapshot | None = None
                        cleanup_failed_exc: Exception | None = None
                        try:
                            _, _, post_usage_pre = self._stop_and_verify_cleanup(
                                session_name,
                                ignore_not_found=pre_launch_session_lost,
                                own_endpoints=pre_own_endpoints,
                                pre_create_snapshot=pre_snapshot_list,
                                unconfirmed_out=pre_unconfirmed,
                            )
                        except Exception as cleanup_err:
                            cleanup_failed_exc = cleanup_err
                            self._log(f"pre_launch_cleanup_error:{cleanup_err}")
                        finally:
                            # F3: Book CU consumed during failed staging/probe/launch.
                            # ONLY clear `active_session` if stop & verify succeeded!
                            pre_started_iso = str(active_meta.get("started_at_iso") or "")
                            pre_month = str(active_meta.get("session_month") or "") or to_taipei_year_month(
                                pre_started_iso or self.now_fn()
                            )
                            pre_prior_run_cu = float(active_meta.get("prior_cumulative_cu", cu_meter.cumulative_prior_cu))
                            raw_m = state.get("monthly_cu") if isinstance(state.get("monthly_cu"), Mapping) else {}
                            pre_prior_month_cu = float(active_meta.get("prior_month_cu", raw_m.get(pre_month, 0.0)))
                            if post_usage_pre is None:
                                try:
                                    with self._colab_teardown_guard():
                                        post_usage_pre = self.transport.query_usage()
                                except Exception:
                                    pass
                            pre_chk = cu_meter.evaluate(
                                wall_s=max(0.0, self.monotonic_fn() - session_started_mono),
                                current_usage=post_usage_pre,
                            )
                            self._book_session_cu_in_state(
                                state,
                                prior_run_cu=pre_prior_run_cu,
                                prior_month_cu=pre_prior_month_cu,
                                session_month=pre_month,
                                check_result=pre_chk,
                                started_at_iso=pre_started_iso or None,
                                monotonic_floor=True,
                            )
                            if cleanup_failed_exc is None:
                                state["active_session"] = None
                                state["pending_session"] = None
                                if not pre_unconfirmed:
                                    state["unconfirmed_vm"] = None
                                    state["vm_verification_status"] = "confirmed"
                            else:
                                state["vm_verification_status"] = "unconfirmed"
                                state["unconfirmed_vm"] = {
                                    "status": "unconfirmed",
                                    "label_zh": "未確認",
                                    "endpoints": list(pre_own_endpoints),
                                    "path": "teardown",
                                    "reason": _redact_secrets(
                                        f"pre_launch_cleanup_failed:{cleanup_failed_exc}",
                                        extra_secrets=self._extra_secrets,
                                    ),
                                    "session_name": session_name,
                                    "detected_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                                    "action_required": "inspect_colab_sessions_confirm_vm_ownership_then_clear_unconfirmed_vm",
                                }
                            self._save_state(state)
                        if pre_launch_abuse_signal is not None and not pre_launch_block_already_recorded:
                            self._record_global_block_or_alert(
                                abuse_signal=pre_launch_abuse_signal,
                                reason=pre_launch_abuse_detail,
                                session_name=session_name,
                                backend=self.config.boot_backend,
                                phase=pre_launch_abuse_phase,
                            )
                        if hasattr(self.transport, "clear_session_state"):
                            self.transport.clear_session_state(session_name)
                        if cleanup_failed_exc is not None and pre_launch_abuse_signal is None:
                            raise cleanup_failed_exc
                        if pre_unconfirmed and pre_launch_abuse_signal is None:
                            self._record_unconfirmed_vm_and_raise(
                                state=state,
                                session_name=session_name,
                                endpoints=pre_unconfirmed,
                                path="teardown",
                                reason="pre_launch_teardown_unconfirmed_unnamed_vm",
                                own_targets_stopped=[session_name],
                                authorized_at=auth_grant.authorized_at,
                            )

        # 11. Hand off to 5-min poll loop (which owns `finally: colab stop` + `colab sessions` verification).
        return self._poll_loop(
            session_name=session_name,
            remote_status_path=remote_status_path,
            remote_outbox_dir=remote_outbox_dir,
            remote_receipt_path=remote_receipt_path,
            expected_shim_sha256=persisted_record.shim_sha256,
            expected_env_tree_sha256=persisted_record.env_tree_sha256,
            authorized_at=auth_grant.authorized_at,
            cu_meter=cu_meter,
            session_started_mono=session_started_mono,
            state=state,
            resume_plan=resume_plan,
        )

    def reconnect(
        self,
        *,
        code_tar_sha256: str,
        image_id: str | None = None,
        env_tree_sha256: str | None = None,
        shim_tar_sha256: str | None = None,
    ) -> RunResult:
        """Reconnect Mac to an already-running detached Colab session (e.g. after 30-min Mac offline).

        Acquires `<runs_root>/.r33_colab_runner.lock` (F1) before reading state or calling `colab`.
        Does NOT call `colab new` and does NOT require a new `AuthGrant`. Verifies frozen
        `run.json` versions (including `env_tree_sha256` / `shim_tar_sha256` when frozen) before
        resuming the 5-min poll & incremental outbox download loop. If the VM is already gone,
        reconciles & books the unclosed session's CU (`max(usage_delta, wall_cu)`) before returning
        `session_lost` (F3).
        """
        with self._acquire_runner_lock(operation="reconnect"):
            return self._reconnect_locked(
                code_tar_sha256=code_tar_sha256,
                image_id=image_id,
                env_tree_sha256=env_tree_sha256,
                shim_tar_sha256=shim_tar_sha256,
            )

    def _reconnect_locked(
        self,
        *,
        code_tar_sha256: str,
        image_id: str | None = None,
        env_tree_sha256: str | None = None,
        shim_tar_sha256: str | None = None,
    ) -> RunResult:
        self._global_block_outcome_this_run = None
        self._boot_abuse_alert_emitted_this_run = False
        self._last_boot_abuse_alert = None
        resolved_image_id = image_id or load_lock_receipt_image_id(self.config.lock_receipt_path)
        existing_run_path = self.config.run_dir / "run.json"
        existing_raw: Mapping[str, Any] = {}
        if existing_run_path.is_file():
            try:
                loaded = json.loads(existing_run_path.read_text(encoding="utf-8"))
                if isinstance(loaded, Mapping):
                    existing_raw = loaded
            except Exception:
                existing_raw = {}

        resolved_env_sha: str | None = env_tree_sha256 or self.config.env_sha256
        if resolved_env_sha is None and existing_raw.get("env_tree_sha256") is not None:
            shim_src = self.config.shim_source_root or Path(__file__).resolve().parents[1]
            resolved_env_sha = _resolve_env_tree_sha256_for_source_root(shim_src)

        resolved_shim_tar_sha: str | None = shim_tar_sha256
        if resolved_shim_tar_sha is None and existing_raw.get("shim_tar_sha256") is not None:
            staged_shim_tar = self.config.stage_dir / "shim.tar"
            if staged_shim_tar.is_file():
                resolved_shim_tar_sha = sha256_file(staged_shim_tar)

        state = self._load_state()
        raw_saved_allowlist = state.get("allowed_outbox_prefixes")
        if isinstance(raw_saved_allowlist, list):
            frozen_reconnect_prefixes = tuple(str(p) for p in raw_saved_allowlist)
            resolved_allowlist_sha: str | None = compute_allowed_outbox_prefixes_sha256(
                frozen_reconnect_prefixes
            )
        else:
            frozen_reconnect_prefixes = self.config.resolved_allowed_outbox_prefixes
            resolved_allowlist_sha = (
                compute_allowed_outbox_prefixes_sha256(frozen_reconnect_prefixes)
                if existing_raw.get("allowed_outbox_prefixes_sha256") is not None
                else None
            )
        self._frozen_allowed_outbox_prefixes = frozen_reconnect_prefixes
        self._frozen_allowed_outbox_prefixes_sha256 = resolved_allowlist_sha

        candidate_record = ImmutableRunRecord(
            run_key=self.config.run_key,
            cohort_id=self.config.cohort_id,
            run_mode=self.config.run_mode,
            stage=self.config.stage,
            gpu_type=self.config.gpu_type,
            producer_source_sha=self.config.producer_source_sha,
            request_sha256=self.config.request_sha256,
            lock_sha256=self.config.lock_sha256,
            code_tar_sha256=code_tar_sha256,
            shim_sha256=self.config.shim_sha256,
            env_tree_sha256=resolved_env_sha,
            shim_tar_sha256=resolved_shim_tar_sha,
            image_id=resolved_image_id,
            stage_cu_cap=self.config.stage_cu_cap,
            max_vm_wall_s=self.config.max_vm_wall_s,
            idle_alert_seconds=int(self.config.idle_alert_seconds),
            allowed_outbox_prefixes_sha256=resolved_allowlist_sha,
        )
        persisted_record, created = write_or_verify_run_json(self.config.run_dir, candidate_record)
        if created:
            raise RunnerError("reconnect_requires_existing_run_json")

        active = state.get("active_session")
        if not isinstance(active, dict) or not active.get("session_name"):
            if isinstance(state.get("pending_session"), dict) and state["pending_session"].get("session_name"):
                raw_cum = float(state.get("cumulative_cu") or 0.0)
                cum_str = f"{raw_cum:.6g}"
                raise RunnerError(
                    f"reconnect_no_active_session_recorded:pending_session_only:cumulative_cu={cum_str}"
                    ":confirm_no_vm_running_then_clear_pending_session_to_null_and_keep_dir"
                    f" (目前 cumulative_cu={cum_str}；確認沒有 VM 後，把 session_state.json 的"
                    " pending_session 清成 null；目錄留在原地，它的 CU 才會算進去)"
                )
            raise RunnerError("reconnect_no_active_session_recorded")

        session_name = str(active["session_name"])
        active_own_endpoints = self._extract_own_endpoints(active)
        active_pre_snap = tuple(str(x) for x in (active.get("pre_sessions_snapshot") or []) if str(x))
        active_pub_rt = (
            str(active.get("runtime_id") or active.get("endpoint") or "").strip() or None
            if (self.config.boot_backend == "public_api" or active.get("boot_backend") == "public_api")
            else None
        )
        if active_pub_rt:
            pub = _load_public_api_module()
            self._public_api_runtime_id = active_pub_rt
            self._public_api_session_name = session_name
            self._public_api_token_expires_at = pub.parse_expire_time_utc(
                str(active.get("token_expire_time") or "")
            )
            self._public_api_token_refresh_count = int(active.get("token_refresh_count") or 0)
            self._public_api_boot_requested_iso = str(
                active.get("boot_requested_at_iso") or active.get("started_at_iso") or ""
            ) or None
            if active.get("watchdog_state_path"):
                self._public_api_watchdog_state_path = Path(str(active["watchdog_state_path"]))
            self.transport.use_public_api = True
            self.transport.before_cli_hook = self._public_api_before_cli_hook
            self.transport.on_session_not_found_hook = self._public_api_on_session_not_found_hook
            self._repair_public_api_cli_settings_if_needed(
                phase="reconnect",
                session_name=session_name,
            )
        # CR r2 F1: Re-check `colab sessions` + `colab usage` before declaring `session_lost`!
        # - Retries transient `list_session_entries()` failures and empty-list glitches.
        # - If `session_name` reappears -> continue straight to `_poll_loop` (NEVER stop VM!).
        # - ONLY declares `session_lost` & clears `active_session` when `Active assignments`
        #   confirms only accounted foreign VMs remain (or own recorded endpoint was stopped & verified).
        # - Otherwise keeps `active_session`, books conservative CU, marks `unconfirmed`, and raises!
        try:
            liveness = self._verify_session_missing_or_alive(
                session_name,
                own_endpoints=active_own_endpoints,
                pre_create_snapshot=active_pre_snap,
                public_api_runtime_id=active_pub_rt,
            )
        except BootAbuseBlockedError as rec_abuse_exc:
            # CR r3 Must-Fix 1 + SA Ruling #2: Reconnect hit 403/abuse outside `_poll_loop`:
            # `global_block` (1 row, 1 alert) is already recorded by `_invoke_colab_call`.
            # Attempt normal VM shutdown; ONLY clear `active_session` if shutdown is confirmed,
            # otherwise KEEP `active_session` intact and mark `unconfirmed_vm` (「未確認」)!
            with shield_termination_signals():
                try:
                    vstop_ab = self._stop_and_verify_own_gone(
                        session_name,
                        own_endpoints=active_own_endpoints,
                        pre_create_snapshot=active_pre_snap,
                        own_vm_identified=bool(active_own_endpoints or active_pub_rt),
                        ignore_not_found=True,
                        issue_initial_name_stop=True,
                        require_usage_verification=True,
                        public_api_runtime_id=active_pub_rt,
                        watchdog_state_path=self._public_api_watchdog_state_path,
                    )
                except Exception as stop_ab_exc:
                    vstop_ab = VerifiedStopResult(
                        verified=False,
                        own_targets_stopped=(),
                        own_still_alive=tuple(active_own_endpoints),
                        foreign_sessions=(),
                        unconfirmed_unnamed=(),
                        usage=None,
                        active_assignments=None,
                        sessions_ok=False,
                        usage_ok=False,
                        stop_errors={session_name: str(stop_ab_exc)},
                        failure_reason=f"reconnect_abuse_stop_failed:{type(stop_ab_exc).__name__}:{stop_ab_exc}",
                        attempts=1,
                    )
                if vstop_ab.verified and not vstop_ab.unconfirmed_unnamed:
                    state["active_session"] = None
                    state["pending_session"] = None
                    state["unconfirmed_vm"] = None
                    state["vm_verification_status"] = "confirmed"
                else:
                    unconf_eps = list(
                        dict.fromkeys(
                            [
                                *vstop_ab.unconfirmed_unnamed,
                                *vstop_ab.own_still_alive,
                                *active_own_endpoints,
                                *([active_pub_rt] if active_pub_rt else []),
                            ]
                        )
                    )
                    state["vm_verification_status"] = "unconfirmed"
                    state["unconfirmed_vm"] = {
                        "status": "unconfirmed",
                        "label_zh": "未確認",
                        "endpoints": unconf_eps,
                        "path": "reconnect_abuse",
                        "reason": _redact_secrets(
                            f"reconnect_liveness_abuse_teardown_unconfirmed:{vstop_ab.failure_reason}:{rec_abuse_exc}",
                            extra_secrets=self._extra_secrets,
                        ),
                        "session_name": session_name,
                        "detected_at": self.now_fn().astimezone(timezone.utc).isoformat(),
                        "action_required": "inspect_colab_sessions_confirm_vm_ownership_then_clear_unconfirmed_vm",
                    }
                self._save_state(state)
            raise
        if liveness.status == "transient_error":
            raise TransportError(
                _redact_secrets(
                    f"reconnect_public_api_transient_error:{liveness.failure_reason}",
                    extra_secrets=self._extra_secrets,
                )
            )
        if liveness.status != "alive":
            rec_part = liveness.partition
            stopped_own_eps: list[str] = []
            stop_verified = liveness.status == "confirmed_gone"
            stop_failure_reason: str | None = liveness.failure_reason
            own_still_alive: list[str] = []
            final_foreign = list(rec_part.foreign_sessions) if rec_part is not None else []
            final_unconfirmed = list(rec_part.unconfirmed_unnamed) if rec_part is not None else []

            if liveness.status == "own_endpoint_alive":
                vstop = self._stop_and_verify_own_gone(
                    session_name,
                    own_endpoints=active_own_endpoints,
                    pre_create_snapshot=active_pre_snap,
                    own_vm_identified=bool(active_own_endpoints),
                    ignore_not_found=True,
                    issue_initial_name_stop=False,
                    require_usage_verification=True,
                )
                stop_verified = vstop.verified
                stop_failure_reason = vstop.failure_reason
                stopped_own_eps = list(vstop.own_targets_stopped)
                own_still_alive = list(vstop.own_still_alive)
                final_foreign = list(vstop.foreign_sessions)
                final_unconfirmed = list(vstop.unconfirmed_unnamed)

            with shield_termination_signals():
                reconcile_doc = (
                    {**active, "foreign_sessions_present": True}
                    if final_foreign
                    else active
                )
                reconciled_check = self._reconcile_unclosed_session_cu(
                    state=state,
                    session_doc=reconcile_doc,
                    stage_cu_cap=persisted_record.stage_cu_cap,
                    reason="reconnect_session_lost",
                )
                if stop_verified and not final_unconfirmed:
                    state["active_session"] = None
                    state["pending_session"] = None
                    # CR r2 S1: Verified gone clears any stale `unconfirmed_vm`.
                    state["unconfirmed_vm"] = None
                    state["vm_verification_status"] = "confirmed"
                self._save_state(state)

            if final_foreign:
                self._emit_alert(
                    code="foreign_session_alive_at_teardown",
                    message=(
                        f"other_sessions_alive_on_reconnect_session_lost:own={session_name}"
                        f":others={final_foreign}"
                    ),
                    session_name=session_name,
                    details={
                        "own_session": session_name,
                        "other_sessions": final_foreign,
                    },
                )
            if not stop_verified or final_unconfirmed:
                unconf_eps = list(dict.fromkeys([*final_unconfirmed, *own_still_alive]))
                self._record_unconfirmed_vm_and_raise(
                    state=state,
                    session_name=session_name,
                    endpoints=unconf_eps,
                    path="teardown",
                    reason=(
                        f"reconnect_session_lost_unverified:{stop_failure_reason}"
                        if not stop_verified
                        else "reconnect_session_lost_unconfirmed_unnamed_vm"
                    ),
                    own_targets_stopped=stopped_own_eps,
                    foreign_sessions_untouched=final_foreign,
                    authorized_at=str(active.get("authorized_at") or ""),
                )
            try:
                self.heartbeat_writer.write(
                    cohort_id=self.config.cohort_id,
                    stage="session_lost",
                    run_key=self.config.run_key,
                    session_id=session_name,
                    authorized_at=str(active.get("authorized_at") or ""),
                    cu_used=reconciled_check.total_effective_cu,
                    detail=f"session_not_found_on_reconnect:{session_name}",
                )
            except Exception as exc:
                self._log(f"heartbeat_write_transient_error:{type(exc).__name__}:{exc}")
            return RunResult(
                status="session_lost",
                run_key=self.config.run_key,
                cohort_id=self.config.cohort_id,
                run_mode=self.config.run_mode,
                session_name=session_name,
                outbox_dir=self.config.outbox_dir,
                vm_sha256_manifest_path=self._write_vm_sha256_manifest(state.get("downloaded_files") or {}),
                downloaded_files=dict(state.get("downloaded_files") or {}),
                excluded_outbox_paths=dict(state.get("excluded_outbox_paths") or {}),
                cu_summary=reconciled_check.to_dict(),
                alerts=list(self.alerts),
                session_stopped=True,
                sessions_verified_empty=len(final_foreign) == 0,
                detail=f"session_not_found_on_reconnect:{session_name}",
            )

        started_dt = _parse_iso_utc(active.get("started_at_iso"))
        elapsed_before_reconnect = 0.0
        if started_dt is not None:
            elapsed_before_reconnect = max(
                0.0,
                (self.now_fn().astimezone(timezone.utc) - started_dt).total_seconds(),
            )
        reconstructed_start_mono = self.monotonic_fn() - elapsed_before_reconnect

        usage_start = self._usage_from_state_dict(active.get("usage_start"))
        # F3: Use `prior_cumulative_cu` (pre-session baseline) so per-poll persisted CU is NEVER double-counted!
        base_prior_cu = (
            float(active["prior_cumulative_cu"])
            if active.get("prior_cumulative_cu") is not None
            else float(state.get("cumulative_cu") or 0.0)
        )
        recorded_sibling_prior_cu = float(active.get("sibling_prior_cu") or 0.0)
        recorded_sibling_by_root = (
            dict(active.get("sibling_prior_cu_by_root") or {})
            if isinstance(active.get("sibling_prior_cu_by_root"), Mapping)
            else {}
        )
        merged_sibling_by_root: dict[str, float] = dict(recorded_sibling_by_root)
        if self.config.sibling_runs_roots:
            rec_ym = str(active.get("session_month") or "") or to_taipei_year_month(
                self.now_fn().astimezone(timezone.utc)
            )
            try:
                sib_scan = validate_and_scan_sibling_runs_roots(
                    self.config.runs_root,
                    self.config.sibling_runs_roots,
                    year_month=rec_ym,
                    stage=self.config.stage,
                    current_run_key=self.config.run_key,
                    check_sibling_locks=True,
                )
                live_by_root: dict[str, float] = {str(p): 0.0 for p in sib_scan.resolved_roots}
                for entry in sib_scan.same_stage_entries:
                    src_root = str(entry.get("source_root") or "").strip()
                    if src_root:
                        live_by_root[src_root] = round(
                            live_by_root.get(src_root, 0.0) + float(entry.get("cumulative_cu") or 0.0),
                            6,
                        )
                reconnect_sibling_prior_cu, merged_sibling_by_root = merge_sibling_prior_cu(
                    recorded_sibling_prior_cu,
                    recorded_sibling_by_root,
                    live_by_root,
                )
            except (SiblingRunsRootError, OSError) as exc:
                # CR r1 F1 + Card #921 Item 1 + CR r1 S4: Own VM is already burning CU — NEVER abort
                # reconnect() on sibling failure! Read readable sibling ledgers per-root and merge via
                # per-sibling `max(recorded_i, live_i)` so an increase in sibling A is captured even
                # when sibling B is unreadable/corrupt.
                live_by_root = read_sibling_same_stage_cu_by_root_best_effort(
                    self.config.runs_root,
                    self.config.sibling_runs_roots,
                    stage=self.config.stage,
                    current_run_key=self.config.run_key,
                )
                live_sibling_cu = round(sum(live_by_root.values()), 6)
                reconnect_sibling_prior_cu, merged_sibling_by_root = merge_sibling_prior_cu(
                    recorded_sibling_prior_cu,
                    recorded_sibling_by_root,
                    live_by_root,
                )
                self._emit_alert(
                    code="sibling_reconnect_fallback",
                    message=(
                        f"sibling_reconnect_fallback:recorded={recorded_sibling_prior_cu}"
                        f":live_sibling_cu={live_sibling_cu}"
                        f":using_sibling_prior_cu={reconnect_sibling_prior_cu}"
                        f":reason={type(exc).__name__}:{exc}"
                    ),
                    session_name=session_name,
                    details={
                        "recorded_sibling_prior_cu": recorded_sibling_prior_cu,
                        "live_sibling_cu": live_sibling_cu,
                        "effective_sibling_prior_cu": reconnect_sibling_prior_cu,
                        "live_sibling_cu_by_root": live_by_root,
                        "effective_sibling_prior_cu_by_root": merged_sibling_by_root,
                        "error_type": type(exc).__name__,
                    },
                )
            if merged_sibling_by_root and isinstance(state.get("active_session"), dict):
                state["active_session"]["sibling_prior_cu_by_root"] = dict(merged_sibling_by_root)
        else:
            reconnect_sibling_prior_cu = recorded_sibling_prior_cu

        # CR r1 S1/S2: Switch to own-hours CU mode ONLY when confirmed foreign sessions are seen.
        reconnect_foreign_present = bool(active.get("foreign_sessions_present"))
        if (
            not reconnect_foreign_present
            and liveness.partition is not None
            and liveness.partition.foreign_sessions
        ):
            reconnect_foreign_present = True
            rec_foreign_list = list(liveness.partition.foreign_sessions)
            rec_msg = (
                f"reconnect_foreign_vm_detected_switching_to_own_wall_cu"
                f":foreign_sessions={rec_foreign_list}"
            )
            self._log(rec_msg)
            append_ledger_event(
                self.config.run_dir,
                "foreign_vm_detected_mid_run",
                {
                    "phase": "reconnect",
                    "session_name": session_name,
                    "other_vms": rec_foreign_list,
                    "accounting_mode": "wall_clock_foreign_vm_active",
                },
                extra_secrets=self._extra_secrets,
            )
            self._emit_alert(
                code="foreign_vm_detected_mid_run",
                message=rec_msg,
                session_name=session_name,
                details={
                    "phase": "reconnect",
                    "foreign_sessions": rec_foreign_list,
                    "accounting_mode": "wall_clock_foreign_vm_active",
                },
                write_ledger=False,
            )
        raw_active_gpu = active.get("gpu_type") or persisted_record.gpu_type
        reconnect_gpu_type = (
            raw_active_gpu
            if isinstance(raw_active_gpu, str) and raw_active_gpu in ("A100", "L4")
            else persisted_record.gpu_type
        )
        self._actual_gpu_type = reconnect_gpu_type
        reconnect_ym = to_taipei_year_month(active.get("started_at") or self.now_fn())
        effective_reconnect_stage_cap = (
            min(persisted_record.stage_cu_cap, resolve_monthly_total_cu_cap(reconnect_ym))
            if reconnect_ym == DECEMBER_VALIDATION_MONTH
            else persisted_record.stage_cu_cap
        )
        cu_meter = DualCuMeter(
            stage_cu_cap=effective_reconnect_stage_cap,
            usage_start=usage_start,
            cumulative_prior_cu=base_prior_cu,
            sibling_prior_cu=reconnect_sibling_prior_cu,
            gpu_type=reconnect_gpu_type,
            foreign_sessions_present=reconnect_foreign_present,
            session_cu_cap=(
                float(active.get("session_cu_cap") or self.config.public_api_session_cu_cap)
                if (self.config.boot_backend == "public_api" or active.get("boot_backend") == "public_api")
                else None
            ),
        )
        append_ledger_event(
            self.config.run_dir,
            "session_reconnected",
            {
                "session_name": session_name,
                "elapsed_before_reconnect_s": round(elapsed_before_reconnect, 1),
            },
            extra_secrets=self._extra_secrets,
        )
        remote_root = self.config.remote_root.rstrip("/")
        remote_receipt_path = str(
            active.get("remote_receipt_path") or f"{remote_root}/work/execution_receipt.json"
        )
        if hasattr(self.transport, "mark_job_running"):
            self.transport.mark_job_running(session_name, True)
        return self._poll_loop(
            session_name=session_name,
            remote_status_path=str(active["remote_status_path"]),
            remote_outbox_dir=str(active["remote_outbox_dir"]),
            remote_receipt_path=remote_receipt_path,
            expected_shim_sha256=persisted_record.shim_sha256,
            expected_env_tree_sha256=persisted_record.env_tree_sha256,
            authorized_at=str(active.get("authorized_at") or ""),
            cu_meter=cu_meter,
            session_started_mono=reconstructed_start_mono,
            state=state,
            resume_plan=None,
        )


# ---------------------------------------------------------------------------
# Formal Closed-Session Settlement (`--settle-closed-session`, Card #702 F5)
# ---------------------------------------------------------------------------


def _parse_iso_tz_utc(raw: str, *, field_name: str) -> datetime:
    text = str(raw or "").strip()
    if not text:
        raise ValueError(f"{field_name}_empty")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"{field_name}_invalid_iso:{raw!r}:{exc}") from exc
    if dt.tzinfo is None:
        raise ValueError(f"{field_name}_missing_timezone:{raw!r}")
    return dt.astimezone(timezone.utc)


def _parse_settle_evidence_file(
    evidence_path: Path,
    *,
    expected_session_name: str,
    expected_stopped_at: datetime,
) -> tuple[str, float, dict[str, Any]]:
    """Validate strict JSON-only stop evidence file and return `(sha256, usage_delta_cu, meta)` (CR r4.1 F6).

    Required JSON object schema (free-text / Markdown is strictly rejected fail-closed):
    - `session_name` (or `session`) MUST equal `expected_session_name`.
    - `stopped_at` MUST be present, timezone-aware ISO-8601, and represent the EXACT same instant
      as CLI `--stopped-at` (`expected_stopped_at`).
    - Explicit stop confirmation (`stopped=true`, `stop_verified=true`, `session_stopped=true`,
      `active_assignments=0`, or `event`/`status` mentioning stop/closed/deleted/unassign);
      `stopped=false` is explicitly rejected.
    - Usage delta via `usage_delta_cu` / `cu_delta` / `balance_delta_cu`, OR pair
      (`balance_before_cu`/`usage_start_cu`/`remaining_cu_before` and
      `balance_after_cu`/`usage_end_cu`/`remaining_cu_after`).
    """
    p = Path(evidence_path)
    if not p.exists() or not p.is_file():
        raise RunnerError(f"settle_evidence_missing_or_not_file:{p}")
    raw_bytes = p.read_bytes()
    if not raw_bytes.strip():
        raise RunnerError(f"settle_evidence_empty:{p}")
    ev_sha = hashlib.sha256(raw_bytes).hexdigest()
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RunnerError(f"settle_evidence_not_utf8:{p}:{exc}") from exc

    stripped = text.strip()
    try:
        doc = json.loads(stripped)
    except json.JSONDecodeError as exc:
        raise RunnerError(
            f"settle_evidence_json_only_required:{p}:json_decode_error={exc.msg}"
        ) from exc
    if not isinstance(doc, Mapping):
        raise RunnerError(f"settle_evidence_json_not_object:{p}")

    ev_sess = str(doc.get("session_name") or doc.get("session") or "").strip()
    if ev_sess != expected_session_name:
        raise ValueError(
            f"settle_evidence_session_name_mismatch:expected={expected_session_name!r}:actual={ev_sess!r}"
        )

    # CR r4.1 F6: Require `stopped_at` in JSON evidence AND exact UTC instant match with `--stopped-at`!
    ev_stopped_raw = str(doc.get("stopped_at") or "").strip()
    if not ev_stopped_raw:
        raise RunnerError(f"settle_evidence_missing_stopped_at:{p}")
    try:
        ev_stopped_dt = _parse_iso_tz_utc(ev_stopped_raw, field_name="evidence.stopped_at")
    except ValueError as exc:
        raise RunnerError(f"settle_evidence_invalid_stopped_at:{p}:{exc}") from exc
    expected_utc = expected_stopped_at.astimezone(timezone.utc)
    if ev_stopped_dt != expected_utc:
        raise RunnerError(
            f"settle_evidence_stopped_at_mismatch:expected={expected_utc.isoformat()}"
            f":actual={ev_stopped_dt.isoformat()}:evidence={p}"
        )

    if doc.get("stopped") is False or doc.get("stop_verified") is False or doc.get("session_stopped") is False:
        raise RunnerError(f"settle_evidence_explicitly_not_stopped:{p}")

    has_stop = bool(
        doc.get("stopped") is True
        or doc.get("stop_verified") is True
        or doc.get("session_stopped") is True
        or doc.get("active_assignments") == 0
        or any(
            tok in str(doc.get("event") or doc.get("status") or "").lower()
            for tok in ("stop", "closed", "deleted", "unassign")
        )
    )
    if not has_stop:
        raise RunnerError(f"settle_evidence_missing_stop_record:{p}")

    delta_val: float | None = None
    for k in ("usage_delta_cu", "cu_delta", "balance_delta_cu"):
        if doc.get(k) is not None and not isinstance(doc.get(k), bool):
            delta_val = float(doc[k])
            break
    if delta_val is None:
        before_raw = next(
            (doc[k] for k in ("balance_before_cu", "usage_start_cu", "remaining_cu_before") if doc.get(k) is not None),
            None,
        )
        after_raw = next(
            (doc[k] for k in ("balance_after_cu", "usage_end_cu", "remaining_cu_after") if doc.get(k) is not None),
            None,
        )
        if before_raw is not None and after_raw is not None:
            delta_val = max(0.0, float(before_raw) - float(after_raw))
    if delta_val is None or not math.isfinite(delta_val) or delta_val < 0.0:
        raise RunnerError(f"settle_evidence_missing_or_invalid_usage_delta:{p}")
    return (
        ev_sha,
        float(delta_val),
        {"format": "json", "session_name": ev_sess, "stopped_at": ev_stopped_dt.isoformat()},
    )


def settle_closed_session(
    *,
    runs_root: Path,
    run_key: str,
    stopped_at: str,
    evidence_path: Path,
    transport: ColabTransport,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    sibling_runs_roots: Sequence[Path] = (),
    extra_secrets: tuple[str, ...] = (),
    boot_attempts_ledger: Path | None = None,
    boot_card_id: str = "",
    public_api_client: Any | None = None,
) -> dict[str, Any]:
    """Formally settle an unclosed `session_state.json` entry with verified stop evidence (Card #702 F5).

    Enforces Claude's 7-point settlement contract:
    1. Acquires `runs_root` exclusive flock so it never races with a live runner/poller.
    2. Verifies live remote has 0 active VMs (`list_session_entries()` empty AND `query_usage()`
       readable with `active_assignments == 0`; fails closed on error or any live VM!).
       Also refuses legacy `colab sessions` if another run has an active Public API VM.
    3. Validates `stopped_at` has timezone and strictly `started_at < stopped_at <= now_utc`.
    4. Validates `--evidence <file>` exists, matches `active_session["session_name"]`, confirms stop,
       computes SHA-256, and extracts evidence usage delta.
    5. Charges `max((stopped_at - started_at) * L4_CU_PER_HOUR / 3600, evidence_usage_delta_cu)`
       monotonically against existing `cumulative_cu` and `monthly_cu[session_month]`.
    6. Records `closed_session_settled` in `cu_ledger.jsonl` with separate `stopped_at` (actual stop),
       `settled_at` (real `now_utc`), `evidence_sha256`, and calculation formula; clears ONLY this run's
       `active_session`/`pending_session` (never touches sibling runs!).
    7. Idempotent / no double-charge: re-running on an already-settled run returns `already_settled`
       with `cu_added=0.0` without mutating `cumulative_cu` or appending a duplicate charge!
    """
    runs_root_path = Path(runs_root)
    run_dir = runs_root_path / str(run_key)
    state_path = run_dir / "session_state.json"
    if not state_path.is_file():
        raise RunnerError(f"settle_session_state_missing:{state_path}")

    # Acquire exclusive runs_root flock (matching R33ColabRunner._acquire_runner_lock).
    runs_root_path.mkdir(parents=True, exist_ok=True)
    lock_path = runs_root_path / RUNNER_LOCK_FILENAME
    lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR, 0o600)
    try:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RunnerBusyError(f"runner_lock_held:settle_closed_session:{lock_path}") from exc

        # Parse state first to check idempotency and target session metadata.
        try:
            state = json.loads(state_path.read_text(encoding="utf-8"))
        except Exception as exc:
            raise RunnerError(f"settle_session_state_corrupt:{state_path}:{type(exc).__name__}:{exc}") from exc
        if not isinstance(state, dict):
            raise RunnerError(f"settle_session_state_not_object:{state_path}")

        open_sess = state.get("active_session") or state.get("pending_session")
        if not isinstance(open_sess, Mapping):
            prev_settled = state.get("last_settled_closed_session")
            if isinstance(prev_settled, Mapping):
                # Point 6: Idempotent — re-running on already settled run MUST NOT double-charge!
                return {
                    "ok": True,
                    "status": "already_settled",
                    "already_settled": True,
                    "run_key": str(run_key),
                    "session_name": prev_settled.get("session_name"),
                    "cu_added": 0.0,
                    "cumulative_cu": float(state.get("cumulative_cu") or 0.0),
                    "monthly_cu": dict(state.get("monthly_cu") or {}),
                    "previous_settlement": dict(prev_settled),
                }
            raise RunnerError(f"settle_no_open_session:{run_key}")

        target_session_name = str(open_sess.get("session_name") or "").strip()
        if not target_session_name:
            raise RunnerError(f"settle_open_session_missing_name:{run_key}")

        # Point 3a: Validate timestamps strictly BEFORE mutating anything.
        started_raw = str(open_sess.get("started_at_iso") or open_sess.get("boot_requested_at_iso") or "").strip()
        started_dt = _parse_iso_tz_utc(started_raw, field_name="started_at")
        stopped_dt = _parse_iso_tz_utc(stopped_at, field_name="stopped_at")
        now_dt = now_fn().astimezone(timezone.utc)
        if stopped_dt <= started_dt:
            raise ValueError(
                f"settle_stopped_at_not_after_started_at:stopped_at={stopped_dt.isoformat()}"
                f":started_at={started_dt.isoformat()}"
            )
        if stopped_dt > now_dt:
            raise ValueError(
                f"settle_stopped_at_in_future:stopped_at={stopped_dt.isoformat()}:now={now_dt.isoformat()}"
            )

        # Point 3b: Validate strict JSON-only evidence file, exact session_name & stopped_at match + SHA-256.
        evidence_sha256, evidence_usage_delta_cu, evidence_meta = _parse_settle_evidence_file(
            Path(evidence_path),
            expected_session_name=target_session_name,
            expected_stopped_at=stopped_dt,
        )

        # F4 guard: if running legacy `colab sessions` (use_public_api=False), ensure NO other run
        # (in `runs_root`/`sibling_runs_roots` OR ANY card in shared `boot_attempts.jsonl`, e.g. #942)
        # has an active Public API VM whose sessions.json entry would be pruned!
        if not getattr(transport, "use_public_api", False):
            for scan_root in (runs_root_path, *(Path(p) for p in sibling_runs_roots)):
                if not scan_root.is_dir():
                    continue
                for child in sorted(scan_root.iterdir()):
                    if not child.is_dir() or child.name == str(run_key):
                        continue
                    wd_p = child / "public_api_watchdog.json"
                    if wd_p.exists():
                        try:
                            wd_d = json.loads(wd_p.read_text(encoding="utf-8"))
                        except Exception:
                            raise RunnerError(f"settle_blocked_unreadable_public_api_watchdog:{child.name}")
                        if isinstance(wd_d, Mapping) and not (
                            wd_d.get("disarmed") is True or wd_d.get("status") in ("disarmed", "triggered_deleted")
                        ):
                            raise RunnerError(
                                f"settle_blocked_active_public_api_vm_in_other_run:{child.name}"
                            )
            settle_ledger_p = resolve_boot_attempts_ledger_path(boot_attempts_ledger)
            shared_active = _find_active_public_api_machines_in_shared_ledger(
                settle_ledger_p,
                now_utc=now_dt,
            )
            if shared_active:
                summary = ", ".join(
                    f"card_id={item.get('card_id') or 'unknown'}"
                    f":machine_key={item.get('machine_key') or item.get('runtime_id') or item.get('attempt_id') or ''}"
                    for item in shared_active
                )
                raise RunnerError(
                    f"settle_blocked_active_public_api_machine_in_shared_ledger:{summary}"
                )

        # Resolve GPU type from open session or run.json (legacy runs without gpu_type default to L4).
        settle_gpu_type = str(open_sess.get("gpu_type") or "").strip()
        if settle_gpu_type not in ("A100", "L4"):
            run_json_p = run_dir / "run.json"
            if run_json_p.is_file():
                try:
                    rj_doc = json.loads(run_json_p.read_text(encoding="utf-8"))
                    if isinstance(rj_doc, Mapping) and str(rj_doc.get("gpu_type") or "") in ("A100", "L4"):
                        settle_gpu_type = str(rj_doc["gpu_type"])
                except Exception:
                    pass
        if settle_gpu_type not in ("A100", "L4"):
            settle_gpu_type = ALLOWED_GPU_TYPE
        settle_cu_per_hour = resolve_gpu_cu_per_hour(settle_gpu_type)

        # Point 2: Live remote verification — MUST confirm 0 running VMs via BOTH `sessions`/`list_runtimes` & `usage`!
        def _record_settle_abuse_if_any(exc_obj: BaseException, step: str) -> None:
            sig = detect_boot_abuse_signal(exc_obj)
            if sig is None:
                return
            if is_non_abuse_config_403(exc_obj):
                return
            ledger_p = resolve_boot_attempts_ledger_path(boot_attempts_ledger)
            compact_reason = format_global_block_reason(
                f"settle_{step}",
                sig,
                exc_obj,
                extra_secrets=extra_secrets,
                api_base=(getattr(public_api_client, "api_base", None) if public_api_client is not None else None),
            )
            try:
                record_boot_abuse_block(
                    ledger_p,
                    now_utc=now_dt,
                    card_id=str(boot_card_id or run_key),
                    run_key=str(run_key),
                    accelerator=settle_gpu_type,
                    transport=("public_api" if getattr(transport, "use_public_api", False) else "cli"),
                    abuse_signal=sig,
                    reason=compact_reason,
                )
            except Exception as write_exc:
                raise BootAbuseBlockedError(
                    _redact_secrets(
                        f"BLOCKED:封鎖沒有記到 (boot_ledger_block_persist_failed):settle_{step}:signal={sig}:{write_exc}",
                        extra_secrets=extra_secrets,
                    ),
                    abuse_signal=sig,
                ) from exc_obj

        try:
            if getattr(transport, "use_public_api", False) or public_api_client is not None:
                eff_api_client = public_api_client
                if eff_api_client is None:
                    pub = _load_public_api_module()
                    eff_api_client = pub.ColabPublicApiClient()
                live_runtimes = eff_api_client.list_runtimes()
                live_entries = [
                    ColabSessionEntry(
                        identifier=str(
                            r.get("endpoint") or str(r.get("name") or "").removeprefix("runtimes/")
                        ).strip(),
                        is_unnamed_orphan=False,
                        endpoint=str(
                            r.get("endpoint") or str(r.get("name") or "").removeprefix("runtimes/")
                        ).strip(),
                        hardware=str(r.get("accelerator") or "").strip() or None,
                    )
                    for r in (live_runtimes or ())
                    if isinstance(r, Mapping)
                ]
            else:
                live_entries = transport.list_session_entries()
        except Exception as exc:
            _record_settle_abuse_if_any(exc, "sessions")
            raise RunnerError(
                _redact_secrets(
                    f"settle_remote_sessions_check_failed:{type(exc).__name__}:{exc}",
                    extra_secrets=extra_secrets,
                )
            ) from exc
        if live_entries:
            active_ids = [str(e.identifier or e.endpoint or "") for e in live_entries]
            raise RunnerError(f"settle_remote_vm_still_active:sessions={active_ids}")

        try:
            live_usage = transport.query_usage()
        except Exception as exc:
            _record_settle_abuse_if_any(exc, "usage")
            raise RunnerError(
                _redact_secrets(
                    f"settle_remote_usage_check_failed:{type(exc).__name__}:{exc}",
                    extra_secrets=extra_secrets,
                )
            ) from exc
        if live_usage.active_assignments is None:
            raise RunnerError("settle_remote_usage_active_assignments_missing")
        if int(live_usage.active_assignments) != 0:
            raise RunnerError(
                f"settle_remote_vm_still_active:active_assignments={live_usage.active_assignments}"
            )

        # Point 4: CU = max((stopped_at - started_at) * gpu_cu_per_hour / 3600, evidence_usage_delta_cu)
        wall_s = (stopped_dt - started_dt).total_seconds()
        wall_cu = compute_wall_cu(wall_s, gpu_type=settle_gpu_type)
        session_effective_cu = max(wall_cu, evidence_usage_delta_cu)
        limiting_source = "wall_clock" if wall_cu >= evidence_usage_delta_cu else "evidence_usage_delta"
        formula = (
            f"max(({stopped_dt.isoformat()} - {started_dt.isoformat()}) * {settle_cu_per_hour}/3600, "
            f"evidence_usage_delta_cu) = max({wall_cu:.6f}, {evidence_usage_delta_cu:.6f}) = {session_effective_cu:.6f}"
        )

        session_month = str(open_sess.get("session_month") or "").strip() or to_taipei_year_month(started_dt)
        existing_cum = float(state.get("cumulative_cu") or 0.0)
        prior_run_cu = float(open_sess.get("prior_cumulative_cu", existing_cum))
        raw_monthly = dict(state.get("monthly_cu") or {}) if isinstance(state.get("monthly_cu"), Mapping) else {}
        existing_month_cu = float(raw_monthly.get(session_month) or 0.0)
        prior_month_cu = float(open_sess.get("prior_month_cu", existing_month_cu))

        new_cumulative_cu = round(max(existing_cum, prior_run_cu + session_effective_cu), 6)
        new_month_cu = round(max(existing_month_cu, prior_month_cu + session_effective_cu), 6)
        cu_added = round(max(0.0, new_cumulative_cu - existing_cum), 6)

        settled_at_iso = now_dt.isoformat()
        settlement_record = {
            "session_name": target_session_name,
            "gpu_type": settle_gpu_type,
            "gpu_cu_per_hour": settle_cu_per_hour,
            "started_at": started_dt.isoformat(),
            "stopped_at": stopped_dt.isoformat(),
            "settled_at": settled_at_iso,
            "evidence_path": Path(evidence_path).name,
            "evidence_sha256": evidence_sha256,
            "evidence_format": evidence_meta.get("format"),
            "wall_s": round(wall_s, 3),
            "l4_cu_per_hour": L4_CU_PER_HOUR,
            "wall_cu": round(wall_cu, 6),
            "evidence_usage_delta_cu": round(evidence_usage_delta_cu, 6),
            "session_effective_cu": round(session_effective_cu, 6),
            "limiting_source": limiting_source,
            "formula": formula,
            "session_month": session_month,
            "prior_cumulative_cu": round(prior_run_cu, 6),
            "new_cumulative_cu": new_cumulative_cu,
            "prior_month_cu": round(prior_month_cu, 6),
            "new_month_cu": new_month_cu,
            "cu_added": cu_added,
            "remote_active_assignments": 0,
            "verification_status": "confirmed",
        }

        # Point 5: Append audit event to `cu_ledger.jsonl` and atomically clear ONLY this run's open session!
        append_ledger_event(
            run_dir,
            "closed_session_settled",
            settlement_record,
            extra_secrets=extra_secrets,
        )
        raw_monthly[session_month] = new_month_cu
        state["cumulative_cu"] = new_cumulative_cu
        state["monthly_cu"] = raw_monthly
        state["active_session"] = None
        state["pending_session"] = None
        state["unconfirmed_vm"] = None
        state["vm_verification_status"] = "confirmed"
        state["last_settled_closed_session"] = settlement_record

        tmp_state = run_dir / f".session_state.{os.getpid()}.{time.time_ns()}.tmp"
        serialized = json.dumps(state, sort_keys=True, indent=2) + "\n"
        tmp_fd = os.open(str(tmp_state), os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(tmp_fd, "w", encoding="utf-8") as fh:
                fh.write(serialized)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_state, state_path)
        except Exception:
            tmp_state.unlink(missing_ok=True)
            raise

        return {
            "ok": True,
            "status": "settled",
            "already_settled": False,
            "run_key": str(run_key),
            **settlement_record,
        }
    finally:
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
        finally:
            os.close(lock_fd)
