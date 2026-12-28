"""Card #1019 (SPEC §8.2 #1–#3): Maintenance write-freeze gate (`db:maintenance:write_freeze`).

Contract (aligned with PR #981 `scripts/cloudsql/p5_freeze_writes.py` and Worker `writeFreeze.ts`):
- KV key: `db:maintenance:write_freeze`
- Value written by P5 freeze tool: `{"frozen": true, "at": "<iso>"}` / `{"frozen": false, "at": "<iso>"}`
  (also accepts scalar `"true"` / `"1"` / `"on"` / `"yes"` and `"false"` / `"0"` / `"off"` / `"no"`).
- Caching: process-level thread-safe TTL cache (15 s; 5 s on KV read error) so hot requests do NOT
  hit Cloudflare KV REST API on every SQL statement or HTTP call, while converging well within the
  120 s P5 propagation window.
- KV read failure, missing KV env vars, or malformed value: fail open (`frozen=False`) with a structured
  warning, so routine KV jitter never halts production. If the last valid read said frozen, hold the
  freeze for at most 6 h instead.
- Hardcoded allowlist: read-only HTTP methods (`GET`/`HEAD`/`OPTIONS`) and health/status endpoints.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import os
import threading
import time
from typing import Any, Callable

import httpx

from services import kv_client

logger = logging.getLogger(__name__)

WRITE_FREEZE_KV_KEY = "db:maintenance:write_freeze"
WRITE_FREEZE_CACHE_TTL_SECONDS = 15.0
WRITE_FREEZE_ERROR_CACHE_TTL_SECONDS = 5.0
WRITE_FREEZE_STALE_HOLD_MAX_SECONDS = 6 * 3600.0
WRITE_FREEZE_DISCORD_ALERT_COOLDOWN_SECONDS = 30 * 60.0
WRITE_FREEZE_HTTP_TIMEOUT_SECONDS = 5.0
# Signed execution packets expire after 5 s and the relay gives up after 3.5 s, so order requests never wait for a slow KV read.
WRITE_FREEZE_ORDER_MAX_WAIT_SECONDS = 0.3
WRITE_FREEZE_ORDER_PATHS: frozenset[str] = frozenset({
    "/v1/execute",
    "/v1/shadow/validate",
    "/finlab/execution/live-submit",
    "/finlab/execution/live-relay",
    "/finlab/execution/shadow-relay",
})
WRITE_FREEZE_ERROR_CODE = "maintenance_write_freeze"
WRITE_FREEZE_MESSAGE = "維護中：系統停寫旗標啟用"

CONTROLLER_WRITE_FREEZE_ALLOWLIST_METHODS: frozenset[str] = frozenset({
    "GET",
    "HEAD",
    "OPTIONS",
})

ALLOWED_ALLOWLIST_CATEGORIES: frozenset[str] = frozenset({
    "unfreeze",
    "read_only",
    "health_status",
})

# Hardcoded allowlist (Card #1019 #5): read-only health/status endpoints (and unfreeze if ever added).
CONTROLLER_WRITE_FREEZE_ALLOWLIST: tuple[dict[str, str], ...] = (
    {
        "method": "GET",
        "path": "/health",
        "category": "health_status",
        "reason": "Controller public read-only health check.",
    },
    {
        "method": "GET",
        "path": "/model-status",
        "category": "health_status",
        "reason": "Authenticated read-only Controller status endpoint reporting live write_freeze state and version.",
    },
    {
        "method": "GET",
        "path": "/deploy/consistency",
        "category": "health_status",
        "reason": "Authenticated read-only deployment consistency status endpoint.",
    },
)

_ALLOWLIST_MUTATING_KEYS: frozenset[tuple[str, str]] = frozenset(
    (entry["method"].upper(), entry["path"].rstrip("/") or "/")
    for entry in CONTROLLER_WRITE_FREEZE_ALLOWLIST
    if entry["method"].upper() not in CONTROLLER_WRITE_FREEZE_ALLOWLIST_METHODS
)


@dataclass(frozen=True)
class WriteFreezeState:
    key: str
    frozen: bool
    raw_value: str | None
    raw_state: str
    checked_at_utc: str
    cache_hit: bool
    kv_error: str | None
    last_successful_read_at_utc: str | None = None
    last_error: str | None = None
    last_error_at_utc: str | None = None
    stale_freeze_held: bool = False


@dataclass
class _CacheEntry:
    expires_at_mono: float
    state: WriteFreezeState


_CACHE_LOCK = threading.Lock()
_CACHE_ENTRY: _CacheEntry | None = None
_LAST_SUCCESSFUL_READ_MONO: float | None = None
_LAST_SUCCESSFUL_READ_UTC: str | None = None
_LAST_SUCCESSFUL_FROZEN: bool = False
_LAST_ERROR: str | None = None
_LAST_ERROR_AT_UTC: str | None = None
_LAST_DISCORD_ALERT_MONO: float | None = None


def invalidate_write_freeze_cache() -> None:
    """Clear the process-level write-freeze TTL cache and tracker state (used in tests and explicit refreshes)."""
    global _CACHE_ENTRY
    global _LAST_SUCCESSFUL_READ_MONO
    global _LAST_SUCCESSFUL_READ_UTC
    global _LAST_SUCCESSFUL_FROZEN
    global _LAST_ERROR
    global _LAST_ERROR_AT_UTC
    global _LAST_DISCORD_ALERT_MONO
    with _CACHE_LOCK:
        _CACHE_ENTRY = None
        _LAST_SUCCESSFUL_READ_MONO = None
        _LAST_SUCCESSFUL_READ_UTC = None
        _LAST_SUCCESSFUL_FROZEN = False
        _LAST_ERROR = None
        _LAST_ERROR_AT_UTC = None
        _LAST_DISCORD_ALERT_MONO = None


def _resolve_service_name() -> str:
    if (os.environ.get("EXECUTION_GATEWAY_SERVICE_ROLE") or "").strip():
        return "execution-gateway"
    return (os.environ.get("K_SERVICE") or "").strip() or "ml-controller"


def _post_discord_webhook(webhook_url: str, message: str) -> None:
    try:
        with httpx.Client(timeout=3.0) as client:
            client.post(webhook_url, json={"content": message})
    except Exception as exc:  # noqa: BLE001
        logger.warning("[write_freeze] discord alert post failed: %s", exc)


def _send_discord_alert(webhook_url: str, message: str) -> None:
    """Non-blocking Discord webhook dispatch (monkeypatchable in tests)."""
    threading.Thread(
        target=_post_discord_webhook,
        args=(webhook_url, message),
        name="write-freeze-discord-alert",
        daemon=True,
    ).start()


def _maybe_send_discord_alert(now_mono: float, message: str) -> bool:
    """Emit at most one Discord alert per 30 minutes per service (SA #3)."""
    global _LAST_DISCORD_ALERT_MONO
    webhook_url = (os.environ.get("DISCORD_WEBHOOK_URL") or "").strip()
    if not webhook_url:
        return False
    with _CACHE_LOCK:
        if (
            _LAST_DISCORD_ALERT_MONO is not None
            and (now_mono - _LAST_DISCORD_ALERT_MONO) < WRITE_FREEZE_DISCORD_ALERT_COOLDOWN_SECONDS
        ):
            return False
        _LAST_DISCORD_ALERT_MONO = now_mono
    try:
        _send_discord_alert(webhook_url, message)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[write_freeze] discord alert dispatch failed: %s", exc)
    return True


def _normalize_path(path: str) -> str:
    trimmed = (path or "").strip()
    if len(trimmed) > 1 and trimmed.endswith("/"):
        return trimmed[:-1]
    return trimmed or "/"


def _sanitize_raw_value(raw: str | None) -> str | None:
    if raw is None:
        return None
    cleaned = "".join(" " if ord(ch) < 32 or ord(ch) == 127 else ch for ch in raw)
    return cleaned[:256]


def _classify_kv_error(exc: BaseException) -> str:
    msg = str(exc)
    if "Missing env vars for KV client" in msg:
        return "kv_env_missing"
    if "kv_read_transport_failed" in msg:
        return "kv_read_transport_failed"
    if "kv_read_http_failed:" in msg:
        code = msg.split("kv_read_http_failed:", 1)[1].strip().split()[0][:16]
        return f"kv_read_http_failed:{code}" if code else "kv_read_http_failed"
    return type(exc).__name__ or "kv_read_failed"


def is_write_freeze_allowlisted(method: str, path: str) -> bool:
    upper = (method or "").upper()
    if upper in CONTROLLER_WRITE_FREEZE_ALLOWLIST_METHODS:
        return True
    return (upper, _normalize_path(path)) in _ALLOWLIST_MUTATING_KEYS


def parse_write_freeze_raw(raw: str | None) -> tuple[bool, str, str | None, bool]:
    """Return `(frozen, raw_state, sanitized_raw_value, malformed)`."""
    if raw is None:
        return False, "absent", None, False
    trimmed = raw.strip()
    if not trimmed:
        return False, "absent", None, False

    lower = trimmed.lower()
    if lower in {"true", "1", "on", "yes"}:
        return True, "scalar_true", _sanitize_raw_value(trimmed), False
    if lower in {"false", "0", "off", "no"}:
        return False, "scalar_false", _sanitize_raw_value(trimmed), False

    try:
        parsed = json.loads(trimmed.lstrip("\ufeff"))
    except (json.JSONDecodeError, ValueError):
        return False, "malformed_value", _sanitize_raw_value(trimmed), True

    if isinstance(parsed, bool):
        return (
            parsed,
            "json_bool_true" if parsed else "json_bool_false",
            _sanitize_raw_value(trimmed),
            False,
        )
    if isinstance(parsed, dict):
        if isinstance(parsed.get("frozen"), bool):
            flag = parsed["frozen"]
            return (
                flag,
                "json_frozen_true" if flag else "json_frozen_false",
                _sanitize_raw_value(trimmed),
                False,
            )
        if isinstance(parsed.get("active"), bool):
            flag = parsed["active"]
            return (
                flag,
                "json_active_true" if flag else "json_active_false",
                _sanitize_raw_value(trimmed),
                False,
            )
        return False, "malformed_json_shape", _sanitize_raw_value(trimmed), True

    return False, "malformed_value", _sanitize_raw_value(trimmed), True


def _fetch_write_freeze_raw(timeout: float = WRITE_FREEZE_HTTP_TIMEOUT_SECONDS) -> str | None:
    return kv_client.get(WRITE_FREEZE_KV_KEY, timeout=timeout, strict=True)


def get_cached_write_freeze_if_fresh(
    *,
    now_monotonic: Callable[[], float] = time.monotonic,
) -> WriteFreezeState | None:
    """Fast-path lock-protected memory read for ASGI middleware (zero thread offload on hit)."""
    now_mono = now_monotonic()
    with _CACHE_LOCK:
        entry = _CACHE_ENTRY
        if entry is not None and now_mono < entry.expires_at_mono:
            return WriteFreezeState(
                key=entry.state.key,
                frozen=entry.state.frozen,
                raw_value=entry.state.raw_value,
                raw_state=entry.state.raw_state,
                checked_at_utc=entry.state.checked_at_utc,
                cache_hit=True,
                kv_error=entry.state.kv_error,
                last_successful_read_at_utc=entry.state.last_successful_read_at_utc,
                last_error=entry.state.last_error,
                last_error_at_utc=entry.state.last_error_at_utc,
                stale_freeze_held=entry.state.stale_freeze_held,
            )
    return None


def check_write_freeze(
    *,
    bypass_cache: bool = False,
    now_monotonic: Callable[[], float] = time.monotonic,
    now_utc: Callable[[], datetime] | None = None,
    fetcher: Callable[[], str | None] | None = None,
) -> WriteFreezeState:
    """Read `db:maintenance:write_freeze` with TTL cache, 6h stale-freeze hold on KV error, and Discord alerting."""
    global _CACHE_ENTRY
    global _LAST_SUCCESSFUL_READ_MONO
    global _LAST_SUCCESSFUL_READ_UTC
    global _LAST_SUCCESSFUL_FROZEN
    global _LAST_ERROR
    global _LAST_ERROR_AT_UTC
    if not bypass_cache and fetcher is None:
        cached = get_cached_write_freeze_if_fresh(now_monotonic=now_monotonic)
        if cached is not None:
            return cached

    now_mono = now_monotonic()
    utc_dt = (now_utc() if now_utc is not None else datetime.now(timezone.utc)).astimezone(timezone.utc)
    checked_at_utc = utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    read_fn = fetcher if fetcher is not None else _fetch_write_freeze_raw
    raw: str | None = None
    error_code: str | None = None
    try:
        raw = read_fn()
    except Exception as exc:  # noqa: BLE001 - SA #2: hold freeze <=6h if previously frozen, else fail-open
        error_code = _classify_kv_error(exc)
    frozen, raw_state, raw_value, malformed = parse_write_freeze_raw(raw)
    # A value nobody can read must not lift a freeze that was already seen: same 6 h hold as a failed read.
    with _CACHE_LOCK:
        if malformed and _LAST_SUCCESSFUL_FROZEN:
            error_code = raw_state
    if error_code is not None:
        with _CACHE_LOCK:
            _LAST_ERROR = error_code
            _LAST_ERROR_AT_UTC = checked_at_utc
            last_ok_mono = _LAST_SUCCESSFUL_READ_MONO
            last_ok_utc = _LAST_SUCCESSFUL_READ_UTC
            last_ok_frozen = _LAST_SUCCESSFUL_FROZEN

        if last_ok_frozen and last_ok_mono is not None:
            elapsed = max(0.0, now_mono - last_ok_mono)
            service_name = _resolve_service_name()
            if elapsed <= WRITE_FREEZE_STALE_HOLD_MAX_SECONDS:
                elapsed_min = int(elapsed // 60)
                logger.warning(
                    json.dumps(
                        {
                            "event": "write_freeze_kv_error_hold_freeze",
                            "key": WRITE_FREEZE_KV_KEY,
                            "action": "hold_freeze_within_6h_cap",
                            "error": error_code,
                            "last_successful_read_at_utc": last_ok_utc,
                            "elapsed_seconds": int(elapsed),
                            "max_hold_seconds": int(WRITE_FREEZE_STALE_HOLD_MAX_SECONDS),
                            "checked_at_utc": checked_at_utc,
                        },
                        sort_keys=True,
                    )
                )
                _maybe_send_discord_alert(
                    now_mono,
                    f"[WriteFreeze][{service_name}] 讀到凍結後 KV 讀取失敗或內容看不懂，維持停寫保護中"
                    f"（已維持 {elapsed_min} 分鐘／上限 360 分鐘；error={error_code}；last_ok={last_ok_utc}）",
                )
                held = WriteFreezeState(
                    key=WRITE_FREEZE_KV_KEY,
                    frozen=True,
                    raw_value=None,
                    raw_state="kv_error_hold_freeze",
                    checked_at_utc=checked_at_utc,
                    cache_hit=False,
                    kv_error=error_code,
                    last_successful_read_at_utc=last_ok_utc,
                    last_error=error_code,
                    last_error_at_utc=checked_at_utc,
                    stale_freeze_held=True,
                )
                if fetcher is None:
                    with _CACHE_LOCK:
                        _CACHE_ENTRY = _CacheEntry(
                            expires_at_mono=now_mono + WRITE_FREEZE_ERROR_CACHE_TTL_SECONDS,
                            state=held,
                        )
                return held

            logger.warning(
                json.dumps(
                    {
                        "event": "write_freeze_kv_error_hold_expired",
                        "key": WRITE_FREEZE_KV_KEY,
                        "action": "fail_open_after_6h_cap",
                        "error": error_code,
                        "last_successful_read_at_utc": last_ok_utc,
                        "elapsed_seconds": int(elapsed),
                        "max_hold_seconds": int(WRITE_FREEZE_STALE_HOLD_MAX_SECONDS),
                        "checked_at_utc": checked_at_utc,
                    },
                    sort_keys=True,
                )
            )
            _maybe_send_discord_alert(
                now_mono,
                f"[WriteFreeze][{service_name}] 讀到凍結後 KV 連續失敗已超過 6 小時上限，已恢復可寫以避免開盤卡死"
                f"（error={error_code}；last_ok={last_ok_utc}）",
            )
            expired = WriteFreezeState(
                key=WRITE_FREEZE_KV_KEY,
                frozen=False,
                raw_value=None,
                raw_state="kv_error_freeze_hold_expired",
                checked_at_utc=checked_at_utc,
                cache_hit=False,
                kv_error=error_code,
                last_successful_read_at_utc=last_ok_utc,
                last_error=error_code,
                last_error_at_utc=checked_at_utc,
                stale_freeze_held=False,
            )
            if fetcher is None:
                with _CACHE_LOCK:
                    _CACHE_ENTRY = _CacheEntry(
                        expires_at_mono=now_mono + WRITE_FREEZE_ERROR_CACHE_TTL_SECONDS,
                        state=expired,
                    )
            return expired

        logger.warning(
            json.dumps(
                {
                    "event": "write_freeze_kv_read_failed",
                    "key": WRITE_FREEZE_KV_KEY,
                    "action": "fail_open_allow_write",
                    "error": error_code,
                    "checked_at_utc": checked_at_utc,
                },
                sort_keys=True,
            )
        )
        fail_open = WriteFreezeState(
            key=WRITE_FREEZE_KV_KEY,
            frozen=False,
            raw_value=None,
            raw_state="kv_error",
            checked_at_utc=checked_at_utc,
            cache_hit=False,
            kv_error=error_code,
            last_successful_read_at_utc=last_ok_utc,
            last_error=error_code,
            last_error_at_utc=checked_at_utc,
            stale_freeze_held=False,
        )
        if fetcher is None:
            with _CACHE_LOCK:
                _CACHE_ENTRY = _CacheEntry(
                    expires_at_mono=now_mono + WRITE_FREEZE_ERROR_CACHE_TTL_SECONDS,
                    state=fail_open,
                )
        return fail_open

    if malformed:
        logger.warning(
            json.dumps(
                {
                    "event": "write_freeze_malformed_value",
                    "key": WRITE_FREEZE_KV_KEY,
                    "action": "fail_open_allow_write",
                    "raw_state": raw_state,
                    "checked_at_utc": checked_at_utc,
                },
                sort_keys=True,
            )
        )
        with _CACHE_LOCK:
            _LAST_ERROR = raw_state
            _LAST_ERROR_AT_UTC = checked_at_utc
            last_ok_utc = _LAST_SUCCESSFUL_READ_UTC
            last_err = _LAST_ERROR
            last_err_utc = _LAST_ERROR_AT_UTC
    else:
        with _CACHE_LOCK:
            _LAST_SUCCESSFUL_READ_MONO = now_mono
            _LAST_SUCCESSFUL_READ_UTC = checked_at_utc
            _LAST_SUCCESSFUL_FROZEN = frozen
            last_ok_utc = _LAST_SUCCESSFUL_READ_UTC
            last_err = _LAST_ERROR
            last_err_utc = _LAST_ERROR_AT_UTC

    resolved = WriteFreezeState(
        key=WRITE_FREEZE_KV_KEY,
        frozen=frozen,
        raw_value=raw_value,
        raw_state=raw_state,
        checked_at_utc=checked_at_utc,
        cache_hit=False,
        kv_error=raw_state if malformed else None,
        last_successful_read_at_utc=last_ok_utc,
        last_error=last_err,
        last_error_at_utc=last_err_utc,
        stale_freeze_held=False,
    )
    if fetcher is None:
        with _CACHE_LOCK:
            _CACHE_ENTRY = _CacheEntry(
                expires_at_mono=now_mono + WRITE_FREEZE_CACHE_TTL_SECONDS,
                state=resolved,
            )
    return resolved


_PENDING_CHECKS: set[asyncio.Task[WriteFreezeState]] = set()


async def _check_write_freeze_bounded(max_wait_seconds: float) -> WriteFreezeState:
    """Wait briefly, then answer from the last known state; the read finishes in the background and fills the cache."""
    task = asyncio.create_task(asyncio.to_thread(check_write_freeze))
    _PENDING_CHECKS.add(task)
    task.add_done_callback(_PENDING_CHECKS.discard)
    done, _ = await asyncio.wait({task}, timeout=max_wait_seconds)
    if done:
        return task.result()
    with _CACHE_LOCK:
        last_known = _CACHE_ENTRY.state if _CACHE_ENTRY is not None else None
        last_ok_mono = _LAST_SUCCESSFUL_READ_MONO
        last_ok_utc = _LAST_SUCCESSFUL_READ_UTC
        last_err = _LAST_ERROR
        last_err_utc = _LAST_ERROR_AT_UTC
    checked_at_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if (
        last_known is not None
        and last_known.frozen
        and last_ok_mono is not None
        and (time.monotonic() - last_ok_mono) > WRITE_FREEZE_STALE_HOLD_MAX_SECONDS
    ):
        last_known = WriteFreezeState(
            key=WRITE_FREEZE_KV_KEY,
            frozen=False,
            raw_value=None,
            raw_state="kv_error_freeze_hold_expired",
            checked_at_utc=checked_at_utc,
            cache_hit=False,
            kv_error="kv_read_slow",
            last_successful_read_at_utc=last_ok_utc,
            last_error=last_err,
            last_error_at_utc=last_err_utc,
            stale_freeze_held=False,
        )
    logger.warning(
        json.dumps(
            {
                "event": "write_freeze_check_slow",
                "key": WRITE_FREEZE_KV_KEY,
                "action": "use_last_known_state",
                "frozen": bool(last_known and last_known.frozen),
                "checked_at_utc": checked_at_utc,
            },
            sort_keys=True,
        )
    )
    if last_known is not None:
        return last_known
    return WriteFreezeState(
        key=WRITE_FREEZE_KV_KEY,
        frozen=False,
        raw_value=None,
        raw_state="kv_slow",
        checked_at_utc=checked_at_utc,
        cache_hit=False,
        kv_error="kv_read_slow",
        last_successful_read_at_utc=last_ok_utc,
        last_error=last_err,
        last_error_at_utc=last_err_utc,
        stale_freeze_held=False,
    )


def get_write_freeze_status_report(
    *,
    service_version: str,
    bypass_cache: bool = False,
) -> dict[str, Any]:
    state = check_write_freeze(bypass_cache=bypass_cache)
    return {
        "key": state.key,
        "active": state.frozen,
        "frozen": state.frozen,
        "raw_value": state.raw_value,
        "raw_state": state.raw_state,
        "service_version": service_version,
        "version": service_version,
        "git_sha": os.environ.get("STOCKVISION_SOURCE_SHA", ""),
        "checked_at_utc": state.checked_at_utc,
        "cache_hit": state.cache_hit,
        "kv_error": state.kv_error,
        "last_successful_read_at_utc": state.last_successful_read_at_utc,
        "last_error": state.last_error,
        "last_error_at_utc": state.last_error_at_utc,
        "stale_freeze_held": state.stale_freeze_held,
    }


def build_write_freeze_blocked_payload(state: WriteFreezeState) -> dict[str, Any]:
    return {
        "ok": False,
        "success": False,
        "error": WRITE_FREEZE_ERROR_CODE,
        "message": WRITE_FREEZE_MESSAGE,
        "write_freeze": {
            "key": state.key,
            "active": True,
            "frozen": True,
            "raw_state": state.raw_state,
            "checked_at_utc": state.checked_at_utc,
        },
    }


def guard_cloud_run_job_write_freeze(
    job_name: str,
    *,
    bypass_cache: bool = True,
) -> dict[str, Any] | None:
    """Check `db:maintenance:write_freeze` at Cloud Run Job startup.

    Returns a structured maintenance-freeze receipt dict if frozen (caller MUST exit 0 with
    zero DB writes and zero retry/callback), or `None` if writes are permitted.
    """
    state = check_write_freeze(bypass_cache=bypass_cache)
    if not state.frozen:
        return None
    receipt: dict[str, Any] = {
        "status": "skipped_maintenance_write_freeze",
        "ok": False,
        "error": WRITE_FREEZE_ERROR_CODE,
        "message": WRITE_FREEZE_MESSAGE,
        "job": job_name,
        "db_writes": 0,
        "write_freeze": {
            "key": state.key,
            "active": True,
            "frozen": True,
            "raw_state": state.raw_state,
            "checked_at_utc": state.checked_at_utc,
        },
    }
    serialized = json.dumps(receipt, ensure_ascii=False, sort_keys=True)
    logger.warning("[write_freeze] cloud_run_job_skipped %s", serialized)
    print(serialized, flush=True)
    return receipt


async def async_guard_cloud_run_job_write_freeze(
    job_name: str,
    *,
    bypass_cache: bool = True,
) -> dict[str, Any] | None:
    """Async wrapper for Cloud Run Job `_run()` entrypoints (offloads KV I/O via to_thread)."""
    return await asyncio.to_thread(
        guard_cloud_run_job_write_freeze,
        job_name,
        bypass_cache=bypass_cache,
    )


class WriteFreezeMiddleware:
    """Pure ASGI middleware enforcing `db:maintenance:write_freeze` on all mutating HTTP routes."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        method = str(scope.get("method") or "GET").upper()
        path = str(scope.get("path") or "/")
        if is_write_freeze_allowlisted(method, path):
            await self.app(scope, receive, send)
            return

        state = get_cached_write_freeze_if_fresh()
        if state is None:
            if _normalize_path(path) in WRITE_FREEZE_ORDER_PATHS:
                state = await _check_write_freeze_bounded(WRITE_FREEZE_ORDER_MAX_WAIT_SECONDS)
            else:
                state = await asyncio.to_thread(check_write_freeze)

        if state.frozen:
            logger.warning(
                json.dumps(
                    {
                        "event": "write_freeze_http_blocked",
                        "key": state.key,
                        "method": method,
                        "path": path,
                        "checked_at_utc": state.checked_at_utc,
                    },
                    sort_keys=True,
                )
            )
            body = json.dumps(build_write_freeze_blocked_payload(state), ensure_ascii=False).encode("utf-8")
            await send(
                {
                    "type": "http.response.start",
                    "status": 503,
                    "headers": [
                        (b"content-type", b"application/json; charset=utf-8"),
                        (b"content-length", str(len(body)).encode("ascii")),
                        (b"cache-control", b"no-store"),
                        (b"retry-after", b"60"),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": body, "more_body": False})
            return

        await self.app(scope, receive, send)
