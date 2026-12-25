"""Card #926 (832-TR): Fail-closed Live trial switch and separate Trial Authorization.

Purpose (SPEC 附錄：試單):
Verify the live execution path (real order submit, fill callbacks, ledger reconciliation,
alerts, one-click return-to-paper) with minimal capital before the 20-day formal R4 gate
completes, without modifying the 20-day gate rules or frozen policy v2.

Core invariants:
1. Default OFF: LIVE_TRIAL_ENABLED must be explicitly truthy.
2. Separate authorization from formal LIVE_GATE_RECEIPT_SHA256; neither can substitute
   for the other. During trial, KV trading:live_config.mode remains 'paper' so formal
   R4 gate G7 (mode == 'paper') never conflicts.
3. Strict fail-closed validation of all 8 required fields (start_date, end_date,
   max_single_order_twd, max_cumulative_buy_twd, max_concurrent_symbols, release_sha,
   wei_approval_text, wei_approved_at) plus schema_version. No defaults for any field.
4. Runtime release SHA (STOCKVISION_SOURCE_SHA) must match auth.release_sha.
5. Every order is re-checked before submission; any cap exceeded is rejected without
   shrinking; any read failure rejects.
6. After end_date or once the cumulative buy cap is reached, only sells are allowed;
   sells and stop-losses are never subject to the buy caps.
7. One-click return-to-paper (R17 pause) always has highest priority over both buys
   and sells; reopening after a pause requires a brand-new trial authorization approved
   after the pause.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from datetime import date, datetime, timezone
from typing import Any, Callable, Iterable, Mapping
from zoneinfo import ZoneInfo

SCHEMA_VERSION = "live-trial-authorization-v1"
ENABLED_ENV_KEY = "LIVE_TRIAL_ENABLED"
AUTH_ENV_KEY = "LIVE_TRIAL_AUTHORIZATION_JSON"
SOURCE_SHA_ENV_KEY = "STOCKVISION_SOURCE_SHA"
FORMAL_RECEIPT_ENV_KEY = "LIVE_GATE_RECEIPT_SHA256"
TRIAL_SCOPE_PREFIX = "trial-authorization-v1:"

REQUIRED_KEYS = frozenset({
    "schema_version",
    "start_date",
    "end_date",
    "max_single_order_twd",
    "max_cumulative_buy_twd",
    "max_concurrent_symbols",
    "release_sha",
    "wei_approval_text",
    "wei_approved_at",
})

TW = ZoneInfo("Asia/Taipei")
_TRUTHY_VALUES = frozenset({"1", "true", "yes", "enabled", "on"})
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_GIT_SHA_RE = re.compile(r"[0-9a-f]{40}")
_SHA256_RE = re.compile(r"[0-9a-f]{64}")


class TrialAuthorizationError(ValueError):
    """Fail-closed error carrying a stable machine-readable rejection reason."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def is_trial_enabled(env: Mapping[str, str] | None) -> bool:
    """Default OFF. True only when LIVE_TRIAL_ENABLED is explicitly truthy."""
    if not isinstance(env, Mapping):
        return False
    return str(env.get(ENABLED_ENV_KEY) or "").strip().lower() in _TRUTHY_VALUES


def is_trial_scope(scope: Any) -> bool:
    """True when an approval scope belongs to the trial namespace."""
    return isinstance(scope, str) and scope.startswith(TRIAL_SCOPE_PREFIX)


def trial_approval_scope(auth_sha256: str) -> str:
    return f"{TRIAL_SCOPE_PREFIX}{auth_sha256}"


def canonical_trial_json(auth: Mapping[str, Any]) -> str:
    return json.dumps(auth, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def trial_authorization_sha256(auth: Mapping[str, Any]) -> str:
    """Domain-separated SHA-256 digest of a validated, canonicalized trial authorization."""
    normalized = validate_trial_authorization(auth)
    material = f"{SCHEMA_VERSION}:{canonical_trial_json(normalized)}".encode("utf-8")
    return hashlib.sha256(material).hexdigest()


def parse_aware_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def _parse_date(value: Any, field: str) -> date:
    if not isinstance(value, str) or not _DATE_RE.fullmatch(value):
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid") from None


def _positive_amount(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid")
    return float(value)


def _positive_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid")
    return value


def validate_trial_authorization(value: Any) -> dict[str, Any]:
    """Validate every required field with zero defaults; raise TrialAuthorizationError on any flaw."""
    if not isinstance(value, Mapping):
        raise TrialAuthorizationError("trial_authorization_not_object")
    if set(value.keys()) != REQUIRED_KEYS:
        raise TrialAuthorizationError("trial_authorization_keys_invalid")

    if value["schema_version"] != SCHEMA_VERSION:
        raise TrialAuthorizationError("trial_authorization_schema_invalid")

    start = _parse_date(value["start_date"], "start_date")
    end = _parse_date(value["end_date"], "end_date")
    if end < start:
        raise TrialAuthorizationError("trial_authorization_window_invalid")

    max_single = _positive_amount(value["max_single_order_twd"], "max_single_order_twd")
    max_cumulative = _positive_amount(value["max_cumulative_buy_twd"], "max_cumulative_buy_twd")
    max_symbols = _positive_int(value["max_concurrent_symbols"], "max_concurrent_symbols")

    release_sha = value["release_sha"]
    if not isinstance(release_sha, str) or not _GIT_SHA_RE.fullmatch(release_sha):
        raise TrialAuthorizationError("trial_authorization_release_sha_invalid")

    approval_text = value["wei_approval_text"]
    if not isinstance(approval_text, str) or not approval_text.strip():
        raise TrialAuthorizationError("trial_authorization_wei_approval_text_invalid")

    approved_at_raw = value["wei_approved_at"]
    if parse_aware_timestamp(approved_at_raw) is None:
        raise TrialAuthorizationError("trial_authorization_wei_approved_at_invalid")

    return {
        "schema_version": SCHEMA_VERSION,
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "max_single_order_twd": max_single,
        "max_cumulative_buy_twd": max_cumulative,
        "max_concurrent_symbols": max_symbols,
        "release_sha": release_sha,
        "wei_approval_text": approval_text.strip(),
        "wei_approved_at": approved_at_raw.strip(),
    }


def load_trial_authorization(
    env: Mapping[str, str] | None,
    *,
    loader: Callable[[], Any] | None = None,
) -> tuple[dict[str, Any], str]:
    """Read, validate, check runtime release SHA and mutual exclusion against formal receipt.

    Always re-reads from the loader/env; never caches across orders.
    """
    if not isinstance(env, Mapping):
        raise TrialAuthorizationError("trial_authorization_read_failed")

    if loader is not None:
        try:
            raw = loader()
        except TrialAuthorizationError:
            raise
        except Exception:
            raise TrialAuthorizationError("trial_authorization_read_failed") from None
        if raw is None:
            raise TrialAuthorizationError("trial_authorization_missing")
        if isinstance(raw, str):
            text = raw.strip()
            if not text:
                raise TrialAuthorizationError("trial_authorization_missing")
            try:
                raw = json.loads(text)
            except Exception:
                raise TrialAuthorizationError("trial_authorization_read_failed") from None
    else:
        raw_env = env.get(AUTH_ENV_KEY)
        if raw_env is None or not str(raw_env).strip():
            raise TrialAuthorizationError("trial_authorization_missing")
        try:
            raw = json.loads(str(raw_env))
        except Exception:
            raise TrialAuthorizationError("trial_authorization_read_failed") from None

    auth = validate_trial_authorization(raw)
    auth_sha = trial_authorization_sha256(auth)

    runtime_sha = str(env.get(SOURCE_SHA_ENV_KEY) or "").strip()
    if not _GIT_SHA_RE.fullmatch(runtime_sha) or runtime_sha != auth["release_sha"]:
        raise TrialAuthorizationError("trial_release_sha_mismatch")

    formal_receipt = str(env.get(FORMAL_RECEIPT_ENV_KEY) or "").strip().lower()
    if formal_receipt and formal_receipt == auth_sha:
        raise TrialAuthorizationError("trial_authorization_conflicts_with_formal_receipt")

    return auth, auth_sha


def check_trial_window(auth: Mapping[str, Any], *, now: datetime, side: str) -> str | None:
    """Check Taiwan business date against [start_date, end_date].

    - Before start_date: blocks both buy and sell.
    - Inside [start_date, end_date]: allows both buy and sell.
    - After end_date: blocks buy ('trial_authorization_expired'), allows sell (Rule 4).
    """
    today_tw = now.astimezone(TW).date().isoformat()
    if today_tw < str(auth["start_date"]):
        return "trial_authorization_not_started"
    if today_tw > str(auth["end_date"]):
        if str(side or "").lower() == "sell":
            return None
        return "trial_authorization_expired"
    return None


def check_trial_buy_caps(
    auth: Mapping[str, Any],
    *,
    symbol: str,
    order_notional_twd: float,
    cumulative_buy_twd: float,
    held_symbols: Iterable[str],
) -> str | None:
    """Enforce all three buy caps without shrinking (SPEC 附錄：試單 Rule 3)."""
    if (
        isinstance(order_notional_twd, bool)
        or not isinstance(order_notional_twd, (int, float))
        or not math.isfinite(order_notional_twd)
        or order_notional_twd <= 0
    ):
        return "trial_order_notional_invalid"
    if (
        isinstance(cumulative_buy_twd, bool)
        or not isinstance(cumulative_buy_twd, (int, float))
        or not math.isfinite(cumulative_buy_twd)
        or cumulative_buy_twd < 0
    ):
        return "trial_cumulative_buy_unreadable"

    if float(order_notional_twd) > float(auth["max_single_order_twd"]):
        return "trial_single_order_cap_exceeded"
    if float(cumulative_buy_twd) + float(order_notional_twd) > float(auth["max_cumulative_buy_twd"]):
        return "trial_cumulative_buy_cap_exceeded"

    target = str(symbol or "").strip()
    if not target:
        return "trial_symbol_invalid"
    symbols_after = {str(s).strip() for s in held_symbols if str(s or "").strip()} | {target}
    if len(symbols_after) > int(auth["max_concurrent_symbols"]):
        return "trial_max_concurrent_symbols_exceeded"
    return None


def is_sha256_hex(value: str) -> bool:
    return bool(_SHA256_RE.fullmatch(value))
