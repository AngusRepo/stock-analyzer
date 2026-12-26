"""Card #926 (832-TR): Fail-closed Live trial switch and separate Trial Authorization.

Purpose (SPEC 附錄：試單):
Verify the live execution path (real order submit, fill callbacks, ledger reconciliation,
alerts, one-click return-to-paper) with minimal capital before the 20-day formal R4 gate
completes, without modifying the 20-day gate rules or frozen policy v2.

Core invariants:
1. Default OFF: LIVE_TRIAL_ENABLED must be explicitly truthy.
2. Separate authorization from formal LIVE_GATE_RECEIPT_SHA256; neither can substitute
   for the other (even when LIVE_TRIAL_ENABLED is OFF). During trial, KV
   trading:live_config.mode remains 'paper' so formal R4 gate G7 (mode == 'paper') never
   conflicts.
3. Strict fail-closed validation of all required fields (start_date, end_date,
   max_single_order_twd, max_cumulative_buy_twd, max_concurrent_symbols,
   controller_release_sha, gateway_release_sha, wei_approval_text, wei_approved_at) plus
   schema_version. No defaults for any field; placeholder text starting with '<' and
   future wei_approved_at timestamps are rejected.
4. Runtime release SHA (STOCKVISION_SOURCE_SHA) must match the caller service's own field
   (controller_release_sha on controller, gateway_release_sha on gateway), while both
   services compute the identical authorization hash.
5. Every order is re-checked before submission; any cap exceeded is rejected without
   shrinking; any read failure rejects buys.
6. After end_date or once the cumulative buy cap is reached, only sells are allowed;
   sells and stop-losses are never subject to the buy caps.
7. Wei 12/25 AQ: when the control record is readable, its latest row is an active unpaused
   trial resume, and either runtime release SHA mismatches or the trial authorization is
   unreadable/missing, buys stop (0 buys) while sells/stop-losses still proceed with an
   alert. When paused or when the control record is unreadable, both buys and sells stop.
8. One-click return-to-paper (R17 pause) always has highest priority over both buys
   and sells; reopening after a pause requires a brand-new trial authorization approved
   after the pause (and not in the future).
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
VALID_SERVICE_ROLES = frozenset({"controller", "gateway"})

REQUIRED_KEYS = frozenset({
    "schema_version",
    "start_date",
    "end_date",
    "max_single_order_twd",
    "max_cumulative_buy_twd",
    "max_concurrent_symbols",
    "controller_release_sha",
    "gateway_release_sha",
    "wei_approval_text",
    "wei_approved_at",
})

# Wei 12/25 AQ + Wei 12/26 AQ (CR r2 F2): when control record is readable, latest row is an
# active trial resume, and never paused since that resume (evaluated against the resume-time
# stored authorization hash), these auth/switch/SHA errors stop buys (0 buys) while allowing
# sells/stop-losses + emitting a daily-once alert strictly AFTER order submission.
DEGRADED_SELL_ONLY_REASONS = frozenset({
    "trial_release_sha_mismatch",
    "trial_authorization_read_failed",
    "trial_authorization_missing",
    "live_trial_disabled",
    "trial_authorization_changed_since_resume",
    "trial_authorization_not_object",
    "trial_authorization_keys_invalid",
    "trial_authorization_schema_invalid",
    "trial_authorization_start_date_invalid",
    "trial_authorization_end_date_invalid",
    "trial_authorization_window_invalid",
    "trial_authorization_max_single_order_twd_invalid",
    "trial_authorization_max_cumulative_buy_twd_invalid",
    "trial_authorization_max_concurrent_symbols_invalid",
    "trial_authorization_controller_release_sha_invalid",
    "trial_authorization_gateway_release_sha_invalid",
    "trial_authorization_wei_approval_text_invalid",
    "trial_authorization_wei_approved_at_invalid",
    "trial_authorization_wei_approved_at_future",
    "trial_authorization_conflicts_with_formal_receipt",
})

TW = ZoneInfo("Asia/Taipei")
_TRUTHY_VALUES = frozenset({"1", "true", "yes", "enabled", "on"})
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_GIT_SHA_RE = re.compile(r"[0-9a-f]{40}")
_SHA256_RE = re.compile(r"[0-9a-f]{64}")


class TrialAuthorizationError(ValueError):
    """Fail-closed error carrying a stable machine-readable rejection reason."""

    def __init__(
        self,
        reason: str,
        *,
        auth: dict[str, Any] | None = None,
        auth_sha: str | None = None,
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.auth = auth
        self.auth_sha = auth_sha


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


def trial_service_role(env: Mapping[str, str] | None, *, service: str | None = None) -> str:
    """Resolve which release SHA field this process checks ('controller' or 'gateway')."""
    if service is not None:
        normalized = str(service).strip().lower()
        if normalized not in VALID_SERVICE_ROLES:
            raise TrialAuthorizationError("trial_service_role_invalid")
        return normalized
    if isinstance(env, Mapping) and str(env.get("EXECUTION_GATEWAY_SERVICE_ROLE") or "").strip() == "dedicated_execution_gateway":
        return "gateway"
    return "controller"


def canonical_trial_json(auth: Mapping[str, Any]) -> str:
    return json.dumps(auth, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def trial_authorization_sha256(auth: Mapping[str, Any]) -> str:
    """Domain-separated SHA-256 digest of a validated, canonicalized trial authorization."""
    normalized = validate_trial_authorization(auth)
    try:
        material = f"{SCHEMA_VERSION}:{canonical_trial_json(normalized)}".encode("utf-8")
    except UnicodeEncodeError:
        raise TrialAuthorizationError("trial_authorization_wei_approval_text_invalid") from None
    except (OverflowError, ValueError, TypeError):
        raise TrialAuthorizationError("trial_authorization_read_failed") from None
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
        if parsed.tzinfo is None:
            return None
        utc = parsed.astimezone(timezone.utc)
        # Ensure TW timezone conversion cannot overflow at year 0001 / 9999 boundaries.
        utc.astimezone(TW)
        return utc
    except (ValueError, OverflowError, TypeError):
        return None


def check_trial_approved_at(auth: Mapping[str, Any], *, now: datetime) -> str | None:
    """F2: wei_approved_at must be timezone-aware and must not lie in the future."""
    approved_at = parse_aware_timestamp(auth.get("wei_approved_at"))
    if approved_at is None:
        return "trial_authorization_wei_approved_at_invalid"
    current = now if now.tzinfo is not None else now.replace(tzinfo=timezone.utc)
    if approved_at > current.astimezone(timezone.utc):
        return "trial_authorization_wei_approved_at_future"
    return None


def _parse_date(value: Any, field: str) -> date:
    if not isinstance(value, str) or not _DATE_RE.fullmatch(value):
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid") from None


def _positive_amount(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid")
    try:
        numeric = float(value)
    except (OverflowError, ValueError, TypeError):
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid") from None
    if not math.isfinite(numeric) or numeric <= 0:
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid")
    return numeric


def _positive_int(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid")
    try:
        str(value)
    except (OverflowError, ValueError, TypeError):
        raise TrialAuthorizationError(f"trial_authorization_{field}_invalid") from None
    return value


def _git_sha(value: Any, field: str) -> str:
    if not isinstance(value, str) or not _GIT_SHA_RE.fullmatch(value):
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

    controller_sha = _git_sha(value["controller_release_sha"], "controller_release_sha")
    gateway_sha = _git_sha(value["gateway_release_sha"], "gateway_release_sha")

    approval_text = value["wei_approval_text"]
    if not isinstance(approval_text, str):
        raise TrialAuthorizationError("trial_authorization_wei_approval_text_invalid")
    stripped_text = approval_text.strip()
    if not stripped_text or stripped_text.startswith("<"):
        raise TrialAuthorizationError("trial_authorization_wei_approval_text_invalid")
    try:
        stripped_text.encode("utf-8")
    except UnicodeEncodeError:
        raise TrialAuthorizationError("trial_authorization_wei_approval_text_invalid") from None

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
        "controller_release_sha": controller_sha,
        "gateway_release_sha": gateway_sha,
        "wei_approval_text": stripped_text,
        "wei_approved_at": approved_at_raw.strip(),
    }


def _read_raw_authorization(
    env: Mapping[str, str] | None,
    *,
    loader: Callable[[], Any] | None = None,
) -> Any:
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
                return json.loads(text)
            except Exception:
                raise TrialAuthorizationError("trial_authorization_read_failed") from None
        return raw

    raw_env = env.get(AUTH_ENV_KEY)
    if raw_env is None or not str(raw_env).strip():
        raise TrialAuthorizationError("trial_authorization_missing")
    try:
        return json.loads(str(raw_env))
    except Exception:
        raise TrialAuthorizationError("trial_authorization_read_failed") from None


def try_trial_authorization_sha256(
    env: Mapping[str, str] | None,
    *,
    loader: Callable[[], Any] | None = None,
) -> str | None:
    """Return the trial authorization hash if a valid JSON is present (even when trial is OFF).

    Used by F4 to reject reusing a trial authorization hash as formal LIVE_GATE_RECEIPT_SHA256.
    """
    try:
        raw = _read_raw_authorization(env, loader=loader)
        return trial_authorization_sha256(raw)
    except TrialAuthorizationError:
        return None


def load_trial_authorization(
    env: Mapping[str, str] | None,
    *,
    loader: Callable[[], Any] | None = None,
    service: str | None = None,
    now: datetime | None = None,
) -> tuple[dict[str, Any], str]:
    """Read, validate, check approval time, formal-receipt exclusion and service release SHA.

    Always re-reads from the loader/env; never caches across orders.
    """
    raw = _read_raw_authorization(env, loader=loader)
    auth = validate_trial_authorization(raw)
    current = (now or datetime.now(timezone.utc))
    approved_err = check_trial_approved_at(auth, now=current)
    if approved_err:
        raise TrialAuthorizationError(approved_err)

    auth_sha = trial_authorization_sha256(auth)

    formal_receipt = str((env or {}).get(FORMAL_RECEIPT_ENV_KEY) or "").strip().lower()
    if formal_receipt and formal_receipt == auth_sha:
        raise TrialAuthorizationError("trial_authorization_conflicts_with_formal_receipt")

    role = trial_service_role(env, service=service)
    expected_sha = auth[f"{role}_release_sha"]
    runtime_sha = str((env or {}).get(SOURCE_SHA_ENV_KEY) or "").strip()
    if not _GIT_SHA_RE.fullmatch(runtime_sha) or runtime_sha != expected_sha:
        raise TrialAuthorizationError("trial_release_sha_mismatch", auth=auth, auth_sha=auth_sha)

    return auth, auth_sha


def check_trial_window(auth: Mapping[str, Any], *, now: datetime, side: str) -> str | None:
    """Check Taiwan business date against [start_date, end_date].

    - Before start_date: blocks buy ('trial_authorization_not_started'), allows sell (0 buys, sells/stop-losses proceed).
    - Inside [start_date, end_date]: allows both buy and sell.
    - After end_date: blocks buy ('trial_authorization_expired'), allows sell (Rule 4).
    """
    today_tw = now.astimezone(TW).date().isoformat()
    if today_tw < str(auth["start_date"]):
        if str(side or "").lower() == "sell":
            return None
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
    if isinstance(order_notional_twd, bool) or not isinstance(order_notional_twd, (int, float)):
        return "trial_order_notional_invalid"
    try:
        order_notional = float(order_notional_twd)
    except (OverflowError, ValueError, TypeError):
        return "trial_order_notional_invalid"
    if not math.isfinite(order_notional) or order_notional <= 0:
        return "trial_order_notional_invalid"

    if isinstance(cumulative_buy_twd, bool) or not isinstance(cumulative_buy_twd, (int, float)):
        return "trial_cumulative_buy_unreadable"
    try:
        cumulative_buy = float(cumulative_buy_twd)
    except (OverflowError, ValueError, TypeError):
        return "trial_cumulative_buy_unreadable"
    if not math.isfinite(cumulative_buy) or cumulative_buy < 0:
        return "trial_cumulative_buy_unreadable"

    if order_notional > float(auth["max_single_order_twd"]):
        return "trial_single_order_cap_exceeded"
    if cumulative_buy + order_notional > float(auth["max_cumulative_buy_twd"]):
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


def is_degraded_sell_control_binding(control_state: Mapping[str, Any] | None) -> bool:
    """True when control_state represents a readable, active, unpaused trial resume in degraded sell-only mode."""
    if not isinstance(control_state, Mapping):
        return False
    active_scope = str(control_state.get("trial_approval_scope") or "").strip()
    active_sha = str(control_state.get("trial_authorization_sha256") or "").strip().lower()
    return (
        control_state.get("status") == "live_submission_open"
        and control_state.get("authorization_kind") == "trial"
        and control_state.get("trial_phase") == "degraded_sell_only"
        and is_trial_scope(active_scope)
        and is_sha256_hex(active_sha)
        and active_scope == trial_approval_scope(active_sha)
    )


def matches_degraded_sell_approval(
    control_state: Mapping[str, Any] | None,
    approval: Mapping[str, Any] | None,
) -> bool:
    """True when a sell packet's trial approval matches the active unpaused trial resume binding."""
    if not is_degraded_sell_control_binding(control_state) or not isinstance(approval, Mapping):
        return False
    assert control_state is not None
    return (
        str(approval.get("scope") or "").strip() == str(control_state.get("trial_approval_scope") or "").strip()
        and str(approval.get("trial_authorization_sha256") or "").strip().lower()
        == str(control_state.get("trial_authorization_sha256") or "").strip().lower()
    )
