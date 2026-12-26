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
import hmac
import json
import math
import os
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
CONFIRMATION_CODE_DOMAIN = "live-trial-ui-confirmation-v1"
TRIAL_RESUME_WORKER_SECRET_ENV_KEY = "LIVE_TRIAL_RESUME_WORKER_SECRET"
TRIAL_RESUME_TIMESTAMP_HEADER = "X-Trial-Resume-Timestamp"
TRIAL_RESUME_SIGNATURE_HEADER = "X-Trial-Resume-Signature"
TRIAL_RESUME_ACTOR_HEADER = "X-Trial-Resume-Actor"
TRIAL_RESUME_SIGNATURE_DOMAIN = "live-trial-resume-v2"
FORMAL_RESUME_SIGNATURE_DOMAIN = "live-formal-resume-v2"
FORMAL_RESUME_BINDING_DOMAIN = "live-formal-resume-binding-v2"
TRIAL_RESUME_SIGNATURE_MAX_SKEW_SECONDS = 300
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


def trial_authorization_confirmation_code(auth: Mapping[str, Any]) -> str:
    """F5: Deterministic UI confirmation code derived from canonical deployed authorization.

    Domain-separated from trial_authorization_sha256 so status responses NEVER expose the raw hash.
    """
    normalized = validate_trial_authorization(auth)
    canonical = canonical_trial_json(normalized)
    digest = hashlib.sha256(f"{CONFIRMATION_CODE_DOMAIN}:{canonical}".encode("utf-8")).hexdigest()
    return f"trial-confirm-{digest[:24]}"


def formal_resume_binding_code(
    approval_scope: str,
    approval_expires_at: str,
    gate_receipt_sha256: str,
) -> str:
    """Domain-separated digest binding all 3 formal resume approval values (never logs raw receipt)."""
    scope = str(approval_scope or "").strip()
    expires = str(approval_expires_at or "").strip()
    receipt = str(gate_receipt_sha256 or "").strip().lower()
    payload = f"{FORMAL_RESUME_BINDING_DOMAIN}\n{scope}\n{expires}\n{receipt}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def _resume_hmac_message(
    domain: str,
    request_id: str,
    binding_code: str,
    actor: str,
    timestamp: str,
) -> bytes:
    parts = (domain, request_id, binding_code, actor, timestamp)
    if any((not p) or ("\n" in p) or ("\r" in p) for p in parts):
        raise ValueError("live_resume_hmac_field_invalid")
    return "\n".join(parts).encode("utf-8")


def _trial_resume_hmac_message(request_id: str, confirmation_code: str, actor: str, timestamp: str) -> bytes:
    return _resume_hmac_message(TRIAL_RESUME_SIGNATURE_DOMAIN, request_id, confirmation_code, actor, timestamp)


def sign_trial_resume_worker_request(
    *,
    secret: str,
    request_id: str,
    confirmation_code: str,
    actor: str,
    timestamp: int | str,
) -> dict[str, str]:
    """Build Worker -> Controller HMAC signature headers for trial resume (binding actor + request_id + code)."""
    key = str(secret or "").strip()
    if not key:
        raise ValueError("live_trial_resume_worker_secret_unconfigured")
    clean_actor = str(actor or "").strip()
    ts_str = str(int(timestamp))
    sig = hmac.new(
        key.encode("utf-8"),
        _trial_resume_hmac_message(request_id.strip(), confirmation_code.strip(), clean_actor, ts_str),
        hashlib.sha256,
    ).hexdigest()
    return {
        TRIAL_RESUME_TIMESTAMP_HEADER: ts_str,
        TRIAL_RESUME_SIGNATURE_HEADER: sig,
        TRIAL_RESUME_ACTOR_HEADER: clean_actor,
    }


def sign_formal_resume_worker_request(
    *,
    secret: str,
    request_id: str,
    approval_scope: str,
    approval_expires_at: str,
    gate_receipt_sha256: str,
    actor: str,
    timestamp: int | str,
) -> dict[str, str]:
    """Build Worker -> Controller HMAC signature headers for formal resume (binding actor + request_id + approval)."""
    key = str(secret or "").strip()
    if not key:
        raise ValueError("live_trial_resume_worker_secret_unconfigured")
    clean_actor = str(actor or "").strip()
    ts_str = str(int(timestamp))
    binding = formal_resume_binding_code(approval_scope, approval_expires_at, gate_receipt_sha256)
    sig = hmac.new(
        key.encode("utf-8"),
        _resume_hmac_message(FORMAL_RESUME_SIGNATURE_DOMAIN, request_id.strip(), binding, clean_actor, ts_str),
        hashlib.sha256,
    ).hexdigest()
    return {
        TRIAL_RESUME_TIMESTAMP_HEADER: ts_str,
        TRIAL_RESUME_SIGNATURE_HEADER: sig,
        TRIAL_RESUME_ACTOR_HEADER: clean_actor,
    }


def verify_resume_worker_signature(
    *,
    domain: str,
    env: Mapping[str, str] | None,
    headers: Mapping[str, str] | None,
    request_id: str,
    binding_code: str,
    actor: str,
    now: datetime | None = None,
    max_skew_seconds: int = TRIAL_RESUME_SIGNATURE_MAX_SKEW_SECONDS,
) -> tuple[str | None, str | None]:
    """F3 + SA Ruling: Fail-closed Worker HMAC verification binding actor + request_id + binding_code + timestamp.

    Returns ``(verified_actor, None)`` when valid, or ``(None, reason)`` when rejected.
    Callers MUST use ONLY the returned ``verified_actor``.
    """
    values = env if env is not None else os.environ
    secret = str(values.get(TRIAL_RESUME_WORKER_SECRET_ENV_KEY) or "").strip()
    if not secret:
        return None, "live_trial_resume_worker_secret_unconfigured"
    ctrl_token = str(values.get("ML_CONTROLLER_SECRET") or "").strip()
    if ctrl_token and hmac.compare_digest(secret.encode("utf-8"), ctrl_token.encode("utf-8")):
        return None, "live_trial_resume_worker_secret_must_be_distinct"
    if not headers:
        return None, "live_trial_worker_signature_required"

    lowered = {str(k).lower(): str(v).strip() for k, v in headers.items() if k is not None}
    ts_raw = lowered.get(TRIAL_RESUME_TIMESTAMP_HEADER.lower(), "")
    sig_raw = lowered.get(TRIAL_RESUME_SIGNATURE_HEADER.lower(), "").lower()
    actor_header = lowered.get(TRIAL_RESUME_ACTOR_HEADER.lower(), "")
    if not ts_raw or not sig_raw or not actor_header:
        return None, "live_trial_worker_signature_required"
    if not re.fullmatch(r"\d{1,12}", ts_raw) or not _SHA256_RE.fullmatch(sig_raw):
        return None, "live_trial_worker_signature_invalid"

    body_actor = str(actor or "").strip()
    if not body_actor or not hmac.compare_digest(actor_header.encode("utf-8"), body_actor.encode("utf-8")):
        return None, "live_resume_worker_actor_mismatch"

    current = now or datetime.now(timezone.utc)
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    now_epoch = int(current.timestamp())
    if abs(now_epoch - int(ts_raw)) > int(max_skew_seconds):
        return None, "live_trial_worker_signature_expired"

    try:
        message = _resume_hmac_message(domain, request_id.strip(), binding_code.strip(), actor_header, ts_raw)
    except ValueError:
        return None, "live_trial_worker_signature_invalid"

    expected = hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(sig_raw, expected):
        return None, "live_trial_worker_signature_invalid"
    return actor_header, None


def verify_trial_resume_worker_signature(
    *,
    env: Mapping[str, str] | None,
    headers: Mapping[str, str] | None,
    request_id: str,
    confirmation_code: str,
    actor: str,
    now: datetime | None = None,
    max_skew_seconds: int = TRIAL_RESUME_SIGNATURE_MAX_SKEW_SECONDS,
) -> tuple[str | None, str | None]:
    """F3: Verify Worker HMAC signature on POST /finlab/execution/resume-trial (binds actor)."""
    return verify_resume_worker_signature(
        domain=TRIAL_RESUME_SIGNATURE_DOMAIN,
        env=env,
        headers=headers,
        request_id=request_id,
        binding_code=confirmation_code,
        actor=actor,
        now=now,
        max_skew_seconds=max_skew_seconds,
    )


def verify_formal_resume_worker_signature(
    *,
    env: Mapping[str, str] | None,
    headers: Mapping[str, str] | None,
    request_id: str,
    approval_scope: str,
    approval_expires_at: str,
    gate_receipt_sha256: str,
    actor: str,
    now: datetime | None = None,
    max_skew_seconds: int = TRIAL_RESUME_SIGNATURE_MAX_SKEW_SECONDS,
) -> tuple[str | None, str | None]:
    """SA Ruling: Verify Worker HMAC signature on POST /finlab/execution/resume (binds actor + approval)."""
    binding = formal_resume_binding_code(approval_scope, approval_expires_at, gate_receipt_sha256)
    return verify_resume_worker_signature(
        domain=FORMAL_RESUME_SIGNATURE_DOMAIN,
        env=env,
        headers=headers,
        request_id=request_id,
        binding_code=binding,
        actor=actor,
        now=now,
        max_skew_seconds=max_skew_seconds,
    )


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


_UI_FIELD_LABELS: dict[str, str] = {
    "schema_version": "schema_version",
    "start_date": "start_date（開始日）",
    "end_date": "end_date（結束日）",
    "max_single_order_twd": "max_single_order_twd（單筆上限）",
    "max_cumulative_buy_twd": "max_cumulative_buy_twd（累計上限）",
    "max_concurrent_symbols": "max_concurrent_symbols（檔數上限）",
    "controller_release_sha": "controller_release_sha（controller 版本 SHA）",
    "gateway_release_sha": "gateway_release_sha（gateway 版本 SHA）",
    "wei_approval_text": "wei_approval_text（Wei 核准原文）",
    "wei_approved_at": "wei_approved_at（Wei 核准時間）",
}


def inspect_trial_authorization_status(
    env: Mapping[str, str] | None,
    *,
    loader: Callable[[], Any] | None = None,
    service: str | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Card #964 (W4): Safe, UI-facing inspection of trial authorization without exposing secrets or hashes.

    Returns which fields are missing/invalid when not ready, and only the 5 display fields
    (start_date, end_date, max_single_order_twd, max_cumulative_buy_twd, max_concurrent_symbols)
    when valid.
    """
    enabled = is_trial_enabled(env)
    missing: list[str] = []
    if not enabled:
        missing.append("LIVE_TRIAL_ENABLED")

    raw: Any = None
    read_reason: str | None = None
    try:
        raw = _read_raw_authorization(env, loader=loader)
    except TrialAuthorizationError as exc:
        read_reason = exc.reason
        if exc.reason == "trial_authorization_missing":
            missing.append("LIVE_TRIAL_AUTHORIZATION_JSON")
        else:
            missing.append("LIVE_TRIAL_AUTHORIZATION_JSON（格式無法解析）")

    if raw is not None:
        if not isinstance(raw, Mapping):
            read_reason = read_reason or "trial_authorization_not_object"
            missing.append("LIVE_TRIAL_AUTHORIZATION_JSON（必須為 JSON 物件）")
        else:
            for key in sorted(REQUIRED_KEYS):
                val = raw.get(key)
                if val is None or (isinstance(val, str) and not val.strip()):
                    missing.append(_UI_FIELD_LABELS.get(key, key))
            unknown = sorted(set(raw.keys()) - REQUIRED_KEYS)
            if unknown:
                missing.append(f"未知欄位:{','.join(unknown)}")

    if not enabled:
        return {
            "trial_enabled": False,
            "valid": False,
            "release_sha_match": False,
            "missing_fields": missing,
            "reason": "live_trial_disabled",
            "confirmation_code": None,
            "summary": None,
        }
    if read_reason is not None or missing:
        return {
            "trial_enabled": True,
            "valid": False,
            "release_sha_match": False,
            "missing_fields": missing,
            "reason": read_reason or "trial_authorization_keys_invalid",
            "confirmation_code": None,
            "summary": None,
        }

    current = now or datetime.now(timezone.utc)
    role = trial_service_role(env, service=service)
    try:
        auth, _ = load_trial_authorization(env, loader=loader, service=service, now=current)
    except TrialAuthorizationError as exc:
        field_hint = exc.reason
        for key, label in _UI_FIELD_LABELS.items():
            if key in exc.reason:
                field_hint = label
                break
        if exc.reason == "trial_release_sha_mismatch":
            field_hint = f"{role}_release_sha（與部署版本 SHA 不符）"
        elif exc.reason == "trial_authorization_wei_approved_at_future":
            field_hint = "wei_approved_at（不得晚於現在時間）"
        elif exc.reason == "trial_authorization_conflicts_with_formal_receipt":
            field_hint = "授權不可與正式 R4 收據相同"
        return {
            "trial_enabled": True,
            "valid": False,
            "release_sha_match": False,
            "missing_fields": [field_hint],
            "reason": exc.reason,
            "confirmation_code": None,
            "summary": None,
        }

    window_err = check_trial_window(auth, now=current, side="buy")
    if window_err is not None:
        label = (
            f"尚未到開始日（{auth['start_date']}）"
            if window_err == "trial_authorization_not_started"
            else f"授權已到期（{auth['end_date']}）"
        )
        return {
            "trial_enabled": True,
            "valid": False,
            "release_sha_match": True,
            "missing_fields": [label],
            "reason": window_err,
            "confirmation_code": None,
            "summary": None,
        }

    return {
        "trial_enabled": True,
        "valid": True,
        "release_sha_match": True,
        "missing_fields": [],
        "reason": None,
        "confirmation_code": trial_authorization_confirmation_code(auth),
        "summary": {
            "start_date": auth["start_date"],
            "end_date": auth["end_date"],
            "max_single_order_twd": auth["max_single_order_twd"],
            "max_cumulative_buy_twd": auth["max_cumulative_buy_twd"],
            "max_concurrent_symbols": auth["max_concurrent_symbols"],
        },
    }
