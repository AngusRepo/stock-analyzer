"""Card #987: Execution gateway broker-fill auto-backfill adapter, single-owner
field converter, fail-closed startup check helpers, and sensitive-data sanitizer.

Design invariants:
- Single centralized converter (`convert_broker_fill_records`) owns ALL broker
  fill-record field extraction and normalization. On 1/11 after M1-c verifies
  live Shioaji fields, ONLY this function needs adjustment.
- Strict fail-closed parsing: missing, malformed, ambiguous, or unrecognized
  fields return `status="unreadable"` (`ok=False`) — NEVER guesses and NEVER
  fabricates 0 shares.
- Read-only / backfill-only: adapters ONLY query broker deals, intraday trades,
  positions, and emit sanitized alerts. NEVER places orders and NEVER touches
  trial control.
- Zero leakage: strips/redacts account IDs, broker IDs, person IDs, API keys,
  secrets, webhook URLs, bearer tokens, and DB connection strings/DSNs from all
  logs, alerts, and receipts.
"""

from __future__ import annotations

import enum
import inspect
import json
import logging
import math
import os
import re
from datetime import date, datetime, time as dt_time, timezone
from typing import Any, Callable, Iterable, Mapping
from zoneinfo import ZoneInfo

from services.live_intake_alerts import dispatch_intake_warnings, reason_zh_label


logger = logging.getLogger(__name__)

TW = ZoneInfo("Asia/Taipei")

REQUIRED_AUTO_BACKFILL_HOOKS: tuple[str, ...] = (
    "fill_history_query",
    "intraday_trades_query",
    "holdings_query",
    "alert_callback",
)

_SENSITIVE_ENV_KEYS: tuple[str, ...] = (
    "SHIOAJI_API_KEY",
    "SHIOAJI_SECRET_KEY",
    "SHIOAJI_API_SECRET",
    "SHIOAJI_CERT_PERSON_ID",
    "SHIOAJI_CERT_PASSWORD",
    "SHIOAJI_ACCOUNT_ID",
    "SHIOAJI_BROKER_ID",
    "EXECUTION_GATEWAY_SERVICE_TOKEN",
    "LIVE_EXECUTION_HMAC_SECRET",
    "CF_API_TOKEN",
    "DISCORD_WEBHOOK_URL",
    "DATABASE_URL",
    "CLOUDSQL_PG_DSN",
    "CLOUDSQL_TEST_PG_DSN",
    "ML_CONTROLLER_SECRET",
)

_DSN_RE = re.compile(
    r"(?:postgres(?:ql)?|mysql|mariadb|redis|rediss|mongodb(?:\+srv)?|amqp|amqps|sqlite)://[^\s'\"<>]+",
    re.IGNORECASE,
)
_DISCORD_WEBHOOK_RE = re.compile(
    r"https?://[^\s'\"<>]*discord(?:app)?\.com/api/webhooks/[^\s'\"<>]+",
    re.IGNORECASE,
)
_AUTH_URL_RE = re.compile(r"https?://[^/\s:@]+:[^/\s@]+@[^\s'\"<>]+", re.IGNORECASE)
_BEARER_RE = re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{6,}", re.IGNORECASE)
# Single-owner sensitive field definitions shared by BOTH text redaction (`_KV_SECRET_RE`)
# and persisted `broker_execution_events.payload_json` sanitization (`sanitize_broker_event_payload_for_storage`).
# NOTE: `account_scope` is intentionally NOT listed here — it is a logical ledger/idempotency
# scope marker (used by `_matches_saved` / `supersedes` checks), NOT a brokerage account number.
_MASK_LAST3_PII_FIELDS: frozenset[str] = frozenset({
    "account_id",
})
_DROP_PII_AND_SECRET_FIELDS: frozenset[str] = frozenset({
    "person_id",
    "username",
    "broker_id",
    "web_id",
    "api_key",
    "secret_key",
    "api_secret",
    "password",
    "cert_password",
    "webhook_url",
    "token",
    "dsn",
    "connection_string",
})
_KV_SECRET_RE = re.compile(
    r"(?i)\b("
    + "|".join(sorted(_MASK_LAST3_PII_FIELDS | _DROP_PII_AND_SECRET_FIELDS))
    # Also `person_id='..'` (shioaji Account repr) and `"person_id": ".."` (JSON, escaped or not).
    + r")(\\*['\"]?\s*[=:]\s*)(\\*'[^'\\]*\\*'|\\*\"[^\"\\]*\\*\"|[^\s,;'\"}\])]+)"
)


def _field_key(name: str) -> str:
    """Spelling-insensitive field key: person_id, Person-ID and personId are the same field."""
    return re.sub(r"[^a-z0-9]", "", name.lower())


_MASK_KEYS = frozenset(map(_field_key, _MASK_LAST3_PII_FIELDS))
_DROP_KEYS = frozenset(map(_field_key, _DROP_PII_AND_SECRET_FIELDS))
PAYLOAD_OMITTED_DETAIL = "payload 已略過"
_MAX_SANITIZE_DEPTH = 16

_SAFE_ALERT_KEYS: frozenset[str] = frozenset({
    "event",
    "reason",
    "zh_label",
    "symbol",
    "shares",
    "leg_id",
    "broker_order_id",
    "trade_date",
    "error_type",
    "detail",
    "missing_hooks",
    "order_id",
    "paper_order_ref",
})

_VALID_SYMBOL_RE = re.compile(r"^[0-9A-Z]{4,6}$")
_VALID_ORDER_LOTS: frozenset[str] = frozenset({"Common", "Fixing", "Odd", "IntradayOdd"})
_IGNORED_ORDER_STATES: frozenset[str] = frozenset({
    "stockorder",
    "sorder",
    "orderstate.stockorder",
    "futuresorder",
    "forder",
    "orderstate.futuresorder",
    "intlorder",
    "iorder",
    "orderstate.intlorder",
})
_STOCK_DEAL_STATES: frozenset[str] = frozenset({
    "stockdeal",
    "sdeal",
    "orderstate.stockdeal",
})
_NON_EQUITY_DEAL_STATES: frozenset[str] = frozenset({
    "futuresdeal",
    "fdeal",
    "orderstate.futuresdeal",
    "intldeal",
    "ideal",
    "orderstate.intldeal",
})
_MIN_UNIX_EPOCH_SECONDS = 1_000_000_000.0  # 2001-09-09 UTC
_MAX_UNIX_EPOCH_SECONDS = 4_102_444_800.0  # 2100-01-01 UTC


class BrokerFillConversionError(ValueError):
    """Raised when broker fill records cannot be converted safely (fail-closed)."""

    def __init__(self, reason: str, *, errors: list[dict[str, Any]] | None = None) -> None:
        clean = sanitize_sensitive_text(str(reason or "broker_fill_conversion_unreadable"))
        super().__init__(clean)
        self.reason = clean
        self.errors = list(errors or [])


class AutoBackfillReadinessError(RuntimeError):
    """Raised when auto-backfill is enabled but startup/hook readiness fails closed."""

    def __init__(self, reason: str, *, missing_hooks: Iterable[str] = ()) -> None:
        clean = sanitize_sensitive_text(str(reason or "auto_backfill_startup_hook_missing"))
        super().__init__(clean)
        self.reason = clean
        self.missing_hooks = list(missing_hooks)


def sanitize_sensitive_text(
    text: Any,
    *,
    env: Mapping[str, str] | None = None,
    extra_secrets: Iterable[str] = (),
) -> str:
    """Redact account IDs, credentials, webhook URLs, bearer tokens, and DSNs from text."""
    result = str(text if text is not None else "")
    if not result:
        return ""
    values = env if env is not None else os.environ
    secrets: list[str] = []
    for key in _SENSITIVE_ENV_KEYS:
        val = str(values.get(key) or "").strip()
        if len(val) >= 3:
            secrets.append(val)
    for raw in extra_secrets:
        val = str(raw or "").strip()
        if len(val) >= 3:
            secrets.append(val)
    # Replace longest secret values first so substrings don't partially leak.
    for secret in sorted(set(secrets), key=len, reverse=True):
        result = result.replace(secret, "[REDACTED]")
    result = _DSN_RE.sub("[REDACTED_DSN]", result)
    result = _DISCORD_WEBHOOK_RE.sub("[REDACTED_WEBHOOK]", result)
    result = _AUTH_URL_RE.sub("[REDACTED_URL]", result)
    result = _BEARER_RE.sub("Bearer [REDACTED]", result)
    return redact_labeled_text(result)


def redact_labeled_text(text: str) -> str:
    """Redact `<sensitive field>=value` / `"<sensitive field>": "value"` inside free text."""
    return _KV_SECRET_RE.sub(lambda m: f"{m.group(1)}{m.group(2)}[REDACTED]", text)


def sanitize_alert_record(
    record: Mapping[str, Any],
    *,
    env: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Allowlist and redact gateway alert fields — zero account IDs, credentials, or DSNs."""
    out: dict[str, Any] = {}
    for key in _SAFE_ALERT_KEYS:
        if key not in record:
            continue
        val = record[key]
        if val is None:
            out[key] = None
        elif key == "shares":
            if not isinstance(val, bool) and isinstance(val, int) and val >= 0:
                out[key] = val
        elif key == "missing_hooks":
            if isinstance(val, (list, tuple, set)):
                out[key] = [
                    sanitize_sensitive_text(str(item), env=env)[:64]
                    for item in val
                    if str(item or "").strip()
                ]
        elif isinstance(val, str):
            out[key] = sanitize_sensitive_text(val, env=env)[:240]
        else:
            out[key] = sanitize_sensitive_text(str(val), env=env)[:240]
    if "reason" in out and out["reason"] and not out.get("zh_label"):
        out["zh_label"] = reason_zh_label(str(out["reason"]))
    return out


def is_mapping_like(value: Any) -> bool:
    """Return True for `Mapping` instances and dict-like objects (such as shioaji 1.7.7
    `OrderEventDict`) that expose callable `.get()` and `.keys()` without registering
    as `collections.abc.Mapping` or exposing attribute access."""
    if isinstance(value, Mapping):
        return True
    return (
        not isinstance(value, type)
        and callable(getattr(value, "get", None))
        and callable(getattr(value, "keys", None))
    )


def mapping_like_to_dict(value: Any, *, _depth: int = 0) -> dict[str, Any]:
    """Copy a `Mapping` or `.get()`/`.keys()` dict-like object into a plain `dict`,
    recursively normalizing nested mapping-like values and lists/tuples without mutating input."""

    def _convert(item: Any, depth: int) -> Any:
        if depth >= _MAX_SANITIZE_DEPTH:
            return item
        if is_mapping_like(item):
            return mapping_like_to_dict(item, _depth=depth + 1)
        if isinstance(item, list):
            return [_convert(elem, depth + 1) for elem in item]
        if isinstance(item, tuple):
            return [_convert(elem, depth + 1) for elem in item]
        return item

    if isinstance(value, Mapping):
        if _depth >= _MAX_SANITIZE_DEPTH:
            return dict(value)
        return {k: _convert(v, _depth) for k, v in value.items()}
    out: dict[str, Any] = {}
    for k in value.keys():
        out[k] = _convert(value.get(k), _depth)
    return out


def omitted_broker_event_payload(event_type: Any = None) -> dict[str, Any]:
    """Structured omission marker used when a broker event payload cannot be parsed/serialized safely."""
    ev = str(event_type or "").strip() or "unknown"
    return {
        "event_type": ev,
        "payload_omitted": True,
        "detail": PAYLOAD_OMITTED_DETAIL,
    }


def _mask_account_id_last3(value: Any) -> Any:
    """Keep ONLY the last 3 characters of an account ID, masking the prefix with '*'.

    Short values (<= 3 chars) are masked completely so no full account ID leaks.
    Idempotent on already-masked values (e.g. '****543', '***').
    """
    if value is None:
        return None
    if isinstance(value, bool) or isinstance(value, (dict, list, tuple, set)) or is_mapping_like(value):
        return "***"
    text = str(value).strip()
    if not text:
        return ""
    if len(text) <= 3:
        return "*" * len(text)
    return ("*" * (len(text) - 3)) + text[-3:]


def _sanitize_payload_value(value: Any, *, depth: int, seen: set[int], redact_text: bool = False) -> Any:
    # Enum before str/int: a shioaji enum passes isinstance(x, str) but json.dumps refuses it.
    if isinstance(value, enum.Enum):
        if depth >= _MAX_SANITIZE_DEPTH:
            return omitted_broker_event_payload(type(value).__name__)
        return _sanitize_payload_value(value.value, depth=depth + 1, seen=seen, redact_text=redact_text)
    if value is None or type(value) is bool or type(value) is int:
        return value
    if isinstance(value, str):
        text = str.__str__(value)
        return redact_labeled_text(text) if redact_text else text
    if isinstance(value, int):
        return int.__int__(value)
    if isinstance(value, float):
        number = float.__float__(value)
        return number if math.isfinite(number) else None
    if isinstance(value, (datetime, date, dt_time)):
        return value.isoformat()
    if hasattr(value, "as_tuple"):
        try:
            num = float(value)
            return num if math.isfinite(num) else None
        except (TypeError, ValueError):
            return omitted_broker_event_payload(type(value).__name__)

    if depth >= _MAX_SANITIZE_DEPTH:
        return omitted_broker_event_payload(type(value).__name__)

    obj_id = id(value)
    if obj_id in seen:
        return omitted_broker_event_payload(type(value).__name__)

    if isinstance(value, (list, tuple)):
        next_seen = seen | {obj_id}
        return [
            _sanitize_payload_value(item, depth=depth + 1, seen=next_seen, redact_text=redact_text) for item in value
        ]

    if is_mapping_like(value):
        next_seen = seen | {obj_id}
        try:
            return _sanitize_payload_mapping(value, depth=depth + 1, seen=next_seen, redact_text=redact_text)
        except Exception:
            return omitted_broker_event_payload(type(value).__name__)

    for method_name in ("model_dump", "dict"):
        dumper = getattr(value, method_name, None)
        if callable(dumper):
            try:
                dumped = dumper()
            except Exception:
                dumped = None
            if is_mapping_like(dumped):
                next_seen = seen | {obj_id}
                return _sanitize_payload_mapping(dumped, depth=depth + 1, seen=next_seen, redact_text=redact_text)

    # Unparseable / opaque object: NEVER fall back to str(value) or repr(value).
    return omitted_broker_event_payload(type(value).__name__)


def _sanitize_payload_mapping(
    mapping: Any, *, depth: int, seen: set[int], redact_text: bool = False
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if isinstance(mapping, Mapping):
        items = list(mapping.items())
    else:
        items = [(k, mapping.get(k)) for k in mapping.keys()]
    for raw_key, raw_val in items:
        key = str(raw_key)
        key_norm = _field_key(key)
        if key_norm in _DROP_KEYS:
            continue
        if key_norm in _MASK_KEYS:
            out[key] = _mask_account_id_last3(raw_val)
            continue
        try:
            out[key] = _sanitize_payload_value(raw_val, depth=depth, seen=seen, redact_text=redact_text)
        except Exception:
            # One unreadable value must not take the order id, shares and price down with it.
            out[key] = omitted_broker_event_payload(type(raw_val).__name__)
    return out


def sanitize_broker_event_payload_for_storage(
    payload: Any,
    *,
    event_type: str | None = None,
    redact_text: bool = False,
) -> dict[str, Any]:
    """Return a PII-sanitized copy of a broker event payload before persisting `payload_json`.

    - NEVER mutates the caller's in-memory dict/object.
    - Recursively traverses nested `dict`, `list`, `tuple`, and `OrderEventDict`-style
      mapping-like objects (`.get()`/`.keys()`).
    - Removes all `_DROP_PII_AND_SECRET_FIELDS` (`person_id`, `username`, `broker_id`, `web_id`, etc.).
    - Masks `_MASK_LAST3_PII_FIELDS` (`account_id`) to keep ONLY the last 3 characters (`****543`).
    - `redact_text=True` (broker events) also redacts labeled PII inside free text such as
      `error` / `op_msg`; operator records keep their text verbatim because replays compare it.
    - Preserves `account_scope` and all trading/audit fields verbatim.
    - Fail-closed: if `payload` cannot be structured or raises, returns
      `{"event_type": ..., "payload_omitted": True, "detail": "payload 已略過"}` with zero raw text.
    """
    ev_label = str(event_type or "").strip() or type(payload).__name__
    try:
        if is_mapping_like(payload):
            return _sanitize_payload_mapping(payload, depth=0, seen={id(payload)}, redact_text=redact_text)
        for method_name in ("model_dump", "dict"):
            dumper = getattr(payload, method_name, None)
            if callable(dumper):
                dumped = dumper()
                if is_mapping_like(dumped):
                    return _sanitize_payload_mapping(
                        dumped, depth=0, seen={id(payload), id(dumped)}, redact_text=redact_text
                    )
        return omitted_broker_event_payload(ev_label)
    except Exception:
        return omitted_broker_event_payload(ev_label)


def serialize_broker_event_payload_json(
    payload: Any,
    *,
    event_type: str | None = None,
    allow_nan: bool = True,
    redact_text: bool = False,
) -> str:
    """Sanitize and serialize a broker event payload to canonical JSON for `broker_execution_events.payload_json`."""
    ev_label = str(event_type or "").strip() or type(payload).__name__
    sanitized = sanitize_broker_event_payload_for_storage(payload, event_type=ev_label, redact_text=redact_text)
    try:
        return json.dumps(
            sanitized,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=allow_nan,
        )
    except Exception:
        return json.dumps(
            omitted_broker_event_payload(ev_label),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )


def _field(value: Any, name: str, default: Any = None) -> Any:
    # shioaji 1.7.7 `OrderEventDict` has get()/keys() but is not a registered Mapping and exposes no attributes.
    if is_mapping_like(value):
        return value.get(name, default)
    return getattr(value, name, default)


def _has_field(value: Any, name: str) -> bool:
    return _field(value, name) is not None


def _enum_text(value: Any) -> str:
    if value is None:
        return ""
    return str(getattr(value, "value", value) or "").strip()


def _strict_positive_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value if value > 0 else None
    if isinstance(value, float):
        if math.isfinite(value) and value > 0 and value.is_integer():
            return int(value)
        return None
    # Support Decimal without importing at top level if unneeded, or exact numeric strings?
    # Fail closed on non-numeric strings; accept Decimal exact integers (Shioaji types).
    if hasattr(value, "as_tuple"):
        try:
            as_float = float(value)
        except (TypeError, ValueError):
            return None
        if math.isfinite(as_float) and as_float > 0 and as_float.is_integer():
            return int(as_float)
    return None


def _strict_positive_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if not isinstance(value, (int, float)) and not hasattr(value, "as_tuple"):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num) or num <= 0:
        return None
    return num


def _strict_non_neg_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    if not isinstance(value, (int, float)) and not hasattr(value, "as_tuple"):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num) or num < 0:
        return None
    return num


def _normalize_side(raw: Any) -> str | None:
    text = _enum_text(raw).lower()
    if text in {"buy", "b"}:
        return "buy"
    if text in {"sell", "s"}:
        return "sell"
    return None


def _normalize_filled_at(raw: Any) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            return None
        return raw.astimezone(timezone.utc).isoformat()
    if isinstance(raw, (int, float)):
        num = float(raw)
        if not math.isfinite(num) or not (_MIN_UNIX_EPOCH_SECONDS <= num <= _MAX_UNIX_EPOCH_SECONDS):
            return None
        return datetime.fromtimestamp(num, tz=timezone.utc).isoformat()
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            return None
        return parsed.astimezone(timezone.utc).isoformat()
    return None


def _state_name(state: Any) -> str:
    name = getattr(state, "name", None)
    if isinstance(name, str) and name.strip():
        return name.strip().lower()
    val = getattr(state, "value", state)
    return str(val or "").strip().lower()


def convert_broker_fill_records(
    raw_records: Any,
    *,
    expected_account_id: str | None = None,
    broker_order_ids: Iterable[str] | None = None,
) -> dict[str, Any]:
    """Single centralized broker fill-record converter (Card #987 Req 2).

    On 1/11 after M1-c verifies real Shioaji response fields, ONLY this function
    needs adjustment.

    Accepts Shioaji `order_deal_records()` output (`list[tuple[OrderState, StockDealEvent]]`)
    or a sequence of deal dicts/objects, and returns:
      {
        "ok": bool,
        "status": "ok" | "not_found" | "unreadable",
        "reason": str | None,
        "fills": list[dict[str, Any]],
        "unreadable_count": int,
        "errors": list[dict[str, Any]],
      }

    Fail-closed contract:
    - Required fields: `broker_order_id`, `symbol`, `side`, `filled_shares` (>0 int),
      `fill_price` (>0 float), `filled_at` (valid tz-aware timestamp or epoch seconds),
      and `fill_seq` (non-empty fill-level sequence; NEVER guesses from order-level
      `seqno`/`ordno`).
    - When `quantity` is present (Shioaji raw deal), `order_lot` MUST be in
      `{"Common", "Fixing", "Odd", "IntradayOdd"}`. Unrecognized or missing lot type
      fails closed — NEVER guesses board vs odd lot and NEVER fabricates 0 shares.
    - Output NEVER contains account IDs, broker IDs, person IDs, web IDs, or secrets.
    """
    if raw_records is None or isinstance(raw_records, (str, bytes, Mapping)):
        return {
            "ok": False,
            "status": "unreadable",
            "reason": "broker_fill_records_invalid",
            "fills": [],
            "unreadable_count": 1,
            "errors": [{"index": 0, "reason": "broker_fill_records_invalid"}],
        }
    try:
        items = list(raw_records)
    except TypeError:
        return {
            "ok": False,
            "status": "unreadable",
            "reason": "broker_fill_records_not_iterable",
            "fills": [],
            "unreadable_count": 1,
            "errors": [{"index": 0, "reason": "broker_fill_records_not_iterable"}],
        }

    filter_ids: set[str] | None = None
    if broker_order_ids is not None:
        filter_ids = {str(x).strip() for x in broker_order_ids if str(x or "").strip()}
    expected_acc = str(expected_account_id or "").strip()

    fills: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []

    for idx, entry in enumerate(items):
        # Unwrap Shioaji `(OrderState, OrderEvent)` tuples cleanly.
        record = entry
        if isinstance(entry, tuple):
            if len(entry) != 2:
                errors.append({"index": idx, "reason": "broker_fill_tuple_malformed"})
                continue
            state_obj, event_obj = entry
            state_str = _state_name(state_obj)
            if state_str in _IGNORED_ORDER_STATES:
                continue
            if state_str in _NON_EQUITY_DEAL_STATES:
                raw_boid = str(
                    _field(event_obj, "trade_id")
                    or _field(event_obj, "broker_order_id")
                    or _field(event_obj, "order_id")
                    or ""
                ).strip()
                if filter_ids is None or raw_boid in filter_ids:
                    errors.append({"index": idx, "reason": "broker_fill_non_equity_state"})
                continue
            if state_str not in _STOCK_DEAL_STATES:
                errors.append({"index": idx, "reason": "broker_fill_state_unrecognized"})
                continue
            record = event_obj

        if record is None or isinstance(record, (str, bytes, int, float, bool, list, tuple)):
            errors.append({"index": idx, "reason": "broker_fill_record_malformed"})
            continue

        # 1. broker_order_id (required)
        boid_raw = (
            _field(record, "trade_id")
            if _has_field(record, "trade_id")
            else (
                _field(record, "broker_order_id")
                if _has_field(record, "broker_order_id")
                else _field(record, "order_id")
            )
        )
        if isinstance(boid_raw, bool) or not isinstance(boid_raw, str):
            errors.append({"index": idx, "reason": "broker_fill_field_missing:broker_order_id"})
            continue
        broker_order_id = boid_raw.strip()
        if not broker_order_id or len(broker_order_id) > 128:
            errors.append({"index": idx, "reason": "broker_fill_field_missing:broker_order_id"})
            continue

        # Skip unrelated orders cleanly when caller asked for specific broker_order_ids.
        if filter_ids is not None and broker_order_id not in filter_ids:
            continue

        # 2. Optional account_id cross-check (never leaked in output or errors!).
        rec_acc = str(_field(record, "account_id") or "").strip()
        if expected_acc and rec_acc and rec_acc != expected_acc:
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_account_mismatch",
            })
            continue

        # 3. symbol (required, strict TW equity code)
        sym_raw = _field(record, "code") if _has_field(record, "code") else _field(record, "symbol")
        if isinstance(sym_raw, bool) or not isinstance(sym_raw, str):
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_invalid:symbol",
            })
            continue
        symbol = sym_raw.strip().upper()
        if not _VALID_SYMBOL_RE.fullmatch(symbol):
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_invalid:symbol",
            })
            continue

        # 4. side (required, strict buy/sell)
        side_raw = _field(record, "action") if _has_field(record, "action") else _field(record, "side")
        side = _normalize_side(side_raw)
        if side is None:
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_invalid:side",
            })
            continue

        # 5. filled_shares (strict positive int; never guess lot multiplier, never 0!)
        has_quantity = _has_field(record, "quantity")
        has_filled_shares = _has_field(record, "filled_shares") or _has_field(record, "shares")
        has_order_lot = _has_field(record, "order_lot")
        lot_text = _enum_text(_field(record, "order_lot")) if has_order_lot else ""
        filled_shares: int | None = None

        if has_quantity:
            if not lot_text or lot_text not in _VALID_ORDER_LOTS:
                errors.append({
                    "index": idx,
                    "broker_order_id": broker_order_id,
                    "reason": "broker_fill_lot_type_unrecognized",
                })
                continue
            qty_int = _strict_positive_int(_field(record, "quantity"))
            if qty_int is None:
                errors.append({
                    "index": idx,
                    "broker_order_id": broker_order_id,
                    "reason": "broker_fill_field_invalid:filled_shares",
                })
                continue
            multiplier = 1 if "Odd" in lot_text else 1000
            computed = qty_int * multiplier
            if has_filled_shares:
                explicit_raw = (
                    _field(record, "filled_shares")
                    if _has_field(record, "filled_shares")
                    else _field(record, "shares")
                )
                explicit_int = _strict_positive_int(explicit_raw)
                if explicit_int is None or explicit_int != computed:
                    errors.append({
                        "index": idx,
                        "broker_order_id": broker_order_id,
                        "reason": "broker_fill_shares_ambiguous",
                    })
                    continue
            filled_shares = computed
        elif has_filled_shares:
            if has_order_lot and lot_text not in _VALID_ORDER_LOTS:
                errors.append({
                    "index": idx,
                    "broker_order_id": broker_order_id,
                    "reason": "broker_fill_lot_type_unrecognized",
                })
                continue
            explicit_raw = (
                _field(record, "filled_shares")
                if _has_field(record, "filled_shares")
                else _field(record, "shares")
            )
            filled_shares = _strict_positive_int(explicit_raw)
            if filled_shares is None:
                errors.append({
                    "index": idx,
                    "broker_order_id": broker_order_id,
                    "reason": "broker_fill_field_invalid:filled_shares",
                })
                continue
        else:
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_missing:filled_shares",
            })
            continue

        # 6. fill_price (strict finite positive float)
        price_raw = _field(record, "price") if _has_field(record, "price") else _field(record, "fill_price")
        fill_price = _strict_positive_float(price_raw)
        if fill_price is None:
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_invalid:fill_price",
            })
            continue

        # 7. filled_at (valid timestamp: epoch seconds or tz-aware ISO/datetime)
        ts_raw: Any = None
        for ts_key in ("filled_at", "ts", "deal_time", "datetime", "event_time"):
            if _has_field(record, ts_key):
                ts_raw = _field(record, ts_key)
                break
        filled_at = _normalize_filled_at(ts_raw)
        if filled_at is None:
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_invalid:filled_at",
            })
            continue

        # 8. fill_seq (required non-empty fill-level sequence; NEVER guesses from order seqno/ordno!)
        seq_raw: Any = None
        for seq_key in ("fill_seq", "exchange_seq", "exchange_seqno", "trade_seqno", "seq", "deal_seq"):
            if _has_field(record, seq_key):
                seq_raw = _field(record, seq_key)
                break
        if isinstance(seq_raw, bool) or not isinstance(seq_raw, str):
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_missing:fill_seq",
            })
            continue
        fill_seq = seq_raw.strip()
        if not fill_seq or len(fill_seq) > 128:
            errors.append({
                "index": idx,
                "broker_order_id": broker_order_id,
                "reason": "broker_fill_field_missing:fill_seq",
            })
            continue

        # 9. Optional exact fee / tax (strictly validated when present)
        fee_twd: float | None = None
        if _has_field(record, "fee_twd") or _has_field(record, "fee"):
            raw_fee = _field(record, "fee_twd") if _has_field(record, "fee_twd") else _field(record, "fee")
            fee_twd = _strict_non_neg_float(raw_fee)
            if fee_twd is None:
                errors.append({
                    "index": idx,
                    "broker_order_id": broker_order_id,
                    "reason": "broker_fill_field_invalid:fee_twd",
                })
                continue

        tax_twd: float | None = None
        if _has_field(record, "tax_twd") or _has_field(record, "tax"):
            raw_tax = _field(record, "tax_twd") if _has_field(record, "tax_twd") else _field(record, "tax")
            tax_twd = _strict_non_neg_float(raw_tax)
            if tax_twd is None:
                errors.append({
                    "index": idx,
                    "broker_order_id": broker_order_id,
                    "reason": "broker_fill_field_invalid:tax_twd",
                })
                continue

        normalized: dict[str, Any] = {
            "broker_order_id": broker_order_id,
            "symbol": symbol,
            "side": side,
            "filled_shares": filled_shares,
            "price": fill_price,
            "fill_price": fill_price,
            "filled_at": filled_at,
            "fill_seq": fill_seq,
        }
        if fee_twd is not None:
            normalized["fee_twd"] = fee_twd
        if tax_twd is not None:
            normalized["tax_twd"] = tax_twd
        fills.append(normalized)

    if errors:
        return {
            "ok": False,
            "status": "unreadable",
            "reason": str(errors[0]["reason"]),
            "fills": [],
            "unreadable_count": len(errors),
            "errors": errors,
        }
    if not fills:
        return {
            "ok": True,
            "status": "not_found",
            "reason": None,
            "fills": [],
            "unreadable_count": 0,
            "errors": [],
        }
    return {
        "ok": True,
        "status": "ok",
        "reason": None,
        "fills": fills,
        "unreadable_count": 0,
        "errors": [],
    }


def _call_with_supported_kwargs(fn: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return fn(*args, **kwargs)
    params = sig.parameters
    if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return fn(*args, **kwargs)
    supported = {k: v for k, v in kwargs.items() if k in params}
    positional = [
        p for p in params.values()
        if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    ]
    has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params.values())
    if not has_varargs and len(args) > len(positional):
        args = args[:len(positional)]
    return fn(*args, **supported)


def build_shioaji_fill_history_query(
    account_getter: Callable[[], Any],
    *,
    env: Mapping[str, str] | None = None,
    timeout_ms: int = 10_000,
) -> Callable[..., list[dict[str, Any]]]:
    """Hook #1: Read-only broker fill-history query wired to Shioaji `order_deal_records`.

    All raw records flow through the single centralized `convert_broker_fill_records`.
    NEVER places orders.
    """
    values = env if env is not None else os.environ

    def query_broker_fills(
        *,
        broker_order_ids: list[str],
        trade_date: Any = None,
    ) -> list[dict[str, Any]]:
        _ = trade_date
        account = account_getter()
        if account is None:
            raise RuntimeError("execution_gateway_not_started")
        api = getattr(account, "api", None)
        reader = getattr(api, "order_deal_records", None)
        if not callable(reader):
            raise RuntimeError("broker_fill_history_api_unavailable")
        stock_account = getattr(api, "stock_account", None)
        raw_records = _call_with_supported_kwargs(reader, stock_account, timeout=timeout_ms)
        expected_acc = str(values.get("SHIOAJI_ACCOUNT_ID") or "").strip() or None
        converted = convert_broker_fill_records(
            raw_records,
            expected_account_id=expected_acc,
            broker_order_ids=broker_order_ids,
        )
        if not converted["ok"]:
            raise BrokerFillConversionError(
                str(converted.get("reason") or "broker_fill_conversion_unreadable"),
                errors=list(converted.get("errors") or []),
            )
        return list(converted["fills"])

    return query_broker_fills


def build_shioaji_intraday_trades_query(
    *,
    timeout_ms: int = 2_000,
) -> Callable[[Any], list[Any]]:
    """Hook #2: Read-only intraday order/fill query (`update_status` + `list_trades`)."""

    def query_intraday_trades(account: Any) -> list[Any]:
        if account is None:
            raise RuntimeError("execution_gateway_not_started")
        api = getattr(account, "api", None)
        update_status = getattr(api, "update_status", None)
        list_trades = getattr(api, "list_trades", None)
        if not callable(update_status) or not callable(list_trades):
            raise RuntimeError("broker_intraday_trades_api_unavailable")
        stock_account = getattr(api, "stock_account", None)
        _call_with_supported_kwargs(update_status, stock_account, timeout=timeout_ms)
        raw_trades = list_trades()
        if raw_trades is None:
            raise RuntimeError("broker_intraday_trades_empty_none")
        return list(raw_trades)

    return query_intraday_trades


def build_shioaji_holdings_query() -> Callable[[Any], dict[str, int]]:
    """Hook #3: Read-only broker holdings query (`list_positions` in Share unit)."""

    def query_holdings(account: Any) -> dict[str, int]:
        if account is None:
            raise RuntimeError("execution_gateway_not_started")
        api = getattr(account, "api", None)
        list_positions = getattr(api, "list_positions", None)
        if not callable(list_positions):
            raise RuntimeError("broker_positions_unavailable")
        stock_account = getattr(api, "stock_account", None)
        try:
            import shioaji as sj

            share_unit = sj.Unit.Share
        except Exception as exc:
            # The broker default unit is board lots: 1 would be read as 1 share. Never guess.
            raise RuntimeError("broker_positions_share_unit_unavailable") from exc
        raw_positions = _call_with_supported_kwargs(list_positions, stock_account, unit=share_unit)
        if raw_positions is None:
            raise RuntimeError("broker_positions_empty_none")
        totals: dict[str, int] = {}
        for pos in raw_positions:
            code = str(
                _field(pos, "code", "")
                or _field(pos, "symbol", "")
                or _field(pos, "stock_id", "")
            ).strip().upper()
            raw_qty = _field(pos, "shares", None)
            if raw_qty is None:
                raw_qty = _field(pos, "quantity", None)
            if not code or raw_qty is None or isinstance(raw_qty, bool):
                raise ValueError("broker_positions_malformed")
            qty_f = float(raw_qty)
            if not math.isfinite(qty_f) or qty_f < 0 or not qty_f.is_integer():
                raise ValueError("broker_positions_malformed")
            qty = int(qty_f)
            if qty > 0:
                totals[code] = totals.get(code, 0) + qty
        return totals

    return query_holdings


def build_gateway_alert_sender(
    *,
    env: Mapping[str, str] | None = None,
    discord_sender: Callable[[dict[str, Any]], Any] | None = None,
    ops_log_writer: Callable[[str, str, str, Mapping[str, Any]], Any] | None = None,
    repository: Any | None = None,
    now: Callable[[], datetime] | None = None,
) -> Callable[[Mapping[str, Any]], dict[str, int]]:
    """Hook #4: Sanitized alert sender reusing `live_intake_alerts` (zero secrets/account IDs)."""
    values = env if env is not None else os.environ
    clock = now or (lambda: datetime.now(timezone.utc))

    def emit_alert(record: Mapping[str, Any]) -> dict[str, int]:
        sanitized = sanitize_alert_record(record, env=values)
        current = clock()
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        today = str(sanitized.get("trade_date") or "").strip()[:10] or current.astimezone(TW).date().isoformat()
        warning_payload: dict[str, Any] = {
            "event": sanitized.get("event") or "execution_gateway_alert",
            "reason": sanitized.get("reason") or "execution_gateway_alert",
            "symbol": sanitized.get("symbol"),
            "shares": sanitized.get("shares"),
            "order_id": sanitized.get("broker_order_id") or sanitized.get("leg_id") or sanitized.get("order_id"),
        }
        try:
            return dispatch_intake_warnings(
                [warning_payload],
                today=today,
                now=current,
                repository=repository,
                env=values,
                discord_sender=discord_sender,
                ops_log_writer=ops_log_writer,
            )
        except Exception as exc:
            logger.error(
                "[ExecutionGateway] sanitized alert dispatch failed: %s",
                sanitize_sensitive_text(f"{exc.__class__.__name__}", env=values),
            )
            return {"discord_sent": 0, "ops_logged": 0, "deduped": 0}

    # Read by the startup check: a sender with nowhere to send is not wired.
    emit_alert.delivery_configured = lambda: (  # type: ignore[attr-defined]
        discord_sender is not None or bool(str(values.get("DISCORD_WEBHOOK_URL") or "").strip())
    )
    return emit_alert
