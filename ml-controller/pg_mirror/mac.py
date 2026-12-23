"""HMAC-SHA256 signing and verification for Cloud SQL Stage 1 pg_mirror.

Single owner: Card #787 (S1-3). Shared by S1-4 (outbox/catchup) and S1-5 (parity).

Contracts (SPEC §3.4, §3.6; SECURITY_REVIEW S-A, §10-7):
  - Dedicated key env vars: PG_MIRROR_HMAC_KEY (current) and optional
    PG_MIRROR_HMAC_KEY_NEXT (rotation). Never reuses X-Controller-Token.
  - HTTP request header:
      X-PG-Mirror-Sig: v1=<64-hex>
      X-PG-Mirror-Ts: <unix-epoch-seconds>
      X-PG-Mirror-Flush-Id: <flush-id>
    MAC input: "v1\\n" + ts + "\\n" + flush_id + "\\n" + sha256_hex(raw_body)
    Clock skew window: ±300 seconds; comparison via hmac.compare_digest.
  - Outbox payload_mac:
      v1=<64-hex> over "v1\\n" + flush_id + "\\n" + "".join(parts)
  - Zero key/signature material is ever logged or returned in error strings.
"""
from __future__ import annotations

import hashlib
import hmac
import math
import os
import re
import time
from typing import Mapping, Sequence

HMAC_KEY_ENV = "PG_MIRROR_HMAC_KEY"
HMAC_KEY_NEXT_ENV = "PG_MIRROR_HMAC_KEY_NEXT"

SIG_HEADER = "X-PG-Mirror-Sig"
TS_HEADER = "X-PG-Mirror-Ts"
FLUSH_ID_HEADER = "X-PG-Mirror-Flush-Id"

SIG_VERSION = "v1"
MAX_CLOCK_SKEW_SECONDS = 300
MAX_FLUSH_ID_LENGTH = 256

_V1_HEX_RE = re.compile(r"^v1=([0-9a-f]{64})$")


def _to_key_bytes(key: bytes | str) -> bytes:
    if isinstance(key, bytes):
        raw = key.strip()
    elif isinstance(key, str):
        raw = key.strip().encode("utf-8")
    else:
        raise TypeError("HMAC key must be bytes or str")
    if not raw:
        raise ValueError("HMAC key must not be empty")
    return raw


def load_hmac_keys(env: Mapping[str, str] | None = None) -> tuple[bytes, ...]:
    """Return configured verification keys in priority order: (current[, next]).

    Returns an empty tuple when unconfigured so callers fail closed (HTTP 503).
    """
    source = os.environ if env is None else env
    keys: list[bytes] = []
    for var_name in (HMAC_KEY_ENV, HMAC_KEY_NEXT_ENV):
        raw = (source.get(var_name) or "").strip()
        if raw:
            encoded = raw.encode("utf-8")
            if encoded not in keys:
                keys.append(encoded)
    return tuple(keys)


def get_signing_key(env: Mapping[str, str] | None = None) -> bytes | None:
    """Return the active signing key (current), or None if unconfigured."""
    source = os.environ if env is None else env
    raw = (source.get(HMAC_KEY_ENV) or "").strip()
    return raw.encode("utf-8") if raw else None


def _validate_flush_id(flush_id: str) -> bool:
    if not isinstance(flush_id, str):
        return False
    if not flush_id or len(flush_id) > MAX_FLUSH_ID_LENGTH:
        return False
    if any(ch in flush_id for ch in ("\n", "\r", "\x00")):
        return False
    return True


def _canonical_request_message(ts: str, flush_id: str, body: bytes) -> bytes:
    body_sha256 = hashlib.sha256(body).hexdigest()
    return f"{SIG_VERSION}\n{ts}\n{flush_id}\n{body_sha256}".encode("utf-8")


def sign_request(
    key: bytes | str,
    *,
    ts: int | str,
    flush_id: str,
    body: bytes,
) -> str:
    """Compute X-PG-Mirror-Sig header value: `v1=<hex>`."""
    key_bytes = _to_key_bytes(key)
    ts_str = str(ts).strip()
    if not ts_str or any(ch in ts_str for ch in ("\n", "\r", "\x00")):
        raise ValueError("Invalid timestamp")
    if not _validate_flush_id(flush_id):
        raise ValueError("Invalid flush_id")
    if not isinstance(body, (bytes, bytearray)):
        raise TypeError("body must be bytes")
    msg = _canonical_request_message(ts_str, flush_id, bytes(body))
    digest = hmac.new(key_bytes, msg, hashlib.sha256).hexdigest()
    return f"{SIG_VERSION}={digest}"


def verify_request_signature(
    *,
    sig_header: str,
    ts_header: str,
    flush_id: str,
    body: bytes,
    keys: Sequence[bytes] | None = None,
    now: float | None = None,
    max_skew_seconds: int = MAX_CLOCK_SKEW_SECONDS,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, str]:
    """Verify an HTTP request's HMAC signature and timestamp window.

    Returns `(is_valid, reason)` where `reason` is one of:
      - `"ok"`
      - `"hmac_key_unconfigured"` (caller MUST map to HTTP 503 regardless of ENVIRONMENT)
      - `"invalid_timestamp"`
      - `"timestamp_out_of_window"`
      - `"invalid_flush_id"`
      - `"invalid_signature"`
      - `"signature_mismatch"`
    """
    active_keys = tuple(keys) if keys is not None else load_hmac_keys(env)
    if not active_keys:
        return False, "hmac_key_unconfigured"

    ts_raw = (ts_header or "").strip() if isinstance(ts_header, str) else ""
    if not ts_raw:
        return False, "invalid_timestamp"
    try:
        ts_val = float(ts_raw)
    except ValueError:
        return False, "invalid_timestamp"
    if not math.isfinite(ts_val):
        return False, "invalid_timestamp"

    now_val = time.time() if now is None else float(now)
    if abs(now_val - ts_val) > float(max_skew_seconds):
        return False, "timestamp_out_of_window"

    if not _validate_flush_id(flush_id):
        return False, "invalid_flush_id"

    if not isinstance(sig_header, str):
        return False, "invalid_signature"
    try:
        sig_ascii = sig_header.strip().encode("ascii").decode("ascii")
    except UnicodeEncodeError:
        return False, "invalid_signature"
    if not _V1_HEX_RE.fullmatch(sig_ascii):
        return False, "invalid_signature"

    provided_bytes = sig_ascii.encode("ascii")
    msg = _canonical_request_message(ts_raw, flush_id, bytes(body))
    for key_bytes in active_keys:
        expected = f"{SIG_VERSION}={hmac.new(key_bytes, msg, hashlib.sha256).hexdigest()}".encode("ascii")
        if hmac.compare_digest(provided_bytes, expected):
            return True, "ok"
    return False, "signature_mismatch"


def compute_payload_mac(
    key: bytes | str,
    flush_id: str,
    parts: Sequence[str],
) -> str:
    """Compute outbox `payload_mac` (`v1=<hex>`) over flush_id and ordered parts."""
    key_bytes = _to_key_bytes(key)
    if not _validate_flush_id(flush_id):
        raise ValueError("Invalid flush_id")
    mac = hmac.new(key_bytes, digestmod=hashlib.sha256)
    mac.update(f"{SIG_VERSION}\n{flush_id}\n".encode("utf-8"))
    for part in parts:
        if not isinstance(part, str):
            raise TypeError("Outbox payload part must be str")
        mac.update(part.encode("utf-8"))
    return f"{SIG_VERSION}={mac.hexdigest()}"


def verify_payload_mac(
    *,
    flush_id: str,
    parts: Sequence[str],
    payload_mac: str,
    keys: Sequence[bytes] | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[bool, str]:
    """Verify outbox `payload_mac` against current and next keys."""
    active_keys = tuple(keys) if keys is not None else load_hmac_keys(env)
    if not active_keys:
        return False, "hmac_key_unconfigured"
    if not _validate_flush_id(flush_id):
        return False, "invalid_flush_id"
    if not isinstance(payload_mac, str):
        return False, "mac_mismatch"
    try:
        mac_ascii = payload_mac.strip().encode("ascii").decode("ascii")
    except UnicodeEncodeError:
        return False, "mac_mismatch"
    if not _V1_HEX_RE.fullmatch(mac_ascii):
        return False, "mac_mismatch"

    provided_bytes = mac_ascii.encode("ascii")
    for key_bytes in active_keys:
        expected = compute_payload_mac(key_bytes, flush_id, parts).encode("ascii")
        if hmac.compare_digest(provided_bytes, expected):
            return True, "ok"
    return False, "mac_mismatch"
