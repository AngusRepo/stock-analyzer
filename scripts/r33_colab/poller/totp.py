"""Pure-stdlib RFC 6238 / RFC 4226 TOTP verification for R33 Colab Mac poller.

Zero third-party dependencies. Uses constant-time comparison (``hmac.compare_digest``)
and never includes plaintext TOTP secrets or codes in exceptions.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import struct
import time

DEFAULT_TOTP_PERIOD_SECONDS = 30
DEFAULT_TOTP_DIGITS = 6
DEFAULT_TOTP_WINDOW_STEPS = 1


def normalize_base32_secret(secret: str | bytes) -> bytes:
    """Decode a Base32-encoded TOTP shared secret (RFC 4648) into raw key bytes."""
    if isinstance(secret, bytes):
        if not secret:
            raise ValueError("totp_secret_empty")
        return secret
    if not isinstance(secret, str):
        raise ValueError("totp_secret_invalid_type")

    compact = "".join(secret.replace("-", "").split()).upper()
    if not compact:
        raise ValueError("totp_secret_empty")

    remainder = len(compact) % 8
    if remainder:
        compact += "=" * (8 - remainder)

    try:
        key_bytes = base64.b32decode(compact.encode("ascii"), casefold=False)
    except Exception as exc:
        raise ValueError("totp_secret_invalid_base32") from exc
    if not key_bytes:
        raise ValueError("totp_secret_empty")
    return key_bytes


def time_step_for_timestamp(
    timestamp: float | None = None,
    *,
    period: int = DEFAULT_TOTP_PERIOD_SECONDS,
) -> int:
    """Compute the RFC 6238 time-step counter floor(T / period)."""
    if period <= 0:
        raise ValueError("totp_period_must_be_positive")
    ts = time.time() if timestamp is None else float(timestamp)
    if ts < 0:
        raise ValueError("totp_timestamp_negative")
    return int(ts) // int(period)


def generate_hotp(
    key_bytes: bytes,
    counter: int,
    *,
    digits: int = DEFAULT_TOTP_DIGITS,
) -> str:
    """Generate an RFC 4226 HOTP code using HMAC-SHA1."""
    if not key_bytes:
        raise ValueError("totp_secret_empty")
    if counter < 0:
        raise ValueError("totp_counter_negative")
    if digits <= 0 or digits > 10:
        raise ValueError("totp_digits_invalid")

    msg = struct.pack(">Q", counter)
    digest = hmac.new(key_bytes, msg, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code_int = struct.unpack(">I", digest[offset : offset + 4])[0] & 0x7FFFFFFF
    return f"{code_int % (10 ** digits):0{digits}d}"


def generate_totp(
    secret: str | bytes,
    *,
    timestamp: float | None = None,
    step: int | None = None,
    period: int = DEFAULT_TOTP_PERIOD_SECONDS,
    digits: int = DEFAULT_TOTP_DIGITS,
) -> str:
    """Generate an RFC 6238 TOTP code for ``step`` or ``timestamp``."""
    key_bytes = normalize_base32_secret(secret)
    counter = (
        int(step)
        if step is not None
        else time_step_for_timestamp(timestamp, period=period)
    )
    return generate_hotp(key_bytes, counter, digits=digits)


def verify_totp(
    secret: str | bytes,
    code: str,
    *,
    now: float | None = None,
    period: int = DEFAULT_TOTP_PERIOD_SECONDS,
    digits: int = DEFAULT_TOTP_DIGITS,
    window: int = DEFAULT_TOTP_WINDOW_STEPS,
) -> int | None:
    """Verify a 6-digit TOTP code within ``[-window, +window]`` time steps.

    Returns the matched integer ``time_step`` if valid, or ``None`` otherwise.
    Evaluates every candidate step with ``hmac.compare_digest`` without early exit.
    """
    if window < 0:
        raise ValueError("totp_window_negative")
    if not isinstance(code, str):
        return None
    if len(code) != digits or not (code.isascii() and code.isdigit()):
        return None

    key_bytes = normalize_base32_secret(secret)
    current_step = time_step_for_timestamp(now, period=period)

    matched_step: int | None = None
    # Check offsets in deterministic order (0, -1, +1, ...) without short-circuiting.
    offsets: list[int] = [0]
    for delta in range(1, window + 1):
        offsets.append(-delta)
        offsets.append(delta)

    for offset in offsets:
        candidate_step = current_step + offset
        if candidate_step < 0:
            continue
        expected = generate_hotp(key_bytes, candidate_step, digits=digits)
        if hmac.compare_digest(expected, code) and matched_step is None:
            matched_step = candidate_step

    return matched_step


def hash_totp_usage(account: str, time_step: int, code: str) -> str:
    """Return a non-reversible SHA-256 digest of ``(account, time_step, code)``.

    Only this digest (never the plaintext TOTP code) is persisted for replay defense.
    """
    acct = str(account or "").strip()
    if not acct:
        raise ValueError("totp_account_required")
    payload = f"r33-totp-used-v1:{acct}:{int(time_step)}:{code}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
