"""Unit tests for RFC 6238 TOTP (stdlib-only) and macOS Keychain integration."""
from __future__ import annotations

import os
import subprocess

import pytest

from scripts.r33_colab.poller.keychain import (
    DEFAULT_DISCORD_WEBHOOK_ACCOUNT,
    DEFAULT_KEYCHAIN_SERVICE,
    DEFAULT_TOTP_ACCOUNT,
    ERR_SEC_ITEM_NOT_FOUND,
    KeychainError,
    KeychainNotFoundError,
    MacOSKeychainReader,
    SECURITY_BIN,
    read_discord_webhook_url,
    read_totp_secret,
)
from scripts.r33_colab.poller.totp import (
    generate_totp,
    hash_totp_usage,
    normalize_base32_secret,
    time_step_for_timestamp,
    verify_totp,
)

# RFC 6238 Appendix B test secret: ASCII "12345678901234567890" -> Base32 "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"
RFC6238_SHA1_SECRET_B32 = "GEZDGNBVGY3TQOJQGEZDGNBVGY3TQOJQ"


@pytest.mark.parametrize(
    ("timestamp", "expected_8_digit"),
    [
        (59, "94287082"),
        (1111111109, "07081804"),
        (1111111111, "14050471"),
        (1234567890, "89005924"),
        (2000000000, "69279037"),
    ],
)
def test_rfc6238_appendix_b_sha1_vectors(timestamp: int, expected_8_digit: str) -> None:
    code_8 = generate_totp(RFC6238_SHA1_SECRET_B32, timestamp=timestamp, period=30, digits=8)
    assert code_8 == expected_8_digit
    code_6 = generate_totp(RFC6238_SHA1_SECRET_B32, timestamp=timestamp, period=30, digits=6)
    assert code_6 == expected_8_digit[-6:]


def test_normalize_base32_handles_spacing_case_and_unpadded() -> None:
    raw = normalize_base32_secret("gezd gnbv-gy3t qojq gezd gnbv gy3t qojq")
    assert raw == b"12345678901234567890"

    unpadded = normalize_base32_secret("JBSWY3DPEHPK3PXP")
    assert unpadded == b"Hello!\xde\xad\xbe\xef"


def test_normalize_base32_rejects_invalid_without_leaking_secret() -> None:
    bad_secret = "NOT!VALID!SECRET!99999"
    with pytest.raises(ValueError) as exc_info:
        normalize_base32_secret(bad_secret)
    assert bad_secret not in str(exc_info.value)


def test_verify_totp_allows_plus_minus_one_step_and_rejects_two_steps() -> None:
    base_ts = 1_700_000_010  # step = 56666667
    base_step = time_step_for_timestamp(base_ts)

    code_minus_2 = generate_totp(RFC6238_SHA1_SECRET_B32, step=base_step - 2)
    code_minus_1 = generate_totp(RFC6238_SHA1_SECRET_B32, step=base_step - 1)
    code_current = generate_totp(RFC6238_SHA1_SECRET_B32, step=base_step)
    code_plus_1 = generate_totp(RFC6238_SHA1_SECRET_B32, step=base_step + 1)
    code_plus_2 = generate_totp(RFC6238_SHA1_SECRET_B32, step=base_step + 2)

    assert verify_totp(RFC6238_SHA1_SECRET_B32, code_current, now=base_ts) == base_step
    assert verify_totp(RFC6238_SHA1_SECRET_B32, code_minus_1, now=base_ts) == base_step - 1
    assert verify_totp(RFC6238_SHA1_SECRET_B32, code_plus_1, now=base_ts) == base_step + 1
    assert verify_totp(RFC6238_SHA1_SECRET_B32, code_minus_2, now=base_ts) is None
    assert verify_totp(RFC6238_SHA1_SECRET_B32, code_plus_2, now=base_ts) is None


@pytest.mark.parametrize("bad_code", ["", "12345", "1234567", "abcdef", "12 456", "١٢٣٤٥٦"])
def test_verify_totp_rejects_malformed_codes(bad_code: str) -> None:
    assert verify_totp(RFC6238_SHA1_SECRET_B32, bad_code, now=1_700_000_010) is None


def test_hash_totp_usage_is_deterministic_and_non_plaintext() -> None:
    code = "482910"
    digest = hash_totp_usage("totp-secret", 56666667, code)
    assert len(digest) == 64
    assert code not in digest
    assert digest == hash_totp_usage("totp-secret", 56666667, code)
    assert digest != hash_totp_usage("totp-secret", 56666668, code)


def test_keychain_reader_invokes_macos_security_cli_and_ignores_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOTP_SECRET", "ENV_SECRET_MUST_NEVER_BE_USED")
    monkeypatch.setenv("R33_TOTP_SECRET", "ENV_SECRET_MUST_NEVER_BE_USED")

    captured_cmds: list[list[str]] = []

    def fake_runner(args, timeout_s):
        captured_cmds.append(list(args))
        return subprocess.CompletedProcess(
            args=list(args),
            returncode=0,
            stdout=f"{RFC6238_SHA1_SECRET_B32}\n",
            stderr="",
        )

    reader = MacOSKeychainReader(command_runner=fake_runner)
    secret = read_totp_secret(reader)
    assert secret == RFC6238_SHA1_SECRET_B32
    assert captured_cmds == [
        [
            SECURITY_BIN,
            "find-generic-password",
            "-s",
            DEFAULT_KEYCHAIN_SERVICE,
            "-a",
            DEFAULT_TOTP_ACCOUNT,
            "-w",
        ]
    ]


def test_keychain_reader_error_handling_never_leaks_secret() -> None:
    def not_found_runner(args, timeout_s):
        return subprocess.CompletedProcess(args=list(args), returncode=ERR_SEC_ITEM_NOT_FOUND, stdout="", stderr="not found")

    reader = MacOSKeychainReader(command_runner=not_found_runner)
    with pytest.raises(KeychainNotFoundError):
        read_totp_secret(reader)

    def fail_runner(args, timeout_s):
        return subprocess.CompletedProcess(args=list(args), returncode=1, stdout="LEAKY_STDOUT_SECRET", stderr="err")

    fail_reader = MacOSKeychainReader(command_runner=fail_runner)
    with pytest.raises(KeychainError) as exc_info:
        read_totp_secret(fail_reader)
    assert "LEAKY_STDOUT_SECRET" not in str(exc_info.value)

    def empty_runner(args, timeout_s):
        return subprocess.CompletedProcess(args=list(args), returncode=0, stdout="   \n", stderr="")

    with pytest.raises(KeychainError):
        MacOSKeychainReader(command_runner=empty_runner).read_secret("svc", "acct")


def test_read_discord_webhook_url_requires_https() -> None:
    class _FakeKeychain:
        def __init__(self, value: str) -> None:
            self._value = value

        def read_secret(self, service: str, account: str) -> str:
            assert service == DEFAULT_KEYCHAIN_SERVICE
            assert account == DEFAULT_DISCORD_WEBHOOK_ACCOUNT
            return self._value

    good = "https://discord.com/api/" + "webhooks/1234567890/" + "synthetic-hook-xyz"
    assert read_discord_webhook_url(_FakeKeychain(good)) == good

    with pytest.raises(KeychainError):
        read_discord_webhook_url(_FakeKeychain("http://insecure.example/webhook"))
