"""macOS Keychain integration for R33 Colab Mac poller.

TOTP secrets and Discord webhook URLs MUST be retrieved exclusively from macOS
Keychain via ``/usr/bin/security find-generic-password`` — never from environment
variables, plaintext config files, or launchd plists.
"""
from __future__ import annotations

import subprocess
from dataclasses import dataclass
from typing import Callable, Protocol, Sequence

DEFAULT_KEYCHAIN_SERVICE = "com.stockvision.r33-colab-poller"
DEFAULT_TOTP_ACCOUNT = "totp-secret"
DEFAULT_DISCORD_WEBHOOK_ACCOUNT = "discord-webhook-url"
DEFAULT_BUCKET_NAME_ACCOUNT = "gcs-models-bucket"
SECURITY_BIN = "/usr/bin/security"
ERR_SEC_ITEM_NOT_FOUND = 44


class KeychainError(RuntimeError):
    """Base error for macOS Keychain access failures (never includes secret values)."""


class KeychainNotFoundError(KeychainError):
    """Raised when the requested Keychain generic password item does not exist."""


class KeychainReader(Protocol):
    """Protocol for reading named secrets from macOS Keychain."""

    def read_secret(self, service: str, account: str) -> str: ...


CommandRunner = Callable[[Sequence[str], float], subprocess.CompletedProcess[str]]


def _default_command_runner(
    args: Sequence[str],
    timeout_seconds: float,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(args),
        capture_output=True,
        text=True,
        check=False,
        timeout=timeout_seconds,
    )


@dataclass(frozen=True)
class MacOSKeychainReader:
    """Reads generic passwords via macOS ``/usr/bin/security`` CLI only."""

    security_bin: str = SECURITY_BIN
    timeout_seconds: float = 10.0
    command_runner: CommandRunner = _default_command_runner

    def read_secret(self, service: str, account: str) -> str:
        svc = str(service or "").strip()
        acct = str(account or "").strip()
        if not svc or not acct:
            raise KeychainError("keychain_service_and_account_required")

        cmd = [
            self.security_bin,
            "find-generic-password",
            "-s",
            svc,
            "-a",
            acct,
            "-w",
        ]
        try:
            proc = self.command_runner(cmd, self.timeout_seconds)
        except subprocess.TimeoutExpired as exc:
            raise KeychainError(
                f"keychain_lookup_timeout:service={svc}:account={acct}"
            ) from exc
        except OSError as exc:
            raise KeychainError(
                f"keychain_binary_unavailable:service={svc}:account={acct}"
            ) from exc

        if proc.returncode == ERR_SEC_ITEM_NOT_FOUND:
            raise KeychainNotFoundError(
                f"keychain_item_not_found:service={svc}:account={acct}"
            )
        if proc.returncode != 0:
            raise KeychainError(
                f"keychain_lookup_failed:service={svc}:account={acct}:rc={proc.returncode}"
            )

        secret = (proc.stdout or "").strip()
        if not secret:
            raise KeychainError(
                f"keychain_secret_empty:service={svc}:account={acct}"
            )
        return secret


def read_totp_secret(
    reader: KeychainReader,
    *,
    service: str = DEFAULT_KEYCHAIN_SERVICE,
    account: str = DEFAULT_TOTP_ACCOUNT,
) -> str:
    """Read the Base32 TOTP shared secret from macOS Keychain."""
    return reader.read_secret(service=service, account=account)


def read_discord_webhook_url(
    reader: KeychainReader,
    *,
    service: str = DEFAULT_KEYCHAIN_SERVICE,
    account: str = DEFAULT_DISCORD_WEBHOOK_ACCOUNT,
) -> str:
    """Read the Discord webhook URL from macOS Keychain."""
    url = reader.read_secret(service=service, account=account)
    if not url.startswith("https://"):
        raise KeychainError("keychain_discord_webhook_invalid_scheme")
    return url
