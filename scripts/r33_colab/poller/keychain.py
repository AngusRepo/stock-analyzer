"""macOS Keychain integration and dedicated-user isolation checks for R33 Colab Mac poller.

TOTP secrets, Discord webhook URLs, and GCS bucket names MUST be retrieved exclusively
from the dedicated non-admin poller user's macOS Keychain via
``/usr/bin/security find-generic-password`` — never from environment variables,
plaintext config files, launchd plists, or the main/agent user's Keychain.
"""
from __future__ import annotations

from dataclasses import dataclass
import grp
import os
from pathlib import Path
import pwd
import stat
import subprocess
from typing import Callable, Protocol, Sequence

DEFAULT_KEYCHAIN_SERVICE = "com.stockvision.r33-colab-poller"
DEFAULT_TOTP_ACCOUNT = "totp-secret"
DEFAULT_DISCORD_WEBHOOK_ACCOUNT = "discord-webhook-url"
DEFAULT_BUCKET_NAME_ACCOUNT = "gcs-models-bucket"
SECURITY_BIN = "/usr/bin/security"
ERR_SEC_ITEM_NOT_FOUND = 44
PRIVILEGED_ADMIN_GROUPS: tuple[str, ...] = ("admin", "wheel")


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


def _default_user_groups(username: str, primary_gid: int) -> set[str]:
    groups: set[str] = set()
    try:
        groups.add(grp.getgrgid(primary_gid).gr_name)
    except KeyError:
        pass
    for entry in grp.getgrall():
        if username in entry.gr_mem:
            groups.add(entry.gr_name)
    return groups


@dataclass(frozen=True)
class MacOSKeychainReader:
    """Reads generic passwords via macOS ``/usr/bin/security`` CLI only.

    When ``keychain_path`` is set (recommended under a LaunchDaemon running as a
    dedicated non-admin macOS user), passes that exact keychain file path to
    ``security find-generic-password`` so lookup never falls back to System.keychain
    or another account's keychain.
    """

    security_bin: str = SECURITY_BIN
    timeout_seconds: float = 10.0
    keychain_path: Path | None = None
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
        if self.keychain_path is not None:
            cmd.append(str(self.keychain_path))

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


def validate_keychain_file_isolation(
    keychain_path: Path,
    *,
    expected_uid: int | None = None,
) -> list[str]:
    """Validate that a dedicated user keychain file is owner-only and not shared."""
    errors: list[str] = []
    uid = os.geteuid() if expected_uid is None else int(expected_uid)
    path = Path(keychain_path)
    if path.is_symlink():
        errors.append("keychain_file_is_symlink")
        return errors
    if not path.is_file():
        errors.append("keychain_file_not_found")
        return errors
    try:
        st = path.stat()
    except OSError:
        errors.append("keychain_file_unreadable")
        return errors
    if st.st_uid != uid:
        errors.append("keychain_file_owner_mismatch")
    if stat.S_IMODE(st.st_mode) & 0o077:
        errors.append("keychain_file_permissions_too_open")
    try:
        parent_st = path.parent.stat()
        if parent_st.st_uid != uid:
            errors.append("keychain_dir_owner_mismatch")
        if stat.S_IMODE(parent_st.st_mode) & 0o022:
            errors.append("keychain_dir_permissions_too_open")
    except OSError:
        errors.append("keychain_dir_unreadable")
    return errors


def validate_path_isolation(
    path: Path,
    *,
    expected_uid: int | None = None,
    require_owner_only: bool = True,
    label: str = "path",
) -> list[str]:
    """Validate that a poller file or directory is owned by the poller user and not shared-writable."""
    errors: list[str] = []
    uid = os.geteuid() if expected_uid is None else int(expected_uid)
    target = Path(path)
    if not target.exists():
        return errors
    if target.is_symlink():
        errors.append(f"{label}_is_symlink")
        return errors
    try:
        st = target.stat()
    except OSError:
        errors.append(f"{label}_unreadable")
        return errors
    if st.st_uid != uid:
        errors.append(f"{label}_owner_mismatch")
    mode = stat.S_IMODE(st.st_mode)
    if require_owner_only:
        if mode & 0o077:
            errors.append(f"{label}_permissions_too_open")
    else:
        if mode & 0o022:
            errors.append(f"{label}_writable_by_group_or_other")
    return errors


def validate_runtime_user_isolation(
    *,
    expected_user: str | None = None,
    forbidden_users: Sequence[str] = (),
    reject_admin_user: bool = True,
    keychain_path: Path | None = None,
    state_path: Path | None = None,
    runs_root: Path | None = None,
    repo_root: Path | None = None,
    config_path: Path | None = None,
    geteuid_fn: Callable[[], int] = os.geteuid,
    getpwuid_fn: Callable[[int], pwd.struct_passwd] = pwd.getpwuid,
    get_user_groups_fn: Callable[[str, int], set[str]] = _default_user_groups,
) -> list[str]:
    """Enforce Wei 2026-12-16 F4 isolation invariants for the dedicated non-admin poller user.

    Checks (fail-closed, non-secret error codes only):
    - Poller must never run as ``root`` (euid == 0).
    - When ``expected_user`` is set: effective username must match exactly and must not
      belong to ``admin`` / ``wheel`` groups (when ``reject_admin_user=True``).
    - Effective username must not be in ``forbidden_users`` (e.g. main/agent user).
    - Dedicated ``keychain_path`` (if set) must exist, be owned by the poller user, and
      have owner-only permissions (no group/other rwx).
    - ``state_path``, ``state_path.parent``, and ``runs_root`` (if present) must be owned
      by the poller user with owner-only permissions (0600/0700).
    - ``repo_root`` and ``config_path`` (if present) must be owned by the poller user and
      never group/world writable.
    """
    errors: list[str] = []
    euid = int(geteuid_fn())
    if euid == 0:
        errors.append("poller_must_not_run_as_root")

    current_user = ""
    primary_gid = -1
    try:
        pw = getpwuid_fn(euid)
        current_user = str(pw.pw_name or "").strip()
        primary_gid = int(pw.pw_gid)
    except KeyError:
        errors.append("poller_uid_unresolved")

    clean_expected = str(expected_user or "").strip()
    if clean_expected:
        if current_user != clean_expected:
            errors.append("poller_user_mismatch")
        if reject_admin_user and current_user:
            groups = get_user_groups_fn(current_user, primary_gid)
            if any(g in PRIVILEGED_ADMIN_GROUPS for g in groups):
                errors.append("poller_user_is_admin")

    clean_forbidden = {str(u or "").strip() for u in forbidden_users if str(u or "").strip()}
    if current_user and current_user in clean_forbidden:
        errors.append("poller_running_as_forbidden_user")

    if keychain_path is not None:
        errors.extend(validate_keychain_file_isolation(keychain_path, expected_uid=euid))

    if state_path is not None:
        sp = Path(state_path)
        errors.extend(
            validate_path_isolation(sp.parent, expected_uid=euid, require_owner_only=True, label="state_dir")
        )
        errors.extend(
            validate_path_isolation(sp, expected_uid=euid, require_owner_only=True, label="state_file")
        )

    if runs_root is not None:
        errors.extend(
            validate_path_isolation(Path(runs_root), expected_uid=euid, require_owner_only=True, label="runs_root")
        )

    if repo_root is not None:
        errors.extend(
            validate_path_isolation(Path(repo_root), expected_uid=euid, require_owner_only=False, label="repo_root")
        )

    if config_path is not None:
        errors.extend(
            validate_path_isolation(Path(config_path), expected_uid=euid, require_owner_only=False, label="config_file")
        )

    return list(dict.fromkeys(errors))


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
