"""macOS Keychain integration, 0600 poller secrets config, and dedicated-user isolation checks.

Per Wei 2026-12-16 (F4) & 2026-12-17 AQ:
- The TOTP shared secret MUST be stored exclusively in the dedicated non-admin poller user's
  macOS Keychain (``totp-secret``) and read via ``/usr/bin/security find-generic-password``.
- Discord webhook URL and GCS models bucket name live in a dedicated ``r33poller:staff 0600``
  config file under the poller user's home directory so a locked Keychain after reboot can
  immediately alert Discord (once per boot) instead of failing silently until the 36 h Modal
  fallback.
- Executable isolation checks verify that Python, ``sys.base_prefix``, every ``sys.path``
  entry, ``gh``, and ``colab`` (and every ancestor directory up to ``/``) are owned by ``root``
  or the poller user and are never writable by group or other.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import errno
import grp
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import stat
import subprocess
import sys
from typing import Callable, Protocol, Sequence

DEFAULT_KEYCHAIN_SERVICE = "com.stockvision.r33-colab-poller"
DEFAULT_TOTP_ACCOUNT = "totp-secret"
DEFAULT_DISCORD_WEBHOOK_ACCOUNT = "discord-webhook-url"
DEFAULT_BUCKET_NAME_ACCOUNT = "gcs-models-bucket"
DEFAULT_POLLER_SECRETS_FILENAME = "r33_colab_poller_secrets.json"
DEFAULT_SHARED_BOOT_LEDGER_PATH = Path("/Users/Shared/stockvision-r33-boot/boot_attempts.jsonl")
DEFAULT_SHARED_BOOT_GROUP = "r33boot"
PUBLIC_API_QUOTA_PROJECT_ENV_VARS: tuple[str, ...] = (
    "COLAB_PUBLIC_API_QUOTA_PROJECT",
    "GOOGLE_CLOUD_QUOTA_PROJECT",
    "GOOGLE_CLOUD_PROJECT",
    "GCLOUD_PROJECT",
)
SECURITY_BIN = "/usr/bin/security"
SYSCTL_BIN = "/usr/sbin/sysctl"
ERR_SEC_ITEM_NOT_FOUND = 44
PRIVILEGED_ADMIN_GROUPS: tuple[str, ...] = ("admin", "wheel")
_SYSCTL_BOOTTIME_SEC_RE = re.compile(r"\bsec\s*=\s*(\d+)\b")


class KeychainError(RuntimeError):
    """Base error for macOS Keychain access failures (never includes secret values)."""


class KeychainNotFoundError(KeychainError):
    """Raised when the requested Keychain generic password item does not exist."""


class PollerSecretsConfigError(RuntimeError):
    """Fail-closed error for the 0600 poller secrets config file (never includes secret values)."""


class PrivateFileIsolationError(PermissionError):
    """Fail-closed error when a private poller/worker file fails O_NOFOLLOW + fstat verification."""


def open_verified_private_file_fd(
    path: Path,
    *,
    expected_uid: int | None = None,
    expected_mode: int | None = 0o600,
    forbid_group_other_write: bool = True,
    label: str = "private_file",
) -> int:
    """Open an existing regular file with ``O_RDONLY|O_NOFOLLOW`` and verify ``fstat`` owner & mode.

    Fail-closed on symlink (``ELOOP``), non-regular file (FIFO/dir/device), owner != euid,
    or mode mismatch (exact ``0o600`` by default). Never embeds file contents in error messages.
    """
    uid = os.geteuid() if expected_uid is None else int(expected_uid)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    if hasattr(os, "O_NONBLOCK"):
        flags |= os.O_NONBLOCK
    try:
        fd = os.open(str(path), flags)
    except FileNotFoundError:
        raise
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise PrivateFileIsolationError(f"{label}_is_symlink") from None
        raise PrivateFileIsolationError(f"{label}_open_failed:errno={exc.errno}") from None

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise PrivateFileIsolationError(f"{label}_not_regular_file")
        if st.st_uid != uid:
            raise PrivateFileIsolationError(f"{label}_owner_mismatch")
        mode = stat.S_IMODE(st.st_mode)
        if expected_mode is not None:
            if mode != expected_mode:
                raise PrivateFileIsolationError(
                    f"{label}_permissions_not_{expected_mode:04o}:mode={oct(mode)}"
                )
        elif forbid_group_other_write and (mode & 0o022):
            raise PrivateFileIsolationError(
                f"{label}_writable_by_group_or_other:mode={oct(mode)}"
            )
    except Exception:
        os.close(fd)
        raise
    return fd


def read_verified_private_text(
    path: Path,
    *,
    expected_uid: int | None = None,
    expected_mode: int | None = 0o600,
    forbid_group_other_write: bool = True,
    label: str = "private_file",
) -> str:
    """Read UTF-8 text from an ``O_NOFOLLOW`` + ``fstat``-verified regular file."""
    fd = open_verified_private_file_fd(
        path,
        expected_uid=expected_uid,
        expected_mode=expected_mode,
        forbid_group_other_write=forbid_group_other_write,
        label=label,
    )
    with os.fdopen(fd, "r", encoding="utf-8") as handle:
        return handle.read()


def read_verified_private_json(
    path: Path,
    *,
    expected_uid: int | None = None,
    expected_mode: int | None = 0o600,
    forbid_group_other_write: bool = True,
    label: str = "private_file",
) -> object:
    """Read and parse JSON from an ``O_NOFOLLOW`` + ``fstat``-verified regular file."""
    raw = read_verified_private_text(
        path,
        expected_uid=expected_uid,
        expected_mode=expected_mode,
        forbid_group_other_write=forbid_group_other_write,
        label=label,
    )
    return json.loads(raw)


def verify_private_file_fstat(
    path: Path,
    *,
    expected_uid: int | None = None,
    expected_mode: int | None = 0o600,
    forbid_group_other_write: bool = True,
    label: str = "private_file",
) -> os.stat_result:
    """Verify an existing regular file with ``O_NOFOLLOW`` + ``fstat`` without reading its body."""
    fd = open_verified_private_file_fd(
        path,
        expected_uid=expected_uid,
        expected_mode=expected_mode,
        forbid_group_other_write=forbid_group_other_write,
        label=label,
    )
    try:
        return os.fstat(fd)
    finally:
        os.close(fd)


@dataclass(frozen=True)
class PollerSecretsConfig:
    """Discord webhook URL, GCS models bucket, and optional Public API quota project from 0600 poller file."""

    discord_webhook_url: str = field(repr=False)
    gcs_models_bucket: str = field(repr=False)
    colab_public_api_quota_project: str = field(default="", repr=False)

    def __str__(self) -> str:
        return (
            "PollerSecretsConfig(discord_webhook_url='<REDACTED_DISCORD_WEBHOOK>', "
            "gcs_models_bucket='<REDACTED_BUCKET>', "
            "colab_public_api_quota_project='<REDACTED_PROJECT>')"
        )


def resolve_public_api_quota_project(
    secrets_cfg: PollerSecretsConfig | None = None,
    *,
    env: dict[str, str] | os._Environ[str] | None = None,
) -> str | None:
    """Read Public API quota project strictly from `r33poller`'s own env or 0600 secrets file (Card #992 §3).

    Never reads from non-secret config, plist, or confirmation cards.
    """
    eff_env = os.environ if env is None else env
    for key in PUBLIC_API_QUOTA_PROJECT_ENV_VARS:
        val = str(eff_env.get(key) or "").strip()
        if val:
            return val
    if secrets_cfg is not None:
        val = str(secrets_cfg.colab_public_api_quota_project or "").strip()
        if val:
            return val
    return None


def validate_shared_boot_ledger_permissions(
    ledger_path: Path,
    *,
    expected_group: str | None = None,
) -> list[str]:
    """Fail-closed permission check for the cross-user (`angus` + `r33poller`) shared boot ledger (Card #992 §4).

    Guarantees:
    - Ledger file exists, is a regular file (NEVER symlink), and has ZERO `others` permissions
      (e.g. `0660` for shared group or `0600` single-user).
    - Parent directory exists, is NOT a symlink, and has ZERO `others` permissions (`0770`/`2770`/`0700`).
    - If `<ledger>.lock` exists, it is a regular file (NEVER symlink) with ZERO `others` permissions.
    - When `expected_group` is configured (e.g. `r33boot`), both ledger file and directory belong to it.
    - Current process has read + write access to the ledger and parent directory.
    """
    errors: list[str] = []
    target = Path(ledger_path)
    parent = target.parent

    if parent.is_symlink():
        errors.append("shared_boot_ledger_dir_is_symlink")
    elif not parent.is_dir():
        errors.append("shared_boot_ledger_dir_missing")
    else:
        try:
            dir_st = parent.stat()
            dir_mode = stat.S_IMODE(dir_st.st_mode)
            if dir_mode & 0o007:
                errors.append(f"shared_boot_ledger_dir_world_accessible:mode={oct(dir_mode)}")
            if not os.access(parent, os.R_OK | os.W_OK | os.X_OK):
                errors.append("shared_boot_ledger_dir_not_rw")
            if expected_group:
                try:
                    dir_grp = grp.getgrgid(dir_st.st_gid).gr_name
                except KeyError:
                    dir_grp = str(dir_st.st_gid)
                if dir_grp != expected_group:
                    errors.append(f"shared_boot_ledger_dir_group_mismatch:expected={expected_group}")
        except OSError:
            errors.append("shared_boot_ledger_dir_unreadable")

    if target.is_symlink():
        errors.append("shared_boot_ledger_is_symlink")
        return errors
    if not target.exists():
        errors.append("shared_boot_ledger_missing")
        return errors
    if not target.is_file():
        errors.append("shared_boot_ledger_not_regular_file")
        return errors

    try:
        st = target.stat()
        mode = stat.S_IMODE(st.st_mode)
        if mode & 0o007:
            errors.append(f"shared_boot_ledger_world_accessible:mode={oct(mode)}")
        if not os.access(target, os.R_OK | os.W_OK):
            errors.append("shared_boot_ledger_not_rw")
        if expected_group:
            try:
                file_grp = grp.getgrgid(st.st_gid).gr_name
            except KeyError:
                file_grp = str(st.st_gid)
            if file_grp != expected_group:
                errors.append(f"shared_boot_ledger_group_mismatch:expected={expected_group}")
    except OSError:
        errors.append("shared_boot_ledger_unreadable")

    lock_path = target.parent / f"{target.name}.lock"
    if lock_path.is_symlink():
        errors.append("shared_boot_ledger_lock_is_symlink")
    elif lock_path.exists():
        try:
            lock_st = lock_path.stat()
            if not stat.S_ISREG(lock_st.st_mode):
                errors.append("shared_boot_ledger_lock_not_regular_file")
            else:
                lock_mode = stat.S_IMODE(lock_st.st_mode)
                if lock_mode & 0o007:
                    errors.append(f"shared_boot_ledger_lock_world_accessible:mode={oct(lock_mode)}")
                if not os.access(lock_path, os.R_OK | os.W_OK):
                    errors.append("shared_boot_ledger_lock_not_rw")
        except OSError:
            errors.append("shared_boot_ledger_lock_unreadable")

    return errors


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
    require_exact_0600: bool = False,
    require_exists: bool = False,
    label: str = "path",
) -> list[str]:
    """Validate that a poller file or directory is owned by the poller user and not shared-writable."""
    errors: list[str] = []
    uid = os.geteuid() if expected_uid is None else int(expected_uid)
    target = Path(path)
    if target.is_symlink():
        errors.append(f"{label}_is_symlink")
        return errors
    if not target.exists():
        if require_exists:
            errors.append(f"{label}_not_found")
        return errors
    try:
        st = target.stat()
    except OSError:
        errors.append(f"{label}_unreadable")
        return errors
    if st.st_uid != uid:
        errors.append(f"{label}_owner_mismatch")
    mode = stat.S_IMODE(st.st_mode)
    if require_exact_0600:
        if mode != 0o600:
            errors.append(f"{label}_permissions_not_0600")
    elif require_owner_only:
        if mode & 0o077:
            errors.append(f"{label}_permissions_too_open")
    else:
        if mode & 0o022:
            errors.append(f"{label}_writable_by_group_or_other")
    return errors


def load_poller_secrets_config(
    path: Path,
    *,
    expected_uid: int | None = None,
    require_owner_uid: bool = True,
) -> PollerSecretsConfig:
    """Load Discord webhook URL and GCS models bucket from a strict ``0600`` poller-owned JSON file.

    Fail-closed on symlink, missing file, non-poller owner, non-``0600`` permissions,
    group/other-writable parent directory, invalid JSON, or missing/invalid fields.
    NEVER embeds the webhook URL, bucket name, or raw file content in any error message.
    """
    target = Path(path)
    if target.is_symlink():
        raise PollerSecretsConfigError("secrets_config_is_symlink")

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    if hasattr(os, "O_NONBLOCK"):
        flags |= os.O_NONBLOCK
    try:
        fd = os.open(str(target), flags)
    except FileNotFoundError:
        raise PollerSecretsConfigError("secrets_config_not_found") from None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise PollerSecretsConfigError("secrets_config_is_symlink") from None
        raise PollerSecretsConfigError("secrets_config_unreadable") from None

    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise PollerSecretsConfigError("secrets_config_not_found")

        uid = os.geteuid() if expected_uid is None else int(expected_uid)
        if require_owner_uid and st.st_uid != uid:
            raise PollerSecretsConfigError("secrets_config_owner_mismatch")
        mode = stat.S_IMODE(st.st_mode)
        if mode != 0o600:
            raise PollerSecretsConfigError(f"secrets_config_permissions_not_0600:mode={oct(mode)}")

        try:
            parent_st = target.parent.stat()
        except OSError as exc:
            raise PollerSecretsConfigError("secrets_config_dir_unreadable") from exc
        if stat.S_IMODE(parent_st.st_mode) & 0o022:
            raise PollerSecretsConfigError("secrets_config_dir_writable_by_group_or_other")
    except Exception:
        os.close(fd)
        raise

    try:
        with os.fdopen(fd, "r", encoding="utf-8") as handle:
            raw_text = handle.read()
        doc = json.loads(raw_text)
    except Exception:
        raise PollerSecretsConfigError("secrets_config_invalid_json") from None
    if not isinstance(doc, dict):
        raise PollerSecretsConfigError("secrets_config_not_json_object")

    webhook = str(doc.get("discord_webhook_url") or "").strip()
    bucket = str(doc.get("gcs_models_bucket") or "").strip()
    if not webhook:
        raise PollerSecretsConfigError("secrets_config_discord_webhook_missing")
    if not webhook.startswith("https://"):
        raise PollerSecretsConfigError("secrets_config_discord_webhook_invalid_scheme")
    if not bucket:
        raise PollerSecretsConfigError("secrets_config_gcs_bucket_missing")
    quota_project = str(doc.get("colab_public_api_quota_project") or "").strip()
    return PollerSecretsConfig(
        discord_webhook_url=webhook,
        gcs_models_bucket=bucket,
        colab_public_api_quota_project=quota_project,
    )


def get_system_boot_id(
    *,
    command_runner: CommandRunner = _default_command_runner,
    sysctl_bin: str = SYSCTL_BIN,
    linux_boot_id_path: Path = Path("/proc/sys/kernel/random/boot_id"),
) -> str:
    """Return a stable identifier for the current OS boot (macOS ``kern.boottime`` or Linux ``boot_id``)."""
    try:
        if linux_boot_id_path.is_file():
            val = linux_boot_id_path.read_text(encoding="utf-8").strip()
            if val:
                return f"linux-{val}"
    except OSError:
        pass
    try:
        proc = command_runner([sysctl_bin, "-n", "kern.boottime"], 5.0)
        if proc.returncode == 0:
            match = _SYSCTL_BOOTTIME_SEC_RE.search(proc.stdout or "")
            if match:
                return f"darwin-boottime-{match.group(1)}"
            cleaned = (proc.stdout or "").strip()
            if cleaned:
                return f"darwin-{cleaned}"
    except Exception:
        pass
    return "boot-unknown"


def _resolve_tool_binary(
    raw_bin: str | Path | None,
    *,
    default_name: str,
    home_dir: Path | None = None,
    which_fn: Callable[[str], str | None] = shutil.which,
    stat_fn: Callable[[Path], os.stat_result] = os.stat,
    allow_local_bin_fallback: bool = False,
) -> Path | None:
    raw = str(raw_bin or default_name).strip()
    if not raw:
        return None
    if "/" in raw or "\\" in raw or raw.startswith("~"):
        candidate = Path(raw).expanduser()
        try:
            stat_fn(candidate)
            return candidate
        except OSError:
            return None
    found = which_fn(raw)
    if found:
        return Path(found)
    if allow_local_bin_fallback:
        fallback = (home_dir or Path.home()) / ".local" / "bin" / raw
        try:
            stat_fn(fallback)
            return fallback
        except OSError:
            return None
    return None


def _is_ancestor_chain_isolated(
    target_path: Path,
    *,
    allowed_uids: set[int],
    stat_fn: Callable[[Path], os.stat_result] = os.stat,
    lstat_fn: Callable[[Path], os.stat_result] = os.lstat,
    realpath_fn: Callable[[str | Path], str] = os.path.realpath,
    allow_missing_leaf: bool = False,
) -> bool:
    """Verify every existing layer from ``target_path`` (and its ``realpath``) up to ``/`` is root/poller owned and not group/other writable."""

    def _walk_existing_chain(start: Path, *, check_leaf_lstat: bool) -> bool:
        current = start
        if allow_missing_leaf:
            while True:
                try:
                    stat_fn(current)
                    break
                except FileNotFoundError:
                    parent = current.parent
                    if parent == current:
                        return False
                    current = parent
                except OSError:
                    return False
        if check_leaf_lstat:
            try:
                lst = lstat_fn(current)
            except OSError:
                return False
            if lst.st_uid not in allowed_uids:
                return False
            if not stat.S_ISLNK(lst.st_mode) and (stat.S_IMODE(lst.st_mode) & 0o022):
                return False
            current = current.parent
        visited: set[Path] = set()
        while True:
            if current in visited:
                break
            visited.add(current)
            if check_leaf_lstat:
                try:
                    lst = lstat_fn(current)
                except OSError:
                    return False
                if lst.st_uid not in allowed_uids:
                    return False
            try:
                st = stat_fn(current)
            except OSError:
                return False
            if st.st_uid not in allowed_uids:
                return False
            if stat.S_IMODE(st.st_mode) & 0o022:
                return False
            parent = current.parent
            if parent == current:
                break
            current = parent
        return True

    raw_abs = Path(os.path.abspath(str(target_path)))
    resolved = Path(realpath_fn(str(raw_abs)))
    if not _walk_existing_chain(resolved, check_leaf_lstat=False):
        return False
    if raw_abs != resolved:
        if not _walk_existing_chain(raw_abs, check_leaf_lstat=True):
            return False
    return True


def validate_executable_isolation(
    *,
    expected_uid: int | None = None,
    python_executable: str | Path | None = None,
    base_prefix: str | Path | None = None,
    sys_paths: Sequence[str | Path] | None = None,
    gh_bin: str | Path | None = "gh",
    colab_bin: str | Path | None = "colab",
    home_dir: Path | None = None,
    which_fn: Callable[[str], str | None] = shutil.which,
    stat_fn: Callable[[Path], os.stat_result] = os.stat,
    lstat_fn: Callable[[Path], os.stat_result] = os.lstat,
    realpath_fn: Callable[[str | Path], str] = os.path.realpath,
) -> list[str]:
    """Enforce CR r4 F3(a): every executable & Python import chain must be owned by root or poller and not g/o writable.

    Checks ``realpath(sys.executable)``, ``sys.base_prefix``, every ``sys.path`` entry,
    and resolved ``gh`` / ``colab`` binaries, walking from each target all the way to ``/``.
    Returns ``exec_path_not_isolated:<label>`` for any violation.
    """
    errors: list[str] = []
    uid = os.geteuid() if expected_uid is None else int(expected_uid)
    allowed_uids = {0, uid}

    py_exec = Path(python_executable if python_executable is not None else sys.executable)
    if not _is_ancestor_chain_isolated(
        py_exec,
        allowed_uids=allowed_uids,
        stat_fn=stat_fn,
        lstat_fn=lstat_fn,
        realpath_fn=realpath_fn,
    ):
        errors.append("exec_path_not_isolated:python_executable")

    py_base = Path(base_prefix if base_prefix is not None else sys.base_prefix)
    if not _is_ancestor_chain_isolated(
        py_base,
        allowed_uids=allowed_uids,
        stat_fn=stat_fn,
        lstat_fn=lstat_fn,
        realpath_fn=realpath_fn,
    ):
        errors.append("exec_path_not_isolated:python_base_prefix")

    entries = list(sys.path if sys_paths is None else sys_paths)
    for idx, entry in enumerate(entries):
        entry_str = str(entry) if entry is not None else ""
        entry_path = Path(entry_str if entry_str.strip() else os.getcwd())
        if not _is_ancestor_chain_isolated(
            entry_path,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
            allow_missing_leaf=True,
        ):
            errors.append(f"exec_path_not_isolated:sys_path[{idx}]")

    if gh_bin is not None:
        resolved_gh = _resolve_tool_binary(
            gh_bin,
            default_name="gh",
            home_dir=home_dir,
            which_fn=which_fn,
            stat_fn=stat_fn,
            allow_local_bin_fallback=True,
        )
        if resolved_gh is None or not _is_ancestor_chain_isolated(
            resolved_gh,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
        ):
            errors.append("exec_path_not_isolated:gh_bin")

    if colab_bin is not None:
        resolved_colab = _resolve_tool_binary(
            colab_bin,
            default_name="colab",
            home_dir=home_dir,
            which_fn=which_fn,
            stat_fn=stat_fn,
            allow_local_bin_fallback=True,
        )
        if resolved_colab is None or not _is_ancestor_chain_isolated(
            resolved_colab,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
        ):
            errors.append("exec_path_not_isolated:colab_bin")

    return list(dict.fromkeys(errors))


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
    secrets_config_path: Path | None = None,
    check_executables: bool = False,
    python_executable: str | Path | None = None,
    base_prefix: str | Path | None = None,
    sys_paths: Sequence[str | Path] | None = None,
    gh_bin: str | Path | None = "gh",
    colab_bin: str | Path | None = "colab",
    home_dir: Path | None = None,
    which_fn: Callable[[str], str | None] = shutil.which,
    stat_fn: Callable[[Path], os.stat_result] = os.stat,
    lstat_fn: Callable[[Path], os.stat_result] = os.lstat,
    realpath_fn: Callable[[str | Path], str] = os.path.realpath,
    geteuid_fn: Callable[[], int] = os.geteuid,
    getpwuid_fn: Callable[[int], pwd.struct_passwd] = pwd.getpwuid,
    get_user_groups_fn: Callable[[str, int], set[str]] = _default_user_groups,
) -> list[str]:
    """Enforce Wei 2026-12-16 F4 + 2026-12-17 AQ isolation invariants for the dedicated non-admin poller user.

    Checks (fail-closed, non-secret error codes only):
    - Poller must never run as ``root`` (euid == 0).
    - When ``expected_user`` is set: effective username must match exactly and must not
      belong to ``admin`` / ``wheel`` groups (when ``reject_admin_user=True``).
    - Effective username must not be in ``forbidden_users`` (e.g. main/agent user).
    - Dedicated ``keychain_path`` (if set) must exist, be owned by the poller user, and
      have owner-only permissions (no group/other rwx).
    - ``state_path``, ``state_path.parent``, and ``runs_root`` (if present) must be owned
      by the poller user with owner-only permissions (0600/0700).
    - ``repo_root`` and ``config_path`` (when provided) MUST exist (S3 fail-closed), be
      owned by the poller user, and never be group/world writable.
    - ``secrets_config_path`` (when provided) MUST exist, not be a symlink, be owned by
      the poller user, and have exact ``0600`` permissions.
    - When ``check_executables=True``: validates Python, ``sys.base_prefix``, ``sys.path``,
      ``gh``, and ``colab`` ancestor chains via ``validate_executable_isolation``.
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

    allowed_uids = {0, euid}

    if keychain_path is not None:
        kc_path = Path(keychain_path)
        errors.extend(validate_keychain_file_isolation(kc_path, expected_uid=euid))
        if not _is_ancestor_chain_isolated(
            kc_path,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
            allow_missing_leaf=True,
        ):
            errors.append("keychain_file_ancestor_not_isolated")

    if state_path is not None:
        sp = Path(state_path)
        errors.extend(
            validate_path_isolation(sp.parent, expected_uid=euid, require_owner_only=True, label="state_dir")
        )
        errors.extend(
            validate_path_isolation(sp, expected_uid=euid, require_owner_only=True, label="state_file")
        )
        if not _is_ancestor_chain_isolated(
            sp,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
            allow_missing_leaf=True,
        ):
            errors.append("state_file_ancestor_not_isolated")

    if runs_root is not None:
        rr = Path(runs_root)
        errors.extend(
            validate_path_isolation(
                rr,
                expected_uid=euid,
                require_owner_only=True,
                require_exists=False,
                label="runs_root",
            )
        )
        if not _is_ancestor_chain_isolated(
            rr,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
            allow_missing_leaf=True,
        ):
            errors.append("runs_root_ancestor_not_isolated")

    if repo_root is not None:
        rp = Path(repo_root)
        errors.extend(
            validate_path_isolation(
                rp,
                expected_uid=euid,
                require_owner_only=False,
                require_exists=True,
                label="repo_root",
            )
        )
        if not _is_ancestor_chain_isolated(
            rp,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
            allow_missing_leaf=True,
        ):
            errors.append("repo_root_ancestor_not_isolated")

    if config_path is not None:
        cp = Path(config_path)
        errors.extend(
            validate_path_isolation(
                cp,
                expected_uid=euid,
                require_owner_only=False,
                require_exists=True,
                label="config_file",
            )
        )
        if not _is_ancestor_chain_isolated(
            cp,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
            allow_missing_leaf=True,
        ):
            errors.append("config_file_ancestor_not_isolated")

    if secrets_config_path is not None:
        scp = Path(secrets_config_path)
        errors.extend(
            validate_path_isolation(
                scp,
                expected_uid=euid,
                require_owner_only=True,
                require_exact_0600=True,
                require_exists=True,
                label="secrets_config",
            )
        )
        if not _is_ancestor_chain_isolated(
            scp,
            allowed_uids=allowed_uids,
            stat_fn=stat_fn,
            lstat_fn=lstat_fn,
            realpath_fn=realpath_fn,
            allow_missing_leaf=True,
        ):
            errors.append("secrets_config_ancestor_not_isolated")

    if check_executables:
        errors.extend(
            validate_executable_isolation(
                expected_uid=euid,
                python_executable=python_executable,
                base_prefix=base_prefix,
                sys_paths=sys_paths,
                gh_bin=gh_bin,
                colab_bin=colab_bin,
                home_dir=home_dir,
                which_fn=which_fn,
                stat_fn=stat_fn,
                lstat_fn=lstat_fn,
                realpath_fn=realpath_fn,
            )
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
