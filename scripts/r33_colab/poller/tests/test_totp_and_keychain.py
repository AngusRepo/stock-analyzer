"""Unit tests for RFC 6238 TOTP (stdlib-only) and macOS Keychain integration."""
from __future__ import annotations

import os
from pathlib import Path
import pwd
import subprocess
import types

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
    validate_keychain_file_isolation,
    validate_runtime_user_isolation,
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


def test_r4_f4_keychain_reader_passes_explicit_keychain_path_when_configured(tmp_path: Path) -> None:
    """F4: LaunchDaemon poller queries dedicated user's keychain file explicitly."""
    captured_cmds: list[list[str]] = []
    kc_path = tmp_path / "login.keychain-db"

    def fake_runner(args, timeout_s):
        captured_cmds.append(list(args))
        return subprocess.CompletedProcess(
            args=list(args),
            returncode=0,
            stdout=f"{RFC6238_SHA1_SECRET_B32}\n",
            stderr="",
        )

    reader = MacOSKeychainReader(keychain_path=kc_path, command_runner=fake_runner)
    assert read_totp_secret(reader) == RFC6238_SHA1_SECRET_B32
    assert captured_cmds == [
        [
            SECURITY_BIN,
            "find-generic-password",
            "-s",
            DEFAULT_KEYCHAIN_SERVICE,
            "-a",
            DEFAULT_TOTP_ACCOUNT,
            "-w",
            str(kc_path),
        ]
    ]


def test_r4_f4_runtime_user_and_permission_isolation_validation(tmp_path: Path) -> None:
    """F4: Reject root, admin/wheel users, forbidden main user, wrong user, and open permissions."""
    uid = os.geteuid()
    kc_dir = tmp_path / "Keychains"
    kc_dir.mkdir(mode=0o700)
    os.chmod(kc_dir, 0o700)
    kc_file = kc_dir / "login.keychain-db"
    kc_file.write_text("placeholder-not-a-secret", encoding="utf-8")
    os.chmod(kc_file, 0o600)

    state_dir = tmp_path / "state"
    state_dir.mkdir(mode=0o700)
    os.chmod(state_dir, 0o700)
    state_file = state_dir / "poller_state.json"
    state_file.write_text("{}", encoding="utf-8")
    os.chmod(state_file, 0o600)

    runs_root = tmp_path / "runs"
    runs_root.mkdir(mode=0o700)
    os.chmod(runs_root, 0o700)

    repo_root = tmp_path / "repo"
    repo_root.mkdir(mode=0o700)
    os.chmod(repo_root, 0o700)

    cfg_file = tmp_path / "config.json"
    cfg_file.write_text("{}", encoding="utf-8")
    os.chmod(cfg_file, 0o600)

    def _pw(name: str, gid: int = 20):
        return lambda _u: types.SimpleNamespace(pw_name=name, pw_gid=gid)

    # 1. Valid dedicated non-admin user with strict 0600/0700 permissions -> 0 errors.
    ok_errs = validate_runtime_user_isolation(
        expected_user="r33poller",
        forbidden_users=("angus",),
        reject_admin_user=True,
        keychain_path=kc_file,
        state_path=state_file,
        runs_root=runs_root,
        repo_root=repo_root,
        config_path=cfg_file,
        geteuid_fn=lambda: uid,
        getpwuid_fn=_pw("r33poller"),
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    assert ok_errs == []

    # 2. Root rejected.
    root_errs = validate_runtime_user_isolation(
        expected_user="r33poller",
        geteuid_fn=lambda: 0,
        getpwuid_fn=_pw("root", 0),
        get_user_groups_fn=lambda _u, _g: {"wheel"},
    )
    assert "poller_must_not_run_as_root" in root_errs
    assert "poller_user_mismatch" in root_errs

    # 3. Admin user rejected.
    admin_errs = validate_runtime_user_isolation(
        expected_user="r33poller",
        reject_admin_user=True,
        geteuid_fn=lambda: uid,
        getpwuid_fn=_pw("r33poller"),
        get_user_groups_fn=lambda _u, _g: {"staff", "admin"},
    )
    assert "poller_user_is_admin" in admin_errs

    # 4. Forbidden main/agent user rejected.
    main_errs = validate_runtime_user_isolation(
        expected_user="r33poller",
        forbidden_users=("angus",),
        geteuid_fn=lambda: uid,
        getpwuid_fn=_pw("angus"),
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    assert "poller_user_mismatch" in main_errs
    assert "poller_running_as_forbidden_user" in main_errs

    # 5. Open permissions on keychain (0644), runs_root (0755), repo_root (0775) all rejected.
    os.chmod(kc_file, 0o644)
    os.chmod(runs_root, 0o755)
    os.chmod(repo_root, 0o775)
    perm_errs = validate_runtime_user_isolation(
        expected_user="r33poller",
        keychain_path=kc_file,
        runs_root=runs_root,
        repo_root=repo_root,
        geteuid_fn=lambda: uid,
        getpwuid_fn=_pw("r33poller"),
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    assert "keychain_file_permissions_too_open" in perm_errs
    assert "runs_root_permissions_too_open" in perm_errs
    assert "repo_root_writable_by_group_or_other" in perm_errs

    # 6. Symlink keychain rejected.
    symlink_kc = tmp_path / "link.keychain-db"
    symlink_kc.symlink_to(kc_file)
    assert "keychain_file_is_symlink" in validate_keychain_file_isolation(symlink_kc, expected_uid=uid)
