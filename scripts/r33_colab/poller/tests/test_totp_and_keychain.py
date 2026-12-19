"""Unit tests for RFC 6238 TOTP (stdlib-only) and macOS Keychain integration."""
from __future__ import annotations

import json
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


def _ci_tmp_ancestor_safe_stat(tmp_root: Path):
    """Wrap os.stat/os.lstat so Linux CI's sticky 1777 /tmp ancestor does not mask tests inside tmp_root."""
    import stat as stat_mod

    root_resolved = tmp_root.resolve()
    system_parents = set(root_resolved.parents) | set(tmp_root.parents)

    def _wrap(orig_fn):
        def _fn(p: Path):
            st = orig_fn(p)
            if p in system_parents and (stat_mod.S_IMODE(st.st_mode) & 0o022) and (st.st_mode & stat_mod.S_ISVTX):
                return types.SimpleNamespace(
                    st_uid=0,
                    st_gid=0,
                    st_mode=stat_mod.S_IFDIR | 0o755,
                )
            return st

        return _fn

    return _wrap(os.stat), _wrap(os.lstat)


def test_r4_f4_runtime_user_and_permission_isolation_validation(tmp_path: Path) -> None:
    """F4: Reject root, admin/wheel users, forbidden main user, wrong user, and open permissions."""
    uid = os.geteuid()
    safe_stat, safe_lstat = _ci_tmp_ancestor_safe_stat(tmp_path)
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
        stat_fn=safe_stat,
        lstat_fn=safe_lstat,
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
        stat_fn=safe_stat,
        lstat_fn=safe_lstat,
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


def test_r5_f3_secrets_config_requires_exact_0600_owner_non_symlink_and_never_leaks_webhook(
    tmp_path: Path,
) -> None:
    """Wei 12/17 AQ: 0600 secrets config fail-closed on non-0600, symlink, bad dir, invalid JSON; 0 webhook leaks."""
    from scripts.r33_colab.poller.keychain import (
        PollerSecretsConfigError,
        load_poller_secrets_config,
    )

    cfg_dir = tmp_path / "poller_cfg"
    cfg_dir.mkdir(mode=0o700)
    os.chmod(cfg_dir, 0o700)
    sec_path = cfg_dir / "r33_colab_poller_secrets.json"
    fake_webhook = "https://discord.com/api/" + "webhooks/4242424242/" + "syntheticWeiAqToken_XYZ"
    fake_bucket = "stockvision-r33-private-bucket-aq"

    sec_path.write_text(
        json.dumps({"discord_webhook_url": fake_webhook, "gcs_models_bucket": fake_bucket}),
        encoding="utf-8",
    )
    os.chmod(sec_path, 0o600)

    loaded = load_poller_secrets_config(sec_path)
    assert loaded.discord_webhook_url == fake_webhook
    assert loaded.gcs_models_bucket == fake_bucket
    assert fake_webhook not in repr(loaded)
    assert fake_webhook not in str(loaded)
    assert fake_bucket not in repr(loaded)
    assert fake_bucket not in str(loaded)

    # Non-0600 modes MUST fail-closed (including 0644, 0640, 0660, 0400, 0700).
    for bad_mode in (0o644, 0o640, 0o660, 0o400, 0o700):
        os.chmod(sec_path, bad_mode)
        with pytest.raises(PollerSecretsConfigError) as exc_info:
            load_poller_secrets_config(sec_path)
        assert "secrets_config_permissions_not_0600" in str(exc_info.value)
        assert fake_webhook not in str(exc_info.value)
    os.chmod(sec_path, 0o600)

    # Symlink rejected.
    sym = cfg_dir / "sym_secrets.json"
    sym.symlink_to(sec_path)
    with pytest.raises(PollerSecretsConfigError, match="secrets_config_is_symlink"):
        load_poller_secrets_config(sym)

    # Owner mismatch rejected.
    with pytest.raises(PollerSecretsConfigError, match="secrets_config_owner_mismatch"):
        load_poller_secrets_config(sec_path, expected_uid=os.geteuid() + 999)

    # Group-writable parent dir rejected.
    os.chmod(cfg_dir, 0o770)
    try:
        with pytest.raises(PollerSecretsConfigError, match="secrets_config_dir_writable_by_group_or_other"):
            load_poller_secrets_config(sec_path)
    finally:
        os.chmod(cfg_dir, 0o700)

    # Invalid JSON containing webhook URL MUST NOT leak the webhook URL in exception text.
    sec_path.write_text(f"{{not-json {fake_webhook}", encoding="utf-8")
    os.chmod(sec_path, 0o600)
    with pytest.raises(PollerSecretsConfigError) as bad_json_exc:
        load_poller_secrets_config(sec_path)
    assert "secrets_config_invalid_json" in str(bad_json_exc.value)
    assert fake_webhook not in str(bad_json_exc.value)

    # Insecure http:// webhook rejected without leaking value.
    insecure_hook = "http://discord.example/webhooks/999/secretPart"
    sec_path.write_text(
        json.dumps({"discord_webhook_url": insecure_hook, "gcs_models_bucket": fake_bucket}),
        encoding="utf-8",
    )
    os.chmod(sec_path, 0o600)
    with pytest.raises(PollerSecretsConfigError) as bad_scheme_exc:
        load_poller_secrets_config(sec_path)
    assert "secrets_config_discord_webhook_invalid_scheme" in str(bad_scheme_exc.value)
    assert insecure_hook not in str(bad_scheme_exc.value)


def test_r5_f3_validate_executable_isolation_rejects_main_user_and_group_writable_ancestors() -> None:
    """CR r4 F3(a): Every layer of python, base_prefix, sys.path, gh, colab up to / must be root/poller owned and not g/o writable."""
    import stat as stat_mod
    from scripts.r33_colab.poller.keychain import validate_executable_isolation

    poller_uid = 502
    main_uid = 501

    def _st(uid: int, mode: int, *, is_link: bool = False):
        full_mode = (stat_mod.S_IFLNK if is_link else stat_mod.S_IFREG) | mode
        return types.SimpleNamespace(st_uid=uid, st_mode=full_mode)

    base_stats: dict[str, tuple[int, int]] = {
        "/": (0, 0o755),
        "/Library": (0, 0o755),
        "/Library/Frameworks": (0, 0o755),
        "/Library/Frameworks/Python.framework": (0, 0o755),
        "/Library/Frameworks/Python.framework/Versions": (0, 0o755),
        "/Library/Frameworks/Python.framework/Versions/3.11": (0, 0o755),
        "/Library/Frameworks/Python.framework/Versions/3.11/bin": (0, 0o755),
        "/Library/Frameworks/Python.framework/Versions/3.11/bin/python3.11": (0, 0o755),
        "/Library/Frameworks/Python.framework/Versions/3.11/lib": (0, 0o755),
        "/Library/Frameworks/Python.framework/Versions/3.11/lib/python3.11": (0, 0o755),
        "/Users": (0, 0o755),
        "/Users/r33poller": (poller_uid, 0o700),
        "/Users/r33poller/.venv": (poller_uid, 0o700),
        "/Users/r33poller/.venv/bin": (poller_uid, 0o700),
        "/Users/r33poller/.venv/bin/python": (poller_uid, 0o700),
        "/Users/r33poller/.local": (poller_uid, 0o700),
        "/Users/r33poller/.local/bin": (poller_uid, 0o700),
        "/Users/r33poller/.local/bin/gh": (poller_uid, 0o700),
        "/Users/r33poller/.local/bin/colab": (poller_uid, 0o700),
        "/opt": (0, 0o755),
        "/opt/homebrew": (main_uid, 0o755),
        "/opt/homebrew/bin": (main_uid, 0o775),
        "/opt/homebrew/bin/gh": (main_uid, 0o755),
    }

    def _make_stat(overrides: dict[str, tuple[int, int]] | None = None):
        table = {**base_stats, **(overrides or {})}

        def _stat(p: Path):
            key = str(p)
            if key not in table:
                raise FileNotFoundError(key)
            u, m = table[key]
            return _st(u, m)

        return _stat

    def _realpath(p: str | Path) -> str:
        s = str(p)
        if s == "/Users/r33poller/.venv/bin/python":
            return "/Library/Frameworks/Python.framework/Versions/3.11/bin/python3.11"
        return s

    # 1. Clean isolated setup (including nonexistent python311.zip under root-owned lib/) -> 0 errors.
    clean_errs = validate_executable_isolation(
        expected_uid=poller_uid,
        python_executable="/Users/r33poller/.venv/bin/python",
        base_prefix="/Library/Frameworks/Python.framework/Versions/3.11",
        sys_paths=[
            "/Library/Frameworks/Python.framework/Versions/3.11/lib/python311.zip",
            "/Library/Frameworks/Python.framework/Versions/3.11/lib/python3.11",
        ],
        gh_bin="gh",
        colab_bin="colab",
        which_fn=lambda name: f"/Users/r33poller/.local/bin/{name}",
        stat_fn=_make_stat(),
        lstat_fn=_make_stat(),
        realpath_fn=_realpath,
    )
    assert clean_errs == []

    # 2. gh resolved from main-user-owned /opt/homebrew/bin/gh -> rejected!
    hb_errs = validate_executable_isolation(
        expected_uid=poller_uid,
        python_executable="/Users/r33poller/.venv/bin/python",
        base_prefix="/Library/Frameworks/Python.framework/Versions/3.11",
        sys_paths=["/Library/Frameworks/Python.framework/Versions/3.11/lib/python3.11"],
        gh_bin="gh",
        colab_bin="/Users/r33poller/.local/bin/colab",
        which_fn=lambda name: "/opt/homebrew/bin/gh" if name == "gh" else None,
        stat_fn=_make_stat(),
        lstat_fn=_make_stat(),
        realpath_fn=_realpath,
    )
    assert "exec_path_not_isolated:gh_bin" in hb_errs

    # 3. Group-writable ancestor directory on Python framework -> rejected!
    gw_errs = validate_executable_isolation(
        expected_uid=poller_uid,
        python_executable="/Users/r33poller/.venv/bin/python",
        base_prefix="/Library/Frameworks/Python.framework/Versions/3.11",
        sys_paths=["/Library/Frameworks/Python.framework/Versions/3.11/lib/python3.11"],
        gh_bin="/Users/r33poller/.local/bin/gh",
        colab_bin="/Users/r33poller/.local/bin/colab",
        stat_fn=_make_stat({"/Library/Frameworks": (0, 0o775)}),
        lstat_fn=_make_stat({"/Library/Frameworks": (0, 0o775)}),
        realpath_fn=_realpath,
    )
    assert "exec_path_not_isolated:python_executable" in gw_errs
    assert "exec_path_not_isolated:python_base_prefix" in gw_errs
    assert "exec_path_not_isolated:sys_path[0]" in gw_errs

    # 4. Main-user-owned sys.path entry (even nonexistent zip under main-user dir) & missing colab -> rejected!
    sp_errs = validate_executable_isolation(
        expected_uid=poller_uid,
        python_executable="/Users/r33poller/.venv/bin/python",
        base_prefix="/Library/Frameworks/Python.framework/Versions/3.11",
        sys_paths=["/opt/homebrew/python311.zip"],
        gh_bin="/Users/r33poller/.local/bin/gh",
        colab_bin="colab",
        which_fn=lambda _n: None,
        home_dir=Path("/nonexistent-home"),
        stat_fn=_make_stat(),
        lstat_fn=_make_stat(),
        realpath_fn=_realpath,
    )
    assert "exec_path_not_isolated:sys_path[0]" in sp_errs
    assert "exec_path_not_isolated:colab_bin" in sp_errs


def test_r5_s3_missing_repo_root_config_and_secrets_fail_closed_while_missing_runs_root_allowed(
    tmp_path: Path,
) -> None:
    """CR r4 S3: missing repo_root/config_path/secrets_config_path fail-closed; missing runs_root allowed on first install."""
    uid = os.geteuid()
    safe_stat, safe_lstat = _ci_tmp_ancestor_safe_stat(tmp_path)
    pw_fn = lambda _u: types.SimpleNamespace(pw_name="r33poller", pw_gid=20)
    errs = validate_runtime_user_isolation(
        expected_user="r33poller",
        runs_root=tmp_path / "does_not_exist_runs",
        repo_root=tmp_path / "does_not_exist_repo",
        config_path=tmp_path / "does_not_exist_cfg.json",
        secrets_config_path=tmp_path / "does_not_exist_secrets.json",
        stat_fn=safe_stat,
        lstat_fn=safe_lstat,
        geteuid_fn=lambda: uid,
        getpwuid_fn=pw_fn,
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    assert "runs_root_not_found" not in errs
    assert "runs_root_ancestor_not_isolated" not in errs
    assert "repo_root_not_found" in errs
    assert "config_file_not_found" in errs
    assert "secrets_config_not_found" in errs


def test_r6_f1_ancestor_chain_isolation_blocks_r5a_r5b_and_all_six_paths(tmp_path: Path) -> None:
    """CR r5 F1 (R5-A, R5-B): Full ancestor chain check up to / for runs_root, state, secrets, config, keychain, repo."""
    import stat as stat_mod

    uid = os.geteuid()
    safe_stat, safe_lstat = _ci_tmp_ancestor_safe_stat(tmp_path)
    pw_fn = lambda _u: types.SimpleNamespace(pw_name="r33poller", pw_gid=20)

    # R5-A: Parent dir is 0775 (group-writable), runs_root exists with 0700 -> MUST reject!
    parent_0775 = tmp_path / "shared_0775"
    parent_0775.mkdir(mode=0o775)
    os.chmod(parent_0775, 0o775)
    runs_a = parent_0775 / "runs"
    runs_a.mkdir(mode=0o700)
    os.chmod(runs_a, 0o700)
    errs_r5a = validate_runtime_user_isolation(
        expected_user="r33poller",
        runs_root=runs_a,
        stat_fn=safe_stat,
        lstat_fn=safe_lstat,
        geteuid_fn=lambda: uid,
        getpwuid_fn=pw_fn,
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    assert "runs_root_ancestor_not_isolated" in errs_r5a

    # R5-B: Parent dir is 0777 (world-writable) and runs_root does NOT exist yet -> MUST reject!
    parent_0777 = tmp_path / "world_0777"
    parent_0777.mkdir(mode=0o777)
    os.chmod(parent_0777, 0o777)
    runs_b = parent_0777 / "nested" / "runs"
    errs_r5b = validate_runtime_user_isolation(
        expected_user="r33poller",
        runs_root=runs_b,
        stat_fn=safe_stat,
        lstat_fn=safe_lstat,
        geteuid_fn=lambda: uid,
        getpwuid_fn=pw_fn,
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    assert "runs_root_ancestor_not_isolated" in errs_r5b

    # All 6 paths under a group-writable (0775) ancestor -> every path reports <label>_ancestor_not_isolated.
    bad_parent = tmp_path / "all_six_0775"
    bad_parent.mkdir(mode=0o775)
    os.chmod(bad_parent, 0o775)
    inner = bad_parent / "poller_dir"
    inner.mkdir(mode=0o700)
    os.chmod(inner, 0o700)

    kc_file = inner / "login.keychain-db"
    kc_file.write_text("kc", encoding="utf-8")
    os.chmod(kc_file, 0o600)
    state_file = inner / "state.json"
    state_file.write_text("{}", encoding="utf-8")
    os.chmod(state_file, 0o600)
    runs_dir = inner / "runs"
    runs_dir.mkdir(mode=0o700)
    os.chmod(runs_dir, 0o700)
    repo_dir = inner / "repo"
    repo_dir.mkdir(mode=0o700)
    os.chmod(repo_dir, 0o700)
    cfg_file = inner / "cfg.json"
    cfg_file.write_text("{}", encoding="utf-8")
    os.chmod(cfg_file, 0o600)
    sec_file = inner / "secrets.json"
    sec_file.write_text("{}", encoding="utf-8")
    os.chmod(sec_file, 0o600)

    errs_all = validate_runtime_user_isolation(
        expected_user="r33poller",
        keychain_path=kc_file,
        state_path=state_file,
        runs_root=runs_dir,
        repo_root=repo_dir,
        config_path=cfg_file,
        secrets_config_path=sec_file,
        stat_fn=safe_stat,
        lstat_fn=safe_lstat,
        geteuid_fn=lambda: uid,
        getpwuid_fn=pw_fn,
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    for expected_code in (
        "keychain_file_ancestor_not_isolated",
        "state_file_ancestor_not_isolated",
        "runs_root_ancestor_not_isolated",
        "repo_root_ancestor_not_isolated",
        "config_file_ancestor_not_isolated",
        "secrets_config_ancestor_not_isolated",
    ):
        assert expected_code in errs_all

    # Simulated FireCuda scenario: /Volumes/FireCuda owned by main user (uid=501) while poller is uid=502.
    poller_uid = 502
    main_uid = 501
    table = {
        "/": (0, 0o755),
        "/Volumes": (0, 0o755),
        "/Volumes/FireCuda": (main_uid, 0o755),
        "/Volumes/FireCuda/r33-colab-poller": (poller_uid, 0o700),
        "/Volumes/FireCuda/r33-colab-poller/runs": (poller_uid, 0o700),
    }

    def _sim_stat(p: Path):
        key = str(p)
        if key not in table:
            raise FileNotFoundError(key)
        u, m = table[key]
        return types.SimpleNamespace(st_uid=u, st_mode=stat_mod.S_IFDIR | m)

    errs_firecuda = validate_runtime_user_isolation(
        expected_user="r33poller",
        runs_root=Path("/Volumes/FireCuda/r33-colab-poller/runs"),
        stat_fn=_sim_stat,
        lstat_fn=_sim_stat,
        realpath_fn=lambda p: str(p),
        geteuid_fn=lambda: poller_uid,
        getpwuid_fn=pw_fn,
        get_user_groups_fn=lambda _u, _g: {"staff"},
    )
    assert "runs_root_ancestor_not_isolated" in errs_firecuda
