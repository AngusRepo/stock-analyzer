"""Shared pytest safety guard for ALL tests under `scripts/r33_colab/` (CR r4.1 F5).

Prevents offline tests (including real-subprocess watchdog / runner / poller tests) from ever
accidentally invoking real host commands (`security`, `colab`, `gcloud`, `osascript`, `launchctl`)
or real macOS Keychain via `keyring`.

Any unauthorized invocation hits a per-test stub in `PATH`, logs the command, exits non-zero (97),
and FAILS the test cleanly during fixture teardown with the exact offending command(s).
Tests that legitimately supply their OWN fake binary via explicit path (e.g. `colab_bin=str(fake)`)
or prepend their own test-local fake bin dir ahead of `PATH` continue to work transparently.
"""
from __future__ import annotations

import os
from pathlib import Path
import shlex
import pytest

BLOCKED_EXTERNAL_COMMANDS: tuple[str, ...] = (
    "security",
    "colab",
    "gcloud",
    "osascript",
    "launchctl",
)
EXTERNAL_CMD_GUARD_LOG_ENV = "R33_TEST_BLOCKED_CMD_LOG"


def _write_blocking_stub(stub_path: Path, cmd_name: str, log_path: Path) -> None:
    quoted_log = shlex.quote(str(log_path))
    script = (
        "#!/bin/sh\n"
        f"printf '%s %s\\n' {shlex.quote(cmd_name)} \"$*\" >> {quoted_log}\n"
        f"echo \"BLOCKED_BY_R33_TEST_GUARD: unauthorized real command invocation: {cmd_name} $*\" >&2\n"
        "exit 97\n"
    )
    stub_path.write_text(script, encoding="utf-8")
    stub_path.chmod(0o755)


@pytest.fixture(autouse=True)
def _block_real_system_external_commands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    """Block & fail any unmocked call to real `security`/`colab`/`gcloud`/`osascript`/`launchctl` or Keychain."""
    stub_dir = tmp_path / "_r33_blocked_external_bin"
    stub_dir.mkdir(parents=True, exist_ok=True)
    log_path = tmp_path / "_r33_blocked_external_cmds.log"

    for cmd_name in BLOCKED_EXTERNAL_COMMANDS:
        _write_blocking_stub(stub_dir / cmd_name, cmd_name, log_path)

    orig_path = os.environ.get("PATH", "")
    new_path = f"{stub_dir}{os.pathsep}{orig_path}" if orig_path else str(stub_dir)
    monkeypatch.setenv("PATH", new_path)
    monkeypatch.setenv("PYTHON_KEYRING_BACKEND", "keyring.backends.null.Keyring")
    monkeypatch.setenv(EXTERNAL_CMD_GUARD_LOG_ENV, str(log_path))

    log_path_str = str(log_path)
    yield log_path

    # Use `os.path.isfile` + builtin `open` (not `Path.is_file`) so tests that monkeypatch
    # `Path.is_file` globally never interfere with guard teardown!
    if os.path.isfile(log_path_str):
        with open(log_path_str, "r", encoding="utf-8", errors="replace") as fh:
            recorded = fh.read().strip()
        if recorded:
            pytest.fail(
                "Unauthorized external command invocation(s) blocked by scripts/r33_colab/conftest.py "
                "(tests must mock/stub security/colab/gcloud/osascript/launchctl and never touch real host tools):\n"
                f"{recorded}"
            )
