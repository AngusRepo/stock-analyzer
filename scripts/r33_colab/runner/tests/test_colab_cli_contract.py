"""Real `colab-cli v0.8.1` contract & fixture tests for `ColabTransport` (F1).

Fixtures below are captured verbatim from local `/Users/angus/.local/bin/colab` (`google-colab-cli v0.8.1`)
`--help` output, source templates (`colab_cli/commands/session.py`, `colab_cli/consumption.py`), and
real production logs (`colab-mining/work/seq_ablation/g5_4_stage1.log`).
Zero Colab VMs are created (0 CU).
"""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.runner.transport import (
    ColabTransport,
    L4UnavailableError,
    SessionCleanupError,
    SessionCreationTimeoutError,
    TransportError,
    parse_colab_sessions_output,
    parse_colab_usage_output,
)

# ---------------------------------------------------------------------------
# Verbatim fixtures from local `google-colab-cli v0.8.1`
# ---------------------------------------------------------------------------

REAL_COLAB_NEW_HELP = """\
 Usage: colab new [OPTIONS]

 Create a new session

╭─ Options ────────────────────────────────────────────────────────────────────╮
│ --session   -s      <str>   Session name                                     │
│ --tpu               <str>   TPU accelerator variant. Supported: V5E1, V6E1.  │
│ --gpu               <str>   GPU accelerator variant. Supported: T4, L4, G4,  │
│                             H100, A100.                                      │
│ --high-mem          <bool>  Request a high-RAM machine shape                 │
│ --help      -h      <bool>  Show this message and exit.                      │
╰──────────────────────────────────────────────────────────────────────────────╯
"""

REAL_COLAB_SESSIONS_EMPTY = "[colab] No active sessions found on server.\n"
REAL_COLAB_SESSIONS_EMPTY_SHORT = "[colab] No active sessions.\n"
REAL_COLAB_SESSIONS_ACTIVE = (
    "[sv-r33-202612-1] m-s-abc123def456 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n"
)
REAL_COLAB_SESSIONS_MULTI_WITH_ORPHAN = (
    "[sv-r33-202612-1] m-s-abc123def456 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n"
    "[?] m-s-orphan998877 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n"
)

REAL_COLAB_USAGE_IDLE = (
    "Current balance: 2467.06 compute units\n"
    "Usage rate: 0.00/hr\n"
    "Active assignments: 0\n"
)
REAL_COLAB_USAGE_ACTIVE = (
    "Current balance: 2464.33 compute units\n"
    "Usage rate: 2.73/hr\n"
    "Active assignments: 1\n"
)

REAL_COLAB_NEW_OK = (
    "[colab] Creating session 'sv-r33-1'...\n"
    "[colab] Session READY.\n"
)
REAL_COLAB_NEW_412_CAPACITY = (
    "[colab] Allocation refused (precondition failed). This can mean too many active sessions, "
    "or a temporary usage or capacity limit for the requested runtime. Run `colab stop` to free "
    "up a session, wait and retry, or try a different accelerator.\n"
)
REAL_COLAB_NEW_503_CAPACITY = (
    "[colab] Backend returned HTTP 503 while allocating L4. If this is a newly entitled or "
    "first-time Colab account, open https://colab.research.google.com/ once in a browser to "
    "accept the Colab Terms of Service. Otherwise, capacity for this runtime may be temporarily "
    "unavailable; wait and retry, try another accelerator, or check `colab sessions`.\n"
)
REAL_COLAB_NEW_400_ENTITLEMENT = (
    "[colab] Backend rejected accelerator 'L4'. You may not have quota or entitlement for this "
    "accelerator on your account. Try a different one (e.g. --gpu T4) or omit --gpu/--tpu for a "
    "CPU runtime.\n"
)
REAL_COLAB_NEW_READ_TIMEOUT = (
    "[colab] Allocation request for L4 timed out. Run `colab sessions` to check if an assignment "
    "succeeded on the server, or set COLAB_CLI_REQUEST_TIMEOUT to allow a longer wait.\n"
)
REAL_COLAB_STOP_OK = (
    "[colab] Stopping session 'sv-r33-1'...\n"
    "[colab] Session terminated.\n"
)
REAL_COLAB_STOP_NOT_FOUND = "[colab] Session 'sv-r33-1' not found.\n"


class TestRealColabCliOutputParsing:
    def test_sessions_empty_real_output_returns_empty_list_and_passes_verify(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        assert parse_colab_sessions_output(REAL_COLAB_SESSIONS_EMPTY) == []
        assert parse_colab_sessions_output(REAL_COLAB_SESSIONS_EMPTY_SHORT) == []

        transport = ColabTransport(colab_bin="colab")
        monkeypatch.setattr(
            transport,
            "_cli",
            lambda args, *, timeout=None: subprocess.CompletedProcess(
                args=["colab", *args],
                returncode=0,
                stdout=REAL_COLAB_SESSIONS_EMPTY,
                stderr="",
            ),
        )
        # Previously raised SessionCleanupError("colab_sessions_not_empty:active=['[colab]']").
        transport.verify_sessions_empty(session_name="sv-r33-1", require_all_empty=True)

    def test_sessions_active_and_orphan_lines_parsed_correctly(self) -> None:
        assert parse_colab_sessions_output(REAL_COLAB_SESSIONS_ACTIVE) == ["sv-r33-202612-1"]
        assert parse_colab_sessions_output(REAL_COLAB_SESSIONS_MULTI_WITH_ORPHAN) == [
            "sv-r33-202612-1",
            "m-s-orphan998877",
        ]

    def test_sessions_active_triggers_verify_sessions_empty_failure(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        transport = ColabTransport(colab_bin="colab")
        monkeypatch.setattr(
            transport,
            "_cli",
            lambda args, *, timeout=None: subprocess.CompletedProcess(
                args=["colab", *args],
                returncode=0,
                stdout=REAL_COLAB_SESSIONS_ACTIVE,
                stderr="",
            ),
        )
        with pytest.raises(SessionCleanupError, match="sv-r33-202612-1"):
            transport.verify_sessions_empty(session_name="sv-r33-202612-1", require_all_empty=True)

    def test_usage_real_output_parses_balance_rate_and_assignments(self) -> None:
        snap0 = parse_colab_usage_output(REAL_COLAB_USAGE_IDLE)
        assert snap0.remaining_cu == pytest.approx(2467.06, abs=1e-4)
        assert snap0.usage_rate_hourly == pytest.approx(0.0, abs=1e-4)
        assert snap0.active_assignments == 0

        snap1 = parse_colab_usage_output(REAL_COLAB_USAGE_ACTIVE)
        assert snap1.remaining_cu == pytest.approx(2464.33, abs=1e-4)
        assert snap1.usage_rate_hourly == pytest.approx(2.73, abs=1e-4)
        assert snap1.active_assignments == 1
        assert snap1.delta_from(snap0) == pytest.approx(2.73, abs=1e-4)
        assert snap1.balance_decreased_from(snap0) is True
        assert snap0.balance_decreased_from(snap0) is False


class TestRealColabCliArgvContract:
    def test_create_session_uses_short_s_flag_not_nonexistent_name_flag(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        seen_argv: list[list[str]] = []
        transport = ColabTransport(colab_bin="colab")

        def fake_cli(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
            seen_argv.append(list(args))
            return subprocess.CompletedProcess(
                args=["colab", *args],
                returncode=0,
                stdout=REAL_COLAB_NEW_OK,
                stderr="",
            )

        monkeypatch.setattr(transport, "_cli", fake_cli)
        res = transport.create_session("sv-r33-1", gpu_type="L4")
        assert res["session_name"] == "sv-r33-1"
        assert res["gpu_type"] == "L4"
        assert seen_argv == [["new", "-s", "sv-r33-1", "--gpu", "L4"]]
        assert "--name" not in seen_argv[0]
        # Verify flag exists in captured real help fixture.
        assert "--session" in REAL_COLAB_NEW_HELP and "-s" in REAL_COLAB_NEW_HELP
        assert "--name" not in REAL_COLAB_NEW_HELP

    def test_no_nonexistent_availability_command_on_transport(self) -> None:
        transport = ColabTransport(colab_bin="colab")
        assert not hasattr(transport, "check_l4_availability")

    @pytest.mark.parametrize(
        "stderr_text",
        [REAL_COLAB_NEW_412_CAPACITY, REAL_COLAB_NEW_503_CAPACITY],
    )
    def test_create_session_classifies_real_412_and_503_as_l4_unavailable(
        self, monkeypatch: pytest.MonkeyPatch, stderr_text: str
    ) -> None:
        transport = ColabTransport(colab_bin="colab")
        monkeypatch.setattr(
            transport,
            "_cli",
            lambda args, *, timeout=None: subprocess.CompletedProcess(
                args=["colab", *args], returncode=1, stdout="", stderr=stderr_text
            ),
        )
        with pytest.raises(L4UnavailableError):
            transport.create_session("sv-r33-1", gpu_type="L4")

    def test_create_session_does_not_misclassify_http_400_entitlement_as_l4_unavailable(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        transport = ColabTransport(colab_bin="colab")
        monkeypatch.setattr(
            transport,
            "_cli",
            lambda args, *, timeout=None: subprocess.CompletedProcess(
                args=["colab", *args],
                returncode=1,
                stdout="",
                stderr=REAL_COLAB_NEW_400_ENTITLEMENT,
            ),
        )
        with pytest.raises(TransportError) as exc_info:
            transport.create_session("sv-r33-1", gpu_type="L4")
        assert not isinstance(exc_info.value, L4UnavailableError)

    def test_create_session_classifies_read_timeout_and_subprocess_timeout_as_timeout_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        transport = ColabTransport(colab_bin="colab", cli_timeout_s=10.0)
        monkeypatch.setattr(
            transport,
            "_cli",
            lambda args, *, timeout=None: subprocess.CompletedProcess(
                args=["colab", *args],
                returncode=1,
                stdout="",
                stderr=REAL_COLAB_NEW_READ_TIMEOUT,
            ),
        )
        with pytest.raises(SessionCreationTimeoutError) as exc1:
            transport.create_session("sv-r33-1", gpu_type="L4")
        assert not isinstance(exc1.value, L4UnavailableError)

        def raise_timeout(args: list[str], *, timeout: float | None = None) -> Any:
            raise subprocess.TimeoutExpired(cmd=["colab", *args], timeout=10.0)

        monkeypatch.setattr(transport, "_cli", raise_timeout)
        with pytest.raises(SessionCreationTimeoutError) as exc2:
            transport.create_session("sv-r33-1", gpu_type="L4")
        assert not isinstance(exc2.value, L4UnavailableError)

    def test_stop_upload_download_ls_exec_argv_match_real_cli(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        recorded: list[list[str]] = []
        transport = ColabTransport(colab_bin="colab")

        def fake_cli(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
            recorded.append(list(args))
            if args[0] == "download":
                Path(args[-1]).write_bytes(b"ok")
            return subprocess.CompletedProcess(args=["colab", *args], returncode=0, stdout="", stderr="")

        monkeypatch.setattr(transport, "_cli", fake_cli)
        local_f = tmp_path / "f.bin"
        local_f.write_bytes(b"abc")
        transport.upload_file("sv-1", local_f, "/content/f.bin")
        transport.list_remote("sv-1", "/content")
        transport.download_file("sv-1", "/content/f.bin", tmp_path / "dl.bin")
        transport.stop_session("sv-1")

        assert recorded[0] == ["upload", "-s", "sv-1", str(local_f), "/content/f.bin"]
        assert recorded[1] == ["ls", "-s", "sv-1", "/content"]
        assert recorded[2][:4] == ["download", "-s", "sv-1", "/content/f.bin"]
        assert recorded[3] == ["stop", "-s", "sv-1"]

    def test_stop_session_ignore_not_found_for_session_lost_cleanup(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        transport = ColabTransport(colab_bin="colab")
        monkeypatch.setattr(
            transport,
            "_cli",
            lambda args, *, timeout=None: subprocess.CompletedProcess(
                args=["colab", *args],
                returncode=1,
                stdout="",
                stderr=REAL_COLAB_STOP_NOT_FOUND,
            ),
        )
        # Default strict mode raises SessionCleanupError.
        with pytest.raises(SessionCleanupError):
            transport.stop_session("sv-r33-1")
        # `ignore_not_found=True` tolerates already-gone VM (subsequent verify_sessions_empty still enforces empty).
        transport.stop_session("sv-r33-1", ignore_not_found=True)

    def test_colab_cli_help_contract_via_isolated_fake_binary_never_invokes_system_colab(
        self, tmp_path: Path
    ) -> None:
        """Offline contract check (CR r4.1 F5): verify `new --help` / `availability --help` CLI contract
        against a test-local fake `colab` binary — NEVER invokes real host `colab` CLI!
        """
        fake_colab = tmp_path / "fake_colab"
        fake_colab.write_text(
            "#!/bin/sh\n"
            'if [ "$1" = "new" ] && [ "$2" = "--help" ]; then\n'
            '  echo "Usage: colab new [OPTIONS]"\n'
            '  echo "  -s, --session TEXT  Session name"\n'
            '  echo "  --gpu TEXT          Accelerator type"\n'
            "  exit 0\n"
            "fi\n"
            'if [ "$1" = "availability" ]; then\n'
            '  echo "Error: No such command availability." >&2\n'
            "  exit 2\n"
            "fi\n"
            "exit 1\n",
            encoding="utf-8",
        )
        fake_colab.chmod(0o755)
        transport = ColabTransport(colab_bin=str(fake_colab))
        proc = transport._cli(["new", "--help"], timeout=10)
        assert proc.returncode == 0
        assert "--session" in proc.stdout and "-s" in proc.stdout
        assert "--gpu" in proc.stdout
        assert "--name" not in proc.stdout

        avail = transport._cli(["availability", "--help"], timeout=10)
        assert avail.returncode != 0
