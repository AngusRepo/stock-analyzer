"""Unit and subprocess tests for detached background C1 `setup_venv` + polling (`board#818`)."""
from __future__ import annotations

import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from typing import Any

import pytest

from scripts.r33_colab.runner.runner import (
    DEFAULT_VENV_SETUP_KEEPALIVE_INTERVAL_S,
    DEFAULT_VENV_SETUP_LAUNCH_TIMEOUT_S,
    DEFAULT_VENV_SETUP_POLL_INTERVAL_S,
    DEFAULT_VENV_SETUP_TIMEOUT_S,
    KEEPALIVE_SCRIPT_FILENAME,
    PinnedVenvError,
    R33ColabRunner,
    RunnerConfig,
    VENV_SETUP_LAUNCH_SCRIPT_FILENAME,
    VENV_SETUP_LOG_REL,
    VENV_SETUP_STATUS_REL,
    _render_detached_venv_setup_script,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeBucket,
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.runner.transport import TransportError


def _read_ledger_events(run_dir: Path, event_name: str | None = None) -> list[dict[str, Any]]:
    ledger_path = run_dir / "cu_ledger.jsonl"
    assert ledger_path.is_file()
    rows = [
        json.loads(line)
        for line in ledger_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    if event_name is None:
        return rows
    return [row for row in rows if row.get("event") == event_name]


def _wait_for_terminal_status(status_path: Path, *, timeout_s: float = 10.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] | None = None
    while time.monotonic() < deadline:
        if status_path.is_file():
            try:
                parsed = json.loads(status_path.read_text(encoding="utf-8"))
                if isinstance(parsed, dict):
                    last = parsed
                    if parsed.get("state") in ("completed", "failed"):
                        return parsed
            except json.JSONDecodeError:
                pass
        time.sleep(0.05)
    raise AssertionError(f"timed out waiting for terminal status at {status_path}; last={last!r}")


class VenvSetupFakeTransport(FakeColabTransport):
    """Fake transport supporting deterministic detached `setup_venv` launch, status polling & keepalive."""

    def __init__(
        self,
        *,
        venv_launch_outcome: tuple[int | None, bool, str, str] | Exception | None = None,
        venv_status_seq: list[dict[str, Any] | Exception] | None = None,
        venv_log_bytes: bytes | None = None,
        keepalive_outcomes: list[tuple[int | None, bool, str, str] | Exception] | None = None,
        vanish_on_venv_status_error_count: int | None = None,
        vanish_on_keepalive_fail_count: int | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.venv_launch_outcome = venv_launch_outcome
        self.venv_status_seq = list(venv_status_seq or [])
        self.venv_log_bytes = venv_log_bytes
        self.keepalive_outcomes = list(keepalive_outcomes or [])
        self.vanish_on_venv_status_error_count = vanish_on_venv_status_error_count
        self.vanish_on_keepalive_fail_count = vanish_on_keepalive_fail_count

        self.venv_launch_calls: list[dict[str, Any]] = []
        self.venv_status_downloads: int = 0
        self.venv_log_downloads: int = 0
        self.keepalive_calls: list[dict[str, Any]] = []
        self._venv_status_idx = 0
        self._venv_status_err_count = 0
        self._keepalive_idx = 0
        self._keepalive_fail_count = 0

    def exec_script(
        self, session_name: str, script_path: Path, *, timeout: float
    ) -> tuple[int | None, bool, str, str]:
        p = Path(script_path)
        name = p.name
        if name == VENV_SETUP_LAUNCH_SCRIPT_FILENAME:
            src = p.read_text(encoding="utf-8")
            self.exec_scripts.append(name)
            self.exec_script_contents[name] = src
            self.venv_launch_calls.append(
                {
                    "session_name": session_name,
                    "script_path": str(p),
                    "timeout": timeout,
                    "content": src,
                }
            )
            if isinstance(self.venv_launch_outcome, Exception):
                raise self.venv_launch_outcome
            if self.venv_launch_outcome is not None:
                return self.venv_launch_outcome
            return (
                0,
                False,
                json.dumps(
                    {
                        "ok": True,
                        "pid": 9001,
                        "status_path": f"/content/r33_colab/{VENV_SETUP_STATUS_REL}",
                        "log_path": f"/content/r33_colab/{VENV_SETUP_LOG_REL}",
                    }
                ),
                "",
            )

        if name == KEEPALIVE_SCRIPT_FILENAME:
            src = p.read_text(encoding="utf-8")
            self.exec_scripts.append(name)
            self.exec_script_contents[name] = src
            self.keepalive_calls.append(
                {
                    "session_name": session_name,
                    "timeout": timeout,
                    "elapsed_clock_s": self.clock.monotonic() if self.clock is not None else None,
                }
            )
            if self.keepalive_outcomes:
                idx = min(self._keepalive_idx, len(self.keepalive_outcomes) - 1)
                self._keepalive_idx += 1
                outcome = self.keepalive_outcomes[idx]
            else:
                outcome = (0, False, "r33_keepalive_ok\n", "")
            if isinstance(outcome, Exception):
                self._keepalive_fail_count += 1
                if (
                    self.vanish_on_keepalive_fail_count is not None
                    and self._keepalive_fail_count >= self.vanish_on_keepalive_fail_count
                    and session_name in self.active_sessions
                ):
                    self.active_sessions.remove(session_name)
                raise outcome
            rc, timed_out, out, err = outcome
            if timed_out and self.clock is not None:
                self.clock.advance(float(timeout))
            if timed_out or rc != 0:
                self._keepalive_fail_count += 1
                if (
                    self.vanish_on_keepalive_fail_count is not None
                    and self._keepalive_fail_count >= self.vanish_on_keepalive_fail_count
                    and session_name in self.active_sessions
                ):
                    self.active_sessions.remove(session_name)
            return rc, timed_out, out, err

        return super().exec_script(session_name, script_path, timeout=timeout)

    def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
        if remote_path.endswith(f"/{VENV_SETUP_STATUS_REL}"):
            self.downloaded_remote_paths.append(remote_path)
            self.venv_status_downloads += 1
            local_path = Path(local_path)
            local_path.parent.mkdir(parents=True, exist_ok=True)
            if not self.venv_status_seq:
                raise TransportError(f"no_venv_status_configured:{remote_path}")
            idx = min(self._venv_status_idx, len(self.venv_status_seq) - 1)
            self._venv_status_idx += 1
            item = self.venv_status_seq[idx]
            if isinstance(item, Exception):
                self._venv_status_err_count += 1
                if (
                    self.vanish_on_venv_status_error_count is not None
                    and self._venv_status_err_count >= self.vanish_on_venv_status_error_count
                    and session_name in self.active_sessions
                ):
                    self.active_sessions.remove(session_name)
                raise item
            local_path.write_text(json.dumps(item), encoding="utf-8")
            return local_path

        if remote_path.endswith(f"/{VENV_SETUP_LOG_REL}"):
            self.downloaded_remote_paths.append(remote_path)
            self.venv_log_downloads += 1
            if self.venv_log_bytes is None:
                raise TransportError(f"remote_file_missing:{remote_path}")
            local_path = Path(local_path)
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_path.write_bytes(self.venv_log_bytes)
            return local_path

        return super().download_file(session_name, remote_path, local_path)


class TestVenvSetupDefaults:
    def test_constants_and_runner_config_defaults(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-vs-def")
        assert DEFAULT_VENV_SETUP_LAUNCH_TIMEOUT_S == 120
        assert DEFAULT_VENV_SETUP_POLL_INTERVAL_S == 15.0
        assert DEFAULT_VENV_SETUP_TIMEOUT_S == 900.0
        assert DEFAULT_VENV_SETUP_KEEPALIVE_INTERVAL_S == 60.0
        assert VENV_SETUP_STATUS_REL == "work/setup_venv_status.json"
        assert VENV_SETUP_LOG_REL == "work/setup_venv.log"
        assert cfg.venv_setup_launch_timeout_s == 120.0
        assert cfg.venv_setup_poll_interval_s == 15.0
        assert cfg.venv_setup_timeout_s == 900.0
        assert cfg.venv_setup_keepalive_interval_s == 60.0

    def test_render_rejects_empty_command(self) -> None:
        with pytest.raises(PinnedVenvError, match="venv_setup_command_empty"):
            _render_detached_venv_setup_script(remote_root="/tmp/r33", cmd=[])


class TestDetachedVenvSetupSubprocessReal:
    """Execute rendered `setup_venv_launch.py` as a REAL local subprocess to prove zero syntax/runtime bugs."""

    def test_real_subprocess_success_rc0(self, tmp_path: Path) -> None:
        remote_root = tmp_path / "vm_root"
        code_dir = remote_root / "code"
        code_dir.mkdir(parents=True, exist_ok=True)

        cmd = [
            sys.executable,
            "-c",
            (
                "import pathlib, sys; "
                "pathlib.Path('marker_cwd.txt').write_text('ok', encoding='utf-8'); "
                "print('stdout_hello_venv'); "
                "print('stderr_info_line', file=sys.stderr)"
            ),
        ]
        launch_src = _render_detached_venv_setup_script(
            remote_root=str(remote_root),
            cmd=cmd,
            max_wall_s=15.0,
        )
        launch_path = tmp_path / VENV_SETUP_LAUNCH_SCRIPT_FILENAME
        launch_path.write_text(launch_src, encoding="utf-8")

        t0 = time.monotonic()
        proc = subprocess.run(
            [sys.executable, str(launch_path)],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        launch_elapsed = time.monotonic() - t0
        assert proc.returncode == 0, f"stderr={proc.stderr!r} stdout={proc.stdout!r}"
        assert launch_elapsed < 5.0
        sentinel = json.loads(proc.stdout.strip().splitlines()[-1])
        assert sentinel["ok"] is True
        assert isinstance(sentinel["pid"], int) and sentinel["pid"] > 0

        status_path = remote_root / VENV_SETUP_STATUS_REL
        log_path = remote_root / VENV_SETUP_LOG_REL
        pid_path = remote_root / "work" / "setup_venv_launch.pid"

        status = _wait_for_terminal_status(status_path)
        assert status["state"] == "completed"
        assert status["rc"] == 0
        assert status["timed_out"] is False
        assert status["error_tail"] == ""
        assert status["cmd_argv0"] == sys.executable
        assert isinstance(status["started_at_utc"], str) and status["started_at_utc"]
        assert isinstance(status["finished_at_utc"], str) and status["finished_at_utc"]
        assert status["elapsed_s"] >= 0.0
        assert (code_dir / "marker_cwd.txt").read_text(encoding="utf-8") == "ok"
        assert pid_path.is_file() and int(pid_path.read_text(encoding="utf-8").strip()) == sentinel["pid"]

        log_text = log_path.read_text(encoding="utf-8")
        assert "stdout_hello_venv" in log_text
        assert "stderr_info_line" in log_text

    def test_real_subprocess_failure_rc7(self, tmp_path: Path) -> None:
        remote_root = tmp_path / "vm_root"
        (remote_root / "code").mkdir(parents=True, exist_ok=True)

        cmd = [
            sys.executable,
            "-c",
            "import sys; print('building wheel...'); print('fatal_uv_compile_err_rc7', file=sys.stderr); sys.exit(7)",
        ]
        launch_path = tmp_path / VENV_SETUP_LAUNCH_SCRIPT_FILENAME
        launch_path.write_text(
            _render_detached_venv_setup_script(remote_root=str(remote_root), cmd=cmd, max_wall_s=15.0),
            encoding="utf-8",
        )

        proc = subprocess.run(
            [sys.executable, str(launch_path)],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert proc.returncode == 0, f"stderr={proc.stderr!r}"
        sentinel = json.loads(proc.stdout.strip().splitlines()[-1])
        assert sentinel["ok"] is True

        status = _wait_for_terminal_status(remote_root / VENV_SETUP_STATUS_REL)
        assert status["state"] == "failed"
        assert status["rc"] == 7
        assert status["timed_out"] is False
        assert "fatal_uv_compile_err_rc7" in status["error_tail"]

    def test_real_subprocess_wall_timeout_kills_process_group(self, tmp_path: Path) -> None:
        remote_root = tmp_path / "vm_root"
        code_dir = remote_root / "code"
        code_dir.mkdir(parents=True, exist_ok=True)
        grandchild_pid_file = code_dir / "grandchild.pid"

        # Spawn a child that itself spawns a sleeping grandchild in the same process group.
        cmd = [
            sys.executable,
            "-c",
            (
                "import pathlib, subprocess, sys, time; "
                "gc = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)']); "
                f"pathlib.Path({str(grandchild_pid_file)!r}).write_text(str(gc.pid), encoding='utf-8'); "
                "print('started_long_task', flush=True); "
                "time.sleep(60)"
            ),
        ]
        launch_path = tmp_path / VENV_SETUP_LAUNCH_SCRIPT_FILENAME
        launch_path.write_text(
            _render_detached_venv_setup_script(remote_root=str(remote_root), cmd=cmd, max_wall_s=0.6),
            encoding="utf-8",
        )

        t0 = time.monotonic()
        proc = subprocess.run(
            [sys.executable, str(launch_path)],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        launch_elapsed = time.monotonic() - t0
        assert proc.returncode == 0, f"stderr={proc.stderr!r}"
        # Launcher must return fast without waiting for the long command!
        assert launch_elapsed < 3.0

        status = _wait_for_terminal_status(remote_root / VENV_SETUP_STATUS_REL, timeout_s=8.0)
        assert status["state"] == "failed"
        assert status["timed_out"] is True
        assert status["rc"] == 124
        assert "started_long_task" in status["error_tail"]

        # Verify grandchild in child process group was also killed by killpg.
        if grandchild_pid_file.is_file():
            gc_pid = int(grandchild_pid_file.read_text(encoding="utf-8").strip())
            # Allow brief OS reap delay.
            dead = False
            for _ in range(20):
                try:
                    os.kill(gc_pid, 0)
                    time.sleep(0.05)
                except ProcessLookupError:
                    dead = True
                    break
                except PermissionError:
                    dead = True
                    break
            assert dead, f"grandchild pid {gc_pid} survived killpg timeout!"

    def test_real_subprocess_missing_binary_still_writes_failed_status(self, tmp_path: Path) -> None:
        remote_root = tmp_path / "vm_root"
        (remote_root / "code").mkdir(parents=True, exist_ok=True)

        launch_path = tmp_path / VENV_SETUP_LAUNCH_SCRIPT_FILENAME
        launch_path.write_text(
            _render_detached_venv_setup_script(
                remote_root=str(remote_root),
                cmd=["/nonexistent_binary_for_board818_test"],
                max_wall_s=10.0,
            ),
            encoding="utf-8",
        )
        proc = subprocess.run(
            [sys.executable, str(launch_path)],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert proc.returncode == 0, f"stderr={proc.stderr!r}"
        status = _wait_for_terminal_status(remote_root / VENV_SETUP_STATUS_REL)
        assert status["state"] == "failed"
        assert status["rc"] == -1
        assert "FileNotFoundError" in status["error_tail"]

    def test_real_subprocess_supervisor_survives_kernel_pgrp_sighup_and_sigkill(
        self, tmp_path: Path
    ) -> None:
        """F1a (kills Mb): detached supervisor survives SIGHUP + SIGKILL to parent kernel pgrp."""
        remote_root = tmp_path / "vm_root"
        code_dir = remote_root / "code"
        code_dir.mkdir(parents=True, exist_ok=True)
        marker_path = code_dir / "survived_marker.txt"

        cmd = [
            sys.executable,
            "-c",
            (
                "import pathlib, time; "
                "time.sleep(1.5); "
                f"pathlib.Path({str(marker_path)!r}).write_text('survived', encoding='utf-8'); "
                "print('detached_setup_done', flush=True)"
            ),
        ]
        launch_path = tmp_path / VENV_SETUP_LAUNCH_SCRIPT_FILENAME
        launch_path.write_text(
            _render_detached_venv_setup_script(
                remote_root=str(remote_root),
                cmd=cmd,
                max_wall_s=15.0,
            ),
            encoding="utf-8",
        )

        # Kernel-like parent leads its own process group (`start_new_session=True`), runs
        # `setup_venv_launch.py` in that same process group, and stays alive until killed.
        parent_code = (
            "import subprocess, sys, time; "
            f"subprocess.run([sys.executable, {str(launch_path)!r}], check=True); "
            "time.sleep(60)"
        )
        status_path = remote_root / VENV_SETUP_STATUS_REL
        pid_path = remote_root / "work" / "setup_venv_launch.pid"
        parent = subprocess.Popen(
            [sys.executable, "-c", parent_code],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        sup_pid: int | None = None
        try:
            # Wait until supervisor has started and written `state == "running"`.
            start_deadline = time.monotonic() + 10.0
            running_status: dict[str, Any] | None = None
            while time.monotonic() < start_deadline:
                if status_path.is_file():
                    try:
                        parsed = json.loads(status_path.read_text(encoding="utf-8"))
                        if isinstance(parsed, dict) and parsed.get("state") == "running":
                            running_status = parsed
                            break
                    except json.JSONDecodeError:
                        pass
                time.sleep(0.02)
            assert running_status is not None, (
                f"supervisor did not reach running state; parent.poll()={parent.poll()}"
            )
            sup_pid = int(running_status["pid"])
            assert sup_pid > 0

            # Simulate Colab kernel/WebSocket death: SIGHUP then SIGKILL entire parent process group.
            for sig in (signal.SIGHUP, signal.SIGKILL):
                try:
                    os.killpg(parent.pid, sig)
                except (ProcessLookupError, PermissionError):
                    pass
                if sig == signal.SIGHUP:
                    time.sleep(0.05)

            parent_rc = parent.wait(timeout=5.0)
            assert parent_rc != 0

            # Detached supervisor must survive and transition status to completed (rc=0).
            final_status = _wait_for_terminal_status(status_path, timeout_s=10.0)
            assert final_status["state"] == "completed"
            assert final_status["rc"] == 0
            assert final_status["timed_out"] is False
            assert final_status["pid"] == sup_pid
            assert marker_path.read_text(encoding="utf-8") == "survived"
        finally:
            try:
                os.killpg(parent.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            try:
                parent.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                pass
            if sup_pid is None and pid_path.is_file():
                try:
                    sup_pid = int(pid_path.read_text(encoding="utf-8").strip())
                except Exception:
                    sup_pid = None
            if sup_pid is not None and sup_pid > 0:
                for kill_fn in (os.killpg, os.kill):
                    try:
                        kill_fn(sup_pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):
                        pass

    def test_real_subprocess_unlinks_stale_completed_status_before_spawn(
        self, tmp_path: Path
    ) -> None:
        """Suggestion 4 (kills Md): stale completed status file must be unlinked before spawn."""
        remote_root = tmp_path / "vm_root"
        (remote_root / "code").mkdir(parents=True, exist_ok=True)
        status_path = remote_root / VENV_SETUP_STATUS_REL
        status_path.parent.mkdir(parents=True, exist_ok=True)
        status_path.write_text(
            json.dumps(
                {
                    "state": "completed",
                    "pid": 12345,
                    "rc": 0,
                    "timed_out": False,
                    "elapsed_s": 0.1,
                    "error_tail": "",
                }
            ),
            encoding="utf-8",
        )

        cmd = [
            sys.executable,
            "-c",
            "import sys, time; time.sleep(0.5); print('stale_check_fail_rc7', file=sys.stderr); sys.exit(7)",
        ]
        launch_path = tmp_path / VENV_SETUP_LAUNCH_SCRIPT_FILENAME
        launch_path.write_text(
            _render_detached_venv_setup_script(
                remote_root=str(remote_root),
                cmd=cmd,
                max_wall_s=15.0,
            ),
            encoding="utf-8",
        )

        proc = subprocess.run(
            [sys.executable, str(launch_path)],
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        assert proc.returncode == 0, f"stderr={proc.stderr!r} stdout={proc.stdout!r}"
        sentinel = json.loads(proc.stdout.strip().splitlines()[-1])
        assert sentinel["ok"] is True
        sup_pid = int(sentinel["pid"])
        try:
            # Immediately after launch returns, status must reflect the new supervisor (not stale completed).
            status = _wait_for_terminal_status(status_path, timeout_s=10.0)
            assert status["state"] == "failed"
            assert status["rc"] == 7
            assert status["timed_out"] is False
            assert status["pid"] == sup_pid
            assert "stale_check_fail_rc7" in status["error_tail"]
        finally:
            for kill_fn in (os.killpg, os.kill):
                try:
                    kill_fn(sup_pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass


class TestRunnerDetachedVenvSetupIntegration:
    """Integration tests verifying `R33ColabRunner` step 8b detached launch, polling, keepalive & fail-closed cleanup."""

    def _make_venv_cfg(
        self,
        tmp_path: Path,
        *,
        run_key: str,
        overrides: dict[str, Any] | None = None,
    ) -> tuple[RunnerConfig, list[Any], str]:
        repo, sha = _make_mini_git_repo(tmp_path)
        base_cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=run_key
        )
        params: dict[str, Any] = {
            **base_cfg.__dict__,
            "venv_setup_command": ("bash", "-c", "uv venv && uv pip install -r lock.txt"),
            "venv_setup_launch_timeout_s": 90.0,
            "venv_setup_poll_interval_s": 15.0,
            "venv_setup_timeout_s": 900.0,
            "venv_setup_keepalive_interval_s": 30.0,
            "status_error_session_check_threshold": 2,
        }
        if overrides:
            params.update(overrides)
        return RunnerConfig(**params), stage_items, sha

    def test_happy_path_polls_tolerates_transient_error_runs_keepalive_then_proceeds(
        self, tmp_path: Path
    ) -> None:
        cfg, stage_items, sha = self._make_venv_cfg(tmp_path, run_key="r33-vs-happy")
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 1.0},
                TransportError("transient_ws_drop_during_status_download"),
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 30.0},
                {"state": "completed", "pid": 9001, "rc": 0, "timed_out": False, "elapsed_s": 67.2},
            ],
            status_seq=[
                {"state": "completed", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "g-vs-happy"),
            stage_items=stage_items,
            session_name="sv-vs-happy",
        )
        assert res.status == "completed"
        assert len(transport.venv_launch_calls) == 1
        assert transport.venv_launch_calls[0]["timeout"] == 90.0
        assert transport.venv_status_downloads == 4
        # Poll 1 at t=0 (sleep 15), Poll 2 transient err at t=15 (sleep 15), Poll 3 at t=30 -> keepalive runs!
        assert len(transport.keepalive_calls) >= 1
        assert "run_probe.py" in transport.exec_scripts
        assert f"launch_{cfg.run_key}.py" in transport.exec_scripts
        assert transport.exec_scripts.index(VENV_SETUP_LAUNCH_SCRIPT_FILENAME) < transport.exec_scripts.index("run_probe.py")

        launched_events = _read_ledger_events(cfg.run_dir, "venv_setup_launched")
        completed_events = _read_ledger_events(cfg.run_dir, "venv_setup_completed")
        poll_err_events = _read_ledger_events(cfg.run_dir, "venv_setup_poll_error")
        ka_events = _read_ledger_events(cfg.run_dir, "poll_keepalive")
        assert len(launched_events) == 1
        assert len(completed_events) == 1 and completed_events[0]["rc"] == 0
        assert len(poll_err_events) == 1
        assert len(ka_events) >= 1 and ka_events[0]["ok"] is True

    def test_remote_failure_redacts_secrets_and_stops_vm(self, tmp_path: Path) -> None:
        secret_tok = "MY_SUPER_SECRET_TOKEN_9876543210"
        cfg, stage_items, sha = self._make_venv_cfg(
            tmp_path,
            run_key="r33-vs-fail",
            overrides={"extra_secrets_to_redact": (secret_tok,)},
        )
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 5.0},
                {
                    "state": "failed",
                    "pid": 9001,
                    "rc": 1,
                    "timed_out": False,
                    "elapsed_s": 22.0,
                    "error_tail": f"pip failed auth Bearer tok_abcdef1234567890 {secret_tok}",
                },
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(PinnedVenvError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "g-vs-fail"),
                stage_items=stage_items,
                session_name="sv-vs-fail",
            )
        msg = str(exc_info.value)
        assert "vm_venv_setup_failed:rc=1:timed_out=False:" in msg
        assert secret_tok not in msg
        assert "tok_abcdef1234567890" not in msg
        assert "REDACTED" in msg

        # Verify finally cleanup stopped VM, verified sessions empty, and cleared active_session.
        assert ("sv-vs-fail", False) in transport.stop_calls
        assert transport.active_sessions == []
        assert transport.sessions_checks >= 2
        assert "run_probe.py" not in transport.exec_scripts

        ledger_text = (cfg.run_dir / "cu_ledger.jsonl").read_text(encoding="utf-8")
        assert secret_tok not in ledger_text
        assert "tok_abcdef1234567890" not in ledger_text

        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is None

    def test_remote_failure_empty_error_tail_downloads_log_and_redacts(self, tmp_path: Path) -> None:
        secret_tok = "EXTRA_LOG_SECRET_XYZ12345"
        cfg, stage_items, sha = self._make_venv_cfg(
            tmp_path,
            run_key="r33-vs-logtail",
            overrides={"extra_secrets_to_redact": (secret_tok,)},
        )
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                {"state": "failed", "pid": 9001, "rc": 2, "timed_out": False, "error_tail": ""},
            ],
            venv_log_bytes=f"compiler crashed near {secret_tok}\n".encode("utf-8"),
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(PinnedVenvError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "g-vs-logtail"),
                stage_items=stage_items,
                session_name="sv-vs-logtail",
            )
        msg = str(exc_info.value)
        assert transport.venv_log_downloads == 1
        assert "compiler crashed near" in msg
        assert secret_tok not in msg
        assert ("sv-vs-logtail", False) in transport.stop_calls

    @pytest.mark.parametrize("bad_rc", [1, None, False])
    def test_completed_state_with_nonzero_or_invalid_rc_fails_closed(
        self, tmp_path: Path, bad_rc: Any
    ) -> None:
        cfg, stage_items, sha = self._make_venv_cfg(
            tmp_path, run_key=f"r33-vs-badrc-{str(bad_rc).lower()}"
        )
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                {"state": "completed", "pid": 9001, "rc": bad_rc, "timed_out": False, "error_tail": "bad_rc_detail"},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(PinnedVenvError, match=f"vm_venv_setup_failed:rc={bad_rc}:timed_out=False"):
            runner.run(
                auth_grant=_make_grant(cfg, f"g-vs-badrc-{bad_rc}"),
                stage_items=stage_items,
                session_name="sv-vs-badrc",
            )
        assert ("sv-vs-badrc", False) in transport.stop_calls
        assert "run_probe.py" not in transport.exec_scripts

    def test_download_errors_reaching_threshold_with_vm_gone_fails_fast_session_lost(
        self, tmp_path: Path
    ) -> None:
        cfg, stage_items, sha = self._make_venv_cfg(
            tmp_path,
            run_key="r33-vs-lost",
            overrides={"venv_setup_timeout_s": 900.0, "venv_setup_poll_interval_s": 15.0},
        )
        clock = FakeClock()
        alerts: list[Any] = []
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                TransportError("ws_drop_1"),
                TransportError("ws_drop_2"),
            ],
            vanish_on_venv_status_error_count=2,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        t_start = clock.monotonic()
        with pytest.raises(PinnedVenvError, match="vm_venv_setup_session_lost:sv-vs-lost"):
            runner.run(
                auth_grant=_make_grant(cfg, "g-vs-lost"),
                stage_items=stage_items,
                session_name="sv-vs-lost",
            )
        elapsed_sim = clock.monotonic() - t_start
        # Must fail fast (~15s), NOT wait for 900s venv_setup_timeout_s!
        assert elapsed_sim < 60.0
        assert transport.venv_status_downloads == 2
        assert any(a.code == "session_lost" for a in alerts)
        assert ("sv-vs-lost", True) in transport.stop_calls
        assert transport.active_sessions == []

    def test_keepalive_failure_shares_consecutive_error_counter_and_detects_session_lost(
        self, tmp_path: Path
    ) -> None:
        """Poll 1 download error (streak=1) + Poll 2 download ok & keepalive fail (streak=2) -> session_lost!"""
        cfg, stage_items, sha = self._make_venv_cfg(
            tmp_path,
            run_key="r33-vs-ka-lost",
            overrides={
                "venv_setup_poll_interval_s": 15.0,
                "venv_setup_keepalive_interval_s": 15.0,
                "venv_setup_timeout_s": 900.0,
                "status_error_session_check_threshold": 2,
            },
        )
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                TransportError("transient_download_1"),
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 15.0},
            ],
            keepalive_outcomes=[
                TransportError("kernel_dead_keepalive_fail"),
            ],
            vanish_on_keepalive_fail_count=1,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        t_start = clock.monotonic()
        with pytest.raises(
            PinnedVenvError,
            match="vm_venv_setup_session_lost:sv-vs-ka-lost:source=kernel_keepalive:consecutive_errors=2",
        ):
            runner.run(
                auth_grant=_make_grant(cfg, "g-vs-ka-lost"),
                stage_items=stage_items,
                session_name="sv-vs-ka-lost",
            )
        assert (clock.monotonic() - t_start) < 60.0
        assert len(transport.keepalive_calls) == 1
        assert ("sv-vs-ka-lost", True) in transport.stop_calls

    def test_overall_wall_timeout_stops_vm_and_fetches_redacted_log(self, tmp_path: Path) -> None:
        secret_tok = "WALL_TIMEOUT_SECRET_777888"
        cfg, stage_items, sha = self._make_venv_cfg(
            tmp_path,
            run_key="r33-vs-timeout",
            overrides={
                "venv_setup_poll_interval_s": 20.0,
                "venv_setup_timeout_s": 50.0,
                "venv_setup_keepalive_interval_s": 30.0,
                "extra_secrets_to_redact": (secret_tok,),
            },
        )
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 10.0},
            ],
            venv_log_bytes=f"still compiling scikit-learn-extra {secret_tok}\n".encode("utf-8"),
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(PinnedVenvError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "g-vs-timeout"),
                stage_items=stage_items,
                session_name="sv-vs-timeout",
            )
        msg = str(exc_info.value)
        assert "vm_venv_setup_failed:rc=None:timed_out=True:" in msg
        assert "still compiling scikit-learn-extra" in msg
        assert secret_tok not in msg
        assert transport.venv_log_downloads == 1
        assert len(transport.keepalive_calls) >= 1
        assert ("sv-vs-timeout", False) in transport.stop_calls
        assert transport.active_sessions == []

    @pytest.mark.parametrize(
        "launch_outcome",
        [
            (0, False, "plain text without json sentinel\n", ""),
            (0, False, json.dumps({"ok": False, "error": "boom"}), ""),
            (1, False, "", "supervisor failed Bearer tok_leak1234567890"),
            (None, True, "", "launch_exec_timed_out"),
            TransportError("ws_dropped_at_launch Bearer tok_leak1234567890"),
        ],
    )
    def test_launch_failure_or_missing_sentinel_raises_and_stops_vm(
        self, tmp_path: Path, launch_outcome: Any
    ) -> None:
        cfg, stage_items, sha = self._make_venv_cfg(tmp_path, run_key="r33-vs-launch-fail")
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_launch_outcome=launch_outcome,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(PinnedVenvError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "g-vs-launch-fail"),
                stage_items=stage_items,
                session_name="sv-vs-launch-fail",
            )
        msg = str(exc_info.value)
        assert "vm_venv_setup_launch_failed:" in msg
        assert "tok_leak1234567890" not in msg
        # Card #1040 CR r2 SA Ruling #2: timeout within first 60s post-connect performs 1 idempotent
        # remote-status check before deciding whether to retry (never enters `_poll_venv_setup`).
        is_launch_timeout = isinstance(launch_outcome, tuple) and bool(launch_outcome[1])
        if is_launch_timeout:
            assert transport.venv_status_downloads <= 1
        else:
            assert transport.venv_status_downloads == 0
        ledger_path = cfg.run_dir / "cu_ledger.jsonl"
        if ledger_path.is_file():
            events = [json.loads(ln).get("event") for ln in ledger_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
            assert "venv_setup_launched" not in events
        assert ("sv-vs-launch-fail", False) in transport.stop_calls
        assert transport.active_sessions == []
        assert "run_probe.py" not in transport.exec_scripts

    def test_keepalive_timeout_and_transient_status_error_recover_when_vm_alive(
        self, tmp_path: Path
    ) -> None:
        """F1b: keepalive `colab exec` hang/WebSocket drop + transient HTTP 502 recover -> `run_probe.py`."""
        cfg, stage_items, sha = self._make_venv_cfg(
            tmp_path,
            run_key="r33-vs-ka-recover",
            overrides={
                "venv_setup_poll_interval_s": 15.0,
                "venv_setup_keepalive_interval_s": 15.0,
                "keepalive_timeout_s": 30,
                "venv_setup_timeout_s": 900.0,
                "status_error_session_check_threshold": 2,
            },
        )
        clock = FakeClock()
        transport = VenvSetupFakeTransport(
            venv_status_seq=[
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 1.0},
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 15.0},
                TransportError("transient_http_502"),
                {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 75.0},
                {"state": "completed", "pid": 9001, "rc": 0, "timed_out": False, "elapsed_s": 90.0},
            ],
            keepalive_outcomes=[
                (None, True, "", "Connection was lost."),
                (0, False, "r33_keepalive_ok\n", ""),
            ],
            status_seq=[
                {"state": "completed", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        t_start = clock.monotonic()
        res = runner.run(
            auth_grant=_make_grant(cfg, "g-vs-ka-recover"),
            stage_items=stage_items,
            session_name="sv-vs-ka-recover",
        )
        elapsed_sim = clock.monotonic() - t_start

        assert res.status == "completed"
        assert "run_probe.py" in transport.exec_scripts
        assert f"launch_{cfg.run_key}.py" in transport.exec_scripts
        assert transport.exec_scripts.index(VENV_SETUP_LAUNCH_SCRIPT_FILENAME) < transport.exec_scripts.index(
            "run_probe.py"
        )
        assert transport.venv_status_downloads == 5
        assert len(transport.keepalive_calls) == 2

        # Deterministic FakeClock bound: 4 poll sleeps (4*15s) + 1 keepalive timeout (30s) = 90s << 900s.
        expected_max_elapsed = 4 * cfg.venv_setup_poll_interval_s + float(cfg.keepalive_timeout_s)
        assert elapsed_sim <= expected_max_elapsed
        assert elapsed_sim < cfg.venv_setup_timeout_s

        ka_events = _read_ledger_events(cfg.run_dir, "poll_keepalive")
        poll_err_events = _read_ledger_events(cfg.run_dir, "venv_setup_poll_error")
        completed_events = _read_ledger_events(cfg.run_dir, "venv_setup_completed")
        session_lost_events = _read_ledger_events(cfg.run_dir, "venv_setup_session_lost")

        assert len(ka_events) == 2
        assert ka_events[0]["ok"] is False
        assert ka_events[0]["timed_out"] is True
        assert ka_events[0]["elapsed_s"] <= float(cfg.keepalive_timeout_s)
        assert ka_events[1]["ok"] is True
        assert ka_events[1]["timed_out"] is False
        assert len(poll_err_events) == 1
        assert poll_err_events[0]["consecutive_errors"] == 2
        assert len(completed_events) == 1 and completed_events[0]["rc"] == 0
        assert session_lost_events == []
        # Streak reached threshold=2 on Poll 3, verifying list_sessions() saw VM still alive before recovering.
        assert transport.sessions_checks >= 3
