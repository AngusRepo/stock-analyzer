"""Card #924 tests: signal-safe `create_session` + strict own-VM ownership across all 3 paths (0 CU, offline).

Covers SPEC (`output/r33-colab-runner-vm-ownership-20261223/SPEC.md`):
1. Signal-safe `create_session` with a real fake Colab HTTP server supporting `background_assign_on_kill`:
   - If `colab new` is killed mid-allocation, the fake server STILL finishes provisioning the VM in
     the background as an unnamed `[?]` VM (reproducing the exact Card #914 r3 leak).
   - Tests SIGTERM, SIGTERM + follow-up SIGHUP (during wait AND teardown), and SIGINT (Ctrl-C to
     the runner's process group) during `create_session`: asserts `colab new` is NOT killed,
     0 own VMs remain on the server, foreign VMs remain untouched, `session_state.json` &
     `cu_ledger.jsonl` are updated, and the runner exits non-zero cleanly.
   - Also tests `create_session` signal + CLI timeout where server materializes unnamed `[?]`:
     unnamed `[?]` is kept alive untouched, recorded `unconfirmed`, and exits non-zero.
2. Foreign unnamed `[?]` VMs during 503 retry (L4, T4, and both L4 + T4 simultaneously):
   - Both L4 and T4 unnamed `[?]` VMs are kept alive untouched (0 `stop` calls), marked `unconfirmed`
     (`未確認`) with full endpoint list in `session_state.json` and `cu_ledger.jsonl`, alert emitted,
     retries halted, and `UnconfirmedVmError` raised.
3. No background retries once `unconfirmed` is recorded + poller/board visibility:
   - Subsequent `run()` refuses immediately before `colab new` with 0 grant burn.
   - `c3_worker` + `ColabPoller` surfaces exact `unconfirmed` reason & endpoints to confirmation card
     and Discord, halting background retries.
4. Strict own-VM ownership (`name == session_name` OR `endpoint == recorded_endpoint`) applied
   uniformly across ALL 3 paths:
   - Path 1: Startup crash recovery (`active_session` & `pending_session`, own name + recorded endpoint
     stopped, foreign named & pre-existing `[?]` untouched, new unowned `[?]` kept & marked `unconfirmed`).
   - Path 2: Pre-retry check before attempt >= 2 (during 30-min L4 wait sleep, new L4/T4 `[?]` halts
     retry before second `colab new`).
   - Path 3: Teardown (recorded own endpoint stopped even if name lost, foreign named untouched,
     new unowned `[?]` kept alive, OOF manifest & CU preserved, marked `unconfirmed`, CLI exits non-zero).
"""
from __future__ import annotations

from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import threading
import time
from typing import Any

import pytest

from scripts.r33_colab.poller.auth_store import AuthStateStore, PollerRunRecord
from scripts.r33_colab.poller.poller import (
    ColabPoller,
    PollCycleReport,
    RunnerAlert,
    RunnerStatus,
)
from scripts.r33_colab.runner import (
    ColabSessionEntry,
    ColabTransport,
    ColabUsageSnapshot,
    L4UnavailableError,
    R33ColabRunner,
    SessionOwnershipPartition,
    UnconfirmedVmError,
    cli_main,
    sha256_bytes,
)
from scripts.r33_colab.runner.tests.test_card915_sibling_cu_cap import (
    _build_cli_run_argv,
    _write_cli_run_files,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)


def _read_ledger_events(run_dir: Path) -> list[dict[str, Any]]:
    ledger_path = run_dir / "cu_ledger.jsonl"
    if not ledger_path.is_file():
        return []
    return [
        json.loads(line)
        for line in ledger_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


class FakeColabServer:
    """Offline local HTTP fake Colab backend supporting `background_assign_on_kill` mode (0 CU)."""

    def __init__(
        self,
        *,
        assign_delay_s: float = 0.45,
        stop_delay_s: float = 0.0,
        background_assign_on_kill: bool = True,
        hang_assign: bool = False,
        hang_assign_creates_unnamed_after_s: float | None = None,
        timeout_then_late_assign_after_s: float | None = None,
        timeout_then_late_assign_named: bool = True,
        fail_stop_count: int = 0,
        initial_vms: list[dict[str, str]] | None = None,
        marker_dir: Path | None = None,
    ) -> None:
        self.assign_delay_s = float(assign_delay_s)
        self.stop_delay_s = float(stop_delay_s)
        self.background_assign_on_kill = bool(background_assign_on_kill)
        self.hang_assign = bool(hang_assign)
        self.hang_assign_creates_unnamed_after_s = hang_assign_creates_unnamed_after_s
        self.timeout_then_late_assign_after_s = timeout_then_late_assign_after_s
        self.timeout_then_late_assign_named = bool(timeout_then_late_assign_named)
        self.fail_stop_count = int(fail_stop_count)
        self._stop_fail_remaining = int(fail_stop_count)
        self.marker_dir = marker_dir

        self._lock = threading.Lock()
        self._seq = 0
        self.vms: list[dict[str, str]] = [dict(v) for v in (initial_vms or [])]
        self.events: list[dict[str, Any]] = []
        self.assign_started = threading.Event()
        self.stop_started = threading.Event()
        self._bg_threads: list[threading.Thread] = []

        server_ref = self

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length > 0 else b"{}"
                return json.loads(raw.decode("utf-8"))

            def _send_json(self, code: int, payload: dict[str, Any]) -> None:
                body = json.dumps(payload).encode("utf-8")
                try:
                    self.send_response(code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def do_GET(self) -> None:
                if self.path == "/sessions":
                    with server_ref._lock:
                        snapshot = [dict(v) for v in server_ref.vms]
                    self._send_json(200, {"sessions": snapshot})
                    return
                if self.path == "/usage":
                    with server_ref._lock:
                        active_count = len(server_ref.vms)
                    self._send_json(
                        200,
                        {
                            "balance_cu": 2467.06,
                            "rate_cu_hr": round(2.73 * active_count, 2),
                            "active_assignments": active_count,
                        },
                    )
                    return
                self._send_json(404, {"error": "not_found"})

            def do_POST(self) -> None:
                body = self._read_json()
                if self.path == "/assign":
                    req_name = str(body.get("session_name") or "").strip()
                    req_gpu = str(body.get("gpu") or "L4").strip().upper()
                    with server_ref._lock:
                        server_ref._seq += 1
                        ep = f"m-s-fakesrv-{server_ref._seq:04d}"
                        server_ref.events.append(
                            {"op": "assign_start", "session_name": req_name, "endpoint": ep, "gpu": req_gpu}
                        )
                    server_ref.assign_started.set()
                    if server_ref.marker_dir is not None:
                        (server_ref.marker_dir / "assign_started").write_text(ep, encoding="utf-8")

                    if server_ref.timeout_then_late_assign_after_s is not None:
                        delay = float(server_ref.timeout_then_late_assign_after_s)
                        if server_ref.assign_delay_s > 0:
                            time.sleep(server_ref.assign_delay_s)
                        if delay >= 0.0:
                            late_name = req_name if server_ref.timeout_then_late_assign_named else "?"

                            def _late_after_timeout() -> None:
                                time.sleep(delay)
                                with server_ref._lock:
                                    server_ref.vms.append(
                                        {
                                            "name": late_name,
                                            "endpoint": ep,
                                            "hardware": req_gpu,
                                            "origin": "timeout_then_late_assign",
                                        }
                                    )
                                    server_ref.events.append(
                                        {
                                            "op": "late_provisioned_after_timeout",
                                            "name": late_name,
                                            "endpoint": ep,
                                            "gpu": req_gpu,
                                        }
                                    )

                            t = threading.Thread(target=_late_after_timeout, daemon=True)
                            t.start()
                            server_ref._bg_threads.append(t)
                        self._send_json(
                            504,
                            {"error": f"Allocation request for {req_gpu} timed out"},
                        )
                        return

                    if server_ref.hang_assign:
                        if server_ref.hang_assign_creates_unnamed_after_s is not None:
                            delay = float(server_ref.hang_assign_creates_unnamed_after_s)

                            def _late_unnamed() -> None:
                                time.sleep(delay)
                                with server_ref._lock:
                                    server_ref.vms.append(
                                        {"name": "?", "endpoint": ep, "hardware": req_gpu, "origin": "assign_hang"}
                                    )
                                    server_ref.events.append(
                                        {"op": "bg_provisioned_unnamed", "endpoint": ep, "gpu": req_gpu}
                                    )

                            t = threading.Thread(target=_late_unnamed, daemon=True)
                            t.start()
                            server_ref._bg_threads.append(t)
                        # Hang until client times out or disconnects.
                        time.sleep(30.0)
                        self._send_json(504, {"error": "hang_timeout"})
                        return

                    # Background server-side provisioning: even if the CLI child is killed mid-request,
                    # the backend STILL materializes the VM on the server!
                    ready = threading.Event()

                    def _provision_bg() -> None:
                        time.sleep(server_ref.assign_delay_s)
                        with server_ref._lock:
                            # Materialized on server initially as unnamed `[?]` until CLI binds session name!
                            server_ref.vms.append(
                                {
                                    "name": "?",
                                    "endpoint": ep,
                                    "hardware": req_gpu,
                                    "origin": f"assign:{req_name}",
                                }
                            )
                            server_ref.events.append(
                                {"op": "provisioned_on_server", "endpoint": ep, "req_name": req_name, "gpu": req_gpu}
                            )
                        ready.set()

                    if server_ref.background_assign_on_kill:
                        t = threading.Thread(target=_provision_bg, daemon=True)
                        t.start()
                        server_ref._bg_threads.append(t)
                        ready.wait(timeout=max(5.0, server_ref.assign_delay_s + 2.0))
                    else:
                        _provision_bg()

                    self._send_json(200, {"endpoint": ep, "session_name": req_name, "gpu": req_gpu})
                    return

                if self.path == "/bind_name":
                    req_name = str(body.get("session_name") or "").strip()
                    ep = str(body.get("endpoint") or "").strip()
                    with server_ref._lock:
                        for vm in server_ref.vms:
                            if vm["endpoint"] == ep:
                                vm["name"] = req_name
                        server_ref.events.append(
                            {"op": "bind_name", "session_name": req_name, "endpoint": ep}
                        )
                    self._send_json(200, {"ok": True, "endpoint": ep, "session_name": req_name})
                    return

                if self.path == "/stop":
                    target = str(body.get("target") or "").strip()
                    with server_ref._lock:
                        server_ref.events.append({"op": "stop_start", "target": target})
                    server_ref.stop_started.set()
                    if server_ref.marker_dir is not None:
                        (server_ref.marker_dir / "stop_started").write_text(target, encoding="utf-8")
                    if server_ref.stop_delay_s > 0:
                        time.sleep(server_ref.stop_delay_s)
                    with server_ref._lock:
                        if server_ref._stop_fail_remaining > 0:
                            server_ref._stop_fail_remaining -= 1
                            server_ref.events.append(
                                {"op": "stop_injected_error", "target": target}
                            )
                            self._send_json(500, {"error": f"transient_stop_error:{target}"})
                            return
                        before = len(server_ref.vms)
                        server_ref.vms = [
                            vm
                            for vm in server_ref.vms
                            if vm["name"] != target and vm["endpoint"] != target
                        ]
                        removed = before - len(server_ref.vms)
                        server_ref.events.append(
                            {"op": "stop_done", "target": target, "removed": removed}
                        )
                    if removed == 0:
                        self._send_json(404, {"error": f"Session '{target}' not found."})
                    else:
                        self._send_json(200, {"ok": True, "removed": removed})
                    return

                self._send_json(404, {"error": "not_found"})

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self.port = int(self._httpd.server_address[1])
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    def start(self) -> FakeColabServer:
        self._thread.start()
        return self

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        for t in self._bg_threads:
            t.join(timeout=2.0)

    def snapshot_vms(self) -> list[dict[str, str]]:
        with self._lock:
            return [dict(v) for v in self.vms]

    def snapshot_events(self) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(e) for e in self.events]

    def write_cli_wrapper(self, path: Path) -> Path:
        """Write an executable fake `colab` CLI script talking to this local fake HTTP server."""
        script = f"""#!{sys.executable}
import json
import sys
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:{self.port}"

def req(method, route, payload=None, timeout=60.0):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {{"Content-Type": "application/json"}} if data is not None else {{}}
    r = urllib.request.Request(BASE + route, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(raw)
        except Exception:
            return exc.code, {{"error": raw}}

args = sys.argv[1:]
if not args:
    sys.exit(2)
cmd = args[0]

if cmd == "new":
    sess = ""
    gpu = "L4"
    i = 1
    while i < len(args):
        if args[i] in ("-s", "--session") and i + 1 < len(args):
            sess = args[i + 1]
            i += 2
        elif args[i] == "--gpu" and i + 1 < len(args):
            gpu = args[i + 1]
            i += 2
        else:
            i += 1
    code, doc = req("POST", "/assign", {{"session_name": sess, "gpu": gpu}}, timeout=120.0)
    if code != 200:
        print(f"[colab] Allocation failed: {{doc.get('error', code)}}", file=sys.stderr)
        sys.exit(1)
    ep = doc["endpoint"]
    req("POST", "/bind_name", {{"session_name": sess, "endpoint": ep}}, timeout=30.0)
    print(f"[colab] Creating session '{{sess}}'...")
    print(f"[colab] Session READY ({{ep}}).")
    sys.exit(0)

if cmd == "stop":
    target = ""
    for i in range(1, len(args) - 1):
        if args[i] in ("-s", "--session"):
            target = args[i + 1]
    code, doc = req("POST", "/stop", {{"target": target}}, timeout=60.0)
    if code != 200:
        print(f"[colab] {{doc.get('error', 'stop_failed')}}", file=sys.stderr)
        sys.exit(1)
    print(f"[colab] Stopping session '{{target}}'...")
    print("[colab] Session terminated.")
    sys.exit(0)

if cmd == "sessions":
    code, doc = req("GET", "/sessions", timeout=30.0)
    if code != 200:
        sys.exit(1)
    vms = doc.get("sessions") or []
    if not vms:
        print("[colab] No active sessions found on server.")
        sys.exit(0)
    for vm in vms:
        print(f"[{{vm['name']}}] {{vm['endpoint']}} | Hardware: {{vm.get('hardware', 'L4')}} | Shape: STANDARD | Variant: GPU")
    sys.exit(0)

if cmd == "usage":
    code, doc = req("GET", "/usage", timeout=30.0)
    if code != 200:
        sys.exit(1)
    print(f"Current balance: {{doc['balance_cu']:.2f}} compute units")
    print(f"Usage rate: {{doc['rate_cu_hr']:.2f}}/hr")
    print(f"Active assignments: {{doc['active_assignments']}}")
    sys.exit(0)

print(f"unsupported_cmd:{{cmd}}", file=sys.stderr)
sys.exit(2)
"""
        path.write_text(script, encoding="utf-8")
        path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        return path


def _wait_for_file(
    path: Path,
    timeout_s: float = 10.0,
    *,
    proc: subprocess.Popen[str] | None = None,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.is_file():
            return True
        if proc is not None and proc.poll() is not None:
            out, err = proc.communicate(timeout=2.0)
            raise AssertionError(
                f"child exited early while waiting for {path.name}: rc={proc.returncode}\n"
                f"stdout={out}\nstderr={err}"
            )
        time.sleep(0.02)
    return False


class TestCard924SignalSafeCreateSession:
    """SPEC §2.1 & §3: SIGTERM, SIGTERM+SIGHUP, and SIGINT (Ctrl-C) during `create_session` leave 0 own VMs."""

    @pytest.mark.parametrize(
        "signal_mode",
        ["sigterm", "sigterm_then_sighup", "sigint_ctrl_c_pgrp"],
    )
    def test_signal_during_create_session_waits_for_colab_new_stops_own_vm_updates_state_and_ledger(
        self, tmp_path: Path, signal_mode: str
    ) -> None:
        """Real subprocess + fake server (`background_assign_on_kill=True`):
        - SIGTERM, SIGTERM+SIGHUP (including follow-up during teardown), and SIGINT (Ctrl-C to pgrp)
        - MUST NOT kill `colab new`, MUST stop own VM (0 own VMs left), MUST leave foreign VM untouched,
          MUST update `session_state.json` & `cu_ledger.jsonl`, and MUST exit non-zero cleanly!
        """
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-sig-{signal_mode}"
        )
        grant_path, manifest_path = _write_cli_run_files(
            tmp_path, cfg, stage_items, grant_id=f"grant-sig-{signal_mode}"
        )
        marker_dir = tmp_path / "markers"
        marker_dir.mkdir(parents=True, exist_ok=True)
        stop_delay = 0.25 if signal_mode == "sigterm_then_sighup" else 0.0
        server = FakeColabServer(
            assign_delay_s=0.45,
            stop_delay_s=stop_delay,
            background_assign_on_kill=True,
            initial_vms=[{"name": "g5-stage1", "endpoint": "m-s-foreign-keep", "hardware": "L4"}],
            marker_dir=marker_dir,
        ).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            argv = _build_cli_run_argv(
                cfg,
                sibling_roots=(),
                colab_bin=fake_colab,
                grant_path=grant_path,
                manifest_path=manifest_path,
                session_name=f"sv-sig-{signal_mode}",
            )
            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4])
            # S4: Explicitly restore SIGINT -> Python's `default_int_handler` and SIGHUP/SIGTERM -> SIG_DFL
            # in the child before entering runner CLI so signal tests pass even when pytest itself runs
            # in a background shell where SIGINT/SIGHUP may be inherited as SIG_IGN!
            child_cmd = [
                sys.executable,
                "-c",
                (
                    "import signal, sys; "
                    "signal.signal(signal.SIGINT, signal.default_int_handler); "
                    "signal.signal(signal.SIGHUP, signal.SIG_DFL); "
                    "signal.signal(signal.SIGTERM, signal.SIG_DFL); "
                    "from scripts.r33_colab.runner.cli import main; "
                    "raise SystemExit(main(sys.argv[1:]))"
                ),
                *argv,
            ]
            proc = subprocess.Popen(
                child_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
                start_new_session=True,
            )
            try:
                assert _wait_for_file(marker_dir / "assign_started", timeout_s=10.0), (
                    "runner never entered colab new /assign"
                )
                # Send termination signal RIGHT IN THE MIDDLE of `colab new`!
                if signal_mode == "sigterm":
                    os.kill(proc.pid, signal.SIGTERM)
                elif signal_mode == "sigterm_then_sighup":
                    os.kill(proc.pid, signal.SIGTERM)
                    time.sleep(0.08)
                    # Follow-up SIGHUP while awaiting `colab new`!
                    os.kill(proc.pid, signal.SIGHUP)
                    # And another SIGHUP during `colab stop` teardown!
                    if _wait_for_file(marker_dir / "stop_started", timeout_s=5.0):
                        os.kill(proc.pid, signal.SIGHUP)
                elif signal_mode == "sigint_ctrl_c_pgrp":
                    # Simulate real terminal Ctrl-C: SIGINT sent to the runner's entire process group!
                    os.killpg(proc.pid, signal.SIGINT)

                stdout, stderr = proc.communicate(timeout=15.0)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5.0)

            # 1. Clean non-zero exit (NOT killed by raw signal -15 / -1 / -2!).
            assert proc.returncode == 1, f"expected clean exit 1, got rc={proc.returncode}, stderr={stderr}"
            err_doc = json.loads(stderr.strip().splitlines()[-1])
            assert err_doc["ok"] is False
            assert err_doc["status"] == "interrupted"

            # 2. `colab new` was NOT killed — bind_name succeeded, then stop_done removed our own VM!
            events = server.snapshot_events()
            assert any(e.get("op") == "bind_name" for e in events), f"colab new was killed early! events={events}"
            assert any(
                e.get("op") == "stop_done" and e.get("removed") == 1 for e in events
            ), f"own VM was not stopped! events={events}"

            # 3. ZERO own VMs remain on server, while foreign `g5-stage1` is completely untouched!
            remaining_vms = server.snapshot_vms()
            assert remaining_vms == [
                {"name": "g5-stage1", "endpoint": "m-s-foreign-keep", "hardware": "L4"}
            ], f"own VM leaked or foreign VM touched: {remaining_vms}"

            # 4. `session_state.json` & `cu_ledger.jsonl` updated cleanly!
            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["pending_session"] is None
            assert state["active_session"] is None
            assert state["vm_verification_status"] == "confirmed"
            assert state["last_interrupted_create"]["session_name"] == f"sv-sig-{signal_mode}"
            assert f"sv-sig-{signal_mode}" in state["last_interrupted_create"]["own_targets_stopped"]
            assert state["last_interrupted_create"]["own_still_alive"] == []

            ledger_events = _read_ledger_events(cfg.run_dir)
            intr_events = [e for e in ledger_events if e.get("event") == "session_create_interrupted"]
            assert len(intr_events) == 1
            assert intr_events[0]["verification_status"] == "confirmed"
            assert f"sv-sig-{signal_mode}" in intr_events[0]["own_targets_stopped"]
        finally:
            server.close()

    def test_sigterm_during_hanging_colab_new_times_out_and_marks_unnamed_unconfirmed_without_stopping(
        self, tmp_path: Path
    ) -> None:
        """If SIGTERM arrives while `colab new` hangs past timeout and an unnamed `[?]` appears on server,
        we wait up to timeout, NEVER stop the unnamed `[?]`, record `unconfirmed` in state & ledger, and exit non-zero."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-sig-hang"
        )
        marker_dir = tmp_path / "markers"
        marker_dir.mkdir(parents=True, exist_ok=True)
        server = FakeColabServer(
            hang_assign=True,
            hang_assign_creates_unnamed_after_s=0.15,
            marker_dir=marker_dir,
        ).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            transport = ColabTransport(colab_bin=str(fake_colab), cli_timeout_s=0.6)
            received_alerts = []
            runner = R33ColabRunner(cfg, transport, on_alert=received_alerts.append)

            def _send_sigterm() -> None:
                assert _wait_for_file(marker_dir / "assign_started", timeout_s=5.0)
                os.kill(os.getpid(), signal.SIGTERM)

            t = threading.Thread(target=_send_sigterm, daemon=True)
            t.start()
            with pytest.raises(UnconfirmedVmError) as exc_info:
                runner.run(
                    auth_grant=_make_grant(cfg, "grant-sig-hang"),
                    stage_items=stage_items,
                    session_name="sv-sig-hang",
                )
            t.join(timeout=5.0)

            # Unnamed `[?]` VM MUST still be alive on server (NOT auto-stopped on timeout!).
            remaining = server.snapshot_vms()
            assert len(remaining) == 1
            assert remaining[0]["name"] == "?"
            ep = remaining[0]["endpoint"]
            assert exc_info.value.verification_status == "unconfirmed"
            assert exc_info.value.unconfirmed_endpoints == (ep,)
            assert not any(e.get("op") == "stop_start" for e in server.snapshot_events())

            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["vm_verification_status"] == "unconfirmed"
            assert state["unconfirmed_vm"]["endpoints"] == [ep]
            # CR r1 F2: uncertain create_session MUST KEEP `pending_session` intact!
            assert state["pending_session"] is not None
            assert state["pending_session"]["session_name"] == "sv-sig-hang"

            ledger_events = _read_ledger_events(cfg.run_dir)
            assert any(
                e.get("event") == "unconfirmed_unnamed_vm"
                and e.get("verification_status") == "unconfirmed"
                and e.get("unconfirmed_endpoints") == [ep]
                for e in ledger_events
            )
            assert any(a.code == "unconfirmed_unnamed_vm_detected" for a in received_alerts)
        finally:
            server.close()


class TestCard924ForeignUnnamedDuring503RetryAndHalt:
    """SPEC §2.3, §2.4 & §3: 503 retry seeing foreign unnamed `[?]` (L4, T4, or both) keeps them alive, marks `unconfirmed`, halts retries."""

    @pytest.mark.parametrize(
        "label,raw_sessions_lines,expected_endpoints",
        [
            (
                "l4_unnamed",
                "[?] m-s-wei-browser-l4 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n",
                ["m-s-wei-browser-l4"],
            ),
            (
                "t4_unnamed",
                "[?] m-s-wei-browser-t4 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n",
                ["m-s-wei-browser-t4"],
            ),
            (
                "both_l4_and_t4_unnamed",
                (
                    "[?] m-s-wei-browser-l4 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n"
                    "[?] m-s-wei-browser-t4 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n"
                ),
                ["m-s-wei-browser-l4", "m-s-wei-browser-t4"],
            ),
        ],
    )
    def test_503_retry_keeps_foreign_unnamed_l4_and_t4_alive_marks_unconfirmed_and_halts_retries(
        self,
        tmp_path: Path,
        label: str,
        raw_sessions_lines: str,
        expected_endpoints: list[str],
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-503-{label}"
        )
        clock = FakeClock()
        received_alerts = []

        # Parse real colab-cli output lines via `ColabTransport` parser to verify L4/T4 real format.
        from scripts.r33_colab.runner.transport import parse_colab_sessions_entries

        parsed_entries = parse_colab_sessions_entries(raw_sessions_lines)
        assert [e.endpoint for e in parsed_entries] == expected_endpoints
        assert all(e.is_unnamed_orphan for e in parsed_entries)

        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("Backend returned HTTP 503 while allocating L4"),
                "ok",
            ],
            list_sessions_seq=[
                [],                      # preflight: empty
                list(expected_endpoints), # 503 readback: foreign unnamed L4 / T4 appeared!
            ],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = list(expected_endpoints)

        grant1 = _make_grant(cfg, f"grant-503-{label}-1")
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(auth_grant=grant1, stage_items=stage_items, session_name=f"sv-503-{label}")

        # 1. ALL foreign unnamed VMs (L4 and/or T4) are kept alive untouched!
        assert transport.stop_calls == []
        for ep in expected_endpoints:
            assert ep in transport.active_sessions

        # 2. Retries halted after attempt 1; result marked `unconfirmed` (`未確認`).
        assert len(transport.new_calls) == 1
        assert exc_info.value.verification_status == "unconfirmed"
        assert list(exc_info.value.unconfirmed_endpoints) == expected_endpoints
        assert exc_info.value.path == "pre_retry"

        # 3. `session_state.json`, `cu_ledger.jsonl`, and `AlertEvent` all record `unconfirmed` + endpoints.
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"]["status"] == "unconfirmed"
        assert state["unconfirmed_vm"]["label_zh"] == "未確認"
        assert state["unconfirmed_vm"]["endpoints"] == expected_endpoints
        # CR r2 F2: keep `pending_session` intact when unconfirmed!
        assert state["pending_session"] is not None

        ledger_events = _read_ledger_events(cfg.run_dir)
        unconfirmed_events = [e for e in ledger_events if e.get("event") == "unconfirmed_unnamed_vm"]
        assert len(unconfirmed_events) == 1
        assert unconfirmed_events[0]["verification_status"] == "unconfirmed"
        assert unconfirmed_events[0]["unconfirmed_endpoints"] == expected_endpoints

        alerts = [a for a in received_alerts if a.code == "unconfirmed_unnamed_vm_detected"]
        assert len(alerts) == 1
        assert alerts[0].details["verification_status"] == "unconfirmed"
        assert alerts[0].details["unconfirmed_endpoints"] == expected_endpoints
        for ep in expected_endpoints:
            assert ep in alerts[0].message

        # 4. Requirement 4: Subsequent run attempt with brand-new grant MUST NOT retry in background!
        grant2 = _make_grant(cfg, f"grant-503-{label}-2")
        t2 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        alerts2 = []
        r2 = R33ColabRunner(
            cfg,
            t2,
            on_alert=alerts2.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(auth_grant=grant2, stage_items=stage_items, session_name=f"sv-503-{label}-retry")
        assert t2.new_calls == []
        assert t2.stop_calls == []
        assert grant2.consumed is False
        assert any(a.code == "unconfirmed_vm_blocks_retry" for a in alerts2)

    def test_pre_retry_check_before_attempt_2_catches_unnamed_vm_appeared_during_sleep(
        self, tmp_path: Path
    ) -> None:
        """Path 2 (pre-retry check): attempt 1 503 readback clean -> sleeps 30m -> unnamed `[?]` appears
        during sleep -> pre-retry check BEFORE attempt 2 halts without calling `colab new` a 2nd time!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-preretry-sleep"
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                "ok",
            ],
            list_sessions_seq=[
                [],                      # preflight
                [],                      # attempt 1 503 readback (clean -> sleeps 30m)
                ["m-s-appeared-in-sleep"],  # pre-retry check BEFORE attempt 2!
            ],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["m-s-appeared-in-sleep"]
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "grant-preretry-sleep"),
                stage_items=stage_items,
                session_name="sv-preretry-sleep",
            )

        assert len(transport.new_calls) == 1  # Attempt 2 NEVER called!
        assert transport.stop_calls == []
        assert "m-s-appeared-in-sleep" in transport.active_sessions
        assert exc_info.value.unconfirmed_endpoints == ("m-s-appeared-in-sleep",)
        assert exc_info.value.path == "pre_retry"

    def test_poller_and_board_display_unconfirmed_reason_and_endpoints(self, tmp_path: Path) -> None:
        """Requirement 4: poller + GitHub confirmation card + Discord receive exact `unconfirmed` reason & endpoints."""
        posted_comments: list[tuple[int, str]] = []
        discord_msgs: list[str] = []

        class _FakeBoard:
            def post_issue_comment(self, issue_number: int, body: str) -> None:
                posted_comments.append((issue_number, body))

            def mark_issue_done(
                self, issue_number: int, *, project_item_id: str | None = None, close_issue: bool = True
            ) -> None:
                return

        class _FakeDiscord:
            def send_message(self, content: str) -> None:
                discord_msgs.append(content)

        class _Dummy:
            def write_json(self, path: str, payload: dict[str, Any]) -> None:
                return

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-poller-unconf"
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable")],
            list_sessions_seq=[[], ["m-s-wei-l4-board"]],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["m-s-wei-l4-board"]
        collected_alerts = []
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=collected_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "grant-poller-unconf"),
                stage_items=stage_items,
                session_name="sv-poller-unconf",
            )

        # Feed real emitted AlertEvents + UnconfirmedVmError detail into ColabPoller!
        store = AuthStateStore(tmp_path / "poller_state.json")
        rec = PollerRunRecord(
            run_key=cfg.run_key,
            cohort_id=cfg.cohort_id,
            request_kind="oof",
            request_path=f"walk_forward/oof_cohorts/{cfg.cohort_id}/oof_request.json",
            request_sha256=cfg.request_sha256,
            issue_number=924,
            issue_url="https://github.com/AngusRepo/stockvision-board/issues/924",
            status="running",
            active_session_id="sv-poller-unconf",
        )
        store.upsert_run(rec)
        poller = ColabPoller(
            gcs_store=_Dummy(),  # type: ignore[arg-type]
            board_client=_FakeBoard(),  # type: ignore[arg-type]
            discord_notifier=_FakeDiscord(),  # type: ignore[arg-type]
            runner_client=_Dummy(),  # type: ignore[arg-type]
            auth_store=store,
            keychain=_Dummy(),  # type: ignore[arg-type]
        )
        report = PollCycleReport()
        runner_alerts = tuple(
            RunnerAlert(
                seq=idx,
                code=a.code,
                message=a.message,
                session_name=a.session_name,
            )
            for idx, a in enumerate(collected_alerts, start=1)
        )
        status_obj = RunnerStatus(
            session_id="sv-poller-unconf",
            status="failed",
            detail=f"{type(exc_info.value).__name__}:{exc_info.value}",
            alerts=runner_alerts,
        )
        poller._handle_runner_status(rec, None, status_obj, report)  # type: ignore[arg-type]

        assert any(
            "unconfirmed_unnamed_vm_detected" in body and "m-s-wei-l4-board" in body
            for _, body in posted_comments
        )
        assert any("UnconfirmedVmError" in body and "m-s-wei-l4-board" in body for _, body in posted_comments)
        assert any("m-s-wei-l4-board" in msg and "未確認" in msg for msg in discord_msgs)
        assert cfg.run_key in report.runs_failed


class TestCard924AllThreePathsOwnership:
    """SPEC §2.2 & §2.5: Strict own-VM ownership (`name == session_name` OR `endpoint == recorded_endpoint`) across all 3 paths."""

    def test_path1_crash_recovery_stops_own_name_and_recorded_endpoint_keeps_foreign_untouched(
        self, tmp_path: Path
    ) -> None:
        """Path 1 (crash recovery): own VM (matched by recorded endpoint even if `[?]`) is stopped;
        foreign named VM and pre-existing `[?]` are untouched."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-crash-own-ep"
        )
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        started_iso = clock.now_utc().isoformat()
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": ["g-crashed"],
                    "cumulative_cu": 0.0,
                    "active_session": {
                        "session_name": "sv-crashed-old",
                        "endpoint": "m-s-own-recorded-1",
                        "own_endpoints": ["m-s-own-recorded-1"],
                        "pre_sessions_snapshot": ["g5-stage1", "m-s-preexisting-wei"],
                        "started_at_iso": started_iso,
                        "session_month": "2027-01",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        # Own VM lost its local name and appears as `[?] m-s-own-recorded-1`, alongside
        # foreign named `g5-stage1` and pre-existing `[?] m-s-preexisting-wei`!
        transport = FakeColabTransport(
            list_sessions_seq=[
                ["m-s-own-recorded-1", "g5-stage1", "m-s-preexisting-wei"],  # crash recovery
                ["g5-stage1", "m-s-preexisting-wei"],                        # preflight
                ["g5-stage1", "m-s-preexisting-wei"],                        # teardown verify
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["m-s-own-recorded-1", "g5-stage1", "m-s-preexisting-wei"]
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "g-after-crash"),
            stage_items=stage_items,
            session_name="sv-new-after-crash",
        )
        assert res.status == "completed"
        # Stopped ONLY own recorded endpoint during recovery + new own session at teardown;
        # foreign `g5-stage1` and `m-s-preexisting-wei` NEVER stopped!
        assert [s for s, _ in transport.stop_calls] == ["m-s-own-recorded-1", "sv-new-after-crash"]
        assert "g5-stage1" in transport.active_sessions
        assert "m-s-preexisting-wei" in transport.active_sessions

    def test_path1_crash_recovery_pending_session_keeps_new_unnamed_and_marks_unconfirmed(
        self, tmp_path: Path
    ) -> None:
        """Path 1 (pending_session crash recovery): own named VM stopped, new unnamed `[?]` kept alive
        and marked `unconfirmed`, blocking new VM creation."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-crash-pending-unconf"
        )
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        started_iso = clock.now_utc().isoformat()
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": ["g-old"],
                    "cumulative_cu": 0.0,
                    "pending_session": {
                        "session_name": "sv-crashed-pending",
                        "grant_id": "g-old",
                        "attempt": 1,
                        "started_at_iso": started_iso,
                        "session_month": "2027-01",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "pre_sessions_snapshot": ["g5-stage1"],
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )
        transport = FakeColabTransport(
            list_sessions_seq=[
                ["sv-crashed-pending", "g5-stage1", "m-s-mystery-crash"],
                ["g5-stage1", "m-s-mystery-crash"],  # post-stop re-verify: own VM gone, foreign + `[?]` remain
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-crashed-pending", "g5-stage1", "m-s-mystery-crash"]
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "g-restart"),
                stage_items=stage_items,
                session_name="sv-new-restart",
            )

        # Own pending VM stopped; foreign `g5-stage1` and unnamed `[?]` kept alive; 0 new VMs created!
        assert [s for s, _ in transport.stop_calls] == ["sv-crashed-pending"]
        assert transport.new_calls == []
        assert "g5-stage1" in transport.active_sessions
        assert "m-s-mystery-crash" in transport.active_sessions
        assert exc_info.value.path == "crash_recovery"
        assert exc_info.value.unconfirmed_endpoints == ("m-s-mystery-crash",)

    def test_path3_teardown_recorded_endpoint_stopped_treats_new_unnamed_as_foreign_and_completes(
        self, tmp_path: Path
    ) -> None:
        """CR r1 F4 (Path 3 teardown with recorded endpoint):
        - Boot succeeded with recorded `endpoint='m-s-own-boot-ep'` and our own VM is confirmed stopped.
        - A new `[?]` (`m-s-wei-teardown`, e.g. Wei opened Colab in browser mid-20h run) is classified
          as FOREIGN: left untouched, alerted (`foreign_session_alive_at_teardown`), OOF & manifest
          preserved, `unconfirmed_vm` NOT set, and `run()` returns `completed` normally!
        """
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-teardown-f4-foreign"
        )
        clock = FakeClock()
        oof_bytes = b"completed-oof-preserved-at-teardown"
        remote_outbox = "/content/r33_colab/outbox"
        rel_oof = f"universal/oof/{cfg.cohort_id}/w0/lightgbm.npz"

        class _EndpointRecordingTransport(FakeColabTransport):
            def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
                res = super().create_session(session_name, gpu_type=gpu_type)
                res["endpoint"] = "m-s-own-boot-ep"
                return res

        transport = _EndpointRecordingTransport(
            list_sessions_seq=[
                [],                                      # preflight
                ["m-s-own-boot-ep"],                     # poll 1 per-poll sessions check (Card #921)
                ["m-s-own-boot-ep", "m-s-wei-teardown"], # after stop by name: own ep + Wei's browser `[?]`
                ["m-s-wei-teardown"],                    # after stopping own ep: only Wei's `[?]` remains
            ],
            status_seq=[
                {
                    "state": "completed",
                    "completed_tasks": ["w0:all"],
                    "outbox_files": [{"path": rel_oof, "sha256": sha256_bytes(oof_bytes)}],
                }
            ],
            remote_files={f"{remote_outbox}/{rel_oof}": oof_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["m-s-own-boot-ep", "m-s-wei-teardown"]
        alerts = []
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "g-teardown-f4"),
            stage_items=stage_items,
            session_name="sv-teardown-f4",
        )

        # Stopped own session name AND own recorded endpoint, NEVER stopped Wei's `m-s-wei-teardown`!
        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is False
        assert [s for s, _ in transport.stop_calls] == ["sv-teardown-f4", "m-s-own-boot-ep"]
        assert "m-s-wei-teardown" in transport.active_sessions
        assert "m-s-own-boot-ep" not in transport.active_sessions

        # Downloaded OOF & manifest are preserved on disk!
        assert (cfg.outbox_dir / rel_oof).read_bytes() == oof_bytes
        assert (cfg.run_dir / "vm_sha256_manifest.json").is_file()

        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state.get("unconfirmed_vm") is None
        assert state["active_session"] is None
        assert any(a.code == "foreign_session_alive_at_teardown" for a in alerts)

    def test_path3_teardown_without_recorded_endpoint_marks_new_unnamed_unconfirmed_preserving_oof(
        self, tmp_path: Path
    ) -> None:
        """Path 3 (teardown WITHOUT recorded endpoint):
        - Stops our own session by name,
        - Keeps new unnamed `[?]` alive untouched (NEVER stops it),
        - Preserves downloaded OOF + `vm_sha256_manifest.json` + booked CU,
        - Records `unconfirmed` in `session_state.json` & `cu_ledger.jsonl`, alerts, raises `UnconfirmedVmError`!
        """
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-teardown-unconf"
        )
        clock = FakeClock()
        oof_bytes = b"completed-oof-preserved-at-teardown"
        remote_outbox = "/content/r33_colab/outbox"
        rel_oof = f"universal/oof/{cfg.cohort_id}/w0/lightgbm.npz"

        transport = FakeColabTransport(
            list_sessions_seq=[
                [],                    # preflight
                ["m-s-wei-teardown"],  # after stop by name: new unnamed `[?]` without recorded own endpoint!
            ],
            status_seq=[
                {
                    "state": "completed",
                    "completed_tasks": ["w0:all"],
                    "outbox_files": [{"path": rel_oof, "sha256": sha256_bytes(oof_bytes)}],
                }
            ],
            remote_files={f"{remote_outbox}/{rel_oof}": oof_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["m-s-wei-teardown"]
        alerts = []
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "g-teardown-unconf"),
                stage_items=stage_items,
                session_name="sv-teardown-unconf",
            )

        assert [s for s, _ in transport.stop_calls] == ["sv-teardown-unconf"]
        assert "m-s-wei-teardown" in transport.active_sessions
        assert exc_info.value.path == "teardown"
        assert exc_info.value.unconfirmed_endpoints == ("m-s-wei-teardown",)

        # Downloaded OOF & manifest are preserved on disk!
        assert (cfg.outbox_dir / rel_oof).read_bytes() == oof_bytes
        assert (cfg.run_dir / "vm_sha256_manifest.json").is_file()

        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"]["endpoints"] == ["m-s-wei-teardown"]
        assert state["active_session"] is None

        ledger_events = _read_ledger_events(cfg.run_dir)
        assert any(
            e.get("event") == "session_closed"
            and e.get("verification_status") == "unconfirmed"
            and e.get("unconfirmed_endpoints") == ["m-s-wei-teardown"]
            for e in ledger_events
        )
        assert any(
            e.get("event") == "unconfirmed_unnamed_vm"
            and e.get("path") == "teardown"
            and e.get("unconfirmed_endpoints") == ["m-s-wei-teardown"]
            for e in ledger_events
        )
        assert any(a.code == "unconfirmed_unnamed_vm_detected" for a in alerts)

    def test_cli_exits_nonzero_with_unconfirmed_json_when_unconfirmed_state_present(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """CLI returns exit code 1 with `status='unconfirmed'` and endpoint list when state is unconfirmed."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-cli-unconf"
        )
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": [],
                    "cumulative_cu": 0.0,
                    "vm_verification_status": "unconfirmed",
                    "unconfirmed_vm": {
                        "status": "unconfirmed",
                        "label_zh": "未確認",
                        "endpoints": ["m-s-cli-unconf-1"],
                        "path": "pre_retry",
                        "reason": "d9_l4_retry_unconfirmed_unnamed_vm",
                    },
                }
            ),
            encoding="utf-8",
        )
        grant_path, manifest_path = _write_cli_run_files(
            tmp_path, cfg, stage_items, grant_id="grant-cli-unconf"
        )
        server = FakeColabServer().start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            argv = _build_cli_run_argv(
                cfg,
                sibling_roots=(),
                colab_bin=fake_colab,
                grant_path=grant_path,
                manifest_path=manifest_path,
                session_name="sv-cli-unconf",
            )
            rc = cli_main(argv)
            captured = capsys.readouterr()
            assert rc == 1
            err_doc = json.loads(captured.err.strip())
            assert err_doc["ok"] is False
            assert err_doc["status"] == "unconfirmed"
            assert err_doc["verification_status"] == "unconfirmed"
            assert err_doc["unconfirmed_endpoints"] == ["m-s-cli-unconf-1"]
            assert server.snapshot_events() == []  # 0 colab calls made!
        finally:
            server.close()

    def test_partition_session_ownership_unit_contract(self) -> None:
        """Direct unit contract for `_partition_session_ownership` covering all categories."""
        entries = [
            ColabSessionEntry("sv-own", is_unnamed_orphan=False, endpoint="m-s-own-1"),
            ColabSessionEntry("m-s-own-ep", is_unnamed_orphan=True, endpoint="m-s-own-ep"),
            ColabSessionEntry("g5-stage1", is_unnamed_orphan=False, endpoint="m-s-res-1"),
            ColabSessionEntry("m-s-pre-snap", is_unnamed_orphan=True, endpoint="m-s-pre-snap"),
            ColabSessionEntry("m-s-new-l4", is_unnamed_orphan=True, endpoint="m-s-new-l4"),
            ColabSessionEntry("m-s-new-t4", is_unnamed_orphan=True, endpoint="m-s-new-t4"),
        ]
        part = R33ColabRunner._partition_session_ownership(
            "sv-own",
            entries,
            own_endpoints=("m-s-own-ep",),
            pre_create_snapshot=("m-s-pre-snap",),
        )
        assert part == SessionOwnershipPartition(
            own_targets=("sv-own", "m-s-own-ep"),
            unconfirmed_unnamed=("m-s-new-l4", "m-s-new-t4"),
            foreign_sessions=("g5-stage1", "m-s-pre-snap"),
        )



class TestCard924CrR1F1SignalDuringTraining:
    """CR r1 F1: SIGTERM/SIGHUP during `_poll_loop` MUST NOT stop the VM or clear `active_session`
    (so poller stale-worker SIGTERM allows `reconnect()` to reattach), while SIGINT (Ctrl-C) still stops the VM."""

    @staticmethod
    def _write_f1_worker_script(script_path: Path) -> Path:
        code = """
import json
import os
from pathlib import Path
import signal
import sys
import time

from scripts.r33_colab.runner import (
    ColabTransport,
    R33ColabRunner,
    RunnerConfig,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeColabTransport,
    _make_grant,
)


class _HybridServerTransport(FakeColabTransport):
    def __init__(self, *, cli_transport: ColabTransport, status_file: Path, marker_file: Path, **kw):
        super().__init__(**kw)
        self._cli = cli_transport
        self._status_file = status_file
        self._marker_file = marker_file

    def create_session(self, session_name: str, *, gpu_type: str = "L4"):
        res = self._cli.create_session(session_name, gpu_type=gpu_type)
        self.new_calls.append((session_name, gpu_type))
        return res

    def stop_session(self, session_name: str, *, ignore_not_found: bool = False):
        self.stop_calls.append((session_name, ignore_not_found))
        return self._cli.stop_session(session_name, ignore_not_found=ignore_not_found)

    def list_session_entries(self):
        self.sessions_checks += 1
        return self._cli.list_session_entries()

    def list_sessions(self):
        return [e.identifier for e in self.list_session_entries()]

    def query_usage(self):
        return self._cli.query_usage()

    def download_file(self, session_name: str, remote_path: str, local_path: Path):
        if remote_path.endswith("/work/status.json"):
            self._marker_file.write_text("in_poll_loop", encoding="utf-8")
            raw = self._status_file.read_bytes()
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_path.write_bytes(raw)
            return local_path
        return super().download_file(session_name, remote_path, local_path)


def main():
    spec = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    signal.signal(signal.SIGHUP, signal.SIG_DFL)
    if spec.get("reset_sigint_dfl"):
        signal.signal(signal.SIGINT, signal.default_int_handler)

    from scripts.r33_colab.runner import StageItem, sha256_file

    cfg = RunnerConfig(
        run_key=spec["run_key"],
        cohort_id=spec["cohort_id"],
        run_mode="oof",
        stage="monthly_oof",
        producer_source_sha=spec["producer_sha"],
        request_sha256=spec["request_sha256"],
        lock_sha256=spec["lock_sha256"],
        shim_sha256=spec["shim_sha256"],
        repo_root=Path(spec["repo_root"]),
        lock_receipt_path=Path(spec["lock_receipt_path"]),
        runs_root=Path(spec["runs_root"]),
        shim_source_root=Path(spec["shim_source_root"]) if spec.get("shim_source_root") else None,
        gcs_bucket_name=spec["gcs_bucket_name"],
        poll_interval_seconds=0.1,
        stop_retry_backoff_s=(0.01, 0.01),
        gpu_type="L4",
    )
    stage_items = [
        StageItem(
            rel_path=it["rel_path"],
            local_path=Path(it["local_path"]),
            sha256=sha256_file(Path(it["local_path"])),
            category=it["category"],
        )
        for it in spec["stage_items"]
    ]
    cli_t = ColabTransport(colab_bin=spec["colab_bin"], cli_timeout_s=15.0)
    transport = _HybridServerTransport(
        cli_transport=cli_t,
        status_file=Path(spec["status_file"]),
        marker_file=Path(spec["marker_file"]),
        default_shim_sha256=cfg.shim_sha256,
        default_producer_sha=cfg.producer_source_sha,
    )
    runner = R33ColabRunner(cfg, transport, sleep_fn=time.sleep)
    runner.run(
        auth_grant=_make_grant(cfg, spec["grant_id"]),
        stage_items=stage_items,
        session_name=spec["session_name"],
    )


if __name__ == "__main__":
    main()
"""
        script_path.write_text(code, encoding="utf-8")
        return script_path

    @pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGHUP])
    def test_sigterm_and_sighup_during_training_keep_vm_alive_and_reconnect_completes(
        self, tmp_path: Path, sig: signal.Signals
    ) -> None:
        """Sending SIGTERM or SIGHUP once inside `_poll_loop` exits runner WITHOUT calling `colab stop`,
        leaves `active_session` persisted, and allows `reconnect()` to reattach & complete cleanly."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-f1-{sig.name.lower()}"
        )
        status_file = tmp_path / "remote_status.json"
        status_file.write_text(
            json.dumps({"state": "running", "completed_tasks": ["w0:lgbm"], "outbox_files": []}),
            encoding="utf-8",
        )
        marker_file = tmp_path / "in_poll_loop"
        server = FakeColabServer(assign_delay_s=0.05).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            worker_script = self._write_f1_worker_script(tmp_path / "f1_worker.py")
            spec_path = tmp_path / "f1_spec.json"
            session_name = f"sv-f1-{sig.name.lower()}"
            spec_path.write_text(
                json.dumps(
                    {
                        "run_key": cfg.run_key,
                        "cohort_id": cfg.cohort_id,
                        "producer_sha": sha,
                        "request_sha256": cfg.request_sha256,
                        "lock_sha256": cfg.lock_sha256,
                        "shim_sha256": cfg.shim_sha256,
                        "repo_root": str(cfg.repo_root),
                        "lock_receipt_path": str(cfg.lock_receipt_path),
                        "runs_root": str(cfg.runs_root),
                        "shim_source_root": str(cfg.shim_source_root) if cfg.shim_source_root else None,
                        "gcs_bucket_name": cfg.gcs_bucket_name,
                        "colab_bin": str(fake_colab),
                        "status_file": str(status_file),
                        "marker_file": str(marker_file),
                        "grant_id": f"grant-f1-{sig.name.lower()}",
                        "session_name": session_name,
                        "stage_items": [
                            {"rel_path": it.rel_path, "local_path": str(it.local_path), "category": it.category}
                            for it in stage_items
                        ],
                    }
                ),
                encoding="utf-8",
            )
            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4])
            proc = subprocess.Popen(
                [sys.executable, str(worker_script), str(spec_path)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
            )
            try:
                assert _wait_for_file(marker_file, timeout_s=10.0, proc=proc), "worker never reached _poll_loop"
                os.kill(proc.pid, sig)
                _out, _err = proc.communicate(timeout=5.0)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5.0)

            # 1. Terminated by OS default signal immediately (not trapped into VM teardown!).
            assert proc.returncode == -int(sig), f"expected rc={-int(sig)}, got {proc.returncode}"
            # 2. `colab stop` called ZERO times; VM still alive on server!
            events = server.snapshot_events()
            assert not any(e.get("op") == "stop_start" for e in events), f"VM was stopped! events={events}"
            vms = server.snapshot_vms()
            assert len(vms) == 1 and vms[0]["name"] == session_name
            # 3. `active_session` still persisted in `session_state.json`!
            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["active_session"] is not None
            assert state["active_session"]["session_name"] == session_name

            # 4. Subsequent `reconnect()` reattaches to the running VM, completes, and stops it cleanly!
            run_doc = json.loads((cfg.run_dir / "run.json").read_text(encoding="utf-8"))
            cli_t = ColabTransport(colab_bin=str(fake_colab), cli_timeout_s=15.0)

            class _ReconnectTransport(FakeColabTransport):
                def list_session_entries(self):
                    self.sessions_checks += 1
                    return cli_t.list_session_entries()

                def list_sessions(self):
                    return [e.identifier for e in self.list_session_entries()]

                def stop_session(self, sname: str, *, ignore_not_found: bool = False):
                    self.stop_calls.append((sname, ignore_not_found))
                    return cli_t.stop_session(sname, ignore_not_found=ignore_not_found)

                def query_usage(self):
                    return cli_t.query_usage()

            rec_transport = _ReconnectTransport(
                status_seq=[{"state": "completed", "completed_tasks": ["w0:lgbm"], "outbox_files": []}],
                default_shim_sha256=cfg.shim_sha256,
                default_producer_sha=sha,
            )
            clock = FakeClock(start_epoch=time.time() + 1.0)
            rec_runner = R33ColabRunner(
                cfg,
                rec_transport,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                now_fn=clock.now_utc,
            )
            res = rec_runner.reconnect(code_tar_sha256=run_doc["code_tar_sha256"])
            assert res.status == "completed"
            assert res.session_stopped is True
            assert [s for s, _ in rec_transport.stop_calls] == [session_name]
            assert server.snapshot_vms() == []
            final_state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert final_state["active_session"] is None
        finally:
            server.close()

    def test_sigint_during_training_still_stops_vm_cleanly(self, tmp_path: Path) -> None:
        """Ctrl-C (SIGINT) during `_poll_loop` still raises KeyboardInterrupt and stops our VM cleanly."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-f1-sigint"
        )
        status_file = tmp_path / "remote_status.json"
        status_file.write_text(
            json.dumps({"state": "running", "completed_tasks": [], "outbox_files": []}),
            encoding="utf-8",
        )
        marker_file = tmp_path / "in_poll_loop"
        server = FakeColabServer(assign_delay_s=0.05).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            worker_script = self._write_f1_worker_script(tmp_path / "f1_worker_sigint.py")
            spec_path = tmp_path / "f1_spec_sigint.json"
            session_name = "sv-f1-sigint"
            spec_path.write_text(
                json.dumps(
                    {
                        "reset_sigint_dfl": True,
                        "run_key": cfg.run_key,
                        "cohort_id": cfg.cohort_id,
                        "producer_sha": sha,
                        "request_sha256": cfg.request_sha256,
                        "lock_sha256": cfg.lock_sha256,
                        "shim_sha256": cfg.shim_sha256,
                        "repo_root": str(cfg.repo_root),
                        "lock_receipt_path": str(cfg.lock_receipt_path),
                        "runs_root": str(cfg.runs_root),
                        "shim_source_root": str(cfg.shim_source_root) if cfg.shim_source_root else None,
                        "gcs_bucket_name": cfg.gcs_bucket_name,
                        "colab_bin": str(fake_colab),
                        "status_file": str(status_file),
                        "marker_file": str(marker_file),
                        "grant_id": "grant-f1-sigint",
                        "session_name": session_name,
                        "stage_items": [
                            {"rel_path": it.rel_path, "local_path": str(it.local_path), "category": it.category}
                            for it in stage_items
                        ],
                    }
                ),
                encoding="utf-8",
            )
            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4])
            proc = subprocess.Popen(
                [sys.executable, str(worker_script), str(spec_path)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
            )
            try:
                assert _wait_for_file(marker_file, timeout_s=10.0, proc=proc)
                os.kill(proc.pid, signal.SIGINT)
                _out, _err = proc.communicate(timeout=10.0)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5.0)

            assert server.snapshot_vms() == [], f"VM leaked after SIGINT: {server.snapshot_vms()}"
            assert any(e.get("op") == "stop_done" and e.get("removed") == 1 for e in server.snapshot_events())
            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["active_session"] is None
        finally:
            server.close()


class TestCard924CrR1F2UncertainCreateSessionSettle:
    """CR r1 F2: Uncertain `create_session` (timeout, signal + backend 'timed out', signal during Popen)
    runs settle-polls on BOTH `colab sessions` and `colab usage`, catches late-arriving VMs, and NEVER
    writes `confirmed` or clears `pending_session` when outcome remains uncertain."""

    @pytest.mark.parametrize("with_sigterm", [False, True])
    def test_timeout_then_late_assign_named_vm_caught_and_stopped_during_settle_poll(
        self, tmp_path: Path, with_sigterm: bool
    ) -> None:
        """Fake server returns `"Allocation request for L4 timed out"` FIRST and materializes our named VM
        AFTERWARDS -> runner catches it during settle-poll and stops it cleanly (0 VMs left)!"""
        from scripts.r33_colab.runner import (
            SessionCreationInterruptedError,
            SessionCreationTimeoutError,
        )

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-f2-late-named-{with_sigterm}"
        )
        cfg = cfg.__class__(
            **{
                **cfg.__dict__,
                "create_uncertain_settle_polls": 5,
                "create_uncertain_settle_interval_s": 0.08,
                "stop_retry_backoff_s": (0.01, 0.01),
            }
        )
        marker_dir = tmp_path / "markers"
        marker_dir.mkdir(parents=True, exist_ok=True)
        server = FakeColabServer(
            assign_delay_s=0.30 if with_sigterm else 0.02,
            timeout_then_late_assign_after_s=0.14,
            timeout_then_late_assign_named=True,
            marker_dir=marker_dir,
        ).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            transport = ColabTransport(colab_bin=str(fake_colab), cli_timeout_s=5.0)
            runner = R33ColabRunner(cfg, transport, sleep_fn=time.sleep)

            t_sig: threading.Thread | None = None
            if with_sigterm:
                def _send_term() -> None:
                    assert _wait_for_file(marker_dir / "assign_started", timeout_s=5.0)
                    os.kill(os.getpid(), signal.SIGTERM)

                t_sig = threading.Thread(target=_send_term, daemon=True)
                t_sig.start()

            expected_exc = SessionCreationInterruptedError if with_sigterm else SessionCreationTimeoutError
            with pytest.raises(expected_exc):
                runner.run(
                    auth_grant=_make_grant(cfg, f"g-f2-late-named-{with_sigterm}"),
                    stage_items=stage_items,
                    session_name="sv-f2-late-named",
                )
            if t_sig is not None:
                t_sig.join(timeout=5.0)

            # Settle-poll caught the late-arriving own VM and stopped it!
            assert server.snapshot_vms() == [], f"Late-assigned own VM leaked: {server.snapshot_vms()}"
            assert any(
                e.get("op") == "stop_done" and e.get("target") == "sv-f2-late-named" and e.get("removed") == 1
                for e in server.snapshot_events()
            )
            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["pending_session"] is None
            assert state.get("unconfirmed_vm") is None
        finally:
            server.close()

    def test_timeout_then_late_assign_unnamed_vm_kept_alive_marks_unconfirmed_keeps_pending(
        self, tmp_path: Path
    ) -> None:
        """Fake server returns timeout FIRST and materializes an unnamed `[?]` VM AFTERWARDS ->
        settle-poll sees `[?]`, NEVER stops it, marks `unconfirmed`, KEEPS `pending_session`, blocks 2nd VM!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-f2-late-unnamed"
        )
        cfg = cfg.__class__(
            **{
                **cfg.__dict__,
                "create_uncertain_settle_polls": 5,
                "create_uncertain_settle_interval_s": 0.08,
                "stop_retry_backoff_s": (0.01, 0.01),
            }
        )
        server = FakeColabServer(
            assign_delay_s=0.02,
            timeout_then_late_assign_after_s=0.14,
            timeout_then_late_assign_named=False,
        ).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            transport = ColabTransport(colab_bin=str(fake_colab), cli_timeout_s=5.0)
            runner = R33ColabRunner(cfg, transport, sleep_fn=time.sleep)
            with pytest.raises(UnconfirmedVmError) as exc_info:
                runner.run(
                    auth_grant=_make_grant(cfg, "g-f2-late-unnamed-1"),
                    stage_items=stage_items,
                    session_name="sv-f2-late-unnamed",
                )

            vms = server.snapshot_vms()
            assert len(vms) == 1 and vms[0]["name"] == "?"
            ep = vms[0]["endpoint"]
            assert exc_info.value.unconfirmed_endpoints == (ep,)
            assert not any(e.get("op") == "stop_start" for e in server.snapshot_events())

            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["vm_verification_status"] == "unconfirmed"
            assert state["unconfirmed_vm"]["endpoints"] == [ep]
            assert state["pending_session"] is not None
            assert state["pending_session"]["session_name"] == "sv-f2-late-unnamed"

            # Next run MUST refuse before calling `colab new`!
            with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
                runner.run(
                    auth_grant=_make_grant(cfg, "g-f2-late-unnamed-2"),
                    stage_items=stage_items,
                    session_name="sv-f2-late-unnamed-2",
                )
            assign_starts = [e for e in server.snapshot_events() if e.get("op") == "assign_start"]
            assert len(assign_starts) == 1
        finally:
            server.close()

    @pytest.mark.parametrize("mode", ["plain_timeout", "sigterm_with_backend_timeout"])
    def test_uncertain_timeout_with_empty_sessions_never_writes_confirmed_and_keeps_pending(
        self, tmp_path: Path, mode: str
    ) -> None:
        """Even if `colab sessions` is empty and `active_assignments=0` throughout the entire settle window,
        an uncertain timeout/interrupt MUST NOT write `confirmed` and MUST KEEP `pending_session`!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-f2-empty-{mode}"
        )
        cfg = cfg.__class__(
            **{
                **cfg.__dict__,
                "create_uncertain_settle_polls": 2,
                "create_uncertain_settle_interval_s": 0.05,
                "stop_retry_backoff_s": (0.01, 0.01),
            }
        )
        marker_dir = tmp_path / "markers"
        marker_dir.mkdir(parents=True, exist_ok=True)
        # delay=-1.0 means return 504 "Allocation request for L4 timed out" without provisioning any VM.
        server = FakeColabServer(
            assign_delay_s=0.25 if mode == "sigterm_with_backend_timeout" else 0.02,
            timeout_then_late_assign_after_s=-1.0,
            marker_dir=marker_dir,
        ).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            transport = ColabTransport(colab_bin=str(fake_colab), cli_timeout_s=5.0)
            runner = R33ColabRunner(cfg, transport, sleep_fn=time.sleep)

            t_sig: threading.Thread | None = None
            if mode == "sigterm_with_backend_timeout":
                def _send_term() -> None:
                    assert _wait_for_file(marker_dir / "assign_started", timeout_s=5.0)
                    os.kill(os.getpid(), signal.SIGTERM)

                t_sig = threading.Thread(target=_send_term, daemon=True)
                t_sig.start()

            with pytest.raises(UnconfirmedVmError):
                runner.run(
                    auth_grant=_make_grant(cfg, f"g-f2-empty-{mode}-1"),
                    stage_items=stage_items,
                    session_name=f"sv-f2-empty-{mode}",
                )
            if t_sig is not None:
                t_sig.join(timeout=5.0)

            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["vm_verification_status"] == "unconfirmed"
            assert state["unconfirmed_vm"] is not None
            assert state["pending_session"] is not None
            assert state["pending_session"]["session_name"] == f"sv-f2-empty-{mode}"

            # Refuses to open a 2nd VM on retry!
            with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
                runner.run(
                    auth_grant=_make_grant(cfg, f"g-f2-empty-{mode}-2"),
                    stage_items=stage_items,
                    session_name=f"sv-f2-empty-{mode}-2",
                )
            assert len([e for e in server.snapshot_events() if e.get("op") == "assign_start"]) == 1
        finally:
            server.close()

    def test_signal_during_popen_still_awaits_colab_new_and_leaves_zero_own_vms(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """F2.3: Even if SIGTERM arrives RIGHT INSIDE `subprocess.Popen(...)`, signal blocking ensures
        `colab new` is still awaited inside `try:` and our own VM is stopped cleanly (0 own VMs left)."""
        import scripts.r33_colab.runner.transport as transport_mod
        from scripts.r33_colab.runner import (
            SessionCreationInterruptedError,
            SessionCreationTimeoutError,
        )

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-f2-popen-race"
        )
        server = FakeColabServer(assign_delay_s=0.25, background_assign_on_kill=True).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            transport = ColabTransport(colab_bin=str(fake_colab), cli_timeout_s=10.0)
            runner = R33ColabRunner(cfg, transport, sleep_fn=time.sleep)

            real_popen = transport_mod.subprocess.Popen
            injected = {"done": False, "sigterm_blocked_during_popen": False}

            def _racing_popen(*args: Any, **kwargs: Any):
                proc = real_popen(*args, **kwargs)
                cmd = args[0] if args else kwargs.get("args")
                is_colab_new = (
                    isinstance(cmd, (list, tuple))
                    and len(cmd) >= 2
                    and str(cmd[0]) == str(fake_colab)
                    and str(cmd[1]) == "new"
                )
                if is_colab_new and not injected["done"]:
                    injected["done"] = True
                    cur_mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
                    injected["sigterm_blocked_during_popen"] = signal.SIGTERM in cur_mask
                    # Inject SIGTERM RIGHT AFTER Popen returns (while SIGTERM is still blocked by pthread_sigmask)!
                    os.kill(os.getpid(), signal.SIGTERM)
                return proc

            monkeypatch.setattr(transport_mod.subprocess, "Popen", _racing_popen)
            with pytest.raises(SessionCreationInterruptedError):
                runner.run(
                    auth_grant=_make_grant(cfg, "g-f2-popen-race"),
                    stage_items=stage_items,
                    session_name="sv-f2-popen-race",
                )
            assert injected["done"] is True
            assert injected["sigterm_blocked_during_popen"] is True
            events = server.snapshot_events()
            assert any(e.get("op") == "bind_name" for e in events), f"colab new skipped! events={events}"
            assert server.snapshot_vms() == [], f"VM leaked on Popen signal race: {server.snapshot_vms()}"
        finally:
            server.close()


class TestCard924CrR1F3FailClosedStopAndRecovery:
    """CR r1 F3: Unified stop & verify across all 3 paths never clears `active_session`/`pending_session`
    or opens a 2nd VM when `colab sessions` errors/times out, `colab usage` fails or mismatches,
    or `colab stop` fails after retries."""

    @pytest.mark.parametrize("marker_key", ["active_session", "pending_session"])
    @pytest.mark.parametrize("exc_kind", ["transport_error", "timeout_expired"])
    def test_crash_recovery_sessions_error_or_timeout_keeps_marker_marks_unconfirmed_and_blocks_second_vm(
        self, tmp_path: Path, marker_key: str, exc_kind: str
    ) -> None:
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-f3-rec-{marker_key}-{exc_kind}"
        )
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": ["g-old"],
                    "cumulative_cu": 0.0,
                    marker_key: {
                        "session_name": "sv-crashed-err",
                        "endpoint": "m-s-crashed-ep",
                        "own_endpoints": ["m-s-crashed-ep"],
                        "started_at_iso": clock.now_utc().isoformat(),
                        "session_month": "2027-01",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "pre_sessions_snapshot": [],
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        class _FailingSessionsTransport(FakeColabTransport):
            def list_session_entries(self):
                self.sessions_checks += 1
                if exc_kind == "timeout_expired":
                    raise subprocess.TimeoutExpired(cmd=["colab", "sessions"], timeout=60.0)
                raise TransportError("colab_sessions_network_error")

        transport = _FailingSessionsTransport(
            default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError):
            runner.run(
                auth_grant=_make_grant(cfg, f"g-f3-{marker_key}-{exc_kind}-1"),
                stage_items=stage_items,
                session_name="sv-never-open-2nd",
            )
        assert transport.new_calls == []
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        # Ownership marker MUST BE KEPT!
        assert state[marker_key] is not None
        assert state[marker_key]["session_name"] == "sv-crashed-err"
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"] is not None

        # Next run also blocked before `colab new`!
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            runner.run(
                auth_grant=_make_grant(cfg, f"g-f3-{marker_key}-{exc_kind}-2"),
                stage_items=stage_items,
                session_name="sv-never-open-3rd",
            )
        assert transport.new_calls == []

    @pytest.mark.parametrize("usage_mode", ["usage_error", "nonzero_active_assignments"])
    def test_crash_recovery_empty_sessions_with_usage_error_or_mismatch_fails_closed(
        self, tmp_path: Path, usage_mode: str
    ) -> None:
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-f3-usage-{usage_mode}"
        )
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": ["g-old"],
                    "cumulative_cu": 0.0,
                    "active_session": {
                        "session_name": "sv-auth-expired",
                        "endpoint": "m-s-hidden-vm",
                        "own_endpoints": ["m-s-hidden-vm"],
                        "started_at_iso": clock.now_utc().isoformat(),
                        "session_month": "2027-01",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "pre_sessions_snapshot": [],
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        class _UsageCheckTransport(FakeColabTransport):
            def query_usage(self):
                if usage_mode == "usage_error":
                    raise TransportError("colab_usage_auth_expired")
                return ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=1)

        transport = _UsageCheckTransport(
            list_sessions_seq=[[]],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError):
            runner.run(
                auth_grant=_make_grant(cfg, f"g-f3-u-{usage_mode}"),
                stage_items=stage_items,
                session_name="sv-blocked",
            )
        assert transport.new_calls == []
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is not None
        assert state["vm_verification_status"] == "unconfirmed"
        if usage_mode == "nonzero_active_assignments":
            # Proactively attempted stopping own name/endpoint when active_assignments > accounted!
            assert any(s in ("sv-auth-expired", "m-s-hidden-vm") for s, _ in transport.stop_calls)

    def test_crash_recovery_stop_retries_recover_on_transient_failure_and_fail_closed_when_exhausted(
        self, tmp_path: Path
    ) -> None:
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())

        # Part A: stop_session fails once, succeeds on retry 2 -> recovers cleanly & completes!
        cfg_ok, stage_items_ok = _make_config_and_inputs(
            tmp_path / "ok", repo=repo, producer_sha=sha, run_key="r33-f3-stop-retry-ok"
        )
        cfg_ok.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg_ok.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg_ok.run_key,
                    "stage": cfg_ok.stage,
                    "used_grant_ids": ["g-old"],
                    "cumulative_cu": 0.0,
                    "active_session": {
                        "session_name": "sv-transient-stop",
                        "started_at_iso": clock.now_utc().isoformat(),
                        "session_month": "2027-01",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "pre_sessions_snapshot": [],
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        class _FlakyStopTransport(FakeColabTransport):
            def __init__(self, fail_times: int, **kw):
                super().__init__(**kw)
                self._fail_left = fail_times

            def stop_session(self, session_name: str, *, ignore_not_found: bool = False):
                self.stop_calls.append((session_name, ignore_not_found))
                if self._fail_left > 0:
                    self._fail_left -= 1
                    raise TransportError("transient_502_on_stop")
                self.active_sessions = [s for s in self.active_sessions if s != session_name]
                return {"stopped": True, "session_name": session_name}

            def list_session_entries(self):
                self.sessions_checks += 1
                return [
                    ColabSessionEntry(identifier=s, is_unnamed_orphan=s.startswith("m-s-"), endpoint=s)
                    for s in self.active_sessions
                ]

        t_ok = _FlakyStopTransport(
            fail_times=1,
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg_ok.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        t_ok.active_sessions = ["sv-transient-stop"]
        r_ok = R33ColabRunner(
            cfg_ok, t_ok, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = r_ok.run(
            auth_grant=_make_grant(cfg_ok, "g-retry-ok"),
            stage_items=stage_items_ok,
            session_name="sv-after-retry-ok",
        )
        assert res.status == "completed"
        assert [s for s, _ in t_ok.stop_calls] == [
            "sv-transient-stop",
            "sv-transient-stop",
            "sv-after-retry-ok",
        ]

        # Part B: stop_session fails all 3 retries -> keeps `active_session`, marks `unconfirmed`, blocks 2nd VM!
        cfg_fail, stage_items_fail = _make_config_and_inputs(
            tmp_path / "fail", repo=repo, producer_sha=sha, run_key="r33-f3-stop-retry-fail"
        )
        cfg_fail.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg_fail.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg_fail.run_key,
                    "stage": cfg_fail.stage,
                    "used_grant_ids": ["g-old"],
                    "cumulative_cu": 0.0,
                    "active_session": {
                        "session_name": "sv-stop-always-fails",
                        "started_at_iso": clock.now_utc().isoformat(),
                        "session_month": "2027-01",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "pre_sessions_snapshot": [],
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )
        t_fail = _FlakyStopTransport(
            fail_times=99,
            default_shim_sha256=cfg_fail.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        t_fail.active_sessions = ["sv-stop-always-fails"]
        r_fail = R33ColabRunner(
            cfg_fail, t_fail, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError):
            r_fail.run(
                auth_grant=_make_grant(cfg_fail, "g-retry-fail"),
                stage_items=stage_items_fail,
                session_name="sv-never-created",
            )
        assert [s for s, _ in t_fail.stop_calls] == ["sv-stop-always-fails"] * cfg_fail.stop_max_attempts
        assert t_fail.new_calls == []
        st_fail = json.loads((cfg_fail.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert st_fail["active_session"] is not None
        assert st_fail["vm_verification_status"] == "unconfirmed"

    @pytest.mark.parametrize("fail_mode", ["stop_fails", "sessions_fails"])
    def test_teardown_failure_keeps_active_session_marks_unconfirmed_and_blocks_second_vm(
        self, tmp_path: Path, fail_mode: str
    ) -> None:
        from scripts.r33_colab.runner import SessionCleanupError, TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-f3-td-{fail_mode}"
        )
        clock = FakeClock()

        class _TeardownFailTransport(FakeColabTransport):
            def __init__(self, **kw):
                super().__init__(**kw)
                self._in_teardown = False

            def stop_session(self, session_name: str, *, ignore_not_found: bool = False):
                self._in_teardown = True
                self.stop_calls.append((session_name, ignore_not_found))
                if fail_mode == "stop_fails":
                    raise TransportError("colab_stop_503_failed")
                return super().stop_session(session_name, ignore_not_found=ignore_not_found)

            def list_session_entries(self):
                if self._in_teardown and fail_mode == "sessions_fails":
                    raise TransportError("colab_sessions_unreachable_at_teardown")
                return super().list_session_entries()

        transport = _TeardownFailTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(SessionCleanupError):
            runner.run(
                auth_grant=_make_grant(cfg, f"g-td-{fail_mode}-1"),
                stage_items=stage_items,
                session_name=f"sv-td-{fail_mode}",
            )
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is not None
        assert state["active_session"]["session_name"] == f"sv-td-{fail_mode}"
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"]["path"] == "teardown"

        # Next run MUST refuse to open a second VM!
        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(
                auth_grant=_make_grant(cfg, f"g-td-{fail_mode}-2"),
                stage_items=stage_items,
                session_name="sv-td-blocked-2nd",
            )
        assert t2.new_calls == []

    def test_create_interrupted_stop_failure_keeps_pending_session_and_marks_unconfirmed(
        self, tmp_path: Path
    ) -> None:
        from scripts.r33_colab.runner import (
            SessionCreationInterruptedError,
            TransportError,
        )

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-f3-intr-stop-fail"
        )
        clock = FakeClock()

        class _IntrStopFailTransport(FakeColabTransport):
            def create_session(self, session_name: str, *, gpu_type: str = "L4"):
                self.new_calls.append((session_name, gpu_type))
                raise SessionCreationInterruptedError(
                    "interrupted_after_rc0",
                    session_name=session_name,
                    endpoint="m-s-intr-ep",
                    signal_detail="SIGTERM",
                    colab_new_completed=True,
                    colab_new_returncode=0,
                    colab_new_timed_out=False,
                    own_targets_stopped=(),
                    stop_error="initial_stop_500",
                )

            def stop_session(self, session_name: str, *, ignore_not_found: bool = False):
                self.stop_calls.append((session_name, ignore_not_found))
                raise TransportError("stop_still_failing_500")

        transport = _IntrStopFailTransport(
            list_sessions_seq=[[], []],  # even if sessions looks empty!
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError):
            runner.run(
                auth_grant=_make_grant(cfg, "g-intr-stop-fail"),
                stage_items=stage_items,
                session_name="sv-intr-stop-fail",
            )
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["pending_session"] is not None
        assert state["pending_session"]["session_name"] == "sv-intr-stop-fail"
        assert state["last_interrupted_create"]["verification_status"] == "unconfirmed"
        assert len(transport.stop_calls) == cfg.stop_max_attempts


class TestCard924CrR1F4AndS1S2S3:
    """CR r1 F4 (partition `own_vm_identified`), S1 (single unconfirmed flag), S2 (sibling run_key scan),
    and S3 (follow-up SIGHUP strictly during teardown shielded by `shield_termination_signals`)."""

    def test_f4_partition_own_vm_identified_true_vs_false(self) -> None:
        entries = [
            ColabSessionEntry("m-s-wei-browser", is_unnamed_orphan=True, endpoint="m-s-wei-browser"),
            ColabSessionEntry("g5-stage1", is_unnamed_orphan=False, endpoint="m-s-res-1"),
        ]
        # When own VM was positively identified via recorded endpoint and already stopped:
        part_identified = R33ColabRunner._partition_session_ownership(
            "sv-own",
            entries,
            own_endpoints=("m-s-own-ep",),
            pre_create_snapshot=(),
            own_vm_identified=True,
        )
        assert part_identified == SessionOwnershipPartition(
            own_targets=(),
            unconfirmed_unnamed=(),
            foreign_sessions=("m-s-wei-browser", "g5-stage1"),
        )
        # When own VM was NOT positively identified (no recorded endpoint):
        part_unidentified = R33ColabRunner._partition_session_ownership(
            "sv-own",
            entries,
            own_endpoints=(),
            pre_create_snapshot=(),
            own_vm_identified=False,
        )
        assert part_unidentified == SessionOwnershipPartition(
            own_targets=(),
            unconfirmed_unnamed=("m-s-wei-browser",),
            foreign_sessions=("g5-stage1",),
        )

    def test_s1_clearing_unconfirmed_vm_alone_unblocks_and_resets_status(self, tmp_path: Path) -> None:
        """S1: Clearing ONLY `unconfirmed_vm` (leaving `vm_verification_status='unconfirmed'`) unblocks
        subsequent runs and auto-resets `vm_verification_status='confirmed'`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-s1-single-flag"
        )
        clock = FakeClock()
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        # Operator cleared ONLY `unconfirmed_vm` (set to None), did NOT manually edit `vm_verification_status`!
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": [],
                    "cumulative_cu": 0.0,
                    "vm_verification_status": "unconfirmed",
                    "unconfirmed_vm": None,
                }
            ),
            encoding="utf-8",
        )
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "g-s1-unblocked"),
            stage_items=stage_items,
            session_name="sv-s1-unblocked",
        )
        assert res.status == "completed"
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["vm_verification_status"] == "confirmed"
        assert state.get("unconfirmed_vm") is None

    def test_s2_sibling_run_key_under_same_runs_root_blocked_by_unconfirmed_vm(self, tmp_path: Path) -> None:
        """S2: An unresolved `unconfirmed_vm` in `runs_root/run-A/session_state.json` blocks starting
        `run-B` under the same `runs_root` before `colab new` (0 grant burn)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_a, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-s2-run-a")
        cfg_a.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg_a.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg_a.run_key,
                    "stage": cfg_a.stage,
                    "used_grant_ids": [],
                    "cumulative_cu": 0.0,
                    "vm_verification_status": "unconfirmed",
                    "unconfirmed_vm": {
                        "status": "unconfirmed",
                        "label_zh": "未確認",
                        "endpoints": ["m-s-sibling-unconf"],
                        "path": "pre_retry",
                        "reason": "sibling_unresolved_unnamed_vm",
                    },
                }
            ),
            encoding="utf-8",
        )
        cfg_b, stage_items_b = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-s2-run-b"
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            default_shim_sha256=cfg_b.shim_sha256, default_producer_sha=sha, clock=clock
        )
        grant_b = _make_grant(cfg_b, "g-s2-run-b")
        runner_b = R33ColabRunner(
            cfg_b, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry") as exc_info:
            runner_b.run(
                auth_grant=grant_b,
                stage_items=stage_items_b,
                session_name="sv-s2-run-b",
            )
        assert exc_info.value.unconfirmed_endpoints == ("m-s-sibling-unconf",)
        assert "r33-s2-run-a" in str(exc_info.value)
        assert transport.new_calls == []
        assert grant_b.consumed is False

    def test_s3_followup_sighup_strictly_during_teardown_is_shielded(self, tmp_path: Path) -> None:
        """S3: SIGHUP/SIGTERM delivered STRICTLY during `finally:` `colab stop` teardown (where
        `convert_termination_signals_to_keyboard_interrupt` is NOT active, so SIGHUP/SIGTERM are
        at `SIG_DFL`) MUST be ignored by `shield_termination_signals()`, allowing `colab stop`,
        CU booking, and `session_state.json` cleanup to finish cleanly without being killed."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-s3-teardown-shield"
        )
        status_file = tmp_path / "remote_status_s3.json"
        status_file.write_text(
            json.dumps({"state": "completed", "completed_tasks": ["w0:lgbm"], "outbox_files": []}),
            encoding="utf-8",
        )
        marker_dir = tmp_path / "markers"
        marker_dir.mkdir(parents=True, exist_ok=True)
        server = FakeColabServer(
            assign_delay_s=0.05,
            stop_delay_s=0.45,
            background_assign_on_kill=True,
            marker_dir=marker_dir,
        ).start()
        try:
            fake_colab = server.write_cli_wrapper(tmp_path / "fake_colab")
            worker_script = TestCard924CrR1F1SignalDuringTraining._write_f1_worker_script(
                tmp_path / "s3_worker.py"
            )
            spec_path = tmp_path / "s3_spec.json"
            spec_path.write_text(
                json.dumps(
                    {
                        "run_key": cfg.run_key,
                        "cohort_id": cfg.cohort_id,
                        "producer_sha": sha,
                        "request_sha256": cfg.request_sha256,
                        "lock_sha256": cfg.lock_sha256,
                        "shim_sha256": cfg.shim_sha256,
                        "repo_root": str(cfg.repo_root),
                        "lock_receipt_path": str(cfg.lock_receipt_path),
                        "runs_root": str(cfg.runs_root),
                        "shim_source_root": str(cfg.shim_source_root) if cfg.shim_source_root else None,
                        "gcs_bucket_name": cfg.gcs_bucket_name,
                        "colab_bin": str(fake_colab),
                        "status_file": str(status_file),
                        "marker_file": str(marker_dir / "in_poll_loop"),
                        "grant_id": "grant-s3-shield",
                        "session_name": "sv-s3-shield",
                        "stage_items": [
                            {"rel_path": it.rel_path, "local_path": str(it.local_path), "category": it.category}
                            for it in stage_items
                        ],
                    }
                ),
                encoding="utf-8",
            )
            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[4])
            proc = subprocess.Popen(
                [sys.executable, str(worker_script), str(spec_path)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
                start_new_session=True,
            )
            try:
                # Wait strictly until `finally: colab stop` has STARTED (teardown phase), then fire SIGHUP + SIGTERM!
                assert _wait_for_file(marker_dir / "stop_started", timeout_s=15.0, proc=proc), (
                    "runner never entered teardown stop_session"
                )
                os.kill(proc.pid, signal.SIGHUP)
                time.sleep(0.05)
                os.kill(proc.pid, signal.SIGTERM)
                _out, stderr = proc.communicate(timeout=15.0)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5.0)

            assert proc.returncode == 0, f"teardown killed by SIGHUP/SIGTERM! rc={proc.returncode}, stderr={stderr}"
            assert server.snapshot_vms() == [], f"VM leaked during shielded teardown: {server.snapshot_vms()}"
            assert any(e.get("op") == "stop_done" and e.get("removed") == 1 for e in server.snapshot_events())
            state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            assert state["active_session"] is None
            assert state.get("unconfirmed_vm") is None
        finally:
            server.close()



class TestCard924CrR2F1ReconnectAndPollLiveness:
    """CR r2 F1: `reconnect()` & mid-poll liveness check re-check `colab sessions` + `colab usage`
    before declaring `session_lost`, NEVER clearing `active_session` when `Active assignments`
    mismatches or `sessions`/`usage` cannot be verified."""

    @staticmethod
    def _seed_active_run(tmp_path: Path, *, run_key: str, session_name: str) -> tuple[Any, str, Any, FakeClock]:
        from scripts.r33_colab.runner import (
            ImmutableRunRecord,
            build_frozen_shim_tar,
            build_producer_code_tar,
            write_or_verify_run_json,
        )

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=run_key, stage="monthly_oof"
        )
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        started_iso = clock.now_utc().isoformat()
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        shim_tar = build_frozen_shim_tar(
            cfg.shim_source_root,
            cfg.stage_dir / "shim.tar",
            expected_shim_sha256=cfg.shim_sha256,
        )
        write_or_verify_run_json(
            cfg.run_dir,
            ImmutableRunRecord(
                run_key=cfg.run_key,
                cohort_id=cfg.cohort_id,
                run_mode=cfg.run_mode,
                stage=cfg.stage,
                gpu_type=cfg.gpu_type,
                producer_source_sha=sha,
                request_sha256=cfg.request_sha256,
                lock_sha256=cfg.lock_sha256,
                code_tar_sha256=code_tar.tar_sha256,
                shim_sha256=cfg.shim_sha256,
                env_tree_sha256=shim_tar.env_tree_sha256,
                shim_tar_sha256=shim_tar.tar_sha256,
                image_id=code_tar.modal_app_image_id,
                stage_cu_cap=cfg.stage_cu_cap,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": ["g-init"],
                    "cumulative_cu": 0.0,
                    "active_session": {
                        "session_name": session_name,
                        "endpoint": "m-s-live-ep-1",
                        "own_endpoints": ["m-s-live-ep-1"],
                        "pre_sessions_snapshot": [],
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": started_iso,
                        "started_at_iso": started_iso,
                        "session_month": "2027-01",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )
        return cfg, code_tar.tar_sha256, (sha, stage_items), clock

    def test_reconnect_empty_sessions_glitch_then_reappears_continues_polling_without_stopping(
        self, tmp_path: Path
    ) -> None:
        """Reconnect sees empty `sessions` on poll 1 (while `active_assignments=1`), then session reappears on poll 2
        -> continues polling WITHOUT stopping VM, finishes `completed`, and stops cleanly at teardown."""
        cfg, code_tar_sha, (sha, _), clock = self._seed_active_run(
            tmp_path, run_key="r33-r2-f1-glitch", session_name="sv-r2-f1-glitch"
        )
        transport = FakeColabTransport(
            list_sessions_seq=[
                [],                     # poll 1 glitch: empty!
                ["sv-r2-f1-glitch"],    # poll 2: session reappears!
                [],                     # teardown verify after stop
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1),  # poll 1 confirms VM still active!
                ColabUsageSnapshot(remaining_cu=2498.5, active_assignments=1),  # poll_loop CU check
                ColabUsageSnapshot(remaining_cu=2498.0, active_assignments=0),  # teardown verify
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-r2-f1-glitch"]
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.reconnect(code_tar_sha256=code_tar_sha)
        assert res.status == "completed"
        assert res.session_stopped is True
        # Stopped ONLY once at normal completion teardown (NEVER prematurely stopped during reconnect)!
        assert [s for s, _ in transport.stop_calls] == ["sv-r2-f1-glitch"]
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is None

    def test_reconnect_empty_sessions_with_nonzero_active_assignments_keeps_active_session_and_blocks_second_vm(
        self, tmp_path: Path
    ) -> None:
        """CR r2 F1 table row 1: `reconnect()` sees empty `colab sessions` while `colab usage` still reports
        `active_assignments=1` -> MUST NOT declare `session_lost` or clear `active_session`; marks `unconfirmed`,
        raises `UnconfirmedVmError`, and next `run()` executes 0 `colab new` calls!"""
        cfg, code_tar_sha, (sha, stage_items), clock = self._seed_active_run(
            tmp_path, run_key="r33-r2-f1-mismatch", session_name="sv-r2-f1-mismatch"
        )
        transport = FakeColabTransport(
            list_sessions_seq=[[], [], []],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError):
            runner.reconnect(code_tar_sha256=code_tar_sha)

        assert transport.stop_calls == []
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is not None
        assert state["active_session"]["session_name"] == "sv-r2-f1-mismatch"
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"] is not None

        # Next `run()` MUST refuse before `colab new` (0 VMs opened)!
        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(
                auth_grant=_make_grant(cfg, "g-r2-f1-blocked-2nd"),
                stage_items=stage_items,
                session_name="sv-r2-f1-never-2nd",
            )
        assert t2.new_calls == []

    def test_reconnect_first_list_sessions_failure_retries_and_succeeds_or_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """CR r2 F1 sub-req #5: transient `list_session_entries` error on 1st reconnect poll retries and recovers;
        persistent `list_session_entries` errors keep `active_session` and raise `UnconfirmedVmError` (not raw TransportError)."""
        from scripts.r33_colab.runner import TransportError

        # Part A: fails once, then succeeds on retry 2 -> completes cleanly!
        cfg_ok, code_tar_sha_ok, (sha_ok, _), clock_ok = self._seed_active_run(
            tmp_path / "ok", run_key="r33-r2-f1-list-ok", session_name="sv-r2-f1-list-ok"
        )

        class _FlakyListTransport(FakeColabTransport):
            def __init__(self, fail_times: int, **kw: Any) -> None:
                super().__init__(**kw)
                self._fail_left = fail_times

            def list_session_entries(self) -> list[ColabSessionEntry]:
                self.sessions_checks += 1
                if self._fail_left > 0:
                    self._fail_left -= 1
                    raise TransportError("transient_sessions_503")
                return super().list_session_entries()

        t_ok = _FlakyListTransport(
            fail_times=1,
            list_sessions_seq=[["sv-r2-f1-list-ok"], []],
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg_ok.shim_sha256,
            default_producer_sha=sha_ok,
            clock=clock_ok,
        )
        t_ok.active_sessions = ["sv-r2-f1-list-ok"]
        r_ok = R33ColabRunner(
            cfg_ok, t_ok, sleep_fn=clock_ok.sleep, monotonic_fn=clock_ok.monotonic, now_fn=clock_ok.now_utc
        )
        res = r_ok.reconnect(code_tar_sha256=code_tar_sha_ok)
        assert res.status == "completed"
        assert res.session_stopped is True

        # Part B: fails all liveness polls -> keeps `active_session`, marks `unconfirmed`, raises `UnconfirmedVmError`!
        cfg_bad, code_tar_sha_bad, (sha_bad, _), clock_bad = self._seed_active_run(
            tmp_path / "bad", run_key="r33-r2-f1-list-bad", session_name="sv-r2-f1-list-bad"
        )
        t_bad = _FlakyListTransport(
            fail_times=99,
            default_shim_sha256=cfg_bad.shim_sha256,
            default_producer_sha=sha_bad,
            clock=clock_bad,
        )
        r_bad = R33ColabRunner(
            cfg_bad, t_bad, sleep_fn=clock_bad.sleep, monotonic_fn=clock_bad.monotonic, now_fn=clock_bad.now_utc
        )
        with pytest.raises(UnconfirmedVmError):
            r_bad.reconnect(code_tar_sha256=code_tar_sha_bad)
        st_bad = json.loads((cfg_bad.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert st_bad["active_session"] is not None
        assert st_bad["vm_verification_status"] == "unconfirmed"

    def test_mid_poll_3_status_errors_empty_sessions_with_active_assignments_1_fails_closed_keeps_active(
        self, tmp_path: Path
    ) -> None:
        """CR r2 F1 table row 2: 3 consecutive status.json errors -> `colab sessions` empty while `usage` still
        shows `active_assignments=1` -> `session_lost` teardown enforces usage verification, raises `SessionCleanupError`,
        KEEPS `active_session`, writes `unconfirmed` in state & ledger (NEVER `confirmed`), and blocks 2nd VM!"""
        from scripts.r33_colab.runner import SessionCleanupError, TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-f1-midpoll"
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[
                TransportError("status_err_1"),
                TransportError("status_err_2"),
                TransportError("status_err_3"),
            ],
            list_sessions_seq=[
                [],  # preflight
                [],  # liveness check + teardown (sessions keeps returning empty!)
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # preflight
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1),  # poll + liveness + teardown!
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(SessionCleanupError):
            runner.run(
                auth_grant=_make_grant(cfg, "g-r2-f1-midpoll-1"),
                stage_items=stage_items,
                session_name="sv-r2-f1-midpoll",
            )
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is not None
        assert state["active_session"]["session_name"] == "sv-r2-f1-midpoll"
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"] is not None
        ledger_events = _read_ledger_events(cfg.run_dir)
        closed_events = [e for e in ledger_events if e.get("event") == "session_closed"]
        assert closed_events and closed_events[-1]["verification_status"] == "unconfirmed"

        # 2nd run MUST open 0 VMs!
        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(
                auth_grant=_make_grant(cfg, "g-r2-f1-midpoll-2"),
                stage_items=stage_items,
                session_name="sv-r2-f1-midpoll-2",
            )
        assert t2.new_calls == []

    def test_mid_poll_3_status_errors_empty_sessions_glitch_reappears_continues_polling(
        self, tmp_path: Path
    ) -> None:
        """3 consecutive status errors -> 1st `sessions` empty while `active_assignments=1`, 2nd recheck sees our
        session alive -> keeps polling and completes `completed` without falsely stopping VM!"""
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-f1-midpoll-recover"
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[
                TransportError("status_err_1"),
                TransportError("status_err_2"),
                {"state": "completed", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            list_sessions_seq=[
                [],                              # preflight
                ["sv-r2-f1-midpoll-recover"],    # poll 1 per-poll sessions check (Card #921)
                ["sv-r2-f1-midpoll-recover"],    # poll 2 per-poll sessions check (Card #921)
                [],                              # liveness initial empty glitch!
                ["sv-r2-f1-midpoll-recover"],    # liveness recheck 2: session back!
                ["sv-r2-f1-midpoll-recover"],    # poll 3 per-poll sessions check (Card #921)
                [],                              # teardown verify after completed
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "g-r2-f1-midpoll-rec"),
            stage_items=stage_items,
            session_name="sv-r2-f1-midpoll-recover",
        )
        assert res.status == "completed"
        assert [s for s, _ in transport.stop_calls] == ["sv-r2-f1-midpoll-recover"]


class TestCard924CrR2F2Retry503FailClosed:
    """CR r2 F2: All 3 503-readback & pre-retry failure rows keep `pending_session`, write `unconfirmed`,
    and ensure the 2nd startup calls `colab new` 0 times."""

    def test_503_empty_sessions_but_active_assignments_plus_1_keeps_pending_marks_unconfirmed_blocks_2nd_run(
        self, tmp_path: Path
    ) -> None:
        """F2 row 1: after 503, `sessions` is empty while `usage` reports +1 `Active assignments` ->
        KEEPS `pending_session`, writes `unconfirmed`, and 2nd startup makes 0 `colab new` calls!"""
        from scripts.r33_colab.runner import D9RetryReadbackViolationError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-f2-row1"
        )
        clock = FakeClock()
        t1 = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable")],
            list_sessions_seq=[[], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r1 = R33ColabRunner(cfg, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_cu_charged"):
            r1.run(auth_grant=_make_grant(cfg, "g-r2-f2-r1-1"), stage_items=stage_items, session_name="sv-r2-f2-r1")

        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is not None
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"] is not None

        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(auth_grant=_make_grant(cfg, "g-r2-f2-r1-2"), stage_items=stage_items, session_name="sv-r2-f2-r1-2")
        assert t2.new_calls == []

    @pytest.mark.parametrize("phase", ["after_503", "pre_retry_attempt_2"])
    def test_503_or_pre_retry_sessions_unreadable_keeps_pending_marks_unconfirmed_blocks_2nd_run(
        self, tmp_path: Path, phase: str
    ) -> None:
        """F2 row 2: `colab sessions` fails after 503 or before attempt 2 -> KEEPS `pending_session`,
        writes `unconfirmed`, and 2nd startup makes 0 `colab new` calls!"""
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-r2-f2-row2-{phase}"
        )
        clock = FakeClock()

        class _UnreadableOnPhaseTransport(FakeColabTransport):
            def __init__(self, fail_on_call_ge: int, **kw: Any) -> None:
                super().__init__(**kw)
                self._fail_on_call_ge = fail_on_call_ge
                self._calls = 0

            def list_session_entries(self) -> list[ColabSessionEntry]:
                self._calls += 1
                self.sessions_checks += 1
                if self._calls >= self._fail_on_call_ge:
                    raise TransportError("colab_sessions_network_failure")
                return []

        fail_call = 2 if phase == "after_503" else 3
        t1 = _UnreadableOnPhaseTransport(
            fail_on_call_ge=fail_call,
            create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable"), "ok"],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r1 = R33ColabRunner(cfg, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError):
            r1.run(auth_grant=_make_grant(cfg, f"g-r2-f2-r2-{phase}-1"), stage_items=stage_items, session_name="sv-r2-f2-r2")
        assert len(t1.new_calls) == 1

        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is not None
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"] is not None

        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(auth_grant=_make_grant(cfg, f"g-r2-f2-r2-{phase}-2"), stage_items=stage_items, session_name="sv-r2-f2-r2-2")
        assert t2.new_calls == []

    def test_503_own_vm_present_but_stop_fails_keeps_pending_marks_unconfirmed_blocks_2nd_run(
        self, tmp_path: Path
    ) -> None:
        """F2 row 3: own VM appears after 503, `colab stop` fails all retries -> KEEPS `pending_session`,
        writes `unconfirmed`, and 2nd startup makes 0 `colab new` calls!"""
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-f2-row3"
        )
        clock = FakeClock()

        class _OwnStopFailAfter503Transport(FakeColabTransport):
            def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
                self.stop_calls.append((session_name, ignore_not_found))
                raise TransportError("colab_stop_failed_500")

        t1 = _OwnStopFailAfter503Transport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable")],
            list_sessions_seq=[[], ["sv-r2-f2-r3"]],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r1 = R33ColabRunner(cfg, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError):
            r1.run(auth_grant=_make_grant(cfg, "g-r2-f2-r3-1"), stage_items=stage_items, session_name="sv-r2-f2-r3")
        assert len(t1.stop_calls) == cfg.stop_max_attempts
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is not None
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"] is not None

        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(auth_grant=_make_grant(cfg, "g-r2-f2-r3-2"), stage_items=stage_items, session_name="sv-r2-f2-r3-2")
        assert t2.new_calls == []


class TestCard924CrR2F3NamedForeignCpuVmParallel:
    """CR r2 F3 (Wei 12/24 L4+CPU parallel): A newly opened NAMED foreign VM (e.g. `mining-cpu`) during
    L4 capacity wait MUST NOT fail the monthly run; it is alerted, absorbed into snapshot & baseline,
    left untouched, and the next attempt allocates L4 and completes!"""

    @pytest.mark.parametrize("appear_phase", ["during_sleep_before_attempt_2", "on_attempt_1_503_readback"])
    def test_named_foreign_cpu_vm_appearing_during_l4_wait_allows_retry_and_completes(
        self, tmp_path: Path, appear_phase: str
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-r2-f3-{appear_phase}"
        )
        clock = FakeClock()
        alerts = []
        cpu_line = "[mining-cpu] m-s-cpu-parallel-1 | Hardware: CPU | Shape: STANDARD | Variant: CPU"
        if appear_phase == "during_sleep_before_attempt_2":
            list_seq = [
                [],          # preflight
                [],          # attempt 1 503 readback (clean -> sleeps 30m)
                [cpu_line],  # pre-retry check before attempt 2: named CPU VM opened alongside!
                [cpu_line],  # teardown verify: mining-cpu untouched!
            ]
            usage_seq = [
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # preflight
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # attempt 1 503 readback
                ColabUsageSnapshot(remaining_cu=2499.8, active_assignments=2),  # poll (L4 + CPU)
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=1),  # teardown verify (only CPU left)
            ]
        else:
            list_seq = [
                [],          # preflight
                [cpu_line],  # attempt 1 503 readback: named CPU VM opened alongside!
                [cpu_line],  # pre-retry check before attempt 2
                [cpu_line],  # teardown verify
            ]
            usage_seq = [
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # preflight
                ColabUsageSnapshot(remaining_cu=2499.9, active_assignments=1),  # attempt 1 503 readback (matches CPU!)
                ColabUsageSnapshot(remaining_cu=2499.7, active_assignments=2),  # poll
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=1),  # teardown verify
            ]

        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                "ok",
            ],
            list_sessions_seq=list_seq,
            usage_seq=usage_seq,
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["mining-cpu"]
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, f"g-r2-f3-{appear_phase}"),
            stage_items=stage_items,
            session_name=f"sv-r2-f3-{appear_phase}",
        )
        assert res.status == "completed"
        assert len(transport.new_calls) == 2
        assert [s for s, _ in transport.stop_calls] == [f"sv-r2-f3-{appear_phase}"]
        assert "mining-cpu" in transport.active_sessions
        assert any(a.code == "foreign_session_detected_not_stopped" for a in alerts)
        assert not any(a.code.startswith("d9_l4_retry_blocked") for a in alerts)


class TestCard924CrR2F4PollerUnconfirmedInteraction:
    """CR r2 F4: `c3_adapter.preflight_errors` blocks BEFORE TOTP when `unconfirmed_vm` exists under
    `runs_root`, and `c3_worker` records `status='interrupted'` (NEVER `'failed'`) on `UnconfirmedVmError`
    so the monthly confirmation card stays open and Wei can `resume` after clearing."""

    def test_c3_adapter_preflight_blocks_before_totp_when_unconfirmed_vm_exists(self, tmp_path: Path) -> None:
        from scripts.r33_colab.poller.c3_adapter import (
            C3AdapterConfig,
            DetachedC3RunnerAdapter,
        )

        runs_root = tmp_path / "runs"
        stale_run = runs_root / "r33-old-unconf"
        stale_run.mkdir(parents=True, exist_ok=True)
        state_path = stale_run / "session_state.json"
        state_path.write_text(
            json.dumps(
                {
                    "run_key": "r33-old-unconf",
                    "vm_verification_status": "unconfirmed",
                    "unconfirmed_vm": {
                        "status": "unconfirmed",
                        "label_zh": "未確認",
                        "endpoints": ["m-s-stale-unconf"],
                        "path": "pre_retry",
                        "reason": "d9_l4_retry_unconfirmed_unnamed_vm",
                    },
                }
            ),
            encoding="utf-8",
        )
        os.chmod(state_path, 0o600)

        lock_receipt = tmp_path / "lock_receipt.json"
        lock_receipt.write_text(json.dumps({"image_id": "im-1"}), encoding="utf-8")
        fake_colab = tmp_path / "colab"
        fake_colab.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_colab.chmod(0o755)

        adapter = DetachedC3RunnerAdapter(
            C3AdapterConfig(
                repo_root=tmp_path,
                runs_root=runs_root,
                lock_receipt_path=lock_receipt,
                producer_source_sha="a" * 40,
                colab_bin=str(fake_colab),
            ),
            which_fn=lambda cmd: str(fake_colab) if "colab" in cmd else cmd,
        )
        errs = adapter.preflight_errors(None)
        assert "unconfirmed_vm_present:r33-old-unconf" in errs

        # Once operator clears `unconfirmed_vm` -> preflight passes cleanly!
        state_path.write_text(
            json.dumps({"run_key": "r33-old-unconf", "unconfirmed_vm": None}),
            encoding="utf-8",
        )
        os.chmod(state_path, 0o600)
        errs_after = adapter.preflight_errors(None)
        assert not any(e.startswith("unconfirmed_vm_present:") for e in errs_after)

    def test_c3_worker_writes_interrupted_on_unconfirmed_vm_error_so_poller_allows_resume(
        self, tmp_path: Path
    ) -> None:
        from types import SimpleNamespace

        from scripts.r33_colab.poller.c3_adapter import atomic_write_json_0600
        from scripts.r33_colab.poller.c3_worker import execute_job_spec

        runs_root = tmp_path / "runs"
        runs_root.mkdir(parents=True, exist_ok=True)
        lock_receipt = tmp_path / "lock_receipt.json"
        lock_receipt.write_text(json.dumps({"image_id": "im-f4"}), encoding="utf-8")
        stage_file = tmp_path / "req.json"
        req_doc = {"cohort_id": "2027-01", "mode": "oof"}
        stage_file.write_text(json.dumps(req_doc, sort_keys=True), encoding="utf-8")
        os.chmod(stage_file, 0o600)
        from scripts.r33_colab.poller.poller import compute_request_sha256

        req_sha = compute_request_sha256(req_doc)
        manifest_path = tmp_path / "stage_manifest.json"
        atomic_write_json_0600(
            manifest_path,
            {
                "cohort_id": "2027-01",
                "request_sha256": req_sha,
                "run_key": "r33-f4-monthly",
                "items": [
                    {
                        "rel_path": "walk_forward/oof_cohorts/2027-01/oof_request.json",
                        "local_path": str(stage_file),
                        "sha256": sha256_bytes(stage_file.read_bytes()),
                        "category": "config",
                    }
                ],
            },
        )
        status_path = tmp_path / "worker_status.json"
        spec_path = tmp_path / "job_spec.json"
        atomic_write_json_0600(
            spec_path,
            {
                "mode": "run",
                "session_id": "sv-f4-monthly",
                "run_key": "r33-f4-monthly",
                "cohort_id": "2027-01",
                "request_kind": "oof",
                "request_path": "walk_forward/oof_cohorts/2027-01/oof_request.json",
                "request_sha256": req_sha,
                "stage": "monthly_oof",
                "producer_source_sha": "a" * 40,
                "lock_sha256": "b" * 64,
                "shim_sha256": "c" * 64,
                "lock_receipt_path": str(lock_receipt),
                "repo_root": str(tmp_path),
                "runs_root": str(runs_root),
                "stage_items_manifest": str(manifest_path),
                "c3_grant": {
                    "grant_id": "g-f4",
                    "run_key": "r33-f4-monthly",
                    "request_sha256": req_sha,
                    "authorized_by": "AngusRepo",
                    "authorized_at": "2027-01-03T00:00:00+00:00",
                },
                "worker_heartbeat_interval_seconds": 0,
                "status_path": str(status_path),
            },
        )

        class _FakeRunner:
            def __init__(self, **_kw: Any) -> None:
                pass

            def run(self, **_kw: Any) -> Any:
                raise UnconfirmedVmError(
                    "unconfirmed_vm_blocks_retry(未確認)",
                    unconfirmed_endpoints=("m-s-f4-ep",),
                    path="crash_recovery",
                    reason="prior_unconfirmed",
                )

        fake_mod = SimpleNamespace(
            RunnerConfig=lambda **kw: SimpleNamespace(**kw),
            R33ColabRunner=_FakeRunner,
            ColabTransport=lambda **kw: SimpleNamespace(**kw),
            AuthGrant=lambda **kw: SimpleNamespace(**kw),
            StageItem=lambda **kw: SimpleNamespace(**kw),
            UnconfirmedVmError=UnconfirmedVmError,
        )
        rc = execute_job_spec(spec_path, runner_module_loader=lambda: fake_mod)
        assert rc == 1
        st = json.loads(status_path.read_text(encoding="utf-8"))
        # F4: MUST be `interrupted` (NEVER `failed`!), so poller leaves confirmation card open for `resume`!
        assert st["status"] == "interrupted"
        assert st["c3_status"] == "unconfirmed_vm"
        assert "UnconfirmedVmError" in st["detail"]

        # Verify ColabPoller marks record `interrupted` (NOT `failed` and NOT closed)!
        closed_issues: list[int] = []

        class _FakeBoard:
            def post_issue_comment(self, issue_number: int, body: str) -> None:
                return

            def mark_issue_done(self, issue_number: int, **kw: Any) -> None:
                closed_issues.append(issue_number)

        class _FakeDiscord:
            def send_message(self, content: str) -> None:
                return

        class _Dummy:
            def write_json(self, path: str, payload: dict[str, Any]) -> None:
                return

        store = AuthStateStore(tmp_path / "poller_state.json")
        rec = PollerRunRecord(
            run_key="r33-f4-monthly",
            cohort_id="2027-01",
            request_kind="oof",
            request_path="walk_forward/oof_cohorts/2027-01/oof_request.json",
            request_sha256=req_sha,
            issue_number=999,
            issue_url="https://github.com/AngusRepo/stockvision-board/issues/999",
            status="running",
            active_session_id="sv-f4-monthly",
        )
        store.upsert_run(rec)
        poller = ColabPoller(
            gcs_store=_Dummy(),  # type: ignore[arg-type]
            board_client=_FakeBoard(),  # type: ignore[arg-type]
            discord_notifier=_FakeDiscord(),  # type: ignore[arg-type]
            runner_client=_Dummy(),  # type: ignore[arg-type]
            auth_store=store,
            keychain=_Dummy(),  # type: ignore[arg-type]
        )
        report = PollCycleReport()
        poller._handle_runner_status(
            rec,
            None,  # type: ignore[arg-type]
            RunnerStatus(
                session_id="sv-f4-monthly",
                status="interrupted",
                detail=st["detail"],
            ),
            report,
        )
        updated = store.get_run("r33-f4-monthly")
        assert updated is not None
        assert updated.status == "interrupted"
        assert "r33-f4-monthly" in report.runs_interrupted
        assert "r33-f4-monthly" not in report.runs_failed
        assert closed_issues == []


class TestCard924CrR2SuggestionsS1ToS6:
    """CR r2 S1–S6:
    - S1: Verified stop via `reconnect()` clears stale `unconfirmed_vm`.
    - S2: Stop retry window spans ~60s across 5 attempts.
    - S3: Unconfirmed remediation message explicitly instructs clearing `pending_session` too.
    - S4: Connection-reset `create_session` error (no HTTP 4xx) runs 60s settle-poll.
    - S5: Teardown with visible foreign CPU VM AND extra unaccounted `active_assignments` still emits
      `teardown_active_assignments_nonzero`.
    - S6: Pre-launch teardown failure keeps `active_session`, marks `unconfirmed`, blocks 2nd run (kills M6).
    """

    def test_s1_verified_stop_on_reconnect_clears_prior_unconfirmed_vm(self, tmp_path: Path) -> None:
        cfg, code_tar_sha, (sha, stage_items), clock = (
            TestCard924CrR2F1ReconnectAndPollLiveness._seed_active_run(
                tmp_path, run_key="r33-r2-s1", session_name="sv-r2-s1"
            )
        )
        # Seed a stale `unconfirmed_vm` from an earlier teardown stop failure!
        state_path = cfg.run_dir / "session_state.json"
        doc = json.loads(state_path.read_text(encoding="utf-8"))
        doc["vm_verification_status"] = "unconfirmed"
        doc["unconfirmed_vm"] = {"status": "unconfirmed", "endpoints": [], "path": "teardown", "reason": "prior_stop_fail"}
        state_path.write_text(json.dumps(doc), encoding="utf-8")

        transport = FakeColabTransport(
            list_sessions_seq=[["sv-r2-s1"], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2498.5, active_assignments=0),
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-r2-s1"]
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.reconnect(code_tar_sha256=code_tar_sha)
        assert res.status == "completed"
        final_state = json.loads(state_path.read_text(encoding="utf-8"))
        assert final_state["active_session"] is None
        assert final_state["unconfirmed_vm"] is None
        assert final_state["vm_verification_status"] == "confirmed"

    def test_s2_stop_retry_backoff_spans_60s_and_recovers_after_3_transient_failures(self, tmp_path: Path) -> None:
        from scripts.r33_colab.runner import (
            DEFAULT_STOP_MAX_ATTEMPTS,
            DEFAULT_STOP_RETRY_BACKOFF_S,
            TransportError,
        )

        assert DEFAULT_STOP_MAX_ATTEMPTS >= 5
        assert sum(DEFAULT_STOP_RETRY_BACKOFF_S[: DEFAULT_STOP_MAX_ATTEMPTS - 1]) >= 35.0
        assert sum(DEFAULT_STOP_RETRY_BACKOFF_S) >= 60.0

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-s2"
        )
        clock = FakeClock()

        class _Transient3StopTransport(FakeColabTransport):
            def __init__(self, **kw: Any) -> None:
                super().__init__(**kw)
                self._fail_left = 3

            def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
                self.stop_calls.append((session_name, ignore_not_found))
                if self._fail_left > 0:
                    self._fail_left -= 1
                    raise TransportError("transient_network_drop_20s")
                super().stop_session(session_name, ignore_not_found=ignore_not_found)

        transport = _Transient3StopTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-r2-s2"), stage_items=stage_items, session_name="sv-r2-s2")
        assert res.status == "completed"
        assert res.session_stopped is True

    def test_s3_unconfirmed_message_mentions_clearing_pending_session(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-s3"
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable")],
            list_sessions_seq=[[], ["m-s-s3-unnamed"]],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(auth_grant=_make_grant(cfg, "g-r2-s3"), stage_items=stage_items, session_name="sv-r2-s3")
        assert "pending_session" in str(exc_info.value)

    def test_s4_connection_reset_on_create_session_runs_settle_poll_and_fails_closed(
        self, tmp_path: Path
    ) -> None:
        """S4: Non-timeout connection reset (no clear HTTP 4xx) runs 60s settle-poll, catches late own VM
        or keeps `pending_session` & marks `unconfirmed` if still unseen."""
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-s4"
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            create_session_seq=[TransportError("Connection reset by peer during colab new")],
            list_sessions_seq=[[], []],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(UnconfirmedVmError):
            runner.run(auth_grant=_make_grant(cfg, "g-r2-s4"), stage_items=stage_items, session_name="sv-r2-s4")
        # Verified full settle window ran (preflight + 1 + 6 settle polls = 8 checks) and kept `pending_session`!
        assert transport.sessions_checks >= cfg.create_uncertain_settle_polls + 1
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is not None
        assert state["vm_verification_status"] == "unconfirmed"

    def test_s5_teardown_with_foreign_cpu_and_extra_active_assignment_emits_nonzero_alert(
        self, tmp_path: Path
    ) -> None:
        """S5: When foreign CPU VM is visible (1) AND `active_assignments` is 2 (1 unaccounted extra!),
        teardown emits BOTH `foreign_session_alive_at_teardown` AND `teardown_active_assignments_nonzero`!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-s5"
        )
        clock = FakeClock()
        alerts = []
        transport = FakeColabTransport(
            list_sessions_seq=[
                ["mining-cpu"],  # preflight
                ["mining-cpu"],  # teardown verify: 1 visible foreign CPU VM
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),  # preflight
                ColabUsageSnapshot(remaining_cu=2499.5, active_assignments=2),  # poll
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=2),  # teardown: 2 > 1 visible!
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["mining-cpu"]
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-r2-s5"), stage_items=stage_items, session_name="sv-r2-s5")
        assert res.status == "completed"
        assert res.sessions_verified_empty is False
        alert_codes = {a.code for a in alerts}
        assert "foreign_session_alive_at_teardown" in alert_codes
        assert "teardown_active_assignments_nonzero" in alert_codes

    def test_s6_pre_launch_teardown_failure_keeps_active_session_marks_unconfirmed_blocks_2nd_vm(
        self, tmp_path: Path
    ) -> None:
        """S6 (kills CR r2 mutation M6): Pre-launch probe failure whose teardown `colab stop` fails
        MUST KEEP `active_session`, write `unconfirmed`, and block the 2nd run (`colab new == 0`)."""
        from scripts.r33_colab.runner import SessionCleanupError, TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r2-s6"
        )
        clock = FakeClock()

        class _PreLaunchStopFailTransport(FakeColabTransport):
            def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
                self.stop_calls.append((session_name, ignore_not_found))
                raise TransportError("pre_launch_stop_500")

        t1 = _PreLaunchStopFailTransport(
            fail_probe=True,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r1 = R33ColabRunner(cfg, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(SessionCleanupError):
            r1.run(auth_grant=_make_grant(cfg, "g-r2-s6-1"), stage_items=stage_items, session_name="sv-r2-s6")

        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is not None
        assert state["active_session"]["session_name"] == "sv-r2-s6"
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"]["path"] == "teardown"

        # 2nd run MUST refuse before `colab new`!
        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(UnconfirmedVmError, match="unconfirmed_vm_blocks_retry"):
            r2.run(auth_grant=_make_grant(cfg, "g-r2-s6-2"), stage_items=stage_items, session_name="sv-r2-s6-2")
        assert t2.new_calls == []



class TestCard924CrR3FixesF1F2F3AndS1:
    """CR r3 F1, F2, F3, and Suggestion 1:
    - F1: `c3_worker` inspects `session_state.json` before writing terminal status so ANY exception
      that wrote `unconfirmed_vm` (including `D9RetryReadbackViolationError` & `SessionCleanupError`)
      writes `status='interrupted'` (NEVER `'failed'`), keeping the confirmation card open for `resume`.
    - F2: Simultaneous `stop_session` + `list_session_entries` + `query_usage` network outage at teardown
      for 1 or 4 attempts (with recorded own `endpoint` populating `stop_errors[ep]`) recovers cleanly
      on attempt 2 / 5 and returns `completed`.
    - F3: `ColabSessionEntry` parses `| Hardware: ... |`; named CPU/T4 foreign VMs continue during L4 wait,
      while another named L4 OR unknown-hardware foreign VM blocks retry without stopping the foreign VM.
    - Suggestion 1: When a tracked foreign CPU VM closes during L4 wait, `baseline_active_assignments`
      drops downward before attempt 2 so a hidden VM cannot hide under the closed CPU VM's quota.
    """

    @pytest.mark.parametrize("error_kind", ["d9_503_active_assignments_plus_1", "teardown_session_cleanup_error"])
    def test_r3_f1_any_exception_with_unconfirmed_vm_writes_interrupted_and_allows_resume(
        self, tmp_path: Path, error_kind: str
    ) -> None:
        """CR r3 F1: Worker -> Poller E2E for BOTH `D9RetryReadbackViolationError` (503 + active_assignments+1)
        AND `SessionCleanupError` (post-run teardown stop failure) -> `status='interrupted'`, card stays open,
        and after clearing `unconfirmed_vm` (+ `pending_session`), `preflight_errors` passes & `resume` works!"""
        from scripts.r33_colab import runner as real_c3
        from scripts.r33_colab.poller.c3_adapter import (
            C3AdapterConfig,
            DetachedC3RunnerAdapter,
            atomic_write_json_0600,
        )
        from scripts.r33_colab.poller.c3_worker import execute_job_spec
        from scripts.r33_colab.poller.poller import compute_request_sha256

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-r3-f1-{error_kind}"
        )
        # Ensure staged files are 0600 private as required by `c3_worker._load_stage_items`.
        req_rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/oof_request.json"
        req_doc = None
        manifest_items = []
        for it in stage_items:
            os.chmod(it.local_path, 0o600)
            if it.rel_path == req_rel:
                req_doc = json.loads(it.local_path.read_text(encoding="utf-8"))
            manifest_items.append(
                {
                    "rel_path": it.rel_path,
                    "local_path": str(it.local_path),
                    "sha256": it.sha256,
                    "category": it.category,
                }
            )
        assert isinstance(req_doc, dict)
        req_sha = compute_request_sha256(req_doc)
        manifest_path = tmp_path / "stage_manifest.json"
        atomic_write_json_0600(
            manifest_path,
            {
                "cohort_id": cfg.cohort_id,
                "request_sha256": req_sha,
                "run_key": cfg.run_key,
                "items": manifest_items,
            },
        )
        status_path = tmp_path / "worker_status.json"
        spec_path = tmp_path / "job_spec.json"
        atomic_write_json_0600(
            spec_path,
            {
                "mode": "run",
                "session_id": f"sv-r3-f1-{error_kind}",
                "run_key": cfg.run_key,
                "cohort_id": cfg.cohort_id,
                "request_kind": "oof",
                "request_path": req_rel,
                "request_sha256": req_sha,
                "stage": cfg.stage,
                "producer_source_sha": sha,
                "lock_sha256": cfg.lock_sha256,
                "shim_sha256": cfg.shim_sha256,
                "lock_receipt_path": str(cfg.lock_receipt_path),
                "repo_root": str(cfg.repo_root),
                "runs_root": str(cfg.runs_root),
                "extra_runner_config": {
                    "shim_source_root": str(cfg.shim_source_root),
                    "gcs_bucket_name": cfg.gcs_bucket_name,
                    "stop_max_attempts": 2,
                    "stop_retry_backoff_s": [0.0, 0.0],
                },
                "stage_items_manifest": str(manifest_path),
                "c3_grant": {
                    "grant_id": f"g-r3-f1-{error_kind}",
                    "run_key": cfg.run_key,
                    "request_sha256": req_sha,
                    "authorized_by": "AngusRepo",
                    "authorized_at": "2027-01-03T00:00:00+00:00",
                },
                "worker_heartbeat_interval_seconds": 0,
                "status_path": str(status_path),
            },
        )
        clock = FakeClock()

        if error_kind == "d9_503_active_assignments_plus_1":
            t_worker = FakeColabTransport(
                create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable")],
                list_sessions_seq=[[], []],
                usage_seq=[
                    ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                    ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),
                ],
                default_shim_sha256=cfg.shim_sha256,
                default_producer_sha=sha,
                clock=clock,
            )
            expected_exc_name = "D9RetryReadbackViolationError"
        else:
            from scripts.r33_colab.runner import TransportError

            class _StopAlwaysFailTransport(FakeColabTransport):
                def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
                    self.stop_calls.append((session_name, ignore_not_found))
                    raise TransportError("teardown_stop_503_persistent")

            t_worker = _StopAlwaysFailTransport(
                status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
                default_shim_sha256=cfg.shim_sha256,
                default_producer_sha=sha,
                clock=clock,
            )
            expected_exc_name = "SessionCleanupError"

        rc = execute_job_spec(
            spec_path,
            runner_module_loader=lambda: real_c3,
            transport_factory=lambda _cls, _bin, _sec: t_worker,
        )
        assert rc == 1
        st = json.loads(status_path.read_text(encoding="utf-8"))
        # F1: BOTH exceptions leave `unconfirmed_vm` in `session_state.json`, so worker MUST write `interrupted`!
        assert st["status"] == "interrupted"
        assert st["c3_status"] == "unconfirmed_vm"
        assert expected_exc_name in st["detail"]

        state_path = cfg.run_dir / "session_state.json"
        saved_state = json.loads(state_path.read_text(encoding="utf-8"))
        assert saved_state["unconfirmed_vm"] is not None

        # Poller handles `interrupted`: keeps card open (NOT failed, NOT closed)!
        closed_issues: list[int] = []

        class _FakeBoard:
            def post_issue_comment(self, issue_number: int, body: str) -> None:
                return

            def mark_issue_done(self, issue_number: int, **kw: Any) -> None:
                closed_issues.append(issue_number)

        class _FakeDiscord:
            def send_message(self, content: str) -> None:
                return

        class _Dummy:
            def write_json(self, path: str, payload: dict[str, Any]) -> None:
                return

        store = AuthStateStore(tmp_path / "poller_state.json")
        rec = PollerRunRecord(
            run_key=cfg.run_key,
            cohort_id=cfg.cohort_id,
            request_kind="oof",
            request_path=req_rel,
            request_sha256=req_sha,
            issue_number=924,
            issue_url="https://github.com/AngusRepo/stockvision-board/issues/924",
            status="running",
            active_session_id=f"sv-r3-f1-{error_kind}",
        )
        store.upsert_run(rec)
        poller = ColabPoller(
            gcs_store=_Dummy(),  # type: ignore[arg-type]
            board_client=_FakeBoard(),  # type: ignore[arg-type]
            discord_notifier=_FakeDiscord(),  # type: ignore[arg-type]
            runner_client=_Dummy(),  # type: ignore[arg-type]
            auth_store=store,
            keychain=_Dummy(),  # type: ignore[arg-type]
        )
        report = PollCycleReport()
        poller._handle_runner_status(
            rec,
            None,  # type: ignore[arg-type]
            RunnerStatus(
                session_id=f"sv-r3-f1-{error_kind}",
                status="interrupted",
                detail=st["detail"],
            ),
            report,
        )
        updated = store.get_run(cfg.run_key)
        assert updated is not None
        assert updated.status == "interrupted"
        assert cfg.run_key in report.runs_interrupted
        assert cfg.run_key not in report.runs_failed
        assert closed_issues == []

        # Before clearing, preflight blocks; after clearing `unconfirmed_vm` (+ `pending_session`),
        # preflight passes and `updated.status == "interrupted"` accepts `resume`!
        fake_colab = tmp_path / "colab"
        fake_colab.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_colab.chmod(0o755)
        adapter = DetachedC3RunnerAdapter(
            C3AdapterConfig(
                repo_root=cfg.repo_root,
                runs_root=cfg.runs_root,
                lock_receipt_path=cfg.lock_receipt_path,
                producer_source_sha=sha,
                colab_bin=str(fake_colab),
            ),
            which_fn=lambda cmd: str(fake_colab) if "colab" in cmd else cmd,
        )
        assert f"unconfirmed_vm_present:{cfg.run_key}" in adapter.preflight_errors(None)

        saved_state["unconfirmed_vm"] = None
        saved_state["pending_session"] = None
        saved_state["active_session"] = None
        state_path.write_text(json.dumps(saved_state), encoding="utf-8")
        os.chmod(state_path, 0o600)
        assert not any(e.startswith("unconfirmed_vm_present:") for e in adapter.preflight_errors(None))

    @pytest.mark.parametrize("outage_attempts", [1, 4])
    def test_r3_f2_teardown_simultaneous_stop_and_sessions_network_outage_recovers_and_completes(
        self, tmp_path: Path, outage_attempts: int
    ) -> None:
        """CR r3 F2: When `stop_session` AND `list_session_entries` AND `query_usage` ALL fail simultaneously
        for 1 or 4 attempts at teardown (populating `stop_errors` for BOTH `session_name` and recorded `endpoint`),
        network recovery on attempt 2 / 5 MUST clear stale errors and return `completed` cleanly!"""
        from scripts.r33_colab.runner import TransportError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-r3-f2-net-{outage_attempts}"
        )
        clock = FakeClock()

        class _NetworkOutageTeardownTransport(FakeColabTransport):
            def __init__(self, fail_rounds: int, **kw: Any) -> None:
                super().__init__(**kw)
                self._fail_rounds = fail_rounds
                self._in_teardown = False
                self._teardown_round = 0

            def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
                res = super().create_session(session_name, gpu_type=gpu_type)
                res["endpoint"] = "m-s-own-net-ep"
                return res

            def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
                if not self._in_teardown:
                    self._in_teardown = True
                if session_name == f"sv-r3-f2-net-{outage_attempts}":
                    self._teardown_round += 1
                self.stop_calls.append((session_name, ignore_not_found))
                if self._teardown_round <= self._fail_rounds:
                    raise TransportError(f"network_down_stop_round_{self._teardown_round}")
                # Recovered! Remove own session if still active.
                if session_name in self.active_sessions:
                    self.active_sessions.remove(session_name)

            def list_session_entries(self) -> list[ColabSessionEntry]:
                self.sessions_checks += 1
                if self._in_teardown and self._teardown_round <= self._fail_rounds:
                    raise TransportError(f"network_down_sessions_round_{self._teardown_round}")
                return [
                    ColabSessionEntry(identifier=s, is_unnamed_orphan=s.startswith("m-s-"), endpoint=s)
                    for s in self.active_sessions
                ]

            def query_usage(self) -> ColabUsageSnapshot:
                if self._in_teardown and self._teardown_round <= self._fail_rounds:
                    raise TransportError(f"network_down_usage_round_{self._teardown_round}")
                if self._in_teardown:
                    return ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=0)
                return super().query_usage()

        transport = _NetworkOutageTeardownTransport(
            fail_rounds=outage_attempts,
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, f"g-r3-f2-net-{outage_attempts}"),
            stage_items=stage_items,
            session_name=f"sv-r3-f2-net-{outage_attempts}",
        )
        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["active_session"] is None
        assert state.get("unconfirmed_vm") is None
        assert state["vm_verification_status"] == "confirmed"

    def test_r3_f3_parse_colab_sessions_entries_hardware_extraction(self) -> None:
        from scripts.r33_colab.runner.transport import parse_colab_sessions_entries

        raw = (
            "[other-l4] m-s-l4-1 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n"
            "[mining-cpu] m-s-cpu-1 | Hardware: CPU | Shape: STANDARD | Variant: CPU\n"
            "[mining-cpu-none] m-s-cpu-2 | Hardware: None | Shape: STANDARD | Variant: CPU\n"
            "[wei-t4] m-s-t4-1 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n"
            "[unknown-hw] m-s-unk-1 | Shape: STANDARD\n"
        )
        entries = parse_colab_sessions_entries(raw)
        by_id = {e.identifier: e for e in entries}
        assert by_id["other-l4"].hardware == "L4"
        assert by_id["other-l4"].is_non_l4_known_hardware is False
        assert by_id["mining-cpu"].hardware == "CPU"
        assert by_id["mining-cpu"].is_non_l4_known_hardware is True
        assert by_id["mining-cpu-none"].hardware == "CPU"
        assert by_id["mining-cpu-none"].is_non_l4_known_hardware is True
        assert by_id["wei-t4"].hardware == "T4"
        assert by_id["wei-t4"].is_non_l4_known_hardware is True
        assert by_id["unknown-hw"].hardware is None
        assert by_id["unknown-hw"].is_non_l4_known_hardware is False

    @pytest.mark.parametrize("appear_phase", ["pre_retry", "after_503"])
    @pytest.mark.parametrize(
        "label,session_line,foreign_name",
        [
            ("other_l4", "[other-l4] m-s-l4-other | Hardware: L4 | Shape: STANDARD | Variant: GPU", "other-l4"),
            ("unknown_hw", "[mystery-vm] m-s-unk-1 | Shape: STANDARD", "mystery-vm"),
        ],
    )
    def test_r3_f3_named_foreign_l4_or_unknown_hardware_blocks_retry_without_stopping_foreign(
        self, tmp_path: Path, appear_phase: str, label: str, session_line: str, foreign_name: str
    ) -> None:
        """CR r3 F3: During L4 wait, another named L4 OR unknown-hardware VM MUST block retry
        (NEVER open a 2nd L4 and NEVER stop the foreign VM)!"""
        from scripts.r33_colab.runner import D9RetryReadbackViolationError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-r3-f3-{label}-{appear_phase}"
        )
        clock = FakeClock()
        alerts = []
        if appear_phase == "pre_retry":
            list_seq = [
                [],              # preflight
                [],              # attempt 1 503 readback (clean -> sleeps 30m)
                [session_line],  # pre-retry before attempt 2: L4 or unknown hw appeared!
                [session_line],  # vstop check
            ]
            usage_seq = [
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),
            ]
        else:
            list_seq = [
                [],              # preflight
                [session_line],  # attempt 1 503 readback: L4 or unknown hw appeared!
                [session_line],  # vstop check
            ]
            usage_seq = [
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),
            ]

        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                "ok",
            ],
            list_sessions_seq=list_seq,
            usage_seq=usage_seq,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = [foreign_name]
        grant = _make_grant(cfg, f"g-r3-f3-{label}-{appear_phase}")
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_session_present"):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name=f"sv-r3-f3-{label}")

        assert len(transport.new_calls) == 1  # NEVER opened a 2nd L4!
        assert transport.stop_calls == []     # NEVER stopped the foreign VM!
        assert foreign_name in transport.active_sessions
        assert grant.consumed is True
        assert any(a.code == "d9_l4_retry_blocked_session_present" for a in alerts)

    def test_r3_s1_cpu_vm_closes_during_wait_recomputes_baseline_and_catches_hidden_vm_on_attempt_2(
        self, tmp_path: Path
    ) -> None:
        """CR r3 Suggestion 1: `mining-cpu` is open at preflight (`baseline_active_assignments=1`),
        closes before attempt 2 -> pre-retry shrinks `pre_create_snapshot` & drops `baseline_active_assignments`
        to `0` -> attempt 2 gets 503 with hidden VM (`sessions=[]`, `active_assignments=1`) -> CAUGHT!"""
        from scripts.r33_colab.runner import D9RetryReadbackViolationError

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_key="r33-r3-s1-cpu-closed"
        )
        clock = FakeClock()
        cpu_line = "[mining-cpu] m-s-cpu-s1 | Hardware: CPU | Shape: STANDARD | Variant: CPU"
        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                "ok",
            ],
            list_sessions_seq=[
                [cpu_line],  # preflight: mining-cpu open (`baseline=1`)
                [cpu_line],  # attempt 1 503 readback: still only mining-cpu (`active=1`, clean -> sleeps 30m)
                [],          # pre-retry before attempt 2: mining-cpu CLOSED! (`baseline` drops `1 -> 0`!)
                [],          # attempt 2 503 readback: sessions empty, BUT `active_assignments=1` (hidden VM!)
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),  # preflight
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),  # attempt 1 503 readback
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),  # attempt 2 503 readback (1 > 0!)
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_cu_charged"):
            runner.run(
                auth_grant=_make_grant(cfg, "g-r3-s1-1"),
                stage_items=stage_items,
                session_name="sv-r3-s1",
            )
        assert len(transport.new_calls) == 2  # Caught after attempt 2; attempt 3 NEVER called!
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is not None
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"] is not None
