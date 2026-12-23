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
        initial_vms: list[dict[str, str]] | None = None,
        marker_dir: Path | None = None,
    ) -> None:
        self.assign_delay_s = float(assign_delay_s)
        self.stop_delay_s = float(stop_delay_s)
        self.background_assign_on_kill = bool(background_assign_on_kill)
        self.hang_assign = bool(hang_assign)
        self.hang_assign_creates_unnamed_after_s = hang_assign_creates_unnamed_after_s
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


def _wait_for_file(path: Path, timeout_s: float = 10.0) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if path.is_file():
            return True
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
            proc = subprocess.Popen(
                [sys.executable, "-m", "scripts.r33_colab.runner", *argv],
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
            assert state["pending_session"] is None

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
        assert state["pending_session"] is None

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

    def test_path3_teardown_stops_own_recorded_endpoint_and_marks_new_unnamed_unconfirmed_preserving_oof(
        self, tmp_path: Path
    ) -> None:
        """Path 3 (teardown):
        - Stops our own session (and own recorded endpoint if still present as `[?]`),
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

        class _EndpointRecordingTransport(FakeColabTransport):
            def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
                res = super().create_session(session_name, gpu_type=gpu_type)
                res["endpoint"] = "m-s-own-boot-ep"
                return res

        transport = _EndpointRecordingTransport(
            list_sessions_seq=[
                [],                                      # preflight
                ["m-s-own-boot-ep", "m-s-wei-teardown"], # after stop by name: own ep + new unnamed `[?]`!
                ["m-s-wei-teardown"],                    # after stopping own ep: only new unnamed `[?]` remains!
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
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "g-teardown-unconf"),
                stage_items=stage_items,
                session_name="sv-teardown-unconf",
            )

        # Stopped own session name AND own recorded endpoint, NEVER stopped `m-s-wei-teardown`!
        assert [s for s, _ in transport.stop_calls] == ["sv-teardown-unconf", "m-s-own-boot-ep"]
        assert "m-s-wei-teardown" in transport.active_sessions
        assert "m-s-own-boot-ep" not in transport.active_sessions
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
