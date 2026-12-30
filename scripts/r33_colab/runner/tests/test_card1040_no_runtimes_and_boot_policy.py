"""Card #1040 comprehensive offline (0 CU) tests:
- LRO `NO_RUNTIMES` via real local HTTPServer (5 mirrors of the 5 HTTP 503 tests)
- Strict block override (extra error_reasons, grpc_code 7/16, underscore substrings)
- `list_runtimes()` `nextPageToken` pagination & fail-closed protection
- HTTP 429 three-way classification (block / NO_RUNTIMES / generic rate-limit stop)
- Auto pinned venv lock & setup command + preflight via BOTH `cli` and `poller/c3_worker`
- Single-source CU caps (360 / 600 / 200 / 1200, Dec 400, actual GPU rate preflight)
- Boot policy caps (18 Taipei / 18 Google LA / 6 rolling 4h / 40-50m spacing / 403 -> 0 req)
- Removal of auto-Modal fallback wording
"""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import threading
import time
import types
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from scripts.r33_colab.poller import c3_adapter as poller_c3_adapter
from scripts.r33_colab.poller import poller as poller_mod
from scripts.r33_colab.poller.c3_adapter import C3AdapterConfig
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.poller import (
    CuBalanceSnapshot,
    ExternalRequest,
    FULL_FIT_STAGE_CU_CAP,
    OOF_STAGE_CU_CAP,
    build_confirmation_card_body,
)
from scripts.r33_colab.runner import (
    DEFAULT_PUBLIC_API_SESSION_CU_CAP,
    GPU_WAIT_MAX_ATTEMPTS,
    GPU_WAIT_POLL_INTERVAL_MAX_S,
    GPU_WAIT_POLL_INTERVAL_MIN_S,
    GPU_WAIT_POLL_INTERVAL_S,
    HARD_PUBLIC_API_SESSION_CU_CAP,
)
from scripts.r33_colab.runner.boot_ledger import (
    BootAbuseBlockedError,
    BootCooldownActiveError,
    BootDailyCapExceededError,
    BootGoogleDayCapExceededError,
    BootRolling4hCapExceededError,
    DEFAULT_BOOT_COOLDOWN_S,
    DEFAULT_DAILY_BOOT_CAP,
    DEFAULT_GOOGLE_DAY_BOOT_CAP,
    DEFAULT_ROLLING_4H_BOOT_CAP,
    check_boot_allowed,
    read_boot_ledger_snapshot,
    record_boot_abuse_block,
    record_machine_stopped,
    reserve_boot_attempt,
)
from scripts.r33_colab.runner.cli import build_arg_parser, runner_config_from_args
from scripts.r33_colab.runner.ledger import (
    DECEMBER_TOTAL_CU_CAP,
    MONTHLY_TOTAL_CU_CAP,
    STAGE_CU_CAPS,
    resolve_gpu_cu_per_hour,
)
from scripts.r33_colab.runner.public_api import (
    ColabPublicApiClient,
    PublicApiHttpError,
    PublicApiRateLimitStopError,
)
from scripts.r33_colab.runner.runner import (
    PinnedVenvError,
    R33ColabRunner,
    RunnerConfig,
    StagingVerificationError,
    UnconfirmedVmError,
    _is_public_api_503_error,
    _is_public_api_capacity_unavailable_error,
    build_default_venv_setup_command,
    resolve_default_venv_lock_path,
)
from scripts.r33_colab.runner.tests.test_card702_public_api_boot import (
    CANARY_OAUTH_TOKEN,
    CANARY_QUOTA_PROJECT,
    FakeClock,
    FaithfulFakeColabCliTransport,
    FakePublicApiState,
    _build_fixture,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.runner.transport import sha256_file


# ---------------------------------------------------------------------------
# Real local HTTPServer simulating Colab Public API LRO / 503 / 429 / pagination
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _forbid_real_long_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail fast if any code path accidentally invokes real `time.sleep` (> 1s)."""
    real_sleep = time.sleep

    def _guarded_sleep(secs: float) -> None:
        if float(secs) > 1.0:
            raise AssertionError(f"UNMOCKED_REAL_SLEEP:{secs}")
        real_sleep(secs)

    monkeypatch.setattr(time, "sleep", _guarded_sleep)


class _RealColabPublicApiHttpServer:
    """Real loopback ThreadingHTTPServer returning authentic Google Colab Public API JSON payloads."""

    def __init__(self) -> None:
        self.post_calls: list[dict[str, Any]] = []
        self.get_op_calls: list[str] = []
        self.list_calls: list[dict[str, Any]] = []
        self.delete_calls: list[str] = []
        # Pluggable handlers
        self.on_post: Any = None
        self.on_get_op: Any = None
        self.on_list: Any = None
        self.on_delete: Any = None
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._sessions: list[requests.Session] = []

    def new_session(self) -> requests.Session:
        s = requests.Session()
        s.trust_env = False
        self._sessions.append(s)
        return s

    @property
    def base_url(self) -> str:
        assert self._server is not None
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def __enter__(self) -> "_RealColabPublicApiHttpServer":
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                return

            def _send_json(self, status: int, body: dict[str, Any]) -> None:
                raw = json.dumps(body).encode("utf-8")
                self.close_connection = True
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw)

            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length") or "0")
                raw = self.rfile.read(length) if length else b"{}"
                parsed = urlparse(self.path)
                qs = {k: v[0] for k, v in parse_qs(parsed.query).items()}
                body = json.loads(raw.decode("utf-8")) if raw else {}
                parent.post_calls.append({"path": parsed.path, "query": qs, "body": body})
                if parent.on_post is not None:
                    status, resp_body = parent.on_post(len(parent.post_calls), qs, body)
                    self._send_json(status, resp_body)
                    return
                self._send_json(200, {"name": f"operations/op-{len(parent.post_calls)}", "done": False})

            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                qs = {k: v[0] for k, v in parse_qs(parsed.query).items()}
                if "/operations/" in parsed.path:
                    parent.get_op_calls.append(parsed.path)
                    status, resp_body = parent.on_get_op(len(parent.get_op_calls), parsed.path)
                    self._send_json(status, resp_body)
                    return
                if parsed.path.endswith("/runtimes"):
                    parent.list_calls.append({"path": parsed.path, "query": qs})
                    if parent.on_list is not None:
                        status, resp_body = parent.on_list(len(parent.list_calls), qs)
                        self._send_json(status, resp_body)
                        return
                    self._send_json(200, {"runtimes": []})
                    return
                self._send_json(404, {"error": {"code": 404, "message": "not found"}})

            def do_DELETE(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                rt_id = parsed.path.rsplit("/", 1)[-1]
                parent.delete_calls.append(rt_id)
                if parent.on_delete is not None:
                    status, resp_body = parent.on_delete(rt_id)
                    self._send_json(status, resp_body)
                    return
                self._send_json(200, {"done": True})

        class _DaemonThreadingServer(ThreadingHTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self._server = _DaemonThreadingServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *exc: Any) -> None:
        for s in self._sessions:
            try:
                s.close()
            except Exception:
                pass
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2.0)


def _lro_error_payload(
    *,
    grpc_code: int = 8,
    message: str = "No runtimes currently available for requested accelerator",
    reasons: list[str] | tuple[str, ...] = ("NO_RUNTIMES",),
    op_name: str = "operations/op-no-runtimes",
) -> dict[str, Any]:
    return {
        "name": op_name,
        "done": True,
        "error": {
            "code": grpc_code,
            "message": message,
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": r,
                    "domain": "colab.googleapis.com",
                }
                for r in reasons
            ],
        },
    }


def _make_runner_for_http_server(
    tmp_path: Path,
    server: _RealColabPublicApiHttpServer,
    *,
    start_dt: datetime | None = None,
    **cfg_kw: Any,
) -> tuple[FakeClock, RunnerConfig, list[Any], Any, R33ColabRunner]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    clock = FakeClock(start_dt or datetime(2027, 1, 15, 0, 10, 0, tzinfo=timezone.utc))
    ledger = tmp_path / "boot_attempts.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, items, grant, store, shim, sha = _build_fixture(tmp_path, stage="monthly_oof")
    cfg = replace(
        cfg,
        gpu_type="A100",
        public_api_session_cu_cap=360.0,
        boot_attempts_ledger=ledger,
        **cfg_kw,
    )
    api_state = FakePublicApiState(clock, token_ttl_s=10**7)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=store,
        clock=clock,
        default_shim_sha256=shim,
        default_producer_sha=sha,
    )
    client = ColabPublicApiClient(
        api_base=server.base_url,
        token_provider=lambda: CANARY_OAUTH_TOKEN,
        quota_project_provider=lambda: CANARY_QUOTA_PROJECT,
        session=server.new_session(),
        request_timeout_s=5.0,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
    )
    runner = R33ColabRunner(
        cfg,
        transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    return clock, cfg, items, grant, runner


# ---------------------------------------------------------------------------
# 1. Five LRO `NO_RUNTIMES` mirrors of the 5 HTTP 503 tests (via real HTTPServer)
# ---------------------------------------------------------------------------


def test_1040_lro_no_runtimes_confirmed_absent_retries_40_to_50m_up_to_10_via_real_http_server(
    tmp_path: Path,
) -> None:
    """Mirror 1 of 5: Real HTTPServer returns LRO error with reason=NO_RUNTIMES ->
    5m settle -> list_runtimes()==[] -> 40-50m randomized retries up to 10 -> gpu_unavailable
    + immediate alert notifying Wei (NO auto-Modal fallback)."""
    # Alias compatibility check
    assert _is_public_api_503_error is _is_public_api_capacity_unavailable_error

    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": f"operations/op-{n}", "done": False})
        srv.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",), op_name=path.lstrip("/")))
        srv.on_list = lambda n, qs: (200, {"runtimes": []})

        clock, cfg, items, grant, runner = _make_runner_for_http_server(tmp_path, srv)
        post_times: list[float] = []
        orig_on_post = srv.on_post

        def _track_post(n: int, qs: dict[str, str], body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            post_times.append(clock.epoch())
            return orig_on_post(n, qs, body)

        srv.on_post = _track_post
        res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-1040-no-rt")

    assert res.status == "gpu_unavailable"
    assert len(srv.post_calls) == 10
    assert len(srv.get_op_calls) == 10
    assert len(srv.list_calls) == 20  # 10 preflight + 10 post-5m-settle list checks
    # Inter-boot spacing must be in [40 min, 50 min] (2400..3000s) for every retry gap
    gaps = [b - a for a, b in zip(post_times, post_times[1:])]
    assert len(gaps) == 9
    assert all(2400.0 <= g <= 3000.0 + 1e-6 for g in gaps), f"gaps={gaps}"
    # Shared boot ledger records 10 attempts + 10 confirmed_absent stops
    rows = [json.loads(ln) for ln in cfg.boot_attempts_ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert sum(1 for r in rows if r.get("event") == "boot_attempt") == 10
    assert sum(1 for r in rows if r.get("event") == "machine_stopped" and r.get("reason") == "confirmed_absent") == 10
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is None
    assert len(snap.active_public_api_runtimes) == 0
    # Immediate alert notifies Wei, never mentions auto Modal
    gpu_alerts = [a for a in res.alerts if a.code == "gpu_unavailable"]
    assert len(gpu_alerts) == 1
    assert "不自動改用 Modal" in gpu_alerts[0].message
    assert "36" not in gpu_alerts[0].message


def test_1040_lro_no_runtimes_503_and_429_no_runtimes_share_combined_10_attempts(tmp_path: Path) -> None:
    """Mirror 2 of 5: LRO NO_RUNTIMES + HTTP 503 + HTTP 429 NO_RUNTIMES share the SAME 10-attempt budget."""
    with _RealColabPublicApiHttpServer() as srv:
        def _mixed_post(n: int, qs: dict[str, str], body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            rem = n % 3
            if rem == 1:
                return 200, {"name": f"operations/op-{n}", "done": False}
            if rem == 2:
                return 503, {"error": {"code": 503, "status": "UNAVAILABLE", "message": "No A100 capacity"}}
            return 429, {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "NO_RUNTIMES"}}

        srv.on_post = _mixed_post
        srv.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",)))
        srv.on_list = lambda n, qs: (200, {"runtimes": []})

        _, _, items, grant, runner = _make_runner_for_http_server(tmp_path, srv)
        res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-1040-mix")

    assert res.status == "gpu_unavailable"
    assert len(srv.post_calls) == 10
    assert len(srv.get_op_calls) == 4  # attempts 1, 4, 7, 10


def test_1040_lro_no_runtimes_own_machine_in_list_never_opens_second_vm(tmp_path: Path) -> None:
    """Mirror 3 of 5: LRO NO_RUNTIMES -> 5m settle -> own machine appears in list_runtimes -> 1 POST + DELETE."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": "operations/op-1", "done": False})
        srv.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",)))
        srv.on_list = lambda n, qs: (
            (200, {"runtimes": []})
            if not srv.post_calls
            else (
                200,
                {
                    "runtimes": [
                        {
                            "name": "runtimes/sv-r33-own-vm-1",
                            "connectionInfo": {
                                "endpoint": "sv-r33-own-vm-1",
                                "url": "https://example.invalid/proxy",
                                "token": "tok",
                                "expireTime": "2099-01-01T00:00:00Z",
                            },
                            "runtimeSpec": {"variant": "VARIANT_GPU", "accelerator": "A100", "shape": "SHAPE_STANDARD"},
                        }
                    ]
                },
            )
        )
        _, _, items, grant, runner = _make_runner_for_http_server(tmp_path, srv)
        with pytest.raises(UnconfirmedVmError, match="own_runtimes_present"):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-1040-own")

    assert len(srv.post_calls) == 1
    assert len(srv.delete_calls) == 1


def test_1040_lro_no_runtimes_unreadable_list_or_403_stops_immediately(tmp_path: Path) -> None:
    """Mirror 4 of 5: LRO NO_RUNTIMES -> list_runtimes 500 stops immediately (1 POST); 403 writes global_block."""
    # (a) list 500 -> UnconfirmedVmError, 1 POST
    with _RealColabPublicApiHttpServer() as srv_a:
        srv_a.on_post = lambda n, qs, body: (200, {"name": "operations/op-a", "done": False})
        srv_a.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",)))
        srv_a.on_list = lambda n, qs: (
            (200, {"runtimes": []}) if not srv_a.post_calls else (500, {"error": {"code": 500, "message": "internal"}})
        )
        d_a = tmp_path / "list_500"; d_a.mkdir()
        _, _, items_a, grant_a, runner_a = _make_runner_for_http_server(d_a, srv_a)
        with pytest.raises(UnconfirmedVmError, match="list_error="):
            runner_a.run(auth_grant=grant_a, stage_items=items_a, session_name="sv-1040-l500")
        assert len(srv_a.post_calls) == 1

    # (b) list 403 -> global_block persisted, 1 POST
    with _RealColabPublicApiHttpServer() as srv_b:
        srv_b.on_post = lambda n, qs, body: (200, {"name": "operations/op-b", "done": False})
        srv_b.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",)))
        srv_b.on_list = lambda n, qs: (
            (200, {"runtimes": []})
            if not srv_b.post_calls
            else (403, {"error": {"code": 403, "message": "PERMISSION_DENIED"}})
        )
        d_b = tmp_path / "list_403"; d_b.mkdir()
        clock_b, cfg_b, items_b, grant_b, runner_b = _make_runner_for_http_server(d_b, srv_b)
        with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=http_403"):
            runner_b.run(auth_grant=grant_b, stage_items=items_b, session_name="sv-1040-l403")
        assert len(srv_b.post_calls) == 1
        snap_b = read_boot_ledger_snapshot(cfg_b.boot_attempts_ledger, now_utc=clock_b.now())
        assert snap_b.unresolved_block is not None


def test_1040_lro_no_runtimes_respects_shared_boot_ledger_18_daily_cap(tmp_path: Path) -> None:
    """Mirror 5 of 5: Prior boots in shared ledger count toward 18/day cap; 16 prior -> 2 more POSTs -> gpu_unavailable."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": f"operations/op-{n}", "done": False})
        srv.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",)))
        srv.on_list = lambda n, qs: (200, {"runtimes": []})

        # Start at 2027-01-15 09:00Z = 17:00+08:00 (01:00 PST, fresh LA day!), after 16 boots from 00:10..11:25 TW
        clock, cfg, items, grant, runner = _make_runner_for_http_server(
            tmp_path,
            srv,
            start_dt=datetime(2027, 1, 15, 9, 0, 0, tzinfo=timezone.utc),
        )
        base_dt = datetime(2027, 1, 14, 16, 10, 0, tzinfo=timezone.utc)  # 2027-01-15 00:10+08
        for idx in range(16):
            ts = base_dt + timedelta(minutes=45 * idx)
            res_b = reserve_boot_attempt(
                cfg.boot_attempts_ledger,
                now_utc=ts,
                card_id="1054",
                accelerator="A100",
                transport="public_api",
                runtime_id=f"sv-prior-{idx}",
            )
            record_machine_stopped(
                cfg.boot_attempts_ledger,
                attempt_id=res_b.attempt_id,
                runtime_id=f"sv-prior-{idx}",
                reason="stopped",
                card_id="1054",
                accelerator="A100",
                transport="public_api",
                now_utc=ts + timedelta(minutes=1),
            )
        res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-1040-cap")

    assert res.status == "gpu_unavailable"
    assert len(srv.post_calls) == 2


# ---------------------------------------------------------------------------
# 2. Strict block override (3 tests: extra reason, grpc_code 7/16, underscore substrings)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "reasons",
    [
        ("NO_RUNTIMES", "ACCOUNT_SUSPENDED"),
        ("NO_RUNTIMES", "QUOTA_POLICY_HALT"),
    ],
)
def test_1040_strict_block_extra_error_reason_alongside_no_runtimes(
    tmp_path: Path, reasons: tuple[str, ...]
) -> None:
    """Any reason besides NO_RUNTIMES overrides NO_RUNTIMES -> global_block + 1 POST total."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": "operations/op-1", "done": False})
        srv.on_get_op = lambda n, path: (
            200,
            _lro_error_payload(grpc_code=8, message="capacity check failed", reasons=reasons),
        )
        clock, cfg, items, grant, runner = _make_runner_for_http_server(tmp_path, srv)
        with pytest.raises((BootAbuseBlockedError, UnconfirmedVmError)):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-1040-extra")

    assert len(srv.post_calls) == 1
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is not None


@pytest.mark.parametrize("grpc_code", [7, 16])
def test_1040_strict_block_grpc_code_7_and_16_overrides_no_runtimes(
    tmp_path: Path, grpc_code: int
) -> None:
    """grpc_code 7 (PERMISSION_DENIED) or 16 (UNAUTHENTICATED) -> global_block + 1 POST total."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": "operations/op-1", "done": False})
        srv.on_get_op = lambda n, path: (
            200,
            _lro_error_payload(grpc_code=grpc_code, message="no runtime available", reasons=("NO_RUNTIMES",)),
        )
        clock, cfg, items, grant, runner = _make_runner_for_http_server(tmp_path, srv)
        with pytest.raises((BootAbuseBlockedError, UnconfirmedVmError)):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-1040-grpc")

    assert len(srv.post_calls) == 1
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is not None


@pytest.mark.parametrize(
    "msg",
    [
        "error:account_suspended_by_risk",
        "code=access_denied_for_accelerator",
        "err_user_unauth_caller",
        "flag_abusive_pattern_detected",
        "status_account_blocked_now",
        "policy_forbidden_region",
    ],
)
def test_1040_strict_block_underscore_substrings_override_no_runtimes(
    tmp_path: Path, msg: str
) -> None:
    """Substring block wording (NO \\b so underscore-joined tokens still match!) -> global_block + 1 POST."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": "operations/op-1", "done": False})
        srv.on_get_op = lambda n, path: (
            200,
            _lro_error_payload(grpc_code=8, message=msg, reasons=("NO_RUNTIMES",)),
        )
        clock, cfg, items, grant, runner = _make_runner_for_http_server(tmp_path, srv)
        with pytest.raises((BootAbuseBlockedError, UnconfirmedVmError)):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-1040-substr")

    assert len(srv.post_calls) == 1
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is not None


# ---------------------------------------------------------------------------
# 3. `list_runtimes()` non-empty `nextPageToken` never treated as empty
# ---------------------------------------------------------------------------


def test_1040_list_runtimes_nonempty_next_page_token_never_treated_as_empty(tmp_path: Path) -> None:
    """Page 1 empty + non-empty nextPageToken -> follows page 2 (finds own VM, 1 POST);
    looping/duplicate nextPageToken fails closed (NEVER treated as empty, 1 POST)."""
    # Case A: page 1 empty with nextPageToken="p2", page 2 has own VM -> MUST detect own VM (1 POST)
    with _RealColabPublicApiHttpServer() as srv_a:
        srv_a.on_post = lambda n, qs, body: (200, {"name": "operations/op-1", "done": False})
        srv_a.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",)))

        def _paged_list(n: int, qs: dict[str, str]) -> tuple[int, dict[str, Any]]:
            if not srv_a.post_calls:
                return 200, {"runtimes": []}
            if not qs.get("pageToken"):
                return 200, {"runtimes": [], "nextPageToken": "p2"}
            return 200, {
                "runtimes": [
                    {
                        "name": "runtimes/sv-r33-page2-vm",
                        "connectionInfo": {
                            "endpoint": "sv-r33-page2-vm",
                            "url": "https://example.invalid/p2",
                            "token": "tok",
                            "expireTime": "2099-01-01T00:00:00Z",
                        },
                        "runtimeSpec": {"variant": "VARIANT_GPU", "accelerator": "A100", "shape": "SHAPE_STANDARD"},
                    }
                ]
            }

        srv_a.on_list = _paged_list
        d_a = tmp_path / "paged_vm"; d_a.mkdir()
        _, _, items_a, grant_a, runner_a = _make_runner_for_http_server(d_a, srv_a)
        with pytest.raises(UnconfirmedVmError, match="own_runtimes_present"):
            runner_a.run(auth_grant=grant_a, stage_items=items_a, session_name="sv-1040-p2")
        assert len(srv_a.post_calls) == 1
        assert len(srv_a.list_calls) == 3  # 1 preflight + 2 paginated post-settle calls

    # Case B: duplicate nextPageToken loop -> fail closed (NOT treated as empty -> 1 POST only!)
    with _RealColabPublicApiHttpServer() as srv_b:
        srv_b.on_post = lambda n, qs, body: (200, {"name": "operations/op-1", "done": False})
        srv_b.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",)))
        srv_b.on_list = lambda n, qs: (
            (200, {"runtimes": []})
            if not srv_b.post_calls
            else (200, {"runtimes": [], "nextPageToken": "stuck-token"})
        )
        d_b = tmp_path / "paged_loop"; d_b.mkdir()
        _, _, items_b, grant_b, runner_b = _make_runner_for_http_server(d_b, srv_b)
        with pytest.raises(UnconfirmedVmError, match="list_error="):
            runner_b.run(auth_grant=grant_b, stage_items=items_b, session_name="sv-1040-loop")
        assert len(srv_b.post_calls) == 1


# ---------------------------------------------------------------------------
# 4. HTTP 429 three-way classification (assert total POST requests!)
# ---------------------------------------------------------------------------


def test_1040_http_429_three_way_block_vs_no_runtimes_vs_generic_rate_limit(tmp_path: Path) -> None:
    """Card #1040 12/29 supplement (overrides #996):
    1) 429 with block/suspend/denied wording -> global_block + total POST == 1
    2) 429 with NO_RUNTIMES -> retries up to 10 -> gpu_unavailable + NO global_block
    3) Generic 429 (e.g. Too many requests, no NO_RUNTIMES) -> immediate stop + notify Claude + total POST == 1 + NO global_block
    """
    # 1) 429 + block wording
    with _RealColabPublicApiHttpServer() as srv1:
        srv1.on_post = lambda n, qs, body: (
            429,
            {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "account_suspended_rate_block"}},
        )
        d1 = tmp_path / "c429_block"; d1.mkdir()
        clock1, cfg1, items1, grant1, runner1 = _make_runner_for_http_server(d1, srv1)
        with pytest.raises(BootAbuseBlockedError):
            runner1.run(auth_grant=grant1, stage_items=items1, session_name="sv-429-blk")
        assert len(srv1.post_calls) == 1
        assert read_boot_ledger_snapshot(cfg1.boot_attempts_ledger, now_utc=clock1.now()).unresolved_block is not None

    # 2) 429 + NO_RUNTIMES -> retries up to 10 -> gpu_unavailable
    with _RealColabPublicApiHttpServer() as srv2:
        srv2.on_post = lambda n, qs, body: (
            429,
            {
                "error": {
                    "code": 429,
                    "status": "RESOURCE_EXHAUSTED",
                    "message": "RESOURCE_EXHAUSTED: NO_RUNTIMES for A100",
                    "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "NO_RUNTIMES"}],
                }
            },
        )
        d2 = tmp_path / "c429_nort"; d2.mkdir()
        clock2, cfg2, items2, grant2, runner2 = _make_runner_for_http_server(d2, srv2)
        res2 = runner2.run(auth_grant=grant2, stage_items=items2, session_name="sv-429-nort")
        assert res2.status == "gpu_unavailable"
        assert len(srv2.post_calls) == 10
        assert read_boot_ledger_snapshot(cfg2.boot_attempts_ledger, now_utc=clock2.now()).unresolved_block is None

    # 3) Generic 429 (Too many requests, NO `NO_RUNTIMES`) -> 1 POST, 0 retries, notifies Claude, NO global_block
    with _RealColabPublicApiHttpServer() as srv3:
        srv3.on_post = lambda n, qs, body: (
            429,
            {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "Too many requests"}},
        )
        d3 = tmp_path / "c429_generic"; d3.mkdir()
        clock3, cfg3, items3, grant3, runner3 = _make_runner_for_http_server(d3, srv3)
        with pytest.raises(PublicApiRateLimitStopError):
            runner3.run(auth_grant=grant3, stage_items=items3, session_name="sv-429-gen")
        assert len(srv3.post_calls) == 1
        assert read_boot_ledger_snapshot(cfg3.boot_attempts_ledger, now_utc=clock3.now()).unresolved_block is None
        rl_alerts = [a for a in runner3.alerts if a.code == "public_api_http_429_rate_limit_stop"]
        assert len(rl_alerts) == 1
        assert "Claude" in rl_alerts[0].message


# ---------------------------------------------------------------------------
# 5. Auto pinned venv + preflight via BOTH `cli` AND `poller/c3_worker.execute_job_spec`
# ---------------------------------------------------------------------------


def test_1040_auto_venv_lock_and_setup_via_cli_and_execute_job_spec(tmp_path: Path) -> None:
    """Both formal entrypoints (`cli` and `poller/c3_worker.execute_job_spec` with `extra_runner_config={}`)
    auto-locate `modal_lock.txt`, verify sha256, auto-build uv 0.7.19 + build_lock command with
    CYTHON_FORCE_REGEN=1, upload lock, pass `--lock` to `env.probe`, and forward `gpu_wait_max_attempts`."""
    # Entrypoint 1: `cli.py`
    repo, sha = _make_mini_git_repo(tmp_path / "cli_case")
    cfg_base, stage_items = _make_config_and_inputs(tmp_path / "cli_case", repo=repo, producer_sha=sha)
    default_lock = resolve_default_venv_lock_path(repo)
    assert default_lock == (repo / "scripts" / "r33_colab" / "env" / "lock" / "modal_lock.txt").resolve()

    parser = build_arg_parser()
    args = parser.parse_args(
        [
            "--run-key", cfg_base.run_key,
            "--cohort-id", cfg_base.cohort_id,
            "--run-mode", cfg_base.run_mode,
            "--stage", cfg_base.stage,
            "--producer-source-sha", sha,
            "--request-sha256", cfg_base.request_sha256,
            "--lock-sha256", cfg_base.lock_sha256,
            "--shim-sha256", cfg_base.shim_sha256,
            "--lock-receipt-path", str(cfg_base.lock_receipt_path),
            "--repo-root", str(repo),
            "--runs-root", str(cfg_base.runs_root),
            "--shim-source-root", str(cfg_base.shim_source_root),
            "--gcs-bucket-name", str(cfg_base.gcs_bucket_name),
            "--gpu-wait-max-attempts", "7",
        ]
    )
    cli_cfg = runner_config_from_args(args)
    assert cli_cfg.venv_lock_path is None
    assert cli_cfg.venv_setup_command is None
    assert cli_cfg.resolved_venv_lock_path == default_lock
    setup_cmd = cli_cfg.resolved_venv_setup_command
    assert setup_cmd is not None
    joined_cmd = " ".join(setup_cmd)
    assert "uv==0.7.19" in joined_cmd
    assert "CYTHON_FORCE_REGEN=1" in joined_cmd
    assert "build_lock" in joined_cmd
    assert "--venv" in joined_cmd and "/content/r33_colab/venv" in joined_cmd
    assert "--lock" in joined_cmd and "/content/r33_colab/work/modal_lock.txt" in joined_cmd
    assert "--expected-sha256" in joined_cmd and cfg_base.lock_sha256 in joined_cmd
    assert "--python" in joined_cmd and "3.12.10" in joined_cmd
    probe_cmd = cli_cfg.resolved_env_probe_command
    assert "--lock" in probe_cmd and "/content/r33_colab/work/modal_lock.txt" in probe_cmd
    assert cli_cfg.gpu_wait_max_attempts == 7

    # Execute full CLI-constructed config through R33ColabRunner
    clock = FakeClock()
    transport = FakeColabTransport(
        status_seq=[{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}],
        default_shim_sha256=cli_cfg.shim_sha256,
        default_producer_sha=sha,
        clock=clock,
    )
    res_cli = R33ColabRunner(
        cli_cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now
    ).run(auth_grant=_make_grant(cli_cfg, "g-cli-auto"), stage_items=stage_items, session_name="sv-cli-auto")
    assert res_cli.status == "completed"
    assert "/content/modal_lock.txt" in transport.uploaded_files
    assert "modal_lock.txt" in transport.exec_script_contents["prepare_vm.py"]
    assert "setup_venv_launch.py" in transport.exec_scripts
    assert "run_probe.py" in transport.exec_scripts
    assert "--lock" in transport.exec_script_contents["run_probe.py"]
    assert "uv==0.7.19" in transport.exec_script_contents["setup_venv_launch.py"]

    # Entrypoint 2: `poller/c3_worker.py:execute_job_spec` with `extra_runner_config={}`
    wdir = tmp_path / "worker_case"; wdir.mkdir()
    w_repo, w_sha = _make_mini_git_repo(wdir)
    w_cfg_base, w_items = _make_config_and_inputs(wdir, repo=w_repo, producer_sha=w_sha)
    for it in w_items:
        os.chmod(it.local_path, 0o600)
    manifest_path = wdir / "stage_manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "cohort_id": w_cfg_base.cohort_id,
                "request_sha256": w_cfg_base.request_sha256,
                "items": [
                    {
                        "rel_path": it.rel_path,
                        "local_path": str(it.local_path),
                        "sha256": it.sha256,
                        "category": it.category,
                    }
                    for it in w_items
                ],
            }
        ),
        encoding="utf-8",
    )
    os.chmod(manifest_path, 0o600)
    status_path = wdir / "worker_status.json"
    spec_path = wdir / "job_spec.json"
    from scripts.r33_colab.runner.runner import compute_shim_tree_sha256
    real_shim_sha = compute_shim_tree_sha256(Path(__file__).resolve().parents[2] / "shim")
    spec_path.write_text(
        json.dumps(
            {
                "mode": "run",
                "boot_backend": "cli",
                "gpu_type": "L4",
                "gpu_wait_max_attempts": 10,
                "gpu_wait_poll_interval_s": 2400.0,
                "session_id": "sv-worker-auto",
                "run_key": w_cfg_base.run_key,
                "cohort_id": w_cfg_base.cohort_id,
                "request_kind": "oof",
                "request_path": w_items[1].rel_path,
                "request_sha256": w_cfg_base.request_sha256,
                "stage": w_cfg_base.stage,
                "producer_source_sha": w_sha,
                "lock_sha256": w_cfg_base.lock_sha256,
                "shim_sha256": real_shim_sha,
                "lock_receipt_path": str(w_cfg_base.lock_receipt_path),
                "stage_items_manifest": str(manifest_path),
                "repo_root": str(w_repo),
                "runs_root": str(w_cfg_base.runs_root),
                "shim_source_root": str(w_cfg_base.shim_source_root),
                "keychain_service": "com.stockvision.r33-colab-poller",
                "bucket_keychain_account": "gcs-models-bucket",
                "extra_runner_config": {},  # Explicitly empty!
                "colab_bin": "fake-colab",
                "worker_heartbeat_interval_seconds": 0,
                "c3_grant": {
                    "grant_id": "g-worker-auto",
                    "run_key": w_cfg_base.run_key,
                    "request_sha256": w_cfg_base.request_sha256,
                    "authorized_by": "AngusRepo",
                    "authorized_at": "2027-01-15T00:00:00+00:00",
                    "grant_kind": "initial",
                },
                "status_path": str(status_path),
            }
        ),
        encoding="utf-8",
    )
    os.chmod(spec_path, 0o600)

    from scripts.r33_colab import runner as real_runner_mod

    w_clock = FakeClock(datetime(2027, 1, 16, 0, 0, 0, tzinfo=timezone.utc))
    w_transport = FakeColabTransport(
        status_seq=[{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}],
        default_shim_sha256=real_shim_sha,
        default_producer_sha=w_sha,
        clock=w_clock,
    )
    captured_runner_cfgs: list[RunnerConfig] = []

    def _real_runner_with_fake_transport(config: RunnerConfig, transport: Any, **kw: Any) -> R33ColabRunner:
        captured_runner_cfgs.append(config)
        return R33ColabRunner(
            config,
            w_transport,
            sleep_fn=w_clock.sleep,
            monotonic_fn=w_clock.monotonic,
            now_fn=w_clock.now,
        )

    patched_mod = types.SimpleNamespace(
        RunnerConfig=real_runner_mod.RunnerConfig,
        R33ColabRunner=_real_runner_with_fake_transport,
        ColabTransport=lambda **kw: w_transport,
        GcsHeartbeatWriter=None,
        AuthGrant=real_runner_mod.AuthGrant,
        StageItem=real_runner_mod.StageItem,
    )
    class _FakeKeychain:
        def read_secret(self, service: str, account: str) -> str:
            return str(w_cfg_base.gcs_bucket_name)

    rc = execute_job_spec(
        spec_path,
        runner_module_loader=lambda: patched_mod,
        keychain=_FakeKeychain(),
        gcs_bucket_loader=lambda name: {"bucket": name},
    )
    assert rc == 0
    assert len(captured_runner_cfgs) == 1
    assert captured_runner_cfgs[0].gpu_wait_max_attempts == 10
    assert captured_runner_cfgs[0].resolved_venv_lock_path == resolve_default_venv_lock_path(w_repo)
    assert "/content/modal_lock.txt" in w_transport.uploaded_files
    assert "modal_lock.txt" in w_transport.exec_script_contents["prepare_vm.py"]
    assert "setup_venv_launch.py" in w_transport.exec_scripts
    assert "run_probe.py" in w_transport.exec_scripts
    assert "--lock" in w_transport.exec_script_contents["run_probe.py"]


def test_1040_missing_lock_sha_mismatch_or_missing_setup_refuses_boot_0_boots(tmp_path: Path) -> None:
    """Missing lock file, sha256 mismatch, or missing setup command all fail BEFORE boot (0 boots),
    and `c3_adapter.validate_preflight` catches them + checks actual GPU rate."""
    # 1) Missing lock file -> 0 boots in runner + caught by c3_adapter.validate_preflight
    d1 = tmp_path / "missing_lock"; d1.mkdir()
    repo1, sha1 = _make_mini_git_repo(d1)
    cfg1, items1 = _make_config_and_inputs(d1, repo=repo1, producer_sha=sha1)
    (repo1 / "scripts" / "r33_colab" / "env" / "lock" / "modal_lock.txt").unlink()
    c1 = FakeClock()
    t1 = FakeColabTransport(
        status_seq=[{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}],
        default_shim_sha256=cfg1.shim_sha256, default_producer_sha=sha1, clock=c1,
    )
    with pytest.raises(StagingVerificationError, match="venv_lock_missing"):
        R33ColabRunner(cfg1, t1, sleep_fn=c1.sleep, monotonic_fn=c1.monotonic, now_fn=c1.now).run(
            auth_grant=_make_grant(cfg1, "g-miss"), stage_items=items1, session_name="sv-miss"
        )
    assert t1.new_calls == []

    # 2) SHA256 mismatch -> 0 boots in runner + caught by c3_adapter.validate_preflight
    d2 = tmp_path / "sha_mismatch"; d2.mkdir()
    repo2, sha2 = _make_mini_git_repo(d2)
    cfg2, items2 = _make_config_and_inputs(d2, repo=repo2, producer_sha=sha2)
    cfg2_bad = replace(cfg2, lock_sha256="f" * 64)
    c2 = FakeClock()
    t2 = FakeColabTransport(
        status_seq=[{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}],
        default_shim_sha256=cfg2.shim_sha256, default_producer_sha=sha2, clock=c2,
    )
    with pytest.raises(StagingVerificationError, match="venv_lock_sha256_mismatch"):
        R33ColabRunner(cfg2_bad, t2, sleep_fn=c2.sleep, monotonic_fn=c2.monotonic, now_fn=c2.now).run(
            auth_grant=_make_grant(cfg2_bad, "g-badsha"), stage_items=items2, session_name="sv-badsha"
        )
    assert t2.new_calls == []

    # 3) Explicit empty setup command with no pre-existing venv -> 0 boots
    d3 = tmp_path / "no_setup"; d3.mkdir()
    repo3, sha3 = _make_mini_git_repo(d3)
    cfg3, items3 = _make_config_and_inputs(d3, repo=repo3, producer_sha=sha3)
    cfg3_empty = replace(cfg3, venv_setup_command=())
    c3 = FakeClock()
    t3 = FakeColabTransport(
        status_seq=[{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}],
        default_shim_sha256=cfg3.shim_sha256, default_producer_sha=sha3, clock=c3,
    )
    with pytest.raises(PinnedVenvError, match="venv_setup_command_missing"):
        R33ColabRunner(cfg3_empty, t3, sleep_fn=c3.sleep, monotonic_fn=c3.monotonic, now_fn=c3.now).run(
            auth_grant=_make_grant(cfg3_empty, "g-nosetup"), stage_items=items3, session_name="sv-nosetup"
        )
    assert t3.new_calls == []

    # 4) c3_adapter.validate_preflight catches missing lock, sha mismatch, and actual GPU CU rate
    receipt = tmp_path / "lock_receipt.json"
    receipt.write_text('{"image_id": "im-123"}', encoding="utf-8")
    fake_colab = tmp_path / "colab"
    fake_colab.write_text("#!/bin/sh\n", encoding="utf-8")
    os.chmod(fake_colab, 0o755)
    ledger = tmp_path / "b.jsonl"; ledger.write_text("", encoding="utf-8"); os.chmod(ledger, 0o600)
    sec = tmp_path / "sec.json"; sec.write_text('{"public_api_quota_project":"p"}', encoding="utf-8")
    os.chmod(sec, 0o600)

    ad_miss = C3AdapterConfig(
        runs_root=tmp_path / "runs", repo_root=repo1, lock_receipt_path=receipt,
        lock_sha256=cfg1.lock_sha256, shim_sha256="b" * 64, producer_source_sha="c" * 40, colab_bin=str(fake_colab),
    )
    assert "venv_lock_file_not_found" in ad_miss.validate_preflight()

    ad_badsha = C3AdapterConfig(
        runs_root=tmp_path / "runs", repo_root=repo2, lock_receipt_path=receipt,
        lock_sha256="f" * 64, shim_sha256="b" * 64, producer_source_sha="c" * 40, colab_bin=str(fake_colab),
    )
    assert "venv_lock_sha256_mismatch" in ad_badsha.validate_preflight()

    # Actual GPU rate check: 24h * A100 (11.77 CU/h) = 282.48 CU > 200 CU -> rejected for A100, ok for L4 (65.52 CU)!
    ad_a100_low = C3AdapterConfig(
        runs_root=tmp_path / "runs", repo_root=repo2, lock_receipt_path=receipt,
        lock_sha256=cfg2.lock_sha256, shim_sha256="b" * 64, producer_source_sha="c" * 40,
        colab_bin=str(fake_colab), boot_backend="public_api", gpu_type="A100",
        public_api_max_runtime_s=24 * 3600, public_api_session_cu_cap=200.0,
        boot_attempts_ledger=ledger, secrets_config_path=sec,
    )
    errs_a100 = ad_a100_low.validate_preflight()
    assert any(e.startswith("public_api_session_cu_cap_below_runtime:cap=200.0:min_cu=282.48") for e in errs_a100)

    ad_a100_ok = replace(ad_a100_low, public_api_session_cu_cap=360.0)
    assert ad_a100_ok.validate_preflight() == []

    ad_l4_ok = replace(ad_a100_low, gpu_type="L4", public_api_session_cu_cap=100.0)
    assert ad_l4_ok.validate_preflight() == []


# ---------------------------------------------------------------------------
# 6. Single-source CU caps & removal of auto-Modal fallback wording
# ---------------------------------------------------------------------------


def test_1040_single_source_cu_caps_and_no_auto_modal_wording() -> None:
    from scripts.r33_colab.runner import public_api as pub_mod
    from scripts.r33_colab.runner import runner as run_mod

    assert DEFAULT_PUBLIC_API_SESSION_CU_CAP == 15.0
    assert HARD_PUBLIC_API_SESSION_CU_CAP == 360.0
    assert pub_mod.HARD_PUBLIC_API_SESSION_CU_CAP == 360.0
    assert run_mod.HARD_PUBLIC_API_SESSION_CU_CAP == 360.0
    assert run_mod.DEFAULT_PUBLIC_API_SESSION_CU_CAP_BY_GPU == {"L4": 15.0, "A100": 360.0}
    assert STAGE_CU_CAPS["monthly_oof"] == 600.0
    assert STAGE_CU_CAPS["monthly_full_fit"] == 200.0
    assert OOF_STAGE_CU_CAP == STAGE_CU_CAPS["monthly_oof"] == 600.0
    assert FULL_FIT_STAGE_CU_CAP == STAGE_CU_CAPS["monthly_full_fit"] == 200.0
    assert MONTHLY_TOTAL_CU_CAP == 1200.0
    assert DECEMBER_TOTAL_CU_CAP == 400.0
    assert resolve_gpu_cu_per_hour("A100") == pytest.approx(11.77)
    assert resolve_gpu_cu_per_hour("L4") == pytest.approx(2.73)

    # Poller confirmation card & source code contain no "36 小時後自動改/退回 Modal"
    req = ExternalRequest(
        cohort_id="2027-01",
        request_kind="oof",
        request_path="walk_forward/oof_cohorts/2027-01/oof_request.json",
        request_sha256="a" * 64,
        run_key="r33-oof-2027-01-test",
        candidate_models=("LightGBM",),
        payload={"cohort_id": "2027-01"},
    )
    body = build_confirmation_card_body(
        req,
        CuBalanceSnapshot(remaining_cu=500.0, summary="colab usage"),
        boot_backend="public_api",
        gpu_type="A100",
        max_runtime_s=24 * 3600,
    )
    assert "40–50 分鐘" in body and "10 次" in body
    assert "通知 Wei 決定" in body
    assert "不自動改換其他機型或改用 Modal" in body
    assert "36 小時" not in body
    poller_src = Path(poller_mod.__file__).read_text(encoding="utf-8")
    assert "36 小時" not in poller_src
    assert "自動退回 Modal" not in poller_src
    assert "不會自動改用 Modal" in poller_src


# ---------------------------------------------------------------------------
# 7. Boot policy caps (18 Taipei / 18 Google LA / 6 rolling 4h / >=40m / 403 -> 0 req)
# ---------------------------------------------------------------------------


def test_1040_boot_policy_18_taipei_18_google_6_4h_40m_spacing_403_zero_requests(tmp_path: Path) -> None:
    assert DEFAULT_DAILY_BOOT_CAP == 18
    assert DEFAULT_GOOGLE_DAY_BOOT_CAP == 18
    assert DEFAULT_ROLLING_4H_BOOT_CAP == 6
    assert DEFAULT_BOOT_COOLDOWN_S == 2400.0
    assert GPU_WAIT_POLL_INTERVAL_MIN_S == 2400
    assert GPU_WAIT_POLL_INTERVAL_MAX_S == 3000
    assert GPU_WAIT_MAX_ATTEMPTS == 10

    # (a) 40-min cooldown & rolling 4h cap: 6 boots allowed, <40m blocked by cooldown, 7th within 4h blocked!
    l_4h = tmp_path / "l_4h.jsonl"; l_4h.write_text("", encoding="utf-8")
    t0 = datetime(2027, 1, 15, 0, 0, 0, tzinfo=timezone.utc)
    for i in range(6):
        at = t0 + timedelta(minutes=40 * i)
        res = reserve_boot_attempt(l_4h, now_utc=at, card_id="1040", accelerator="A100", transport="public_api")
        record_machine_stopped(
            l_4h, attempt_id=res.attempt_id, reason="stopped", card_id="1040",
            accelerator="A100", transport="public_api", now_utc=at + timedelta(minutes=1),
        )
        if i == 0:
            # 39 min after boot 0 -> blocked by 40-min cooldown!
            with pytest.raises(BootCooldownActiveError):
                check_boot_allowed(l_4h, now_utc=at + timedelta(minutes=39))
    # All 6 boots within 4h (0..200m) -> 7th at +235m blocked by rolling 4h cap!
    with pytest.raises(BootRolling4hCapExceededError):
        check_boot_allowed(l_4h, now_utc=t0 + timedelta(minutes=235))
    # At +241m: boot 0 aged past 4h AND >=40m since boot 5 -> allowed!
    snap_4h = check_boot_allowed(l_4h, now_utc=t0 + timedelta(minutes=241))
    assert snap_4h.attempts_last_4h == 5

    # (b) Google LA day cap (18/day America/Los_Angeles) blocks 19th even across Taipei midnight!
    # 2027-01-15 00:10 PST == 2027-01-15 08:10Z (16:10 TW); 18 boots x 45m = 13.5h -> ends 21:40Z (05:40 TW NEXT day!)
    l_la = tmp_path / "l_la.jsonl"; l_la.write_text("", encoding="utf-8")
    t_la = datetime(2027, 1, 15, 8, 10, 0, tzinfo=timezone.utc)
    for i in range(18):
        at = t_la + timedelta(minutes=45 * i)
        res = reserve_boot_attempt(l_la, now_utc=at, card_id="1040", accelerator="A100", transport="public_api")
        record_machine_stopped(
            l_la, attempt_id=res.attempt_id, reason="stopped", card_id="1040",
            accelerator="A100", transport="public_api", now_utc=at + timedelta(minutes=1),
        )
    # At t_la + 45m * 18 = 21:40Z (2027-01-16 05:40 TW: Taipei count < 18, BUT Google LA 2027-01-15 == 18!)
    with pytest.raises(BootGoogleDayCapExceededError, match="attempts_google_day=18"):
        check_boot_allowed(l_la, now_utc=t_la + timedelta(minutes=45 * 18 + 5))

    # (c) 19th in Taipei day blocked (check at 17:00 TW = 01:00 PST next LA day so ONLY Taipei 18/day fires)!
    l_tw = tmp_path / "l_tw.jsonl"; l_tw.write_text("", encoding="utf-8")
    t_tw = datetime(2027, 1, 14, 16, 10, 0, tzinfo=timezone.utc)  # 2027-01-15 00:10+08
    for i in range(18):
        at = t_tw + timedelta(minutes=45 * i)
        res = reserve_boot_attempt(
            l_tw, now_utc=at, card_id="1040", accelerator="A100", transport="public_api"
        )
        record_machine_stopped(
            l_tw, attempt_id=res.attempt_id, reason="stopped", card_id="1040",
            accelerator="A100", transport="public_api", now_utc=at + timedelta(minutes=1),
        )
    with pytest.raises(BootDailyCapExceededError, match="attempts_today=18"):
        check_boot_allowed(l_tw, now_utc=datetime(2027, 1, 15, 9, 0, 0, tzinfo=timezone.utc))

    # (d) After 403 global_block -> next runner.run() sends 0 HTTP requests!
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": "operations/should-never-run", "done": False})
        d_blk = tmp_path / "after_403"; d_blk.mkdir()
        clock, cfg, items, grant, runner = _make_runner_for_http_server(d_blk, srv)
        record_boot_abuse_block(
            cfg.boot_attempts_ledger,
            card_id="1040",
            reason="http_403:PERMISSION_DENIED",
            now_utc=clock.now() - timedelta(hours=2),
        )
        with pytest.raises(BootAbuseBlockedError):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-after-403")
        assert srv.post_calls == []
        assert srv.list_calls == []


# ---------------------------------------------------------------------------
# Card #1040 CR r1 & SA Rulings (必修 1-5, SA #2a, #2b, #3, #4, 建議 4-7)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("case_id", "lro_error_obj"),
    [
        ("code4_with_status", {"code": 4, "status": "DEADLINE_EXCEEDED", "message": "operation deadline exceeded"}),
        ("code4_no_status", {"code": 4}),
        ("code4_empty_message", {"code": 4, "message": ""}),
        ("text_only_no_runtimes", {"code": 8, "message": "NO_RUNTIMES: temporary A100 capacity exhausted"}),
    ],
)
def test_1040_r2_deadline_exceeded_and_text_only_no_runtimes_retry_up_to_10(
    tmp_path: Path,
    case_id: str,
    lro_error_obj: dict[str, Any],
) -> None:
    """必修 1: LRO DEADLINE_EXCEEDED (with/without status, empty message) and text-only NO_RUNTIMES
    (without structured details[].reason) all enter the 10-attempt capacity retry flow."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": f"operations/op-{case_id}-{n}", "done": False})
        srv.on_get_op = lambda n, path: (
            200,
            {"name": path.lstrip("/"), "done": True, "error": dict(lro_error_obj)},
        )
        srv.on_list = lambda n, qs: (200, {"runtimes": []})

        clock, cfg, items, grant, runner = _make_runner_for_http_server(tmp_path / case_id, srv)
        res = runner.run(auth_grant=grant, stage_items=items, session_name=f"sv-{case_id}")

    assert res.status == "gpu_unavailable"
    assert len(srv.post_calls) == 10
    assert len(srv.get_op_calls) == 10
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is None
    assert len(snap.active_public_api_runtimes) == 0


@pytest.mark.parametrize(
    ("case_id", "lro_error_obj"),
    [
        (
            "code4_with_block_wording",
            {"code": 4, "status": "DEADLINE_EXCEEDED", "message": "account suspended"},
        ),
        (
            "text_only_no_runtimes_with_block_wording",
            {"code": 8, "message": "NO_RUNTIMES because account suspended"},
        ),
    ],
)
def test_1040_r2_deadline_exceeded_and_text_no_runtimes_block_wording_stops_after_1_and_blocks(
    tmp_path: Path,
    case_id: str,
    lro_error_obj: dict[str, Any],
) -> None:
    """必修 1 (strict block priority): block wording overrides DEADLINE_EXCEEDED / text-only NO_RUNTIMES ->
    1 attempt only + global_block persisted."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": f"operations/op-{case_id}-{n}", "done": False})
        srv.on_get_op = lambda n, path: (
            200,
            {"name": path.lstrip("/"), "done": True, "error": dict(lro_error_obj)},
        )
        srv.on_list = lambda n, qs: (200, {"runtimes": []})

        clock, cfg, items, grant, runner = _make_runner_for_http_server(tmp_path / case_id, srv)
        with pytest.raises((BootAbuseBlockedError, UnconfirmedVmError)):
            runner.run(auth_grant=grant, stage_items=items, session_name=f"sv-{case_id}")

    assert len(srv.post_calls) == 1
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is not None


def test_1040_r2_403_substring_removed_op_id_and_trace_id_no_false_block_real_403_blocks(
    tmp_path: Path,
) -> None:
    """必修 2: op ID `a1b403cd9f` in 503 and trace ID `7f403ab1` in 500 NEVER trigger false global_block,
    while real HTTP status_code=403 still triggers global_block after 1 attempt."""
    # (a) LRO / POST 503 with op ID containing `403` -> retries up to 10, NO global_block
    with _RealColabPublicApiHttpServer() as srv_a:
        srv_a.on_post = lambda n, qs, body: (
            503,
            {"error": {"code": 503, "message": f"UNAVAILABLE op=a1b403cd9f attempt={n}"}},
        )
        srv_a.on_list = lambda n, qs: (200, {"runtimes": []})
        clock_a, cfg_a, items_a, grant_a, runner_a = _make_runner_for_http_server(tmp_path / "op_403", srv_a)
        res_a = runner_a.run(auth_grant=grant_a, stage_items=items_a, session_name="sv-op403")
    assert res_a.status == "gpu_unavailable"
    assert len(srv_a.post_calls) == 10
    assert read_boot_ledger_snapshot(cfg_a.boot_attempts_ledger, now_utc=clock_a.now()).unresolved_block is None

    # (b) Boot 500 with trace ID `7f403ab1` -> stops as UnconfirmedVmError, NO global_block!
    with _RealColabPublicApiHttpServer() as srv_b:
        srv_b.on_post = lambda n, qs, body: (
            500,
            {"error": {"code": 500, "message": "Internal error trace_id=7f403ab1"}},
        )
        srv_b.on_list = lambda n, qs: (200, {"runtimes": []})
        clock_b, cfg_b, items_b, grant_b, runner_b = _make_runner_for_http_server(tmp_path / "trace_403", srv_b)
        with pytest.raises(UnconfirmedVmError):
            runner_b.run(auth_grant=grant_b, stage_items=items_b, session_name="sv-trace403")
    assert len(srv_b.post_calls) == 1
    assert read_boot_ledger_snapshot(cfg_b.boot_attempts_ledger, now_utc=clock_b.now()).unresolved_block is None

    # (c) Real HTTP status_code=403 -> still triggers global_block after 1 attempt!
    with _RealColabPublicApiHttpServer() as srv_c:
        srv_c.on_post = lambda n, qs, body: (
            403,
            {"error": {"code": 403, "message": "Permission denied on project"}},
        )
        srv_c.on_list = lambda n, qs: (200, {"runtimes": []})
        clock_c, cfg_c, items_c, grant_c, runner_c = _make_runner_for_http_server(tmp_path / "real_403", srv_c)
        with pytest.raises(BootAbuseBlockedError):
            runner_c.run(auth_grant=grant_c, stage_items=items_c, session_name="sv-real403")
    assert len(srv_c.post_calls) == 1
    assert read_boot_ledger_snapshot(cfg_c.boot_attempts_ledger, now_utc=clock_c.now()).unresolved_block is not None


def test_1040_r2_403_client_error_forbidden_for_url_transport_only_and_warmup_stops_attempt_1(
    tmp_path: Path,
) -> None:
    """必修 3: `403 Client Error: Forbidden for url` is detected in transport.py ONLY (NOT boot_ledger.py),
    and `_run_public_api_l4_warmup` stops on attempt 1 (NOT 3) and persists global_block."""
    from scripts.r33_colab.runner.boot_ledger import detect_boot_abuse_signal
    from scripts.r33_colab.runner.transport import detect_raw_cli_abuse_signal

    sample_err = "requests.exceptions.HTTPError: 403 Client Error: Forbidden for url: https://example.invalid/api/kernels"
    assert detect_raw_cli_abuse_signal(sample_err) == "http_403_client_error"
    assert detect_raw_cli_abuse_signal(sample_err.lower()) == "http_403_client_error"
    # Shared boot_ledger MUST NOT falsely flag generic job stdout text containing this phrase
    assert detect_boot_abuse_signal(
        "job stdout log: pip download failed with 403 Client Error: Forbidden for url: https://pypi.org/simple/pkg/"
    ) is None

    # End-to-end warmup check: stops on attempt 1 (NOT 3) and persists global_block!
    clock = FakeClock(datetime(2027, 1, 15, 2, 0, 0, tzinfo=timezone.utc))
    api_state = FakePublicApiState(clock, token_ttl_s=10**7)
    ledger = tmp_path / "boot_attempts.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, items, grant, store, shim, sha = _build_fixture(tmp_path, stage="monthly_oof")
    cfg = replace(cfg, gpu_type="L4", boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=store,
        clock=clock,
        default_shim_sha256=shim,
        default_producer_sha=sha,
    )
    transport.warmup_outcomes = [
        (1, False, "", sample_err),
        (0, False, json.dumps({"ok": True, "gpu_name": "NVIDIA L4"}) + "\n", ""),
        (0, False, json.dumps({"ok": True, "gpu_name": "NVIDIA L4"}) + "\n", ""),
    ]
    from scripts.r33_colab.runner.tests.test_card702_public_api_boot import _make_api_client

    runner = R33ColabRunner(
        cfg,
        transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(BootAbuseBlockedError):
        runner.run(auth_grant=grant, stage_items=items, session_name="sv-warmup-403")
    assert transport.warmup_exec_count == 1
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is not None
    # Verify global_block was written exactly once (not duplicated by outer pre-launch finally)
    rows = [json.loads(ln) for ln in cfg.boot_attempts_ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert sum(1 for r in rows if r.get("event") == "global_block") == 1


def test_1040_r2_unclosed_session_balance_drop_cap_and_dual_cu_meter_untouched(
    tmp_path: Path,
) -> None:
    """必修 4 (Wei Card #860): `_reconcile_unclosed_session_cu` applies `apply_unclosed_gap_balance_cap`
    across all 3 balance scenarios, logs manual reconciliation notice when diff > 5 CU, and leaves
    live `DualCuMeter` max-of-two untouched."""
    from scripts.r33_colab.runner.ledger import (
        DualCuMeter,
        apply_unclosed_gap_balance_cap,
    )
    from scripts.r33_colab.runner.transport import ColabUsageSnapshot

    # Direct helper checks (A100 1h -> 11.77 CU)
    r1 = apply_unclosed_gap_balance_cap(11.77, last_balance_cu=2000.0, current_balance_cu=1990.0)
    assert r1["gap_cu"] == pytest.approx(10.0, abs=1e-6)
    assert r1["uncapped_gap_cu"] == pytest.approx(11.77, abs=1e-6)
    assert r1["balance_drop_cu"] == pytest.approx(10.0, abs=1e-6)
    assert r1["capped_by_balance_drop"] is True
    assert r1["reconciliation_notice"] is None  # diff 1.77 <= 5.0

    r1_big_diff = apply_unclosed_gap_balance_cap(11.77, last_balance_cu=2000.0, current_balance_cu=1995.0)
    assert r1_big_diff["gap_cu"] == pytest.approx(5.0, abs=1e-6)
    assert r1_big_diff["capped_by_balance_drop"] is True
    assert r1_big_diff["reconciliation_notice"] is not None
    assert "請人工對帳" in r1_big_diff["reconciliation_notice"]

    r2 = apply_unclosed_gap_balance_cap(11.77, last_balance_cu=2000.0, current_balance_cu=1900.0)
    assert r2["gap_cu"] == pytest.approx(11.77, abs=1e-6)
    assert r2["uncapped_gap_cu"] == pytest.approx(11.77, abs=1e-6)
    assert r2["balance_drop_cu"] == pytest.approx(100.0, abs=1e-6)
    assert r2["capped_by_balance_drop"] is False
    assert r2["reconciliation_notice"] is not None
    assert "請人工對帳" in r2["reconciliation_notice"]

    r3 = apply_unclosed_gap_balance_cap(11.77, last_balance_cu=2000.0, current_balance_cu=2050.0)
    assert r3["gap_cu"] == pytest.approx(11.77, abs=1e-6)
    assert r3["uncapped_gap_cu"] == pytest.approx(11.77, abs=1e-6)
    assert r3["balance_drop_cu"] is None
    assert r3["capped_by_balance_drop"] is False
    assert r3["reconciliation_notice"] is None

    # End-to-end `_reconcile_unclosed_session_cu` across all 3 table rows
    repo, sha = _make_mini_git_repo(tmp_path)
    for label, current_bal, exp_gap, exp_drop, exp_capped, exp_notice in [
        ("drop_10", 1990.0, 10.0, 10.0, True, False),
        ("drop_100_peer", 1900.0, 11.77, 100.0, False, True),
        ("topup_2050", 2050.0, 11.77, None, False, False),
    ]:
        sub = tmp_path / label
        cfg, _items = _make_config_and_inputs(sub, repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="A100")
        clk = FakeClock(datetime(2027, 1, 15, 0, 0, 0, tzinfo=timezone.utc))
        started_iso = clk.now().isoformat()
        clk.advance(3600.0)  # 1h A100 = 11.77 CU
        tr = FakeColabTransport(
            usage_seq=[ColabUsageSnapshot(remaining_cu=current_bal, active_assignments=0)],
            clock=clk,
        )
        runner = R33ColabRunner(cfg, tr, sleep_fn=clk.sleep, monotonic_fn=clk.monotonic, now_fn=clk.now)
        state: dict[str, Any] = {"cumulative_cu": 0.0, "monthly_cu": {}}
        session_doc = {
            "session_name": f"sv-{label}",
            "gpu_type": "A100",
            "started_at_iso": started_iso,
            "session_month": "2027-01",
            "prior_cumulative_cu": 0.0,
            "prior_month_cu": 0.0,
            "usage_start": {"remaining_cu": 2000.0, "used_cu": None},
        }
        chk = runner._reconcile_unclosed_session_cu(
            state=state,
            session_doc=session_doc,
            stage_cu_cap=600.0,
            reason=f"test_{label}",
        )
        assert chk.total_effective_cu == pytest.approx(exp_gap, abs=1e-4)
        assert state["cumulative_cu"] == pytest.approx(exp_gap, abs=1e-4)
        ledger_rows = [
            json.loads(ln)
            for ln in (cfg.run_dir / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines()
            if ln.strip()
        ]
        rec_ev = [e for e in ledger_rows if e.get("event") == "unclosed_session_cu_reconciled"][-1]
        assert rec_ev["uncapped_gap_cu"] == pytest.approx(11.77, abs=1e-4)
        if exp_drop is None:
            assert rec_ev["balance_drop_cu"] is None
        else:
            assert rec_ev["balance_drop_cu"] == pytest.approx(exp_drop, abs=1e-4)
        assert rec_ev["capped_by_balance_drop"] is exp_capped
        if exp_notice:
            assert rec_ev["reconciliation_notice"] and "請人工對帳" in rec_ev["reconciliation_notice"]
        else:
            assert rec_ev["reconciliation_notice"] is None

    # Live runtime `DualCuMeter` MUST still take max-of-two (untouched!)
    live_meter = DualCuMeter(
        stage_cu_cap=600.0,
        usage_start=ColabUsageSnapshot(remaining_cu=2000.0),
        gpu_type="A100",
        foreign_sessions_present=False,
    )
    live_chk = live_meter.evaluate(wall_s=3600.0, current_usage=ColabUsageSnapshot(remaining_cu=1900.0))
    assert live_chk.session_effective_cu == pytest.approx(100.0, abs=1e-4)
    assert live_chk.limiting_source == "colab_usage"


def test_1040_r2_sa2a_request_timeout_60_first_60s_retry_and_bulk_upload_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SA Ruling #2a (Card #1054 pattern):
    (a) REQUEST_TIMEOUT=60 constant & injected into CLI env by default;
    (b) Transient connection/timeout failure within first 60s after connecting retries & succeeds;
    (c) Failure after 60s OR 403/abuse within 60s does NOT retry;
    (d) Bulk upload (`upload_chunked` / `upload_file`) rejected while job is running."""
    import subprocess
    from scripts.r33_colab.runner.transport import (
        BulkUploadDuringActiveJobError,
        ColabTransport,
        DEFAULT_REQUEST_TIMEOUT_S,
        POST_CONNECT_RETRY_WINDOW_S,
        REQUEST_TIMEOUT_ENV,
        TransportError,
    )

    assert DEFAULT_REQUEST_TIMEOUT_S == 60
    assert POST_CONNECT_RETRY_WINDOW_S == 60.0

    # (a) REQUEST_TIMEOUT=60 injected when unset or invalid; valid positive int preserved
    monkeypatch.delenv(REQUEST_TIMEOUT_ENV, raising=False)
    tr_env = ColabTransport()
    assert tr_env._build_cli_env()[REQUEST_TIMEOUT_ENV] == "60"
    monkeypatch.setenv(REQUEST_TIMEOUT_ENV, "not-a-number")
    assert tr_env._build_cli_env()[REQUEST_TIMEOUT_ENV] == "60"
    monkeypatch.setenv(REQUEST_TIMEOUT_ENV, "90")
    assert tr_env._build_cli_env()[REQUEST_TIMEOUT_ENV] == "90"
    monkeypatch.delenv(REQUEST_TIMEOUT_ENV, raising=False)

    # (b) Retry within first 60s after connecting succeeds
    clk = FakeClock(datetime(2027, 1, 15, 3, 0, 0, tzinfo=timezone.utc))
    tr = ColabTransport(
        monotonic_fn=clk.monotonic,
        sleep_fn=clk.sleep,
        post_connect_retry_window_s=60.0,
        post_connect_retry_delay_s=2.0,
        post_connect_max_retries=3,
    )
    tr.mark_session_connected("sv-rt60")
    calls: list[list[str]] = []

    def _flaky_cli(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        calls.append(list(args))
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(cmd=args, timeout=60.0)
        if len(calls) == 2:
            return subprocess.CompletedProcess(args, 1, "", "Read timed out connecting to kernel")
        return subprocess.CompletedProcess(args, 0, "ok.txt\n", "")

    tr._cli = _flaky_cli  # type: ignore[method-assign]
    files = tr.list_remote("sv-rt60", "/content")
    assert files == ["ok.txt"]
    assert len(calls) == 3

    # (c1) 403/abuse within first 60s MUST NOT retry (1 attempt only!)
    calls_403: list[list[str]] = []

    def _abuse_cli(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        calls_403.append(list(args))
        return subprocess.CompletedProcess(
            args, 1, "", "403 Client Error: Forbidden for url: https://example.invalid/api/kernels"
        )

    tr._cli = _abuse_cli  # type: ignore[method-assign]
    with pytest.raises(TransportError) as exc_403:
        tr.list_remote("sv-rt60", "/content")
    assert len(calls_403) == 1
    assert exc_403.value.abuse_signal == "http_403_client_error"

    # (c2) Transient timeout AFTER 60s window MUST NOT retry (1 attempt only!)
    clk.advance(61.0)
    calls_late: list[list[str]] = []

    def _late_timeout_cli(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        calls_late.append(list(args))
        raise subprocess.TimeoutExpired(cmd=args, timeout=60.0)

    tr._cli = _late_timeout_cli  # type: ignore[method-assign]
    with pytest.raises(subprocess.TimeoutExpired):
        tr.list_remote("sv-rt60", "/content")
    assert len(calls_late) == 1

    # (d) Bulk upload forbidden over command channel while job is actively running!
    dummy = tmp_path / "payload.tar"
    dummy.write_bytes(b"payload-bytes")
    tr.mark_job_running("sv-rt60", True)
    with pytest.raises(BulkUploadDuringActiveJobError, match="bulk_upload_forbidden_while_job_running"):
        tr.upload_chunked("sv-rt60", dummy, "/content", tmp_path / "chunks")
    with pytest.raises(BulkUploadDuringActiveJobError, match="bulk_upload_forbidden_while_job_running"):
        tr.upload_file("sv-rt60", dummy, "/content/payload.tar")

    # After job stops, uploads are allowed again
    tr.mark_job_running("sv-rt60", False)
    tr._cli = lambda args, *, timeout=None: subprocess.CompletedProcess(args, 0, "", "")  # type: ignore[method-assign]
    tr.upload_file("sv-rt60", dummy, "/content/payload.tar")


def test_1040_r2_suggestion7_randomized_retry_interval_not_constant_40m(tmp_path: Path) -> None:
    """SA Ruling #3 (建議 7 #2): Behavioral test proving retry intervals in [40m, 50m] are randomized
    and NOT fixed to constant 40m (2400s). Mutating draw_random_boot_interval_s to 2400.0 MUST fail."""
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_post = lambda n, qs, body: (200, {"name": f"operations/op-rand-{n}", "done": False})
        srv.on_get_op = lambda n, path: (200, _lro_error_payload(reasons=("NO_RUNTIMES",), op_name=path.lstrip("/")))
        srv.on_list = lambda n, qs: (200, {"runtimes": []})

        clock, _cfg, items, grant, runner = _make_runner_for_http_server(tmp_path, srv)
        post_times: list[float] = []
        orig_on_post = srv.on_post

        def _track(n: int, qs: dict[str, str], body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            post_times.append(clock.epoch())
            return orig_on_post(n, qs, body)

        srv.on_post = _track
        res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-rand-interval")

    assert res.status == "gpu_unavailable"
    gaps = [b - a for a, b in zip(post_times, post_times[1:])]
    assert len(gaps) == 9
    assert all(2400.0 <= g <= 3000.0 + 1e-6 for g in gaps), f"gaps={gaps}"
    # Must not be constant 40m (2400s) and must exhibit variation across 9 draws
    assert len({round(g, 3) for g in gaps}) >= 2, f"intervals look constant: {gaps}"
    assert any(g > 2401.0 for g in gaps), f"all intervals stuck at 40m floor: {gaps}"


def test_1040_r2_suggestion7_and_4_duplicate_next_page_token_fails_closed_without_leaking_token() -> None:
    """SA Ruling #3 (建議 7 #3) + 建議 4: Duplicate `nextPageToken` in `list_runtimes()` fails closed
    immediately on page 2 AND never leaks any prefix of the page token in the error message."""
    from scripts.r33_colab.runner.public_api import PublicApiError

    secret_token = "opaque-next-page-token-secret-prefix-999999"
    with _RealColabPublicApiHttpServer() as srv:
        srv.on_list = lambda n, qs: (200, {"runtimes": [], "nextPageToken": secret_token})
        client = ColabPublicApiClient(
            api_base=srv.base_url,
            token_provider=lambda: CANARY_OAUTH_TOKEN,
            quota_project_provider=lambda: CANARY_QUOTA_PROJECT,
            session=srv.new_session(),
            request_timeout_s=5.0,
        )
        with pytest.raises(PublicApiError) as exc_info:
            client.list_runtimes()

    assert len(srv.list_calls) == 2  # Fail-closed on page 2, never loops to 50 pages
    err_msg = str(exc_info.value)
    assert "public_api_list_runtimes_duplicate_page_token" in err_msg
    assert "opaque-next-page-token" not in err_msg
    assert secret_token[:10] not in err_msg


def test_1040_r2_suggestion5_html_parser_strips_malformed_script_and_style_and_no_tag_regex() -> None:
    """建議 5 (CodeQL py/bad-tag-filter): `_extract_visible_text_from_non_json_body` uses stdlib
    `HTMLParser` (no `_HTML_STYLE_SCRIPT_RE` regex) and strips `</script\\t\\n bar>` and `<style>`."""
    from scripts.r33_colab.runner import public_api as pub_mod

    assert not hasattr(pub_mod, "_HTML_STYLE_SCRIPT_RE")
    raw_html = (
        "<html><head><style>.hidden { display: none; }</style></head>"
        "<body><!-- comment block -->"
        "<script>var x = 'account suspended';</script\t\n bar>"
        "<p>Service &amp; capacity temporarily unavailable</p>"
        "</body></html>"
    )
    visible = pub_mod._extract_visible_text_from_non_json_body(raw_html)
    assert "account suspended" not in visible
    assert "display: none" not in visible
    assert "comment block" not in visible
    assert visible == "Service & capacity temporarily unavailable"


def test_1040_r2_sa4_shared_file_headers_warn_about_drift_and_single_session_cap() -> None:
    """SA Ruling #4: `boot_ledger.py` and `public_api.py` headers accurately document drift vs colab-mining
    and carry the required single-session cap warning (15 -> 360)."""
    from scripts.r33_colab.runner import boot_ledger as bl_mod
    from scripts.r33_colab.runner import public_api as pub_mod

    for mod in (bl_mod, pub_mod):
        doc = mod.__doc__ or ""
        assert "整份複製過去會把十年線單台上限從 15 改成 360，同步前須先拆開常數" in doc
        assert "shared byte-for-byte" not in doc.lower()


# ---------------------------------------------------------------------------
# CR r2 + SA Rulings #1-#4 + Suggestions #1-#3 Behavioral & Mutation-Killing Tests
# ---------------------------------------------------------------------------


_SAMPLE_COLAB_403_ERR = (
    "requests.exceptions.HTTPError: 403 Client Error: Forbidden for url: "
    "https://example.invalid/api/kernels"
)


class _Cr2MatrixTransport(FaithfulFakeColabCliTransport):
    """Realistic `ColabTransport` subclass for CR r2 403-matrix & post-connect retry tests.

    Routes `upload`, `download`, `ls`, `sessions`, `usage` through real `ColabTransport._cli_ok`
    (so `is_within_post_connect_window`, `attempt_started_mono`, `detect_raw_cli_abuse_signal`, and
    `BulkUploadDuringActiveJobError` run UNMODIFIED), while letting tests inject deterministic
    403s, transient `Read timed out` errors, boot/warmup delays, and remote-state checks per step.
    """

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.inject_403_step: str | None = None
        self.step_attempts: dict[str, int] = {}
        self.venv_setup_poll_statuses: list[dict[str, Any]] = []
        self.venv_setup_log_content: str | None = None
        self.venv_setup_launch_count: int = 0
        self.probe_exec_count: int = 0
        self.keepalive_exec_count: int = 0
        self.upload_outcomes: list[tuple[int, str, float]] = []  # (rc, stderr, advance_s)
        self.upload_pre_delay_s: float = 0.0
        self._upload_pre_delay_applied: bool = False
        self.probe_outcomes: list[tuple[int | None, bool, str, str, float]] = []
        self.unpack_disconnect_once: bool = False
        self.unpack_disconnect_writes_done_marker: bool = True
        self.venv_launch_disconnect_once: bool = False
        self.venv_launch_disconnect_writes_status: bool = True
        self.launch_disconnect_once: bool = False
        self.launch_disconnect_writes_lock: bool = True
        self.in_venv_setup_phase: bool = False
        self.on_status_poll_hook: Callable[[str], None] | None = None

    def _bump(self, step: str) -> int:
        self.step_attempts[step] = self.step_attempts.get(step, 0) + 1
        return self.step_attempts[step]

    def upload_file(self, session_name: str, local_path: Path, remote_path: str) -> None:
        if self.upload_pre_delay_s > 0.0 and not self._upload_pre_delay_applied:
            self._upload_pre_delay_applied = True
            self.clock.advance(self.upload_pre_delay_s)
        super().upload_file(session_name, local_path, remote_path)

    def _cli(
        self,
        cli_args: list[str],
        *,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        pub_flag, subcmd, rest = self._parse_argv_public_api_and_subcmd(cli_args)
        if subcmd == "upload":
            self._bump("upload")
            if self.inject_403_step == "upload":
                return subprocess.CompletedProcess(["colab", *cli_args], 1, "", _SAMPLE_COLAB_403_ERR)
            if self.upload_outcomes:
                rc, err_msg, adv_s = self.upload_outcomes.pop(0)
                if adv_s > 0.0:
                    self.clock.advance(adv_s)
                if rc != 0:
                    return subprocess.CompletedProcess(["colab", *cli_args], rc, "", err_msg)
        elif subcmd == "download":
            # rest: ["-s", session_name, remote_path, local_path]
            remote_p = rest[2] if len(rest) >= 4 else ""
            if remote_p.endswith("/work/setup_venv_status.json"):
                self._bump("venv_setup_poll")
                if self.inject_403_step == "venv_setup_poll":
                    return subprocess.CompletedProcess(["colab", *cli_args], 1, "", _SAMPLE_COLAB_403_ERR)
                if self.venv_setup_poll_statuses:
                    doc = self.venv_setup_poll_statuses.pop(0)
                    self.remote_fs[remote_p] = json.dumps(doc).encode("utf-8")
                    if doc.get("state") == "running":
                        self.in_venv_setup_phase = True
                        self.clock.advance(20.0)
                    else:
                        self.in_venv_setup_phase = False
            elif remote_p.endswith("/work/setup_venv.log"):
                if self.venv_setup_log_content is not None:
                    self.remote_fs[remote_p] = self.venv_setup_log_content.encode("utf-8")
            elif remote_p.endswith("/work/status.json"):
                self._bump("poll_job_status")
                if self.on_status_poll_hook is not None and len(rest) >= 2:
                    self.on_status_poll_hook(rest[1])
                if self.inject_403_step == "poll_job_status":
                    return subprocess.CompletedProcess(["colab", *cli_args], 1, "", _SAMPLE_COLAB_403_ERR)
            elif "/outbox/" in remote_p:
                self._bump("outbox_download")
                if self.inject_403_step == "outbox_download":
                    return subprocess.CompletedProcess(["colab", *cli_args], 1, "", _SAMPLE_COLAB_403_ERR)
        return super()._cli(cli_args, timeout=timeout)

    def exec_script(
        self,
        session_name: str,
        script_path: Path,
        *,
        timeout: float,
        retry_within_post_connect_window: bool = False,
    ) -> tuple[int | None, bool, str, str]:
        name = Path(script_path).name

        if name == "public_api_warmup_nvidia_smi.py":
            self._bump("warmup")
            if self.inject_403_step == "warmup":
                self.warmup_exec_count += 1
                return 1, False, "", _SAMPLE_COLAB_403_ERR
            return super().exec_script(
                session_name,
                script_path,
                timeout=timeout,
                retry_within_post_connect_window=retry_within_post_connect_window,
            )

        if name == "prepare_vm.py":
            self._bump("extract")
            if self.inject_403_step == "extract":
                self.unpack_exec_count += 1
                return 1, False, "", _SAMPLE_COLAB_403_ERR
            if self.unpack_disconnect_once:
                self.unpack_disconnect_once = False
                self.unpack_exec_count += 1
                if self.unpack_disconnect_writes_done_marker:
                    src = Path(script_path).read_text(encoding="utf-8")
                    from scripts.r33_colab.runner.tests.test_card702_public_api_boot import _extract_py_assign

                    marker = {
                        "ok": True,
                        "code_tar_sha256": _extract_py_assign(src, "CODE_SHA"),
                        "shim_tar_sha256": _extract_py_assign(src, "SHIM_SHA"),
                        "inputs_tar_sha256": _extract_py_assign(src, "INPUTS_SHA"),
                    }
                    self.remote_fs[f"{self.remote_root}/work/stage_unpack_done.json"] = json.dumps(
                        marker
                    ).encode("utf-8")
                return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
            return super().exec_script(
                session_name,
                script_path,
                timeout=timeout,
                retry_within_post_connect_window=retry_within_post_connect_window,
            )

        if name == "setup_venv_launch.py":
            self._bump("venv_setup_launch")
            self.venv_setup_launch_count += 1
            if self.inject_403_step == "venv_setup_launch":
                return 1, False, "", _SAMPLE_COLAB_403_ERR
            if self.venv_launch_disconnect_once:
                self.venv_launch_disconnect_once = False
                if self.venv_launch_disconnect_writes_status:
                    self.remote_fs[f"{self.remote_root}/work/setup_venv_status.json"] = json.dumps(
                        {"state": "completed", "rc": 0, "ok": True, "pid": 9001}
                    ).encode("utf-8")
                return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
            if not self.venv_setup_poll_statuses:
                self.remote_fs[f"{self.remote_root}/work/setup_venv_status.json"] = json.dumps(
                    {"state": "completed", "rc": 0, "ok": True, "pid": 9001}
                ).encode("utf-8")
            else:
                self.in_venv_setup_phase = True
            return 0, False, json.dumps({"ok": True, "pid": 9001}) + "\n", ""

        if name == "run_probe.py":
            # Honor retry_within_post_connect_window identically to real ColabTransport.exec_script!
            max_attempts = (
                max(1, int(self.post_connect_max_retries)) if retry_within_post_connect_window else 1
            )
            for attempt in range(1, max_attempts + 1):
                attempt_started_mono = float(self.monotonic_fn())
                self._bump("env_probe")
                self.probe_exec_count += 1
                if self.inject_403_step == "env_probe":
                    return 1, False, "", _SAMPLE_COLAB_403_ERR
                if self.probe_outcomes:
                    rc, timed_out, out, err, adv_s = self.probe_outcomes.pop(0)
                    if adv_s > 0.0:
                        self.clock.advance(adv_s)
                    if not timed_out and rc == 0:
                        return rc, timed_out, out, err
                    combined = f"{err}\n{out}"
                    from scripts.r33_colab.runner.transport import (
                        _is_transient_connect_or_timeout_error,
                        detect_raw_cli_abuse_signal,
                    )

                    if detect_raw_cli_abuse_signal(combined) is not None:
                        return rc, timed_out, out, err
                    if (
                        retry_within_post_connect_window
                        and attempt < max_attempts
                        and self.is_within_post_connect_window(session_name, at_mono=attempt_started_mono)
                        and (timed_out or _is_transient_connect_or_timeout_error(combined))
                    ):
                        if float(self.post_connect_retry_delay_s) > 0.0:
                            self.sleep_fn(float(self.post_connect_retry_delay_s))
                        continue
                    return rc, timed_out, out, err
                return 0, False, json.dumps({"ok": True}) + "\n", ""

        if name.startswith("launch_"):
            self._bump("detached_launch")
            if self.inject_403_step == "detached_launch":
                self.launch_exec_count += 1
                return 1, False, "", _SAMPLE_COLAB_403_ERR
            if self.launch_disconnect_once:
                self.launch_disconnect_once = False
                self.launch_exec_count += 1
                if self.launch_disconnect_writes_lock:
                    run_key = name.removeprefix("launch_").removesuffix(".py")
                    lock_doc = {"run_key": run_key, "launched_at_epoch": self.clock.epoch()}
                    self.remote_fs[f"{self.remote_root}/work/launch_lock.json"] = json.dumps(
                        lock_doc
                    ).encode("utf-8")
                return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
            return super().exec_script(
                session_name,
                script_path,
                timeout=timeout,
                retry_within_post_connect_window=retry_within_post_connect_window,
            )

        if name == "keepalive.py":
            step_key = "venv_setup_keepalive" if self.in_venv_setup_phase else "poll_job_keepalive"
            self._bump(step_key)
            self.keepalive_exec_count += 1
            if self.inject_403_step == step_key:
                return 1, False, "", _SAMPLE_COLAB_403_ERR
            return 0, False, "r33_keepalive_ok\n", ""

        return super().exec_script(
            session_name,
            script_path,
            timeout=timeout,
            retry_within_post_connect_window=retry_within_post_connect_window,
        )


def _make_cr2_runner(
    tmp_path: Path,
    *,
    boot_delay_s: float = 0.0,
    warmup_delay_s: float = 0.0,
    with_venv_setup: bool = True,
    with_outbox_artifact: bool = False,
) -> tuple[
    FakeClock,
    FakePublicApiState,
    RunnerConfig,
    list[StageItem],
    AuthGrant,
    _Cr2MatrixTransport,
    R33ColabRunner,
]:
    from scripts.r33_colab.runner.tests.test_card702_public_api_boot import _make_api_client

    tmp_path.mkdir(parents=True, exist_ok=True)
    clock = FakeClock(datetime(2027, 1, 16, 2, 0, 0, tzinfo=timezone.utc))
    api_state = FakePublicApiState(clock, token_ttl_s=10**7)
    ledger = tmp_path / "boot_attempts.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, items, grant, store, shim, sha = _build_fixture(tmp_path, stage="monthly_oof")
    extra_cfg: dict[str, Any] = {
        "gpu_type": "L4",
        "boot_attempts_ledger": ledger,
        "venv_setup_poll_interval_s": 10.0,
        "venv_setup_keepalive_interval_s": 10.0,
        "keepalive_enabled": True,
        "poll_interval_seconds": 5.0,
    }
    if with_venv_setup:
        extra_cfg["venv_setup_command"] = ("bash", "/content/r33_colab/env/setup_venv.sh")
    cfg = replace(cfg, **extra_cfg)

    transport = _Cr2MatrixTransport(
        api_state=api_state,
        sessions_store_path=store,
        clock=clock,
        default_shim_sha256=shim,
        default_producer_sha=sha,
    )
    if warmup_delay_s > 0.0:
        orig_exec = transport.exec_script

        def _delayed_warmup_exec(
            session_name: str,
            script_path: Path,
            *,
            timeout: float,
            retry_within_post_connect_window: bool = False,
        ) -> tuple[int | None, bool, str, str]:
            if Path(script_path).name == "public_api_warmup_nvidia_smi.py":
                clock.advance(warmup_delay_s)
            return orig_exec(
                session_name,
                script_path,
                timeout=timeout,
                retry_within_post_connect_window=retry_within_post_connect_window,
            )

        transport.exec_script = _delayed_warmup_exec  # type: ignore[method-assign]

    if with_outbox_artifact:
        from scripts.r33_colab.runner.transport import sha256_bytes

        art_bytes = b"oof-artifact-payload-bytes"
        art_sha = sha256_bytes(art_bytes)
        art_rel = "universal/models/lgbm_full_fit.pkl"
        transport.remote_fs[f"{transport.remote_root}/outbox/{art_rel}"] = art_bytes
        transport.status_poll_sequence = [
            {
                "state": "running",
                "completed_tasks": ["w01"],
                "outbox_files": [{"path": art_rel, "sha256": art_sha}],
            },
            {
                "state": "completed",
                "completed_tasks": ["w01"],
                "outbox_files": [{"path": art_rel, "sha256": art_sha}],
            },
        ]
    else:
        transport.status_poll_sequence = [
            {"state": "completed", "completed_tasks": ["w01"], "outbox_files": []},
        ]

    client = _make_api_client(api_state, clock)
    if boot_delay_s > 0.0:
        orig_create = client.create_runtime

        def _delayed_create(*args: Any, **kwargs: Any) -> Any:
            clock.advance(boot_delay_s)
            return orig_create(*args, **kwargs)

        client.create_runtime = _delayed_create  # type: ignore[method-assign]

    runner = R33ColabRunner(
        cfg,
        transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    return clock, api_state, cfg, items, grant, transport, runner


@pytest.mark.parametrize(
    "step",
    [
        "warmup",
        "upload",
        "extract",
        "venv_setup_launch",
        "venv_setup_poll",
        "venv_setup_keepalive",
        "env_probe",
        "detached_launch",
        "poll_job_status",
        "poll_job_keepalive",
        "outbox_download",
    ],
)
def test_1040_r3_sa1_unified_403_gate_matrix_every_colab_step_stops_attempt_1_and_writes_single_global_block(
    tmp_path: Path,
    step: str,
) -> None:
    """CR r2 Must-Fix 1 + SA Ruling #1: Injecting `403 Client Error: Forbidden for url` into EVERY
    Colab-contacting step MUST stop on attempt 1, write EXACTLY 1 `global_block`, tear down the VM,
    and raise `BootAbuseBlockedError`."""
    clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path / step,
        with_venv_setup=True,
        with_outbox_artifact=(step in ("outbox_download", "poll_job_keepalive")),
    )
    transport.inject_403_step = step
    if step == "venv_setup_keepalive":
        # First status poll returns running (advancing clock past keepalive interval) so keepalive runs next.
        transport.venv_setup_poll_statuses = [
            {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 5.0},
            {"state": "completed", "pid": 9001, "rc": 0, "timed_out": False, "elapsed_s": 25.0},
        ]
    elif step == "poll_job_keepalive":
        # Ensure first poll is running (with no pending outbox failures) so poll_keepalive executes.
        transport.status_poll_sequence = [
            {"state": "running", "completed_tasks": [], "outbox_files": []},
            {"state": "completed", "completed_tasks": ["w01"], "outbox_files": []},
        ]

    with pytest.raises(BootAbuseBlockedError) as exc_info:
        runner.run(auth_grant=grant, stage_items=items, session_name=f"sv-403-{step}")

    assert exc_info.value.abuse_signal == "http_403_client_error"
    assert transport.step_attempts.get(step) == 1, f"step={step} attempts={transport.step_attempts}"
    # Exactly 1 global_block row persisted in shared boot_attempts.jsonl AND exactly 1 alert!
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is not None
    rows = [
        json.loads(ln)
        for ln in cfg.boot_attempts_ledger.read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]
    assert sum(1 for r in rows if r.get("event") == "global_block") == 1
    assert sum(1 for a in runner.alerts if a.code == "boot_abuse_blocked") == 1
    # VM torn down cleanly!
    assert len(api_state.runtimes) == 0


@pytest.mark.parametrize("source", ["error_tail", "setup_venv_log"])
def test_1040_r3_sa1_pip_403_in_venv_error_tail_or_log_never_writes_global_block(
    tmp_path: Path,
    source: str,
) -> None:
    """CR r2 Must-Fix 1 Negative Test: `403 Client Error: Forbidden for url` inside pip's
    `error_tail` or `setup_venv.log` (while `colab` CLI succeeded) MUST raise `PinnedVenvError`
    and MUST NOT write `global_block`."""
    from scripts.r33_colab.runner.runner import PinnedVenvError

    clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path / source,
        with_venv_setup=True,
    )
    pip_err = (
        "ERROR: Could not install requirement torch==2.5.1: "
        "403 Client Error: Forbidden for url: https://pypi.org/simple/torch/"
    )
    if source == "error_tail":
        transport.venv_setup_poll_statuses = [
            {"state": "failed", "pid": 9001, "rc": 1, "timed_out": False, "error_tail": pip_err},
        ]
    else:
        transport.venv_setup_poll_statuses = [
            {"state": "failed", "pid": 9001, "rc": 1, "timed_out": False, "error_tail": ""},
        ]
        transport.venv_setup_log_content = f"pip install started...\n{pip_err}\n"

    with pytest.raises(PinnedVenvError):
        runner.run(auth_grant=grant, stage_items=items, session_name=f"sv-pip403-{source}")

    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.unresolved_block is None
    rows = [
        json.loads(ln)
        for ln in cfg.boot_attempts_ledger.read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]
    assert sum(1 for r in rows if r.get("event") == "global_block") == 0
    assert len(api_state.runtimes) == 0


def test_1040_r3_sa2_boot_45s_plus_warmup_20s_then_upload_disconnect_retries_and_succeeds(
    tmp_path: Path,
) -> None:
    """CR r2 Must-Fix 2 + SA Ruling #2 + Mutation M1 killer:
    Through REAL `runner.run()` (NEVER manually calling `mark_session_connected`):
    Boot takes 45s + warmup takes 20s (total 65s since boot request!) -> first upload fails with
    `Read timed out` -> retries inside the post-warmup 60s window and SUCCEEDS!"""
    _clock, api_state, _cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path,
        boot_delay_s=45.0,
        warmup_delay_s=20.0,
        with_venv_setup=False,
    )
    transport.upload_outcomes = [
        (1, "requests.exceptions.ReadTimeout: Read timed out.", 0.0),
    ]
    res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-sa2-boot45-warm20")
    assert res.status == "completed"
    # At least 4 upload CLI invocations (3 tars + 1 retry of the first tar)
    assert transport.step_attempts["upload"] >= 4
    assert len(api_state.runtimes) == 0


def test_1040_r3_sa2_upload_starts_15s_after_warmup_times_out_at_60s_retries_and_late_upload_does_not(
    tmp_path: Path,
) -> None:
    """CR r2 Must-Fix 2 + SA Ruling #2:
    (a) Upload starts 15s after warmup and takes 60s to time out (completes at connected+75s):
        judged by command start time (`15s <= 60s`) -> RETRIES and SUCCEEDS!
    (b) Upload starts 65s after warmup (`65s > 60s`) and fails with `Read timed out`:
        outside 60s window -> NO retry (1 upload attempt), shuts down VM cleanly."""
    # (a) Starts at connected + 15s, times out after 60s -> eligible -> succeeds!
    _clock_a, api_state_a, _cfg_a, items_a, grant_a, tr_a, runner_a = _make_cr2_runner(
        tmp_path / "start15_timeout60",
        boot_delay_s=5.0,
        warmup_delay_s=10.0,
        with_venv_setup=False,
    )
    tr_a.upload_pre_delay_s = 15.0
    tr_a.upload_outcomes = [
        (1, "requests.exceptions.ReadTimeout: Read timed out.", 60.0),
    ]
    res_a = runner_a.run(auth_grant=grant_a, stage_items=items_a, session_name="sv-sa2-15s-60s")
    assert res_a.status == "completed"
    assert tr_a.step_attempts["upload"] >= 4
    assert len(api_state_a.runtimes) == 0

    # (b) Starts at connected + 65s (> 60s) -> MUST NOT retry!
    from scripts.r33_colab.runner.transport import TransportError

    _clock_b, api_state_b, _cfg_b, items_b, grant_b, tr_b, runner_b = _make_cr2_runner(
        tmp_path / "start65_no_retry",
        boot_delay_s=5.0,
        warmup_delay_s=10.0,
        with_venv_setup=False,
    )
    tr_b.upload_pre_delay_s = 65.0
    tr_b.upload_outcomes = [
        (1, "requests.exceptions.ReadTimeout: Read timed out.", 0.0),
    ]
    with pytest.raises(TransportError):
        runner_b.run(auth_grant=grant_b, stage_items=items_b, session_name="sv-sa2-65s-fail")
    assert tr_b.step_attempts["upload"] == 1
    assert len(api_state_b.runtimes) == 0


def test_1040_r3_sa2_env_probe_extract_venv_and_launch_post_connect_retry_and_idempotency(
    tmp_path: Path,
) -> None:
    """CR r2 Must-Fix 2 + SA Ruling #2 through REAL `runner.run()`:
    (a) Read-only `env_probe` disconnects once within 60s -> retries directly and succeeds!
    (b) `launch_job` disconnects once after remote created `launch_lock.json` -> checks remote FIRST,
        does NOT launch a second copy (`launch_exec_count == 1`)!
    (c) `launch_job` disconnects once BEFORE remote started -> checks remote FIRST, confirms absent,
        retries once (`launch_exec_count == 2`) and succeeds!
    (d) `extract` (`prepare_vm.py`) & `venv_setup_launch` disconnect once after remote started ->
        check remote FIRST, NEVER execute a second copy (`exec_count == 1`)!"""
    # (a) Read-only env_probe disconnects once -> retries directly!
    _c1, _s1, _cfg1, items1, grant1, tr1, r1 = _make_cr2_runner(tmp_path / "probe_retry", with_venv_setup=False)
    tr1.probe_outcomes = [
        (1, False, "", "requests.exceptions.ReadTimeout: Read timed out.", 0.0),
        (0, False, json.dumps({"ok": True}) + "\n", "", 0.0),
    ]
    res1 = r1.run(auth_grant=grant1, stage_items=items1, session_name="sv-sa2-probe")
    assert res1.status == "completed"
    assert tr1.probe_exec_count == 2

    # (b) launch_job disconnects once AFTER remote started -> ONLY 1 job launched!
    _c2, _s2, _cfg2, items2, grant2, tr2, r2 = _make_cr2_runner(tmp_path / "launch_idem", with_venv_setup=False)
    tr2.launch_disconnect_once = True
    tr2.launch_disconnect_writes_lock = True
    res2 = r2.run(auth_grant=grant2, stage_items=items2, session_name="sv-sa2-launch-idem")
    assert res2.status == "completed"
    assert tr2.launch_exec_count == 1

    # (c) launch_job disconnects once BEFORE remote started -> checks remote, retries once!
    _c3, _s3, _cfg3, items3, grant3, tr3, r3 = _make_cr2_runner(tmp_path / "launch_retry", with_venv_setup=False)
    tr3.launch_disconnect_once = True
    tr3.launch_disconnect_writes_lock = False
    res3 = r3.run(auth_grant=grant3, stage_items=items3, session_name="sv-sa2-launch-retry")
    assert res3.status == "completed"
    assert tr3.launch_exec_count == 2

    # (d) extract + venv_setup_launch disconnect once AFTER remote started -> ONLY 1 execution each!
    _c4, _s4, _cfg4, items4, grant4, tr4, r4 = _make_cr2_runner(tmp_path / "extract_venv_idem", with_venv_setup=True)
    tr4.unpack_disconnect_once = True
    tr4.unpack_disconnect_writes_done_marker = True
    tr4.venv_launch_disconnect_once = True
    tr4.venv_launch_disconnect_writes_status = True
    res4 = r4.run(auth_grant=grant4, stage_items=items4, session_name="sv-sa2-ev-idem")
    assert res4.status == "completed"
    assert tr4.unpack_exec_count == 1
    assert tr4.venv_setup_launch_count == 1


def test_1040_r3_sa3_zero_balance_drop_after_10m_records_time_cu_alerts_and_later_drop_reconciles(
    tmp_path: Path,
) -> None:
    """SA Ruling #3 + 建議 1 (Mutation M3 killer) + 建議 2 (Alert notification):
    (a) 1h A100 run (`time_cu=11.77`), balance `2000 -> 2000` (wall_s > 600s):
        - From prior 0 CU: records `11.77` (NOT 0!), `balance_stale_zero_drop=True`,
          `pending_reconciliation=True`, emits `cu_reconciliation_required` alert via `on_alert`!
        - From previously recorded 50 CU: NEVER zeroes out to 0 (`cumulative_cu == 50.0`),
          marks pending reconciliation, emits alert (and works cleanly when `on_alert=None`).
    (b) Follow-up reconciliation when balance updates to `2000 -> 1990` (drop `10.0 < 11.77`,
        previously recorded `50.0` CU): overwrites cleanly to `10.0` (KILLS CR r2 missed mutation #3!).
    (c) Short run (`<= 600s`, e.g. 120s and exact 600s boundary) with `2000 -> 2000` still caps to 0.0;
        `601s` triggers stale-zero-drop rule."""
    from scripts.r33_colab.runner.ledger import apply_unclosed_gap_balance_cap
    from scripts.r33_colab.runner.transport import ColabUsageSnapshot

    # Boundary checks on helper
    short_120 = apply_unclosed_gap_balance_cap(0.3923, last_balance_cu=2000.0, current_balance_cu=2000.0, wall_s=120.0)
    assert short_120["gap_cu"] == 0.0
    assert short_120["capped_by_balance_drop"] is True
    assert short_120["balance_stale_zero_drop"] is False

    boundary_600 = apply_unclosed_gap_balance_cap(1.9617, last_balance_cu=2000.0, current_balance_cu=2000.0, wall_s=600.0)
    assert boundary_600["gap_cu"] == 0.0
    assert boundary_600["capped_by_balance_drop"] is True
    assert boundary_600["balance_stale_zero_drop"] is False

    over_601 = apply_unclosed_gap_balance_cap(1.965, last_balance_cu=2000.0, current_balance_cu=2000.0, wall_s=601.0)
    assert over_601["gap_cu"] == pytest.approx(1.965, abs=1e-6)
    assert over_601["capped_by_balance_drop"] is False
    assert over_601["balance_stale_zero_drop"] is True
    assert over_601["pending_reconciliation"] is True
    assert over_601["reconciliation_notice"] and "請人工對帳" in over_601["reconciliation_notice"]

    repo, sha = _make_mini_git_repo(tmp_path)

    # (a1) 1h A100 run, prior 0 CU, balance 2000 -> 2000 => records 11.77 + emits alert!
    cfg1, _ = _make_config_and_inputs(tmp_path / "stale_zero_0", repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="A100")
    clk1 = FakeClock(datetime(2027, 1, 16, 0, 0, 0, tzinfo=timezone.utc))
    started1 = clk1.now().isoformat()
    clk1.advance(3600.0)
    alerts1: list[Any] = []
    tr1 = FakeColabTransport(usage_seq=[ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0)], clock=clk1)
    r1 = R33ColabRunner(cfg1, tr1, on_alert=alerts1.append, sleep_fn=clk1.sleep, monotonic_fn=clk1.monotonic, now_fn=clk1.now)
    state1: dict[str, Any] = {"cumulative_cu": 0.0, "monthly_cu": {"2027-01": 0.0}}
    session_doc1 = {
        "session_name": "sv-stale-zero-0",
        "gpu_type": "A100",
        "started_at_iso": started1,
        "session_month": "2027-01",
        "prior_cumulative_cu": 0.0,
        "prior_month_cu": 0.0,
        "usage_start": {"remaining_cu": 2000.0, "used_cu": None},
    }
    chk1 = r1._reconcile_unclosed_session_cu(
        state=state1, session_doc=session_doc1, stage_cu_cap=600.0, reason="test_stale_zero_0"
    )
    assert chk1.total_effective_cu == pytest.approx(11.77, abs=1e-4)
    assert state1["cumulative_cu"] == pytest.approx(11.77, abs=1e-4)
    assert state1["monthly_cu"]["2027-01"] == pytest.approx(11.77, abs=1e-4)
    assert state1["pending_cu_reconciliation"] is not None
    assert state1["pending_cu_reconciliation"]["balance_stale_zero_drop"] is True
    assert any(a.code == "cu_reconciliation_required" and "請人工對帳" in a.message for a in alerts1)

    # (a2) Previously recorded 50 CU + 1h run + balance 2000 -> 2000 => NEVER zeroes out to 0!
    cfg2, _ = _make_config_and_inputs(tmp_path / "stale_zero_50", repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="A100")
    clk2 = FakeClock(datetime(2027, 1, 16, 0, 0, 0, tzinfo=timezone.utc))
    started2 = clk2.now().isoformat()
    clk2.advance(3600.0)
    tr2 = FakeColabTransport(
        usage_seq=[
            ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0),
            ColabUsageSnapshot(remaining_cu=1990.0, active_assignments=0),
        ],
        clock=clk2,
    )
    # on_alert=None MUST NOT crash!
    r2 = R33ColabRunner(cfg2, tr2, on_alert=None, sleep_fn=clk2.sleep, monotonic_fn=clk2.monotonic, now_fn=clk2.now)
    state2: dict[str, Any] = {"cumulative_cu": 50.0, "monthly_cu": {"2027-01": 50.0}}
    session_doc2 = {
        "session_name": "sv-stale-zero-50",
        "gpu_type": "A100",
        "started_at_iso": started2,
        "session_month": "2027-01",
        "prior_cumulative_cu": 0.0,
        "prior_month_cu": 0.0,
        "usage_start": {"remaining_cu": 2000.0, "used_cu": None},
    }
    chk2a = r2._reconcile_unclosed_session_cu(
        state=state2, session_doc=session_doc2, stage_cu_cap=600.0, reason="test_stale_zero_50"
    )
    assert state2["cumulative_cu"] == pytest.approx(50.0, abs=1e-4)  # NOT zeroed out!
    assert chk2a.total_effective_cu == pytest.approx(50.0, abs=1e-4)
    assert state2["pending_cu_reconciliation"] is not None
    assert any(a.code == "cu_reconciliation_required" for a in r2.alerts)

    # (b) Later balance updates to 2000 -> 1990 (drop 10 CU, previously recorded 50 CU):
    # SA Ruling #4 (Card #1040 CR r3, BINDING): CU ONLY increases, NEVER decreases (50 stays 50)
    # AND emits manual reconciliation notice explicitly stating 「可能多算，請人工對帳」 (SA Ruling #5)!
    chk2b = r2._reconcile_unclosed_session_cu(
        state=state2, session_doc=session_doc2, stage_cu_cap=600.0, reason="test_followup_drop_10"
    )
    assert chk2b.total_effective_cu == pytest.approx(50.0, abs=1e-4)
    assert state2["cumulative_cu"] == pytest.approx(50.0, abs=1e-4)
    assert state2["monthly_cu"]["2027-01"] == pytest.approx(50.0, abs=1e-4)
    assert state2["pending_cu_reconciliation"] is not None
    assert "可能多算，請人工對帳" in str(state2["pending_cu_reconciliation"].get("reconciliation_notice") or "")
    assert "再以兩者取小校正" not in str(state2["pending_cu_reconciliation"].get("reconciliation_notice") or "")
    assert any(
        a.code == "cu_reconciliation_required" and "可能多算，請人工對帳" in a.message
        for a in r2.alerts
    )


def test_1040_r3_sa4_mutation_m2_bulk_upload_blocked_during_active_job_in_run_and_reconnect(
    tmp_path: Path,
) -> None:
    """SA Ruling #4 / 建議 1 (Mutation M2 killer):
    Proves that `runner.run()` AND `runner.reconnect()` both mark the job running in formal code
    so attempting bulk upload (`upload_file` / `upload_chunked`) during active `_poll_loop` raises
    `BulkUploadDuringActiveJobError`. Removing ANY `mark_job_running` call in `runner.py` MUST fail!"""
    from scripts.r33_colab.runner.transport import BulkUploadDuringActiveJobError

    # Path 1: Formal `runner.run()`
    _clock, _api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path / "m2_run",
        with_venv_setup=False,
    )
    dummy_payload = tmp_path / "bulk_probe.tar"
    dummy_payload.write_bytes(b"bulk-upload-probe")
    observed_run = {"checked": False, "is_running": False, "blocked_file": False, "blocked_chunked": False}

    def _check_during_run_poll(sess_name: str) -> None:
        if observed_run["checked"]:
            return
        observed_run["checked"] = True
        observed_run["is_running"] = transport.is_job_running(sess_name)
        try:
            transport.upload_file(sess_name, dummy_payload, "/content/illegal_mid_run.tar")
        except BulkUploadDuringActiveJobError:
            observed_run["blocked_file"] = True
        try:
            transport.upload_chunked(sess_name, dummy_payload, "/content", tmp_path / "m2_chunks_run")
        except BulkUploadDuringActiveJobError:
            observed_run["blocked_chunked"] = True

    transport.on_status_poll_hook = _check_during_run_poll
    res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-m2-run")
    assert res.status == "completed"
    assert observed_run == {
        "checked": True,
        "is_running": True,
        "blocked_file": True,
        "blocked_chunked": True,
    }
    # After session closes, session state is cleared
    assert transport.is_job_running("sv-m2-run") is False

    # Path 2: Formal `runner.reconnect()`
    repo, sha = _make_mini_git_repo(tmp_path / "m2_reconnect_repo")
    cfg_r, _ = _make_config_and_inputs(
        tmp_path / "m2_reconnect",
        repo=repo,
        producer_sha=sha,
        stage="monthly_oof",
        gpu_type="A100",
    )
    clk_r = FakeClock(datetime(2027, 1, 16, 4, 0, 0, tzinfo=timezone.utc))
    from scripts.r33_colab.runner.ledger import ImmutableRunRecord, write_or_verify_run_json
    from scripts.r33_colab.runner.runner import build_frozen_shim_tar, build_producer_code_tar

    code_tar = build_producer_code_tar(repo, sha, cfg_r.stage_dir / "code.tar")
    shim_src = cfg_r.shim_source_root or Path(__file__).resolve().parents[1]
    shim_tar = build_frozen_shim_tar(
        shim_src,
        cfg_r.stage_dir / "shim.tar",
        expected_shim_sha256=cfg_r.shim_sha256,
        expected_env_sha256=cfg_r.env_sha256,
    )
    rec = ImmutableRunRecord(
        run_key=cfg_r.run_key,
        cohort_id=cfg_r.cohort_id,
        run_mode=cfg_r.run_mode,
        stage=cfg_r.stage,
        gpu_type=cfg_r.gpu_type,
        producer_source_sha=sha,
        request_sha256=cfg_r.request_sha256,
        lock_sha256=cfg_r.lock_sha256,
        code_tar_sha256=code_tar.tar_sha256,
        shim_sha256=shim_tar.shim_tree_sha256,
        env_tree_sha256=shim_tar.env_tree_sha256,
        shim_tar_sha256=shim_tar.tar_sha256,
        image_id="im-TzzLE4tqxokGP5VGtiiDC8",
        stage_cu_cap=cfg_r.stage_cu_cap,
        max_vm_wall_s=cfg_r.max_vm_wall_s,
        idle_alert_seconds=cfg_r.idle_alert_seconds,
        created_at=clk_r.now().isoformat(),
    )
    write_or_verify_run_json(cfg_r.run_dir, rec)
    state_path = cfg_r.run_dir / "session_state.json"
    state_path.write_text(
        json.dumps(
            {
                "cumulative_cu": 0.0,
                "monthly_cu": {"2027-01": 0.0},
                "active_session": {
                    "session_name": "sv-m2-reconnect",
                    "gpu_type": "A100",
                    "remote_status_path": f"{cfg_r.remote_root}/work/status.json",
                    "remote_outbox_dir": f"{cfg_r.remote_root}/outbox",
                    "remote_receipt_path": f"{cfg_r.remote_root}/work/execution_receipt.json",
                    "authorized_at": clk_r.now().isoformat(),
                    "started_at_iso": clk_r.now().isoformat(),
                    "session_month": "2027-01",
                    "prior_cumulative_cu": 0.0,
                    "prior_month_cu": 0.0,
                },
            }
        ),
        encoding="utf-8",
    )
    observed_rec = {"checked": False, "is_running": False, "blocked_file": False, "blocked_chunked": False}

    class _ReconnectUploadCheckTransport(FakeColabTransport):
        def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
            if remote_path.endswith("/work/status.json") and not observed_rec["checked"]:
                observed_rec["checked"] = True
                observed_rec["is_running"] = self.is_job_running(session_name)
                try:
                    self.upload_file(session_name, dummy_payload, "/content/illegal_reconnect.tar")
                except BulkUploadDuringActiveJobError:
                    observed_rec["blocked_file"] = True
                try:
                    self.upload_chunked(session_name, dummy_payload, "/content", tmp_path / "m2_chunks_rec")
                except BulkUploadDuringActiveJobError:
                    observed_rec["blocked_chunked"] = True
            return super().download_file(session_name, remote_path, local_path)

    tr_r = _ReconnectUploadCheckTransport(
        status_seq=[{"state": "completed", "completed_tasks": ["w01"], "outbox_files": []}],
        execution_receipt={
            "shim_tree_sha256": shim_tar.shim_tree_sha256,
            "producer_source_sha": sha,
            "env_tree_sha256": shim_tar.env_tree_sha256,
        },
        default_shim_sha256=shim_tar.shim_tree_sha256,
        default_producer_sha=sha,
        clock=clk_r,
    )
    tr_r.active_sessions = ["sv-m2-reconnect"]
    runner_r = R33ColabRunner(
        cfg_r, tr_r, sleep_fn=clk_r.sleep, monotonic_fn=clk_r.monotonic, now_fn=clk_r.now
    )
    res_r = runner_r.reconnect(
        code_tar_sha256=code_tar.tar_sha256,
        image_id="im-TzzLE4tqxokGP5VGtiiDC8",
        env_tree_sha256=shim_tar.env_tree_sha256,
        shim_tar_sha256=shim_tar.tar_sha256,
    )
    assert res_r.status == "completed"
    assert observed_rec == {
        "checked": True,
        "is_running": True,
        "blocked_file": True,
        "blocked_chunked": True,
    }
    assert tr_r.is_job_running("sv-m2-reconnect") is False


def test_1040_r3_suggestion3_unclosed_html_script_style_comment_falls_back_preserving_suspended() -> None:
    """建議 3: Unclosed `<script>`, `<style>`, or `<!--` comment at EOF MUST fall back to inspecting
    raw unescaped text so keywords like `suspended` are NEVER dropped (still zero tag regex!)."""
    from scripts.r33_colab.runner import public_api as pub_mod
    from scripts.r33_colab.runner.boot_ledger import classify_public_api_429, detect_boot_abuse_signal

    assert not hasattr(pub_mod, "_HTML_STYLE_SCRIPT_RE")

    # (1) Unclosed <script> -> preserves `suspended` and triggers HTTP 429 block classification!
    vis_script = pub_mod._extract_visible_text_from_non_json_body("<html><script>foo suspended")
    assert "suspended" in vis_script.lower()
    assert classify_public_api_429(f"HTTP 429: {vis_script}") == "block"

    # (2) Unclosed <style> -> preserves `account suspended` and triggers abuse detection!
    vis_style = pub_mod._extract_visible_text_from_non_json_body(
        "<html><head><style>.a{color:red}</head><body>account suspended</body></html>"
    )
    assert "account suspended" in vis_style.lower()
    assert detect_boot_abuse_signal(vis_style) is not None

    # (3) Unclosed <!-- comment -> preserves `suspected abusive activity`!
    vis_comment = pub_mod._extract_visible_text_from_non_json_body(
        "<html><body><!-- oops suspected abusive activity"
    )
    assert "suspected abusive activity" in vis_comment.lower()
    assert detect_boot_abuse_signal(vis_comment) is not None

    # (4) Properly closed <script>/<style>/<!-- --> STILL strips hidden content!
    vis_closed = pub_mod._extract_visible_text_from_non_json_body(
        "<html><style>/* suspended */</style><script>var s='suspended';</script>"
        "<!-- suspended --><p>temporarily unavailable</p></html>"
    )
    assert "suspended" not in vis_closed.lower()
    assert vis_closed == "temporarily unavailable"


# ---------------------------------------------------------------------------
# Card #1040 CR r3 + SA Rulings #1-#5 + Suggestions #1-#2 + 7 Missed Mutations
# ---------------------------------------------------------------------------


def _count_global_blocks(ledger_path: Path) -> int:
    if not ledger_path.is_file():
        return 0
    rows = [json.loads(ln) for ln in ledger_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    return sum(1 for r in rows if r.get("event") == "global_block")


def _count_abuse_alerts(runner: R33ColabRunner) -> int:
    return sum(1 for a in runner.alerts if a.code == "boot_abuse_blocked")


def _setup_reconnect_state(
    tmp_path: Path,
    *,
    boot_backend: str,
    session_name: str,
    runtime_id: str | None = None,
) -> tuple[FakeClock, RunnerConfig, Path, str, str, str, str]:
    from scripts.r33_colab.runner.ledger import ImmutableRunRecord, write_or_verify_run_json
    from scripts.r33_colab.runner.runner import build_frozen_shim_tar, build_producer_code_tar

    repo, sha = _make_mini_git_repo(tmp_path / "repo")
    ledger = tmp_path / "boot_attempts.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, _ = _make_config_and_inputs(
        tmp_path / "run",
        repo=repo,
        producer_sha=sha,
        stage="monthly_oof",
        gpu_type="L4",
    )
    store = tmp_path / "sessions.json"
    cfg = replace(
        cfg,
        boot_backend=boot_backend,
        boot_attempts_ledger=ledger,
        public_api_sessions_store_path=store,
        liveness_recheck_polls=3,
        liveness_recheck_interval_s=0.0,
        status_error_session_check_threshold=1,
    )
    clk = FakeClock(datetime(2027, 1, 16, 4, 0, 0, tzinfo=timezone.utc))
    code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
    shim_src = cfg.shim_source_root or Path(__file__).resolve().parents[1]
    shim_tar = build_frozen_shim_tar(
        shim_src,
        cfg.stage_dir / "shim.tar",
        expected_shim_sha256=cfg.shim_sha256,
        expected_env_sha256=cfg.env_sha256,
    )
    rec = ImmutableRunRecord(
        run_key=cfg.run_key,
        cohort_id=cfg.cohort_id,
        run_mode=cfg.run_mode,
        stage=cfg.stage,
        gpu_type=cfg.gpu_type,
        producer_source_sha=sha,
        request_sha256=cfg.request_sha256,
        lock_sha256=cfg.lock_sha256,
        code_tar_sha256=code_tar.tar_sha256,
        shim_sha256=shim_tar.shim_tree_sha256,
        env_tree_sha256=shim_tar.env_tree_sha256,
        shim_tar_sha256=shim_tar.tar_sha256,
        image_id="im-TzzLE4tqxokGP5VGtiiDC8",
        stage_cu_cap=cfg.stage_cu_cap,
        max_vm_wall_s=cfg.max_vm_wall_s,
        idle_alert_seconds=cfg.idle_alert_seconds,
        created_at=clk.now().isoformat(),
    )
    write_or_verify_run_json(cfg.run_dir, rec)
    active_doc: dict[str, Any] = {
        "session_name": session_name,
        "gpu_type": "L4",
        "remote_status_path": f"{cfg.remote_root}/work/status.json",
        "remote_outbox_dir": f"{cfg.remote_root}/outbox",
        "remote_receipt_path": f"{cfg.remote_root}/work/execution_receipt.json",
        "authorized_at": clk.now().isoformat(),
        "started_at_iso": clk.now().isoformat(),
        "session_month": "2027-01",
        "prior_cumulative_cu": 0.0,
        "prior_month_cu": 0.0,
    }
    if boot_backend == "public_api" and runtime_id:
        active_doc.update({
            "boot_backend": "public_api",
            "runtime_id": runtime_id,
            "endpoint": runtime_id,
            "own_endpoints": [runtime_id],
        })
    (cfg.run_dir / "session_state.json").write_text(
        json.dumps(
            {
                "cumulative_cu": 0.0,
                "monthly_cu": {"2027-01": 0.0},
                "active_session": active_doc,
            }
        ),
        encoding="utf-8",
    )
    return (
        clk,
        cfg,
        ledger,
        code_tar.tar_sha256,
        shim_tar.shim_tree_sha256,
        shim_tar.env_tree_sha256,
        shim_tar.tar_sha256,
    )


@pytest.mark.parametrize(
    "call_type",
    [
        "get_runtime_training_poll",
        "get_runtime_venv_poll",
        "get_runtime_reconnect",
        "cli_reconnect_list_sessions",
        "cli_settle_uncertain_list_sessions",
        "cli_settle_uncertain_query_usage",
        "reconcile_unclosed_query_usage",
        "extract_check_403",
        "launch_check_403",
        "receipt_download_403",
        "upload_keepalive_403",
    ],
)
def test_1040_r4_sa2_lowest_layer_403_exhaustive_call_types_stop_attempt_1_single_block_and_single_alert(
    tmp_path: Path,
    call_type: str,
) -> None:
    """CR r3 Must-Fix 1 + SA Ruling #2 + CR r3 Missed Mutations #1-#4:
    Injecting 403 into EVERY Colab call type (liveness get_runtime in training/venv/reconnect,
    cli reconnect list_session_entries, cli _settle_uncertain_create_session,
    _reconcile_unclosed_session_cu query_usage, extract check, launch check, receipt download,
    upload keepalive) MUST stop on attempt 1, write EXACTLY 1 `global_block`, and emit EXACTLY 1 alert!"""
    from scripts.r33_colab.runner.public_api import PublicApiHttpError
    from scripts.r33_colab.runner.transport import TransportError

    sub_dir = tmp_path / call_type

    if call_type == "get_runtime_training_poll":
        clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
            sub_dir, with_venv_setup=False
        )
        cfg = replace(cfg, status_error_session_check_threshold=1)
        runner.config = cfg
        orig_dl = transport.download_file
        def _dl_transient_status(sess: str, rpath: str, lpath: Path) -> Path:
            if rpath.endswith("/work/status.json"):
                raise TransportError("transient_read_timeout: Read timed out")
            return orig_dl(sess, rpath, lpath)
        transport.download_file = _dl_transient_status  # type: ignore[method-assign]
        orig_get = runner._public_api_client.get_runtime
        get_calls = {"n": 0}
        def _get_403(*a: Any, **k: Any) -> Any:
            if runner._in_colab_teardown_depth > 0:
                return orig_get(*a, **k)
            get_calls["n"] += 1
            raise PublicApiHttpError("public_api_http_403:GET /v1beta/runtimes/rt-1:Forbidden", status_code=403)
        runner._public_api_client.get_runtime = _get_403  # type: ignore[method-assign]
        with pytest.raises(BootAbuseBlockedError):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-poll-get403")
        assert get_calls["n"] == 1
        assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        assert len(api_state.runtimes) == 0
        return

    if call_type == "get_runtime_venv_poll":
        clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
            sub_dir, with_venv_setup=True
        )
        cfg = replace(cfg, status_error_session_check_threshold=1)
        runner.config = cfg
        transport.venv_setup_poll_statuses = [
            {"state": "running", "pid": 9001, "rc": None, "timed_out": False, "elapsed_s": 5.0},
        ]
        orig_dl = transport.download_file
        def _dl_venv_transient(sess: str, rpath: str, lpath: Path) -> Path:
            if rpath.endswith("/work/setup_venv_status.json"):
                raise TransportError("transient_read_timeout: Read timed out")
            return orig_dl(sess, rpath, lpath)
        transport.download_file = _dl_venv_transient  # type: ignore[method-assign]
        orig_get = runner._public_api_client.get_runtime
        get_calls = {"n": 0}
        def _get_403(*a: Any, **k: Any) -> Any:
            if runner._in_colab_teardown_depth > 0:
                return orig_get(*a, **k)
            get_calls["n"] += 1
            raise PublicApiHttpError("public_api_http_403:GET /v1beta/runtimes/rt-1:Forbidden", status_code=403)
        runner._public_api_client.get_runtime = _get_403  # type: ignore[method-assign]
        with pytest.raises(BootAbuseBlockedError):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-venv-get403")
        assert get_calls["n"] == 1
        assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        assert len(api_state.runtimes) == 0
        return

    if call_type == "get_runtime_reconnect":
        from scripts.r33_colab.runner.tests.test_card702_public_api_boot import _make_api_client

        clk, cfg, ledger, code_sha, shim_sha, env_sha, shim_tar_sha = _setup_reconnect_state(
            sub_dir, boot_backend="public_api", session_name="sv-r4-rec-pub", runtime_id="rt-rec-403"
        )
        api_state = FakePublicApiState(clk, token_ttl_s=10**7)
        client = _make_api_client(api_state, clk)
        tr = FakeColabTransport(clock=clk)
        runner = R33ColabRunner(
            cfg, tr, sleep_fn=clk.sleep, monotonic_fn=clk.monotonic, now_fn=clk.now, public_api_client=client
        )
        liveness_get_calls = {"n": 0}
        def _get_403(*_a: Any, **_k: Any) -> Any:
            if runner._in_colab_teardown_depth == 0:
                liveness_get_calls["n"] += 1
            raise PublicApiHttpError("public_api_http_403:GET /v1beta/runtimes/rt-rec-403:Forbidden", status_code=403)
        runner._public_api_client.get_runtime = _get_403  # type: ignore[method-assign]
        # Teardown also cannot confirm -> active_session MUST stay intact & unconfirmed_vm marked!
        def _del_403(*_a: Any, **_k: Any) -> Any:
            raise PublicApiHttpError("public_api_http_403:DELETE /v1beta/runtimes/rt-rec-403:Forbidden", status_code=403)
        runner._public_api_client.delete_runtime = _del_403  # type: ignore[method-assign]
        with pytest.raises(BootAbuseBlockedError):
            runner.reconnect(
                code_tar_sha256=code_sha,
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                env_tree_sha256=env_sha,
                shim_tar_sha256=shim_tar_sha,
            )
        assert liveness_get_calls["n"] == 1
        assert _count_global_blocks(ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        saved = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert saved["active_session"] is not None  # NEVER cleared when shutdown unconfirmed!
        assert saved["vm_verification_status"] == "unconfirmed"
        assert saved["unconfirmed_vm"]["label_zh"] == "未確認"
        return

    if call_type == "cli_reconnect_list_sessions":
        clk, cfg, ledger, code_sha, shim_sha, env_sha, shim_tar_sha = _setup_reconnect_state(
            sub_dir, boot_backend="cli", session_name="sv-r4-rec-cli"
        )
        list_calls = {"n": 0}
        class _Cli403ReconnectTransport(FakeColabTransport):
            def list_session_entries(self) -> list[Any]:
                list_calls["n"] += 1
                raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
            def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
                raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
        tr = _Cli403ReconnectTransport(clock=clk)
        runner = R33ColabRunner(cfg, tr, sleep_fn=clk.sleep, monotonic_fn=clk.monotonic, now_fn=clk.now)
        with pytest.raises(BootAbuseBlockedError):
            runner.reconnect(
                code_tar_sha256=code_sha,
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                env_tree_sha256=env_sha,
                shim_tar_sha256=shim_tar_sha,
            )
        # 1 call during liveness (stops immediately, NOT 3 polls!), plus teardown attempts
        assert _count_global_blocks(ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        saved = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert saved["active_session"] is not None
        assert saved["vm_verification_status"] == "unconfirmed"
        return

    if call_type in ("cli_settle_uncertain_list_sessions", "cli_settle_uncertain_query_usage"):
        repo, sha = _make_mini_git_repo(sub_dir / "repo")
        ledger = sub_dir / "boot_attempts.jsonl"
        ledger.write_text("", encoding="utf-8")
        cfg, _ = _make_config_and_inputs(sub_dir / "run", repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="L4")
        cfg = replace(
            cfg,
            boot_backend="cli",
            boot_attempts_ledger=ledger,
            create_uncertain_settle_polls=12,
            create_uncertain_settle_interval_s=0.0,
        )
        clk = FakeClock(datetime(2027, 1, 16, 4, 0, 0, tzinfo=timezone.utc))
        calls = {"list": 0, "usage": 0}
        class _Settle403Transport(FakeColabTransport):
            def list_session_entries(self) -> list[Any]:
                calls["list"] += 1
                if call_type == "cli_settle_uncertain_list_sessions":
                    raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
                return []
            def query_usage(self) -> Any:
                calls["usage"] += 1
                if call_type == "cli_settle_uncertain_query_usage":
                    raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
                from scripts.r33_colab.runner.transport import ColabUsageSnapshot
                return ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0)
        tr = _Settle403Transport(clock=clk)
        runner = R33ColabRunner(cfg, tr, sleep_fn=clk.sleep, monotonic_fn=clk.monotonic, now_fn=clk.now)
        with pytest.raises(BootAbuseBlockedError):
            runner._settle_uncertain_create_session(
                session_name="sv-r4-settle-403",
                own_endpoints=(),
                pre_create_snapshot=frozenset(),
            )
        if call_type == "cli_settle_uncertain_list_sessions":
            assert calls["list"] == 1
        else:
            assert calls["usage"] == 1
        assert _count_global_blocks(ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        return

    if call_type == "reconcile_unclosed_query_usage":
        repo, sha = _make_mini_git_repo(sub_dir / "repo")
        ledger = sub_dir / "boot_attempts.jsonl"
        ledger.write_text("", encoding="utf-8")
        cfg, _ = _make_config_and_inputs(sub_dir / "run", repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="A100")
        cfg = replace(cfg, boot_attempts_ledger=ledger)
        clk = FakeClock(datetime(2027, 1, 16, 4, 0, 0, tzinfo=timezone.utc))
        started_iso = clk.now().isoformat()
        clk.advance(3600.0)
        usage_calls = {"n": 0}
        class _Usage403Transport(FakeColabTransport):
            def query_usage(self) -> Any:
                usage_calls["n"] += 1
                raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
        tr = _Usage403Transport(clock=clk)
        runner = R33ColabRunner(cfg, tr, sleep_fn=clk.sleep, monotonic_fn=clk.monotonic, now_fn=clk.now)
        state: dict[str, Any] = {"cumulative_cu": 0.0, "monthly_cu": {"2027-01": 0.0}}
        with pytest.raises(BootAbuseBlockedError):
            runner._reconcile_unclosed_session_cu(
                state=state,
                session_doc={
                    "session_name": "sv-r4-reconcile-403",
                    "gpu_type": "A100",
                    "started_at_iso": started_iso,
                    "session_month": "2027-01",
                    "prior_cumulative_cu": 0.0,
                    "prior_month_cu": 0.0,
                    "usage_start": {"remaining_cu": 2000.0, "used_cu": None},
                },
                stage_cu_cap=600.0,
                reason="test_reconcile_403",
            )
        assert usage_calls["n"] == 1
        assert _count_global_blocks(ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        return

    if call_type == "extract_check_403":
        clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
            sub_dir, with_venv_setup=False
        )
        transport.unpack_disconnect_once = True
        transport.unpack_disconnect_writes_done_marker = False
        orig_dl = transport.download_file
        check_calls = {"n": 0}
        def _dl_extract_check_403(sess: str, rpath: str, lpath: Path) -> Path:
            if rpath.endswith("extract.done") or rpath.endswith("stage_unpack_done.json"):
                check_calls["n"] += 1
                raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
            return orig_dl(sess, rpath, lpath)
        transport.download_file = _dl_extract_check_403  # type: ignore[method-assign]
        with pytest.raises(BootAbuseBlockedError):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-extract-chk-403")
        assert check_calls["n"] == 1
        assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        assert len(api_state.runtimes) == 0
        return

    if call_type == "launch_check_403":
        clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
            sub_dir, with_venv_setup=False
        )
        transport.launch_disconnect_once = True
        transport.launch_disconnect_writes_lock = False
        orig_dl = transport.download_file
        check_calls = {"n": 0}
        def _dl_launch_check_403(sess: str, rpath: str, lpath: Path) -> Path:
            if rpath.endswith("/work/status.json") or rpath.endswith("/work/launch_lock.json"):
                check_calls["n"] += 1
                raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
            return orig_dl(sess, rpath, lpath)
        transport.download_file = _dl_launch_check_403  # type: ignore[method-assign]
        with pytest.raises(BootAbuseBlockedError):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-launch-chk-403")
        assert check_calls["n"] == 1
        assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        assert len(api_state.runtimes) == 0
        return

    if call_type == "receipt_download_403":
        clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
            sub_dir, with_venv_setup=False
        )
        orig_dl = transport.download_file
        receipt_calls = {"n": 0}
        def _dl_receipt_403(sess: str, rpath: str, lpath: Path) -> Path:
            if rpath.endswith("/work/execution_receipt.json"):
                receipt_calls["n"] += 1
                raise TransportError(_SAMPLE_COLAB_403_ERR, abuse_signal="http_403_client_error")
            return orig_dl(sess, rpath, lpath)
        transport.download_file = _dl_receipt_403  # type: ignore[method-assign]
        with pytest.raises(BootAbuseBlockedError):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-receipt-403")
        assert receipt_calls["n"] == 1
        assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        assert len(api_state.runtimes) == 0
        return

    if call_type == "upload_keepalive_403":
        clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
            sub_dir, with_venv_setup=False
        )
        # Force multi-chunk upload & immediate upload keepalive trigger!
        transport.upload_chunk_bytes = 256
        transport.upload_keepalive_interval_s = 1.0
        orig_upload = transport.upload_file
        def _slow_upload(sess: str, lpath: Path, rpath: str) -> None:
            clock.advance(2.0)
            return orig_upload(sess, lpath, rpath)
        transport.upload_file = _slow_upload  # type: ignore[method-assign]
        orig_exec = transport.exec_script
        ka_calls = {"n": 0}
        def _ka_403_exec(sess: str, spath: Path, *, timeout: float, retry_within_post_connect_window: bool = False) -> Any:
            if Path(spath).name == "_upload_keepalive.py":
                ka_calls["n"] += 1
                return 1, False, "", _SAMPLE_COLAB_403_ERR
            return orig_exec(sess, spath, timeout=timeout, retry_within_post_connect_window=retry_within_post_connect_window)
        transport.exec_script = _ka_403_exec  # type: ignore[method-assign]
        with pytest.raises(BootAbuseBlockedError):
            runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-upka-403")
        assert ka_calls["n"] == 1
        assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
        assert _count_abuse_alerts(runner) == 1
        assert len(api_state.runtimes) == 0
        return


@pytest.mark.parametrize(
    "step",
    [
        "warmup",
        "extract",
        "venv_setup_launch",
        "detached_launch",
        "poll_job_keepalive",
        "upload_keepalive",
    ],
)
def test_1040_r4_timeout_with_403_in_error_stops_attempt_1_and_writes_single_global_block(
    tmp_path: Path,
    step: str,
) -> None:
    """CR r3 Must-Fix 1: Even when a Colab call reports `timed_out=True` (or raises `TimeoutExpired`),
    if stderr/error text ALREADY contains 403 -> MUST stop on attempt 1, write 1 `global_block`,
    and emit 1 alert (NEVER retry 3 times or swallow!)."""
    clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path / step,
        with_venv_setup=(step == "venv_setup_launch"),
    )
    if step == "poll_job_keepalive":
        transport.status_poll_sequence = [
            {"state": "running", "completed_tasks": [], "outbox_files": []},
            {"state": "completed", "completed_tasks": ["w01"], "outbox_files": []},
        ]
    elif step == "upload_keepalive":
        transport.upload_chunk_bytes = 256
        transport.upload_keepalive_interval_s = 1.0
        orig_upload = transport.upload_file
        def _slow_upload(sess: str, lpath: Path, rpath: str) -> None:
            clock.advance(2.0)
            return orig_upload(sess, lpath, rpath)
        transport.upload_file = _slow_upload  # type: ignore[method-assign]

    target_names = {
        "warmup": ("public_api_warmup_nvidia_smi.py",),
        "extract": ("prepare_vm.py",),
        "venv_setup_launch": ("setup_venv_launch.py",),
        "detached_launch": ("launch_",),
        "poll_job_keepalive": ("keepalive.py",),
        "upload_keepalive": ("_upload_keepalive.py",),
    }[step]
    orig_exec = transport.exec_script
    hit_count = {"n": 0}

    def _timeout_403_exec(
        sess: str,
        spath: Path,
        *,
        timeout: float,
        retry_within_post_connect_window: bool = False,
    ) -> tuple[int | None, bool, str, str]:
        fname = Path(spath).name
        if any(fname == t or (t.endswith("_") and fname.startswith(t)) for t in target_names):
            hit_count["n"] += 1
            return None, True, "", _SAMPLE_COLAB_403_ERR
        return orig_exec(
            sess,
            spath,
            timeout=timeout,
            retry_within_post_connect_window=retry_within_post_connect_window,
        )

    transport.exec_script = _timeout_403_exec  # type: ignore[method-assign]
    with pytest.raises(BootAbuseBlockedError):
        runner.run(auth_grant=grant, stage_items=items, session_name=f"sv-r4-to403-{step}")
    assert hit_count["n"] == 1
    assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(runner) == 1
    assert len(api_state.runtimes) == 0


def test_1040_r4_transport_cli_ok_timeout_expired_with_403_raises_abuse_immediately_no_retry() -> None:
    """Transport layer (`ColabTransport._cli_ok`): `subprocess.TimeoutExpired` carrying 403 in
    stderr MUST raise `TransportError(abuse_signal=...)` on attempt 1 even inside the 60s window!"""
    import subprocess
    from scripts.r33_colab.runner.transport import ColabTransport, TransportError

    clk = FakeClock(datetime(2027, 1, 16, 4, 0, 0, tzinfo=timezone.utc))
    tr = ColabTransport(
        monotonic_fn=clk.monotonic,
        sleep_fn=clk.sleep,
        post_connect_retry_window_s=60.0,
        post_connect_max_retries=3,
    )
    tr.mark_session_connected("sv-to-403")
    calls = {"n": 0}

    def _timeout_with_403(_args: list[str], *, timeout: float | None = None) -> Any:
        calls["n"] += 1
        raise subprocess.TimeoutExpired(
            cmd=["colab", "upload"],
            timeout=60,
            stderr=_SAMPLE_COLAB_403_ERR,
        )

    tr._cli = _timeout_with_403  # type: ignore[method-assign]
    with pytest.raises(TransportError) as exc_info:
        tr._cli_ok("upload", ["upload"], session_name="sv-to-403")
    assert calls["n"] == 1
    assert exc_info.value.abuse_signal == "http_403_client_error"


@pytest.mark.parametrize("transient_kind", ["http_500", "timeout"])
def test_1040_r4_counterexample_get_runtime_500_or_timeout_continues_training_no_shutdown_no_second_vm(
    tmp_path: Path,
    transient_kind: str,
) -> None:
    """CR r3 Must-Fix 1 Counterexample: `get_runtime` returning HTTP 500 or TimeoutError during
    training poll error streak MUST treat it as transient — training continues to completion,
    NO premature shutdown, NO `global_block`, and ONLY 1 VM booted!"""
    from scripts.r33_colab.runner.public_api import PublicApiHttpError
    from scripts.r33_colab.runner.transport import TransportError

    clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path / transient_kind, with_venv_setup=False
    )
    cfg = replace(cfg, status_error_session_check_threshold=1)
    runner.config = cfg
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["w01"], "outbox_files": []},
    ]
    status_fails_left = {"n": 1}
    orig_dl = transport.download_file
    def _dl_once_fail(sess: str, rpath: str, lpath: Path) -> Path:
        if rpath.endswith("/work/status.json") and status_fails_left["n"] > 0:
            status_fails_left["n"] -= 1
            raise TransportError("transient_read_timeout: Read timed out")
        return orig_dl(sess, rpath, lpath)
    transport.download_file = _dl_once_fail  # type: ignore[method-assign]

    orig_get = runner._public_api_client.get_runtime
    get_fail_once = {"n": 1}
    def _get_transient(*a: Any, **k: Any) -> Any:
        if get_fail_once["n"] > 0:
            get_fail_once["n"] -= 1
            if transient_kind == "http_500":
                raise PublicApiHttpError("public_api_http_500:GET /v1beta/runtimes/rt-1:Internal", status_code=500)
            raise TimeoutError("public_api_timeout:GET /v1beta/runtimes/rt-1:Read timed out")
        return orig_get(*a, **k)
    runner._public_api_client.get_runtime = _get_transient  # type: ignore[method-assign]

    res = runner.run(auth_grant=grant, stage_items=items, session_name=f"sv-r4-transient-{transient_kind}")
    assert res.status == "completed"
    assert len(api_state.post_calls) == 1  # NO 2nd VM!
    assert _count_global_blocks(cfg.boot_attempts_ledger) == 0
    assert _count_abuse_alerts(runner) == 0


def test_1040_r4_config_403_exemption_and_suggestion1_filepath_403_never_false_block(
    tmp_path: Path,
) -> None:
    """CR r3 Missed Mutation #7 (config-403 non-abuse exemption) + Suggestion 1 (filepath scrubbing):
    1. GCP config 403 (`SERVICE_DISABLED` / `USER_PROJECT_DENIED` / `requires a quota project`)
       through the lowest common interceptor MUST NOT write `global_block` or raise `BootAbuseBlockedError`.
    2. Filenames `/tmp/http_403_model.npz`, `/content/403_forbidden.parquet`, `work/http_403/a.json`,
       `403_forbidden.parquet` MUST NOT trigger `global_block`, while real 403 HTTP/URL errors DO!"""
    from scripts.r33_colab.runner.boot_ledger import detect_boot_abuse_signal
    from scripts.r33_colab.runner.public_api import PublicApiHttpError
    from scripts.r33_colab.runner.transport import TransportError, detect_raw_cli_abuse_signal

    # Suggestion 1 unit checks: file paths stripped, real HTTP 403 URLs preserved
    for safe_msg in (
        "FileNotFoundError: '/tmp/http_403_model.npz'",
        "colab_download_failed:1:Error reading /content/403_forbidden.parquet",
        "missing artifact work/http_403/pred.json",
        "checksum failed for 403_forbidden.parquet",
        "path=/content/r33_colab/outbox/http_403_oof.npz missing",
    ):
        assert detect_boot_abuse_signal(safe_msg) is None, f"false positive on {safe_msg!r}"
        assert detect_raw_cli_abuse_signal(safe_msg) is None, f"false positive on {safe_msg!r}"

    for real_403 in (
        "403 Client Error: Forbidden for url: https://colab.research.google.com/tun/m/ccu-info",
        "public_api_http_403:GET /v1beta/runtimes/rt-1:code=PERMISSION_DENIED",
        "Failed to issue request GET https://abc.colab.dev/tun/m/ccu-info: Forbidden",
        "HTTP 403 Forbidden",
    ):
        assert detect_raw_cli_abuse_signal(real_403) is not None, f"missed real 403: {real_403!r}"

    # CR r3 Missed Mutation #7: Config-403 on lowest-layer Colab call MUST NOT write global_block!
    clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path / "cfg403", with_venv_setup=False
    )
    def _cfg_403_list() -> list[dict[str, Any]]:
        raise PublicApiHttpError(
            "public_api_http_403:GET /v1beta/runtimes:SERVICE_DISABLED: requires a quota project",
            status_code=403,
            error_code="PERMISSION_DENIED",
            error_reason="SERVICE_DISABLED",
        )
    runner._public_api_client.list_runtimes = _cfg_403_list  # type: ignore[method-assign]
    with pytest.raises(PublicApiHttpError):
        runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-cfg403")
    assert _count_global_blocks(cfg.boot_attempts_ledger) == 0
    assert _count_abuse_alerts(runner) == 0

    # End-to-end Suggestion 1: Transport error mentioning `/tmp/http_403_model.npz` & `/content/403_forbidden.parquet`
    # does NOT write `global_block` or raise `BootAbuseBlockedError`!
    clock2, api_state2, cfg2, items2, grant2, transport2, runner2 = _make_cr2_runner(
        tmp_path / "path403", with_venv_setup=False
    )
    def _path_err_upload(*_a: Any, **_k: Any) -> None:
        raise TransportError(
            "colab_upload_failed:1:No such file: '/tmp/http_403_model.npz' or '/content/403_forbidden.parquet'"
        )
    transport2.upload_file = _path_err_upload  # type: ignore[method-assign]
    with pytest.raises(TransportError):
        runner2.run(auth_grant=grant2, stage_items=items2, session_name="sv-r4-path403")
    assert _count_global_blocks(cfg2.boot_attempts_ledger) == 0
    assert _count_abuse_alerts(runner2) == 0


def test_1040_r4_sa3_real_venv_setup_script_atomic_lock_and_done_marker_zero_overlapping_installs(
    tmp_path: Path,
) -> None:
    """CR r3 Must-Fix 2 + SA Ruling #3: Execute the REAL `_render_detached_venv_setup_script`
    in subprocesses simulating delayed 1st invocation + concurrent 2nd retry ->
    MUST execute the install command EXACTLY ONCE (0 overlapping starts!), NEVER delete status file
    when `venv_setup.lock` exists, create `venv_setup.done` on completion, and reuse it on 3rd call!"""
    import subprocess
    import sys
    from scripts.r33_colab.runner.runner import _render_detached_venv_setup_script

    remote_root = tmp_path / "remote"
    (remote_root / "code").mkdir(parents=True, exist_ok=True)
    (remote_root / "work").mkdir(parents=True, exist_ok=True)
    events_log = tmp_path / "install_events.log"
    install_script = tmp_path / "fake_install.py"
    install_script.write_text(
        "import os, sys, time\n"
        f"log_path = {str(events_log)!r}\n"
        "with open(log_path, 'a', encoding='utf-8') as fh:\n"
        "    fh.write(f'start:{os.getpid()}\\n')\n"
        "time.sleep(0.4)\n"
        "with open(log_path, 'a', encoding='utf-8') as fh:\n"
        "    fh.write(f'end:{os.getpid()}\\n')\n",
        encoding="utf-8",
    )
    launch_py = tmp_path / "setup_venv_launch.py"
    launch_py.write_text(
        _render_detached_venv_setup_script(
            remote_root=str(remote_root),
            cmd=[sys.executable, str(install_script)],
            max_wall_s=30.0,
            startup_wait_s=5.0,
        ),
        encoding="utf-8",
    )

    # Start 1st invocation (acquires venv_setup.lock & launches supervisor)
    p1 = subprocess.run([sys.executable, str(launch_py)], capture_output=True, text=True, timeout=15)
    assert p1.returncode == 0, p1.stderr
    out1 = json.loads(p1.stdout.strip().splitlines()[-1])
    assert out1["ok"] is True
    assert (remote_root / "work" / "venv_setup.lock").is_file()
    assert (remote_root / "work" / "setup_venv_status.json").is_file()

    # Immediately fire 2nd invocation while 1st install is STILL running (0.4s sleep)!
    p2 = subprocess.run([sys.executable, str(launch_py)], capture_output=True, text=True, timeout=15)
    assert p2.returncode == 0, p2.stderr
    out2 = json.loads(p2.stdout.strip().splitlines()[-1])
    assert out2["ok"] is True
    assert out2.get("already_started") is True
    # Status file MUST NOT have been deleted by 2nd invocation!
    assert (remote_root / "work" / "setup_venv_status.json").is_file()

    # Wait for 1st install to complete and write `venv_setup.done`
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if (remote_root / "work" / "venv_setup.done").is_file():
            st = json.loads((remote_root / "work" / "setup_venv_status.json").read_text(encoding="utf-8"))
            if st.get("state") == "completed":
                break
        time.sleep(0.05)
    assert (remote_root / "work" / "venv_setup.done").is_file()

    # 3rd invocation after completion MUST reuse `venv_setup.done` with 0 extra installs!
    p3 = subprocess.run([sys.executable, str(launch_py)], capture_output=True, text=True, timeout=15)
    assert p3.returncode == 0, p3.stderr
    out3 = json.loads(p3.stdout.strip().splitlines()[-1])
    assert out3["ok"] is True
    assert out3.get("already_done") is True

    # Verify EXACTLY 1 install execution (`start` then `end`, ZERO overlapping starts!)
    lines = [ln.strip() for ln in events_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    starts = [ln for ln in lines if ln.startswith("start:")]
    ends = [ln for ln in lines if ln.startswith("end:")]
    assert len(starts) == 1, f"expected 1 install start, got {lines}"
    assert len(ends) == 1, f"expected 1 install end, got {lines}"

    # Also verify Mac-side `_check_remote_venv_setup_started` recognizes `venv_setup.lock` & `venv_setup.done`!
    for marker_name in ("venv_setup.lock", "venv_setup.done"):
        _clk, _api, _cfg, items, grant, tr, runner = _make_cr2_runner(
            tmp_path / f"mac_check_{marker_name}", with_venv_setup=True
        )
        tr.venv_launch_disconnect_once = True
        tr.venv_launch_disconnect_writes_status = False
        orig_exec = tr.exec_script
        def _write_marker_and_disconnect(
            sess: str, spath: Path, *, timeout: float, retry_within_post_connect_window: bool = False, _m: str = marker_name, _tr: Any = tr, _orig: Any = orig_exec
        ) -> Any:
            if Path(spath).name == "setup_venv_launch.py" and _tr.venv_launch_disconnect_once:
                _tr.venv_launch_disconnect_once = False
                _tr.venv_setup_launch_count += 1
                _tr.remote_fs[f"{_tr.remote_root}/work/{_m}"] = b'{"ok": true}'
                _tr.remote_fs[f"{_tr.remote_root}/work/setup_venv_status.json"] = json.dumps(
                    {"state": "completed", "rc": 0, "ok": True, "pid": 9001}
                ).encode("utf-8")
                return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
            return _orig(sess, spath, timeout=timeout, retry_within_post_connect_window=retry_within_post_connect_window)
        tr.exec_script = _write_marker_and_disconnect  # type: ignore[method-assign]
        res = runner.run(auth_grant=grant, stage_items=items, session_name=f"sv-r4-{marker_name}")
        assert res.status == "completed"
        assert tr.venv_setup_launch_count == 1  # Recognized lock/done marker -> 0 resends!


def test_1040_r4_sa3_delayed_extract_completion_succeeds_without_vm_shutdown(
    tmp_path: Path,
) -> None:
    """CR r3 Must-Fix 2 + SA Ruling #3:
    1st extract disconnects while still running; 2nd retry fails because 1st invocation already
    consumed `/content/code.tar` and finished writing `extract.done` -> runner re-checks
    `extract.done`, treats extract as SUCCESS without shutting down the VM, and completes!"""
    from scripts.r33_colab.runner.tests.test_card702_public_api_boot import _extract_py_assign

    clock, api_state, cfg, items, grant, transport, runner = _make_cr2_runner(
        tmp_path / "delayed_extract", with_venv_setup=False
    )
    orig_exec = transport.exec_script
    unpack_calls = {"n": 0}

    def _delayed_extract_exec(
        sess: str,
        spath: Path,
        *,
        timeout: float,
        retry_within_post_connect_window: bool = False,
    ) -> tuple[int | None, bool, str, str]:
        if Path(spath).name == "prepare_vm.py":
            unpack_calls["n"] += 1
            src = Path(spath).read_text(encoding="utf-8")
            if unpack_calls["n"] == 1:
                # 1st call disconnects BEFORE done marker exists, tars still look present in /content
                return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
            # By the time 2nd retry runs, 1st invocation moved /content/code.tar and wrote extract.done!
            marker = {
                "ok": True,
                "code_tar_sha256": _extract_py_assign(src, "CODE_SHA"),
                "shim_tar_sha256": _extract_py_assign(src, "SHIM_SHA"),
                "inputs_tar_sha256": _extract_py_assign(src, "INPUTS_SHA"),
            }
            transport.remote_fs[f"{transport.remote_root}/work/extract.done"] = json.dumps(marker).encode("utf-8")
            return 1, False, "", "FileNotFoundError: [Errno 2] No such file or directory: '/content/code.tar'"
        return orig_exec(
            sess,
            spath,
            timeout=timeout,
            retry_within_post_connect_window=retry_within_post_connect_window,
        )

    transport.exec_script = _delayed_extract_exec  # type: ignore[method-assign]
    res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-r4-delayed-extract")
    assert res.status == "completed"
    assert unpack_calls["n"] == 2
    assert len(api_state.post_calls) == 1
    assert len(api_state.runtimes) == 0


def test_1040_r4_launch_check_mutations_5_6_and_suggestion2_post_60s_attach(
    tmp_path: Path,
) -> None:
    """CR r3 Missed Mutations #5 & #6 + Suggestion 2:
    1. (Kills Mutation #5): Launch raises transient exception within 60s AND remote check is
       inconclusive (`confirmed_absent=False`, `list_remote` fails) -> MUST NOT resend (`launch_exec_count == 1`)!
    2. (Kills Mutation #6): Launch returns `(rc=1, ReadTimeout)` within 60s AND remote check is
       inconclusive (`confirmed_absent=False`, `list_remote` fails) -> MUST NOT resend (`launch_exec_count == 1`)!
    3. (Suggestion 2a): After 60s (e.g. 10-min venv setup -> `connected + 600s`), launch disconnects
       when remote ALREADY started (`launch_lock.json` present) -> checks remote FIRST, attaches &
       waits, training COMPLETES (`launch_exec_count == 1`, NO premature VM shutdown!).
    4. (Suggestion 2b): After 60s (`connected + 600s`), launch disconnects when remote has NOT
       started (`confirmed_absent=True`) -> stops cleanly WITHOUT resending (`launch_exec_count == 1`)!"""
    from scripts.r33_colab.runner.runner import RunnerError
    from scripts.r33_colab.runner.transport import TransportError

    # 1. Kills Missed Mutation #5 (exception path + confirmed_absent=False -> NO resend!)
    _c1, _s1, _cfg1, items1, grant1, tr1, r1 = _make_cr2_runner(tmp_path / "mut5_exc", with_venv_setup=False)
    orig_exec1 = tr1.exec_script
    def _launch_exc_exec(sess: str, spath: Path, *, timeout: float, retry_within_post_connect_window: bool = False) -> Any:
        if Path(spath).name.startswith("launch_"):
            tr1.launch_exec_count += 1
            raise TransportError("requests.exceptions.ReadTimeout: Read timed out.")
        return orig_exec1(sess, spath, timeout=timeout, retry_within_post_connect_window=retry_within_post_connect_window)
    tr1.exec_script = _launch_exc_exec  # type: ignore[method-assign]
    def _fail_list1(sess: str, rdir: str) -> list[str]:
        if rdir.endswith("/work"):
            raise TransportError("list_remote_unavailable")
        return ["code.tar", "shim.tar", "staged_inputs.tar"]
    tr1.list_remote = _fail_list1  # type: ignore[method-assign]
    with pytest.raises(TransportError):
        r1.run(auth_grant=grant1, stage_items=items1, session_name="sv-r4-mut5")
    assert tr1.launch_exec_count == 1

    # 2. Kills Missed Mutation #6 (return-tuple path + confirmed_absent=False -> NO resend!)
    _c2, _s2, _cfg2, items2, grant2, tr2, r2 = _make_cr2_runner(tmp_path / "mut6_ret", with_venv_setup=False)
    tr2.launch_disconnect_once = True
    tr2.launch_disconnect_writes_lock = False
    def _fail_list2(sess: str, rdir: str) -> list[str]:
        if rdir.endswith("/work"):
            raise TransportError("list_remote_unavailable")
        return ["code.tar", "shim.tar", "staged_inputs.tar"]
    tr2.list_remote = _fail_list2  # type: ignore[method-assign]
    with pytest.raises(RunnerError, match="vm_detached_launch_failed"):
        r2.run(auth_grant=grant2, stage_items=items2, session_name="sv-r4-mut6")
    assert tr2.launch_exec_count == 1

    # 3. Suggestion 2a: 10 minutes after warmup (`> 60s`), launch disconnects AFTER remote started -> attaches & succeeds!
    c3, s3, _cfg3, items3, grant3, tr3, r3 = _make_cr2_runner(tmp_path / "sug2_started", with_venv_setup=False)
    orig_exec3 = tr3.exec_script
    def _post60s_started_exec(sess: str, spath: Path, *, timeout: float, retry_within_post_connect_window: bool = False) -> Any:
        if Path(spath).name == "run_probe.py":
            c3.advance(600.0)  # Simulate 10-min setup/probe BEFORE launch command starts -> launch starts at connected+600s (> 60s)!
        if Path(spath).name.startswith("launch_"):
            tr3.launch_exec_count += 1
            run_key = Path(spath).name.removeprefix("launch_").removesuffix(".py")
            tr3.remote_fs[f"{tr3.remote_root}/work/launch_lock.json"] = json.dumps(
                {"run_key": run_key, "launched_at_epoch": c3.epoch()}
            ).encode("utf-8")
            return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
        return orig_exec3(sess, spath, timeout=timeout, retry_within_post_connect_window=retry_within_post_connect_window)
    tr3.exec_script = _post60s_started_exec  # type: ignore[method-assign]
    res3 = r3.run(auth_grant=grant3, stage_items=items3, session_name="sv-r4-sug2-attach")
    assert res3.status == "completed"
    assert tr3.launch_exec_count == 1
    assert len(s3.runtimes) == 0

    # 4. Suggestion 2b: 10 minutes after warmup (`> 60s`), launch disconnects and remote NOT started -> stops, 0 resends!
    c4, s4, _cfg4, items4, grant4, tr4, r4 = _make_cr2_runner(tmp_path / "sug2_not_started", with_venv_setup=False)
    orig_exec4 = tr4.exec_script
    def _post60s_absent_exec(sess: str, spath: Path, *, timeout: float, retry_within_post_connect_window: bool = False) -> Any:
        if Path(spath).name == "run_probe.py":
            c4.advance(600.0)  # Simulate 10-min setup/probe BEFORE launch command starts -> launch starts at connected+600s (> 60s)!
        if Path(spath).name.startswith("launch_"):
            tr4.launch_exec_count += 1
            return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
        return orig_exec4(sess, spath, timeout=timeout, retry_within_post_connect_window=retry_within_post_connect_window)
    tr4.exec_script = _post60s_absent_exec  # type: ignore[method-assign]
    with pytest.raises(RunnerError, match="vm_detached_launch_failed"):
        r4.run(auth_grant=grant4, stage_items=items4, session_name="sv-r4-sug2-stop")
    assert tr4.launch_exec_count == 1
    assert len(s4.runtimes) == 0


def test_1040_r4_sa4_sa5_monotonic_cu_never_decreases_and_manual_reconcile_notice(
    tmp_path: Path,
) -> None:
    """CR r3 Must-Fix 3 + SA Rulings #4 & #5 (BINDING):
    1. 8 min run, `prev_recorded=1.5`, balance `2000 -> 2000` -> stays `1.5` (NOT `0.0`, NOT `1.5 + time_cu`!).
    2. 1h run, `prev_recorded=50.0`, balance `2000 -> 1990` -> stays `50.0` (NEVER decreases!) AND emits
       notice containing `「可能多算，請人工對帳」` (and NOT `「再以兩者取小校正」`).
    3. 1h run, `prev_recorded=0.0`, balance `2000 -> 1990` (`time_cu=11.77`) -> records `10.0`.
    4. 1h run, `prev_recorded=0.0`, balance `2000 -> 2000` (`time_cu=11.77`) -> records `11.77` AND emits
       notice containing `「可能多算，請人工對帳」` (and NOT `「再以兩者取小校正」`)."""
    from scripts.r33_colab.runner.transport import ColabUsageSnapshot

    repo, sha = _make_mini_git_repo(tmp_path / "repo")

    def _run_reconcile(
        tag: str,
        *,
        wall_s: float,
        prev_cu: float,
        cur_balance: float,
    ) -> tuple[Any, dict[str, Any], list[Any]]:
        cfg, _ = _make_config_and_inputs(
            tmp_path / tag, repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="A100"
        )
        clk = FakeClock(datetime(2027, 1, 16, 0, 0, 0, tzinfo=timezone.utc))
        started_iso = clk.now().isoformat()
        clk.advance(wall_s)
        alerts: list[Any] = []
        tr = FakeColabTransport(
            usage_seq=[ColabUsageSnapshot(remaining_cu=cur_balance, active_assignments=0)],
            clock=clk,
        )
        runner = R33ColabRunner(
            cfg, tr, on_alert=alerts.append, sleep_fn=clk.sleep, monotonic_fn=clk.monotonic, now_fn=clk.now
        )
        state: dict[str, Any] = {"cumulative_cu": prev_cu, "monthly_cu": {"2027-01": prev_cu}}
        chk = runner._reconcile_unclosed_session_cu(
            state=state,
            session_doc={
                "session_name": f"sv-{tag}",
                "gpu_type": "A100",
                "started_at_iso": started_iso,
                "session_month": "2027-01",
                "prior_cumulative_cu": 0.0,
                "prior_month_cu": 0.0,
                "usage_start": {"remaining_cu": 2000.0, "used_cu": None},
            },
            stage_cu_cap=600.0,
            reason=f"test_{tag}",
        )
        return chk, state, alerts

    # Case 1: 8 min (480s), prev=1.5, balance 2000 -> 2000 => stays 1.5 (NOT 0, NOT 1.5 + time_cu!)
    chk1, st1, _al1 = _run_reconcile("8m_prev1_5", wall_s=480.0, prev_cu=1.5, cur_balance=2000.0)
    assert chk1.total_effective_cu == pytest.approx(1.5, abs=1e-6)
    assert st1["cumulative_cu"] == pytest.approx(1.5, abs=1e-6)
    assert st1["monthly_cu"]["2027-01"] == pytest.approx(1.5, abs=1e-6)

    # Case 2: 1h (3600s), prev=50.0, balance 2000 -> 1990 => stays 50.0 + "可能多算，請人工對帳"!
    chk2, st2, al2 = _run_reconcile("1h_prev50_drop10", wall_s=3600.0, prev_cu=50.0, cur_balance=1990.0)
    assert chk2.total_effective_cu == pytest.approx(50.0, abs=1e-6)
    assert st2["cumulative_cu"] == pytest.approx(50.0, abs=1e-6)
    assert st2["monthly_cu"]["2027-01"] == pytest.approx(50.0, abs=1e-6)
    assert st2["pending_cu_reconciliation"] is not None
    notice2 = str(st2["pending_cu_reconciliation"].get("reconciliation_notice") or "")
    assert "可能多算，請人工對帳" in notice2
    assert "再以兩者取小校正" not in notice2
    assert any(a.code == "cu_reconciliation_required" and "可能多算，請人工對帳" in a.message for a in al2)

    # Case 3: 1h (3600s), prev=0.0, balance 2000 -> 1990 => records 10.0!
    chk3, st3, _al3 = _run_reconcile("1h_prev0_drop10", wall_s=3600.0, prev_cu=0.0, cur_balance=1990.0)
    assert chk3.total_effective_cu == pytest.approx(10.0, abs=1e-6)
    assert st3["cumulative_cu"] == pytest.approx(10.0, abs=1e-6)
    assert st3["monthly_cu"]["2027-01"] == pytest.approx(10.0, abs=1e-6)

    # Case 4: 1h (3600s), prev=0.0, balance 2000 -> 2000 => records 11.77 + "可能多算，請人工對帳"!
    chk4, st4, al4 = _run_reconcile("1h_prev0_drop0", wall_s=3600.0, prev_cu=0.0, cur_balance=2000.0)
    assert chk4.total_effective_cu == pytest.approx(11.77, abs=1e-4)
    assert st4["cumulative_cu"] == pytest.approx(11.77, abs=1e-4)
    assert st4["monthly_cu"]["2027-01"] == pytest.approx(11.77, abs=1e-4)
    assert st4["pending_cu_reconciliation"] is not None
    notice4 = str(st4["pending_cu_reconciliation"].get("reconciliation_notice") or "")
    assert "可能多算，請人工對帳" in notice4
    assert "再以兩者取小校正" not in notice4
    assert any(a.code == "cu_reconciliation_required" and "可能多算，請人工對帳" in a.message for a in al4)


# ---------------------------------------------------------------------------
# CR r4 Must-Fix 1 + SA Ruling #2: Post-Boot 5-Min Settle 403 & AST Guard
# ---------------------------------------------------------------------------


def _audit_runner_colab_call_sites_ast(
    runner_src: str,
    *,
    transport_src: str | None = None,
    public_api_src: str | None = None,
) -> list[str]:
    """SA Ruling #2 static/structural AST verifier for `scripts/r33_colab/runner/runner.py`.

    Returns a list of violation messages (empty list == PASS). Fails if:
    - Any Colab-contacting method on `ColabTransport` or `ColabPublicApiClient` is missing from
      `_GATEWAY_TRANSPORT_OPS` / `_GATEWAY_PUBLIC_API_OPS`.
    - Any direct `._inner` bypass or private transport/public-API method call appears outside gateways.
    - Any `ColabPublicApiClient(...)` / `ColabTransport(...)` construction appears outside the explicit
      gateway factory / allowlist.
    - Any `_colab_boot_managed_guard()` or `_colab_teardown_guard()` wraps a call outside the strict
      explicit allowlist (notably `get_runtime` / `list_runtimes` MUST NEVER be inside
      `_colab_boot_managed_guard()`!).
    - Any call to a Colab transport/public-API method uses an unguarded receiver outside the unified
      gateway / explicit allowlist (`settle_closed_session`).
    """
    import ast
    from scripts.r33_colab.runner.runner import _GATEWAY_PUBLIC_API_OPS, _GATEWAY_TRANSPORT_OPS

    violations: list[str] = []

    if transport_src is not None:
        t_tree = ast.parse(transport_src)
        t_methods: set[str] = set()
        for n in t_tree.body:
            if isinstance(n, ast.ClassDef) and n.name == "ColabTransport":
                t_methods = {m.name for m in n.body if isinstance(m, ast.FunctionDef)}
        t_non_colab_local = {
            "__post_init__",
            "mark_session_connected",
            "is_within_post_connect_window",
            "mark_job_running",
            "is_job_running",
            "clear_session_state",
            "_assert_no_bulk_upload_while_job_running",
            "redact",
            "_public_api_prefix",
            "_run_before_cli_hook",
            "_build_cli_env",
            "_cli",
            "_cli_ok",
            "_run_colab_new_isolated",
            "_stop_own_on_create_interrupt",
        }
        uncovered_t = sorted(t_methods - set(_GATEWAY_TRANSPORT_OPS) - t_non_colab_local)
        if uncovered_t:
            violations.append(f"uncovered_transport_methods:{uncovered_t}")

    if public_api_src is not None:
        p_tree = ast.parse(public_api_src)
        p_methods: set[str] = set()
        for n in p_tree.body:
            if isinstance(n, ast.ClassDef) and n.name == "ColabPublicApiClient":
                p_methods = {m.name for m in n.body if isinstance(m, ast.FunctionDef)}
        p_non_colab_local = {
            "__init__",
            "keychain_read_count",
            "_get_http_session",
            "_get_quota_project",
            "_get_access_token",
            "ensure_credentials_loaded",
            "export_watchdog_stdin_payload",
            "get_secrets_best_effort",
            "_build_headers_and_secrets",
            "_request_json",
            "_verify_or_reject_assigned_runtime",
            "_reconcile_same_runtime_after_ambiguous_post",
        }
        uncovered_p = sorted(p_methods - set(_GATEWAY_PUBLIC_API_OPS) - p_non_colab_local)
        if uncovered_p:
            violations.append(f"uncovered_public_api_methods:{uncovered_p}")

    private_colab_methods = frozenset({
        "_cli",
        "_cli_ok",
        "_run_colab_new_isolated",
        "_stop_own_on_create_interrupt",
        "_request_json",
        "_verify_or_reject_assigned_runtime",
        "_reconcile_same_runtime_after_ambiguous_post",
    })
    allowed_boot_managed_calls = frozenset({
        ("R33ColabRunner._acquire_session_via_public_api", "create_runtime"),
        ("R33ColabRunner._acquire_session_with_d9_d5_guard", "create_session"),
    })
    allowed_teardown_guard_contexts = frozenset({
        "R33ColabRunner._stop_and_verify_public_api_gone",
        "R33ColabRunner._stop_and_verify_own_gone",
        "R33ColabRunner._stop_and_verify_own_gone._try_stop",
        "R33ColabRunner._poll_loop",
        "R33ColabRunner._run_locked",
    })
    allowed_raw_client_ctors = frozenset({
        "R33ColabRunner._get_public_api_client",
        "settle_closed_session",
    })
    allowed_settle_calls = frozenset({
        ("settle_closed_session", "eff_api_client", "list_runtimes"),
        ("settle_closed_session", "transport", "list_session_entries"),
        ("settle_closed_session", "transport", "query_usage"),
    })
    allowed_inner_attr_contexts = frozenset({
        "_ColabTransportGateway.__init__",
        "_ColabTransportGateway.__getattr__",
        "_ColabTransportGateway.__setattr__",
        "_ColabPublicApiGateway.__init__",
        "_ColabPublicApiGateway.__getattr__",
        "_ColabPublicApiGateway.__setattr__",
        "R33ColabRunner._exec_script_supports_post_connect_kwarg",
    })

    all_gateway_ops = set(_GATEWAY_TRANSPORT_OPS) | set(_GATEWAY_PUBLIC_API_OPS)
    tree = ast.parse(runner_src)

    class _AuditVisitor(ast.NodeVisitor):
        def __init__(self) -> None:
            self.scope: list[str] = []
            self.in_boot_managed: int = 0
            self.in_teardown: int = 0

        @property
        def ctx(self) -> str:
            return ".".join(self.scope)

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
            self.scope.append(node.name)
            self.generic_visit(node)
            self.scope.pop()

        def visit_With(self, node: ast.With) -> None:
            boot_inc = 0
            td_inc = 0
            for item in node.items:
                expr_s = ast.unparse(item.context_expr)
                if "_colab_boot_managed_guard" in expr_s:
                    boot_inc += 1
                if "_colab_teardown_guard" in expr_s:
                    td_inc += 1
            if td_inc and self.ctx not in allowed_teardown_guard_contexts:
                violations.append(f"L{node.lineno}:unexpected_teardown_guard_in:{self.ctx}")
            self.in_boot_managed += boot_inc
            self.in_teardown += td_inc
            self.generic_visit(node)
            self.in_boot_managed -= boot_inc
            self.in_teardown -= td_inc

        def visit_Attribute(self, node: ast.Attribute) -> None:
            if node.attr == "_inner" and self.ctx not in allowed_inner_attr_contexts:
                violations.append(f"L{node.lineno}:direct_inner_bypass:{self.ctx}:{ast.unparse(node)}")
            self.generic_visit(node)

        def visit_Call(self, node: ast.Call) -> None:
            if isinstance(node.func, ast.Attribute):
                attr = node.func.attr
                recv = ast.unparse(node.func.value)
                if attr in ("ColabPublicApiClient", "ColabTransport") and self.ctx not in allowed_raw_client_ctors:
                    violations.append(f"L{node.lineno}:unguarded_client_ctor:{self.ctx}:{recv}.{attr}")
                if attr in private_colab_methods:
                    violations.append(f"L{node.lineno}:direct_private_colab_call:{self.ctx}:{recv}.{attr}")
                if attr in ("run", "Popen") and recv == "subprocess" and self.ctx != "build_producer_code_tar":
                    violations.append(f"L{node.lineno}:unexpected_subprocess_call:{self.ctx}:{recv}.{attr}")
                if attr in all_gateway_ops:
                    if self.in_boot_managed > 0 and (self.ctx, attr) not in allowed_boot_managed_calls:
                        violations.append(
                            f"L{node.lineno}:disallowed_call_in_boot_managed_guard:{self.ctx}:{recv}.{attr}"
                        )
                    if self.in_teardown > 0 and self.ctx not in allowed_teardown_guard_contexts:
                        violations.append(
                            f"L{node.lineno}:disallowed_call_in_teardown_guard:{self.ctx}:{recv}.{attr}"
                        )
                    if (self.ctx, recv, attr) in allowed_settle_calls:
                        pass
                    elif attr in _GATEWAY_TRANSPORT_OPS:
                        if recv != "self.transport":
                            violations.append(
                                f"L{node.lineno}:non_gateway_transport_receiver:{self.ctx}:{recv}.{attr}"
                            )
                    elif attr in _GATEWAY_PUBLIC_API_OPS:
                        if recv not in ("client", "self._public_api_client"):
                            violations.append(
                                f"L{node.lineno}:non_gateway_public_api_receiver:{self.ctx}:{recv}.{attr}"
                            )
            elif isinstance(node.func, ast.Name):
                if node.func.id in ("ColabPublicApiClient", "ColabTransport") and self.ctx not in allowed_raw_client_ctors:
                    violations.append(f"L{node.lineno}:unguarded_client_ctor:{self.ctx}:{node.func.id}")
            self.generic_visit(node)

    _AuditVisitor().visit(tree)
    return violations


def test_1040_cr_r4_sa2_ast_guard_every_colab_call_routes_through_unified_gateway() -> None:
    """SA Ruling #2 (Card #1040 CR r4): Structural AST guard scanning `runner.py`.

    1. Real `runner.py`, `transport.py`, and `public_api.py` MUST have ZERO violations.
    2. Synthetic regression checks prove the guard turns RED if anyone adds:
       - a direct `ColabPublicApiClient().get_runtime(...)` call,
       - a `client.get_runtime(...)` or `client.list_runtimes(...)` inside `_colab_boot_managed_guard()`,
       - a `self.transport._inner.exec_script(...)` bypass, or
       - a direct `self.transport._cli_ok(...)` call.
    """
    runner_dir = Path(__file__).resolve().parents[1]
    runner_src = (runner_dir / "runner.py").read_text(encoding="utf-8")
    transport_src = (runner_dir / "transport.py").read_text(encoding="utf-8")
    public_api_src = (runner_dir / "public_api.py").read_text(encoding="utf-8")

    real_violations = _audit_runner_colab_call_sites_ast(
        runner_src,
        transport_src=transport_src,
        public_api_src=public_api_src,
    )
    assert real_violations == [], f"Colab call-site AST violations: {real_violations}"

    # Self-test: synthetic unguarded call MUST turn red!
    for bad_snippet, expected_tag in (
        (
            "class R33ColabRunner:\n"
            "    def _bad(self):\n"
            "        pub.ColabPublicApiClient().get_runtime('rt-1')\n",
            "unguarded_client_ctor",
        ),
        (
            "class R33ColabRunner:\n"
            "    def _acquire_session_via_public_api(self, client):\n"
            "        with self._colab_boot_managed_guard():\n"
            "            client.get_runtime('rt-1')\n",
            "disallowed_call_in_boot_managed_guard",
        ),
        (
            "class R33ColabRunner:\n"
            "    def _acquire_session_via_public_api(self, client):\n"
            "        with self._colab_boot_managed_guard():\n"
            "            client.list_runtimes()\n",
            "disallowed_call_in_boot_managed_guard",
        ),
        (
            "class R33ColabRunner:\n"
            "    def _bad(self):\n"
            "        self.transport._inner.exec_script('s', 'p', timeout=10)\n",
            "direct_inner_bypass",
        ),
        (
            "class R33ColabRunner:\n"
            "    def _bad(self):\n"
            "        self.transport._cli_ok('ls', ['ls'])\n",
            "direct_private_colab_call",
        ),
    ):
        found = _audit_runner_colab_call_sites_ast(bad_snippet)
        assert any(expected_tag in v for v in found), (
            f"AST guard failed to catch {expected_tag}: got {found}"
        )


def test_1040_cr_r4_mf1_post_boot_settle_403_breaks_immediately_single_block_and_single_alert(
    tmp_path: Path,
) -> None:
    """CR r4 Must-Fix 1 + SA Ruling #2 through REAL public API boot path:
    1. Boot returns 503 -> verify-runtime (`get_runtime`) returns 403 ->
       403 received EXACTLY 1 time, 0 extra polls / 0 list_runtimes after block, 1 defensive DELETE,
       1 `global_block`, 1 `boot_abuse_blocked` alert, `pending_session` preserved, watchdog armed.
    2. Boot -> progress poll (`get_operation`) returns 403 -> verify-runtime returns 403 ->
       verify-runtime receives 403 EXACTLY 1 time (stops immediately, 0 settle sleeps),
       1 defensive DELETE, 1 `global_block`, 1 alert, `pending_session` preserved, watchdog armed.
    3. Boot returns 503 -> verify normal (404 for 5m) -> final `list_runtimes` returns 403 ->
       post-settle `list_runtimes` called 1 time, 1 defensive DELETE, 1 `global_block`,
       EXACTLY 1 `boot_abuse_blocked` alert (NOT 2!), `pending_session` preserved, watchdog armed.
    4. Counterexample: Boot returns 503 -> verify-runtime returns 500 or 404 ->
       continues waiting full 5 minutes (300s), 0 `global_block`, 0 abuse alerts!
    """
    from scripts.r33_colab.runner.public_api_watchdog import WATCHDOG_STATE_FILENAME, load_watchdog_state

    # Case 1a: Boot 503 -> immediate verify-runtime (`get_runtime`) returns 403
    c1, api1, cfg1, items1, grant1, _tr1, r1 = _make_cr2_runner(tmp_path / "case1a_503_get403", with_venv_setup=False)
    api1.post_fail_http_status = 503
    api1.post_fail_http_message = "UNAVAILABLE transient capacity"
    api1.get_always_error = 403
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=http_403"):
        r1.run(auth_grant=grant1, stage_items=items1, session_name="sv-r4-mf1-c1a")
    assert len(api1.post_calls) == 1
    assert len(api1.get_calls) == 1  # Received 403 EXACTLY 1 time (0 extra calls after block!)
    assert api1.list_calls == 1  # Preflight ONLY -> 0 list_runtimes after block!
    assert sum(s for s in c1.sleeps if s == 10.0) == 0.0  # 0 settle sleeps after 403!
    assert len(api1.delete_calls) == 1  # Attempt 1 defensive shutdown
    assert _count_global_blocks(cfg1.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(r1) == 1
    st1 = json.loads((cfg1.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st1["pending_session"] is not None
    assert st1["vm_verification_status"] == "unconfirmed"
    wd1 = load_watchdog_state(cfg1.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd1["disarmed"] is False

    # Case 1b: Boot 503 -> create_runtime reconcile gets 404 -> runner's 5-min settle loop `get_runtime` returns 403!
    from scripts.r33_colab.runner.public_api import PublicApiHttpError

    c1b, api1b, cfg1b, items1b, grant1b, _tr1b, r1b = _make_cr2_runner(
        tmp_path / "case1b_503_settle_loop_get403", with_venv_setup=False
    )
    api1b.post_fail_http_status = 503
    api1b.post_fail_http_message = "UNAVAILABLE transient capacity"
    orig_get_1b = r1b._public_api_client.get_runtime
    settle_403_calls = {"n": 0}

    def _get_403_in_settle_loop(*a: Any, **k: Any) -> Any:
        # `create_runtime`'s internal reconcile passes `allow_404=True`; runner's 5-min settle loop passes `allow_404=False`!
        if k.get("allow_404") is False:
            settle_403_calls["n"] += 1
            raise PublicApiHttpError(
                f"public_api_http_403:GET /v1beta/runtimes/{a[0]}:Forbidden",
                status_code=403,
                http_method="GET",
            )
        return orig_get_1b(*a, **k)

    r1b._public_api_client.get_runtime = _get_403_in_settle_loop  # type: ignore[method-assign]
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=http_403"):
        r1b.run(auth_grant=grant1b, stage_items=items1b, session_name="sv-r4-mf1-c1b")
    assert len(api1b.post_calls) == 1
    assert settle_403_calls["n"] == 1  # Settle loop received 403 EXACTLY 1 time (NOT 31!)
    assert api1b.list_calls == 1  # Preflight ONLY -> 0 list_runtimes after block!
    assert sum(s for s in c1b.sleeps if s == 10.0) == 0.0  # Broke out immediately, 0 sleeps!
    assert len(api1b.delete_calls) == 1
    assert _count_global_blocks(cfg1b.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(r1b) == 1
    st1b = json.loads((cfg1b.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st1b["pending_session"] is not None
    assert st1b["vm_verification_status"] == "unconfirmed"
    wd1b = load_watchdog_state(cfg1b.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd1b["disarmed"] is False

    # Case 2: Boot -> progress poll (`get_operation`) 403 -> verify-runtime 403
    c2, api2, cfg2, items2, grant2, _tr2, r2 = _make_cr2_runner(tmp_path / "case2_op403_get403", with_venv_setup=False)
    api2.post_return_lro_name = "operations/op-r4-mf1-403"
    api2.get_operation_http_status = 403
    api2.get_always_error = 403
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=http_403"):
        r2.run(auth_grant=grant2, stage_items=items2, session_name="sv-r4-mf1-c2")
    assert len(api2.post_calls) == 1
    assert len(api2.get_calls) == 1  # Verify-runtime receives 403 EXACTLY 1 time!
    assert api2.list_calls == 1  # Preflight ONLY
    assert sum(s for s in c2.sleeps if s == 10.0) == 0.0  # Stops immediately!
    assert len(api2.delete_calls) == 1
    assert _count_global_blocks(cfg2.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(r2) == 1
    st2 = json.loads((cfg2.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st2["pending_session"] is not None
    assert st2["vm_verification_status"] == "unconfirmed"
    wd2 = load_watchdog_state(cfg2.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd2["disarmed"] is False

    # Case 3: Boot 503 -> verify normal (404 for 5m) -> final `list_runtimes` returns 403
    c3, api3, cfg3, items3, grant3, _tr3, r3 = _make_cr2_runner(tmp_path / "case3_503_list403", with_venv_setup=False)
    api3.post_fail_http_status = 503
    api3.post_fail_http_message = "UNAVAILABLE transient capacity"
    api3.list_fail_after_post = 403
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=http_403"):
        r3.run(auth_grant=grant3, stage_items=items3, session_name="sv-r4-mf1-c3")
    assert len(api3.post_calls) == 1
    assert sum(s for s in c3.sleeps if s == 10.0) >= 300.0
    assert api3.list_calls == 2  # 1 preflight + EXACTLY 1 post-settle list_runtimes call
    assert len(api3.delete_calls) == 1
    assert _count_global_blocks(cfg3.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(r3) == 1  # Strictly deduplicated (NOT 2!)
    st3 = json.loads((cfg3.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st3["pending_session"] is not None
    assert st3["vm_verification_status"] == "unconfirmed"
    wd3 = load_watchdog_state(cfg3.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd3["disarmed"] is False

    # Case 4 (Counterexamples): verify-runtime returns 500 or 404 -> continues waiting full 5 minutes!
    for err_label, get_err in (("500", 500), ("404", None)):
        c4, api4, cfg4, items4, grant4, _tr4, r4 = _make_cr2_runner(
            tmp_path / f"case4_counter_{err_label}", with_venv_setup=False
        )
        api4.post_fail_http_status = 503
        api4.post_fail_http_message = "UNAVAILABLE transient capacity"
        api4.list_fail_after_post = 500  # Stop after 1st attempt so test finishes in 1 boot
        if get_err is not None:
            api4.get_always_error = get_err
        with pytest.raises(UnconfirmedVmError):
            r4.run(auth_grant=grant4, stage_items=items4, session_name=f"sv-r4-mf1-c4-{err_label}")
        assert sum(s for s in c4.sleeps if s == 10.0) >= 300.0
        assert len(api4.get_calls) >= 30
        assert _count_global_blocks(cfg4.boot_attempts_ledger) == 0
        assert _count_abuse_alerts(r4) == 0


def test_1040_cr_r4_mf2_unpack_disconnect_waits_up_to_cli_timeout_s(tmp_path: Path) -> None:
    """CR r4 Must-Fix 2 + SA Ruling #3 (all fast deterministic via FakeClock):
    1. Lock active, completes after 20s -> succeeds, unpack sent ONLY 1 time, 0 premature VM shutdown!
    2. Lock active, completes after 90s -> succeeds, unpack sent ONLY 1 time, 0 premature VM shutdown!
    3. Lock active, NEVER completes -> waits full `cli_timeout_s` (600s), sent ONLY 1 time,
       then stops & shuts down VM (`StagingVerificationError`)!
    4. Lock active, status check (`list_remote`) disconnects 2 times mid-wait, then recovers &
       finishes -> succeeds, sent ONLY 1 time, 0 premature VM shutdown!
    5. Status check receives 403 mid-wait -> immediately stops with `BootAbuseBlockedError`,
       1 `global_block`, 1 `boot_abuse_blocked` alert!
    """
    from scripts.r33_colab.runner.runner import StagingVerificationError
    from scripts.r33_colab.runner.tests.test_card702_public_api_boot import _extract_py_assign
    from scripts.r33_colab.runner.transport import TransportError

    def _run_unpack_wait_scenario(
        tag: str,
        *,
        complete_after_s: float | None,
        disconnect_polls: set[int] = frozenset(),
        inject_403_on_poll: int | None = None,
    ) -> tuple[FakeClock, FakePublicApiState, RunnerConfig, Any, R33ColabRunner, dict[str, Any]]:
        clk, api_state, cfg, items, grant, tr, runner = _make_cr2_runner(
            tmp_path / tag, with_venv_setup=False
        )
        orig_exec = tr.exec_script
        orig_list_remote = tr.list_remote
        meta: dict[str, Any] = {
            "unpack_exec_calls": 0,
            "work_list_calls": 0,
            "disconnect_mono": None,
            "marker_bytes": None,
            "delete_calls_during_wait": 0,
        }

        def _exec_with_lock(
            sess: str,
            spath: Path,
            *,
            timeout: float,
            retry_within_post_connect_window: bool = False,
        ) -> tuple[int | None, bool, str, str]:
            if Path(spath).name == "prepare_vm.py":
                meta["unpack_exec_calls"] += 1
                src = Path(spath).read_text(encoding="utf-8")
                marker = {
                    "ok": True,
                    "code_tar_sha256": _extract_py_assign(src, "CODE_SHA"),
                    "shim_tar_sha256": _extract_py_assign(src, "SHIM_SHA"),
                    "inputs_tar_sha256": _extract_py_assign(src, "INPUTS_SHA"),
                }
                meta["marker_bytes"] = json.dumps(marker).encode("utf-8")
                meta["disconnect_mono"] = clk.monotonic()
                # Remote extract process holds `extract.lock` while running!
                tr.remote_fs[f"{tr.remote_root}/work/extract.lock"] = b'{"pid": 4242}'
                return 1, False, "", "requests.exceptions.ReadTimeout: Read timed out."
            return orig_exec(
                sess,
                spath,
                timeout=timeout,
                retry_within_post_connect_window=retry_within_post_connect_window,
            )

        def _list_remote_dynamic(sess: str, rdir: str) -> list[str]:
            if rdir.rstrip("/").endswith("/work") and meta["disconnect_mono"] is not None:
                meta["work_list_calls"] += 1
                poll_n = meta["work_list_calls"]
                meta["delete_calls_during_wait"] = max(
                    meta["delete_calls_during_wait"], len(api_state.delete_calls)
                )
                if inject_403_on_poll is not None and poll_n == inject_403_on_poll:
                    raise TransportError(_SAMPLE_COLAB_403_ERR)
                if poll_n in disconnect_polls:
                    raise TransportError("requests.exceptions.ReadTimeout: Read timed out.")
                elapsed = clk.monotonic() - float(meta["disconnect_mono"])
                if complete_after_s is not None and elapsed >= complete_after_s:
                    tr.remote_fs.pop(f"{tr.remote_root}/work/extract.lock", None)
                    tr.remote_fs[f"{tr.remote_root}/work/extract.done"] = meta["marker_bytes"]
                    return ["extract.done"]
                return ["extract.lock"]
            return orig_list_remote(sess, rdir)

        tr.exec_script = _exec_with_lock  # type: ignore[method-assign]
        tr.list_remote = _list_remote_dynamic  # type: ignore[method-assign]
        return clk, api_state, cfg, items, grant, tr, runner, meta

    # 1. Lock active, completes after 20s -> succeeds, sent ONLY 1 time, 0 premature VM shutdown!
    c1, api1, _cfg1, items1, grant1, _tr1, r1, m1 = _run_unpack_wait_scenario(
        "unpack_20s", complete_after_s=20.0
    )
    res1 = r1.run(auth_grant=grant1, stage_items=items1, session_name="sv-r4-mf2-20s")
    assert res1.status == "completed"
    assert m1["unpack_exec_calls"] == 1
    assert m1["delete_calls_during_wait"] == 0
    assert m1["work_list_calls"] >= 4  # Polled multiple times over 20s
    assert len(api1.post_calls) == 1

    # 2. Lock active, completes after 90s -> succeeds, sent ONLY 1 time, 0 premature VM shutdown!
    c2, api2, _cfg2, items2, grant2, _tr2, r2, m2 = _run_unpack_wait_scenario(
        "unpack_90s", complete_after_s=90.0
    )
    res2 = r2.run(auth_grant=grant2, stage_items=items2, session_name="sv-r4-mf2-90s")
    assert res2.status == "completed"
    assert m2["unpack_exec_calls"] == 1
    assert m2["delete_calls_during_wait"] == 0
    assert m2["work_list_calls"] >= 18  # Polled across full 90s (5s interval)
    assert len(api2.post_calls) == 1

    # 3. Lock active, NEVER completes -> waits full `cli_timeout_s` (600s), then stops & shuts down VM!
    c3, api3, _cfg3, items3, grant3, tr3, r3, m3 = _run_unpack_wait_scenario(
        "unpack_never_600s", complete_after_s=None
    )
    assert float(tr3.cli_timeout_s) == 600.0
    with pytest.raises(StagingVerificationError, match="vm_stage_unpack_wait_timeout"):
        r3.run(auth_grant=grant3, stage_items=items3, session_name="sv-r4-mf2-600s")
    assert m3["unpack_exec_calls"] == 1  # NEVER resent after 600s wait timeout!
    wait_elapsed_3 = c3.monotonic() - float(m3["disconnect_mono"])
    assert wait_elapsed_3 >= 600.0
    assert len(api3.delete_calls) == 1  # VM shut down cleanly after full 600s timeout!
    assert len(api3.runtimes) == 0

    # 4. Lock active, status check disconnects 2 times mid-wait, then recovers & finishes -> succeeds!
    c4, api4, _cfg4, items4, grant4, _tr4, r4, m4 = _run_unpack_wait_scenario(
        "unpack_2_disconnects", complete_after_s=25.0, disconnect_polls={2, 3}
    )
    res4 = r4.run(auth_grant=grant4, stage_items=items4, session_name="sv-r4-mf2-2disc")
    assert res4.status == "completed"
    assert m4["unpack_exec_calls"] == 1
    assert m4["delete_calls_during_wait"] == 0
    assert m4["work_list_calls"] >= 5

    # 5. Status check receives 403 mid-wait -> immediately stops with 1 global_block & 1 alert!
    c5, api5, cfg5, items5, grant5, _tr5, r5, m5 = _run_unpack_wait_scenario(
        "unpack_mid_wait_403", complete_after_s=90.0, inject_403_on_poll=2
    )
    with pytest.raises(BootAbuseBlockedError):
        r5.run(auth_grant=grant5, stage_items=items5, session_name="sv-r4-mf2-403")
    assert m5["unpack_exec_calls"] == 1
    assert m5["work_list_calls"] == 2  # Stopped IMMEDIATELY on poll 2 when 403 hit!
    assert _count_global_blocks(cfg5.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(r5) == 1
    assert len(api5.delete_calls) == 1
    assert len(api5.runtimes) == 0


@pytest.mark.parametrize("hang", [False, True])
def test_1040_cr_r5_unpack_never_started_missing_work_dir_resends_once(tmp_path: Path, hang: bool) -> None:
    """Real `colab ls` exits 1 when `/work` does not exist yet: unpack never started -> resend, no 600s wait."""
    clk, api_state, _cfg, items, grant, tr, runner = _make_cr2_runner(tmp_path, with_venv_setup=False)
    orig_exec, orig_cli = tr.exec_script, tr._cli
    sent = {"n": 0, "t": 0.0}

    def _exec(sess: str, spath: Path, **kw: Any) -> tuple[int | None, bool, str, str]:
        if Path(spath).name == "prepare_vm.py":
            sent["n"] += 1
            if sent["n"] == 1:
                sent["t"] = clk.monotonic()
                return (None, True, "", "") if hang else (1, False, "", "ReadTimeout: Read timed out.")
            assert clk.monotonic() - sent["t"] < 60.0
        return orig_exec(sess, spath, **kw)

    def _cli(cli_args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        _, sub, rest = tr._parse_argv_public_api_and_subcmd(cli_args)
        if sub == "ls" and not any(p.startswith(rest[2].rstrip("/") + "/") for p in tr.remote_fs):
            msg = f"[colab] Error: File or directory not found: {rest[2]}\n"
            return subprocess.CompletedProcess(cli_args, 1, msg, "SomeWarning: noise on stderr\n")
        return orig_cli(cli_args, timeout=timeout)

    tr.exec_script = _exec  # type: ignore[method-assign]
    tr._cli = _cli  # type: ignore[method-assign]
    assert runner.run(auth_grant=grant, stage_items=items, session_name="sv-r5-nostart").status == "completed"
    assert sent["n"] == 2
    assert len(api_state.post_calls) == 1


def test_1040_cr_r5_sa2_unpack_cli_connection_error_rc1_keeps_waiting_not_absent(
    tmp_path: Path,
) -> None:
    """CR r5 SA Ruling #2 counterexample: when `list_remote` fails at the CLI layer with
    `ConnectionError` and exit code `1` (NOT `file or directory not found`), it MUST continue
    waiting (NEVER treat as absent / NEVER resend `prepare_vm.py`!).
    """
    from scripts.r33_colab.runner.runner import StagingVerificationError
    from scripts.r33_colab.runner.tests.test_card702_public_api_boot import _extract_py_assign

    # Part A: Transient CLI ConnectionError rc=1 for first 3 polls -> keeps waiting (0 resends),
    # then recovers when extract.done appears and completes cleanly.
    clk_a, api_a, _cfg_a, items_a, grant_a, tr_a, r_a = _make_cr2_runner(
        tmp_path / "conn_err_recover", with_venv_setup=False
    )
    orig_exec_a, orig_cli_a = tr_a.exec_script, tr_a._cli
    st_a: dict[str, Any] = {"sent": 0, "ls_err_polls": 0, "marker": b"", "disc_t": None}

    def _exec_a(sess: str, spath: Path, **kw: Any) -> tuple[int | None, bool, str, str]:
        if Path(spath).name == "prepare_vm.py":
            st_a["sent"] += 1
            src = Path(spath).read_text(encoding="utf-8")
            st_a["marker"] = json.dumps(
                {
                    "ok": True,
                    "code_tar_sha256": _extract_py_assign(src, "CODE_SHA"),
                    "shim_tar_sha256": _extract_py_assign(src, "SHIM_SHA"),
                    "inputs_tar_sha256": _extract_py_assign(src, "INPUTS_SHA"),
                }
            ).encode("utf-8")
            st_a["disc_t"] = clk_a.monotonic()
            return 1, False, "", "ReadTimeout: Read timed out."
        return orig_exec_a(sess, spath, **kw)

    def _cli_a(cli_args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        _, sub, rest = tr_a._parse_argv_public_api_and_subcmd(cli_args)
        if sub == "ls" and rest[2].rstrip("/").endswith("/work") and st_a["disc_t"] is not None:
            st_a["ls_err_polls"] += 1
            if st_a["ls_err_polls"] <= 3:
                return subprocess.CompletedProcess(
                    cli_args, 1, "", "ConnectionError: Remote end closed connection without response\n"
                )
            tr_a.remote_fs[f"{tr_a.remote_root}/work/extract.done"] = st_a["marker"]
        return orig_cli_a(cli_args, timeout=timeout)

    tr_a.exec_script = _exec_a  # type: ignore[method-assign]
    tr_a._cli = _cli_a  # type: ignore[method-assign]
    res_a = r_a.run(auth_grant=grant_a, stage_items=items_a, session_name="sv-r5-sa2-conn-ok")
    assert res_a.status == "completed"
    assert st_a["sent"] == 1  # NEVER resent on CLI ConnectionError rc=1!
    assert st_a["ls_err_polls"] >= 4
    assert len(api_a.post_calls) == 1

    # Part B: Persistent CLI ConnectionError rc=1 -> waits full cli_timeout_s (600s), 0 resends!
    clk_b, api_b, _cfg_b, items_b, grant_b, tr_b, r_b = _make_cr2_runner(
        tmp_path / "conn_err_timeout", with_venv_setup=False
    )
    orig_exec_b, orig_cli_b = tr_b.exec_script, tr_b._cli
    st_b: dict[str, Any] = {"sent": 0, "ls_err_polls": 0, "disc_t": None}

    def _exec_b(sess: str, spath: Path, **kw: Any) -> tuple[int | None, bool, str, str]:
        if Path(spath).name == "prepare_vm.py":
            st_b["sent"] += 1
            st_b["disc_t"] = clk_b.monotonic()
            return None, True, "", ""
        return orig_exec_b(sess, spath, **kw)

    def _cli_b(cli_args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        _, sub, rest = tr_b._parse_argv_public_api_and_subcmd(cli_args)
        if sub == "ls" and rest[2].rstrip("/").endswith("/work") and st_b["disc_t"] is not None:
            st_b["ls_err_polls"] += 1
            return subprocess.CompletedProcess(
                cli_args, 1, "", "ConnectionError: Connection reset by peer\n"
            )
        return orig_cli_b(cli_args, timeout=timeout)

    tr_b.exec_script = _exec_b  # type: ignore[method-assign]
    tr_b._cli = _cli_b  # type: ignore[method-assign]
    with pytest.raises(StagingVerificationError, match="vm_stage_unpack_wait_timeout"):
        r_b.run(auth_grant=grant_b, stage_items=items_b, session_name="sv-r5-sa2-conn-to")
    assert st_b["sent"] == 1  # NEVER resent!
    assert st_b["ls_err_polls"] >= 10
    assert clk_b.monotonic() - float(st_b["disc_t"]) >= float(tr_b.cli_timeout_s)
    assert len(api_b.delete_calls) == 1
    assert len(api_b.runtimes) == 0


def test_1040_cr_r5_sa3_post_boot_generic_429_stops_immediately_without_global_block(
    tmp_path: Path,
) -> None:
    """CR r5 SA Ruling #3: Generic HTTP 429 WITHOUT block wording and WITHOUT `NO_RUNTIMES`
    during post-boot verification (`get_runtime` loop & final `list_runtimes`):
    1. Immediately stops polling on attempt 1 (0 settle sleeps, NOT 5 min / 32 polls).
    2. Attempts 1 defensive shutdown (`delete_runtime`), preserves `pending_session`, keeps
       watchdog armed, marks `unconfirmed_vm` (`未確認`).
    3. Does NOT write `global_block`, emits `public_api_http_429_rate_limit_stop` alert, and
       propagates `PublicApiRateLimitStopError` (as cause of `UnconfirmedVmError`, or directly
       when a found live VM is verified stopped).
    4. Counterexamples:
       - HTTP 429 WITH `NO_RUNTIMES` still retries normally -> `gpu_unavailable`, 0 `global_block`.
       - HTTP 429 WITH block wording during `get_runtime` loop OR final `list_runtimes` still
         triggers `global_block` (1 attempt, 1 `boot_abuse_blocked` alert, 0 rate-limit alerts).
    """
    from scripts.r33_colab.runner.public_api import PublicApiHttpError
    from scripts.r33_colab.runner.public_api_watchdog import WATCHDOG_STATE_FILENAME, load_watchdog_state

    # Case 1: Boot 503 -> create_runtime reconcile gets 404 -> runner's 5-min `get_runtime` loop
    # receives generic HTTP 429 (no NO_RUNTIMES, no block wording) -> stops on poll 1!
    c1, api1, cfg1, items1, grant1, _tr1, r1 = _make_cr2_runner(
        tmp_path / "c1_get_loop_generic_429", with_venv_setup=False
    )
    api1.post_fail_http_status = 503
    api1.post_fail_http_message = "UNAVAILABLE transient capacity"
    orig_get_1 = r1._public_api_client.get_runtime
    settle_429_calls = {"n": 0}

    def _get_generic_429_in_settle(*a: Any, **k: Any) -> Any:
        if k.get("allow_404") is False:
            settle_429_calls["n"] += 1
            raise PublicApiRateLimitStopError(
                f"STOP:public_api_http_429_rate_limit_no_retry:GET /v1beta/runtimes/{a[0]}:Too many requests",
                status_code=429,
                error_code="RESOURCE_EXHAUSTED",
                response_excerpt="Too many requests",
                http_method="GET",
            )
        return orig_get_1(*a, **k)

    r1._public_api_client.get_runtime = _get_generic_429_in_settle  # type: ignore[method-assign]
    with pytest.raises(UnconfirmedVmError) as exc1:
        r1.run(auth_grant=grant1, stage_items=items1, session_name="sv-r5-sa3-get429")
    assert isinstance(exc1.value.__cause__, PublicApiRateLimitStopError)
    assert len(api1.post_calls) == 1
    assert settle_429_calls["n"] == 1  # Stopped immediately on poll 1 (NOT 31!)
    assert api1.list_calls == 1  # Preflight ONLY -> 0 list_runtimes after generic 429!
    assert sum(s for s in c1.sleeps if s == 10.0) == 0.0  # 0 settle sleeps!
    assert len(api1.delete_calls) == 1  # 1 defensive shutdown attempt
    assert _count_global_blocks(cfg1.boot_attempts_ledger) == 0  # NO global_block!
    assert _count_abuse_alerts(r1) == 0
    assert len([a for a in r1.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 1
    st1 = json.loads((cfg1.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st1["pending_session"] is not None
    assert st1["vm_verification_status"] == "unconfirmed"
    wd1 = load_watchdog_state(cfg1.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd1["disarmed"] is False

    # Case 2: Boot 503 -> `get_runtime` 404 for 5 min -> final `list_runtimes` receives generic 429!
    c2, api2, cfg2, items2, grant2, _tr2, r2 = _make_cr2_runner(
        tmp_path / "c2_list_generic_429", with_venv_setup=False
    )
    api2.post_fail_http_status = 503
    api2.post_fail_http_message = "UNAVAILABLE transient capacity"
    api2.list_fail_after_post = 429
    with pytest.raises(UnconfirmedVmError) as exc2:
        r2.run(auth_grant=grant2, stage_items=items2, session_name="sv-r5-sa3-list429")
    assert isinstance(exc2.value.__cause__, PublicApiRateLimitStopError)
    assert len(api2.post_calls) == 1  # 0 capacity retries!
    assert api2.list_calls == 2  # 1 preflight + 1 final list_runtimes
    assert len(api2.delete_calls) == 1  # 1 defensive shutdown attempt
    assert _count_global_blocks(cfg2.boot_attempts_ledger) == 0  # NO global_block!
    assert _count_abuse_alerts(r2) == 0
    assert len([a for a in r2.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 1
    st2 = json.loads((cfg2.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st2["pending_session"] is not None
    assert st2["vm_verification_status"] == "unconfirmed"
    wd2 = load_watchdog_state(cfg2.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd2["disarmed"] is False

    # Case 3: Boot LRO `get_operation` returns generic 429 -> 1st `get_runtime` finds live VM ->
    # stops & verifies VM gone -> raises PublicApiRateLimitStopError directly, 0 global_block!
    c3, api3, cfg3, items3, grant3, _tr3, r3 = _make_cr2_runner(
        tmp_path / "c3_op429_found_vm_stopped", with_venv_setup=False
    )
    api3.post_return_lro_name = "operations/op-r5-sa3-429-live"
    api3.get_operation_http_status = 429
    with pytest.raises(PublicApiRateLimitStopError):
        r3.run(auth_grant=grant3, stage_items=items3, session_name="sv-r5-sa3-op429-live")
    assert len(api3.post_calls) == 1
    assert sum(s for s in c3.sleeps if s == 10.0) == 0.0
    assert len(api3.delete_calls) == 1
    assert not api3.runtimes
    assert _count_global_blocks(cfg3.boot_attempts_ledger) == 0
    assert _count_abuse_alerts(r3) == 0
    assert len([a for a in r3.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 1
    st3 = json.loads((cfg3.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st3["pending_session"] is None

    # Case 3b: Boot LRO `get_operation` returns generic 429 -> subsequent `get_runtime` returns 404 ->
    # stops after AT MOST 1 `get_runtime` lookup (0 settle sleeps, 0 global_block, 1 rate-limit alert)!
    c3b, api3b, cfg3b, items3b, grant3b, _tr3b, r3b = _make_cr2_runner(
        tmp_path / "c3b_op429_get404", with_venv_setup=False
    )
    api3b.post_return_lro_name = "operations/op-r5-sa3-429-404"
    api3b.get_operation_http_status = 429
    api3b.get_always_error = 404
    with pytest.raises(UnconfirmedVmError) as exc3b:
        r3b.run(auth_grant=grant3b, stage_items=items3b, session_name="sv-r5-sa3-op429-404")
    assert isinstance(exc3b.value.__cause__, PublicApiRateLimitStopError)
    assert len(api3b.post_calls) == 1
    assert len(api3b.get_calls) == 1  # AT MOST 1 get_runtime call (NOT 31!)
    assert sum(s for s in c3b.sleeps if s == 10.0) == 0.0  # 0 settle sleeps!
    assert len(api3b.delete_calls) == 1
    assert _count_global_blocks(cfg3b.boot_attempts_ledger) == 0
    assert _count_abuse_alerts(r3b) == 0
    assert len([a for a in r3b.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 1
    st3b = json.loads((cfg3b.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st3b["pending_session"] is not None
    assert st3b["vm_verification_status"] == "unconfirmed"
    wd3b = load_watchdog_state(cfg3b.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd3b["disarmed"] is False

    # Counterexample 1: HTTP 429 WITH `NO_RUNTIMES` (no block wording) still retries normally!
    _c4, api4, cfg4, items4, grant4, _tr4, r4 = _make_cr2_runner(
        tmp_path / "c4_counter_429_no_runtimes", with_venv_setup=False
    )
    api4.post_fail_http_status = 429
    api4.post_fail_http_message = "RESOURCE_EXHAUSTED: NO_RUNTIMES"
    res4 = r4.run(auth_grant=grant4, stage_items=items4, session_name="sv-r5-sa3-nort")
    assert res4.status == "gpu_unavailable"
    assert len(api4.post_calls) == 10  # Full 10-attempt capacity retry budget
    assert _count_global_blocks(cfg4.boot_attempts_ledger) == 0
    assert len([a for a in r4.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 0

    # Counterexample 2a: HTTP 429 WITH block wording in `get_runtime` verify loop -> writes global_block (1 attempt)!
    c5a, api5a, cfg5a, items5a, grant5a, _tr5a, r5a = _make_cr2_runner(
        tmp_path / "c5a_counter_get429_block", with_venv_setup=False
    )
    api5a.post_fail_http_status = 503
    api5a.post_fail_http_message = "UNAVAILABLE transient capacity"
    orig_get_5a = r5a._public_api_client.get_runtime
    blk_get_calls = {"n": 0}

    def _get_429_block_in_settle(*a: Any, **k: Any) -> Any:
        if k.get("allow_404") is False:
            blk_get_calls["n"] += 1
            raise PublicApiHttpError(
                f"public_api_http_429:GET /v1beta/runtimes/{a[0]}:account_suspended_rate_block",
                status_code=429,
                error_code="RESOURCE_EXHAUSTED",
                response_excerpt="account_suspended_rate_block",
                http_method="GET",
            )
        return orig_get_5a(*a, **k)

    r5a._public_api_client.get_runtime = _get_429_block_in_settle  # type: ignore[method-assign]
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal="):
        r5a.run(auth_grant=grant5a, stage_items=items5a, session_name="sv-r5-sa3-get429-blk")
    assert blk_get_calls["n"] == 1
    assert sum(s for s in c5a.sleeps if s == 10.0) == 0.0
    assert api5a.list_calls == 1
    assert _count_global_blocks(cfg5a.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(r5a) == 1
    assert len([a for a in r5a.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 0

    # Counterexample 2b: HTTP 429 WITH block wording in final `list_runtimes` -> writes global_block!
    _c5b, api5b, cfg5b, items5b, grant5b, _tr5b, r5b = _make_cr2_runner(
        tmp_path / "c5b_counter_list429_block", with_venv_setup=False
    )
    api5b.post_fail_http_status = 503
    api5b.post_fail_http_message = "UNAVAILABLE transient capacity"
    orig_list_5b = r5b._public_api_client.list_runtimes
    list_blk_calls = {"n": 0}

    def _list_429_block(*a: Any, **k: Any) -> Any:
        list_blk_calls["n"] += 1
        if list_blk_calls["n"] >= 2:
            raise PublicApiHttpError(
                "public_api_http_429:GET /v1beta/runtimes:account_suspended_rate_block",
                status_code=429,
                error_code="RESOURCE_EXHAUSTED",
                response_excerpt="account_suspended_rate_block",
                http_method="GET",
            )
        return orig_list_5b(*a, **k)

    r5b._public_api_client.list_runtimes = _list_429_block  # type: ignore[method-assign]
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal="):
        r5b.run(auth_grant=grant5b, stage_items=items5b, session_name="sv-r5-sa3-list429-blk")
    assert list_blk_calls["n"] == 2  # 1 preflight + 1 final list_runtimes
    assert _count_global_blocks(cfg5b.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(r5b) == 1
    assert len([a for a in r5b.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 0


def test_1040_cr_r5_sa4_s1_lro_get_operation_403_then_get_runtime_404_stops_after_at_most_1_get(
    tmp_path: Path,
) -> None:
    """CR r5 SA Ruling #4 Suggestion 1: When boot LRO `get_operation` returns 403 and subsequent
    `get_runtime` returns 404, `get_runtime` MUST be called AT MOST 1 time (then stop immediately,
    0 settle sleeps, NOT 31 polls over 5 minutes!).
    """
    from scripts.r33_colab.runner.public_api_watchdog import WATCHDOG_STATE_FILENAME, load_watchdog_state

    clk, api_state, cfg, items, grant, _tr, runner = _make_cr2_runner(
        tmp_path / "s1_op403_get404", with_venv_setup=False
    )
    api_state.post_return_lro_name = "operations/op-r5-s1-403"
    api_state.get_operation_http_status = 403
    api_state.get_always_error = 404

    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=http_403"):
        runner.run(auth_grant=grant, stage_items=items, session_name="sv-r5-s1-op403-get404")

    assert len(api_state.post_calls) == 1
    assert len(api_state.get_calls) == 1  # AT MOST 1 get_runtime call (NOT 31!)
    assert sum(s for s in clk.sleeps if s == 10.0) == 0.0  # Stopped immediately!
    assert api_state.list_calls == 1  # Preflight ONLY
    assert len(api_state.delete_calls) == 1  # 1 defensive shutdown attempt
    assert _count_global_blocks(cfg.boot_attempts_ledger) == 1
    assert _count_abuse_alerts(runner) == 1
    st = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st["pending_session"] is not None
    assert st["vm_verification_status"] == "unconfirmed"
    wd = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd["disarmed"] is False


def test_1040_cr_r5_sa4_s2_same_runner_instance_second_run_resets_abuse_alert_flag(
    tmp_path: Path,
) -> None:
    """CR r5 SA Ruling #4 Suggestion 2: When the SAME `R33ColabRunner` instance runs a second time
    and hits 403 again, `_boot_abuse_alert_emitted_this_run` MUST be reset at run start so it
    emits a fresh `boot_abuse_blocked` alert on the 2nd run too!
    """
    clk, api_state, cfg, items, grant1, _tr, runner = _make_cr2_runner(
        tmp_path / "s2_same_runner_two_runs", with_venv_setup=False
    )
    callback_abuse_alerts: list[Any] = []
    runner.on_alert = lambda ev: callback_abuse_alerts.append(ev) if ev.code == "boot_abuse_blocked" else None
    api_state.post_fail_http_status = 403
    api_state.post_fail_http_message = "Forbidden: account blocked"

    # Run 1 on runner -> hits 403 -> emits 1st `boot_abuse_blocked` alert & sets flag True.
    with pytest.raises(BootAbuseBlockedError):
        runner.run(auth_grant=grant1, stage_items=items, session_name="sv-r5-s2-run1")
    assert _count_abuse_alerts(runner) == 1
    assert len(callback_abuse_alerts) == 1
    assert callback_abuse_alerts[0].session_name == "sv-r5-s2-run1"
    assert runner._boot_abuse_alert_emitted_this_run is True
    assert _count_global_blocks(cfg.boot_attempts_ledger) == 1

    # Simulate human clearing global_block & waiting past cooldown, then reuse the SAME runner instance!
    Path(cfg.boot_attempts_ledger).write_text("", encoding="utf-8")
    clk.advance(3600.0)
    grant2 = replace(
        grant1,
        grant_id="grant-r5-s2-run2",
        authorized_at=clk.now().isoformat(),
    )

    # Run 2 on the SAME runner instance -> MUST reset `_boot_abuse_alert_emitted_this_run` and emit fresh alert #2!
    with pytest.raises(BootAbuseBlockedError):
        runner.run(auth_grant=grant2, stage_items=items, session_name="sv-r5-s2-run2")
    assert _count_abuse_alerts(runner) == 2
    assert len(callback_abuse_alerts) == 2
    assert callback_abuse_alerts[1].session_name == "sv-r5-s2-run2"
    assert callback_abuse_alerts[1] is not callback_abuse_alerts[0]
    assert _count_global_blocks(cfg.boot_attempts_ledger) == 1


def test_1040_cr_r4_sa4_post_vanish_settlement_boundary_and_prior_cu_no_double_add(
    tmp_path: Path,
) -> None:
    """CR r4 SA Ruling #4 boundary & prior-CU double-add tests:
    1. Post-vanish settlement (`session_lost`) deducts ONLY the current unclosed session's
       post-vanish overcount and NEVER reduces already-closed / prior sessions' recorded CU
       (nor already-closed prior months' CU).
    2. Prior CU double-add guard: when prior recorded CU is `48.5` and current session adds `1.5`,
       total recorded CU is EXACTLY `50.0` (NEVER `98.5` or `51.5`) across:
       - fresh unclosed reconciliation (balance drop 1.5),
       - already-persisted unclosed reconciliation (state=50.0, prior=48.5, zero balance drop <10m),
       - live `DualCuMeter` + `_book_session_cu_in_state`.
    """
    from scripts.r33_colab.runner.ledger import CuCheckResult, DualCuMeter, compute_wall_cu
    from scripts.r33_colab.runner.transport import ColabUsageSnapshot, TransportError

    # --- Part A1: Live `_poll_loop` post-vanish settlement deducts ONLY current-session overcount ---
    clk_a, api_a, cfg_a, items_a, grant_a, tr_a, r_a = _make_cr2_runner(
        tmp_path / "post_vanish_boundary", with_venv_setup=False
    )
    cfg_a = replace(cfg_a, status_error_session_check_threshold=3, poll_interval_seconds=600.0)
    r_a.config = cfg_a
    # Pre-seed closed prior sessions: 48.5 CU in 2027-01 and 120.0 CU in already-closed 2026-12!
    cfg_a.run_dir.mkdir(parents=True, exist_ok=True)
    prior_closed_cu = 48.5
    prior_closed_dec_cu = 120.0
    (cfg_a.run_dir / "session_state.json").write_text(
        json.dumps(
            {
                "cumulative_cu": prior_closed_cu,
                "monthly_cu": {"2026-12": prior_closed_dec_cu, "2027-01": prior_closed_cu},
                "active_session": None,
                "pending_session": None,
            }
        ),
        encoding="utf-8",
    )

    tr_a.status_poll_sequence = [
        {"state": "running", "completed_tasks": ["w01"], "outbox_files": []},
    ]
    poll_state = {"calls": 0, "peak_overcount_cu": 0.0}
    orig_dl = tr_a.download_file

    def _dl_then_vanish(sess: str, rpath: str, lpath: Path) -> Path:
        if rpath.endswith("/work/status.json"):
            poll_state["calls"] += 1
            if poll_state["calls"] == 1:
                # Poll 1: VM alive for 600s (10 min) -> books 48.5 + wall_cu(600s)
                clk_a.advance(600.0)
                return orig_dl(sess, rpath, lpath)
            # After poll 1, VM vanishes! Status polls fail across 3 error streaks (+1800s dead wall time!)
            api_a.runtimes.clear()
            clk_a.advance(600.0)
            st_now = json.loads((cfg_a.run_dir / "session_state.json").read_text(encoding="utf-8"))
            poll_state["peak_overcount_cu"] = max(
                poll_state["peak_overcount_cu"], float(st_now.get("cumulative_cu") or 0.0)
            )
            raise TransportError("requests.exceptions.ReadTimeout: Read timed out.")
        return orig_dl(sess, rpath, lpath)

    tr_a.download_file = _dl_then_vanish  # type: ignore[method-assign]
    res_a = r_a.run(auth_grant=grant_a, stage_items=items_a, session_name="sv-r4-sa4-vanish")
    assert res_a.status == "session_lost"
    st_after = json.loads((cfg_a.run_dir / "session_state.json").read_text(encoding="utf-8"))
    expected_alive_cu = round(prior_closed_cu + compute_wall_cu(600.0, gpu_type=cfg_a.gpu_type), 6)
    # `_poll_loop` itself briefly booked post-vanish overcount during error polls, then deducted ONLY
    # that current-session post-vanish overcount down to `expected_alive_cu`, NEVER below prior 48.5!
    assert poll_state["peak_overcount_cu"] > expected_alive_cu + 0.1
    assert st_after["cumulative_cu"] == pytest.approx(expected_alive_cu, abs=0.05)
    assert st_after["cumulative_cu"] >= prior_closed_cu
    assert st_after["monthly_cu"]["2027-01"] == pytest.approx(expected_alive_cu, abs=0.05)
    assert st_after["monthly_cu"]["2027-01"] >= prior_closed_cu
    # Prior closed month MUST remain completely untouched!
    assert st_after["monthly_cu"]["2026-12"] == pytest.approx(prior_closed_dec_cu, abs=1e-6)

    # --- Part A2: Hard boundary on `_book_session_cu_in_state(monotonic_floor=False)` ---
    # Even if a post-vanish check passes total < prior_run_cu, prior closed sessions' 48.5 is NEVER reduced!
    boundary_state: dict[str, Any] = {
        "cumulative_cu": 52.0,
        "monthly_cu": {"2026-12": 120.0, "2027-01": 52.0},
    }
    low_chk = CuCheckResult(
        wall_s=0.0,
        wall_cu=0.0,
        usage_delta_cu=0.0,
        session_effective_cu=0.0,
        cumulative_prior_cu=48.5,
        total_effective_cu=40.0,  # Hypothetical under-prior value must be clamped at prior 48.5!
        stage_cu_cap=600.0,
        exceeded=False,
        limiting_source="wall_clock",
        gpu_type="A100",
        rate_cu_per_hour=11.77,
    )
    booked_b = r_a._book_session_cu_in_state(
        boundary_state,
        prior_run_cu=48.5,
        prior_month_cu=48.5,
        session_month="2027-01",
        check_result=low_chk,
        monotonic_floor=False,
    )
    assert booked_b == pytest.approx(48.5, abs=1e-6)
    assert boundary_state["cumulative_cu"] == pytest.approx(48.5, abs=1e-6)
    assert boundary_state["monthly_cu"]["2027-01"] == pytest.approx(48.5, abs=1e-6)
    assert boundary_state["monthly_cu"]["2026-12"] == pytest.approx(120.0, abs=1e-6)

    # --- Part B: Prior CU double-add guard (prior 48.5 + current 1.5 == EXACTLY 50.0, NEVER 98.5!) ---
    repo, sha = _make_mini_git_repo(tmp_path / "repo_prior_cu")

    # B1: Fresh unclosed session reconcile: prior=48.5, state=48.5, balance drops 2000 -> 1998.5 (+1.5)
    cfg_b1, _ = _make_config_and_inputs(
        tmp_path / "b1_fresh", repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="A100"
    )
    clk_b1 = FakeClock(datetime(2027, 1, 16, 0, 0, 0, tzinfo=timezone.utc))
    started_b1 = clk_b1.now().isoformat()
    clk_b1.advance(600.0)  # 10 min A100 -> wall_cu ~ 1.9617, capped by balance drop 1.5 -> +1.5
    tr_b1 = FakeColabTransport(
        usage_seq=[ColabUsageSnapshot(remaining_cu=1998.5, active_assignments=0)], clock=clk_b1
    )
    r_b1 = R33ColabRunner(cfg_b1, tr_b1, sleep_fn=clk_b1.sleep, monotonic_fn=clk_b1.monotonic, now_fn=clk_b1.now)
    st_b1: dict[str, Any] = {"cumulative_cu": 48.5, "monthly_cu": {"2027-01": 48.5}}
    chk_b1 = r_b1._reconcile_unclosed_session_cu(
        state=st_b1,
        session_doc={
            "session_name": "sv-b1",
            "gpu_type": "A100",
            "started_at_iso": started_b1,
            "session_month": "2027-01",
            "prior_cumulative_cu": 48.5,
            "prior_month_cu": 48.5,
            "usage_start": {"remaining_cu": 2000.0, "used_cu": None},
        },
        stage_cu_cap=600.0,
        reason="test_prior_48_5_plus_1_5_fresh",
    )
    assert chk_b1.total_effective_cu == pytest.approx(50.0, abs=1e-6)
    assert st_b1["cumulative_cu"] == pytest.approx(50.0, abs=1e-6)
    assert st_b1["monthly_cu"]["2027-01"] == pytest.approx(50.0, abs=1e-6)

    # B2: Already-persisted unclosed session reconcile: prior=48.5, state=50.0 (+1.5 already booked),
    # 8 min wall, balance 2000 -> 2000 -> MUST stay EXACTLY 50.0 (NEVER 98.5, NEVER 51.5, NEVER 48.5!)
    cfg_b2, _ = _make_config_and_inputs(
        tmp_path / "b2_persisted", repo=repo, producer_sha=sha, stage="monthly_oof", gpu_type="A100"
    )
    clk_b2 = FakeClock(datetime(2027, 1, 16, 0, 0, 0, tzinfo=timezone.utc))
    started_b2 = clk_b2.now().isoformat()
    clk_b2.advance(480.0)
    tr_b2 = FakeColabTransport(
        usage_seq=[ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0)], clock=clk_b2
    )
    r_b2 = R33ColabRunner(cfg_b2, tr_b2, sleep_fn=clk_b2.sleep, monotonic_fn=clk_b2.monotonic, now_fn=clk_b2.now)
    st_b2: dict[str, Any] = {"cumulative_cu": 50.0, "monthly_cu": {"2027-01": 50.0}}
    chk_b2 = r_b2._reconcile_unclosed_session_cu(
        state=st_b2,
        session_doc={
            "session_name": "sv-b2",
            "gpu_type": "A100",
            "started_at_iso": started_b2,
            "session_month": "2027-01",
            "prior_cumulative_cu": 48.5,
            "prior_month_cu": 48.5,
            "usage_start": {"remaining_cu": 2000.0, "used_cu": None},
        },
        stage_cu_cap=600.0,
        reason="test_prior_48_5_plus_1_5_persisted",
    )
    assert chk_b2.total_effective_cu == pytest.approx(50.0, abs=1e-6)
    assert st_b2["cumulative_cu"] == pytest.approx(50.0, abs=1e-6)
    assert st_b2["monthly_cu"]["2027-01"] == pytest.approx(50.0, abs=1e-6)

    # B3: Live `DualCuMeter` + `_book_session_cu_in_state`: prior=48.5 + current=1.5 -> EXACTLY 50.0!
    meter = DualCuMeter(
        stage_cu_cap=600.0,
        cumulative_prior_cu=48.5,
        usage_start=ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=1),
        gpu_type="A100",
    )
    chk_b3 = meter.evaluate(
        wall_s=300.0,  # ~0.9808 CU < 1.5 usage delta -> session_effective_cu == 1.5
        current_usage=ColabUsageSnapshot(remaining_cu=1998.5, active_assignments=1),
    )
    assert chk_b3.session_effective_cu == pytest.approx(1.5, abs=1e-6)
    assert chk_b3.total_effective_cu == pytest.approx(50.0, abs=1e-6)
    st_b3: dict[str, Any] = {"cumulative_cu": 48.5, "monthly_cu": {"2027-01": 48.5}}
    booked_b3 = r_b2._book_session_cu_in_state(
        st_b3,
        prior_run_cu=48.5,
        prior_month_cu=48.5,
        session_month="2027-01",
        check_result=chk_b3,
        monotonic_floor=True,
    )
    assert booked_b3 == pytest.approx(50.0, abs=1e-6)
    assert st_b3["cumulative_cu"] == pytest.approx(50.0, abs=1e-6)
    assert st_b3["monthly_cu"]["2027-01"] == pytest.approx(50.0, abs=1e-6)
