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
import threading
import time
import types
from typing import Any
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
