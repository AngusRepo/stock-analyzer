"""Offline (0 CU) tests for Card #702 Official Colab Public API Boot (`SPEC.md` §2-§4).

Verifies every SPEC requirement using a realistic fake Colab Public API server/client AND
a faithful fake `google-colab-cli 0.8.1` simulator that reproduces real CLI behavior:
- Without `--public-api`: lists tunnel endpoint `gpu-l4-...`, mismatches API runtime name, and
  PRUNES the local `sessions.json` entry (`colab_cli/common.py:105-167`).
- With global `--public-api` BEFORE subcommand (`exec`, `upload`, `download`, `ls`, `sessions`):
  lists the API runtime name, matches `sessions.json`, and keeps it intact.
- `usage` stays `colab usage` without `--public-api`.
- Covers: 20-min token / 80-min job refresh, missing registration recovery + GET 404 vs 500/timeout,
  ambiguous POST timeout attaching to the same VM (total = 1), warmup 3x90s with 20s gap,
  detached-launch exec hang without double-launching (both Mac-side remote check + VM-side
  `launch_lock.json`), stage-unpack exec hang recovery, independent 3h watchdog surviving real
  `kill -9` + Mac sleep + Mac reboot (`launchd` zero-secret plist + startup sweep), `DELETE`
  verification failure retry & alert (never reports success), CU dual accounting (balance static
  uses wall clock, 15 CU single-run cap + 100 CU stage cap with 54.01 sibling), zero-secret leak
  audit across all logs/ledger/state/watchdog/plist/receipts, and unchanged legacy `cli` mode.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import math
import os
from pathlib import Path
import plistlib
import signal
import subprocess
import sys
import threading
import time
from typing import Any, Callable
import uuid

import pytest
import requests

from scripts.r33_colab.runner.cli import build_arg_parser, runner_config_from_args
from scripts.r33_colab.runner.ledger import DualCuMeter, compute_wall_cu
from scripts.r33_colab.runner.public_api import (
    ColabPublicApiClient,
    PUBLIC_API_ACCELERATOR_L4,
    PUBLIC_API_SHAPE_STANDARD,
    PUBLIC_API_VARIANT_L4,
    PublicApiAuthError,
    PublicApiHttpError,
    PublicApiRuntime,
    PublicApiRuntimeGoneError,
    is_session_registered_in_cli_store,
    load_quota_project_id,
    parse_expire_time_utc,
    redact_public_api_secrets,
    register_api_runtime_in_cli_store,
)
from scripts.r33_colab.runner.public_api_watchdog import (
    WATCHDOG_STATE_FILENAME,
    arm_watchdog_state,
    install_launchd_plist,
    load_watchdog_state,
    reconcile_expired_watchdogs_under_runs_root,
    run_watchdog_loop,
)
from scripts.r33_colab.runner.runner import (
    AuthGrant,
    R33ColabRunner,
    RunnerConfig,
    RunnerError,
    StageItem,
    UnconfirmedVmError,
    _render_detached_launcher_script,
    compute_canonical_request_sha256,
    compute_shim_tree_sha256,
)
from scripts.r33_colab.runner.transport import (
    ColabTransport,
    ColabUsageSnapshot,
    SessionCleanupError,
    TransportError,
    _is_transient_connect_or_timeout_error,
    detect_raw_cli_abuse_signal,
    sha256_bytes,
    sha256_file,
)


# ---------------------------------------------------------------------------
# Canary Secrets (SPEC §3.10: MUST NEVER appear in logs, ledger, state, plist)
# ---------------------------------------------------------------------------

CANARY_OAUTH_TOKEN = "ya29.CANARY_OAUTH_TOKEN_CARD702_SECRET_999"
CANARY_PROXY_TOKEN = "PROXY_CANARY_TOKEN_702_SECRET_888"
CANARY_QUOTA_PROJECT = "gcp-canary-proj-702-secret-777"
CANARY_ACCOUNT_EMAIL = "canary.operator.702@example.com"
CANARY_PROXY_URL = "https://canary-rt-702.colab.googleusercontent.com/proxy/secret-path"


class FakeClock:
    """Deterministic monotonic + wall-clock UTC time source for 0-CU 80-min/3-hr simulations."""

    def __init__(self, start_dt: datetime | None = None) -> None:
        self._dt = start_dt or datetime(2026, 12, 25, 14, 0, 0, tzinfo=timezone.utc)
        self._mono = 1000.0
        self.sleeps: list[float] = []

    def now(self) -> datetime:
        return self._dt

    def monotonic(self) -> float:
        return self._mono

    def epoch(self) -> float:
        return self._dt.timestamp()

    def advance(self, seconds: float) -> None:
        sec = float(seconds)
        nxt_mono = self._mono + sec
        if sec > 0.0 and nxt_mono <= self._mono:
            nxt_mono = math.nextafter(self._mono, math.inf)
        self._mono = nxt_mono
        self._dt = self._dt + timedelta(seconds=sec)

    def sleep(self, seconds: float) -> None:
        sec = float(seconds)
        self.sleeps.append(sec)
        self.advance(sec)


# ---------------------------------------------------------------------------
# Fake Colab Public API Server State + Faithful Fake `google-colab-cli 0.8.1`
# ---------------------------------------------------------------------------


class FakePublicApiState:
    """In-memory fake Colab Public API backend with injectable faults."""

    def __init__(
        self,
        clock: FakeClock,
        *,
        token_ttl_s: float = 1200.0,  # 20 minutes by default
        quota_project: str = CANARY_QUOTA_PROJECT,
        oauth_token: str = CANARY_OAUTH_TOKEN,
    ) -> None:
        self.clock = clock
        self.token_ttl_s = float(token_ttl_s)
        self.quota_project = quota_project
        self.oauth_token = oauth_token
        self.runtimes: dict[str, dict[str, Any]] = {}
        self.post_calls: list[dict[str, Any]] = []
        self.get_calls: list[str] = []
        self.list_calls: int = 0
        self.delete_calls: list[str] = []
        self.token_version: int = 0

        # Injectable fault hooks
        self.post_timeout_after_create: bool = False
        self.post_connection_error_after_create: bool = False
        self.post_fail_503_no_create: bool = False
        self.post_fail_http_status: int | None = None
        self.post_fail_http_message: str | None = None
        self.post_return_lro_name: str | None = None
        self.get_operation_http_status: int | None = None
        self.post_delayed_create_after_gets: int = 0  # F2: VM appears on Nth GET after POST timeout!
        self._pending_delayed_runtime_id: str | None = None
        self._delayed_get_counter: int = 0
        self.delete_ignore: bool = False
        self.get_error_queue: list[Exception | int] = []  # e.g. [500, requests.Timeout("..."), 404]
        self.get_always_error: Exception | int | None = None
        self.list_fail_after_post: Exception | int | None = None  # Card #996 SA Rule 1 test hook
        self.list_inject_runtimes_after_post: list[dict[str, Any]] | None = None
        self.assigned_accelerator: str | None = None
        self.usage_balance_cu: float = 2000.0
        self.usage_balance_static: bool = False
        self.usage_force_active_assignments: int | None = None
        self.usage_force_active_assignments_after_delete: int | None = None

    def _mint_runtime_record(self, runtime_id: str) -> dict[str, Any]:
        self.token_version += 1
        expire_dt = self.clock.now() + timedelta(seconds=self.token_ttl_s)
        return {
            "name": f"runtimes/{runtime_id}",
            "connectionInfo": {
                "endpoint": runtime_id,
                "url": f"{CANARY_PROXY_URL}/{runtime_id}",
                "token": f"{CANARY_PROXY_TOKEN}_v{self.token_version}",
                "expireTime": expire_dt.isoformat().replace("+00:00", "Z"),
            },
            "runtimeSpec": {
                "variant": PUBLIC_API_VARIANT_L4,
                "accelerator": self.assigned_accelerator or PUBLIC_API_ACCELERATOR_L4,
                "shape": PUBLIC_API_SHAPE_STANDARD,
            },
            "_tunnel_endpoint": f"gpu-l4-tunnel-{runtime_id[-6:]}",
        }

    def handle_request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        params: dict[str, str] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> requests.Response:
        # Verify auth headers & quota project header
        hdrs = {k.lower(): v for k, v in (headers or {}).items()}
        assert hdrs.get("authorization") == f"Bearer {self.oauth_token}"
        assert hdrs.get("x-goog-user-project") == self.quota_project

        path = url.split("/v1beta/", 1)[-1]
        resp = requests.Response()
        resp.url = url

        if method == "POST" and path == "runtimes":
            params = params or {}
            rt_id = str(params["runtimeId"])
            req_id = str(params["requestId"])
            spec = (json_body or {}).get("runtimeSpec") or {}
            self.post_calls.append({"runtimeId": rt_id, "requestId": req_id, "spec": dict(spec)})
            if self.post_fail_http_status is not None:
                code = int(self.post_fail_http_status)
                resp.status_code = code
                err_msg = self.post_fail_http_message or f"Injected HTTP {code} for {CANARY_ACCOUNT_EMAIL}"
                resp._content = json.dumps(
                    {
                        "error": {
                            "code": code,
                            "status": "RESOURCE_EXHAUSTED" if code == 429 else "ERROR",
                            "message": err_msg,
                        }
                    }
                ).encode("utf-8")
                return resp
            if self.post_fail_503_no_create:
                resp.status_code = 503
                resp._content = json.dumps(
                    {
                        "error": {
                            "code": 503,
                            "status": "UNAVAILABLE",
                            "message": f"No L4 capacity for {CANARY_ACCOUNT_EMAIL} in project {self.quota_project}",
                        }
                    }
                ).encode("utf-8")
                return resp

            if self.post_delayed_create_after_gets > 0:
                self._pending_delayed_runtime_id = rt_id
                self._delayed_get_counter = 0
                raise requests.Timeout(
                    f"Read timed out (delayed materialize) {CANARY_PROXY_URL}"
                )

            rec = self._mint_runtime_record(rt_id)
            self.runtimes[rt_id] = rec
            if self.post_return_lro_name is not None:
                resp.status_code = 200
                resp._content = json.dumps(
                    {"name": self.post_return_lro_name, "done": False}
                ).encode("utf-8")
                return resp
            if self.post_timeout_after_create:
                self.post_timeout_after_create = False
                raise requests.Timeout(
                    f"Read timed out calling {CANARY_PROXY_URL} for {CANARY_ACCOUNT_EMAIL}"
                )
            if self.post_connection_error_after_create:
                self.post_connection_error_after_create = False
                raise requests.ConnectionError("Connection reset by peer")
            resp.status_code = 200
            resp._content = json.dumps(rec).encode("utf-8")
            return resp

        if method == "GET" and path.startswith("operations/"):
            code = int(self.get_operation_http_status or 200)
            resp.status_code = code
            if code >= 400:
                resp._content = json.dumps(
                    {
                        "error": {
                            "code": code,
                            "status": "ERROR",
                            "message": f"Injected get_operation HTTP {code} for {CANARY_ACCOUNT_EMAIL}",
                        }
                    }
                ).encode("utf-8")
            else:
                resp._content = json.dumps({"name": path, "done": True}).encode("utf-8")
            return resp

        if method == "GET" and path == "runtimes":
            self.list_calls += 1
            if self.post_calls and self.list_fail_after_post is not None:
                err = self.list_fail_after_post
                if isinstance(err, Exception):
                    raise err
                code = int(err)
                resp.status_code = code
                resp._content = json.dumps(
                    {
                        "error": {
                            "code": code,
                            "status": "PERMISSION_DENIED" if code == 403 else "UNAVAILABLE",
                            "message": f"Injected list_runtimes HTTP {code} for {CANARY_ACCOUNT_EMAIL}",
                        }
                    }
                ).encode("utf-8")
                return resp
            resp.status_code = 200
            items = list(self.runtimes.values())
            if self.post_calls and self.list_inject_runtimes_after_post is not None:
                items = list(self.list_inject_runtimes_after_post)
            resp._content = json.dumps({"runtimes": items}).encode("utf-8")
            return resp

        if method == "GET" and path.startswith("runtimes/"):
            rt_id = path.removeprefix("runtimes/")
            self.get_calls.append(rt_id)
            if self.get_always_error is not None:
                fault = self.get_always_error
                if isinstance(fault, Exception):
                    raise fault
                resp.status_code = int(fault)
                resp._content = json.dumps(
                    {"error": {"code": int(fault), "status": "INTERNAL", "message": f"Always HTTP {fault}"}}
                ).encode("utf-8")
                return resp
            if self._pending_delayed_runtime_id == rt_id:
                self._delayed_get_counter += 1
                if self._delayed_get_counter >= self.post_delayed_create_after_gets:
                    self.runtimes[rt_id] = self._mint_runtime_record(rt_id)
                    self._pending_delayed_runtime_id = None
            if self.get_error_queue:
                fault = self.get_error_queue.pop(0)
                if isinstance(fault, Exception):
                    raise fault
                resp.status_code = int(fault)
                resp._content = json.dumps(
                    {
                        "error": {
                            "code": int(fault),
                            "status": "NOT_FOUND" if int(fault) == 404 else "INTERNAL",
                            "message": f"Injected HTTP {fault} for {CANARY_ACCOUNT_EMAIL}",
                        }
                    }
                ).encode("utf-8")
                return resp
            if rt_id not in self.runtimes:
                resp.status_code = 404
                resp._content = json.dumps(
                    {"error": {"code": 404, "status": "NOT_FOUND", "message": "Runtime not found"}}
                ).encode("utf-8")
                return resp
            # Mint fresh proxy token with new TTL on every GET (just like real Colab Public API!)
            refreshed = self._mint_runtime_record(rt_id)
            self.runtimes[rt_id] = refreshed
            resp.status_code = 200
            resp._content = json.dumps(refreshed).encode("utf-8")
            return resp

        if method == "DELETE" and path.startswith("runtimes/"):
            rt_id = path.removeprefix("runtimes/")
            self.delete_calls.append(rt_id)
            if not self.delete_ignore:
                self.runtimes.pop(rt_id, None)
            resp.status_code = 200
            resp._content = b"{}"
            return resp

        resp.status_code = 404
        resp._content = b"{}"
        return resp


class _FakeRequestsSession:
    def __init__(self, state: FakePublicApiState) -> None:
        self._state = state

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        params: dict[str, str] | None = None,
        json: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> requests.Response:
        return self._state.handle_request(method, url, headers=headers, params=params, json_body=json)


class FaithfulFakeColabCliTransport(ColabTransport):
    """Subclasses `ColabTransport` keeping ALL argv-building and hooks REAL, replacing only subprocess I/O.

    Faithfully mirrors `google-colab-cli 0.8.1` (`colab_cli/cli.py:58-95`, `common.py:105-167`):
    - Rejects `--public-api` placed AFTER subcommand (Click/Typer root option rule!).
    - WITHOUT `--public-api`: server list returns tunnel endpoints `gpu-l4-tunnel-...` -> does NOT
      match API `runtime_id` in `sessions.json` -> PRUNES `sessions.json` on `sessions` AND whenever
      `token_expires_at - now <= 5 min` on `exec`/`upload`/`download`/`ls`!
    - WITH `--public-api`: server list returns API `runtime_id` -> matches `sessions.json`, no prune!
    - `usage` stays `["usage"]` (no `--public-api`).
    - Records every single CLI argv invoked so tests can assert exact flag placement!
    """

    def __init__(
        self,
        *,
        api_state: FakePublicApiState,
        sessions_store_path: Path,
        clock: FakeClock,
        remote_root: str = "/content/r33_colab",
        default_shim_sha256: str = "s" * 64,
        default_producer_sha: str = "f" * 40,
        use_public_api: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            colab_bin="colab",
            monotonic_fn=clock.monotonic,
            sleep_fn=clock.sleep,
            use_public_api=use_public_api,
            **kwargs,
        )
        self.api_state = api_state
        self.sessions_store_path = Path(sessions_store_path)
        self.clock = clock
        self.remote_root = remote_root.rstrip("/")
        self.default_shim_sha256 = default_shim_sha256
        self.default_producer_sha = default_producer_sha

        self.recorded_argvs: list[list[str]] = []
        self.remote_fs: dict[str, bytes] = {}
        self.status_poll_sequence: list[dict[str, Any]] = []
        self.status_poll_idx: int = 0
        self.warmup_outcomes: list[tuple[int | None, bool, str, str]] = []
        self.unpack_hang_once_with_done_marker: bool = False
        self.launch_hang_once_after_remote_start: bool = False
        self.launch_exec_count: int = 0
        self.unpack_exec_count: int = 0
        self.warmup_exec_count: int = 0
        self.delete_local_registration_on_poll: int | None = None
        self._status_downloads_seen: int = 0

    def _load_local_store(self) -> dict[str, Any]:
        if not self.sessions_store_path.is_file():
            return {}
        return json.loads(self.sessions_store_path.read_text(encoding="utf-8"))

    def _save_local_store(self, data: dict[str, Any]) -> None:
        self.sessions_store_path.write_text(json.dumps(data, indent=2), encoding="utf-8")

    def _server_endpoints(self, *, public_api: bool) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        for rt_id, rec in self.api_state.runtimes.items():
            if public_api:
                out[rt_id] = rec
            else:
                out[rec["_tunnel_endpoint"]] = rec
        return out

    def _simulate_cli_get_session(self, session_name: str, *, public_api: bool) -> dict[str, Any] | None:
        """Exact mirror of `colab_cli/common.py:105-131` (`TOKEN_REFRESH_MARGIN = 5 min`)."""
        store = self._load_local_store()
        entry = store.get(session_name)
        if entry is None:
            return None
        exp_dt = parse_expire_time_utc(entry.get("token_expires_at"))
        near_expiry = (exp_dt is None) or ((exp_dt - self.clock.now()) <= timedelta(minutes=5))
        if near_expiry:
            by_ep = self._server_endpoints(public_api=public_api)
            ep = str(entry.get("endpoint") or "")
            if ep in by_ep:
                conn = by_ep[ep]["connectionInfo"]
                entry["token"] = conn["token"]
                entry["url"] = conn["url"]
                entry["token_expires_at"] = conn["expireTime"]
                store[session_name] = entry
                self._save_local_store(store)
            else:
                # Real CLI PRUNES local registration when endpoint mismatches!
                del store[session_name]
                self._save_local_store(store)
                return None
        # Also verify proxy token isn't already expired on server!
        exp_after = parse_expire_time_utc(entry.get("token_expires_at"))
        if exp_after is not None and exp_after <= self.clock.now():
            return None
        return entry

    def _simulate_cli_sync_sessions(self, *, public_api: bool) -> str:
        """Exact mirror of `colab_cli/common.py:133-167`."""
        store = self._load_local_store()
        by_ep = self._server_endpoints(public_api=public_api)
        pruned = 0
        for name, entry in list(store.items()):
            ep = str(entry.get("endpoint") or "")
            if ep not in by_ep:
                del store[name]
                pruned += 1
            else:
                conn = by_ep[ep]["connectionInfo"]
                entry["token"] = conn["token"]
                entry["url"] = conn["url"]
                entry["token_expires_at"] = conn["expireTime"]
                store[name] = entry
        if store or pruned:
            self._save_local_store(store)
        if not by_ep:
            return "[colab] No active sessions found on server.\n"
        name_by_ep = {str(v.get("endpoint") or ""): k for k, v in store.items()}
        lines: list[str] = []
        if pruned:
            lines.append(f"[colab] Pruned {pruned} stale local session(s).")
        for ep in by_ep:
            nm = name_by_ep.get(ep, "?")
            lines.append(f"[{nm}] {ep} | Hardware: L4 | Shape: Standard | Variant: GPU")
        return "\n".join(lines) + "\n"

    def _parse_argv_public_api_and_subcmd(self, cli_args: list[str]) -> tuple[bool, str, list[str]]:
        if cli_args and cli_args[0] == "--public-api":
            if len(cli_args) < 2:
                raise AssertionError("missing_subcommand_after_public_api")
            return True, cli_args[1], cli_args[2:]
        if "--public-api" in cli_args:
            # Real Typer/Click rejects `--public-api` after subcommand!
            return False, "__INVALID_FLAG_POSITION__", cli_args
        return False, cli_args[0], cli_args[1:]

    def _cli(
        self,
        cli_args: list[str],
        *,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        self.recorded_argvs.append(list(cli_args))
        pub_flag, subcmd, rest = self._parse_argv_public_api_and_subcmd(cli_args)
        if subcmd == "__INVALID_FLAG_POSITION__":
            return subprocess.CompletedProcess(
                ["colab", *cli_args],
                returncode=2,
                stdout="",
                stderr="Error: No such option: --public-api\n",
            )

        if subcmd == "usage":
            if (
                self.api_state.usage_force_active_assignments_after_delete is not None
                and len(self.api_state.delete_calls) > 0
            ):
                active = self.api_state.usage_force_active_assignments_after_delete
            elif self.api_state.usage_force_active_assignments is not None:
                active = self.api_state.usage_force_active_assignments
            else:
                active = len(self.api_state.runtimes)
            rate = 2.73 * active
            return subprocess.CompletedProcess(
                ["colab", *cli_args],
                returncode=0,
                stdout=(
                    f"Current balance: {self.api_state.usage_balance_cu:.2f} compute units\n"
                    f"Usage rate: {rate:.2f}/hr\n"
                    f"Active assignments: {active}\n"
                ),
                stderr="",
            )

        if subcmd == "sessions":
            out = self._simulate_cli_sync_sessions(public_api=pub_flag)
            return subprocess.CompletedProcess(["colab", *cli_args], returncode=0, stdout=out, stderr="")

        if subcmd == "upload":
            # upload -s <session> <local> <remote>
            sess, local_p, remote_p = rest[1], Path(rest[2]), rest[3]
            if self._simulate_cli_get_session(sess, public_api=pub_flag) is None:
                return subprocess.CompletedProcess(
                    ["colab", *cli_args], returncode=1, stdout=f"[colab] Session '{sess}' not found.\n", stderr=""
                )
            self.remote_fs[remote_p] = local_p.read_bytes()
            return subprocess.CompletedProcess(["colab", *cli_args], returncode=0, stdout="Uploaded\n", stderr="")

        if subcmd == "ls":
            # ls -s <session> <remote_dir>
            sess, remote_dir = rest[1], rest[2].rstrip("/")
            if self._simulate_cli_get_session(sess, public_api=pub_flag) is None:
                return subprocess.CompletedProcess(
                    ["colab", *cli_args], returncode=1, stdout=f"[colab] Session '{sess}' not found.\n", stderr=""
                )
            names = sorted(
                {
                    p[len(remote_dir) + 1 :].split("/", 1)[0]
                    for p in self.remote_fs
                    if p.startswith(remote_dir + "/")
                }
            )
            return subprocess.CompletedProcess(
                ["colab", *cli_args], returncode=0, stdout="\n".join(names) + ("\n" if names else ""), stderr=""
            )

        if subcmd == "download":
            # download -s <session> <remote> <local>
            sess, remote_p, local_p = rest[1], rest[2], Path(rest[3])
            if (
                remote_p.endswith("/work/status.json")
                and self.delete_local_registration_on_poll is not None
                and self._status_downloads_seen == self.delete_local_registration_on_poll
            ):
                # Simulate external deletion of local registration mid-run!
                store = self._load_local_store()
                store.pop(sess, None)
                self._save_local_store(store)
                self.delete_local_registration_on_poll = None

            if self._simulate_cli_get_session(sess, public_api=pub_flag) is None:
                return subprocess.CompletedProcess(
                    ["colab", *cli_args], returncode=1, stdout=f"[colab] Session '{sess}' not found.\n", stderr=""
                )

            if remote_p.endswith("/work/status.json"):
                self._status_downloads_seen += 1
                if self.status_poll_sequence:
                    idx = min(self.status_poll_idx, len(self.status_poll_sequence) - 1)
                    doc = dict(self.status_poll_sequence[idx])
                    self.status_poll_idx += 1
                    local_p.write_text(json.dumps(doc), encoding="utf-8")
                    return subprocess.CompletedProcess(["colab", *cli_args], returncode=0, stdout="", stderr="")
            if remote_p.endswith("/work/execution_receipt.json") and remote_p not in self.remote_fs:
                receipt = {
                    "schema_version": "r33-colab-shim-execution-receipt-v1",
                    "shim_tree_sha256": self.default_shim_sha256,
                    "producer_source_sha": self.default_producer_sha,
                }
                local_p.write_text(json.dumps(receipt), encoding="utf-8")
                return subprocess.CompletedProcess(["colab", *cli_args], returncode=0, stdout="", stderr="")
            if remote_p not in self.remote_fs:
                return subprocess.CompletedProcess(
                    ["colab", *cli_args], returncode=1, stdout="", stderr=f"File or directory not found: {remote_p}\n"
                )
            local_p.write_bytes(self.remote_fs[remote_p])
            return subprocess.CompletedProcess(["colab", *cli_args], returncode=0, stdout="", stderr="")

        raise AssertionError(f"unexpected_cli_subcommand:{cli_args}")

    def exec_script(
        self,
        session_name: str,
        script_path: Path,
        *,
        timeout: float,
        retry_within_post_connect_window: bool = False,
    ) -> tuple[int | None, bool, str, str]:
        self._run_before_cli_hook("exec")
        cli_args = [*self._public_api_prefix(), "exec", "-s", session_name, "--timeout", "0", "-f", str(script_path)]

        def _exec_once() -> tuple[int | None, bool, str, str]:
            self.recorded_argvs.append(list(cli_args))
            pub_flag, subcmd, _ = self._parse_argv_public_api_and_subcmd(cli_args)
            if subcmd == "__INVALID_FLAG_POSITION__":
                return 2, False, "", "Error: No such option: --public-api\n"
            if self._simulate_cli_get_session(session_name, public_api=pub_flag) is None:
                return 1, False, f"[colab] Session '{session_name}' not found.\n", ""

            name = Path(script_path).name
            if name == "public_api_warmup_nvidia_smi.py":
                self.warmup_exec_count += 1
                if self.warmup_outcomes:
                    rc, timed_out, out, err = self.warmup_outcomes.pop(0)
                    if timed_out:
                        self.clock.advance(timeout)
                    return rc, timed_out, out, err
                return 0, False, json.dumps({"ok": True, "gpu_name": "NVIDIA L4"}) + "\n", ""

            if name == "prepare_vm.py":
                self.unpack_exec_count += 1
                src = Path(script_path).read_text(encoding="utf-8")
                # Extract expected SHAs from script to populate realistic stage_unpack_done.json
                code_sha = _extract_py_assign(src, "CODE_SHA")
                shim_sha = _extract_py_assign(src, "SHIM_SHA")
                inputs_sha = _extract_py_assign(src, "INPUTS_SHA")
                marker = {
                    "ok": True,
                    "code_tar_sha256": code_sha,
                    "shim_tar_sha256": shim_sha,
                    "inputs_tar_sha256": inputs_sha,
                }
                self.remote_fs[f"{self.remote_root}/work/stage_unpack_done.json"] = json.dumps(marker).encode("utf-8")
                if self.unpack_hang_once_with_done_marker:
                    self.unpack_hang_once_with_done_marker = False
                    self.clock.advance(90.0)
                    return None, True, "", ""
                return 0, False, json.dumps({"ok": True, "shim_files": 4, "resume_files": 0}) + "\n", ""

            if name == "setup_venv_launch.py":
                self.remote_fs[f"{self.remote_root}/work/setup_venv_status.json"] = json.dumps(
                    {"state": "completed", "rc": 0, "ok": True, "pid": 9001}
                ).encode("utf-8")
                return 0, False, json.dumps({"ok": True, "pid": 9001}) + "\n", ""

            if name == "run_probe.py":
                return 0, False, json.dumps({"ok": True}) + "\n", ""

            if name.startswith("launch_"):
                self.launch_exec_count += 1
                run_key = name.removeprefix("launch_").removesuffix(".py")
                lock_doc = {"run_key": run_key, "launched_at_epoch": self.clock.epoch()}
                self.remote_fs[f"{self.remote_root}/work/launch_lock.json"] = json.dumps(lock_doc).encode("utf-8")
                if self.launch_hang_once_after_remote_start:
                    self.launch_hang_once_after_remote_start = False
                    self.clock.advance(90.0)
                    return None, True, "", ""
                return 0, False, json.dumps({"ok": True, "run_key": run_key, "supervisor_pid": 4242}) + "\n", ""

            if name == "keepalive.py":
                return 0, False, "r33_keepalive_ok\n", ""

            return 0, False, json.dumps({"ok": True}) + "\n", ""

        max_attempts = max(1, int(self.post_connect_max_retries)) if retry_within_post_connect_window else 1
        rc: int | None = None
        timed_out = False
        out = ""
        err = ""
        for attempt in range(1, max_attempts + 1):
            attempt_started_mono = float(self.monotonic_fn())
            rc, timed_out, out, err = _exec_once()
            if not timed_out and rc == 0:
                return rc, timed_out, out, err
            combined = f"{err}\n{out}"
            if detect_raw_cli_abuse_signal(combined) is not None:
                return rc, timed_out, out, err
            if (
                not timed_out
                and rc is not None
                and rc != 0
                and self.on_session_not_found_hook is not None
                and f"Session '{session_name}' not found" in combined
            ):
                if self.on_session_not_found_hook("exec", session_name):
                    rc, timed_out, out, err = _exec_once()
                    if not timed_out and rc == 0:
                        return rc, timed_out, out, err
                    combined = f"{err}\n{out}"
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
        return rc, timed_out, out, err


def _extract_py_assign(src: str, var_name: str) -> str:
    prefix = f"{var_name} = "
    for line in src.splitlines():
        if line.startswith(prefix):
            return str(eval(line[len(prefix) :]))
    return ""


# ---------------------------------------------------------------------------
# Mini Repo + Config Fixture Helpers
# ---------------------------------------------------------------------------


def _build_fixture(
    tmp_path: Path,
    *,
    boot_backend: str = "public_api",
    stage: str = "shadow_a",
    run_key: str = "r33-202612-s3c4-r3",
    max_runtime_s: int = 3 * 3600,
    session_cu_cap: float = 15.0,
    poll_interval_seconds: float = 300.0,
    stop_max_attempts: int = 3,
    sibling_runs_roots: tuple[Path, ...] = (),
    watchdog_enabled: bool = False,
) -> tuple[RunnerConfig, list[StageItem], AuthGrant, Path, str, str]:
    image_id = "im-TzzLE4tqxokGP5VGtiiDC8"
    repo = tmp_path / "mini_repo"
    (repo / "ml-service").mkdir(parents=True, exist_ok=True)
    (repo / "ml-service" / "modal_app.py").write_text(
        f'import modal\ndependency_image = modal.Image.from_id("{image_id}")\n',
        encoding="utf-8",
    )
    lock_dir = repo / "scripts" / "r33_colab" / "env" / "lock"
    lock_dir.mkdir(parents=True, exist_ok=True)
    default_lock_file = lock_dir / "modal_lock.txt"
    default_lock_file.write_text("# card1040 test lock\nnumpy==1.26.4\n", encoding="utf-8")
    default_lock_sha = sha256_file(default_lock_file)
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.email", "ci-bot@local.invalid"], cwd=repo, check=True)
    subprocess.run(["git", "config", "user.name", "CI"], cwd=repo, check=True)
    subprocess.run(["git", "add", "."], cwd=repo, check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=repo, check=True)
    producer_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()

    r33_root = tmp_path / "frozen_r33_colab"
    shim_dir = r33_root / "shim"
    env_dir = r33_root / "env"
    shim_dir.mkdir(parents=True, exist_ok=True)
    env_dir.mkdir(parents=True, exist_ok=True)
    (r33_root / "__init__.py").write_text("", encoding="utf-8")
    (shim_dir / "__init__.py").write_text("V = 1\n", encoding="utf-8")
    (shim_dir / "run_job.py").write_text("def main(): return 0\n", encoding="utf-8")
    (env_dir / "__init__.py").write_text("", encoding="utf-8")
    (env_dir / "probe.py").write_text("def main(): return 0\n", encoding="utf-8")
    shim_sha = compute_shim_tree_sha256(shim_dir)

    lock_receipt = tmp_path / "modal_lock.receipt.json"
    lock_receipt.write_text(json.dumps({"image_id": image_id}), encoding="utf-8")

    cohort_id = "r33-2026-12"
    inputs_dir = tmp_path / "inputs"
    inputs_dir.mkdir(parents=True, exist_ok=True)
    prep_file = inputs_dir / "prep.bin"
    prep_file.write_bytes(b"prep-bytes")
    manifest_file = inputs_dir / "manifest.json"
    manifest_file.write_text(
        json.dumps({"gcs_bucket": "unit-test-bucket", "source_gcs_uri": "gs://unit-test-bucket/prep.bin"}),
        encoding="utf-8",
    )
    req_unsigned = {
        "cohort_id": cohort_id,
        "run_key": run_key,
        "run_mode": "full_fit",
        "producer_source_sha": producer_sha,
        "prep_prefix": "universal",
        "source_gcs_bucket": "unit-test-bucket",
    }
    req_sha = compute_canonical_request_sha256(req_unsigned)
    req_file = inputs_dir / "request.json"
    req_file.write_text(json.dumps({**req_unsigned, "request_sha256": req_sha}), encoding="utf-8")

    stage_items = [
        StageItem(
            rel_path=f"walk_forward/oof_cohorts/{cohort_id}/full_fit_request.json",
            local_path=req_file,
            sha256=sha256_file(req_file),
            category="config",
        ),
        StageItem(
            rel_path="universal/prep/manifest.json",
            local_path=manifest_file,
            sha256=sha256_file(manifest_file),
            category="prep",
        ),
        StageItem(
            rel_path="walk_forward/prep_universal_batch.bin",
            local_path=prep_file,
            sha256=sha256_file(prep_file),
            category="prep",
        ),
    ]
    sessions_store = tmp_path / "colab_cli_config" / "sessions.json"
    cfg = RunnerConfig(
        run_key=run_key,
        cohort_id=cohort_id,
        run_mode="full_fit",
        stage=stage,
        producer_source_sha=producer_sha,
        request_sha256=req_sha,
        lock_sha256=default_lock_sha,
        shim_sha256=shim_sha,
        lock_receipt_path=lock_receipt,
        repo_root=repo,
        runs_root=tmp_path / "runs",
        shim_source_root=r33_root,
        gcs_bucket_name="unit-test-bucket",
        poll_interval_seconds=poll_interval_seconds,
        stop_max_attempts=stop_max_attempts,
        stop_retry_backoff_s=(0.0, 0.0, 0.0),
        sibling_runs_roots=sibling_runs_roots,
        boot_backend=boot_backend,  # type: ignore[arg-type]
        public_api_max_runtime_s=max_runtime_s,
        public_api_session_cu_cap=session_cu_cap,
        public_api_sessions_store_path=sessions_store,
        public_api_watchdog_enabled=watchdog_enabled,
        public_api_watchdog_launchd=False,
        gpu_type="L4",
    )
    grant = AuthGrant(
        grant_id=f"grant-{uuid.uuid4().hex[:8]}",
        run_key=run_key,
        request_sha256=req_sha,
        authorized_by="wei",
        authorized_at="2026-12-25T13:00:00+00:00",
    )
    return cfg, stage_items, grant, sessions_store, shim_sha, producer_sha


def _make_api_client(api_state: FakePublicApiState, clock: FakeClock) -> ColabPublicApiClient:
    return ColabPublicApiClient(
        api_base="https://colaboratory.googleapis.com",
        token_provider=lambda: api_state.oauth_token,
        quota_project_provider=lambda: api_state.quota_project,
        session=_FakeRequestsSession(api_state),  # type: ignore[arg-type]
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
    )


def _scan_dir_for_secrets(root: Path, *, exclude_paths: set[Path] = frozenset()) -> list[str]:
    """Scan every file under `root` for ANY SPEC §3.10 canary secret."""
    canaries = (
        CANARY_OAUTH_TOKEN,
        CANARY_PROXY_TOKEN,
        CANARY_QUOTA_PROJECT,
        CANARY_ACCOUNT_EMAIL,
        CANARY_PROXY_URL,
    )
    leaks: list[str] = []
    for p in sorted(root.rglob("*")):
        if not p.is_file() or p.resolve() in exclude_paths:
            continue
        try:
            text = p.read_text(encoding="utf-8", errors="ignore")
        except Exception:
            continue
        for c in canaries:
            if c in text:
                leaks.append(f"{p}:{c}")
    return leaks


# ---------------------------------------------------------------------------
# 1. Fake CLI Dual-List & `--public-api` Contract (SPEC §3.3 & §4)
# ---------------------------------------------------------------------------


def test_fake_cli_prunes_without_public_api_and_passes_with_public_api(tmp_path: Path) -> None:
    """SPEC §4: Without `--public-api`, CLI sees `gpu-l4-...` and prunes `sessions.json`; with it, passes!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=1200.0)
    client = _make_api_client(api_state, clock)
    sessions_store = tmp_path / "sessions.json"

    rt, _ = client.create_runtime(request_id="req-1", runtime_id="sv-r33-test-1")
    register_api_runtime_in_cli_store(rt, session_name="sv-s3c4", sessions_store_path=sessions_store)
    assert is_session_registered_in_cli_store("sv-s3c4", expected_endpoint="sv-r33-test-1", sessions_store_path=sessions_store)
    # File permission must be 0o600 (SPEC §3.2)
    assert (sessions_store.stat().st_mode & 0o777) == 0o600

    # With `--public-api`: sessions & exec work and keep local registration intact!
    t_pub = FaithfulFakeColabCliTransport(
        api_state=api_state, sessions_store_path=sessions_store, clock=clock, use_public_api=True
    )
    entries_pub = t_pub.list_session_entries()
    assert [e.identifier for e in entries_pub] == ["sv-s3c4"]
    assert entries_pub[0].endpoint == "sv-r33-test-1"
    assert t_pub.recorded_argvs[-1] == ["--public-api", "sessions"]
    assert is_session_registered_in_cli_store("sv-s3c4", expected_endpoint="sv-r33-test-1", sessions_store_path=sessions_store)

    # WITHOUT `--public-api`: fake CLI mirrors real 0.8.1 -> lists `gpu-l4-tunnel-...` & PRUNES sessions.json!
    t_legacy = FaithfulFakeColabCliTransport(
        api_state=api_state, sessions_store_path=sessions_store, clock=clock, use_public_api=False
    )
    entries_legacy = t_legacy.list_session_entries()
    assert entries_legacy[0].is_unnamed_orphan is True
    assert entries_legacy[0].endpoint.startswith("gpu-l4-tunnel-")  # type: ignore[union-attr]
    # Local registration was WIPED!
    assert not is_session_registered_in_cli_store("sv-s3c4", sessions_store_path=sessions_store)


def test_public_api_flag_applied_to_all_session_cmds_and_not_usage(tmp_path: Path) -> None:
    """SPEC §3.3: `exec`, `upload`, `download`, `ls`, `sessions` all carry `--public-api` BEFORE subcommand; `usage` stays unchanged."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=1200.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
        use_public_api=True,
    )
    out_bytes = b"model-payload"
    out_rel = "models/lgbm_full_fit.pkl"
    transport.remote_fs[f"{cfg.remote_root}/outbox/{out_rel}"] = out_bytes
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["lgbm"], "outbox_files": [{"path": out_rel, "sha256": sha256_bytes(out_bytes)}]}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-s3c4-r3")
    assert res.status == "completed"
    assert res.session_stopped is True
    assert res.sessions_verified_empty is True

    # Also exercise `list_remote` and `list_sessions`
    assert any(argv[:2] == ["--public-api", "upload"] for argv in transport.recorded_argvs)
    assert any(argv[:2] == ["--public-api", "exec"] for argv in transport.recorded_argvs)
    assert any(argv[:2] == ["--public-api", "download"] for argv in transport.recorded_argvs)
    usage_argvs = [argv for argv in transport.recorded_argvs if "usage" in argv]
    assert usage_argvs and all(argv == ["usage"] for argv in usage_argvs)
    # ZERO calls to legacy `colab stop` or `colab new`!
    assert not any("stop" in argv or "new" in argv for argv in transport.recorded_argvs)
    # API DELETE was used!
    assert len(api_state.delete_calls) == 1
    # Local registration was cleanly removed AFTER 3-way verification!
    assert not is_session_registered_in_cli_store("sv-s3c4-r3", sessions_store_path=sessions_store)


# ---------------------------------------------------------------------------
# 2. 20-Min Token Expiry over 80-Min Job (SPEC §3.5 & §4)
# ---------------------------------------------------------------------------


def test_20min_token_80min_job_runs_uninterrupted_with_proactive_refresh(tmp_path: Path) -> None:
    """SPEC §3.5 & §4: Token TTL = 20 min, job runs 80 min (16 x 5-min polls) -> zero interruptions."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=20 * 60.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path,
        poll_interval_seconds=300.0,  # 5 minutes per poll
    )
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    out_bytes = b"trained-model-9"
    out_rel = "models/catboost_full_fit.cbm"
    transport.remote_fs[f"{cfg.remote_root}/outbox/{out_rel}"] = out_bytes
    # 16 polls * 5 min = 80 minutes before completion!
    transport.status_poll_sequence = [
        {"state": "running", "completed_tasks": [f"step_{i}"], "outbox_files": []}
        for i in range(16)
    ] + [
        {
            "state": "completed",
            "completed_tasks": [f"step_{i}" for i in range(16)],
            "outbox_files": [{"path": out_rel, "sha256": sha256_bytes(out_bytes)}],
        }
    ]

    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-80m-run")
    assert res.status == "completed"
    assert runner._public_api_token_refresh_count >= 6  # ~7-8 refreshes over 80 min at T-10m

    # Verify ledger logged each refresh with timestamps and expire times, and ZERO secret leakage!
    ledger_lines = [
        json.loads(line)
        for line in (cfg.run_dir / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    refresh_events = [e for e in ledger_lines if e.get("event") == "public_api_token_refreshed"]
    assert len(refresh_events) >= 6
    for ev in refresh_events:
        assert ev.get("refreshed_at_utc")
        assert ev.get("new_expire_time")
        assert "token" not in ev
        assert "proxy_url" not in ev
    assert _scan_dir_for_secrets(cfg.run_dir) == []


# ---------------------------------------------------------------------------
# 3. Missing Local Registration + GET 404 vs GET 500/Timeout (SPEC §3.4 & §4)
# ---------------------------------------------------------------------------


def test_deleted_registration_mid_run_reregisters_and_continues(tmp_path: Path) -> None:
    """SPEC §3.4 & §4: Local registration deleted mid-run -> GET confirms alive -> re-register & continue!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.delete_local_registration_on_poll = 1  # wipe sessions.json on poll 2!
    transport.status_poll_sequence = [
        {"state": "running", "completed_tasks": ["m1"], "outbox_files": []},
        {"state": "running", "completed_tasks": ["m2"], "outbox_files": []},
        {"state": "completed", "completed_tasks": ["m1", "m2"], "outbox_files": []},
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-rereg")
    assert res.status == "completed"

    ledger_lines = [
        json.loads(line)
        for line in (cfg.run_dir / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    rereg_events = [e for e in ledger_lines if e.get("event") == "public_api_session_reregistered"]
    assert len(rereg_events) >= 1


def test_get_404_marks_vm_gone_while_get_500_and_timeout_do_not(tmp_path: Path) -> None:
    """SPEC §3.4 & §4: GET 404 -> VM gone (`session_lost`); GET 500 or timeout -> transient, NOT gone!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    client = _make_api_client(api_state, clock)
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    # Create one runtime & register
    rt, _ = client.create_runtime(request_id="req-liveness", runtime_id="sv-r33-live1")
    runner._public_api_runtime_id = rt.endpoint
    runner._public_api_session_name = "sv-live"
    runner._apply_public_api_runtime_registration(rt, session_name="sv-live")

    # 1) GET returns HTTP 500 -> MUST be transient_error, NOT confirmed_gone!
    api_state.get_error_queue.append(500)
    res_500 = runner._verify_session_missing_or_alive("sv-live", public_api_runtime_id=rt.endpoint)
    assert res_500.status == "transient_error"

    # 2) GET raises requests.Timeout -> MUST be transient_error, NOT confirmed_gone!
    api_state.get_error_queue.append(requests.Timeout("network timeout"))
    res_to = runner._verify_session_missing_or_alive("sv-live", public_api_runtime_id=rt.endpoint)
    assert res_to.status == "transient_error"

    # 3) Delete local registration while server runtime is alive -> GET 200 re-registers -> alive!
    sessions_store.write_text("{}", encoding="utf-8")
    res_alive = runner._verify_session_missing_or_alive("sv-live", public_api_runtime_id=rt.endpoint)
    assert res_alive.status == "alive"
    assert is_session_registered_in_cli_store("sv-live", expected_endpoint=rt.endpoint, sessions_store_path=sessions_store)

    # 4) GET returns explicit HTTP 404 -> confirmed_gone!
    api_state.get_error_queue.append(404)
    res_404 = runner._verify_session_missing_or_alive("sv-live", public_api_runtime_id=rt.endpoint)
    assert res_404.status == "confirmed_gone"


# ---------------------------------------------------------------------------
# 4. Boot Request Timeout -> Attach Same VM (Total = 1) (SPEC §3.1 & §4)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fault_kind", ["timeout", "connection_error"])
def test_boot_post_ambiguous_error_attaches_same_vm_total_one(tmp_path: Path, fault_kind: str) -> None:
    """SPEC §3.1 & §4: Boot POST times out / drops after server created VM -> GET attaches same VM, total=1!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    if fault_kind == "timeout":
        api_state.post_timeout_after_create = True
    else:
        api_state.post_connection_error_after_create = True

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-timeout-recover")
    assert res.status == "completed"
    # Strictly ONE POST call (never opened a second VM!) and fixed L4 standard spec!
    assert len(api_state.post_calls) == 1
    assert api_state.post_calls[0]["spec"] == {
        "variant": PUBLIC_API_VARIANT_L4,
        "accelerator": PUBLIC_API_ACCELERATOR_L4,
        "shape": PUBLIC_API_SHAPE_STANDARD,
    }
    # GET was called for the exact same runtimeId!
    booted_rt_id = api_state.post_calls[0]["runtimeId"]
    assert booted_rt_id in api_state.get_calls
    assert api_state.delete_calls == [booted_rt_id]
    # Ledger recorded recovery via GET
    ledger_events = [
        json.loads(l)["event"]
        for l in (cfg.run_dir / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines()
        if l.strip()
    ]
    assert "public_api_boot_recovered_via_get" in ledger_events


# ---------------------------------------------------------------------------
# 5. Warmup 3x90s (20s gap) & Exec Hang Without Double-Launch (SPEC §3.6 & §4)
# ---------------------------------------------------------------------------


def test_warmup_3x_failure_deletes_vm_and_never_opens_second(tmp_path: Path) -> None:
    """SPEC §3.6: 3 warmup hangs (90s each, 20s gap) -> DELETE VM, stop, report; total VMs == 1."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.warmup_outcomes = [
        (None, True, "", ""),
        (None, True, "", ""),
        (None, True, "", ""),
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(RunnerError, match="public_api_warmup_failed_after_3_attempts"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-warmup-fail")

    assert transport.warmup_exec_count == 3
    assert clock.sleeps.count(20.0) == 2  # 20s gap between attempt 1->2 and 2->3
    assert len(api_state.post_calls) == 1  # NEVER opened a second VM
    assert len(api_state.delete_calls) == 1  # Shut down cleanly via API DELETE
    assert not api_state.runtimes
    assert len(runner._public_api_exec_hangs) == 3
    assert all(h["step"] == "warmup_nvidia_smi" and h["hang_duration_s"] >= 90.0 for h in runner._public_api_exec_hangs)
    assert all(h["token_remaining_minutes"] is not None for h in runner._public_api_exec_hangs)


def test_detached_launch_hang_when_remote_already_started_does_not_resend(tmp_path: Path) -> None:
    """SPEC §3.6 & §4: Training launch hangs, remote already started -> DO NOT resend (launch_exec_count == 1)!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.unpack_hang_once_with_done_marker = True
    transport.launch_hang_once_after_remote_start = True
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-launch-hang")
    assert res.status == "completed"
    # Unpack and detached training launch were EACH executed strictly ONCE (never resent)!
    assert transport.unpack_exec_count == 1
    assert transport.launch_exec_count == 1

    steps = {h["step"]: h for h in runner._public_api_exec_hangs}
    assert "stage_unpack" in steps and steps["stage_unpack"]["recovered_without_resend"] is True
    assert "detached_launch" in steps and steps["detached_launch"]["recovered_without_resend"] is True
    assert steps["detached_launch"]["token_remaining_minutes"] is not None


def test_vm_side_detached_launcher_launch_lock_prevents_double_start(tmp_path: Path) -> None:
    """SPEC §3.6 belt-and-suspenders: executing `_render_detached_launcher_script` twice spawns only ONE job."""
    remote_root = tmp_path / "vm_root"
    (remote_root / "code").mkdir(parents=True, exist_ok=True)
    counter_file = tmp_path / "spawn_count.txt"
    fake_job = tmp_path / "fake_job.py"
    fake_job.write_text(
        f"from pathlib import Path\np = Path({str(counter_file)!r})\n"
        "with p.open('a') as fh: fh.write('1\\n')\n",
        encoding="utf-8",
    )
    launcher_src = _render_detached_launcher_script(
        remote_root=str(remote_root),
        run_key="r33-single-launch-test",
        cohort_id="r33-2026-12",
        run_mode="full_fit",
        producer_source_sha="f" * 40,
        max_vm_wall_s=60,
        entrypoint=[sys.executable, str(fake_job)],
    )
    launcher_py = tmp_path / "launcher.py"
    launcher_py.write_text(launcher_src, encoding="utf-8")

    p1 = subprocess.run([sys.executable, str(launcher_py)], capture_output=True, text=True, check=True)
    p2 = subprocess.run([sys.executable, str(launcher_py)], capture_output=True, text=True, check=True)
    # Wait briefly for detached supervisor to finish tiny fake_job
    for _ in range(40):
        if counter_file.is_file():
            break
        time.sleep(0.05)
    time.sleep(0.2)

    assert "already_launched" in p2.stdout
    assert counter_file.read_text(encoding="utf-8").splitlines() == ["1"]


# ---------------------------------------------------------------------------
# 6. Independent 3-Hour Watchdog Survives `kill -9` + Sleep + Reboot (SPEC §3.8 & §4)
# ---------------------------------------------------------------------------


def test_independent_watchdog_deletes_vm_after_runner_kill_9(tmp_path: Path) -> None:
    """SPEC §3.8 & §4: Real subprocess runner gets `kill -9`; independent watchdog still calls DELETE on time!"""
    runtime_id = "sv-r33-kill9wd01"
    state_lock = threading.Lock()
    server_state: dict[str, Any] = {
        "runtimes": {
            runtime_id: {
                "name": f"runtimes/{runtime_id}",
                "connectionInfo": {
                    "endpoint": runtime_id,
                    "url": CANARY_PROXY_URL,
                    "token": CANARY_PROXY_TOKEN,
                    "expireTime": (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
                },
                "runtimeSpec": {
                    "variant": PUBLIC_API_VARIANT_L4,
                    "accelerator": PUBLIC_API_ACCELERATOR_L4,
                    "shape": PUBLIC_API_SHAPE_STANDARD,
                },
            }
        },
        "delete_calls": [],
    }

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            with state_lock:
                if self.path == "/v1beta/runtimes":
                    body = json.dumps({"runtimes": list(server_state["runtimes"].values())}).encode("utf-8")
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                if self.path == f"/v1beta/runtimes/{runtime_id}":
                    if runtime_id in server_state["runtimes"]:
                        body = json.dumps(server_state["runtimes"][runtime_id]).encode("utf-8")
                        self.send_response(200)
                    else:
                        body = json.dumps({"error": {"code": 404, "status": "NOT_FOUND"}}).encode("utf-8")
                        self.send_response(404)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
            self.send_response(404)
            self.end_headers()

        def do_DELETE(self) -> None:
            with state_lock:
                if self.path == f"/v1beta/runtimes/{runtime_id}":
                    server_state["delete_calls"].append(runtime_id)
                    server_state["runtimes"].pop(runtime_id, None)
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(b"{}")
                    return
            self.send_response(404)
            self.end_headers()

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    port = httpd.server_address[1]
    srv_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    srv_thread.start()

    try:
        run_dir = tmp_path / "runs" / "kill9-run"
        run_dir.mkdir(parents=True, exist_ok=True)
        sessions_store = tmp_path / "sessions.json"
        register_api_runtime_in_cli_store(
            PublicApiRuntime(
                name=f"runtimes/{runtime_id}",
                endpoint=runtime_id,
                proxy_url=CANARY_PROXY_URL,
                proxy_token=CANARY_PROXY_TOKEN,
                expire_time=(datetime.now(timezone.utc) + timedelta(hours=1)).isoformat(),
                variant=PUBLIC_API_VARIANT_L4,
                accelerator=PUBLIC_API_ACCELERATOR_L4,
                shape=PUBLIC_API_SHAPE_STANDARD,
            ),
            session_name="sv-kill9",
            sessions_store_path=sessions_store,
        )

        # Pass credentials directly via `#942` r2.1 `stdin=PIPE` handoff (`oauth_credentials_json` +
        # `quota_project`) so child watchdog NEVER touches real macOS Keychain or `/usr/bin/security`!
        fake_home = tmp_path / "fake_home"
        fake_home.mkdir(parents=True, exist_ok=True)
        wd_ledger = tmp_path / "kill9_boot_attempts.jsonl"
        wd_ledger.write_text("", encoding="utf-8")
        fake_tok_json = json.dumps(
            {
                "token": CANARY_OAUTH_TOKEN,
                "refresh_token": "fake-refresh",
                "token_uri": "https://oauth2.googleapis.com/token",
                "client_id": "fake-client",
                "client_secret": "fake-secret",
                "expiry": (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        )

        repo_root = Path(__file__).resolve().parents[4]
        child_script = tmp_path / "simulated_runner.py"
        child_script.write_text(
            "import sys, time\n"
            "from datetime import datetime, timezone\n"
            "from pathlib import Path\n"
            "from scripts.r33_colab.runner.public_api_watchdog import arm_watchdog_state, spawn_detached_watchdog\n"
            f"st = arm_watchdog_state(run_dir=Path({str(run_dir)!r}), run_key='kill9-run', session_name='sv-kill9', "
            f"runtime_id={runtime_id!r}, boot_requested_at_utc=datetime.now(timezone.utc), "
            f"boot_attempts_ledger=Path({str(wd_ledger)!r}), max_runtime_s=1.8, "
            f"api_base='http://127.0.0.1:{port}', sessions_store_path=Path({str(sessions_store)!r}))\n"
            f"pid = spawn_detached_watchdog(st, python_executable=sys.executable, repo_root=Path({str(repo_root)!r}), "
            f"poll_interval_s=0.1, enable_launchd=False, "
            f"oauth_credentials_json={fake_tok_json!r}, quota_project={CANARY_QUOTA_PROJECT!r})\n"
            "print(f'ARMED:{pid}', flush=True)\n"
            "time.sleep(60)\n",
            encoding="utf-8",
        )
        fake_bin = tmp_path / "_fake_osascript_bin_kill9"
        fake_bin.mkdir(parents=True, exist_ok=True)
        (fake_bin / "osascript").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        (fake_bin / "osascript").chmod(0o755)
        env = {
            **os.environ,
            "HOME": str(fake_home),
            "PATH": f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '')}",
            "PYTHONPATH": str(repo_root),
            "COLAB_PUBLIC_API_QUOTA_PROJECT": CANARY_QUOTA_PROJECT,
        }
        runner_proc = subprocess.Popen(
            [sys.executable, str(child_script)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
        )
        assert runner_proc.stdout is not None
        armed_line = runner_proc.stdout.readline().strip()
        assert armed_line.startswith("ARMED:"), f"runner failed: {runner_proc.stderr.read() if runner_proc.stderr else ''}"

        # Hard kill -9 the runner process immediately!
        os.kill(runner_proc.pid, signal.SIGKILL)
        runner_proc.wait(timeout=5)
        assert runner_proc.returncode == -signal.SIGKILL

        # Wait up to 8s for independent watchdog to hit deadline and DELETE the runtime!
        deadline_wait = time.monotonic() + 8.0
        while time.monotonic() < deadline_wait:
            with state_lock:
                if runtime_id in server_state["delete_calls"] and runtime_id not in server_state["runtimes"]:
                    break
            time.sleep(0.1)

        with state_lock:
            assert server_state["delete_calls"] == [runtime_id]
            assert runtime_id not in server_state["runtimes"]

        # Wait briefly for watchdog state file update & sessions.json cleanup
        for _ in range(30):
            wd_doc = load_watchdog_state(run_dir / WATCHDOG_STATE_FILENAME)
            if wd_doc.get("status") == "triggered_deleted":
                break
            time.sleep(0.1)
        wd_doc = load_watchdog_state(run_dir / WATCHDOG_STATE_FILENAME)
        assert wd_doc.get("status") == "triggered_deleted"
        assert wd_doc.get("delete_verified") is True
        assert not is_session_registered_in_cli_store("sv-kill9", sessions_store_path=sessions_store)
        # Zero secrets in watchdog state, log, or ledger!
        assert _scan_dir_for_secrets(run_dir) == []
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_watchdog_mac_sleep_and_reboot_recovery_with_zero_secret_plist(tmp_path: Path) -> None:
    """SPEC §3.8 & §3.10: Wall-clock jump (Mac sleep) & LaunchAgent plist + startup sweep (Mac reboot) delete VM with ZERO secrets in plist."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    client = _make_api_client(api_state, clock)
    rt, _ = client.create_runtime(request_id="req-sleep", runtime_id="sv-r33-sleep01")
    run_dir = tmp_path / "runs" / "sleep-run"
    sessions_store = tmp_path / "sessions.json"
    register_api_runtime_in_cli_store(rt, session_name="sv-sleep", sessions_store_path=sessions_store)

    wd_ledger = tmp_path / "sleep_boot_attempts.jsonl"
    wd_ledger.write_text("", encoding="utf-8")
    st_path = arm_watchdog_state(
        run_dir=run_dir,
        run_key="sleep-run",
        session_name="sv-sleep",
        runtime_id=rt.endpoint,
        boot_requested_at_utc=clock.now(),
        boot_attempts_ledger=wd_ledger,
        max_runtime_s=3 * 3600,
        sessions_store_path=sessions_store,
    )
    launchd_dir = tmp_path / "LaunchAgents"
    label, plist_path = install_launchd_plist(
        st_path,
        run_key="sleep-run",
        runtime_id=rt.endpoint,
        launchd_dir=launchd_dir,
        load_with_launchctl=False,
    )
    plist_data = plistlib.loads(plist_path.read_bytes())
    assert plist_data["Label"] == label
    assert plist_data["RunAtLoad"] is True
    assert "--reconcile-once" in plist_data["ProgramArguments"][-1]
    # Zero secrets stored in plist or watchdog state!
    assert _scan_dir_for_secrets(launchd_dir) == []
    assert _scan_dir_for_secrets(run_dir) == []

    # Simulate Mac sleeping for 4 hours (wall-clock jumps past 3h deadline)!
    clock.advance(4 * 3600)
    res = run_watchdog_loop(
        st_path,
        reconcile_once=True,
        api_client=client,
        time_fn=clock.epoch,
        sleep_fn=clock.sleep,
        notify_fn=lambda *_: False,
    )
    assert res["action"] == "force_deleted"
    assert res["verified"] is True
    assert rt.endpoint in api_state.delete_calls
    assert not api_state.runtimes

    # Also test startup sweep (`reconcile_expired_watchdogs_under_runs_root`) after reboot
    rt2, _ = client.create_runtime(request_id="req-reboot", runtime_id="sv-r33-reboot1")
    arm_watchdog_state(
        run_dir=tmp_path / "runs" / "reboot-run",
        run_key="reboot-run",
        session_name="sv-reboot",
        runtime_id=rt2.endpoint,
        boot_requested_at_utc=clock.now() - timedelta(hours=4),
        boot_attempts_ledger=wd_ledger,
        max_runtime_s=3 * 3600,
        sessions_store_path=sessions_store,
    )
    swept = reconcile_expired_watchdogs_under_runs_root(
        tmp_path / "runs",
        api_client=client,
        time_fn=clock.epoch,
        sleep_fn=clock.sleep,
        notify_fn=lambda *_: False,
    )
    assert len(swept) == 1 and swept[0]["verified"] is True
    assert rt2.endpoint in api_state.delete_calls


# ---------------------------------------------------------------------------
# 7. DELETE Verification Failure -> Retry, Alert, NEVER Report Success (SPEC §3.7 & §4)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("fail_mode", ["vm_still_alive", "usage_assignments_nonzero"])
def test_delete_verification_failure_retries_alerts_and_fails_closed(tmp_path: Path, fail_mode: str) -> None:
    """SPEC §3.7 & §4: If VM still exists or `Active assignments != 0` after DELETE, retry, alert, keep registration, NEVER succeed!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    if fail_mode == "vm_still_alive":
        api_state.delete_ignore = True
    else:
        api_state.usage_force_active_assignments_after_delete = 1

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path, stop_max_attempts=3
    )
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(SessionCleanupError):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-del-fail")

    # Retried all 3 attempts!
    assert len(api_state.delete_calls) == 3
    # Emitted alert!
    assert any(a.code == "public_api_delete_verification_failed" for a in runner.alerts)
    # Local registration was NOT removed because 3-way verification did not pass!
    assert is_session_registered_in_cli_store("sv-del-fail", sessions_store_path=sessions_store)
    # State recorded `unconfirmed_vm` and preserved `active_session`!
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["vm_verification_status"] == "unconfirmed"
    assert st_doc["active_session"] is not None
    # Watchdog remained ARMED!
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is False


# ---------------------------------------------------------------------------
# 8. CU Dual Accounting & Caps (SPEC §3.9)
# ---------------------------------------------------------------------------


def test_cu_accounting_balance_static_uses_wall_clock_and_enforces_15_and_100_caps(tmp_path: Path) -> None:
    """SPEC §3.9: Balance static -> uses wall*2.73 (never 0); enforces BOTH 15 CU single-run & 100 CU stage cap (54.01 prior)."""
    # 1. Balance does NOT move over 1 hour -> must count 2.73 CU, NEVER 0.0!
    u0 = ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=1)
    u1 = ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=1)
    meter = DualCuMeter(
        stage_cu_cap=100.0,
        usage_start=u0,
        cumulative_prior_cu=0.0,
        sibling_prior_cu=54.01,
        session_cu_cap=15.0,
    )
    chk_1h = meter.evaluate(wall_s=3600.0, current_usage=u1)
    assert chk_1h.usage_delta_cu == 0.0
    assert chk_1h.wall_cu == pytest.approx(2.73, abs=1e-4)
    assert chk_1h.session_effective_cu == pytest.approx(2.73, abs=1e-4)
    assert chk_1h.limiting_source == "wall_clock"
    assert chk_1h.exceeded is False

    # 2. Single-session cap 15 CU triggers even though combined (54.01 + 15.0 = 69.01) < 100 CU!
    u_burn_15 = ColabUsageSnapshot(remaining_cu=1985.0, active_assignments=1)
    chk_15 = meter.evaluate(wall_s=3600.0, current_usage=u_burn_15)
    assert chk_15.session_effective_cu == pytest.approx(15.0, abs=1e-4)
    assert chk_15.combined_effective_cu == pytest.approx(69.01, abs=1e-4)
    assert chk_15.exceeded is True

    # 3. Stage cumulative cap 100 CU triggers when sibling_prior=92.0 and session_burn=8.0 (< 15 CU)!
    meter_stage = DualCuMeter(
        stage_cu_cap=100.0,
        usage_start=u0,
        sibling_prior_cu=92.0,
        session_cu_cap=15.0,
    )
    u_burn_8 = ColabUsageSnapshot(remaining_cu=1992.0, active_assignments=1)
    chk_stage = meter_stage.evaluate(wall_s=1800.0, current_usage=u_burn_8)
    assert chk_stage.session_effective_cu == pytest.approx(8.0, abs=1e-4)
    assert chk_stage.combined_effective_cu == pytest.approx(100.0, abs=1e-4)
    assert chk_stage.exceeded is True


# ---------------------------------------------------------------------------
# 9. Zero-Secret Leak Audit & Env-Only Project ID (SPEC §3.10 & §4)
# ---------------------------------------------------------------------------


def test_secret_redaction_and_env_only_quota_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """SPEC §3.10 & §4: GCP project strictly from env var; zero tokens/project/account/proxy URL in all files."""
    monkeypatch.delenv("COLAB_PUBLIC_API_QUOTA_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_QUOTA_PROJECT", raising=False)
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.delenv("GCLOUD_PROJECT", raising=False)
    with pytest.raises(PublicApiAuthError, match="missing_quota_project_env"):
        load_quota_project_id(allow_gcloud_fallback=False)

    monkeypatch.setenv("COLAB_PUBLIC_API_QUOTA_PROJECT", CANARY_QUOTA_PROJECT)
    assert load_quota_project_id() == CANARY_QUOTA_PROJECT

    # Direct redaction check
    noisy = (
        f"Bearer {CANARY_OAUTH_TOKEN} token={CANARY_PROXY_TOKEN} "
        f"x-goog-user-project={CANARY_QUOTA_PROJECT} user={CANARY_ACCOUNT_EMAIL} "
        f"url={CANARY_PROXY_URL}"
    )
    scrubbed = redact_public_api_secrets(
        noisy,
        extra_secrets=(CANARY_QUOTA_PROJECT, CANARY_PROXY_TOKEN, CANARY_PROXY_URL),
    )
    for c in (CANARY_OAUTH_TOKEN, CANARY_PROXY_TOKEN, CANARY_QUOTA_PROJECT, CANARY_ACCOUNT_EMAIL, CANARY_PROXY_URL):
        assert c not in scrubbed

    # Full run with errors/warnings injecting canaries -> scan ALL run_dir files & runner logs/alerts!
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=1200.0)
    api_state.post_timeout_after_create = True  # error message contains CANARY_PROXY_URL & CANARY_ACCOUNT_EMAIL!
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-secret-audit")
    assert res.status == "completed"

    # Scan EVERY file under run_dir + runner.logs + runner.alerts
    assert _scan_dir_for_secrets(cfg.run_dir) == []
    combined_mem = "\n".join(runner.logs + [a.message + json.dumps(a.details) for a in runner.alerts])
    for c in (CANARY_OAUTH_TOKEN, CANARY_PROXY_TOKEN, CANARY_QUOTA_PROJECT, CANARY_ACCOUNT_EMAIL, CANARY_PROXY_URL):
        assert c not in combined_mem


# ---------------------------------------------------------------------------
# 10. Default Legacy `cli` Mode Unchanged (SPEC §2 & §4)
# ---------------------------------------------------------------------------


def test_default_boot_backend_is_cli_and_emitted_argv_unchanged(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """SPEC §2 & §4: Default `boot_backend='cli'`; CLI argv has ZERO `--public-api` flag."""
    parser = build_arg_parser()
    args = parser.parse_args(["--runs-root", str(tmp_path), "--run-key", "rk", "--stage", "shadow_a", "--check-budget-only"])
    assert args.boot_backend == "cli"

    args_pub = parser.parse_args(
        ["--runs-root", str(tmp_path), "--run-key", "rk", "--stage", "shadow_a", "--boot-backend", "public_api", "--check-budget-only"]
    )
    assert args_pub.boot_backend == "public_api"

    recorded: list[list[str]] = []
    t_cli = ColabTransport(colab_bin="colab")
    assert t_cli.use_public_api is False

    def fake_cli(cli_args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        recorded.append(list(cli_args))
        if cli_args[0] == "download":
            Path(cli_args[-1]).write_bytes(b"ok")
        return subprocess.CompletedProcess(["colab", *cli_args], returncode=0, stdout="", stderr="")

    monkeypatch.setattr(t_cli, "_cli", fake_cli)
    f = tmp_path / "a.bin"
    f.write_bytes(b"x")
    t_cli.list_sessions()
    t_cli.upload_file("s1", f, "/content/a.bin")
    t_cli.list_remote("s1", "/content")
    t_cli.download_file("s1", "/content/a.bin", tmp_path / "b.bin")
    t_cli.stop_session("s1")

    assert recorded[0] == ["sessions"]
    assert recorded[1] == ["upload", "-s", "s1", str(f), "/content/a.bin"]
    assert recorded[2] == ["ls", "-s", "s1", "/content"]
    assert recorded[3][:4] == ["download", "-s", "s1", "/content/a.bin"]
    assert recorded[4] == ["stop", "-s", "s1"]
    assert all("--public-api" not in argv for argv in recorded)


def test_preflight_blocks_when_foreign_runtime_exists_without_touching_it(tmp_path: Path) -> None:
    """SPEC §5.3 & Wei AQ: Existing foreign runtime blocks Public API boot (0 POST, 0 DELETE on foreign)."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.runtimes["foreign-vm-99"] = api_state._mint_runtime_record("foreign-vm-99")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(SessionCleanupError, match="public_api_preflight_active_runtime_present"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-blocked")
    assert api_state.post_calls == []
    assert api_state.delete_calls == []
    assert "foreign-vm-99" in api_state.runtimes


def test_warmup_two_hangs_then_third_succeeds_and_completes(tmp_path: Path) -> None:
    """SPEC §3.6: 2 warmup timeouts (90s, 20s gap) followed by L4 success proceeds to completion."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.warmup_outcomes = [
        (None, True, "", ""),
        (None, True, "", ""),
        (0, False, json.dumps({"ok": True, "gpu_name": "NVIDIA L4"}) + "\n", ""),
    ]
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-warmup-3rd-ok")
    assert res.status == "completed"
    assert transport.warmup_exec_count == 3
    assert clock.sleeps.count(20.0) == 2
    assert len(runner._public_api_exec_hangs) == 2


def test_cooperative_3h_wall_clock_triggers_killed_max_wall_and_deletes_vm(tmp_path: Path) -> None:
    """SPEC §3.8: Cooperative 3h limit stops poll loop at 10,800s and verifies API DELETE."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path,
        max_runtime_s=3 * 3600,
        poll_interval_seconds=1800.0,  # 30-min polls -> 7th poll crosses 3h
    )
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [
        {"state": "running", "completed_tasks": [f"t{i}"], "outbox_files": []}
        for i in range(10)
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-3h-cap")
    assert res.status == "killed_max_wall"
    assert res.session_stopped is True
    assert len(api_state.delete_calls) == 1
    assert not api_state.runtimes


def test_public_api_runner_enforces_15cu_single_cap_with_54_01_sibling_prior(tmp_path: Path) -> None:
    """SPEC §3.9: With 54.01 CU sibling prior under 100 CU stage cap, boots and stops at 15 CU single-run cap."""
    sibling_root = tmp_path / "sibling_runs"
    sib_run = sibling_root / "r33-202612-s3c4-r3"
    sib_run.mkdir(parents=True, exist_ok=True)
    (sib_run / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "r33-202612-s3c4-r3",
                "stage": "shadow_a",
                "cumulative_cu": 54.01,
                "monthly_cu": {"2026-12": 54.01},
                "active_session": None,
                "pending_session": None,
            }
        ),
        encoding="utf-8",
    )

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path,
        stage="shadow_a",
        run_key="r33-202612-s3c4-r3",
        session_cu_cap=15.0,
        sibling_runs_roots=(sibling_root,),
    )
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    # Burn 15.5 CU via usage balance drop on poll 2 (combined = 69.51 < 100, but session = 15.5 >= 15.0!)
    orig_query = transport.query_usage
    poll_seen = {"n": 0}

    def burning_usage() -> ColabUsageSnapshot:
        poll_seen["n"] += 1
        if poll_seen["n"] >= 3:
            api_state.usage_balance_cu = 1984.5
        return orig_query()

    transport.query_usage = burning_usage  # type: ignore[method-assign]
    transport.status_poll_sequence = [
        {"state": "running", "completed_tasks": ["m1"], "outbox_files": []},
        {"state": "running", "completed_tasks": ["m2"], "outbox_files": []},
        {"state": "completed", "completed_tasks": ["m1", "m2"], "outbox_files": []},
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-15cu-cap")
    assert res.status == "stopped_cu_cap"
    assert res.cu_summary["session_cu_cap"] == 15.0
    assert res.cu_summary["session_effective_cu"] >= 15.0
    assert res.cu_summary["combined_effective_cu"] < 100.0
    assert res.session_stopped is True


def test_removing_public_api_flag_causes_fake_cli_session_pruning_failure(tmp_path: Path) -> None:
    """SPEC §4: Explicitly prove that dropping `--public-api` turns the faithful fake-CLI test RED."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=4 * 60.0)  # <= 5 min -> triggers CLI refresh!
    client = _make_api_client(api_state, clock)
    sessions_store = tmp_path / "sessions.json"
    rt, _ = client.create_runtime(request_id="req-flag", runtime_id="sv-r33-flag01")
    register_api_runtime_in_cli_store(rt, session_name="sv-flag", sessions_store_path=sessions_store)

    # With `--public-api`: download/ls succeeds because public API endpoint matches!
    t_ok = FaithfulFakeColabCliTransport(
        api_state=api_state, sessions_store_path=sessions_store, clock=clock, use_public_api=True
    )
    t_ok.remote_fs["/content/ping.txt"] = b"pong"
    assert t_ok.list_remote("sv-flag", "/content") == ["ping.txt"]

    # WITHOUT `--public-api`: fake CLI hits tunnel list (`gpu-l4-tunnel-...`), mismatches & prunes -> FAILS!
    t_bad = FaithfulFakeColabCliTransport(
        api_state=api_state, sessions_store_path=sessions_store, clock=clock, use_public_api=False
    )
    # Rewind expiry to <= 5 min so CLI triggers its refresh path
    store = json.loads(sessions_store.read_text(encoding="utf-8"))
    store["sv-flag"]["token_expires_at"] = (clock.now() + timedelta(minutes=2)).isoformat()
    sessions_store.write_text(json.dumps(store), encoding="utf-8")
    with pytest.raises(TransportError, match="not found"):
        t_bad.list_remote("sv-flag", "/content")
    assert not is_session_registered_in_cli_store("sv-flag", sessions_store_path=sessions_store)


def test_public_api_client_create_runtime_recovers_via_get_on_timeout_and_enforces_l4_standard() -> None:
    """Direct unit test on `ColabPublicApiClient.create_runtime`: timeout reconciles via GET & rejects non-L4/highmem."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_timeout_after_create = True
    client = _make_api_client(api_state, clock)

    rt, recovered = client.create_runtime(request_id="req-direct-1", runtime_id="sv-r33-direct1")
    assert recovered is True
    assert rt.endpoint == "sv-r33-direct1"
    assert len(api_state.post_calls) == 1
    assert api_state.get_calls == ["sv-r33-direct1"]

    with pytest.raises(ValueError, match="disallowed_public_api_spec"):
        client.create_runtime(
            request_id="req-bad",
            runtime_id="sv-r33-bad1",
            accelerator="A100",
        )
    with pytest.raises(ValueError, match="disallowed_public_api_spec"):
        client.create_runtime(
            request_id="req-bad2",
            runtime_id="sv-r33-bad2",
            shape="SHAPE_HIGHMEM",
        )


# ---------------------------------------------------------------------------
# 11. CR r1 Mandatory Fixes (F2, F3, F4, F5, F6) + 3 Mutation Gaps + Suggestions 1 & 2
# ---------------------------------------------------------------------------


def test_f2_post_timeout_vm_appears_20s_later_attaches_same_vm(tmp_path: Path) -> None:
    """CR r1 F2: POST times out; GET returns 404 initially, then VM materializes at +20s -> attaches to same VM!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    # 1st GET inside create_runtime -> 404; settle poll 1 (t=0s) -> 404; settle poll 2 (t=10s) -> 404;
    # settle poll 3 (t=20s) -> VM appears!
    api_state.post_delayed_create_after_gets = 4
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-f2-delayed")
    assert res.status == "completed"
    assert len(api_state.post_calls) == 1
    assert clock.sleeps.count(10.0) >= 2
    assert len(api_state.delete_calls) == 1
    assert not api_state.runtimes


def test_f2_post_timeout_404_for_entire_5min_sends_delete_keeps_pending_and_watchdog_armed(tmp_path: Path) -> None:
    """CR r1 F2: POST times out & GET returns 404 for entire 5 min -> defensive DELETE, KEEP pending_session & watchdog armed, mark unconfirmed!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_delayed_create_after_gets = 9999  # Never appears during 5-min window
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-f2-5min-404")

    # Polled for full 300s (30 x 10s sleeps)
    assert sum(s for s in clock.sleeps if s == 10.0) >= 300.0
    # Sent one defensive DELETE for our runtime_id
    rt_id = api_state.post_calls[0]["runtimeId"]
    assert api_state.delete_calls == [rt_id]
    # KEPT pending_session AND marked unconfirmed_vm!
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["pending_session"] is not None
    assert st_doc["pending_session"]["runtime_id"] == rt_id
    assert st_doc["vm_verification_status"] == "unconfirmed"
    assert st_doc["unconfirmed_vm"]["endpoints"] == [rt_id]
    # KEPT watchdog ARMED until 3h deadline!
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is False
    assert wd_doc["status"] == "armed"
    # Preserved original Timeout as __cause__
    assert isinstance(exc_info.value.__cause__, requests.Timeout)


def test_f2_post_timeout_and_get_500_never_disarms_watchdog(tmp_path: Path) -> None:
    """CR r1 F2 + Mutation Gap #2: POST times out AND GET returns HTTP 500 -> NEVER disarms watchdog!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_delayed_create_after_gets = 9999
    api_state.get_always_error = 500
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-f2-get500")

    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is False
    assert wd_doc["status"] == "armed"
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["pending_session"] is not None
    assert st_doc["vm_verification_status"] == "unconfirmed"


@pytest.mark.parametrize("status_code", [400, 403])
def test_f2_explicit_4xx_rejection_disarms_cleanly_and_preserves_original_error(
    tmp_path: Path, status_code: int
) -> None:
    """CR r1 F2 + r2 F1 + Suggestion 2 + Wei 12/26 AQ Rule 5:
    Direct POST 4xx (excl. 408/409) sets `post_rejected=True`, disarms watchdog immediately & clears pending_session.
    - 400 raises original `PublicApiHttpError` directly (429 = no capacity, see test_cr972_runner.py).
    - 403 records global BLOCKED in `boot_attempts.jsonl` and raises `BootAbuseBlockedError` with original 403 as `__cause__`!
    """
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_fail_http_status = status_code
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    if status_code == 403:
        with pytest.raises(BootAbuseBlockedError) as exc_info:
            runner.run(auth_grant=grant, stage_items=stage_items, session_name=f"sv-f2-http{status_code}")
        assert exc_info.value.abuse_signal == "http_403"
        assert isinstance(exc_info.value.__cause__, PublicApiHttpError)
        assert exc_info.value.__cause__.status_code == 403
        assert exc_info.value.__cause__.post_rejected is True
    else:
        with pytest.raises(PublicApiHttpError) as exc_info:
            runner.run(auth_grant=grant, stage_items=stage_items, session_name=f"sv-f2-http{status_code}")
        assert exc_info.value.status_code == status_code
        assert exc_info.value.post_rejected is True
        assert not isinstance(exc_info.value, PublicApiRuntimeGoneError)

    assert clock.sleeps == []  # NO 5-min wait on explicit direct POST 4xx rejection!
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is True
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["pending_session"] is None


def test_f2_http_409_already_exists_is_not_disarmed_as_4xx_and_attaches_existing_vm(tmp_path: Path) -> None:
    """CR r1 F2: HTTP 409 (ALREADY_EXISTS) is excluded from 4xx immediate-disarm and settles/attaches via GET!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    client = _make_api_client(api_state, clock)

    def conflict_create(*, request_id: str, runtime_id: str, **kwargs: Any) -> Any:
        api_state.post_calls.append({"runtimeId": runtime_id, "requestId": request_id})
        api_state.runtimes[runtime_id] = api_state._mint_runtime_record(runtime_id)
        raise PublicApiHttpError("ALREADY_EXISTS: runtime already created", status_code=409)

    client.create_runtime = conflict_create  # type: ignore[method-assign]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-f2-409")
    assert res.status == "completed"
    rt_id = api_state.post_calls[0]["runtimeId"]
    assert api_state.delete_calls == [rt_id]
    assert not api_state.runtimes


def test_f2_503_boot_error_preserves_original_error_not_gone_error(tmp_path: Path) -> None:
    """CR r1 F2 + Suggestion 2 + Card #996 SA Rule 1(3): HTTP 503 when `list_runtimes()` is unreadable
    settles 5 min and preserves original 503 as __cause__ (NOT GoneError)."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_fail_503_no_create = True
    api_state.list_fail_after_post = 503
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-f2-503")
    assert isinstance(exc_info.value.__cause__, PublicApiHttpError)
    assert exc_info.value.__cause__.status_code == 503
    assert "503" in str(exc_info.value)


def test_f3_watchdog_real_subprocess_never_gives_up_on_401_then_deletes_on_recovery(tmp_path: Path) -> None:
    """CR r1 F3: Real detached watchdog keeps retrying through 7x HTTP 401 (>5 retries) and succeeds once API recovers!"""
    runtime_id = "sv-r33-wd40101"
    state_lock = threading.Lock()
    srv: dict[str, Any] = {
        "alive": True,
        "delete_attempts": 0,
        "fail_401_remaining": 7,  # More than old limit of 5!
    }

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_GET(self) -> None:
            with state_lock:
                if self.path == "/v1beta/runtimes":
                    rts = (
                        [
                            {
                                "name": f"runtimes/{runtime_id}",
                                "connectionInfo": {
                                    "endpoint": runtime_id,
                                    "url": CANARY_PROXY_URL,
                                    "token": CANARY_PROXY_TOKEN,
                                    "expireTime": (datetime.now(timezone.utc) + timedelta(hours=1))
                                    .isoformat()
                                    .replace("+00:00", "Z"),
                                },
                                "runtimeSpec": {
                                    "variant": PUBLIC_API_VARIANT_L4,
                                    "accelerator": PUBLIC_API_ACCELERATOR_L4,
                                    "shape": PUBLIC_API_SHAPE_STANDARD,
                                },
                            }
                        ]
                        if srv["alive"]
                        else []
                    )
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps({"runtimes": rts}).encode("utf-8"))
                    return
                if self.path == f"/v1beta/runtimes/{runtime_id}":
                    if srv["alive"]:
                        self.send_response(200)
                        body = json.dumps(
                            {
                                "name": f"runtimes/{runtime_id}",
                                "connectionInfo": {
                                    "endpoint": runtime_id,
                                    "url": CANARY_PROXY_URL,
                                    "token": CANARY_PROXY_TOKEN,
                                    "expireTime": (datetime.now(timezone.utc) + timedelta(hours=1))
                                    .isoformat()
                                    .replace("+00:00", "Z"),
                                },
                                "runtimeSpec": {
                                    "variant": PUBLIC_API_VARIANT_L4,
                                    "accelerator": PUBLIC_API_ACCELERATOR_L4,
                                    "shape": PUBLIC_API_SHAPE_STANDARD,
                                },
                            }
                        ).encode("utf-8")
                    else:
                        self.send_response(404)
                        body = json.dumps({"error": {"code": 404, "status": "NOT_FOUND"}}).encode("utf-8")
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(body)
                    return
            self.send_response(404)
            self.end_headers()

        def do_DELETE(self) -> None:
            with state_lock:
                srv["delete_attempts"] += 1
                if srv["fail_401_remaining"] > 0:
                    srv["fail_401_remaining"] -= 1
                    self.send_response(401)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(
                        json.dumps({"error": {"code": 401, "status": "UNAUTHENTICATED", "message": "expired"}}).encode(
                            "utf-8"
                        )
                    )
                    return
                srv["alive"] = False
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b"{}")

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    port = httpd.server_address[1]
    t = threading.Thread(target=httpd.serve_forever, daemon=True)
    t.start()
    try:
        from scripts.r33_colab.runner.public_api_watchdog import (
            spawn_detached_watchdog,
            wait_for_watchdog_ready,
        )

        run_dir = tmp_path / "runs" / "wd401"
        sessions_store = tmp_path / "sessions.json"
        fake_home = tmp_path / "home"
        fake_home.mkdir(parents=True, exist_ok=True)
        fake_tok_json = json.dumps(
            {
                "token": CANARY_OAUTH_TOKEN,
                "refresh_token": "r",
                "token_uri": "https://oauth2.googleapis.com/token",
                "client_id": "c",
                "client_secret": "s",
                "expiry": (datetime.now(timezone.utc) + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
        )
        # Fake `keyring` module on PYTHONPATH + fake `osascript` stub ahead of PATH so child watchdog
        # NEVER invokes real `/usr/bin/security`, macOS Keychain, or real `/usr/bin/osascript` (CR r4.1 F5)!
        fake_site = tmp_path / "_fake_keyring_site"
        fake_site.mkdir(parents=True, exist_ok=True)
        (fake_site / "keyring.py").write_text(
            f"def get_password(service, username):\n    return {fake_tok_json!r}\n",
            encoding="utf-8",
        )
        fake_bin = tmp_path / "_fake_osascript_bin"
        fake_bin.mkdir(parents=True, exist_ok=True)
        osascript_log = tmp_path / "fake_osascript.log"
        (fake_bin / "osascript").write_text(
            f"#!/bin/sh\nprintf '%s\\n' \"$*\" >> {str(osascript_log)!r}\nexit 0\n",
            encoding="utf-8",
        )
        (fake_bin / "osascript").chmod(0o755)

        wd_ledger = tmp_path / "wd401_boot_attempts.jsonl"
        wd_ledger.write_text("", encoding="utf-8")
        st_path = arm_watchdog_state(
            run_dir=run_dir,
            run_key="wd401",
            session_name="sv-wd401",
            runtime_id=runtime_id,
            boot_requested_at_utc=datetime.now(timezone.utc),
            boot_attempts_ledger=wd_ledger,
            max_runtime_s=0.4,
            api_base=f"http://127.0.0.1:{port}",
            sessions_store_path=sessions_store,
        )
        env = {
            **os.environ,
            "HOME": str(fake_home),
            "PATH": f"{fake_bin}{os.pathsep}{os.environ.get('PATH', '')}",
            "COLAB_PUBLIC_API_QUOTA_PROJECT": CANARY_QUOTA_PROJECT,
        }
        wd_pid = spawn_detached_watchdog(
            st_path,
            python_executable=sys.executable,
            poll_interval_s=0.05,
            max_delete_backoff_s=0.05,
            enable_launchd=False,
            env=env,
            oauth_credentials_json=fake_tok_json,
            quota_project=CANARY_QUOTA_PROJECT,
        )
        # F4 + Mutation Gap #3: verify detached watchdog runs in its OWN OS session AND writes detached_ready_at!
        assert os.getsid(wd_pid) != os.getsid(os.getpid())
        ready_doc = wait_for_watchdog_ready(st_path, require_launchagent=False, timeout_s=10.0, poll_interval_s=0.05)
        assert ready_doc.get("detached_ready_at")

        # Wait up to 10s for 7x 401 retries + 8th success!
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            wd_doc = load_watchdog_state(st_path)
            if wd_doc.get("status") == "triggered_deleted":
                break
            time.sleep(0.05)

        wd_doc = load_watchdog_state(st_path)
        assert wd_doc.get("status") == "triggered_deleted"
        assert wd_doc.get("delete_verified") is True
        with state_lock:
            assert srv["delete_attempts"] == 8  # Survived all 7x 401 failures and succeeded on 8th!
            assert srv["alive"] is False
        assert _scan_dir_for_secrets(run_dir) == []
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_f3_watchdog_delete_200_but_get_still_200_keeps_retrying_and_notifies(tmp_path: Path) -> None:
    """CR r1 F3 + Mutation Gap #1: DELETE returns 200 but GET keeps returning 200 -> watchdog keeps retrying & notifies at 5th failure!"""
    from scripts.r33_colab.runner.public_api_watchdog import execute_force_delete_for_state

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.delete_ignore = True  # DELETE returns 200, but runtime stays alive so GET returns 200!
    client = _make_api_client(api_state, clock)
    rt, _ = client.create_runtime(request_id="req-m1", runtime_id="sv-r33-still200")
    run_dir = tmp_path / "runs" / "still200"
    sessions_store = tmp_path / "sessions.json"
    register_api_runtime_in_cli_store(rt, session_name="sv-still200", sessions_store_path=sessions_store)
    wd_ledger = tmp_path / "still200_boot_attempts.jsonl"
    wd_ledger.write_text("", encoding="utf-8")
    st_path = arm_watchdog_state(
        run_dir=run_dir,
        run_key="still200",
        session_name="sv-still200",
        runtime_id=rt.endpoint,
        boot_requested_at_utc=clock.now() - timedelta(hours=4),
        boot_attempts_ledger=wd_ledger,
        max_runtime_s=3 * 3600,
        sessions_store_path=sessions_store,
    )

    notifications: list[tuple[str, str]] = []
    # After 5 failed attempts where GET still returns 200, allow DELETE to actually remove runtime on attempt 6!
    orig_del = client.delete_runtime

    def flaky_delete(target: str) -> None:
        if len(api_state.delete_calls) >= 5:
            api_state.delete_ignore = False
        orig_del(target)

    client.delete_runtime = flaky_delete  # type: ignore[method-assign]
    res = execute_force_delete_for_state(
        st_path,
        api_client=client,
        max_attempts=None,  # Indefinite retry!
        backoff_s=(0.0,),
        max_backoff_s=0.0,
        sleep_fn=clock.sleep,
        now_fn=clock.now,
        notify_fn=lambda title, msg: notifications.append((title, msg)),
    )
    assert res["verified"] is True
    assert res["attempts"] == 6
    assert any("Failed 5x" in m for _, m in notifications)  # Fired notification on 5th consecutive failure!
    assert any("Watchdog Force-Deleted" in t for t, _ in notifications)  # Also notified on verified shutdown!
    assert not is_session_registered_in_cli_store("sv-still200", sessions_store_path=sessions_store)
    assert _scan_dir_for_secrets(run_dir) == []


def test_f3_gcloud_project_fallback_in_memory_and_zero_secrets_in_plist(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r1 F3: Clean env (no env vars) resolves project via absolute-path gcloud strictly in memory; plist has zero shell rc & zero secrets."""
    fake_gcloud = tmp_path / "bin" / "gcloud"
    fake_gcloud.parent.mkdir(parents=True, exist_ok=True)
    fake_gcloud.write_text("#!/bin/sh\necho unused\n", encoding="utf-8")
    fake_gcloud.chmod(0o755)

    seen_cmd: list[list[str]] = []

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        seen_cmd.append(list(cmd))
        return subprocess.CompletedProcess(cmd, returncode=0, stdout=f"{CANARY_QUOTA_PROJECT}\n", stderr="")

    proj = load_quota_project_id(
        env={},
        allow_gcloud_fallback=True,
        gcloud_candidates=(str(fake_gcloud),),
        run_cmd=fake_run,
    )
    assert proj == CANARY_QUOTA_PROJECT
    assert seen_cmd == [[str(fake_gcloud), "config", "get-value", "project"]]

    # Verify LaunchAgent plist does NOT depend on zsh/zshrc and contains ZERO secrets
    run_dir = tmp_path / "runs" / "plist-check"
    wd_ledger = tmp_path / "plist_boot_attempts.jsonl"
    wd_ledger.write_text("", encoding="utf-8")
    st_path = arm_watchdog_state(
        run_dir=run_dir,
        run_key="plist-check",
        session_name="sv-plist",
        runtime_id="sv-r33-plist01",
        boot_requested_at_utc=datetime.now(timezone.utc),
        boot_attempts_ledger=wd_ledger,
    )
    launchd_dir = tmp_path / "LaunchAgents"
    _, plist_path = install_launchd_plist(
        st_path,
        run_key="plist-check",
        runtime_id="sv-r33-plist01",
        launchd_dir=launchd_dir,
        load_with_launchctl=False,
    )
    plist_doc = plistlib.loads(plist_path.read_bytes())
    assert plist_doc["ProgramArguments"][0] == sys.executable
    assert "/bin/zsh" not in plist_doc["ProgramArguments"]
    assert "WorkingDirectory" in plist_doc
    assert "PYTHONPATH" in plist_doc["EnvironmentVariables"]
    assert _scan_dir_for_secrets(launchd_dir) == []


def test_f4_watchdog_startup_failure_aborts_before_post_without_consuming_grant(tmp_path: Path) -> None:
    """CR r1 F4: Watchdog crashes / fails readiness probe -> runner aborts BEFORE POST, grant NOT consumed!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path, watchdog_enabled=True
    )
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )

    def crashing_spawner(state_path: Path, **kwargs: Any) -> int:
        # Simulate watchdog failing its startup GET /v1beta/runtimes probe
        doc = load_watchdog_state(state_path)
        doc["detached_ready_error"] = "detached_probe_failed:PublicApiAuthError:missing_token"
        state_path.write_text(json.dumps(doc), encoding="utf-8")
        return 999999

    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
        watchdog_spawner=crashing_spawner,
    )
    with pytest.raises(RunnerError, match="public_api_watchdog_not_ready"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-wd-fail")

    assert api_state.post_calls == []  # ZERO POST sent!
    assert grant.consumed is False  # Grant NOT consumed!
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is True


def test_f4_launchagent_readiness_missing_aborts_before_post_without_consuming_grant(tmp_path: Path) -> None:
    """CR r1 F4: Detached ready OK, but LaunchAgent fails to report launchagent_ready_at -> aborts BEFORE POST!"""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg_base, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path, watchdog_enabled=True
    )
    # Require LaunchAgent readiness with short test timeout
    from dataclasses import replace

    cfg = replace(
        cfg_base,
        public_api_watchdog_launchd=True,
        public_api_watchdog_launchd_dir=tmp_path / "LaunchAgents",
        public_api_watchdog_require_launchagent_ready=True,
        public_api_watchdog_ready_timeout_s=2.0,
        public_api_watchdog_ready_poll_interval_s=0.5,
    )
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )

    def detached_only_spawner(state_path: Path, **kwargs: Any) -> int:
        # Verify runner passed repo_root=None (so real spawner uses MODULE_REPO_ROOT, NOT config.repo_root!)
        assert kwargs.get("repo_root") is None
        doc = load_watchdog_state(state_path)
        doc["detached_ready_at"] = clock.now().isoformat()
        # launchagent_ready_at intentionally left None!
        state_path.write_text(json.dumps(doc), encoding="utf-8")
        return os.getpid()

    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
        watchdog_spawner=detached_only_spawner,
    )
    with pytest.raises(RunnerError, match="launchagent_ready_at"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-la-missing")

    assert api_state.post_calls == []
    assert grant.consumed is False


def test_f5_cli_mode_imports_and_runs_without_filelock_or_requests(tmp_path: Path) -> None:
    """CR r1 F5: Default `cli` mode works cleanly when `filelock` and `requests` are completely absent!"""
    repo_root = Path(__file__).resolve().parents[4]
    probe_code = f"""
import importlib.abc, sys
class _BlockOptionalDeps(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        root = fullname.split('.')[0]
        if root in ('filelock', 'requests'):
            raise ModuleNotFoundError(f"blocked_optional_dep:{{fullname}}")
        return None
sys.meta_path.insert(0, _BlockOptionalDeps())

import scripts.r33_colab.runner as pkg
from scripts.r33_colab.runner.cli import main as cli_main
assert 'filelock' not in sys.modules
assert 'requests' not in sys.modules
rc = cli_main([
    '--runs-root', {str(tmp_path / 'runs')!r},
    '--run-key', 'cli-no-deps',
    '--stage', 'shadow_a',
    '--check-budget-only',
])
assert rc == 0, f"unexpected rc={{rc}}"
assert 'filelock' not in sys.modules
assert 'requests' not in sys.modules
print("F5_BLOCKED_DEPS_CLI_OK")
"""
    proc = subprocess.run(
        [sys.executable, "-c", probe_code],
        cwd=str(repo_root),
        env={**os.environ, "PYTHONPATH": str(repo_root)},
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert "F5_BLOCKED_DEPS_CLI_OK" in proc.stdout


@pytest.mark.parametrize("fail_kind", ["exception_3x", "missing_active_assignments_3x"])
def test_f6_preflight_usage_fails_3_times_aborts_before_post_without_consuming_grant(
    tmp_path: Path, fail_kind: str
) -> None:
    """CR r1 F6: Pre-boot `colab usage` failing 3x (or missing Active assignments) aborts BEFORE POST & preserves grant."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    usage_calls = {"n": 0}

    def broken_usage() -> ColabUsageSnapshot:
        usage_calls["n"] += 1
        if fail_kind == "exception_3x":
            raise TransportError("colab_usage_failed:timeout")
        return ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=None)

    transport.query_usage = broken_usage  # type: ignore[method-assign]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(RunnerError, match="public_api_preflight_usage_failed_after_3_attempts"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-f6-fail")

    assert usage_calls["n"] == 3
    assert api_state.post_calls == []
    assert grant.consumed is False
    assert any(a.code == "public_api_preflight_usage_unreadable" for a in runner.alerts)


def test_f6_preflight_usage_transient_once_then_succeeds_on_attempt_2(tmp_path: Path) -> None:
    """CR r1 F6: Transient `colab usage` failure on attempt 1 recovers on attempt 2 and completes."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    transport.status_poll_sequence = [
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []}
    ]
    orig_usage = transport.query_usage
    attempts = {"n": 0}

    def flaky_usage() -> ColabUsageSnapshot:
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise TransportError("transient_usage_glitch")
        return orig_usage()

    transport.query_usage = flaky_usage  # type: ignore[method-assign]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-f6-retry-ok")
    assert res.status == "completed"
    assert attempts["n"] >= 2


def test_suggestion1_sigterm_during_boot_triggers_settle_and_delete_not_silent_exit(tmp_path: Path) -> None:
    """CR r1 Suggestion 1: KeyboardInterrupt (from SIGTERM/SIGHUP trap) during POST settles, finds VM at +20s, and immediately DELETEs it!"""
    from scripts.r33_colab.runner.transport import SessionCreationInterruptedError

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    client = _make_api_client(api_state, clock)

    def interrupted_create(*, request_id: str, runtime_id: str, **kwargs: Any) -> Any:
        # Simulate server asynchronously creating the VM at +20s while SIGTERM interrupted POST!
        api_state.post_calls.append({"runtimeId": runtime_id, "requestId": request_id})
        api_state._pending_delayed_runtime_id = runtime_id
        api_state.post_delayed_create_after_gets = 3
        api_state._delayed_get_counter = 0
        raise KeyboardInterrupt("received_sigterm:15")

    client.create_runtime = interrupted_create  # type: ignore[method-assign]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=client,
    )
    with pytest.raises(SessionCreationInterruptedError):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-sigterm-boot")

    rt_id = api_state.post_calls[0]["runtimeId"]
    assert api_state.delete_calls == [rt_id]
    assert not api_state.runtimes
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is True
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["pending_session"] is None


# ---------------------------------------------------------------------------
# 12. CR r2 F1 (`post_rejected` flag — 7 post-POST 4xx scenarios + 408)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("op_status", [401, 403, 404, 429])
def test_r2_f1_get_operation_4xx_never_disarms_watchdog_or_clears_pending_and_deletes_vm(
    tmp_path: Path, op_status: int
) -> None:
    """CR r2 F1 (4/7 cases): `POST` returns 200+LRO then `get_operation` returns 401/403/404/429.

    `post_rejected` MUST be False -> enters 5-min reconcile/settle, watchdogs NOT disarmed,
    `pending_session` NOT cleared, defensive DELETE runs, 0 VMs left alive.
    For 403, ALSO records global BLOCKED in `boot_attempts.jsonl` so subsequent boots are refused!
    """
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed
    from scripts.r33_colab.runner.public_api import PublicApiRateLimitStopError

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_return_lro_name = "operations/op-f1-lro"
    api_state.get_operation_http_status = op_status
    api_state.get_always_error = op_status
    shared_ledger = tmp_path / "shared_boot_attempts.jsonl"
    shared_ledger.write_text("", encoding="utf-8")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    from dataclasses import replace

    cfg = replace(cfg, boot_attempts_ledger=shared_ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name=f"sv-r2f1-op-{op_status}")

    assert isinstance(exc_info.value.__cause__, PublicApiHttpError)
    assert exc_info.value.__cause__.status_code == op_status
    assert exc_info.value.__cause__.post_rejected is False
    # Reconcile/settle: 401/404 run full 5-min window (300s); 403 (CR r4 MF1) AND generic 429
    # (Card #1040 CR r5 SA Ruling #3) break IMMEDIATELY after 1 lookup (0 settle sleeps)!
    if op_status in (403, 429):
        assert sum(s for s in clock.sleeps if s == 10.0) == 0.0
        assert len(api_state.get_calls) == 1
    else:
        assert sum(s for s in clock.sleeps if s == 10.0) >= 300.0
    rt_id = api_state.post_calls[0]["runtimeId"]
    assert api_state.delete_calls == [rt_id]
    assert not api_state.runtimes
    # Watchdog MUST NOT be disarmed & pending_session MUST NOT be cleared!
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is False
    assert wd_doc["status"] == "armed"
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["pending_session"] is not None
    assert st_doc["vm_verification_status"] == "unconfirmed"

    if op_status == 403:
        # F1 + Rule 5 interaction: ALSO marks global BLOCKED in shared boot ledger!
        with pytest.raises(BootAbuseBlockedError):
            check_boot_allowed(shared_ledger, now_utc=clock.now() + timedelta(hours=2))
    elif op_status == 429:
        # CR r5 SA Ruling #3: generic 429 MUST NOT write global_block; emits rate-limit alert!
        assert isinstance(exc_info.value.__cause__, PublicApiRateLimitStopError)
        check_boot_allowed(shared_ledger, now_utc=clock.now() + timedelta(hours=2))
        assert len([a for a in runner.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 1
        assert len([a for a in runner.alerts if a.code == "boot_abuse_blocked"]) == 0


@pytest.mark.parametrize("get_status", [401, 403, 429])
def test_r2_f1_post_timeout_then_try_get_same_runtime_4xx_never_disarms_watchdog_and_deletes_vm(
    tmp_path: Path, get_status: int
) -> None:
    """CR r2 F1 (3/7 cases): `POST` times out after creating VM, then `_try_get_same_runtime` returns 401/403/429.

    `post_rejected` MUST be False -> enters 5-min reconcile/settle, watchdogs NOT disarmed,
    `pending_session` NOT cleared, defensive DELETE runs, 0 VMs left alive.
    For 403, ALSO marks global BLOCKED in `boot_attempts.jsonl`!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed
    from scripts.r33_colab.runner.public_api import PublicApiRateLimitStopError

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_timeout_after_create = True
    api_state.get_always_error = get_status
    shared_ledger = tmp_path / "shared_boot_attempts.jsonl"
    shared_ledger.write_text("", encoding="utf-8")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg = replace(cfg, boot_attempts_ledger=shared_ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name=f"sv-r2f1-get-{get_status}")

    assert isinstance(exc_info.value.__cause__, PublicApiHttpError)
    assert exc_info.value.__cause__.status_code == get_status
    assert exc_info.value.__cause__.post_rejected is False
    if get_status in (403, 429):
        assert sum(s for s in clock.sleeps if s == 10.0) == 0.0
        # 1 inside `_try_get_same_runtime` + 0 in post-boot settle -> stops immediately!
        assert len(api_state.get_calls) == 1
    else:
        assert sum(s for s in clock.sleeps if s == 10.0) >= 300.0
    rt_id = api_state.post_calls[0]["runtimeId"]
    assert api_state.delete_calls == [rt_id]
    assert not api_state.runtimes
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is False
    assert wd_doc["status"] == "armed"
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["pending_session"] is not None
    assert st_doc["vm_verification_status"] == "unconfirmed"

    if get_status == 403:
        with pytest.raises(BootAbuseBlockedError):
            check_boot_allowed(shared_ledger, now_utc=clock.now() + timedelta(hours=2))
    elif get_status == 429:
        assert isinstance(exc_info.value.__cause__, PublicApiRateLimitStopError)
        check_boot_allowed(shared_ledger, now_utc=clock.now() + timedelta(hours=2))
        assert len([a for a in runner.alerts if a.code == "public_api_http_429_rate_limit_stop"]) == 1
        assert len([a for a in runner.alerts if a.code == "boot_abuse_blocked"]) == 0


def test_r2_f1_direct_post_http_408_excluded_from_post_rejected_and_enters_settle(tmp_path: Path) -> None:
    """CR r2 F1: Direct POST HTTP 408 (Request Timeout) is excluded from `post_rejected=True` and enters settle."""
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_fail_http_status = 408
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r2f1-408")

    assert isinstance(exc_info.value.__cause__, PublicApiHttpError)
    assert exc_info.value.__cause__.status_code == 408
    assert exc_info.value.__cause__.post_rejected is False
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is False
    st_doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
    assert st_doc["pending_session"] is not None


# ---------------------------------------------------------------------------
# 13. Wei 12/26 AQ Boot Rules (All 5 Rules, 0 CU, tmp_path isolated)
# ---------------------------------------------------------------------------


def test_wei_1226_rule1_and_rule2_daily_cap_8_taipei_midnight_and_30min_global_cooldown(tmp_path: Path) -> None:
    """Wei 12/26 AQ Rules 1 & 2:
    - Max 8 boot attempts/day (Asia/Taipei UTC+8) across ALL cards, backends (`cli` + `public_api`), GPUs & CPUs.
    - Outcome update NEVER double-counts the same attempt_id.
    - Global 30-min (1800s) cooldown applies across modes/runs AND across Taipei midnight!
    - Crossing Taipei midnight resets daily counter (23:55 TW -> 00:25 TW allowed!).
    """
    from scripts.r33_colab.runner.boot_ledger import (
        BootCooldownActiveError,
        BootDailyCapExceededError,
        record_boot_attempt_outcome,
        reserve_boot_attempt,
    )

    ledger = tmp_path / "boot_attempts.jsonl"
    ledger.write_text("", encoding="utf-8")
    # Start 2026-12-26 10:00:00+08:00 == 2026-12-26 02:00:00Z
    t0 = datetime(2026, 12, 26, 2, 0, 0, tzinfo=timezone.utc)

    # Mix public_api L4, cli L4, cli CPU, and failures -> total 18 attempts, spaced 45 min apart!
    specs = [
        ("702", "L4", "public_api", "succeeded"),
        ("943", "A100", "cli", "failed_503"),
        ("860", "CPU", "cli", "succeeded"),
        ("702", "L4", "public_api", "failed_timeout"),
        ("943", "G4", "public_api", "failed_503"),
        ("860", "CPU", "cli", "succeeded"),
    ] * 3
    from scripts.r33_colab.runner.boot_ledger import record_machine_stopped

    t0 = datetime(2026, 12, 25, 16, 10, 0, tzinfo=timezone.utc)  # 2026-12-26 00:10+08:00 (fits 18 x 45m = 13.5h in same Taipei day)
    for i, (card, mtype, backend, outcome) in enumerate(specs):
        at = t0 + timedelta(minutes=45 * i)
        res = reserve_boot_attempt(
            ledger,
            now_utc=at,
            card=card,
            run_key=f"rk-{i}",
            machine_type=mtype,
            backend=backend,
        )
        assert res.attempts_today_including_this == i + 1
        # Recording outcome MUST NOT double-count toward the 18/day cap!
        record_boot_attempt_outcome(res, now_utc=at + timedelta(seconds=12), status="done", result=outcome)
        if backend == "public_api":
            record_machine_stopped(
                ledger,
                attempt_id=res.attempt_id,
                reason="stopped",
                card_id=card,
                accelerator=mtype,
                transport="public_api",
                now_utc=at + timedelta(minutes=10),
            )

    # Attempt 19 on SAME Taipei day (after LA midnight: 2026-12-26 17:00 TW == 01:00 PST) -> Taipei 18/day cap blocks!
    with pytest.raises(BootDailyCapExceededError, match="attempts_today=18"):
        reserve_boot_attempt(
            ledger,
            now_utc=datetime(2026, 12, 26, 9, 0, 0, tzinfo=timezone.utc),
            card="702",
            run_key="rk-19",
            machine_type="L4",
            backend="public_api",
        )

    # Now test Taipei midnight boundary + cross-midnight 40-min cooldown!
    ledger2 = tmp_path / "boot_attempts_midnight.jsonl"
    ledger2.write_text("", encoding="utf-8")
    # 2026-12-26 23:55:00+08:00 == 2026-12-26 15:55:00Z
    tw_2355 = datetime(2026, 12, 26, 15, 55, 0, tzinfo=timezone.utc)
    # Seed 18 attempts ending at 23:55 TW (spaced 50 min back so at 00:05 TW only 5 fall in last 4h, isolating cooldown)
    for k in range(18):
        at = tw_2355 - timedelta(minutes=50 * (17 - k))
        res_k = reserve_boot_attempt(
            ledger2,
            now_utc=at,
            card="702",
            run_key=f"pre-mid-{k}",
            machine_type="L4",
            backend="public_api",
        )
        record_machine_stopped(
            ledger2,
            attempt_id=res_k.attempt_id,
            reason="stopped",
            card_id="702",
            accelerator="L4",
            transport="public_api",
            now_utc=at + timedelta(seconds=30),
        )
    # 2026-12-27 00:05:00+08:00 (new Taipei day, daily count == 0, BUT only 10 min since 23:55!) -> COOLDOWN BLOCKS!
    tw_0005 = tw_2355 + timedelta(minutes=10)
    with pytest.raises(BootCooldownActiveError, match="remaining_s=1800.0"):
        reserve_boot_attempt(
            ledger2,
            now_utc=tw_0005,
            card="860",
            run_key="cross-mid-too-soon",
            machine_type="CPU",
            backend="cli",
        )
    # 2026-12-27 00:35:00+08:00 (40 min after 23:55 AND new Taipei day) -> ALLOWED (count == 1)!
    tw_0035 = tw_2355 + timedelta(minutes=40)
    res_next = reserve_boot_attempt(
        ledger2,
        now_utc=tw_0035,
        card="860",
        run_key="cross-mid-ok",
        machine_type="CPU",
        backend="cli",
    )
    assert res_next.taipei_date == "2026-12-27"
    assert res_next.attempts_today_including_this == 1


def test_wei_1226_rule3_fail_closed_corrupt_unreadable_concurrent_flock_and_default_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Wei 12/26 AQ Rule 3:
    - Fail-closed (0 boot requests!) on missing parent dir, corrupt JSON, missing/naive timestamp,
      non-object line, unreadable permissions, or directory path.
    - Compatible with plain single-line JSONL written by sibling tools (no `attempt_id`).
    - Exclusive `fcntl.flock` serializes concurrent reservations.
    - Default path resolves cleanly to sibling `colab-mining/work/boot_attempts.jsonl` without touching it.
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import (
        BootCooldownActiveError,
        BootLedgerCorruptError,
        default_shared_boot_ledger_path,
        reserve_boot_attempt,
        resolve_boot_attempts_ledger_path,
    )

    now = datetime(2026, 12, 26, 4, 0, 0, tzinfo=timezone.utc)

    # 1. Missing parent dir -> fail-closed
    missing_parent = tmp_path / "does_not_exist" / "boot_attempts.jsonl"
    with pytest.raises(BootLedgerCorruptError, match="parent_dir_missing"):
        reserve_boot_attempt(missing_parent, now_utc=now, card="702", run_key="r", machine_type="L4", backend="cli")

    # 2. Corrupt JSON -> fail-closed AND runner sends 0 POSTs!
    corrupt = tmp_path / "corrupt.jsonl"
    corrupt.write_text("{not valid json\n", encoding="utf-8")
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg_corrupt = replace(cfg, boot_attempts_ledger=corrupt)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg_corrupt,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(BootLedgerCorruptError, match="corrupt_json"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-corrupt-ledger")
    assert api_state.post_calls == []
    assert grant.consumed is False

    # 3. Missing timestamp / naive timestamp / non-object JSON -> fail-closed
    for name, content, match in (
        ("no_ts.jsonl", json.dumps({"event": "boot_attempt", "card_id": "702", "transport": "cli", "attempt_id": "a1"}) + "\n", "missing_ts_utc"),
        ("naive_ts.jsonl", json.dumps({"event": "boot_attempt", "ts_utc": "2026-12-26T04:00:00", "card_id": "702", "attempt_id": "a1"}) + "\n", "naive_ts_utc"),
        ("non_obj.jsonl", json.dumps(["not", "a", "dict"]) + "\n", "non_object_record"),
    ):
        fp = tmp_path / name
        fp.write_text(content, encoding="utf-8")
        with pytest.raises(BootLedgerCorruptError, match=match):
            reserve_boot_attempt(fp, now_utc=now, card="702", run_key="r", machine_type="L4", backend="cli")

    # 4. Unreadable ledger (chmod 000) -> fail-closed
    unreadable = tmp_path / "unreadable.jsonl"
    unreadable.write_text("", encoding="utf-8")
    unreadable.chmod(0o000)
    try:
        if os.geteuid() != 0:
            with pytest.raises(BootLedgerCorruptError, match="unreadable"):
                reserve_boot_attempt(unreadable, now_utc=now, card="702", run_key="r", machine_type="L4", backend="cli")
    finally:
        unreadable.chmod(0o600)

    # 5. Unified-schema sibling-tool `boot_attempt` JSONL line counts & enforces cooldown!
    sibling_jsonl = tmp_path / "sibling.jsonl"
    sibling_jsonl.write_text(
        json.dumps(
            {
                "event": "boot_attempt",
                "ts_utc": (now - timedelta(minutes=10)).isoformat(),
                "card_id": "943",
                "accelerator": "A100",
                "transport": "public_api",
                "attempt_id": "sib-943-1",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(BootCooldownActiveError):
        reserve_boot_attempt(sibling_jsonl, now_utc=now, card="702", run_key="r", machine_type="L4", backend="public_api")

    # 6. Concurrent threads racing under `fcntl.flock` -> exactly 1 succeeds, 1 blocked by cooldown!
    race_ledger = tmp_path / "race.jsonl"
    race_ledger.write_text("", encoding="utf-8")
    barrier = threading.Barrier(2)
    outcomes: list[str] = []
    out_lock = threading.Lock()

    def _worker(idx: int) -> None:
        barrier.wait(timeout=5.0)
        try:
            reserve_boot_attempt(
                race_ledger,
                now_utc=now,
                card="702",
                run_key=f"race-{idx}",
                machine_type="L4",
                backend="public_api",
            )
            with out_lock:
                outcomes.append("ok")
        except BootCooldownActiveError:
            with out_lock:
                outcomes.append("cooldown")

    t1 = threading.Thread(target=_worker, args=(1,))
    t2 = threading.Thread(target=_worker, args=(2,))
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)
    assert sorted(outcomes) == ["cooldown", "ok"]

    # 6b. Deterministic EXCLUSIVE lock (`LOCK_EX`) verification: holding `LOCK_SH` on the canonical
    # lock file MUST block `check_boot_allowed` until released (kills `LOCK_EX -> LOCK_SH` mutation 100%!).
    import fcntl
    from scripts.r33_colab.runner.boot_ledger import boot_ledger_lock_path, check_boot_allowed

    lock_file = boot_ledger_lock_path(race_ledger)
    sh_fd = os.open(str(lock_file), os.O_CREAT | os.O_RDWR, 0o600)
    entered = threading.Event()
    finished = threading.Event()
    err_box: list[BaseException] = []

    def _blocked_reader() -> None:
        entered.set()
        try:
            check_boot_allowed(race_ledger, now_utc=now + timedelta(hours=1))
        except BaseException as exc:  # pragma: no cover - surfaced below
            err_box.append(exc)
        finally:
            finished.set()

    try:
        fcntl.flock(sh_fd, fcntl.LOCK_SH)
        t_ex = threading.Thread(target=_blocked_reader)
        t_ex.start()
        assert entered.wait(timeout=2.0) is True
        # While LOCK_SH is held by another fd, LOCK_EX MUST NOT proceed!
        assert finished.wait(timeout=0.2) is False, "boot_ledger lock is NOT exclusive (LOCK_EX)!"
    finally:
        fcntl.flock(sh_fd, fcntl.LOCK_UN)
        os.close(sh_fd)
    assert finished.wait(timeout=5.0) is True
    t_ex.join(timeout=5.0)
    assert err_box == []

    # 7. Default path resolution (read-only!) points to sibling `colab-mining/work/boot_attempts.jsonl`
    monkeypatch.delenv("R33_COLAB_BOOT_ATTEMPTS_LEDGER", raising=False)
    default_p = default_shared_boot_ledger_path()
    assert default_p.parts[-3:] == ("colab-mining", "work", "boot_attempts.jsonl")
    assert resolve_boot_attempts_ledger_path(None, env={}) == default_p


def test_wei_1226_rule4_forces_colab_cli_assign_retries_zero_and_rejects_nonzero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Wei 12/26 AQ Rule 4: Every `colab` subprocess call forces `COLAB_CLI_ASSIGN_RETRIES='0'` (overriding parent env),
    and `assign_retries != 0` is rejected on both `ColabTransport` and `RunnerConfig`.
    """
    monkeypatch.setenv("COLAB_CLI_ASSIGN_RETRIES", "5")
    t = ColabTransport(colab_bin="colab")
    built_env = t._build_cli_env()
    assert built_env["COLAB_CLI_ASSIGN_RETRIES"] == "0"

    seen_envs: list[dict[str, str]] = []

    def fake_run(cmd: list[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        seen_envs.append(dict(kwargs.get("env") or {}))
        return subprocess.CompletedProcess(cmd, returncode=0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)
    t._cli(["sessions"])
    assert seen_envs and seen_envs[0]["COLAB_CLI_ASSIGN_RETRIES"] == "0"

    # Non-zero assign_retries rejected fail-closed!
    with pytest.raises(ValueError, match="wei_1226_aq_requires_0"):
        ColabTransport(assign_retries=1)

    cfg, _, _, _, _, _ = _build_fixture(tmp_path)
    from dataclasses import replace

    with pytest.raises(ValueError, match="wei_1226_aq_requires_0"):
        replace(cfg, assign_retries=1)


@pytest.mark.parametrize(
    ("signal_payload", "expected_signal"),
    [
        ("HTTP 403 Forbidden: account blocked", "http_403"),
        ('{"outcome": 5, "error": "assignment refused"}', "outcome_5"),
        ("Runtime assignment rejected due to Suspected Abusive Activity", "suspected_abusive_activity"),
        ("INVALID_ARGUMENT: INELIGIBLE_RUNTIME_SPEC for account", "INELIGIBLE_RUNTIME_SPEC"),
    ],
)
def test_wei_1226_rule5_immediate_global_stop_on_abuse_signals_and_blocks_subsequent_runs(
    tmp_path: Path, signal_payload: str, expected_signal: str
) -> None:
    """Wei 12/26 AQ Rule 5:
    Any of 403 / `outcome: 5` / `suspected abusive activity` / `INELIGIBLE_RUNTIME_SPEC` in `public_api`
    OR `cli` mode immediately marks BLOCKED in `boot_attempts.jsonl`, stops with `BootAbuseBlockedError`
    (no retries), and blocks subsequent runs fail-closed (0 boot requests) until explicitly cleared!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed

    # 1. Public API path
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_fail_http_status = 403 if expected_signal == "http_403" else 400
    api_state.post_fail_http_message = signal_payload
    shared_ledger = tmp_path / "shared_abuse.jsonl"
    shared_ledger.write_text("", encoding="utf-8")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg = replace(cfg, boot_attempts_ledger=shared_ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(BootAbuseBlockedError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-abuse-pub")
    assert exc_info.value.abuse_signal == expected_signal
    assert any(a.code == "boot_abuse_blocked" for a in runner.alerts)

    # Subsequent run 2 hours later (past cooldown!) MUST STILL BE BLOCKED with 0 POST calls!
    clock.advance(7200.0)
    grant2 = AuthGrant(
        grant_id="grant-after-block",
        run_key=cfg.run_key,
        request_sha256=cfg.request_sha256,
        authorized_by="Wei",
        authorized_at=clock.now().isoformat(),
    )
    with pytest.raises(BootAbuseBlockedError, match="unresolved_global_block"):
        runner.run(auth_grant=grant2, stage_items=stage_items, session_name="sv-abuse-pub-2")
    assert len(api_state.post_calls) == 1  # ZERO 2nd POST!
    assert grant2.consumed is False

    # 2. Legacy CLI path also triggers immediate BLOCKED (zero retries!)
    cli_ledger = tmp_path / "cli_abuse.jsonl"
    cli_ledger.write_text("", encoding="utf-8")
    cfg_cli = replace(cfg, boot_backend="cli", run_key="r33-cli-abuse", boot_attempts_ledger=cli_ledger)
    grant_cli = AuthGrant(
        grant_id="grant-cli-abuse",
        run_key=cfg_cli.run_key,
        request_sha256=cfg_cli.request_sha256,
        authorized_by="Wei",
        authorized_at=clock.now().isoformat(),
    )

    class _AbuseCliTransport(ColabTransport):
        def __init__(self) -> None:
            super().__init__()
            self.new_calls = 0

        def list_session_entries(self) -> list[Any]:
            return []

        def list_sessions(self) -> list[str]:
            return []

        def query_usage(self) -> ColabUsageSnapshot:
            return ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0)

        def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
            self.new_calls += 1
            raise TransportError(f"colab_new_failed:1:{signal_payload}")

    t_cli = _AbuseCliTransport()
    r_cli = R33ColabRunner(
        config=cfg_cli,
        transport=t_cli,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
    )
    with pytest.raises(BootAbuseBlockedError) as cli_exc:
        r_cli.run(auth_grant=grant_cli, stage_items=stage_items, session_name="sv-abuse-cli")
    assert cli_exc.value.abuse_signal == expected_signal
    assert t_cli.new_calls == 1  # Zero retries!
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(cli_ledger, now_utc=clock.now() + timedelta(hours=3))


# ---------------------------------------------------------------------------
# 14. CR r2 Non-Blocking Suggestions (S1, S3, S4)
# ---------------------------------------------------------------------------


def test_r2_s1_failure_after_create_runtime_before_active_session_immediately_deletes_vm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r2 S1: If failure or signal occurs between `create_runtime` returning a VM and `sessions.json` /
    `active_session` finishing write, runner immediately calls `_stop_and_verify_public_api_gone`!
    """
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )

    def boom_register(*args: Any, **kwargs: Any) -> None:
        raise OSError("disk_full_writing_sessions_json")

    monkeypatch.setattr(runner, "_apply_public_api_runtime_registration", boom_register)
    with pytest.raises(OSError, match="disk_full_writing_sessions_json"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-s1-crash")

    rt_id = api_state.post_calls[0]["runtimeId"]
    assert api_state.delete_calls == [rt_id]
    assert not api_state.runtimes
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is True


def test_r2_s3_watchdog_state_flock_prevents_concurrent_ready_bit_lost_update(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r2 S3: Concurrent updates to `detached_ready_at` and `launchagent_ready_at` under `fcntl.flock`
    NEVER overwrite each other's ready bit!
    """
    from scripts.r33_colab.runner import public_api_watchdog as wd_mod

    run_dir = tmp_path / "runs" / "s3-flock"
    wd_ledger = tmp_path / "s3_boot_attempts.jsonl"
    wd_ledger.write_text("", encoding="utf-8")
    st_path = arm_watchdog_state(
        run_dir=run_dir,
        run_key="s3-flock",
        session_name="sv-s3",
        runtime_id="sv-r33-s3flock",
        boot_requested_at_utc=datetime.now(timezone.utc),
        boot_attempts_ledger=wd_ledger,
    )

    # Inject a tiny sleep inside load_watchdog_state to maximize race window if flock were missing!
    orig_load = wd_mod.load_watchdog_state

    def slow_load(p: Path) -> dict[str, Any]:
        doc = orig_load(p)
        time.sleep(0.03)
        return doc

    monkeypatch.setattr(wd_mod, "load_watchdog_state", slow_load)

    barrier = threading.Barrier(2)

    def _set_field(key: str, val: str) -> None:
        barrier.wait(timeout=5.0)
        wd_mod._update_watchdog_state_fields(st_path, {key: val})

    t1 = threading.Thread(target=_set_field, args=("detached_ready_at", "2026-12-26T02:00:01+00:00"))
    t2 = threading.Thread(target=_set_field, args=("launchagent_ready_at", "2026-12-26T02:00:02+00:00"))
    t1.start()
    t2.start()
    t1.join(timeout=10.0)
    t2.join(timeout=10.0)

    final_doc = orig_load(st_path)
    assert final_doc["detached_ready_at"] == "2026-12-26T02:00:01+00:00"
    assert final_doc["launchagent_ready_at"] == "2026-12-26T02:00:02+00:00"


def test_r2_s4_watchdog_persists_triggered_deleted_status_before_launchctl_bootout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r2 S4: `execute_force_delete_for_state` writes `triggered_deleted` status to disk BEFORE calling
    `uninstall_launchd_plist` (`launchctl bootout`) so LaunchAgent cannot self-terminate before persisting!
    """
    from scripts.r33_colab.runner import public_api_watchdog as wd_mod

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    client = _make_api_client(api_state, clock)
    rt, _ = client.create_runtime(request_id="req-s4", runtime_id="sv-r33-s4order")
    run_dir = tmp_path / "runs" / "s4-order"
    wd_ledger = tmp_path / "s4_boot_attempts.jsonl"
    wd_ledger.write_text("", encoding="utf-8")
    st_path = arm_watchdog_state(
        run_dir=run_dir,
        run_key="s4-order",
        session_name="sv-s4",
        runtime_id=rt.endpoint,
        boot_requested_at_utc=clock.now() - timedelta(hours=4),
        boot_attempts_ledger=wd_ledger,
        max_runtime_s=3 * 3600,
    )
    plist_file = tmp_path / "LaunchAgents" / "com.stockvision.test.plist"
    plist_file.parent.mkdir(parents=True, exist_ok=True)
    plist_file.write_text("dummy", encoding="utf-8")
    wd_mod._update_watchdog_state_fields(
        st_path,
        {"launchd_label": "com.stockvision.test", "launchd_plist_path": str(plist_file)},
    )

    observed_at_bootout: list[dict[str, Any]] = []

    def spy_uninstall(plist_path: Any, *, label: str | None = None, unload_with_launchctl: bool = False) -> None:
        # Read disk state AT THE EXACT MOMENT `launchctl bootout` is called!
        observed_at_bootout.append(load_watchdog_state(st_path))

    monkeypatch.setattr(wd_mod, "uninstall_launchd_plist", spy_uninstall)
    res = wd_mod.execute_force_delete_for_state(
        st_path,
        api_client=client,
        max_attempts=3,
        backoff_s=(0.0,),
        sleep_fn=clock.sleep,
        now_fn=clock.now,
        notify_fn=lambda *_: False,
        unload_with_launchctl=True,
    )
    assert res["verified"] is True
    assert len(observed_at_bootout) == 1
    assert observed_at_bootout[0]["status"] == "triggered_deleted"
    assert observed_at_bootout[0]["disarmed"] is True
    assert observed_at_bootout[0]["delete_verified"] is True


# ---------------------------------------------------------------------------
# 15. CR r3 Mandatory Fixes (F1, F2, F3, F4, F5) + 4 Missing Mutation Gaps
# ---------------------------------------------------------------------------


def test_r3_f1_shared_ledger_contract_fixture_lock_filename_duplicate_id_and_boot_card_id(
    tmp_path: Path,
) -> None:
    """CR r3 F1:
    - Canonical shared lock filename is `<ledger_filename>.lock` (`boot_attempts.jsonl.lock`, NOT hidden `.boot_attempts...`).
    - Shared contract fixture `boot_attempts_contract_sample.jsonl` validates 8/day cap, 30-min cooldown,
      `global_block`, `global_block_cleared` (with `approval_text`), and `boot_result` non-counting.
    - Duplicate `attempt_id` on `boot_attempt` fails closed (`BootLedgerCorruptError`).
    - CLI `--boot-card-id` wires cleanly into `RunnerConfig.boot_card_id` and writes `card_id` to ledger.
    """
    from scripts.r33_colab.runner.boot_ledger import (
        BootAbuseBlockedError,
        BootCooldownActiveError,
        BootDailyCapExceededError,
        BootLedgerCorruptError,
        boot_ledger_lock_path,
        check_boot_allowed,
        clear_global_block,
        record_boot_abuse_block,
        reserve_boot_attempt,
    )

    fixture_path = Path(__file__).parent / "fixtures" / "boot_attempts_contract_sample.jsonl"
    assert fixture_path.is_file()
    fixture_lines = [ln for ln in fixture_path.read_text(encoding="utf-8").splitlines() if ln.strip()]

    # Copy fixture into tmp_path so we never mutate the repo fixture file
    work_ledger = tmp_path / "boot_attempts.jsonl"
    assert boot_ledger_lock_path(work_ledger) == tmp_path / "boot_attempts.jsonl.lock"
    assert not boot_ledger_lock_path(work_ledger).name.startswith(".")

    # Case A: First 9 lines end with `global_block` (after 4 attempts) -> MUST block!
    work_ledger.write_text("\n".join(fixture_lines[:9]) + "\n", encoding="utf-8")
    with pytest.raises(BootAbuseBlockedError, match="unresolved_global_block"):
        check_boot_allowed(work_ledger, now_utc=datetime(2026, 12, 26, 3, 0, 0, tzinfo=timezone.utc))
    assert (tmp_path / "boot_attempts.jsonl.lock").exists()
    assert not (tmp_path / ".boot_attempts.jsonl.lock").exists()

    # Case B: First 10 lines include `global_block_cleared` with approval_text -> unblocked;
    # at 02:09Z (39 min after sample-att-04 at 01:30Z) -> blocked by 40-min cooldown!
    work_ledger.write_text("\n".join(fixture_lines[:10]) + "\n", encoding="utf-8")
    with pytest.raises(BootCooldownActiveError):
        check_boot_allowed(work_ledger, now_utc=datetime(2026, 12, 26, 2, 10, 0, tzinfo=timezone.utc) - timedelta(minutes=1))
    # At 02:11Z (41 min after 01:30Z) -> allowed, count == 4 (boot_result & global_block & cleared NOT counted)!
    snap_after_clear = check_boot_allowed(work_ledger, now_utc=datetime(2026, 12, 26, 2, 11, 0, tzinfo=timezone.utc))
    assert snap_after_clear.attempts_today == 4

    # Case C: Full fixture has 8 `boot_attempt`s on 2026-12-26 (Taipei) -> allowed under 18/day, blocked when daily_cap=8!
    work_ledger.write_text("\n".join(fixture_lines) + "\n", encoding="utf-8")
    with pytest.raises(BootDailyCapExceededError, match="attempts_today=8"):
        check_boot_allowed(work_ledger, now_utc=datetime(2026, 12, 26, 6, 0, 0, tzinfo=timezone.utc), daily_cap=8)

    # Case D: Duplicate `attempt_id` on `boot_attempt` MUST fail closed!
    dup_ledger = tmp_path / "dup_attempts.jsonl"
    dup_ledger.write_text("\n".join(fixture_lines[:2]) + "\n", encoding="utf-8")
    with pytest.raises(BootLedgerCorruptError, match="duplicate_attempt_id"):
        reserve_boot_attempt(
            dup_ledger,
            now_utc=datetime(2026, 12, 26, 2, 0, 0, tzinfo=timezone.utc),
            card_id="702",
            accelerator="L4",
            transport="public_api",
            attempt_id="sample-att-01",
        )
    # Also test duplicate already on disk fails closed on read!
    dup_ledger.write_text(fixture_lines[0] + "\n" + fixture_lines[0] + "\n", encoding="utf-8")
    with pytest.raises(BootLedgerCorruptError, match="duplicate_attempt_id"):
        check_boot_allowed(dup_ledger, now_utc=datetime(2026, 12, 26, 2, 0, 0, tzinfo=timezone.utc))

    # Case E: `clear_global_block` helper requires non-empty `approval_text` and clears block cleanly.
    clr_ledger = tmp_path / "clear_test.jsonl"
    clr_ledger.write_text("", encoding="utf-8")
    record_boot_abuse_block(
        clr_ledger,
        now_utc=datetime(2026, 12, 26, 1, 0, 0, tzinfo=timezone.utc),
        card_id="702",
        accelerator="L4",
        transport="public_api",
        abuse_signal="http_403",
        reason="http_403:test",
    )
    with pytest.raises(ValueError, match="approval_text_must_be_non_empty"):
        clear_global_block(
            clr_ledger,
            now_utc=datetime(2026, 12, 26, 1, 5, 0, tzinfo=timezone.utc),
            card_id="702",
            approval_text="   ",
        )
    clear_global_block(
        clr_ledger,
        now_utc=datetime(2026, 12, 26, 1, 5, 0, tzinfo=timezone.utc),
        card_id="702",
        approval_text="Wei 12/26 approved resume",
    )
    snap_unblocked = check_boot_allowed(clr_ledger, now_utc=datetime(2026, 12, 26, 1, 10, 0, tzinfo=timezone.utc))
    assert snap_unblocked.unresolved_block is None
    assert snap_unblocked.attempts_today == 0

    # Case F: CLI `--boot-card-id` parses cleanly.
    parser = build_arg_parser()
    parsed = parser.parse_args(
        [
            "--runs-root",
            str(tmp_path),
            "--run-key",
            "rk-card",
            "--stage",
            "shadow_a",
            "--boot-card-id",
            "702",
            "--check-budget-only",
        ]
    )
    assert parsed.boot_card_id == "702"


@pytest.mark.parametrize(
    ("real_cli_stderr", "expected_signal"),
    [
        (
            "POST#1\n"
            "ColabRequestError: Failed to issue request POST \n"
            "https://colab.research.google.com/tun/m/assign?nbh=b58b62c6_5a32_4965_a33b_78b9e\n"
            "7f1e1dc........&variant=GPU&accelerator=L4: Forbidden (Run 'colab \n"
            "test-public-api' or 'colab whoami' to check auth access)\n",
            "colab_cli_forbidden",
        ),
        (
            "ColabRequestError: Failed to issue request GET \n"
            "https://colab.research.google.com/tun/m/assign?nbh=227ab423_c6f8_45b0_9cf7_dddbe\n"
            "950e2dc........&variant=GPU&accelerator=L4: Forbidden (Run 'colab \n"
            "test-public-api' or 'colab whoami' to check auth access)\n",
            "colab_cli_forbidden",
        ),
        (
            "ValidationError: 4 validation errors for PostAssignmentResponse\n"
            "accelerator\n"
            "  Field required [type=missing, input_value={'outcome': 5}, input_type=dict]\n",
            "outcome_5",
        ),
    ],
)
def test_r3_f2_real_google_colab_cli_403_multiline_and_single_quote_outcome5_trigger_global_block(
    tmp_path: Path, real_cli_stderr: str, expected_signal: str
) -> None:
    """CR r3 F2: Exact real `google-colab-cli 0.8.1` stderr outputs (80-col wrapped POST/GET Forbidden
    without literal '403', plus single-quoted `{'outcome': 5}`) trigger `BootAbuseBlockedError` AND
    persist `global_block` to `boot_attempts.jsonl`!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import (
        BootAbuseBlockedError,
        check_boot_allowed,
        detect_boot_abuse_signal,
    )

    assert detect_boot_abuse_signal(real_cli_stderr) == expected_signal

    clock = FakeClock()
    cli_ledger = tmp_path / "boot_attempts.jsonl"
    cli_ledger.write_text("", encoding="utf-8")
    cfg, stage_items, grant, _, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg_cli = replace(
        cfg,
        boot_backend="cli",
        run_key="r33-real-cli-403",
        boot_attempts_ledger=cli_ledger,
        boot_card_id="702",
    )
    grant_cli = AuthGrant(
        grant_id="grant-real-cli-403",
        run_key=cfg_cli.run_key,
        request_sha256=cfg_cli.request_sha256,
        authorized_by="Wei",
        authorized_at=clock.now().isoformat(),
    )

    class _RealCliErrTransport(ColabTransport):
        def _cli(self, cli_args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
            if cli_args and cli_args[0] == "new":
                return subprocess.CompletedProcess(
                    ["colab", *cli_args], returncode=1, stdout="", stderr=real_cli_stderr
                )
            if cli_args and cli_args[0] == "usage":
                return subprocess.CompletedProcess(
                    ["colab", *cli_args],
                    returncode=0,
                    stdout="Current balance: 2000.00 compute units\nUsage rate: 0.00/hr\nActive assignments: 0\n",
                    stderr="",
                )
            return subprocess.CompletedProcess(["colab", *cli_args], returncode=0, stdout="", stderr="")

    runner = R33ColabRunner(
        config=cfg_cli,
        transport=_RealCliErrTransport(),
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
    )
    with pytest.raises(BootAbuseBlockedError) as exc_info:
        runner.run(auth_grant=grant_cli, stage_items=stage_items, session_name="sv-real-cli-403")
    assert exc_info.value.abuse_signal == expected_signal

    # Shared ledger MUST have `global_block` persisted -> blocks subsequent boots!
    rows = [json.loads(ln) for ln in cli_ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(r.get("event") == "global_block" and r.get("card_id") == "702" for r in rows)
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(cli_ledger, now_utc=clock.now() + timedelta(hours=2))


def test_r3_f2_preflight_list_runtimes_403_and_mid_run_token_refresh_403_stop_vm_first_and_alert_on_write_fail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r3 F2:
    1. Pre-boot `list_runtimes()` returning 403 writes `global_block` and sends 0 `POST`s!
    2. Mid-run token refresh `GET` returning 403 STOPS THE VM FIRST (0 VMs left alive!) AND writes `global_block`!
    3. If writing `global_block` fails (unwritable ledger), NEVER swallows silently — emits loud
       `boot_ledger_block_persist_failed` alert stating 「封鎖沒有記到」!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed

    # 1. Pre-boot `list_runtimes()` 403 -> writes `global_block`, 0 POSTs!
    clock1 = FakeClock()
    api_state1 = FakePublicApiState(clock1, token_ttl_s=3600.0)
    ledger1 = tmp_path / "ledger_preflight_403.jsonl"
    ledger1.write_text("", encoding="utf-8")
    cfg1, items1, grant1, store1, shim1, prod1 = _build_fixture(tmp_path / "p1")
    cfg1 = replace(cfg1, boot_attempts_ledger=ledger1, boot_card_id="702")
    client1 = _make_api_client(api_state1, clock1)

    def boom_list_403() -> list[dict[str, Any]]:
        raise PublicApiHttpError("public_api_http_403:GET /v1beta/runtimes:suspected abusive activity", status_code=403)

    client1.list_runtimes = boom_list_403  # type: ignore[method-assign]
    r1 = R33ColabRunner(
        config=cfg1,
        transport=FaithfulFakeColabCliTransport(
            api_state=api_state1, sessions_store_path=store1, clock=clock1,
            default_shim_sha256=shim1, default_producer_sha=prod1,
        ),
        sleep_fn=clock1.sleep,
        monotonic_fn=clock1.monotonic,
        now_fn=clock1.now,
        public_api_client=client1,
    )
    with pytest.raises(BootAbuseBlockedError):
        r1.run(auth_grant=grant1, stage_items=items1, session_name="sv-pre-403")
    assert api_state1.post_calls == []
    assert grant1.consumed is False
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger1, now_utc=clock1.now() + timedelta(hours=2))

    # 2. Mid-run token refresh `GET` returns 403 -> STOPS VM FIRST (0 VMs alive!) AND writes `global_block`!
    clock2 = FakeClock()
    api_state2 = FakePublicApiState(clock2, token_ttl_s=12 * 60.0)  # Refresh triggers after 1st 5-min poll!
    ledger2 = tmp_path / "ledger_midrun_403.jsonl"
    ledger2.write_text("", encoding="utf-8")
    cfg2, items2, grant2, store2, shim2, prod2 = _build_fixture(tmp_path / "p2")
    cfg2 = replace(cfg2, boot_attempts_ledger=ledger2, boot_card_id="702", poll_interval_seconds=300.0)
    t2 = FaithfulFakeColabCliTransport(
        api_state=api_state2, sessions_store_path=store2, clock=clock2,
        default_shim_sha256=shim2, default_producer_sha=prod2,
    )
    t2.status_poll_sequence = [
        {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
        {"state": "running", "completed_tasks": ["w1"], "outbox_files": []},
        {"state": "completed", "completed_tasks": ["all"], "outbox_files": []},
    ]
    # Inject 403 on the VERY FIRST `GET /v1beta/runtimes/{id}` (which is the mid-run token refresh!)
    api_state2.get_error_queue = [403]
    r2 = R33ColabRunner(
        config=cfg2,
        transport=t2,
        sleep_fn=clock2.sleep,
        monotonic_fn=clock2.monotonic,
        now_fn=clock2.now,
        public_api_client=_make_api_client(api_state2, clock2),
    )
    with pytest.raises(BootAbuseBlockedError):
        r2.run(auth_grant=grant2, stage_items=items2, session_name="sv-mid-403")
    # VM MUST HAVE BEEN STOPPED FIRST (0 VMs left alive!) AND `global_block` persisted!
    assert len(api_state2.delete_calls) == 1
    assert not api_state2.runtimes
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger2, now_utc=clock2.now() + timedelta(hours=2))

    # 3. Block write failure MUST emit loud `boot_ledger_block_persist_failed` alert with 「封鎖沒有記到」!
    clock3 = FakeClock()
    api_state3 = FakePublicApiState(clock3, token_ttl_s=3600.0)
    api_state3.post_fail_http_status = 403
    ledger3 = tmp_path / "ledger_write_fail.jsonl"
    ledger3.write_text("", encoding="utf-8")
    cfg3, items3, grant3, store3, shim3, prod3 = _build_fixture(tmp_path / "p3")
    cfg3 = replace(cfg3, boot_attempts_ledger=ledger3, boot_card_id="702")

    # Make ledger unwritable ONLY when recording outcome/block (after reserve_boot_attempt succeeded)
    import scripts.r33_colab.runner.runner as runner_mod

    def fail_outcome_write(*args: Any, **kwargs: Any) -> None:
        raise OSError("simulated_readonly_filesystem")

    monkeypatch.setattr(runner_mod, "record_boot_attempt_outcome", fail_outcome_write)
    r3 = R33ColabRunner(
        config=cfg3,
        transport=FaithfulFakeColabCliTransport(
            api_state=api_state3, sessions_store_path=store3, clock=clock3,
            default_shim_sha256=shim3, default_producer_sha=prod3,
        ),
        sleep_fn=clock3.sleep,
        monotonic_fn=clock3.monotonic,
        now_fn=clock3.now,
        public_api_client=_make_api_client(api_state3, clock3),
    )
    with pytest.raises(BootAbuseBlockedError, match="封鎖沒有記到"):
        r3.run(auth_grant=grant3, stage_items=items3, session_name="sv-write-fail-403")
    persist_alerts = [a for a in r3.alerts if a.code == "boot_ledger_block_persist_failed"]
    assert len(persist_alerts) == 1
    assert "封鎖沒有記到" in persist_alerts[0].message


@pytest.mark.parametrize("backend", ["cli", "public_api"])
def test_r3_f3_missing_boot_ledger_file_fails_closed_without_auto_creating_for_both_backends(
    tmp_path: Path, backend: str
) -> None:
    """CR r3 F3: Missing `boot_attempts.jsonl` (even when parent dir exists!) fails closed with
    `BootLedgerCorruptError('boot_ledger_missing:...')`, NEVER auto-creates the file, sends 0 boot
    requests, and does NOT consume `auth_grant`!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootLedgerCorruptError, check_boot_allowed

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    missing_ledger = tmp_path / "nonexistent_boot_attempts.jsonl"
    assert not missing_ledger.exists()
    with pytest.raises(BootLedgerCorruptError, match="boot_ledger_missing"):
        check_boot_allowed(missing_ledger, now_utc=clock.now())
    assert not missing_ledger.exists()

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg_m = replace(cfg, boot_backend=backend, boot_attempts_ledger=missing_ledger)  # type: ignore[arg-type]

    cli_calls: list[str] = []

    class _SpyCliTransport(ColabTransport):
        def list_session_entries(self) -> list[Any]:
            cli_calls.append("sessions")
            return []

        def list_sessions(self) -> list[str]:
            cli_calls.append("sessions")
            return []

        def query_usage(self) -> ColabUsageSnapshot:
            cli_calls.append("usage")
            return ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0)

        def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
            cli_calls.append("new")
            return {"session_name": session_name}

    transport: ColabTransport = (
        FaithfulFakeColabCliTransport(
            api_state=api_state, sessions_store_path=sessions_store, clock=clock,
            default_shim_sha256=shim_sha, default_producer_sha=prod_sha,
        )
        if backend == "public_api"
        else _SpyCliTransport()
    )
    runner = R33ColabRunner(
        config=cfg_m,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock) if backend == "public_api" else None,
    )
    with pytest.raises(BootLedgerCorruptError, match="boot_ledger_missing"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name=f"sv-missing-{backend}")

    assert not missing_ledger.exists()  # NEVER auto-created!
    assert api_state.post_calls == []
    assert "new" not in cli_calls
    assert grant.consumed is False


def test_r3_f4_legacy_cli_blocked_before_colab_sessions_when_public_api_vm_still_active(
    tmp_path: Path,
) -> None:
    """CR r3 F4 exact Claude repro:
    Public API VM crashes after boot (`active_session` with `boot_backend='public_api'` + armed
    `public_api_watchdog.json`). 32 minutes later a different `run_key` in the same `runs_root`
    starts in legacy `cli` mode -> MUST abort BEFORE `colab sessions`: 0 commands sent, grant unconsumed!
    """
    from dataclasses import replace

    clock = FakeClock()
    cfg_base, stage_items, _, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)

    # Simulate crashed Public API run still alive in the same `runs_root`!
    api_run_dir = cfg_base.runs_root / "r33-crashed-api-run"
    api_run_dir.mkdir(parents=True, exist_ok=True)
    wd_ledger = tmp_path / "r3_f4_wd_ledger.jsonl"
    wd_ledger.write_text("", encoding="utf-8")
    arm_watchdog_state(
        run_dir=api_run_dir,
        run_key="r33-crashed-api-run",
        session_name="sv-api-alive",
        runtime_id="sv-r33-alive99",
        boot_requested_at_utc=clock.now(),
        boot_attempts_ledger=wd_ledger,
        max_runtime_s=3 * 3600,
    )
    (api_run_dir / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "r33-crashed-api-run",
                "stage": "shadow_a",
                "cumulative_cu": 0.0,
                "monthly_cu": {},
                "active_session": {
                    "session_name": "sv-api-alive",
                    "boot_backend": "public_api",
                    "runtime_id": "sv-r33-alive99",
                    "started_at_iso": clock.now().isoformat(),
                },
                "pending_session": None,
            }
        ),
        encoding="utf-8",
    )

    # 32 minutes later (past cooldown!), a different run_key starts in `cli` mode!
    clock.advance(32 * 60.0)
    cfg_cli = replace(cfg_base, boot_backend="cli", run_key="r33-cli-intruder")
    grant_cli = AuthGrant(
        grant_id="grant-cli-f4",
        run_key=cfg_cli.run_key,
        request_sha256=cfg_cli.request_sha256,
        authorized_by="Wei",
        authorized_at=clock.now().isoformat(),
    )

    sent_commands: list[str] = []

    class _ZeroCmdSpyTransport(ColabTransport):
        def list_session_entries(self) -> list[Any]:
            sent_commands.append("sessions")
            return []

        def list_sessions(self) -> list[str]:
            sent_commands.append("sessions")
            return []

        def query_usage(self) -> ColabUsageSnapshot:
            sent_commands.append("usage")
            return ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0)

        def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
            sent_commands.append("new")
            return {"session_name": session_name}

    runner_cli = R33ColabRunner(
        config=cfg_cli,
        transport=_ZeroCmdSpyTransport(),
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
    )
    with pytest.raises(RunnerError, match="cli_mode_blocked_active_public_api_vm_present"):
        runner_cli.run(auth_grant=grant_cli, stage_items=stage_items, session_name="sv-cli-intruder")

    # CRITICAL F4 assertion: ZERO commands sent (not even `colab sessions`!) and grant NOT consumed!
    assert sent_commands == []
    assert grant_cli.consumed is False
    assert any(a.code == "cli_blocked_by_active_public_api_vm" for a in runner_cli.alerts)


def test_r3_f5_settle_closed_session_s3c3_exact_math_cli_and_all_4_counterexamples(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r3 F5 (Claude's 7-point spec on Card #702):
    - Happy path with exact `s3c3` timestamps (`19:03:24Z` -> `20:06:00Z`, evidence delta `2.81 CU`)
      computes `~2.8483 CU`, writes `closed_session_settled` with separate `stopped_at` & real `settled_at`,
      `evidence_sha256`, `formula`, clears ONLY `s3c3` (leaves sibling untouched), and works via CLI!
    - Counter-example (a): remote VM still alive -> fails closed!
    - Counter-example (b): invalid `stopped_at` (`<= started_at` or `> now_utc` or naive) -> fails closed!
    - Counter-example (c): evidence `session_name` mismatch -> fails closed!
    - Counter-example (d): running settle TWICE -> idempotent `already_settled`, 0 double charge!
    """
    from scripts.r33_colab.runner.cli import main as cli_main
    from scripts.r33_colab.runner.runner import settle_closed_session

    runs_root = tmp_path / "runs"
    s3c3_dir = runs_root / "shadow-a-s3c3"
    s3c3_dir.mkdir(parents=True, exist_ok=True)
    other_dir = runs_root / "shadow-a-other"
    other_dir.mkdir(parents=True, exist_ok=True)
    other_state_orig = json.dumps(
        {
            "run_key": "shadow-a-other",
            "stage": "shadow_a",
            "cumulative_cu": 12.34,
            "monthly_cu": {"2026-12": 12.34},
            "active_session": {"session_name": "sv-other-untouched", "started_at_iso": "2026-12-25T00:00:00+00:00"},
            "pending_session": None,
        },
        sort_keys=True,
    )
    (other_dir / "session_state.json").write_text(other_state_orig, encoding="utf-8")

    s3c3_initial_state = {
        "run_key": "shadow-a-s3c3",
        "stage": "shadow_a",
        "cumulative_cu": 0.0,
        "monthly_cu": {"2026-12": 0.0},
        "active_session": {
            "session_name": "sv-r33-s3c3",
            "started_at_iso": "2026-12-24T19:03:24+00:00",
            "session_month": "2026-12",
            "prior_cumulative_cu": 0.0,
            "prior_month_cu": 0.0,
        },
        "pending_session": None,
    }
    (s3c3_dir / "session_state.json").write_text(json.dumps(s3c3_initial_state), encoding="utf-8")

    ev_json = tmp_path / "s3c3_stop_evidence.json"
    ev_json.write_text(
        json.dumps(
            {
                "session_name": "sv-r33-s3c3",
                "stopped": True,
                "stopped_at": "2026-12-24T20:06:00+00:00",
                "active_assignments": 0,
                "balance_before_cu": 2287.23,
                "balance_after_cu": 2284.42,
            }
        ),
        encoding="utf-8",
    )
    ev_wrong_session = tmp_path / "wrong_session_evidence.json"
    ev_wrong_session.write_text(
        json.dumps({"session_name": "sv-some-other-session", "stopped": True, "usage_delta_cu": 2.81}),
        encoding="utf-8",
    )

    real_now = datetime(2026, 12, 26, 4, 30, 0, tzinfo=timezone.utc)

    class _RemoteMockTransport(ColabTransport):
        def __init__(self, *, sessions: list[str], aa: int | None) -> None:
            super().__init__()
            self._sessions = list(sessions)
            self._aa = aa

        def list_session_entries(self) -> list[Any]:
            from scripts.r33_colab.runner.transport import ColabSessionEntry

            return [ColabSessionEntry(identifier=s, is_unnamed_orphan=False) for s in self._sessions]

        def query_usage(self) -> ColabUsageSnapshot:
            return ColabUsageSnapshot(remaining_cu=2279.90, active_assignments=self._aa)

    # Counter-example (a): Remote VM still alive -> fails closed!
    # Independently test BOTH `live_entries != []` (even if usage reports aa=0) AND `aa > 0`!
    with pytest.raises(RunnerError, match="settle_remote_vm_still_active"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3",
            stopped_at="2026-12-24T20:06:00Z",
            evidence_path=ev_json,
            transport=_RemoteMockTransport(sessions=["sv-still-running"], aa=0),
            now_fn=lambda: real_now,
        )
    with pytest.raises(RunnerError, match="settle_remote_vm_still_active"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3",
            stopped_at="2026-12-24T20:06:00Z",
            evidence_path=ev_json,
            transport=_RemoteMockTransport(sessions=[], aa=1),
            now_fn=lambda: real_now,
        )

    # Counter-example (b): Invalid `stopped_at` (<= started_at, > now_utc, or missing tz) -> fails closed!
    clean_t = _RemoteMockTransport(sessions=[], aa=0)
    with pytest.raises(ValueError, match="settle_stopped_at_not_after_started_at"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3",
            stopped_at="2026-12-24T19:03:24Z",
            evidence_path=ev_json,
            transport=clean_t,
            now_fn=lambda: real_now,
        )
    with pytest.raises(ValueError, match="settle_stopped_at_in_future"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3",
            stopped_at="2026-12-26T05:00:00Z",
            evidence_path=ev_json,
            transport=clean_t,
            now_fn=lambda: real_now,
        )
    with pytest.raises(ValueError, match="stopped_at_missing_timezone"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3",
            stopped_at="2026-12-24T20:06:00",
            evidence_path=ev_json,
            transport=clean_t,
            now_fn=lambda: real_now,
        )

    # Counter-example (c): Evidence `session_name` mismatch -> fails closed!
    with pytest.raises(ValueError, match="settle_evidence_session_name_mismatch"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3",
            stopped_at="2026-12-24T20:06:00Z",
            evidence_path=ev_wrong_session,
            transport=clean_t,
            now_fn=lambda: real_now,
        )

    # Happy path: settle `s3c3` cleanly!
    res = settle_closed_session(
        runs_root=runs_root,
        run_key="shadow-a-s3c3",
        stopped_at="2026-12-24T20:06:00Z",
        evidence_path=ev_json,
        transport=clean_t,
        now_fn=lambda: real_now,
    )
    assert res["ok"] is True
    assert res["status"] == "settled"
    assert res["already_settled"] is False
    # 3756s * 2.73 / 3600 = 2.8483 CU > 2.81 CU evidence delta!
    assert res["session_effective_cu"] == pytest.approx(2.8483, abs=1e-4)
    assert res["stopped_at"] == "2026-12-24T20:06:00+00:00"
    assert res["settled_at"] == real_now.isoformat()
    assert res["evidence_sha256"] == sha256_file(ev_json)
    assert "max(" in res["formula"]

    # State cleared ONLY for `s3c3`; sibling run untouched!
    s3c3_after = json.loads((s3c3_dir / "session_state.json").read_text(encoding="utf-8"))
    assert s3c3_after["active_session"] is None
    assert s3c3_after["cumulative_cu"] == pytest.approx(2.8483, abs=1e-4)
    assert s3c3_after["monthly_cu"]["2026-12"] == pytest.approx(2.8483, abs=1e-4)
    assert (other_dir / "session_state.json").read_text(encoding="utf-8") == other_state_orig

    # `cu_ledger.jsonl` has separate `stopped_at` & `settled_at`, `evidence_sha256`, `formula`!
    ledger_events = [json.loads(ln) for ln in (s3c3_dir / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert len(ledger_events) == 1
    assert ledger_events[0]["event"] == "closed_session_settled"
    assert ledger_events[0]["stopped_at"] == "2026-12-24T20:06:00+00:00"
    assert ledger_events[0]["settled_at"] == real_now.isoformat()
    assert ledger_events[0]["evidence_sha256"] == sha256_file(ev_json)

    # Counter-example (d): Re-running settle TWICE -> idempotent `already_settled`, ZERO double charge!
    res2 = settle_closed_session(
        runs_root=runs_root,
        run_key="shadow-a-s3c3",
        stopped_at="2026-12-24T20:06:00Z",
        evidence_path=ev_json,
        transport=clean_t,
        now_fn=lambda: real_now,
    )
    assert res2["ok"] is True
    assert res2["status"] == "already_settled"
    assert res2["already_settled"] is True
    assert res2["cu_added"] == 0.0
    assert res2["cumulative_cu"] == pytest.approx(2.8483, abs=1e-4)
    # Ledger did NOT get a duplicate charge event!
    ledger_events_after = [
        json.loads(ln) for ln in (s3c3_dir / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()
    ]
    assert len(ledger_events_after) == 1

    # Also verify CLI `--settle-closed-session` entrypoint with strict JSON evidence (incl. +08:00 tz match)
    # AND verify free-text/Markdown evidence is REJECTED fail-closed (CR r4.1 F6)!
    cli_run = runs_root / "shadow-a-cli-json"
    cli_run.mkdir(parents=True, exist_ok=True)
    (cli_run / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "shadow-a-cli-json",
                "stage": "shadow_a",
                "cumulative_cu": 1.0,
                "monthly_cu": {"2026-12": 1.0},
                "active_session": {
                    "session_name": "sv-cli-json-1",
                    "started_at_iso": "2026-12-24T19:00:00+00:00",
                    "session_month": "2026-12",
                    "prior_cumulative_cu": 1.0,
                    "prior_month_cu": 1.0,
                },
                "pending_session": None,
            }
        ),
        encoding="utf-8",
    )
    ev_md = tmp_path / "evidence.md"
    ev_md.write_text(
        "# Stop record\nSession `sv-cli-json-1` stopped cleanly.\nActive assignments: 0\n帳差 3.50 CU\n",
        encoding="utf-8",
    )
    with pytest.raises(RunnerError, match="settle_evidence_json_only_required"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-cli-json",
            stopped_at="2026-12-24T19:30:00Z",
            evidence_path=ev_md,
            transport=clean_t,
            now_fn=lambda: real_now,
        )

    ev_cli_json = tmp_path / "evidence_cli.json"
    ev_cli_json.write_text(
        json.dumps(
            {
                "session_name": "sv-cli-json-1",
                "stopped": True,
                # Equivalent instant in Asia/Taipei (+08:00) matching CLI `--stopped-at 2026-12-24T19:30:00Z`!
                "stopped_at": "2026-12-25T03:30:00+08:00",
                "active_assignments": 0,
                "usage_delta_cu": 3.50,
            }
        ),
        encoding="utf-8",
    )
    import scripts.r33_colab.runner.cli as cli_mod

    monkeypatch.setattr(cli_mod, "ColabTransport", lambda **kwargs: clean_t)
    rc = cli_main(
        [
            "--runs-root",
            str(runs_root),
            "--run-key",
            "shadow-a-cli-json",
            "--settle-closed-session",
            "--stopped-at",
            "2026-12-24T19:30:00Z",
            "--evidence",
            str(ev_cli_json),
        ],
        now_fn=lambda: real_now,
    )
    assert rc == 0
    cli_after = json.loads((cli_run / "session_state.json").read_text(encoding="utf-8"))
    assert cli_after["active_session"] is None
    # Evidence delta 3.50 > wall_cu 1.365 -> 1.0 + 3.50 = 4.50 CU!
    assert cli_after["cumulative_cu"] == pytest.approx(4.5, abs=1e-4)


# ---------------------------------------------------------------------------
# 16. Close ALL 4 Missing Mutation Tests from Claude r3 CR (`mut.py` A, B, D, E)
# ---------------------------------------------------------------------------


def test_r3_mut_gap1_run_colab_new_isolated_forces_assign_retries_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """r3 CR Mutation Gap #1 (`A_new_env_retries`): `_run_colab_new_isolated` (the real `colab new` path!)
    MUST pass `COLAB_CLI_ASSIGN_RETRIES='0'` to `subprocess.Popen` even when parent env sets `'5'`!
    """
    monkeypatch.setenv("COLAB_CLI_ASSIGN_RETRIES", "5")
    t = ColabTransport(colab_bin="colab")
    captured_popen_envs: list[dict[str, str]] = []

    class _FakePopen:
        returncode = 0
        pid = 12345

        def __init__(self, cmd: list[str], **kwargs: Any) -> None:
            captured_popen_envs.append(dict(kwargs.get("env") or {}))

        def communicate(self, timeout: float | None = None) -> tuple[str, str]:
            return '{"endpoint": "m-s-test-isolated"}', ""

    monkeypatch.setattr(subprocess, "Popen", _FakePopen)
    proc_res, intr_exc, was_timeout = t._run_colab_new_isolated(
        ["new", "-s", "sv-iso", "--gpu", "L4"],
        timeout=30.0,
    )
    assert intr_exc is None
    assert was_timeout is False
    assert proc_res is not None and proc_res.returncode == 0
    assert captured_popen_envs and captured_popen_envs[0].get("COLAB_CLI_ASSIGN_RETRIES") == "0"


@pytest.mark.parametrize("rewind_s", [1.0, 3600.0, 2 * 86400.0])
def test_r3_mut_gap2_clock_backward_protection_kills_abs_mutation(
    tmp_path: Path, rewind_s: float
) -> None:
    """r3 CR Mutation Gap #2 (`B_clock_back`): Clock going backwards by 1s, 1h, or 2 days MUST fail
    closed (`BootCooldownActiveError`) — kills replacing signed `(now - last)` with `abs(now - last)`!
    """
    from scripts.r33_colab.runner.boot_ledger import (
        BootCooldownActiveError,
        check_boot_allowed,
        reserve_boot_attempt,
    )

    ledger = tmp_path / "clock_back.jsonl"
    ledger.write_text("", encoding="utf-8")
    t0 = datetime(2026, 12, 26, 4, 0, 0, tzinfo=timezone.utc)
    reserve_boot_attempt(
        ledger, now_utc=t0, card_id="702", accelerator="L4", transport="public_api"
    )
    # Rewind clock strictly BEFORE t0 (1s, 1h, or 2 days — note 1h and 2d have |elapsed| >= 1800s!)
    with pytest.raises(BootCooldownActiveError):
        check_boot_allowed(ledger, now_utc=t0 - timedelta(seconds=rewind_s))
    with pytest.raises(BootCooldownActiveError):
        reserve_boot_attempt(
            ledger,
            now_utc=t0 - timedelta(seconds=rewind_s),
            card_id="702",
            accelerator="L4",
            transport="public_api",
        )

    # Also test clock backward relative to a non-attempt event (`boot_result` in future even though
    # `boot_attempt` was >30min ago) -> kills dropping the `last_event_utc` guard!
    ledger2 = tmp_path / f"clock_back_evt_{int(rewind_s)}.jsonl"
    ledger2.write_text("", encoding="utf-8")
    res2 = reserve_boot_attempt(
        ledger2, now_utc=t0 - timedelta(hours=2), card_id="702", accelerator="L4", transport="public_api"
    )
    from scripts.r33_colab.runner.boot_ledger import record_boot_attempt_outcome

    record_boot_attempt_outcome(res2, now_utc=t0, outcome="ok")
    with pytest.raises(BootCooldownActiveError, match="boot_ledger_clock_backward"):
        check_boot_allowed(ledger2, now_utc=t0 - timedelta(seconds=10.0))


def test_r3_mut_gap3_post_boot_abuse_signal_then_vm_found_stops_vm_never_attaches(
    tmp_path: Path,
) -> None:
    """r3 CR Mutation Gap #3 (`D_abuse_attach`):
    `POST` returns 200+LRO, `get_operation` returns 403 (`abuse_signal='http_403'`), then during the
    5-min settle poll `GET /v1beta/runtimes/{id}` finds the VM alive -> runner MUST STOP THE VM
    IMMEDIATELY (`DELETE` + verified 404, 0 VMs left alive) and raise `BootAbuseBlockedError` —
    NEVER attach and run training on it!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_return_lro_name = "operations/op-gap3"
    api_state.get_operation_http_status = 403
    # During settle poll, GET returns the live VM!
    ledger = tmp_path / "gap3.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg = replace(cfg, boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(BootAbuseBlockedError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-gap3")
    assert exc_info.value.abuse_signal == "http_403"
    rt_id = api_state.post_calls[0]["runtimeId"]
    assert api_state.delete_calls == [rt_id]
    assert not api_state.runtimes
    # Must NEVER have started warmup/staging/exec on the VM!
    assert transport.warmup_exec_count == 0


def test_r3_mut_gap4_403_during_5min_settle_poll_records_global_block_in_ledger(
    tmp_path: Path,
) -> None:
    """r3 CR Mutation Gap #4 (`E_settle_get403_noblock`):
    `POST` times out (NO abuse signal on POST!), then during the 5-min reconcile poll
    `GET /v1beta/runtimes/{id}` returns HTTP 403 -> runner MUST write `global_block` to
    `boot_attempts.jsonl` so subsequent boots are blocked, AND keep watchdog armed + send DELETE!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    # 1st GET inside create_runtime._try_get_same_runtime returns 404 (so boot_exc stays requests.Timeout,
    # NOT 403!), THEN during runner's 5-min settle poll GET returns 403!
    api_state.post_delayed_create_after_gets = 9999
    api_state.get_error_queue = [404, 403, 403, 403]
    ledger = tmp_path / "gap4.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg = replace(cfg, boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError) as exc_info:
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-gap4")
    # Original error was Timeout (NO 403 on POST!)
    assert isinstance(exc_info.value.__cause__, requests.Timeout)
    # Watchdog stayed armed & defensive DELETE sent!
    wd_doc = load_watchdog_state(cfg.run_dir / WATCHDOG_STATE_FILENAME)
    assert wd_doc["disarmed"] is False
    assert len(api_state.delete_calls) == 1
    # AND 403 seen during 5-min settle poll MUST have persisted `global_block` to `boot_attempts.jsonl`!
    rows = [json.loads(ln) for ln in ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(r.get("event") == "global_block" for r in rows)
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger, now_utc=clock.now() + timedelta(hours=2))


# ---------------------------------------------------------------------------
# 17. r4.1 Shared-Module Cross-Check Fixes (`cr-942w` parity)
# ---------------------------------------------------------------------------


def test_r4_1_watchdog_dynamic_module_resolution_verbatim_copy_for_colab_mining(
    tmp_path: Path,
) -> None:
    """r4.1 Fix #1: Verbatim copy of the 3 shared files (`boot_ledger.py`, `public_api.py`,
    `public_api_watchdog.py`) into `research/colab_public_api/shared/` MUST dynamically resolve
    `WATCHDOG_MODULE_NAME == 'research.colab_public_api.shared.public_api_watchdog'` and
    `MODULE_REPO_ROOT == fake_repo_root` in BOTH `install_launchd_plist` AND `spawn_detached_watchdog`!
    """
    import plistlib
    import shutil
    from scripts.r33_colab.runner import public_api_watchdog as local_wd

    # 1. In stock-analyzer itself, dynamic resolution still resolves exact module name & repo root!
    assert local_wd.WATCHDOG_MODULE_NAME == "scripts.r33_colab.runner.public_api_watchdog"
    assert local_wd.MODULE_REPO_ROOT == Path(local_wd.__file__).resolve().parents[3]

    # 2. Copy the 3 shared files verbatim into a separate `research/colab_public_api/shared/` tree!
    fake_repo = tmp_path / "fake-colab-mining-repo"
    shared_dir = fake_repo / "research" / "colab_public_api" / "shared"
    shared_dir.mkdir(parents=True, exist_ok=True)
    for pkg_dir in (fake_repo / "research", fake_repo / "research" / "colab_public_api", shared_dir):
        (pkg_dir / "__init__.py").write_text("", encoding="utf-8")

    runner_dir = Path(local_wd.__file__).resolve().parent
    for fname in ("boot_ledger.py", "public_api.py", "public_api_watchdog.py"):
        shutil.copy2(runner_dir / fname, shared_dir / fname)

    run_dir = tmp_path / "run_942"
    launchd_dir = tmp_path / "launchd_942"
    wd_ledger = tmp_path / "dyn_boot_attempts.jsonl"
    wd_ledger.write_text("", encoding="utf-8")
    probe_script = (
        "import io, json, plistlib, sys\n"
        "from datetime import datetime, timezone\n"
        "from pathlib import Path\n"
        "import research.colab_public_api.shared.public_api_watchdog as wd\n"
        "state_p = wd.arm_watchdog_state(\n"
        f"    run_dir=Path({str(run_dir)!r}),\n"
        "    run_key='card-942-test', session_name='sv-942', runtime_id='m-s-942dyn01',\n"
        "    boot_requested_at_utc=datetime(2026, 12, 26, 4, 0, 0, tzinfo=timezone.utc),\n"
        f"    boot_attempts_ledger=Path({str(wd_ledger)!r}),\n"
        ")\n"
        "label, plist_p = wd.install_launchd_plist(\n"
        "    state_p, run_key='card-942-test', runtime_id='m-s-942dyn01',\n"
        f"    launchd_dir=Path({str(launchd_dir)!r}), load_with_launchctl=False,\n"
        ")\n"
        "plist = plistlib.loads(plist_p.read_bytes())\n"
        "captured = {}\n"
        "class _FakeP:\n"
        "    pid = 42424\n"
        "    stdin = io.StringIO()\n"
        "def _fake_popen(cmd, **kw):\n"
        "    captured['cmd'] = list(cmd)\n"
        "    captured['cwd'] = kw.get('cwd')\n"
        "    captured['pythonpath'] = (kw.get('env') or {}).get('PYTHONPATH')\n"
        "    return _FakeP()\n"
        "wd.subprocess.Popen = _fake_popen\n"
        "wd.spawn_detached_watchdog(state_p, enable_launchd=False)\n"
        "print(json.dumps({\n"
        "    'module_name': wd.WATCHDOG_MODULE_NAME,\n"
        "    'repo_root': str(wd.MODULE_REPO_ROOT),\n"
        "    'plist_args': plist['ProgramArguments'],\n"
        "    'plist_wd': plist['WorkingDirectory'],\n"
        "    'spawn_cmd': captured['cmd'],\n"
        "    'spawn_cwd': captured['cwd'],\n"
        "    'spawn_pp': captured['pythonpath'],\n"
        "}))\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", probe_script],
        cwd=str(fake_repo),
        env={"PATH": os.environ.get("PATH", ""), "PYTHONPATH": str(fake_repo)},
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    out = json.loads(proc.stdout.strip())
    want_mod = "research.colab_public_api.shared.public_api_watchdog"
    want_root = str(fake_repo.resolve())
    assert out["module_name"] == want_mod
    assert out["repo_root"] == want_root
    assert out["plist_args"][1:3] == ["-m", want_mod]
    assert out["plist_wd"] == want_root
    assert out["spawn_cmd"][1:3] == ["-m", want_mod]
    assert out["spawn_cwd"] == want_root
    assert want_root in str(out["spawn_pp"])
    assert "scripts.r33_colab" not in json.dumps(out)


def test_r4_1_watchdog_403_on_delete_records_global_block_and_surfaces_persist_failure(
    tmp_path: Path,
) -> None:
    """r4.1 Fix #2 (`M3` / SPEC line 552):
    1. When watchdog `DELETE` receives HTTP 403, it MUST write `global_block` to `boot_attempts.jsonl`
       AND still keep retrying shutdown until verified gone (never skipping shutdown!).
    2. When writing `global_block` fails (e.g. missing/unwritable ledger), it MUST NOT swallow
       silently: records `boot_ledger_block_persist_error` in watchdog state & `cu_ledger.jsonl`
       (`封鎖沒有記到`) and emits notification, while STILL completing shutdown retries!
    """
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed
    from scripts.r33_colab.runner.public_api import PublicApiHttpError
    from scripts.r33_colab.runner.public_api_watchdog import execute_force_delete_for_state

    now_dt = datetime(2026, 12, 26, 5, 0, 0, tzinfo=timezone.utc)
    ledger = tmp_path / "watchdog_403.jsonl"
    ledger.write_text("", encoding="utf-8")
    run_dir = tmp_path / "run_wd403"
    state_path = arm_watchdog_state(
        run_dir=run_dir,
        run_key="wd-403-run",
        session_name="sv-wd-403",
        runtime_id="m-s-wd403rt01",
        boot_requested_at_utc=now_dt - timedelta(hours=3, minutes=5),
        boot_attempts_ledger=ledger,
        card_id="702",
        accelerator="L4",
    )

    class _Delete403ThenGoneClient(ColabPublicApiClient):
        def __init__(self) -> None:
            self.delete_calls = 0

        def get_secrets_best_effort(self) -> tuple[str, ...]:
            return ()

        def delete_runtime(self, runtime_id: str) -> None:
            self.delete_calls += 1
            if self.delete_calls == 1:
                raise PublicApiHttpError("DELETE forbidden", status_code=403)

        def get_runtime(self, runtime_id: str, *, allow_404: bool = False) -> Any:
            raise PublicApiRuntimeGoneError(f"gone:{runtime_id}")

        def list_runtimes(self) -> list[dict[str, Any]]:
            return []

    client = _Delete403ThenGoneClient()
    res = execute_force_delete_for_state(
        state_path,
        api_client=client,
        max_attempts=3,
        backoff_s=(0.0, 0.0),
        sleep_fn=lambda _: None,
        now_fn=lambda: now_dt,
        notify_fn=lambda *_: False,
    )
    assert res["verified"] is True
    assert client.delete_calls == 2  # Did NOT skip shutdown after 403!
    rows = [json.loads(ln) for ln in ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(r.get("event") == "global_block" and "watchdog_force_delete" in r.get("reason", "") for r in rows)
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger, now_utc=now_dt + timedelta(hours=1))

    # Case 2: Ledger write failure (missing ledger file) MUST emit loud error & still finish shutdown!
    missing_ledger = tmp_path / "missing_wd_ledger.jsonl"
    run_dir2 = tmp_path / "run_wd403_fail"
    state_path2 = arm_watchdog_state(
        run_dir=run_dir2,
        run_key="wd-403-fail",
        session_name="sv-wd-403-fail",
        runtime_id="m-s-wd403rt02",
        boot_requested_at_utc=now_dt - timedelta(hours=3, minutes=5),
        boot_attempts_ledger=missing_ledger,
        card_id="702",
    )
    notifs: list[tuple[str, str]] = []
    client2 = _Delete403ThenGoneClient()
    res2 = execute_force_delete_for_state(
        state_path2,
        api_client=client2,
        max_attempts=3,
        backoff_s=(0.0, 0.0),
        sleep_fn=lambda _: None,
        now_fn=lambda: now_dt,
        notify_fn=lambda t, m: notifs.append((t, m)),
    )
    assert res2["verified"] is True
    wd_doc2 = load_watchdog_state(state_path2)
    assert "封鎖沒有記到" in str(wd_doc2.get("boot_ledger_block_persist_error") or "")
    assert any("封鎖沒有記到" in t or "封鎖沒有記到" in m for t, m in notifs)
    cu_rows = [json.loads(ln) for ln in (run_dir2 / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(r.get("event") == "boot_ledger_block_persist_failed" for r in cu_rows)


def test_r4_1_boot_ledger_missing_trailing_newline_and_intra_file_backward_ts_fail_closed(
    tmp_path: Path,
) -> None:
    """r4.1 Fix #3 (SPEC line 541 / `test_a5`, `test_a6c`):
    1. Non-empty ledger missing trailing `\\n` MUST fail closed (`boot_ledger_incomplete_last_line`).
    2. Intra-file backward timestamp (`row[i].ts_utc < row[i-1].ts_utc`) MUST fail closed
       (`boot_ledger_backward_timestamp`), even when `now_utc` is well after all rows!
    """
    from scripts.r33_colab.runner.boot_ledger import (
        BootLedgerCorruptError,
        check_boot_allowed,
        reserve_boot_attempt,
    )

    now_dt = datetime(2026, 12, 26, 6, 0, 0, tzinfo=timezone.utc)

    # 1. Non-empty file missing trailing newline -> fail closed!
    no_nl = tmp_path / "no_trailing_nl.jsonl"
    row_ok = json.dumps(
        {
            "event": "boot_attempt",
            "ts_utc": "2026-12-26T01:00:00+00:00",
            "card_id": "702",
            "accelerator": "L4",
            "transport": "public_api",
            "attempt_id": "att-no-nl",
        }
    )
    no_nl.write_bytes(row_ok.encode("utf-8"))  # NO trailing b"\n"!
    with pytest.raises(BootLedgerCorruptError, match="boot_ledger_incomplete_last_line"):
        check_boot_allowed(no_nl, now_utc=now_dt)
    with pytest.raises(BootLedgerCorruptError, match="boot_ledger_incomplete_last_line"):
        reserve_boot_attempt(no_nl, now_utc=now_dt, card_id="702", accelerator="L4", transport="public_api")

    # 2. Intra-file backward timestamp (`row 2` earlier than `row 1`) -> fail closed!
    back_ts = tmp_path / "intra_file_backward.jsonl"
    r1 = json.dumps(
        {
            "event": "boot_attempt",
            "ts_utc": "2026-12-26T02:00:00+00:00",
            "card_id": "702",
            "accelerator": "L4",
            "transport": "public_api",
            "attempt_id": "att-b1",
        }
    )
    r2 = json.dumps(
        {
            "event": "boot_attempt",
            "ts_utc": "2026-12-26T01:30:00+00:00",  # 30 min EARLIER than row 1!
            "card_id": "702",
            "accelerator": "L4",
            "transport": "public_api",
            "attempt_id": "att-b2",
        }
    )
    back_ts.write_text(r1 + "\n" + r2 + "\n", encoding="utf-8")
    with pytest.raises(BootLedgerCorruptError, match="boot_ledger_backward_timestamp"):
        check_boot_allowed(back_ts, now_utc=now_dt)
    with pytest.raises(BootLedgerCorruptError, match="boot_ledger_backward_timestamp"):
        reserve_boot_attempt(back_ts, now_utc=now_dt, card_id="702", accelerator="L4", transport="public_api")


def test_r4_1_redact_public_api_secrets_scrubs_colab_dev_proxy_urls() -> None:
    """r4.1 Fix #4 (`test_f1b`): `*.colab.dev` proxy URLs MUST be completely redacted to
    `<REDACTED_COLAB_URL>` so neither the `.colab.dev` host nor query token ever leaks!
    """
    sample = "Failed calling https://8080-gpu-l4-s-abc.prod.colab.dev/?token=abc123xyz during exec"
    redacted = str(redact_public_api_secrets(sample))
    assert "colab.dev" not in redacted
    assert "8080-gpu-l4-s-abc" not in redacted
    assert "abc123xyz" not in redacted
    assert "<REDACTED_COLAB_URL>" in redacted

    # Public API endpoint URL itself (`colab.googleapis.com`) is NOT a proxy URL and remains visible
    api_url = "POST https://colab.googleapis.com/v1beta/runtimes returned 503"
    assert "https://colab.googleapis.com/v1beta/runtimes" in str(redact_public_api_secrets(api_url))


# ---------------------------------------------------------------------------
# 18. CR r4.1 F5 (Shared conftest External Command Guard) & F6 (Strict JSON-only Settle)
# ---------------------------------------------------------------------------


def test_r4_2_f5_conftest_guard_blocks_and_fails_unauthorized_external_commands(
    tmp_path: Path,
) -> None:
    """CR r4.1 F5: `scripts/r33_colab/conftest.py` autouse guard MUST intercept unmocked calls to
    `security`, `colab`, `gcloud`, `osascript`, and `launchctl`, set `PYTHON_KEYRING_BACKEND` to
    `NullKeyring`, exit non-zero (97), and FAIL the offending test in teardown!
    """
    from scripts.r33_colab.conftest import (
        BLOCKED_EXTERNAL_COMMANDS,
        EXTERNAL_CMD_GUARD_LOG_ENV,
    )

    assert set(BLOCKED_EXTERNAL_COMMANDS) == {
        "security",
        "colab",
        "gcloud",
        "osascript",
        "launchctl",
    }
    assert os.environ.get("PYTHON_KEYRING_BACKEND") == "keyring.backends.null.Keyring"
    assert os.environ.get(EXTERNAL_CMD_GUARD_LOG_ENV)

    # Verify EVERY blocked command resolves to the conftest stub dir (NOT real /usr/bin or Homebrew!)
    import shutil

    guard_log = Path(os.environ[EXTERNAL_CMD_GUARD_LOG_ENV])
    stub_dir = guard_log.parent / "_r33_blocked_external_bin"
    for cmd in BLOCKED_EXTERNAL_COMMANDS:
        resolved = shutil.which(cmd)
        assert resolved is not None
        assert Path(resolved).parent == stub_dir, f"{cmd} resolved to {resolved}, not conftest stub!"

    # Run a nested pytest under `scripts/r33_colab/` (loading the real `scripts/r33_colab/conftest.py`)
    # that invokes all 5 blocked commands — EVERY inner test MUST fail in teardown with guard error!
    repo_root = Path(__file__).resolve().parents[4]
    inner_test_dir = repo_root / "scripts" / "r33_colab" / "runner" / "tests"
    inner_test_file = tmp_path / "test_inner_guard_probe.py"
    inner_test_file.write_text(
        "import subprocess, pytest\n"
        "@pytest.mark.parametrize('cmd', ['security', 'colab', 'gcloud', 'osascript', 'launchctl'])\n"
        "def test_unauthorized_call_must_fail(cmd):\n"
        "    proc = subprocess.run([cmd, '--version'], capture_output=True, text=True, check=False)\n"
        "    assert proc.returncode == 97\n"
        "    assert 'BLOCKED_BY_R33_TEST_GUARD' in proc.stderr\n",
        encoding="utf-8",
    )
    # Invoke pytest with `-o rootdir=<repo_root>` and explicit `-p scripts.r33_colab.conftest`
    # so the real `scripts/r33_colab/conftest.py` autouse fixture runs on `inner_test_file`!
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "scripts.r33_colab.conftest",
            str(inner_test_file),
            "-q",
            "--tb=line",
        ],
        cwd=str(repo_root),
        env={
            "PATH": "/usr/bin:/bin:/opt/homebrew/bin:/usr/local/bin",
            "PYTHONPATH": str(repo_root),
            "OPENBLAS_NUM_THREADS": "1",
            "OMP_NUM_THREADS": "1",
            "VECLIB_MAXIMUM_THREADS": "1",
            "MKL_NUM_THREADS": "1",
        },
        capture_output=True,
        text=True,
        timeout=60,
    )
    # Teardown MUST fail ALL 5 parametrized tests!
    assert proc.returncode == 1, f"expected rc=1, got {proc.returncode}:\n{proc.stdout}\n{proc.stderr}"
    assert "5 failed" in proc.stdout or "5 errors" in proc.stdout, proc.stdout
    assert "Unauthorized external command invocation" in proc.stdout


def test_r4_2_f6_settle_evidence_strict_json_only_and_stopped_at_match(
    tmp_path: Path,
) -> None:
    """CR r4.1 F6: `--settle-closed-session --evidence <file>` MUST:
    1. Reject non-JSON / Markdown / plain-text evidence (`RunnerError`).
    2. Reject JSON missing `stopped_at` (`RunnerError`).
    3. Reject JSON whose `stopped_at` differs from `--stopped-at` (`RunnerError`).
    4. Reject JSON with `stopped: false` (`RunnerError`).
    5. Accept valid JSON with matching `stopped_at` (including equivalent timezone `+08:00` vs `Z`)
       and compute exact `2.848268 CU` for `s3c3`-like run (`19:03:24Z` -> `20:06:00Z`, delta `2.81 CU`).
    """
    from scripts.r33_colab.runner.runner import settle_closed_session

    runs_root = tmp_path / "runs"
    s3c3_dir = runs_root / "shadow-a-s3c3-f6"
    s3c3_dir.mkdir(parents=True, exist_ok=True)
    (s3c3_dir / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "shadow-a-s3c3-f6",
                "stage": "shadow_a",
                "cumulative_cu": 0.0,
                "monthly_cu": {"2026-12": 0.0},
                "active_session": {
                    "session_name": "sv-r33-s3c3-f6",
                    "started_at_iso": "2026-12-24T19:03:24+00:00",
                    "session_month": "2026-12",
                    "prior_cumulative_cu": 0.0,
                    "prior_month_cu": 0.0,
                },
                "pending_session": None,
            }
        ),
        encoding="utf-8",
    )

    real_now = datetime(2026, 12, 26, 8, 0, 0, tzinfo=timezone.utc)

    class _CleanTransport(ColabTransport):
        def list_session_entries(self) -> list[Any]:
            return []

        def query_usage(self) -> ColabUsageSnapshot:
            return ColabUsageSnapshot(remaining_cu=2279.90, active_assignments=0)

    clean_t = _CleanTransport()

    # 1. Free-text / Markdown evidence (cross-run trap!) -> REJECTED with RunnerError!
    ev_text = tmp_path / "cross_run_notes.md"
    ev_text.write_text(
        "s3c4 stopped (4.52 CU), Active assignments: 0; sv-r33-s3c3-f6 mentioned here.\n",
        encoding="utf-8",
    )
    with pytest.raises(RunnerError, match="settle_evidence_json_only_required"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3-f6",
            stopped_at="2026-12-24T20:06:00Z",
            evidence_path=ev_text,
            transport=clean_t,
            now_fn=lambda: real_now,
        )

    # 2. JSON missing `stopped_at` -> REJECTED with RunnerError!
    ev_no_stopped_at = tmp_path / "missing_stopped_at.json"
    ev_no_stopped_at.write_text(
        json.dumps(
            {
                "session_name": "sv-r33-s3c3-f6",
                "stopped": True,
                "usage_delta_cu": 2.81,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(RunnerError, match="settle_evidence_missing_stopped_at"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3-f6",
            stopped_at="2026-12-24T20:06:00Z",
            evidence_path=ev_no_stopped_at,
            transport=clean_t,
            now_fn=lambda: real_now,
        )

    # 3. JSON `stopped_at` mismatch (even 1 second off!) -> REJECTED with RunnerError!
    ev_wrong_stopped_at = tmp_path / "wrong_stopped_at.json"
    ev_wrong_stopped_at.write_text(
        json.dumps(
            {
                "session_name": "sv-r33-s3c3-f6",
                "stopped": True,
                "stopped_at": "2026-12-24T20:06:01Z",
                "usage_delta_cu": 2.81,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(RunnerError, match="settle_evidence_stopped_at_mismatch"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3-f6",
            stopped_at="2026-12-24T20:06:00Z",
            evidence_path=ev_wrong_stopped_at,
            transport=clean_t,
            now_fn=lambda: real_now,
        )

    # 4. JSON with `stopped: false` -> REJECTED with RunnerError!
    ev_not_stopped = tmp_path / "not_stopped.json"
    ev_not_stopped.write_text(
        json.dumps(
            {
                "session_name": "sv-r33-s3c3-f6",
                "stopped": False,
                "stopped_at": "2026-12-24T20:06:00Z",
                "usage_delta_cu": 2.81,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(RunnerError, match="settle_evidence_explicitly_not_stopped"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3-f6",
            stopped_at="2026-12-24T20:06:00Z",
            evidence_path=ev_not_stopped,
            transport=clean_t,
            now_fn=lambda: real_now,
        )

    # 5. Valid JSON with equivalent timezone (`+08:00` == `Z`) -> succeeds with exact 2.848268 CU!
    ev_ok_tz = tmp_path / "valid_tz_equiv.json"
    ev_ok_tz.write_text(
        json.dumps(
            {
                "session_name": "sv-r33-s3c3-f6",
                "stopped": True,
                "stopped_at": "2026-12-25T04:06:00+08:00",  # == 2026-12-24T20:06:00Z!
                "active_assignments": 0,
                "balance_before_cu": 2287.23,
                "balance_after_cu": 2284.42,
            }
        ),
        encoding="utf-8",
    )
    res = settle_closed_session(
        runs_root=runs_root,
        run_key="shadow-a-s3c3-f6",
        stopped_at="2026-12-24T20:06:00Z",
        evidence_path=ev_ok_tz,
        transport=clean_t,
        now_fn=lambda: real_now,
    )
    assert res["ok"] is True
    assert res["status"] == "settled"
    # 3756s * 2.73 / 3600 = 2.8482666... -> rounded to 4 decimals = 2.8483 (exact = 2.848267)
    assert res["session_effective_cu"] == pytest.approx(3756.0 * 2.73 / 3600.0, abs=1e-4)
    assert res["stopped_at"] == "2026-12-24T20:06:00+00:00"


# ---------------------------------------------------------------------------
# 19. CR r4.1 Item #3 (F2: Pre-Redaction CLI 403 + All Paths) & Item #4 (F4: Cross-Card Ledger Guard)
# ---------------------------------------------------------------------------

REAL_081_USAGE_403 = (
    "[colab] Warning: failed to fetch compute-unit info: Failed to issue request GET "
    "https://colab.research.google.com/tun/m/ccu-info: Forbidden "
    "(Tunnel API access denied; pass --public-api to use the Public API)"
)
REAL_081_SESSIONS_403_TUN = (
    "ColabRequestError: Failed to issue request GET \n"
    "https://colab.research.google.com/tun/m/assignments: Forbidden (Tunnel API \n"
    "access denied; pass --public-api to use the Public API)"
)
REAL_081_SESSIONS_403_PUB = (
    "ColabRequestError: Failed to issue request GET \n"
    "https://colaboratory.googleapis.com/v1beta/runtimes: Forbidden (Public API \n"
    "access denied; pass --no-public-api to use the tunnel API)"
)
REAL_081_STOP_403_TUN = (
    "ColabRequestError: Failed to issue request GET \n"
    "https://colab.research.google.com/tun/m/assignments: Forbidden (Tunnel API \n"
    "access denied; pass --public-api to use the Public API)"
)
REAL_081_NEW_403_SINGLE_LINE = (
    "ColabRequestError: Failed to issue request GET "
    "https://colab.research.google.com/tun/m/assign?nbh=56711e59_b3ae&variant=GPU&accelerator=L4: "
    "Forbidden (Tunnel API access denied; pass --public-api to use the Public API)"
)
REAL_081_NEW_403_WRAPPED = (
    "ColabRequestError: Failed to issue request GET \n"
    "https://colab.research.google.com/tun/m/assign?nbh=8861e62d_ea78_4096_b1d1_5d11d\n"
    "0f7c470........&variant=GPU&accelerator=L4: Forbidden (Tunnel API access denied;\n"
    "pass --public-api to use the Public API)"
)
REAL_081_NEW_OUTCOME5 = (
    "accelerator\n  Field required [type=missing, input_value={'outcome': 5}, input_type=dict]"
)


def test_r4_2_f2_transport_pre_redaction_403_detection_across_all_081_cli_outputs() -> None:
    """CR r4.1 Item #3 (F2): `ColabTransport` MUST detect 403/Forbidden/outcome:5 on RAW CLI output
    BEFORE `_redact_secrets` runs and attach `abuse_signal` on `TransportError`/`SessionCleanupError`
    across `new`, `sessions`, `stop`, and `usage` (single-line & wrapped, tunnel & public API)!
    """
    from scripts.r33_colab.runner.transport import (
        SessionCleanupError,
        TransportError,
        extract_abuse_signal,
    )

    # 1. `usage` 403 (rc=1) -> TransportError carries abuse_signal & redacts /tun/ URL!
    t = ColabTransport(colab_bin="colab")
    t._cli = lambda args, *, timeout=None: subprocess.CompletedProcess(  # type: ignore[method-assign]
        ["colab", *args], returncode=1, stdout="", stderr=REAL_081_USAGE_403
    )
    with pytest.raises(TransportError) as e_usage:
        t.query_usage()
    assert e_usage.value.abuse_signal == "colab_cli_forbidden"
    assert extract_abuse_signal(e_usage.value) == "colab_cli_forbidden"
    assert "tun/m/ccu-info" not in str(e_usage.value)

    # 1b. `usage` 403 warning even if rc=0 (unparseable) -> still attaches abuse_signal!
    t._cli = lambda args, *, timeout=None: subprocess.CompletedProcess(  # type: ignore[method-assign]
        ["colab", *args], returncode=0, stdout=REAL_081_USAGE_403, stderr=""
    )
    with pytest.raises(TransportError) as e_usage0:
        t.query_usage()
    assert e_usage0.value.abuse_signal == "colab_cli_forbidden"

    # 2. `sessions` 403 (tunnel & public API)
    for payload in (REAL_081_SESSIONS_403_TUN, REAL_081_SESSIONS_403_PUB):
        t._cli = lambda args, *, timeout=None, _p=payload: subprocess.CompletedProcess(  # type: ignore[method-assign]
            ["colab", *args], returncode=1, stdout="", stderr=_p
        )
        with pytest.raises(TransportError) as e_sess:
            t.list_session_entries()
        assert e_sess.value.abuse_signal == "colab_cli_forbidden"
        assert "tun/m/assignments" not in str(e_sess.value)

    # 3. `stop` 403 (even with `ignore_not_found=True`!)
    t._cli = lambda args, *, timeout=None: subprocess.CompletedProcess(  # type: ignore[method-assign]
        ["colab", *args], returncode=1, stdout="", stderr=REAL_081_STOP_403_TUN
    )
    with pytest.raises(SessionCleanupError) as e_stop:
        t.stop_session("sv-stop-403", ignore_not_found=True)
    assert e_stop.value.abuse_signal == "colab_cli_forbidden"
    assert extract_abuse_signal(e_stop.value) == "colab_cli_forbidden"

    # 4. `new` 403 (single-line, 80-col wrapped, AND outcome: 5)
    for payload, want_sig in (
        (REAL_081_NEW_403_SINGLE_LINE, "colab_cli_forbidden"),
        (REAL_081_NEW_403_WRAPPED, "colab_cli_forbidden"),
        (REAL_081_NEW_OUTCOME5, "outcome_5"),
    ):
        t._cli = lambda args, *, timeout=None, _p=payload: subprocess.CompletedProcess(  # type: ignore[method-assign]
            ["colab", *args], returncode=1, stdout="", stderr=_p
        )
        with pytest.raises(TransportError) as e_new:
            t.create_session("sv-new-403", gpu_type="L4")
        assert e_new.value.abuse_signal == want_sig
        assert "tun/m/assign" not in str(e_new.value)


def test_r4_2_f2_legacy_cli_preboot_usage_403_records_global_block_and_never_calls_new(
    tmp_path: Path,
) -> None:
    """CR r4.1 Item #3 (F2): Legacy `cli` pre-boot `colab usage` returning exact 0.8.1 403 MUST write
    `global_block` to shared `boot_attempts.jsonl`, raise `BootAbuseBlockedError`, send 0 `colab new`,
    and NEVER fall through to `initial_usage_query_skipped`!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed

    clock = FakeClock()
    ledger = tmp_path / "cli_preboot_usage_403.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, stage_items, grant, _, _, _ = _build_fixture(tmp_path)
    cfg_cli = replace(cfg, boot_backend="cli", boot_attempts_ledger=ledger)

    called_ops: list[str] = []
    t = ColabTransport(colab_bin="colab")

    def _fake_cli(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        op = args[0] if args else ""
        called_ops.append(op)
        if op == "sessions":
            return subprocess.CompletedProcess(["colab", *args], 0, "[colab] No active sessions.\n", "")
        if op == "usage":
            return subprocess.CompletedProcess(["colab", *args], 1, "", REAL_081_USAGE_403)
        raise AssertionError(f"unexpected colab command after usage 403: {args}")

    t._cli = _fake_cli  # type: ignore[method-assign]
    runner = R33ColabRunner(
        config=cfg_cli,
        transport=t,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
    )
    with pytest.raises(BootAbuseBlockedError):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-cli-u403")

    assert called_ops == ["sessions", "usage"]
    assert "new" not in called_ops
    assert grant.consumed is False
    rows = [json.loads(ln) for ln in ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(r.get("event") == "global_block" and r.get("transport") == "cli" for r in rows)
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger, now_utc=clock.now() + timedelta(hours=2))


def test_r4_2_f2_legacy_cli_teardown_403_finishes_stop_attempts_then_records_global_block_and_alerts_on_write_fail(
    tmp_path: Path,
) -> None:
    """CR r4.1 Item #3 (F2): Legacy `cli` teardown `_stop_and_verify_own_gone` encountering 403 on
    `stop`/`sessions`/`usage` MUST finish all shutdown attempts FIRST, THEN write `global_block` to
    `boot_attempts.jsonl`, and NEVER swallow ledger write errors (emits `封鎖沒有記到` alert)!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed

    clock = FakeClock()
    ledger = tmp_path / "cli_teardown_403.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, _, _, _, _, _ = _build_fixture(tmp_path)
    cfg_cli = replace(
        cfg,
        boot_backend="cli",
        boot_attempts_ledger=ledger,
        stop_max_attempts=2,
        stop_retry_backoff_s=(0.0, 0.0),
    )

    stop_attempts: list[str] = []
    t = ColabTransport(colab_bin="colab")

    def _fake_cli_td(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        op = args[0] if args else ""
        if op == "stop":
            stop_attempts.append(op)
            return subprocess.CompletedProcess(["colab", *args], 1, "", REAL_081_STOP_403_TUN)
        if op == "sessions":
            return subprocess.CompletedProcess(["colab", *args], 1, "", REAL_081_SESSIONS_403_TUN)
        if op == "usage":
            return subprocess.CompletedProcess(["colab", *args], 1, "", REAL_081_USAGE_403)
        return subprocess.CompletedProcess(["colab", *args], 0, "", "")

    t._cli = _fake_cli_td  # type: ignore[method-assign]
    runner = R33ColabRunner(
        config=cfg_cli,
        transport=t,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
    )
    res = runner._stop_and_verify_own_gone("sv-td-403")
    assert res.verified is False
    # All 2 stop attempts ran FIRST (never skipped shutdown on first 403!)
    assert len(stop_attempts) == 2
    rows = [json.loads(ln) for ln in ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any(r.get("event") == "global_block" and "cli_teardown" in r.get("reason", "") for r in rows)
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger, now_utc=clock.now() + timedelta(hours=2))

    # Case 2: Missing/unwritable boot ledger during teardown 403 -> NEVER swallowed; loud `封鎖沒有記到`!
    missing_ledger = tmp_path / "missing_td_ledger.jsonl"
    cfg_fail = replace(cfg_cli, boot_attempts_ledger=missing_ledger)
    runner_fail = R33ColabRunner(
        config=cfg_fail,
        transport=t,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
    )
    res_fail = runner_fail._stop_and_verify_own_gone("sv-td-403-fail")
    assert res_fail.verified is False
    assert "封鎖沒有記到" in str(res_fail.failure_reason or "")
    assert any(
        a.code == "boot_ledger_block_persist_failed" and "封鎖沒有記到" in a.message
        for a in runner_fail.alerts
    )


def test_r4_2_f2_api_mode_preboot_and_midrun_usage_403_stop_vm_first_and_record_global_block(
    tmp_path: Path,
) -> None:
    """CR r4.1 Item #3 (F2): In `public_api` mode:
    - Pre-boot `colab usage` 403 -> writes `global_block`, 0 `POST` calls, grant unconsumed.
    - Mid-run `colab usage` 403 -> stops VM FIRST (`DELETE` + verified 404, 0 VMs alive), THEN writes `global_block`!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError, check_boot_allowed
    from scripts.r33_colab.runner.transport import TransportError

    # Part A: API pre-boot `usage` 403 (using real ColabTransport._cli parsing!)
    clock_a = FakeClock()
    api_a = FakePublicApiState(clock_a, token_ttl_s=3600.0)
    ledger_a = tmp_path / "api_preboot_usage_403.jsonl"
    ledger_a.write_text("", encoding="utf-8")
    cfg_a, stage_items_a, grant_a, sessions_a, shim_a, prod_a = _build_fixture(tmp_path / "a")
    cfg_a = replace(cfg_a, boot_attempts_ledger=ledger_a)

    class _PrebootUsage403Transport(FaithfulFakeColabCliTransport):
        def query_usage(self) -> ColabUsageSnapshot:
            real_t = ColabTransport(colab_bin="colab")
            real_t._cli = lambda args, *, timeout=None: subprocess.CompletedProcess(  # type: ignore[method-assign]
                ["colab", *args], 1, "", REAL_081_USAGE_403
            )
            return real_t.query_usage()

    runner_a = R33ColabRunner(
        config=cfg_a,
        transport=_PrebootUsage403Transport(
            api_state=api_a,
            sessions_store_path=sessions_a,
            clock=clock_a,
            default_shim_sha256=shim_a,
            default_producer_sha=prod_a,
        ),
        sleep_fn=clock_a.sleep,
        monotonic_fn=clock_a.monotonic,
        now_fn=clock_a.now,
        public_api_client=_make_api_client(api_a, clock_a),
    )
    with pytest.raises(BootAbuseBlockedError):
        runner_a.run(auth_grant=grant_a, stage_items=stage_items_a, session_name="sv-api-pu403")
    assert api_a.post_calls == []
    assert grant_a.consumed is False
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger_a, now_utc=clock_a.now() + timedelta(hours=2))

    # Part B: API mid-run `usage` 403 -> stops VM FIRST, THEN writes `global_block`!
    clock_b = FakeClock()
    api_b = FakePublicApiState(clock_b, token_ttl_s=3600.0)
    ledger_b = tmp_path / "api_midrun_usage_403.jsonl"
    ledger_b.write_text("", encoding="utf-8")
    cfg_b, stage_items_b, grant_b, sessions_b, shim_b, prod_b = _build_fixture(tmp_path / "b")
    cfg_b = replace(cfg_b, boot_attempts_ledger=ledger_b)

    class _MidrunUsage403Transport(FaithfulFakeColabCliTransport):
        def __init__(self, **kw: Any) -> None:
            super().__init__(**kw)
            self._usage_calls = 0

        def query_usage(self) -> ColabUsageSnapshot:
            self._usage_calls += 1
            if self._usage_calls == 2:
                # Mid-run poll query_usage hits real 0.8.1 403!
                real_t = ColabTransport(colab_bin="colab")
                real_t._cli = lambda args, *, timeout=None: subprocess.CompletedProcess(  # type: ignore[method-assign]
                    ["colab", *args], 1, "", REAL_081_USAGE_403
                )
                return real_t.query_usage()
            return super().query_usage()

    runner_b = R33ColabRunner(
        config=cfg_b,
        transport=_MidrunUsage403Transport(
            api_state=api_b,
            sessions_store_path=sessions_b,
            clock=clock_b,
            default_shim_sha256=shim_b,
            default_producer_sha=prod_b,
        ),
        sleep_fn=clock_b.sleep,
        monotonic_fn=clock_b.monotonic,
        now_fn=clock_b.now,
        public_api_client=_make_api_client(api_b, clock_b),
    )
    with pytest.raises(BootAbuseBlockedError):
        runner_b.run(auth_grant=grant_b, stage_items=stage_items_b, session_name="sv-api-mu403")
    # VM was stopped FIRST (`DELETE` + verified gone, 0 runtimes left alive)!
    assert len(api_b.post_calls) == 1
    assert len(api_b.delete_calls) == 1
    assert not api_b.runtimes
    # AND `global_block` persisted in `boot_attempts.jsonl`!
    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger_b, now_utc=clock_b.now() + timedelta(hours=2))


def test_r4_2_f4_shared_boot_ledger_active_public_api_machine_blocks_cli_and_settle_until_stopped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r4.1 Item #4 (F4):
    When shared `boot_attempts.jsonl` has an active `public_api` machine opened by ANOTHER card
    (e.g. Card `#942`, `machine_key='a1b2c3d4e5f60708'`, no matching `machine_stopped` row):
    1. Legacy `cli` runner aborts BEFORE first `colab sessions`/`usage`/`new`, naming `card_id=942`,
       sending 0 `colab` commands, leaving `auth_grant` unconsumed!
    2. `--settle-closed-session` (legacy `use_public_api=False`) ALSO aborts BEFORE `colab sessions`,
       naming `card_id=942`, sending 0 `colab` commands!
    3. Once `machine_stopped` is appended for that `machine_key`, BOTH unblock and proceed normally!
    4. Also verifies direct plug-in compatibility with `#942` r2.1's `boot_ledger.list_active_public_api_machines`.
    """
    from dataclasses import replace
    import scripts.r33_colab.runner.boot_ledger as bl_mod
    from scripts.r33_colab.runner.runner import (
        _find_active_public_api_machines_in_shared_ledger,
        settle_closed_session,
    )

    clock = FakeClock()
    now_dt = clock.now().astimezone(timezone.utc)
    shared_ledger = tmp_path / "shared_cross_card.jsonl"
    # Card #942 opened an A100 via Public API 1 hour ago (past 30-min cooldown!) and has NOT stopped it!
    row_att = {
        "event": "boot_attempt",
        "ts_utc": (now_dt - timedelta(hours=1)).isoformat(),
        "card_id": "942",
        "accelerator": "A100",
        "transport": "public_api",
        "attempt_id": "att-942-active-1",
        "machine_key": "a1b2c3d4e5f60708",
    }
    row_res = {
        "event": "boot_result",
        "ts_utc": (now_dt - timedelta(hours=1) + timedelta(seconds=12)).isoformat(),
        "card_id": "942",
        "accelerator": "A100",
        "transport": "public_api",
        "attempt_id": "att-942-active-1",
        "machine_key": "a1b2c3d4e5f60708",
        "outcome": "ok",
    }
    shared_ledger.write_text(
        json.dumps(row_att, sort_keys=True) + "\n" + json.dumps(row_res, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    # 1. Legacy `cli` runner MUST abort with 0 `colab` commands & name `card_id=942`!
    cfg, stage_items, grant, _, _, _ = _build_fixture(tmp_path)
    cfg_cli = replace(cfg, boot_backend="cli", boot_attempts_ledger=shared_ledger)
    cli_cmds: list[str] = []

    class _ZeroSpyTransport(ColabTransport):
        def list_session_entries(self) -> list[Any]:
            cli_cmds.append("sessions")
            return []

        def list_sessions(self) -> list[str]:
            cli_cmds.append("sessions")
            return []

        def query_usage(self) -> ColabUsageSnapshot:
            cli_cmds.append("usage")
            return ColabUsageSnapshot(remaining_cu=2000.0, active_assignments=0)

        def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
            cli_cmds.append("new")
            return {"session_name": session_name}

    spy_t = _ZeroSpyTransport()
    runner_cli = R33ColabRunner(
        config=cfg_cli,
        transport=spy_t,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
    )
    with pytest.raises(RunnerError, match="card_id=942"):
        runner_cli.run(auth_grant=grant, stage_items=stage_items, session_name="sv-cli-942block")
    assert cli_cmds == []
    assert grant.consumed is False

    # 2. `--settle-closed-session` MUST ALSO abort with 0 `colab` commands & name `card_id=942`!
    runs_root = tmp_path / "settle_runs"
    s_dir = runs_root / "shadow-a-s3c3-f4"
    s_dir.mkdir(parents=True, exist_ok=True)
    (s_dir / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "shadow-a-s3c3-f4",
                "stage": "shadow_a",
                "cumulative_cu": 0.0,
                "monthly_cu": {"2026-12": 0.0},
                "active_session": {
                    "session_name": "sv-s3c3-f4",
                    "started_at_iso": (now_dt - timedelta(hours=3)).isoformat(),
                    "session_month": "2026-12",
                    "prior_cumulative_cu": 0.0,
                    "prior_month_cu": 0.0,
                },
                "pending_session": None,
            }
        ),
        encoding="utf-8",
    )
    stopped_iso = (now_dt - timedelta(hours=2)).isoformat()
    ev_json = tmp_path / "ev_f4.json"
    ev_json.write_text(
        json.dumps(
            {
                "session_name": "sv-s3c3-f4",
                "stopped": True,
                "stopped_at": stopped_iso,
                "active_assignments": 0,
                "usage_delta_cu": 2.73,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(RunnerError, match="card_id=942"):
        settle_closed_session(
            runs_root=runs_root,
            run_key="shadow-a-s3c3-f4",
            stopped_at=stopped_iso,
            evidence_path=ev_json,
            transport=spy_t,
            now_fn=lambda: now_dt,
            boot_attempts_ledger=shared_ledger,
        )
    assert cli_cmds == []

    # 3. Append `machine_stopped` for `a1b2c3d4e5f60708` -> BOTH unblock cleanly!
    row_stop = {
        "event": "machine_stopped",
        "ts_utc": (now_dt - timedelta(minutes=10)).isoformat(),
        "card_id": "942",
        "accelerator": "A100",
        "transport": "public_api",
        "attempt_id": "att-942-active-1",
        "machine_key": "a1b2c3d4e5f60708",
        "reason": "stopped",
    }
    with shared_ledger.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row_stop, sort_keys=True) + "\n")

    assert _find_active_public_api_machines_in_shared_ledger(shared_ledger, now_utc=now_dt) == []
    # Legacy `cli` active-machine guard now passes cleanly!
    runner_cli._check_and_block_if_active_public_api_vm_present(session_name="sv-cli-942ok")
    # `--settle-closed-session` now proceeds and settles cleanly!
    res = settle_closed_session(
        runs_root=runs_root,
        run_key="shadow-a-s3c3-f4",
        stopped_at=stopped_iso,
        evidence_path=ev_json,
        transport=spy_t,
        now_fn=lambda: now_dt,
        boot_attempts_ledger=shared_ledger,
    )
    assert res["ok"] is True and res["status"] == "settled"
    assert cli_cmds == ["sessions", "usage"]

    # 4. Verify plug-in hook when `#942` r2.1 exposes `boot_ledger.list_active_public_api_machines`!
    monkeypatch.setattr(
        bl_mod,
        "list_active_public_api_machines",
        lambda p: [{"card_id": "942", "machine_key": "deadbeef12345678", "accelerator": "G4"}],
        raising=False,
    )
    with pytest.raises(RunnerError, match="card_id=942"):
        runner_cli._check_and_block_if_active_public_api_vm_present(session_name="sv-cli-hook")


# ---------------------------------------------------------------------------
# 20. CR r4.3 Canonical Shared Boot Module SHA-256 Pin (`#942` r2.1 Verbatim Parity)
# ---------------------------------------------------------------------------


def test_r4_3_shared_boot_modules_match_canonical_card_942_r2_1_sha256() -> None:
    """Pin exact 64-hex SHA-256 of the 3 shared boot files copied verbatim from Card #942 r2.1.

    Any 1-byte drift between `stock-analyzer/scripts/r33_colab/runner/` and
    `colab-mining/work/942-shared-boot-files/` MUST turn RED immediately!
    """
    # Card #1040 r4 (Suggestion 1 path-scrubbing in boot_ledger.py): pinned to current StockVision runner revisions
    # (intentionally diverged from colab-mining; do not bulk-copy until constants are split).
    expected_hashes = {
        "boot_ledger.py": "28d49dc5f78a7aa0e3894b5c216fea39c73111ae58b2648267e1b832a3aa7f7c",
        "public_api.py": "91de1ee014c601b1f7001d059432ab607bddf53a807a5b4d1783e026b705b52b",
        "public_api_watchdog.py": "7b8bd5b04408becda265cb0075834c721870c0dcd57c056865c95da5de899bab",
    }
    runner_dir = Path(__file__).resolve().parents[1]
    for filename, want_sha in expected_hashes.items():
        actual_sha = sha256_file(runner_dir / filename)
        assert actual_sha == want_sha, (
            f"shared_boot_module_sha256_drift:{filename}:actual={actual_sha}:expected={want_sha}"
        )


# ---------------------------------------------------------------------------
# 21. CR r4.3 H1 (`attempt_id` Passed to BOTH `arm_watchdog_state` and `reserve_boot_attempt`)
# ---------------------------------------------------------------------------


def test_r4_4_h1_503_no_vm_then_watchdog_deadline_writes_machine_stopped_and_unblocks_next_boots(
    tmp_path: Path,
) -> None:
    """CR r4.3 H1 Test 1: `POST` returns 503 (no VM created) -> watchdog fires after deadline &
    confirms 0 VMs -> writes `machine_stopped` for the exact `attempt_id` -> 0 active machines in
    shared `boot_attempts.jsonl`, and BOTH subsequent `public_api` GPU and legacy `cli` boots are allowed!
    """
    from dataclasses import replace
    from scripts.r33_colab.runner.boot_ledger import check_boot_allowed, read_boot_ledger_snapshot

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    api_state.post_fail_503_no_create = True
    # Card #996 SA Rule 1(3): post-503 list_runtimes unreadable keeps watchdog armed & enters UnconfirmedVmError.
    api_state.list_fail_after_post = 503
    ledger = tmp_path / "h1_503_ledger.jsonl"
    ledger.write_text("", encoding="utf-8")

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg = replace(cfg, boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    with pytest.raises(UnconfirmedVmError):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-h1-503")

    api_state.list_fail_after_post = None

    wd_state_path = cfg.run_dir / WATCHDOG_STATE_FILENAME
    wd_before = load_watchdog_state(wd_state_path)
    assert wd_before.get("attempt_id"), "watchdog state MUST persist attempt_id matching boot_attempt!"

    # Advance past 3h deadline so watchdog reconciles & confirms 0 VMs -> writes `machine_stopped`.
    clock.advance(4 * 3600)
    res = run_watchdog_loop(
        wd_state_path,
        reconcile_once=True,
        api_client=_make_api_client(api_state, clock),
        time_fn=clock.epoch,
        sleep_fn=clock.sleep,
        notify_fn=lambda *_: False,
    )
    assert res["verified"] is True
    assert not api_state.runtimes

    rows = [json.loads(ln) for ln in ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    stopped_rows = [r for r in rows if r.get("event") == "machine_stopped"]
    assert len(stopped_rows) == 1
    assert stopped_rows[0]["attempt_id"] == wd_before["attempt_id"]

    check_now = max(clock.now(), datetime.now(timezone.utc)) + timedelta(minutes=1)
    snap = read_boot_ledger_snapshot(ledger, now_utc=check_now)
    assert len(snap.active_public_api_runtimes) == 0

    next_boot_at = check_now + timedelta(hours=1)
    check_boot_allowed(ledger, now_utc=next_boot_at, transport="public_api", accelerator="L4")
    check_boot_allowed(ledger, now_utc=next_boot_at, transport="cli", accelerator="L4")


def test_r4_4_h1_boot_succeeds_runner_killed_skipping_teardown_then_watchdog_deletes_and_unblocks_next_boots(
    tmp_path: Path,
) -> None:
    """CR r4.3 H1 Test 2: `POST` succeeds -> runner dies mid-run skipping runner teardown ->
    watchdog deletes VM & confirms 0 VMs -> writes `machine_stopped` for the exact `attempt_id` ->
    0 active machines in shared `boot_attempts.jsonl`, and BOTH subsequent `public_api` GPU and
    legacy `cli` boots are allowed!
    """
    from dataclasses import replace
    import shutil
    from scripts.r33_colab.runner.boot_ledger import check_boot_allowed, read_boot_ledger_snapshot

    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    ledger = tmp_path / "h1_kill_ledger.jsonl"
    ledger.write_text("", encoding="utf-8")

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg = replace(cfg, boot_attempts_ledger=ledger)
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )

    # Snapshot live state at poll entry (before any runner teardown) to model hard `kill -9`!
    snap_dir = tmp_path / "killed_run_snap"
    killed_ledger = tmp_path / "h1_killed_ledger.jsonl"
    captured_runtimes: dict[str, Any] = {}

    def _simulate_kill_9(*_args: Any, **_kwargs: Any) -> Any:
        shutil.copytree(cfg.run_dir, snap_dir)
        shutil.copy2(ledger, killed_ledger)
        captured_runtimes.update(api_state.runtimes)
        raise RuntimeError("simulated_kill_9_skip_runner_teardown")

    runner._poll_loop = _simulate_kill_9  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="simulated_kill_9_skip_runner_teardown"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-h1-kill")

    # Restore the live VM that survived runner death and point snapshotted watchdog state to `killed_ledger`.
    api_state.runtimes.update(captured_runtimes)
    assert len(api_state.runtimes) == 1
    st_path = snap_dir / WATCHDOG_STATE_FILENAME
    wd_doc = load_watchdog_state(st_path)
    assert wd_doc.get("attempt_id"), "watchdog state MUST persist attempt_id matching boot_attempt!"
    wd_doc["boot_attempts_ledger"] = str(killed_ledger)
    wd_doc["disarmed"] = False
    wd_doc["run_dir"] = str(snap_dir)
    st_path.write_text(json.dumps(wd_doc, sort_keys=True), encoding="utf-8")

    # Watchdog expires past 3h deadline, deletes VM, verifies 0 VMs, and writes `machine_stopped`!
    clock.advance(4 * 3600)
    res = run_watchdog_loop(
        st_path,
        reconcile_once=True,
        api_client=_make_api_client(api_state, clock),
        time_fn=clock.epoch,
        sleep_fn=clock.sleep,
        notify_fn=lambda *_: False,
    )
    assert res["verified"] is True
    assert not api_state.runtimes

    rows = [json.loads(ln) for ln in killed_ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    stopped_rows = [r for r in rows if r.get("event") == "machine_stopped"]
    assert len(stopped_rows) == 1
    assert stopped_rows[0]["attempt_id"] == wd_doc["attempt_id"]

    check_now = max(clock.now(), datetime.now(timezone.utc)) + timedelta(minutes=1)
    snap = read_boot_ledger_snapshot(killed_ledger, now_utc=check_now)
    assert len(snap.active_public_api_runtimes) == 0

    next_boot_at = check_now + timedelta(hours=1)
    check_boot_allowed(killed_ledger, now_utc=next_boot_at, transport="public_api", accelerator="L4")
    check_boot_allowed(killed_ledger, now_utc=next_boot_at, transport="cli", accelerator="L4")
