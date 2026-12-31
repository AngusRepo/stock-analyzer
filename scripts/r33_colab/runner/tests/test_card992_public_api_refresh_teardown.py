"""Offline 0-CU tests for Card #992 Part 1: Public API 55m proactive refresh & teardown reconciliation.

Validates complete parity with `colab-mining/repo` (`#986` `68520e8` + `#971` `45e353d`):
1. 26-hour fake-clock proactive token refresh (~25 cycles, 0 HTTP 403s, 0 CLI-side refreshes).
2. 3-attempt retry + soft-proceed (`> 5m + 30s + cmd_timeout_s`) vs fail-closed (`<= floor`),
   plus immediate non-soft-proceed on HTTP 403, HTTP 404, and endpoint drift.
3. `ColabTransport` forwarding `cmd_timeout_s` to `before_cli_hook` (keeping 1-arg backward compat).
4. `settings.json` `public_api_supported: false -> true` repair on boot and reconnect.
5. Own `client.list_runtimes()` used during mid-run polls, teardown, and `settle_closed_session`
   (0 calls to header-less `colab --public-api sessions`), preserving untouched peer VMs.
6. Non-abuse config 403 (`SERVICE_DISABLED` / missing quota project) does NOT falsely write
   `global_block`, while real abuse 403 (`RESOURCE_EXHAUSTED`, `PERMISSION_DENIED`,
   `ACCOUNT_SUSPENDED`, `suspected abusive activity`, `INELIGIBLE_RUNTIME_SPEC`, `outcome: 5`,
   generic 403) ALWAYS writes compact redacted `global_block` and halts subsequent boots.
7. Zero secret leakage (project ID, OAuth token, proxy token, `*.colab.dev` URL, email) across
   logs, alerts, `cu_ledger.jsonl`, `boot_attempts.jsonl`, and `session_state.json`.
8. Legacy `cli` mode 100% unchanged and canonical `#942` r2.1 shared boot modules untouched.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import stat
import subprocess
from typing import Any

import pytest

from scripts.r33_colab.runner import (
    BootAbuseBlockedError,
    COLAB_CLI_TOKEN_REFRESH_MARGIN_S,
    ColabSessionEntry,
    ColabTransport,
    ColabUsageSnapshot,
    PUBLIC_API_TOKEN_REFRESH_SOFT_PROCEED_BUFFER_S,
    PublicApiHttpError,
    PublicApiRuntime,
    PublicApiRuntimeGoneError,
    PublicApiTokenRefreshFailedError,
    R33ColabRunner,
    RunnerError,
    check_boot_allowed,
    ensure_colab_cli_settings_public_api_supported,
    format_global_block_reason,
    is_non_abuse_config_403,
    parse_expire_time_utc,
    register_api_runtime_in_cli_store,
    settle_closed_session,
)
from scripts.r33_colab.runner.tests.test_card702_public_api_boot import (
    CANARY_ACCOUNT_EMAIL,
    CANARY_OAUTH_TOKEN,
    CANARY_PROXY_TOKEN,
    CANARY_PROXY_URL,
    CANARY_QUOTA_PROJECT as CANARY_PROJECT_ID,
    FakeClock,
    FakePublicApiState,
    FaithfulFakeColabCliTransport,
    _build_fixture,
    _make_api_client,
    _scan_dir_for_secrets,
)
from scripts.r33_colab.runner.transport import sha256_bytes


class StrictNoCliSessionsOrCliRefreshTransport(FaithfulFakeColabCliTransport):
    """Simulates real `google-colab-cli 0.8.1` header-less 403 bug:

    - ANY `colab --public-api sessions` call raises HTTP 403 SERVICE_DISABLED (reproduces #971).
    - ANY `colab --public-api exec|upload|download|ls` call when `token_expires_at - now <= 5 min`
      raises HTTP 403 SERVICE_DISABLED instead of succeeding (reproduces #986 minute-55 bug!).
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.forbidden_cli_sessions_calls: int = 0
        self.forbidden_cli_refresh_403_calls: int = 0

    def _cli(
        self,
        cli_args: list[str],
        *,
        timeout: float | None = None,
    ) -> subprocess.CompletedProcess[str]:
        pub_flag, subcmd, _rest = self._parse_argv_public_api_and_subcmd(cli_args)
        if pub_flag and subcmd == "sessions":
            self.forbidden_cli_sessions_calls += 1
            return subprocess.CompletedProcess(
                ["colab", *cli_args],
                returncode=1,
                stdout="",
                stderr=(
                    "ColabRequestError: Failed to issue request GET "
                    "https://colaboratory.googleapis.com/v1beta/runtimes: Forbidden "
                    "(SERVICE_DISABLED: API has not been used in project or requires a quota project)"
                ),
            )
        return super()._cli(cli_args, timeout=timeout)

    def _simulate_cli_get_session(self, session_name: str, *, public_api: bool) -> dict[str, Any] | None:
        if public_api:
            store = self._load_local_store()
            entry = store.get(session_name)
            if entry is None:
                return None
            exp_dt = parse_expire_time_utc(entry.get("token_expires_at"))
            if exp_dt is None or (exp_dt - self.clock.now()) <= timedelta(seconds=COLAB_CLI_TOKEN_REFRESH_MARGIN_S):
                self.forbidden_cli_refresh_403_calls += 1
                raise RuntimeError(
                    "HTTP 403 Forbidden: SERVICE_DISABLED: CLI attempted header-less refresh within 5m cliff!"
                )
            return entry
        return super()._simulate_cli_get_session(session_name, public_api=public_api)


def _runtime_from_record(rec: dict[str, Any]) -> PublicApiRuntime:
    conn = rec.get("connectionInfo") or {}
    spec = rec.get("runtimeSpec") or {}
    name = str(rec.get("name") or "")
    endpoint = str(rec.get("endpoint") or name.removeprefix("runtimes/"))
    return PublicApiRuntime(
        name=name,
        endpoint=endpoint,
        proxy_url=str(conn.get("url") or ""),
        proxy_token=str(conn.get("token") or ""),
        expire_time=conn.get("expireTime"),
        variant=str(spec.get("variant") or "VARIANT_GPU"),
        accelerator=str(spec.get("accelerator") or "L4"),
        shape=str(spec.get("shape") or "SHAPE_STANDARD"),
    )


def _setup_registered_runner(
    tmp_path: Path,
    *,
    token_ttl_s: float = 3600.0,
    margin_s: float = 600.0,
    max_attempts: int = 3,
    retry_delay_s: float = 30.0,
) -> tuple[R33ColabRunner, FakeClock, FakePublicApiState, StrictNoCliSessionsOrCliRefreshTransport, Path, Path, str]:
    tmp_path.mkdir(parents=True, exist_ok=True)
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=token_ttl_s)
    ledger_path = tmp_path / "boot_attempts.jsonl"
    ledger_path.write_text("", encoding="utf-8")
    cfg, _items, _grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path / "run")
    cfg = replace(
        cfg,
        boot_attempts_ledger=ledger_path,
        boot_card_id="992",
        public_api_token_refresh_margin_s=margin_s,
        public_api_token_refresh_max_attempts=max_attempts,
        public_api_token_refresh_retry_delay_s=retry_delay_s,
    )
    transport = StrictNoCliSessionsOrCliRefreshTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
        use_public_api=True,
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
    rt_id = "sv-r33-992-rt01"
    rec = api_state._mint_runtime_record(rt_id)
    api_state.runtimes[rt_id] = rec
    rt = _runtime_from_record(rec)
    session_name = "sv-992-sess"
    runner._public_api_runtime_id = rt_id
    runner._public_api_session_name = session_name
    runner._apply_public_api_runtime_registration(rt, session_name=session_name, preserve_kernel_state=False)

    # Seed kernel_id in sessions.json to prove proactive refreshes preserve kernel state.
    store_data = json.loads(sessions_store.read_text(encoding="utf-8"))
    store_data[session_name]["kernel_id"] = "kern-preserve-992"
    sessions_store.write_text(json.dumps(store_data, indent=2), encoding="utf-8")

    return runner, clock, api_state, transport, sessions_store, ledger_path, rt_id


# ---------------------------------------------------------------------------
# 1. 26-Hour Fake-Clock Proactive Refresh (~25 Cycles, 0 HTTP 403s)
# ---------------------------------------------------------------------------


def test_26h_fake_clock_proactive_refresh_25_cycles_zero_403_and_zero_cli_sessions(tmp_path: Path) -> None:
    """Card #992 Part 1: 26-hour fake clock with 60-min token TTL refreshes ~25+ times with 0 HTTP 403s."""
    runner, clock, api_state, transport, sessions_store, _ledger, rt_id = _setup_registered_runner(
        tmp_path,
        token_ttl_s=3600.0,
        margin_s=600.0,  # T-10m -> refreshes every ~50m (or ~48m with 120s cmd_timeout)
        max_attempts=3,
        retry_delay_s=30.0,
    )
    session_name = runner._public_api_session_name
    assert session_name is not None

    total_seconds = 26 * 3600
    step_s = 300.0  # 5-minute polling & command ticks
    steps = int(total_seconds // step_s)

    for idx in range(steps):
        clock.advance(step_s)
        # Mid-run poll listing uses own `client.list_runtimes()` — ZERO `colab --public-api sessions`!
        entries = runner._list_session_entries_for_active_backend()
        assert any(e.endpoint == rt_id for e in entries)

        # Simulate periodic CLI command (e.g. exec/download/ls with 120s timeout) triggering hook.
        runner._public_api_before_cli_hook("exec", 120.0)

        # Verify `sessions.json` token NEVER approaches CLI's 5-min cliff (would throw 403!).
        entry = transport._simulate_cli_get_session(session_name, public_api=True)
        assert entry is not None
        assert entry.get("kernel_id") == "kern-preserve-992"
        exp_dt = parse_expire_time_utc(entry.get("token_expires_at"))
        assert exp_dt is not None
        assert (exp_dt - clock.now()).total_seconds() > COLAB_CLI_TOKEN_REFRESH_MARGIN_S

        # Also check poll-level refresh path every other tick.
        if idx % 2 == 0:
            runner._ensure_public_api_registration_and_token("poll", cmd_timeout_s=0.0)

    # 26 hours with 60m TTL and ~48-50m refresh cadence -> ~30 refreshes (strictly >= 25).
    assert 25 <= runner._public_api_token_refresh_count <= 36
    assert transport.forbidden_cli_sessions_calls == 0
    assert transport.forbidden_cli_refresh_403_calls == 0
    assert _scan_dir_for_secrets(runner.config.run_dir) == []


def test_end_to_end_public_api_run_never_calls_colab_public_api_sessions_and_refreshes_proactively(
    tmp_path: Path,
) -> None:
    """Full `R33ColabRunner.run()` over 2.5h fake clock makes 0 `colab --public-api sessions` calls and 0 403s."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    ledger_path = tmp_path / "boot_attempts.jsonl"
    ledger_path.write_text("", encoding="utf-8")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(
        tmp_path / "e2e",
        poll_interval_seconds=300.0,
    )
    cfg = replace(cfg, boot_attempts_ledger=ledger_path, boot_card_id="992")
    transport = StrictNoCliSessionsOrCliRefreshTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
        use_public_api=True,
    )
    out_bytes = b"trained-992-model"
    out_rel = "models/catboost_full_fit.cbm"
    transport.remote_fs[f"{cfg.remote_root}/outbox/{out_rel}"] = out_bytes
    # 30 polls * 5 min = 2.5 hours (crosses two 60-min token boundaries inside 3h max runtime).
    transport.status_poll_sequence = [
        {"state": "running", "completed_tasks": [f"t{i}"], "outbox_files": []}
        for i in range(30)
    ] + [
        {
            "state": "completed",
            "completed_tasks": [f"t{i}" for i in range(30)],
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
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-992-e2e")
    assert res.status == "completed"
    assert res.session_stopped is True
    assert transport.forbidden_cli_sessions_calls == 0
    assert transport.forbidden_cli_refresh_403_calls == 0
    assert not any(
        argv[:2] == ["--public-api", "sessions"] or argv[:1] == ["sessions"]
        for argv in transport.recorded_argvs
    )
    assert runner._public_api_token_refresh_count >= 2
    assert _scan_dir_for_secrets(cfg.run_dir) == []
    assert _scan_dir_for_secrets(ledger_path.parent) == []


# ---------------------------------------------------------------------------
# 2. Soft-Proceed vs Fail-Closed Boundary & Non-Soft-Proceed Errors (#986)
# ---------------------------------------------------------------------------


def test_refresh_fails_3x_soft_proceed_above_floor_and_fail_closed_at_or_below_floor(tmp_path: Path) -> None:
    """After 3 failed refresh attempts:
    - remaining > 5m + 30s + cmd_timeout_s -> soft-proceed (warn + ledger event, returns False).
    - remaining <= 5m + 30s + cmd_timeout_s -> fail-closed `PublicApiTokenRefreshFailedError`.
    """
    runner, clock, api_state, _transport, _store, _ledger, _rt_id = _setup_registered_runner(
        tmp_path,
        token_ttl_s=3600.0,
        margin_s=600.0,
        max_attempts=3,
        retry_delay_s=10.0,  # 2 sleeps = 20s consumed during 3 attempts
    )
    cmd_timeout_s = 120.0
    # Floor = 300 + 30 + 120 = 450s.
    # Start at T-500s -> after 2*10s=20s of retry sleep, remaining_final = 480s > 450s -> SOFT-PROCEED!
    clock.advance(3600.0 - 500.0)
    api_state.get_error_queue = [500, 500, 500]
    res = runner._ensure_public_api_registration_and_token("exec", cmd_timeout_s=cmd_timeout_s)
    assert res is False
    assert any("runtime_token_refresh_deferred" in line for line in runner.logs)
    ledger_events = [
        json.loads(line)
        for line in (runner.config.run_dir / "cu_ledger.jsonl").read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    deferred = [e for e in ledger_events if e.get("event") == "public_api_token_refresh_deferred"]
    assert len(deferred) == 1
    assert deferred[0]["attempts"] == 3
    assert deferred[0]["usable_floor_s"] == pytest.approx(
        COLAB_CLI_TOKEN_REFRESH_MARGIN_S + PUBLIC_API_TOKEN_REFRESH_SOFT_PROCEED_BUFFER_S + cmd_timeout_s
    )

    # Now advance so remaining_final <= 450s (start at remaining=460s -> after 20s sleep -> 440s <= 450s) -> FAIL-CLOSED!
    clock.advance(20.0)  # remaining now 460s
    api_state.get_error_queue = [500, 500, 500]
    with pytest.raises(PublicApiTokenRefreshFailedError) as ei:
        runner._ensure_public_api_registration_and_token("exec", cmd_timeout_s=cmd_timeout_s)
    assert ei.value.attempts == 3
    assert ei.value.token_expired is False
    assert ei.value.endpoint_changed is False

    # Advance past expiry -> token_expired=True!
    clock.advance(500.0)
    api_state.get_error_queue = [500, 500, 500]
    with pytest.raises(PublicApiTokenRefreshFailedError) as ei_exp:
        runner._ensure_public_api_registration_and_token("exec", cmd_timeout_s=0.0)
    assert ei_exp.value.attempts == 3
    assert ei_exp.value.token_expired is True


def test_refresh_stale_non_advancing_expire_time_retries_and_fails_closed_at_floor(tmp_path: Path) -> None:
    """If GET returns an `expire_time` that did not advance, retry 3x and fail closed when <= floor."""
    runner, clock, api_state, _transport, _store, _ledger, rt_id = _setup_registered_runner(
        tmp_path,
        token_ttl_s=3600.0,
        margin_s=600.0,
        max_attempts=3,
        retry_delay_s=0.0,
    )
    stale_expire = api_state.runtimes[rt_id]["connectionInfo"]["expireTime"]
    get_calls = 0

    def stale_get_runtime(rid: str, *, allow_404: bool = False) -> PublicApiRuntime:
        nonlocal get_calls
        get_calls += 1
        rec = dict(api_state.runtimes[rid])
        rec["connectionInfo"] = {**rec["connectionInfo"], "expireTime": stale_expire}
        return _runtime_from_record(rec)

    runner._public_api_client.get_runtime = stale_get_runtime  # type: ignore[method-assign]
    # Advance to 320s remaining (<= 330s floor for cmd_timeout_s=0) -> retries 3x then raises!
    clock.advance(3600.0 - 320.0)
    with pytest.raises(PublicApiTokenRefreshFailedError) as ei:
        runner._ensure_public_api_registration_and_token("exec", cmd_timeout_s=0.0)
    assert get_calls == 3
    assert ei.value.attempts == 3
    assert "expire_time_not_advanced" in str(ei.value)


def test_refresh_never_soft_proceeds_on_403_404_or_endpoint_drift(tmp_path: Path) -> None:
    """Even with 50 min left on old token, 403 / 404 / endpoint drift fail closed on attempt 1 (NO soft-proceed)."""
    # 1) HTTP 403 -> immediate BootAbuseBlockedError on attempt 1
    r1, _c1, s1, _t1, _st1, _l1, _id1 = _setup_registered_runner(tmp_path / "c403", retry_delay_s=0.0)
    s1.get_error_queue = [403]
    with pytest.raises(BootAbuseBlockedError):
        r1._ensure_public_api_registration_and_token("exec", cmd_timeout_s=0.0, force_refresh=True)
    assert len(s1.get_calls) == 1

    # 2) HTTP 404 -> immediate PublicApiRuntimeGoneError on attempt 1 (NO global_block!)
    r2, _c2, s2, _t2, _st2, l2, _id2 = _setup_registered_runner(tmp_path / "c404", retry_delay_s=0.0)
    s2.get_error_queue = [404]
    with pytest.raises(PublicApiRuntimeGoneError):
        r2._ensure_public_api_registration_and_token("exec", cmd_timeout_s=0.0, force_refresh=True)
    assert len(s2.get_calls) == 1
    check_boot_allowed(l2, now_utc=_c2.now())  # 404 never blocks ledger

    # 3) Endpoint drift -> immediate PublicApiTokenRefreshFailedError(endpoint_changed=True) on attempt 1
    r3, c3, s3, _t3, _st3, _l3, id3 = _setup_registered_runner(tmp_path / "cdrift", retry_delay_s=0.0)
    drift_calls = 0

    def drifted_get(rid: str, *, allow_404: bool = False) -> PublicApiRuntime:
        nonlocal drift_calls
        drift_calls += 1
        rec = s3._mint_runtime_record("sv-r33-drifted-other-vm")
        return _runtime_from_record(rec)

    r3._public_api_client.get_runtime = drifted_get  # type: ignore[method-assign]
    with pytest.raises(PublicApiTokenRefreshFailedError) as ei:
        r3._ensure_public_api_registration_and_token("exec", cmd_timeout_s=0.0, force_refresh=True)
    assert drift_calls == 1
    assert ei.value.endpoint_changed is True
    assert ei.value.reason == "endpoint_mismatch"


def test_refresh_recovers_token_expiry_from_sessions_json_when_memory_none(tmp_path: Path) -> None:
    """When `_public_api_token_expires_at` is None, reads `token_expires_at` from `sessions.json`."""
    runner, clock, api_state, _transport, _store, _ledger, _rt_id = _setup_registered_runner(
        tmp_path, token_ttl_s=3600.0, margin_s=600.0
    )
    runner._public_api_token_expires_at = None
    # Token still has 60m left > 10m margin -> reads from sessions.json and does NOT issue redundant GET!
    refreshed = runner._ensure_public_api_registration_and_token("exec", cmd_timeout_s=0.0)
    assert refreshed is False
    assert len(api_state.get_calls) == 0
    assert runner._public_api_token_expires_at is not None


# ---------------------------------------------------------------------------
# 3. ColabTransport `cmd_timeout_s` Forwarding & 1-Arg Backward Compat
# ---------------------------------------------------------------------------


def test_transport_forwards_cmd_timeout_s_to_before_cli_hook_and_keeps_1arg_compat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`ColabTransport` forwards `cmd_timeout_s` to 2-arg hooks and preserves 1-arg hook compatibility."""
    seen_2arg: list[tuple[str, float]] = []
    t2 = ColabTransport(
        use_public_api=True,
        cli_timeout_s=240.0,
        before_cli_hook=lambda op, timeout_s: seen_2arg.append((op, timeout_s)),
    )
    monkeypatch.setattr(
        t2,
        "_cli",
        lambda args, timeout=None: subprocess.CompletedProcess(["colab", *args], 0, "ok\n", ""),
    )
    t2._cli_ok("download", ["--public-api", "download", "-s", "s1", "/r", "/l"], timeout=180.0)
    t2._cli_ok("ls", ["--public-api", "ls", "-s", "s1", "/r"])  # falls back to cli_timeout_s=240.0
    assert seen_2arg == [("download", 180.0), ("ls", 240.0)]

    # 1-arg legacy hook still works without TypeError!
    seen_1arg: list[str] = []
    t1 = ColabTransport(
        use_public_api=True,
        cli_timeout_s=240.0,
        before_cli_hook=lambda op: seen_1arg.append(op),
    )
    monkeypatch.setattr(
        t1,
        "_cli",
        lambda args, timeout=None: subprocess.CompletedProcess(["colab", *args], 0, "ok\n", ""),
    )
    t1._cli_ok("upload", ["--public-api", "upload", "-s", "s1", "/l", "/r"], timeout=90.0)
    assert seen_1arg == ["upload"]

    # Verify cmd_timeout_s shifts proactive refresh trigger earlier (10m + 10m = 20m).
    runner, clock, api_state, _tr, _store, _ledger, _rt_id = _setup_registered_runner(
        tmp_path, token_ttl_s=3600.0, margin_s=600.0
    )
    clock.advance(45 * 60.0)  # 15m left (> 10m margin, but <= 10m + 6m = 16m!)
    assert runner._ensure_public_api_registration_and_token("exec", cmd_timeout_s=0.0) is False
    assert runner._ensure_public_api_registration_and_token("exec", cmd_timeout_s=360.0) is True
    assert runner._public_api_token_refresh_count == 1


# ---------------------------------------------------------------------------
# 4. `settings.json` `public_api_supported: false -> true` Repair (#986)
# ---------------------------------------------------------------------------


def test_settings_json_public_api_supported_false_repaired_preserving_other_keys_on_boot_and_reconnect(
    tmp_path: Path,
) -> None:
    """Repairs `public_api_supported: false -> true` while preserving all other keys & 0600 mode."""
    cfg_dir = tmp_path / "colab-cfg"
    cfg_dir.mkdir(parents=True)
    settings_path = cfg_dir / "settings.json"
    settings_path.write_text(
        json.dumps({"public_api_supported": False, "theme": "dark", "custom_flag": 42}, indent=2),
        encoding="utf-8",
    )

    info = ensure_colab_cli_settings_public_api_supported(settings_path=settings_path)
    assert info["repaired"] is True
    assert info["previous"] is False
    assert info["current"] is True
    repaired_doc = json.loads(settings_path.read_text(encoding="utf-8"))
    assert repaired_doc == {"public_api_supported": True, "theme": "dark", "custom_flag": 42}
    assert stat.S_IMODE(settings_path.stat().st_mode) == 0o600

    # Second call is a clean no-op.
    info2 = ensure_colab_cli_settings_public_api_supported(settings_path=settings_path)
    assert info2["repaired"] is False

    # Missing file is a clean no-op (never creates settings.json).
    missing_p = tmp_path / "no_settings.json"
    info_missing = ensure_colab_cli_settings_public_api_supported(settings_path=missing_p)
    assert info_missing["existed"] is False
    assert not missing_p.exists()

    # Boot flow repairs sibling settings.json automatically before preflight/POST.
    tmp_path.mkdir(parents=True, exist_ok=True)
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    ledger_path = tmp_path / "boot_attempts.jsonl"
    ledger_path.write_text("", encoding="utf-8")
    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path / "boot_run")
    cfg = replace(cfg, boot_attempts_ledger=ledger_path, boot_card_id="992")
    sib_settings = sessions_store.parent / "settings.json"
    sib_settings.parent.mkdir(parents=True, exist_ok=True)
    sib_settings.write_text(json.dumps({"public_api_supported": False, "keep": "yes"}), encoding="utf-8")
    transport = StrictNoCliSessionsOrCliRefreshTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
        use_public_api=True,
    )
    transport.status_poll_sequence = [{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
    )
    res = runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-settings-repair")
    assert res.status == "completed"
    assert json.loads(sib_settings.read_text(encoding="utf-8")) == {
        "public_api_supported": True,
        "keep": "yes",
    }


# ---------------------------------------------------------------------------
# 5. Teardown Uses Own `list_runtimes()` & Classifies Config 403 vs Real 403 (#971)
# ---------------------------------------------------------------------------


def test_teardown_uses_own_list_runtimes_not_cli_sessions_and_preserves_peer_vms(tmp_path: Path) -> None:
    """Teardown lists peers via `client.list_runtimes()` (0 `colab --public-api sessions` calls),
    leaves peer VMs untouched, and still fails closed if unaccounted assignments exceed peer count."""
    runner, clock, api_state, transport, _store, _ledger, own_rt = _setup_registered_runner(tmp_path)
    peer_rt = "sv-r33-peer-untouched"
    api_state.runtimes[peer_rt] = api_state._mint_runtime_record(peer_rt)

    # Usage reports 1 active assignment (the untouched peer VM) after own VM is deleted.
    vstop = runner._stop_and_verify_public_api_gone(
        runner._public_api_session_name or "sv-992-sess",
        runtime_id=own_rt,
    )
    assert vstop.verified is True
    assert own_rt not in api_state.runtimes
    assert peer_rt in api_state.runtimes  # Peer VM strictly untouched!
    assert vstop.foreign_sessions == (peer_rt,)
    assert transport.forbidden_cli_sessions_calls == 0

    # If an extra unaccounted assignment remains (active_assignments=2 > 1 peer), MUST fail closed!
    own_rt2 = "sv-r33-992-rt02"
    api_state.runtimes[own_rt2] = api_state._mint_runtime_record(own_rt2)
    api_state.usage_force_active_assignments_after_delete = 2
    runner.config = replace(runner.config, stop_max_attempts=1, stop_retry_backoff_s=(0.0,))
    vstop_fail = runner._stop_and_verify_public_api_gone("sv-992-sess2", runtime_id=own_rt2)
    assert vstop_fail.verified is False
    assert vstop_fail.foreign_sessions == (peer_rt,)
    assert "usage_active_assignments_nonzero:2" in (vstop_fail.failure_reason or "")


@pytest.mark.parametrize(
    "error_reason,error_code,message",
    [
        (
            "SERVICE_DISABLED",
            "PERMISSION_DENIED",
            f"Colab API has not been used in project {CANARY_PROJECT_ID} before or it is disabled.",
        ),
        (
            "USER_PROJECT_DENIED",
            "PERMISSION_DENIED",
            "Your application is authenticating by using local Application Default Credentials. requires a quota project.",
        ),
        (
            None,
            "PERMISSION_DENIED",
            "API has not been used in project 123456789012 before or it is disabled. Enable it by visiting https://console.developers.google.com/",
        ),
        (
            None,
            None,
            "HTTP 403 Forbidden: x-goog-user-project header is missing on request",
        ),
    ],
)
def test_teardown_non_abuse_config_403_does_not_write_global_block(
    tmp_path: Path,
    error_reason: str | None,
    error_code: str | None,
    message: str,
) -> None:
    """Card #992 / #971: Teardown reconciliation hitting non-abuse config 403 (`SERVICE_DISABLED` /
    missing quota project) logs an alert without writing `global_block`, leaving future boots unblocked."""
    runner, clock, api_state, transport, _store, ledger_path, own_rt = _setup_registered_runner(tmp_path)
    runner.config = replace(runner.config, stop_max_attempts=1, stop_retry_backoff_s=(0.0,))

    def config_403_list() -> list[dict[str, Any]]:
        exc = PublicApiHttpError(
            f"public_api_http_403:GET /v1beta/runtimes:{message}",
            status_code=403,
            error_code=error_code,
            response_excerpt=json.dumps({"error": {"code": 403, "status": error_code, "reason": error_reason, "message": message}}),
        )
        if error_reason:
            setattr(exc, "error_reason", error_reason)
        raise exc

    runner._public_api_client.list_runtimes = config_403_list  # type: ignore[method-assign]
    vstop = runner._stop_and_verify_public_api_gone("sv-992-sess", runtime_id=own_rt)
    assert vstop.verified is False
    assert any(a.code == "public_api_teardown_config_403_not_abuse" for a in runner.alerts)
    assert not any(a.code == "boot_abuse_blocked" for a in runner.alerts)
    # Shared boot ledger MUST NOT have `global_block`!
    check_boot_allowed(ledger_path, now_utc=clock.now() + timedelta(hours=1))
    assert "global_block" not in ledger_path.read_text(encoding="utf-8")
    assert _scan_dir_for_secrets(runner.config.run_dir) == []
    assert CANARY_PROJECT_ID not in "\n".join(runner.logs)


@pytest.mark.parametrize(
    "error_code,message",
    [
        ("RESOURCE_EXHAUSTED", "Quota or abuse limit hit: RESOURCE_EXHAUSTED"),
        ("PERMISSION_DENIED", "Caller does not have permission to access Colab runtime"),
        ("ACCOUNT_SUSPENDED", "Account suspended due to policy violation"),
        ("PERMISSION_DENIED", "Runtime assignment rejected: suspected abusive activity"),
        ("INVALID_ARGUMENT", "INELIGIBLE_RUNTIME_SPEC for this account"),
        (None, "{'outcome': 5, 'error': 'assignment refused'}"),
        (None, "HTTP 403 Forbidden"),
        ("ACCOUNT_SUSPENDED", "SERVICE_DISABLED combined with ACCOUNT_SUSPENDED"),
    ],
)
def test_teardown_real_abuse_403_always_writes_global_block_and_stops_subsequent_boots(
    tmp_path: Path,
    error_code: str | None,
    message: str,
) -> None:
    """Card #992 / #971: Real abuse/permission/suspension 403 during teardown MUST write compact
    `global_block` to shared ledger and block ALL subsequent boots!"""
    runner, clock, api_state, _transport, _store, ledger_path, own_rt = _setup_registered_runner(tmp_path)
    runner.config = replace(runner.config, stop_max_attempts=1, stop_retry_backoff_s=(0.0,))

    def abuse_403_list() -> list[dict[str, Any]]:
        raise PublicApiHttpError(
            f"public_api_http_403:GET /v1beta/runtimes:{message} {CANARY_PROJECT_ID} {CANARY_PROXY_URL}",
            status_code=403,
            error_code=error_code,
            response_excerpt=json.dumps({"error": {"code": 403, "status": error_code, "message": message}}),
        )

    runner._public_api_client.list_runtimes = abuse_403_list  # type: ignore[method-assign]
    vstop = runner._stop_and_verify_public_api_gone("sv-992-sess", runtime_id=own_rt)
    assert vstop.verified is False
    assert any(a.code == "boot_abuse_blocked" for a in runner.alerts)

    # Shared ledger MUST have `global_block` with compact reason & zero secrets!
    rows = [json.loads(line) for line in ledger_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    block_rows = [r for r in rows if r.get("event") == "global_block"]
    assert len(block_rows) == 1
    reason_str = str(block_rows[0].get("reason") or "")
    assert len(reason_str) <= 300
    assert "http=403" in reason_str or "403" in reason_str or "outcome" in reason_str or "INELIGIBLE" in reason_str
    assert CANARY_PROJECT_ID not in reason_str
    assert "colab.dev" not in reason_str
    assert CANARY_OAUTH_TOKEN not in reason_str

    with pytest.raises(BootAbuseBlockedError):
        check_boot_allowed(ledger_path, now_utc=clock.now() + timedelta(hours=2))


def test_settle_closed_session_public_api_uses_list_runtimes_and_classifies_403(tmp_path: Path) -> None:
    """`settle_closed_session` in Public API mode uses `api_client.list_runtimes()` (0 CLI `sessions` calls)
    and classifies config 403 vs real abuse 403 identically."""
    tmp_path.mkdir(parents=True, exist_ok=True)
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    runs_root = tmp_path / "runs"
    run_key = "r33-992-settle"
    run_dir = runs_root / run_key
    run_dir.mkdir(parents=True)
    started_dt = clock.now() - timedelta(hours=1)
    stopped_dt = clock.now() - timedelta(minutes=10)
    (run_dir / "session_state.json").write_text(
        json.dumps(
            {
                "cumulative_cu": 0.0,
                "monthly_cu": {},
                "active_session": {
                    "session_name": "sv-992-settle-s1",
                    "boot_backend": "public_api",
                    "started_at_iso": started_dt.isoformat(),
                    "prior_cumulative_cu": 0.0,
                    "prior_month_cu": 0.0,
                },
            }
        ),
        encoding="utf-8",
    )
    ev_path = tmp_path / "evidence.json"
    ev_path.write_text(
        json.dumps(
            {
                "session_name": "sv-992-settle-s1",
                "stopped": True,
                "stopped_at": stopped_dt.isoformat(),
                "usage_delta_cu": 1.25,
            }
        ),
        encoding="utf-8",
    )
    ledger_path = tmp_path / "boot_attempts.jsonl"
    ledger_path.write_text("", encoding="utf-8")
    sessions_store = tmp_path / "sessions.json"
    sessions_store.write_text("{}", encoding="utf-8")

    transport = StrictNoCliSessionsOrCliRefreshTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256="a" * 64,
        default_producer_sha="b" * 40,
        use_public_api=True,
    )
    client = _make_api_client(api_state, clock)

    # 1) Non-abuse config 403 on list_runtimes fails closed WITHOUT writing global_block!
    orig_list = client.list_runtimes

    def cfg_403() -> list[dict[str, Any]]:
        raise PublicApiHttpError(
            "public_api_http_403:GET /v1beta/runtimes:SERVICE_DISABLED: requires a quota project",
            status_code=403,
            error_code="PERMISSION_DENIED",
        )

    client.list_runtimes = cfg_403  # type: ignore[method-assign]
    with pytest.raises(RunnerError, match="settle_remote_sessions_check_failed"):
        settle_closed_session(
            runs_root=runs_root,
            run_key=run_key,
            stopped_at=stopped_dt.isoformat(),
            evidence_path=ev_path,
            transport=transport,
            now_fn=clock.now,
            boot_attempts_ledger=ledger_path,
            boot_card_id="992",
            public_api_client=client,
        )
    assert transport.forbidden_cli_sessions_calls == 0
    check_boot_allowed(ledger_path, now_utc=clock.now())

    # 2) Clean list_runtimes() == [] settles cleanly with 0 CLI `sessions` calls!
    client.list_runtimes = orig_list  # type: ignore[method-assign]
    res = settle_closed_session(
        runs_root=runs_root,
        run_key=run_key,
        stopped_at=stopped_dt.isoformat(),
        evidence_path=ev_path,
        transport=transport,
        now_fn=clock.now,
        boot_attempts_ledger=ledger_path,
        boot_card_id="992",
        public_api_client=client,
    )
    assert res["ok"] is True
    assert res["status"] == "settled"
    assert transport.forbidden_cli_sessions_calls == 0


# ---------------------------------------------------------------------------
# 6. Compact Structured `format_global_block_reason` & Secret Redaction
# ---------------------------------------------------------------------------


def test_format_global_block_reason_strips_rich_boxes_and_redacts_all_secrets() -> None:
    """Rich 80-col wrapped 403 tracebacks produce compact <=280-char structured reason with ZERO secrets."""
    colab_dev_url = "https://8080-gpu-l4-s-canary992.prod.colab.dev/?token=secret_tok_992"
    rich_err = (
        "╭─────────────────────── Traceback (most recent call last) ───────────────────────╮\n"
        "│ /opt/venv/lib/python3.12/site-packages/colab_cli/client.py:210 in _request      │\n"
        f"│   Authorization: Bearer {CANARY_OAUTH_TOKEN}                                    │\n"
        f"│   x-goog-user-project: {CANARY_PROJECT_ID}                                      │\n"
        f"│   proxy: {colab_dev_url}                                                        │\n"
        "╰─────────────────────────────────────────────────────────────────────────────────╯\n"
        "ColabRequestError: Failed to issue request GET\n"
        "https://colaboratory.googleapis.com/v1beta/runtimes/sv-r33-secret-id-99:\n"
        f"Forbidden status=PERMISSION_DENIED reason=ACCOUNT_SUSPENDED for {CANARY_ACCOUNT_EMAIL}"
    )
    out = format_global_block_reason(
        "colab_exec",
        "http_403",
        rich_err,
        extra_secrets=(CANARY_PROJECT_ID, CANARY_OAUTH_TOKEN, CANARY_PROXY_TOKEN, CANARY_ACCOUNT_EMAIL),
        api_base="https://colaboratory.googleapis.com",
        max_chars=280,
    )
    assert len(out) <= 280
    assert "http=403" in out
    assert "status=PERMISSION_DENIED" in out
    assert "reason=ACCOUNT_SUSPENDED" in out
    assert "url=colaboratory.googleapis.com/v1beta/runtimes/{runtime_id}" in out
    for box_ch in ("╭", "╰", "│", "─"):
        assert box_ch not in out
    for secret in (CANARY_PROJECT_ID, CANARY_OAUTH_TOKEN, CANARY_PROXY_TOKEN, CANARY_ACCOUNT_EMAIL, "colab.dev"):
        assert secret not in out


# ---------------------------------------------------------------------------
# 7. Legacy `cli` Mode Unchanged & Canonical Shared Boot Modules Untouched
# ---------------------------------------------------------------------------


def test_legacy_cli_mode_behavior_unchanged_and_shared_boot_modules_untouched(tmp_path: Path) -> None:
    """Legacy `cli` mode continues calling `transport.list_session_entries()`, leaves `before_cli_hook=None`,
    and the 3 canonical `#942` r2.1 shared boot modules remain byte-for-byte identical."""
    cfg, _items, _grant, _store, _shim, _prod = _build_fixture(tmp_path, boot_backend="cli")

    class LegacyCliTransport(ColabTransport):
        def __init__(self) -> None:
            super().__init__(use_public_api=False)
            self.list_entries_calls = 0

        def list_session_entries(self) -> list[ColabSessionEntry]:
            self.list_entries_calls += 1
            return [ColabSessionEntry(identifier="legacy-sess", is_unnamed_orphan=False, endpoint="ep-1", hardware="L4")]

    tr = LegacyCliTransport()
    runner = R33ColabRunner(config=cfg, transport=tr)
    assert runner.transport.use_public_api is False
    assert runner.transport.before_cli_hook is None
    entries = runner._list_session_entries_for_active_backend()
    assert tr.list_entries_calls == 1
    assert [e.identifier for e in entries] == ["legacy-sess"]

    # Confirm is_non_abuse_config_403 fails closed on generic / abuse 403s.
    assert is_non_abuse_config_403("HTTP 403 Forbidden") is False
    assert is_non_abuse_config_403("PERMISSION_DENIED") is False
    assert is_non_abuse_config_403("RESOURCE_EXHAUSTED") is False
    assert is_non_abuse_config_403("ACCOUNT_SUSPENDED") is False
    assert is_non_abuse_config_403("SERVICE_DISABLED: requires a quota project") is True
    assert is_non_abuse_config_403("SERVICE_DISABLED + ACCOUNT_SUSPENDED") is False

    # Pin canonical `#942` r2.1 shared boot module SHA-256s (0 bytes drift allowed in Part 1).
    runner_dir = Path(__file__).resolve().parents[1]
    # Card #1040 r4 (Suggestion 1 path-scrubbing in boot_ledger.py): pinned to current StockVision runner revisions
    # (intentionally diverged from colab-mining; do not bulk-copy until constants are split).
    expected_sha256 = {
        "boot_ledger.py": "28d49dc5f78a7aa0e3894b5c216fea39c73111ae58b2648267e1b832a3aa7f7c",
        "public_api.py": "91de1ee014c601b1f7001d059432ab607bddf53a807a5b4d1783e026b705b52b",
        "public_api_watchdog.py": "7b8bd5b04408becda265cb0075834c721870c0dcd57c056865c95da5de899bab",
    }
    for fname, want in expected_sha256.items():
        got = hashlib.sha256((runner_dir / fname).read_bytes()).hexdigest()
        assert got == want, f"{fname} drifted: {got} != {want}"
