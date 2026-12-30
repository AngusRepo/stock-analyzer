"""Card #992 CR r1: network outage at token refresh keeps the VM; teardown always sends DELETE."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
import json
from pathlib import Path
import subprocess
from typing import Any, Callable

import pytest
import requests

from scripts.r33_colab.runner import runner as runner_mod
from scripts.r33_colab.runner.runner import (
    PublicApiTokenRefreshFailedError,
    R33ColabRunner,
    is_non_abuse_config_403,
)
from scripts.r33_colab.runner.tests import test_card992_public_api_refresh_teardown as base
from scripts.r33_colab.runner.tests.test_card702_public_api_boot import (
    FakeClock,
    FakePublicApiState,
    _build_fixture,
    _make_api_client,
)
from scripts.r33_colab.runner.transport import sha256_bytes


def _run_with_outage(
    tmp_path: Path,
    outage: tuple[float, float],
    *,
    api_only: bool,
    configure: Callable[[R33ColabRunner, FakePublicApiState], None] | None = None,
) -> tuple[Any, R33ColabRunner, FakePublicApiState, Path]:
    clock = FakeClock()
    t0 = clock.now()
    state = FakePublicApiState(clock, token_ttl_s=3600.0)
    ledger = tmp_path / "boot_attempts.jsonl"
    ledger.write_text("", encoding="utf-8")
    cfg, items, grant, store, shim, prod = _build_fixture(tmp_path / "e2e", poll_interval_seconds=60.0)
    cfg = replace(cfg, boot_attempts_ledger=ledger, boot_card_id="992")
    transport = base.StrictNoCliSessionsOrCliRefreshTransport(
        api_state=state,
        sessions_store_path=store,
        clock=clock,
        default_shim_sha256=shim,
        default_producer_sha=prod,
        use_public_api=True,
    )

    def down() -> bool:
        return outage[0] <= (clock.now() - t0).total_seconds() < outage[1]

    real_api, real_cli = state.handle_request, transport._cli

    def api(method: str, url: str, **kw: Any) -> requests.Response:
        if down() and (not api_only or (method == "GET" and "/runtimes/" in url)):
            clock.advance(1.0)
            raise requests.ConnectionError("network unreachable")
        return real_api(method, url, **kw)

    def cli(args: list[str], *, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
        if down() and not api_only:
            return subprocess.CompletedProcess(["colab", *args], 1, "", "ConnectionError: network unreachable")
        return real_cli(args, timeout=timeout)

    state.handle_request = api  # type: ignore[method-assign]
    transport._cli = cli  # type: ignore[method-assign]
    blob, rel = b"m", "models/catboost_full_fit.cbm"
    transport.remote_fs[f"{cfg.remote_root}/outbox/{rel}"] = blob
    transport.status_poll_sequence = [
        {"state": "running", "completed_tasks": [f"t{i}"], "outbox_files": []} for i in range(90)
    ] + [
        {
            "state": "completed",
            "completed_tasks": [f"t{i}" for i in range(90)],
            "outbox_files": [{"path": rel, "sha256": sha256_bytes(blob)}],
        }
    ]
    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(state, clock),
    )
    if configure is not None:
        configure(runner, state)
    res = runner.run(auth_grant=grant, stage_items=items, session_name="sv-992-out")
    return res, runner, state, ledger


@pytest.mark.parametrize("api_only", [False, True])
@pytest.mark.parametrize("outage", [(2400.0, 3300.0), (2400.0, 4200.0)])
def test_outage_across_token_refresh_window_keeps_vm_and_completes(
    tmp_path: Path, outage: tuple[float, float], api_only: bool
) -> None:
    """15 / 30 min Mac outage over the refresh window: same VM, one boot, job completes, no block."""
    res, runner, state, ledger = _run_with_outage(tmp_path, outage, api_only=api_only)
    assert res.status == "completed"
    assert len(state.post_calls) == 1
    assert len(state.delete_calls) == 1  # only the normal teardown
    assert state.runtimes == {}
    assert '"global_block"' not in ledger.read_text(encoding="utf-8")
    assert runner.transport.forbidden_cli_refresh_403_calls == 0


def test_long_outage_emits_single_refresh_failing_alert(tmp_path: Path) -> None:
    _res, runner, _state, _ledger = _run_with_outage(tmp_path, (2400.0, 4200.0), api_only=False)
    assert [a.code for a in runner.alerts].count("public_api_token_refresh_failing") == 1


def test_poll_loop_endpoint_drift_still_stops_and_deletes_vm(tmp_path: Path) -> None:
    states: list[FakePublicApiState] = []

    def configure(runner: R33ColabRunner, state: FakePublicApiState) -> None:
        states.append(state)
        real = runner._ensure_public_api_registration_and_token

        def ensure(op: str, **kw: Any) -> bool:
            if op == "poll" and state.clock.now() > start + timedelta(seconds=600):
                raise PublicApiTokenRefreshFailedError("drift", reason="endpoint_mismatch", endpoint_changed=True)
            return real(op, **kw)

        start = state.clock.now()
        runner._ensure_public_api_registration_and_token = ensure  # type: ignore[method-assign]

    with pytest.raises(PublicApiTokenRefreshFailedError, match="drift"):
        _run_with_outage(tmp_path, (1e9, 1e9), api_only=False, configure=configure)
    assert len(states[0].delete_calls) == 1
    assert states[0].runtimes == {}


def test_running_download_refresh_failure_is_retried_but_endpoint_drift_raises(tmp_path: Path) -> None:
    runner, *_ = base._setup_registered_runner(tmp_path)
    entry = [{"path": "models/a.cbm", "sha256": "a" * 64}]
    kwargs: dict[str, Any] = dict(
        session_name="s", remote_outbox_dir="/r", remote_files=entry, downloaded_files={}, excluded_outbox_paths={}
    )

    def fail(changed: bool) -> Any:
        def _dl(*_a: Any, **_k: Any) -> Path:
            raise PublicApiTokenRefreshFailedError("x", endpoint_changed=changed)

        return _dl

    runner._get_frozen_allowed_outbox_prefixes = lambda: ("models/",)  # type: ignore[method-assign]
    runner.transport.download_file = fail(False)  # type: ignore[method-assign]
    failed: list[str] = []
    assert runner._sync_outbox_incremental(**kwargs, failed_downloads=failed) == []
    assert failed == ["models/a.cbm"]
    runner.transport.download_file = fail(True)  # type: ignore[method-assign]
    with pytest.raises(PublicApiTokenRefreshFailedError):
        runner._sync_outbox_incremental(**kwargs, failed_downloads=[])


def test_teardown_sends_delete_even_when_settings_repair_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner, _clock, state, _tr, store, _ledger, rt_id = base._setup_registered_runner(tmp_path)
    (store.parent / "settings.json").write_text(json.dumps({"public_api_supported": False}), encoding="utf-8")

    def boom(*_a: Any, **_k: Any) -> dict[str, Any]:
        raise PermissionError("settings.json")

    monkeypatch.setattr(runner_mod, "ensure_colab_cli_settings_public_api_supported", boom)
    res = runner._stop_and_verify_public_api_gone("sv-992-sess", runtime_id=rt_id)
    assert res.verified is True
    assert state.delete_calls == [rt_id]
    assert state.runtimes == {}


@pytest.mark.parametrize(
    "text",
    [
        "http 403 SERVICE_DISABLED: your account has been blocked",
        "http 403 account disabled for terms of service violation; requires a quota project",
        "http 403 SERVICE_DISABLED CONSUMER_SUSPENDED",
        "http 403 SERVICE_DISABLED temporarily blocked",
    ],
)
def test_block_wording_is_never_excused_as_config_403(text: str) -> None:
    assert is_non_abuse_config_403(text) is False


def test_real_service_disabled_message_is_still_config_403() -> None:
    assert is_non_abuse_config_403(
        "public_api_http_403:GET /v1beta/runtimes:code=PERMISSION_DENIED:SERVICE_DISABLED: Colab API has not been "
        "used in project <REDACTED> before or it is disabled. Enable it by visiting the console then retry."
    )


def test_teardown_not_verified_while_get_still_returns_the_vm(tmp_path: Path) -> None:
    """DELETE ok and absent from list, but GET still returns the VM: it may still bill, so not stopped."""
    runner, _clock, state, _tr, _store, _ledger, rt_id = base._setup_registered_runner(tmp_path)
    client = runner._get_public_api_client()
    alive = client.get_runtime(rt_id)
    client.get_runtime = lambda *_a, **_k: alive
    res = runner._stop_and_verify_public_api_gone("sv-992-sess", runtime_id=rt_id)
    assert state.runtimes == {}
    assert res.verified is False
    assert "public_api_delete_verification_failed" in [a.code for a in runner.alerts]
