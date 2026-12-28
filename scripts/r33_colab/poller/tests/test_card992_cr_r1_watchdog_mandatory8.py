"""Card #992 CR r1 Mandatory #8: headless LaunchAgent domain fallback, dry-load test, and Card+Discord watchdog alerts."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import plistlib
import subprocess
import sys
import types
from typing import Any

import pytest

from scripts.r33_colab.poller.auth_store import AuthorizationGrant
from scripts.r33_colab.poller.c3_adapter import (
    C3AdapterConfig,
    DetachedC3RunnerAdapter,
    atomic_write_json_0600,
)
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.tests.test_card992_poller_public_api import (
    CANARY_QUOTA_PROJECT,
    CANARY_WEBHOOK as CANARY_DISCORD_WEBHOOK,
    RUNBOOK_PATH,
    _make_request,
    _write_0600_secrets,
    _write_shared_ledger,
)
from scripts.r33_colab.runner import public_api_watchdog as wd
from scripts.r33_colab.runner.boot_ledger import reserve_boot_attempt
from scripts.r33_colab.runner.runner import R33ColabRunner, RunnerError
from scripts.r33_colab.runner.tests.test_card702_public_api_boot import (
    FaithfulFakeColabCliTransport,
    FakeClock,
    FakePublicApiState,
    _build_fixture,
    _make_api_client,
)

def _make_grant(req: Any) -> AuthorizationGrant:
    return AuthorizationGrant(
        grant_id="grant-m8-001",
        action="go",
        run_key=req.run_key,
        cohort_id=req.cohort_id,
        request_kind=req.request_kind,
        request_sha256=req.request_sha256,
        comment_id="c-m8-1",
        author_login="AngusRepo",
        authorized_at=datetime.now(timezone.utc).isoformat(),
        time_step=1,
    )


def _make_fake_launchctl(
    *,
    gui_bootstrap_rc: int = 0,
    gui_kickstart_rc: int = 0,
    user_bootstrap_rc: int = 0,
    user_kickstart_rc: int = 0,
) -> tuple[list[list[str]], Any]:
    calls: list[list[str]] = []

    def _run(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        calls.append(list(cmd))
        action = cmd[1] if len(cmd) > 1 else ""
        target = cmd[2] if len(cmd) > 2 else ""
        if action == "bootout":
            return subprocess.CompletedProcess(cmd, 0, "", "")
        if action == "bootstrap":
            if target.startswith("gui/"):
                # Real macOS: a "Background"-only plist cannot load into `gui/<uid>` (rc=5).
                sessions = plistlib.loads(Path(cmd[3]).read_bytes()).get("LimitLoadToSessionType", "Aqua")
                if "Aqua" not in sessions:
                    return subprocess.CompletedProcess(cmd, 5, "", "Bootstrap failed: 5: Input/output error")
                return subprocess.CompletedProcess(
                    cmd, gui_bootstrap_rc, "", "" if gui_bootstrap_rc == 0 else "Bootstrap failed: 125: Domain does not support specified action"
                )
            if target.startswith("user/"):
                # Real macOS: a plist without the "Background" session type cannot load into `user/<uid>` (rc=5).
                sessions = plistlib.loads(Path(cmd[3]).read_bytes()).get("LimitLoadToSessionType", "Aqua")
                if "Background" not in sessions:
                    return subprocess.CompletedProcess(cmd, 5, "", "Bootstrap failed: 5: Input/output error")
                return subprocess.CompletedProcess(
                    cmd, user_bootstrap_rc, "", "" if user_bootstrap_rc == 0 else "Bootstrap failed: 5: Input/output error"
                )
        if action == "kickstart":
            if target.startswith("gui/"):
                return subprocess.CompletedProcess(
                    cmd, gui_kickstart_rc, "", "" if gui_kickstart_rc == 0 else "Could not find service in gui domain"
                )
            if target.startswith("user/"):
                return subprocess.CompletedProcess(
                    cmd, user_kickstart_rc, "", "" if user_kickstart_rc == 0 else "Could not find service in user domain"
                )
        return subprocess.CompletedProcess(cmd, 1, "", "unexpected launchctl invocation")

    return calls, _run


def test_mandatory8_launchd_gui_domain_succeeds_without_touching_user_domain(tmp_path: Path) -> None:
    calls, fake_launchctl = _make_fake_launchctl(gui_bootstrap_rc=0, gui_kickstart_rc=0)
    state_path = tmp_path / "public_api_watchdog.json"
    state_path.write_text("{}", encoding="utf-8")
    domain_box: dict[str, str] = {}

    label, plist_path = wd.install_launchd_plist(
        state_path,
        run_key="m8-gui-ok",
        runtime_id="m-s-m8gui01",
        launchd_dir=tmp_path / "LaunchAgents",
        load_with_launchctl=True,
        uid=502,
        launchctl_runner=fake_launchctl,
        loaded_domain_out=domain_box,
    )

    assert domain_box["domain"] == "gui/502"
    assert plist_path.is_file()
    assert ["launchctl", "bootstrap", "gui/502", str(plist_path)] in calls
    assert ["launchctl", "kickstart", f"gui/502/{label}"] in calls
    assert not any(c[1] == "bootstrap" and c[2].startswith("user/") for c in calls)

    wd.uninstall_launchd_plist(
        plist_path,
        label=label,
        domain=domain_box["domain"],
        unload_with_launchctl=True,
        uid=502,
        launchctl_runner=fake_launchctl,
    )
    assert ["launchctl", "bootout", f"gui/502/{label}"] in calls
    assert not plist_path.exists()


@pytest.mark.parametrize(
    ("gui_boot_rc", "gui_kick_rc"),
    [(125, 0), (0, 113)],
)
def test_mandatory8_launchd_falls_back_from_gui_to_user_domain_for_headless_r33poller(
    tmp_path: Path, gui_boot_rc: int, gui_kick_rc: int
) -> None:
    calls, fake_launchctl = _make_fake_launchctl(
        gui_bootstrap_rc=gui_boot_rc,
        gui_kickstart_rc=gui_kick_rc,
        user_bootstrap_rc=0,
        user_kickstart_rc=0,
    )
    state_path = tmp_path / "public_api_watchdog.json"
    state_path.write_text("{}", encoding="utf-8")
    domain_box: dict[str, str] = {}

    label, plist_path = wd.install_launchd_plist(
        state_path,
        run_key="m8-headless",
        runtime_id="m-s-m8usr01",
        launchd_dir=tmp_path / "LaunchAgents",
        load_with_launchctl=True,
        uid=502,
        launchctl_runner=fake_launchctl,
        loaded_domain_out=domain_box,
    )

    assert domain_box["domain"] == "user/502"
    assert plist_path.is_file()
    assert ["launchctl", "bootstrap", "gui/502", str(plist_path)] in calls
    assert ["launchctl", "bootstrap", "user/502", str(plist_path)] in calls
    assert ["launchctl", "kickstart", f"user/502/{label}"] in calls

    if gui_boot_rc == 0 and gui_kick_rc != 0:
        # Must clean up half-loaded gui job when kickstart fails before trying user/<uid>.
        assert calls.count(["launchctl", "bootout", f"gui/502/{label}"]) >= 2

    wd.uninstall_launchd_plist(
        plist_path,
        label=label,
        domain=domain_box["domain"],
        unload_with_launchctl=True,
        uid=502,
        launchctl_runner=fake_launchctl,
    )
    assert calls[-1] == ["launchctl", "bootout", f"user/502/{label}"]
    assert not plist_path.exists()


def test_mandatory8_both_gui_and_user_launchd_fail_refuses_boot_emits_alert_and_keeps_grant(
    tmp_path: Path,
) -> None:
    calls, fake_launchctl = _make_fake_launchctl(
        gui_bootstrap_rc=125,
        user_bootstrap_rc=5,
    )
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    ledger = _write_shared_ledger(tmp_path)

    cfg, stage_items, grant, sessions_store, shim_sha, prod_sha = _build_fixture(tmp_path)
    cfg = replace(
        cfg,
        boot_attempts_ledger=ledger,
        public_api_watchdog_enabled=True,
        public_api_watchdog_launchd=True,
        public_api_watchdog_require_launchagent_ready=True,
        public_api_watchdog_launchd_dir=tmp_path / "LaunchAgents",
    )
    transport = FaithfulFakeColabCliTransport(
        api_state=api_state,
        sessions_store_path=sessions_store,
        clock=clock,
        default_shim_sha256=shim_sha,
        default_producer_sha=prod_sha,
    )

    def _spawner_with_failing_launchctl(state_path: Path, **kw: Any) -> int:
        kw["load_with_launchctl"] = True
        kw["launchctl_runner"] = fake_launchctl
        kw["uid"] = 502
        kw["skip_startup_probe"] = True
        return wd.spawn_detached_watchdog(state_path, **kw)

    runner = R33ColabRunner(
        config=cfg,
        transport=transport,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        now_fn=clock.now,
        public_api_client=_make_api_client(api_state, clock),
        watchdog_spawner=_spawner_with_failing_launchctl,
    )

    with pytest.raises(RunnerError, match="watchdog_launchd_load_failed"):
        runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-m8-bothfail")

    # Tried BOTH gui/502 and user/502, sent 0 POST requests, left 0 VMs, did NOT consume grant, and emitted alert!
    assert any(c[1] == "bootstrap" and c[2] == "gui/502" for c in calls)
    assert any(c[1] == "bootstrap" and c[2] == "user/502" for c in calls)
    assert len(api_state.post_calls) == 0
    assert api_state.runtimes == {}
    assert grant.consumed is False
    assert any(a.code == "public_api_watchdog_not_ready" for a in runner.alerts)
    assert ledger.read_text(encoding="utf-8") == ""


@pytest.mark.parametrize("gui_rc", [0, 125])
def test_mandatory8_dry_load_test_is_zero_cu_repeatable_and_always_auto_unloads(
    tmp_path: Path, gui_rc: int
) -> None:
    calls, fake_launchctl = _make_fake_launchctl(
        gui_bootstrap_rc=gui_rc,
        gui_kickstart_rc=0,
        user_bootstrap_rc=0,
        user_kickstart_rc=0,
    )
    la_dir = tmp_path / "LaunchAgents"

    # Run TWICE back-to-back to verify idempotent repeatability + zero leftover plist.
    for _ in range(2):
        res = wd.run_launchd_dry_load_test(
            launchd_dir=la_dir,
            uid=502,
            launchctl_runner=fake_launchctl,
        )
        expected_domain = "gui/502" if gui_rc == 0 else "user/502"
        assert res["ok"] is True
        assert res["domain"] == expected_domain
        assert res["unloaded"] is True
        assert res["zero_cu"] is True
        assert list(la_dir.glob("*.plist")) == []
        assert calls[-1] == ["launchctl", "bootout", f"{expected_domain}/{res['label']}"]

    # When BOTH gui and user fail, dry-load raises cleanly AND still leaves 0 leftover plists.
    calls_fail, fake_fail = _make_fake_launchctl(gui_bootstrap_rc=125, user_bootstrap_rc=5)
    with pytest.raises(wd.WatchdogLaunchdLoadError):
        wd.run_launchd_dry_load_test(launchd_dir=la_dir, uid=502, launchctl_runner=fake_fail)
    assert list(la_dir.glob("*.plist")) == []
    assert any(c[1] == "bootstrap" and c[2] == "gui/502" for c in calls_fail)
    assert any(c[1] == "bootstrap" and c[2] == "user/502" for c in calls_fail)


def test_mandatory8_runbook_documents_repeatable_watchdog_dry_load_step() -> None:
    text = RUNBOOK_PATH.read_text(encoding="utf-8")
    assert "public_api_watchdog --dry-load-test" in text
    assert "gui/<uid>" in text and "user/<uid>" in text
    assert "bootout" in text
    assert "3.11" not in text


def test_mandatory8_force_delete_notifies_card_and_discord_even_when_desktop_notify_fails(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    api_state = FakePublicApiState(clock, token_ttl_s=3600.0)
    client = _make_api_client(api_state, clock)
    rt, _ = client.create_runtime(request_id="req-m8-notif", runtime_id="m-s-m8notif01")

    ledger = _write_shared_ledger(tmp_path)
    attempt = reserve_boot_attempt(
        ledger,
        now_utc=clock.now() - timedelta(hours=4),
        card="992",
        run_key="m8-notif-run",
        machine_type="A100",
        backend="public_api",
        runtime_id=rt.endpoint,
    )
    secrets_path = _write_0600_secrets(
        tmp_path,
        quota_project=CANARY_QUOTA_PROJECT,
    )
    run_dir = tmp_path / "runs" / "m8-notif-run"
    st_path = wd.arm_watchdog_state(
        run_dir=run_dir,
        run_key="m8-notif-run",
        session_name="sv-m8-notif",
        runtime_id=rt.endpoint,
        boot_requested_at_utc=clock.now() - timedelta(hours=4),
        boot_attempts_ledger=ledger,
        attempt_id=attempt.attempt_id,
        max_runtime_s=3 * 3600,
        notification_card_issue_number=992,
        notification_board_repo="AngusRepo/stockvision-board",
        notification_gh_bin="/Users/r33poller/.local/bin/gh",
        notification_secrets_config_path=secrets_path,
    )

    # Zero raw webhook URL or quota project persisted in watchdog state JSON!
    raw_state = st_path.read_text(encoding="utf-8")
    assert CANARY_DISCORD_WEBHOOK not in raw_state
    assert CANARY_QUOTA_PROJECT not in raw_state

    gh_calls: list[list[str]] = []
    discord_posts: list[tuple[str, dict[str, Any]]] = []
    desktop_attempted: list[tuple[str, str]] = []

    def _fake_gh(cmd: list[str], **_kw: Any) -> subprocess.CompletedProcess[str]:
        gh_calls.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, "https://github.com/AngusRepo/stockvision-board/issues/992#issuecomment-1", "")

    def _fake_http_post(url: str, body_bytes: bytes, _headers: Any, _timeout: float) -> int:
        discord_posts.append((url, json.loads(body_bytes.decode("utf-8"))))
        return 204

    def _failing_desktop(title: str, msg: str) -> bool:
        desktop_attempted.append((title, msg))
        raise RuntimeError("osascript_no_gui_session_boom")

    orig_dispatch = wd.dispatch_watchdog_notification

    def _wired_dispatch(doc: Any, title: str, message: str, **kw: Any) -> dict[str, Any]:
        kw["subprocess_runner"] = _fake_gh
        kw["http_post_fn"] = _fake_http_post
        return orig_dispatch(doc, title, message, **kw)

    old_dispatch = wd.dispatch_watchdog_notification
    wd.dispatch_watchdog_notification = _wired_dispatch  # type: ignore[assignment]
    try:
        res = wd.execute_force_delete_for_state(
            st_path,
            api_client=client,
            max_attempts=3,
            backoff_s=(0.0,),
            sleep_fn=clock.sleep,
            now_fn=clock.now,
            notify_fn=_failing_desktop,
        )
    finally:
        wd.dispatch_watchdog_notification = old_dispatch  # type: ignore[assignment]

    # Shutdown succeeded cleanly despite desktop notification raising!
    assert res["verified"] is True
    assert res["action"] == "force_deleted"
    assert not api_state.runtimes
    assert '"machine_stopped"' in ledger.read_text(encoding="utf-8")
    assert len(desktop_attempted) == 1

    # Primary channels: BOTH GitHub confirmation card comment AND Discord received the shutdown notice!
    assert len(gh_calls) == 1
    assert gh_calls[0][:6] == [
        "/Users/r33poller/.local/bin/gh",
        "issue",
        "comment",
        "992",
        "-R",
        "AngusRepo/stockvision-board",
    ]
    assert rt.endpoint in gh_calls[0][-1]
    assert CANARY_DISCORD_WEBHOOK not in gh_calls[0][-1]
    assert CANARY_QUOTA_PROJECT not in gh_calls[0][-1]

    assert len(discord_posts) == 1
    assert discord_posts[0][0] == CANARY_DISCORD_WEBHOOK
    assert rt.endpoint in discord_posts[0][1]["content"]
    assert CANARY_DISCORD_WEBHOOK not in discord_posts[0][1]["content"]
    assert CANARY_QUOTA_PROJECT not in discord_posts[0][1]["content"]

    final_doc = wd.load_watchdog_state(st_path)
    assert final_doc["status"] == "triggered_deleted"
    assert final_doc["disarmed"] is True
    assert final_doc["last_notification"]["card_sent"] is True
    assert final_doc["last_notification"]["discord_sent"] is True
    assert final_doc["last_notification"]["desktop_sent"] is False
    assert "osascript_no_gui_session_boom" in str(final_doc["last_notification"]["desktop_error"])


def test_mandatory8_watchdog_refuses_loose_secrets_file_without_blocking_teardown(tmp_path: Path) -> None:
    loose_secrets = _write_0600_secrets(tmp_path)
    os.chmod(loose_secrets, 0o644)
    doc = {
        "notification_card_issue_number": 992,
        "notification_board_repo": "AngusRepo/stockvision-board",
        "notification_secrets_config_path": str(loose_secrets),
    }
    card_msgs: list[tuple[int, str]] = []
    res = wd.dispatch_watchdog_notification(
        doc,
        "Test Shutdown",
        "VM deleted cleanly.",
        card_comment_fn=lambda n, b: card_msgs.append((n, b)),
        desktop_notify_fn=lambda *_: False,
    )
    assert res["card_sent"] is True
    assert len(card_msgs) == 1 and card_msgs[0][0] == 992
    assert res["discord_sent"] is False
    assert "insecure_mode" in str(res["discord_error"])


def test_mandatory8_c3_adapter_and_worker_wire_watchdog_notification_targets_zero_secrets(
    tmp_path: Path,
) -> None:
    req = _make_request()
    grant = _make_grant(req)
    ledger = _write_shared_ledger(tmp_path)
    secrets_path = _write_0600_secrets(
        tmp_path,
        quota_project=CANARY_QUOTA_PROJECT,
    )
    poller_state_path = tmp_path / "r33_colab_poller_state.json"
    atomic_write_json_0600(
        poller_state_path,
        {"runs": {req.run_key: {"issue_number": 992, "run_key": req.run_key}}},
    )
    receipt = tmp_path / "lock.json"
    receipt.write_text("{}", encoding="utf-8")

    cfg = C3AdapterConfig(
        runs_root=tmp_path / "runs",
        repo_root=tmp_path,
        lock_receipt_path=receipt,
        lock_sha256="a" * 64,
        shim_sha256="b" * 64,
        producer_source_sha="c" * 40,
        state_path=poller_state_path,
        secrets_config_path=secrets_path,
        gh_bin="/Users/r33poller/.local/bin/gh",
        board_repo="AngusRepo/stockvision-board",
        colab_bin="/usr/bin/true",
        boot_backend="public_api",
        boot_attempts_ledger=ledger,
    )
    adapter = DetachedC3RunnerAdapter(cfg)
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps({"items": []}), encoding="utf-8")
    job_spec = adapter._build_job_spec(
        session_id="s-m8",
        request=req,
        grant=grant,
        stage_manifest_path=manifest_path,
    )
    assert job_spec["card_issue_number"] == 992
    assert job_spec["board_repo"] == "AngusRepo/stockvision-board"
    assert job_spec["gh_bin"] == "/Users/r33poller/.local/bin/gh"
    assert job_spec["secrets_config_path"] == str(secrets_path)
    raw_spec = json.dumps(job_spec)
    assert CANARY_DISCORD_WEBHOOK not in raw_spec
    assert CANARY_QUOTA_PROJECT not in raw_spec

    # Verify c3_worker forwards all 4 non-secret watchdog notification fields into RunnerConfig!
    captured_cfg: dict[str, Any] = {}
    spec_path = tmp_path / "job_spec.json"
    status_path = tmp_path / "status.json"
    receipt_out = tmp_path / "receipt.json"
    job_spec["status_path"] = str(status_path)
    job_spec["receipt_path"] = str(receipt_out)
    job_spec["worker_heartbeat_interval_seconds"] = 0
    atomic_write_json_0600(spec_path, job_spec)

    from scripts.r33_colab.runner.runner import RunnerConfig

    class _CapturingRunner:
        def __init__(self, *, config: RunnerConfig, **_kw: Any) -> None:
            captured_cfg["card_issue_number"] = config.public_api_watchdog_card_issue_number
            captured_cfg["board_repo"] = config.public_api_watchdog_board_repo
            captured_cfg["gh_bin"] = config.public_api_watchdog_gh_bin
            captured_cfg["secrets_config_path"] = config.public_api_watchdog_secrets_config_path

        def run(self, **_kw: Any) -> Any:
            return types.SimpleNamespace(
                status="completed",
                session_name="s-m8",
                cu_used=0.0,
                detail="ok",
                alerts=(),
            )

    fake_mod = types.SimpleNamespace(
        RunnerConfig=RunnerConfig,
        R33ColabRunner=_CapturingRunner,
        ColabTransport=lambda **_kw: types.SimpleNamespace(use_public_api=True),
        GcsHeartbeatWriter=None,
    )
    execute_job_spec(spec_path, runner_module_loader=lambda: fake_mod)
    assert captured_cfg == {
        "card_issue_number": 992,
        "board_repo": "AngusRepo/stockvision-board",
        "gh_bin": "/Users/r33poller/.local/bin/gh",
        "secrets_config_path": secrets_path,
    }


def test_mandatory8_cli_dry_load_flag_prints_json_and_exits_0_or_2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    la_dir = tmp_path / "LaunchAgents"
    _calls_ok, fake_ok = _make_fake_launchctl(gui_bootstrap_rc=125, user_bootstrap_rc=0, user_kickstart_rc=0)
    monkeypatch.setattr(wd.subprocess, "run", fake_ok)
    monkeypatch.setattr(wd.os, "getuid", lambda: 502)
    monkeypatch.setattr(wd.sys, "platform", "darwin")  # launchctl only loads on macOS; CI is Linux

    rc_ok = wd.main(["--dry-load-test", "--launchd-dir", str(la_dir)])
    out_ok = json.loads(capsys.readouterr().out.strip())
    assert rc_ok == 0
    assert out_ok["ok"] is True
    assert out_ok["domain"] == "user/502"
    assert out_ok["unloaded"] is True
    assert out_ok["zero_cu"] is True

    _calls_fail, fake_fail = _make_fake_launchctl(gui_bootstrap_rc=125, user_bootstrap_rc=5)
    monkeypatch.setattr(wd.subprocess, "run", fake_fail)
    rc_fail = wd.main(["--dry-load-test", "--launchd-dir", str(la_dir)])
    out_fail = json.loads(capsys.readouterr().out.strip())
    assert rc_fail == 2
    assert out_fail["ok"] is False
    assert "watchdog_launchd_load_failed" in out_fail["error"]
