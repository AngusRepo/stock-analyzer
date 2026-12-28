"""Card #804 regression tests: monthly runner preflight warns and continues when research VMs exist.

Covers Wei 2026-12-16 AQ (`#697` / `#804`):
- When a research VM (foreign session) is already running before monthly training starts,
  monthly training MUST NOT abort; it emits an explicit `foreign_session_detected_preflight`
  alert + durable ledger event so Wei can decide whether to stop the research VM, NEVER stops
  the foreign session, and continues creating and running its own L4 session.
- Own `session_name` collision at preflight still fails closed (`own_session_already_active_preflight`)
  without touching any foreign sessions.
- Pre-existing foreign sessions and pre-existing `[?]` unnamed sessions recorded in
  `pre_sessions_snapshot` remain protected if `colab new` later fails with a timeout.
- Poller forwards `foreign_session_detected_preflight` alert to confirmation card + Discord.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.poller.auth_store import AuthStateStore, PollerRunRecord
from scripts.r33_colab.poller.poller import (
    ColabPoller,
    ExternalRequest,
    PollCycleReport,
    RunnerAlert,
    RunnerStatus,
)
from scripts.r33_colab.runner import (
    ColabUsageSnapshot,
    D9RetryReadbackViolationError,
    DualCuMeter,
    L4UnavailableError,
    R33ColabRunner,
    SessionCleanupError,
    SessionCreationTimeoutError,
    UnconfirmedVmError,
    sha256_bytes,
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


class TestCard804MonthlyRunnerForeignSessionPreflight:
    """Monthly runner never aborts on pre-existing foreign research VMs."""

    def test_monthly_continues_and_alerts_when_research_vm_already_running(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        received_alerts = []
        remote_outbox = "/content/r33_colab/outbox"
        rel_oof = f"universal/oof/{cfg.cohort_id}/w0/lightgbm.npz"
        oof_bytes = b"monthly-oof-artifact-804"

        transport = FakeColabTransport(
            list_sessions_seq=[
                ["sv-seq-h3-20261221-1"],  # pre-flight: research VM already running
                ["sv-seq-h3-20261221-1"],  # post-stop verify: own stopped, research untouched
            ],
            status_seq=[
                {
                    "state": "completed",
                    "completed_tasks": ["w0:all"],
                    "outbox_files": [{"path": rel_oof, "sha256": sha256_bytes(oof_bytes)}],
                },
            ],
            remote_files={f"{remote_outbox}/{rel_oof}": oof_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-seq-h3-20261221-1"]

        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "grant-804-continue"),
            stage_items=stage_items,
            session_name="sv-r33-monthly-1",
        )

        # Monthly training succeeds and never stops the foreign research VM.
        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is False
        assert transport.new_calls == [{"session_name": "sv-r33-monthly-1", "gpu_type": "L4"}]
        assert [s for s, _ in transport.stop_calls] == ["sv-r33-monthly-1"]
        assert "sv-seq-h3-20261221-1" in transport.active_sessions
        assert (cfg.outbox_dir / rel_oof).read_bytes() == oof_bytes

        # Explicit preflight warning alert emitted (both in callback & RunResult.alerts).
        preflight_alerts = [
            a for a in received_alerts if a.code == "foreign_session_detected_preflight"
        ]
        assert len(preflight_alerts) == 1
        assert "sv-seq-h3-20261221-1" in preflight_alerts[0].message
        assert "L4" in preflight_alerts[0].message
        assert "D5" in preflight_alerts[0].message
        assert preflight_alerts[0].details["foreign_sessions"] == ["sv-seq-h3-20261221-1"]
        assert preflight_alerts[0].details["action"] == "warn_and_continue"
        assert any(a.code == "foreign_session_detected_preflight" for a in res.alerts)

        # Durable ledger records the preflight foreign session warning.
        events = _read_ledger_events(cfg.run_dir)
        preflight_events = [e for e in events if e.get("event") == "foreign_session_detected_preflight"]
        assert len(preflight_events) == 1
        assert preflight_events[0]["foreign_sessions"] == ["sv-seq-h3-20261221-1"]
        assert preflight_events[0]["action"] == "warn_and_continue"

    def test_own_session_name_collision_still_fails_closed(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        received_alerts = []
        transport = FakeColabTransport(
            list_sessions_seq=[["sv-r33-dup", "sv-risk-b-1"]],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-r33-dup", "sv-risk-b-1"]

        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(SessionCleanupError, match="own_session_already_active_preflight"):
            runner.run(
                auth_grant=_make_grant(cfg, "grant-804-own-dup"),
                stage_items=stage_items,
                session_name="sv-r33-dup",
            )

        assert transport.new_calls == []
        assert transport.stop_calls == []
        assert "sv-risk-b-1" in transport.active_sessions
        own_alerts = [a for a in received_alerts if a.code == "own_session_already_active_preflight"]
        assert len(own_alerts) == 1
        assert own_alerts[0].details["own_sessions"] == ["sv-r33-dup"]
        assert own_alerts[0].details["foreign_sessions"] == ["sv-risk-b-1"]

    def test_foreign_session_preserved_in_pre_snapshot_on_create_timeout(
        self, tmp_path: Path
    ) -> None:
        """Card #924: if foreign VM + pre-existing `[?]` exist at preflight and `colab new` times out
        with a new unowned `[?]`, NEVER stop ANY of them; mark the new `[?]` as `unconfirmed`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        received_alerts = []

        transport = FakeColabTransport(
            create_session_seq=[SessionCreationTimeoutError("colab_new_timeout")],
            list_sessions_seq=[
                ["sv-risk-b-research", "m-s-preexisting111"],                     # pre-flight snapshot
                ["sv-risk-b-research", "m-s-preexisting111", "m-s-neworphan222"], # post-timeout scan
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = [
            "sv-risk-b-research",
            "m-s-preexisting111",
            "m-s-neworphan222",
        ]

        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "grant-804-timeout"),
                stage_items=stage_items,
                session_name="sv-r33-timeout-1",
            )

        # Preflight warned about BOTH pre-existing sessions and proceeded to call `colab new`.
        assert transport.new_calls == [{"session_name": "sv-r33-timeout-1", "gpu_type": "L4"}]
        preflight_alerts = [
            a for a in received_alerts if a.code == "foreign_session_detected_preflight"
        ]
        assert len(preflight_alerts) == 1
        assert preflight_alerts[0].details["foreign_sessions"] == [
            "sv-risk-b-research",
            "m-s-preexisting111",
        ]
        # Card #924: ZERO sessions stopped (neither pre-existing nor unowned new `[?]`); marked unconfirmed!
        assert transport.stop_calls == []
        assert "sv-risk-b-research" in transport.active_sessions
        assert "m-s-preexisting111" in transport.active_sessions
        assert "m-s-neworphan222" in transport.active_sessions
        assert exc_info.value.verification_status == "unconfirmed"
        assert exc_info.value.unconfirmed_endpoints == ("m-s-neworphan222",)
        assert any(a.code == "unconfirmed_unnamed_vm_detected" for a in received_alerts)

    def test_poller_forwards_preflight_foreign_session_alert_to_card_and_discord(
        self, tmp_path: Path
    ) -> None:
        """Verify end-to-end notification: runner preflight alert reaches both board card & Discord."""
        posted_comments: list[tuple[int, str]] = []
        discord_msgs: list[str] = []

        class _FakeBoard:
            def post_issue_comment(self, issue_number: int, body: str) -> None:
                posted_comments.append((issue_number, body))

        class _FakeDiscord:
            def send_message(self, content: str) -> None:
                discord_msgs.append(content)

        class _DummyRunner:
            pass

        class _DummyGcs:
            pass

        class _DummyKeychain:
            pass

        store = AuthStateStore(tmp_path / "poller_state.json")
        rec = PollerRunRecord(
            run_key="r33-2027-01-oof-abcdef12",
            cohort_id="2027-01-01",
            request_kind="oof",
            request_path="walk_forward/oof_cohorts/2027-01-01/oof_request.json",
            request_sha256="a" * 64,
            issue_number=901,
            issue_url="https://github.com/AngusRepo/stockvision-board/issues/901",
            status="running",
            active_session_id="sv-r33-monthly-1",
        )
        store.upsert_run(rec)

        poller = ColabPoller(
            gcs_store=_DummyGcs(),  # type: ignore[arg-type]
            board_client=_FakeBoard(),  # type: ignore[arg-type]
            discord_notifier=_FakeDiscord(),  # type: ignore[arg-type]
            runner_client=_DummyRunner(),  # type: ignore[arg-type]
            auth_store=store,
            keychain=_DummyKeychain(),  # type: ignore[arg-type]
        )
        report = PollCycleReport()
        status = RunnerStatus(
            session_id="sv-r33-monthly-1",
            status="running",
            alerts=(
                RunnerAlert(
                    seq=1,
                    code="foreign_session_detected_preflight",
                    message=(
                        "pre_create_foreign_sessions_running_continuing:['sv-seq-h3-1'] "
                        "(monthly training continues; Wei decides whether to stop foreign VM)"
                    ),
                    session_name="sv-r33-monthly-1",
                ),
            ),
        )
        poller._forward_runner_alerts(rec, status, report)

        assert len(posted_comments) == 1
        assert posted_comments[0][0] == 901
        assert "foreign_session_detected_preflight" in posted_comments[0][1]
        assert "sv-seq-h3-1" in posted_comments[0][1]
        assert len(discord_msgs) == 1
        assert "foreign_session_detected_preflight" in discord_msgs[0]
        assert len(report.alerts_forwarded) == 1


class TestCard804F1ForeignVmD9RetryGuard:
    """Card #804 F1: D9 L4 retry readback isolates pre-existing foreign research VMs."""

    def test_f1_foreign_vm_l4_unavailable_retries_and_completes_without_stopping_foreign(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        received_alerts = []
        remote_outbox = "/content/r33_colab/outbox"
        rel_oof = f"universal/oof/{cfg.cohort_id}/w0/lightgbm.npz"
        oof_bytes = b"monthly-oof-f1-retry-ok"

        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 412 L4 capacity unavailable"),
                "ok",
            ],
            list_sessions_seq=[
                ["sv-research-1"],  # preflight snapshot
                ["sv-research-1"],  # attempt 1 D9 readback: only pre-existing foreign VM
                ["sv-research-1"],  # post-stop verify: own stopped, foreign untouched
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, usage_rate_hourly=2.73, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.85, usage_rate_hourly=2.73, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.50, usage_rate_hourly=5.46, active_assignments=2),
            ],
            status_seq=[
                {
                    "state": "completed",
                    "completed_tasks": ["w0:all"],
                    "outbox_files": [{"path": rel_oof, "sha256": sha256_bytes(oof_bytes)}],
                },
            ],
            remote_files={f"{remote_outbox}/{rel_oof}": oof_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-research-1"]

        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "grant-804-f1-retry"),
            stage_items=stage_items,
            session_name="sv-r33-monthly-f1",
        )

        assert res.status == "completed"
        assert len(transport.new_calls) == 2
        assert [s for s, _ in transport.stop_calls] == ["sv-r33-monthly-f1"]
        assert "sv-research-1" in transport.active_sessions
        assert (cfg.outbox_dir / rel_oof).read_bytes() == oof_bytes
        assert not any(a.code.startswith("d9_l4_retry_blocked") for a in received_alerts)

    def test_f1_foreign_vm_unexpected_new_session_during_l4_retry_still_blocks_fail_closed(
        self, tmp_path: Path
    ) -> None:
        """Card #924: new unnamed `[?]` appearing during 503 retry is kept alive, marked `unconfirmed`, and halts retries."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        received_alerts = []

        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 L4 unavailable"),
                "ok",
            ],
            list_sessions_seq=[
                ["sv-research-1"],                         # preflight snapshot
                ["sv-research-1", "m-s-neworphan999"],     # D9 readback: new unnamed `[?]`!
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, usage_rate_hourly=2.73, active_assignments=1),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-research-1", "m-s-neworphan999"]

        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(
                auth_grant=_make_grant(cfg, "grant-804-f1-new-sess"),
                stage_items=stage_items,
                session_name="sv-r33-monthly-f1-block",
            )

        assert len(transport.new_calls) == 1
        assert transport.stop_calls == []
        assert "sv-research-1" in transport.active_sessions
        assert "m-s-neworphan999" in transport.active_sessions
        assert exc_info.value.verification_status == "unconfirmed"
        assert exc_info.value.unconfirmed_endpoints == ("m-s-neworphan999",)
        assert any(a.code == "unconfirmed_unnamed_vm_detected" for a in received_alerts)

    def test_f1_foreign_vm_active_assignments_jump_during_l4_retry_still_blocks_fail_closed(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 412 L4 unavailable"),
                "ok",
            ],
            list_sessions_seq=[
                ["sv-research-1"],  # preflight snapshot
                ["sv-research-1"],  # D9 readback: sessions list only shows foreign VM
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, usage_rate_hourly=2.73, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.95, usage_rate_hourly=5.46, active_assignments=2),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-research-1"]

        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_cu_charged"):
            runner.run(
                auth_grant=_make_grant(cfg, "grant-804-f1-assign-jump"),
                stage_items=stage_items,
                session_name="sv-r33-monthly-f1-assign",
            )

        assert len(transport.new_calls) == 1
        assert transport.stop_calls == []
        assert "sv-research-1" in transport.active_sessions

    def test_f1_foreign_vm_unreasonable_balance_drop_blocks_fail_closed(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 412 L4 unavailable"), "ok"],
            list_sessions_seq=[["sv-research-1"], ["sv-research-1"]],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, usage_rate_hourly=2.73, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2490.0, usage_rate_hourly=2.73, active_assignments=1),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-research-1"]

        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_cu_charged"):
            runner.run(
                auth_grant=_make_grant(cfg, "grant-804-f1-big-drop"),
                stage_items=stage_items,
                session_name="sv-r33-monthly-f1-drop",
            )
        assert len(transport.new_calls) == 1

    def test_f1_without_foreign_vm_balance_decrease_still_blocks_fail_closed(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()

        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 412 L4 unavailable"),
                "ok",
            ],
            list_sessions_seq=[[], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2499.95, active_assignments=0),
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
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_cu_charged"):
            runner.run(
                auth_grant=_make_grant(cfg, "grant-804-f1-noforeign-drop"),
                stage_items=stage_items,
                session_name="sv-r33-monthly-f1-strict",
            )
        assert len(transport.new_calls) == 1


class TestCard804F1bForeignVmCuMeterIsolation:
    """Card #804 F1b: concurrent foreign VM burn does not falsely trip monthly stage CU cap."""

    def test_f1b_dual_cu_meter_unit_contract(self) -> None:
        u0 = ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1)
        u1 = ColabUsageSnapshot(remaining_cu=2475.0, active_assignments=2)  # 25.0 CU account delta

        # Without foreign VM (default): account usage delta (25.0) > cap (20.0) -> exceeded!
        meter_strict = DualCuMeter(stage_cu_cap=20.0, usage_start=u0)
        chk_strict = meter_strict.evaluate(wall_s=3600.0, current_usage=u1)
        assert chk_strict.limiting_source == "colab_usage"
        assert chk_strict.session_effective_cu == 25.0
        assert chk_strict.exceeded is True

        # With foreign VM: wall_cu (~2.73) governs cap while raw usage_delta_cu (25.0) is audited.
        meter_foreign = DualCuMeter(
            stage_cu_cap=20.0, usage_start=u0, foreign_sessions_present=True
        )
        chk_foreign = meter_foreign.evaluate(wall_s=3600.0, current_usage=u1)
        assert chk_foreign.limiting_source == "wall_clock_foreign_vm_active"
        assert chk_foreign.usage_delta_cu == 25.0
        assert chk_foreign.session_effective_cu == chk_foreign.wall_cu
        assert chk_foreign.exceeded is False

        # Wall clock itself reaching cap STILL trips exceeded=True!
        chk_wall_cap = meter_foreign.evaluate(wall_s=30000.0, current_usage=u1)
        assert chk_wall_cap.limiting_source == "wall_clock_foreign_vm_active"
        assert chk_wall_cap.exceeded is True

    def test_f1b_runner_completes_under_heavy_foreign_burn_but_trips_without_foreign(
        self, tmp_path: Path
    ) -> None:
        # Part 1: WITH foreign VM -> heavy account usage drop (50.0 > stage_cu_cap 20.0) does NOT trip cap.
        repo1, sha1 = _make_mini_git_repo(tmp_path / "with_foreign")
        cfg1, items1 = _make_config_and_inputs(
            tmp_path / "with_foreign",
            repo=repo1,
            producer_sha=sha1,
            stage_cu_cap_override=20.0,
        )
        assert cfg1.stage_cu_cap == 20.0
        clock1 = FakeClock()
        remote_outbox = "/content/r33_colab/outbox"
        rel_oof = f"universal/oof/{cfg1.cohort_id}/w0/lightgbm.npz"
        oof_bytes = b"monthly-oof-f1b-ok"

        t1 = FakeColabTransport(
            list_sessions_seq=[
                ["sv-research-burn"],  # preflight
                ["sv-research-burn"],  # post-stop verify
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, usage_rate_hourly=13.08, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2450.0, usage_rate_hourly=15.81, active_assignments=2),
            ],
            status_seq=[
                {"state": "running", "completed_tasks": []},
                {
                    "state": "completed",
                    "completed_tasks": ["w0:all"],
                    "outbox_files": [{"path": rel_oof, "sha256": sha256_bytes(oof_bytes)}],
                },
            ],
            remote_files={f"{remote_outbox}/{rel_oof}": oof_bytes},
            default_shim_sha256=cfg1.shim_sha256,
            default_producer_sha=sha1,
            clock=clock1,
        )
        t1.active_sessions = ["sv-research-burn"]

        r1 = R33ColabRunner(
            cfg1,
            t1,
            sleep_fn=clock1.sleep,
            monotonic_fn=clock1.monotonic,
            now_fn=clock1.now_utc,
        )
        res1 = r1.run(
            auth_grant=_make_grant(cfg1, "grant-804-f1b-foreign"),
            stage_items=items1,
            session_name="sv-r33-monthly-f1b-1",
        )
        assert res1.status == "completed"
        assert res1.cu_summary["limiting_source"] == "wall_clock_foreign_vm_active"
        assert res1.cu_summary["exceeded"] is False
        assert res1.cu_summary["usage_delta_cu"] == 50.0
        assert res1.cu_summary["session_effective_cu"] == res1.cu_summary["wall_cu"]

        # Part 2: WITHOUT foreign VM -> same 50.0 CU account drop (> stage cap 20.0) STILL trips cap!
        repo2, sha2 = _make_mini_git_repo(tmp_path / "no_foreign")
        cfg2, items2 = _make_config_and_inputs(
            tmp_path / "no_foreign",
            repo=repo2,
            producer_sha=sha2,
            stage_cu_cap_override=20.0,
        )
        assert cfg2.stage_cu_cap == 20.0
        clock2 = FakeClock(start_epoch=clock1.epoch + 1800.0)
        t2 = FakeColabTransport(
            list_sessions_seq=[[], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2450.0, active_assignments=1),
            ],
            status_seq=[
                {"state": "running", "completed_tasks": []},
            ],
            default_shim_sha256=cfg2.shim_sha256,
            default_producer_sha=sha2,
            clock=clock2,
        )
        r2 = R33ColabRunner(
            cfg2,
            t2,
            sleep_fn=clock2.sleep,
            monotonic_fn=clock2.monotonic,
            now_fn=clock2.now_utc,
        )
        res2 = r2.run(
            auth_grant=_make_grant(cfg2, "grant-804-f1b-noforeign"),
            stage_items=items2,
            session_name="sv-r33-monthly-f1b-2",
        )
        assert res2.status == "stopped_cu_cap"
        assert res2.cu_summary["limiting_source"] == "colab_usage"
        assert res2.cu_summary["exceeded"] is True
