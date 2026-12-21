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
    R33ColabRunner,
    SessionCleanupError,
    SessionCreationTimeoutError,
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
        """If foreign VM + pre-existing `[?]` exist at preflight and `colab new` times out,
        orphan cleanup stops ONLY newly appeared `[?]` orphan and leaves pre-existing VMs intact."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        received_alerts = []

        transport = FakeColabTransport(
            create_session_seq=[SessionCreationTimeoutError("colab_new_timeout")],
            list_sessions_seq=[
                ["sv-risk-b-research", "m-s-preexisting111"],                     # pre-flight snapshot
                ["sv-risk-b-research", "m-s-preexisting111", "m-s-neworphan222"], # post-timeout cleanup scan
                ["sv-risk-b-research", "m-s-preexisting111"],                     # post-cleanup verify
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
        with pytest.raises(SessionCreationTimeoutError):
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
        # Orphan cleanup stopped ONLY the new `[?]` orphan, never the pre-existing sessions!
        assert [s for s, _ in transport.stop_calls] == ["m-s-neworphan222"]
        assert "sv-risk-b-research" in transport.active_sessions
        assert "m-s-preexisting111" in transport.active_sessions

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
