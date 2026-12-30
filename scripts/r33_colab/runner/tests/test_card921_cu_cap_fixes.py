"""Tests for Card #921: runner CU cap edge cases & own-VM CU accounting.

Covers all 6 items in Card #921 (stacked on PR #860 / Card #924):
1. `reconnect()` with open/locked/unsettled sibling whose ledger is readable takes
   `max(recorded_sibling_prior_cu, live_sibling_cu)` instead of falling back to stale 80 CU.
2. Unsettled sibling `cu_ledger.jsonl` last `session_closed` check: refuses boot when
   `session_stopped is not True` OR `verification_status != "confirmed"`, while ALLOWING
   boot when `session_stopped=True, verification_status="confirmed", sessions_verified_empty=False`
   (approved foreign CPU VM alive at teardown).
3. `pending_session`-only dead run error message guides operator to confirm no VM is running
   and archive the directory (`確認沒有 VM 後封存該目錄`), never suggesting `reconnect`.
4. (Verified in `test_card915_sibling_cu_cap.py::test_f2_run_json_run_key_mismatch_and_missing_run_key_refused`.)
5. Own-VM CU accounting when another VM is seen before boot or during polling: every poll
   re-queries `colab sessions`; once another VM is seen, stage cap and monthly budget use
   `own_hours * L4_CU_PER_HOUR` while raw `usage_delta_cu` is still recorded for reconciliation.
   When no other VM is seen, existing behavior is preserved unchanged.
6. Explicit grant-not-consumed verification for named non-L4 foreign VM during L4 503 wait
   (production behavior implemented by Card #924 / PR #860).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import fcntl
import json
import os
from pathlib import Path
from typing import Any

import pytest

from scripts.r33_colab.runner import (
    L4UnavailableError,
    L4_CU_PER_HOUR,
    R33ColabRunner,
    RUNNER_LOCK_FILENAME,
    RunnerConfig,
    RunnerError,
    SessionCleanupError,
    SessionCreationInterruptedError,
    SiblingRunsRootError,
    TransportError,
    UnconfirmedVmError,
    build_producer_code_tar,
    check_monthly_cu_budget,
    compute_monthly_cu_usage,
    write_or_verify_run_json,
)
from scripts.r33_colab.runner.ledger import ImmutableRunRecord
from scripts.r33_colab.runner.tests.test_card915_sibling_cu_cap import _seed_sibling_run
from scripts.r33_colab.runner.tests.test_runner import (
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.runner.transport import ColabUsageSnapshot


def _read_ledger(run_dir: Path) -> list[dict[str, Any]]:
    ledger_path = run_dir / "cu_ledger.jsonl"
    if not ledger_path.is_file():
        return []
    return [
        json.loads(line)
        for line in ledger_path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


class TestCard921Item1ReconnectSiblingMaxCu:
    """Item 1: reconnect() takes max(recorded_sibling_prior_cu, live_sibling_cu) when sibling is open/unsettled."""

    @pytest.mark.parametrize(
        "sibling_state_mode",
        ["active_session", "pending_session", "lock_held", "unsettled_session_closed"],
    )
    def test_reconnect_open_sibling_with_readable_ledger_takes_max_recorded_and_live_cu(
        self, tmp_path: Path, sibling_state_mode: str
    ) -> None:
        """Recorded=80, sibling now at 110 while open/locked/unsettled -> stops at +40 (150), NOT +70 (180)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = f"r33-202612-921-rec-{sibling_state_mode}"
        sib_root = tmp_path / f"sib_{sibling_state_mode}"
        sib_run_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=110.0,
            monthly_cu={"2026-12": 110.0},
        )
        cfg_base, _ = _make_config_and_inputs(
            tmp_path / f"rec_ctx_{sibling_state_mode}",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 8, 0, tzinfo=timezone.utc).timestamp())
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
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                stage_cu_cap=150.0,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": run_key,
                    "stage": "shadow_b",
                    "cumulative_cu": 10.0,
                    "monthly_cu": {"2026-12": 10.0},
                    "active_session": {
                        "session_name": "sv-rec-921",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": "2026-12-24T06:00:00+00:00",
                        "started_at_iso": clock.now_utc().isoformat(),
                        "session_month": "2026-12",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "sibling_prior_cu": 80.0,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        held_fd: int | None = None
        state_file = sib_run_dir / "session_state.json"
        if sibling_state_mode == "active_session":
            s_doc = json.loads(state_file.read_text(encoding="utf-8"))
            s_doc["active_session"] = {"session_name": "sv-sib-live"}
            state_file.write_text(json.dumps(s_doc), encoding="utf-8")
        elif sibling_state_mode == "pending_session":
            s_doc = json.loads(state_file.read_text(encoding="utf-8"))
            s_doc["pending_session"] = {"session_name": "sv-sib-pending"}
            state_file.write_text(json.dumps(s_doc), encoding="utf-8")
        elif sibling_state_mode == "lock_held":
            held_fd = os.open(str(sib_root / RUNNER_LOCK_FILENAME), os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(held_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        elif sibling_state_mode == "unsettled_session_closed":
            (sib_run_dir / "cu_ledger.jsonl").write_text(
                json.dumps(
                    {
                        "event": "session_closed",
                        "session_name": "sv-sib-stop-fail",
                        "session_stopped": False,
                        "sessions_verified_empty": False,
                        "verification_status": "unconfirmed",
                    }
                )
                + "\n",
                encoding="utf-8",
            )

        try:
            # Poll 1: +40 CU -> 110 + 40 = 150 -> MUST stop on Poll 1!
            # Poll 2 (only reached if bug falls back to 80): +70 CU -> 80 + 70 = 150 (actual 180!).
            class _StopAwareUsageTransport(FakeColabTransport):
                def query_usage(self) -> ColabUsageSnapshot:
                    if not self.active_sessions:
                        # After VM stops on Poll 1, teardown query reports same balance & 0 assignments.
                        last_idx = max(0, min(self._usage_idx - 1, len(self.usage_seq) - 1))
                        return ColabUsageSnapshot(
                            remaining_cu=self.usage_seq[last_idx].remaining_cu,
                            active_assignments=0,
                        )
                    return super().query_usage()

            transport = _StopAwareUsageTransport(
                list_sessions_seq=[
                    ["sv-rec-921"],  # reconnect liveness
                    ["sv-rec-921"],  # poll 1 sessions check
                    [],              # teardown verify
                ],
                usage_seq=[
                    ColabUsageSnapshot(remaining_cu=2460.0, active_assignments=1),  # +40 CU
                    ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=1),  # +70 CU (would be 180 total!)
                ],
                status_seq=[
                    {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                    {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                ],
                default_shim_sha256=cfg.shim_sha256,
                default_producer_sha=sha,
                clock=clock,
            )
            transport.active_sessions = ["sv-rec-921"]
            res = R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).reconnect(code_tar_sha256=code_tar.tar_sha256)
            assert res.status == "stopped_cu_cap"
            assert res.session_stopped is True
            assert res.cu_summary["sibling_prior_cu"] == pytest.approx(110.0, abs=1e-4)
            assert res.cu_summary["total_effective_cu"] == pytest.approx(40.0, abs=1e-4)
            assert res.cu_summary["combined_effective_cu"] == pytest.approx(150.0, abs=1e-4)
            fb_alerts = [a for a in res.alerts if a.code == "sibling_reconnect_fallback"]
            assert len(fb_alerts) == 1
            assert fb_alerts[0].details["recorded_sibling_prior_cu"] == pytest.approx(80.0, abs=1e-4)
            assert fb_alerts[0].details["live_sibling_cu"] == pytest.approx(110.0, abs=1e-4)
            assert fb_alerts[0].details["effective_sibling_prior_cu"] == pytest.approx(110.0, abs=1e-4)
        finally:
            if held_fd is not None:
                fcntl.flock(held_fd, fcntl.LOCK_UN)
                os.close(held_fd)

    def test_reconnect_open_sibling_with_lower_live_cu_keeps_recorded_floor(self, tmp_path: Path) -> None:
        """Recorded=80, open sibling live=50 -> max(80, 50) = 80 (never drops below recorded)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-921-rec-floor"
        sib_root = tmp_path / "sib_floor"
        sib_run_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=50.0,
            monthly_cu={"2026-12": 50.0},
        )
        s_doc = json.loads((sib_run_dir / "session_state.json").read_text(encoding="utf-8"))
        s_doc["active_session"] = {"session_name": "sv-sib-floor"}
        (sib_run_dir / "session_state.json").write_text(json.dumps(s_doc), encoding="utf-8")

        cfg_base, _ = _make_config_and_inputs(
            tmp_path / "rec_floor_ctx",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 8, 0, tzinfo=timezone.utc).timestamp())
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
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                stage_cu_cap=150.0,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": run_key,
                    "stage": "shadow_b",
                    "cumulative_cu": 0.0,
                    "monthly_cu": {"2026-12": 0.0},
                    "active_session": {
                        "session_name": "sv-rec-floor",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": "2026-12-24T06:00:00+00:00",
                        "started_at_iso": clock.now_utc().isoformat(),
                        "session_month": "2026-12",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "sibling_prior_cu": 80.0,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )
        transport = FakeColabTransport(
            list_sessions_seq=[["sv-rec-floor"], ["sv-rec-floor"], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=1),  # +70 CU -> 80+70=150
                ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-rec-floor"]
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "stopped_cu_cap"
        assert res.cu_summary["sibling_prior_cu"] == pytest.approx(80.0, abs=1e-4)
        assert res.cu_summary["combined_effective_cu"] == pytest.approx(150.0, abs=1e-4)


class TestCard921Item2UnsettledSiblingSessionClosed:
    """Item 2: Sibling last `session_closed` unsettled check (and foreign CPU VM compatibility)."""

    @pytest.mark.parametrize(
        "case_name,closed_event",
        [
            (
                "stop_failed_unconfirmed",
                {
                    "event": "session_closed",
                    "session_name": "sv-sib-1",
                    "session_stopped": False,
                    "sessions_verified_empty": False,
                    "verification_status": "unconfirmed",
                },
            ),
            (
                "stop_false_confirmed",
                {
                    "event": "session_closed",
                    "session_name": "sv-sib-2",
                    "session_stopped": False,
                    "sessions_verified_empty": True,
                    "verification_status": "confirmed",
                },
            ),
            (
                "stop_true_unconfirmed",
                {
                    "event": "session_closed",
                    "session_name": "sv-sib-3",
                    "session_stopped": True,
                    "sessions_verified_empty": False,
                    "verification_status": "unconfirmed",
                },
            ),
        ],
    )
    def test_unsettled_last_session_closed_refuses_boot(
        self, tmp_path: Path, case_name: str, closed_event: dict[str, Any]
    ) -> None:
        """Legacy pre-PR-#860 sibling (no `vm_verification_status`) with unsettled `session_closed` refuses boot."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = f"r33-202612-921-unsettled-{case_name}"
        sib_root = tmp_path / f"sib_{case_name}"
        sib_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=40.0,
            monthly_cu={"2026-12": 40.0},
        )
        # Even when active_session / pending_session are null, unsettled last session_closed MUST block boot.
        (sib_dir / "cu_ledger.jsonl").write_text(
            json.dumps({"event": "session_created", "session_name": closed_event["session_name"]})
            + "\n"
            + json.dumps(closed_event)
            + "\n",
            encoding="utf-8",
        )
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / f"ctx_{case_name}",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        with pytest.raises(SiblingRunsRootError, match="sibling_session_unsettled") as exc_info:
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(
                auth_grant=_make_grant(cfg, f"g-unsettled-{case_name}"),
                stage_items=stage_items,
                session_name=f"sv-never-{case_name}",
            )
        assert "vm_verification_status" in str(exc_info.value)
        assert transport.new_calls == []

        with pytest.raises(SiblingRunsRootError, match="sibling_session_unsettled"):
            compute_monthly_cu_usage(
                cfg.runs_root,
                year_month="2026-12",
                sibling_runs_roots=(sib_root,),
            )

    def test_cr_r1_f1_a_legacy_pre_pr860_run_missing_verification_status_allows_boot(
        self, tmp_path: Path
    ) -> None:
        """CR r1 F1-a: Pre-PR-#860 run (`session_stopped=True`, NO `verification_status` field, NO
        `vm_verification_status` in `session_state.json`) MUST allow next run with `--sibling-runs-root`!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-921-f1a-legacy"
        # Run a real `R33ColabRunner.run()` for sibling, then strip PR #860 fields to match current `main` output!
        sib_cfg, sib_items = _make_config_and_inputs(
            tmp_path / "sib_f1a",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 2, 0, tzinfo=timezone.utc).timestamp())
        t_sib = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=0),
            ],
            default_shim_sha256=sib_cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res_sib = R33ColabRunner(
            sib_cfg, t_sib, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(auth_grant=_make_grant(sib_cfg, "g-f1a-sib"), stage_items=sib_items, session_name="sv-f1a-sib")
        assert res_sib.status == "completed"

        # Simulate pre-PR-#860 `main` schema on disk (no `vm_verification_status` / `unconfirmed_vm`,
        # no `verification_status` in `session_closed`).
        st_path = sib_cfg.run_dir / "session_state.json"
        st_doc = json.loads(st_path.read_text(encoding="utf-8"))
        st_doc.pop("vm_verification_status", None)
        st_doc.pop("unconfirmed_vm", None)
        st_path.write_text(json.dumps(st_doc), encoding="utf-8")

        ledger_path = sib_cfg.run_dir / "cu_ledger.jsonl"
        rewritten = []
        for line in ledger_path.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            ev = json.loads(line)
            if ev.get("event") == "session_closed":
                ev.pop("verification_status", None)
            rewritten.append(json.dumps(ev))
        ledger_path.write_text("\n".join(rewritten) + "\n", encoding="utf-8")

        # Next run with `--sibling-runs-root` MUST boot cleanly and include sibling's 30 CU (after 30-min cooldown)!
        clock.advance(2400.0)
        next_base, next_items = _make_config_and_inputs(
            tmp_path / "next_f1a",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        next_cfg = RunnerConfig(**{**next_base.__dict__, "sibling_runs_roots": (sib_cfg.runs_root,)})
        t_next = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2465.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2465.0, active_assignments=0),
            ],
            default_shim_sha256=next_cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res_next = R33ColabRunner(
            next_cfg, t_next, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(auth_grant=_make_grant(next_cfg, "g-f1a-next"), stage_items=next_items, session_name="sv-f1a-next")
        assert res_next.status == "completed"
        assert res_next.cu_summary["sibling_prior_cu"] == pytest.approx(30.0, abs=1e-4)

    def test_cr_r1_f1_b_teardown_stop_fail_then_reconnect_confirms_gone_allows_next_run(
        self, tmp_path: Path
    ) -> None:
        """CR r1 F1-b (end-to-end run -> teardown stop fail -> reconnect confirms gone -> next run boots!)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-921-f1b-reconnect"
        sib_base, sib_items = _make_config_and_inputs(
            tmp_path / "sib_f1b",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        sib_cfg = RunnerConfig(**{**sib_base.__dict__, "stop_max_attempts": 1, "stop_retry_backoff_s": (0.0,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 2, 0, tzinfo=timezone.utc).timestamp())

        # Step 1: Sibling run completes work, BUT `colab stop` fails -> writes failed `session_closed`,
        # keeps `active_session` & sets `unconfirmed_vm`.
        t_fail = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=1),
            ],
            leave_session_alive_after_stop=True,
            default_shim_sha256=sib_cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        with pytest.raises(SessionCleanupError):
            R33ColabRunner(
                sib_cfg, t_fail, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(auth_grant=_make_grant(sib_cfg, "g-f1b-1"), stage_items=sib_items, session_name="sv-f1b")

        # Verify ledger has failed `session_closed` AND sibling currently blocks next run!
        sib_events = _read_ledger(sib_cfg.run_dir)
        assert [e for e in sib_events if e.get("event") == "session_closed"][-1]["session_stopped"] is False

        next_base, next_items = _make_config_and_inputs(
            tmp_path / "next_f1b",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        next_cfg = RunnerConfig(**{**next_base.__dict__, "sibling_runs_roots": (sib_cfg.runs_root,)})
        with pytest.raises(SiblingRunsRootError):
            check_monthly_cu_budget(
                next_cfg.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=run_key,
                sibling_runs_roots=(sib_cfg.runs_root,),
            )

        # Step 2: Operator runs real `reconnect()` on sibling -> VM is now confirmed gone (`sessions=[]`, `aa=0`)!
        run_doc = json.loads((sib_cfg.run_dir / "run.json").read_text(encoding="utf-8"))
        t_rec = FakeColabTransport(
            list_sessions_seq=[[]],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=0),
            ],
            default_shim_sha256=sib_cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        rec_res = R33ColabRunner(
            sib_cfg, t_rec, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).reconnect(
            code_tar_sha256=run_doc["code_tar_sha256"],
            env_tree_sha256=run_doc.get("env_tree_sha256"),
            shim_tar_sha256=run_doc.get("shim_tar_sha256"),
        )
        assert rec_res.status == "session_lost"

        # Step 3: Even though `cu_ledger.jsonl` STILL has the old failed `session_closed` as last entry,
        # `session_state.json` is now settled -> next run with `--sibling-runs-root` MUST boot (after 30-min cooldown)!
        clock.advance(2400.0)
        t_next = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2475.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2475.0, active_assignments=0),
            ],
            default_shim_sha256=next_cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res_next = R33ColabRunner(
            next_cfg, t_next, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(auth_grant=_make_grant(next_cfg, "g-f1b-next"), stage_items=next_items, session_name="sv-f1b-next")
        assert res_next.status == "completed"
        assert res_next.cu_summary["sibling_prior_cu"] == pytest.approx(20.0, abs=1e-4)

    def test_cr_r1_f1_c_teardown_unconfirmed_vm_blocks_until_cleared_to_null_then_allows_next_run(
        self, tmp_path: Path
    ) -> None:
        """CR r1 F1-c (end-to-end run -> teardown unconfirmed_vm -> blocks next run -> clear to null -> boots!)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-921-f1c-unconf"
        sib_cfg, sib_items = _make_config_and_inputs(
            tmp_path / "sib_f1c",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 2, 0, tzinfo=timezone.utc).timestamp())

        # Sibling completes work, stops own VM, but unnamed `[?]` appears at teardown (without recorded own endpoint)
        # -> writes `unconfirmed_vm` in state AND `verification_status="unconfirmed"` in `session_closed`!
        t_sib = FakeColabTransport(
            list_sessions_seq=[
                [],                    # preflight
                ["sv-f1c"],            # poll 1
                ["m-s-wei-unknown"],   # teardown verify: unconfirmed `[?]`!
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2475.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2475.0, active_assignments=1),
            ],
            default_shim_sha256=sib_cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        with pytest.raises(UnconfirmedVmError):
            R33ColabRunner(
                sib_cfg, t_sib, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(auth_grant=_make_grant(sib_cfg, "g-f1c-1"), stage_items=sib_items, session_name="sv-f1c")

        next_base, next_items = _make_config_and_inputs(
            tmp_path / "next_f1c",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        next_cfg = RunnerConfig(**{**next_base.__dict__, "sibling_runs_roots": (sib_cfg.runs_root,)})

        # Before operator clears `unconfirmed_vm`: next run MUST be refused with actionable message!
        with pytest.raises(
            SiblingRunsRootError,
            match="sibling_session_unsettled:unconfirmed_vm_present.*unconfirmed_vm",
        ):
            check_monthly_cu_budget(
                next_cfg.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=run_key,
                sibling_runs_roots=(sib_cfg.runs_root,),
            )

        # Operator follows message: clears `unconfirmed_vm` to `null` in `session_state.json`, keeps dir in place!
        st_path = sib_cfg.run_dir / "session_state.json"
        st_doc = json.loads(st_path.read_text(encoding="utf-8"))
        st_doc["unconfirmed_vm"] = None
        st_path.write_text(json.dumps(st_doc), encoding="utf-8")

        # Next run MUST boot cleanly even though `cu_ledger.jsonl` still ends with `verification_status="unconfirmed"` (after 30-min cooldown)!
        clock.advance(2400.0)
        t_next = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2475.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=0),
            ],
            default_shim_sha256=next_cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res_next = R33ColabRunner(
            next_cfg, t_next, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(auth_grant=_make_grant(next_cfg, "g-f1c-next"), stage_items=next_items, session_name="sv-f1c-next")
        assert res_next.status == "completed"
        assert res_next.cu_summary["sibling_prior_cu"] == pytest.approx(25.0, abs=1e-4)

    def test_foreign_cpu_vm_alive_at_teardown_allows_next_run_to_boot(self, tmp_path: Path) -> None:
        """Claude SA 12/24 update: session_stopped=True + verification_status='confirmed' + sessions_verified_empty=False MUST ALLOW boot!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-921-foreign-cpu-ok"
        sib_root = tmp_path / "sib_foreign_cpu"
        sib_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=35.0,
            monthly_cu={"2026-12": 35.0},
        )
        # Earlier failed close followed by a settled close with foreign CPU VM alive!
        ledger_lines = [
            {
                "event": "session_closed",
                "session_name": "sv-sib-old-fail",
                "session_stopped": False,
                "sessions_verified_empty": False,
                "verification_status": "unconfirmed",
            },
            {
                "event": "session_closed",
                "session_name": "sv-sib-final-ok",
                "session_stopped": True,
                "sessions_verified_empty": False,  # approved foreign CPU VM alive!
                "verification_status": "confirmed",
            },
        ]
        (sib_dir / "cu_ledger.jsonl").write_text(
            "\n".join(json.dumps(e) for e in ledger_lines) + "\n",
            encoding="utf-8",
        )
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "ctx_foreign_cpu_ok",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2495.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2495.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-foreign-cpu-ok"),
            stage_items=stage_items,
            session_name="sv-next-run-ok",
        )
        assert res.status == "completed"
        assert len(transport.new_calls) == 1
        assert res.cu_summary["sibling_prior_cu"] == pytest.approx(35.0, abs=1e-4)

    def test_corrupt_sibling_cu_ledger_fails_closed(self, tmp_path: Path) -> None:
        self_root = tmp_path / "self_root"
        self_root.mkdir()
        sib_root = tmp_path / "sib_corrupt_ledger"
        sib_dir = _seed_sibling_run(
            sib_root,
            run_key="r33-202612-corrupt-ledger",
            stage="shadow_b",
            cumulative_cu=10.0,
            monthly_cu={"2026-12": 10.0},
        )
        (sib_dir / "cu_ledger.jsonl").write_text("{corrupt_json\n", encoding="utf-8")
        with pytest.raises(SiblingRunsRootError, match="sibling_ledger_unreadable"):
            check_monthly_cu_budget(
                self_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key="r33-202612-corrupt-ledger",
                sibling_runs_roots=(sib_root,),
            )


class TestCard921Item3PendingOnlyDeadRunMessage:
    """Item 3 + CR r1 F2: pending_session-only dead run guides clearing pending_session=null & keeping dir."""

    def test_pending_session_only_sibling_prints_cu_guides_clear_null_and_preserves_80_cu(
        self, tmp_path: Path
    ) -> None:
        """CR r1 F2: Dead run with 80 CU + pending_session -> message prints 80 CU & instructs clearing
        `pending_session` to `null` while keeping directory in place -> following instructions keeps all 80 CU!"""
        self_root = tmp_path / "self_pending_msg"
        self_root.mkdir()
        sib_root = tmp_path / "sib_pending_msg"
        run_key = "r33-202612-pending-dead-80cu"
        sib_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=80.0,
            monthly_cu={"2026-12": 80.0},
        )
        state_path = sib_dir / "session_state.json"
        doc = json.loads(state_path.read_text(encoding="utf-8"))
        doc["active_session"] = None
        doc["pending_session"] = {
            "session_name": "sv-dead-pending",
            "attempt": 1,
            "started_at_iso": "2026-12-24T01:00:00+00:00",
        }
        state_path.write_text(json.dumps(doc), encoding="utf-8")

        with pytest.raises(SiblingRunsRootError) as exc_info:
            check_monthly_cu_budget(
                self_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=run_key,
                sibling_runs_roots=(sib_root,),
            )
        msg = str(exc_info.value)
        assert "pending_session_present" in msg
        assert "cumulative_cu=80" in msg
        assert "reconnect" not in msg.lower()
        assert "archive" not in msg.lower()
        assert "pending_session 清成 null" in msg
        assert "目錄留在原地" in msg

        # Follow exact guidance: set `pending_session` to `null` and keep directory in place!
        doc["pending_session"] = None
        state_path.write_text(json.dumps(doc), encoding="utf-8")

        budget = check_monthly_cu_budget(
            self_root,
            stage="shadow_b",
            stage_cu_cap=150.0,
            year_month="2026-12",
            current_run_key=run_key,
            sibling_runs_roots=(sib_root,),
        )
        assert budget["sibling_same_stage_cu"] == pytest.approx(80.0, abs=1e-4)
        assert budget["sibling_month_used_cu"] == pytest.approx(80.0, abs=1e-4)
        assert budget["remaining_stage_headroom_cu"] == pytest.approx(70.0, abs=1e-4)

    def test_reconnect_on_pending_session_only_self_run_guides_clear_null_and_prints_cu(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(
            tmp_path / "self_rec_pending",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key="r33-202612-self-pending-only",
        )
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        clock = FakeClock()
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
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                stage_cu_cap=150.0,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "cumulative_cu": 80.0,
                    "monthly_cu": {"2026-12": 80.0},
                    "active_session": None,
                    "pending_session": {"session_name": "sv-dead-pending"},
                }
            ),
            encoding="utf-8",
        )
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        with pytest.raises(RunnerError) as exc_info:
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).reconnect(code_tar_sha256=code_tar.tar_sha256)
        msg = str(exc_info.value)
        assert "reconnect_no_active_session_recorded" in msg
        assert "cumulative_cu=80" in msg
        assert "archive" not in msg.lower()
        assert "pending_session 清成 null" in msg
        assert "目錄留在原地" in msg


class _DynamicBurnTransport(FakeColabTransport):
    """Simulates clock-driven CU burn with an optional mid-run foreign VM (e.g. TPU v6e1)."""

    def __init__(
        self,
        *,
        clock: FakeClock,
        own_rate_cu_per_hr: float = L4_CU_PER_HOUR,
        foreign_rate_cu_per_hr: float = 4.05,
        foreign_start_elapsed_s: float | None = None,
        foreign_stop_elapsed_s: float | None = None,
        foreign_session_line: str = "[v6e1] m-s-tpu-v6e1 | Hardware: v6e-1 | Shape: STANDARD | Variant: TPU",
        initial_balance_cu: float = 2500.0,
        session_list_error_polls: set[int] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(clock=clock, **kwargs)
        self._t0_mono = clock.monotonic()
        self.own_rate_cu_per_hr = own_rate_cu_per_hr
        self.foreign_rate_cu_per_hr = foreign_rate_cu_per_hr
        self.foreign_start_elapsed_s = foreign_start_elapsed_s
        self.foreign_stop_elapsed_s = foreign_stop_elapsed_s
        self.foreign_session_line = foreign_session_line
        self.initial_balance_cu = initial_balance_cu
        self.session_list_error_polls = set(session_list_error_polls or ())
        self._own_boot_mono: float | None = None
        self._own_stopped = False

    def _foreign_is_alive(self, elapsed_s: float) -> bool:
        if self.foreign_start_elapsed_s is None:
            return False
        if elapsed_s < self.foreign_start_elapsed_s:
            return False
        if self.foreign_stop_elapsed_s is not None and elapsed_s >= self.foreign_stop_elapsed_s:
            return False
        return True

    def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
        res = super().create_session(session_name, gpu_type=gpu_type)
        self._own_boot_mono = self.clock.monotonic()
        self._own_stopped = False
        res["endpoint"] = "m-s-own-l4-921"
        return res

    def stop_session(self, session_name: str, *, ignore_not_found: bool = False) -> None:
        super().stop_session(session_name, ignore_not_found=ignore_not_found)
        self._own_stopped = True

    def list_sessions(self) -> list[str]:
        self.sessions_checks += 1
        if self.sessions_checks in self.session_list_error_polls:
            raise TransportError(f"transient_list_sessions_error_call_{self.sessions_checks}")
        assert self.clock is not None
        elapsed_s = max(0.0, self.clock.monotonic() - self._t0_mono)
        out: list[str] = []
        if not self._own_stopped:
            for name in self.active_sessions:
                out.append(f"[{name}] m-s-own-l4-921 | Hardware: L4 | Shape: STANDARD | Variant: GPU")
        if self._foreign_is_alive(elapsed_s):
            out.append(self.foreign_session_line)
        return out

    def query_usage(self) -> ColabUsageSnapshot:
        assert self.clock is not None
        now_mono = self.clock.monotonic()
        elapsed_s = max(0.0, now_mono - self._t0_mono)
        own_elapsed_s = 0.0 if self._own_boot_mono is None else max(0.0, now_mono - self._own_boot_mono)
        own_cu = (own_elapsed_s / 3600.0) * self.own_rate_cu_per_hr
        foreign_cu = 0.0
        if self.foreign_start_elapsed_s is not None and elapsed_s > self.foreign_start_elapsed_s:
            end_s = elapsed_s if self.foreign_stop_elapsed_s is None else min(elapsed_s, self.foreign_stop_elapsed_s)
            foreign_s = max(0.0, end_s - self.foreign_start_elapsed_s)
            foreign_cu = (foreign_s / 3600.0) * self.foreign_rate_cu_per_hr
        rem = round(self.initial_balance_cu - own_cu - foreign_cu, 6)
        assignments = (1 if (self._own_boot_mono is not None and not self._own_stopped) else 0) + (
            1 if self._foreign_is_alive(elapsed_s) else 0
        )
        return ColabUsageSnapshot(remaining_cu=rem, active_assignments=assignments)


class TestCard921Item5OwnVmCuAccounting:
    """Item 5: Re-query sessions on every poll; foreign VM before/during run uses own hours * rate."""

    def test_mid_run_v6e1_foreign_vm_runs_to_36_75h_not_14_75h_and_records_balance_delta(
        self, tmp_path: Path
    ) -> None:
        """Exact repro: 100 CU cap + mid-run v6e1 (4.05 CU/h) stops at 14.75h before fix, 36.75h after fix."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "midrun_v6e1",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",  # 100 CU cap
            run_key="r33-202612-921-v6e1",
        )
        cfg = RunnerConfig(
            **{
                **cfg_base.__dict__,
                "poll_interval_seconds": 900.0,  # 15-min steps: hits exact 14.75h (bug) vs 36.75h (fixed)
                "keepalive_enabled": False,
            }
        )
        assert cfg.stage_cu_cap == 100.0
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        transport = _DynamicBurnTransport(
            clock=clock,
            own_rate_cu_per_hr=L4_CU_PER_HOUR,  # 2.73 CU/h
            foreign_rate_cu_per_hr=4.05,        # combined 6.78 CU/h -> 100.005 CU at 14.75h
            foreign_start_elapsed_s=1.0,        # starts right AFTER our L4 boots (preflight saw 0 foreign VMs!)
            status_seq=[{"state": "running", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(
            auth_grant=_make_grant(cfg, "g-921-v6e1"),
            stage_items=stage_items,
            session_name="sv-921-v6e1",
        )
        elapsed_hours = res.cu_summary["wall_s"] / 3600.0
        assert res.status == "stopped_cu_cap"
        assert res.session_stopped is True
        # Fixed: runs to 36.75h (100.3275 CU own), NOT 14.75h!
        assert elapsed_hours == pytest.approx(36.75, abs=0.01)
        assert res.cu_summary["limiting_source"] == "wall_clock_foreign_vm_active"
        assert res.cu_summary["session_effective_cu"] == pytest.approx(res.cu_summary["wall_cu"], abs=1e-4)
        assert res.cu_summary["session_effective_cu"] == pytest.approx(36.75 * L4_CU_PER_HOUR, abs=1e-3)
        # Raw balance delta (~249 CU) is STILL recorded for reconciliation!
        assert res.cu_summary["usage_delta_cu"] > 240.0

        # State & monthly budget record ONLY own hours * rate (~100.33), NOT 249 CU!
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["cumulative_cu"] == pytest.approx(36.75 * L4_CU_PER_HOUR, abs=1e-3)
        assert state["monthly_cu"]["2026-12"] == pytest.approx(36.75 * L4_CU_PER_HOUR, abs=1e-3)

        # Ledger records mid-run detection AND final session_closed with raw usage_delta_cu.
        events = _read_ledger(cfg.run_dir)
        assert any(e.get("event") == "foreign_vm_detected_mid_run" for e in events)
        closed = [e for e in events if e.get("event") == "session_closed"][-1]
        assert closed["limiting_source"] == "wall_clock_foreign_vm_active"
        assert closed["usage_delta_cu"] > 240.0
        assert closed["session_effective_cu"] == pytest.approx(36.75 * L4_CU_PER_HOUR, abs=1e-3)

    def test_no_foreign_vm_preserves_existing_balance_delta_cap_at_14_75h(self, tmp_path: Path) -> None:
        """Control: with NO foreign VM ever seen, high account balance drop STILL stops at 14.75h."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "no_foreign_ctrl",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",  # 100 CU cap
            run_key="r33-202612-921-no-foreign",
        )
        cfg = RunnerConfig(
            **{
                **cfg_base.__dict__,
                "poll_interval_seconds": 900.0,
                "keepalive_enabled": False,
            }
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        # Own VM alone burning at 6.78 CU/h on balance (no foreign VM present, active_assignments=1).
        transport = _DynamicBurnTransport(
            clock=clock,
            own_rate_cu_per_hr=6.78,
            foreign_rate_cu_per_hr=0.0,
            foreign_start_elapsed_s=None,
            status_seq=[{"state": "running", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-921-no-foreign"),
            stage_items=stage_items,
            session_name="sv-921-no-foreign",
        )
        assert res.status == "stopped_cu_cap"
        assert res.cu_summary["wall_s"] / 3600.0 == pytest.approx(14.75, abs=0.01)
        assert res.cu_summary["limiting_source"] == "colab_usage"
        assert res.cu_summary["session_effective_cu"] == pytest.approx(14.75 * 6.78, abs=1e-2)
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["monthly_cu"]["2026-12"] == pytest.approx(14.75 * 6.78, abs=1e-2)

    def test_mid_run_foreign_vm_monthly_budget_readback_charges_only_own_cu(self, tmp_path: Path) -> None:
        """10h run alongside v6e1 (own=27.3 CU, balance delta=67.8 CU) -> monthly budget reads 27.3 CU."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "monthly_readback",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-run1",
        )
        cfg = RunnerConfig(
            **{
                **cfg_base.__dict__,
                "poll_interval_seconds": 3600.0,  # 1h polls -> completes on poll 11 (10h elapsed)
                "keepalive_enabled": False,
            }
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        status_seq = [{"state": "running", "completed_tasks": [f"w{i}"], "outbox_files": []} for i in range(10)]
        status_seq.append({"state": "completed", "completed_tasks": ["done"], "outbox_files": []})
        transport = _DynamicBurnTransport(
            clock=clock,
            own_rate_cu_per_hr=L4_CU_PER_HOUR,
            foreign_rate_cu_per_hr=4.05,
            foreign_start_elapsed_s=1.0,
            foreign_stop_elapsed_s=5 * 3600.0,  # foreign VM stops halfway (5h), latch MUST stay True!
            session_list_error_polls={4, 5},    # transient list_sessions errors MUST NOT crash or unlatch!
            status_seq=status_seq,
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-921-monthly"),
            stage_items=stage_items,
            session_name="sv-921-monthly",
        )
        assert res.status == "completed"
        expected_own = round(10.0 * L4_CU_PER_HOUR, 6)  # 27.3 CU
        assert res.cu_summary["session_effective_cu"] == pytest.approx(expected_own, abs=1e-3)
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(27.3 + 5.0 * 4.05, abs=0.1)

        month_total, _ = compute_monthly_cu_usage(cfg.runs_root, year_month="2026-12")
        assert month_total == pytest.approx(expected_own, abs=1e-3)
        budget = check_monthly_cu_budget(
            cfg.runs_root,
            stage="shadow_b",
            stage_cu_cap=150.0,
            year_month="2026-12",
            current_run_key="r33-202612-921-run2",
        )
        assert budget["other_runs_used_cu"] == pytest.approx(expected_own, abs=1e-3)

    def test_pre_boot_foreign_cpu_vm_closing_before_attempt_2_still_latches_own_cu(self, tmp_path: Path) -> None:
        """Foreign CPU VM seen before boot closes during L4 503 wait -> own CU accounting still latched."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "preboot_vanished",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-preboot-cpu",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "keepalive_enabled": False})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        cpu_line = "[mining-cpu] m-s-cpu-preboot | Hardware: CPU | Shape: STANDARD | Variant: CPU"
        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity"), "ok"],
            list_sessions_seq=[
                [cpu_line],  # preflight: foreign CPU VM present!
                [cpu_line],  # attempt 1 503 readback
                [],          # pre-retry before attempt 2: CPU VM closed!
                ["sv-921-preboot"],  # poll 1 sessions check
                [],          # teardown verify
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),  # preflight
                ColabUsageSnapshot(remaining_cu=2499.9, active_assignments=1),  # 503 readback (within 0.5 allowance)
                ColabUsageSnapshot(remaining_cu=2420.0, active_assignments=1),  # poll 1: huge 80 CU drop!
                ColabUsageSnapshot(remaining_cu=2420.0, active_assignments=0),  # teardown
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-921-preboot"),
            stage_items=stage_items,
            session_name="sv-921-preboot",
        )
        assert res.status == "completed"
        assert res.cu_summary["limiting_source"] == "wall_clock_foreign_vm_active"
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(80.0, abs=1e-4)
        assert res.cu_summary["session_effective_cu"] == pytest.approx(res.cu_summary["wall_cu"], abs=1e-4)
        assert res.cu_summary["session_effective_cu"] < 1.0

    def test_reconnect_preserves_foreign_latch_and_continuous_own_wall_clock(self, tmp_path: Path) -> None:
        """After disconnect, reconnect() preserves started_at_iso wall clock AND detects mid-run foreign VM."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, _ = _make_config_and_inputs(
            tmp_path / "reconnect_foreign",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",  # 100 CU cap
            run_key="r33-202612-921-rec-foreign",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "poll_interval_seconds": 900.0, "keepalive_enabled": False})
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        boot_dt = datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc)
        # Reconnect happens 20h after VM boot!
        rec_dt = boot_dt + timedelta(hours=20)
        clock = FakeClock(start_epoch=rec_dt.timestamp())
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
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                stage_cu_cap=100.0,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "cumulative_cu": 54.6,  # 20h * 2.73
                    "monthly_cu": {"2026-12": 54.6},
                    "active_session": {
                        "session_name": "sv-921-rec-foreign",
                        "endpoint": "m-s-own-rec-921",
                        "own_endpoints": ["m-s-own-rec-921"],
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": boot_dt.isoformat(),
                        "started_at_iso": boot_dt.isoformat(),
                        "session_month": "2026-12",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "sibling_prior_cu": 0.0,
                        "foreign_sessions_present": False,  # v6e1 appeared while Mac was disconnected!
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )
        # On reconnect at t=20h, v6e1 is visible and balance already dropped by 135 CU (>100 cap!).
        # Own VM has only burned 20h * 2.73 = 54.6 CU, so it MUST keep running until 36.75h!
        v6e1_line = "[v6e1] m-s-tpu-rec | Hardware: v6e-1 | Shape: STANDARD | Variant: TPU"
        own_line = "[sv-921-rec-foreign] m-s-own-rec-921 | Hardware: L4 | Shape: STANDARD | Variant: GPU"

        class _ReconnectForeignTransport(FakeColabTransport):
            def list_sessions(self) -> list[str]:
                self.sessions_checks += 1
                if "sv-921-rec-foreign" in self.active_sessions:
                    return [own_line, v6e1_line]
                return [v6e1_line]

        transport = _ReconnectForeignTransport(
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2365.0, active_assignments=2),  # 135 CU drop!
            ],
            status_seq=[{"state": "running", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-921-rec-foreign"]
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "stopped_cu_cap"
        # Continuous wall clock from boot_dt: 20h before reconnect + 16.75h after = 36.75h total!
        assert res.cu_summary["wall_s"] / 3600.0 == pytest.approx(36.75, abs=0.01)
        assert res.cu_summary["limiting_source"] == "wall_clock_foreign_vm_active"
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(135.0, abs=1e-4)
        assert res.cu_summary["session_effective_cu"] == pytest.approx(36.75 * L4_CU_PER_HOUR, abs=1e-3)


class TestCard921Item6NamedNonL4WaitGrantNotConsumed:
    """Item 6 (verify-only): Named non-L4 foreign VM during L4 503 wait never consumes grant."""

    def test_named_non_l4_during_l4_wait_preserves_unconsumed_grant_through_timeout(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "item6_grant",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-item6-grant",
        )
        cfg = RunnerConfig(
            **{
                **cfg_base.__dict__,
                "l4_wait_poll_interval_s": 2400.0,
                "l4_wait_max_seconds": 4800.0,
                "gpu_wait_max_attempts": 3,
            }
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        cpu_line = "[mining-cpu] m-s-cpu-item6 | Hardware: CPU | Shape: STANDARD | Variant: CPU"
        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity")],
            list_sessions_seq=[
                [],          # preflight
                [cpu_line],  # attempt 1 503 readback: named non-L4 appears!
                [cpu_line],  # pre-retry before attempt 2
                [cpu_line],  # attempt 2 503 readback
                [cpu_line],  # pre-retry before attempt 3
                [cpu_line],  # attempt 3 503 readback -> l4_unavailable_6h
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2499.9, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.8, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2499.7, active_assignments=1),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        grant = _make_grant(cfg, "g-921-item6-unconsumed")
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=grant,
            stage_items=stage_items,
            session_name="sv-921-item6",
        )
        assert res.status == "gpu_unavailable"
        assert len(transport.new_calls) == 3
        assert transport.stop_calls == []
        assert grant.consumed is False
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["used_grant_ids"] == []



class TestCard921CrR1F3SettleAlreadyStopped:
    """CR r1 F3: Deterministic test for `_settle_uncertain_create_session` when transport already stopped own VM."""

    def test_uncertain_create_interrupt_with_own_already_stopped_settles_confirmed(self, tmp_path: Path) -> None:
        """Timing-independent repro: transport raises `SessionCreationInterruptedError` after timeout with
        `own_targets_stopped=[own_name]` and `stop_error=None`, server has 0 VMs & `active_assignments=0` ->
        MUST settle as `confirmed` (clears `pending_session`, writes NO `unconfirmed_vm`)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path / "f3_already_stopped",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-f3-settled",
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 4, 0, tzinfo=timezone.utc).timestamp())
        own_name = "sv-921-f3-own"

        intr_err = SessionCreationInterruptedError(
            f"colab_new_interrupted:{own_name}",
            session_name=own_name,
            endpoint=None,
            signal_detail="SIGTERM",
            colab_new_completed=True,
            colab_new_returncode=1,
            colab_new_timed_out=True,
            own_targets_stopped=[own_name],
            stop_error=None,
        )
        transport = FakeColabTransport(
            create_session_seq=[intr_err],
            list_sessions_seq=[[], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        with pytest.raises(SessionCreationInterruptedError):
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(
                auth_grant=_make_grant(cfg, "g-f3-settled"),
                stage_items=stage_items,
                session_name=own_name,
            )

        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is None
        assert state.get("unconfirmed_vm") is None
        assert state["vm_verification_status"] == "confirmed"
        assert state["last_interrupted_create"]["verification_status"] == "confirmed"
        assert own_name in state["last_interrupted_create"]["own_targets_stopped"]
        # Settled directly without waiting through the full settle-poll window.
        assert clock.sleeps == []

    def test_uncertain_create_interrupt_with_own_already_stopped_still_fails_closed_if_unknown_vm_present(
        self, tmp_path: Path
    ) -> None:
        """Even when `already_stopped=[own_name]`, if an unnamed `[?]` VM remains alive, MUST stay `unconfirmed`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path / "f3_still_unconf",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-f3-unconf",
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 4, 0, tzinfo=timezone.utc).timestamp())
        own_name = "sv-921-f3-own-2"
        intr_err = SessionCreationInterruptedError(
            f"colab_new_interrupted:{own_name}",
            session_name=own_name,
            endpoint=None,
            signal_detail="SIGTERM",
            colab_new_completed=True,
            colab_new_returncode=1,
            colab_new_timed_out=True,
            own_targets_stopped=[own_name],
            stop_error=None,
        )
        transport = FakeColabTransport(
            create_session_seq=[intr_err],
            list_sessions_seq=[[], ["m-s-unknown-remains"]],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=1),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        with pytest.raises(UnconfirmedVmError):
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(
                auth_grant=_make_grant(cfg, "g-f3-unconf"),
                stage_items=stage_items,
                session_name=own_name,
            )
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is not None
        assert state.get("unconfirmed_vm") is not None


class TestCard921CrR1S1ConfirmedForeignOnly:
    """CR r1 S1: Unidentified unnamed `[?]` VM without recorded own endpoint MUST stay conservative."""

    def test_unnamed_l4_without_recorded_own_endpoint_stays_conservative_balance_delta(
        self, tmp_path: Path
    ) -> None:
        """Without recorded own endpoint, an unnamed `[?]` L4 could be our own duplicate VM ->
        MUST NOT switch to own-hours mode; stops at ~18.5h (100 CU balance delta), NOT ~36.75h (~200 CU)!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "s1_unconfirmed_unnamed",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",  # 100 CU cap
            run_key="r33-202612-921-s1-unconf",
        )
        cfg = RunnerConfig(
            **{
                **cfg_base.__dict__,
                "poll_interval_seconds": 900.0,  # 15m steps
                "keepalive_enabled": False,
            }
        )
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())

        class _NoEndpointUnnamedTransport(_DynamicBurnTransport):
            def create_session(self, session_name: str, *, gpu_type: str = "L4") -> dict[str, Any]:
                # Deliberately do NOT return an `endpoint` -> `own_vm_identified=False`!
                res = FakeColabTransport.create_session(self, session_name, gpu_type=gpu_type)
                self._own_boot_mono = self.clock.monotonic()
                self._own_stopped = False
                return res

        transport = _NoEndpointUnnamedTransport(
            clock=clock,
            own_rate_cu_per_hr=L4_CU_PER_HOUR,    # 2.73 CU/h
            foreign_rate_cu_per_hr=L4_CU_PER_HOUR,  # 2nd L4 -> combined 5.46 CU/h (~18.5h = 101 CU!)
            foreign_start_elapsed_s=1.0,
            foreign_session_line="[?] m-s-mystery-l4 | Hardware: L4 | Shape: STANDARD | Variant: GPU",
            status_seq=[{"state": "running", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        # Teardown sees unconfirmed `[?] m-s-mystery-l4` without recorded own endpoint -> raises UnconfirmedVmError,
        # AFTER poll loop already stopped conservatively at ~18.5h (NOT 36.75h)!
        with pytest.raises(UnconfirmedVmError):
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(
                auth_grant=_make_grant(cfg, "g-s1-unconf"),
                stage_items=stage_items,
                session_name="sv-s1-no-ep",
            )
        events = _read_ledger(cfg.run_dir)
        closed = [e for e in events if e.get("event") == "session_closed"][-1]
        assert closed["status"] == "stopped_cu_cap"
        assert closed["limiting_source"] == "colab_usage"
        assert closed["wall_s"] / 3600.0 == pytest.approx(18.5, abs=0.26)
        assert not any(e.get("event") == "foreign_vm_detected_mid_run" for e in events)

    def test_unnamed_vm_with_recorded_own_endpoint_is_confirmed_foreign_and_switches(
        self, tmp_path: Path
    ) -> None:
        """When own endpoint IS recorded, a different `[?]` VM is confirmed foreign -> switches to own-hours."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "s1_confirmed_unnamed",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-s1-conf",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "poll_interval_seconds": 900.0, "keepalive_enabled": False})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        transport = _DynamicBurnTransport(
            clock=clock,
            own_rate_cu_per_hr=L4_CU_PER_HOUR,
            foreign_rate_cu_per_hr=4.05,
            foreign_start_elapsed_s=1.0,
            foreign_session_line="[?] m-s-wei-browser-tpu | Hardware: v6e-1 | Shape: STANDARD | Variant: TPU",
            status_seq=[{"state": "running", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-s1-conf"),
            stage_items=stage_items,
            session_name="sv-s1-with-ep",
        )
        assert res.status == "stopped_cu_cap"
        assert res.cu_summary["wall_s"] / 3600.0 == pytest.approx(36.75, abs=0.01)
        assert res.cu_summary["limiting_source"] == "wall_clock_foreign_vm_active"


class TestCard921CrR1S2MidRunForeignAlert:
    """CR r1 S2: Emit structured `foreign_vm_detected_mid_run` alert once when foreign VM appears mid-run."""

    def test_mid_run_foreign_vm_emits_alert_once_on_transition(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "s2_alert",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-s2-alert",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "poll_interval_seconds": 900.0, "keepalive_enabled": False})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        alerts = []
        transport = _DynamicBurnTransport(
            clock=clock,
            own_rate_cu_per_hr=L4_CU_PER_HOUR,
            foreign_rate_cu_per_hr=4.05,
            foreign_start_elapsed_s=1.0,
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w1"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w2"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        res = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        ).run(
            auth_grant=_make_grant(cfg, "g-s2-alert"),
            stage_items=stage_items,
            session_name="sv-s2-alert",
        )
        assert res.status == "completed"
        mid_alerts = [a for a in alerts if a.code == "foreign_vm_detected_mid_run"]
        assert len(mid_alerts) == 1
        assert "v6e1" in mid_alerts[0].details["foreign_sessions"]
        assert mid_alerts[0].details["accounting_mode"] == "wall_clock_foreign_vm_active"


class TestCard921CrR1S3MutationGaps:
    """CR r1 S3: Explicitly cover all 4 mutation gaps (reconnect-only, teardown-only, crash-recovery, downward rebase)."""

    def test_s3_gap1_foreign_vm_only_visible_at_reconnect_liveness_switches_and_alerts(
        self, tmp_path: Path
    ) -> None:
        """Foreign VM visible ONLY during `reconnect()` liveness check (already closed before Poll 1) ->
        `reconnect()` MUST latch own-hours mode & emit `foreign_vm_detected_mid_run` alert."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, _ = _make_config_and_inputs(
            tmp_path / "s3_gap1_rec",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",  # 100 CU cap
            run_key="r33-202612-921-s3-rec",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "poll_interval_seconds": 900.0, "keepalive_enabled": False})
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        boot_dt = datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc)
        rec_dt = boot_dt + timedelta(hours=20)
        clock = FakeClock(start_epoch=rec_dt.timestamp())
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
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                stage_cu_cap=100.0,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "cumulative_cu": 54.6,
                    "monthly_cu": {"2026-12": 54.6},
                    "active_session": {
                        "session_name": "sv-s3-rec",
                        "endpoint": "m-s-s3-rec-own",
                        "own_endpoints": ["m-s-s3-rec-own"],
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": boot_dt.isoformat(),
                        "started_at_iso": boot_dt.isoformat(),
                        "session_month": "2026-12",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "sibling_prior_cu": 0.0,
                        "foreign_sessions_present": False,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )
        own_line = "[sv-s3-rec] m-s-s3-rec-own | Hardware: L4 | Shape: STANDARD | Variant: GPU"
        v6e1_line = "[v6e1] m-s-s3-v6e1 | Hardware: v6e-1 | Shape: STANDARD | Variant: TPU"
        alerts = []
        transport = FakeColabTransport(
            list_sessions_seq=[
                [own_line, v6e1_line],  # reconnect liveness: v6e1 seen HERE ONLY!
                [own_line],             # Poll 1: v6e1 ALREADY CLOSED!
                [],                     # teardown verify
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2365.0, active_assignments=1),  # 135 CU drop (>100 cap!)
                ColabUsageSnapshot(remaining_cu=2365.0, active_assignments=0),
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-s3-rec"]
        res = R33ColabRunner(
            cfg,
            transport,
            on_alert=alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        ).reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "completed"
        assert res.cu_summary["limiting_source"] == "wall_clock_foreign_vm_active"
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(135.0, abs=1e-4)
        assert res.cu_summary["session_effective_cu"] == pytest.approx(20.0 * L4_CU_PER_HOUR, abs=1e-3)
        rec_alerts = [a for a in alerts if a.code == "foreign_vm_detected_mid_run"]
        assert len(rec_alerts) == 1
        assert rec_alerts[0].details.get("phase") == "reconnect"

    def test_s3_gap2_foreign_vm_first_seen_at_teardown_switches_to_own_hours(self, tmp_path: Path) -> None:
        """Foreign VM absent during Poll 1, appears ONLY by teardown -> final booked CU MUST use own wall_cu!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "s3_gap2_td",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-s3-td",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "keepalive_enabled": False})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        v6e1_line = "[v6e1] m-s-td-v6e1 | Hardware: v6e-1 | Shape: STANDARD | Variant: TPU"
        transport = FakeColabTransport(
            list_sessions_seq=[
                [],                  # preflight: clean
                ["sv-s3-td"],        # Poll 1: clean (no foreign VM yet!)
                [v6e1_line],         # Teardown verify: v6e1 appeared between Poll 1 and teardown!
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # preflight
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1),  # Poll 1: 1 CU
                ColabUsageSnapshot(remaining_cu=2445.0, active_assignments=1),  # Teardown: 55 CU drop (v6e1!)
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-s3-td"),
            stage_items=stage_items,
            session_name="sv-s3-td",
        )
        assert res.status == "completed"
        assert res.cu_summary["limiting_source"] == "wall_clock_foreign_vm_active"
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(55.0, abs=1e-4)
        assert res.cu_summary["session_effective_cu"] == pytest.approx(res.cu_summary["wall_cu"], abs=1e-4)
        assert res.cu_summary["session_effective_cu"] < 1.0
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["cumulative_cu"] < 1.0
        assert state["monthly_cu"]["2026-12"] < 1.0

    def test_s3_gap3_foreign_vm_first_seen_during_crash_recovery_reconciles_own_hours_only(
        self, tmp_path: Path
    ) -> None:
        """Stale `active_session` had `foreign_sessions_present=False`, foreign VM visible during crash recovery ->
        reconciliation MUST book own `wall_cu` (~2.73 CU for 1h), NOT 60 CU balance drop!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "s3_gap3_crash",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-s3-crash",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "keepalive_enabled": False})
        boot_dt = datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc)
        now_dt = boot_dt + timedelta(hours=1)
        clock = FakeClock(start_epoch=now_dt.timestamp())

        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "cumulative_cu": 1.0,
                    "monthly_cu": {"2026-12": 1.0},
                    "active_session": {
                        "session_name": "sv-crashed-stale",
                        "started_at_iso": boot_dt.isoformat(),
                        "session_month": "2026-12",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "sibling_prior_cu": 0.0,
                        "foreign_sessions_present": False,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                    "pending_session": None,
                    "vm_verification_status": "confirmed",
                    "unconfirmed_vm": None,
                }
            ),
            encoding="utf-8",
        )
        v6e1_line = "[v6e1] m-s-crash-v6e1 | Hardware: v6e-1 | Shape: STANDARD | Variant: TPU"
        transport = FakeColabTransport(
            list_sessions_seq=[
                [v6e1_line],                # crash recovery stop verify: stale own gone, v6e1 alive!
                [v6e1_line],                # preflight for new run: v6e1 alive
                ["sv-s3-new", v6e1_line],   # Poll 1
                [v6e1_line],                # teardown verify
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2440.0, active_assignments=1),  # crash recovery stop verify
                ColabUsageSnapshot(remaining_cu=2440.0, active_assignments=1),  # crash recovery reconcile (60 CU drop!)
                ColabUsageSnapshot(remaining_cu=2440.0, active_assignments=1),  # new run preflight
                ColabUsageSnapshot(remaining_cu=2435.0, active_assignments=2),  # new run poll 1
                ColabUsageSnapshot(remaining_cu=2435.0, active_assignments=1),  # new run teardown
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-s3-crash"),
            stage_items=stage_items,
            session_name="sv-s3-new",
        )
        assert res.status == "completed"
        events = _read_ledger(cfg.run_dir)
        rec_ev = [e for e in events if e.get("event") == "unclosed_session_cu_reconciled"][-1]
        assert rec_ev["limiting_source"] == "wall_clock_foreign_vm_active"
        assert rec_ev["usage_delta_cu"] == pytest.approx(60.0, abs=1e-4)
        assert rec_ev["total_effective_cu"] == pytest.approx(1.0 * L4_CU_PER_HOUR, abs=1e-3)

    def test_s3_gap4_switching_to_own_hours_rebases_polluted_prior_poll_booking(self, tmp_path: Path) -> None:
        """Poll 1 `list_sessions` transiently fails while v6e1 already burned 25 CU -> Poll 1 provisionally
        books 25 CU; Poll 2 recovers & sees v6e1 -> switching to own-hours rebases `cumulative_cu` &
        `monthly_cu` cleanly to true own `prior + wall_cu` (NOT stuck at polluted 25 CU!)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "s3_gap4_rebase",
            repo=repo,
            producer_sha=sha,
            stage="shadow_a",
            run_key="r33-202612-921-s3-rebase",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "poll_interval_seconds": 1800.0, "keepalive_enabled": False})
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 0, 0, tzinfo=timezone.utc).timestamp())
        v6e1_line = "[v6e1] m-s-rebase-v6e1 | Hardware: v6e-1 | Shape: STANDARD | Variant: TPU"
        poll2_state_cu: list[float] = []

        class _MidRunStateInspectorTransport(FakeColabTransport):
            def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
                if remote_path.endswith("/work/status.json") and self._status_idx == 1:
                    # Right after Poll 2's CU check saved `session_state.json`, BEFORE teardown!
                    st_mid = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
                    poll2_state_cu.append(float(st_mid["cumulative_cu"]))
                return super().download_file(session_name, remote_path, local_path)

        transport = _MidRunStateInspectorTransport(
            list_sessions_seq=[
                [],                                # preflight: clean
                TransportError("list_blip_p1"),    # Poll 1: transient sessions error while v6e1 burned 25 CU!
                ["sv-s3-rebase", v6e1_line],       # Poll 2 (0.5h): recovers & sees v6e1!
                [v6e1_line],                       # teardown verify
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # preflight
                ColabUsageSnapshot(remaining_cu=2475.0, active_assignments=2),  # Poll 1: 25 CU drop!
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=2),  # Poll 2: 30 CU drop
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=1),  # teardown
            ],
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w1"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "g-s3-rebase"),
            stage_items=stage_items,
            session_name="sv-s3-rebase",
        )
        assert res.status == "completed"
        expected_own = round(0.5 * L4_CU_PER_HOUR, 6)  # 1.365 CU
        assert poll2_state_cu == [pytest.approx(expected_own, abs=1e-3)]
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["cumulative_cu"] == pytest.approx(expected_own, abs=1e-3)
        assert state["monthly_cu"]["2026-12"] == pytest.approx(expected_own, abs=1e-3)
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(30.0, abs=1e-4)


class TestCard921CrR1S4PerSiblingReconnectMerge:
    """CR r1 S4: Per-sibling `max(recorded_i, live_i)` captures increase in sibling A even if sibling B is unreadable."""

    def test_multi_sibling_reconnect_captures_readable_sibling_increase_when_other_sibling_corrupt(
        self, tmp_path: Path
    ) -> None:
        """Sib A recorded=50 -> now open at 80; Sib B recorded=50 -> now corrupt/unreadable.
        Aggregate max(100, 80)=100 would MISS Sib A's +30 CU! Per-sibling max(50,80)+max(50,0)=130 ->
        stops at +20 CU (130+20=150)!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-921-s4-multisib"
        sib_a = tmp_path / "sib_a"
        sib_b = tmp_path / "sib_b"
        sib_a_dir = _seed_sibling_run(
            sib_a, run_key=run_key, stage="shadow_b", cumulative_cu=80.0, monthly_cu={"2026-12": 80.0}
        )
        sib_b_dir = _seed_sibling_run(
            sib_b, run_key=run_key, stage="shadow_b", cumulative_cu=50.0, monthly_cu={"2026-12": 50.0}
        )
        # Sib A is open & grew from 50 -> 80; Sib B is corrupt/unreadable!
        doc_a = json.loads((sib_a_dir / "session_state.json").read_text(encoding="utf-8"))
        doc_a["active_session"] = {"session_name": "sv-sib-a-live"}
        (sib_a_dir / "session_state.json").write_text(json.dumps(doc_a), encoding="utf-8")
        (sib_b_dir / "session_state.json").write_text("{corrupt_sib_b", encoding="utf-8")

        cfg_base, _ = _make_config_and_inputs(
            tmp_path / "rec_s4",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_a, sib_b)})
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        clock = FakeClock(start_epoch=datetime(2026, 12, 24, 8, 0, tzinfo=timezone.utc).timestamp())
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
                image_id="im-TzzLE4tqxokGP5VGtiiDC8",
                stage_cu_cap=150.0,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": run_key,
                    "stage": "shadow_b",
                    "cumulative_cu": 0.0,
                    "monthly_cu": {"2026-12": 0.0},
                    "active_session": {
                        "session_name": "sv-rec-s4",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": "2026-12-24T06:00:00+00:00",
                        "started_at_iso": clock.now_utc().isoformat(),
                        "session_month": "2026-12",
                        "prior_cumulative_cu": 0.0,
                        "prior_month_cu": 0.0,
                        "sibling_prior_cu": 100.0,
                        "sibling_prior_cu_by_root": {
                            str(sib_a.resolve()): 50.0,
                            str(sib_b.resolve()): 50.0,
                        },
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        class _StopAwareS4Transport(FakeColabTransport):
            def query_usage(self) -> ColabUsageSnapshot:
                if not self.active_sessions:
                    last_idx = max(0, min(self._usage_idx - 1, len(self.usage_seq) - 1))
                    return ColabUsageSnapshot(
                        remaining_cu=self.usage_seq[last_idx].remaining_cu,
                        active_assignments=0,
                    )
                return super().query_usage()

        transport = _StopAwareS4Transport(
            list_sessions_seq=[["sv-rec-s4"], ["sv-rec-s4"], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=1),  # +20 CU -> 130+20=150 -> STOP!
                ColabUsageSnapshot(remaining_cu=2450.0, active_assignments=1),  # +50 CU (only if bug used 100!)
            ],
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-rec-s4"]
        res = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "stopped_cu_cap"
        assert res.cu_summary["sibling_prior_cu"] == pytest.approx(130.0, abs=1e-4)
        assert res.cu_summary["total_effective_cu"] == pytest.approx(20.0, abs=1e-4)
        assert res.cu_summary["combined_effective_cu"] == pytest.approx(150.0, abs=1e-4)
