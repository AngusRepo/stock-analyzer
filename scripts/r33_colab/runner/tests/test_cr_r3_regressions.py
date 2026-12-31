"""Comprehensive regression & simulation tests for PR #682 CR r3 (F1–F4 + Wei 12/16 AQ + S1–S6).

All tests execute locally at 0 CU with zero external calls.
Covers:
- F1 (Wei 12/16 AQ mutual exclusion):
  * `test_ra_d9_readback_does_not_stop_unrelated_research_session`
  * `test_rb_completed_run_preserves_result_when_other_session_alive_at_teardown`
  * Preflight detects foreign session -> emits alert, NEVER stops it, aborts before `colab new`.
  * Orphan cleanup stops own `session_name` AND newly-appeared `[?]` orphan ONLY;
    pre-existing `[?]` or named research sessions (e.g. `g5-stage1`) are NEVER stopped.
  * Real `colab-cli v0.8.1` parser preserves `is_unnamed_orphan` flag for `[?]` vs `[name]`.
- F2 (Calendar-month CU budget across ALL stages in Asia/Taipei UTC+8):
  * `test_rc_january_validation_stage_usage_counted_against_250`
  * `test_rc_december_monthly_stage_counted_against_400`
  * Cross-month resume (2026-12-31 -> 2027-01-01 Taipei) enforces 2027-01 250 CU cap, not 2026-12 400 CU cap.
  * UTC/Taipei boundary attribution (`2026-12-31T18:00:00Z` -> `2027-01`).
- F3 (Mac crash / restart CU reconciliation + per-poll CU persistence):
  * `test_rd_reconnect_session_lost_books_cu` (usage delta 33 CU vs 12h wall clock)
  * `reconnect()` session_lost falls back conservatively to wall clock when `colab usage` fails.
  * Per-poll persistence writes `cumulative_cu` + `monthly_cu` every poll; live `reconnect()` never double-counts.
  * `run()` startup reconciles unclosed `active_session` CU BEFORE `check_monthly_cu_budget` and blocks over-cap resume.
  * Failed pre-launch probe/staging books CU in `finally:` before clearing `active_session`.
- F4 (`scripts/r33_colab/env/` frozen SHA-256 + `shim_tar_sha256` in `run.json`):
  * Editing 1 line in `env/probe.py` between runs fails closed with `FrozenVersionDriftError` (zero VM created).
  * Editing 1 line in `env/probe.py` before `reconnect()` also fails closed with `FrozenVersionDriftError`.
  * Pre-VM `RunnerConfig.env_sha256` pin rejects tampered `env/` with `ShimVerificationError`.
  * VM execution receipt `env_tree_sha256` mismatch fails closed.
- S1–S6:
  * S1: `pending_session` recovered on next `run()` (stops own/new-`[?]` orphan, never stops `g5-stage1`, books CU).
  * S2: D9 readback with `sessions==0`, unchanged CU, BUT `active_assignments==1` aborts retry (kills mutation M3).
  * S3: Transient GCS heartbeat failure during L4 wait does NOT abort 6h wait or leak `pending_session`.
  * S4: Teardown with `colab sessions` empty BUT `active_assignments > 0` sets `sessions_verified_empty=False` + alert
    without discarding completed OOF.
  * S5: Execution receipt missing `producer_source_sha` fails closed.
  * S6: `run()` auto-resolves 7-family roster from staged `oof_request.json` for OOF resume.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
from typing import Any

import pytest

from scripts.r33_colab.runner.ledger import (
    DECEMBER_TOTAL_CU_CAP,
    FrozenVersionDriftError,
    ImmutableRunRecord,
    MONTHLY_TOTAL_CU_CAP,
    MonthlyCuBudgetExceededError,
    check_monthly_cu_budget,
    compute_monthly_cu_usage,
    resolve_monthly_total_cu_cap,
    to_taipei_year_month,
    write_or_verify_run_json,
)
from scripts.r33_colab.runner.runner import (
    D9RetryReadbackViolationError,
    ExecutionReceiptVerificationError,
    R33ColabRunner,
    RunnerConfig,
    ShimVerificationError,
    StageItem,
    UnconfirmedVmError,
    build_frozen_shim_tar,
    build_producer_code_tar,
    compute_env_tree_sha256,
    external_heartbeat_gcs_path,
    model_slug,
)
from scripts.r33_colab.runner.transport import (
    ColabSessionEntry,
    ColabTransport,
    ColabUsageSnapshot,
    L4UnavailableError,
    SessionCleanupError,
    SessionCreationTimeoutError,
    TransportError,
    parse_colab_sessions_entries,
    sha256_bytes,
    sha256_file,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeBucket,
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_frozen_shim_root,
    _make_grant,
    _make_mini_git_repo,
    _seed_complete_window_15,
)


class TestF1MutualExclusionAndOrphanOwnership:
    """Wei 12/16 AQ mutual-exclusion & F1 repro regression tests."""

    def test_parser_preserves_unnamed_orphan_flag_for_real_colab_cli_output(self) -> None:
        raw = (
            "[colab] Pruned 1 stale local session.\n"
            "[g5-stage1] m-s-research111 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n"
            "[?] m-s-orphan998877 | Hardware: L4 | Shape: STANDARD | Variant: GPU\n"
        )
        entries = parse_colab_sessions_entries(raw)
        assert entries == [
            ColabSessionEntry(
                identifier="g5-stage1",
                is_unnamed_orphan=False,
                endpoint="m-s-research111",
                hardware="L4",
            ),
            ColabSessionEntry(
                identifier="m-s-orphan998877",
                is_unnamed_orphan=True,
                endpoint="m-s-orphan998877",
                hardware="L4",
            ),
        ]

        # Real ColabTransport.list_session_entries() preserves exact flags through _cli().
        transport = ColabTransport(colab_bin="colab")
        transport._cli = lambda args, *, timeout=None: subprocess.CompletedProcess(  # type: ignore[method-assign]
            args=["colab", *args], returncode=0, stdout=raw, stderr=""
        )
        assert transport.list_session_entries() == entries

    def test_ra_d9_readback_does_not_stop_unrelated_research_session(self, tmp_path: Path) -> None:
        """CR r2 Repro RA (+ Card #924 CR r3 F3): D9 round-2 sees `g5-stage1` (unknown hardware) ->
        consumes grant, alerts, raises D9RetryReadbackViolationError, NEVER stops `g5-stage1`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-ra-1")
        clock = FakeClock()
        grant = _make_grant(cfg, "g-ra-1")
        received_alerts = []

        # Pre-flight: empty. Round 1 L4Unavailable readback: empty. Round 2 sees `g5-stage1` (no Hardware field -> unknown -> block!).
        transport = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
            ],
            list_sessions_seq=[
                [],              # pre-flight
                [],              # round 1 readback (clean -> sleeps 30m)
                ["g5-stage1"],   # pre-retry before attempt 2 (unknown hardware -> block!)
            ],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_session_present"):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-ra")

        # Critical Wei 12/16 + 12/24 assertion: NEVER stop unrelated VM `g5-stage1`, and block unknown-hw/L4!
        assert transport.stop_calls == []
        assert grant.consumed is True
        assert any(a.code == "d9_l4_retry_blocked_session_present" for a in received_alerts)
        assert any(a.code == "foreign_session_detected_not_stopped" for a in received_alerts)

    def test_rb_completed_run_preserves_result_when_other_session_alive_at_teardown(self, tmp_path: Path) -> None:
        """CR r2 Repro RB: VM completes OOF while `g5-stage1` is also active -> stop own VM, alert, preserve completed OOF!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-rb-1")
        clock = FakeClock()
        oof_bytes = b"precious-15h-oof-npz-bytes"
        remote_outbox = "/content/r33_colab/outbox"
        rel_oof = f"universal/oof/{cfg.cohort_id}/w0/lightgbm.npz"

        transport = FakeColabTransport(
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
        # Simulate `g5-stage1` starting while our VM was running (appears at teardown after `sv-r33-rb` stops).
        orig_stop = transport.stop_session

        def stop_with_research_alive(session_name: str, *, ignore_not_found: bool = False) -> None:
            orig_stop(session_name, ignore_not_found=ignore_not_found)
            if "g5-stage1" not in transport.active_sessions:
                transport.active_sessions.append("g5-stage1")

        transport.stop_session = stop_with_research_alive  # type: ignore[method-assign]
        received_alerts = []
        runner = R33ColabRunner(
            cfg,
            transport,
            on_alert=received_alerts.append,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-rb-1"), stage_items=stage_items, session_name="sv-r33-rb")

        # Must preserve completed OOF result & manifest, stop ONLY own VM, and alert about `g5-stage1`!
        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is False
        assert res.vm_sha256_manifest_path is not None and res.vm_sha256_manifest_path.is_file()
        assert (cfg.outbox_dir / rel_oof).read_bytes() == oof_bytes
        assert [s for s, _ in transport.stop_calls] == ["sv-r33-rb"]
        assert "g5-stage1" in transport.active_sessions
        assert any(a.code == "foreign_session_alive_at_teardown" for a in received_alerts)

    def test_preflight_detects_foreign_session_alerts_and_never_stops_it(self, tmp_path: Path) -> None:
        """Card #804 (Wei 12/16 AQ): preflight foreign research VM warns & continues; NEVER aborts or stops it."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        received_alerts = []
        remote_outbox = "/content/r33_colab/outbox"
        rel_oof = f"universal/oof/{cfg.cohort_id}/w0/lightgbm.npz"
        oof_bytes = b"card804-monthly-oof-with-foreign-vm"
        transport = FakeColabTransport(
            list_sessions_seq=[
                ["g5-stage1"],                  # pre-flight: foreign research VM already running
                ["g5-stage1"],                  # teardown verify after stopping own VM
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
        transport.active_sessions = ["g5-stage1"]
        runner = R33ColabRunner(
            cfg, transport, on_alert=received_alerts.append,
            sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-r33-pre")
        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is False
        assert transport.new_calls == [{"session_name": "sv-r33-pre", "gpu_type": "L4"}]
        assert [s for s, _ in transport.stop_calls] == ["sv-r33-pre"]
        assert "g5-stage1" in transport.active_sessions
        preflight_alerts = [a for a in received_alerts if a.code == "foreign_session_detected_preflight"]
        assert len(preflight_alerts) == 1
        assert preflight_alerts[0].details.get("foreign_sessions") == ["g5-stage1"]
        assert preflight_alerts[0].details.get("action") == "warn_and_continue"
        assert (cfg.outbox_dir / rel_oof).read_bytes() == oof_bytes

    def test_orphan_cleanup_never_stops_unnamed_or_foreign_and_marks_unconfirmed(
        self, tmp_path: Path
    ) -> None:
        """Card #924 (replaces legacy post-snapshot `[?]` auto-stop): NEVER stops unowned `[?]` or `g5-stage1`;
        records new `[?]` as `unconfirmed` in state & ledger and raises `UnconfirmedVmError`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        grant = _make_grant(cfg, "g-timeout-mix")
        transport = FakeColabTransport(
            create_session_seq=[SessionCreationTimeoutError("colab_new_timeout")],
            list_sessions_seq=[
                [],                                      # pre-flight (snapshot empty)
                ["g5-stage1", "m-s-orphan998877"],       # post-timeout: foreign named + unowned `[?]`!
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["g5-stage1", "m-s-orphan998877"]
        received_alerts = []
        runner = R33ColabRunner(
            cfg, transport, on_alert=received_alerts.append,
            sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc,
        )
        with pytest.raises(UnconfirmedVmError) as exc_info:
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-r33-timeout")

        # Card #924: NEITHER `g5-stage1` NOR unowned `[?]` `m-s-orphan998877` is stopped!
        assert transport.stop_calls == []
        assert "g5-stage1" in transport.active_sessions
        assert "m-s-orphan998877" in transport.active_sessions
        assert exc_info.value.verification_status == "unconfirmed"
        assert exc_info.value.unconfirmed_endpoints == ("m-s-orphan998877",)
        assert any(a.code == "foreign_session_detected_not_stopped" for a in received_alerts)
        assert any(a.code == "unconfirmed_unnamed_vm_detected" for a in received_alerts)
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["vm_verification_status"] == "unconfirmed"
        assert state["unconfirmed_vm"]["endpoints"] == ["m-s-orphan998877"]

        # Direct ownership check: ONLY exact `session_name` or explicitly recorded `own_endpoints` are stoppable!
        own, untouched = R33ColabRunner._select_own_orphan_targets(
            "sv-r33-x",
            [
                ColabSessionEntry("m-s-preexisting", is_unnamed_orphan=True, endpoint="m-s-preexisting"),
                ColabSessionEntry("m-s-brandnew", is_unnamed_orphan=True, endpoint="m-s-brandnew"),
                ColabSessionEntry("m-s-ownrecorded", is_unnamed_orphan=True, endpoint="m-s-ownrecorded"),
                ColabSessionEntry("g5-stage1", is_unnamed_orphan=False, endpoint="m-s-res"),
            ],
            pre_create_snapshot=frozenset({"m-s-preexisting"}),
            own_endpoints=("m-s-ownrecorded",),
        )
        assert own == ["m-s-ownrecorded"]
        assert untouched == ["m-s-preexisting", "g5-stage1", "m-s-brandnew"]


class TestF2CalendarMonthCuBudgetAcrossAllStages:
    """CR r2 F2 repros + Taiwan timezone & cross-month resume attribution."""

    def test_rc_january_validation_stage_usage_counted_against_250(self, tmp_path: Path) -> None:
        """CR r2 Repro RC-1: 2027-01 `rerun_reserve` (700 CU) + `monthly_oof` (600 CU) = 1300 > 1200 -> REJECT!"""
        runs_root = tmp_path / "runs"
        prior = runs_root / "r33-202701-rerun-reserve"
        prior.mkdir(parents=True)
        (prior / "run.json").write_text(
            json.dumps({"stage": "rerun_reserve", "created_at": "2027-01-03T02:00:00+00:00"}),
            encoding="utf-8",
        )
        (prior / "session_state.json").write_text(
            json.dumps({"run_key": "r33-202701-rerun-reserve", "cumulative_cu": 700.0}),
            encoding="utf-8",
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            check_monthly_cu_budget(
                runs_root,
                stage="monthly_oof",
                stage_cu_cap=600.0,
                year_month="2027-01",
                current_run_key="r33-202701-monthly-oof",
            )

    def test_rc_december_monthly_stage_counted_against_400(self, tmp_path: Path) -> None:
        """CR r2 Repro RC-2: 2026-12 `shadow_b` (390 CU) + `monthly_staging_probe` (15 CU) = 405 > 400 -> REJECT!"""
        runs_root = tmp_path / "runs"
        prior = runs_root / "r33-202612-shadow-b"
        prior.mkdir(parents=True)
        (prior / "run.json").write_text(
            json.dumps({"stage": "shadow_b", "created_at": "2026-12-20T02:00:00+00:00"}),
            encoding="utf-8",
        )
        (prior / "session_state.json").write_text(
            json.dumps({"run_key": "r33-202612-shadow-b", "cumulative_cu": 390.0}),
            encoding="utf-8",
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            check_monthly_cu_budget(
                runs_root,
                stage="monthly_staging_probe",
                stage_cu_cap=15.0,
                year_month="2026-12",
                current_run_key="r33-202612-probe",
            )
        # 390 + 8 (env_probe) = 398 <= 400 -> allowed in 2026-12.
        ok = check_monthly_cu_budget(
            runs_root,
            stage="env_probe",
            stage_cu_cap=8.0,
            year_month="2026-12",
            current_run_key="r33-202612-env-probe",
        )
        assert ok["total_cap_cu"] == DECEMBER_TOTAL_CU_CAP
        assert ok["projected_total_cu"] == pytest.approx(398.0)

    def test_taipei_timezone_and_cross_month_resume_use_session_start_month(self, tmp_path: Path) -> None:
        """Run created 2026-12-31 resumed on 2027-01-01 Taipei time MUST enforce 2027-01 250 CU cap."""
        assert to_taipei_year_month("2026-12-31T15:59:59+00:00") == "2026-12"
        assert to_taipei_year_month("2026-12-31T16:00:00+00:00") == "2027-01"
        assert resolve_monthly_total_cu_cap("2026-12") == DECEMBER_TOTAL_CU_CAP
        assert resolve_monthly_total_cu_cap("2027-01") == MONTHLY_TOTAL_CU_CAP

        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage="shadow_b", run_key="r33-cross-month"
        )
        # Session 1 on 2026-12-31 23:00+08:00 (15:00Z), burns 20 CU and fails.
        clock_dec = FakeClock(start_epoch=datetime(2026, 12, 31, 15, 0, tzinfo=timezone.utc).timestamp())
        t1 = FakeColabTransport(
            status_seq=[{"state": "failed", "completed_tasks": [], "outbox_files": [], "exit_code": 1}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock_dec,
        )
        r1 = R33ColabRunner(
            cfg, t1, sleep_fn=clock_dec.sleep, monotonic_fn=clock_dec.monotonic, now_fn=clock_dec.now_utc
        )
        res1 = r1.run(auth_grant=_make_grant(cfg, "g-dec-1"), stage_items=stage_items, session_name="sv-dec-1")
        assert res1.status == "failed"
        state1 = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state1["monthly_cu"]["2026-12"] == pytest.approx(20.0)

        # In 2027-01, another run burns 1150 CU.
        jan_other = cfg.runs_root / "r33-202701-other"
        jan_other.mkdir(parents=True)
        (jan_other / "run.json").write_text(
            json.dumps({"stage": "monthly_oof", "created_at": "2027-01-01T01:00:00+00:00"}),
            encoding="utf-8",
        )
        (jan_other / "session_state.json").write_text(
            json.dumps({"run_key": "r33-202701-other", "cumulative_cu": 1150.0, "monthly_cu": {"2027-01": 1150.0}}),
            encoding="utf-8",
        )
        # Resume `r33-cross-month` on 2027-01-01 02:00+08:00 (= 2026-12-31 18:00Z):
        # Remaining stage headroom is 150 - 20 = 130 CU. 1150 + 130 = 1280 > 1200 -> MUST REJECT!
        clock_jan = FakeClock(start_epoch=datetime(2026, 12, 31, 18, 0, tzinfo=timezone.utc).timestamp())
        t2 = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock_jan)
        r2 = R33ColabRunner(
            cfg, t2, sleep_fn=clock_jan.sleep, monotonic_fn=clock_jan.monotonic, now_fn=clock_jan.now_utc
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            r2.run(auth_grant=_make_grant(cfg, "g-jan-2"), stage_items=stage_items, session_name="sv-jan-2")
        assert t2.new_calls == []
        # Verify 2026-12 usage is isolated from 2027-01 usage.
        jan_total, _ = compute_monthly_cu_usage(cfg.runs_root, year_month="2027-01")
        dec_total, _ = compute_monthly_cu_usage(cfg.runs_root, year_month="2026-12")
        assert jan_total == pytest.approx(1150.0)
        assert dec_total == pytest.approx(20.0)


class TestF3MacCrashCuReconciliationAndPersistence:
    """CR r2 F3 repro + per-poll persistence + run()-start crash recovery + zero double-counting."""

    def test_rd_reconnect_session_lost_books_cu(self, tmp_path: Path) -> None:
        """CR r2 Repro RD: 12h session dropped 33 CU -> reconnect sees session_lost -> MUST book 33.0 CU!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof")
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        started_iso = clock.now_utc().isoformat()
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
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
                image_id=code_tar.modal_app_image_id,
                stage_cu_cap=cfg.stage_cu_cap,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": ["g1"],
                    "cumulative_cu": 0.0,
                    "downloaded_files": {},
                    "excluded_outbox_paths": {},
                    "active_session": {
                        "session_name": "sv-r33-dead-12h",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": started_iso,
                        "started_at_iso": started_iso,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )
        # 12 hours pass while Mac was dead; VM ran and consumed 33.0 CU before dying.
        clock.advance(12 * 3600.0)
        bucket = FakeBucket()
        transport = FakeColabTransport(
            list_sessions_seq=[[]],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2467.0, active_assignments=0)],
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, gcs_bucket=bucket,
            sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc,
        )
        res = runner.reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "session_lost"
        # Card #860 / Card #1040 CR r1 Must-Fix 4: unclosed-session reconciliation caps at min(wall_cu, balance_drop)
        # (12h L4 = 32.76 CU vs 33.0 balance drop -> 32.76 CU; extra 0.24 CU never overcharged).
        expected_cu = round(12 * 2.73, 6)
        assert res.cu_summary["total_effective_cu"] == pytest.approx(expected_cu, abs=1e-4)
        assert res.cu_summary["usage_delta_cu"] == pytest.approx(33.0, abs=1e-4)
        assert res.cu_summary["wall_cu"] == pytest.approx(expected_cu, abs=1e-3)

        saved = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert saved["cumulative_cu"] == pytest.approx(expected_cu, abs=1e-4)
        assert saved["monthly_cu"]["2027-01"] == pytest.approx(expected_cu, abs=1e-4)
        assert saved["active_session"] is None

        hb_doc = json.loads(bucket.blob(external_heartbeat_gcs_path(cfg.cohort_id)).download_as_text())
        assert hb_doc["cu_used"] == pytest.approx(expected_cu, abs=1e-4)

    def test_reconnect_session_lost_falls_back_to_wall_clock_when_usage_unavailable(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof")
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        started_iso = clock.now_utc().isoformat()
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        write_or_verify_run_json(
            cfg.run_dir,
            ImmutableRunRecord(
                run_key=cfg.run_key, cohort_id=cfg.cohort_id, run_mode=cfg.run_mode, stage=cfg.stage,
                gpu_type=cfg.gpu_type,
                producer_source_sha=sha, request_sha256=cfg.request_sha256, lock_sha256=cfg.lock_sha256,
                code_tar_sha256=code_tar.tar_sha256, shim_sha256=cfg.shim_sha256,
                image_id=code_tar.modal_app_image_id, stage_cu_cap=cfg.stage_cu_cap,
            ),
        )
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps({
                "run_key": cfg.run_key, "stage": cfg.stage, "used_grant_ids": ["g1"], "cumulative_cu": 0.0,
                "active_session": {
                    "session_name": "sv-dead-no-usage",
                    "remote_status_path": "/content/r33_colab/work/status.json",
                    "remote_outbox_dir": "/content/r33_colab/outbox",
                    "authorized_at": started_iso,
                    "started_at_iso": started_iso,
                    "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                },
            }),
            encoding="utf-8",
        )
        clock.advance(10 * 3600.0)
        transport = FakeColabTransport(list_sessions_seq=[[]], clock=clock)
        transport.query_usage = lambda: (_ for _ in ()).throw(TransportError("usage_offline"))  # type: ignore[method-assign]
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc,
        )
        from scripts.r33_colab.runner import UnconfirmedVmError

        with pytest.raises(UnconfirmedVmError):
            runner.reconnect(code_tar_sha256=code_tar.tar_sha256)
        # Card #924 CR r2 F1: When `colab usage` is offline during reconnect liveness check,
        # conservatively book wall-clock CU (10h + 10s liveness rechecks = ~27.308 CU),
        # KEEP `active_session`, and mark `unconfirmed`!
        saved = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert saved["cumulative_cu"] == pytest.approx(27.307583, abs=1e-2)
        assert saved["active_session"] is not None
        assert saved["vm_verification_status"] == "unconfirmed"

    def test_per_poll_cu_persisted_and_live_reconnect_never_double_counts(self, tmp_path: Path) -> None:
        """Each poll writes `cumulative_cu` + `monthly_cu`; live reconnect uses `prior_cumulative_cu` so 0 double count."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof")
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        seen_mid_poll_cu: list[float] = []

        orig_sleep = clock.sleep

        def inspect_state_during_sleep(secs: float) -> None:
            doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            seen_mid_poll_cu.append(float(doc["cumulative_cu"]))
            orig_sleep(secs)

        # Poll 1: 10 CU burned; Poll 2: 20 CU burned; then simulate Mac process crash before poll 3!
        class CrashOnPoll3(BaseException):
            pass

        t1 = FakeColabTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w1"], "outbox_files": []},
                CrashOnPoll3("simulated_mac_sigkill"),  # type: ignore[list-item]
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # pre-create
                ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=1),  # poll 1 -> 10 CU
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=1),  # poll 2 -> 20 CU
                ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=1),  # poll 3 -> 20 CU before crash
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        # Bypass finally by raising inside download_file on poll 3? Wait: `try...finally` still runs on BaseException,
        # so instead inspect state on disk during poll 2 sleep (proving live persistence BEFORE finally!),
        # and then manually snapshot state before finally clears it to simulate abrupt SIGKILL!
        sigkill_snapshot: dict[str, Any] = {}

        def snapshot_then_sleep(secs: float) -> None:
            doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            seen_mid_poll_cu.append(float(doc["cumulative_cu"]))
            if len(seen_mid_poll_cu) == 2:
                sigkill_snapshot.update(doc)
            orig_sleep(secs)

        t1.status_seq[2] = {"state": "completed", "completed_tasks": ["w1"], "outbox_files": []}
        t1.usage_seq.append(ColabUsageSnapshot(remaining_cu=2480.0, active_assignments=0))
        r1 = R33ColabRunner(
            cfg, t1, sleep_fn=snapshot_then_sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        r1.run(auth_grant=_make_grant(cfg, "g-poll-cu"), stage_items=stage_items, session_name="sv-live-cu")

        # Verify cumulative_cu WAS persisted on EVERY poll BEFORE finally!
        assert seen_mid_poll_cu == [pytest.approx(10.0), pytest.approx(20.0)]
        assert sigkill_snapshot["cumulative_cu"] == pytest.approx(20.0)
        assert sigkill_snapshot["monthly_cu"]["2027-01"] == pytest.approx(20.0)
        assert sigkill_snapshot["active_session"]["prior_cumulative_cu"] == pytest.approx(0.0)

        # Restore SIGKILL snapshot and reconnect while VM is STILL ALIVE at 30 CU total -> MUST be 30.0 (NOT 50.0)!
        (cfg.run_dir / "session_state.json").write_text(json.dumps(sigkill_snapshot), encoding="utf-8")
        code_tar_sha = json.loads((cfg.run_dir / "run.json").read_text(encoding="utf-8"))["code_tar_sha256"]
        t2 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w2"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=1),  # poll 1 after reconnect: 30 CU total
                ColabUsageSnapshot(remaining_cu=2470.0, active_assignments=0),  # teardown
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        t2.active_sessions.append("sv-live-cu")
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        res2 = r2.reconnect(code_tar_sha256=code_tar_sha)
        assert res2.status == "completed"
        assert res2.cu_summary["total_effective_cu"] == pytest.approx(30.0, abs=1e-4)
        final_state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert final_state["cumulative_cu"] == pytest.approx(30.0, abs=1e-4)
        assert final_state["monthly_cu"]["2027-01"] == pytest.approx(30.0, abs=1e-4)

    def test_per_poll_cu_persisted_even_during_transient_status_errors(self, tmp_path: Path) -> None:
        """Even if `status.json` fails transiently before Mac dies, poll step 1 persists `cumulative_cu`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof")
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        seen_during_error_sleep: list[float] = []
        orig_sleep = clock.sleep

        def inspect_then_sleep(secs: float) -> None:
            doc = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
            seen_during_error_sleep.append(float(doc["cumulative_cu"]))
            orig_sleep(secs)

        transport = FakeColabTransport(
            status_seq=[
                TransportError("transient_status_err"),
                {"state": "completed", "completed_tasks": ["done"], "outbox_files": []},
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # pre-create
                ColabUsageSnapshot(remaining_cu=2491.0, active_assignments=1),  # poll 1 (status error!): 9 CU
                ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=1),  # poll 2 (completed): 10 CU
                ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=0),  # teardown
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=inspect_then_sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-err-cu")
        assert res.status == "completed"
        assert seen_during_error_sleep == [pytest.approx(9.0)]

    def test_run_start_reconciles_unclosed_active_session_and_blocks_if_stage_cap_exhausted(
        self, tmp_path: Path
    ) -> None:
        """If Mac dies and caller resumes via `run()` (not `reconnect()`), unclosed CU is booked BEFORE budget check."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage="smoke", run_key="r33-crash-run"
        )  # smoke cap = 15.0 CU
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        started_iso = clock.now_utc().isoformat()
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps({
                "run_key": cfg.run_key,
                "stage": "smoke",
                "used_grant_ids": ["g-crashed"],
                "cumulative_cu": 0.0,
                "active_session": {
                    "session_name": "sv-crashed-1",
                    "started_at_iso": started_iso,
                    "session_month": "2027-01",
                    "prior_cumulative_cu": 0.0,
                    "prior_month_cu": 0.0,
                    "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                },
            }),
            encoding="utf-8",
        )
        # 6 hours later: VM burned 18.0 CU (> smoke cap 15.0 CU) and vanished.
        clock.advance(6 * 3600.0)
        transport = FakeColabTransport(
            list_sessions_seq=[[]],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2482.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="stage_cu_cap_already_exhausted"):
            runner.run(auth_grant=_make_grant(cfg, "g-resume-2"), stage_items=stage_items, session_name="sv-new-2")
        assert transport.new_calls == []
        saved = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        # Card #860 / Card #1040 CR r1 Must-Fix 4: 6h L4 = 16.38 CU vs 18.0 balance drop -> 16.38 CU (>= 15.0 cap).
        assert saved["cumulative_cu"] == pytest.approx(round(6 * 2.73, 6), abs=1e-4)
        assert saved["active_session"] is None


class TestF4EnvTreeShaFreezeAndVerification:
    """CR r2 F4: `scripts/r33_colab/env/` + `shim.tar` frozen in `run.json` and fail-closed on drift."""

    def test_editing_one_line_in_env_probe_rejects_resume_fail_closed(self, tmp_path: Path) -> None:
        """F4 required test: keep `shim/` unchanged, edit 1 line in `env/probe.py` -> resume rejected before VM!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        shim_root, shim_sha = _make_frozen_shim_root(tmp_path, tag="f4")
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, shim_source_root=shim_root, shim_sha256=shim_sha
        )
        clock = FakeClock()
        t1 = FakeColabTransport(
            status_seq=[{"state": "failed", "completed_tasks": [], "outbox_files": [], "exit_code": 1}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r1 = R33ColabRunner(cfg, t1, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        res1 = r1.run(auth_grant=_make_grant(cfg, "g-f4-1"), stage_items=stage_items, session_name="sv-f4-1")
        assert res1.status == "failed"

        run_doc = json.loads((cfg.run_dir / "run.json").read_text(encoding="utf-8"))
        assert run_doc["env_tree_sha256"] == compute_env_tree_sha256(shim_root / "env")
        assert run_doc["frozen_versions"]["env_tree_sha256"] == run_doc["env_tree_sha256"]
        assert "shim_tar_sha256" in run_doc and len(run_doc["shim_tar_sha256"]) == 64

        # Mutate ONLY `env/probe.py` (shim/ is 100% untouched!).
        (shim_root / "env" / "probe.py").write_text("def main(): return 0  # tampered\n", encoding="utf-8")

        t2 = FakeColabTransport(clock=clock)
        r2 = R33ColabRunner(cfg, t2, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(FrozenVersionDriftError, match="env_tree_sha256"):
            r2.run(auth_grant=_make_grant(cfg, "g-f4-2"), stage_items=stage_items, session_name="sv-f4-2")
        assert t2.new_calls == []

        # Also verify `reconnect()` rejects the drifted `env/`!
        with pytest.raises(FrozenVersionDriftError, match="env_tree_sha256"):
            r2.reconnect(code_tar_sha256=run_doc["code_tar_sha256"])

    def test_pre_vm_env_sha256_pin_and_receipt_env_mismatch_fail_closed(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        shim_root, shim_sha = _make_frozen_shim_root(tmp_path, tag="f4pin")
        real_env_sha = compute_env_tree_sha256(shim_root / "env")

        # 1. Mismatched expected_env_sha256 on build_frozen_shim_tar fails closed before VM.
        with pytest.raises(ShimVerificationError, match="env_tree_sha256_mismatch"):
            build_frozen_shim_tar(
                shim_root,
                tmp_path / "out.tar",
                expected_shim_sha256=shim_sha,
                expected_env_sha256="0" * 64,
            )

        # 2. Correct env_sha256 pin passes pre-VM check, but tampered receipt env_tree_sha256 fails closed!
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, shim_source_root=shim_root, shim_sha256=shim_sha
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "env_sha256": real_env_sha})
        clock = FakeClock()
        t = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            execution_receipt={
                "shim_tree_sha256": shim_sha,
                "producer_source_sha": sha,
                "env_tree_sha256": "9" * 64,
            },
            clock=clock,
        )
        r = R33ColabRunner(cfg, t, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        with pytest.raises(ExecutionReceiptVerificationError, match="execution_receipt_env_sha256_mismatch"):
            r.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-f4-rcpt")
        assert [s for s, _ in t.stop_calls] == ["sv-f4-rcpt"]


class TestSuggestionsS1ThroughS6:
    """High-value CR r2 suggestions S1–S6."""

    def test_s1_pending_session_recovered_on_next_run_respecting_f1(self, tmp_path: Path) -> None:
        """S1: Mac crashed mid `colab new`; next `run()` cleans own pending session, books CU, never stops foreign."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof")
        clock = FakeClock(start_epoch=datetime(2027, 1, 10, 0, 0, tzinfo=timezone.utc).timestamp())
        started_iso = clock.now_utc().isoformat()
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps({
                "run_key": cfg.run_key,
                "stage": cfg.stage,
                "used_grant_ids": ["g-old"],
                "cumulative_cu": 0.0,
                "pending_session": {
                    "session_name": "sv-pending-orphan",
                    "grant_id": "g-old",
                    "attempt": 1,
                    "started_at_iso": started_iso,
                    "session_month": "2027-01",
                    "prior_cumulative_cu": 0.0,
                    "prior_month_cu": 0.0,
                    "pre_sessions_snapshot": [],
                    "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                },
            }),
            encoding="utf-8",
        )
        clock.advance(3600.0)
        transport = FakeColabTransport(
            list_sessions_seq=[
                ["sv-pending-orphan"],  # S1 recovery sees own pending orphan -> stops it!
                [],                     # pre-flight is now clean!
                [],                     # teardown verify empty
            ],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2496.5, active_assignments=0),  # S1 reconcile: 3.5 CU burned!
                ColabUsageSnapshot(remaining_cu=2496.5, active_assignments=0),  # pre-create baseline
                ColabUsageSnapshot(remaining_cu=2496.5, active_assignments=0),  # poll + teardown
            ],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions = ["sv-pending-orphan"]
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-new-ok"), stage_items=stage_items, session_name="sv-new-ok")
        assert res.status == "completed"
        assert [s for s, _ in transport.stop_calls] == ["sv-pending-orphan", "sv-new-ok"]
        # Card #860 / Card #1040 CR r1 Must-Fix 4: 1h L4 = 2.73 CU vs 3.5 balance drop -> 2.73 CU.
        assert res.cu_summary["cumulative_prior_cu"] == pytest.approx(2.73, abs=1e-4)

    def test_s2_d9_readback_blocks_when_sessions_empty_but_active_assignments_nonzero(self, tmp_path: Path) -> None:
        """S2 (kills CR r2 mutation M3): `colab sessions`==[] & CU unchanged, BUT `active_assignments==1` -> ABORT!"""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        grant = _make_grant(cfg, "g-m3-kill")
        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable")],
            list_sessions_seq=[[], []],  # pre-flight empty, readback empty
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=0),  # baseline
                ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=1),  # balance unchanged, assignment==1!
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(D9RetryReadbackViolationError, match="d9_l4_retry_blocked_cu_charged"):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-m3")
        assert len(transport.new_calls) == 1
        assert grant.consumed is True
        assert any(a.code == "d9_l4_retry_blocked_cu_charged" for a in runner.alerts)

    def test_s3_l4_wait_heartbeat_failure_is_best_effort_and_does_not_abort_wait(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        transport = FakeColabTransport(
            create_session_seq=[L4UnavailableError("HTTP 503 capacity temporarily unavailable"), "ok"],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2467.06, active_assignments=0)],
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )

        class FlakyBucket:
            name = "flaky-bucket"

            def __init__(self) -> None:
                self.calls = 0

            def blob(self, path: str) -> Any:
                self.calls += 1
                parent = self

                class _Blob:
                    def upload_from_string(self, *args: Any, **kwargs: Any) -> None:
                        if parent.calls == 1:
                            raise RuntimeError("transient_gcs_503")

                return _Blob()

        runner = R33ColabRunner(
            cfg, transport, gcs_bucket=FlakyBucket(),
            sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc,
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-s3-wait")
        assert res.status == "completed"
        assert len(transport.new_calls) == 2

    def test_s4_teardown_flags_active_assignments_nonzero_without_discarding_completed_oof(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # pre-create
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1),  # poll
                ColabUsageSnapshot(remaining_cu=2499.0, active_assignments=1),  # teardown still reports 1 assignment!
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-s4")
        assert res.status == "completed"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is False
        assert any(a.code == "teardown_active_assignments_nonzero" for a in res.alerts)

    def test_s5_execution_receipt_missing_producer_source_sha_fails_closed(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha)
        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            execution_receipt={"shim_tree_sha256": cfg.shim_sha256},  # missing producer_source_sha!
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(ExecutionReceiptVerificationError, match="execution_receipt_producer_sha_mismatch"):
            runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-s5")
        assert [s for s, _ in transport.stop_calls] == ["sv-s5"]

    def test_s6_run_auto_resolves_7_family_roster_from_staged_oof_request_json(self, tmp_path: Path) -> None:
        """S6: Without explicit `required_families`, `run()` reads bound `oof_request.json` and accepts 7-family window."""
        repo, sha = _make_mini_git_repo(tmp_path)
        seven_families = ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer")
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            window_ids=(0, 1),
            request_payload_override={"models": list(seven_families), "challenger_slots": ["lgbm_mkt0"]},
        )
        # Seed w0 with ONLY the 7 families + LightGBM_MKT0 (no ALSTM, no other challengers).
        _seed_complete_window_15(
            cfg.outbox_dir,
            cohort_id=cfg.cohort_id,
            wid=0,
            omit_paths={
                f"universal/oof/{cfg.cohort_id}/w0/alstm.npz",
                f"universal/alstm/metadata_{cfg.cohort_id}-w0.json",
                f"universal/oof/{cfg.cohort_id}/w0/{model_slug('ExtraTrees_MKT0')}.npz",
                f"universal/oof/{cfg.cohort_id}/w0/{model_slug('ExtraTrees_MKT9')}.npz",
                f"universal/oof/{cfg.cohort_id}/w0/{model_slug('ExtraTrees_MKT16')}.npz",
                f"universal/oof/{cfg.cohort_id}/w0/{model_slug('TabM_MKT9')}.npz",
                f"universal/oof/{cfg.cohort_id}/w0/{model_slug('ExtraTrees_MKT18')}.npz",
                f"universal/oof/{cfg.cohort_id}/w0/{model_slug('LightGBM_NOETF')}.npz",
            },
        )
        clock = FakeClock()
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg), stage_items=stage_items, session_name="sv-s6")
        assert res.status == "completed"
        assert res.resume_plan is not None
        assert res.resume_plan.complete_windows == (0,)
        assert res.resume_plan.missing_windows == (1,)
