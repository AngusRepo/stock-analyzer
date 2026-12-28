"""Comprehensive regression & simulation tests for PR #682 CR r4 (F1–F3 + S1–S3 + M16).

All tests execute locally at 0 CU with zero external calls.
Covers every CR r3 repro and remediation item:
- F1 (Process-level `fcntl.flock` on `<runs_root>/.r33_colab_runner.lock`):
  * `test_r3d_second_runner_must_not_touch_session_owned_by_live_poller` (CR r3 repro R3-D)
  * Concurrent `reconnect()` blocked with `RunnerBusyError` without touching session or state
  * Cross-`run_key` serialization under the same `runs_root` (prevents monthly CU TOCTOU)
  * Real multi-process `subprocess.Popen` flock contention + automatic kernel release on SIGKILL
- F2 (`_validate_stage_binding()` fail-closed second line of defense before `run.json` / `colab new`):
  * `test_r3a_empty_stage_items_must_not_open_vm` (CR r3 repro R3-A)
  * `test_r3b_cross_cohort_request_must_not_open_vm` (CR r3 repro R3-B)
  * `test_r3c_request_sha_not_bound_must_not_open_vm` (CR r3 repro R3-C) + embedded sha / cohort_id checks
  * Missing request, ambiguous duplicate requests, full-fit `*.request.json` binding
  * Rule 4 cross-cohort non-request artifact rejection
  * Rule 5 prep/sequence prefix binding via request (`prep_gcs_prefix`, full-fit `gcs_prefix`, `sequence_gcs_prefix`)
  * Rule 6 S6 model auto-resolution reads ONLY the bound request (ignores decoy `oof_request.json`)
  * Runs BEFORE stale-session recovery and `run.json` creation
- F3 (Transient `colab download` error resilience in `_sync_outbox_incremental` + `_poll_loop`):
  * `test_r3e_transient_outbox_download_error_mid_run_must_not_kill_vm` (CR r3 repro R3-E, both `TransportError` and `TimeoutExpired`)
  * Consecutive running download errors count toward `status_error_session_check_threshold` -> `session_lost`
  * Terminal download retries recover on transient error; persistent terminal failure fails closed & stops VM
- S1–S3 & M16:
  * S1: Cross-month D9 wait (Dec 31 -> Jan 1 Taipei) re-checks `check_monthly_cu_budget` with `2027-01` 250 CU cap
  * S2: Terminal missing or non-64-hex VM `sha256` fails closed with `DownloadIntegrityError`
  * S3: Terminal quarantines running-phase files absent from final VM outbox list into `outbox_quarantine/`,
        while preserving resumed complete windows
  * M16: Symlink inside `outbox/` pointing outside `outbox_root` fails closed with `DownloadIntegrityError`
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import threading
from typing import Any

import pytest

from scripts.r33_colab.runner.ledger import (
    ImmutableRunRecord,
    MonthlyCuBudgetExceededError,
    write_or_verify_run_json,
)
from scripts.r33_colab.runner.runner import (
    DownloadIntegrityError,
    R33ColabRunner,
    RUNNER_LOCK_FILENAME,
    RunnerBusyError,
    RunnerConfig,
    StageItem,
    StagingVerificationError,
    build_frozen_shim_tar,
    build_producer_code_tar,
    compute_canonical_request_sha256,
    model_slug,
)
from scripts.r33_colab.runner.transport import (
    ColabUsageSnapshot,
    L4UnavailableError,
    TransportError,
    sha256_bytes,
    sha256_file,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
    _seed_complete_window_15,
)


def _write_bound_request(
    path: Path,
    payload: dict[str, Any],
) -> tuple[Path, str]:
    sha = compute_canonical_request_sha256(payload)
    doc = {**payload, "request_sha256": sha}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, sort_keys=True), encoding="utf-8")
    return path, sha


class TestF1ProcessLockFlock:
    """F1: `runs_root/.r33_colab_runner.lock` exclusive non-blocking flock."""

    def test_r3d_second_runner_must_not_touch_session_owned_by_live_poller(self, tmp_path: Path) -> None:
        """CR r3 Repro R3-D: Worker A paused in poll loop -> Worker B `run()` raises `RunnerBusyError` without stopping A's VM."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-r3d-1")
        clock_a = FakeClock()
        in_poll = threading.Event()
        release_poll = threading.Event()

        def blocking_sleep_a(secs: float) -> None:
            in_poll.set()
            assert release_poll.wait(timeout=10.0), "worker A was not released"
            clock_a.sleep(secs)

        t_a = FakeColabTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock_a,
        )
        runner_a = R33ColabRunner(
            cfg, t_a, sleep_fn=blocking_sleep_a, monotonic_fn=clock_a.monotonic, now_fn=clock_a.now_utc
        )
        grant_a = _make_grant(cfg, "g-r3d-a")
        result_holder: dict[str, Any] = {}

        def _run_a() -> None:
            try:
                result_holder["res"] = runner_a.run(
                    auth_grant=grant_a, stage_items=stage_items, session_name="sv-live"
                )
            except BaseException as exc:  # pragma: no cover - surfaced below
                result_holder["exc"] = exc

        thread_a = threading.Thread(target=_run_a, daemon=True)
        thread_a.start()
        assert in_poll.wait(timeout=10.0), "worker A never entered poll loop"

        # Snapshot A's live state on disk before B attempts `run()`.
        state_before = (cfg.run_dir / "session_state.json").read_text(encoding="utf-8")
        assert json.loads(state_before)["active_session"]["session_name"] == "sv-live"

        # Worker B tries to `run()` on the same run directory while A is live.
        t_b = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        t_b.active_sessions.append("sv-live")
        alerts_b = []
        runner_b = R33ColabRunner(cfg, t_b, on_alert=alerts_b.append, sleep_fn=lambda _: None)
        grant_b = _make_grant(cfg, "g-r3d-b")

        with pytest.raises(RunnerBusyError, match="runner_lock_held"):
            runner_b.run(auth_grant=grant_b, stage_items=stage_items, session_name="sv-intruder")

        # Critical F1 assertions: B touched NOTHING — zero stop, zero new, grant unconsumed, state intact!
        assert t_b.stop_calls == []
        assert t_b.new_calls == []
        assert t_b.sessions_checks == 0
        assert grant_b.consumed is False
        assert any(a.code == "runner_lock_held" for a in alerts_b)
        assert (cfg.run_dir / "session_state.json").read_text(encoding="utf-8") == state_before

        # Release A -> completes cleanly and releases lock.
        release_poll.set()
        thread_a.join(timeout=10.0)
        assert "exc" not in result_holder
        assert result_holder["res"].status == "completed"
        assert grant_a.consumed is True
        assert [s for s, _ in t_a.stop_calls] == ["sv-live"]

        # After A finishes and releases lock, B can now enter cleanly (after 30-min global cooldown)!
        clock_b2 = FakeClock(start_epoch=clock_a.epoch + 1800.0)
        t_b2 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock_b2,
        )
        runner_b2 = R33ColabRunner(
            cfg, t_b2, sleep_fn=clock_b2.sleep, monotonic_fn=clock_b2.monotonic, now_fn=clock_b2.now_utc
        )
        res_b2 = runner_b2.run(auth_grant=grant_b, stage_items=stage_items, session_name="sv-after-a")
        assert res_b2.status == "completed"
        assert grant_b.consumed is True

    def test_f1_concurrent_reconnect_blocked_by_lock_and_allowed_after_release(self, tmp_path: Path) -> None:
        """Two concurrent `reconnect()` calls: second raises `RunnerBusyError` without touching VM or state."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-rec-lock")
        clock = FakeClock()
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        assert cfg.shim_source_root is not None
        shim_tar = build_frozen_shim_tar(
            cfg.shim_source_root, cfg.stage_dir / "shim.tar", expected_shim_sha256=cfg.shim_sha256
        )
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
                shim_sha256=shim_tar.shim_tree_sha256,
                env_tree_sha256=shim_tar.env_tree_sha256,
                shim_tar_sha256=shim_tar.tar_sha256,
                image_id=code_tar.modal_app_image_id,
                stage_cu_cap=cfg.stage_cu_cap,
            ),
        )
        started_iso = clock.now_utc().isoformat()
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "used_grant_ids": ["g-init"],
                    "cumulative_cu": 0.0,
                    "monthly_cu": {},
                    "downloaded_files": {},
                    "excluded_outbox_paths": {},
                    "active_session": {
                        "session_name": "sv-reconn-live",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "remote_receipt_path": "/content/r33_colab/work/execution_receipt.json",
                        "authorized_at": started_iso,
                        "started_at_iso": started_iso,
                        "usage_start": {"remaining_cu": 2500.0, "used_cu": None},
                    },
                }
            ),
            encoding="utf-8",
        )

        in_poll = threading.Event()
        release_poll = threading.Event()

        def blocking_sleep(secs: float) -> None:
            in_poll.set()
            assert release_poll.wait(timeout=10.0)
            clock.sleep(secs)

        t_a = FakeColabTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "completed", "completed_tasks": ["w0"], "outbox_files": []},
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        t_a.active_sessions.append("sv-reconn-live")
        r_a = R33ColabRunner(cfg, t_a, sleep_fn=blocking_sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        holder: dict[str, Any] = {}

        def _do_a() -> None:
            try:
                holder["res"] = r_a.reconnect(code_tar_sha256=code_tar.tar_sha256)
            except BaseException as exc:  # pragma: no cover
                holder["exc"] = exc

        th = threading.Thread(target=_do_a, daemon=True)
        th.start()
        assert in_poll.wait(timeout=10.0)

        t_b = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        t_b.active_sessions.append("sv-reconn-live")
        alerts_b = []
        r_b = R33ColabRunner(cfg, t_b, on_alert=alerts_b.append, sleep_fn=lambda _: None)
        with pytest.raises(RunnerBusyError, match="runner_lock_held"):
            r_b.reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert t_b.stop_calls == []
        assert t_b.sessions_checks == 0
        assert any(a.code == "runner_lock_held" for a in alerts_b)

        release_poll.set()
        th.join(timeout=10.0)
        assert "exc" not in holder
        assert holder["res"].status == "completed"

        # After A finishes, a subsequent run() can acquire the lock cleanly.
        t_c = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        r_c = R33ColabRunner(cfg, t_c)
        assert r_c.run(auth_grant=_make_grant(cfg, "g-after-reconn"), stage_items=stage_items, session_name="sv-c").status == "completed"

    def test_f1_runs_root_lock_serializes_distinct_run_keys(self, tmp_path: Path) -> None:
        """Lock sits at `runs_root` level so two DIFFERENT `run_key`s cannot race `check_monthly_cu_budget`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_a, items_a = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="run-key-A")
        cfg_b, items_b = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="run-key-B")
        assert cfg_a.runs_root == cfg_b.runs_root

        in_poll = threading.Event()
        release_poll = threading.Event()
        clock = FakeClock()

        def blocking_sleep(secs: float) -> None:
            in_poll.set()
            assert release_poll.wait(timeout=10.0)
            clock.sleep(secs)

        t_a = FakeColabTransport(
            status_seq=[
                {"state": "running", "completed_tasks": [], "outbox_files": []},
                {"state": "completed", "completed_tasks": [], "outbox_files": []},
            ],
            default_shim_sha256=cfg_a.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        r_a = R33ColabRunner(cfg_a, t_a, sleep_fn=blocking_sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)
        holder: dict[str, Any] = {}
        th = threading.Thread(
            target=lambda: holder.setdefault(
                "res", r_a.run(auth_grant=_make_grant(cfg_a, "g-a"), stage_items=items_a, session_name="sv-a")
            ),
            daemon=True,
        )
        th.start()
        assert in_poll.wait(timeout=10.0)

        t_b = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg_b.shim_sha256,
            default_producer_sha=sha,
        )
        grant_b = _make_grant(cfg_b, "g-b")
        r_b = R33ColabRunner(cfg_b, t_b, sleep_fn=lambda _: None)
        with pytest.raises(RunnerBusyError, match="runner_lock_held"):
            r_b.run(auth_grant=grant_b, stage_items=items_b, session_name="sv-b")
        assert t_b.new_calls == []
        assert grant_b.consumed is False
        assert not cfg_b.run_dir.exists()

        release_poll.set()
        th.join(timeout=10.0)
        assert holder["res"].status == "completed"

    def test_f1_multiprocess_flock_contention_and_kernel_release_on_sigkill(self, tmp_path: Path) -> None:
        """Real cross-process `fcntl.flock` blocks runner while child PID lives, then releases automatically on SIGKILL."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-mp-lock")
        cfg.runs_root.mkdir(parents=True, exist_ok=True)
        lock_file = cfg.runs_root / RUNNER_LOCK_FILENAME

        child_code = (
            "import fcntl, os, sys, time\n"
            f"fd = os.open({str(lock_file)!r}, os.O_CREAT | os.O_RDWR, 0o600)\n"
            "fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
            "print('LOCKED', flush=True)\n"
            "time.sleep(60)\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", child_code],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            assert proc.stdout is not None
            ready_line = proc.stdout.readline().strip()
            assert ready_line == "LOCKED"

            t_blocked = FakeColabTransport(
                status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
                default_shim_sha256=cfg.shim_sha256,
                default_producer_sha=sha,
            )
            grant = _make_grant(cfg, "g-mp-1")
            runner = R33ColabRunner(cfg, t_blocked, sleep_fn=lambda _: None)
            with pytest.raises(RunnerBusyError, match="runner_lock_held"):
                runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-mp")
            assert t_blocked.new_calls == []
            assert grant.consumed is False

            with pytest.raises(RunnerBusyError, match="runner_lock_held"):
                runner.reconnect(code_tar_sha256="0" * 64)
            assert t_blocked.sessions_checks == 0
        finally:
            proc.kill()
            proc.wait(timeout=5.0)

        # Kernel released flock upon SIGKILL -> runner can immediately enter and succeed!
        t_ok = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner_ok = R33ColabRunner(cfg, t_ok)
        res = runner_ok.run(auth_grant=grant, stage_items=stage_items, session_name="sv-mp-ok")
        assert res.status == "completed"
        assert len(t_ok.new_calls) == 1


class TestF2StageBindingSecondLineOfDefense:
    """F2: Fail-closed stage binding validation before `run.json`, stale recovery, or `colab new`."""

    def test_r3a_empty_stage_items_must_not_open_vm(self, tmp_path: Path) -> None:
        """CR r3 Repro R3-A: empty `stage_items=[]` raises `StagingVerificationError` with 0 VM / 0 grant burn."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-r3a")
        t = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha)
        grant = _make_grant(cfg, "g-r3a")
        runner = R33ColabRunner(cfg, t)

        with pytest.raises(StagingVerificationError, match="stage_items_empty"):
            runner.run(auth_grant=grant, stage_items=[], session_name="sv-r3a")

        assert t.new_calls == []
        assert grant.consumed is False
        assert not (cfg.run_dir / "run.json").exists()

    def test_r3b_cross_cohort_request_must_not_open_vm(self, tmp_path: Path) -> None:
        """CR r3 Repro R3-B: request under another cohort path fails closed before VM creation."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-r3b")
        other_req, _ = _write_bound_request(
            tmp_path / "inputs" / "other_oof_request.json",
            {"cohort_id": "r33-2026-11", "prep_gcs_prefix": "universal/prep"},
        )
        cross_items = [
            StageItem(
                rel_path="walk_forward/oof_cohorts/r33-2026-11/oof_request.json",
                local_path=other_req,
                sha256=sha256_file(other_req),
                category="config",
            )
        ]
        t = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha)
        grant = _make_grant(cfg, "g-r3b")
        runner = R33ColabRunner(cfg, t)

        with pytest.raises(StagingVerificationError, match="stage_items_cohort_mismatch"):
            runner.run(auth_grant=grant, stage_items=cross_items, session_name="sv-r3b")

        assert t.new_calls == []
        assert grant.consumed is False
        assert not (cfg.run_dir / "run.json").exists()

    def test_r3c_request_sha_not_bound_must_not_open_vm(self, tmp_path: Path) -> None:
        """CR r3 Repro R3-C: own cohort's `oof_request.json` whose canonical SHA != `config.request_sha256` fails closed."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-r3c")
        # Mutate request payload so canonical SHA differs from `cfg.request_sha256` (while keeping file SHA valid).
        unbound_req, _ = _write_bound_request(
            tmp_path / "inputs" / "unbound_req.json",
            {"cohort_id": cfg.cohort_id, "prep_gcs_prefix": "universal/prep", "extra": "tampered"},
        )
        bad_items = [
            stage_items[0],
            StageItem(
                rel_path=f"walk_forward/oof_cohorts/{cfg.cohort_id}/oof_request.json",
                local_path=unbound_req,
                sha256=sha256_file(unbound_req),
                category="config",
            ),
        ]
        t = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha)
        grant = _make_grant(cfg, "g-r3c")
        runner = R33ColabRunner(cfg, t)

        with pytest.raises(StagingVerificationError, match="stage_request_mismatch"):
            runner.run(auth_grant=grant, stage_items=bad_items, session_name="sv-r3c")

        assert t.new_calls == []
        assert grant.consumed is False
        assert not (cfg.run_dir / "run.json").exists()

    def test_f2_request_embedded_sha_and_cohort_id_must_both_match(self, tmp_path: Path) -> None:
        """Rule 3: canonical SHA, embedded `request_sha256`, AND embedded `cohort_id` must all independently match."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-r3c-sub")
        t = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner = R33ColabRunner(cfg, t, sleep_fn=lambda _: None)

        # Case 0: Forged payload — embedded `request_sha256` AND `cohort_id` match config, ONLY body tampered!
        # Independently kills M-F2d (removing canonical SHA recomputation).
        orig_doc = json.loads(stage_items[1].local_path.read_text(encoding="utf-8"))
        forged_body_path = tmp_path / "inputs" / "forged_body.json"
        forged_doc = {**orig_doc, "tampered_field": "forged"}
        forged_body_path.write_text(json.dumps(forged_doc, sort_keys=True), encoding="utf-8")
        items_forged = [
            stage_items[0],
            StageItem(
                rel_path=stage_items[1].rel_path,
                local_path=forged_body_path,
                sha256=sha256_file(forged_body_path),
                category="config",
            ),
        ]
        with pytest.raises(StagingVerificationError, match="stage_request_mismatch:canonical_sha"):
            runner.run(auth_grant=_make_grant(cfg, "g-forged"), stage_items=items_forged, session_name="sv-forged")
        assert t.new_calls == []

        # Case 1: canonical SHA matches cfg.request_sha256, but embedded `request_sha256` field is wrong/missing.
        bad_embedded_path = tmp_path / "inputs" / "bad_embedded.json"
        bad_embedded_doc = {k: v for k, v in orig_doc.items() if k != "request_sha256"}
        bad_embedded_doc["request_sha256"] = "0" * 64
        bad_embedded_path.write_text(json.dumps(bad_embedded_doc), encoding="utf-8")
        items_bad_embedded = [
            stage_items[0],
            StageItem(
                rel_path=stage_items[1].rel_path,
                local_path=bad_embedded_path,
                sha256=sha256_file(bad_embedded_path),
                category="config",
            ),
        ]
        with pytest.raises(StagingVerificationError, match="stage_request_mismatch:embedded_sha"):
            runner.run(auth_grant=_make_grant(cfg, "g-emb"), stage_items=items_bad_embedded, session_name="sv-emb")
        assert t.new_calls == []

        # Case 2: embedded `cohort_id` differs from `config.cohort_id` even when canonical + embedded sha match config!
        wrong_cohort_payload = {"cohort_id": "wrong-cohort", "prep_gcs_prefix": "universal/prep"}
        wrong_cohort_path, wrong_sha = _write_bound_request(
            tmp_path / "inputs" / "wrong_cohort_field.json", wrong_cohort_payload
        )
        cfg_wrong_cohort = RunnerConfig(
            **{**cfg.__dict__, "request_sha256": wrong_sha},
        )
        items_wrong_cohort = [
            stage_items[0],
            StageItem(
                rel_path=f"walk_forward/oof_cohorts/{cfg.cohort_id}/oof_request.json",
                local_path=wrong_cohort_path,
                sha256=sha256_file(wrong_cohort_path),
                category="config",
            ),
        ]
        runner2 = R33ColabRunner(cfg_wrong_cohort, t, sleep_fn=lambda _: None)
        with pytest.raises(StagingVerificationError, match="stage_request_mismatch:cohort_id"):
            runner2.run(
                auth_grant=_make_grant(cfg_wrong_cohort, "g-wc"),
                stage_items=items_wrong_cohort,
                session_name="sv-wc",
            )
        assert t.new_calls == []

    def test_f2_missing_and_ambiguous_request_and_full_fit_binding(self, tmp_path: Path) -> None:
        """Rule 2: missing request -> `stage_request_missing`; duplicate -> `stage_request_ambiguous`; full-fit valid passes."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_oof, items_oof = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-req-miss")
        t = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg_oof.shim_sha256,
            default_producer_sha=sha,
        )

        # Missing request (only prep staged)
        with pytest.raises(StagingVerificationError, match="stage_request_missing"):
            R33ColabRunner(cfg_oof, t, sleep_fn=lambda _: None).run(
                auth_grant=_make_grant(cfg_oof, "g-miss"), stage_items=[items_oof[0]], session_name="sv-miss"
            )
        assert t.new_calls == []

        # Full-fit ambiguous (2 *.request.json items)
        cfg_ff, items_ff = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, run_mode="full_fit", stage="monthly_full_fit", run_key="r33-ff-dup"
        )
        dup_item = StageItem(
            rel_path=f"walk_forward/oof_cohorts/{cfg_ff.cohort_id}/full_fit/2026-12-16.second.request.json",
            local_path=items_ff[1].local_path,
            sha256=items_ff[1].sha256,
            category="config",
        )
        with pytest.raises(StagingVerificationError, match="stage_request_ambiguous"):
            R33ColabRunner(cfg_ff, t, sleep_fn=lambda _: None).run(
                auth_grant=_make_grant(cfg_ff, "g-dup"), stage_items=[*items_ff, dup_item], session_name="sv-dup"
            )
        assert t.new_calls == []

        # Full-fit with single valid bound request succeeds!
        t_ff = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}],
            default_shim_sha256=cfg_ff.shim_sha256,
            default_producer_sha=sha,
        )
        res_ff = R33ColabRunner(cfg_ff, t_ff).run(
            auth_grant=_make_grant(cfg_ff, "g-ff-ok"), stage_items=items_ff, session_name="sv-ff-ok"
        )
        assert res_ff.status == "completed"

    def test_f2_rule4_cross_cohort_non_request_artifact_rejected(self, tmp_path: Path) -> None:
        """Rule 4: even with a valid own request, ANY staged file under another cohort's prefix is rejected."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-r4")
        alien = tmp_path / "inputs" / "alien.npz"
        alien.write_bytes(b"alien-window")
        mixed_items = [
            *stage_items,
            StageItem(
                rel_path="walk_forward/oof_cohorts/r33-2026-10/w0/lightgbm.npz",
                local_path=alien,
                sha256=sha256_file(alien),
                category="resume",
            ),
        ]
        t = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha)
        with pytest.raises(StagingVerificationError, match="stage_items_cohort_mismatch"):
            R33ColabRunner(cfg, t).run(auth_grant=_make_grant(cfg, "g-r4"), stage_items=mixed_items, session_name="sv-r4")
        assert t.new_calls == []

    def test_f2_rule5_prep_and_sequence_prefix_binding(self, tmp_path: Path) -> None:
        """Rule 5: `prep` and `sequence` staged items MUST fall under request's `prep_gcs_prefix` / `sequence_gcs_prefix`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-r5",
            request_payload_override={
                "prep_gcs_prefix": "universal/canonical_v6/cohort-A",
                "sequence_gcs_prefix": "universal/sequence_long/cohort-A",
            },
        )
        t = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": [], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        req_item = stage_items[1]

        # Prep item under wrong cohort prefix (and prefix-boundary spoof `cohort-A_evil`)
        bad_prep = StageItem(
            rel_path="universal/canonical_v6/cohort-A_evil/batch_0.npz",
            local_path=stage_items[0].local_path,
            sha256=stage_items[0].sha256,
            category="prep",
        )
        with pytest.raises(StagingVerificationError, match="stage_prep_prefix_mismatch"):
            R33ColabRunner(cfg, t, sleep_fn=lambda _: None).run(
                auth_grant=_make_grant(cfg, "g-p"), stage_items=[bad_prep, req_item], session_name="sv-p"
            )
        assert t.new_calls == []

        # Sequence item under wrong prefix
        good_prep = StageItem(
            rel_path="universal/canonical_v6/cohort-A/batch_0.npz",
            local_path=stage_items[0].local_path,
            sha256=stage_items[0].sha256,
            category="prep",
        )
        seq_file = tmp_path / "inputs" / "seq_0.npz"
        seq_file.write_bytes(b"fake-seq")
        bad_seq = StageItem(
            rel_path="universal/sequence_long/cohort-B/seq_0.npz",
            local_path=seq_file,
            sha256=sha256_file(seq_file),
            category="sequence",
        )
        with pytest.raises(StagingVerificationError, match="stage_sequence_prefix_mismatch"):
            R33ColabRunner(cfg, t, sleep_fn=lambda _: None).run(
                auth_grant=_make_grant(cfg, "g-s"),
                stage_items=[good_prep, bad_seq, req_item],
                session_name="sv-s",
            )
        assert t.new_calls == []

        # Both prep & sequence matching request prefixes -> succeeds!
        good_seq = StageItem(
            rel_path="universal/sequence_long/cohort-A/seq_0.npz",
            local_path=seq_file,
            sha256=sha256_file(seq_file),
            category="sequence",
        )
        t_ok = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["ok"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        res = R33ColabRunner(cfg, t_ok).run(
            auth_grant=_make_grant(cfg, "g-ok"),
            stage_items=[good_prep, good_seq, req_item, stage_items[2]],
            session_name="sv-ok",
        )
        assert res.status == "completed"

    def test_f2_rule6_s6_reads_only_bound_request_ignoring_decoy_oof_request(self, tmp_path: Path) -> None:
        """Rule 6: S6 auto-resolve uses ONLY the validated bound request, never an arbitrary `*/oof_request.json`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        seven_families = ("LightGBM", "ExtraTrees", "TabM", "GNN", "TimeXer", "PatchTST", "iTransformer")
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-r6",
            window_ids=(0, 1),
            request_payload_override={"models": list(seven_families), "challenger_slots": ["lgbm_mkt0"]},
        )
        # Put a decoy `other_dir/oof_request.json` BEFORE the real bound request requiring XGBoost (missing in w0).
        decoy_path = tmp_path / "inputs" / "decoy_oof_request.json"
        decoy_path.write_text(json.dumps({"models": ["XGBoost"], "challenger_slots": []}), encoding="utf-8")
        decoy_item = StageItem(
            rel_path="misc/oof_request.json",
            local_path=decoy_path,
            sha256=sha256_file(decoy_path),
            category="config",
        )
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
        t = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w1"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        res = R33ColabRunner(cfg, t).run(
            auth_grant=_make_grant(cfg, "g-r6"),
            stage_items=[decoy_item, *stage_items],
            session_name="sv-r6",
        )
        assert res.status == "completed"
        assert res.resume_plan is not None
        assert res.resume_plan.complete_windows == (0,)

    def test_f2_validation_runs_before_stale_session_recovery(self, tmp_path: Path) -> None:
        """Invalid stage_items must fail BEFORE `_recover_stale_sessions_on_run_start` touches any session."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, _ = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-f2-order")
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "active_session": {
                        "session_name": "sv-stale-should-not-be-touched",
                        "started_at_iso": "2026-12-16T00:00:00+00:00",
                    },
                }
            ),
            encoding="utf-8",
        )
        t = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha)
        t.active_sessions.append("sv-stale-should-not-be-touched")
        with pytest.raises(StagingVerificationError, match="stage_items_empty"):
            R33ColabRunner(cfg, t).run(auth_grant=_make_grant(cfg), stage_items=[], session_name="sv-new")
        assert t.stop_calls == []
        assert t.sessions_checks == 0


class TestF3OutboxDownloadErrorResilience:
    """F3: Running-phase transient download errors retry next poll; terminal retries then fails closed."""

    def test_r3e_transient_outbox_download_error_mid_run_must_not_kill_vm(self, tmp_path: Path) -> None:
        """CR r3 Repro R3-E: mid-run `Connection reset by peer` (and TimeoutExpired) skips file, keeps VM alive, retries & completes."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-r3e")
        clock = FakeClock()
        npz_bytes = b"window-0-lightgbm-payload"
        rel_npz = f"walk_forward/oof_cohorts/{cfg.cohort_id}/w0/lightgbm.npz"
        remote_npz = f"/content/r33_colab/outbox/{rel_npz}"

        class FlakyMidRunTransport(FakeColabTransport):
            def __init__(self, **kwargs: Any) -> None:
                super().__init__(**kwargs)
                self.npz_attempts = 0

            def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
                if remote_path == remote_npz:
                    self.npz_attempts += 1
                    if self.npz_attempts == 1:
                        raise TransportError("Connection reset by peer")
                    if self.npz_attempts == 2:
                        raise subprocess.TimeoutExpired(cmd=["colab", "download"], timeout=600)
                return super().download_file(session_name, remote_path, local_path)

        t = FlakyMidRunTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0:lgbm"], "outbox_files": [{"path": rel_npz, "sha256": sha256_bytes(npz_bytes)}]},
                {"state": "running", "completed_tasks": ["w0:lgbm"], "outbox_files": [{"path": rel_npz, "sha256": sha256_bytes(npz_bytes)}]},
                {"state": "completed", "completed_tasks": ["w0:lgbm"], "outbox_files": [{"path": rel_npz, "sha256": sha256_bytes(npz_bytes)}]},
            ],
            remote_files={remote_npz: npz_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        runner = R33ColabRunner(
            cfg, t, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-r3e"), stage_items=stage_items, session_name="sv-r3e")

        assert res.status == "completed"
        assert t.npz_attempts == 3
        assert (cfg.outbox_dir / rel_npz).read_bytes() == npz_bytes
        assert res.downloaded_files[rel_npz] == sha256_bytes(npz_bytes)
        assert [s for s, _ in t.stop_calls] == ["sv-r3e"]  # Only stopped once at clean teardown!
        ledger_lines = (cfg.run_dir / "cu_ledger.jsonl").read_text(encoding="utf-8")
        assert "outbox_download_transient_error" in ledger_lines

    def test_f3_consecutive_outbox_download_errors_trigger_session_lost_when_vm_vanishes(self, tmp_path: Path) -> None:
        """Repeated running download failures count toward `status_error_session_check_threshold` -> `session_lost`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-f3-lost")
        clock = FakeClock()
        npz_bytes = b"vanished-vm-file"
        rel_npz = f"walk_forward/oof_cohorts/{cfg.cohort_id}/w0/lightgbm.npz"
        remote_npz = f"/content/r33_colab/outbox/{rel_npz}"

        class VanishingDownloadTransport(FakeColabTransport):
            def __init__(self, **kwargs: Any) -> None:
                super().__init__(**kwargs)
                self.dl_fail_count = 0

            def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
                if remote_path == remote_npz:
                    self.dl_fail_count += 1
                    if self.dl_fail_count >= 2 and session_name in self.active_sessions:
                        self.active_sessions.remove(session_name)
                    raise TransportError("Connection reset by peer")
                return super().download_file(session_name, remote_path, local_path)

        t = VanishingDownloadTransport(
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": [{"path": rel_npz, "sha256": sha256_bytes(npz_bytes)}]},
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": [{"path": rel_npz, "sha256": sha256_bytes(npz_bytes)}]},
            ],
            remote_files={remote_npz: npz_bytes},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        alerts = []
        runner = R33ColabRunner(
            cfg, t, on_alert=alerts.append, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        res = runner.run(auth_grant=_make_grant(cfg, "g-lost"), stage_items=stage_items, session_name="sv-vanish")
        assert res.status == "session_lost"
        assert t.dl_fail_count == 2
        assert any(a.code == "session_lost" for a in alerts)

    def test_f3_terminal_download_retries_and_recovers_vs_fails_closed(self, tmp_path: Path) -> None:
        """Terminal download retries transient failures; if ALL retries fail, raises `DownloadIntegrityError` & stops VM."""
        repo, sha = _make_mini_git_repo(tmp_path)
        npz_bytes = b"terminal-artifact-bytes"

        # Case 1: Terminal transient failure twice, succeeds on 3rd attempt (within default 3 retries).
        cfg_ok, items_ok = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-term-ok")
        rel_npz = f"walk_forward/oof_cohorts/{cfg_ok.cohort_id}/w0/lightgbm.npz"
        remote_npz = f"/content/r33_colab/outbox/{rel_npz}"
        clock_ok = FakeClock()

        class FlakyTerminalTransport(FakeColabTransport):
            def __init__(self, fail_times: int, **kwargs: Any) -> None:
                super().__init__(**kwargs)
                self.fail_times = fail_times
                self.attempts = 0

            def download_file(self, session_name: str, remote_path: str, local_path: Path) -> Path:
                if remote_path == remote_npz:
                    self.attempts += 1
                    if self.attempts <= self.fail_times:
                        raise TransportError(f"transient_terminal_err_{self.attempts}")
                return super().download_file(session_name, remote_path, local_path)

        t_ok = FlakyTerminalTransport(
            fail_times=2,
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": [{"path": rel_npz, "sha256": sha256_bytes(npz_bytes)}]}],
            remote_files={remote_npz: npz_bytes},
            default_shim_sha256=cfg_ok.shim_sha256,
            default_producer_sha=sha,
            clock=clock_ok,
        )
        res_ok = R33ColabRunner(
            cfg_ok, t_ok, sleep_fn=clock_ok.sleep, monotonic_fn=clock_ok.monotonic, now_fn=clock_ok.now_utc
        ).run(auth_grant=_make_grant(cfg_ok, "g-tok"), stage_items=items_ok, session_name="sv-term-ok")
        assert res_ok.status == "completed"
        assert t_ok.attempts == 3
        assert clock_ok.sleeps == [30.0, 30.0]

        # Case 2: Persistent terminal download failure exhausts all retries -> raises `DownloadIntegrityError` & stops VM!
        cfg_fail, items_fail = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-term-fail")
        clock_fail = FakeClock(start_epoch=clock_ok.epoch + 1800.0)
        t_fail = FlakyTerminalTransport(
            fail_times=10,
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": [{"path": rel_npz, "sha256": sha256_bytes(npz_bytes)}]}],
            remote_files={remote_npz: npz_bytes},
            default_shim_sha256=cfg_fail.shim_sha256,
            default_producer_sha=sha,
            clock=clock_fail,
        )
        with pytest.raises(DownloadIntegrityError, match="outbox_terminal_download_failed"):
            R33ColabRunner(
                cfg_fail,
                t_fail,
                sleep_fn=clock_fail.sleep,
                monotonic_fn=clock_fail.monotonic,
                now_fn=clock_fail.now_utc,
            ).run(auth_grant=_make_grant(cfg_fail, "g-tfail"), stage_items=items_fail, session_name="sv-term-fail")
        assert t_fail.attempts == 4  # 1 initial + 3 retries
        assert clock_fail.sleeps == [30.0, 30.0, 30.0]
        assert [s for s, _ in t_fail.stop_calls] == ["sv-term-fail"]


class TestS1S2S3AndM16Hardening:
    """S1 cross-month D9 cap check, S2 terminal missing sha fail-closed, S3 quarantine, M16 symlink escape."""

    def test_s1_cross_month_d9_wait_rechecks_january_250_cap_before_second_attempt(self, tmp_path: Path) -> None:
        """S1: D9 wait starts 2026-12-31 23:45+08 (400 CU cap), retries 2027-01-01 00:15+08 -> blocked by 250 CU Jan cap."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path, repo=repo, producer_sha=sha, stage="monthly_oof", run_key="r33-s1-cross"
        )
        # Seed another run already using 210 CU in 2027-01 (monthly_oof cap 80 -> 210+80=290 > 250 in Jan, but <=400 in Dec!).
        prior_dir = cfg.runs_root / "other-jan-run"
        prior_dir.mkdir(parents=True, exist_ok=True)
        (prior_dir / "session_state.json").write_text(
            json.dumps({"run_key": "other-jan-run", "stage": "monthly_oof", "cumulative_cu": 210.0, "monthly_cu": {"2027-01": 210.0}}),
            encoding="utf-8",
        )

        # Start at 2026-12-31 15:45 UTC == 2026-12-31 23:45 Asia/Taipei (2026-12).
        clock = FakeClock(start_epoch=datetime(2026, 12, 31, 15, 45, tzinfo=timezone.utc).timestamp())
        t = FakeColabTransport(
            create_session_seq=[
                L4UnavailableError("HTTP 503 capacity temporarily unavailable"),
                "ok",
            ],
            list_sessions_seq=[[], []],
            usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        grant = _make_grant(cfg, "g-s1-cross")
        runner = R33ColabRunner(
            cfg, t, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="month=2027-01"):
            runner.run(auth_grant=grant, stage_items=stage_items, session_name="sv-s1-cross")

        # Attempt 1 ran in Dec; after 30-min sleep it's Jan 1 00:15 Taipei -> Attempt 2 NEVER called `create_session`!
        assert len(t.new_calls) == 1
        assert grant.consumed is False
        state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert state["pending_session"] is None

    def test_s2_terminal_missing_or_invalid_vm_sha256_fails_closed(self, tmp_path: Path) -> None:
        """S2: Terminal outbox entry missing `sha256` or non-64-hex fails closed and stops VM."""
        repo, sha = _make_mini_git_repo(tmp_path)
        for idx, bad_sha in enumerate(["", "not-a-valid-64-hex-sha"]):
            cfg, stage_items = _make_config_and_inputs(
                tmp_path, repo=repo, producer_sha=sha, run_key=f"r33-s2-{idx}"
            )
            clock_s2 = FakeClock(start_epoch=1_800_000_000.0 + idx * 1800.0)
            rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/w0/lightgbm.npz"
            t = FakeColabTransport(
                status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": [{"path": rel, "sha256": bad_sha}]}],
                remote_files={f"/content/r33_colab/outbox/{rel}": b"payload"},
                default_shim_sha256=cfg.shim_sha256,
                default_producer_sha=sha,
                clock=clock_s2,
            )
            with pytest.raises(DownloadIntegrityError, match="outbox_missing_or_invalid_vm_sha256"):
                R33ColabRunner(
                    cfg, t, sleep_fn=clock_s2.sleep, monotonic_fn=clock_s2.monotonic, now_fn=clock_s2.now_utc
                ).run(
                    auth_grant=_make_grant(cfg, f"g-s2-{idx}"), stage_items=stage_items, session_name=f"sv-s2-{idx}"
                )
            assert [s for s, _ in t.stop_calls] == [f"sv-s2-{idx}"]

    def test_s3_terminal_quarantines_unlisted_running_files_and_preserves_resumed_windows(self, tmp_path: Path) -> None:
        """S3: Files downloaded mid-run but absent from final VM list move to `outbox_quarantine/`; resumed windows stay."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path,
            repo=repo,
            producer_sha=sha,
            run_key="r33-s3-quar",
            window_ids=(0, 1),
            required_families=("LightGBM",),
            required_challengers=(),
            require_recovery_evidence=False,
        )
        # Seed a complete resumed window w0 from a prior session in outbox & downloaded_files.
        resumed_rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/w0/lightgbm.npz"
        resumed_bytes = b"resumed-w0-bytes"
        resumed_fp = cfg.outbox_dir / resumed_rel
        resumed_fp.parent.mkdir(parents=True, exist_ok=True)
        resumed_fp.write_bytes(resumed_bytes)
        cfg.run_dir.mkdir(parents=True, exist_ok=True)
        (cfg.run_dir / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": cfg.run_key,
                    "stage": cfg.stage,
                    "used_grant_ids": [],
                    "cumulative_cu": 0.0,
                    "monthly_cu": {},
                    "downloaded_files": {resumed_rel: sha256_bytes(resumed_bytes)},
                    "excluded_outbox_paths": {},
                    "active_session": None,
                    "pending_session": None,
                }
            ),
            encoding="utf-8",
        )

        # Running poll 1 produces both `w1/lightgbm.npz` and a temporary file `w1/temp_orphan.npz`.
        # Final completed poll lists ONLY `w1/lightgbm.npz` (VM removed `w1/temp_orphan.npz`).
        keep_rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/w1/lightgbm.npz"
        drop_rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/w1/temp_orphan.npz"
        keep_bytes = b"final-w1-lgbm"
        drop_bytes = b"temp-orphan-bytes"
        clock = FakeClock()
        t = FakeColabTransport(
            status_seq=[
                {
                    "state": "running",
                    "completed_tasks": ["w1:tmp"],
                    "outbox_files": [
                        {"path": keep_rel, "sha256": sha256_bytes(keep_bytes)},
                        {"path": drop_rel, "sha256": sha256_bytes(drop_bytes)},
                    ],
                },
                {
                    "state": "completed",
                    "completed_tasks": ["w1:done"],
                    "outbox_files": [
                        {"path": keep_rel, "sha256": sha256_bytes(keep_bytes)},
                    ],
                },
            ],
            remote_files={
                f"/content/r33_colab/outbox/{keep_rel}": keep_bytes,
                f"/content/r33_colab/outbox/{drop_rel}": drop_bytes,
            },
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg, t, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(auth_grant=_make_grant(cfg, "g-s3q"), stage_items=stage_items, session_name="sv-s3q")

        assert res.status == "completed"
        # Unlisted running file quarantined and removed from downloaded_files + manifest!
        assert drop_rel not in res.downloaded_files
        assert not (cfg.outbox_dir / drop_rel).exists()
        assert (cfg.run_dir / "outbox_quarantine" / drop_rel).read_bytes() == drop_bytes
        # Final VM file AND resumed w0 file are both preserved in outbox & manifest!
        assert res.downloaded_files[keep_rel] == sha256_bytes(keep_bytes)
        assert res.downloaded_files[resumed_rel] == sha256_bytes(resumed_bytes)
        assert res.vm_sha256_manifest_path is not None
        manifest_files = json.loads(res.vm_sha256_manifest_path.read_text(encoding="utf-8"))["files"]
        assert drop_rel not in manifest_files
        assert keep_rel in manifest_files
        assert resumed_rel in manifest_files

    def test_m16_outbox_symlink_escape_fails_closed(self, tmp_path: Path) -> None:
        """M16: A symlink inside `outbox/` pointing outside `outbox_root` is caught by `relative_to(outbox_root)`."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, run_key="r33-m16")
        outside_dir = tmp_path / "outside_escape"
        outside_dir.mkdir(parents=True, exist_ok=True)
        link_parent = cfg.outbox_dir / "walk_forward"
        link_parent.mkdir(parents=True, exist_ok=True)
        (link_parent / "oof_cohorts").symlink_to(outside_dir)

        rel = f"walk_forward/oof_cohorts/{cfg.cohort_id}/w0/lightgbm.npz"
        payload = b"should-never-escape"
        t = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": [{"path": rel, "sha256": sha256_bytes(payload)}]}],
            remote_files={f"/content/r33_colab/outbox/{rel}": payload},
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
        )
        with pytest.raises(DownloadIntegrityError, match="outbox_path_escape"):
            R33ColabRunner(cfg, t).run(
                auth_grant=_make_grant(cfg, "g-m16"), stage_items=stage_items, session_name="sv-m16"
            )
        assert not (outside_dir / cfg.cohort_id / "w0" / "lightgbm.npz").exists()
        assert [s for s, _ in t.stop_calls] == ["sv-m16"]
