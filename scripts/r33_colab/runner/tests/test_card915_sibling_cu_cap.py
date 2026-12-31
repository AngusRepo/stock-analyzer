"""Unit, integration, and fake-CLI tests for Card #915 (`shadow_b` 150 CU + `--sibling-runs-root`).

Covers every SPEC Appendix §3 & Card #915 acceptance criterion at 0 CU / 0 VM:
1. `STAGE_CU_CAPS["shadow_b"] == 150.0`, `STAGE_CU_CAPS["rerun_reserve"] == 97.0`,
   December sum == 400.0, monthly formal stage caps unchanged (sum == 250.0).
2. Mid-run enforcement: Run 1 spent 80 CU -> Run 2 stops at 70 CU (150 combined) without
   double-counting Run 1's CU in Run 2's `session_state.json` (both `run()` and `reconnect()`).
3. Pre-VM stage cap refusal: Run 1 spent 150 CU -> Run 2 refused BEFORE `colab new` (0 calls).
4. Pre-VM monthly total refusal: sibling `runs_root` spent 260 CU -> Run 2 needing 150 CU
   (projected 410 > 400) refused BEFORE `colab new` (0 calls); also verifies no double-counting
   when sibling holds both another stage (200) and same-stage Run 1 (80) -> 200+80+70=350 <= 400.
5. Repeatable `--sibling-runs-root`: multiple sibling directories summed for both stage & monthly caps.
6. All 3 fail-closed sibling validation cases (nonexistent dir, same dir as self / symlink,
   unreadable/corrupt/missing `session_state.json`) each verified with fake `colab` CLI asserting
   0 `colab new` calls.
7. `exclude_run_key` applies ONLY to self `runs_root`, never to sibling `runs_root`s.
8. Default no-`--sibling-runs-root` regression & unchanged monthly formal run behavior.
"""
from __future__ import annotations

from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import shutil
import stat
import sys
from typing import Any

import pytest

from scripts.r33_colab.runner import (
    AuthGrant,
    DECEMBER_TOTAL_CU_CAP,
    DECEMBER_VALIDATION_STAGES,
    DualCuMeter,
    MONTHLY_PRODUCTION_STAGES,
    MONTHLY_TOTAL_CU_CAP,
    MonthlyCuBudgetExceededError,
    R33ColabRunner,
    RUNNER_LOCK_FILENAME,
    RunnerConfig,
    RunnerError,
    STAGE_CU_CAPS,
    SiblingRunsRootError,
    TransportError,
    build_arg_parser,
    build_producer_code_tar,
    check_monthly_cu_budget,
    cli_main,
    compute_monthly_cu_usage,
    resolve_stage_cu_cap,
    runner_config_from_args,
    write_or_verify_run_json,
)
from scripts.r33_colab.runner.ledger import ImmutableRunRecord
from scripts.r33_colab.runner.tests.test_runner import (
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.runner.transport import ColabUsageSnapshot


def _seed_sibling_run(
    sibling_root: Path,
    *,
    run_key: str,
    stage: str | None = "shadow_b",
    cumulative_cu: float = 80.0,
    monthly_cu: dict[str, float] | None = None,
    created_at: str = "2026-12-23T02:00:00+00:00",
    write_run_json: bool = True,
) -> Path:
    run_dir = sibling_root / run_key
    run_dir.mkdir(parents=True, exist_ok=True)
    if write_run_json:
        run_doc: dict[str, Any] = {"run_key": run_key, "created_at": created_at}
        if stage is not None:
            run_doc["stage"] = stage
        (run_dir / "run.json").write_text(json.dumps(run_doc, sort_keys=True), encoding="utf-8")
    state_doc: dict[str, Any] = {
        "run_key": run_key,
        "cumulative_cu": cumulative_cu,
        "updated_at": created_at,
    }
    if stage is not None:
        state_doc["stage"] = stage
    if monthly_cu is not None:
        state_doc["monthly_cu"] = dict(monthly_cu)
    (run_dir / "session_state.json").write_text(json.dumps(state_doc, sort_keys=True), encoding="utf-8")
    return run_dir


def _make_fake_colab_cli(tmp_path: Path) -> tuple[Path, Path]:
    """Create an executable fake `colab` CLI script that logs every invocation to a JSONL file."""
    log_path = tmp_path / "fake_colab_calls.jsonl"
    script_path = tmp_path / "fake-colab"
    script_path.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        f"log_path = {str(log_path)!r}\n"
        "argv = sys.argv[1:]\n"
        "with open(log_path, 'a', encoding='utf-8') as fh:\n"
        "    fh.write(json.dumps(argv) + '\\n')\n"
        "if argv and argv[0] == 'new':\n"
        "    print('FAIL_UNEXPECTED_COLAB_NEW', file=sys.stderr)\n"
        "    sys.exit(99)\n"
        "if argv and argv[0] == 'sessions':\n"
        "    print('[colab] No active sessions found on server.')\n"
        "    sys.exit(0)\n"
        "if argv and argv[0] == 'usage':\n"
        "    print('Current balance: 2500.00 compute units\\nUsage rate: 0.00/hr\\nActive assignments: 0')\n"
        "    sys.exit(0)\n"
        "sys.exit(0)\n",
        encoding="utf-8",
    )
    script_path.chmod(0o755)
    return script_path, log_path


def _read_fake_colab_calls(log_path: Path) -> list[list[str]]:
    if not log_path.is_file():
        return []
    return [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _write_cli_run_files(
    tmp_path: Path,
    cfg: RunnerConfig,
    stage_items: list[Any],
    *,
    grant_id: str = "grant-cli-1",
) -> tuple[Path, Path]:
    grant_path = tmp_path / f"{grant_id}.json"
    grant_path.write_text(
        json.dumps(
            {
                "grant_id": grant_id,
                "run_key": cfg.run_key,
                "request_sha256": cfg.request_sha256,
                "authorized_by": "AngusRepo",
                "authorized_at": "2026-12-23T02:00:00+00:00",
                "grant_kind": "initial",
            }
        ),
        encoding="utf-8",
    )
    manifest_path = tmp_path / f"stage_items_{grant_id}.json"
    manifest_path.write_text(
        json.dumps(
            [
                {
                    "rel_path": item.rel_path,
                    "local_path": str(item.local_path),
                    "sha256": item.sha256,
                    "category": item.category,
                }
                for item in stage_items
            ]
        ),
        encoding="utf-8",
    )
    return grant_path, manifest_path


def _build_cli_run_argv(
    cfg: RunnerConfig,
    *,
    colab_bin: Path,
    grant_path: Path,
    manifest_path: Path,
    sibling_roots: list[Path],
    session_name: str = "sv-card915-cli",
) -> list[str]:
    argv = [
        "--runs-root",
        str(cfg.runs_root),
        "--run-key",
        cfg.run_key,
        "--cohort-id",
        cfg.cohort_id,
        "--run-mode",
        cfg.run_mode,
        "--stage",
        cfg.stage,
        "--producer-source-sha",
        cfg.producer_source_sha,
        "--request-sha256",
        cfg.request_sha256,
        "--lock-sha256",
        cfg.lock_sha256,
        "--shim-sha256",
        cfg.shim_sha256,
        "--lock-receipt-path",
        str(cfg.lock_receipt_path),
        "--repo-root",
        str(cfg.repo_root),
        "--shim-source-root",
        str(cfg.shim_source_root),
        "--gcs-bucket-name",
        str(cfg.gcs_bucket_name),
        "--colab-bin",
        str(colab_bin),
        "--grant-file",
        str(grant_path),
        "--stage-items-manifest",
        str(manifest_path),
        "--session-name",
        session_name,
    ]
    for sib in sibling_roots:
        argv.extend(["--sibling-runs-root", str(sib)])
    return argv


class TestStageCuCapsCard915:
    def test_december_caps_updated_and_monthly_caps_unchanged(self) -> None:
        assert STAGE_CU_CAPS["shadow_b"] == 150.0
        assert STAGE_CU_CAPS["rerun_reserve"] == 97.0
        dec_sum = sum(STAGE_CU_CAPS[s] for s in DECEMBER_VALIDATION_STAGES)
        assert dec_sum == DECEMBER_TOTAL_CU_CAP == 400.0

        assert STAGE_CU_CAPS["monthly_staging_probe"] == 15.0
        assert STAGE_CU_CAPS["monthly_oof"] == 600.0
        assert STAGE_CU_CAPS["monthly_full_fit"] == 200.0
        assert STAGE_CU_CAPS["monthly_reserve"] == 35.0
        monthly_sum = sum(STAGE_CU_CAPS[s] for s in MONTHLY_PRODUCTION_STAGES)
        assert monthly_sum <= MONTHLY_TOTAL_CU_CAP == 1200.0

        assert resolve_stage_cu_cap("shadow_b") == 150.0
        assert resolve_stage_cu_cap("shadow_b", override_cap=150.0) == 150.0
        with pytest.raises(ValueError, match="stage_cu_cap_override_exceeds_spec_cap"):
            resolve_stage_cu_cap("shadow_b", override_cap=150.1)

        assert resolve_stage_cu_cap("rerun_reserve") == 97.0
        assert resolve_stage_cu_cap("rerun_reserve", override_cap=97.0) == 97.0
        with pytest.raises(ValueError, match="stage_cu_cap_override_exceeds_spec_cap"):
            resolve_stage_cu_cap("rerun_reserve", override_cap=98.0)


class TestCombinedStageAndMonthlyBudgetCard915:
    def test_run1_80_cu_run2_stops_mid_run_at_70_cu_hitting_150_combined(self, tmp_path: Path) -> None:
        """Run 1 spent 80 CU -> Run 2 stops cleanly at 70 CU (150 combined), books ONLY 70 in self state."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-shadow-b-gb3"
        sib_root = tmp_path / "runs_run1"
        _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=80.0,
            monthly_cu={"2026-12": 80.0},
        )

        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "run2_ctx",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())

        # Poll 1: 40 CU burned (80 + 40 = 120 < 150 -> continues).
        # Poll 2: 70 CU burned (80 + 70 = 150 >= 150 -> MUST stop_cu_cap!).
        transport = FakeColabTransport(
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),  # pre-create baseline
                ColabUsageSnapshot(remaining_cu=2460.0, active_assignments=1),  # poll 1 -> +40 CU (120 combined)
                ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=1),  # poll 2 -> +70 CU (150 combined!)
                ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=0),  # teardown query
            ],
            status_seq=[
                {"state": "running", "completed_tasks": ["w0"], "outbox_files": []},
                {"state": "running", "completed_tasks": ["w0", "w1"], "outbox_files": []},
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
        res = runner.run(
            auth_grant=_make_grant(cfg, "grant-run2-mid"),
            stage_items=stage_items,
            session_name="sv-shadow-b-run2",
        )
        assert res.status == "stopped_cu_cap"
        assert res.session_stopped is True
        assert res.sessions_verified_empty is True
        assert len(transport.new_calls) == 1
        assert len(transport.stop_calls) == 1
        assert res.cu_summary["exceeded"] is True
        assert res.cu_summary["stage_cu_cap"] == 150.0
        assert res.cu_summary["sibling_prior_cu"] == pytest.approx(80.0, abs=1e-4)
        assert res.cu_summary["total_effective_cu"] == pytest.approx(70.0, abs=1e-4)
        assert res.cu_summary["combined_effective_cu"] == pytest.approx(150.0, abs=1e-4)
        assert any(a.code == "cu_cap_exceeded" for a in res.alerts)

        # Self session_state.json MUST record ONLY Run 2's own 70 CU (never double-counting Run 1's 80 CU!).
        run2_state = json.loads((cfg.run_dir / "session_state.json").read_text(encoding="utf-8"))
        assert run2_state["cumulative_cu"] == pytest.approx(70.0, abs=1e-4)
        assert run2_state["monthly_cu"]["2026-12"] == pytest.approx(70.0, abs=1e-4)

        # Total across Run 2 + sibling Run 1 is exactly 150.0 CU (no double-count).
        dec_total, _ = compute_monthly_cu_usage(
            cfg.runs_root,
            year_month="2026-12",
            sibling_runs_roots=(sib_root,),
        )
        assert dec_total == pytest.approx(150.0, abs=1e-4)

    def test_run1_80_cu_run2_wall_clock_stops_at_70_cu_and_reconnect_preserves_sibling_prior(
        self, tmp_path: Path
    ) -> None:
        """Wall-clock meter and reconnect() both enforce `sibling_prior_cu + session_cu >= 150`."""
        meter = DualCuMeter(stage_cu_cap=150.0, cumulative_prior_cu=0.0, sibling_prior_cu=80.0)
        # 25.0h * 2.73 = 68.25 CU -> combined 148.25 < 150 -> not exceeded.
        chk_ok = meter.evaluate(wall_s=25.0 * 3600.0)
        assert chk_ok.exceeded is False
        assert chk_ok.combined_effective_cu == pytest.approx(148.25, abs=1e-3)
        # 25.7h * 2.73 = 70.161 CU -> combined 150.161 >= 150 -> exceeded!
        chk_hit = meter.evaluate(wall_s=25.7 * 3600.0)
        assert chk_hit.exceeded is True
        assert chk_hit.total_effective_cu == pytest.approx(70.161, abs=1e-3)
        assert chk_hit.combined_effective_cu == pytest.approx(150.161, abs=1e-3)

        # Verify reconnect() also enforces combined 150 cap using sibling_prior_cu.
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-shadow-b-rec"
        sib_root = tmp_path / "runs_sib_rec"
        _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=80.0,
            monthly_cu={"2026-12": 80.0},
        )
        cfg_base, _ = _make_config_and_inputs(
            tmp_path / "rec_ctx",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 8, 0, tzinfo=timezone.utc).timestamp())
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
                    "cumulative_cu": 20.0,
                    "monthly_cu": {"2026-12": 20.0},
                    "active_session": {
                        "session_name": "sv-rec-1",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": "2026-12-23T06:00:00+00:00",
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
            list_sessions_seq=[["sv-rec-1"], []],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=1),  # +70 CU -> 80+70=150!
                ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        transport.active_sessions.append("sv-rec-1")
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        res = runner.reconnect(code_tar_sha256=code_tar.tar_sha256)
        assert res.status == "stopped_cu_cap"
        assert res.cu_summary["combined_effective_cu"] == pytest.approx(150.0, abs=1e-4)
        assert res.cu_summary["total_effective_cu"] == pytest.approx(70.0, abs=1e-4)
        assert transport.new_calls == []

    def test_run1_150_cu_refuses_run2_before_colab_new(self, tmp_path: Path) -> None:
        """Run 1 spent 150 CU -> Run 2 MUST be refused BEFORE `colab new` (0 calls)."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-shadow-b-exhausted"
        sib_root = tmp_path / "runs_run1_150"
        _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=150.0,
            monthly_cu={"2026-12": 150.0},
        )

        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "run2_150",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="stage_cu_cap_already_exhausted"):
            runner.run(
                auth_grant=_make_grant(cfg, "grant-run2-blocked"),
                stage_items=stage_items,
                session_name="sv-never-created",
            )
        assert transport.new_calls == []

        # Also verify through CLI + fake executable `colab` binary -> rc != 0 and 0 `colab new` calls.
        fake_colab, call_log = _make_fake_colab_cli(tmp_path)
        grant_path, manifest_path = _write_cli_run_files(tmp_path, cfg, stage_items, grant_id="grant-cli-150")
        rc = cli_main(
            _build_cli_run_argv(
                cfg,
                colab_bin=fake_colab,
                grant_path=grant_path,
                manifest_path=manifest_path,
                sibling_roots=[sib_root],
            ),
            now_fn=clock.now_utc,
        )
        assert rc != 0
        calls = _read_fake_colab_calls(call_log)
        assert not any(c and c[0] == "new" for c in calls)

    def test_monthly_cap_sibling_260_cu_plus_150_refused_before_colab_new(self, tmp_path: Path) -> None:
        """Monthly cap: sibling `runs_root` spent 260 CU, current `shadow_b` needs 150 -> 410 > 400 -> REFUSED."""
        repo, sha = _make_mini_git_repo(tmp_path)
        sib_root = tmp_path / "runs_sib_260"
        _seed_sibling_run(
            sib_root,
            run_key="r33-202612-shadow-a",
            stage="shadow_a",
            cumulative_cu=260.0,
            monthly_cu={"2026-12": 260.0},
        )
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "run_b_260",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key="r33-202612-shadow-b-new",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        runner = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            runner.run(
                auth_grant=_make_grant(cfg, "grant-260-blocked"),
                stage_items=stage_items,
                session_name="sv-260-never",
            )
        assert transport.new_calls == []

        # Also verify via CLI + fake executable `colab` binary.
        fake_colab, call_log = _make_fake_colab_cli(tmp_path)
        grant_path, manifest_path = _write_cli_run_files(tmp_path, cfg, stage_items, grant_id="grant-cli-260")
        rc = cli_main(
            _build_cli_run_argv(
                cfg,
                colab_bin=fake_colab,
                grant_path=grant_path,
                manifest_path=manifest_path,
                sibling_roots=[sib_root],
            ),
            now_fn=clock.now_utc,
        )
        assert rc != 0
        calls = _read_fake_colab_calls(call_log)
        assert not any(c and c[0] == "new" for c in calls)

    def test_monthly_projection_does_not_double_count_sibling_same_stage_usage(self, tmp_path: Path) -> None:
        """Sibling has `shadow_a`=200 + `shadow_b`(same key)=80 -> remaining headroom is 70 -> 280+70=350 <= 400."""
        self_root = tmp_path / "runs_self"
        self_root.mkdir()
        sib_root = tmp_path / "runs_sib"
        _seed_sibling_run(
            sib_root,
            run_key="r33-202612-shadow-a",
            stage="shadow_a",
            cumulative_cu=200.0,
            monthly_cu={"2026-12": 200.0},
        )
        _seed_sibling_run(
            sib_root,
            run_key="r33-202612-shadow-b",
            stage="shadow_b",
            cumulative_cu=80.0,
            monthly_cu={"2026-12": 80.0},
        )
        summary = check_monthly_cu_budget(
            self_root,
            stage="shadow_b",
            stage_cu_cap=150.0,
            year_month="2026-12",
            current_run_key="r33-202612-shadow-b",
            sibling_runs_roots=(sib_root,),
        )
        assert summary["other_runs_used_cu"] == pytest.approx(280.0)
        assert summary["sibling_same_stage_cu"] == pytest.approx(80.0)
        assert summary["remaining_stage_headroom_cu"] == pytest.approx(70.0)
        assert summary["projected_total_cu"] == pytest.approx(350.0)

        # Bump shadow_a to 260 -> 260 + 80 + 70 = 410 > 400 -> MUST reject!
        _seed_sibling_run(
            sib_root,
            run_key="r33-202612-shadow-a",
            stage="shadow_a",
            cumulative_cu=260.0,
            monthly_cu={"2026-12": 260.0},
        )
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            check_monthly_cu_budget(
                self_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key="r33-202612-shadow-b",
                sibling_runs_roots=(sib_root,),
            )

    def test_repeatable_multiple_sibling_runs_roots_summed_for_stage_and_monthly(self, tmp_path: Path) -> None:
        """Repeatable `--sibling-runs-root` accumulates across multiple sibling directories."""
        self_root = tmp_path / "runs_run3"
        self_root.mkdir()
        sib1 = tmp_path / "runs_run1"
        sib2 = tmp_path / "runs_run2"
        run_key = "r33-202612-shadow-b-multi"
        _seed_sibling_run(sib1, run_key=run_key, stage="shadow_b", cumulative_cu=50.0, monthly_cu={"2026-12": 50.0})
        _seed_sibling_run(sib2, run_key=run_key, stage="shadow_b", cumulative_cu=40.0, monthly_cu={"2026-12": 40.0})

        # CLI parser accepts repeatable --sibling-runs-root.
        parsed = build_arg_parser().parse_args(
            [
                "--runs-root",
                str(self_root),
                "--run-key",
                run_key,
                "--stage",
                "shadow_b",
                "--sibling-runs-root",
                str(sib1),
                "--sibling-runs-root",
                str(sib2),
                "--check-budget-only",
                "--year-month",
                "2026-12",
            ]
        )
        assert parsed.sibling_runs_roots == [sib1, sib2]

        summary = check_monthly_cu_budget(
            self_root,
            stage="shadow_b",
            stage_cu_cap=150.0,
            year_month="2026-12",
            current_run_key=run_key,
            sibling_runs_roots=parsed.sibling_runs_roots,
        )
        assert summary["sibling_same_stage_cu"] == pytest.approx(90.0)
        assert summary["remaining_stage_headroom_cu"] == pytest.approx(60.0)
        assert summary["projected_total_cu"] == pytest.approx(150.0)

        # Monthly cap across two siblings: 160 + 100 = 260, new shadow_b needs 150 -> 410 > 400 -> reject.
        sib_m1 = tmp_path / "runs_m1"
        sib_m2 = tmp_path / "runs_m2"
        _seed_sibling_run(sib_m1, run_key="r33-a", stage="shadow_a", cumulative_cu=160.0, monthly_cu={"2026-12": 160.0})
        _seed_sibling_run(sib_m2, run_key="r33-b", stage="rerun_reserve", cumulative_cu=100.0, monthly_cu={"2026-12": 100.0})
        with pytest.raises(MonthlyCuBudgetExceededError, match="monthly_cu_budget_exceeded"):
            check_monthly_cu_budget(
                self_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key="r33-c",
                sibling_runs_roots=(sib_m1, sib_m2),
            )

    def test_exclude_run_key_excludes_only_self_never_sibling(self, tmp_path: Path) -> None:
        """`exclude_run_key` excludes self's entry ONLY; sibling entry with identical `run_key` stays counted."""
        self_root = tmp_path / "runs_self"
        sib_root = tmp_path / "runs_sib"
        shared_key = "r33-202612-same-key"
        _seed_sibling_run(self_root, run_key=shared_key, stage="shadow_b", cumulative_cu=25.0, monthly_cu={"2026-12": 25.0})
        _seed_sibling_run(sib_root, run_key=shared_key, stage="shadow_b", cumulative_cu=80.0, monthly_cu={"2026-12": 80.0})

        used, entries = compute_monthly_cu_usage(
            self_root,
            year_month="2026-12",
            exclude_run_key=shared_key,
            sibling_runs_roots=(sib_root,),
        )
        assert used == pytest.approx(80.0)
        assert len(entries) == 1
        assert entries[0]["run_key"] == shared_key
        assert entries[0]["is_sibling"] is True


class TestFailClosedSiblingValidationBeforeColabNew:
    """Card #915 point 3: each invalid sibling case has a dedicated test asserting 0 `colab new` calls (fake CLI)."""

    def test_fail_closed_nonexistent_sibling_dir_never_calls_colab_new(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        missing_dir = tmp_path / "does_not_exist_runs_root"
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "ctx_missing",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key="r33-missing-sib",
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (missing_dir,)})
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha)
        runner = R33ColabRunner(cfg, transport)
        with pytest.raises(SiblingRunsRootError, match="sibling_runs_root_missing"):
            runner.run(
                auth_grant=_make_grant(cfg, "grant-missing-1"),
                stage_items=stage_items,
                session_name="sv-missing-never",
            )
        assert transport.new_calls == []

        # Subprocess fake executable `colab` CLI check.
        fake_colab, call_log = _make_fake_colab_cli(tmp_path)
        grant_path, manifest_path = _write_cli_run_files(tmp_path, cfg, stage_items, grant_id="grant-cli-missing")
        rc = cli_main(
            _build_cli_run_argv(
                cfg,
                colab_bin=fake_colab,
                grant_path=grant_path,
                manifest_path=manifest_path,
                sibling_roots=[missing_dir],
            )
        )
        assert rc != 0
        assert not any(c and c[0] == "new" for c in _read_fake_colab_calls(call_log))

        # Regular file instead of directory also rejected.
        not_a_dir = tmp_path / "not_a_dir.txt"
        not_a_dir.write_text("hi", encoding="utf-8")
        with pytest.raises(SiblingRunsRootError, match="sibling_runs_root_missing"):
            check_monthly_cu_budget(
                cfg.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=cfg.run_key,
                sibling_runs_roots=(not_a_dir,),
            )

    def test_fail_closed_same_dir_as_self_and_symlink_never_calls_colab_new(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "ctx_same",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key="r33-same-sib",
        )
        cfg_base.runs_root.mkdir(parents=True, exist_ok=True)
        _seed_sibling_run(
            cfg_base.runs_root,
            run_key="r33-other",
            stage="shadow_a",
            cumulative_cu=10.0,
            monthly_cu={"2026-12": 10.0},
        )
        symlink_to_self = tmp_path / "symlink_to_self_runs"
        symlink_to_self.symlink_to(cfg_base.runs_root, target_is_directory=True)

        fake_colab, call_log = _make_fake_colab_cli(tmp_path)

        # Case A: direct identical path.
        cfg_same = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (cfg_base.runs_root,)})
        transport_a = FakeColabTransport(default_shim_sha256=cfg_same.shim_sha256, default_producer_sha=sha)
        with pytest.raises(SiblingRunsRootError, match="sibling_runs_root_same_as_self"):
            R33ColabRunner(cfg_same, transport_a).run(
                auth_grant=_make_grant(cfg_same, "grant-same-a"),
                stage_items=stage_items,
                session_name="sv-same-a",
            )
        assert transport_a.new_calls == []

        grant_a, manifest_a = _write_cli_run_files(tmp_path, cfg_same, stage_items, grant_id="grant-cli-same-a")
        rc_a = cli_main(
            _build_cli_run_argv(
                cfg_same,
                colab_bin=fake_colab,
                grant_path=grant_a,
                manifest_path=manifest_a,
                sibling_roots=[cfg_base.runs_root],
            )
        )
        assert rc_a != 0

        # Case B: symlink resolving to self runs_root.
        cfg_sym = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (symlink_to_self,)})
        transport_b = FakeColabTransport(default_shim_sha256=cfg_sym.shim_sha256, default_producer_sha=sha)
        with pytest.raises(SiblingRunsRootError, match="sibling_runs_root_same_as_self"):
            R33ColabRunner(cfg_sym, transport_b).run(
                auth_grant=_make_grant(cfg_sym, "grant-same-b"),
                stage_items=stage_items,
                session_name="sv-same-b",
            )
        assert transport_b.new_calls == []

        grant_b, manifest_b = _write_cli_run_files(tmp_path, cfg_sym, stage_items, grant_id="grant-cli-same-b")
        rc_b = cli_main(
            _build_cli_run_argv(
                cfg_sym,
                colab_bin=fake_colab,
                grant_path=grant_b,
                manifest_path=manifest_b,
                sibling_roots=[symlink_to_self],
            )
        )
        assert rc_b != 0
        assert not any(c and c[0] == "new" for c in _read_fake_colab_calls(call_log))

        # Case C: duplicate sibling root (direct + symlink to same sibling) also rejected fail-closed.
        sib_real = tmp_path / "real_sib"
        _seed_sibling_run(sib_real, run_key="r33-s1", stage="shadow_b", cumulative_cu=10.0, monthly_cu={"2026-12": 10.0})
        sib_dup_sym = tmp_path / "dup_sib_sym"
        sib_dup_sym.symlink_to(sib_real, target_is_directory=True)
        with pytest.raises(SiblingRunsRootError, match="sibling_runs_root_duplicate"):
            check_monthly_cu_budget(
                cfg_base.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=cfg_base.run_key,
                sibling_runs_roots=(sib_real, sib_dup_sym),
            )

    def test_fail_closed_unreadable_corrupt_or_missing_session_state_never_calls_colab_new(
        self, tmp_path: Path
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "ctx_corrupt",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key="r33-corrupt-sib",
        )
        fake_colab, call_log = _make_fake_colab_cli(tmp_path)

        # Subcase 1: corrupt JSON in sibling session_state.json.
        sib_corrupt = tmp_path / "sib_corrupt"
        corrupt_run_dir = sib_corrupt / "r33-corrupt-sib"
        corrupt_run_dir.mkdir(parents=True)
        (corrupt_run_dir / "session_state.json").write_text("{truncated-json", encoding="utf-8")

        cfg_corrupt = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_corrupt,)})
        transport1 = FakeColabTransport(default_shim_sha256=cfg_corrupt.shim_sha256, default_producer_sha=sha)
        with pytest.raises(SiblingRunsRootError, match="sibling_session_state_unreadable"):
            R33ColabRunner(cfg_corrupt, transport1).run(
                auth_grant=_make_grant(cfg_corrupt, "grant-corrupt-1"),
                stage_items=stage_items,
                session_name="sv-corrupt-1",
            )
        assert transport1.new_calls == []

        grant1, manifest1 = _write_cli_run_files(tmp_path, cfg_corrupt, stage_items, grant_id="grant-cli-corrupt")
        rc1 = cli_main(
            _build_cli_run_argv(
                cfg_corrupt,
                colab_bin=fake_colab,
                grant_path=grant1,
                manifest_path=manifest1,
                sibling_roots=[sib_corrupt],
            )
        )
        assert rc1 != 0

        # Subcase 2: unreadable permissions (chmod 0o000) on session_state.json (when non-root).
        if os.geteuid() != 0:
            sib_unreadable = tmp_path / "sib_unreadable"
            _seed_sibling_run(sib_unreadable, run_key="r33-corrupt-sib", stage="shadow_b", cumulative_cu=40.0)
            state_path = sib_unreadable / "r33-corrupt-sib" / "session_state.json"
            state_path.chmod(0)
            try:
                cfg_unreadable = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_unreadable,)})
                transport2 = FakeColabTransport(
                    default_shim_sha256=cfg_unreadable.shim_sha256, default_producer_sha=sha
                )
                with pytest.raises(SiblingRunsRootError, match="sibling_session_state_unreadable"):
                    R33ColabRunner(cfg_unreadable, transport2).run(
                        auth_grant=_make_grant(cfg_unreadable, "grant-unreadable-1"),
                        stage_items=stage_items,
                        session_name="sv-unreadable-1",
                    )
                assert transport2.new_calls == []
            finally:
                state_path.chmod(stat.S_IRUSR | stat.S_IWUSR)

        # Subcase 3: missing session_state.json inside child run dir.
        sib_missing_state = tmp_path / "sib_missing_state"
        (sib_missing_state / "r33-corrupt-sib").mkdir(parents=True)
        (sib_missing_state / "r33-corrupt-sib" / "run.json").write_text(
            json.dumps({"stage": "shadow_b"}), encoding="utf-8"
        )
        with pytest.raises(SiblingRunsRootError, match="sibling_session_state_missing"):
            check_monthly_cu_budget(
                cfg_base.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=cfg_base.run_key,
                sibling_runs_roots=(sib_missing_state,),
            )

        # Subcase 4: empty sibling runs_root directory (0 subdirs) is allowed as 0.0 CU
        # (Card #1042 CR r2 必修 1 / SA Ruling #2: preflight and runner share identical scan rules),
        # while an unrecognized/booted subdir without session_state.json still fails closed!
        sib_empty = tmp_path / "sib_empty"
        sib_empty.mkdir()
        empty_budget = check_monthly_cu_budget(
            cfg_base.runs_root,
            stage="shadow_b",
            stage_cu_cap=150.0,
            year_month="2026-12",
            current_run_key=cfg_base.run_key,
            sibling_runs_roots=(sib_empty,),
        )
        assert empty_budget["sibling_month_used_cu"] == 0.0

        sib_unrecognized_dir = tmp_path / "sib_unrecognized_dir"
        (sib_unrecognized_dir / "r33-stray-dir").mkdir(parents=True)
        with pytest.raises(SiblingRunsRootError, match="sibling_session_state_missing"):
            check_monthly_cu_budget(
                cfg_base.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=cfg_base.run_key,
                sibling_runs_roots=(sib_unrecognized_dir,),
            )

        # Subcase 5: accidentally passing `<runs_root>/<run_key>` directly instead of `<runs_root>`.
        sib_run_dir_direct = tmp_path / "sib_direct_run_dir"
        run_dir_path = _seed_sibling_run(
            sib_run_dir_direct, run_key="r33-corrupt-sib", stage="shadow_b", cumulative_cu=80.0
        )
        with pytest.raises(SiblingRunsRootError, match="sibling_runs_root_is_run_dir_not_root"):
            check_monthly_cu_budget(
                cfg_base.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=cfg_base.run_key,
                sibling_runs_roots=(run_dir_path,),
            )

        # Subcase 6: non-object JSON & invalid negative/bool CU values.
        sib_bad_type = tmp_path / "sib_bad_type"
        (sib_bad_type / "r33-corrupt-sib").mkdir(parents=True)
        (sib_bad_type / "r33-corrupt-sib" / "session_state.json").write_text("[]", encoding="utf-8")
        with pytest.raises(SiblingRunsRootError, match="sibling_session_state_not_object"):
            check_monthly_cu_budget(
                cfg_base.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=cfg_base.run_key,
                sibling_runs_roots=(sib_bad_type,),
            )

        sib_neg = tmp_path / "sib_neg"
        _seed_sibling_run(sib_neg, run_key="r33-corrupt-sib", stage="shadow_b", cumulative_cu=-5.0)
        with pytest.raises(SiblingRunsRootError, match="sibling_session_state_invalid_cumulative_cu"):
            check_monthly_cu_budget(
                cfg_base.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=cfg_base.run_key,
                sibling_runs_roots=(sib_neg,),
            )

        assert not any(c and c[0] == "new" for c in _read_fake_colab_calls(call_log))


class TestNoSiblingRegressionAndCli:
    def test_no_sibling_runs_root_preserves_default_and_monthly_formal_behavior(self, tmp_path: Path) -> None:
        """Without `--sibling-runs-root`, default behavior and monthly formal caps (250/150/50) are unchanged."""
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg, stage_items = _make_config_and_inputs(
            tmp_path / "monthly_ctx",
            repo=repo,
            producer_sha=sha,
            stage="monthly_oof",
            run_key="r33-202701-oof",
        )
        assert cfg.sibling_runs_roots == ()
        assert cfg.stage_cu_cap == 600.0

        # Sibling directory on disk is NOT consulted unless explicitly passed via --sibling-runs-root.
        unrelated_root = tmp_path / "unrelated_runs"
        _seed_sibling_run(
            unrelated_root,
            run_key="r33-202701-oof",
            stage="monthly_oof",
            cumulative_cu=200.0,
            monthly_cu={"2027-01": 200.0},
        )
        clock = FakeClock(start_epoch=datetime(2027, 1, 5, 2, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        ).run(
            auth_grant=_make_grant(cfg, "grant-monthly-ok"),
            stage_items=stage_items,
            session_name="sv-monthly-ok",
        )
        assert res.status == "completed"
        assert res.cu_summary["sibling_prior_cu"] == 0.0
        assert res.cu_summary["total_effective_cu"] == pytest.approx(10.0, abs=1e-4)
        assert res.cu_summary["combined_effective_cu"] == pytest.approx(10.0, abs=1e-4)

    def test_cli_check_budget_only_passes_and_rejects_cleanly(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        self_root = tmp_path / "runs_self"
        self_root.mkdir()
        sib_root = tmp_path / "runs_sib"
        _seed_sibling_run(
            sib_root,
            run_key="r33-202612-shadow-b",
            stage="shadow_b",
            cumulative_cu=80.0,
            monthly_cu={"2026-12": 80.0},
        )

        rc_ok = cli_main(
            [
                "--runs-root",
                str(self_root),
                "--sibling-runs-root",
                str(sib_root),
                "--run-key",
                "r33-202612-shadow-b",
                "--stage",
                "shadow_b",
                "--check-budget-only",
                "--year-month",
                "2026-12",
            ]
        )
        assert rc_ok == 0
        out_doc = json.loads(capsys.readouterr().out)
        assert out_doc["ok"] is True
        assert out_doc["budget"]["sibling_same_stage_cu"] == pytest.approx(80.0)
        assert out_doc["budget"]["remaining_stage_headroom_cu"] == pytest.approx(70.0)

        # RunnerConfig rejects bare string for sibling_runs_roots.
        repo, sha = _make_mini_git_repo(tmp_path / "r")
        cfg_base, _ = _make_config_and_inputs(tmp_path / "c", repo=repo, producer_sha=sha)
        with pytest.raises(ValueError, match="sibling_runs_roots_must_be_sequence"):
            RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": str(sib_root)})

        # runner_config_from_args wires repeatable --sibling-runs-root into tuple[Path, ...].
        args = build_arg_parser().parse_args(
            [
                "--runs-root",
                str(cfg_base.runs_root),
                "--sibling-runs-root",
                str(sib_root),
                "--run-key",
                cfg_base.run_key,
                "--cohort-id",
                cfg_base.cohort_id,
                "--stage",
                "shadow_b",
                "--producer-source-sha",
                cfg_base.producer_source_sha,
                "--request-sha256",
                cfg_base.request_sha256,
                "--lock-sha256",
                cfg_base.lock_sha256,
                "--shim-sha256",
                cfg_base.shim_sha256,
                "--lock-receipt-path",
                str(cfg_base.lock_receipt_path),
                "--repo-root",
                str(cfg_base.repo_root),
            ]
        )
        built_cfg = runner_config_from_args(args)
        assert built_cfg.sibling_runs_roots == (sib_root,)


class TestCrR1F1SiblingOpenSessionLockAndReconnectFallback:
    """CR r1 F1: active_session, pending_session, held sibling flock, mid-run lock hold, and reconnect fallback."""

    def test_sibling_active_session_refuses_before_colab_new(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-shadow-b-open-active"
        sib_root = tmp_path / "runs_sib_active"
        run_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=0.0,
            monthly_cu={"2026-12": 0.0},
        )
        state_path = run_dir / "session_state.json"
        doc = json.loads(state_path.read_text(encoding="utf-8"))
        doc["active_session"] = {
            "session_name": "sv-run1-live",
            "started_at_iso": "2026-12-22T06:00:00+00:00",
        }
        state_path.write_text(json.dumps(doc), encoding="utf-8")

        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "run2_active_ctx",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        with pytest.raises(SiblingRunsRootError, match="sibling_session_open.*active_session_present.*reconcile"):
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(
                auth_grant=_make_grant(cfg, "grant-f1-active"),
                stage_items=stage_items,
                session_name="sv-never-active",
            )
        assert transport.new_calls == []

        # Fake executable `colab` CLI + --check-budget-only both refuse with 0 `colab new` calls.
        fake_colab, call_log = _make_fake_colab_cli(tmp_path)
        grant_path, manifest_path = _write_cli_run_files(tmp_path, cfg, stage_items, grant_id="grant-cli-f1-active")
        rc_run = cli_main(
            _build_cli_run_argv(
                cfg, colab_bin=fake_colab, grant_path=grant_path, manifest_path=manifest_path, sibling_roots=[sib_root]
            ),
            now_fn=clock.now_utc,
        )
        assert rc_run != 0
        rc_chk = cli_main(
            [
                "--runs-root",
                str(cfg.runs_root),
                "--sibling-runs-root",
                str(sib_root),
                "--run-key",
                run_key,
                "--stage",
                "shadow_b",
                "--check-budget-only",
                "--year-month",
                "2026-12",
            ]
        )
        assert rc_chk != 0
        assert not any(c and c[0] == "new" for c in _read_fake_colab_calls(call_log))

    def test_sibling_pending_session_refuses_before_colab_new(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-shadow-b-open-pending"
        sib_root = tmp_path / "runs_sib_pending"
        run_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=0.0,
            monthly_cu={"2026-12": 0.0},
        )
        state_path = run_dir / "session_state.json"
        doc = json.loads(state_path.read_text(encoding="utf-8"))
        doc["pending_session"] = {
            "session_name": "sv-run1-l4-wait",
            "attempt": 3,
            "started_at_iso": "2026-12-23T04:00:00+00:00",
        }
        state_path.write_text(json.dumps(doc), encoding="utf-8")

        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "run2_pending_ctx",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        with pytest.raises(
            SiblingRunsRootError,
            match="sibling_session_open.*pending_session_present.*confirm_no_vm_running_then_clear_pending_session_to_null_and_keep_dir",
        ) as exc_info:
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(
                auth_grant=_make_grant(cfg, "grant-f1-pending"),
                stage_items=stage_items,
                session_name="sv-never-pending",
            )
        msg = str(exc_info.value)
        assert "reconnect" not in msg.lower()
        assert "archive" not in msg.lower()
        assert "pending_session 清成 null" in msg
        assert "目錄留在原地" in msg
        assert transport.new_calls == []

        fake_colab, call_log = _make_fake_colab_cli(tmp_path)
        grant_path, manifest_path = _write_cli_run_files(tmp_path, cfg, stage_items, grant_id="grant-cli-f1-pending")
        rc = cli_main(
            _build_cli_run_argv(
                cfg, colab_bin=fake_colab, grant_path=grant_path, manifest_path=manifest_path, sibling_roots=[sib_root]
            ),
            now_fn=clock.now_utc,
        )
        assert rc != 0
        assert not any(c and c[0] == "new" for c in _read_fake_colab_calls(call_log))

    def test_sibling_flock_held_refuses_before_colab_new_and_run_holds_sibling_flock(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-shadow-b-lock"
        sib_root = tmp_path / "runs_sib_locked"
        _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=20.0,
            monthly_cu={"2026-12": 20.0},
        )
        sib_lock = sib_root / RUNNER_LOCK_FILENAME
        held_fd = os.open(str(sib_lock), os.O_CREAT | os.O_RDWR, 0o600)
        fcntl.flock(held_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            cfg_base, stage_items = _make_config_and_inputs(
                tmp_path / "run2_lock_ctx",
                repo=repo,
                producer_sha=sha,
                stage="shadow_b",
                run_key=run_key,
            )
            cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
            clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())
            transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
            with pytest.raises(SiblingRunsRootError, match="sibling_lock_held"):
                R33ColabRunner(
                    cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
                ).run(
                    auth_grant=_make_grant(cfg, "grant-f1-lock"),
                    stage_items=stage_items,
                    session_name="sv-never-locked",
                )
            assert transport.new_calls == []

            # --check-budget-only & CLI run also refuse while sibling lock is held.
            with pytest.raises(SiblingRunsRootError, match="sibling_lock_held"):
                check_monthly_cu_budget(
                    cfg.runs_root,
                    stage="shadow_b",
                    stage_cu_cap=150.0,
                    year_month="2026-12",
                    current_run_key=run_key,
                    sibling_runs_roots=(sib_root,),
                )

            fake_colab, call_log = _make_fake_colab_cli(tmp_path)
            grant_path, manifest_path = _write_cli_run_files(tmp_path, cfg, stage_items, grant_id="grant-cli-f1-lock")
            rc = cli_main(
                _build_cli_run_argv(
                    cfg,
                    colab_bin=fake_colab,
                    grant_path=grant_path,
                    manifest_path=manifest_path,
                    sibling_roots=[sib_root],
                ),
                now_fn=clock.now_utc,
            )
            assert rc != 0
            assert not any(c and c[0] == "new" for c in _read_fake_colab_calls(call_log))
        finally:
            fcntl.flock(held_fd, fcntl.LOCK_UN)
            os.close(held_fd)

        # Once sibling lock is released, run() acquires AND holds sibling lock throughout execution
        # (so sibling cannot restart mid-run), then releases it on exit.
        mid_run_lock_blocked: list[bool] = []

        class _LockCheckingTransport(FakeColabTransport):
            def query_usage(self) -> ColabUsageSnapshot:
                probe_fd = os.open(str(sib_lock), os.O_RDONLY)
                try:
                    try:
                        fcntl.flock(probe_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        fcntl.flock(probe_fd, fcntl.LOCK_UN)
                        mid_run_lock_blocked.append(False)
                    except BlockingIOError:
                        mid_run_lock_blocked.append(True)
                finally:
                    os.close(probe_fd)
                return super().query_usage()

        transport_ok = _LockCheckingTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["done"], "outbox_files": []}],
            usage_seq=[
                ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0),
                ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=1),
                ColabUsageSnapshot(remaining_cu=2490.0, active_assignments=0),
            ],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        res = R33ColabRunner(
            cfg, transport_ok, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        ).run(
            auth_grant=_make_grant(cfg, "grant-f1-lock-ok"),
            stage_items=stage_items,
            session_name="sv-lock-ok",
        )
        assert res.status == "completed"
        assert mid_run_lock_blocked and all(mid_run_lock_blocked)

        # After run() finishes, sibling lock MUST be released.
        post_fd = os.open(str(sib_lock), os.O_RDONLY)
        try:
            fcntl.flock(post_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(post_fd, fcntl.LOCK_UN)
        finally:
            os.close(post_fd)

    @pytest.mark.parametrize("fault_mode", ["corrupt_json", "deleted_dir", "open_session", "lock_held"])
    def test_reconnect_falls_back_to_recorded_sibling_prior_cu_and_stops_at_150(
        self, tmp_path: Path, fault_mode: str
    ) -> None:
        """CR r1 F1: reconnect() MUST NOT crash on bad/open/locked sibling; emits alert & stops VM at 150 combined."""
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = f"r33-202612-rec-{fault_mode}"
        sib_root = tmp_path / f"sib_{fault_mode}"
        sib_run_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=80.0,
            monthly_cu={"2026-12": 80.0},
        )
        cfg_base, _ = _make_config_and_inputs(
            tmp_path / f"rec_ctx_{fault_mode}",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        code_tar = build_producer_code_tar(repo, sha, cfg.stage_dir / "code.tar")
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 8, 0, tzinfo=timezone.utc).timestamp())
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
                    "cumulative_cu": 25.0,
                    "monthly_cu": {"2026-12": 25.0},
                    "active_session": {
                        "session_name": "sv-rec-fallback",
                        "remote_status_path": "/content/r33_colab/work/status.json",
                        "remote_outbox_dir": "/content/r33_colab/outbox",
                        "authorized_at": "2026-12-23T06:00:00+00:00",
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
        if fault_mode == "corrupt_json":
            (sib_run_dir / "session_state.json").write_text("{corrupt", encoding="utf-8")
        elif fault_mode == "deleted_dir":
            shutil.rmtree(sib_root)
        elif fault_mode == "open_session":
            s_doc = json.loads((sib_run_dir / "session_state.json").read_text(encoding="utf-8"))
            s_doc["active_session"] = {"session_name": "sv-sib-live"}
            (sib_run_dir / "session_state.json").write_text(json.dumps(s_doc), encoding="utf-8")
        elif fault_mode == "lock_held":
            held_fd = os.open(str(sib_root / RUNNER_LOCK_FILENAME), os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(held_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)

        try:
            transport = FakeColabTransport(
                list_sessions_seq=[["sv-rec-fallback"], []],
                usage_seq=[
                    ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=1),  # +70 CU -> 80+70=150 -> STOP!
                    ColabUsageSnapshot(remaining_cu=2430.0, active_assignments=0),
                ],
                default_shim_sha256=cfg.shim_sha256,
                default_producer_sha=sha,
                clock=clock,
            )
            transport.active_sessions.append("sv-rec-fallback")
            res = R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).reconnect(code_tar_sha256=code_tar.tar_sha256)
            assert res.status == "stopped_cu_cap"
            assert res.session_stopped is True
            assert len(transport.stop_calls) == 1
            assert transport.new_calls == []
            assert res.cu_summary["sibling_prior_cu"] == pytest.approx(80.0, abs=1e-4)
            assert res.cu_summary["total_effective_cu"] == pytest.approx(70.0, abs=1e-4)
            assert res.cu_summary["combined_effective_cu"] == pytest.approx(150.0, abs=1e-4)
            assert any(a.code == "sibling_reconnect_fallback" for a in res.alerts)
            assert any(a.code == "cu_cap_exceeded" for a in res.alerts)
        finally:
            if held_fd is not None:
                fcntl.flock(held_fd, fcntl.LOCK_UN)
                os.close(held_fd)


class TestCrR1F2StrictCumulativeCuAndRunKeyConsistency:
    """CR r1 F2: missing/null cumulative_cu and dir/session_state/run.json run_key mismatches MUST fail closed."""

    @pytest.mark.parametrize(
        ("case_name", "state_payload", "expected_err"),
        [
            ("empty_object", {}, "sibling_session_state_missing_run_key"),
            (
                "missing_cumulative_cu",
                {"run_key": "r33-202612-f2", "stage": "shadow_b"},
                "sibling_session_state_missing_cumulative_cu",
            ),
            (
                "null_cumulative_cu",
                {"run_key": "r33-202612-f2", "stage": "shadow_b", "cumulative_cu": None},
                "sibling_session_state_missing_cumulative_cu",
            ),
            (
                "state_run_key_mismatch",
                {"run_key": "r33-DIFFERENT-KEY", "stage": "shadow_b", "cumulative_cu": 80.0},
                "sibling_run_key_mismatch",
            ),
        ],
    )
    def test_f2_invalid_sibling_ledger_fields_refused_before_colab_new(
        self,
        tmp_path: Path,
        case_name: str,
        state_payload: dict[str, Any],
        expected_err: str,
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-f2"
        sib_root = tmp_path / f"sib_{case_name}"
        sib_run_dir = sib_root / run_key
        sib_run_dir.mkdir(parents=True)
        (sib_run_dir / "session_state.json").write_text(json.dumps(state_payload), encoding="utf-8")

        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / f"ctx_{case_name}",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
        with pytest.raises(SiblingRunsRootError, match=expected_err):
            R33ColabRunner(
                cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
            ).run(
                auth_grant=_make_grant(cfg, f"grant-f2-{case_name}"),
                stage_items=stage_items,
                session_name=f"sv-f2-{case_name}",
            )
        assert transport.new_calls == []

        fake_colab, call_log = _make_fake_colab_cli(tmp_path)
        grant_path, manifest_path = _write_cli_run_files(
            tmp_path, cfg, stage_items, grant_id=f"grant-cli-f2-{case_name}"
        )
        rc = cli_main(
            _build_cli_run_argv(
                cfg, colab_bin=fake_colab, grant_path=grant_path, manifest_path=manifest_path, sibling_roots=[sib_root]
            ),
            now_fn=clock.now_utc,
        )
        assert rc != 0
        assert not any(c and c[0] == "new" for c in _read_fake_colab_calls(call_log))

    def test_f2_run_json_run_key_mismatch_and_missing_run_key_refused(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        run_key = "r33-202612-f2-runjson"
        sib_root = tmp_path / "sib_runjson_mismatch"
        run_dir = _seed_sibling_run(
            sib_root,
            run_key=run_key,
            stage="shadow_b",
            cumulative_cu=80.0,
            monthly_cu={"2026-12": 80.0},
        )
        (run_dir / "run.json").write_text(
            json.dumps({"run_key": "r33-OTHER-KEY", "stage": "shadow_b", "created_at": "2026-12-23T02:00:00+00:00"}),
            encoding="utf-8",
        )
        cfg_base, stage_items = _make_config_and_inputs(
            tmp_path / "ctx_runjson",
            repo=repo,
            producer_sha=sha,
            stage="shadow_b",
            run_key=run_key,
        )
        cfg = RunnerConfig(**{**cfg_base.__dict__, "sibling_runs_roots": (sib_root,)})
        clock = FakeClock(start_epoch=datetime(2026, 12, 23, 6, 0, tzinfo=timezone.utc).timestamp())
        transport = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        with pytest.raises(SiblingRunsRootError, match="sibling_run_key_mismatch:dir=.*:run_json=r33-OTHER-KEY"):
            R33ColabRunner(
                cfg,
                transport,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                now_fn=clock.now_utc,
            ).run(
                auth_grant=_make_grant(cfg, "grant-f2-rj-1"),
                stage_items=stage_items,
                session_name="sv-f2-rj-1",
            )
        assert transport.new_calls == []

        # Missing run_key in run.json also rejected (via both runner with fake clock and check_monthly_cu_budget).
        (run_dir / "run.json").write_text(
            json.dumps({"stage": "shadow_b", "created_at": "2026-12-23T02:00:00+00:00"}),
            encoding="utf-8",
        )
        transport2 = FakeColabTransport(
            status_seq=[{"state": "completed", "completed_tasks": ["w0"], "outbox_files": []}],
            default_shim_sha256=cfg.shim_sha256,
            default_producer_sha=sha,
            clock=clock,
        )
        with pytest.raises(SiblingRunsRootError, match="sibling_run_json_missing_run_key"):
            R33ColabRunner(
                cfg,
                transport2,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                now_fn=clock.now_utc,
            ).run(
                auth_grant=_make_grant(cfg, "grant-f2-rj-2"),
                stage_items=stage_items,
                session_name="sv-f2-rj-2",
            )
        assert transport2.new_calls == []
        with pytest.raises(SiblingRunsRootError, match="sibling_run_json_missing_run_key"):
            check_monthly_cu_budget(
                cfg.runs_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key=run_key,
                sibling_runs_roots=(sib_root,),
            )


class TestCrR1SuggestionsS1ToS4:
    """CR r1 suggestions S1–S4: CLI pre-VM flags, redacted RunnerError/TransportError, strict self state, S4 hint."""

    def test_s1_cli_wires_venv_lock_env_sha_and_stage_list(self, tmp_path: Path) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        cfg_base, _ = _make_config_and_inputs(tmp_path / "s1", repo=repo, producer_sha=sha)
        lock_file = tmp_path / "modal_lock.txt"
        stage_list = tmp_path / "stage_list.json"
        env_sha = "b" * 64
        args = build_arg_parser().parse_args(
            [
                "--runs-root",
                str(cfg_base.runs_root),
                "--run-key",
                cfg_base.run_key,
                "--cohort-id",
                cfg_base.cohort_id,
                "--stage",
                "shadow_b",
                "--producer-source-sha",
                cfg_base.producer_source_sha,
                "--request-sha256",
                cfg_base.request_sha256,
                "--lock-sha256",
                cfg_base.lock_sha256,
                "--shim-sha256",
                cfg_base.shim_sha256,
                "--lock-receipt-path",
                str(cfg_base.lock_receipt_path),
                "--repo-root",
                str(cfg_base.repo_root),
                "--venv-lock-path",
                str(lock_file),
                "--env-sha256",
                env_sha,
                "--stage-list-path",
                str(stage_list),
            ]
        )
        built = runner_config_from_args(args)
        assert built.venv_lock_path == lock_file
        assert built.env_sha256 == env_sha
        assert built.stage_list_path == stage_list

    def test_s2_cli_redacts_runner_and_transport_errors(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        repo, sha = _make_mini_git_repo(tmp_path)
        secret_bucket = "ultra-secret-models-bucket-915"
        cfg, stage_items = _make_config_and_inputs(
            tmp_path / "s2",
            repo=repo,
            producer_sha=sha,
            gcs_bucket_name=secret_bucket,
        )
        fake_colab, _ = _make_fake_colab_cli(tmp_path)
        grant_path, manifest_path = _write_cli_run_files(tmp_path, cfg, stage_items, grant_id="grant-s2")

        def _boom_runner(*args: Any, **kwargs: Any) -> Any:
            raise RunnerError(f"boom accessing gs://{secret_bucket}/path")

        monkeypatch.setattr(R33ColabRunner, "run", _boom_runner)
        rc = cli_main(
            _build_cli_run_argv(
                cfg, colab_bin=fake_colab, grant_path=grant_path, manifest_path=manifest_path, sibling_roots=[]
            )
        )
        assert rc == 1
        err_text = capsys.readouterr().err
        err_doc = json.loads(err_text)
        assert err_doc["ok"] is False
        assert err_doc["error_type"] == "RunnerError"
        assert secret_bucket not in err_doc["error"]

        def _boom_transport(*args: Any, **kwargs: Any) -> Any:
            raise TransportError(f"transport fail {secret_bucket}")

        monkeypatch.setattr(R33ColabRunner, "run", _boom_transport)
        rc2 = cli_main(
            _build_cli_run_argv(
                cfg, colab_bin=fake_colab, grant_path=grant_path, manifest_path=manifest_path, sibling_roots=[]
            )
        )
        assert rc2 == 1
        err_doc2 = json.loads(capsys.readouterr().err)
        assert err_doc2["error_type"] == "TransportError"
        assert secret_bucket not in err_doc2["error"]

    def test_s3_check_budget_only_rejects_corrupt_or_non_object_self_state(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        self_root = tmp_path / "runs_self_bad"
        run_dir = self_root / "r33-self-bad"
        run_dir.mkdir(parents=True)
        (run_dir / "session_state.json").write_text("[]", encoding="utf-8")
        rc = cli_main(
            [
                "--runs-root",
                str(self_root),
                "--run-key",
                "r33-self-bad",
                "--stage",
                "shadow_b",
                "--check-budget-only",
                "--year-month",
                "2026-12",
            ]
        )
        assert rc == 1
        err_doc = json.loads(capsys.readouterr().err)
        assert err_doc["ok"] is False
        assert "self_session_state_not_object" in err_doc["error"]

    def test_s4_run_json_without_session_state_includes_actionable_hint(self, tmp_path: Path) -> None:
        self_root = tmp_path / "runs_self_s4"
        self_root.mkdir()
        sib_root = tmp_path / "runs_sib_s4"
        aborted = sib_root / "r33-aborted-preboot"
        aborted.mkdir(parents=True)
        (aborted / "run.json").write_text(json.dumps({"run_key": "r33-aborted-preboot", "stage": "shadow_b"}), encoding="utf-8")
        with pytest.raises(
            SiblingRunsRootError,
            match="run_json_present_without_session_state.*inspect_and_archive_or_remove_aborted_preboot_dir",
        ):
            check_monthly_cu_budget(
                self_root,
                stage="shadow_b",
                stage_cu_cap=150.0,
                year_month="2026-12",
                current_run_key="r33-current",
                sibling_runs_roots=(sib_root,),
            )
