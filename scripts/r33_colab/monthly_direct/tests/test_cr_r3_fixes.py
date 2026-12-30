"""CR r2 -> r3 regression & behavioral test suite for Card #1042 (`monthly_direct`).

Covers ALL CR r2 + SA Rulings 1–4 + Suggestions 1–6 requirements:
- 必修 1 + SA Ruling #2 + 建議 5: Single shared `validate_and_scan_sibling_runs_roots` used by BOTH
  `preflight` AND real `runner` (`validate_and_scan_sibling_runs_roots` / `R33ColabRunner.run()`),
  asserting IDENTICAL verdict & CU total across all 4 directory states (`empty`, `prepare_only`,
  `completed_oof + prepare_only`, `booted_missing_session_state`) + accurate per-entry `cu_used`.
- 必修 2 + SA Ruling #3 + CR r2 Missed Mutation Kill: Real `DetachedC3RunnerAdapter` (mocking ONLY
  process spawn & fake GCS):
  - Pre-grant staging retries transient GCS 503 and succeeds.
  - Persistent 503 AFTER `prepare` (exercising `start.py:609`) leaves 0 consumed grants, 0 heartbeats,
    0 boots, NO `poller_sessions/` dir, `has_prior_run == False`, and re-running with the EXACT SAME
    grant once GCS recovers SUCCEEDS! (Removing `start.py:609` kills this test!)
  - Empty `poller_sessions/<session>/` dir does NOT trigger `has_prior_run`.
- 必修 3 + SA Ruling #4: Never report "Start Failed" while Colab/worker is alive (all 4 cases):
  1. Slow supervisor (worker alive) -> `running_without_supervisor` (「在跑，沒有看守」), heartbeat NOT failed, Discord + `supervise` cmd.
  2. Supervisor crashes (`rc=1`) while worker alive -> `running_without_supervisor`, `status` ok=False & rc=1 & `supervise` cmd.
  3. Worker completes immediately & supervisor exits `rc=0` cleanly -> `start` succeeds!
  4. State `phase="failed"` while `worker_alive=True` & `supervisor_alive=False` -> `status` ok=False & rc=1 & `running_without_supervisor`!
- Suggestions 1–6:
  S1: `supervisor.run_loop` error handler preserves existing `monthly_direct_state.json` on read failure (NEVER overwrites with `{}`).
  S2: `supervise` with prepare-only / no active session exits cleanly immediately without holding lock or blocking `start`.
  S3: `start.py` final state write merges with concurrent supervisor updates instead of clobbering.
  S4: Ctrl-C (`KeyboardInterrupt` & `SIGINT`) after grant consumed (before worker -> `failed`; after worker -> `running_without_supervisor`).
  S5: Sibling breakdown per-entry `cu_used` matches exact CU and total CU.
  S6: Shadow `publish` missing `--equivalence-table` raises explicit `shadow_publish_missing_equivalence_table`.
"""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts.r33_colab.monthly_direct import config as md_config_mod
from scripts.r33_colab.monthly_direct.auth import GrantAlreadyConsumedError
from scripts.r33_colab.monthly_direct.cli import main as cli_main
from scripts.r33_colab.monthly_direct.config import MonthlyDirectConfig, MonthlyDirectError
from scripts.r33_colab.monthly_direct.heartbeat import MonthlyHeartbeatClient
from scripts.r33_colab.monthly_direct.preflight import load_and_verify_request, run_preflight
from scripts.r33_colab.monthly_direct.prepare import run_prepare
from scripts.r33_colab.monthly_direct.publish import PublishVerificationError, run_publish
from scripts.r33_colab.monthly_direct.start import _default_spawn_supervisor, run_start
from scripts.r33_colab.monthly_direct.state import (
    has_prior_run,
    is_supervisor_lock_held,
    monthly_state_path,
    read_monthly_state,
    run_dir_for,
    write_monthly_state,
)
from scripts.r33_colab.monthly_direct.supervisor import MonthlyDirectSupervisor, get_status
from scripts.r33_colab.monthly_direct.tests.test_monthly_direct import (
    FIXED_NOW,
    PRODUCER_SHA,
    RUNTIME_A100,
    FakeDetachedAdapter,
    FakeDiscord,
    FakeGcsBucket,
    FakeGcsStore,
    _make_base_env,
    _materialize_fake_vm_outputs,
    _ok_adc,
    _ok_colab,
    _ok_pkgs,
    _seed_oof_gcs_request,
    _write_auth_file,
)
from scripts.r33_colab.poller.c3_adapter import DetachedC3RunnerAdapter, atomic_write_json_0600
from scripts.r33_colab.poller.poller import ExternalRequest, RunnerSessionResult, RunnerStatus
from scripts.r33_colab.runner import (
    R33ColabRunner,
    RunnerConfig,
    SiblingRunsRootError,
    validate_and_scan_sibling_runs_roots,
)
from scripts.r33_colab.runner.tests.test_runner import (
    FakeClock,
    FakeColabTransport,
    _make_config_and_inputs,
    _make_grant,
    _make_mini_git_repo,
)
from scripts.r33_colab.verify_publish.tests.conftest import build_oof_outbox_fixture


@pytest.fixture(autouse=True)
def _isolate_r3_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
    prev_qp = os.environ.get("COLAB_PUBLIC_API_QUOTA_PROJECT")
    monkeypatch.setenv("PYTHON_KEYRING_BACKEND", "keyring.backends.null.Keyring")
    monkeypatch.delenv("COLAB_PUBLIC_API_QUOTA_PROJECT", raising=False)
    monkeypatch.setattr(md_config_mod, "DEFAULT_CONSUMED_GRANTS_DIR", tmp_path / "formal_consumed_grants")
    try:
        yield
    finally:
        if prev_qp is None:
            os.environ.pop("COLAB_PUBLIC_API_QUOTA_PROJECT", None)
        else:
            os.environ["COLAB_PUBLIC_API_QUOTA_PROJECT"] = prev_qp


# ---------------------------------------------------------------------------
# 必修 1 + SA Ruling #2 + 建議 5: Single Shared Sibling Scan (Preflight == Runner)
# ---------------------------------------------------------------------------


def test_r3_m1_shared_sibling_scan_exact_parity_across_4_states_and_breakdown_cu(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pass EXACT SAME 4 sibling states into BOTH preflight AND real runner, asserting identical verdict & CU."""
    env = _make_base_env(tmp_path / "md", no_shadow_runs=False, monkeypatch=monkeypatch)
    base_md_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-r3m1"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_r3m1",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, md_run_key = _seed_oof_gcs_request(bucket, fixture)

    # Real runner environment (0 real boots; FakeColabTransport).
    repo, sha = _make_mini_git_repo(tmp_path / "runner_repo")
    runner_cfg_base, stage_items = _make_config_and_inputs(
        tmp_path / "runner_ws",
        repo=repo,
        producer_sha=sha,
        run_key="rk-runner-r3m1",
        stage="monthly_oof",
    )

    # State 1: Empty sibling runs root (0 subdirs) -> PASS, 0.0 CU.
    sib_empty = env["outside"] / "sib_state1_empty"
    sib_empty.mkdir(parents=True, exist_ok=True, mode=0o700)

    # State 2: Prepare-only subdir (no session_state.json, no poller_sessions/, no boot record) -> PASS, 0.0 CU.
    sib_prep_only = env["outside"] / "sib_state2_prep_only"
    prep_child = sib_prep_only / "shadow_prep_rk"
    prep_child.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(prep_child / "prepare_status.json", {"stage": "prepared"})
    (prep_child / "stage").mkdir(parents=True, exist_ok=True, mode=0o700)

    # State 3: Completed OOF (42.5 CU) + prepare-only subdir (0.0 CU) -> PASS, 42.5 CU.
    sib_mixed = env["outside"] / "sib_state3_completed_plus_prep"
    prep_child3 = sib_mixed / "shadow_prep3_rk"
    prep_child3.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(prep_child3 / "prepare_status.json", {"stage": "prepared"})
    completed_child = sib_mixed / "shadow_oof_done_rk"
    completed_child.mkdir(parents=True, exist_ok=True, mode=0o700)
    (completed_child / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "shadow_oof_done_rk",
                "stage": "monthly_oof",
                "cumulative_cu": 42.5,
                "monthly_cu": {"2027-01": 42.5},
                "active_session": None,
                "pending_session": None,
                "unconfirmed_vm": None,
                "vm_verification_status": "confirmed",
            }
        ),
        encoding="utf-8",
    )

    # Also test booted-only sibling root (pure booted subdir without prepare_only) -> verifies 建議 5 fix!
    sib_booted_only = env["outside"] / "sib_state3b_booted_only"
    booted_only_child = sib_booted_only / "shadow_booted_only_rk"
    booted_only_child.mkdir(parents=True, exist_ok=True, mode=0o700)
    (booted_only_child / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "shadow_booted_only_rk",
                "stage": "monthly_oof",
                "cumulative_cu": 55.25,
                "monthly_cu": {"2027-01": 55.25},
                "active_session": None,
                "pending_session": None,
                "unconfirmed_vm": None,
                "vm_verification_status": "confirmed",
            }
        ),
        encoding="utf-8",
    )

    # State 4: Booted/started subdir missing session_state.json (has run.json OR poller_sessions/) -> FAIL CLOSED!
    sib_booted_missing = env["outside"] / "sib_state4_booted_missing"
    broken_boot = sib_booted_missing / "shadow_broken_boot_rk"
    broken_boot.mkdir(parents=True, exist_ok=True, mode=0o700)
    (broken_boot / "run.json").write_text(json.dumps({"run_key": "shadow_broken_boot_rk"}), encoding="utf-8")

    sib_poller_missing = env["outside"] / "sib_state4b_poller_missing"
    broken_poller = sib_poller_missing / "shadow_poller_only_rk"
    (broken_poller / "poller_sessions" / "sess1").mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(broken_poller / "prepare_status.json", {"stage": "prepared"})

    cases = [
        ("empty", sib_empty, True, 0.0),
        ("prepare_only", sib_prep_only, True, 0.0),
        ("completed_oof_plus_prepare_only", sib_mixed, True, 42.5),
        ("booted_only_suggestion5", sib_booted_only, True, 55.25),
        ("booted_missing_session_state", sib_booted_missing, False, None),
        ("poller_sessions_missing_session_state", sib_poller_missing, False, None),
    ]

    for label, sib_dir, expected_ok, expected_cu in cases:
        # 1. Run monthly_direct preflight
        md_cfg = MonthlyDirectConfig(
            **{**base_md_cfg.__dict__, "sibling_runs_roots": (sib_dir,), "no_shadow_runs": False}
        )
        rep = run_preflight(
            md_cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            target="formal",
            now_utc=FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )

        # 2. Run runner's validate_and_scan_sibling_runs_roots directly
        runner_scan_ok = True
        runner_scan_cu: float | None = None
        runner_scan_err: str | None = None
        try:
            scan = validate_and_scan_sibling_runs_roots(
                runner_cfg_base.runs_root,
                (sib_dir,),
                year_month="2027-01",
                stage="monthly_oof",
                current_run_key=runner_cfg_base.run_key,
                check_sibling_locks=True,
            )
            runner_scan_cu = float(scan.month_used_cu)
        except SiblingRunsRootError as exc:
            runner_scan_ok = False
            runner_scan_err = str(exc)

        # 3. Also run real R33ColabRunner.run() pre-VM sibling gate (Step 0b) + monthly CU budget gate (Step 4b)!
        case_boot_ledger = tmp_path / f"boot_ledger_{label}.jsonl"
        case_boot_ledger.write_text("", encoding="utf-8")
        os.chmod(case_boot_ledger, 0o600)
        r_cfg = RunnerConfig(
            **{
                **runner_cfg_base.__dict__,
                "runs_root": tmp_path / f"runner_run_{label}",
                "sibling_runs_roots": (sib_dir,),
                "boot_attempts_ledger": case_boot_ledger,
            }
        )
        clock = FakeClock(FIXED_NOW.timestamp())
        transport = FakeColabTransport(
            default_shim_sha256=r_cfg.shim_sha256,
            default_producer_sha=sha,
        )
        runner_exec = R33ColabRunner(
            r_cfg,
            transport,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            now_fn=clock.now_utc,
        )
        runner_run_passed_sibling_gate = True
        try:
            runner_exec.run(
                auth_grant=_make_grant(r_cfg, f"grant-r3m1-{label}"),
                stage_items=stage_items,
                session_name=f"sv-r3m1-{label}",
            )
        except SiblingRunsRootError:
            runner_run_passed_sibling_gate = False
            assert transport.new_calls == [], f"{label}: runner must NOT boot VM on sibling error"

        assert rep.ok is expected_ok, f"{label}: preflight ok={rep.ok}, errors={rep.errors}"
        assert runner_scan_ok is expected_ok, f"{label}: runner scan ok={runner_scan_ok}, err={runner_scan_err}"
        assert runner_run_passed_sibling_gate is expected_ok, (
            f"{label}: R33ColabRunner.run() sibling verdict diverged from preflight!"
        )

        if expected_ok:
            assert expected_cu is not None
            assert rep.cu_plan.jan_used_cu == expected_cu, f"{label}: preflight jan_used_cu mismatch"
            assert runner_scan_cu == expected_cu, f"{label}: runner scan CU mismatch"
            # 建議 5: Sum of per-entry `cu_used` in sibling_breakdown MUST equal exact sibling CU!
            breakdown_sum = round(sum(float(item["cu_used"]) for item in rep.cu_plan.sibling_breakdown), 6)
            assert breakdown_sum == expected_cu, (
                f"{label}: breakdown per-entry CU sum ({breakdown_sum}) != expected ({expected_cu}): "
                f"{rep.cu_plan.sibling_breakdown}"
            )
        else:
            assert any("sibling_session_state_missing" in e for e in rep.errors), f"{label}: {rep.errors}"
            assert runner_scan_err and "sibling_session_state_missing" in runner_scan_err


# ---------------------------------------------------------------------------
# 必修 2 + SA Ruling #3 + CR r2 Missed Mutation Kill (Real DetachedC3RunnerAdapter)
# ---------------------------------------------------------------------------


def test_r3_m2_pregrant_staging_retries_503_and_failure_preserves_grant_and_no_session_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Real DetachedC3RunnerAdapter (mocking ONLY popen & fake GCS):

    1. Staging 503 on attempt 1 -> retries and SUCCEEDS!
    2. After `prepare` already ran (so `need_prepare=False`), delete one staged file so `start.py:609`
       MUST re-download it before grant consumption. Make GCS raise 503 on all 3 attempts:
       -> 0 consumed grants, 0 heartbeats, 0 boots, NO `poller_sessions/` dir, `has_prior_run == False`!
       -> Re-running `start` with the EXACT SAME grant once GCS recovers SUCCEEDS!
       -> Re-running `start` with that same grant AFTER boot is rejected (`GrantAlreadyConsumedError`)!
       (Removing `start.py:609` IMMEDIATELY FAILS this test — kills the CR r2 missed mutation!)
    """
    # --- Part A: Transient 503 on attempt 1 -> retries and succeeds ---
    env_a = _make_base_env(tmp_path / "a", monkeypatch=monkeypatch)
    cfg_a: MonthlyDirectConfig = env_a["config"]
    bucket_a: FakeGcsBucket = env_a["bucket"]
    cohort_a = "active8-oof-r33-2027-01-03-r3m2a"
    fx_a = build_oof_outbox_fixture(
        tmp_path / "fx_m2a",
        cohort_id=cohort_a,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha_a, rk_a = _seed_oof_gcs_request(bucket_a, fx_a)

    # Run prepare first so `need_prepare=False` in start.py; then delete 1 staged input to force re-download at start.py:609!
    prep_a = run_prepare(
        cfg_a,
        gcs_store=FakeGcsStore(bucket_a),
        cohort_id=cohort_a,
        kind="oof",
        target="formal",
        now_fn=lambda: FIXED_NOW,
    )
    staged_files_a = list((prep_a.run_dir / "stage" / "inputs").rglob("*"))
    staged_regular_a = [p for p in staged_files_a if p.is_file()]
    assert staged_regular_a
    staged_regular_a[0].unlink()

    class FlakyOnceDownloadStore(FakeGcsStore):
        def __init__(self, b: FakeGcsBucket, fail_first_n: int) -> None:
            super().__init__(b)
            self.fail_first_n = fail_first_n
            self.download_attempts = 0

        def download_to_path(self, path: str, dest: Path) -> bool:
            self.download_attempts += 1
            if self.download_attempts <= self.fail_first_n:
                raise RuntimeError("503 Service Unavailable")
            return super().download_to_path(path, dest)

    store_a = FlakyOnceDownloadStore(bucket_a, fail_first_n=1)
    popen_calls_a: list[list[str]] = []

    def _fake_popen_a(cmd: list[str], **kwargs: Any) -> Any:
        popen_calls_a.append(list(cmd))

        class _Proc:
            pid = 61001

            def poll(self) -> None:
                return None

        return _Proc()

    auth_a = _write_auth_file(
        tmp_path / "auth_m2a.json",
        request_sha256=req_sha_a,
        run_key=rk_a,
        kind="oof",
        cohort_id=cohort_a,
        grant_id="grant-r3m2a-1111111111",
    )
    res_a = run_start(
        cfg_a,
        gcs_store=store_a,
        cohort_id=cohort_a,
        kind="oof",
        authorization_file=auth_a,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: DetachedC3RunnerAdapter(
            acfg,
            gcs_store=store_a,
            bucket_names=kw.get("bucket_names", ()),
            now_fn=lambda: FIXED_NOW,
            which_fn=lambda _b: "/usr/bin/colab",
            popen_fn=_fake_popen_a,
        ),
        supervisor_spawner=lambda *a, **kw: (61002, "s-a"),
        discord_notifier=FakeDiscord(),
    )
    assert res_a.ok
    assert store_a.download_attempts >= 2  # Retried attempt 1's 503 and succeeded on attempt 2!
    assert len(popen_calls_a) == 1

    # --- Part B: Persistent 503 AFTER prepare -> exercises start.py:609 directly! ---
    monkeypatch.setattr(md_config_mod, "DEFAULT_CONSUMED_GRANTS_DIR", tmp_path / "formal_consumed_grants_b")
    env_b = _make_base_env(tmp_path / "b", monkeypatch=monkeypatch)
    cfg_b: MonthlyDirectConfig = env_b["config"]
    bucket_b: FakeGcsBucket = env_b["bucket"]
    cohort_b = "active8-oof-r33-2027-01-03-r3m2b"
    fx_b = build_oof_outbox_fixture(
        tmp_path / "fx_m2b",
        cohort_id=cohort_b,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha_b, rk_b = _seed_oof_gcs_request(bucket_b, fx_b)

    # Step 1: Run `prepare` cleanly so `need_prepare` is False in `start.py`!
    prep_b = run_prepare(
        cfg_b,
        gcs_store=FakeGcsStore(bucket_b),
        cohort_id=cohort_b,
        kind="oof",
        target="formal",
        now_fn=lambda: FIXED_NOW,
    )
    # Remove one staged input so `adapter.materialize_stage_manifest` at `start.py:609` MUST download from GCS!
    staged_regular_b = [p for p in (prep_b.run_dir / "stage" / "inputs").rglob("*") if p.is_file()]
    assert staged_regular_b
    staged_regular_b[0].unlink()
    bucket_b.write_calls.clear()

    class AlwaysFailThenRecoverStore(FakeGcsStore):
        def __init__(self, b: FakeGcsBucket) -> None:
            super().__init__(b)
            self.fail_downloads = True
            self.download_attempts = 0

        def download_to_path(self, path: str, dest: Path) -> bool:
            self.download_attempts += 1
            if self.fail_downloads:
                raise RuntimeError("503 Service Unavailable")
            return super().download_to_path(path, dest)

    store_b = AlwaysFailThenRecoverStore(bucket_b)
    popen_calls_b: list[list[str]] = []

    def _fake_popen_b(cmd: list[str], **kwargs: Any) -> Any:
        popen_calls_b.append(list(cmd))

        class _Proc:
            pid = 62001

            def poll(self) -> None:
                return None

        return _Proc()

    auth_b = _write_auth_file(
        tmp_path / "auth_m2b.json",
        request_sha256=req_sha_b,
        run_key=rk_b,
        kind="oof",
        cohort_id=cohort_b,
        grant_id="grant-r3m2b-2222222222",
        answered_at=(FIXED_NOW - timedelta(minutes=1)).isoformat(),
        answer="go m2b",
    )

    with pytest.raises(RuntimeError, match="503"):
        run_start(
            cfg_b,
            gcs_store=store_b,
            cohort_id=cohort_b,
            kind="oof",
            authorization_file=auth_b,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda acfg, **kw: DetachedC3RunnerAdapter(
                acfg,
                gcs_store=store_b,
                bucket_names=kw.get("bucket_names", ()),
                now_fn=lambda: FIXED_NOW,
                which_fn=lambda _b: "/usr/bin/colab",
                popen_fn=_fake_popen_b,
            ),
            supervisor_spawner=lambda *a, **kw: (62002, "s-b"),
            discord_notifier=FakeDiscord(),
        )

    # All 3 retry attempts ran; ZERO grants consumed, ZERO heartbeats, ZERO boots, NO poller_sessions dir!
    assert store_b.download_attempts == 3
    assert popen_calls_b == []
    assert bucket_b.write_calls == []
    consumed_dir_b = cfg_b.resolved_consumed_grants_dir
    consumed_files_b = list(consumed_dir_b.rglob("*")) if consumed_dir_b.exists() else []
    assert [p for p in consumed_files_b if p.is_file()] == []
    rdir_b = run_dir_for(cfg_b.runs_root, rk_b)
    assert not (rdir_b / "poller_sessions").exists(), "Pre-grant staging MUST NOT create poller_sessions/"
    assert has_prior_run(rdir_b) is False

    # Step 2: GCS recovers -> re-running `start --execute` with the EXACT SAME grant SUCCEEDS!
    store_b.fail_downloads = False
    res_b = run_start(
        cfg_b,
        gcs_store=store_b,
        cohort_id=cohort_b,
        kind="oof",
        authorization_file=auth_b,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: DetachedC3RunnerAdapter(
            acfg,
            gcs_store=store_b,
            bucket_names=kw.get("bucket_names", ()),
            now_fn=lambda: FIXED_NOW,
            which_fn=lambda _b: "/usr/bin/colab",
            popen_fn=_fake_popen_b,
        ),
        supervisor_spawner=lambda *a, **kw: (62002, "s-b"),
        discord_notifier=FakeDiscord(),
    )
    assert res_b.ok
    assert len(popen_calls_b) == 1
    assert has_prior_run(rdir_b) is True

    # Step 3: Once boot was sent, the grant is permanently consumed and NOT reusable!
    with pytest.raises(GrantAlreadyConsumedError):
        run_start(
            cfg_b,
            gcs_store=store_b,
            cohort_id=cohort_b,
            kind="oof",
            authorization_file=auth_b,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda acfg, **kw: DetachedC3RunnerAdapter(
                acfg,
                gcs_store=store_b,
                bucket_names=kw.get("bucket_names", ()),
                now_fn=lambda: FIXED_NOW,
                which_fn=lambda _b: "/usr/bin/colab",
                popen_fn=_fake_popen_b,
            ),
            supervisor_spawner=lambda *a, **kw: (62002, "s-b"),
            discord_notifier=FakeDiscord(),
        )


def test_r3_m2_has_prior_run_ignores_empty_poller_session_dir(tmp_path: Path) -> None:
    """Empty `poller_sessions/<session>/` (or manifest-only) MUST NOT be treated as a prior run."""
    rdir = tmp_path / "rk-empty-poller"
    empty_sess = rdir / "poller_sessions" / "sess-aborted-pregrant"
    empty_sess.mkdir(parents=True, exist_ok=True, mode=0o700)
    assert has_prior_run(rdir) is False

    # Even with a leftover stage_items_manifest.json only -> still False!
    atomic_write_json_0600(empty_sess / "stage_items_manifest.json", {"items": []})
    assert has_prior_run(rdir) is False

    # Once actual session artifact (status.json / job_spec.json) exists -> True!
    atomic_write_json_0600(empty_sess / "status.json", {"status": "running", "pid": 12345})
    assert has_prior_run(rdir) is True


# ---------------------------------------------------------------------------
# 必修 3 + SA Ruling #4: Never Report "Start Failed" While Colab Is Running (4 Cases)
# ---------------------------------------------------------------------------


def test_r3_m3_case1_slow_supervisor_worker_alive_is_running_without_supervisor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Case 1: Slow supervisor exceeds lock timeout while worker is alive -> running_without_supervisor (NOT failed)."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-r3m3c1"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_m3c1",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, req_sha, run_key = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth_m3c1.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-r3m3c1-3333333333",
    )
    rdir = run_dir_for(cfg.runs_root, run_key)
    worker_pid = 73001
    discord = FakeDiscord()

    def _on_start(_acfg: Any, _req: ExternalRequest, _grant: Any, sid: str) -> None:
        atomic_write_json_0600(
            rdir / "poller_sessions" / sid / "status.json",
            {"status": "running", "pid": worker_pid, "pid_started_at": "w-start-1"},
        )

    slow_procs: list[subprocess.Popen[Any]] = []

    def _slow_supervisor(c: MonthlyDirectConfig, **kw: Any) -> tuple[int | None, str | None]:
        def _popen(_cmd: list[str], **pkw: Any) -> subprocess.Popen[Any]:
            # Sleeps longer than lock_timeout_s=0.15 without acquiring lock!
            p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(0.5)"], **pkw)
            slow_procs.append(p)
            return p

        return _default_spawn_supervisor(
            c,
            **kw,
            request_path=req_path,
            popen_fn=_popen,
            wait_for_lock=True,
            lock_timeout_s=0.15,
        )

    try:
        with pytest.raises(MonthlyDirectError) as exc_info:
            run_start(
                cfg,
                gcs_store=gcs_store,
                cohort_id=cohort_id,
                kind="oof",
                authorization_file=auth,
                execute=True,
                now_fn=lambda: FIXED_NOW,
                adc_checker=_ok_adc,
                colab_auth_checker=_ok_colab,
                verify_pkgs_checker=_ok_pkgs,
                adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=_on_start),
                supervisor_spawner=_slow_supervisor,
                discord_notifier=discord,
                pid_alive_fn=lambda pid: pid == worker_pid,
                pid_start_time_fn=lambda _pid: "w-start-1",
            )
    finally:
        for p in slow_procs:
            p.wait(timeout=5.0)

    assert exc_info.value.code == "running_without_supervisor"
    assert exc_info.value.details.get("status_zh") == "在跑，沒有看守"
    assert exc_info.value.details.get("worker_pid") == worker_pid
    assert "supervise" in str(exc_info.value.details.get("recovery_command") or "")

    st = read_monthly_state(rdir)
    assert st is not None
    assert st["phase"] == "running_without_supervisor"
    assert st["status_zh"] == "在跑，沒有看守"
    assert st["active_session_id"]
    assert st["worker_pid"] == worker_pid
    assert "supervise" in str(st.get("recovery_command") or "")

    # Formal heartbeat MUST NOT be overwritten to `oof_failed`!
    hb = gcs_store.read_json(f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json")
    assert hb is not None
    assert hb["stage"] == "oof_authorized"

    # Discord MUST warn that Colab is still running + include exact `supervise` cmd, NEVER `啟動失敗`!
    assert any("Colab 仍在執行中" in m and "supervise" in m for m in discord.messages)
    assert not any("啟動失敗" in m for m in discord.messages)


def test_r3_m3_case2_supervisor_fails_worker_alive_status_nonzero_and_recovery_cmd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Case 2: Supervisor exits rc=1 while worker alive -> running_without_supervisor; `status` ok=False + rc=1 + cmd."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-r3m3c2"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_m3c2",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, req_sha, run_key = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth_m3c2.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-r3m3c2-4444444444",
    )
    rdir = run_dir_for(cfg.runs_root, run_key)
    # Use our own live PID so real CLI `status` sees `worker_alive == True`!
    live_worker_pid = os.getpid()
    discord = FakeDiscord()

    def _on_start(_acfg: Any, _req: ExternalRequest, _grant: Any, sid: str) -> None:
        atomic_write_json_0600(
            rdir / "poller_sessions" / sid / "status.json",
            {"status": "running", "pid": live_worker_pid, "pid_started_at": ""},
        )

    def _crashing_supervisor(c: MonthlyDirectConfig, **kw: Any) -> tuple[int | None, str | None]:
        return _default_spawn_supervisor(
            c,
            **kw,
            request_path=req_path,
            popen_fn=lambda _cmd, **pkw: subprocess.Popen([sys.executable, "-c", "import sys; sys.exit(1)"], **pkw),
            wait_for_lock=True,
            lock_timeout_s=2.0,
        )

    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=_on_start),
            supervisor_spawner=_crashing_supervisor,
            discord_notifier=discord,
        )

    rc = cli_main(
        [
            "status",
            "--repo-root",
            str(REPO_ROOT),
            "--runs-root",
            str(cfg.runs_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--run-key",
            run_key,
        ]
    )
    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False
    assert out["status"] == "running_without_supervisor"
    assert out["stage"] == "running_without_supervisor"
    assert out["status_zh"] == "在跑，沒有看守"
    assert "scripts.r33_colab.monthly_direct supervise" in str(out["recovery_command"] or "")
    assert out["processes"]["worker"]["alive"] is True
    assert out["processes"]["supervisor"]["alive"] is False


def test_r3_m3_case3_fast_worker_completion_supervisor_exits_rc0_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Case 3: Worker finishes immediately and supervisor exits rc=0 cleanly -> `start` succeeds (NOT failure)."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-r3m3c3"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_m3c3",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, req_sha, run_key = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth_m3c3.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-r3m3c3-5555555555",
    )
    rdir = run_dir_for(cfg.runs_root, run_key)
    discord = FakeDiscord()

    def _on_start_fast_done(_acfg: Any, _req: ExternalRequest, _grant: Any, sid: str) -> None:
        atomic_write_json_0600(
            rdir / "poller_sessions" / sid / "status.json",
            {"status": "completed", "pid": 999999, "pid_started_at": "gone", "cu_used": 1.25},
        )

    def _fast_clean_supervisor(c: MonthlyDirectConfig, **kw: Any) -> tuple[int | None, str | None]:
        # Simulate supervisor finishing a fast terminal cycle cleanly (writes phase="completed" & exits rc=0).
        st = read_monthly_state(rdir) or {}
        st["phase"] = "completed"
        st["cu_used"] = 1.25
        st["supervisor_pid"] = None
        write_monthly_state(rdir, st, now_utc=FIXED_NOW)
        return _default_spawn_supervisor(
            c,
            **kw,
            request_path=req_path,
            popen_fn=lambda _cmd, **pkw: subprocess.Popen([sys.executable, "-c", "import sys; sys.exit(0)"], **pkw),
            wait_for_lock=True,
            lock_timeout_s=2.0,
        )

    res = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=_on_start_fast_done),
        supervisor_spawner=_fast_clean_supervisor,
        discord_notifier=discord,
    )
    assert res.ok is True
    assert res.status == "completed"
    st = read_monthly_state(rdir)
    assert st is not None and st["phase"] == "completed"
    assert st["cu_used"] == 1.25
    assert not any("啟動失敗" in m for m in discord.messages)


def test_r3_m3_case4_status_phase_failed_with_live_worker_dead_supervisor_returns_nonzero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Case 4: State says phase='failed' while worker_alive=True and supervisor_alive=False -> ok=False & rc=1."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    run_key = "rk-r3m3c4"
    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)

    sid = "sess-m3c4"
    live_worker_pid = os.getpid()
    atomic_write_json_0600(
        rdir / "poller_sessions" / sid / "status.json",
        {"status": "running", "pid": live_worker_pid, "pid_started_at": ""},
    )
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": "active8-oof-r33-2027-01-03-c4",
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": FIXED_NOW.isoformat(),
            "phase": "failed",  # Even when stale state says `failed`!
            "active_session_id": sid,
            "worker_pid": live_worker_pid,
            "supervisor_pid": 999999,
            "supervisor_pid_started_at": "dead-sup",
        },
        now_utc=FIXED_NOW,
    )

    st = get_status(
        cfg,
        run_key=run_key,
        now_utc=FIXED_NOW,
        pid_alive_fn=lambda pid: pid == live_worker_pid,
    )
    assert st["ok"] is False
    assert st["status"] == "running_without_supervisor"
    assert st["stage"] == "running_without_supervisor"
    assert st["status_zh"] == "在跑，沒有看守"
    assert "supervise" in str(st["recovery_command"] or "")

    # Real CLI `status` must also return exit code 1!
    rc = cli_main(
        [
            "status",
            "--repo-root",
            str(REPO_ROOT),
            "--runs-root",
            str(cfg.runs_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--run-key",
            run_key,
        ]
    )
    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False
    assert out["status"] == "running_without_supervisor"
    assert out["status_zh"] == "在跑，沒有看守"
    assert "supervise" in str(out["recovery_command"] or "")


# ---------------------------------------------------------------------------
# Suggestions 1–6
# ---------------------------------------------------------------------------


def test_r3_s1_supervisor_error_handler_preserves_state_file_on_read_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Suggestion 1: If reading monthly_direct_state.json fails in run_loop error handler, NEVER overwrite with {}!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-r3s1"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_s1",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, run_key = _seed_oof_gcs_request(bucket, fx)
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")

    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    state_file = monthly_state_path(rdir)
    # Write a real state file with critical fields, then simulate transient unreadable/corrupt read!
    original_bytes = json.dumps(
        {
            "run_key": run_key,
            "cohort_id": cohort_id,
            "authorized_at": FIXED_NOW.isoformat(),
            "active_session_id": "sess-s1-precious",
            "phase": "running",
        }
    ).encode("utf-8")
    # Make it mode 0o644 so read_verified_private_json (strict 0o600) fails and read_monthly_state returns None!
    state_file.write_bytes(original_bytes)
    os.chmod(state_file, 0o644)

    discord = FakeDiscord()
    ad = FakeDetachedAdapter(cfg.build_c3_adapter_config(target="formal"))
    sup = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=ad,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW),
        discord_notifier=discord,
        now_fn=lambda: FIXED_NOW,
        sleep_fn=lambda _s: None,
    )
    cycles = sup.run_loop(poll_interval_s=0.0, max_cycles=2, consecutive_failure_alert_threshold=2)
    assert [c.status for c in cycles] == ["error", "error"]
    # File on disk MUST remain completely untouched (NOT overwritten with `{}`)!
    assert state_file.read_bytes() == original_bytes
    assert any("連續失敗 2 次" in m for m in discord.messages)


def test_r3_s2_supervise_with_prepare_only_exits_cleanly_without_holding_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Suggestion 2: `supervise` with prepare-only (no active session) exits cleanly immediately & doesn't block start!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-r3s2"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_s2",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, req_sha, run_key = _seed_oof_gcs_request(bucket, fx)

    # Prepare only — no active session exists yet.
    run_prepare(cfg, gcs_store=gcs_store, cohort_id=cohort_id, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    rdir = run_dir_for(cfg.runs_root, run_key)
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")

    # 1. Direct supervisor.run_loop() exits cleanly immediately with [] and releases/never holds lock!
    ad = FakeDetachedAdapter(cfg.build_c3_adapter_config(target="formal"))
    sup = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=ad,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
        sleep_fn=lambda _s: (_ for _ in ()).throw(AssertionError("Must not sleep on prepare-only")),
    )
    assert sup.run_loop(poll_interval_s=1.0, max_cycles=5) == []
    assert is_supervisor_lock_held(rdir) is False

    # 2. CLI `supervise` (detached mode) exits rc=0 immediately WITHOUT spawning a subprocess or holding lock!
    spawned: list[Any] = []
    rc = cli_main(
        [
            "supervise",
            "--repo-root",
            str(REPO_ROOT),
            "--runs-root",
            str(cfg.runs_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--boot-attempts-ledger",
            str(cfg.boot_attempts_ledger),
            "--lock-receipt-path",
            str(cfg.lock_receipt_path),
            "--lock-sha256",
            cfg.lock_sha256,
            "--shim-sha256",
            cfg.shim_sha256,
            "--producer-source-sha",
            cfg.producer_source_sha,
            "--cohort",
            cohort_id,
            "--kind",
            "oof",
            "--target",
            "formal",
            "--request-path",
            req_path,
            "--no-shadow-runs",
        ],
        gcs_store=gcs_store,
        popen_fn=lambda *a, **kw: spawned.append(a),
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True
    assert out["no_active_session"] is True
    assert spawned == []
    assert is_supervisor_lock_held(rdir) is False

    # 3. Subsequent `start --execute` is NOT blocked!
    auth = _write_auth_file(
        tmp_path / "auth_s2.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-r3s2-6666666666",
    )
    res = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
        supervisor_spawner=lambda *a, **kw: (74001, "s2"),
        discord_notifier=FakeDiscord(),
    )
    assert res.ok is True


def test_r3_s3_start_final_state_write_merges_without_clobbering_supervisor_fields(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Suggestion 3: `start.py` final state write merges latest state & preserves supervisor-written fields."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-r3s3"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_s3",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth_s3.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-r3s3-7777777777",
    )
    rdir = run_dir_for(cfg.runs_root, run_key)

    def _fast_supervisor_updates_state(*args: Any, **kw: Any) -> tuple[int | None, str | None]:
        # Simulate supervisor writing updated fields concurrently BEFORE start.py's final write!
        cur = read_monthly_state(rdir) or {}
        cur["phase"] = "running"
        cur["cu_used"] = 14.75
        cur["last_heartbeat_stage"] = "oof_running"
        cur["delivered_alert_seqs"] = {"sess-fast": 3}
        cur["supervisor_pid"] = 75001
        cur["supervisor_pid_started_at"] = "sup-real-start"
        write_monthly_state(rdir, cur, now_utc=FIXED_NOW + timedelta(seconds=5))
        return 75001, "sup-real-start"

    res = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
        supervisor_spawner=_fast_supervisor_updates_state,
        discord_notifier=FakeDiscord(),
    )
    assert res.ok is True
    final_st = read_monthly_state(rdir)
    assert final_st is not None
    assert final_st["cu_used"] == 14.75
    assert final_st["last_heartbeat_stage"] == "oof_running"
    assert final_st["delivered_alert_seqs"] == {"sess-fast": 3}
    assert final_st["supervisor_pid"] == 75001


def test_r3_s4_ctrl_c_keyboard_interrupt_and_sigint_after_grant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Suggestion 4: Ctrl-C (KeyboardInterrupt / SIGINT) after grant: before worker -> failed; after worker -> running_without_supervisor."""
    # Subcase A: KeyboardInterrupt AT spawn boundary (uncertain outcome, SA Ruling #3) ->
    # MUST treat as running_without_supervisor (NEVER failed/啟動失敗), preserve session_id & grant consumed!
    env_a = _make_base_env(tmp_path / "a", monkeypatch=monkeypatch)
    cfg_a: MonthlyDirectConfig = env_a["config"]
    bucket_a: FakeGcsBucket = env_a["bucket"]
    store_a: FakeGcsStore = env_a["gcs_store"]
    cohort_a = "active8-oof-r33-2027-01-03-r3s4a"
    fx_a = build_oof_outbox_fixture(
        tmp_path / "fx_s4a",
        cohort_id=cohort_a,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha_a, rk_a = _seed_oof_gcs_request(bucket_a, fx_a)
    auth_a = _write_auth_file(
        tmp_path / "auth_s4a.json",
        request_sha256=req_sha_a,
        run_key=rk_a,
        kind="oof",
        cohort_id=cohort_a,
        grant_id="grant-r3s4a-8888888888",
    )
    discord_a = FakeDiscord()

    class CtrlCAtSpawnAdapter:
        def start_session(self, request: ExternalRequest, grant: Any, **kw: Any) -> Any:
            raise KeyboardInterrupt("user_ctrl_c")

    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg_a,
            gcs_store=store_a,
            cohort_id=cohort_a,
            kind="oof",
            authorization_file=auth_a,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda *a, **kw: CtrlCAtSpawnAdapter(),
            supervisor_spawner=lambda *a, **kw: (None, None),
            discord_notifier=discord_a,
        )
    st_a = read_monthly_state(run_dir_for(cfg_a.runs_root, rk_a))
    assert st_a is not None and st_a["phase"] == "running_without_supervisor"
    assert st_a.get("active_session_id")
    hb_a = store_a.read_json(f"walk_forward/oof_cohorts/{cohort_a}/external_heartbeat.json")
    assert hb_a is not None and hb_a["stage"] == "oof_authorized"
    assert any("Colab 仍在執行中" in m for m in discord_a.messages)
    assert not any("啟動失敗" in m for m in discord_a.messages)

    # Subcase B: Real SIGINT AFTER worker started -> running_without_supervisor (NOT failed), heartbeat preserved!
    env_b = _make_base_env(tmp_path / "b", monkeypatch=monkeypatch)
    cfg_b: MonthlyDirectConfig = env_b["config"]
    bucket_b: FakeGcsBucket = env_b["bucket"]
    store_b: FakeGcsStore = env_b["gcs_store"]
    cohort_b = "active8-oof-r33-2027-01-03-r3s4b"
    fx_b = build_oof_outbox_fixture(
        tmp_path / "fx_s4b",
        cohort_id=cohort_b,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha_b, rk_b = _seed_oof_gcs_request(bucket_b, fx_b)
    auth_b = _write_auth_file(
        tmp_path / "auth_s4b.json",
        request_sha256=req_sha_b,
        run_key=rk_b,
        kind="oof",
        cohort_id=cohort_b,
        grant_id="grant-r3s4b-9999999999",
        answered_at=(FIXED_NOW - timedelta(minutes=1)).isoformat(),
        answer="go s4b",
    )
    discord_b = FakeDiscord()

    def _sigint_during_supervisor(*args: Any, **kw: Any) -> tuple[int | None, str | None]:
        os.kill(os.getpid(), signal.SIGINT)
        return None, None

    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg_b,
            gcs_store=store_b,
            cohort_id=cohort_b,
            kind="oof",
            authorization_file=auth_b,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
            supervisor_spawner=_sigint_during_supervisor,
            discord_notifier=discord_b,
        )
    st_b = read_monthly_state(run_dir_for(cfg_b.runs_root, rk_b))
    assert st_b is not None and st_b["phase"] == "running_without_supervisor"
    assert st_b.get("status_zh") == "在跑，沒有看守"
    hb_b = store_b.read_json(f"walk_forward/oof_cohorts/{cohort_b}/external_heartbeat.json")
    assert hb_b is not None and hb_b["stage"] == "oof_authorized"
    assert any("Colab 仍在執行中" in m and "supervise" in m for m in discord_b.messages)
    assert not any("啟動失敗" in m for m in discord_b.messages)


def test_r3_s6_shadow_publish_missing_equivalence_table_explicit_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Suggestion 6: Shadow publish omitting --equivalence-table raises explicit `shadow_publish_missing_equivalence_table`."""
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    shadow_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    # Create a distinct shadow override equivalence table (different from official repo table).
    shadow_equiv = tmp_path / "shadow_override_equiv.json"
    official_bytes = env["populated_equiv"].read_bytes()
    shadow_doc = json.loads(official_bytes.decode("utf-8"))
    shadow_doc["_shadow_note"] = "shadow_override_table_for_s6"
    shadow_equiv.write_text(json.dumps(shadow_doc, sort_keys=True), encoding="utf-8")

    shadow_cfg_with_equiv = MonthlyDirectConfig(
        **{**shadow_cfg.__dict__, "equivalence_table_path": shadow_equiv}
    )
    shadow_cfg_no_equiv = MonthlyDirectConfig(
        **{**shadow_cfg.__dict__, "equivalence_table_path": None}
    )

    cohort_id = "shadow-active8-oof-2027-01-r3s6"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_s6",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, run_key = _seed_oof_gcs_request(bucket, fx)
    run_prepare(
        shadow_cfg_with_equiv,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="shadow",
        now_fn=lambda: FIXED_NOW,
    )
    rdir = run_dir_for(shadow_cfg_with_equiv.runs_root, run_key)
    _materialize_fake_vm_outputs(
        rdir,
        fixture_outbox=fx["outbox_dir"],
        vm_manifest=fx["vm_manifest"],
        lock_sha=env["lock_sha"],
    )

    # First verify-only publish WITH --equivalence-table succeeds & writes fixed receipt!
    pub1 = run_publish(
        shadow_cfg_with_equiv,
        run_key=run_key,
        upload=False,
        gcs_store=gcs_store,
        discord_notifier=FakeDiscord(),
    )
    assert pub1.ok

    # Retry publish WITHOUT --equivalence-table -> MUST raise explicit `shadow_publish_missing_equivalence_table`
    # (NOT opaque `fixed_publish_receipt_diverged`)!
    with pytest.raises(PublishVerificationError) as exc_info:
        run_publish(
            shadow_cfg_no_equiv,
            run_key=run_key,
            upload=True,
            gcs_store=gcs_store,
            bucket=bucket,
            discord_notifier=FakeDiscord(),
        )
    assert exc_info.value.code == "shadow_publish_missing_equivalence_table"
