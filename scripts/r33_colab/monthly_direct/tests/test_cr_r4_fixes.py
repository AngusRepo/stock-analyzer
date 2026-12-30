"""CR r3 -> r4 regression & behavioral test suite for Card #1042 (`monthly_direct`).

Covers EVERY CR r3 Must-Fix item, SA Rulings #1-#5, Missed Mutations, and Suggestions #1-#5:
- Must-Fix 1 & SA Ruling #2 (two-phase grant `reserved` -> `consumed`, pre-launch order, real DetachedC3RunnerAdapter):
  1a. Heartbeat write hits transient 503 -> retries & succeeds (total launches = 1).
  1b. Heartbeat write hits persistent 503 -> 0 launches, grant released, 2nd run with same grant succeeds (total = 1).
  2. Target lock write fails -> 0 launches, grant released, 2nd run with same grant succeeds (total = 1).
  3. Job file (`job_spec.json`) write fails -> 0 launches, formal heartbeat set `failed`, `has_prior_run == False`,
     grant released, 2nd run with same grant succeeds (total = 1).
  4. Process spawn itself fails (`Popen` raises `OSError`, confirmed not started) -> 0 launches,
     formal heartbeat set `failed`, `has_prior_run == False`, grant released, 2nd run with same grant succeeds (total = 1).
  5. Interrupted (`KeyboardInterrupt` / `SIGHUP`) before spawn -> 0 launches, formal heartbeat set `failed`,
     `has_prior_run == False`, grant released, 2nd run with same grant succeeds (total = 1).
  6. Spawn uncertain ("開了但結果不明") -> grant STAYS `consumed`, 2nd run with same grant MUST BE BLOCKED!
  7. 8-thread concurrent race on the exact same grant -> at most 1 launch (1 winner, 7 blocked).
- Must-Fix 2 & SA Ruling #3 (persist-before-spawn & interrupt-safe `running_without_supervisor`):
  1. Worker spawns then immediate `SIGHUP` before `start_session`/`spawn_prepared_session` returns ->
     `running_without_supervisor` (NOT `failed`), Discord does NOT say `啟動失敗`, `status` exits non-zero,
     `supervise` attaches & recovers, total launches = 1.
  2. Worker spawns then `status.json` write fails (`OSError(ENOSPC)`) -> PID captured immediately,
     `running_without_supervisor` (NOT `failed`), `status` exits non-zero, `supervise` attaches via
     persisted `session_id`, total launches = 1.
  3. Interrupted in `"starting"` state with unknown outcome (`possibly_started=True`, `pid=None`) ->
     `status` returns non-zero with `recovery_command`, and `supervise` attaches by `session_id`.
  4. `c3_worker.execute_job_spec` writes back its own PID to `worker.pid` & `status.json` on startup.
- Suggestion 1 (2 previously missed mutations):
  `cu_ledger.jsonl` AND `monthly_direct_state.json` inside a sibling subdir MUST reject prepare-only!
- SA Ruling #4 & Suggestion 2:
  `recovery_command` is CWD-independent (`cd <repo_root> && ...`) and executes cleanly from `/tmp`!
- Suggestion 3:
  Discord alert messages stay strictly <= 1,900 chars (< 1,950 limit) even with very long paths!
- Suggestion 4:
  `status` returns `ok=False` (exit code 1) when stage is `failed`!
- Suggestion 5:
  Consumed-grant-no-launch sibling dir error explains cause and remediation clearly!
- SA Ruling #5 (post-PR-#1027 `d2280a0de` merge verification):
  14-case shadow folder parity (`preflight` == `validate_and_scan_sibling_runs_roots` == real `R33ColabRunner.run()`)
  AND full shadow OOF + full-fit E2E flow with 0 formal writes!
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import copy
from datetime import timedelta
import errno
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts.r33_colab.monthly_direct import config as md_config_mod
from scripts.r33_colab.monthly_direct import start as md_start_mod
from scripts.r33_colab.monthly_direct.auth import ConsumedGrantStore, GrantAlreadyConsumedError
from scripts.r33_colab.monthly_direct.cli import main as cli_main
from scripts.r33_colab.monthly_direct.config import MonthlyDirectConfig, MonthlyDirectError
from scripts.r33_colab.monthly_direct.heartbeat import MonthlyHeartbeatClient
from scripts.r33_colab.monthly_direct.preflight import load_and_verify_request, run_preflight
from scripts.r33_colab.monthly_direct.prepare import run_prepare
from scripts.r33_colab.monthly_direct.publish import run_publish
from scripts.r33_colab.monthly_direct.shadow_readback import run_shadow_readback
from scripts.r33_colab.monthly_direct.start import (
    DISCORD_SAFE_MAX_CHARS,
    format_supervise_recovery_command,
    run_start,
)
from scripts.r33_colab.monthly_direct.state import (
    has_prior_run,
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
    _seed_full_fit_gcs_request,
    _seed_oof_gcs_request,
    _write_auth_file,
)
from scripts.r33_colab.poller import c3_adapter as c3_adapter_mod
from scripts.r33_colab.poller.c3_adapter import DetachedC3RunnerAdapter, atomic_write_json_0600
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.runner import (
    MonthlyCuBudgetExceededError,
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
from scripts.r33_colab.verify_publish.tests.conftest import (
    build_full_fit_outbox_fixture,
    build_oof_outbox_fixture,
)


@pytest.fixture(autouse=True)
def _isolate_r4_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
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


def _make_real_adapter_factory(
    *,
    popen_fn: Any,
    pid_alive_fn: Any = None,
    pid_start_time_fn: Any = None,
) -> Any:
    def _factory(acfg: Any, **kw: Any) -> DetachedC3RunnerAdapter:
        return DetachedC3RunnerAdapter(
            acfg,
            gcs_store=kw.get("gcs_store"),
            bucket_names=kw.get("bucket_names", ()),
            now_fn=lambda: FIXED_NOW,
            which_fn=lambda _b: "/usr/bin/colab",
            popen_fn=popen_fn,
            pid_alive_fn=pid_alive_fn or (lambda _p: True),
            pid_start_time_fn=pid_start_time_fn or (lambda _p: "fake-start-r4"),
        )

    return _factory


def _fake_proc(pid: int = 74001) -> Any:
    class _Proc:
        def __init__(self, p: int) -> None:
            self.pid = p

        def poll(self) -> None:
            return None

    return _Proc(pid)


# ---------------------------------------------------------------------------
# Must-Fix 1 & SA Ruling #2: Two-Phase Grant & Every Row of Claude's Table
# ---------------------------------------------------------------------------


def test_r4_mf1_row1a_heartbeat_transient_503_retries_and_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Row 1a: Heartbeat write hits transient 503 once -> retries & succeeds (1 launch total)."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    cohort = "active8-oof-r33-2027-01-03-mf1r1a"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf1r1a-1111111111",
    )

    class FlakyHbStore(FakeGcsStore):
        def __init__(self, b: FakeGcsBucket) -> None:
            super().__init__(b)
            self.hb_writes = 0

        def write_json(self, path: str, payload: Any) -> None:
            if path.endswith("external_heartbeat.json"):
                self.hb_writes += 1
                if self.hb_writes == 1:
                    raise RuntimeError("503 Service Unavailable")
            super().write_json(path, payload)

    store = FlakyHbStore(bucket)
    launches: list[list[str]] = []
    res = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=_make_real_adapter_factory(
            popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(74101))[1]
        ),
        supervisor_spawner=lambda *a, **kw: (74102, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res.ok
    assert store.hb_writes == 2
    assert len(launches) == 1


def test_r4_mf1_row1b_heartbeat_persistent_503_releases_grant_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Row 1b: Heartbeat hits persistent 503 -> 0 launches, grant reusable, 2nd run succeeds (total = 1)."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    cohort = "active8-oof-r33-2027-01-03-mf1r1b"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf1r1b-2222222222",
    )

    class Always503HbStore(FakeGcsStore):
        def __init__(self, b: FakeGcsBucket) -> None:
            super().__init__(b)
            self.hb_attempts = 0
            self.authorized_hb_attempts = 0
            self.failed_cleanup_hb_attempts = 0

        def write_json(self, path: str, payload: Any) -> None:
            if path.endswith("external_heartbeat.json"):
                self.hb_attempts += 1
                stage_val = str((payload or {}).get("stage") or "")
                if stage_val.endswith("_failed"):
                    self.failed_cleanup_hb_attempts += 1
                else:
                    self.authorized_hb_attempts += 1
                raise RuntimeError("503 Service Unavailable")
            super().write_json(path, payload)

    bad_store = Always503HbStore(bucket)
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(74111))[1]
    )

    with pytest.raises(RuntimeError, match="503"):
        run_start(
            cfg,
            gcs_store=bad_store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (74112, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert bad_store.authorized_hb_attempts == 3
    assert bad_store.failed_cleanup_hb_attempts == 1
    assert bad_store.hb_attempts == 4
    assert len(launches) == 0
    assert has_prior_run(run_dir_for(cfg.runs_root, rk)) is False
    assert list(cfg.resolved_consumed_grants_dir.glob("*.json")) == []

    # 2nd run with EXACT SAME grant succeeds!
    res2 = run_start(
        cfg,
        gcs_store=FakeGcsStore(bucket),
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (74112, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok
    assert len(launches) == 1


def test_r4_mf1_row2_target_lock_write_failure_releases_grant_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Row 2: Target lock write fails -> 0 launches, grant reusable, 2nd run succeeds (total = 1)."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-mf1r2"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf1r2-3333333333",
    )

    real_write_lock = md_start_mod.write_or_verify_target_lock
    fail_once = {"flag": True}

    def _flaky_lock(*args: Any, **kwargs: Any) -> Any:
        if fail_once["flag"]:
            fail_once["flag"] = False
            raise OSError(errno.EIO, "target_lock_io_error")
        return real_write_lock(*args, **kwargs)

    monkeypatch.setattr(md_start_mod, "write_or_verify_target_lock", _flaky_lock)
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(74201))[1]
    )

    with pytest.raises(OSError, match="target_lock_io_error"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (74202, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert len(launches) == 0
    assert has_prior_run(run_dir_for(cfg.runs_root, rk)) is False
    assert list(cfg.resolved_consumed_grants_dir.glob("*.json")) == []

    res2 = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (74202, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok
    assert len(launches) == 1


def test_r4_mf1_row3_job_file_write_failure_releases_grant_updates_hb_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Row 3: Job file write fails -> 0 launches, formal hb -> failed, has_prior_run=False, same grant succeeds."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-mf1r3"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf1r3-4444444444",
    )

    real_write_json = c3_adapter_mod.atomic_write_json_0600
    fail_once = {"flag": True}

    def _flaky_job_write(path: Path, payload: Any) -> None:
        if fail_once["flag"] and Path(path).name == "job_spec.json":
            fail_once["flag"] = False
            raise OSError(errno.ENOSPC, "job_spec_disk_full")
        real_write_json(path, payload)

    monkeypatch.setattr(c3_adapter_mod, "atomic_write_json_0600", _flaky_job_write)
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(74301))[1]
    )

    with pytest.raises(OSError, match="job_spec_disk_full"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (74302, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert len(launches) == 0
    rdir = run_dir_for(cfg.runs_root, rk)
    assert has_prior_run(rdir) is False
    assert not (rdir / "poller_sessions").exists()
    hb = store.read_json(f"walk_forward/oof_cohorts/{cohort}/external_heartbeat.json")
    assert hb is not None and hb["stage"] == "oof_failed"
    assert list(cfg.resolved_consumed_grants_dir.glob("*.json")) == []

    res2 = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (74302, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok
    assert len(launches) == 1


def test_r4_mf1_row4_process_spawn_confirmed_not_started_releases_grant_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Row 4: Popen raises OSError (confirmed NOT started) -> 0 launches, same grant succeeds (total = 1)."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-mf1r4"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf1r4-5555555555",
    )

    fail_once = {"flag": True}
    launches: list[list[str]] = []

    def _popen(cmd: list[str], **kw: Any) -> Any:
        if fail_once["flag"]:
            fail_once["flag"] = False
            raise FileNotFoundError(errno.ENOENT, "python_not_found")
        launches.append(list(cmd))
        return _fake_proc(74401)

    adapter_factory = _make_real_adapter_factory(popen_fn=_popen)
    with pytest.raises(MonthlyDirectError, match="worker_spawn_failed_not_started"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (74402, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert len(launches) == 0
    rdir = run_dir_for(cfg.runs_root, rk)
    assert has_prior_run(rdir) is False
    assert not monthly_state_path(rdir).exists()
    hb = store.read_json(f"walk_forward/oof_cohorts/{cohort}/external_heartbeat.json")
    assert hb is not None and hb["stage"] == "oof_failed"
    assert list(cfg.resolved_consumed_grants_dir.glob("*.json")) == []

    res2 = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (74402, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok
    assert len(launches) == 1


@pytest.mark.parametrize("interrupt_mode", ["keyboard_interrupt", "sighup"])
def test_r4_mf1_row5_interrupted_before_spawn_releases_grant_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, interrupt_mode: str
) -> None:
    """Row 5: Interrupted (KeyboardInterrupt / SIGHUP) before spawn -> 0 launches, same grant succeeds (total = 1)."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = f"active8-oof-r33-2027-01-03-mf1r5-{interrupt_mode[:4]}"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id=f"grant-mf1r5-{interrupt_mode[:4]}666666",
    )

    real_write_state = md_start_mod.write_monthly_state
    interrupt_once = {"flag": True}

    def _interrupt_on_starting_state(run_dir: Path, payload: Any, **kw: Any) -> Any:
        if interrupt_once["flag"] and payload.get("phase") == "starting":
            interrupt_once["flag"] = False
            if interrupt_mode == "keyboard_interrupt":
                raise KeyboardInterrupt("ctrl_c_before_spawn")
            os.kill(os.getpid(), signal.SIGHUP)
        return real_write_state(run_dir, payload, **kw)

    monkeypatch.setattr(md_start_mod, "write_monthly_state", _interrupt_on_starting_state)
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(74501))[1]
    )

    with pytest.raises(MonthlyDirectError, match="start_interrupted_before_grant"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (74502, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert len(launches) == 0
    assert has_prior_run(run_dir_for(cfg.runs_root, rk)) is False
    hb = store.read_json(f"walk_forward/oof_cohorts/{cohort}/external_heartbeat.json")
    assert hb is not None and hb["stage"] == "oof_failed"
    assert list(cfg.resolved_consumed_grants_dir.glob("*.json")) == []

    res2 = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (74502, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok
    assert len(launches) == 1


def test_r4_mf1_row6_spawn_uncertain_keeps_grant_consumed_and_blocks_second_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Row 6: Spawn uncertain ('開了但結果不明') -> grant STAYS consumed, 2nd run MUST BE BLOCKED!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-mf1r6"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf1r6-7777777777",
    )

    launches: list[list[str]] = []

    def _uncertain_popen(cmd: list[str], **kw: Any) -> Any:
        launches.append(list(cmd))
        raise RuntimeError("spawn_outcome_unknown_after_fork")

    discord = FakeDiscord()
    adapter_factory = _make_real_adapter_factory(popen_fn=_uncertain_popen)
    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (74602, "s"),
            discord_notifier=discord,
        )
    assert len(launches) == 1
    assert not any("啟動失敗" in m for m in discord.messages)

    # Grant markers MUST be `consumed` and 2nd run MUST BE BLOCKED!
    grant_files = list(cfg.resolved_consumed_grants_dir.glob("*.json"))
    assert len(grant_files) == 4
    for gf in grant_files:
        assert json.loads(gf.read_text(encoding="utf-8"))["state"] == "consumed"

    with pytest.raises(GrantAlreadyConsumedError):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=_make_real_adapter_factory(
                popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(74609))[1]
            ),
            supervisor_spawner=lambda *a, **kw: (74610, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert len(launches) == 1


def test_r4_mf1_8_thread_concurrent_race_allows_at_most_1_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """8-thread concurrent race on the exact same grant with two-phase reservation -> exactly 1 launch!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-race8"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    run_prepare(cfg, gcs_store=store, cohort_id=cohort, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    auth = _write_auth_file(
        tmp_path / "auth_race.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-race8-8888888888",
    )

    barrier = threading.Barrier(8)
    launch_lock = threading.Lock()
    launches: list[list[str]] = []

    def _race_popen(cmd: list[str], **kw: Any) -> Any:
        with launch_lock:
            launches.append(list(cmd))
        return _fake_proc(74801)

    def _worker_call(_idx: int) -> str:
        barrier.wait(timeout=10.0)
        try:
            res = run_start(
                cfg,
                gcs_store=FakeGcsStore(bucket),
                cohort_id=cohort,
                kind="oof",
                authorization_file=auth,
                execute=True,
                now_fn=lambda: FIXED_NOW,
                adc_checker=_ok_adc,
                colab_auth_checker=_ok_colab,
                verify_pkgs_checker=_ok_pkgs,
                adapter_factory=_make_real_adapter_factory(popen_fn=_race_popen),
                supervisor_spawner=lambda *a, **kw: (74802, "s"),
                discord_notifier=FakeDiscord(),
            )
            return "ok" if res.ok else "not_ok"
        except GrantAlreadyConsumedError:
            return "blocked_grant"
        except MonthlyDirectError as exc:
            return f"blocked:{exc.code}"

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(_worker_call, range(8)))

    assert outcomes.count("ok") == 1, f"Expected exactly 1 winner, got {outcomes}"
    assert len(launches) == 1, f"Expected exactly 1 launch, got {len(launches)}"
    assert sum(1 for o in outcomes if o != "ok") == 7

    # Direct O_EXCL stress test on ConsumedGrantStore.reserve_once (without check_not_consumed):
    # guarantees O_CREAT|O_EXCL atomic enforcement even under simultaneous kernel-level race!
    from scripts.r33_colab.monthly_direct.auth import load_and_validate_authorization

    direct_store = ConsumedGrantStore(tmp_path / "direct_excl_store")
    loaded_req = load_and_verify_request(store, cohort_id=cohort, kind="oof").request
    direct_auth = load_and_validate_authorization(auth, request=loaded_req, now_utc=FIXED_NOW)
    direct_barrier = threading.Barrier(8)

    def _direct_reserve(_i: int) -> bool:
        direct_barrier.wait(timeout=10.0)
        try:
            direct_store.reserve_once(direct_auth, reserved_at_utc=FIXED_NOW)
            return True
        except GrantAlreadyConsumedError:
            return False

    with ThreadPoolExecutor(max_workers=8) as pool:
        direct_winners = list(pool.map(_direct_reserve, range(8)))
    assert direct_winners.count(True) == 1, f"Expected exactly 1 O_EXCL winner, got {direct_winners}"


# ---------------------------------------------------------------------------
# Must-Fix 2 & SA Ruling #3: Persist-Before-Spawn & Interrupt-Safe Recovery
# ---------------------------------------------------------------------------


def test_r4_mf2_case1_worker_spawns_then_immediate_sighup_before_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Case 1: Worker spawns then immediate SIGHUP before spawn_prepared_session returns ->
    running_without_supervisor (NOT failed), Discord NOT '啟動失敗', status rc!=0, supervise recovers, 1 launch!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-mf2c1"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf2c1-1010101010",
    )

    launches: list[list[str]] = []
    pre_spawn_snapshots: list[dict[str, Any] | None] = []
    worker_pid = 75101

    def _popen_spawn_then_sighup(cmd: list[str], **kw: Any) -> Any:
        launches.append(list(cmd))
        # Capture on-disk state BEFORE spawn returns (verified outside `run_start` so assertions cannot be swallowed).
        pre_spawn_snapshots.append(read_monthly_state(run_dir_for(cfg.runs_root, rk)))
        # Simulate worker starting & writing its own PID file, then parent gets SIGHUP before returning!
        job_spec_path = Path(cmd[cmd.index("--job-spec") + 1])
        spec = json.loads(job_spec_path.read_text(encoding="utf-8"))
        st_path = Path(spec["status_path"])
        atomic_write_json_0600(
            st_path.with_name("worker.pid"),
            {"session_id": spec["session_id"], "pid": worker_pid, "pid_started_at": "w-t1"},
        )
        os.kill(os.getpid(), signal.SIGHUP)
        return _fake_proc(worker_pid)

    discord = FakeDiscord()
    adapter_factory = _make_real_adapter_factory(
        popen_fn=_popen_spawn_then_sighup,
        pid_alive_fn=lambda p: p == worker_pid,
        pid_start_time_fn=lambda _p: "w-t1",
    )
    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (75102, "s"),
            discord_notifier=discord,
            pid_alive_fn=lambda p: p == worker_pid,
            pid_start_time_fn=lambda _p: "w-t1",
        )
    assert len(launches) == 1
    assert len(pre_spawn_snapshots) == 1 and pre_spawn_snapshots[0] is not None
    assert pre_spawn_snapshots[0].get("phase") == "starting"
    assert pre_spawn_snapshots[0].get("possibly_started") is True
    assert pre_spawn_snapshots[0].get("active_session_id"), "active_session_id must be persisted BEFORE spawn!"
    rdir = run_dir_for(cfg.runs_root, rk)
    mstate = read_monthly_state(rdir)
    assert mstate is not None
    assert mstate["phase"] == "running_without_supervisor"
    assert mstate.get("active_session_id")
    hb = store.read_json(f"walk_forward/oof_cohorts/{cohort}/external_heartbeat.json")
    assert hb is not None and hb["stage"] == "oof_authorized"
    assert any("Colab 仍在執行中" in m for m in discord.messages)
    assert not any("啟動失敗" in m for m in discord.messages)

    # `status` MUST exit non-zero (ok=False)!
    st = get_status(
        cfg,
        run_key=rk,
        now_utc=FIXED_NOW,
        pid_alive_fn=lambda p: p == worker_pid,
        pid_start_time_fn=lambda _p: "w-t1",
    )
    assert st["ok"] is False
    assert st["status"] == "running_without_supervisor"
    assert st["active_session_id"] == mstate["active_session_id"]
    assert st["recovery_command"]

    # `supervise` attaches & recovers via persisted session_id with 0 extra launches!
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    adapter_sup = DetachedC3RunnerAdapter(
        cfg.build_c3_adapter_config(target="formal", shadow_prefix=None),
        gcs_store=store,
        now_fn=lambda: FIXED_NOW,
        which_fn=lambda _b: "/usr/bin/colab",
        popen_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("supervise must NEVER spawn")),
        pid_alive_fn=lambda p: p == worker_pid,
        pid_start_time_fn=lambda _p: "w-t1",
    )
    sup = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=adapter_sup,
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW),
        discord_notifier=discord,
        now_fn=lambda: FIXED_NOW,
    )
    cycles = sup.run_loop(poll_interval_s=0.0, max_cycles=1)
    assert len(cycles) == 1 and cycles[0].status == "running"
    assert read_monthly_state(rdir)["phase"] == "running"
    assert len(launches) == 1


def test_r4_mf2_case2_worker_spawns_then_status_json_enospc_recovers_via_supervise(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Case 2: Worker spawns then status.json write fails (ENOSPC) ->
    running_without_supervisor, status exits non-zero, supervise attaches via session_id, total launches = 1!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-mf2c2"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-mf2c2-2020202020",
    )

    launches: list[list[str]] = []
    worker_pid = 75201
    spawned_flag = {"done": False}
    real_write_json = c3_adapter_mod.atomic_write_json_0600

    def _enospc_on_post_spawn_status(path: Path, payload: Any) -> None:
        if spawned_flag["done"] and Path(path).name == "status.json":
            raise OSError(errno.ENOSPC, "No space left on device")
        real_write_json(path, payload)

    monkeypatch.setattr(c3_adapter_mod, "atomic_write_json_0600", _enospc_on_post_spawn_status)

    def _popen(cmd: list[str], **kw: Any) -> Any:
        launches.append(list(cmd))
        spawned_flag["done"] = True
        return _fake_proc(worker_pid)

    discord = FakeDiscord()
    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=_make_real_adapter_factory(
                popen_fn=_popen,
                pid_alive_fn=lambda p: p == worker_pid,
                pid_start_time_fn=lambda _p: "w-t2",
            ),
            supervisor_spawner=lambda *a, **kw: (75202, "s"),
            discord_notifier=discord,
            pid_alive_fn=lambda p: p == worker_pid,
            pid_start_time_fn=lambda _p: "w-t2",
        )
    assert len(launches) == 1
    assert not any("啟動失敗" in m for m in discord.messages)

    rdir = run_dir_for(cfg.runs_root, rk)
    mstate = read_monthly_state(rdir)
    assert mstate is not None
    assert mstate["phase"] == "running_without_supervisor"
    assert mstate["worker_pid"] == worker_pid
    assert mstate.get("active_session_id")

    st = get_status(
        cfg,
        run_key=rk,
        now_utc=FIXED_NOW,
        pid_alive_fn=lambda p: p == worker_pid,
        pid_start_time_fn=lambda _p: "w-t2",
    )
    assert st["ok"] is False
    assert st["status"] == "running_without_supervisor"

    # Restore disk write and run supervise -> attaches & recovers via persisted session_id + worker.pid!
    monkeypatch.setattr(c3_adapter_mod, "atomic_write_json_0600", real_write_json)
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    adapter_sup = DetachedC3RunnerAdapter(
        cfg.build_c3_adapter_config(target="formal", shadow_prefix=None),
        gcs_store=store,
        now_fn=lambda: FIXED_NOW,
        which_fn=lambda _b: "/usr/bin/colab",
        popen_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("supervise must NEVER spawn")),
        pid_alive_fn=lambda p: p == worker_pid,
        pid_start_time_fn=lambda _p: "w-t2",
    )
    sup = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=adapter_sup,
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW),
        discord_notifier=discord,
        now_fn=lambda: FIXED_NOW,
    )
    cycles = sup.run_loop(poll_interval_s=0.0, max_cycles=1)
    assert len(cycles) == 1 and cycles[0].status == "running"
    assert len(launches) == 1


def test_r4_mf2_case3_interrupted_in_starting_state_unknown_outcome_and_worker_pid_writeback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Case 3: Interrupted in `starting` state (possibly_started=True, pid=None) ->
    status exits non-zero, supervise attaches by session_id; also verifies c3_worker self-PID writeback!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-mf2c3"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    rdir = run_dir_for(cfg.runs_root, rk)
    sid = "r33-oof-mf2c3-3030303030"
    sess_dir = rdir / "poller_sessions" / sid
    sess_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(
        sess_dir / "status.json",
        {
            "session_id": sid,
            "run_key": rk,
            "cohort_id": cohort,
            "request_kind": "oof",
            "status": "starting",
            "c3_status": "starting",
            "possibly_started": True,
            "pid": None,
            "pid_started_at": None,
            "updated_at": FIXED_NOW.isoformat(),
        },
    )
    write_monthly_state(
        rdir,
        {
            "run_key": rk,
            "cohort_id": cohort,
            "request_kind": "oof",
            "target": "formal",
            "phase": "starting",
            "possibly_started": True,
            "active_session_id": sid,
            "worker_pid": None,
            "supervisor_pid": None,
            "authorized_at": FIXED_NOW.isoformat(),
        },
        now_utc=FIXED_NOW,
    )

    # `status` sees `starting` + `possibly_started=True` + unknown outcome -> MUST exit non-zero!
    st = get_status(cfg, run_key=rk, now_utc=FIXED_NOW, pid_alive_fn=lambda _p: False)
    assert st["ok"] is False
    assert "starting_outcome_unknown" in st["errors"]
    assert st["active_session_id"] == sid
    assert st["recovery_command"] and st["recovery_command"].startswith("cd ")

    rc = cli_main(
        [
            "status",
            "--runs-root",
            str(cfg.runs_root),
            "--repo-root",
            str(cfg.repo_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--run-key",
            rk,
        ]
    )
    assert rc == 1

    # Simulate worker coming up and writing its own PID to worker.pid -> supervise attaches by session_id!
    worker_pid = 75301
    atomic_write_json_0600(
        sess_dir / "worker.pid",
        {"session_id": sid, "pid": worker_pid, "pid_started_at": "w-t3"},
    )
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    adapter_sup = DetachedC3RunnerAdapter(
        cfg.build_c3_adapter_config(target="formal", shadow_prefix=None),
        gcs_store=store,
        now_fn=lambda: FIXED_NOW,
        which_fn=lambda _b: "/usr/bin/colab",
        popen_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("supervise must NEVER spawn")),
        pid_alive_fn=lambda p: p == worker_pid,
        pid_start_time_fn=lambda _p: "w-t3",
    )
    sup = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=adapter_sup,
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
    )
    cycles = sup.run_loop(poll_interval_s=0.0, max_cycles=1)
    assert len(cycles) == 1 and cycles[0].status == "running"
    assert cycles[0].session_id == sid

    # Verify real c3_worker.execute_job_spec writes back its own PID to worker.pid & status.json upon startup!
    w_dir = tmp_path / "worker_pid_wb"
    w_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    w_status = w_dir / "status.json"
    w_spec = w_dir / "job_spec.json"
    atomic_write_json_0600(
        w_spec,
        {
            "mode": "run",
            "session_id": "sess-wb-1",
            "run_key": "rk-wb-1",
            "cohort_id": cohort,
            "request_kind": "oof",
            "request_sha256": req_sha,
            "status_path": str(w_status),
            "receipt_path": str(w_dir / "receipt.json"),
            "runs_root": str(w_dir),
            "repo_root": str(REPO_ROOT),
            "stage": "monthly_oof",
            "worker_heartbeat_interval_seconds": 0,
        },
    )
    execute_job_spec(
        w_spec,
        runner_module_loader=lambda: (_ for _ in ()).throw(RuntimeError("stop_after_pid_writeback")),
    )
    pidfile_doc = json.loads((w_dir / "worker.pid").read_text(encoding="utf-8"))
    assert pidfile_doc["pid"] == os.getpid()
    status_doc = json.loads(w_status.read_text(encoding="utf-8"))
    assert status_doc["pid"] == os.getpid()


# ---------------------------------------------------------------------------
# Suggestions 1–5 & SA Ruling #4
# ---------------------------------------------------------------------------


def test_r4_s1_and_s5_prepare_only_rejects_cu_ledger_and_monthly_direct_state_with_clear_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Suggestion 1 (2 missed mutations!) + Suggestion 5 (clear consumed-grant-no-launch remediation)."""
    env = _make_base_env(tmp_path / "md", no_shadow_runs=False, monkeypatch=monkeypatch)
    base_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-r4s1"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _seed_oof_gcs_request(bucket, fx)

    # Case 1: prepare_status.json + cu_ledger.jsonl (missing session_state.json) -> MUST REJECT!
    sib_cu = env["outside"] / "sib_cu_ledger_only"
    child_cu = sib_cu / "shadow_cu_rk"
    child_cu.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(child_cu / "prepare_status.json", {"stage": "prepared"})
    (child_cu / "cu_ledger.jsonl").write_text('{"event":"boot"}\n', encoding="utf-8")

    # Case 2: prepare_status.json + monthly_direct_state.json (consumed-grant-no-launch) -> MUST REJECT with S5 hint!
    sib_mds = env["outside"] / "sib_mds_only"
    child_mds = sib_mds / "shadow_mds_rk"
    child_mds.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(child_mds / "prepare_status.json", {"stage": "prepared"})
    atomic_write_json_0600(child_mds / "monthly_direct_state.json", {"phase": "failed"})

    # Check BOTH preflight AND runner's validate_and_scan_sibling_runs_roots!
    for label, sib_dir, expected_substr in (
        ("cu_ledger", sib_cu, "cu_ledger.jsonl"),
        ("monthly_direct_state", sib_mds, "consumed_grant_or_aborted_start_without_session_state"),
    ):
        cfg = MonthlyDirectConfig(**{**base_cfg.__dict__, "sibling_runs_roots": (sib_dir,), "no_shadow_runs": False})
        rep = run_preflight(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            target="formal",
            now_utc=FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )
        assert rep.ok is False, f"{label}: preflight must reject!"
        assert any("sibling_session_state_missing" in e and expected_substr in e for e in rep.errors), rep.errors

        with pytest.raises(SiblingRunsRootError) as exc_info:
            validate_and_scan_sibling_runs_roots(
                cfg.runs_root,
                (sib_dir,),
                year_month="2027-01",
                stage="monthly_oof",
                current_run_key="rk-test",
            )
        assert "sibling_session_state_missing" in str(exc_info.value)
        assert expected_substr in str(exc_info.value)
        if label == "monthly_direct_state":
            assert "confirm_no_colab_vm_running_then_archive_or_remove_aborted_dir_before_retrying" in str(
                exc_info.value
            )


def test_r4_sa4_and_s2_recovery_command_runs_from_tmp_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SA Ruling #4 & Suggestion 2: recovery_command includes `cd <repo_root> &&` and executes cleanly from /tmp!"""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    rec_cmd = format_supervise_recovery_command(
        cfg,
        cohort_id="active8-oof-r33-2027-01-03-cwd",
        kind="oof",
        target="formal",
    )
    assert rec_cmd.startswith("cd ")
    assert " && " in rec_cmd

    # Execute the `cd <repo_root> && <python> -m scripts.r33_colab.monthly_direct supervise --help` from /tmp!
    # Replace the supervise args with `--help` using the EXACT same prefix so we verify module resolution from /tmp.
    prefix_until_supervise = rec_cmd.split(" supervise ")[0] + " supervise --help"
    proc = subprocess.run(
        ["/bin/sh", "-c", prefix_until_supervise],
        cwd="/tmp",
        env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"},
        capture_output=True,
        text=True,
        timeout=15.0,
        check=False,
    )
    assert proc.returncode == 0, f"recovery_command failed from /tmp: stderr={proc.stderr}"
    assert "supervise" in proc.stdout


def test_r4_s3_discord_messages_stay_under_1950_chars_even_with_long_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Suggestion 3: Every Discord message stays <= 1,900 chars (< 1,950 limit) even with very long paths!"""
    deep_root = tmp_path / ("long_segment_" * 14)
    deep_root.mkdir(parents=True, exist_ok=True)
    env = _make_base_env(deep_root, monkeypatch=monkeypatch)
    base_cfg: MonthlyDirectConfig = env["config"]
    # Add multiple very long sibling paths so recovery_command easily exceeds 1,950 chars!
    long_sibs = []
    for i in range(6):
        p = env["outside"] / f"sibling_{i}_{'x' * 120}"
        p.mkdir(parents=True, exist_ok=True, mode=0o700)
        long_sibs.append(p)
    cfg = MonthlyDirectConfig(
        **{
            **base_cfg.__dict__,
            "sibling_runs_roots": tuple(long_sibs),
            "no_shadow_runs": False,
        }
    )
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-s3long"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_s3", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth = _write_auth_file(
        tmp_path / "auth_s3.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        cohort_id=cohort,
        grant_id="grant-r4s3-9090909090",
    )

    rec_cmd = format_supervise_recovery_command(cfg, cohort_id=cohort, kind="oof", target="formal")
    assert len(rec_cmd) > 1950, f"Expected long recovery_cmd > 1950 chars for test, got {len(rec_cmd)}"

    discord = FakeDiscord()
    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=_make_real_adapter_factory(popen_fn=lambda cmd, **kw: _fake_proc(75901)),
            supervisor_spawner=lambda *a, **kw: (_ for _ in ()).throw(
                MonthlyDirectError("supervisor_start_failed", "supervisor_lock_timeout")
            ),
            discord_notifier=discord,
        )
    assert discord.messages
    for msg in discord.messages:
        assert len(msg) <= DISCORD_SAFE_MAX_CHARS, f"Discord message exceeded {DISCORD_SAFE_MAX_CHARS}: {len(msg)}"
        assert len(msg) < 1950
    assert any("Colab 仍在執行中" in m and "recovery_command" in m for m in discord.messages)
    assert not any("啟動失敗" in m for m in discord.messages)


def test_r4_s4_status_returns_nonzero_when_phase_is_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Suggestion 4: `status` returns ok=False and CLI exit code 1 when persisted stage is `failed`."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    rk = "rk-r4-s4-failed"
    rdir = run_dir_for(cfg.runs_root, rk)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_monthly_state(
        rdir,
        {
            "run_key": rk,
            "cohort_id": "active8-oof-r33-2027-01-03-s4",
            "request_kind": "oof",
            "target": "formal",
            "phase": "failed",
            "last_detail": "boom_failed",
            "worker_pid": None,
            "supervisor_pid": None,
        },
        now_utc=FIXED_NOW,
    )
    st = get_status(cfg, run_key=rk, now_utc=FIXED_NOW, pid_alive_fn=lambda _p: False)
    assert st["ok"] is False
    assert st["stage"] == "failed"
    assert any(e.startswith("run_failed") for e in st["errors"])

    rc = cli_main(
        [
            "status",
            "--runs-root",
            str(cfg.runs_root),
            "--repo-root",
            str(cfg.repo_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--run-key",
            rk,
        ]
    )
    assert rc == 1
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False


# ---------------------------------------------------------------------------
# SA Ruling #5 (Post-PR-#1027 Merge): 14-Case Shadow Folder Parity & Full Shadow Flow
# ---------------------------------------------------------------------------


def test_r4_14_case_shadow_folder_parity_preflight_vs_real_runner_after_pr1027_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify ALL 14 shadow folder cases give IDENTICAL verdict in preflight, ledger scan, and R33ColabRunner.run()."""
    env = _make_base_env(tmp_path / "md", no_shadow_runs=False, monkeypatch=monkeypatch)
    base_md_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]
    cohort_id = "active8-oof-r33-2027-01-03-par14"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx14", cohort_id=cohort_id, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0,)
    )
    _seed_oof_gcs_request(bucket, fx)

    repo, sha = _make_mini_git_repo(tmp_path / "runner_repo")
    runner_cfg_base, stage_items = _make_config_and_inputs(
        tmp_path / "runner_ws",
        repo=repo,
        producer_sha=sha,
        run_key="rk-runner-par14",
        stage="monthly_oof",
    )

    def _mk(name: str) -> Path:
        p = env["outside"] / f"case14_{name}"
        p.mkdir(parents=True, exist_ok=True, mode=0o700)
        return p

    def _write_settled_session(parent: Path, rk_name: str, cu: float, ym: str = "2027-01") -> None:
        c = parent / rk_name
        c.mkdir(parents=True, exist_ok=True, mode=0o700)
        (c / "session_state.json").write_text(
            json.dumps(
                {
                    "run_key": rk_name,
                    "stage": "monthly_oof",
                    "cumulative_cu": cu,
                    "monthly_cu": {ym: cu},
                    "active_session": None,
                    "pending_session": None,
                    "unconfirmed_vm": None,
                    "vm_verification_status": "confirmed",
                }
            ),
            encoding="utf-8",
        )

    # 6 ALLOWED cases:
    c1_empty = _mk("01_empty")

    c2_prep = _mk("02_prepare_only")
    (c2_prep / "rk_prep").mkdir(mode=0o700)
    atomic_write_json_0600(c2_prep / "rk_prep" / "prepare_status.json", {"stage": "prepared"})

    c3_normal = _mk("03_normal")
    _write_settled_session(c3_normal, "rk_norm", 35.0)

    c4_old_plus_prep = _mk("04_old_plus_prep")
    _write_settled_session(c4_old_plus_prep, "rk_old", 25.0)
    (c4_old_plus_prep / "rk_prep2").mkdir(mode=0o700)
    atomic_write_json_0600(c4_old_plus_prep / "rk_prep2" / "prepare_status.json", {"stage": "prepared"})

    c5_prev_month = _mk("05_prev_month")
    _write_settled_session(c5_prev_month, "rk_dec", 180.0, ym="2026-12")

    c6_junk_file = _mk("06_junk_file_only")
    (c6_junk_file / "notes.txt").write_text("loose junk file", encoding="utf-8")

    # 8 BLOCKED cases:
    c7_boot_run_json = _mk("07_boot_run_json_missing_state")
    (c7_boot_run_json / "rk_b1").mkdir(mode=0o700)
    (c7_boot_run_json / "rk_b1" / "run.json").write_text('{"run_key":"rk_b1"}', encoding="utf-8")

    c8_boot_cu_ledger = _mk("08_boot_cu_ledger_missing_state")
    (c8_boot_cu_ledger / "rk_b2").mkdir(mode=0o700)
    atomic_write_json_0600(c8_boot_cu_ledger / "rk_b2" / "prepare_status.json", {"stage": "prepared"})
    (c8_boot_cu_ledger / "rk_b2" / "cu_ledger.jsonl").write_text('{"event":"x"}\n', encoding="utf-8")

    c9_boot_poller = _mk("09_boot_poller_missing_state")
    (c9_boot_poller / "rk_b3" / "poller_sessions" / "s1").mkdir(parents=True, mode=0o700)
    atomic_write_json_0600(c9_boot_poller / "rk_b3" / "prepare_status.json", {"stage": "prepared"})

    c10_consumed_no_launch = _mk("10_consumed_no_launch_mds")
    (c10_consumed_no_launch / "rk_b4").mkdir(mode=0o700)
    atomic_write_json_0600(c10_consumed_no_launch / "rk_b4" / "prepare_status.json", {"stage": "prepared"})
    atomic_write_json_0600(c10_consumed_no_launch / "rk_b4" / "monthly_direct_state.json", {"phase": "failed"})

    c11_unknown_dir = _mk("11_unknown_dir")
    (c11_unknown_dir / "random_subdir").mkdir(mode=0o700)
    (c11_unknown_dir / "random_subdir" / "foo.txt").write_text("hi", encoding="utf-8")

    c12_open_session = _mk("12_open_session")
    (c12_open_session / "rk_open").mkdir(mode=0o700)
    (c12_open_session / "rk_open" / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "rk_open",
                "stage": "monthly_oof",
                "cumulative_cu": 10.0,
                "monthly_cu": {"2027-01": 10.0},
                "active_session": {"session_name": "live-sess"},
                "pending_session": None,
            }
        ),
        encoding="utf-8",
    )

    c13_corrupt_state = _mk("13_corrupt_state")
    (c13_corrupt_state / "rk_corrupt").mkdir(mode=0o700)
    (c13_corrupt_state / "rk_corrupt" / "session_state.json").write_text("{bad json", encoding="utf-8")

    c14_cu_exceeded = _mk("14_monthly_cu_exceeded")
    _write_settled_session(c14_cu_exceeded, "rk_huge", 1250.0)

    cases = [
        ("01_empty", c1_empty, True, 0.0),
        ("02_prepare_only", c2_prep, True, 0.0),
        ("03_normal", c3_normal, True, 35.0),
        ("04_old_plus_prep", c4_old_plus_prep, True, 25.0),
        ("05_prev_month", c5_prev_month, True, 0.0),
        ("06_junk_file_only", c6_junk_file, True, 0.0),
        ("07_boot_run_json", c7_boot_run_json, False, None),
        ("08_boot_cu_ledger", c8_boot_cu_ledger, False, None),
        ("09_boot_poller", c9_boot_poller, False, None),
        ("10_consumed_no_launch", c10_consumed_no_launch, False, None),
        ("11_unknown_dir", c11_unknown_dir, False, None),
        ("12_open_session", c12_open_session, False, None),
        ("13_corrupt_state", c13_corrupt_state, False, None),
        ("14_cu_exceeded", c14_cu_exceeded, False, None),
    ]

    for label, sib_dir, expected_ok, expected_cu in cases:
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

        case_boot_ledger = tmp_path / f"bl_{label}.jsonl"
        case_boot_ledger.write_text("", encoding="utf-8")
        os.chmod(case_boot_ledger, 0o600)
        r_cfg = RunnerConfig(
            **{
                **runner_cfg_base.__dict__,
                "runs_root": tmp_path / f"rr_{label}",
                "sibling_runs_roots": (sib_dir,),
                "boot_attempts_ledger": case_boot_ledger,
            }
        )
        clock = FakeClock(FIXED_NOW.timestamp())
        transport = FakeColabTransport(default_shim_sha256=r_cfg.shim_sha256, default_producer_sha=sha)
        runner_exec = R33ColabRunner(
            r_cfg, transport, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc
        )
        runner_ok = True
        try:
            runner_exec.run(
                auth_grant=_make_grant(r_cfg, f"g14-{label}"),
                stage_items=stage_items,
                session_name=f"sv14-{label}",
            )
        except (SiblingRunsRootError, MonthlyCuBudgetExceededError):
            runner_ok = False
            assert transport.new_calls == [], f"{label}: runner must NOT boot on blocked sibling!"

        assert rep.ok is expected_ok, f"{label}: preflight ok={rep.ok}, errors={rep.errors}"
        assert runner_ok is expected_ok, f"{label}: runner ok={runner_ok} != preflight ok={rep.ok}"
        if expected_ok and expected_cu is not None:
            assert rep.cu_plan.jan_used_cu == expected_cu, f"{label}: CU mismatch"


def test_r4_full_shadow_oof_and_full_fit_flow_after_pr1027_merge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Full shadow OOF + full-fit E2E (preflight -> prepare -> start -> status -> supervise -> publish -> readback)
    verified after merging PR #1027 `d2280a0de`, asserting 0 writes outside shadow prefix!"""
    env = _make_base_env(tmp_path / "sh", target_is_shadow=True, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "shadow-2027-01-r4e2e"
    shadow_prefix = f"shadow/{cohort}"

    # 1. Shadow OOF (request placed under shadow prefix)
    oof_fx = build_oof_outbox_fixture(
        tmp_path / "fx_oof", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100, window_ids=(0, 1)
    )
    orig_oof_path, oof_sha, oof_rk = _seed_oof_gcs_request(bucket, oof_fx)
    oof_req_path = f"{shadow_prefix}/{orig_oof_path}"
    bucket.put_json(oof_req_path, oof_fx["oof_request"])
    bucket.write_calls.clear()

    pre_oof = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        request_path_override=oof_req_path,
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre_oof.ok, pre_oof.errors
    prep_oof = run_prepare(
        cfg, gcs_store=store, cohort_id=cohort, kind="oof", target="shadow",
        request_path_override=oof_req_path, now_fn=lambda: FIXED_NOW,
    )
    assert prep_oof.ok
    auth_oof = _write_auth_file(
        tmp_path / "auth_sh_oof.json",
        request_sha256=oof_sha,
        run_key=oof_rk,
        kind="oof",
        target="shadow",
        cohort_id=cohort,
        grant_id="grant-sh-oof-r4e2e00001",
    )

    def _on_oof(acfg: Any, req: Any, grant: Any, sid: str) -> None:
        _materialize_fake_vm_outputs(
            run_dir_for(cfg.runs_root, req.run_key),
            fixture_outbox=oof_fx["outbox_dir"],
            vm_manifest=oof_fx["vm_manifest"],
            lock_sha=env["lock_sha"],
        )

    adapters_oof: list[FakeDetachedAdapter] = []
    res_oof = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth_oof,
        execute=True,
        request_path_override=oof_req_path,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: (adapters_oof.append(FakeDetachedAdapter(acfg, on_start=_on_oof)), adapters_oof[-1])[1],
        supervisor_spawner=lambda *a, **kw: (76101, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res_oof.ok
    loaded_oof = load_and_verify_request(store, cohort_id=cohort, kind="oof", request_path_override=oof_req_path)
    sup_oof = MonthlyDirectSupervisor(
        cfg,
        request=loaded_oof.request,
        target="shadow",
        shadow_prefix=shadow_prefix,
        adapter=adapters_oof[0],  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW + timedelta(hours=1)),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW + timedelta(hours=1),
    )
    assert sup_oof.run_loop(poll_interval_s=0.0, max_cycles=1)[0].status == "completed"
    pub_oof = run_publish(
        cfg,
        run_key=oof_rk,
        upload=True,
        bucket=bucket,
        gcs_store=store,
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
    )
    assert pub_oof.ok and not pub_oof.dry_run and len(pub_oof.publish_result.uploaded_targets) > 0
    rb_oof = run_shadow_readback(shadow_prefix=shadow_prefix, cohort_id=cohort, kind="oof", repo_root=REPO_ROOT, bucket=bucket)
    assert rb_oof.ok

    # 2. Shadow full-fit (request placed under shadow prefix)
    ff_fx = build_full_fit_outbox_fixture(
        tmp_path / "fx_ff", cohort_id=cohort, producer_sha=PRODUCER_SHA, runtime=RUNTIME_A100
    )
    writes_before_ff_seed = list(bucket.write_calls)
    orig_ff_path, ff_sha, ff_rk = _seed_full_fit_gcs_request(
        bucket, ff_fx, created_at="2027-01-03T02:00:00+00:00"
    )
    ff_req_path = f"{shadow_prefix}/{orig_ff_path}"
    bucket.put_json(ff_req_path, ff_fx["full_fit_request"])
    # Restore write_calls to exclude test fixture seeding writes (we only assert production code writes).
    bucket.write_calls[:] = writes_before_ff_seed
    pre_ff = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="full_fit",
        target="shadow",
        request_path_override=ff_req_path,
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre_ff.ok, pre_ff.errors
    prep_ff = run_prepare(
        cfg, gcs_store=store, cohort_id=cohort, kind="full_fit", target="shadow",
        request_path_override=ff_req_path, now_fn=lambda: FIXED_NOW,
    )
    assert prep_ff.ok
    auth_ff = _write_auth_file(
        tmp_path / "auth_sh_ff.json",
        request_sha256=ff_sha,
        run_key=ff_rk,
        kind="full_fit",
        target="shadow",
        cohort_id=cohort,
        grant_id="grant-sh-ff-r4e2e00002",
        answered_at=(FIXED_NOW - timedelta(minutes=2)).isoformat(),
        answer="go shadow ff",
    )

    def _on_ff(acfg: Any, req: Any, grant: Any, sid: str) -> None:
        _materialize_fake_vm_outputs(
            run_dir_for(cfg.runs_root, req.run_key),
            fixture_outbox=ff_fx["outbox_dir"],
            vm_manifest=ff_fx["vm_manifest"],
            lock_sha=env["lock_sha"],
        )

    adapters_ff: list[FakeDetachedAdapter] = []
    res_ff = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="full_fit",
        authorization_file=auth_ff,
        execute=True,
        request_path_override=ff_req_path,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: (adapters_ff.append(FakeDetachedAdapter(acfg, on_start=_on_ff)), adapters_ff[-1])[1],
        supervisor_spawner=lambda *a, **kw: (76102, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res_ff.ok
    loaded_ff = load_and_verify_request(store, cohort_id=cohort, kind="full_fit", request_path_override=ff_req_path)
    sup_ff = MonthlyDirectSupervisor(
        cfg,
        request=loaded_ff.request,
        target="shadow",
        shadow_prefix=shadow_prefix,
        adapter=adapters_ff[0],  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW + timedelta(hours=1)),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW + timedelta(hours=1),
    )
    assert sup_ff.run_loop(poll_interval_s=0.0, max_cycles=1)[0].status == "completed"
    pub_ff = run_publish(
        cfg,
        run_key=ff_rk,
        upload=True,
        bucket=bucket,
        gcs_store=store,
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
    )
    assert pub_ff.ok and not pub_ff.dry_run and len(pub_ff.publish_result.uploaded_targets) > 0
    rb_ff = run_shadow_readback(shadow_prefix=shadow_prefix, cohort_id=cohort, kind="full_fit", repo_root=REPO_ROOT, bucket=bucket)
    assert rb_ff.ok

    # STRICT E1: ZERO writes outside shadow prefix!
    formal_writes = [p for p in bucket.write_calls if not p.startswith(f"{shadow_prefix}/")]
    assert formal_writes == [], f"Shadow flow wrote outside shadow prefix: {formal_writes}"
