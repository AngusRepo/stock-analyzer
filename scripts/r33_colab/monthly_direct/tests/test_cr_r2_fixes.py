"""Comprehensive CR r1 + SA Ruling #2/#3/#4/#5 test suite for Card #1042 (`monthly_direct`).

Covers:
- 必修 1: Supervisor resilience (transient 503 + consecutive-failure Discord alert), accurate `status`
  liveness (supervisor & worker PID), detached `supervise` CLI default + `--foreground`.
- 必修 2: Reuse SHA-verified `prepare` files (0 re-downloads after grant), downloads moved BEFORE
  grant consumption, `start_session` error & SIGHUP cleanup (failed state + failed heartbeat + Discord).
- 必修 3: Forward ALL CLI args to supervisor + wait until supervisor acquires fcntl lock (real subprocess!).
- 必修 4: 5 pre-boot validation checks in `preflight.py` (each failure mode + all 5 simultaneous).
- 必修 5: Fail-closed `extract_request_created_at` for formal OOF requests without `created_at`.
- 必修 6: `publish` CLI re-fetches missing `request.json` from storage & verifies SHA-256.
- 必修 7: Formal mode requires `--sibling-runs-root` or `--no-shadow-runs` + prepare-only sibling subdirs.
- SA Ruling #2: 建議 1 (mode vs prior run in preflight/dry-run), 建議 2 (answer fingerprint + fixed formal
  consumed-grants dir), 建議 3 (resume lower CU cap), 建議 4 (`c3_worker` shadow heartbeat fail-closed),
  建議 5 (`publish` failure Discord + structured conflict error code).
- SA Ruling #4: A100 equivalence table guard (`official_repo` vs `shadow_override` + SHA-256 stamp).
- SA Ruling #5: Standalone strictly read-only `shadow-readback` tool (OOF + full-fit, match + tamper + 0 writes).
- SA Ruling #3: All 7 missed behavioral mutation kills.
"""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts.r33_colab.monthly_direct import cli as md_cli_mod
from scripts.r33_colab.monthly_direct import config as md_config_mod
from scripts.r33_colab.monthly_direct.auth import (
    AuthorizationValidationError,
    GrantAlreadyConsumedError,
    extract_request_created_at,
    load_and_validate_authorization,
)
from scripts.r33_colab.monthly_direct.cli import main as cli_main
from scripts.r33_colab.monthly_direct.config import (
    MonthlyDirectConfig,
    MonthlyDirectError,
    derive_shadow_prefix,
)
from scripts.r33_colab.monthly_direct.heartbeat import MonthlyHeartbeatClient
from scripts.r33_colab.monthly_direct.preflight import load_and_verify_request, run_preflight
from scripts.r33_colab.monthly_direct.prepare import run_prepare
from scripts.r33_colab.monthly_direct.publish import (
    MonthlyPublishConflictError,
    PublishVerificationError,
    run_publish,
)
from scripts.r33_colab.monthly_direct.shadow_readback import run_shadow_readback
from scripts.r33_colab.monthly_direct.start import (
    _default_spawn_supervisor,
    build_supervisor_command,
    run_start,
)
from scripts.r33_colab.monthly_direct.state import (
    SupervisorLock,
    is_supervisor_lock_held,
    monthly_state_path,
    read_monthly_state,
    read_target_lock,
    run_dir_for,
    saved_inputs_dir,
    write_monthly_state,
    write_or_verify_target_lock,
)
from scripts.r33_colab.monthly_direct.supervisor import MonthlyDirectSupervisor, get_status
from scripts.r33_colab.monthly_direct.tests.test_monthly_direct import (
    FIXED_NOW,
    PRODUCER_SHA,
    RUNTIME_A100,
    SENTINEL_BUCKET,
    SENTINEL_PROJECT,
    SENTINEL_WEBHOOK,
    SHIM_SHA,
    FakeDetachedAdapter,
    FakeDiscord,
    FakeGcsBucket,
    FakeGcsStore,
    _make_base_env,
    _make_secure_file,
    _materialize_fake_vm_outputs,
    _ok_adc,
    _ok_colab,
    _ok_pkgs,
    _seed_full_fit_gcs_request,
    _seed_oof_gcs_request,
    _write_auth_file,
)
from scripts.r33_colab.poller.auth_store import derive_run_key
from scripts.r33_colab.poller.c3_adapter import DetachedC3RunnerAdapter, atomic_write_json_0600
from scripts.r33_colab.poller.c3_worker import execute_job_spec
from scripts.r33_colab.poller.poller import ExternalRequest, RunnerStatus, compute_request_sha256
from scripts.r33_colab.verify_publish.tests.conftest import (
    build_full_fit_outbox_fixture,
    build_oof_outbox_fixture,
)


@pytest.fixture(autouse=True)
def _isolate_r2_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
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
# 必修 1: Supervisor resilience + accurate `status` + detached `supervise`
# ---------------------------------------------------------------------------


def test_m1_supervisor_survives_transient_503_and_alerts_on_consecutive_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-m1"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_m1",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")

    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": cohort_id,
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": FIXED_NOW.isoformat(),
            "phase": "running",
            "active_session_id": "sess-m1-a",
        },
        now_utc=FIXED_NOW,
    )

    # Part A: Tick 1 running, Tick 2 GCS 503 during heartbeat, Tick 3 recovers & completes!
    class FlakyHbStore:
        def __init__(self, inner: FakeGcsStore, fail_calls: set[int]) -> None:
            self._inner = inner
            self._fail_calls = set(fail_calls)
            self.write_count = 0

        def write_json(self, path: str, payload: dict[str, Any]) -> None:
            self.write_count += 1
            if self.write_count in self._fail_calls:
                raise RuntimeError("503 Service Unavailable")
            self._inner.write_json(path, payload)

        def read_json(self, path: str) -> dict[str, Any] | None:
            return self._inner.read_json(path)

    flaky_store = FlakyHbStore(gcs_store, fail_calls={2})
    ad_a = FakeDetachedAdapter(
        cfg.build_c3_adapter_config(target="formal"),
        poll_statuses=[
            RunnerStatus(session_id="sess-m1-a", status="running", detail="tick1", cu_used=1.0),
            RunnerStatus(session_id="sess-m1-a", status="running", detail="tick2", cu_used=2.0),
            RunnerStatus(session_id="sess-m1-a", status="completed", detail="tick3", cu_used=3.0),
        ],
    )
    discord_a = FakeDiscord()
    sup_a = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=ad_a,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(flaky_store, now_fn=lambda: FIXED_NOW),
        discord_notifier=discord_a,
        now_fn=lambda: FIXED_NOW,
        sleep_fn=lambda _s: None,
    )
    cycles_a = sup_a.run_loop(poll_interval_s=0.0, max_cycles=5)
    assert [c.status for c in cycles_a] == ["running", "error", "completed"]
    assert "503" in cycles_a[1].detail
    assert any("執行完成" in m for m in discord_a.messages)

    # Part B: 3 consecutive 503 failures -> sends Discord alert while staying alive, Tick 4 recovers!
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": cohort_id,
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": FIXED_NOW.isoformat(),
            "phase": "running",
            "active_session_id": "sess-m1-b",
        },
        now_utc=FIXED_NOW,
    )
    flaky_b = FlakyHbStore(gcs_store, fail_calls={1, 2, 3})
    ad_b = FakeDetachedAdapter(
        cfg.build_c3_adapter_config(target="formal"),
        poll_statuses=[
            RunnerStatus(session_id="sess-m1-b", status="running", detail="t1", cu_used=1.0),
            RunnerStatus(session_id="sess-m1-b", status="running", detail="t2", cu_used=1.0),
            RunnerStatus(session_id="sess-m1-b", status="running", detail="t3", cu_used=1.0),
            RunnerStatus(session_id="sess-m1-b", status="completed", detail="t4", cu_used=4.0),
        ],
    )
    discord_b = FakeDiscord()
    sup_b = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=ad_b,  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(flaky_b, now_fn=lambda: FIXED_NOW),
        discord_notifier=discord_b,
        now_fn=lambda: FIXED_NOW,
        sleep_fn=lambda _s: None,
    )
    cycles_b = sup_b.run_loop(poll_interval_s=0.0, max_cycles=5, consecutive_failure_alert_threshold=3)
    assert [c.status for c in cycles_b] == ["error", "error", "error", "completed"]
    assert any("連續失敗 3 次" in m for m in discord_b.messages)
    assert any("執行完成" in m for m in discord_b.messages)


def test_m1_status_fails_when_supervisor_or_worker_dead_in_starting_or_running(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    run_key = "rk-m1-status"
    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)

    sid = "sess-m1-st"
    atomic_write_json_0600(
        rdir / "poller_sessions" / sid / "status.json",
        {"status": "running", "pid": 88002, "pid_started_at": "boot-t1", "cu_used": 1.5},
    )
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": "cohort-m1",
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": FIXED_NOW.isoformat(),
            "phase": "running",
            "active_session_id": sid,
            "supervisor_pid": 88001,
            "supervisor_pid_started_at": "boot-t1",
        },
        now_utc=FIXED_NOW,
    )

    # Both alive -> ok=True
    st_ok = get_status(
        cfg,
        run_key=run_key,
        now_utc=FIXED_NOW,
        pid_alive_fn=lambda pid: pid in {88001, 88002},
        pid_start_time_fn=lambda _pid: "boot-t1",
    )
    assert st_ok["ok"] is True
    assert st_ok["errors"] == []

    # Supervisor dead while running -> ok=False with supervisor_dead
    st_sup_dead = get_status(
        cfg,
        run_key=run_key,
        now_utc=FIXED_NOW,
        pid_alive_fn=lambda pid: pid in {88002},
        pid_start_time_fn=lambda _pid: "boot-t1",
    )
    assert st_sup_dead["ok"] is False
    assert any(e.startswith("supervisor_dead:") for e in st_sup_dead["errors"])

    # Worker dead while running -> ok=False with worker_dead
    st_wrk_dead = get_status(
        cfg,
        run_key=run_key,
        now_utc=FIXED_NOW,
        pid_alive_fn=lambda pid: pid in {88001},
        pid_start_time_fn=lambda _pid: "boot-t1",
    )
    assert st_wrk_dead["ok"] is False
    assert any(e.startswith("worker_dead:") for e in st_wrk_dead["errors"])

    # State=starting with dead worker -> ok=False
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": "cohort-m1",
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": FIXED_NOW.isoformat(),
            "phase": "starting",
            "active_session_id": sid,
            "supervisor_pid": 88001,
            "supervisor_pid_started_at": "boot-t1",
        },
        now_utc=FIXED_NOW,
    )
    st_starting_dead = get_status(
        cfg,
        run_key=run_key,
        now_utc=FIXED_NOW,
        pid_alive_fn=lambda pid: pid in {88001},
        pid_start_time_fn=lambda _pid: "boot-t1",
    )
    assert st_starting_dead["ok"] is False
    assert any(e.startswith("worker_dead:") for e in st_starting_dead["errors"])

    # Real CLI `status` returns non-zero exit code when PIDs are dead!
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


def test_m1_supervise_cli_detached_by_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-det"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_det",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, _, run_key = _seed_oof_gcs_request(bucket, fixture)
    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": cohort_id,
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": FIXED_NOW.isoformat(),
            "phase": "running",
            "active_session_id": "sess-det-active-1",
        },
        now_utc=FIXED_NOW,
    )

    captured_popen: dict[str, Any] = {}
    held_lock = SupervisorLock(rdir)

    def _fake_popen(cmd: list[str], **kwargs: Any) -> Any:
        captured_popen["cmd"] = list(cmd)
        captured_popen["kwargs"] = dict(kwargs)
        assert held_lock.acquire() is True

        class _Proc:
            pid = 42424

            def poll(self) -> None:
                return None

        return _Proc()

    try:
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
            popen_fn=_fake_popen,
        )
    finally:
        held_lock.release()

    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True
    assert out["detached"] is True
    assert out["supervisor_pid"] == 42424
    assert captured_popen["kwargs"]["start_new_session"] is True
    assert captured_popen["kwargs"]["stdin"] == subprocess.DEVNULL
    assert "--foreground" in captured_popen["cmd"]
    assert "--request-path" in captured_popen["cmd"]


# ---------------------------------------------------------------------------
# 必修 2: Reuse prepare files + downloads BEFORE grant + failure/SIGHUP cleanup
# ---------------------------------------------------------------------------


def test_m2_reuse_prepared_files_zero_redownload_after_grant(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]

    class CountingStore(FakeGcsStore):
        def __init__(self, b: FakeGcsBucket) -> None:
            super().__init__(b)
            self.download_calls: list[str] = []

        def download_to_path(self, path: str, dest: Path) -> bool:
            self.download_calls.append(path)
            return super().download_to_path(path, dest)

        def read_bytes(self, path: str) -> bytes | None:
            self.download_calls.append(path)
            return super().read_bytes(path)

    gcs_store = CountingStore(bucket)
    cohort_id = "active8-oof-r33-2027-01-03-reuse"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_reuse",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    prep = run_prepare(cfg, gcs_store=gcs_store, cohort_id=cohort_id, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    assert prep.ok
    assert len(gcs_store.download_calls) > 0
    gcs_store.download_calls.clear()

    auth_file = _write_auth_file(
        tmp_path / "auth_reuse.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-reuse-1111222233",
    )

    class _FakeProc:
        pid = 55111

    def _real_adapter_with_fake_popen(acfg: Any, **kw: Any) -> DetachedC3RunnerAdapter:
        return DetachedC3RunnerAdapter(
            acfg,
            gcs_store=gcs_store,
            bucket_names=kw.get("bucket_names", ()),
            popen_fn=lambda *a, **k: _FakeProc(),
            pid_alive_fn=lambda _p: True,
            now_fn=lambda: FIXED_NOW,
        )

    res = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth_file,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=_real_adapter_with_fake_popen,
        supervisor_spawner=lambda *a, **kw: (55112, "boot-t1"),
        discord_notifier=FakeDiscord(),
    )
    assert res.ok
    # ZERO downloads happened during `start --execute` because prepared SHA-verified files were reused!
    assert gcs_store.download_calls == []


def test_m2_download_failure_leaves_grant_unused_and_zero_heartbeat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]

    class FailingDownloadStore(FakeGcsStore):
        def __init__(self, b: FakeGcsBucket) -> None:
            super().__init__(b)
            self.fail_downloads = True

        def download_to_path(self, path: str, dest: Path) -> bool:
            if self.fail_downloads and path.endswith(".parquet"):
                raise RuntimeError("gcs_503_download_failed")
            return super().download_to_path(path, dest)

    gcs_store = FailingDownloadStore(bucket)
    cohort_id = "active8-oof-r33-2027-01-03-dlfail"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_dlfail",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    bucket.write_calls.clear()

    auth_file = _write_auth_file(
        tmp_path / "auth_dlfail.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-dlfail-4455667788",
    )
    boots: list[str] = []
    with pytest.raises(RuntimeError, match="gcs_503_download_failed"):
        run_start(
            cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_file,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=lambda *a: boots.append("boot")),
            supervisor_spawner=lambda *a, **kw: (55200, "s"),
            discord_notifier=FakeDiscord(),
        )

    assert boots == []
    assert bucket.write_calls == []  # ZERO formal heartbeat written!
    # Grant is STILL unused -> once download recovers, exact same auth file succeeds!
    gcs_store.fail_downloads = False
    res_ok = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth_file,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=lambda *a: boots.append("boot")),
        supervisor_spawner=lambda *a, **kw: (55201, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res_ok.ok
    assert boots == ["boot"]


def test_m2_start_session_error_and_sighup_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-ssfail"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_ssfail",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    # Case A: start_session raises uncertain RuntimeError at spawn boundary (SA Ruling #3) ->
    # NEVER report `failed` / `啟動失敗`; treat as `running_without_supervisor` and keep grant consumed!
    auth_a = _write_auth_file(
        tmp_path / "auth_ssfail.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-ssfail-1212121212",
    )
    discord_a = FakeDiscord()

    class ExplodingAdapter:
        def start_session(self, request: ExternalRequest, grant: Any, **kw: Any) -> Any:
            raise RuntimeError("ambiguous_spawn_error:boom")

    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_a,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda *a, **kw: ExplodingAdapter(),
            supervisor_spawner=lambda *a, **kw: (None, None),
            discord_notifier=discord_a,
        )
    rdir = run_dir_for(cfg.runs_root, run_key)
    st = read_monthly_state(rdir)
    assert st is not None and st["phase"] == "running_without_supervisor"
    assert st.get("active_session_id")
    hb = gcs_store.read_json(f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json")
    assert hb is not None and hb["stage"] == "oof_authorized"
    assert any("Colab 仍在執行中" in m for m in discord_a.messages)
    assert not any("啟動失敗" in m for m in discord_a.messages)

    # Case B: SIGHUP before grant -> grant untouched & ZERO heartbeat written!
    env_b = _make_base_env(tmp_path / "b", monkeypatch=monkeypatch)
    cfg_b: MonthlyDirectConfig = env_b["config"]
    bucket_b: FakeGcsBucket = env_b["bucket"]

    class SighupOnDownloadStore(FakeGcsStore):
        def download_to_path(self, path: str, dest: Path) -> bool:
            os.kill(os.getpid(), signal.SIGHUP)
            return super().download_to_path(path, dest)

    store_b = SighupOnDownloadStore(bucket_b)
    _, req_sha_b, run_key_b = _seed_oof_gcs_request(bucket_b, copy.deepcopy(fixture))
    bucket_b.write_calls.clear()
    auth_b = _write_auth_file(
        tmp_path / "auth_sighup_pre.json",
        request_sha256=req_sha_b,
        run_key=run_key_b,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-huppre-3434343434",
        answered_at=(FIXED_NOW - timedelta(minutes=2)).isoformat(),
        answer="go pre hup",
    )
    with pytest.raises(MonthlyDirectError, match="start_interrupted_before_grant"):
        run_start(
            cfg_b,
            gcs_store=store_b,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_b,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
            supervisor_spawner=lambda *a, **kw: (None, None),
            discord_notifier=FakeDiscord(),
        )
    assert bucket_b.write_calls == []
    # Grant was NOT consumed -> can still run cleanly with normal store!
    res_b = run_start(
        cfg_b,
        gcs_store=FakeGcsStore(bucket_b),
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth_b,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
        supervisor_spawner=lambda *a, **kw: (55301, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res_b.ok

    # Case C: SIGHUP at/during spawn (inside start_session, SA Ruling #3) ->
    # MUST treat as `running_without_supervisor` (NEVER `failed`/`啟動失敗`), preserve session_id & grant consumed!
    env_c = _make_base_env(tmp_path / "c", monkeypatch=monkeypatch)
    cfg_c: MonthlyDirectConfig = env_c["config"]
    bucket_c: FakeGcsBucket = env_c["bucket"]
    store_c = FakeGcsStore(bucket_c)
    _, req_sha_c, run_key_c = _seed_oof_gcs_request(bucket_c, copy.deepcopy(fixture))
    auth_c = _write_auth_file(
        tmp_path / "auth_sighup_post.json",
        request_sha256=req_sha_c,
        run_key=run_key_c,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-huppost-5656565656",
        answered_at=(FIXED_NOW - timedelta(minutes=1)).isoformat(),
        answer="go post hup",
    )
    discord_c = FakeDiscord()

    class SighupAdapter:
        def start_session(self, request: ExternalRequest, grant: Any, **kw: Any) -> Any:
            os.kill(os.getpid(), signal.SIGHUP)

    with pytest.raises(MonthlyDirectError, match="running_without_supervisor"):
        run_start(
            cfg_c,
            gcs_store=store_c,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_c,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda *a, **kw: SighupAdapter(),
            supervisor_spawner=lambda *a, **kw: (None, None),
            discord_notifier=discord_c,
        )
    st_c = read_monthly_state(run_dir_for(cfg_c.runs_root, run_key_c))
    assert st_c is not None and st_c["phase"] == "running_without_supervisor"
    assert st_c.get("active_session_id")
    hb_c = store_c.read_json(f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json")
    assert hb_c is not None and hb_c["stage"] == "oof_authorized"
    assert any("Colab 仍在執行中" in m for m in discord_c.messages)
    assert not any("啟動失敗" in m for m in discord_c.messages)


# ---------------------------------------------------------------------------
# 必修 3: Forward ALL CLI args to supervisor + wait until supervisor acquires lock
# ---------------------------------------------------------------------------


def test_m3_forward_all_cli_args_and_real_subprocess_lock_acquisition(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    base_cfg: MonthlyDirectConfig = env["config"]
    custom_req_path = "custom_dir/nested/special_oof_request.json"
    shadow_cfg = MonthlyDirectConfig(
        **{
            **base_cfg.__dict__,
            "public_api_session_cu_cap": 355.0,
        }
    )

    cmd = build_supervisor_command(
        shadow_cfg,
        cohort_id="shadow-2027-01",
        kind="oof",
        target="shadow",
        request_path=custom_req_path,
        foreground=True,
    )
    assert "--foreground" in cmd
    assert cmd[cmd.index("--request-path") + 1] == custom_req_path
    assert cmd[cmd.index("--colab-bin") + 1] == shadow_cfg.colab_bin
    assert cmd[cmd.index("--public-api-session-cu-cap") + 1] == "355.0"
    assert "--equivalence-table" in cmd
    assert "--consumed-grants-dir" in cmd

    # Formal command MUST NOT forward --equivalence-table or --consumed-grants-dir!
    formal_cmd = build_supervisor_command(
        shadow_cfg,
        cohort_id="active8-oof-2027-01",
        kind="oof",
        target="formal",
        request_path=custom_req_path,
        foreground=True,
    )
    assert "--request-path" in formal_cmd
    assert "--equivalence-table" not in formal_cmd
    assert "--consumed-grants-dir" not in formal_cmd

    # Real subprocess supervisor acquires lock and stays alive!
    rdir = tmp_path / "real_subproc_run"
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    ready_marker = rdir / "args_seen.json"
    # Spawn a real detached Python process (using real subprocess.Popen) that acquires SupervisorLock!
    stub_script = tmp_path / "real_supervisor_stub.py"
    stub_script.write_text(
        "import json, sys, time\n"
        "from pathlib import Path\n"
        f"sys.path.insert(0, {str(REPO_ROOT)!r})\n"
        "from scripts.r33_colab.monthly_direct.state import SupervisorLock\n"
        f"Path({str(ready_marker)!r}).write_text(json.dumps(sys.argv[1:]))\n"
        f"lock = SupervisorLock(Path({str(rdir)!r}))\n"
        "assert lock.acquire()\n"
        "time.sleep(0.6)\n"
        "lock.release()\n",
        encoding="utf-8",
    )

    real_proc_holder: list[subprocess.Popen[Any]] = []

    def _real_detached_popen(orig_cmd: list[str], **kwargs: Any) -> subprocess.Popen[Any]:
        # Execute real Python subprocess passing the exact forwarded CLI args!
        p = subprocess.Popen(
            [sys.executable, str(stub_script), *orig_cmd[3:]],
            **kwargs,
        )
        real_proc_holder.append(p)
        return p

    sup_pid, _ = _default_spawn_supervisor(
        shadow_cfg,
        cohort_id="shadow-2027-01",
        kind="oof",
        target="shadow",
        run_key="rk-subproc",
        run_dir=rdir,
        request_path=custom_req_path,
        popen_fn=_real_detached_popen,
        wait_for_lock=True,
        lock_timeout_s=5.0,
    )
    assert sup_pid is not None
    assert is_supervisor_lock_held(rdir) is True
    forwarded_args = json.loads(ready_marker.read_text(encoding="utf-8"))
    assert "--request-path" in forwarded_args
    assert custom_req_path in forwarded_args
    # Wait for stub to finish cleanly
    real_proc_holder[0].wait(timeout=5.0)
    assert real_proc_holder[0].returncode == 0


def test_m3_supervisor_exits_immediately_triggers_failed_and_discord(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-supfail"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_supfail",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    auth = _write_auth_file(
        tmp_path / "auth_supfail.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-supfail-9090909090",
    )
    discord = FakeDiscord()

    def _dying_supervisor_spawner(c: MonthlyDirectConfig, **kw: Any) -> tuple[int | None, str | None]:
        return _default_spawn_supervisor(
            c,
            **kw,
            request_path=req_path,
            popen_fn=lambda _cmd, **pkw: subprocess.Popen([sys.executable, "-c", "import sys; sys.exit(1)"], **pkw),
            wait_for_lock=True,
            lock_timeout_s=3.0,
        )

    # CR r2 必修 3 / SA Ruling #4: Worker was already launched, so supervisor crash MUST NOT
    # mark state or formal heartbeat as `failed` or say `啟動失敗`! It MUST record
    # `running_without_supervisor` (「在跑，沒有看守」) and send Discord warning with `supervise` cmd!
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
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
            supervisor_spawner=_dying_supervisor_spawner,
            discord_notifier=discord,
        )

    st = read_monthly_state(run_dir_for(cfg.runs_root, run_key))
    assert st is not None and st["phase"] == "running_without_supervisor"
    assert st.get("status_zh") == "在跑，沒有看守"
    assert st.get("active_session_id")
    assert "supervise" in str(st.get("recovery_command") or "")
    hb = gcs_store.read_json(f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json")
    assert hb is not None and hb["stage"] != "oof_failed"
    assert any("在跑，沒有看守" in m and "supervise" in m for m in discord.messages)
    assert not any("啟動失敗" in m for m in discord.messages)


# ---------------------------------------------------------------------------
# 必修 4: 5 pre-boot validation checks in preflight.py (individual + simultaneous)
# ---------------------------------------------------------------------------


def test_m4_preflight_all_5_preboot_checks_individually_and_simultaneously(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    base_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-m4"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_m4",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _seed_oof_gcs_request(bucket, fixture)

    def _run(cfg: MonthlyDirectConfig) -> Any:
        return run_preflight(
            cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            target="formal",
            now_utc=FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )

    # Baseline passes all 5 checks.
    ok_rep = _run(base_cfg)
    assert ok_rep.ok, f"baseline failed: {ok_rep.errors}"
    assert all(v["ok"] is True for v in ok_rep.preboot_checks.values())

    # 1. Bad producer_source_sha
    cfg1 = MonthlyDirectConfig(**{**base_cfg.__dict__, "producer_source_sha": "f" * 40})
    r1 = _run(cfg1)
    assert not r1.ok
    assert r1.preboot_checks["producer_source_sha_code_tar"]["ok"] is False
    assert any("producer_source_sha_build_failed" in e for e in r1.errors)

    # 2. Bad shim_sha256
    cfg2 = MonthlyDirectConfig(**{**base_cfg.__dict__, "shim_sha256": "0" * 64})
    r2 = _run(cfg2)
    assert not r2.ok
    assert r2.preboot_checks["shim_sha256"]["ok"] is False
    assert any("shim_sha256_mismatch" in e for e in r2.errors)

    # 3. Missing image_id in lock receipt
    bad_lock_receipt = _make_secure_file(
        env["outside"] / "bad_lock_receipt.json",
        json.dumps({"lock_sha256": env["lock_sha"]}),
        mode=0o600,
    )
    cfg3 = MonthlyDirectConfig(**{**base_cfg.__dict__, "lock_receipt_path": bad_lock_receipt})
    r3 = _run(cfg3)
    assert not r3.ok
    assert r3.preboot_checks["lock_receipt_image_id"]["ok"] is False
    assert any("lock_receipt_image_id_invalid" in e for e in r3.errors)

    # 4. Missing quota project in secrets file
    bad_secrets = _make_secure_file(
        env["outside"] / "secrets_no_qp.json",
        json.dumps({"discord_webhook_url": SENTINEL_WEBHOOK, "gcs_models_bucket": SENTINEL_BUCKET}),
        mode=0o600,
    )
    cfg4 = MonthlyDirectConfig(**{**base_cfg.__dict__, "secrets_config_path": bad_secrets})
    r4 = _run(cfg4)
    assert not r4.ok
    assert r4.preboot_checks["secrets_quota_project"]["ok"] is False
    assert "secrets_quota_project_missing" in r4.errors

    # 5a. Card #1066 Item 4.1: Active CPU runtime in boot ledger MUST ALSO block preflight
    # (runner.py `_acquire_session_via_public_api` rejects ANY active runtime, including CPU!).
    cpu_ledger = _make_secure_file(
        env["outside"] / "ledger" / "cpu_only_ledger.jsonl",
        json.dumps(
            {
                "event": "boot_attempt",
                "attempt_id": "cpu-att-1",
                "ts_utc": (FIXED_NOW - timedelta(minutes=10)).isoformat(),
                "taipei_date": "2027-01-03",
                "google_day_date": "2027-01-02",
                "card_id": "cpu-card",
                "accelerator": "CPU",
                "transport": "public_api",
            }
        )
        + "\n",
        mode=0o600,
    )
    cfg5_cpu = MonthlyDirectConfig(**{**base_cfg.__dict__, "boot_attempts_ledger": cpu_ledger})
    r5_cpu = _run(cfg5_cpu)
    assert not r5_cpu.ok, "Active CPU runtime MUST block preflight (Card #1066 Item 4.1)"
    assert r5_cpu.preboot_checks["boot_ledger_active_runtimes"]["ok"] is False
    assert any("boot_ledger_active_runtime_conflict" in e for e in r5_cpu.errors)

    # 5b. Unclosed A100 runtime from another card BLOCKS preflight!
    active_a100_ledger = _make_secure_file(
        env["outside"] / "ledger" / "active_a100_ledger.jsonl",
        json.dumps(
            {
                "event": "boot_attempt",
                "attempt_id": "other-a100-att-1",
                "ts_utc": (FIXED_NOW - timedelta(minutes=10)).isoformat(),
                "taipei_date": "2027-01-03",
                "google_day_date": "2027-01-02",
                "card_id": "9999",
                "accelerator": "A100",
                "transport": "public_api",
            }
        )
        + "\n",
        mode=0o600,
    )
    cfg5 = MonthlyDirectConfig(**{**base_cfg.__dict__, "boot_attempts_ledger": active_a100_ledger})
    r5 = _run(cfg5)
    assert not r5.ok
    assert r5.preboot_checks["boot_ledger_active_runtimes"]["ok"] is False
    assert any("boot_ledger_active_a100_runtime_conflict" in e for e in r5.errors)

    # Simultaneous: ALL 5 failures reported in one preflight without stopping at first!
    cfg_all5 = MonthlyDirectConfig(
        **{
            **base_cfg.__dict__,
            "producer_source_sha": "f" * 40,
            "shim_sha256": "0" * 64,
            "lock_receipt_path": bad_lock_receipt,
            "secrets_config_path": bad_secrets,
            "boot_attempts_ledger": active_a100_ledger,
        }
    )
    r_all = _run(cfg_all5)
    assert not r_all.ok
    for check_key in (
        "producer_source_sha_code_tar",
        "shim_sha256",
        "lock_receipt_image_id",
        "secrets_quota_project",
        "boot_ledger_active_runtimes",
    ):
        assert r_all.preboot_checks[check_key]["ok"] is False, f"{check_key} should be reported failed"


# ---------------------------------------------------------------------------
# 必修 5: Formal OOF request without `created_at` (no silent bypass!)
# ---------------------------------------------------------------------------


def test_m5_formal_oof_request_without_created_at_dispatch_and_fail_closed(tmp_path: Path) -> None:
    cohort_id = "active8-oof-r33-2027-01-03-m5"
    # Realistic formal OOF request JSON with NO `created_at` field!
    req_payload: dict[str, Any] = {
        "cohort_id": cohort_id,
        "models": ["LightGBM", "ExtraTrees"],
        "windows": [{"window_id": 0, "train_start": "2020-01-01", "test_end": "2026-12-31"}],
        "prep_gcs_prefix": "prep/2027-01-03",
    }
    req_sha = compute_request_sha256(req_payload)
    req_payload["request_sha256"] = req_sha
    run_key = derive_run_key(cohort_id, "oof", req_sha)
    ext_req = ExternalRequest(
        cohort_id=cohort_id,
        request_kind="oof",
        request_path=f"walk_forward/oof_cohorts/{cohort_id}/oof_request.json",
        request_sha256=req_sha,
        run_key=run_key,
        candidate_models=("LightGBM", "ExtraTrees"),
        payload=req_payload,
    )
    dispatch_requested_at = "2027-01-03T02:00:00+00:00"
    dispatch_doc = {"status": "external_requested", "producer": "colab", "requested_at": dispatch_requested_at}

    # (a) Answer 3h BEFORE dispatch requested_at -> BLOCKED!
    auth_early = _write_auth_file(
        tmp_path / "auth_early.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-m5-early-1111222233",
        answered_at="2027-01-02T23:00:00+00:00",
    )
    with pytest.raises(AuthorizationValidationError, match="authorization_answered_before_request"):
        load_and_validate_authorization(
            auth_early,
            request=ext_req,
            now_utc=FIXED_NOW,
            dispatch_doc=dispatch_doc,
        )

    # (b) Missing BOTH dispatch requested_at AND storage creation time -> BLOCKED (fail closed, NEVER skipped)!
    auth_valid_time = _write_auth_file(
        tmp_path / "auth_after.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-m5-after-4444555566",
        answered_at="2027-01-03T02:15:00+00:00",
    )
    with pytest.raises(AuthorizationValidationError, match="request_created_at_missing"):
        load_and_validate_authorization(
            auth_valid_time,
            request=ext_req,
            now_utc=FIXED_NOW,
            dispatch_doc=None,
            storage_created_at=None,
        )

    # (c) Answer AFTER dispatch requested_at -> PASSES!
    ok_auth = load_and_validate_authorization(
        auth_valid_time,
        request=ext_req,
        now_utc=FIXED_NOW,
        dispatch_doc=dispatch_doc,
    )
    assert ok_auth.grant_id == "grant-m5-after-4444555566"

    # (d) Fallback to storage creation timestamp when dispatch.json has no requested_at!
    ok_from_storage = load_and_validate_authorization(
        auth_valid_time,
        request=ext_req,
        now_utc=FIXED_NOW,
        dispatch_doc={"status": "external_requested", "producer": "colab"},
        storage_created_at="2027-01-03T02:05:00+00:00",
    )
    assert ok_from_storage.grant_id == "grant-m5-after-4444555566"


# ---------------------------------------------------------------------------
# 必修 6: `publish` CLI re-fetches missing `request.json` from storage
# ---------------------------------------------------------------------------


def test_m6_publish_cli_refetches_missing_request_json_and_verifies_sha(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-m6"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_m6",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, _, run_key = _seed_oof_gcs_request(bucket, fixture)
    run_prepare(cfg, gcs_store=gcs_store, cohort_id=cohort_id, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    rdir = run_dir_for(cfg.runs_root, run_key)
    _materialize_fake_vm_outputs(
        rdir,
        fixture_outbox=fixture["outbox_dir"],
        vm_manifest=fixture["vm_manifest"],
        lock_sha=env["lock_sha"],
    )

    # Delete saved request.json -> CLI `publish` MUST open storage client, re-fetch, and verify SHA!
    saved_req_path = saved_inputs_dir(rdir) / "request.json"
    saved_req_path.unlink()
    assert not saved_req_path.exists()

    opened_storage = {"count": 0}

    def _fake_open(_cfg: MonthlyDirectConfig) -> tuple[FakeGcsStore, FakeGcsBucket, tuple[str, ...], tuple[str, ...]]:
        opened_storage["count"] += 1
        return gcs_store, bucket, (SENTINEL_BUCKET,), (SENTINEL_WEBHOOK,)

    monkeypatch.setattr(md_cli_mod, "_open_gcs_store_from_config", _fake_open)

    rc = cli_main(
        [
            "publish",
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
            "--run-key",
            run_key,
        ]
    )
    assert rc == 0
    assert opened_storage["count"] == 1
    assert saved_req_path.is_file()
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True

    # Now delete saved request.json AND tamper remote GCS request.json -> MUST fail closed!
    saved_req_path.unlink()
    tampered = copy.deepcopy(fixture["oof_request"])
    tampered["models"] = ["LightGBM"]
    bucket.put_json(req_path, tampered)
    rc_bad = cli_main(
        [
            "publish",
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
            "--run-key",
            run_key,
        ]
    )
    assert rc_bad == 1
    err_out = json.loads(capsys.readouterr().err)
    assert err_out["error_code"] == "saved_request_sha256_mismatch"
    assert not saved_req_path.exists()  # Tampered remote request was NOT saved!


# ---------------------------------------------------------------------------
# 必修 7: Formal sibling runs root / --no-shadow-runs + prepare-only subdirs
# ---------------------------------------------------------------------------


def test_m7_formal_sibling_runs_root_no_shadow_runs_and_prepare_only_subdirs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, no_shadow_runs=False, monkeypatch=monkeypatch)
    cfg_omit: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-m7"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_m7",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _seed_oof_gcs_request(bucket, fixture)

    # (a) Formal mode omitting both --sibling-runs-root and --no-shadow-runs -> BLOCKED!
    rep_omit = run_preflight(
        cfg_omit,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not rep_omit.ok
    assert "formal_requires_sibling_runs_root_or_no_shadow_runs" in rep_omit.errors

    # (b) Formal mode with --no-shadow-runs -> OK (0 CU)!
    cfg_no_shadow = MonthlyDirectConfig(**{**cfg_omit.__dict__, "no_shadow_runs": True})
    rep_ns = run_preflight(
        cfg_no_shadow,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert rep_ns.ok, f"no_shadow_runs failed: {rep_ns.errors}"
    assert rep_ns.cu_plan.jan_used_cu == 0.0

    # (c) Sibling root with prepare-only subdir (+ a booted subdir with 40 CU) -> 0 CU for prepare-only, listed!
    sib_root = env["outside"] / "runs_shadow_m7"
    prep_only_dir = sib_root / "shadow_prep_only_rk"
    prep_only_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json_0600(prep_only_dir / "prepare_status.json", {"stage": "prepared"})

    booted_dir = sib_root / "shadow_booted_rk"
    booted_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    (booted_dir / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "shadow_booted_rk",
                "cumulative_cu": 40.0,
                "monthly_cu": {"2027-01": 40.0},
                "active_session": None,
                "pending_session": None,
                "unconfirmed_vm": None,
                "vm_verification_status": "confirmed",
            }
        ),
        encoding="utf-8",
    )

    cfg_sib = MonthlyDirectConfig(
        **{**cfg_omit.__dict__, "sibling_runs_roots": (sib_root,), "no_shadow_runs": False}
    )
    rep_sib = run_preflight(
        cfg_sib,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert rep_sib.ok, f"sibling prepare-only failed: {rep_sib.errors}"
    assert rep_sib.cu_plan.jan_used_cu == 40.0
    by_rk = {entry["run_key"]: entry for entry in rep_sib.cu_plan.sibling_breakdown}
    assert by_rk["shadow_prep_only_rk"]["status"] == "prepare_only"
    assert by_rk["shadow_prep_only_rk"]["cu_used"] == 0.0
    assert by_rk["shadow_booted_rk"]["status"] == "booted"
    assert by_rk["shadow_booted_rk"]["cu_used"] == 40.0

    # (d) Sibling subdir WITH boot record (`run.json`) missing `session_state.json` -> FAIL CLOSED!
    bad_booted = sib_root / "shadow_broken_boot_rk"
    bad_booted.mkdir(parents=True, exist_ok=True, mode=0o700)
    (bad_booted / "run.json").write_text(json.dumps({"run_key": "shadow_broken_boot_rk"}), encoding="utf-8")
    rep_bad = run_preflight(
        cfg_sib,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not rep_bad.ok
    assert any("sibling_session_state_missing" in e for e in rep_bad.errors)


# ---------------------------------------------------------------------------
# SA Ruling #2 (建議 1, 2, 3, 4, 5)
# ---------------------------------------------------------------------------


def test_sa2_s1_mode_vs_prior_run_blocked_in_preflight_and_dry_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-sa2s1"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_sa2s1",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    # Even after `prepare`, there is NO prior run yet -> mode=resume MUST be blocked in preflight & dry-run!
    run_prepare(cfg, gcs_store=gcs_store, cohort_id=cohort_id, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)

    pre_res = run_preflight(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        mode="resume",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_res.ok
    assert "resume_requires_prior_run" in pre_res.errors

    auth_resume = _write_auth_file(
        tmp_path / "auth_res_noprior.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="resume",
        cohort_id=cohort_id,
        grant_id="grant-resnop-1111222233",
    )
    with pytest.raises(MonthlyDirectError, match="resume_requires_prior_run"):
        run_start(
            cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_resume,
            execute=False,  # Even in dry-run!
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )

    # Now create a prior run state -> mode=start MUST be blocked in preflight & dry-run!
    rdir = run_dir_for(cfg.runs_root, run_key)
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": cohort_id,
            "request_kind": "oof",
            "target": "formal",
            "phase": "interrupted",
            "authorized_at": FIXED_NOW.isoformat(),
            "sessions": [{"session_id": "prev-sess-1"}],
        },
        now_utc=FIXED_NOW,
    )
    pre_start = run_preflight(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        mode="start",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_start.ok
    assert "start_rejected_prior_run_exists" in pre_start.errors

    auth_start = _write_auth_file(
        tmp_path / "auth_start_prior.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="start",
        cohort_id=cohort_id,
        grant_id="grant-stprior-4444555566",
    )
    with pytest.raises(MonthlyDirectError, match="start_rejected_prior_run_exists"):
        run_start(
            cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_start,
            execute=False,  # Even in dry-run!
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )


def test_sa2_s2_answer_fingerprint_replay_and_formal_fixed_consumed_grants_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-sa2s2"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_sa2s2",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    # First auth consumed successfully.
    auth1 = _write_auth_file(
        tmp_path / "auth_fp1.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="start",
        cohort_id=cohort_id,
        grant_id="grant-fp1-1111222233",
        answered_at="2027-01-03T10:20:00+08:00",
        answer="Approve  OOF  Start",
    )
    res1 = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth1,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
        supervisor_spawner=lambda *a, **kw: (None, None),
        discord_notifier=FakeDiscord(),
    )
    assert res1.ok

    # Replay same answer with DIFFERENT grant_id, DIFFERENT mode ("resume"), different TZ format & spacing -> BLOCKED!
    auth_replay = _write_auth_file(
        tmp_path / "auth_fp2_replay.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="resume",
        cohort_id=cohort_id,
        grant_id="grant-fp2-9999888877",
        answered_at="2027-01-03T02:20:00+00:00",  # Same UTC instant as 10:20+08:00!
        answer="  approve oof start ",  # Same normalized answer!
    )
    with pytest.raises(GrantAlreadyConsumedError, match="answer_fingerprint"):
        run_start(
            cfg,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_replay,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg),
            supervisor_spawner=lambda *a, **kw: (None, None),
            discord_notifier=FakeDiscord(),
        )

    # Formal mode swapping --consumed-grants-dir -> BLOCKED!
    swapped_dir = tmp_path / "swapped_grants"
    cfg_swapped = MonthlyDirectConfig(
        **{**cfg.__dict__, "consumed_grants_dir": swapped_dir, "consumed_grants_dir_override": swapped_dir}
    )
    pre_swap = run_preflight(
        cfg_swapped,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_swap.ok
    assert "formal_custom_consumed_grants_dir_forbidden" in pre_swap.errors

    with pytest.raises(MonthlyDirectError, match="formal_custom_consumed_grants_dir_forbidden"):
        run_start(
            cfg_swapped,
            gcs_store=gcs_store,
            cohort_id=cohort_id,
            kind="oof",
            authorization_file=auth_replay,
            execute=False,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
        )


def test_sa2_s3_resume_lower_cu_cap_takes_effect_and_persists(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-sa2s3"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_sa2s3",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)

    # First run with cu_cap=550.0
    auth1 = _write_auth_file(
        tmp_path / "auth_cap1.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="start",
        cohort_id=cohort_id,
        cu_cap=550.0,
        grant_id="grant-cap1-1111222233",
        answered_at="2027-01-03T02:10:00+00:00",
        answer="go first 550",
    )
    seen_caps: list[float] = []
    res1 = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth1,
        execute=True,
        now_fn=lambda: FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: (
            seen_caps.append(acfg.extra_runner_config["stage_cu_cap_override"]) or FakeDetachedAdapter(acfg)
        ),
        supervisor_spawner=lambda *a, **kw: (None, None),
        discord_notifier=FakeDiscord(),
    )
    assert res1.stage_cu_cap_override == 550.0
    assert seen_caps == [550.0]

    # Mark prior run interrupted so resume is allowed.
    rdir = run_dir_for(cfg.runs_root, run_key)
    st = read_monthly_state(rdir)
    assert st is not None
    assert st["effective_stage_cu_cap"] == 550.0
    st["phase"] = "interrupted"
    st["supervisor_pid"] = None
    write_monthly_state(rdir, st, now_utc=FIXED_NOW)

    # Resume grant specifies LOWER cu_cap=220.0 -> MUST take effect & persist!
    auth2 = _write_auth_file(
        tmp_path / "auth_cap2.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="resume",
        cohort_id=cohort_id,
        cu_cap=220.0,
        grant_id="grant-cap2-4444555566",
        answered_at="2027-01-03T02:25:00+00:00",
        answer="resume with lower cap 220",
    )
    res2 = run_start(
        cfg,
        gcs_store=gcs_store,
        cohort_id=cohort_id,
        kind="oof",
        authorization_file=auth2,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=lambda acfg, **kw: (
            seen_caps.append(acfg.extra_runner_config["stage_cu_cap_override"]) or FakeDetachedAdapter(acfg)
        ),
        supervisor_spawner=lambda *a, **kw: (None, None),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok
    assert res2.stage_cu_cap_override == 220.0
    assert seen_caps == [550.0, 220.0]
    st2 = read_monthly_state(rdir)
    assert st2 is not None and st2["effective_stage_cu_cap"] == 220.0


def test_sa2_s4_and_sa3_mut1_c3_worker_shadow_heartbeat_prefix_fail_closed(tmp_path: Path) -> None:
    """SA #2 建議 4 & SA #3 Mutation #1 (HIGHEST PRIORITY): c3_worker shadow heartbeat isolation."""
    outside = tmp_path / "outside"
    outside.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(outside, 0o700)
    secrets_path = _make_secure_file(
        outside / "secrets.json",
        json.dumps(
            {
                "discord_webhook_url": SENTINEL_WEBHOOK,
                "gcs_models_bucket": SENTINEL_BUCKET,
                "colab_public_api_quota_project": SENTINEL_PROJECT,
            }
        ),
        mode=0o600,
    )
    lock_receipt = _make_secure_file(outside / "lock.json", json.dumps({"image_id": "im-123"}), mode=0o600)
    runs_root = outside / "runs_shadow"
    runs_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    status_path = runs_root / "rk1" / "status.json"
    receipt_path = runs_root / "rk1" / "receipt.json"
    job_spec_path = runs_root / "rk1" / "job_spec.json"

    req_file = runs_root / "rk1" / "stage" / "inputs" / "walk_forward" / "oof_cohorts" / "shadow-c1" / "oof_request.json"
    req_doc = {"cohort_id": "shadow-c1", "models": ["LightGBM"]}
    req_sha = compute_request_sha256(req_doc)
    req_doc["request_sha256"] = req_sha
    _make_secure_file(req_file, json.dumps(req_doc), mode=0o600)
    req_bytes_sha = hashlib.sha256(req_file.read_bytes()).hexdigest()

    stage_manifest = runs_root / "rk1" / "stage_manifest.json"
    atomic_write_json_0600(
        stage_manifest,
        {
            "cohort_id": "shadow-c1",
            "run_key": "rk1",
            "request_sha256": req_sha,
            "items": [
                {
                    "rel_path": "walk_forward/oof_cohorts/shadow-c1/oof_request.json",
                    "local_path": str(req_file),
                    "sha256": req_bytes_sha,
                    "category": "input",
                    "cohort_id": "shadow-c1",
                }
            ],
        },
    )
    atomic_write_json_0600(
        job_spec_path,
        {
            "mode": "run",
            "boot_backend": "public_api",
            "gpu_type": "A100",
            "session_id": "sess-shadow-1",
            "run_key": "rk1",
            "cohort_id": "shadow-c1",
            "request_kind": "oof",
            "request_path": "walk_forward/oof_cohorts/shadow-c1/oof_request.json",
            "request_sha256": req_sha,
            "stage": "monthly_oof",
            "producer_source_sha": PRODUCER_SHA,
            "lock_sha256": "a" * 64,
            "shim_sha256": SHIM_SHA,
            "lock_receipt_path": str(lock_receipt),
            "stage_items_manifest": str(stage_manifest),
            "repo_root": str(REPO_ROOT),
            "runs_root": str(runs_root),
            "secrets_config_path": str(secrets_path),
            "status_path": str(status_path),
            "receipt_path": str(receipt_path),
            "c3_grant": {"grant_id": "g1"},
            "worker_heartbeat_interval_seconds": 0.0,
            "extra_runner_config": {"heartbeat_prefix": "shadow/shadow-c1", "disable_gcs_heartbeat": False},
        },
    )

    bucket = FakeGcsBucket(SENTINEL_BUCKET)

    # Case A: HeartbeatWriter WITHOUT `path_prefix` param -> MUST FAIL CLOSED, ZERO formal writes!
    class LegacyNoPrefixHeartbeatWriter:
        def __init__(self, b: Any, *, extra_secrets: tuple[str, ...] = ()) -> None:
            self.bucket = b

        def write(self, cohort_id: str) -> None:
            self.bucket.put_json(f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json", {"bad": True})

    class FakeRunnerModNoPrefix:
        class RunnerConfig:
            def __init__(self, **kw: Any) -> None:
                self.kw = kw

        class ColabTransport:
            def __init__(self, **kw: Any) -> None:
                pass

        class AuthGrant:
            def __init__(self, **kw: Any) -> None:
                pass

        class StageItem:
            def __init__(self, **kw: Any) -> None:
                pass

        GcsHeartbeatWriter = LegacyNoPrefixHeartbeatWriter

        class R33ColabRunner:
            def __init__(self, config: Any, transport: Any, heartbeat_writer: Any, on_alert: Any) -> None:
                self.hb = heartbeat_writer

            def run(self, **kw: Any) -> Any:
                self.hb.write("shadow-c1")
                return type("Res", (), {"status": "completed", "detail": "ok", "cu_used": 0.0, "alerts": ()})()

    rc_fail = execute_job_spec(
        job_spec_path,
        runner_module_loader=lambda: FakeRunnerModNoPrefix,
        gcs_bucket_loader=lambda _name: bucket,
    )
    assert rc_fail == 1
    st_doc = json.loads(status_path.read_text(encoding="utf-8"))
    assert "shadow_heartbeat_path_prefix_unsupported" in st_doc["detail"]
    assert bucket.write_calls == []  # ZERO formal writes!

    # Case B: HeartbeatWriter WITH `path_prefix` -> passes prefix and writes strictly to shadow path!
    class PrefixAwareHeartbeatWriter:
        def __init__(self, b: Any, *, extra_secrets: tuple[str, ...] = (), path_prefix: str = "") -> None:
            self.bucket = b
            self.path_prefix = path_prefix

        def write(self, cohort_id: str) -> None:
            prefix = f"{self.path_prefix}/" if self.path_prefix else ""
            self.bucket.put_json(f"{prefix}walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json", {"ok": True})

    class FakeRunnerModWithPrefix(FakeRunnerModNoPrefix):
        GcsHeartbeatWriter = PrefixAwareHeartbeatWriter

    rc_ok = execute_job_spec(
        job_spec_path,
        runner_module_loader=lambda: FakeRunnerModWithPrefix,
        gcs_bucket_loader=lambda _name: bucket,
    )
    assert rc_ok == 0
    assert "shadow/shadow-c1/walk_forward/oof_cohorts/shadow-c1/external_heartbeat.json" in bucket.objects
    assert not any(p.startswith("walk_forward/oof_cohorts/") for p in bucket.write_calls)


def test_sa2_s5_publish_failure_always_sends_discord_and_structured_conflict_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-sa2s5"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_sa2s5",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, run_key = _seed_oof_gcs_request(bucket, fixture)
    run_prepare(cfg, gcs_store=gcs_store, cohort_id=cohort_id, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    rdir = run_dir_for(cfg.runs_root, run_key)
    _materialize_fake_vm_outputs(
        rdir,
        fixture_outbox=fixture["outbox_dir"],
        vm_manifest=fixture["vm_manifest"],
        lock_sha=env["lock_sha"],
    )

    # Plant conflicting remote object in GCS -> conflict MUST send Discord & return `publish_remote_conflict`!
    conflict_target = f"walk_forward/oof_cohorts/{cohort_id}/folds/w0/LightGBM.npz"
    bucket.objects[conflict_target] = b"DIFFERENT_REMOTE_BYTES"
    discord = FakeDiscord()
    with pytest.raises(MonthlyPublishConflictError) as exc_info:
        run_publish(
            cfg,
            run_key=run_key,
            upload=True,
            gcs_store=gcs_store,
            bucket=bucket,
            discord_notifier=discord,
        )
    assert exc_info.value.code == "publish_remote_conflict"
    assert any("Publish 失敗" in m and "publish_remote_conflict" in m for m in discord.messages)

    # Via CLI: stderr error_code MUST be "publish_remote_conflict" (NOT "unexpected_error")!
    rc = cli_main(
        [
            "publish",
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
            "--run-key",
            run_key,
            "--upload",
        ],
        gcs_store=gcs_store,
        bucket=bucket,
    )
    assert rc == 1
    err_payload = json.loads(capsys.readouterr().err)
    assert err_payload["error_code"] == "publish_remote_conflict"
    assert err_payload["error_code"] != "unexpected_error"


# ---------------------------------------------------------------------------
# SA Ruling #4: A100 Equivalence Table Guard
# ---------------------------------------------------------------------------


def test_sa4_equivalence_table_guard_formal_rejects_override_and_shadow_stamps_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    formal_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]
    custom_equiv: Path = env["populated_equiv"]
    custom_equiv_sha = hashlib.sha256(custom_equiv.read_bytes()).hexdigest()

    formal_cohort = "active8-oof-r33-2027-01-03-sa4"
    fx_formal = build_oof_outbox_fixture(
        tmp_path / "fx_sa4_f",
        cohort_id=formal_cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, formal_rk = _seed_oof_gcs_request(bucket, fx_formal)
    run_prepare(formal_cfg, gcs_store=gcs_store, cohort_id=formal_cohort, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    rdir_f = run_dir_for(formal_cfg.runs_root, formal_rk)
    _materialize_fake_vm_outputs(
        rdir_f,
        fixture_outbox=fx_formal["outbox_dir"],
        vm_manifest=fx_formal["vm_manifest"],
        lock_sha=env["lock_sha"],
    )

    # Formal mode passing --equivalence-table MUST be BLOCKED in preflight & publish!
    bad_formal_cfg = MonthlyDirectConfig(**{**formal_cfg.__dict__, "equivalence_table_path": custom_equiv})
    pre_bad = run_preflight(
        bad_formal_cfg,
        gcs_store=gcs_store,
        cohort_id=formal_cohort,
        kind="oof",
        target="formal",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert not pre_bad.ok
    assert "formal_equivalence_table_override_forbidden" in pre_bad.errors

    with pytest.raises(MonthlyDirectError, match="formal_equivalence_table_override_forbidden"):
        run_publish(
            bad_formal_cfg,
            run_key=formal_rk,
            upload=False,
            gcs_store=gcs_store,
            discord_notifier=FakeDiscord(),
        )

    # Formal mode with official repo table -> receipt stamps equivalence_source="official_repo" + SHA-256!
    pub_formal = run_publish(
        formal_cfg,
        run_key=formal_rk,
        upload=False,
        gcs_store=gcs_store,
        discord_notifier=FakeDiscord(),
    )
    receipt_f = json.loads(pub_formal.receipt_path.read_text(encoding="utf-8"))
    assert receipt_f["equivalence_source"] == "official_repo"
    assert receipt_f["equivalence_table_sha256"] == custom_equiv_sha

    # Shadow mode MAY pass --equivalence-table -> receipt stamps equivalence_source="shadow_override" + SHA-256!
    shadow_runs = env["outside"] / "runs_shadow_sa4"
    shadow_runs.mkdir(parents=True, exist_ok=True, mode=0o700)
    shadow_cfg = MonthlyDirectConfig(
        **{**formal_cfg.__dict__, "runs_root": shadow_runs, "equivalence_table_path": custom_equiv}
    )
    shadow_cohort = "shadow-active8-oof-2027-01-sa4"
    fx_shadow = build_oof_outbox_fixture(
        tmp_path / "fx_sa4_s",
        cohort_id=shadow_cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, shadow_rk = _seed_oof_gcs_request(bucket, fx_shadow)
    run_prepare(shadow_cfg, gcs_store=gcs_store, cohort_id=shadow_cohort, kind="oof", target="shadow", now_fn=lambda: FIXED_NOW)
    rdir_s = run_dir_for(shadow_cfg.runs_root, shadow_rk)
    _materialize_fake_vm_outputs(
        rdir_s,
        fixture_outbox=fx_shadow["outbox_dir"],
        vm_manifest=fx_shadow["vm_manifest"],
        lock_sha=env["lock_sha"],
    )
    pub_shadow = run_publish(
        shadow_cfg,
        run_key=shadow_rk,
        upload=False,
        gcs_store=gcs_store,
        discord_notifier=FakeDiscord(),
    )
    receipt_s = json.loads(pub_shadow.receipt_path.read_text(encoding="utf-8"))
    assert receipt_s["equivalence_source"] == "shadow_override"
    assert receipt_s["equivalence_table_sha256"] == custom_equiv_sha


# ---------------------------------------------------------------------------
# SA Ruling #5: Standalone Read-Only Shadow Readback Tool (OOF + full-fit)
# ---------------------------------------------------------------------------


def test_sa5_shadow_readback_oof_and_full_fit_match_tamper_and_zero_writes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    shadow_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    # --- OOF Shadow Readback ---
    oof_cohort = "shadow-active8-oof-2027-01-rb"
    oof_prefix = derive_shadow_prefix(oof_cohort)
    fx_oof = build_oof_outbox_fixture(
        tmp_path / "fx_rb_oof",
        cohort_id=oof_cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, oof_rk = _seed_oof_gcs_request(bucket, fx_oof)
    run_prepare(shadow_cfg, gcs_store=gcs_store, cohort_id=oof_cohort, kind="oof", target="shadow", now_fn=lambda: FIXED_NOW)
    rdir_oof = run_dir_for(shadow_cfg.runs_root, oof_rk)
    _materialize_fake_vm_outputs(
        rdir_oof,
        fixture_outbox=fx_oof["outbox_dir"],
        vm_manifest=fx_oof["vm_manifest"],
        lock_sha=env["lock_sha"],
    )
    pub_oof = run_publish(
        shadow_cfg,
        run_key=oof_rk,
        upload=True,
        gcs_store=gcs_store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
    )
    assert pub_oof.ok
    bucket.write_calls.clear()

    rb_oof = run_shadow_readback(
        shadow_prefix=oof_prefix,
        cohort_id=oof_cohort,
        kind="oof",
        repo_root=REPO_ROOT,
        bucket=bucket,
    )
    assert rb_oof.ok is True, f"OOF shadow readback failed: {rb_oof.errors}"
    assert rb_oof.read_only is True
    assert rb_oof.sha256_all_match is True
    assert rb_oof.model_count == len(fx_oof["oof_request"]["models"])
    assert rb_oof.file_count > 0
    assert rb_oof.prediction_row_count is not None and rb_oof.prediction_row_count > 0
    assert rb_oof.equivalence_source == "shadow_override"
    assert bucket.write_calls == []  # ZERO writes!

    # CLI `shadow-readback` works too!
    rc_cli = cli_main(
        [
            "shadow-readback",
            "--prefix",
            oof_prefix,
            "--cohort",
            oof_cohort,
            "--kind",
            "oof",
            "--repo-root",
            str(REPO_ROOT),
        ],
        bucket=bucket,
    )
    assert rc_cli == 0
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out["ok"] is True and cli_out["sha256_all_match"] is True
    assert bucket.write_calls == []

    # Tamper 1 OOF artifact -> mismatch detected, ok=False, ZERO writes!
    target_npz_key = f"{oof_prefix}/walk_forward/oof_cohorts/{oof_cohort}/folds/w0/LightGBM.npz"
    bucket.objects[target_npz_key] = bucket.objects[target_npz_key] + b"X"
    rb_oof_bad = run_shadow_readback(
        shadow_prefix=oof_prefix,
        cohort_id=oof_cohort,
        kind="oof",
        repo_root=REPO_ROOT,
        bucket=bucket,
    )
    assert rb_oof_bad.ok is False
    assert rb_oof_bad.sha256_all_match is False
    assert any(m["path"].endswith("LightGBM.npz") for m in rb_oof_bad.mismatched_files)
    assert bucket.write_calls == []

    # --- Full-Fit Shadow Readback ---
    ff_models = ("LightGBM", "ExtraTrees", "TabM", "TimeXer", "ExtraTrees_MKT9")
    ff_cohort = "shadow-active8-ff-2027-01-rb"
    ff_prefix = derive_shadow_prefix(ff_cohort)
    fx_ff = build_full_fit_outbox_fixture(
        tmp_path / "fx_rb_ff",
        cohort_id=ff_cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        release_models=ff_models,
    )
    _, _, ff_rk = _seed_full_fit_gcs_request(bucket, fx_ff)
    run_prepare(shadow_cfg, gcs_store=gcs_store, cohort_id=ff_cohort, kind="full_fit", target="shadow", now_fn=lambda: FIXED_NOW)
    rdir_ff = run_dir_for(shadow_cfg.runs_root, ff_rk)
    _materialize_fake_vm_outputs(
        rdir_ff,
        fixture_outbox=fx_ff["outbox_dir"],
        vm_manifest=fx_ff["vm_manifest"],
        lock_sha=env["lock_sha"],
    )
    pub_ff = run_publish(
        shadow_cfg,
        run_key=ff_rk,
        upload=True,
        gcs_store=gcs_store,
        bucket=bucket,
        discord_notifier=FakeDiscord(),
    )
    assert pub_ff.ok
    bucket.write_calls.clear()

    rb_ff = run_shadow_readback(
        shadow_prefix=ff_prefix,
        cohort_id=ff_cohort,
        kind="full_fit",
        repo_root=REPO_ROOT,
        bucket=bucket,
        full_fit_request=fx_ff["full_fit_request"],
    )
    assert rb_ff.ok is True, f"Full-fit shadow readback failed: {rb_ff.errors}"
    assert rb_ff.read_only is True
    assert rb_ff.sha256_all_match is True
    assert rb_ff.model_count == len(ff_models)
    assert rb_ff.file_count > 0
    assert bucket.write_calls == []

    # Tamper 1 full-fit artifact -> mismatch detected, ok=False, ZERO writes!
    ff_art_key = next(k for k in bucket.objects if k.startswith(f"{ff_prefix}/") and k.endswith(".json") and "metadata" in k)
    bucket.objects[ff_art_key] = bucket.objects[ff_art_key] + b" "
    rb_ff_bad = run_shadow_readback(
        shadow_prefix=ff_prefix,
        cohort_id=ff_cohort,
        kind="full_fit",
        repo_root=REPO_ROOT,
        bucket=bucket,
        full_fit_request=fx_ff["full_fit_request"],
    )
    assert rb_ff_bad.ok is False
    assert rb_ff_bad.sha256_all_match is False
    assert len(rb_ff_bad.mismatched_files) >= 1
    assert bucket.write_calls == []


# ---------------------------------------------------------------------------
# SA Ruling #3: Dedicated Behavioral Tests for Remaining 6 Missed Mutations
# (Mutation #1 is covered in test_sa2_s4_and_sa3_mut1_... above!)
# ---------------------------------------------------------------------------


def test_sa3_mut2_heartbeat_write_readback_verification_enforced(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mutation #2: Heartbeat write without readback verification MUST fail closed before VM boot."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]

    class CorruptHeartbeatReadbackStore(FakeGcsStore):
        def read_json(self, path: str) -> dict[str, Any] | None:
            doc = super().read_json(path)
            if path.endswith("external_heartbeat.json") and isinstance(doc, dict):
                corrupted = dict(doc)
                corrupted["authorized_at"] = "1999-01-01T00:00:00+00:00"
                return corrupted
            return doc

    gcs_store = CorruptHeartbeatReadbackStore(bucket)
    cohort_id = "active8-oof-r33-2027-01-03-mut2"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_mut2",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    auth = _write_auth_file(
        tmp_path / "auth_mut2.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        grant_id="grant-mut2-1111222233",
    )
    boots: list[str] = []
    with pytest.raises(MonthlyDirectError, match="heartbeat_readback_authorized_at_mismatch"):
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
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=lambda *a: boots.append("boot")),
            supervisor_spawner=lambda *a, **kw: (None, None),
            discord_notifier=FakeDiscord(),
        )
    assert boots == []  # 0 VMs booted when heartbeat readback fails!


def test_sa3_mut3_supervisor_heartbeat_preserves_authorized_at(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mutation #3: Supervisor heartbeat update MUST preserve `authorized_at`."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-mut3"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_mut3",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, run_key = _seed_oof_gcs_request(bucket, fixture)
    loaded = load_and_verify_request(gcs_store, cohort_id=cohort_id, kind="oof")
    auth_iso = FIXED_NOW.isoformat()
    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    write_monthly_state(
        rdir,
        {
            "run_key": run_key,
            "cohort_id": cohort_id,
            "request_kind": "oof",
            "target": "formal",
            "authorized_at": auth_iso,
            "phase": "running",
            "active_session_id": "sess-mut3",
        },
        now_utc=FIXED_NOW,
    )
    sup = MonthlyDirectSupervisor(
        cfg,
        request=loaded.request,
        target="formal",
        shadow_prefix=None,
        adapter=FakeDetachedAdapter(
            cfg.build_c3_adapter_config(target="formal"),
            poll_statuses=[RunnerStatus(session_id="sess-mut3", status="running", detail="ok", cu_used=5.0)],
        ),  # type: ignore[arg-type]
        heartbeat_client=MonthlyHeartbeatClient(gcs_store, now_fn=lambda: FIXED_NOW + timedelta(minutes=5)),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
    )
    sup.run_one_cycle()
    hb = gcs_store.read_json(f"walk_forward/oof_cohorts/{cohort_id}/external_heartbeat.json")
    assert hb is not None
    assert hb.get("authorized_at") == auth_iso


def test_sa3_mut4_prestart_blocks_already_running_vm(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mutation #4: Pre-start check MUST block if an active VM session already exists."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-mut4"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_mut4",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    rdir = run_dir_for(cfg.runs_root, run_key)
    rdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    (rdir / "session_state.json").write_text(
        json.dumps({"run_key": run_key, "active_session": {"session_name": "existing-vm-1"}, "cumulative_cu": 2.0}),
        encoding="utf-8",
    )

    auth = _write_auth_file(
        tmp_path / "auth_mut4.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        mode="resume",
        cohort_id=cohort_id,
        grant_id="grant-mut4-1111222233",
    )
    boots: list[str] = []
    with pytest.raises(MonthlyDirectError, match="active_run_already_in_progress"):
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
            adapter_factory=lambda acfg, **kw: FakeDetachedAdapter(acfg, on_start=lambda *a: boots.append("boot")),
            supervisor_spawner=lambda *a, **kw: (None, None),
            discord_notifier=FakeDiscord(),
        )
    assert boots == []


def test_sa3_mut5_and_mut6_forward_sibling_runs_root_and_cu_cap_to_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mutations #5 & #6: `start --execute` MUST forward sibling_runs_roots AND stage/session CU caps to runner."""
    sib_root = tmp_path / "outside" / "runs_shadow_mut56"
    sib_run = sib_root / "shadow_prev_rk"
    sib_run.mkdir(parents=True, exist_ok=True, mode=0o700)
    (sib_run / "session_state.json").write_text(
        json.dumps(
            {
                "run_key": "shadow_prev_rk",
                "cumulative_cu": 100.0,
                "monthly_cu": {"2027-01": 100.0},
                "active_session": None,
                "pending_session": None,
                "unconfirmed_vm": None,
                "vm_verification_status": "confirmed",
            }
        ),
        encoding="utf-8",
    )

    env = _make_base_env(
        tmp_path,
        sibling_runs_roots=(sib_root,),
        no_shadow_runs=False,
        monkeypatch=monkeypatch,
    )
    cfg = MonthlyDirectConfig(**{**env["config"].__dict__, "public_api_session_cu_cap": 355.0})
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-mut56"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_mut56",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, run_key = _seed_oof_gcs_request(bucket, fixture)
    auth = _write_auth_file(
        tmp_path / "auth_mut56.json",
        request_sha256=req_sha,
        run_key=run_key,
        kind="oof",
        cohort_id=cohort_id,
        cu_cap=450.0,
        grant_id="grant-mut56-1111222233",
    )

    captured_cfg: dict[str, Any] = {}

    class _FakeProc:
        pid = 66111

    def _capturing_real_adapter(acfg: Any, **kw: Any) -> DetachedC3RunnerAdapter:
        captured_cfg["acfg"] = acfg
        return DetachedC3RunnerAdapter(
            acfg,
            gcs_store=gcs_store,
            bucket_names=kw.get("bucket_names", ()),
            popen_fn=lambda *a, **k: _FakeProc(),
            pid_alive_fn=lambda _p: True,
            now_fn=lambda: FIXED_NOW,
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
        adapter_factory=_capturing_real_adapter,
        supervisor_spawner=lambda *a, **kw: (66112, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res.ok
    acfg = captured_cfg["acfg"]
    # Mutation #5: sibling_runs_roots forwarded to runner config & job_spec.json!
    assert acfg.extra_runner_config.get("sibling_runs_roots") == [str(sib_root)]
    # Mutation #6: stage_cu_cap_override AND public_api_session_cu_cap forwarded to runner config & job_spec.json!
    assert acfg.extra_runner_config.get("stage_cu_cap_override") == 450.0
    assert acfg.public_api_session_cu_cap == 355.0

    # Also verify persisted job_spec.json passed to detached worker!
    job_spec_file = run_dir_for(cfg.runs_root, run_key) / "poller_sessions" / str(res.session_id) / "job_spec.json"
    job_spec = json.loads(job_spec_file.read_text(encoding="utf-8"))
    assert job_spec["extra_runner_config"]["sibling_runs_roots"] == [str(sib_root)]
    assert job_spec["extra_runner_config"]["stage_cu_cap_override"] == 450.0
    assert job_spec["public_api_session_cu_cap"] == 355.0


def test_sa3_mut7_switching_runs_root_at_publish_time_blocked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Mutation #7: Copying/switching execution directory to another runs_root at publish time MUST be blocked."""
    env = _make_base_env(tmp_path, monkeypatch=monkeypatch)
    formal_cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    gcs_store: FakeGcsStore = env["gcs_store"]

    cohort_id = "active8-oof-r33-2027-01-03-mut7"
    fixture = build_oof_outbox_fixture(
        tmp_path / "fx_mut7",
        cohort_id=cohort_id,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, _, run_key = _seed_oof_gcs_request(bucket, fixture)
    run_prepare(formal_cfg, gcs_store=gcs_store, cohort_id=cohort_id, kind="oof", target="formal", now_fn=lambda: FIXED_NOW)
    orig_rdir = run_dir_for(formal_cfg.runs_root, run_key)
    _materialize_fake_vm_outputs(
        orig_rdir,
        fixture_outbox=fixture["outbox_dir"],
        vm_manifest=fixture["vm_manifest"],
        lock_sha=env["lock_sha"],
    )

    # Copy run_dir into a different runs_root and try to publish from there -> BLOCKED!
    other_root = env["outside"] / "runs_switched"
    other_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    shutil.copytree(orig_rdir, other_root / run_key)
    switched_cfg = MonthlyDirectConfig(**{**formal_cfg.__dict__, "runs_root": other_root})

    bucket.write_calls.clear()
    with pytest.raises(PublishVerificationError, match="target_lock_runs_root_mismatch"):
        run_publish(
            switched_cfg,
            run_key=run_key,
            upload=True,
            gcs_store=gcs_store,
            bucket=bucket,
            discord_notifier=FakeDiscord(),
        )
    assert bucket.write_calls == []
