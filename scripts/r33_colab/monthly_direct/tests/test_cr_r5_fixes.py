"""CR r4 -> r5 regression & behavioral test suite for Card #1042 (`monthly_direct`).

Covers EVERY CR r4 Must-Fix item, SA Rulings #1-#5, Suggestions #1-#4, and 3 Missed Mutations:
- SA Ruling #1: PR #1027 CR r5 (`b46db026f`) cleanly merged via regular merge commit.
- SA Ruling #2 & #3 & #4 + Must-Fix 1:
  1. Killed (`SIGKILL` real OS child process AND simulated dead process) during prepare/download ->
     stays `"reserved"` with PID + start time + run_id + session_id + grant_created_at/expires_at;
     0 launches; `start` NEVER auto-reclaims; `status` exits 1 with reason + copy-pasteable
     `release-reservation` dry-run & `--execute` commands; dry-run writes 0 changes;
     `release-reservation --execute` releases + records durable audit (`release_count=1`);
     2nd `start` with same grant succeeds (total launches = 1);
     2nd `release-reservation --execute` on same grant REFUSED (`release_limit_exceeded`).
  2. Interrupt (`KeyboardInterrupt` / `_StartSignalInterrupt`) mid-`reserve_once` ->
     cleans up own partial files (0 markers left), retry succeeds (total launches = 1).
  3. Double `SIGHUP` (0.5ms apart) after heartbeat write with 0.15s delay in cleanup ->
     cleanup finishes completely without being cut short, restores original signal handler,
     retry succeeds (total launches = 1).
  4. `state_written_by_us = True` set BEFORE `write_monthly_state` ->
     interrupt between write and return still cleans up `starting` state!
  5. `ENOSPC` disk full during `commit_consumed` ->
     0 launches, 0 temp files left, ALL 4 files stay `"reserved"`, `release-reservation --execute` ->
     retry succeeds (total launches = 1); AND parent dir `fsync` runs BEFORE worker spawn!
  6. `release-reservation` negative guards:
     - reserving process still alive -> REFUSED
     - reserving PID recycled (different start time) -> ALLOWED
     - reserving PID alive with unverifiable start time -> REFUSED
     - half `"reserved"` / half `"consumed"` -> REFUSED
     - missing marker (3 of 4) -> REFUSED
     - boot attempt exists in `boot_attempts.jsonl` -> REFUSED
     - grant expired (>24h) -> REFUSED
     - `worker.pid` exists -> REFUSED
     - `worker.log` exists -> REFUSED
     - `run.json` / `session_state.json` exists (mode=start) -> REFUSED
     - `boot_attempts.jsonl` unreadable / corrupt / missing / trailing line without `\n` -> REFUSED
     - concurrent multi-thread (8 threads) AND multi-process (4 processes) `release-reservation --execute` ->
       at most 1 succeeds!
- SA Ruling #5 + Suggestions 1, 2, 3, 4:
  - Suggestion 1: Heartbeat write succeeds + readback hits repeated 503 -> formal heartbeat marked `oof_failed`!
  - Suggestion 2: Fast `supervise` during `starting`/`possibly_started` before `worker.pid` written ->
    checks persisted PID / waits bounded grace window before concluding `"interrupted"`.
  - Suggestion 3: `status` returns `ok=False` and CLI exit code `1` when `stage == "interrupted"`.
  - Suggestion 4 (3 missed mutations!):
    1. Releasing reservation with mismatched `reservation_token` -> REFUSED!
    2. Releasing grant whose state is `"consumed"` -> REFUSED!
    3. `format_supervise_recovery_command` & `format_release_reservation_command` when `repo_root`
       contains spaces (e.g. `/tmp/my repo path`) -> properly shell-quoted with `shlex.quote`!
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import errno
import hashlib
import json
import os
from pathlib import Path
import shlex
import signal
import subprocess
import sys
import threading
import time
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
CONTROLLER_DIR = REPO_ROOT / "ml-controller"
for _p in (str(REPO_ROOT), str(CONTROLLER_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from scripts.r33_colab.monthly_direct import auth as md_auth_mod
from scripts.r33_colab.monthly_direct import config as md_config_mod
from scripts.r33_colab.monthly_direct import start as md_start_mod
from scripts.r33_colab.monthly_direct.auth import (
    AuthorizationValidationError,
    ConsumedGrantStore,
    GrantAlreadyConsumedError,
    load_and_validate_authorization,
)
from scripts.r33_colab.monthly_direct.cli import main as cli_main
from scripts.r33_colab.monthly_direct.config import MonthlyDirectConfig, MonthlyDirectError
from scripts.r33_colab.monthly_direct.heartbeat import MonthlyHeartbeatClient
from scripts.r33_colab.monthly_direct.preflight import load_and_verify_request
from scripts.r33_colab.monthly_direct.release import (
    format_release_reservation_command,
    run_release_reservation,
)
from scripts.r33_colab.monthly_direct.start import (
    _StartSignalInterrupt,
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
from scripts.r33_colab.monthly_direct.tests.test_cr_r4_fixes import (
    _fake_proc,
    _make_real_adapter_factory,
)
from scripts.r33_colab.monthly_direct.tests.test_monthly_direct import (
    FIXED_NOW,
    PRODUCER_SHA,
    RUNTIME_A100,
    FakeDiscord,
    FakeGcsBucket,
    FakeGcsStore,
    _make_base_env,
    _ok_adc,
    _ok_colab,
    _ok_pkgs,
    _seed_oof_gcs_request,
    _write_auth_file,
)
from scripts.r33_colab.poller.c3_adapter import DetachedC3RunnerAdapter, atomic_write_json_0600
from scripts.r33_colab.verify_publish.tests.conftest import build_oof_outbox_fixture


@pytest.fixture(autouse=True)
def _isolate_r5_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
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


def _setup_oof_case(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    suffix: str,
    grant_id: str,
    target_is_shadow: bool = False,
) -> dict[str, Any]:
    env = _make_base_env(tmp_path, target_is_shadow=target_is_shadow, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = f"shadow-2027-01-{suffix}" if target_is_shadow else f"active8-oof-r33-2027-01-03-{suffix}"
    fx = build_oof_outbox_fixture(
        tmp_path / f"fx_{suffix}",
        cohort_id=cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth_path = _write_auth_file(
        tmp_path / f"auth_{suffix}.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        target=("shadow" if target_is_shadow else "formal"),
        cohort_id=cohort,
        grant_id=grant_id,
    )
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    auth_obj = load_and_validate_authorization(
        auth_path,
        request=loaded.request,
        now_utc=FIXED_NOW,
        dispatch_doc=loaded.dispatch_doc,
        storage_created_at=loaded.request_storage_created_at,
    )
    return {
        "env": env,
        "cfg": cfg,
        "bucket": bucket,
        "store": store,
        "cohort": cohort,
        "req_path": req_path,
        "req_sha": req_sha,
        "rk": rk,
        "auth_path": auth_path,
        "auth_obj": auth_obj,
        "loaded": loaded,
    }


# ---------------------------------------------------------------------------
# 1. Must-Fix 1 Row 1 + SA Rulings #2 & #3: SIGKILL during prepare/download ->
#    stays reserved, 0 launches, status prints reason + release-reservation cmd,
#    dry-run leaves untouched, --execute releases + audit, retry succeeds, 2nd release refused!
# ---------------------------------------------------------------------------


def test_r5_mf1_sigkill_real_process_during_prepare_then_status_dryrun_release_retry_and_2nd_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Real OS child process reserves grant, gets SIGKILL'd -> full SA #2/#3 lifecycle!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="sigkill", grant_id="grant-r5sigkill-1111111111")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    store: FakeGcsStore = ctx["store"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    auth_path: Path = ctx["auth_path"]
    auth_obj = ctx["auth_obj"]
    grants_dir = cfg.resolved_consumed_grants_dir
    ready_flag = tmp_path / "child_reserved.flag"

    # Spawn a real OS child Python process that reserves the grant (writing its REAL PID + lstart!)
    # and then blocks simulating a long download until we send SIGKILL!
    child_code = f"""
import json, sys, time
from datetime import datetime, timezone
from pathlib import Path
sys.path.insert(0, {str(REPO_ROOT)!r})
from scripts.r33_colab.monthly_direct.auth import ConsumedGrantStore, MonthlyAuthorization
doc = json.loads(Path({str(auth_path)!r}).read_text(encoding='utf-8'))
auth = MonthlyAuthorization(
    request_sha256=doc['request_sha256'],
    run_key=doc['run_key'],
    kind=doc['kind'],
    mode=doc['mode'],
    target=doc['target'],
    cohort_id=doc['cohort_id'],
    cu_cap=float(doc['cu_cap']),
    max_boot_attempts=int(doc['max_boot_attempts']),
    grant_id=doc['grant_id'],
    grant_tail10={auth_obj.grant_tail10!r},
    question=doc['question'],
    answer=doc['answer'],
    answered_at={auth_obj.answered_at!r},
    answered_at_dt=datetime.fromisoformat({auth_obj.answered_at!r}),
    recorded_by=doc['recorded_by'],
    content_sha256={auth_obj.content_sha256!r},
    answer_fingerprint={auth_obj.answer_fingerprint!r},
)
store = ConsumedGrantStore(Path({str(grants_dir)!r}))
store.reserve_once(
    auth,
    reserved_at_utc=datetime.fromisoformat({FIXED_NOW.isoformat()!r}),
    run_id={rk!r},
    session_id='r33-oof-sigkill-1111111111',
)
Path({str(ready_flag)!r}).write_text('ready', encoding='utf-8')
time.sleep(30)
"""
    child = subprocess.Popen(
        [sys.executable, "-c", child_code],
        cwd=str(REPO_ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 10.0
        while not ready_flag.exists() and time.monotonic() < deadline:
            assert child.poll() is None, f"child exited early: {child.stderr.read() if child.stderr else b''}"
            time.sleep(0.02)
        assert ready_flag.exists(), "child did not reserve grant in time"

        # While child is STILL ALIVE, release-reservation MUST refuse!
        alive_check = run_release_reservation(
            cfg,
            authorization_file=auth_path,
            execute=False,
            now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        )
        assert alive_check.ok is False
        assert alive_check.eligible is False
        assert "reserving_process_still_alive" in alive_check.errors

        # Now send real SIGKILL to simulate sudden process death during prepare/download!
        os.kill(child.pid, signal.SIGKILL)
        child.wait(timeout=5.0)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5.0)

    # Verify all 4 reservation files remain `"reserved"` and contain full PID/lstart/run_id/session_id/expiry metadata!
    grant_store = ConsumedGrantStore(grants_dir)
    assert grant_store.inspect_grant_state(auth_obj) == "reserved"
    for mp in grant_store._marker_paths(auth_obj).values():
        mdoc = json.loads(mp.read_text(encoding="utf-8"))
        assert mdoc["state"] == "reserved"
        assert mdoc["reserving_pid"] == child.pid
        assert isinstance(mdoc["reserving_pid_started_at"], str) and len(mdoc["reserving_pid_started_at"]) > 5
        assert mdoc["run_id"] == rk
        assert mdoc["session_id"] == "r33-oof-sigkill-1111111111"
        assert mdoc["grant_created_at"] == auth_obj.answered_at
        assert mdoc["expires_at"]

    # `start --execute` MUST NOT auto-reclaim the stuck reservation (0 launches)!
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(78101))[1]
    )
    with pytest.raises(GrantAlreadyConsumedError, match="authorization_grant_already_reserved"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth_path,
            execute=True,
            now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (78102, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert len(launches) == 0

    # `status` sees stuck reservation -> ok=False (exit code 1), clear reason, AND full copy-pasteable
    # dry-run & `--execute` `release-reservation` commands!
    st = get_status(cfg, run_key=rk, now_utc=FIXED_NOW + timedelta(minutes=5))
    assert st["ok"] is False
    assert st["stage"] == "stuck_reservation"
    assert st["stuck_reservation"] is not None
    assert st["stuck_reservation"]["detected"] is True
    assert st["stuck_reservation"]["reserving_pid"] == child.pid
    assert st["stuck_reservation"]["reserving_pid_alive"] is False
    assert "grant_stuck_reserved" in st["stuck_reservation"]["reason"]
    dry_cmd = st["release_reservation_dry_run_command"]
    exec_cmd = st["release_reservation_execute_command"]
    assert dry_cmd and dry_cmd.startswith("cd ") and "release-reservation" in dry_cmd and "--execute" not in dry_cmd
    assert exec_cmd and exec_cmd.startswith("cd ") and "release-reservation" in exec_cmd and "--execute" in exec_cmd

    rc_status = cli_main(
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
    assert rc_status == 1
    capsys.readouterr()

    # Dry-run `release-reservation` (default, NO --execute): passes WITHOUT writing or deleting ANYTHING!
    before_files = sorted(p.name for p in grants_dir.iterdir())
    dry_res = run_release_reservation(
        cfg,
        grant_id=auth_obj.grant_id,
        run_key=rk,
        target="formal",
        execute=False,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
    )
    assert dry_res.ok is True
    assert dry_res.dry_run is True
    assert dry_res.eligible is True
    assert dry_res.released is False
    assert sorted(p.name for p in grants_dir.iterdir()) == before_files
    assert grant_store.inspect_grant_state(auth_obj) == "reserved"

    # `--execute` releases markers + writes durable audit record (`release_count == 1`)!
    exec_res = run_release_reservation(
        cfg,
        grant_id=auth_obj.grant_id,
        run_key=rk,
        target="formal",
        execute=True,
        reason="sigkill during prepare download",
        now_fn=lambda: FIXED_NOW + timedelta(minutes=6),
    )
    assert exec_res.ok is True
    assert exec_res.dry_run is False
    assert exec_res.released is True
    assert exec_res.audit_path is not None
    audit_doc = json.loads(Path(exec_res.audit_path).read_text(encoding="utf-8"))
    assert audit_doc["release_count"] == 1
    assert audit_doc["released_by"] == "M1-c"
    assert audit_doc["grant_id"] == auth_obj.grant_id
    assert audit_doc["run_id"] == rk
    assert audit_doc["reason"] == "sigkill during prepare download"
    assert grant_store.inspect_grant_state(auth_obj) == "unused"

    # If the same grant somehow got reserved & stuck a 2nd time, a 2nd `release-reservation --execute` MUST be REFUSED!
    tok2 = grant_store.reserve_once(
        auth_obj,
        reserved_at_utc=FIXED_NOW + timedelta(minutes=7),
        reserving_pid=999991,
        reserving_pid_started_at="fake-dead-2",
        run_id=rk,
        session_id="r33-oof-sigkill-1111111111",
    )
    second_rel = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=8),
        pid_alive_fn=lambda _p: False,
    )
    assert second_rel.ok is False
    assert second_rel.released is False
    assert "release_limit_exceeded" in second_rel.errors
    # Release cleanly via internal rollback token so we can verify the 2nd start retry succeeds (total launches = 1)!
    assert grant_store.release_reservation(auth_obj, reservation_token=tok2) is True

    # 2nd `start --execute` with the EXACT SAME grant succeeds (total launches = 1)!
    res_retry = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=9),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (78102, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res_retry.ok is True
    assert len(launches) == 1
    assert grant_store.inspect_grant_state(auth_obj) == "consumed"


# ---------------------------------------------------------------------------
# 2. Must-Fix 1 Row 2: Interrupt mid-`reserve_once` cleans up partial files
# ---------------------------------------------------------------------------


def test_r5_mf1_interrupt_mid_reserve_once_cleans_partial_files_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """BaseException (_StartSignalInterrupt / KeyboardInterrupt) after 2/4 marker writes cleans up all partial files!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="midres", grant_id="grant-r5midres-2222222222")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    store: FakeGcsStore = ctx["store"]
    cohort: str = ctx["cohort"]
    auth_path: Path = ctx["auth_path"]
    grants_dir = cfg.resolved_consumed_grants_dir

    real_open = os.open
    grant_opens = {"count": 0}

    def _interrupt_on_3rd_marker(path: Any, flags: int, mode: int = 0o777, **kw: Any) -> int:
        if str(grants_dir) in str(path) and str(path).endswith(".json"):
            grant_opens["count"] += 1
            if grant_opens["count"] == 3:
                raise _StartSignalInterrupt(signal.SIGHUP)
        return real_open(path, flags, mode, **kw)

    monkeypatch.setattr(os, "open", _interrupt_on_3rd_marker)
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(78201))[1]
    )

    with pytest.raises(MonthlyDirectError, match="start_interrupted_before_grant"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth_path,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (78202, "s"),
            discord_notifier=FakeDiscord(),
        )
    monkeypatch.setattr(os, "open", real_open)
    assert grant_opens["count"] == 3
    assert len(launches) == 0
    # ZERO partial marker files left behind!
    assert list(grants_dir.glob("*.json")) == []

    # Retry with exact same grant succeeds (total launches = 1)!
    res2 = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=1),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (78203, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok is True
    assert len(launches) == 1


# ---------------------------------------------------------------------------
# 3. Must-Fix 1 Row 3: Double SIGHUP (0.5ms apart) after heartbeat write with 0.15s cleanup delay
# ---------------------------------------------------------------------------


def test_r5_mf1_double_sighup_05ms_apart_with_cleanup_delay_finishes_cleanly_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two SIGHUPs 0.5ms apart (zsh terminal close) during pre-launch MUST NOT interrupt cleanup!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="dblhup", grant_id="grant-r5dblhup-3333333333")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    bucket: FakeGcsBucket = ctx["bucket"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    auth_path: Path = ctx["auth_path"]
    grants_dir = cfg.resolved_consumed_grants_dir

    orig_sighup = signal.getsignal(signal.SIGHUP)
    cleanup_hb_completed = {"done": False}
    signals_sent = {"sent": False}

    class SlowCleanupHbStore(FakeGcsStore):
        def write_json(self, path: str, payload: Any) -> None:
            if path.endswith("external_heartbeat.json") and str((payload or {}).get("stage") or "").endswith("_failed"):
                # 0.15s delay inside cleanup so the 2nd SIGHUP definitely arrives mid-cleanup!
                time.sleep(0.15)
                super().write_json(path, payload)
                cleanup_hb_completed["done"] = True
                return
            super().write_json(path, payload)

    slow_store = SlowCleanupHbStore(bucket)
    launches: list[list[str]] = []

    class DoubleSighupAdapter(DetachedC3RunnerAdapter):
        def prepare_session(self, *a: Any, **kw: Any) -> Any:
            if not signals_sent["sent"]:
                signals_sent["sent"] = True
                pid = os.getpid()

                def _fire_two_sighups() -> None:
                    os.kill(pid, signal.SIGHUP)
                    time.sleep(0.0005)
                    os.kill(pid, signal.SIGHUP)

                t = threading.Thread(target=_fire_two_sighups, daemon=True)
                t.start()
                # Wait briefly on main thread so 1st SIGHUP is delivered here!
                time.sleep(0.2)
                t.join(timeout=1.0)
            return super().prepare_session(*a, **kw)

    def _adapter_factory(acfg: Any, **kw: Any) -> DetachedC3RunnerAdapter:
        return DoubleSighupAdapter(
            acfg,
            gcs_store=kw.get("gcs_store"),
            bucket_names=kw.get("bucket_names", ()),
            now_fn=lambda: FIXED_NOW,
            which_fn=lambda _b: "/usr/bin/colab",
            popen_fn=lambda cmd, **pkw: (launches.append(list(cmd)), _fake_proc(78301))[1],
            pid_alive_fn=lambda _p: True,
            pid_start_time_fn=lambda _p: "s-hup",
        )

    with pytest.raises(MonthlyDirectError, match="start_interrupted_before_grant"):
        run_start(
            cfg,
            gcs_store=slow_store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth_path,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=_adapter_factory,
            supervisor_spawner=lambda *a, **kw: (78302, "s"),
            discord_notifier=FakeDiscord(),
        )

    # Original SIGHUP handler MUST be restored in finally:!
    assert signal.getsignal(signal.SIGHUP) == orig_sighup
    # Cleanup completed fully despite 2nd SIGHUP!
    assert cleanup_hb_completed["done"] is True
    assert len(launches) == 0
    assert list(grants_dir.glob("*.json")) == []
    assert has_prior_run(run_dir_for(cfg.runs_root, rk)) is False
    hb_doc = slow_store.read_json(f"walk_forward/oof_cohorts/{cohort}/external_heartbeat.json")
    assert hb_doc is not None and hb_doc["stage"] == "oof_failed"

    # Retry with exact same grant succeeds (total launches = 1)!
    res2 = run_start(
        cfg,
        gcs_store=FakeGcsStore(bucket),
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=1),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=_make_real_adapter_factory(
            popen_fn=lambda cmd, **pkw: (launches.append(list(cmd)), _fake_proc(78303))[1]
        ),
        supervisor_spawner=lambda *a, **kw: (78304, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok is True
    assert len(launches) == 1


# ---------------------------------------------------------------------------
# 4. Must-Fix 1 Row 4: `state_written_by_us = True` BEFORE writing monthly_direct_state.json
# ---------------------------------------------------------------------------


def test_r5_mf1_interrupt_during_write_monthly_state_still_cleans_up_starting_state(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If interrupt fires right after monthly_direct_state.json is written on disk (before return), cleanup removes it!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="stwrite", grant_id="grant-r5stwrite-4444444444")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    store: FakeGcsStore = ctx["store"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    auth_path: Path = ctx["auth_path"]

    real_write_state = md_start_mod.write_monthly_state
    tripped = {"once": False}

    def _write_then_interrupt(rdir: Path, payload: Any, **kw: Any) -> Any:
        res = real_write_state(rdir, payload, **kw)
        if not tripped["once"] and str(payload.get("phase") or "") == "starting":
            tripped["once"] = True
            raise _StartSignalInterrupt(signal.SIGHUP)
        return res

    monkeypatch.setattr(md_start_mod, "write_monthly_state", _write_then_interrupt)
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(78401))[1]
    )

    with pytest.raises(MonthlyDirectError, match="start_interrupted_before_grant"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth_path,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (78402, "s"),
            discord_notifier=FakeDiscord(),
        )
    monkeypatch.setattr(md_start_mod, "write_monthly_state", real_write_state)
    assert tripped["once"] is True
    assert len(launches) == 0
    rdir = run_dir_for(cfg.runs_root, rk)
    assert not monthly_state_path(rdir).exists()
    assert has_prior_run(rdir) is False
    assert list(cfg.resolved_consumed_grants_dir.glob("*.json")) == []

    # Retry succeeds (total launches = 1)!
    res2 = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=1),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (78403, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res2.ok is True
    assert len(launches) == 1


# ---------------------------------------------------------------------------
# 5. SA Ruling #4: `commit_consumed` ENOSPC disk-full safety + parent directory fsync
# ---------------------------------------------------------------------------


def test_r5_sa4_enospc_during_commit_consumed_keeps_all_4_reserved_then_release_and_retry_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ENOSPC on 3rd file during commit_consumed -> 0 launches, 0 temps, ALL 4 stay `reserved`,
    release-reservation --execute -> retry succeeds (total launches = 1)!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="enospc", grant_id="grant-r5enospc-5555555555")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    store: FakeGcsStore = ctx["store"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    auth_path: Path = ctx["auth_path"]
    auth_obj = ctx["auth_obj"]
    grants_dir = cfg.resolved_consumed_grants_dir

    real_stage = ConsumedGrantStore._stage_temp_0600
    stage_calls = {"n": 0}

    def _enospc_on_3rd_temp(path: Path, payload_bytes: bytes) -> Path:
        stage_calls["n"] += 1
        if stage_calls["n"] == 3:
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_stage(path, payload_bytes)

    monkeypatch.setattr(ConsumedGrantStore, "_stage_temp_0600", staticmethod(_enospc_on_3rd_temp))
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(78501))[1]
    )

    with pytest.raises(AuthorizationValidationError, match="grant_commit_consumed_failed"):
        run_start(
            cfg,
            gcs_store=store,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth_path,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=adapter_factory,
            supervisor_spawner=lambda *a, **kw: (78502, "s"),
            discord_notifier=FakeDiscord(),
            pid_start_time_fn=lambda _p: "enospc-start-time",
        )
    monkeypatch.setattr(ConsumedGrantStore, "_stage_temp_0600", staticmethod(real_stage))

    assert stage_calls["n"] == 3
    assert len(launches) == 0
    # Zero leftover .tmp files!
    assert list(grants_dir.glob("*.tmp")) == []
    # ALL 4 markers MUST remain `"reserved"` (NOT half-consumed)!
    grant_store = ConsumedGrantStore(grants_dir)
    assert grant_store.inspect_grant_state(auth_obj) == "reserved"
    for mp in grant_store._marker_paths(auth_obj).values():
        assert json.loads(mp.read_text(encoding="utf-8"))["state"] == "reserved"

    # Manual release-reservation --execute (simulating reserving process exited) cleans up pre-launch artifacts!
    rel = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        reason="disk full during commit_consumed, freed disk space",
        now_fn=lambda: FIXED_NOW + timedelta(minutes=2),
        pid_alive_fn=lambda _p: False,
    )
    assert rel.ok is True and rel.released is True
    assert grant_store.inspect_grant_state(auth_obj) == "unused"
    assert has_prior_run(run_dir_for(cfg.runs_root, rk)) is False

    # Retry with exact same grant succeeds (total launches = 1) AND fsyncs parent dir BEFORE spawn!
    order: list[str] = []
    real_fsync_dir = md_auth_mod._fsync_dir

    def _spy_fsync_dir(p: Path) -> None:
        if p.resolve() == grants_dir.resolve():
            order.append("grants_dir_fsync")
        real_fsync_dir(p)

    monkeypatch.setattr(md_auth_mod, "_fsync_dir", _spy_fsync_dir)
    res2 = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=3),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=_make_real_adapter_factory(
            popen_fn=lambda cmd, **kw: (order.append("worker_spawn"), launches.append(list(cmd)), _fake_proc(78503))[2]
        ),
        supervisor_spawner=lambda *a, **kw: (78504, "s"),
        discord_notifier=FakeDiscord(),
        lifecycle_events=order,
    )
    assert res2.ok is True
    assert len(launches) == 1
    # Parent dir fsync MUST happen AFTER `state_starting_written` (during commit_consumed) and BEFORE `worker_spawn`!
    idx_state = order.index("state_starting_written")
    idx_spawn = order.index("worker_spawn")
    commit_fsyncs = [i for i, ev in enumerate(order) if ev == "grants_dir_fsync" and idx_state < i < idx_spawn]
    assert len(commit_fsyncs) >= 1, f"Missing commit_consumed parent dir fsync between state_starting_written and worker_spawn: {order}"


def test_r5_sa4_commit_consumed_replace_error_reverts_already_replaced_markers_to_reserved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If os.replace fails on 3rd marker during commit_consumed, markers 1 & 2 are reverted to `reserved`."""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="repfail", grant_id="grant-r5repfail-5656565656")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    auth_obj = ctx["auth_obj"]
    grants_dir = cfg.resolved_consumed_grants_dir
    grant_store = ConsumedGrantStore(grants_dir)
    tok = grant_store.reserve_once(
        auth_obj,
        reserved_at_utc=FIXED_NOW,
        reserving_pid=88881,
        reserving_pid_started_at="fake-t",
        run_id=ctx["rk"],
        session_id="r33-oof-repfail-5656565656",
    )

    real_replace = os.replace
    rep_calls = {"n": 0}

    def _fail_3rd_replace(src: Any, dst: Any) -> None:
        if str(grants_dir) in str(dst):
            rep_calls["n"] += 1
            if rep_calls["n"] == 3:
                raise OSError(errno.ENOSPC, "No space left on device")
        real_replace(src, dst)

    monkeypatch.setattr(os, "replace", _fail_3rd_replace)
    with pytest.raises(AuthorizationValidationError, match="grant_commit_consumed_failed"):
        grant_store.commit_consumed(auth_obj, reservation_token=tok, consumed_at_utc=FIXED_NOW)
    monkeypatch.setattr(os, "replace", real_replace)

    assert grant_store.inspect_grant_state(auth_obj) == "reserved"
    assert list(grants_dir.glob("*.tmp")) == []


# ---------------------------------------------------------------------------
# 6. `release-reservation` Negative Guards & Multi-Thread / Multi-Process Races
# ---------------------------------------------------------------------------


def test_r5_release_reservation_negative_guards_all_fail_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify every negative guard on `release-reservation` fails closed (and PID recycling is handled properly)."""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="guards", grant_id="grant-r5guards-6666666666")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    rk: str = ctx["rk"]
    auth_path: Path = ctx["auth_path"]
    auth_obj = ctx["auth_obj"]
    grants_dir = cfg.resolved_consumed_grants_dir
    grant_store = ConsumedGrantStore(grants_dir)
    sid = "r33-oof-guards-6666666666"
    tok = grant_store.reserve_once(
        auth_obj,
        reserved_at_utc=FIXED_NOW,
        reserving_pid=54321,
        reserving_pid_started_at="Mon Jan 3 09:00:00 2027",
        run_id=rk,
        session_id=sid,
    )

    # Guard A: Reserving process still alive (matching start time) -> REFUSED!
    r_alive = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda p: p == 54321,
        pid_start_time_fn=lambda _p: "Mon Jan 3 09:00:00 2027",
    )
    assert r_alive.ok is False and r_alive.released is False
    assert "reserving_process_still_alive" in r_alive.errors

    # Guard B: Reserving PID alive but start time unverifiable (None) -> REFUSED (fail closed)!
    r_unverif = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda p: p == 54321,
        pid_start_time_fn=lambda _p: None,
    )
    assert r_unverif.ok is False and r_unverif.released is False
    assert "reserving_process_start_time_unverifiable" in r_unverif.errors

    # Guard C: Reserving PID recycled (different start time) -> dry-run PASSES!
    r_recycled = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=False,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda p: p == 54321,
        pid_start_time_fn=lambda _p: "Mon Jan 3 11:00:00 2027",
    )
    assert r_recycled.ok is True and r_recycled.eligible is True
    assert r_recycled.checks["reserving_process"]["reason"] == "reserving_pid_recycled_original_dead"

    # Guard D: Grant expired (>24h) -> REFUSED!
    r_exp = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(hours=25),
        pid_alive_fn=lambda _p: False,
    )
    assert r_exp.ok is False and r_exp.released is False
    assert "grant_expired" in r_exp.errors

    # Guard E: Boot attempt exists in `boot_attempts.jsonl` -> REFUSED!
    ledger_path = cfg.boot_attempts_ledger
    assert ledger_path is not None
    orig_ledger = ledger_path.read_bytes()
    ledger_path.write_text(
        json.dumps(
            {
                "event": "boot_attempt",
                "ts_utc": (FIXED_NOW + timedelta(minutes=1)).isoformat(),
                "card_id": "1042",
                "accelerator": "A100",
                "transport": "public_api",
                "attempt_id": "att-1",
                "run_key": rk,
                "session_name": sid,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    r_boot = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_boot.ok is False and r_boot.released is False
    assert any("boot_attempt" in e for e in r_boot.errors)

    # Guard F: Boot ledger corrupt / unreadable / missing newline -> REFUSED!
    ledger_path.write_text('{"event":"boot_attempt"\n', encoding="utf-8")
    r_corrupt = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_corrupt.ok is False and r_corrupt.released is False
    assert any("boot_ledger_corrupt_json" in e for e in r_corrupt.errors)

    ledger_path.write_text('{"event":"boot_attempt","ts_utc":"2027-01-03T10:00:00+00:00"}', encoding="utf-8")
    r_nonl = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_nonl.ok is False and "boot_ledger_incomplete_last_line" in r_nonl.errors

    # Restore valid empty ledger.
    ledger_path.write_bytes(orig_ledger)

    # Guard G: `worker.pid` exists in session dir -> REFUSED!
    rdir = run_dir_for(cfg.runs_root, rk)
    sdir = rdir / "poller_sessions" / sid
    sdir.mkdir(parents=True, exist_ok=True, mode=0o700)
    wpid_file = sdir / "worker.pid"
    atomic_write_json_0600(wpid_file, {"pid": 99001, "pid_started_at": "x"})
    r_wpid = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_wpid.ok is False and "worker_pid_exists" in r_wpid.errors
    wpid_file.unlink()

    # Guard H: `worker.log` exists in session dir -> REFUSED!
    wlog_file = sdir / "worker.log"
    wlog_file.write_text("started\n", encoding="utf-8")
    r_wlog = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_wlog.ok is False and "worker_log_exists" in r_wlog.errors
    wlog_file.unlink()

    # Guard I: `run.json` exists (mode=start) -> REFUSED!
    rj = rdir / "run.json"
    rj.write_text('{"run_key":"x"}', encoding="utf-8")
    r_rj = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_rj.ok is False and "run_json_exists" in r_rj.errors
    rj.unlink()

    # Guard J: Half `"reserved"` / half `"consumed"` -> REFUSED!
    mpaths = list(grant_store._marker_paths(auth_obj).values())
    saved_0 = mpaths[0].read_bytes()
    saved_1 = mpaths[1].read_bytes()
    for p in mpaths[:2]:
        d = json.loads(p.read_text(encoding="utf-8"))
        d["state"] = "consumed"
        p.write_text(json.dumps(d) + "\n", encoding="utf-8")
    r_half = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_half.ok is False and r_half.released is False
    assert any("marker_state_not_reserved" in e for e in r_half.errors)
    # Restore markers and verify missing 1 marker is also refused.
    mpaths[0].write_bytes(saved_0)
    mpaths[1].write_bytes(saved_1)
    mpaths[3].unlink()
    r_missing = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
        pid_alive_fn=lambda _p: False,
    )
    assert r_missing.ok is False and r_missing.released is False
    assert any("marker_missing" in e for e in r_missing.errors)
    assert tok  # unused-var guard


def test_r5_release_reservation_concurrent_threads_and_processes_at_most_one_wins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """8-thread race AND 4-process race on `release-reservation --execute`: AT MOST 1 succeeds!"""
    # Part A: 8-thread race
    ctx_t = _setup_oof_case(tmp_path / "t", monkeypatch, suffix="race8t", grant_id="grant-r5race8t-7777777777")
    cfg_t: MonthlyDirectConfig = ctx_t["cfg"]
    gs_t = ConsumedGrantStore(cfg_t.resolved_consumed_grants_dir)
    gs_t.reserve_once(
        ctx_t["auth_obj"],
        reserved_at_utc=FIXED_NOW,
        reserving_pid=999981,
        reserving_pid_started_at="dead-t",
        run_id=ctx_t["rk"],
        session_id="r33-oof-race8t-7777777777",
    )
    barrier = threading.Barrier(8)

    def _worker_thread(_idx: int) -> bool:
        barrier.wait()
        res = run_release_reservation(
            cfg_t,
            authorization_file=ctx_t["auth_path"],
            execute=True,
            now_fn=lambda: FIXED_NOW + timedelta(minutes=5),
            pid_alive_fn=lambda _p: False,
        )
        return res.released

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes_t = list(pool.map(_worker_thread, range(8)))
    assert sum(1 for x in outcomes_t if x) == 1

    # Part B: 4-process real OS race via CLI (shadow mode so custom consumed-grants-dir passes!)
    ctx_p = _setup_oof_case(
        tmp_path / "p",
        monkeypatch,
        suffix="race4p",
        grant_id="grant-r5race4p-8888888888",
        target_is_shadow=True,
    )
    cfg_p: MonthlyDirectConfig = ctx_p["cfg"]
    gs_p = ConsumedGrantStore(cfg_p.resolved_consumed_grants_dir)
    # Create a real dead PID by spawning & waiting a trivial child!
    dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_proc.wait(timeout=5.0)
    # Use current UTC time so CLI subprocess (which uses datetime.now(timezone.utc)) sees grant within 24h!
    now_real = __import__("datetime").datetime.now(__import__("datetime").timezone.utc)
    auth_p_doc = json.loads(ctx_p["auth_path"].read_text(encoding="utf-8"))
    auth_p_doc["answered_at"] = (now_real - timedelta(minutes=2)).isoformat()
    ctx_p["auth_path"].write_text(json.dumps(auth_p_doc, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    loaded_p = ctx_p["loaded"]
    # Re-load auth with real-time answered_at (request created_at in fixture is in 2027, so set marker directly via reserve_once with now_real!).
    from scripts.r33_colab.monthly_direct.auth import (
        MonthlyAuthorization,
        compute_answer_fingerprint,
        compute_auth_content_sha256,
        compute_grant_tail10,
    )
    ans_dt = now_real - timedelta(minutes=2)
    auth_real = MonthlyAuthorization(
        request_sha256=auth_p_doc["request_sha256"],
        run_key=auth_p_doc["run_key"],
        kind=auth_p_doc["kind"],
        mode=auth_p_doc["mode"],
        target="shadow",
        cohort_id=auth_p_doc["cohort_id"],
        cu_cap=float(auth_p_doc["cu_cap"]),
        max_boot_attempts=int(auth_p_doc["max_boot_attempts"]),
        grant_id=auth_p_doc["grant_id"],
        grant_tail10=compute_grant_tail10(auth_p_doc["grant_id"]),
        question=auth_p_doc["question"],
        answer=auth_p_doc["answer"],
        answered_at=ans_dt.isoformat(),
        answered_at_dt=ans_dt,
        recorded_by="M1-c",
        content_sha256=compute_auth_content_sha256(auth_p_doc),
        answer_fingerprint=compute_answer_fingerprint(ans_dt, auth_p_doc["answer"]),
    )
    gs_p.reserve_once(
        auth_real,
        reserved_at_utc=now_real - timedelta(minutes=1),
        reserving_pid=dead_proc.pid,
        reserving_pid_started_at="dead-proc-lstart",
        run_id=ctx_p["rk"],
        session_id="r33-oof-race4p-8888888888",
    )

    cmd = [
        sys.executable,
        "-m",
        "scripts.r33_colab.monthly_direct",
        "release-reservation",
        "--runs-root",
        str(cfg_p.runs_root),
        "--repo-root",
        str(REPO_ROOT),
        "--boot-attempts-ledger",
        str(cfg_p.boot_attempts_ledger),
        "--consumed-grants-dir",
        str(cfg_p.resolved_consumed_grants_dir),
        "--authorization-file",
        str(ctx_p["auth_path"]),
        "--target",
        "shadow",
        "--execute",
    ]
    env_p = dict(os.environ)
    env_p["PYTHONPATH"] = str(REPO_ROOT)
    procs = [
        subprocess.Popen(cmd, cwd=str(REPO_ROOT), env=env_p, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        for _ in range(4)
    ]
    released_count = 0
    for p in procs:
        out, _err = p.communicate(timeout=15.0)
        if p.returncode == 0:
            parsed = json.loads(out)
            if parsed.get("released") is True:
                released_count += 1
    assert released_count == 1
    assert loaded_p is not None


# ---------------------------------------------------------------------------
# 7. Suggestion 1: Heartbeat write succeeds + readback 503 -> marked `oof_failed`!
# ---------------------------------------------------------------------------


def test_r5_suggestion1_heartbeat_write_succeeds_readback_503_marks_formal_heartbeat_failed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If heartbeat write_json succeeds but read_json (readback) hits repeated 503,
    cleanup MUST mark formal heartbeat `oof_failed` (NOT leave stuck in `oof_authorized`)!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="sug1", grant_id="grant-r5sug1-9191919191")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    bucket: FakeGcsBucket = ctx["bucket"]
    cohort: str = ctx["cohort"]
    auth_path: Path = ctx["auth_path"]

    class Readback503Store(FakeGcsStore):
        def __init__(self, b: FakeGcsBucket) -> None:
            super().__init__(b)
            self.hb_reads = 0

        def read_json(self, path: str) -> Any:
            if path.endswith("external_heartbeat.json"):
                self.hb_reads += 1
                raise RuntimeError("503 Service Unavailable during readback")
            return super().read_json(path)

    flaky = Readback503Store(bucket)
    launches: list[list[str]] = []
    with pytest.raises(RuntimeError, match="503"):
        run_start(
            cfg,
            gcs_store=flaky,
            cohort_id=cohort,
            kind="oof",
            authorization_file=auth_path,
            execute=True,
            now_fn=lambda: FIXED_NOW,
            adc_checker=_ok_adc,
            colab_auth_checker=_ok_colab,
            verify_pkgs_checker=_ok_pkgs,
            adapter_factory=_make_real_adapter_factory(
                popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(78601))[1]
            ),
            supervisor_spawner=lambda *a, **kw: (78602, "s"),
            discord_notifier=FakeDiscord(),
        )
    assert flaky.hb_reads == 3
    assert len(launches) == 0
    # Inspect underlying bucket directly: formal heartbeat MUST be marked `oof_failed`, NOT `oof_authorized`!
    hb_path = f"walk_forward/oof_cohorts/{cohort}/external_heartbeat.json"
    hb_doc = FakeGcsStore(bucket).read_json(hb_path)
    assert hb_doc is not None
    assert hb_doc["stage"] == "oof_failed"


# ---------------------------------------------------------------------------
# 8. Suggestion 2: Fast `supervise` during `starting`/`possibly_started`
# ---------------------------------------------------------------------------


def test_r5_suggestion2_fast_supervise_waits_grace_window_and_checks_persisted_pid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When `supervise` attaches to `starting`/`possibly_started` before `worker.pid` exists:
    (a) waits bounded grace window and sees late `worker.pid` -> returns `running`;
    (b) honors alive persisted `worker_pid` in monthly_direct_state.json -> returns `running`;
    (c) after grace expires with no worker -> concludes `interrupted`."""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="sug2", grant_id="grant-r5sug2-9292929292")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    store: FakeGcsStore = ctx["store"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    rdir = run_dir_for(cfg.runs_root, rk)
    sid = "r33-oof-sug2-9292929292"
    sess_dir = rdir / "poller_sessions" / sid
    sess_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    worker_pid = 78701

    def _reset_starting(*, persisted_worker_pid: int | None = None) -> None:
        (sess_dir / "worker.pid").unlink(missing_ok=True)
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
                "worker_pid": persisted_worker_pid,
                "worker_pid_started_at": ("w-sug2" if persisted_worker_pid else None),
                "supervisor_pid": None,
                "authorized_at": FIXED_NOW.isoformat(),
            },
            now_utc=FIXED_NOW,
        )

    # (a) worker.pid written on 2nd sleep step during grace window -> returns `running`!
    _reset_starting(persisted_worker_pid=None)
    sleep_calls = {"n": 0}

    def _sleep_writes_pid(_sec: float) -> None:
        sleep_calls["n"] += 1
        if sleep_calls["n"] == 2:
            atomic_write_json_0600(
                sess_dir / "worker.pid",
                {"session_id": sid, "pid": worker_pid, "pid_started_at": "w-sug2"},
            )

    adapter_a = DetachedC3RunnerAdapter(
        cfg.build_c3_adapter_config(target="formal", shadow_prefix=None),
        gcs_store=store,
        now_fn=lambda: FIXED_NOW,
        which_fn=lambda _b: "/usr/bin/colab",
        popen_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("supervise must never spawn")),
        pid_alive_fn=lambda p: p == worker_pid,
        pid_start_time_fn=lambda _p: "w-sug2",
    )
    sup_a = MonthlyDirectSupervisor(
        cfg,
        request=ctx["loaded"].request,
        target="formal",
        shadow_prefix=None,
        adapter=adapter_a,
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
        sleep_fn=_sleep_writes_pid,
        starting_grace_seconds=0.1,
        starting_grace_poll_interval_s=0.02,
    )
    res_a = sup_a.run_one_cycle()
    assert res_a.status == "running"
    assert sleep_calls["n"] == 2

    # (b) worker.pid never appears, but persisted worker_pid in monthly_direct_state.json IS alive -> `running`!
    _reset_starting(persisted_worker_pid=worker_pid)
    sup_b = MonthlyDirectSupervisor(
        cfg,
        request=ctx["loaded"].request,
        target="formal",
        shadow_prefix=None,
        adapter=adapter_a,
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
        sleep_fn=lambda _s: None,
        starting_grace_seconds=0.05,
        starting_grace_poll_interval_s=0.01,
    )
    res_b = sup_b.run_one_cycle()
    assert res_b.status == "running"

    # (c) Neither worker.pid nor live persisted PID appears after grace expires -> concludes `interrupted`!
    _reset_starting(persisted_worker_pid=None)
    sup_c = MonthlyDirectSupervisor(
        cfg,
        request=ctx["loaded"].request,
        target="formal",
        shadow_prefix=None,
        adapter=adapter_a,
        heartbeat_client=MonthlyHeartbeatClient(store, now_fn=lambda: FIXED_NOW),
        discord_notifier=FakeDiscord(),
        now_fn=lambda: FIXED_NOW,
        sleep_fn=lambda _s: None,
        starting_grace_seconds=0.05,
        starting_grace_poll_interval_s=0.01,
    )
    res_c = sup_c.run_one_cycle()
    assert res_c.status == "interrupted"


# ---------------------------------------------------------------------------
# 9. Suggestion 3: `status` returns ok=False and exit code 1 when `interrupted`
# ---------------------------------------------------------------------------


def test_r5_suggestion3_status_returns_nonzero_when_interrupted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """`status` MUST return ok=False and CLI exit code 1 when stage == 'interrupted'."""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="sug3", grant_id="grant-r5sug3-9393939393")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    rk: str = ctx["rk"]
    rdir = run_dir_for(cfg.runs_root, rk)
    write_monthly_state(
        rdir,
        {
            "run_key": rk,
            "cohort_id": ctx["cohort"],
            "request_kind": "oof",
            "target": "formal",
            "phase": "interrupted",
            "last_detail": "session_lost_mid_fold",
            "authorized_at": FIXED_NOW.isoformat(),
        },
        now_utc=FIXED_NOW,
    )
    st = get_status(cfg, run_key=rk, now_utc=FIXED_NOW, pid_alive_fn=lambda _p: False)
    assert st["stage"] == "interrupted"
    assert st["ok"] is False
    assert any("run_interrupted" in e for e in st["errors"])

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
    assert out["ok"] is False and out["stage"] == "interrupted"


# ---------------------------------------------------------------------------
# 10. Suggestion 4 (3 Missed Mutations!):
#     (1) Mismatched reservation_token -> REFUSED
#     (2) Grant in `consumed` state -> REFUSED
#     (3) `format_supervise_recovery_command` & `format_release_reservation_command`
#         when `repo_root` contains spaces -> properly shell-quoted with shlex.quote!
# ---------------------------------------------------------------------------


def test_r5_suggestion4_missed_mutation1_mismatched_reservation_token_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missed Mutation 1: Releasing reservation with mismatched reservation_token MUST refuse!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="mm1", grant_id="grant-r5mm1-9494949494")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    auth_obj = ctx["auth_obj"]
    grant_store = ConsumedGrantStore(cfg.resolved_consumed_grants_dir)
    real_tok = grant_store.reserve_once(
        auth_obj,
        reserved_at_utc=FIXED_NOW,
        reserving_pid=999971,
        reserving_pid_started_at="dead-mm1",
        run_id=ctx["rk"],
        session_id="r33-oof-mm1-9494949494",
    )
    assert grant_store.release_reservation(auth_obj, reservation_token="wrong-token-0000") is False
    assert grant_store.inspect_grant_state(auth_obj) == "reserved"

    # Also test manual `release-reservation` with wrong expected_reservation_token -> REFUSED!
    rel_wrong = run_release_reservation(
        cfg,
        authorization_file=ctx["auth_path"],
        expected_reservation_token="wrong-token-0000",
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=2),
        pid_alive_fn=lambda _p: False,
    )
    assert rel_wrong.ok is False and rel_wrong.released is False
    assert "reservation_token_mismatch" in rel_wrong.errors
    assert grant_store.inspect_grant_state(auth_obj) == "reserved"
    # Verify real token still works for internal cleanup.
    assert grant_store.release_reservation(auth_obj, reservation_token=real_tok) is True


def test_r5_suggestion4_missed_mutation2_consumed_state_release_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missed Mutation 2: Releasing a grant whose state is `consumed` MUST refuse!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="mm2", grant_id="grant-r5mm2-9595959595")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    auth_obj = ctx["auth_obj"]
    grant_store = ConsumedGrantStore(cfg.resolved_consumed_grants_dir)
    tok = grant_store.reserve_once(
        auth_obj,
        reserved_at_utc=FIXED_NOW,
        reserving_pid=999972,
        reserving_pid_started_at="dead-mm2",
        run_id=ctx["rk"],
        session_id="r33-oof-mm2-9595959595",
    )
    grant_store.commit_consumed(auth_obj, reservation_token=tok, consumed_at_utc=FIXED_NOW)
    assert grant_store.inspect_grant_state(auth_obj) == "consumed"

    # Both `ConsumedGrantStore.release_reservation` AND `run_release_reservation` MUST REFUSE!
    assert grant_store.release_reservation(auth_obj, reservation_token=tok) is False
    assert grant_store.inspect_grant_state(auth_obj) == "consumed"

    rel_consumed = run_release_reservation(
        cfg,
        authorization_file=ctx["auth_path"],
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=2),
        pid_alive_fn=lambda _p: False,
    )
    assert rel_consumed.ok is False and rel_consumed.released is False
    assert any("marker_state_not_reserved" in e and "consumed" in e for e in rel_consumed.errors)
    assert grant_store.inspect_grant_state(auth_obj) == "consumed"


def test_r5_suggestion4_missed_mutation3_recovery_and_release_commands_quote_repo_root_with_spaces(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Missed Mutation 3: `format_supervise_recovery_command` & `format_release_reservation_command`
    when `repo_root` contains spaces MUST properly shell-quote with `shlex.quote`!"""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="mm3", grant_id="grant-r5mm3-9696969696")
    spaced_repo = tmp_path / "my repo path with spaces"
    spaced_repo.mkdir(parents=True, exist_ok=True)
    cfg = MonthlyDirectConfig(**{**ctx["cfg"].__dict__, "repo_root": spaced_repo})

    sup_cmd = format_supervise_recovery_command(
        cfg,
        cohort_id=ctx["cohort"],
        kind="oof",
        target="formal",
    )
    rel_cmd = format_release_reservation_command(
        cfg,
        grant_id="grant-r5mm3-9696969696",
        run_key=ctx["rk"],
        target="formal",
        execute=True,
    )
    expected_cd_prefix = f"cd {shlex.quote(str(spaced_repo.resolve()))} && "
    assert sup_cmd.startswith(expected_cd_prefix), f"unquoted cd in supervise cmd: {sup_cmd}"
    assert rel_cmd.startswith(expected_cd_prefix), f"unquoted cd in release cmd: {rel_cmd}"

    # Verify the `cd <path>` part actually executes cleanly in `/bin/sh -c` from `/tmp`!
    cd_only_sup = sup_cmd.split(" && ", 1)[0]
    cd_only_rel = rel_cmd.split(" && ", 1)[0]
    for cd_part in (cd_only_sup, cd_only_rel):
        proc = subprocess.run(
            ["/bin/sh", "-c", f"{cd_part} && pwd"],
            cwd="/tmp",
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"shell cd failed: {proc.stderr}"
        assert Path(proc.stdout.strip()).resolve() == spaced_repo.resolve()


def test_r5_release_reservation_cli_dry_run_and_execute_and_formal_custom_dir_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Verify `release-reservation` CLI dry-run, `--execute`, and formal custom-dir rejection."""
    ctx = _setup_oof_case(tmp_path, monkeypatch, suffix="clirel", grant_id="grant-r5clirel-9797979797")
    cfg: MonthlyDirectConfig = ctx["cfg"]
    rk: str = ctx["rk"]
    auth_path: Path = ctx["auth_path"]
    auth_obj = ctx["auth_obj"]
    grants_dir = cfg.resolved_consumed_grants_dir

    # Reject custom --consumed-grants-dir in formal mode!
    rc_bad = cli_main(
        [
            "release-reservation",
            "--runs-root",
            str(cfg.runs_root),
            "--repo-root",
            str(cfg.repo_root),
            "--boot-attempts-ledger",
            str(cfg.boot_attempts_ledger),
            "--consumed-grants-dir",
            str(tmp_path / "sneaky_dir"),
            "--authorization-file",
            str(auth_path),
            "--target",
            "formal",
        ]
    )
    assert rc_bad == 1
    assert "formal_custom_consumed_grants_dir_forbidden" in capsys.readouterr().err

    # Reserve with real dead PID and current real UTC time so CLI (using datetime.now) sees valid 24h window.
    dead_proc = subprocess.Popen([sys.executable, "-c", "pass"])
    dead_proc.wait(timeout=5.0)
    from datetime import datetime, timezone

    now_real = datetime.now(timezone.utc)
    auth_doc = json.loads(auth_path.read_text(encoding="utf-8"))
    auth_doc["answered_at"] = (now_real - timedelta(minutes=2)).isoformat()
    auth_path.write_text(json.dumps(auth_doc, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    from scripts.r33_colab.monthly_direct.auth import (
        MonthlyAuthorization,
        compute_answer_fingerprint,
        compute_auth_content_sha256,
        compute_grant_tail10,
    )

    ans_dt = now_real - timedelta(minutes=2)
    auth_real = MonthlyAuthorization(
        request_sha256=auth_doc["request_sha256"],
        run_key=auth_doc["run_key"],
        kind=auth_doc["kind"],
        mode=auth_doc["mode"],
        target="formal",
        cohort_id=auth_doc["cohort_id"],
        cu_cap=float(auth_doc["cu_cap"]),
        max_boot_attempts=int(auth_doc["max_boot_attempts"]),
        grant_id=auth_doc["grant_id"],
        grant_tail10=compute_grant_tail10(auth_doc["grant_id"]),
        question=auth_doc["question"],
        answer=auth_doc["answer"],
        answered_at=ans_dt.isoformat(),
        answered_at_dt=ans_dt,
        recorded_by="M1-c",
        content_sha256=compute_auth_content_sha256(auth_doc),
        answer_fingerprint=compute_answer_fingerprint(ans_dt, auth_doc["answer"]),
    )
    gs = ConsumedGrantStore(grants_dir)
    gs.reserve_once(
        auth_real,
        reserved_at_utc=now_real - timedelta(minutes=1),
        reserving_pid=dead_proc.pid,
        reserving_pid_started_at="dead-cli-lstart",
        run_id=rk,
        session_id="r33-oof-clirel-9797979797",
    )

    # Dry-run CLI -> exit 0, eligible=True, released=False, markers untouched!
    rc_dry = cli_main(
        [
            "release-reservation",
            "--runs-root",
            str(cfg.runs_root),
            "--repo-root",
            str(cfg.repo_root),
            "--boot-attempts-ledger",
            str(cfg.boot_attempts_ledger),
            "--authorization-file",
            str(auth_path),
            "--target",
            "formal",
        ]
    )
    assert rc_dry == 0
    dry_out = json.loads(capsys.readouterr().out)
    assert dry_out["ok"] is True and dry_out["dry_run"] is True and dry_out["released"] is False
    assert gs.inspect_grant_state(auth_real) == "reserved"

    # Execute CLI -> exit 0, released=True, markers removed!
    rc_exec = cli_main(
        [
            "release-reservation",
            "--runs-root",
            str(cfg.runs_root),
            "--repo-root",
            str(cfg.repo_root),
            "--boot-attempts-ledger",
            str(cfg.boot_attempts_ledger),
            "--authorization-file",
            str(auth_path),
            "--target",
            "formal",
            "--reason",
            "cli test release",
            "--execute",
        ]
    )
    assert rc_exec == 0
    exec_out = json.loads(capsys.readouterr().out)
    assert exec_out["ok"] is True and exec_out["released"] is True
    assert gs.inspect_grant_state(auth_real) == "unused"
    assert auth_obj is not None

