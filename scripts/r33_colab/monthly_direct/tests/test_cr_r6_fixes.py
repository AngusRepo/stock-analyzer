"""CR r5 -> r6 regression & behavioral test suite for Card #1042 (`monthly_direct`).

Covers EVERY CR r5 Must-Fix item and SA Rulings #1-#4:
- Must-Fix 1 (SA Ruling #1 — Resume `release-reservation` & `status`):
  1. First boot fails during venv/env (boot_attempts.jsonl has runner record WITHOUT `session_name`,
     monthly_direct_state.json has prior `phase="failed"`, `active_session_id=prior_sid`,
     `worker_pid=<dead_pid>`, `grant_id=grant1`, `sessions=[prior_sess]`).
     New `mode=resume` grant gets `SIGKILL` (real OS child process) right after `reserve_once`
     (BEFORE prepare download / BEFORE writing `starting` state):
     -> `status` reports stuck reservation with dry-run & `--execute` commands,
     -> `release-reservation` dry-run eligible (0 writes),
     -> `release-reservation --execute` succeeds,
     -> retry with SAME `mode=resume` grant succeeds with only +1 boot!
  2. Same resume flow killed AFTER writing `starting` state (`phase="starting"`,
     `active_session_id=resume_sid`, `worker_pid=None`, `grant_id=resume_grant`):
     -> `status` reports `stage="stuck_reservation"` with commands,
     -> `release-reservation --execute` succeeds (preserving `sessions` / `has_prior_run`),
     -> retry with SAME `mode=resume` grant succeeds with only +1 boot!
  3. Counterexample: boot attempt recorded within 5s before OR at/after reservation timestamp
     (including exact `reserved_at - 5s` boundary) -> `release-reservation` MUST REFUSE
     (`boot_attempt_after_reservation`), while `reserved_at - 6s` is allowed!
  4. Counterexample: `monthly_direct_state.json` has `worker_pid` on the CURRENT resume session
     (`active_session_id == resume_sid`) -> `release-reservation` MUST STILL REFUSE
     (`monthly_state_has_worker_pid`)!
  5. Counterexample: active `mode=resume` currently downloading (live reserving OS process,
     prior state was `failed` with `grant1`, new reservation has `grant2`) ->
     `status` MUST NOT report `"stuck_reservation"` (`stuck_reservation is None`, no release cmd)!
- Must-Fix 2 (SA Ruling #1 — Locale & Timezone invariant `default_pid_start_time`):
  1. Calling `default_pid_start_time(os.getpid())` across different `LC_ALL` / `TZ` combinations
     (`zh_TW.UTF-8` + `Asia/Taipei`, `C` + `UTC`, `en_US.UTF-8` + `America/Los_Angeles`,
     `ja_JP.UTF-8` + `Asia/Tokyo`) returns the EXACT same non-empty string!
  2. Live reserving OS child process started under one locale/TZ (`en_US.UTF-8` + `America/Los_Angeles`):
     running `release-reservation --execute` under `zh_TW.UTF-8` + `UTC` AND `zh_TW.UTF-8` + `Asia/Taipei`
     MUST REFUSE (`reserving_process_still_alive`), and succeeds only after the child exits!
- SA Ruling #2 (Incomplete 1-3 of 4 reservation files):
  - Partial reservation (2 of 4 files present — both with `grant_*.json` present and with
    `grant_*.json` missing) -> `release-reservation` refuses (fail-closed!), AND `status`
    explicitly outputs `"這份不能解，要新的授權"` and does NOT emit a doomed
    `release-reservation --execute` command!
- SA Ruling #3 (Suggestions 2 & 3):
  - Suggestion 2: `preflight` with non-equivalent / missing / grade-D models -> `errors`
    includes `models_not_equivalent` WITH the exact blocked model names matching
    `cross_env_guard["blocked_models"]`!
  - Suggestion 3: dead `release_audit_content_` check is removed from `release.py` and a stray
    `release_audit_content_<sha>.json` file does not falsely block a first-time release.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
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

from scripts.r33_colab.monthly_direct import config as md_config_mod
from scripts.r33_colab.monthly_direct import release as md_release_mod
from scripts.r33_colab.monthly_direct.auth import (
    ConsumedGrantStore,
    load_and_validate_authorization,
)
from scripts.r33_colab.monthly_direct.cli import main as cli_main
from scripts.r33_colab.monthly_direct.config import MonthlyDirectConfig
from scripts.r33_colab.monthly_direct.preflight import load_and_verify_request, run_preflight
from scripts.r33_colab.monthly_direct.release import run_release_reservation
from scripts.r33_colab.monthly_direct.start import run_start
from scripts.r33_colab.monthly_direct.state import (
    has_prior_run,
    read_monthly_state,
    run_dir_for,
    write_monthly_state,
)
from scripts.r33_colab.monthly_direct.supervisor import get_status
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
from scripts.r33_colab.poller.c3_adapter import default_pid_start_time
from scripts.r33_colab.verify_publish.tests.conftest import build_oof_outbox_fixture


@pytest.fixture(autouse=True)
def _isolate_r6_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Any:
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


def _spawn_reserving_child(
    *,
    auth_path: Path,
    auth_obj: Any,
    grants_dir: Path,
    rk: str,
    session_id: str,
    reserved_at_iso: str,
    ready_flag: Path,
    extra_env: dict[str, str] | None = None,
) -> subprocess.Popen[str]:
    """Spawn a real OS child Python process that calls `reserve_once` with its real PID & lstart, then waits."""
    child_code = f"""
import json, sys, time
from datetime import datetime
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
tok = store.reserve_once(
    auth,
    reserved_at_utc=datetime.fromisoformat({reserved_at_iso!r}),
    run_id={rk!r},
    session_id={session_id!r},
)
Path({str(ready_flag)!r}).write_text(tok, encoding='utf-8')
time.sleep(60)
"""
    env = dict(os.environ)
    if extra_env:
        env.update(extra_env)
    child = subprocess.Popen(
        [sys.executable, "-c", child_code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    deadline = time.monotonic() + 10.0
    while not ready_flag.exists() and time.monotonic() < deadline:
        if child.poll() is not None:
            out, err = child.communicate(timeout=2)
            raise AssertionError(f"Reserving child exited early rc={child.returncode}: out={out!r} err={err!r}")
        time.sleep(0.02)
    assert ready_flag.exists(), "Reserving child did not complete reserve_once in time"
    return child


def _seed_failed_first_boot_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    suffix: str,
    first_grant_id: str,
    resume_grant_id: str,
    first_boot_ts: datetime,
    resume_answered_at: datetime,
) -> dict[str, Any]:
    """Create a run whose 1st boot failed during venv/env, ready for a `mode=resume` grant."""
    env = _make_base_env(tmp_path, target_is_shadow=False, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = f"active8-oof-r33-2027-01-03-{suffix}"
    fx = build_oof_outbox_fixture(
        tmp_path / f"fx_{suffix}",
        cohort_id=cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    req_path, req_sha, rk = _seed_oof_gcs_request(bucket, fx)

    # First boot ran with grant1, recorded a runner boot_attempt WITHOUT `session_name`, then failed in venv/env.
    prior_sid = f"r33-oof-{suffix}-prior1111"
    rdir = run_dir_for(cfg.runs_root, rk)
    rdir.mkdir(parents=True, exist_ok=True)
    # Runner boot ledger entry (mirrors real runner: run_key + attempt_id + ts_utc, NO session_name).
    boot_ledger: Path = env["boot_ledger"]
    boot_rec = {
        "event": "boot_attempt",
        "attempt_id": f"{rk}_attempt_1",
        "run_key": rk,
        "card_id": rk,
        "accelerator": "A100",
        "ts_utc": first_boot_ts.astimezone(timezone.utc).isoformat(),
    }
    boot_ledger.write_text(json.dumps(boot_rec, sort_keys=True) + "\n", encoding="utf-8")
    os.chmod(boot_ledger, 0o600)

    # Prior run failed state with a dead prior worker_pid and prior sessions history.
    write_monthly_state(
        rdir,
        {
            "run_key": rk,
            "cohort_id": cohort,
            "request_kind": "oof",
            "target": "formal",
            "phase": "failed",
            "possibly_started": False,
            "last_detail": "venv_setup_failed_on_colab_vm",
            "active_session_id": prior_sid,
            "grant_id": first_grant_id,
            "authorized_at": first_boot_ts.astimezone(timezone.utc).isoformat(),
            "worker_pid": 999981,
            "worker_pid_started_at": "Mon Jan 03 01:00:00 2027",
            "supervisor_pid": None,
            "supervisor_pid_started_at": None,
            "sessions": [
                {
                    "session_id": prior_sid,
                    "grant_id": first_grant_id,
                    "mode": "start",
                    "effective_stage_cu_cap": 600.0,
                    "started_at": first_boot_ts.astimezone(timezone.utc).isoformat(),
                }
            ],
        },
        now_utc=first_boot_ts,
    )
    assert has_prior_run(rdir) is True

    # Issue a new `mode=resume` authorization grant.
    resume_auth_path = _write_auth_file(
        tmp_path / f"auth_resume_{suffix}.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        mode="resume",
        target="formal",
        cohort_id=cohort,
        grant_id=resume_grant_id,
        answered_at=resume_answered_at.astimezone(timezone.utc).isoformat(),
        answer=f"Go ahead resume {suffix}",
    )
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    resume_auth = load_and_validate_authorization(
        resume_auth_path,
        request=loaded.request,
        now_utc=resume_answered_at + timedelta(minutes=1),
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
        "rdir": rdir,
        "boot_ledger": boot_ledger,
        "prior_sid": prior_sid,
        "first_grant_id": first_grant_id,
        "resume_auth_path": resume_auth_path,
        "resume_auth": resume_auth,
        "loaded": loaded,
    }


# ---------------------------------------------------------------------------
# 1. Must-Fix 1: Resume killed right after reserve_once (BEFORE prepare/starting)
# ---------------------------------------------------------------------------


def test_r6_mf1_resume_sigkill_after_reserve_before_prepare_then_status_release_and_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """First boot failed in venv/env -> resume SIGKILL right after reserve_once -> status + release + retry (+1 boot)."""
    t_first_boot = FIXED_NOW - timedelta(minutes=10)
    t_resume_auth = FIXED_NOW
    t_reserved = FIXED_NOW + timedelta(minutes=1)
    ctx = _seed_failed_first_boot_run(
        tmp_path,
        monkeypatch,
        suffix="respre",
        first_grant_id="grant-r6first-1111111111",
        resume_grant_id="grant-r6respre-2222222222",
        first_boot_ts=t_first_boot,
        resume_answered_at=t_resume_auth,
    )
    cfg: MonthlyDirectConfig = ctx["cfg"]
    store: FakeGcsStore = ctx["store"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    resume_auth_path: Path = ctx["resume_auth_path"]
    resume_auth = ctx["resume_auth"]
    grants_dir = cfg.resolved_consumed_grants_dir
    grant_store = ConsumedGrantStore(grants_dir)
    resume_sid = "r33-oof-respre-resume2222"

    child = _spawn_reserving_child(
        auth_path=resume_auth_path,
        auth_obj=resume_auth,
        grants_dir=grants_dir,
        rk=rk,
        session_id=resume_sid,
        reserved_at_iso=t_reserved.isoformat(),
        ready_flag=tmp_path / "respre_ready.flag",
    )
    try:
        os.kill(child.pid, signal.SIGKILL)
        child.wait(timeout=5.0)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5.0)

    # `status` MUST detect the stuck resume reservation even though mstate still has grant1 & phase="failed"!
    st = get_status(cfg, run_key=rk, cohort_id=cohort, kind="oof", now_utc=t_reserved + timedelta(minutes=1))
    assert st["ok"] is False
    assert st["stuck_reservation"] is not None
    assert st["stuck_reservation"]["detected"] is True
    assert st["stuck_reservation"]["releasable"] is True
    assert st["stuck_reservation"]["grant_id"] == resume_auth.grant_id
    assert st["stuck_reservation"]["reserving_pid_alive"] is False
    assert st["release_reservation_dry_run_command"] is not None
    assert "release-reservation" in st["release_reservation_dry_run_command"]
    assert st["release_reservation_execute_command"] is not None
    assert "--execute" in st["release_reservation_execute_command"]

    rc_st = cli_main(
        [
            "status",
            "--repo-root",
            str(cfg.repo_root),
            "--runs-root",
            str(cfg.runs_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--boot-attempts-ledger",
            str(cfg.boot_attempts_ledger),
            "--run-key",
            rk,
        ]
    )
    assert rc_st == 1
    capsys.readouterr()

    # Dry-run `release-reservation`: eligible, 0 mutations!
    before_files = sorted(p.name for p in grants_dir.iterdir())
    dry_res = run_release_reservation(
        cfg,
        grant_id=resume_auth.grant_id,
        run_key=rk,
        target="formal",
        execute=False,
        now_fn=lambda: t_reserved + timedelta(minutes=2),
    )
    assert dry_res.ok is True
    assert dry_res.eligible is True
    assert dry_res.released is False
    assert sorted(p.name for p in grants_dir.iterdir()) == before_files

    # `--execute` succeeds despite prior boot_attempt (no session_name) and prior worker_pid in mstate!
    exec_res = run_release_reservation(
        cfg,
        grant_id=resume_auth.grant_id,
        run_key=rk,
        target="formal",
        execute=True,
        reason="resume sigkill right after reserve_once",
        now_fn=lambda: t_reserved + timedelta(minutes=3),
    )
    assert exec_res.ok is True
    assert exec_res.released is True
    assert grant_store.inspect_grant_state(resume_auth) == "unused"
    assert has_prior_run(ctx["rdir"]) is True

    # Retry with the EXACT SAME resume grant succeeds with only +1 boot!
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(78610))[1]
    )
    res_retry = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=resume_auth_path,
        execute=True,
        now_fn=lambda: t_reserved + timedelta(minutes=4),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (78601, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res_retry.ok is True
    assert res_retry.mode == "resume"
    assert len(launches) == 1
    assert grant_store.inspect_grant_state(resume_auth) == "consumed"


# ---------------------------------------------------------------------------
# 2. Must-Fix 1: Resume killed AFTER writing `starting` state
# ---------------------------------------------------------------------------


def test_r6_mf1_resume_sigkill_after_writing_starting_state_then_status_release_and_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Resume killed AFTER writing `starting` state -> status + release-reservation --execute + retry (+1 boot)."""
    t_first_boot = FIXED_NOW - timedelta(minutes=15)
    t_resume_auth = FIXED_NOW
    t_reserved = FIXED_NOW + timedelta(minutes=1)
    ctx = _seed_failed_first_boot_run(
        tmp_path,
        monkeypatch,
        suffix="resstart",
        first_grant_id="grant-r6first-3333333333",
        resume_grant_id="grant-r6resstart-4444444444",
        first_boot_ts=t_first_boot,
        resume_answered_at=t_resume_auth,
    )
    cfg: MonthlyDirectConfig = ctx["cfg"]
    store: FakeGcsStore = ctx["store"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    rdir: Path = ctx["rdir"]
    resume_auth_path: Path = ctx["resume_auth_path"]
    resume_auth = ctx["resume_auth"]
    grants_dir = cfg.resolved_consumed_grants_dir
    grant_store = ConsumedGrantStore(grants_dir)
    resume_sid = "r33-oof-resstart-resume4444"

    child = _spawn_reserving_child(
        auth_path=resume_auth_path,
        auth_obj=resume_auth,
        grants_dir=grants_dir,
        rk=rk,
        session_id=resume_sid,
        reserved_at_iso=t_reserved.isoformat(),
        ready_flag=tmp_path / "resstart_ready.flag",
    )
    try:
        # Simulate resume having written `starting` state (with worker_pid=None, active_session_id=resume_sid)
        # before getting SIGKILL'd prior to commit_consumed/worker spawn.
        prev_mstate = read_monthly_state(rdir)
        assert prev_mstate is not None
        write_monthly_state(
            rdir,
            {
                **prev_mstate,
                "phase": "starting",
                "possibly_started": True,
                "active_session_id": resume_sid,
                "grant_id": resume_auth.grant_id,
                "worker_pid": None,
                "worker_pid_started_at": None,
            },
            now_utc=t_reserved + timedelta(seconds=10),
        )
        os.kill(child.pid, signal.SIGKILL)
        child.wait(timeout=5.0)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5.0)

    # `status` MUST report `stage == "stuck_reservation"` with release commands!
    st = get_status(cfg, run_key=rk, cohort_id=cohort, kind="oof", now_utc=t_reserved + timedelta(minutes=1))
    assert st["ok"] is False
    assert st["stage"] == "stuck_reservation"
    assert st["stuck_reservation"] is not None
    assert st["stuck_reservation"]["detected"] is True
    assert st["stuck_reservation"]["grant_id"] == resume_auth.grant_id
    assert st["release_reservation_dry_run_command"] is not None
    assert st["release_reservation_execute_command"] is not None
    assert "--execute" in st["release_reservation_execute_command"]

    # `release-reservation --execute` succeeds and preserves prior `sessions` so `has_prior_run` stays True!
    exec_res = run_release_reservation(
        cfg,
        grant_id=resume_auth.grant_id,
        run_key=rk,
        target="formal",
        execute=True,
        reason="resume sigkill after writing starting state",
        now_fn=lambda: t_reserved + timedelta(minutes=2),
    )
    assert exec_res.ok is True
    assert exec_res.released is True
    assert grant_store.inspect_grant_state(resume_auth) == "unused"
    assert has_prior_run(rdir) is True
    post_mstate = read_monthly_state(rdir)
    assert post_mstate is not None
    assert post_mstate["phase"] == "interrupted"
    assert post_mstate["active_session_id"] == ctx["prior_sid"]

    # Retry with the EXACT SAME resume grant succeeds with only +1 boot!
    launches: list[list[str]] = []
    adapter_factory = _make_real_adapter_factory(
        popen_fn=lambda cmd, **kw: (launches.append(list(cmd)), _fake_proc(78610))[1]
    )
    res_retry = run_start(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        authorization_file=resume_auth_path,
        execute=True,
        now_fn=lambda: t_reserved + timedelta(minutes=3),
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
        adapter_factory=adapter_factory,
        supervisor_spawner=lambda *a, **kw: (78602, "s"),
        discord_notifier=FakeDiscord(),
    )
    assert res_retry.ok is True
    assert res_retry.mode == "resume"
    assert len(launches) == 1
    assert grant_store.inspect_grant_state(resume_auth) == "consumed"


# ---------------------------------------------------------------------------
# 3. Must-Fix 1 Counterexamples:
#    - Boot attempt within 5s before OR at/after reservation -> MUST REFUSE!
#    - worker_pid belonging to CURRENT resume session -> MUST REFUSE!
#    - Active live resume downloading (prior state="failed") -> NOT stuck_reservation!
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "delta_seconds,should_refuse",
    [
        (-6, False),  # 6s before reservation -> prior run boot -> ALLOWED
        (-5, True),   # exactly 5s before reservation -> within 5s guard -> REFUSED
        (-4, True),   # 4s before reservation -> within 5s guard -> REFUSED
        (0, True),    # same timestamp as reservation -> REFUSED
        (2, True),    # 2s after reservation -> REFUSED
    ],
)
def test_r6_mf1_counterexample_resume_boot_attempt_time_window_guard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    delta_seconds: int,
    should_refuse: bool,
) -> None:
    """Counterexample: boot_attempt (no session_name) at >= reserved_at - 5s MUST REFUSE."""
    t_resume_auth = FIXED_NOW
    t_reserved = FIXED_NOW + timedelta(minutes=2)
    t_boot = t_reserved + timedelta(seconds=delta_seconds)
    suffix = f"tw{delta_seconds}".replace("-", "m")
    ctx = _seed_failed_first_boot_run(
        tmp_path,
        monkeypatch,
        suffix=suffix,
        first_grant_id=f"grant-r6tw1-{suffix}111111",
        resume_grant_id=f"grant-r6tw2-{suffix}222222",
        first_boot_ts=t_boot,
        resume_answered_at=t_resume_auth,
    )
    cfg: MonthlyDirectConfig = ctx["cfg"]
    rk: str = ctx["rk"]
    resume_auth = ctx["resume_auth"]
    grant_store = ConsumedGrantStore(cfg.resolved_consumed_grants_dir)
    grant_store.reserve_once(
        resume_auth,
        reserved_at_utc=t_reserved,
        reserving_pid=999977,
        reserving_pid_started_at="Mon Jan 03 02:17:00 2027",
        run_id=rk,
        session_id=f"r33-oof-{suffix}-resume",
    )

    res = run_release_reservation(
        cfg,
        grant_id=resume_auth.grant_id,
        run_key=rk,
        target="formal",
        execute=False,
        now_fn=lambda: t_reserved + timedelta(minutes=1),
        pid_alive_fn=lambda _p: False,
    )
    if should_refuse:
        assert res.ok is False
        assert res.eligible is False
        assert "boot_attempt_after_reservation" in res.errors
    else:
        assert res.ok is True
        assert res.eligible is True
        assert not res.errors


def test_r6_mf1_counterexample_resume_current_session_worker_pid_still_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If mstate.active_session_id == resume session_id and worker_pid != None, release MUST REFUSE."""
    t_first_boot = FIXED_NOW - timedelta(minutes=10)
    t_resume_auth = FIXED_NOW
    t_reserved = FIXED_NOW + timedelta(minutes=1)
    ctx = _seed_failed_first_boot_run(
        tmp_path,
        monkeypatch,
        suffix="curwpid",
        first_grant_id="grant-r6cwp1-1111111111",
        resume_grant_id="grant-r6cwp2-2222222222",
        first_boot_ts=t_first_boot,
        resume_answered_at=t_resume_auth,
    )
    cfg: MonthlyDirectConfig = ctx["cfg"]
    rk: str = ctx["rk"]
    rdir: Path = ctx["rdir"]
    resume_auth = ctx["resume_auth"]
    resume_sid = "r33-oof-curwpid-resume"

    grant_store = ConsumedGrantStore(cfg.resolved_consumed_grants_dir)
    grant_store.reserve_once(
        resume_auth,
        reserved_at_utc=t_reserved,
        reserving_pid=999976,
        reserving_pid_started_at="Mon Jan 03 02:16:00 2027",
        run_id=rk,
        session_id=resume_sid,
    )
    # Write worker_pid on the CURRENT resume session!
    prev_mstate = read_monthly_state(rdir)
    assert prev_mstate is not None
    write_monthly_state(
        rdir,
        {
            **prev_mstate,
            "phase": "starting",
            "active_session_id": resume_sid,
            "grant_id": resume_auth.grant_id,
            "worker_pid": 888811,
        },
        now_utc=t_reserved + timedelta(seconds=5),
    )

    res = run_release_reservation(
        cfg,
        grant_id=resume_auth.grant_id,
        run_key=rk,
        target="formal",
        execute=True,
        now_fn=lambda: t_reserved + timedelta(minutes=1),
        pid_alive_fn=lambda _p: False,
    )
    assert res.ok is False
    assert res.released is False
    assert "monthly_state_has_worker_pid" in res.errors


def test_r6_mf1_counterexample_active_resume_downloading_not_reported_as_stuck_reservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Active live resume downloading (prior mstate phase='failed' with grant1, live child reserving grant2) -> NOT stuck!"""
    t_first_boot = FIXED_NOW - timedelta(minutes=10)
    t_resume_auth = FIXED_NOW
    t_reserved = FIXED_NOW + timedelta(minutes=1)
    ctx = _seed_failed_first_boot_run(
        tmp_path,
        monkeypatch,
        suffix="activeres",
        first_grant_id="grant-r6act1-1111111111",
        resume_grant_id="grant-r6act2-2222222222",
        first_boot_ts=t_first_boot,
        resume_answered_at=t_resume_auth,
    )
    cfg: MonthlyDirectConfig = ctx["cfg"]
    cohort: str = ctx["cohort"]
    rk: str = ctx["rk"]
    resume_auth_path: Path = ctx["resume_auth_path"]
    resume_auth = ctx["resume_auth"]
    grants_dir = cfg.resolved_consumed_grants_dir

    child = _spawn_reserving_child(
        auth_path=resume_auth_path,
        auth_obj=resume_auth,
        grants_dir=grants_dir,
        rk=rk,
        session_id="r33-oof-activeres-resume",
        reserved_at_iso=t_reserved.isoformat(),
        ready_flag=tmp_path / "activeres_ready.flag",
    )
    try:
        st = get_status(cfg, run_key=rk, cohort_id=cohort, kind="oof", now_utc=t_reserved + timedelta(seconds=10))
        assert st["stage"] != "stuck_reservation"
        assert st["stuck_reservation"] is None
        assert st["release_reservation_dry_run_command"] is None
        assert st["release_reservation_execute_command"] is None
        assert not any("grant_stuck_reserved" in e for e in st["errors"])
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5.0)


# ---------------------------------------------------------------------------
# 4. Must-Fix 2: Locale & Timezone invariant `default_pid_start_time`
# ---------------------------------------------------------------------------


def test_r6_mf2_default_pid_start_time_locale_and_timezone_invariant(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`default_pid_start_time(os.getpid())` MUST return the EXACT same string across LC_ALL/TZ combos."""
    pid = os.getpid()
    combos = [
        ("C", "UTC"),
        ("zh_TW.UTF-8", "Asia/Taipei"),
        ("en_US.UTF-8", "America/Los_Angeles"),
        ("ja_JP.UTF-8", "Asia/Tokyo"),
        ("zh_TW.UTF-8", "UTC"),
    ]
    observed: dict[tuple[str, str], str] = {}
    for lc, tz in combos:
        monkeypatch.setenv("LC_ALL", lc)
        monkeypatch.setenv("LANG", lc)
        monkeypatch.setenv("TZ", tz)
        val = default_pid_start_time(pid)
        assert val is not None and val.strip() != "", f"Expected non-empty lstart for {(lc, tz)}"
        observed[(lc, tz)] = val

    unique_values = set(observed.values())
    assert len(unique_values) == 1, f"lstart varied across LC_ALL/TZ: {observed}"


def test_r6_mf2_live_reserving_process_cross_locale_tz_release_reservation_refuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Live reserving process started in one locale/TZ -> release-reservation --execute in another MUST REFUSE!"""
    env = _make_base_env(tmp_path, target_is_shadow=False, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-tzloc"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_tzloc",
        cohort_id=cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth_path = _write_auth_file(
        tmp_path / "auth_tzloc.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        target="formal",
        cohort_id=cohort,
        grant_id="grant-r6tzloc-5555555555",
    )
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    auth_obj = load_and_validate_authorization(
        auth_path,
        request=loaded.request,
        now_utc=FIXED_NOW,
        dispatch_doc=loaded.dispatch_doc,
        storage_created_at=loaded.request_storage_created_at,
    )
    grants_dir = cfg.resolved_consumed_grants_dir

    # Start reserving child under en_US.UTF-8 + America/Los_Angeles!
    child = _spawn_reserving_child(
        auth_path=auth_path,
        auth_obj=auth_obj,
        grants_dir=grants_dir,
        rk=rk,
        session_id="r33-oof-tzloc-5555555555",
        reserved_at_iso=FIXED_NOW.isoformat(),
        ready_flag=tmp_path / "tzloc_ready.flag",
        extra_env={"LC_ALL": "en_US.UTF-8", "LANG": "en_US.UTF-8", "TZ": "America/Los_Angeles"},
    )
    try:
        # Attempt release-reservation --execute under zh_TW.UTF-8 + UTC AND zh_TW.UTF-8 + Asia/Taipei -> MUST REFUSE!
        for lc, tz in (("zh_TW.UTF-8", "UTC"), ("zh_TW.UTF-8", "Asia/Taipei")):
            monkeypatch.setenv("LC_ALL", lc)
            monkeypatch.setenv("LANG", lc)
            monkeypatch.setenv("TZ", tz)
            refused = run_release_reservation(
                cfg,
                grant_id=auth_obj.grant_id,
                run_key=rk,
                target="formal",
                execute=True,
                now_fn=lambda: FIXED_NOW + timedelta(minutes=2),
            )
            assert refused.ok is False, f"Should refuse live child under {(lc, tz)}"
            assert refused.released is False
            assert "reserving_process_still_alive" in refused.errors

        # Kill child, then release-reservation --execute under zh_TW.UTF-8 + Asia/Taipei succeeds!
        os.kill(child.pid, signal.SIGKILL)
        child.wait(timeout=5.0)
        monkeypatch.setenv("LC_ALL", "zh_TW.UTF-8")
        monkeypatch.setenv("TZ", "Asia/Taipei")
        released = run_release_reservation(
            cfg,
            grant_id=auth_obj.grant_id,
            run_key=rk,
            target="formal",
            execute=True,
            now_fn=lambda: FIXED_NOW + timedelta(minutes=3),
        )
        assert released.ok is True
        assert released.released is True
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5.0)


# ---------------------------------------------------------------------------
# 5. SA Ruling #2: Partial reservation (1-3 of 4 files) -> fail-closed +
#    `status` says "這份不能解，要新的授權" and does NOT emit release-reservation --execute!
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "delete_kinds",
    [
        ("grant_tail10", "answer_fingerprint"),  # 2 of 4 remain (including grant_*.json)
        ("grant_id", "answer_fingerprint"),      # 2 of 4 remain (even grant_*.json missing!)
    ],
)
def test_r6_sa2_partial_reservation_refuses_release_and_status_gives_new_grant_guidance_without_exec_cmd(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    delete_kinds: tuple[str, str],
) -> None:
    """SA Ruling #2: 2 of 4 reservation files -> release refuses, status prints '這份不能解，要新的授權' with NO --execute cmd!"""
    suffix = "p1" if "grant_id" not in delete_kinds else "p2"
    env = _make_base_env(tmp_path, target_is_shadow=False, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = f"active8-oof-r33-2027-01-03-{suffix}"
    fx = build_oof_outbox_fixture(
        tmp_path / f"fx_{suffix}",
        cohort_id=cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth_path = _write_auth_file(
        tmp_path / f"auth_{suffix}.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        target="formal",
        cohort_id=cohort,
        grant_id=f"grant-r6part-{suffix}66666666",
    )
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    auth_obj = load_and_validate_authorization(
        auth_path,
        request=loaded.request,
        now_utc=FIXED_NOW,
        dispatch_doc=loaded.dispatch_doc,
        storage_created_at=loaded.request_storage_created_at,
    )
    grant_store = ConsumedGrantStore(cfg.resolved_consumed_grants_dir)
    grant_store.reserve_once(
        auth_obj,
        reserved_at_utc=FIXED_NOW,
        reserving_pid=999971,
        reserving_pid_started_at="Mon Jan 03 02:15:00 2027",
        run_id=rk,
        session_id=f"r33-oof-{suffix}-6666",
    )
    mpaths = grant_store._marker_paths(auth_obj)
    for dk in delete_kinds:
        mpaths[dk].unlink()

    # 1. `release-reservation` (both dry-run and --execute) MUST REFUSE (fail-closed)!
    rel = run_release_reservation(
        cfg,
        authorization_file=auth_path,
        execute=True,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=2),
        pid_alive_fn=lambda _p: False,
    )
    assert rel.ok is False
    assert rel.released is False
    assert "markers_incomplete" in rel.errors

    # 2. `status` MUST say "這份不能解，要新的授權" and MUST NOT emit a doomed `release-reservation --execute` command!
    st = get_status(
        cfg,
        run_key=rk,
        cohort_id=cohort,
        kind="oof",
        now_utc=FIXED_NOW + timedelta(minutes=2),
        pid_alive_fn=lambda _p: False,
    )
    assert st["ok"] is False
    assert st["stage"] == "stuck_reservation"
    assert st["status_zh"] == "這份不能解，要新的授權"
    assert st["stuck_reservation"] is not None
    assert st["stuck_reservation"]["detected"] is True
    assert st["stuck_reservation"]["all_four_reserved"] is False
    assert st["stuck_reservation"]["releasable"] is False
    assert st["stuck_reservation"]["present_marker_count"] == 2
    assert st["stuck_reservation"]["guidance_zh"] == "這份不能解，要新的授權"
    assert "這份不能解，要新的授權" in st["stuck_reservation"]["reason"]
    assert st["stuck_reservation"]["dry_run_command"] is None
    assert st["stuck_reservation"]["execute_command"] is None
    assert st["release_reservation_dry_run_command"] is None
    assert st["release_reservation_execute_command"] is None
    assert any("這份不能解，要新的授權" in e for e in st["errors"])

    # CLI `status` output must also show guidance and NEVER print a doomed `release-reservation --execute` cmd!
    rc = cli_main(
        [
            "status",
            "--repo-root",
            str(cfg.repo_root),
            "--runs-root",
            str(cfg.runs_root),
            "--secrets-config",
            str(cfg.secrets_config_path),
            "--boot-attempts-ledger",
            str(cfg.boot_attempts_ledger),
            "--run-key",
            rk,
        ]
    )
    assert rc == 1
    out = capsys.readouterr().out
    assert "這份不能解，要新的授權" in out
    assert "release-reservation" not in out
    assert "--execute" not in out


# ---------------------------------------------------------------------------
# 6. SA Ruling #3:
#    - Suggestion 2: `preflight` `errors` includes blocked model names in `models_not_equivalent`
#    - Suggestion 3: dead `release_audit_content_` check removed from `release.py`
# ---------------------------------------------------------------------------


def test_r6_sa3_preflight_models_not_equivalent_includes_exact_blocked_model_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SA Ruling #3 Suggestion 2: preflight `errors` lists exact blocked model names in `models_not_equivalent`."""
    env = _make_base_env(tmp_path, target_is_shadow=True, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "shadow-2027-01-sugg2"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_sugg2",
        cohort_id=cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _seed_oof_gcs_request(bucket, fx)

    # Modify shadow equivalence table: make one model Grade D and drop another model completely!
    eq_path = Path(cfg.equivalence_table_path)  # type: ignore[arg-type]
    eq_doc = json.loads(eq_path.read_text(encoding="utf-8"))
    key = f"{cfg.lock_sha256}|A100"
    entry = dict(eq_doc[key])
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    roster = sorted(loaded.models)
    assert len(roster) >= 2
    model_d = roster[0]
    model_missing = roster[1]
    entry[model_d] = "D"
    entry.pop(model_missing, None)
    eq_doc[key] = entry
    eq_path.write_text(json.dumps(eq_doc, sort_keys=True, indent=2), encoding="utf-8")

    pre = run_preflight(
        cfg,
        gcs_store=store,
        cohort_id=cohort,
        kind="oof",
        target="shadow",
        now_utc=FIXED_NOW,
        adc_checker=_ok_adc,
        colab_auth_checker=_ok_colab,
        verify_pkgs_checker=_ok_pkgs,
    )
    assert pre.ok is False
    blocked_dict = pre.cross_env_guard.get("blocked_models")
    assert isinstance(blocked_dict, dict)
    assert set(blocked_dict.keys()) == {model_d, model_missing}
    expected_suffix = f"models_not_equivalent:{','.join(sorted([model_d, model_missing]))}"
    matching_errs = [e for e in pre.errors if expected_suffix in e]
    assert matching_errs, f"Expected {expected_suffix!r} in preflight errors, got {pre.errors!r}"
    assert any(e.startswith("cross_env_full_fit_guard_blocked:") for e in matching_errs)


def test_r6_sa3_dead_release_audit_content_check_removed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """SA Ruling #3 Suggestion 3: dead `release_audit_content_` check is gone from release.py."""
    release_src = Path(md_release_mod.__file__).read_text(encoding="utf-8")
    assert "release_audit_content_" not in release_src

    # Behavioral check: a stray `release_audit_content_<csha>.json` does NOT block a valid first-time release.
    env = _make_base_env(tmp_path, target_is_shadow=False, monkeypatch=monkeypatch)
    cfg: MonthlyDirectConfig = env["config"]
    bucket: FakeGcsBucket = env["bucket"]
    store: FakeGcsStore = env["gcs_store"]
    cohort = "active8-oof-r33-2027-01-03-sugg3"
    fx = build_oof_outbox_fixture(
        tmp_path / "fx_sugg3",
        cohort_id=cohort,
        producer_sha=PRODUCER_SHA,
        runtime=RUNTIME_A100,
        window_ids=(0,),
    )
    _, req_sha, rk = _seed_oof_gcs_request(bucket, fx)
    auth_path = _write_auth_file(
        tmp_path / "auth_sugg3.json",
        request_sha256=req_sha,
        run_key=rk,
        kind="oof",
        target="formal",
        cohort_id=cohort,
        grant_id="grant-r6sugg3-7777777777",
    )
    loaded = load_and_verify_request(store, cohort_id=cohort, kind="oof")
    auth_obj = load_and_validate_authorization(
        auth_path,
        request=loaded.request,
        now_utc=FIXED_NOW,
        dispatch_doc=loaded.dispatch_doc,
        storage_created_at=loaded.request_storage_created_at,
    )
    grants_dir = cfg.resolved_consumed_grants_dir
    grant_store = ConsumedGrantStore(grants_dir)
    grant_store.reserve_once(
        auth_obj,
        reserved_at_utc=FIXED_NOW,
        reserving_pid=999972,
        reserving_pid_started_at="Mon Jan 03 02:15:00 2027",
        run_id=rk,
        session_id="r33-oof-sugg3-7777",
    )
    stray = grants_dir / f"release_audit_content_{auth_obj.content_sha256}.json"
    stray.write_text('{"stray": true}\n', encoding="utf-8")

    res = run_release_reservation(
        cfg,
        grant_id=auth_obj.grant_id,
        run_key=rk,
        target="formal",
        execute=False,
        now_fn=lambda: FIXED_NOW + timedelta(minutes=1),
        pid_alive_fn=lambda _p: False,
    )
    assert res.ok is True
    assert res.eligible is True
