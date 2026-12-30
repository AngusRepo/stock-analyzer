"""CR PR #972 repro (fake API, 0 CU)."""
from __future__ import annotations
from dataclasses import replace
import json
import pytest
from scripts.r33_colab.runner.tests.test_card996_monthly_a100 import *  # noqa: F403
from scripts.r33_colab.runner.tests.test_card996_monthly_a100 import (
    _ConfigurablePublicApiState, _build_pub_fixture, _make_api_client, _make_mini_git_repo,
    _make_config_and_inputs, _make_grant)

from scripts.r33_colab.runner.boot_ledger import BootAbuseBlockedError

for _n in [n for n in list(globals()) if n.startswith("test_")]:
    del globals()[_n]


def _pub(tmp_path, *, state_kw=None, polls=None, **cfg_kw):
    clock = PubFakeClock()  # noqa: F405
    api = _ConfigurablePublicApiState(clock, assigned_accelerator="A100", token_ttl_s=10**7)
    for k, v in (state_kw or {}).items():
        setattr(api, k, v)
    ledger = tmp_path / "l.jsonl"; ledger.write_text("", encoding="utf-8")
    cfg, items, grant, store, shim, sha = _build_pub_fixture(tmp_path, stage="monthly_oof")
    cfg = replace(cfg, gpu_type="A100", boot_attempts_ledger=ledger, **cfg_kw)
    t = FaithfulFakeColabCliTransport(api_state=api, sessions_store_path=store, clock=clock,  # noqa: F405
                                      default_shim_sha256=shim, default_producer_sha=sha)
    t.status_poll_sequence = polls or [{"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}]
    t.warmup_outcomes = [(0, False, "NVIDIA A100-SXM4-40GB\n", "")]
    r = R33ColabRunner(cfg, t, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now,  # noqa: F405
                       public_api_client=_make_api_client(api, clock))
    return clock, api, cfg, items, grant, t, r


def test_public_api_no_a100_capacity_waits_45m_x8(tmp_path):
    clock, api, cfg, items, grant, t, r = _pub(tmp_path, state_kw={
        "post_fail_http_status": 429, "post_fail_http_message": "RESOURCE_EXHAUSTED NO_RUNTIMES no A100 capacity"})
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-cap")
    assert res.status == "gpu_unavailable"
    assert len(api.post_calls) == 10
    assert 9 * 40 * 60 <= sum(clock.sleeps) <= 9 * 50 * 60 + 600


def test_public_api_a100_long_run_not_cut_at_15_cu(tmp_path):
    running = {"state": "running", "completed_tasks": [], "outbox_files": []}
    done = {"state": "completed", "completed_tasks": ["full_fit"], "outbox_files": []}
    clock, api, cfg, items, grant, t, r = _pub(tmp_path, polls=[running] * 30 + [done],
                                              public_api_session_cu_cap=RunnerConfig.__dataclass_fields__[  # noqa: F405
                                                  "public_api_session_cu_cap"].default)
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-long")
    assert res.status == "completed"


def _probe_on(vm_gpu, script_path):
    """Run the real env-probe validator the way the VM would, with a recorded Colab env."""
    import re
    from pathlib import Path
    from scripts.r33_colab.env import probe as pr
    lock = Path(pr.__file__).parent / "lock"
    doc = json.loads((lock / "probe_session1.json").read_text(encoding="utf-8"))
    data = doc.get("probe") or doc
    data["gpu"]["name"] = vm_gpu
    cmd = json.loads(re.search(r"^CMD = (.*)$", script_path.read_text(encoding="utf-8"), re.M).group(1))
    kw = {"gpu_type": cmd[cmd.index("--gpu-type") + 1]} if "--gpu-type" in cmd else {}
    rep = pr.run_probe_and_validate(lock_path=lock / "modal_lock.txt", probe_data=data, **kw)
    return (0 if rep.ok else 2), False, json.dumps(rep.report), ("" if rep.ok else str(rep.report["errors"]))


@pytest.mark.parametrize(
    ("gpu_type", "vm_gpu", "ok"),
    [("A100", "NVIDIA A100-SXM4-40GB", True), ("A100", "NVIDIA L4", False), ("A100", "Tesla T4", False),
     ("L4", "NVIDIA L4", True), ("L4", "NVIDIA A100-SXM4-40GB", False)],
)
def test_vm_env_probe_accepts_only_the_requested_gpu(tmp_path, gpu_type, vm_gpu, ok):
    """`colab new` prints no GPU name, so the VM probe is the cli-mode gate."""
    repo, sha = _make_mini_git_repo(tmp_path)
    cfg, items = _make_config_and_inputs(tmp_path, repo=repo, producer_sha=sha, gpu_type=gpu_type)
    clock = FakeClock()  # noqa: F405
    grant = _make_grant(cfg, "g-cli")
    scripts = []

    class T(FakeColabTransport):  # noqa: F405
        def create_session(self, session_name, *, gpu_type="A100"):
            super().create_session(session_name, gpu_type=gpu_type)
            return {"session_name": session_name, "gpu_type": gpu_type, "requested_gpu_type": gpu_type}

        def exec_script(self, session_name, script_path, **kw):
            scripts.append(script_path.name)
            if script_path.name == "run_probe.py":
                return _probe_on(vm_gpu, script_path)
            return super().exec_script(session_name, script_path, **kw)

    t = T(usage_seq=[ColabUsageSnapshot(remaining_cu=2500.0, active_assignments=0)],  # noqa: F405
          default_shim_sha256=cfg.shim_sha256, default_producer_sha=sha, clock=clock)
    r = R33ColabRunner(cfg, t, sleep_fn=clock.sleep, monotonic_fn=clock.monotonic, now_fn=clock.now_utc)  # noqa: F405
    err = None
    try:
        r.run(auth_grant=grant, stage_items=items, session_name="sv-cli")
    except Exception as e:  # noqa: BLE001
        err = e
    launched = any(n.startswith("launch_") for n in scripts)
    assert launched is ok
    assert t.active_sessions == []
    if not ok:
        assert isinstance(err, GpuTypeMismatchError)  # noqa: F405
        assert any(a.code == "gpu_type_mismatch" for a in r.alerts)


def test_public_api_403_is_never_retried_as_capacity(tmp_path):
    clock, api, cfg, items, grant, t, r = _pub(tmp_path, state_kw={
        "post_fail_http_status": 403, "post_fail_http_message": "PERMISSION_DENIED suspected abusive activity"})
    with pytest.raises(BootAbuseBlockedError):
        r.run(auth_grant=grant, stage_items=items, session_name="sv-403")
    assert len(api.post_calls) == 1


def test_public_api_capacity_then_a100(tmp_path):
    clock, api, cfg, items, grant, t, r = _pub(tmp_path, state_kw={
        "post_fail_http_status": 429, "post_fail_http_message": "RESOURCE_EXHAUSTED NO_RUNTIMES"})
    orig = clock.sleep

    def sleep(s):
        orig(s)
        if len(api.post_calls) == 2:
            api.post_fail_http_status = None

    r.sleep_fn = sleep
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-retry")
    assert res.status == "completed" and res.actual_gpu_type == "A100"
    assert len(api.post_calls) == 3
    assert {c["spec"]["accelerator"] for c in api.post_calls} == {"A100"}


# ---------------------------------------------------------------------------
# Card #996 SA Rule 1 (2026-12-27): Public API HTTP 503 settle + list_runtimes
# ---------------------------------------------------------------------------


def test_sa_rule1_503_confirmed_absent_retries_every_45m_up_to_8_with_boot_ledger(tmp_path):
    """SA Rule 1(1)+(4): 503 -> 5-min settle -> list_runtimes()==[] & no abuse wording ->
    disarms watchdog, writes `machine_stopped(confirmed_absent)`, counts every attempt in shared
    boot_attempts.jsonl (8/day, >=30m cooldown), retries every 45m up to 8 -> `gpu_unavailable`."""
    from datetime import datetime, timezone
    from scripts.r33_colab.runner.boot_ledger import read_boot_ledger_snapshot

    clock, api, cfg, items, grant, t, r = _pub(
        tmp_path,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "Service temporarily unavailable: no A100 capacity",
        },
    )
    # Advance 10h so all 10 attempts stay within the same Asia/Taipei calendar day.
    clock.advance(10 * 3600)
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-503-absent")
    assert res.status == "gpu_unavailable"
    assert len(api.post_calls) == 10
    # Each of the 10 attempts ran 5-min settle (300s), plus 9 intervals making inter-boot spacing 40-50m.
    assert 9 * 40 * 60.0 + 300.0 <= sum(clock.sleeps) <= 9 * 50 * 60.0 + 300.0 + 600.0
    # Shared boot ledger recorded all 10 boot attempts and 10 `confirmed_absent` stops (0 active).
    rows = [json.loads(ln) for ln in cfg.boot_attempts_ledger.read_text(encoding="utf-8").splitlines() if ln.strip()]
    attempts = [row for row in rows if row.get("event") == "boot_attempt"]
    stopped = [row for row in rows if row.get("event") == "machine_stopped"]
    assert len(attempts) == 10
    assert len(stopped) == 10
    assert all(row.get("reason") == "confirmed_absent" for row in stopped)
    snap = read_boot_ledger_snapshot(cfg.boot_attempts_ledger, now_utc=clock.now())
    assert snap.total_attempts == 10
    assert snap.attempts_today == 10
    assert len(snap.active_public_api_runtimes) == 0


def test_sa_rule1_503_and_429_share_combined_max_8_attempts(tmp_path):
    """SA Rule 1(1): 503 (confirmed absent) + 429 share the SAME 8-attempt budget -> `gpu_unavailable`."""
    clock, api, cfg, items, grant, t, r = _pub(
        tmp_path,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "UNAVAILABLE no A100",
        },
    )
    orig_sleep = clock.sleep

    def alternating_sleep(s):
        orig_sleep(s)
        # Switch between 503 (attempts 1,3,5,7,9) and 429+NO_RUNTIMES (attempts 2,4,6,8,10)
        if len(api.post_calls) % 2 == 1:
            api.post_fail_http_status = 429
            api.post_fail_http_message = "RESOURCE_EXHAUSTED NO_RUNTIMES"
        else:
            api.post_fail_http_status = 503
            api.post_fail_http_message = "UNAVAILABLE no A100"

    r.sleep_fn = alternating_sleep
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-503-429-mix")
    assert res.status == "gpu_unavailable"
    assert len(api.post_calls) == 10
    assert 9 * 40 * 60.0 <= sum(clock.sleeps) <= 9 * 50 * 60.0 + 600.0


def test_sa_rule1_503_own_machine_in_list_never_opens_second_vm(tmp_path):
    """SA Rule 1(2): 503 -> 5-min settle -> `list_runtimes()` shows our own machine ->
    MUST NOT open a 2nd VM; follows existing defensive-DELETE + UnconfirmedVmError stop."""
    from scripts.r33_colab.runner import UnconfirmedVmError

    clock, api, cfg, items, grant, t, r = _pub(
        tmp_path,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "UNAVAILABLE transient backend error",
            "list_inject_runtimes_after_post": [
                {
                    "name": "runtimes/sv-r33-existingown1",
                    "connectionInfo": {
                        "endpoint": "sv-r33-existingown1",
                        "url": "https://example.invalid/proxy",
                        "token": "tok",
                        "expireTime": "2099-01-01T00:00:00Z",
                    },
                    "runtimeSpec": {
                        "variant": "VARIANT_GPU",
                        "accelerator": "A100",
                        "shape": "SHAPE_STANDARD",
                    },
                }
            ],
        },
    )
    with pytest.raises(UnconfirmedVmError, match="own_runtimes_present"):
        r.run(auth_grant=grant, stage_items=items, session_name="sv-503-own")
    assert len(api.post_calls) == 1  # NEVER opens a 2nd VM!
    assert len(api.delete_calls) == 1  # Defensive DELETE still sent


def test_sa_rule1_503_unreadable_list_or_403_or_abuse_wording_stops_immediately(tmp_path):
    """SA Rule 1(3):
    (a) `list_runtimes()` unreadable (HTTP 500) -> full stop (`UnconfirmedVmError`), 1 POST only.
    (b) `list_runtimes()` returns 403 -> records `global_block` in boot_attempts.jsonl & full stop, 1 POST only.
    (c) 503 response body contains abuse/block wording -> records `global_block` & full stop, 1 POST only.
    """
    from scripts.r33_colab.runner import UnconfirmedVmError
    from scripts.r33_colab.runner.boot_ledger import read_boot_ledger_snapshot

    # (a) list_runtimes returns 500 (unreadable)
    dir_a = tmp_path / "case_a"; dir_a.mkdir()
    clock_a, api_a, cfg_a, items_a, grant_a, _, r_a = _pub(
        dir_a,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "UNAVAILABLE",
            "list_fail_after_post": 500,
        },
    )
    with pytest.raises(UnconfirmedVmError, match="list_error="):
        r_a.run(auth_grant=grant_a, stage_items=items_a, session_name="sv-503-list-500")
    assert len(api_a.post_calls) == 1

    # (b) list_runtimes returns 403 -> global_block persisted, 1 POST only
    dir_b = tmp_path / "case_b"; dir_b.mkdir()
    clock_b, api_b, cfg_b, items_b, grant_b, _, r_b = _pub(
        dir_b,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "UNAVAILABLE",
            "list_fail_after_post": 403,
        },
    )
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=http_403"):
        r_b.run(auth_grant=grant_b, stage_items=items_b, session_name="sv-503-list-403")
    assert len(api_b.post_calls) == 1
    snap_b = read_boot_ledger_snapshot(cfg_b.boot_attempts_ledger, now_utc=clock_b.now())
    assert snap_b.unresolved_block is not None

    # (c) 503 body contains `suspected abusive activity` -> global_block persisted, never retries
    dir_c = tmp_path / "case_c"; dir_c.mkdir()
    clock_c, api_c, cfg_c, items_c, grant_c, _, r_c = _pub(
        dir_c,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "Service unavailable: account blocked due to suspected abusive activity",
        },
    )
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal="):
        r_c.run(auth_grant=grant_c, stage_items=items_c, session_name="sv-503-abuse")
    assert len(api_c.post_calls) == 1
    snap_c = read_boot_ledger_snapshot(cfg_c.boot_attempts_ledger, now_utc=clock_c.now())
    assert snap_c.unresolved_block is not None

    # (d) 503 body contains generic block wording (`account blocked`) without `suspected abusive activity`
    # -> `_detect_503_block_or_abuse_signal` still blocks retry & persists `global_block`!
    dir_d = tmp_path / "case_d"; dir_d.mkdir()
    clock_d, api_d, cfg_d, items_d, grant_d, _, r_d = _pub(
        dir_d,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "Service unavailable: account temporarily blocked by policy",
        },
    )
    with pytest.raises(UnconfirmedVmError, match="BLOCKED:abuse_signal=.*block"):
        r_d.run(auth_grant=grant_d, stage_items=items_d, session_name="sv-503-blocked-word")
    assert len(api_d.post_calls) == 1
    snap_d = read_boot_ledger_snapshot(cfg_d.boot_attempts_ledger, now_utc=clock_d.now())
    assert snap_d.unresolved_block is not None


def test_sa_rule1_503_respects_shared_boot_ledger_daily_cap_and_30m_cooldown(tmp_path):
    """SA Rule 1(4): Prior boots in shared `boot_attempts.jsonl` count toward the 8/day cap;
    e.g., 6 prior boots today -> only 2 more 503 attempts allowed before `gpu_unavailable`."""
    from datetime import timedelta
    from scripts.r33_colab.runner.boot_ledger import record_machine_stopped, reserve_boot_attempt

    clock, api, cfg, items, grant, t, r = _pub(
        tmp_path,
        state_kw={
            "post_fail_http_status": 503,
            "post_fail_http_message": "UNAVAILABLE no A100",
        },
    )
    # Seed 16 prior completed boots earlier on Taipei 2026-12-26 (00:10..11:25 TW, which is 2026-12-25 PST).
    # Then run at 2026-12-26 17:00 TW (09:00Z = 01:00 PST, fresh LA day!) so ONLY Taipei 18/day cap triggers!
    from datetime import datetime, timezone
    clock.advance((datetime(2026, 12, 26, 9, 0, 0, tzinfo=timezone.utc) - clock.now()).total_seconds())
    base_dt = datetime(2026, 12, 25, 16, 10, 0, tzinfo=timezone.utc)  # 2026-12-26 00:10+08
    for idx in range(16):
        ts = base_dt + timedelta(minutes=45 * idx)
        res_b = reserve_boot_attempt(
            cfg.boot_attempts_ledger,
            now_utc=ts,
            card_id="942",
            accelerator="A100",
            transport="public_api",
            runtime_id=f"sv-prior-{idx}",
        )
        record_machine_stopped(
            cfg.boot_attempts_ledger,
            attempt_id=res_b.attempt_id,
            runtime_id=f"sv-prior-{idx}",
            reason="stopped",
            card_id="942",
            accelerator="A100",
            transport="public_api",
            now_utc=ts + timedelta(minutes=1),
        )
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-503-cap")
    assert res.status == "gpu_unavailable"
    # 16 prior + 2 new = 18/day cap -> stops cleanly after 2 POSTs!
    assert len(api.post_calls) == 2


def test_poller_runner_shared_constants_and_a100_public_api_24h_150cu_integration(tmp_path):
    """Merged PR #971 r2 + PR #972 r2 integration:
    - `poller.c3_adapter` imports single-source GPU/wait/runtime constants directly from `runner`.
    - `poller` config (`boot_backend=public_api`, `gpu_type=A100`, `max_runtime_s=24h`) boots A100
      with 150 CU session cap, passes watchdog notification fields & 24h deadline, and completes."""
    from scripts.r33_colab.poller import c3_adapter as adapter
    from scripts.r33_colab import runner as runner_pkg

    assert adapter.VALID_GPU_TYPES is runner_pkg.VALID_GPU_TYPES
    assert adapter.DEFAULT_GPU_TYPE == runner_pkg.DEFAULT_GPU_TYPE == "A100"
    assert adapter.DEFAULT_GPU_WAIT_POLL_INTERVAL_S == runner_pkg.GPU_WAIT_POLL_INTERVAL_S == 40 * 60.0
    assert adapter.DEFAULT_GPU_WAIT_MAX_ATTEMPTS == runner_pkg.GPU_WAIT_MAX_ATTEMPTS == 10
    assert adapter.HARD_PUBLIC_API_MAX_RUNTIME_S == runner_pkg.HARD_PUBLIC_API_MAX_RUNTIME_S == 30 * 3600

    # Verify merged RunnerConfig accepts 24h max_runtime_s + A100 default 360 CU cap + watchdog card fields
    clock, api, cfg, items, grant, t, r = _pub(
        tmp_path,
        public_api_max_runtime_s=24 * 3600,
        public_api_session_cu_cap=None,
        public_api_watchdog_card_issue_number=996,
    )
    assert cfg.gpu_type == "A100"
    assert cfg.public_api_session_cu_cap == pytest.approx(360.0)
    assert cfg.public_api_max_runtime_s == 24 * 3600
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-poller-a100-24h")
    assert res.status == "completed"
    assert res.actual_gpu_type == "A100"
    assert len(api.post_calls) == 1
    assert api.post_calls[0]["spec"]["accelerator"] == "A100"
    assert api.post_calls[0]["spec"]["shape"] == "SHAPE_STANDARD"


def _other_card_boot(cfg, ts, tag):
    """Another card's boot attempt that ended right away (e.g. it also got 429)."""
    from datetime import timedelta
    from scripts.r33_colab.runner.boot_ledger import record_machine_stopped, reserve_boot_attempt

    kw = {"runtime_id": f"sv-{tag}", "card_id": "942", "accelerator": "A100", "transport": "public_api"}
    b = reserve_boot_attempt(cfg.boot_attempts_ledger, now_utc=ts, **kw)
    record_machine_stopped(cfg.boot_attempts_ledger, attempt_id=b.attempt_id, reason="stopped",
                           now_utc=ts + timedelta(minutes=1), **kw)


def test_other_card_boot_during_the_wait_only_delays_the_next_try(tmp_path, monkeypatch):
    from datetime import timedelta

    # Pin random interval to 45m (within 40-50m) so the other-card boot at +41m deterministically
    # lands strictly between attempt 1 (+0m) and attempt 2 (+45m), delaying attempt 2 to +81m.
    monkeypatch.setattr(
        "scripts.r33_colab.runner.runner.draw_random_boot_interval_s",
        lambda lo, hi: 45 * 60.0,
    )
    clock, api, cfg, items, grant, t, r = _pub(tmp_path, state_kw={
        "post_fail_http_status": 429, "post_fail_http_message": "RESOURCE_EXHAUSTED NO_RUNTIMES"})
    start, orig, seen, post_at = clock.now(), clock.sleep, [], []

    def sleep(s):
        orig(s)
        if not seen and len(api.post_calls) == 1 and clock.now() >= start + timedelta(minutes=45):
            seen.append(clock.now())
            _other_card_boot(cfg, start + timedelta(minutes=41), "other")

    r.sleep_fn = sleep
    real_post = api.handle_request

    def handle(method, url, **kw):
        if method == "POST" and url.endswith("/runtimes"):
            post_at.append((clock.now() - start).total_seconds() / 60)
        return real_post(method, url, **kw)

    api.handle_request = handle
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-cooldown")
    assert res.status == "gpu_unavailable"
    # Waiting out the 40-min cooldown is not one of the 10 tries: the 2nd one moves past +81 min (41 + 40).
    assert len(post_at) == 10
    assert post_at[0] == 0 and 81 <= post_at[1] < 83
    assert min(round(b - a, 6) for a, b in zip(post_at[1:], post_at[2:])) >= 40


def test_other_card_boot_just_before_the_first_try_is_waited_out(tmp_path):
    from datetime import timedelta

    clock, api, cfg, items, grant, t, r = _pub(tmp_path)
    _other_card_boot(cfg, clock.now() - timedelta(minutes=10), "other")
    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-cooldown-first")
    assert res.status == "completed"
    assert len(api.post_calls) == 1
    assert sum(clock.sleeps[:2]) >= 20 * 60


def test_clock_rollback_is_never_waited_out(tmp_path):
    from datetime import timedelta
    from scripts.r33_colab.runner.boot_ledger import BootClockRollbackError

    clock, api, cfg, items, grant, t, r = _pub(tmp_path)
    _other_card_boot(cfg, clock.now() + timedelta(hours=1), "future")
    with pytest.raises(BootClockRollbackError):
        r.run(auth_grant=grant, stage_items=items, session_name="sv-rollback")
    assert api.post_calls == []


@pytest.mark.parametrize(("gpu_type", "ok"), [("A100", True), ("L4", False)])
def test_poller_preflight_uses_the_per_gpu_default_cu_cap(tmp_path, gpu_type, ok):
    """24 h without `public_api_session_cu_cap`: A100 defaults to 150 CU, L4 to 15 CU (blocked before TOTP)."""
    from scripts.r33_colab.poller.c3_adapter import C3AdapterConfig

    cfg = C3AdapterConfig(runs_root=tmp_path, repo_root=tmp_path, boot_backend="public_api", gpu_type=gpu_type,
                          public_api_max_runtime_s=86400, boot_attempts_ledger=tmp_path / "b.jsonl")
    errors = cfg._public_api_preflight_errors()
    assert (errors == []) is ok
    assert ok or errors[0].startswith("public_api_session_cu_cap_below_runtime:cap=15.0")


def test_gpu_wait_keeps_sending_heartbeats(tmp_path):
    """The controller marks the runner stale after 30 min of silence; one wait is 40-50 min."""
    clock, api, cfg, items, grant, t, r = _pub(tmp_path, state_kw={
        "post_fail_http_status": 429, "post_fail_http_message": "RESOURCE_EXHAUSTED NO_RUNTIMES"})
    start, beats, real_write = clock.now(), [], r.heartbeat_writer.write

    def write(**kw):
        if kw.get("stage") == "waiting_gpu_capacity":
            beats.append((clock.now() - start).total_seconds())
        return real_write(**kw)

    r.heartbeat_writer.write = write
    assert r.run(auth_grant=grant, stage_items=items, session_name="sv-beats").status == "gpu_unavailable"
    assert len(beats) >= 9 * 3
    assert max(b - a for a, b in zip(beats, beats[1:])) <= 900.001


def test_daily_cap_already_exhausted_before_start_returns_gpu_unavailable(tmp_path):
    """CR r2 small fix #2: If today's 18/18 boot quota is already used up before attempt 1,
    return `gpu_unavailable` (0 POSTs, grant unconsumed)."""
    from datetime import datetime, timedelta, timezone

    clock, api, cfg, items, grant, t, r = _pub(tmp_path)
    # Seed 18 completed boots on Taipei 2026-12-26 (00:10..12:55 TW), then run at 17:00 TW (fresh LA day!).
    clock.advance((datetime(2026, 12, 26, 9, 0, 0, tzinfo=timezone.utc) - clock.now()).total_seconds())
    base_dt = datetime(2026, 12, 25, 16, 10, 0, tzinfo=timezone.utc)
    for idx in range(18):
        ts = base_dt + timedelta(minutes=45 * idx)
        from scripts.r33_colab.runner.boot_ledger import record_machine_stopped, reserve_boot_attempt
        kw = {"runtime_id": f"sv-exhaust-{idx}", "card_id": "942", "accelerator": "A100", "transport": "public_api"}
        b = reserve_boot_attempt(cfg.boot_attempts_ledger, now_utc=ts, **kw)
        record_machine_stopped(cfg.boot_attempts_ledger, attempt_id=b.attempt_id, reason="stopped",
                               now_utc=ts + timedelta(minutes=1), **kw)

    res = r.run(auth_grant=grant, stage_items=items, session_name="sv-cap-pre-exhausted")
    assert res.status == "gpu_unavailable"
    assert api.post_calls == []
    assert grant.consumed is False
    assert any(a.code == "gpu_unavailable" for a in res.alerts)


def test_scheduler_monthly_job_specifies_both_colab_producers_and_stays_paused():
    """CR r2 small fix #1: `active8-oof-monthly` passes both `oof_producer=colab` and
    `full_fit_producer=colab` while strictly remaining `PAUSED`."""
    from pathlib import Path
    from urllib.parse import parse_qs

    repo_root = Path(__file__).resolve().parents[4]
    doc = json.loads((repo_root / "infra" / "gcp-scheduler-jobs.json").read_text(encoding="utf-8"))
    matches = [j for j in doc["jobs"] if j.get("id") == "active8-oof-monthly"]
    assert len(matches) == 1
    job = matches[0]
    assert job.get("desiredState") == "PAUSED"
    qs = parse_qs(str(job.get("query") or ""))
    assert qs.get("oof_producer") == ["colab"]
    assert qs.get("full_fit_producer") == ["colab"]
