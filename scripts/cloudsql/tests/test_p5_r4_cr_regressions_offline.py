"""CR r4 regressions for PR #981 (Card #958): a gate must refuse what it could not see."""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).resolve().parent
for _p in (HERE, HERE.parent):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import p5_common as common
import p5_freeze_writes as fz
import p5_verify_cutover as verify_cutover
import p5_wrap_receipt as wrap_receipt
import pg_native_routing_switch as switch_mod
import test_p5_r3_cr_regressions_offline as r3
import test_p5_r4_cr_d_and_sa_offline as r4

RECEIPTS = ("export_import", "scope_audit", "registry", "w5_parity", "rollback_drill", "prior_day", "w5_prev_day", "premarket_latency",
            "strict_precheck", "infra_prereqs")


def _gates(rdir: Path) -> dict[str, Any]:
    ev = verify_cutover.load_evidence_from_raw_receipts(
        **{f"{n}_receipt_path": rdir / f"{n}_receipt.json" for n in RECEIPTS}
    )
    return verify_cutover.evaluate_cutover_gates(evidence=ev, require_raw_receipts=True)


@pytest.fixture()
def rdir(tmp_path: Path) -> Path:
    out = tmp_path / "receipts"
    out.mkdir()
    r4._build_all_valid_receipts(out)
    assert _gates(out)["verdict"] == "GO"
    return out


def _edit(path: Path, **kw: Any) -> None:
    doc = {**json.loads(path.read_text(encoding="utf-8")), **kw}
    path.write_text(json.dumps({k: v for k, v in doc.items() if v is not None}), encoding="utf-8")


@pytest.mark.parametrize(
    "patch",
    [
        {"cutover_verdict": "NO_GO"},
        {"cutover_verdict": None},
        {"domain_verdicts": None},
        {"domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER if d != "paper"}},
        {"domain_verdicts": {d: "NO_GO" if d == "ops" else "GO" for d in common.CUTOVER_DOMAIN_ORDER}},
        {"target": "trial", "database_name": "sv_trial_20270102"},
    ],
)
def test_w5_gate_needs_a_go_verdict_for_all_six_domains(rdir: Path, patch: dict[str, Any]) -> None:
    _edit(rdir / "w5_parity_receipt.json", **patch)
    assert _gates(rdir)["failing_gates"] == ["w5_e2e_parity_3day"]


@pytest.mark.parametrize(
    "patch",
    [
        {"d1_batch_latency_source": "assumed"},
        {"d1_batch_latency_source": None},
        {"extrapolated_from_rows": 1},
        {"extrapolated_from_rows": None},
        {"mutated_rows": None},
    ],
)
def test_drill_gate_refuses_an_assumed_latency_or_a_day_smaller_than_the_drill(rdir: Path, patch: dict[str, Any]) -> None:
    _edit(rdir / "rollback_drill_receipt.json", **patch)
    assert _gates(rdir)["failing_gates"] == ["rollback_drill_receipt"]


@pytest.mark.parametrize(
    ("path", "sensitive"),
    [
        ("worker/src/generated/pgSqlRegistry.ts", True),
        ("worker/src/types.ts", True),
        ("worker/package-lock.json", True),
        ("scripts/cloudsql/w5_e2e_flow_parity.py", True),
        ("scripts/cloudsql/build_pg_sql_registry.py", True),
        ("Dockerfile.execution-gateway", True),
        ("worker/src/lib/foo.test.ts", False),
        ("scripts/cloudsql/tests/test_x.py", False),
        ("scripts/cloudsql/P5_CUTOVER_ROLLBACK_RUNBOOK.md", False),
        ("frontend/src/App.tsx", False),
    ],
)
def test_receipt_sensitive_paths(path: str, sensitive: bool) -> None:
    assert verify_cutover.is_receipt_sensitive_path(path) is sensitive


def test_wrapper_and_gate_refuse_a_receipt_that_contradicts_its_raw_output(tmp_path: Path, rdir: Path) -> None:
    raw = tmp_path / "scope.json"
    raw.write_text(json.dumps({"git_sha": common.git_head_sha(), "db_routing_scope_missing": 7}), encoding="utf-8")
    now = common.utc_now_iso()
    kw: dict[str, Any] = {"kind": "scope_audit_receipt", "raw_file": raw, "started_at": now, "finished_at": now, "target": "formal", "out_dir": tmp_path / "o"}
    with pytest.raises(ValueError, match="raw_conflict:db_routing_scope_missing"):
        wrap_receipt.wrap_external_receipt(**kw, extra_fields={"db_routing_scope_missing": 0})
    with pytest.raises(ValueError, match="raw_conflict:git_sha"):
        wrap_receipt.wrap_external_receipt(**kw, git_sha="1" * 40)
    raw.write_text('{"db_routing_scope_missing": 0}', encoding="utf-8")
    with pytest.raises(ValueError, match="--git-sha is required"):
        wrap_receipt.wrap_external_receipt(**kw)

    # Same check in the gate, for a receipt edited after wrapping.
    import hashlib

    body = json.dumps({"db_routing_scope_missing": 7}).encode()
    (rdir / "scope_audit_raw.json").write_bytes(body)
    _edit(rdir / "scope_audit_receipt.json", raw_output_sha256=hashlib.sha256(body).hexdigest())
    assert _gates(rdir)["failing_gates"] == ["db_routing_scope_missing"]


def test_freeze_probe_refuses_a_service_whose_kv_read_fails() -> None:
    body = r3._service_body(None, r3.VERSION)
    assert r3._probe(body) == 0
    body["write_freeze"]["kv_error"] = "kv_read_slow"
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="kv_error"):
        r3._probe(body)


def _switch(kv: dict[str, str], monkeypatch: pytest.MonkeyPatch, **kw: Any) -> dict[str, Any]:
    monkeypatch.setattr(switch_mod, "assert_verify_receipt_is_go", lambda *a, **k: None)
    return switch_mod.run_switch_routing(
        domains=common.CUTOVER_DOMAIN_ORDER, mode="pg_only", target="prod", apply=True, go=True,
        kv_get=kv.get, kv_put=kv.__setitem__, set_strict=True, require_strict_true=True,
        **{"sleeper": lambda _s: None, "worker_pg_ready_fn": lambda: None, "r4_d1_receipt_sha256": "0" * 64, **kw},
    )


def _d1_only_kv() -> dict[str, str]:
    return {common.ROUTING_KEY_PREFIX + d: '{"mode":"d1_only"}' for d in common.CUTOVER_DOMAIN_ORDER}


def test_prod_switch_rechecks_the_freeze_before_every_domain(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    kv = _d1_only_kv()
    before = dict(kv)
    with pytest.raises(switch_mod.CutoverGateNotGoError):
        _switch(kv, monkeypatch)
    assert kv == before

    calls: list[int] = []
    assert _switch(kv, monkeypatch, freeze_check_fn=lambda: calls.append(1) or 0)["status"] == "SWITCHED_OK"
    assert len(calls) == 1 + len(common.CUTOVER_DOMAIN_ORDER)  # strict flip + six domains

    # The third domain's check sees a KV error: two domains stay switched, nothing after it is written.
    kv = _d1_only_kv()
    seen: list[int] = []

    def check() -> int:
        seen.append(1)
        if len(seen) == 4:
            raise fz.WriteFreezeProbeUnknownError("svc_write_freeze_kv_error")
        return 0

    out = tmp_path / "switch.json"
    with pytest.raises(switch_mod.RoutingReadbackError, match="SWITCH_INCOMPLETE"):
        _switch(kv, monkeypatch, freeze_check_fn=check, out_path=out)
    switched = [d for d in common.CUTOVER_DOMAIN_ORDER if "pg_only" in kv[common.ROUTING_KEY_PREFIX + d]]
    assert switched == list(common.CUTOVER_DOMAIN_ORDER[:2])
    receipt = json.loads(out.read_text(encoding="utf-8"))
    assert receipt["status"] == "SWITCH_INCOMPLETE" and "kv_error" in receipt["error"]

    # An unfrozen or busy service stops it before the first write.
    kv = _d1_only_kv()
    with pytest.raises(RuntimeError, match="write_freeze_recheck_active"):
        _switch(kv, monkeypatch, freeze_check_fn=lambda: 1)
    assert kv == _d1_only_kv()


@pytest.mark.parametrize(
    "text",
    [
        'relation "paper.nope" does not exist\nLINE 1: SELECT leak_me FROM paper.nope WHERE cash = 1\n                 ^',
        'invalid input syntax for type double precision: "leak_me"',
        'invalid input value for enum side: "leak_me"',
        'date/time field value out of range: "leak_me"',
        'value "leak_me" is out of range for type integer',
    ],
)
def test_pg_errors_do_not_carry_sql_or_values(text: str) -> None:
    assert "leak_me" not in common.sanitize_text(text)


@pytest.mark.parametrize(
    ("kv", "withheld"),
    [
        ({common.ROUTING_KEY_PREFIX + d: '{"mode":"pg_only"}' for d in common.CUTOVER_DOMAIN_ORDER}, True),
        ({common.ROUTING_KEY_PREFIX + "market": '{"mode":"pg_only"}'}, True),
        ({common.ROUTING_KEY_PREFIX + "market": "garbage"}, True),
        (None, True),  # routing unknown in prod
        ({common.ROUTING_KEY_PREFIX + d: '{"mode":"d1_only"}' for d in common.CUTOVER_DOMAIN_ORDER}, False),
        ({}, False),
    ],
)
def test_four_d1_cleanup_jobs_stay_paused_after_cutover(tmp_path: Path, kv: dict[str, str] | None, withheld: bool) -> None:
    four = {"weekly-cleanup", "audit-json-retention", "retention-hot-window-drain-market-broker-rank",
            "retention-hot-window-drain-market-theme"}
    assert common.DO_NOT_RESTORE_AFTER_CUTOVER_JOBS == four
    before = {**{j: "ENABLED" for j in four}, "evening-chain": "ENABLED", "pg-mirror-catchup": "PAUSED"}
    states = {j: "PAUSED" for j in before}
    rec = fz.run_unfreeze_writes(
        freeze_receipt={"schema_version": fz.SCHEMA_VERSION, "status": "FROZEN_OK", "original_job_states": before,
                        "paused_write_schedulers": sorted(four | {"evening-chain"}),
                        "queue_delivery": {"dlq_counts_before": dict.fromkeys(common.CLOUDFLARE_QUEUE_DLQ_MAP.values(), 0)}},
        target="prod", apply=True, go=True,
        kv_get=None if kv is None else kv.get, kv_put=None if kv is None else kv.__setitem__,
        resume_fn=lambda j: states.__setitem__(j, "ENABLED"), list_scheduler_states_fn=lambda: dict(states),
        queue_delivery_controller=r4._FakeQCtrl(),
        verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
        sleeper=lambda _s: None, now_utc=common.parse_utc_iso("2027-01-10T04:00:00Z"), out_path=tmp_path / "u.json",
    )
    assert rec["status"] == "UNFROZEN_OK"
    assert rec["originally_enabled_not_restored"] == (sorted(four) if withheld else [])
    assert {j for j, s in states.items() if s == "ENABLED"} == {"evening-chain"} | (set() if withheld else four)


def test_prod_switch_needs_both_workers_strict_and_hyperdrive_before_each_domain(monkeypatch: pytest.MonkeyPatch) -> None:
    kv = _d1_only_kv()
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="Workers"):
        _switch(kv, monkeypatch, freeze_check_fn=lambda: 0, worker_pg_ready_fn=None)
    assert kv == _d1_only_kv()
    seen: list[int] = []

    def ready() -> None:
        seen.append(1)
        if len(seen) == 3:
            raise fz.WriteFreezeProbeUnknownError("monitoring_worker_pg_ready_not_true:hyperdrive_bound")

    with pytest.raises(switch_mod.RoutingReadbackError, match="SWITCH_INCOMPLETE"):
        _switch(kv, monkeypatch, freeze_check_fn=lambda: 0, worker_pg_ready_fn=ready)
    assert [d for d in common.CUTOVER_DOMAIN_ORDER if "pg_only" in kv[common.ROUTING_KEY_PREFIX + d]] == ["core"]


@pytest.mark.parametrize("worker", ["main", "mon"])
@pytest.mark.parametrize(
    "state",
    [None, {}, {"strict": True}, {"hyperdrive_bound": True}, {"strict": False, "hyperdrive_bound": True},
     {"strict": True, "hyperdrive_bound": False}, {"strict": "true", "hyperdrive_bound": True}],
)
def test_worker_pg_ready_check_treats_a_missing_field_as_stop(worker: str, state: dict[str, Any] | None) -> None:
    import io

    good = {"pg_routing": {"strict": True, "hyperdrive_bound": True}}
    bodies: dict[str, Any] = {"main": good, "mon": good}
    check = fz.build_prod_worker_pg_ready_check(
        worker_health_url="https://main.invalid/s", monitoring_status_url="https://mon.invalid/s",
        opener=lambda req, timeout=30: io.BytesIO(json.dumps(bodies[req.host.split(".")[0]]).encode()),
    )
    check()
    bodies[worker] = {} if state is None else {"pg_routing": state}
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="pg_ready_not_true"):
        check()


@pytest.mark.parametrize("mode", ["pg_only", "d1_only"])
def test_prod_waits_120s_after_the_flip_in_both_directions(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    kv, slept = _d1_only_kv(), []
    if mode == "pg_only":
        rec = _switch(kv, monkeypatch, freeze_check_fn=lambda: 0, sleeper=slept.append)
    else:
        rec = switch_mod.run_switch_routing(
            domains=("core",), mode="d1_only", target="prod", apply=True, go=True, kv_get=kv.get, kv_put=kv.__setitem__,
            require_verify_go=False, sleeper=slept.append,
        )
    assert rec["post_switch_ttl_waited_sec"] >= 120 and slept[-1] >= 120


def test_a_sensitive_file_that_is_moved_away_is_still_listed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import subprocess

    def git(*args: str) -> str:
        cmd = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args]
        return subprocess.run(cmd, cwd=tmp_path, check=True, capture_output=True, text=True).stdout.strip()

    git("init", "-q")
    src = tmp_path / "worker" / "src" / "writer.ts"
    src.parent.mkdir(parents=True)
    src.write_text("export const x = 1\n" * 20, encoding="utf-8")
    git("add", "-A")
    git("commit", "-qm", "a")
    base = git("rev-parse", "HEAD")
    (tmp_path / "docs").mkdir()
    git("mv", "worker/src/writer.ts", "docs/writer.ts")
    git("commit", "-qm", "b")
    monkeypatch.setattr(common, "REPO_ROOT", tmp_path)
    ok, changed, _ = verify_cutover.check_receipt_git_sha_freshness(base, git("rev-parse", "HEAD"))
    assert not ok and changed == ["worker/src/writer.ts"]


def test_rollback_hands_its_freeze_check_to_the_switch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import p5_pg_to_d1_backfill as backfill
    import p5_rollback_to_d1 as rollback_mod

    states = r4._states()
    probes = {**r4.QUIET, "admin_apis": lambda: 0}
    seen: dict[str, Any] = {}
    kv: dict[str, str] = {}

    class Stop(Exception):
        pass

    def capture(**kw: Any) -> None:
        seen.update(kw)
        raise Stop

    monkeypatch.setattr(
        backfill, "run_pg_to_d1_backfill",
        lambda **kw: {"reconciliation_diff_count": 0, "changelog_mode": True, "totals": {}},
    )
    monkeypatch.setattr(rollback_mod.switch_mod, "run_switch_routing", capture)
    with pytest.raises(Stop):
        rollback_mod.run_rollback_to_d1(
            domains=("core",), t0_utc="2027-01-09T02:00:00Z", target="prod", apply=True, go=True,
            pg_dsn="host=127.0.0.1 dbname=sv_test_dummy", pg_readable_check_fn=lambda: True, d1_backend=backfill.SqliteD1BatchWriter(tmp_path),
            kv_get=kv.get, kv_put=kv.__setitem__, list_scheduler_states_fn=lambda: dict(states),
            pause_fn=lambda j: states.__setitem__(j, "PAUSED"), writer_probes=probes,
            queue_delivery_controller=r4._FakeQCtrl(), write_activity_probe_fn=lambda: "wm:0", quiet_write_window_sec=0.0,
            pg_retention_readback_fn=lambda: True, kv_fallback_check_fn=lambda: None, sleeper=lambda _s: None, out_path=tmp_path / "rb.json",
        )
    assert seen["mode"] == "d1_only" and seen["freeze_check_fn"] is probes["admin_apis"]


def test_a_withheld_job_found_running_fails_the_restore() -> None:
    with pytest.raises(fz.UnfreezeError, match="must_stay_paused:weekly-cleanup"):
        fz.run_unfreeze_writes(
            freeze_receipt={"schema_version": fz.SCHEMA_VERSION, "status": "FROZEN_OK",
                            "original_job_states": {"weekly-cleanup": "ENABLED"}, "paused_write_schedulers": ["weekly-cleanup"]},
            target="prod", apply=True, go=True, resume_fn=lambda _j: None,
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            list_scheduler_states_fn=lambda: {"weekly-cleanup": "ENABLED"}, sleeper=lambda _s: None,
        )


def test_prod_cutover_command_refuses_without_a_frozen_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    kv = _d1_only_kv()
    monkeypatch.setattr(switch_mod, "_build_kv_get_put", lambda *_a: (kv.get, kv.__setitem__))
    monkeypatch.setattr(switch_mod, "assert_verify_receipt_is_go", lambda *a, **k: None)
    argv = ["cutover", "--target", "prod", "--apply", "--go", "--domains", "core", "--mode", "pg_only"]
    assert switch_mod.main(argv) == 2 and "FROZEN_OK" in capsys.readouterr().err
    frz = tmp_path / "f.json"
    frz.write_text(json.dumps({"status": "FROZEN_OK", "write_freeze_version": "wf-1"}), encoding="utf-8")
    for k in ("WORKER_FREEZE", "ADMIN_FREEZE", "CONTROLLER_FREEZE", "GATEWAY_FREEZE", "MONITORING"):
        monkeypatch.delenv(f"STOCKVISION_{k}_STATUS_URL", raising=False)
    before = dict(kv)
    # Without KV strict the prod switch stops, even when the flag is left out.
    assert switch_mod.main([*argv, "--freeze-receipt", str(frz)]) == 2
    assert "strict readback" in capsys.readouterr().err and kv == before
    kv[common.ROUTING_STRICT_KEY] = "true"
    # A valid receipt gets as far as the endpoints, and an unset URL stops it there.
    assert switch_mod.main([*argv, "--freeze-receipt", str(frz)]) == 2
    assert "SWITCH_INCOMPLETE" in capsys.readouterr().err and kv == {**before, common.ROUTING_STRICT_KEY: "true"}

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
