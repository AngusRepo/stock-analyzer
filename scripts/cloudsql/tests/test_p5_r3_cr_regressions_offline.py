"""PR #981 r3 review: prod-path defects found by CR (offline; no network, no real CLI)."""

from __future__ import annotations

import datetime as dt
import hashlib
import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import p5_common as common  # noqa: E402
import p5_freeze_writes as fz  # noqa: E402
import p5_infra_prereqs_probe as infra  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402

QUIET = {k: (lambda: 0) for k in fz.REQUIRED_WRITER_PROBES}
VERSION = "wf-0123456789ab-1"


def _states() -> dict[str, str]:
    k = common.classify_freeze_targets(common.load_scheduler_jobs())
    states = {j: "ENABLED" for j in k["active_retention_jobs_10"] + k["write_schedulers"]}
    states.update({j: "PAUSED" for j in k["dormant_retention_jobs_8"]})
    return states


class _FakeQCtrl:
    queues = common.CLOUDFLARE_QUEUES_TO_PAUSE

    def __init__(self) -> None:
        self.paused = {q: False for q in self.queues}

    def pause_delivery(self, q: str) -> None:
        self.paused[q] = True

    def resume_delivery(self, q: str) -> None:
        self.paused[q] = False

    def read_delivery_status(self, q: str) -> dict[str, Any]:
        return {
            "queue_name": q,
            "delivery_paused": self.paused[q],
            "backlog_count": 0,
            "dlq_name": common.CLOUDFLARE_QUEUE_DLQ_MAP[q],
            "dlq_backlog_count": 0,
        }


def _freeze(states: dict[str, str], out: Path, **kw: Any) -> dict[str, Any]:
    return fz.run_freeze_writes(
        **{
            "target": "prod",
            "apply": True,
            "go": True,
            "list_scheduler_states_fn": lambda: dict(states),
            "pause_fn": lambda j: states.__setitem__(j, "PAUSED"),
            "writer_probes": QUIET,
            "queue_delivery_controller": _FakeQCtrl(),
            "write_activity_probe_fn": lambda: "wm:0",
            "quiet_write_window_sec": 0.0,
            "sleeper": lambda s: None,
            "out_path": out,
            **kw,
        }
    )


def _unfreeze(states: dict[str, str], receipt: dict[str, Any], **kw: Any) -> dict[str, Any]:
    return fz.run_unfreeze_writes(
        **{
            "freeze_receipt": receipt,
            "target": "prod",
            "apply": True,
            "go": True,
            "list_scheduler_states_fn": lambda: dict(states),
            "resume_fn": lambda j: states.__setitem__(j, "ENABLED"),
            "queue_delivery_controller": _FakeQCtrl(),
            "sleeper": lambda s: None,
            **kw,
        }
    )


def _service_body(top_version: str | None, flag_version: str) -> dict[str, Any]:
    """Shape of PR #988: Worker `GET /api/admin/trigger-health`, Controller `GET /model-status`."""
    flag = {
        "key": common.WRITE_FREEZE_KV_KEY,
        "active": True,
        "frozen": True,
        "raw_value": json.dumps({"frozen": True, "version": flag_version, "at": "2027-01-09T01:00:00Z"}),
        "raw_state": "json_frozen_true",
        "service_version": "12.3.0",
        "version": "12.3.0",
        "kv_error": None,
    }
    body: dict[str, Any] = {"write_freeze_active": True, "write_freeze": flag}
    return body if top_version is None else {"version": top_version, **body}


def _probe(body: dict[str, Any]) -> int:
    return fz.probe_http_inflight_endpoint(
        probe_name="svc",
        url="https://example.invalid/s",
        opener=lambda req, timeout=30: io.BytesIO(json.dumps(body).encode()),
        expected_freeze_version=VERSION,
    )


@pytest.mark.parametrize("top_version", [None, "12.3.0"], ids=["worker", "controller"])
def test_service_status_shape_of_pr988_is_accepted_and_its_flag_version_is_checked(top_version: str | None) -> None:
    assert _probe(_service_body(top_version, VERSION)) == 0
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="version"):
        _probe(_service_body(top_version, "wf-older-run-1"))
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="freeze"):
        _probe({**_service_body(top_version, VERSION), "write_freeze_active": False})


def test_each_service_gets_its_own_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STOCKVISION_ADMIN_API_TOKEN", "worker-test")
    monkeypatch.setenv("STOCKVISION_CONTROLLER_TOKEN", "controller-test")
    monkeypatch.setenv("STOCKVISION_GATEWAY_TOKEN", "gateway-test")
    seen: dict[str, dict[str, str]] = {}

    def opener(req: Any, timeout: int = 30) -> Any:
        seen[req.full_url] = dict(req.headers)
        return io.BytesIO(json.dumps(_service_body(None, VERSION)).encode())

    fz.build_prod_writer_probes(
        admin_status_url="https://w.invalid/",
        controller_status_url="https://c.invalid/",
        gateway_status_url="https://g.invalid/",
        opener=opener,
        expected_freeze_version=VERSION,
    )["admin_apis"]()
    assert seen["https://w.invalid/"]["Authorization"] == "Bearer worker-test"
    assert seen["https://c.invalid/"]["X-controller-token"] == "controller-test"
    assert "Authorization" not in seen["https://c.invalid/"]
    assert seen["https://g.invalid/"]["Authorization"] == "Bearer gateway-test"


@pytest.mark.parametrize("missing", ["worker", "controller", "gateway"])
def test_prod_freeze_refuses_when_one_service_url_is_missing_or_the_wait_is_short(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, missing: str
) -> None:
    for k in ("CLOUDFLARE_ACCOUNT_ID", "CLOUDFLARE_API_TOKEN"):
        monkeypatch.setenv(k, "x")
    for k in ("WORKER", "ADMIN", "CONTROLLER", "GATEWAY"):
        monkeypatch.delenv(f"STOCKVISION_{k}_FREEZE_STATUS_URL", raising=False)
    urls = {f"{s}_status_url": f"https://{s}.invalid" for s in ("worker", "controller", "gateway") if s != missing}
    kv: dict[str, str] = {}
    states = _states()
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="status URL missing"):
        _freeze(
            states,
            tmp_path / "a.json",
            writer_probes=None,
            **urls,
            kv_put=kv.__setitem__,
            kv_get=kv.get,
        )
    with pytest.raises(ValueError, match="120"):
        _freeze(states, tmp_path / "b.json", kv_put=kv.__setitem__, kv_get=kv.get, write_freeze_propagation_wait_sec=0)
    assert kv == {} and states == _states(), "nothing may change before the refusal"


def test_live_job_missing_from_the_manifest_stops_the_freeze(tmp_path: Path) -> None:
    states = {**_states(), "brand-new-writer": "ENABLED"}
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="brand-new-writer"):
        _freeze(states, tmp_path / "f.json")
    assert sum(s == "PAUSED" for s in states.values()) == len(common.DORMANT_RETENTION_JOBS_8)


def test_killed_freeze_receipt_restores_every_originally_enabled_job(tmp_path: Path) -> None:
    states, before = _states(), _states()
    n = 0

    def pause(j: str) -> None:
        nonlocal n
        n += 1
        if n == 20:
            raise KeyboardInterrupt
        states[j] = "PAUSED"

    with pytest.raises(KeyboardInterrupt):
        _freeze(states, tmp_path / "f.json", pause_fn=pause)
    receipt = json.loads((tmp_path / "f.json").read_text())
    assert receipt["status"] == "FREEZE_INCOMPLETE"
    _unfreeze(states, receipt)
    assert {j: s for j, s in states.items() if j not in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS} == {
        j: s for j, s in before.items() if j not in common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS
    }


def test_second_freeze_while_frozen_keeps_the_first_job_states(tmp_path: Path) -> None:
    """Rollback before the weekend unfreeze: its own freeze sees every job already paused."""
    states, kv = _states(), {}
    io_kw = {"kv_put": kv.__setitem__, "kv_get": kv.get}
    first = _freeze(states, tmp_path / "cutover.json", **io_kw)
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="already frozen"):
        _freeze(states, tmp_path / "x.json", **io_kw)
    second = _freeze(states, tmp_path / "rollback.freeze.json", active_freeze_receipt=first, **io_kw)
    assert second["original_job_states"] == first["original_job_states"]
    assert len(_unfreeze(states, second, **io_kw)["restored_verified_jobs"]) > 50

    # After a completed restore the old receipt no longer applies: a job its owner paused since stays paused.
    owner_paused = common.classify_freeze_targets(common.load_scheduler_jobs())["write_schedulers"][0]
    states[owner_paused] = "PAUSED"
    third = _freeze(states, tmp_path / "later.json", active_freeze_receipt=first, **io_kw)
    assert third["original_job_states"][owner_paused] == "PAUSED"


def test_unfreeze_clears_the_flag_and_waits_before_the_first_resume(tmp_path: Path) -> None:
    states, kv, events = _states(), {}, []
    receipt = _freeze(states, tmp_path / "f.json", kv_put=kv.__setitem__, kv_get=kv.get)

    def put(k: str, v: str) -> None:
        events.append(f"flag:{json.loads(v)['frozen']}")
        kv[k] = v

    def resume(j: str) -> None:
        events.append("resume")
        states[j] = "ENABLED"

    _unfreeze(states, receipt, kv_put=put, kv_get=kv.get, resume_fn=resume, sleeper=lambda s: events.append(f"wait:{s}"))
    assert events[:3] == ["flag:False", "wait:120.0", "resume"]


def test_external_receipt_needs_its_raw_file_with_the_same_sha(tmp_path: Path) -> None:
    now = common.utc_now_iso()
    rec = {
        "schema_version": verify_cutover.SCOPE_AUDIT_SCHEMA_VERSION,
        "git_sha": common.git_head_sha(),
        "started_at": now,
        "finished_at": now,
        "target": "formal",
        "raw_output_sha256": "sha256:" + "a" * 64,
        "db_routing_scope_missing": 0,
    }
    path = tmp_path / "scope_audit_receipt.json"

    def gate() -> bool:
        path.write_text(json.dumps(rec))
        ev = verify_cutover.load_evidence_from_raw_receipts(scope_audit_receipt_path=path)
        return verify_cutover.evaluate_cutover_gates(evidence=ev)["gates"]["db_routing_scope_missing"]["ok"]

    assert gate() is False, "hand-written digest, no raw file"
    raw = tmp_path / "scope_audit_raw.json"
    raw.write_text("{}")
    assert gate() is False, "digest of something else"
    rec["raw_output_sha256"] = "sha256:" + hashlib.sha256(raw.read_bytes()).hexdigest()
    assert gate() is True


def test_infra_probe_defaults_name_real_things() -> None:
    args = infra.build_arg_parser().parse_args([])
    assert args.controller_service == "ml-controller"
    assert infra.MAIN_WRANGLER_TOML.is_file() and infra.MONITORING_WRANGLER_TOML.is_file()


def test_infra_probe_refuses_a_formal_receipt_from_a_test_dsn(monkeypatch: pytest.MonkeyPatch, capsys: Any) -> None:
    monkeypatch.setenv("CLOUDSQL_TEST_PG_DSN", "host=/tmp/none dbname=sv_test_x")
    called: list[Any] = []
    monkeypatch.setattr(infra, "run_infra_prereqs_probe", lambda **k: called.append(k) or {"ok": True})
    assert infra.main(["--target", "formal"]) == 2
    assert infra.main(["--target", "formal", "--pg-dsn", "host=/tmp/none dbname=sv_test_x"]) == 2
    assert called == [] and "formal-proxy-port" in capsys.readouterr().err


def test_hyperdrive_binding_is_read_from_the_live_worker() -> None:
    def opener_for(bound: set[str]) -> Any:
        def opener(req: Any, timeout: int = 30) -> Any:
            script = req.full_url.split("/workers/scripts/")[1].split("/")[0]
            bindings = [{"type": "hyperdrive", "name": "HD", "id": "x"}] if script in bound else [{"type": "d1", "name": "DB"}]
            return io.BytesIO(json.dumps({"success": True, "result": {"bindings": bindings}}).encode())

        return opener

    kw = {"account_id": "a", "api_token": "t"}
    both = infra.probe_hyperdrive_bindings_ro(opener=opener_for({"stockvision-worker", _monitoring_name()}), **kw)
    assert both["main_worker_hyperdrive_bound"] and both["monitoring_worker_hyperdrive_bound"]
    one = infra.probe_hyperdrive_bindings_ro(opener=opener_for({"stockvision-worker"}), **kw)
    assert one["main_worker_hyperdrive_bound"] and not one["monitoring_worker_hyperdrive_bound"]


def _monitoring_name() -> str:
    import tomllib

    return str(tomllib.loads(infra.MONITORING_WRANGLER_TOML.read_text())["name"])


def test_changelog_migration_number_does_not_collide_with_pr978() -> None:
    names = [p.name for p in common.CHANGELOG_MIGRATION_PATH.parent.glob("*.sql")]
    assert common.CHANGELOG_MIGRATION_PATH.name.startswith("0005_")
    assert len({n[:4] for n in names}) == len(names)


def test_post_flip_audit_needs_the_rollback_time() -> None:
    import p5_pg_to_d1_backfill as backfill

    with pytest.raises(ValueError, match="rollback_completed_at_utc"):
        backfill.run_post_flip_full_table_audit(t0_utc="2027-01-09T02:00:00Z", pg_dsn="host=/tmp/none dbname=sv_test_x")


_ = (dt, rollback_mod)

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
