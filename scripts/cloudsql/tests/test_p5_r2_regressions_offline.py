"""PR #981 r2 review: defects the first two rounds left behind (offline half)."""

from __future__ import annotations

import datetime as dt
import io
import json
import sys
from pathlib import Path
from typing import Any

import pytest

SCRIPT_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

import load_pg_domain as pg_loader  # noqa: E402
import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as freeze_writes  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import pg_native_routing_switch as switch_mod  # noqa: E402
import schema_logical  # noqa: E402

DENY = [{"startDate": "2027-01-02", "endDate": "2027-01-11"}]
QUIET = {k: (lambda: 0) for k in freeze_writes.REQUIRED_WRITER_PROBES}


class _Resp:
    def __init__(self, obj: Any) -> None:
        self._b = io.BytesIO(json.dumps(obj).encode())

    def read(self, n: int = -1) -> bytes:
        return self._b.read(n)

    def __enter__(self) -> "_Resp":
        return self

    def __exit__(self, *a: Any) -> None:
        return None


def _job_states() -> dict[str, str]:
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
    return freeze_writes.run_freeze_writes(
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
            "sleeper": lambda _s: None,
            "out_path": out,
            **kw,
        }
    )


def _unfreeze(states: dict[str, str], receipt: dict[str, Any], **kw: Any) -> dict[str, Any]:
    return freeze_writes.run_unfreeze_writes(
        freeze_receipt=receipt,
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
        queue_delivery_controller=_FakeQCtrl(),
        **kw,
    )


# --- import ------------------------------------------------------------------------------------


@pytest.mark.parametrize("is_trial", [True, False])
def test_prod_import_reaches_the_formal_loader(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, is_trial: bool) -> None:
    """The real loader must accept the target; it stops before reading the export."""
    monkeypatch.setenv("STOCKVISION_FORMAL_PG_ADMIN_PASSWORD", "dummy pass'word")
    for key in pg_loader.FORMAL_FORBIDDEN_ENV:
        monkeypatch.delenv(key, raising=False)
    seen: list[dict[str, Any]] = []
    real_load = pg_loader.load_domain_to_pg

    def _spy(**kw: Any) -> Any:
        seen.append(kw["connect_kwargs"])
        return real_load(**kw)

    def _stop(_dir: Path) -> Any:  # first step after the loader accepted its target
        raise ConnectionError("target accepted")

    monkeypatch.setattr(pg_loader, "load_domain_to_pg", _spy)
    monkeypatch.setattr(pg_loader, "_load_export_manifest", _stop)
    captured = tmp_path / "schema"
    captured.mkdir()
    for dom in ("core", "ops", "paper"):
        logical = schema_logical.extract_logical_from_repo(dom)
        logical["source"] = "prod"
        (captured / f"{dom}.json").write_text(json.dumps(logical), encoding="utf-8")

    def _export(**kw: Any) -> dict[str, Any]:
        kw["out_dir"].mkdir(parents=True, exist_ok=True)
        return {"table_count": 1, "total_rows": 1}

    freeze = {
        "status": "FROZEN_OK",
        "target": "prod",
        "mode": "apply",
        "domains": list(common.CUTOVER_DOMAIN_ORDER),
        "t0_utc": common.utc_now_iso(),
    }
    args: dict[str, Any] = {
        "domains": ("core",),
        "mode": "prod",
        "apply": True,
        "go": True,
        "is_trial": is_trial,
        "formal_proxy_port": 15432,
        "prod_schema_dir": captured,
        "work_dir": tmp_path / "w",
        "deny_periods": DENY,
        "now_tw": dt.datetime(2027, 1, 9, 10, 0, tzinfo=dt.timezone(dt.timedelta(hours=8))),
        "prod_export_runner": _export,
    }
    if not is_trial:
        with pytest.raises(RuntimeError, match="FROZEN_OK"):
            export_import.run_export_import(**args)
        assert seen == []
        args["freeze_receipt"] = freeze
    with pytest.raises(ConnectionError, match="target accepted"):
        export_import.run_export_import(**args)
    assert seen and seen[0]["dbname"] == ("sv_trial_20270102" if is_trial else "stockvision")
    assert seen[0]["password"] == "dummy pass'word" and seen[0]["host"] == "127.0.0.1"


@pytest.mark.parametrize(
    "bad",
    [
        None,
        {"status": "FREEZE_INCOMPLETE"},
        {"target": "local"},
        {"mode": "plan"},
        {"domains": ["core"]},
        {"t0_utc": "2026-12-01T00:00:00Z"},
    ],
)
def test_formal_import_needs_a_current_prod_freeze(bad: dict[str, Any] | None) -> None:
    good = {
        "status": "FROZEN_OK",
        "target": "prod",
        "mode": "apply",
        "domains": list(common.CUTOVER_DOMAIN_ORDER),
        "t0_utc": common.utc_now_iso(),
    }
    export_import.assert_formal_import_is_frozen(good, common.CUTOVER_DOMAIN_ORDER)
    with pytest.raises(RuntimeError, match="REFUSED"):
        export_import.assert_formal_import_is_frozen(None if bad is None else {**good, **bad}, common.CUTOVER_DOMAIN_ORDER)


# --- freeze / unfreeze -------------------------------------------------------------------------


def _queue_opener(metrics: Any) -> Any:
    listing = {
        "success": True,
        "result": [
            {"queue_id": "q1", "queue_name": "update", "consumers_total_count": 1},
            {"queue_id": "q2", "queue_name": "update-dlq", "consumers_total_count": 0},
        ],
    }
    return lambda req, timeout: _Resp(metrics if req.full_url.endswith("/q1/metrics") else listing)


def test_queue_probe_reads_the_metrics_endpoint() -> None:
    probe = lambda m: freeze_writes.probe_cloudflare_queues_rest(account_id="a", api_token="t", opener=_queue_opener(m))  # noqa: E731
    assert probe({"success": True, "result": {"backlog_count": 7}}) == 7
    assert probe({"success": True, "result": {"backlog_count": 0}}) == 0
    for unknown in ({"success": True, "result": {}}, {"success": False, "result": {"backlog_count": 0}}):
        with pytest.raises(freeze_writes.WriteFreezeProbeUnknownError):
            probe(unknown)


def test_failed_drain_keeps_original_states_and_rerun_restores_them(tmp_path: Path) -> None:
    states = _job_states()
    before = dict(states)
    out = tmp_path / "freeze.json"
    with pytest.raises(freeze_writes.FreezeDrainTimeoutError):
        _freeze(states, out, writer_probes={**QUIET, "cloud_run_jobs": lambda: 1}, drain_timeout_sec=0.05)
    first = json.loads(out.read_text(encoding="utf-8"))
    assert first["status"] == "FREEZE_INCOMPLETE" and first["original_job_states"] == before

    second = _freeze(states, out)
    assert second["status"] == "FROZEN_OK" and second["original_job_states"] == before
    _unfreeze(states, second, include_resumable_retention_8=True, kv_get={}.get)
    held = {j for j, s in before.items() if s == "ENABLED" and states[j] == "PAUSED"}
    assert held <= set(common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS)
    assert {j for j, s in before.items() if s == "PAUSED"} == {j for j in before if before[j] == "PAUSED" and states[j] == "PAUSED"}


def test_incomplete_freeze_receipt_restores_what_it_paused(tmp_path: Path) -> None:
    states = _job_states()
    out = tmp_path / "freeze.json"
    done: list[str] = []

    def _pause(j: str) -> None:
        if len(done) == 20:
            raise RuntimeError("503")
        done.append(j)
        states[j] = "PAUSED"

    with pytest.raises(Exception):
        _freeze(states, out, pause_fn=_pause)
    _unfreeze(states, json.loads(out.read_text(encoding="utf-8")), include_resumable_retention_8=True)
    assert {j for j in done if states[j] == "PAUSED"} <= set(common.HOLD_PAUSED_UNTIL_NO_ROLLBACK_JOBS)


def test_prod_freeze_without_out_is_refused(tmp_path: Path) -> None:
    states = _job_states()
    with pytest.raises(ValueError, match="--out"):
        _freeze(states, None)  # type: ignore[arg-type]
    assert states == _job_states()


# --- switch ------------------------------------------------------------------------------------


def test_single_switch_command_cannot_turn_a_live_domain_to_pg(capsys: pytest.CaptureFixture[str]) -> None:
    rc = switch_mod.main(["switch", "--domain", "paper", "--mode", "pg_only", "--release-ref", "x", "--execute"])
    assert rc != 0 and "GO receipt" in capsys.readouterr().err


def _go_receipt(**kw: Any) -> dict[str, Any]:
    return {
        "schema_version": switch_mod.VERIFY_SCHEMA_VERSION,
        "verdict": "GO",
        "failing_gates": [],
        "gates": {str(i): {"ok": True} for i in range(switch_mod.VERIFY_GATE_COUNT)},
        "domains": list(common.CUTOVER_DOMAIN_ORDER),
        "git_sha": common.git_head_sha(),
        "evaluated_at_utc": common.utc_now_iso(),
        "raw_receipts_mode": True,
        **kw,
    }


def test_strict_readback_failure_leaves_a_receipt(tmp_path: Path) -> None:
    kv = {common.ROUTING_KEY_PREFIX + d: '{"mode":"d1_only"}' for d in common.CUTOVER_DOMAIN_ORDER}
    out = tmp_path / "switch.json"
    with pytest.raises(switch_mod.RoutingReadbackError):
        switch_mod.run_switch_routing(
            domains=common.CUTOVER_DOMAIN_ORDER,
            mode="pg_only",
            apply=True,
            kv_get=lambda k: "false" if k == common.ROUTING_STRICT_KEY else kv.get(k),
            kv_put=kv.__setitem__,
            verify_receipt=_go_receipt(),
            set_strict=True,
            require_strict_true=True,
            out_path=out,
        )
    rec = json.loads(out.read_text(encoding="utf-8"))
    assert rec["status"] == "SWITCH_INCOMPLETE" and rec["strict_requested"] is True and rec["switched_domains"] == []


def test_prod_switch_refuses_hand_filled_evidence() -> None:
    switch_mod.assert_verify_receipt_is_go(_go_receipt(), common.CUTOVER_DOMAIN_ORDER, target="prod")
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="hand_filled"):
        switch_mod.assert_verify_receipt_is_go(
            _go_receipt(raw_receipts_mode=False), common.CUTOVER_DOMAIN_ORDER, target="prod"
        )


def test_rest_kv_stores_strict_as_bare_true(monkeypatch: pytest.MonkeyPatch) -> None:
    stored: dict[str, str] = {}
    monkeypatch.setattr(switch_mod.CloudflareRestKVStore, "put_json", lambda s, k, v: stored.__setitem__(k, json.dumps(v)))
    monkeypatch.setattr(switch_mod.CloudflareRestKVStore, "get_json", lambda s, k: json.loads(stored[k]))
    for name in ("CLOUDFLARE_ACCOUNT_ID", "CLOUDFLARE_KV_NAMESPACE_ID", "CLOUDFLARE_API_TOKEN"):
        monkeypatch.setenv(name, "x")
    get, put = switch_mod._build_kv_get_put("prod", None)
    for val in ("true", "false"):
        put(common.ROUTING_STRICT_KEY, val)
        assert stored[common.ROUTING_STRICT_KEY] == val and get(common.ROUTING_STRICT_KEY) == val


# --- rollback ----------------------------------------------------------------------------------


def test_prod_rollback_cli_supplies_the_retention_readback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (
        "STOCKVISION_FORMAL_PG_ADMIN_PASSWORD",
        "CLOUDFLARE_ACCOUNT_ID",
        "CLOUDFLARE_API_TOKEN",
        "CLOUDFLARE_KV_NAMESPACE_ID",
    ):
        monkeypatch.setenv(name, "x")
    guard = tmp_path / "guard.json"
    guard.write_text("{}", encoding="utf-8")
    seen: dict[str, Any] = {}
    monkeypatch.setattr(rollback_mod, "run_rollback_to_d1", lambda **kw: seen.update(kw) or {"status": "PASS"})
    rollback_mod.main(
        ["--apply", "--go", "--target", "prod", "--t0-utc", "2027-01-09T02:00:00Z", "--formal-proxy-port", "1"]
        + ["--paper-rollback-readback-json", str(guard), "--trade-date", "2027-01-11"]
        + ["--extrapolate-full-day-rows", "50000", "--out", str(tmp_path / "r.json")]
    )
    assert seen["pg_retention_readback_fn"] is freeze_writes.all_retention_jobs_paused
    assert seen["extrapolate_full_day_rows"] == 50000


def test_retention_readback_needs_all_18_jobs_paused(monkeypatch: pytest.MonkeyPatch) -> None:
    jobs = common.ACTIVE_RETENTION_JOBS_10 + common.DORMANT_RETENTION_JOBS_8
    live = {j: "PAUSED" for j in jobs}
    monkeypatch.setattr(freeze_writes, "list_scheduler_states_gcloud", lambda location: live)
    assert freeze_writes.all_retention_jobs_paused() is True
    live[jobs[0]] = "ENABLED"
    assert freeze_writes.all_retention_jobs_paused() is False
    del live[jobs[0]]
    assert freeze_writes.all_retention_jobs_paused() is False


def _st(op: str, table: str, key: str = "1", size: int = 1) -> backfill.ParameterizedStatement:
    return backfill.ParameterizedStatement(domain="d", table=table, op=op, sql="x" * size, params=(), pk_key=key)


def test_statement_order_satisfies_foreign_keys() -> None:
    logical = {"tables": [{"name": "a_child", "fks": [{"ref_table": "z_parent"}]}, {"name": "z_parent", "fks": []}]}
    ordered = backfill.order_statements_for_foreign_keys(
        logical, [_st("INSERT", "a_child"), _st("DELETE", "z_parent"), _st("INSERT", "z_parent"), _st("DELETE", "a_child"), _st("UPDATE", "z_parent")]
    )
    assert [(s.op, s.table) for s in ordered] == [
        ("DELETE", "a_child"),
        ("DELETE", "z_parent"),
        ("UPDATE", "z_parent"),
        ("INSERT", "z_parent"),
        ("INSERT", "a_child"),
    ]


def test_batches_split_by_count_and_bytes() -> None:
    assert [len(c) for c in backfill._chunk_statements([_st("INSERT", "t")] * 250, 100)] == [100, 100, 50]
    big = backfill.D1_REST_MAX_BATCH_BYTES // 3
    assert [len(c) for c in backfill._chunk_statements([_st("INSERT", "t", size=big)] * 7, 100)] == [3, 3, 1]


def test_rest_reads_100_keys_per_request_and_paces_itself() -> None:
    waits: list[float] = []
    sent: list[int] = []

    def _open(req: Any, timeout: int = 0) -> _Resp:
        batch = json.loads(req.data)["batch"]
        sent.append(len(batch))
        return _Resp({"success": True, "result": [{"success": True, "results": [{"id": s["params"][0]}]} for s in batch]})

    writer = backfill.D1RestBatchWriter(
        account_id="a" * 32, api_token="t", database_ids={"core": "db"}, opener=_open, sleeper=waits.append
    )
    rows = writer.fetch_rows_by_pks("core", "stocks", ["id"], ["id"], [(i,) for i in range(250)])
    assert sent == [100, 100, 50] and len(rows) == 250 and rows[0] is not None
    assert len(waits) == 2 and all(0 < w <= 0.25 for w in waits)

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
