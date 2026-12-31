"""PR #981 r5 review: cutover preconditions of card #958 (12/28) and compare/drain defects."""
from __future__ import annotations

import hashlib
import io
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
import p5_pg_to_d1_backfill as backfill
import p5_rollback_to_d1 as rollback_mod
import pg_native_routing_switch as switch_mod
import test_p5_r4_cr_d_and_sa_offline as r4
from test_p5_r4_cr_regressions_offline import _d1_only_kv, _edit, _gates, rdir  # noqa: F401


@pytest.mark.parametrize(
    "patch",
    [
        {"trading_days": ["2026-12-24"]},
        {"cutover_verdict": "NO_GO"},
        {"unexplained_diffs": 1},
        {"domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER if d != "paper"}},
        {"unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER if d != "ops"}},
        {"target": "formal"},
    ],
)
def test_prior_day_gate_needs_the_w5_replay_of_the_same_day(rdir: Path, patch: dict[str, Any]) -> None:  # noqa: F811
    _edit(rdir / "w5_prev_day_receipt.json", **patch)
    assert _gates(rdir)["failing_gates"] == ["prior_trading_day_clean"]


@pytest.mark.parametrize("name", ["w5_prev_day", "prior_day"])
def test_prior_day_gate_needs_both_files(rdir: Path, name: str) -> None:  # noqa: F811
    (rdir / f"{name}_receipt.json").unlink()
    assert _gates(rdir)["failing_gates"] == ["prior_trading_day_clean"]


def test_drill_on_a_small_copy_does_not_prove_30_minutes(rdir: Path) -> None:  # noqa: F811
    ei = json.loads((rdir / "export_import_receipt.json").read_text(encoding="utf-8"))
    for t in ei["domain_timings"]:
        t["rows_loaded"] = 1_000_000  # execution + paper = 2M rows = 1,000 pages
    (rdir / "export_import_receipt.json").write_text(json.dumps(ei), encoding="utf-8")
    assert _gates(rdir)["failing_gates"] == ["rollback_drill_receipt"]
    _edit(rdir / "rollback_drill_receipt.json", pre_flip_compare_requests=1000)
    assert _gates(rdir)["verdict"] == "GO"
    _edit(rdir / "rollback_drill_receipt.json", pre_flip_compare_requests=None)
    assert _gates(rdir)["failing_gates"] == ["rollback_drill_receipt"]


def test_prod_switch_needs_kv_strict_even_without_the_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(switch_mod, "assert_verify_receipt_is_go", lambda *a, **k: None)
    kv = {**_d1_only_kv(), common.ROUTING_STRICT_KEY: "false"}
    before = dict(kv)
    with pytest.raises(switch_mod.RoutingReadbackError, match="strict"):
        switch_mod.run_switch_routing(
            domains=("core",), mode="pg_only", target="prod", apply=True, go=True, kv_get=kv.get, kv_put=kv.__setitem__,
            freeze_check_fn=lambda: 0, worker_pg_ready_fn=lambda: None, require_strict_true=False, sleeper=lambda _s: None,
        )
    assert kv == before


@pytest.mark.parametrize(("domains", "needs"), [(("core",), False), (("paper",), True), (("core", "ops"), True)])
def test_paper_and_ops_need_the_r4_receipt(monkeypatch: pytest.MonkeyPatch, domains: tuple[str, ...], needs: bool) -> None:
    monkeypatch.setattr(switch_mod, "assert_verify_receipt_is_go", lambda *a, **k: None)
    kv = {**_d1_only_kv(), common.ROUTING_STRICT_KEY: "true"}
    kw: dict[str, Any] = dict(
        domains=domains, mode="pg_only", target="prod", apply=True, go=True, kv_get=kv.get, kv_put=kv.__setitem__,
        freeze_check_fn=lambda: 0, worker_pg_ready_fn=lambda: None, sleeper=lambda _s: None,
    )
    if needs:
        before = dict(kv)
        with pytest.raises(switch_mod.CutoverGateNotGoError, match="R4"):
            switch_mod.run_switch_routing(**kw)
        assert kv == before
    assert switch_mod.run_switch_routing(**kw, r4_d1_receipt_sha256="a" * 64)["r4_d1_receipt_sha256"] == "a" * 64


def _make_r4_day_obj(day: str) -> dict[str, Any]:
    req = common.load_r4_required_tables()
    return {
        "trading_date": day,
        "read_ok": True,
        "status": "ok",
        "data_source": "d1",
        "tables": {f"{dom}.{tbl}": 1 for dom, tbls in req.items() for tbl in tbls},
    }


def test_r4_receipt_is_checked_against_the_recorded_sha_and_window(tmp_path: Path) -> None:
    f, window = tmp_path / "r4.json", ("2026-12-24", "2027-01-08")
    all_trading_days = common.trading_days_in_window(window[0], window[1])
    f.write_text(json.dumps({"days": {d: _make_r4_day_obj(d) for d in all_trading_days}}), encoding="utf-8")
    sha = hashlib.sha256(f.read_bytes()).hexdigest()
    assert switch_mod.check_r4_d1_receipt(f, sha, window) == sha
    for bad in (None, "", "0" * 64):
        with pytest.raises(switch_mod.CutoverGateNotGoError, match="sha256"):
            switch_mod.check_r4_d1_receipt(f, bad, window)
    # Date-only list (without per-day required table counts) MUST be rejected under SA #2!
    f.write_text(json.dumps({"days": all_trading_days}), encoding="utf-8")
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="incomplete|missing_days"):
        switch_mod.check_r4_d1_receipt(f, hashlib.sha256(f.read_bytes()).hexdigest(), window)
    # Endpoints alone (missing middle trading days) MUST be rejected under SA #4!
    f.write_text(json.dumps({"days": {d: _make_r4_day_obj(d) for d in window}}), encoding="utf-8")
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="missing_days"):
        switch_mod.check_r4_d1_receipt(f, hashlib.sha256(f.read_bytes()).hexdigest(), window)


def _cloud_run(svc: dict[str, str], *jobs: dict[str, str]) -> Any:
    pod = lambda env: {"containers": [{"env": [{"name": k, "value": v} for k, v in env.items()]}]}  # noqa: E731

    def run(cmd: Any) -> tuple[int, str, str]:
        assert cmd[:2] == ["gcloud", "run"] and cmd[3] in ("describe", "list"), "read-only commands only"
        if cmd[2] == "services":
            return 0, json.dumps({"spec": {"template": {"spec": pod(svc)}}}), ""
        return 0, json.dumps(
            [{"metadata": {"name": f"j{i}"}, "spec": {"template": {"spec": {"template": {"spec": pod(e)}}}}} for i, e in enumerate(jobs)]
        ), ""

    return run


def test_controller_and_every_job_must_be_strict() -> None:
    on, off = {"DB_ROUTING_STRICT": "true", "OTHER": "secret"}, {"OTHER": "secret"}
    fz.assert_cloud_run_strict(cmd_runner=_cloud_run(on, on, on))
    for svc, jobs, name in ((off, (on, on), "service:ml-controller"), (on, (on, off), "job:j1"), (on, (on, {"DB_ROUTING_STRICT": "false"}), "job:j1")):
        with pytest.raises(fz.WriteFreezeProbeUnknownError, match=name) as exc:
            fz.assert_cloud_run_strict(cmd_runner=_cloud_run(svc, *jobs))
        assert "secret" not in str(exc.value)
    for unreadable in (lambda _c: (1, "", "denied"), lambda _c: (0, "[]", ""), lambda _c: (0, "x", ""), _cloud_run(on)):
        with pytest.raises(fz.WriteFreezeProbeUnknownError, match="unreadable"):
            fz.assert_cloud_run_strict(cmd_runner=unreadable)


def test_kv_fallback_must_be_gone_from_controller_and_jobs() -> None:
    fz.assert_cloud_run_kv_fallback_removed(cmd_runner=_cloud_run({}, {}, {"DB_ROUTING_KV_FALLBACK": ""}))
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="job:j0"):
        fz.assert_cloud_run_kv_fallback_removed(cmd_runner=_cloud_run({}, {"DB_ROUTING_KV_FALLBACK": "core=pg_only"}))


@pytest.mark.parametrize("given", [False, True])
def test_prod_rollback_stops_before_the_freeze_while_the_kv_fallback_is_deployed(tmp_path: Path, given: bool) -> None:
    kv: dict[str, str] = {}

    def still_there() -> None:
        raise fz.WriteFreezeProbeUnknownError("db_routing_kv_fallback_still_deployed")

    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="(?i)kv_fallback"):
        rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z", target="prod", apply=True, go=True, pg_dsn="host=127.0.0.1 dbname=sv_test_dummy",
            pg_readable_check_fn=lambda: True,
            d1_backend=backfill.SqliteD1BatchWriter(tmp_path), kv_get=kv.get, kv_put=kv.__setitem__, writer_probes=r4.QUIET,
            pg_retention_readback_fn=lambda: True, out_path=tmp_path / "rb.json",
            **({"kv_fallback_check_fn": still_there} if given else {}),
        )
    assert kv == {} and not list(tmp_path.glob("rb*"))


def test_prod_switch_check_reads_health_and_monitoring_then_cloud_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STOCKVISION_ADMIN_API_TOKEN", "tok")
    seen: list[Any] = []

    def opener(req: Any, timeout: int = 30) -> Any:
        seen.append(req)
        return io.BytesIO(json.dumps({"pg_routing": {"strict": True, "hyperdrive_bound": True}}).encode())

    order: list[str] = []
    fz.build_prod_worker_pg_ready_check(
        worker_health_url="https://main.invalid/api/health", monitoring_status_url="https://mon.invalid/v1/cicd/status",
        opener=opener, cloud_run_check=lambda: order.append("cloud_run"),
    )()
    assert [r.full_url for r in seen] == ["https://main.invalid/api/health", "https://mon.invalid/v1/cicd/status"]
    assert order == ["cloud_run"]
    assert all(r.get_header("User-agent") == fz.HTTP_USER_AGENT for r in seen), "Cloudflare refuses Python-urllib with 1010"
    assert seen[0].get_header("Authorization") is None


def test_prod_drain_pauses_between_polls(tmp_path: Path) -> None:
    states, kv, slept, left = r4._states(), {}, [], [3, 2, 1, 0]
    fz.run_freeze_writes(
        target="prod", apply=True, go=True, allow_nonempty_queue_before_flag=True,
        list_scheduler_states_fn=lambda: dict(states), pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        kv_put=kv.__setitem__, kv_get=kv.get, sleeper=slept.append, out_path=tmp_path / "f.json",
        writer_probes={**r4.QUIET, "worker_running_tickets": lambda: left.pop(0)},
        queue_delivery_controller=r4._FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
    )
    assert slept == [120.0, 10.0, 10.0, 10.0]


@pytest.mark.parametrize("rest", [False, True])
def test_indexed_date_pages_do_not_reread_earlier_days(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rest: bool) -> None:
    import sqlite3

    monkeypatch.setitem(common.WIDE_TABLE_DEFAULT_PAGE_SIZES, "t", 10)
    con = sqlite3.connect(tmp_path / "market.sqlite")
    con.execute("create table t (k text primary key, date text)")
    con.execute("create index i on t(date)")
    con.executemany("insert into t values (?, ?)", [(f"{(i * 37) % 200:03d}", f"2027-01-{4 + i % 5:02d}") for i in range(200)])
    con.commit()
    lows: list[str] = []

    def opener(req: Any, timeout: int = 90) -> Any:
        body = json.loads(req.data)
        lows.append(body["params"][0])
        con.row_factory = sqlite3.Row
        rows = [dict(r) for r in con.execute(body["sql"], body["params"])]
        return io.BytesIO(json.dumps({"success": True, "result": [{"success": True, "results": rows}]}).encode())

    be: Any
    if rest:
        be = backfill.D1RestBatchWriter(
            account_id="a" * 32, api_token="t", database_ids={"market": "m"}, opener=opener, min_request_interval_sec=0.0
        )
    else:
        be = backfill.SqliteD1BatchWriter(tmp_path)
        be.conn_for("market").set_trace_callback(lambda s: lows.append(s.split(">= '")[1][:10]) if ">= '" in s else None)
    days = [f"2027-01-{d:02d}" for d in range(4, 9)]
    got = be.fetch_rows_for_dates("market", "t", ["k", "date"], "date", days, pk_cols=["k"])
    assert sorted((r["k"], r["date"]) for r in got) == sorted(tuple(r) for r in con.execute("select k, date from t"))
    assert lows == sorted(lows) and lows[-1] == "2027-01-08", "each page starts at the last date already read"


@pytest.mark.parametrize("gone", [0, 2, 4])
@pytest.mark.parametrize("side", ["d1", "pg"])
def test_full_compare_sees_a_missing_row_at_either_end(monkeypatch: pytest.MonkeyPatch, side: str, gone: int) -> None:
    rows = [((str(i),), {"id": i}) for i in range(1, 6)]
    short = [r for i, r in enumerate(rows) if i != gone]
    monkeypatch.setattr(backfill, "_iter_d1_rows_keyset", lambda *a, **k: iter(short if side == "d1" else rows))
    monkeypatch.setattr(backfill, "_iter_pg_rows_keyset", lambda *a, **k: iter(short if side == "pg" else rows))
    diffs = backfill._verify_full_table_unrecorded_diffs_via_backend(
        p_cur=None, backend=None, domain="market", table="t", cols=["id"], pk_cols=["id"], recorded_pks=set(), archived_pks=set()
    )
    field = "unrecorded_pg_only_count" if side == "d1" else "unrecorded_d1_only_count"
    assert [d.get(field) for d in diffs] == [1]

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
