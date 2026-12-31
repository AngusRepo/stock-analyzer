"""PR #981 r5 offline tests: CR r4 Must-Fix B (#14-#17) & SA Decisions (G.1, G.2, G.3)."""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).resolve().parent
for _p in (HERE, HERE.parent):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as fz  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import test_p5_r4_cr_d_and_sa_offline as r4  # noqa: E402


# ── B.14: Trigger benchmark DSN & CLI guard (sv_trial_* ONLY; NEVER stockvision!) ──


@pytest.mark.parametrize(
    ("dsn", "require_trial", "allowed"),
    [
        ("host=127.0.0.1 port=5432 dbname=sv_trial_20270102", True, True),
        ("post" + "gresql://localhost:5432/sv_trial_20270102", True, True),
        ("host=127.0.0.1 port=5432 dbname=stockvision", True, False),
        ("host=127.0.0.1 port=5432 dbname=stockvision", False, False),
        ("host=127.0.0.1 port=5432 dbname=sv_test_local", True, False),
        ("host=127.0.0.1 port=5432 dbname=sv_test_local", False, True),
        ("host=10.0.0.5 port=5432 dbname=sv_trial_20270102", True, False),
        ("service=prod dbname=sv_trial_20270102", True, False),
    ],
)
def test_b14_benchmark_dsn_guard_enforces_trial_db_and_blocks_formal_db(
    dsn: str, require_trial: bool, allowed: bool
) -> None:
    if allowed:
        _host, db = export_import.assert_safe_benchmark_dsn(dsn, require_trial_db=require_trial)
        assert db
    else:
        with pytest.raises((export_import.TrialTargetViolationError, RuntimeError)):
            export_import.assert_safe_benchmark_dsn(dsn, require_trial_db=require_trial)


def test_b14_benchmark_cli_refuses_formal_db_and_test_db(capsys: pytest.CaptureFixture[str]) -> None:
    rc_formal = export_import.main(
        ["--benchmark-triggers", "--formal-db", "stockvision", "--formal-proxy-port", "54321"]
    )
    assert rc_formal == 2
    assert "stockvision" in capsys.readouterr().err

    rc_test = export_import.main(
        ["--benchmark-triggers", "--pg-dsn", "host=127.0.0.1 port=5432 dbname=sv_test_local"]
    )
    assert rc_test == 2
    assert "sv_trial_*" in capsys.readouterr().err


# ── B.15: 30-min rollback extrapolation includes pre-flip comparison requests * latency ──


def test_b15_rollback_extrapolation_includes_pre_flip_compare_requests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    states = r4._states()
    kv: dict[str, str] = {common.ROUTING_KEY_PREFIX + d: '{"mode":"pg_only"}' for d in common.CUTOVER_DOMAIN_ORDER}

    def _run_with_pre_flip_reqs(pre_flip_reqs: int, latency_sec: float) -> dict[str, Any]:
        monkeypatch.setattr(
            backfill,
            "run_pg_to_d1_backfill",
            lambda **kw: {
                "reconciliation_diff_count": 0,
                "changelog_mode": True,
                "unrecorded_diff_check": "two_phase_pre_flip",
                "unrecorded_diff_verification_modes": {},
                "pre_flip_compare_d1_requests": pre_flip_reqs,
                "pre_flip_compare_requests_by_domain": {"execution": pre_flip_reqs},
                "totals": {"inserted_rows": 500, "updated_rows": 0, "d1_business_deleted_rows": 0, "restored_from_r2_rows": 0},
            },
        )
        monkeypatch.setattr(
            backfill,
            "run_pre_unfreeze_full_table_compare",
            lambda **kw: {"tables_checked": 10, "diff_count": 0, "diffs": [], "exact_match": True, "status": "PASS"},
        )
        monkeypatch.setattr(
            rollback_mod.switch_mod,
            "run_switch_routing",
            lambda **kw: {"switched_domains": list(common.ROLLBACK_DOMAIN_ORDER), "post_switch_ttl_waited_sec": 120.0, "status": "SWITCHED_OK"},
        )
        sched = tmp_path / f"sched_{pre_flip_reqs}.json"
        return rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z",
            target="local",
            apply=True,
            pg_dsn="host=127.0.0.1 dbname=sv_test_dummy", pg_readable_check_fn=lambda: True,
            d1_backend=backfill.SqliteD1BatchWriter(tmp_path),
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            scheduler_state_file=sched,
            extrapolate_full_day_rows=10000,
            assumed_d1_batch_latency_sec=latency_sec,
            sleeper=lambda _s: None,
            out_path=tmp_path / f"rb_{pre_flip_reqs}.json",
        )

    rec_small = _run_with_pre_flip_reqs(20, 0.5)
    rec_large = _run_with_pre_flip_reqs(420, 0.5)
    assert rec_small["pre_flip_compare_requests"] == 20
    assert rec_small["pre_flip_compare_sec"] == 10.0
    assert rec_large["pre_flip_compare_requests"] == 420
    assert rec_large["pre_flip_compare_sec"] == 210.0
    # 400 extra pre-flip requests * 0.5s = +200.0s in extrapolated_full_day_sec!
    delta = round(rec_large["extrapolated_full_day_sec"] - rec_small["extrapolated_full_day_sec"], 2)
    assert abs(delta - 200.0) <= 1.0, (rec_small["extrapolated_full_day_sec"], rec_large["extrapolated_full_day_sec"])


# ── B.16 & B.17: Keyset pagination uses ZERO OFFSET and reads 1.0x rows ──


def test_b16_b17_d1_rest_keyset_pagination_issues_zero_offset_and_reads_exact_1x_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "market.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute("CREATE TABLE big_unidx (id INTEGER PRIMARY KEY, date TEXT, val REAL)")
    conn.executemany(
        "INSERT INTO big_unidx (id, date, val) VALUES (?, ?, ?)",
        [(i, f"2027-01-{(i % 9) + 1:02d}", float(i)) for i in range(1, 551)],
    )
    conn.commit()

    executed_sqls: list[str] = []
    total_rows_returned = 0

    class _FakeResp:
        def __init__(self, body: bytes) -> None:
            self._body = body

        def read(self) -> bytes:
            return self._body

        def __enter__(self) -> "_FakeResp":
            return self

        def __exit__(self, *a: Any) -> None:
            return None

    def _opener(req: Any, timeout: int = 90) -> _FakeResp:
        nonlocal total_rows_returned
        payload = json.loads(req.data.decode("utf-8"))
        sql = payload["sql"]
        params = payload.get("params") or []
        executed_sqls.append(sql)
        cur = conn.execute(sql, params)
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        total_rows_returned += len(rows)
        return _FakeResp(json.dumps({"success": True, "result": [{"results": rows, "success": True}]}).encode())

    writer = backfill.D1RestBatchWriter(
        account_id="a" * 32,
        api_token="tok",
        database_ids={"market": "db-market"},
        opener=_opener,
        min_request_interval_sec=0.0,
    )

    # 1) Full-table keyset iteration (page_size=100 over 550 rows -> 6 pages, 550 rows read = 1.0x, ZERO OFFSET!)
    streamed = list(writer.iter_table_rows_keyset("market", "big_unidx", ["id", "date", "val"], ["id"], page_size=100))
    assert len(streamed) == 550
    assert total_rows_returned == 550
    assert all("OFFSET" not in s.upper() for s in executed_sqls), executed_sqls
    assert any(">" in s and "ORDER BY" in s.upper() for s in executed_sqls)

    # 2) Single-pass unindexed recent scan discovers top-5 dates AND returns exact matching rows in ONE 1.0x pass!
    executed_sqls.clear()
    total_rows_returned = 0
    d1_dates, kept_rows, _small, rows_read = backfill._single_pass_d1_unindexed_recent_scan(
        backend=writer,
        domain="market",
        table="big_unidx",
        cols=["id", "date", "val"],
        pk_cols=["id"],
        date_col="date",
        pg_dates=["2027-01-09", "2027-01-08", "2027-01-07", "2027-01-06", "2027-01-05"],
        today="2027-01-11",
        collect_all_if_undated_small=False,
    )
    assert d1_dates == ["2027-01-09", "2027-01-08", "2027-01-07", "2027-01-06", "2027-01-05"]
    assert rows_read == 550 and total_rows_returned == 550
    assert all("OFFSET" not in s.upper() for s in executed_sqls)
    assert all("DISTINCT" not in s.upper() for s in executed_sqls)
    expected_recent = conn.execute(
        "SELECT COUNT(*) FROM big_unidx WHERE date IN ('2027-01-09','2027-01-08','2027-01-07','2027-01-06','2027-01-05')"
    ).fetchone()[0]
    assert len(kept_rows) == expected_recent

    # 3) Indexed fetch_rows_for_dates also uses keyset pagination (ZERO OFFSET!)
    executed_sqls.clear()
    fetched = writer.fetch_rows_for_dates(
        "market", "big_unidx", ["id", "date", "val"], "date", ["2027-01-09", "2027-01-08"], pk_cols=["id"]
    )
    assert len(fetched) > 0
    assert all("OFFSET" not in s.upper() for s in executed_sqls)
    conn.close()


# ── G.2: Emergency rollback with non-empty queue: freeze FIRST -> >=120s wait -> drain up to 15m -> stay frozen on timeout ──


def test_g2_emergency_rollback_freezes_first_waits_120s_and_drains_nonempty_queue(tmp_path: Path) -> None:
    states = r4._states()
    kv: dict[str, str] = {}
    events: list[str] = []
    queue_values = [5, 3, 1, 0]  # Non-empty at start, drains to 0 after freeze!

    def _kv_put(k: str, v: str) -> None:
        events.append(f"kv_put:{k}")
        kv[k] = v

    def _sleep(sec: float) -> None:
        events.append(f"sleep:{sec}")
        now_t[0] += sec

    now_t = [0.0]
    ticket_values = [2, 1, 0, 0]

    def _tickets_probe() -> int:
        val = ticket_values.pop(0) if len(ticket_values) > 1 else ticket_values[0]
        events.append(f"tickets:{val}")
        return val

    class _TrackedQCtrl(r4._FakeQCtrl):
        def pause_delivery(self, q: str) -> None:
            events.append(f"pause_delivery:{q}")
            super().pause_delivery(q)

    probes = {**r4.QUIET, "cloudflare_queues": lambda: 5, "worker_running_tickets": _tickets_probe}
    out = tmp_path / "rb_freeze.json"
    rec = fz.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        allow_nonempty_queue_before_flag=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        kv_put=_kv_put,
        kv_get=kv.get,
        writer_probes=probes,
        queue_delivery_controller=_TrackedQCtrl(backlog=5),
        write_activity_probe_fn=lambda: "wm:stable",
        quiet_write_window_sec=60.0,
        sleeper=_sleep,
        clock=lambda: now_t[0],
        out_path=out,
    )
    assert rec["status"] == "FROZEN_OK"
    assert rec["queue_drain_mode"] == "pause_delivery_and_quiet_60s"
    assert rec["queue_delivery"]["delivery_paused_verified"] is True
    assert rec["queue_drain_timeout_sec"] == 900.0
    assert rec["write_freeze_propagation_wait_sec"] >= 120.0
    # SPEC §8.5 strict ordering: freeze flag written -> queue pause-delivery -> >=120s wait -> active-work + 60s quiet!
    idx_flag = events.index(f"kv_put:{common.WRITE_FREEZE_KV_KEY}")
    idx_qpause = next(i for i, e in enumerate(events) if e.startswith("pause_delivery:"))
    idx_wait = events.index("sleep:120.0")
    idx_first_t = next(i for i, e in enumerate(events) if e.startswith("tickets:"))
    assert idx_flag < idx_qpause < idx_wait < idx_first_t, events


def test_g2_emergency_rollback_queue_drain_timeout_15m_stays_frozen_notifies_wei_and_blocks_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    states = r4._states()
    kv: dict[str, str] = {common.ROUTING_KEY_PREFIX + d: '{"mode":"pg_only"}' for d in common.CUTOVER_DOMAIN_ORDER}
    now_t = [0.0]
    alerts: list[dict[str, Any]] = []
    backfill_called = [False]

    def _fake_sleep(sec: float) -> None:
        now_t[0] += max(sec, 60.0) if sec < 1.0 else sec

    monkeypatch.setattr(
        backfill,
        "run_pg_to_d1_backfill",
        lambda **kw: backfill_called.__setitem__(0, True) or {},
    )
    probes = {**r4.QUIET, "worker_running_tickets": lambda: 2}  # Active ticket never drains!
    rb_out = tmp_path / "rb.json"
    with pytest.raises(fz.FreezeDrainTimeoutError, match="notify Wei"):
        rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z",
            target="prod",
            apply=True,
            go=True,
            pg_dsn="host=127.0.0.1 dbname=sv_test_dummy", pg_readable_check_fn=lambda: True,
            d1_backend=backfill.SqliteD1BatchWriter(tmp_path),
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            list_scheduler_states_fn=lambda: dict(states),
            pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
            writer_probes=probes,
            queue_delivery_controller=r4._FakeQCtrl(backlog=4),
            write_activity_probe_fn=lambda: "wm:0",
            quiet_write_window_sec=60.0,
            pg_retention_readback_fn=lambda: True,
            kv_fallback_check_fn=lambda: None,
            sleeper=_fake_sleep,
            clock=lambda: now_t[0],
            alert_fn=lambda payload: alerts.append(dict(payload)),
            out_path=rb_out,
        )

    # MUST stay in frozen state (KV freeze flag still True, schedulers PAUSED, routing still pg_only, backfill NEVER ran!)
    assert json.loads(kv[common.WRITE_FREEZE_KV_KEY])["frozen"] is True
    assert all(kv[common.ROUTING_KEY_PREFIX + d] == '{"mode":"pg_only"}' for d in common.CUTOVER_DOMAIN_ORDER)
    assert backfill_called[0] is False
    write_jobs = common.classify_freeze_targets(common.load_scheduler_jobs())["write_schedulers"]
    assert all(states[j] == "PAUSED" for j in write_jobs)
    # Escalation receipt written and Wei alert invoked!
    assert len(alerts) == 1
    assert alerts[0]["status"] == "FREEZE_INCOMPLETE"
    assert alerts[0]["queue_drain_timed_out"] is True
    assert alerts[0]["write_freeze_kept_active"] is True
    assert alerts[0]["escalate_to"] == "Wei"
    assert alerts[0]["queue_drain_timeout_sec"] == 900.0
    freeze_rec = json.loads(rb_out.with_suffix(".freeze.json").read_text(encoding="utf-8"))
    assert freeze_rec["queue_drain_timed_out"] is True and freeze_rec["escalate_to"] == "Wei"


# ── G.3: Do-not-restore-after-cutover jobs restored ONLY after rollback back to D1 + 0-diff compare ──


def test_g3_rollback_restores_four_d1_jobs_only_if_originally_enabled_and_only_after_d1_and_compare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    four = sorted(common.DO_NOT_RESTORE_AFTER_CUTOVER_JOBS)
    # 3 of the 4 were originally ENABLED, 1 was originally PAUSED!
    orig_enabled_3 = set(four[:3])
    orig_paused_1 = four[3]

    states = r4._states()
    for j in orig_enabled_3:
        states[j] = "ENABLED"
    states[orig_paused_1] = "PAUSED"
    kv: dict[str, str] = {common.ROUTING_KEY_PREFIX + d: '{"mode":"pg_only"}' for d in common.CUTOVER_DOMAIN_ORDER}

    def _fake_switch(**kw: Any) -> dict[str, Any]:
        for d in common.CUTOVER_DOMAIN_ORDER:
            kv[common.ROUTING_KEY_PREFIX + d] = '{"mode":"d1_only"}'
        return {"switched_domains": list(common.ROLLBACK_DOMAIN_ORDER), "post_switch_ttl_waited_sec": 120.0, "status": "SWITCHED_OK"}

    monkeypatch.setattr(
        backfill,
        "run_pg_to_d1_backfill",
        lambda **kw: {
            "reconciliation_diff_count": 0,
            "changelog_mode": True,
            "unrecorded_diff_check": "two_phase_pre_flip",
            "unrecorded_diff_verification_modes": {},
            "pre_flip_compare_d1_requests": 12,
            "pre_flip_compare_requests_by_domain": {},
            "totals": {},
        },
    )
    monkeypatch.setattr(
        backfill,
        "run_pre_unfreeze_full_table_compare",
        lambda **kw: {"tables_checked": 10, "diff_count": 0, "diffs": [], "exact_match": True, "status": "PASS"},
    )
    monkeypatch.setattr(rollback_mod.switch_mod, "run_switch_routing", _fake_switch)

    rec = rollback_mod.run_rollback_to_d1(
        t0_utc="2027-01-09T02:00:00Z",
        target="prod",
        apply=True,
        go=True,
        pg_dsn="host=127.0.0.1 dbname=sv_test_dummy", pg_readable_check_fn=lambda: True,
        d1_backend=backfill.SqliteD1BatchWriter(tmp_path),
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
        writer_probes=r4.QUIET,
        queue_delivery_controller=r4._FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:0",
        quiet_write_window_sec=0.0,
        pg_retention_readback_fn=lambda: True,
        kv_fallback_check_fn=lambda: None,
        resume_d1_retention=True,
        sleeper=lambda _s: None,
        out_path=tmp_path / "rb_g3.json",
    )
    assert rec["status"] == "PASS"
    assert rec["post_flip_full_audit_required_within_24h"] is False
    assert rec["post_flip_full_audit_advisory_within_24h"] is True
    for j in orig_enabled_3:
        assert states[j] == "ENABLED", f"{j} should be restored after rollback to D1"
    assert states[orig_paused_1] == "PAUSED", f"{orig_paused_1} was originally PAUSED and must stay PAUSED"

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
