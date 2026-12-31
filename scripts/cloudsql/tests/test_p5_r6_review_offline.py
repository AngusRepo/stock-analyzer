"""PR #981 r6 review: paths that only broke against the real D1 schema, real queues and a real webhook."""
from __future__ import annotations

import datetime as dt
import io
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
import p5_freeze_writes as fz  # noqa: E402
import p5_prior_day_health_check as health_chk  # noqa: E402
import test_p5_r4_cr_d_and_sa_offline as r4  # noqa: E402

UPDATE_Q, NEWS_Q = common.CLOUDFLARE_QUEUES_TO_PAUSE
NOW = common.parse_utc_iso("2027-01-10T04:00:00Z")


class _Resp(io.BytesIO):
    status = 200


def _d1_opener(db: sqlite3.Connection):
    def opener(req: Any, timeout: int = 30) -> _Resp:
        cur = db.execute(json.loads(req.data)["sql"])
        row = dict(zip([c[0] for c in cur.description], cur.fetchone()))
        return _Resp(json.dumps({"success": True, "result": [{"results": [row]}]}).encode())

    return opener


def test_d1_watermark_runs_on_the_real_ops_schema_and_sees_every_ticket_change() -> None:
    db = sqlite3.connect(":memory:")
    db.executescript((common.REPO_ROOT / "worker/domain-migrations/ops/0011_scheduler_execution_tickets.sql").read_text())

    def mark() -> str:
        return fz.probe_recent_write_watermark_d1(account_id="a", api_token="t", ops_database_id="d", opener=_d1_opener(db))

    seen = [mark()]
    assert mark() == seen[0]
    for sql in (
        "INSERT INTO scheduler_execution_tickets_v1 (ticket_id, dedupe_key, root_ticket_id, task, business_date, run_id, attempt_id,"
        " ticket_kind, status, status_authority, payload_checksum, updated_at)"
        " VALUES ('t', 'k', 't', 'x', '2027-01-09', 'r', 'a', 'manual', 'queued', 'scheduler_http', 'c', '2027-01-09T01:00:00Z')",
        "UPDATE scheduler_execution_tickets_v1 SET status = 'running', started_at = '2027-01-09T01:00:00Z'",
        "UPDATE scheduler_execution_tickets_v1 SET last_summary = 'x', updated_at = '2027-01-09 01:00:05'",
        "UPDATE scheduler_execution_tickets_v1 SET status = 'success', completed_at = '2027-01-09T01:00:05Z'",
    ):
        db.execute(sql)
        seen.append(mark())
    assert len(set(seen)) == len(seen)


def _receipt(**kw: Any) -> dict[str, Any]:
    return {
        "schema_version": fz.SCHEMA_VERSION,
        "status": "FROZEN_OK",
        "original_job_states": {"evening-chain": "ENABLED"},
        "paused_write_schedulers": ["evening-chain"],
        "queue_delivery": {"dlq_counts_before": {f"{UPDATE_Q}-dlq": 4, f"{NEWS_Q}-dlq": 0}},
        **kw,
    }


def _unfreeze(tmp_path: Path, receipt: dict[str, Any], qctrl: Any, alert_fn: Any = None, **kw: Any) -> dict[str, Any]:
    states = {"evening-chain": "PAUSED"}
    clock = [0.0]
    return fz.run_unfreeze_writes(
        freeze_receipt=receipt,
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
        queue_delivery_controller=qctrl,
        alert_fn=alert_fn,
        verify_cutover_migrations_fn=kw.pop("verify_cutover_migrations_fn", lambda: {"ok": True, "missing": [], "mismatched": []}),
        sleeper=lambda s: clock.__setitem__(0, clock[0] + s),
        clock=lambda: clock[0],
        now_utc=NOW,
        out_path=tmp_path / "u.json",
        **kw,
    )


class _Queue(r4._FakeQCtrl):
    """Held messages leave one per read; `dead` of them end in the DLQ, only once delivery is done."""

    def __init__(self, held: int, dead: int = 0) -> None:
        super().__init__(backlog=held)
        self.dead = dead

    def read_delivery_status(self, q: str) -> dict[str, Any]:
        st = super().read_delivery_status(q)
        if q == UPDATE_Q:
            st["dlq_backlog_count"] = 4 + (self.dead if self.backlog == 0 else 0)
            self.backlog = max(0, self.backlog - 1)
        else:
            st["backlog_count"] = 0
        return st


def test_dlq_is_judged_after_the_held_messages_were_delivered(tmp_path: Path) -> None:
    res = _unfreeze(tmp_path, _receipt(), _Queue(held=3))
    assert res["status"] == "UNFROZEN_OK" and res["queue_delivery_resume"]["held_messages_processed"] is True
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_DLQ_INCREASED"):
        _unfreeze(tmp_path, _receipt(), _Queue(held=3, dead=2))


def test_messages_still_queued_at_the_deadline_are_not_reported_as_ok(tmp_path: Path) -> None:
    alerts: list[Any] = []
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_QUEUE_BACKLOG_PENDING"):
        _unfreeze(tmp_path, _receipt(), _Queue(held=10_000), alert_fn=alerts.append)
    assert json.loads((tmp_path / "u.json").read_text())["status"] == "UNFREEZE_QUEUE_BACKLOG_PENDING"
    assert len(alerts) == 1


def test_missing_dlq_baseline_is_an_error_unless_the_freeze_never_reached_the_queues(tmp_path: Path) -> None:
    with pytest.raises(fz.UnfreezeError, match="queue_dlq_baseline_missing"):
        _unfreeze(tmp_path, _receipt(queue_delivery={}), _Queue(held=0))
    assert _unfreeze(tmp_path, _receipt(queue_delivery={}, status="FREEZE_INCOMPLETE"), _Queue(held=0))["status"] == "UNFROZEN_OK"


def _freeze(tmp_path: Path, kv: dict[str, str], states: dict[str, str], qctrl: Any, clock: list[float], **kw: Any) -> dict[str, Any]:
    return fz.run_freeze_writes(
        **{
            "target": "prod",
            "apply": True,
            "go": True,
            "list_scheduler_states_fn": lambda: dict(states),
            "pause_fn": lambda j: states.__setitem__(j, "PAUSED"),
            "kv_put": kv.__setitem__,
            "kv_get": kv.get,
            "writer_probes": r4.QUIET,
            "queue_delivery_controller": qctrl,
            "write_activity_probe_fn": lambda: "wm",
            "sleeper": lambda s: clock.__setitem__(0, clock[0] + s),
            "clock": lambda: clock[0],
            "out_path": tmp_path / "f.json",
            **kw,
        }
    )


def test_freeze_timeout_survives_a_broken_alert_and_keeps_the_first_dlq_baseline(tmp_path: Path) -> None:
    kv: dict[str, str] = {}
    states, clock, qctrl = r4._states(), [0.0], _Queue(held=2, dead=5)

    def broken(_doc: Any) -> None:
        raise RuntimeError("webhook down")

    busy = {**r4.QUIET, "cloud_run_jobs": lambda: 1}
    with pytest.raises(fz.FreezeDrainTimeoutError):
        _freeze(tmp_path, kv, states, qctrl, clock, writer_probes=busy, alert_fn=broken)
    saved = json.loads((tmp_path / "f.json").read_text())
    assert saved["status"] == "FREEZE_INCOMPLETE" and saved["alert_delivery"]["delivered"] is False
    assert json.loads(kv[common.WRITE_FREEZE_KV_KEY])["frozen"] is True
    assert saved["queue_delivery"]["dlq_counts_before"][f"{UPDATE_Q}-dlq"] == 4
    # The DLQ has grown by the second attempt; the baseline stays the one from before the first pause.
    qctrl.backlog = 0
    again = _freeze(tmp_path, kv, states, qctrl, clock)
    assert again["queue_delivery"]["dlq_counts_before"][f"{UPDATE_Q}-dlq"] == 4
    assert again["quiet_write_verified"] is True


def test_queues_paused_but_later_step_fails_keeps_the_queue_record(tmp_path: Path) -> None:
    states = r4._states()

    class _PauseFails(_Queue):
        def pause_delivery(self, q: str) -> None:
            raise RuntimeError("wrangler failed")

    with pytest.raises(fz.WriteFreezeProbeUnknownError):
        _freeze(tmp_path, {}, states, _PauseFails(held=1), [0.0])
    assert json.loads((tmp_path / "f.json").read_text())["queue_delivery"]["dlq_counts_before"][f"{UPDATE_Q}-dlq"] == 4


def test_prod_quiet_window_cannot_be_lowered_by_a_caller(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for k in ("CLOUDFLARE_ACCOUNT_ID", "CLOUDFLARE_API_TOKEN"):
        monkeypatch.setenv(k, "x")
    kv: dict[str, str] = {}
    with pytest.raises(ValueError, match=">= 60s"):
        _freeze(
            tmp_path, kv, r4._states(), _Queue(held=0), [0.0], writer_probes=None, quiet_write_window_sec=5.0,
            worker_status_url="https://w.invalid", controller_status_url="https://c.invalid", gateway_status_url="https://g.invalid",
        )
    assert kv == {}


def test_malformed_webhook_url_is_reported_as_not_delivered() -> None:
    res = fz.send_wei_alert_discord({"status": "X"}, webhook_url="discord-secret-token-without-scheme")
    assert res["delivered"] is False and "secret-token" not in json.dumps(res)


def test_wrangler_runs_from_the_worker_folder(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[Any] = []
    monkeypatch.setattr(fz.subprocess, "run", lambda cmd, **kw: (seen.append(kw), fz.subprocess.CompletedProcess(cmd, 0, "", ""))[1])
    fz.CloudflareQueueDeliveryController().pause_delivery(UPDATE_Q)
    assert seen[0]["cwd"] == str(common.REPO_ROOT / "worker")


def test_prior_trading_date_reads_kv_and_stops_when_kv_is_unreadable() -> None:
    sat = dt.date(2027, 1, 9)
    assert health_chk.resolve_prior_trading_date(lambda _k: None, sat) == "2027-01-08"
    assert health_chk.resolve_prior_trading_date({"holiday:2027-01-08": "typhoon"}.get, sat) == "2027-01-07"

    def down(_k: str) -> None:
        raise RuntimeError("kv down")

    with pytest.raises(RuntimeError):
        health_chk.resolve_prior_trading_date(down, sat)


def test_formal_health_receipt_needs_every_domain_and_a_date() -> None:
    with pytest.raises(ValueError, match="all 6"):
        health_chk.run_prior_day_health_check(target="formal", trading_date="2027-01-08", domains=("market",))
    with pytest.raises(ValueError, match="trading_date"):
        health_chk.run_prior_day_health_check(target="formal")


def test_failed_login_never_echoes_the_dsn() -> None:
    pytest.importorskip("psycopg")
    ok, detail = health_chk._default_role_login_test("sv_trade", {"sv_trade": "postgres//sv_trade:hunter2pw@db/x"})
    assert ok is False and "hunter2pw" not in detail


def test_sa2_r4_receipt_requires_per_day_table_integer_counts_and_rejects_read_failures(tmp_path: Path) -> None:
    """SA #2 (12/28): R4 receipt must carry per-trading-day objects with every required table (from shared
    docs/live/r4_required_tables.json) and non-negative integer counts; date-only lists, missing tables,
    non-int counts, or read failures are refused fail-closed."""
    import hashlib
    import pg_native_routing_switch as switch_mod

    req = common.load_r4_required_tables()
    assert set(req.keys()) == {"paper", "ops", "execution"}
    window = ("2026-12-24", "2026-12-28")
    expected_days = common.trading_days_in_window(*window)
    assert expected_days == ["2026-12-24", "2026-12-28"]

    def _valid_tables() -> dict[str, int]:
        return {f"{dom}.{tbl}": 3 for dom, tbls in req.items() for tbl in tbls}

    def _check(doc: dict[str, Any]) -> str:
        p = tmp_path / "r4.json"
        p.write_text(json.dumps(doc), encoding="utf-8")
        return switch_mod.check_r4_d1_receipt(p, hashlib.sha256(p.read_bytes()).hexdigest(), window)

    # 1. Valid per-day objects pass (both qualified `dom.tbl` and nested `{dom: {tbl: int}}`; CR r7 A4/B5: data_source='d1' & paper_daily_snapshots > 0)
    assert _check({"data_source": "d1", "days": {d: {"status": "ok", "tables": _valid_tables()} for d in expected_days}})
    nested = {dom: {tbl: (1 if (dom, tbl) == ("paper", "paper_daily_snapshots") else 0) for tbl in tbls} for dom, tbls in req.items()}
    assert _check({"data_source": "d1", "days": {d: {"status": "ok", "tables": nested} for d in expected_days}})

    # 2. Date-only list MUST fail ("只出現日期不算")
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="missing_days"):
        _check({"trading_days": expected_days})

    # 3. Missing ANY 1 required table on 1 day MUST fail
    missing_one = _valid_tables()
    dropped = next(iter(missing_one))
    del missing_one[dropped]
    with pytest.raises(switch_mod.CutoverGateNotGoError, match=f"missing_table:{dropped}"):
        _check({"days": {"2026-12-24": {"tables": _valid_tables()}, "2026-12-28": {"tables": missing_one}}})

    # 4. Non-integer counts (str, float, bool, None, negative) MUST fail
    for bad_val in ("3", 3.0, True, None, -1):
        bad_tbls = _valid_tables()
        bad_tbls[dropped] = bad_val  # type: ignore[assignment]
        with pytest.raises(switch_mod.CutoverGateNotGoError, match=f"non_int_count:{dropped}"):
            _check({"days": {"2026-12-24": {"tables": _valid_tables()}, "2026-12-28": {"tables": bad_tbls}}})

    # 5. Read failure flags MUST fail even if table counts are present
    for fail_patch in (
        {"read_ok": False},
        {"status": "not_received"},
        {"data_source": "not_received"},
        {"error": "pg_timeout"},
        {"domain_sources": {"paper": "not_received", "ops": "d1", "execution": "d1"}},
    ):
        with pytest.raises(switch_mod.CutoverGateNotGoError, match="invalid_days"):
            _check({"days": {"2026-12-24": {"tables": _valid_tables()}, "2026-12-28": {"tables": _valid_tables(), **fail_patch}}})


def test_sa3_unfreeze_refuses_when_0004_or_0005_missing_after_cutover(tmp_path: Path) -> None:
    """SA #3 (12/28): Prior-day check allows 0004/0005 absent; post-cutover unfreeze MUST require BOTH applied."""
    fr = _receipt()
    q = _Queue(held=0)
    kv: dict[str, str] = {f"db:routing:v1:{d}": '{"mode":"pg_only"}' for d in common.CUTOVER_DOMAIN_ORDER}

    # Missing 0004 -> refused before unfreezing!
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_REQUIRED_MIGRATIONS_MISSING"):
        _unfreeze(
            tmp_path,
            fr,
            q,
            alert_fn=lambda *a, **k: {"delivered": True},
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            verify_cutover_migrations_fn=lambda: {
                "ok": False,
                "missing": ["sv_compat/0004_retention_autovacuum_tuning.sql"],
                "mismatched": [],
            },
        )
    assert json.loads((tmp_path / "u.json").read_text())["status"] == "UNFREEZE_REQUIRED_MIGRATIONS_MISSING"

    # Missing 0005 -> refused before unfreezing!
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_REQUIRED_MIGRATIONS_MISSING"):
        _unfreeze(
            tmp_path,
            fr,
            q,
            alert_fn=lambda *a, **k: {"delivered": True},
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            verify_cutover_migrations_fn=lambda: {
                "ok": False,
                "missing": ["sv_compat/0005_p5_cutover_changelog_triggers.sql"],
                "mismatched": [],
            },
        )
    assert json.loads((tmp_path / "u.json").read_text())["status"] == "UNFREEZE_REQUIRED_MIGRATIONS_MISSING"

    # Both 0004 and 0005 present -> unfreeze proceeds and succeeds!
    res = _unfreeze(
        tmp_path,
        fr,
        q,
        alert_fn=lambda *a, **k: {"delivered": True},
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
    )
    assert res["status"] == "UNFROZEN_OK"


def test_sa4_unfreeze_idempotent_rerun_stays_pending_until_queue_backlog_drains(tmp_path: Path) -> None:
    """SA #4 (12/28): Re-running the exact same unfreeze command while backlog > 0 is idempotent
    and MUST keep reporting UNFREEZE_QUEUE_BACKLOG_PENDING (never UNFROZEN_OK) until drained."""
    class _StickyQ(r4._FakeQCtrl):
        def __init__(self, held: int) -> None:
            super().__init__(backlog=held)

        def read_delivery_status(self, q: str) -> dict[str, Any]:
            st = super().read_delivery_status(q)
            if q == UPDATE_Q:
                st["dlq_backlog_count"] = 4
            else:
                st["backlog_count"] = 0
                st["dlq_backlog_count"] = 0
            return st

    states = {"evening-chain": "PAUSED"}
    kv: dict[str, str] = {f"db:routing:v1:{d}": '{"mode":"pg_only"}' for d in common.CUTOVER_DOMAIN_ORDER}
    q = _StickyQ(held=5)
    fr = _receipt()
    out_p = tmp_path / "unfreeze_rerun.json"

    def _run_once() -> dict[str, Any]:
        t = [0.0]

        def _tick(sec: float) -> None:
            t[0] += sec

        return fz.run_unfreeze_writes(
            freeze_receipt=fr,
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
            queue_delivery_controller=q,
            alert_fn=lambda *a, **k: {"delivered": True},
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            sleeper=_tick,
            clock=lambda: t[0],
            now_utc=NOW,
            queue_replay_timeout_sec=10.0,
            out_path=out_p,
        )

    # Attempt 1: backlog still 5 -> UNFREEZE_QUEUE_BACKLOG_PENDING (NOT UNFROZEN_OK!)
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_QUEUE_BACKLOG_PENDING"):
        _run_once()
    assert json.loads(out_p.read_text())["status"] == "UNFREEZE_QUEUE_BACKLOG_PENDING"

    # Attempt 2 (idempotent rerun with jobs & queues already resumed, backlog still 2): STILL UNFREEZE_QUEUE_BACKLOG_PENDING!
    q.backlog = 2
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_QUEUE_BACKLOG_PENDING"):
        _run_once()
    assert json.loads(out_p.read_text())["status"] == "UNFREEZE_QUEUE_BACKLOG_PENDING"

    # Attempt 3 (once backlog drains to 0): exact same command completes cleanly with UNFROZEN_OK!
    q.backlog = 0
    done = _run_once()
    assert done["status"] == "UNFROZEN_OK"
    assert done["queue_delivery_resume"]["held_messages_processed"] is True
    assert done["queue_delivery_resume"]["dlq_delta_zero"] is True


def test_sa_1229_paper_cutover_readiness_checks_missing_pg_zero_and_w5_only() -> None:
    """SA supplement (12/29): paper cutover gate checks missing_pg == 0 + W5 GO, NOT pending rewrite count."""
    import p5_verify_cutover as vc

    w5_go = {
        "cutover_verdict": "GO",
        "domain_verdicts": {"paper": "GO"},
        "unexplained_diffs_by_domain": {"paper": 0},
        "pending_rewrites": 451,  # Explicitly must NOT block!
    }
    reg_ok = {"ok": True, "errors": [], "inventory": {"by_domain": {"paper": {"effective_missing": 0, "locked_writes": 0}}}}
    reg_bad = {"ok": True, "errors": [], "inventory": {"by_domain": {"paper": {"effective_missing": 1, "locked_writes": 0}}}}
    ok = vc.evaluate_paper_cutover_readiness(registry_raw=reg_ok, w5_receipt=w5_go)
    assert ok["ready"] is True and ok["verdict"] == "GO"

    bad_missing = vc.evaluate_paper_cutover_readiness(registry_raw=reg_bad, w5_receipt=w5_go)
    assert bad_missing["ready"] is False and bad_missing["verdict"] == "NO_GO"

    bad_w5 = vc.evaluate_paper_cutover_readiness(
        registry_raw=reg_ok,
        w5_receipt={**w5_go, "domain_verdicts": {"paper": "NO_GO"}},
    )
    assert bad_w5["ready"] is False and bad_w5["verdict"] == "NO_GO"

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
