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
