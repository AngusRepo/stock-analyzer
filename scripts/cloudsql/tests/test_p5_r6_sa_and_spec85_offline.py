"""PR #981 r6 offline tests: CR r5 Section C, SA #1-#7, and SPEC §8.5."""
from __future__ import annotations

import hashlib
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
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_prior_day_health_check as health_chk  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402
import pg_native_routing_switch as switch_mod  # noqa: E402
import test_p5_r4_cr_d_and_sa_offline as r4  # noqa: E402
from test_p5_r4_cr_regressions_offline import _edit, _gates, rdir  # noqa: E402,F401


class _Resp:
    def __init__(self, body: Any, status: int = 200) -> None:
        self._raw = json.dumps(body).encode("utf-8") if not isinstance(body, (bytes, bytearray)) else bytes(body)
        self.status = status

    def __enter__(self) -> "_Resp":
        return self

    def __exit__(self, *_a: Any) -> None:
        return None

    def read(self) -> bytes:
        return self._raw


# ── SA #1 & SPEC §8.5: Queue pause-delivery / resume-delivery, 60s quiet writes, DLQ delta ──


def test_spec85_freeze_pauses_both_queues_waits_60s_quiet_and_allows_nonempty_backlog(tmp_path: Path) -> None:
    states = r4._states()
    kv: dict[str, str] = {}
    events: list[str] = []
    now = [0.0]

    def _sleep(sec: float) -> None:
        events.append(f"sleep:{sec}")
        now[0] += sec

    class _QCtrl:
        queues = common.CLOUDFLARE_QUEUES_TO_PAUSE

        def __init__(self) -> None:
            self.paused = {q: False for q in self.queues}

        def pause_delivery(self, q: str) -> None:
            events.append(f"pause_q:{q}")
            self.paused[q] = True

        def resume_delivery(self, q: str) -> None:
            events.append(f"resume_q:{q}")
            self.paused[q] = False

        def read_delivery_status(self, q: str) -> dict[str, Any]:
            return {
                "queue_name": q,
                "delivery_paused": self.paused[q],
                "backlog_count": 17,  # Non-empty backlog stays safely in paused queue!
                "dlq_name": common.CLOUDFLARE_QUEUE_DLQ_MAP[q],
                "dlq_backlog_count": 2,
            }

    # Watermark changes once at t=140s (20s into quiet wait), resetting the 60s quiet window!
    def _watermark() -> str:
        return "wm:v1" if now[0] < 140.0 else "wm:v2"

    qctrl = _QCtrl()
    rec = fz.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        kv_put=lambda k, v: (events.append(f"kv:{k}"), kv.__setitem__(k, v)),
        kv_get=kv.get,
        writer_probes={**r4.QUIET, "cloudflare_queues": lambda: 34},
        queue_delivery_controller=qctrl,
        write_activity_probe_fn=_watermark,
        quiet_write_window_sec=60.0,
        sleeper=_sleep,
        clock=lambda: now[0],
        out_path=tmp_path / "f85.json",
    )
    assert rec["status"] == "FROZEN_OK"
    assert rec["queue_delivery"]["delivery_paused_verified"] is True
    assert rec["queue_delivery"]["pre_pause_backlog"]["stockvision-update-queue"] == 17
    assert rec["queue_delivery"]["post_pause_backlog"]["stockvision-news-queue"] == 17
    assert rec["queue_delivery"]["dlq_counts_before"]["stockvision-update-queue-dlq"] == 2
    assert rec["quiet_write_window_sec"] == 60.0
    # 120s flag wait + 20s before watermark change + 60s full quiet window = 200s total!
    assert now[0] >= 200.0
    # Strict SPEC §8.5 order: freeze flag -> pause both queues -> 120s sleep
    assert events.index(f"kv:{common.WRITE_FREEZE_KV_KEY}") < events.index("pause_q:stockvision-update-queue")
    assert events.index("pause_q:stockvision-news-queue") < events.index("sleep:120.0")


def test_spec85_freeze_stops_if_queue_pause_readback_unconfirmed(tmp_path: Path) -> None:
    states = r4._states()
    kv: dict[str, str] = {}

    class _BadReadbackQCtrl(r4._FakeQCtrl):
        def read_delivery_status(self, q: str) -> dict[str, Any]:
            return {
                "queue_name": q,
                "delivery_paused": False,  # Pause did NOT stick!
                "backlog_count": 0,
                "dlq_name": common.CLOUDFLARE_QUEUE_DLQ_MAP[q],
                "dlq_backlog_count": 0,
            }

    out = tmp_path / "f_badq.json"
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="delivery_paused readback"):
        fz.run_freeze_writes(
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
            kv_put=kv.__setitem__,
            kv_get=kv.get,
            writer_probes=r4.QUIET,
            queue_delivery_controller=_BadReadbackQCtrl(),
            write_activity_probe_fn=lambda: "wm:0",
            quiet_write_window_sec=60.0,
            sleeper=lambda _s: None,
            out_path=out,
        )
    assert json.loads(out.read_text(encoding="utf-8"))["status"] == "FREEZE_INCOMPLETE"


def test_spec85_unfreeze_resumes_queues_alerts_on_resume_failure_and_catches_dlq_increase(tmp_path: Path) -> None:
    states = {"evening-chain": "PAUSED"}
    before = {"evening-chain": "ENABLED"}
    freeze_rec = {
        "schema_version": fz.SCHEMA_VERSION,
        "status": "FROZEN_OK",
        "original_job_states": before,
        "paused_write_schedulers": ["evening-chain"],
        "queue_delivery": {
            "dlq_counts_before": {
                "stockvision-update-queue-dlq": 1,
                "stockvision-news-queue-dlq": 0,
            }
        },
    }

    # Case 1: Queue resume failure -> alerts Wei + UNFREEZE_INCOMPLETE!
    alerts_1: list[dict[str, Any]] = []

    class _FailResumeQCtrl(r4._FakeQCtrl):
        def resume_delivery(self, q: str) -> None:
            raise RuntimeError(f"wrangler failed for {q}")

    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_QUEUE_RESUME_FAILED"):
        fz.run_unfreeze_writes(
            freeze_receipt=freeze_rec,
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
            queue_delivery_controller=_FailResumeQCtrl(),
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            alert_fn=lambda p: alerts_1.append(dict(p)),
            sleeper=lambda _s: None,
            now_utc=common.parse_utc_iso("2027-01-10T04:00:00Z"),
            out_path=tmp_path / "u_fail.json",
        )
    assert len(alerts_1) == 1 and alerts_1[0]["queue_resume_failed"] is True

    # Case 2: DLQ delta > 0 -> alerts Wei, lists exact replay queue, writes UNFREEZE_DLQ_INCREASED!
    states["evening-chain"] = "PAUSED"
    alerts_2: list[dict[str, Any]] = []

    class _DlqGrowQCtrl(r4._FakeQCtrl):
        def read_delivery_status(self, q: str) -> dict[str, Any]:
            st = super().read_delivery_status(q)
            st["dlq_backlog_count"] = 3 if q == "stockvision-update-queue" else 0
            return st

    dlq_out = tmp_path / "u_dlq.json"
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_DLQ_INCREASED"):
        fz.run_unfreeze_writes(
            freeze_receipt=freeze_rec,
            target="prod",
            apply=True,
            go=True,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
            queue_delivery_controller=_DlqGrowQCtrl(),
            verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
            alert_fn=lambda p: alerts_2.append(dict(p)),
            sleeper=lambda _s: None,
            now_utc=common.parse_utc_iso("2027-01-10T04:00:00Z"),
            out_path=dlq_out,
        )
    assert len(alerts_2) == 1
    doc = json.loads(dlq_out.read_text(encoding="utf-8"))
    assert doc["status"] == "UNFREEZE_DLQ_INCREASED"
    assert doc["queue_delivery_resume"]["dlq_delta_zero"] is False
    assert doc["queue_delivery_resume"]["dlq_queues_to_replay"] == [
        {"queue": "stockvision-update-queue", "dlq": "stockvision-update-queue-dlq", "delta": 2}
    ]


def test_cloudflare_queue_delivery_controller_commands_and_readback() -> None:
    cmds: list[list[str]] = []
    paused_state = {"stockvision-update-queue": False, "stockvision-news-queue": False}

    def _runner(cmd: Any) -> tuple[int, str, str]:
        cmds.append(list(cmd))
        if cmd[3] == "pause-delivery":
            paused_state[cmd[4]] = True
        elif cmd[3] == "resume-delivery":
            paused_state[cmd[4]] = False
        return 0, "ok", ""

    def _opener(req: Any, timeout: int = 30) -> Any:
        assert req.get_header("User-agent") == fz.HTTP_USER_AGENT
        u = req.full_url
        if u.endswith("/queues"):
            return _Resp(
                {
                    "success": True,
                    "result": [
                        {"queue_id": "q1", "queue_name": "stockvision-update-queue"},
                        {"queue_id": "q1d", "queue_name": "stockvision-update-queue-dlq"},
                        {"queue_id": "q2", "queue_name": "stockvision-news-queue"},
                        {"queue_id": "q2d", "queue_name": "stockvision-news-queue-dlq"},
                    ],
                }
            )
        if u.endswith("/queues/q1"):
            return _Resp({"success": True, "result": {"settings": {"delivery_paused": paused_state["stockvision-update-queue"]}}})
        if u.endswith("/queues/q2"):
            return _Resp({"success": True, "result": {"settings": {"delivery_paused": paused_state["stockvision-news-queue"]}}})
        if u.endswith("/metrics"):
            return _Resp({"success": True, "result": {"backlog_count": 4 if "/q1/" in u else 0}})
        raise AssertionError(f"unexpected url: {u}")

    ctrl = fz.CloudflareQueueDeliveryController(account_id="a" * 32, api_token="t", cmd_runner=_runner, opener=_opener)
    ctrl.pause_delivery("stockvision-update-queue")
    st = ctrl.read_delivery_status("stockvision-update-queue")
    assert st["delivery_paused"] is True and st["backlog_count"] == 4 and st["dlq_backlog_count"] == 0
    ctrl.resume_delivery("stockvision-update-queue")
    assert ctrl.read_delivery_status("stockvision-update-queue")["delivery_paused"] is False
    assert cmds == [
        ["npx", "wrangler", "queues", "pause-delivery", "stockvision-update-queue"],
        ["npx", "wrangler", "queues", "resume-delivery", "stockvision-update-queue"],
    ]


# ── SA #3 & CR r5 C.1: Formal DB Health Check (`p5_prior_day_health_check.py`) ──


def test_sa3_prior_day_health_check_go_and_every_single_check_failure_is_nogo(tmp_path: Path, rdir: Path) -> None:  # noqa: F811
    all_pg_checks = {k: {"ok": True} for k in health_chk.REQUIRED_HEALTH_CHECKS if k != "cloudsql_backup_and_pitr"}
    good_csql = lambda _cmd: (0, json.dumps({"settings": {"backupConfiguration": {"enabled": True, "pointInTimeRecoveryEnabled": True}}}), "")  # noqa: E731

    out = rdir / "prior_day_receipt.json"
    rec = health_chk.run_prior_day_health_check(
        target="formal",
        trading_date="2026-12-25",
        pg_checks_fn=lambda: dict(all_pg_checks),
        cloudsql_cmd_runner=good_csql,
        out_path=out,
    )
    assert rec["verdict"] == "GO" and rec["failures"] == 0
    assert (rdir / "prior_day_raw.json").is_file()
    # Verifier accepts the generated receipt + paired raw file cleanly!
    assert _gates(rdir)["verdict"] == "GO"

    # Failing ANY single one of the 9 checks -> NO_GO + fails verify_cutover Gate 6!
    for check_name in health_chk.REQUIRED_HEALTH_CHECKS:
        if check_name == "cloudsql_backup_and_pitr":
            bad_rec = health_chk.run_prior_day_health_check(
                target="formal",
                trading_date="2026-12-25",
                pg_checks_fn=lambda: dict(all_pg_checks),
                cloudsql_cmd_runner=lambda _c: (0, json.dumps({"settings": {"backupConfiguration": {"enabled": True, "pointInTimeRecoveryEnabled": False}}}), ""),
                out_path=out,
            )
        else:
            bad_map = {**all_pg_checks, check_name: {"ok": False, "error": "simulated_fail"}}
            bad_rec = health_chk.run_prior_day_health_check(
                target="formal",
                trading_date="2026-12-25",
                pg_checks_fn=lambda bm=bad_map: dict(bm),
                cloudsql_cmd_runner=good_csql,
                out_path=out,
            )
        assert bad_rec["verdict"] == "NO_GO" and bad_rec["failures"] == 1
        assert bad_rec["failed_checks"] == [check_name]
        assert _gates(rdir)["failing_gates"] == ["prior_trading_day_clean"]

    # Unreadable/missing check -> NO_GO!
    missing_rec = health_chk.run_prior_day_health_check(
        target="formal",
        trading_date="2026-12-25",
        pg_checks_fn=lambda: {k: v for k, v in all_pg_checks.items() if k != "autovacuum_enabled"},
        cloudsql_cmd_runner=good_csql,
        out_path=out,
    )
    assert missing_rec["verdict"] == "NO_GO" and "autovacuum_enabled" in missing_rec["failed_checks"]


def test_sa3_prior_day_health_cli_refuses_formal_without_proxy_port(capsys: pytest.CaptureFixture[str]) -> None:
    rc = health_chk.main(["--target", "formal", "--pg-dsn", "host=127.0.0.1 dbname=sv_test_1"])
    assert rc == 2 and "formal-proxy-port" in capsys.readouterr().err


# ── SA #4: R4 Receipt Day-by-Day Taiwan Trading Calendar Check ──


def test_sa4_r4_receipt_enforces_every_taiwan_trading_day_in_window(tmp_path: Path) -> None:
    expected = common.trading_days_in_window("2026-12-24", "2027-01-08")
    # 2026-12-25 (Constitution Day) & 2027-01-01 (New Year) + weekends are excluded -> exactly 10 trading days!
    assert expected == [
        "2026-12-24",
        "2026-12-28",
        "2026-12-29",
        "2026-12-30",
        "2026-12-31",
        "2027-01-04",
        "2027-01-05",
        "2027-01-06",
        "2027-01-07",
        "2027-01-08",
    ]
    req = common.load_r4_required_tables()
    full_tables = {f"{dom}.{tbl}": 1 for dom, tbls in req.items() for tbl in tbls}
    f = tmp_path / "r4.json"
    # Structured list-of-dicts format with required tables & integer counts passes when all 10 trading days are present.
    f.write_text(
        json.dumps({"data_source": "d1", "daily_receipts": [{"trading_date": d, "ok": True, "tables": dict(full_tables)} for d in expected]}),
        encoding="utf-8",
    )
    sha = hashlib.sha256(f.read_bytes()).hexdigest()
    assert switch_mod.check_r4_d1_receipt(f, sha, ("2026-12-24", "2027-01-08")) == sha

    # Missing ANY single trading day MUST fail closed and name the missing day!
    for drop_day in expected:
        partial = {d: {"trading_date": d, "ok": True, "tables": dict(full_tables)} for d in expected if d != drop_day}
        f.write_text(json.dumps({"days": partial}), encoding="utf-8")
        psha = hashlib.sha256(f.read_bytes()).hexdigest()
        with pytest.raises(switch_mod.CutoverGateNotGoError, match=drop_day):
            switch_mod.check_r4_d1_receipt(f, psha, ("2026-12-24", "2027-01-08"))

    # Ad-hoc KV holiday closure (`holiday:2026-12-30`) is respected cleanly!
    partial_no_30 = {d: {"trading_date": d, "ok": True, "tables": dict(full_tables)} for d in expected if d != "2026-12-30"}
    f.write_text(json.dumps({"data_source": "d1", "days": partial_no_30}), encoding="utf-8")
    psha30 = hashlib.sha256(f.read_bytes()).hexdigest()
    assert (
        switch_mod.check_r4_d1_receipt(
            f,
            psha30,
            ("2026-12-24", "2027-01-08"),
            read_holiday=lambda k: "typhoon" if k == "holiday:2026-12-30" else None,
        )
        == psha30
    )


# ── SA #5: Worker `pg_routing.kv_fallback` boolean check before rollback ──


@pytest.mark.parametrize("worker", ["main", "mon"])
@pytest.mark.parametrize("bad_state", [None, {}, {"kv_fallback": True}, {"kv_fallback": "false"}, {"kv_fallback": 0}, {"kv_fallback": None}])
def test_sa5_worker_kv_fallback_must_be_boolean_false_on_both_workers(worker: str, bad_state: dict[str, Any] | None) -> None:
    good = {"pg_routing": {"strict": True, "hyperdrive_bound": True, "kv_fallback": False}}
    bodies: dict[str, Any] = {"main": good, "mon": good}
    check = fz.build_prod_kv_fallback_removed_check(
        worker_health_url="https://main.invalid/api/health",
        monitoring_status_url="https://mon.invalid/v1/cicd/status",
        opener=lambda req, timeout=30: _Resp(bodies[req.host.split(".")[0]]),
        cloud_run_check=lambda: None,
    )
    check()
    bodies[worker] = {} if bad_state is None else {"pg_routing": bad_state}
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="kv_fallback"):
        check()


# ── SA #6: Cloud Run Job `strict` exempt list with mandatory reasons ──


def test_sa6_cloud_run_strict_exempt_jobs_requires_reason_and_never_exempts_controller() -> None:
    pod = lambda env: {"containers": [{"env": [{"name": k, "value": v} for k, v in env.items()]}]}  # noqa: E731
    on = {"DB_ROUTING_STRICT": "true"}
    off: dict[str, str] = {}

    def _run(cmd: Any) -> tuple[int, str, str]:
        if cmd[2] == "services":
            return 0, json.dumps({"spec": {"template": {"spec": pod(on)}}}), ""
        return 0, json.dumps(
            [
                {"metadata": {"name": "db-job"}, "spec": {"template": {"spec": {"template": {"spec": pod(on)}}}}},
                {"metadata": {"name": "non-db-static-job"}, "spec": {"template": {"spec": {"template": {"spec": pod(off)}}}}},
            ]
        ), ""

    # Without exemption -> fails on non-db-static-job
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="job:non-db-static-job"):
        fz.assert_cloud_run_strict(cmd_runner=_run)
    # With valid reason -> passes!
    fz.assert_cloud_run_strict(cmd_runner=_run, exempt_jobs={"non-db-static-job": "Uploads static GCS assets only; zero DB access"})
    # Blank reason -> refused!
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="missing_reason"):
        fz.assert_cloud_run_strict(cmd_runner=_run, exempt_jobs={"non-db-static-job": "   "})
    # Attempting to exempt controller service -> refused!
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="invalid_job"):
        fz.assert_cloud_run_strict(cmd_runner=_run, exempt_jobs={"service:ml-controller": "cannot exempt controller"})


# ── CR r5 C.2: Real Wei Discord alert notifier ──


def test_c2_send_wei_alert_discord_posts_redacted_embed_and_falls_back_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("STOCKVISION_ALERT_WEBHOOK_URL", raising=False)
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    fallback = fz.send_wei_alert_discord({"status": "FREEZE_INCOMPLETE", "error": "timeout"})
    assert fallback["delivered"] is False and fallback["channel"] == "stderr_only"

    seen: list[Any] = []
    secret_url = "https://discord.com/api/webhooks/123456789012/super-secret-token"
    res = fz.send_wei_alert_discord(
        {"status": "FREEZE_INCOMPLETE", "error": f"failed calling {secret_url}", "target": "prod", "escalate_to": "Wei"},
        webhook_url=secret_url,
        opener=lambda req, timeout=15: (seen.append(req), _Resp({}, status=204))[1],
    )
    assert res["delivered"] is True and res["channel"] == "discord"
    assert len(seen) == 1
    assert seen[0].get_header("User-agent") == fz.HTTP_USER_AGENT
    assert secret_url not in seen[0].data.decode("utf-8")


# ── SA #7: Missed mutation test (`recorded_pks_count` cache check in p5_pg_to_d1_backfill.py:2186) ──


def test_sa7_unindexed_cache_invalidates_when_recorded_pks_count_differs(tmp_path: Path) -> None:
    """Kills the exact missed mutation on `cached.get('recorded_pks_count') == len(recorded_pks)`!

    When everything else in the cache matches (`pg_dates_used`, `archived_pks_count`, `had_r2_pointer_alignment`),
    a different `recorded_pks_count` MUST invalidate the cache and trigger a fresh D1 scan!
    """
    con = sqlite3.connect(tmp_path / "market.sqlite")
    con.execute("CREATE TABLE unidx_t (id TEXT PRIMARY KEY, trade_date TEXT, val INT)")
    con.executemany(
        "INSERT INTO unidx_t VALUES (?, ?, ?)",
        [("r1", "2026-12-28", 10), ("r2", "2026-12-28", 999)],  # r2 has unrecorded diff vs PG (val=20)!
    )
    con.commit()
    con.close()

    class _FakePgCur:
        def __init__(self) -> None:
            self._rows: list[Any] = []

        def execute(self, sql: str, params: Any = None) -> None:
            s = " ".join(sql.split()).lower()
            if "information_schema.columns" in s:
                self._rows = [("text",)]
            elif "select distinct" in s:
                self._rows = [("2026-12-28",)]
            else:
                self._rows = [("r1", "2026-12-28", 10), ("r2", "2026-12-28", 20)]

        def fetchone(self) -> Any:
            return self._rows[0] if self._rows else None

        def fetchall(self) -> list[Any]:
            return list(self._rows)

    cols = ["id", "trade_date", "val"]
    # Build a stale cache computed when recorded_pks had 0 rows (digest matches PG's unrecorded set if r1 was excluded?
    # Better: digest matches PG's unrecorded rows {r2: 20} so IF stale cache were reused it would FALSELY report 0 diffs!)
    _, pg_unrec_sha = common.compute_canonical_table_digest(cols, [["r2", "2026-12-28", 20]])
    stale_cache = {
        "pg_dates_used": ["2026-12-28"],
        "recent_dates": ["2026-12-28"],
        "d1_cnt": 1,
        "d1_sha": pg_unrec_sha,
        "recorded_pks_count": 0,  # DIFFERS from current len(recorded_pks) == 1!
        "archived_pks_count": 0,
        "had_r2_pointer_alignment": False,
        "mode_label": "count_and_recent_5_trading_days_hash_pre_flip",
    }

    backend = backfill.SqliteD1BatchWriter(tmp_path)
    stats: dict[str, Any] = {}
    try:
        diffs, _ = backfill._verify_count_and_recent_5_days_unrecorded_diffs(
            p_cur=_FakePgCur(),
            backend=backend,
            domain="market",
            table="unidx_t",
            cols=cols,
            pk_cols=["id"],
            date_col="trade_date",
            pg_total_count=2,
            d1_total_count=2,
            pg_recorded_non_archive_count=1,
            pg_archive_total_count=0,
            d1_recorded_present_count=1,
            d1_archive_total_count=0,
            d1_unrecorded_arch_present_count=0,
            recorded_pks={("r1",)},  # len == 1 != stale_cache["recorded_pks_count"] (0)!
            archived_pks=set(),
            d1_recent_dates=(),
            date_col_indexed=False,
            unindexed_cache_entry=stale_cache,
            unindexed_scan_stats_out=stats,
        )
    finally:
        backend.close_all()

    assert stats.get("executed") == 1, "Cache MUST be invalidated when recorded_pks_count differs!"
    assert stats.get("rows_read") == 2
    assert any(d.get("reason") == "unrecorded_recent_5_trading_days_hash_mismatch" for d in diffs), (
        "Fresh scan MUST detect the real unrecorded value diff on r2!"
    )

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
