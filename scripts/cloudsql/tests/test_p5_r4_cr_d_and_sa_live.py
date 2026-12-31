"""PR #981 r4 live PG16 tests: CR r3 Must-Fix D (D1, D3) & SA Decisions (#3, #5)."""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
import sys
from pathlib import Path
from typing import Any

import pytest

HERE = Path(__file__).resolve().parent
for p in (HERE, HERE.parent):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as fz  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import test_p5_r2_regressions_live as r2_live  # noqa: E402
from test_p5_r2_regressions_live import d1, imported, q  # noqa: E402,F401

pytestmark = pytest.mark.live_pg
LOG = "sv_compat.p5_cutover_changelog_v1"
T0 = r2_live.T0


@pytest.fixture(autouse=True)
def _cutover_monday(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backfill, "_today_tw", lambda: "2027-01-11")


# ── D1 (live PG): ops.scheduler_execution_tickets_v1 running within 20 min ──


def test_d1_live_pg_worker_running_tickets_probe(imported: dict[str, Any]) -> None:  # noqa: F811
    now = dt.datetime(2027, 1, 11, 2, 0, 0, tzinfo=dt.timezone.utc)
    recent_started = "2027-01-11 01:50:00"  # 10 min ago -> MUST count!
    stale_started = "2027-01-11 01:20:00"  # 40 min ago (> 20m) -> must NOT count!
    q("DELETE FROM ops.scheduler_execution_tickets_v1 WHERE ticket_id LIKE 'tkt-r4-%'")
    try:
        assert fz.probe_worker_running_tickets_pg(pg_dsn=imported["dsn"], now_utc=now) == 0
        q(
            "INSERT INTO ops.scheduler_execution_tickets_v1 "
            "(ticket_id, dedupe_key, root_ticket_id, task, business_date, run_id, attempt_id, "
            " ticket_kind, status, status_authority, payload_checksum, started_at, accepted_at, created_at) "
            "VALUES "
            "('tkt-r4-1', 'dk-1', 'root-1', 'morning', '2027-01-11', 'r1', 'a1', 'physical_root', 'running', 'durable_queue', 'chk', %s, %s, %s), "
            "('tkt-r4-2', 'dk-2', 'root-2', 'morning', '2027-01-11', 'r2', 'a2', 'physical_root', 'running', 'durable_queue', 'chk', %s, %s, %s), "
            "('tkt-r4-3', 'dk-3', 'root-3', 'morning', '2027-01-11', 'r3', 'a3', 'physical_root', 'success', 'durable_queue', 'chk', %s, %s, %s)",
            recent_started,
            recent_started,
            recent_started,
            stale_started,
            stale_started,
            stale_started,
            recent_started,
            recent_started,
            recent_started,
        )
        assert fz.probe_worker_running_tickets_pg(pg_dsn=imported["dsn"], now_utc=now) == 1
        q("UPDATE ops.scheduler_execution_tickets_v1 SET status = 'success' WHERE ticket_id = 'tkt-r4-1'")
        assert fz.probe_worker_running_tickets_pg(pg_dsn=imported["dsn"], now_utc=now) == 0
    finally:
        q("DELETE FROM ops.scheduler_execution_tickets_v1 WHERE ticket_id LIKE 'tkt-r4-%'")
        q(f"TRUNCATE {LOG}")


# ── D3 (live PG + Fake D1 REST): range queries & once-per-freeze unindexed scan guard ──


def test_d3_live_backfill_uses_range_predicates_and_enforces_unindexed_once_guard(
    imported: dict[str, Any], d1: Path, tmp_path: Path, capsys: Any  # noqa: F811
) -> None:
    # Seed one row in an unindexed dated table (`market.concept_mentions` or `core.stocks`? Check `market.theme_signals` is unindexed!)
    ckpt = tmp_path / "ckpt.json"
    rest = r2_live._FakeD1Rest(d1)
    executed_sqls: list[str] = []
    writer = rest.writer()
    orig_opener = writer._opener

    def _spy_opener(req: Any, timeout: int = 90) -> Any:
        payload = json.loads(req.data.decode("utf-8"))
        if "batch" in payload:
            for item in payload["batch"]:
                executed_sqls.append(str(item.get("sql") or ""))
        elif "sql" in payload:
            executed_sqls.append(str(payload.get("sql") or ""))
        return orig_opener(req, timeout=timeout)

    writer._opener = _spy_opener
    rec = backfill.run_pg_to_d1_backfill(
        t0_utc=T0,
        pg_dsn=imported["dsn"],
        d1_backend=writer,
        freeze_active=True,
        checkpoint_file=ckpt,
        apply=True,
    )
    assert rec["status"] == "BACKFILL_OK"
    assert rec["d3_index_scan_audit"]["indexed_range_tables_count"] == 48
    assert rec["d3_index_scan_audit"]["unindexed_scans_executed"] >= 1
    assert rec["d3_index_scan_audit"]["unindexed_scan_once_guard_enforced"] is True

    # For indexed table `theme_signals` (market, indexed on (date, concept, source)), NO substr(CAST(...)) SQL may be sent!
    ts_sqls = [s for s in executed_sqls if "theme_signals" in s]
    assert ts_sqls, "expected queries against theme_signals"
    assert all("substr(CAST(" not in s for s in ts_sqls), f"indexed table used substr(CAST): {ts_sqls}"
    assert any(">=" in s and "<" in s for s in ts_sqls), f"expected range predicate on theme_signals: {ts_sqls}"

    # Verify stderr printed estimated rows for unindexed scan!
    err_out = capsys.readouterr().err
    assert "[D3 unindexed-scan]" in err_out and "estimated_d1_rows_read=" in err_out

    # Resuming with the SAME checkpoint file MUST execute 0 new unindexed D1 full-table scans!
    executed_sqls.clear()
    rec2 = backfill.run_pg_to_d1_backfill(
        t0_utc=T0,
        pg_dsn=imported["dsn"],
        d1_backend=writer,
        freeze_active=True,
        checkpoint_file=ckpt,
        apply=True,
    )
    assert rec2["d3_index_scan_audit"]["unindexed_scans_executed"] == 0
    assert not any("SELECT DISTINCT substr(CAST(" in s for s in executed_sqls)

    # Attempting an unindexed full-table scan in formal/prod mode OUTSIDE write freeze MUST raise!
    with pytest.raises(backfill.UnindexedFullScanForbiddenError, match="active write freeze"):
        backfill.run_pg_to_d1_backfill(
            t0_utc=T0,
            pg_dsn=imported["dsn"],
            d1_backend=r2_live._FakeD1Rest(d1).writer(),
            allow_formal_pg=True,
            freeze_active=False,
            apply=False,
        )


# ── SA #3 (live PG): Pre-unfreeze 0-diff full-table compare blocks unfreeze + 24h audit ignores new D1 rows ──


def test_sa3_pre_unfreeze_full_table_compare_blocks_unfreeze_and_24h_audit_ignores_new_d1_rows(
    imported: dict[str, Any], d1: Path, tmp_path: Path  # noqa: F811
) -> None:
    # Seed 5 recent distinct dates (2027-01-05..2027-01-09) PLUS an OLD row (2027-01-01, strictly outside
    # the top 5 recent trading days!) in BOTH PG & D1, then corrupt ONLY the old PG row without changelog!
    seed_rows = [
        (400001, "2027-01-01", "OLD_SA3", 0.5),
        (400002, "2027-01-05", "D5_SA3", 0.5),
        (400003, "2027-01-06", "D6_SA3", 0.5),
        (400004, "2027-01-07", "D7_SA3", 0.5),
        (400005, "2027-01-08", "D8_SA3", 0.5),
        (400006, "2027-01-09", "D9_SA3", 0.5),
    ]
    conn = sqlite3.connect(d1 / "market.sqlite")
    for rid, day, concept, score in seed_rows:
        conn.execute(
            "INSERT OR REPLACE INTO theme_signals (id, date, concept, source, score, generated_at, created_at) "
            "VALUES (?, ?, ?, 'news', ?, 'x', 'x')",
            (rid, day, concept, score),
        )
        q(
            "INSERT INTO market.theme_signals (id, date, concept, source, score, generated_at, created_at) "
            "VALUES (%s, %s, %s, 'news', %s, 'x', 'x') "
            "ON CONFLICT (id) DO UPDATE SET score = EXCLUDED.score",
            rid,
            day,
            concept,
            score,
        )
    conn.commit()
    conn.close()
    # Introduce unrecorded old-date diff (Step 2 fast count+recent-5-days won't catch it; Step 4B pre-unfreeze MUST!)
    q("UPDATE market.theme_signals SET score = 0.999 WHERE id = 400001")
    q(f"TRUNCATE {LOG}")

    kv: dict[str, str] = {f"db:routing:v1:{dom}": json.dumps({"mode": "pg_only"}) for dom in common.CUTOVER_DOMAIN_ORDER}
    sched_file = tmp_path / "sched.json"
    out_fail = tmp_path / "rb_fail.json"

    try:
        with pytest.raises(backfill.ReconciliationMismatchError, match="pre_unfreeze_full_table_diff_found"):
            rollback_mod.run_rollback_to_d1(
                t0_utc=T0,
                target="local",
                apply=True,
                sqlite_dir=d1,
                pg_dsn=imported["dsn"],
                kv_get=kv.get,
                kv_put=kv.__setitem__,
                scheduler_state_file=sched_file,
                resume_d1_retention=True,
                sleeper=lambda _s: None,
                out_path=out_fail,
            )
        # Schedulers MUST STILL BE PAUSED (unfreeze blocked!) and receipt shows PRE_UNFREEZE_VERIFY_FAILED!
        fail_rec = json.loads(out_fail.read_text(encoding="utf-8"))
        assert fail_rec["status"] == "PRE_UNFREEZE_VERIFY_FAILED"
        assert fail_rec["unfreeze_blocked"] is True
        st_after_fail = json.loads(sched_file.read_text(encoding="utf-8"))
        write_jobs = common.classify_freeze_targets(common.load_scheduler_jobs())["write_schedulers"]
        assert all(st_after_fail["jobs"][j] == "PAUSED" for j in write_jobs), "schedulers were unfrozen despite diff!"

        # Fix the pre-rollback diff -> rollback + Step 4B exact 0-diff PASS + Step 5 unfreeze SUCCEEDS!
        q("UPDATE market.theme_signals SET score = 0.5 WHERE id = 400001")
        q(f"TRUNCATE {LOG}")
        kv_clean: dict[str, str] = {
            f"db:routing:v1:{dom}": json.dumps({"mode": "pg_only"}) for dom in common.CUTOVER_DOMAIN_ORDER
        }
        sched_clean = tmp_path / "sched_clean.json"
        out_ok = tmp_path / "rb_ok.json"
        ok_rec = rollback_mod.run_rollback_to_d1(
            t0_utc=T0,
            target="local",
            apply=True,
            sqlite_dir=d1,
            pg_dsn=imported["dsn"],
            kv_get=kv_clean.get,
            kv_put=kv_clean.__setitem__,
            scheduler_state_file=sched_clean,
            resume_d1_retention=True,
            sleeper=lambda _s: None,
            out_path=out_ok,
        )
        assert ok_rec["status"] == "PASS"
        assert ok_rec["pre_unfreeze_full_table_compare"]["diff_count"] == 0
        assert ok_rec["pre_unfreeze_full_table_compare"]["exact_match"] is True
        assert len(ok_rec["resumed_write_schedulers"]) > 0

        # Now simulate normal post-unfreeze trading writes to D1 (NEW rows written ONLY to D1 after rollback)!
        conn_m = sqlite3.connect(d1 / "market.sqlite")
        conn_m.execute(
            "INSERT INTO theme_signals (id, date, concept, source, score, generated_at, created_at) "
            "VALUES (900001, '2027-01-12', 'POST_ROLLBACK_NEW', 'news', 0.77, 'x', 'x')"
        )
        conn_m.commit()
        conn_m.close()
        conn_c = sqlite3.connect(d1 / "core.sqlite")
        conn_c.execute(
            "INSERT INTO daily_recommendations (id, date, symbol, name, score, rank, reason, created_at) "
            "VALUES (900001, '2027-01-12', '2330', 'TSMC', 0.9, 1, 'post_rb', '2027-01-12 08:00:00')"
        )
        conn_c.commit()
        conn_c.close()

        # 24h post-rollback audit MUST ignore those new D1 rows -> PASS (0 false alerts!) on BOTH SQLite & D1 REST!
        for label, audit in (
            (
                "sqlite",
                backfill.run_post_flip_full_table_audit(
                    domains=("core", "research", "market", "ops"),
                    t0_utc=T0,
                    pg_dsn=imported["dsn"],
                    sqlite_dir=d1,
                    rollback_completed_at_utc="2027-01-11T01:00:00Z",
                    now_utc="2027-01-11T12:00:00Z",
                ),
            ),
            (
                "d1_rest",
                backfill.run_post_flip_full_table_audit(
                    domains=("core", "research", "market", "ops"),
                    t0_utc=T0,
                    pg_dsn=imported["dsn"],
                    d1_backend=r2_live._FakeD1Rest(d1).writer(),
                    rollback_completed_at_utc="2027-01-11T01:00:00Z",
                    now_utc="2027-01-11T12:00:00Z",
                ),
            ),
        ):
            assert audit["status"] == "ADVISORY_OK", f"{label} false alert: {audit}"
            assert audit["advisory_only"] is True
            assert audit["alert_required"] is False
            assert audit["diff_count"] == 0
            assert audit["pre_rollback_rows_only"] is True
            assert audit["post_rollback_new_d1_rows_ignored"] >= 2

        # SA G.1: A pre-rollback row deleted from D1 after unfreeze cannot be distinguished from
        # normal post-rollback cleanup -> listed separately in `unclassifiable_rows`, NOT a failure!
        conn_m2 = sqlite3.connect(d1 / "market.sqlite")
        conn_m2.execute("DELETE FROM theme_signals WHERE id = 400001")
        conn_m2.commit()
        conn_m2.close()
        missing_audit = backfill.run_post_flip_full_table_audit(
            domains=("core", "research", "market", "ops"),
            t0_utc=T0,
            pg_dsn=imported["dsn"],
            sqlite_dir=d1,
            rollback_completed_at_utc="2027-01-11T01:00:00Z",
            now_utc="2027-01-11T12:00:00Z",
        )
        assert missing_audit["status"] == "ADVISORY_OK"
        assert missing_audit["advisory_only"] is True
        assert missing_audit["diff_count"] == 0
        assert missing_audit["unclassifiable_count"] >= 1
        assert any(
            u["reason"] == "unclassifiable_pre_rollback_row_missing_in_d1"
            for u in missing_audit["unclassifiable_rows"]
        )
    finally:
        # Clean up scratch rows so module-scoped fixture stays pristine for subsequent tests.
        q("DELETE FROM market.theme_signals WHERE id BETWEEN 400001 AND 400006")
        q(f"TRUNCATE {LOG}")
        for db_name, sql_del in (
            ("market.sqlite", "DELETE FROM theme_signals WHERE id IN (400001, 400002, 400003, 400004, 400005, 400006, 900001)"),
            ("core.sqlite", "DELETE FROM daily_recommendations WHERE id = 900001"),
        ):
            c = sqlite3.connect(d1 / db_name)
            c.execute(sql_del)
            c.commit()
            c.close()


# ── SA #5 (live PG): Trigger overhead benchmark (<= 0.2 ms/stmt, <= 5.0 s max daily batch, never auto-pass) ──


def test_sa5_trigger_overhead_benchmark_enforces_ms_and_batch_sec_budgets(imported: dict[str, Any]) -> None:  # noqa: F811
    res = export_import.benchmark_changelog_trigger_overhead(
        pg_dsn=imported["dsn"], single_row_stmts=1000, daily_max_batch_stmts=2300, rounds=5
    )
    assert res["ok"] is True, res
    for op in ("single_row_insert", "single_row_upsert"):
        assert res["operations"][op]["overhead_per_stmt_ms"] <= common.TRIGGER_OVERHEAD_MAX_PER_STMT_MS
        assert res["operations"][op]["projected_daily_batch_overhead_sec"] <= common.TRIGGER_OVERHEAD_MAX_DAILY_BATCH_SEC

    # Never auto-pass if threshold is impossible!
    tight = export_import.benchmark_changelog_trigger_overhead(
        pg_dsn=imported["dsn"],
        single_row_stmts=100,
        daily_max_batch_stmts=2300,
        rounds=2,
        max_per_stmt_ms=0.000001,
        max_daily_batch_sec=0.000001,
    )
    # Only assert fail if measured overhead > 0.000001 ms (which is always true on real trigger execution)
    if any(tight["operations"][op]["overhead_per_stmt_ms"] > 0.000001 for op in tight["operations"]):
        assert tight["ok"] is False

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
