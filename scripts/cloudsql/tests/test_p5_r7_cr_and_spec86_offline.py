"""Card #958 (PR #981 CR r7 + SPEC §8.6 v3) comprehensive offline regression & mutation tests."""
from __future__ import annotations

import datetime as dt
import hashlib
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
import p5_r4_d1_counts_collect as r4_collect  # noqa: E402
import p5_rollback_to_d1 as rollback_mod  # noqa: E402
import p5_verify_cutover as verify_cutover  # noqa: E402
import pg_native_routing_switch as switch_mod  # noqa: E402
import test_p5_r4_cr_d_and_sa_offline as r4  # noqa: E402

SAT_1000_TW_UTC = dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=dt.timezone.utc)
MON_1000_TW_UTC = dt.datetime(2027, 1, 11, 2, 0, 0, tzinfo=dt.timezone.utc)
MON_1400_TW_UTC = dt.datetime(2027, 1, 11, 6, 0, 0, tzinfo=dt.timezone.utc)
MON_1900_TW_UTC = dt.datetime(2027, 1, 11, 11, 0, 0, tzinfo=dt.timezone.utc)
TUE_1400_TW_UTC = dt.datetime(2027, 1, 12, 6, 0, 0, tzinfo=dt.timezone.utc)


def _raw_registry_check(
    *,
    ok: bool = True,
    errors: list[str] | None = None,
    overrides: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    by_dom: dict[str, dict[str, Any]] = {}
    for d in common.CUTOVER_DOMAIN_ORDER:
        by_dom[d] = {
            "total": 10,
            "registered": 10,
            "exempt": 0,
            "missing": 0,
            "shared_missing": 0,
            "effective_missing": 0,
            "locked_writes": 0,
            "missing_statements": [],
            "shared_missing_statements": [],
            "exempt_statements": [],
            "locked_write_statements": [],
        }
    for d, upd in (overrides or {}).items():
        by_dom[d].update(upd)
    return {
        "ok": ok,
        "errors": list(errors or []),
        "inventory": {"by_domain": by_dom},
    }


def _freeze_rec(**kw: Any) -> dict[str, Any]:
    return {
        "schema_version": fz.SCHEMA_VERSION,
        "status": "FROZEN_OK",
        "freeze_started_at_utc": "2027-01-09T02:00:00Z",
        "t0_utc": "2027-01-09T02:05:00Z",
        "pre_freeze_routing": {d: "d1_only" for d in common.CUTOVER_DOMAIN_ORDER},
        "original_job_states": {
            "evening-chain": "ENABLED",
            "intraday-check": "ENABLED",
            "intraday-check-close-window": "ENABLED",
            "eod-exit": "ENABLED",
            "weekly-cleanup": "ENABLED",
        },
        "paused_write_schedulers": [
            "evening-chain",
            "intraday-check",
            "intraday-check-close-window",
            "eod-exit",
            "weekly-cleanup",
        ],
        "queue_delivery": {
            "dlq_counts_before": dict.fromkeys(common.CLOUDFLARE_QUEUE_DLQ_MAP.values(), 0),
        },
        **kw,
    }


# ── A1: Post-cutover formal unfreeze MUST refuse without PG conn & write receipt on PG conn failure ──


def test_a1_prod_post_cutover_unfreeze_without_pg_dsn_is_refused_and_writes_receipt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PG_DSN", raising=False)
    monkeypatch.delenv("CLOUDSQL_PG_DSN", raising=False)
    kv = {common.ROUTING_KEY_PREFIX + d: json.dumps({"mode": "pg_only"}) for d in common.CUTOVER_DOMAIN_ORDER}
    states = {j: "PAUSED" for j in _freeze_rec()["original_job_states"]}
    out = tmp_path / "unfreeze_no_pg.json"
    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_REQUIRED_MIGRATIONS_MISSING"):
        fz.run_unfreeze_writes(
            freeze_receipt=_freeze_rec(),
            target="prod",
            apply=True,
            go=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
            queue_delivery_controller=r4._FakeQCtrl(),
            sleeper=lambda _s: None,
            now_utc=SAT_1000_TW_UTC,
            out_path=out,
        )
    rec = json.loads(out.read_text(encoding="utf-8"))
    assert rec["status"] == "UNFREEZE_REQUIRED_MIGRATIONS_MISSING"
    assert rec["cutover_migrations_check"]["ok"] is False
    assert all(s == "PAUSED" for s in states.values())


def test_a1_prod_post_cutover_unfreeze_pg_connect_error_writes_receipt_and_stays_frozen(tmp_path: Path) -> None:
    kv = {common.ROUTING_KEY_PREFIX + d: json.dumps({"mode": "pg_only"}) for d in common.CUTOVER_DOMAIN_ORDER}
    states = {j: "PAUSED" for j in _freeze_rec()["original_job_states"]}
    out = tmp_path / "unfreeze_pg_err.json"

    def _boom() -> dict[str, Any]:
        raise ConnectionRefusedError("could not connect to server: password=secret_pw")

    with pytest.raises(fz.UnfreezeError, match="UNFREEZE_REQUIRED_MIGRATIONS_MISSING"):
        fz.run_unfreeze_writes(
            freeze_receipt=_freeze_rec(),
            target="prod",
            apply=True,
            go=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            list_scheduler_states_fn=lambda: dict(states),
            resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
            queue_delivery_controller=r4._FakeQCtrl(),
            verify_cutover_migrations_fn=_boom,
            sleeper=lambda _s: None,
            now_utc=SAT_1000_TW_UTC,
            out_path=out,
        )
    rec = json.loads(out.read_text(encoding="utf-8"))
    assert rec["status"] == "UNFREEZE_REQUIRED_MIGRATIONS_MISSING"
    assert "secret_pw" not in out.read_text(encoding="utf-8")
    assert all(s == "PAUSED" for s in states.values())


def test_a1_all_d1_unfreeze_skips_pg_check_and_success_pg_unfreeze_records_check(tmp_path: Path) -> None:
    # All-D1 unfreeze works even without PG connection (so PG outage never blocks rollback unfreeze).
    kv_d1 = {common.ROUTING_KEY_PREFIX + d: json.dumps({"mode": "d1_only"}) for d in common.CUTOVER_DOMAIN_ORDER}
    states = {j: "PAUSED" for j in _freeze_rec()["original_job_states"]}
    rec_d1 = fz.run_unfreeze_writes(
        freeze_receipt=_freeze_rec(),
        target="prod",
        apply=True,
        go=True,
        kv_get=kv_d1.get,
        kv_put=kv_d1.__setitem__,
        list_scheduler_states_fn=lambda: dict(states),
        resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
        queue_delivery_controller=r4._FakeQCtrl(),
        sleeper=lambda _s: None,
        now_utc=SAT_1000_TW_UTC,
        out_path=tmp_path / "u_d1.json",
    )
    assert rec_d1["status"] == "UNFROZEN_OK"
    assert rec_d1["cutover_migrations_check"] is None

    # Formal PG unfreeze with passing check records cutover_migrations_check in receipt.
    kv_pg = {common.ROUTING_KEY_PREFIX + d: json.dumps({"mode": "pg_only"}) for d in common.CUTOVER_DOMAIN_ORDER}
    states2 = {j: "PAUSED" for j in _freeze_rec()["original_job_states"]}
    rec_pg = fz.run_unfreeze_writes(
        freeze_receipt=_freeze_rec(),
        target="prod",
        apply=True,
        go=True,
        kv_get=kv_pg.get,
        kv_put=kv_pg.__setitem__,
        list_scheduler_states_fn=lambda: dict(states2),
        resume_fn=lambda j: states2.__setitem__(j, "ENABLED"),
        queue_delivery_controller=r4._FakeQCtrl(),
        verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
        sleeper=lambda _s: None,
        now_utc=SAT_1000_TW_UTC,
        out_path=tmp_path / "u_pg.json",
    )
    assert rec_pg["status"] == "UNFROZEN_OK"
    assert rec_pg["cutover_migrations_check"]["ok"] is True


# ── A3: Gate 3 raw --check JSON + locked_writes + effective_missing + proof SHA + paper readiness ──


def test_a3_gate3_rejects_hand_filled_and_nonzero_locked_writes_or_effective_missing() -> None:
    # 1) Hand-filled registry_missing_by_domain without raw --check JSON is REFUSED.
    ev_hand = {"registry_missing_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER}}
    res_hand = verify_cutover.evaluate_cutover_gates(evidence=ev_hand)
    assert res_hand["gates"]["registry_missing"]["ok"] is False

    # 2) Raw --check JSON with ok: False or errors non-empty is REFUSED.
    ev_err = {"registry_check_raw": _raw_registry_check(ok=False, errors=["some_err"])}
    res_err = verify_cutover.evaluate_cutover_gates(evidence=ev_err)
    assert res_err["gates"]["registry_missing"]["ok"] is False

    # 3) Non-zero locked_writes on paper is REFUSED.
    ev_lock = {"registry_check_raw": _raw_registry_check(overrides={"paper": {"locked_writes": 1}})}
    res_lock = verify_cutover.evaluate_cutover_gates(evidence=ev_lock)
    assert res_lock["gates"]["registry_missing"]["ok"] is False

    # 4) Non-zero effective_missing with matching (id, sql_sha) proof PASSES; mismatched SHA FAILS!
    sha_good = "a" * 64
    sha_bad = "b" * 64
    raw_with_1 = _raw_registry_check(
        overrides={
            "ops": {
                "effective_missing": 1,
                "missing_statements": [{"statement_key": "ops:read:deadbeef", "sql_sha256": sha_good}],
            }
        }
    )
    res_bad_sha = verify_cutover.evaluate_cutover_gates(
        evidence={
            "registry_check_raw": raw_with_1,
            "registry_unreachable_proof": {
                "statements": [{"statement_key": "ops:read:deadbeef", "sql_sha256": sha_bad, "domain": "ops"}]
            },
        }
    )
    assert res_bad_sha["gates"]["registry_missing"]["ok"] is False

    w5_go = {
        "cutover_verdict": "GO",
        "domain_verdicts": {d: "GO" for d in common.CUTOVER_DOMAIN_ORDER},
        "unexplained_diffs_by_domain": {d: 0 for d in common.CUTOVER_DOMAIN_ORDER},
    }
    res_good_sha = verify_cutover.evaluate_cutover_gates(
        evidence={
            "registry_check_raw": raw_with_1,
            "registry_unreachable_proof": {
                "statements": [{"statement_key": "ops:read:deadbeef", "sql_sha256": sha_good, "domain": "ops"}]
            },
            "w5_e2e_parity_3day": w5_go,
        }
    )
    assert res_good_sha["gates"]["registry_missing"]["ok"] is True
    assert res_good_sha["gates"]["registry_missing"]["paper_cutover_readiness"]["ready"] is True


# ── A4 + B4 + B5 + C1: R4 receipt strict checks + read-only D1 counts collector with EXPLAIN gate ──


def _valid_r4_tables(snapshots: int = 1) -> dict[str, dict[str, int]]:
    req = common.load_r4_required_tables()
    return {
        dom: {tbl: (snapshots if (dom, tbl) == ("paper", "paper_daily_snapshots") else 2) for tbl in tbls}
        for dom, tbls in req.items()
    }


def test_a4_b4_b5_r4_receipt_rejects_not_received_duplicate_dates_pg_source_and_zero_snapshots(tmp_path: Path) -> None:
    assert not hasattr(switch_mod, "_extract_r4_covered_dates"), "B4: dead helper must be removed"

    def _write(name: str, obj: dict[str, Any]) -> tuple[Path, str]:
        p = tmp_path / name
        raw = json.dumps(obj).encode("utf-8")
        p.write_bytes(raw)
        return p, hashlib.sha256(raw).hexdigest()

    # 1) Top-level collection_status = not_received -> REFUSED
    p1, s1 = _write("r1.json", {
        "collection_status": "not_received",
        "data_source": "d1",
        "days": [{"date": "2027-01-05", "data_source": "d1", "tables": _valid_r4_tables()}],
    })
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="collection_status"):
        switch_mod.check_r4_d1_receipt(p1, s1, ["2027-01-05", "2027-01-05"])

    # 2) Duplicate date (failed then ok) -> REFUSED
    p2, s2 = _write("r2.json", {
        "collection_status": "ok",
        "data_source": "d1",
        "days": [
            {"date": "2027-01-05", "status": "failed", "data_source": "d1", "tables": _valid_r4_tables()},
            {"date": "2027-01-05", "status": "ok", "data_source": "d1", "tables": _valid_r4_tables()},
        ],
    })
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="duplicate"):
        switch_mod.check_r4_d1_receipt(p2, s2, ["2027-01-05", "2027-01-05"])

    # 3) data_source = pg -> REFUSED
    p3, s3 = _write("r3.json", {
        "collection_status": "ok",
        "data_source": "pg",
        "days": [{"date": "2027-01-05", "data_source": "pg", "tables": _valid_r4_tables()}],
    })
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="data_source"):
        switch_mod.check_r4_d1_receipt(p3, s3, ["2027-01-05", "2027-01-05"])

    # 4) B5: paper_daily_snapshots == 0 -> REFUSED
    p4, s4 = _write("r4.json", {
        "collection_status": "ok",
        "data_source": "d1",
        "days": [{"date": "2027-01-05", "data_source": "d1", "tables": _valid_r4_tables(snapshots=0)}],
    })
    with pytest.raises(switch_mod.CutoverGateNotGoError, match="zero_count_required_positive"):
        switch_mod.check_r4_d1_receipt(p4, s4, ["2027-01-05", "2027-01-05"])


def test_c1_r4_d1_counts_collector_uses_indexes_only_and_passes_switch_validator(tmp_path: Path) -> None:
    sdir = tmp_path / "d1"
    sdir.mkdir()
    for dom in ("paper", "ops", "execution"):
        c = sqlite3.connect(sdir / f"{dom}.sqlite")
        c.executescript((common.REPO_ROOT / "worker" / "domain-schemas" / f"{dom}.sql").read_text(encoding="utf-8"))
        if dom == "paper":
            c.execute("INSERT INTO paper_accounts (id, cash, initial_cash) VALUES (1, 100000, 100000)")
            c.execute("INSERT INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct) VALUES (1, '2027-01-05', 100000, 0, 100000, 0, 0)")
            c.execute("INSERT INTO paper_daily_snapshots (account_id, date, cash, positions_value, total_value, pnl, pnl_pct) VALUES (1, '2027-01-06', 100000, 0, 100000, 0, 0)")
            c.execute("INSERT INTO pending_buy_runs (id, trade_date, status, debate_status, created_at, updated_at) VALUES (1, '2027-01-05', 'ready', 'done', '2027-01-05', '2027-01-05')")
            c.execute("INSERT INTO pending_buy_items (run_id, symbol, name, signal, confidence, ml_entry_price, created_at, updated_at) VALUES (1, '2330', 'TSMC', 'BUY', 0.9, 100, '2027-01-05', '2027-01-05')")
        elif dom == "execution":
            c.executescript(
                """
                CREATE TABLE IF NOT EXISTS live_account_observations_v1 (
                  account_scope TEXT NOT NULL,
                  request_id TEXT NOT NULL,
                  observed_at TEXT NOT NULL,
                  payload_json TEXT NOT NULL,
                  sha256 TEXT NOT NULL,
                  PRIMARY KEY (account_scope, request_id)
                );
                CREATE INDEX IF NOT EXISTS idx_live_obs_scope_obs ON live_account_observations_v1(account_scope, observed_at);
                INSERT INTO live_account_observations_v1 VALUES ('live:sinopac:acct1', 'r1', '2027-01-05T01:00:00Z', '{}', 'abc');
                """
            )
        c.commit()
        c.close()

    out = tmp_path / "r4_counts.json"
    reader = r4_collect.LocalSqliteD1Reader(sdir)
    try:
        rec = r4_collect.collect_r4_d1_daily_counts(
            start_date="2027-01-05",
            end_date="2027-01-06",
            reader=reader,
            out_path=out,
        )
    finally:
        reader.close()
    assert rec["explain_verified"] is True
    assert rec["data_source"] == "d1"
    assert rec["trading_day_count"] == 2
    assert rec["days"][0]["tables"]["paper"]["paper_daily_snapshots"] == 1
    assert rec["days"][0]["tables"]["paper"]["pending_buy_items"] == 1
    assert rec["days"][0]["tables"]["execution"]["live_account_observations_v1"] == 1

    # Mutation: drop index on scheduler_execution_tickets_v1 -> collector MUST fail EXPLAIN check!
    c_ops = sqlite3.connect(sdir / "ops.sqlite")
    c_ops.execute("DROP INDEX idx_scheduler_execution_tickets_business_date")
    c_ops.commit()
    c_ops.close()
    reader2 = r4_collect.LocalSqliteD1Reader(sdir)
    try:
        with pytest.raises(r4_collect.ExplainPlanScanError):
            r4_collect.collect_r4_d1_daily_counts(start_date="2027-01-05", end_date="2027-01-06", reader=reader2)
    finally:
        reader2.close()


# ── D1: SPEC §8.6 v3 ALL 6 rules ──


def test_d1_spec86_weekend_first_and_holiday_error_fails_safe_to_trading_day() -> None:
    # Sat/Sun NEVER query holiday table!
    def _boom(_k: str) -> str | None:
        raise RuntimeError("kv_down")

    assert common.is_tw_trading_day(dt.date(2027, 1, 9), read_holiday=_boom) is False
    assert common.is_tw_trading_day(dt.date(2027, 1, 10), read_holiday=_boom) is False
    # Mon-Fri with holiday error fails safe to True (trading day)!
    assert common.is_tw_trading_day(dt.date(2027, 1, 11), read_holiday=_boom) is True
    # Jan 9 before 07:00 TW refused; >= 07:00 TW allowed!
    with pytest.raises(common.Spec86WindowViolationError, match="07:00"):
        common.assert_operation_start_window_allowed(
            action="freeze",
            now_utc=dt.datetime(2027, 1, 8, 22, 30, 0, tzinfo=dt.timezone.utc),  # 2027-01-09 06:30 TW
        )
    ok_jan9 = common.assert_operation_start_window_allowed(
        action="freeze",
        now_utc=dt.datetime(2027, 1, 8, 23, 0, 0, tzinfo=dt.timezone.utc),  # 2027-01-09 07:00 TW
    )
    assert ok_jan9["ok"] is True


def test_d1_spec86_trading_day_window_enforced_on_all_4_start_points_and_never_unfreeze(tmp_path: Path) -> None:
    kv: dict[str, str] = {}
    # 1) Freeze at Mon 10:00 TW (outside 13:45-18:00) -> REFUSED
    with pytest.raises(common.Spec86WindowViolationError):
        fz.run_freeze_writes(target="local", apply=False, now_utc=MON_1000_TW_UTC)
    # Freeze at Mon 19:00 TW (after 18:00) -> REFUSED
    with pytest.raises(common.Spec86WindowViolationError):
        fz.run_freeze_writes(target="local", apply=False, now_utc=MON_1900_TW_UTC)
    # 2) Rollback at Mon 10:00 TW -> REFUSED; Tue 1/12 14:00 TW -> ALWAYS REFUSED (even with emergency override!)
    with pytest.raises(common.Spec86WindowViolationError):
        rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z", pg_dsn="postgresql://x", kv_get=kv.get, kv_put=kv.__setitem__, now_utc=MON_1000_TW_UTC
        )
    with pytest.raises(common.Spec86WindowViolationError, match="permanently closed"):
        rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z",
            pg_dsn="postgresql://x",
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            now_utc=TUE_1400_TW_UTC,
            emergency_override=True,
            wei_approval_ref="wei-ok",
        )
    # 3) run_switch_routing at Mon 10:00 TW -> REFUSED
    with pytest.raises(common.Spec86WindowViolationError):
        switch_mod.run_switch_routing(
            domains=["core"], mode="d1_only", kv_get=kv.get, kv_put=kv.__setitem__, require_verify_go=False, now_utc=MON_1000_TW_UTC
        )
    # 4) switch_domain_routing (legacy single-domain) at Mon 10:00 TW -> REFUSED
    kv_file = tmp_path / "kv.json"
    res_single = switch_mod.switch_domain_routing(
        domain="core",
        target_mode="d1_only",
        release_ref="sha1",
        kv=switch_mod.FileKVStore(kv_file),
        now_utc=MON_1000_TW_UTC,
    )
    assert res_single["ok"] is False
    assert "SPEC §8.6" in res_single["errors"][0]

    # 5) run_unfreeze_writes at Mon 10:00 TW is NEVER blocked, AND restores sell schedulers FIRST!
    resumed_order: list[str] = []
    states = {j: "PAUSED" for j in _freeze_rec()["original_job_states"]}
    kv_u = {common.ROUTING_KEY_PREFIX + d: '{"mode":"d1_only"}' for d in common.CUTOVER_DOMAIN_ORDER}
    u_rec = fz.run_unfreeze_writes(
        freeze_receipt=_freeze_rec(freeze_started_at_utc="2027-01-11T00:00:00Z", unfreeze_deadline_tw="2027-01-11T12:00:00+08:00"),
        target="prod",
        apply=True,
        go=True,
        kv_get=kv_u.get,
        kv_put=kv_u.__setitem__,
        list_scheduler_states_fn=lambda: dict(states),
        resume_fn=lambda j: (resumed_order.append(j), states.__setitem__(j, "ENABLED")),
        queue_delivery_controller=r4._FakeQCtrl(),
        sleeper=lambda _s: None,
        now_utc=MON_1000_TW_UTC,
        out_path=tmp_path / "u_0800.json",
    )
    assert u_rec["status"] == "UNFROZEN_OK"
    assert resumed_order[:3] == ["intraday-check", "intraday-check-close-window", "eod-exit"]
    assert u_rec["emergency_sell_priority_restored_first"] == ["intraday-check", "intraday-check-close-window", "eod-exit"]


def test_d1_spec86_dynamic_deadline_1_11_and_missed_jobs_excluding_weekly_cleanup(tmp_path: Path) -> None:
    # 1/11 14:00 TW rollback -> unfreeze at 1/11 19:50 TW MUST pass (not fail hardcoded 1/10 20:00)!
    kv = {common.ROUTING_KEY_PREFIX + d: '{"mode":"d1_only"}' for d in common.CUTOVER_DOMAIN_ORDER}
    states = {j: "PAUSED" for j in _freeze_rec()["original_job_states"]}
    u_rec = fz.run_unfreeze_writes(
        freeze_receipt=_freeze_rec(
            freeze_started_at_utc="2027-01-11T06:00:00Z",  # 1/11 14:00 TW
            unfreeze_deadline_tw=None,
        ),
        target="prod",
        apply=True,
        go=True,
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        list_scheduler_states_fn=lambda: dict(states),
        resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
        queue_delivery_controller=r4._FakeQCtrl(),
        sleeper=lambda _s: None,
        now_utc=dt.datetime(2027, 1, 11, 11, 50, 0, tzinfo=dt.timezone.utc),  # 1/11 19:50 TW < 20:00 TW
        out_path=tmp_path / "u_111.json",
    )
    assert u_rec["status"] == "UNFROZEN_OK"
    assert u_rec["restore_deadline_tw"] == "2027-01-11T20:00:00+08:00"
    missed_ids = {m["job_id"] for m in u_rec["missed_jobs_to_backfill"]}
    assert "weekly-cleanup" not in missed_ids


def test_d1_spec86_mid_cutover_abort_restores_all_6_domains_to_pre_freeze_side_and_alerts_wei(tmp_path: Path) -> None:
    # Simulate 1/11 rollback aborted mid-way after 2 domains flipped to d1_only; pre-freeze was pg_only!
    kv = {
        common.ROUTING_KEY_PREFIX + "execution": json.dumps({"mode": "d1_only"}),
        common.ROUTING_KEY_PREFIX + "paper": json.dumps({"mode": "d1_only"}),
        common.ROUTING_KEY_PREFIX + "core": json.dumps({"mode": "pg_only"}),
        common.ROUTING_KEY_PREFIX + "research": json.dumps({"mode": "pg_only"}),
        common.ROUTING_KEY_PREFIX + "market": json.dumps({"mode": "pg_only"}),
        common.ROUTING_KEY_PREFIX + "ops": json.dumps({"mode": "pg_only"}),
        common.ROUTING_STRICT_KEY: "true",
    }
    frz = _freeze_rec(
        freeze_started_at_utc="2027-01-11T06:00:00Z",
        unfreeze_deadline_tw="2027-01-11T20:00:00+08:00",
        pre_freeze_routing={d: "pg_only" for d in common.CUTOVER_DOMAIN_ORDER},
    )
    states = {j: "PAUSED" for j in frz["original_job_states"]}
    alerts: list[dict[str, Any]] = []
    out = tmp_path / "abort.json"
    res = rollback_mod.run_mid_cutover_abort(
        freeze_receipt=frz,
        target="prod",
        apply=True,
        go=True,
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        list_scheduler_states_fn=lambda: dict(states),
        resume_fn=lambda j: states.__setitem__(j, "ENABLED"),
        queue_delivery_controller=r4._FakeQCtrl(),
        freeze_check_fn=lambda: 0,
        worker_pg_ready_fn=lambda: {"ok": True},
        verify_cutover_migrations_fn=lambda: {"ok": True, "missing": [], "mismatched": []},
        post_switch_ttl_wait_sec=120.0,
        sleeper=lambda _s: None,
        alert_fn=lambda payload: (alerts.append(dict(payload)), {"delivered": True})[1],
        now_utc=dt.datetime(2027, 1, 11, 11, 35, 0, tzinfo=dt.timezone.utc),  # 19:35 TW (no expired 2h GO receipt needed!)
        out_path=out,
    )
    assert res["status"] == "MID_CUTOVER_ABORTED_OK"
    assert res["unfreeze_status"] == "UNFROZEN_OK"
    assert len(alerts) == 1
    for d in common.CUTOVER_DOMAIN_ORDER:
        assert json.loads(kv[common.ROUTING_KEY_PREFIX + d])["mode"] == "pg_only"


def test_d1_spec86_rollback_refuses_pg_unreadable_and_unfilled_orders_before_freezing() -> None:
    kv: dict[str, str] = {}
    # 1) PG unreadable BEFORE freeze -> refused, KV untouched!
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="PG unreadable"):
        rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z",
            target="local",
            apply=True,
            pg_dsn="postgresql://127.0.0.1:1/bad",
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            pg_readable_check_fn=lambda: (_ for _ in ()).throw(ConnectionRefusedError("pg_down")),
            now_utc=MON_1400_TW_UTC,
        )
    assert common.WRITE_FREEZE_KV_KEY not in kv

    # 2) Unfilled orders > 0 BEFORE freeze -> refused, KV untouched!
    with pytest.raises(fz.WriteFreezeProbeUnknownError, match="unfilled orders"):
        rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z",
            target="local",
            apply=True,
            pg_dsn="postgresql://127.0.0.1:1/ok",
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            pg_readable_check_fn=lambda: True,
            unfilled_orders_check_fn=lambda: 2,
            now_utc=MON_1400_TW_UTC,
        )
    assert common.WRITE_FREEZE_KV_KEY not in kv


def test_d1_spec86_emergency_early_freeze_writes_emergency_true_only_with_wei_approval(tmp_path: Path) -> None:
    kv: dict[str, str] = {}
    # Without wei_approval_ref -> refused
    with pytest.raises(common.Spec86WindowViolationError, match="wei_approval_ref"):
        fz.run_freeze_writes(
            target="local",
            apply=True,
            kv_get=kv.get,
            kv_put=kv.__setitem__,
            now_utc=MON_1000_TW_UTC,
            emergency_override=True,
        )
    # With wei_approval_ref -> allowed and writes emergency: true into KV!
    states = r4._states()
    rec = fz.run_freeze_writes(
        target="prod",
        apply=True,
        go=True,
        list_scheduler_states_fn=lambda: dict(states),
        pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
        kv_get=kv.get,
        kv_put=kv.__setitem__,
        writer_probes={**r4.QUIET, "cloudflare_queues": lambda: 0},
        queue_delivery_controller=r4._FakeQCtrl(),
        write_activity_probe_fn=lambda: "wm:1",
        quiet_write_window_sec=0.0,
        sleeper=lambda _s: None,
        now_utc=MON_1000_TW_UTC,
        emergency_override=True,
        wei_approval_ref="wei-20270111-1000",
        out_path=tmp_path / "emg.json",
    )
    assert rec["status"] == "FROZEN_OK"
    wf = json.loads(kv[common.WRITE_FREEZE_KV_KEY])
    assert wf["frozen"] is True
    assert wf["emergency"] is True
    assert wf["wei_approval_ref"] == "wei-20270111-1000"


def test_d1_spec86_jan09_3_prerequisites_refuse_when_any_missing() -> None:
    full = {
        "monthly_training_archived": {"ok": True, "bundle_readback_ok": True},
        "release_0108_readback": {"ok": True},
        "mid_cutover_abort_drill": {"ok": True, "receipt_sha256": "a" * 64},
    }
    assert verify_cutover.validate_jan09_cutover_prereqs(full)["ok"] is True
    for drop_key in ("monthly_training_archived", "release_0108_readback", "mid_cutover_abort_drill"):
        bad = {k: v for k, v in full.items() if k != drop_key}
        res = verify_cutover.validate_jan09_cutover_prereqs(bad)
        assert res["ok"] is False
        assert drop_key in res["missing"]


def test_b1_rollback_mid_flip_failure_writes_rollback_incomplete_receipt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CR r7 B1: When KV routing flip fails mid-way during rollback, write ROLLBACK_INCOMPLETE receipt to --out."""
    import p5_pg_to_d1_backfill as backfill

    kv = {common.ROUTING_KEY_PREFIX + d: json.dumps({"mode": "pg_only"}) for d in common.CUTOVER_DOMAIN_ORDER}
    states = r4._states()
    monkeypatch.setattr(
        backfill,
        "run_pg_to_d1_backfill",
        lambda **kw: {
            "reconciliation_diff_count": 0,
            "changelog_mode": True,
            "totals": {},
            "unrecorded_diff_check": "two_phase_pre_flip",
            "unrecorded_diff_verification_modes": {},
        },
    )
    writes = [0]

    def _flaky_put(k: str, v: str) -> None:
        if k.startswith(common.ROUTING_KEY_PREFIX):
            writes[0] += 1
            if writes[0] == 3:
                raise RuntimeError("kv_write_503_on_domain_3")
        kv[k] = v

    out = tmp_path / "rb_b1.json"
    with pytest.raises(RuntimeError, match="SWITCH_INCOMPLETE"):
        rollback_mod.run_rollback_to_d1(
            t0_utc="2027-01-09T02:00:00Z",
            target="local",
            apply=True,
            pg_dsn="postgresql://127.0.0.1:5432/dummy",
            pg_readable_check_fn=lambda: True,
            d1_backend=backfill.SqliteD1BatchWriter(tmp_path),
            kv_get=kv.get,
            kv_put=_flaky_put,
            list_scheduler_states_fn=lambda: dict(states),
            pause_fn=lambda j: states.__setitem__(j, "PAUSED"),
            scheduler_state_file=tmp_path / "sched.json",
            sleeper=lambda _s: None,
            now_utc=SAT_1000_TW_UTC,
            out_path=out,
        )
    assert out.is_file(), "B1: --out MUST contain ROLLBACK_INCOMPLETE receipt on mid-flip failure!"
    rec = json.loads(out.read_text(encoding="utf-8"))
    assert rec["status"] == "ROLLBACK_INCOMPLETE"
    assert rec["freeze_kept_active"] is True
    assert len(rec["flipped_to_d1_domains"]) == 2
    assert len(rec["remaining_pg_domains"]) == 4
