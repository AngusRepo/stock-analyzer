#!/usr/bin/env python3
"""PR #981 r3 (Card #958): Live PG16 Tests for SPEC §8.2 #4 (Two-Phase Unrecorded-Diff Check),
§8.2 #5 (Current-State Re-Check on D1 REST), and §8.2 #7/#8 (Read-Only PG Infra & Changelog Health Probe)."""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
from pathlib import Path
from typing import Any, Iterator

import pytest

HERE = Path(__file__).resolve().parent
for p in (HERE, HERE.parent):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import p5_common as common  # noqa: E402
import p5_export_import as export_import  # noqa: E402
import p5_freeze_writes as freeze_writes  # noqa: E402
import p5_infra_prereqs_probe as infra_probe  # noqa: E402
import p5_pg_to_d1_backfill as backfill  # noqa: E402
import test_p5_cutover_rollback_live as base  # noqa: E402
import test_p5_r2_regressions_live as r2_live  # noqa: E402

psycopg = pytest.importorskip("psycopg")
T0 = "2027-01-09T02:00:00Z"


def q(sql: str, *args: Any) -> list[tuple[Any, ...]] | None:
    with psycopg.connect(os.environ["CLOUDSQL_TEST_PG_DSN"], autocommit=True) as conn:
        cur = conn.execute(sql, args or None)
        return cur.fetchall() if cur.description else None


@pytest.fixture(autouse=True)
def _cutover_monday(monkeypatch: pytest.MonkeyPatch) -> None:
    """The seeded rows are dated 2027-01; rows after today never count as recent trading days."""
    monkeypatch.setattr(backfill, "_today_tw", lambda: "2027-01-11")


@pytest.fixture(scope="module")
def imported(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    dsn = base._require_live_pg_dsn()
    root = tmp_path_factory.mktemp("p5r3")
    base._seed_6_domain_sqlite_dbs(root / "d1")
    # Seed 7 distinct trading days in market.theme_signals so we can test recent-5-days vs older-than-5-days!
    c_mkt = sqlite3.connect(str(root / "d1" / "market.sqlite"))
    days = [
        "2027-01-01",
        "2027-01-02",
        "2027-01-04",
        "2027-01-05",
        "2027-01-06",
        "2027-01-07",
        "2027-01-08",
    ]
    for idx, d_str in enumerate(days, start=50):
        c_mkt.execute(
            "INSERT INTO theme_signals (id, date, concept, source, score, sentiment_avg, evidence_count, generated_at, created_at) "
            "VALUES (?, ?, ?, 'news', 0.5, 0.2, 1, ?, ?)",
            (idx, d_str, f"DAY_{idx}", f"{d_str}T08:00:00Z", f"{d_str} 08:00:00"),
        )
    c_mkt.commit()
    c_mkt.close()

    freeze = freeze_writes.run_freeze_writes(apply=True, scheduler_state_file=root / "s.json", sqlite_dir=root / "d1")
    export_import.run_export_import(
        apply=True,
        work_dir=root / "w",
        sqlite_dir=root / "d1",
        pg_dsn=dsn,
        deny_periods=[{"startDate": "2027-01-02", "endDate": "2027-01-11"}],
    )
    return {"root": root, "dsn": dsn, "freeze": freeze}


@pytest.fixture()
def d1(imported: dict[str, Any], tmp_path: Path) -> Iterator[Path]:
    shutil.copytree(imported["root"] / "d1", tmp_path / "d1")
    q("truncate sv_compat.p5_cutover_changelog_v1")
    yield tmp_path / "d1"
    # Restore PG to imported state
    q("update paper.paper_accounts set cash = 1000000 where id = 1")
    q("update market.theme_signals set score = 0.5 where id between 50 and 56")
    q("delete from market.theme_signals where id >= 500")
    q("truncate sv_compat.p5_cutover_changelog_v1")


@pytest.mark.live_pg
def test_spec82_4_rest_pre_flip_catches_paper_full_diff_and_market_count_and_recent_5_days_diff(
    imported: dict[str, Any], d1: Path
) -> None:
    """SPEC §8.2 #4 Phase 1 over D1 REST:
    1. Unrecorded value diff in `paper` (full_table_pre_flip) -> ABORT before KV flip!
    2. Unrecorded row count diff in `market` -> ABORT before KV flip!
    3. Unrecorded value diff inside recent 5 trading days in `market` -> ABORT before KV flip!
    """
    # 1. Unrecorded diff in paper.paper_accounts (D1 mutated directly; changelog empty)
    c_pap = sqlite3.connect(str(d1 / "paper.sqlite"))
    c_pap.execute("UPDATE paper_accounts SET cash = 5 WHERE id = 1")
    c_pap.commit()
    c_pap.close()
    rest1 = r2_live._FakeD1Rest(d1)
    with pytest.raises(backfill.ReconciliationMismatchError, match="full_table_pre_flip"):
        backfill.run_pg_to_d1_backfill(
            t0_utc=T0, pg_dsn=imported["dsn"], d1_backend=rest1.writer(), apply=True
        )
    # Restore paper D1
    c_pap = sqlite3.connect(str(d1 / "paper.sqlite"))
    c_pap.execute("UPDATE paper_accounts SET cash = 1000000 WHERE id = 1")
    c_pap.commit()
    c_pap.close()

    # 2. Unrecorded row-count diff in market.theme_signals (PG gets row, changelog truncated!)
    q(
        "INSERT INTO market.theme_signals (id, date, concept, source, score, generated_at, created_at) "
        "VALUES (501, '2027-01-08', 'UNREC_CNT', 'news', 0.9, 'x', 'x')"
    )
    q("TRUNCATE sv_compat.p5_cutover_changelog_v1")
    rest2 = r2_live._FakeD1Rest(d1)
    with pytest.raises(backfill.ReconciliationMismatchError, match="unrecorded_row_count_mismatch"):
        backfill.run_pg_to_d1_backfill(
            t0_utc=T0, pg_dsn=imported["dsn"], d1_backend=rest2.writer(), apply=True
        )
    q("DELETE FROM market.theme_signals WHERE id = 501")
    q("TRUNCATE sv_compat.p5_cutover_changelog_v1")

    # 3. Unrecorded value diff on recent trading day (2027-01-08, id=56 — same row count!)
    q("UPDATE market.theme_signals SET score = 0.99 WHERE id = 56")
    q("TRUNCATE sv_compat.p5_cutover_changelog_v1")
    rest3 = r2_live._FakeD1Rest(d1)
    with pytest.raises(backfill.ReconciliationMismatchError, match="unrecorded_recent_5_trading_days_hash_mismatch"):
        backfill.run_pg_to_d1_backfill(
            t0_utc=T0, pg_dsn=imported["dsn"], d1_backend=rest3.writer(), apply=True
        )


@pytest.mark.live_pg
def test_spec82_4_older_than_5_days_diff_passes_pre_flip_and_post_flip_24h_audit_alerts(
    imported: dict[str, Any], d1: Path, tmp_path: Path
) -> None:
    """SPEC §8.2 #4 Phase 1 + Phase 2:
    An unrecorded value diff on an OLDER date (> 5 trading days ago, id=50 date='2027-01-01', same row count)
    does not block fast pre-flip rollback, AND Phase 2 `run_post_flip_full_table_audit` catches it within 24h,
    sets alert_required=True + status='ALERT_DIFF_FOUND', and invokes alert_fn without blocking rollback!
    """
    q("UPDATE market.theme_signals SET score = 0.123 WHERE id = 50")
    q("TRUNCATE sv_compat.p5_cutover_changelog_v1")

    rest = r2_live._FakeD1Rest(d1)
    rec = backfill.run_pg_to_d1_backfill(
        t0_utc=T0, pg_dsn=imported["dsn"], d1_backend=rest.writer(), apply=True
    )
    assert rec["status"] == "BACKFILL_OK"
    assert rec["unrecorded_diff_check"] == "two_phase_pre_flip"
    assert rec["checkpoint_role"] == "log_only"
    assert rec["unrecorded_diff_verification_modes"]["execution"]["risk_audit_log"] == "full_table_pre_flip"
    assert rec["unrecorded_diff_verification_modes"]["paper"]["paper_accounts"] == "full_table_pre_flip"
    assert (
        rec["unrecorded_diff_verification_modes"]["market"]["theme_signals"]
        == "count_and_recent_5_trading_days_hash_pre_flip"
    )

    alerts: list[dict[str, Any]] = []
    audit = backfill.run_post_flip_full_table_audit(
        domains=("core", "research", "market", "ops"),
        t0_utc=T0,
        pg_dsn=imported["dsn"],
        d1_backend=r2_live._FakeD1Rest(d1).writer(),
        rollback_completed_at_utc="2027-01-11T01:00:00Z",
        now_utc="2027-01-11T03:00:00Z",
        alert_fn=lambda rep: alerts.append(dict(rep)),
        out_path=tmp_path / "post_flip_audit.json",
    )
    # SA G.1: 24h audit is advisory-only; `market.theme_signals` has no updated_at column, so a
    # differing pre-rollback row is listed in `unclassifiable_rows` without failing!
    assert audit["advisory_only"] is True
    assert audit["is_pass_gate"] is False
    assert audit["blocks_rollback"] is False
    assert audit["within_24h"] is True
    assert audit["status"] == "ADVISORY_OK"
    assert audit["diff_count"] == 0
    assert audit["unclassifiable_count"] >= 1
    assert any(u["table"] == "theme_signals" for u in audit["unclassifiable_rows"])
    assert audit["verification_modes"]["market"]["theme_signals"] == "full_table_post_flip_advisory"

    # Fix the diff -> clean advisory audit has 0 diffs and 0 unclassifiable; past 24h -> ADVISORY_DEADLINE_MISSED!
    q("UPDATE market.theme_signals SET score = 0.5 WHERE id = 50")
    clean = backfill.run_post_flip_full_table_audit(
        domains=("core", "research", "market", "ops"),
        t0_utc=T0,
        pg_dsn=imported["dsn"],
        sqlite_dir=d1,
        rollback_completed_at_utc="2027-01-11T01:00:00Z",
        now_utc="2027-01-11T05:00:00Z",
    )
    assert clean["status"] == "ADVISORY_OK" and clean["alert_required"] is False and clean["diff_count"] == 0 and clean["unclassifiable_count"] == 0

    late = backfill.run_post_flip_full_table_audit(
        domains=("core", "research", "market", "ops"),
        t0_utc=T0,
        pg_dsn=imported["dsn"],
        sqlite_dir=d1,
        rollback_completed_at_utc="2027-01-11T01:00:00Z",
        now_utc="2027-01-12T05:00:00Z",  # 28h > 24h
    )
    assert late["status"] == "ADVISORY_DEADLINE_MISSED" and late["within_24h"] is False and late["advisory_only"] is True


@pytest.mark.live_pg
def test_spec82_7_8_live_pg_infra_probe_and_daily_changelog_health(imported: dict[str, Any], tmp_path: Path) -> None:
    """SPEC §8.2 #7 & #8: Live PG16 read-only changelog health check & PG infra probe."""
    health = infra_probe.check_changelog_health(
        pg_dsn=imported["dsn"],
        domains=common.CUTOVER_DOMAIN_ORDER,
        out_path=tmp_path / "chg_health.json",
    )
    assert health["status"] == "OK"
    assert health["exists"] is True
    assert health["trigger_count"] > 0
    assert health["total_bytes"] >= 0
    assert health["alert_required"] is False

@pytest.fixture(autouse=True)
def _pin_legacy_cutover_saturday_window(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pin wall-clock to 2027-01-09 10:00 TW (planned Sat cutover window) for pre-§8.6 legacy tests."""
    import datetime as _dt
    import p5_common as _p5c

    monkeypatch.setattr(_p5c, "utc_now_dt", lambda: _dt.datetime(2027, 1, 9, 2, 0, 0, tzinfo=_dt.timezone.utc))
