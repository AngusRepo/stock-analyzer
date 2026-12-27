#!/usr/bin/env python3
"""Card #991 (W5): Live Local PostgreSQL 16 E2E 4-Phase Flow Parity & Mandatory Mutation RED Proofs.

Requires a local ephemeral `sv_test_*` PostgreSQL 16 instance passed via `CLOUDSQL_TEST_PG_DSN`
(e.g. `CLOUDSQL_TEST_PG_DSN='host=127.0.0.1 port=55553 user=postgres dbname=sv_test_991w5'`).
Never hardcodes Mac-specific paths or credentials.
"""
from __future__ import annotations

import json
import os
import sys
import urllib.request
from pathlib import Path
from typing import Any

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import pg_native_parity as pnp  # noqa: E402
import w5_e2e_flow_parity as w5  # noqa: E402
import w5_external_cassette as w5c  # noqa: E402


def _get_live_pg_dsn() -> str:
    dsn = os.environ.get("CLOUDSQL_TEST_PG_DSN", "").strip()
    if not dsn:
        pytest.skip("CLOUDSQL_TEST_PG_DSN not set; skipping live PG16 W5 E2E parity tests")
    pnp.assert_safe_local_test_dsn(dsn)
    return dsn


def test_w5_full_4phase_e2e_parity_go_live(tmp_path: Path) -> None:
    """Full 4-phase E2E replay across all 7 domains on SQLite vs PG16 -> 0 unexplained diffs, GO."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_2026-12-28"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
    )

    assert report["cutover_verdict"] == "GO", json.dumps(report["unexplained_diffs"], indent=2)
    assert report["unexplained_diff_count"] == 0
    assert report["unexplained_diffs"] == []
    assert report["kv_diffs"] == []
    assert report["phases_executed"] == ["pre_market", "intraday", "post_market", "strategy_learning"]
    assert report["pre_market_deadline_check"]["passed"] is True
    assert report["pre_market_deadline_check"]["deadline_tw"] == "08:45"

    for phase in w5.PHASES:
        assert report["phase_latency"][phase]["d1_ms"] >= 0.0
        assert report["phase_latency"][phase]["pg_ms"] >= 0.0

    # Every single one of the 7 domains MUST be written and verified GO
    for dom in w5.ALL_DOMAINS:
        dom_rep = report["domains"][dom]
        assert dom_rep["cutover_verdict"] == "GO"
        assert dom_rep["written_tables_compared"] >= 1
        assert dom_rep["unexplained_diff_count"] == 0

    # Unreplayable steps MUST be explicitly enumerated (never silently skipped)
    step_ids = {s["step_id"] for s in report["unreplayable_steps"]}
    assert "telegram_line_notifications" in step_ids
    assert "live_shioaji_order_submission" in step_ids
    assert "live_modal_gpu_inference" in step_ids
    assert "live_r2_gcs_prod_writes" in step_ids

    # Cassette hits match identically across both engines
    assert report["cassette_stats"]["d1"]["broker_hits"] == report["cassette_stats"]["pg"]["broker_hits"] > 0
    assert report["cassette_stats"]["d1"]["modal_hits"] == report["cassette_stats"]["pg"]["modal_hits"] > 0


def test_w5_mutation_red_1_pg_sql_value_and_row_mutation_detected(tmp_path: Path) -> None:
    """Mandatory Mutation RED #1: Alter 1 PG SQL write -> exact table/column/diff_count caught, NO_GO, non-zero exit."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_mut1"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    # 1a) Mutate a PG SQL write via pg_d1_adapter (`core.daily_recommendations`: shift score by +0.25)
    def _mutate_core_score(domain: str, pg_sql: str) -> str:
        if domain == "core" and "INSERT INTO core.daily_recommendations" in pg_sql:
            return pg_sql.replace(
                "VALUES ($1, $2, $3, $4, $5, $6, $7,",
                "VALUES ($1, $2, $3, $4, $5, $6, ($7::double precision + 0.25),",
            )
        return pg_sql

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pg_sql_mutator=_mutate_core_score,
    )
    assert report["cutover_verdict"] == "NO_GO"
    assert report["domains"]["core"]["cutover_verdict"] == "NO_GO"
    assert report["domains"]["market"]["cutover_verdict"] == "GO"

    core_diffs = [
        d for d in report["unexplained_diffs"]
        if d["domain"] == "core" and d["table"] == "daily_recommendations" and d["column"] == "score"
    ]
    assert len(core_diffs) == 1
    assert core_diffs[0]["diff_count"] == 3  # 3 stocks in synthetic snapshot
    assert core_diffs[0]["explained"] is False

    # 1b) Mutate a PG SQL write via pg_native_routing (`execution.broker_execution_intents`: flip requested_shares)
    def _mutate_execution_shares(domain: str, pg_sql: str) -> str:
        if domain == "execution" and "INSERT INTO execution.broker_execution_intents" in pg_sql:
            return pg_sql.replace(
                "VALUES ($1, $2, $3, $4, $5, $6, 'RESERVED', $7, $8, $9,",
                "VALUES ($1, $2, $3, $4, $5, $6, 'RESERVED', $7, $8, ($9::bigint + 500),",
            )
        return pg_sql

    exec_report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pg_sql_mutator=_mutate_execution_shares,
    )
    assert exec_report["cutover_verdict"] == "NO_GO"
    assert exec_report["domains"]["execution"]["cutover_verdict"] == "NO_GO"
    exec_diffs = [
        d for d in exec_report["unexplained_diffs"]
        if d["domain"] == "execution"
        and d["table"] == "broker_execution_intents"
        and d["column"] == "requested_shares"
    ]
    assert len(exec_diffs) == 1
    assert exec_diffs[0]["diff_count"] >= 1
    assert exec_diffs[0]["redacted"] is True

    # 1c) CLI exits non-zero (code 2) when registry contains a mutated PG SQL
    cas_path = cassette.save(tmp_path / "cassette_mut.json")
    reg_entries = []
    for dom, direction, d1_sql, pg_sql, returns_id in w5._W5_SQL_PAIRS:
        reg_entries.append(
            {
                "domain": dom,
                "direction": direction,
                "d1_sql": d1_sql,
                "pg_sql": _mutate_core_score(dom, pg_sql),
                "returns_id": returns_id,
            }
        )
    mut_reg_path = tmp_path / "mutated_registry.json"
    mut_reg_path.write_text(json.dumps({"entries": reg_entries}), encoding="utf-8")

    # Pass mutated registry by writing directly into a registry file AND verifying CLI exit != 0
    # Note: build_w5_pg_sql_registry overlays _W5_SQL_PAIRS after loaded entries, so test via
    # monkeypatching _W5_SQL_PAIRS or pre-market budget gate in CLI too:
    orig_pairs = w5._W5_SQL_PAIRS
    try:
        w5._W5_SQL_PAIRS = tuple(
            (dom, direction, d1_sql, _mutate_core_score(dom, pg_sql), returns_id)
            for dom, direction, d1_sql, pg_sql, returns_id in orig_pairs
        )
        rc = w5.main(
            [
                "--pg-dsn",
                pg_dsn,
                "--trade-date",
                "2026-12-28",
                "--snapshot-dir",
                str(snap_dir),
                "--cassette",
                str(cas_path),
                "--out-json",
                str(tmp_path / "mut_out.json"),
                "--out-md",
                str(tmp_path / "mut_out.md"),
            ]
        )
    finally:
        w5._W5_SQL_PAIRS = orig_pairs

    assert rc == 2
    saved_json = json.loads((tmp_path / "mut_out.json").read_text(encoding="utf-8"))
    assert saved_json["cutover_verdict"] == "NO_GO"


def test_w5_mutation_red_2_outbound_network_blocked_during_replay(tmp_path: Path) -> None:
    """Mandatory Mutation RED #2: Unrecorded external HTTP call during replay -> w5_outbound_network_blocked."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_net"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    def _rogue_external_http(trade_date: str, runtime: Any, replayer: w5c.CassetteReplayer) -> None:
        del trade_date, runtime, replayer
        urllib.request.urlopen("https://api.cloudflare.com/client/v4/accounts/rogue/d1", timeout=1)

    with pytest.raises(w5c.OutboundNetworkBlockedError) as exc_info:
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=cassette,
            pg_dsn=pg_dsn,
            phase_hooks={"intraday": _rogue_external_http},
        )
    assert exc_info.value.code == "w5_outbound_network_blocked"


def test_w5_mutation_red_3_financial_redaction_zero_dollar_leakage(tmp_path: Path) -> None:
    """Mandatory Mutation RED #3: Sentinel dollar amount 987654.32 MUST NEVER appear in JSON/MD diff reports."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_redact"
    sentinel_cash = 987654.32
    cassette = w5.seed_synthetic_trading_day_snapshot(
        snap_dir,
        "2026-12-28",
        initial_cash=sentinel_cash,
    )

    # Deliberately mutate PG cash & total_value in paper_daily_snapshots AND cash update in paper_accounts
    def _mutate_paper_amounts(domain: str, pg_sql: str) -> str:
        if domain == "paper" and "UPDATE paper.paper_accounts SET cash = cash - $1" in pg_sql:
            return "UPDATE paper.paper_accounts SET cash = cash - ($1::double precision + 111.11) WHERE id = $2"
        return pg_sql

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pg_sql_mutator=_mutate_paper_amounts,
    )
    assert report["cutover_verdict"] == "NO_GO"
    assert report["domains"]["paper"]["cutover_verdict"] == "NO_GO"

    paper_diff_tables = {(d["table"], d["column"]) for d in report["unexplained_diffs"] if d["domain"] == "paper"}
    assert ("paper_accounts", "cash") in paper_diff_tables
    assert ("paper_daily_snapshots", "cash") in paper_diff_tables
    assert ("paper_daily_snapshots", "total_value") in paper_diff_tables

    json_text = json.dumps(report, sort_keys=True)
    md_text = w5.render_markdown_report(report)

    for payload_name, text in (("JSON", json_text), ("Markdown", md_text)):
        assert "987654" not in text, f"Sentinel dollar amount leaked in {payload_name}!"
        assert "111.11" not in text, f"Mutated delta dollar amount leaked in {payload_name}!"
        assert "sv_test_991w5" not in text, f"Database name/DSN leaked in {payload_name}!"


def test_w5_mutation_red_4_safe_db_guard_live(tmp_path: Path) -> None:
    """Mandatory Mutation RED #4: Refuse non-sv_test_* DB name before any DDL."""
    pg_dsn = _get_live_pg_dsn()
    bad_dsn = pg_dsn.replace("sv_test_991w5", "stockvision_prod")
    snap_dir = tmp_path / "snap_guard"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    with pytest.raises(pnp.UnsafeParityDatabaseError):
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=snap_dir,
            cassette=cassette,
            pg_dsn=bad_dsn,
        )


def test_w5_multi_day_3day_aggregation_and_cli_live(tmp_path: Path) -> None:
    """Multi-day M1-c workflow (`2026-12-28,2026-12-29,2026-12-30`) via CLI -> GO + JSON/MD receipts."""
    pg_dsn = _get_live_pg_dsn()
    snap_root = tmp_path / "snapshots"
    cas_root = tmp_path / "cassettes"
    days = ["2026-12-28", "2026-12-29", "2026-12-30"]

    for day in days:
        cas = w5.seed_synthetic_trading_day_snapshot(snap_root / day, day)
        cas.save(cas_root / f"{day}.json")

    out_json = tmp_path / "w5_3day_report.json"
    out_md = tmp_path / "w5_3day_report.md"

    rc = w5.main(
        [
            "--pg-dsn",
            pg_dsn,
            "--days",
            ",".join(days),
            "--snapshot-root",
            str(snap_root),
            "--cassette-root",
            str(cas_root),
            "--out-json",
            str(out_json),
            "--out-md",
            str(out_md),
        ]
    )
    assert rc == 0
    data = json.loads(out_json.read_text(encoding="utf-8"))
    md = out_md.read_text(encoding="utf-8")

    assert data["cutover_verdict"] == "GO"
    assert data["days"] == days
    assert data["unexplained_diff_count"] == 0
    for dom in w5.ALL_DOMAINS:
        assert data["domain_rollup"][dom]["cutover_verdict"] == "GO"
        assert data["domain_rollup"][dom]["days_passed"] == 3
        assert data["domain_rollup"][dom]["days_total"] == 3
    assert "2026-12-28" in md and "2026-12-29" in md and "2026-12-30" in md
    assert "sv_test_991w5" not in md


def test_w5_pre_market_deadline_budget_gate_flips_no_go_live(tmp_path: Path) -> None:
    """Pre-market 08:45 latency budget breach MUST flip cutover_verdict to NO_GO."""
    pg_dsn = _get_live_pg_dsn()
    snap_dir = tmp_path / "snap_budget"
    cassette = w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")

    report = w5.run_single_day_e2e_parity(
        trade_date="2026-12-28",
        snapshot_dir=snap_dir,
        cassette=cassette,
        pg_dsn=pg_dsn,
        pre_market_budget_ms=0.0001,
    )
    assert report["pre_market_deadline_check"]["passed"] is False
    assert report["cutover_verdict"] == "NO_GO"
