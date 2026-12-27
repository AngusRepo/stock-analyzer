#!/usr/bin/env python3
"""Card #991 (W5): Offline unit & contract tests for External Cassette, Outbound-Network
Kill-Switch, Financial Redaction, Unreplayable Steps Registry, and Safe-DB Guard.
"""
from __future__ import annotations

import http.client
import json
import socket
import sys
import urllib.request
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import pg_native_parity as pnp  # noqa: E402
import w5_e2e_flow_parity as w5  # noqa: E402
import w5_external_cassette as w5c  # noqa: E402


def test_cassette_roundtrip_and_secret_header_scrubbing(tmp_path: Path) -> None:
    rec = w5c.CassetteRecorder("2026-12-28", metadata={"collector": "m1c"})
    rec.record_broker_quote("intraday_bars", "2026-12-28", {"bars": [{"symbol": "2330", "close": 1056.0}]})
    rec.record_modal_inference("pre_market_scoring", "2026-12-28", {"risk_score": 25})
    rec.record_kv("trading:config", {"buy_conf_threshold": 0.65})
    rec.record_http_fixture(
        "GET",
        "https://proxy.example.invalid/snapshots",
        status_code=200,
        body={"ok": True},
        headers={
            "Authorization": "Bearer secret-token-should-strip",
            "Cookie": "sid=secret",
            "X-API-Key": "super-secret",
            "Content-Type": "application/json",
        },
    )
    saved = rec.build().save(tmp_path / "2026-12-28.json")
    raw_text = saved.read_text(encoding="utf-8")
    assert "secret-token-should-strip" not in raw_text
    assert "sid=secret" not in raw_text
    assert "super-secret" not in raw_text

    loaded = w5c.ExternalCassette.load(saved)
    replayer = w5c.CassetteReplayer(loaded, engine_label="d1")
    assert replayer.fetch_broker_quote("intraday_bars", "2026-12-28")["bars"][0]["symbol"] == "2330"
    assert replayer.fetch_modal_inference("pre_market_scoring", "2026-12-28")["risk_score"] == 25
    resp = replayer.request_http("GET", "https://proxy.example.invalid/snapshots")
    assert resp.status_code == 200
    assert resp.body == {"ok": True}
    assert resp.headers == {"Content-Type": "application/json"}
    assert replayer.kv_get_json("trading:config")["buy_conf_threshold"] == 0.65


def test_in_memory_kv_isolation_and_diff() -> None:
    cas = w5c.ExternalCassette(
        trade_date="2026-12-28",
        kv_snapshot={"trading:config": '{"max_position_pct":0.2}'},
    )
    kv_d1 = cas.clone_kv_store()
    kv_pg = cas.clone_kv_store()

    kv_d1.put("last_run", {"count": 3, "ok": True})
    kv_pg.put("last_run", {"ok": True, "count": 3})  # Different key order, same JSON
    assert kv_d1.diff_keys(kv_pg) == []

    kv_pg.put("last_run", {"ok": True, "count": 4})
    diffs = kv_d1.diff_keys(kv_pg)
    assert diffs == [{"key": "last_run", "diff_code": "kv_value_mismatch"}]


def test_outbound_network_kill_switch_blocks_external_and_allows_loopback() -> None:
    with w5c.outbound_network_kill_switch(allow_loopback=True):
        # 1) urllib.request.urlopen to external host MUST fail closed
        with pytest.raises(w5c.OutboundNetworkBlockedError) as exc_info:
            urllib.request.urlopen("https://api.cloudflare.com/client/v4/user/tokens/verify", timeout=1)
        assert exc_info.value.code == "w5_outbound_network_blocked"

        # 2) http.client.HTTPSConnection to external host MUST fail closed
        conn = http.client.HTTPSConnection("modal.run", 443, timeout=1)
        with pytest.raises(w5c.OutboundNetworkBlockedError) as exc_info2:
            conn.connect()
        assert exc_info2.value.code == "w5_outbound_network_blocked"

        # 3) Raw socket.connect to public IP MUST fail closed
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            with pytest.raises(w5c.OutboundNetworkBlockedError) as exc_info3:
                s.connect(("1.1.1.1", 443))
            assert exc_info3.value.code == "w5_outbound_network_blocked"
        finally:
            s.close()

        # 4) Loopback bind+connect MUST stay allowed (needed for local PG16)
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            srv.bind(("127.0.0.1", 0))
            srv.listen(1)
            port = srv.getsockname()[1]
            cli = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                cli.connect(("127.0.0.1", port))
            finally:
                cli.close()
        finally:
            srv.close()


def test_unrecorded_cassette_calls_fail_closed() -> None:
    cas = w5c.ExternalCassette(trade_date="2026-12-28")
    replayer = w5c.CassetteReplayer(cas)
    with pytest.raises(w5c.OutboundNetworkBlockedError) as e1:
        replayer.fetch_broker_quote("intraday_bars", "2026-12-28")
    assert e1.value.code == "w5_outbound_network_blocked"

    with pytest.raises(w5c.OutboundNetworkBlockedError) as e2:
        replayer.fetch_modal_inference("pre_market_scoring", "2026-12-28")
    assert e2.value.code == "w5_outbound_network_blocked"

    with pytest.raises(w5c.OutboundNetworkBlockedError) as e3:
        replayer.request_http("POST", "https://api.cloudflare.com/client/v4/accounts/x/d1")
    assert e3.value.code == "w5_outbound_network_blocked"


def test_unreplayable_steps_registry_is_non_empty_and_explicit() -> None:
    ids = {step.step_id for step in w5c.UNREPLAYABLE_STEPS}
    expected = {
        "telegram_line_notifications",
        "live_shioaji_order_submission",
        "live_modal_gpu_inference",
        "live_r2_gcs_prod_writes",
        "live_cloudflare_kv_prod_mutations",
        "wall_clock_cron_scheduler_triggers",
    }
    assert expected.issubset(ids)
    for step in w5c.UNREPLAYABLE_STEPS:
        assert step.reason.strip()
        assert step.mitigation.strip()
        assert step.replay_disposition.strip()


def test_financial_table_classifier_covers_paper_and_execution() -> None:
    assert w5.is_financial_table("paper", "paper_accounts") is True
    assert w5.is_financial_table("paper", "paper_daily_snapshots") is True
    assert w5.is_financial_table("paper", "pending_buy_items") is True
    assert w5.is_financial_table("execution", "broker_execution_intents") is True
    assert w5.is_financial_table("execution", "risk_audit_log") is True
    assert w5.is_financial_table("core", "stocks") is False
    assert w5.is_financial_table("ops", "pipeline_stage_runs") is False


@pytest.mark.parametrize(
    "bad_dsn",
    [
        "",
        "postgresql://127.0.0.1:5432/stockvision",
        "postgresql://127.0.0.1:5432/postgres",
        "host=127.0.0.1 port=5432 dbname=prod_db",
        "postgresql://34.80.1.2:5432/sv_test_991w5",
        "host=db.example.invalid port=5432 dbname=sv_test_991w5",
    ],
)
def test_safe_db_guard_rejects_non_test_or_remote_dsn(tmp_path: Path, bad_dsn: str) -> None:
    cas = w5c.ExternalCassette(trade_date="2026-12-28")
    with pytest.raises(pnp.UnsafeParityDatabaseError):
        w5.run_single_day_e2e_parity(
            trade_date="2026-12-28",
            snapshot_dir=tmp_path,
            cassette=cas,
            pg_dsn=bad_dsn,
        )


def test_markdown_report_renders_verdict_diffs_and_unreplayable_steps() -> None:
    sample_report = {
        "schema_version": w5.REPORT_SCHEMA_VERSION,
        "trade_date": "2026-12-28",
        "cutover_verdict": "NO_GO",
        "pre_market_deadline_check": {
            "deadline_tw": "08:45",
            "budget_ms": 300000.0,
            "d1_ms": 12.5,
            "pg_ms": 18.2,
            "delta_ms": 5.7,
            "passed": True,
        },
        "phase_latency": {
            p: {"d1_ms": 10.0, "pg_ms": 15.0, "delta_ms": 5.0} for p in w5.PHASES
        },
        "domains": {
            dom: {
                "cutover_verdict": "NO_GO" if dom == "paper" else "GO",
                "written_tables_compared": 2,
                "tables_compared": 5,
                "unexplained_diff_count": 1 if dom == "paper" else 0,
            }
            for dom in w5.ALL_DOMAINS
        },
        "unexplained_diffs": [
            {
                "domain": "paper",
                "table": "paper_daily_snapshots",
                "column": "total_value",
                "diff_code": "float_mismatch",
                "diff_count": 1,
                "reason": "unexplained_float_mismatch",
                "explained": False,
                "redacted": True,
            }
        ],
        "unexplained_diff_count": 1,
        "unreplayable_steps": [s.to_dict() for s in w5c.UNREPLAYABLE_STEPS],
    }
    md = w5.render_markdown_report(sample_report)
    assert "`NO_GO`" in md
    assert "`paper_daily_snapshots`" in md
    assert "`total_value`" in md
    assert "telegram_line_notifications" in md
    assert "live_shioaji_order_submission" in md


def test_compare_clock_cells_enforces_exact_format_and_skew() -> None:
    assert (
        w5._compare_clock_cells(
            "2026-12-28T01:00:00.100000+00:00",
            "2026-12-28T01:00:00.900000+00:00",
            max_skew_seconds=2.0,
            redact=False,
        )
        is None
    )
    # Format mismatch (+00:00 vs Z) MUST fail
    err_fmt = w5._compare_clock_cells(
        "2026-12-28T01:00:00.100000+00:00",
        "2026-12-28T01:00:00.100000Z",
        max_skew_seconds=2.0,
        redact=False,
    )
    assert err_fmt is not None and err_fmt[0] == "timestamp_format_mismatch"

    # Skew > budget MUST fail
    err_skew = w5._compare_clock_cells(
        "2026-12-28T01:00:00.000000+00:00",
        "2026-12-28T01:01:00.000000+00:00",
        max_skew_seconds=2.0,
        redact=True,
    )
    assert err_skew is not None and err_skew[0] == "timestamp_skew_mismatch"
