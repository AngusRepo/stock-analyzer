#!/usr/bin/env python3
"""Card #991 (W5): Offline unit & contract tests for External Cassette, Outbound-Network
Kill-Switch, Financial Redaction, Unreplayable Steps Registry, and Safe-DB Guard.
"""
from __future__ import annotations

import http.client
import hashlib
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
import w5_build_daily_writes_manifest as w5m  # noqa: E402
import w5_e2e_flow_parity as w5  # noqa: E402
import w5_external_cassette as w5c  # noqa: E402
import w5_jsonl_to_sqlite as w5j  # noqa: E402
import w5_local_harness as w5b  # noqa: E402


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
        "unexplained_diff_rows": [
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


def test_kill_switch_blocks_udp_sendto() -> None:
    with w5c.outbound_network_kill_switch():
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            with pytest.raises(w5c.OutboundNetworkBlockedError):
                sock.sendto(b"x", ("192.0.2.1", 9))


def test_empty_recordings_and_wrong_day_fail_closed(tmp_path: Path) -> None:
    day = "2026-12-28"
    dsn = "host=127.0.0.1 port=1 user=t dbname=sv_test_none"
    empty = w5c.ExternalCassette(trade_date=day)
    with pytest.raises(ValueError, match="w5_cassette_payload_missing"):
        w5.run_single_day_e2e_parity(trade_date=day, snapshot_dir=tmp_path, cassette=empty, pg_dsn=dsn)
    with pytest.raises(ValueError, match="w5_cassette_trade_date_mismatch"):
        w5.run_single_day_e2e_parity(trade_date="2026-12-29", snapshot_dir=tmp_path, cassette=empty, pg_dsn=dsn)


def test_same_day_three_times_is_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="days_must_be_distinct"):
        w5.run_multi_day_e2e_parity(
            days=["2026-12-28"] * 3,
            snapshot_root=tmp_path,
            cassette_root=tmp_path,
            pg_dsn="host=127.0.0.1 port=1 user=t dbname=sv_test_none",
        )


def test_production_registry_wins_over_handwritten_pairs(tmp_path: Path) -> None:
    domain, direction, d1_sql, _pg_sql, _rid = w5._W5_SQL_PAIRS[0]
    path = tmp_path / "reg.json"
    path.write_text(
        json.dumps({"entries": [{"domain": domain, "direction": direction, "d1_sql": d1_sql, "pg_sql": "SELECT 42"}]}),
        encoding="utf-8",
    )
    registry = w5.build_w5_pg_sql_registry(generated_registry_path=path)
    assert registry.resolve(domain, d1_sql).pg_sql == "SELECT 42"
    assert len(registry.production_hits) == 1 and not registry.handwritten_hits


def test_pr963_v1_static_registry_shape_loads_cleanly(tmp_path: Path) -> None:
    """F4: PR #963 `stockvision-cloudsql-pg-sql-registry-v1` static list shape loads cleanly."""
    path = tmp_path / "pg_sql_registry.json"
    path.write_text(
        json.dumps(
            {
                "schema_version": "stockvision-cloudsql-pg-sql-registry-v1",
                "static": [
                    {
                        "domain": "paper",
                        "direction": "read",
                        "d1_sql": "SELECT id FROM paper_accounts WHERE id = ?",
                        "d1_sha8": w5b.sql_sha8("SELECT id FROM paper_accounts WHERE id = ?"),
                        "expected_params": 1,
                        "pg_sql": "SELECT id FROM paper.paper_accounts WHERE id = $1",
                        "returns_id": False,
                    }
                ],
                "templates": [],
                "optional_where_templates": [],
            }
        ),
        encoding="utf-8",
    )
    reg = w5.build_w5_pg_sql_registry(generated_registry_path=path, allow_handwritten_fallback=False)
    assert reg.production_loaded is True
    resolved = reg.resolve("paper", "SELECT  id  FROM paper_accounts  WHERE id = ?", (1,))
    assert resolved.pg_sql == "SELECT id FROM paper.paper_accounts WHERE id = $1"
    assert len(reg.production_hits) == 1 and len(reg.handwritten_hits) == 0


def test_allowlist_enforces_max_diff_count_cap() -> None:
    """CR Minor #1: Allowlist MUST require `max_diff_count` and reject entries without it."""
    with pytest.raises(ValueError, match="w5_allowlist_missing_or_invalid_max_diff_count"):
        w5._parse_explained_allowlist(
            [{"domain": "ops", "table": "system_logs", "column": "meta", "diff_code": "text_mismatch", "reason": "ok", "signed_by": "claude"}]
        )
    with pytest.raises(ValueError, match="w5_allowlist_requires_claude_signature"):
        w5._parse_explained_allowlist(
            [{"domain": "ops", "table": "system_logs", "column": "meta", "diff_code": "text_mismatch", "reason": "ok", "max_diff_count": 2}]
        )
    parsed = w5._parse_explained_allowlist(
        [
            {
                "domain": "ops",
                "table": "system_logs",
                "column": "meta",
                "diff_code": "text_mismatch",
                "reason": "known benign formatting",
                "max_diff_count": 2,
                "signed_by": "claude",
            }
        ]
    )
    entry = parsed[("ops", "system_logs", "meta", "text_mismatch")]
    assert entry.max_diff_count == 2
    assert entry.reason == "known benign formatting"


def test_f11_jsonl_to_sqlite_conversion_sha256_rowcount_sentinels_and_chmod700(tmp_path: Path) -> None:
    """F11 + SA #7/#8: Valid JSONL export converts with SHA-256, exact row-count, F7 sentinels & chmod 700."""
    import hashlib
    import os
    import sqlite3
    import stat

    export_root = tmp_path / "m1c_export"
    core_dir = export_root / "core"
    core_dir.mkdir(parents=True)

    rows = [
        {"__d1_rowid": 1, "id": 1, "symbol": "2330", "name": "TSMC", "market": "TWSE", "sector": "semi", "in_current_watchlist": 1},
        {"__d1_rowid": 2, "id": 2, "symbol": "2454", "name": "MediaTek", "market": "TWSE", "sector": "semi", "in_current_watchlist": 1},
    ]
    jsonl_bytes = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in rows).encode("utf-8")
    stocks_jsonl = core_dir / "stocks.jsonl"
    stocks_jsonl.write_bytes(jsonl_bytes)
    stocks_sha = hashlib.sha256(jsonl_bytes).hexdigest()

    watermarks = {
        "schema": "stockvision-cloudsql-export-watermarks-v2",
        "domain": "core",
        "live_sqlite_sequence": {"stocks": 25},
        "tables": {
            "stocks": {
                "rows": 2,
                "jsonl_bytes": len(jsonl_bytes),
                "jsonl_sha256": stocks_sha,
                "done": True,
            }
        },
    }
    wm_path = core_dir / "watermarks.json"
    wm_bytes = json.dumps(watermarks).encode("utf-8")
    wm_path.write_bytes(wm_bytes)
    sha_sums = export_root / "SHA256SUMS"
    sha_sums.write_text(
        f"{stocks_sha}  core/stocks.jsonl\n{hashlib.sha256(wm_bytes).hexdigest()}  core/watermarks.json\n",
        encoding="utf-8",
    )

    out_dir = tmp_path / "sqlite_out"
    rc = w5j.main(["--export-root", str(export_root), "--out-dir", str(out_dir), "--domains", "core"])
    assert rc == 0

    # SA #7: directory MUST be 0o700 and sqlite file 0o600
    assert stat.S_IMODE(os.stat(out_dir).st_mode) == 0o700
    db_file = out_dir / "core.sqlite"
    assert db_file.is_file()
    assert stat.S_IMODE(os.stat(db_file).st_mode) == 0o600

    con = sqlite3.connect(str(db_file))
    try:
        assert con.execute("SELECT COUNT(*) FROM stocks").fetchone()[0] == 2
        syms = [r[0] for r in con.execute("SELECT symbol FROM stocks ORDER BY id").fetchall()]
        assert syms == ["2330", "2454"]
        seq_row = con.execute("SELECT seq FROM sqlite_sequence WHERE name='stocks'").fetchone()
        assert seq_row is not None and int(seq_row[0]) == 25
    finally:
        con.close()

    # F7 sentinel decoder verification
    assert w5j._decode_jsonl_cell("__SV_BIGINT__:9007199254740993", "INTEGER", table="t", col="c", lineno=1) == 9007199254740993
    assert w5j._decode_jsonl_cell("__SV_HEX__:deadbeef", "BLOB", table="t", col="c", lineno=1) == b"\xde\xad\xbe\xef"
    assert w5j._decode_jsonl_cell("__SV_POS_INF__", "REAL", table="t", col="c", lineno=1) == float("inf")


def test_f11_jsonl_to_sqlite_mutation_red_sha256_and_rowcount_mismatch(tmp_path: Path) -> None:
    """F11 Mutation RED: Tampered SHA-256, tampered row count, or missing manifest MUST fail closed."""
    import hashlib

    export_root = tmp_path / "bad_export"
    core_dir = export_root / "core"
    core_dir.mkdir(parents=True)
    row_bytes = (json.dumps({"id": 1, "symbol": "2330", "name": "TSMC", "market": "TWSE"}) + "\n").encode("utf-8")
    (core_dir / "stocks.jsonl").write_bytes(row_bytes)
    good_sha = hashlib.sha256(row_bytes).hexdigest()

    # 1) Missing manifest -> FAIL RED
    with pytest.raises(w5j.JsonlConversionError, match="missing_checksum_manifest"):
        w5j.convert_domain_jsonl_to_sqlite("core", core_dir, tmp_path / "out1" / "core.sqlite")

    # 2) Tampered SHA-256 -> FAIL RED, no partial sqlite left behind
    (core_dir / "watermarks.json").write_text(
        json.dumps(
            {
                "domain": "core",
                "tables": {"stocks": {"rows": 1, "jsonl_bytes": len(row_bytes), "jsonl_sha256": "0" * 64, "done": True}},
            }
        ),
        encoding="utf-8",
    )
    out_sha = tmp_path / "out_sha" / "core.sqlite"
    with pytest.raises(w5j.JsonlConversionError, match="sha256_mismatch"):
        w5j.convert_domain_jsonl_to_sqlite("core", core_dir, out_sha)
    assert not out_sha.exists()

    # 3) Tampered row count -> FAIL RED via CLI (exit 2), no partial sqlite left behind
    (core_dir / "watermarks.json").write_text(
        json.dumps(
            {
                "domain": "core",
                "tables": {"stocks": {"rows": 99, "jsonl_bytes": len(row_bytes), "jsonl_sha256": good_sha, "done": True}},
            }
        ),
        encoding="utf-8",
    )
    out_rc = tmp_path / "out_rc"
    rc = w5j.main(["--export-root", str(export_root), "--out-dir", str(out_rc), "--domains", "core"])
    assert rc == 2
    assert not (out_rc / "core.sqlite").exists()


def test_sa2_date_filter_flags_imprecise_tables_and_sa5_minute_bar_reconstructor(tmp_path: Path) -> None:
    """SA #2 date-filter classifier + SA #5 1-minute bar quote reconstructor & disclosure."""
    import sqlite3

    snap_dir = tmp_path / "snap_sa"
    w5.seed_synthetic_trading_day_snapshot(snap_dir, "2026-12-28")
    mcon = sqlite3.connect(snap_dir / "market.sqlite")
    mcon.executemany(
        "INSERT INTO intraday_minute_bars (trade_date, symbol, minute_start, open, high, low, close, volume, source) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'shioaji')",
        [
            ("2026-12-24", "2330", "2026-12-24T09:05:00+08:00", 1040.0, 1045.0, 1038.0, 1044.0, 900),
            ("2026-12-28", "2330", "2026-12-28T09:05:00+08:00", 1052.0, 1058.0, 1050.0, 1056.0, 1200),
            ("2026-12-28", "2330", "2026-12-28T13:25:00+08:00", 1058.0, 1063.0, 1057.0, 1062.0, 1500),
        ],
    )
    mcon.commit()
    mcon.close()

    # SA #5: reconstruct 12/28 quotes from intraday_minute_bars BEFORE filtering
    recon = w5j.reconstruct_quotes_from_minute_bars(
        snap_dir / "market.sqlite",
        "2026-12-28",
        core_sqlite_path=snap_dir / "core.sqlite",
    )
    assert recon["quote_source"] == "reconstructed_from_intraday_minute_bars"
    assert w5j.QUOTE_RECONSTRUCTION_DISCLOSURE == recon["quote_source_disclosure"]
    assert recon["minute_bar_count"] == 2
    assert recon["eod_closes"]["prices"]["2330"] == 1062.0
    assert any("2330.TW" in f["url"] for f in recon["http_fixtures"])

    # SA #2: filter market.sqlite back to < 2026-12-28; verify 12/28 bars removed & imprecise tables flagged
    prec = w5j.filter_baseline_before_date(snap_dir / "market.sqlite", "market", cutoff_date="2026-12-28")
    assert prec["tables"]["intraday_minute_bars"]["rows_removed"] == 2
    assert prec["tables"]["intraday_minute_bars"]["rows_after"] == 1
    assert prec["tables"]["intraday_minute_bars"]["baseline_imprecise"] is False
    # At least one non-date/mutable table in market schema is explicitly flagged imprecise
    assert prec["imprecise_table_count"] >= 1
    manifest_path = w5j.write_baseline_precision_manifest(snap_dir, {"market": prec})
    assert manifest_path.is_file()


def test_node_subprocess_outbound_network_guard_blocks_tcp_udp_and_fetch(tmp_path: Path) -> None:
    """CR Minor #2 Mutation RED: Node child outbound fetch/TCP/UDP MUST fail with w5_outbound_network_blocked."""
    bundle = w5b.ensure_node_flow_bundle(tmp_path / "cache")
    for target in ("fetch", "tcp", "udp"):
        res = w5b.run_node_network_guard_probe(bundle_path=bundle, probe_target=target)
        assert res["blocked"] is True, f"Node guard failed to block {target}: {res}"
        assert res["returncode"] == 2
        assert "w5_outbound_network_blocked" in res["error"]


# ---------------------------------------------------------------------------
# CR r2: runs that look equal without having tested anything
# ---------------------------------------------------------------------------

def _rec(fn: str, direction: str, sha: str, **kw):
    base = dict(phase="post_market", function=fn, domain="ops", direction=direction, sha8=sha,
                canonical_sql="SELECT a FROM t ORDER BY a", registry_source="production")
    return w5b.ExecutedSqlRecord(**{**base, **kw})


def _step(fn: str, **kw):
    return {"phase": "post_market", "function": fn, "status": "ok", "rows_changed": 1, "kv_writes": 0, **kw}


@pytest.fixture()
def _empty_reviewed_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Gate tests use one-line manifests; the floor (the repo manifest) has its own test."""
    path = tmp_path / "reviewed.json"
    path.write_text('{"writes": []}', encoding="utf-8")
    monkeypatch.setattr(w5, "DEFAULT_EXPECTED_DAILY_WRITES_PATH", path)


def _evidence(d1_steps, pg_steps=None, d1_sql=(), pg_sql=(), manifest=None, **meta):
    if manifest is None:
        manifest = {}
    # One manifest line that is already explained, so each test sees only its own blocker.
    manifest = {"writes": [{"domain": "ops", "sha8": "0", "no_effect_reason": "test", "signed_by": "claude"}], **manifest}
    pg = {"executed_functions": d1_steps if pg_steps is None else pg_steps, "sql_errors": meta.pop("pg_errors", [])}
    for key in ("unrecorded_http", "stubbed_calls"):
        pg[key] = meta.pop(f"pg_{key}", meta.get(key, []))
    return w5._run_evidence({"executed_functions": d1_steps, **meta}, pg, list(d1_sql), list(pg_sql), manifest)


@pytest.mark.usefixtures("_empty_reviewed_manifest")
def test_flow_that_stopped_or_did_nothing_blocks_go() -> None:
    assert _evidence([_step("a::ok")])["blockers"] == []
    assert _evidence([_step("a::f", status="partial", error_code="boom")])["blockers"] == [
        "flow_not_completed:d1:f:boom", "flow_not_completed:pg:f:boom"]
    assert _evidence([_step("a::idle", rows_changed=0)])["blockers"] == ["flow_without_effect:idle"]
    assert _evidence([_step("a::kv", rows_changed=0, kv_writes=2)])["blockers"] == []


@pytest.mark.usefixtures("_empty_reviewed_manifest")
def test_missing_inputs_and_missing_manifest_block_go_until_reviewed() -> None:
    http = [{"function": "a::f", "method": "GET", "target": "h/p", "count": 3}]
    stub = [{"function": "a::f", "op": "l4_allocate", "count": 1}]
    got = _evidence([_step("a::f")], unrecorded_http=http, stubbed_calls=stub)["blockers"]
    assert got == ["stubbed_step:l4_allocate", "unrecorded_http:GET h/p"]
    # SPEC §6.2 #6: unrecorded_http requires signed_by="claude" AND calling function must still have mutated rows.
    accepted = {"accepted_gaps": [{"gap": g, "reason": "reviewed", "signed_by": "claude"} for g in got]}
    res = _evidence([_step("a::f")], unrecorded_http=http, stubbed_calls=stub, manifest=accepted)
    assert res["blockers"] == [] and len(res["accepted_gaps"]) == 2
    # Unsigned unrecorded_http (AGY self-approval) MUST be rejected
    with pytest.raises(ValueError, match="requires_claude_signature"):
        _evidence([_step("a::f")], unrecorded_http=http, manifest={"accepted_gaps": [{"gap": "unrecorded_http:GET h/p", "reason": "agy"}]})
    # Even Claude-signed unrecorded_http is rejected if the function did not complete & mutate rows
    with pytest.raises(ValueError, match="writes_not_executed_after_missing_http"):
        _evidence(
            [_step("a::f", rows_changed=0)],
            unrecorded_http=http,
            manifest={"accepted_gaps": [{"gap": "unrecorded_http:GET h/p", "reason": "reviewed", "signed_by": "claude"}]},
        )
    for empty in (None, {}, {"writes": []}):
        assert "daily_sql_manifest_missing" in w5._run_evidence({}, {}, [], [], empty)["blockers"]
    idle = {"writes": [{"domain": "ops", "sha8": "9"}]}
    assert _evidence([_step("a::f")], manifest=idle)["blockers"] == ["daily_write_without_effect:1"]
    for bad in ({"gap": "statement_result_mismatch:1", "reason": "x"}, {"gap": "unrecorded_http:GET h/p", "reason": "", "signed_by": "claude"}):
        with pytest.raises(ValueError, match="w5_accepted_gap_invalid"):
            _evidence([_step("a::f")], manifest={"accepted_gaps": [bad]})


@pytest.mark.usefixtures("_empty_reviewed_manifest")
def test_swallowed_sql_errors_and_different_results_block_go() -> None:
    err = [{"function": "a::f", "domain": "ops", "sha8": "1"}]
    assert _evidence([_step("a::f")], pg_errors=err)["blockers"] == ["sql_failed_only_on_pg:1"]
    assert _evidence([_step("a::f")], pg_errors=err, sql_errors=err)["blockers"] == ["sql_failed_on_both:1"]
    cases = [
        (_rec("a::f", "read", "1", rows_digest="x"), _rec("a::f", "read", "1", rows_digest="y"), "read_rows"),
        (_rec("a::f", "read", "1", rows_digest="x", rows_order_digest="p"),
         _rec("a::f", "read", "1", rows_digest="x", rows_order_digest="q"), "read_order"),
        (_rec("a::f", "write", "2", changes=1), _rec("a::f", "write", "2", changes=0), "rows_changed"),
    ]
    for left, right, kind in cases:
        res = _evidence([_step("a::f")], d1_sql=[left], pg_sql=[right])
        assert res["blockers"] == ["statement_result_mismatch:1"] and res["statement_result_mismatches"][0][kind] == 1
    assert _evidence([_step("a::f")], d1_sql=[cases[0][0]], pg_sql=[cases[0][0]])["blockers"] == []


@pytest.mark.usefixtures("_empty_reviewed_manifest")
def test_paths_only_one_engine_took_block_go() -> None:
    http = [{"function": "a::f", "method": "GET", "target": "h/p", "count": 1}]
    stub = [{"function": "a::f", "op": "l4_allocate", "count": 1}]
    assert _evidence([_step("a::f")], pg_unrecorded_http=http)["blockers"] == ["external_call_on_one_engine_only:GET h/p"]
    assert _evidence([_step("a::f")], pg_stubbed_calls=stub)["blockers"] == ["external_call_on_one_engine_only:stub l4_allocate"]
    assert _evidence([_step("a::f")], pg_sql=[_rec("a::f", "read", "7")])["blockers"] == ["statement_only_on_pg:1"]


@pytest.mark.usefixtures("_empty_reviewed_manifest")
def test_every_waiver_needs_a_claude_signature() -> None:
    for gap in ("stubbed_step:l4_allocate", "flow_without_effect:f", "sql_failed_on_both:1"):
        with pytest.raises(ValueError, match="requires_claude_signature"):
            _evidence([_step("a::f")], manifest={"accepted_gaps": [{"gap": gap, "reason": "x"}]})
    with pytest.raises(ValueError, match="w5_no_effect_reason_requires_claude_signature"):
        _evidence([_step("a::f")], manifest={"writes": [{"domain": "paper", "sha8": "1", "no_effect_reason": "x"}]})


def test_manifest_may_grow_but_not_shrink() -> None:
    reviewed = json.loads(w5.DEFAULT_EXPECTED_DAILY_WRITES_PATH.read_text(encoding="utf-8"))["writes"]
    extra = {"domain": "ops", "sha8": "ffffffff", "d1_sql": "DELETE FROM x"}
    assert not any("incomplete" in b for b in _evidence([_step("a::f")], manifest={"writes": [*reviewed, extra]})["blockers"])
    dropped = [w for w in reviewed if w["domain"] != "core"]
    assert "daily_sql_manifest_incomplete:core:13" in _evidence([_step("a::f")], manifest={"writes": dropped})["blockers"]


def test_gate_receipt_matches_p5_contract_and_needs_go(tmp_path: Path) -> None:
    raw = tmp_path / "raw.json"
    raw.write_text("{}", encoding="utf-8")
    report = {
        "mode": "multi_day", "cutover_verdict": "GO", "cutover_blockers": [], "git_sha": "a" * 40, "target": "sv_test_x",
        "started_at": "2027-01-02T01:00:00Z", "finished_at": "2027-01-02T02:00:00Z", "unexplained_diff_count": 0,
        "days": ["2026-12-28", "2026-12-29", "2026-12-30"],
        "domain_rollup": {d: {"unexplained_diff_count": 0, "cutover_verdict": "GO"} for d in w5.CUTOVER_DOMAINS},
        "domain_verdicts": {d: "GO" for d in w5.CUTOVER_DOMAINS},
    }
    rec = w5.build_w5_gate_receipt(report, raw)
    assert rec["schema_version"] == "stockvision-w5-e2e-parity-3day-v1" and len(rec["trading_days"]) == 3
    assert rec["unexplained_diffs"] == 0 and set(rec["unexplained_diffs_by_domain"]) == set(w5.CUTOVER_DOMAINS)
    assert rec["raw_output_sha256"] == hashlib.sha256(b"{}").hexdigest()
    for bad in ({"cutover_verdict": "NO_GO"}, {"cutover_blockers": ["x"]}, {"mode": "single"}):
        with pytest.raises(ValueError, match="w5_gate_receipt_requires_go"):
            w5.build_w5_gate_receipt({**report, **bad}, raw)
    for lie in ("formal", "production", "sv_trial_20270102"):
        with pytest.raises(ValueError, match="w5_receipt_target_must_be_the_local_test_db"):
            w5._infer_target_label("postgresql://127.0.0.1/sv_test_x", lie)


def test_uncovered_statement_blocks_its_domain_and_pattern_stays_strict() -> None:
    timings = {p: {"status": "ok"} for p in w5.PHASES}
    reg = w5.build_w5_pg_sql_registry(generated_registry_path=None, allow_handwritten_fallback=False)
    cov = {"flow_mode": "production", "by_domain": {"market": {"expected_writes": 55, "uncovered_writes": 1}}}
    _, by_dom = w5._cutover_blockers_attributed(
        d1_timings=timings, pg_timings=timings, registry=reg, domain_tables={}, coverage=cov
    )
    assert by_dom["market"] == ["uncovered_daily_writes:market:1"]

    item = {"domain": "ops", "sha8": "0", "match_mode": "pattern", "d1_sql": "UPDATE scheduler_locks SET owner=? WHERE lock_key IN (?,?)"}
    other = _rec("a::f", "write", "1", canonical_sql="UPDATE scheduler_locks SET expires_at=? WHERE lock_key IN (?)")
    assert not w5._manifest_write_matches_record(item, other)


def test_replay_uses_the_live_worker_vars() -> None:
    got = w5._production_worker_vars()
    for key in ("PAPER_DAILY_PLAN_OWNER", "PAPER_INTRADAY_ENTRY_OWNER", "FINLAB_BACKFILL_MODAL_TRIGGER_ENABLED"):
        assert got[key]
    assert "ENVIRONMENT" not in got and not any("://" in v for v in got.values())


def test_probe_returns_whole_written_row() -> None:
    assert w5._returning_all_columns("UPDATE t SET a='RETURNING x' WHERE b=? RETURNING id;") == "UPDATE t SET a='RETURNING x' WHERE b=? RETURNING *"
    assert w5._returning_all_columns("UPDATE ops.t AS q SET a=s.a FROM ops.s WHERE q.b=s.b", "t").endswith('RETURNING "q".*')
    assert w5._probe_row_diff_columns([{"id": 1, "v": 2.0}], [{"id": 1, "v": 3.0, "legacy_rowid": 9}], ["id"]) != []
    assert w5._probe_row_diff_columns([{"id": 1, "v": 2.0}], [{"id": 1, "v": 2.0, "legacy_rowid": 9}], ["id"]) == []


def test_kv_delete_and_carry_forward() -> None:
    replayer = w5c.CassetteReplayer(w5c.ExternalCassette(trade_date="2026-12-28", kv_snapshot={"a": "1", "b": "1"}))
    replayer.kv_put("a", "2")
    replayer.kv_delete("b")
    # Same KV dump on day 2: day 1's changes stay. A key the new dump really changed wins.
    assert replayer.kv_store.next_day({"a": "1", "b": "1"}).snapshot() == {"a": "2"}
    assert replayer.kv_store.next_day({"a": "9", "b": "1"}).snapshot() == {"a": "9"}


def test_cte_write_is_a_write() -> None:
    assert w5b.is_write_sql("WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM x")
    assert not w5b.is_write_sql("WITH x AS (SELECT 1 AS a) SELECT a FROM x")


def _export(root: Path, domain: str, rows: dict) -> Path:
    import hashlib

    out = root / domain
    out.mkdir(parents=True)
    tables = {}
    for table, items in rows.items():
        raw = "".join(json.dumps(r) + "\n" for r in items).encode("utf-8")
        (out / f"{table}.jsonl").write_bytes(raw)
        tables[table] = {"done": True, "rows": len(items), "jsonl_sha256": hashlib.sha256(raw).hexdigest()}
    (out / "export_state.json").write_text(json.dumps({"tables": tables}), encoding="utf-8")
    return out


def test_converter_loads_rows_before_triggers(tmp_path: Path) -> None:
    import sqlite3

    artifact = {"artifact_id": "a", "retention_class": "paper_shadow", "status": "payload_deleted", "domain": "ops",
                "business_date": "2026-12-01", "producer_run_id": "r", "r2_key": "k", "checksum": "c",
                "schema_version": "1", "created_at": "2026-12-01"}
    claim = {"artifact_id": "a", "r2_key": "k", "checksum": "c", "status": "done", "lease_until": "x",
             "next_attempt_at": "x", "claimed_at": "x"}
    src = _export(tmp_path / "e", "ops", {"run_artifacts": [artifact], "artifact_deletion_claims_v1": [claim]})
    assert w5j.convert_domain_jsonl_to_sqlite("ops", src, tmp_path / "s" / "ops.sqlite")["total_rows"] == 2
    con = sqlite3.connect(tmp_path / "s" / "ops.sqlite")
    assert con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='trigger'").fetchone()[0] > 0
    con.close()

    bad = _export(tmp_path / "e2", "ops", {"run_artifacts": [{**artifact, "new_prod_column": 1}]})
    with pytest.raises(w5j.JsonlConversionError, match="jsonl_unknown_column"):
        w5j.convert_domain_jsonl_to_sqlite("ops", bad, tmp_path / "s" / "bad.sqlite")


def test_cutoff_filter_works_on_append_only_tables(tmp_path: Path) -> None:
    import sqlite3

    db = tmp_path / "learning.sqlite"
    con = sqlite3.connect(db)
    con.executescript((w5j.DOMAIN_SCHEMAS_DIR / "learning.sql").read_text(encoding="utf-8"))
    con.executemany(
        "INSERT INTO paired_nav_frozen_manifests_v1 (snapshot_id, signal_date, source_run_id, frozen_at, payload_checksum, "
        "part_count, prospective, snapshot_kind) VALUES (?, ?, 'r', 'x', 'c', 1, 0, 'allocation_pair')",
        [("old", "2026-12-24"), ("new", "2026-12-29")],
    )
    con.commit()
    triggers = con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='trigger'").fetchone()[0]
    con.close()
    res = w5j.filter_baseline_before_date(db, "learning")
    assert res["tables"]["paired_nav_frozen_manifests_v1"]["rows_removed"] == 1
    con = sqlite3.connect(db)
    assert con.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='trigger'").fetchone()[0] == triggers
    con.close()


def test_day_cassette_builder_feeds_the_real_flows(tmp_path: Path) -> None:
    import sqlite3

    market, core, kv = tmp_path / "market.sqlite", tmp_path / "core.sqlite", tmp_path / "kv.json"
    for path, domain in ((market, "market"), (core, "core")):
        con = sqlite3.connect(path)
        con.executescript((w5j.DOMAIN_SCHEMAS_DIR / f"{domain}.sql").read_text(encoding="utf-8"))
        if domain == "market":
            con.execute(
                "INSERT INTO intraday_minute_bars (trade_date, symbol, minute_start, open, high, low, close, volume, source) "
                "VALUES ('2026-12-28', 'TEST', '2026-12-28T13:25:00+08:00', 1, 2, 1, 2, 5, 'x')"
            )
        con.commit()
        con.close()
    kv.write_text(json.dumps({"trading:config": "{}"}), encoding="utf-8")
    out = tmp_path / "cas" / "2026-12-28.json"
    base = ["--market-sqlite", str(market), "--core-sqlite", str(core), "--kv-json", str(kv), "--out-cassette", str(out)]
    assert w5j.main(["--cassette-date", "2026-12-28", *base]) == 0
    cassette = w5c.ExternalCassette.load(out)
    w5._assert_cassette_has_payloads(cassette)
    url = "https://query1.finance.yahoo.com/v8/finance/chart/TEST.TW?interval=1m&range=1d"
    assert w5c.CassetteReplayer(cassette).request_http("GET", url).status_code == 200
    assert cassette.metadata["quote_source"] == "reconstructed_from_intraday_minute_bars"
    # Without a fixture the day cannot start: broker_quotes alone is read by nobody in production mode.
    with pytest.raises(ValueError, match="w5_cassette_payload_missing"):
        w5._assert_cassette_has_payloads(
            w5c.ExternalCassette("2026-12-28", broker_quotes={"intraday_bars::2026-12-28": {"bars": [1]}},
                                 kv_snapshot={"trading:config": "{}"}))
    assert w5j.main(["--cassette-date", "2026-12-29", *base]) == 2


# ---------------------------------------------------------------------------
# SPEC §6.2 #1-#7 & §8.2 #7 Offline Invariants
# ---------------------------------------------------------------------------

def test_s62_1_committed_daily_writes_manifest_and_prefix_pattern_matching() -> None:
    manifest_path = w5.DEFAULT_EXPECTED_DAILY_WRITES_PATH
    assert manifest_path.is_file(), "Committed w5_expected_daily_writes.json must exist"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    summary = manifest["summary"]
    assert summary["raw_prod_insights_cutover_6domain"] == 241
    assert summary["raw_prod_insights_learning"] == 84
    assert summary["cutover_6domain_inventory_supplements"] >= 9
    assert summary["truncated_prefix_matched_count"] == 2

    # Prefix matching for >4096-char truncated SQL
    trunc_items = [w for w in manifest["writes"] if w.get("truncated")]
    assert len(trunc_items) == 2
    t0 = trunc_items[0]
    full_sql = t0["sql_prefix"] + ", extra_tail_col) VALUES (?, ?)"
    rec_trunc = _rec("fn", "write", "ffffffff", domain=t0["domain"], canonical_sql=full_sql, changes=1)
    assert w5._manifest_write_matches_record(t0, rec_trunc) is True

    # Dynamic IN (?+) pattern matching across different batch arities
    pat_item = {
        "domain": "core",
        "sha8": "11111111",
        "d1_sql": "UPDATE stocks SET in_current_watchlist=1 WHERE symbol IN (?,?,?,?)",
        "match_mode": "pattern",
        "normalized_pattern": w5b.normalize_dynamic_sql_pattern(
            "UPDATE stocks SET in_current_watchlist=1 WHERE symbol IN (?,?,?,?)"
        ),
    }
    rec_arity = _rec(
        "fn",
        "write",
        "22222222",
        domain="core",
        canonical_sql="UPDATE stocks SET in_current_watchlist=1 WHERE symbol IN (?,?)",
        changes=2,
    )
    assert w5._manifest_write_matches_record(pat_item, rec_arity) is True


def test_s62_2_single_statement_fallback_forbidden_for_paper_core_execution() -> None:
    for forbidden_dom in ("paper", "core", "execution"):
        with pytest.raises(ValueError, match=f"w5_single_stmt_fallback_forbidden_for_domain:{forbidden_dom}"):
            w5._compute_production_coverage(
                flow_mode="production",
                registry=w5.build_w5_pg_sql_registry(generated_registry_path=None, allow_handwritten_fallback=False),
                d1_executed_sql=[],
                pg_executed_sql=[],
                executed_functions=[],
                missing_registry_sql=[],
                single_statement_parity=[{"domain": forbidden_dom, "sha8": "abcd1234", "matched": True}],
            )


@pytest.mark.usefixtures("_empty_reviewed_manifest")
def test_s62_3_learning_non_blocking_and_cross_domain_function_attribution() -> None:
    # 1) Failure in learning-only write does NOT appear in cutover blockers (only learning_blockers)
    learning_only_manifest = {"writes": [{"domain": "learning", "sha8": "deadbeef"}]}
    ev = w5._run_evidence({"executed_functions": []}, {"executed_functions": []}, [], [], learning_only_manifest)
    assert ev["blockers"] == []
    assert ev["learning_blockers"] == ["daily_write_without_effect:1"]

    # 2) Cross-domain function failure (runDailySnapshot -> paper, core, market, ops) marks ALL touched domains
    step_fail = _step("worker/src/lib/paperWorkerTasks.ts::runDailySnapshot", status="partial", error_code="boom")
    ev_cross = _evidence([step_fail])
    for dom in ("paper", "core", "market", "ops"):
        assert any("runDailySnapshot" in b for b in ev_cross["domain_blockers"].get(dom, [])), f"missing blocker for {dom}"
    assert "research" not in ev_cross["domain_blockers"]


def test_s62_5_custom_bridge_removed_and_pg_mode_refuses_bridge_sql() -> None:
    assert not (w5.SCRIPT_DIR / "w5_loopback_bridge.py").exists()
    cas = w5c.CassetteReplayer(w5c.ExternalCassette(trade_date="2026-12-28", kv_snapshot={"trading:config": "{}"}))
    srv = w5b.W5LocalSupportServer(
        engine="pg",
        cassette=cas,
        sql_executor=lambda *_a: ([], 0, None, "pg"),
        trade_date="2026-12-28",
    )
    with pytest.raises(RuntimeError, match="w5_custom_pg_bridge_removed"):
        srv._handle_bridge_op("sql", {"domain": "paper", "sql": "SELECT 1", "args": []})
    with pytest.raises(RuntimeError, match="w5_custom_pg_bridge_removed"):
        srv._handle_bridge_op("batch", {"statements": [{"domain": "paper", "sql": "SELECT 1", "args": []}]})


def test_s62_7_clock_rewriting_pins_both_sqlite_and_pg() -> None:
    ts = "2026-12-28 05:30:00"
    sq = w5b.rewrite_sqlite_clock_sql(
        "UPDATE t SET updated_at = datetime('now'), ts = CURRENT_TIMESTAMP WHERE d = date('now')",
        ts,
    )
    assert "'now'" not in sq and "CURRENT_TIMESTAMP" not in sq
    assert sq.count(f"'{ts}'") == 3

    pg = w5b.rewrite_pg_clock_sql(
        "UPDATE t SET updated_at = timezone('UTC', now()), ts = CURRENT_TIMESTAMP, c = statement_timestamp() AT TIME ZONE 'UTC'",
        ts,
    )
    assert "now()" not in pg.lower() and "current_timestamp" not in pg.lower() and "statement_timestamp()" not in pg.lower()
    assert f"TIMESTAMP '{ts}'" in pg and f"TIMESTAMPTZ '{ts}+00'" in pg


def test_s82_7_receipt_metadata_fields_complete() -> None:
    base = {"schema_version": w5.REPORT_SCHEMA_VERSION, "cutover_verdict": "GO", "per_day": [{"trade_date": "2026-12-28", "pre_market_deadline_check": {"passed": True, "pg_ms": 12.3}}]}
    stamped = w5._attach_receipt_metadata(
        dict(base),
        receipt_kind="three_day_parity",
        git_sha="a" * 40,
        started_at="2026-12-28T01:00:00Z",
        finished_at="2026-12-28T01:05:00Z",
        target="sv_trial_20270102",
    )
    for field in ("git_sha", "started_at", "finished_at", "target", "raw_output_sha256", "receipt_kind"):
        assert stamped[field]
        assert stamped["receipt"][field] == stamped[field]
    assert len(stamped["raw_output_sha256"]) == 64

    lat = w5.build_premarket_latency_receipt(stamped)
    assert lat["receipt_kind"] == "premarket_0845_latency"
    assert lat["passed"] is True and lat["verdict"] == "NO_GO"  # local time is not 08:45 evidence
    for field in ("git_sha", "started_at", "finished_at", "target", "raw_output_sha256"):
        assert lat["receipt"][field]


# ---------------------------------------------------------------------------
# CR r3 #10, #11, #12 & SA Decisions D1–D5 Offline Tests
# ---------------------------------------------------------------------------

def test_cr_r3_10_python_http_gcs_modal_cassette_replay_and_fail_closed() -> None:
    import gzip
    import urllib.request

    # 1) run_pipeline_v2_from_premarket is wired as a required controller flow touching core
    assert ("pre_market", "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket") in w5b.REQUIRED_CONTROLLER_PRODUCTION_FLOWS
    assert "core" in w5b.PRODUCTION_FLOW_DOMAINS["ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2_from_premarket"]

    # 2) CassetteRecorder records HTTP, GCS (text + gzip bytes), and Modal fixtures
    rec = w5c.CassetteRecorder("2026-12-28")
    rec.record_http_fixture("GET", "https://example.invalid/modal/health", status_code=200, body={"ok": True, "v": 2})
    gz_payload = gzip.compress(b'{"state":{"run_date":"2026-12-28"}}')
    rec.record_gcs_object("gs://sv-test-bucket/pipeline-v2/premarket/2026-12-28/abc/morning-input.json", '{"receipt":{}}')
    rec.record_gcs_object("gs://sv-test-bucket/pipeline-v2/premarket/2026-12-28/abc/l3.json.gz", gz_payload)
    rec.record_modal_inference("batch_predict", "2026-12-28", {"predictions": [{"symbol": "2330"}]})
    cas = w5c.ExternalCassette.from_dict(rec.build().to_dict())

    replayer = w5c.CassetteReplayer(cas, engine_label="d1")
    with replayer.active(allow_loopback=True):
        # Recorded HTTP replays deterministically via urllib (and httpx if installed)
        with urllib.request.urlopen("https://example.invalid/modal/health") as resp:
            assert resp.status == 200
            assert json.loads(resp.read().decode("utf-8")) == {"ok": True, "v": 2}
        try:
            import httpx  # type: ignore[import-not-found]
        except Exception:
            httpx = None
        if httpx is not None:
            r = httpx.Client().get("https://example.invalid/modal/health")
            assert r.status_code == 200 and r.json() == {"ok": True, "v": 2}

        # Unrecorded HTTP fails closed
        with pytest.raises(w5c.OutboundNetworkBlockedError):
            urllib.request.urlopen("https://example.invalid/unrecorded")

        # Isolated InMemoryGcsStore replays both UTF-8 JSON and gzip binary bytes
        gcs_client = w5c.InMemoryGcsClient(replayer.gcs_store)
        b = gcs_client.bucket("sv-test-bucket")
        assert b.blob("pipeline-v2/premarket/2026-12-28/abc/morning-input.json").download_as_text() == '{"receipt":{}}'
        assert b.blob("pipeline-v2/premarket/2026-12-28/abc/l3.json.gz").download_as_bytes() == gz_payload
        # Immutable write succeeds once, then raises PreconditionFailed on duplicate generation=0
        new_blob = b.blob("pipeline-v2/premarket/2026-12-28/abc/serving-publication.json")
        new_blob.upload_from_string('{"ok":true}', if_generation_match=0)
        assert new_blob.exists()
        _, precond_cls = w5c._gcs_exception_classes()
        with pytest.raises(precond_cls):
            new_blob.upload_from_string('{"ok":false}', if_generation_match=0)

    # Diagnostic mode records unrecorded Python HTTP and returns 503 instead of aborting
    diag_replayer = w5c.CassetteReplayer(cas, engine_label="pg")
    diag_replayer.active_function = "ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2"
    with diag_replayer.active(allow_loopback=True, allow_missing_http_fallback=True):
        with urllib.request.urlopen("https://example.invalid/missing/1234") as resp:
            assert resp.status == 503
    assert ("ml-controller/graphs/daily_pipeline_v2.py::run_pipeline_v2", "GET", "example.invalid/missing/<id>") in diag_replayer.unrecorded_http


def test_cr_r3_11_custom_pg_d1_rest_proxy_refused_and_session_required(tmp_path: Path) -> None:
    import urllib.error
    import urllib.request

    cas = w5c.CassetteReplayer(w5c.ExternalCassette(trade_date="2026-12-28", kv_snapshot={"trading:config": "{}"}))
    srv = w5b.W5LocalSupportServer(
        engine="pg",
        cassette=cas,
        sql_executor=lambda *_a: ([], 0, None, "pg"),
        trade_date="2026-12-28",
    )
    srv.start()
    try:
        req = urllib.request.Request(
            f"{srv.url}/client/v4/accounts/w5-local-account/d1/database/w5-core/query",
            data=json.dumps({"sql": "SELECT 1", "params": []}).encode("utf-8"),
            headers={"Authorization": f"Bearer {srv.token}", "Content-Type": "application/json"},
            method="POST",
        )
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(req)
        assert exc_info.value.code == 500
        body = json.loads(exc_info.value.read().decode("utf-8"))
        assert "w5_custom_pg_proxy_removed" in body["errors"][0]["message"]
    finally:
        srv.stop()

    # PG mode MUST fail closed if real PR #980 node_proxy_session is omitted
    dummy_reg = tmp_path / "reg.json"
    dummy_reg.write_text('{"static":[]}', encoding="utf-8")
    with pytest.raises(ValueError, match="w5_pg_mode_requires_node_pg_proxy_session"):
        w5b.run_node_production_flows(
            bridge=srv,
            bundle_path=tmp_path / "bundle.cjs",
            trade_date="2026-12-28",
            engine="pg",
            pg_dsn="postgresql://postgres@127.0.0.1:55609/sv_test_dummy",
            pg_registry_path=dummy_reg,
            node_proxy_session=None,
        )


def test_cr_r3_12_m1c_runbook_present_and_complete() -> None:
    runbook = w5.SCRIPT_DIR / "W5_M1C_RUNBOOK.md"
    assert runbook.is_file(), "M1-c runbook scripts/cloudsql/W5_M1C_RUNBOOK.md must exist"
    text = runbook.read_text(encoding="utf-8")
    for required_token in (
        "--official-market-sqlite",
        "--allow-missing-http-diagnostic",
        "--carry-forward",
        "--out-gate-receipt",
        "--scenario-days",
        "--premarket-latency-only",
        "--cloud-run-rtt-ms",
        "p5_infra_prereqs_probe.py",
        "sv_trial_",
        "NO_GO",
        "LC_COLLATE=C",
    ):
        assert required_token in text, f"Runbook missing required guidance token: {required_token}"


@pytest.mark.usefixtures("_empty_reviewed_manifest")
def test_sa_d1_non_daily_exclusions_require_claude_signature(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    committed = json.loads((w5.SCRIPT_DIR / "w5_expected_daily_writes.json").read_text(encoding="utf-8"))
    excl = committed.get("non_daily_exclusions") or []
    assert len(excl) == 17  # 4 deploy + 2 market retention (Claude-signed per SA 12/28 #1) + 11 pending; 36f3e4e9 & 22799f1c removed per SA #3
    assert all(e.get("signed_by") in (None, "claude") and e["reason"] and e["cadence"] for e in excl)
    signed_shas = {e["sha8"] for e in excl if e.get("signed_by") == "claude"}
    assert signed_shas == {"01618cfc", "63d8ba1e", "f827b779", "8bb91cb0", "4d28e42b", "8190743f"}
    all_excl_shas = {e["sha8"] for e in excl}
    assert "36f3e4e9" not in all_excl_shas and "22799f1c" not in all_excl_shas
    only_non_restored = {e["sha8"] for e in excl if e.get("only_non_restored_jobs") is True}
    assert only_non_restored == {"4d28e42b", "8190743f", "144ecafb"}

    reg = w5.build_w5_pg_sql_registry(generated_registry_path=None, allow_handwritten_fallback=False)
    manifest_unsigned = {
        "writes": [{"domain": "paper", "sha8": "01618cfc", "d1_sql": "INSERT OR IGNORE INTO d1_migrations (name) VALUES ('0016')"}],
        "non_daily_exclusions": [
            {"domain": "paper", "sha8": "01618cfc", "reason": "deploy migration", "cadence": "on_deploy", "signed_by": None}
        ],
    }
    cov_unsigned = w5._compute_production_coverage(
        flow_mode="production", registry=reg, d1_executed_sql=[], pg_executed_sql=[],
        executed_functions=[], missing_registry_sql=[], expected_daily_sql=manifest_unsigned,
    )
    assert cov_unsigned["by_domain"]["paper"]["uncovered_writes"] == 1
    assert len(cov_unsigned["pending_non_daily_exclusions"]) == 1
    assert cov_unsigned["signed_non_daily_exclusions"] == []

    # AGY self-signing MUST NOT exclude the statement
    manifest_agy = {
        **manifest_unsigned,
        "non_daily_exclusions": [{**manifest_unsigned["non_daily_exclusions"][0], "signed_by": "agy"}],
    }
    cov_agy = w5._compute_production_coverage(
        flow_mode="production", registry=reg, d1_executed_sql=[], pg_executed_sql=[],
        executed_functions=[], missing_registry_sql=[], expected_daily_sql=manifest_agy,
    )
    assert cov_agy["by_domain"]["paper"]["uncovered_writes"] == 1

    # A signature that only exists in a local file is not a signature
    manifest_claude = {
        **manifest_unsigned,
        "non_daily_exclusions": [{**manifest_unsigned["non_daily_exclusions"][0], "signed_by": "claude"}],
    }
    cov_claude = w5._compute_production_coverage(
        flow_mode="production", registry=reg, d1_executed_sql=[], pg_executed_sql=[],
        executed_functions=[], missing_registry_sql=[], expected_daily_sql=manifest_claude,
    )
    assert cov_claude["by_domain"]["paper"]["uncovered_writes"] == 1

    # Signed in the reviewed repo manifest: leaves both the coverage denominator and the no-effect check
    repo = tmp_path / "reviewed.json"
    repo.write_text(json.dumps(manifest_claude), encoding="utf-8")
    monkeypatch.setattr(w5, "DEFAULT_EXPECTED_DAILY_WRITES_PATH", repo)
    cov_claude = w5._compute_production_coverage(
        flow_mode="production", registry=reg, d1_executed_sql=[], pg_executed_sql=[],
        executed_functions=[], missing_registry_sql=[], expected_daily_sql=manifest_claude,
    )
    assert cov_claude["by_domain"]["paper"]["expected_writes"] == 0
    assert cov_claude["by_domain"]["paper"]["uncovered_writes"] == 0
    assert len(cov_claude["signed_non_daily_exclusions"]) == 1
    ev_claude = _evidence([_step("a::f")], manifest=manifest_claude)
    assert not any("daily_write_without_effect" in b for b in ev_claude["blockers"])


def test_sa_d2_three_day_union_and_scenario_day_separation() -> None:
    reg = w5.build_w5_pg_sql_registry(generated_registry_path=None, allow_handwritten_fallback=False)
    manifest = {
        "writes": [
            {"domain": "core", "sha8": "aaaaaaaa", "d1_sql": "INSERT INTO daily_recommendations (date) VALUES (?)"},
            {"domain": "paper", "sha8": "bbbbbbbb", "d1_sql": "UPDATE paper_orders SET status='HALTED' WHERE id=?"},
        ]
    }
    real_rec = w5b.ExecutedSqlRecord(
        phase="post_market", function="worker/src/lib/marketScreener.ts::runBottomUpScreener",
        domain="core", direction="write", sha8="aaaaaaaa",
        canonical_sql="INSERT INTO daily_recommendations (date) VALUES (?)",
        registry_source="node_pg_proxy", tables_written=("daily_recommendations",), changes=1,
    )
    scenario_rec = w5b.ExecutedSqlRecord(
        phase="intraday", function="worker/src/lib/paperEntryTasks.ts::runIntradayCheck",
        domain="paper", direction="write", sha8="bbbbbbbb",
        canonical_sql="UPDATE paper_orders SET status='HALTED' WHERE id=?",
        registry_source="ts_pg_d1_adapter", tables_written=("paper_orders",), changes=1,
    )
    cov = w5._compute_production_coverage(
        flow_mode="production",
        registry=reg,
        d1_executed_sql=[real_rec],
        pg_executed_sql=[real_rec],
        executed_functions=[],
        missing_registry_sql=[],
        expected_daily_sql=manifest,
        scenario_pg_executed_sql=[("trading_halt", scenario_rec)],
    )
    assert cov["flow_covered_write_count"] == 1
    assert cov["scenario_covered_write_count"] == 1
    assert cov["uncovered_write_statements"] == []
    assert [x["sha8"] for x in cov["covered_by_real_days"]] == ["aaaaaaaa"]
    assert [(x["sha8"], x["scenario_name"]) for x in cov["covered_by_scenario_days"]] == [("bbbbbbbb", "trading_halt")]


def test_sa_d3_d4_gate_receipt_target_local_replay_and_prev_day(tmp_path: Path) -> None:
    raw = tmp_path / "raw.json"
    raw.write_text("{}", encoding="utf-8")
    report = {
        "mode": "multi_day", "cutover_verdict": "GO", "cutover_blockers": [], "git_sha": "a" * 40, "target": "sv_test_x",
        "started_at": "2027-01-02T01:00:00Z", "finished_at": "2027-01-02T02:00:00Z", "unexplained_diff_count": 0,
        "days": ["2026-12-28", "2026-12-29", "2026-12-30"],
        "domain_rollup": {d: {"unexplained_diff_count": 0, "cutover_verdict": "GO"} for d in w5.CUTOVER_DOMAINS},
        "domain_verdicts": {d: "GO" for d in w5.CUTOVER_DOMAINS},
    }
    rec = w5.build_w5_gate_receipt(report, raw)
    assert rec["target"] == "local_replay" and rec["local_db_name"] == "sv_test_x"
    assert all(rec["domain_verdicts"][d] == "GO" for d in w5.CUTOVER_DOMAINS)

    # D4: Any single cutover domain NO_GO MUST reject gate receipt even if top-level says GO
    bad_dom_report = {**report, "domain_rollup": {**report["domain_rollup"], "paper": {"unexplained_diff_count": 0, "cutover_verdict": "NO_GO"}}}
    with pytest.raises(ValueError, match="w5_gate_receipt_requires_all_cutover_domains_go:paper"):
        w5.build_w5_gate_receipt(bad_dom_report, raw)

    # D5: Prev-day T-1 receipt
    prev_report = {
        "trade_date": "2027-01-08", "cutover_verdict": "GO", "cutover_blockers": [], "git_sha": "b" * 40, "target": "sv_test_t1",
        "started_at": "2027-01-08T08:00:00Z", "finished_at": "2027-01-08T08:15:00Z", "unexplained_diff_count": 0,
        "domains": {d: {"unexplained_diff_count": 0, "cutover_verdict": "GO"} for d in w5.CUTOVER_DOMAINS},
        "domain_verdicts": {d: "GO" for d in w5.CUTOVER_DOMAINS},
    }
    prev_rec = w5.build_w5_prev_day_gate_receipt(prev_report, raw)
    assert prev_rec["schema_version"] == "stockvision-w5-e2e-parity-prev-day-v1"
    assert prev_rec["target"] == "local_replay" and prev_rec["trading_days"] == ["2027-01-08"]


def test_sa_d5_trial_latency_dsn_guard_fail_closed() -> None:
    assert w5._assert_safe_local_trial_dsn("postgresql://ro@127.0.0.1:5432/sv_trial_20270102") == "sv_trial_20270102"
    assert w5._assert_safe_local_trial_dsn("postgresql://ro@localhost:5432/sv_trial_w5") == "sv_trial_w5"
    for bad_dsn in (
        "postgresql://ro@127.0.0.1:5432/sv_prod",
        "postgresql://ro@127.0.0.1:5432/sv_formal",
        "postgresql://ro@127.0.0.1:5432/sv_test_982r4",
        "postgresql://ro@10.0.0.5:5432/sv_trial_20270102",
        "postgresql://ro@127.0.0.1:5432/sv_trial_20270102?host=10.0.0.5",
    ):
        with pytest.raises(ValueError, match="w5_trial_dsn_"):
            w5._assert_safe_local_trial_dsn(bad_dsn)


# ---------------------------------------------------------------------------
# CR r4：會誤判通過的路
# ---------------------------------------------------------------------------


def test_swallowed_external_failures_are_still_recorded() -> None:
    cas = w5c.CassetteReplayer(w5c.ExternalCassette(trade_date="2026-12-28"))
    cas.active_function = "a::f"
    with cas.active(allow_loopback=True):
        for call in (
            lambda: cas.fetch_modal_inference("batch_predict", "2026-12-28"),
            lambda: cas.gcs_store.download_bytes("b", "x/y1.json"),
            lambda: socket.create_connection(("203.0.113.9", 443), timeout=1),
        ):
            with pytest.raises(Exception):
                call()
    assert {k[1] for k in cas.unrecorded_http} == {"MODAL", "GCS", "SOCKET"}
    assert all(k[0] == "a::f" for k in cas.unrecorded_http)


def test_same_url_with_different_payload_blocks_go() -> None:
    def calls(body: str) -> dict:
        cas = w5c.CassetteReplayer(
            w5c.ExternalCassette(trade_date="2026-12-28", http_fixtures={"POST https://x.invalid/order": {"status_code": 200, "body": "{}"}})
        )
        srv = w5b.W5LocalSupportServer(engine="d1", cassette=cas, sql_executor=None, trade_date="2026-12-28")  # type: ignore[arg-type]
        srv._handle_bridge_op("frozen_fetch", {"method": "POST", "url": "https://x.invalid/order", "body": body})
        return {
            "executed_functions": [_step("a::f")],
            "external_calls": [
                {"function": "a::f", "method": m, "target": t, "payload_sha16": h, "count": c}
                for (_f, m, t, h), c in cas.external_calls.items()
            ],
        }

    same = w5._run_evidence(calls('{"qty":1}'), calls('{"qty":1}'), [], [], None)
    diff = w5._run_evidence(calls('{"qty":1}'), calls('{"qty":999}'), [], [], None)
    assert not any("external_request_mismatch" in b for b in same["blockers"])
    assert "external_request_mismatch:POST https://x.invalid/order" in diff["blockers"]


def test_gate_receipts_never_default_a_missing_domain_to_go(tmp_path: Path) -> None:
    raw = tmp_path / "raw.json"
    raw.write_text("{}", encoding="utf-8")
    base = {
        "cutover_verdict": "GO", "cutover_blockers": [], "git_sha": "a" * 40, "target": "sv_test_x", "unexplained_diff_count": 0,
        "started_at": "2027-01-02T01:00:00Z", "finished_at": "2027-01-02T02:00:00Z",
        "domain_verdicts": {d: "GO" for d in w5.CUTOVER_DOMAINS},
    }
    partial = {d: {"unexplained_diff_count": 0, "cutover_verdict": "GO"} for d in w5.CUTOVER_DOMAINS if d != "paper"}
    with pytest.raises(ValueError, match="all_cutover_domains_go:paper"):
        w5.build_w5_gate_receipt({**base, "mode": "multi_day", "days": ["a", "b", "c"], "domain_rollup": partial}, raw)
    with pytest.raises(ValueError, match="all_cutover_domains_go:paper"):
        w5.build_w5_prev_day_gate_receipt({**base, "trade_date": "2027-01-08", "domains": partial}, raw)


def test_days_must_run_in_calendar_order(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="days_must_be_ascending"):
        w5.run_multi_day_e2e_parity(
            days=["2026-12-30", "2026-12-28", "2026-12-29"], snapshot_root=tmp_path, cassette_root=tmp_path,
            pg_dsn="postgresql://127.0.0.1/sv_test_x",
        )


def test_latency_projection_needs_replayed_statements() -> None:
    assert w5.project_premarket_ms(None, 2.0, 10.0) == (0.0, 0)
    day = {
        "coverage": {"executed_functions": [{"phase": "pre_market", "statements": 400}, {"phase": "intraday", "statements": 9}]},
        "pre_market_deadline_check": {"pg_ms": 1000.0},
    }
    assert w5.project_premarket_ms({"per_day": [day]}, 2.0, 10.0) == (1810.0, 400)


def test_manifest_builder_extends_the_reviewed_manifest(tmp_path: Path) -> None:
    repo = json.loads((w5.SCRIPT_DIR / "w5_expected_daily_writes.json").read_text(encoding="utf-8"))
    new = tmp_path / "new.json"
    new.write_text(
        json.dumps({"source": "t", "statements": [{"domain": "ops", "sql": "UPDATE brand_new SET a=? WHERE b=?", "runs_7d_estimated": 1}]}),
        encoding="utf-8",
    )
    out = tmp_path / "merged.json"
    assert w5m.main(["--input", str(new), "--out", str(out)]) == 0
    merged = json.loads(out.read_text(encoding="utf-8"))
    assert len(merged["writes"]) == len(repo["writes"]) + 1
    assert merged["non_daily_exclusions"] == repo["non_daily_exclusions"]
    assert w5._run_evidence({}, {}, [], [], merged)["blockers"] and not any(
        "daily_sql_manifest_incomplete" in b for b in w5._run_evidence({}, {}, [], [], merged)["blockers"]
    )


def test_gate_receipt_never_contradicts_its_raw_file(tmp_path: Path) -> None:
    """PR #981 `raw_conflict_problems`: a field present in both files must be identical."""
    report = {
        "mode": "multi_day", "cutover_verdict": "GO", "cutover_blockers": [], "git_sha": "a" * 40, "target": "sv_test_x",
        "started_at": "2027-01-02T01:00:00Z", "finished_at": "2027-01-02T02:00:00Z",
        "unexplained_diff_count": 0, "unexplained_diff_rows": [], "days": ["2026-12-28", "2026-12-29", "2026-12-30"],
        "domain_rollup": {d: {"unexplained_diff_count": 0, "cutover_verdict": "GO"} for d in w5.CUTOVER_DOMAINS},
        "domain_verdicts": {**{d: "GO" for d in w5.CUTOVER_DOMAINS}, "learning": "NO_GO"},
    }
    raw = tmp_path / "raw.json"
    raw.write_text(json.dumps(report), encoding="utf-8")
    rec = w5.build_w5_gate_receipt(report, raw)
    checked = ("git_sha", "trading_days", "cutover_verdict", "domain_verdicts", "unexplained_diffs", "unexplained_diffs_by_domain")
    assert [k for k in checked if k in report and report[k] != rec[k]] == []
    # The real report builders must not reuse a receipt field name for something of another shape
    src = Path(w5.__file__).read_text(encoding="utf-8")
    assert '"unexplained_diffs": all_unexplained' not in src and '"unexplained_diffs": unexplained_diffs' not in src
    assert w5._companion_raw_path(tmp_path / "w5_parity_receipt.json").name == "w5_parity_raw.json"


def test_cr_r4_5_sqlite_clock_default_injection_pins_all_insert_forms() -> None:
    """CR r4 #5/#16 + SA #5: Omitted SQLite DEFAULT clock columns are injected deterministically."""
    import sqlite3

    con = sqlite3.connect(":memory:")
    con.execute(
        "CREATE TABLE t_clk ("
        "id INTEGER PRIMARY KEY, "
        "name TEXT, "
        "created_at TEXT DEFAULT CURRENT_TIMESTAMP, "
        "updated_at TEXT DEFAULT (datetime('now')), "
        "iso_at TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')), "
        "expire_at TEXT DEFAULT (datetime('now', '+400 days'))"
        ")"
    )
    pinned = "2026-12-28 06:20:00"
    q1 = w5b.inject_sqlite_clock_defaults(con, "INSERT INTO t_clk (id, name) VALUES (1, 'a, (b)')", pinned)
    con.execute(q1)
    q2 = w5b.inject_sqlite_clock_defaults(
        con,
        "INSERT INTO t_clk (id, name, created_at) VALUES (2, 'x', '2020-01-01 00:00:00'), (3, 'y', '2021-01-01 00:00:00')",
        pinned,
    )
    con.execute(q2)
    q3 = w5b.inject_sqlite_clock_defaults(
        con,
        "INSERT INTO t_clk (id, name) SELECT 4, 'sel' WHERE NOT EXISTS (SELECT 1 FROM t_clk WHERE id=4)",
        pinned,
    )
    con.execute(q3)
    rows = con.execute("SELECT id, created_at, updated_at, iso_at, expire_at FROM t_clk ORDER BY id").fetchall()
    assert rows[0] == (1, "2026-12-28 06:20:00", "2026-12-28 06:20:00", "2026-12-28T06:20:00.000Z", "2028-02-01 06:20:00")
    assert rows[1][1] == "2020-01-01 00:00:00" and rows[1][2] == "2026-12-28 06:20:00"
    assert rows[2][1] == "2021-01-01 00:00:00" and rows[2][2] == "2026-12-28 06:20:00"
    assert rows[3] == (4, "2026-12-28 06:20:00", "2026-12-28 06:20:00", "2026-12-28T06:20:00.000Z", "2028-02-01 06:20:00")
    con.close()


def test_sa_ruling_2_pre_market_sql_profile_and_dollar_param_conversion() -> None:
    """SA Ruling #2: Pre-market SQL profile aggregates PG statements and converts $N -> %s safely."""
    recs = [
        w5b.ExecutedSqlRecord(
            phase="pre_market", function="f", domain="core", direction="read", sha8="11111111",
            canonical_sql="SELECT * FROM stocks WHERE id=?", registry_source="ts_pg_d1_adapter",
            pg_sql="SELECT * FROM core.stocks WHERE id = $1 AND symbol <> 'a$1b'", sample_params=(1,), elapsed_ms=1.5,
        ),
        w5b.ExecutedSqlRecord(
            phase="pre_market", function="f", domain="core", direction="read", sha8="11111111",
            canonical_sql="SELECT * FROM stocks WHERE id=?", registry_source="ts_pg_d1_adapter",
            pg_sql="SELECT * FROM core.stocks WHERE id = $1 AND symbol <> 'a$1b'", sample_params=(1,), elapsed_ms=2.5,
        ),
        w5b.ExecutedSqlRecord(
            phase="intraday", function="g", domain="paper", direction="read", sha8="22222222",
            canonical_sql="SELECT 1", registry_source="ts_pg_d1_adapter", pg_sql="SELECT 1", elapsed_ms=1.0,
        ),
    ]
    prof = w5.build_pre_market_sql_profile(recs)
    assert len(prof) == 1 and prof[0]["count"] == 2 and prof[0]["local_exec_ms"] == 4.0
    psy_sql, psy_params = w5._pg_dollar_to_psycopg_params(prof[0]["pg_sql"], prof[0]["sample_params"])
    assert psy_sql == "SELECT * FROM core.stocks WHERE id = %s AND symbol <> 'a$1b'"
    assert psy_params == [1]
    assert w5.CLOCK_MAX_SKEW_SECONDS == 2.0


def test_cr_r5_sqlite_clock_default_keeps_the_columns_own_expression() -> None:
    import sqlite3

    conn = sqlite3.connect(":memory:")
    conn.execute(
        "CREATE TABLE t (id INTEGER, a TEXT DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now')), "
        "b TEXT DEFAULT (strftime('%s','now')), c TEXT DEFAULT (datetime('now','-1 month')))"
    )
    sql = w5b.inject_sqlite_clock_defaults(conn, "INSERT INTO t (id) VALUES (1)", "2026-12-28 05:30:00")
    conn.execute(sql)
    assert conn.execute("SELECT a, b, c FROM t").fetchone() == (
        "2026-12-28T05:30:00Z", "1798435800", "2026-11-28 05:30:00",
    )


def test_cr_r5_read_digest_sees_clock_column_differences() -> None:
    good = [{"id": 1, "created_at": "2026-12-28 05:30:00"}]
    bad = [{"id": 1, "created_at": "2026-12-28T13:30:00+08:00"}]
    assert w5b.result_digests(good) == w5b.result_digests([dict(good[0])])
    assert w5b.result_digests(good) != w5b.result_digests(bad)


def test_cr_r5_missing_gcs_input_stays_a_gap_when_the_flow_writes_it_back() -> None:
    base = "pipeline-v2/premarket/2026-12-28/run/"
    for name, is_gap in (
        ("phases/node_write_d1.json.gz", False), ("l3-receipt.json", True), ("state/latest.json", True),
    ):
        rep = w5c.CassetteReplayer(w5c.ExternalCassette(trade_date="2026-12-28"))
        with pytest.raises(Exception):
            rep.gcs_store.download_bytes("b", base + name)
        rep.gcs_store.upload_bytes("b", base + name, b"x", if_generation_match=0)
        assert bool(rep.unrecorded_http) is is_gap, name


def test_sa_1228_ruling_1_2_market_signed_exclusions_and_paused_job_enforcement() -> None:
    """SA 12/28 #1 & #2: market:4d28e42b/8190743f are Claude-signed ONLY when all 5 cleanup jobs are PAUSED;
    ops:144ecafb remains unsigned (single_statement_parity) with corrected caller note.
    """
    manifest = json.loads(w5.DEFAULT_EXPECTED_DAILY_WRITES_PATH.read_text(encoding="utf-8"))
    by_key = {(e["domain"], e["sha8"]): e for e in manifest["non_daily_exclusions"]}

    for sha in ("4d28e42b", "8190743f"):
        entry = by_key[("market", sha)]
        assert entry["signed_by"] == "claude"
        assert set(entry["required_paused_jobs"]) == set(w5.MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS)

    ops_144 = by_key[("ops", "144ecafb")]
    assert ops_144["signed_by"] is None
    assert ops_144["recommended_action"] == "single_statement_parity"
    assert "不會觸發" in ops_144["callers"]

    lrn_104 = by_key[("learning", "10432722")]
    assert lrn_104["signed_by"] is None
    assert "手動" in lrn_104["callers"]

    signed_keys, signed_list, _pending = w5._extract_non_daily_exclusions(manifest)
    assert ("market", "4d28e42b") in signed_keys and ("market", "8190743f") in signed_keys
    assert ("ops", "144ecafb") not in signed_keys

    # Missing scheduler states in production mode -> fail closed
    blockers_missing, cond_missing = w5._evaluate_market_exclusion_paused_jobs(signed_list, None, flow_mode="production")
    assert blockers_missing == ["required_paused_jobs_unverified:market"]
    assert cond_missing is not None and cond_missing["all_paused"] is None

    # All 5 required jobs PAUSED (gcloud list JSON format) -> pass
    gcloud_all_paused = [
        {"name": f"projects/p/locations/asia-east1/jobs/{j}", "state": "PAUSED"}
        for j in w5.MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS
    ]
    blockers_ok, cond_ok = w5._evaluate_market_exclusion_paused_jobs(
        signed_list, w5._parse_scheduler_states(gcloud_all_paused), flow_mode="production"
    )
    assert blockers_ok == []
    assert cond_ok is not None and cond_ok["all_paused"] is True

    # Any ONE job ENABLED (e.g. market-short or weekly-cleanup) -> NO_GO blocker
    for bad_job in ("retention-hot-window-drain-market-short", "weekly-cleanup"):
        states = {j: "PAUSED" for j in w5.MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS}
        states[bad_job] = "ENABLED"
        blockers_bad, cond_bad = w5._evaluate_market_exclusion_paused_jobs(signed_list, states, flow_mode="production")
        assert blockers_bad == [f"required_paused_job_not_paused:{bad_job}:ENABLED"]
        assert cond_bad is not None and cond_bad["all_paused"] is False


def test_sa_1228_1212_rebuilt_official_fixtures_roundtrip_and_mismatch_nogo(tmp_path: Path) -> None:
    """12/28 12:12 SA ruling: rebuild official HTTP fixtures from D1 rows, verify via real TS+Python parsers,
    reject round-trip mismatch (-> NO_GO), tag provenance (rebuilt_from_d1 / synthetic), and disclose in receipt.
    """
    import sqlite3

    trade_date = "2026-12-28"
    snap_dir = tmp_path / "snap"
    w5.seed_synthetic_trading_day_snapshot(snap_dir, trade_date)

    # Seed official canonical_trading_restrictions + canonical_futures_daily + intraday_minute_bars into market.sqlite
    mcon = sqlite3.connect(str(snap_dir / "market.sqlite"))
    mcon.execute(
        "INSERT OR REPLACE INTO intraday_minute_bars (trade_date, symbol, minute_start, open, high, low, close, volume, source) "
        "VALUES ('2026-12-28', '2330', '2026-12-28T13:25:00+08:00', 1050.0, 1060.0, 1048.0, 1058.0, 1200, 'test')"
    )
    mcon.execute(
        "INSERT OR REPLACE INTO canonical_trading_restrictions "
        "(symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active) VALUES "
        "('2330', 'disposition', 'LISTED', '2026-12-28', '2027-01-12', 'official.twse_punish', '2026-12-28', 'disposition:2330:連續三個營業日', 'https://www.twse.com.tw/', '{\"name\":\"台積電\",\"announced_date\":\"2026-12-28\"}', 1),"
        "('2454', 'attention', 'LISTED', '2026-12-28', NULL, 'official.twse_notice', '2026-12-28', 'attention:2454:第一款', 'https://www.twse.com.tw/', '{\"name\":\"聯發科\",\"announced_date\":\"2026-12-28\"}', 1),"
        "('3231', 'disposition', 'OTC', '2026-12-22', '2026-12-28', 'official.tpex_punish', '2026-12-22', 'disposition:3231:處置期間', 'https://www.tpex.org.tw/', '{\"name\":\"緯創\",\"announced_date\":\"2026-12-22\"}', 1),"
        "('6488', 'attention', 'OTC', '2026-12-28', NULL, 'official.tpex_notice', '2026-12-28', 'attention:6488:第一款', 'https://www.tpex.org.tw/', '{\"name\":\"環球晶\",\"announced_date\":\"2026-12-28\"}', 1)"
    )
    mcon.execute(
        "INSERT OR REPLACE INTO canonical_futures_daily "
        "(symbol, date, contract_month, session, open, high, low, close, change, change_pct, volume, open_interest, source, lineage_json, as_of_date) "
        "VALUES ('TXF', '2026-12-28', '202701', 'day', 23100.0, 23250.0, 23050.0, 23200.0, 120.0, 0.52, 50000, 80000, 'finlab.futures', '{}', '2026-12-28')"
    )
    mcon.commit()
    mcon.close()

    # Seed ops.finlab_backfill_runs
    ocon = sqlite3.connect(str(snap_dir / "ops.sqlite"))
    ocon.execute(
        "INSERT OR REPLACE INTO finlab_backfill_runs "
        "(run_id, generated_at, lookback_years, dataset_count, finlab_rows, gap_fill_rows, value_conflicts, checksum, status, metadata_json) "
        "VALUES ('finlab-run-20261228', '2026-12-28T10:30:00Z', 5, 6, 1200, 0, 0, 'abc123', 'ok', '{}')"
    )
    ocon.commit()
    ocon.close()

    kv_path = tmp_path / "kv.json"
    kv_path.write_text(
        json.dumps(
            {
                "trading:config": json.dumps({"position": {"maxPositions": 5}}),
                "market:ex_dividend_forecast": json.dumps(
                    [{"symbol": "2330", "ex_date": "2026-12-30", "type": "cash", "cash_dividend": 4.5, "stock_dividend": None}]
                ),
            }
        ),
        encoding="utf-8",
    )

    out_cas = tmp_path / "2026-12-28.json"
    summary = w5j.build_day_cassette(
        snap_dir / "market.sqlite",
        snap_dir / "core.sqlite",
        kv_path,
        trade_date,
        out_cas,
        ops_sqlite_path=snap_dir / "ops.sqlite",
        verify_with_real_parsers=True,
    )
    assert summary["official_roundtrip_verified"] is True
    assert summary["official_roundtrip_checked"] >= 10
    assert summary["input_source"] in (
        "rebuilt_from_d1",
        "rebuilt_from_d1_and_kv",
        "rebuilt_from_d1_and_synthetic",
        "rebuilt_from_d1_kv_and_synthetic",
    )

    cas = w5c.ExternalCassette.load(out_cas)
    assert cas.input_source_kind() != "recorded_cassette"
    prov_by_key = {p["fixture_key"]: p for p in cas.fixture_provenance()}
    assert prov_by_key["GET https://w5-frozen-controller.local/tpex/openapi/tpex_disposal_information"]["source"] == "rebuilt_from_d1"
    assert prov_by_key["GET https://w5-frozen-controller.local/tpex/openapi/tpex_disposal_information"]["parser_verified"] is True
    assert prov_by_key["POST https://mis.taifex.com.tw/futures/api/getQuoteList"]["source"] == "rebuilt_from_d1"
    assert prov_by_key["GET https://openapi.twse.com.tw/v1/news/newsList"]["source"] == "synthetic"
    assert prov_by_key["POST https://w5-frozen-controller.local/finlab/backfill/run"]["source"] == "rebuilt_from_d1"
    assert prov_by_key["GET https://w5-frozen-controller.local/twse/ex-dividend"]["source"] == "rebuilt_from_kv"
    assert prov_by_key["GET https://w5-frozen-pages.local/"]["source"] == "synthetic"

    # Receipt disclosure must list every rebuilt/synthetic fixture individually
    fake_report = {
        "trade_date": trade_date,
        "fixture_provenance": cas.fixture_provenance(),
        "exclusion_conditions": {"market_retention_exclusions": {"all_paused": True}},
        "diffs": [],
        "coverage": {"signed_non_daily_exclusions": [{"domain": "market", "sha8": "4d28e42b"}]},
    }
    disc = w5._gate_receipt_disclosures(fake_report)
    disc_keys = {d["fixture_key"] for d in disc["cassette_fixture_disclosures"]}
    assert "GET https://w5-frozen-controller.local/tpex/openapi/tpex_disposal_information" in disc_keys
    assert "POST https://mis.taifex.com.tw/futures/api/getQuoteList" in disc_keys
    assert disc["exclusion_conditions"]["market_retention_exclusions"]["all_paused"] is True

    # Tampered rebuilt payload MUST fail real parser round-trip verification!
    def _corrupt_tpex(payloads: dict[str, Any]) -> None:
        payloads["official.tpex_punish"][0]["SecuritiesCompanyCode"] = "9999"

    with pytest.raises(w5j.JsonlConversionError) as exc_info:
        w5j.rebuild_official_http_fixtures(
            snap_dir / "market.sqlite",
            trade_date,
            kv_snapshot={"trading:config": "{}"},
            verify_with_real_parsers=True,
            payload_mutator=_corrupt_tpex,
        )
    assert exc_info.value.code == "official_fixture_roundtrip_mismatch"

    # Missing canonical_futures_daily row -> TAIFEX falls back to synthetic and tags source="synthetic"
    mcon2 = sqlite3.connect(str(snap_dir / "market.sqlite"))
    mcon2.execute("DELETE FROM canonical_futures_daily")
    mcon2.commit()
    mcon2.close()
    res_no_fut = w5j.rebuild_official_http_fixtures(
        snap_dir / "market.sqlite",
        trade_date,
        kv_snapshot={"trading:config": "{}"},
        verify_with_real_parsers=True,
    )
    fut_prov = {p["fixture_key"]: p for p in res_no_fut["fixture_provenance"]}
    assert fut_prov["POST https://mis.taifex.com.tw/futures/api/getQuoteList"]["source"] == "synthetic"
    assert fut_prov["POST https://w5-frozen-controller.local/taifex-quote"]["source"] == "synthetic"


def _cr_r6_market_db(tmp_path: Path, rows: list[tuple[Any, ...]]) -> Path:
    """market.sqlite as exported on 1/1: every row already carries what later refreshes did to it."""
    import sqlite3

    w5.seed_synthetic_trading_day_snapshot(tmp_path / "snap", "2026-12-28")
    db = tmp_path / "snap" / "market.sqlite"
    with sqlite3.connect(str(db)) as con:
        con.execute("DELETE FROM canonical_trading_restrictions")
        con.executemany(
            "INSERT INTO canonical_trading_restrictions (symbol, restriction_type, market_segment, start_date, end_date, source, "
            "source_date, title, source_url, lineage_json, active) VALUES (?,?,?,?,?,?,?,?,'https://example.invalid/',?,?)",
            rows,
        )
        con.execute(
            "INSERT OR REPLACE INTO canonical_futures_daily (symbol, date, contract_month, session, open, high, low, close, change, "
            "change_pct, volume, open_interest, source, lineage_json, as_of_date) "
            "VALUES ('TXF','2026-12-28','202701','day',100.0,110.0,90.0,105.0,5.0,5.0,1,1,'t','{}','2026-12-28')"
        )
    return db


def _cr_r6_row(symbol: str, kind: str, start: str, end: str | None, source: str, seen: str, active: int, ann: str | None = None) -> tuple[Any, ...]:
    lineage = json.dumps({"name": f"N{symbol}", "announced_date": ann or seen})
    return (symbol, kind, "LISTED", start, end, source, seen, f"{kind}:{symbol}:D{symbol}", lineage, active)


_CR_R6_ROWS = [
    # Attention list checked on 12/28 from the 12/25 notice; closed by the 12/29 refresh, so active=0 on 1/1
    _cr_r6_row("900001", "attention", "2026-12-28", "2026-12-28", "official.twse_notice", "2026-12-28", 0, "2026-12-25"),
    _cr_r6_row("900002", "attention", "2026-12-31", None, "official.twse_notice", "2026-12-31", 1),
    _cr_r6_row("900003", "attention", "2026-12-28", "2026-12-28", "official.tpex_notice", "2026-12-28", 0),
    # Halt open on 12/28 that resumed on 12/30
    _cr_r6_row("900004", "halted", "2026-12-24", "2026-12-29", "official.twse_halt", "2026-12-24", 0),
    _cr_r6_row("900005", "halted", "2026-12-24", "2026-12-29", "official.tpex_halt", "2026-12-24", 0),
    # Disposition announced on 12/28 that starts on 12/29; and one announced only on 12/29
    _cr_r6_row("900006", "disposition", "2026-12-29", "2027-01-12", "official.twse_punish", "2026-12-28", 1),
    _cr_r6_row("900007", "disposition", "2026-12-30", "2027-01-13", "official.twse_punish", "2026-12-29", 1),
    _cr_r6_row("900008", "disposition", "2026-12-15", "2026-12-28", "official.tpex_punish", "2026-12-14", 1),
]


def test_cr_r6_rebuild_uses_the_day_not_the_active_flag_of_a_later_export(tmp_path: Path) -> None:
    db = _cr_r6_market_db(tmp_path, _CR_R6_ROWS)
    out = w5j.rebuild_official_http_fixtures(db, "2026-12-28", verify_with_real_parsers=True)
    fx, tw = out["http_fixtures"], "GET https://www.twse.com.tw/rwd/zh/"
    tp = "GET https://www.tpex.org.tw/openapi/v1/"
    notice = fx[tw + "announcement/notice"]["body"]["data"]
    assert [(r[0], r[2]) for r in notice] == [("900001", "115.12.25")]  # the real notice day, not the check day
    assert [r["SecuritiesCompanyCode"] for r in fx[tp + "tpex_trading_warning_information"]["body"]] == ["900003"]
    assert [r[0] for r in fx[tw + "afterTrading/TWTAWU"]["body"]["data"]] == ["900004"]
    assert [r["SecuritiesCompanyCode"] for r in fx[tp + "tpex_spendi_history"]["body"]] == ["900005"]
    assert [r[1] for r in fx[tw + "announcement/punish"]["body"]["data"]] == ["900006"]
    assert [r["SecuritiesCompanyCode"] for r in fx[tp + "tpex_disposal_information"]["body"]] == ["900008"]
    prov = {p["fixture_key"]: p for p in out["fixture_provenance"]}
    assert prov[tw + "announcement/notice"]["source"] == "rebuilt_from_d1"
    # Only what a production parser read back may say so
    assert prov["GET https://w5-frozen-pages.local/"]["parser_verified"] is None
    assert prov["POST https://w5-frozen-controller.local/finlab/backfill/run"]["parser_verified"] is None
    assert prov["POST https://mis.taifex.com.tw/futures/api/getQuoteList"]["note"]  # night price copied from the day session

    # A source with no history at all is unknown, not "an empty list from D1"
    empty = w5j.rebuild_official_http_fixtures(_cr_r6_market_db(tmp_path / "e", []), "2026-12-28", verify_with_real_parsers=False)
    assert {p["source"] for p in empty["fixture_provenance"] if p["source_filter"].startswith("official.")} == {"synthetic"}
    assert empty["official_fixture_roundtrip"]["verified"] is False  # skipped is not verified


@pytest.mark.parametrize(
    ("source", "field", "value"),
    [
        ("official.twse_punish", 0, "115/12/20"), ("official.twse_punish", 1, "900099"), ("official.twse_punish", 2, "X"),
        ("official.twse_punish", 3, "115/12/29～116/01/11"), ("official.twse_punish", 4, "X"),
        ("official.twse_notice", 1, "X"), ("official.twse_notice", 2, "115.12.24"), ("official.twse_notice", 3, "X"),
        ("official.twse_halt", 1, "X"), ("official.twse_halt", 2, "115/12/23"), ("official.twse_halt", 3, "X"), ("official.twse_halt", 4, "115/12/31"),
        ("official.tpex_punish", "Date", "1151201"), ("official.tpex_punish", "CompanyName", "X"), ("official.tpex_punish", "DispositionReasons", "X"),
        ("official.tpex_notice", "Date", "1151201"), ("official.tpex_notice", "CompanyName", "X"), ("official.tpex_notice", "TradingInformation", "X"),
        ("official.tpex_halt", "CompanyName", "X"), ("official.tpex_halt", "TimeOfSuspendedTrading", "X"), ("official.tpex_halt", "DateOfResumedTrading", "1151231"),
        ("ex_dividend", "Date", "1151231"), ("ex_dividend", "CashDividend", "9.9"), ("ex_dividend", "Exdividend", "權"),
        ("twse_holiday_openapi", "Date", "1150303"), ("taifex_proxy", "lastPrice", 1.0),
    ],
)
def test_cr_r6_every_rebuilt_column_is_compared(tmp_path: Path, source: str, field: Any, value: Any) -> None:
    db = _cr_r6_market_db(tmp_path, _CR_R6_ROWS)

    def _tamper(payloads: dict[str, Any]) -> None:
        body = payloads[source]
        if source == "twse_holiday_openapi":
            body = body["body"][-1]
        elif source.startswith("official.twse"):
            body = (body.get("body") or body)["data"][0]
        elif source != "taifex_proxy":
            body = body[0]
        assert body[field] != value
        body[field] = value

    ex = [{"symbol": "900001", "ex_date": "2026-12-30", "type": "cash", "cash_dividend": 4.5, "stock_dividend": None}]
    with pytest.raises(w5j.JsonlConversionError) as err:
        w5j.rebuild_official_http_fixtures(
            db, "2026-12-28", kv_snapshot={"market:ex_dividend_forecast": json.dumps(ex)}, payload_mutator=_tamper
        )
    assert err.value.code == "official_fixture_roundtrip_mismatch"


def test_cr_r6_edited_or_unlabeled_fixture_blocks_the_replay() -> None:
    key = "GET https://www.twse.com.tw/rwd/zh/announcement/punish"
    rec = w5c.CassetteRecorder("2026-12-28")
    rec.record_http_fixture("GET", key[4:], body={"stat": "OK", "data": [1]}, source="rebuilt_from_d1", parser_verified=True, parser_name="p")
    cas = w5c.ExternalCassette.from_dict(json.loads(json.dumps(rec._cassette.to_dict())))
    assert cas.fixture_provenance_blockers() == []
    cas.http_fixtures[key]["body"]["data"] = [2]
    assert cas.fixture_provenance_blockers() == ["fixture_changed_after_generation:1"]
    cas.http_fixtures[key]["body"]["data"] = [1]
    cas.metadata["fixture_provenance"][0]["parser_verified"] = None
    assert cas.fixture_provenance_blockers() == ["official_fixture_roundtrip_unverified:1"]
    cas.metadata.pop("fixture_provenance")
    assert cas.fixture_provenance_blockers() == ["fixture_provenance_missing:1"]
    assert cas.input_source_kind() == "unlabeled"  # never reported as a live capture
    disc = w5._gate_receipt_disclosures({"trade_date": "2026-12-28", "fixture_provenance": cas.fixture_provenance()})
    assert disc["cassette_fixture_disclosures"][0]["source"] == "unlabeled"
    assert "不能驗" in disc["cassette_rebuild_limits"]


def test_cr_r6_scheduler_states_accept_only_live_paused_jobs() -> None:
    need = w5.MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS
    signed = [{"domain": "market", "sha8": "4d28e42b"}]

    def _blockers(raw: Any) -> list[str]:
        return w5._evaluate_market_exclusion_paused_jobs(signed, raw, flow_mode="production")[0]

    live = [{"name": f"projects/p/locations/asia-east1/jobs/{j}", "state": "PAUSED"} for j in need]
    assert _blockers(live) == []
    assert len(_blockers([{"id": j, "desiredState": "PAUSED"} for j in need])) == len(need)  # the repo's plan is not proof
    for extra in (live + [{"name": live[0]["name"], "state": "ENABLED"}], [{"name": live[0]["name"], "state": "ENABLED"}] + live):
        assert _blockers(extra) == [f"required_paused_job_not_paused:{need[0]}:ENABLED"]
    for i in range(len(need)):
        assert _blockers(live[:i] + live[i + 1 :]) == [f"required_paused_job_not_paused:{need[i]}:MISSING"]
    assert _blockers([]) and _blockers(None)
    # `--format=json` would write every job's Authorization header to disk
    runbook = (w5.SCRIPT_DIR / "W5_M1C_RUNBOOK.md").read_text(encoding="utf-8")
    assert "--format='json(name,state)' >" in runbook and "--format=json >" not in runbook


def test_sa_r6_1_run_phase_pre_cutover_blocks_and_dry_run_marks_market_conditional_pass() -> None:
    """SA 12/28 #1: 5 paused cleanup jobs block ONLY pre-cutover (default); dry_run marks market
    CONDITIONAL_PASS ('有條件通過') listing unpaused jobs (never GO and never overall NO_GO).
    """
    need = w5.MARKET_EXCLUSION_REQUIRED_PAUSED_JOBS
    signed = [{"domain": "market", "sha8": "4d28e42b"}]
    partial_live = [{"name": f"projects/p/locations/asia-east1/jobs/{j}", "state": ("ENABLED" if i < 2 else "PAUSED")} for i, j in enumerate(need)]

    # 1. Default run_phase == pre_cutover: unpaused jobs -> hard blockers (NO_GO)
    b_default, c_default = w5._evaluate_market_exclusion_paused_jobs(signed, partial_live, flow_mode="production")
    assert c_default is not None and c_default["run_phase"] == "pre_cutover"
    assert len(b_default) == 2
    assert c_default["verdict_effect"] == "NO_GO"
    assert c_default["conditional_pass_unpaused_jobs"] == []

    # 2. dry_run with unpaused jobs: 0 blockers, market -> CONDITIONAL_PASS listing the 2 unpaused jobs!
    b_dry, c_dry = w5._evaluate_market_exclusion_paused_jobs(signed, partial_live, flow_mode="production", run_phase="dry_run")
    assert b_dry == []
    assert c_dry is not None and c_dry["run_phase"] == "dry_run"
    assert c_dry["verdict_effect"] == "CONDITIONAL_PASS"
    assert c_dry["verdict_label_zh"] == "有條件通過"
    assert [u["job"] for u in c_dry["conditional_pass_unpaused_jobs"]] == list(need[:2])
    assert all(u["state"] == "ENABLED" for u in c_dry["conditional_pass_unpaused_jobs"])

    # 3. dry_run with scheduler_job_states=None -> 0 blockers, all 5 listed as UNVERIFIED -> CONDITIONAL_PASS
    b_none, c_none = w5._evaluate_market_exclusion_paused_jobs(signed, None, flow_mode="production", run_phase="dry_run")
    assert b_none == []
    assert c_none is not None and c_none["verdict_effect"] == "CONDITIONAL_PASS"
    assert len(c_none["conditional_pass_unpaused_jobs"]) == len(need)

    # 4. dry_run with all 5 PAUSED -> GO (0 blockers, 0 conditional_pass_unpaused_jobs)
    all_paused = [{"name": f"projects/p/locations/asia-east1/jobs/{j}", "state": "PAUSED"} for j in need]
    b_all, c_all = w5._evaluate_market_exclusion_paused_jobs(signed, all_paused, flow_mode="production", run_phase="dry_run")
    assert b_all == []
    assert c_all is not None and c_all["verdict_effect"] == "GO"
    assert c_all["conditional_pass_unpaused_jobs"] == []

    # 5. Invalid run_phase fails closed
    with pytest.raises(ValueError, match="invalid_run_phase"):
        w5._evaluate_market_exclusion_paused_jobs(signed, all_paused, flow_mode="production", run_phase="invalid")


def test_sa_r6_2_kv_rebuilt_holiday_and_ex_dividend_tagged_rebuilt_from_kv_not_d1(tmp_path: Path) -> None:
    """SA 12/28 #2: KV-rebuilt holiday calendar and ex-dividend fixtures MUST be tagged rebuilt_from_kv, never rebuilt_from_d1."""
    import sqlite3

    db = tmp_path / "market.sqlite"
    with sqlite3.connect(str(db)) as c:
        c.execute("CREATE TABLE stock_prices (stock_id INTEGER, date TEXT, open REAL, high REAL, low REAL, close REAL, volume INTEGER)")
        c.commit()

    dates_2026 = [
        "2026-01-01", "2026-02-16", "2026-02-17", "2026-02-18", "2026-02-19",
        "2026-02-20", "2026-02-27", "2026-04-03", "2026-04-06", "2026-05-01",
        "2026-06-19", "2026-09-25", "2026-10-09", "2026-12-25",
    ]
    dates_2027 = [
        "2027-01-01", "2027-02-05", "2027-02-08", "2027-02-09", "2027-02-10",
        "2027-02-11", "2027-02-12", "2027-03-01", "2027-04-05", "2027-06-09",
        "2027-09-15", "2027-10-11",
    ]
    kv_snap = {
        "market:twse_holiday_schedule:v2:2026": json.dumps({"dates": dates_2026}),
        "market:twse_holiday_schedule:v2:2027": json.dumps({"dates": dates_2027}),
        "holiday:2026-01-01": "中華民國開國紀念日",
        "holiday:2026-12-25": "行憲紀念日",
        "holiday:2027-01-01": "中華民國開國紀念日",
        "market:ex_dividend_forecast": json.dumps([
            {"symbol": "2330", "ex_date": "2026-12-30", "type": "cash", "cash_dividend": 4.0, "stock_dividend": None}
        ]),
    }
    res = w5j.rebuild_official_http_fixtures(db, "2026-12-28", kv_snapshot=kv_snap, verify_with_real_parsers=False)
    prov = {p["fixture_key"]: p for p in res["fixture_provenance"]}

    for key in (
        "GET https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule",
        "GET https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule?date=20260101&response=json",
        "GET https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule?date=20270101&response=json",
        "GET https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule",
        "GET https://w5-frozen-controller.local/twse/ex-dividend",
        "GET https://openapi.twse.com.tw/v1/exchangeReport/TWT48U_ALL",
    ):
        assert prov[key]["source"] == "rebuilt_from_kv", f"{key} must be rebuilt_from_kv, got {prov[key]}"
        assert prov[key]["source"] != "rebuilt_from_d1"

    # ExternalCassette input_source_kind keeps rebuilt_from_kv distinct from rebuilt_from_d1
    rec = w5c.CassetteRecorder("2026-12-28")
    rec.record_http_fixture("GET", "https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule", body=[], source="rebuilt_from_kv", parser_verified=True, parser_name="p")
    cas_kv = w5c.ExternalCassette.from_dict(json.loads(json.dumps(rec._cassette.to_dict())))
    assert cas_kv.input_source_kind() == "rebuilt_from_kv"
    assert cas_kv.fixture_provenance_blockers() == []
    # Unverified rebuilt_from_kv with parser_name still blocks!
    cas_kv.metadata["fixture_provenance"][0]["parser_verified"] = None
    assert cas_kv.fixture_provenance_blockers() == ["official_fixture_roundtrip_unverified:1"]
