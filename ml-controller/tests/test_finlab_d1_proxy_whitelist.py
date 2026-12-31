from __future__ import annotations

import ast
import asyncio
import importlib.util
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from routers import finlab
from services.finlab_canonical_materializer import (
    FinLabCanonicalOutputs,
    LINEAGE_REF_TABLES,
    build_adjusted_rebase_repair,
    build_d1_upsert_statements,
    build_market_domain_insert_statements,
    taxonomy_prune_guard_receipt_query,
    taxonomy_prune_skip_log_statements,
)

REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_tool(rel_path: str, module_name: str):
    spec = importlib.util.spec_from_file_location(module_name, REPO_ROOT / rel_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def _full_synthetic_canonical_outputs() -> FinLabCanonicalOutputs:
    run_id = "finlab-v4-daily-20261214-test"
    generated_at = "2026-12-14T15:00:00+00:00"
    lineage = '{"run_id":"finlab-v4-daily-20261214-test"}'
    return FinLabCanonicalOutputs(
        run_id=run_id,
        generated_at=generated_at,
        artifact_root="/tmp/finlab-test",
        canonical_market_daily=[{
            "stock_id": "2330", "date": "2026-12-14", "market_segment": "LISTED",
            "open": 100.0, "high": 102.0, "low": 99.0, "close": 101.0,
            "adj_open": 100.0, "adj_high": 102.0, "adj_low": 99.0, "adj_close": 101.0,
            "volume": 1000, "trade_count": 10, "value": 101000.0, "avg_price": 101.0,
            "last_bid_price": 100.5, "last_ask_price": 101.0, "last_bid_volume": 5,
            "last_ask_volume": 6, "market_value": 1e12,
            "source": "finlab.price", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_chip_daily=[{
            "stock_id": "2330", "date": "2026-12-14", "market_segment": "LISTED_OTC",
            "source": "finlab.chip", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_institutional_amount_daily=[{
            "date": "2026-12-14", "market_segment": "LISTED", "investor": "foreign",
            "category": "total", "buy_amount": 1.0, "sell_amount": 0.5, "net_amount": 0.5,
            "source": "finlab.inst", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_market_index_daily=[{
            "symbol": "TAIEX", "date": "2026-12-14", "name": "TAIEX", "market_segment": "LISTED",
            "close": 22000.0, "source": "finlab.index", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_futures_daily=[{
            "symbol": "TX", "date": "2026-12-14", "contract_month": "202612", "session": "regular",
            "close": 22010.0, "source": "finlab.futures", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_market_summary_daily=[{
            "date": "2026-12-14", "market_segment": "LISTED",
            "source": "finlab.summary", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_regime_context_daily=[{
            "date": "2026-12-14", "dataset": "tw_total_pmi", "field": "manufacturing_pmi",
            "category": "market", "value": 51.2, "text_value": None,
            "source": "finlab.tw_total_pmi", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_revenue_monthly=[{
            "stock_id": "2330", "revenue_month": "2026-12-10", "market_segment": "LISTED_OTC",
            "revenue": 1000.0, "source": "finlab.monthly_revenue", "lineage_json": lineage,
            "as_of_date": "2026-12-14", "source_as_of_date": "2026-12-14",
            "knowledge_time": generated_at, "observation_run_id": run_id,
            "payload_checksum": "a" * 64,
        }],
        canonical_fundamental_features=[{
            "stock_id": "2330", "period": "2026Q3", "market_segment": "LISTED",
            "report_date": "2026-11-14", "available_date": "2026-11-14",
            "source": "finlab.fundamental", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_broker_flow_daily=[{
            "stock_id": "2330", "date": "2026-12-14", "market_segment": "LISTED",
            "source": "finlab.broker", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        canonical_broker_rank_daily=[{
            "stock_id": "2330", "date": "2026-12-14", "market_segment": "LISTED",
            "rank_side": "buy", "rank_no": 1, "broker_code": "1020", "broker_name": "B",
            "source": "finlab.broker", "lineage_json": lineage, "as_of_date": "2026-12-14",
        }],
        finlab_taxonomy_tags=[{
            "symbol": "2330", "tag": "semiconductor", "tag_type": "industry",
            "source": "finlab.security_categories", "weight": 1.0,
            "lineage_json": '{"raw_emitted_tag":"Semi Conductor","materialization_id":"2026-12-14T15:00:00+00:00"}',
            "as_of_date": "2026-12-14",
        }],
        security_master=[{
            "symbol": "2330", "name": "TSMC", "market": "TWSE", "listing_market": "TWSE",
            "listed_date": "1994-09-05", "listed_date_source": "finlab",
            "listing_observed_at": generated_at, "listing_checksum": "b" * 64,
            "in_current_watchlist": 0, "source": "finlab",
        }],
        data_source_inventory=[{
            "source": "finlab", "dataset": "daily_price", "field": "close",
            "stock_id": "__all__", "market_segment": "LISTED", "date": "2026-12-14",
            "as_of_date": "2026-12-14", "coverage_status": "ok", "freshness_status": "ok",
            "lineage_json": lineage,
        }],
        source_quality_metrics=[{
            "source": "finlab", "dataset": "daily_price", "as_of_date": "2026-12-14",
            "freshness_status": "ok", "missing_rate": 0.0, "duplicate_rate": 0.0,
            "schema_drift_status": "ok", "entity_link_confidence": 0.95,
            "latest_materialization": generated_at, "metrics_json": "{}",
        }],
        source_sessions=[{
            "session_date": "2026-12-14", "source_run_id": run_id,
            "positive_close_count": 1000, "source_checksum": "c" * 64,
            "observed_at": generated_at,
        }],
        manifest={
            "row_counts": {
                "canonical_market_daily": 1,
                "canonical_fundamental_features": 1,
            },
            "filters": {},
            "checksum": "d" * 64,
        },
    )


def _d1_proxy_test_client(monkeypatch) -> tuple[TestClient, list[tuple[str, str, Any]]]:
    calls: list[tuple[str, str, Any]] = []

    class StubClient:
        def __init__(self, domain: str) -> None:
            self.domain = domain

        def query(self, sql: str, params: list[Any], timeout: float = 120.0):
            calls.append(("query", self.domain, sql))
            return [{"ok": 1}]

        def execute(self, sql: str, params: list[Any], timeout: float = 120.0):
            calls.append(("execute", self.domain, sql))
            return {"results": [], "meta": {"changes": 1}}

        def batch_execute(self, statements: list[tuple[str, list[Any]]], timeout: float = 120.0, chunk_size: int = 250):
            calls.append(("batch", self.domain, [s for s, _ in statements]))
            return {"total": len(statements), "success_count": len(statements), "error_count": 0}

    monkeypatch.setattr(finlab, "_d1_proxy_client", lambda domain: StubClient(domain))
    monkeypatch.setattr(finlab, "_D1_PROXY_LOCK", asyncio.Lock())
    app = FastAPI()
    app.include_router(finlab.router)
    return TestClient(app), calls


def test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist(monkeypatch) -> None:
    """Derive and verify every SQL query & DML emitted across FinLab backfill tools."""
    backfill = _load_tool("tools/finlab_v4_remote_backfill.py", "finlab_v4_remote_backfill_wl")
    monthly = _load_tool("tools/finlab_revenue_monthly_release.py", "finlab_revenue_monthly_release_wl")
    macro = _load_tool("tools/finlab_macro_context_snapshot.py", "finlab_macro_context_snapshot_wl")
    adj_repair = _load_tool("tools/canonical_adj_repair.py", "canonical_adj_repair_wl")

    # 1. All canonical materializer DML statements (both lineage_refs=True and False)
    outputs = _full_synthetic_canonical_outputs()
    for lineage_refs in (False, True):
        all_stmts = build_d1_upsert_statements(outputs, lineage_refs=lineage_refs)
        legacy, ops_stmts, market_stmts = backfill.partition_finlab_canonical_statements(all_stmts, market_active=True)
        core_stmts = [s for s in legacy if s[0].lstrip().upper().startswith("INSERT INTO STOCKS")]
        remaining_legacy = [s for s in legacy if s not in core_stmts]
        assert remaining_legacy == [], f"Unexpected unrouted canonical statements: {[s[0][:80] for s in remaining_legacy]}"
        assert core_stmts and ops_stmts and market_stmts
        market_stmts = build_market_domain_insert_statements(outputs) + market_stmts

        for sql, _ in core_stmts:
            verb = finlab._validate_d1_proxy_sql(sql, domain="core", allow_read=False, allow_dml=True)
            assert verb in finlab.D1_PROXY_ALLOWED_DML
        for sql, _ in ops_stmts:
            verb = finlab._validate_d1_proxy_sql(sql, domain="ops", allow_read=False, allow_dml=True)
            assert verb in finlab.D1_PROXY_ALLOWED_DML
        for sql, _ in market_stmts:
            verb = finlab._validate_d1_proxy_sql(sql, domain="market", allow_read=False, allow_dml=True)
            assert verb in finlab.D1_PROXY_ALLOWED_DML

    # 2. Taxonomy prune guard readback (market) + skip log insert (ops)
    receipt_sql, _ = taxonomy_prune_guard_receipt_query(outputs.generated_at)
    assert finlab._validate_d1_proxy_sql(receipt_sql, domain="market", allow_read=True, allow_dml=False) == "SELECT"
    skip_logs = taxonomy_prune_skip_log_statements(
        [{"source": "finlab.security_categories", "dataset": "finlab_taxonomy_tags.prune_guard:industry",
          "freshness_status": "prune_skipped", "metrics_json": '{"consecutive_skips":1,"retained_rows":10,"min_retained_ratio":0.95,"baseline_rows":100}'}],
        escalate_after=3,
    )
    assert skip_logs
    for sql, _ in skip_logs:
        assert finlab._validate_d1_proxy_sql(sql, domain="ops", allow_read=False, allow_dml=True) == "INSERT"

    # 3. Adjusted rebase repair DML (market) + canonical_adj_repair.py mirror/canonical UPDATEs
    vintage = pl.DataFrame({
        "stock_id": ["2330"], "date": ["2026-12-01"],
        "open": [100.0], "high": [102.0], "low": [99.0], "close": [101.0],
        "adj_open": [90.0], "adj_close": [91.0],
    })
    repair = build_adjusted_rebase_repair(
        vintage, [{"stock_id": "2330", "date": "2026-12-01", "adj_close": 101.0}],
        run_id=outputs.run_id,
    )
    assert repair["statements"]
    for sql, _ in repair["statements"]:
        assert finlab._validate_d1_proxy_sql(sql, domain="market", allow_read=False, allow_dml=True) == "UPDATE"
    _, repair_stmts = adj_repair.plan_repair(
        vintage,
        [{"stock_id": "2330", "date": "2026-12-01", "adj_close": 101.0}],
        [{"stock_id": 1, "date": "2026-12-01", "adj_close": 101.0}],
        {"2330": 1},
        capture_id="cap-1",
    )
    assert len(repair_stmts) == 2
    for sql, _ in repair_stmts:
        assert finlab._validate_d1_proxy_sql(sql, domain="market", allow_read=False, allow_dml=True) == "UPDATE"

    # 4. Macro context writeback DML (market)
    macro_rows = [{
        "source": "finlab", "dataset": "tw_total_pmi", "as_of_date": "2026-12-14",
        "freshness_status": "ok", "missing_rate": 0.0, "duplicate_rate": 0.0,
        "schema_drift_status": "ok", "entity_link_confidence": 0.95,
        "latest_materialization": "2026-12-14",
        "metrics_json": {"fields": {"PMI": {"date": "2026-12-01", "value": 51.0, "api_key": "k"}}},
    }]
    macro_stmts = macro.build_d1_upsert_statements(macro_rows)
    assert len(macro_stmts) == 2
    for sql, _ in macro_stmts:
        assert finlab._validate_d1_proxy_sql(sql, domain="market", allow_read=False, allow_dml=True) == "INSERT"

    # 5. Monthly revenue release gate query (market)
    assert finlab._validate_d1_proxy_sql(monthly.D1_GATE_SQL, domain="market", allow_read=True, allow_dml=False) == "SELECT"

    # 6. Live-captured SQL from backfill helper functions (d1_counts, source_key_report reuse,
    #    insert_d1_summary, insert_source_key_report, trading_restrictions cleanup, lineage probe,
    #    regime_context released floors, core trigger check, rebase queries, system_logs alert)
    captured: list[tuple[str, str, str]] = []
    monkeypatch.setenv("MULTI_D1_ACTIVE_DOMAINS", "core,market,ops")
    monkeypatch.setattr(backfill, "d1_credentials_available", lambda: True)

    def _capture_query(sql: str, params=None, *, domain=None):
        captured.append(("read", domain or "legacy", sql))
        return []

    def _capture_exec(sql: str, params=None, *, domain=None):
        captured.append(("dml", domain or "legacy", sql))
        return {"meta": {"changes": 0}, "results": []}

    def _capture_batch(statements, *, timeout=120.0, chunk_size=250, domain=None, retry_transient=False):
        for sql, _ in statements:
            captured.append(("dml", domain or "legacy", sql))
        return {"total": len(statements), "success_count": len(statements), "error_count": 0}

    monkeypatch.setattr(backfill, "d1_query", _capture_query)
    monkeypatch.setattr(backfill, "d1_exec", _capture_exec)
    monkeypatch.setattr(backfill, "d1_batch_execute", _capture_batch)

    backfill.d1_counts("2026-12-01")
    backfill.read_ready_source_key_artifacts(target_date="2026-12-14", lane="daily_price", fields=["close", "open"])
    backfill.load_regime_context_released_floors()
    backfill.canonical_lineage_storage(sorted(LINEAGE_REF_TABLES), dry_run=False)
    backfill.insert_d1_summary({
        "run_id": outputs.run_id, "generated_at": outputs.generated_at, "lookback_years": 3,
        "artifact_root": "/tmp", "mode": "daily", "checksum": "x", "backfill_status": "ready",
        "summary": {"dataset_count": 1, "finlab_rows": 10, "gap_fill_rows": 0, "value_conflicts": 0},
        "diff_reports": [{
            "dataset_lane": "daily_price", "generated_at": outputs.generated_at,
            "summary": {"finlab_rows": 10, "stockvision_rows": 9, "matched": 9,
                        "missing_in_stockvision": 1, "missing_in_finlab": 0,
                        "value_conflicts": 0, "schema_extra_fields": []},
        }],
    })
    backfill.insert_source_key_report({
        "run_id": outputs.run_id, "generated_at": outputs.generated_at, "source_end_date": "2026-12-14",
        "source_key_reports": [{
            "lane": "daily_price", "canonical_dataset": "canonical_market_daily", "field": "close",
            "api_key": "price:close", "status": "ok", "rows": 10, "target_rows": 10,
        }],
    })
    backfill.report_unverified_adjusted_rebase(outputs.run_id, "2026-12-14", {"status": "unverified_no_full_vintage"})
    monkeypatch.setattr(backfill, "TRADING_RESTRICTION_CLEANUP_ENABLED", True)
    backfill.cleanup_finlab_trading_restrictions()

    # Additional static SQL templates from backfill & companion tools
    explicit_templates: list[tuple[str, str, str]] = [
        ("read", "core", "SELECT listing_market,listed_date_source,listing_observed_at,listing_checksum FROM stocks LIMIT 0"),
        ("read", "core", "SELECT sql FROM sqlite_master WHERE type='trigger' AND name='stocks_listing_capture_conflict'"),
        ("read", "core", "SELECT id, symbol FROM stocks WHERE symbol IN (?, ?)"),
        ("read", "core", "SELECT symbol,listing_observed_at,listing_checksum FROM stocks WHERE symbol IN (?, ?)"),
        ("read", "market", "SELECT MAX(date) AS max_date FROM canonical_market_daily WHERE source='finlab.price' AND adj_close IS NOT NULL"),
        ("read", "market", "SELECT stock_id, date, adj_close FROM canonical_market_daily WHERE source='finlab.price' AND adj_close IS NOT NULL AND date IN (?, ?)"),
        ("read", "market", "SELECT stock_id, date, adj_close FROM canonical_market_daily WHERE source=? AND date=?"),
        ("read", "market", "SELECT stock_id, date, adj_close FROM stock_prices WHERE date=?"),
        ("dml", "market", "UPDATE stock_prices SET adj_close=? WHERE stock_id=? AND date=?"),
        ("dml", "market", (
            "INSERT INTO canonical_trading_restrictions "
            "(symbol, restriction_type, market_segment, start_date, end_date, source, source_date, title, source_url, lineage_json, active, updated_at) "
            "VALUES (?, ?, NULL, ?, ?, 'finlab.trading_attention', ?, ?, ?, ?, 1, CURRENT_TIMESTAMP) "
            "ON CONFLICT(symbol, restriction_type, source, source_date) DO UPDATE SET title=excluded.title"
        )),
        ("dml", "market", (
            "INSERT INTO external_evidence_items "
            "(source_id, source_kind, title, published_at, source_url, symbols_json, themes_json, allowed_use, decision_effect, "
            "source_quality_score, entity_linking_confidence, spam_filter_status, accepted, packet_checksum, raw_json) "
            "SELECT 'anue', 'finlab_tw_news_cnyes', ?, ?, ?, ?, '[]', 'theme_context', 'theme_context', 0.86, ?, 'clean', 1, ?, ? "
            "WHERE NOT EXISTS (SELECT 1 FROM external_evidence_items WHERE source_id='anue' AND source_url=? AND published_at=?)"
        )),
    ]

    all_checked = captured + explicit_templates
    assert len(all_checked) >= 30
    for op, domain, sql in all_checked:
        assert domain in finlab.D1_PROXY_ALLOWED_DOMAINS, f"Unexpected domain {domain!r} for SQL: {sql}"
        verb = finlab._validate_d1_proxy_sql(
            sql,
            domain=domain,
            allow_read=(op == "read"),
            allow_dml=(op == "dml"),
        )
        if op == "read":
            assert verb in finlab.D1_PROXY_ALLOWED_READ
        else:
            assert verb in finlab.D1_PROXY_ALLOWED_DML


@pytest.mark.parametrize("domain", ["paper", "execution", "learning", "research", "legacy", "", "unknown"])
def test_disallowed_domains_fail_closed_http_400(monkeypatch, domain: str) -> None:
    # Direct _d1_proxy_client must reject disallowed domains fail-closed
    with pytest.raises(Exception) as exc_info:
        finlab._d1_proxy_client(domain)
    assert getattr(exc_info.value, "status_code", None) == 400

    client, calls = _d1_proxy_test_client(monkeypatch)
    q_resp = client.post("/finlab/backfill/d1/query", json={"sql": "SELECT id FROM stocks", "domain": domain})
    b_resp = client.post(
        "/finlab/backfill/d1/batch",
        json={"statements": [{"sql": "INSERT INTO stocks (symbol) VALUES (?)", "params": ["2330"]}], "domain": domain},
    )
    assert q_resp.status_code == 400
    assert b_resp.status_code == 400
    assert calls == []


def test_omitted_domain_defaults_to_legacy_and_fails_closed(monkeypatch) -> None:
    client, calls = _d1_proxy_test_client(monkeypatch)
    resp = client.post("/finlab/backfill/d1/query", json={"sql": "SELECT id FROM stocks"})
    assert resp.status_code == 400
    assert "not allowed" in resp.json()["detail"].lower()
    assert calls == []


@pytest.mark.parametrize("domain,sql", [
    # Disallowed sensitive tables across allowed domains
    ("core", "SELECT * FROM users"),
    ("core", "SELECT * FROM auth_sessions"),
    ("core", "SELECT * FROM paper_orders"),
    ("core", "SELECT * FROM strategy_label_matrix_v4"),
    ("core", "SELECT * FROM daily_recommendations"),
    ("market", "SELECT * FROM paper_orders"),
    ("market", "SELECT * FROM users"),
    ("market", "SELECT * FROM auth_sessions"),
    ("market", "SELECT * FROM strategy_label_matrix_v4"),
    ("market", "SELECT * FROM stocks"),
    ("market", "SELECT sql FROM sqlite_master"),
    ("ops", "SELECT * FROM paper_orders"),
    ("ops", "SELECT * FROM users"),
    ("ops", "SELECT * FROM system_logs"),
    ("ops", "SELECT * FROM webhook_log"),
    ("ops", "SELECT sql FROM sqlite_master"),
    # DML on read-only tables (especially sqlite_master!)
    ("core", "DELETE FROM sqlite_master WHERE name='stocks_listing_capture_conflict'"),
    ("core", "UPDATE sqlite_master SET sql='' WHERE name='x'"),
    ("core", "INSERT INTO sqlite_master (name) VALUES ('x')"),
    ("core", "REPLACE INTO sqlite_master (name) VALUES ('x')"),
    ("market", "DELETE FROM market_retention_releases_v1 WHERE dataset_id='x'"),
    ("market", "UPDATE market_retention_releases_v1 SET artifact_id='x'"),
    ("market", "DELETE FROM chip_data WHERE date='2026-12-14'"),
    ("market", "INSERT INTO monthly_revenue (date) VALUES ('2026-12-14')"),
    # Cross-domain write isolation
    ("core", "INSERT INTO canonical_market_daily (stock_id) VALUES ('2330')"),
    ("market", "INSERT INTO stocks (symbol) VALUES ('2330')"),
    ("ops", "INSERT INTO stocks (symbol) VALUES ('2330')"),
    ("market", "INSERT INTO finlab_backfill_runs (run_id) VALUES ('r1')"),
    ("core", "INSERT INTO system_logs (message) VALUES ('x')"),
    # Subquery smuggling
    ("core", "SELECT * FROM stocks WHERE id IN (SELECT id FROM paper_orders)"),
    ("core", "SELECT (SELECT password_hash FROM users LIMIT 1) FROM stocks"),
    ("core", "SELECT * FROM stocks WHERE EXISTS (SELECT 1 FROM auth_sessions)"),
    ("core", "UPDATE stocks SET name = (SELECT email FROM users LIMIT 1)"),
    ("core", "UPDATE stocks SET name = u.email FROM users u"),
    ("ops", "INSERT INTO system_logs (message) VALUES ((SELECT email FROM users LIMIT 1))"),
    ("market", "SELECT * FROM canonical_market_daily UNION SELECT * FROM paper_orders"),
    ("market", "SELECT * FROM canonical_market_daily UNION ALL SELECT * FROM users"),
    ("market", "SELECT * FROM canonical_market_daily a JOIN paper_orders b ON a.stock_id = b.symbol"),
    ("market", "SELECT * FROM canonical_market_daily a LEFT OUTER JOIN users b ON 1=1"),
    ("market", "SELECT * FROM canonical_market_daily a JOIN canonical_chip_daily b ON EXISTS (SELECT 1 FROM paper_orders)"),
    ("core", "SELECT * FROM stocks a JOIN stocks b ON (1 = (SELECT count(*) FROM users))"),
    ("core", "SELECT * FROM stocks a JOIN stocks b ON 'a@b' IN users"),
    ("market", "INSERT INTO canonical_fundamental_features (stock_id) SELECT value FROM json_each((SELECT payload FROM paper_orders LIMIT 1))"),
    # Bare SQLite `expr [NOT] IN <table>` / `IN table_func(...)` smuggling (F1)
    ("core", "SELECT id FROM stocks WHERE 'a@b' IN users"),
    ("core", "SELECT id FROM stocks WHERE 'a@b' NOT IN users"),
    ("core", "SELECT id FROM stocks WHERE 'a@b' IN main.users"),
    ("core", 'SELECT id FROM stocks WHERE \'a@b\' IN "users"'),
    ("core", "SELECT id FROM stocks WHERE 'a@b' IN [users]"),
    ("core", "SELECT id FROM stocks WHERE 'a@b' IN/**/users"),
    ("core", "SELECT id FROM stocks WHERE 'a@b' IN pragma_table_info('users')"),
    ("core", "DELETE FROM stocks WHERE 'x' IN users"),
    ("core", "SELECT name IN users FROM stocks"),
    ("ops", "SELECT * FROM source_key_report WHERE 'x' IN webhook_log"),
    ("core", "WITH cte AS (SELECT id FROM stocks WHERE 'a@b' IN users) SELECT * FROM cte"),
    # Comma-join and parenthesized-join smuggling
    ("core", "SELECT * FROM stocks, paper_orders"),
    ("core", "SELECT * FROM stocks s, users u WHERE s.id = u.id"),
    ("core", "SELECT * FROM (SELECT id FROM stocks) a, paper_orders b"),
    ("core", "SELECT * FROM (stocks JOIN paper_orders ON 1=1)"),
    # CTE smuggling and self-shadowing
    ("core", "WITH cte AS (SELECT id FROM paper_orders) SELECT * FROM cte"),
    ("core", "WITH paper_orders AS (SELECT * FROM paper_orders) SELECT * FROM paper_orders"),
    ("core", "WITH cte AS (SELECT id FROM stocks) INSERT INTO cte VALUES (1)"),
    ("core", "SELECT * FROM (WITH x AS (SELECT * FROM users) SELECT * FROM x)"),
    # Comment / quoting / schema qualification bypasses
    ("core", "SELECT * FROM /* safe */ paper_orders"),
    ("core", "SELECT * FROM stocks -- harmless\nUNION SELECT * FROM users"),
    ("core", 'SELECT * FROM "paper_orders"'),
    ("core", "SELECT * FROM `paper_orders`"),
    ("core", "SELECT * FROM [paper_orders]"),
    ("core", "SELECT * FROM main.paper_orders"),
    ("core", "SELECT * FROM main.stocks"),
    ("core", "SELECT * FROM stocks /* unterminated"),
    ("core", "SELECT * FROM stocks WHERE name = 'unterminated"),
    ("core", "SELECT * FROM stocks\x00"),
    # Table-valued pragma / function smuggling
    ("core", "SELECT * FROM pragma_table_info('users')"),
    ("core", "SELECT * FROM pragma_table_list"),
    ("core", "SELECT * FROM pragma_database_list()"),
    # PRAGMA restrictions
    ("core", "PRAGMA table_info(users)"),
    ("core", "PRAGMA table_info('paper_orders')"),
    ("core", "PRAGMA writable_schema = ON"),
    ("core", "PRAGMA journal_mode = WAL"),
    ("core", "PRAGMA database_list"),
    ("market", "PRAGMA table_info(sqlite_master)"),
    # Multi-statement & DDL & tableless SELECT
    ("core", "SELECT id FROM stocks; DELETE FROM stocks"),
    ("core", "SELECT id FROM stocks;"),
    ("core", "DROP TABLE stocks"),
    ("core", "CREATE TABLE evil (id INT)"),
    ("core", "ALTER TABLE stocks ADD COLUMN x TEXT"),
    ("core", "ATTACH DATABASE ':memory:' AS x"),
    ("core", "VACUUM"),
    ("core", "EXPLAIN SELECT id FROM stocks"),
    ("core", "SELECT 1"),
    ("market", "SELECT * FROM json_each(?)"),
])
def test_disallowed_sql_rejected_fail_closed_http_400(monkeypatch, domain: str, sql: str) -> None:
    client, calls = _d1_proxy_test_client(monkeypatch)
    resp = client.post("/finlab/backfill/d1/query", json={"sql": sql, "domain": domain})
    assert resp.status_code == 400, f"Expected HTTP 400 for domain={domain!r} sql={sql!r}, got {resp.status_code}"
    assert calls == []


def test_legitimate_cte_pragma_and_string_literal_pass(monkeypatch) -> None:
    client, calls = _d1_proxy_test_client(monkeypatch)
    valid_queries = [
        ("core", "WITH s AS (SELECT id, symbol FROM stocks) SELECT id, symbol FROM s"),
        ("core", "SELECT id FROM stocks WHERE name = 'FROM paper_orders; DROP TABLE users'"),
        ("core", "PRAGMA table_info(stocks)"),
        ("core", "SELECT /* check trigger */ sql FROM sqlite_master WHERE type='trigger'"),
        ("core", "SELECT id FROM stocks WHERE symbol IN (?, ?) AND symbol NOT IN ('0000')"),
        ("core", "SELECT id FROM stocks WHERE symbol IN (SELECT symbol FROM stocks LIMIT 5)"),
        ("market", "SELECT COUNT(*) AS n FROM canonical_market_daily WHERE date >= ?"),
    ]
    for domain, sql in valid_queries:
        resp = client.post("/finlab/backfill/d1/query", json={"sql": sql, "domain": domain})
        assert resp.status_code == 200, f"Expected 200 for domain={domain!r} sql={sql!r}, got {resp.status_code}: {resp.text}"
    assert len(calls) == len(valid_queries)


def test_batch_endpoint_rejects_reads_pragma_and_mixed_bad_statement(monkeypatch) -> None:
    client, calls = _d1_proxy_test_client(monkeypatch)
    # Batch must reject SELECT and PRAGMA
    for sql in ("SELECT id FROM stocks", "PRAGMA table_info(stocks)"):
        resp = client.post("/finlab/backfill/d1/batch", json={"statements": [{"sql": sql}], "domain": "core"})
        assert resp.status_code == 400

    # Batch must also reject bare SQLite `IN <table>` inside DML (F1)
    resp = client.post(
        "/finlab/backfill/d1/batch",
        json={
            "domain": "core",
            "statements": [{"sql": "DELETE FROM stocks WHERE 'x' IN users", "params": []}],
        },
    )
    assert resp.status_code == 400
    assert calls == []

    # One bad statement in a multi-statement batch must reject the entire batch before touching D1
    resp = client.post(
        "/finlab/backfill/d1/batch",
        json={
            "domain": "core",
            "statements": [
                {"sql": "INSERT INTO stocks (symbol) VALUES (?)", "params": ["2330"]},
                {"sql": "DELETE FROM sqlite_master WHERE name=?", "params": ["x"]},
            ],
        },
    )
    assert resp.status_code == 400
    assert calls == []


_SQL_LEADING_VERB_RE = re.compile(r"^\s*(SELECT|INSERT|UPDATE|DELETE|REPLACE|PRAGMA|WITH)\b", re.I)
_SQL_ANY_PATTERN_RE = re.compile(
    r"\b(SELECT\s+.+\s+FROM|INSERT\s+(?:OR\s+\w+\s+)?INTO|UPDATE\s+\w+\s+SET|DELETE\s+FROM|REPLACE\s+INTO|PRAGMA\s+table_info)\b",
    re.I | re.S,
)

# Files listed in ml-controller/routers/finlab.py's whitelist provenance comment.
_PROXY_TOOL_FILES: tuple[str, ...] = (
    "tools/finlab_v4_remote_backfill.py",
    "tools/finlab_revenue_monthly_release.py",
    "tools/finlab_macro_context_snapshot.py",
    "tools/finlab_canonical_apply_d1.py",
    "tools/canonical_adj_repair.py",
    "ml-controller/services/finlab_canonical_materializer.py",
)

# Domain routing for static SQL constants built inside helper functions (outside direct
# ops_d1_*/market_d1_* or explicit domain="..." call sites).
_INDIRECT_STATIC_SQL_DOMAINS: dict[tuple[str, str], str] = {
    ("tools/finlab_v4_remote_backfill.py", "d1_counts"): "market",
    ("tools/finlab_v4_remote_backfill.py", "insert_source_key_report"): "ops",
    ("tools/finlab_v4_remote_backfill.py", "insert_finlab_trading_restrictions"): "market",
    ("tools/finlab_v4_remote_backfill.py", "insert_finlab_cnyes_evidence"): "market",
    ("tools/finlab_v4_remote_backfill.py", "plan_adjusted_rebase_repair"): "market",
    ("tools/finlab_v4_remote_backfill.py", "load_regime_context_released_floors"): "market",
    ("tools/finlab_v4_remote_backfill.py", "materialize_canonical_to_d1"): "ops",
    ("tools/finlab_revenue_monthly_release.py", "<module>"): "market",
    ("tools/finlab_macro_context_snapshot.py", "build_d1_upsert_statements"): "market",
    ("tools/canonical_adj_repair.py", "plan_repair"): "market",
    ("ml-controller/services/finlab_canonical_materializer.py", "_taxonomy_stale_row_cleanup_statements"): "market",
    ("ml-controller/services/finlab_canonical_materializer.py", "_taxonomy_owner_snapshot_cleanup_statements"): "market",
    ("ml-controller/services/finlab_canonical_materializer.py", "taxonomy_prune_guard_receipt_query"): "market",
    ("ml-controller/services/finlab_canonical_materializer.py", "taxonomy_prune_skip_log_statements"): "ops",
    ("ml-controller/services/finlab_canonical_materializer.py", "build_d1_upsert_statements"): "ops",
    ("ml-controller/services/finlab_canonical_materializer.py", "build_adjusted_rebase_repair"): "market",
}

# Explicit inventory of f-string SQL templates that cannot be parsed purely statically.
# Key: (rel_path, enclosing_function, stable_template_fingerprint) -> reason + runtime test coverage.
_DYNAMIC_FSTRING_SQL_INVENTORY: dict[tuple[str, str, str], str] = {
    (
        "tools/finlab_v4_remote_backfill.py",
        "read_ready_source_key_artifacts",
        "FROM source_key_report ... field IN ({placeholders})",
    ): "Dynamic IN placeholder count from requested field list; ops.read source_key_report covered by live capture in test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist.",
    (
        "tools/finlab_v4_remote_backfill.py",
        "canonical_lineage_storage",
        "(SELECT lineage_id FROM {table} LIMIT 0)",
    ): "Dynamic subquery list assembled across canonical_lineage_runs + LINEAGE_REF_TABLES; market.read covered by live capture in test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist.",
    (
        "tools/finlab_v4_remote_backfill.py",
        "plan_adjusted_rebase_repair",
        "FROM canonical_market_daily ... date IN ({chunk})",
    ): "Dynamic IN placeholder count for anchor_dates chunk; market.read canonical_market_daily covered by explicit template in test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist.",
    (
        "tools/finlab_v4_remote_backfill.py",
        "plan_adjusted_rebase_repair",
        "FROM canonical_market_daily ... stock_id IN ({chunk})",
    ): "Dynamic IN placeholder count for kbreak selected_symbols chunk; market.read canonical_market_daily covered by explicit template in test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist.",
    (
        "tools/finlab_v4_remote_backfill.py",
        "plan_adjusted_rebase_repair",
        "FROM stocks WHERE symbol IN ({chunk})",
    ): "Dynamic IN placeholder count for core stock identity chunk; core.read stocks covered by explicit template in test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist.",
    (
        "tools/finlab_canonical_apply_d1.py",
        "_current_listing",
        "FROM stocks WHERE symbol IN ({placeholders})",
    ): "Dynamic IN placeholder count for scoped security_master symbols; core.read stocks covered by explicit template in test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist.",
    (
        "tools/canonical_adj_repair.py",
        "main",
        "FROM stocks WHERE symbol IN ({chunk})",
    ): "Dynamic IN placeholder count for core stock identity chunk; core.read stocks covered by explicit template in test_every_real_finlab_backfill_sql_query_and_dml_passes_whitelist.",
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "_upsert_statement",
        "SELECT {select_sql} FROM json_each(?) WHERE 1",
    ): "Dynamic json_extract projection list for multi-row upsert values_clause; runtime statements validated via build_d1_upsert_statements/build_market_domain_insert_statements.",
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "_upsert_statement",
        "INSERT INTO {table} ({column_sql}) {values_clause} ON CONFLICT({conflict_sql}) {conflict_action}",
    ): "Dynamic table/column/conflict upsert builder; all concrete tables validated via build_d1_upsert_statements/build_market_domain_insert_statements.",
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "_taxonomy_prune_guard_baseline_statements",
        "INSERT INTO source_quality_metrics ... FROM finlab_taxonomy_tags ... LEFT JOIN source_quality_metrics",
    ): "Dynamic json_extract helper expressions interpolated into SQL; market.dml source_quality_metrics + market.read finlab_taxonomy_tags/source_quality_metrics validated via build_d1_upsert_statements.",
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "_taxonomy_owner_snapshot_cleanup_statements",
        "(SELECT COUNT(*) FROM finlab_taxonomy_tags ... {current}=?)",
    ): "Dynamic subquery fragment interpolated into retained_rows UPDATE; market.read finlab_taxonomy_tags validated via build_d1_upsert_statements.",
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "_taxonomy_owner_snapshot_cleanup_statements",
        "UPDATE source_quality_metrics SET metrics_json=json_set(..., {retained}, {total}) {pending}",
    ): "Dynamic subquery/WHERE fragments interpolated into UPDATE; market.dml source_quality_metrics + market.read finlab_taxonomy_tags validated via build_d1_upsert_statements.",
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "_taxonomy_owner_snapshot_cleanup_statements",
        "UPDATE source_quality_metrics SET freshness_status=CASE WHEN {applied} ... {pending}",
    ): "Dynamic json_extract CASE expressions and WHERE fragment interpolated into UPDATE; market.dml source_quality_metrics validated via build_d1_upsert_statements.",
    (
        "ml-controller/services/finlab_canonical_materializer.py",
        "_taxonomy_owner_snapshot_cleanup_statements",
        "DELETE FROM finlab_taxonomy_tags ... EXISTS (SELECT 1 FROM source_quality_metrics {_TAXONOMY_RECEIPT_KEY} ...)",
    ): "Dynamic json_extract filter and receipt WHERE fragment interpolated into DELETE; market.dml finlab_taxonomy_tags + market.read source_quality_metrics validated via build_d1_upsert_statements.",
}


def _ast_parent_map(tree: ast.AST) -> dict[int, ast.AST]:
    return {id(child): parent for parent in ast.walk(tree) for child in ast.iter_child_nodes(parent)}


def _enclosing_function(node: ast.AST, parent_map: dict[int, ast.AST]) -> str:
    cur = node
    while id(cur) in parent_map:
        cur = parent_map[id(cur)]
        if isinstance(cur, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return cur.name
    return "<module>"


def _is_pg_native_sql_site(node: ast.AST, parent_map: dict[int, ast.AST]) -> bool:
    """PG-native SQL (`*_PG_SQL` constants, `*_pg_sql` builders) never goes through the D1 proxy."""
    cur = node
    while id(cur) in parent_map:
        cur = parent_map[id(cur)]
        if isinstance(cur, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return cur.name.endswith("_pg_sql")
        targets = cur.targets if isinstance(cur, ast.Assign) else [cur.target] if isinstance(cur, ast.AnnAssign) else []
        if any(isinstance(target, ast.Name) and target.id.endswith("_PG_SQL") for target in targets):
            return True
    return False


def _direct_call_domain(node: ast.AST, parent_map: dict[int, ast.AST]) -> str | None:
    cur = node
    while id(cur) in parent_map:
        cur = parent_map[id(cur)]
        if isinstance(cur, ast.Call):
            func_name = ast.unparse(cur.func)
            leaf_name = func_name.rsplit(".", 1)[-1]
            if leaf_name in {"ops_d1_query", "ops_d1_exec", "ops_d1_batch_execute"}:
                return "ops"
            if leaf_name in {"market_d1_query", "market_d1_exec", "market_d1_batch_execute"}:
                return "market"
            for kw in cur.keywords:
                if kw.arg == "domain" and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                    return kw.value.value.strip().lower()
            if leaf_name in {"d1_query", "d1_exec", "d1_batch_execute", "query"}:
                return None
    return None


def _render_fstring_preview(node: ast.JoinedStr) -> str:
    parts: list[str] = []
    for part in node.values:
        if isinstance(part, ast.Constant) and isinstance(part.value, str):
            parts.append(part.value)
        elif isinstance(part, ast.FormattedValue):
            parts.append("{" + ast.unparse(part.value) + "}")
    return " ".join("".join(parts).split())


def _classify_fstring_fingerprint(rel_path: str, func_name: str, preview: str) -> str:
    if "FROM source_key_report" in preview and "field IN (" in preview:
        return "FROM source_key_report ... field IN ({placeholders})"
    if "SELECT lineage_id FROM {table} LIMIT 0" in preview:
        return "(SELECT lineage_id FROM {table} LIMIT 0)"
    if "FROM canonical_market_daily" in preview and "date IN (" in preview:
        return "FROM canonical_market_daily ... date IN ({chunk})"
    if "FROM canonical_market_daily" in preview and "stock_id IN (" in preview:
        return "FROM canonical_market_daily ... stock_id IN ({chunk})"
    if "FROM stocks WHERE symbol IN ({placeholders})" in preview:
        return "FROM stocks WHERE symbol IN ({placeholders})"
    if "FROM stocks WHERE symbol IN (" in preview:
        return "FROM stocks WHERE symbol IN ({chunk})"
    if "FROM json_each(?) WHERE 1" in preview:
        return "SELECT {select_sql} FROM json_each(?) WHERE 1"
    if "INSERT INTO {table} ({column_sql})" in preview:
        return "INSERT INTO {table} ({column_sql}) {values_clause} ON CONFLICT({conflict_sql}) {conflict_action}"
    if "INSERT INTO source_quality_metrics" in preview and "FROM finlab_taxonomy_tags" in preview:
        return "INSERT INTO source_quality_metrics ... FROM finlab_taxonomy_tags ... LEFT JOIN source_quality_metrics"
    if preview.startswith("(SELECT COUNT(*) FROM finlab_taxonomy_tags") and "{current}=?" in preview:
        return "(SELECT COUNT(*) FROM finlab_taxonomy_tags ... {current}=?)"
    if "UPDATE source_quality_metrics SET metrics_json=json_set" in preview and "{retained}" in preview:
        return "UPDATE source_quality_metrics SET metrics_json=json_set(..., {retained}, {total}) {pending}"
    if "UPDATE source_quality_metrics SET freshness_status=CASE WHEN {applied}" in preview:
        return "UPDATE source_quality_metrics SET freshness_status=CASE WHEN {applied} ... {pending}"
    if "DELETE FROM finlab_taxonomy_tags" in preview and "{_TAXONOMY_RECEIPT_KEY}" in preview:
        return "DELETE FROM finlab_taxonomy_tags ... EXISTS (SELECT 1 FROM source_quality_metrics {_TAXONOMY_RECEIPT_KEY} ...)"
    return f"UNCLASSIFIED({rel_path}:{func_name}:{preview[:100]})"


def _pg_native_node_ids(tree: ast.AST) -> set[int]:
    """Nodes inside `*_PG_SQL` constants and `*_pg_sql()` builders: PG text (card #955) never goes through the D1 proxy."""
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            pg_native = all(isinstance(t, ast.Name) and t.id.endswith("_PG_SQL") for t in node.targets)
        else:
            pg_native = isinstance(node, ast.FunctionDef) and node.name.endswith("_pg_sql")
        if pg_native:
            ids.update(id(child) for child in ast.walk(node))
    return ids


def test_rebase_repairs_sql_constants_from_backfill_ast_pass_ops_whitelist() -> None:
    """SPEC #911 §3.2: AST-extract every canonical_adjusted_rebase_repairs_v1 SQL constant and validate on ops."""
    backfill_path = REPO_ROOT / "tools" / "finlab_v4_remote_backfill.py"
    tree = ast.parse(backfill_path.read_text(encoding="utf-8-sig"), filename=str(backfill_path))
    joined_children = {
        id(value)
        for node in ast.walk(tree)
        if isinstance(node, ast.JoinedStr)
        for value in node.values
    }
    pg_native = _pg_native_node_ids(tree)

    extracted: list[tuple[int, str]] = []
    for node in sorted(ast.walk(tree), key=lambda item: getattr(item, "lineno", 0)):
        if (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and id(node) not in joined_children
            and id(node) not in pg_native
            and "canonical_adjusted_rebase_repairs_v1" in node.value
            and _SQL_LEADING_VERB_RE.match(node.value)
        ):
            extracted.append((node.lineno, node.value))

    assert len(extracted) >= 6, f"Expected >=6 rebase repair SQL constants, found {len(extracted)}"

    read_count = 0
    dml_count = 0
    for lineno, sql in extracted:
        match = _SQL_LEADING_VERB_RE.match(sql)
        assert match is not None
        leading = match.group(1).upper()
        is_read = leading in finlab.D1_PROXY_ALLOWED_READ
        verb = finlab._validate_d1_proxy_sql(
            sql,
            domain="ops",
            allow_read=is_read,
            allow_dml=not is_read,
        )
        if is_read:
            read_count += 1
            assert verb in finlab.D1_PROXY_ALLOWED_READ, f"L{lineno}: unexpected read verb {verb}"
        else:
            dml_count += 1
            assert verb in finlab.D1_PROXY_ALLOWED_DML, f"L{lineno}: unexpected dml verb {verb}"

        # Table must remain isolated to ops (never opened on core or market).
        for other_domain in ("core", "market"):
            with pytest.raises(ValueError, match="not allowed"):
                finlab._validate_d1_proxy_sql(
                    sql,
                    domain=other_domain,
                    allow_read=is_read,
                    allow_dml=not is_read,
                )

    assert read_count >= 1, "Expected at least 1 SELECT constant on canonical_adjusted_rebase_repairs_v1"
    assert dml_count >= 5, f"Expected at least 5 DML constants on canonical_adjusted_rebase_repairs_v1, got {dml_count}"


def test_static_sql_tables_across_proxy_tools_match_domain_whitelist() -> None:
    """SPEC #911 §3.3: scan all tools cited in finlab.py provenance comment against domain whitelist."""
    # Keep _PROXY_TOOL_FILES synchronized with finlab.py's provenance comment.
    finlab_src = (REPO_ROOT / "ml-controller" / "routers" / "finlab.py").read_text(encoding="utf-8-sig")
    comment_match = re.search(
        r"((?:^\s*#.*\n)+)(?=\s*D1_PROXY_DOMAIN_TABLE_WHITELIST\b)",
        finlab_src,
        re.MULTILINE,
    )
    assert comment_match is not None, "Could not locate provenance comment above D1_PROXY_DOMAIN_TABLE_WHITELIST"
    comment_paths = set(re.findall(r"(?:tools|services)/[a-zA-Z0-9_]+\.py", comment_match.group(1)))
    normalized_scanned = {
        path.removeprefix("ml-controller/")
        for path in _PROXY_TOOL_FILES
    }
    assert comment_paths == normalized_scanned, (
        f"finlab.py whitelist provenance comment drifted from _PROXY_TOOL_FILES: "
        f"comment={sorted(comment_paths)} scanned={sorted(normalized_scanned)}"
    )

    static_checked = 0
    discovered_fstrings: set[tuple[str, str, str]] = set()
    missing_tables: list[str] = []

    for rel_path in _PROXY_TOOL_FILES:
        abs_path = REPO_ROOT / rel_path
        tree = ast.parse(abs_path.read_text(encoding="utf-8-sig"), filename=rel_path)
        parent_map = _ast_parent_map(tree)
        joined_children = {
            id(value)
            for node in ast.walk(tree)
            if isinstance(node, ast.JoinedStr)
            for value in node.values
        }
        pg_native = _pg_native_node_ids(tree)

        for node in sorted(ast.walk(tree), key=lambda item: getattr(item, "lineno", 0)):
            if id(node) in pg_native:
                continue
            # Skip PG-native SQL constants (`*_PG_SQL`) and builders (`*_pg_sql`): these target
            # PostgreSQL directly (`<domain>.<table>`) and never pass through the D1 proxy, so
            # they must NOT be added to `D1_PROXY_DOMAIN_TABLE_WHITELIST`.
            func_name_pre = _enclosing_function(node, parent_map)
            if func_name_pre.endswith("_pg_sql"):
                continue
            parent_node = parent_map.get(node)
            if isinstance(parent_node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id.endswith("_PG_SQL")
                for t in parent_node.targets
            ):
                continue
            if (
                isinstance(parent_node, ast.AnnAssign)
                and isinstance(parent_node.target, ast.Name)
                and parent_node.target.id.endswith("_PG_SQL")
            ):
                continue

            if isinstance(node, ast.JoinedStr):
                preview = _render_fstring_preview(node)
                if _SQL_ANY_PATTERN_RE.search(preview) and not _is_pg_native_sql_site(node, parent_map):
                    func_name = _enclosing_function(node, parent_map)
                    fingerprint = _classify_fstring_fingerprint(rel_path, func_name, preview)
                    discovered_fstrings.add((rel_path, func_name, fingerprint))
                continue

            if not (isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in joined_children):
                continue
            raw_sql = node.value.strip()
            candidate_sql = raw_sql[1:-1].strip() if raw_sql.startswith("(") and raw_sql.endswith(")") else raw_sql
            if not _SQL_LEADING_VERB_RE.match(candidate_sql):
                continue
            if _is_pg_native_sql_site(node, parent_map):
                assert "?" not in candidate_sql, f"D1 SQL under a PG name at {rel_path}:{node.lineno}"
                continue
            try:
                tokens = finlab._tokenize_d1_proxy_sql(candidate_sql)
                verb, read_tables, write_tables = finlab._parse_d1_proxy_statement(
                    tokens, frozenset(), allow_dml=True, allow_pragma=True,
                )
            except ValueError:
                continue
            if not (read_tables or write_tables):
                continue

            func_name = _enclosing_function(node, parent_map)
            domain = _direct_call_domain(node, parent_map) or _INDIRECT_STATIC_SQL_DOMAINS.get((rel_path, func_name))
            assert domain in finlab.D1_PROXY_ALLOWED_DOMAINS, (
                f"Unmapped static SQL site {rel_path}:{node.lineno} in {func_name} "
                f"(verb={verb}, read={sorted(read_tables)}, write={sorted(write_tables)})"
            )

            allow_read = verb in finlab.D1_PROXY_ALLOWED_READ
            allow_dml = verb in finlab.D1_PROXY_ALLOWED_DML
            try:
                finlab._validate_d1_proxy_sql(
                    candidate_sql,
                    domain=domain,
                    allow_read=allow_read,
                    allow_dml=allow_dml,
                )
            except ValueError as exc:
                missing_tables.append(f"{rel_path}:{node.lineno} ({func_name}, domain={domain}): {exc}")
            static_checked += 1

    assert static_checked >= 45, f"Expected >=45 static SQL statements across proxy tools, checked {static_checked}"
    assert missing_tables == [], "Static SQL whitelist gaps detected:\n" + "\n".join(missing_tables)

    expected_fstrings = set(_DYNAMIC_FSTRING_SQL_INVENTORY)
    unlisted = sorted(discovered_fstrings - expected_fstrings)
    stale = sorted(expected_fstrings - discovered_fstrings)
    assert unlisted == [], f"Undocumented dynamic f-string SQL sites discovered: {unlisted}"
    assert stale == [], f"Stale entries in _DYNAMIC_FSTRING_SQL_INVENTORY: {stale}"


def test_load_open_rebase_events_through_real_d1_proxy_returns_empty_on_empty_table(monkeypatch) -> None:
    """SPEC #911 §3.4: load_open_rebase_events runs through real FastAPI proxy validation against an empty ops table."""
    backfill = _load_tool("tools/finlab_v4_remote_backfill.py", "finlab_v4_remote_backfill_rebase_proxy")

    conn = sqlite3.connect(":memory:", check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        migration_sql = (
            REPO_ROOT / "worker" / "domain-migrations" / "ops" / "0034_canonical_adjusted_rebase_repairs.sql"
        ).read_text(encoding="utf-8-sig")
        conn.executescript(migration_sql)

        executed: list[tuple[str, str, list[Any]]] = []

        class SqliteBackedProxyClient:
            def __init__(self, domain: str) -> None:
                self.domain = domain

            def query(self, sql: str, params: list[Any], timeout: float = 120.0) -> list[dict[str, Any]]:
                executed.append((self.domain, sql, list(params)))
                cursor = conn.execute(sql, params)
                return [dict(row) for row in cursor.fetchall()]

            def execute(self, sql: str, params: list[Any], timeout: float = 120.0) -> dict[str, Any]:
                raise AssertionError(f"Unexpected DML execution on read test: {sql}")

            def batch_execute(self, statements: list[tuple[str, list[Any]]], timeout: float = 120.0, chunk_size: int = 250):
                raise AssertionError("Unexpected batch_execute on read test")

        monkeypatch.setattr(finlab, "_d1_proxy_client", lambda domain: SqliteBackedProxyClient(domain))
        monkeypatch.setattr(finlab, "_D1_PROXY_LOCK", asyncio.Lock())
        app = FastAPI()
        app.include_router(finlab.router)
        client = TestClient(app)

        monkeypatch.setenv("FINLAB_CONTROLLER_D1_QUERY_URL", "http://testserver/finlab/backfill/d1/query")
        monkeypatch.setenv("FINLAB_CONTROLLER_TOKEN", "test-proxy-token")

        def _post_through_real_proxy(
            url: str,
            body: dict[str, Any],
            headers: dict[str, str],
            *,
            timeout: float = 120,
            label: str = "",
            retry_transient: bool = False,
            error_limit: int = 800,
        ) -> dict[str, Any]:
            assert url.endswith("/finlab/backfill/d1/query")
            assert headers.get("X-Controller-Token") == "test-proxy-token"
            resp = client.post("/finlab/backfill/d1/query", json=body)
            if resp.status_code >= 400:
                raise RuntimeError(resp.text[:error_limit])
            return resp.json()

        monkeypatch.setattr(backfill, "d1_post_json", _post_through_real_proxy)

        events = backfill.load_open_rebase_events(backfill.d1_query)
        assert events == []
        assert len(executed) == 1
        assert executed[0][0] == "ops"
        assert "canonical_adjusted_rebase_repairs_v1" in executed[0][1]
    finally:
        conn.close()
