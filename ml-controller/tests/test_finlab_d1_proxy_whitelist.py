from __future__ import annotations

import asyncio
import importlib.util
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
