"""Verify A5 d1_counts lane-scoped key filtering and backward compatibility."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
TOOL_PATH = REPO_ROOT / "tools" / "finlab_v4_remote_backfill.py"


def _load_tool():
    name = "finlab_v4_remote_backfill_a5_test"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, TOOL_PATH)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def test_d1_counts_broker_lane_only_queries_two_tables_and_skips_stock_prices(monkeypatch):
    tool = _load_tool()
    calls: list[tuple[str, list]] = []

    def fake_query(sql: str, params=None):
        calls.append((sql, list(params or [])))
        if "canonical_broker_flow_daily" in sql:
            return [{"n": 2394}]
        if "canonical_broker_rank_daily" in sql:
            return [{"n": 13595}]
        return [{"n": 999}]

    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    monkeypatch.setattr(tool, "market_d1_query", fake_query)

    keys = tool.stockvision_count_keys_for_lanes({"broker_flow_diversity"})
    assert keys == {"canonical_broker_flow_daily", "canonical_broker_rank_daily"}
    scoped = tool.d1_counts("2026-11-27", keys=keys)
    assert len(calls) == 2
    assert all("stock_prices" not in sql for sql, _ in calls)
    assert scoped == {"canonical_broker_flow_daily": 2394, "canonical_broker_rank_daily": 13595}

    # Diff summary parity vs full 13-key count
    calls.clear()
    full = tool.d1_counts("2026-11-27")
    assert len(calls) == 13
    assert tool.stockvision_count_for_lane(scoped, "broker_flow_diversity") == tool.stockvision_count_for_lane(
        full, "broker_flow_diversity"
    )
    assert tool.aggregate_diff_summary(
        2500, tool.stockvision_count_for_lane(scoped, "broker_flow_diversity"), ["net_shares"]
    ) == tool.aggregate_diff_summary(
        2500, tool.stockvision_count_for_lane(full, "broker_flow_diversity"), ["net_shares"]
    )


def test_d1_counts_none_preserves_all_13_queries_in_order(monkeypatch):
    tool = _load_tool()
    calls: list[str] = []
    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    monkeypatch.setattr(tool, "market_d1_query", lambda sql, params=None: calls.append(sql) or [{"n": 7}])

    counts = tool.d1_counts("2026-11-27")
    assert len(calls) == 13
    expected_tables = [
        "stock_prices",
        "chip_data",
        "monthly_revenue",
        "canonical_market_daily",
        "canonical_chip_daily",
        "canonical_institutional_amount_daily",
        "canonical_market_index_daily",
        "canonical_futures_daily",
        "canonical_market_summary_daily",
        "canonical_regime_context_daily",
        "canonical_revenue_monthly",
        "canonical_broker_flow_daily",
        "canonical_broker_rank_daily",
    ]
    for sql, tbl in zip(calls, expected_tables):
        assert f"FROM {tbl} " in sql
    assert len(counts) == 13


def test_d1_counts_empty_keys_makes_zero_d1_calls_and_reports_unobserved(monkeypatch):
    tool = _load_tool()
    calls: list[str] = []
    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    monkeypatch.setattr(tool, "market_d1_query", lambda sql, params=None: calls.append(sql) or [{"n": 1}])

    keys = tool.stockvision_count_keys_for_lanes(["trading_restrictions", "fundamental_factor_diversity"])
    assert keys == set()
    counts = tool.d1_counts("2026-11-27", keys=keys)
    assert counts == {}
    assert calls == []
    for lane in ("trading_restrictions", "fundamental_factor_diversity"):
        sv_rows = tool.stockvision_count_for_lane(counts, lane)
        assert sv_rows is None
        summary = tool.aggregate_diff_summary(100, sv_rows, [])
        assert summary["stockvision_observed"] is False
        assert summary["stockvision_rows"] is None
        assert summary["missing_in_stockvision"] is None


def test_refresh_stockvision_diff_counts_queries_only_manifest_lane_keys(monkeypatch):
    tool = _load_tool()
    calls: list[str] = []

    def fake_query(sql: str, params=None):
        calls.append(sql)
        if "canonical_broker_flow_daily" in sql:
            return [{"n": 2394}]
        if "canonical_broker_rank_daily" in sql:
            return [{"n": 13595}]
        raise AssertionError(f"unexpected query: {sql}")

    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    monkeypatch.setattr(tool, "market_d1_query", fake_query)

    manifest = {
        "summary": {"gap_fill_rows": 0, "missing_in_stockvision": 0},
        "diff_reports": [
            {"dataset_lane": "broker_flow_diversity", "summary": tool.aggregate_diff_summary(2400, 0, [])},
            {"dataset_lane": "trading_restrictions", "summary": tool.aggregate_diff_summary(500, 0, [])},
        ],
    }
    tool.refresh_stockvision_diff_counts(manifest, start="2026-11-27")
    assert len(calls) == 2
    assert all("stock_prices" not in sql for sql in calls)
    by_lane = {d["dataset_lane"]: d["summary"] for d in manifest["diff_reports"]}
    assert by_lane["broker_flow_diversity"]["stockvision_rows"] == 2394
    assert by_lane["broker_flow_diversity"]["missing_in_stockvision"] == 6
    assert by_lane["trading_restrictions"]["stockvision_observed"] is False
    assert by_lane["trading_restrictions"]["missing_in_stockvision"] is None
    assert manifest["summary"]["missing_in_stockvision"] == 6
    assert manifest["summary"]["gap_fill_rows"] == 1


def test_d1_counts_clamps_mk6a_key_to_released_date_floor(monkeypatch):
    import sqlite3

    tool = _load_tool()
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.executescript((REPO_ROOT / "worker" / "domain-schemas" / "market.sql").read_text(encoding="utf-8"))
    con.execute(
        "INSERT INTO canonical_regime_context_daily(date, dataset, field, category, source, value, lineage_json, as_of_date) "
        "VALUES ('2026-01-05','tw_margin','bal','all','finlab',1.0,'{}','2026-01-05'),"
        "('2026-09-01','tw_margin','bal','all','finlab',2.0,'{}','2026-09-01')"
    )
    con.execute(
        "INSERT INTO market_retention_releases_v1(artifact_id, checksum, dataset_id, row_count) "
        "VALUES ('released-floor:canonical_regime_context_daily:2026-08-15','sha256:abc','canonical_regime_context_daily:released_floor',1)"
    )

    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    monkeypatch.setattr(
        tool,
        "market_d1_query",
        lambda sql, params=None: [dict(r) for r in con.execute(sql, list(params or [])).fetchall()],
    )

    counts = tool.d1_counts("2026-01-01", keys=["canonical_regime_context_daily"])
    assert counts == {"canonical_regime_context_daily": 1}
    con.close()


def test_materialize_specs_queries_only_selected_lane_keys(monkeypatch, tmp_path):
    import types
    import pandas as pd

    tool = _load_tool()
    rights_spec = importlib.util.spec_from_file_location(
        "finlab_rights_adjustment_a5_test", REPO_ROOT / "tools" / "finlab_rights_adjustment.py"
    )
    rights_mod = importlib.util.module_from_spec(rights_spec)
    assert rights_spec and rights_spec.loader
    rights_spec.loader.exec_module(rights_mod)

    source = pd.DataFrame(
        {str(2000 + i): [100.0, 101.0] for i in range(100)},
        index=pd.to_datetime(["2026-11-26", "2026-11-27"]),
    )
    announcement = rights_mod.no_rights_announcement()
    monkeypatch.setitem(
        sys.modules,
        "finlab",
        types.SimpleNamespace(
            data=types.SimpleNamespace(get=lambda key: announcement if key == "dividend_announcement" else source),
            login=lambda *_a: None,
        ),
    )
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda *_a: None)
    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    monkeypatch.delenv("FINLAB_OFFICIAL_HISTORY_CACHE_PREFIX", raising=False)

    def fake_official_json_get(url: str, *, label: str, timeout: float = 30.0):
        from urllib.parse import parse_qs, urlparse

        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        if "type=MS" in url:
            day = query["date"][0]
            return {
                "stat": "OK",
                "date": day,
                "tables": [
                    {
                        "fields": ["類型", "整體市場", "股票"],
                        "data": [["上漲", "90", "60"], ["下跌", "90", "40"]],
                    }
                ],
            }
        if parsed.hostname == "www.twse.com.tw" and "MI_5MINS_HIST" in parsed.path:
            return {
                "date": "20261101",
                "stat": "OK",
                "data": [
                    ["115/11/26", "22500", "22600", "22400", "22550"],
                    ["115/11/27", "22550", "22700", "22500", "22650"],
                ],
            }
        if parsed.hostname == "www.tpex.org.tw" and "indexInfo/inx" in parsed.path:
            rows = [
                ["2026/11/26", "260", "262", "259", "261"],
                ["2026/11/27", "261", "263", "260", "262"],
            ]
            return {
                "date": "20261101",
                "tables": [{"fields": ["日期"], "totalCount": len(rows), "data": rows}],
            }
        raise AssertionError(f"unexpected official url in test: {url} (label={label})")

    monkeypatch.setattr(tool, "official_json_get", fake_official_json_get)
    monkeypatch.setattr(tool.time, "sleep", lambda _seconds: None)
    from services import training_us_capture, training_us_credit_capture

    monkeypatch.setattr(training_us_capture, "write_us_quote_capture", lambda **_kw: None)
    monkeypatch.setattr(training_us_credit_capture, "write_us_credit_capture_soft", lambda **_kw: None)

    calls: list[tuple[str, list]] = []

    def fake_query(sql: str, params=None):
        calls.append((sql, list(params or [])))
        if "canonical_market_daily" in sql:
            return [{"n": 1234}]
        raise AssertionError(f"unexpected query for daily_price lane: {sql}")

    monkeypatch.setattr(tool, "market_d1_query", fake_query)

    _, diffs, _, _ = tool.materialize_specs(
        years=3,
        run_dir=tmp_path / "daily-lane",
        lanes=["daily_price"],
        source_start_date="2026-11-27",
        source_end_date="2026-11-27",
        generated_at="2026-11-27T14:00:00Z",
        count_stockvision=True,
    )
    assert len(calls) == 1
    assert "canonical_market_daily" in calls[0][0]
    assert "stock_prices" not in calls[0][0]
    assert calls[0][1] == ["2026-11-27"]
    assert diffs[0]["dataset_lane"] == "daily_price"
    assert diffs[0]["summary"]["stockvision_rows"] == 1234
    assert diffs[0]["summary"]["stockvision_observed"] is True


def test_f1_regime_context_370d_backfill_clamps_to_released_floors_with_zero_trigger_abort(tmp_path):
    """F1 (Card #631 PR-1): tw_business_indicators 370d lookback + non-BI rows must clamp
    to market_retention_releases_v1 floors so market/0019 BEFORE INSERT triggers never ABORT."""
    import sqlite3
    import pytest
    import polars as pl
    from services.finlab_canonical_materializer import (
        FinLabCanonicalOutputs,
        build_d1_upsert_statements,
        build_regime_context_rows,
    )

    tool = _load_tool()
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.executescript((REPO_ROOT / "worker" / "domain-schemas" / "market.sql").read_text(encoding="utf-8"))

    # Seed pre-existing hot rows + MK-6a released-date floors inside the 370d lookback window:
    # tw_business_indicators floor = 2026-03-04 (250 sessions), non-BI floor = 2026-09-01 (90 sessions).
    con.execute(
        "INSERT INTO canonical_regime_context_daily(date, dataset, field, category, source, value, lineage_json, as_of_date) "
        "VALUES ('2026-03-05','tw_business_indicators','business_signal_score','score','finlab.tw_business_indicators',31.0,'{}','2026-03-05'),"
        "('2026-10-01','tw_option_put_call_ratio','put_call_ratio','all','finlab.tw_option_put_call_ratio',1.05,'{}','2026-10-01')"
    )
    con.execute(
        "INSERT INTO market_retention_releases_v1(artifact_id, checksum, dataset_id, row_count) VALUES "
        "('released-floor:canonical_regime_context_tw_business_indicators:2026-03-04','sha256:aaa','canonical_regime_context_tw_business_indicators:released_floor',1),"
        "('released-floor:canonical_regime_context_daily:2026-09-01','sha256:bbb','canonical_regime_context_daily:released_floor',1)"
    )

    # Create parquet capture spanning 370d lookback: 2026-02-20 (< BI floor) & 2026-03-05 / 2026-11-01 (>= BI floor),
    # plus tw_option_put_call_ratio 2026-08-20 (< default floor) & 2026-10-01 / 2026-11-01 (>= default floor).
    raw_dir = tmp_path / "raw" / "regime_context"
    raw_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": ["2026-02-20", "2026-03-05", "2026-11-01"],
        "score": [28.0, 32.0, 35.0],
    }).write_parquet(raw_dir / "business_signal_score.parquet")
    pl.DataFrame({
        "date": ["2026-08-20", "2026-10-01", "2026-11-01"],
        "all": [0.95, 1.12, 1.18],
    }).write_parquet(raw_dir / "tw_option_put_call_ratio.parquet")

    def _outputs_for(rows):
        return FinLabCanonicalOutputs(
            run_id="run-f1",
            generated_at="2027-03-01T14:00:00Z",
            artifact_root=str(tmp_path),
            canonical_market_daily=[],
            canonical_chip_daily=[],
            canonical_institutional_amount_daily=[],
            canonical_market_index_daily=[],
            canonical_futures_daily=[],
            canonical_market_summary_daily=[],
            canonical_regime_context_daily=rows,
            canonical_revenue_monthly=[],
            canonical_fundamental_features=[],
            canonical_broker_flow_daily=[],
            canonical_broker_rank_daily=[],
            finlab_taxonomy_tags=[],
            data_source_inventory=[],
            source_quality_metrics=[],
            manifest={},
        )

    # 1. Counterexample: WITHOUT floor clamping, market/0019 BEFORE INSERT trigger aborts on 2026-02-20.
    unclamped_rows = build_regime_context_rows(
        tmp_path,
        run_id="run-f1",
        generated_at="2027-03-01T14:00:00Z",
        start_date="2027-02-22",
        end_date="2027-03-01",
    )
    assert any(r["dataset"] == "tw_business_indicators" and r["date"] == "2026-02-20" for r in unclamped_rows)
    unclamped_stmts = [
        stmt for stmt in build_d1_upsert_statements(_outputs_for(unclamped_rows))
        if "canonical_regime_context_daily" in stmt[0]
    ]
    with pytest.raises(sqlite3.IntegrityError, match="retention_market_released_date"):
        for sql, params in unclamped_stmts:
            con.execute(sql, params)

    # 2. Fixed path: read floors via load_regime_context_released_floors & clamp in build_regime_context_rows.
    floors = tool.load_regime_context_released_floors(
        query_fn=lambda sql, params=None: [dict(r) for r in con.execute(sql, list(params or [])).fetchall()],
    )
    assert floors == {
        "canonical_regime_context_tw_business_indicators:released_floor": "2026-03-04",
        "canonical_regime_context_daily:released_floor": "2026-09-01",
    }
    clamped_rows = build_regime_context_rows(
        tmp_path,
        run_id="run-f1",
        generated_at="2027-03-01T14:00:00Z",
        start_date="2027-02-22",
        end_date="2027-03-01",
        regime_context_floors=floors,
    )
    assert all(
        (r["date"] >= "2026-03-04" if r["dataset"] == "tw_business_indicators" else r["date"] >= "2026-09-01")
        for r in clamped_rows
    )
    clamped_stmts = [
        stmt for stmt in build_d1_upsert_statements(_outputs_for(clamped_rows))
        if "canonical_regime_context_daily" in stmt[0]
    ]
    assert clamped_stmts, "expected >= floor rows to emit upsert statements"
    for sql, params in clamped_stmts:
        con.execute(sql, params)

    # Existing row 2026-03-05 updated in-place (31.0 -> 32.0) and new 2026-11-01 inserted, 0 ABORT!
    bi_rows = {
        r["date"]: r["value"]
        for r in con.execute(
            "SELECT date, value FROM canonical_regime_context_daily WHERE dataset='tw_business_indicators'"
        ).fetchall()
    }
    assert bi_rows == {"2026-03-05": 32.0, "2026-11-01": 35.0}
    con.close()


def test_f1_materialize_canonical_to_d1_wires_released_floors_against_market_triggers(monkeypatch, tmp_path):
    """建議 1 (Card #631 PR-1 F1 wiring): exercise the prod call shape
    tools/finlab_v4_remote_backfill.py -> materialize_canonical_to_d1(..., dry_run=False)
    against an in-memory SQLite DB loaded with worker/domain-schemas/market.sql
    (including the 4 BEFORE INSERT/UPDATE triggers). Removing tools-side
    regime_context_floors wiring turns this test RED (ABORT retention_market_released_date)."""
    import sqlite3
    import polars as pl

    tool = _load_tool()
    con = sqlite3.connect(":memory:")
    con.row_factory = sqlite3.Row
    con.executescript((REPO_ROOT / "worker" / "domain-schemas" / "market.sql").read_text(encoding="utf-8"))

    # Confirm the 4 BEFORE INSERT/UPDATE triggers on canonical_regime_context_daily are active.
    triggers = [
        r["name"]
        for r in con.execute(
            "SELECT name FROM sqlite_master WHERE type='trigger' AND tbl_name='canonical_regime_context_daily'"
        ).fetchall()
    ]
    assert len(triggers) >= 4, f"expected >=4 market triggers on canonical_regime_context_daily, got {triggers}"

    # Seed existing hot rows and MK-6a released-date floors inside the 370d lookback window.
    con.execute(
        "INSERT INTO canonical_regime_context_daily(date, dataset, field, category, source, value, lineage_json, as_of_date) "
        "VALUES ('2026-03-05','tw_business_indicators','business_signal_score','score','finlab.tw_business_indicators',31.0,'{}','2026-03-05'),"
        "('2026-10-01','tw_option_put_call_ratio','put_call_ratio','all','finlab.tw_option_put_call_ratio',1.05,'{}','2026-10-01')"
    )
    con.execute(
        "INSERT INTO market_retention_releases_v1(artifact_id, checksum, dataset_id, row_count) VALUES "
        "('released-floor:canonical_regime_context_tw_business_indicators:2026-03-04','sha256:aaa','canonical_regime_context_tw_business_indicators:released_floor',1),"
        "('released-floor:canonical_regime_context_daily:2026-09-01','sha256:bbb','canonical_regime_context_daily:released_floor',1)"
    )

    raw_dir = tmp_path / "raw" / "regime_context"
    raw_dir.mkdir(parents=True, exist_ok=True)
    pl.DataFrame({
        "date": ["2026-02-20", "2026-03-05", "2026-11-01"],
        "score": [28.0, 32.0, 35.0],
    }).write_parquet(raw_dir / "business_signal_score.parquet")
    pl.DataFrame({
        "date": ["2026-08-20", "2026-10-01", "2027-02-25"],
        "all": [0.95, 1.12, 1.18],
    }).write_parquet(raw_dir / "tw_option_put_call_ratio.parquet")

    market_queries: list[str] = []
    market_executed_sql: list[str] = []

    def fake_market_d1_query(sql: str, params=None):
        market_queries.append(sql)
        return [dict(r) for r in con.execute(sql, list(params or [])).fetchall()]

    def fake_d1_batch_execute(batch, *, timeout=120.0, chunk_size=250, domain="legacy", retry_transient=True):
        assert domain == "market", f"unexpected batch domain: {domain}"
        changes = 0
        for sql, params in batch:
            market_executed_sql.append(sql)
            cur = con.execute(sql, list(params or []))
            changes += max(int(cur.rowcount or 0), 0)
        return {"total": len(batch), "success_count": len(batch), "error_count": 0, "changes_total": changes}

    monkeypatch.setattr(tool, "d1_unavailable", lambda _step: False)
    monkeypatch.setattr(tool, "market_domain_active", lambda: True)
    monkeypatch.setattr(tool, "market_d1_query", fake_market_d1_query)
    monkeypatch.setattr(tool, "d1_batch_execute", fake_d1_batch_execute)
    monkeypatch.setattr(
        tool,
        "ops_d1_batch_execute",
        lambda batch, **_kw: {"total": len(batch), "success_count": len(batch), "error_count": 0, "changes_total": len(batch)},
    )

    manifest = {
        "run_id": "run-f1-wiring",
        "generated_at": "2027-03-01T14:00:00Z",
        "artifact_root": str(tmp_path),
        "datasets": [{"lane": "regime_context"}],
    }
    res = tool.materialize_canonical_to_d1(
        manifest,
        datasets=["canonical_regime_context_daily"],
        start_date="2027-02-22",
        end_date="2027-03-01",
        dry_run=False,
    )

    assert any("market_retention_releases_v1" in sql for sql in market_queries), "expected floor lookup query"
    assert any("canonical_regime_context_daily" in sql for sql in market_executed_sql), "expected market upserts executed"
    assert res["apply_result"]["error_count"] == 0

    bi_rows = {
        r["date"]: r["value"]
        for r in con.execute(
            "SELECT date, value FROM canonical_regime_context_daily WHERE dataset='tw_business_indicators'"
        ).fetchall()
    }
    pcr_rows = {
        r["date"]: r["value"]
        for r in con.execute(
            "SELECT date, value FROM canonical_regime_context_daily WHERE dataset='tw_option_put_call_ratio'"
        ).fetchall()
    }
    assert bi_rows == {"2026-03-05": 32.0, "2026-11-01": 35.0}
    assert pcr_rows == {"2026-10-01": 1.05, "2027-02-25": 1.18}

    # Also verify a wider backfill spanning non-BI floor (2026-08-20 < 2026-09-01) clamps non-BI rows with 0 ABORT.
    res_wide = tool.materialize_canonical_to_d1(
        manifest,
        datasets=["canonical_regime_context_daily"],
        start_date="2026-08-15",
        end_date="2027-03-01",
        dry_run=False,
    )
    assert res_wide["apply_result"]["error_count"] == 0
    pcr_rows_after = {
        r["date"]: r["value"]
        for r in con.execute(
            "SELECT date, value FROM canonical_regime_context_daily WHERE dataset='tw_option_put_call_ratio'"
        ).fetchall()
    }
    assert pcr_rows_after == {"2026-10-01": 1.12, "2027-02-25": 1.18}
    con.close()
