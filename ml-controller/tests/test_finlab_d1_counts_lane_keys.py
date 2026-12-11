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
