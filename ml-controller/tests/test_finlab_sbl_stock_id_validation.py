"""Board #746: SBL stock_id name-pollution root-cause fix, fail-closed validation, and alert tests."""
from __future__ import annotations

from pathlib import Path
import importlib.util
import sys

import pandas as pd
import polars as pl
import pytest

from services import discord_alert
from services.finlab_canonical_materializer import (
    CanonicalStockIdError,
    FinLabCanonicalOutputs,
    build_chip_rows,
    build_d1_upsert_statements,
    is_valid_canonical_stock_id,
    parse_canonical_wide_stock_id,
    validate_canonical_chip_rows,
)


def _load_backfill_tool():
    root = Path(__file__).resolve().parents[2]
    path = root / "tools" / "finlab_v4_remote_backfill.py"
    spec = importlib.util.spec_from_file_location("finlab_v4_remote_backfill_sbl_test", path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("raw,expected", [
    ("2330", ("2330", False)),
    ("00400A", ("00400A", False)),
    ("00679B", ("00679B", False)),
    ("2887Z1", ("2887Z1", False)),
    ("009801", ("009801", False)),
    ("00400A 主動國泰動能高息", ("00400A", True)),
    ("2330 台積電", ("2330", True)),
    ("2887Z1\t台新辛特", ("2887Z1", True)),
])
def test_parse_canonical_wide_stock_id_valid_and_name_stripped(raw, expected):
    assert parse_canonical_wide_stock_id(raw, field="security_lending_balance") == expected
    assert is_valid_canonical_stock_id(expected[0]) is True


@pytest.mark.parametrize("raw", [
    "",
    "   ",
    "主動國泰動能高息",
    "2330 2317",
    "1234567",
    "2026-12-11",
    "2330.0",
    "BAD_ID",
    "上市融資交易張數",  # market-total key MUST be rejected on security_lending_*
])
def test_parse_canonical_wide_stock_id_rejects_invalid_on_sbl(raw):
    with pytest.raises(CanonicalStockIdError):
        parse_canonical_wide_stock_id(
            raw,
            field="security_lending_balance",
            allow_margin_total_market_keys=True,
        )


def test_margin_balance_total_allows_exact_6_market_keys_only():
    for key in (
        "上市融券交易張數",
        "上市融資交易張數",
        "上市融資交易金額",
        "上櫃融券交易張數",
        "上櫃融資交易張數",
        "上櫃融資交易金額",
    ):
        assert parse_canonical_wide_stock_id(
            key,
            field="margin_balance_total_balance",
            allow_margin_total_market_keys=True,
        ) == (key, False)
    with pytest.raises(CanonicalStockIdError):
        parse_canonical_wide_stock_id(
            "未知市場總計",
            field="margin_balance_total_balance",
            allow_margin_total_market_keys=True,
        )


def test_build_chip_rows_1211_sbl_name_pollution_merges_into_clean_stock_id(tmp_path: Path):
    """Exact 2026-12-11 incident replay: SBL columns carry '{code} {name}' while foreign_net has '{code}'."""
    chip_dir = tmp_path / "raw" / "chip_diversity"
    chip_dir.mkdir(parents=True)

    pl.DataFrame({
        "date": ["2026-12-11"],
        "00400A": [1000.0],
        "2330": [5000.0],
    }).write_parquet(chip_dir / "foreign_net.parquet")

    pl.DataFrame({
        "date": ["2026-12-11"],
        "00400A 主動國泰動能高息": [12000.0],
        "2330 台積電": [95000.0],
    }).write_parquet(chip_dir / "security_lending_balance.parquet")

    pl.DataFrame({
        "date": ["2026-12-11"],
        "00400A 主動國泰動能高息": [3000.0],
        "2330 台積電": [15000.0],
    }).write_parquet(chip_dir / "security_lending_sell_balance.parquet")

    # Include daily margin_balance_total market-key row to verify zero regression on prod daily ingest.
    pl.DataFrame({
        "date": ["2026-12-11"],
        "上市融資交易張數": [7000000.0],
    }).write_parquet(chip_dir / "margin_balance_total_balance.parquet")

    rows = build_chip_rows(
        tmp_path,
        run_id="run-1211-test",
        generated_at="2026-12-11T14:00:00Z",
        start_date="2026-12-11",
        end_date="2026-12-11",
    )
    by_id = {r["stock_id"]: r for r in rows}
    assert set(by_id) == {"00400A", "2330", "上市融資交易張數"}
    assert by_id["00400A"]["foreign_net"] == 1000.0
    assert by_id["00400A"]["security_lending_balance"] == 12000.0
    assert by_id["00400A"]["security_lending_sell_balance"] == 3000.0
    assert by_id["2330"]["foreign_net"] == 5000.0
    assert by_id["2330"]["security_lending_balance"] == 95000.0
    assert by_id["2330"]["security_lending_sell_balance"] == 15000.0
    assert by_id["上市融資交易張數"]["margin_balance_total_balance"] == 7000000.0


def test_build_chip_rows_fails_closed_and_alerts_on_invalid_sbl_stock_id(tmp_path: Path, monkeypatch):
    chip_dir = tmp_path / "raw" / "chip_diversity"
    chip_dir.mkdir(parents=True)
    pl.DataFrame({
        "date": ["2026-12-11"],
        "主動國泰動能高息": [12000.0],
    }).write_parquet(chip_dir / "security_lending_balance.parquet")

    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: alerts.append((ctx, err)) or True)

    with pytest.raises(CanonicalStockIdError, match="finlab_canonical_invalid_stock_id"):
        build_chip_rows(
            tmp_path,
            run_id="run-bad-sbl",
            generated_at="2026-12-11T14:00:00Z",
            start_date="2026-12-11",
            end_date="2026-12-11",
        )
    assert len(alerts) == 1
    assert alerts[0][0] == "finlab_canonical_invalid_stock_id"
    assert "security_lending_balance" in alerts[0][1]


def test_build_chip_rows_fails_closed_on_conflicting_duplicate_stock_id(tmp_path: Path, monkeypatch):
    chip_dir = tmp_path / "raw" / "chip_diversity"
    chip_dir.mkdir(parents=True)
    pl.DataFrame({
        "date": ["2026-12-11"],
        "00400A": [12000.0],
        "00400A 主動國泰動能高息": [99999.0],
    }).write_parquet(chip_dir / "security_lending_balance.parquet")

    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: alerts.append((ctx, err)) or True)

    with pytest.raises(CanonicalStockIdError, match="finlab_canonical_duplicate_stock_id_conflict"):
        build_chip_rows(
            tmp_path,
            run_id="run-dup-conflict",
            generated_at="2026-12-11T14:00:00Z",
            start_date="2026-12-11",
            end_date="2026-12-11",
        )
    assert len(alerts) == 1 and alerts[0][0] == "finlab_canonical_duplicate_stock_id_conflict"


def test_build_d1_upsert_statements_blocks_polluted_chip_stock_id_and_alerts(monkeypatch):
    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: alerts.append((ctx, err)) or True)

    outputs = FinLabCanonicalOutputs(
        run_id="r1",
        generated_at="2026-12-11T14:00:00Z",
        artifact_root="/tmp/none",
        canonical_market_daily=[],
        canonical_chip_daily=[{
            "stock_id": "00400A 主動國泰動能高息",
            "date": "2026-12-11",
            "market_segment": "LISTED_OTC",
            "security_lending_balance": 12000.0,
            "source": "finlab.institutional_investors_trading_summary",
            "lineage_json": "{}",
            "as_of_date": "2026-12-11",
        }],
        canonical_institutional_amount_daily=[],
        canonical_market_index_daily=[],
        canonical_futures_daily=[],
        canonical_market_summary_daily=[],
        canonical_regime_context_daily=[],
        canonical_revenue_monthly=[],
        canonical_fundamental_features=[],
        canonical_broker_flow_daily=[],
        canonical_broker_rank_daily=[],
        finlab_taxonomy_tags=[],
        data_source_inventory=[],
        source_quality_metrics=[],
        manifest={},
    )
    with pytest.raises(CanonicalStockIdError, match="finlab_canonical_invalid_stock_id"):
        build_d1_upsert_statements(outputs)
    assert len(alerts) == 1


def test_backfill_normalize_wide_stock_id_columns_strips_coalesces_and_fails_closed(monkeypatch):
    tool = _load_backfill_tool()
    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: alerts.append((ctx, err)) or True)

    # 1) Strip '{code} {name}' and coalesce non-conflicting duplicate dates cleanly
    df = pd.DataFrame(
        {
            "00400A": [100.0, None],
            "00400A 主動國泰動能高息": [None, 250.0],
            "2330 台積電": [500.0, 600.0],
        },
        index=pd.to_datetime(["2026-12-10", "2026-12-11"]),
    )
    cleaned, stripped = tool.normalize_wide_stock_id_columns(df, lane="chip_diversity", field="security_lending_balance")
    assert sorted(cleaned.columns.tolist()) == ["00400A", "2330"]
    assert cleaned.loc[pd.Timestamp("2026-12-10"), "00400A"] == 100.0
    assert cleaned.loc[pd.Timestamp("2026-12-11"), "00400A"] == 250.0
    assert cleaned.loc[pd.Timestamp("2026-12-11"), "2330"] == 600.0
    assert stripped == ["00400A 主動國泰動能高息", "2330 台積電"]
    assert alerts == []

    # 2) Conflicting duplicate fails closed + alerts
    conflict_df = pd.DataFrame(
        {"00400A": [100.0], "00400A 主動國泰動能高息": [200.0]},
        index=pd.to_datetime(["2026-12-11"]),
    )
    with pytest.raises(CanonicalStockIdError, match="finlab_canonical_duplicate_stock_id_conflict"):
        tool.normalize_wide_stock_id_columns(conflict_df, lane="chip_diversity", field="security_lending_balance")
    assert len(alerts) == 1

    # 3) Unparseable invalid stock_id fails closed + alerts
    bad_df = pd.DataFrame(
        {"主動國泰動能高息": [100.0]},
        index=pd.to_datetime(["2026-12-11"]),
    )
    with pytest.raises(CanonicalStockIdError, match="finlab_canonical_invalid_stock_id"):
        tool.normalize_wide_stock_id_columns(bad_df, lane="chip_diversity", field="security_lending_balance")
    assert len(alerts) == 2

    # 4) Blocked lane via source_key_blockers prevents canonical_chip_daily materialization
    blocked = tool.canonical_datasets_for_source_key_blockers([{
        "lane": "chip_diversity",
        "field": "security_lending_balance",
        "reason": "invalid_stock_id_format",
    }])
    assert "canonical_chip_daily" in blocked
