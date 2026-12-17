"""Board #746: SBL stock_id name-pollution root-cause fix, column-level isolation + alert, and duplicate fail-closed tests."""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
import importlib.util
import json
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
    # CR r1 mandatory #1: name starting with digits (real 12/11 header)
    ("6741 91APP*-KY", ("6741", True)),
    ("8454 85度C-KY", ("8454", True)),
])
def test_parse_canonical_wide_stock_id_valid_and_name_stripped(raw, expected):
    assert parse_canonical_wide_stock_id(raw, field="security_lending_sell_balance") == expected
    assert is_valid_canonical_stock_id(expected[0]) is True


@pytest.mark.parametrize("raw", [
    "",
    "   ",
    "nan",
    "主動國泰動能高息",
    "2330 2317",
    "2330 123.45",
    "1234567",
    "2026-12-11",
    "2330.0",
    "BAD_ID",
    "上市融資交易張數",  # market-total key MUST be rejected on security_lending_sell_*
])
def test_parse_canonical_wide_stock_id_rejects_invalid_on_sbl(raw):
    with pytest.raises(CanonicalStockIdError):
        parse_canonical_wide_stock_id(
            raw,
            field="security_lending_sell_balance",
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


def test_build_chip_rows_1211_real_header_shape_and_1012_nan_column_isolate_without_blocking(tmp_path: Path, monkeypatch):
    """Real 12/11 header shape (incl. '6741 91APP*-KY' + clean/named coexist) & 10/12 'nan' column."""
    chip_dir = tmp_path / "raw" / "chip_diversity"
    chip_dir.mkdir(parents=True)

    pl.DataFrame({
        "date": ["2026-12-11"],
        "00400A": [1000.0],
        "2330": [5000.0],
        "6741": [800.0],
    }).write_parquet(chip_dir / "foreign_net.parquet")

    # 12/11 security_lending_sell_balance: clean + '{code} {name}' (incl. 6741 91APP*-KY) + 10/12-style 'nan'
    pl.DataFrame({
        "date": ["2026-12-11"],
        "00400A 主動國泰動能高息": [3000.0],
        "2330 台積電": [15000.0],
        "6741 91APP*-KY": [4200.0],
        "nan": [16_000_000_000.0],
    }).write_parquet(chip_dir / "security_lending_sell_balance.parquet")

    pl.DataFrame({
        "date": ["2026-12-11"],
        "上市融資交易張數": [7000000.0],
    }).write_parquet(chip_dir / "margin_balance_total_balance.parquet")

    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: alerts.append((ctx, err)) or True)

    rows = build_chip_rows(
        tmp_path,
        run_id="run-1211-test",
        generated_at="2026-12-11T14:00:00Z",
        start_date="2026-12-11",
        end_date="2026-12-11",
    )
    by_id = {r["stock_id"]: r for r in rows}
    assert set(by_id) == {"00400A", "2330", "6741", "上市融資交易張數"}
    assert "nan" not in by_id
    assert by_id["6741"]["foreign_net"] == 800.0
    assert by_id["6741"]["security_lending_sell_balance"] == 4200.0
    assert by_id["00400A"]["security_lending_sell_balance"] == 3000.0
    assert by_id["2330"]["security_lending_sell_balance"] == 15000.0
    assert by_id["上市融資交易張數"]["margin_balance_total_balance"] == 7000000.0
    # Isolated 'nan' MUST emit alert without raising/blocking
    assert len(alerts) == 1
    assert alerts[0][0] == "finlab_canonical_invalid_stock_id_isolated"
    assert "nan" in alerts[0][1]


def test_build_chip_rows_fails_closed_on_conflicting_duplicate_stock_id(tmp_path: Path, monkeypatch):
    """Per Wei 12/17 AQ: same stock_id conflicting values stay fail-closed."""
    chip_dir = tmp_path / "raw" / "chip_diversity"
    chip_dir.mkdir(parents=True)
    pl.DataFrame({
        "date": ["2026-12-11"],
        "00400A": [12000.0],
        "00400A 主動國泰動能高息": [99999.0],
    }).write_parquet(chip_dir / "security_lending_sell_balance.parquet")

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
            "security_lending_sell_balance": 12000.0,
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


def test_backfill_materialize_specs_real_wiring_normalizes_isolates_and_blocks_conflict(tmp_path: Path, monkeypatch):
    """CR r1 mandatory #2 + Wei AQ: real materialize_specs wiring test (kills M-a and M-b)."""
    tool = _load_backfill_tool()
    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: alerts.append((ctx, err)) or True)
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda login: None)
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: {})
    monkeypatch.setattr(tool.time, "sleep", lambda seconds: None)

    # Case A: 12/11 named headers (incl. 6741 91APP*-KY) + 10/12 'nan' column -> MUST NOT block lane!
    frame_ok = pd.DataFrame(
        {
            "00400A 主動國泰動能高息": [250.0],
            "6741 91APP*-KY": [4200.0],
            "2330": [500.0],
            "nan": [16_000_000_000.0],
        },
        index=pd.to_datetime(["2026-12-11"]),
    )

    class SourceOk:
        def get(self, key: str):
            return frame_ok.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceOk(), login=lambda *a, **kw: None))
    run_ok = tmp_path / "run-ok"
    _, _, reports_ok, blockers_ok = tool.materialize_specs(
        years=3,
        run_dir=run_ok,
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"security_lending_sell_balance"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    assert blockers_ok == [], "12/11 headers and 10/12 'nan' column must NOT block chip_diversity lane"
    written = pl.read_parquet(run_ok / "raw" / "chip_diversity" / "security_lending_sell_balance.parquet")
    written_cols = {c for c in written.columns if c != "date"}
    assert written_cols == {"00400A", "2330", "6741"}
    rep = [r for r in reports_ok if r["field"] == "security_lending_sell_balance"][0]
    meta = json.loads(rep["metadata_json"]) if isinstance(rep.get("metadata_json"), str) else (rep.get("metadata") or {})
    assert meta["normalized_stock_id_headers"]["count"] == 2
    assert "6741 91APP*-KY" in meta["normalized_stock_id_headers"]["samples"]
    assert meta["isolated_invalid_stock_id_headers"]["count"] == 1
    assert meta["isolated_invalid_stock_id_headers"]["samples"] == ["nan"]
    assert any(a[0] == "finlab_canonical_invalid_stock_id_isolated" for a in alerts)

    # Case B: duplicate conflicting values on same stock_id -> STILL fail-closed & populates source_key_blockers!
    frame_conflict = pd.DataFrame(
        {
            "6741": [100.0],
            "6741 91APP*-KY": [999.0],
        },
        index=pd.to_datetime(["2026-12-11"]),
    )

    class SourceConflict:
        def get(self, key: str):
            return frame_conflict.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceConflict(), login=lambda *a, **kw: None))
    run_bad = tmp_path / "run-conflict"
    _, _, reports_bad, blockers_bad = tool.materialize_specs(
        years=3,
        run_dir=run_bad,
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"security_lending_sell_balance"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    assert len(blockers_bad) == 1
    assert blockers_bad[0]["reason"] == "invalid_stock_id_format"
    assert blockers_bad[0]["field"] == "security_lending_sell_balance"
    assert "canonical_chip_daily" in tool.canonical_datasets_for_source_key_blockers(blockers_bad)
    assert any(r["status"] == "invalid_stock_id_format" for r in reports_bad)


def test_write_chip_pit_window_normalizes_headers_and_fails_soft_on_conflict(tmp_path: Path, monkeypatch):
    """CR r1 mandatory #3: chip PIT path normalizes '{code} {name}', isolates 'nan', and stays soft on error."""
    tool = _load_backfill_tool()
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: True)

    frames = {
        "security_lending_sell_balance": pd.DataFrame(
            {
                "6741 91APP*-KY": [1200.0],
                "00400A 主動國泰動能高息": [300.0],
                "nan": [16_000_000_000.0],
            },
            index=pd.to_datetime(["2026-12-11"]),
        )
    }
    errors: list[dict] = []
    tool.write_chip_pit_window_soft(
        frames,
        lane="chip_diversity",
        fields=("security_lending_sell_balance",),
        run_dir=tmp_path / "pit-ok",
        end_date="2026-12-11",
        errors=errors,
    )
    assert errors == []
    pit_df = pl.read_parquet(tmp_path / "pit-ok" / "raw" / "chip_pit_window" / "security_lending_sell_balance.parquet")
    assert {c for c in pit_df.columns if c not in ("date", "__index_level_0__")} == {"00400A", "6741"}

    # Conflict in PIT window must fail soft (chip_pit_window_failed), never raise!
    conflict_frames = {
        "security_lending_sell_balance": pd.DataFrame(
            {"6741": [100.0], "6741 91APP*-KY": [999.0]},
            index=pd.to_datetime(["2026-12-11"]),
        )
    }
    conflict_errors: list[dict] = []
    tool.write_chip_pit_window_soft(
        conflict_frames,
        lane="chip_diversity",
        fields=("security_lending_sell_balance",),
        run_dir=tmp_path / "pit-conflict",
        end_date="2026-12-11",
        errors=conflict_errors,
    )
    assert len(conflict_errors) == 1
    assert conflict_errors[0]["step"] == "write_window"
