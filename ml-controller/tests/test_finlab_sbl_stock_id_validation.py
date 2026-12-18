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
    # CR r2 S3: full-width space (U+3000) and NBSP (U+00A0)
    ("2330\u3000台積電", ("2330", True)),
    ("6741\u00a091APP*-KY", ("6741", True)),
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
    # Include 19 valid non-empty columns + 1 'nan' = 1/20 = 5.0% (within Wei AQ 5% isolation threshold)
    sbl_cols: dict[str, list[float | str]] = {
        "date": ["2026-12-11"],
        "00400A 主動國泰動能高息": [3000.0],
        "2330 台積電": [15000.0],
        "6741 91APP*-KY": [4200.0],
        "nan": [16_000_000_000.0],
    }
    for code in range(1101, 1117):
        sbl_cols[str(code)] = [100.0]
    pl.DataFrame(sbl_cols).write_parquet(chip_dir / "security_lending_sell_balance.parquet")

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
    expected_ids = {"00400A", "2330", "6741", "上市融資交易張數"} | {str(c) for c in range(1101, 1117)}
    assert set(by_id) == expected_ids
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

    # Case A: 12/11 named headers (incl. 6741 91APP*-KY) + 10/12 'nan' column (1/20 = 5.0% <= 5%) -> MUST NOT block lane!
    frame_ok_data: dict[str, list[float]] = {
        "00400A 主動國泰動能高息": [250.0],
        "6741 91APP*-KY": [4200.0],
        "2330": [500.0],
        "nan": [16_000_000_000.0],
    }
    for code in range(1101, 1117):
        frame_ok_data[str(code)] = [100.0]
    frame_ok = pd.DataFrame(frame_ok_data, index=pd.to_datetime(["2026-12-11"]))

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
    assert blockers_ok == [], "12/11 headers and 10/12 'nan' column (<=5%) must NOT block chip_diversity lane"
    written = pl.read_parquet(run_ok / "raw" / "chip_diversity" / "security_lending_sell_balance.parquet")
    written_cols = {c for c in written.columns if c != "date"}
    assert written_cols == ({"00400A", "2330", "6741"} | {str(c) for c in range(1101, 1117)})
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

    pit_data: dict[str, list[float]] = {
        "6741 91APP*-KY": [1200.0],
        "00400A 主動國泰動能高息": [300.0],
        "nan": [16_000_000_000.0],
    }
    for code in range(1101, 1118):
        pit_data[str(code)] = [100.0]
    frames = {
        "security_lending_sell_balance": pd.DataFrame(
            pit_data,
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
    assert {c for c in pit_df.columns if c not in ("date", "__index_level_0__")} == (
        {"00400A", "6741"} | {str(c) for c in range(1101, 1118)}
    )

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


def test_wei_aq_5pct_isolation_ratio_gate_exact_exceed_and_all_invalid(tmp_path: Path, monkeypatch):
    """Wei 2026-12-17 AQ: exact 5% isolates without blocking; 5%+1 col and 100% invalid fail-closed & block lane."""
    from services.finlab_canonical_materializer import stock_id_max_isolated_ratio

    tool = _load_backfill_tool()
    monkeypatch.delenv("FINLAB_STOCK_ID_MAX_ISOLATED_RATIO", raising=False)
    assert stock_id_max_isolated_ratio() == pytest.approx(0.05)

    alerts: list[tuple[str, str]] = []
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: alerts.append((ctx, err)) or True)

    # 1. Exact 5.0% (5 invalid / 100 non-empty cols) -> isolates, does NOT raise
    exact_data = {f"{1100 + i}": [10.0] for i in range(95)}
    for j in range(5):
        exact_data[f"BAD_{j}"] = [1.0]
    df_exact = pd.DataFrame(exact_data, index=pd.to_datetime(["2026-12-17"]))
    out_exact, _, iso_exact = tool.normalize_wide_stock_id_columns(
        df_exact, lane="chip_diversity", field="security_lending_sell"
    )
    assert len(iso_exact) == 5
    assert out_exact.shape[1] == 95

    # Also verify materializer _wide_field_to_long allows exact 5.0%
    chip_exact = tmp_path / "exact" / "raw" / "chip_diversity"
    chip_exact.mkdir(parents=True)
    pl.DataFrame({"date": ["2026-12-17"], **exact_data}).write_parquet(chip_exact / "security_lending_sell.parquet")
    rows_exact = build_chip_rows(
        tmp_path / "exact",
        run_id="r-exact",
        generated_at="2026-12-17T14:00:00Z",
        start_date="2026-12-17",
        end_date="2026-12-17",
    )
    assert len(rows_exact) == 95

    # 2. 5% + 1 column (6 invalid / 100 non-empty cols = 6.0% > 5.0%) -> MUST fail-closed (both backfill & materializer)
    exceed_data = {f"{1100 + i}": [10.0] for i in range(94)}
    for j in range(6):
        exceed_data[f"BAD_{j}"] = [1.0]
    df_exceed = pd.DataFrame(exceed_data, index=pd.to_datetime(["2026-12-17"]))
    with pytest.raises(CanonicalStockIdError, match="finlab_canonical_invalid_stock_id_ratio_exceeded") as exc_info:
        tool.normalize_wide_stock_id_columns(df_exceed, lane="chip_diversity", field="security_lending_sell")
    assert exc_info.value.reason == "invalid_stock_id_isolation_ratio_exceeded"
    assert exc_info.value.invalid_count == 6
    assert exc_info.value.non_empty_col_count == 100

    chip_exceed = tmp_path / "exceed" / "raw" / "chip_diversity"
    chip_exceed.mkdir(parents=True)
    pl.DataFrame({"date": ["2026-12-17"], **exceed_data}).write_parquet(chip_exceed / "security_lending_sell.parquet")
    with pytest.raises(CanonicalStockIdError, match="finlab_canonical_invalid_stock_id_ratio_exceeded"):
        build_chip_rows(
            tmp_path / "exceed",
            run_id="r-exceed",
            generated_at="2026-12-17T14:00:00Z",
            start_date="2026-12-17",
            end_date="2026-12-17",
        )

    # 3. 100% columns invalid -> MUST fail-closed and block lane in real materialize_specs!
    all_bad_df = pd.DataFrame(
        {"BAD_A": [1.0], "BAD_B": [2.0], "BAD_C": [3.0]},
        index=pd.to_datetime(["2026-12-17"]),
    )
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda login: None)
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: {})
    monkeypatch.setattr(tool.time, "sleep", lambda seconds: None)
    monkeypatch.setitem(
        sys.modules,
        "finlab",
        SimpleNamespace(data=SimpleNamespace(get=lambda key: all_bad_df.copy()), login=lambda *a, **kw: None),
    )
    _, _, rep_all_bad, blk_all_bad = tool.materialize_specs(
        years=3,
        run_dir=tmp_path / "all-bad",
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"security_lending_sell"}},
        source_start_date="2026-12-17",
        source_end_date="2026-12-17",
        count_stockvision=False,
    )
    assert len(blk_all_bad) == 1
    assert blk_all_bad[0]["reason"] == "invalid_stock_id_isolation_ratio_exceeded"
    assert blk_all_bad[0]["isolated_ratio"] == pytest.approx(1.0)
    assert "canonical_chip_daily" in tool.canonical_datasets_for_source_key_blockers(blk_all_bad)

    # 4. Env/KV threshold override (0.10 allows 6/100 = 6%)
    monkeypatch.setenv("FINLAB_STOCK_ID_MAX_ISOLATED_RATIO", "0.10")
    out_override, _, iso_override = tool.normalize_wide_stock_id_columns(
        df_exceed, lane="chip_diversity", field="security_lending_sell"
    )
    assert len(iso_override) == 6 and out_override.shape[1] == 94


def test_s1_combine_first_preserves_multi_date_values_across_clean_and_named_columns(monkeypatch):
    """CR r2 S1 (kills M-d): clean col has 12/10 value, named col has 12/11 value -> BOTH dates preserved."""
    tool = _load_backfill_tool()
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: True)
    df = pd.DataFrame(
        {
            "6741": [100.0, float("nan")],
            "6741 91APP*-KY": [float("nan"), 250.0],
        },
        index=pd.to_datetime(["2026-12-10", "2026-12-11"]),
    )
    out, stripped, isolated = tool.normalize_wide_stock_id_columns(
        df, lane="chip_diversity", field="security_lending_sell_balance"
    )
    assert isolated == []
    assert stripped == ["6741 91APP*-KY"]
    assert list(out.columns) == ["6741"]
    assert out.loc[pd.Timestamp("2026-12-10"), "6741"] == pytest.approx(100.0)
    assert out.loc[pd.Timestamp("2026-12-11"), "6741"] == pytest.approx(250.0)


def test_s2_vintage_writers_normalize_stock_id_headers(tmp_path: Path, monkeypatch):
    """CR r2 S2: write_institutional_vintage and write_training_auxiliary_vintage normalize headers before write."""
    tool = _load_backfill_tool()
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: True)

    inst_df = pd.DataFrame(
        {"6741 91APP*-KY": [500.0], "2330": [1000.0]},
        index=pd.to_datetime(["2026-12-11"]),
    )
    frames = {
        "foreign_net": inst_df.copy(),
        "trust_net": inst_df.copy(),
        "dealer_self_net": inst_df.copy(),
        "dealer_hedge_net": inst_df.copy(),
        "margin_balance": inst_df.copy(),
        "short_balance": inst_df.copy(),
    }
    tool.write_institutional_vintage(frames, run_dir=tmp_path / "inst", years=1, end_date="2026-12-11")
    written_inst = pl.read_parquet(tmp_path / "inst" / "raw" / "chip_diversity_full_vintage" / "foreign_net.parquet")
    assert {c for c in written_inst.columns if c not in ("date", "__index_level_0__")} == {"2330", "6741"}

    tool.write_training_auxiliary_vintage(
        frames,
        lane="chip_diversity",
        run_dir=tmp_path / "aux",
        years=1,
        end_date="2026-12-11",
        requested_fields={"margin_balance", "short_balance"},
    )
    written_aux = pl.read_parquet(tmp_path / "aux" / "raw" / "training_auxiliary_full_vintage" / "margin_balance.parquet")
    assert {c for c in written_aux.columns if c not in ("date", "__index_level_0__")} == {"2330", "6741"}


def test_f1_materialize_specs_over_5pct_feeds_collect_stock_id_validation_alerts_blocked(tmp_path: Path, monkeypatch):
    """CR r3 F1(a): real materialize_specs (>5% invalid) -> collect_stock_id_validation_alerts emits blocked=True (kills R11)."""
    tool = _load_backfill_tool()
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: True)
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda login: None)
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: {})
    monkeypatch.setattr(tool.time, "sleep", lambda seconds: None)

    # 19 valid + 2 invalid = 2/21 = 9.52% > 5% -> fail-closed blocker
    data: dict[str, list[float]] = {str(code): [10.0] for code in range(1101, 1120)}
    data["nan"] = [1.0]
    data["BAD_HDR"] = [2.0]
    frame = pd.DataFrame(data, index=pd.to_datetime(["2026-12-11"]))

    class SourceOver5:
        def get(self, key: str):
            return frame.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceOver5(), login=lambda *a, **kw: None))
    _, _, reports, blockers = tool.materialize_specs(
        years=3,
        run_dir=tmp_path / "run-over5",
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"security_lending_sell_balance"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    alerts = tool.collect_stock_id_validation_alerts(reports, blockers)
    assert len(alerts) == 1
    assert alerts[0]["lane"] == "chip_diversity"
    assert alerts[0]["field"] == "security_lending_sell_balance"
    assert alerts[0]["blocked"] is True
    assert alerts[0]["reason"] == "invalid_stock_id_isolation_ratio_exceeded"
    assert alerts[0]["isolated_count"] == 2
    assert alerts[0]["non_empty_col_count"] == 21


def test_f3_vintage_writers_convert_over_5pct_and_conflict_to_lane_blockers_without_aborting_run(tmp_path: Path, monkeypatch):
    """CR r3 F3: >5% invalid or duplicate conflict in institutional/margin vintage writers becomes lane blocker instead of crashing run."""
    tool = _load_backfill_tool()
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: True)
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda login: None)
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: {})
    monkeypatch.setattr(tool.time, "sleep", lambda seconds: None)

    valid_19 = {str(code): [100.0] for code in range(1101, 1120)}
    clean_frame = pd.DataFrame(valid_19, index=pd.to_datetime(["2026-12-11"]))
    over5_frame = pd.DataFrame({**valid_19, "BAD_1": [1.0], "BAD_2": [2.0]}, index=pd.to_datetime(["2026-12-11"]))
    conflict_frame = pd.DataFrame(
        {**valid_19, "2330": [100.0], "2330 台積電": [999.0]},
        index=pd.to_datetime(["2026-12-11"]),
    )

    # Case 1: institutional vintage (foreign_net >5% invalid) -> materialize_specs returns cleanly, records lane blocker, no vintage manifest
    class SourceInstOver5:
        def get(self, key: str):
            return over5_frame.copy() if "外陸資買賣超股數" in key else clean_frame.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceInstOver5(), login=lambda *a, **kw: None))
    run_inst = tmp_path / "run-inst-over5"
    _, _, rep_inst, blk_inst = tool.materialize_specs(
        years=1,
        run_dir=run_inst,
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    assert any(b["field"] == "foreign_net" and b["reason"] == "invalid_stock_id_isolation_ratio_exceeded" for b in blk_inst)
    alerts_inst = tool.collect_stock_id_validation_alerts(rep_inst, blk_inst)
    assert any(a["field"] == "foreign_net" and a["blocked"] is True and a["reason"] == "invalid_stock_id_isolation_ratio_exceeded" for a in alerts_inst)
    assert not (run_inst / "raw" / "chip_diversity_full_vintage" / "manifest.json").exists()

    # Case 2: training auxiliary vintage (margin_balance >5% invalid) -> returns cleanly, records lane blocker, no aux manifest
    class SourceMarginOver5:
        def get(self, key: str):
            return over5_frame.copy() if "融資今日餘額" in key else clean_frame.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceMarginOver5(), login=lambda *a, **kw: None))
    run_aux = tmp_path / "run-margin-over5"
    _, _, rep_aux, blk_aux = tool.materialize_specs(
        years=1,
        run_dir=run_aux,
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"margin_balance", "short_balance"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    assert any(b["field"] == "margin_balance" and b["reason"] == "invalid_stock_id_isolation_ratio_exceeded" for b in blk_aux)
    alerts_aux = tool.collect_stock_id_validation_alerts(rep_aux, blk_aux)
    assert any(a["field"] == "margin_balance" and a["blocked"] is True and a["reason"] == "invalid_stock_id_isolation_ratio_exceeded" for a in alerts_aux)
    assert not (run_aux / "raw" / "training_auxiliary_full_vintage" / "manifest.json").exists()

    # Case 3: duplicate conflicting values in foreign_net -> returns cleanly, records invalid_stock_id_format blocker
    class SourceInstConflict:
        def get(self, key: str):
            return conflict_frame.copy() if "外陸資買賣超股數" in key else clean_frame.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceInstConflict(), login=lambda *a, **kw: None))
    run_conf = tmp_path / "run-inst-conflict"
    _, _, rep_conf, blk_conf = tool.materialize_specs(
        years=1,
        run_dir=run_conf,
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    assert any(b["field"] == "foreign_net" and b["reason"] == "invalid_stock_id_format" for b in blk_conf)
    alerts_conf = tool.collect_stock_id_validation_alerts(rep_conf, blk_conf)
    assert any(a["field"] == "foreign_net" and a["blocked"] is True for a in alerts_conf)
    assert not (run_conf / "raw" / "chip_diversity_full_vintage" / "manifest.json").exists()


def test_f4_vintage_only_historical_over_5pct_records_blocker_and_writes_no_vintage_files(tmp_path: Path, monkeypatch):
    """CR r4 F4 + S5 (kills R19, R21, R22): main loop window (2026-12-11) is clean while historical vintage
    window (2026-06-01) has >5% junk columns. Vintage except branches MUST record lane blockers and leave
    zero files in the vintage directory (never silently swallow)."""
    tool = _load_backfill_tool()
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: True)
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda login: None)
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: {})
    monkeypatch.setattr(tool.time, "sleep", lambda seconds: None)

    idx = pd.to_datetime(["2026-06-01", "2026-12-11"])
    clean_cols = {str(code): [100.0, 100.0] for code in range(1101, 1120)}
    clean_frame = pd.DataFrame(clean_cols, index=idx)
    # Historical-only junk columns: non-null on 2026-06-01 (2/21 = 9.52% > 5%), NaN on 2026-12-11 (0% on daily slice!)
    hist_junk_frame = pd.DataFrame(
        {**clean_cols, "BAD_HIST_1": [1.0, float("nan")], "BAD_HIST_2": [2.0, float("nan")]},
        index=idx,
    )

    # Case 1 (R19 + R22): institutional vintage-only — fail on 2nd field (trust_net) so 1st field (foreign_net)
    # would be partially written if writer didn't normalize all fields before writing!
    class SourceInstVintageOnly:
        def get(self, key: str):
            return hist_junk_frame.copy() if "投信買賣超股數" in key else clean_frame.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceInstVintageOnly(), login=lambda *a, **kw: None))
    run_inst = tmp_path / "run-inst-vintage-only"
    _, _, rep_inst, blk_inst = tool.materialize_specs(
        years=1,
        run_dir=run_inst,
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"foreign_net", "trust_net", "dealer_self_net", "dealer_hedge_net"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    # Main loop MUST NOT have seen invalid_stock_id_format on trust_net -> proves blocker came strictly from vintage except!
    assert not any(r["field"] == "trust_net" and r["status"] == "invalid_stock_id_format" for r in rep_inst)
    assert any(
        b["field"] == "trust_net"
        and b["reason"] == "invalid_stock_id_isolation_ratio_exceeded"
        and b["invalid_count"] == 2
        and b["non_empty_col_count"] == 21
        for b in blk_inst
    )
    alerts_inst = tool.collect_stock_id_validation_alerts(rep_inst, blk_inst)
    assert any(a["field"] == "trust_net" and a["blocked"] is True and a["reason"] == "invalid_stock_id_isolation_ratio_exceeded" for a in alerts_inst)
    inst_dir = run_inst / "raw" / "chip_diversity_full_vintage"
    assert not inst_dir.exists() or list(inst_dir.rglob("*")) == [], "no partial institutional vintage files may be written"

    # Case 2 (R21): training auxiliary vintage-only (daily_refresh=True + training_capture_start_date)
    class SourceAuxVintageOnly:
        def get(self, key: str):
            return hist_junk_frame.copy() if "融資今日餘額" in key else clean_frame.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceAuxVintageOnly(), login=lambda *a, **kw: None))
    run_aux = tmp_path / "run-aux-vintage-only"
    _, _, rep_aux, blk_aux = tool.materialize_specs(
        years=1,
        run_dir=run_aux,
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"margin_balance", "short_balance"}},
        source_start_date="2026-12-11",
        source_end_date="2026-12-11",
        daily_refresh=True,
        training_capture_start_date="2026-06-01",
        count_stockvision=False,
    )
    assert not any(r["field"] == "margin_balance" and r["status"] == "invalid_stock_id_format" for r in rep_aux)
    assert any(
        b["field"] == "margin_balance"
        and b["reason"] == "invalid_stock_id_isolation_ratio_exceeded"
        and b["invalid_count"] == 2
        and b["non_empty_col_count"] == 21
        for b in blk_aux
    )
    alerts_aux = tool.collect_stock_id_validation_alerts(rep_aux, blk_aux)
    assert any(a["field"] == "margin_balance" and a["blocked"] is True and a["reason"] == "invalid_stock_id_isolation_ratio_exceeded" for a in alerts_aux)
    aux_dir = run_aux / "raw" / "training_auxiliary_full_vintage"
    assert not aux_dir.exists() or list(aux_dir.rglob("*")) == [], "no partial auxiliary vintage files may be written"


def test_s1_isolated_metadata_denominator_matches_pre_normalization_active_col_count(tmp_path: Path, monkeypatch):
    """CR r3 S1: isolated metadata non_empty_col_count uses the exact pre-normalization denominator as the 5% gate."""
    tool = _load_backfill_tool()
    monkeypatch.setattr(discord_alert, "alert_error", lambda ctx, err: True)
    monkeypatch.setattr(tool, "login_finlab_sdk", lambda login: None)
    monkeypatch.setattr(tool, "d1_counts", lambda start, keys=None: {})
    monkeypatch.setattr(tool.time, "sleep", lambda seconds: None)

    # 18 distinct clean cols + 2 cols that merge into 2330 ("2330" on 12/10, "2330 台積電" on 12/11) + 1 invalid "nan"
    # Pre-normalization active_col_count = 21 (1/21 = 4.76% <= 5%), post-merge = 19 + 1 = 20.
    idx = pd.to_datetime(["2026-12-10", "2026-12-11"])
    data: dict[str, list[float]] = {str(code): [10.0, 11.0] for code in range(1101, 1119)}
    data["2330"] = [500.0, float("nan")]
    data["2330 台積電"] = [float("nan"), 600.0]
    data["nan"] = [1.0, float("nan")]
    frame = pd.DataFrame(data, index=idx)

    class SourceS1:
        def get(self, key: str):
            return frame.copy()

    monkeypatch.setitem(sys.modules, "finlab", SimpleNamespace(data=SourceS1(), login=lambda *a, **kw: None))
    _, _, reports, blockers = tool.materialize_specs(
        years=1,
        run_dir=tmp_path / "run-s1",
        lanes=["chip_diversity"],
        key_scope={"chip_diversity": {"security_lending_sell_balance"}},
        source_start_date="2026-12-10",
        source_end_date="2026-12-11",
        count_stockvision=False,
    )
    assert blockers == []
    alerts = tool.collect_stock_id_validation_alerts(reports, blockers)
    assert len(alerts) == 1
    assert alerts[0]["non_empty_col_count"] == 21
    assert alerts[0]["isolated_count"] == 1
    assert alerts[0]["blocked"] is False


def test_f1_collect_stock_id_validation_alerts_deduplicates_reports(monkeypatch):
    """CR r2 F1: collect_stock_id_validation_alerts deduplicates duplicate report rows per (lane, field)."""
    tool = _load_backfill_tool()
    reports = [
        {
            "lane": "chip_diversity",
            "field": "security_lending_sell",
            "metadata_json": json.dumps({
                "isolated_invalid_stock_id_headers": {
                    "count": 1,
                    "non_empty_col_count": 2235,
                    "samples": ["nan"],
                }
            }),
        },
        {
            "lane": "chip_diversity",
            "field": "security_lending_sell",
            "metadata_json": json.dumps({
                "isolated_invalid_stock_id_headers": {
                    "count": 1,
                    "non_empty_col_count": 2235,
                    "samples": ["nan"],
                }
            }),
        },
    ]
    alerts = tool.collect_stock_id_validation_alerts(reports, [])
    assert len(alerts) == 1
    assert alerts[0]["lane"] == "chip_diversity"
    assert alerts[0]["field"] == "security_lending_sell"
    assert alerts[0]["isolated_count"] == 1
    assert alerts[0]["non_empty_col_count"] == 2235
    assert alerts[0]["blocked"] is False
    assert alerts[0]["samples"] == ["nan"]
