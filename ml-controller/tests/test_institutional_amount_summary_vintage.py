"""Unit and contract tests for #753 official market-level foreign amount capture."""
from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[2]


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


TOOL = _load("finlab_v4_remote_backfill_card753", ROOT / "tools" / "finlab_v4_remote_backfill.py")
CHAIN = _load("r33_monthly_capture_chain_card753", ROOT / "tools" / "r33_monthly_capture_chain.py")


def _sample_all_market_frame(dates: list[str], *, include_nan_otc_idx: int | None = None) -> pd.DataFrame:
    idx = pd.to_datetime(dates)
    idx.name = "date"
    n = len(dates)
    otc_ex_dealer = [1.5e9 + i * 1e7 for i in range(n)]
    if include_nan_otc_idx is not None:
        otc_ex_dealer[include_nan_otc_idx] = np.nan
    otc_dealer = [2.5e8] * n
    otc_total = [
        np.nan if pd.isna(ex) else ex + fd
        for ex, fd in zip(otc_ex_dealer, otc_dealer)
    ]
    return pd.DataFrame(
        {
            "上市合計": [1.0e10] * n,
            "上市外資": [9.9e9 if i == 0 else np.nan for i in range(n)],  # legacy alias (2026-04-20)
            "上市外資及陸資(不含外資自營商)": [5.0e9 + i * 2e7 for i in range(n)],
            "上市外資自營商": [3.0e8] * n,
            "上市投信": [1.0e9] * n,
            "上櫃三大法人合計*": [2.0e9] * n,
            "上櫃外資及陸資(不含自營商)": otc_ex_dealer,
            "上櫃外資及陸資合計": otc_total,
            "上櫃外資自營商": otc_dealer,
            "00679B": [8.0e8] * n,  # simulated TPEx bond ETF contamination that must be excluded
        },
        index=idx,
    )


def test_write_institutional_amount_summary_vintage_seals_official_ex_dealer_columns_only(tmp_path: Path):
    dates = ["2020-05-04", "2023-03-20", "2026-12-16"]
    net = _sample_all_market_frame(dates, include_nan_otc_idx=1)
    buy = net.abs() + 1.0e10
    sell = buy - net
    run_dir = tmp_path / "finlab-v4-3y-r33full-20261216"
    run_dir.mkdir(parents=True)

    TOOL.write_institutional_amount_summary_vintage(
        {"buy_amount": buy, "sell_amount": sell, "net_amount": net},
        run_dir=run_dir,
        years=3,
        end_date="2026-12-16",
        start_date="2020-05-04",
    )

    root = run_dir / "raw" / "institutional_amount_summary_full_vintage"
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["schema_version"] == "finlab-institutional-amount-summary-single-capture-v1"
    assert manifest["capture_id"] == run_dir.name
    assert manifest["start_date"] == "2020-05-04"
    assert manifest["end_date"] == "2026-12-16"
    assert manifest["unit"] == "TWD"
    assert manifest["owner_rule"] == "market_level_foreign_must_not_be_summed_from_per_stock_shares"
    assert manifest["columns"] == ["上市外資及陸資(不含外資自營商)", "上櫃外資及陸資(不含自營商)"]
    for forbidden in ("上市外資自營商", "上櫃外資自營商", "上櫃外資及陸資合計", "上市外資"):
        assert forbidden in manifest["excluded_columns"]
        assert forbidden not in manifest["columns"]

    for field in ("buy_amount", "sell_amount", "net_amount"):
        pq = root / f"{field}.parquet"
        assert pq.exists()
        assert manifest["checksums"][field] == hashlib.sha256(pq.read_bytes()).hexdigest()
        df = pd.read_parquet(pq)
        assert list(df.columns) == ["上市外資及陸資(不含外資自營商)", "上櫃外資及陸資(不含自營商)"]
        assert "上市外資自營商" not in df.columns
        assert "上櫃外資自營商" not in df.columns
        assert "上櫃外資及陸資合計" not in df.columns
        assert "上市外資" not in df.columns
        assert "00679B" not in df.columns

    # Raw vendor NaN (such as 2023-03-20 OTC) is preserved verbatim, never fabricated as 0.
    net_out = pd.read_parquet(root / "net_amount.parquet")
    assert pd.isna(net_out.loc[pd.Timestamp("2023-03-20"), "上櫃外資及陸資(不含自營商)"])
    assert net_out.loc[pd.Timestamp("2020-05-04"), "上市外資及陸資(不含外資自營商)"] == pytest.approx(5.0e9)
    assert net_out.loc[pd.Timestamp("2020-05-04"), "上櫃外資及陸資(不含自營商)"] == pytest.approx(1.5e9)


def test_write_institutional_amount_summary_vintage_fails_closed_when_official_column_missing(tmp_path: Path):
    dates = ["2020-05-04", "2026-12-16"]
    bad = _sample_all_market_frame(dates).drop(columns=["上櫃外資及陸資(不含自營商)"])
    run_dir = tmp_path / "run-missing-col"
    run_dir.mkdir(parents=True)
    with pytest.raises(ValueError, match="institutional_amount_summary_official_foreign_columns_missing"):
        TOOL.write_institutional_amount_summary_vintage(
            {"buy_amount": bad, "sell_amount": bad, "net_amount": bad},
            run_dir=run_dir,
            years=3,
            end_date="2026-12-16",
            start_date="2020-05-04",
        )
    assert not (run_dir / "raw" / "institutional_amount_summary_full_vintage" / "manifest.json").exists()


def test_write_institutional_amount_summary_vintage_skips_partial_scoped_fetch(tmp_path: Path):
    dates = ["2026-12-16"]
    frame = _sample_all_market_frame(dates)
    run_dir = tmp_path / "run-partial"
    run_dir.mkdir(parents=True)
    TOOL.write_institutional_amount_summary_vintage(
        {"net_amount": frame},
        run_dir=run_dir,
        years=3,
        end_date="2026-12-16",
        start_date="2020-05-04",
    )
    assert not (run_dir / "raw" / "institutional_amount_summary_full_vintage").exists()


def test_materialize_specs_writes_full_vintage_with_zero_extra_finlab_calls(monkeypatch, tmp_path: Path):
    dates = ["2020-05-04", "2023-07-03", "2026-12-15", "2026-12-16"]
    net = _sample_all_market_frame(dates)
    buy = net.abs() + 1.0e10
    sell = buy - net
    by_key = {
        "institutional_investors_trading_all_market_summary:買進金額": buy,
        "institutional_investors_trading_all_market_summary:賣出金額": sell,
        "institutional_investors_trading_all_market_summary:買賣超": net,
    }
    calls: list[str] = []

    class _FakeFinlabData:
        def get(self, key: str):
            calls.append(key)
            return by_key[key].copy()

    monkeypatch.setattr(TOOL, "login_finlab_sdk", lambda login, **kw: "test")
    monkeypatch.setitem(sys.modules, "finlab", type("M", (), {"login": lambda *a, **k: None, "data": _FakeFinlabData()})())
    monkeypatch.setitem(sys.modules, "finlab.data", _FakeFinlabData())

    run_dir = tmp_path / "finlab-v4-daily-20261216-test"
    TOOL.materialize_specs(
        run_dir=run_dir,
        years=3,
        count_stockvision=False,
        lanes=["institutional_amount_summary"],
        source_start_date="2026-12-16",
        source_end_date="2026-12-16",
        training_capture_start_date="2020-05-04",
        daily_refresh=True,
    )
    # Exactly 3 FinLab calls (buy, sell, net) — zero extra API calls for the full vintage!
    assert len(calls) == 3
    daily_tail = pd.read_parquet(run_dir / "raw" / "institutional_amount_summary" / "net_amount.parquet")
    full_vintage = pd.read_parquet(run_dir / "raw" / "institutional_amount_summary_full_vintage" / "net_amount.parquet")
    assert len(daily_tail) == 1
    assert len(full_vintage) == 4
    assert str(full_vintage.index.min())[:10] == "2020-05-04"
    assert str(full_vintage.index.max())[:10] == "2026-12-16"
    assert list(full_vintage.columns) == ["上市外資及陸資(不含外資自營商)", "上櫃外資及陸資(不含自營商)"]


def test_cross_module_registration_and_market_risk_comment_contract():
    from services import capture_inventory, pit_certification

    assert "institutional_amount_summary" in CHAIN.CAPTURE_LANES
    assert "institutional_amount_summary" in pit_certification.LANES
    assert pit_certification.LANE_MANIFESTS["institutional_amount_summary"] == (
        "/institutional_amount_summary_full_vintage/manifest.json"
    )
    assert capture_inventory.INSTITUTIONAL_AMOUNT_SUMMARY_SCHEMA == TOOL.INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_SCHEMA
    assert capture_inventory.INSTITUTIONAL_AMOUNT_SUMMARY_FIELDS == TOOL.INSTITUTIONAL_AMOUNT_SUMMARY_VINTAGE_FIELDS
    assert capture_inventory.OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS == TOOL.OFFICIAL_MARKET_FOREIGN_AMOUNT_COLUMNS

    market_risk_ts = (ROOT / "worker" / "src" / "lib" / "marketRisk.ts").read_text(encoding="utf-8")
    assert "D1 chip_data SUM" not in market_risk_ts
    assert "canonical_institutional_amount_daily" in market_risk_ts
