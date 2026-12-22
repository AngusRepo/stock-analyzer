"""Contract tests for Card #194 MC/backtest trading:config.fees migration."""
from __future__ import annotations

import asyncio
from datetime import date, timedelta
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from services import backtest_service, monte_carlo_service, pbo_service, trading_config_loader


def _sample_orders() -> list[dict]:
    return [
        {"symbol": "2330", "side": "buy", "shares": 1000, "price": 100.0, "created_at": "2026-06-01T09:05:00Z"},
        {"symbol": "2330", "side": "sell", "shares": 1000, "price": 110.0, "created_at": "2026-06-05T13:20:00Z"},
    ]


def _sample_prices_and_signals() -> tuple[list[dict], list[dict]]:
    start = date(2026, 5, 1)
    prices = []
    for offset in range(32):
        session = (start + timedelta(days=offset)).isoformat()
        prices.append(
            {
                "symbol": "2330",
                "date": session,
                "open": 100.0 if offset == 30 else 101.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.0,
            }
        )
    signals = [
        {"date": prices[29]["date"], "signal": "BUY", "confidence": 0.8},
        {"date": prices[30]["date"], "signal": "SELL", "confidence": 0.8},
    ]
    return prices, signals


def test_no_hardcoded_fee_constants_remain_in_mc_or_backtest():
    assert not hasattr(monte_carlo_service, "TW_BUY_FEE")
    assert not hasattr(monte_carlo_service, "TW_SELL_FEE")
    assert not hasattr(backtest_service, "TW_BUY_FEE")
    assert not hasattr(backtest_service, "TW_SELL_FEE")


def test_resolve_trading_fee_rates_uses_full_commission_and_tax_without_discount():
    cfg = {
        "fees": {
            "commission": 0.001425,
            "tax": 0.003,
            "commissionDiscountFactor": 0.25,  # Must NOT be applied to MC/backtest fees
        }
    }
    buy_fee, sell_fee = monte_carlo_service.resolve_trading_fee_rates(cfg)
    assert buy_fee == pytest.approx(0.001425)
    assert sell_fee == pytest.approx(0.004425)


@pytest.mark.parametrize(
    "bad_cfg",
    [
        {},
        {"fees": None},
        {"fees": {"commission": 0.001425}},
        {"fees": {"tax": 0.003}},
        {"fees": {"commission": float("nan"), "tax": 0.003}},
        {"fees": {"commission": -0.001, "tax": 0.003}},
        {"fees": {"commission": True, "tax": 0.003}},
        {"fees": {"commission": 0.5, "tax": 0.6}},
    ],
)
def test_resolve_trading_fee_rates_fails_closed_when_fees_missing_or_invalid(bad_cfg):
    with pytest.raises(ValueError, match="trading_config_fees_(missing|invalid)"):
        monte_carlo_service.resolve_trading_fee_rates(bad_cfg)


def test_monte_carlo_fifo_pairing_reflects_config_tax_change_and_rejects_omitted_fees():
    with pytest.raises(TypeError):
        monte_carlo_service._validate_and_pair_orders(_sample_orders())  # type: ignore[call-arg]

    buy_std, sell_std = monte_carlo_service.resolve_trading_fee_rates(
        {"fees": {"commission": 0.001425, "tax": 0.003}}
    )
    buy_low, sell_low = monte_carlo_service.resolve_trading_fee_rates(
        {"fees": {"commission": 0.001425, "tax": 0.0015}}
    )

    paired_std = monte_carlo_service._validate_and_pair_orders(
        _sample_orders(), buy_fee=buy_std, sell_fee=sell_std
    )
    paired_low = monte_carlo_service._validate_and_pair_orders(
        _sample_orders(), buy_fee=buy_low, sell_fee=sell_low
    )

    r_std = paired_std.trades[0]["profit_ratio"]
    r_low = paired_low.trades[0]["profit_ratio"]
    expected_std = (110.0 * (1 - 0.004425) - 100.0 * (1 + 0.001425)) / (100.0 * (1 + 0.001425))
    expected_low = (110.0 * (1 - 0.002925) - 100.0 * (1 + 0.001425)) / (100.0 * (1 + 0.001425))
    assert r_std == pytest.approx(expected_std)
    assert r_low == pytest.approx(expected_low)
    assert r_low > r_std


def test_backtest_service_reflects_config_tax_change_and_rejects_omitted_fees():
    prices, signals = _sample_prices_and_signals()
    with pytest.raises(TypeError):
        backtest_service._run_backtest_for_stock(prices, signals)  # type: ignore[call-arg]

    buy_std, sell_std = monte_carlo_service.resolve_trading_fee_rates(
        {"fees": {"commission": 0.001425, "tax": 0.003}}
    )
    buy_low, sell_low = monte_carlo_service.resolve_trading_fee_rates(
        {"fees": {"commission": 0.001425, "tax": 0.0015}}
    )

    trades_std = backtest_service._run_backtest_for_stock(
        prices, signals, buy_fee=buy_std, sell_fee=sell_std
    )
    trades_low = backtest_service._run_backtest_for_stock(
        prices, signals, buy_fee=buy_low, sell_fee=sell_low
    )
    assert len(trades_std) == 1 and len(trades_low) == 1
    assert trades_low[0]["profit_ratio"] > trades_std[0]["profit_ratio"]

    expected_std = (100.5 * (1 - 0.004425) - 100.5 * (1 + 0.001425)) / (100.5 * (1 + 0.001425))
    expected_low = (100.5 * (1 - 0.002925) - 100.5 * (1 + 0.001425)) / (100.5 * (1 + 0.001425))
    assert trades_std[0]["profit_ratio"] == pytest.approx(expected_std)
    assert trades_low[0]["profit_ratio"] == pytest.approx(expected_low)


def test_run_full_backtest_fails_closed_when_trading_config_lacks_fees(monkeypatch):
    monkeypatch.setattr(backtest_service, "CF_API_TOKEN", "test-token")
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda **kwargs: SimpleNamespace(config={}),
    )
    with pytest.raises(ValueError, match="trading_config_fees_missing"):
        asyncio.run(backtest_service.run_full_backtest(run_date="2026-08-23"))


def test_pbo_paper_source_loads_fees_from_trading_config_and_fails_closed_when_missing(monkeypatch):
    monkeypatch.setattr(pbo_service, "CF_API_TOKEN", "test-token")

    class FakeAsyncClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

    async def fake_query(_client, _sql, _params=None, *, domain):
        return _sample_orders()

    monkeypatch.setattr(pbo_service, "httpx", SimpleNamespace(AsyncClient=FakeAsyncClient))
    monkeypatch.setattr(pbo_service, "_d1_query", fake_query)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda **kwargs: SimpleNamespace(config={}),
    )

    with pytest.raises(ValueError, match="trading_config_fees_missing"):
        asyncio.run(
            pbo_service.run_pbo_analysis(
                n_partitions=4,
                source="paper",
                expected_run_date="2026-08-23",
                persist=False,
                evidence_scope="comparison_only",
            )
        )
