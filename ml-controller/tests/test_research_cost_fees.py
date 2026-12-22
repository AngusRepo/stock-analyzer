"""Contract tests for Card #194 MC/backtest trading:config.fees migration."""
from __future__ import annotations

import ast
import asyncio
from datetime import date, timedelta
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import optuna_job_main
from routers import backtest as backtest_router
from services import (
    backtest_service,
    monte_carlo_service,
    pbo_service,
    trading_config_loader,
    trading_fee_rates,
    weekly_evidence_service,
)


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


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                modules.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
            for alias in node.names:
                modules.add(f"{node.module}.{alias.name}")
    return modules


def test_no_hardcoded_fee_constants_remain_in_mc_or_backtest():
    assert not hasattr(monte_carlo_service, "TW_BUY_FEE")
    assert not hasattr(monte_carlo_service, "TW_SELL_FEE")
    assert not hasattr(backtest_service, "TW_BUY_FEE")
    assert not hasattr(backtest_service, "TW_SELL_FEE")


def test_mc_and_pbo_services_do_not_import_trading_config_loader_or_fee_resolver():
    services_dir = Path(__file__).resolve().parent.parent / "services"
    for filename in ("monte_carlo_service.py", "pbo_service.py"):
        imports = _imported_modules(services_dir / filename)
        assert not any("trading_config_loader" in mod for mod in imports), f"{filename} imported trading_config_loader"
        assert not any("trading_fee_rates" in mod for mod in imports), f"{filename} imported trading_fee_rates"


def test_resolve_trading_fee_rates_uses_full_commission_and_tax_without_discount():
    cfg = {
        "fees": {
            "commission": 0.001425,
            "tax": 0.003,
            "commissionDiscountFactor": 0.25,  # Must NOT be applied to MC/backtest fees
        }
    }
    buy_fee, sell_fee = trading_fee_rates.resolve_trading_fee_rates(cfg)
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
        trading_fee_rates.resolve_trading_fee_rates(bad_cfg)


def test_monte_carlo_fifo_pairing_reflects_config_tax_change_and_rejects_omitted_fees():
    with pytest.raises(TypeError):
        monte_carlo_service._validate_and_pair_orders(_sample_orders())  # type: ignore[call-arg]

    buy_std, sell_std = trading_fee_rates.resolve_trading_fee_rates(
        {"fees": {"commission": 0.001425, "tax": 0.003}}
    )
    buy_low, sell_low = trading_fee_rates.resolve_trading_fee_rates(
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

    buy_std, sell_std = trading_fee_rates.resolve_trading_fee_rates(
        {"fees": {"commission": 0.001425, "tax": 0.003}}
    )
    buy_low, sell_low = trading_fee_rates.resolve_trading_fee_rates(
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


def test_pbo_paper_source_requires_explicit_fees_and_fails_closed_when_omitted(monkeypatch):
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


def test_pbo_router_entrypoint_resolves_fees_and_fails_closed_when_missing(monkeypatch):
    monkeypatch.setattr(backtest_router, "_BACKTEST_PBO_LOCK", asyncio.Lock())
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda **kwargs: SimpleNamespace(config={}),
    )

    result = asyncio.run(
        backtest_router.trigger_pbo(
            partitions=4,
            source="paper",
            expected_run_date="2026-08-23",
            persist=False,
            evidence_scope="comparison_only",
        )
    )
    assert result["status"] == "error"
    assert "trading_config_fees_missing" in result["error"]


def test_pbo_router_entrypoint_passes_resolved_fees_to_run_pbo_analysis(monkeypatch):
    monkeypatch.setattr(backtest_router, "_BACKTEST_PBO_LOCK", asyncio.Lock())
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda **kwargs: SimpleNamespace(
            config={"fees": {"commission": 0.001425, "tax": 0.0015, "commissionDiscountFactor": 0.25}}
        ),
    )
    captured: dict = {}

    async def fake_pbo(**kwargs):
        captured.update(kwargs)
        return {"status": "comparison_only", "pbo": 0.2}

    monkeypatch.setattr(backtest_router, "run_pbo_analysis", fake_pbo)

    result = asyncio.run(
        backtest_router.trigger_pbo(
            partitions=4,
            source="paper",
            expected_run_date="2026-08-23",
            persist=False,
            evidence_scope="comparison_only",
        )
    )
    assert result["status"] == "comparison_only"
    assert captured["buy_fee"] == pytest.approx(0.001425)
    assert captured["sell_fee"] == pytest.approx(0.002925)


def test_weekly_bundle_pbo_paper_records_operational_failure_when_fees_missing(monkeypatch):
    monkeypatch.setenv("WEEKLY_BACKTEST_PBO_SOURCE", "paper")
    monkeypatch.setattr(
        weekly_evidence_service,
        "run_canonical_weekly_backtest",
        lambda *, run_date: {"status": "success", "run_date": run_date, "total_trades": 5},
    )

    async def fake_mc(**kwargs):
        return {
            "status": "success",
            "source": kwargs["source"],
            "go_live_verdict": "PASS",
            "tail_risk_status": "FULL_SAMPLE_TAIL_RISK",
        }

    monkeypatch.setattr(monte_carlo_service, "run_monte_carlo_mdd", fake_mc)
    monkeypatch.setattr(
        trading_config_loader,
        "load_merged_trading_config_with_contract",
        lambda **kwargs: SimpleNamespace(config={}),
    )

    result = asyncio.run(optuna_job_main._run_weekly_backtest_bundle("2026-08-23"))
    assert result["status"] == "error"
    assert "pbo:trading_config_fees_missing" in result["failures"]
