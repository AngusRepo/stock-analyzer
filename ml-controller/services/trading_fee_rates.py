"""Resolve full Taiwan equity trading fee rates from merged trading:config.fees.

Kept in a standalone module so pure research/statistics modules (such as
``monte_carlo_service`` and ``pbo_service``) do not import
``trading_config_loader`` and pull L4/DB modules into read-only Cloud Run Jobs
like ``strategy-mining-research``.
"""
from __future__ import annotations

import math


def validate_fee_rate(value: object, name: str) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or not (0.0 <= float(value) < 1.0)
    ):
        raise ValueError(f"trading_config_fees_invalid:{name}")
    return float(value)


def resolve_trading_fee_rates(trading_config: dict | None = None) -> tuple[float, float]:
    """Return full (buy_fee, sell_fee) from merged trading:config.fees; fail closed if missing/invalid.

    buy_fee = commission, sell_fee = commission + tax (matches l4_allocation_contract.py:178-179
    and r33_monthly_lifecycle.py:32-37). commissionDiscountFactor is intentionally excluded.
    """
    if trading_config is None:
        from services.trading_config_loader import load_merged_trading_config_with_contract

        trading_config = load_merged_trading_config_with_contract().config
    if not isinstance(trading_config, dict):
        raise ValueError("trading_config_fees_missing")
    fees = trading_config.get("fees")
    if not isinstance(fees, dict):
        raise ValueError("trading_config_fees_missing")
    if "commission" not in fees or "tax" not in fees:
        raise ValueError("trading_config_fees_missing")
    commission = validate_fee_rate(fees["commission"], "commission")
    tax = validate_fee_rate(fees["tax"], "tax")
    buy_fee = validate_fee_rate(commission, "buy_fee")
    sell_fee = validate_fee_rate(commission + tax, "sell_fee")
    return buy_fee, sell_fee
