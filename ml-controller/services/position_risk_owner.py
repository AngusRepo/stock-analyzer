"""Single owner of the backtest position-risk contract (K16a).

The L4 policy-v2 activation deletes `trading:config.position.maxPctOfPortfolio`;
`trading:risk_config.position` is then the only owner of the single-name cap,
the sector limit and the correlation rule, including its minimum overlap
(services/l4_policy_activation.py; C28-01).
Every replay entry injects that contract through this module, and
replay_period refuses to run without it instead of falling back to a cap.
"""
from __future__ import annotations

import hashlib
import json
import math
from copy import deepcopy
from typing import Any

RISK_CONFIG_KEY = 'trading:risk_config'
CONTRACT_VERSION = 'position-risk-distribution-v1'
CONTRACT_FIELD = 'positionRiskDistribution'
RISK_CONFIG_DRAWDOWN_HALT_SOURCE = 'trading:risk_config.portfolio.drawdownHalt'
TRADING_CONFIG_DRAWDOWN_HALT_SOURCE = 'trading:config.circuit.drawdownHalt'


class PositionRiskConfigUnavailable(RuntimeError):
    pass


def _checksum(value: Any) -> str:
    payload = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()


def _is_valid_drawdown_fraction(value: Any) -> bool:
    return (
        not isinstance(value, bool)
        and isinstance(value, (int, float))
        and math.isfinite(float(value))
        and 0.0 < float(value) < 1.0
    )


def resolve_drawdown_halt(circuit: Any, portfolio: Any) -> tuple[float, str]:
    """Single controller resolver for P1 30d drawdown halt (matches Worker resolveDrawdownHalt)."""
    c = circuit if isinstance(circuit, dict) else {}
    p = portfolio if isinstance(portfolio, dict) else {}
    r = p.get('drawdownHalt')
    t = c.get('drawdownHalt')

    if r is not None:
        if not _is_valid_drawdown_fraction(r):
            raise ValueError('drawdown_halt_owner_invalid:risk_config')
        r_val = float(r)
        if t is not None:
            if not _is_valid_drawdown_fraction(t):
                raise ValueError('drawdown_halt_owner_invalid:trading_config')
            t_val = float(t)
            if t_val != r_val:
                raise ValueError(f'drawdown_halt_owner_conflict:risk={r_val},trading={t_val}')
        value, source = r_val, RISK_CONFIG_DRAWDOWN_HALT_SOURCE
    elif t is not None:
        if not _is_valid_drawdown_fraction(t):
            raise ValueError('drawdown_halt_owner_invalid:trading_config')
        value, source = float(t), TRADING_CONFIG_DRAWDOWN_HALT_SOURCE
    else:
        raise ValueError('drawdown_halt_owner_missing')

    scale_start = c.get('drawdownScaleStart')
    if scale_start is not None:
        if (
            isinstance(scale_start, bool)
            or not isinstance(scale_start, (int, float))
            or not math.isfinite(float(scale_start))
            or float(scale_start) >= value
        ):
            raise ValueError(f'drawdown_bounds_invalid:drawdownScaleStart={scale_start},halt={value}')
    return value, source


def formal_position_risk(risk_config: Any) -> dict[str, Any]:
    """The replay contract built from raw `trading:risk_config`; a missing or invalid field raises."""
    from services.backtest_engine import FormalPositionRiskParams

    position = risk_config.get('position') if isinstance(risk_config, dict) else None
    if not isinstance(position, dict):
        raise PositionRiskConfigUnavailable('position_risk_config_unavailable:' + RISK_CONFIG_KEY)
    portfolio = risk_config.get('portfolio') if isinstance(risk_config, dict) else None
    drawdown_halt = portfolio.get('drawdownHalt') if isinstance(portfolio, dict) else None
    formal = {
        'contractVersion': CONTRACT_VERSION,
        'maxPerSector': position.get('maxPerSector'),
        'maxSingleNamePct': position.get('maxSingleNamePct'),
        'correlationThreshold': position.get('correlationThreshold'),
        'correlationWindow': position.get('correlationWindow'),
        'minCorrelationOverlap': position.get('minCorrelationOverlap'),
        'drawdownHalt': drawdown_halt,
        'sourceRiskConfigChecksum': _checksum(risk_config),
    }
    try:
        FormalPositionRiskParams.from_config(formal)
    except (TypeError, ValueError) as exc:
        raise PositionRiskConfigUnavailable(f'position_risk_config_invalid:{RISK_CONFIG_KEY}:{exc}') from exc
    return formal


def load_formal_position_risk(*, timeout: float = 5.0) -> dict[str, Any]:
    from services.kv_client import get_json

    return formal_position_risk(get_json(RISK_CONFIG_KEY, default=None, timeout=timeout))


def with_formal_position_risk(
    trading_config: dict[str, Any],
    *,
    formal: dict[str, Any] | None = None,
    keep_existing: bool = False,
) -> dict[str, Any]:
    """A copy of `trading_config` carrying the KV-owned position-risk contract.

    `keep_existing` keeps a contract the config already pins (a frozen baseline
    or an explicitly supplied replay config) after validating it.
    """
    from services.backtest_engine import FormalPositionRiskParams

    merged = deepcopy(trading_config or {})
    existing = merged.get(CONTRACT_FIELD)
    if keep_existing and existing is not None:
        try:
            if FormalPositionRiskParams.from_config(existing) is None:
                raise ValueError('not_a_mapping')
        except (TypeError, ValueError) as exc:
            raise PositionRiskConfigUnavailable(f'position_risk_contract_invalid:{exc}') from exc
        return merged
    merged[CONTRACT_FIELD] = deepcopy(formal) if formal is not None else load_formal_position_risk()
    return merged


def require_position_risk_contract(config: Any) -> None:
    """Search preflight: per-trial replay errors become penalties, so a missing contract must fail here."""
    from services.backtest_engine import (
        FormalPositionRiskParams, PositionRiskContractMissing, position_risk_contract,
    )

    try:
        formal = FormalPositionRiskParams.from_config(position_risk_contract(config if isinstance(config, dict) else {}))
    except (TypeError, ValueError) as exc:
        raise PositionRiskContractMissing(f'backtest_position_risk_contract_invalid:{exc}') from exc
    if formal is None:
        raise PositionRiskContractMissing('backtest_position_risk_contract_missing')
