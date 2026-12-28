"""Tests for board#215 (l4-beta-exposure-bounds):
- Weighted exposure_groups (lower/upper/both, locked holdings, all-cash, refinement, shape validation)
- estimate_beta parity vs research rolling_beta (<= 1e-12) + fail-closed edge cases
- KV schema validation (ALLOCATOR_KEYS, V3_ARM_KEYS, NON_OPTIMIZER_KEYS, worker mirror parity)
- Sealed return-history context v4 capture/replay/tamper detection
- Runtime wiring: unavailable beta forbidden, missing held treated as 0, reference halt, sealed_execution
- Bit-for-bit invariance when KV omits beta keys across 3 signal dates
- OPB v3 beta60 arm end-to-end case
"""
from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import re

import numpy as np
import pytest
from scipy.optimize import Bounds, LinearConstraint, minimize

from services.l4_allocation_contract import risk_groups
from services.l4_dated_risk import build_dated_risk, estimate_beta
from services.l4_distribution_runtime import distribution_policy_identity, run
from services.l4_numeric_contract import WEIGHT_SUPPORT
from services.l4_opb_selection import (
    ALLOCATOR_KEYS,
    NON_OPTIMIZER_KEYS,
    OPB_SCHEMA_V3,
    POLICY_SCHEMA,
    REWARD_EXPOSURE_NORMALIZED,
    V3_ARM_KEYS,
    arm_policies,
    policy_uses_beta_floor,
    validate_arms,
    validate_constraints,
)
from services.l4_portfolio import allocate
from services.l4_risk_history import load_beta_reference_payload, load_canonical_risk_payloads
from services.l4_sealed_execution import seal_execution_evidence
from services.paired_nav_collection import capture_allocator_return_history, replay_allocator_return_history
from test_l4_distribution_runtime import IDENTITY, bundle, prediction


def _trading_days(n: int, end: str = '2026-10-20') -> list[str]:
    d = date.fromisoformat(end)
    days = []
    while len(days) < n:
        if d.weekday() < 5:
            days.append(d.isoformat())
        d -= timedelta(days=1)
    return list(reversed(days))


def _prices_from_returns(days: list[str], returns: list[float | None], start: float = 100.0) -> list[dict]:
    assert len(days) == len(returns) + 1
    out = [{'date': days[0], 'adj_close': start}]
    p = start
    for d, r in zip(days[1:], returns, strict=True):
        if r is None:
            out.append({'date': d, 'adj_close': None})
        else:
            p = round(p * (1.0 + r), 8)
            out.append({'date': d, 'adj_close': p})
    return out


def _research_rolling_beta_last(y: np.ndarray, xm: np.ndarray, window: int, minobs: int = 20) -> float:
    """Exact mirror of audits/l3-offense-holding-20261204/ladder_l4_1207/ladder_l4.py:75-90."""
    yw = y[-window:]
    xw = xm[-window:]
    ok = np.isfinite(yw) & np.isfinite(xw)
    n = int(ok.sum())
    if n < minobs:
        return float('nan')
    mx = float(np.where(ok, xw, 0.0).sum() / n)
    my = float(np.where(ok, yw, 0.0).sum() / n)
    cov = float(np.where(ok, (xw - mx) * (yw - my), 0.0).sum() / n)
    var = float(np.where(ok, (xw - mx) ** 2, 0.0).sum() / n)
    return cov / var if var > 0 else float('nan')


def _v2_v3_policy(*, signal_date: str = '2026-10-20', extra_constraints: dict | None = None,
                  extra_arms: list[dict] | None = None, holdings: list[dict] | None = None,
                  forbidden: list[str] | None = None, with_sealed: bool = False) -> tuple[list[dict], dict]:
    symbols = ('A', 'B', 'C', 'D')
    # Vary LightGBM_rank across (A, B, C, D) while keeping mlEdge=12.5 consistent with prediction()
    recs = [
        {'symbol': s, 'signal': 'BUY', 'confidence': 0.8, 'eligible_for_pending_buy': 1,
         'sector': f'SEC_{s}', 'score_components': {'components': {'mlEdge': 12.5}}}
        for s in symbols
    ]
    preds = {s: prediction(rank=rk) for s, rk in zip(symbols, (0.95, 0.80, 0.45, 0.35))}
    base_constraints = {
        'alpha_strength': 1.0,
        'risk_aversion': 2.0,
        'turnover_penalty': 0.0,
        'l2_penalty': 0.0,
        'max_cluster_weight': 0.9,
        'sector_concentration_cap': 0.9,
        'cluster_threshold_quantile': 0.9,
        'covariance_horizon_sessions': 5,
        'return_history_lookback_sessions': 80,
        'cost_objective': 'entry_round_trip_v1',
        **(extra_constraints or {}),
    }
    arms = [{'id': 'base'}, *(extra_arms or [])]
    opb = {
        'schema_version': OPB_SCHEMA_V3,
        'enabled': True,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20.0,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'family_error_rate': 0.1,
        'hac_lag_sessions': 2,
        'critical_value_simulations': 2000,
        'min_exposure_ratio': 0.3,
        'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
        'cutover_warm_start': {'enabled': False, 'max_observations': 0},
        'arms': arms,
    }
    b = bundle()
    b['model']['heads']['gain']['weights'] = [0.06 if name == 'LightGBM_rank' else 0.0 for name in b['model']['recipe']['names']]
    b['model']['heads']['gain']['intercept'] = 0.05
    b['model']['heads']['loss']['intercept'] = 0.01
    b['model_checksum'] = b['model_checksum']  # kept consistent with test fixture
    # Recompute model_checksum cleanly via digest
    from services.l4_distribution import digest
    from services.l4_distribution_lifecycle import ACCEPTANCE_CHECKS, prepare_paper_release
    cand = {k: b[k] for k in ('schema_version', 'feature_schema', 'label_schema', 'horizon_sessions',
                              'l3_identity', 'model', 'training_label_known_max')}
    cand['model_checksum'] = digest(cand['model'])
    receipt = {
        'schema_version': 'l4-paper-acceptance-v1',
        'model_checksum': cand['model_checksum'],
        'l3_identity_checksum': digest(IDENTITY),
        'feature_schema': cand['feature_schema'],
        'checks': dict.fromkeys(ACCEPTANCE_CHECKS, True),
        'source_evidence_checksum': 'c' * 64,
        'paired_account_comparison': __import__('l4_comparison_fixture').comparison(cand),
    }
    art = prepare_paper_release(cand, receipt, signal_date=signal_date)
    policy = {
        'policy_schema': POLICY_SCHEMA,
        'scope': 'paper',
        'artifact': art,
        'constraints': base_constraints,
        'opb': opb,
        'runtime': {
            'signal_date': signal_date,
            'l3_identity': IDENTITY,
            'predictions': preds,
            'account': {
                'schema_version': 'l4-account-context-v1',
                'account_id': 1,
                'signal_date': signal_date,
                'active_plan_id': None,
                'observed_at': datetime.now(timezone.utc).isoformat(),
                'nav': 1_000_000.0,
                'available_cash': 1_000_000.0 - sum(h['market_value'] for h in (holdings or [])),
                'complete': True,
                'holdings': holdings or [],
                'forbidden_buys': forbidden or [],
                'risk_limits': {
                    'exposure_cap': 0.60,
                    'name_cap': 0.25,
                    'max_positions': 4,
                    'min_trade_value': 30_000.0,
                    'buys_halted': False,
                },
                'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
            },
        },
    }
    if with_sealed:
        policy['sealedExecution'] = {
            'schema_version': 'l4-sealed-execution-v1',
            'rotation_mode': 'selected_ready_or_filled',
            'expiry': 'retain_until_next_seal',
            'require_matched_risk_horizon': False,
        }
    policy['opb']['approved_policy_identity'] = distribution_policy_identity(policy, IDENTITY)
    return recs, policy


def _synthetic_payloads(signal_date: str = '2026-10-20', n_ret: int = 80, seed: int = 42,
                        drop_d_returns: bool = False, zero_var_ref: bool = False):
    rng = np.random.default_rng(seed)
    days = _trading_days(n_ret + 1, end=signal_date)
    rm = np.zeros(n_ret) if zero_var_ref else rng.normal(0.0005, 0.012, size=n_ret)
    # Controlled true betas: A=0.20 (low beta), B=0.45, C=1.10, D=1.40
    spec = [('A', 0.20), ('B', 0.45), ('C', 1.10), ('D', 1.40)]
    payloads = []
    for sym, true_b in spec:
        eps = rng.normal(0.0, 0.004, size=n_ret)
        rets: list[float | None] = (true_b * rm + eps).tolist()
        if drop_d_returns and sym == 'D':
            # Leave only 10 valid returns (< MIN_RETURN_OBSERVATIONS=20)
            rets = [None] * (n_ret - 10) + rets[-10:]
        payloads.append({'symbol': sym, 'prices': _prices_from_returns(days, rets)})
    ref_payload = {
        'symbol': '0050',
        'stock_id': 50,
        'prices': _prices_from_returns(days, rm.tolist()),
        'source': 'market.stock_prices.adj_close',
        'as_of_date': signal_date,
        'role': 'beta_reference_not_l3_candidate',
    }
    return days, payloads, ref_payload


# =============================================================================
# T1-T4: l4_portfolio.allocate weighted exposure_groups
# =============================================================================

def test_allocate_weighted_group_shape_validation():
    base_kw = dict(
        symbols=['A', 'B', 'C'],
        expected_gross=[0.04, 0.03, 0.02],
        covariance=np.diag([0.01, 0.01, 0.01]),
        current_weights=[0.0, 0.0, 0.0],
        exposure_cap=0.6, name_cap=0.3, min_weight=0.05, max_positions=3,
        buy_cost=0.001, sell_cost=0.004,
    )
    bad_groups = [
        # Mixed old and new shape
        {'g': {'symbols': ['A'], 'cap': 0.5, 'loadings': {'A': 1.0}, 'lower': 0.5, 'basis': 'invested_weight'}},
        # Missing basis / wrong basis
        {'g': {'loadings': {'A': 1.0}, 'lower': 0.5, 'upper': None, 'basis': 'nav'}},
        # Empty loadings
        {'g': {'loadings': {}, 'lower': 0.5, 'upper': None, 'basis': 'invested_weight'}},
        # Unknown symbol in loadings
        {'g': {'loadings': {'A': 1.0, 'ZZ': 0.5}, 'lower': 0.5, 'upper': None, 'basis': 'invested_weight'}},
        # Neither lower nor upper
        {'g': {'loadings': {'A': 1.0}, 'lower': None, 'upper': None, 'basis': 'invested_weight'}},
        # lower > upper
        {'g': {'loadings': {'A': 1.0}, 'lower': 0.8, 'upper': 0.6, 'basis': 'invested_weight'}},
        # Non-finite / bool loading or bound
        {'g': {'loadings': {'A': float('nan')}, 'lower': 0.5, 'upper': None, 'basis': 'invested_weight'}},
        {'g': {'loadings': {'A': True}, 'lower': 0.5, 'upper': None, 'basis': 'invested_weight'}},
        {'g': {'loadings': {'A': 1.0}, 'lower': True, 'upper': None, 'basis': 'invested_weight'}},
    ]
    for grp in bad_groups:
        with pytest.raises(ValueError, match='l4_portfolio_exposure_group_invalid'):
            allocate(**base_kw, exposure_groups=grp)
    # n=0 with weighted group must raise
    with pytest.raises(ValueError, match='l4_portfolio_exposure_group_invalid'):
        allocate(
            symbols=[], expected_gross=[], covariance=np.zeros((0, 0)), current_weights=[],
            exposure_cap=0.6, name_cap=0.3, min_weight=0.05, max_positions=3,
            buy_cost=0.001, sell_cost=0.004,
            exposure_groups={'beta:floor': {'loadings': {'A': 1.0}, 'lower': 0.5, 'upper': None, 'basis': 'invested_weight'}},
        )


def test_allocate_weighted_lower_upper_and_both_match_exact_qp():
    syms = ['A', 'B', 'C']
    mu = np.array([0.06, 0.04, 0.03])
    cov = np.diag([0.04, 0.04, 0.04])
    ra = 2.0
    buy = 0.001
    # Loadings: A=0.2 (highest alpha, low beta), B=0.7, C=1.2 (lowest alpha, high beta)
    loadings = {'A': 0.2, 'B': 0.7, 'C': 1.2}
    lvec = np.array([0.2, 0.7, 1.2])

    def brute_qp(lb: float | None, ub: float | None) -> tuple[float, np.ndarray]:
        best_val, best_w = float('inf'), np.zeros(3)
        for mask in range(8):
            act = [i for i in range(3) if (mask >> i) & 1]
            if not act:
                if 0.0 < best_val:
                    best_val, best_w = 0.0, np.zeros(3)
                continue
            k = len(act)
            q_sub = ra * cov[np.ix_(act, act)]
            lin = -(mu[act] - buy)
            cons = [LinearConstraint(np.ones((1, k)), -np.inf, 0.6)]
            if lb is not None:
                cons.append(LinearConstraint((lb - lvec[act])[None, :], -np.inf, 0.0))
            if ub is not None:
                cons.append(LinearConstraint((lvec[act] - ub)[None, :], -np.inf, 0.0))
            res = minimize(
                lambda x: float(x @ q_sub @ x + lin @ x),
                np.full(k, 0.1),
                jac=lambda x: 2 * q_sub @ x + lin,
                bounds=Bounds(np.full(k, 0.05), np.full(k, 0.30)),
                constraints=cons,
                method='SLSQP',
                options={'ftol': 1e-14, 'maxiter': 200},
            )
            if res.success and res.fun < best_val:
                w = np.zeros(3)
                w[act] = res.x
                if (w.sum() <= 0.6 + 1e-7
                        and (lb is None or float(lvec @ w) >= lb * w.sum() - 1e-7)
                        and (ub is None or float(lvec @ w) <= ub * w.sum() + 1e-7)):
                    best_val, best_w = float(res.fun), w
        return -best_val, best_w

    for lb, ub in [(0.75, None), (None, 0.45), (0.60, 0.80)]:
        res = allocate(
            symbols=syms, expected_gross=mu, covariance=cov, current_weights=[0.0, 0.0, 0.0],
            exposure_cap=0.6, name_cap=0.3, min_weight=0.05, max_positions=3,
            buy_cost=buy, sell_cost=0.004, risk_aversion=ra,
            exposure_groups={'beta:bound': {'loadings': loadings, 'lower': lb, 'upper': ub, 'basis': 'invested_weight'}},
        )
        w = np.array([res['weights'][s] for s in syms])
        exact_u, exact_w = brute_qp(lb, ub)
        assert abs(res['proof']['objective_utility'] - exact_u) <= 1e-7
        assert np.max(np.abs(w - exact_w)) <= 1e-5
        ev = res['constraints']['exposure_groups']['beta:bound']
        realized = float(lvec @ w) / float(w.sum())
        assert abs(ev['realized_loading'] - realized) <= 1e-10
        if lb is not None:
            assert realized >= lb - 1e-8
            assert ev['effective_lower_rhs'] == 0.0
        if ub is not None:
            assert realized <= ub + 1e-8
            assert ev['effective_upper_rhs'] == 0.0


def test_allocate_weighted_omitted_symbol_has_zero_coefficient():
    # Symbol 'X' is NOT in loadings -> excluded from group (coefficient 0, NOT loading=0 member!)
    res = allocate(
        symbols=['A', 'X'],
        expected_gross=[0.01, 0.08],
        covariance=np.diag([0.01, 0.01]),
        current_weights=[0.0, 0.0],
        exposure_cap=0.5, name_cap=0.3, min_weight=0.05, max_positions=2,
        buy_cost=0.001, sell_cost=0.004,
        exposure_groups={'beta:floor': {'loadings': {'A': 0.2}, 'lower': 0.8, 'upper': None, 'basis': 'invested_weight'}},
    )
    # A cannot satisfy 0.2 >= 0.8 -> A=0; X is NOT in loadings -> X is freely bought!
    assert res['weights']['A'] <= WEIGHT_SUPPORT
    assert res['weights']['X'] >= 0.05 - 1e-8
    assert res['constraints']['exposure_groups']['beta:floor']['realized_loading'] is None


def test_allocate_weighted_locked_holding_below_floor_remains_feasible_and_all_cash_feasible():
    # Locked A has weight 0.20 and loading 0.2 < L=0.8 -> c_L = (0.2 - 0.8) * 0.20 = -0.12
    res = allocate(
        symbols=['A', 'B', 'C'],
        expected_gross=[0.01, 0.05, 0.03],
        covariance=np.diag([0.01, 0.01, 0.01]),
        current_weights=[0.20, 0.0, 0.0],
        exposure_cap=0.50, name_cap=0.30, min_weight=0.05, max_positions=3,
        buy_cost=0.001, sell_cost=0.004, locked_symbols=('A',),
        exposure_groups={'beta:floor': {'loadings': {'A': 0.2, 'B': 0.4, 'C': 1.2}, 'lower': 0.8, 'upper': None, 'basis': 'invested_weight'}},
    )
    ev = res['constraints']['exposure_groups']['beta:floor']
    assert abs(ev['effective_lower_rhs'] - (-0.12)) <= 1e-12
    w = np.array([res['weights'][s] for s in ('A', 'B', 'C')])
    assert abs(w[0] - 0.20) <= 1e-8
    # New weights (B, C) must not worsen the locked beta deficit: Σ(l - L)w >= c_L
    lhs_val = float((np.array([0.2, 0.4, 1.2]) - 0.8) @ w)
    assert lhs_val >= -0.12 - 1e-8

    # All loadings < L with no locked holdings -> all-cash is feasible and chosen
    cash_res = allocate(
        symbols=['A', 'B'],
        expected_gross=[0.08, 0.07],
        covariance=np.diag([0.01, 0.01]),
        current_weights=[0.0, 0.0],
        exposure_cap=0.5, name_cap=0.3, min_weight=0.05, max_positions=2,
        buy_cost=0.001, sell_cost=0.004,
        exposure_groups={'beta:floor': {'loadings': {'A': 0.2, 'B': 0.5}, 'lower': 0.8, 'upper': None, 'basis': 'invested_weight'}},
    )
    assert all(v <= WEIGHT_SUPPORT for v in cash_res['weights'].values())
    assert cash_res['constraints']['exposure_groups']['beta:floor']['realized_loading'] is None


def test_allocate_qp_refinement_respects_weighted_group_rows():
    # Specifically designed so unconstrained QP on active support {A, B} puts far more weight on A
    # (violating l_A*w_A + l_B*w_B >= 0.6*(w_A + w_B)) if refine() lacks the weighted row!
    res = allocate(
        symbols=['A', 'B'],
        expected_gross=[0.09, 0.03],
        covariance=np.array([[0.05, 0.01], [0.01, 0.05]]),
        current_weights=[0.0, 0.0],
        exposure_cap=0.50, name_cap=0.40, min_weight=0.05, max_positions=2,
        buy_cost=0.001, sell_cost=0.004, risk_aversion=2.0,
        exposure_groups={'beta:floor': {'loadings': {'A': 0.1, 'B': 1.1}, 'lower': 0.6, 'upper': None, 'basis': 'invested_weight'}},
    )
    w_a, w_b = res['weights']['A'], res['weights']['B']
    assert w_a > WEIGHT_SUPPORT and w_b > WEIGHT_SUPPORT
    realized = (0.1 * w_a + 1.1 * w_b) / (w_a + w_b)
    assert realized >= 0.6 - 1e-8
    assert abs(res['constraints']['exposure_groups']['beta:floor']['realized_loading'] - realized) <= 1e-10


# =============================================================================
# T5: estimate_beta parity vs research rolling_beta (<= 1e-12) + edge cases
# =============================================================================

def test_estimate_beta_matches_research_rolling_beta_within_1e12_and_edge_cases():
    rng = np.random.default_rng(7)
    days = _trading_days(91, end='2026-10-20')
    rm = rng.normal(0.0004, 0.011, size=90)
    # Include positive beta, negative beta (clamped to 0), missing values (still >=20 obs), and insufficient (<20 obs)
    y_pos = 1.25 * rm + rng.normal(0.0, 0.004, size=90)
    y_neg = -0.60 * rm + rng.normal(0.0, 0.003, size=90)
    y_miss = (0.75 * rm + rng.normal(0.0, 0.004, size=90)).tolist()
    for idx in (35, 50, 72):
        y_miss[idx] = None
    y_short: list[float | None] = [None] * 75 + (0.9 * rm[-15:] + rng.normal(0.0, 0.003, size=15)).tolist()

    payloads = [
        {'symbol': 'POS', 'prices': _prices_from_returns(days, y_pos.tolist())},
        {'symbol': 'NEG', 'prices': _prices_from_returns(days, y_neg.tolist())},
        {'symbol': 'MISS', 'prices': _prices_from_returns(days, y_miss)},
        {'symbol': 'SHORT', 'prices': _prices_from_returns(days, y_short)},
        {'symbol': '0050', 'prices': _prices_from_returns(days, rm.tolist())},
    ]
    packet = build_dated_risk(payloads, signal_date='2026-10-20', lookback=90)
    est = estimate_beta(packet, ['POS', 'NEG', 'MISS', 'SHORT'], reference_symbol='0050', window=60)
    assert est['reference_available'] is True
    assert est['unavailable'] == ['SHORT']
    assert est['beta']['NEG'] == 0.0

    # Compare against research rolling_beta using the exact same rounded packet returns
    rm_pkt = np.array([np.nan if v is None else v for v in packet['returns']['0050']], float)
    for s in ('POS', 'NEG', 'MISS'):
        y_pkt = np.array([np.nan if v is None else v for v in packet['returns'][s]], float)
        ref_b = max(_research_rolling_beta_last(y_pkt, rm_pkt, window=60, minobs=20), 0.0)
        assert abs(est['beta'][s] - ref_b) <= 1e-12

    # Missing reference symbol -> reference_available=False, all unavailable
    est_missing_ref = estimate_beta(packet, ['POS', 'NEG'], reference_symbol='006208', window=60)
    assert est_missing_ref['reference_available'] is False
    assert est_missing_ref['unavailable'] == ['NEG', 'POS']

    # Zero-variance reference -> reference_available=False, all unavailable
    _, zero_payloads, zero_ref = _synthetic_payloads(zero_var_ref=True)
    zero_pkt = build_dated_risk([*zero_payloads, zero_ref], signal_date='2026-10-20', lookback=80)
    est_zero = estimate_beta(zero_pkt, ['A', 'B'], reference_symbol='0050', window=60)
    assert est_zero['reference_available'] is False
    assert est_zero['unavailable'] == ['A', 'B']


# =============================================================================
# T6: validate_constraints / validate_arms / arm_policies / Worker parity
# =============================================================================

def test_kv_constraints_and_v3_arm_validation():
    base_c = {
        'alpha_strength': 1.0, 'risk_aversion': 2.0, 'turnover_penalty': 0.0, 'l2_penalty': 0.0,
        'return_history_lookback_sessions': 252, 'cost_objective': 'entry_round_trip_v1',
    }
    assert 'beta_window_sessions' in ALLOCATOR_KEYS
    assert 'beta_exposure_floor' in ALLOCATOR_KEYS
    assert 'beta_window_sessions' not in NON_OPTIMIZER_KEYS
    assert 'beta_exposure_floor' not in NON_OPTIMIZER_KEYS
    assert 'beta_exposure_floor' in V3_ARM_KEYS
    assert 'beta_window_sessions' not in V3_ARM_KEYS

    # Valid base window only, and base window + floor
    validate_constraints({**base_c, 'beta_window_sessions': 60})
    validate_constraints({**base_c, 'beta_window_sessions': 60, 'beta_exposure_floor': 0.6})

    # Invalid window / floor / missing window
    for bad in [
        {**base_c, 'beta_window_sessions': 19},
        {**base_c, 'beta_window_sessions': 253},
        {**base_c, 'beta_window_sessions': 60.5},
        {**base_c, 'beta_window_sessions': True},
    ]:
        with pytest.raises(ValueError, match='l4_policy_v2_beta_window_invalid'):
            validate_constraints(bad)
    for bad in [
        {**base_c, 'beta_window_sessions': 60, 'beta_exposure_floor': 0.0},
        {**base_c, 'beta_window_sessions': 60, 'beta_exposure_floor': -0.2},
        {**base_c, 'beta_window_sessions': 60, 'beta_exposure_floor': 2.1},
        {**base_c, 'beta_window_sessions': 60, 'beta_exposure_floor': True},
    ]:
        with pytest.raises(ValueError, match='l4_policy_v2_beta_exposure_floor_invalid'):
            validate_constraints(bad)
    with pytest.raises(ValueError, match='l4_policy_v2_beta_window_missing'):
        validate_constraints({**base_c, 'beta_exposure_floor': 0.6})

    # Arm validation: floor requires base window; arm cannot override window
    _, pol = _v2_v3_policy(extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}])
    with pytest.raises(ValueError, match='l4_policy_v2_beta_window_missing'):
        validate_arms(pol)
    pol['constraints']['beta_window_sessions'] = 60
    resolved = validate_arms(pol)
    assert [aid for aid, _, _ in resolved] == ['base', 'beta60']
    assert policy_uses_beta_floor(pol) is True

    pol_bad_arm = deepcopy(pol)
    pol_bad_arm['opb']['arms'].append({'id': 'bad_win', 'beta_window_sessions': 40})
    with pytest.raises(ValueError, match='l4_distribution_opb_forbidden_override'):
        validate_arms(pol_bad_arm)

    # arm_policies preserves beta_window_sessions and merges arm beta_exposure_floor
    env = {'exposure_cap': 0.45, 'name_cap': 0.20, 'max_positions': 4, 'min_weight': 0.03, 'buy_cost': 0.001, 'sell_cost': 0.004}
    arms = {a['id']: a['constraints'] for a in arm_policies(pol, env)}
    assert arms['base']['beta_window_sessions'] == 60
    assert 'beta_exposure_floor' not in arms['base']
    assert arms['beta60']['beta_window_sessions'] == 60
    assert arms['beta60']['beta_exposure_floor'] == 0.6


def test_controller_worker_l4_policy_schema_key_parity():
    repo_root = Path(__file__).resolve().parents[2]
    ts = (repo_root / 'worker' / 'src' / 'lib' / 'l4PolicySchema.ts').read_text(encoding='utf-8')
    m_alloc = re.search(r'export const L4_V2_ALLOCATOR_KEYS[^=]*=\s*new Set\(\[(.*?)\]\)', ts, re.S)
    assert m_alloc, 'L4_V2_ALLOCATOR_KEYS not found in l4PolicySchema.ts'
    worker_alloc_keys = set(re.findall(r"'([^']+)'", m_alloc.group(1)))
    assert worker_alloc_keys == set(ALLOCATOR_KEYS)

    m_v3 = re.search(r'export const L4_V3_ARM_RANGES[^=]*=\s*\{(.*?)\}', ts, re.S)
    assert m_v3, 'L4_V3_ARM_RANGES not found in l4PolicySchema.ts'
    worker_v3_keys = set(re.findall(r'([a-z0-9_]+)\s*:', m_v3.group(1)))
    assert worker_v3_keys == set(V3_ARM_KEYS)


# =============================================================================
# T7-T9: Runtime wiring, invariance (3 dates), OPB v3 arm + v4 replay/tamper
# =============================================================================

def test_bit_for_bit_invariance_across_three_dates_when_beta_keys_absent():
    for idx, dt in enumerate(('2026-10-16', '2026-10-20', '2026-10-27')):
        recs, pol = _v2_v3_policy(signal_date=dt, with_sealed=True)
        assert policy_uses_beta_floor(pol) is False
        _, payloads, _ = _synthetic_payloads(signal_date=dt, seed=100 + idx)
        ctx = capture_allocator_return_history(payloads=payloads, signal_date=dt, held_payloads=[], lookback=80)
        assert ctx['schema_version'] == 'allocator-return-history-context-v3'
        assert 'beta_reference_payload' not in ctx
        replayed = replay_allocator_return_history(ctx, payloads=payloads, signal_date=dt)
        assert replayed == ctx['return_history']

        out1 = run(deepcopy(recs), deepcopy(pol), return_history=ctx['return_history'])
        out2 = run(deepcopy(recs), deepcopy(pol), return_history=ctx['return_history'])
        p1, p2 = out1[0]['_l4_portfolio_plan'], out2[0]['_l4_portfolio_plan']
        assert p1 == p2
        assert 'beta' not in p1['risk_evidence']
        assert 'beta:floor' not in p1['constraints']['exposure_groups']
        assert p1['sealed_execution']['decision_comparisons']['hold_current']['feasible'] is True


def test_risk_groups_and_runtime_beta_unavailable_held_and_reference_halt():
    # 1. Unavailable candidate D must be forbidden (never bought); unavailable held B gets loading=0 & forbidden buy
    _, payloads, ref = _synthetic_payloads(signal_date='2026-10-20', drop_d_returns=True)
    pkt = build_dated_risk([*payloads, ref], signal_date='2026-10-20', lookback=80)
    recs, pol = _v2_v3_policy(
        signal_date='2026-10-20',
        extra_constraints={'beta_window_sessions': 60, 'beta_exposure_floor': 0.6},
        holdings=[{'symbol': 'A', 'shares': 100, 'market_value': 100_000.0}],
        with_sealed=True,
    )
    out = run(deepcopy(recs), deepcopy(pol), return_history=pkt)
    plan = out[0]['_l4_portfolio_plan']
    assert 'D' in plan['risk_evidence']['beta']['unavailable']
    assert 'D' in plan['risk_evidence']['beta']['forbidden_due_to_beta']
    assert 'D' in plan['forbidden_buys']
    assert plan['weights']['D'] <= WEIGHT_SUPPORT
    ev_g = plan['constraints']['exposure_groups']['beta:floor']
    assert ev_g['realized_loading'] >= 0.6 - 1e-8
    # Sealed execution handled weighted beta:floor without error
    assert plan['sealed_execution']['schema_version'] == 'l4-sealed-execution-v1'

    # 2. Unavailable held stock (drop_d_returns with D held) -> loading=0 recorded in beta_missing_held_treated_as_zero
    knobs, groups, _, _, ev = risk_groups(
        ['A', 'B', 'C', 'D'], pkt, {r['symbol']: r for r in recs},
        {'D': {'market_value': 50_000.0}},
        {**pol['constraints'], 'beta_window_sessions': 60, 'beta_exposure_floor': 0.6},
        beta_reference='0050',
    )
    assert 'beta_window_sessions' not in knobs and 'beta_exposure_floor' not in knobs
    assert ev['beta']['beta_missing_held_treated_as_zero'] == ['D']
    assert groups['beta:floor']['loadings']['D'] == 0.0

    # 3. Missing / zero-variance reference -> halt=True, all symbols forbidden (no buys), exits still allowed
    _, zero_payloads, zero_ref = _synthetic_payloads(signal_date='2026-10-20', zero_var_ref=True)
    zero_pkt = build_dated_risk([*zero_payloads, zero_ref], signal_date='2026-10-20', lookback=80)
    out_halt = run(deepcopy(recs), deepcopy(pol), return_history=zero_pkt)
    plan_halt = out_halt[0]['_l4_portfolio_plan']
    assert plan_halt['risk_evidence']['beta']['halt'] is True
    assert set(plan_halt['forbidden_buys']) >= {'A', 'B', 'C', 'D'}
    assert all(plan_halt['weights'][s] <= WEIGHT_SUPPORT for s in ('B', 'C', 'D'))

    # 4. Non-dated return_history with beta_exposure_floor -> raises l4_beta_requires_dated_risk
    plain_hist = {s: [0.01 * ((i % 3) - 1) for i in range(40)] for s in ('A', 'B', 'C', 'D')}
    with pytest.raises(ValueError, match='l4_beta_requires_dated_risk'):
        risk_groups(
            ['A', 'B', 'C', 'D'], plain_hist, {r['symbol']: r for r in recs}, {},
            {**pol['constraints'], 'beta_window_sessions': 20, 'beta_exposure_floor': 0.6},
            beta_reference='0050',
        )


def test_opb_v3_beta60_arm_and_v4_return_history_replay_and_tamper():
    dt = '2026-10-20'
    _, payloads, ref = _synthetic_payloads(signal_date=dt, seed=17)

    # Capture v4 return-history context with beta_reference_payload
    ctx_v4 = capture_allocator_return_history(
        payloads=payloads, signal_date=dt, held_payloads=[], lookback=80, beta_reference_payload=ref,
    )
    assert ctx_v4['schema_version'] == 'allocator-return-history-context-v4'
    assert replay_allocator_return_history(ctx_v4, payloads=payloads, signal_date=dt, beta_reference_symbol='0050') == ctx_v4['return_history']

    # Wrong expected market proxy symbol fails provenance check
    with pytest.raises(ValueError, match='l4_risk_beta_reference_provenance_invalid'):
        replay_allocator_return_history(ctx_v4, payloads=payloads, signal_date=dt, beta_reference_symbol='006208')

    # Tampering a single price in beta_reference_payload fails replay (either checksum or replay mismatch)
    tampered = deepcopy(ctx_v4)
    tampered['beta_reference_payload']['prices'][-1]['adj_close'] *= 1.05
    with pytest.raises(ValueError, match='paired_nav_allocator_history_context_invalid'):
        replay_allocator_return_history(tampered, payloads=payloads, signal_date=dt, beta_reference_symbol='0050')
    # Even if attacker recomputes content_checksum, return_history replay mismatch catches it!
    from services.l4_distribution import digest
    tampered['content_checksum'] = digest({k: v for k, v in tampered.items() if k != 'content_checksum'})
    with pytest.raises(ValueError, match='paired_nav_allocator_history_replay_mismatch'):
        replay_allocator_return_history(tampered, payloads=payloads, signal_date=dt, beta_reference_symbol='0050')

    # Compare no-arm baseline vs policy with base + beta60 arm
    recs_plain, pol_plain = _v2_v3_policy(signal_date=dt, with_sealed=True)
    ctx_v3 = capture_allocator_return_history(payloads=payloads, signal_date=dt, held_payloads=[], lookback=80)
    plan_plain = run(deepcopy(recs_plain), deepcopy(pol_plain), return_history=ctx_v3['return_history'])[0]['_l4_portfolio_plan']

    recs_arm, pol_arm = _v2_v3_policy(
        signal_date=dt,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        with_sealed=True,
    )
    plan_base = run(deepcopy(recs_arm), deepcopy(pol_arm), return_history=ctx_v4['return_history'], forced_arm='base')[0]['_l4_portfolio_plan']
    plan_beta = run(deepcopy(recs_arm), deepcopy(pol_arm), return_history=ctx_v4['return_history'], forced_arm='beta60')[0]['_l4_portfolio_plan']

    # Base arm weights identical to no-beta-arm baseline; no beta group on base
    assert plan_base['weights'] == plan_plain['weights']
    assert 'beta' not in plan_base['risk_evidence']
    # beta60 arm enforces beta lower bound >= 0.6
    ev_beta = plan_beta['constraints']['exposure_groups']['beta:floor']
    assert ev_beta['realized_loading'] is not None
    assert ev_beta['realized_loading'] >= 0.6 - 1e-8
    assert ev_beta['effective_lower_rhs'] == 0.0
    assert plan_beta['risk_evidence']['beta']['forbidden_due_to_beta'] == []
    # Confirm beta60 actually changed weights relative to low-beta base!
    assert plan_beta['weights'] != plan_base['weights']


def test_load_beta_reference_payload_and_canonical_integration(monkeypatch):
    monkeypatch.setattr(
        'services.domain_stock_read_models.load_core_stock_identities',
        lambda tradable_only=False: {50: {'symbol': '0050'}},
    )
    monkeypatch.setattr(
        'services.payload_builder._bulk_load_prices',
        lambda sids, limit, as_of_date: {50: [{'date': '2026-10-20', 'adj_close': 190.0}]},
    )
    ref = load_beta_reference_payload(symbol='0050', signal_date='2026-10-20', lookback=60)
    assert ref['symbol'] == '0050'
    assert ref['role'] == 'beta_reference_not_l3_candidate'
    assert ref['source'] == 'market.stock_prices.adj_close'
    assert ref['as_of_date'] == '2026-10-20'
    assert len(ref['prices']) == 1

    # Missing identity fails closed with empty prices (triggers beta.halt downstream)
    ref_missing = load_beta_reference_payload(symbol='00999', signal_date='2026-10-20', lookback=60)
    assert ref_missing['prices'] == []
    assert ref_missing['role'] == 'beta_reference_not_l3_candidate'

    # Canonical risk loader includes beta_reference_payload when supplied
    days, payloads, ref_full = _synthetic_payloads(signal_date='2026-10-20', n_ret=25)
    def fake_query(sql, params, timeout=120.0):
        syms = params[:-2]
        out = []
        for p in [*payloads, ref_full]:
            if p['symbol'] in syms:
                for bar in p['prices']:
                    out.append({'stock_id': p['symbol'], 'date': bar['date'], 'adj_close': bar['adj_close'], 'source': 'finlab.price'})
        return out
    canon = load_canonical_risk_payloads(
        payloads=payloads, held_payloads=[], signal_date='2026-10-20', lookback=25,
        query=fake_query, beta_reference_payload=ref_full,
    )
    assert {r['symbol'] for r in canon} == {'A', 'B', 'C', 'D', '0050'}
    ctx = capture_allocator_return_history(
        payloads=payloads, signal_date='2026-10-20', held_payloads=[],
        canonical_risk_payloads=canon, lookback=25, beta_reference_payload=ref_full,
    )
    assert ctx['schema_version'] == 'allocator-return-history-context-v4'
    assert replay_allocator_return_history(ctx, payloads=payloads, signal_date='2026-10-20', beta_reference_symbol='0050') == ctx['return_history']


# =============================================================================
# T10: Sealed execution weighted feasibility (MA lock) + RHS presence invariant
# =============================================================================

def test_sealed_execution_weighted_beta_floor_hold_feasibility_and_rhs_presence():
    dt = '2026-10-20'
    _, payloads, ref = _synthetic_payloads(signal_date=dt, seed=17)
    pkt = build_dated_risk([*payloads, ref], signal_date=dt, lookback=80)

    # 1. Unlocked low-beta holding (A, beta ~ 0.20 < floor 0.60) violates beta floor -> hold_current.feasible is False
    recs_lo, pol_lo = _v2_v3_policy(
        signal_date=dt,
        extra_constraints={'beta_window_sessions': 60, 'beta_exposure_floor': 0.6},
        holdings=[{'symbol': 'A', 'shares': 100, 'market_value': 100_000.0}],
        with_sealed=True,
    )
    plan_lo = run(deepcopy(recs_lo), deepcopy(pol_lo), return_history=pkt)[0]['_l4_portfolio_plan']
    ev_lo = plan_lo['constraints']['exposure_groups']['beta:floor']
    assert ev_lo['lower'] == 0.6
    assert ev_lo['effective_lower_rhs'] is not None
    assert ev_lo['effective_lower_rhs'] == 0.0
    assert plan_lo['sealed_execution']['decision_comparisons']['hold_current']['feasible'] is False
    if 'A' in plan_lo['sealed_execution']['exit_rules']:
        assert plan_lo['sealed_execution']['exit_rules']['A']['mode'] == 'unconditional'

    # 2. Unlocked high-beta holding (D, beta ~ 1.40 >= floor 0.60) satisfies beta floor -> hold_current.feasible is True
    recs_hi, pol_hi = _v2_v3_policy(
        signal_date=dt,
        extra_constraints={'beta_window_sessions': 60, 'beta_exposure_floor': 0.6},
        holdings=[{'symbol': 'D', 'shares': 100, 'market_value': 100_000.0}],
        with_sealed=True,
    )
    plan_hi = run(deepcopy(recs_hi), deepcopy(pol_hi), return_history=pkt)[0]['_l4_portfolio_plan']
    ev_hi = plan_hi['constraints']['exposure_groups']['beta:floor']
    assert ev_hi['effective_lower_rhs'] is not None
    assert ev_hi['effective_lower_rhs'] == 0.0
    assert plan_hi['sealed_execution']['decision_comparisons']['hold_current']['feasible'] is True

    # 3. Direct allocate + seal_execution_evidence invariant: whenever lower/upper is set,
    #    effective_lower_rhs / effective_upper_rhs is always non-None, and upper violations flip hold_current.feasible False
    cfg = {
        'schema_version': 'l4-sealed-execution-v1',
        'rotation_mode': 'selected_ready_or_filled',
        'expiry': 'retain_until_next_seal',
    }
    cov = np.diag([0.01, 0.01])
    for lb, ub in [(0.6, None), (None, 0.5), (0.4, 0.8)]:
        res = allocate(
            symbols=['A', 'B'],
            expected_gross=[0.04, 0.03],
            covariance=cov,
            current_weights=[0.10, 0.0],
            exposure_cap=0.5, name_cap=0.3, min_weight=0.05, max_positions=2,
            buy_cost=0.001, sell_cost=0.004,
            exposure_groups={'beta:bound': {'loadings': {'A': 0.9, 'B': 0.2}, 'lower': lb, 'upper': ub, 'basis': 'invested_weight'}},
        )
        grp = res['constraints']['exposure_groups']['beta:bound']
        assert (grp['effective_lower_rhs'] is not None) == (lb is not None)
        assert (grp['effective_upper_rhs'] is not None) == (ub is not None)
        res['_buy_cost'] = 0.001
        res['_sell_cost'] = 0.004
        sealed_violate = seal_execution_evidence(cfg, ['A', 'B'], [0.10, 0.0], [0.04, 0.03], cov, res, 1_000_000.0, np.zeros(2))
        if ub is not None:
            # Current holding A has loading 0.9 > ub (0.5 or 0.8) -> infeasible
            assert sealed_violate['decision_comparisons']['hold_current']['feasible'] is False
        else:
            # Current holding A has loading 0.9 >= lb (0.6) -> feasible
            assert sealed_violate['decision_comparisons']['hold_current']['feasible'] is True


# =============================================================================
# T11: node_recommend KV-off gate (MC lock) — no 0050 load & v3 when off, v4 when arm carries floor
# =============================================================================

def test_node_recommend_kv_off_gate_and_arm_only_beta_v4(monkeypatch):
    import asyncio
    from types import SimpleNamespace
    import graphs.daily_pipeline_v2 as graph
    from hmm_test_support import certified_contract as _hmm_contract
    from services import (
        l4_distribution_context,
        l4_opb_arm_replay,
        l4_risk_history,
        paired_nav_collection,
        paired_nav_execution_environment,
        paired_nav_recommendation_path,
        recommendation_source_context,
        trading_config_loader,
    )

    dt = '2026-10-20'
    _, payloads, ref = _synthetic_payloads(signal_date=dt, seed=23)

    def _run_node_recommend(extra_constraints: dict | None, extra_arms: list[dict] | None):
        recs, policy = _v2_v3_policy(
            signal_date=dt,
            extra_constraints=extra_constraints,
            extra_arms=extra_arms,
        )
        beta_ref_calls: list[tuple[str, str, int]] = []
        canonical_beta_refs: list[dict | None] = []
        captured: dict[str, object] = {}

        manifest = {
            'schema_version': graph.PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA,
            'active8_ensemble': deepcopy(IDENTITY),
            'active8_action_authority': {
                **deepcopy(IDENTITY),
                'schema_version': graph.ACTIVE8_ACTION_AUTHORITY_SCHEMA,
                'mode': graph.ACTIVE8_ACTION_MODE_PRODUCTION,
                'buy_authorized': True,
                'production_effect': True,
            },
        }
        state = {
            'run_date': dt,
            'producer_run_id': 'test-node-recommend-beta-gate',
            'decision_universe_frozen_at': f'{dt}T10:00:00Z',
            'screener_recs': deepcopy(recs),
            'predictions': deepcopy(policy['runtime']['predictions']),
            'payloads': deepcopy(payloads),
            'pipeline_modal_serving_context': {
                'schema_version': 'pipeline-modal-serving-context-v1',
                'serving_manifest': manifest,
                'serving_manifest_digest': graph._pipeline_modal_canonical_digest(manifest),
            },
        }
        trading_cfg = {
            'ranking': {'enabled': True},
            'fees': {'commission': 0.001425, 'tax': 0.003},
            'l4Distribution': {k: v for k, v in policy.items() if k != 'runtime'},
        }

        monkeypatch.setattr(graph, 'kv_client', SimpleNamespace(get_json=lambda key, **kw: 1.0 if key == 'ml:persona_score_weight' else {}))
        monkeypatch.setattr(graph, '_resolve_runtime_regime_contract', lambda *a, **kw:
            _hmm_contract(dt, alpha_regime='bull', regime_surface={'bull': 1.0}))
        monkeypatch.setattr(trading_config_loader, 'load_merged_trading_config_with_contract', lambda:
            SimpleNamespace(config=deepcopy(trading_cfg), contract=SimpleNamespace(degraded=False, malformed=False)))
        monkeypatch.setattr(recommendation_source_context, 'capture_recommendation_sources', lambda **kw: {
            'formal': {
                'pit_sector_alpha_by_symbol': {},
                'sector_load_error': None,
                'fundamental_quality_by_symbol': {},
            },
        })
        def _fake_rec_path(**kw):
            captured['payloads'] = deepcopy(kw['inputs']['payloads'])
            return (
                {
                    'recommendations': deepcopy(recs),
                    'sell_count': 0,
                    'filter_stage_diagnostics': {},
                    'layer2_symbols': [],
                    'layer2_count': 0,
                    'core_family_target_size': len(recs),
                },
                {'status': 'recommendation_context_captured'},
            )

        monkeypatch.setattr(paired_nav_recommendation_path, 'run_and_capture_recommendation_path', _fake_rec_path)
        monkeypatch.setattr(l4_opb_arm_replay, 'refresh_before_plan', lambda *a, **kw: {'status': 'skipped'})
        monkeypatch.setattr(l4_distribution_context, 'prepare_runtime_policy', lambda **kw: {
            **deepcopy(policy),
            '_account_rewards': [],
        })
        monkeypatch.setattr(l4_risk_history, 'load_held_risk_payloads', lambda **kw: [])

        def _fake_load_beta_ref(*, symbol, signal_date, lookback):
            beta_ref_calls.append((symbol, signal_date, lookback))
            return deepcopy(ref)

        def _fake_load_canonical(*, payloads, held_payloads, signal_date, lookback, capture_source=None, beta_reference_payload=None):
            canonical_beta_refs.append(beta_reference_payload)
            sources = [*payloads, *held_payloads]
            if beta_reference_payload is not None:
                sources.append(beta_reference_payload)
            return [
                {**deepcopy(p), 'source': 'market.canonical_market_daily.adj_close', 'as_of_date': signal_date,
                 'role': 'canonical_risk_only', 'legacy_price_fallback': False}
                for p in sources
            ]

        monkeypatch.setattr(l4_risk_history, 'load_beta_reference_payload', _fake_load_beta_ref)
        monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', _fake_load_canonical)
        monkeypatch.setattr(paired_nav_execution_environment, 'capture_pipeline_execution_environment', lambda **kw: {})
        monkeypatch.setattr(graph, 'LEARNING_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: [], batch_execute=lambda *a, **kw: None))
        monkeypatch.setattr(graph, 'MARKET_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: []))
        monkeypatch.setattr(graph, 'CORE_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: []))

        def _fake_run_and_capture(**kw):
            captured['allocator_history_context'] = kw['allocator_history_context']
            out_recs = deepcopy(kw['recommendations'])
            for row in out_recs:
                row['alpha_allocation'] = {'expected_return_owner': 'l4_distribution'}
            out_recs[0]['_l4_portfolio_plan'] = {'plan_id': 'e' * 64}
            return out_recs, {'status': 'allocation_context_frozen', 'snapshot_id': 'f' * 64}

        monkeypatch.setattr(paired_nav_collection, 'run_and_capture_allocation', _fake_run_and_capture)

        asyncio.run(graph.node_recommend(state))
        return beta_ref_calls, canonical_beta_refs, captured['allocator_history_context'], captured['payloads']

    # Case 1: KV omits beta keys -> must NOT load 0050; context stays v3 without beta_reference_payload
    calls_off, canon_off, hist_off, _ = _run_node_recommend(None, None)
    assert calls_off == []
    assert canon_off == [None]
    assert hist_off['schema_version'] == 'allocator-return-history-context-v3'
    assert 'beta_reference_payload' not in hist_off

    # Case 2: Base sets beta_window_sessions only (no beta_exposure_floor anywhere) -> still v3, no 0050 load
    calls_win, canon_win, hist_win, _ = _run_node_recommend({'beta_window_sessions': 60}, None)
    assert calls_win == []
    assert canon_win == [None]
    assert hist_win['schema_version'] == 'allocator-return-history-context-v3'
    assert 'beta_reference_payload' not in hist_win

    # Case 3: Only OPB v3 arm carries beta_exposure_floor -> loads 0050, upgrades to v4 with beta_reference_payload
    calls_arm, canon_arm, hist_arm, arm_payloads = _run_node_recommend(
        {'beta_window_sessions': 60},
        [{'id': 'beta60', 'beta_exposure_floor': 0.6}],
    )
    assert calls_arm == [('0050', dt, 80)]
    assert len(canon_arm) == 1 and canon_arm[0] is not None and canon_arm[0]['symbol'] == '0050'
    assert hist_arm['schema_version'] == 'allocator-return-history-context-v4'
    assert hist_arm['beta_reference_payload']['symbol'] == '0050'
    assert replay_allocator_return_history(hist_arm, payloads=arm_payloads, signal_date=dt, beta_reference_symbol='0050') == hist_arm['return_history']
