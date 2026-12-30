"""Card #1037: Active-subspace reduction, iterative precision-scaled diagonal bound,
fail-closed PSD verification, and edge-case parity tests for l4_portfolio.allocate.

Synthetic instances only (zero production tickers or sealed-period returns).
"""
from itertools import combinations
import ast
import inspect
from pathlib import Path
import numpy as np
import pytest
from scipy.optimize import Bounds, LinearConstraint, minimize

from services import l4_portfolio


def _exhaustive_with_fixed(
    *, symbols, expected_gross, covariance, current_weights,
    exposure_cap, name_cap, min_weight, max_positions,
    buy_cost, sell_cost, risk_aversion=2., l2_penalty=0.,
    locked_symbols=(), forbidden_buys=(), capital_available=1.0,
):
    """Independent exhaustive-support QP oracle supporting locked holdings & forbidden buys."""
    n = len(symbols)
    mu = np.asarray(expected_gross, float)
    q = np.asarray(covariance, float) * float(risk_aversion) + float(l2_penalty) * np.eye(n)
    cur = np.asarray(current_weights, float)
    locked = set(locked_symbols)
    forbidden = set(forbidden_buys)

    lower = np.zeros(n)
    upper = np.full(n, name_cap)
    minima = np.full(n, min_weight)
    for i, s in enumerate(symbols):
        if s in forbidden:
            upper[i] = min(upper[i], cur[i])
        if s in locked:
            lower[i] = upper[i] = cur[i]
            minima[i] = min(minima[i], cur[i])

    eff_exp = max(exposure_cap, float(lower.sum()))
    fixed_pos_idx = [i for i in range(n) if lower[i] > 0]
    free_idx = [i for i in range(n) if upper[i] > lower[i]]

    best_util = -np.inf
    best_w = None
    rem_slots = max_positions - len(fixed_pos_idx)
    for size in range(0, min(len(free_idx), max(0, rem_slots)) + 1):
        for chosen in combinations(free_idx, size):
            support = sorted(set(fixed_pos_idx) | set(chosen))
            if len(support) > max_positions:
                continue
            w0 = np.zeros(n)
            for i in fixed_pos_idx:
                w0[i] = lower[i]
            if not chosen:
                pos = np.maximum(w0 - cur, 0.)
                neg = np.maximum(cur - w0, 0.)
                if (w0.sum() <= eff_exp + 1e-9
                        and w0.sum() + buy_cost * pos.sum() + sell_cost * neg.sum() <= capital_available + 1e-9):
                    util = -(float(w0 @ q @ w0 - mu @ w0) + buy_cost * float(pos.sum()) + sell_cost * float(neg.sum()))
                    if util > best_util:
                        best_util, best_w = util, w0.copy()
                continue

            ch = list(chosen)
            k = len(ch)
            # Variables: [w_ch (k), p_ch (k), m_ch (k)]
            fixed_vec = np.zeros(n)
            for i in fixed_pos_idx:
                fixed_vec[i] = lower[i]
            inactive_sell_cost = sum(
                sell_cost * cur[i] for i in range(n) if i not in support
            )
            q_cc = q[np.ix_(ch, ch)]
            q_cf = q[np.ix_(ch, fixed_pos_idx)] @ fixed_vec[fixed_pos_idx] if fixed_pos_idx else np.zeros(k)
            fixed_quad = float(fixed_vec @ q @ fixed_vec)
            fixed_mu = float(mu @ fixed_vec)

            def fun(x):
                w = x[:k]
                p = x[k:2 * k]
                m = x[2 * k:]
                return float(
                    w @ q_cc @ w + 2.0 * (q_cf @ w) + fixed_quad
                    - mu[ch] @ w - fixed_mu
                    + buy_cost * p.sum() + sell_cost * m.sum() + inactive_sell_cost
                )

            def jac(x):
                w = x[:k]
                return np.r_[2.0 * q_cc @ w + 2.0 * q_cf - mu[ch], np.full(k, buy_cost), np.full(k, sell_cost)]

            lb = np.r_[minima[ch], np.zeros(2 * k)]
            ub = np.r_[upper[ch], np.ones(2 * k)]
            if (lb > ub).any():
                continue
            # Equality: w - p + m = cur[ch]
            A_eq = np.hstack([np.eye(k), -np.eye(k), np.eye(k)])
            # Inequality: sum(w) <= eff_exp - fixed_vec.sum(), cash budget <= 1.0
            A_in = np.vstack([
                np.r_[np.ones(k), np.zeros(2 * k)],
                np.r_[np.ones(k), np.full(k, buy_cost), np.full(k, sell_cost)],
            ])
            b_in = np.array([
                eff_exp - float(fixed_vec.sum()),
                capital_available - float(fixed_vec.sum()) - inactive_sell_cost,
            ])
            w_init = np.clip(np.maximum(cur[ch], minima[ch]), lb[:k], ub[:k])
            x0 = np.r_[w_init, np.maximum(w_init - cur[ch], 0.), np.maximum(cur[ch] - w_init, 0.)]
            res = minimize(
                fun, x0, jac=jac, method='SLSQP',
                bounds=Bounds(lb, ub),
                constraints=[
                    LinearConstraint(A_eq, cur[ch], cur[ch]),
                    LinearConstraint(A_in, -np.inf, b_in),
                ],
                options={'ftol': 1e-14, 'maxiter': 500},
            )
            if res.success:
                w_cand = fixed_vec.copy()
                w_cand[ch] = np.clip(res.x[:k], lb[:k], ub[:k])
                pos = np.maximum(w_cand - cur, 0.)
                neg = np.maximum(cur - w_cand, 0.)
                if (w_cand.sum() <= eff_exp + 1e-7
                        and w_cand.sum() + buy_cost * pos.sum() + sell_cost * neg.sum() <= capital_available + 1e-7):
                    util = -(float(w_cand @ q @ w_cand - mu @ w_cand) + buy_cost * float(pos.sum()) + sell_cost * float(neg.sum()))
                    if util > best_util:
                        best_util, best_w = util, w_cand.copy()
    return best_util, best_w


def _make_pd_cov(seed, n, factor_rank=3, diag_range=(0.002, 0.008)):
    rng = np.random.default_rng(seed)
    loadings = rng.normal(0.0, 0.03, (factor_rank, n))
    idio = rng.uniform(diag_range[0], diag_range[1], n)
    cov = loadings.T @ loadings + np.diag(idio)
    return 0.5 * (cov + cov.T)


def test_all_active_matches_exhaustive_oracle_and_preserves_psd_diagonal():
    cov = _make_pd_cov(101, 8, factor_rank=3)
    mu = [0.018, 0.015, 0.012, 0.022, 0.009, 0.025, 0.004, 0.019]
    kw = dict(
        symbols=[f'N{i}' for i in range(8)], expected_gross=mu, covariance=cov,
        current_weights=[0.0] * 8, exposure_cap=0.68, name_cap=0.20, min_weight=0.05,
        max_positions=3, buy_cost=0.001425, sell_cost=0.004425, risk_aversion=32.0,
    )
    ref_util, ref_w = _exhaustive_with_fixed(**kw)
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)
    got_w = np.array([plan['weights'][s] for s in kw['symbols']])
    assert np.max(np.abs(got_w - ref_w)) <= 1e-4

    # Extracted diagonal is strictly positive and leaves PSD residual.
    q = cov * 32.0
    d = l4_portfolio._extract_active_diagonal(q)
    assert (d > 0).all()
    rem = 0.5 * ((q - np.diag(d)) + (q - np.diag(d)).T)
    assert float(np.linalg.eigvalsh(rem)[0]) >= -1e-10


def test_locked_holdings_with_nonzero_cross_covariance_match_exhaustive_oracle():
    """Locked holdings contribute exact linear cross-term 2(Q_{AL} w_L)' w_A + constant w_L' Q_{LL} w_L."""
    cov = _make_pd_cov(202, 7, factor_rank=3)
    # Inject strong positive/negative cross-covariances between locked N0/N1 and free names.
    cov = cov + np.outer([0.04, 0.03, 0.035, -0.025, 0.02, -0.02, 0.01],
                         [0.04, 0.03, 0.035, -0.025, 0.02, -0.02, 0.01])
    cov = 0.5 * (cov + cov.T)
    kw = dict(
        symbols=[f'N{i}' for i in range(7)],
        expected_gross=[0.005, -0.01, 0.024, 0.019, 0.022, 0.018, 0.012],
        covariance=cov,
        current_weights=[0.14, 0.10, 0.0, 0.05, 0.0, 0.0, 0.0],
        exposure_cap=0.68, name_cap=0.20, min_weight=0.04, max_positions=4,
        buy_cost=0.001425, sell_cost=0.004425, risk_aversion=75.0,
        locked_symbols=['N0', 'N1'],
    )
    ref_util, ref_w = _exhaustive_with_fixed(**kw)
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['weights']['N0'] == pytest.approx(0.14, abs=1e-8)
    assert plan['weights']['N1'] == pytest.approx(0.10, abs=1e-8)
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)
    got_w = np.array([plan['weights'][s] for s in kw['symbols']])
    assert np.max(np.abs(got_w - ref_w)) <= 1e-4


def test_forbidden_suspended_names_with_1e8_floor_do_not_collapse_active_diagonal():
    """Forbidden/ineligible names with 1e-8 variance floor must not drag active diagonal down."""
    active_cov = _make_pd_cov(303, 6, factor_rank=2, diag_range=(0.003, 0.006))
    n = 10
    cov = np.eye(n) * 1e-8
    cov[:6, :6] = active_cov
    # Active submatrix diagonal extraction gets large fraction of active trace despite 1e-8 forbidden block.
    q_full = cov * 75.0
    assert float(np.linalg.eigvalsh(q_full)[0]) == pytest.approx(75e-8, rel=1e-6)
    d_act = l4_portfolio._extract_active_diagonal(q_full[:6, :6])
    assert float(d_act.sum()) > 0.30 * float(np.trace(q_full[:6, :6]))

    kw = dict(
        symbols=[f'N{i}' for i in range(n)],
        expected_gross=[0.018, 0.022, 0.015, 0.026, 0.011, 0.019, 0.09, 0.08, 0.07, 0.06],
        covariance=cov,
        current_weights=[0.0] * 8 + [0.06, 0.0],
        exposure_cap=0.60, name_cap=0.20, min_weight=0.04, max_positions=3,
        buy_cost=0.001425, sell_cost=0.004425, risk_aversion=75.0,
        forbidden_buys=['N6', 'N7', 'N8', 'N9'],
        locked_symbols=['N8'],
    )
    ref_util, ref_w = _exhaustive_with_fixed(**kw)
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['weights']['N6'] == 0.0 and plan['weights']['N7'] == 0.0 and plan['weights']['N9'] == 0.0
    assert plan['weights']['N8'] == pytest.approx(0.06, abs=1e-8)
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)
    got_w = np.array([plan['weights'][s] for s in kw['symbols']])
    assert np.max(np.abs(got_w - ref_w)) <= 1e-4


def test_all_locked_feasible_and_infeasible_edge_cases():
    cov = _make_pd_cov(404, 3, factor_rank=2)
    # Feasible all-locked portfolio: singleton analytical certification.
    plan = l4_portfolio.allocate(
        symbols=['A', 'B', 'C'], expected_gross=[0.01, 0.02, -0.01], covariance=cov,
        current_weights=[0.20, 0.15, 0.0], exposure_cap=0.50, name_cap=0.25,
        min_weight=0.05, max_positions=3, buy_cost=0.001, sell_cost=0.004,
        locked_symbols=['A', 'B'], forbidden_buys=['C'], risk_aversion=50.0,
    )
    assert plan['proof']['within_tolerance']
    assert plan['weights'] == {'A': pytest.approx(0.20), 'B': pytest.approx(0.15), 'C': 0.0}
    w = np.array([0.20, 0.15, 0.0])
    expected_util = float(np.array([0.01, 0.02, -0.01]) @ w - w @ (cov * 50.0) @ w)
    assert plan['proof']['objective_utility'] == pytest.approx(expected_util, abs=1e-10)
    assert plan['proof']['absolute_objective_gap'] == pytest.approx(0.0, abs=1e-12)

    # Infeasible all-locked portfolio (locked count exceeds max_positions): must fail closed.
    with pytest.raises(ValueError, match='l4_portfolio_optimality_not_certified'):
        l4_portfolio.allocate(
            symbols=['A', 'B'], expected_gross=[0.01, 0.02], covariance=cov[:2, :2],
            current_weights=[0.20, 0.15], exposure_cap=0.50, name_cap=0.25,
            min_weight=0.05, max_positions=1, buy_cost=0.001, sell_cost=0.004,
            locked_symbols=['A', 'B'], risk_aversion=2.0,
        )


def test_only_one_buyable_stock_matches_closed_form_optimum():
    cov = _make_pd_cov(505, 5, factor_rank=2)
    kw = dict(
        symbols=['A', 'B', 'C', 'D', 'E'],
        expected_gross=[0.03, 0.05, 0.04, 0.06, 0.01],
        covariance=cov,
        current_weights=[0.0, 0.0, 0.0, 0.0, 0.10],
        exposure_cap=0.50, name_cap=0.20, min_weight=0.03, max_positions=3,
        buy_cost=0.001425, sell_cost=0.004425, risk_aversion=100.0,
        forbidden_buys=['B', 'C', 'D'], locked_symbols=['E'],
    )
    ref_util, ref_w = _exhaustive_with_fixed(**kw)
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)
    got_w = np.array([plan['weights'][s] for s in kw['symbols']])
    assert np.max(np.abs(got_w - ref_w)) <= 1e-5


@pytest.mark.parametrize('eig_floor,risk_aversion,l2_penalty', [
    (1e-11, 75.0, 0.0),   # near-singular collinear pair
    (0.0, 75.0, 0.0),     # exact singular / rank-deficient (like R0 with missingness)
    (0.0, 0.0, 0.0),      # zero risk matrix
])
def test_near_singular_singular_and_zero_risk_matrices_certify_cleanly(eig_floor, risk_aversion, l2_penalty):
    rng = np.random.default_rng(606)
    u = rng.normal(0.0, 0.04, (2, 6))
    # Force columns 0 and 1 to be identical (collinear!)
    u[:, 1] = u[:, 0]
    cov = u.T @ u + eig_floor * np.eye(6)
    cov = 0.5 * (cov + cov.T)
    kw = dict(
        symbols=[f'S{i}' for i in range(6)],
        expected_gross=[0.025, 0.020, 0.018, 0.015, 0.010, 0.005],
        covariance=cov, current_weights=[0.0] * 6,
        exposure_cap=0.50, name_cap=0.20, min_weight=0.04, max_positions=3,
        buy_cost=0.001425, sell_cost=0.004425,
        risk_aversion=risk_aversion, l2_penalty=l2_penalty,
    )
    ref_util, _ = _exhaustive_with_fixed(**kw)
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)


def test_psd_residual_check_fails_closed_and_cannot_be_removed(monkeypatch):
    """Card #1037 #2 & #6: violating Q_A - diag(d_A) >= 0 must raise immediately with zero fallback;
    removing _verify_diagonal_residual_psd must fail this test RED."""
    cov = _make_pd_cov(707, 5, factor_rank=2)
    kw = dict(
        symbols=['A', 'B', 'C', 'D', 'E'],
        expected_gross=[0.02, 0.025, 0.015, 0.018, 0.012],
        covariance=cov, current_weights=[0.0] * 5,
        exposure_cap=0.60, name_cap=0.20, min_weight=0.04, max_positions=3,
        buy_cost=0.001425, sell_cost=0.004425, risk_aversion=32.0,
    )

    # Inject an invalid diagonal bound (2x diagonal => Q_A - diag(d) has strictly negative eigenvalues).
    monkeypatch.setattr(l4_portfolio, '_extract_active_diagonal', lambda qa: np.diag(qa) * 2.0)
    with pytest.raises(ValueError, match='l4_portfolio_diagonal_bound_not_psd'):
        l4_portfolio.allocate(**kw)

    # Verify the check is genuinely enforced by _verify_diagonal_residual_psd:
    # if the check were turned into a no-op, allocate() would NOT raise l4_portfolio_diagonal_bound_not_psd.
    monkeypatch.setattr(l4_portfolio, '_verify_diagonal_residual_psd', lambda values: None)
    try:
        l4_portfolio.allocate(**kw)
    except ValueError as exc:
        assert 'l4_portfolio_diagonal_bound_not_psd' not in str(exc)


def test_locked_holdings_with_exposure_and_membership_groups_and_excluded_pairs():
    """Verify reduced linear constraints match full feasible set under all group/pair rules."""
    cov = _make_pd_cov(808, 6, factor_rank=2)
    plan = l4_portfolio.allocate(
        symbols=['A', 'B', 'C', 'D', 'E', 'F'],
        expected_gross=[0.01, 0.03, 0.028, 0.025, 0.022, 0.020],
        covariance=cov,
        current_weights=[0.12, 0.0, 0.0, 0.0, 0.0, 0.0],
        exposure_cap=0.50, name_cap=0.20, min_weight=0.04, max_positions=3,
        buy_cost=0.001425, sell_cost=0.004425, risk_aversion=32.0,
        locked_symbols=['A'],
        forbidden_buys=['F'],
        exposure_groups={'sec1': {'symbols': ['A', 'B', 'C'], 'cap': 0.25}},
        membership_groups={'cluster1': {'symbols': ['A', 'B', 'C'], 'max_count': 2}},
        excluded_pairs=[('B', 'D')],
    )
    assert plan['proof']['within_tolerance']
    assert plan['weights']['A'] == pytest.approx(0.12, abs=1e-8)
    assert plan['weights']['F'] == 0.0
    assert plan['weights']['A'] + plan['weights']['B'] + plan['weights']['C'] <= 0.25 + 1e-8
    assert sum(plan['weights'][s] > 1e-7 for s in ('A', 'B', 'C')) <= 2
    assert not (plan['weights']['B'] > 1e-7 and plan['weights']['D'] > 1e-7)


def test_capital_cap_binding_with_locked_holdings_matches_exhaustive_oracle():
    """CR r1 Must-Fix #3: rem_capital must subtract locked holdings so capital_available truly binds."""
    cov = _make_pd_cov(909, 6, factor_rank=2)
    kw = dict(
        symbols=[f'C{i}' for i in range(6)],
        expected_gross=[0.01, 0.01, 0.06, 0.055, 0.05, 0.045],
        covariance=cov,
        current_weights=[0.25, 0.20, 0.0, 0.0, 0.0, 0.0],
        exposure_cap=0.80,
        name_cap=0.25,
        min_weight=0.05,
        max_positions=5,
        buy_cost=0.005,
        sell_cost=0.005,
        risk_aversion=2.0,
        locked_symbols=['C0', 'C1'],
        capital_available=0.60,
    )
    ref_util, ref_w = _exhaustive_with_fixed(**kw)
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['weights']['C0'] == pytest.approx(0.25, abs=1e-8)
    assert plan['weights']['C1'] == pytest.approx(0.20, abs=1e-8)
    got_w = np.array([plan['weights'][s] for s in kw['symbols']])
    pos = np.maximum(got_w - np.asarray(kw['current_weights']), 0.0)
    neg = np.maximum(np.asarray(kw['current_weights']) - got_w, 0.0)
    spent = float(got_w.sum() + kw['buy_cost'] * pos.sum() + kw['sell_cost'] * neg.sum())
    assert spent == pytest.approx(0.60, abs=1e-5)
    assert float(got_w.sum()) < 0.60
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)
    assert np.max(np.abs(got_w - ref_w)) <= 1e-4


def test_psd_tolerance_and_default_time_limit_are_not_relaxed():
    """Mutation guards: PSD residual tolerance stays -1e-10 and formal time_limit default stays 30.0s."""
    assert l4_portfolio.DIAGONAL_RESIDUAL_PSD_TOL == pytest.approx(-1e-10, abs=0.0)
    with pytest.raises(ValueError, match='l4_portfolio_diagonal_bound_not_psd'):
        l4_portfolio._verify_diagonal_residual_psd(np.array([-1e-6, 0.05, 0.2]))
    assert inspect.signature(l4_portfolio.allocate).parameters['time_limit'].default == 30.0


def test_dominance_pruning_prunes_dominated_names_and_matches_exhaustive_oracle(monkeypatch):
    """Exact marginal zero-out dominance prunes provably suboptimal names with zero gap."""
    # Positive correlation matrix so cross-covariances are strictly positive.
    n = 7
    base = np.full((n, n), 0.002) + np.diag(np.linspace(0.003, 0.006, n))
    kw = dict(
        symbols=[f'D{i}' for i in range(n)],
        expected_gross=[0.020, 0.018, 0.015, -0.005, -0.008, -0.010, -0.012],
        covariance=base,
        current_weights=[0.0] * n,
        exposure_cap=0.45,
        name_cap=0.15,
        min_weight=0.04,
        max_positions=3,
        buy_cost=0.001425,
        sell_cost=0.004425,
        risk_aversion=8.0,
    )
    alive = l4_portfolio._prune_dominated_active_candidates(
        base * 8.0,
        np.asarray(kw['expected_gross'], float),
        np.full(n, kw['buy_cost']),
        np.zeros(n),
        np.full(n, kw['name_cap']),
        np.full(n, kw['min_weight']),
        np.zeros(n),
        kw['exposure_cap'],
        kw['max_positions'],
        np.zeros(n, dtype=bool),
    )
    assert list(alive[:3]) == [True, True, True]
    assert list(alive[3:]) == [False, False, False, False]

    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 1)
    ref_util, ref_w = _exhaustive_with_fixed(**kw)
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)
    got_w = np.array([plan['weights'][s] for s in kw['symbols']])
    assert np.max(np.abs(got_w - ref_w)) <= 1e-4


def test_dominance_pruning_preserves_hidden_negative_correlation_hedge_winner(monkeypatch):
    """Fail-closed optimality test: a negative-return hedge outside top-K MUST survive pruning and win."""
    n = 8
    cov = np.eye(n) * 0.03
    # Inject strong negative covariance between high-alpha H0 and negative-alpha H7 (PSD!).
    cov[0, 7] = cov[7, 0] = -0.028
    assert float(np.linalg.eigvalsh(cov)[0]) > 0.0
    kw = dict(
        symbols=[f'H{i}' for i in range(n)],
        expected_gross=[0.250, 0.010, 0.009, 0.008, 0.007, 0.006, -0.015, -0.002],
        covariance=cov,
        current_weights=[0.0] * n,
        exposure_cap=0.50,
        name_cap=0.20,
        min_weight=0.05,
        max_positions=3,
        buy_cost=0.001425,
        sell_cost=0.004425,
        risk_aversion=80.0,
    )
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 1)
    ref_util, ref_w = _exhaustive_with_fixed(**kw)
    assert ref_w[7] >= kw['min_weight'] - 1e-6, 'test setup must make negative-mu hedge H7 strictly optimal'
    plan = l4_portfolio.allocate(**kw)
    assert plan['proof']['within_tolerance']
    assert plan['weights']['H7'] >= kw['min_weight'] - 1e-6
    assert plan['proof']['objective_utility'] == pytest.approx(ref_util, abs=1e-8)
    got_w = np.array([plan['weights'][s] for s in kw['symbols']])
    assert np.max(np.abs(got_w - ref_w)) <= 1e-4


def test_dominance_pruning_preserves_locked_hedge_held_name_and_weighted_beta_band(monkeypatch):
    """Negative-mu candidates hedging a locked holding, already held, or needed for beta band must survive."""
    # (a) Locked holding hedge + currently held name with sell cost exceeding negative mu.
    cov = np.eye(6) * 0.02
    cov[0, 4] = cov[4, 0] = -0.015  # N4 hedges locked N0
    kw_a = dict(
        symbols=[f'B{i}' for i in range(6)],
        expected_gross=[0.005, 0.020, 0.015, -0.001, -0.003, -0.020],
        covariance=cov,
        current_weights=[0.20, 0.0, 0.0, 0.10, 0.0, 0.0],
        exposure_cap=0.60, name_cap=0.20, min_weight=0.05, max_positions=4,
        buy_cost=0.001425, sell_cost=0.010, risk_aversion=60.0,
        locked_symbols=['B0'],
    )
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 10_000)
    unpruned_a = l4_portfolio.allocate(**kw_a)
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 1)
    pruned_a = l4_portfolio.allocate(**kw_a)
    assert pruned_a['proof']['objective_utility'] == pytest.approx(unpruned_a['proof']['objective_utility'], abs=1e-8)
    assert pruned_a['weights'] == pytest.approx(unpruned_a['weights'], abs=1e-5)

    # (b) Weighted exposure group (average beta upper bound) requiring negative-mu low-beta stock.
    cov_b = np.full((5, 5), 0.001) + np.eye(5) * 0.004
    kw_b = dict(
        symbols=['G0', 'G1', 'G2', 'G3', 'G4'],
        expected_gross=[0.05, 0.04, -0.002, -0.015, -0.020],
        covariance=cov_b,
        current_weights=[0.0] * 5,
        exposure_cap=0.50, name_cap=0.25, min_weight=0.05, max_positions=3,
        buy_cost=0.001425, sell_cost=0.004425, risk_aversion=2.0,
        exposure_groups={
            'beta': {
                'basis': 'invested_weight',
                'loadings': {'G0': 1.8, 'G1': 1.7, 'G2': 0.2, 'G3': 1.5, 'G4': 1.6},
                'upper': 1.0,
            },
        },
    )
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 10_000)
    unpruned_b = l4_portfolio.allocate(**kw_b)
    assert unpruned_b['weights']['G2'] >= 0.05 - 1e-6, 'test setup must require low-beta negative-mu G2'
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 1)
    pruned_b = l4_portfolio.allocate(**kw_b)
    assert pruned_b['proof']['objective_utility'] == pytest.approx(unpruned_b['proof']['objective_utility'], abs=1e-8)
    assert pruned_b['weights'] == pytest.approx(unpruned_b['weights'], abs=1e-5)


def test_dominance_pruning_and_redundant_rows_on_large_pool_with_locked_holdings(monkeypatch):
    """End-to-end parity on n=90 pool with locked holdings, forbidden buys, redundant groups, and pairs."""
    rng = np.random.default_rng(1037)
    n = 90
    f = rng.uniform(0.01, 0.03, (2, n))
    cov = f.T @ f + np.diag(rng.uniform(0.003, 0.007, n))
    cov = 0.5 * (cov + cov.T)
    mu = np.concatenate([rng.uniform(0.008, 0.025, 18), rng.uniform(-0.012, -0.002, n - 18)])
    syms = [f'L{i:03d}' for i in range(n)]
    cur = np.zeros(n)
    cur[0] = 0.10
    cur[1] = 0.08
    # Redundant single-name groups (cap 0.50 > name_cap 0.15) plus one tight group.
    eg = {f'c{i}': {'symbols': [syms[i]], 'cap': 0.50} for i in range(40)}
    eg['tight'] = {'symbols': syms[:10], 'cap': 0.30}
    pairs = [(syms[i], syms[j]) for i in range(2, 40) for j in range(i + 1, min(n, i + 12))]
    kw = dict(
        symbols=syms, expected_gross=mu.tolist(), covariance=cov,
        current_weights=cur.tolist(), exposure_cap=0.55, name_cap=0.15,
        min_weight=0.04, max_positions=5, buy_cost=0.001425, sell_cost=0.004425,
        risk_aversion=8.0, locked_symbols=[syms[0], syms[1]],
        forbidden_buys=syms[-10:], exposure_groups=eg, excluded_pairs=pairs,
    )
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 64)
    pruned = l4_portfolio.allocate(**kw)
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 10_000)
    unpruned = l4_portfolio.allocate(**kw)
    assert pruned['proof']['within_tolerance']
    assert pruned['proof']['objective_utility'] == pytest.approx(unpruned['proof']['objective_utility'], abs=1e-8)
    assert pruned['weights'] == pytest.approx(unpruned['weights'], abs=1e-5)


def _heterogeneous_cap_repro_case(held: bool):
    """Exact CR r2 repro: heterogeneous per-stock caps where unit-cost greedy overestimates bound."""
    n = 65
    symbols = ['J', 'A', 'B'] + [f'P{i}' for i in range(62)]
    cov = np.eye(n) * 0.0025
    cov[0, 1] = cov[1, 0] = -0.00165
    cov[0, 2] = cov[2, 0] = -0.00160
    cov[1, 2] = cov[2, 1] = 0.00110
    mu = np.full(n, -0.01)
    mu[:3] = (0.0010, 0.0005, 0.010)
    cur = np.zeros(n)
    kw = dict(
        symbols=symbols, expected_gross=mu, covariance=cov, current_weights=cur,
        exposure_cap=0.45, name_cap=0.15, min_weight=0.03, max_positions=2,
        buy_cost=0.0014, sell_cost=0.0044, risk_aversion=2.0,
    )
    if held:
        cur[1] = 0.04
        mu[1] = -0.02
        kw['forbidden_buys'] = ['A']
    else:
        kw['name_caps'] = {'A': 0.03}
    return kw


@pytest.mark.parametrize('held', [False, True])
def test_heterogeneous_caps_pruned_equals_unpruned(monkeypatch, held):
    """CR r2 repro #1/#2: heterogeneous name caps and held forbidden_buys never mis-prune optimal J."""
    pruned = l4_portfolio.allocate(**_heterogeneous_cap_repro_case(held))
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 10**9)
    unpruned = l4_portfolio.allocate(**_heterogeneous_cap_repro_case(held))
    assert abs(pruned['proof']['objective_utility'] - unpruned['proof']['objective_utility']) <= 2e-8
    assert unpruned['weights']['J'] > 0.03 and pruned['weights']['J'] > 0.03


def test_factor_box_contains_every_feasible_point():
    """CR r2 repro #3: _tight_factor_bounds must enclose all feasible points under unequal caps."""
    f = np.array([[1.0, 0.9], [-1.0, -0.9]])
    u = np.array([0.03, 0.15])
    lo, hi = l4_portfolio._tight_factor_bounds(f, np.zeros(2), u, 0.45, 1)
    y = f @ np.array([0.0, 0.15])
    assert (y <= hi).all() and (y >= lo).all()
    assert hi[0] == pytest.approx(0.135, abs=1e-4)
    assert lo[1] == pytest.approx(-0.135, abs=1e-4)


def test_randomized_heterogeneous_caps_pruned_lifted_fixed_matches_exact_reference(monkeypatch):
    """CR r2 Required #3: 120 seeded small-scale cases with unequal caps, pruning threshold=1,
    lifting on round 1, and LP dual fixing active, vs unpruned + unlifted + unfixed exact reference."""
    rng = np.random.default_rng(20261230)
    for case_id in range(120):
        n = int(rng.integers(5, 9))
        k_fac = int(rng.integers(2, 5))
        loadings = rng.normal(0.0, 0.045, (k_fac, n))
        idio = rng.uniform(0.001, 0.006, n)
        cov = loadings.T @ loadings + np.diag(idio)
        cov = 0.5 * (cov + cov.T)
        mu = rng.normal(0.002, 0.015, n)
        syms = [f'R{i}' for i in range(n)]
        name_cap = float(rng.choice([0.15, 0.20, 0.25]))
        min_weight = 0.03
        exposure_cap = float(rng.choice([0.30, 0.45, 0.60]))
        max_positions = int(rng.integers(2, min(n, 5) + 1))
        risk_aversion = float(rng.choice([2.0, 8.0, 32.0, 75.0]))

        # Heterogeneous per-stock caps via name_caps and held forbidden_buys / locked_symbols
        cur = np.zeros(n)
        name_caps = {}
        forbidden = []
        locked = []
        n_capped = int(rng.integers(1, max(2, n // 2)))
        for idx in rng.choice(n, n_capped, replace=False):
            name_caps[syms[idx]] = float(rng.uniform(min_weight, name_cap))
        if case_id % 3 == 0:
            held_idx = int(rng.integers(0, n))
            cur[held_idx] = float(rng.uniform(min_weight, name_caps.get(syms[held_idx], name_cap)))
            forbidden.append(syms[held_idx])
        elif case_id % 5 == 0:
            lk_idx = int(rng.integers(0, n))
            cur[lk_idx] = float(rng.uniform(min_weight, min(0.10, name_caps.get(syms[lk_idx], name_cap))))
            locked.append(syms[lk_idx])

        kw = dict(
            symbols=syms, expected_gross=mu.tolist(), covariance=cov,
            current_weights=cur.tolist(), exposure_cap=exposure_cap,
            name_cap=name_cap, min_weight=min_weight, max_positions=max_positions,
            buy_cost=0.0014, sell_cost=0.0044, risk_aversion=risk_aversion,
            name_caps=name_caps, forbidden_buys=forbidden, locked_symbols=locked,
        )

        # Full optimization stack active immediately
        monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 1)
        monkeypatch.setattr(l4_portfolio, 'LIFT_AFTER_ROUNDS', 1)
        monkeypatch.setattr(l4_portfolio, 'LP_DUAL_FIX_MIN_ACTIVE', 4)
        monkeypatch.setattr(l4_portfolio, 'LP_DUAL_FIX_ROUND', 1)
        monkeypatch.setattr(l4_portfolio, 'LP_DUAL_FIX_MIN_PRUNED', 1)
        got = l4_portfolio.allocate(**kw)

        # Unpruned + unlifted + unfixed exact reference
        monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 10**9)
        monkeypatch.setattr(l4_portfolio, 'LIFT_AFTER_ROUNDS', 10**9)
        monkeypatch.setattr(l4_portfolio, 'LP_DUAL_FIX_MIN_ACTIVE', 10**9)
        ref = l4_portfolio.allocate(**kw)

        assert got['proof']['within_tolerance'], f'case {case_id} not certified'
        assert abs(got['proof']['objective_utility'] - ref['proof']['objective_utility']) <= 2e-8, (
            f'case {case_id} objective mismatch: {got["proof"]["objective_utility"]} vs {ref["proof"]["objective_utility"]}'
        )


def test_dominance_pruning_mutation_guards_margin_companions_diag_and_exposure(monkeypatch):
    """CR r2 Required #3: directly guard against mutations p1 (negative margin),
    p6 (missing 1 companion), p7 (diagonal using upper_a), and p10 (exposure slack halved)."""
    # p1 guard: margin must be strictly positive, and a slightly negative marg_lb (-5e-4) must survive.
    assert l4_portfolio.DOMINANCE_PRUNE_MARGIN > 0.0
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 1)

    cov_p1 = np.eye(3) * 0.001
    # For J0 at w=0.03, Q_00*0.03 = 2*0.001*0.03 = 6e-5; entry=0.0014; mu=0.00196 => marg_lb = -5e-4 < 0
    kw_p1 = dict(
        symbols=['J0', 'P1', 'P2'],
        expected_gross=[0.00196, -0.02, -0.02],
        covariance=cov_p1, current_weights=[0.0, 0.0, 0.0],
        exposure_cap=0.45, name_cap=0.15, min_weight=0.03, max_positions=2,
        buy_cost=0.0014, sell_cost=0.0044, risk_aversion=2.0,
    )
    res_p1 = l4_portfolio.allocate(**kw_p1)
    assert res_p1['weights']['J0'] >= 0.03 - 1e-6

    # p6 guard (missing 1 companion): max_positions=3 so J needs BOTH A and B (2 companions!)
    cov_p6 = np.eye(5) * 0.01
    cov_p6[0, 1] = cov_p6[1, 0] = -0.0065
    cov_p6[0, 2] = cov_p6[2, 0] = -0.0065
    cov_p6[1, 2] = cov_p6[2, 1] = 0.0020
    assert float(np.linalg.eigvalsh(cov_p6)[0]) > 0.0
    # At ra=10, Q=10*cov: Q_00*0.03=0.003, entry=0.0014, mu_0=-0.015 => diag+entry-mu = +0.0194.
    # Each companion gives 2*(-0.065)*0.15 = -0.0195? Wait: tune so 1 companion gives -0.013 (>0 -> pruned if p6!)
    # while 2 companions give -0.026 (<0 -> survives!).
    # 2 * Q_01 * 0.10 = 2 * (-0.065) * 0.10 = -0.0130. With mu_0 = -0.014, diag+entry-mu = 0.003+0.0014+0.014 = +0.0184.
    # 1 companion: +0.0184 - 0.0130 = +0.0054 > 0 (pruned under p6!). 2 companions: +0.0184 - 0.0260 = -0.0076 < 0 (survives!).
    kw_p6 = dict(
        symbols=['J', 'A', 'B', 'P1', 'P2'],
        expected_gross=[-0.014, 0.20, 0.20, -0.05, -0.05],
        covariance=cov_p6, current_weights=[0.0] * 5,
        exposure_cap=0.50, name_cap=0.10, min_weight=0.03, max_positions=3,
        buy_cost=0.0014, sell_cost=0.0044, risk_aversion=10.0,
    )
    alive_p6 = l4_portfolio._prune_dominated_active_candidates(
        cov_p6 * 10.0, np.asarray(kw_p6['expected_gross'], float), np.full(5, 0.0014),
        np.zeros(5), np.full(5, 0.10), np.full(5, 0.03), np.zeros(5),
        0.50, 3, np.zeros(5, dtype=bool),
    )
    assert alive_p6[0], 'p6 guard: J needing 2 companions must survive pruning'
    res_p6 = l4_portfolio.allocate(**kw_p6)
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 10**9)
    ref_p6 = l4_portfolio.allocate(**kw_p6)
    assert ref_p6['weights']['J'] >= 0.03 - 1e-6
    assert abs(res_p6['proof']['objective_utility'] - ref_p6['proof']['objective_utility']) <= 2e-8

    # p7 guard (diagonal using upper_a instead of minima_a):
    # At ra=50, Q_00 = 50*0.02 = 1.0. minima=0.03 => Q_00*0.03 = 0.030; upper=0.20 => Q_00*0.20 = 0.200.
    # With mu_0 = 0.05, entry = 0.0014: true marg_lb = 0.030 + 0.0014 - 0.05 = -0.0186 < 0 (optimal at w~0.03!),
    # whereas buggy upper_a gives 0.200 + 0.0014 - 0.05 = +0.1514 > 0 (falsely prunes J!).
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 1)
    cov_p7 = np.eye(4) * 0.02
    kw_p7 = dict(
        symbols=['J', 'P1', 'P2', 'P3'],
        expected_gross=[0.05, -0.02, -0.02, -0.02],
        covariance=cov_p7, current_weights=[0.0] * 4,
        exposure_cap=0.50, name_cap=0.20, min_weight=0.03, max_positions=2,
        buy_cost=0.0014, sell_cost=0.0044, risk_aversion=50.0,
    )
    res_p7 = l4_portfolio.allocate(**kw_p7)
    assert res_p7['weights']['J'] >= 0.03 - 1e-6

    # p10 guard (exposure slack halved):
    # exposure_cap=0.60, name_cap=0.55, minima=0.03, max_positions=2.
    # Companion A can take up to min(0.55, 0.60 - 0.03) = 0.55 (true cap_e=0.57),
    # whereas halved slack gives 0.5*0.60 - 0.03 = 0.27.
    # At ra=10, Q_00=0.10, Q_01=-0.08 => diag+entry-mu = 0.003 + 0.0014 + 0.06 = 0.0644.
    # True 1 companion: 2*(-0.08)*0.55 = -0.088 => marg_lb = -0.0236 < 0 (survives and wins!).
    # Halved slack: 2*(-0.08)*0.27 = -0.0432 => marg_lb = +0.0212 > 0 (falsely prunes J!).
    cov_p10 = np.eye(4) * 0.01
    cov_p10[0, 1] = cov_p10[1, 0] = -0.008
    assert float(np.linalg.eigvalsh(cov_p10)[0]) > 0.0
    kw_p10 = dict(
        symbols=['J', 'A', 'P1', 'P2'],
        expected_gross=[-0.06, 0.25, -0.05, -0.05],
        covariance=cov_p10, current_weights=[0.0] * 4,
        exposure_cap=0.60, name_cap=0.55, min_weight=0.03, max_positions=2,
        buy_cost=0.0014, sell_cost=0.0044, risk_aversion=10.0,
    )
    res_p10 = l4_portfolio.allocate(**kw_p10)
    monkeypatch.setattr(l4_portfolio, 'DOMINANCE_PRUNE_MIN_ACTIVE', 10**9)
    ref_p10 = l4_portfolio.allocate(**kw_p10)
    assert ref_p10['weights']['J'] >= 0.03 - 1e-6
    assert abs(res_p10['proof']['objective_utility'] - ref_p10['proof']['objective_utility']) <= 2e-8


def test_large_pool_pruning_reduces_active_candidate_count_deterministically(monkeypatch):
    """CR r2 Required #3 (p11 guard): verify large-pool dominance pruning genuinely shrinks
    active candidate count before diagonal extraction (asserts count, NOT wall-clock seconds)."""
    rng = np.random.default_rng(10373)
    n = 120
    loadings = rng.uniform(0.015, 0.035, (2, n))
    cov = loadings.T @ loadings + np.diag(rng.uniform(0.003, 0.006, n))
    cov = 0.5 * (cov + cov.T)
    mu = np.concatenate([rng.uniform(0.010, 0.025, 15), rng.uniform(-0.015, -0.003, n - 15)])
    syms = [f'M{i:03d}' for i in range(n)]
    kw = dict(
        symbols=syms, expected_gross=mu.tolist(), covariance=cov,
        current_weights=[0.0] * n, exposure_cap=0.50, name_cap=0.15,
        min_weight=0.03, max_positions=5, buy_cost=0.001425, sell_cost=0.004425,
        risk_aversion=8.0,
    )

    seen_active_sizes = []
    orig_extract = l4_portfolio._extract_active_diagonal

    def spy_extract(q_active, *args, **kwargs):
        seen_active_sizes.append(int(q_active.shape[0]))
        return orig_extract(q_active, *args, **kwargs)

    monkeypatch.setattr(l4_portfolio, '_extract_active_diagonal', spy_extract)
    res = l4_portfolio.allocate(**kw)
    assert res['proof']['within_tolerance']
    assert len(seen_active_sizes) >= 1
    assert seen_active_sizes[0] < 30, (
        f'Expected dominance pruning to shrink active candidates from {n} to <30, got {seen_active_sizes[0]}'
    )


def test_lp_dual_fixing_shrinks_positive_alpha_pool_with_exact_parity(monkeypatch):
    """Verify zero-trust LP dual fixing shrinks active candidates on a positive-mu pool
    while matching the unfixed exact reference within tolerance."""
    rng = np.random.default_rng(10374)
    n = 75
    f = rng.normal(0.0, 0.025, (4, n))
    cov = f.T @ f + np.diag(rng.uniform(0.003, 0.007, n))
    cov = 0.5 * (cov + cov.T)
    mu = rng.normal(0.005, 0.009, n)
    kw = dict(
        symbols=[f'D{i:03d}' for i in range(n)], expected_gross=mu.tolist(), covariance=cov,
        current_weights=[0.0] * n, exposure_cap=0.60, name_cap=0.15,
        min_weight=0.03, max_positions=6, buy_cost=0.001425, sell_cost=0.004425,
        risk_aversion=75.0,
    )

    sizes = []
    orig_extract = l4_portfolio._extract_active_diagonal

    def spy_extract(q_active, *args, **kwargs):
        sizes.append(int(q_active.shape[0]))
        return orig_extract(q_active, *args, **kwargs)

    monkeypatch.setattr(l4_portfolio, '_extract_active_diagonal', spy_extract)
    got = l4_portfolio.allocate(**kw)
    assert got['proof']['within_tolerance']
    assert len(sizes) >= 2 and sizes[-1] < sizes[0], (
        f'Expected LP dual fixing to shrink active pool after initial peel, got {sizes}'
    )

    monkeypatch.setattr(l4_portfolio, '_extract_active_diagonal', orig_extract)
    monkeypatch.setattr(l4_portfolio, 'LP_DUAL_FIX_MIN_ACTIVE', 10**9)
    ref = l4_portfolio.allocate(**kw)
    assert abs(got['proof']['objective_utility'] - ref['proof']['objective_utility']) <= 2e-8


def test_r1_solve_time_certified_capability_marker_contract():
    """CR r2 Required #5 & SA Ruling #1: verify top-level bool True marker matching PR #1012 r4."""
    assert getattr(l4_portfolio, 'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1', None) is True

    # Mirror tools/activate_l4_policy.py:controller_portfolio_has_r1_solver_fix AST contract.
    src_path = Path(l4_portfolio.__file__)
    tree = ast.parse(src_path.read_text(encoding='utf-8'))
    marker_value = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == 'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1':
                    marker_value = node.value.value if isinstance(node.value, ast.Constant) else None
        elif isinstance(node, ast.AnnAssign):
            if isinstance(node.target, ast.Name) and node.target.id == 'L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1':
                marker_value = node.value.value if isinstance(node.value, ast.Constant) else None
    assert marker_value is True
