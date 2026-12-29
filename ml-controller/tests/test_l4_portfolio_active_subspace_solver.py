"""Card #1037: Active-subspace reduction, iterative precision-scaled diagonal bound,
fail-closed PSD verification, and edge-case parity tests for l4_portfolio.allocate.

Synthetic instances only (zero production tickers or sealed-period returns).
"""
from itertools import combinations
import numpy as np
import pytest
from scipy.optimize import Bounds, LinearConstraint, minimize

from services import l4_portfolio


def _exhaustive_with_fixed(
    *, symbols, expected_gross, covariance, current_weights,
    exposure_cap, name_cap, min_weight, max_positions,
    buy_cost, sell_cost, risk_aversion=2., l2_penalty=0.,
    locked_symbols=(), forbidden_buys=(),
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
                        and w0.sum() + buy_cost * pos.sum() + sell_cost * neg.sum() <= 1. + 1e-9):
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
                1.0 - float(fixed_vec.sum()) - inactive_sell_cost,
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
                        and w_cand.sum() + buy_cost * pos.sum() + sell_cost * neg.sum() <= 1. + 1e-7):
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
