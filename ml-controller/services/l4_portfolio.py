"""Signed full-pool mean/variance allocation with explicit discrete limits.

MILP outer approximation certifies the convex quadratic objective globally.
No ranking preselection. A timeout or unproven solution cannot authorize trades.
"""
from __future__ import annotations

import math
import time
import numpy as np
from scipy.linalg import solve_triangular
from scipy.optimize import Bounds, LinearConstraint, linprog, milp
from scipy.sparse import csc_matrix, eye, hstack, vstack
from services.l4_quadratic_refinement import refine
from services.l4_numeric_contract import WEIGHT_SUPPORT
from services.l4_excluded_pairs import encode_excluded_pairs_v2

# Capability marker checked via AST by tools/activate_l4_policy.py (PR #1012 / Card #1031)
# before permitting forward activation of R1 (`constant_correlation_lw_v1`).
L4_PORTFOLIO_R1_SOLVE_TIME_CERTIFIED_V1 = True

# Outer-approximation engineering constants (solver numerics, not trading parameters):
# static perspective cuts per name, leading eigen-directions lifted, static tangents
# per lifted direction across its feasible range, and round thresholds for lifting.
PERSPECTIVE_ANCHORS = 8
FACTOR_RANK = 50
SECOND_FACTOR_RANK = 100
FACTOR_ANCHORS = 4
LIFT_AFTER_ROUNDS = 10
SECOND_LIFT_AFTER_ROUNDS = 15
DIAGONAL_PEEL_MAX_ITERS = 15
DIAGONAL_PEEL_STEP_ETA = 0.85
DIAGONAL_RESIDUAL_PSD_TOL = -1e-10
DOMINANCE_PRUNE_MIN_ACTIVE = 64
DOMINANCE_PRUNE_MARGIN = 1e-10
LP_DUAL_FIX_MIN_ACTIVE = 64
LP_DUAL_FIX_ROUND = 5
LP_DUAL_FIX_MIN_PRUNED = 8
LP_DUAL_FIX_MARGIN = 1e-6


def _knapsack_linear_upper_bound(coeffs, du, must_mask, cap_e, k_add):
    """Exact provably valid upper bound on sum(coeffs * delta) subject to:
    0 <= delta <= du, sum(delta) <= cap_e, |{i not in must_mask : delta[i] > 0}| <= k_add.

    Computes two provably valid relaxations and returns the tighter (smaller) one:
      1. Cardinality-only bound: each candidate contributes at most coeffs[i] * min(du[i], cap_e);
         include all positive must_mask candidates plus the top k_add free candidates.
      2. Exposure-only bound: fractional knapsack over eligible positive candidates filling cap_e
         in descending order of coeffs[i] without cardinality limit.
    When all caps du[i] are equal, min(card_bound, exp_bound) matches the exact greedy bound.
    """
    if cap_e <= 0.0:
        return 0.0
    pos_mask = (coeffs > 0.0) & (du > 0.0)
    if k_add <= 0:
        pos_mask &= must_mask
    pos_idx = np.flatnonzero(pos_mask)
    if not len(pos_idx):
        return 0.0

    # 1. Cardinality-only valid upper bound.
    eff_du = np.minimum(du[pos_idx], cap_e)
    contrib = coeffs[pos_idx] * eff_du
    pos_must = must_mask[pos_idx]
    card_bound = float(contrib[pos_must].sum()) if np.any(pos_must) else 0.0
    if k_add > 0:
        free_contrib = contrib[~pos_must]
        if len(free_contrib) <= k_add:
            card_bound += float(free_contrib.sum())
        else:
            part = np.partition(free_contrib, len(free_contrib) - k_add)
            card_bound += float(part[-k_add:].sum())

    # 2. Exposure-only valid upper bound (continuous fractional knapsack).
    order = pos_idx[np.argsort(-coeffs[pos_idx])]
    rem_e = float(cap_e)
    exp_bound = 0.0
    for idx in order:
        if rem_e <= 0.0:
            break
        take = min(float(du[idx]), rem_e)
        exp_bound += float(coeffs[idx]) * take
        rem_e -= take

    return min(card_bound, exp_bound)


def _prune_dominated_active_candidates(
    q_aa, mu_a, entry_a, lower_a, upper_a, minima_a, current_a,
    rem_exposure, rem_count_cap, neg_group_a, *, tolerance=1e-8,
):
    """Exact iterative marginal zero-out dominance pruning on the active subspace.

    For any active candidate j with lower_a[j] == 0, current_a[j] == 0, and
    non-negative linear coefficients in every exposure/weighted group constraint
    (not neg_group_a[j]), replacing any feasible portfolio w (with w_j > 0) by
    w' = w - w_j e_j remains strictly feasible across all bounds, exposure,
    cardinality, capital, membership, excluded-pair, and group constraints.
    The exact objective increase of holding j is:
      f(w) - f(w') = w_j * (Q_{AA,jj} w_j + 2 * sum_{i != j} Q_{AA,ji} w_i - mu_a[j] + entry_a[j]).
    Lower-bounding Q_{AA,jj} w_j via minima_a[j] (or upper_a[j] if Q_{AA,jj} < 0)
    and 2 * sum_{i != j} Q_{AA,ji} w_i via the tighter of the provably valid
    cardinality-only and exposure-only bounds over surviving active candidates
    proves f(w) > f(w') strictly whenever the lower bound exceeds
    DOMINANCE_PRUNE_MARGIN > 0, certifying w_j = z_j = 0 in every optimal
    portfolio without relaxation gap or preselection.
    """
    m = len(mu_a)
    if m == 0:
        return np.zeros(0, dtype=bool)
    alive = np.ones(m, dtype=bool)
    rem_k = int(math.ceil(float(rem_count_cap) - 1e-9))
    while True:
        alive_idx = np.flatnonzero(alive)
        k_alive = len(alive_idx)
        if not k_alive:
            break
        q_sub = q_aa[np.ix_(alive_idx, alive_idx)]
        la_s = lower_a[alive_idx]
        ua_s = upper_a[alive_idx]
        du_s = np.maximum(0.0, ua_s - la_s)
        base_e = float(la_s.sum())
        must_mask = la_s > WEIGHT_SUPPORT
        must_k = int(must_mask.sum())
        k_add = max(0, rem_k - 1 - must_k)
        pruned_any = False
        for loc, j in enumerate(alive_idx):
            if lower_a[j] > 0.0 or current_a[j] > 0.0 or neg_group_a[j]:
                continue
            cap_e = max(0.0, float(rem_exposure) - float(minima_a[j]) - base_e + 2.0 * float(tolerance))
            row = 2.0 * q_sub[loc]
            g_lo = float(row @ la_s) - float(row[loc] * la_s[loc])
            neg_coeffs = -row
            neg_coeffs[loc] = 0.0
            g_lo -= _knapsack_linear_upper_bound(neg_coeffs, du_s, must_mask, cap_e, k_add)
            q_jj = float(q_sub[loc, loc])
            diag_term = q_jj * (
                max(0.0, float(minima_a[j]) - float(tolerance))
                if q_jj >= 0.0 else float(upper_a[j])
            )
            marg_lb = diag_term + g_lo - float(mu_a[j]) + float(entry_a[j])
            if math.isfinite(marg_lb) and marg_lb > DOMINANCE_PRUNE_MARGIN:
                alive[j] = False
                pruned_any = True
        if not pruned_any:
            break
    return alive


def _extract_active_diagonal(q_active, *, max_iters=DIAGONAL_PEEL_MAX_ITERS, step_eta=DIAGONAL_PEEL_STEP_ETA):
    """Extract a provably PSD heterogeneous diagonal lower bound d >= 0 with Q_A - diag(d) >= 0.

    Uses iterative precision-scaled diagonal peeling: at each step on residual R > 0,
    let s_i = min(1 / (R^{-1})_{ii}, R_{ii}) > 0, S = diag(s), and
    alpha = lambda_min(S^{-1/2} R S^{-1/2}) >= 0. Then for any eta in (0, 1),
    R - diag(eta * alpha * s) = S^{1/2} (S^{-1/2} R S^{-1/2} - eta * alpha * I) S^{1/2} > 0.
    Each update is accepted only if Cholesky succeeds on the resulting residual, and a final
    (1 - 1e-9) convex-combination shrink preserves strict PSD against rounding.
    """
    m = q_active.shape[0]
    if m == 0:
        return np.zeros(0, dtype=float)
    qa = 0.5 * (q_active + q_active.T)
    dq = np.diag(qa)
    scale = float(np.max(dq))
    if not math.isfinite(scale) or scale <= 0.0:
        return np.zeros(m, dtype=float)
    d = np.zeros(m, dtype=float)
    rem = qa.copy()
    eye_m = np.eye(m, dtype=float)
    try:
        chol = np.linalg.cholesky(rem)
    except np.linalg.LinAlgError:
        return np.zeros(m, dtype=float)
    for it in range(max_iters):
        try:
            linv = solve_triangular(chol, eye_m, lower=True, check_finite=False)
        except np.linalg.LinAlgError:
            break
        inv_diag = np.sum(linv * linv, axis=0)
        if not np.isfinite(inv_diag).all() or (inv_diag <= 0.0).any():
            break
        s = np.minimum(1.0 / inv_diag, np.maximum(np.diag(rem), 0.0))
        if not np.isfinite(s).all() or float(np.max(s)) <= 1e-14 * scale or (s <= 0.0).any():
            break
        inv_sqrt_s = 1.0 / np.sqrt(s)
        scaled = (rem * inv_sqrt_s[:, None]) * inv_sqrt_s[None, :]
        scaled = 0.5 * (scaled + scaled.T)
        alpha = float(np.linalg.eigvalsh(scaled)[0])
        if not math.isfinite(alpha) or alpha <= 1e-12:
            break
        eta = step_eta if it < max_iters - 1 else (1.0 - 1e-7)
        delta = (alpha * eta) * s
        if float(np.sum(delta)) <= 1e-12 * scale:
            break
        d_next = d + delta
        rem_next = qa - np.diag(d_next)
        rem_next = 0.5 * (rem_next + rem_next.T)
        try:
            chol = np.linalg.cholesky(rem_next)
        except np.linalg.LinAlgError:
            break
        d = d_next
        rem = rem_next
    return np.maximum(0.0, d * (1.0 - 1e-9))


def _dual_verified_lp_fix(
    model, m, lower_a, minima_a, current_a, fixed_objective, best_value,
    *, tolerance=1e-8, margin=LP_DUAL_FIX_MARGIN,
):
    """Exact zero-trust LP-duality reduced-cost fixing on the current outer approximation.

    Solves the continuous LP relaxation (presolve=False) of the current valid outer
    approximation, independently repairs any IEEE-754 rounding on unbounded-above
    epigraph dual rows so strict dual feasibility holds (y_ub <= 0 and r_k >= 0 for
    every column with ub_k = +inf), and directly evaluates the exact Lagrangian dual
    lower bound D without trusting solver objective values. For any candidate j with
    lower_a[j] == 0 and current_a[j] == 0, activating z_j = 1 enforces z_j >= 1,
    w_j >= max(0, minima_a[j] - tolerance), and pos_j >= max(0, minima_a[j] - tolerance),
    yielding the provably valid lower bound:
      lb_on[j] = (D + max(0, r_{z_j}) + (max(0, r_{w_j}) + max(0, r_{pos_j})) * m_safe[j]) / 10000 + fixed_objective.
    Any candidate with lb_on[j] > best_value + margin is mathematically certified to
    have z_j = w_j = 0 in every optimal portfolio (within margin). Fail-closed: any
    numerical or dual-feasibility anomaly returns all-True (zero candidates pruned).
    """
    keep = np.ones(m, dtype=bool)
    if not math.isfinite(best_value) or m == 0:
        return keep, math.inf
    A = model['matrix'].tocsc()
    lb_c, ub_c = model['lhs'], model['rhs']
    eq_mask = np.isfinite(lb_c) & np.isfinite(ub_c) & (np.abs(ub_c - lb_c) <= 1e-12)
    ub_mask = (~eq_mask) & np.isfinite(ub_c)
    lb_mask = (~eq_mask) & np.isfinite(lb_c)
    A_eq = A[eq_mask] if eq_mask.any() else None
    b_eq = ub_c[eq_mask] if eq_mask.any() else None
    A_ub_list, b_ub_list = [], []
    if ub_mask.any():
        A_ub_list.append(A[ub_mask])
        b_ub_list.append(ub_c[ub_mask])
    if lb_mask.any():
        A_ub_list.append(-A[lb_mask])
        b_ub_list.append(-lb_c[lb_mask])
    A_ub = vstack(A_ub_list, format='csc') if A_ub_list else None
    b_ub = np.concatenate(b_ub_list) if b_ub_list else None

    c = np.asarray(model['objective'], float) * 10000.0
    lb = np.asarray(model['bounds'].lb, float)
    ub = np.asarray(model['bounds'].ub, float)
    try:
        lp = linprog(
            c, A_ub=A_ub, b_ub=b_ub, A_eq=A_eq, b_eq=b_eq,
            bounds=list(zip(lb, ub)), method='highs', options={'presolve': False},
        )
    except Exception:
        return keep, math.inf
    if not lp.success:
        return keep, math.inf
    y_ub = None
    if A_ub is not None:
        if lp.ineqlin is None or lp.ineqlin.marginals is None:
            return keep, math.inf
        y_ub = np.minimum(0.0, np.asarray(lp.ineqlin.marginals, float)).copy()
        if not np.isfinite(y_ub).all():
            return keep, math.inf
    y_eq = None
    if A_eq is not None:
        if lp.eqlin is None or lp.eqlin.marginals is None:
            return keep, math.inf
        y_eq = np.asarray(lp.eqlin.marginals, float).copy()
        if not np.isfinite(y_eq).all():
            return keep, math.inf

    # Repair tiny floating-point overshoot on disjoint epigraph cut rows (ub = +inf)
    # so strict dual feasibility r_k >= 0 holds in IEEE-754 arithmetic.
    if A_ub is not None:
        r_chk = c - A_ub.T @ y_ub - (A_eq.T @ y_eq if A_eq is not None else 0.0)
        inf_ub_cols = np.flatnonzero(~np.isfinite(ub) & (r_chk < 0.0))
        if len(inf_ub_cols):
            A_ub_csc = A_ub.tocsc()
            for col in inf_ub_cols:
                if c[col] <= 0.0:
                    return keep, math.inf
                start, end = A_ub_csc.indptr[col], A_ub_csc.indptr[col + 1]
                rows = A_ub_csc.indices[start:end]
                vals = A_ub_csc.data[start:end]
                neg_m = vals < 0.0
                if not np.any(neg_m):
                    return keep, math.inf
                pos_sum = float(np.dot(vals[neg_m], y_ub[rows[neg_m]]))
                if pos_sum > c[col]:
                    y_ub[rows[neg_m]] *= (c[col] / pos_sum) * (1.0 - 1e-10)

    r = c.copy()
    dual_const = 0.0
    if A_ub is not None:
        r = r - A_ub.T @ y_ub
        dual_const += float(b_ub @ y_ub)
    if A_eq is not None:
        r = r - A_eq.T @ y_eq
        dual_const += float(b_eq @ y_eq)

    pos_r = r > 0.0
    neg_r = r < 0.0
    if np.any(pos_r & ~np.isfinite(lb)) or np.any(neg_r & ~np.isfinite(ub)):
        return keep, math.inf

    dual_obj = dual_const
    if pos_r.any():
        dual_obj += float(r[pos_r] @ lb[pos_r])
    if neg_r.any():
        dual_obj += float(r[neg_r] @ ub[neg_r])
    if not math.isfinite(dual_obj):
        return keep, math.inf

    rc_w = np.maximum(0.0, r[:m])
    rc_z = np.maximum(0.0, r[m:2 * m])
    rc_pos = np.maximum(0.0, r[2 * m:3 * m])
    m_safe = np.maximum(0.0, minima_a - float(tolerance))
    lb_on = (dual_obj + rc_z + (rc_w + rc_pos) * m_safe) / 10000.0 + fixed_objective

    eligible = (lower_a <= 0.0) & (current_a <= 0.0)
    eff_margin = max(float(margin), 100.0 * float(tolerance))
    prune = eligible & np.isfinite(lb_on) & (lb_on > best_value + eff_margin)
    if not prune.any():
        return keep, math.inf
    keep = ~prune
    return keep, float(np.min(lb_on[prune]))


def _verify_diagonal_residual_psd(residual_eigenvalues):
    """Fail-closed PSD verification on Q_A - diag(d_A). Never fall back on violation."""
    if len(residual_eigenvalues):
        min_ev = float(residual_eigenvalues[0])
        if not math.isfinite(min_ev) or min_ev < DIAGONAL_RESIDUAL_PSD_TOL:
            raise ValueError('l4_portfolio_diagonal_bound_not_psd')


def _tight_factor_bounds(factor, lower_a, upper_a, rem_exposure, rem_count_cap):
    """Exact valid bounds on y = factor @ w_A under l_A <= w_A <= u_A, sum(w_A) <= E_A, |supp| <= K_A."""
    k = factor.shape[0]
    y_low = np.zeros(k, dtype=float)
    y_high = np.zeros(k, dtype=float)
    base_e = float(lower_a.sum())
    cap_e = max(0.0, float(rem_exposure) - base_e)
    du = np.maximum(0.0, upper_a - lower_a)
    must_mask = lower_a > WEIGHT_SUPPORT
    rem_k = int(math.ceil(float(rem_count_cap) - 1e-9))
    k_add = max(0, rem_k - int(must_mask.sum()))
    for j in range(k):
        row = factor[j]
        base_val = float(row @ lower_a)
        hi = base_val + _knapsack_linear_upper_bound(row, du, must_mask, cap_e, k_add)
        lo = base_val - _knapsack_linear_upper_bound(-row, du, must_mask, cap_e, k_add)
        pad = 1e-6 * max(1.0, hi - lo)
        y_low[j] = lo - pad
        y_high[j] = hi + pad
    return y_low, y_high


def allocate(*, symbols, expected_gross, covariance, current_weights,
             exposure_cap, name_cap, min_weight, max_positions,
             buy_cost, sell_cost, locked_symbols=(), forbidden_buys=(),
             capital_available=1., risk_aversion=2., name_caps=None, exposure_groups=None,
             alpha_strength=1., turnover_penalty=0., turnover_pressure=None, l2_penalty=0.,
             membership_groups=None, excluded_pairs=(), trade_uncertainty=None,
             buy_cost_adjustments=None, sell_cost_adjustments=None,
             objective_costs=None, tolerance=1e-8, time_limit=30.):
    n = len(symbols)
    if len(set(symbols)) != n:
        raise ValueError('l4_portfolio_symbols_invalid')
    gross = np.asarray(expected_gross, float)
    pressure = np.zeros(n) if turnover_pressure is None else np.asarray(turnover_pressure, float)
    if (pressure.shape != (n,) or not np.isfinite(pressure).all() or (pressure < 0).any()
            or any(not math.isfinite(v) or v < 0 for v in (alpha_strength,turnover_penalty,l2_penalty))):
        raise ValueError('l4_portfolio_utility_parameters_invalid')
    mu = gross * alpha_strength - turnover_penalty * pressure
    risk_matrix = np.asarray(covariance, float) * float(risk_aversion)
    q = risk_matrix + l2_penalty * np.eye(n)
    current = np.asarray(current_weights, float)
    uncertainty=np.zeros(n) if trade_uncertainty is None else np.asarray(trade_uncertainty,float)
    if uncertainty.shape!=(n,) or not np.isfinite(uncertainty).all() or (uncertainty<0).any():
        raise ValueError('l4_trade_uncertainty_invalid')
    additional_buy=np.zeros(n) if buy_cost_adjustments is None else np.asarray(buy_cost_adjustments,float)
    additional_sell=np.zeros(n) if sell_cost_adjustments is None else np.asarray(sell_cost_adjustments,float)
    if any(v.shape!=(n,) or not np.isfinite(v).all() or (v<0).any() for v in (additional_buy,additional_sell)):
        raise ValueError('l4_execution_cost_invalid')
    buy_costs=buy_cost+additional_buy;sell_costs=sell_cost+additional_sell
    if (buy_costs>=1).any() or (sell_costs>=1).any():raise ValueError('l4_execution_cost_invalid')
    # Objective-only cost semantic (l4_cost_objective). Cash budget, validity and
    # reported trading cost always use the actual single-side fees above.
    if objective_costs is None:
        entry_costs,reduce_costs=buy_costs,sell_costs
    else:
        entry_costs,reduce_costs=(np.asarray(v,float) for v in objective_costs)
        if any(v.shape!=(n,) or not np.isfinite(v).all() or (v<0).any() or (v>=1).any() for v in (entry_costs,reduce_costs)):
            raise ValueError('l4_objective_cost_invalid')
    if (gross.shape != (n,) or mu.shape != (n,) or current.shape != (n,) or risk_matrix.shape != (n, n) or q.shape != (n, n)
            or not np.isfinite(mu).all() or not np.isfinite(q).all()
            or not np.isfinite(current).all() or (current < 0).any()
            or (n and np.max(abs(q - q.T)) > 1e-10)):
        raise ValueError('l4_portfolio_numeric_contract_invalid')
    eigen_floor=float(np.linalg.eigvalsh(q)[0]) if n else 0.
    if eigen_floor < -1e-10:
        raise ValueError('l4_portfolio_covariance_not_psd')
    if (not 0 <= exposure_cap <= 1 or not 0 <= name_cap <= 1
            or not 0 <= min_weight <= 1 or not 0 <= capital_available <= 1
            or risk_aversion < 0 or not 0 <= buy_cost < 1 or not 0 <= sell_cost < 1):
        raise ValueError('l4_portfolio_limits_invalid')
    if max_positions is not None and (type(max_positions) is not int or max_positions < 1):
        raise ValueError('l4_portfolio_position_cap_invalid')
    if not math.isfinite(tolerance) or not math.isfinite(time_limit) or not 0 < tolerance <= 1e-8 or time_limit <= 0:
        raise ValueError('l4_portfolio_solver_budget_invalid')
    count_cap = n if max_positions is None else min(n, max_positions)
    locked, forbidden = set(locked_symbols), set(forbidden_buys)
    if (locked | forbidden) - set(symbols):
        raise ValueError('l4_portfolio_constraint_symbol_missing')
    caps = name_caps or {}
    pair_indices=[]
    for pair in excluded_pairs:
        if len(pair)!=2 or pair[0]==pair[1] or set(pair)-set(symbols):raise ValueError('l4_excluded_pair_invalid')
        pair_indices.append(tuple(symbols.index(s) for s in pair))
    if set(caps)-set(symbols) or any(not math.isfinite(v) or not 0<=v<=name_cap for v in caps.values()):
        raise ValueError('l4_portfolio_name_caps_invalid')
    if not n:
        if exposure_groups or membership_groups or excluded_pairs:
            raise ValueError('l4_portfolio_exposure_group_invalid')
        # With no candidates OR holdings the feasible portfolio is exactly cash.
        # This is an analytical zero-dimensional solution, not a synthetic fill.
        return {'weights': {}, 'cash_weight': 1., 'expected_gross': 0., 'risk_penalty': 0.,
            'l2_penalty': 0., 'turnover_pressure_penalty': 0., 'expected_trading_cost': 0.,
            'utility_parameters': {'alpha_strength': alpha_strength, 'risk_aversion': risk_aversion,
                'turnover_penalty': turnover_penalty, 'l2_penalty': l2_penalty},
            'proof': {'evaluated_candidate_count': 0, 'preselection': False,
                'objective_utility': 0., 'global_utility_upper_bound': 0., 'absolute_objective_gap': 0.,
                'tolerance': tolerance, 'within_tolerance': True, 'rounds': 0, 'solution': 'empty_account_cash'},
            'constraints': {'exposure_cap': exposure_cap, 'name_cap': name_cap,
                'min_weight': min_weight, 'max_positions': max_positions, 'name_caps': caps, 'exposure_groups': {},
                'excluded_pairs_v2': encode_excluded_pairs_v2([], [])}}
    # Variables: target weights, binary membership, positive trade, negative
    # trade, and an epigraph variable for w'Qw. Costs apply to trades once.
    identity = eye(n, format='csc')
    zero = csc_matrix((n, n))
    column = csc_matrix((n, 1))
    upper = np.full(n, name_cap)
    lower = np.zeros(n)
    minima = np.full(n, min_weight)
    for i, symbol in enumerate(symbols):
        upper[i] = min(upper[i],caps.get(symbol,name_cap))
        if symbol in forbidden:
            upper[i] = min(upper[i], current[i])
        if symbol in locked:
            lower[i] = upper[i] = current[i]
            minima[i] = min(minima[i], current[i])
    for i,j in pair_indices:
        # Existing correlated positions may remain, but cannot authorize further buying.
        if current[i]>WEIGHT_SUPPORT and current[j]>WEIGHT_SUPPORT:
            upper[i]=min(upper[i],current[i]);upper[j]=min(upper[j],current[j])
    if (lower > upper).any():
        raise ValueError('l4_portfolio_locked_exposure_requires_risk_exit')
    # Locked floor (Wei 11/30): locked holdings above the risk exposure E keep the plan alive with no buying
    # headroom; the de-risk owner reduces them to E. constraints keep reporting E itself.
    effective_exposure = max(exposure_cap, float(lower.sum()))
    membership_upper = np.maximum(upper, 0)
    matrices = [hstack([identity, -csc_matrix(np.diag(membership_upper)), zero, zero, column]),
                hstack([-identity, csc_matrix(np.diag(minima)), zero, zero, column]),
                hstack([identity, zero, -identity, identity, column]),
                csc_matrix(np.r_[np.ones(n), np.zeros(3*n+1)][None, :]),
                csc_matrix(np.r_[np.zeros(n), np.ones(n), np.zeros(2*n+1)][None, :]),
                csc_matrix(np.r_[np.ones(n), np.zeros(n), buy_costs,
                                 sell_costs, 0][None, :])]
    matrix = vstack(matrices, format='csc')
    lhs = np.r_[np.full(2*n, -np.inf), current, -np.inf, -np.inf, -np.inf]
    rhs = np.r_[np.zeros(2*n), current, effective_exposure, count_cap, capital_available]
    groups = {}
    group_rows = []
    weighted_groups_meta = []
    membership_rows=[];membership_limits=[];membership_evidence={}
    for key,group in sorted((membership_groups or {}).items()):
        members=group.get('symbols') or [];limit=group.get('max_count')
        if not key or not members or len(set(members))!=len(members) or set(members)-set(symbols) or type(limit) is not int or limit<1:
            raise ValueError('l4_membership_group_invalid')
        indices=[symbols.index(s) for s in members]
        inherited=int(sum(lower[i]>0 for i in indices));effective=max(limit,inherited)
        membership_rows.append(indices);membership_limits.append(effective)
        membership_evidence[key]={'symbols':members,'max_count':limit,'effective_count':effective,'inherited_count':inherited}
    for i,j in pair_indices:
        membership_rows.append([i,j]);membership_limits.append(2 if current[i]>WEIGHT_SUPPORT and current[j]>WEIGHT_SUPPORT else 1)
    if membership_rows:
        rr=[];cc=[]
        for row,indices in enumerate(membership_rows):
            rr.extend([row]*len(indices));cc.extend(indices)
        selection=csc_matrix((np.ones(len(rr)),(rr,cc)),shape=(len(membership_rows),n))
        matrix=vstack([matrix,hstack([csc_matrix((len(membership_rows),n)),selection,csc_matrix((len(membership_rows),2*n+1))])],format='csc')
        lhs=np.r_[lhs,np.full(len(membership_rows),-np.inf)];rhs=np.r_[rhs,membership_limits]
    for group_id, group in sorted((exposure_groups or {}).items()):
        if not group_id or not isinstance(group, dict):
            raise ValueError('l4_portfolio_exposure_group_invalid')
        has_old = ('symbols' in group) or ('cap' in group)
        has_new = any(k in group for k in ('loadings', 'lower', 'upper', 'basis'))
        if has_old and has_new:
            raise ValueError('l4_portfolio_exposure_group_invalid')
        if has_new:
            loadings = group.get('loadings')
            lower_bound = group.get('lower')
            upper_bound = group.get('upper')
            basis = group.get('basis')
            if (basis != 'invested_weight' or not isinstance(loadings, dict) or not loadings
                    or set(loadings) - set(symbols)
                    or any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v)
                           for v in loadings.values())
                    or (lower_bound is None and upper_bound is None)):
                raise ValueError('l4_portfolio_exposure_group_invalid')
            for bound in (lower_bound, upper_bound):
                if bound is not None and (isinstance(bound, bool) or not isinstance(bound, (int, float))
                                          or not math.isfinite(bound)):
                    raise ValueError('l4_portfolio_exposure_group_invalid')
            if lower_bound is not None and upper_bound is not None and float(lower_bound) > float(upper_bound):
                raise ValueError('l4_portfolio_exposure_group_invalid')
            clean_loadings = {s: float(loadings[s]) for s in sorted(loadings)}
            loading_vec = np.array([clean_loadings[s] if s in clean_loadings else 0.0 for s in symbols], float)
            member_mask = np.array([1.0 if s in clean_loadings else 0.0 for s in symbols], float)
            locked_weight = float(member_mask @ lower)
            locked_loading_sum = float(loading_vec @ lower)
            c_lower = c_upper = r_lower = r_upper = None
            if lower_bound is not None:
                lb = float(lower_bound)
                # Σ_{i in group} (l_i - L) w_i >= r_L  <=>  Σ_{i in group} (L - l_i) w_i <= -r_L
                c_lower = float((loading_vec - lb * member_mask) @ lower)
                r_lower = min(0.0, c_lower)
                vec_lo = lb * member_mask - loading_vec
                cap_lo = -r_lower
                group_rows.append((vec_lo, cap_lo))
                matrix = vstack([matrix, csc_matrix(np.r_[vec_lo, np.zeros(3*n+1)][None, :])], format='csc')
                lhs = np.r_[lhs, -np.inf]
                rhs = np.r_[rhs, cap_lo]
            if upper_bound is not None:
                ub = float(upper_bound)
                # Σ_{i in group} (l_i - U) w_i <= r_U
                c_upper = float((loading_vec - ub * member_mask) @ lower)
                r_upper = max(0.0, c_upper)
                vec_hi = loading_vec - ub * member_mask
                cap_hi = r_upper
                group_rows.append((vec_hi, cap_hi))
                matrix = vstack([matrix, csc_matrix(np.r_[vec_hi, np.zeros(3*n+1)][None, :])], format='csc')
                lhs = np.r_[lhs, -np.inf]
                rhs = np.r_[rhs, cap_hi]
            groups[group_id] = {
                'loadings': clean_loadings,
                'lower': float(lower_bound) if lower_bound is not None else None,
                'upper': float(upper_bound) if upper_bound is not None else None,
                'basis': basis,
                'effective_lower_rhs': r_lower,
                'effective_upper_rhs': r_upper,
                'locked_contribution': {
                    'weight': locked_weight,
                    'loading_sum': locked_loading_sum,
                    'lower': c_lower,
                    'upper': c_upper,
                },
                'realized_loading': None,
            }
            weighted_groups_meta.append((group_id, loading_vec, member_mask))
            continue
        members = group.get('symbols') or []
        cap = group.get('cap')
        if (not members or len(set(members)) != len(members)
                or set(members)-set(symbols) or isinstance(cap, bool) or not isinstance(cap,(int,float))
                or not math.isfinite(cap) or not 0 <= cap <= 1):
            raise ValueError('l4_portfolio_exposure_group_invalid')
        vector = np.array([float(symbol in members) for symbol in symbols])
        # A locked inherited overage cannot authorize any further group buying.
        inherited = float(vector @ lower)
        effective = max(float(cap), inherited)
        groups[group_id] = {'symbols':sorted(members),'cap':float(cap),
                            'effective_cap':effective,'locked_inherited_weight':inherited}
        group_rows.append((vector,effective))
        matrix = vstack([matrix,csc_matrix(np.r_[vector,np.zeros(3*n+1)][None,:])],format='csc')
        lhs = np.r_[lhs,-np.inf]
        rhs = np.r_[rhs,effective]
    # Keep the original feasible region for fixed-membership QP refinement.
    # Quadratic epigraph cuts constrain the MILP bound, not this exact QP.
    linear_matrix, linear_lhs, linear_rhs = matrix, lhs, rhs
    linear_bounds = Bounds(np.r_[lower, np.zeros(3*n+1)], np.r_[upper, np.ones(n), np.ones(2*n), np.inf])
    full_linear_objective = np.r_[-mu, np.zeros(n), entry_costs+uncertainty, reduce_costs+uncertainty, 1.]
    # Exact active-subspace reduction: names with lower[i] == upper[i] (locked holdings
    # and forbidden/zero-cap names) are fixed at w_F = lower[F]. Expanding w'Qw yields:
    #   w'Qw = w_A' Q_AA w_A + 2 (Q_AF w_F)' w_A + w_F' Q_FF w_F
    # where 2 (Q_AF w_F)' w_A enters the active linear objective and w_F' Q_FF w_F joins
    # the constant fixed-subspace objective offset. Eliminating fixed variables removes
    # dead binaries/rows from both presolve=True and presolve=False MILP solves and stops
    # 1e-8 ineligible/forbidden variance floors from collapsing the diagonal lower bound.
    active_idx = np.flatnonzero(upper > lower)
    fixed_idx = np.flatnonzero(upper <= lower)
    m = len(active_idx)
    fixed_w = lower[fixed_idx]
    fixed_z = (fixed_w > WEIGHT_SUPPORT).astype(float)
    fixed_pos = np.maximum(fixed_w - current[fixed_idx], 0.)
    fixed_neg = np.maximum(current[fixed_idx] - fixed_w, 0.)
    fixed_full = np.zeros(n, dtype=float)
    fixed_full[fixed_idx] = fixed_w
    q_aa = q[np.ix_(active_idx, active_idx)] if m else np.zeros((0, 0), dtype=float)
    q_aa = 0.5 * (q_aa + q_aa.T) if m else q_aa
    q_af_wf = (q[np.ix_(active_idx, fixed_idx)] @ fixed_w) if (m and len(fixed_idx)) else np.zeros(m, dtype=float)
    fixed_quad = float(fixed_w @ q[np.ix_(fixed_idx, fixed_idx)] @ fixed_w) if len(fixed_idx) else 0.
    fixed_objective = (
        fixed_quad
        - float(mu[fixed_idx] @ fixed_w)
        + float((entry_costs[fixed_idx] + uncertainty[fixed_idx]) @ fixed_pos)
        + float((reduce_costs[fixed_idx] + uncertainty[fixed_idx]) @ fixed_neg)
    ) if len(fixed_idx) else 0.
    rem_exposure = effective_exposure - float(fixed_w.sum())
    rem_count_cap = count_cap - float(fixed_z.sum())
    rem_capital = capital_available - (
        float(fixed_w.sum()) + float(buy_costs[fixed_idx] @ fixed_pos) + float(sell_costs[fixed_idx] @ fixed_neg)
    ) if len(fixed_idx) else capital_available

    # Exact marginal zero-out dominance pruning before diagonal extraction:
    # candidates proven strictly suboptimal at any positive weight are fixed at 0
    # (lower=current=0, non-negative group coefficients), tightening Q_AA diagonal
    # peeling and eliminating dead binaries/pairs from both presolve=True/False solves.
    if m >= DOMINANCE_PRUNE_MIN_ACTIVE:
        neg_group_mask = np.zeros(n, dtype=bool)
        for vec, _ in group_rows:
            neg_group_mask |= (vec < 0.0)
        alive = _prune_dominated_active_candidates(
            q_aa,
            mu[active_idx] - 2.0 * q_af_wf,
            entry_costs[active_idx] + uncertainty[active_idx],
            lower[active_idx],
            upper[active_idx],
            minima[active_idx],
            current[active_idx],
            rem_exposure,
            rem_count_cap,
            neg_group_mask[active_idx],
            tolerance=tolerance,
        )
        if not alive.all():
            pruned_idx = active_idx[~alive]
            active_idx = active_idx[alive]
            fixed_idx = np.sort(np.r_[fixed_idx, pruned_idx])
            m = len(active_idx)
            fixed_w = lower[fixed_idx]
            fixed_z = (fixed_w > WEIGHT_SUPPORT).astype(float)
            fixed_pos = np.maximum(fixed_w - current[fixed_idx], 0.)
            fixed_neg = np.maximum(current[fixed_idx] - fixed_w, 0.)
            q_aa = q_aa[np.ix_(alive, alive)] if m else np.zeros((0, 0), dtype=float)
            q_af_wf = q_af_wf[alive] if m else np.zeros(0, dtype=float)

    # Outer approximation of w_A' Q_AA w_A with Q_AA = diag(d_A) + F'F + E, each part PSD:
    #   diag(d_A): heterogeneous PSD diagonal lower bound from iterative precision-scaled
    #              peeling; verified PSD by eigh with zero fallback on violation.
    #              Per active name s_i >= d_i * w_i^2 / z_i via perspective cuts.
    #   F'F:       leading eigen-directions of Q_AA - diag(d_A), lifted as y = F w_A with
    #              u_j >= y_j^2 bounded on the exact knapsack box [y_low, y_high].
    #   E:         PSD remainder, epigraph t >= w_A' E w_A by Kelley tangents.
    fixed_infeasible = (
        rem_exposure < -tolerance
        or rem_count_cap < -tolerance
        or rem_capital < -tolerance
    )
    sub = {}

    def prepare_active_subspace():
        nonlocal fixed_infeasible
        d_act = _extract_active_diagonal(q_aa) if m else np.zeros(0, dtype=float)
        res_mat = (0.5 * ((q_aa - np.diag(d_act)) + (q_aa - np.diag(d_act)).T)) if m else np.zeros((0, 0), dtype=float)
        vals, vecs = np.linalg.eigh(res_mat) if m else (np.zeros(0, dtype=float), np.zeros((0, 0), dtype=float))
        _verify_diagonal_residual_psd(vals)
        order = np.argsort(-vals)
        if m:
            la, ua, ma = lower[active_idx], upper[active_idx], minima[active_idx]
            ca = current[active_idx]
            mua = mu[active_idx] - 2.0 * q_af_wf
            enta = entry_costs[active_idx] + uncertainty[active_idx]
            reda = reduce_costs[active_idx] + uncertainty[active_idx]
            buya, sella = buy_costs[active_idx], sell_costs[active_idx]
            ident_a = eye(m, format='csc')
            zero_a = csc_matrix((m, m))
            col_a = csc_matrix((m, 1))
            red_blocks = [
                hstack([ident_a, -csc_matrix(np.diag(np.maximum(ua, 0.))), zero_a, zero_a, col_a]),
                hstack([-ident_a, csc_matrix(np.diag(ma)), zero_a, zero_a, col_a]),
                hstack([ident_a, zero_a, -ident_a, ident_a, col_a]),
                csc_matrix(np.r_[np.ones(m), np.zeros(3*m+1)][None, :]),
                csc_matrix(np.r_[np.zeros(m), np.ones(m), np.zeros(2*m+1)][None, :]),
                csc_matrix(np.r_[np.ones(m), np.zeros(m), buya, sella, 0.][None, :]),
            ]
            rlhs = np.r_[np.full(2*m, -np.inf), ca, -np.inf, -np.inf, -np.inf]
            rrhs = np.r_[np.zeros(2*m), ca, rem_exposure, rem_count_cap, rem_capital]
            if membership_rows:
                fixed_mem = selection[:, fixed_idx] @ fixed_z if len(fixed_idx) else np.zeros(len(membership_rows))
                rem_mem = np.asarray(membership_limits, dtype=float) - fixed_mem
                if (rem_mem < -tolerance).any():
                    fixed_infeasible = True
                sel_a = selection[:, active_idx]
                row_nnz = np.asarray(sel_a.sum(axis=1)).ravel()
                keep_mem = np.flatnonzero(row_nnz > rem_mem + 1e-9)
                if len(keep_mem):
                    red_blocks.append(hstack([csc_matrix((len(keep_mem), m)), sel_a[keep_mem],
                                              csc_matrix((len(keep_mem), 2*m+1))]))
                    rlhs = np.r_[rlhs, np.full(len(keep_mem), -np.inf)]
                    rrhs = np.r_[rrhs, rem_mem[keep_mem]]
            if group_rows:
                g_vecs = []
                g_caps = []
                for vec, cap in group_rows:
                    rem_cap = float(cap) - (float(vec[fixed_idx] @ fixed_w) if len(fixed_idx) else 0.)
                    va = vec[active_idx]
                    if np.any(va != 0.):
                        max_lhs = float(np.maximum(va, 0.) @ ua + np.minimum(va, 0.) @ la)
                        if max_lhs > rem_cap - 1e-12:
                            g_vecs.append(va)
                            g_caps.append(rem_cap)
                    elif rem_cap < -tolerance:
                        fixed_infeasible = True
                if g_vecs:
                    g_mat = csc_matrix(np.asarray(g_vecs, dtype=float))
                    red_blocks.append(hstack([g_mat, csc_matrix((len(g_vecs), 3*m+1))]))
                    rlhs = np.r_[rlhs, np.full(len(g_vecs), -np.inf)]
                    rrhs = np.r_[rrhs, np.asarray(g_caps, dtype=float)]
            rmat = vstack(red_blocks, format='csc')
        else:
            if membership_rows and (selection[:, fixed_idx] @ fixed_z > np.asarray(membership_limits, dtype=float) + tolerance).any():
                fixed_infeasible = True
            if any(float(vec @ fixed_full) > float(cap) + tolerance for vec, cap in group_rows):
                fixed_infeasible = True
            la = ua = ma = ca = mua = enta = reda = np.zeros(0, dtype=float)
            rmat = csc_matrix([[1.0]])
            rlhs = np.array([0.0])
            rrhs = np.array([np.inf])
        sub.update(
            d_active=d_act, residual=res_mat, values=vals, vectors=vecs, by_size=order,
            lower_a=la, upper_a=ua, minima_a=ma, current_a=ca, mu_a=mua,
            entry_a=enta, reduce_a=reda, red_matrix=rmat, red_lhs=rlhs, red_rhs=rrhs,
        )

    prepare_active_subspace()

    deadline = time.monotonic() + time_limit
    model = {}

    def build(rank, *, min_eig=0.):
        d_active = sub['d_active']
        residual = sub['residual']
        values = sub['values']
        vectors = sub['vectors']
        by_size = sub['by_size']
        lower_a, upper_a, minima_a = sub['lower_a'], sub['upper_a'], sub['minima_a']
        mu_a, entry_a, reduce_a = sub['mu_a'], sub['entry_a'], sub['reduce_a']
        red_matrix, red_lhs, red_rhs = sub['red_matrix'], sub['red_lhs'], sub['red_rhs']
        leading = by_size[:rank]
        leading = leading[values[leading] > min_eig] if len(leading) else leading
        factor = (vectors[:, leading]*np.sqrt(values[leading])).T if len(leading) else np.zeros((0, m), dtype=float)
        k = len(leading)
        rest = (residual-factor.T@factor) if m else np.zeros((0, 0), dtype=float)
        # Variables: w_A (m), z_A (m), pos_A (m), neg_A (m), t (1) | s_A (m) | y (k) | u (k).
        width = 5*m+1+2*k
        s_at, y_at, u_at = 4*m+1, 5*m+1, 5*m+1+k
        if k:
            y_low, y_high = _tight_factor_bounds(factor, lower_a, upper_a, rem_exposure, rem_count_cap)
        else:
            y_low, y_high = np.zeros(0, dtype=float), np.zeros(0, dtype=float)
        model.update(factor=factor, k=k, rest=(rest+rest.T)*.5 if m else rest, width=width, s_at=s_at, y_at=y_at, u_at=u_at,
                     matrix=hstack([red_matrix, csc_matrix((red_matrix.shape[0], m+2*k))], format='csc'),
                     lhs=red_lhs, rhs=red_rhs,
                     bounds=Bounds(np.r_[lower_a, np.zeros(3*m+1), np.zeros(m), y_low, np.zeros(k)],
                                   np.r_[upper_a, np.ones(m), np.ones(2*m), np.inf, np.full(m, np.inf), y_high,
                                         np.full(k, np.inf)]),
                     objective=np.r_[-mu_a, np.zeros(m), entry_a, reduce_a, 1.,
                                     np.ones(m), np.zeros(k), np.ones(k)],
                     integrality=np.r_[np.zeros(m), np.ones(m), np.zeros(3*m+1+2*k)])
        if k:
            link = hstack([csc_matrix(-factor), csc_matrix((k, 4*m+1)), eye(k, format='csc'),
                           csc_matrix((k, k))], format='csc')
            model['matrix'] = vstack([model['matrix'], link], format='csc')
            model['lhs'], model['rhs'] = np.r_[model['lhs'], np.zeros(k)], np.r_[model['rhs'], np.zeros(k)]
            factor_cuts([(j, float(a)) for j in range(k) for a in np.linspace(y_low[j], y_high[j], FACTOR_ANCHORS)])
        if m and np.any(d_active > 0.):
            pts = []
            for i in range(m):
                if d_active[i] > 0. and upper_a[i] > 0.:
                    lo_a = max(minima_a[i], upper_a[i] / PERSPECTIVE_ANCHORS) if minima_a[i] < upper_a[i] else upper_a[i]
                    anchors = np.linspace(lo_a, upper_a[i], PERSPECTIVE_ANCHORS) if PERSPECTIVE_ANCHORS > 1 else [upper_a[i]]
                    for a in anchors:
                        pts.append((i, float(a)))
            perspective_cuts(pts)

    def add_rows(rr, cc, vv, bound):
        if not bound:
            return
        block = csc_matrix((10000.*np.asarray(vv, float), (rr, cc)), shape=(len(bound), model['width']))
        model['matrix'] = vstack([model['matrix'], block], format='csc')
        model['lhs'] = np.r_[model['lhs'], np.full(len(bound), -np.inf)]
        model['rhs'] = np.r_[model['rhs'], 10000.*np.asarray(bound, float)]

    def perspective_cuts(points):
        # d_i*(2a*w_i - a^2*z_i) - s_i <= 0
        d_active = sub['d_active']
        rr, cc, vv = [], [], []
        row = 0
        for i, a in points:
            di = float(d_active[i])
            if di <= 0.:
                continue
            rr += [row]*3; cc += [i, m+i, model['s_at']+i]; vv += [2*di*a, -di*a*a, -1.]
            row += 1
        if row:
            add_rows(rr, cc, vv, [0.]*row)

    def factor_cuts(points):
        # 2a*y_j - u_j <= a^2
        rr, cc, vv = [], [], []
        for row, (j, a) in enumerate(points):
            rr += [row]*2; cc += [model['y_at']+j, model['u_at']+j]; vv += [2*a, -1.]
        add_rows(rr, cc, vv, [a*a for _, a in points])

    def cuts_at(points):
        if not m:
            return
        d_active = sub['d_active']
        rest = model['rest']
        for point in points:
            # 2(E c)'w_A - t <= c'Ec
            add_rows([0]*(m+1), list(range(m))+[4*m], np.r_[2*rest@point, -1.], [float(point@rest@point)])
        if model['k']:
            factor_cuts([(j, float(y)) for point in points for j, y in enumerate(model['factor']@point)])
        if np.any(d_active > 0.):
            perspective_cuts([(i, float(point[i])) for point in points
                              for i in np.flatnonzero((point > WEIGHT_SUPPORT) & (d_active > 0.))])

    def solve(presolve):
        from services.l4_opb_replay_timing import current_day_timing
        timing = current_day_timing()
        t_milp = time.perf_counter() if timing is not None else 0.0
        try:
            return milp(model['objective'] * 10000., integrality=model['integrality'], bounds=model['bounds'],
                        constraints=LinearConstraint(model['matrix'], model['lhs'], model['rhs']),
                        options={'time_limit': max(.01, deadline-time.monotonic()), 'mip_rel_gap': 1e-10,
                                 'presolve': presolve,
                                 # HiGHS defaults to 1e-6, looser than our 1e-8 certificate.
                                 'mip_feasibility_tolerance': max(1e-10, tolerance*.1)})
        finally:
            if timing is not None:
                timing.highs_milp_s += time.perf_counter() - t_milp
                timing.milp_calls += 1

    def dual_bound(result):
        bound = getattr(result, 'mip_dual_bound', None)
        return float(bound) / 10000. + fixed_objective if bound is not None and math.isfinite(bound) else -math.inf

    build(0)
    seen = []
    best, best_value, global_lower, rounds, verifications, lift_stage = None, math.inf, -math.inf, 0, 0, 0
    fix_bound = math.inf
    lp_fixed_pre_lift = False

    def try_lp_dual_fix():
        nonlocal active_idx, fixed_idx, m, fixed_w, fixed_z, fixed_pos, fixed_neg
        nonlocal q_aa, q_af_wf, seen, fix_bound
        if best is None or m < LP_DUAL_FIX_MIN_ACTIVE:
            return False
        keep, min_pruned_lb = _dual_verified_lp_fix(
            model, m, sub['lower_a'], sub['minima_a'], sub['current_a'],
            fixed_objective, best_value, tolerance=tolerance,
        )
        n_pruned = int((~keep).sum())
        if n_pruned < LP_DUAL_FIX_MIN_PRUNED or int(keep.sum()) < 1:
            return False
        if np.any(~keep & (best[active_idx] > WEIGHT_SUPPORT)):
            raise ValueError('l4_portfolio_invalid_bound')
        pruned_idx = active_idx[~keep]
        active_idx = active_idx[keep]
        fixed_idx = np.sort(np.r_[fixed_idx, pruned_idx])
        m = len(active_idx)
        fixed_w = lower[fixed_idx]
        fixed_z = (fixed_w > WEIGHT_SUPPORT).astype(float)
        fixed_pos = np.maximum(fixed_w - current[fixed_idx], 0.)
        fixed_neg = np.maximum(current[fixed_idx] - fixed_w, 0.)
        q_aa = q_aa[np.ix_(keep, keep)]
        q_af_wf = q_af_wf[keep]
        seen = [p[keep] for p in seen]
        fix_bound = min(fix_bound, min_pruned_lb)
        prepare_active_subspace()
        return True

    if not m and not fixed_infeasible:
        candidate = fixed_full.copy()
        active = candidate > WEIGHT_SUPPORT
        positive, negative = np.maximum(candidate-current, 0), np.maximum(current-candidate, 0)
        valid = (candidate.min() >= -tolerance and (candidate <= upper+tolerance).all()
                 and (candidate >= lower-tolerance).all() and active.sum() <= count_cap
                 and (candidate[active] >= minima[active]-tolerance).all()
                 and all(vector @ candidate <= cap+tolerance for vector,cap in group_rows)
                 and candidate.sum() <= effective_exposure+tolerance
                 and candidate.sum()+buy_costs@positive+sell_costs@negative <= capital_available+tolerance
                 and (not membership_rows or (selection@active<=np.asarray(membership_limits)).all()))
        if valid:
            value = float(candidate @ q @ candidate - mu @ candidate + entry_costs@positive + reduce_costs@negative+uncertainty@(positive+negative))
            best, best_value, global_lower = candidate, value, value
    while m and not fixed_infeasible and time.monotonic() < deadline:
        if lift_stage == 0 and not lp_fixed_pre_lift and rounds >= LP_DUAL_FIX_ROUND and rounds < LIFT_AFTER_ROUNDS:
            lp_fixed_pre_lift = True
            if try_lp_dual_fix():
                build(0)
                cuts_at(seen)
        if lift_stage == 0 and rounds >= LIFT_AFTER_ROUNDS and FACTOR_RANK > 0 and m:
            try_lp_dual_fix()
            lift_stage = 1
            build(FACTOR_RANK)
            cuts_at(seen)
        elif (lift_stage == 1 and rounds >= SECOND_LIFT_AFTER_ROUNDS and FACTOR_RANK > 0
              and SECOND_FACTOR_RANK > FACTOR_RANK and m > FACTOR_RANK
              and float(sub['values'][sub['by_size'][FACTOR_RANK]]) > 1e-9 * max(1.0, float(sub['values'][sub['by_size'][0]]))):
            try_lp_dual_fix()
            if m > FACTOR_RANK and float(sub['values'][sub['by_size'][FACTOR_RANK]]) > 1e-9 * max(1.0, float(sub['values'][sub['by_size'][0]])):
                lift_stage = 2
                build(SECOND_FACTOR_RANK, min_eig=1e-9 * max(1.0, float(sub['values'][sub['by_size'][0]])))
                cuts_at(seen)
            else:
                lift_stage = 2
                build(FACTOR_RANK)
                cuts_at(seen)
        result = solve(True)
        rounds += 1
        if result.x is None:
            break
        raw_a = result.x[:m].copy() if m else np.zeros(0, dtype=float)
        raw = fixed_full.copy()
        if m:
            raw[active_idx] = raw_a
        candidate = refine(raw, q=q, objective=full_linear_objective, current=current,
                           matrix=linear_matrix, lhs=linear_lhs, rhs=linear_rhs,
                           bounds=linear_bounds, deadline=deadline, minima=minima)
        active = candidate > WEIGHT_SUPPORT
        floor_clip = active & (candidate < minima) & (candidate >= minima - tolerance) & (minima <= upper)
        if floor_clip.any():
            candidate = candidate.copy()
            candidate[floor_clip] = minima[floor_clip]
        positive, negative = np.maximum(candidate-current, 0), np.maximum(current-candidate, 0)
        value = float(candidate @ q @ candidate - mu @ candidate + entry_costs@positive + reduce_costs@negative+uncertainty@(positive+negative))
        valid = (candidate.min() >= -tolerance and (candidate <= upper+tolerance).all()
                 and (candidate >= lower-tolerance).all() and active.sum() <= count_cap
                 and (candidate[active] >= minima[active]-tolerance).all()
                 and all(vector @ candidate <= cap+tolerance for vector,cap in group_rows)
                 and candidate.sum() <= effective_exposure+tolerance
                 and candidate.sum()+buy_costs@positive+sell_costs@negative <= capital_available+tolerance
                 and (not membership_rows or (selection@active<=np.asarray(membership_limits)).all()))
        if not valid:
            raise ValueError('l4_portfolio_solver_infeasible_result')
        if value < best_value:
            best, best_value = candidate.copy(), value
        bound = dual_bound(result)
        if best_value - bound <= tolerance:
            # Bound within tolerance of the incumbent, or above it (an invalid bound: HiGHS
            # presolve reported Optimal above a feasible point, 11/18 ra 64). Only a bound
            # re-derived without presolve on the same model may certify or condemn: the
            # smaller of the two is kept, so one wrong solve cannot.
            verifications += 1
            bound = min(bound, dual_bound(solve(False)))
            eff_bound = min(bound, fix_bound) if bound <= best_value + tolerance else bound
            global_lower = max(global_lower, eff_bound)
            if best_value - global_lower <= tolerance:
                break
        cand_a = candidate[active_idx] if m else np.zeros(0, dtype=float)
        points = [cand_a] if (not m or np.max(abs(raw_a-cand_a)) <= 1e-12) else [cand_a, raw_a]
        seen += points
        cuts_at(points)
    gap = best_value - global_lower
    if best is None or not math.isfinite(gap) or gap > tolerance:
        raise ValueError('l4_portfolio_optimality_not_certified')
    if gap < -tolerance:
        raise ValueError('l4_portfolio_invalid_bound')
    for group_id, loading_vec, member_mask in weighted_groups_meta:
        member_w = float(member_mask @ best)
        groups[group_id]['realized_loading'] = (
            float((loading_vec @ best) / member_w) if member_w > WEIGHT_SUPPORT else None
        )
    weights = {s: float(max(0., w)) for s, w in zip(symbols, best)}
    return {'weights': weights, 'cash_weight': float(1-best.sum()),
            'trade_uncertainty_penalty':float(uncertainty@abs(best-current)),
            'expected_gross': float(gross@best), 'risk_penalty': float(best@risk_matrix@best),
            'l2_penalty':float(l2_penalty*(best@best)),
            'turnover_pressure_penalty':float(turnover_penalty*(pressure@best)),
            'utility_parameters':{'alpha_strength':alpha_strength,'risk_aversion':risk_aversion,
                'turnover_penalty':turnover_penalty,'l2_penalty':l2_penalty},
            'expected_trading_cost': float(buy_costs@np.maximum(best-current, 0)
                                           + sell_costs@np.maximum(current-best, 0)),
            'proof': {'evaluated_candidate_count': n, 'preselection': False,
                      'objective_utility': -best_value, 'global_utility_upper_bound': -global_lower,
                      'absolute_objective_gap': max(0., gap), 'tolerance': tolerance,
                      'within_tolerance': True, 'rounds': rounds, 'presolve_free_verifications': verifications,
                      'lifted_directions': model['k']},
            'constraints': {'exposure_cap': exposure_cap, 'name_cap': name_cap,
                            'min_weight': min_weight, 'max_positions': max_positions, 'name_caps':caps,
                            'exposure_groups':groups,'membership_groups':membership_evidence,
                            'excluded_pairs_v2':encode_excluded_pairs_v2(symbols,excluded_pairs)}}
