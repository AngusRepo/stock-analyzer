"""Continuous QP refinement on a MILP-selected support; no subset search.

The caller must still certify the full mixed-integer problem. This helper only
supplies a better feasible incumbent and a valid quadratic tangent.
"""
import time
import numpy as np
from scipy.optimize import Bounds, LinearConstraint, minimize
from services.l4_numeric_contract import WEIGHT_SUPPORT


def refine(candidate, *, q, objective, current, matrix, lhs, rhs, bounds, deadline, minima=None):
    n = len(candidate)
    active = np.flatnonzero(candidate > WEIGHT_SUPPORT)
    if not len(active) or time.monotonic() >= deadline:
        return candidate
    # Freeze membership from the MILP, and account for every inactive sell.
    fixed = np.zeros(4*n+1)
    fixed[n+active] = 1.
    inactive = np.ones(n, bool)
    inactive[active] = False
    fixed[3*n:4*n][inactive] = current[inactive]
    columns = np.r_[active, 2*n+active, 3*n+active]
    design = matrix[:, columns].toarray()
    lo, hi = lhs-matrix@fixed, rhs-matrix@fixed
    relevant = np.any(design != 0, axis=1)
    if np.any((lo[~relevant] > 1e-9) | (hi[~relevant] < -1e-9)):
        return candidate
    design, lo, hi = design[relevant], lo[relevant], hi[relevant]
    equal = np.isfinite(lo) & (lo == hi)
    constraints = [LinearConstraint(design[mask],lo[mask],hi[mask])
                   for mask in (equal, ~equal) if mask.any()]
    k = len(active)
    lb = bounds.lb[columns].copy()
    ub = bounds.ub[columns].copy()
    if minima is not None:
        lb[:k] = np.maximum(lb[:k], minima[active])
        if (lb > ub).any():
            return candidate
    quadratic = q[np.ix_(active, active)]
    linear = objective[columns]
    init_w = np.clip(candidate[active], lb[:k], ub[:k])
    initial = np.r_[init_w, np.maximum(init_w-current[active],0),
                    np.maximum(current[active]-init_w,0)]
    def fun(x):
        if time.monotonic() >= deadline:
            raise TimeoutError('refinement_budget')
        return float(x[:k]@quadratic@x[:k]+linear@x)
    def jac(x):
        return np.r_[2*quadratic@x[:k],np.zeros(2*k)]+linear
    try:
        solved = minimize(fun,initial,jac=jac,method='SLSQP',
            bounds=Bounds(lb,ub),constraints=constraints,
            options={'ftol':1e-13,'maxiter':80})
    except TimeoutError:
        return candidate
    if not np.isfinite(solved.x).all():
        return candidate
    x = solved.x.copy()
    if np.any(x < lb-1e-9) or np.any(x > ub+1e-9):
        return candidate
    x[:k] = np.clip(x[:k], lb[:k], ub[:k])
    x[k:2*k] = np.maximum(x[:k]-current[active], 0)
    x[2*k:3*k] = np.maximum(current[active]-x[:k], 0)
    actual = design@x
    if np.any(actual < lo-1e-9) or np.any(actual > hi+1e-9):
        return candidate
    initial_value=float(initial[:k]@quadratic@initial[:k]+linear@initial)
    refined_value=float(x[:k]@quadratic@x[:k]+linear@x)
    if refined_value > initial_value:
        return candidate
    result=np.zeros(n)
    result[active]=x[:k]
    return result
