"""Card #1024: R1 Constant-Correlation LW covariance estimator switch tests.

Covers SPEC.md §4 acceptance criteria:
1. Switch off (absent / pairwise_fallback_v1): bit-for-bit checksum parity with origin/main.
2. Switch on (constant_correlation_lw_v1): exact parity (<= 1e-12) with Card #1016 estimate_r1
   across all-complete, partial-missing, zero-common-windows pair, ineligible stock, and PSD floor.
3. Live runtime, warm start (rebuild + frozen_override + replay_warm_day + _recompute_day_risk_checksum),
   and OPB arm replay produce identical matrices for the same day and input.
4. Policy vs evidence estimator mismatch fails closed in both directions.
5. Invalid / unknown / null estimator values fail closed at every entry point.
6. Allocator convergence and KV manifest contract parity.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import date, timedelta
import importlib.util
import json
from pathlib import Path
import numpy as np
import pytest

from services.l4_dated_risk import build_dated_risk
from services.l4_distribution import digest
from services.l4_execution_evidence import (
    COVARIANCE_ESTIMATORS,
    COVARIANCE_ESTIMATOR_LEGACY,
    COVARIANCE_ESTIMATOR_R1,
    LEGACY_ESTIMATOR_NAMES,
    R1_ESTIMATOR_NAME,
    measured_five_session_covariance,
    policy_covariance_estimator,
    resolve_covariance_estimator,
)
from services.l4_portfolio import allocate
from services.l4_sealed_execution import SCHEMA, aligned_covariance, execution_inputs


REPO_ROOT = Path(__file__).resolve().parents[2]
CARD_1016_SCRIPT = REPO_ROOT / 'output' / 'risk-estimator-compare-1016-20261227' / 'compare_risk_estimators.py'

# Exact origin/main (3ce542e52) packet checksums for the fixed deterministic fixtures below.
ORIGIN_MAIN_COMPLETE_CHECKSUM = '5939f021c4fc8e500aee3170c320e0208f3fb1244e37bf370a79518c6df4b6ca'
ORIGIN_MAIN_INCOMPLETE_CHECKSUM = '4a322e860c26dfc5b37e41d0362bc03b3712d7e53ba7edf1e81cb20134c83ef2'


def _reference_estimate_r1(dated_risk: dict, symbols: list[str], minimum_windows: int) -> dict:
    """Exact Card #1016 Ledoit-Wolf (2004) analytical Constant-Correlation Shrinkage reference."""
    intervals = dated_risk['intervals']
    x = np.asarray(
        [[np.nan if v is None else v for v in dated_risk['returns'][s]] for s in symbols],
        dtype=np.float64,
    ).T
    samples = np.asarray(
        [np.prod(1.0 + x[s : s + 5], axis=0) - 1.0 for s in range(len(intervals) % 5, len(intervals) - 4, 5)],
        dtype=np.float64,
    )
    observed = np.isfinite(samples)
    obs_f = observed.astype(np.float64)
    counts = obs_f.T @ obs_f
    n = len(symbols)
    diag_counts = np.diag(counts)
    eligible = diag_counts >= minimum_windows

    safe = np.where(observed, samples, 0.0)
    totals = safe.T @ obs_f
    supported = counts >= minimum_windows
    s_pair = np.divide(
        safe.T @ safe - np.divide(totals * totals.T, counts, out=np.zeros_like(counts), where=counts > 0),
        counts - 1.0,
        out=np.zeros((n, n), dtype=np.float64),
        where=supported,
    )
    s_pair = 0.5 * (s_pair + s_pair.T)

    elig_outer = np.outer(eligible, eligible)
    elig_pair_mask = supported & elig_outer
    off_mask = elig_pair_mask.copy()
    np.fill_diagonal(off_mask, False)

    raw_var = np.maximum(np.diag(s_pair), 1e-8)
    std = np.sqrt(raw_var)
    denom = np.outer(std, std)
    corr = np.divide(s_pair, denom, out=np.zeros((n, n), dtype=np.float64), where=elig_pair_mask & (denom > 0.0))
    corr = np.clip(corr, -1.0, 1.0)
    np.fill_diagonal(corr, 1.0)

    n_elig = int(eligible.sum())
    r_bar_raw = float(np.mean(corr[off_mask])) if off_mask.any() else 0.0
    r_bar_lo = -0.95 / max(1, n_elig - 1) if n_elig > 1 else 0.0
    r_bar = float(np.clip(r_bar_raw, r_bar_lo, 0.99))

    target_cc = r_bar * denom
    np.fill_diagonal(target_cc, raw_var)

    means = np.divide(safe.sum(axis=0), diag_counts, out=np.zeros(n, dtype=np.float64), where=diag_counts > 0)
    y = np.where(observed, samples - means[None, :], 0.0)
    s_mle = np.divide(y.T @ y, counts, out=np.zeros((n, n), dtype=np.float64), where=elig_pair_mask)
    var_mle = np.maximum(np.diag(s_mle), 1e-8)
    std_mle = np.sqrt(var_mle)
    y2 = y * y
    y3 = y2 * y

    pi_var = np.zeros((n, n), dtype=np.float64)
    np.divide(y2.T @ y2, counts * counts, out=pi_var, where=elig_pair_mask)
    sub_pi = np.zeros((n, n), dtype=np.float64)
    np.divide(s_mle * s_mle, counts, out=sub_pi, where=elig_pair_mask)
    pi_var = np.maximum(0.0, pi_var - sub_pi)
    pi_hat = float(np.sum(np.where(elig_pair_mask, pi_var, 0.0)))

    cov_sii_sij = np.zeros((n, n), dtype=np.float64)
    np.divide(y3.T @ y, counts * counts, out=cov_sii_sij, where=off_mask)
    sub_rho = np.zeros((n, n), dtype=np.float64)
    np.divide(var_mle[:, None] * s_mle, counts, out=sub_rho, where=off_mask)
    cov_sii_sij = cov_sii_sij - sub_rho

    ratio_ji = np.divide(std_mle[None, :], std_mle[:, None], out=np.zeros((n, n), dtype=np.float64), where=std_mle[:, None] > 0.0)
    rho_off = 0.5 * r_bar * (ratio_ji * cov_sii_sij + ratio_ji.T * cov_sii_sij.T)
    rho_hat = float(np.sum(np.diag(pi_var)[eligible]) + np.sum(np.where(off_mask, rho_off, 0.0)))

    gamma_hat = float(np.sum(np.where(elig_pair_mask, (target_cc - s_pair) ** 2, 0.0)))
    shrinkage = 0.0 if gamma_hat <= 1e-16 else float(np.clip((pi_hat - rho_hat) / gamma_hat, 0.0, 1.0))

    shrunk = (1.0 - shrinkage) * s_pair + shrinkage * target_cc
    cov = np.where(elig_pair_mask, shrunk, 0.0)
    for i in range(n):
        if not eligible[i]:
            cov[i, i] = max(float(raw_var[i]), 1e-8)

    diag_after = np.maximum(np.diag(cov), 1e-8)
    unknown = (~supported) & elig_outer
    np.fill_diagonal(unknown, False)
    loading = (np.sqrt(np.outer(diag_after, diag_after)) * unknown).sum(axis=1)
    np.fill_diagonal(cov, diag_after + loading)

    cov = 0.5 * (cov + cov.T)
    eigs, vecs = np.linalg.eigh(cov)
    neg_count = int((eigs < 0.0).sum())
    correction = float(np.linalg.norm(np.minimum(eigs, 0.0)))
    if float(eigs[0]) < 1e-8:
        cov = (vecs * np.maximum(eigs, 1e-8)) @ vecs.T
        cov = 0.5 * (cov + cov.T)

    return {
        'covariance': cov,
        'shrinkage': shrinkage,
        'loading': loading,
        'negative_eigenvalues': neg_count,
        'psd_correction_frobenius': correction,
    }


def _make_fixed_fixtures():
    rng = np.random.default_rng(102401)
    n_sessions = 125  # 25 five-session windows
    days = [str(date(2023, 1, 2) + timedelta(days=i)) for i in range(n_sessions + 1)]
    intervals = [[days[i], days[i + 1]] for i in range(n_sessions)]
    syms = ['A', 'B', 'C', 'D', 'E', 'F']
    mkt = rng.normal(0.0005, 0.01, size=(n_sessions, 1))
    idio = rng.normal(0.0, 0.015, size=(n_sessions, len(syms)))
    r = np.round(np.clip(mkt + idio, -0.09, 0.09), 6)
    complete_ret = {s: r[:, i].tolist() for i, s in enumerate(syms)}
    p_comp = {'schema_version': 'l4-dated-risk-v1', 'signal_date': days[-1], 'intervals': intervals, 'returns': complete_ret}
    p_comp['checksum'] = digest(p_comp)

    inc_ret = {s: list(complete_ret[s]) for s in syms}
    inc_ret['C'][10:20] = [None] * 10
    inc_ret['F'][:80] = [None] * 80  # 9 windows (< 20 -> ineligible)
    p_inc = {'schema_version': 'l4-dated-risk-v1', 'signal_date': days[-1], 'intervals': intervals, 'returns': inc_ret}
    p_inc['checksum'] = digest(p_inc)
    return p_comp, p_inc, syms


def _make_rich_scenario_fixture():
    """40 five-session windows (200 sessions) containing ALL 4 SPEC §4.2 structures simultaneously:
    - A, B: eligible (>= 20 windows each) with ZERO common observed windows (counts[A, B] == 0).
    - C: partial missing (30 windows, overlaps with both A and B).
    - D, E: complete (40 windows).
    - F: insufficient history (12 windows < 20 -> forbidden_buys).
    """
    rng = np.random.default_rng(102402)
    n_sessions = 200  # 40 five-session windows
    days = [str(date(2022, 6, 1) + timedelta(days=i)) for i in range(n_sessions + 1)]
    intervals = [[days[i], days[i + 1]] for i in range(n_sessions)]
    syms = ['A', 'B', 'C', 'D', 'E', 'F']
    mkt = rng.normal(0.0004, 0.012, size=(n_sessions, 1))
    idio = rng.normal(0.0, 0.016, size=(n_sessions, len(syms)))
    r = np.round(np.clip(mkt + idio, -0.09, 0.09), 6)
    ret = {s: r[:, i].tolist() for i, s in enumerate(syms)}
    # A observed only in first 100 sessions (20 windows), B only in last 100 sessions (20 windows) -> 0 common windows!
    ret['A'][100:] = [None] * 100
    ret['B'][:100] = [None] * 100
    # C missing 50 middle sessions (30 windows)
    ret['C'][50:100] = [None] * 50
    # F only 60 sessions (12 windows < 20 -> ineligible)
    ret['F'][:140] = [None] * 140
    pkt = {'schema_version': 'l4-dated-risk-v1', 'signal_date': days[-1], 'intervals': intervals, 'returns': ret}
    pkt['checksum'] = digest(pkt)
    return pkt, syms


def _make_indefinite_pre_psd_fixture():
    """Construct a valid pairwise dataset where pre-PSD R1 matrix has a negative eigenvalue
    (requires spectral flooring at 1e-8 and non-zero psd_correction_frobenius).
    """
    n_sessions = 150  # 30 windows
    days = [str(date(2022, 1, 3) + timedelta(days=i)) for i in range(n_sessions + 1)]
    intervals = [[days[i], days[i + 1]] for i in range(n_sessions)]
    syms = ['X', 'Y', 'Z']
    # Build 30 blocks:
    # Blocks 0..9: X and Y strongly +corr, Z missing
    # Blocks 10..19: Y and Z strongly +corr, X missing
    # Blocks 20..29: X and Z strongly -corr, Y missing
    # -> Each pair has 10 common windows (minimum_windows=10), pairwise corr(X,Y)~+1, corr(Y,Z)~+1, corr(X,Z)~-1 (non-PSD!)
    rng = np.random.default_rng(102403)
    base = rng.normal(0.0, 0.025, size=n_sessions)
    x = [None] * n_sessions
    y = [None] * n_sessions
    z = [None] * n_sessions
    for k in range(0, 50):
        x[k] = float(base[k])
        y[k] = float(base[k] + rng.normal(0.0, 0.0005))
    for k in range(50, 100):
        y[k] = float(base[k])
        z[k] = float(base[k] + rng.normal(0.0, 0.0005))
    for k in range(100, 150):
        x[k] = float(base[k])
        z[k] = float(-base[k] + rng.normal(0.0, 0.0005))
    pkt = {'schema_version': 'l4-dated-risk-v1', 'signal_date': days[-1], 'intervals': intervals,
           'returns': {'X': x, 'Y': y, 'Z': z}}
    pkt['checksum'] = digest(pkt)
    return pkt, syms


def test_switch_off_and_explicit_legacy_match_origin_main_bit_for_bit():
    p_comp, p_inc, syms = _make_fixed_fixtures()

    comp_default = measured_five_session_covariance(p_comp, syms, 20)
    comp_explicit = measured_five_session_covariance(p_comp, syms, 20, estimator=COVARIANCE_ESTIMATOR_LEGACY)
    assert comp_default == comp_explicit
    assert comp_default['checksum'] == ORIGIN_MAIN_COMPLETE_CHECKSUM
    assert comp_default['estimator'] == 'ledoit_wolf_on_compounded_five_session_returns'

    inc_default = measured_five_session_covariance(p_inc, syms, 20)
    inc_explicit = measured_five_session_covariance(p_inc, syms, 20, estimator=COVARIANCE_ESTIMATOR_LEGACY)
    assert inc_default == inc_explicit
    assert inc_default['checksum'] == ORIGIN_MAIN_INCOMPLETE_CHECKSUM
    assert inc_default['estimator'] == 'pairwise_compounded_returns_conservative_unknown_pairs_psd_spectral'
    assert inc_default['shrinkage'] is None


def test_r1_matches_card_1016_across_complete_missing_disjoint_ineligible_and_psd():
    p_comp, p_inc, syms = _make_fixed_fixtures()
    p_rich, rich_syms = _make_rich_scenario_fixture()
    p_indef, indef_syms = _make_indefinite_pre_psd_fixture()

    # Optional direct cross-check against Card #1016 script when present locally
    ref_mod = None
    if CARD_1016_SCRIPT.exists():
        spec = importlib.util.spec_from_file_location('compare_risk_estimators_ref', CARD_1016_SCRIPT)
        ref_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(ref_mod)

    cases = [
        ('complete', p_comp, syms, 20),
        ('incomplete', p_inc, syms, 20),
        ('rich_disjoint_and_ineligible', p_rich, rich_syms, 20),
        ('indefinite_pre_psd', p_indef, indef_syms, 10),
    ]
    for label, pkt, s_list, min_w in cases:
        out = measured_five_session_covariance(pkt, s_list, min_w, estimator=COVARIANCE_ESTIMATOR_R1)
        ref = _reference_estimate_r1(pkt, s_list, min_w)

        cov = np.asarray(out['covariance'], dtype=np.float64)
        max_diff = float(np.max(np.abs(cov - ref['covariance'])))
        assert max_diff <= 1e-12, f'{label}: diff={max_diff}'
        assert abs(float(out['shrinkage']) - ref['shrinkage']) <= 1e-14
        assert out['negative_eigenvalues'] == ref['negative_eigenvalues']
        assert abs(out['psd_correction_frobenius'] - ref['psd_correction_frobenius']) <= 1e-14
        assert np.max(np.abs(np.asarray(out['unknown_pair_diagonal_loading']) - ref['loading'])) <= 1e-14
        assert out['estimator'] == R1_ESTIMATOR_NAME
        assert out['method'] == 'observed_pairwise_nonoverlapping_five_session_returns'
        assert out['checksum'] == digest({k: v for k, v in out.items() if k != 'checksum'})
        # Strict PSD guarantee (1e-8 spectral floor)
        assert float(np.linalg.eigvalsh(cov)[0]) >= 1e-8 - 1e-15
        assert float(np.max(np.abs(cov - cov.T))) <= 1e-15

        if ref_mod is not None:
            ref_1016 = ref_mod.estimate_r1(pkt, s_list, min_w)
            assert float(np.max(np.abs(cov - ref_1016['covariance']))) <= 1e-14
            assert abs(float(out['shrinkage']) - float(ref_1016['shrinkage'])) <= 1e-14
            assert out['estimator'] == ref_1016['estimator']

    # Verify complete-data day STILL uses R1 (never takes legacy if observed.all() LedoitWolf branch!)
    comp_legacy = measured_five_session_covariance(p_comp, syms, 20, estimator=COVARIANCE_ESTIMATOR_LEGACY)
    comp_r1 = measured_five_session_covariance(p_comp, syms, 20, estimator=COVARIANCE_ESTIMATOR_R1)
    assert comp_r1['estimator'] == R1_ESTIMATOR_NAME
    assert comp_r1['estimator'] != comp_legacy['estimator']
    assert not np.allclose(comp_r1['covariance'], comp_legacy['covariance'])

    # Verify rich scenario invariants: disjoint pair (A, B) gets CS loading; F is forbidden & zero-coupled
    rich_r1 = measured_five_session_covariance(p_rich, rich_syms, 20, estimator=COVARIANCE_ESTIMATOR_R1)
    assert rich_r1['pair_observation_counts'][0][1] == 0
    assert rich_r1['unknown_pair_diagonal_loading'][0] > 0.0
    assert rich_r1['unknown_pair_diagonal_loading'][1] > 0.0
    assert rich_r1['forbidden_buys'] == ['F']
    rich_cov = np.asarray(rich_r1['covariance'])
    # Ineligible F has zero off-diagonal covariance with all eligible stocks (no pollution)
    assert np.allclose(rich_cov[5, :5], 0.0, atol=1e-15)
    assert np.allclose(rich_cov[:5, 5], 0.0, atol=1e-15)
    assert rich_cov[5, 5] >= 1e-8

    # Verify indefinite pre-PSD scenario actually triggered spectral flooring and recorded diagnostics
    indef_r1 = measured_five_session_covariance(p_indef, indef_syms, 10, estimator=COVARIANCE_ESTIMATOR_R1)
    assert indef_r1['negative_eigenvalues'] >= 1
    assert indef_r1['psd_correction_frobenius'] > 0.0
    assert float(np.linalg.eigvalsh(np.asarray(indef_r1['covariance']))[0]) >= 1e-8 - 1e-15


def test_r1_single_symbol_and_zero_variance_edge_cases():
    n_sessions = 100
    days = [str(date(2023, 1, 2) + timedelta(days=i)) for i in range(n_sessions + 1)]
    intervals = [[days[i], days[i + 1]] for i in range(n_sessions)]

    p1 = {'schema_version': 'l4-dated-risk-v1', 'signal_date': days[-1], 'intervals': intervals,
          'returns': {'A': [0.005 if i % 2 == 0 else -0.003 for i in range(n_sessions)]}}
    p1['checksum'] = digest(p1)
    out1 = measured_five_session_covariance(p1, ['A'], 20, estimator=COVARIANCE_ESTIMATOR_R1)
    assert out1['covariance'][0][0] >= 1e-8 and np.isfinite(out1['shrinkage'])

    p0 = {'schema_version': 'l4-dated-risk-v1', 'signal_date': days[-1], 'intervals': intervals,
          'returns': {'A': [0.0] * n_sessions, 'B': [0.0] * n_sessions}}
    p0['checksum'] = digest(p0)
    out0 = measured_five_session_covariance(p0, ['A', 'B'], 20, estimator=COVARIANCE_ESTIMATOR_R1)
    cov0 = np.asarray(out0['covariance'])
    assert np.isfinite(cov0).all() and float(np.linalg.eigvalsh(cov0)[0]) >= 1e-8 - 1e-15


@pytest.mark.parametrize('bad_value', ['', 'r1', 'R1', 'ledoit_wolf', 'constant_correlation_lw_v2', 0, 1, True, False, [], {}])
def test_unknown_or_invalid_estimator_fails_closed_everywhere(bad_value):
    p_comp, _, syms = _make_fixed_fixtures()
    with pytest.raises(ValueError, match='l4_measured_risk_estimator_invalid'):
        resolve_covariance_estimator(bad_value)
    with pytest.raises(ValueError, match='l4_measured_risk_estimator_invalid'):
        measured_five_session_covariance(p_comp, syms, 20, estimator=bad_value)

    bad_cfg = {
        'schema_version': SCHEMA,
        'rotation_mode': 'selected_ready_or_filled',
        'expiry': 'retain_until_next_seal',
        'require_matched_risk_horizon': True,
        'minimum_covariance_windows': 20,
        'covariance_estimator': bad_value,
    }
    with pytest.raises(ValueError, match='l4_sealed_execution_policy_invalid'):
        policy_covariance_estimator(bad_cfg)
    with pytest.raises(ValueError, match='l4_sealed_execution_policy_invalid'):
        execution_inputs({'sealedExecution': bad_cfg}, {}, syms, 'a' * 64, p_comp['signal_date'], 5)
    with pytest.raises(ValueError, match='l4_sealed_execution_policy_invalid'):
        aligned_covariance(bad_cfg, {}, syms, p_comp['signal_date'], 5, None)


def test_explicit_null_covariance_estimator_in_policy_fails_closed():
    p_comp, _, syms = _make_fixed_fixtures()
    null_cfg = {
        'schema_version': SCHEMA,
        'rotation_mode': 'selected_ready_or_filled',
        'expiry': 'retain_until_next_seal',
        'require_matched_risk_horizon': True,
        'minimum_covariance_windows': 20,
        'covariance_estimator': None,
    }
    with pytest.raises(ValueError, match='l4_sealed_execution_policy_invalid'):
        policy_covariance_estimator(null_cfg)
    with pytest.raises(ValueError, match='l4_sealed_execution_policy_invalid'):
        execution_inputs({'sealedExecution': null_cfg}, {}, syms, 'a' * 64, p_comp['signal_date'], 5)
    with pytest.raises(ValueError, match='l4_sealed_execution_policy_invalid'):
        aligned_covariance(null_cfg, {}, syms, p_comp['signal_date'], 5, None)


def test_aligned_covariance_rejects_estimator_mismatch_in_both_directions():
    p_comp, p_inc, syms = _make_fixed_fixtures()
    ev_legacy_comp = measured_five_session_covariance(p_comp, syms, 20, estimator=COVARIANCE_ESTIMATOR_LEGACY)
    ev_legacy_inc = measured_five_session_covariance(p_inc, syms, 20, estimator=COVARIANCE_ESTIMATOR_LEGACY)
    ev_r1_comp = measured_five_session_covariance(p_comp, syms, 20, estimator=COVARIANCE_ESTIMATOR_R1)
    ev_r1_inc = measured_five_session_covariance(p_inc, syms, 20, estimator=COVARIANCE_ESTIMATOR_R1)

    cfg_absent = {'require_matched_risk_horizon': True, 'minimum_covariance_windows': 20}
    cfg_legacy = {**cfg_absent, 'covariance_estimator': COVARIANCE_ESTIMATOR_LEGACY}
    cfg_r1 = {**cfg_absent, 'covariance_estimator': COVARIANCE_ESTIMATOR_R1}

    # Matching pairs succeed
    for cfg, ev in [(cfg_absent, ev_legacy_comp), (cfg_absent, ev_legacy_inc),
                    (cfg_legacy, ev_legacy_comp), (cfg_legacy, ev_legacy_inc),
                    (cfg_r1, ev_r1_comp), (cfg_r1, ev_r1_inc)]:
        mat, meta = aligned_covariance(cfg, {'five_session_risk_evidence': ev}, syms, p_comp['signal_date'], 5, None)
        assert np.array_equal(mat, np.asarray(ev['covariance']))
        assert meta['estimator'] == ev['estimator']

    # Policy wants R1, packet is legacy (complete or pairwise) -> MUST reject!
    for ev in (ev_legacy_comp, ev_legacy_inc):
        with pytest.raises(ValueError, match='l4_measured_covariance_estimator_mismatch'):
            aligned_covariance(cfg_r1, {'five_session_risk_evidence': ev}, syms, p_comp['signal_date'], 5, None)

    # Policy wants legacy (absent or explicit), packet is R1 -> MUST reject!
    for cfg in (cfg_absent, cfg_legacy):
        for ev in (ev_r1_comp, ev_r1_inc):
            with pytest.raises(ValueError, match='l4_measured_covariance_estimator_mismatch'):
                aligned_covariance(cfg, {'five_session_risk_evidence': ev}, syms, p_comp['signal_date'], 5, None)

    # Policy wants R1, packet omits estimator -> MUST reject!
    untagged = {k: v for k, v in ev_r1_comp.items() if k not in ('estimator', 'checksum')}
    untagged['checksum'] = digest(untagged)
    with pytest.raises(ValueError, match='l4_measured_covariance_estimator_mismatch'):
        aligned_covariance(cfg_r1, {'five_session_risk_evidence': untagged}, syms, p_comp['signal_date'], 5, None)

    # Policy wants R1, packet has invalid shrinkage=None -> MUST reject!
    bad_sh = {**{k: v for k, v in ev_r1_comp.items() if k != 'checksum'}, 'shrinkage': None}
    bad_sh['checksum'] = digest(bad_sh)
    with pytest.raises(ValueError, match='l4_measured_covariance_invalid'):
        aligned_covariance(cfg_r1, {'five_session_risk_evidence': bad_sh}, syms, p_comp['signal_date'], 5, None)


def test_live_runtime_warm_start_and_replay_produce_identical_r1_matrix():
    """SPEC §1.4 & §4.3: Live runtime, warm start (rebuild + frozen_override + _recompute_day_risk_checksum),
    and OPB arm replay all read sealedExecution.covariance_estimator and produce the exact same matrix.
    """
    from test_l4_distribution_runtime import fixture as runtime_fixture
    from services.l4_distribution_runtime import run as runtime_run
    from services import l4_opb_cutover_warm_start as warm

    rows, policy, base_returns = runtime_fixture()
    end = date.fromisoformat(policy['runtime']['signal_date'])
    # Build 130 weekday-like sessions (129 intervals -> 25 five-session windows)
    n_sessions = 130
    sessions = [str(end - timedelta(days=n_sessions - 1 - i)) for i in range(n_sessions)]
    syms = sorted(base_returns.keys())
    rng = np.random.default_rng(102404)
    prices_by_sym = {}
    payloads = []
    for s in syms:
        rets = rng.normal(0.0005, 0.014, size=n_sessions - 1)
        px = 100.0 * np.cumprod(np.r_[1.0, 1.0 + rets])
        prices_by_sym[s] = px
        bars = []
        for idx, d in enumerate(sessions):
            # Introduce a missing gap on symbol 'B' so we test non-complete path too
            val = None if (s == 'B' and 20 <= idx < 30) else float(px[idx])
            bars.append({'date': d, 'adj_close': val})
        payloads.append({'symbol': s, 'prices': bars})
    dated_history = build_dated_risk(payloads, signal_date=sessions[-1], lookback=n_sessions - 1)

    def market_q(sql, params):
        if sql.startswith('SELECT date FROM canonical_market_daily'):
            return [{'date': d} for d in reversed(sessions) if d <= params[1]][:params[2]]
        if 'adj_close' in sql:
            chunk, start_d, end_d = params[:-2], params[-2], params[-1]
            out = []
            for s in chunk:
                for idx, d in enumerate(sessions):
                    if not (start_d <= d <= end_d):
                        continue
                    if s == 'B' and 20 <= idx < 30:
                        continue
                    out.append({'stock_id': s, 'date': d, 'source': 'finlab.price', 'adj_close': float(prices_by_sym[s][idx])})
            return out
        return [{'stock_id': s, 'date': d, 'volume': 1e6} for s in params[:-2] for d in sessions[-20:]]

    policy_r1 = deepcopy(policy)
    policy_r1['constraints']['covariance_horizon_sessions'] = 5
    policy_r1['sealedExecution'] = {
        'schema_version': SCHEMA,
        'rotation_mode': 'selected_ready_or_filled',
        'expiry': 'retain_until_next_seal',
        'require_matched_risk_horizon': True,
        'minimum_covariance_windows': 20,
        'covariance_estimator': COVARIANCE_ESTIMATOR_R1,
    }

    # 1) Live runtime path (l4_distribution_runtime.py:443)
    live_plan = runtime_run(deepcopy(rows), deepcopy(policy_r1), return_history=dated_history)[0]['_l4_portfolio_plan']
    live_ev = live_plan['risk_evidence']['measured_covariance_horizon']
    assert live_ev['estimator'] == R1_ESTIMATOR_NAME
    assert isinstance(live_ev['shrinkage'], float) and 0.0 <= live_ev['shrinkage'] <= 1.0

    # 2) Warm start rebuild path (l4_opb_cutover_warm_start.py:562)
    _, warm_ev = warm.rebuild_five_session_risk_evidence(
        market_q, syms, day=sessions[-1], lookback=n_sessions - 1, minimum_windows=20,
        covariance_estimator=policy_r1['sealedExecution']['covariance_estimator'],
    )
    assert warm_ev['checksum'] == live_ev['checksum']
    assert warm_ev['estimator'] == R1_ESTIMATOR_NAME

    # 3) Warm start _recompute_day_risk_checksum path (l4_opb_cutover_warm_start.py:964)
    class _StubClient:
        def __init__(self, fn):
            self.query = fn
    clients = {
        'market': _StubClient(market_q),
        'paper': _StubClient(lambda sql, params: [{'symbol': s} for s in syms]),
    }
    policy_probe = deepcopy(policy_r1)
    policy_probe['constraints']['return_history_lookback_sessions'] = n_sessions - 1
    probe_cs = warm._recompute_day_risk_checksum(policy_probe, day=sessions[-1], plan_id='p' * 64, clients=clients)
    assert probe_cs == live_ev['checksum']

    # 4) Warm start evidence injected into runtime -> exact same plan & weights as live runtime!
    policy_warm_injected = deepcopy(policy_r1)
    policy_warm_injected['runtime']['five_session_risk_evidence'] = deepcopy(warm_ev)
    warm_plan = runtime_run(deepcopy(rows), policy_warm_injected, return_history=dated_history)[0]['_l4_portfolio_plan']
    assert warm_plan['weights'] == live_plan['weights']
    assert warm_plan['risk_evidence']['measured_covariance_horizon']['checksum'] == live_ev['checksum']

    # 5) Cross-estimator guard: injecting legacy warm evidence into an R1 policy fails closed!
    _, warm_legacy_ev = warm.rebuild_five_session_risk_evidence(
        market_q, syms, day=sessions[-1], lookback=n_sessions - 1, minimum_windows=20,
        covariance_estimator=COVARIANCE_ESTIMATOR_LEGACY,
    )
    assert warm_legacy_ev['checksum'] != live_ev['checksum']
    policy_mismatch = deepcopy(policy_r1)
    policy_mismatch['runtime']['five_session_risk_evidence'] = warm_legacy_ev
    with pytest.raises(ValueError, match='l4_measured_covariance_estimator_mismatch'):
        runtime_run(deepcopy(rows), policy_mismatch, return_history=dated_history)

    # 6) Switch off (absent covariance_estimator): legacy runtime produces legacy estimator & distinct checksum
    policy_off = deepcopy(policy_r1)
    del policy_off['sealedExecution']['covariance_estimator']
    off_plan = runtime_run(deepcopy(rows), policy_off, return_history=dated_history)[0]['_l4_portfolio_plan']
    assert off_plan['risk_evidence']['measured_covariance_horizon']['estimator'] in LEGACY_ESTIMATOR_NAMES
    assert off_plan['risk_evidence']['measured_covariance_horizon']['checksum'] == warm_legacy_ev['checksum']


def test_r1_covariance_allocates_cleanly_with_forbidden_ineligible_and_disjoint_pairs():
    p_rich, syms = _make_rich_scenario_fixture()
    ev = measured_five_session_covariance(p_rich, syms, 20, estimator=COVARIANCE_ESTIMATOR_R1)
    cov = np.asarray(ev['covariance'], dtype=np.float64)
    res = allocate(
        symbols=syms,
        expected_gross=[0.025, 0.022, 0.018, 0.015, 0.012, 0.050],
        covariance=cov,
        current_weights=[0.0] * len(syms),
        forbidden_buys=ev['forbidden_buys'],
        exposure_cap=0.68,
        name_cap=0.20,
        min_weight=0.05,
        max_positions=4,
        buy_cost=0.00035625,
        sell_cost=0.00335625,
        risk_aversion=2.0,
        tolerance=1e-8,
        time_limit=30.0,
    )
    assert res['proof']['within_tolerance'] is True
    assert res['proof']['absolute_objective_gap'] <= 1e-8
    # Ineligible 'F' has highest gross return (0.050) but MUST remain 0 due to forbidden_buys!
    assert res['weights']['F'] == 0.0
    assert sum(res['weights'].values()) > 0.0


def test_warm_replay_warm_day_and_opb_arm_replay_forward_covariance_estimator(monkeypatch):
    """Verify replay_warm_day and OPB arm replay both honor sealedExecution.covariance_estimator."""
    from test_l4_opb_cutover_warm_start import IDENTITY, _book, _canonical_sessions, _ensemble, _table
    from services import l4_opb_arm_replay as arm_replay
    from services import l4_opb_cutover_warm_start as warm
    from services.l4_opb_selection import MARKET_PROXY_DEFAULT
    from services.r33_rank_pool import POOL_SOURCE

    table = _table()
    calendar = sorted(table['calendar_index'], key=table['calendar_index'].get)
    day = calendar[30]
    sessions = _canonical_sessions(130, end_day=day)
    symbols, raws = _book()
    oof_rows = [
        {'prediction_date': day, 'symbol': s, 'model_name': m, 'raw_score': float(v), 'fold_id': 'w1'}
        for s, per_m in raws.items() for m, v in per_m.items()
    ]
    rng = np.random.default_rng(102405)
    base_prices = {s: 100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.015, size=len(sessions))) for s in symbols}

    day_dt = date.fromisoformat(day)
    future_sessions = [str(day_dt + timedelta(days=k)) for k in range(1, 6)]
    cutover_bday = str(day_dt + timedelta(days=10))
    windows = {
        'w1': {
            'train_end': calendar[20],
            'test_start': calendar[28],
            'test_end': calendar[35],
        }
    }
    pool = (sorted(symbols), {'source': POOL_SOURCE, 'signal_date': day,
                              'screener_run_id': 'run-1', 'membership_sha256': 'p' * 64})

    def market_q(sql, params):
        if 'date>?' in sql:
            return [{'date': d} for d in future_sessions]
        if sql.startswith('SELECT date FROM canonical_market_daily'):
            return [{'date': d} for d in reversed(sessions) if d <= params[1]][:params[2]]
        if 'adj_close' in sql:
            chunk, start_d, end_d = params[:-2], params[-2], params[-1]
            return [
                {'stock_id': s, 'date': d, 'source': 'finlab.price', 'adj_close': float(base_prices[s][i])}
                for s in chunk for i, d in enumerate(sessions) if start_d <= d <= end_d
            ]
        return [{'stock_id': s, 'date': d, 'volume': 1e6} for s in params[:-2] for d in sessions[-20:]]

    captured = {}

    def fake_replay_day_v3(**kwargs):
        captured['override'] = kwargs['frozen_override']
        runtime = {
            'signal_date': day,
            'l3_identity': {'cohort_id': 'old'},
            'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
            'account': {'holdings': []},
            'predictions': {},
        }
        out_rt, _ = kwargs['frozen_override'](deepcopy(runtime), [{'symbol': s} for s in symbols])
        captured['evidence'] = out_rt['five_session_risk_evidence']
        return {'status': 'materialized', 'rows': 5}

    monkeypatch.setattr(arm_replay, 'replay_day_v3', fake_replay_day_v3)

    class _Stub:
        def __init__(self, fn):
            self.query = fn

    live = {
        'artifact': {'l3_identity': {**IDENTITY, 'cohort_id': 'c1'}, 'model_checksum': 'm' * 64},
        'constraints': {'return_history_lookback_sessions': 129, 'covariance_horizon_sessions': 5},
        'opb': {'market_proxy': MARKET_PROXY_DEFAULT},
        'sealedExecution': {
            'schema_version': SCHEMA,
            'rotation_mode': 'selected_ready_or_filled',
            'expiry': 'retain_until_next_seal',
            'require_matched_risk_horizon': True,
            'minimum_covariance_windows': 20,
            'covariance_estimator': COVARIANCE_ESTIMATOR_R1,
        },
    }
    clients = {'market': _Stub(market_q), 'paper': _Stub(lambda *_: []), 'learning': _Stub(lambda *_: [])}
    out = warm.replay_warm_day(
        live=live, day=day, cutover_business_date=cutover_bday,
        oof_rows=oof_rows, windows=windows, table=table,
        ensemble=_ensemble(), clients=clients, pool=pool,
        alpha_policy={}, round_trip_cost=0.0037125,
    )
    assert out['status'] == 'materialized'
    ev_warm = captured['evidence']
    assert ev_warm['estimator'] == R1_ESTIMATOR_NAME

    # Direct call with the exact same canonical payloads matches replay_warm_day bit-for-bit!
    payloads = warm.load_canonical_risk_payloads(market_q, sorted(symbols), day=day, lookback=129)
    pkt = build_dated_risk(payloads, signal_date=day, lookback=129)
    ev_direct = measured_five_session_covariance(pkt, sorted(symbols), 20, estimator=COVARIANCE_ESTIMATOR_R1)
    assert ev_warm['checksum'] == ev_direct['checksum']
    assert ev_warm['covariance'] == ev_direct['covariance']


def test_kv_manifest_registers_covariance_estimator_switch_without_optuna():
    manifest = json.loads((REPO_ROOT / 'config' / 'kv' / 'manifest.json').read_text(encoding='utf-8'))
    field = manifest['keys']['trading:config']['fields']['l4Distribution.sealedExecution.covariance_estimator']
    assert field['owner'] == 'trading:config'
    assert field['optional'] is True
    assert field['optuna'] is False
    assert field['absent_means'] == COVARIANCE_ESTIMATOR_LEGACY
    assert tuple(field['enum']) == COVARIANCE_ESTIMATORS


@pytest.mark.parametrize('matched', [None, False])
def test_r1_without_matched_risk_horizon_fails_closed(matched):
    """R1 requested but the five-session matrix switched off: reject, never use the daily matrix silently."""
    cfg = {
        'schema_version': SCHEMA,
        'rotation_mode': 'selected_ready_or_filled',
        'expiry': 'retain_until_next_seal',
        'covariance_estimator': COVARIANCE_ESTIMATOR_R1,
    }
    if matched is not None:
        cfg['require_matched_risk_horizon'] = matched
    with pytest.raises(ValueError, match='l4_sealed_execution_policy_invalid'):
        execution_inputs({'sealedExecution': cfg}, {}, ['A'], 'a' * 64, '2023-05-01', 5)
    cfg['covariance_estimator'] = COVARIANCE_ESTIMATOR_LEGACY
    assert execution_inputs({'sealedExecution': cfg}, {}, ['A'], 'a' * 64, '2023-05-01', 5)[0] is cfg


@pytest.mark.parametrize('shape', ['mean_corr_above_0_99', 'mean_corr_below_lower_bound'])
def test_r1_matches_reference_when_average_correlation_is_clipped(shape):
    """Both r_bar bounds (0.99 and -0.95/(n-1)) must be the Card #1016 values."""
    rng = np.random.default_rng(102406)
    n_sessions = 150
    days = [str(date(2022, 1, 3) + timedelta(days=i)) for i in range(n_sessions + 1)]
    base = rng.normal(0.0, 0.02, size=n_sessions)
    noise = rng.normal(0.0, 0.0002, size=(n_sessions, 2))
    sign = 1.0 if shape == 'mean_corr_above_0_99' else -1.0
    # Different scales so the clipped target differs from the sample matrix.
    ret = {'A': (base + noise[:, 0]).tolist(), 'B': (sign * 0.5 * base + noise[:, 1]).tolist()}
    pkt = {'schema_version': 'l4-dated-risk-v1', 'signal_date': days[-1],
           'intervals': [[days[i], days[i + 1]] for i in range(n_sessions)], 'returns': ret}
    pkt['checksum'] = digest(pkt)
    out = measured_five_session_covariance(pkt, ['A', 'B'], 20, estimator=COVARIANCE_ESTIMATOR_R1)
    ref = _reference_estimate_r1(pkt, ['A', 'B'], 20)
    cov = np.asarray(out['covariance'])
    raw_corr = np.corrcoef(np.asarray([np.prod(1.0 + np.asarray(v).reshape(-1, 5), axis=1) for v in ret.values()]))[0, 1]
    assert raw_corr > 0.99 if sign > 0 else raw_corr < -0.95
    assert out['shrinkage'] > 0.0          # otherwise the target (and its clip) would not matter
    assert float(np.max(np.abs(cov - ref['covariance']))) <= 1e-12
    assert abs(out['shrinkage'] - ref['shrinkage']) <= 1e-14
