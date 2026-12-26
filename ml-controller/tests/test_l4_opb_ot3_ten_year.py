"""SPEC §4.3 tests (Items 1-9) + CR r1 F1-F9 & SPEC §8 #1-#10 regression/mutation tests for Card #871."""
from __future__ import annotations

import asyncio
from copy import deepcopy
import json
import math
from pathlib import Path
import sys
from types import SimpleNamespace

import numpy as np
import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / 'tools') not in sys.path:
    sys.path.insert(0, str(ROOT / 'tools'))

from hmm_test_support import certified_contract as _hmm_contract
from services import (
    l3_equal_weight_bundle,
    l4_distribution_runtime,
    l4_opb_arm_replay,
    l4_opb_cutover_warm_start,
    paired_nav_collection,
    r33_crossfit_serving,
    r33_switch,
)
from services.active8_score_semantics import MODEL_SCORE_LINEAGE_SCHEMA_VERSION, MODEL_TARGET_SEMANTIC_VERSION
from services.l4_distribution import digest
from services.l4_distribution_lifecycle import ACCEPTANCE_CHECKS, prepare_paper_release
from services.l4_opb_selection import (
    LEDGER_SCHEMA_V2,
    LEDGER_SCHEMA_V3,
    OPB_SCHEMA_V3,
    POLICY_SCHEMA,
    PRIOR_SCHEMA,
    REWARD_EXECUTION_AWARE,
    REWARD_EXPOSURE_NORMALIZED,
    ROUND_TRIP_COST,
    ROW_CUTOVER_WARM_START,
    ROW_LIVE,
    arm_policies,
    context_identity,
    critical_value_with_prior,
    merge_prior_and_live,
    overlap_floored_live_se,
    overlap_se_factor,
    prior_effective_se,
    select_arm,
    validate_arms,
    validate_prior,
)
from services.l4_policy_activation import (
    expected_configuration,
    next_opb_policy,
    opb_change_document,
    validate_activation_chain,
)
from services.l4_release_packet import prepare_policy_opb_packet
from services.r33_calibration_job import POOL_SOURCE, fit_calibration, pool_score_table
from services.r33_crossfit_serving import (
    HINGE_ESTIMATOR,
    build_score_weighting_calibrations_from_bundle,
    build_score_weighting_hinge,
    build_serving_table,
    hinge_value,
)
from services.r33_ensemble import build_ensemble, serving_view
from services.r33_isotonic_calibration import checksum, family_equal_weights, model_family, pool_scores
from services.r33_rank_pool import build_rank_pool, validate_rank_pool
import opb_prior

DAY = '2026-12-15'
EVIDENCE_THROUGH = '2026-10-01'
GOLDEN_717_PATH = Path(__file__).resolve().parent / 'fixtures' / 'opb_ot3_717_golden.json'
MODELS_9 = (
    'LightGBM', 'ExtraTrees', 'TabM', 'GNN',
    'LightGBM_MKT0', 'ExtraTrees_MKT0', 'ExtraTrees_MKT9', 'ExtraTrees_MKT16', 'LightGBM_NOETF',
)
SYMBOLS = ('2330', '2317', '2454', '2308', '2881', '2882')
SECTORS = {'2330': 'TECH', '2317': 'TECH', '2454': 'TECH', '2308': 'TECH', '2881': 'FIN', '2882': 'FIN'}
ENVELOPE = {'exposure_cap': 0.8, 'name_cap': 0.25, 'max_positions': 5, 'min_weight': 0.02, 'buy_cost': 0.001, 'sell_cost': 0.004}


def _make_oof_and_pool(models=MODELS_9, *, n_days=25):
    """Deterministic synthetic OOF and L2 pool where LightGBM/ExtraTrees and TabM/GNN disagree cleanly."""
    rng = np.random.default_rng(20261222)
    dates = [f'2026-09-{d:02d}' for d in range(1, 31)] + [f'2026-10-{d:02d}' for d in range(1, 20)]
    cal = dates[:n_days + 6]
    rows = []
    pool_by_date = {}
    for di in range(n_days):
        d = cal[di]
        known = cal[di + 5]
        pool_by_date[d] = set(SYMBOLS)
        latent = rng.normal(0, 1, len(SYMBOLS))
        noise_tree = rng.normal(0, 1, len(SYMBOLS))
        target = 0.025 * latent + rng.normal(0, 0.005, len(SYMBOLS))
        for si, sym in enumerate(SYMBOLS):
            for m in models:
                fam = model_family(m)
                raw = float(latent[si] + rng.normal(0, 0.15)) if fam in ('TabM', 'GNN') else float(0.2 * latent[si] + 0.8 * noise_tree[si] + rng.normal(0, 0.1))
                rows.append({
                    'prediction_date': d,
                    'symbol': sym,
                    'model_name': m,
                    'raw_score': raw,
                    'target_return': float(target[si]),
                    'label_known_date': known,
                    'entry_limit_up': False,
                })
    return pl.DataFrame(rows), pool_by_date


def _build_r33_fixture(models=MODELS_9, *, n_days=25, cohort_id='2026-12', variant='mean_z'):
    oof, pool_by_date = _make_oof_and_pool(models, n_days=n_days)
    source = fit_calibration(
        oof=oof, pool_by_date=pool_by_date, round_trip_cost=0.004,
        inputs={'manifest_checksum': 'a' * 64}, models=models, variant=variant,
    )
    serving_cal = build_serving_table(source=source, oof=oof, pool_by_date=pool_by_date, estimator=HINGE_ESTIMATOR)
    fam_cal = build_score_weighting_hinge(source=source, oof=oof, pool_by_date=pool_by_date, score_weighting='family_equal')
    base_artifacts = {
        m: {'artifact_id': f'{m}:v1', 'version': 'v1', 'checksum': checksum({'m': m})}
        for m in models
    }
    ensemble = build_ensemble(
        cohort_id=cohort_id,
        base_artifacts=base_artifacts,
        source_bundle={
            'path': f'r33/{cohort_id}/bundle.json',
            'sha256': 'b' * 64,
            'manifest_checksum': 'a' * 64,
            'oof_checks_checksum': 'c' * 64,
            'source_calibration_checksum': source['payload_checksum'],
        },
        serving_calibration=serving_cal,
        validation={
            'decision': 'PASS', 'oof_checks_status': 'pass',
            'pit_certified': True, 'pit_certification_sha256': 'd' * 64,
        },
    )
    l3_identity = {
        'schema_version': 'paired-nav-formal-ml-baseline-v1',
        'artifact_id': ensemble['artifact_id'],
        'cohort_id': ensemble['cohort_id'],
        'payload_checksum': ensemble['payload_checksum'],
        'base_artifact_set_checksum': ensemble['base_artifact_set_checksum'],
    }
    bundle = l3_equal_weight_bundle.build_bundle(
        l3_identity=l3_identity, ensemble=ensemble, training_label_known_max='2026-11-30',
    )
    receipt = {
        'schema_version': 'l4-paper-acceptance-v1',
        'acceptance_mode': 'paper_experiment',
        'efficacy_status': 'unproven',
        'model_checksum': bundle['model_checksum'],
        'l3_identity_checksum': digest(l3_identity),
        'feature_schema': bundle['feature_schema'],
        'checks': {k: True for k in ACCEPTANCE_CHECKS},
        'source_evidence_checksum': 'e' * 64,
        'experiment_authorization': {
            'scope': 'paper', 'approved': True,
            'source_reference': 'test-ot3', 'model_checksum': bundle['model_checksum'],
        },
    }
    released = prepare_paper_release(bundle, receipt, signal_date=DAY)
    return ensemble, l3_identity, released, fam_cal


def _make_predictions_and_pool(ensemble, l3_identity, *, score_weighting_calibrations=None, raw_override=None):
    models = tuple(ensemble['model_order'])
    versions = {m: ensemble['base_artifacts'][m]['version'] for m in models}
    predictions = {}
    for idx, sym in enumerate(SYMBOLS):
        raw_scores = {}
        for m in models:
            if raw_override and (sym, m) in raw_override:
                raw_scores[m] = raw_override[(sym, m)]
            elif model_family(m) in ('TabM', 'GNN'):
                raw_scores[m] = float(idx + 1) * 10.0  # 2882 highest, 2330 lowest
            else:
                raw_scores[m] = float(len(SYMBOLS) - idx) * 10.0  # 2330 highest, 2882 lowest
        predictions[sym] = {
            'model_score_lineage': {
                'schema_version': MODEL_SCORE_LINEAGE_SCHEMA_VERSION,
                'target_semantic_version': MODEL_TARGET_SEMANTIC_VERSION,
                'run_date': DAY,
                'model_order': list(models),
                'artifact_versions': dict(versions),
                'raw_scores': raw_scores,
            },
        }
    pool_receipt = {
        'source': POOL_SOURCE, 'signal_date': DAY, 'screener_run_id': 'run-1',
        'membership_sha256': checksum(sorted(SYMBOLS)),
    }
    snapshot = build_rank_pool(
        signal_date=DAY, pool=(list(SYMBOLS), pool_receipt), predictions=predictions,
        holdings=['2330'], ensemble=ensemble, l3_identity=l3_identity,
        score_weighting_calibrations=score_weighting_calibrations,
    )
    for sym in SYMBOLS:
        predictions[sym]['ensemble_v2'] = serving_view(predictions[sym], ensemble, cost=0.004)
    return predictions, snapshot


_UNSET = object()


def _make_runtime_policy(released, l3_identity, predictions, snapshot, *, arms=None, prior=None,
                         score_weighting_calibrations=None, max_per_sector=2, max_per_sector_range=None,
                         reward=REWARD_EXPOSURE_NORMALIZED, simulations=2000,
                         arm_reference_exposure_cap=_UNSET):
    opb_cfg = {
        'schema_version': OPB_SCHEMA_V3,
        'enabled': True,
        'reward': reward,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20,
        'family_error_rate': 0.10,
        'hac_lag_sessions': 4,
        'critical_value_simulations': simulations,
        'min_exposure_ratio': 0.5,
        'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
        'cutover_warm_start': {'enabled': False, 'max_observations': 0},
        'arms': arms or [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}],
    }
    if arm_reference_exposure_cap is _UNSET:
        if prior is not None:
            opb_cfg['arm_reference_exposure_cap'] = 0.45
    elif arm_reference_exposure_cap is not None:
        opb_cfg['arm_reference_exposure_cap'] = arm_reference_exposure_cap
    if prior is not None:
        opb_cfg['prior'] = prior
    if score_weighting_calibrations is not None:
        opb_cfg['score_weighting_calibrations'] = score_weighting_calibrations
    risk_limits = {
        'exposure_cap': 0.8,
        'name_cap': 0.25,
        'max_positions': 5,
        'min_trade_value': 20_000.0,
        'buys_halted': False,
        'max_per_sector': max_per_sector,
        'correlation_threshold': 0.99,
        'correlation_window': 60,
        'min_correlation_overlap': 20,
    }
    if max_per_sector_range is not None:
        risk_limits['max_per_sector_range'] = list(max_per_sector_range)
    policy = {
        'policy_schema': POLICY_SCHEMA,
        'scope': 'paper',
        'artifact': released,
        'constraints': {
            'alpha_strength': 1.0,
            'risk_aversion': 2.0,
            'turnover_penalty': 0.0,
            'l2_penalty': 0.0,
            'max_cluster_weight': 0.8,
            'cluster_edge_threshold': None,
            'cluster_threshold_quantile': 0.9,
            'sector_concentration_cap': 0.8,
            'covariance_horizon_sessions': 5,
            'return_history_lookback_sessions': 252,
            'cost_objective': ROUND_TRIP_COST,
        },
        'opb': opb_cfg,
        'runtime': {
            'signal_date': DAY,
            'l3_identity': l3_identity,
            'account': {
                'schema_version': 'l4-account-context-v1',
                'account_id': 1,
                'signal_date': DAY,
                'complete': True,
                'nav': 1_000_000.0,
                'available_cash': 850_000.0,
                'holdings': [{'symbol': '2330', 'sector': 'TECH', 'shares': 150, 'price': 1000.0, 'market_value': 150_000.0}],
                'locked_symbols': [],
                'forbidden_buys': [],
                'name_caps': {},
                'risk_limits': risk_limits,
                'fees': {'buy_cost': 0.001, 'sell_cost': 0.004},
                'account_anchor': {'order_watermark': 1, 'cash': 850_000.0, 'positions': [{'symbol': '2330', 'shares': 150}], 'settlement': {'unsettledBuyAmount': 0, 'unsettledSellAmount': 0}},
            },
            'predictions': predictions,
            'r33_rank_pool': snapshot,
        },
    }
    policy['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(policy, l3_identity)
    return policy


def _make_recommendations():
    return [
        {'symbol': sym, 'sector': SECTORS[sym], 'eligible_for_pending_buy': 1, 'risk_skip': False}
        for sym in SYMBOLS
    ]


def _make_return_history():
    rng = np.random.default_rng(777)
    return {sym: [float(x) for x in rng.normal(0.0, 0.015, 80)] for sym in SYMBOLS}


def _make_ledger_rows(policy, l3_identity, *, arm_deltas: dict[str, list[float]], market: list[float],
                      start_month: str = '2026-10', reward=REWARD_EXPOSURE_NORMALIZED, exit_window: int | None = None):
    ctx = context_identity(policy, l3_identity)
    digests = {arm['id']: arm['definition_digest'] for arm in arm_policies(policy, ENVELOPE)}
    rows = []
    n = len(market)
    yr, mo = (int(x) for x in start_month.split('-'))
    for i in range(n):
        m_cur = mo + (i // 20)
        y_cur = yr + (m_cur - 1) // 12
        m_cur = ((m_cur - 1) % 12) + 1
        d_idx = (i % 20) + 1
        day = f'{y_cur:04d}-{m_cur:02d}-{d_idx:02d}'
        known = f'{y_cur:04d}-{m_cur:02d}-{d_idx + 1:02d}'
        for arm_id, d_hex in digests.items():
            delta = 0.0 if arm_id == 'base' else float(arm_deltas[arm_id][i])
            row = {
                'context_identity': ctx,
                'signal_date': day,
                'known_date': known,
                'arm_digest': d_hex,
                'session_offset': 1,
                'schema_version': LEDGER_SCHEMA_V3 if reward == REWARD_EXECUTION_AWARE else LEDGER_SCHEMA_V2,
                'reward_semantic': reward,
                'row_kind': ROW_LIVE,
                'status': 'complete',
                'delta': delta,
                'market_piece': float(market[i]),
                'arm_exposure': 0.8,
                'base_exposure': 0.8,
                'weights_json': json.dumps({'2330': 0.4 if arm_id == 'base' else 0.5, '2317': 0.4 if arm_id == 'base' else 0.3}),
                'current_json': json.dumps({'2330': 0.15}),
            }
            if reward == REWARD_EXECUTION_AWARE:
                row['exit_window'] = int(exit_window or 20)
                row['exec_identical'] = 1 if arm_id == 'base' else 0
            rows.append(row)
    return rows


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 1 (+ §8 #10 / F9 / CR r2 N1 / CR r4 F1): No prior, no new keys => matches PR #717 golden
# (covers BOTH cold_start_base AND learned_policy; kills M1 mutation; cross-CPU float tolerant!)
# ---------------------------------------------------------------------------
_GOLDEN_FLOAT_REL_TOL = 1e-9
_GOLDEN_FLOAT_ABS_TOL = 1e-12


def _assert_recursive_golden_equal(actual, expected, *, path: str = '$') -> None:
    """Recursively compare actual against golden: keys, strings, ints, bools, None exact;
    floats compared with math.isclose(rel_tol=1e-9, abs_tol=1e-12) so cross-CPU ULP noise
    in arm_statistics/proof never flakes while any behavioral change fails immediately."""
    assert type(actual) is type(expected), (
        f'{path}: type mismatch actual={type(actual).__name__}({actual!r}) '
        f'expected={type(expected).__name__}({expected!r})'
    )
    if isinstance(actual, dict):
        assert set(actual.keys()) == set(expected.keys()), (
            f'{path}: keys mismatch extra={sorted(set(actual) - set(expected))} '
            f'missing={sorted(set(expected) - set(actual))}'
        )
        for key in sorted(actual.keys()):
            _assert_recursive_golden_equal(actual[key], expected[key], path=f'{path}.{key}')
    elif isinstance(actual, list):
        assert len(actual) == len(expected), f'{path}: list len actual={len(actual)} expected={len(expected)}'
        for idx, (a_item, e_item) in enumerate(zip(actual, expected, strict=True)):
            _assert_recursive_golden_equal(a_item, e_item, path=f'{path}[{idx}]')
    elif isinstance(actual, float):
        assert math.isfinite(actual) and math.isfinite(expected), (
            f'{path}: non-finite float actual={actual!r} expected={expected!r}'
        )
        assert math.isclose(actual, expected, rel_tol=_GOLDEN_FLOAT_REL_TOL, abs_tol=_GOLDEN_FLOAT_ABS_TOL), (
            f'{path}: float mismatch actual={actual!r} expected={expected!r} '
            f'diff={abs(actual - expected)!r}'
        )
    else:
        assert actual == expected, f'{path}: value mismatch actual={actual!r} expected={expected!r}'


def _assert_matches_717_golden(actual_plan: dict, golden_plan: dict) -> None:
    """Compare against PR #717 golden: verify plan_id self-integrity and recursively compare
    EVERY remaining field (including proof and opb.arm_statistics) with exact non-float equality
    and math.isclose(rel_tol=1e-9, abs_tol=1e-12) for floats."""
    assert actual_plan['plan_id'] == digest({k: v for k, v in actual_plan.items() if k != 'plan_id'})
    assert actual_plan['proof']['within_tolerance'] is True
    actual_body = {k: v for k, v in actual_plan.items() if k != 'plan_id'}
    golden_body = {k: v for k, v in golden_plan.items() if k != 'plan_id'}
    _assert_recursive_golden_equal(actual_body, golden_body)


def test_1_golden_comparator_float_tolerance_boundaries():
    """CR r4 F1: 1e-14 ULP noise passes; 1e-6 behavioral drift and any non-float mismatch fail."""
    golden = json.loads(GOLDEN_717_PATH.read_text(encoding='utf-8'))['learned_policy']

    def _with_plan_id(plan: dict) -> dict:
        out = deepcopy(plan)
        out['plan_id'] = digest({k: v for k, v in out.items() if k != 'plan_id'})
        return out

    # 1e-14 perturbation in arm_statistics (cross-CPU ULP noise) -> PASSES
    tiny = deepcopy(golden)
    tiny['opb']['arm_statistics']['base']['effective_samples'] += 1e-14
    tiny['opb']['arm_statistics']['ra_3p5']['effective_samples'] -= 1e-14
    tiny['opb']['arm_statistics']['ra_3p5']['standard_error'] += 1e-19
    _assert_matches_717_golden(_with_plan_id(tiny), golden)

    # 1e-6 perturbation in arm_statistics -> FAILS (stats are NOT skipped!)
    drift_eff = deepcopy(golden)
    drift_eff['opb']['arm_statistics']['ra_3p5']['effective_samples'] += 1e-6
    with pytest.raises(AssertionError, match=r'arm_statistics\.ra_3p5\.effective_samples'):
        _assert_matches_717_golden(_with_plan_id(drift_eff), golden)

    drift_se = deepcopy(golden)
    drift_se['opb']['arm_statistics']['ra_3p5']['standard_error'] += 1e-6
    with pytest.raises(AssertionError, match=r'arm_statistics\.ra_3p5\.standard_error'):
        _assert_matches_717_golden(_with_plan_id(drift_se), golden)

    # Non-float mismatches (bool/int/string/key) -> FAIL strictly
    bad_str = deepcopy(golden)
    bad_str['opb']['arm_id'] = 'base'
    with pytest.raises(AssertionError, match=r'opb\.arm_id'):
        _assert_matches_717_golden(_with_plan_id(bad_str), golden)

    bad_bool_int = deepcopy(golden)
    bad_bool_int['opb']['arm_statistics']['ra_3p5']['samples'] = True
    with pytest.raises(AssertionError, match=r'type mismatch'):
        _assert_matches_717_golden(_with_plan_id(bad_bool_int), golden)

    extra_key = deepcopy(golden)
    extra_key['opb']['prior'] = {'used': False}
    with pytest.raises(AssertionError, match=r'keys mismatch'):
        _assert_matches_717_golden(_with_plan_id(extra_key), golden)


def test_1_no_prior_no_new_keys_byte_identical_to_717_golden(monkeypatch):
    monkeypatch.setattr(paired_nav_collection, 'allocator_source_identity', lambda: {'pinned': 'golden-717-72dd1433'})
    golden = json.loads(GOLDEN_717_PATH.read_text(encoding='utf-8'))
    assert golden['source_commit'] == '72dd1433d'

    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    assert 'weighting_schemes' not in snapshot
    rng = np.random.default_rng(123)
    ranks = rng.uniform(0, 1, (10, len(MODELS_9)))
    avail = np.ones_like(ranks, dtype=bool)
    s_default, z_default, uninf = pool_scores(ranks, avail, variant='mean_z', models=MODELS_9)
    assert np.array_equal(s_default, z_default.sum(axis=1) / len(MODELS_9))
    assert uninf == []

    policy = _make_runtime_policy(released, l3_identity, predictions, snapshot)
    recs = _make_recommendations()
    hist = _make_return_history()

    # Scenario A: cold_start_base compared byte-for-byte against #717 golden
    out_cold = l4_distribution_runtime.run(deepcopy(recs), deepcopy(policy), return_history=hist, reward_ledger=[])
    plan_cold = out_cold[0]['_l4_portfolio_plan']
    assert 'prior' not in plan_cold['opb']
    assert 'decision_reason' not in plan_cold['opb']
    assert 'score_weighting' not in plan_cold['r33_projection']
    for arm_stat in plan_cold['opb']['arm_statistics'].values():
        assert 'prior' not in arm_stat and 'live' not in arm_stat and 'posterior' not in arm_stat
    _assert_matches_717_golden(plan_cold, golden['cold_start_base'])
    assert plan_cold['opb']['status'] == 'cold_start_base'
    assert plan_cold['opb']['arm_id'] == 'base'

    # Scenario B: learned_policy (25 live days favoring ra_3p5) compared byte-for-byte against #717 golden
    rng_l = np.random.default_rng(1234)
    market = list(rng_l.normal(0.0, 0.01, 25))
    deltas = list(0.008 + rng_l.normal(0.0, 0.0015, 25))
    ledger = _make_ledger_rows(policy, l3_identity, arm_deltas={'ra_3p5': deltas}, market=market)
    out_learned = l4_distribution_runtime.run(deepcopy(recs), deepcopy(policy), return_history=hist, reward_ledger=ledger)
    plan_learned = out_learned[0]['_l4_portfolio_plan']
    assert plan_learned['opb']['status'] == 'learned_policy'
    assert plan_learned['opb']['arm_id'] == 'ra_3p5'
    _assert_matches_717_golden(plan_learned, golden['learned_policy'])


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 2 + CR r1 F1 (SPEC §8 #4, #9): Prior only (0, 1, 3, 8 identical live days)
# ---------------------------------------------------------------------------
def test_2_prior_only_zero_and_identical_live_days_selects_arm():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}, {'id': 'ra_8', 'risk_aversion': 8.0}]
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '1' * 64,
        'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'ten-year-test',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_3p5: {'mean': 0.0035, 'standard_error': 0.0002, 'sessions': 2019, 'residual_std': 0.0002 * math.sqrt(2019.0)},
            d_8: {'mean': 0.0001, 'standard_error': 0.0002, 'sessions': 2019, 'residual_std': 0.0002 * math.sqrt(2019.0)},
        },
    }
    policy = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=prior)

    # 0 live days -> selects ra_3p5 via prior_only_edge
    out = l4_distribution_runtime.run(_make_recommendations(), deepcopy(policy), return_history=_make_return_history(), reward_ledger=[])
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'ra_3p5'
    assert plan['opb']['status'] == 'learned_policy'
    assert plan['opb']['decision_reason'] == 'prior_only_edge'
    assert plan['opb']['prior']['used'] is True
    assert plan['opb']['prior']['reason'] == 'applied'
    assert plan['opb']['prior']['evidence_through'] == EVIDENCE_THROUGH
    st = plan['opb']['arm_statistics']['ra_3p5']
    expected_s0 = 0.0002 * math.sqrt(2019.0 / 250.0)
    assert math.isclose(st['prior']['s0'], expected_s0, rel_tol=1e-9)
    assert st['prior']['residual_std_rule'] == 'max_prior_live_conservative'
    assert math.isclose(st['posterior']['mean'], 0.0035, rel_tol=1e-12)
    assert math.isclose(st['posterior']['standard_error'], expected_s0, rel_tol=1e-9)
    assert st['live']['samples'] == 0
    assert st['posterior']['lower_bound'] > 0

    # F1 (SPEC §8 #4): 1, 3, and 8 live days where every arm's book equals base -> MUST keep prior!
    for n_days in (1, 3, 8):
        led = _make_ledger_rows(
            policy, l3_identity,
            arm_deltas={'ra_3p5': [0.0] * n_days, 'ra_8': [0.0] * n_days},
            market=[0.001 * ((i % 3) - 1) for i in range(n_days)],
        )
        for r in led:
            r['weights_json'] = json.dumps({'2330': 0.4})
        _, opb_ev = select_arm(
            policy, arm_policies(policy, ENVELOPE), led,
            identity=policy['opb']['approved_policy_identity'],
            context=context_identity(policy, l3_identity), signal_date=DAY, envelope=ENVELOPE,
        )
        assert opb_ev['arm_id'] == 'ra_3p5', f'failed for {n_days} identical live days: {opb_ev}'
        assert opb_ev['status'] == 'learned_policy'
        assert opb_ev['prior']['used'] is True
        assert opb_ev['prior']['reason'] == 'applied'
        assert opb_ev['decision_reason'] == 'prior_only_identical_live'
        arm_st = opb_ev['arm_statistics']['ra_3p5']
        assert arm_st['identical_to_base'] is True
        assert arm_st['prior']['used'] is True
        assert math.isclose(arm_st['posterior']['mean'], 0.0035, rel_tol=1e-12)
        assert math.isclose(arm_st['posterior']['standard_error'], expected_s0, rel_tol=1e-9)


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 3: Positive prior + strongly negative live => returns to base
# ---------------------------------------------------------------------------
def test_3_positive_prior_strongly_negative_live_returns_to_base():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})
    prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '2' * 64,
        'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'ten-year-test',
        'equivalent_sessions': 120,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_3p5: {'mean': 0.0012, 'standard_error': 0.00018, 'sessions': 2000, 'residual_std': 0.00018 * math.sqrt(2000.0)},
        },
    }
    policy = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=prior)
    rng = np.random.default_rng(42)
    n_live = 30
    market = list(rng.normal(0.0, 0.01, n_live))
    neg_deltas = list(-0.006 + rng.normal(0.0, 0.0015, n_live))
    ledger = _make_ledger_rows(policy, l3_identity, arm_deltas={'ra_3p5': neg_deltas}, market=market)
    out = l4_distribution_runtime.run(_make_recommendations(), policy, return_history=_make_return_history(), reward_ledger=ledger)
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'base'
    assert plan['opb']['status'] == 'no_calibrated_edge'
    assert plan['opb']['decision_reason'] == 'posterior_below_threshold'
    st = plan['opb']['arm_statistics']['ra_3p5']
    assert st['prior']['mean'] > 0
    assert st['live']['mean'] < -0.003
    assert st['posterior']['mean'] < 0
    p0 = 1.0 / (st['prior']['s0'] ** 2)
    assert st['live']['effective_standard_error'] >= st['live']['standard_error']
    p1 = 1.0 / (st['live']['effective_standard_error'] ** 2)
    assert math.isclose(st['posterior']['mean'], (st['prior']['mean'] * p0 + st['live']['mean'] * p1) / (p0 + p1), rel_tol=1e-12)
    assert math.isclose(st['posterior']['standard_error'], (p0 + p1) ** -0.5, rel_tol=1e-12)


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 4 + CR r1 F5 (SPEC §8 #1-#3): L3 switch + opb_prior strict append/filter/lag
# ---------------------------------------------------------------------------
def test_4_l3_identity_change_keeps_prior_resets_live_and_append_tool(tmp_path):
    ensemble, l3_a, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_a)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})
    prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '3' * 64,
        'evidence_through': '2026-09-30',
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'ten-year-test',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {d_3p5: {'mean': 0.0035, 'standard_error': 0.0002, 'sessions': 2000, 'residual_std': 0.0002 * math.sqrt(2000.0)}},
    }
    policy_a = _make_runtime_policy(released, l3_a, predictions, snapshot, arms=arms, prior=prior)
    rng = np.random.default_rng(99)
    market = list(rng.normal(0.0, 0.01, 25))
    ledger_a = _make_ledger_rows(policy_a, l3_a, arm_deltas={'ra_3p5': list(-0.008 + rng.normal(0.0, 0.001, 25))}, market=market)
    _, opb_a = select_arm(
        policy_a, arm_policies(policy_a, ENVELOPE), ledger_a,
        identity=policy_a['opb']['approved_policy_identity'],
        context=context_identity(policy_a, l3_a), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_a['arm_id'] == 'base'
    assert opb_a['arm_statistics']['ra_3p5']['live']['samples'] == 25

    # Switch to new L3 identity B -> live resets to 0, prior stays valid!
    l3_b = {**l3_a, 'cohort_id': '2027-01', 'payload_checksum': 'f' * 64}
    policy_b = deepcopy(policy_a)
    policy_b['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(policy_b, l3_b)
    _, opb_b = select_arm(
        policy_b, arm_policies(policy_b, ENVELOPE), ledger_a,
        identity=policy_b['opb']['approved_policy_identity'],
        context=context_identity(policy_b, l3_b), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_b['arm_id'] == 'ra_3p5'
    assert opb_b['prior']['used'] is True
    assert opb_b['arm_statistics']['ra_3p5']['live']['samples'] == 0

    # F5: opb_prior.py --append requires --cutoff-date, --append-evidence, reads min_exposure_ratio & E_ref from --policy, derives lag, and rejects duplicates!
    import hashlib
    existing_path = tmp_path / 'prior.json'
    existing_ev_path = tmp_path / 'prior_evidence.json'
    rows_path = tmp_path / 'matured.json'
    policy_path = tmp_path / 'policy.json'
    out_path = tmp_path / 'next_prior.json'
    evidence_path = tmp_path / 'next_evidence.json'
    report_path = tmp_path / 'report.json'
    prior_ev_bytes = json.dumps({
        'mode': 'build',
        'evidence_through': prior['evidence_through'],
        'reward': prior['reward'],
        'arm_reference_exposure_cap': prior['arm_reference_exposure_cap'],
        'equivalent_sessions': prior['equivalent_sessions'],
        'live_bleed_guard_k': prior['live_bleed_guard_k'],
        'se_method': 'overlap_floor',
        'se_method_params': {'holding_window': 5, 'hac_lag': 4, 'overlap_floor': True},
        'arms': prior['arms'],
    }, sort_keys=True, separators=(',', ':')).encode('utf-8')
    prior = {**prior, 'evidence_sha256': hashlib.sha256(prior_ev_bytes).hexdigest()}
    existing_path.write_text(json.dumps(prior), encoding='utf-8')
    existing_ev_path.write_bytes(prior_ev_bytes)
    rows_path.write_text(json.dumps(ledger_a), encoding='utf-8')
    policy_path.write_text(json.dumps({'l4Distribution': {'opb': policy_a['opb']}}), encoding='utf-8')

    # Missing --cutoff-date fails CLI
    with pytest.raises(SystemExit):
        opb_prior.main(['build', '--input', str(rows_path), '--policy', str(policy_path), '--append', str(existing_path)])

    rc = opb_prior.main([
        'build', '--input', str(rows_path), '--policy', str(policy_path),
        '--append', str(existing_path), '--append-evidence', str(existing_ev_path),
        '--cutoff-date', '2026-12-01', '--out', str(out_path),
        '--evidence-out', str(evidence_path), '--report-out', str(report_path),
    ])
    assert rc == 0
    appended = validate_prior(json.loads(out_path.read_text(encoding='utf-8')))
    report = json.loads(report_path.read_text(encoding='utf-8'))
    assert report['derived_hac_lag'] == 4
    assert report['holding_window'] == 5
    assert report['arm_reference_exposure_cap'] == 0.45
    assert report['min_exposure_ratio'] == 0.5
    assert appended['arm_reference_exposure_cap'] == 0.45
    assert appended['evidence_through'] == '2026-11-06'
    assert appended['evidence_sha256'] != prior['evidence_sha256']
    assert hashlib.sha256(evidence_path.read_bytes()).hexdigest() == appended['evidence_sha256']
    assert appended['arms'][d_3p5]['sessions'] == 2025
    assert appended['arms'][d_3p5]['mean'] < prior['arms'][d_3p5]['mean']
    assert digest({}) not in appended['arms']

    # Re-appending the same batch MUST be rejected (no fake SE shrinkage!)
    with pytest.raises(ValueError, match='opb_prior_append_date_overlap'):
        opb_prior.main([
            'build', '--input', str(rows_path), '--policy', str(policy_path),
            '--append', str(out_path), '--append-evidence', str(evidence_path),
            '--cutoff-date', '2026-12-10', '--out', str(tmp_path / 'dup.json'),
        ])

    # Thin exposure rows are excluded identically to live _v3_series
    thin = deepcopy(ledger_a)
    for r in thin[-2:]:
        if r['arm_digest'] == d_3p5:
            r['arm_exposure'] = 0.01
            r['delta'] = 0.5
    ser_thin, _ = opb_prior.series_from_ledger_rows(
        thin, reward=REWARD_EXPOSURE_NORMALIZED, cutoff_date='2026-12-01', min_exposure_ratio=0.5,
    )
    assert len(ser_thin[d_3p5][0]) == 24
    assert max(ser_thin[d_3p5][0]) < 0.05

    # Mixed context_identity MUST fail closed
    mixed = ledger_a + [{**ledger_a[0], 'context_identity': 'other' * 8}]
    with pytest.raises(ValueError, match='opb_prior_multiple_contexts'):
        opb_prior.series_from_ledger_rows(
            mixed, reward=REWARD_EXPOSURE_NORMALIZED, cutoff_date='2026-12-01', min_exposure_ratio=0.5,
        )

    # cutover_warm_start rows within same context MUST be explicitly excluded
    with_warm = ledger_a + [{**r, 'signal_date': '2026-09-01', 'known_date': '2026-09-02', 'delta': 0.9, 'row_kind': ROW_CUTOVER_WARM_START}
                            for r in ledger_a[:2]]
    ser_no_warm, meta_warm = opb_prior.series_from_ledger_rows(
        with_warm, reward=REWARD_EXPOSURE_NORMALIZED, cutoff_date='2026-12-01', min_exposure_ratio=0.5,
    )
    assert meta_warm['warm_start_rows_excluded'] == 2
    assert len(ser_no_warm[d_3p5][0]) == 25
    assert max(ser_no_warm[d_3p5][0]) < 0.05

    # Execution-aware reward: lag MUST derive from holding window (H=20 -> lag=19), NO default 4!
    with pytest.raises(ValueError, match='opb_prior_exit_window_required'):
        opb_prior.derive_hac_lag(reward=REWARD_EXECUTION_AWARE, exit_window=None)
    assert opb_prior.derive_hac_lag(reward=REWARD_EXECUTION_AWARE, exit_window=20) == (19, 20)
    with pytest.raises(ValueError, match='opb_prior_lag_mismatch_holding_window'):
        opb_prior.build_prior(
            arm_series={d_3p5: (list(rng.normal(0.002, 0.001, 30)), list(rng.normal(0.0, 0.01, 30)),
                                [f'2026-08-{i+1:02d}' for i in range(30)])},
            reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
            allocator_note='h20', equivalent_sessions=250, live_bleed_guard_k=2.5,
            cutoff_date='2026-09-01', exit_window=20, lag=4,
        )


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 5 + F5 (SPEC §8 #1): Reward, evidence_through, or digest mismatch fails closed
# ---------------------------------------------------------------------------
def test_5_reward_evidence_through_or_digest_mismatch_fails_closed_with_reason():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})

    # 5a. Reward semantic mismatch
    bad_reward_prior = {
        'schema': PRIOR_SCHEMA, 'evidence_sha256': '4' * 64, 'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXECUTION_AWARE, 'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'mismatch-reward', 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'arms': {d_3p5: {'mean': 0.05, 'standard_error': 0.0001, 'sessions': 2000, 'residual_std': 0.002}},
    }
    p_bad_reward = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=bad_reward_prior)
    _, opb_r = select_arm(
        p_bad_reward, arm_policies(p_bad_reward, ENVELOPE), [],
        identity=p_bad_reward['opb']['approved_policy_identity'],
        context=context_identity(p_bad_reward, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_r['arm_id'] == 'base'
    assert opb_r['prior']['used'] is False
    assert opb_r['prior']['reason'] == 'reward_semantic_mismatch'
    assert opb_r['arm_statistics']['ra_3p5']['prior']['reason'] == 'reward_semantic_mismatch'

    # 5b. evidence_through >= signal_date (PIT violation!) -> prior rejected with dedicated reason
    for bad_date in (DAY, '2026-12-20'):
        stale_prior = {
            'schema': PRIOR_SCHEMA, 'evidence_sha256': '6' * 64, 'evidence_through': bad_date,
            'reward': REWARD_EXPOSURE_NORMALIZED, 'arm_reference_exposure_cap': 0.45,
            'allocator_note': 'future-prior', 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
            'arms': {d_3p5: {'mean': 0.05, 'standard_error': 0.0001, 'sessions': 2000, 'residual_std': 0.002}},
        }
        p_future = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=stale_prior)
        _, opb_f = select_arm(
            p_future, arm_policies(p_future, ENVELOPE), [],
            identity=p_future['opb']['approved_policy_identity'],
            context=context_identity(p_future, l3_identity), signal_date=DAY, envelope=ENVELOPE,
        )
        assert opb_f['arm_id'] == 'base'
        assert opb_f['prior']['used'] is False
        assert opb_f['prior']['reason'] == 'evidence_through_not_before_signal'
        assert opb_f['decision_reason'] == 'prior_rejected_evidence_through_not_before_signal:cold_start_base'
        assert opb_f['arm_statistics']['ra_3p5']['prior']['reason'] == 'evidence_through_not_before_signal'

    # 5c. definition_digest mismatch
    bad_digest_prior = {
        'schema': PRIOR_SCHEMA, 'evidence_sha256': '5' * 64, 'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXPOSURE_NORMALIZED, 'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'mismatch-digest', 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'arms': {digest({'risk_aversion': 9.9}): {'mean': 0.05, 'standard_error': 0.0001, 'sessions': 2000, 'residual_std': 0.002}},
    }
    p_bad_digest = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=bad_digest_prior)
    _, opb_d = select_arm(
        p_bad_digest, arm_policies(p_bad_digest, ENVELOPE), [],
        identity=p_bad_digest['opb']['approved_policy_identity'],
        context=context_identity(p_bad_digest, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_d['arm_id'] == 'base'
    assert opb_d['prior']['used'] is False
    assert opb_d['prior']['reason'] == 'definition_digest_mismatch'


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 6: Zero-edge simulation => false-leave rate <= family_error_rate
# ---------------------------------------------------------------------------
def test_6_zero_edge_simulation_controls_false_leave_rate():
    alpha = 0.10
    n_arms = 3
    eq_sessions = 120
    window, half_life, lag, sims = 60, 20.0, 4, 8000
    s0_unit = round(1.0 / math.sqrt(eq_sessions), 6)
    c_1arm = critical_value_with_prior(25, (s0_unit,), alpha, window, half_life, lag, sims)
    c_3arm = critical_value_with_prior(25, (s0_unit,) * n_arms, alpha, window, half_life, lag, sims)
    c_strict = critical_value_with_prior(25, (s0_unit,) * n_arms, 0.02, window, half_life, lag, sims)
    assert c_3arm > c_1arm > 1.0
    assert c_strict > c_3arm

    rng = np.random.default_rng(20261222)
    trials = 400
    false_leaves_prior_only = 0
    false_leaves_combined = 0
    c0 = critical_value_with_prior(0, (s0_unit,) * n_arms, alpha, window, half_life, lag, sims)
    for _ in range(trials):
        prior_arms = []
        live_arms = []
        live_mkt = list(rng.standard_normal(25))
        for _a in range(n_arms):
            hist_d = list(rng.standard_normal(500))
            hist_m = list(rng.standard_normal(500))
            est = opb_prior.estimate_arm_prior(hist_d, hist_m, lag=lag)
            prior_arms.append(est)
            live_d = list(rng.standard_normal(25))
            from services.l4_opb_selection import _decay_shares, _live_residual_std, market_neutral_edge
            ls = market_neutral_edge(live_d, live_mkt, window=window, half_life=half_life, lag=lag)
            rs = _live_residual_std(np.asarray(live_d), np.asarray(live_mkt), _decay_shares(25, half_life))
            live_arms.append((ls, rs))
        if any(p['mean'] - c0 * prior_effective_se(p, equivalent_sessions=eq_sessions)[0] > 0 for p in prior_arms):
            false_leaves_prior_only += 1
        any_leave = False
        live_shares_25 = _decay_shares(25, half_life)
        for p, (ls, rs) in zip(prior_arms, live_arms, strict=True):
            merged = merge_prior_and_live(
                p, ls, equivalent_sessions=eq_sessions, live_residual_std=rs,
                live_shares=live_shares_25, overlap_sessions=1,
            )
            if merged['mean'] - c_3arm * merged['standard_error'] > 0:
                any_leave = True
                break
        if any_leave:
            false_leaves_combined += 1

    mc_upper = alpha + 3.0 * math.sqrt(alpha * (1.0 - alpha) / trials)
    assert false_leaves_prior_only / trials <= mc_upper
    assert false_leaves_combined / trials <= mc_upper


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 7 + CR r1 F3 + M5 (SPEC §8 #5): family_equal dynamic weights + arm-scoped fail-closed
# ---------------------------------------------------------------------------
def test_7_family_equal_recomputes_and_arm_scoped_fail_closed_kills_m5(monkeypatch):
    w9 = dict(zip(MODELS_9, family_equal_weights(MODELS_9), strict=True))
    assert math.isclose(sum(w9.values()), 1.0, abs_tol=1e-12)
    assert math.isclose(w9['LightGBM'], 0.25 / 3, rel_tol=1e-12)
    assert math.isclose(w9['ExtraTrees_MKT9'], 0.25 / 4, rel_tol=1e-12)
    assert math.isclose(w9['TabM'], 0.25, rel_tol=1e-12)
    assert math.isclose(w9['GNN'], 0.25, rel_tol=1e-12)

    models_10 = (*MODELS_9[:8], 'TabM_MKT9', 'LightGBM_NOETF')
    w10 = dict(zip(models_10, family_equal_weights(models_10), strict=True))
    assert math.isclose(w10['TabM'], 0.125, rel_tol=1e-12)
    assert math.isclose(w10['TabM_MKT9'], 0.125, rel_tol=1e-12)
    assert math.isclose(w10['GNN'], 0.25, rel_tol=1e-12)

    # Low-level pool_scores still fails closed when a family is absent or uninformative
    rng = np.random.default_rng(7)
    ranks = rng.uniform(0, 1, (8, len(MODELS_9)))
    avail = np.ones_like(ranks, dtype=bool)
    gnn_idx = MODELS_9.index('GNN')
    avail[:, gnn_idx] = False
    with pytest.raises(ValueError, match='r33_family_equal_family_absent:GNN'):
        pool_scores(ranks, avail, variant='mean_z', models=MODELS_9, weights=family_equal_weights(MODELS_9), require_all_families=True)

    # M6: constant single-member family (GNN) in pool_score_table (offline calibration) MUST fail closed!
    oof_m6, pbd_m6 = _make_oof_and_pool(n_days=24)
    first_day = sorted(pbd_m6)[0]
    oof_const_gnn = oof_m6.with_columns(
        pl.when((pl.col('prediction_date') == first_day) & (pl.col('model_name') == 'GNN'))
        .then(pl.lit(5.0))
        .otherwise(pl.col('raw_score'))
        .alias('raw_score')
    )
    with pytest.raises(ValueError, match='r33_family_equal_family_absent:GNN'):
        pool_score_table(oof_const_gnn, pbd_m6, models=MODELS_9, score_weighting='family_equal')

    # F3 + M5: constant single-member family (GNN) in build_rank_pool marks ONLY family_equal unavailable;
    # base and daily plan still succeed cleanly (kills M5 if require_all_families=True is removed!).
    ensemble, l3_identity, released, fam_cal = _build_r33_fixture()
    ro = {(s, 'GNN'): 5.0 for s in SYMBOLS}
    predictions, snapshot = _make_predictions_and_pool(
        ensemble, l3_identity, score_weighting_calibrations={'family_equal': fam_cal}, raw_override=ro,
    )
    assert 'GNN' in snapshot['uninformative_models']
    fam_entry = snapshot['weighting_schemes']['family_equal']
    assert fam_entry['available'] is False
    assert 'r33_family_equal_family_absent:GNN' in fam_entry['unavailable_reason']
    assert fam_entry['rows'] == {}
    validate_rank_pool(snapshot, predictions)

    # Daily plan with strong prior on fam_eq excludes ONLY fam_eq and runs base cleanly!
    arms = [{'id': 'base'}, {'id': 'fam_eq', 'score_weighting': 'family_equal'}]
    prior = {
        'schema': PRIOR_SCHEMA, 'evidence_sha256': '7' * 64, 'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXPOSURE_NORMALIZED, 'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'f3-test', 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'arms': {digest({'score_weighting': 'family_equal'}): {'mean': 0.005, 'standard_error': 0.0002, 'sessions': 2000, 'residual_std': 0.002}},
    }
    policy = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=prior,
        score_weighting_calibrations={'family_equal': fam_cal},
    )
    out = l4_distribution_runtime.run(_make_recommendations(), deepcopy(policy), return_history=_make_return_history(), reward_ledger=[])
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'base'
    assert 'fam_eq' in plan['opb']['unavailable_arms']
    assert plan['opb']['arm_statistics']['fam_eq']['available'] is False

    # Post-selection project failure fallback: even if pre-check is bypassed and project() raises,
    # live run() excludes ONLY fam_eq and still produces a valid base plan!
    monkeypatch.setattr(l3_equal_weight_bundle, 'scheme_availability', lambda *a, **kw: (True, None))
    out2 = l4_distribution_runtime.run(_make_recommendations(), deepcopy(policy), return_history=_make_return_history(), reward_ledger=[])
    plan2 = out2[0]['_l4_portfolio_plan']
    assert plan2['opb']['arm_id'] == 'base'
    assert 'fam_eq' in plan2['opb']['unavailable_arms']


# ---------------------------------------------------------------------------
# CR r1 F2 + F6 (SPEC §8 #6 & §4.2): Cutover & prepare-opb gate source_calibration_checksum & variant
# ---------------------------------------------------------------------------
def test_f2_f6_cutover_and_prepare_opb_block_stale_calibration_and_fit_receipt(monkeypatch):
    ens1, l3_1, rel1, fam1 = _build_r33_fixture(n_days=25, cohort_id='2026-12')
    ens2, l3_2, rel2, fam2 = _build_r33_fixture(n_days=24, cohort_id='2027-01')
    ens2_restd, _, _, fam2_restd = _build_r33_fixture(n_days=24, cohort_id='2027-01', variant='mean_z_restandardized')
    assert ens1['source_bundle']['source_calibration_checksum'] != ens2['source_bundle']['source_calibration_checksum']

    pred2, snap2 = _make_predictions_and_pool(ens2, l3_2)
    arms = [{'id': 'base'}, {'id': 'fam_eq', 'score_weighting': 'family_equal'}]
    pol_stale = _make_runtime_policy(
        rel2, l3_2, pred2, snap2, arms=arms, score_weighting_calibrations={'family_equal': fam1},
    )
    static_stale = {k: v for k, v in pol_stale.items() if k != 'runtime'}

    # validate_opb_policy without ensemble MUST fail closed when score_weighting_calibrations is present
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_score_weighting_ensemble_required'):
        l4_distribution_runtime.validate_opb_policy(static_stale, static_stale['opb']['approved_policy_identity'], DAY)
    # validate_opb_policy with new ensemble + stale fam1 MUST fail closed on source_calibration_checksum
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_score_weighting_source_mismatch:family_equal'):
        l4_distribution_runtime.validate_opb_policy(static_stale, static_stale['opb']['approved_policy_identity'], DAY, ensemble=ens2)
    # validate_opb_policy with wrong variant MUST fail closed
    pol_bad_var = _make_runtime_policy(
        rel2, l3_2, pred2, snap2, arms=arms, score_weighting_calibrations={'family_equal': fam2_restd},
    )
    static_bad_var = {k: v for k, v in pol_bad_var.items() if k != 'runtime'}
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_score_weighting_variant_mismatch:family_equal'):
        l4_distribution_runtime.validate_opb_policy(static_bad_var, static_bad_var['opb']['approved_policy_identity'], DAY, ensemble=ens2)
    # validate_opb_policy with matching fam2 + ens2 PASSES
    pol_fresh = _make_runtime_policy(
        rel2, l3_2, pred2, snap2, arms=arms, score_weighting_calibrations={'family_equal': fam2},
    )
    static_fresh = {k: v for k, v in pol_fresh.items() if k != 'runtime'}
    l4_distribution_runtime.validate_opb_policy(static_fresh, static_fresh['opb']['approved_policy_identity'], DAY, ensemble=ens2)

    # next_opb_policy MUST fail closed without ensemble AND on stale calibration, and PASS with matching ensemble
    base_pol = _make_runtime_policy(rel2, l3_2, pred2, snap2, arms=[{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}])
    q = {k: v for k, v in base_pol.items() if k != 'runtime'}
    q['opb']['market_proxy'] = '0050'
    q['opb']['migration'] = {'x': 1}
    q['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(q, l3_2)
    opb_in = {k: v for k, v in q['opb'].items() if k not in ('approved_policy_identity', 'migration')}
    with pytest.raises(ValueError, match='opb_change_score_weighting_source_unverified'):
        next_opb_policy(q, {**opb_in, 'score_weighting_calibrations': {'family_equal': fam1}})
    with pytest.raises(ValueError, match='score_weighting_source_mismatch:family_equal'):
        next_opb_policy(q, {**opb_in, 'score_weighting_calibrations': {'family_equal': fam1}}, ensemble=ens2)
    with pytest.raises(ValueError, match='score_weighting_variant_mismatch:family_equal'):
        next_opb_policy(q, {**opb_in, 'score_weighting_calibrations': {'family_equal': fam2_restd}}, ensemble=ens2)
    ok_next = next_opb_policy(q, {**opb_in, 'score_weighting_calibrations': {'family_equal': fam2}}, ensemble=ens2)
    assert ok_next['opb']['score_weighting_calibrations']['family_equal']['payload_checksum'] == fam2['payload_checksum']

    # F6: build_score_weighting_calibrations_from_bundle fits calibrations and produces source checksum receipt
    oof2, pool2 = _make_oof_and_pool(n_days=24)
    src2 = fit_calibration(oof=oof2, pool_by_date=pool2, round_trip_cost=0.004,
                           inputs={'manifest_checksum': 'a' * 64}, models=MODELS_9, variant='mean_z')
    monkeypatch.setattr(r33_crossfit_serving, 'load_bundle_inputs', lambda bundle, **kw: (src2, oof2, pool2))
    cals, sw_receipt = build_score_weighting_calibrations_from_bundle(
        {'cohort_id': '2027-01', 'manifest_checksum': 'a' * 64},
        schemes=['family_equal'], bucket=None, ops_query=None,
    )
    assert cals['family_equal']['payload_checksum'] == fam2['payload_checksum']
    assert sw_receipt['source_calibration_checksum'] == src2['payload_checksum']
    assert sw_receipt['variant'] == 'mean_z'
    assert sw_receipt['schemes']['family_equal']['payload_checksum'] == fam2['payload_checksum']
    pkt = prepare_policy_opb_packet(
        raw_config={'l4Distribution': deepcopy(q)}, merged_config={'l4Distribution': deepcopy(q)},
        risk_config={'position': {'maxPerSector': 2}},
        opb={**opb_in, 'score_weighting_calibrations': cals},
        engineering_receipt={'ok': True}, source_reference='test-f6',
        ensemble=ens2,
        score_weighting_calibrations_receipt=sw_receipt,
    )
    assert pkt['score_weighting_calibrations_receipt']['source_calibration_checksum'] == src2['payload_checksum']
    # Passing stale ens1 against policy bound to ens2 MUST fail closed!
    with pytest.raises(ValueError, match='opb_change_score_weighting_ensemble_mismatch'):
        prepare_policy_opb_packet(
            raw_config={'l4Distribution': deepcopy(q)}, merged_config={'l4Distribution': deepcopy(q)},
            risk_config={'position': {'maxPerSector': 2}},
            opb={**opb_in, 'score_weighting_calibrations': {'family_equal': fam1}},
            engineering_receipt={'ok': True}, source_reference='test-n2-wrong-ens',
            ensemble=ens1,
        )
    # Unverified self-asserted source_calibration_checksum/variant bypass MUST NOT exist (CR r2 N2).
    with pytest.raises(TypeError):
        next_opb_policy(q, {**opb_in, 'score_weighting_calibrations': {'family_equal': fam1}},
                        source_calibration_checksum=fam1['inputs']['source_calibration_checksum'],
                        variant='mean_z')

    # F2 end-to-end: real r33_switch.prepare MUST block cutover when live OPB carries stale calibration
    # and MUST succeed when refreshed score_weighting_calibrations matching the new serving_table are passed.
    import test_r33_switch as sw_test
    sw_inputs = sw_test._inputs()
    sw_models = tuple(sw_inputs['serving_table']['model_order'])
    sw_oof_old, sw_pbd_old = _make_oof_and_pool(n_days=25)
    sw_oof_old = sw_oof_old.filter(pl.col('model_name').is_in(list(sw_models)))
    sw_src_old = fit_calibration(oof=sw_oof_old, pool_by_date=sw_pbd_old, round_trip_cost=0.004,
                                 inputs={'manifest_checksum': 'e' * 64}, models=sw_models, variant='mean_z')
    sw_stale_cal = build_score_weighting_hinge(
        source=sw_src_old, oof=sw_oof_old, pool_by_date=sw_pbd_old, score_weighting='family_equal',
    )
    sw_oof_new, sw_pbd_new = _make_oof_and_pool(n_days=24)
    sw_oof_new = sw_oof_new.filter(pl.col('model_name').is_in(list(sw_models)))
    sw_src_new = fit_calibration(oof=sw_oof_new, pool_by_date=sw_pbd_new, round_trip_cost=0.004,
                                 inputs={'manifest_checksum': 'f' * 64}, models=sw_models, variant='mean_z')
    sw_serving_new = build_serving_table(source=sw_src_new, oof=sw_oof_new, pool_by_date=sw_pbd_new, estimator=HINGE_ESTIMATOR)
    sw_fresh_cal = build_score_weighting_hinge(
        source=sw_src_new, oof=sw_oof_new, pool_by_date=sw_pbd_new, score_weighting='family_equal',
    )
    sw_inputs['bundle']['calibration']['payload_checksum'] = sw_src_new['payload_checksum']
    sw_inputs['serving_table'] = sw_serving_new
    sw_inputs['serving_sanity'] = sw_test._sanity(sw_serving_new, sw_inputs['merged_config']['fees'])
    sw_opb = {
        'schema_version': OPB_SCHEMA_V3, 'enabled': True, 'reward': REWARD_EXPOSURE_NORMALIZED,
        'arms': [{'id': 'base'}, {'id': 'fam_eq', 'score_weighting': 'family_equal'}],
        'score_weighting_calibrations': {'family_equal': sw_stale_cal},
        'approved_policy_identity': 'f0' * 32,
    }
    sw_inputs['merged_config']['l4Distribution']['opb'] = deepcopy(sw_opb)
    sw_inputs['raw_config']['l4Distribution']['opb'] = deepcopy(sw_opb)
    sw_inputs['old_admission']['configuration']['trading_config']['l4Distribution']['opb'] = deepcopy(sw_opb)
    sw_inputs['prior']['admission'] = deepcopy(sw_inputs['old_admission'])
    sw_inputs['prior']['configuration']['trading_config']['l4Distribution']['opb'] = deepcopy(sw_opb)
    sw_inputs['prior']['approval_checksum'] = digest({k: v for k, v in sw_inputs['prior'].items() if k != 'approval_checksum'})
    sw_inputs['runtime_before'] = deepcopy(sw_inputs['prior'])
    with pytest.raises((ValueError, RuntimeError), match='score_weighting_calibrations|source_mismatch'):
        r33_switch.prepare(**deepcopy(sw_inputs))
    pkt_sw = r33_switch.prepare(**deepcopy(sw_inputs), score_weighting_calibrations={'family_equal': sw_fresh_cal})
    sw_out_cal = pkt_sw['approval']['configuration']['trading_config']['l4Distribution']['opb']['score_weighting_calibrations']['family_equal']
    assert sw_out_cal['inputs']['source_calibration_checksum'] == sw_src_new['payload_checksum']


# ---------------------------------------------------------------------------
# CR r1 F4 (SPEC §8 #7): Cutover warm-start MUST use past-only curve per scheme (strictly PIT)
# ---------------------------------------------------------------------------
def test_f4_warm_start_uses_past_only_curve_for_family_equal_and_rejects_full_sample():
    ens, l3, rel, fam_full = _build_r33_fixture(n_days=40)
    oof, pbd = _make_oof_and_pool(n_days=40)
    day = sorted(pbd)[33]
    base_table = pool_score_table(oof, pbd, models=MODELS_9)
    base_curve, base_rc = l4_opb_cutover_warm_start.past_only_curve(base_table, day)
    fam_table = pool_score_table(oof, pbd, models=MODELS_9, score_weighting='family_equal')
    fam_curve, fam_rc = l4_opb_cutover_warm_start.past_only_curve(fam_table, day)

    sub = oof.filter(pl.col('prediction_date') == day)
    scores = {}
    for r in sub.iter_rows(named=True):
        scores.setdefault(r['symbol'], {})[r['model_name']] = r['raw_score']
    receipt = {'source': POOL_SOURCE, 'signal_date': day, 'screener_run_id': 'r', 'membership_sha256': checksum(sorted(SYMBOLS))}

    # Without scheme_curves: project() MUST fail closed (never silently fall back to full-sample fam_full!)
    snap_no_scheme, ev_no_scheme = l4_opb_cutover_warm_start.warm_rank_pool(
        day=day, scores=scores, pool=(list(SYMBOLS), receipt), holdings=['2330'],
        ensemble=ens, l3_identity=l3, curve=base_curve, ehat_receipt=base_rc,
    )
    preds_no = {s: {'r33_rank_evidence': ev_no_scheme[s]} for s in ev_no_scheme}
    with pytest.raises(ValueError, match='r33_score_weighting_warm_start_past_only_missing:family_equal'):
        l3_equal_weight_bundle.project(
            snap_no_scheme, bundle=rel, identity=l3, signal_date=day,
            candidates=list(SYMBOLS), holdings=['2330'], predictions=preds_no,
            score_weighting='family_equal', score_weighting_calibrations={'family_equal': fam_full},
        )

    # With past-only scheme_curves: project() uses strictly past-only curve (differs from full-sample fam_full!)
    snap_pit, ev_pit = l4_opb_cutover_warm_start.warm_rank_pool(
        day=day, scores=scores, pool=(list(SYMBOLS), receipt), holdings=['2330'],
        ensemble=ens, l3_identity=l3, curve=base_curve, ehat_receipt=base_rc,
        scheme_curves={'family_equal': (fam_curve, fam_rc)},
    )
    preds_pit = {s: {'r33_rank_evidence': ev_pit[s]} for s in ev_pit}
    _, out_pit, _, _, _ = l3_equal_weight_bundle.project(
        snap_pit, bundle=rel, identity=l3, signal_date=day,
        candidates=list(SYMBOLS), holdings=['2330'], predictions=preds_pit,
        score_weighting='family_equal', score_weighting_calibrations={'family_equal': fam_full},
    )
    sc = np.array([out_pit[s]['score'] for s in SYMBOLS])
    used = np.array([out_pit[s]['expected_return_gross'] for s in SYMBOLS])
    expected_pit = hinge_value(fam_curve, sc)
    full_sample = hinge_value(fam_full['curve'], sc)
    assert np.allclose(used, expected_pit, atol=1e-12)
    assert not np.allclose(used, full_sample, atol=1e-6)


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 8 + CR r1 F7 (SPEC §8 #5): max_per_sector strict live, arm-scoped on replay
# ---------------------------------------------------------------------------
def test_8_max_per_sector_range_enforced_live_and_replay_isolated_for_old_snapshots():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms_s3 = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}, {'id': 'sector_3', 'max_per_sector': 3}]
    d_s3 = digest({'max_per_sector': 3})
    import hashlib
    s3_arms = {d_s3: {'mean': 0.004, 'standard_error': 0.0002, 'sessions': 2000, 'residual_std': 0.002}}
    s3_ev_bytes = json.dumps({
        'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'se_method': 'overlap_floor',
        'arms': s3_arms,
    }, sort_keys=True, separators=(',', ':')).encode('utf-8')
    prior_s3 = {
        'schema': PRIOR_SCHEMA, 'evidence_sha256': hashlib.sha256(s3_ev_bytes).hexdigest(), 'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXPOSURE_NORMALIZED, 'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'sector-cap-test', 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'arms': s3_arms,
    }

    # Absent maxPerSectorRange (pre-OT-3 snapshot): live decision STILL rejects
    pol_no_range = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms_s3, prior=prior_s3,
        max_per_sector=2, max_per_sector_range=None,
    )
    with pytest.raises(ValueError, match='l4_distribution_opb_max_per_sector_out_of_range'):
        l4_distribution_runtime.run(_make_recommendations(), deepcopy(pol_no_range), return_history=_make_return_history(), reward_ledger=[])

    # F7 (SPEC §8 #5): replay (forced_arm) on old snapshot lacking max_per_sector_range succeeds for base & ra_3p5!
    out_base = l4_distribution_runtime.run(_make_recommendations(), deepcopy(pol_no_range), return_history=_make_return_history(), reward_ledger=[], forced_arm='base')
    out_ra = l4_distribution_runtime.run(_make_recommendations(), deepcopy(pol_no_range), return_history=_make_return_history(), reward_ledger=[], forced_arm='ra_3p5')
    assert out_base[0]['_l4_portfolio_plan']['opb']['arm_id'] == 'base'
    assert out_ra[0]['_l4_portfolio_plan']['opb']['arm_id'] == 'ra_3p5'
    # Forcing the out-of-range arm itself STILL raises, and _is_challenger_solve_failure recognizes it for solve_failed booking!
    with pytest.raises(ValueError, match='l4_distribution_opb_max_per_sector_out_of_range') as exc_info:
        l4_distribution_runtime.run(_make_recommendations(), deepcopy(pol_no_range), return_history=_make_return_history(), reward_ledger=[], forced_arm='sector_3')
    assert l4_opb_arm_replay._is_challenger_solve_failure(exc_info.value) is True

    # maxPerSectorRange=[1, 3] => sector_3 accepted, selected by prior, and sealed into plan
    pol_ok = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms_s3, prior=prior_s3,
        max_per_sector=2, max_per_sector_range=[1, 3],
    )
    out = l4_distribution_runtime.run(_make_recommendations(), pol_ok, return_history=_make_return_history(), reward_ledger=[])
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'sector_3'
    assert plan['opb']['effective_constraints']['max_per_sector'] == 3
    assert plan['constraints']['membership_groups']['sector:TECH']['max_count'] == 3

    # prepare_policy_opb_packet enforces maxPerSectorRange fail-closed
    raw_cfg = {'l4Distribution': {k: v for k, v in pol_ok.items() if k != 'runtime'}}
    raw_cfg['l4Distribution']['opb']['market_proxy'] = '0050'
    raw_cfg['l4Distribution']['opb']['arms'] = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    raw_cfg['l4Distribution']['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(
        raw_cfg['l4Distribution'], l3_identity,
    )
    bad_opb = {k: v for k, v in raw_cfg['l4Distribution']['opb'].items() if k not in ('approved_policy_identity', 'migration')}
    bad_opb['arms'] = [{'id': 'base'}, {'id': 'sector_4', 'max_per_sector': 4}]
    with pytest.raises(ValueError, match='l4_distribution_opb_max_per_sector_out_of_range'):
        prepare_policy_opb_packet(
            raw_config=raw_cfg, merged_config=deepcopy(raw_cfg),
            risk_config={'position': {'maxPerSector': 2, 'maxPerSectorRange': [1, 3]}},
            opb=bad_opb, engineering_receipt={'ok': True}, source_reference='test-8',
            prior_evidence_bytes=s3_ev_bytes,
        )


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 9 + CR r1 F8 + M7 (SPEC §8 #8): One E-hat across extreme-vol admission & node_recommend sync
# ---------------------------------------------------------------------------
def test_9_downstream_ehat_consistent_extreme_vol_and_pipeline_node_recommend_kills_m7(monkeypatch):
    from graphs import daily_pipeline_v2 as graph
    from services import (
        l4_distribution_context,
        l4_risk_history,
        paired_nav_execution_environment,
        paired_nav_recommendation_path,
        recommendation_service,
        recommendation_source_context,
        trading_config_loader,
    )

    ensemble, l3_identity, released, fam_cal = _build_r33_fixture()
    calibrations = {'family_equal': fam_cal}
    # Give 2882 top TabM/GNN + positive Tree (high fam_eq score, lower base score) and
    # 2330 top Tree + low TabM/GNN (high base score, lower fam_eq score) so base and fam_eq
    # E-hats genuinely cross in BOTH directions on the real hinge curves!
    raw_override = {}
    tree_vals = {'2330': 60.0, '2317': 40.0, '2454': 30.0, '2308': 20.0, '2881': 10.0, '2882': 35.0}
    nn_vals = {'2330': 10.0, '2317': 20.0, '2454': 30.0, '2308': 40.0, '2881': 25.0, '2882': 60.0}
    for sym in SYMBOLS:
        for m in ensemble['model_order']:
            raw_override[(sym, m)] = nn_vals[sym] if model_family(m) in ('TabM', 'GNN') else tree_vals[sym]
    predictions, snapshot = _make_predictions_and_pool(
        ensemble, l3_identity, score_weighting_calibrations=calibrations, raw_override=raw_override,
    )
    validate_rank_pool(snapshot, predictions)

    base_ehat = {r['symbol']: r['expected_excess'] for r in snapshot['rows']}
    fam_ehat = {s: v['expected_excess'] for s, v in snapshot['weighting_schemes']['family_equal']['rows'].items()}
    # Pick a floor E* strictly between base and fam_eq for two symbols in opposite directions!
    sym_admit = next(s for s in SYMBOLS if fam_ehat[s] > base_ehat[s] + 1e-4)
    sym_block = next(s for s in SYMBOLS if base_ehat[s] > fam_ehat[s] + 1e-4)
    floor_admit = 0.5 * (base_ehat[sym_admit] + fam_ehat[sym_admit])
    floor_block = 0.5 * (base_ehat[sym_block] + fam_ehat[sym_block])

    arms = [{'id': 'base'}, {'id': 'fam_eq', 'score_weighting': 'family_equal'}]
    d_fam = digest({'score_weighting': 'family_equal'})
    prior = {
        'schema': PRIOR_SCHEMA, 'evidence_sha256': '9' * 64, 'evidence_through': EVIDENCE_THROUGH,
        'reward': REWARD_EXPOSURE_NORMALIZED, 'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'fam-eq-ehat-parity', 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'arms': {d_fam: {'mean': 0.004, 'standard_error': 0.0002, 'sessions': 2000, 'residual_std': 0.002}},
    }
    policy = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=prior,
        score_weighting_calibrations=calibrations,
    )

    # F8: Extreme-vol admission re-decided in BOTH directions under fam_eq!
    recs = _make_recommendations()
    for row in recs:
        if row['symbol'] == sym_admit:
            row['risk_skip'] = True
            row['alpha_context'] = {'risk_overlay': {
                'volatility_level': 'extreme', 'liquidity_level': 'normal', 'skip': True,
                'extreme_vol_admission': {'status': 'blocked_below_floor', 'ehat': base_ehat[sym_admit],
                                          'ehat_floor': floor_admit, 'gate_checksum': 'g' * 64},
            }}
        elif row['symbol'] == sym_block:
            row['risk_skip'] = False
            row['alpha_context'] = {'risk_overlay': {
                'volatility_level': 'extreme', 'liquidity_level': 'normal', 'skip': False,
                'extreme_vol_admission': {'status': 'admitted', 'ehat': base_ehat[sym_block],
                                          'ehat_floor': floor_block, 'gate_checksum': 'g' * 64},
            }}
    out = l4_distribution_runtime.run(deepcopy(recs), deepcopy(policy), return_history=_make_return_history(), reward_ledger=[])
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'fam_eq'
    by_row = {row['symbol']: row for row in out}
    # sym_admit: base blocked -> fam_eq ADMITS
    assert by_row[sym_admit]['alpha_context']['risk_overlay']['extreme_vol_admission']['status'] == 'admitted'
    assert by_row[sym_admit]['alpha_context']['risk_overlay']['extreme_vol_admission']['ehat'] == fam_ehat[sym_admit]
    assert by_row[sym_admit]['alpha_context']['risk_overlay']['skip'] is False
    assert by_row[sym_admit]['risk_skip'] is False
    assert sym_admit not in plan['forbidden_buys']
    # sym_block: base admitted -> fam_eq BLOCKS
    assert by_row[sym_block]['alpha_context']['risk_overlay']['extreme_vol_admission']['status'] == 'blocked_below_floor'
    assert by_row[sym_block]['alpha_context']['risk_overlay']['extreme_vol_admission']['ehat'] == fam_ehat[sym_block]
    assert by_row[sym_block]['alpha_context']['risk_overlay']['skip'] is True
    assert by_row[sym_block]['risk_skip'] is True
    assert sym_block in plan['forbidden_buys']

    # M7: Execute REAL daily_pipeline_v2.node_recommend(state) so mutating line 2966 to `pass` turns RED!
    preds_live = deepcopy(predictions)
    pol_live = deepcopy(policy)
    pol_live['runtime']['predictions'] = preds_live
    hist_live = _make_return_history()
    manifest = {
        'schema_version': graph.PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA,
        'active8_ensemble': deepcopy(l3_identity),
        'active8_action_authority': {
            **deepcopy(l3_identity),
            'schema_version': graph.ACTIVE8_ACTION_AUTHORITY_SCHEMA,
            'mode': graph.ACTIVE8_ACTION_MODE_PRODUCTION,
            'buy_authorized': True,
            'production_effect': True,
        },
    }
    state = {
        'run_date': DAY, 'producer_run_id': 'test-m7-ot3', 'decision_universe_frozen_at': f'{DAY}T10:00:00Z',
        'screener_recs': deepcopy(_make_recommendations()),
        'predictions': preds_live,
        'payloads': [{'symbol': s, 'prices': []} for s in SYMBOLS],
        'pipeline_modal_serving_context': {
            'schema_version': 'pipeline-modal-serving-context-v1',
            'serving_manifest': manifest,
            'serving_manifest_digest': graph._pipeline_modal_canonical_digest(manifest),
        },
    }
    static_pol = {k: v for k, v in pol_live.items() if k != 'runtime'}
    trading_cfg = {'ranking': {'enabled': True}, 'fees': {'commission': 0.001, 'tax': 0.003}, 'l4Distribution': static_pol}
    hmm_contract = _hmm_contract(DAY)
    monkeypatch.setattr(graph, 'kv_client', SimpleNamespace(get_json=lambda key, **kw: 1.0 if key == 'ml:persona_score_weight' else {}))
    monkeypatch.setattr(graph, '_resolve_runtime_regime_contract', lambda *a, **kw: hmm_contract)
    monkeypatch.setattr(trading_config_loader, 'load_merged_trading_config_with_contract',
                        lambda: SimpleNamespace(config=deepcopy(trading_cfg), contract=SimpleNamespace(degraded=False, malformed=False)))
    monkeypatch.setattr(recommendation_source_context, 'capture_recommendation_sources', lambda **kw: {'formal': {
        'pit_sector_alpha_by_symbol': {}, 'sector_load_error': None, 'fundamental_quality_by_symbol': {}}})
    monkeypatch.setattr(paired_nav_recommendation_path, 'run_and_capture_recommendation_path', lambda **kw: (
        {'recommendations': deepcopy(_make_recommendations()), 'sell_count': 0, 'filter_stage_diagnostics': {},
         'layer2_symbols': list(SYMBOLS), 'layer2_count': len(SYMBOLS), 'core_family_target_size': len(SYMBOLS)},
        {'status': 'recommendation_context_captured'}))
    monkeypatch.setattr(l4_opb_arm_replay, 'refresh_before_plan', lambda *a, **kw: {'status': 'skipped'})
    monkeypatch.setattr(l4_distribution_context, 'prepare_runtime_policy',
                        lambda **kw: {**deepcopy(pol_live), '_account_rewards': []})
    monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', lambda **kw: [])
    monkeypatch.setattr(paired_nav_collection, 'capture_allocator_return_history', lambda **kw: {
        'schema_version': 'allocator-return-history-context-v3', 'canonical_risk_payloads': [],
        'return_history': hist_live, 'held_risk_load': {'status': 'ok'},
    })
    monkeypatch.setattr(paired_nav_execution_environment, 'capture_pipeline_execution_environment', lambda **kw: {})
    monkeypatch.setattr(graph, 'LEARNING_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: [], batch_execute=lambda *a, **kw: None))
    monkeypatch.setattr(graph, 'CORE_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: [], batch_execute=lambda *a, **kw: None))

    def _run_alloc(**kw):
        res = recommendation_service.apply_sparse_tangent_allocation(
            kw['recommendations'], ranking_config=kw['ranking_config'], ensemble_v2_cfg=kw['ensemble_v2_cfg'],
            regime_label=kw['regime_label'], regime_surface=kw['regime_surface'], alpha_policy=kw['alpha_policy'],
            return_history=kw['return_history'], opb_reward_ledger=kw['opb_reward_ledger'],
        )
        return res, {'status': 'allocation_context_frozen', 'snapshot_id': 'f' * 64}

    monkeypatch.setattr(paired_nav_collection, 'run_and_capture_allocation', _run_alloc)
    node_out = asyncio.run(graph.node_recommend(state))
    synced_plan = node_out['l4_pending_plan']
    assert synced_plan['opb']['arm_id'] == 'fam_eq'
    # Attested base rank pool validation must STILL pass (r33_rank_evidence untouched)
    validate_rank_pool(snapshot, preds_live)
    for sym in SYMBOLS:
        expected = fam_ehat[sym]
        ev2 = preds_live[sym]['ensemble_v2']
        assert ev2['forecast_pct'] == expected
        assert ev2['forecast_return_5bar'] == expected
        assert ev2['r33']['expected_excess'] == expected
        assert ev2['score_weighting'] == 'family_equal'
        assert ev2['calibration_checksum'] == fam_cal['payload_checksum']
        assert ev2['weight_semantic'] == 'r33_family_equal_weight_denominator_roster'
        assert math.isclose(ev2['weights']['GNN'], 0.25, rel_tol=1e-6)
        assert ev2['signal_status'] == ('market_hold' if ev2['signal'] == 'HOLD' else 'qualified')


# ---------------------------------------------------------------------------
# CR r2 N2 (SPEC §8 #6): prepare-opb --r33-bundle & activation reapply MUST verify against live L3!
# ---------------------------------------------------------------------------
def test_n2_prepare_opb_cli_and_activation_reapply_reject_wrong_bundle_and_stale_source(monkeypatch, tmp_path, capsys):
    import hashlib
    import types
    import activate_l4_policy
    from services import r33_cutover

    # Build two distinct cohorts with identical roster: OLD (2026-12) and LIVE NEW (2027-01).
    oof1, pool1 = _make_oof_and_pool(n_days=25)
    src1 = fit_calibration(oof=oof1, pool_by_date=pool1, round_trip_cost=0.004,
                           inputs={'manifest_checksum': '1' * 64}, models=MODELS_9, variant='mean_z')
    serving1 = build_serving_table(source=src1, oof=oof1, pool_by_date=pool1, estimator=HINGE_ESTIMATOR)
    fam1 = build_score_weighting_hinge(source=src1, oof=oof1, pool_by_date=pool1, score_weighting='family_equal')
    bundle1_obj = {
        'cohort_id': '2026-12', 'manifest_checksum': '1' * 64,
        'calibration': {'payload_checksum': src1['payload_checksum']},
    }
    bundle1_raw = json.dumps(bundle1_obj, sort_keys=True).encode('utf-8')
    bundle1_path = tmp_path / 'old_bundle.json'
    bundle1_path.write_bytes(bundle1_raw)

    oof2, pool2 = _make_oof_and_pool(n_days=24)
    src2 = fit_calibration(oof=oof2, pool_by_date=pool2, round_trip_cost=0.004,
                           inputs={'manifest_checksum': '2' * 64}, models=MODELS_9, variant='mean_z')
    serving2 = build_serving_table(source=src2, oof=oof2, pool_by_date=pool2, estimator=HINGE_ESTIMATOR)
    fam2 = build_score_weighting_hinge(source=src2, oof=oof2, pool_by_date=pool2, score_weighting='family_equal')
    bundle2_obj = {
        'cohort_id': '2027-01', 'manifest_checksum': '2' * 64,
        'calibration': {'payload_checksum': src2['payload_checksum']},
    }
    bundle2_raw = json.dumps(bundle2_obj, sort_keys=True).encode('utf-8')
    bundle2_path = tmp_path / 'new_bundle.json'
    bundle2_path.write_bytes(bundle2_raw)
    bundle2_tampered_path = tmp_path / 'tampered_bundle.json'
    bundle2_tampered_path.write_bytes(bundle2_raw + b' ')

    base_artifacts = {m: {'artifact_id': f'{m}:v1', 'version': 'v1', 'checksum': checksum({'m': m})} for m in MODELS_9}
    ens2 = build_ensemble(
        cohort_id='2027-01',
        base_artifacts=base_artifacts,
        source_bundle={
            'path': 'r33/monthly_candidates/2027-01/bundle.json',
            'sha256': hashlib.sha256(bundle2_raw).hexdigest(),
            'manifest_checksum': '2' * 64,
            'oof_checks_checksum': 'c' * 64,
            'source_calibration_checksum': src2['payload_checksum'],
        },
        serving_calibration=serving2,
        validation={'decision': 'PASS', 'oof_checks_status': 'pass', 'pit_certified': True, 'pit_certification_sha256': 'd' * 64},
    )
    l3_2 = {
        'schema_version': 'paired-nav-formal-ml-baseline-v1',
        'artifact_id': ens2['artifact_id'], 'cohort_id': ens2['cohort_id'],
        'payload_checksum': ens2['payload_checksum'], 'base_artifact_set_checksum': ens2['base_artifact_set_checksum'],
    }
    rel2_raw = l3_equal_weight_bundle.build_bundle(l3_identity=l3_2, ensemble=ens2, training_label_known_max='2026-11-30')
    rel2 = prepare_paper_release(rel2_raw, {
        'schema_version': 'l4-paper-acceptance-v1', 'acceptance_mode': 'paper_experiment',
        'efficacy_status': 'unproven', 'model_checksum': rel2_raw['model_checksum'],
        'l3_identity_checksum': digest(l3_2), 'feature_schema': rel2_raw['feature_schema'],
        'checks': {k: True for k in ACCEPTANCE_CHECKS}, 'source_evidence_checksum': 'e' * 64,
        'experiment_authorization': {'scope': 'paper', 'approved': True, 'source_reference': 'n2', 'model_checksum': rel2_raw['model_checksum']},
    }, signal_date=DAY)
    pred2, snap2 = _make_predictions_and_pool(ens2, l3_2)
    base_pol = _make_runtime_policy(rel2, l3_2, pred2, snap2, arms=[{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}])
    live_l4 = {k: v for k, v in base_pol.items() if k != 'runtime'}
    live_l4['opb']['market_proxy'] = '0050'
    live_l4['opb']['migration'] = {'source_policy_identity': 'a' * 64}
    live_l4['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(live_l4, l3_2)
    live_trading = {'l4Distribution': live_l4}
    live_risk = {'position': {'maxPerSector': 2}}
    opb_base = {k: v for k, v in live_l4['opb'].items() if k not in ('approved_policy_identity', 'migration')}
    opb_no_cals = {**opb_base, 'arms': [{'id': 'base'}, {'id': 'fam_eq', 'score_weighting': 'family_equal'}]}
    opb_no_cals_file = tmp_path / 'opb_no_cals.json'
    opb_no_cals_file.write_text(json.dumps(opb_no_cals), encoding='utf-8')
    opb_stale_file = tmp_path / 'opb_stale.json'
    opb_stale_file.write_text(json.dumps({**opb_base, 'score_weighting_calibrations': {'family_equal': fam1}}), encoding='utf-8')
    opb_fresh_file = tmp_path / 'opb_fresh.json'
    opb_fresh_file.write_text(json.dumps({**opb_base, 'score_weighting_calibrations': {'family_equal': fam2}}), encoding='utf-8')
    receipt_file = tmp_path / 'eng_receipt.json'
    receipt_file.write_text(json.dumps({'ok': True}), encoding='utf-8')

    # Wire local-only stubs for tools/activate_l4_policy.py (ZERO cloud/prod calls).
    kv_store = {'trading:config': deepcopy(live_trading), 'trading:risk_config': deepcopy(live_risk)}
    fake_rc = types.SimpleNamespace(
        load_environment=lambda: {'source_sha': 'abc1234'},
        kv_get=lambda key: {'http_status': 200, 'body': deepcopy(kv_store[key])},
        request=lambda *a, **kw: {'http_status': 200, 'body': {}},
        gc=lambda *a, **kw: '[]',
    )
    monkeypatch.setitem(sys.modules, 'runtime_context', fake_rc)
    monkeypatch.setenv('STOCKVISION_WORKER_URL', 'http://localhost:8787')
    monkeypatch.setenv('STOCKVISION_AUTH_TOKEN', 'local-test')
    monkeypatch.setattr('services.worker_config_client.load_active_trading_config', lambda: deepcopy(live_trading))
    ens2_row = {'payload_json': json.dumps(ens2), 'payload_checksum': ens2['payload_checksum']}
    fake_domains = {
        'learning': types.SimpleNamespace(query=lambda sql, params: [ens2_row]),
        'ops': types.SimpleNamespace(query=lambda sql, params: []),
    }
    monkeypatch.setattr(
        'services.d1_domain_client.client_proxy_for_domain',
        lambda dom: fake_domains[dom.value if hasattr(dom, 'value') else str(dom)],
    )
    storage_mod = types.SimpleNamespace(Client=lambda: types.SimpleNamespace(bucket=lambda name: object()))
    import google.cloud
    monkeypatch.setitem(sys.modules, 'google.cloud.storage', storage_mod)
    monkeypatch.setattr(google.cloud, 'storage', storage_mod, raising=False)
    monkeypatch.setattr(
        r33_crossfit_serving, 'load_bundle_inputs',
        lambda bundle, **kw: (src1, oof1, pool1) if bundle['cohort_id'] == '2026-12' else (src2, oof2, pool2),
    )

    def _run_prepare_opb(out_dir, opb_path, extra_args=()):
        argv = [
            'prepare-opb', '--workspace-root', str(ROOT), '--out', str(out_dir), '--opb-file', str(opb_path),
            '--engineering-receipt', str(receipt_file), '--source-reference', 'test-n2',
            *extra_args,
        ]
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', *argv])
        activate_l4_policy.main()

    # N2-1: Live is NEW L3 (2027-01), operator passes OLD cohort bundle (2026-12) via --r33-bundle -> MUST FAIL CLOSED!
    with pytest.raises(ValueError, match='l4_opb_warm_start_bundle_checksum_mismatch'):
        _run_prepare_opb(tmp_path / 'out_old_bundle', opb_no_cals_file, ['--r33-bundle', str(bundle1_path)])

    # N2-2: Tampered bundle bytes (even matching cohort/manifest/cal fields) -> MUST FAIL CLOSED on sha256!
    with pytest.raises(ValueError, match='l4_opb_warm_start_bundle_checksum_mismatch'):
        _run_prepare_opb(tmp_path / 'out_tampered', opb_no_cals_file, ['--r33-bundle', str(bundle2_tampered_path)])

    # N2-3: Live is NEW L3 (2027-01), operator passes matching NEW bundle -> PASSES!
    # (Note: v3 -> v3 changes optional field `score_weighting_calibrations`, not arms+optional simultaneously.)
    opb_sw_only = {**opb_base, 'score_weighting_calibrations': {'family_equal': fam2}}
    opb_sw_only_file = tmp_path / 'opb_sw_only.json'
    opb_sw_only_file.write_text(json.dumps(opb_sw_only), encoding='utf-8')
    out_ok = tmp_path / 'out_ok'
    _run_prepare_opb(out_ok, opb_sw_only_file, ['--r33-bundle', str(bundle2_path)])
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out['status'] == 'prepared_locally'
    chain_ok = json.loads((out_ok / 'policy-chain.json').read_text(encoding='utf-8'))
    assert chain_ok[0]['activation']['score_weighting_source'] == {
        'ensemble_payload_checksum': ens2['payload_checksum'],
        'source_calibration_checksum': src2['payload_checksum'],
        'variant': 'mean_z',
    }
    assert (out_ok / 'score-weighting-receipt.json').is_file()

    # N2-4: Without --r33-bundle, stale fam1 in --opb-file -> MUST FAIL CLOSED against live_ensemble!
    with pytest.raises(ValueError, match='score_weighting_source_mismatch:family_equal'):
        _run_prepare_opb(tmp_path / 'out_stale', opb_stale_file)

    # N2-5: Without --r33-bundle, fresh fam2 in --opb-file -> PASSES against live_ensemble!
    out_fresh = tmp_path / 'out_fresh'
    _run_prepare_opb(out_fresh, opb_fresh_file)
    assert json.loads(capsys.readouterr().out)['status'] == 'prepared_locally'

    # N2-6: Activation document re-application MUST verify against live ensemble/cutover_evidence, NEVER trust self-claimed values!
    valid_act, next_trading = opb_change_document(
        live_trading, opb=opb_sw_only, engineering_receipt_checksum='e' * 64,
        source_reference='test-n2', ensemble=ens2,
    )
    state2 = {'trading_config': deepcopy(live_trading), 'risk_config': deepcopy(live_risk)}
    cutover_ev2 = {
        'ensemble': {'artifact_id': ens2['artifact_id'], 'payload_checksum': ens2['payload_checksum']},
        'calibration': {
            'source_payload_checksum': src2['payload_checksum'],
            'serving_table_checksum': serving2['payload_checksum'],
        },
    }
    # Without live ensemble or cutover_evidence -> MUST fail closed!
    with pytest.raises(ValueError, match='opb_change_score_weighting_source_unverified'):
        expected_configuration(state2, valid_act)
    # With live ensemble or cutover_evidence -> PASSES!
    assert expected_configuration(state2, valid_act, ensemble=ens2) == (next_trading, live_risk)
    assert expected_configuration(state2, valid_act, cutover_evidence=cutover_ev2) == (next_trading, live_risk)
    # CR r3 6th mutation killer: cutover_evidence with matching ensemble & source_payload_checksum
    # but mismatched serving_table_checksum MUST fail closed!
    cutover_ev_wrong_serving = deepcopy(cutover_ev2)
    cutover_ev_wrong_serving['calibration']['serving_table_checksum'] = serving1['payload_checksum']
    with pytest.raises(ValueError, match='opb_change_score_weighting_ensemble_mismatch'):
        expected_configuration(state2, valid_act, cutover_evidence=cutover_ev_wrong_serving)

    # Forged activation document with stale fam1 + forged score_weighting_source claiming ens2's payload_checksum + OLD S1:
    forged_opb = {**opb_base, 'score_weighting_calibrations': {'family_equal': fam1}}
    forged_l4 = deepcopy(live_l4)
    forged_l4['opb'] = {**deepcopy(forged_opb), 'migration': deepcopy(live_l4['opb']['migration'])}
    forged_l4['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(forged_l4, l3_2)
    forged_act = {
        **deepcopy(valid_act),
        'opb': forged_opb,
        'next_policy_checksum': digest(forged_l4),
        'next_policy_identity': forged_l4['opb']['approved_policy_identity'],
        'score_weighting_source': {
            'ensemble_payload_checksum': ens2['payload_checksum'],
            'source_calibration_checksum': src1['payload_checksum'],
            'variant': 'mean_z',
        },
    }
    with pytest.raises(ValueError, match='opb_change_score_weighting_source_unverified'):
        expected_configuration(state2, forged_act)
    with pytest.raises(ValueError, match='score_weighting_source_mismatch:family_equal'):
        expected_configuration(state2, forged_act, ensemble=ens2)
    with pytest.raises(ValueError, match='opb_change_score_weighting_ensemble_mismatch'):
        expected_configuration(state2, forged_act, cutover_evidence=cutover_ev2)
    before2 = {'trading_config': deepcopy(live_trading), 'risk_config': deepcopy(live_risk),
               'native_execution_policy': {'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': '0', 'LIVE_EXECUTION_SUBMIT_GUARD_ENABLED': '0'}}}
    after_forged = {**deepcopy(before2), 'trading_config': {'l4Distribution': forged_l4}}
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before2, after_forged, [forged_act], ensemble=ens2)
    with pytest.raises(RuntimeError, match='l4_execution_policy_activation_invalid'):
        validate_activation_chain(before2, after_forged, [forged_act], cutover_evidence=cutover_ev2)

    # N2-7: r33_cutover.verify_serving MUST check approval's OPB score_weighting_calibrations (post-cutover P1/P2 grant),
    # not just admission's cutover-time OPB block!
    fake_ev_full = {
        'ensemble': {'artifact_id': ens2['artifact_id'], 'payload_checksum': ens2['payload_checksum']},
        'artifacts': ens2['base_artifacts'],
        'base_artifact_set_checksum': ens2['base_artifact_set_checksum'],
        'candidate_bundle': {
            'cohort_id': ens2['cohort_id'],
            'path': ens2['source_bundle']['path'],
            'sha256': ens2['source_bundle']['sha256'],
            'manifest_checksum': ens2['source_bundle']['manifest_checksum'],
            'oof_checks_checksum': ens2['source_bundle']['oof_checks_checksum'],
            'oof_checks_status': 'pass',
            'pit_certified': True,
        },
        'calibration': {
            'source_payload_checksum': src2['payload_checksum'],
            'serving_table_checksum': serving2['payload_checksum'],
            'serving_table_path': f"r33/monthly_candidates/{ens2['cohort_id']}/crossfit_serving_table.{HINGE_ESTIMATOR}.json",
        },
    }
    admission2 = {'strategy_bundle': {'candidate_trading_config': deepcopy(live_trading)}}
    approval_stale = {
        'admission': admission2,
        'approved_r33_cutover': fake_ev_full,
        'configuration': {'trading_config': {'l4Distribution': forged_l4}},
    }
    approval_fresh = {
        'admission': admission2,
        'approved_r33_cutover': fake_ev_full,
        'configuration': {'trading_config': deepcopy(next_trading)},
    }
    with pytest.raises(RuntimeError, match='r33_cutover_invalid:score_weighting_calibrations'):
        r33_cutover.verify_serving(approval_stale, admission2, ens2)
    r33_cutover.verify_serving(approval_fresh, admission2, ens2)


# ---------------------------------------------------------------------------
# SPEC §10 #2 (CR r2 suggestion): No double-counting prior & live/warm rows (known_date <= evidence_through excluded!)
# ---------------------------------------------------------------------------
def test_spec10_no_double_count_excludes_known_date_le_evidence_through():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})

    # Build a 30-day live ledger spanning known_date 2026-10-02 .. 2026-11-11 with strongly NEGATIVE deltas (-0.02).
    prior_base = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'a' * 64,
        'evidence_through': '2026-11-11',  # Exact last known_date of the 30-day live ledger!
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec10-no-double-count',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {d_3p5: {'mean': 0.0035, 'standard_error': 0.0002, 'sessions': 2000, 'residual_std': 0.0002 * math.sqrt(2000.0)}},
    }
    pol_full_overlap = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=prior_base)
    pol_full_overlap['opb']['cutover_warm_start'] = {'enabled': True, 'max_observations': 10}
    pol_full_overlap['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(
        pol_full_overlap, l3_identity,
    )
    rng = np.random.default_rng(1010)
    n_days = 30
    market = list(rng.normal(0.0, 0.01, n_days))
    neg_deltas = list(-0.02 + rng.normal(0.0, 0.001, n_days))
    ledger_30 = _make_ledger_rows(pol_full_overlap, l3_identity, arm_deltas={'ra_3p5': neg_deltas}, market=market)
    assert max(r['known_date'] for r in ledger_30) == '2026-11-11'
    # Mark first 5 days as cutover_warm_start so BOTH live and warm rows are tested!
    warm_days = sorted({r['signal_date'] for r in ledger_30})[:5]
    for r in ledger_30:
        if r['signal_date'] in warm_days:
            r['row_kind'] = ROW_CUTOVER_WARM_START

    # Case A (CR r2 + SPEC §16): evidence_through == last known_date with -200 bp/day bleed ->
    # ALL 30 live+warm days MUST STILL be excluded from posterior merge (zero double-counting:
    # live.samples == 0, posterior == pure prior), while SPEC §16 live-bleed guard sees the 30
    # bleeding sessions in the 60-day same-context window and blocks ra_3p5!
    _, opb_all_excl = select_arm(
        pol_full_overlap, arm_policies(pol_full_overlap, ENVELOPE), ledger_30,
        identity=pol_full_overlap['opb']['approved_policy_identity'],
        context=context_identity(pol_full_overlap, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    st_all_excl = opb_all_excl['arm_statistics']['ra_3p5']
    assert st_all_excl['live']['samples'] == 0
    assert st_all_excl['posterior']['mean'] == prior_base['arms'][d_3p5]['mean']
    assert st_all_excl['posterior']['standard_error'] == st_all_excl['prior']['s0']
    assert opb_all_excl['rows_counted']['excluded_by_prior_evidence_through'] == len(ledger_30)
    assert opb_all_excl['rows_counted'][ROW_LIVE] == 0
    assert opb_all_excl['rows_counted'][ROW_CUTOVER_WARM_START] == 0
    assert opb_all_excl['arm_id'] == 'base'
    assert opb_all_excl['decision_reason'] == 'live_bleed_guard_fallback_base'
    assert st_all_excl['live_bleed_guard']['evaluated'] is True
    assert st_all_excl['live_bleed_guard']['blocked'] is True
    assert st_all_excl['live_bleed_guard']['sessions'] == n_days
    assert opb_all_excl['prior']['live_bleed_blocked_arms']['ra_3p5']['sessions'] == n_days

    # Case A2: same evidence_through == last known_date with NON-bleeding positive rows (+0.002) ->
    # all 30 live+warm days excluded from posterior (live.samples == 0, posterior == pure prior),
    # guard evaluates 30 sessions and does NOT block, so ra_3p5 is selected via prior_only_edge.
    pos_deltas_a2 = list(0.002 + rng.normal(0.0, 0.001, n_days))
    ledger_30_pos = _make_ledger_rows(pol_full_overlap, l3_identity, arm_deltas={'ra_3p5': pos_deltas_a2}, market=market)
    for r in ledger_30_pos:
        if r['signal_date'] in warm_days:
            r['row_kind'] = ROW_CUTOVER_WARM_START
    _, opb_all_excl_pos = select_arm(
        pol_full_overlap, arm_policies(pol_full_overlap, ENVELOPE), ledger_30_pos,
        identity=pol_full_overlap['opb']['approved_policy_identity'],
        context=context_identity(pol_full_overlap, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    st_a2 = opb_all_excl_pos['arm_statistics']['ra_3p5']
    assert opb_all_excl_pos['arm_id'] == 'ra_3p5'
    assert opb_all_excl_pos['decision_reason'] == 'prior_only_edge'
    assert st_a2['live']['samples'] == 0
    assert st_a2['posterior']['mean'] == prior_base['arms'][d_3p5]['mean']
    assert opb_all_excl_pos['rows_counted']['excluded_by_prior_evidence_through'] == len(ledger_30_pos)
    assert st_a2['live_bleed_guard']['evaluated'] is True
    assert st_a2['live_bleed_guard']['blocked'] is False
    assert st_a2['live_bleed_guard']['sessions'] == n_days

    # Case B (exact boundary mutation test: known_date == evidence_through MUST be excluded, > included!):
    # Set evidence_through = '2026-10-11' (exact known_date of day index 9).
    # Days with known_date <= '2026-10-11' (10 days, incl. warm rows + exact boundary '2026-10-11') carry huge -0.05;
    # days with known_date > '2026-10-11' (20 days) carry positive +0.004!
    boundary_date = '2026-10-11'
    prior_mid = {**deepcopy(prior_base), 'evidence_through': boundary_date}
    pol_mid = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=prior_mid)
    pol_mid['opb']['cutover_warm_start'] = {'enabled': True, 'max_observations': 10}
    pol_mid['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(pol_mid, l3_identity)
    deltas_split = [-0.05 if i < 10 else 0.004 + float(rng.normal(0.0, 0.0005)) for i in range(n_days)]
    # Make sure the exact boundary day (i=9 -> known_date == '2026-10-11') has a massive -1.0 spike
    # so weakening `known <= after_known_date` to `known < after_known_date` IMMEDIATELY fails this test!
    deltas_split[9] = -1.0
    ledger_split = _make_ledger_rows(pol_mid, l3_identity, arm_deltas={'ra_3p5': deltas_split}, market=market)
    assert ledger_split[9 * 2]['known_date'] == boundary_date
    for r in ledger_split:
        if r['known_date'] <= '2026-10-06' or r['known_date'] == boundary_date:
            r['row_kind'] = ROW_CUTOVER_WARM_START
    _, opb_mid = select_arm(
        pol_mid, arm_policies(pol_mid, ENVELOPE), ledger_split,
        identity=pol_mid['opb']['approved_policy_identity'],
        context=context_identity(pol_mid, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    st_mid = opb_mid['arm_statistics']['ra_3p5']
    # Posterior strictly excludes known_date <= evidence_through (incl. the exact boundary -1.0 spike on day 9)!
    assert st_mid['live']['samples'] == 20  # strictly 20 days after 2026-10-11, NOT 21 and NOT 30!
    assert st_mid['live']['mean'] > 0.002   # boundary -1.0 spike was strictly excluded!
    assert st_mid['posterior']['lower_bound'] > 0.0
    assert opb_mid['rows_counted']['excluded_by_prior_evidence_through'] == 20  # 10 days x 2 arms
    assert opb_mid['rows_counted'][ROW_CUTOVER_WARM_START] == 0
    assert opb_mid['rows_counted'][ROW_LIVE] == 40  # 20 days x 2 arms
    # Under SPEC §16 + §17, the guard uses prior residual_std (immune to spike self-masking) on the
    # unexcluded 30d window and therefore blocks the -1.0 boundary shock cleanly.
    assert st_mid['live_bleed_guard']['blocked'] is True
    assert opb_mid['arm_id'] == 'base'
    assert opb_mid['decision_reason'] == 'live_bleed_guard_fallback_base'

    # Case B2: same boundary with a +1.0 spike on exact boundary day 9 -> guard does not block,
    # arm_id == 'ra_3p5' via posterior_edge, and weakening `<=` to `<` immediately jumps live.mean > 0.03!
    deltas_split_pos = [0.002 if i < 10 else 0.004 + float(rng.normal(0.0, 0.0005)) for i in range(n_days)]
    deltas_split_pos[9] = 1.0
    ledger_split_pos = _make_ledger_rows(pol_mid, l3_identity, arm_deltas={'ra_3p5': deltas_split_pos}, market=market)
    for r in ledger_split_pos:
        if r['known_date'] <= '2026-10-06' or r['known_date'] == boundary_date:
            r['row_kind'] = ROW_CUTOVER_WARM_START
    _, opb_mid_pos = select_arm(
        pol_mid, arm_policies(pol_mid, ENVELOPE), ledger_split_pos,
        identity=pol_mid['opb']['approved_policy_identity'],
        context=context_identity(pol_mid, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_mid_pos['arm_id'] == 'ra_3p5'
    assert opb_mid_pos['decision_reason'] == 'posterior_edge'
    st_mid_pos = opb_mid_pos['arm_statistics']['ra_3p5']
    assert st_mid_pos['live']['samples'] == 20
    assert 0.002 < st_mid_pos['live']['mean'] < 0.006


# ---------------------------------------------------------------------------
# CR r3 F1 + SPEC §11 #2, #4: Prior arm_reference_exposure_cap binding + prepare-opb evidence sha256 verification
# ---------------------------------------------------------------------------
def test_f1_prior_arm_reference_exposure_cap_schema_runtime_and_prepare_opb(monkeypatch, tmp_path, capsys):
    import hashlib
    import types
    import activate_l4_policy

    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})

    base_prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '1' * 64,
        'evidence_through': '2026-11-15',
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'f1-eref-test',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {d_3p5: {'mean': 0.004, 'standard_error': 0.0002, 'sessions': 2000, 'residual_std': 0.002}},
    }
    assert validate_prior(base_prior)['arm_reference_exposure_cap'] == 0.45

    # Schema rejects missing or invalid arm_reference_exposure_cap
    missing_eref = {k: v for k, v in base_prior.items() if k != 'arm_reference_exposure_cap'}
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
        validate_prior(missing_eref)
    for bad_val in (None, 0, 0.0, -0.1, 1.01, True, False, '0.45', float('nan'), float('inf')):
        with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
            validate_prior({**base_prior, 'arm_reference_exposure_cap': bad_val})

    # Runtime Case A (exact CR r3 repro): policy E_ref=0.30 vs prior E_ref=0.45, 0 live days
    # -> discards prior, records arm_reference_exposure_cap_mismatch, selects base cleanly (does NOT halt buys!).
    pol_030 = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=base_prior,
        arm_reference_exposure_cap=0.30,
    )
    out_030 = l4_distribution_runtime.run(
        _make_recommendations(), deepcopy(pol_030), return_history=_make_return_history(), reward_ledger=[],
    )
    plan_030 = out_030[0]['_l4_portfolio_plan']
    assert plan_030['opb']['arm_id'] == 'base'
    assert plan_030['opb']['status'] == 'cold_start_base'
    assert plan_030['opb']['prior']['used'] is False
    assert plan_030['opb']['prior']['reason'] == 'arm_reference_exposure_cap_mismatch'
    assert plan_030['opb']['prior']['arm_reference_exposure_cap'] == 0.45
    assert plan_030['opb']['decision_reason'] == 'prior_rejected_arm_reference_exposure_cap_mismatch:cold_start_base'
    assert plan_030['opb']['arm_statistics']['ra_3p5']['prior']['reason'] == 'arm_reference_exposure_cap_mismatch'

    # Runtime Case B: policy E_ref absent (None) vs prior E_ref=0.45 -> same fail-closed rejection!
    pol_none = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=base_prior,
        arm_reference_exposure_cap=None,
    )
    _, opb_none = select_arm(
        pol_none, arm_policies(pol_none, ENVELOPE), [],
        identity=pol_none['opb']['approved_policy_identity'],
        context=context_identity(pol_none, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_none['arm_id'] == 'base'
    assert opb_none['prior']['used'] is False
    assert opb_none['prior']['reason'] == 'arm_reference_exposure_cap_mismatch'

    # Runtime Case C: policy E_ref=0.30 vs prior E_ref=0.45 WITH 25 positive live days (all known_date <= evidence_through!)
    # -> prior rejected, evidence_through exclusion NOT applied, selects ra_3p5 normally via live-only,
    # and statistics equal a no-prior run bit-for-bit!
    rng = np.random.default_rng(31415)
    market = list(rng.normal(0.0, 0.01, 25))
    pos_deltas = list(0.008 + rng.normal(0.0, 0.0015, 25))
    ledger_030 = _make_ledger_rows(pol_030, l3_identity, arm_deltas={'ra_3p5': pos_deltas}, market=market)
    assert max(r['known_date'] for r in ledger_030) <= base_prior['evidence_through']
    _, opb_030_live = select_arm(
        pol_030, arm_policies(pol_030, ENVELOPE), ledger_030,
        identity=pol_030['opb']['approved_policy_identity'],
        context=context_identity(pol_030, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    pol_030_noprior = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=None,
        arm_reference_exposure_cap=0.30,
    )
    _, opb_030_ref = select_arm(
        pol_030_noprior, arm_policies(pol_030_noprior, ENVELOPE), ledger_030,
        identity=pol_030_noprior['opb']['approved_policy_identity'],
        context=context_identity(pol_030_noprior, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_030_live['arm_id'] == 'ra_3p5'
    assert opb_030_live['status'] == 'learned_policy'
    assert opb_030_live['decision_reason'] == 'live_only_edge'
    assert opb_030_live['prior']['used'] is False
    assert opb_030_live['prior']['reason'] == 'arm_reference_exposure_cap_mismatch'
    assert 'excluded_by_prior_evidence_through' not in opb_030_live['rows_counted']
    st_live = opb_030_live['arm_statistics']['ra_3p5']
    st_ref = opb_030_ref['arm_statistics']['ra_3p5']
    assert st_live['samples'] == 25 == st_ref['samples']
    assert st_live['mean'] == st_ref['mean']
    assert st_live['standard_error'] == st_ref['standard_error']
    assert st_live['lower_bound'] == st_ref['lower_bound']

    # prepare-opb CLI + prepare_policy_opb_packet (SPEC §11 #2 & #4):
    # Build real prior + canonical evidence file via tools/opb_prior.py!
    live_base = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=None,
        arm_reference_exposure_cap=0.45,
    )
    live_l4 = {k: v for k, v in live_base.items() if k != 'runtime'}
    live_l4['opb']['market_proxy'] = '0050'
    live_l4['opb']['migration'] = {'source_policy_identity': 'a' * 64}
    live_l4['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(live_l4, l3_identity)
    live_trading = {'l4Distribution': live_l4}
    live_risk = {'position': {'maxPerSector': 2}}

    policy_json_path = tmp_path / 'live_policy.json'
    policy_json_path.write_text(json.dumps(live_trading), encoding='utf-8')
    ten_yr_input_path = tmp_path / 'ten_year_input.json'
    ten_yr_input_path.write_text(json.dumps({
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'arms': {
            d_3p5: {
                'deltas': list(0.003 + rng.normal(0.0, 0.001, 25)),
                'market': market,
                'dates': [f'2026-08-{i+1:02d}' for i in range(25)],
            },
        },
    }), encoding='utf-8')
    built_prior_path = tmp_path / 'built_prior.json'
    built_ev_path = tmp_path / 'built_evidence.json'
    assert opb_prior.main([
        'build', '--input', str(ten_yr_input_path), '--policy', str(policy_json_path),
        '--allocator-note', 'f1-e2e', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
        '--cutoff-date', '2026-09-01', '--out', str(built_prior_path), '--evidence-out', str(built_ev_path),
    ]) == 0
    built_prior = json.loads(built_prior_path.read_text(encoding='utf-8'))
    assert built_prior['arm_reference_exposure_cap'] == 0.45
    assert built_prior['live_bleed_guard_k'] == 2.5
    assert hashlib.sha256(built_ev_path.read_bytes()).hexdigest() == built_prior['evidence_sha256']

    opb_base = {k: v for k, v in live_l4['opb'].items() if k not in ('approved_policy_identity', 'migration')}
    opb_with_prior = {**opb_base, 'prior': built_prior}
    opb_prior_file = tmp_path / 'opb_with_prior.json'
    opb_prior_file.write_text(json.dumps(opb_with_prior), encoding='utf-8')
    opb_fake_sha_file = tmp_path / 'opb_fake_sha.json'
    opb_fake_sha_file.write_text(json.dumps({**opb_base, 'prior': {**built_prior, 'evidence_sha256': 'f' * 64}}), encoding='utf-8')
    opb_wrong_eref_file = tmp_path / 'opb_wrong_eref.json'
    opb_wrong_eref_file.write_text(json.dumps({**opb_base, 'prior': {**built_prior, 'arm_reference_exposure_cap': 0.30}}), encoding='utf-8')
    tampered_ev_path = tmp_path / 'tampered_evidence.json'
    tampered_ev_path.write_bytes(built_ev_path.read_bytes() + b' ')
    receipt_file = tmp_path / 'eng_receipt.json'
    receipt_file.write_text(json.dumps({'ok': True}), encoding='utf-8')

    kv_store = {'trading:config': deepcopy(live_trading), 'trading:risk_config': deepcopy(live_risk)}
    fake_rc = types.SimpleNamespace(
        load_environment=lambda: {'source_sha': 'abc1234'},
        kv_get=lambda key: {'http_status': 200, 'body': deepcopy(kv_store[key])},
        request=lambda *a, **kw: {'http_status': 200, 'body': {}},
        gc=lambda *a, **kw: '[]',
    )
    monkeypatch.setitem(sys.modules, 'runtime_context', fake_rc)
    monkeypatch.setenv('STOCKVISION_WORKER_URL', 'http://localhost:8787')
    monkeypatch.setenv('STOCKVISION_AUTH_TOKEN', 'local-test')
    monkeypatch.setattr('services.worker_config_client.load_active_trading_config', lambda: deepcopy(live_trading))

    def _run_prepare(out_dir, opb_path, extra_args=()):
        argv = [
            'prepare-opb', '--workspace-root', str(ROOT), '--out', str(out_dir), '--opb-file', str(opb_path),
            '--engineering-receipt', str(receipt_file), '--source-reference', 'test-f1',
            *extra_args,
        ]
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', *argv])
        activate_l4_policy.main()

    # Missing --prior-evidence rejected
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_required'):
        _run_prepare(tmp_path / 'out_no_ev', opb_prior_file)
    # Forged 64x 'f' evidence_sha256 rejected
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_sha256_mismatch'):
        _run_prepare(tmp_path / 'out_fake_sha', opb_fake_sha_file, ['--prior-evidence', str(built_ev_path)])
    # 1-byte tampered evidence file rejected
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_sha256_mismatch'):
        _run_prepare(tmp_path / 'out_tampered_ev', opb_prior_file, ['--prior-evidence', str(tampered_ev_path)])
    # Mismatched prior.arm_reference_exposure_cap vs opb.arm_reference_exposure_cap rejected
    with pytest.raises(ValueError, match='opb_change_prior_arm_reference_exposure_cap_mismatch'):
        _run_prepare(tmp_path / 'out_wrong_eref', opb_wrong_eref_file, ['--prior-evidence', str(built_ev_path)])
    # CR r4 Suggestion 3 (mutation killer for _next_opb_policy prior.reward != opb.reward check):
    with pytest.raises(ValueError, match='opb_change_prior_reward_mismatch'):
        next_opb_policy(live_l4, {**opb_base, 'prior': {**built_prior, 'reward': REWARD_EXECUTION_AWARE}})
    opb_wrong_reward_file = tmp_path / 'opb_wrong_reward.json'
    opb_wrong_reward_file.write_text(
        json.dumps({**opb_base, 'prior': {**built_prior, 'reward': REWARD_EXECUTION_AWARE}}),
        encoding='utf-8',
    )
    with pytest.raises(ValueError, match='opb_change_prior_reward_mismatch'):
        _run_prepare(tmp_path / 'out_wrong_reward', opb_wrong_reward_file, ['--prior-evidence', str(built_ev_path)])
    # CR r4 Suggestion 1 (exact repro): keep evidence_sha256 and evidence file untouched, but tamper
    # arm numbers (mean=0.05, standard_error=1e-5) or evidence_through/arm_reference_exposure_cap -> MUST REJECT!
    tampered_prior_arms = deepcopy(built_prior)
    tampered_prior_arms['arms'][d_3p5]['mean'] = 0.05
    tampered_prior_arms['arms'][d_3p5]['standard_error'] = 1e-5
    opb_tampered_arms_file = tmp_path / 'opb_tampered_arms.json'
    opb_tampered_arms_file.write_text(json.dumps({**opb_base, 'prior': tampered_prior_arms}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:arms'):
        _run_prepare(tmp_path / 'out_tampered_arms', opb_tampered_arms_file, ['--prior-evidence', str(built_ev_path)])
    tampered_prior_et = {**deepcopy(built_prior), 'evidence_through': '2026-08-01'}
    opb_tampered_et_file = tmp_path / 'opb_tampered_et.json'
    opb_tampered_et_file.write_text(json.dumps({**opb_base, 'prior': tampered_prior_et}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:evidence_through'):
        _run_prepare(tmp_path / 'out_tampered_et', opb_tampered_et_file, ['--prior-evidence', str(built_ev_path)])
    # Tamper BOTH opb.arm_reference_exposure_cap and prior.arm_reference_exposure_cap to 0.30 while keeping 0.45 evidence file
    opb_both_eref_030 = {**opb_base, 'arm_reference_exposure_cap': 0.30, 'prior': {**deepcopy(built_prior), 'arm_reference_exposure_cap': 0.30}}
    opb_both_eref_030_file = tmp_path / 'opb_both_eref_030.json'
    opb_both_eref_030_file.write_text(json.dumps(opb_both_eref_030), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:arm_reference_exposure_cap'):
        _run_prepare(tmp_path / 'out_both_eref_030', opb_both_eref_030_file, ['--prior-evidence', str(built_ev_path)])
    # CR r5 Suggestion 1 (SPEC §13 #3): evidence file records equivalent_sessions, and mutating 250 -> 10000 MUST reject!
    assert json.loads(built_ev_path.read_text(encoding='utf-8'))['equivalent_sessions'] == 250
    tampered_prior_eq = {**deepcopy(built_prior), 'equivalent_sessions': 10000}
    opb_tampered_eq_file = tmp_path / 'opb_tampered_eq.json'
    opb_tampered_eq_file.write_text(json.dumps({**opb_base, 'prior': tampered_prior_eq}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:equivalent_sessions'):
        _run_prepare(tmp_path / 'out_tampered_eq', opb_tampered_eq_file, ['--prior-evidence', str(built_ev_path)])
    # SPEC §15 #2: evidence file records live_bleed_guard_k, and mutating 2.5 -> 5.0 MUST reject!
    assert json.loads(built_ev_path.read_text(encoding='utf-8'))['live_bleed_guard_k'] == 2.5
    tampered_prior_k = {**deepcopy(built_prior), 'live_bleed_guard_k': 5.0}
    opb_tampered_k_file = tmp_path / 'opb_tampered_k.json'
    opb_tampered_k_file.write_text(json.dumps({**opb_base, 'prior': tampered_prior_k}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:live_bleed_guard_k'):
        _run_prepare(tmp_path / 'out_tampered_k', opb_tampered_k_file, ['--prior-evidence', str(built_ev_path)])
    # Missing or invalid live_bleed_guard_k in prepare-opb MUST fail closed (zero runtime/prepare default!)
    missing_k_prior = {k: v for k, v in built_prior.items() if k != 'live_bleed_guard_k'}
    opb_missing_k_file = tmp_path / 'opb_missing_k.json'
    opb_missing_k_file.write_text(json.dumps({**opb_base, 'prior': missing_k_prior}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
        _run_prepare(tmp_path / 'out_missing_k', opb_missing_k_file, ['--prior-evidence', str(built_ev_path)])
    # CR r5 Suggestion 2: mutating arm `sessions` alone (keeping mean/SE/sha/evidence untouched) MUST reject!
    tampered_prior_sessions = deepcopy(built_prior)
    tampered_prior_sessions['arms'][d_3p5]['sessions'] = 9999
    opb_tampered_sessions_file = tmp_path / 'opb_tampered_sessions.json'
    opb_tampered_sessions_file.write_text(json.dumps({**opb_base, 'prior': tampered_prior_sessions}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:arms'):
        _run_prepare(tmp_path / 'out_tampered_sessions', opb_tampered_sessions_file, ['--prior-evidence', str(built_ev_path)])
    # CR r5 Suggestion 2: mutating BOTH opb.reward and prior.reward (on an exec-aware live policy so
    # next_opb_policy allows the v3->v3 transition!) while passing the exposure-normalized evidence file
    # MUST hit `_verify_prior_evidence_bytes` reward check and reject!
    live_l4_ea = deepcopy(live_l4)
    live_l4_ea['opb']['reward'] = REWARD_EXECUTION_AWARE
    live_l4_ea['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(live_l4_ea, l3_identity)
    live_trading_ea = {'l4Distribution': live_l4_ea}
    opb_ea_with_en_ev = {
        **opb_base,
        'reward': REWARD_EXECUTION_AWARE,
        'prior': {**deepcopy(built_prior), 'reward': REWARD_EXECUTION_AWARE},
    }
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:reward'):
        prepare_policy_opb_packet(
            raw_config=deepcopy(live_trading_ea),
            merged_config=deepcopy(live_trading_ea),
            risk_config=deepcopy(live_risk),
            opb=opb_ea_with_en_ev,
            engineering_receipt={'ok': True},
            source_reference='test-reward-ev-build',
            prior_evidence_bytes=built_ev_path.read_bytes(),
        )
    # Valid prior + matching evidence file SUCCEEDS
    capsys.readouterr()
    out_ok = tmp_path / 'out_ok_prior'
    _run_prepare(out_ok, opb_prior_file, ['--prior-evidence', str(built_ev_path)])
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out['status'] == 'prepared_locally'
    assert cli_out['prior_evidence_sha256'] == built_prior['evidence_sha256']
    chain = json.loads((out_ok / 'policy-chain.json').read_text(encoding='utf-8'))
    assert chain[0]['prior_evidence_sha256'] == built_prior['evidence_sha256']

    # Appended prior + its evidence file also PASSES content verification and REJECTS tampered numbers/eq/reward/sessions!
    app_prior, app_ev_bytes = opb_prior.append_to_prior(
        built_prior,
        new_arm_series={
            d_3p5: (
                list(0.002 + rng.normal(0.0, 0.001, 10)),
                list(rng.normal(0.0, 0.01, 10)),
                [f'2026-09-{i+1:02d}' for i in range(10)],
            ),
        },
        cutoff_date='2026-09-30',
        arm_reference_exposure_cap=0.45,
        return_evidence=True,
        existing_evidence_bytes=built_ev_path.read_bytes(),
    )
    assert json.loads(app_ev_bytes.decode('utf-8'))['equivalent_sessions'] == 250
    app_ev_path = tmp_path / 'appended_evidence.json'
    app_ev_path.write_bytes(app_ev_bytes)
    opb_app_file = tmp_path / 'opb_app_prior.json'
    opb_app_file.write_text(json.dumps({**opb_base, 'prior': app_prior}), encoding='utf-8')
    capsys.readouterr()
    _run_prepare(tmp_path / 'out_ok_app', opb_app_file, ['--prior-evidence', str(app_ev_path)])
    assert json.loads(capsys.readouterr().out)['prior_evidence_sha256'] == app_prior['evidence_sha256']
    tampered_app = deepcopy(app_prior)
    tampered_app['arms'][d_3p5]['mean'] = 0.05
    opb_app_bad_file = tmp_path / 'opb_app_bad.json'
    opb_app_bad_file.write_text(json.dumps({**opb_base, 'prior': tampered_app}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:arms'):
        _run_prepare(tmp_path / 'out_bad_app', opb_app_bad_file, ['--prior-evidence', str(app_ev_path)])
    # Append evidence has NO nested `evidence` dict: testing reward + equivalent_sessions + live_bleed_guard_k + sessions here
    # specifically exercises the top-level checks in `_verify_prior_evidence_bytes`!
    assert json.loads(app_ev_bytes.decode('utf-8'))['live_bleed_guard_k'] == 2.5
    tampered_app_eq = {**deepcopy(app_prior), 'equivalent_sessions': 10000}
    opb_app_bad_eq_file = tmp_path / 'opb_app_bad_eq.json'
    opb_app_bad_eq_file.write_text(json.dumps({**opb_base, 'prior': tampered_app_eq}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:equivalent_sessions'):
        _run_prepare(tmp_path / 'out_bad_app_eq', opb_app_bad_eq_file, ['--prior-evidence', str(app_ev_path)])
    tampered_app_k = {**deepcopy(app_prior), 'live_bleed_guard_k': 5.0}
    opb_app_bad_k_file = tmp_path / 'opb_app_bad_k.json'
    opb_app_bad_k_file.write_text(json.dumps({**opb_base, 'prior': tampered_app_k}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:live_bleed_guard_k'):
        _run_prepare(tmp_path / 'out_bad_app_k', opb_app_bad_k_file, ['--prior-evidence', str(app_ev_path)])
    opb_ea_with_app_en_ev = {
        **opb_base,
        'reward': REWARD_EXECUTION_AWARE,
        'prior': {**deepcopy(app_prior), 'reward': REWARD_EXECUTION_AWARE},
    }
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:reward'):
        prepare_policy_opb_packet(
            raw_config=deepcopy(live_trading_ea),
            merged_config=deepcopy(live_trading_ea),
            risk_config=deepcopy(live_risk),
            opb=opb_ea_with_app_en_ev,
            engineering_receipt={'ok': True},
            source_reference='test-reward-ev-append',
            prior_evidence_bytes=app_ev_bytes,
        )
    tampered_app_sess = deepcopy(app_prior)
    tampered_app_sess['arms'][d_3p5]['sessions'] = 1234
    opb_app_bad_sess_file = tmp_path / 'opb_app_bad_sess.json'
    opb_app_bad_sess_file.write_text(json.dumps({**opb_base, 'prior': tampered_app_sess}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:arms'):
        _run_prepare(tmp_path / 'out_bad_app_sess', opb_app_bad_sess_file, ['--prior-evidence', str(app_ev_path)])


# ---------------------------------------------------------------------------
# SPEC §11 #3 (CR r3 suggestions): opb_prior.py no default 0.5 exposure, short-day arm error, required reward
# ---------------------------------------------------------------------------
def test_spec11_3_opb_prior_no_default_exposure_short_arm_error_and_required_reward(tmp_path):
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}, {'id': 'ra_8', 'risk_aversion': 8.0}]
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    existing_prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '1' * 64,
        'evidence_through': '2026-09-30',
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec11-3-test',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_3p5: {'mean': 0.002, 'standard_error': 0.0003, 'sessions': 2000, 'residual_std': 0.002},
            d_8: {'mean': 0.001, 'standard_error': 0.0003, 'sessions': 2000, 'residual_std': 0.002},
        },
    }
    pol = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=existing_prior,
        arm_reference_exposure_cap=0.45,
    )
    pol['opb']['min_exposure_ratio'] = 0.30
    pol['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(pol, l3_identity)

    rng = np.random.default_rng(1103)
    market = list(rng.normal(0.0, 0.01, 25))
    ledger = _make_ledger_rows(
        pol, l3_identity,
        arm_deltas={
            'ra_3p5': list(0.003 + rng.normal(0.0, 0.001, 25)),
            'ra_8': list(0.001 + rng.normal(0.0, 0.001, 25)),
        },
        market=market,
    )
    # Give 5 days an exposure ratio of 0.40 (above prod 0.30, below old hardcoded 0.50!)
    ratio04_days = sorted({r['signal_date'] for r in ledger})[:5]
    for r in ledger:
        if r['signal_date'] in ratio04_days and r['arm_digest'] == d_3p5:
            r['arm_exposure'] = 0.32  # 0.32 / 0.80 = 0.40

    import hashlib
    ex_ev_bytes = json.dumps({
        'mode': 'build',
        'evidence_through': existing_prior['evidence_through'],
        'reward': existing_prior['reward'],
        'arm_reference_exposure_cap': existing_prior['arm_reference_exposure_cap'],
        'equivalent_sessions': existing_prior['equivalent_sessions'],
        'live_bleed_guard_k': existing_prior['live_bleed_guard_k'],
        'se_method': 'overlap_floor',
        'se_method_params': {'holding_window': 5, 'hac_lag': 4, 'overlap_floor': True},
        'arms': existing_prior['arms'],
    }, sort_keys=True, separators=(',', ':')).encode('utf-8')
    existing_prior = {**existing_prior, 'evidence_sha256': hashlib.sha256(ex_ev_bytes).hexdigest()}
    ledger_path = tmp_path / 'ledger.json'
    prior_path = tmp_path / 'existing_prior.json'
    prior_ev_path = tmp_path / 'existing_prior_evidence.json'
    policy_path = tmp_path / 'policy_030.json'
    ledger_path.write_text(json.dumps(ledger), encoding='utf-8')
    prior_path.write_text(json.dumps(existing_prior), encoding='utf-8')
    prior_ev_path.write_bytes(ex_ev_bytes)
    policy_path.write_text(json.dumps({'l4Distribution': {'opb': pol['opb']}}), encoding='utf-8')

    # 1. No hardcoded 0.5 default: omitting BOTH --policy and --min-exposure-ratio on ledger rows MUST fail closed!
    with pytest.raises(ValueError, match='opb_prior_min_exposure_ratio_required'):
        opb_prior.main([
            'build', '--input', str(ledger_path), '--append', str(prior_path), '--append-evidence', str(prior_ev_path),
            '--cutoff-date', '2026-12-01', '--out', str(tmp_path / 'no_min.json'),
        ])
    # Conflicting --min-exposure-ratio vs --policy fails closed!
    with pytest.raises(ValueError, match='opb_prior_min_exposure_ratio_policy_mismatch'):
        opb_prior.main([
            'build', '--input', str(ledger_path), '--policy', str(policy_path),
            '--min-exposure-ratio', '0.5', '--append', str(prior_path), '--append-evidence', str(prior_ev_path),
            '--cutoff-date', '2026-12-01', '--out', str(tmp_path / 'conflict.json'),
        ])
    # Reading min_exposure_ratio=0.30 from --policy keeps ALL 25 days (including the 5 ratio=0.40 days!)
    out_030 = tmp_path / 'appended_030.json'
    assert opb_prior.main([
        'build', '--input', str(ledger_path), '--policy', str(policy_path),
        '--append', str(prior_path), '--append-evidence', str(prior_ev_path),
        '--cutoff-date', '2026-12-01', '--out', str(out_030),
    ]) == 0
    appended_030 = json.loads(out_030.read_text(encoding='utf-8'))
    assert appended_030['arms'][d_3p5]['sessions'] == 2025  # all 25 days kept (not 20!)

    # 2. Short-day arm in --append (ra_3p5 has 25 new days, ra_8 has only 5 new days):
    # MUST raise error instead of silently dropping ra_8 while advancing evidence_through!
    short_days = set(sorted({r['signal_date'] for r in ledger})[:5])
    ledger_short_arm = [
        r for r in ledger
        if not (r['arm_digest'] == d_8 and r['signal_date'] not in short_days)
    ]
    short_path = tmp_path / 'ledger_short.json'
    short_path.write_text(json.dumps(ledger_short_arm), encoding='utf-8')
    with pytest.raises(ValueError, match='opb_prior_append_insufficient_arm_sessions'):
        opb_prior.main([
            'build', '--input', str(short_path), '--policy', str(policy_path),
            '--append', str(prior_path), '--append-evidence', str(prior_ev_path),
            '--cutoff-date', '2026-12-01', '--out', str(tmp_path / 'short_out.json'),
        ])

    # 3. {arms: ...} 10-year input MUST require `reward`!
    no_reward_input = {
        'arms': {
            d_3p5: {
                'deltas': list(0.002 + rng.normal(0.0, 0.001, 25)),
                'market': market,
                'dates': [f'2026-08-{i+1:02d}' for i in range(25)],
            },
        },
    }
    with pytest.raises(ValueError, match='opb_prior_input_reward_required'):
        opb_prior.parse_series_input(
            no_reward_input, reward=REWARD_EXPOSURE_NORMALIZED, cutoff_date='2026-09-01',
            arm_reference_exposure_cap=0.45,
        )
    # Mismatched arm_reference_exposure_cap in {arms: ...} input fails closed!
    with pytest.raises(ValueError, match='opb_prior_input_arm_reference_exposure_cap_mismatch'):
        opb_prior.parse_series_input(
            {**no_reward_input, 'reward': REWARD_EXPOSURE_NORMALIZED, 'arm_reference_exposure_cap': 0.30},
            reward=REWARD_EXPOSURE_NORMALIZED, cutoff_date='2026-09-01', arm_reference_exposure_cap=0.45,
        )
    # --append with mismatched policy E_ref fails closed!
    bad_eref_pol = deepcopy(pol['opb'])
    bad_eref_pol['arm_reference_exposure_cap'] = 0.30
    bad_eref_pol_path = tmp_path / 'policy_030_eref.json'
    bad_eref_pol_path.write_text(json.dumps(bad_eref_pol), encoding='utf-8')
    with pytest.raises(ValueError, match='opb_prior_append_arm_reference_exposure_cap_mismatch'):
        opb_prior.main([
            'build', '--input', str(ledger_path), '--policy', str(bad_eref_pol_path),
            '--append', str(prior_path), '--append-evidence', str(prior_ev_path),
            '--cutoff-date', '2026-12-01', '--out', str(tmp_path / 'bad_eref.json'),
        ])


# ---------------------------------------------------------------------------
# CR r4 Suggestion 2: Exec-aware 22-day minimum append + distinct zero-diff arm error
# ---------------------------------------------------------------------------
def test_cr_r4_append_min_22_days_exec_aware_and_zero_diff_arm_reason(tmp_path):
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    rng = np.random.default_rng(20261223)

    existing_exec_prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '2' * 64,
        'evidence_through': '2026-09-30',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'exec-22d-test',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_3p5: {'mean': 0.002, 'standard_error': 0.0003, 'sessions': 2000, 'residual_std': 0.002},
            d_8: {'mean': 0.001, 'standard_error': 0.0003, 'sessions': 2000, 'residual_std': 0.002},
        },
    }

    def _dates(n: int) -> list[str]:
        out = []
        m, d = 10, 1
        for _ in range(n):
            out.append(f'2026-{m:02d}-{d:02d}')
            d += 1
            if d > 28:
                d = 1
                m += 1
        return out

    # 1. Exec-aware H=20 (lag=19): 21 trading days fails with min_sessions=22; 22 trading days succeeds!
    mkt_22 = list(rng.normal(0.0, 0.01, 22))
    d1_22 = list(0.002 + rng.normal(0.0, 0.001, 22))
    d2_22 = list(0.001 + rng.normal(0.0, 0.001, 22))
    dt_22 = _dates(22)
    with pytest.raises(ValueError, match=r'opb_prior_append_insufficient_arm_sessions:.*min_sessions=22'):
        opb_prior.append_to_prior(
            existing_exec_prior,
            new_arm_series={
                d_3p5: (d1_22[:21], mkt_22[:21], dt_22[:21]),
                d_8: (d2_22[:21], mkt_22[:21], dt_22[:21]),
            },
            cutoff_date='2026-12-31',
            arm_reference_exposure_cap=0.45,
            exit_window=20,
        )
    # CLI run with 22 days succeeds and reports min_sessions_per_arm == 22
    import hashlib
    exec_ex_ev_bytes = json.dumps({
        'mode': 'build',
        'evidence_through': existing_exec_prior['evidence_through'],
        'reward': existing_exec_prior['reward'],
        'arm_reference_exposure_cap': existing_exec_prior['arm_reference_exposure_cap'],
        'equivalent_sessions': existing_exec_prior['equivalent_sessions'],
        'live_bleed_guard_k': existing_exec_prior['live_bleed_guard_k'],
        'se_method': 'overlap_floor',
        'se_method_params': {'holding_window': 20, 'hac_lag': 19, 'overlap_floor': True},
        'arms': existing_exec_prior['arms'],
    }, sort_keys=True, separators=(',', ':')).encode('utf-8')
    existing_exec_prior_cli = {**existing_exec_prior, 'evidence_sha256': hashlib.sha256(exec_ex_ev_bytes).hexdigest()}
    exec_pol_path = tmp_path / 'exec_policy.json'
    exec_pol_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'min_exposure_ratio': 0.30,
        'arm_reference_exposure_cap': 0.45,
    }), encoding='utf-8')
    exec_prior_path = tmp_path / 'exec_prior.json'
    exec_prior_path.write_text(json.dumps(existing_exec_prior_cli), encoding='utf-8')
    exec_prior_ev_path = tmp_path / 'exec_prior_evidence.json'
    exec_prior_ev_path.write_bytes(exec_ex_ev_bytes)
    exec_in_22 = tmp_path / 'exec_in_22.json'
    exec_in_22.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'exit_window': 20,
        'arms': {
            d_3p5: {'deltas': d1_22, 'market': mkt_22, 'dates': dt_22},
            d_8: {'deltas': d2_22, 'market': mkt_22, 'dates': dt_22},
        },
    }), encoding='utf-8')
    rep_22 = tmp_path / 'rep_22.json'
    assert opb_prior.main([
        'build', '--input', str(exec_in_22), '--policy', str(exec_pol_path),
        '--append', str(exec_prior_path), '--append-evidence', str(exec_prior_ev_path),
        '--cutoff-date', '2026-12-31',
        '--out', str(tmp_path / 'out_22.json'), '--report-out', str(rep_22),
    ]) == 0
    rep = json.loads(rep_22.read_text(encoding='utf-8'))
    assert rep['derived_hac_lag'] == 19
    assert rep['holding_window'] == 20
    assert rep['min_sessions_per_arm'] == 22

    # 2. 30 trading days where one arm is identical to base (all deltas == 0.0):
    # MUST report distinct `arm_identical_to_base_zero_diff` reason, NOT `insufficient_arm_sessions`!
    mkt_30 = list(rng.normal(0.0, 0.01, 30))
    d1_30 = list(0.002 + rng.normal(0.0, 0.001, 30))
    dt_30 = _dates(30)
    with pytest.raises(ValueError, match=r'opb_prior_append_arm_identical_to_base_zero_diff:.*all_zero_deltas'):
        opb_prior.append_to_prior(
            existing_exec_prior,
            new_arm_series={
                d_3p5: (d1_30, mkt_30, dt_30),
                d_8: ([0.0] * 30, mkt_30, dt_30),
            },
            cutoff_date='2026-12-31',
            arm_reference_exposure_cap=0.45,
            exit_window=20,
        )
    with pytest.raises(ValueError, match=r'opb_prior_build_arm_identical_to_base_zero_diff:.*all_zero_deltas'):
        opb_prior.build_prior(
            arm_series={
                d_3p5: (d1_30, mkt_30, dt_30),
                d_8: ([0.0] * 30, mkt_30, dt_30),
            },
            reward=REWARD_EXECUTION_AWARE,
            arm_reference_exposure_cap=0.45,
            allocator_note='zero-diff-build',
            equivalent_sessions=250,
            live_bleed_guard_k=2.5,
            cutoff_date='2026-12-31',
            exit_window=20,
        )


# ---------------------------------------------------------------------------
# SPEC §13 #4 + §14 #1-#3 (CR r5 F1/F2 & CR r6 F1): Overlap-aware debiased live SE floor
# & append SE floors (reward=exec-aware, H=20)
# ---------------------------------------------------------------------------
def _gen_ma_overlap(rng: np.random.Generator, n: int, h: int = 20) -> np.ndarray:
    innovations = rng.standard_normal(n + h - 1)
    cs = np.concatenate([[0.0], np.cumsum(innovations)])
    return (cs[h:] - cs[:-h]) / math.sqrt(float(h))


def _run_exec_aware_h20_select(
    n_days: int,
    *,
    mu_prior_bp: float = 3.6,
    mu_live_bp: float = 3.6,
    sd_bp: float = 20.0,
    prior_se_bp: float = 1.0,
    eq_sessions: int = 250,
    seed: int = 0,
    warm_start: bool = False,
    simulations: int = 6000,
    prior_arm_ids: tuple[str, ...] = ('fam_eq', 'ra_3p5', 'ra_8'),
    include_prior: bool = True,
    live_bleed_guard_k: float = 2.5,
):
    from datetime import date, timedelta
    rng = np.random.default_rng(seed)
    h = 20
    arms = [
        {'id': 'base', 'definition_digest': digest({})},
        {'id': 'fam_eq', 'definition_digest': digest({'score_weighting': 'family_equal'})},
        {'id': 'ra_3p5', 'definition_digest': digest({'risk_aversion': 3.5})},
        {'id': 'ra_8', 'definition_digest': digest({'risk_aversion': 8.0})},
    ]
    for a in arms:
        a.update(effective_digest=a['definition_digest'], constraints={'exposure_cap': 0.45})
    prior_mu_map = {'fam_eq': mu_prior_bp, 'ra_3p5': 0.0, 'ra_8': 0.0}
    prior_arms = {
        a['definition_digest']: {
            'mean': prior_mu_map[a['id']] * 1e-4,
            'standard_error': prior_se_bp * 1e-4,
            'sessions': 2000,
            'residual_std': sd_bp * 1e-4,
        }
        for a in arms
        if a['id'] in prior_arm_ids
    }
    cfg = {
        'enabled': True,
        'schema_version': OPB_SCHEMA_V3,
        'approved_policy_identity': 'I',
        'reward': REWARD_EXECUTION_AWARE,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20,
        'family_error_rate': 0.10,
        'critical_value_simulations': simulations,
        'hac_lag_sessions': h - 1,
        'min_exposure_ratio': 0.30,
        'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
        'cutover_warm_start': {'enabled': warm_start, 'max_observations': 30 if warm_start else 0},
        'arm_reference_exposure_cap': 0.45,
        'arms': arms,
    }
    if include_prior:
        cfg['prior'] = validate_prior({
            'schema': PRIOR_SCHEMA,
            'evidence_sha256': 'a' * 64,
            'evidence_through': '2026-04-26',
            'reward': REWARD_EXECUTION_AWARE,
            'arm_reference_exposure_cap': 0.45,
            'allocator_note': 'spec14-h20-test',
            'equivalent_sessions': eq_sessions,
            'live_bleed_guard_k': live_bleed_guard_k,
            'arms': prior_arms,
        })
    d0 = date(2026, 5, 4)
    days = [d0 + timedelta(days=i) for i in range(n_days + 1)]
    mk_series = np.random.default_rng(999 + seed).standard_normal(n_days) * 0.01
    rows = []
    for a, mu in ((arms[0], 0.0), (arms[1], mu_live_bp), (arms[2], 0.0), (arms[3], 0.0)):
        noise = np.zeros(n_days) if a['id'] == 'base' else _gen_ma_overlap(rng, n_days, h)
        for i in range(n_days):
            delta = 0.0 if a['id'] == 'base' else (mu + sd_bp * float(noise[i])) * 1e-4
            rows.append({
                'context_identity': 'C',
                'status': 'complete',
                'signal_date': days[i].isoformat(),
                'known_date': days[i + 1].isoformat(),
                'arm_digest': a['definition_digest'],
                'session_offset': 1,
                'schema_version': LEDGER_SCHEMA_V3,
                'reward_semantic': REWARD_EXECUTION_AWARE,
                'row_kind': ROW_CUTOVER_WARM_START if warm_start else ROW_LIVE,
                'market_piece': float(mk_series[i]),
                'arm_exposure': 0.45,
                'base_exposure': 0.45,
                'delta': delta,
                'exit_window': h,
                'exec_identical': 0,
            })
    pol = {'policy_schema': POLICY_SCHEMA, 'opb': cfg, 'constraints': {'cost_objective': ROUND_TRIP_COST}}
    _, ev = select_arm(
        pol, arms, rows, identity='I', context='C', signal_date='2026-12-20', envelope={'exposure_cap': 0.45},
    )
    return ev, ev['arm_statistics']['fam_eq']


def test_spec14_f1_overlap_se_floor_formula_and_edge_f_ge_1():
    from services.l4_opb_selection import _decay_shares

    # 1. Exact formula check (SPEC §14 #1): banded O(n*H) overlap_se_factor matches dense matrix
    # sqrt(w^T R w) to 1e-12, and overlap_floored_live_se applies (resid_std / sqrt(1 - f^2)) * f
    # identically for scalar and numpy ndarray inputs.
    for h in (1, 5, 20):
        for n in (2, 22, 23, 30, 60):
            w = _decay_shares(n, 20.0)
            idx = np.arange(n)
            r_mat = np.clip(1.0 - np.abs(idx[:, None] - idx[None, :]) / float(h), 0.0, None)
            expected_f = math.sqrt(float(w @ r_mat @ w))
            got_f = overlap_se_factor(w, h)
            assert math.isclose(got_f, expected_f, rel_tol=1e-12, abs_tol=1e-15)
            assert 0.0 < got_f < 1.0
            expected_floor = (0.002 / math.sqrt(1.0 - expected_f * expected_f)) * expected_f
            assert math.isclose(overlap_floored_live_se(1e-6, 0.002, w, h), expected_floor, rel_tol=1e-12)
            assert math.isclose(overlap_floored_live_se(1.0, 0.002, w, h), 1.0, rel_tol=1e-12)
            arr_out = overlap_floored_live_se(np.array([1e-6, 1.0]), np.array([0.002, 0.002]), w, h)
            assert np.allclose(arr_out, [expected_floor, 1.0], rtol=1e-12)

    # 2. SPEC §14 #1 edge guard: f >= 1.0 (single session or degenerate single-weight vector)
    # MUST NOT divide by zero or return NaN; treated as no live evidence (pure prior).
    for degenerate_shares in (np.array([1.0]), np.array([0.0, 1.0, 0.0])):
        for h in (1, 5, 20):
            assert overlap_se_factor(degenerate_shares, h) == 1.0
            scalar_se = overlap_floored_live_se(0.001, 0.002, degenerate_shares, h)
            assert math.isinf(scalar_se) and scalar_se > 0.0 and not math.isnan(scalar_se)
            arr_se = overlap_floored_live_se(np.array([0.001, 0.002]), np.array([0.002, 0.003]), degenerate_shares, h)
            assert arr_se.shape == (2,)
            assert np.all(np.isinf(arr_se) & (arr_se > 0.0)) and not np.any(np.isnan(arr_se))

    prior_arm = {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4}
    merged_f1 = merge_prior_and_live(
        prior_arm,
        {'samples': 1, 'effective_samples': 1.0, 'mean': -0.05, 'standard_error': 1.0e-4},
        equivalent_sessions=250,
        live_residual_std=20e-4,
        live_shares=np.array([1.0]),
        overlap_sessions=20,
    )
    assert merged_f1['live_used'] is False
    assert merged_f1['live_standard_error'] is None
    assert merged_f1['mean'] == prior_arm['mean']
    assert math.isfinite(merged_f1['standard_error']) and merged_f1['standard_error'] == merged_f1['s0']
    # Must remain strict JSON serializable (no inf/NaN leakage).
    json.dumps(merged_f1, allow_nan=False)

    merged_eff1 = merge_prior_and_live(
        prior_arm,
        {'samples': 1, 'effective_samples': 1.0, 'mean': -0.05, 'standard_error': 1.0e-4},
        equivalent_sessions=250,
        live_residual_std=20e-4,
        live_shares=None,
        overlap_sessions=1,
    )
    assert merged_eff1['live_used'] is False
    assert merged_eff1['mean'] == prior_arm['mean']
    json.dumps(merged_eff1, allow_nan=False)

    # critical_value_with_prior with observations=1 (f == 1.0) returns finite pure-prior critical value.
    s0_u = round(1.0 / math.sqrt(250.0), 6)
    c_f1 = critical_value_with_prior(1, (s0_u, None, None), 0.10, 60, 20.0, 19, 4000, overlap_sessions=20)
    assert c_f1 is not None and math.isfinite(c_f1) and 1.0 < c_f1 < 2.0

    # Fail-closed guard: overlap_sessions > 1 without live_shares must raise rather than silently drop floor.
    with pytest.raises(ValueError, match='l4_distribution_opb_live_shares_required'):
        merge_prior_and_live(
            prior_arm,
            {'samples': 30, 'effective_samples': 25.0, 'mean': 3.6e-4, 'standard_error': 1.5e-4},
            equivalent_sessions=250,
            live_residual_std=20e-4,
            live_shares=None,
            overlap_sessions=20,
        )


def test_spec13_f1_overlap_se_floor_exec_aware_h20_selection_and_warm_start():
    # SPEC §14 #2 (replacing §13 #4(a)): Live consistent with prior (+3.6 bp/day, SE 1.0 bp,
    # eq=250, std=20 bp, H=20) across ALL 3 prior-coverage combinations:
    #   (a) all 3 challenger arms have prior
    #   (b) 1 challenger arm missing prior (2 have prior)
    #   (c) 2 challenger arms missing prior (only 1 has prior)
    # Selection rate of matching arm MUST be >= 90% at live 22, 23, 30, and 60 days (50 seeds each).
    n_seeds = 50
    combos = (
        ('all_3_prior', ('fam_eq', 'ra_3p5', 'ra_8')),
        ('1_missing_prior', ('fam_eq', 'ra_3p5')),
        ('2_missing_prior', ('fam_eq',)),
    )
    for combo_name, prior_ids in combos:
        for n_days in (22, 23, 30, 60):
            picks = 0
            for seed in range(n_seeds):
                ev, st = _run_exec_aware_h20_select(n_days, seed=seed, prior_arm_ids=prior_ids)
                if ev['arm_id'] == 'fam_eq':
                    picks += 1
                if n_days >= 23:
                    assert st['live']['effective_standard_error'] >= st['live']['standard_error']
                    assert st['critical_value'] < 3.5
            assert picks / n_seeds >= 0.90, f'{combo_name} n={n_days}: selection rate {picks}/{n_seeds} < 90%'

    # SPEC §13 #4(a) warm-start: 30-day cutover_warm_start on day 1 MUST also keep selection rate >= 90%.
    warm_picks = 0
    for seed in range(n_seeds):
        ev, st = _run_exec_aware_h20_select(30, seed=seed, warm_start=True)
        assert ev['rows_counted'][ROW_CUTOVER_WARM_START] > 0
        if ev['arm_id'] == 'fam_eq':
            warm_picks += 1
    assert warm_picks / n_seeds >= 0.90, f'30d warm-start selection rate {warm_picks}/{n_seeds} < 90%'

    # SPEC §13 #4(c) + §15 #3 (restored from -200 bp back to original -120 bp):
    # Strongly negative live edge (-120 bp/day) under H=20 MUST revert to base via the live-bleed guard.
    ev_neg, st_neg = _run_exec_aware_h20_select(60, mu_prior_bp=3.6, mu_live_bp=-120.0, seed=7)
    assert ev_neg['arm_id'] == 'base'
    assert ev_neg['status'] == 'no_calibrated_edge'
    assert ev_neg['decision_reason'] == 'live_bleed_guard_fallback_base'
    assert st_neg['disqualified'] is True
    assert st_neg['disqualified_reason'] == 'live_bleed_guard'
    guard_ev = st_neg['live_bleed_guard']
    assert guard_ev['evaluated'] is True
    assert guard_ev['blocked'] is True
    assert guard_ev['reason'] == 'live_bleed_guard'
    assert guard_ev['k'] == 2.5
    from services.l4_opb_selection import _decay_shares
    assert math.isclose(guard_ev['live_mean'], st_neg['live']['mean'], rel_tol=1e-12)
    assert math.isclose(
        guard_ev['live_se'],
        20.0e-4 * overlap_se_factor(_decay_shares(60, 20.0), 20),
        rel_tol=1e-12,
    )
    assert guard_ev['live_mean'] + guard_ev['k'] * guard_ev['live_se'] < 0.0
    assert 'fam_eq' in ev_neg['prior']['live_bleed_blocked_arms']
    assert ev_neg['prior']['live_bleed_blocked_arms']['fam_eq']['reason'] == 'live_bleed_guard'
    assert ev_neg['prior']['live_bleed_blocked_arms']['fam_eq']['k'] == 2.5
    json.dumps(ev_neg, allow_nan=False)


def test_spec13_f1_exec_aware_h20_zero_edge_controls_false_leave_rate():
    from services.l4_opb_selection import _decay_shares, _live_residual_std, market_neutral_edge

    alpha = 0.10
    n_arms = 3
    h = 20
    lag = h - 1
    window, half_life, eq_sessions, sims = 60, 20.0, 250, 8000
    s0_unit = round(1.0 / math.sqrt(eq_sessions), 6)
    trials = 400
    mc_upper = alpha + 3.0 * math.sqrt(alpha * (1.0 - alpha) / trials)

    # SPEC §14 #2: test ALL 3 prior-coverage combinations (all-3, 1-missing, 2-missing)
    # across both the short boundary window (n=23) and n=30 under H=20 zero edge.
    for n_days in (23, 30):
        shares = _decay_shares(n_days, half_life)
        for missing_count, label in ((0, 'all_3_prior'), (1, '1_missing_prior'), (2, '2_missing_prior')):
            units = (s0_unit,) * (n_arms - missing_count) + (None,) * missing_count
            c_h20 = critical_value_with_prior(
                n_days, units, alpha, window, half_life, lag, sims, overlap_sessions=h,
            )
            assert 1.5 < c_h20 < 2.8, f'{label} n={n_days}: c_h20={c_h20}'

            rng = np.random.default_rng(20261224 + n_days * 10 + missing_count)
            false_leaves = 0
            for _ in range(trials):
                mk = rng.standard_normal(n_days)
                any_leave = False
                for idx in range(n_arms):
                    y = _gen_ma_overlap(rng, n_days, h)
                    ls = market_neutral_edge(list(y), list(mk), window=window, half_life=half_life, lag=lag)
                    rs = _live_residual_std(y, mk, shares)
                    if units[idx] is not None:
                        pr = {
                            'mean': float(rng.standard_normal() / math.sqrt(eq_sessions)),
                            'standard_error': 1.0 / math.sqrt(2000.0),
                            'sessions': 2000,
                            'residual_std': 1.0,
                        }
                        merged = merge_prior_and_live(
                            pr, ls, equivalent_sessions=eq_sessions, live_residual_std=rs,
                            live_shares=shares, overlap_sessions=h,
                        )
                        if merged['mean'] - c_h20 * merged['standard_error'] > 0.0:
                            any_leave = True
                            break
                    else:
                        eff_se = overlap_floored_live_se(ls['standard_error'], rs, shares, h)
                        if ls['mean'] - c_h20 * eff_se > 0.0:
                            any_leave = True
                            break
                if any_leave:
                    false_leaves += 1
            assert false_leaves / trials <= mc_upper, (
                f'{label} n={n_days}: false_leave={false_leaves}/{trials} ({false_leaves/trials:.4f}) > {mc_upper:.4f}'
            )


def test_spec14_no_prior_path_never_applies_overlap_floor():
    """SPEC §14 #3: When NO prior is present (or prior_used is False), MUST NOT apply overlap SE floor.

    Removing the no-prior guard (applying overlap_floored_live_se when prior is absent or unused)
    immediately turns this test RED because floored_se > 1.5 * raw_hac_se on H=20 short live data.
    """
    from services.l4_opb_selection import (
        _decay_shares,
        _live_residual_std,
        critical_value,
        market_neutral_edge,
    )

    n_days = 25
    h = 20
    lag = h - 1
    window, half_life, alpha, sims = 60, 20.0, 0.10, 4000
    ev, st = _run_exec_aware_h20_select(
        n_days, seed=3, simulations=sims, include_prior=False,
    )
    assert 'prior' not in ev
    assert 'effective_standard_error' not in st
    assert 'live' not in st

    # Recompute exact raw unfloored HAC SE and unfloored critical_value on the identical series.
    rng = np.random.default_rng(3)
    y_fam = (3.6 + 20.0 * _gen_ma_overlap(rng, n_days, h)) * 1e-4
    mk = np.random.default_rng(999 + 3).standard_normal(n_days) * 0.01
    raw_stats = market_neutral_edge(list(y_fam), list(mk), window=window, half_life=half_life, lag=lag)
    shares = _decay_shares(n_days, half_life)
    rs = _live_residual_std(y_fam, mk, shares)
    floored_se = overlap_floored_live_se(raw_stats['standard_error'], rs, shares, h)
    raw_c = critical_value(n_days, 3, alpha, window, half_life, lag, sims, overlap_sessions=h)

    # Confirm the floor WOULD materially change SE if erroneously applied on the no-prior path.
    assert floored_se > raw_stats['standard_error'] * 1.5
    assert math.isclose(st['standard_error'], raw_stats['standard_error'], rel_tol=1e-12, abs_tol=1e-15)
    assert not math.isclose(st['standard_error'], floored_se, rel_tol=1e-3)
    assert math.isclose(st['critical_value'], raw_c, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(
        st['lower_bound'],
        raw_stats['mean'] - raw_c * raw_stats['standard_error'],
        rel_tol=1e-12,
        abs_tol=1e-15,
    )

    # Also confirm that when prior config is present but rejected (prior_used == False, e.g. digest mismatch),
    # no floor is applied either (keeps unfloored HAC SE and critical_value).
    ev_rej, st_rej = _run_exec_aware_h20_select(
        n_days, seed=3, simulations=sims, prior_arm_ids=(), include_prior=True,
    )
    assert ev_rej['prior']['used'] is False
    assert ev_rej['prior']['reason'] == 'definition_digest_mismatch'
    assert 'effective_standard_error' not in st_rej['live']
    assert math.isclose(st_rej['standard_error'], raw_stats['standard_error'], rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(st_rej['critical_value'], raw_c, rel_tol=1e-12, abs_tol=1e-15)


def test_spec13_f2_append_22d_h20_weight_capped_at_session_share():
    from datetime import date, timedelta
    from services.l4_opb_selection import _intercept_statistics, _live_residual_std

    d_arm = digest({'score_weighting': 'family_equal'})
    d_new = digest({'risk_aversion': 3.5})
    h = 20
    lag = h - 1
    old_sessions = 2000
    new_sessions = 22
    session_share = new_sessions / float(old_sessions + new_sessions)

    # 1. SPEC §13 #4(d): Across 20 seeds of 22-day MA(19) append into 2000-day prior,
    # new data's posterior weight w_new / (w_old + w_new) MUST be <= 22 / (2000 + 22).
    max_weight_share = 0.0
    for seed in range(20):
        rng = np.random.default_rng(seed)
        base_prior = validate_prior({
            'schema': PRIOR_SCHEMA,
            'evidence_sha256': 'b' * 64,
            'evidence_through': '2026-04-26',
            'reward': REWARD_EXECUTION_AWARE,
            'arm_reference_exposure_cap': 0.45,
            'allocator_note': 'f2-test',
            'equivalent_sessions': 250,
            'live_bleed_guard_k': 2.5,
            'arms': {
                d_arm: {'mean': 3.6e-4, 'standard_error': 1.6e-4, 'sessions': old_sessions, 'residual_std': 20e-4},
            },
        })
        y = list(_gen_ma_overlap(rng, new_sessions, h) * 20e-4)
        mk = list(rng.standard_normal(new_sessions) * 0.01)
        ds = [(date(2026, 5, 1) + timedelta(days=i)).isoformat() for i in range(new_sessions)]
        updated = opb_prior.append_to_prior(
            base_prior, new_arm_series={d_arm: (y, mk, ds)}, cutoff_date=ds[-1], exit_window=h,
        )
        old_se = base_prior['arms'][d_arm]['standard_error']
        post_se = updated['arms'][d_arm]['standard_error']
        w_old = 1.0 / (old_se ** 2)
        w_tot = 1.0 / (post_se ** 2)
        w_new_share = (w_tot - w_old) / w_tot
        max_weight_share = max(max_weight_share, w_new_share)
        assert w_new_share <= session_share + 1e-12

    # 2. 12 consecutive monthly 22-day zero-edge MA(19) appends preserve ten-year evidence (not collapsing to ~0.6 bp).
    final_means_bp = []
    for seed in range(15):
        rng = np.random.default_rng(100 + seed)
        p = validate_prior({
            'schema': PRIOR_SCHEMA,
            'evidence_sha256': 'c' * 64,
            'evidence_through': '2026-04-26',
            'reward': REWARD_EXECUTION_AWARE,
            'arm_reference_exposure_cap': 0.45,
            'allocator_note': 'f2-12m',
            'equivalent_sessions': 250,
            'live_bleed_guard_k': 2.5,
            'arms': {
                d_arm: {'mean': 3.6e-4, 'standard_error': 1.6e-4, 'sessions': old_sessions, 'residual_std': 20e-4},
            },
        })
        day = date(2026, 5, 1)
        for _ in range(12):
            y = list(_gen_ma_overlap(rng, new_sessions, h) * 20e-4)
            mk = list(rng.standard_normal(new_sessions) * 0.01)
            ds = [(day + timedelta(days=i)).isoformat() for i in range(new_sessions)]
            day += timedelta(days=30)
            p = opb_prior.append_to_prior(p, new_arm_series={d_arm: (y, mk, ds)}, cutoff_date=ds[-1], exit_window=h)
        final_means_bp.append(p['arms'][d_arm]['mean'] * 1e4)
    assert float(np.median(final_means_bp)) > 2.5

    # 3. Independently kills Floor 2a (overlap floor in estimate_arm_prior):
    # brand-new arm appended with 22 MA(19) days MUST have SE >= resid_std * overlap_se_factor(uniform_22, 20).
    rng_a = np.random.default_rng(2026)
    y_a = _gen_ma_overlap(rng_a, new_sessions, h) * 20e-4
    mk_a = rng_a.standard_normal(new_sessions) * 0.01
    shares_u = np.full(new_sessions, 1.0 / new_sessions, dtype=float)
    _, _, raw_hac_se = _intercept_statistics(y_a, mk_a, shares_u, lag)
    rs_a = _live_residual_std(y_a, mk_a, shares_u)
    expected_floor_a = overlap_floored_live_se(float(raw_hac_se), rs_a, shares_u, h)
    assert expected_floor_a > float(raw_hac_se) * 1.5
    ds_a = [(date(2026, 5, 1) + timedelta(days=i)).isoformat() for i in range(new_sessions)]
    prior_base = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'd' * 64,
        'evidence_through': '2026-04-26',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'f2-floor2a',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_arm: {'mean': 3.6e-4, 'standard_error': 1.6e-4, 'sessions': old_sessions, 'residual_std': 20e-4},
        },
    })
    app_new = opb_prior.append_to_prior(
        prior_base, new_arm_series={d_new: (list(y_a), list(mk_a), ds_a)}, cutoff_date=ds_a[-1], exit_window=h,
    )
    assert math.isclose(app_new['arms'][d_new]['standard_error'], expected_floor_a, rel_tol=1e-12)

    # 4. Independently kills Floor 2b (session-share floor `old_se * sqrt(n0/n1)`):
    # calm-month 22-day append with tiny resid_std (2 bp -> Floor 2a ~1.4 bp << Floor 2b ~15.2 bp)
    # MUST STILL cap new data weight at <= 22 / (2000 + 22)!
    y_calm = list(_gen_ma_overlap(np.random.default_rng(77), new_sessions, h) * 2e-4)
    mk_calm = list(np.random.default_rng(78).standard_normal(new_sessions) * 0.01)
    app_calm = opb_prior.append_to_prior(
        prior_base, new_arm_series={d_arm: (y_calm, mk_calm, ds_a)}, cutoff_date=ds_a[-1], exit_window=h,
    )
    w0_c = 1.0 / (prior_base['arms'][d_arm]['standard_error'] ** 2)
    wt_c = 1.0 / (app_calm['arms'][d_arm]['standard_error'] ** 2)
    assert (wt_c - w0_c) / wt_c <= session_share + 1e-12


# ---------------------------------------------------------------------------
# SPEC §15 F1 (CR r7): Live-bleed guard (`live_mean + k * live_se < 0`), k validation, & S1 debiasing lock
# ---------------------------------------------------------------------------
def test_spec15_f1_live_bleed_guard_simulation_all3_and_1prior():
    """SPEC §15 #3: Both all-3-prior and 1-prior (>= 100 seeds/cell, H=20, exec-aware, k=2.5):
    - -80 bp/day live bleed: staying rate at days 23, 30, 60 ALL <= 10%
    - -120 bp/day live bleed: staying rate at days 23, 30, 60 ALL <= 2%
    """
    n_seeds = 100
    combos = (
        ('all_3_prior', ('fam_eq', 'ra_3p5', 'ra_8')),
        ('1_prior', ('fam_eq',)),
    )
    bleed_caps = (
        (-80.0, 0.10),
        (-120.0, 0.02),
    )
    for combo_name, prior_ids in combos:
        for bleed_bp, max_stay_rate in bleed_caps:
            for n_days in (23, 30, 60):
                stayed = 0
                blocked_checked = 0
                for seed in range(n_seeds):
                    ev, st = _run_exec_aware_h20_select(
                        n_days,
                        mu_prior_bp=3.6,
                        mu_live_bp=bleed_bp,
                        seed=1000 + seed,
                        simulations=2000,
                        prior_arm_ids=prior_ids,
                        live_bleed_guard_k=2.5,
                    )
                    if ev['arm_id'] == 'fam_eq':
                        stayed += 1
                    if st['live_bleed_guard']['blocked']:
                        from services.l4_opb_selection import _decay_shares
                        blocked_checked += 1
                        assert st['disqualified'] is True
                        assert st['disqualified_reason'] == 'live_bleed_guard'
                        assert st['live_bleed_guard']['reason'] == 'live_bleed_guard'
                        assert st['live_bleed_guard']['k'] == 2.5
                        assert math.isclose(
                            st['live_bleed_guard']['live_se'],
                            20.0e-4 * overlap_se_factor(_decay_shares(n_days, 20.0), 20),
                            rel_tol=1e-12,
                        )
                        assert (
                            st['live_bleed_guard']['live_mean']
                            + 2.5 * st['live_bleed_guard']['live_se']
                            < 0.0
                        )
                        assert 'fam_eq' in ev['prior']['live_bleed_blocked_arms']
                        if blocked_checked == 1:
                            json.dumps(ev, allow_nan=False)
                rate = stayed / n_seeds
                assert rate <= max_stay_rate, (
                    f'{combo_name} bleed={bleed_bp}bp n={n_days}: '
                    f'stay_rate={stayed}/{n_seeds} ({rate:.3f}) > {max_stay_rate:.2f}'
                )
                assert blocked_checked > 0


def test_spec15_f1_live_bleed_guard_edge_cases_and_k_validation(tmp_path):
    """SPEC §15 #1 & #2: no-live-evidence skips guard, all-blocked falls back to base,
    partial-block selects non-bleeding positive arm, and live_bleed_guard_k has zero runtime default."""
    from datetime import date, timedelta
    from services.l4_opb_selection import evaluate_live_bleed_guard

    # 1. No live evidence (n_days = 0, 10, 22 -> lag=19 has insufficient effective samples; plus f >= 1)
    # MUST NOT apply live-bleed guard; prior arm stays selected.
    for n_days in (0, 10, 22):
        ev, st = _run_exec_aware_h20_select(
            n_days, mu_prior_bp=3.6, mu_live_bp=-150.0, seed=5, simulations=2000, live_bleed_guard_k=2.5,
        )
        assert ev['arm_id'] == 'fam_eq', f'n_days={n_days} should keep prior arm without live evidence'
        assert st['live_bleed_guard']['evaluated'] is False
        assert st['live_bleed_guard']['blocked'] is False
        assert st['live_bleed_guard']['reason'] is None
        assert st['live_bleed_guard']['k'] == 2.5
        assert ev['prior']['live_bleed_blocked_arms'] == {}
        assert 'disqualified' not in st

    guard_no_live = evaluate_live_bleed_guard(-0.05, None, live_used=False, guard_k=2.5)
    assert guard_no_live['evaluated'] is False and guard_no_live['blocked'] is False

    # 2. All 3 prior challengers bleeding (-100 bp/day, while posterior lower_bound > 0 without guard)
    # -> ALL blocked by live_bleed_guard, falls back to base with live_bleed_guard_fallback_base.
    h = 20
    n_days = 30
    arms = [
        {'id': 'base', 'definition_digest': digest({})},
        {'id': 'fam_eq', 'definition_digest': digest({'score_weighting': 'family_equal'})},
        {'id': 'ra_3p5', 'definition_digest': digest({'risk_aversion': 3.5})},
        {'id': 'ra_8', 'definition_digest': digest({'risk_aversion': 8.0})},
    ]
    for a in arms:
        a.update(effective_digest=a['definition_digest'], constraints={'exposure_cap': 0.45})
    prior_all_pos = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'e' * 64,
        'evidence_through': '2026-04-26',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec15-all-bleed',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            a['definition_digest']: {
                'mean': 5.0e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4,
            }
            for a in arms if a['id'] != 'base'
        },
    })
    cfg_all = {
        'enabled': True, 'schema_version': OPB_SCHEMA_V3, 'approved_policy_identity': 'I',
        'reward': REWARD_EXECUTION_AWARE, 'reward_window_observations': 60,
        'reward_half_life_observations': 20, 'family_error_rate': 0.10,
        'critical_value_simulations': 2000, 'hac_lag_sessions': h - 1,
        'min_exposure_ratio': 0.30,
        'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
        'cutover_warm_start': {'enabled': False, 'max_observations': 0},
        'arm_reference_exposure_cap': 0.45,
        'prior': prior_all_pos,
        'arms': arms,
    }
    pol_all = {'policy_schema': POLICY_SCHEMA, 'opb': cfg_all, 'constraints': {'cost_objective': ROUND_TRIP_COST}}

    def _rows_for(mu_map, seed=11):
        rng = np.random.default_rng(seed)
        d0 = date(2026, 5, 4)
        days = [d0 + timedelta(days=i) for i in range(n_days + 1)]
        mk = np.random.default_rng(500 + seed).standard_normal(n_days) * 0.01
        rows = []
        for a in arms:
            mu = mu_map[a['id']]
            noise = np.zeros(n_days) if a['id'] == 'base' else _gen_ma_overlap(rng, n_days, h)
            for i in range(n_days):
                rows.append({
                    'context_identity': 'C', 'status': 'complete',
                    'signal_date': days[i].isoformat(), 'known_date': days[i + 1].isoformat(),
                    'arm_digest': a['definition_digest'], 'session_offset': 1,
                    'schema_version': LEDGER_SCHEMA_V3, 'reward_semantic': REWARD_EXECUTION_AWARE,
                    'row_kind': ROW_LIVE, 'market_piece': float(mk[i]),
                    'arm_exposure': 0.45, 'base_exposure': 0.45,
                    'delta': 0.0 if a['id'] == 'base' else (mu + 20.0 * float(noise[i])) * 1e-4,
                    'exit_window': h, 'exec_identical': 0,
                })
        return rows

    _, ev_all_bleed = select_arm(
        pol_all, arms, _rows_for({'base': 0.0, 'fam_eq': -100.0, 'ra_3p5': -100.0, 'ra_8': -100.0}),
        identity='I', context='C', signal_date='2026-12-20', envelope={'exposure_cap': 0.45},
    )
    assert ev_all_bleed['arm_id'] == 'base'
    assert ev_all_bleed['status'] == 'no_calibrated_edge'
    assert ev_all_bleed['decision_reason'] == 'live_bleed_guard_fallback_base'
    assert set(ev_all_bleed['prior']['live_bleed_blocked_arms']) == {'fam_eq', 'ra_3p5', 'ra_8'}
    assert any(
        ev_all_bleed['arm_statistics'][aid]['posterior']['lower_bound'] > 0.0
        for aid in ('fam_eq', 'ra_3p5', 'ra_8')
    )
    for aid in ('fam_eq', 'ra_3p5', 'ra_8'):
        blk = ev_all_bleed['prior']['live_bleed_blocked_arms'][aid]
        assert blk['reason'] == 'live_bleed_guard' and blk['k'] == 2.5
        assert blk['live_mean'] + blk['k'] * blk['live_se'] < 0.0
    json.dumps(ev_all_bleed, allow_nan=False)

    # 3. Partial block: fam_eq bleeds (-150 bp) while ra_3p5 is healthy (+3.6 bp) -> fam_eq blocked, ra_3p5 wins!
    _, ev_partial = select_arm(
        pol_all, arms, _rows_for({'base': 0.0, 'fam_eq': -150.0, 'ra_3p5': 3.6, 'ra_8': -150.0}),
        identity='I', context='C', signal_date='2026-12-20', envelope={'exposure_cap': 0.45},
    )
    assert ev_partial['arm_id'] == 'ra_3p5'
    assert ev_partial['status'] == 'learned_policy'
    assert ev_partial['decision_reason'] == 'posterior_edge'
    assert set(ev_partial['prior']['live_bleed_blocked_arms']) == {'fam_eq', 'ra_8'}
    assert ev_partial['arm_statistics']['ra_3p5']['live_bleed_guard']['blocked'] is False

    # 4. Strict validation of live_bleed_guard_k in validate_prior, opb_prior.build_prior, and CLI (NO default!)
    missing_k = {k: v for k, v in prior_all_pos.items() if k != 'live_bleed_guard_k'}
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
        validate_prior(missing_k)
    for bad_k in (None, True, False, 0, 0.0, -2.5, 10.01, float('nan'), float('inf'), '2.5'):
        with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
            validate_prior({**prior_all_pos, 'live_bleed_guard_k': bad_k})
    assert validate_prior({**prior_all_pos, 'live_bleed_guard_k': 10.0})['live_bleed_guard_k'] == 10.0

    rng_v = np.random.default_rng(77)
    d_3p5 = digest({'risk_aversion': 3.5})
    series_v = {d_3p5: (list(0.002 + rng_v.normal(0.0, 0.001, 25)), list(rng_v.normal(0.0, 0.01, 25)),
                        [f'2026-08-{i+1:02d}' for i in range(25)])}
    with pytest.raises(TypeError):
        opb_prior.build_prior(
            arm_series=series_v, reward=REWARD_EXPOSURE_NORMALIZED, arm_reference_exposure_cap=0.45,
            allocator_note='no-k', equivalent_sessions=250, cutoff_date='2026-09-01',
        )
    for bad_k in (None, True, 0, -1.0, 10.5, float('nan'), float('inf'), '2.5'):
        with pytest.raises(ValueError, match='opb_prior_live_bleed_guard_k_invalid'):
            opb_prior.build_prior(
                arm_series=series_v, reward=REWARD_EXPOSURE_NORMALIZED, arm_reference_exposure_cap=0.45,
                allocator_note='bad-k', equivalent_sessions=250, live_bleed_guard_k=bad_k,
                cutoff_date='2026-09-01',
            )
    in_path = tmp_path / 'in_no_k.json'
    in_path.write_text(json.dumps({
        'reward': REWARD_EXPOSURE_NORMALIZED, 'arm_reference_exposure_cap': 0.45,
        'arms': {d_3p5: {'deltas': series_v[d_3p5][0], 'market': series_v[d_3p5][1], 'dates': series_v[d_3p5][2]}},
    }), encoding='utf-8')
    with pytest.raises(SystemExit):
        opb_prior.main([
            'build', '--input', str(in_path), '--reward', REWARD_EXPOSURE_NORMALIZED,
            '--arm-reference-exposure-cap', '0.45', '--allocator-note', 'cli-no-k',
            '--equivalent-sessions', '250', '--cutoff-date', '2026-09-01',
            '--out', str(tmp_path / 'out_no_k.json'),
        ])


def test_cr_r7_s1_s0_unit_for_short_window_debiasing_numeric():
    """CR r7 Suggestion 1: Direct numeric lock on `_s0_unit_for` / `prior_s0_unit` short-window
    MA(H-1) debiasing (`sigma_hat = live_rs / sqrt(1 - f^2)`) so removing it turns RED immediately."""
    from services.l4_opb_selection import _decay_shares, prior_s0_unit

    n_days = 23
    h = 20
    half_life = 20.0
    eq_sessions = 250
    shares = _decay_shares(n_days, half_life)
    f = overlap_se_factor(shares, h)
    dof = 1.0 - f * f
    assert 0.5 < f < 0.9 and dof < 0.65

    s0 = 1.2649110640673518e-4
    live_rs = 14.0e-4
    merged = {'s0': s0, 'residual_std': 20.0e-4}

    expected_debiased = round(s0 / (live_rs / math.sqrt(dof)), 6)
    undebiased = round(s0 / live_rs, 6)
    # Debiasing shifts s0_unit by > 25% at n=23, H=20.
    assert expected_debiased < undebiased * 0.75
    got = prior_s0_unit(
        merged, live_residual_std=live_rs, live_shares=shares,
        overlap_sessions=h, equivalent_sessions=eq_sessions,
    )
    assert got == expected_debiased
    assert got != undebiased

    # End-to-end lock via select_arm at n=23, H=20: critical_value MUST equal the debiased
    # critical_value_with_prior (not the undebiased one!).
    ev, st = _run_exec_aware_h20_select(
        n_days, seed=3, simulations=4000, prior_arm_ids=('fam_eq', 'ra_3p5', 'ra_8'),
    )
    debiased_units = []
    undebiased_units = []
    for aid in ('fam_eq', 'ra_3p5', 'ra_8'):
        arm_st = ev['arm_statistics'][aid]
        s0_i = arm_st['prior']['s0']
        rs_i = arm_st['live']['residual_std']
        debiased_units.append(round(s0_i / (rs_i / math.sqrt(dof)), 6))
        undebiased_units.append(round(s0_i / rs_i, 6))
    c_debiased = critical_value_with_prior(
        n_days, tuple(debiased_units), 0.10, 60, half_life, h - 1, 4000, overlap_sessions=h,
    )
    c_undebiased = critical_value_with_prior(
        n_days, tuple(undebiased_units), 0.10, 60, half_life, h - 1, 4000, overlap_sessions=h,
    )
    assert not math.isclose(c_debiased, c_undebiased, rel_tol=1e-4)
    assert math.isclose(st['critical_value'], c_debiased, rel_tol=1e-12, abs_tol=1e-15)
    assert not math.isclose(st['critical_value'], c_undebiased, rel_tol=1e-4)


# ---------------------------------------------------------------------------
# SPEC §16 F1 (CR r8): Live-bleed guard sees pre-evidence_through sessions in same 60d window
# (post-append 1d/10d, context-switch warmup-only, zero double-counting) + CR r8 S1 (k != 2.5)
# ---------------------------------------------------------------------------
def _make_exec_aware_h20_arms_and_policy(
    *,
    prior_cfg: dict,
    warm_start: bool = False,
    warm_max: int = 30,
    simulations: int = 2000,
):
    h = 20
    arms = [
        {'id': 'base', 'definition_digest': digest({})},
        {'id': 'fam_eq', 'definition_digest': digest({'score_weighting': 'family_equal'})},
        {'id': 'ra_3p5', 'definition_digest': digest({'risk_aversion': 3.5})},
        {'id': 'ra_8', 'definition_digest': digest({'risk_aversion': 8.0})},
    ]
    for a in arms:
        a.update(effective_digest=a['definition_digest'], constraints={'exposure_cap': 0.45})
    cfg = {
        'enabled': True,
        'schema_version': OPB_SCHEMA_V3,
        'approved_policy_identity': 'I',
        'reward': REWARD_EXECUTION_AWARE,
        'reward_window_observations': 60,
        'reward_half_life_observations': 20,
        'family_error_rate': 0.10,
        'critical_value_simulations': simulations,
        'hac_lag_sessions': h - 1,
        'min_exposure_ratio': 0.30,
        'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
        'cutover_warm_start': {'enabled': warm_start, 'max_observations': warm_max if warm_start else 0},
        'arm_reference_exposure_cap': 0.45,
        'prior': validate_prior(prior_cfg),
        'arms': arms,
    }
    pol = {'policy_schema': POLICY_SCHEMA, 'opb': cfg, 'constraints': {'cost_objective': ROUND_TRIP_COST}}
    return arms, pol


def _make_exec_aware_h20_rows(
    arms: list[dict],
    *,
    n_days: int,
    mu_map_bp: dict[str, float],
    seed: int,
    start_date,
    context: str = 'C',
    row_kind: str = ROW_LIVE,
    sd_bp: float = 20.0,
    h: int = 20,
):
    from datetime import timedelta

    rng = np.random.default_rng(seed)
    mk_series = np.random.default_rng(7000 + seed).standard_normal(n_days) * 0.01
    days = [start_date + timedelta(days=i) for i in range(n_days + 1)]
    rows = []
    by_arm_deltas = {}
    for a in arms:
        aid = a['id']
        mu = mu_map_bp[aid]
        noise = np.zeros(n_days) if aid == 'base' else _gen_ma_overlap(rng, n_days, h)
        arm_deltas = []
        for i in range(n_days):
            delta = 0.0 if aid == 'base' else (mu + sd_bp * float(noise[i])) * 1e-4
            arm_deltas.append(delta)
            rows.append({
                'context_identity': context,
                'status': 'complete',
                'signal_date': days[i].isoformat(),
                'known_date': days[i + 1].isoformat(),
                'arm_digest': a['definition_digest'],
                'session_offset': 1,
                'schema_version': LEDGER_SCHEMA_V3,
                'reward_semantic': REWARD_EXECUTION_AWARE,
                'row_kind': row_kind,
                'market_piece': float(mk_series[i]),
                'arm_exposure': 0.45,
                'base_exposure': 0.45,
                'delta': delta,
                'exit_window': h,
                'exec_identical': 0,
            })
        by_arm_deltas[aid] = arm_deltas
    known_dates = [days[i + 1].isoformat() for i in range(n_days)]
    return rows, by_arm_deltas, list(mk_series), known_dates


def test_spec16_f1_post_append_bleed_guard_1d_and_10d():
    """SPEC §16 #5 (CR r8 F1): After `append_to_prior` advances `evidence_through`, at Day 1
    and Day 10 after append, an arm bleeding -80 bp/day in the prior segment MUST STILL be
    blocked (>= 100 seeds/cell, staying rate <= 10%), while evidence records the guard's
    actual live_mean, live_se, k, and sessions."""
    from datetime import date
    from services.l4_opb_selection import _decay_shares, _live_residual_std, market_neutral_edge

    h = 20
    pre_days = 22  # Exact minimum append window (22 days -> 22+1=23d at Day 1, 22+10=32d at Day 10)
    n_seeds = 100
    d_fam = digest({'score_weighting': 'family_equal'})
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    base_prior = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'a' * 64,
        'evidence_through': '2026-04-26',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec16-post-append',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
            d_3p5: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
            d_8: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
        },
    })
    arms, _ = _make_exec_aware_h20_arms_and_policy(prior_cfg=base_prior)

    stayed_by_offset = {1: 0, 10: 0}
    blocked_by_offset = {1: 0, 10: 0}
    for seed in range(n_seeds):
        total_days = pre_days + 10
        all_rows, by_arm, mk_all, known_all = _make_exec_aware_h20_rows(
            arms,
            n_days=total_days,
            mu_map_bp={'base': 0.0, 'fam_eq': -80.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
            seed=2000 + seed,
            start_date=date(2026, 5, 4),
        )
        # Real `append_to_prior` over the first 22 days advances evidence_through to day 22!
        appended_prior = opb_prior.append_to_prior(
            base_prior,
            new_arm_series={
                d_fam: (by_arm['fam_eq'][:pre_days], mk_all[:pre_days], known_all[:pre_days]),
                d_3p5: (by_arm['ra_3p5'][:pre_days], mk_all[:pre_days], known_all[:pre_days]),
                d_8: (by_arm['ra_8'][:pre_days], mk_all[:pre_days], known_all[:pre_days]),
            },
            cutoff_date=known_all[pre_days - 1],
            arm_reference_exposure_cap=0.45,
            exit_window=h,
        )
        assert appended_prior['evidence_through'] == known_all[pre_days - 1]
        _, pol_app = _make_exec_aware_h20_arms_and_policy(prior_cfg=appended_prior)

        for post_offset in (1, 10):
            cutoff_n = pre_days + post_offset
            sig_date = known_all[cutoff_n - 1]
            rows_slice = [r for r in all_rows if r['known_date'] <= sig_date]
            # signal_date must be strictly after evidence_through (guaranteed since post_offset >= 1)
            _, ev = select_arm(
                pol_app, arms, rows_slice,
                identity='I', context='C', signal_date=sig_date, envelope={'exposure_cap': 0.45},
            )
            st = ev['arm_statistics']['fam_eq']
            # Posterior ONLY sees post_offset days (< 23 -> pure prior, zero double-counting),
            # and its lower bound stays strictly positive (without the guard, fam_eq would stay!).
            assert st['live']['samples'] == post_offset
            assert st['posterior']['mean'] == appended_prior['arms'][d_fam]['mean']
            assert st['posterior']['lower_bound'] > 0.0
            assert ev['rows_counted']['excluded_by_prior_evidence_through'] == pre_days * len(arms)
            # Guard sees ALL (pre_days + post_offset) sessions in the 60-day window!
            guard = st['live_bleed_guard']
            assert guard['evaluated'] is True
            assert guard['sessions'] == cutoff_n
            assert guard['k'] == 2.5
            if ev['arm_id'] == 'fam_eq':
                stayed_by_offset[post_offset] += 1
            if guard['blocked']:
                blocked_by_offset[post_offset] += 1
                blk = ev['prior']['live_bleed_blocked_arms']['fam_eq']
                assert blk['sessions'] == cutoff_n
                assert blk['live_mean'] == guard['live_mean']
                assert blk['live_se'] == guard['live_se']
                assert blk['k'] == 2.5
                assert blk['live_mean'] + 2.5 * blk['live_se'] < 0.0
                if seed == 0:
                    # Independent formula verification on the unexcluded cutoff_n-day series (SPEC §17: prior residual_std * f).
                    g_y = by_arm['fam_eq'][:cutoff_n]
                    g_m = mk_all[:cutoff_n]
                    exp_stats = market_neutral_edge(g_y, g_m, window=60, half_life=20, lag=h - 1)
                    g_shares = _decay_shares(cutoff_n, 20.0)
                    exp_se = float(appended_prior['arms'][d_fam]['residual_std']) * overlap_se_factor(g_shares, h)
                    assert math.isclose(guard['live_mean'], exp_stats['mean'], rel_tol=1e-12, abs_tol=1e-15)
                    assert math.isclose(guard['live_se'], exp_se, rel_tol=1e-12, abs_tol=1e-15)
                    json.dumps(ev, allow_nan=False)

    for post_offset in (1, 10):
        rate = stayed_by_offset[post_offset] / n_seeds
        assert rate <= 0.10, (
            f'post-append +{post_offset}d: stay_rate={stayed_by_offset[post_offset]}/{n_seeds} ({rate:.3f}) > 0.10'
        )
        assert blocked_by_offset[post_offset] >= 90


def test_spec16_f1_context_switch_warmup_only_bleed_guard():
    """SPEC §16 #5 (CR r8 F1): After switching context where ONLY cutover_warm_start rows exist
    and ALL dates are <= evidence_through, a bleeding arm MUST STILL be blocked, while rows from
    another context NEVER leak into the guard."""
    from datetime import date

    h = 20
    warm_days = 30
    d_fam = digest({'score_weighting': 'family_equal'})
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    # All 30 warm-start rows end on 2026-06-03 == evidence_through; signal_date is 2026-06-04.
    prior_cfg = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'b' * 64,
        'evidence_through': '2026-06-03',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec16-warmup-only',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
            d_3p5: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
            d_8: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
        },
    })
    arms, pol = _make_exec_aware_h20_arms_and_policy(prior_cfg=prior_cfg, warm_start=True, warm_max=30)

    # Include healthy rows from OLD context C_old to prove guard stays strictly same-context!
    old_ctx_rows, _, _, _ = _make_exec_aware_h20_rows(
        arms, n_days=warm_days,
        mu_map_bp={'base': 0.0, 'fam_eq': 200.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
        seed=88, start_date=date(2026, 5, 4), context='C_old', row_kind=ROW_LIVE,
    )

    stayed = 0
    for seed in range(100):
        warm_rows, _, _, known_dates = _make_exec_aware_h20_rows(
            arms, n_days=warm_days,
            mu_map_bp={'base': 0.0, 'fam_eq': -80.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
            seed=3000 + seed, start_date=date(2026, 5, 4), context='C_new', row_kind=ROW_CUTOVER_WARM_START,
        )
        assert max(known_dates) == '2026-06-03' == prior_cfg['evidence_through']
        _, ev = select_arm(
            pol, arms, old_ctx_rows + warm_rows,
            identity='I', context='C_new', signal_date='2026-06-04', envelope={'exposure_cap': 0.45},
        )
        st = ev['arm_statistics']['fam_eq']
        # Zero live/warm rows admitted into posterior (all <= evidence_through).
        assert st['live']['samples'] == 0
        assert ev['rows_counted'][ROW_LIVE] == 0
        assert ev['rows_counted'][ROW_CUTOVER_WARM_START] == 0
        assert ev['rows_counted']['excluded_by_prior_evidence_through'] == warm_days * len(arms)
        assert st['posterior']['mean'] == prior_cfg['arms'][d_fam]['mean']
        assert st['posterior']['lower_bound'] > 0.0
        # Guard evaluates all 30 warmup sessions in C_new!
        assert st['live_bleed_guard']['evaluated'] is True
        assert st['live_bleed_guard']['sessions'] == warm_days
        if ev['arm_id'] == 'fam_eq':
            stayed += 1
        elif st['live_bleed_guard']['blocked']:
            assert ev['prior']['live_bleed_blocked_arms']['fam_eq']['sessions'] == warm_days
    assert stayed / 100 <= 0.10, f'warmup-only context switch stay_rate={stayed}/100 > 0.10'

    # Reverse cross-context isolation: bleeding rows in C_old MUST NOT block C_new when C_new has 0 rows!
    bleeding_old_rows, _, _, _ = _make_exec_aware_h20_rows(
        arms, n_days=warm_days,
        mu_map_bp={'base': 0.0, 'fam_eq': -200.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
        seed=99, start_date=date(2026, 5, 4), context='C_old', row_kind=ROW_LIVE,
    )
    _, ev_iso = select_arm(
        pol, arms, bleeding_old_rows,
        identity='I', context='C_new', signal_date='2026-06-04', envelope={'exposure_cap': 0.45},
    )
    assert ev_iso['arm_id'] == 'fam_eq'
    assert ev_iso['arm_statistics']['fam_eq']['live_bleed_guard']['evaluated'] is False
    assert ev_iso['arm_statistics']['fam_eq']['live_bleed_guard']['sessions'] == 0


def test_spec16_f1_zero_double_counting_posterior_and_critical_unchanged():
    """SPEC §16 #2 & #5 (CR r8 F1): Prove posterior mean, posterior SE, critical value, and
    lower bound are bit-for-bit identical whether pre-evidence_through rows are present in the
    ledger or stripped — at Day 1, Day 10, AND Day 30 after append (zero double-counting)."""
    from datetime import date

    h = 20
    pre_days = 25
    d_fam = digest({'score_weighting': 'family_equal'})
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    base_prior = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'c' * 64,
        'evidence_through': '2026-04-26',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec16-zero-double-count',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_fam: {'mean': 6.0e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
            d_3p5: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
            d_8: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
        },
    })
    arms, _ = _make_exec_aware_h20_arms_and_policy(prior_cfg=base_prior)

    # 25 pre-append bleeding days (-90 bp/day) followed by 30 post-append bleeding days (-80 bp/day):
    # appended prior still has positive lower bound (> 0), so without the guard fam_eq would win!
    pre_rows, pre_by_arm, pre_mk, pre_known = _make_exec_aware_h20_rows(
        arms, n_days=pre_days,
        mu_map_bp={'base': 0.0, 'fam_eq': -90.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
        seed=4100, start_date=date(2026, 5, 4),
    )
    appended_prior = opb_prior.append_to_prior(
        base_prior,
        new_arm_series={
            d_fam: (pre_by_arm['fam_eq'], pre_mk, pre_known),
            d_3p5: (pre_by_arm['ra_3p5'], pre_mk, pre_known),
            d_8: (pre_by_arm['ra_8'], pre_mk, pre_known),
        },
        cutoff_date=pre_known[-1],
        arm_reference_exposure_cap=0.45,
        exit_window=h,
    )
    et = appended_prior['evidence_through']
    post_rows, _, _, post_known = _make_exec_aware_h20_rows(
        arms, n_days=30,
        mu_map_bp={'base': 0.0, 'fam_eq': -60.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
        seed=4200, start_date=date.fromisoformat(et),
    )
    assert min(post_known) > et
    _, pol_app = _make_exec_aware_h20_arms_and_policy(prior_cfg=appended_prior)

    for post_offset in (1, 10, 30):
        sig_date = post_known[post_offset - 1]
        post_slice = [r for r in post_rows if r['known_date'] <= sig_date]
        full_slice = pre_rows + post_slice

        _, ev_full = select_arm(
            pol_app, arms, full_slice,
            identity='I', context='C', signal_date=sig_date, envelope={'exposure_cap': 0.45},
        )
        _, ev_post_only = select_arm(
            pol_app, arms, post_slice,
            identity='I', context='C', signal_date=sig_date, envelope={'exposure_cap': 0.45},
        )
        # Posterior mean, SE, critical_value, lower_bound, and live stats MUST be bit-for-bit identical!
        for aid in ('fam_eq', 'ra_3p5', 'ra_8'):
            st_full = ev_full['arm_statistics'][aid]
            st_post = ev_post_only['arm_statistics'][aid]
            assert st_full['posterior'] == st_post['posterior']
            assert st_full['live'] == st_post['live']
            assert st_full['mean'] == st_post['mean']
            assert st_full['standard_error'] == st_post['standard_error']
            assert st_full['critical_value'] == st_post['critical_value']
            assert st_full['lower_bound'] == st_post['lower_bound']
        # Posterior lower bound is still positive (confirming the guard is doing real work!)
        assert ev_full['arm_statistics']['fam_eq']['posterior']['lower_bound'] > 0.0
        # Yet the live-bleed guard sees the full 60-day window (pre_days + post_offset) and blocks!
        g_full = ev_full['arm_statistics']['fam_eq']['live_bleed_guard']
        g_post = ev_post_only['arm_statistics']['fam_eq']['live_bleed_guard']
        assert g_full['sessions'] == pre_days + post_offset
        assert g_post['sessions'] == post_offset
        assert g_full['blocked'] is True
        assert ev_full['arm_id'] != 'fam_eq'
        if post_offset in (1, 10):
            assert g_post['evaluated'] is False
            assert ev_post_only['arm_id'] == 'fam_eq'
        else:
            # At post_offset=30, posterior uses ONLY the 30 post-append days (live_used=True),
            # while guard uses all 55 days (25 pre + 30 post), so guard.sessions=55 != live.samples=30!
            assert ev_full['arm_statistics']['fam_eq']['live']['samples'] == 30
            assert g_full['sessions'] == 55 and g_post['sessions'] == 30
            assert g_full['live_mean'] != g_post['live_mean']


def test_cr_r8_s1_live_bleed_guard_k_not_hardcoded_2p5():
    """CR r8 Suggestion 1: Test live_bleed_guard_k != 2.5 (both k=1.5 vs k=2.5 and k=4.0 vs k=2.5)
    on bleeding trajectories whose |live_mean| / live_se lies strictly between thresholds, so
    hardcoding k=2.5 in runtime turns RED on BOTH directions."""
    from datetime import date

    d_fam = digest({'score_weighting': 'family_equal'})
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    n_days = 30

    def _run_with_k(k_val: float, rows: list[dict]):
        prior_cfg = validate_prior({
            'schema': PRIOR_SCHEMA,
            'evidence_sha256': 'd' * 64,
            'evidence_through': '2026-04-26',
            'reward': REWARD_EXECUTION_AWARE,
            'arm_reference_exposure_cap': 0.45,
            'allocator_note': f's1-k-{k_val}',
            'equivalent_sessions': 250,
            'live_bleed_guard_k': k_val,
            'arms': {
                d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
                d_3p5: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
                d_8: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
            },
        })
        arms, pol = _make_exec_aware_h20_arms_and_policy(prior_cfg=prior_cfg)
        _, ev = select_arm(
            pol, arms, rows,
            identity='I', context='C', signal_date='2026-12-20', envelope={'exposure_cap': 0.45},
        )
        return ev, ev['arm_statistics']['fam_eq']

    arms, _ = _make_exec_aware_h20_arms_and_policy(prior_cfg={
        'schema': PRIOR_SCHEMA, 'evidence_sha256': 'd' * 64, 'evidence_through': '2026-04-26',
        'reward': REWARD_EXECUTION_AWARE, 'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'probe', 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'arms': {d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4}},
    })

    # Find deterministic trajectory A with 1.5 < -live_mean / live_se < 2.5
    # (k=1.5 MUST block; k=2.5 and k=4.0 MUST NOT block).
    rows_a = None
    for seed in range(50):
        cand_rows, _, _, _ = _make_exec_aware_h20_rows(
            arms, n_days=n_days,
            mu_map_bp={'base': 0.0, 'fam_eq': -32.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
            seed=5000 + seed, start_date=date(2026, 5, 4),
        )
        _, st_probe = _run_with_k(2.5, cand_rows)
        g = st_probe['live_bleed_guard']
        if g['evaluated'] and g['live_se'] and 1.7 < (-g['live_mean'] / g['live_se']) < 2.3:
            rows_a = cand_rows
            break
    assert rows_a is not None, 'failed to construct trajectory A in (1.7, 2.3)'

    ev_a_15, st_a_15 = _run_with_k(1.5, rows_a)
    ev_a_25, st_a_25 = _run_with_k(2.5, rows_a)
    ev_a_40, st_a_40 = _run_with_k(4.0, rows_a)
    assert st_a_15['live_bleed_guard']['k'] == 1.5
    assert st_a_15['live_bleed_guard']['blocked'] is True
    assert ev_a_15['arm_id'] != 'fam_eq'
    assert st_a_25['live_bleed_guard']['blocked'] is False
    assert ev_a_25['arm_id'] == 'fam_eq'
    assert st_a_40['live_bleed_guard']['k'] == 4.0
    assert st_a_40['live_bleed_guard']['blocked'] is False
    assert ev_a_40['arm_id'] == 'fam_eq'

    # Find deterministic trajectory B with 2.5 < -live_mean / live_se < 4.0
    # (k=1.5 and k=2.5 MUST block; k=4.0 MUST NOT block).
    rows_b = None
    for seed in range(50):
        cand_rows, _, _, _ = _make_exec_aware_h20_rows(
            arms, n_days=n_days,
            mu_map_bp={'base': 0.0, 'fam_eq': -52.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
            seed=6000 + seed, start_date=date(2026, 5, 4),
        )
        ev_probe, st_probe = _run_with_k(2.5, cand_rows)
        g = st_probe['live_bleed_guard']
        if (g['evaluated'] and g['live_se']
                and 2.8 < (-g['live_mean'] / g['live_se']) < 3.7
                and st_probe['posterior']['lower_bound'] is not None
                and st_probe['posterior']['lower_bound'] > 0.0
                and all(
                    (ev_probe['arm_statistics'][other]['posterior']['lower_bound'] or -1.0)
                    < st_probe['posterior']['lower_bound']
                    for other in ('ra_3p5', 'ra_8')
                )):
            rows_b = cand_rows
            break
    assert rows_b is not None, 'failed to construct trajectory B in (2.8, 3.7)'

    ev_b_15, st_b_15 = _run_with_k(1.5, rows_b)
    ev_b_25, st_b_25 = _run_with_k(2.5, rows_b)
    ev_b_40, st_b_40 = _run_with_k(4.0, rows_b)
    assert st_b_15['live_bleed_guard']['blocked'] is True
    assert ev_b_15['arm_id'] != 'fam_eq'
    assert st_b_25['live_bleed_guard']['blocked'] is True
    assert ev_b_25['arm_id'] != 'fam_eq'
    assert st_b_40['live_bleed_guard']['k'] == 4.0
    assert st_b_40['live_bleed_guard']['blocked'] is False
    assert ev_b_40['arm_id'] == 'fam_eq'
    # Guard's underlying live_mean, live_se, and sessions stay identical across k values; only k and upper_bound move.
    assert st_b_15['live_bleed_guard']['live_mean'] == st_b_40['live_bleed_guard']['live_mean']
    assert st_b_15['live_bleed_guard']['live_se'] == st_b_40['live_bleed_guard']['live_se']
    assert st_b_15['live_bleed_guard']['sessions'] == st_b_40['live_bleed_guard']['sessions'] == n_days


# ---------------------------------------------------------------------------
# SPEC §17 (12/25 SA Option B): Live-bleed guard uses prior residual_std * f; residual_std required > 0
# ---------------------------------------------------------------------------
def test_spec17_prior_residual_std_required_and_fail_closed():
    """SPEC §17 #5: `residual_std` is required (> 0, finite, non-bool) across validate_prior,
    _compute_guard_live_inputs, select_arm, opb_prior, and l4_release_packet._verify_prior_evidence_bytes."""
    import hashlib
    from services.l4_opb_selection import _compute_guard_live_inputs
    from services.l4_release_packet import _verify_prior_evidence_bytes

    d_fam = digest({'score_weighting': 'family_equal'})
    valid_prior = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'a' * 64,
        'evidence_through': '2026-04-26',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec17-rs-required',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 20e-4},
        },
    })
    assert valid_prior['arms'][d_fam]['residual_std'] == 20e-4

    # 1. validate_prior rejects missing or invalid residual_std (same strict fail-closed as live_bleed_guard_k)
    missing_rs = deepcopy(valid_prior)
    del missing_rs['arms'][d_fam]['residual_std']
    with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
        validate_prior(missing_rs)
    for bad_rs in (None, True, False, 0, 0.0, -0.001, float('nan'), float('inf'), float('-inf'), '0.002'):
        bad_p = deepcopy(valid_prior)
        bad_p['arms'][d_fam]['residual_std'] = bad_rs
        with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
            validate_prior(bad_p)

    # 2. _compute_guard_live_inputs fails closed even with 0 live sessions when prior_residual_std is missing/<=0!
    for bad_rs in (None, True, False, 0, 0.0, -1e-4, float('nan'), float('inf'), '0.002'):
        with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
            _compute_guard_live_inputs(
                [], [], window=60, half_life=20, lag=19, overlap_sessions=20, prior_residual_std=bad_rs,
            )

    # 3. Direct select_arm call bypassing validate_prior STILL fails closed if residual_std is missing or <= 0!
    arms, pol = _make_exec_aware_h20_arms_and_policy(prior_cfg=valid_prior)
    for mutated_entry in (
        {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000},
        {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 0.0},
        {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': -0.002},
    ):
        pol_bad = deepcopy(pol)
        pol_bad['opb']['prior']['arms'][d_fam] = mutated_entry
        with pytest.raises(ValueError, match='l4_distribution_opb_v3_prior_invalid'):
            select_arm(
                pol_bad, arms, [],
                identity='I', context='C', signal_date='2026-12-20', envelope={'exposure_cap': 0.45},
            )

    # 4. opb_prior.estimate_arm_prior rejects constant zero-residual series (cannot produce valid residual_std > 0)
    assert opb_prior.estimate_arm_prior([0.001] * 30, [0.001 * i for i in range(30)], lag=19, overlap_sessions=20) is None

    # 5. l4_release_packet._verify_prior_evidence_bytes rejects missing / <= 0 / mismatched residual_std
    def _ev_bytes(arms_obj):
        return json.dumps({
            'evidence_through': '2026-04-26',
            'reward': REWARD_EXECUTION_AWARE,
            'arm_reference_exposure_cap': 0.45,
            'equivalent_sessions': 250,
            'live_bleed_guard_k': 2.5,
            'se_method': 'overlap_floor',
            'arms': arms_obj,
        }, sort_keys=True, separators=(',', ':')).encode('utf-8')

    ev_missing = _ev_bytes({d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000}})
    p_missing = {**deepcopy(missing_rs), 'evidence_sha256': hashlib.sha256(ev_missing).hexdigest()}
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:arms'):
        _verify_prior_evidence_bytes(p_missing, ev_missing)

    ev_zero = _ev_bytes({d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': 0.0}})
    p_zero = deepcopy(valid_prior)
    p_zero['arms'][d_fam]['residual_std'] = 0.0
    p_zero['evidence_sha256'] = hashlib.sha256(ev_zero).hexdigest()
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:arms'):
        _verify_prior_evidence_bytes(p_zero, ev_zero)

    ev_ok = _ev_bytes(valid_prior['arms'])
    p_ok = {**deepcopy(valid_prior), 'evidence_sha256': hashlib.sha256(ev_ok).hexdigest()}
    assert _verify_prior_evidence_bytes(p_ok, ev_ok) == p_ok['evidence_sha256']


def test_spec17_late_onset_bleed_after_30_normal_days_kills_sample_se_regression():
    """SPEC §17: After 30 normal days followed by -80 bp/day bleed (H=20, k=2.5), switching the
    guard SE to `prior_residual_std * overlap_se_factor(shares, H)` blocks at median <= 20 days
    (vs ~36 days under old §15/§16 sample `live_se`), while leaving posterior merge, critical value,
    and `evidence_through` untouched."""
    from datetime import date
    from services.l4_opb_selection import _decay_shares, _live_residual_std, market_neutral_edge

    h = 20
    half_life = 20.0
    window = 60
    prior_rs = 20.0e-4
    d_fam = digest({'score_weighting': 'family_equal'})
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    prior_cfg = validate_prior({
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': 'f' * 64,
        'evidence_through': '2026-04-26',
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'allocator_note': 'spec17-late-onset',
        'equivalent_sessions': 250,
        'live_bleed_guard_k': 2.5,
        'arms': {
            d_fam: {'mean': 3.6e-4, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': prior_rs},
            d_3p5: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': prior_rs},
            d_8: {'mean': 0.0, 'standard_error': 1.0e-4, 'sessions': 2000, 'residual_std': prior_rs},
        },
    })
    arms, pol = _make_exec_aware_h20_arms_and_policy(prior_cfg=prior_cfg, simulations=2000)

    # 1. Direct formula lock on a late-onset step trajectory (30 normal + 15 bleeding days = 45d):
    # Guard SE MUST equal prior_rs * overlap_se_factor(shares, H), strictly smaller than the
    # regime-shift-inflated sample `overlap_floored_live_se`, AND posterior MUST still use sample live SE!
    rows_45, by_arm_45, mk_45, known_45 = _make_exec_aware_h20_rows(
        arms, n_days=45,
        mu_map_bp={'base': 0.0, 'fam_eq': 0.0, 'ra_3p5': 0.0, 'ra_8': 0.0},
        seed=17001, start_date=date(2026, 5, 4),
    )
    bleed_dates = set(known_45[30:])
    for r in rows_45:
        if r['arm_digest'] == d_fam and r['known_date'] in bleed_dates:
            r['delta'] -= 80.0e-4
    fam_y_45 = [y - (80.0e-4 if i >= 30 else 0.0) for i, y in enumerate(by_arm_45['fam_eq'])]

    _, ev_45 = select_arm(
        pol, arms, rows_45,
        identity='I', context='C', signal_date=known_45[-1], envelope={'exposure_cap': 0.45},
    )
    st_45 = ev_45['arm_statistics']['fam_eq']
    guard_45 = st_45['live_bleed_guard']
    shares_45 = _decay_shares(45, half_life)
    exp_stats_45 = market_neutral_edge(fam_y_45, mk_45, window=window, half_life=half_life, lag=h - 1)
    sample_rs_45 = _live_residual_std(np.asarray(fam_y_45, float), np.asarray(mk_45, float), shares_45)
    old_sample_se_45 = overlap_floored_live_se(exp_stats_45['standard_error'], sample_rs_45, shares_45, h)
    new_prior_se_45 = prior_rs * overlap_se_factor(shares_45, h)

    # Confirm regime-shift step inflated old sample SE above prior SE and guard uses exact prior SE!
    assert old_sample_se_45 > new_prior_se_45 * 1.4
    assert math.isclose(guard_45['live_se'], new_prior_se_45, rel_tol=1e-12, abs_tol=1e-15)
    assert not math.isclose(guard_45['live_se'], old_sample_se_45, rel_tol=0.1)
    assert guard_45['blocked'] is True
    assert ev_45['arm_id'] != 'fam_eq'
    # Posterior merge MUST STILL use the §14 sample `overlap_floored_live_se` (untouched by §17)!
    assert math.isclose(st_45['live']['effective_standard_error'], old_sample_se_45, rel_tol=1e-12, abs_tol=1e-15)
    p0 = 1.0 / (st_45['prior']['s0'] ** 2)
    p1 = 1.0 / (old_sample_se_45 ** 2)
    assert math.isclose(
        st_45['posterior']['mean'],
        (st_45['prior']['mean'] * p0 + exp_stats_45['mean'] * p1) / (p0 + p1),
        rel_tol=1e-12, abs_tol=1e-15,
    )

    # 2. Late-onset bleed sweep (100 paths, 30 normal days + 40 bleeding days at -80 bp/day):
    # Under §17 median days_to_block after bleed starts MUST be <= 20d (old sample SE is ~36d -> kills mutation!).
    from services.l4_opb_selection import _compute_guard_live_inputs, evaluate_live_bleed_guard

    n_paths = 100
    days_to_block_80 = []
    days_to_block_120 = []
    false_blocks_45d = 0
    for seed in range(n_paths):
        rng = np.random.default_rng(17100 + seed)
        noise = _gen_ma_overlap(rng, 75, h) * prior_rs
        mk = rng.standard_normal(75) * 0.01

        # Zero-edge 45d false-block check (days 1..45)
        fb = False
        for t in range(23, 46):
            gm, gs, gu, gsess = _compute_guard_live_inputs(
                noise[:t], mk[:t], window=window, half_life=half_life,
                lag=h - 1, overlap_sessions=h, prior_residual_std=prior_rs,
            )
            if evaluate_live_bleed_guard(gm, gs, live_used=gu, guard_k=2.5, sessions=gsess)['blocked']:
                fb = True
                break
        if fb:
            false_blocks_45d += 1

        for bleed_bp, bucket in ((-80.0, days_to_block_80), (-120.0, days_to_block_120)):
            y = noise.copy()
            y[30:] += bleed_bp * 1e-4
            hit = 999
            for d in range(1, 46):
                t = 30 + d
                gm, gs, gu, gsess = _compute_guard_live_inputs(
                    y[:t], mk[:t], window=window, half_life=half_life,
                    lag=h - 1, overlap_sessions=h, prior_residual_std=prior_rs,
                )
                if evaluate_live_bleed_guard(gm, gs, live_used=gu, guard_k=2.5, sessions=gsess)['blocked']:
                    hit = d
                    break
            bucket.append(hit)

    med_80 = float(np.median(days_to_block_80))
    med_120 = float(np.median(days_to_block_120))
    fb_rate = false_blocks_45d / n_paths
    assert med_80 <= 20.0, f'SPEC §17 late-onset -80bp median={med_80}d > 20d'
    assert med_120 <= 12.0, f'SPEC §17 late-onset -120bp median={med_120}d > 12d'
    assert fb_rate <= 0.05, f'SPEC §17 zero-edge 45d false-block rate={fb_rate:.3f} > 0.05'


# ---------------------------------------------------------------------------
# SPEC §20 + §20.1 #6: Account-daily max(HAC lag 10, 22d circular block bootstrap) SE,
# execution-version 40-block equal-weight SE without overlap floor, max(account, exec),
# overlapping-data blocking, determinism, and prepare-opb prereg consistency
# ---------------------------------------------------------------------------
def _make_iso_trading_dates(start_date: str, count: int) -> list[str]:
    from datetime import date, timedelta
    cur = date.fromisoformat(start_date)
    out: list[str] = []
    while len(out) < count:
        if cur.weekday() < 5:
            out.append(cur.isoformat())
        cur += timedelta(days=1)
    return out


def _make_disjoint_execution_blocks(
    *,
    rng: np.random.Generator,
    block_count: int = 40,
    block_lengths: list[int] | None = None,
    block_mean_shift: float = 0.0004,
    between_block_sd: float = 0.0012,
    within_block_sd: float = 0.0015,
    start_date: str = '2019-01-02',
) -> list[dict]:
    lengths = block_lengths if block_lengths is not None else [10] * block_count
    assert len(lengths) == block_count
    # Leave 3 trading-day gaps between blocks so every block is strictly disjoint.
    total_slots = sum(lengths) + 3 * block_count
    cal = _make_iso_trading_dates(start_date, total_slots)
    blocks: list[dict] = []
    cursor = 0
    for idx, length in enumerate(lengths):
        dates = cal[cursor:cursor + length]
        cursor += length + 3
        b_mean = float(block_mean_shift + rng.normal(0.0, between_block_sd))
        within = rng.normal(0.0, within_block_sd, length)
        within = within - float(np.mean(within))
        deltas = [float(b_mean + x) for x in within]
        market = [float(x) for x in rng.normal(0.0, 0.01, length)]
        blocks.append({
            'block_id': f'blk_{idx:02d}',
            'deltas': deltas,
            'market': market,
            'dates': dates,
        })
    return blocks


def test_spec20_account_daily_bootstrap_se_determinism_and_overlap_guard(tmp_path):
    """SPEC §20: opt-in `account_daily_bootstrap` = max(HAC lag 10, 22d circular block bootstrap)
    without 11-day overlap floor; default remains `overlap_floor`; overlapping data blocked; deterministic."""
    import hashlib
    from services.l4_opb_selection import _intercept_statistics, _live_residual_std, overlap_floored_live_se

    d_fam = digest({'score_weighting': 'family_equal'})
    d_ra = digest({'risk_aversion': 3.5})
    dates = _make_iso_trading_dates('2024-01-02', 260)
    rng = np.random.default_rng(20261226)
    market = [float(x) for x in rng.normal(0.0, 0.01, len(dates))]
    # Arm 1: pure IID daily noise -> overlap floor (H=11) inflates SE ~3.3x, while account_daily_bootstrap stays ~1x.
    deltas_iid = [float(0.0004 + x) for x in rng.normal(0.0, 0.0020, len(dates))]
    # Arm 2: 22-day piecewise-constant regime shocks + small daily noise -> block bootstrap SE > HAC(lag=10) SE!
    regime_shocks = np.repeat(rng.normal(0.0, 0.0035, 13), 20)[:len(dates)]
    deltas_block = [float(0.0004 + regime_shocks[i] + rng.normal(0.0, 0.0004)) for i in range(len(dates))]
    # Arm 3 (for HAC > bootstrap check): strong positive AR(1) at short lag 1..3 with small 22d block variance.
    # Alternating blocks of +c/-c every 22 days with short-lag persistence produces HAC(lag=10) > 22d bootstrap SE.
    short_cycle = np.array([0.0020 if ((i // 11) % 2 == 0) else -0.0020 for i in range(len(dates))], dtype=float)
    deltas_hac_dom = [float(0.0004 + short_cycle[i] + rng.normal(0.0, 0.0002)) for i in range(len(dates))]

    # 1. Exact formula check against independent reference implementation (H=11 -> lag=10, L=22, B=400, seed=870)
    shares = np.full(len(dates), 1.0 / len(dates), dtype=float)
    d_arr = np.asarray(deltas_iid, dtype=float)
    m_arr = np.asarray(market, dtype=float)
    ref_alpha, _, ref_hac = _intercept_statistics(d_arr, m_arr, shares, 10)
    ref_rs = _live_residual_std(d_arr, m_arr, shares)
    ref_overlap_se = overlap_floored_live_se(float(ref_hac), float(ref_rs), shares, 11)
    ref_iid_se = float(ref_rs) / math.sqrt(len(dates))

    # Independent circular block bootstrap reference
    ref_rng = np.random.default_rng(870)
    t_len = len(dates)
    n_blk = (t_len + 22 - 1) // 22
    ref_starts = ref_rng.integers(0, t_len, size=(400, n_blk))
    ref_alphas = []
    for b in range(400):
        idx = np.concatenate([(np.arange(22) + s) % t_len for s in ref_starts[b]])[:t_len]
        a_b, _, _ = _intercept_statistics(d_arr[idx], m_arr[idx], shares, 0)
        ref_alphas.append(float(a_b))
    ref_boot_se = float(np.std(ref_alphas, ddof=1))
    ref_account_se = max(float(ref_hac), ref_boot_se)

    # Default estimate_arm_prior remains overlap_floor!
    est_default = opb_prior.estimate_arm_prior(deltas_iid, market, lag=10, overlap_sessions=11)
    assert est_default is not None
    assert math.isclose(est_default['standard_error'], ref_overlap_se, rel_tol=1e-12, abs_tol=1e-15)
    assert est_default['standard_error'] > 2.5 * ref_iid_se

    # Opt-in account_daily_bootstrap matches independent reference to 1e-12 and has NO 11d overlap inflation!
    est_acc, brk_acc = opb_prior.estimate_arm_prior(
        deltas_iid, market, lag=10, overlap_sessions=11,
        se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
        dates=dates, calendar_dates=dates,
        bootstrap_block_length=22, bootstrap_replicates=400, bootstrap_seed=870,
        return_breakdown=True,
    )
    assert math.isclose(est_acc['mean'], float(ref_alpha), rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(brk_acc['bootstrap_se'], ref_boot_se, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(est_acc['standard_error'], ref_account_se, rel_tol=1e-12, abs_tol=1e-15)
    assert est_acc['standard_error'] < 0.5 * est_default['standard_error']

    # CR r11 Suggestion #1: circular_block_bootstrap_intercepts returns exact 1D alpha* array matching reference!
    alpha_arr = opb_prior.circular_block_bootstrap_intercepts(
        deltas_iid, market, dates, calendar_dates=dates,
        block_length=22, replicates=400, seed=870,
    )
    assert alpha_arr.shape == (400,)
    assert np.allclose(alpha_arr, np.asarray(ref_alphas, dtype=float), rtol=1e-12, atol=1e-15)
    assert math.isclose(float(np.std(alpha_arr, ddof=1)), brk_acc['bootstrap_se'], rel_tol=1e-15, abs_tol=0.0)

    # Verify BOTH branches of max(hac_se, boot_se) are genuinely exercised:
    est_blk, brk_blk = opb_prior.estimate_arm_prior(
        deltas_block, market, lag=10, overlap_sessions=11,
        se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
        dates=dates, calendar_dates=dates,
        bootstrap_block_length=22, bootstrap_replicates=400, bootstrap_seed=870,
        return_breakdown=True,
    )
    assert brk_blk['bootstrap_se'] > brk_blk['hac_se']
    assert brk_blk['selected_account_se_source'] == 'bootstrap'
    assert est_blk['standard_error'] == brk_blk['bootstrap_se']

    est_hac, brk_hac = opb_prior.estimate_arm_prior(
        deltas_hac_dom, market, lag=10, overlap_sessions=11,
        se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
        dates=dates, calendar_dates=dates,
        bootstrap_block_length=22, bootstrap_replicates=400, bootstrap_seed=870,
        return_breakdown=True,
    )
    assert brk_hac['hac_se'] > brk_hac['bootstrap_se']
    assert brk_hac['selected_account_se_source'] == 'hac'
    assert est_hac['standard_error'] == brk_hac['hac_se']

    # CR r11 F3: missing calendar_dates MUST fail closed (no silent union/concatenation fallback!)
    with pytest.raises(ValueError, match='opb_prior_calendar_dates_required'):
        opb_prior.circular_block_bootstrap_intercepts(
            deltas_iid, market, dates, calendar_dates=None,  # type: ignore[arg-type]
            block_length=22, replicates=100, seed=870,
        )
    with pytest.raises(ValueError, match='opb_prior_calendar_dates_required'):
        opb_prior.estimate_arm_prior(
            deltas_iid, market, lag=10, overlap_sessions=11,
            se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
            dates=dates, calendar_dates=None,
            bootstrap_block_length=22, bootstrap_replicates=100, bootstrap_seed=870,
        )
    with pytest.raises(ValueError, match='opb_prior_calendar_dates_required'):
        opb_prior.build_prior(
            arm_series={d_fam: (deltas_iid, market, dates)},
            reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
            allocator_note='no-cal', equivalent_sessions=250, live_bleed_guard_k=2.5,
            cutoff_date=dates[-1], exit_window=11,
            se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
            return_basis='account_daily', calendar_dates=None, bootstrap_replicates=100,
        )

    # CR r11 F3 + missing-day & shared-calendar mutation killers:
    # Excise a 30-day contiguous gap (simulating black-lamp E_base==0) PLUS periodic missing days,
    # then compare BOTH `circular_block_bootstrap_intercepts` AND `build_prior` against an independent
    # hand calculation on the full 260-day calendar (kills BOTH: treating missing days as 0 AND dropping shared calendar!).
    gap_excised = set(range(80, 110)) | {i for i in range(len(dates)) if i % 11 == 0}
    keep_idx = [i for i in range(len(dates)) if i not in gap_excised]
    gap_deltas = [deltas_iid[i] for i in keep_idx]
    gap_market = [market[i] for i in keep_idx]
    gap_dates = [dates[i] for i in keep_idx]

    # Independent hand calculation on the full 260-day calendar (missing days excluded, NOT set to 0!)
    ref_valid = np.zeros(t_len, dtype=bool)
    ref_d_cal = np.zeros(t_len, dtype=float)
    ref_m_cal = np.zeros(t_len, dtype=float)
    for idx_i in keep_idx:
        ref_valid[idx_i] = True
        ref_d_cal[idx_i] = deltas_iid[idx_i]
        ref_m_cal[idx_i] = market[idx_i]
    hand_rng = np.random.default_rng(870)
    hand_starts = hand_rng.integers(0, t_len, size=(300, n_blk))
    hand_alphas_gap = []
    hand_alphas_zero_bug = []
    for b in range(300):
        idx = np.concatenate([(np.arange(22) + s) % t_len for s in hand_starts[b]])[:t_len]
        mask_b = ref_valid[idx]
        d_sub = ref_d_cal[idx][mask_b]
        m_sub = ref_m_cal[idx][mask_b]
        w_sub = np.full(d_sub.size, 1.0 / d_sub.size, dtype=float)
        a_b, _, _ = _intercept_statistics(d_sub, m_sub, w_sub, 0)
        hand_alphas_gap.append(float(a_b))
        # Also compute the buggy "missing=0" value to guarantee our fixture separates them!
        a_zero, _, _ = _intercept_statistics(ref_d_cal[idx], ref_m_cal[idx], shares, 0)
        hand_alphas_zero_bug.append(float(a_zero))
    hand_se_gap = float(np.std(hand_alphas_gap, ddof=1))
    buggy_se_zero = float(np.std(hand_alphas_zero_bug, ddof=1))
    # Also compute the buggy "no full calendar / concatenated gap" SE to guarantee separation!
    n_gap = len(keep_idx)
    cat_rng = np.random.default_rng(870)
    cat_n_blk = (n_gap + 22 - 1) // 22
    cat_starts = cat_rng.integers(0, n_gap, size=(300, cat_n_blk))
    cat_d = np.asarray(gap_deltas, dtype=float)
    cat_m = np.asarray(gap_market, dtype=float)
    cat_w = np.full(n_gap, 1.0 / n_gap, dtype=float)
    cat_alphas = [
        float(_intercept_statistics(
            cat_d[np.concatenate([(np.arange(22) + s) % n_gap for s in cat_starts[b]])[:n_gap]],
            cat_m[np.concatenate([(np.arange(22) + s) % n_gap for s in cat_starts[b]])[:n_gap]],
            cat_w, 0,
        )[0])
        for b in range(300)
    ]
    buggy_se_concat = float(np.std(cat_alphas, ddof=1))
    assert abs(hand_se_gap - buggy_se_zero) > 1e-5
    assert abs(hand_se_gap - buggy_se_concat) > 1e-6

    got_alphas_gap = opb_prior.circular_block_bootstrap_intercepts(
        gap_deltas, gap_market, gap_dates,
        calendar_dates=dates, block_length=22, replicates=300, seed=870,
    )
    assert np.allclose(got_alphas_gap, np.asarray(hand_alphas_gap, dtype=float), rtol=1e-12, atol=1e-15)
    got_se_gap = opb_prior.circular_block_bootstrap_intercept_se(
        gap_deltas, gap_market, gap_dates,
        calendar_dates=dates, block_length=22, replicates=300, seed=870,
    )
    assert math.isclose(got_se_gap, hand_se_gap, rel_tol=1e-12, abs_tol=1e-15)

    # Also verify build_prior passes shared calendar_dates through (not arm-union!) and records calendar receipt!
    gap_prior, gap_ev_bytes = opb_prior.build_prior(
        arm_series={d_fam: (gap_deltas, gap_market, gap_dates)},
        reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
        allocator_note='f3-gap-cal', equivalent_sessions=250, live_bleed_guard_k=2.5,
        cutoff_date=dates[-1], exit_window=11, return_evidence=True,
        se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
        return_basis='account_daily', calendar_dates=dates,
        bootstrap_block_length=22, bootstrap_replicates=300, bootstrap_seed=870,
    )
    gap_ev = json.loads(gap_ev_bytes.decode('utf-8'))
    assert math.isclose(gap_ev['evidence']['arms'][d_fam]['bootstrap_se'], hand_se_gap, rel_tol=1e-12, abs_tol=1e-15)
    assert gap_ev['calendar'] == {
        'day_count': len(dates),
        'start_date': dates[0],
        'end_date': dates[-1],
        'sha256': opb_prior._sha256_canonical(dates),
    }
    assert gap_ev['evidence']['calendar'] == gap_ev['calendar']

    # CR r11 Suggestion #2: sparse concentrated arm error includes arm_id/digest!
    sparse_cal = _make_iso_trading_dates('2020-01-02', 600)
    with pytest.raises(ValueError, match=f'opb_prior_bootstrap_insufficient_valid_days:{d_fam}'):
        opb_prior.build_prior(
            arm_series={d_fam: (deltas_iid[:15], market[:15], sparse_cal[:15])},
            reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
            allocator_note='sparse-arm', equivalent_sessions=250, live_bleed_guard_k=2.5,
            cutoff_date=sparse_cal[-1], exit_window=11,
            se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
            return_basis='account_daily', calendar_dates=sparse_cal,
            bootstrap_block_length=22, bootstrap_replicates=300, bootstrap_seed=870,
        )

    # 2. CLI determinism (two runs produce bit-identical prior, evidence, sha256, and report)
    pol_path = tmp_path / 'policy.json'
    pol_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'min_exposure_ratio': 0.30,
        'arm_reference_exposure_cap': 0.45,
    }), encoding='utf-8')
    acc_in_path = tmp_path / 'account_input.json'
    acc_in_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'return_basis': 'account_daily',
        'exit_window': 11,
        'calendar_dates': dates,
        'arms': {
            d_fam: {'deltas': deltas_iid, 'market': market, 'dates': dates},
            d_ra: {'deltas': deltas_block, 'market': market, 'dates': dates},
        },
    }), encoding='utf-8')

    run1_prior = tmp_path / 'r1_prior.json'
    run1_ev = tmp_path / 'r1_ev.json'
    run1_rep = tmp_path / 'r1_rep.json'
    run2_prior = tmp_path / 'r2_prior.json'
    run2_ev = tmp_path / 'r2_ev.json'
    run2_rep = tmp_path / 'r2_rep.json'
    base_cmd = [
        'build', '--input', str(acc_in_path), '--policy', str(pol_path),
        '--allocator-note', 'spec20-det', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
        '--cutoff-date', dates[-1], '--se-method', 'account_daily_bootstrap',
        '--bootstrap-block-length', '22', '--bootstrap-replicates', '300', '--bootstrap-seed', '870',
    ]
    assert opb_prior.main([*base_cmd, '--out', str(run1_prior), '--evidence-out', str(run1_ev), '--report-out', str(run1_rep)]) == 0
    assert opb_prior.main([*base_cmd, '--out', str(run2_prior), '--evidence-out', str(run2_ev), '--report-out', str(run2_rep)]) == 0
    assert run1_prior.read_bytes() == run2_prior.read_bytes()
    assert run1_ev.read_bytes() == run2_ev.read_bytes()
    assert run1_rep.read_bytes() == run2_rep.read_bytes()
    p1 = json.loads(run1_prior.read_text(encoding='utf-8'))
    ev1 = json.loads(run1_ev.read_text(encoding='utf-8'))
    rep1 = json.loads(run1_rep.read_text(encoding='utf-8'))
    assert hashlib.sha256(run1_ev.read_bytes()).hexdigest() == p1['evidence_sha256']
    assert ev1['se_method'] == 'account_daily_bootstrap'
    assert ev1['evidence']['se_method'] == 'account_daily_bootstrap'
    assert rep1['se_method'] == 'account_daily_bootstrap'
    assert ev1['se_method_params']['overlap_floor'] is False
    assert ev1['se_method_params']['hac_lag'] == 10
    assert ev1['se_method_params']['bootstrap_block_length'] == 22
    assert ev1['se_method_params']['bootstrap_seed'] == 870
    assert ev1['calendar']['day_count'] == len(dates)
    assert ev1['calendar']['start_date'] == dates[0]
    assert ev1['calendar']['end_date'] == dates[-1]
    assert rep1['calendar'] == ev1['calendar']

    # 3. Overlapping data MUST be blocked fail-closed when using account_daily_bootstrap!
    # 3a. Raw replay ledger list
    ledger_list_path = tmp_path / 'ledger_list.json'
    ledger_list_path.write_text(json.dumps([{'context_identity': 'C', 'status': 'complete'}]), encoding='utf-8')
    with pytest.raises(ValueError, match='opb_prior_overlapping_data_forbidden_for_se_method'):
        opb_prior.main([
            'build', '--input', str(ledger_list_path), '--policy', str(pol_path),
            '--allocator-note', 'bad', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
            '--cutoff-date', dates[-1], '--exit-window', '11', '--se-method', 'account_daily_bootstrap',
        ])
    # 3b. Missing return_basis in {reward, arms}
    no_basis_path = tmp_path / 'no_basis.json'
    no_basis_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE, 'arm_reference_exposure_cap': 0.45, 'exit_window': 11,
        'arms': {d_fam: {'deltas': deltas_iid, 'market': market, 'dates': dates}},
    }), encoding='utf-8')
    with pytest.raises(ValueError, match='opb_prior_overlapping_data_forbidden_for_se_method'):
        opb_prior.main([
            'build', '--input', str(no_basis_path), '--policy', str(pol_path),
            '--allocator-note', 'bad', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
            '--cutoff-date', dates[-1], '--se-method', 'account_daily_bootstrap',
        ])
    # 3c. Explicit signal_day_overlapping return_basis
    ov_basis_path = tmp_path / 'ov_basis.json'
    ov_basis_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE, 'arm_reference_exposure_cap': 0.45, 'exit_window': 11,
        'return_basis': 'signal_day_overlapping',
        'arms': {d_fam: {'deltas': deltas_iid, 'market': market, 'dates': dates}},
    }), encoding='utf-8')
    with pytest.raises(ValueError, match='opb_prior_overlapping_data_forbidden_for_se_method'):
        opb_prior.main([
            'build', '--input', str(ov_basis_path), '--policy', str(pol_path),
            '--allocator-note', 'bad', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
            '--cutoff-date', dates[-1], '--se-method', 'account_daily_bootstrap',
        ])
    # 3d. overlapping=True even if return_basis says account_daily
    ov_flag_path = tmp_path / 'ov_flag.json'
    ov_flag_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE, 'arm_reference_exposure_cap': 0.45, 'exit_window': 11,
        'return_basis': 'account_daily', 'overlapping': True,
        'arms': {d_fam: {'deltas': deltas_iid, 'market': market, 'dates': dates}},
    }), encoding='utf-8')
    with pytest.raises(ValueError, match='opb_prior_overlapping_data_forbidden_for_se_method'):
        opb_prior.main([
            'build', '--input', str(ov_flag_path), '--policy', str(pol_path),
            '--allocator-note', 'bad', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
            '--cutoff-date', dates[-1], '--se-method', 'account_daily_bootstrap',
        ])
    # 3e. --append rejects ANY non-overlap SE method (live daily new-data floor is unchanged!)
    for bad_append_method in ('account_daily_bootstrap', 'execution_blocks', 'account_and_execution_blocks'):
        with pytest.raises(ValueError, match='opb_prior_append_requires_overlap_floor'):
            opb_prior.main([
                'build', '--input', str(acc_in_path), '--policy', str(pol_path),
                '--append', str(run1_prior), '--cutoff-date', '2026-12-31',
                '--se-method', bad_append_method,
            ])


def test_spec20_1_6_execution_blocks_se_and_max_with_account_se(tmp_path):
    """SPEC §20.1 #6 + CR r11 F1/F3: execution-version 40 equal-weight blocks `std(block_means, ddof=1) / sqrt(40)`
    without overlap floor, market-neutral intercept `mn_alpha` for execution `mean` (with raw mean in receipt),
    `max(account_se, exec_se)` with execution mean & residual_std, mandatory `calendar_dates` on combined mode,
    block-order invariance, unequal block lengths equal-weight verification, and fail-closed edge guards."""
    import hashlib
    from services.l4_opb_selection import _intercept_statistics, _live_residual_std, overlap_floored_live_se

    d_exec_dom = digest({'score_weighting': 'family_equal'})
    d_acc_dom = digest({'risk_aversion': 3.5})
    rng = np.random.default_rng(20261227)

    # Unequal block lengths (20 blocks of 10d + 20 blocks of 5d) with length-correlated means AND
    # non-zero market mean + non-zero beta (beta=0.14) so:
    #   (a) equal-block weight differs measurably from day-weighted pooling, AND
    #   (b) market-neutral intercept `mn_alpha` differs sharply from raw `mean(block_means)` (CR r11 F1)!
    lengths = [10] * 20 + [5] * 20
    exec_blocks_dom = _make_disjoint_execution_blocks(
        rng=rng, block_count=40, block_lengths=lengths,
        block_mean_shift=0.0005, between_block_sd=0.0040, within_block_sd=0.0010,
        start_date='2019-01-02',
    )
    for idx, blk in enumerate(exec_blocks_dom):
        # Give market a positive drift (+0.012/day) and add beta * market to deltas (beta = 0.14)!
        blk['market'] = [float(0.012 + m) for m in blk['market']]
        shift = 0.0020 if idx >= 20 else 0.0
        blk['deltas'] = [float(d + shift + 0.14 * m) for d, m in zip(blk['deltas'], blk['market'], strict=True)]

    # Arm 2 has very tight execution block variance so account_se > exec_se!
    exec_blocks_small = _make_disjoint_execution_blocks(
        rng=rng, block_count=40, block_lengths=[10] * 40,
        block_mean_shift=0.0006, between_block_sd=0.00015, within_block_sd=0.0010,
        start_date='2019-01-02',
    )
    for blk in exec_blocks_small:
        blk['market'] = [float(0.010 + m) for m in blk['market']]
        blk['deltas'] = [float(d + 0.12 * m) for d, m in zip(blk['deltas'], blk['market'], strict=True)]

    # 1. Exact formula verification for standalone execution_blocks (CR r11 F1: mean == mn_alpha, SE == std(block_means)/sqrt(40))
    block_means_dom = np.array([float(np.mean(b['deltas'])) for b in exec_blocks_dom], dtype=float)
    expected_raw_mean = float(np.mean(block_means_dom))
    expected_exec_se = float(np.std(block_means_dom, ddof=1) / math.sqrt(40.0))

    all_d_dom = np.concatenate([np.asarray(b['deltas'], dtype=float) for b in exec_blocks_dom])
    all_m_dom = np.concatenate([np.asarray(b['market'], dtype=float) for b in exec_blocks_dom])
    blk_shares_dom = np.concatenate([
        np.full(len(b['deltas']), 1.0 / (40.0 * len(b['deltas'])), dtype=float)
        for b in exec_blocks_dom
    ])
    day_shares_dom = np.full(all_d_dom.size, 1.0 / all_d_dom.size, dtype=float)
    expected_mn_alpha, _, _ = _intercept_statistics(all_d_dom, all_m_dom, blk_shares_dom, 0)
    expected_mn_alpha = float(expected_mn_alpha)
    day_weighted_alpha = float(_intercept_statistics(all_d_dom, all_m_dom, day_shares_dom, 0)[0])
    expected_exec_rs = _live_residual_std(all_d_dom, all_m_dom, blk_shares_dom)

    # Guarantee strong separation for BOTH equal-block vs day-weighted AND mn_alpha vs raw mean (F1)!
    assert abs(expected_mn_alpha - expected_raw_mean) > 1e-3
    assert abs(expected_mn_alpha - day_weighted_alpha) > 1e-4

    est_ex, brk_ex = opb_prior.estimate_execution_block_prior(exec_blocks_dom, return_breakdown=True)
    assert math.isclose(est_ex['mean'], expected_mn_alpha, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(brk_ex['execution_raw_mean'], expected_raw_mean, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(brk_ex['execution_mean'], expected_mn_alpha, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(est_ex['standard_error'], expected_exec_se, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(est_ex['residual_std'], expected_exec_rs, rel_tol=1e-12, abs_tol=1e-15)
    assert est_ex['sessions'] == sum(lengths)

    # Confirm NO 11-day overlap floor is applied on execution_blocks (on tight blocks, exec_se << overlap floor!)
    est_small = opb_prior.estimate_execution_block_prior(exec_blocks_small)
    assert est_small is not None
    all_d_sm = np.concatenate([np.asarray(b['deltas'], dtype=float) for b in exec_blocks_small])
    all_m_sm = np.concatenate([np.asarray(b['market'], dtype=float) for b in exec_blocks_small])
    unif_sm = np.full(all_d_sm.size, 1.0 / all_d_sm.size, dtype=float)
    old_overlap_floor_sm = overlap_floored_live_se(
        est_small['standard_error'], _live_residual_std(all_d_sm, all_m_sm, unif_sm), unif_sm, 11,
    )
    assert est_small['standard_error'] < 0.4 * old_overlap_floor_sm

    # 2. Combined `account_and_execution_blocks`: max(account_se, exec_se), exec market-neutral mean & residual_std!
    acc_dates = _make_iso_trading_dates('2023-01-03', 400)
    acc_mkt = [float(x) for x in rng.normal(0.0, 0.01, len(acc_dates))]
    # Arm 1 (d_exec_dom): small account volatility -> account_se < exec_se (execution wins!)
    acc_d_small = [float(0.0002 + x) for x in rng.normal(0.0, 0.0010, len(acc_dates))]
    # Arm 2 (d_acc_dom): large account volatility -> account_se > exec_se (account wins!)
    acc_d_large = [float(0.0002 + x) for x in rng.normal(0.0, 0.0080, len(acc_dates))]

    pol_path = tmp_path / 'policy.json'
    pol_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'min_exposure_ratio': 0.30,
        'arm_reference_exposure_cap': 0.45,
    }), encoding='utf-8')
    acc_path = tmp_path / 'account.json'
    acc_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'return_basis': 'account_daily',
        'exit_window': 11,
        'calendar_dates': acc_dates,
        'arms': {
            d_exec_dom: {'deltas': acc_d_small, 'market': acc_mkt, 'dates': acc_dates},
            d_acc_dom: {'deltas': acc_d_large, 'market': acc_mkt, 'dates': acc_dates},
        },
    }), encoding='utf-8')
    exec_path = tmp_path / 'exec_blocks.json'
    exec_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'return_basis': 'execution_blocks',
        'exit_window': 11,
        'arms': {
            d_exec_dom: {'blocks': exec_blocks_dom},
            d_acc_dom: {'blocks': exec_blocks_small},
        },
    }), encoding='utf-8')

    # CR r11 F3: account_and_execution_blocks without calendar_dates MUST fail closed!
    acc_no_cal_path = tmp_path / 'account_no_cal.json'
    acc_no_cal_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'return_basis': 'account_daily',
        'exit_window': 11,
        'arms': {
            d_exec_dom: {'deltas': acc_d_small, 'market': acc_mkt, 'dates': acc_dates},
            d_acc_dom: {'deltas': acc_d_large, 'market': acc_mkt, 'dates': acc_dates},
        },
    }), encoding='utf-8')
    with pytest.raises(ValueError, match='opb_prior_calendar_dates_required'):
        opb_prior.main([
            'build', '--input', str(acc_no_cal_path), '--execution-blocks', str(exec_path),
            '--policy', str(pol_path), '--allocator-note', 'no-cal-comb',
            '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
            '--cutoff-date', '2026-12-31', '--se-method', 'account_and_execution_blocks',
            '--bootstrap-replicates', '100', '--bootstrap-seed', '870',
        ])

    # Shuffled block order produces bit-identical output & evidence_sha256!
    exec_shuffled_path = tmp_path / 'exec_blocks_shuffled.json'
    shuf_dom = list(reversed(exec_blocks_dom))
    shuf_sm = list(reversed(exec_blocks_small))
    exec_shuffled_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'return_basis': 'execution_blocks',
        'exit_window': 11,
        'arms': {
            d_exec_dom: {'blocks': shuf_dom},
            d_acc_dom: {'blocks': shuf_sm},
        },
    }), encoding='utf-8')

    out_comb = tmp_path / 'comb_prior.json'
    ev_comb = tmp_path / 'comb_ev.json'
    rep_comb = tmp_path / 'comb_rep.json'
    out_shuf = tmp_path / 'shuf_prior.json'
    ev_shuf = tmp_path / 'shuf_ev.json'

    assert opb_prior.main([
        'build', '--input', str(acc_path), '--execution-blocks', str(exec_path),
        '--policy', str(pol_path), '--allocator-note', 'spec20-1-6',
        '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
        '--cutoff-date', '2026-12-31', '--se-method', 'account_and_execution_blocks',
        '--bootstrap-replicates', '300', '--bootstrap-seed', '870',
        '--out', str(out_comb), '--evidence-out', str(ev_comb), '--report-out', str(rep_comb),
    ]) == 0
    assert opb_prior.main([
        'build', '--input', str(acc_path), '--execution-blocks', str(exec_shuffled_path),
        '--policy', str(pol_path), '--allocator-note', 'spec20-1-6',
        '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
        '--cutoff-date', '2026-12-31', '--se-method', 'account_and_execution_blocks',
        '--bootstrap-replicates', '300', '--bootstrap-seed', '870',
        '--out', str(out_shuf), '--evidence-out', str(ev_shuf),
    ]) == 0

    assert out_comb.read_bytes() == out_shuf.read_bytes()
    assert ev_comb.read_bytes() == ev_shuf.read_bytes()

    prior_comb = json.loads(out_comb.read_text(encoding='utf-8'))
    ev_doc = json.loads(ev_comb.read_text(encoding='utf-8'))
    rep_doc = json.loads(rep_comb.read_text(encoding='utf-8'))
    assert hashlib.sha256(ev_comb.read_bytes()).hexdigest() == prior_comb['evidence_sha256']
    assert ev_doc['se_method'] == 'account_and_execution_blocks'
    assert rep_doc['se_method'] == 'account_and_execution_blocks'
    assert ev_doc['calendar']['day_count'] == len(acc_dates)
    assert rep_doc['calendar'] == ev_doc['calendar']

    # Arm 1: execution SE > account SE -> standard_error == exec_se, mean == mn_alpha (F1!), residual_std == exec_rs
    ev_a1 = ev_doc['evidence']['arms'][d_exec_dom]
    assert ev_a1['execution_se'] > ev_a1['account_se']
    assert ev_a1['selected_se_source'] == 'execution'
    assert math.isclose(prior_comb['arms'][d_exec_dom]['standard_error'], expected_exec_se, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(prior_comb['arms'][d_exec_dom]['mean'], expected_mn_alpha, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(ev_a1['execution_raw_mean'], expected_raw_mean, rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(prior_comb['arms'][d_exec_dom]['residual_std'], expected_exec_rs, rel_tol=1e-12, abs_tol=1e-15)

    # Arm 2: account SE > execution SE -> standard_error == account_se, mean == est_small['mean'] (mn_alpha), residual_std == exec_rs
    ev_a2 = ev_doc['evidence']['arms'][d_acc_dom]
    assert ev_a2['account_se'] > ev_a2['execution_se']
    assert ev_a2['selected_se_source'] == 'account'
    assert math.isclose(prior_comb['arms'][d_acc_dom]['standard_error'], ev_a2['account_se'], rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(prior_comb['arms'][d_acc_dom]['mean'], est_small['mean'], rel_tol=1e-12, abs_tol=1e-15)
    assert math.isclose(prior_comb['arms'][d_acc_dom]['residual_std'], est_small['residual_std'], rel_tol=1e-12, abs_tol=1e-15)

    # Standalone CLI with --se-method execution_blocks
    out_only_ex = tmp_path / 'only_exec.json'
    ev_only_ex = tmp_path / 'only_exec_ev.json'
    assert opb_prior.main([
        'build', '--input', str(exec_path), '--policy', str(pol_path),
        '--allocator-note', 'only-exec', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
        '--cutoff-date', '2026-12-31', '--se-method', 'execution_blocks',
        '--out', str(out_only_ex), '--evidence-out', str(ev_only_ex),
    ]) == 0
    only_ex_p = json.loads(out_only_ex.read_text(encoding='utf-8'))
    assert math.isclose(only_ex_p['arms'][d_exec_dom]['standard_error'], expected_exec_se, rel_tol=1e-12, abs_tol=1e-15)
    assert json.loads(ev_only_ex.read_text(encoding='utf-8'))['se_method'] == 'execution_blocks'

    # 3. Edge-case fail-closed guards
    # 3a. Non-40 blocks (39 and 41)
    with pytest.raises(ValueError, match='opb_prior_execution_block_count_mismatch'):
        opb_prior.estimate_execution_block_prior(exec_blocks_dom[:39])
    extra_blk = deepcopy(exec_blocks_dom[-1])
    extra_blk['block_id'] = 'blk_40'
    extra_blk['dates'] = _make_iso_trading_dates('2026-01-05', len(extra_blk['deltas']))
    with pytest.raises(ValueError, match='opb_prior_execution_block_count_mismatch'):
        opb_prior.estimate_execution_block_prior([*exec_blocks_dom, extra_blk])
    # 3b. execution_block_count < 2
    with pytest.raises(ValueError, match='opb_prior_execution_block_count_invalid'):
        opb_prior.estimate_execution_block_prior(exec_blocks_dom[:1], expected_block_count=1)
    # 3c. Empty block
    empty_blocks = deepcopy(exec_blocks_dom)
    empty_blocks[5]['deltas'] = []
    empty_blocks[5]['market'] = []
    empty_blocks[5]['dates'] = []
    with pytest.raises(ValueError, match='opb_prior_execution_block_empty'):
        opb_prior.estimate_execution_block_prior(empty_blocks)
    # 3d. NaN / Inf / bool in block deltas or market
    nan_blocks = deepcopy(exec_blocks_dom)
    nan_blocks[0]['deltas'][0] = float('nan')
    with pytest.raises(ValueError, match='opb_prior_series_nonfinite'):
        opb_prior.estimate_execution_block_prior(nan_blocks)
    bool_blocks = deepcopy(exec_blocks_dom)
    bool_blocks[0]['market'][0] = True
    with pytest.raises(ValueError, match='opb_prior_series_nonfinite'):
        opb_prior.estimate_execution_block_prior(bool_blocks)
    # 3e. Duplicate block_id
    dup_id_blocks = deepcopy(exec_blocks_dom)
    dup_id_blocks[1]['block_id'] = dup_id_blocks[0]['block_id']
    with pytest.raises(ValueError, match='opb_prior_execution_block_duplicate_id'):
        opb_prior.estimate_execution_block_prior(dup_id_blocks)
    # 3f. Overlapping blocks
    ov_blocks = deepcopy(exec_blocks_dom)
    ov_blocks[1]['dates'][0] = ov_blocks[0]['dates'][-1]
    with pytest.raises(ValueError, match='opb_prior_execution_blocks_overlap'):
        opb_prior.estimate_execution_block_prior(ov_blocks)
    # 3g. Date after cutoff_date
    with pytest.raises(ValueError, match='opb_prior_date_after_cutoff'):
        opb_prior.estimate_execution_block_prior(exec_blocks_dom, cutoff_date='2019-01-05')
    # 3h. Constant block means (zero across-block SE with non-zero within-block variance) -> returns None / opb_prior_build_arm_zero_se
    const_mean_blocks = deepcopy(exec_blocks_small)
    for blk in const_mean_blocks:
        blk['deltas'] = [0.002 if (i % 2 == 0) else 0.0 for i in range(len(blk['deltas']))]
    assert opb_prior.estimate_execution_block_prior(const_mean_blocks) is None
    with pytest.raises(ValueError, match='opb_prior_build_arm_zero_se'):
        opb_prior.build_prior(
            reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
            allocator_note='const-se', equivalent_sessions=250, live_bleed_guard_k=2.5,
            cutoff_date='2026-12-31', exit_window=11,
            se_method=opb_prior.SE_METHOD_EXECUTION_BLOCKS,
            execution_blocks={d_exec_dom: const_mean_blocks},
        )
    # 3i. All-zero deltas -> opb_prior_build_arm_identical_to_base_zero_diff
    zero_blocks = deepcopy(exec_blocks_small)
    for blk in zero_blocks:
        blk['deltas'] = [0.0] * len(blk['deltas'])
    with pytest.raises(ValueError, match='opb_prior_build_arm_identical_to_base_zero_diff'):
        opb_prior.build_prior(
            reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
            allocator_note='zero-diff', equivalent_sessions=250, live_bleed_guard_k=2.5,
            cutoff_date='2026-12-31', exit_window=11,
            se_method=opb_prior.SE_METHOD_EXECUTION_BLOCKS,
            execution_blocks={d_exec_dom: zero_blocks},
        )
    # 3j. Arm-set mismatch between account input and execution blocks
    with pytest.raises(ValueError, match='opb_prior_execution_blocks_arm_set_mismatch'):
        opb_prior.build_prior(
            arm_series={d_exec_dom: (acc_d_small, acc_mkt, acc_dates)},
            reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
            allocator_note='mismatch', equivalent_sessions=250, live_bleed_guard_k=2.5,
            cutoff_date='2026-12-31', exit_window=11,
            se_method=opb_prior.SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS,
            return_basis='account_daily',
            calendar_dates=acc_dates,
            bootstrap_replicates=100,
            execution_blocks={d_exec_dom: exec_blocks_dom, d_acc_dom: exec_blocks_small},
        )
    # 3k. Missing --execution-blocks for account_and_execution_blocks & stray --execution-blocks for overlap_floor
    with pytest.raises(ValueError, match='opb_prior_execution_blocks_required'):
        opb_prior.main([
            'build', '--input', str(acc_path), '--policy', str(pol_path),
            '--allocator-note', 'missing-eb', '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
            '--cutoff-date', '2026-12-31', '--se-method', 'account_and_execution_blocks',
        ])
    with pytest.raises(ValueError, match='opb_prior_execution_blocks_requires_execution_se_method'):
        opb_prior.main([
            'build', '--input', str(acc_path), '--execution-blocks', str(exec_path),
            '--policy', str(pol_path), '--allocator-note', 'stray-eb',
            '--equivalent-sessions', '250', '--live-bleed-guard-k', '2.5',
            '--cutoff-date', '2026-12-31', '--se-method', 'overlap_floor',
        ])


def test_spec20_prepare_opb_prereg_se_method_consistency_and_live_floor_unchanged(monkeypatch, tmp_path, capsys):
    """SPEC §20 + §20.1 #6 + CR r11 F2: `prepare-opb` pins the exact frozen prereg SHA-256,
    closes all 5 prereg bypass vulnerabilities (append base_se_method/params carry-forward,
    modified prereg file SHA mismatch, removed generic `prior_se`/`prior_se_method` paths,
    non-overlap requiring `--prereg` even when `--expected-prior-se-method` is passed, and
    `live_bleed_guard_k` / `equivalent_sessions` checks), preserves legacy `overlap_floor`
    without `--prereg`, and leaves live daily new-data overlap floor untouched."""
    import hashlib
    import types
    import activate_l4_policy
    from services import l4_release_packet
    from services.l4_opb_selection import _decay_shares, merge_prior_and_live, overlap_floored_live_se
    from services.l4_release_packet import (
        FROZEN_OPB_PREREG_870_SHA256,
        _verify_prior_evidence_bytes,
        expected_prior_se_spec_from_prereg,
    )

    # Pin check: verify production constant equals exact frozen SHA-256 of opb_ten_year_870.json
    assert FROZEN_OPB_PREREG_870_SHA256 == '2520e8fde04f9b588f867559c10b6ad11e2ea10bafba2dc1a6ab4535640bafd9'

    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})

    live_base = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=None,
        arm_reference_exposure_cap=0.45, reward=REWARD_EXECUTION_AWARE,
    )
    live_l4 = {k: v for k, v in live_base.items() if k != 'runtime'}
    live_l4['opb']['hac_lag_sessions'] = 10
    live_l4['opb']['market_proxy'] = '0050'
    live_l4['opb']['migration'] = {'source_policy_identity': 'a' * 64}
    live_l4['opb']['approved_policy_identity'] = l4_distribution_runtime.distribution_policy_identity(live_l4, l3_identity)
    live_trading = {'l4Distribution': live_l4}
    live_risk = {'position': {'maxPerSector': 2}}
    opb_base = {k: v for k, v in live_l4['opb'].items() if k not in ('approved_policy_identity', 'migration')}

    # Prereg fixture matching frozen `opb-ten-year-prereg-870-v4` schema
    prereg_v4 = {
        'schema': 'opb-ten-year-prereg-870-v4',
        'fixed': {'hac_lag': 10, 'holding_window_H': 11, 'live_bleed_guard_k': 2.5},
        'prior_in_simulation': {
            'standard_error': '先驗用 max(HAC lag 10, 區塊重抽 SE)，不用 11 天重疊下限。',
        },
        'reward': {
            'bridge_to_live': '執行版標準誤＝40 個區塊各自平均值的標準差／√40（各區塊等權），不用重疊下限。',
        },
        'tests': {
            'switching': {'strength_grid': [60, 120, 250, 500]},
        },
    }
    prereg_bytes = json.dumps(prereg_v4, ensure_ascii=False, sort_keys=True).encode('utf-8')
    prereg_path = tmp_path / 'opb_ten_year_870.json'
    prereg_path.write_bytes(prereg_bytes)
    fixture_prereg_sha = hashlib.sha256(prereg_bytes).hexdigest()

    # Build a real prereg-compliant `account_and_execution_blocks` prior (H=11 -> lag=10, L=22, B=5000, seed=870, K=40)
    rng = np.random.default_rng(20261228)
    acc_dates = _make_iso_trading_dates('2025-01-02', 80)
    acc_mkt = [float(x) for x in rng.normal(0.0, 0.01, len(acc_dates))]
    acc_d = [float(0.0005 + x) for x in rng.normal(0.0, 0.0015, len(acc_dates))]
    exec_blks = _make_disjoint_execution_blocks(
        rng=rng, block_count=40, block_lengths=[5] * 40,
        block_mean_shift=0.0005, between_block_sd=0.0015, within_block_sd=0.0010,
        start_date='2019-01-02',
    )
    prior_ok, ev_ok_bytes = opb_prior.build_prior(
        arm_series={d_3p5: (acc_d, acc_mkt, acc_dates)},
        reward=REWARD_EXECUTION_AWARE,
        arm_reference_exposure_cap=0.45,
        allocator_note='prereg-v4-compliant',
        equivalent_sessions=250,
        live_bleed_guard_k=2.5,
        cutoff_date='2026-04-26',
        exit_window=11,
        return_evidence=True,
        se_method=opb_prior.SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS,
        return_basis='account_daily',
        calendar_dates=acc_dates,
        bootstrap_block_length=22,
        bootstrap_replicates=5000,
        bootstrap_seed=870,
        execution_blocks={d_3p5: exec_blks},
        execution_block_count=40,
    )
    ev_ok_path = tmp_path / 'ev_ok.json'
    ev_ok_path.write_bytes(ev_ok_bytes)
    opb_ok_path = tmp_path / 'opb_ok.json'
    opb_ok_path.write_text(json.dumps({**opb_base, 'prior': prior_ok}), encoding='utf-8')
    receipt_file = tmp_path / 'eng_receipt.json'
    receipt_file.write_text(json.dumps({'ok': True}), encoding='utf-8')

    kv_store = {'trading:config': deepcopy(live_trading), 'trading:risk_config': deepcopy(live_risk)}
    fake_rc = types.SimpleNamespace(
        load_environment=lambda: {'source_sha': 'abc1234'},
        kv_get=lambda key: {'http_status': 200, 'body': deepcopy(kv_store[key])},
        request=lambda *a, **kw: {'http_status': 200, 'body': {}},
        gc=lambda *a, **kw: '[]',
    )
    monkeypatch.setitem(sys.modules, 'runtime_context', fake_rc)
    monkeypatch.setenv('STOCKVISION_WORKER_URL', 'http://localhost:8787')
    monkeypatch.setenv('STOCKVISION_AUTH_TOKEN', 'local-test')
    monkeypatch.setattr('services.worker_config_client.load_active_trading_config', lambda: deepcopy(live_trading))

    def _run_prepare(out_dir, opb_path, extra_args=()):
        argv = [
            'prepare-opb', '--workspace-root', str(ROOT), '--out', str(out_dir), '--opb-file', str(opb_path),
            '--engineering-receipt', str(receipt_file), '--source-reference', 'test-spec20',
            *extra_args,
        ]
        monkeypatch.setattr(sys, 'argv', ['activate_l4_policy.py', *argv])
        activate_l4_policy.main()

    # --- CR r11 F2 Bypass #2 & #3 (tested BEFORE patching FROZEN_OPB_PREREG_870_SHA256!) ---
    # Bypass #2: modified/non-frozen prereg file (even with schema=opb-ten-year-prereg-870-v4) MUST fail SHA check!
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_sha256_mismatch'):
        _run_prepare(tmp_path / 'out_unfrozen_prereg', opb_ok_path, ['--prior-evidence', str(ev_ok_path), '--prereg', str(prereg_path)])

    # Bypass #3: generic fallback JSON `{"prior_se_method": ...}` / `{"prior_se": ...}` MUST be rejected!
    generic_prereg_path = tmp_path / 'generic_prereg.json'
    generic_prereg_path.write_text(json.dumps({'prior_se_method': 'account_and_execution_blocks'}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_sha256_mismatch'):
        _run_prepare(tmp_path / 'out_generic_prereg', opb_ok_path, ['--prior-evidence', str(ev_ok_path), '--prereg', str(generic_prereg_path)])
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_invalid'):
        expected_prior_se_spec_from_prereg({'prior_se_method': 'account_daily_bootstrap'})
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_invalid'):
        expected_prior_se_spec_from_prereg({'prior_se': {'method': 'account_daily_bootstrap'}})

    # --- CR r11 F2 Bypass #4: non-overlap_floor WITHOUT --prereg MUST fail even WITH --expected-prior-se-method! ---
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_required'):
        _run_prepare(tmp_path / 'out_no_prereg', opb_ok_path, ['--prior-evidence', str(ev_ok_path)])
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_required'):
        _run_prepare(
            tmp_path / 'out_expected_only', opb_ok_path,
            ['--prior-evidence', str(ev_ok_path), '--expected-prior-se-method', 'account_and_execution_blocks'],
        )

    # Pin fixture SHA for CI-portable positive + negative checks (real SHA was already verified above!)
    monkeypatch.setattr(l4_release_packet, 'FROZEN_OPB_PREREG_870_SHA256', fixture_prereg_sha)

    # 1-byte tampered prereg file STILL fails SHA check even after fixture pinning!
    tampered_prereg_path = tmp_path / 'tampered_prereg.json'
    tampered_prereg_path.write_bytes(prereg_bytes + b' ')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_sha256_mismatch'):
        _run_prepare(tmp_path / 'out_tampered_prereg', opb_ok_path, ['--prior-evidence', str(ev_ok_path), '--prereg', str(tampered_prereg_path)])

    # 1. Compliant prior + --prereg succeeds and records prior_se_method + prior_prereg_sha256 in packet & CLI receipt!
    out_ok = tmp_path / 'out_ok'
    capsys.readouterr()
    _run_prepare(out_ok, opb_ok_path, ['--prior-evidence', str(ev_ok_path), '--prereg', str(prereg_path)])
    cli_receipt = json.loads(capsys.readouterr().out)
    assert cli_receipt['prior_se_method'] == 'account_and_execution_blocks'
    assert cli_receipt['prior_prereg_sha256'] == fixture_prereg_sha
    chain_ok = json.loads((out_ok / 'policy-chain.json').read_text(encoding='utf-8'))
    assert chain_ok[0]['prior_se_method'] == 'account_and_execution_blocks'
    assert chain_ok[0]['prior_prereg_sha256'] == fixture_prereg_sha

    # Legacy behavior preserved (row 6 of Claude table): overlap_floor build WITHOUT --prereg still succeeds!
    prior_ov, ev_ov_bytes = opb_prior.build_prior(
        arm_series={d_3p5: (acc_d, acc_mkt, acc_dates)},
        reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
        allocator_note='ov', equivalent_sessions=250, live_bleed_guard_k=2.5,
        cutoff_date='2026-04-26', exit_window=11, return_evidence=True,
        se_method=opb_prior.SE_METHOD_OVERLAP_FLOOR,
    )
    ev_ov_path = tmp_path / 'ev_ov.json'
    ev_ov_path.write_bytes(ev_ov_bytes)
    opb_ov_path = tmp_path / 'opb_ov.json'
    opb_ov_path.write_text(json.dumps({**opb_base, 'prior': prior_ov}), encoding='utf-8')
    out_ov_legacy = tmp_path / 'out_ov_legacy'
    capsys.readouterr()
    _run_prepare(out_ov_legacy, opb_ov_path, ['--prior-evidence', str(ev_ov_path)])
    assert json.loads(capsys.readouterr().out)['prior_se_method'] == 'overlap_floor'

    # 2. Wrong SE method (overlap_floor or account_daily_bootstrap without execution blocks) fails against prereg v4!
    with pytest.raises(ValueError, match=r'^l4_policy_opb_prior_se_method_prereg_mismatch$'):
        _run_prepare(tmp_path / 'out_ov_vs_prereg', opb_ov_path, ['--prior-evidence', str(ev_ov_path), '--prereg', str(prereg_path)])

    prior_acc_only, ev_acc_only_bytes = opb_prior.build_prior(
        arm_series={d_3p5: (acc_d, acc_mkt, acc_dates)},
        reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
        allocator_note='acc-only', equivalent_sessions=250, live_bleed_guard_k=2.5,
        cutoff_date='2026-04-26', exit_window=11, return_evidence=True,
        se_method=opb_prior.SE_METHOD_ACCOUNT_DAILY_BOOTSTRAP,
        return_basis='account_daily', calendar_dates=acc_dates, bootstrap_replicates=200,
    )
    ev_acc_path = tmp_path / 'ev_acc.json'
    ev_acc_path.write_bytes(ev_acc_only_bytes)
    opb_acc_path = tmp_path / 'opb_acc.json'
    opb_acc_path.write_text(json.dumps({**opb_base, 'prior': prior_acc_only}), encoding='utf-8')
    with pytest.raises(ValueError, match=r'^l4_policy_opb_prior_se_method_prereg_mismatch$'):
        _run_prepare(tmp_path / 'out_acc_vs_prereg', opb_acc_path, ['--prior-evidence', str(ev_acc_path), '--prereg', str(prereg_path)])

    # 3. Wrong prereg parameter (bootstrap_seed=871 instead of 870) fails against prereg v4!
    prior_bad_seed, ev_bad_seed_bytes = opb_prior.build_prior(
        arm_series={d_3p5: (acc_d, acc_mkt, acc_dates)},
        reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
        allocator_note='bad-seed', equivalent_sessions=250, live_bleed_guard_k=2.5,
        cutoff_date='2026-04-26', exit_window=11, return_evidence=True,
        se_method=opb_prior.SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS,
        return_basis='account_daily', calendar_dates=acc_dates,
        bootstrap_block_length=22, bootstrap_replicates=5000,
        bootstrap_seed=871, execution_blocks={d_3p5: exec_blks}, execution_block_count=40,
    )
    with pytest.raises(ValueError, match='l4_policy_opb_prior_se_method_prereg_mismatch:bootstrap_seed'):
        _verify_prior_evidence_bytes(prior_bad_seed, ev_bad_seed_bytes, prereg_bytes=prereg_bytes)

    # --- CR r11 F2 Bypass #5: wrong live_bleed_guard_k (9.0 != 2.5) and wrong equivalent_sessions (9999 not in [60,120,250,500]) ---
    prior_bad_k, ev_bad_k_bytes = opb_prior.build_prior(
        arm_series={d_3p5: (acc_d, acc_mkt, acc_dates)},
        reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
        allocator_note='bad-k', equivalent_sessions=250, live_bleed_guard_k=9.0,
        cutoff_date='2026-04-26', exit_window=11, return_evidence=True,
        se_method=opb_prior.SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS,
        return_basis='account_daily', calendar_dates=acc_dates,
        bootstrap_block_length=22, bootstrap_replicates=5000,
        bootstrap_seed=870, execution_blocks={d_3p5: exec_blks}, execution_block_count=40,
    )
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_live_bleed_guard_k_mismatch'):
        _verify_prior_evidence_bytes(prior_bad_k, ev_bad_k_bytes, prereg_bytes=prereg_bytes)

    prior_bad_eq, ev_bad_eq_bytes = opb_prior.build_prior(
        arm_series={d_3p5: (acc_d, acc_mkt, acc_dates)},
        reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
        allocator_note='bad-eq', equivalent_sessions=9999, live_bleed_guard_k=2.5,
        cutoff_date='2026-04-26', exit_window=11, return_evidence=True,
        se_method=opb_prior.SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS,
        return_basis='account_daily', calendar_dates=acc_dates,
        bootstrap_block_length=22, bootstrap_replicates=5000,
        bootstrap_seed=870, execution_blocks={d_3p5: exec_blks}, execution_block_count=40,
    )
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_equivalent_sessions_invalid'):
        _verify_prior_evidence_bytes(prior_bad_eq, ev_bad_eq_bytes, prereg_bytes=prereg_bytes)

    # 4. Evidence missing se_method or mismatched nested se_method MUST fail closed!
    no_se_ev = json.dumps({
        'evidence_through': prior_ov['evidence_through'], 'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45, 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'arms': prior_ov['arms'],
    }, sort_keys=True, separators=(',', ':')).encode('utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_se_method_invalid'):
        _verify_prior_evidence_bytes({**prior_ov, 'evidence_sha256': hashlib.sha256(no_se_ev).hexdigest()}, no_se_ev)

    mismatch_nested_ev = json.dumps({
        'evidence': {'mode': 'build', 'se_method': 'overlap_floor'},
        'evidence_through': prior_ov['evidence_through'], 'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45, 'equivalent_sessions': 250, 'live_bleed_guard_k': 2.5,
        'se_method': 'account_daily_bootstrap',
        'arms': prior_ov['arms'],
    }, sort_keys=True, separators=(',', ':')).encode('utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_evidence_content_mismatch:se_method'):
        _verify_prior_evidence_bytes(
            {**prior_ov, 'evidence_sha256': hashlib.sha256(mismatch_nested_ev).hexdigest()},
            mismatch_nested_ev,
            prereg_bytes=prereg_bytes,
        )

    # --- CR r11 F2 Bypass #1: --append carries original build se_method & params across repeated appends! ---
    app1_dates = _make_iso_trading_dates('2026-05-04', 25)
    app1_mkt = [float(x) for x in rng.normal(0.0, 0.01, 25)]
    app1_d = [float(0.0004 + x) for x in rng.normal(0.0, 0.0015, 25)]
    app2_dates = _make_iso_trading_dates('2026-07-01', 25)
    app2_mkt = [float(x) for x in rng.normal(0.0, 0.01, 25)]
    app2_d = [float(0.0004 + x) for x in rng.normal(0.0, 0.0015, 25)]

    # Bypass #1a: Build with WRONG params (bootstrap_replicates=2), then --append WITH --append-evidence,
    # then pass real prereg -> MUST BE REJECTED (cannot wash bad build params via --append)!
    prior_bad_reps, ev_bad_reps_bytes = opb_prior.build_prior(
        arm_series={d_3p5: (acc_d, acc_mkt, acc_dates)},
        reward=REWARD_EXECUTION_AWARE, arm_reference_exposure_cap=0.45,
        allocator_note='bad-reps-2', equivalent_sessions=250, live_bleed_guard_k=2.5,
        cutoff_date='2026-04-26', exit_window=11, return_evidence=True,
        se_method=opb_prior.SE_METHOD_ACCOUNT_AND_EXECUTION_BLOCKS,
        return_basis='account_daily', calendar_dates=acc_dates,
        bootstrap_block_length=22, bootstrap_replicates=2,
        bootstrap_seed=870, execution_blocks={d_3p5: exec_blks}, execution_block_count=40,
    )
    washed_prior, washed_ev_bytes = opb_prior.append_to_prior(
        prior_bad_reps, new_arm_series={d_3p5: (app1_d, app1_mkt, app1_dates)},
        cutoff_date='2026-06-30', arm_reference_exposure_cap=0.45, exit_window=11,
        return_evidence=True, existing_evidence_bytes=ev_bad_reps_bytes,
    )
    with pytest.raises(ValueError, match='l4_policy_opb_prior_se_method_prereg_mismatch:base_bootstrap_replicates'):
        _verify_prior_evidence_bytes(washed_prior, washed_ev_bytes, prereg_bytes=prereg_bytes)

    # Bypass #1b (CR r12 F2-殘): Old/forged append receipt WITHOUT base_se_method MUST ALWAYS BE REJECTED —
    # with --prereg, WITHOUT --prereg, AND with --expected-prior-se-method overlap_floor (without --prereg)!
    app_no_base_prior, app_no_base_ev = opb_prior.append_to_prior(
        prior_bad_reps, new_arm_series={d_3p5: (app1_d, app1_mkt, app1_dates)},
        cutoff_date='2026-06-30', arm_reference_exposure_cap=0.45, exit_window=11,
        return_evidence=True,
    )
    with pytest.raises(ValueError, match='l4_policy_opb_prior_append_base_se_method_required'):
        _verify_prior_evidence_bytes(app_no_base_prior, app_no_base_ev, prereg_bytes=prereg_bytes)
    with pytest.raises(ValueError, match='l4_policy_opb_prior_append_base_se_method_required'):
        _verify_prior_evidence_bytes(app_no_base_prior, app_no_base_ev)
    with pytest.raises(ValueError, match='l4_policy_opb_prior_append_base_se_method_required'):
        _verify_prior_evidence_bytes(app_no_base_prior, app_no_base_ev, expected_prior_se_method='overlap_floor')
    app_no_base_ev_path = tmp_path / 'app_no_base_ev.json'
    app_no_base_ev_path.write_bytes(app_no_base_ev)
    opb_no_base_path = tmp_path / 'opb_no_base.json'
    opb_no_base_path.write_text(json.dumps({**opb_base, 'prior': app_no_base_prior}), encoding='utf-8')
    with pytest.raises(ValueError, match='l4_policy_opb_prior_append_base_se_method_required'):
        _run_prepare(tmp_path / 'out_app_no_base_no_prereg', opb_no_base_path, ['--prior-evidence', str(app_no_base_ev_path)])
    with pytest.raises(ValueError, match='l4_policy_opb_prior_append_base_se_method_required'):
        _run_prepare(
            tmp_path / 'out_app_no_base_exp_ov', opb_no_base_path,
            ['--prior-evidence', str(app_no_base_ev_path), '--expected-prior-se-method', 'overlap_floor'],
        )

    # Valid build -> 1st --append (with --append-evidence) -> 2nd --append (repeated!) -> ACCEPTED with --prereg,
    # and REJECTED without --prereg!
    app1_prior, app1_ev_bytes = opb_prior.append_to_prior(
        prior_ok, new_arm_series={d_3p5: (app1_d, app1_mkt, app1_dates)},
        cutoff_date='2026-06-30', arm_reference_exposure_cap=0.45, exit_window=11,
        return_evidence=True, existing_evidence_bytes=ev_ok_bytes,
    )
    app1_ev_doc = json.loads(app1_ev_bytes.decode('utf-8'))
    assert app1_ev_doc['mode'] == 'append'
    assert app1_ev_doc['se_method'] == 'overlap_floor'
    assert app1_ev_doc['base_se_method'] == 'account_and_execution_blocks'
    assert app1_ev_doc['base_evidence_sha256'] == prior_ok['evidence_sha256']
    assert _verify_prior_evidence_bytes(app1_prior, app1_ev_bytes, prereg_bytes=prereg_bytes) == app1_prior['evidence_sha256']
    with pytest.raises(ValueError, match='l4_policy_opb_prior_prereg_required'):
        _verify_prior_evidence_bytes(app1_prior, app1_ev_bytes, expected_prior_se_method='overlap_floor')

    # 2nd repeated --append via CLI (`--append-evidence`) carries original build provenance forward!
    app1_prior_path = tmp_path / 'app1_prior.json'
    app1_ev_path = tmp_path / 'app1_ev.json'
    app1_prior_path.write_text(json.dumps(app1_prior), encoding='utf-8')
    app1_ev_path.write_bytes(app1_ev_bytes)
    app2_in_path = tmp_path / 'app2_in.json'
    app2_in_path.write_text(json.dumps({
        'reward': REWARD_EXECUTION_AWARE,
        'arm_reference_exposure_cap': 0.45,
        'exit_window': 11,
        'arms': {d_3p5: {'deltas': app2_d, 'market': app2_mkt, 'dates': app2_dates}},
    }), encoding='utf-8')
    app2_prior_path = tmp_path / 'app2_prior.json'
    app2_ev_path = tmp_path / 'app2_ev.json'
    # CR r12 F2-殘: CLI --append WITHOUT --append-evidence MUST fail closed!
    with pytest.raises(ValueError, match='opb_prior_append_evidence_required'):
        opb_prior.main([
            'build', '--input', str(app2_in_path), '--append', str(app1_prior_path),
            '--cutoff-date', '2026-08-31', '--out', str(tmp_path / 'app2_no_ev.json'),
        ])
    assert opb_prior.main([
        'build', '--input', str(app2_in_path), '--append', str(app1_prior_path),
        '--append-evidence', str(app1_ev_path), '--cutoff-date', '2026-08-31',
        '--out', str(app2_prior_path), '--evidence-out', str(app2_ev_path),
    ]) == 0
    app2_prior = json.loads(app2_prior_path.read_text(encoding='utf-8'))
    app2_ev_bytes = app2_ev_path.read_bytes()
    app2_ev_doc = json.loads(app2_ev_bytes.decode('utf-8'))
    assert app2_ev_doc['base_se_method'] == 'account_and_execution_blocks'
    assert app2_ev_doc['base_evidence_sha256'] == prior_ok['evidence_sha256']
    opb_app2_path = tmp_path / 'opb_app2.json'
    opb_app2_path.write_text(json.dumps({**opb_base, 'prior': app2_prior}), encoding='utf-8')
    out_app2 = tmp_path / 'out_app2'
    capsys.readouterr()
    _run_prepare(out_app2, opb_app2_path, ['--prior-evidence', str(app2_ev_path), '--prereg', str(prereg_path)])
    app2_cli = json.loads(capsys.readouterr().out)
    assert app2_cli['prior_se_method'] == 'overlap_floor'
    assert app2_cli['prior_base_se_method'] == 'account_and_execution_blocks'
    assert app2_cli['prior_prereg_sha256'] == fixture_prereg_sha

    # Confirm live daily merge_prior_and_live STILL applies H=11 overlap floor (untouched!).
    live_shares = _decay_shares(25, 20.0)
    raw_live_se = 0.0002
    live_rs = 0.0020
    expected_live_floor = overlap_floored_live_se(raw_live_se, live_rs, live_shares, 11)
    assert expected_live_floor > 2.5 * raw_live_se
    merged = merge_prior_and_live(
        prior_ok['arms'][d_3p5],
        {'samples': 25, 'mean': 0.0006, 'standard_error': raw_live_se},
        equivalent_sessions=250, live_residual_std=live_rs,
        live_shares=live_shares, overlap_sessions=11,
    )
    assert math.isclose(merged['live_standard_error'], expected_live_floor, rel_tol=1e-12, abs_tol=1e-15)
