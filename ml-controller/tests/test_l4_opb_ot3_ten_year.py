"""SPEC §4.3 tests (Items 1-9) for Card #871 (OPB Ten-Year Prior + score_weighting + max_per_sector)."""
from __future__ import annotations

from copy import deepcopy
import json
import math
from pathlib import Path
import sys

import numpy as np
import polars as pl
import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT / 'tools') not in sys.path:
    sys.path.insert(0, str(ROOT / 'tools'))

from services import l3_equal_weight_bundle, l4_distribution_runtime, paired_nav_collection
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
    ROW_LIVE,
    arm_policies,
    context_identity,
    critical_value_with_prior,
    merge_prior_and_live,
    prior_effective_se,
    select_arm,
    validate_arms,
    validate_prior,
)
from services.l4_policy_activation import next_opb_policy
from services.l4_release_packet import prepare_policy_opb_packet
from services.r33_calibration_job import POOL_SOURCE, fit_calibration
from services.r33_crossfit_serving import HINGE_ESTIMATOR, build_score_weighting_hinge, build_serving_table
from services.r33_ensemble import build_ensemble, serving_view
from services.r33_isotonic_calibration import checksum, family_equal_weights, model_family, pool_scores
from services.r33_rank_pool import build_rank_pool, validate_rank_pool
import opb_prior

DAY = '2026-12-15'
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
        # True alpha aligns strongly with TabM/GNN so family_equal separates sharply from equal-weight.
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


def _build_r33_fixture(models=MODELS_9):
    oof, pool_by_date = _make_oof_and_pool(models)
    source = fit_calibration(
        oof=oof, pool_by_date=pool_by_date, round_trip_cost=0.004,
        inputs={'manifest_checksum': 'a' * 64}, models=models, variant='mean_z',
    )
    serving_cal = build_serving_table(source=source, oof=oof, pool_by_date=pool_by_date, estimator=HINGE_ESTIMATOR)
    fam_cal = build_score_weighting_hinge(source=source, oof=oof, pool_by_date=pool_by_date, score_weighting='family_equal')
    base_artifacts = {
        m: {'artifact_id': f'{m}:v1', 'version': 'v1', 'checksum': checksum({'m': m})}
        for m in models
    }
    ensemble = build_ensemble(
        cohort_id='2026-12',
        base_artifacts=base_artifacts,
        source_bundle={
            'path': 'r33/2026-12/bundle.json',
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
    # Construct predictions where tree models rank 2330 highest, while TabM/GNN rank 2308 highest and 2330 lowest!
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


def _make_runtime_policy(released, l3_identity, predictions, snapshot, *, arms=None, prior=None,
                         score_weighting_calibrations=None, max_per_sector=2, max_per_sector_range=None,
                         reward=REWARD_EXPOSURE_NORMALIZED, simulations=2000):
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


def _make_ledger_rows(policy, l3_identity, *, arm_deltas: dict[str, list[float]], market: list[float]):
    ctx = context_identity(policy, l3_identity)
    digests = {arm['id']: arm['definition_digest'] for arm in arm_policies(policy, ENVELOPE)}
    rows = []
    n = len(market)
    for i in range(n):
        day = f'2026-10-{(i % 20) + 1:02d}' if i < 20 else f'2026-11-{(i - 20) + 1:02d}'
        known = f'2026-10-{(i % 20) + 2:02d}' if i < 20 else f'2026-11-{(i - 20) + 2:02d}'
        for arm_id, d_hex in digests.items():
            delta = 0.0 if arm_id == 'base' else float(arm_deltas[arm_id][i])
            rows.append({
                'context_identity': ctx,
                'signal_date': day,
                'known_date': known,
                'arm_digest': d_hex,
                'session_offset': 1,
                'schema_version': LEDGER_SCHEMA_V2,
                'reward_semantic': REWARD_EXPOSURE_NORMALIZED,
                'row_kind': ROW_LIVE,
                'status': 'complete',
                'delta': delta,
                'market_piece': float(market[i]),
                'arm_exposure': 0.8,
                'base_exposure': 0.8,
                'weights_json': json.dumps({'2330': 0.4 if arm_id == 'base' else 0.5, '2317': 0.4 if arm_id == 'base' else 0.3}),
                'current_json': json.dumps({'2330': 0.15}),
            })
    return rows


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 1: No prior, no new arm keys => byte-identical to PR #717
# ---------------------------------------------------------------------------
def test_1_no_prior_no_new_keys_byte_identical_to_717():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    assert 'weighting_schemes' not in snapshot
    # pool_scores(weights=None) is bit-identical to explicit equal-weight reference formula.
    rng = np.random.default_rng(123)
    ranks = rng.uniform(0, 1, (10, len(MODELS_9)))
    avail = np.ones_like(ranks, dtype=bool)
    s_default, z_default, uninf = pool_scores(ranks, avail, variant='mean_z', models=MODELS_9)
    assert np.array_equal(s_default, z_default.sum(axis=1) / len(MODELS_9))
    assert uninf == []

    policy = _make_runtime_policy(released, l3_identity, predictions, snapshot)
    recs = _make_recommendations()
    hist = _make_return_history()
    out1 = l4_distribution_runtime.run(deepcopy(recs), deepcopy(policy), return_history=hist, reward_ledger=[])
    out2 = l4_distribution_runtime.run(deepcopy(recs), deepcopy(policy), return_history=hist, reward_ledger=[])
    plan1 = out1[0]['_l4_portfolio_plan']
    plan2 = out2[0]['_l4_portfolio_plan']
    # Zero OT-3 leakage into plan evidence or r33_projection when prior and new keys are absent.
    assert 'prior' not in plan1['opb']
    assert 'decision_reason' not in plan1['opb']
    assert 'score_weighting' not in plan1['r33_projection']
    for arm_stat in plan1['opb']['arm_statistics'].values():
        assert 'prior' not in arm_stat and 'live' not in arm_stat and 'posterior' not in arm_stat
    assert json.dumps(plan1, sort_keys=True, separators=(',', ':')) == json.dumps(plan2, sort_keys=True, separators=(',', ':'))
    assert plan1['opb']['status'] == 'cold_start_base'
    assert plan1['opb']['arm_id'] == 'base'


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 2: Prior only, 0 days live => selects arm from prior
# ---------------------------------------------------------------------------
def test_2_prior_only_zero_live_days_selects_arm():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}, {'id': 'ra_8', 'risk_aversion': 8.0}]
    d_3p5 = digest({'risk_aversion': 3.5})
    d_8 = digest({'risk_aversion': 8.0})
    prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '1' * 64,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'allocator_note': 'ten-year-test',
        'equivalent_sessions': 250,
        'arms': {
            d_3p5: {'mean': 0.0035, 'standard_error': 0.0002, 'sessions': 2019},
            d_8: {'mean': 0.0001, 'standard_error': 0.0002, 'sessions': 2019},
        },
    }
    policy = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=prior)
    out = l4_distribution_runtime.run(_make_recommendations(), policy, return_history=_make_return_history(), reward_ledger=[])
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'ra_3p5'
    assert plan['opb']['status'] == 'learned_policy'
    assert plan['opb']['decision_reason'] == 'prior_only_edge'
    assert plan['opb']['prior']['used'] is True
    assert plan['opb']['prior']['reason'] == 'applied'
    st = plan['opb']['arm_statistics']['ra_3p5']
    expected_s0 = 0.0002 * math.sqrt(2019.0 / 250.0)
    assert math.isclose(st['prior']['s0'], expected_s0, rel_tol=1e-9)
    assert math.isclose(st['posterior']['mean'], 0.0035, rel_tol=1e-12)
    assert math.isclose(st['posterior']['standard_error'], expected_s0, rel_tol=1e-9)
    assert st['live']['samples'] == 0
    assert st['posterior']['lower_bound'] > 0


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
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'allocator_note': 'ten-year-test',
        'equivalent_sessions': 120,
        'arms': {
            d_3p5: {'mean': 0.0012, 'standard_error': 0.00018, 'sessions': 2000},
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
    # Verify exact precision-weighted combination formula.
    p0 = 1.0 / (st['prior']['s0'] ** 2)
    p1 = 1.0 / (st['live']['standard_error'] ** 2)
    assert math.isclose(st['posterior']['mean'], (st['prior']['mean'] * p0 + st['live']['mean'] * p1) / (p0 + p1), rel_tol=1e-12)
    assert math.isclose(st['posterior']['standard_error'], (p0 + p1) ** -0.5, rel_tol=1e-12)


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 4: L3 identity change => prior stays valid, live resets to 0 + opb_prior build --append
# ---------------------------------------------------------------------------
def test_4_l3_identity_change_keeps_prior_resets_live_and_append_tool(tmp_path):
    ensemble, l3_a, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_a)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})
    prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '3' * 64,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'allocator_note': 'ten-year-test',
        'equivalent_sessions': 250,
        'arms': {d_3p5: {'mean': 0.0035, 'standard_error': 0.0002, 'sessions': 2000}},
    }
    policy_a = _make_runtime_policy(released, l3_a, predictions, snapshot, arms=arms, prior=prior)
    rng = np.random.default_rng(99)
    market = list(rng.normal(0.0, 0.01, 25))
    # Strongly negative live under L3_A -> would stay on base under L3_A.
    ledger_a = _make_ledger_rows(policy_a, l3_a, arm_deltas={'ra_3p5': list(-0.008 + rng.normal(0.0, 0.001, 25))}, market=market)
    _, opb_a = select_arm(
        policy_a, arm_policies(policy_a, ENVELOPE), ledger_a,
        identity=policy_a['opb']['approved_policy_identity'],
        context=context_identity(policy_a, l3_a), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_a['arm_id'] == 'base'
    assert opb_a['arm_statistics']['ra_3p5']['live']['samples'] == 25

    # Switch to new L3 identity B: same ledger_a has 0 matching context rows -> live resets to 0, prior still valid!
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
    assert opb_b['arm_statistics']['ra_3p5']['live']['mean'] is None

    # Verify tools/opb_prior.py build --append incorporates matured prev-context ledger rows and updates evidence_sha256.
    existing_path = tmp_path / 'prior.json'
    rows_path = tmp_path / 'matured.json'
    out_path = tmp_path / 'next_prior.json'
    existing_path.write_text(json.dumps(prior), encoding='utf-8')
    rows_path.write_text(json.dumps(ledger_a), encoding='utf-8')
    rc = opb_prior.main([
        'build', '--input', str(rows_path), '--append', str(existing_path),
        '--lag', '4', '--base-digest', digest({}), '--out', str(out_path),
    ])
    assert rc == 0
    appended = validate_prior(json.loads(out_path.read_text(encoding='utf-8')))
    assert appended['evidence_sha256'] != prior['evidence_sha256']
    assert appended['arms'][d_3p5]['sessions'] == 2025
    assert appended['arms'][d_3p5]['mean'] < prior['arms'][d_3p5]['mean']
    assert appended['arms'][d_3p5]['standard_error'] < prior['arms'][d_3p5]['standard_error']
    assert digest({}) not in appended['arms']


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 5: Reward or definition_digest mismatch => prior ignored, reason recorded
# ---------------------------------------------------------------------------
def test_5_reward_or_digest_mismatch_fails_closed_with_reason():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms = [{'id': 'base'}, {'id': 'ra_3p5', 'risk_aversion': 3.5}]
    d_3p5 = digest({'risk_aversion': 3.5})

    # 5a. Reward semantic mismatch -> fail closed to no-prior rule even with huge prior mean.
    bad_reward_prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '4' * 64,
        'reward': REWARD_EXECUTION_AWARE,  # policy uses REWARD_EXPOSURE_NORMALIZED!
        'allocator_note': 'mismatch-reward',
        'equivalent_sessions': 250,
        'arms': {d_3p5: {'mean': 0.05, 'standard_error': 0.0001, 'sessions': 2000}},
    }
    p_bad_reward = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=bad_reward_prior)
    _, opb_r = select_arm(
        p_bad_reward, arm_policies(p_bad_reward, ENVELOPE), [],
        identity=p_bad_reward['opb']['approved_policy_identity'],
        context=context_identity(p_bad_reward, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_r['arm_id'] == 'base'
    assert opb_r['status'] == 'cold_start_base'
    assert opb_r['prior']['used'] is False
    assert opb_r['prior']['reason'] == 'reward_semantic_mismatch'
    assert opb_r['arm_statistics']['ra_3p5']['prior']['used'] is False
    assert opb_r['arm_statistics']['ra_3p5']['prior']['reason'] == 'reward_semantic_mismatch'

    # 5b. definition_digest mismatch -> fail closed to no-prior rule.
    bad_digest_prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '5' * 64,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'allocator_note': 'mismatch-digest',
        'equivalent_sessions': 250,
        'arms': {digest({'risk_aversion': 9.9}): {'mean': 0.05, 'standard_error': 0.0001, 'sessions': 2000}},
    }
    p_bad_digest = _make_runtime_policy(released, l3_identity, predictions, snapshot, arms=arms, prior=bad_digest_prior)
    _, opb_d = select_arm(
        p_bad_digest, arm_policies(p_bad_digest, ENVELOPE), [],
        identity=p_bad_digest['opb']['approved_policy_identity'],
        context=context_identity(p_bad_digest, l3_identity), signal_date=DAY, envelope=ENVELOPE,
    )
    assert opb_d['arm_id'] == 'base'
    assert opb_d['status'] == 'cold_start_base'
    assert opb_d['prior']['used'] is False
    assert opb_d['prior']['reason'] == 'definition_digest_mismatch'
    assert opb_d['arm_statistics']['ra_3p5']['prior']['used'] is False
    assert opb_d['arm_statistics']['ra_3p5']['prior']['reason'] == 'definition_digest_mismatch'


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 6: Zero-edge simulation => false-leave rate <= family_error_rate
# ---------------------------------------------------------------------------
def test_6_zero_edge_simulation_controls_false_leave_rate():
    alpha = 0.10
    n_arms = 3
    eq_sessions = 120
    window, half_life, lag, sims = 60, 20.0, 4, 8000
    s0_unit = round(1.0 / math.sqrt(eq_sessions), 6)
    # Verify c is calibrated dynamically (never hardcoded to 1.64 etc.).
    c_1arm = critical_value_with_prior(25, (s0_unit,), alpha, window, half_life, lag, sims)
    c_3arm = critical_value_with_prior(25, (s0_unit,) * n_arms, alpha, window, half_life, lag, sims)
    c_strict = critical_value_with_prior(25, (s0_unit,) * n_arms, 0.02, window, half_life, lag, sims)
    assert c_3arm > c_1arm > 1.0
    assert c_strict > c_3arm

    # Empirical zero-edge Monte Carlo: both prior (N=500) and live (m=25) have true edge = 0.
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
        # Case A: 0 live days
        if any(p['mean'] - c0 * prior_effective_se(p, equivalent_sessions=eq_sessions)[0] > 0 for p in prior_arms):
            false_leaves_prior_only += 1
        # Case B: 25 live days combined
        any_leave = False
        for p, (ls, rs) in zip(prior_arms, live_arms, strict=True):
            merged = merge_prior_and_live(p, ls, equivalent_sessions=eq_sessions, live_residual_std=rs)
            if merged['mean'] - c_3arm * merged['standard_error'] > 0:
                any_leave = True
                break
        if any_leave:
            false_leaves_combined += 1

    # Tolerance: alpha + 3 * SE_MC (for alpha=0.10, trials=400 -> SE=0.015, upper=0.145).
    mc_upper = alpha + 3.0 * math.sqrt(alpha * (1.0 - alpha) / trials)
    assert false_leaves_prior_only / trials <= mc_upper
    assert false_leaves_combined / trials <= mc_upper


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 7: family_equal dynamic recompute + fail-closed when a family is absent
# ---------------------------------------------------------------------------
def test_7_family_equal_recomputes_on_roster_change_and_fails_closed_on_absent_family():
    # 9-model roster: 3 LightGBM, 4 ExtraTrees, 1 TabM, 1 GNN => 4 families (each 0.25).
    w9 = dict(zip(MODELS_9, family_equal_weights(MODELS_9), strict=True))
    assert math.isclose(sum(w9.values()), 1.0, abs_tol=1e-12)
    assert math.isclose(w9['LightGBM'], 0.25 / 3, rel_tol=1e-12)
    assert math.isclose(w9['LightGBM_MKT0'], 0.25 / 3, rel_tol=1e-12)
    assert math.isclose(w9['ExtraTrees_MKT9'], 0.25 / 4, rel_tol=1e-12)
    assert math.isclose(w9['TabM'], 0.25, rel_tol=1e-12)
    assert math.isclose(w9['GNN'], 0.25, rel_tol=1e-12)

    # Add TabM_MKT9 => TabM splits 0.25 into 0.125 each automatically.
    models_10 = (*MODELS_9[:8], 'TabM_MKT9', 'LightGBM_NOETF')
    w10 = dict(zip(models_10, family_equal_weights(models_10), strict=True))
    assert math.isclose(w10['TabM'], 0.125, rel_tol=1e-12)
    assert math.isclose(w10['TabM_MKT9'], 0.125, rel_tol=1e-12)
    assert math.isclose(w10['GNN'], 0.25, rel_tol=1e-12)

    # Add 5th family ALSTM => every family drops to 0.20 automatically.
    models_5fam = ('LightGBM', 'ExtraTrees', 'TabM', 'GNN', 'ALSTM', 'LightGBM_MKT0')
    w5 = dict(zip(models_5fam, family_equal_weights(models_5fam), strict=True))
    assert math.isclose(w5['ALSTM'], 0.20, rel_tol=1e-12)
    assert math.isclose(w5['LightGBM'], 0.10, rel_tol=1e-12)
    assert math.isclose(w5['LightGBM_MKT0'], 0.10, rel_tol=1e-12)

    # Single family absent (GNN all unavailable) => MUST fail closed, never silently become 1/3 weights.
    rng = np.random.default_rng(7)
    ranks = rng.uniform(0, 1, (8, len(MODELS_9)))
    avail = np.ones_like(ranks, dtype=bool)
    gnn_idx = MODELS_9.index('GNN')
    avail[:, gnn_idx] = False
    with pytest.raises(ValueError, match='r33_family_equal_family_absent:GNN'):
        pool_scores(ranks, avail, variant='mean_z', models=MODELS_9, weights=family_equal_weights(MODELS_9), require_all_families=True)

    # Uninformative (constant) single-member family => also absent, MUST fail closed.
    avail2 = np.ones_like(ranks, dtype=bool)
    ranks2 = ranks.copy()
    ranks2[:, gnn_idx] = 0.5  # zero dispersion -> uninformative
    with pytest.raises(ValueError, match='r33_family_equal_family_absent:GNN'):
        pool_scores(ranks2, avail2, variant='mean_z', models=MODELS_9, weights=family_equal_weights(MODELS_9), require_all_families=True)


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 8: max_per_sector out-of-range rejected; controller seals exact arm cap
# ---------------------------------------------------------------------------
def test_8_max_per_sector_range_enforced_and_sealed_in_plan():
    ensemble, l3_identity, released, _ = _build_r33_fixture()
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity)
    arms_s3 = [{'id': 'base'}, {'id': 'sector_3', 'max_per_sector': 3}]
    d_s3 = digest({'max_per_sector': 3})
    prior_s3 = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '8' * 64,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'allocator_note': 'sector-cap-test',
        'equivalent_sessions': 250,
        'arms': {d_s3: {'mean': 0.004, 'standard_error': 0.0002, 'sessions': 2000}},
    }

    # Absent maxPerSectorRange (only base max_per_sector=2 allowed) => sector_3 MUST be rejected.
    pol_no_range = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms_s3, prior=prior_s3,
        max_per_sector=2, max_per_sector_range=None,
    )
    with pytest.raises(ValueError, match='l4_distribution_opb_max_per_sector_out_of_range'):
        l4_distribution_runtime.run(_make_recommendations(), pol_no_range, return_history=_make_return_history(), reward_ledger=[])

    # maxPerSectorRange=[1, 2] => sector_3 still rejected.
    pol_tight = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms_s3, prior=prior_s3,
        max_per_sector=2, max_per_sector_range=[1, 2],
    )
    with pytest.raises(ValueError, match='l4_distribution_opb_max_per_sector_out_of_range'):
        l4_distribution_runtime.run(_make_recommendations(), pol_tight, return_history=_make_return_history(), reward_ledger=[])

    # maxPerSectorRange=[1, 3] => sector_3 accepted, selected by prior, and sealed into plan membership_groups & opb!
    pol_ok = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms_s3, prior=prior_s3,
        max_per_sector=2, max_per_sector_range=[1, 3],
    )
    out = l4_distribution_runtime.run(_make_recommendations(), pol_ok, return_history=_make_return_history(), reward_ledger=[])
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'sector_3'
    assert plan['opb']['effective_constraints']['max_per_sector'] == 3
    assert plan['constraints']['membership_groups']['sector:TECH']['max_count'] == 3

    # prepare_policy_opb_packet also enforces maxPerSectorRange fail-closed!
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
        )


# ---------------------------------------------------------------------------
# SPEC §4.3 Test 9: Downstream E-hat consistency (entry, rotation, predictions, decay read ONE E-hat)
# ---------------------------------------------------------------------------
def test_9_downstream_ehat_consistent_when_family_equal_arm_selected():
    from graphs.daily_pipeline_v2 import _sync_selected_arm_ehat_to_predictions

    ensemble, l3_identity, released, fam_cal = _build_r33_fixture()
    calibrations = {'family_equal': fam_cal}
    predictions, snapshot = _make_predictions_and_pool(ensemble, l3_identity, score_weighting_calibrations=calibrations)
    assert 'weighting_schemes' in snapshot
    assert 'family_equal' in snapshot['weighting_schemes']
    validate_rank_pool(snapshot, predictions)

    # Confirm base E-hat and family_equal E-hat actually differ for our fixture!
    base_ehat = {r['symbol']: r['expected_excess'] for r in snapshot['rows']}
    fam_ehat = {s: v['expected_excess'] for s, v in snapshot['weighting_schemes']['family_equal']['rows'].items()}
    assert any(not math.isclose(base_ehat[s], fam_ehat[s], abs_tol=1e-9) for s in SYMBOLS)

    arms = [{'id': 'base'}, {'id': 'fam_eq', 'score_weighting': 'family_equal'}]
    d_fam = digest({'score_weighting': 'family_equal'})
    prior = {
        'schema': PRIOR_SCHEMA,
        'evidence_sha256': '9' * 64,
        'reward': REWARD_EXPOSURE_NORMALIZED,
        'allocator_note': 'fam-eq-ehat-parity',
        'equivalent_sessions': 250,
        'arms': {d_fam: {'mean': 0.004, 'standard_error': 0.0002, 'sessions': 2000}},
    }
    policy = _make_runtime_policy(
        released, l3_identity, predictions, snapshot, arms=arms, prior=prior,
        score_weighting_calibrations=calibrations,
    )
    recs = _make_recommendations()
    out = l4_distribution_runtime.run(recs, policy, return_history=_make_return_history(), reward_ledger=[])
    plan = out[0]['_l4_portfolio_plan']
    assert plan['opb']['arm_id'] == 'fam_eq'
    assert plan['r33_projection']['score_weighting'] == 'family_equal'
    assert plan['r33_projection']['weighting_calibration_checksum'] == fam_cal['payload_checksum']

    # Sync predictions for D1 write (after allocation snapshot freeze, before D1 persist).
    _sync_selected_arm_ehat_to_predictions(plan, predictions)
    # Attested base rank pool validation must STILL pass (r33_rank_evidence untouched).
    validate_rank_pool(snapshot, predictions)

    by_row = {row['symbol']: row for row in out}
    for sym in SYMBOLS:
        expected = fam_ehat[sym]
        # 1. Plan targets (read by Worker entry, rotation, positionEhat.ts, paperSwingPolicy.ts decay exit, opbExecutionReplay)
        assert plan['targets'][sym]['expected_return_gross'] == expected
        assert plan['targets'][sym]['distribution']['expected_return_gross'] == expected
        assert plan['targets'][sym]['r33']['expected_excess'] == expected
        assert plan['targets'][sym]['r33']['score_weighting'] == 'family_equal'
        # 2. Recommendation row alpha_allocation (daily_recommendations)
        assert by_row[sym]['alpha_allocation']['expected_return'] == expected
        assert by_row[sym]['alpha_allocation']['r33']['expected_excess'] == expected
        assert by_row[sym]['l4_distribution']['expected_return_gross'] == expected
        # 3. Predictions ensemble_v2 (signalStrengthBuckets & predictions D1)
        assert predictions[sym]['ensemble_v2']['forecast_pct'] == expected
        assert predictions[sym]['ensemble_v2']['forecast_return_5bar'] == expected
        assert predictions[sym]['ensemble_v2']['r33']['expected_excess'] == expected
