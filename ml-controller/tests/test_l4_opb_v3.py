"""OPB v3: selection arms (no exposure scaling), exposure-normalized market-neutral reward,
calibrated family-wise threshold, and KV-gated counterfactual / warm-start rows."""
from copy import deepcopy
from datetime import date, timedelta

import numpy as np
import pytest

from services.l4_opb_selection import (LEDGER_SCHEMA_V2, OPB_SCHEMA, OPB_SCHEMA_V3, POLICY_SCHEMA,
    REWARD_EXPOSURE_NORMALIZED, ROW_COUNTERFACTUAL_INERT, ROW_CUTOVER_WARM_START, ROW_LIVE, arm_policies,
    context_identity, critical_value, market_neutral_edge, select_arm, validate_arms)

ENVELOPE = {'exposure_cap': .45, 'name_cap': .25, 'max_positions': 5, 'min_weight': .03,
            'buy_cost': .001425, 'sell_cost': .004425}
CONSTRAINTS = {'risk_aversion': 2., 'alpha_strength': 1., 'turnover_penalty': 0., 'l2_penalty': 0., 'return_history_lookback_sessions': 252,
               'cost_objective': 'entry_round_trip_v1'}


def opb(**overrides):
    body = {'schema_version': OPB_SCHEMA_V3, 'enabled': True, 'reward_window_observations': 60,
            'reward_half_life_observations': 20., 'approved_policy_identity': 'x' * 64,
            'reward': REWARD_EXPOSURE_NORMALIZED, 'family_error_rate': .1, 'critical_value_simulations': 4000,
            'hac_lag_sessions': 2, 'min_exposure_ratio': .5,
            'inert_counterfactual': {'enabled': False, 'reference_exposure_cap': None, 'reference_name_cap': None},
            'cutover_warm_start': {'enabled': False, 'max_observations': 0},
            'arms': [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5}, {'id': 'ridge', 'l2_penalty': .02}]}
    body.update(overrides)
    return body


def policy(**overrides):
    return {'policy_schema': POLICY_SCHEMA, 'artifact': {'model_checksum': 'a' * 64},
            'constraints': deepcopy(CONSTRAINTS), 'opb': opb(**overrides)}


def sessions(n, start=date(2026, 1, 5)):
    out, day = [], start
    while len(out) < n:
        if day.weekday() < 5:
            out.append(day.isoformat())
        day += timedelta(days=1)
    return out


def ledger(value, deltas_by_arm, *, market=None, kind=ROW_LIVE, start=date(2026, 1, 5), status='complete'):
    """Rows of one signal day per session: signal day = previous session, offset 1."""
    arms = {a['id']: a for a in arm_policies(value, ENVELOPE)}
    n = max(len(v) for v in deltas_by_arm.values())
    days = sessions(n + 1, start)
    market = market if market is not None else [0.] * n
    rows = []
    for arm_id, deltas in deltas_by_arm.items():
        for i, delta in enumerate(deltas):
            rows.append({'context_identity': 'ctx', 'signal_date': days[i], 'known_date': days[i + 1],
                         'arm_digest': arms[arm_id]['definition_digest'], 'session_offset': 1,
                         'schema_version': LEDGER_SCHEMA_V2, 'reward_semantic': REWARD_EXPOSURE_NORMALIZED,
                         'row_kind': kind, 'status': status, 'delta': delta, 'market_piece': market[i],
                         'arm_exposure': .4, 'base_exposure': .4})
    return rows


def select(rows, value=None, envelope=ENVELOPE, **kwargs):
    value = value or policy()
    return select_arm(value, arm_policies(value, envelope), rows, identity='x' * 64, context='ctx',
                      signal_date='2027-12-31', envelope=envelope, **kwargs)


def test_v3_arms_override_selection_parameters_and_never_the_exposure():
    arms = {a['id']: a for a in arm_policies(policy(), ENVELOPE)}
    assert arms['base']['constraints'] == {'risk_aversion': 2., 'alpha_strength': 1., 'turnover_penalty': 0., 'l2_penalty': 0., **ENVELOPE}
    assert arms['alpha_tilt']['constraints'] == {'risk_aversion': .5, 'alpha_strength': 1., 'turnover_penalty': 0., 'l2_penalty': 0., **ENVELOPE}
    assert arms['ridge']['constraints']['l2_penalty'] == .02
    assert {a['constraints']['exposure_cap'] for a in arms.values()} == {.45}
    assert {a['constraints']['name_cap'] for a in arms.values()} == {.25}
    for bad in ({'id': 'x', 'exposure_fraction': .8}, {'id': 'x', 'name_fraction': .8},
                {'id': 'x', 'alpha_strength': 2.}, {'id': 'x', 'max_cluster_weight': 0.},
                {'id': 'x', 'risk_aversion': -1.}):
        value = policy(arms=[{'id': 'base'}, bad])
        with pytest.raises(ValueError):
            validate_arms(value)
    with pytest.raises(ValueError, match='duplicate_arm_definition'):
        validate_arms(policy(arms=[{'id': 'base'}, {'id': 'a', 'l2_penalty': .1}, {'id': 'b', 'l2_penalty': .1}]))


@pytest.mark.parametrize('field,value', [
    ('reward', 'raw_v2'), ('family_error_rate', 0.), ('family_error_rate', .6), ('critical_value_simulations', 10),
    ('hac_lag_sessions', -1), ('inert_counterfactual', {'enabled': True, 'reference_exposure_cap': None, 'reference_name_cap': .0625}),
    ('inert_counterfactual', {'enabled': True, 'reference_exposure_cap': .2, 'reference_name_cap': .3}),
    ('inert_counterfactual', {'enabled': True, 'reference_exposure_cap': .2}),
    ('inert_counterfactual', {'enabled': False, 'reference_exposure_cap': .2, 'reference_name_cap': None}),
    ('cutover_warm_start', {'enabled': True, 'max_observations': 61}), ('exploration', .05),
    ('min_exposure_ratio', 0.), ('min_exposure_ratio', None)])
def test_v3_knobs_are_explicit_and_validated(field, value):
    with pytest.raises(ValueError):
        validate_arms(policy(**{field: value}))
    missing = policy()
    missing['opb'].pop('family_error_rate')
    with pytest.raises(ValueError):
        validate_arms(missing)


def test_context_carries_reward_semantic_and_counterfactual_reference(monkeypatch):
    from services import paired_nav_collection
    monkeypatch.setattr(paired_nav_collection, 'allocator_source_identity', lambda: {'x': 'y'})
    base = policy()
    other = policy(inert_counterfactual={'enabled': True, 'reference_exposure_cap': .2, 'reference_name_cap': .0625})
    v2 = deepcopy(base)
    v2['opb'] = {'schema_version': OPB_SCHEMA}
    contexts = {context_identity(p, {'l3': 1}) for p in (base, other, v2)}
    assert len(contexts) == 3
    # The decision knobs (alpha, arms) are not part of the context: rows survive a retune.
    assert context_identity(policy(family_error_rate=.2), {'l3': 1}) == context_identity(base, {'l3': 1})


def test_critical_value_controls_the_family_wise_false_leave_rate():
    rng = np.random.default_rng(7)
    lag, window, half_life, alpha, arms = 2, 60, 20., .1, 3
    for n in (12, 30):
        c = critical_value(n, arms, alpha, window, half_life, lag, 20000)
        shares = None
        leaves = 0
        trials = 1500
        for _ in range(trials):
            market = rng.standard_normal(n)
            best = max((st['mean'] / st['standard_error'])
                       for st in (market_neutral_edge(rng.standard_normal(n), market, window=window,
                                                      half_life=half_life, lag=lag) for _ in range(arms)))
            leaves += best > c
        assert abs(leaves / trials - alpha) < .03, (n, leaves / trials)
    assert critical_value(4, arms, alpha, window, half_life, lag, 4000) is None
    # More arms, stricter; more sessions, looser.
    assert critical_value(20, 5, alpha, window, half_life, lag, 4000) > critical_value(20, 1, alpha, window, half_life, lag, 4000)
    assert critical_value(40, 3, alpha, window, half_life, lag, 4000) < critical_value(10, 3, alpha, window, half_life, lag, 4000)


def test_market_neutral_edge_removes_beta_and_scale():
    rng = np.random.default_rng(3)
    market = rng.normal(0., .01, 40)
    noise = rng.normal(0., .0005, 40)
    # A high-beta arm in a rising market has a raw edge but no alpha.
    beta_only = 0.3 * (market + .004)
    stats = market_neutral_edge(beta_only + noise, market + .004, window=60, half_life=20., lag=2)
    assert abs(stats['mean']) < 3 * stats['standard_error']
    assert stats['beta'] == pytest.approx(.3, abs=.05)
    skilled = market_neutral_edge(.001 + noise, market, window=60, half_life=20., lag=2)
    assert skilled['mean'] / skilled['standard_error'] > 5


def test_selection_learns_a_consistent_alpha_and_ignores_pure_beta():
    rng = np.random.default_rng(11)
    n = 30
    market = list(rng.normal(.003, .01, n))
    value = policy()
    good = ledger(value, {'base': [0.] * n, 'alpha_tilt': list(.001 + rng.normal(0., .0006, n)),
                          'ridge': [0.4 * m for m in market]}, market=market)
    constraints, evidence = select(good, value)
    assert evidence['status'] == 'learned_policy' and evidence['arm_id'] == 'alpha_tilt'
    assert evidence['arm_statistics']['alpha_tilt']['critical_value'] > 1.
    assert evidence['rows_counted'][ROW_LIVE] == 3 * n
    assert constraints['risk_aversion'] == .5 and constraints['exposure_cap'] == .45
    beta = ledger(value, {'base': [0.] * n, 'alpha_tilt': [0.] * n, 'ridge': [0.4 * m for m in market]}, market=market)
    assert select(beta, value)[1]['status'] == 'no_calibrated_edge'


def test_small_noisy_samples_stay_on_base_where_the_v2_rule_would_leave():
    value = policy()
    deltas = [.004, -.001, .003, .002, -.002, .003, .001]
    rows = ledger(value, {'base': [0.] * 7, 'alpha_tilt': deltas, 'ridge': [0.] * 7})
    evidence = select(rows, value)[1]
    stats = evidence['arm_statistics']['alpha_tilt']
    assert stats['mean'] > stats['standard_error'] > 0          # the v2 1 x SE rule would leave base
    assert evidence['status'] == 'no_calibrated_edge'


def test_counterfactual_and_warm_start_rows_count_only_when_admitted():
    rng = np.random.default_rng(5)
    n = 30
    value = policy()
    deltas = {'base': [0.] * n, 'alpha_tilt': list(.001 + rng.normal(0., .0005, n)), 'ridge': [0.] * n}
    for kind, switch in ((ROW_COUNTERFACTUAL_INERT, {'inert_counterfactual': {'enabled': True, 'reference_exposure_cap': .2, 'reference_name_cap': .0625}}),
                         (ROW_CUTOVER_WARM_START, {'cutover_warm_start': {'enabled': True, 'max_observations': 60}})):
        rows = ledger(value, deltas, kind=kind)
        assert select(rows, value)[1]['status'] == 'cold_start_base'
        admitted = policy(**switch)
        rows = ledger(admitted, deltas, kind=kind)
        evidence = select(rows, admitted)[1]
        assert evidence['status'] == 'learned_policy' and evidence['rows_counted'][kind] == 3 * n


def test_warm_start_admits_only_the_most_recent_dates():
    rng = np.random.default_rng(9)
    value = policy(cutover_warm_start={'enabled': True, 'max_observations': 5})
    n = 30
    rows = ledger(value, {'base': [0.] * n, 'alpha_tilt': list(.001 + rng.normal(0., .0005, n)), 'ridge': [0.] * n},
                  kind=ROW_CUTOVER_WARM_START)
    evidence = select(rows, value)[1]
    assert evidence['rows_counted'][ROW_CUTOVER_WARM_START] == 3 * 5
    assert evidence['arm_statistics']['alpha_tilt']['samples'] == 5
    assert evidence['arm_statistics']['alpha_tilt']['last_session'] == sessions(31)[-1]


def test_warm_start_limit_larger_than_the_warm_days_keeps_them_all():
    value = policy(cutover_warm_start={'enabled': True, 'max_observations': 5})
    rows = ledger(value, {'base': [0.] * 3, 'alpha_tilt': [.001] * 3}, kind=ROW_CUTOVER_WARM_START)
    assert select(rows, value)[1]['rows_counted'][ROW_CUTOVER_WARM_START] == 6


def test_simulation_budget_is_bounded():
    value = policy(critical_value_simulations=200000, reward_window_observations=120)
    with pytest.raises(ValueError, match='simulation_budget'):
        select([], value)


@pytest.mark.parametrize('mutation,reason', [
    (lambda r: r.update(schema_version='l4-opb-arm-replay-v1'), 'reward_contract_invalid'),
    (lambda r: r.update(reward_semantic='raw'), 'reward_contract_invalid'),
    (lambda r: r.update(session_offset=6), 'reward_contract_invalid'),
    (lambda r: r.update(known_date='2028-01-01'), 'reward_contract_invalid'),
    (lambda r: r.update(row_kind='other'), 'reward_contract_invalid'),
])
def test_v3_reward_contract_fails_closed(mutation, reason):
    value = policy()
    rows = ledger(value, {'base': [0.] * 8, 'alpha_tilt': [.001] * 8})
    mutation(rows[3])
    with pytest.raises(ValueError, match=reason):
        select(rows, value)


def test_duplicate_and_conflicting_market_rows_fail_closed():
    value = policy()
    rows = ledger(value, {'base': [0.] * 8, 'alpha_tilt': [.001] * 8}, market=[.01] * 8)
    with pytest.raises(ValueError, match='duplicate_reward'):
        select(rows + [dict(rows[0])], value)
    bad = [dict(r) for r in rows]
    bad[9]['market_piece'] = .02
    # A conflicting day is dropped from the evidence (never a permanent plan failure).
    evidence = select(bad, value)[1]
    assert evidence['rows_counted']['conflicting_signal_days'] == 1
    assert evidence['arm_statistics']['alpha_tilt']['samples'] == 7


def test_thin_arm_rows_are_not_evidence():
    value = policy()
    rows = ledger(value, {'base': [0.] * 12, 'alpha_tilt': [.001] * 12})
    for row in rows[12:15]:
        row['arm_exposure'] = .1                 # 0.25 of base < min_exposure_ratio 0.5
    assert select(rows, value)[1]['arm_statistics']['alpha_tilt']['samples'] == 9


def test_overlapping_tranches_may_scale_the_same_session_differently():
    """Pieces are scaled by each signal day's entry open, so two tranches covering one
    session carry different 0050 pieces; only a mismatch within one signal day conflicts."""
    value = policy()
    rows = ledger(value, {'base': [0.] * 8, 'alpha_tilt': [.001] * 8}, market=[.01] * 8)
    second = []
    for row in rows:
        later = dict(row, session_offset=2, market_piece=row['market_piece'] * 1.03)
        later['signal_date'] = (date.fromisoformat(row['signal_date']) - timedelta(days=1)).isoformat()
        second.append(later)
    statistics = select(rows + second, value)[1]['arm_statistics']
    assert statistics['alpha_tilt']['samples'] == 8


def test_inert_envelope_and_disabled_policy_stay_on_base():
    value = policy()
    assert select([], value, envelope={**ENVELOPE, 'exposure_cap': 0.})[1]['status'] == 'arm_inert'
    assert select([], policy(enabled=False))[1]['status'] == 'fixed_policy'
    assert select([], value)[1]['status'] == 'cold_start_base'
    rows = ledger(value, {'base': [0.] * 20, 'alpha_tilt': [.001] * 20}, status='no_exposure')
    assert select(rows, value)[1]['status'] == 'cold_start_base'


# --- An arm that replays base's book is not evidence (12/08) -------------------------------

BASE_BOOK = {'1101': .0625, '2330': .05}
CURRENT = {'2330': .03}


def booked(rows, value, books):
    """Attach each arm's replayed book (weights_json/current_json) to its rows."""
    import json
    digests = {a['definition_digest']: a['id'] for a in arm_policies(value, ENVELOPE)}
    for row in rows:
        row['weights_json'] = json.dumps(books[digests[row['arm_digest']]], sort_keys=True)
        row['current_json'] = json.dumps(CURRENT, sort_keys=True)
    return rows


def test_an_arm_that_replays_base_has_delta_zero_and_is_no_candidate():
    """The ~1e-19 residue of arm_piece*E_b/E_a - base_piece used to be a series of its own:
    a single identical arm with a steady residue cleared the calibrated bar."""
    value = policy(arms=[{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5}])
    n = 12
    residue = [1e-19 * (1. + .01 * (i % 3)) for i in range(n)]
    plain = ledger(value, {'base': [0.] * n, 'alpha_tilt': residue})
    assert select(plain, value)[1]['status'] == 'learned_policy'          # origin/main behaviour
    rows = booked(ledger(value, {'base': [0.] * n, 'alpha_tilt': residue}), value,
                  {'base': BASE_BOOK, 'alpha_tilt': {k: v + 1e-13 for k, v in BASE_BOOK.items()}})
    evidence = select(rows, value)[1]
    stats = evidence['arm_statistics']['alpha_tilt']
    assert evidence['status'] == 'no_calibrated_edge' and evidence['arm_id'] == 'base'
    assert stats['mean'] == 0. and stats['standard_error'] == 0.
    assert stats['critical_value'] is None and stats['lower_bound'] is None
    assert (stats['identical_sessions'], stats['distinct_sessions'], stats['identical_to_base']) == (n, 0, True)
    assert 'identical_sessions' not in evidence['arm_statistics']['base']


def test_an_identical_arm_does_not_widen_the_family_wise_critical_value():
    value = policy()
    rng = np.random.default_rng(5)
    n = 30
    tilt = list(.001 + rng.normal(0., .0006, n))
    books = {'base': BASE_BOOK, 'alpha_tilt': {'1101': .0625, '2412': .05}, 'ridge': dict(BASE_BOOK)}
    rows = booked(ledger(value, {'base': [0.] * n, 'alpha_tilt': tilt, 'ridge': [3e-19] * n}), value, books)
    evidence = select(rows, value)[1]
    stats = evidence['arm_statistics']
    config = value['opb']
    one = critical_value(n, 1, config['family_error_rate'], 60, 20., 2, config['critical_value_simulations'])
    two = critical_value(n, 2, config['family_error_rate'], 60, 20., 2, config['critical_value_simulations'])
    assert stats['alpha_tilt']['critical_value'] == one < two
    assert stats['ridge']['identical_to_base'] and stats['ridge']['critical_value'] is None
    assert (stats['alpha_tilt']['identical_sessions'], stats['alpha_tilt']['distinct_sessions']) == (0, n)
    assert evidence['status'] == 'learned_policy' and evidence['arm_id'] == 'alpha_tilt'


def test_a_genuinely_different_arm_is_unchanged_and_a_ledger_without_books_keeps_its_statistics():
    value = policy()
    rng = np.random.default_rng(7)
    n = 20
    deltas = {'base': [0.] * n, 'alpha_tilt': list(rng.normal(.0005, .001, n)), 'ridge': list(rng.normal(0., .001, n))}
    plain = select(ledger(value, deltas), value)[1]
    books = {'base': BASE_BOOK, 'alpha_tilt': {**BASE_BOOK, '1101': .0625 - 1e-9}, 'ridge': {'1101': .0625}}
    with_books = select(booked(ledger(value, deltas), value, books), value)[1]
    for arm_id in ('alpha_tilt', 'ridge'):
        extra = {k: with_books['arm_statistics'][arm_id].pop(k)
                 for k in ('identical_sessions', 'distinct_sessions', 'identical_to_base')}
        assert extra == {'identical_sessions': 0, 'distinct_sessions': n, 'identical_to_base': False}
    assert with_books == plain


def test_mixed_sessions_count_as_distinct_and_keep_identical_rows_at_zero():
    value = policy(arms=[{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5}])
    n = 10
    rows = booked(ledger(value, {'base': [0.] * n, 'alpha_tilt': [1e-19] * (n - 4) + [.002] * 4}), value,
                  {'base': BASE_BOOK, 'alpha_tilt': BASE_BOOK})
    for row in rows[-4:]:
        row['weights_json'] = '{"1101":0.0625,"2412":0.05}'    # the last four days traded another book
    stats = select(rows, value)[1]['arm_statistics']['alpha_tilt']
    assert (stats['identical_sessions'], stats['distinct_sessions'], stats['identical_to_base']) == (n - 4, 4, False)
    assert stats['critical_value'] is not None
    expected = market_neutral_edge([0.] * (n - 4) + [.002] * 4, [0.] * n, window=60, half_life=20., lag=2)
    assert stats['mean'] == pytest.approx(expected['mean'], abs=1e-15)


def test_a_malformed_book_fails_closed():
    value = policy()
    rows = booked(ledger(value, {'base': [0.] * 5, 'alpha_tilt': [0.] * 5}), value,
                  {'base': BASE_BOOK, 'alpha_tilt': BASE_BOOK})
    rows[-1]['weights_json'] = '{"1101": NaN}'
    with pytest.raises(ValueError, match='reward_contract_invalid'):
        select(rows, value)


def test_the_2026_12_07_ledger_flags_alpha_tilt_and_ridge_and_keeps_risk_tilt():
    """Regression on the rows behind the 12/07 plan (learning ledger, symbols aliased)."""
    import json
    from pathlib import Path
    fixture = json.loads((Path(__file__).parent / 'fixtures' / 'opb' / 'opb_v3_ledger_20261207.json').read_text())
    value = {'policy_schema': POLICY_SCHEMA, 'artifact': {'model_checksum': 'a' * 64}, 'constraints': deepcopy(CONSTRAINTS),
             'opb': {**fixture['opb'], 'approved_policy_identity': 'x' * 64}}
    envelope = {**ENVELOPE, 'name_cap': .0625, 'max_positions': 8}

    def evidence_of(rows):
        return select_arm(value, arm_policies(value, envelope), rows, identity='x' * 64, context='ctx',
                          signal_date='2026-12-07', envelope=envelope)[1]
    before = evidence_of([{k: v for k, v in r.items() if k not in ('weights_json', 'current_json')}
                          for r in fixture['rows']])
    after = evidence_of(fixture['rows'])
    for evidence in (before, after):
        assert (evidence['status'], evidence['arm_id']) == ('no_calibrated_edge', 'base')
        assert evidence['rows_counted'][ROW_CUTOVER_WARM_START] == 60
    old, new = before['arm_statistics'], after['arm_statistics']
    # A ledger frozen without books (origin/main): three challengers, 1e-19 residue series.
    assert old['risk_tilt']['critical_value'] == pytest.approx(2.6640433333548343, rel=1e-12)
    assert 0 < abs(old['alpha_tilt']['mean']) < 1e-18 and old['alpha_tilt']['critical_value'] is not None
    assert 'identical_sessions' not in old['risk_tilt']
    # risk_tilt keeps its estimate; the family is one arm now.
    for key in ('samples', 'effective_samples', 'mean', 'beta', 'standard_error', 'last_session'):
        assert new['risk_tilt'][key] == pytest.approx(old['risk_tilt'][key], rel=1e-9)
    assert new['risk_tilt']['mean'] == pytest.approx(8.572021036152e-06, rel=1e-9)
    assert new['risk_tilt']['standard_error'] == pytest.approx(6.072073391838e-05, rel=1e-9)
    assert new['risk_tilt']['critical_value'] == critical_value(8, 1, .1, 60, 20., 2, 20000)
    assert (new['risk_tilt']['identical_sessions'], new['risk_tilt']['distinct_sessions']) == (3, 5)
    for arm_id in ('alpha_tilt', 'ridge'):
        assert new[arm_id]['identical_to_base'] and new[arm_id]['mean'] == 0.
        assert (new[arm_id]['identical_sessions'], new[arm_id]['distinct_sessions']) == (8, 0)
        assert new[arm_id]['critical_value'] is None and new[arm_id]['lower_bound'] is None


# --- D1b: a challenger's own risk_aversion / l2_penalty is its value at E_ref (12/08) -------

D1B_ARMS = [{'id': 'base'}, {'id': 'alpha_tilt', 'risk_aversion': .5}, {'id': 'ridge', 'l2_penalty': .02},
            {'id': 'risk_tilt', 'risk_aversion': 8.}, {'id': 'cluster', 'max_cluster_weight': .3}]


@pytest.mark.parametrize('light', [.2, .45, .68, .95])
def test_d1b_scales_every_challengers_effective_risk_aversion_and_l2_by_reference_over_exposure(light):
    """Own or inherited, a challenger's ra and l2 are its values at E_ref: its ra*E is one rule under every light."""
    envelope = {**ENVELOPE, 'exposure_cap': light}
    raw = {a['id']: a for a in arm_policies(policy(arms=D1B_ARMS), envelope)}
    d1b = {a['id']: a for a in arm_policies(policy(arms=D1B_ARMS, arm_reference_exposure_cap=.45), envelope)}
    k = .45 / light
    assert d1b['base']['constraints'] == raw['base']['constraints']                      # base is never scaled
    expected = {'alpha_tilt': (.5, 0.), 'ridge': (2., .02), 'risk_tilt': (8., 0.), 'cluster': (2., 0.)}
    for arm_id, (ra, l2) in expected.items():
        constraints = d1b[arm_id]['constraints']
        assert constraints['risk_aversion'] == pytest.approx(ra * k, rel=1e-15)
        assert constraints['risk_aversion'] * light == pytest.approx(ra * .45, rel=1e-15)  # ra*E fixed
        assert constraints['l2_penalty'] == pytest.approx(l2 * k, rel=1e-15)
        assert constraints['max_cluster_weight' if arm_id == 'cluster' else 'turnover_penalty'] == \
            raw[arm_id]['constraints']['max_cluster_weight' if arm_id == 'cluster' else 'turnover_penalty']
    for arm_id, arm in d1b.items():
        assert arm['definition_digest'] == raw[arm_id]['definition_digest']             # arm digests (ledger keys) hold
        changed = {k for k in arm['constraints'] if arm['constraints'][k] != raw[arm_id]['constraints'][k]}
        assert changed <= {'risk_aversion', 'l2_penalty'}
        assert (arm['effective_digest'] == raw[arm_id]['effective_digest']) == (not changed)
    if light == .45:                                                                        # orange: today's arms
        assert all(d1b[a]['constraints'] == raw[a]['constraints'] for a in d1b)


def test_d1b_scales_an_l2_a_challenger_inherits_from_base():
    value = policy(arms=D1B_ARMS, arm_reference_exposure_cap=.45)
    value['constraints']['l2_penalty'] = .01
    arms = {a['id']: a['constraints'] for a in arm_policies(value, {**ENVELOPE, 'exposure_cap': .2})}
    assert arms['base']['l2_penalty'] == .01
    assert arms['alpha_tilt']['l2_penalty'] == arms['risk_tilt']['l2_penalty'] == pytest.approx(.01 * .45 / .2, rel=1e-15)
    assert arms['ridge']['l2_penalty'] == pytest.approx(.02 * .45 / .2, rel=1e-15)


def test_d1b_halt_envelope_does_not_divide_and_stays_on_base():
    value = policy(arms=D1B_ARMS, arm_reference_exposure_cap=.45)
    halted = {**ENVELOPE, 'exposure_cap': 0.}
    arms = {a['id']: a for a in arm_policies(value, halted)}
    raw = {a['id']: a for a in arm_policies(policy(arms=D1B_ARMS), halted)}
    assert {k: a['constraints'] for k, a in arms.items()} == {k: a['constraints'] for k, a in raw.items()}
    assert select([], value, envelope=halted)[1]['status'] == 'arm_inert'


def test_d1b_field_is_validated_and_moves_policy_and_context_identity(monkeypatch):
    from services import paired_nav_collection
    from services.l4_distribution_runtime import distribution_policy_identity
    monkeypatch.setattr(paired_nav_collection, 'allocator_source_identity', lambda: {'x': 'y'})
    for bad in (0, 0., 1.01, -.45, True, '0.45', None):
        with pytest.raises(ValueError, match='arm_reference_exposure_cap_invalid'):
            validate_arms(policy(arm_reference_exposure_cap=bad))
    with pytest.raises(ValueError, match='unknown_field'):                               # v3-only field
        validate_arms({**policy(), 'opb': {'schema_version': OPB_SCHEMA, 'enabled': False, 'reward_window_observations': 60,
                                           'reward_half_life_observations': 20., 'arms': [{'id': 'base'}],
                                           'arm_reference_exposure_cap': .45}})
    before, after = policy(), policy(arm_reference_exposure_cap=.45)
    assert context_identity(before, {'l3': 1}) != context_identity(after, {'l3': 1})
    assert distribution_policy_identity(before, {'l3': 1}) != distribution_policy_identity(after, {'l3': 1})
    # Absent keeps every existing identity: the field is the only switch.
    assert context_identity(before, {'l3': 1}) == context_identity(policy(), {'l3': 1})
    value = policy(arm_reference_exposure_cap=.45)
    _, evidence = select([], value, envelope={**ENVELOPE, 'exposure_cap': .2})
    assert evidence['arm_reference_exposure_cap'] == .45
    assert 'arm_reference_exposure_cap' not in select([], policy())[1]


def test_d1b_has_a_single_kv_owner_outside_optuna():
    import json
    import re
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    field = json.loads((root / 'config' / 'kv' / 'manifest.json').read_text())[
        'keys']['trading:config']['fields']['l4Distribution.opb.arm_reference_exposure_cap']
    assert field['owner'] == 'trading:config' and field['optuna'] is False and field['optional'] is True
    assert 'default' not in field
    selection = (root / 'ml-controller' / 'services' / 'l4_opb_selection.py').read_text()
    assert not re.search(r'^[A-Z_]*(E_REF|REFERENCE)[A-Z_]* = ', selection, re.MULTILINE)   # no code default
    optuna_sources = [*(root / 'ml-controller' / 'optuna_scripts').glob('*.py'),
                      root / 'ml-controller' / 'services' / 'optuna_script_contracts.py',
                      root / 'ml-controller' / 'routers' / 'optuna.py',
                      root / 'ml-controller' / 'services' / 'alpha_policy_search.py',
                      root / 'worker' / 'src' / 'lib' / 'optunaConfigMerge.ts']
    assert all(p.is_file() for p in optuna_sources)
    assert [p.name for p in optuna_sources if 'arm_reference_exposure' in p.read_text()] == []


# --- Board #579 Stage 2: 5-arm roster [base, l2_0p04, ridge, risk_tilt, ra_3p5] ------------

FIVE_ARM_ROSTER = [
    {'id': 'base'},
    {'id': 'l2_0p04', 'l2_penalty': .04},
    {'id': 'ridge', 'l2_penalty': .02},
    {'id': 'risk_tilt', 'risk_aversion': 8.},
    {'id': 'ra_3p5', 'risk_aversion': 3.5},
]


def test_five_arm_roster_validates_and_preserves_context_and_kept_arm_digests(monkeypatch):
    """Replacing alpha_tilt with l2_0p04 + ra_3p5 passes validate_arms, keeps context_identity
    (same ledger context), and preserves base/ridge/risk_tilt arm digests."""
    from services import paired_nav_collection
    monkeypatch.setattr(paired_nav_collection, 'allocator_source_identity', lambda: {'x': 'y'})
    old_arms = [
        {'id': 'base'},
        {'id': 'alpha_tilt', 'risk_aversion': .5},
        {'id': 'ridge', 'l2_penalty': .02},
        {'id': 'risk_tilt', 'risk_aversion': 8.},
    ]
    old_policy = policy(arms=old_arms, arm_reference_exposure_cap=.45, critical_value_simulations=20000)
    new_policy = policy(arms=FIVE_ARM_ROSTER, arm_reference_exposure_cap=.45, critical_value_simulations=20000)
    resolved_old = {a['id']: a for a in arm_policies(old_policy, {**ENVELOPE, 'exposure_cap': .2, 'name_cap': .0625})}
    resolved_new = {a['id']: a for a in arm_policies(new_policy, {**ENVELOPE, 'exposure_cap': .2, 'name_cap': .0625})}

    assert [a[0] for a in validate_arms(new_policy)] == ['base', 'l2_0p04', 'ridge', 'risk_tilt', 'ra_3p5']
    assert context_identity(new_policy, {'l3': 1}) == context_identity(old_policy, {'l3': 1})
    for kept in ('base', 'ridge', 'risk_tilt'):
        assert resolved_new[kept]['definition_digest'] == resolved_old[kept]['definition_digest']
        assert resolved_new[kept]['effective_digest'] == resolved_old[kept]['effective_digest']
    assert resolved_new['l2_0p04']['constraints']['l2_penalty'] == pytest.approx(.04 * .45 / .2, rel=1e-15)
    assert resolved_new['ra_3p5']['constraints']['risk_aversion'] == pytest.approx(3.5 * .45 / .2, rel=1e-15)


def test_new_arms_move_weights_on_name_cap_saturated_book_while_alpha_tilt_stays_inert():
    """Board #579 task 2.3: on a name-cap-saturated low-E book (where base saturates name_cap),
    both l2_0p04 and ra_3p5 produce Δw > 0 while alpha_tilt remains Δw = 0."""
    from services.l4_portfolio import allocate

    # Low-E envelope matching prod red-light structure (E=0.20, name_cap=0.0625, min_weight=0.0316).
    envelope = {'exposure_cap': .20, 'name_cap': .0625, 'max_positions': 5, 'min_weight': .0316,
                'buy_cost': .00035625, 'sell_cost': .00335625}
    arms = [
        {'id': 'base'},
        {'id': 'alpha_tilt', 'risk_aversion': .5},
        {'id': 'l2_0p04', 'l2_penalty': .04},
        {'id': 'ra_3p5', 'risk_aversion': 3.5},
    ]
    resolved = {a['id']: a['constraints'] for a in arm_policies(policy(arms=arms, arm_reference_exposure_cap=.45), envelope)}

    # 3 strong positive-E-hat stocks whose base optimal weights all saturate name_cap=0.0625 (sum=0.1875),
    # mirroring 2026-11-24's corner structure; stock A has elevated 5-session variance (~11% 5d vol)
    # so base & alpha_tilt saturate name_cap while ra_3p5 and l2_0p04 both break off the corner.
    symbols = ['A', 'B', 'C']
    expected_gross = [0.0085, 0.0110, 0.0125]
    covariance = np.array([
        [0.0120, 0.0010, 0.0010],
        [0.0010, 0.0030, 0.0005],
        [0.0010, 0.0005, 0.0025],
    ])
    current = [0., 0., 0.]

    def solve_arm(arm_id: str) -> dict[str, float]:
        c = resolved[arm_id]
        res = allocate(
            symbols=symbols, expected_gross=expected_gross, covariance=covariance,
            current_weights=current, exposure_cap=c['exposure_cap'], name_cap=c['name_cap'],
            min_weight=c['min_weight'], max_positions=c['max_positions'],
            buy_cost=c['buy_cost'], sell_cost=c['sell_cost'],
            risk_aversion=c['risk_aversion'], l2_penalty=c['l2_penalty'],
            alpha_strength=c['alpha_strength'], turnover_penalty=c['turnover_penalty'],
        )
        return res['weights']

    def max_dw(w1: dict[str, float], w2: dict[str, float]) -> float:
        return max(abs(w1[s] - w2[s]) for s in symbols)

    w_base = solve_arm('base')
    w_alpha = solve_arm('alpha_tilt')
    w_l2 = solve_arm('l2_0p04')
    w_ra = solve_arm('ra_3p5')

    # Base saturates name_cap on all 3 names; lowering risk_aversion (alpha_tilt) cannot move it.
    assert all(w_base[s] == pytest.approx(envelope['name_cap'], abs=1e-8) for s in symbols)
    assert max_dw(w_alpha, w_base) <= 1e-12
    # Both new challengers break off the saturated corner (material Δw > 0) and differ from each other.
    assert max_dw(w_l2, w_base) > 0.005
    assert max_dw(w_ra, w_base) > 0.005
    assert max_dw(w_l2, w_ra) > 0.005
