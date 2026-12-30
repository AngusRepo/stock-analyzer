"""F-B cutover warm start: fold-OOF scores only from the fold that tests the day, a past-only
purged hinge, the frozen day's own L2 run and holdings, and an artifact that keeps the
training-after-signal guard true."""
import json
from copy import deepcopy

import numpy as np
import pytest

from services import l4_opb_cutover_warm_start as warm
from services.r33_crossfit_serving import fit_hinge, hinge_value
from services.r33_ensemble import EVIDENCE_KEY
from services.r33_isotonic_calibration import pool_scores
MODELS = ("LightGBM", "ExtraTrees", "TabM", "GNN")  # the live core4 roster (callers pass it; no module default)
from services.r33_rank_pool import validate_rank_pool
from test_r33_rank_pool import IDENTITY, _book, _ensemble

DAY = '2026-11-09'


def _table(days=40, n=12, horizon=5, seed=3):
    rng = np.random.default_rng(seed)
    calendar = [f'2026-{9 + i // 28:02d}-{1 + i % 28:02d}' for i in range(days + horizon)]
    score, excess, weight, day_rows = [], [], [], {}
    for i, day in enumerate(calendar[:days]):
        s = rng.normal(size=n)
        e = 0.004 * np.maximum(s, 0) + rng.normal(scale=.01, size=n)
        day_rows[day] = np.arange(len(score), len(score) + n)
        score += list(s); excess += list(e - e.mean()); weight += [1. / n] * n
    return {'score': np.asarray(score), 'excess': np.asarray(excess), 'weight': np.asarray(weight),
            'day_rows': day_rows, 'horizon': horizon, 'calendar_index': {d: i for i, d in enumerate(calendar)}}


def test_fold_scores_come_only_from_the_fold_that_tests_the_day():
    windows = {'w1': {'train_end': '2026-09-20', 'test_start': '2026-10-01', 'test_end': '2026-10-31'},
               'w2': {'train_end': '2026-10-24', 'test_start': '2026-11-01', 'test_end': '2026-11-30'},
               'bad': {'train_end': '2026-11-20', 'test_start': '2026-11-01', 'test_end': '2026-11-30'}}
    rows = [{'prediction_date': DAY, 'symbol': '3000', 'model_name': m, 'raw_score': .1 * i, 'fold_id': 'w2'}
            for i, m in enumerate(MODELS)]
    rows.append({'prediction_date': '2026-10-15', 'symbol': '3000', 'model_name': MODELS[0], 'raw_score': 9., 'fold_id': 'w1'})
    scores = warm.fold_scores(rows, DAY, windows, MODELS)
    assert scores == {'3000': {m: pytest.approx(.1 * i) for i, m in enumerate(MODELS)}}
    with pytest.raises(ValueError, match='fold_not_out_of_sample'):
        warm.fold_scores(rows + [dict(rows[0], fold_id='w1')], DAY, windows, MODELS)
    with pytest.raises(ValueError, match='fold_not_out_of_sample'):
        warm.fold_scores([dict(rows[0], fold_id='bad')], DAY, windows, MODELS)


def test_fold_labels_must_be_known_before_the_day():
    table = _table()
    calendar = sorted(table['calendar_index'], key=table['calendar_index'].get)
    day = calendar[30]
    ok = {'f': {'train_end': calendar[30 - table['horizon'] - 1], 'test_start': day, 'test_end': day}}
    warm.fold_trained_before(ok, ['f'], day, table)
    holiday = {'f': {'train_end': calendar[30 - table['horizon'] - 1] + 'x', 'test_start': day, 'test_end': day}}
    warm.fold_trained_before(holiday, ['f'], day, table)     # a non-session train end maps to the prior session
    late = {'f': {'train_end': calendar[30 - table['horizon']], 'test_start': day, 'test_end': day}}
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(late, ['f'], day, table)


def test_past_only_hinge_never_sees_labels_known_on_or_after_the_day():
    table = _table()
    days = sorted(table['day_rows'])
    day = days[30]
    curve, receipt = warm.past_only_curve(table, day)
    index = table['calendar_index']
    assert index[receipt['train_last']] + table['horizon'] < index[day]
    assert receipt['label_known_date'] < day
    # Perturbing every label that is not yet known on `day` leaves the curve unchanged.
    late = deepcopy(table)
    for d in days:
        if index[d] + table['horizon'] >= index[day]:
            late['excess'][late['day_rows'][d]] += 1.
    assert warm.past_only_curve(late, day)[0] == curve
    with pytest.raises(ValueError, match='outside_oof_calendar'):
        warm.past_only_curve(table, '2027-01-01')


def _pool(symbols, run='run-1', sha='p' * 64):
    from services.r33_calibration_job import POOL_SOURCE
    return symbols, {'source': POOL_SOURCE, 'signal_date': DAY, 'screener_run_id': run, 'membership_sha256': sha}


def _curve():
    return fit_hinge(_table(), sorted(_table()['day_rows'])[:20])[0]


def test_warm_rank_pool_scores_like_serving_with_the_past_only_hinge():
    symbols, raws = _book()
    curve = _curve()
    snapshot, evidence = warm.warm_rank_pool(day=DAY, scores=raws, pool=_pool(symbols), holdings=[symbols[0]],
                                             ensemble=_ensemble(), l3_identity=IDENTITY, curve=curve,
                                             ehat_receipt={'estimator': warm.EHAT_SOURCE})
    raw = np.array([[raws[s][m] for m in MODELS] for s in symbols])
    score, z, _ = pool_scores(raw, np.isfinite(raw), variant='mean_z', models=MODELS)
    for i, s in enumerate(symbols):
        assert evidence[s]['score'] == pytest.approx(score[i])
        assert evidence[s]['expected_excess'] == pytest.approx(float(hinge_value(curve, score[i:i + 1])[0]))
    assert evidence[symbols[0]]['held'] is True
    assert snapshot['warm_start']['score_source'] == 'fold_oof'
    assert validate_rank_pool(snapshot) is snapshot


def _market(volumes=None, sessions=20, adj_closes=None):
    """canonical_market_daily volume + adj_close reads (default 1e6 shares, calm adj_close=100.0)."""
    days = [f'2026-10-{d:02d}' for d in range(10, 10 + sessions - 1)] + [DAY]
    calls = []

    def _price(symbol, idx):
        spec = (adj_closes or {}).get(symbol, 100.0)
        if isinstance(spec, (list, tuple)):
            return spec[idx]
        return spec

    def query(sql, params):
        calls.append((sql, list(params)))
        assert 'canonical_market_daily' in sql and "source='finlab.price'" in sql and params[-1] == DAY
        return [{'stock_id': s, 'date': d, 'volume': (volumes or {}).get(s, 1e6), 'close': 100.0,
                 'adj_close': _price(s, i)}
                for s in params[:-2] for i, d in enumerate(days) if (volumes or {}).get(s, 1e6) is not None]
    query.calls = calls
    return query


def _override(symbols, raws, **pool):
    return warm.frozen_override(day=DAY, scores=raws, pool=_pool(symbols, **pool), ensemble=_ensemble(),
                                l3_identity={**IDENTITY, 'cohort_id': 'c1'}, curve=_curve(),
                                ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=_market())


def test_override_keeps_the_frozen_l2_run_and_rebinds_evidence():
    symbols, raws = _book()
    runtime = {'signal_date': DAY, 'l3_identity': {'cohort_id': 'old'},
               'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
               'account': {'holdings': [{'symbol': '9999'}]},
               'predictions': {symbols[1]: {'kept': 1, EVIDENCE_KEY: {'old': True}}, '9999': {EVIDENCE_KEY: {'old': 1}}}}
    out, recommendations = _override(symbols, raws)(deepcopy(runtime), [{'symbol': symbols[1]}])
    assert recommendations == [{'symbol': symbols[1]}]
    assert out['l3_identity']['cohort_id'] == 'c1'
    assert out['predictions'][symbols[1]]['kept'] == 1
    assert out['predictions'][symbols[1]][EVIDENCE_KEY]['schema_version'] == 'r33-rank-evidence-v1'
    assert out['predictions']['9999'][EVIDENCE_KEY]['unscored_reason'] == 'fold_oof_missing'
    validate_rank_pool(out['r33_rank_pool'], out['predictions'])
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        _override(symbols, raws, run='run-2')(deepcopy(runtime), [])
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        _override(symbols, raws)({**deepcopy(runtime), 'signal_date': '2026-11-10'}, [])


def _overlay_row(symbol, *, level='extreme', liquidity='normal', skip=False):
    flags = {'low': ['low_liquidity'], 'thin': ['thin_liquidity']}.get(liquidity, [])
    penalty = {'low': 5.0, 'thin': 1.5}.get(liquidity, 0.0)
    return {'symbol': symbol, 'alpha_context': {'risk_overlay': {
        'volatility_level': level, 'liquidity_level': liquidity, 'skip': skip, 'extreme_vol_admission': None,
        'flags': flags, 'penalty': penalty}}}


def test_warm_day_extreme_vol_skips_follow_the_gate_not_the_frozen_rule():
    # A pre-plan-A frozen day admitted an extreme-vol name on confidence >= 0.70. Replayed under
    # the new L3, the same judgment as live applies: volatility is recomputed from canonical
    # adj_close, and the new gate's labels run past the day so every extreme-vol name is skipped;
    # other names stay admitted.
    symbols, raws = _book()
    runtime = {'signal_date': DAY, 'l3_identity': {'cohort_id': 'old'},
               'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
               'account': {'holdings': []}, 'predictions': {}}
    extreme_px = [100.0 * (1.12 if i % 2 else 0.90) for i in range(20)]
    high_px = [100.0 * (1.03 if i % 2 else 0.97) for i in range(20)]
    frozen = [_overlay_row(symbols[0]), _overlay_row(symbols[1], level='normal'),
              _overlay_row(symbols[2], level='high', liquidity='thin')]
    out, recommendations = warm.frozen_override(
        day=DAY, scores=raws, pool=_pool(symbols), ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, alpha_policy={},
        round_trip_cost=0.00585,
        market_query=_market(adj_closes={symbols[0]: extreme_px, symbols[2]: high_px}))(
        deepcopy(runtime), deepcopy(frozen))
    extreme = recommendations[0]['alpha_context']['risk_overlay']
    assert extreme['volatility_level'] == 'extreme'
    assert extreme['skip'] is True and extreme['extreme_vol_admission']['status'].startswith('blocked_gate_')
    # Equal volumes: every name is at the pool median, so liquidity admits all and non-extreme
    # names stay unskipped with recomputed adj_close volatility_detail.
    for row, want_level, want_liq in zip(recommendations[1:], ('normal', 'high'), ('normal', 'thin')):
        overlay = row['alpha_context']['risk_overlay']
        assert overlay['liquidity_gate']['status'] == 'admitted'
        assert overlay['volatility_level'] == want_level and overlay['liquidity_level'] == want_liq
        assert overlay['volatility_detail']['price_basis'] == 'adj_close'
        assert overlay['skip'] is False and overlay['extreme_vol_admission'] is None
    views = {json.dumps(p['extreme_vol_admission'], sort_keys=True) for p in out['predictions'].values()}
    assert len(views) == 1 and json.loads(views.pop())['signal_date'] == DAY


def test_redecide_uses_the_live_decision_on_a_gate_that_precedes_the_day():
    from services import l4_extreme_vol_admission as gate
    from test_l4_extreme_vol_admission import COST, _calibration, _fit, _table
    table, ehat, vol = _table()
    calibration = _calibration(_fit(table, ehat, vol))     # labels known by 2026-09-07, E* = 0.01
    rows = [_overlay_row('A', skip=True), _overlay_row('B'), _overlay_row('C', liquidity='low')]
    evidence = {'A': {'expected_excess': 0.02}, 'B': {'expected_excess': 0.0}, 'C': {'expected_excess': 0.5}}
    view = warm.redecide_extreme_vol(rows, day=DAY, evidence=evidence, calibration=calibration, alpha_policy={},
                                     round_trip_cost=COST)
    assert view == gate.serving_view(calibration, round_trip_cost=COST, signal_date=DAY)
    statuses = [(r['alpha_context']['risk_overlay']['skip'], r['alpha_context']['risk_overlay']['extreme_vol_admission']['status'])
                for r in rows]
    assert statuses == [(False, 'admitted'), (True, 'blocked_below_floor'), (True, 'admitted')]
    # Another round trip or invalid KV parameters: every extreme-vol name is skipped.
    for kwargs in (dict(alpha_policy={}, round_trip_cost=None),
                   dict(alpha_policy={'riskOverlay': {'extremeVolAdmissionConfidence': 1.0}}, round_trip_cost=COST)):
        again = [_overlay_row('A')]
        warm.redecide_extreme_vol(again, day=DAY, evidence=evidence, calibration=calibration, **kwargs)
        assert again[0]['alpha_context']['risk_overlay']['skip'] is True, kwargs


def test_redecide_never_admits_a_name_whose_adjusted_close_was_missing():
    # Same admitting gate and E-hat as above: a frozen adj_close_missing row has no measured
    # volatility, so it keeps its own block instead of going through the gate.
    from test_l4_extreme_vol_admission import COST, _calibration, _fit, _table
    row = _overlay_row('A', skip=True)
    overlay = row['alpha_context']['risk_overlay']
    overlay['flags'] = ['extreme_volatility', 'adj_close_missing']
    overlay['extreme_vol_admission'] = {'status': 'blocked_adj_close_missing', 'ehat': 0.02,
                                        'ehat_floor': None, 'gate_checksum': None}
    warm.redecide_extreme_vol([row], day=DAY, evidence={'A': {'expected_excess': 0.02}},
                              calibration=_calibration(_fit(*_table())), alpha_policy={}, round_trip_cost=COST)
    assert overlay['skip'] is True and overlay['extreme_vol_admission']['status'] == 'blocked_adj_close_missing'


def test_warm_day_recomputes_volatility_from_adj_close_both_directions():
    # SA 12/28 ruling #4: pre-cutover warm days were frozen under raw close; redecide_extreme_vol
    # with canonical adj_close payloads must flip both directions (high->extreme and extreme->normal)
    # and fail closed on missing adj_close even when an admitting E* gate precedes the day.
    from test_l4_extreme_vol_admission import COST, _calibration, _fit, _table
    days = [f'2026-10-{d:02d}' for d in range(10, 29)] + [DAY]
    wild = [100.0 * (1.12 if i % 2 else 0.90) for i in range(20)]
    calm = [100.0 + 0.1 * i for i in range(20)]
    missing_tail = [100.0] * 18 + [None, 100.0]
    payloads = [
        {'symbol': 'UP', 'prices': [{'date': d, 'adj_close': c} for d, c in zip(days, wild)]},
        {'symbol': 'DOWN', 'prices': [{'date': d, 'adj_close': c} for d, c in zip(days, calm)]},
        {'symbol': 'MISS', 'prices': [{'date': d, 'adj_close': c} for d, c in zip(days, missing_tail)]},
    ]
    rows = [
        _overlay_row('UP', level='high', skip=False),          # frozen raw close was below 0.07, adj_close is extreme
        _overlay_row('DOWN', level='extreme', skip=True),      # frozen raw close had ex-div drop, adj_close is calm
        _overlay_row('MISS', level='normal', skip=False),      # missing adj_close in 11-bar window -> fail closed
    ]
    rows[0]['alpha_context']['risk_overlay']['flags'] = ['high_volatility']
    rows[0]['alpha_context']['risk_overlay']['penalty'] = 3.0
    rows[1]['alpha_context']['risk_overlay']['flags'] = ['extreme_volatility']
    rows[1]['alpha_context']['risk_overlay']['penalty'] = 8.0
    rows[1]['alpha_context']['risk_overlay']['extreme_vol_admission'] = {'status': 'blocked_gate_missing'}

    # Non-preceding gate (real warm-start case): UP becomes skipped, DOWN becomes buyable, MISS blocked.
    cal_live = _ensemble()['serving_calibration']
    warm.redecide_extreme_vol(rows, day=DAY, evidence={'UP': {'expected_excess': 0.05},
                                                       'DOWN': {'expected_excess': 0.05},
                                                       'MISS': {'expected_excess': 0.05}},
                              calibration=cal_live, alpha_policy={}, round_trip_cost=COST, payloads=payloads)
    ov_up = rows[0]['alpha_context']['risk_overlay']
    ov_down = rows[1]['alpha_context']['risk_overlay']
    ov_miss = rows[2]['alpha_context']['risk_overlay']
    assert ov_up['volatility_level'] == 'extreme' and ov_up['skip'] is True
    assert 'extreme_volatility' in ov_up['flags'] and 'high_volatility' not in ov_up['flags']
    assert ov_up['extreme_vol_admission']['status'].startswith('blocked_gate_')
    assert ov_down['volatility_level'] == 'normal' and ov_down['skip'] is False
    assert 'extreme_volatility' not in ov_down['flags'] and ov_down['extreme_vol_admission'] is None
    assert ov_miss['volatility_level'] == 'extreme' and ov_miss['skip'] is True
    assert 'adj_close_missing' in ov_miss['flags']
    assert ov_miss['extreme_vol_admission']['status'] == 'blocked_adj_close_missing'

    # Preceding admitting gate (E* = 0.01, E-hat = 0.05): UP is admitted, MISS still blocked (SPEC §C.3).
    cal_preceding = _calibration(_fit(*_table()))
    warm.redecide_extreme_vol(rows, day=DAY, evidence={'UP': {'expected_excess': 0.05},
                                                       'DOWN': {'expected_excess': 0.05},
                                                       'MISS': {'expected_excess': 0.05}},
                              calibration=cal_preceding, alpha_policy={}, round_trip_cost=COST, payloads=payloads)
    assert ov_up['skip'] is False and ov_up['extreme_vol_admission']['status'] == 'admitted'
    assert ov_miss['skip'] is True and ov_miss['extreme_vol_admission']['status'] == 'blocked_adj_close_missing'


def test_a_session_without_a_close_is_not_a_bar_on_a_warm_day_as_in_live():
    # canonical_market_daily keeps halted / no-trade sessions (volume 0, close NULL) as rows; live
    # payloads drop them. The warm day must neither grade the name adj_close_missing nor count a
    # carried-forward adj_close as a zero return, and a traded bar without adj_close still blocks.
    from services.alpha_framework import build_risk_overlay
    days = [f'2026-10-{d:02d}' for d in range(10, 29)] + [DAY]
    halted = days[-6:-3]
    bars = [{'date': d, 'volume': 5e6, 'close': 100.0, 'adj_close': 100.0 * (1.03 if i % 2 else 0.97)}
            for i, d in enumerate(days)]
    live = build_risk_overlay({'symbol': 'A', 'prices': [b for b in bars if b['date'] not in halted]}).to_dict()

    def warm_overlay(stored):
        payloads = warm.load_pool_volumes(lambda _sql, _params: [{'stock_id': 'A', **b} for b in stored], ['A'], day=DAY)
        assert len(payloads[0]['prices']) == len(stored)  # liquidity still sees every stored session
        row = _overlay_row('A', level='normal')
        warm.redecide_extreme_vol([row], day=DAY, evidence={}, calibration=_ensemble()['serving_calibration'],
                                  alpha_policy={}, round_trip_cost=0.00585, payloads=payloads)
        return row['alpha_context']['risk_overlay']

    for carried in (None, 97.0):
        got = warm_overlay([{**b, 'volume': 0.0, 'close': None, 'adj_close': carried}
                            if b['date'] in halted else b for b in bars])
        assert got['volatility_level'] == live['volatility_level'] == 'high' and got['skip'] is False
        assert got['volatility_detail'] == live['volatility_detail']
    blocked = warm_overlay([{**b, 'adj_close': None} if b['date'] == days[-2] else b for b in bars])
    assert blocked['skip'] is True and 'adj_close_missing' in blocked['flags']


def test_volatility_tier_is_extreme_at_exactly_the_threshold(monkeypatch):
    from services import alpha_framework as af
    policy = af.normalize_alpha_policy({})['risk_overlay']
    payload = {'prices': [{'date': f'2026-10-{d:02d}', 'adj_close': 100.0} for d in range(1, 21)]}
    for vol, level in ((np.nextafter(0.07, 0), 'high'), (0.07, 'extreme')):
        monkeypatch.setattr(af, 'overlay_volatility', lambda _c, v=vol: (
            v, {'vol_3d': 0.0, 'vol_10d': v, 'vol_20d': v, 'expansion_ratio': 1.0}))
        assert af.volatility_tier(payload, policy)[0] == level


def test_warm_day_volatility_never_reads_bars_after_the_day():
    days = [f'2026-10-{d:02d}' for d in range(10, 29)] + [DAY]
    calm = [{'date': d, 'adj_close': 100.0} for d in days]
    after = [{'date': f'2026-11-{d:02d}', 'adj_close': 100.0 * (1.2 if d % 2 else 0.8)} for d in range(10, 20)]
    row = _overlay_row('A', level='extreme', skip=True)
    warm.redecide_extreme_vol([row], day=DAY, evidence={}, calibration=_ensemble()['serving_calibration'],
                              alpha_policy={}, round_trip_cost=0.00585,
                              payloads=[{'symbol': 'A', 'prices': calm + after}])
    assert row['alpha_context']['risk_overlay']['volatility_level'] == 'normal'


def test_warm_day_volatility_parity_with_live_build_risk_overlay():
    # Live overlays for calm, high, extreme (admitted/blocked) and missing-adj names; frozen copies
    # carry opposite volatility tiers. Replayed through redecide_liquidity + redecide_extreme_vol,
    # level, detail, flags, penalty, admission and skip match live build_risk_overlay exactly.
    from services.alpha_framework import build_liquidity_pool, build_risk_overlay
    from services.l4_extreme_vol_admission import serving_view
    from test_l4_extreme_vol_admission import COST, _calibration, _fit, _table
    days = [f'2026-10-{d:02d}' for d in range(1, 21)]
    cal = _calibration(_fit(*_table()))
    view = serving_view(cal, round_trip_cost=COST, signal_date=days[-1])
    series = {
        'CALM': [100.0 + 0.1 * i for i in range(20)],
        'HIGH': [100.0 * (1.03 if i % 2 else 0.97) for i in range(20)],
        'EXT_OK': [100.0 * (1.12 if i % 2 else 0.90) for i in range(20)],
        'EXT_NO': [100.0 * (1.12 if i % 2 else 0.90) for i in range(20)],
        'MISS': [100.0] * 15 + [None] * 5,
    }
    ehats = {'CALM': 0.02, 'HIGH': 0.02, 'EXT_OK': 0.02, 'EXT_NO': 0.0, 'MISS': 0.05}
    payloads = [
        {'symbol': s, 'prices': [{'date': d, 'close': 100.0, 'adj_close': c, 'high': 101.0, 'low': 99.0, 'volume': 5e6}
                                 for d, c in zip(days, px)]}
        for s, px in series.items()
    ]
    pool = build_liquidity_pool(payloads, signal_date=days[-1])
    live = {
        p['symbol']: build_risk_overlay(
            p, liquidity_pool=pool, expected_excess=ehats[p['symbol']], extreme_vol_admission=view
        ).to_dict()
        for p in payloads
    }
    # Construct stale frozen copies with opposite volatility levels (simulating raw-close freeze).
    rows = []
    for s in series:
        o = deepcopy(live[s])
        o['volatility_level'] = 'extreme' if s in ('CALM', 'HIGH') else 'normal'
        o['flags'] = (['extreme_volatility'] if s in ('CALM', 'HIGH') else []) + [
            f for f in o['flags'] if f not in ('volatility_expansion', 'extreme_volatility', 'adj_close_missing', 'high_volatility')
        ]
        old_vol_pen = 8.0 if s in ('CALM', 'HIGH') else 0.0
        # Recompute base penalty without original volatility penalty
        orig_vol_pen = (8.0 if live[s]['volatility_level'] == 'extreme' else 3.0 if live[s]['volatility_level'] == 'high' else 0.0)
        orig_vol_pen += 1.5 if 'volatility_expansion' in live[s]['flags'] else 0.0
        o['penalty'] = round(o['penalty'] - orig_vol_pen + old_vol_pen, 2)
        o['extreme_vol_admission'] = None
        o['skip'] = not live[s]['skip']
        rows.append({'symbol': s, 'alpha_context': {'risk_overlay': o}})

    warm.redecide_liquidity(rows, day=days[-1], pool_symbols=list(series), payloads=payloads, alpha_policy={})
    warm.redecide_extreme_vol(rows, day=days[-1],
                              evidence={s: {'expected_excess': e} for s, e in ehats.items()},
                              calibration=cal, alpha_policy={}, round_trip_cost=COST, payloads=payloads)
    for row in rows:
        s = row['symbol']
        got, want = row['alpha_context']['risk_overlay'], live[s]
        assert got['volatility_level'] == want['volatility_level'], s
        assert got['volatility_detail'] == want['volatility_detail'], s
        assert got['flags'] == want['flags'], s
        assert got['penalty'] == want['penalty'], s
        assert got['extreme_vol_admission'] == want['extreme_vol_admission'], s
        assert got['skip'] == want['skip'], s


def test_warm_day_liquidity_follows_the_relative_ban_not_the_frozen_rule():
    # Frozen under the absolute rule: A was low (median volume < 50,000 shares), B normal. Replayed,
    # the pool median of A, B, C, D decides: B (thin trading) is banned, A is back to thin/normal on
    # its frozen median volume, and an extreme-vol admitted name keeps the gate's verdict.
    pool_symbols = ['A', 'B', 'C', 'D']
    market = _market({'A': 5e6, 'B': 1e3, 'C': 2e6, 'D': 3e6})
    rows = [_overlay_row('A', level='normal', liquidity='low', skip=True),
            _overlay_row('B', level='normal'), _overlay_row('C', level='normal', liquidity='thin'),
            _overlay_row('D')]
    rows[0]['alpha_context']['risk_overlay']['liquidity_detail'] = {'median_volume': 40_000.0}
    rows[3]['alpha_context']['risk_overlay']['extreme_vol_admission'] = {'status': 'admitted'}
    payloads = warm.load_pool_volumes(market, pool_symbols, day=DAY)
    sql, params = market.calls[0]
    assert params[-2:] == ['2026-09-10', DAY] and 'date>=? AND date<=?' in sql
    pool = warm.redecide_liquidity(rows, day=DAY, pool_symbols=pool_symbols, payloads=payloads, alpha_policy={})
    assert pool['pool_median_lots20'] == pytest.approx(2500.0) and pool['pool_size'] == 4
    got = [(r['alpha_context']['risk_overlay']['liquidity_level'], r['alpha_context']['risk_overlay']['skip'],
            r['alpha_context']['risk_overlay']['liquidity_gate']['reason']) for r in rows]
    assert got == [('thin', False, None), ('low', True, 'lots20_below_pool_median_ratio'),
                   ('low', True, 'lots20_below_pool_median_ratio'), ('normal', False, None)]
    # A name with no volume rows is never bought; an invalid stored ratio raises.
    missing = [_overlay_row('E', level='normal')]
    warm.redecide_liquidity(missing, day=DAY, pool_symbols=pool_symbols + ['E'], payloads=payloads, alpha_policy={})
    assert missing[0]['alpha_context']['risk_overlay']['liquidity_gate']['reason'] == 'lots20_unavailable'
    with pytest.raises(ValueError, match='liquidity_pool_median_ratio_invalid'):
        warm.redecide_liquidity(deepcopy(rows), day=DAY, pool_symbols=pool_symbols, payloads=payloads,
                                alpha_policy={'riskOverlay': {'liquidityPoolMedianRatio': 0}})
    with pytest.raises(ValueError, match='liquidity_volumes_unavailable'):
        warm.frozen_override(day=DAY, scores={}, pool=_pool(pool_symbols), ensemble=_ensemble(),
                             l3_identity=IDENTITY, curve=_curve(), ehat_receipt={})


def test_warm_day_liquidity_penalty_and_flags_match_live():
    # Live overlays of a banned, a thin and a normal name; frozen copies carry the opposite tier.
    # Replayed over the same pool, level, penalty and flags come back exactly as live built them.
    from services.alpha_framework import build_liquidity_pool, build_risk_overlay
    days = [f'2026-10-{d:02d}' for d in range(1, 31)]
    closes = [100, 103, 99, 104, 98, 105] * 5      # high volatility: a volatility flag precedes the liquidity one
    payloads = [{'symbol': s, 'prices': [{'date': d, 'close': c, 'adj_close': c, 'high': c * 1.01, 'low': c * 0.99, 'volume': v}
                                         for d, c in zip(days, closes)]}
                for s, v in (('A', 1e5), ('B', 2e5), ('C', 9e6), ('D', 8e6))]
    pool = build_liquidity_pool(payloads, signal_date=days[-1])
    live = {p['symbol']: build_risk_overlay(p, liquidity_pool=pool).to_dict() for p in payloads}
    assert [live[s]['liquidity_level'] for s in 'ABC'] == ['low', 'low', 'normal']
    frozen_tier = {'A': ('thin', 'thin_liquidity', 1.5), 'B': ('normal', None, 0.0), 'C': ('low', 'low_liquidity', 5.0)}
    rows = []
    for s, (level, flag, extra) in frozen_tier.items():
        o = deepcopy(live[s])
        base = o['penalty'] - {'low': 5.0, 'thin': 1.5}.get(o['liquidity_level'], 0.0)
        flags = [f for f in o['flags'] if f not in ('low_liquidity', 'thin_liquidity')]
        o.update(liquidity_level=level, penalty=round(base + extra, 2),
                 flags=flags[:1] + ([flag] if flag else []) + flags[1:], liquidity_gate=None)
        rows.append({'symbol': s, 'alpha_context': {'risk_overlay': o}})
    warm.redecide_liquidity(rows, day=days[-1], pool_symbols=['A', 'B', 'C', 'D'], payloads=payloads, alpha_policy={})
    for row in rows:
        got, want = row['alpha_context']['risk_overlay'], live[row['symbol']]
        assert (got['liquidity_level'], got['penalty'], got['flags'], got['skip']) == (
            want['liquidity_level'], want['penalty'], want['flags'], want['skip']), row['symbol']


def test_warm_day_liquidity_pool_is_the_scored_pool_not_the_slate():
    # Pool = the frozen run's members with a warm score (s0..s10); s11 is unscored. Its median
    # (1.5e6 shares) admits s0; the slate alone (s0, s11) or the whole run (12 names) would not.
    symbols, raws = _book()
    raws.pop(symbols[11])
    volumes = {**{s: 1e6 for s in symbols[1:6]}, **{s: 3e6 for s in symbols[6:]}, symbols[0]: 1.5e6}
    runtime = {'signal_date': DAY, 'l3_identity': {'cohort_id': 'old'},
               'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
               'account': {'holdings': []}, 'predictions': {}}
    frozen = [_overlay_row(symbols[0], level='normal'), _overlay_row(symbols[11], level='normal')]
    _, recommendations = warm.frozen_override(
        day=DAY, scores=raws, pool=_pool(symbols), ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, alpha_policy={}, round_trip_cost=0.00585,
        market_query=_market(volumes))(deepcopy(runtime), deepcopy(frozen))
    gates = [r['alpha_context']['risk_overlay']['liquidity_gate'] for r in recommendations]
    assert [(g['pool_size'], g['pool_median_lots20'], g['status']) for g in gates] == [
        (11, 1500.0, 'admitted'), (11, 1500.0, 'admitted')]
    assert [r['alpha_context']['risk_overlay']['skip'] for r in recommendations] == [False, False]


def test_warm_artifact_keeps_the_model_checksum_and_the_label_guard():
    bundle = {'model_checksum': 'm' * 64, 'training_label_known_max': '2026-11-20', 'model': {}}
    out = warm.warm_artifact(bundle, day=DAY, label_known_max='2026-11-06')
    assert out['model_checksum'] == bundle['model_checksum'] and out['training_label_known_max'] == '2026-11-06'
    with pytest.raises(ValueError, match='labels_not_before_day'):
        warm.warm_artifact(bundle, day=DAY, label_known_max=DAY)


def test_replay_admits_an_artifact_override_only_with_a_warm_start_override(monkeypatch):
    from test_l4_opb_v3_replay import LIVE, Learning, Market, Paper, Runs, WEIGHTS
    from services import l4_opb_arm_replay as replay
    from services.paired_nav_collection import allocator_source_identity
    runtime = {'signal_date': '2026-10-01', 'l3_identity': {'source': 'fixed'},
               'account': {'fees': {'buy_cost': .001, 'sell_cost': .004},
                           'risk_limits': {'exposure_cap': .45, 'name_cap': .125, 'buys_halted': False}}}
    content = {'allocator_source_identity': allocator_source_identity(),
               'inputs': {'alpha_policy': {'l4Distribution': {**deepcopy(LIVE), 'runtime': runtime}},
                          'return_history': {'lookback': 252}, 'recommendations': [{'symbol': 'A'}]}}
    monkeypatch.setattr('services.paired_nav_journal.read_snapshot', lambda query, snapshot_id:
        {'manifest': {'frozen_at': '2026-10-02T00:30:00Z'}, 'payload': {'content': deepcopy(content)}})
    stored = {'execution_scope': 'paper', 'l3_identity': {'source': 'fixed'}, 'opb': {'arm_id': 'base'},
              'weights': dict(WEIGHTS['base'])}
    kwargs = dict(live=deepcopy(LIVE), signal_date='2026-10-01', business_date='2026-10-09', paper=Paper(stored),
                  learning=Learning(), market=Market(), run=Runs())
    with pytest.raises(ValueError, match='artifact_override_invalid'):
        replay.replay_day_v3(**kwargs, artifact=deepcopy(LIVE['artifact']))
    with pytest.raises(ValueError, match='artifact_override_invalid'):
        replay.replay_day_v3(**kwargs, frozen_override=lambda r, c: (r, c),
                             artifact={**LIVE['artifact'], 'model_checksum': 'b' * 64})


def _tool():
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[2] / 'tools' / 'opb_cutover_warm_start.py'
    spec = importlib.util.spec_from_file_location('opb_cutover_warm_start_tool', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_warm_start_write_waits_for_every_pending_allocator_source_change():
    """Warm rows live in the context of the deployed allocator sources; a later source deploy orphans them."""
    import json
    tool = _tool()
    paths = tool.allocator_source_paths()
    assert 'ml-controller/services/recommendation_service.py' in paths and len(paths) > 40
    assert 'ml-controller/services/allocator_source_equivalence.json' in paths

    def runner(diff='', prs=()):
        def run(cmd):
            if cmd[:1] == ['gh']:
                return json.dumps(list(prs))
            return diff if 'diff' in cmd else ''
        return run

    with pytest.raises(SystemExit, match='deploy them, then warm start'):
        tool.source_batch_guard(ack_prs='', run=runner(diff='ml-controller/services/recommendation_service.py\n'))
    touching = [{'number': 330, 'files': [{'path': 'ml-controller/services/recommendation_service.py'}]},
                {'number': 331, 'files': [{'path': 'frontend/src/App.tsx'}]}]
    with pytest.raises(SystemExit, match=r'\[330\]'):
        tool.source_batch_guard(ack_prs='', run=runner(prs=touching))
    assert tool.source_batch_guard(ack_prs='330', run=runner(prs=touching))['open_source_prs'] == [330]
    assert tool.source_batch_guard(ack_prs='', run=runner())['open_source_prs'] == []
    # A re-issued equivalence certificate moves the context like a source change does.
    with pytest.raises(SystemExit, match='allocator_source_equivalence.json'):
        tool.source_batch_guard(ack_prs='', run=runner(diff='ml-controller/services/allocator_source_equivalence.json\n'))
    certificate_pr = [{'number': 332, 'files': [{'path': 'ml-controller/services/allocator_source_equivalence.json'}]}]
    with pytest.raises(SystemExit, match=r'\[332\]'):
        tool.source_batch_guard(ack_prs='', run=runner(prs=certificate_pr))


def test_guard_covers_every_file_the_context_identity_reads(monkeypatch):
    """Any file allocator_source_identity() opens (sources or certificates) is watched by the guard."""
    from pathlib import Path
    from services.paired_nav_collection import allocator_source_identity
    tool = _tool()
    services = Path(__file__).resolve().parents[1] / 'services'
    opened = set()
    for name in ('read_text', 'read_bytes'):
        original = getattr(Path, name)

        def spy(self, *args, _original=original, **kwargs):
            resolved = Path(self).resolve()
            if resolved.parent == services:
                opened.add('ml-controller/services/' + resolved.name)
            return _original(self, *args, **kwargs)
        monkeypatch.setattr(Path, name, spy)
    allocator_source_identity()
    assert 'ml-controller/services/allocator_source_equivalence.json' in opened
    assert opened <= set(tool.allocator_source_paths()), sorted(opened - set(tool.allocator_source_paths()))


def test_warm_start_write_needs_the_dry_run_context(monkeypatch, tmp_path):
    tool = _tool()
    monkeypatch.setattr('subprocess.run', lambda cmd, **kw: type('R', (), {'stdout': 'abc' if 'rev-parse' in cmd else ''})())
    with pytest.raises(SystemExit, match='--expect-context'):
        tool.main(['--switch-packet', 'p', '--bundle', 'b', '--cutover-signal-date', '2026-12-05',
                   '--write', '--deployed-sha', 'abc'])


def test_warm_config_reads_the_sealed_packet_after_as_a_dict():
    """r33_switch.prepare seals writes.kv-config.after as a dict (r33_switch.py), not JSON text."""
    tool = _tool()
    v2 = {'l4Distribution': {'opb': {'schema_version': 'v2'}, 'artifact': {'l3_identity': {'artifact_id': 'new'}}}}
    v3 = {'l4Distribution': {'opb': {'schema_version': 'v3'}, 'artifact': {'l3_identity': {'artifact_id': 'new'}}}}
    is_v3 = lambda policy: policy['opb']['schema_version'] == 'v3'
    packet = lambda after: {'writes': {'kv-config': {'after': after}}}
    import json
    assert tool.warm_config(packet(v3), is_v3=is_v3) == v3
    assert tool.warm_config(packet(json.dumps(v3)), is_v3=is_v3) == v3
    with pytest.raises(SystemExit, match='activate OPB v3, then pass'):
        tool.warm_config(packet(v2), is_v3=is_v3)
    # v3 activated after the switch: the live raw config (same switched L3) is the policy.
    assert tool.warm_config(packet(v2), v3, is_v3=is_v3) == v3
    with pytest.raises(SystemExit, match='not OPB v3$'):
        tool.warm_config(packet(v2), v2, is_v3=is_v3)
    other_l3 = {'l4Distribution': {**v3['l4Distribution'], 'artifact': {'l3_identity': {'artifact_id': 'old'}}}}
    with pytest.raises(SystemExit, match='l3_identity differs'):
        tool.warm_config(packet(v2), other_l3, is_v3=is_v3)
    with pytest.raises(SystemExit, match='not a raw trading:config'):
        tool.warm_config(packet(v3), {'fees': {}}, is_v3=is_v3)


def test_warm_start_tool_runs_on_a_packet_sealed_by_r33_switch():
    """The tool's packet input is exactly what r33_switch.prepare returns (kv-config after is a dict)."""
    import inspect
    from services import r33_switch
    source = inspect.getsource(r33_switch)
    assert "'after': next_raw}" in source and 'next_raw = next_raw_config(' in source


# ---- board#540: pre-R33 legacy day membership_match warm start (T1-T9) ----

LEGACY_L3_IDENTITY = {
    'schema_version': 'paired-nav-formal-ml-baseline-v1',
    'artifact_id': 'active8-ensemble:active8-oof-r128-core16:3c17e21baaec53d9',
    'cohort_id': 'active8-oof-r128-core16',
    'payload_checksum': '3c17e21baaec53d9' + '0' * 48,
    'base_artifact_set_checksum': '2e69aa0ff6ee93c5' + '0' * 48,
}


def _r33_l3_identity():
    ens = _ensemble()
    return {
        'schema_version': 'paired-nav-formal-ml-baseline-v1',
        'artifact_id': ens['artifact_id'],
        'cohort_id': ens['cohort_id'],
        'payload_checksum': ens['payload_checksum'],
        'base_artifact_set_checksum': ens['base_artifact_set_checksum'],
    }


def _ops_query_from_runs(runs_by_day):
    """Fake ops_query serving screener_funnel_items JOIN screener_funnel_runs rows."""
    def query(sql, params):
        start, end = params[0], params[1]
        rows = []
        for d, run_list in runs_by_day.items():
            if start <= d <= end:
                for run_id, created_at, symbols in run_list:
                    for sym in symbols:
                        rows.append({
                            'date': d, 'run_id': run_id, 'symbol': sym,
                            'decision': 'selected', 'created_at': created_at,
                        })
        rows.sort(key=lambda r: (r['date'], r['created_at'], r['symbol']))
        return rows
    return query


def _legacy_runtime(day=DAY, holdings=()):
    return {
        'signal_date': day,
        'l3_identity': dict(LEGACY_L3_IDENTITY),
        'account': {'holdings': [{'symbol': s} for s in holdings]},
        'predictions': {},
    }


def test_t1_pre_r33_legacy_day_passes_membership_match_and_records_pool_proof():
    """T1: pre-R33 day without r33_rank_pool and U == M passes with pool_proof='membership_match'."""
    symbols, raws = _book()
    ops = _ops_query_from_runs({DAY: [('run-legacy-1', '2026-11-09T08:05:00Z', symbols)]})
    override = warm.frozen_override(
        day=DAY, scores=raws, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=_market(),
        load_pool=lambda run_id: (_ for _ in ()).throw(AssertionError('R33 load_pool must not run on legacy day')),
        load_latest=lambda: warm.load_latest_pool(ops, DAY),
    )
    recs = [{'symbol': s} for s in symbols]
    out, out_recs = override(_legacy_runtime(), recs)
    assert override.pool_proof == 'membership_match'
    assert 'pool_proof' not in out and 'pool_proof' not in out['r33_rank_pool']
    assert all('pool_proof' not in r for r in out_recs)
    assert out['r33_rank_pool']['screener_run_id'] == 'run-legacy-1'
    assert out['r33_rank_pool']['signal_date'] == DAY
    validate_rank_pool(out['r33_rank_pool'], out['predictions'])


def test_t2_pre_r33_legacy_day_rejects_extra_or_missing_symbol():
    """T2: pre-R33 day with U != M (extra non-held symbol OR missing symbol) raises l2_pool_mismatch."""
    symbols, raws = _book()
    ops = _ops_query_from_runs({DAY: [('run-legacy-1', '2026-11-09T08:05:00Z', symbols)]})

    def make():
        return warm.frozen_override(
            day=DAY, scores=raws, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
            curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=_market(),
            load_latest=lambda: warm.load_latest_pool(ops, DAY),
        )

    # Extra non-held symbol in recommendations -> rejected (kills Mutation 2: universe >= members).
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        make()(_legacy_runtime(), [{'symbol': s} for s in symbols] + [{'symbol': '9998'}])
    # Missing member from recommendations -> rejected.
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        make()(_legacy_runtime(), [{'symbol': s} for s in symbols[:-1]])


def test_t3a_t3b_pre_r33_holding_outside_pool_strict_equality_and_projection():
    """T3a/T3b (SA 12/13 Q-C): U == M passes and projects holding X outside pool; U == M | {X} fails."""
    symbols, raws = _book()
    held_outside = '9999'
    raws_with_x = {**raws, held_outside: {m: 0.25 for m in MODELS}}
    ops = _ops_query_from_runs({DAY: [('run-legacy-1', '2026-11-09T08:05:00Z', symbols)]})

    def make():
        return warm.frozen_override(
            day=DAY, scores=raws_with_x, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
            curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=_market(),
            load_latest=lambda: warm.load_latest_pool(ops, DAY),
        )

    # T3a: X not in M, X not in U, U == M -> PASS, X projected into warm_rank_pool & predictions.
    ov = make()
    out, _ = ov(_legacy_runtime(holdings=[held_outside]), [{'symbol': s} for s in symbols])
    assert ov.pool_proof == 'membership_match'
    row_x = next(r for r in out['r33_rank_pool']['rows'] if r['symbol'] == held_outside)
    assert row_x['role'] == 'holding_outside_pool' and row_x['held'] is True
    assert out['predictions'][held_outside][EVIDENCE_KEY]['role'] == 'holding_outside_pool'
    assert out['predictions'][held_outside][EVIDENCE_KEY]['held'] is True
    validate_rank_pool(out['r33_rank_pool'], out['predictions'])

    # T3b: X not in M, but X appears in U -> l2_pool_mismatch (strict U == M).
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        make()(_legacy_runtime(holdings=[held_outside]),
               [{'symbol': s} for s in symbols] + [{'symbol': held_outside}])


def test_t4_r33_day_missing_r33_rank_pool_still_fails_closed():
    """T4 (kills Mutation 1): R33 l3_identity without r33_rank_pool MUST NOT enter legacy branch."""
    symbols, raws = _book()
    ops = _ops_query_from_runs({DAY: [('run-r33-1', '2026-11-09T08:05:00Z', symbols)]})
    r33_runtime = {
        'signal_date': DAY,
        'l3_identity': _r33_l3_identity(),
        'account': {'holdings': []},
        'predictions': {},
    }
    override = warm.frozen_override(
        day=DAY, scores=raws, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=_market(),
        load_pool=lambda run_id: _pool(symbols, run=run_id),
        load_latest=lambda: warm.load_latest_pool(ops, DAY),
    )
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        override(r33_runtime, [{'symbol': s} for s in symbols])


def test_t5_r33_day_run_id_and_sha_mismatch_unchanged_and_recorded_run_proof():
    """T5: R33 recorded_run path enforces run_id and pool_membership_sha256 unchanged."""
    symbols, raws = _book()
    r33_rt = {
        'signal_date': DAY,
        'l3_identity': _r33_l3_identity(),
        'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
        'account': {'holdings': []},
        'predictions': {},
    }
    ok_override = _override(symbols, raws, run='run-1', sha='p' * 64)
    ok_override(deepcopy(r33_rt), [{'symbol': symbols[0]}])
    assert ok_override.pool_proof == 'recorded_run'
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        _override(symbols, raws, run='run-other', sha='p' * 64)(deepcopy(r33_rt), [{'symbol': symbols[0]}])
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        _override(symbols, raws, run='run-1', sha='q' * 64)(deepcopy(r33_rt), [{'symbol': symbols[0]}])


def test_t6_multi_run_day_uses_latest_run_only_and_empty_fails_closed():
    """T6 (kills Mutation 3): multi-run day picks latest (created_at, run_id), rejects older run match."""
    symbols, raws = _book()
    older_members = symbols[:-1]
    latest_members = symbols
    ops = _ops_query_from_runs({
        DAY: [
            ('run-early', '2026-11-09T07:30:00Z', older_members),
            ('run-late', '2026-11-09T08:15:00Z', latest_members),
        ],
    })
    members, receipt = warm.load_latest_pool(ops, DAY)
    assert members == sorted(latest_members)
    assert receipt['screener_run_id'] == 'run-late' and receipt['signal_date'] == DAY

    def make():
        return warm.frozen_override(
            day=DAY, scores=raws, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
            curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=_market(),
            load_latest=lambda: warm.load_latest_pool(ops, DAY),
        )

    ov = make()
    out, _ = ov(_legacy_runtime(), [{'symbol': s} for s in latest_members])
    assert ov.pool_proof == 'membership_match' and out['r33_rank_pool']['screener_run_id'] == 'run-late'
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        make()(_legacy_runtime(), [{'symbol': s} for s in older_members])
    with pytest.raises(ValueError, match='r33_rank_pool_empty'):
        warm.load_latest_pool(_ops_query_from_runs({}), DAY)


def test_t7_pre_r33_day_with_fold_leakage_fails_at_fold_trained_before(monkeypatch):
    """T7 (kills Mutation 4): leakage guard runs before frozen_override/replay_day_v3 on legacy day."""
    table = _table()
    calendar = sorted(table['calendar_index'], key=table['calendar_index'].get)
    day = calendar[30]
    cutover_biz = calendar[36]
    # Train end within horizon of `day` -> violates fold_trained_before.
    windows = {'w_leak': {'train_end': calendar[30 - table['horizon']], 'test_start': day, 'test_end': day}}
    oof_rows = [{'prediction_date': day, 'symbol': '2330', 'model_name': m, 'raw_score': 0.5, 'fold_id': 'w_leak'}
                for m in MODELS]
    ensemble = _ensemble()
    live = {'artifact': {'l3_identity': dict(IDENTITY), 'model_checksum': 'm' * 64}}

    def market_q(sql, params):
        # 5 sessions closing strictly before cutover_biz so hold_status returns None.
        return [{'date': calendar[31 + i]} for i in range(5)]

    clients = {
        'market': type('M', (), {'query': staticmethod(market_q)})(),
        'paper': object(),
        'learning': object(),
    }
    from services import l4_opb_arm_replay as arm_replay
    monkeypatch.setattr(arm_replay, 'replay_day_v3',
                        lambda **kw: (_ for _ in ()).throw(AssertionError('replay_day_v3 must not run on leaky fold')))
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.replay_warm_day(
            live=live, day=day, cutover_business_date=cutover_biz, oof_rows=oof_rows, windows=windows,
            table=table, ensemble=ensemble, clients=clients,
            load_latest=lambda: (_ for _ in ()).throw(AssertionError('load_latest must not run before leakage guard')),
        )


def test_t8_real_20261020_trimmed_fixture_passes_membership_match():
    """T8: 20-symbol fixture derived from real 2026-10-20 plan + pool_s9.json passes end-to-end."""
    from pathlib import Path
    fixture = json.loads((Path(__file__).resolve().parent / 'fixtures' / 'opb_warm_pre_r33_20261020.json').read_text())
    day = fixture['signal_date']
    symbols = fixture['symbols']
    rng = np.random.default_rng(1020)
    raws = {s: {m: float(rng.normal()) for m in MODELS} for s in symbols}
    ops = _ops_query_from_runs({day: [(fixture['screener_run_id'], fixture['created_at'], symbols)]})

    def market_1020(sql, params):
        days = [f'2026-09-{d:02d}' for d in range(10, 29)] + [day]
        return [{'stock_id': s, 'date': d, 'volume': 1e6} for s in params[:-2] for d in days]

    override = warm.frozen_override(
        day=day, scores=raws, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=market_1020,
        load_latest=lambda: warm.load_latest_pool(ops, day),
    )
    runtime = {
        'signal_date': day,
        'l3_identity': dict(fixture['l3_identity']),
        'account': {'holdings': [{'symbol': s} for s in fixture['holdings']]},
        'predictions': {},
    }
    out, _ = override(runtime, [{'symbol': s} for s in symbols])
    assert override.pool_proof == 'membership_match'
    assert not warm._is_r33_identity(fixture['l3_identity'])
    assert out['r33_rank_pool']['screener_run_id'] == fixture['screener_run_id']
    assert out['r33_rank_pool']['coverage']['pool_rows'] == 20
    validate_rank_pool(out['r33_rank_pool'], out['predictions'])


def test_t9_pre_r33_legacy_day_rejects_signal_date_mismatch():
    """T9 (kills Mutation 7): legacy branch still enforces runtime['signal_date'] == day."""
    symbols, raws = _book()
    ops = _ops_query_from_runs({DAY: [('run-legacy-1', '2026-11-09T08:05:00Z', symbols)]})
    override = warm.frozen_override(
        day=DAY, scores=raws, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=_market(),
        load_latest=lambda: warm.load_latest_pool(ops, DAY),
    )
    with pytest.raises(ValueError, match='l2_pool_mismatch'):
        override(_legacy_runtime(day='2026-11-10'), [{'symbol': s} for s in symbols])


# --- Board #743 C3 & C4 tests ---

def _canonical_sessions(n=140, end_day='2026-10-07'):
    from datetime import date, timedelta
    d = date.fromisoformat(end_day)
    out = []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return list(reversed(out))


def test_c3_rebuilds_five_session_risk_from_canonical_without_ffill_and_keeps_forbidden_buys():
    """C3: missing-price frozen history passes after canonical rebuild; insufficient per-name stays forbidden; no ffill."""
    from services.l4_dated_risk import build_dated_risk
    from services.l4_execution_evidence import measured_five_session_covariance
    from services.l4_opb_selection import MARKET_PROXY_DEFAULT

    sessions = _canonical_sessions(130, end_day=DAY)  # 129 intervals -> 25 five-session windows (>= 20)
    symbols, raws = _book()
    short_sym = symbols[-1]        # only 12 sessions (< 20 windows -> must enter forbidden_buys)
    gap_sym = symbols[-2]          # missing 10 middle sessions -> NO forward fill, reduces observed_windows
    rotc_sym = symbols[-3]         # only in finlab.rotc_price, must still be loaded

    # 1) Frozen legacy packet with big missing segment fails measured_five_session_covariance (<= 14 windows).
    frozen_payloads = [
        {'symbol': s, 'prices': [{'date': d, 'adj_close': (100.0 + i * 0.2) if i >= 75 else None}
                                 for i, d in enumerate(sessions)]}
        for s in symbols
    ]
    frozen_packet = build_dated_risk(frozen_payloads, signal_date=DAY, lookback=129)
    with pytest.raises(ValueError, match='l4_measured_risk_per_name_windows_insufficient'):
        measured_five_session_covariance(frozen_packet, sorted(symbols), 20)

    # 2) Current canonical D1 fixture has full history for most symbols, short history for short_sym,
    #    explicit gap for gap_sym (indices 40..49 missing), rotc_price for rotc_sym.
    gap_indices = set(range(40, 50))
    rng = np.random.default_rng(743)
    base_prices = {s: 100.0 * np.cumprod(1.0 + rng.normal(0.0005, 0.015, size=len(sessions))) for s in symbols}

    def market_q(sql, params):
        if sql.startswith('SELECT date FROM canonical_market_daily'):
            assert params[0] == MARKET_PROXY_DEFAULT
            return [{'date': d} for d in reversed(sessions) if d <= params[1]][:params[2]]
        if 'finlab.rotc_price' in sql:
            chunk, start_d, end_d = params[:-2], params[-2], params[-1]
            rows = []
            for s in chunk:
                for i, d in enumerate(sessions):
                    if not (start_d <= d <= end_d):
                        continue
                    if s == short_sym and i < len(sessions) - 12:
                        continue
                    if s == gap_sym and i in gap_indices:
                        continue
                    src = 'finlab.rotc_price' if s == rotc_sym else 'finlab.price'
                    rows.append({'stock_id': s, 'date': d, 'source': src, 'adj_close': float(base_prices[s][i])})
                    # Also emit a lower-priority rotc_price with a bad value for a finlab.price symbol to verify priority.
                    if s == symbols[0]:
                        rows.append({'stock_id': s, 'date': d, 'source': 'finlab.rotc_price', 'adj_close': 99999.0})
            return rows
        # Volume + adj_close query for liquidity & extreme-vol warm-start
        return [{'stock_id': s, 'date': d, 'volume': 1e6, 'close': 100.0, 'adj_close': float(base_prices[s][i])}
                for s in params[:-2] for i, d in enumerate(sessions[-20:], start=len(sessions) - 20)]

    runtime = {
        'signal_date': DAY,
        'l3_identity': {'cohort_id': 'old'},
        'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
        'account': {'holdings': []},
        'predictions': {},
    }
    ov = warm.frozen_override(
        day=DAY, scores=raws, pool=_pool(symbols), ensemble=_ensemble(),
        l3_identity={**IDENTITY, 'cohort_id': 'c1'}, curve=_curve(),
        ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=market_q,
        risk_lookback=129, minimum_covariance_windows=20, market_proxy=MARKET_PROXY_DEFAULT,
    )
    out, _ = ov(deepcopy(runtime), [{'symbol': s} for s in symbols])
    ev = out['five_session_risk_evidence']
    assert ov.risk_source == warm.WARM_RISK_SOURCE
    assert ov.risk_evidence_checksum == ev['checksum']
    assert ev['minimum_windows'] == 20 and ev['signal_date'] == DAY
    # Per-name insufficient symbol still lands in forbidden_buys.
    assert short_sym in ev['forbidden_buys']
    assert symbols[0] not in ev['forbidden_buys']
    assert rotc_sym not in ev['forbidden_buys']
    # Gap symbol MUST NOT be forward-filled: its missing 10 sessions knock out >= 2 five-session windows!
    assert ev['coverage'][gap_sym]['missing_windows'] >= 2
    assert ev['coverage'][gap_sym]['observed_windows'] <= ev['total_windows'] - 2
    # Also verify raw payloads contain explicit None across the gap (kills any ffill mutation!).
    payloads = warm.load_canonical_risk_payloads(market_q, [gap_sym], day=DAY, lookback=129)
    gap_bars = {b['date']: b['adj_close'] for b in payloads[0]['prices']}
    for idx in gap_indices:
        assert gap_bars[sessions[idx]] is None, 'missing canonical dates must stay None (no forward fill)'


def test_c3_canonical_risk_sql_uses_pk_search_no_scan():
    """C3 D1 gate: both canonical_market_daily queries use PK/index SEARCH (zero SCAN) on real market DDL."""
    import sqlite3
    from pathlib import Path
    from services.l4_opb_selection import MARKET_PROXY_DEFAULT

    ddl_path = Path(__file__).resolve().parents[2] / 'worker' / 'domain-migrations' / 'market' / '0002_runtime_owned_tables.sql'
    script = ddl_path.read_text()
    stmts = [s for s in script.split(';') if 'canonical_market_daily' in s and 'CREATE' in s]
    assert stmts, 'canonical_market_daily DDL missing'
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.executescript(';'.join(stmts) + ';')

    sessions = _canonical_sessions(30, end_day=DAY)
    with db:
        for d in sessions:
            db.execute("INSERT INTO canonical_market_daily(stock_id,date,source,adj_close,lineage_json,as_of_date) VALUES(?,?,?,?,?,?)",
                       (MARKET_PROXY_DEFAULT, d, 'finlab.price', 100.0, '{}', d))
            db.execute("INSERT INTO canonical_market_daily(stock_id,date,source,adj_close,lineage_json,as_of_date) VALUES(?,?,?,?,?,?)",
                       ('2330', d, 'finlab.price', 500.0, '{}', d))

    plans = []

    def explaining_query(sql, params):
        plan = ' '.join(r['detail'] for r in db.execute('EXPLAIN QUERY PLAN ' + sql, list(params)).fetchall())
        plans.append((sql, plan))
        assert 'SCAN' not in plan, f'table scan forbidden: {plan} for {sql}'
        assert 'SEARCH canonical_market_daily' in plan, plan
        return [dict(r) for r in db.execute(sql, list(params)).fetchall()]

    payloads = warm.load_canonical_risk_payloads(explaining_query, ['2330'], day=DAY, lookback=25)
    assert len(plans) == 2 and len(payloads) == 1 and len(payloads[0]['prices']) == 26
    pool_payloads = warm.load_pool_volumes(explaining_query, ['2330'], day=DAY)
    assert len(plans) == 3 and len(pool_payloads) == 1 and len(pool_payloads[0]['prices']) == 30
    assert pool_payloads[0]['prices'][-1]['adj_close'] == 500.0


def test_c4_fold_guard_uses_manifest_label_known_max_and_falls_back_fail_closed():
    """C4: manifest train_label_known_max < day passes on test_start; missing field or wrong purge_method falls back and rejects."""
    table = _table()
    calendar = sorted(table['calendar_index'], key=table['calendar_index'].get)
    train_end = calendar[29]
    day = calendar[30]  # immediately after train_end: old train_end + horizon(5) rejects it!

    # 1) Attested manifest window with train_label_known_max == train_end < day -> PASSES.
    attested_window = {
        'window_id': 5,
        'train_range': [calendar[0], train_end],
        'test_range': [day, calendar[35]],
        'families': {
            'ExtraTrees': {'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date'},
            'TabM': {'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date'},
        },
    }
    extracted = warm.extract_window_label_known_max(attested_window)
    assert extracted == train_end
    warm.fold_trained_before(
        {'w5': {'train_end': train_end, 'test_start': day, 'test_end': calendar[35],
                'train_label_known_max': extracted, 'purge_method': 'actual_label_known_date',
                'label_known_attested': True}},
        ['w5'], day, table,
    )
    # Actual known == day still fails closed (< day is strict).
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(
            {'w5': {'train_end': train_end, 'test_start': day, 'test_end': calendar[35],
                    'train_label_known_max': day, 'purge_method': 'actual_label_known_date',
                    'label_known_attested': True}},
            ['w5'], day, table,
        )

    # 2) Missing field on ANY family -> extract returns None -> fallback to train_end + horizon -> REJECTS `day`.
    missing_field = deepcopy(attested_window)
    missing_field['families']['TabM'].pop('train_label_known_max')
    assert warm.extract_window_label_known_max(missing_field) is None

    # 3) Non-actual purge_method on ANY family -> extract returns None -> fallback -> REJECTS `day`.
    bad_purge = deepcopy(attested_window)
    bad_purge['families']['TabM']['purge_method'] = 'naive_embargo'
    assert warm.extract_window_label_known_max(bad_purge) is None

    fallback_windows = {
        'w5': {'train_end': train_end, 'test_start': day, 'test_end': calendar[35],
               'train_label_known_max': None, 'purge_method': None, 'label_known_attested': False},
    }
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(fallback_windows, ['w5'], day, table)
    # Even if train_label_known_max is populated without valid purge_method/attestation -> fallback rejects!
    unattested_windows = {
        'w5': {'train_end': train_end, 'test_start': day, 'test_end': calendar[35],
               'train_label_known_max': train_end, 'purge_method': 'unverified', 'label_known_attested': False},
    }
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(unattested_windows, ['w5'], day, table)

    # 4) Production manifest shape (cross-sectional + sequence/NF families) extracts max cleanly,
    #    and fails closed if any cross-sectional family drops purge_method or sequence family sets refit_inside_test=True.
    prod_window = {
        'window_id': 5,
        'train_range': [calendar[0], train_end],
        'test_range': [day, calendar[35]],
        'tree_result': {'artifact_registrations': {
            'ExtraTrees': {'metadata': {'validation_split': {'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date'}}},
            'LightGBM': {'metadata': {'validation_split': {'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date'}}},
        }},
        'TabM_result': {'oof_artifact': {'split_metadata': {'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date'}}},
        'GNN_result': {'oof_artifact': {'split_metadata': {'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date'}}},
        'ALSTM_result': {'oof_artifact': {'split_metadata': {'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date'}}},
        'TimeXer_result': {'oof_artifact': {'split_metadata': {'training_label_known_max': train_end, 'method': 'outer_train_fixed_dense_test_purged_rank_ic', 'purge_horizon': 5, 'refit_inside_test': False}}},
        'PatchTST_result': {'oof_artifact': {'split_metadata': {'train_label_known_max': train_end, 'method': 'outer_train_fixed_dense_test_purged_rank_ic', 'purge_horizon': 5, 'refit_inside_test': False, 'nf_require_complete_horizon': True}}},
        'iTransformer_result': {'oof_artifact': {'split_metadata': {'train_label_known_max': train_end, 'method': 'outer_train_fixed_dense_test_purged_rank_ic', 'purge_horizon': 5, 'refit_inside_test': False, 'nf_require_complete_horizon': True}}},
    }
    model_set = ['ExtraTrees', 'LightGBM', 'TabM', 'GNN', 'ALSTM', 'TimeXer', 'PatchTST', 'iTransformer']
    assert warm.extract_window_label_known_max(prod_window, model_set=model_set, horizon=5) == train_end
    broken_seq = deepcopy(prod_window)
    broken_seq['TimeXer_result']['oof_artifact']['split_metadata']['refit_inside_test'] = True
    assert warm.extract_window_label_known_max(broken_seq, model_set=model_set, horizon=5) is None
    # Spec strictness (#743 r2): purge_horizon must equal horizon (not merely >= 1), and bool must not pass.
    wrong_horizon = deepcopy(prod_window)
    wrong_horizon['TimeXer_result']['oof_artifact']['split_metadata']['purge_horizon'] = 1
    assert warm.extract_window_label_known_max(wrong_horizon, model_set=model_set, horizon=5) is None
    bool_horizon = deepcopy(prod_window)
    bool_horizon['TimeXer_result']['oof_artifact']['split_metadata']['purge_horizon'] = True
    assert warm.extract_window_label_known_max(bool_horizon, model_set=model_set, horizon=1) is None
    # NF families (PatchTST, iTransformer) must additionally declare nf_require_complete_horizon=True.
    for nf_key in ('PatchTST_result', 'iTransformer_result'):
        missing_nf = deepcopy(prod_window)
        missing_nf[nf_key]['oof_artifact']['split_metadata'].pop('nf_require_complete_horizon')
        assert warm.extract_window_label_known_max(missing_nf, model_set=model_set, horizon=5) is None
        false_nf = deepcopy(prod_window)
        false_nf[nf_key]['oof_artifact']['split_metadata']['nf_require_complete_horizon'] = False
        assert warm.extract_window_label_known_max(false_nf, model_set=model_set, horizon=5) is None
    broken_cs = deepcopy(prod_window)
    broken_cs['TabM_result']['oof_artifact']['split_metadata']['purge_method'] = 'none'
    assert warm.extract_window_label_known_max(broken_cs, model_set=model_set, horizon=5) is None


def test_c4_challenger_oof_checks_attestation_and_fail_closed_guards(monkeypatch):
    """#743 CR r3 必修 1 (kills M10, M14-M17): load_warm_inputs verifies oof_checks SHA/leakage/manifest/roster and takes max."""
    import hashlib
    import polars as pl
    from services.alpha_model_roster import R33_CHALLENGER_BASE

    table = _table()
    calendar = sorted(table['calendar_index'], key=table['calendar_index'].get)
    train_end = calendar[29]
    day = calendar[30]  # immediately after train_end: fallback train_end + horizon(5) rejects it
    challenger = sorted(R33_CHALLENGER_BASE)[0]
    roster = ['ExtraTrees', 'ALSTM', challenger]
    manifest_sha = 'm' * 64

    manifest = {
        'manifest_checksum': manifest_sha,
        'model_set': ['ExtraTrees', 'ALSTM'],
        'windows': [{
            'window_id': 5,
            'train_range': [calendar[0], train_end],
            'test_range': [day, calendar[35]],
            'tree_result': {'artifact_registrations': {
                'ExtraTrees': {'metadata': {'validation_split': {
                    'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date',
                }}},
            }},
            'ALSTM_result': {'oof_artifact': {'split_metadata': {
                'train_label_known_max': train_end, 'purge_method': 'actual_label_known_date',
            }}},
        }],
    }
    oof_df = pl.DataFrame([
        {'prediction_date': day, 'symbol': '2330', 'model_name': m, 'raw_score': 0.5, 'fold_id': 'w5'}
        for m in roster
    ])

    monkeypatch.setattr('services.r33_crossfit_serving.load_bundle_inputs',
                        lambda bundle, *, bucket, ops_query: ({'model_order': list(roster), 'variant': 'v1'}, oof_df, {}))
    monkeypatch.setattr('services.r33_calibration_job.pool_score_table',
                        lambda oof, pool_by_date, *, models, variant: table)
    monkeypatch.setattr('services.active8_oof_cohort_materializer.load_verified_oof_manifest',
                        lambda path, *, bucket, require_formal_lineage=True: (manifest, {}))

    def run_load(report_obj, *, override_sha=None):
        raw = json.dumps(report_obj).encode('utf-8')
        sha = hashlib.sha256(raw).hexdigest() if override_sha is None else override_sha

        class FakeBucket:
            def blob(self, name):
                assert name == 'r33/c1/oof_checks.json'
                return type('B', (), {'download_as_bytes': lambda self: raw})()

        bundle = {
            'manifest_path': 'r33/c1/oof_manifest.json',
            'oof_checks': {'path': 'r33/c1/oof_checks.json', 'checksum': sha},
        }
        return warm.load_warm_inputs(bundle, bucket=FakeBucket(), ops_query=None)

    base_report = {
        'manifest_checksum': manifest_sha,
        'result': {'checks': {'leakage': {'passed': True}}},
        'fold_receipts': [{
            'fold_id': 'w5',
            'per_model': {'ExtraTrees': train_end, 'ALSTM': train_end, challenger: train_end},
        }],
    }

    # 1) Valid attestation: challenger <= train_end < day -> attested and fold_trained_before passes on `day`.
    ok = run_load(base_report)
    assert ok['windows']['w5']['label_known_attested'] is True
    assert ok['windows']['w5']['train_label_known_max'] == train_end
    warm.fold_trained_before(ok['windows'], ['w5'], day, table)

    # 2) M10: challenger per_model date >= day -> max(manifest_known, challenger_known) == day -> REJECTED!
    leaky_challenger = deepcopy(base_report)
    leaky_challenger['fold_receipts'][0]['per_model'][challenger] = day
    out_leaky = run_load(leaky_challenger)
    assert out_leaky['windows']['w5']['train_label_known_max'] == day
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(out_leaky['windows'], ['w5'], day, table)

    # 3) M14: oof_checks SHA-256 mismatch -> fail-closed fallback (label_known_attested=False -> REJECTED).
    out_bad_sha = run_load(base_report, override_sha='0' * 64)
    assert out_bad_sha['windows']['w5']['label_known_attested'] is False
    assert out_bad_sha['windows']['w5']['train_label_known_max'] is None
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(out_bad_sha['windows'], ['w5'], day, table)

    # 4) M15: leakage.passed is not True -> fail-closed fallback -> REJECTED.
    bad_leakage = deepcopy(base_report)
    bad_leakage['result']['checks']['leakage']['passed'] = False
    out_bad_leak = run_load(bad_leakage)
    assert out_bad_leak['windows']['w5']['label_known_attested'] is False
    assert out_bad_leak['windows']['w5']['train_label_known_max'] is None
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(out_bad_leak['windows'], ['w5'], day, table)

    # 5) M16: manifest_checksum mismatch -> fail-closed fallback -> REJECTED.
    bad_manifest = deepcopy(base_report)
    bad_manifest['manifest_checksum'] = 'x' * 64
    out_bad_mf = run_load(bad_manifest)
    assert out_bad_mf['windows']['w5']['label_known_attested'] is False
    assert out_bad_mf['windows']['w5']['train_label_known_max'] is None
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(out_bad_mf['windows'], ['w5'], day, table)

    # 6) M17: roster missing one model in per_model -> fail-closed fallback -> REJECTED.
    missing_model = deepcopy(base_report)
    missing_model['fold_receipts'][0]['per_model'].pop(challenger)
    out_missing = run_load(missing_model)
    assert out_missing['windows']['w5']['label_known_attested'] is False
    assert out_missing['windows']['w5']['train_label_known_max'] is None
    with pytest.raises(ValueError, match='fold_labels_not_before_day'):
        warm.fold_trained_before(out_missing['windows'], ['w5'], day, table)

