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


def _market(volumes=None, sessions=20):
    """canonical_market_daily volume reads: `volumes` per symbol (default 1e6 shares every session)."""
    days = [f'2026-10-{d:02d}' for d in range(10, 10 + sessions - 1)] + [DAY]
    calls = []

    def query(sql, params):
        calls.append((sql, list(params)))
        assert 'canonical_market_daily' in sql and "source='finlab.price'" in sql and params[-1] == DAY
        return [{'stock_id': s, 'date': d, 'volume': (volumes or {}).get(s, 1e6)}
                for s in params[:-2] for d in days if (volumes or {}).get(s, 1e6) is not None]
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
    # the new L3, the same judgment as live applies: the new gate's labels run past the day, so
    # every extreme-vol name is skipped; other names keep their frozen overlay.
    symbols, raws = _book()
    runtime = {'signal_date': DAY, 'l3_identity': {'cohort_id': 'old'},
               'r33_rank_pool': {'screener_run_id': 'run-1', 'pool_membership_sha256': 'p' * 64},
               'account': {'holdings': []}, 'predictions': {}}
    frozen = [_overlay_row(symbols[0]), _overlay_row(symbols[1], level='normal'),
              _overlay_row(symbols[2], level='high', liquidity='thin')]
    out, recommendations = warm.frozen_override(
        day=DAY, scores=raws, pool=_pool(symbols), ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, alpha_policy={},
        round_trip_cost=0.00585, market_query=_market())(deepcopy(runtime), deepcopy(frozen))
    extreme = recommendations[0]['alpha_context']['risk_overlay']
    assert extreme['skip'] is True and extreme['extreme_vol_admission']['status'].startswith('blocked_gate_')
    # Equal volumes: every name is at the pool median, so liquidity admits all and the rest keep
    # their frozen overlay (plus the liquidity record).
    for row, before in zip(recommendations[1:], frozen[1:]):
        overlay = dict(row['alpha_context']['risk_overlay'])
        assert overlay.pop('liquidity_gate')['status'] == 'admitted'
        assert overlay == before['alpha_context']['risk_overlay']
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
    payloads = [{'symbol': s, 'prices': [{'date': d, 'close': c, 'high': c * 1.01, 'low': c * 0.99, 'volume': v}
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


def _canonical_market_db(symbols, trading_days, *, prices_by_symbol, source_by_symbol=None):
    """In-memory SQLite using real canonical_market_daily PK(stock_id, date, source) schema."""
    import sqlite3
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.execute(
        'CREATE TABLE canonical_market_daily ('
        'stock_id TEXT NOT NULL, date TEXT NOT NULL, source TEXT NOT NULL, '
        'volume REAL, adj_close REAL, PRIMARY KEY(stock_id, date, source))'
    )
    for s in symbols:
        src = (source_by_symbol or {}).get(s, 'finlab.price')
        for d in trading_days:
            val = prices_by_symbol[s].get(d)
            if val is not None:
                db.execute('INSERT INTO canonical_market_daily VALUES(?,?,?,?,?)', [s, d, src, 5000.0, float(val)])
    return db


def test_743_c3_canonical_risk_rebuild_passes_forbids_short_names_no_ffill_and_uses_index():
    """#743 C3: rebuilds 5-session risk evidence from D1 canonical (finlab.price > rotc_price),
    keeps per-name insufficient symbols in forbidden_buys, never forward-fills gaps, and uses PK SEARCH."""
    from datetime import date, timedelta
    import sqlite3
    # Build 120 trading days (119 intervals -> 23 non-overlapping 5-session windows; threshold=20).
    start = date(2026, 4, 1)
    days = []
    cur = start
    while len(days) < 120:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    sig_day = days[-1]
    symbols = ['2330', '2317', '2454', '3008']
    rng = np.random.default_rng(743)
    prices = {}
    for s in symbols:
        p = 100.0
        series = {}
        for d in days:
            p = round(p * (1.0 + float(rng.normal(0.0005, 0.01))), 4)
            series[d] = p
        prices[s] = series
    # '3008' has an interior gap of 25 sessions (breaks 5+ five-session windows -> <20 valid windows).
    # Without ffill: observed_windows < 20 -> MUST be in forbidden_buys!
    # With ffill (mutation): every window would become valid and '3008' would leave forbidden_buys.
    for d in days[40:65]:
        prices['3008'].pop(d)
    # '2454' comes only from finlab.rotc_price, while '2330' has both finlab.price and a bogus finlab.rotc_price.
    db = _canonical_market_db(
        symbols, days, prices_by_symbol=prices,
        source_by_symbol={'2454': 'finlab.rotc_price'},
    )
    db.execute('INSERT INTO canonical_market_daily VALUES(?,?,?,?,?)', ['2330', sig_day, 'finlab.rotc_price', 5000.0, 999999.0])

    def query(sql, params):
        return [dict(r) for r in db.execute(sql, params).fetchall()]

    # 1) Verify SQL EXPLAIN uses PK autoindex SEARCH, zero SCAN.
    plan_proxy = db.execute(
        "EXPLAIN QUERY PLAN SELECT date FROM canonical_market_daily "
        "WHERE stock_id=? AND source='finlab.price' AND date<=? ORDER BY date DESC LIMIT ?",
        ['2330', sig_day, 120],
    ).fetchall()
    plan_batch = db.execute(
        "EXPLAIN QUERY PLAN SELECT stock_id, date, adj_close, source FROM canonical_market_daily "
        "WHERE stock_id IN (?,?) AND date>=? AND date<=? "
        "AND source IN ('finlab.price','finlab.rotc_price') ORDER BY stock_id, date, source",
        ['2330', '2317', days[0], sig_day],
    ).fetchall()
    for plan_rows in (plan_proxy, plan_batch):
        details = ' '.join(str(r['detail']) for r in plan_rows)
        assert 'SEARCH canonical_market_daily' in details and 'SCAN' not in details, details

    # 2) Rebuild risk evidence directly (minimum_windows=20).
    ev = warm.rebuild_five_session_risk_evidence(
        query, symbols=symbols, day=sig_day, lookback=119, minimum_windows=20, proxy_symbol='2330',
    )
    assert ev['schema_version'] == 'l4-measured-horizon-covariance-v1'
    assert ev['signal_date'] == sig_day
    assert ev['coverage']['2330']['new_buys_allowed'] is True
    assert ev['coverage']['2317']['new_buys_allowed'] is True
    assert ev['coverage']['2454']['new_buys_allowed'] is True  # rotc_price fallback works
    assert ev['coverage']['3008']['new_buys_allowed'] is False  # gap NOT forward-filled!
    assert ev['coverage']['3008']['observed_windows'] < 20
    assert ev['forbidden_buys'] == ['3008']
    assert len(ev['incomplete_windows']) > 0

    # 3) Verify finlab.price won over bogus finlab.rotc_price on '2330'.
    ev_without_rotc_2330 = warm.rebuild_five_session_risk_evidence(
        lambda sql, params: [r for r in query(sql, params) if not (r.get('stock_id') == '2330' and r.get('source') == 'finlab.rotc_price')],
        symbols=symbols, day=sig_day, lookback=119, minimum_windows=20, proxy_symbol='2330',
    )
    assert ev['checksum'] == ev_without_rotc_2330['checksum']

    # 4) frozen_override.apply() injects runtime['five_session_risk_evidence'] and records provenance.
    raws = {s: {m: 0.1 * (i + 1) for i, m in enumerate(MODELS)} for s in symbols}
    ops = _ops_query_from_runs({sig_day: [('run-legacy-c3', f'{sig_day}T08:05:00Z', symbols)]})
    override = warm.frozen_override(
        day=sig_day, scores=raws, ensemble=_ensemble(), l3_identity={**IDENTITY, 'cohort_id': 'c1'},
        curve=_curve(), ehat_receipt={'estimator': warm.EHAT_SOURCE}, market_query=query,
        load_latest=lambda: warm.load_latest_pool(ops, sig_day),
        minimum_covariance_windows=20, return_history_lookback=119, risk_proxy_symbol='2330',
    )
    out_runtime, _ = override(_legacy_runtime(day=sig_day), [{'symbol': s} for s in symbols])
    assert out_runtime['five_session_risk_evidence']['checksum'] == ev['checksum']
    assert override.risk_source == warm.WARM_RISK_SOURCE
    assert override.risk_evidence_checksum == ev['checksum']
    assert out_runtime['five_session_risk_evidence']['forbidden_buys'] == ['3008']


def test_743_c4_fold_guard_uses_manifest_train_label_known_max_and_falls_back_fail_closed():
    """#743 C4: uses manifest train_label_known_max < day when all families attest explicit purging;
    falls back fail-closed to train_end + horizon when any family lacks the field or purge_method differs."""
    calendar = [f'2026-09-{d:02d}' for d in range(15, 25)] + [f'2026-10-{d:02d}' for d in range(1, 10)]
    table = {'calendar_index': {d: i for i, d in enumerate(calendar)}, 'horizon': 5}
    train_end = '2026-09-23'
    test_day = '2026-09-24'  # train_end + 5 sessions would be 2026-10-05 > 2026-09-24!

    # 1) Manifest with all 7 families properly attested -> extracts '2026-09-23', passes for 2026-09-24.
    model_set = ['LightGBM', 'ExtraTrees', 'TabM', 'GNN', 'TimeXer', 'PatchTST', 'iTransformer', 'ALSTM']
    attested_window = {
        'window_id': 5, 'train_range': ['2021-08-18', train_end], 'test_range': [test_day, '2026-10-09'],
        'tree_result': {'artifact_registrations': {
            m: {'metadata': {'validation_split': {'purge_method': 'actual_label_known_date', 'train_label_known_max': train_end}}}
            for m in ('LightGBM', 'ExtraTrees')
        }},
        'TabM_result': {'oof_artifact': {'split_metadata': {'purge_method': 'actual_label_known_date', 'train_label_known_max': train_end}}},
        'GNN_result': {'oof_artifact': {'split_metadata': {'purge_method': 'actual_label_known_date', 'train_label_known_max': train_end}}},
        'ALSTM_result': {'oof_artifact': {'split_metadata': {'purge_method': 'actual_label_known_date', 'train_label_known_max': train_end}}},
        'TimeXer_result': {'oof_artifact': {'split_metadata': {
            'method': 'outer_train_fixed_dense_test_purged_rank_ic', 'purge_horizon': 5, 'refit_inside_test': False,
            'training_label_known_max': train_end,
        }}},
        'PatchTST_result': {'oof_artifact': {'split_metadata': {
            'method': 'outer_train_fixed_dense_test_purged_rank_ic', 'purge_horizon': 5, 'refit_inside_test': False,
            'nf_require_complete_horizon': True, 'train_label_known_max': train_end,
        }}},
        'iTransformer_result': {'oof_artifact': {'split_metadata': {
            'method': 'outer_train_fixed_dense_test_purged_rank_ic', 'purge_horizon': 5, 'refit_inside_test': False,
            'nf_require_complete_horizon': True, 'train_label_known_max': train_end,
        }}},
    }
    known_max = warm._window_label_known_max(attested_window, model_set=model_set)
    assert known_max == train_end
    windows = {'w5': {'train_end': train_end, 'test_start': test_day, 'test_end': '2026-10-09', 'train_label_known_max': known_max}}
    # Passes on 2026-09-24 (train_label_known_max 09-23 < 09-24)
    warm.fold_trained_before(windows, ['w5'], test_day, table)
    # Rejects when train_label_known_max >= day
    with pytest.raises(ValueError, match='l4_opb_warm_start_fold_labels_not_before_day:w5'):
        warm.fold_trained_before(windows, ['w5'], train_end, table)

    # 2) Missing field on ANY family -> returns None -> fold_trained_before falls back to train_end + horizon and REJECTS 09-24!
    missing_tabm = deepcopy(attested_window)
    del missing_tabm['TabM_result']['oof_artifact']['split_metadata']['train_label_known_max']
    assert warm._window_label_known_max(missing_tabm, model_set=model_set) is None

    # 3) Wrong purge_method ('observed_date_horizon_approximation') -> returns None -> fallback rejects 09-24!
    bad_purge = deepcopy(attested_window)
    bad_purge['GNN_result']['oof_artifact']['split_metadata']['purge_method'] = 'observed_date_horizon_approximation'
    assert warm._window_label_known_max(bad_purge, model_set=model_set) is None

    # 4) Fallback check directly in fold_trained_before (kills mutation removing fallback!).
    fallback_windows = {'w5': {'train_end': train_end, 'test_start': test_day, 'test_end': '2026-10-09'}}
    with pytest.raises(ValueError, match='l4_opb_warm_start_fold_labels_not_before_day:w5'):
        warm.fold_trained_before(fallback_windows, ['w5'], test_day, table)
    # Still passes once index[day] > index[train_end] + horizon
    warm.fold_trained_before(fallback_windows, ['w5'], '2026-10-06', table)
