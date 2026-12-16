"""board#673: the held-risk D1 read degrades to the sealed capture on transient D1 failure.

- Live held-risk prices come from the capture by symbol, so a transient CORE/MARKET D1 failure
  keeps the plan bit-identical and only raises an operator alert.
- Placeholders keep every held symbol: a capture without that column still fails closed.
- Non-transient errors (bad SQL, identity missing, code bugs) still stop the pipeline.
- The status is read back from the sealed context, so a saved-context resume reports it too.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import date, timedelta
import json
from types import SimpleNamespace

import numpy as np
import pytest

import graphs.daily_pipeline_v2 as graph
import pipeline_job_main
from services import (
    domain_stock_read_models,
    l4_distribution_context,
    l4_opb_arm_replay,
    l4_risk_history,
    paired_nav_collection,
    paired_nav_execution_environment,
    paired_nav_recommendation_path,
    payload_builder,
    recommendation_source_context,
    trading_config_loader,
)
from services.l4_distribution_runtime import run
from services.l4_opb_selection import POLICY_SCHEMA as POLICY_V2
from services.paired_nav_collection import capture_allocator_return_history, replay_allocator_return_history
from services.recommendation_service import apply_sparse_tangent_allocation
from hmm_test_support import certified_contract as _hmm_contract
from test_l4_distribution_runtime import IDENTITY, fixture

DAY = '2026-09-11'
TRANSIENT = 'D1 request failed: HTTP 503: SELECT id FROM stocks https://api.example/accounts/x'


def _days(n, end=DAY):
    d, out = date.fromisoformat(end), []
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d -= timedelta(days=1)
    return out[::-1]


def _payloads(symbols=('A', 'B', 'C'), n=61, seed=7):
    rng = np.random.default_rng(seed)
    days = _days(n)
    out = {}
    for s in symbols:
        price, bars = 100.0, []
        for d in days:
            price = round(price * (1 + float(rng.normal(0, .01))), 6)
            bars.append({'date': d, 'adj_close': price})
        out[s] = bars
    return out


CAPTURE = _payloads(('A', 'B', 'C', 'H'))


def _canonical(*, capture=CAPTURE):
    """Mirror _load_capture_risk_payloads: prices by symbol from the capture, never the D1 payload."""
    def load(*, payloads, held_payloads, signal_date, lookback, capture_source=None):
        days = [bar['date'] for bar in next(iter(capture.values()))]
        return [{'symbol': p['symbol'], 'stock_id': p.get('stock_id'),
                 'prices': deepcopy(capture[p['symbol']]) if p['symbol'] in capture
                 else [{'date': d, 'adj_close': None} for d in days],
                 'source': 'market.canonical_market_daily.adj_close', 'as_of_date': signal_date,
                 'role': 'canonical_risk_only', 'legacy_price_fallback': False}
                for p in [*payloads, *held_payloads]]
    return load


def _d1(monkeypatch, core=None, market=None):
    monkeypatch.setattr(domain_stock_read_models, 'CORE_D1_CLIENT', SimpleNamespace(query=core or (
        lambda *a, **kw: [{'id': 9, 'symbol': 'H', 'sector': 'X', 'market': 'TSE', 'delisted_date': None}])))
    monkeypatch.setattr(payload_builder, 'MARKET_D1_CLIENT', SimpleNamespace(query=market or (
        lambda *a, **kw: [{'stock_id': 9, 'date': b['date'], 'open': 1, 'high': 1, 'low': 1, 'close': b['adj_close'],
                           'volume': 1, 'adj_close': b['adj_close'], 'avg_price': 1} for b in CAPTURE['H']])))


def _raise(exc):
    def boom(*a, **kw):
        raise exc
    return boom


ROWS = [{'symbol': s, 'stock_id': i, 'prices': p} for i, (s, p) in enumerate(_payloads().items(), 1)]
HOLDINGS = [{'symbol': 'A', 'market_value': 50000}, {'symbol': 'H', 'market_value': 100000}]


def _held(**kw):
    return graph._load_held_risk_payloads_or_placeholders(holdings=HOLDINGS, payloads=ROWS, signal_date=DAY,
                                                          lookback=60, **kw)


@pytest.mark.parametrize('message,code', [
    (TRANSIENT, 'http_503'),
    ('D1 request failed: network error: ConnectTimeout https://api.example', 'network_error'),
    ("D1 request unsuccessful: [{'message': 'D1 DB is overloaded. Requests queued for too long.'}]", 'overloaded'),
])
def test_transient_d1_failure_returns_placeholders_without_provider_text(monkeypatch, message, code):
    _d1(monkeypatch, core=_raise(RuntimeError(message)))
    held = _held()
    assert held == [{'symbol': 'H', 'stock_id': None, 'prices': [], 'source': 'market.stock_prices.adj_close',
                     'as_of_date': DAY, 'role': 'held_only_risk_not_l3_candidate', 'load_error': code}]
    assert 'api.example' not in json.dumps(held) and 'SELECT' not in json.dumps(held)


def test_market_price_read_failure_also_degrades(monkeypatch):
    _d1(monkeypatch, market=_raise(RuntimeError('D1 request failed: HTTP 502: bad gateway')))
    assert [p['load_error'] for p in _held()] == ['http_502']


@pytest.mark.parametrize('exc', [
    RuntimeError('D1 request failed: HTTP 400: no such column: sector'),
    RuntimeError('D1 request failed: HTTP 401: unauthorized'),
    TypeError('bug'),
    KeyError('symbol'),
])
def test_non_transient_errors_still_stop(monkeypatch, exc):
    _d1(monkeypatch, core=_raise(exc))
    with pytest.raises(type(exc)):
        _held()


def test_identity_missing_still_stops(monkeypatch):
    _d1(monkeypatch, core=lambda *a, **kw: [])
    with pytest.raises(ValueError, match='l4_risk_held_identity_missing'):
        _held()


def test_success_is_unchanged_and_no_held_outside_pool_reads_nothing(monkeypatch):
    _d1(monkeypatch)
    assert _held() == l4_risk_history.load_held_risk_payloads(holdings=HOLDINGS, payloads=ROWS,
                                                               signal_date=DAY, lookback=60)
    _d1(monkeypatch, core=_raise(AssertionError('no D1 read')), market=_raise(AssertionError('no D1 read')))
    assert graph._load_held_risk_payloads_or_placeholders(holdings=[{'symbol': 'A'}], payloads=ROWS,
                                                          signal_date=DAY, lookback=60) == []


def _context(monkeypatch, *, fail, capture=CAPTURE):
    _d1(monkeypatch, core=_raise(RuntimeError(TRANSIENT)) if fail else None)
    held = _held()
    canonical = _canonical(capture=capture)(payloads=ROWS, held_payloads=held, signal_date=DAY, lookback=60)
    return capture_allocator_return_history(payloads=ROWS, signal_date=DAY, held_payloads=held,
                                            canonical_risk_payloads=canonical, lookback=60)


def _plan(history, base):
    rows, policy = deepcopy(base)
    policy['runtime']['account'].update(available_cash=850000, holdings=deepcopy(HOLDINGS))
    return run(rows, policy, return_history=history)[0]['_l4_portfolio_plan']


def test_degraded_context_keeps_identical_risk_and_plan_and_replays_without_d1(monkeypatch):
    ok = _context(monkeypatch, fail=False)
    failed = _context(monkeypatch, fail=True)
    assert failed['schema_version'] == 'allocator-return-history-context-v3'
    assert failed['return_history'] == ok['return_history']
    assert graph._l4_held_risk_load_status(ok) is None
    assert graph._l4_held_risk_load_status(failed) == {'status': 'd1_load_failed', 'load_error': 'http_503',
        'held_symbols': 1, 'risk_price_source': 'sealed_capture'}
    _d1(monkeypatch, core=_raise(AssertionError('replay read D1')), market=_raise(AssertionError('replay read D1')))
    assert replay_allocator_return_history(failed, payloads=ROWS, signal_date=DAY) == ok['return_history']
    base = fixture()[:2]
    assert json.dumps(_plan(failed['return_history'], base), sort_keys=True) == json.dumps(_plan(ok['return_history'], base), sort_keys=True)


def test_capture_without_held_column_still_fails_closed(monkeypatch):
    """Degrading never treats a held name as riskless: no capture prices, no plan."""
    failed = _context(monkeypatch, fail=True, capture={k: v for k, v in CAPTURE.items() if k != 'H'})
    assert failed['return_history']['coverage']['H']['observations'] == 0
    with pytest.raises(ValueError, match='l4_risk_held_observations_insufficient'):
        _plan(failed['return_history'], fixture()[:2])


BASE = fixture()[:2]  # one account observation, so plan checksums compare across runs


def _node_recommend(monkeypatch, *, core, saved=None):
    rows, policy = deepcopy(BASE)
    policy['runtime'].update(signal_date=DAY)
    policy['runtime']['account'].update(available_cash=850000, holdings=deepcopy(HOLDINGS))
    manifest = {'schema_version': graph.PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA, 'active8_ensemble': deepcopy(IDENTITY),
        'active8_action_authority': {**deepcopy(IDENTITY), 'schema_version': graph.ACTIVE8_ACTION_AUTHORITY_SCHEMA,
            'mode': graph.ACTIVE8_ACTION_MODE_PRODUCTION, 'buy_authorized': True, 'production_effect': True}}
    state = {'run_date': DAY, 'producer_run_id': 'test-card-673', 'decision_universe_frozen_at': f'{DAY}T10:00:00Z',
        'screener_recs': deepcopy(rows), 'predictions': deepcopy(policy['runtime']['predictions']),
        'payloads': deepcopy(ROWS),
        'pipeline_modal_serving_context': {'schema_version': 'pipeline-modal-serving-context-v1',
            'serving_manifest': manifest, 'serving_manifest_digest': graph._pipeline_modal_canonical_digest(manifest)}}
    if saved is not None:
        state['pipeline_allocator_history_context'] = deepcopy(saved)
    # board#134 PR-A retired v1: the node reads the risk lookback from the v2 policy in trading:config.
    # prepare_runtime_policy is stubbed below, so only policy_schema and constraints are read here.
    config = {'ranking': {'enabled': True}, 'fees': {'commission': .001, 'tax': .003},
              'l4Distribution': {'policy_schema': POLICY_V2, 'scope': 'paper', 'artifact': deepcopy(policy['artifact']),
                  'constraints': {'risk_aversion': 2.0, 'alpha_strength': 1.0, 'turnover_penalty': 0.0, 'l2_penalty': 0.0,
                                  'return_history_lookback_sessions': 252, 'cost_objective': 'entry_round_trip_v1'}}}
    monkeypatch.setattr(graph, 'kv_client', SimpleNamespace(get_json=lambda key, **kw: 1.0 if key == 'ml:persona_score_weight' else {}))
    monkeypatch.setattr(graph, '_resolve_runtime_regime_contract',
        lambda *a, **kw: _hmm_contract(DAY, alpha_regime='bull', regime_surface={'bull': 1.0}))
    monkeypatch.setattr(trading_config_loader, 'load_merged_trading_config_with_contract',
        lambda: SimpleNamespace(config=deepcopy(config), contract=SimpleNamespace(degraded=False, malformed=False)))
    monkeypatch.setattr(recommendation_source_context, 'capture_recommendation_sources', lambda **kw: {'formal': {
        'pit_sector_alpha_by_symbol': {}, 'sector_load_error': None, 'fundamental_quality_by_symbol': {}}})
    monkeypatch.setattr(paired_nav_recommendation_path, 'run_and_capture_recommendation_path', lambda **kw: (
        {'recommendations': deepcopy(rows), 'sell_count': 0, 'filter_stage_diagnostics': {}, 'layer2_symbols': [],
         'layer2_count': 0, 'core_family_target_size': len(rows)}, {'status': 'recommendation_context_captured'}))
    monkeypatch.setattr(l4_opb_arm_replay, 'refresh_before_plan', lambda *a, **kw: {'status': 'skipped'})
    monkeypatch.setattr(l4_distribution_context, 'prepare_runtime_policy',
        lambda **kw: {**deepcopy(policy), '_account_rewards': []})
    monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', _canonical())
    _d1(monkeypatch, core=core)
    monkeypatch.setattr(paired_nav_execution_environment, 'capture_pipeline_execution_environment', lambda **kw: {})
    monkeypatch.setattr(graph, 'LEARNING_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: [], batch_execute=lambda *a, **kw: None))

    def allocate(**kw):
        out = apply_sparse_tangent_allocation(kw['recommendations'], ranking_config=kw['ranking_config'],
            ensemble_v2_cfg=kw['ensemble_v2_cfg'], regime_label=kw['regime_label'], regime_surface=kw['regime_surface'],
            alpha_policy=kw['alpha_policy'], return_history=kw['return_history'], opb_reward_ledger=kw['opb_reward_ledger'])
        return out, {'status': 'allocation_context_frozen', 'snapshot_id': 'f' * 64}
    monkeypatch.setattr(paired_nav_collection, 'run_and_capture_allocation', allocate)
    return asyncio.run(graph.node_recommend(state))


def test_node_recommend_degrades_with_identical_plan_and_reports_status(monkeypatch):
    ok = _node_recommend(monkeypatch, core=None)
    failed = _node_recommend(monkeypatch, core=_raise(RuntimeError(TRANSIENT)))
    assert 'l4_held_risk_load' not in ok
    assert failed['l4_held_risk_load'] == {'status': 'd1_load_failed', 'load_error': 'http_503',
        'held_symbols': 1, 'risk_price_source': 'sealed_capture'}
    assert json.dumps(failed['l4_pending_plan'], sort_keys=True) == json.dumps(ok['l4_pending_plan'], sort_keys=True)
    # Saved-context resume reads no D1 and still reports the degraded day.
    resumed = _node_recommend(monkeypatch, core=_raise(AssertionError('resume read D1')),
                              saved=failed['pipeline_allocator_history_context'])
    assert resumed['l4_held_risk_load'] == failed['l4_held_risk_load']
    terminal = graph._pipeline_terminal_result({**failed, 'metrics': {}}, run_date=DAY, elapsed=1.0)
    assert terminal['l4_held_risk_load']['status'] == 'd1_load_failed'
    assert 'l4_held_risk_load' not in graph._pipeline_terminal_result({**ok, 'metrics': {}}, run_date=DAY, elapsed=1.0)


def test_node_recommend_non_transient_d1_error_still_stops(monkeypatch):
    with pytest.raises(RuntimeError, match='HTTP 400'):
        _node_recommend(monkeypatch, core=_raise(RuntimeError('D1 request failed: HTTP 400: bad SQL')))


@pytest.mark.parametrize('held_risk', [None, {'status': 'd1_load_failed', 'load_error': 'http_503',
                                              'held_symbols': 1, 'risk_price_source': 'sealed_capture'}])
def test_pipeline_job_main_forwards_status_only_when_degraded(monkeypatch, held_risk):
    callbacks = []

    async def fake_run_pipeline_v2(*, run_date, producer_run_id):
        result = {'status': 'completed', 'metrics': {}, 'errors': []}
        if held_risk is not None:
            result['l4_held_risk_load'] = held_risk
        return result

    async def fake_callback(payload):
        callbacks.append(payload)

    async def noop(*a, **kw):
        return None

    monkeypatch.setenv('PIPELINE_RUN_DATE', DAY)
    monkeypatch.setattr(graph, 'run_pipeline_v2', fake_run_pipeline_v2)
    monkeypatch.setattr(pipeline_job_main, '_callback_worker', fake_callback)
    monkeypatch.setattr(pipeline_job_main, '_emit_subtask_callbacks', noop)
    from services import allocator_contract_guard, pipeline_progress
    monkeypatch.setattr(allocator_contract_guard, 'assert_allocator_contract_run_date', lambda *a, **kw: None)
    monkeypatch.setattr(pipeline_progress, 'report', noop)
    assert asyncio.run(pipeline_job_main._run()) == 0
    payload = callbacks[0]
    assert payload['status'] == 'success'
    if held_risk is None:
        assert 'l4_held_risk_load' not in payload and 'held_risk=' not in payload['summary']
    else:
        assert payload['l4_held_risk_load'] == held_risk
        assert 'held_risk=d1_load_failed' in payload['summary']
