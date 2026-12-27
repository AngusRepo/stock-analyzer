"""board#690: strategy_bundle held-risk D1 read degrades via the shared helper on transient errors.

- Transient CORE/MARKET D1 errors (503 / overloaded / network error / 502) in
  capture_strategy_context degrade to symbol-preserving placeholders instead of
  failing allocation_context_seal after recommend_progress('seal').
- D1-normal capture_strategy_context output stays bit-identical to the origin/main golden.
- Non-transient errors (HTTP 400, 401, identity missing, ValueError) still raise.
- Both-placeholder formal reuse vs mixed placeholder/real recapture branch selection.
- Missing held symbol column in sealed capture still fails closed
  (l4_risk_held_observations_insufficient).
- End-to-end node_recommend with a strategy_bundle candidate and transient D1 503
  freezes allocation_context and produces a bit-identical L4 plan.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest

import graphs.daily_pipeline_v2 as graph
from services import (
    l4_distribution_context,
    l4_opb_arm_replay,
    l4_risk_history,
    paired_nav_cold,
    paired_nav_collection,
    paired_nav_execution_environment,
    paired_nav_native_holdings,
    paired_nav_recommendation_path,
    paired_nav_strategy_bundle,
    recommendation_source_context,
    trading_config_loader,
)
from services.l4_opb_selection import POLICY_SCHEMA as POLICY_V2
from services.paired_nav_collection import capture_allocator_return_history
from services.paired_nav_journal import read_snapshot
from hmm_test_support import certified_contract as _hmm_contract
from test_l4_distribution_runtime import IDENTITY
from test_l4_held_risk_load_failure import (
    BASE,
    CAPTURE,
    DAY,
    HOLDINGS,
    ROWS,
    TRANSIENT,
    _canonical,
    _d1,
    _payloads,
    _plan,
    _raise,
)
from test_paired_nav_cold import Objects as ColdObjectsStub
from test_paired_nav_journal import DB

# Recorded from unmodified origin/main (4a5f99bcf) on the deterministic fixture below
# with strategy_bundle_account['observed_at'] normalized to 'FIXED_OBSERVED_AT' and
# source-hash metadata (source_identity, content_checksum) stripped from
# strategy_bundle_risk_context so unrelated allocator edits do not break this golden.
MAIN_GOLDEN_SHA256 = '163f4eaeab6560d00a516615340a881701a5ab18bcbd05f487e5d29f9afa5d81'
OVERLOADED = "D1 request unsuccessful: [{'message': 'D1 DB is overloaded. Requests queued for too long.'}]"
NETWORK_ERR = 'D1 request failed: network error: ConnectTimeout https://api.example'
CANDIDATE_CHECKSUM = 'a' * 64
_REAL_CAPTURE_STRATEGY_CONTEXT = paired_nav_strategy_bundle.capture_strategy_context


def _selection():
    return {
        'candidates': [
            {
                'artifact': {'payload_checksum': CANDIDATE_CHECKSUM},
                'strategy_bundle': {'bound': True},
            }
        ]
    }


def _account(holdings=HOLDINGS):
    return {
        'schema_version': 'l4-account-context-v1',
        'account_id': 1,
        'signal_date': DAY,
        'complete': True,
        'holdings': deepcopy(holdings),
        'fees': {'buy_cost': 0.001, 'sell_cost': 0.004},
        'risk_limits': {'name_cap': 0.25},
        'observed_at': datetime.now(timezone.utc).isoformat(),
    }


def _native_holdings(candidate_arms=('H',)):
    return {
        'definitions': {
            CANDIDATE_CHECKSUM: {
                'status': 'ready',
                'arms': {'baseline': [], 'candidate': list(candidate_arms)},
            }
        }
    }


def _stub_bundle_sources(monkeypatch, *, core=None, market=None, capture=CAPTURE,
                         account_holdings=HOLDINGS, candidate_arms=('H',)):
    _d1(monkeypatch, core=core, market=market)
    monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', _canonical(capture=capture))
    monkeypatch.setattr(
        l4_distribution_context,
        'worker_request',
        lambda *a, **kw: _account(account_holdings),
    )
    monkeypatch.setattr(
        paired_nav_native_holdings,
        'capture_native_holdings',
        lambda **kw: _native_holdings(candidate_arms),
    )


def _call_capture(*, formal_risk_context=None):
    return paired_nav_strategy_bundle.capture_strategy_context(
        selection=_selection(),
        recommendation_context={'inputs': {'payloads': deepcopy(ROWS)}},
        signal_date=DAY,
        query=None,
        writer=None,
        formal_risk_context=formal_risk_context,
        lookback=60,
    )


def _normalized_digest(result):
    normalized = deepcopy(result)
    normalized['strategy_bundle_account']['observed_at'] = 'FIXED_OBSERVED_AT'
    risk_ctx = normalized['strategy_bundle_risk_context']
    risk_ctx.pop('source_identity', None)
    risk_ctx.pop('content_checksum', None)
    raw = json.dumps(normalized, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()


def test_capture_strategy_context_d1_normal_matches_main_golden(monkeypatch):
    _stub_bundle_sources(monkeypatch)
    actual = _call_capture()
    assert _normalized_digest(actual) == MAIN_GOLDEN_SHA256
    # Also verify bit-for-bit parity with direct unmodified load_held_risk_payloads output.
    direct_held = l4_risk_history.load_held_risk_payloads(
        holdings=[{'symbol': 'A'}, {'symbol': 'H'}],
        payloads=deepcopy(ROWS),
        signal_date=DAY,
        lookback=60,
    )
    direct_canonical = _canonical()(
        payloads=deepcopy(ROWS),
        held_payloads=direct_held,
        signal_date=DAY,
        lookback=60,
    )
    direct_risk = capture_allocator_return_history(
        payloads=deepcopy(ROWS),
        signal_date=DAY,
        held_payloads=direct_held,
        canonical_risk_payloads=direct_canonical,
        lookback=60,
    )
    assert actual['strategy_bundle_risk_context'] == direct_risk


@pytest.mark.parametrize('message,code', [
    (TRANSIENT, 'http_503'),
    (OVERLOADED, 'overloaded'),
    (NETWORK_ERR, 'network_error'),
])
def test_capture_strategy_context_degrades_on_transient_d1_error_with_identical_plan(
    monkeypatch, caplog, message, code
):
    _stub_bundle_sources(monkeypatch)
    ok = _call_capture()

    _stub_bundle_sources(monkeypatch, core=_raise(RuntimeError(message)))
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger='services.l4_held_risk_degrade'):
        degraded = _call_capture()

    warnings = [
        record for record in caplog.records
        if record.name == 'services.l4_held_risk_degrade' and record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    assert warnings[0].getMessage() == f'[Pipeline V2] l4_held_risk_d1_load_failed held_symbols=1 error={code}'
    assert 'api.example' not in warnings[0].getMessage() and 'SELECT' not in warnings[0].getMessage()

    held = degraded['strategy_bundle_risk_context']['held_payloads']
    assert held == [{
        'symbol': 'H',
        'stock_id': None,
        'prices': [],
        'source': 'market.stock_prices.adj_close',
        'as_of_date': DAY,
        'role': 'held_only_risk_not_l3_candidate',
        'load_error': code,
    }]
    assert 'api.example' not in json.dumps(held) and 'SELECT' not in json.dumps(held)
    assert degraded['strategy_bundle_risk_context']['return_history'] == (
        ok['strategy_bundle_risk_context']['return_history']
    )
    assert json.dumps(
        _plan(degraded['strategy_bundle_risk_context']['return_history'], BASE),
        sort_keys=True,
    ) == json.dumps(
        _plan(ok['strategy_bundle_risk_context']['return_history'], BASE),
        sort_keys=True,
    )


def test_capture_strategy_context_preserves_all_held_symbols_across_account_and_native_arms(
    monkeypatch,
):
    capture_with_h2 = _payloads(('A', 'B', 'C', 'H', 'H2'))
    _stub_bundle_sources(
        monkeypatch,
        core=lambda *a, **kw: [
            {'id': 9, 'symbol': 'H', 'sector': 'X', 'market': 'TSE', 'delisted_date': None},
            {'id': 10, 'symbol': 'H2', 'sector': 'X', 'market': 'TSE', 'delisted_date': None},
        ],
        market=_raise(RuntimeError('D1 request failed: HTTP 502: bad gateway')),
        capture=capture_with_h2,
        candidate_arms=('H2',),
    )
    degraded = _call_capture()
    held = degraded['strategy_bundle_risk_context']['held_payloads']
    assert [p['symbol'] for p in held] == ['H', 'H2']
    assert [p['load_error'] for p in held] == ['http_502', 'http_502']


@pytest.mark.parametrize('exc', [
    RuntimeError('D1 request failed: HTTP 400: no such column: sector'),
    RuntimeError('D1 request failed: HTTP 401: unauthorized'),
    ValueError('unexpected_non_transient_value_error'),
])
def test_capture_strategy_context_reraises_non_transient_errors(monkeypatch, exc):
    _stub_bundle_sources(monkeypatch, core=_raise(exc))
    with pytest.raises(type(exc)):
        _call_capture()


def test_capture_strategy_context_reraises_identity_missing(monkeypatch):
    _stub_bundle_sources(monkeypatch, core=lambda *a, **kw: [])
    with pytest.raises(ValueError, match='l4_risk_held_identity_missing'):
        _call_capture()


def test_capture_strategy_context_reuses_formal_when_both_are_matching_placeholders(monkeypatch):
    _stub_bundle_sources(monkeypatch, core=_raise(RuntimeError(TRANSIENT)))
    formal_held = graph._load_held_risk_payloads_or_placeholders(
        holdings=HOLDINGS, payloads=ROWS, signal_date=DAY, lookback=60
    )
    formal_canonical = _canonical()(
        payloads=ROWS, held_payloads=formal_held, signal_date=DAY, lookback=60
    )
    formal_risk = capture_allocator_return_history(
        payloads=ROWS,
        signal_date=DAY,
        held_payloads=formal_held,
        canonical_risk_payloads=formal_canonical,
        lookback=60,
    )

    calls = {'replay': 0, 'canonical': 0, 'capture': 0}
    real_replay = paired_nav_collection.replay_allocator_return_history

    def spy_replay(*a, **kw):
        calls['replay'] += 1
        return real_replay(*a, **kw)

    def fail_canonical(**kw):
        calls['canonical'] += 1
        pytest.fail('matching placeholder formal risk context must not recapture canonical prices')

    def fail_capture(**kw):
        calls['capture'] += 1
        pytest.fail('matching placeholder formal risk context must not recapture return history')

    monkeypatch.setattr(paired_nav_collection, 'replay_allocator_return_history', spy_replay)
    monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', fail_canonical)
    monkeypatch.setattr(paired_nav_collection, 'capture_allocator_return_history', fail_capture)

    extra = _call_capture(formal_risk_context=formal_risk)
    assert calls == {'replay': 1, 'canonical': 0, 'capture': 0}
    assert extra['strategy_bundle_risk_context'] == formal_risk


@pytest.mark.parametrize('formal_degraded,bundle_degraded', [
    (True, False),
    (False, True),
])
def test_capture_strategy_context_recaptures_when_placeholder_and_real_differ(
    monkeypatch, formal_degraded, bundle_degraded
):
    _d1(monkeypatch, core=_raise(RuntimeError(TRANSIENT)) if formal_degraded else None)
    formal_held = graph._load_held_risk_payloads_or_placeholders(
        holdings=HOLDINGS, payloads=ROWS, signal_date=DAY, lookback=60
    )
    formal_canonical = _canonical()(
        payloads=ROWS, held_payloads=formal_held, signal_date=DAY, lookback=60
    )
    formal_risk = capture_allocator_return_history(
        payloads=ROWS,
        signal_date=DAY,
        held_payloads=formal_held,
        canonical_risk_payloads=formal_canonical,
        lookback=60,
    )

    _stub_bundle_sources(
        monkeypatch,
        core=_raise(RuntimeError(TRANSIENT)) if bundle_degraded else None,
    )
    calls = {'canonical': 0, 'capture': 0}
    replayed_contexts = []
    real_replay = paired_nav_collection.replay_allocator_return_history
    real_canonical = _canonical()
    real_capture = paired_nav_collection.capture_allocator_return_history

    def spy_replay(context, *a, **kw):
        replayed_contexts.append(context)
        return real_replay(context, *a, **kw)

    def spy_canonical(**kw):
        calls['canonical'] += 1
        return real_canonical(**kw)

    def spy_capture(**kw):
        calls['capture'] += 1
        return real_capture(**kw)

    monkeypatch.setattr(paired_nav_collection, 'replay_allocator_return_history', spy_replay)
    monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', spy_canonical)
    monkeypatch.setattr(paired_nav_collection, 'capture_allocator_return_history', spy_capture)

    extra = _call_capture(formal_risk_context=formal_risk)
    assert calls == {'canonical': 1, 'capture': 1}
    assert all(ctx is not formal_risk for ctx in replayed_contexts)
    assert extra['strategy_bundle_risk_context'] is not formal_risk
    held = extra['strategy_bundle_risk_context']['held_payloads']
    assert len(held) == 1 and held[0]['symbol'] == 'H'
    if bundle_degraded:
        assert held[0].get('load_error') == 'http_503'
    else:
        assert 'load_error' not in held[0] and len(held[0]['prices']) == 61


def test_capture_strategy_context_missing_held_column_still_fails_closed(monkeypatch):
    capture_missing_h = {k: v for k, v in CAPTURE.items() if k != 'H'}
    _stub_bundle_sources(
        monkeypatch,
        core=_raise(RuntimeError(TRANSIENT)),
        capture=capture_missing_h,
    )
    degraded = _call_capture()
    risk = degraded['strategy_bundle_risk_context']
    assert risk['held_payloads'][0]['symbol'] == 'H'
    assert risk['held_payloads'][0]['load_error'] == 'http_503'
    assert risk['return_history']['coverage']['H']['observations'] == 0
    with pytest.raises(ValueError, match='l4_risk_held_observations_insufficient'):
        _plan(risk['return_history'], BASE)


def _valid_execution_environment():
    return {
        'schema_version': 'paired-nav-execution-environment-v1',
        'execution_owner_version': 'native-paper-v1:' + '0' * 64,
        'account_id': 1,
        'kv_read_policy': {},
        'source_context': {
            'schema_version': 'native-paper-source-context-v1',
            'observed_at': f'{DAY}T10:00:00+00:00',
            'variables': {},
            'frozen_kv': {},
        },
    }


def _run_node_recommend_e2e(monkeypatch, *, core, with_bundle):
    rows, policy = deepcopy(BASE)
    policy['runtime'].update(signal_date=DAY)
    policy['runtime']['account'].update(available_cash=850000, holdings=deepcopy(HOLDINGS))
    manifest = {
        'schema_version': graph.PIPELINE_MODAL_SERVING_MANIFEST_SCHEMA,
        'active8_ensemble': deepcopy(IDENTITY),
        'active8_action_authority': {
            **deepcopy(IDENTITY),
            'schema_version': graph.ACTIVE8_ACTION_AUTHORITY_SCHEMA,
            'mode': graph.ACTIVE8_ACTION_MODE_PRODUCTION,
            'buy_authorized': True,
            'production_effect': True,
        },
    }
    state = {
        'run_date': DAY,
        'producer_run_id': 'test-card-690',
        'decision_universe_frozen_at': f'{DAY}T10:00:00Z',
        'screener_recs': deepcopy(rows),
        'predictions': deepcopy(policy['runtime']['predictions']),
        'payloads': deepcopy(ROWS),
        'pipeline_modal_serving_context': {
            'schema_version': 'pipeline-modal-serving-context-v1',
            'serving_manifest': manifest,
            'serving_manifest_digest': graph._pipeline_modal_canonical_digest(manifest),
        },
    }
    config = {
        'ranking': {'enabled': True},
        'fees': {'commission': 0.001, 'tax': 0.003},
        'l4Distribution': {
            'policy_schema': POLICY_V2,
            'scope': 'paper',
            'artifact': deepcopy(policy['artifact']),
            'constraints': {
                'risk_aversion': 2.0,
                'alpha_strength': 1.0,
                'turnover_penalty': 0.0,
                'l2_penalty': 0.0,
                'return_history_lookback_sessions': 60,
                'cost_objective': 'entry_round_trip_v1',
            },
        },
    }
    rec_context = {
        'status': 'recommendation_context_captured',
        'inputs': {'payloads': deepcopy(ROWS)},
        'l3_candidate_selection': _selection() if with_bundle else {'candidates': []},
    }
    db = DB(legacy_assessments=False)
    repo_root = Path(__file__).resolve().parents[2]
    cold_migration = repo_root / 'worker/domain-migrations/learning/0048_paired_nav_cold_storage.sql'
    if cold_migration.exists():
        db.conn.executescript(cold_migration.read_text(encoding='utf-8'))
    paper_migration = repo_root / 'worker/domain-migrations/paper/0016_premarket_serving_authority.sql'
    if paper_migration.exists():
        db.conn.executescript(paper_migration.read_text(encoding='utf-8'))
    cold_objects = ColdObjectsStub()

    monkeypatch.setattr(
        graph,
        'kv_client',
        SimpleNamespace(get_json=lambda key, **kw: 1.0 if key == 'ml:persona_score_weight' else {}),
    )
    monkeypatch.setattr(
        graph,
        '_resolve_runtime_regime_contract',
        lambda *a, **kw: _hmm_contract(DAY, alpha_regime='bull', regime_surface={'bull': 1.0}),
    )
    monkeypatch.setattr(
        trading_config_loader,
        'load_merged_trading_config_with_contract',
        lambda: SimpleNamespace(
            config=deepcopy(config),
            contract=SimpleNamespace(degraded=False, malformed=False),
        ),
    )
    monkeypatch.setattr(
        recommendation_source_context,
        'capture_recommendation_sources',
        lambda **kw: {
            'formal': {
                'pit_sector_alpha_by_symbol': {},
                'sector_load_error': None,
                'fundamental_quality_by_symbol': {},
            }
        },
    )
    def _stub_run_and_capture_recommendation_path(**kw):
        synced_rec_context = deepcopy(rec_context)
        if isinstance(kw.get('inputs'), dict) and 'payloads' in kw['inputs']:
            synced_rec_context['inputs']['payloads'] = deepcopy(kw['inputs']['payloads'])
        return (
            {
                'recommendations': deepcopy(rows),
                'sell_count': 0,
                'filter_stage_diagnostics': {},
                'layer2_symbols': [],
                'layer2_count': 0,
                'core_family_target_size': len(rows),
            },
            synced_rec_context,
        )

    monkeypatch.setattr(
        paired_nav_recommendation_path,
        'run_and_capture_recommendation_path',
        _stub_run_and_capture_recommendation_path,
    )
    monkeypatch.setattr(l4_opb_arm_replay, 'refresh_before_plan', lambda *a, **kw: {'status': 'skipped'})
    monkeypatch.setattr(
        l4_distribution_context,
        'prepare_runtime_policy',
        lambda **kw: {**deepcopy(policy), '_account_rewards': []},
    )
    _stub_bundle_sources(monkeypatch, core=core)
    monkeypatch.setattr(
        paired_nav_execution_environment,
        'capture_pipeline_execution_environment',
        lambda **kw: _valid_execution_environment(),
    )
    monkeypatch.setattr(paired_nav_cold, 'production_store', lambda: cold_objects)
    d1_stub = SimpleNamespace(query=db.query, batch_execute=db.writer)
    monkeypatch.setattr(graph, 'LEARNING_D1_CLIENT', d1_stub)
    monkeypatch.setattr(graph, 'PAPER_D1_CLIENT', d1_stub)

    bundle_calls = []

    def spy_capture_strategy_context(**kw):
        bundle_calls.append(kw)
        return _REAL_CAPTURE_STRATEGY_CONTEXT(**kw)

    monkeypatch.setattr(
        paired_nav_strategy_bundle,
        'capture_strategy_context',
        spy_capture_strategy_context,
    )

    result = asyncio.run(graph.node_recommend(state))
    frozen = read_snapshot(db.query, result['paired_nav_collection']['snapshot_id'])['payload']['content']
    return result, frozen, bundle_calls


def test_node_recommend_e2e_with_strategy_bundle_degrades_without_seal_failure(monkeypatch):
    ok, frozen_ok, calls_ok = _run_node_recommend_e2e(monkeypatch, core=None, with_bundle=True)
    failed, frozen_failed, calls_failed = _run_node_recommend_e2e(
        monkeypatch, core=_raise(RuntimeError(TRANSIENT)), with_bundle=True
    )

    assert len(calls_ok) == 1 and len(calls_failed) == 1
    assert ok['paired_nav_collection']['status'] == 'allocation_context_frozen'
    assert failed['paired_nav_collection']['status'] == 'allocation_context_frozen'
    assert 'l4_held_risk_load' not in ok
    assert failed['l4_held_risk_load'] == {
        'status': 'd1_load_failed',
        'load_error': 'http_503',
        'held_symbols': 1,
        'risk_price_source': 'sealed_capture',
    }
    assert json.dumps(failed['l4_pending_plan'], sort_keys=True) == json.dumps(
        ok['l4_pending_plan'], sort_keys=True
    )

    assert frozen_failed['strategy_bundle_risk_context']['held_payloads'][0]['load_error'] == 'http_503'
    assert frozen_failed['strategy_bundle_risk_context']['return_history'] == (
        frozen_ok['strategy_bundle_risk_context']['return_history']
    )


def test_node_recommend_e2e_without_strategy_bundle_matches_card_673_behavior(monkeypatch):
    ok, _, calls_ok = _run_node_recommend_e2e(monkeypatch, core=None, with_bundle=False)
    failed, _, calls_failed = _run_node_recommend_e2e(
        monkeypatch, core=_raise(RuntimeError(TRANSIENT)), with_bundle=False
    )

    assert calls_ok == [] and calls_failed == []
    assert ok['paired_nav_collection']['status'] == 'allocation_context_frozen'
    assert failed['paired_nav_collection']['status'] == 'allocation_context_frozen'
    assert 'l4_held_risk_load' not in ok
    assert failed['l4_held_risk_load'] == {
        'status': 'd1_load_failed',
        'load_error': 'http_503',
        'held_symbols': 1,
        'risk_price_source': 'sealed_capture',
    }
    assert json.dumps(failed['l4_pending_plan'], sort_keys=True) == json.dumps(
        ok['l4_pending_plan'], sort_keys=True
    )
