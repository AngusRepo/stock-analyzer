"""Contract tests for board#667 (Option A):
- Narrow data-read try/except around load_beta_reference_payload (D1 failure never halts pipeline)
- Placeholder payload with class-name-only load_error sealed into v4 context (replay never hits D1)
- Capture has 0050 -> d1_load_failed (alert only, beta arm continues buying)
- Capture lacks 0050 -> reference_unavailable (beta arm halts new buys + alert)
- Non-beta arm unaffected (bit-identical plan across normal / D1 failure / missing capture)
- KV off -> never reads 0050, bit-identical output, no l4_beta_reference key
- Programmer errors (TypeError / KeyError / ValueError) propagate unswallowed
- pipeline_job_main propagates l4_beta_reference & beta_ref=<status> summary only when status != 'ok'
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

import graphs.daily_pipeline_v2 as graph
import pipeline_job_main
from services import (
    l4_distribution_context,
    l4_distribution_runtime,
    l4_opb_arm_replay,
    l4_risk_history,
    paired_nav_collection,
    paired_nav_execution_environment,
    paired_nav_recommendation_path,
    pipeline_progress,
    recommendation_source_context,
    trading_config_loader,
)
from services.paired_nav_collection import replay_allocator_return_history
from services.recommendation_service import apply_sparse_tangent_allocation
from hmm_test_support import certified_contract as _hmm_contract
from test_l4_beta_exposure_bounds import _synthetic_payloads, _v2_v3_policy
from test_l4_distribution_runtime import IDENTITY


def _run_node_recommend_scenario(
    monkeypatch: pytest.MonkeyPatch,
    *,
    extra_constraints: dict | None,
    extra_arms: list[dict] | None,
    beta_loader_fn,
    capture_has_0050: bool = True,
    selected_arm_id: str | None = None,
    saved_history_context: dict | None = None,
    saved_fusion_pit: dict | None = None,
    forbid_d1: bool = False,
):
    dt = '2026-10-20'
    _, payloads, ref = _synthetic_payloads(signal_date=dt, seed=23)
    recs, policy = _v2_v3_policy(
        signal_date=dt,
        extra_constraints=extra_constraints,
        extra_arms=extra_arms,
    )
    policy['runtime']['account']['observed_at'] = f'{dt}T10:00:00+00:00'
    beta_ref_calls: list[tuple[str, str, int]] = []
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
        'run_date': dt,
        'producer_run_id': 'test-card-667-beta-ref',
        'decision_universe_frozen_at': f'{dt}T10:00:00Z',
        'screener_recs': deepcopy(recs),
        'predictions': deepcopy(policy['runtime']['predictions']),
        'payloads': deepcopy(payloads),
        'pipeline_modal_serving_context': {
            'schema_version': 'pipeline-modal-serving-context-v1',
            'serving_manifest': manifest,
            'serving_manifest_digest': graph._pipeline_modal_canonical_digest(manifest),
        },
    }
    if saved_history_context is not None:
        state['pipeline_allocator_history_context'] = deepcopy(saved_history_context)
    if saved_fusion_pit is not None:
        state['pipeline_fusion_market_context_pit'] = deepcopy(saved_fusion_pit)

    trading_cfg = {
        'ranking': {'enabled': True},
        'fees': {'commission': 0.001425, 'tax': 0.003},
        'l4Distribution': {k: v for k, v in policy.items() if k != 'runtime'},
    }

    monkeypatch.setattr(
        graph,
        'kv_client',
        SimpleNamespace(get_json=lambda key, **kw: 1.0 if key == 'ml:persona_score_weight' else {}),
    )
    monkeypatch.setattr(
        graph,
        '_resolve_runtime_regime_contract',
        lambda *a, **kw: _hmm_contract(dt, alpha_regime='bull', regime_surface={'bull': 1.0}),
    )
    monkeypatch.setattr(
        trading_config_loader,
        'load_merged_trading_config_with_contract',
        lambda: SimpleNamespace(
            config=deepcopy(trading_cfg),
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
            },
        },
    )
    captured_payloads: list[dict] = []

    def _stub_rec_path(**kw):
        captured_payloads[:] = deepcopy(kw['inputs']['payloads'])
        return (
            {
                'recommendations': deepcopy(recs),
                'sell_count': 0,
                'filter_stage_diagnostics': {},
                'layer2_symbols': [],
                'layer2_count': 0,
                'core_family_target_size': len(recs),
            },
            {'status': 'recommendation_context_captured'},
        )

    monkeypatch.setattr(
        paired_nav_recommendation_path,
        'run_and_capture_recommendation_path',
        _stub_rec_path,
    )
    monkeypatch.setattr(l4_opb_arm_replay, 'refresh_before_plan', lambda *a, **kw: {'status': 'skipped'})
    monkeypatch.setattr(
        l4_distribution_context,
        'prepare_runtime_policy',
        lambda **kw: {**deepcopy(policy), '_account_rewards': []},
    )

    def _d1_forbidden(*a, **kw):
        raise AssertionError('D1 must not be called during replay')

    if forbid_d1:
        monkeypatch.setattr(l4_risk_history, 'load_held_risk_payloads', _d1_forbidden)
        monkeypatch.setattr(l4_risk_history, 'load_beta_reference_payload', _d1_forbidden)
        monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', _d1_forbidden)
        monkeypatch.setattr(graph, 'CORE_D1_CLIENT', SimpleNamespace(query=_d1_forbidden))
        monkeypatch.setattr(graph, 'MARKET_D1_CLIENT', SimpleNamespace(query=_d1_forbidden))
    else:
        monkeypatch.setattr(l4_risk_history, 'load_held_risk_payloads', lambda **kw: [])

        def _wrapped_beta_loader(*, symbol, signal_date, lookback):
            beta_ref_calls.append((symbol, signal_date, lookback))
            return beta_loader_fn(symbol=symbol, signal_date=signal_date, lookback=lookback, ref=ref)

        def _fake_load_canonical(
            *,
            payloads,
            held_payloads,
            signal_date,
            lookback,
            capture_source=None,
            beta_reference_payload=None,
        ):
            # Mirror _load_capture_risk_payloads: 0050 prices come from the sealed capture,
            # NOT from beta_reference_payload['prices'].
            sources = [*payloads, *held_payloads]
            out = [
                {
                    **deepcopy(p),
                    'source': 'market.canonical_market_daily.adj_close',
                    'as_of_date': signal_date,
                    'role': 'canonical_risk_only',
                    'legacy_price_fallback': False,
                }
                for p in sources
            ]
            if beta_reference_payload is not None:
                sym = beta_reference_payload['symbol']
                if capture_has_0050:
                    capture_prices = deepcopy(ref['prices'])
                else:
                    capture_prices = [{'date': bar['date'], 'adj_close': None} for bar in ref['prices']]
                out.append({
                    'symbol': sym,
                    'stock_id': beta_reference_payload.get('stock_id'),
                    'prices': capture_prices,
                    'source': 'market.canonical_market_daily.adj_close',
                    'as_of_date': signal_date,
                    'role': 'canonical_risk_only',
                    'legacy_price_fallback': False,
                })
            return out

        monkeypatch.setattr(l4_risk_history, 'load_beta_reference_payload', _wrapped_beta_loader)
        monkeypatch.setattr(l4_risk_history, 'load_canonical_risk_payloads', _fake_load_canonical)
        monkeypatch.setattr(graph, 'MARKET_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: []))
        monkeypatch.setattr(graph, 'CORE_D1_CLIENT', SimpleNamespace(query=lambda *a, **kw: []))

    monkeypatch.setattr(
        paired_nav_execution_environment,
        'capture_pipeline_execution_environment',
        lambda **kw: {},
    )
    monkeypatch.setattr(
        graph,
        'LEARNING_D1_CLIENT',
        SimpleNamespace(query=lambda *a, **kw: [], batch_execute=lambda *a, **kw: None),
    )

    if selected_arm_id is not None:
        orig_select = l4_distribution_runtime.select_arm

        def _force_arm(*args, **kw):
            kw['forced_arm'] = selected_arm_id
            return orig_select(*args, **kw)

        monkeypatch.setattr(l4_distribution_runtime, 'select_arm', _force_arm)

    def _real_alloc_capture(**kw):
        allocated = apply_sparse_tangent_allocation(
            kw['recommendations'],
            ranking_config=kw['ranking_config'],
            ensemble_v2_cfg=kw['ensemble_v2_cfg'],
            regime_label=kw['regime_label'],
            regime_surface=kw['regime_surface'],
            alpha_policy=kw['alpha_policy'],
            return_history=kw['return_history'],
            opb_reward_ledger=kw['opb_reward_ledger'],
        )
        return allocated, {'status': 'allocation_context_frozen', 'snapshot_id': 'f' * 64}

    monkeypatch.setattr(paired_nav_collection, 'run_and_capture_allocation', _real_alloc_capture)

    out = asyncio.run(graph.node_recommend(state))
    return out, beta_ref_calls, (captured_payloads or payloads), dt


def test_kv_off_never_reads_0050_and_output_is_bit_identical(monkeypatch):
    def _d1_boom(**kw):
        raise TimeoutError('D1 timeout https://secret-url.example/sql')

    def _d1_ok(*, ref, **kw):
        return deepcopy(ref)

    out_boom, calls_boom, _, dt = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints=None,
        extra_arms=None,
        beta_loader_fn=_d1_boom,
    )
    out_ok, calls_ok, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints=None,
        extra_arms=None,
        beta_loader_fn=_d1_ok,
    )
    assert calls_boom == [] and calls_ok == []
    assert 'l4_beta_reference' not in out_boom
    assert 'l4_beta_reference' not in out_ok
    assert out_boom['pipeline_allocator_history_context']['schema_version'] == 'allocator-return-history-context-v3'
    assert json.dumps(out_boom['l4_pending_plan'], sort_keys=True) == json.dumps(
        out_ok['l4_pending_plan'], sort_keys=True
    )
    terminal = graph._pipeline_terminal_result({**out_boom, 'metrics': {}}, run_date=dt, elapsed=1.0)
    assert 'l4_beta_reference' not in terminal


@pytest.mark.parametrize(
    'exc_factory,expected_cls',
    [
        (lambda: TimeoutError('d1 read timed out https://api.cloudflare.com/secret'), 'TimeoutError'),
        (lambda: RuntimeError('D1 request failed: HTTP 502: SELECT * FROM stocks'), 'RuntimeError'),
        (lambda: ConnectionError('connection reset'), 'ConnectionError'),
    ],
)
def test_option_a_d1_failure_with_capture_0050_alerts_and_keeps_beta_arm_buying(
    monkeypatch, exc_factory, expected_cls
):
    def _d1_fail(**kw):
        raise exc_factory()

    def _d1_ok(*, ref, **kw):
        return deepcopy(ref)

    out_fail, calls_fail, payloads, dt = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=_d1_fail,
        capture_has_0050=True,
        selected_arm_id='beta60',
    )
    out_ok, _, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=_d1_ok,
        capture_has_0050=True,
        selected_arm_id='beta60',
    )

    assert calls_fail == [('0050', dt, 80)]
    hist = out_fail['pipeline_allocator_history_context']
    assert hist['schema_version'] == 'allocator-return-history-context-v4'
    beta_payload = hist['beta_reference_payload']
    assert beta_payload == {
        'symbol': '0050',
        'stock_id': None,
        'prices': [],
        'source': 'market.stock_prices.adj_close',
        'as_of_date': dt,
        'role': 'beta_reference_not_l3_candidate',
        'load_error': expected_cls,
    }
    # Error message / URL / SQL must never leak into context or telemetry.
    serialized = json.dumps(out_fail['l4_beta_reference']) + json.dumps(beta_payload)
    assert 'cloudflare' not in serialized and 'SELECT' not in serialized

    assert out_fail['l4_beta_reference'] == {
        'status': 'd1_load_failed',
        'symbol': '0050',
        'load_error': expected_cls,
        'observations': 60,
        'beta_arm_ids': ['beta60'],
    }
    assert out_ok['l4_beta_reference'] == {
        'status': 'ok',
        'symbol': '0050',
        'load_error': None,
        'observations': 60,
        'beta_arm_ids': ['beta60'],
    }
    # Option A: capture has 0050, so beta60 still computes beta and buys identically!
    plan_fail = out_fail['l4_pending_plan']
    plan_ok = out_ok['l4_pending_plan']
    assert plan_fail['risk_evidence']['beta']['halt'] is False
    assert plan_fail['risk_evidence']['beta']['forbidden_due_to_beta'] == []
    assert sum(plan_fail['weights'].values()) > 0
    assert json.dumps(plan_fail, sort_keys=True) == json.dumps(plan_ok, sort_keys=True)

    # Terminal result propagates l4_beta_reference.
    terminal = graph._pipeline_terminal_result({**out_fail, 'metrics': {}}, run_date=dt, elapsed=1.0)
    assert terminal['l4_beta_reference'] == out_fail['l4_beta_reference']

    # Replay: pure replay_allocator_return_history AND node_recommend retry with sealed context
    # must match bit-for-bit without touching D1.
    replayed_history = replay_allocator_return_history(
        hist, payloads=payloads, signal_date=dt, beta_reference_symbol='0050'
    )
    assert replayed_history == hist['return_history']
    out_replay, _, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=None,
        capture_has_0050=True,
        selected_arm_id='beta60',
        saved_history_context=hist,
        saved_fusion_pit=out_fail['pipeline_fusion_market_context_pit'],
        forbid_d1=True,
    )
    assert out_replay['l4_beta_reference'] == out_fail['l4_beta_reference']
    assert json.dumps(out_replay['l4_pending_plan'], sort_keys=True) == json.dumps(
        plan_fail, sort_keys=True
    )


def test_capture_missing_0050_halts_beta_arm_and_reports_reference_unavailable(monkeypatch):
    def _d1_ok(*, ref, **kw):
        return deepcopy(ref)

    def _d1_timeout(**kw):
        raise TimeoutError('d1 timeout')

    # Capture lacks 0050, D1 succeeds -> reference_unavailable, beta arm halts new buys.
    out_missing, _, payloads, dt = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=_d1_ok,
        capture_has_0050=False,
        selected_arm_id='beta60',
    )
    assert out_missing['l4_beta_reference'] == {
        'status': 'reference_unavailable',
        'symbol': '0050',
        'load_error': None,
        'observations': 0,
        'beta_arm_ids': ['beta60'],
    }
    plan = out_missing['l4_pending_plan']
    assert plan['risk_evidence']['beta']['halt'] is True
    assert sorted(plan['risk_evidence']['beta']['forbidden_due_to_beta']) == ['A', 'B', 'C', 'D']
    assert sum(plan['weights'].values()) == 0.0

    # Both D1 timeout AND capture lacks 0050 -> reference_unavailable takes precedence over d1_load_failed!
    out_both, _, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=_d1_timeout,
        capture_has_0050=False,
        selected_arm_id='beta60',
    )
    assert out_both['l4_beta_reference'] == {
        'status': 'reference_unavailable',
        'symbol': '0050',
        'load_error': 'TimeoutError',
        'observations': 0,
        'beta_arm_ids': ['beta60'],
    }
    assert sorted(out_both['l4_pending_plan']['risk_evidence']['beta']['forbidden_due_to_beta']) == ['A', 'B', 'C', 'D']
    assert sum(out_both['l4_pending_plan']['weights'].values()) == 0.0

    # Replay of missing-0050 sealed context also requires zero D1 calls.
    hist_both = out_both['pipeline_allocator_history_context']
    assert replay_allocator_return_history(
        hist_both, payloads=payloads, signal_date=dt, beta_reference_symbol='0050'
    ) == hist_both['return_history']
    out_replay, _, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=None,
        capture_has_0050=False,
        selected_arm_id='beta60',
        saved_history_context=hist_both,
        saved_fusion_pit=out_both['pipeline_fusion_market_context_pit'],
        forbid_d1=True,
    )
    assert out_replay['l4_beta_reference'] == out_both['l4_beta_reference']
    assert out_replay['l4_pending_plan'] == out_both['l4_pending_plan']


def test_non_beta_arm_plan_is_bit_identical_under_d1_failure_and_missing_capture(monkeypatch):
    def _d1_ok(*, ref, **kw):
        return deepcopy(ref)

    def _d1_timeout(**kw):
        raise TimeoutError('d1 timeout')

    base_ok, _, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=_d1_ok,
        capture_has_0050=True,
        selected_arm_id='base',
    )
    base_d1_fail, _, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=_d1_timeout,
        capture_has_0050=True,
        selected_arm_id='base',
    )
    base_no_0050, _, _, _ = _run_node_recommend_scenario(
        monkeypatch,
        extra_constraints={'beta_window_sessions': 60},
        extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
        beta_loader_fn=_d1_ok,
        capture_has_0050=False,
        selected_arm_id='base',
    )
    assert 'beta' not in base_ok['l4_pending_plan']['risk_evidence']
    assert sum(base_ok['l4_pending_plan']['weights'].values()) > 0
    assert json.dumps(base_d1_fail['l4_pending_plan'], sort_keys=True) == json.dumps(
        base_ok['l4_pending_plan'], sort_keys=True
    )
    assert base_no_0050['l4_pending_plan']['weights'] == base_ok['l4_pending_plan']['weights']
    assert base_no_0050['l4_pending_plan']['cash_weight'] == base_ok['l4_pending_plan']['cash_weight']


@pytest.mark.parametrize(
    'exc_type,msg',
    [
        (TypeError, 'unexpected keyword argument'),
        (KeyError, 'missing_code_bug_key'),
        (ValueError, 'l4_risk_lookback_invalid'),
    ],
)
def test_programmer_errors_in_beta_loader_are_not_swallowed(monkeypatch, exc_type, msg):
    def _bug(**kw):
        raise exc_type(msg)

    with pytest.raises(exc_type):
        _run_node_recommend_scenario(
            monkeypatch,
            extra_constraints={'beta_window_sessions': 60},
            extra_arms=[{'id': 'beta60', 'beta_exposure_floor': 0.6}],
            beta_loader_fn=_bug,
            capture_has_0050=True,
        )


@pytest.mark.parametrize(
    'beta_ref,expect_sent',
    [
        (
            {
                'status': 'd1_load_failed',
                'symbol': '0050',
                'load_error': 'TimeoutError',
                'observations': 60,
                'beta_arm_ids': ['beta60'],
            },
            True,
        ),
        (
            {
                'status': 'reference_unavailable',
                'symbol': '0050',
                'load_error': None,
                'observations': 0,
                'beta_arm_ids': ['beta60'],
            },
            True,
        ),
        (
            {
                'status': 'ok',
                'symbol': '0050',
                'load_error': None,
                'observations': 60,
                'beta_arm_ids': ['beta60'],
            },
            False,
        ),
        (None, False),
    ],
)
def test_pipeline_job_main_propagates_non_ok_beta_reference_keeping_success(
    monkeypatch, beta_ref, expect_sent
):
    run_date = '2026-10-20'
    result = {
        'status': 'completed',
        'run_date': run_date,
        'metrics': {
            'predictions_written': 4,
            'recommendations_updated': 4,
            'recommendation_seed_rows': 4,
            'llm_reasons_count': 4,
            'dataset_snapshot_export': {'status': 'ok'},
        },
        'errors': [],
    }
    if beta_ref is not None:
        result['l4_beta_reference'] = beta_ref

    callbacks = []

    async def fake_spawn(**_):
        return result

    async def fake_callback(payload, client=None):
        callbacks.append(payload)

    async def fake_children(*args, **kwargs):
        return None

    async def no_report(*_, **__):
        return None

    monkeypatch.setenv('PIPELINE_RUN_DATE', run_date)
    monkeypatch.setenv('PIPELINE_PARENT_RUN_ID', 'pipeline-dispatch:test-beta')
    monkeypatch.setenv('PIPELINE_MODAL_PREDICTION_CALLBACK_ENABLED', '1')
    for name in (
        'PIPELINE_SAVED_L2_RESUME_MODE',
        'PIPELINE_SAVED_PRE_L2_RESUME_MODE',
        'PIPELINE_INPUT_CONTINUATION_MODE',
        'PIPELINE_PREMARKET_RESUME_MODE',
        'PIPELINE_MODAL_CONTINUATION_MODE',
        'PIPELINE_SNAPSHOT_RECOVERY_MODE',
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(graph, 'run_pipeline_v2_until_modal_prediction_spawn', fake_spawn)
    monkeypatch.setattr(pipeline_job_main, '_callback_worker', fake_callback)
    monkeypatch.setattr(pipeline_job_main, '_emit_subtask_callbacks', fake_children)
    monkeypatch.setattr(pipeline_progress, 'report', no_report)

    assert asyncio.run(pipeline_job_main._run()) == 0
    assert len(callbacks) == 1
    overall = callbacks[0]
    assert overall['task'] == 'pipeline'
    assert overall['status'] == 'success'
    if expect_sent:
        assert overall['l4_beta_reference'] == beta_ref
        assert f"beta_ref={beta_ref['status']}" in overall['summary']
    else:
        assert 'l4_beta_reference' not in overall
        assert 'beta_ref=' not in overall['summary']
