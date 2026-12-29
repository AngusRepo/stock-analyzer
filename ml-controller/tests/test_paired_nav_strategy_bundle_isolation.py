"""board#931: Isolate strategy_bundle candidate context failures from formal selection.

Verifies every contract in output/strategy-bundle-account-read-20261223/SPEC.md:
- Account API timeout/503/incomplete, native holdings non-ready, and permanent
  risk-history errors are isolated into `strategy_bundle_context` failure records
  without blocking formal L4 plan generation or allocation_context sealing.
- One WARNING log line is emitted with stage, reason, error_type and zero raw
  exception text.
- Normal path (all 3 reads healthy) and non-bundle path remain byte-identical
  without any extra fields.
- Same-parent rerun reuses either the 3 fields or the failure record with 0
  extra reads and unchanged snapshot_id; missing both still fails with
  `paired_nav_strategy_original_account_missing`.
- `collect_ensemble_allocations` raises `paired_nav_strategy_context_failed`
  without computing candidate weights or writing any allocation_pair.
- `missed_setup_window` raises `paired_nav_strategy_context_failed` rather than
  reclassifying the failed source as `missed_execution_window`.
- `_complete_pipeline_shadow` keeps the failure in its return value so premarket
  closure visibly shows the candidate contrast did not run.
- Formal plan's own account read (`prepare_runtime_policy`) still stops on failure.
"""
from __future__ import annotations

import asyncio
from copy import deepcopy
from datetime import datetime, timezone
from functools import partial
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
    paired_nav_execution_window,
    paired_nav_l3_candidate,
    paired_nav_native_holdings,
    paired_nav_pipeline,
    paired_nav_recommendation_path,
    paired_nav_strategy_bundle,
    recommendation_source_context,
    trading_config_loader,
)
from services.l4_opb_selection import POLICY_SCHEMA as POLICY_V2
from services.paired_nav_journal import encode, freeze_snapshot, read_snapshot
from services.paired_nav_pipeline import complete_pipeline_shadow, pipeline_shadow_errors
from hmm_test_support import certified_contract as _hmm_contract
from test_l4_distribution_runtime import IDENTITY
from test_l4_held_risk_load_failure import BASE, CAPTURE, DAY, HOLDINGS, ROWS, _canonical, _d1, _raise
from test_paired_nav_cold import Objects as ColdObjectsStub
from test_paired_nav_execution_environment import environment_packet
from test_paired_nav_journal import DB, FEES
from test_paired_nav_strategy_bundle_held_risk import (
    CANDIDATE_CHECKSUM,
    _account,
    _native_holdings,
    _selection,
    _stub_bundle_sources,
    _valid_execution_environment,
)

STRATEGY_KEYS = (
    'strategy_bundle_account',
    'strategy_bundle_native_holdings',
    'strategy_bundle_risk_context',
)
_REAL_CAPTURE_STRATEGY_CONTEXT = paired_nav_strategy_bundle.capture_strategy_context


def _setup_node_recommend_env(
    monkeypatch,
    *,
    with_bundle: bool = True,
    core=None,
    worker_account_stub=None,
    holdings_stub=None,
    prepare_policy_stub=None,
    producer_run_id: str = 'test-card-931',
):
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
        'producer_run_id': producer_run_id,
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
        prepare_policy_stub or (lambda **kw: {**deepcopy(policy), '_account_rewards': []}),
    )
    _stub_bundle_sources(monkeypatch, core=core)
    if worker_account_stub is not None:
        monkeypatch.setattr(l4_distribution_context, 'worker_request', worker_account_stub)
    if holdings_stub is not None:
        monkeypatch.setattr(paired_nav_native_holdings, 'capture_native_holdings', holdings_stub)
    monkeypatch.setattr(
        paired_nav_execution_environment,
        'capture_pipeline_execution_environment',
        lambda **kw: _valid_execution_environment(),
    )
    monkeypatch.setattr(paired_nav_cold, 'production_store', lambda: cold_objects)
    d1_stub = SimpleNamespace(query=db.query, batch_execute=db.writer)
    monkeypatch.setattr(graph, 'LEARNING_D1_CLIENT', d1_stub)
    monkeypatch.setattr(graph, 'PAPER_D1_CLIENT', d1_stub)
    return state, db, config, manifest, rec_context


def _run_node_recommend_with_fault(monkeypatch, **kwargs):
    state, db, *_ = _setup_node_recommend_env(monkeypatch, **kwargs)
    result = asyncio.run(graph.node_recommend(state))
    frozen = read_snapshot(db.query, result['paired_nav_collection']['snapshot_id'])['payload']['content']
    return result, frozen, db


@pytest.mark.parametrize(
    'scenario,expected_reason,expected_error_type',
    [
        ('account_timeout', 'l4_distribution_worker_transport_failed', 'RuntimeError'),
        ('account_http_503', 'paired_nav_source_or_capture_failed', 'RuntimeError'),
        ('account_incomplete', 'paired_nav_strategy_account_incomplete', 'ValueError'),
        ('account_secret_url', 'paired_nav_source_or_capture_failed', 'RuntimeError'),
        ('holdings_not_ready', 'paired_nav_strategy_native_holdings_unavailable', 'ValueError'),
        ('risk_permanent_400', 'paired_nav_source_or_capture_failed', 'RuntimeError'),
    ],
)
def test_strategy_bundle_context_failures_isolate_from_formal_plan(
    monkeypatch, caplog, scenario, expected_reason, expected_error_type
):
    baseline, frozen_baseline, _ = _run_node_recommend_with_fault(monkeypatch, with_bundle=True)
    assert baseline['paired_nav_collection']['status'] == 'allocation_context_frozen'
    assert all(k in frozen_baseline for k in STRATEGY_KEYS)
    assert 'strategy_bundle_context' not in frozen_baseline

    worker_stub = None
    holdings_stub = None
    core_stub = None
    if scenario == 'account_timeout':
        worker_stub = _raise(RuntimeError('l4_distribution_worker_transport_failed'))
    elif scenario == 'account_http_503':
        worker_stub = _raise(RuntimeError('l4_distribution_worker_http_failed:503'))
    elif scenario == 'account_incomplete':
        worker_stub = lambda *a, **kw: {**_account(), 'complete': False}
    elif scenario == 'account_secret_url':
        worker_stub = _raise(RuntimeError('https://worker.internal/secret?token=SUPER_SECRET_XYZ'))
    elif scenario == 'holdings_not_ready':
        holdings_stub = lambda **kw: {
            'definitions': {
                CANDIDATE_CHECKSUM: {
                    'status': 'staged_receipt_missing',
                    'arms': {'baseline': [], 'candidate': []},
                }
            }
        }
    elif scenario == 'risk_permanent_400':
        # Permanent HTTP 400 in candidate-only risk load (formal path uses formal holdings only;
        # candidate adds symbol 'EXTRA_HELD' so capture_strategy_context must fetch held risk).
        holdings_stub = lambda **kw: _native_holdings(candidate_arms=('EXTRA_HELD',))
        real_load_held = l4_risk_history.load_held_risk_payloads

        def load_held_permanent_400(**kw):
            if any(h['symbol'] == 'EXTRA_HELD' for h in kw['holdings']):
                raise RuntimeError('D1 request failed: HTTP 400 Bad Request')
            return real_load_held(**kw)

        monkeypatch.setattr(l4_risk_history, 'load_held_risk_payloads', load_held_permanent_400)

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger='services.paired_nav_collection'):
        failed, frozen_failed, _ = _run_node_recommend_with_fault(
            monkeypatch,
            with_bundle=True,
            core=core_stub,
            worker_account_stub=worker_stub,
            holdings_stub=holdings_stub,
        )

    # Formal L4 plan is generated and bit-identical to the healthy baseline; seal succeeds.
    assert failed['paired_nav_collection']['status'] == 'allocation_context_frozen'
    assert json.dumps(failed['l4_pending_plan'], sort_keys=True) == json.dumps(
        baseline['l4_pending_plan'], sort_keys=True
    )

    # Sealed snapshot omits the three strategy_bundle_* keys and stores the sanitized failure.
    for key in STRATEGY_KEYS:
        assert key not in frozen_failed
    failure_record = frozen_failed['strategy_bundle_context']
    assert failure_record == {
        'status': 'failed',
        'stage': 'strategy_bundle_context',
        'reason': expected_reason,
        'error_type': expected_error_type,
        'production_effect': False,
        'promotion_allowed': False,
        'nav_maturity_credit': 0,
    }

    # Exactly one WARNING log line with stage, reason, error_type and no raw exception text.
    warning_records = [r for r in caplog.records if r.name == 'services.paired_nav_collection' and r.levelno == logging.WARNING]
    assert len(warning_records) == 1
    msg = warning_records[0].getMessage()
    assert f'stage=strategy_bundle_context' in msg
    assert f'reason={expected_reason}' in msg
    assert f'error_type={expected_error_type}' in msg
    assert 'SUPER_SECRET_XYZ' not in msg
    assert 'worker.internal' not in msg
    assert 'HTTP 400' not in msg


def test_normal_and_no_bundle_seals_add_no_extra_fields(monkeypatch):
    # All 3 reads healthy: exact three strategy_bundle_* fields, no strategy_bundle_context.
    ok_bundle, frozen_bundle, _ = _run_node_recommend_with_fault(monkeypatch, with_bundle=True)
    assert ok_bundle['paired_nav_collection']['status'] == 'allocation_context_frozen'
    assert all(k in frozen_bundle for k in STRATEGY_KEYS)
    assert 'strategy_bundle_context' not in frozen_bundle

    # No strategy_bundle candidate: zero strategy_bundle_* or strategy_bundle_context fields,
    # and capture_strategy_context is never called.
    monkeypatch.setattr(
        paired_nav_strategy_bundle,
        'capture_strategy_context',
        lambda **kw: pytest.fail('capture_strategy_context must not run without strategy_bundle candidates'),
    )
    ok_plain, frozen_plain, _ = _run_node_recommend_with_fault(monkeypatch, with_bundle=False)
    assert ok_plain['paired_nav_collection']['status'] == 'allocation_context_frozen'
    for key in (*STRATEGY_KEYS, 'strategy_bundle_context'):
        assert key not in frozen_plain


def _allocation_call_kwargs(db, *, with_bundle=True, source_run_id='rerun-test'):
    _, policy = deepcopy(BASE)
    cfg = {
        'fees': FEES,
        'ranking': {'enabled': True},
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

    def allocator(**kwargs):
        kwargs['allocation_evidence_sink']({'schema_version': 'formal-sparse-allocation-capture-v1', 'effective_weights': {'A': 0.2}})
        return kwargs['recommendations']

    return dict(
        recommendations=[{'symbol': 'A', 'signal': 'BUY', 'allocation_weight': 0.2}],
        ranking_config={'enabled': True},
        ensemble_v2_cfg={},
        regime_label='bull',
        regime_surface={'bull': 1.0},
        alpha_policy={'l4Distribution': {'scope': 'paper'}},
        return_history={},
        opb_reward_ledger=[],
        trading_config=cfg,
        risk_config={'maxSingleNamePct': 0.25},
        signal_date=DAY,
        source_run_id=source_run_id,
        recommendation_context={
            'status': 'recommendation_context_captured',
            'inputs': {'payloads': deepcopy(ROWS)},
            'l3_candidate_selection': _selection() if with_bundle else {'candidates': []},
        },
        query=db.query,
        writer=db.writer,
        run_allocation=allocator,
    )


def test_same_parent_rerun_after_failure_reuses_failure_with_zero_reads_and_same_snapshot_id(monkeypatch):
    db = DB(legacy_assessments=False)
    calls = []

    def failing_capture(**kw):
        calls.append(kw)
        raise ValueError('paired_nav_strategy_account_incomplete')

    monkeypatch.setattr(paired_nav_strategy_bundle, 'capture_strategy_context', failing_capture)

    _, first = paired_nav_collection.run_and_capture_allocation(
        **_allocation_call_kwargs(db, with_bundle=True, source_run_id='rerun-fail')
    )
    assert first['status'] == 'allocation_context_frozen'
    assert len(calls) == 1
    first_content = read_snapshot(db.query, first['snapshot_id'])['payload']['content']
    assert first_content['strategy_bundle_context']['status'] == 'failed'
    assert first_content['strategy_bundle_context']['reason'] == 'paired_nav_strategy_account_incomplete'
    assert all(k not in first_content for k in STRATEGY_KEYS)

    # Same parent rerun: capture_strategy_context must NOT be called again (0 reads),
    # and snapshot_id + sealed content must remain byte-identical.
    monkeypatch.setattr(
        paired_nav_strategy_bundle,
        'capture_strategy_context',
        lambda **kw: pytest.fail('rerun must reuse frozen failure without re-reading'),
    )
    _, second = paired_nav_collection.run_and_capture_allocation(
        **_allocation_call_kwargs(db, with_bundle=True, source_run_id='rerun-fail')
    )
    assert second['status'] == 'allocation_context_frozen'
    assert second['snapshot_id'] == first['snapshot_id']
    second_content = read_snapshot(db.query, second['snapshot_id'])['payload']['content']
    assert encode(second_content) == encode(first_content)


def test_same_parent_rerun_after_success_reuses_three_fields_and_missing_both_raises(monkeypatch):
    db = DB(legacy_assessments=False)
    calls = []
    stub_data = {
        'strategy_bundle_account': _account(),
        'strategy_bundle_native_holdings': _native_holdings(),
        'strategy_bundle_risk_context': {'schema_version': 'allocator-return-history-context-v3', 'return_history': {}},
    }

    def ok_capture(**kw):
        calls.append(kw)
        return deepcopy(stub_data)

    monkeypatch.setattr(paired_nav_strategy_bundle, 'capture_strategy_context', ok_capture)

    _, first = paired_nav_collection.run_and_capture_allocation(
        **_allocation_call_kwargs(db, with_bundle=True, source_run_id='rerun-ok')
    )
    assert first['status'] == 'allocation_context_frozen'
    assert len(calls) == 1
    first_content = read_snapshot(db.query, first['snapshot_id'])['payload']['content']
    assert all(first_content[k] == stub_data[k] for k in STRATEGY_KEYS)
    assert 'strategy_bundle_context' not in first_content

    monkeypatch.setattr(
        paired_nav_strategy_bundle,
        'capture_strategy_context',
        lambda **kw: pytest.fail('rerun must reuse frozen three fields without re-reading'),
    )
    _, second = paired_nav_collection.run_and_capture_allocation(
        **_allocation_call_kwargs(db, with_bundle=True, source_run_id='rerun-ok')
    )
    assert second['status'] == 'allocation_context_frozen'
    assert second['snapshot_id'] == first['snapshot_id']
    assert encode(read_snapshot(db.query, second['snapshot_id'])['payload']['content']) == encode(first_content)

    # Previous snapshot missing both the 3 fields and a failure record, or carrying
    # only partial strategy_bundle_* keys / a non-failed context, still fails closed
    # with paired_nav_strategy_original_account_missing.
    for bad_previous in (
        {'inputs': {}, 'formal_output': []},
        {'inputs': {}, 'formal_output': [], 'strategy_bundle_account': _account()},
        {
            'inputs': {},
            'formal_output': [],
            'strategy_bundle_context': {'status': 'ok', 'stage': 'strategy_bundle_context'},
        },
        {
            'inputs': {},
            'formal_output': [],
            'strategy_bundle_account': _account(),
            'strategy_bundle_context': {
                'status': 'failed',
                'stage': 'strategy_bundle_context',
                'reason': 'paired_nav_strategy_account_incomplete',
            },
        },
    ):
        db_missing = DB(legacy_assessments=False)
        missing_kwargs = _allocation_call_kwargs(db_missing, with_bundle=True, source_run_id='rerun-missing')
        freeze_snapshot(
            signal_date=DAY,
            source_run_id='rerun-missing',
            snapshot_kind='allocation_context',
            content=bad_previous,
            query=db_missing.query,
            writer=db_missing.writer,
        )
        _, failed = paired_nav_collection.run_and_capture_allocation(**missing_kwargs)
        assert failed['status'] == 'failed'
        assert failed['stage'] == 'allocation_context_seal'
        assert failed['reason'] == 'paired_nav_strategy_original_account_missing'


def _freeze_failed_strategy_context_snapshot(db, *, reason='paired_nav_strategy_account_incomplete', include_non_bundle_candidate=False):
    day = '2026-09-21'
    candidates = []
    if include_non_bundle_candidate:
        candidates.append({
            'registry': {'artifact_id': 'plain-l3', 'created_at': day + 'T10:00:00Z', 'state': 'candidate', 'production_effect': 0},
            'artifact': {'payload_checksum': 'b' * 64, 'observation_artifacts': {}},
        })
    candidates.append({
        'registry': {'artifact_id': 'bundle-l3', 'created_at': day + 'T10:00:00Z', 'state': 'candidate', 'production_effect': 0},
        'artifact': {'payload_checksum': CANDIDATE_CHECKSUM, 'observation_artifacts': {}},
        'strategy_bundle': {'bound': True},
    })
    failure = {
        'status': 'failed',
        'stage': 'strategy_bundle_context',
        'reason': reason,
        'error_type': 'ValueError',
        'production_effect': False,
        'promotion_allowed': False,
        'nav_maturity_credit': 0,
    }
    context = {
        'inputs': {'alpha_policy': {'l4Distribution': {}}},
        'trading_config': {'fees': FEES, 'l4Distribution': {'scope': 'paper'}},
        'risk_config': {'maxSingleNamePct': 0.25},
        'allocator_source_identity': {},
        'formal_baseline_identity': deepcopy(IDENTITY),
        'recommendation_context': {
            'l3_candidate_selection': {
                'schema_version': 'paired-nav-l3-candidate-selection-v1',
                'status': 'candidate_ensembles_frozen',
                'signal_date': day,
                'decision_cutoff': day + 'T12:00:00+00:00',
                'base_artifacts': {},
                'candidates': candidates,
            }
        },
        'capture': {'effective_weights': {'2330': 0.2}},
        'formal_output': [{'symbol': '2330', 'allocation_weight': 0.2}],
        'native_execution_environment': environment_packet(day=day),
        'strategy_bundle_context': failure,
    }
    saved = freeze_snapshot(
        signal_date=day,
        source_run_id='strategy-ctx-failed',
        snapshot_kind='allocation_context',
        content=context,
        query=db.query,
        writer=db.writer,
        now=datetime.fromisoformat(day + 'T22:00:00+00:00'),
    )
    collection = {
        'status': 'allocation_context_frozen',
        'snapshot_id': saved['snapshot_id'],
        'nav_maturity_credit': 0,
    }
    return saved, collection, failure


@pytest.mark.parametrize('empty_candidates', [False, True])
def test_collect_ensemble_allocations_fails_closed_without_writing_any_pair(monkeypatch, empty_candidates):
    db = DB(legacy_assessments=False)
    saved, _, _ = _freeze_failed_strategy_context_snapshot(db, include_non_bundle_candidate=True)
    if empty_candidates:
        # Even if selection has no candidates, a failed strategy_bundle_context must
        # raise paired_nav_strategy_context_failed rather than returning awaiting_*.
        content = read_snapshot(db.query, saved['snapshot_id'])['payload']['content']
        content['recommendation_context']['l3_candidate_selection'].update(
            status='awaiting_matching_executable_ensemble',
            candidates=[],
        )
        saved = freeze_snapshot(
            signal_date='2026-09-21',
            source_run_id='strategy-ctx-failed-empty',
            snapshot_kind='allocation_context',
            content=content,
            query=db.query,
            writer=db.writer,
            now=datetime.fromisoformat('2026-09-21T22:00:00+00:00'),
        )
    monkeypatch.setattr(
        paired_nav_l3_candidate,
        'infer_candidate_predictions',
        lambda **kw: pytest.fail('must not run candidate inference when strategy_bundle_context failed'),
    )
    with pytest.raises(ValueError, match=r'^paired_nav_strategy_context_failed$'):
        paired_nav_l3_candidate.collect_ensemble_allocations(
            snapshot_id=saved['snapshot_id'], query=db.query, writer=db.writer
        )
    assert db.query("SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_kind='allocation_pair'", []) == []


def test_missed_setup_window_rejects_failed_strategy_bundle_context():
    db = DB(legacy_assessments=False)
    _, collection, _ = _freeze_failed_strategy_context_snapshot(db)
    calendar = {
        'schemaVersion': 'twse-holiday-schedule-v2',
        'source': 'twse.openapi.holidaySchedule',
        'dates': [],
        'loadedAt': '2026-09-21T10:00:00Z',
    }
    with pytest.raises(ValueError, match=r'^paired_nav_strategy_context_failed$'):
        paired_nav_execution_window.missed_setup_window(
            collection,
            query=db.query,
            kv_read=lambda key: json.dumps(calendar) if key.endswith(':2026') else None,
            now=datetime.fromisoformat('2026-09-22T08:00:00+08:00'),
        )


@pytest.mark.parametrize('late_window', [False, True])
def test_complete_pipeline_shadow_surfaces_strategy_bundle_context_failure(monkeypatch, late_window):
    db = DB(legacy_assessments=False)
    _, collection, expected_failure = _freeze_failed_strategy_context_snapshot(
        db, reason='paired_nav_strategy_native_holdings_unavailable'
    )
    calendar = {
        'schemaVersion': 'twse-holiday-schedule-v2',
        'source': 'twse.openapi.holidaySchedule',
        'dates': [],
        'loadedAt': '2026-09-21T10:00:00Z',
    }
    if late_window:
        original = paired_nav_execution_window.missed_setup_window
        monkeypatch.setattr(
            paired_nav_execution_window,
            'missed_setup_window',
            partial(
                original,
                kv_read=lambda key: json.dumps(calendar) if key.endswith(':2026') else None,
                now=datetime.fromisoformat('2026-09-22T08:00:00+08:00'),
            ),
        )
    else:
        # Keep route lane out of the test fixture so only the real ensemble/strategy failure is under test.
        from services import paired_nav_route_candidate
        monkeypatch.setattr(
            paired_nav_route_candidate,
            'collect_route_allocations',
            lambda **kw: {
                'status': 'unavailable_legacy_route_inputs',
                'effect': {'status': 'unavailable_legacy_route_inputs'},
                'plans': [],
                'lifecycle_transition_plan': [],
                'lifecycle_transitions': [],
            },
        )

    result = complete_pipeline_shadow(
        collection,
        query=db.query,
        writer=db.writer,
        enforce_execution_window=late_window,
    )
    assert result['status'] == 'failed'
    assert result['reason'] == 'paired_nav_strategy_context_failed'
    assert result['strategy_bundle_context'] == expected_failure
    errors = pipeline_shadow_errors(result)
    assert errors
    assert any('paired_nav_strategy_context_failed' in err for err in errors)
    if late_window:
        assert result['stage'] == 'execution_window_check'
    else:
        assert result['owner_failures']['ensemble']['reason'] == 'paired_nav_strategy_context_failed'
    assert db.query("SELECT * FROM paired_nav_frozen_manifests_v1 WHERE snapshot_kind='allocation_pair'", []) == []


def test_formal_account_read_failure_still_stops_node_recommend(monkeypatch):
    def failing_prepare_policy(**kw):
        raise RuntimeError('l4_distribution_worker_transport_failed')

    state, db, *_ = _setup_node_recommend_env(
        monkeypatch,
        with_bundle=True,
        prepare_policy_stub=failing_prepare_policy,
    )
    with pytest.raises(RuntimeError, match='l4_distribution_worker_transport_failed'):
        asyncio.run(graph.node_recommend(state))
    assert db.query('SELECT * FROM paired_nav_frozen_manifests_v1', []) == []


def test_sa2_node_recommend_refuses_to_seal_buys_halted_when_account_reports_risk_data_unavailable(monkeypatch):
    """Card #1018 SA #2: when Worker account context flags risk_data_unavailable, node_recommend
    raises retryable premarket_risk_data_unavailable BEFORE recommend_progress('seal') and writes nothing."""
    from services import premarket_pipeline

    def unavailable_prepare_policy(**kw):
        policy = dict(kw['policy'])
        policy['runtime'] = {
            'signal_date': kw['signal_date'],
            'l3_identity': {'ensemble': 'test'},
            'account': {
                'schema_version': 'l4-account-context-v1',
                'account_id': 1,
                'signal_date': kw['signal_date'],
                'complete': True,
                'nav': 1_000_000.0,
                'available_cash': 1_000_000.0,
                'holdings': [],
                'risk_data_unavailable': True,
                'risk_unavailable_layers': ['P6'],
                'risk_unavailable_reason': '[P6] P6 risk check unavailable: snapshot missing',
                'risk_limits': {
                    'exposure_cap': 0.8,
                    'name_cap': 0.25,
                    'max_positions': 10,
                    'min_trade_value': 30000,
                    'buys_halted': True,
                    'max_per_sector': 3,
                    'correlation_threshold': 0.7,
                    'correlation_window': 60,
                    'min_correlation_overlap': 30,
                },
                'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
            },
            'predictions': kw['predictions'],
        }
        policy['_account_rewards'] = []
        return policy

    state, db, *_ = _setup_node_recommend_env(
        monkeypatch,
        with_bundle=True,
        prepare_policy_stub=unavailable_prepare_policy,
    )
    progress = {'stage': None}
    token = premarket_pipeline._recommend_progress.set(progress)
    try:
        with pytest.raises(RuntimeError, match=r'^premarket_risk_data_unavailable:P6:'):
            asyncio.run(graph.node_recommend(state))
        assert progress['stage'] == 'pre_seal', f'must fail before seal, got {progress}'
        assert premarket_pipeline.failed_phase_status(
            'node_recommend',
            progress,
            RuntimeError('premarket_risk_data_unavailable:P6:snapshot missing'),
        ) == 'failed'
    finally:
        premarket_pipeline._recommend_progress.reset(token)
    assert db.query('SELECT * FROM paired_nav_frozen_manifests_v1', []) == []


def test_sa2_node_recommend_genuine_buys_halted_without_risk_data_unavailable_reaches_seal(monkeypatch):
    """Genuine halt (e.g. kill switch or black market) has no risk_data_unavailable flag and proceeds past pre_seal."""
    from services import premarket_pipeline

    def genuine_halt_prepare_policy(**kw):
        policy = dict(kw['policy'])
        policy['runtime'] = {
            'signal_date': kw['signal_date'],
            'l3_identity': {'ensemble': 'test'},
            'account': {
                'schema_version': 'l4-account-context-v1',
                'account_id': 1,
                'signal_date': kw['signal_date'],
                'complete': True,
                'nav': 1_000_000.0,
                'available_cash': 1_000_000.0,
                'holdings': [],
                'risk_limits': {
                    'exposure_cap': 0.0,
                    'name_cap': 0.0,
                    'max_positions': 10,
                    'min_trade_value': 30000,
                    'buys_halted': True,
                    'max_per_sector': 3,
                    'correlation_threshold': 0.7,
                    'correlation_window': 60,
                    'min_correlation_overlap': 30,
                },
                'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
            },
            'predictions': kw['predictions'],
        }
        policy['_account_rewards'] = []
        return policy

    state, _db, *_ = _setup_node_recommend_env(
        monkeypatch,
        with_bundle=True,
        prepare_policy_stub=genuine_halt_prepare_policy,
    )
    # Stop right after our guard (at load_canonical_risk_payloads) to prove the guard did NOT block a genuine halt.
    import services.l4_risk_history as l4_rh
    monkeypatch.setattr(l4_rh, 'load_canonical_risk_payloads', lambda **kw: (_ for _ in ()).throw(RuntimeError('reached_after_sa2_guard')))
    progress = {'stage': None}
    token = premarket_pipeline._recommend_progress.set(progress)
    try:
        with pytest.raises(RuntimeError, match='reached_after_sa2_guard'):
            asyncio.run(graph.node_recommend(state))
    finally:
        premarket_pipeline._recommend_progress.reset(token)


def test_sa_1228_node_recommend_retries_when_l4_account_reports_trading_restrictions_unavailable(monkeypatch):
    """Card #1018 SA 12/28 ruling: when Worker L4 account read flags unreadable trading restrictions,
    node_recommend raises retryable premarket_risk_data_unavailable:trading_restrictions:... in pre_seal
    and writes nothing so capital is never allocated blind into restricted names."""
    from services import premarket_pipeline

    def restrictions_unavailable_prepare_policy(**kw):
        policy = dict(kw['policy'])
        policy['runtime'] = {
            'signal_date': kw['signal_date'],
            'l3_identity': {'ensemble': 'test'},
            'account': {
                'schema_version': 'l4-account-context-v1',
                'account_id': 1,
                'signal_date': kw['signal_date'],
                'complete': True,
                'nav': 1_000_000.0,
                'available_cash': 1_000_000.0,
                'holdings': [],
                'risk_data_unavailable': True,
                'risk_unavailable_layers': ['trading_restrictions'],
                'risk_unavailable_reason': 'trading_restrictions_unavailable:live_restriction_d1_incomplete_using_current_kv_safety_fallback',
                'risk_limits': {
                    'exposure_cap': 0.85,
                    'name_cap': 0.25,
                    'max_positions': 10,
                    'min_trade_value': 30000,
                    'buys_halted': True,
                    'max_per_sector': 3,
                    'correlation_threshold': 0.7,
                    'correlation_window': 60,
                    'min_correlation_overlap': 30,
                },
                'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
            },
            'predictions': kw['predictions'],
        }
        policy['_account_rewards'] = []
        return policy

    state, db, *_ = _setup_node_recommend_env(
        monkeypatch,
        with_bundle=True,
        prepare_policy_stub=restrictions_unavailable_prepare_policy,
    )
    progress = {'stage': None}
    token = premarket_pipeline._recommend_progress.set(progress)
    try:
        with pytest.raises(RuntimeError, match=r'^premarket_risk_data_unavailable:trading_restrictions:trading_restrictions_unavailable:'):
            asyncio.run(graph.node_recommend(state))
        assert progress['stage'] == 'pre_seal', f'must fail before seal, got {progress}'
        assert premarket_pipeline.failed_phase_status(
            'node_recommend',
            progress,
            RuntimeError('premarket_risk_data_unavailable:trading_restrictions:trading_restrictions_unavailable:DEGRADED_KV_FALLBACK'),
        ) == 'failed'
    finally:
        premarket_pipeline._recommend_progress.reset(token)
    assert db.query('SELECT * FROM paired_nav_frozen_manifests_v1', []) == []


def test_sa_1229_node_recommend_proceeds_when_restriction_deadline_sets_buys_halted_without_risk_data_unavailable(monkeypatch):
    """Card #1018 SA 12/29 ruling: past the restriction wait deadline (default 08:30 TW), Worker L4
    account context sets buys_halted=True WITHOUT risk_data_unavailable so node_recommend proceeds
    past the SA #2 retry guard and produces a formal plan with zero new buys and intact sells."""
    from services import premarket_pipeline

    def deadline_halted_prepare_policy(**kw):
        policy = dict(kw['policy'])
        policy['runtime'] = {
            'signal_date': kw['signal_date'],
            'l3_identity': {'ensemble': 'test'},
            'account': {
                'schema_version': 'l4-account-context-v1',
                'account_id': 1,
                'signal_date': kw['signal_date'],
                'complete': True,
                'nav': 1_000_000.0,
                'available_cash': 1_000_000.0,
                'holdings': [],
                'risk_limits': {
                    'exposure_cap': 0.85,
                    'name_cap': 0.25,
                    'max_positions': 10,
                    'min_trade_value': 30000,
                    'buys_halted': True,
                    'max_per_sector': 3,
                    'correlation_threshold': 0.7,
                    'correlation_window': 60,
                    'min_correlation_overlap': 30,
                },
                'fees': {'buy_cost': 0.001425, 'sell_cost': 0.004425},
            },
            'predictions': kw['predictions'],
        }
        policy['_account_rewards'] = []
        return policy

    state, *_ = _setup_node_recommend_env(
        monkeypatch,
        with_bundle=True,
        prepare_policy_stub=deadline_halted_prepare_policy,
    )
    import services.l4_risk_history as l4_rh
    monkeypatch.setattr(
        l4_rh,
        'load_canonical_risk_payloads',
        lambda **kw: (_ for _ in ()).throw(RuntimeError('reached_allocator_with_deadline_buys_halted')),
    )
    progress = {'stage': None}
    token = premarket_pipeline._recommend_progress.set(progress)
    try:
        with pytest.raises(RuntimeError, match='reached_allocator_with_deadline_buys_halted'):
            asyncio.run(graph.node_recommend(state))
    finally:
        premarket_pipeline._recommend_progress.reset(token)
