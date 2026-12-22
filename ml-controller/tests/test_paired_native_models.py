"""Model isolation tests use synthetic predictions, never investment results."""
from copy import deepcopy
from datetime import datetime, timezone
import json
import sqlite3

import pytest

from services.paired_native_models import prediction_arms, model_context_fields, validate_model_frame
from services.paired_native_runtime import build_capture_source
from services.paired_nav_journal import digest
from services.native_paper_source_capture import ImmutableNativeObjects
from test_native_paper_source_capture import Bucket
from test_native_paper_sandbox import native_runner, base_state, checksum, read_state

NOW = datetime(2026, 9, 7, 2, tzinfo=timezone.utc)
FRAME = {'input_id': '2026-09-07:rescore', 'stage': 'rescore', 'observed_at': NOW.isoformat()}


def packet(owner='ensemble'):
    models = {arm: {'model_identity': {'artifact_id': arm + '-ensemble', 'artifact_checksum': key * 64,
                'cohort_id': arm + '-cohort'},
                'predictions': {'2330': {'signal_raw': 'BUY', 'direction_accuracy': confidence}}}
              for arm, key, confidence in [('baseline', 'b', .9), ('candidate', 'c', .3)]}
    common = models['baseline']['predictions']
    variables = {'ML_CONTROLLER_URL': 'https://controller.fixture', 'SHIOAJI_PROXY_URL': 'https://broker.fixture'}
    result = {'owner': owner, 'candidate_checksum': 'c' * 64, 'baseline_checksum': 'b' * 64,
        'model_predictions': common, 'model_predictions_checksum': digest(common),
        'model_prediction_arms': models, 'model_prediction_arms_checksum': digest(models),
        'variables': variables, 'source_context': {'variables': variables,
            'frozen_kv': {'ml:config': '{}'}},
        'configuration': {'trading_config': {'intraday': {}, 'position': {'maxPositions': 5}}}, 'session_date': '2026-09-07'}
    if owner == 'atomic_strategy':
        shared = models['baseline']['model_identity']
        result['configuration']['formal_baseline_identity'] = {'artifact_id': shared['artifact_id'],
            'payload_checksum': shared['artifact_checksum'], 'cohort_id': shared['cohort_id']}
        for arm, value in models.items():
            value['model_identity'] = deepcopy(shared)
            value['input_identity'] = {'schema_version': 'atomic-native-input-v1', 'arm': arm,
                'definition_checksum': result['candidate_checksum'], 'slate_checksum': digest(['slate', arm]),
                'serving_manifest_digest': 'e' * 64, 'prepared_input_checksum': 'f' * 64,
                'predictions_checksum': digest(value['predictions'])}
        result['model_prediction_arms_checksum'] = digest(models)
    return result


def legacy_archived_rescore_record(p, arm, frame=FRAME):
    from services.paired_native_rescore_carry import rescore_prediction_arms
    from services.paired_nav_strategy_bundle import arm_configuration
    model = rescore_prediction_arms(p)[arm]
    trading_config = arm_configuration(p['configuration'], arm, signal_date=p['session_date'])
    req = {'url': 'https://controller.fixture/intraday/rescore', 'method': 'POST',
           'body': json.dumps({'today': p['session_date'], 'positions': [{'symbol': '2330', 'shares': 100,
               'entry_date': '2026-09-01', 'entry_price': 100, 'current_price': 100}]})}
    source_context = {
        'model_identity': deepcopy(model['model_identity']),
        'predictions_checksum': digest(model['predictions']),
        'trading_config_checksum': digest(trading_config),
        'session_date': p['session_date'],
    }
    if 'input_identity' in model:
        source_context['input_identity'] = deepcopy(model['input_identity'])
    return {
        'request': req,
        'response': {'status': 200, 'body': json.dumps({'results': []}), 'headers': {'content-type': 'application/json'}},
        'identity': {
            'operation': 'frozen_fetch',
            'request': req,
            'frame_id': frame['input_id'],
            'observed_at': frame['observed_at'],
            'source_context': source_context,
        },
    }


def capture(p, objects, clock=lambda: NOW, transport=None, domain_queries=None):
    def forbidden(*args, **kwargs):
        raise AssertionError('Frozen inference must not use external network')
    return build_capture_source(snapshot_id='s' * 64, packet=p, objects=objects,
        domain_queries=domain_queries or {}, kv_read=lambda key: None,
        clock=clock, transport=transport or forbidden)


@pytest.mark.parametrize('owner', ['ensemble', 'atomic_strategy'])
def test_retired_rescore_route_is_forbidden_and_unknown_arm_rejected(owner):
    original = packet(owner)
    before = deepcopy(original)
    source = capture(original, ImmutableNativeObjects(Bucket()))
    legacy_req = {'url': 'https://controller.fixture/intraday/rescore', 'method': 'POST', 'body': '{}'}
    with pytest.raises(ValueError, match='native_source_http_route_forbidden'):
        source.read('frozen_fetch', legacy_req, FRAME)
    for arm in ('baseline', 'candidate'):
        with pytest.raises(ValueError, match='native_source_http_route_forbidden'):
            source.for_arm(arm).read('frozen_fetch', legacy_req, FRAME)
    with pytest.raises(ValueError, match='unknown_model_arm'):
        source.for_arm('production')
    assert original == before


@pytest.mark.parametrize('owner', ['ensemble', 'atomic_strategy'])
def test_identical_market_request_is_shared_even_though_ml_models_differ(owner):
    calls = []
    class Response:
        status_code, text, headers = 200, '{"close":100}', {}
    def transport(*args, **kwargs):
        calls.append(args)
        return Response()
    source = capture(packet(owner), ImmutableNativeObjects(Bucket()), transport=transport)
    quote = {'url': 'https://broker.fixture/quote/2330', 'method': 'GET', 'body': ''}
    a = source.for_arm('baseline').read('frozen_fetch', quote, FRAME)
    b = source.for_arm('candidate').read('frozen_fetch', quote, FRAME)
    assert a == b and len(calls) == 1


@pytest.mark.parametrize('mutation,reason', [
    (lambda p: p.pop('model_prediction_arms'), 'arm_predictions_required'),
    (lambda p: p['model_prediction_arms'].pop('candidate'), 'model_arms_invalid'),
    (lambda p: p.update(model_prediction_arms_checksum='wrong'), 'model_arms_invalid'),
    (lambda p: p.update(owner='l4_alpha_ev'), 'model_arms_invalid'),
    (lambda p: p.update(candidate_checksum='d' * 64), 'arm_identity_mismatch'),
])
def test_missing_or_mislabeled_arm_cannot_fall_back_to_incumbent(mutation, reason):
    p = packet()
    mutation(p)
    with pytest.raises(ValueError, match=reason):
        prediction_arms(p)


def test_parent_must_bind_the_complete_model_pair_before_execution():
    p = packet()
    result = model_context_fields(p, p)
    assert result['model_prediction_arms'] == p['model_prediction_arms']
    with pytest.raises(ValueError, match='model_arms_parent_mismatch'):
        model_context_fields(p, {**p, 'model_prediction_arms_checksum': 'wrong'})
    p.pop('model_prediction_arms')
    with pytest.raises(ValueError, match='model_arms_parent_missing'):
        model_context_fields(p, p)


def test_ev_only_legacy_pair_keeps_shared_ml_and_cannot_gain_a_second_model():
    p = packet()
    p['owner'] = 'l4_alpha_ev'
    p.pop('model_prediction_arms')
    p.pop('model_prediction_arms_checksum')
    arms = prediction_arms(p)
    assert arms['baseline'] == arms['candidate']
    calls = []
    class Response:
        status_code, text, headers = 200, '{"close":100}', {}
    def transport(*args, **kwargs):
        calls.append(args)
        return Response()
    source = capture(p, ImmutableNativeObjects(Bucket()), transport=transport)
    quote = {'url': 'https://broker.fixture/quote/2330', 'method': 'GET', 'body': ''}
    assert source.read('frozen_fetch', quote, FRAME)['response']['status'] == 200
    assert len(calls) == 1


@pytest.mark.parametrize('owner', ['ensemble', 'atomic_strategy'])
def test_actual_worker_native_rescore_frame_is_observe_only_noop_and_replays_identically(native_runner, owner):
    from services.native_paper_sandbox import run_native_paper_frames
    from services.paired_native_runtime import KV_READ_POLICY
    p = packet(owner)
    p['configuration']['trading_config']['intraday']['rescoreEnabled'] = True
    p['configuration']['trading_config']['exit'] = {'swingHardStopPct': -.08, 'swingMaxHoldSessions': 20}
    raw = base_state()
    with sqlite3.connect(':memory:') as db:
        db.executescript(raw)
        db.execute("INSERT INTO paper_positions(account_id,symbol,name,shares,avg_cost,entry_price,entry_date) VALUES(2,'2330','fixture',100,100,100,'2026-09-01')")
        db.execute("INSERT INTO _native_private_kv VALUES('trading:config',?,NULL,NULL)",
            [json.dumps(p['configuration']['trading_config'])])
        raw = '\n'.join(db.iterdump())
    def forbidden_transport(method, url, **kwargs):
        raise AssertionError(f'native rescore no-op must not perform external HTTP: {method} {url}')
    objects = ImmutableNativeObjects(Bucket())
    source = capture(p, objects, transport=forbidden_transport)
    frame = {**FRAME, 'cron': '0 2 * * 1-5'}
    input_frame = {**frame, 'capture_kv_reads': True, 'kv_read_policy': KV_READ_POLICY}
    outputs = {}
    for arm in ('baseline', 'candidate'):
        outputs[arm] = run_native_paper_frames(state_sql=raw, state_checksum=checksum(raw),
            account_id=2, variables=p['variables'], frames=[frame], frame_inputs={frame['input_id']: input_frame},
            runner=native_runner, capture_source=source.for_arm(arm))
        validate_model_frame(p, arm, outputs[arm]['captured_inputs'][frame['input_id']])
        replay = run_native_paper_frames(state_sql=raw, state_checksum=checksum(raw),
            account_id=2, variables=p['variables'], frames=[frame],
            frame_inputs=outputs[arm]['captured_inputs'], runner=native_runner)
        assert replay['state_checksum'] == outputs[arm]['state_checksum']
        with read_state(outputs[arm]) as db:
            assert db.execute("SELECT value FROM _native_private_kv WHERE key LIKE 'intraday:warn:%'").fetchall() == []
    assert outputs['baseline']['state_checksum'] == outputs['candidate']['state_checksum']
    assert all(out['frames'][0]['result']['orders'] == [] for out in outputs.values())


@pytest.mark.parametrize('owner', ['ensemble', 'atomic_strategy'])
def test_archived_rescore_transcript_identity_still_validates_and_rejects_swapped_arm(owner):
    p = packet(owner)
    # New frames without /intraday/rescore responses pass cleanly.
    validate_model_frame(p, 'baseline', {**FRAME, 'responses': []})
    validate_model_frame(p, 'candidate', {**FRAME, 'responses': []})
    # Archived legacy frames with /intraday/rescore transcript records still validate sealed arm identity.
    a = legacy_archived_rescore_record(p, 'baseline')
    b = legacy_archived_rescore_record(p, 'candidate')
    validate_model_frame(p, 'baseline', {**FRAME, 'responses': [a]})
    validate_model_frame(p, 'candidate', {**FRAME, 'responses': [b]})
    with pytest.raises(ValueError, match='transcript_identity_mismatch'):
        validate_model_frame(p, 'candidate', {**FRAME, 'responses': [a]})
    with pytest.raises(ValueError, match='transcript_identity_mismatch'):
        validate_model_frame(p, 'baseline', {**FRAME, 'responses': [b]})


@pytest.mark.parametrize('owner', ['ensemble', 'atomic_strategy'])
def test_real_native_registration_freezes_both_model_identities(native_runner, owner):
    from services.paired_native_registration import register_allocation_pair
    from services.paired_nav_journal import freeze_snapshot, read_snapshot
    from services.native_paper_sandbox import native_runtime_manifest
    from test_paired_native_registration import calendar, NOW as REGISTER_AT
    from test_native_paper_bootstrap import fixture as source_fixture
    from test_native_paper_state import fixture as state_fixture
    from test_paired_nav_journal import DB
    source_db, query_source = source_fixture()
    try:
        db, p = DB(legacy_assessments=False), packet(owner)
        parent = freeze_snapshot(signal_date='2026-09-07', source_run_id='l3-models',
            snapshot_kind='allocation_context', content={key: p[key] for key in ('model_predictions', 'model_prediction_arms')},
            query=db.query, writer=db.writer, now=REGISTER_AT)
        config = {'trading_config': {'fees': {'commission': .001425, 'minCommission': 20,
            'tax': .003, 'dayTradeTax': .0015}}, 'risk_config': {'system': {'killSwitch': True}}}
        if owner == 'atomic_strategy':
            config['formal_baseline_identity'] = p['configuration']['formal_baseline_identity']
        allocation = {key: p[key] for key in ('owner', 'candidate_checksum', 'baseline_checksum',
            'model_predictions_checksum', 'model_prediction_arms_checksum')}
        allocation.update(pair_id='l3-registration', configuration=config, configuration_checksum=digest(config),
            allocation_context_snapshot_id=parent['snapshot_id'],
            **{arm: {'recommendations': state_fixture()['recommendations']} for arm in ('baseline', 'candidate')})
        seal = freeze_snapshot(signal_date='2026-09-07', source_run_id=allocation['pair_id'],
            snapshot_kind='allocation_pair', content=allocation, query=db.query, writer=db.writer, now=REGISTER_AT)
        objects = ImmutableNativeObjects(Bucket())
        domains = set(native_runtime_manifest(native_runner)['tables'].values())
        args = dict(snapshot_id=seal['snapshot_id'], query=db.query, writer=db.writer, objects=objects,
            domain_queries={d: query_source for d in domains}, kv_read=calendar, account_id=1,
            variables={}, kv_read_policy={'source': ['holiday:'], 'private': ['paper:']},
            runner=native_runner, now=REGISTER_AT)
        if owner == 'atomic_strategy':
            with pytest.raises(ValueError, match='atomic_comparison_root_missing'):
                register_allocation_pair(**args)
            return
        result = register_allocation_pair(**args)
        registered = read_snapshot(db.query, result['snapshot_id'])['payload']['content']
        assert registered['model_prediction_arms'] == p['model_prediction_arms']
        assert registered['model_prediction_arms_checksum'] == p['model_prediction_arms_checksum']
        assert registered['session_date'] == '2026-09-08'
        assert register_allocation_pair(**{**args, 'domain_queries': {}}) == result
    finally:
        source_db.close()


@pytest.mark.parametrize('fault', ['missing_arms', 'wrong_model', 'wrong_definition', 'wrong_arm',
    'wrong_prediction', 'mixed_manifest', 'mixed_prepared', 'missing_slate'])
def test_atomic_model_and_input_identities_cannot_be_interchanged(fault):
    p = packet('atomic_strategy')
    candidate = p['model_prediction_arms']['candidate']
    if fault == 'missing_arms': p.pop('model_prediction_arms')
    if fault == 'wrong_model': candidate['model_identity']['artifact_checksum'] = 'c' * 64
    if fault == 'wrong_definition': candidate['input_identity']['definition_checksum'] = 'd' * 64
    if fault == 'wrong_arm': candidate['input_identity']['arm'] = 'baseline'
    if fault == 'wrong_prediction': candidate['predictions']['2330']['direction_accuracy'] = .9
    if fault == 'mixed_manifest': candidate['input_identity']['serving_manifest_digest'] = 'd' * 64
    if fault == 'mixed_prepared': candidate['input_identity']['prepared_input_checksum'] = 'd' * 64
    if fault == 'missing_slate': candidate['input_identity'].pop('slate_checksum')
    if 'model_prediction_arms' in p:
        p['model_prediction_arms_checksum'] = digest(p['model_prediction_arms'])
    with pytest.raises(ValueError): prediction_arms(p)


def test_atomic_same_model_same_output_still_records_distinct_slate_and_empty_is_not_formal():
    p = packet('atomic_strategy')
    candidate = p['model_prediction_arms']['candidate']
    candidate['predictions'] = deepcopy(p['model_predictions'])
    candidate['input_identity']['predictions_checksum'] = digest(candidate['predictions'])
    p['model_prediction_arms_checksum'] = digest(p['model_prediction_arms'])
    arms = prediction_arms(p)
    assert arms['baseline']['model_identity'] == arms['candidate']['model_identity']
    assert arms['baseline']['input_identity'] != arms['candidate']['input_identity']
    candidate['predictions'] = {}
    candidate['input_identity']['predictions_checksum'] = digest({})
    p['model_prediction_arms_checksum'] = digest(p['model_prediction_arms'])
    assert prediction_arms(p)['candidate']['predictions'] == {}


def test_atomic_daily_predictions_advance_without_replacing_model_or_strategy():
    from services.paired_native_models import validate_prediction_carry
    previous = packet('atomic_strategy')
    current = deepcopy(previous)
    current['model_prediction_arms']['candidate']['predictions'] = {'1101': {'signal_raw': 'BUY', 'direction_accuracy': .8}}
    for arm, value in current['model_prediction_arms'].items():
        value['input_identity'].update(slate_checksum=digest(['next', arm]), prepared_input_checksum='a' * 64,
            predictions_checksum=digest(value['predictions']))
    current['model_prediction_arms_checksum'] = digest(current['model_prediction_arms'])
    validate_prediction_carry(previous, current)
    changed = deepcopy(current)
    changed['configuration']['formal_baseline_identity']['payload_checksum'] = 'd' * 64
    for value in changed['model_prediction_arms'].values(): value['model_identity']['artifact_checksum'] = 'd' * 64
    changed['model_prediction_arms_checksum'] = digest(changed['model_prediction_arms'])
    with pytest.raises(ValueError, match='carry_model_identity_changed'): validate_prediction_carry(previous, changed)
    changed = deepcopy(current)
    changed['candidate_checksum'] = 'd' * 64
    for value in changed['model_prediction_arms'].values(): value['input_identity']['definition_checksum'] = 'd' * 64
    changed['model_prediction_arms_checksum'] = digest(changed['model_prediction_arms'])
    with pytest.raises(ValueError, match='carry_atomic_definition_changed'): validate_prediction_carry(previous, changed)
    with pytest.raises(ValueError, match='carry_model_owner_changed'): validate_prediction_carry(previous, packet())


def test_held_outside_today_pool_reuses_latest_own_signal_for_archived_carry_compatibility():
    from services.paired_native_rescore_carry import build_rescore_carry, rescore_prediction_arms
    previous = packet()
    current = deepcopy(previous)
    current['session_date'] = '2026-09-08'
    for model in current['model_prediction_arms'].values():
        model['predictions'] = {'2317': {'signal_raw':'BUY','direction_accuracy':.7}}
    current['model_predictions'] = deepcopy(current['model_prediction_arms']['baseline']['predictions'])
    current['model_predictions_checksum'] = digest(current['model_predictions'])
    current['model_prediction_arms_checksum'] = digest(current['model_prediction_arms'])
    original = deepcopy(current)
    current['model_rescore_context'] = build_rescore_carry(current=current, previous=previous,
        held_symbols={'baseline':['2330'],'candidate':['2330']}, signal_date='2026-09-07',
        previous_snapshot_id='a'*64, previous_signal_date='2026-09-04')
    assert current['model_predictions'] == original['model_predictions']
    assert set(current['model_prediction_arms']['candidate']['predictions']) == {'2317'}
    assert rescore_prediction_arms(current)['candidate']['predictions']['2330']['direction_accuracy'] == .3
    clock = datetime(2026,9,8,2,tzinfo=timezone.utc)
    frame = {**FRAME, 'input_id':'2026-09-08:rescore', 'observed_at':clock.isoformat()}
    for arm in ('baseline', 'candidate'):
        record = legacy_archived_rescore_record(current, arm, frame=frame)
        validate_model_frame(current, arm, {**frame, 'responses': [record]})
    third = deepcopy(original);third['session_date']='2026-09-09'
    third['model_rescore_context'] = build_rescore_carry(current=third,previous=current,
        held_symbols={'baseline':['2330'],'candidate':['2330']},signal_date='2026-09-08',
        previous_snapshot_id='b'*64,previous_signal_date='2026-09-07')
    assert third['model_rescore_context']['carried']['candidate']['2330']['signal_date'] == '2026-09-04'
    assert rescore_prediction_arms(third)['candidate']['predictions']['2330']['direction_accuracy'] == .3
    bad = deepcopy(third)
    bad['model_rescore_context']['carried']['candidate']['2330']['model_identity'] = previous['model_prediction_arms']['baseline']['model_identity']
    bad['model_rescore_context']['context_checksum'] = digest({k:v for k,v in bad['model_rescore_context'].items() if k!='context_checksum'})
    with pytest.raises(ValueError, match='rescore_carry_source_invalid'):
        rescore_prediction_arms(bad)


def test_initial_held_symbol_without_own_forecast_never_borrows_incumbent_or_makes_neutral_prediction():
    from services.paired_native_rescore_carry import build_rescore_carry
    current = packet()
    with pytest.raises(ValueError, match='rescore_held_history_missing'):
        build_rescore_carry(current=current,previous=None,
            held_symbols={'baseline':[],'candidate':['9999']},signal_date='2026-09-04')
