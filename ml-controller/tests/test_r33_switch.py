"""R33-NEW-15 switch packet and step order. Synthetic fixtures only; nothing is written."""
from copy import deepcopy
from datetime import datetime, timezone

import pytest

from services import r33_switch
from services.paired_nav_journal import digest
from services.paper_strategy_mode import MLP_MODE, R33_MODE
from test_r33_l4_equal7 import _calibration, _ensemble

NOW = datetime(2026, 11, 9, 8, tzinfo=timezone.utc)
OLD = {'schema_version': 'paired-nav-formal-ml-baseline-v1', 'artifact_id': 'active8-ensemble:old:0123',
       'cohort_id': 'old', 'payload_checksum': '1' * 64, 'base_artifact_set_checksum': '2' * 64}
RUNTIME_KEY = 'ml:active8:paper_runtime_approval:v1:r31-20261031'
TEST_NR_THRESHOLDS = {
    'hac_level': 0.90,
    'min_upper_bound': 0.0,
    'min_paired_days': 20,
    'recipe_bh_q': 0.10,
    'recipe_net_excess_insufficient': 'undetermined',
}
LIVE_SERVING_MODELS = ('LightGBM', 'ExtraTrees', 'TabM', 'GNN')


def _nonregression_provenance(
    *,
    series_sha256: str,
    new_cohort_id: str = 'c1',
    prev_cohort_id: str = 'old',
    serving_models=LIVE_SERVING_MODELS,
):
    import json
    doc = {
        'schema_version': r33_switch.NONREGRESSION_PROVENANCE_SCHEMA,
        'generated_at': '2026-11-08T12:00:00+00:00',
        'new_cohort_id': new_cohort_id,
        'prev_cohort_id': prev_cohort_id,
        'serving_models': list(serving_models),
        'outputs': {'series_sha256': series_sha256},
    }
    return json.dumps(doc, sort_keys=True).encode('utf-8')


def _merged():
    from services.l4_allocation_contract import inherited_sparse_controls
    config = {'position': {'maxPositions': 3}, 'fees': {'commission': .001, 'tax': .003}, 'ranking': {'enabled': True},
              'exit': {'hardStopPct': -.1}}
    constraints = {'exposure_cap': .9, 'name_cap': .3, 'min_weight': .03, 'max_positions': 3, 'buy_cost': .001,
                   'sell_cost': .004, **inherited_sparse_controls(config)}
    config['l4Distribution'] = {'scope': 'paper', 'operating_mode': MLP_MODE, 'strategy_role': 'B',
                                'artifact': {'model_checksum': 'o' * 64, 'l3_identity': OLD},
                                'constraints': constraints, 'sealedExecution': {'kept': True},
                                'opb': {'enabled': True, 'arms': [{'id': 'base', 'constraints': {}}],
                                        'approved_policy_identity': 'f0' * 32}}
    return config


def _bundle():
    MODELS = ("LightGBM", "ExtraTrees", "TabM", "GNN")  # the live core4 roster
    from services.r33_monthly_lifecycle import BUNDLE_SCHEMA, PROMOTION_DECISION
    return {'schema_version': BUNDLE_SCHEMA, 'status': 'sealed', 'cohort_id': 'c1', 'manifest_checksum': 'f' * 64,
            'knowledge_cutoff_date': '2026-11-02', 'full_fit_signal_date_max': '2026-10-26',
            'training_run_id': 'run-r33', 'promotion_decision': PROMOTION_DECISION,
            'artifacts': {m: {'artifact_id': f'{m}:c1', 'version': m + '-v1', 'checksum': 'sha256:' + 'a' * 64,
                              'artifact_path': f'gs://x/{m}', 'metadata_path': f'gs://x/{m}.json', 'state': 'offline_passed'}
                          for m in MODELS},
            'calibration': {'payload_checksum': '5' * 64},
            'oof_checks': {'path': 'r33/monthly_candidates/c1/oof_checks.json', 'checksum': 'c' * 64, 'status': 'pass',
                           'sealed_status': 'pass', 'pit_certified': True, 'pit_certification_sha256': '9' * 64}}


def _sanity(table, fees, **changes):
    """A passing B-1 result for exactly this table at the granted round trip (synthetic)."""
    from services.r33_crossfit_serving import SANITY_SCHEMA
    from services.r33_ensemble import round_trip_cost
    return {'schema_version': SANITY_SCHEMA, 'passed': True, 'reasons': [], 'round_trip_cost': round_trip_cost(fees),
            'serving_table_checksum': table['payload_checksum'], 'in_sample': True, **changes}


def _oof_checks_report(schema=None, gates=('crossfit_above_cost', 'net_of_cost')):
    """The parsed sealed v3 OOF checks receipt (check_oof_checks_report verified its bytes)."""
    from services.r33_oof_checks import SCHEMA
    return {'result': {'schema_version': schema or SCHEMA, 'checks': {'inversion': {'gates': dict.fromkeys(gates, True)}}},
            'gate_cost': {'round_trip_cost': 0.00585}}


def _nonregression(cohort_id='c1', bundle_sha256='d' * 64, recipe=('LightGBM',), diffs=None, n_days=20):
    """Valid synthetic #619 nonregression_series.json payload (raw_bytes, sha256)."""
    from datetime import date, timedelta
    import hashlib
    import json
    base = date(2026, 10, 1)
    days = []
    cur = base
    while len(days) < n_days:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)

    def _vals(key):
        if diffs is None:
            return [0.001 + (0.0001 if i % 2 == 0 else -0.00005) for i in range(n_days)]
        if isinstance(diffs, dict):
            return list(diffs.get(key, [0.001] * n_days))
        return list(diffs)

    series = []
    for metric in ('net_excess', 'residual_ic'):
        vals = _vals(('composition', None, metric))
        series.append({'check': 'composition', 'member': None, 'metric': metric,
                       'days': [{'date': d, 'diff': v} for d, v in zip(days, vals)]})
    for member in recipe:
        for metric in ('net_excess', 'residual_ic'):
            vals = _vals(('recipe', member, metric))
            series.append({'check': 'recipe', 'member': member, 'metric': metric,
                           'days': [{'date': d, 'diff': v} for d, v in zip(days, vals)]})
    doc = {'kind': r33_switch.NONREGRESSION_KIND, 'cohort_id': cohort_id,
           'lifecycle_receipt_sha256': bundle_sha256, 'series': series}
    raw = json.dumps(doc, sort_keys=True).encode('utf-8')
    return raw, hashlib.sha256(raw).hexdigest()


def _inputs():
    from services.active8_paper_admission import RUNTIME_SCHEMA
    merged = _merged()
    raw = {'exit': {'hardStopPct': -.1}, 'l4Distribution': deepcopy(merged['l4Distribution'])}
    configuration = {'trading_config': merged, 'risk_config': {'position': {'maxSingleNamePct': .1}},
                     'allocator_source_identity': {'l4_portfolio.py': 'a' * 64},
                     'l3_inference_source_identity': {'active8_paper_admission.py': 'b' * 64,
                                                      'active8_nav_adoption.py': 'c' * 64},
                     'native_execution_policy': {'schema_version': 'paired-nav-execution-policy-v1',
                                                 'execution_owner_version': 'native-paper-v1:' + 'd' * 64,
                                                 'variables': {'LIVE_EXECUTION_CLIENT_ENABLED': '0'}}}
    old_admission = {'approved_at': '2026-10-12T01:59:00Z', 'configuration': deepcopy(configuration),
                     'strategy_bundle': {'candidate_l3_identity': OLD}}
    prior = {'schema_version': RUNTIME_SCHEMA, 'admission': old_admission, 'configuration': deepcopy(configuration),
             'scope': 'paper', 'approved': True, 'maturity_transfer': False, 'efficacy_status': 'unproven',
             'source_reference': 'SYNTHETIC', 'approved_at': '2026-10-31T00:00:00Z'}
    prior['approval_checksum'] = digest(prior)
    nr_raw, nr_sha = _nonregression(cohort_id='c1', bundle_sha256='d' * 64)
    prov_raw = _nonregression_provenance(series_sha256=nr_sha, new_cohort_id='c1', prev_cohort_id='old')
    return dict(raw_config=raw, merged_config=merged, prior=prior, old_admission=old_admission,
                pointer={**{k: OLD[k] for k in r33_switch.IDENTITY_KEYS}, 'promoted_at': 'x'}, current_plan_id='p' * 64,
                bundle=_bundle(), bundle_path='r33/monthly_candidates/c1/bundle.json', bundle_sha256='d' * 64,
                serving_table=_calibration(), training_label_known_max='2026-10-30',
                source_evidence={'evidence_files': {'tests.xml': 'e' * 64}},
                exit_rules={'swingHardStopPct': -.08, 'swingMaxHoldSessions': 20},
                business_date='2026-11-09', effective_signal_date='2026-11-10',
                wei_approval={'approved': True, 'scope': 'paper', 'approved_at': '2026-11-08T12:00:00Z',
                              'source_reference': 'SYNTHETIC TEST ONLY'},
                source_reference='SYNTHETIC TEST ONLY', approved_at='2026-11-08T14:00:00Z', runtime_key=RUNTIME_KEY,
                runtime_before=deepcopy(prior), archive_uri='gs://stockvision-models/r33/monthly_candidates/c1/bundle.json',
                serving_sanity=_sanity(_calibration(), merged['fees']), oof_checks_report=_oof_checks_report(), now=NOW,
                nonregression_receipt=nr_raw, nonregression_sha256=nr_sha,
                nonregression_thresholds=dict(TEST_NR_THRESHOLDS),
                nonregression_provenance=prov_raw, live_serving_models=list(LIVE_SERVING_MODELS))


def test_prepare_builds_a_cutover_that_serving_accepts():
    from services.r33_cutover import verify_serving
    inputs = _inputs()
    before = deepcopy(inputs)
    packet = r33_switch.prepare(**inputs)
    assert inputs == before
    assert packet['ensemble'] == _ensemble()
    approval, admission = packet['approval'], packet['admission']
    verify_serving(approval, admission, packet['ensemble'])
    evidence = approval['approved_r33_cutover']
    assert evidence['economics_change_scope'] == [
        'trading:config.l4Distribution.artifact', 'trading:config.l4Distribution.operating_mode',
        'trading:config.l4Distribution.opb.approved_policy_identity', 'trading:config.exit.swingHardStopPct',
        'trading:config.exit.swingMaxHoldSessions']
    assert evidence['first_night'] == {'supersedes_plan_policy_identity': 'f0' * 32, 'effective_signal_date': '2026-11-10'}
    policy = approval['configuration']['trading_config']['l4Distribution']
    assert policy['operating_mode'] == R33_MODE and policy['sealedExecution'] == {'kept': True}
    assert approval['configuration']['trading_config']['exit'] == {'hardStopPct': -.1, 'swingHardStopPct': -.08,
                                                                    'swingMaxHoldSessions': 20}
    raw = packet['writes']['kv-config']['after']
    assert raw['l4Distribution'] == policy and raw['exit']['swingMaxHoldSessions'] == 20
    assert set(raw) == set(inputs['raw_config'])
    row = packet['ensemble_row']
    assert row['knowledge_cutoff_date'] == '2026-10-26' and row['schema_version'] == 'active8-oof-ensemble-serving-artifact-v1'
    assert packet['roster'] == {'model_order': list(_ensemble()['model_order']), 'source': 'sealed_bundle_serving_table'}
    assert packet['serving_sanity'] == inputs['serving_sanity']
    from services.r33_oof_checks import SCHEMA as OOF_CHECKS_SCHEMA
    assert packet['oof_checks'] == {'schema_version': OOF_CHECKS_SCHEMA, 'checksum': 'c' * 64,
                                    'gates': ['crossfit_above_cost', 'net_of_cost']}
    assert any('l3_identity_changed' in line for line in packet['expected_after_cutover'])
    assert packet['writes']['grant'] == {'key': RUNTIME_KEY, 'before': inputs['prior'], 'after': approval}


@pytest.mark.parametrize('fault', ['prior_not_live_config', 'prior_admission', 'pointer_moved', 'exit_rules_missing',
                                   'bundle_not_pass', 'pit', 'bundle_path', 'serving_table_source', 'label_after_signal',
                                   'raw_without_policy', 'constraints', 'raw_policy_differs', 'sanity_failed',
                                   'sanity_other_table', 'sanity_other_cost', 'sanity_missing', 'oof_checks_v2',
                                   'oof_checks_gate_missing', 'oof_checks_missing'])
def test_prepare_fails_closed(fault):
    inputs = _inputs()
    edits = {
        'prior_not_live_config': lambda: inputs['merged_config']['fees'].update(tax=0),
        'prior_admission': lambda: inputs.update(old_admission={**inputs['old_admission'], 'approved_at': 'x'}),
        'pointer_moved': lambda: inputs['pointer'].update(payload_checksum='3' * 64),
        'exit_rules_missing': lambda: inputs['exit_rules'].pop('swingMaxHoldSessions'),
        'bundle_not_pass': lambda: inputs['bundle']['oof_checks'].update(status='fail'),
        'pit': lambda: inputs['bundle']['oof_checks'].update(pit_certified=False),
        'bundle_path': lambda: inputs.update(bundle_path='r33/monthly_candidates/c2/bundle.json'),
        'serving_table_source': lambda: inputs['bundle']['calibration'].update(payload_checksum='6' * 64),
        'label_after_signal': lambda: inputs.update(training_label_known_max='2026-11-09'),
        'raw_without_policy': lambda: inputs['raw_config'].pop('l4Distribution'),
        'constraints': lambda: inputs['merged_config']['l4Distribution']['constraints'].update(max_positions=4),
        'raw_policy_differs': lambda: inputs['raw_config']['l4Distribution'].update(scope='live'),
        'sanity_failed': lambda: inputs['serving_sanity'].update(passed=False, reasons=['top_block_not_above_cost']),
        'sanity_other_table': lambda: inputs['serving_sanity'].update(serving_table_checksum='0' * 64),
        'sanity_other_cost': lambda: inputs['serving_sanity'].update(round_trip_cost=0.0018),
        'sanity_missing': lambda: inputs.update(serving_sanity=None),
        'oof_checks_v2': lambda: inputs.update(oof_checks_report=_oof_checks_report('r33-oof-checks-v2')),
        'oof_checks_gate_missing': lambda: inputs.update(oof_checks_report=_oof_checks_report(gates=('crossfit_above_cost',))),
        'oof_checks_missing': lambda: inputs.update(oof_checks_report={}),
    }
    edits[fault]()
    with pytest.raises((RuntimeError, ValueError)):
        r33_switch.prepare(**inputs)


def _observed(packet, *, done=()):
    writes = packet['writes']
    observed = {w['key']: deepcopy(w['after'] if name in done else w['before']) for name, w in writes.items()}
    observed['r33_row'] = dict(packet['ensemble_row']) if 'r33-row' in done else None
    observed['pointer'] = ({k: packet['ensemble_row'][k] for k in r33_switch.IDENTITY_KEYS} if 'promotion' in done
                           else dict(packet['baseline_pointer']))
    return observed


def test_steps_run_strictly_in_order_and_roll_back_in_reverse():
    packet = r33_switch.prepare(**_inputs())
    for count in range(len(r33_switch.STEPS) + 1):
        done = r33_switch.STEPS[:count]
        step, states = r33_switch.next_step(packet, _observed(packet, done=done))
        assert step == (r33_switch.STEPS[count] if count < len(r33_switch.STEPS) else None)
        assert r33_switch.rollback_step(packet, _observed(packet, done=done))[0] == (done[-1] if done else None)
    # A later step done before an earlier one, or any foreign value, is drift.
    for observed in (_observed(packet, done=('admission',)), _observed(packet, done=('kv-config', 'r33-row'))):
        with pytest.raises(RuntimeError, match='live_state_drift'):
            r33_switch.next_step(packet, observed)
    foreign = _observed(packet)
    foreign['trading:config'] = {'other': True}
    with pytest.raises(RuntimeError, match='live_state_drift:kv-config=drift'):
        r33_switch.next_step(packet, foreign)
    changed_row = _observed(packet, done=r33_switch.STEPS[:4])
    changed_row['r33_row']['archive_uri'] = 'gs://elsewhere'
    with pytest.raises(RuntimeError, match='r33-row=drift'):
        r33_switch.next_step(packet, changed_row)


def test_the_roster_echo_is_not_read_and_a_failed_sanity_in_the_packet_is_refused():
    """Q7 A: the cutover never reads ml:adaptive_params; B-1 is re-checked at every activation."""
    import inspect
    assert 'meta_layer' not in inspect.signature(r33_switch.prepare).parameters
    assert not hasattr(r33_switch, 'roster_status')
    packet = r33_switch.prepare(**_inputs())
    packet['serving_sanity'] = {**packet['serving_sanity'], 'passed': False, 'reasons': ['net_of_cost_lower_bound_not_positive']}
    packet['packet_checksum'] = digest({k: v for k, v in packet.items() if k != 'packet_checksum'})
    with pytest.raises(RuntimeError, match='serving_curve_sanity_failed:net_of_cost_lower_bound_not_positive'):
        r33_switch.validate_packet(packet, now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


def test_check_prior_requires_the_live_grant():
    inputs = _inputs()
    args = dict(merged_config=inputs['merged_config'], admission=inputs['old_admission'], pointer=inputs['pointer'])
    r33_switch.check_prior(inputs['prior'], live_prior=deepcopy(inputs['prior']), **args)
    with pytest.raises(RuntimeError, match='prior_not_active_grant'):
        r33_switch.check_prior(inputs['prior'], live_prior={**inputs['prior'], 'approved_at': 'later'}, **args)


def _reapprove(packet, edit):
    approval = packet['approval']
    edit(approval)
    approval.pop('approval_checksum')
    approval['approval_checksum'] = digest(approval)
    packet['writes']['grant']['after'] = approval


def _tamper_nonregression_text(packet):
    import json
    doc = json.loads(packet['nonregression']['receipt_text'])
    doc['series'][0]['days'][0]['diff'] = 9.999
    packet['nonregression']['receipt_text'] = json.dumps(doc, sort_keys=True)


def _reseal_blocking_nonregression(packet):
    raw, sha = _nonregression(cohort_id='c1', bundle_sha256='d' * 64, diffs=[-0.05] * 20)
    rec = r33_switch.check_nonregression_receipt(
        raw, expected_sha256=sha, cohort_id='c1', bundle_sha256='d' * 64,
        roster=packet['ensemble']['model_order'],
        hac_level=TEST_NR_THRESHOLDS['hac_level'],
        min_upper=TEST_NR_THRESHOLDS['min_upper_bound'],
        min_paired_days=TEST_NR_THRESHOLDS['min_paired_days'],
        recipe_bh_q=TEST_NR_THRESHOLDS['recipe_bh_q'],
        recipe_net_excess_insufficient=TEST_NR_THRESHOLDS['recipe_net_excess_insufficient'])
    rec['provenance'] = r33_switch.check_nonregression_provenance(
        _nonregression_provenance(series_sha256=sha),
        series_sha256=sha, cohort_id='c1', prev_cohort_id='old', serving_models=LIVE_SERVING_MODELS)
    packet['nonregression'] = rec


def _tamper_nonregression_thresholds(packet):
    raw, sha = _nonregression(cohort_id='c1', bundle_sha256='d' * 64, diffs=[-0.05] * 20)
    rec = r33_switch.check_nonregression_receipt(
        raw, expected_sha256=sha, cohort_id='c1', bundle_sha256='d' * 64,
        roster=packet['ensemble']['model_order'],
        hac_level=0.90, min_upper=-10.0, min_paired_days=20,
        recipe_bh_q=0.10, recipe_net_excess_insufficient='undetermined')
    rec['provenance'] = r33_switch.check_nonregression_provenance(
        _nonregression_provenance(series_sha256=sha),
        series_sha256=sha, cohort_id='c1', prev_cohort_id='old', serving_models=LIVE_SERVING_MODELS)
    assert rec['would_block_cutover'] is False
    packet['nonregression'] = rec


RESEALED_EDITS = {
    'admission_before': (lambda p: p['writes']['admission'].update(before={'other': True}),
                         'packet_writes_not_the_validated_values'),
    'kv_key': (lambda p: p['writes']['kv-config'].update(key='trading:config:v2'), 'packet_writes_not_the_validated_values'),
    'admission_key': (lambda p: p['writes']['admission'].update(key='ml:active8:paper_admission:v2'),
                      'packet_writes_not_the_validated_values'),
    'serving_table': (lambda p: p.update(serving_table={**p['serving_table'], 'x': 1}), 'serving_table_not_the_ensemble_table'),
    'ensemble_row': (lambda p: p['ensemble_row'].update(archive_uri=''), 'paired_nav_l3_artifact_registry_mismatch'),
    'scope_subset': (lambda p: p['writes']['kv-config']['after']['exit'].pop('swingMaxHoldSessions'),
                     'raw_config_not_the_granted_change'),
    'runtime_approval': (lambda p: _reapprove(p, lambda a: a.update(efficacy_status='proven')),
                         'active8_paper_runtime_approval_invalid'),
    'evidence': (lambda p: _reapprove(p, lambda a: a['approved_r33_cutover']['candidate_bundle'].update(sha256='0' * 64)),
                 'ensemble_mismatch'),
    'oof_checks_dropped': (lambda p: p.pop('oof_checks'), 'packet_oof_checks_not_the_sealed_v3_receipt'),
    'oof_checks_stale': (lambda p: p['oof_checks'].update(schema_version='r33-oof-checks-v2'),
                         'packet_oof_checks_not_the_sealed_v3_receipt'),
    'oof_checks_other': (lambda p: p['oof_checks'].update(checksum='0' * 64), 'packet_oof_checks_not_the_sealed_v3_receipt'),
    'oof_checks_gate': (lambda p: p['oof_checks'].update(gates=['crossfit_above_cost']),
                        'packet_oof_checks_not_the_sealed_v3_receipt'),
    'nonregression_dropped': (lambda p: p.pop('nonregression'), 'packet_nonregression_invalid'),
    'nonregression_text_edited': (_tamper_nonregression_text, 'nonregression_sha256_mismatch'),
    'nonregression_blocking_resealed': (_reseal_blocking_nonregression, 'packet_nonregression_invalid'),
    'nonregression_thresholds_weakened': (_tamper_nonregression_thresholds, 'packet_nonregression_invalid'),
    'nonregression_record_edited': (lambda p: p['nonregression']['metrics'][0].update(hac90_upper=0.999),
                                    'packet_nonregression_invalid'),
}


@pytest.mark.parametrize('edit', sorted(RESEALED_EDITS))
def test_validate_packet_refuses_each_resealed_edit(edit):
    packet = r33_switch.prepare(**_inputs())
    r33_switch.validate_packet(deepcopy(packet), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)
    change, message = RESEALED_EDITS[edit]
    change(packet)
    r33_switch.seal(packet)
    with pytest.raises((RuntimeError, ValueError), match=message):
        r33_switch.validate_packet(packet, now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


def _publish_r33_dry_run(monkeypatch, *, registry_edit=None, ranking=None, paper=True):
    """The original atomic publisher (dry run) on a prepared R33 cutover. D1, structure and paper
    adoption are stubbed; the base-artifact contract and the ranking gate run for real."""
    import json
    from services import active8_bundle_transaction, active8_paper_admission
    from services import model_artifact_registry as registry, model_serving_resolver
    packet = r33_switch.prepare(**_inputs())
    row = {**packet['ensemble_row'], 'state': 'candidate', 'production_effect': 0}
    evidence = {'registration': {'oof_promotion_evidence': {
        'schema_version': 'model-cpcv-evidence-v1', 'method': 'outer_purged_walk_forward_rank_ic', 'folds': 7,
        'decision': 'PASS'}}}
    rows = [{**item, 'model_name': name, 'candidate_type': 'oof_full_fit_release', 'training_run_id': row['training_run_id'],
             'artifact_path': f'universal/{name}.joblib', 'metadata_path': f'universal/{name}.json',
             'state': 'offline_strong_pass', 'offline_evidence_json': json.dumps(evidence)}
            for name, item in packet['ensemble']['base_artifacts'].items()]
    if registry_edit:
        registry_edit(rows)
    calls = []
    monkeypatch.setattr(registry, 'assess_ensemble_qualifications',
                        lambda payload: calls.append(payload) or {'ranking': ranking or {'decision': 'FAIL', 'blockers': ['x']}})
    monkeypatch.setattr(model_serving_resolver, '_artifact_structure_block_reason', lambda *a, **k: None)
    monkeypatch.setattr(active8_bundle_transaction, 'prepare_bundle_transaction',
                        lambda **k: {'guards': [], 'recovered_existing_commit': False, 'current_pointers': []})
    monkeypatch.setattr(active8_paper_admission, 'prepare_paper_adoption',
                        lambda **k: {'admission': k['admission'], 'configuration': {}})
    result = registry.run_active8_ensemble_bundle_promotion_controller(
        training_run_id=row['training_run_id'], registry_rows=rows, d1_pointers=[], ensemble_rows=[row],
        ensemble_artifact_id=row['artifact_id'], ensemble_payload_checksum=row['payload_checksum'],
        evaluation_business_date=packet['admission']['business_date'], paper_admission=packet['admission'] if paper else None,
        confirm=False, reason='r33_cutover')
    return result, calls


def test_publisher_admits_the_r33_full_fit_bundle_without_the_active8_ranking_gate(monkeypatch):
    # R33 base artifacts bind artifact_id/version/checksum; their rows are oof_full_fit_release.
    # The active8 ranking gate (d952019c, "for non-R33 Paper") does not apply: R33's gate is its OOF checks.
    result, calls = _publish_r33_dry_run(monkeypatch)
    assert result['status'] == 'dry_run' and result['can_promote'] is True, result
    assert result['release_models'] == sorted(_bundle()['artifacts']) and calls == []
    assert 'paper_ranking_override' not in result


@pytest.mark.parametrize('edit,decision', [
    (lambda rows: rows[0].update(checksum='sha256:' + '0' * 64), 'active8_bundle_contract_invalid'),
    (lambda rows: rows[0].update(version='other'), 'active8_bundle_contract_invalid'),
    (lambda rows: rows[0].update(candidate_type='manual_hotfix'), 'active8_bundle_incomplete'),
    (lambda rows: rows[0].update(state='rejected'), 'active8_bundle_contract_invalid'),
    (lambda rows: rows[0].update(artifact_id='other:v1:oof_full_fit_release'), 'active8_bundle_incomplete'),
])
def test_publisher_still_binds_each_r33_base_artifact(monkeypatch, edit, decision):
    result, _ = _publish_r33_dry_run(monkeypatch, registry_edit=edit)
    assert result['status'] == 'blocked' and result['decision'] == decision


def test_publisher_never_adopts_an_r33_object_without_its_paper_admission(monkeypatch):
    # No R33 NAV adoption exists (active8_nav_inference refuses it); the publisher blocks first.
    result, calls = _publish_r33_dry_run(monkeypatch, paper=False)
    assert result['status'] == 'blocked' and result['decision'] == 'r33_requires_paper_admission' and calls == []


# ---- same-cohort recalibration (L3-EV-STEP): only the serving estimator changes ----

def _hinge_calibration():
    from services import r33_crossfit_serving as serving
    curve = dict(kind='hinge', intercept=-0.001, slope=0.028, knot=0.5, knot_quantile=0.85, score_cap=1.0)
    quantiles = [-1.0 + 0.1 * i for i in range(21)]
    return serving._build_hinge_payload(
        curve=curve, variant='mean_z', horizon_sessions=5, model_order=list(_ensemble()['model_order']),
        diagnostics={}, score_quantiles=quantiles,
        inputs={'estimator': serving.HINGE_ESTIMATOR, 'source_calibration_checksum': '5' * 64})


def _recalibration_inputs():
    """The live state is the first R33 cutover's (cohort c1, legacy step table, its grant in KV);
    the new object swaps in the hinge table."""
    first = r33_switch.prepare(**_inputs())
    live, grant = first['ensemble'], first['approval']
    inputs = _inputs()
    inputs.update(raw_config=deepcopy(first['writes']['kv-config']['after']),
                  merged_config=deepcopy(grant['configuration']['trading_config']), prior=deepcopy(grant),
                  old_admission=deepcopy(first['admission']), runtime_before=deepcopy(grant),
                  pointer={**{k: live[k] for k in r33_switch.IDENTITY_KEYS}, 'promoted_at': 'x'},
                  serving_table=_hinge_calibration(), live_ensemble=deepcopy(live),
                  serving_sanity=_sanity(_hinge_calibration(), grant['configuration']['trading_config']['fees']),
                  nonregression_receipt=None, nonregression_sha256=None, nonregression_thresholds=None,
                  nonregression_provenance=None, live_serving_models=None)
    new = _hinge_calibration()
    approval = {'schema_version': r33_switch.RECALIBRATION_SCHEMA, 'approved': True, 'scope': 'paper_r33_recalibration',
                'cohort_id': 'c1', 'from_serving_table_checksum': live['serving_calibration']['payload_checksum'],
                'to_estimator': new['inputs']['estimator'], 'to_serving_table_checksum': new['payload_checksum'],
                'approved_at': '2026-11-08T13:00:00Z', 'source_reference': 'SYNTHETIC TEST ONLY'}
    return inputs, approval


def test_a_same_cohort_estimator_swap_needs_wei_approval_and_then_serves():
    from services.r33_crossfit_serving import HINGE_ESTIMATOR, table_name
    from services.r33_cutover import verify_serving
    inputs, approval = _recalibration_inputs()
    with pytest.raises(RuntimeError, match='same_cohort_recalibration_requires_wei_approval'):
        r33_switch.prepare(**inputs)
    packet = r33_switch.prepare(**inputs, recalibration_approval=approval)
    verify_serving(packet['approval'], packet['admission'], packet['ensemble'])
    r33_switch.validate_packet(packet, now=NOW)
    live = inputs['live_ensemble']
    assert packet['ensemble']['cohort_id'] == live['cohort_id'] and packet['ensemble']['payload_checksum'] != live['payload_checksum']
    assert {k for k in live if packet['ensemble'][k] != live[k]} == {'serving_calibration', 'artifact_id', 'payload_checksum'}
    calibration = packet['approval']['approved_r33_cutover']['calibration']
    assert calibration['serving_table_checksum'] == approval['to_serving_table_checksum']
    assert calibration['serving_table_path'] == f'r33/monthly_candidates/c1/{table_name(HINGE_ESTIMATOR)}'
    assert packet['recalibration']['from']['serving_table_checksum'] == approval['from_serving_table_checksum']
    assert packet['recalibration']['to']['estimator'] == HINGE_ESTIMATOR
    # A dropped record is caught at activation (the seal is recomputed to show it is the validators).
    stripped = r33_switch.seal(dict(packet, recalibration=None))
    with pytest.raises(RuntimeError, match='same_cohort_recalibration_requires_wei_approval'):
        r33_switch.validate_packet(stripped, now=NOW)


@pytest.mark.parametrize('fault', ['other_cohort', 'other_from', 'other_to', 'other_estimator', 'not_approved',
                                   'extra_field', 'no_reference', 'no_time', 'bad_time', 'future_time',
                                   'live_not_pointer', 'other_bundle', 'new_bundle', 'same_estimator', 'live_tampered',
                                   'prior_not_cutover', 'exit_rules_changed'])
def test_a_recalibration_fails_closed(fault):
    inputs, approval = _recalibration_inputs()
    live = inputs['live_ensemble']
    edits = {
        'other_cohort': lambda: approval.update(cohort_id='c2'),
        'other_from': lambda: approval.update(from_serving_table_checksum='0' * 64),
        'other_to': lambda: approval.update(to_serving_table_checksum='0' * 64),
        'other_estimator': lambda: approval.update(to_estimator='r33-purged-crossfit-recalibrated-v1'),
        'not_approved': lambda: approval.update(approved='yes'),
        'extra_field': lambda: approval.update(note='x'),
        'no_reference': lambda: approval.update(source_reference=' '),
        'live_not_pointer': lambda: inputs.update(live_ensemble=_ensemble(_calibration(ys=(-0.03, 0.0, 0.01, 0.03)))),
        'other_bundle': lambda: inputs.update(live_ensemble={**live, 'source_bundle': {**live['source_bundle'], 'sha256': 'e' * 64}}),
        # A self-consistent new object from another sealed bundle of the same cohort.
        'new_bundle': lambda: inputs.update(bundle_sha256='e' * 64),
        'same_estimator': lambda: inputs.update(
            serving_table=_calibration(ys=(-0.03, 0.0, 0.01, 0.03)),
            serving_sanity=_sanity(_calibration(ys=(-0.03, 0.0, 0.01, 0.03)), inputs['merged_config']['fees'])),
        'no_time': lambda: approval.pop('approved_at'),
        'bad_time': lambda: approval.update(approved_at='tonight'),
        'future_time': lambda: approval.update(approved_at='2099-01-01T00:00:00Z'),
        # The DB column and the payload agree, but the object no longer recomputes to its checksum.
        'live_tampered': lambda: live['serving_calibration']['blocks'][0].update(mean_excess=0.5),
        # A grant that is not (and does not pin) the R33 cutover grant does not own the live table.
        'prior_not_cutover': lambda: _replace_prior(inputs, _inputs()['prior']),
        'exit_rules_changed': lambda: inputs['exit_rules'].update(swingMaxHoldSessions=10),
    }
    edits[fault]()
    reason = {'live_not_pointer': 'recalibration_live_object_not_the_pointer',
              'other_bundle': 'recalibration_live_object_invalid',
              'new_bundle': 'recalibration_changes_more_than_the_estimator',
              'same_estimator': 'recalibration_changes_more_than_the_estimator',
              'future_time': 'recalibration_approval_in_the_future',
              'live_tampered': 'recalibration_live_object_invalid',
              'prior_not_cutover': 'recalibration_prior_not_an_r33_cutover_grant',
              'exit_rules_changed': 'recalibration_changes_the_exit_rules'}.get(fault, 'recalibration_approval_invalid')
    with pytest.raises(RuntimeError, match=reason):
        r33_switch.prepare(**inputs, recalibration_approval=approval)


def test_a_recalibration_approval_on_an_ordinary_cutover_is_refused():
    _, approval = _recalibration_inputs()
    with pytest.raises(RuntimeError, match='recalibration_approval_without_a_recalibration'):
        r33_switch.prepare(**_inputs(), recalibration_approval=approval)
    assert r33_switch.prepare(**_inputs())['recalibration'] is None


def _replace_prior(inputs, prior):
    """The same live config and admission under a grant that carries no R33 cutover evidence."""
    prior = deepcopy(prior)
    prior.update(admission=deepcopy(inputs['old_admission']),
                 configuration=deepcopy(inputs['prior']['configuration']))
    prior.pop('approval_checksum')
    prior['approval_checksum'] = digest(prior)
    inputs.update(prior=prior, runtime_before=deepcopy(prior))


@pytest.mark.parametrize('fault', ['dropped_reference', 'dropped_time', 'extra_field', 'future_time',
                                   'from_rewritten', 'from_estimator_is_to'])
def test_a_tampered_recalibration_record_is_refused_at_activation(fault):
    """validate_packet re-runs prepare's checks: a re-sealed packet cannot carry a weaker record."""
    inputs, approval = _recalibration_inputs()
    packet = r33_switch.prepare(**inputs, recalibration_approval=approval)
    r33_switch.validate_packet(packet, now=NOW)
    record = packet['recalibration']
    edits = {
        'dropped_reference': lambda: record['approval'].pop('source_reference'),
        'dropped_time': lambda: record['approval'].pop('approved_at'),
        'extra_field': lambda: record['approval'].update(note='x'),
        'future_time': lambda: record['approval'].update(approved_at='2099-01-01T00:00:00Z'),
        # Rewritten in both places, so the record agrees with itself but not with the live grant.
        'from_rewritten': lambda: (record['approval'].update(from_serving_table_checksum='0' * 64),
                                   record['from'].update(serving_table_checksum='0' * 64)),
        'from_estimator_is_to': lambda: record['from'].update(estimator=record['to']['estimator']),
    }
    edits[fault]()
    reason = {'future_time': 'recalibration_approval_in_the_future', 'from_rewritten': 'packet_recalibration_invalid',
              'from_estimator_is_to': 'packet_recalibration_invalid'}.get(fault, 'recalibration_approval_invalid')
    with pytest.raises(RuntimeError, match=reason):
        r33_switch.validate_packet(r33_switch.seal(packet), now=NOW)


def test_activation_refuses_a_recalibration_from_another_bundle_even_with_a_consistent_record(monkeypatch):
    """prepare refuses it (new_bundle above); a packet produced past that check fails validate_packet."""
    from services.r33_crossfit_serving import estimator_of
    inputs, approval = _recalibration_inputs()
    inputs['bundle_sha256'] = 'e' * 64

    def record_only(**kw):
        live, new = kw['live_ensemble'], kw['ensemble']
        side = lambda o: {'artifact_id': o['artifact_id'], 'payload_checksum': o['payload_checksum'],  # noqa: E731
                          'serving_table_checksum': o['serving_calibration']['payload_checksum'],
                          'estimator': estimator_of(o['serving_calibration'])}
        return {'approval': deepcopy(kw['approval']), 'from': side(live), 'to': side(new)}
    monkeypatch.setattr(r33_switch, 'recalibration', record_only)
    forged = r33_switch.prepare(**inputs, recalibration_approval=approval)
    monkeypatch.undo()
    with pytest.raises(RuntimeError, match='packet_recalibration_invalid'):
        r33_switch.validate_packet(forged, now=NOW)



# --- CFG-RETIRE-DEAD-RISKOVERLAY-KNOBS: the 12/7 cutover also retires two overlay knobs and adds the P5 window ---

def _changes():
    import json
    from pathlib import Path
    return json.loads((Path(__file__).resolve().parents[2] / 'tools/archive/r33_cutover_config_changes_20261207.json').read_text())


RETIRED = ('trading:config.alphaFramework.riskOverlay.liquidityLowVolume',
           'trading:config.alphaFramework.riskOverlay.extremeVolSkipConfidenceMin')


def _live_shaped_inputs():
    """Raw and merged both store the retired knobs (as prod KV does) and no lossGuard."""
    inputs = _inputs()
    overlay = {'liquidityLowVolume': 50000, 'extremeVolSkipConfidenceMin': 0.7, 'liquidityThinVolume': 250000}
    circuit = {'maxPositionPct': .08, 'positionScales': {'lossStreak': .5}}
    for config in (inputs['raw_config'], inputs['merged_config'], inputs['prior']['configuration']['trading_config'],
                   inputs['old_admission']['configuration']['trading_config'],
                   inputs['runtime_before']['configuration']['trading_config']):
        config['alphaFramework'] = {'riskOverlay': deepcopy(overlay)}
        config['circuit'] = deepcopy(circuit)
    for prior in (inputs['prior'], inputs['runtime_before']):
        prior.pop('approval_checksum')
        prior['approval_checksum'] = digest(prior)
    return inputs


def test_the_1207_changes_ride_the_cutover_and_serving_accepts_them():
    from services.r33_cutover import _ABSENT, _get, changed_paths, verify_serving
    inputs = _live_shaped_inputs()
    packet = r33_switch.prepare(**inputs, config_changes=_changes())
    r33_switch.validate_packet(deepcopy(packet), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)
    approval = packet['approval']
    verify_serving(approval, packet['admission'], packet['ensemble'])
    scope = approval['approved_r33_cutover']['economics_change_scope']
    assert scope[-3:] == [*RETIRED, r33_switch.LOSS_GUARD_PATH]
    granted = approval['configuration']['trading_config']
    loss_guard = _changes()['set'][r33_switch.LOSS_GUARD_PATH]
    write = packet['writes']['kv-config']
    for config in (granted, write['after']):
        assert all(_get(config, path) is _ABSENT for path in RETIRED)
        assert config['circuit'] == {'maxPositionPct': .08, 'positionScales': {'lossStreak': .5}, 'lossGuard': loss_guard}
        assert config['alphaFramework'] == {'riskOverlay': {'liquidityThinVolume': 250000}}
    # Raw KV changes on exactly the granted paths; the strategy bundle pairs baseline and candidate.
    assert changed_paths(write['before'], write['after']) == scope
    bundle = packet['admission']['strategy_bundle']
    assert changed_paths(bundle['baseline_trading_config'], bundle['candidate_trading_config']) == scope
    assert packet['config_changes'] == _changes()


def test_without_the_changes_file_a_cutover_leaves_those_paths_alone():
    inputs = _live_shaped_inputs()
    packet = r33_switch.prepare(**inputs)
    assert packet['config_changes'] is None
    assert not set(packet['approval']['approved_r33_cutover']['economics_change_scope']) & {
        *RETIRED, r33_switch.LOSS_GUARD_PATH}
    assert packet['writes']['kv-config']['after']['alphaFramework'] == inputs['raw_config']['alphaFramework']


@pytest.mark.parametrize('fault', ['already_removed', 'already_set', 'outside_paths', 'duplicate', 'empty', 'schema',
                                   'no_reference', 'null_value', 'bad_loss_guard', 'extra_loss_guard_field'])
def test_the_changes_file_fails_closed(fault):
    inputs, changes = _live_shaped_inputs(), _changes()
    guard = changes['set'][r33_switch.LOSS_GUARD_PATH]
    edits = {
        'already_removed': lambda: inputs['merged_config']['alphaFramework']['riskOverlay'].pop('liquidityLowVolume'),
        'already_set': lambda: inputs['merged_config']['circuit'].update(lossGuard=deepcopy(guard)),
        'outside_paths': lambda: changes['remove'].append('trading:config.alphaFramework.riskOverlay.liquidityThinVolume'),
        'duplicate': lambda: changes['remove'].append(RETIRED[0]),
        'empty': lambda: (changes['remove'].clear(), changes['set'].clear()),
        'schema': lambda: changes.update(schema_version='r33-cutover-config-changes-v0'),
        'no_reference': lambda: changes.update(source_reference=' '),
        'null_value': lambda: changes['set'].update({r33_switch.LOSS_GUARD_PATH: None}),
        'bad_loss_guard': lambda: guard.update(releaseAfterSessions=21),
        'extra_loss_guard_field': lambda: guard.update(enabled=True),
    }
    edits[fault]()
    with pytest.raises(RuntimeError, match='r33_switch:(config_changes|loss_guard)'):
        r33_switch.prepare(**inputs, config_changes=changes)


def test_a_change_outside_the_scope_still_raises_at_the_raw_write():
    inputs = _live_shaped_inputs()
    packet = r33_switch.prepare(**inputs, config_changes=_changes())
    packet['writes']['kv-config']['after']['alphaFramework']['riskOverlay']['liquidityThinVolume'] = 1
    r33_switch.seal(packet)
    with pytest.raises(RuntimeError, match='r33_cutover_invalid:change_outside_scope'):
        r33_switch.validate_packet(packet, now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


# Same bounds as worker/src/lib/r33CutoverConfigChanges.test.ts (Worker evaluateBoundedLosses).
@pytest.mark.parametrize('edit,ok', [
    ({}, True), ({'lookbackSessions': 60, 'releaseAfterSessions': 60}, True), ({'scale': 1}, True),
    ({'maximumClosedTrades': 100}, True), ({'channel': 'net_pnl'}, True), ({'minimumLossValue': 2.5}, True),
    ({'lookbackSessions': 0}, False), ({'lookbackSessions': 61}, False), ({'lookbackSessions': 20.5}, False),
    ({'releaseAfterSessions': 0}, False), ({'releaseAfterSessions': 21}, False), ({'minimumClosedTrades': 2}, False),
    ({'maximumClosedTrades': 2}, False), ({'maximumClosedTrades': 101}, False), ({'scale': 0}, False),
    ({'scale': 1.01}, False), ({'minimumLossValue': -1}, False), ({'channel': 'losses'}, False),
    ({'scale': True}, False), ({'minimumLossValue': float('nan')}, False)])
def test_loss_guard_bounds_mirror_the_worker(edit, ok):
    policy = {**_changes()['set'][r33_switch.LOSS_GUARD_PATH], **edit}
    if ok:
        assert r33_switch.validate_loss_guard(policy) is policy
    else:
        with pytest.raises(RuntimeError, match='r33_switch:loss_guard_invalid'):
            r33_switch.validate_loss_guard(policy)


@pytest.mark.parametrize('edit', [{'scale': 0}, {'releaseAfterSessions': 30}, {'channel': 'losses'}, {'extra': 1}])
def test_validate_packet_refuses_a_granted_loss_guard_the_worker_would_reject(edit):
    packet = r33_switch.prepare(**_live_shaped_inputs(), config_changes=_changes())
    r33_switch.validate_packet(deepcopy(packet), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)
    _reapprove(packet, lambda a: a['configuration']['trading_config']['circuit']['lossGuard'].update(edit))
    r33_switch.seal(packet)
    with pytest.raises(RuntimeError, match='r33_switch:loss_guard_invalid'):
        r33_switch.validate_packet(packet, now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


def test_config_changes_state_is_applied_only_when_every_operation_is_live():
    merged, changes = _live_shaped_inputs()['merged_config'], _changes()
    assert r33_switch.config_changes_state(merged, changes) == 'pending'
    applied = r33_switch.apply_config_changes(merged, changes)
    assert r33_switch.config_changes_state(applied, changes) == 'applied'
    for path in (*RETIRED, r33_switch.LOSS_GUARD_PATH):    # any single operation live alone is partial
        from services.r33_cutover import _ABSENT, _get, _set
        half = deepcopy(merged)
        _set(half, path, _get(applied, path) if path == r33_switch.LOSS_GUARD_PATH else _ABSENT)
        assert r33_switch.config_changes_state(half, changes) == 'partial'
    # A bad shape raises even when the config already matches it.
    changes['set'][r33_switch.LOSS_GUARD_PATH]['scale'] = 0
    with pytest.raises(RuntimeError, match='r33_switch:loss_guard_invalid'):
        r33_switch.config_changes_state(applied, changes)


# --- Card #641: nonregression guard on cohort-changing cutovers (T1-T9 + policy consistency + #619 compat) ---

def _edit_nr_doc(edit):
    import hashlib
    import json
    raw, _ = _nonregression()
    doc = json.loads(raw)
    edit(doc)
    out = json.dumps(doc, sort_keys=True).encode('utf-8')
    return out, hashlib.sha256(out).hexdigest()


def test_t1_prepare_records_valid_nonregression_and_validate_packet_passes():
    packet = r33_switch.prepare(**_inputs())
    nr = packet['nonregression']
    assert nr['schema_version'] == r33_switch.NONREGRESSION_SCHEMA
    assert nr['kind'] == r33_switch.NONREGRESSION_KIND
    assert nr['path'] == 'r33/auto_promotion/c1/nonregression_series.json'
    assert nr['would_block_cutover'] is False and nr['blocking'] == []
    assert len(nr['metrics']) == 4
    assert nr['recipe_members'] == ['LightGBM']
    assert nr['members_without_recipe'] == ['ExtraTrees', 'TabM', 'GNN']
    assert nr['recipe_status'] == 'compared'
    # Never placed inside admission / approval / approved_r33_cutover.
    assert 'nonregression' not in packet['approval']['approved_r33_cutover']
    assert 'nonregression' not in packet['admission']
    r33_switch.validate_packet(deepcopy(packet), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


@pytest.mark.parametrize('case,reason', [
    ('missing', 'nonregression_receipt_required'),
    ('sha_arg_missing', 'nonregression_sha256_required'),
    ('sha_arg_malformed', 'nonregression_sha256_required'),
    ('sha_mismatch', 'nonregression_sha256_mismatch'),
    ('not_json', 'nonregression_receipt_not_json'),
    ('nan', 'nonregression_receipt_not_json'),
    ('stale_cohort', 'nonregression_receipt_stale:cohort_id'),
    ('stale_bundle', 'nonregression_receipt_stale:lifecycle_receipt_sha256'),
    ('kind_wrong', 'nonregression_receipt_schema:kind'),
    ('drop_kind', 'nonregression_receipt_schema:missing:kind'),
    ('drop_cohort_id', 'nonregression_receipt_schema:missing:cohort_id'),
    ('drop_lifecycle_receipt_sha256', 'nonregression_receipt_schema:missing:lifecycle_receipt_sha256'),
    ('drop_series', 'nonregression_receipt_schema:missing:series'),
    ('extra_key', 'nonregression_receipt_schema:extra:extra'),
    ('series_drop_days', 'nonregression_receipt_schema:series'),
    ('series_drop_metric', 'nonregression_receipt_schema:series'),
    ('day_drop_diff', 'nonregression_receipt_schema:series.days.day'),
    ('composition_member_not_null', 'nonregression_receipt_schema:series.member'),
    ('unknown_metric', 'nonregression_receipt_schema:series.metric'),
    ('dates_not_increasing', 'nonregression_series_invalid:composition:-:net_excess'),
    ('date_duplicate', 'nonregression_series_invalid:composition:-:net_excess'),
    ('date_not_iso', 'nonregression_series_invalid:composition:-:net_excess'),
    ('diff_bool', 'nonregression_series_invalid:composition:-:net_excess'),
    ('diff_string', 'nonregression_series_invalid:composition:-:net_excess'),
    ('too_few_days_1', 'nonregression_insufficient_days:composition:-:net_excess'),
    ('too_few_days_19', 'nonregression_insufficient_days:composition:-:net_excess'),
    ('composition_missing_one', 'nonregression_kind_missing:composition'),
    ('recipe_one_metric', 'nonregression_kind_missing:recipe:LightGBM'),
    ('recipe_member_not_in_roster', 'nonregression_recipe_member_not_in_roster:PatchTST'),
    ('series_duplicate', 'nonregression_series_duplicate'),
])
def test_prepare_refuses_a_bad_nonregression_receipt(case, reason):
    import hashlib
    inputs = _inputs()
    if case == 'missing':
        inputs['nonregression_receipt'] = None
    elif case == 'sha_arg_missing':
        inputs['nonregression_sha256'] = None
    elif case == 'sha_arg_malformed':
        inputs['nonregression_sha256'] = 'NOT_HEX'
    elif case == 'sha_mismatch':
        inputs['nonregression_sha256'] = '0' * 64
    elif case == 'not_json':
        raw = b'{bad json'
        inputs.update(nonregression_receipt=raw, nonregression_sha256=hashlib.sha256(raw).hexdigest())
    elif case == 'nan':
        raw = inputs['nonregression_receipt'].replace(b'0.0011', b'NaN', 1)
        assert b'NaN' in raw
        inputs.update(nonregression_receipt=raw, nonregression_sha256=hashlib.sha256(raw).hexdigest())
    elif case == 'too_few_days_1':
        raw, sha = _nonregression(n_days=1)
        inputs.update(nonregression_receipt=raw, nonregression_sha256=sha)
    elif case == 'too_few_days_19':
        raw, sha = _nonregression(n_days=19)
        inputs.update(nonregression_receipt=raw, nonregression_sha256=sha)
    else:
        edits = {
            'stale_cohort': lambda d: d.update(cohort_id='c0'),
            'stale_bundle': lambda d: d.update(lifecycle_receipt_sha256='0' * 64),
            'kind_wrong': lambda d: d.update(kind='allocator_archive'),
            'drop_kind': lambda d: d.pop('kind'),
            'drop_cohort_id': lambda d: d.pop('cohort_id'),
            'drop_lifecycle_receipt_sha256': lambda d: d.pop('lifecycle_receipt_sha256'),
            'drop_series': lambda d: d.pop('series'),
            'extra_key': lambda d: d.update(extra=1),
            'series_drop_days': lambda d: d['series'][0].pop('days'),
            'series_drop_metric': lambda d: d['series'][0].pop('metric'),
            'day_drop_diff': lambda d: d['series'][0]['days'][0].pop('diff'),
            'composition_member_not_null': lambda d: d['series'][0].update(member='LightGBM'),
            'unknown_metric': lambda d: d['series'][0].update(metric='sharpe'),
            'dates_not_increasing': lambda d: d['series'][0]['days'][0].update(
                date=d['series'][0]['days'][2]['date']),
            'date_duplicate': lambda d: d['series'][0]['days'][1].update(
                date=d['series'][0]['days'][0]['date']),
            'date_not_iso': lambda d: d['series'][0]['days'][0].update(date='2026/10/01'),
            'diff_bool': lambda d: d['series'][0]['days'][0].update(diff=True),
            'diff_string': lambda d: d['series'][0]['days'][0].update(diff='0.001'),
            'composition_missing_one': lambda d: d['series'].pop(1),
            'recipe_one_metric': lambda d: d['series'].pop(3),
            'recipe_member_not_in_roster': lambda d: [s.update(member='PatchTST') for s in d['series'] if s['check'] == 'recipe'],
            'series_duplicate': lambda d: d['series'].append(deepcopy(d['series'][0])),
        }
        raw, sha = _edit_nr_doc(edits[case])
        inputs.update(nonregression_receipt=raw, nonregression_sha256=sha)
    with pytest.raises(RuntimeError, match='r33_switch:' + reason):
        r33_switch.prepare(**inputs)


@pytest.mark.parametrize('bad_key,expected_label', [
    (('composition', None, 'net_excess'), 'composition:-:net_excess'),
    (('composition', None, 'residual_ic'), 'composition:-:residual_ic'),
    (('recipe', 'LightGBM', 'net_excess'), 'recipe:LightGBM:net_excess'),
])
def test_t3_any_negative_hac90_upper_blocks_cutover(bad_key, expected_label):
    inputs = _inputs()
    raw, sha = _nonregression(diffs={bad_key: [-0.02] * 20})
    inputs.update(nonregression_receipt=raw, nonregression_sha256=sha,
                  nonregression_provenance=_nonregression_provenance(series_sha256=sha))
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_would_block_cutover:' + expected_label):
        r33_switch.prepare(**inputs)


def test_t4_all_zero_diffs_have_upper_zero_and_do_not_block():
    inputs = _inputs()
    raw, sha = _nonregression(diffs=[0.0] * 20)
    inputs.update(nonregression_receipt=raw, nonregression_sha256=sha,
                  nonregression_provenance=_nonregression_provenance(series_sha256=sha))
    packet = r33_switch.prepare(**inputs)
    assert packet['nonregression']['would_block_cutover'] is False
    assert all(m['hac90_upper'] == 0.0 for m in packet['nonregression']['metrics'])


def test_t5_hac_level_is_090_and_only_upper_bound_gates():
    from services.r33_oof_checks import _hac_bounds
    # Fixture A: HAC90 upper < 0, HAC95 upper >= 0 -> MUST block (kills M3 level=0.95).
    base = [(-0.004 if i % 2 == 0 else -0.0005) for i in range(20)]
    u90 = _hac_bounds(base, level=0.90)[1]
    u95 = _hac_bounds(base, level=0.95)[1]
    # Shift mean cleanly into (-half_95, -half_90) so u90 < 0 <= u95.
    mean0 = sum(base) / len(base)
    half90 = u90 - mean0
    half95 = u95 - mean0
    shift_a = -(half90 + half95) / 2.0 - mean0
    fixture_a = [v + shift_a for v in base]
    assert _hac_bounds(fixture_a, level=0.90)[1] < 0.0 <= _hac_bounds(fixture_a, level=0.95)[1]

    inputs_a = _inputs()
    raw_a, sha_a = _nonregression(diffs={('composition', None, 'net_excess'): fixture_a})
    inputs_a.update(nonregression_receipt=raw_a, nonregression_sha256=sha_a,
                    nonregression_provenance=_nonregression_provenance(series_sha256=sha_a))
    with pytest.raises(RuntimeError, match='nonregression_would_block_cutover:composition:-:net_excess'):
        r33_switch.prepare(**inputs_a)

    # Fixture B: mean < 0, HAC90 upper >= 0 -> MUST NOT block (kills M4 mean/lower check).
    shift_b = -(half90 / 2.0) - mean0
    fixture_b = [v + shift_b for v in base]
    assert sum(fixture_b) / len(fixture_b) < 0.0 <= _hac_bounds(fixture_b, level=0.90)[1]

    inputs_b = _inputs()
    raw_b, sha_b = _nonregression(diffs={('composition', None, 'net_excess'): fixture_b})
    inputs_b.update(nonregression_receipt=raw_b, nonregression_sha256=sha_b,
                    nonregression_provenance=_nonregression_provenance(series_sha256=sha_b))
    packet_b = r33_switch.prepare(**inputs_b)
    assert packet_b['nonregression']['would_block_cutover'] is False


def test_t6_zero_recipe_series_passes_and_lists_all_members_without_recipe():
    inputs = _inputs()
    raw, sha = _nonregression(recipe=())
    inputs.update(nonregression_receipt=raw, nonregression_sha256=sha,
                  nonregression_provenance=_nonregression_provenance(series_sha256=sha))
    packet = r33_switch.prepare(**inputs)
    nr = packet['nonregression']
    assert nr['would_block_cutover'] is False
    assert nr['recipe_members'] == []
    assert nr['members_without_recipe'] == list(packet['ensemble']['model_order'])
    assert nr['recipe_status'] == 'exempt_no_prior_oof'
    assert len(nr['metrics']) == 2
    r33_switch.validate_packet(deepcopy(packet), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)

    # Exemption applies only to recipe; a regressing composition series STILL blocks cutover.
    bad_inputs = _inputs()
    bad_raw, bad_sha = _nonregression(recipe=(), diffs={('composition', None, 'net_excess'): [-0.02] * 20})
    bad_inputs.update(nonregression_receipt=bad_raw, nonregression_sha256=bad_sha,
                      nonregression_provenance=_nonregression_provenance(series_sha256=bad_sha))
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_would_block_cutover:composition:-:net_excess'):
        r33_switch.prepare(**bad_inputs)


def test_t7_same_cohort_recalibration_has_no_nonregression_and_refuses_receipt_or_sha():
    inputs, approval = _recalibration_inputs()
    packet = r33_switch.prepare(**inputs, recalibration_approval=approval)
    assert packet['nonregression'] is None
    r33_switch.validate_packet(deepcopy(packet), now=NOW)

    # T8 same-cohort resealed with a nonregression record must fail validate_packet.
    tampered = deepcopy(packet)
    tampered['nonregression'] = {'schema_version': r33_switch.NONREGRESSION_SCHEMA}
    r33_switch.seal(tampered)
    with pytest.raises(RuntimeError, match='r33_switch:packet_nonregression_invalid'):
        r33_switch.validate_packet(tampered, now=NOW)

    raw, sha = _nonregression()
    for extra in ({'nonregression_receipt': raw}, {'nonregression_sha256': sha},
                  {'nonregression_receipt': raw, 'nonregression_sha256': sha}):
        bad = {**inputs, **extra}
        with pytest.raises(RuntimeError, match='r33_switch:nonregression_receipt_without_a_new_cohort'):
            r33_switch.prepare(**bad, recalibration_approval=approval)


def test_t9_rollback_skips_nonregression_check_for_old_packets_while_forward_refuses():
    packet = r33_switch.prepare(**_inputs())
    old_packet = deepcopy(packet)
    old_packet.pop('nonregression')
    r33_switch.seal(old_packet)
    with pytest.raises(RuntimeError, match='r33_switch:packet_nonregression_invalid'):
        r33_switch.validate_packet(deepcopy(old_packet), now=NOW, rollback=False,
                                   nonregression_thresholds=TEST_NR_THRESHOLDS)
    r33_switch.validate_packet(deepcopy(old_packet), now=NOW, rollback=True)


def test_nonregression_thresholds_have_no_hardcoded_constants_and_are_required():
    """Wei 12/21 Q3 / Card #841: thresholds live in policy JSON, never hardcoded in r33_switch.py."""
    import inspect

    for forbidden in ('NONREGRESSION_HAC_LEVEL', 'NONREGRESSION_MIN_UPPER', 'NONREGRESSION_MIN_DAYS'):
        assert not hasattr(r33_switch, forbidden)

    sig = inspect.signature(r33_switch.check_nonregression_receipt)
    for param_name in ('hac_level', 'min_upper', 'min_paired_days', 'recipe_bh_q', 'recipe_net_excess_insufficient'):
        param = sig.parameters[param_name]
        assert param.kind is inspect.Parameter.KEYWORD_ONLY
        assert param.default is inspect.Parameter.empty

    raw, sha = _nonregression(cohort_id='c1', bundle_sha256='d' * 64)
    with pytest.raises(TypeError):
        r33_switch.check_nonregression_receipt(
            raw, expected_sha256=sha, cohort_id='c1', bundle_sha256='d' * 64,
            roster=('LightGBM', 'ExtraTrees', 'TabM', 'GNN'))

    # Invalid threshold values fail closed.
    for kw, bad_name in (
        ({'hac_level': 1.0, 'min_upper': 0.0, 'min_paired_days': 20, 'recipe_bh_q': 0.10, 'recipe_net_excess_insufficient': 'undetermined'}, 'hac_level'),
        ({'hac_level': True, 'min_upper': 0.0, 'min_paired_days': 20, 'recipe_bh_q': 0.10, 'recipe_net_excess_insufficient': 'undetermined'}, 'hac_level'),
        ({'hac_level': 0.90, 'min_upper': float('nan'), 'min_paired_days': 20, 'recipe_bh_q': 0.10, 'recipe_net_excess_insufficient': 'undetermined'}, 'min_upper'),
        ({'hac_level': 0.90, 'min_upper': 0.0, 'min_paired_days': 1, 'recipe_bh_q': 0.10, 'recipe_net_excess_insufficient': 'undetermined'}, 'min_paired_days'),
        ({'hac_level': 0.90, 'min_upper': 0.0, 'min_paired_days': True, 'recipe_bh_q': 0.10, 'recipe_net_excess_insufficient': 'undetermined'}, 'min_paired_days'),
        ({'hac_level': 0.90, 'min_upper': 0.0, 'min_paired_days': 20, 'recipe_bh_q': 0.0, 'recipe_net_excess_insufficient': 'undetermined'}, 'recipe_bh_q'),
        ({'hac_level': 0.90, 'min_upper': 0.0, 'min_paired_days': 20, 'recipe_bh_q': 0.10, 'recipe_net_excess_insufficient': 'ignore'}, 'recipe_net_excess_insufficient'),
    ):
        with pytest.raises(RuntimeError, match='r33_switch:nonregression_threshold_invalid:' + bad_name):
            r33_switch.check_nonregression_receipt(
                raw, expected_sha256=sha, cohort_id='c1', bundle_sha256='d' * 64,
                roster=('LightGBM', 'ExtraTrees', 'TabM', 'GNN'), **kw)

    # Missing policy thresholds in prepare() and forward validate_packet() fail closed.
    inputs = _inputs()
    inputs['nonregression_thresholds'] = None
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_thresholds_required'):
        r33_switch.prepare(**inputs)

    packet = r33_switch.prepare(**_inputs())
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_thresholds_required'):
        r33_switch.validate_packet(deepcopy(packet), now=NOW)

    # Policy mutation tests: tightening min_paired_days or min_upper changes verdict dynamically.
    with pytest.raises(RuntimeError, match='r33_switch:nonregression_insufficient_days:.*n=20<25'):
        r33_switch.check_nonregression_receipt(
            raw, expected_sha256=sha, cohort_id='c1', bundle_sha256='d' * 64,
            roster=('LightGBM', 'ExtraTrees', 'TabM', 'GNN'),
            hac_level=0.90, min_upper=0.0, min_paired_days=25,
            recipe_bh_q=0.10, recipe_net_excess_insufficient='undetermined')

    tight = r33_switch.check_nonregression_receipt(
        raw, expected_sha256=sha, cohort_id='c1', bundle_sha256='d' * 64,
        roster=('LightGBM', 'ExtraTrees', 'TabM', 'GNN'),
        hac_level=0.90, min_upper=0.01, min_paired_days=20,
        recipe_bh_q=0.10, recipe_net_excess_insufficient='undetermined')
    assert tight['would_block_cutover'] is True
    assert len(tight['blocking']) == 4


def test_format_compatibility_with_card619_d1_series_payload():
    """tasks.md 2.4: exact #619 design D1 series.json output passes check_nonregression_receipt."""
    import hashlib
    import json
    from datetime import date, timedelta
    days = []
    cur = date(2026, 11, 2)
    while len(days) < 22:
        if cur.weekday() < 5:
            days.append(cur.isoformat())
        cur += timedelta(days=1)
    bundle_sha = '7' * 64
    card619_series = {
        'kind': 'l3_monthly_nonregression',
        'cohort_id': 'r33-202701',
        'lifecycle_receipt_sha256': bundle_sha,
        'series': [
            {'check': 'composition', 'member': None, 'metric': 'net_excess',
             'days': [{'date': d, 'diff': 0.0012} for d in days]},
            {'check': 'composition', 'member': None, 'metric': 'residual_ic',
             'days': [{'date': d, 'diff': 0.0035} for d in days]},
            {'check': 'recipe', 'member': 'LightGBM', 'metric': 'net_excess',
             'days': [{'date': d, 'diff': 0.0004} for d in days]},
            {'check': 'recipe', 'member': 'LightGBM', 'metric': 'residual_ic',
             'days': [{'date': d, 'diff': 0.0008} for d in days]},
        ],
    }
    raw = (json.dumps(card619_series, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + '\n').encode('utf-8')
    sha = hashlib.sha256(raw).hexdigest()
    rec = r33_switch.check_nonregression_receipt(
        raw, expected_sha256=sha, cohort_id='r33-202701', bundle_sha256=bundle_sha,
        roster=('LightGBM', 'ExtraTrees', 'TabM', 'GNN'),
        hac_level=0.90, min_upper=0.0, min_paired_days=20,
        recipe_bh_q=0.10, recipe_net_excess_insufficient='undetermined')
    assert rec['would_block_cutover'] is False
    assert rec['recipe_members'] == ['LightGBM']
    assert rec['members_without_recipe'] == ['ExtraTrees', 'TabM', 'GNN']
    assert rec['recipe_status'] == 'compared'
    assert len(rec['metrics']) == 4


# --- Card #413 S3: validate_packet checks probability_table binding ---


def _valid_prob_entry(packet, *, round_trip_cost=0.0037125, skill=0.05):
    from services import r33_probability_table as prob
    from services.r33_isotonic_calibration import checksum

    ens = packet['ensemble']
    srv = packet['serving_table']
    body = {
        'schema_version': prob.SCHEMA,
        'target': prob.TARGET,
        'weighting': 'each_day_equal',
        'model_order': list(ens['model_order']),
        'variant': ens['variant'],
        'horizon_sessions': int(srv['horizon_sessions']),
        'round_trip_cost': round_trip_cost,
        'cost_owner': prob.cost_owner(),
        'min_block_weight': 1.0,
        'pava_tie_rule': 'aggregate_v1',
        'serving_table_checksum': srv['payload_checksum'],
        'source_calibration_checksum': srv['inputs']['source_calibration_checksum'],
        'blocks': [
            {'score_lo': 0.0, 'score_hi': 0.5, 'probability': 0.35, 'weight': 10.0, 'n': 100},
            {'score_lo': 0.51, 'score_hi': 1.0, 'probability': 0.65, 'weight': 10.0, 'n': 100},
        ],
        'diagnostics': {
            'rows': 200,
            'days': 20,
            'base_rate': 0.5,
            'purged_leave_one_day_out': {'days': 20, 'brier': 0.2, 'brier_base_rate': 0.25, 'brier_skill': skill},
        },
    }
    payload = dict(body, payload_checksum=checksum(body))
    path = prob.table_path_for(ens['source_bundle']['path'], srv['payload_checksum'])
    return {'path': path, 'payload': payload, 'skill': skill, 'serving_usable': skill > 0}


def _resign_prob(payload):
    from services.r33_isotonic_calibration import checksum
    body = {k: v for k, v in payload.items() if k != 'payload_checksum'}
    return dict(body, payload_checksum=checksum(body))


def test_s3_validate_packet_accepts_bound_probability_table_and_error_and_ignores_live_cost(monkeypatch):
    from services import r33_probability_table as prob

    # Live cost owner fails / differs: validate_packet must NOT call it (rollback/resume safety).
    monkeypatch.setattr(prob, 'current_round_trip_cost',
                        lambda: (_ for _ in ()).throw(AssertionError('live cost must not be read in validate_packet')))

    base = r33_switch.prepare(**_inputs())
    for skill in (0.05, -0.00132):
        entry = _valid_prob_entry(base, round_trip_cost=0.0037125, skill=skill)
        pkt = r33_switch.prepare(**_inputs(), probability_table=entry)
        assert pkt['probability_table']['serving_usable'] is (skill > 0)
        r33_switch.validate_packet(deepcopy(pkt), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)

    err_pkt = r33_switch.prepare(**_inputs(), probability_table={'error': 'ops_d1_unavailable'})
    r33_switch.validate_packet(deepcopy(err_pkt), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


@pytest.mark.parametrize('tamper', [
    'serving_checksum', 'path', 'model_order', 'variant', 'horizon', 'bad_checksum', 'empty_dict', 'non_dict',
])
def test_s3_validate_packet_rejects_tampered_probability_table(tamper):
    base = r33_switch.prepare(**_inputs())
    entry = _valid_prob_entry(base)
    pkt = r33_switch.prepare(**_inputs(), probability_table=entry)

    if tamper == 'serving_checksum':
        p = deepcopy(pkt['probability_table']['payload'])
        p['serving_table_checksum'] = '0' * 64
        pkt['probability_table']['payload'] = _resign_prob(p)
    elif tamper == 'path':
        pkt['probability_table']['path'] = 'r33/monthly_candidates/c1/probability_above_cost_table.json'
    elif tamper == 'model_order':
        p = deepcopy(pkt['probability_table']['payload'])
        p['model_order'] = list(reversed(p['model_order']))
        pkt['probability_table']['payload'] = _resign_prob(p)
    elif tamper == 'variant':
        p = deepcopy(pkt['probability_table']['payload'])
        p['variant'] = 'zscore' if p['variant'] != 'zscore' else 'rank'
        pkt['probability_table']['payload'] = _resign_prob(p)
    elif tamper == 'horizon':
        p = deepcopy(pkt['probability_table']['payload'])
        p['horizon_sessions'] = int(p['horizon_sessions']) + 1
        pkt['probability_table']['payload'] = _resign_prob(p)
    elif tamper == 'bad_checksum':
        pkt['probability_table']['payload']['blocks'][0]['probability'] = 0.99
    elif tamper == 'empty_dict':
        pkt['probability_table'] = {}
    elif tamper == 'non_dict':
        pkt['probability_table'] = 'invalid'

    r33_switch.seal(pkt)
    with pytest.raises(RuntimeError, match='r33_switch:probability_table_not_bound'):
        r33_switch.validate_packet(deepcopy(pkt), now=NOW, nonregression_thresholds=TEST_NR_THRESHOLDS)


def test_s3_step_states_r33_row_depends_only_on_d1_row():
    base = r33_switch.prepare(**_inputs())
    pkt = r33_switch.prepare(**_inputs(), probability_table=_valid_prob_entry(base))
    assert r33_switch.step_states(pkt, _observed(pkt, done=('kv-config', 'admission', 'grant')))['r33-row'] == 'pending'
    assert r33_switch.step_states(pkt, _observed(pkt, done=('kv-config', 'admission', 'grant', 'r33-row')))['r33-row'] == 'done'


def test_s3_rollback_skips_probability_table_validation_on_schema_bump(monkeypatch):
    """S1: rollback must remain usable across a future probability_table SCHEMA bump."""
    from services import r33_probability_table as prob

    base = r33_switch.prepare(**_inputs())
    pkt = r33_switch.prepare(**_inputs(), probability_table=_valid_prob_entry(base))

    monkeypatch.setattr(prob, 'SCHEMA', 'r33-roster-probability-above-cost-v2')
    with pytest.raises(RuntimeError, match='r33_switch:probability_table_not_bound'):
        r33_switch.validate_packet(deepcopy(pkt), now=NOW, rollback=False, nonregression_thresholds=TEST_NR_THRESHOLDS)
    r33_switch.validate_packet(deepcopy(pkt), now=NOW, rollback=True)


def test_s3_prepare_rejects_misbound_probability_table_directly():
    """S2 (kills M5): r33_switch.prepare must reject a misbound probability_table itself."""
    base = r33_switch.prepare(**_inputs())
    bad = _valid_prob_entry(base)
    p = deepcopy(bad['payload'])
    p['serving_table_checksum'] = '0' * 64
    bad['payload'] = _resign_prob(p)
    with pytest.raises(RuntimeError, match='r33_switch:probability_table_not_bound'):
        r33_switch.prepare(**_inputs(), probability_table=bad)

    wrong_path = _valid_prob_entry(base)
    wrong_path['path'] = 'r33/monthly_candidates/c1/probability_above_cost_table.json'
    with pytest.raises(RuntimeError, match='r33_switch:probability_table_not_bound'):
        r33_switch.prepare(**_inputs(), probability_table=wrong_path)
