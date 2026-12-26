"""Card #839 (P2-R): publisher reinstate mode, 5-step reverse cutover, unwind & superseded_plan_closure.

Synthetic fixtures only over real local SQLite (`learning.sql`) and unmodified validators
(`r33_cutover`, `active8_paper_admission`, `l4_oof_lifecycle`). No remote I/O.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import sqlite3

import pytest

from nav_bundle_sqlite import SQLiteBundle
from services import active8_bundle_transaction
from services import active8_nav_adoption
from services import active8_paper_admission
from services import l4_oof_lifecycle
from services import model_artifact_registry as registry
from services import model_serving_resolver
from services import r33_cutover
from services import r33_switch
from services.paired_nav_journal import digest
from services.r33_crossfit_serving import table_bytes
from test_r33_l4_equal7 import _calibration
from test_r33_switch import (
    NOW,
    RUNTIME_KEY,
    TEST_NR_THRESHOLDS,
    _inputs,
    _nonregression,
    _nonregression_provenance,
    _oof_checks_report,
    _sanity,
)

MODELS = ('LightGBM', 'ExtraTrees', 'TabM', 'GNN')
LATER = datetime(2026, 11, 11, 8, tzinfo=timezone.utc)


def _bundle_for(cohort_id: str, run_id: str, hex_char: str, models=MODELS):
    from services.r33_monthly_lifecycle import BUNDLE_SCHEMA, PROMOTION_DECISION
    return {
        'schema_version': BUNDLE_SCHEMA,
        'status': 'sealed',
        'cohort_id': cohort_id,
        'manifest_checksum': hex_char * 64,
        'knowledge_cutoff_date': '2026-11-02',
        'full_fit_signal_date_max': '2026-10-26',
        'training_run_id': run_id,
        'promotion_decision': PROMOTION_DECISION,
        'artifacts': {
            m: {
                'artifact_id': f'{m}:{cohort_id}',
                'version': f'{m}-{cohort_id}-v1',
                'checksum': 'sha256:' + hex_char * 64,
                'artifact_path': f'gs://x/{cohort_id}/{m}',
                'metadata_path': f'gs://x/{cohort_id}/{m}.json',
                'state': 'offline_passed',
            }
            for m in models
        },
        'calibration': {'payload_checksum': '5' * 64},
        'oof_checks': {
            'path': f'r33/monthly_candidates/{cohort_id}/oof_checks.json',
            'checksum': hex_char * 64,
            'status': 'pass',
            'sealed_status': 'pass',
            'pit_certified': True,
            'pit_certification_sha256': '9' * 64,
        },
    }


def _calibration_for(models=MODELS):
    table = deepcopy(_calibration())
    if tuple(models) == MODELS:
        return table
    from services.r33_isotonic_calibration import checksum
    table['model_order'] = list(models)
    table['payload_checksum'] = checksum({k: v for k, v in table.items() if k != 'payload_checksum'})
    return table


def _registry_rows_for(packet):
    row = packet['ensemble_row']
    evidence = {
        'registration': {
            'oof_promotion_evidence': {
                'schema_version': 'model-cpcv-evidence-v1',
                'method': 'outer_purged_walk_forward_rank_ic',
                'folds': 7,
                'decision': 'PASS',
            },
        },
    }
    return [
        {
            'artifact_id': item['artifact_id'],
            'model_name': name,
            'version': item['version'],
            'candidate_type': 'oof_full_fit_release',
            'state': 'offline_strong_pass',
            'artifact_path': f'universal/{name}.joblib',
            'metadata_path': f'universal/{name}.json',
            'training_run_id': row['training_run_id'],
            'checksum': item['checksum'],
            'offline_evidence_json': json.dumps(evidence),
        }
        for name, item in sorted(packet['ensemble']['base_artifacts'].items())
    ]


def _insert_candidate_ensemble_row(db: SQLiteBundle, packet: dict):
    row = {**packet['ensemble_row'], 'state': 'candidate', 'production_effect': 0}
    db.insert('active8_ensemble_artifacts_v1', row)


def _db_snapshot_for_cohort(db: SQLiteBundle, training_run_id: str, ensemble_artifact_id: str, models=MODELS):
    """Row-by-row snapshot of champion pointers, registry rows, and ensemble pointer/artifact."""
    placeholders = ','.join('?' for _ in models)
    pointers = db.query(
        f'SELECT model_name, champion_version, champion_artifact_id '
        f'FROM model_champion_pointers WHERE model_name IN ({placeholders}) ORDER BY model_name',
        list(models),
    )
    reg = db.query(
        'SELECT artifact_id, model_name, version, candidate_type, state, artifact_path, metadata_path, '
        'training_run_id, checksum, promotion_decision, approval_state '
        'FROM model_artifact_registry WHERE training_run_id=? ORDER BY model_name',
        [training_run_id],
    )
    ens_ptr = db.query(
        'SELECT singleton_id, artifact_id, cohort_id, payload_checksum, base_artifact_set_checksum '
        'FROM active8_ensemble_pointer_v1 WHERE singleton_id=1',
        [],
    )
    ens_art = db.query(
        'SELECT artifact_id, cohort_id, training_run_id, payload_checksum, base_artifact_set_checksum, '
        'state, production_effect FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',
        [ensemble_artifact_id],
    )
    return {
        'model_champion_pointers': pointers,
        'model_artifact_registry': reg,
        'active8_ensemble_pointer_v1': ens_ptr,
        'active8_ensemble_artifacts_v1': ens_art,
    }


def _full_db_state(db: SQLiteBundle):
    return {
        table: db.query(f'SELECT * FROM {table} ORDER BY 1')
        for table in (
            'model_artifact_registry',
            'model_champion_pointers',
            'model_champion_history',
            'active8_ensemble_artifacts_v1',
            'active8_ensemble_pointer_v1',
        )
    }


def _build_two_cohort_world(monkeypatch, *, cohort_b_models=MODELS):
    """Seed a realistic SQLite D1 + KV world where Cohort A (c1) is promoted live, and Cohort B (c2) is prepared."""
    db = SQLiteBundle()
    monkeypatch.setattr(registry, 'd1_client', db)
    monkeypatch.setattr(model_serving_resolver, '_artifact_structure_block_reason', lambda *a, **k: None)

    clock = {'iso': '2026-11-09T08:00:00+00:00', 'now': NOW}
    monkeypatch.setattr(registry, '_now_iso', lambda: clock['iso'])

    # Seed pre-R33 baseline ensemble row & pointer so Cohort A can cut over cleanly.
    base_inputs = _inputs()
    old_ptr = base_inputs['pointer']
    db.insert('active8_ensemble_artifacts_v1', {
        'artifact_id': old_ptr['artifact_id'],
        'cohort_id': old_ptr['cohort_id'],
        'training_run_id': 'run-old',
        'knowledge_cutoff_date': '2026-10-01',
        'schema_version': 'active8-oof-ensemble-serving-artifact-v1',
        'payload_json': json.dumps({'schema_version': 'active8-oof-ensemble-serving-artifact-v1'}),
        'payload_checksum': old_ptr['payload_checksum'],
        'base_artifact_set_checksum': old_ptr['base_artifact_set_checksum'],
        'validation_decision': 'PASS',
        'validation_json': '{}',
        'archive_uri': 'gs://stockvision-models/old',
        'state': 'production',
        'production_effect': 1,
    })
    db.insert('active8_ensemble_pointer_v1', {
        'singleton_id': 1,
        'artifact_id': old_ptr['artifact_id'],
        'cohort_id': old_ptr['cohort_id'],
        'payload_checksum': old_ptr['payload_checksum'],
        'base_artifact_set_checksum': old_ptr['base_artifact_set_checksum'],
        'promotion_reason': 'seed_old',
        'promotion_evidence_json': '{}',
    })

    # Prepare Cohort A (c1) forward cutover packet.
    bundle_a = _bundle_for('c1', 'run-c1', 'a', models=MODELS)
    table_a = _calibration_for(MODELS)
    nr_a_raw, nr_a_sha = _nonregression(cohort_id='c1', bundle_sha256='d' * 64)
    nr_a_prov = _nonregression_provenance(
        series_sha256=nr_a_sha, new_cohort_id='c1', prev_cohort_id=old_ptr['cohort_id'], serving_models=MODELS
    )
    inputs_a = {
        **base_inputs,
        'bundle': bundle_a,
        'bundle_path': 'r33/monthly_candidates/c1/bundle.json',
        'bundle_sha256': 'd' * 64,
        'serving_table': table_a,
        'archive_uri': 'gs://stockvision-models/r33/monthly_candidates/c1/bundle.json',
        'serving_sanity': _sanity(table_a, base_inputs['merged_config']['fees']),
        'oof_checks_report': _oof_checks_report(),
        'nonregression_receipt': nr_a_raw,
        'nonregression_sha256': nr_a_sha,
        'nonregression_thresholds': dict(TEST_NR_THRESHOLDS),
        'nonregression_provenance': nr_a_prov,
        'live_serving_models': list(MODELS),
    }
    packet_a = r33_switch.prepare(**inputs_a)
    for r in _registry_rows_for(packet_a):
        db.insert('model_artifact_registry', r)
    _insert_candidate_ensemble_row(db, packet_a)
    db.conn.commit()

    # In-memory KV + merged config + approval verification wired to REAL validators.
    kv: dict[str, object] = {w['key']: deepcopy(w['before']) for w in packet_a['writes'].values()}
    live_merged = {'config': deepcopy(inputs_a['merged_config'])}
    serving_tables: dict[str, bytes] = {
        packet_a['approval']['approved_r33_cutover']['calibration']['serving_table_path']: table_bytes(table_a),
    }

    def kv_read(key):
        return deepcopy(kv.get(key))

    def kv_write(key, value):
        if value is None:
            kv.pop(key, None)
        else:
            kv[key] = deepcopy(value)
        if key == 'trading:config':
            # Replicate Worker merge: keep non-raw base fields, overwrite raw fields.
            merged = deepcopy(live_merged['config'])
            merged['l4Distribution'] = deepcopy(value['l4Distribution'])
            merged['exit'] = {**merged.get('exit', {}), **deepcopy(value.get('exit') or {})}
            live_merged['config'] = merged

    def load_merged():
        return deepcopy(live_merged['config'])

    def verify_approval(admission, now=None, current=None):
        active_adm = kv_read(active8_paper_admission.KEY)
        if active_adm != admission:
            raise RuntimeError('active8_paper_operator_approval_missing_changed_or_revoked')
        runtime = kv_read(RUNTIME_KEY)
        return active8_paper_admission.validate_runtime_approval(runtime, admission, now=now or clock['now'])

    from services import kv_client, trading_config_loader
    monkeypatch.setattr(kv_client, 'get_json', lambda key, default=None, strict=True: kv_read(key) if key in kv else default)
    monkeypatch.setattr(active8_paper_admission, 'verify_active_approval', verify_approval)
    monkeypatch.setattr(active8_nav_adoption, 'verify_current_configuration', lambda cfg: deepcopy(cfg))
    monkeypatch.setattr(
        trading_config_loader,
        'load_merged_trading_config_with_contract',
        lambda: type('C', (), {'config': load_merged()})(),
    )

    # Execute Cohort A (c1) 5 steps so A is live production!
    for step in ('kv-config', 'admission', 'grant'):
        w = packet_a['writes'][step]
        kv_write(w['key'], w['after'])
    promo_a = registry.run_active8_ensemble_bundle_promotion_controller(
        training_run_id=packet_a['ensemble_row']['training_run_id'],
        registry_rows=db.query("SELECT * FROM model_artifact_registry WHERE training_run_id=?", ['run-c1']),
        d1_pointers=db.query('SELECT * FROM model_champion_pointers', []),
        ensemble_artifact_id=packet_a['ensemble_row']['artifact_id'],
        ensemble_payload_checksum=packet_a['ensemble_row']['payload_checksum'],
        evaluation_business_date=packet_a['admission']['business_date'],
        paper_admission=packet_a['admission'],
        confirm=True,
        reason='r33_cutover_c1',
    )
    assert promo_a['status'] == 'ok' and promo_a['readback_verified'] is True

    # Snapshot A live state BEFORE forward cutover A -> B.
    snapshot_a_before = _db_snapshot_for_cohort(db, 'run-c1', packet_a['ensemble_row']['artifact_id'], models=MODELS)

    # Prepare Cohort B (c2) forward cutover on top of live Cohort A (c1).
    clock['iso'] = '2026-11-10T08:00:00+00:00'
    clock['now'] = datetime(2026, 11, 10, 8, tzinfo=timezone.utc)
    bundle_b = _bundle_for('c2', 'run-c2', 'b', models=cohort_b_models)
    table_b = _calibration_for(cohort_b_models)
    nr_b_raw, nr_b_sha = _nonregression(cohort_id='c2', bundle_sha256='e' * 64, recipe=(cohort_b_models[0],))
    live_ptr_a = db.query('SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1', [])[0]
    packet_b = r33_switch.prepare(
        raw_config=kv_read('trading:config'),
        merged_config=load_merged(),
        prior=kv_read(RUNTIME_KEY),
        old_admission=kv_read(active8_paper_admission.KEY),
        pointer=live_ptr_a,
        current_plan_id='p' * 64,
        bundle=bundle_b,
        bundle_path='r33/monthly_candidates/c2/bundle.json',
        bundle_sha256='e' * 64,
        serving_table=table_b,
        training_label_known_max='2026-10-30',
        source_evidence={'evidence_files': {'tests.xml': 'e' * 64}},
        exit_rules={'swingHardStopPct': -0.08, 'swingMaxHoldSessions': 20},
        business_date='2026-11-10',
        effective_signal_date='2026-11-11',
        wei_approval={
            'approved': True,
            'scope': 'paper',
            'approved_at': '2026-11-10T01:00:00Z',
            'source_reference': 'SYNTHETIC TEST C2',
        },
        source_reference='SYNTHETIC TEST C2',
        approved_at='2026-11-10T02:00:00Z',
        runtime_key=RUNTIME_KEY,
        runtime_before=kv_read(RUNTIME_KEY),
        archive_uri='gs://stockvision-models/r33/monthly_candidates/c2/bundle.json',
        serving_sanity=_sanity(table_b, load_merged()['fees']),
        oof_checks_report=_oof_checks_report(),
        now=clock['now'],
        nonregression_receipt=nr_b_raw,
        nonregression_sha256=nr_b_sha,
        nonregression_thresholds=dict(TEST_NR_THRESHOLDS),
        nonregression_provenance=_nonregression_provenance(
            series_sha256=nr_b_sha, new_cohort_id='c2', prev_cohort_id='c1', serving_models=MODELS
        ),
        live_serving_models=list(MODELS),
    )
    for r in _registry_rows_for(packet_b):
        db.insert('model_artifact_registry', r)
    db.conn.commit()
    serving_tables[packet_b['approval']['approved_r33_cutover']['calibration']['serving_table_path']] = table_bytes(table_b)

    def execute_forward_b():
        for step in ('kv-config', 'admission', 'grant'):
            w = packet_b['writes'][step]
            kv_write(w['key'], w['after'])
        _insert_candidate_ensemble_row(db, packet_b)
        db.conn.commit()
        promo_b = registry.run_active8_ensemble_bundle_promotion_controller(
            training_run_id=packet_b['ensemble_row']['training_run_id'],
            registry_rows=db.query("SELECT * FROM model_artifact_registry WHERE training_run_id=?", ['run-c2']),
            d1_pointers=db.query('SELECT * FROM model_champion_pointers', []),
            ensemble_artifact_id=packet_b['ensemble_row']['artifact_id'],
            ensemble_payload_checksum=packet_b['ensemble_row']['payload_checksum'],
            evaluation_business_date=packet_b['admission']['business_date'],
            paper_admission=packet_b['admission'],
            confirm=True,
            reason='r33_cutover_c2',
        )
        assert promo_b['status'] == 'ok' and promo_b['readback_verified'] is True
        return promo_b

    def prepare_reverse_to_a(*, business_date='2026-11-10', effective_signal_date='2026-11-11',
                             approved_at='2026-11-10T06:00:00Z', now=None):
        live_ptr_b = db.query('SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1', [])[0]
        return r33_switch.prepare_reverse_cutover(
            raw_config=kv_read('trading:config'),
            merged_config=load_merged(),
            prior=kv_read(RUNTIME_KEY),
            old_admission=kv_read(active8_paper_admission.KEY),
            pointer=live_ptr_b,
            current_plan_id='q' * 64,
            bundle=bundle_a,
            bundle_path='r33/monthly_candidates/c1/bundle.json',
            bundle_sha256='d' * 64,
            serving_table=table_a,
            training_label_known_max='2026-10-30',
            source_evidence={'evidence_files': {'rollback.json': 'f' * 64}},
            exit_rules={'swingHardStopPct': -0.08, 'swingMaxHoldSessions': 20},
            business_date=business_date,
            effective_signal_date=effective_signal_date,
            wei_approval={
                'approved': True,
                'scope': 'paper',
                'approved_at': '2026-11-10T05:00:00Z',
                'source_reference': 'r33_auto_promotion_policy:rollback',
            },
            source_reference='r33_auto_promotion_policy:rollback',
            approved_at=approved_at,
            runtime_key=RUNTIME_KEY,
            runtime_before=kv_read(RUNTIME_KEY),
            archive_uri='gs://stockvision-models/r33/monthly_candidates/c1/bundle.json',
            serving_sanity=_sanity(table_a, load_merged()['fees']),
            oof_checks_report=_oof_checks_report(),
            now=now or clock['now'],
        )

    return {
        'db': db,
        'kv': kv,
        'kv_read': kv_read,
        'kv_write': kv_write,
        'load_merged': load_merged,
        'verify_approval': verify_approval,
        'clock': clock,
        'bundle_a': bundle_a,
        'bundle_b': bundle_b,
        'table_a': table_a,
        'table_b': table_b,
        'packet_a': packet_a,
        'packet_b': packet_b,
        'serving_tables': serving_tables,
        'snapshot_a_before': snapshot_a_before,
        'execute_forward_b': execute_forward_b,
        'prepare_reverse_to_a': prepare_reverse_to_a,
    }


def _apply_kv_for_reverse_packet(w, rev_packet):
    """Apply steps 1-3 to KV so publisher reinstate tests exercise real paper_admission checks."""
    for step in ('kv-config', 'admission', 'grant'):
        entry = rev_packet['writes'][step]
        w['kv_write'](entry['key'], entry['after'])


def _call_reinstate(w, rev_packet, *, confirm=True, reinstate=True, registry_rows=None, ensemble_rows=None):
    db = w['db']
    row = rev_packet['ensemble_row']
    if registry_rows is None:
        registry_rows = db.query(
            "SELECT * FROM model_artifact_registry WHERE training_run_id=? AND candidate_type='oof_full_fit_release'",
            [row['training_run_id']],
        )
    return registry.run_active8_ensemble_bundle_promotion_controller(
        training_run_id=row['training_run_id'],
        registry_rows=registry_rows,
        d1_pointers=db.query('SELECT * FROM model_champion_pointers', []),
        ensemble_rows=ensemble_rows,
        ensemble_artifact_id=row['artifact_id'],
        ensemble_payload_checksum=row['payload_checksum'],
        evaluation_business_date=rev_packet['admission']['business_date'],
        paper_admission=rev_packet['admission'],
        confirm=confirm,
        reason='r33_auto_promotion_rollback',
        reinstate=reinstate,
    )


# =============================================================================
# 1. Publisher `reinstate` mode: positive + 4 required negative cases + CAS/recovery
# =============================================================================

def test_reinstate_positive_restores_archived_prior_production_bundle(monkeypatch):
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    ens_a_id = w['packet_a']['ensemble_row']['artifact_id']

    # Confirm Cohort A is currently archived after B's cutover.
    assert db.query('SELECT state, production_effect FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',
                    [ens_a_id]) == [{'state': 'archived', 'production_effect': 0}]

    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    _apply_kv_for_reverse_packet(w, rev_packet)

    # Dry-run passes with reinstate=True.
    dry = _call_reinstate(w, rev_packet, confirm=False, reinstate=True)
    assert dry['status'] == 'dry_run' and dry['can_promote'] is True
    assert dry['decision'] == 'reinstate_active8_ensemble_atomic_bundle'
    assert dry['reinstated'] is True

    # Confirm commits atomically and passes readback.
    committed = _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
    assert committed['status'] == 'ok' and committed['readback_verified'] is True
    assert committed['decision'] == 'reinstated_active8_ensemble_atomic_bundle'
    assert committed['reinstated'] is True

    # Snapshot matches pre-cutover Cohort A row-for-row.
    assert _db_snapshot_for_cohort(db, 'run-c1', ens_a_id) == w['snapshot_a_before']

    # Cohort B is now archived, and model_champion_history preserved all 3 eras (A, B, A-reinstated).
    ens_b_id = w['packet_b']['ensemble_row']['artifact_id']
    assert db.query('SELECT state, production_effect FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',
                    [ens_b_id]) == [{'state': 'archived', 'production_effect': 0}]
    histories = db.query('SELECT * FROM model_champion_history')
    assert len(histories) == 3 * len(MODELS)
    assert sum(1 for h in histories if h['retired_at'] is None) == len(MODELS)
    assert len({h['event_id'] for h in histories}) == len(histories)


def test_reinstate_lost_ack_retry_recovers_read_only(monkeypatch):
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    _apply_kv_for_reverse_packet(w, rev_packet)

    db = w['db']
    batches_before = db.batches
    db.lose_ack = True
    with pytest.raises(TimeoutError, match='commit_ack_lost'):
        _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
    assert db.batches == batches_before + 1
    committed_state = _full_db_state(db)

    recovered = _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
    assert recovered['status'] == 'ok' and recovered['recovered_existing_commit'] is True
    assert db.batches == batches_before + 1
    assert _full_db_state(db) == committed_state


def test_reinstate_with_partial_roster_overlap_preserves_untouched_production_base(monkeypatch):
    """When Cohort B drops GNN, A's GNN base stayed state='production' and retired_at IS NULL; reinstate A succeeds."""
    w = _build_two_cohort_world(monkeypatch, cohort_b_models=('LightGBM', 'ExtraTrees', 'TabM'))
    w['execute_forward_b']()
    db = w['db']
    assert db.query("SELECT state FROM model_artifact_registry WHERE artifact_id='GNN:c1'") == [{'state': 'production'}]
    assert db.query("SELECT state FROM model_artifact_registry WHERE artifact_id='LightGBM:c1'") == [{'state': 'archived'}]

    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    _apply_kv_for_reverse_packet(w, rev_packet)
    res = _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
    assert res['status'] == 'ok' and res['readback_verified'] is True
    assert _db_snapshot_for_cohort(db, 'run-c1', w['packet_a']['ensemble_row']['artifact_id']) == w['snapshot_a_before']


def test_reinstate_rejects_no_receipt_or_non_exact_receipt(monkeypatch):
    """Negative case 1: missing history receipt, non-exact evidence_grade, corrupt evidence_json, incomplete models."""
    cases = [
        (
            "DELETE FROM model_champion_history WHERE artifact_id LIKE '%:c1'",
            'active8_bundle_reinstate_history_receipt_missing',
        ),
        (
            "UPDATE model_champion_history SET evidence_grade='bounded' WHERE artifact_id='LightGBM:c1'",
            'active8_bundle_reinstate_receipt_not_exact',
        ),
        (
            "UPDATE model_champion_history SET evidence_json='{}' WHERE artifact_id LIKE '%:c1'",
            'active8_bundle_reinstate_receipt_not_exact',
        ),
        (
            "DELETE FROM model_champion_history WHERE artifact_id='GNN:c1'",
            'active8_bundle_reinstate_receipt_not_exact',
        ),
    ]
    for sql, expected_reason in cases:
        w = _build_two_cohort_world(monkeypatch)
        w['execute_forward_b']()
        db = w['db']
        db.conn.execute(sql)
        db.conn.commit()
        w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
        rev_packet = w['prepare_reverse_to_a']()
        _apply_kv_for_reverse_packet(w, rev_packet)
        before = _full_db_state(db)
        batches_before = db.batches

        # Publisher returns blocked with explicit reason code and 0 DB writes.
        res = _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
        assert res['status'] == 'blocked' and res['can_promote'] is False
        assert res['decision'] == expected_reason
        assert db.batches == batches_before and _full_db_state(db) == before

        # Direct transaction layer also fails closed with exact reason code.
        reg_rows = db.query("SELECT * FROM model_artifact_registry WHERE training_run_id='run-c1'")
        ens_row = db.query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?',
                           [rev_packet['ensemble_row']['artifact_id']])[0]
        with pytest.raises(RuntimeError, match=expected_reason):
            active8_bundle_transaction.prepare_bundle_transaction(
                query=db.query,
                by_model={r['model_name']: r for r in reg_rows},
                supplied_pointers=db.query('SELECT * FROM model_champion_pointers'),
                ensemble_row=ens_row,
                selected_models=sorted(MODELS),
                reinstate=True,
            )


def test_reinstate_rejects_never_production_artifact(monkeypatch):
    """Negative case 2: candidate ensemble or offline_passed base row (never production)."""
    for sql in (
        "UPDATE active8_ensemble_artifacts_v1 SET state='candidate', production_effect=0 WHERE training_run_id='run-c1'",
        "UPDATE model_artifact_registry SET state='offline_passed' WHERE artifact_id='TabM:c1'",
    ):
        w = _build_two_cohort_world(monkeypatch)
        w['execute_forward_b']()
        db = w['db']
        db.conn.execute(sql)
        db.conn.commit()
        w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
        rev_packet = w['prepare_reverse_to_a']()
        _apply_kv_for_reverse_packet(w, rev_packet)
        before = _full_db_state(db)
        batches_before = db.batches

        res = _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
        assert res['status'] == 'blocked' and res['can_promote'] is False
        assert res['decision'] == 'active8_bundle_reinstate_never_production'
        assert db.batches == batches_before and _full_db_state(db) == before


def test_reinstate_rejects_changed_artifact_identity(monkeypatch):
    """Negative case 3: base checksum/version mutated OR archived ensemble payload re-hashed vs history receipt."""
    # (a) Base checksum mutated in D1 (freshly re-read).
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    db.conn.execute("UPDATE model_artifact_registry SET checksum=? WHERE artifact_id='LightGBM:c1'",
                    ['sha256:' + '9' * 64])
    db.conn.commit()
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    _apply_kv_for_reverse_packet(w, rev_packet)
    before = _full_db_state(db)
    res = _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
    assert res['status'] == 'blocked' and res['can_promote'] is False
    assert res['decision'] == 'active8_bundle_reinstate_identity_changed'
    assert _full_db_state(db) == before

    # (b) Base version mutated in D1.
    w2 = _build_two_cohort_world(monkeypatch)
    w2['execute_forward_b']()
    db2 = w2['db']
    db2.conn.execute("UPDATE model_artifact_registry SET version='LightGBM-tampered' WHERE artifact_id='LightGBM:c1'")
    db2.conn.commit()
    w2['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet2 = w2['prepare_reverse_to_a']()
    _apply_kv_for_reverse_packet(w2, rev_packet2)
    res2 = _call_reinstate(w2, rev_packet2, confirm=True, reinstate=True)
    assert res2['status'] == 'blocked' and res2['can_promote'] is False
    assert res2['decision'] == 'active8_bundle_reinstate_identity_changed'

    # (c) Forged archived ensemble: payload_json & payload_checksum re-hashed together, but history receipt still holds old checksum!
    w3 = _build_two_cohort_world(monkeypatch)
    w3['execute_forward_b']()
    db3 = w3['db']
    ens_a_id = w3['packet_a']['ensemble_row']['artifact_id']
    row3 = db3.query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?', [ens_a_id])[0]
    forged_payload = json.loads(row3['payload_json'])
    forged_payload['validation'] = {**forged_payload['validation'], 'pit_certification_sha256': '0' * 64}
    forged_checksum = hashlib.sha256(
        json.dumps({k: v for k, v in forged_payload.items() if k != 'payload_checksum'},
                   sort_keys=True, separators=(',', ':')).encode('utf-8')
    ).hexdigest()
    forged_payload['payload_checksum'] = forged_checksum
    db3.conn.execute(
        'UPDATE active8_ensemble_artifacts_v1 SET payload_json=?, payload_checksum=? WHERE artifact_id=?',
        [json.dumps(forged_payload, sort_keys=True), forged_checksum, ens_a_id],
    )
    db3.conn.commit()
    forged_row = db3.query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?', [ens_a_id])[0]
    reg_rows3 = db3.query("SELECT * FROM model_artifact_registry WHERE training_run_id='run-c1'")
    with pytest.raises(RuntimeError, match='active8_bundle_reinstate_identity_changed'):
        active8_bundle_transaction.prepare_bundle_transaction(
            query=db3.query,
            by_model={r['model_name']: r for r in reg_rows3},
            supplied_pointers=db3.query('SELECT * FROM model_champion_pointers'),
            ensemble_row=forged_row,
            selected_models=sorted(MODELS),
            reinstate=True,
        )


def test_reinstate_rejects_rejected_state(monkeypatch):
    """Negative case 4: state='rejected' on ensemble OR any base artifact."""
    cases = [
        (
            "UPDATE active8_ensemble_artifacts_v1 SET state='rejected', production_effect=0 WHERE training_run_id='run-c1'",
            'active8_bundle_reinstate_ensemble_rejected',
        ),
        (
            "UPDATE model_artifact_registry SET state='rejected' WHERE artifact_id='ExtraTrees:c1'",
            'active8_bundle_reinstate_base_rejected',
        ),
    ]
    for sql, expected_reason in cases:
        w = _build_two_cohort_world(monkeypatch)
        w['execute_forward_b']()
        db = w['db']
        db.conn.execute(sql)
        db.conn.commit()
        w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
        rev_packet = w['prepare_reverse_to_a']()
        _apply_kv_for_reverse_packet(w, rev_packet)
        before = _full_db_state(db)
        batches_before = db.batches

        res = _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
        assert res['status'] == 'blocked' and res['can_promote'] is False
        assert res['decision'] == expected_reason
        assert db.batches == batches_before and _full_db_state(db) == before


def test_forward_promotion_still_refuses_archived_bundle_when_reinstate_is_false(monkeypatch):
    """Forbidden-change invariant: forward promotion (reinstate=False) never accepts archived rows."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    _apply_kv_for_reverse_packet(w, rev_packet)

    with pytest.raises(RuntimeError, match='active8_bundle_current_candidate_not_adoptable'):
        _call_reinstate(w, rev_packet, confirm=True, reinstate=False)


def test_reinstate_cas_aborts_batch_on_concurrent_history_or_state_mutation(monkeypatch):
    """Snapshot CAS guards protect the verified historical receipt inside the same atomic batch."""
    for mutation in (
        "DELETE FROM model_champion_history WHERE artifact_id='LightGBM:c1'",
        "UPDATE active8_ensemble_artifacts_v1 SET state='rejected' WHERE training_run_id='run-c1'",
    ):
        w = _build_two_cohort_world(monkeypatch)
        w['execute_forward_b']()
        w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
        rev_packet = w['prepare_reverse_to_a']()
        _apply_kv_for_reverse_packet(w, rev_packet)
        db = w['db']
        after_writer = []

        def other_writer(conn):
            conn.execute(mutation)
            after_writer.append(_full_db_state(db))

        db.before_batch = other_writer
        with pytest.raises((RuntimeError, sqlite3.DatabaseError)):
            _call_reinstate(w, rev_packet, confirm=True, reinstate=True)
        assert _full_db_state(db) == after_writer[0]


# =============================================================================
# 2. End-to-End Forward Cutover -> Reverse Cutover (5 steps + validators + row-by-row parity)
# =============================================================================

def test_forward_then_reverse_cutover_restores_exact_d1_and_kv_state(monkeypatch):
    w = _build_two_cohort_world(monkeypatch)
    db = w['db']
    ens_a_id = w['packet_a']['ensemble_row']['artifact_id']

    # Forward cutover A (c1) -> B (c2).
    w['execute_forward_b']()
    ptr_after_fwd = db.query('SELECT artifact_id, cohort_id FROM active8_ensemble_pointer_v1 WHERE singleton_id=1')[0]
    assert ptr_after_fwd['cohort_id'] == 'c2'

    # Reverse cutover B (c2) -> A (c1) through the same 5 steps + real validators.
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    assert rev_packet['rollback'] is True
    r33_switch.validate_packet(rev_packet, now=w['clock']['now'], rollback=True)
    # Forward validate_packet refuses a rollback packet.
    with pytest.raises(RuntimeError, match='rollback_packet_requires_rollback_mode'):
        r33_switch.validate_packet(rev_packet, now=w['clock']['now'], rollback=False)

    snapshots_taken = []
    result = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=w['kv_write'],
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: r33_switch.promote_r33_reinstate(pkt, learning_client=db),
        snapshot_config=lambda b, a, src: snapshots_taken.append(src) or 'snap-rev-1',
        read_serving_table=lambda path: w['serving_tables'][path],
    )
    assert result['status'] == 'rolled_back'
    assert result['already_completed'] is False
    assert result['halted_before_step'] is None
    assert result['steps_completed'] == list(r33_switch.STEPS)
    assert result['steps_unwound'] == []
    assert result['failed_step'] is None
    assert len(snapshots_taken) == 1

    # Row-by-row parity with pre-cutover Cohort A across champion pointers, registry & ensemble pointer.
    assert _db_snapshot_for_cohort(db, 'run-c1', ens_a_id) == w['snapshot_a_before']

    # Real serving validator accepts the reinstated grant & ensemble!
    live_adm = w['kv_read'](active8_paper_admission.KEY)
    live_grant = w['verify_approval'](live_adm)
    r33_cutover.verify_serving(live_grant, live_adm, rev_packet['ensemble'])

    # Re-running execute_reverse_cutover is idempotent (already_completed=True, 0 writes).
    writes_after = []
    rerun = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=lambda k, v: writes_after.append(k),
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: pytest.fail('must not re-promote when already rolled back'),
    )
    assert rerun['status'] == 'rolled_back' and rerun['already_completed'] is True
    assert writes_after == []


# =============================================================================
# 3. Mid-failure reverse-order unwind, crash resume, double-failure -> rollback_failed
# =============================================================================

@pytest.mark.parametrize('fail_at,expected_unwind', [
    ('kv-config', ['kv-config']),
    ('admission', ['admission', 'kv-config']),
    ('grant', ['grant', 'admission', 'kv-config']),
    ('r33-row', ['grant', 'admission', 'kv-config']),
    ('promotion', ['grant', 'admission', 'kv-config']),
])
def test_reverse_cutover_mid_failure_unwinds_in_reverse_order_and_returns_rollback_failed(
    monkeypatch, fail_at, expected_unwind
):
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()

    kv_before = deepcopy(w['kv'])
    db_before = _full_db_state(db)
    write_log: list[tuple[str, str]] = []
    virtual_now = [0.0]

    def fake_sleep(seconds):
        virtual_now[0] += seconds

    def tracking_kv_write(key, value):
        phase = 'after' if digest(value) == digest(
            next(v['after'] for v in rev_packet['writes'].values() if v['key'] == key)
        ) else 'before'
        if phase == 'after':
            if fail_at == 'admission' and key == active8_paper_admission.KEY:
                raise RuntimeError('injected_admission_kv_failure')
            if fail_at == 'grant' and key == RUNTIME_KEY:
                raise RuntimeError('injected_grant_kv_failure')
        write_log.append((key, phase))
        w['kv_write'](key, value)

    kv_cfg_after_digest = digest(rev_packet['writes']['kv-config']['after'])

    def flaky_merged():
        # For fail_at='kv-config', stay stale across the entire 90s post-write window until unwound.
        if fail_at == 'kv-config' and digest(w['kv_read']('trading:config')) == kv_cfg_after_digest:
            return {'stale': True}
        return w['load_merged']()

    def read_table(path):
        if fail_at == 'r33-row':
            return b'corrupted-serving-table'
        return w['serving_tables'][path]

    def promote_fn(pkt):
        if fail_at == 'promotion':
            raise RuntimeError('injected_publisher_failure')
        return r33_switch.promote_r33_reinstate(pkt, learning_client=db)

    result = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=tracking_kv_write,
        load_merged_config=flaky_merged,
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=promote_fn,
        read_serving_table=read_table,
        clock=lambda: virtual_now[0],
        sleep=fake_sleep,
    )
    assert result['status'] == 'rollback_failed'
    assert result['failed_step'] == fail_at
    assert result['unwound'] is True
    assert result['steps_unwound'] == expected_unwind
    assert result['unwind_failed_step'] is None
    if fail_at == 'kv-config':
        assert virtual_now[0] == r33_switch.READBACK_WINDOW_SECONDS

    # Live KV and D1 are cleanly back to Cohort B; Cohort A's archived row is untouched (NEVER deleted).
    assert w['kv'] == kv_before
    assert _full_db_state(db) == db_before
    # Verify exact reverse write order during unwind!
    unwind_keys = [k for k, phase in write_log if phase == 'before']
    assert unwind_keys == [rev_packet['writes'][s]['key'] for s in expected_unwind]


def test_reverse_cutover_unwind_failure_returns_rollback_failed_and_can_resume_next_run(monkeypatch):
    """If unwind itself fails mid-way, return rollback_failed (unwound=False); next run resumes from step_states."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()

    phase = {'unwinding': False}

    def flaky_kv_write(key, value):
        if phase['unwinding'] and key == active8_paper_admission.KEY:
            raise RuntimeError('injected_unwind_kv_outage')
        w['kv_write'](key, value)

    def failing_promote(pkt):
        phase['unwinding'] = True
        raise RuntimeError('injected_promotion_error')

    first = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=flaky_kv_write,
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=failing_promote,
    )
    assert first['status'] == 'rollback_failed'
    assert first['failed_step'] == 'promotion'
    assert first['unwound'] is False
    assert first['steps_unwound'] == ['grant']
    assert first['unwind_failed_step'] == 'admission'
    assert 'injected_unwind_kv_outage' in first['unwind_error']

    # Now KV is at kv-config=done, admission=done, grant=pending. Next run resumes cleanly to completion!
    resumed = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=w['kv_write'],
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: r33_switch.promote_r33_reinstate(pkt, learning_client=db),
    )
    assert resumed['status'] == 'rolled_back'
    assert _db_snapshot_for_cohort(db, 'run-c1', w['packet_a']['ensemble_row']['artifact_id']) == w['snapshot_a_before']


def test_forward_cutover_mid_failure_unwind_deletes_candidate_row_and_restores_kv(monkeypatch):
    """`unwind_cutover_steps` also unwinds a partial forward cutover (steps 1-4), deleting candidate r33-row."""
    w = _build_two_cohort_world(monkeypatch)
    db = w['db']
    pkt_b = w['packet_b']
    kv_before = deepcopy(w['kv'])
    db_before = _full_db_state(db)

    # Simulate forward cutover writing steps 1-4, then failing before step 5 (promotion).
    for step in ('kv-config', 'admission', 'grant'):
        w['kv_write'](pkt_b['writes'][step]['key'], pkt_b['writes'][step]['after'])
    _insert_candidate_ensemble_row(db, pkt_b)
    db.conn.commit()

    unwind = r33_switch.unwind_cutover_steps(
        pkt_b,
        kv_read=w['kv_read'],
        kv_write=w['kv_write'],
        load_merged_config=w['load_merged'],
        learning_query=db.query,
        learning_execute=lambda sql, params: (db.conn.execute(sql, params), db.conn.commit()),
    )
    assert unwind['status'] == 'rolled_back' and unwind['unwound'] is True
    assert unwind['steps_unwound'] == ['r33-row', 'grant', 'admission', 'kv-config']
    assert w['kv'] == kv_before
    assert _full_db_state(db) == db_before


def test_prepare_reverse_cutover_and_execute_fail_closed_on_invalid_inputs(monkeypatch):
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'

    # 1) Non-rollback packet rejected by execute_reverse_cutover with 0 writes.
    writes = []
    res_non_rb = r33_switch.execute_reverse_cutover(
        w['packet_b'],
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=lambda k, v: writes.append(k),
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: pytest.fail('should not run'),
    )
    assert res_non_rb['status'] == 'rollback_failed'
    assert res_non_rb['failed_step'] == 'validate_packet'
    assert writes == []

    # 2) Tampered rollback packet rejected before any write.
    rev_packet = w['prepare_reverse_to_a']()
    tampered = deepcopy(rev_packet)
    tampered['approval']['efficacy_status'] = 'proven'
    res_tampered = r33_switch.execute_reverse_cutover(
        tampered,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=lambda k, v: writes.append(k),
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: pytest.fail('should not run'),
    )
    assert res_tampered['status'] == 'rollback_failed'
    assert res_tampered['failed_step'] == 'validate_packet'
    assert writes == []

    # 3) prepare(..., rollback=True) refuses config_changes, nonregression_receipt, and already-live target.
    base_kw = dict(
        raw_config=w['kv_read']('trading:config'),
        merged_config=w['load_merged'](),
        prior=w['kv_read'](RUNTIME_KEY),
        old_admission=w['kv_read'](active8_paper_admission.KEY),
        pointer=db.query('SELECT * FROM active8_ensemble_pointer_v1 WHERE singleton_id=1')[0],
        current_plan_id='q' * 64,
        bundle=w['bundle_a'],
        bundle_path='r33/monthly_candidates/c1/bundle.json',
        bundle_sha256='d' * 64,
        serving_table=w['table_a'],
        training_label_known_max='2026-10-30',
        source_evidence={'evidence_files': {'rollback.json': 'f' * 64}},
        exit_rules={'swingHardStopPct': -0.08, 'swingMaxHoldSessions': 20},
        business_date='2026-11-10',
        effective_signal_date='2026-11-11',
        wei_approval={
            'approved': True,
            'scope': 'paper',
            'approved_at': '2026-11-10T05:00:00Z',
            'source_reference': 'r33_auto_promotion_policy:rollback',
        },
        source_reference='r33_auto_promotion_policy:rollback',
        approved_at='2026-11-10T06:00:00Z',
        runtime_key=RUNTIME_KEY,
        runtime_before=w['kv_read'](RUNTIME_KEY),
        archive_uri='gs://stockvision-models/r33/monthly_candidates/c1/bundle.json',
        serving_sanity=_sanity(w['table_a'], w['load_merged']()['fees']),
        oof_checks_report=_oof_checks_report(),
        now=w['clock']['now'],
        rollback=True,
    )
    with pytest.raises(RuntimeError, match='rollback_forbids_config_changes'):
        r33_switch.prepare(**base_kw, config_changes={'schema_version': r33_switch.CONFIG_CHANGES_SCHEMA})
    with pytest.raises(RuntimeError, match='rollback_forbids_nonregression_receipt'):
        r33_switch.prepare(**base_kw, nonregression_sha256='0' * 64)
    with pytest.raises(RuntimeError, match='rollback_forbids_nonregression_receipt'):
        r33_switch.prepare(**base_kw, nonregression_provenance='{}')
    with pytest.raises(RuntimeError, match='rollback_target_already_live'):
        r33_switch.prepare(
            **{
                **base_kw,
                'bundle': w['bundle_b'],
                'bundle_path': 'r33/monthly_candidates/c2/bundle.json',
                'bundle_sha256': 'e' * 64,
                'serving_table': w['table_b'],
                'serving_sanity': _sanity(w['table_b'], w['load_merged']()['fees']),
                'archive_uri': 'gs://stockvision-models/r33/monthly_candidates/c2/bundle.json',
            }
        )


# =============================================================================
# 4. `superseded_plan_closure` (r33_cutover.py:255) behavior during reverse cutover
# =============================================================================

class _FakePaperPlans:
    def __init__(self, head_plan: dict):
        self.head_plan = head_plan

    def query(self, sql, params):
        return [{'payload_json': json.dumps(self.head_plan)}]


def test_superseded_plan_closure_in_reverse_cutover_all_scenarios(monkeypatch):
    """Verify unmodified r33_cutover.superseded_plan_closure & l4_oof_lifecycle.daily_plan_closure on rollback:

    - Case A (H2 rollback AFTER B sealed plan_B on 2026-11-10, reverse effective_signal_date='2026-11-11'):
      closes plan_B natively as `superseded_by_cutover` (no r33_cutover.py change needed).
    - Case B (H1 rollback BEFORE B produced any plan; head is still plan_A on 2026-11-09):
      daily_plan_closure matches M_A directly (normal closure); superseded_plan_closure returns None.
    - Case C (Boundary: effective_signal_date <= plan_B.signal_date, e.g. same day 2026-11-11):
      superseded_plan_closure returns None and daily_plan_closure fails closed (`l4_daily_plan_model_changed`),
      proving AP-3 MUST set reverse cutover `effective_signal_date` strictly after the last plan_B signal_date.
    - Case D (Foreign plan_C): fails closed (`None` / `l4_daily_plan_model_changed`).
    """
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']

    # Execute full reverse cutover B -> A with business_date='2026-11-10', effective_signal_date='2026-11-11'.
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a'](
        business_date='2026-11-10',
        effective_signal_date='2026-11-11',
        approved_at='2026-11-10T06:00:00Z',
    )
    res = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=w['kv_write'],
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: r33_switch.promote_r33_reinstate(pkt, learning_client=db),
    )
    assert res['status'] == 'rolled_back'

    live_config_a = w['load_merged']()
    admission_rev = rev_packet['admission']
    approval_rev = rev_packet['approval']
    policy_a = live_config_a['l4Distribution']
    policy_b = w['packet_b']['approval']['configuration']['trading_config']['l4Distribution']
    model_checksum_a = policy_a['artifact']['model_checksum']
    model_checksum_b = policy_b['artifact']['model_checksum']
    policy_id_a = policy_a['opb']['approved_policy_identity']
    policy_id_b = policy_b['opb']['approved_policy_identity']
    l3_a = r33_switch.l3_identity(w['packet_a']['ensemble'])
    l3_b = r33_switch.l3_identity(w['packet_b']['ensemble'])
    assert model_checksum_a != model_checksum_b
    assert policy_id_a != policy_id_b

    # Case A: B already sealed plan_B on 2026-11-10 (< reverse effective_signal_date 2026-11-11).
    plan_b = {
        'plan_id': 'plan-b-2026-11-10',
        'signal_date': '2026-11-10',
        'model_checksum': model_checksum_b,
        'policy_identity': policy_id_b,
        'l3_identity': l3_b,
    }
    superseded = r33_cutover.superseded_plan_closure(
        plan_b,
        '2026-11-10',
        approval=approval_rev,
        admission=admission_rev,
        current_model_checksum=model_checksum_a,
    )
    assert superseded == {
        'status': 'superseded_by_cutover',
        'superseded_plan_policy_identity': policy_id_b,
        'effective_signal_date': '2026-11-11',
        'cutover_ensemble': {
            'artifact_id': rev_packet['ensemble']['artifact_id'],
            'payload_checksum': rev_packet['ensemble']['payload_checksum'],
        },
        'cutover_l4_model_checksum': model_checksum_a,
    }
    closure_b = l4_oof_lifecycle.daily_plan_closure(live_config_a, '2026-11-10', _FakePaperPlans(plan_b))
    assert closure_b['superseded_by_cutover'] == superseded

    # Case B: H1 rollback before B produced a plan; head is still plan_A on 2026-11-09.
    plan_a = {
        'plan_id': 'plan-a-2026-11-09',
        'signal_date': '2026-11-09',
        'model_checksum': model_checksum_a,
        'policy_identity': policy_id_a,
        'l3_identity': l3_a,
    }
    assert r33_cutover.superseded_plan_closure(
        plan_a,
        '2026-11-09',
        approval=approval_rev,
        admission=admission_rev,
        current_model_checksum=model_checksum_a,
    ) is None
    closure_a = l4_oof_lifecycle.daily_plan_closure(live_config_a, '2026-11-09', _FakePaperPlans(plan_a))
    assert 'superseded_by_cutover' not in closure_a
    assert closure_a['model_checksum'] == model_checksum_a

    # Case C: Boundary — plan_B on or after effective_signal_date ('2026-11-11') does NOT close as superseded.
    plan_b_on_eff = {**plan_b, 'plan_id': 'plan-b-2026-11-11', 'signal_date': '2026-11-11'}
    assert r33_cutover.superseded_plan_closure(
        plan_b_on_eff,
        '2026-11-11',
        approval=approval_rev,
        admission=admission_rev,
        current_model_checksum=model_checksum_a,
    ) is None
    with pytest.raises(ValueError, match='l4_daily_plan_model_changed'):
        l4_oof_lifecycle.daily_plan_closure(live_config_a, '2026-11-11', _FakePaperPlans(plan_b_on_eff))

    # Case D: Foreign plan_C fails closed.
    plan_c = {**plan_b, 'plan_id': 'plan-c', 'policy_identity': 'c' * 64, 'model_checksum': 'c' * 64}
    assert r33_cutover.superseded_plan_closure(
        plan_c,
        '2026-11-10',
        approval=approval_rev,
        admission=admission_rev,
        current_model_checksum=model_checksum_a,
    ) is None
    with pytest.raises(ValueError, match='l4_daily_plan_model_changed'):
        l4_oof_lifecycle.daily_plan_closure(live_config_a, '2026-11-10', _FakePaperPlans(plan_c))


# =============================================================================
# 5. CR r1 Regression Tests: F2 (kill switch), F3 (readback retry), F4 (unwind failed step), S1 (row state)
# =============================================================================

@pytest.mark.parametrize('halt_at', list(r33_switch.STEPS))
def test_reverse_cutover_kill_switch_halts_at_every_step_with_zero_writes_after_off_and_resumes(
    monkeypatch, halt_at
):
    """F2: Turning kill switch off before any step halts immediately with 0 writes/no unwind, then resumes cleanly."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()

    class _KillSwitchOff(RuntimeError):
        def __init__(self, step):
            self.step = step
            self.observed_mode = 'off'
            super().__init__(f'halted_by_kill_switch:{step}:off')

    state = {'off': False}
    writes_after_off: list[str] = []
    promotes_after_off: list[str] = []

    def tracking_kv_write(key, value):
        if state['off']:
            writes_after_off.append(key)
        w['kv_write'](key, value)

    def tracking_promote(pkt):
        if state['off']:
            promotes_after_off.append(pkt['packet_checksum'])
        return r33_switch.promote_r33_reinstate(pkt, learning_client=db)

    def before_step(step):
        if step == halt_at:
            state['off'] = True
            raise _KillSwitchOff(step)

    halted = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=tracking_kv_write,
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=tracking_promote,
        before_step=before_step,
    )
    assert halted['status'] == 'halted_by_kill_switch'
    assert halted['halted_before_step'] == halt_at
    assert halted['observed_mode'] == 'off'
    assert halted['unwound'] is False
    assert halted['steps_unwound'] == []
    assert halted['failed_step'] is None
    assert isinstance(halted['step_states'], dict)
    # Strict invariant: 0 KV writes and 0 publisher promotions after kill switch turned off.
    assert writes_after_off == []
    assert promotes_after_off == []

    # Turn kill switch back on and resume with the exact same packet -> completes to rolled_back!
    state['off'] = False
    resumed = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=tracking_kv_write,
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=tracking_promote,
        before_step=lambda step: None,
    )
    assert resumed['status'] == 'rolled_back'
    assert resumed['halted_before_step'] is None
    assert _db_snapshot_for_cohort(db, 'run-c1', w['packet_a']['ensemble_row']['artifact_id']) == w['snapshot_a_before']


def test_readback_eventually_waits_out_edge_lag_and_times_out_at_90s():
    """F3: Shared readback helper polls every 5s up to 90s."""
    replies = iter([['old'], ['old'], ['old'], ['new']])
    now, sleeps = [0.0], []

    def fake_sleep(sec):
        sleeps.append(sec)
        now[0] += sec

    assert r33_switch.kv_readback_eventually(
        'k', ['new'], kv_read=lambda key: next(replies), clock=lambda: now[0], sleep=fake_sleep
    )
    assert sleeps == [5, 5, 5]

    now2, sleeps2 = [0.0], []

    def fake_sleep2(sec):
        sleeps2.append(sec)
        now2[0] += sec

    assert not r33_switch.kv_readback_eventually(
        'k', ['new'], kv_read=lambda key: ['old'], clock=lambda: now2[0], sleep=fake_sleep2
    )
    assert now2[0] == 90
    assert all(s == 5 for s in sleeps2)


def test_reverse_cutover_tolerates_worker_merged_config_and_approval_edge_lag_but_check_prior_fails_fast(monkeypatch):
    """F3: Post-write merged config & grant readbacks retry up to 90s; pre-write check_prior reads once & fails closed."""
    # Part A: Pre-write check_prior MUST read once (0 sleeps, 0 writes) and fail closed.
    w0 = _build_two_cohort_world(monkeypatch)
    w0['execute_forward_b']()
    w0['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev0 = w0['prepare_reverse_to_a']()
    prior_reads, prior_sleeps, prior_writes = [], [], []

    def stale_prior_merged():
        prior_reads.append(1)
        return {'stale': True}

    res0 = r33_switch.execute_reverse_cutover(
        rev0,
        now=w0['clock']['now'],
        kv_read=w0['kv_read'],
        kv_write=lambda k, v: prior_writes.append(k),
        load_merged_config=stale_prior_merged,
        verify_active_approval=w0['verify_approval'],
        learning_query=w0['db'].query,
        promote_reinstate=lambda pkt: pytest.fail('should not promote'),
        clock=lambda: 0.0,
        sleep=lambda s: prior_sleeps.append(s),
    )
    assert res0['status'] == 'rollback_failed'
    assert res0['failed_step'] == 'check_prior'
    assert len(prior_reads) == 1
    assert prior_sleeps == []
    assert prior_writes == []

    # Part B: Post-write Worker merged config lags 3 reads (15s) AND grant approval lags 2 reads (10s) -> succeeds!
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()

    now, sleeps = [0.0], []

    def fake_sleep(sec):
        sleeps.append(sec)
        now[0] += sec

    kv_cfg_after_digest = digest(rev_packet['writes']['kv-config']['after'])
    grant_after_digest = digest(rev_packet['writes']['grant']['after'])
    merged_lag = {'remaining': 3}
    grant_lag = {'remaining': 2}

    def lagging_merged():
        if digest(w['kv_read']('trading:config')) == kv_cfg_after_digest and merged_lag['remaining'] > 0:
            merged_lag['remaining'] -= 1
            return {'stale': True}
        return w['load_merged']()

    def lagging_approval(admission, **kw):
        if digest(w['kv_read'](RUNTIME_KEY)) == grant_after_digest and grant_lag['remaining'] > 0:
            grant_lag['remaining'] -= 1
            raise RuntimeError('active8_paper_operator_approval_missing_changed_or_revoked')
        return w['verify_approval'](admission, **kw)

    res = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=w['kv_write'],
        load_merged_config=lagging_merged,
        verify_active_approval=lagging_approval,
        learning_query=db.query,
        promote_reinstate=lambda pkt: r33_switch.promote_r33_reinstate(pkt, learning_client=db),
        clock=lambda: now[0],
        sleep=fake_sleep,
    )
    assert res['status'] == 'rolled_back'
    assert sleeps == [5, 5, 5, 5, 5]
    assert now[0] == 25.0
    assert _db_snapshot_for_cohort(db, 'run-c1', w['packet_a']['ensemble_row']['artifact_id']) == w['snapshot_a_before']


def test_unwind_tolerates_worker_merged_config_edge_lag_after_kv_restore(monkeypatch):
    """F3: Unwind post-write Worker merged config check also retries within 90s."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()

    for step in ('kv-config', 'admission'):
        w['kv_write'](rev_packet['writes'][step]['key'], rev_packet['writes'][step]['after'])

    now, sleeps = [0.0], []

    def fake_sleep(sec):
        sleeps.append(sec)
        now[0] += sec

    kv_cfg_before_digest = digest(rev_packet['writes']['kv-config']['before'])
    unwind_lag = {'remaining': 2}

    def lagging_merged():
        if digest(w['kv_read']('trading:config')) == kv_cfg_before_digest and unwind_lag['remaining'] > 0:
            unwind_lag['remaining'] -= 1
            return {'stale': True}
        return w['load_merged']()

    unwind = r33_switch.unwind_cutover_steps(
        rev_packet,
        kv_read=w['kv_read'],
        kv_write=w['kv_write'],
        load_merged_config=lagging_merged,
        learning_query=db.query,
        clock=lambda: now[0],
        sleep=fake_sleep,
    )
    assert unwind['status'] == 'rolled_back' and unwind['unwound'] is True
    assert unwind['steps_unwound'] == ['admission', 'kv-config']
    assert sleeps == [5, 5]


def test_unwind_unconditionally_restores_failed_step_even_when_kv_read_serves_stale_before(monkeypatch):
    """F4: When kv_write PUTs new value then raises readback timeout while kv_read still serves stale before,
    unwind MUST unconditionally write back `before` (not skip) so backend KV does not retain the new value."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    kv_before = deepcopy(w['kv'])
    adm_key = active8_paper_admission.KEY
    adm_before = deepcopy(rev_packet['writes']['admission']['before'])
    adm_after_digest = digest(rev_packet['writes']['admission']['after'])

    edge_stale = {'admission': False}

    def stale_kv_read(key):
        if key == adm_key and edge_stale['admission']:
            # Simulate Cloudflare edge cache still returning old `before` even though backend holds `after`.
            return deepcopy(adm_before)
        return w['kv_read'](key)

    def put_then_timeout_kv_write(key, value):
        # Always persist to backend store first (simulating HTTP 200 PUT).
        w['kv_write'](key, value)
        if key == adm_key and digest(value) == adm_after_digest:
            edge_stale['admission'] = True
            raise RuntimeError('kv_readback_failed:' + key)
        if key == adm_key and digest(value) == digest(adm_before):
            # Restoring before clears the stale condition once readback observes backend.
            edge_stale['admission'] = False

    now = [0.0]
    res = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=stale_kv_read,
        kv_write=put_then_timeout_kv_write,
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: r33_switch.promote_r33_reinstate(pkt, learning_client=db),
        clock=lambda: now[0],
        sleep=lambda s: now.__setitem__(0, now[0] + s),
    )
    assert res['status'] == 'rollback_failed'
    assert res['failed_step'] == 'admission'
    assert res['unwound'] is True
    assert res['steps_unwound'] == ['admission', 'kv-config']
    # Critical F4 check: backend KV for paper_admission MUST be restored to `before`, NOT left at `after`!
    assert w['kv'] == kv_before


def test_unwind_returns_unwound_false_when_kv_readback_never_confirms_restore(monkeypatch):
    """F4: If unwind writes `before` for the failed step but readback never confirms `before`, return unwound=False."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    adm_key = active8_paper_admission.KEY
    adm_after = deepcopy(rev_packet['writes']['admission']['after'])
    adm_after_digest = digest(adm_after)

    stuck_after = {'active': False}

    def stuck_kv_read(key):
        if key == adm_key and stuck_after['active']:
            return deepcopy(adm_after)
        return w['kv_read'](key)

    def flaky_kv_write(key, value):
        w['kv_write'](key, value)
        if key == adm_key and digest(value) == adm_after_digest:
            stuck_after['active'] = True
            raise RuntimeError('kv_readback_failed:' + key)

    now = [0.0]
    res = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=stuck_kv_read,
        kv_write=flaky_kv_write,
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: r33_switch.promote_r33_reinstate(pkt, learning_client=db),
        clock=lambda: now[0],
        sleep=lambda s: now.__setitem__(0, now[0] + s),
    )
    assert res['status'] == 'rollback_failed'
    assert res['failed_step'] == 'admission'
    assert res['unwound'] is False
    assert res['unwind_failed_step'] == 'admission'
    assert 'unwind_kv_readback_timeout' in (res['unwind_error'] or '')
    assert now[0] == r33_switch.READBACK_WINDOW_SECONDS


@pytest.mark.parametrize('bad_state', ['candidate', 'rejected'])
def test_rollback_step_states_rejects_non_archived_r33_row_states(monkeypatch, bad_state):
    """S1: Rollback step_states must mark non-archived (candidate/rejected/effect!=0) r33_row as drift."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()

    # Also verify non-zero production_effect on an archived row in memory is rejected as drift.
    base_obs = r33_switch._observe_live_state(rev_packet, kv_read=w['kv_read'], learning_query=db.query)
    bad_effect_obs = {**base_obs, 'r33_row': {**base_obs['r33_row'], 'production_effect': 1}}
    with pytest.raises(RuntimeError, match='live_state_drift:.*r33-row=drift'):
        r33_switch.step_states(rev_packet, bad_effect_obs)

    ens_a_id = rev_packet['ensemble_row']['artifact_id']
    db.conn.execute(
        'UPDATE active8_ensemble_artifacts_v1 SET state=?, production_effect=0 WHERE artifact_id=?',
        [bad_state, ens_a_id],
    )
    db.conn.commit()

    observed = r33_switch._observe_live_state(rev_packet, kv_read=w['kv_read'], learning_query=db.query)
    with pytest.raises(RuntimeError, match='live_state_drift:.*r33-row=drift'):
        r33_switch.step_states(rev_packet, observed)

    writes = []
    res = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=lambda k, v: writes.append(k),
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: pytest.fail('should not promote'),
    )
    assert res['status'] == 'rollback_failed'
    assert res['failed_step'] == 'observe'
    assert 'r33-row=drift' in res['error']
    assert writes == []


# =============================================================================
# 6. CR r2 Regression Tests: F1 (non-kill-switch boundary aborts) & S1 (r33-row readback miss unwind)
# =============================================================================

class _FakeLockLostError(RuntimeError):
    def __init__(self, *, step: str):
        super().__init__(f'lock_lost:{step}')
        self.step = step


class _FakeExecutionWindowClosed(RuntimeError):
    def __init__(self, *, step: str, reason: str):
        super().__init__(f'{reason}:{step}')
        self.step = step
        self.reason = reason


class _FakeWorkerCheckError(RuntimeError):
    pass


def _dispatch_like_engine(fn):
    """Mirror r33_auto_promotion.py:1902-1950 exception dispatch (status & mode)."""
    try:
        res = fn()
        return {'status': res['status'], 'mode': res.get('observed_mode') or 'on', 'raw': res}
    except _FakeLockLostError as lost:
        return {'status': 'lock_lost', 'mode': 'on', 'failed_step': lost.step}
    except _FakeExecutionWindowClosed as win:
        return {'status': 'wait', 'mode': 'on', 'halted_before_step': win.step, 'reason': win.reason}
    except _FakeWorkerCheckError as werr:
        return {'status': 'worker_not_ready', 'mode': 'on', 'error': str(werr)}


@pytest.mark.parametrize('case_name,exc_factory,expected_status,expected_reason', [
    ('lock_lost', lambda step: _FakeLockLostError(step=step), 'lock_lost', None),
    (
        'window_closed',
        lambda step: _FakeExecutionWindowClosed(step=step, reason='outside_execution_window'),
        'wait',
        'outside_execution_window',
    ),
    (
        'max_run_seconds',
        lambda step: _FakeExecutionWindowClosed(step=step, reason='max_run_seconds_exceeded'),
        'wait',
        'max_run_seconds_exceeded',
    ),
    (
        'worker_check',
        lambda step: _FakeWorkerCheckError('worker_not_the_deployed_source:deadbeef'),
        'worker_not_ready',
        None,
    ),
])
def test_reverse_cutover_non_kill_switch_before_step_aborts_propagate_without_unwind_or_kill_switch(
    monkeypatch, case_name, exc_factory, expected_status, expected_reason
):
    """F1 (CR r2): Lock lost, window closed, time exhausted, and worker check failure must NEVER be
    reported as halted_by_kill_switch (mode=off), must NOT trigger unwind, must emit 0 writes after
    abort, and must remain cleanly resumable."""
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()

    # Reproduce Claude's exact scenario: abort triggers before `grant` while mode remains `on`.
    state = {'aborted': False}
    writes_before_abort: list[str] = []
    writes_after_abort: list[str] = []
    promotes_after_abort: list[str] = []

    def tracking_kv_write(key, value):
        if state['aborted']:
            writes_after_abort.append(key)
        else:
            writes_before_abort.append(key)
        w['kv_write'](key, value)

    def tracking_promote(pkt):
        if state['aborted']:
            promotes_after_abort.append(pkt['packet_checksum'])
        return r33_switch.promote_r33_reinstate(pkt, learning_client=db)

    def before_step(step):
        if step == 'grant':
            state['aborted'] = True
            raise exc_factory(step)

    dispatched = _dispatch_like_engine(
        lambda: r33_switch.execute_reverse_cutover(
            rev_packet,
            now=w['clock']['now'],
            kv_read=w['kv_read'],
            kv_write=tracking_kv_write,
            load_merged_config=w['load_merged'],
            verify_active_approval=w['verify_approval'],
            learning_query=db.query,
            promote_reinstate=tracking_promote,
            before_step=before_step,
        )
    )
    assert dispatched['status'] == expected_status
    assert dispatched['status'] != 'halted_by_kill_switch'
    assert dispatched['mode'] == 'on'
    if expected_reason is not None:
        assert dispatched['reason'] == expected_reason
    # 0 writes and 0 promotions after abort (and no unwind writes!).
    assert writes_before_abort == ['trading:config', active8_paper_admission.KEY]
    assert writes_after_abort == []
    assert promotes_after_abort == []

    # Verify kv-config and admission stayed at `after` (not unwound) and next run resumes to rolled_back.
    obs = r33_switch._observe_live_state(rev_packet, kv_read=w['kv_read'], learning_query=db.query)
    st = r33_switch.step_states(rev_packet, obs)
    assert st['kv-config'] == 'done'
    assert st['admission'] == 'done'
    assert st['grant'] == 'pending'

    state['aborted'] = False
    resumed = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=tracking_kv_write,
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=tracking_promote,
        before_step=lambda step: None,
    )
    assert resumed['status'] == 'rolled_back'
    assert _db_snapshot_for_cohort(db, 'run-c1', w['packet_a']['ensemble_row']['artifact_id']) == w['snapshot_a_before']


def test_reverse_cutover_worker_check_before_first_write_emits_zero_kv_writes_and_not_kill_switch(monkeypatch):
    """F1 (CR r2): Worker check failing before step 1 write (either via before_step or check_worker_serves)
    leaves KV completely untouched (0 KV writes) and is never misreported as halted_by_kill_switch."""
    # Case A: via check_worker_serves parameter (runs before first write in kv-config).
    w = _build_two_cohort_world(monkeypatch)
    w['execute_forward_b']()
    db = w['db']
    w['clock']['iso'] = '2026-11-10T09:00:00+00:00'
    rev_packet = w['prepare_reverse_to_a']()
    kv_before = deepcopy(w['kv'])
    writes: list[str] = []

    res = r33_switch.execute_reverse_cutover(
        rev_packet,
        now=w['clock']['now'],
        kv_read=w['kv_read'],
        kv_write=lambda k, v: (writes.append(k), w['kv_write'](k, v)),
        load_merged_config=w['load_merged'],
        verify_active_approval=w['verify_approval'],
        learning_query=db.query,
        promote_reinstate=lambda pkt: pytest.fail('should not promote'),
        check_worker_serves=lambda: (_ for _ in ()).throw(_FakeWorkerCheckError('worker_not_the_deployed_source:stale')),
    )
    assert res['status'] == 'rollback_failed'
    assert res['status'] != 'halted_by_kill_switch'
    assert res['failed_step'] == 'kv-config'
    assert 'worker_not_the_deployed_source:stale' in res['error']
    assert res['steps_unwound'] == []
    assert writes == []
    assert w['kv'] == kv_before

    # Case B: exception with empty/None observed_mode must also propagate (never treated as kill switch).
    for bad_mode in (None, '', '   '):
        class _BlankObservedMode(RuntimeError):
            def __init__(self, m):
                self.observed_mode = m
                super().__init__('non_kill_switch_error')

        writes_b: list[str] = []
        with pytest.raises(_BlankObservedMode):
            r33_switch.execute_reverse_cutover(
                rev_packet,
                now=w['clock']['now'],
                kv_read=w['kv_read'],
                kv_write=lambda k, v: (writes_b.append(k), w['kv_write'](k, v)),
                load_merged_config=w['load_merged'],
                verify_active_approval=w['verify_approval'],
                learning_query=db.query,
                promote_reinstate=lambda pkt: pytest.fail('should not promote'),
                before_step=lambda step, m=bad_mode: (_ for _ in ()).throw(_BlankObservedMode(m)),
            )
        assert writes_b == []


def test_forward_cutover_unwind_unconditionally_deletes_r33_row_when_insert_succeeded_but_readback_missed(monkeypatch):
    """S1 (CR r2): On a forward packet, if r33-row INSERT succeeded in D1 but initial observe readback
    missed it (returned None), unwind_cutover_steps(..., failed_step='r33-row') MUST unconditionally
    DELETE the candidate row and restore KV rather than leaving an orphan candidate row in D1."""
    w = _build_two_cohort_world(monkeypatch)
    db = w['db']
    pkt_b = w['packet_b']
    ens_b_id = pkt_b['ensemble_row']['artifact_id']
    kv_before = deepcopy(w['kv'])
    db_before = _full_db_state(db)

    # Simulate forward cutover writing KV steps 1-3 AND inserting the candidate r33-row into D1.
    for step in ('kv-config', 'admission', 'grant'):
        w['kv_write'](pkt_b['writes'][step]['key'], pkt_b['writes'][step]['after'])
    _insert_candidate_ensemble_row(db, pkt_b)
    db.conn.commit()
    assert len(db.query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?', [ens_b_id])) == 1

    # First read of active8_ensemble_artifacts_v1 during unwind observe misses the row (simulates readback failure).
    stale_miss = {'remaining': 1}

    def lagging_learning_query(sql, params=()):
        if 'active8_ensemble_artifacts_v1' in sql and stale_miss['remaining'] > 0:
            stale_miss['remaining'] -= 1
            return []
        return db.query(sql, params)

    now = [0.0]
    unwind = r33_switch.unwind_cutover_steps(
        pkt_b,
        kv_read=w['kv_read'],
        kv_write=w['kv_write'],
        load_merged_config=w['load_merged'],
        learning_query=lagging_learning_query,
        learning_execute=lambda sql, params: (db.conn.execute(sql, params), db.conn.commit()),
        failed_step='r33-row',
        clock=lambda: now[0],
        sleep=lambda s: now.__setitem__(0, now[0] + s),
    )
    assert stale_miss['remaining'] == 0
    assert unwind['status'] == 'rolled_back' and unwind['unwound'] is True
    assert unwind['steps_unwound'] == ['r33-row', 'grant', 'admission', 'kv-config']
    # Critical S1 check: orphan candidate row was actually deleted from D1 despite initial observe miss!
    assert db.query('SELECT * FROM active8_ensemble_artifacts_v1 WHERE artifact_id=?', [ens_b_id]) == []
    assert w['kv'] == kv_before
    assert _full_db_state(db) == db_before
